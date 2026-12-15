{ lib, pkgs, config, ... }:
let
  orderUp = config.services.order-up;
  providersLib = import ./providers-lib.nix { inherit lib; };
  daemon = orderUp.paseo.package;
  effective = providersLib.effectiveProviders config;
  order = providersLib.effectiveOrder config;
  floors = providersLib.effectiveFloors config;
  legacyOnly = providersLib.isLegacyOnly config;

  sshPlaceholder = "127.0.0.1 0 127.0.0.1 0";

  paseoRecord = name: spec:
    let
      base = {
        label = spec.label;
        enabled = spec.enable;
        paseoTools.enabled = false;
        disallowedTools = [ "WebFetch" "WebSearch" ];
        # An empty models array tells Paseo to keep the provider's dynamic catalog
        # while keeping `models` a managed key so toggling `catalog` never conflicts.
        models = if spec.catalog then [ ] else map (id: { inherit id; label = id; }) spec.models;
      };
    in
    if spec.adapter == "codex" then base // {
      extends = "codex";
      command = [ "/run/current-system/sw/bin/factory-coder-${name}" ];
      options = { web_search = "disabled"; };
    }
    else if spec.adapter == "claude" then base // {
      extends = "claude";
      command = [ "/run/current-system/sw/bin/factory-coder-${name}" ];
      options = { };
    }
    else if spec.adapter == "antigravity" then base // {
      extends = "acp";
      command = [ "/run/current-system/sw/bin/factory-coder-${name}" "acp" "--disable-telemetry" ];
      env = {
        AGY_CLI_FORCE_FILE_TOKEN_STORAGE = "1";
        SSH_CONNECTION = sshPlaceholder;
      };
      options = { auto_accept = true; };
    }
    else if spec.adapter == "opencode" then base // {
      extends = "opencode";
      command = [ "/run/current-system/sw/bin/factory-coder-${name}" ];
      options = {
        auto_accept = true;
        permission = {
          webfetch = "deny";
          websearch = "deny";
          codesearch = "deny";
        };
      };
    }
    else if spec.adapter == "gemini" then base // {
      extends = "acp";
      command = [ "/run/current-system/sw/bin/factory-coder-${name}" "--acp" ];
      options = { auto_accept = true; };
    }
    else throw "Unknown order up provider adapter: ${spec.adapter}";

  providersManifest = lib.mapAttrs' (name: spec:
    lib.nameValuePair "factory-${name}" (paseoRecord name spec)
  ) effective;

  manifest = pkgs.writeText "factory-coder-providers.json" (builtins.toJSON providersManifest);

  policyProvider = spec:
    if legacyOnly then {
      models = spec.models;
      review_model = spec.reviewModel;
    }
    else ({
      adapter = spec.adapter;
      family = spec.family;
      models = spec.models;
      review_model = spec.reviewModel;
    } // lib.optionalAttrs (spec.modelFamilies != { }) {
      model_families = spec.modelFamilies;
    } // lib.optionalAttrs spec.catalog {
      catalog = true;
    });

  enrolled = map (name: "factory-${name}") (builtins.filter (name: effective.${name}.enable) order);

  isolatedPolicy = {
    version = if legacyOnly then 1 else 2;
    cooldown_hours = orderUp.cooldownHours;
    providers = lib.mapAttrs' (name: spec:
      lib.nameValuePair "factory-${name}" (policyProvider spec)
    ) effective;
    defaults = {
      coder = map (name: "factory-${name}") order;
      reviewer = "other-provider";
    };
    inherit floors enrolled;
  };

  reconcile = pkgs.replaceVars ./factory-coder-register.mjs {
    inherit manifest;
    client = "${daemon}/lib/paseo/packages/client/dist/node/index.js";
    control = "${daemon}/lib/paseo/packages/server/dist/server/server/daemon-instance.js";
    version = daemon.version;
    port = toString orderUp.paseo.port;
  };
  registry = pkgs.writeShellScriptBin "factory-coder-providers" ''
    exec ${pkgs.nodejs}/bin/node ${reconcile} "$@"
  '';
in {
  imports = [ ./options.nix ];
  options.services.factory-coder = {
    daemonPackage = lib.mkOption {
      type = lib.types.nullOr lib.types.package;
      default = null;
      description = "Local daemon package used to register the isolated providers.";
    };
    enabledProviders = lib.mkOption {
      type = lib.types.listOf (lib.types.enum [ "codex" "claude" ]);
      default = [ ];
      description = "Legacy option: isolated providers with a dedicated model subscription on this builder. Use services.order-up.providers instead.";
    };
  };
  config = lib.mkIf (orderUp.enable && daemon != null) {
    environment.etc."paseo-factory/agents.toml".source =
      (pkgs.formats.toml { }).generate "factory-isolated-agents.toml" isolatedPolicy;
    environment.systemPackages = [ registry ];
    systemd.services.factory-coder-providers = {
      description = "Register isolated coding providers with the local daemon";
      wantedBy = [ "multi-user.target" ];
      after = [ "paseo.service" ];
      wants = [ "paseo.service" ];
      serviceConfig = {
        User = orderUp.user;
        Type = "oneshot";
        RemainAfterExit = true;
        ExecStart = "${registry}/bin/factory-coder-providers apply";
        TimeoutStartSec = 60;
        Restart = "on-failure";
        RestartSec = 15;
        NoNewPrivileges = true;
      };
    };
  };
}
