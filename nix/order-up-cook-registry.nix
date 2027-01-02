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
      command = [ "/run/current-system/sw/bin/order-up-cook-${name}" ];
      # Cook sessions are unattended, so an approval prompt stalls the run.
      # "never" keeps the sandbox from the requested mode: a command that the
      # sandbox blocks fails and returns to the agent.
      options = {
        web_search = "disabled";
        approval_policy = "never";
      };
    }
    else if spec.adapter == "claude" then base // {
      extends = "claude";
      command = [ "/run/current-system/sw/bin/order-up-cook-${name}" ];
      options = { };
    }
    else if spec.adapter == "antigravity" then base // {
      extends = "acp";
      command = [ "/run/current-system/sw/bin/order-up-cook-${name}" "acp" "--disable-telemetry" ];
      env = {
        AGY_CLI_FORCE_FILE_TOKEN_STORAGE = "1";
        SSH_CONNECTION = sshPlaceholder;
      };
      options = { auto_accept = true; };
    }
    else if spec.adapter == "opencode" then base // {
      extends = "opencode";
      command = [ "/run/current-system/sw/bin/order-up-cook-${name}" ];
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
      command = [ "/run/current-system/sw/bin/order-up-cook-${name}" "--acp" ];
      options = { auto_accept = true; };
    }
    else if spec.adapter == "grok" then base // {
      extends = "acp";
      command = [
        "/run/current-system/sw/bin/order-up-cook-${name}"
        "agent"
        "--always-approve"
        "--no-leader"
        "stdio"
      ];
      options = { auto_accept = true; };
    }
    else throw "Unknown order up provider adapter: ${spec.adapter}";

  providersManifest = lib.mapAttrs' (name: spec:
    lib.nameValuePair "kitchen-${name}" (paseoRecord name spec)
  ) effective;

  manifest = pkgs.writeText "order-up-cook-providers.json" (builtins.toJSON providersManifest);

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
    } // lib.optionalAttrs ((spec.dataTier or null) != null) {
      max_data_tier = spec.dataTier;
    } // lib.optionalAttrs (spec.reconModel != null) {
      recon_model = spec.reconModel;
    } // lib.optionalAttrs (spec.advisorModel != null) {
      advisor_model = spec.advisorModel;
    } // lib.optionalAttrs (spec.review != null) {
      review = spec.review;
    } // lib.optionalAttrs (spec.recon != null) {
      recon = spec.recon;
    } // lib.optionalAttrs (spec.advisor != null) {
      advisor = spec.advisor;
    });

  reconPolicyToml =
    let p = orderUp.reconPolicy;
    in {
      inherit (p) enabled targets kinds;
    } // lib.optionalAttrs (p.runOnSmallFirstAttempt != null) {
      run_on_small_first_attempt = p.runOnSmallFirstAttempt;
    } // lib.optionalAttrs (p.minFirstAttemptInstructionsChars != null) {
      min_first_attempt_instructions_chars = p.minFirstAttemptInstructionsChars;
    };

  advisorPolicyToml =
    let p = orderUp.advisorPolicy;
    in {
      inherit (p) enabled checkpoints targets kinds;
      max_calls = p.maxCalls;
    } // lib.optionalAttrs (p.requireOtherFamily != null) {
      require_other_family = p.requireOtherFamily;
    } // lib.optionalAttrs (p.retryDiagnosis != null) {
      retry_diagnosis = p.retryDiagnosis;
    };

  reviewFanoutToml =
    let p = orderUp.reviewFanout;
    in {
      inherit (p) enabled lenses targets;
      min_changed_files = p.minChangedFiles;
      max_specialists = p.maxSpecialists;
      wait_timeout = p.waitTimeout;
    } // lib.optionalAttrs (p.specialistModel != null) {
      specialist_model = p.specialistModel;
    } // lib.optionalAttrs (p.lensProviders != { }) {
      lens_providers = lib.mapAttrs (_: names: map (n: "kitchen-${n}") names) p.lensProviders;
    };

  floorToml = f:
    {
      inherit (f) targets second_opinion below_other_provider;
    } // lib.optionalAttrs ((f.preferredReviewers or [ ]) != [ ]) {
      preferred_reviewers = map (n: "kitchen-${n}") f.preferredReviewers;
    };

  enrolled = map (name: "kitchen-${name}") (builtins.filter (name: effective.${name}.enable) order);

  isolatedPolicy = {
    version = if legacyOnly then 1 else 2;
    cooldown_hours = orderUp.cooldownHours;
    providers = lib.mapAttrs' (name: spec:
      lib.nameValuePair "kitchen-${name}" (policyProvider spec)
    ) effective;
    defaults = {
      coder = map (name: "kitchen-${name}") order;
      reviewer = "other-provider";
    } // lib.optionalAttrs (orderUp.reconOrder != null) {
      recon = map (name: "kitchen-${name}") orderUp.reconOrder;
    } // lib.optionalAttrs (orderUp.advisorOrder != null) {
      advisor = map (name: "kitchen-${name}") orderUp.advisorOrder;
    };
    floors = map floorToml floors;
    inherit enrolled;
  } // lib.optionalAttrs (orderUp.reconPolicy != null) {
    recon_policy = reconPolicyToml;
  } // lib.optionalAttrs (orderUp.advisorPolicy != null) {
    advisor_policy = advisorPolicyToml;
  } // lib.optionalAttrs (orderUp.reviewFanout != null) {
    review_fanout = reviewFanoutToml;
  };

  reconcile = pkgs.replaceVars ./order-up-cook-register.mjs {
    inherit manifest;
    client = "${daemon}/lib/paseo/packages/client/dist/node/index.js";
    control = "${daemon}/lib/paseo/packages/server/dist/server/server/daemon-instance.js";
    version = daemon.version;
    port = toString orderUp.paseo.port;
  };
  registry = pkgs.writeShellScriptBin "order-up-cook-providers" ''
    exec ${pkgs.nodejs}/bin/node ${reconcile} "$@"
  '';
in {
  imports = [ ./options.nix ];
  options.services.order-up-cook = {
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
    environment.etc."paseo-kitchen/agents.toml".source =
      (pkgs.formats.toml { }).generate "kitchen-isolated-agents.toml" isolatedPolicy;
    environment.systemPackages = [ registry ];
    systemd.services.order-up-cook-providers = {
      description = "Register isolated coding providers with the local daemon";
      wantedBy = [ "multi-user.target" ];
      after = [ "paseo.service" ];
      wants = [ "paseo.service" ];
      serviceConfig = {
        User = orderUp.user;
        Type = "oneshot";
        RemainAfterExit = true;
        ExecStart = "${registry}/bin/order-up-cook-providers apply";
        TimeoutStartSec = 60;
        Restart = "on-failure";
        RestartSec = 15;
        NoNewPrivileges = true;
      };
    };
  };
}
