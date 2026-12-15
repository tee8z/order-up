{ config, lib, pkgs, orderUpPaseoPackage ? null, ... }:
# Turnkey Paseo daemon service for order up (`services.order-up.paseo.manage = true`).
# Runs Paseo on loopback only as the operator account with `paseo-agents.slice`
# memory isolation and a required EnvironmentFile password so it never starts open.
# Kept opt-in so hosts running their own `services.paseo` module do not collide.
let
  cfg = config.services.order-up;
  p = cfg.paseo;
  lific = cfg.lific;
  enabled = cfg.enable && p.manage;
  user = cfg.user;
  homeDir = config.users.users.${user}.home or "/home/${user}";
  effectivePkg =
    if p.package != null then
      p.package
    else
      orderUpPaseoPackage;
  effectiveLificUrl =
    if lific.mode == "local" then
      (if lific.url != null then lific.url else "http://127.0.0.1:${toString lific.port}")
    else if lific.mode == "remote" then
      lific.url
    else
      null;
  normalizedPublicUrl =
    if cfg.publicUrl == null then
      null
    else
      "${lib.removeSuffix "/" cfg.publicUrl}/";
  envDir = builtins.dirOf p.environmentFile;
in
{
  imports = [ ./options.nix ];

  config = lib.mkMerge [
    (lib.mkIf (cfg.enable && p.manage && orderUpPaseoPackage != null) {
      services.order-up.paseo.package = lib.mkDefault orderUpPaseoPackage;
    })
    {
      assertions = [
        {
          assertion = !enabled || effectivePkg != null;
          message = "services.order-up.paseo.manage = true requires services.order-up.paseo.package (or importing order up via its flake nixosModules.default / allInOne).";
        }
        {
          assertion = !enabled || !(lib.hasPrefix "/nix/store/" p.environmentFile);
          message = "services.order-up.paseo.environmentFile must point to a runtime secret outside /nix/store.";
        }
      ];
    }
    (lib.mkIf enabled {
      environment.systemPackages = [ effectivePkg ];

      systemd.oomd.enable = lib.mkDefault true;
      systemd.user.slices.paseo-agents = {
        description = "Coding agents launched by Paseo, isolated from paseo.service";
        sliceConfig = {
          MemoryHigh = p.agentsMemoryHigh;
          MemoryMax = p.agentsMemoryMax;
          MemorySwapMax = p.agentsMemorySwapMax;
          ManagedOOMMemoryPressure = "kill";
          ManagedOOMMemoryPressureLimit = p.agentsOomPressureLimit;
        };
      };

      systemd.services.paseo-password = lib.mkIf p.autoGeneratePassword {
        description = "Create the initial Paseo daemon password file for order up";
        before = [ "paseo.service" ];
        requiredBy = [ "paseo.service" ];
        serviceConfig = {
          Type = "oneshot";
          RemainAfterExit = true;
          UMask = "0077";
        };
        script = ''
          install -d -m 0700 ${lib.escapeShellArg envDir}
          if [ ! -s ${lib.escapeShellArg p.environmentFile} ]; then
            pw=$(${pkgs.openssl}/bin/openssl rand -hex 32)
            printf 'PASEO_PASSWORD=%s\n' "$pw" > ${lib.escapeShellArg p.environmentFile}
          fi
          chmod 0600 ${lib.escapeShellArg p.environmentFile}
        '';
      };

      systemd.services.paseo = {
        description = "Paseo - self-hosted daemon for AI coding agents (managed by order up)";
        wantedBy = [ "multi-user.target" ];
        after = [ "network.target" ] ++ lib.optional (lific.mode == "local") "lific.service";
        # Restarting paseo.service interrupts active coding sessions.
        restartIfChanged = false;
        environment =
          {
            PASEO_HOME = "${homeDir}/.paseo";
            PASEO_LISTEN = "127.0.0.1:${toString p.port}";
            PASEO_TRUSTED_PROXIES = p.trustedProxies;
            PASEO_WEB_UI_ENABLED = if p.webUi then "true" else "false";
            PATH = lib.mkForce "${homeDir}/.nix-profile/bin:${homeDir}/.local/state/nix/profile/bin:/etc/profiles/per-user/${user}/bin:/run/current-system/sw/bin:/run/wrappers/bin:/nix/var/nix/profiles/default/bin";
          }
          // lib.optionalAttrs (p.hostnames != [ ]) {
            PASEO_HOSTNAMES = lib.concatStringsSep "," p.hostnames;
          }
          // lib.optionalAttrs cfg.server.enable {
            ORDER_UP_SERVER_API = "http://127.0.0.1:${toString cfg.server.port}";
            ORDERUP_SERVER_API = "http://127.0.0.1:${toString cfg.server.port}";
          }
          // lib.optionalAttrs cfg.board.enable {
            ORDER_UP_BOARD_API = "http://127.0.0.1:${toString cfg.board.port}/api/board.json";
            ORDERUP_BOARD_API = "http://127.0.0.1:${toString cfg.board.port}/api/board.json";
          }
          // lib.optionalAttrs (effectiveLificUrl != null) {
            ORDER_UP_LIFIC_URL = effectiveLificUrl;
            ORDERUP_LIFIC_URL = effectiveLificUrl;
          }
          // lib.optionalAttrs (cfg.hostAlias != null) {
            ORDER_UP_HOST_ALIAS = cfg.hostAlias;
            ORDERUP_HOST_ALIAS = cfg.hostAlias;
          }
          // lib.optionalAttrs (normalizedPublicUrl != null) {
            ORDER_UP_URL = normalizedPublicUrl;
            ORDERUP_URL = normalizedPublicUrl;
            ORDER_UP_BOARD_URL = "${normalizedPublicUrl}builder/";
            ORDERUP_BOARD_URL = "${normalizedPublicUrl}builder/";
          }
          // lib.optionalAttrs (cfg.agentTools.enable && cfg.agentTools.tokenHygiene.enable) cfg.agentTools.tokenHygiene.claude.env
          // p.extraEnvironment;
        serviceConfig = {
          Type = "simple";
          User = user;
          Group = p.group;
          EnvironmentFile = p.environmentFile;
          ExecStart = "${effectivePkg}/bin/paseo-server" + lib.optionalString (!p.relay) " --no-relay";
          Restart = "on-failure";
          RestartSec = 5;
          TimeoutStopSec = 15;
          KillSignal = "SIGTERM";
          MemoryLow = p.daemonMemoryLow;
          MemoryHigh = p.daemonMemoryHigh;
          MemoryMax = p.daemonMemoryMax;
          MemorySwapMax = p.daemonMemorySwapMax;
          OOMScoreAdjust = -200;
        };
      };
    })
  ];
}
