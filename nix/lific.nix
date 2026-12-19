{ config, lib, pkgs, ... }:
# Turnkey Lific issue tracker & human inbox integration for order up.
# Supports three modes via `services.order-up.lific.mode`:
# - "local": runs a hardened loopback `lific.service` on this host and installs
#   `lific` + `order-up-lific-mcp`.
# - "remote": connects to a Lific instance on another server (`lific.url`) and
#   installs `lific` + `order-up-lific-mcp` without running a local service.
# - "disabled": leaves Lific unmanaged.
let
  cfg = config.services.order-up;
  lific = cfg.lific;
  isLocal = lific.mode == "local";
  isRemote = lific.mode == "remote";
  isActive = cfg.enable && (isLocal || isRemote);

  effectiveUrl =
    if lific.url != null then
      lific.url
    else
      "http://127.0.0.1:${toString lific.port}";

  publicUrl =
    if lific.publicUrl != null then
      lific.publicUrl
    else
      effectiveUrl;

  configuration = (pkgs.formats.toml { }).generate "lific.toml" {
    server = {
      host = "127.0.0.1";
      inherit (lific) port;
      public_url = publicUrl;
      cors_origins = [ publicUrl ];
      trusted_proxies = [ "127.0.0.1" ];
    };
    database.path = "/var/lib/lific/lific.db";
    auth = {
      required = true;
      allow_signup = false;
    };
    backup = {
      enabled = true;
      dir = "backups";
      interval_minutes = 60;
      retain = 24;
    };
  };

  mcpHelper = pkgs.writeShellApplication {
    name = "order-up-lific-mcp";
    runtimeInputs = [ lific.package ];
    text = ''
      case "''${1:-}" in
        codex|claude-code|opencode|antigravity) provider=$1 ;;
        *) echo 'Usage: order-up-lific-mcp codex|claude-code|opencode|antigravity' >&2; exit 2 ;;
      esac
      key_file="$HOME/.config/lific/$provider.key"
      if [[ ! -s "$key_file" ]]; then
        echo "Save this provider's Lific bot key in $key_file (mode 0600)." >&2
        exit 1
      fi
      LIFIC_API_KEY=$(<"$key_file")
      export LIFIC_API_KEY
      exec lific mcp --remote --url ${lib.escapeShellArg effectiveUrl}
    '';
  };

  passwordDir = builtins.dirOf lific.passwordFile;
in
{
  imports = [ ./options.nix ];

  config = lib.mkMerge [
    {
      assertions = [
        {
          assertion = !cfg.enable || !isRemote || (lific.url != null && lific.url != "");
          message = "services.order-up.lific.mode = \"remote\" requires services.order-up.lific.url to be set.";
        }
        {
          assertion = !cfg.enable || !isLocal || !(lib.hasPrefix "/nix/store/" lific.passwordFile);
          message = "services.order-up.lific.passwordFile must point to a runtime secret outside /nix/store.";
        }
      ];
    }
    (lib.mkIf isActive {
      environment.systemPackages = [ lific.package mcpHelper ] ++ lib.optional isLocal pkgs.sqlite;

      environment.etc."lab-agents/AGENTS.md".text = lib.mkIf lific.appendAgentsMd (lib.mkAfter ''

        ## Lific work tracking

        - When Lific MCP is connected, read the project briefing first, take unblocked work via `list_issues(workable=true)`, keep issues/plans updated with Paseo link, repo, branch, and verification evidence (no credentials/raw transcripts), and mark done only when unblocked with evidence.
        - For owner decisions/actions, add a person blocker for `${cfg.user}` with exact question, options, and next step.
      '');
    })
    (lib.mkIf (cfg.enable && isLocal) {
      users.users.lific = {
        isSystemUser = true;
        group = "lific";
      };
      users.groups.lific = { };

      systemd.services.lific-password = lib.mkIf lific.autoGeneratePassword {
        description = "Create the initial Lific administrator password for order up";
        before = [ "lific.service" ];
        requiredBy = [ "lific.service" ];
        serviceConfig = {
          Type = "oneshot";
          RemainAfterExit = true;
          UMask = "0077";
        };
        script = ''
          install -d -m 0700 ${lib.escapeShellArg passwordDir}
          if [ ! -s ${lib.escapeShellArg lific.passwordFile} ]; then
            ${pkgs.openssl}/bin/openssl rand -hex 32 > ${lib.escapeShellArg lific.passwordFile}
          fi
          chmod 0600 ${lib.escapeShellArg lific.passwordFile}
        '';
      };

      systemd.services.lific = {
        description = "Lific agent work tracker and human inbox (managed by order up)";
        wantedBy = [ "multi-user.target" ];
        after = [ "network.target" ];
        # Lific opens configs with O_NOFOLLOW and requires mode 0600.
        preStart = ''
          install -m 0600 ${configuration} /run/lific/lific.toml
          if [ -e /var/lib/lific/initialized ] && [ ! -s /var/lib/lific/lific.db ]; then
            echo 'Lific database is missing. Restore it before starting; refusing an empty replacement.' >&2
            exit 1
          fi
        '';
        postStart = ''
          # Check again on watcher startup as well as filesystem events so
          # a database written while the watch is being installed is seen.
          if [ ! -s /var/lib/lific/lific.db ]; then
            coproc dbwatch { exec ${pkgs.inotify-tools}/bin/inotifywait -m -e create,modify,moved_to /var/lib/lific 2>&1; }
            watcher=$dbwatch_PID
            trap 'kill "$watcher" 2>/dev/null || :; wait "$watcher" 2>/dev/null || :' EXIT
            while [ ! -s /var/lib/lific/lific.db ]; do
              IFS= read -r -u "''${dbwatch[0]}" _ || exit 1
            done
          fi
          touch /var/lib/lific/initialized
        '';
        script = ''
          export LIFIC_INIT_ADMIN_NAME=${lib.escapeShellArg lific.adminUser}
          LIFIC_INIT_ADMIN_PASSWORD=$(cat "$CREDENTIALS_DIRECTORY/admin-password")
          export LIFIC_INIT_ADMIN_PASSWORD
          exec ${lib.getExe lific.package} --config /run/lific/lific.toml start --init-if-missing
        '';
        serviceConfig = {
          User = "lific";
          Group = "lific";
          StateDirectory = "lific";
          StateDirectoryMode = "0700";
          RuntimeDirectory = "lific";
          RuntimeDirectoryMode = "0700";
          WorkingDirectory = "/var/lib/lific";
          LoadCredential = [ "admin-password:${lific.passwordFile}" ];
          Restart = "on-failure";
          RestartSec = 5;
          TimeoutStartSec = 30;
          UMask = "0077";
          NoNewPrivileges = true;
          PrivateTmp = true;
          PrivateDevices = true;
          ProtectSystem = "strict";
          ProtectHome = true;
          ProtectKernelTunables = true;
          ProtectKernelModules = true;
          ProtectControlGroups = true;
          RestrictSUIDSGID = true;
          CapabilityBoundingSet = "";
          RestrictAddressFamilies = [ "AF_UNIX" "AF_INET" "AF_INET6" ];
          MemoryHigh = "384M";
          MemoryMax = "768M";
          TasksMax = 64;
        };
      };
    })
  ];
}
