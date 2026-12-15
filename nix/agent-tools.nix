{ config, lib, pkgs, ... }:
let
  orderUp = config.services.order-up;
  tools = orderUp.agentTools;
  daemon = orderUp.paseo.package;
  paseoBin = if daemon != null then "${daemon}/bin/paseo" else "paseo";
  orderUpGate = pkgs.callPackage ./order-up-gate-package.nix { };
  orderUpVerifier = pkgs.callPackage ./order-up-verifier-package.nix { };

  labJobRun = pkgs.writeShellApplication {
    name = "lab-job-run";
    runtimeInputs = [ pkgs.systemd ];
    text = ''
      exec ${orderUpGate}/bin/order-up-gate job-run "$@"
    '';
  };

  labJob = pkgs.writeShellApplication {
    name = "lab-job";
    runtimeInputs = [ pkgs.systemd pkgs.coreutils ];
    text = ''
      usage() {
        cat >&2 <<'EOF'
      Usage: lab-job [--notify | --no-notify | --notify-agent ID] NAME [-p PROPERTY=VALUE]... -- COMMAND [ARG...]

      Runs COMMAND as the user service lab-job-NAME in the user slice, outside
      paseo.service and paseo-agents.slice, from this directory and with this
      environment. Records exit status to ~/.local/state/lab-job/NAME.json and,
      when PASEO_AGENT_ID is set (unless --no-notify), sends one queued Paseo
      message on completion so the caller can end its turn instead of polling.
        lab-job-wait NAME                       block until finished (short jobs)
        journalctl --user -u lab-job-NAME -f    follow its output
        systemctl --user status lab-job-NAME    check on it
        systemctl --user stop lab-job-NAME      stop it and everything it started
      EOF
        exit 2
      }
      name=""
      notify_mode="auto"
      notify_override=""
      properties=()
      while [[ $# -gt 0 && $1 != -- ]]; do
        case "$1" in
          --notify)
            notify_mode="auto"
            shift
            ;;
          --no-notify)
            notify_mode="off"
            shift
            ;;
          --notify-agent)
            [[ $# -ge 2 ]] || usage
            notify_mode="explicit"
            notify_override=$2
            shift 2
            ;;
          -p)
            [[ $# -ge 2 ]] || usage
            properties+=(-p "$2")
            shift 2
            ;;
          -*)
            usage
            ;;
          *)
            if [[ -n "$name" ]]; then
              usage
            fi
            name=$1
            shift
            ;;
        esac
      done
      [[ -n "$name" && $# -ge 2 && $1 == -- ]] || usage
      shift
      if ! [[ $name =~ ^[A-Za-z0-9_.-]+$ ]]; then
        echo "lab-job: NAME may contain only letters, digits, '.', '_' and '-'" >&2
        exit 2
      fi
      unit=lab-job-$name
      # paseo.service has no login session, so name the user manager's bus.
      XDG_RUNTIME_DIR=''${XDG_RUNTIME_DIR:-/run/user/$(id -u)}
      export XDG_RUNTIME_DIR
      case "$notify_mode" in
        off) notify_agent="" ;;
        explicit) notify_agent=$notify_override ;;
        *) notify_agent=''${PASEO_AGENT_ID:-} ;;
      esac
      LAB_JOB_NOTIFY_AGENT=$notify_agent
      LAB_JOB_PASEO_BIN=''${LAB_JOB_PASEO_BIN:-${paseoBin}}
      export LAB_JOB_NOTIFY_AGENT LAB_JOB_PASEO_BIN
      # Pass the environment by name: the values go over D-Bus, not onto a
      # command line. The service manager's own variables and credentials stay.
      passthrough=()
      while IFS= read -r -d "" entry; do
        var=''${entry%%=*}
        case $var in
          INVOCATION_ID | JOURNAL_STREAM | MANAGERPID | SYSTEMD_EXEC_PID | NOTIFY_SOCKET | LISTEN_* | \
            MEMORY_PRESSURE_* | XDG_RUNTIME_DIR | DBUS_SESSION_BUS_ADDRESS | *PASSWORD* | *SECRET* | *TOKEN*) ;;
          *) passthrough+=(-E "$var") ;;
        esac
      done < <(env -0)
      systemd-run --user --unit="$unit" --collect --same-dir --quiet \
        -p CPUWeight=50 "''${properties[@]}" "''${passthrough[@]}" -- \
        ${labJobRun}/bin/lab-job-run "$name" -- "$@"
      echo "lab-job: started $unit outside paseo.service"
      if [[ -n "$notify_agent" ]]; then
        echo "  notify: Paseo agent $notify_agent (queued on exit)"
      fi
      echo "  state:  ~/.local/state/lab-job/$name.json"
      echo "  wait:   lab-job-wait $name"
      echo "  follow: journalctl --user -u $unit -f"
      echo "  stop:   systemctl --user stop $unit"
    '';
  };

  labJobWait = pkgs.writeShellApplication {
    name = "lab-job-wait";
    runtimeInputs = [ pkgs.systemd ];
    text = ''
      exec ${orderUpGate}/bin/order-up-gate job-wait "$@"
    '';
  };

  paseoHandoff = pkgs.writeShellApplication {
    name = "paseo-handoff";
    runtimeInputs = [ pkgs.gitMinimal ];
    text = ''
      export LAB_JOB_PASEO_BIN="''${LAB_JOB_PASEO_BIN:-${paseoBin}}"
      exec ${orderUpGate}/bin/order-up-gate paseo-handoff "$@"
    '';
  };

  paseoJobGuard = pkgs.writeShellApplication {
    name = "paseo-job-guard";
    runtimeInputs = [ pkgs.jq pkgs.gnugrep ];
    text = builtins.readFile ./paseo-job-guard.sh;
  };

  orderUpCommitMsgHook = pkgs.writeShellApplication {
    name = "commit-msg";
    runtimeInputs = [ pkgs.gitMinimal pkgs.gawk pkgs.gnugrep ];
    text = builtins.readFile ./order-up-commit-msg.sh;
  };

  orderUpPrePushHook = pkgs.writeShellApplication {
    name = "pre-push";
    runtimeInputs = [ pkgs.gitMinimal pkgs.curl pkgs.jq ];
    text = builtins.readFile ./order-up-pre-push.sh;
  };

  orderUpGitHooks = pkgs.runCommand "order-up-git-hooks" { } ''
    mkdir -p "$out"
    ln -s ${orderUpCommitMsgHook}/bin/commit-msg "$out/commit-msg"
    ln -s ${orderUpPrePushHook}/bin/pre-push "$out/pre-push"
  '';

  orderUpGit = pkgs.writeShellApplication {
    name = "order-up-git";
    runtimeInputs = [ pkgs.gitMinimal pkgs.gnugrep pkgs.coreutils ];
    text = builtins.readFile ./order-up-git.sh;
  };

  orderUpPr = pkgs.writeShellApplication {
    name = "order-up-pr";
    runtimeInputs = [ pkgs.gh pkgs.jq pkgs.curl pkgs.coreutils pkgs.gitMinimal orderUpVerifier ];
    text = ''
      ORDER_UP_DEFAULT_TYPES_DIR=''${ORDER_UP_DEFAULT_TYPES_DIR:-${../kitchen/types}}
      ${builtins.readFile ./order-up-pr.sh}
    '';
  };

  orderUpTests = pkgs.writeShellApplication {
    name = "order-up-tests";
    runtimeInputs = [ pkgs.curl pkgs.jq pkgs.gitMinimal pkgs.findutils pkgs.coreutils ];
    text = builtins.readFile ./order-up-tests.sh;
  };

  orderUpDocCheck = pkgs.writeShellApplication {
    name = "order-up-doc-check";
    runtimeInputs = [ pkgs.gitMinimal pkgs.gawk pkgs.findutils pkgs.coreutils ];
    text = builtins.readFile ./order-up-doc-check.sh;
  };

  orderUpAuditScan = pkgs.writeShellApplication {
    name = "order-up-audit-scan";
    runtimeInputs = [ pkgs.ripgrep pkgs.gawk pkgs.gnused pkgs.coreutils ];
    text = builtins.readFile ./order-up-audit-scan.sh;
  };

  orderUpWorktree = pkgs.writeShellApplication {
    name = "order-up-worktree";
    runtimeInputs = [ pkgs.gitMinimal pkgs.gh ];
    text = ''
      exec ${orderUpGate}/bin/order-up-gate worktree "$@"
    '';
  };

  hygiene = tools.tokenHygiene;
  guardExe = lib.getExe tools.jobGuardPackage;
  claudeEnv =
    {
      CLAUDE_CODE_AUTO_COMPACT_WINDOW = toString hygiene.autoCompactWindow;
      CLAUDE_CODE_SUBAGENT_PROMPT_CACHE_TTL = hygiene.claude.subagentPromptCacheTtl;
      MAX_MCP_OUTPUT_TOKENS = toString hygiene.claude.maxMcpOutputTokens;
      CLAUDE_CODE_FILE_READ_MAX_OUTPUT_TOKENS = toString hygiene.claude.fileReadMaxOutputTokens;
    }
    // lib.optionalAttrs hygiene.claude.enableToolSearch {
      ENABLE_TOOL_SEARCH = "true";
    }
    // lib.optionalAttrs hygiene.claude.promptCaching1h {
      ENABLE_PROMPT_CACHING_1H = "1";
    }
    // lib.optionalAttrs (hygiene.claude.subagentModel != null) {
      CLAUDE_CODE_SUBAGENT_MODEL = hygiene.claude.subagentModel;
    }
    // lib.optionalAttrs (hygiene.claude.subagentEffort != null) {
      CLAUDE_CODE_SUBAGENT_EFFORT = hygiene.claude.subagentEffort;
    };
  claudeManagedSettings =
    {
      autoCompactWindow = hygiene.autoCompactWindow;
      bashOutputMaxChars = hygiene.claude.bashOutputMaxChars;
      subagentPromptCacheTtl = hygiene.claude.subagentPromptCacheTtl;
      disableClaudeAiConnectors = hygiene.claude.disableClaudeAiConnectors;
      env = claudeEnv;
      hooks.PreToolUse = [{
        matcher = "Bash|Monitor|Read";
        hooks = [{ type = "command"; command = guardExe; }];
      }];
    }
    // lib.optionalAttrs hygiene.claude.promptCaching1h {
      promptCacheTtl = "1h";
    };
  codexConfigText =
    ''
      tool_output_token_limit = ${toString hygiene.codex.toolOutputTokenLimit}
      model_auto_compact_token_limit = ${toString hygiene.autoCompactWindow}
      model_verbosity = ${builtins.toJSON hygiene.codex.modelVerbosity}
      model_reasoning_summary = ${builtins.toJSON hygiene.codex.modelReasoningSummary}
    ''
    + lib.optionalString hygiene.codex.disableSleepTool ''

      [features]
      sleep_tool = false
    ''
    + ''

      [[hooks.PreToolUse]]
      matcher = "Bash"
      hooks = [{ type = "command", command = ${builtins.toJSON guardExe}, timeout = 10 }]
    '';
  antigravityHooksJson = builtins.toJSON {
    paseo-job-guard.PreToolUse = [{
      matcher = "run_command|schedule";
      hooks = [{
        type = "command";
        command = guardExe;
        timeout = 10;
      }];
    }];
  };

  promptText = orderUp.paseo.appendSystemPrompt;
  promptFile = pkgs.writeText "order-up-paseo-append-prompt.txt" (if promptText == null then "" else promptText);
  promptReconciler = pkgs.replaceVars ./paseo-daemon-prompt.mjs {
    inherit promptFile;
    client = "${daemon}/lib/paseo/packages/client/dist/node/index.js";
    control = "${daemon}/lib/paseo/packages/server/dist/server/server/daemon-instance.js";
    version = daemon.version;
    port = toString orderUp.paseo.port;
  };
in
{
  imports = [ ./options.nix ];

  config = lib.mkMerge [
    {
      services.order-up.agentTools.jobGuardPackage = lib.mkDefault paseoJobGuard;
      services.order-up.agentTools.gitHooks.package = orderUpGitHooks;
      services.order-up.agentTools.tokenHygiene = {
        claude = {
          env = claudeEnv;
          managedSettings = claudeManagedSettings;
        };
        codex.configText = codexConfigText;
        antigravity.hooksJson = antigravityHooksJson;
      };
    }
    (lib.mkIf (orderUp.enable && tools.enable) {
      environment.systemPackages = [ labJob labJobWait paseoHandoff paseoJobGuard orderUpGit orderUpPr orderUpTests orderUpDocCheck orderUpAuditScan orderUpWorktree ];
    })
    (lib.mkIf (orderUp.enable && tools.enable && tools.gitHooks.enable) {
      programs.git.enable = lib.mkDefault true;
      programs.git.config = [{
        core.hooksPath = "${orderUpGitHooks}";
      }];
    })
    (lib.mkIf (orderUp.enable && tools.enable && hygiene.enable) {
      environment.sessionVariables = lib.mapAttrs (_: lib.mkDefault) claudeEnv;
      environment.etc."claude-code/managed-settings.json".text = lib.mkDefault (builtins.toJSON claudeManagedSettings);
      environment.etc."codex/config.toml".text = lib.mkDefault codexConfigText;
      environment.etc."lab-agents/antigravity-hooks.json".text = lib.mkDefault antigravityHooksJson;
    })
    (lib.mkIf (orderUp.enable && tools.enable && hygiene.enable && hygiene.antigravity.installUserHook) {
      systemd.services.order-up-antigravity-hooks = {
        description = "Link Antigravity global hooks.json to order up's paseo-job-guard";
        wantedBy = [ "multi-user.target" ];
        serviceConfig = {
          User = orderUp.user;
          Type = "oneshot";
          RemainAfterExit = true;
          NoNewPrivileges = true;
        };
        script = ''
          install -d -m 0700 "$HOME/.gemini" "$HOME/.gemini/config"
          if [ ! -e "$HOME/.gemini/config/hooks.json" ] || [ -L "$HOME/.gemini/config/hooks.json" ]; then
            ln -sfn /etc/lab-agents/antigravity-hooks.json "$HOME/.gemini/config/hooks.json"
          fi
        '';
      };
    })
    (lib.mkIf (orderUp.enable && daemon != null && promptText != null) {
      systemd.services.order-up-paseo-prompt = {
        description = "Reconcile Paseo daemon appendSystemPrompt for order up agent efficiency";
        wantedBy = [ "multi-user.target" ];
        after = [ "paseo.service" ];
        wants = [ "paseo.service" ];
        serviceConfig = {
          User = orderUp.user;
          Type = "oneshot";
          RemainAfterExit = true;
          ExecStart = "${pkgs.nodejs}/bin/node ${promptReconciler}";
          TimeoutStartSec = 60;
          Restart = "on-failure";
          RestartSec = 15;
          NoNewPrivileges = true;
        };
      };
    })
  ];
}
