{ pkgs, operator, providers, proxyPort }:
let
  inherit (pkgs) lib;
  providersLib = import ./providers-lib.nix { inherit lib; };

  scope = pkgs.runCommandCC "order-up-cook-ipc" { } ''
    mkdir -p "$out/bin"
    $CC -O2 -Wall -Werror ${./order-up-cook-ipc.c} -o "$out/bin/order-up-cook-ipc"
  '';
  tools = [ pkgs.bashInteractive pkgs.coreutils pkgs.gitMinimal pkgs.ripgrep pkgs.gnugrep pkgs.gnused pkgs.findutils pkgs.diffutils pkgs.bubblewrap pkgs.socat pkgs.inotify-tools ];

  managedCodex = pkgs.writeText "order-up-codex-config.toml" ''
    sandbox_mode = "workspace-write"
    approval_policy = "never"
    tool_output_token_limit = 6000
    model_auto_compact_token_limit = 200000
    model_verbosity = "low"
    model_reasoning_summary = "concise"

    [analytics]
    enabled = false

    [feedback]
    enabled = false

    [features]
    sleep_tool = false

    [sandbox_workspace_write]
    network_access = false
  '';

  # Prevent main-thread Claude Code sessions inside order-up-cook from pulling
  # base64 raster images into persistent context; subagents (`agent_id` set) may
  # inspect images directly and return a short text verdict.
  claudeReadGuard = pkgs.writeShellScript "order-up-cook-claude-read-guard" ''
    set -euo pipefail
    input=$(${pkgs.coreutils}/bin/cat)
    tool_name=$(${pkgs.jq}/bin/jq -r '.tool_name // empty' <<<"$input")
    if [[ $tool_name == Read ]]; then
      agent_id=$(${pkgs.jq}/bin/jq -r '.agent_id // empty' <<<"$input")
      file_path=$(${pkgs.jq}/bin/jq -r '.tool_input.file_path // empty' <<<"$input")
      if [[ -z $agent_id ]] && ${pkgs.gnugrep}/bin/grep -Eiq '\.(png|jpe?g|webp|gif)$' <<<"$file_path"; then
        ${pkgs.jq}/bin/jq -n --arg reason "order-up-cook: do not Read raster image files directly in the main thread (base64 image blocks persist across every later turn). Inspect images in a disposable subagent that returns a short text verdict." \
          '{hookSpecificOutput: {hookEventName: "PreToolUse", permissionDecision: "deny", permissionDecisionReason: $reason}}'
        exit 0
      fi
    fi
    exit 0
  '';

  # Line Cooks hand off before verification, so they do not sit across
  # 5-15m lab-gate waits: keep 5m prompt cache TTL to avoid 1h's 2x cache-write
  # multiplier while matching tokenHygiene context, output, tool-search, and
  # subagent caps.
  managedClaude = pkgs.writeText "order-up-claude-settings.json" (builtins.toJSON {
    autoCompactWindow = 200000;
    bashOutputMaxChars = 12000;
    promptCacheTtl = "5m";
    subagentPromptCacheTtl = "5m";
    disableClaudeAiConnectors = true;
    env = {
      CLAUDE_CODE_AUTO_COMPACT_WINDOW = "200000";
      ENABLE_TOOL_SEARCH = "true";
      CLAUDE_CODE_SUBAGENT_MODEL = "sonnet";
      CLAUDE_CODE_SUBAGENT_EFFORT = "medium";
      CLAUDE_CODE_SUBAGENT_PROMPT_CACHE_TTL = "5m";
      MAX_MCP_OUTPUT_TOKENS = "8000";
      CLAUDE_CODE_FILE_READ_MAX_OUTPUT_TOKENS = "16000";
    };
    hooks.PreToolUse = [{
      matcher = "Read";
      hooks = [{ type = "command"; command = "${claudeReadGuard}"; }];
    }];
    permissions.deny = [ "WebFetch" "WebSearch" ];
    sandbox = {
      enabled = true;
      failIfUnavailable = true;
      allowUnsandboxedCommands = false;
      network.allowedDomains = [ ];
    };
  });

  managedAntigravity = pkgs.writeText "order-up-antigravity-settings.json" (builtins.toJSON {
    toolPermission = "always-proceed";
    enableTerminalSandbox = false;
    allowNonWorkspaceAccess = false;
    artifactReviewPolicy = "always-proceed";
    permissions.deny = [ "read_url(*)" "execute_url(*)" "download_url(*)" "mcp(*)" ];
  });

  managedGemini = pkgs.writeText "order-up-gemini-system-settings.json" (builtins.toJSON {
    tools.exclude = [ "google_web_search" "web_fetch" ];
    telemetry.enabled = false;
    usageStatisticsEnabled = false;
    general.plan.enabled = true;
  });

  managedGrok = pkgs.writeText "order-up-grok-managed-config.toml" ''
    disable_web_search = true

    [cli]
    use_leader = false

    [features]
    telemetry = false
    remote_fetch = false

    [telemetry]
    trace_upload = false

    [diagnostics]
    error_reporting = false

    [experiments]
    enabled = false

    [permission]
    deny = ["WebFetch", "WebSearch"]
  '';

  managedOpencode = name: spec: pkgs.writeText "order-up-opencode-${name}.json" (builtins.toJSON {
    "$schema" = "https://opencode.ai/config.json";
    providers.${spec.opencodeProvider} =
      let
        settings =
          lib.optionalAttrs (spec.credentialFile != null) {
            apiKey = "{file:/etc/opencode-api-key}";
          }
          // lib.optionalAttrs ((spec.opencodeBaseUrl or null) != null) {
            baseURL = spec.opencodeBaseUrl;
          };
      in
      lib.optionalAttrs ((spec.opencodeProviderName or null) != null) {
        name = spec.opencodeProviderName;
      }
      // lib.optionalAttrs ((spec.opencodePackage or null) != null) {
        package = spec.opencodePackage;
      }
      // lib.optionalAttrs (settings != { }) {
        inherit settings;
      }
      // lib.optionalAttrs (spec.opencodeModels != { }) {
        models = spec.opencodeModels;
      };
    policies = [
      { action = "provider.use"; resource = "*"; effect = "deny"; }
      { action = "provider.use"; resource = spec.opencodeProvider; effect = "allow"; }
    ];
    agents.title.disabled = true;
    share = "disabled";
    update = "disable";
  });

  managedConfigFor = name: spec:
    if spec.adapter == "codex" then managedCodex
    else if spec.adapter == "claude" then managedClaude
    else if spec.adapter == "antigravity" then managedAntigravity
    else if spec.adapter == "opencode" then managedOpencode name spec
    else if spec.adapter == "gemini" then managedGemini
    else if spec.adapter == "grok" then managedGrok
    else throw "Unknown order up provider adapter: ${spec.adapter}";

  closureFor = extra: pkgs.closureInfo {
    rootPaths = tools ++ [ pkgs.cacert scope ] ++ extra;
  };

  # Work entirely in the private mount namespace. Neither the original index
  # nor new objects need to be written into the operator's repository.
  collect = pkgs.writeShellScript "kitchen-collect-patch" ''
    set -eu -o pipefail
    exec 3>&1
    (
      ulimit -c 0
      export GIT_INDEX_FILE=/tmp/index GIT_OBJECT_DIRECTORY=/tmp/objects
      export GIT_ALTERNATE_OBJECT_DIRECTORIES="$PWD/.git/objects"
      mkdir "$GIT_OBJECT_DIRECTORY"
      # Collection runs under a 512 MiB RLIMIT_AS. Git's index preload starts a
      # thread per core and each stack reservation counts against that address
      # space, so on a large checkout it fails with "unable to create threaded
      # lstat: Resource temporarily unavailable" before staging anything.
      git -c core.hooksPath=/dev/null -c core.preloadIndex=false read-tree HEAD >/dev/null
      # read-tree leaves this index without stat data, so `add -A` would re-add every
      # tracked file. The checkout's objects belong to the run's owner, and this
      # account cannot freshen them, so Git wrote a new copy of each blob and filled
      # the 64 MiB filesystem on a real repository. Refreshing compares contents and
      # records stat data without writing objects; only changed files are added.
      git -c core.hooksPath=/dev/null -c core.fsmonitor=false -c core.preloadIndex=false update-index -q --refresh >/dev/null
      if ! git -c core.hooksPath=/dev/null -c core.fsmonitor=false -c core.preloadIndex=false -c core.bigFileThreshold=4m add -A -- . ':(exclude).claude/.cc-writes' >/dev/null; then
        echo "Could not stage changes in the 64 MiB temporary filesystem" >&2
        exit 1
      fi
      if ! (ulimit -f 8192; git -c core.fsmonitor=false -c core.preloadIndex=false diff --cached --binary --no-ext-diff --no-textconv HEAD > /tmp/candidate.patch); then
        if [ "$(stat -c %s /tmp/candidate.patch)" -ge 8388608 ]; then
          echo "Patch exceeds 8 MiB" >&2
        fi
        exit 1
      fi
      cat /tmp/candidate.patch
    ) 2>&1 1>&3 | tail -c 1000 >&2
  '';

  providerEntries = lib.mapAttrs (name: spec:
    let
      managed = managedConfigFor name spec;
      exe = providersLib.executableName.${spec.adapter};
    in
    {
      adapter = spec.adapter;
      binary = lib.getExe' spec.package exe;
      closure = "${closureFor [ spec.package managed ]}/store-paths";
      managedConfig = "${managed}";
      stateDir = ".${name}";
      credentialFile = spec.credentialFile;
    }
  ) providers;

  providersManifest = pkgs.writeText "order-up-cook-launcher-providers.json" (builtins.toJSON providerEntries);

  orderUpVerifier = pkgs.callPackage ./order-up-verifier-package.nix { };

  launcherConfig = pkgs.writeText "order-up-cook-launcher-config.json" (builtins.toJSON {
    inherit operator;
    collect = "${collect}";
    collectClosure = "${closureFor [ collect ]}/store-paths";
    providersManifest = "${providersManifest}";
    ipcScope = "${scope}/bin/order-up-cook-ipc";
    bwrap = "${pkgs.bubblewrap}/bin/bwrap";
    bash = "${pkgs.bashInteractive}/bin/bash";
    envBin = "${pkgs.coreutils}/bin/env";
    caBundle = "${pkgs.cacert}/etc/ssl/certs/ca-bundle.crt";
    toolPath = lib.makeBinPath tools;
    proxy = "http://127.0.0.1:${proxyPort}";
  });

  runner = pkgs.writeShellScriptBin "order-up-cook-launch" ''
    exec ${orderUpVerifier}/bin/order-up-verifier coder-launch \
      --config ${launcherConfig} \
      --collect ${collect} \
      -- "$@"
  '';

  # Each configured provider gets a fixed entry point.
  frontend = name: pkgs.writeShellScriptBin "order-up-cook-${name}" ''
    exec /run/wrappers/bin/sudo -k -n -H -u order-up-cook -- \
      ${runner}/bin/order-up-cook-launch ${lib.escapeShellArg name} "''${PASEO_AGENT_CWD:-}" "$@"
  '';
in {
  command = "${runner}/bin/order-up-cook-launch";
  clients = map frontend (builtins.attrNames providers) ++ [
    (pkgs.writeShellScriptBin "order-up-cook-patch" ''
      exec /run/wrappers/bin/sudo -k -n -H -u order-up-cook -- \
        ${runner}/bin/order-up-cook-launch patch "$@"
    '')
  ];
}
