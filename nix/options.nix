{ config, lib, pkgs, ... }:
# The host values the order up modules read. Each module imports this file,
# so a host may import any one of them. Legacy `services.orderup.*` options
# are aliased to `services.order-up.*` via `lib.mkAliasOptionModule` for a
# zero-breakage host transition.
let
  providersLib = import ./providers-lib.nix { inherit lib; };
  hostNameType = lib.types.strMatching "^[A-Za-z0-9]([A-Za-z0-9.-]*[A-Za-z0-9])?$";

  legacyLeafPaths = [
    [ "enable" ]
    [ "user" ]
    [ "hostAlias" ]
    [ "publicUrl" ]
    [ "paseo" "manage" ]
    [ "paseo" "port" ]
    [ "paseo" "package" ]
    [ "paseo" "group" ]
    [ "paseo" "hostnames" ]
    [ "paseo" "environmentFile" ]
    [ "paseo" "autoGeneratePassword" ]
    [ "paseo" "webUi" ]
    [ "paseo" "relay" ]
    [ "paseo" "trustedProxies" ]
    [ "paseo" "extraEnvironment" ]
    [ "paseo" "daemonMemoryLow" ]
    [ "paseo" "daemonMemoryHigh" ]
    [ "paseo" "daemonMemoryMax" ]
    [ "paseo" "daemonMemorySwapMax" ]
    [ "paseo" "agentsMemoryHigh" ]
    [ "paseo" "agentsMemoryMax" ]
    [ "paseo" "agentsMemorySwapMax" ]
    [ "paseo" "agentsOomPressureLimit" ]
    [ "paseo" "appendSystemPrompt" ]
    [ "lific" "mode" ]
    [ "lific" "package" ]
    [ "lific" "port" ]
    [ "lific" "url" ]
    [ "lific" "publicUrl" ]
    [ "lific" "adminUser" ]
    [ "lific" "passwordFile" ]
    [ "lific" "autoGeneratePassword" ]
    [ "lific" "appendAgentsMd" ]
    [ "agentTools" "enable" ]
    [ "agentTools" "jobGuardPackage" ]
    [ "providers" ]
    [ "defaults" "coder" ]
    [ "cooldownHours" ]
    [ "floors" ]
    [ "board" "enable" ]
    [ "board" "package" ]
    [ "board" "port" ]
    [ "board" "allowedHosts" ]
    [ "board" "memoryMax" ]
    [ "board" "policyFile" ]
    [ "board" "paseoUrl" ]
    [ "server" "enable" ]
    [ "server" "package" ]
    [ "server" "port" ]
    [ "server" "allowedHosts" ]
    [ "server" "dbPath" ]
    [ "server" "forecastsDbPath" ]
    [ "server" "projectsFile" ]
    [ "server" "policyFile" ]
    [ "server" "paseoUrl" ]
    [ "server" "memoryMax" ]
    [ "server" "readWrite" ]
    [ "server" "controller" ]
    [ "server" "configFile" ]
    [ "autodeploy" "enable" ]
    [ "autodeploy" "repo" ]
    [ "autodeploy" "branch" ]
    [ "autodeploy" "pluginDir" ]
    [ "autodeploy" "interval" ]
    [ "autodeploy" "boardEnabled" ]
    [ "autodeploy" "boardPort" ]
    [ "autodeploy" "hostRevisionFile" ]
  ];

  providerModule = lib.types.submodule ({ name, config, ... }: {
    options = {
      adapter = lib.mkOption {
        type = lib.types.enum providersLib.adapters;
        description = ''
          Reviewed agent CLI adapter that sandboxes and launches this provider:
          `codex`, `claude`, `antigravity`, `opencode`, `gemini`, or `grok`.
        '';
      };
      package = lib.mkOption {
        type = lib.types.package;
        description = "Package providing the agent CLI binary for this adapter.";
      };
      enable = lib.mkOption {
        type = lib.types.bool;
        default = true;
        description = "Enroll this provider in order up's active provider list and enable it in Paseo.";
      };
      label = lib.mkOption {
        type = lib.types.str;
        default = providersLib.defaultLabel name;
        description = "Human-readable label shown in Paseo.";
      };
      models = lib.mkOption {
        type = lib.types.listOf lib.types.str;
        description = "Pinned model IDs offered by this provider.";
      };
      reviewModel = lib.mkOption {
        type = lib.types.str;
        default = if config.models != [ ] then builtins.head config.models else "";
        defaultText = lib.literalExpression "builtins.head config.models";
        description = "Preferred model ID for independent reviews. Must appear in `models`.";
      };
      reconModel = lib.mkOption {
        type = lib.types.nullOr lib.types.str;
        default = null;
        description = "Optional lightweight model ID for fast read-only reconnaissance and triage. Must appear in `models` unless `catalog = true`.";
      };
      advisorModel = lib.mkOption {
        type = lib.types.nullOr lib.types.str;
        default = null;
        description = "Optional model ID for on-call cross-provider advisor consultations. Must appear in `models` unless `catalog = true`.";
      };
      review = lib.mkOption {
        type = lib.types.nullOr lib.types.bool;
        default = null;
        description = "Optional override controlling whether this provider is eligible for independent code reviews (`null` uses controller default `true`).";
      };
      recon = lib.mkOption {
        type = lib.types.nullOr lib.types.bool;
        default = null;
        description = "Optional override controlling whether this provider is eligible for fast read-only reconnaissance (`null` uses controller default `true`).";
      };
      advisor = lib.mkOption {
        type = lib.types.nullOr lib.types.bool;
        default = null;
        description = "Optional override controlling whether this provider is eligible for on-call advisor consultations (`null` falls back to `review`, then `true`).";
      };
      family = lib.mkOption {
        type = lib.types.str;
        default = providersLib.cliFamily.${config.adapter} or "";
        description = "Default model vendor family (for example `openai`, `anthropic`, `google`, `moonshotai`).";
      };
      modelFamilies = lib.mkOption {
        type = lib.types.attrsOf lib.types.str;
        default = { };
        description = "Per-model family overrides when a provider serves models from multiple vendors.";
      };
      catalog = lib.mkOption {
        type = lib.types.bool;
        default = false;
        description = ''
          Allow selecting any model from this provider's live Paseo catalog in
          addition to its pinned `models`. Codex and Claude models use their
          adapter's family. For Antigravity, direct Gemini and Claude model IDs
          identify the family. Routed models use the `<route>/<vendor>/<model>`
          slug.
        '';
      };
      dataTier = lib.mkOption {
        type = lib.types.nullOr (lib.types.enum [ "public" "private" "confidential" ]);
        default = null;
        description = ''
          Optional maximum target data sensitivity tier this provider's
          subscription terms are cleared for (`"public"`, `"private"`, or
          `"confidential"`). Emitted as `max_data_tier` in `agents.toml` so the
          controller blocks lower-tier subscriptions from higher-sensitivity
          targets across coding, review, specialist fan-out, tie-breaker,
          advisor, and recon roles.
        '';
      };
      proxyHosts = lib.mkOption {
        type = lib.types.listOf lib.types.str;
        default =
          if config.localProxyPort != null then [ ]
          else providersLib.defaultProxyHosts.${config.adapter};
        defaultText = lib.literalExpression "default proxy hosts for the chosen adapter (empty when localProxyPort is set)";
        description = "HTTPS hostnames the Squid model proxy allows for this provider.";
      };
      localProxyPort = lib.mkOption {
        type = lib.types.nullOr (lib.types.ints.between 1 1023);
        default = null;
        description = ''
          Optional privileged loopback TCP port (`1..1023`, excluding Squid's
          port `841`) on `127.0.0.1` for a dedicated host-side model proxy
          (such as `maple-proxy` running with `CAP_NET_BIND_SERVICE`) that
          `order-up-cook` may connect to directly in `nftables`. Requiring a
          privileged port prevents unprivileged local users from squatting on
          the listener while the proxy daemon is stopped or restarting. Used
          only when `adapter = "opencode"`.
        '';
      };
      credentialFile = lib.mkOption {
        type = lib.types.nullOr lib.types.str;
        default = providersLib.defaultCredentialFile name config.adapter;
        defaultText = lib.literalExpression "default credential file name for the chosen adapter";
        description = ''
          Filename under `/var/lib/order-up-cook/home` for file-backed API keys
          or setup tokens, or `null` when the adapter keeps its sign-in inside
          its own state directory.
        '';
      };
      opencodeProvider = lib.mkOption {
        type = lib.types.str;
        default = name;
        description = "Provider ID inside OpenCode's managed config (for example `openrouter` or `maple`). Used only when `adapter = \"opencode\"`.";
      };
      opencodeProviderName = lib.mkOption {
        type = lib.types.nullOr lib.types.str;
        default = null;
        description = "Optional display name (`providers.<id>.name`) inside OpenCode's managed config. Used only when `adapter = \"opencode\"`.";
      };
      opencodePackage = lib.mkOption {
        type = lib.types.nullOr lib.types.str;
        default = null;
        description = "Optional provider driver package (`providers.<id>.package`, for example `@opencode/ai/providers/openai-compatible`) inside OpenCode's managed config. Used only when `adapter = \"opencode\"`.";
      };
      opencodeBaseUrl = lib.mkOption {
        type = lib.types.nullOr (lib.types.strMatching "^https?://(\\[[0-9A-Fa-f:]+]|[A-Za-z0-9._-]+)(:[0-9]+)?(/[A-Za-z0-9._~/-]*)?$");
        default = null;
        description = "Optional base URL (`providers.<id>.settings.baseURL`, for example `http://127.0.0.1:842/v1`) inside OpenCode's managed config. When `localProxyPort` is set, must be canonical `http://127.0.0.1:<localProxyPort>(/...)`. Used only when `adapter = \"opencode\"`.";
      };
      opencodeModels = lib.mkOption {
        type = lib.types.attrsOf lib.types.anything;
        default = { };
        description = "Custom OpenCode model definitions (such as pinned provider routing bodies or OpenAI-compatible model entries). Used only when `adapter = \"opencode\"`.";
      };
    };
  });

  floorModule = lib.types.submodule {
    options = {
      targets = lib.mkOption {
        type = lib.types.listOf lib.types.str;
        description = "Target project names guarded by this review floor.";
      };
      second_opinion = lib.mkOption {
        type = lib.types.bool;
        default = true;
        description = "Require a second independent review on these targets.";
      };
      below_other_provider = lib.mkOption {
        type = lib.types.enum [ "two-fresh-reviews" "mixed" ];
        default = "two-fresh-reviews";
        description = "Use two fresh sessions below cross-family independence, or request mixed reviews on every matching change.";
      };
      preferredReviewers = lib.mkOption {
        type = lib.types.listOf lib.types.str;
        default = [ ];
        description = ''
          Optional ordered list of bare provider names from `services.order-up.providers`
          prioritized for independent review on matching targets. Falls back cleanly
          to other enrolled providers when none are enabled or available.
        '';
      };
    };
  };

  reviewFanoutModule = lib.types.submodule {
    options = {
      enabled = lib.mkOption {
        type = lib.types.bool;
        default = false;
        description = "Enable parallel specialized domain review fan-out (`[review_fanout]` in `agents.toml`).";
      };
      minChangedFiles = lib.mkOption {
        type = lib.types.ints.unsigned;
        default = 3;
        description = "Minimum changed files required to trigger specialist fan-out (`0` = always when a lens matches).";
      };
      maxSpecialists = lib.mkOption {
        type = lib.types.ints.between 1 4;
        default = 3;
        description = "Maximum concurrent specialist workers per review (1..=4).";
      };
      lenses = lib.mkOption {
        type = lib.types.listOf (lib.types.enum [ "security" "migrations" "concurrency" "test_integrity" ]);
        default = [ ];
        description = "Optional explicit allowlist of specialist lenses (empty = all built-in lenses).";
      };
      targets = lib.mkOption {
        type = lib.types.listOf lib.types.str;
        default = [ ];
        description = "Optional target ID allowlist (empty = all enrolled targets).";
      };
      specialistModel = lib.mkOption {
        type = lib.types.nullOr lib.types.str;
        default = null;
        description = "Optional model override when a specialist reuses the primary reviewer's provider.";
      };
      waitTimeout = lib.mkOption {
        type = lib.types.str;
        default = "8m";
        description = "Per-specialist wait timeout string (for example `8m`).";
      };
      lensProviders = lib.mkOption {
        type = lib.types.attrsOf (lib.types.listOf lib.types.str);
        default = { };
        description = ''
          Optional per-lens preferred provider lists (lens name -> ordered bare
          provider names from `services.order-up.providers`), such as
          `{ security = [ "maple" ]; }`. Falls back cleanly to the primary
          reviewer when none are enrolled or available.
        '';
      };
    };
  };

  reconPolicyModule = lib.types.submodule {
    options = {
      enabled = lib.mkOption {
        type = lib.types.bool;
        default = false;
        description = "Enable pre-coding fast read-only reconnaissance.";
      };
      targets = lib.mkOption {
        type = lib.types.listOf lib.types.str;
        default = [ ];
        description = "Optional target ID allow-list (empty = all targets when enabled).";
      };
      kinds = lib.mkOption {
        type = lib.types.listOf lib.types.str;
        default = [ ];
        description = "Optional work/task kind allow-list (empty = all kinds when enabled).";
      };
      runOnSmallFirstAttempt = lib.mkOption {
        type = lib.types.nullOr lib.types.bool;
        default = null;
        description = "Optional override for `run_on_small_first_attempt` (`null` leaves unset and uses controller default `false`).";
      };
      minFirstAttemptInstructionsChars = lib.mkOption {
        type = lib.types.nullOr lib.types.ints.unsigned;
        default = null;
        description = "Optional override for `min_first_attempt_instructions_chars` (`null` leaves unset and uses controller default `600`).";
      };
    };
  };

  advisorPolicyModule = lib.types.submodule {
    options = {
      enabled = lib.mkOption {
        type = lib.types.bool;
        default = false;
        description = "Enable opt-in on-call cross-provider advisor routing in live runs.";
      };
      maxCalls = lib.mkOption {
        type = lib.types.ints.between 1 5;
        default = 3;
        description = "Maximum advisor consultations per run attempt (1..=5).";
      };
      checkpoints = lib.mkOption {
        type = lib.types.listOf (lib.types.enum [ "plan_lock" "repeated_error" "pre_done" ]);
        default = [ "plan_lock" "repeated_error" "pre_done" ];
        description = "Advisor checkpoints where consultations are allowed.";
      };
      requireOtherFamily = lib.mkOption {
        type = lib.types.nullOr lib.types.bool;
        default = null;
        description = "Optional override for `require_other_family` (`null` leaves unset and uses controller default `true`).";
      };
      retryDiagnosis = lib.mkOption {
        type = lib.types.nullOr lib.types.bool;
        default = null;
        description = "Optional override for `retry_diagnosis` (`null` leaves unset and uses controller default `true`).";
      };
      targets = lib.mkOption {
        type = lib.types.listOf lib.types.str;
        default = [ ];
        description = "Optional target ID allow-list (empty = all targets when enabled).";
      };
      kinds = lib.mkOption {
        type = lib.types.listOf lib.types.str;
        default = [ ];
        description = "Optional work/task kind allow-list (empty = all kinds when enabled).";
      };
    };
  };
in
{
  imports = map
    (path: lib.mkAliasOptionModule ([ "services" "orderup" ] ++ path) ([ "services" "order-up" ] ++ path))
    legacyLeafPaths;

  options.services.order-up = {
    enable = lib.mkOption {
      type = lib.types.bool;
      default = false;
      description = ''
        Install order up's host parts: the isolated verifier account and
        `order-up-expo`, the gate cleanup helper, the isolated coding
        account with its launcher and model proxy, browser review, and the
        provider registry (when `services.order-up.paseo.package` is set).
      '';
    };
    user = lib.mkOption {
      type = lib.types.str;
      example = "operator";
      description = ''
        The operator account that runs the Paseo daemon and the order up
        controller. It receives the sudo rules for the verifier, the gate
        cleanup helper and the coding launcher, and runs the provider registry.
      '';
    };
    hostAlias = lib.mkOption {
      type = lib.types.nullOr (lib.types.strMatching "^[A-Za-z0-9][A-Za-z0-9 ._-]{0,31}$");
      default = null;
      example = "lab";
      description = ''
        Optional short display alias for this order up host (for example `lab`
        or `work`). Surfaced in multi-host Paseo sidebars (`order up · <alias>`)
        and exported to `paseo.service` as `ORDER_UP_HOST_ALIAS` and to
        `order-up-server` via `--host-alias`.
      '';
    };
    publicUrl = lib.mkOption {
      type = lib.types.nullOr (lib.types.strMatching "^https?://(\\[[0-9A-Fa-f:]+]|[A-Za-z0-9._-]+)(:[0-9]+)?(/[A-Za-z0-9._~/-]*)?$");
      default = null;
      example = "https://order-up.example.test/";
      description = ''
        Optional public web base URL for this host's order up dashboard.
        Exported to `paseo.service` as `ORDER_UP_URL` and `ORDER_UP_BOARD_URL`
        (deriving `<publicUrl>/builder/`) and passed to `order-up-server` via
        `--public-url`. When null, the Paseo plugin hides external web links
        instead of falling back to another host's URL.
      '';
    };
    paseo = {
      manage = lib.mkOption {
        type = lib.types.bool;
        default = false;
        description = ''
          Manage the loopback Paseo daemon systemd unit (`paseo.service`) and
          `paseo-agents.slice` directly from order up. Leave `false` if another
          NixOS module manages `services.paseo` on this host.
        '';
      };
      port = lib.mkOption {
        type = lib.types.port;
        default = 6767;
        description = "The local port of the Paseo daemon that the provider registry connects to.";
      };
      package = lib.mkOption {
        type = lib.types.nullOr lib.types.package;
        default = config.services.order-up-cook.daemonPackage;
        defaultText = lib.literalExpression "config.services.order-up-cook.daemonPackage";
        description = ''
          The local Paseo daemon package. The provider registry loads its client
          and its local credential reader. Without it, no registry is installed.
        '';
      };
      group = lib.mkOption {
        type = lib.types.str;
        default = "users";
        description = "Primary group for the order up-managed Paseo daemon.";
      };
      hostnames = lib.mkOption {
        type = lib.types.listOf lib.types.str;
        default = [ ];
        description = "Host-header allowlist (`PASEO_HOSTNAMES`) for reverse proxies fronting Paseo.";
      };
      environmentFile = lib.mkOption {
        type = lib.types.strMatching "^/.*$";
        default = "/var/lib/order-up/secrets/paseo.env";
        description = "Runtime EnvironmentFile providing `PASEO_PASSWORD=...` (mode 0600, outside /nix/store).";
      };
      autoGeneratePassword = lib.mkOption {
        type = lib.types.bool;
        default = true;
        description = ''
          When `services.order-up.paseo.manage = true`, generate an initial 0600
          `PASEO_PASSWORD` file at `environmentFile` if missing before starting Paseo.
        '';
      };
      webUi = lib.mkOption {
        type = lib.types.bool;
        default = true;
        description = "Serve the Paseo web UI from the managed daemon (`PASEO_WEB_UI_ENABLED`).";
      };
      relay = lib.mkOption {
        type = lib.types.bool;
        default = false;
        description = "Allow Paseo's hosted relay. Defaults to `false` (`--no-relay`, loopback-only).";
      };
      trustedProxies = lib.mkOption {
        type = lib.types.str;
        default = "127.0.0.1";
        description = "Comma-separated proxy addresses trusted for X-Forwarded-* headers (`PASEO_TRUSTED_PROXIES`).";
      };
      extraEnvironment = lib.mkOption {
        type = lib.types.attrsOf lib.types.str;
        default = { };
        description = "Additional environment variables merged into the managed `paseo.service`.";
      };
      daemonMemoryLow = lib.mkOption {
        type = lib.types.str;
        default = "512M";
        description = "MemoryLow protection for the managed Paseo daemon.";
      };
      daemonMemoryHigh = lib.mkOption {
        type = lib.types.str;
        default = "3G";
        description = "MemoryHigh limit for the managed Paseo daemon.";
      };
      daemonMemoryMax = lib.mkOption {
        type = lib.types.str;
        default = "4G";
        description = "MemoryMax limit for the managed Paseo daemon.";
      };
      daemonMemorySwapMax = lib.mkOption {
        type = lib.types.str;
        default = "2G";
        description = "MemorySwapMax limit for the managed Paseo daemon.";
      };
      agentsMemoryHigh = lib.mkOption {
        type = lib.types.str;
        default = "8G";
        description = "MemoryHigh limit for `paseo-agents.slice`.";
      };
      agentsMemoryMax = lib.mkOption {
        type = lib.types.str;
        default = "10G";
        description = "MemoryMax limit for `paseo-agents.slice`.";
      };
      agentsMemorySwapMax = lib.mkOption {
        type = lib.types.str;
        default = "12G";
        description = "MemorySwapMax limit for `paseo-agents.slice`.";
      };
      agentsOomPressureLimit = lib.mkOption {
        type = lib.types.str;
        default = "80%";
        description = "ManagedOOMMemoryPressureLimit for `paseo-agents.slice`.";
      };
      appendSystemPrompt = lib.mkOption {
        type = lib.types.nullOr lib.types.str;
        default = ''
          Subagent & builder efficiency rules:
          - Subagent/inter-agent handoffs: telegraphic structured format (STATUS | FILES:LINE | VERIFIED | NEXT). Keep exact paths, symbols, commands, and errors; cut prose, filler, and recaps. Put long tables/logs in a file and return the path.
          - Model/type routing: use fast/cheap models (sonnet/haiku/Explore) for read-only recon, log triage, and status checks; avoid fork subagents unless full parent context is required.
          - Inspect screenshots/images in a disposable subagent that returns a short text verdict so images do not persist in the main thread.
          - Never sleep-poll or Monitor lab-job/lab-gate units (repeated wakeups burn context). Start heavy/long work with lab-job and end your turn to receive its single completion notification; subagents hand back the unit name instead of waiting.
          - Build/read hygiene: search with rg/grep first and pass line ranges to read_file/Read instead of dumping full files; run `cargo fmt` directly (not just `--check`) before submitting a lab-gate job so gates never fail on formatting; before multi-crate clippy/test/WASM/Playwright gate chains, run a fast targeted `cargo check --tests` (or single-crate clippy) and fix all reported compiler errors in one edit pass instead of fixing one error per lab-gate run; run mutation campaigns (`cargo mutants`/`just mutants`/`mutants.py`) with `--background --memory-gb N --jobs N` (up to 17 GiB / 14 jobs) rather than `--exclusive` so PR checks keep moving; run fast checks (fmt, nix eval) before exclusive VM gates and batch independent checks into one lab-job; keep one issue/PR per thread rather than chaining unrelated issues across worktrees; use -q for routine cargo/git runs, omit nix build -L unless diagnosing via nix log, and filter websocket-server noise from journalctl; use order-up-git and order-up-pr for branch/PR status checks instead of multi-step git/gh recipes.
          - Test failure hygiene: before rewriting code for a seemingly unrelated test failure, run `order-up-tests show '<test>' --json`; if `health_status` is `flaky`, report it instead of chasing a flake.
          - Land queue: once a PR is ready to merge, queue it with `order-up-pr queue add` (inspect via `order-up-pr queue show|list`); do not push more commits to a queued branch while order up rebases and verifies it.
        '';
        description = ''
          Global `daemon.appendSystemPrompt` reconciled on the local Paseo daemon
          when `services.order-up.paseo.package` is set. Set to `null` to leave
          the daemon's prompt unmanaged.
        '';
      };
    };
    lific = {
      mode = lib.mkOption {
        type = lib.types.enum [ "disabled" "local" "remote" ];
        default = "disabled";
        description = ''
          How order up integrates with Lific (issue tracker & human inbox):
          - `local`: run a hardened loopback `lific.service` on this host and install `lific` + `order-up-lific-mcp`.
          - `remote`: connect to a Lific instance on another server (`services.order-up.lific.url`) and install `lific` + `order-up-lific-mcp`.
          - `disabled`: leave Lific unmanaged.
        '';
      };
      package = lib.mkOption {
        type = lib.types.package;
        default = pkgs.callPackage ./lific-package.nix { };
        defaultText = lib.literalExpression "pkgs.callPackage ./lific-package.nix { }";
        description = "Package providing the `lific` binary (web UI, server, and MCP bridge).";
      };
      port = lib.mkOption {
        type = lib.types.port;
        default = 8383;
        description = "Loopback TCP port for the local Lific server when `mode = \"local\"`.";
      };
      url = lib.mkOption {
        type = lib.types.nullOr lib.types.str;
        default = null;
        example = "https://lific.lab.example.com";
        description = ''
          Lific base URL used by `order-up-lific-mcp` and exported as
          `ORDER_UP_LIFIC_URL`. Required when `mode = "remote"`; defaults to
          `http://127.0.0.1:<port>` when `mode = "local"`.
        '';
      };
      publicUrl = lib.mkOption {
        type = lib.types.nullOr lib.types.str;
        default = null;
        description = ''
          Public URL written to `lific.toml` (`server.public_url` and `cors_origins`)
          when `mode = "local"`. Defaults to `url` or `http://127.0.0.1:<port>`.
        '';
      };
      adminUser = lib.mkOption {
        type = lib.types.str;
        default = config.services.order-up.user;
        defaultText = lib.literalExpression "config.services.order-up.user";
        description = "Initial administrator username created when bootstrapping a local Lific database.";
      };
      passwordFile = lib.mkOption {
        type = lib.types.strMatching "^/.*$";
        default = "/var/lib/order-up/secrets/lific-admin-password";
        description = "Runtime file holding the initial Lific administrator password (mode 0600, outside /nix/store).";
      };
      autoGeneratePassword = lib.mkOption {
        type = lib.types.bool;
        default = true;
        description = "Generate an initial 0600 Lific admin password file if missing before starting local Lific.";
      };
      appendAgentsMd = lib.mkOption {
        type = lib.types.bool;
        default = true;
        description = "Append Lific MCP work-tracking guidance to `/etc/lab-agents/AGENTS.md` when Lific is enabled.";
      };
    };
    agentTools = {
      enable = lib.mkOption {
        type = lib.types.bool;
        default = true;
        description = ''
          Install order up's builder/agent efficiency tools (`lab-job` with
          Paseo completion notifications, `lab-job-wait`, `paseo-handoff`,
          `paseo-job-guard`, `order-up-git`, `order-up-pr`, `order-up-tests`,
          `order-up-worktree`, `order-up-doc-check`, and `order-up-audit-scan`).
        '';
      };
      jobGuardPackage = lib.mkOption {
        type = lib.types.package;
        description = ''
          Package providing `paseo-job-guard` (PreToolUse hook for Claude Code
          `Bash`/`Monitor`/`Read`, Codex shell tools, and Antigravity
          `run_command`/`schedule` blocking slice-unsafe commands, main-thread
          image reads, and polling loops on `lab-job` / `lab-gate`).
        '';
      };
      tokenHygiene = {
        enable = lib.mkOption {
          type = lib.types.bool;
          default = true;
          description = ''
            Emit default token-hygiene settings for Claude Code, Codex, and
            Antigravity/Gemini (200k auto-compact window, capped inline tool
            outputs, 1h main-session / 5m subagent Claude prompt caching,
            deferred MCP tool search, concise Codex verbosity, and
            `paseo-job-guard` PreToolUse hooks). All `/etc` files use
            `lib.mkDefault` and computed values are exported on this attrset so
            downstream hosts can compose site-specific permissions or sandbox
            roots without duplicating token-hygiene flags.
          '';
        };
        autoCompactWindow = lib.mkOption {
          type = lib.types.ints.positive;
          default = 200000;
          description = "Shared auto-compact token window applied to Claude Code and Codex.";
        };
        claude = {
          bashOutputMaxChars = lib.mkOption {
            type = lib.types.ints.between 4000 128000;
            default = 12000;
            description = "Inline character cap for Claude Code Bash tool output (overflow is saved to a file with preview).";
          };
          maxMcpOutputTokens = lib.mkOption {
            type = lib.types.ints.positive;
            default = 8000;
            description = "Token cap (`MAX_MCP_OUTPUT_TOKENS`) for Claude Code MCP tool responses.";
          };
          fileReadMaxOutputTokens = lib.mkOption {
            type = lib.types.ints.positive;
            default = 16000;
            description = "Token cap (`CLAUDE_CODE_FILE_READ_MAX_OUTPUT_TOKENS`) for single Claude Code file reads.";
          };
          enableToolSearch = lib.mkOption {
            type = lib.types.bool;
            default = true;
            description = "Set `ENABLE_TOOL_SEARCH=true` so Claude Code loads rarely-used MCP tool schemas on demand.";
          };
          disableClaudeAiConnectors = lib.mkOption {
            type = lib.types.bool;
            default = true;
            description = "Set `disableClaudeAiConnectors = true` in managed settings so unused connector schemas are not injected.";
          };
          promptCaching1h = lib.mkOption {
            type = lib.types.bool;
            default = true;
            description = "Set `ENABLE_PROMPT_CACHING_1H=1` and `promptCacheTtl = \"1h\"` so main-session caches survive 5-15m `lab-gate` waits.";
          };
          subagentPromptCacheTtl = lib.mkOption {
            type = lib.types.enum [ "5m" "1h" ];
            default = "5m";
            description = "Prompt cache TTL (`subagentPromptCacheTtl` / `CLAUDE_CODE_SUBAGENT_PROMPT_CACHE_TTL`) for short-lived Claude subagents.";
          };
          subagentModel = lib.mkOption {
            type = lib.types.nullOr lib.types.str;
            default = "sonnet";
            description = "Default subagent model (`CLAUDE_CODE_SUBAGENT_MODEL`) for Claude Code; `null` leaves unset.";
          };
          subagentEffort = lib.mkOption {
            type = lib.types.nullOr (lib.types.enum [ "low" "medium" "high" ]);
            default = "medium";
            description = "Default effort level (`CLAUDE_CODE_SUBAGENT_EFFORT`) for Claude Code subagents; `null` leaves unset.";
          };
          env = lib.mkOption {
            type = lib.types.attrsOf lib.types.str;
            readOnly = true;
            description = "Computed Claude Code token-hygiene environment variables.";
          };
          managedSettings = lib.mkOption {
            type = lib.types.attrsOf lib.types.anything;
            readOnly = true;
            description = "Computed Claude Code managed-settings attrset (`autoCompactWindow`, `bashOutputMaxChars`, `env`, and `hooks.PreToolUse`).";
          };
        };
        codex = {
          toolOutputTokenLimit = lib.mkOption {
            type = lib.types.ints.positive;
            default = 6000;
            description = "Codex `tool_output_token_limit` capping verbose command/tool output.";
          };
          modelVerbosity = lib.mkOption {
            type = lib.types.enum [ "low" "medium" "high" ];
            default = "low";
            description = "Codex `model_verbosity` setting.";
          };
          modelReasoningSummary = lib.mkOption {
            type = lib.types.enum [ "auto" "concise" "detailed" "none" ];
            default = "concise";
            description = "Codex `model_reasoning_summary` setting.";
          };
          disableSleepTool = lib.mkOption {
            type = lib.types.bool;
            default = true;
            description = "Disable Codex's `sleep_tool` feature so agents do not sleep-poll background builds.";
          };
          configText = lib.mkOption {
            type = lib.types.str;
            readOnly = true;
            description = "Computed Codex TOML snippet (top-level keys + optional `[features]` section) for `/etc/codex/config.toml`.";
          };
        };
        antigravity = {
          installUserHook = lib.mkOption {
            type = lib.types.bool;
            default = true;
            description = "Ensure `~/.gemini/config/hooks.json` symlinks to `/etc/lab-agents/antigravity-hooks.json` when absent or already a symlink.";
          };
          hooksJson = lib.mkOption {
            type = lib.types.str;
            readOnly = true;
            description = "Computed Antigravity `hooks.json` payload wiring `paseo-job-guard` to `PreToolUse` `run_command|schedule`.";
          };
        };
      };
      gitHooks = {
        enable = lib.mkOption {
          type = lib.types.bool;
          default = true;
          description = ''
            Install global Git `commit-msg` and `pre-push` hooks via
            `programs.git.config.core.hooksPath` enforcing Conventional Commit
            subjects, blocking AI co-author attribution trailers, and refusing
            direct pushes to `main`/`master` (chains to repo-local hooks and
            skips scratch repos under `/tmp` or without an `origin` remote).
          '';
        };
        package = lib.mkOption {
          type = lib.types.package;
          readOnly = true;
          description = "Directory derivation containing executable `commit-msg` and `pre-push` Git hooks.";
        };
      };
    };
    providers = lib.mkOption {
      type = lib.types.attrsOf providerModule;
      default = { };
      description = ''
        Model providers configured by the runner of order up. Each entry selects
        a reviewed agent CLI adapter (`codex`, `claude`, `antigravity`, `opencode`,
        `gemini`, or `grok`), pins its models and model families, and lists the proxy
        hosts it may reach. When empty, the legacy `services.order-up-cook`
        options (`codex`, `claude`, `enabledProviders`) apply.
      '';
    };
    defaults = {
      coder = lib.mkOption {
        type = lib.types.listOf lib.types.str;
        default = [ ];
        description = ''
          Preferred coder provider order (bare names from `services.order-up.providers`).
          When empty, all configured providers are ordered by attribute name.
        '';
      };
    };
    cooldownHours = lib.mkOption {
      type = lib.types.ints.between 1 168;
      default = 4;
      description = "Hours a provider stays on cooldown after an authentication or quota failure.";
    };
    floors = lib.mkOption {
      type = lib.types.nullOr (lib.types.listOf floorModule);
      default = null;
      description = ''
        Review floor rules written to `/etc/paseo-kitchen/agents.toml`.
        When `null`, the defaults from `kitchen/agents.toml` apply.
      '';
    };
    reconOrder = lib.mkOption {
      type = lib.types.nullOr (lib.types.listOf lib.types.str);
      default = null;
      description = ''
        Optional preferred reconnaissance provider order (bare names from
        `services.order-up.providers`), emitted under `defaults.recon` in
        `/etc/paseo-kitchen/agents.toml` when non-null.
      '';
    };
    advisorOrder = lib.mkOption {
      type = lib.types.nullOr (lib.types.listOf lib.types.str);
      default = null;
      description = ''
        Optional preferred on-call advisor provider order (bare names from
        `services.order-up.providers`), emitted under `defaults.advisor` in
        `/etc/paseo-kitchen/agents.toml` when non-null.
      '';
    };
    reconPolicy = lib.mkOption {
      type = lib.types.nullOr reconPolicyModule;
      default = null;
      description = ''
        Optional pre-coding reconnaissance routing policy emitted under
        `[recon_policy]` in `/etc/paseo-kitchen/agents.toml` when non-null.
      '';
    };
    advisorPolicy = lib.mkOption {
      type = lib.types.nullOr advisorPolicyModule;
      default = null;
      description = ''
        Optional on-call advisor routing policy emitted under
        `[advisor_policy]` in `/etc/paseo-kitchen/agents.toml` when non-null.
      '';
    };
    reviewFanout = lib.mkOption {
      type = lib.types.nullOr reviewFanoutModule;
      default = null;
      description = ''
        Optional parallel specialized domain review fan-out policy emitted under
        `[review_fanout]` in `/etc/paseo-kitchen/agents.toml` when non-null.
      '';
    };
    verifier = {
      projectsFile = lib.mkOption {
        type = lib.types.path;
        default = ../kitchen/projects.toml;
        description = "Reviewed, non-secret project registry copied into the verifier package. Keep it identical to the controller registry.";
      };
      monitoringFile = lib.mkOption {
        type = lib.types.path;
        default = ../kitchen/monitoring.toml;
        description = "Reviewed, non-secret monitoring configuration copied into the verifier package.";
      };
      manifestsDir = lib.mkOption {
        type = lib.types.nullOr lib.types.path;
        default = null;
        description = "Optional directory of reviewed, non-secret fallback stage manifests copied into `$out/share/order-up/manifests/` in the verifier package so `projects.toml` targets can set `manifest = \"manifests/<name>.toml\"`.";
      };
      cacheBackend = lib.mkOption {
        type = lib.types.enum [ "sccache" "mbx" ];
        default = "sccache";
        description = ''
          Rust build cache backend for `order-up-expo`. `"sccache"` uses the
          per-run UDS `sccache` daemon; `"mbx"` routes Cargo (including inside
          `nix develop --command`) through `mr-boxington` (`mbx`) with hardlink
          deduplication and bounded GC.
        '';
      };
      mbxPackage = lib.mkOption {
        type = lib.types.nullOr lib.types.package;
        default = null;
        description = ''
          Package providing `bin/mbx` and `libexec/mbx/cargo` when
          `services.order-up.verifier.cacheBackend = "mbx"`.
        '';
      };
      mbxMaxTotalSize = lib.mkOption {
        type = lib.types.nullOr lib.types.str;
        default = "60GiB";
        description = "Optional `MBX_GC_MAX_TOTAL_SIZE` budget for the isolated verifier `mbx` store.";
      };
      mbxMinFreeSize = lib.mkOption {
        type = lib.types.nullOr lib.types.str;
        default = "120GiB";
        description = "Optional `MBX_GC_MIN_FREE_SIZE` free-space floor for the isolated verifier `mbx` store.";
      };
      mbxShareWorkspaceRoot = lib.mkOption {
        type = lib.types.bool;
        default = false;
        description = "Set `MBX_SHARE_WORKSPACE_ROOT=1` to map checkout roots to a placeholder for higher cross-checkout workspace crate reuse.";
      };
    };
    board = {
      enable = lib.mkOption {
        type = lib.types.bool;
        default = false;
        description = ''
          Run order up's read-only builder queue board as a systemd user
          service for `services.order-up.user`, outside `paseo.service`.
        '';
      };
      package = lib.mkOption {
        type = lib.types.package;
        default = pkgs.callPackage ./order-up-board-package.nix { };
        defaultText = lib.literalExpression "pkgs.callPackage ./order-up-board-package.nix { }";
        description = "Package providing the `order-up-board` executable.";
      };
      port = lib.mkOption {
        type = lib.types.port;
        default = 8740;
        description = "Loopback TCP port the builder board listens on (127.0.0.1 only).";
      };
      allowedHosts = lib.mkOption {
        type = lib.types.listOf hostNameType;
        default = [ ];
        example = [ "order-up.example.test" ];
        description = ''
          Additional HTTP `Host` header names the board accepts alongside
          loopback names (DNS rebinding protection). Passed to `order-up-board`
          as repeated `--allow-host` flags.
        '';
      };
      memoryMax = lib.mkOption {
        type = lib.types.str;
        default = "128M";
        description = "Hard memory ceiling (`MemoryMax`) for the board's user unit.";
      };
      policyFile = lib.mkOption {
        type = lib.types.str;
        default = "/etc/order-up/gate-policy.toml";
        description = "Gate policy file passed to `order-up-board --policy`.";
      };
      paseoUrl = lib.mkOption {
        type = lib.types.nullOr (lib.types.strMatching "^https?://(\\[[0-9A-Fa-f:]+]|[A-Za-z0-9._-]+)(:[0-9]+)?(/[A-Za-z0-9._~/-]*)?$");
        default = null;
        example = "https://paseo.example.test";
        description = ''
          Optional Paseo web base URL passed to `order-up-board --paseo-url` so
          work-unit cards link directly to their Paseo chat thread.
        '';
      };
    };
    server = {
      enable = lib.mkOption {
        type = lib.types.bool;
        default = false;
        description = ''
          Run order up's unified web UI, loopback API, and optional Rust controller
          (`order-up-server`) as a systemd user service for `services.order-up.user`,
          outside `paseo.service`. Composes the builder board at `/builder/`.
        '';
      };
      package = lib.mkOption {
        type = lib.types.package;
        default = pkgs.callPackage ./order-up-server-package.nix { };
        defaultText = lib.literalExpression "pkgs.callPackage ./order-up-server-package.nix { }";
        description = "Package providing the `order-up-server` and `order-up` executables.";
      };
      port = lib.mkOption {
        type = lib.types.port;
        default = 8741;
        description = "Loopback TCP port `order-up-server` listens on (127.0.0.1 only).";
      };
      allowedHosts = lib.mkOption {
        type = lib.types.listOf hostNameType;
        default = [ ];
        example = [ "order-up.example.test" ];
        description = ''
          Additional HTTP `Host` header names `order-up-server` accepts alongside
          loopback names (DNS rebinding protection). Passed as repeated
          `--allow-host` flags.
        '';
      };
      dbPath = lib.mkOption {
        type = lib.types.nullOr (lib.types.strMatching "^/.*$");
        default = null;
        example = "/home/operator/.local/state/paseo-lific-kitchen/runs.sqlite3";
        description = ''
          Optional explicit path to order up's `runs.sqlite3`. Defaults to
          `$HOME/.local/state/paseo-lific-kitchen/runs.sqlite3`.
        '';
      };
      forecastsDbPath = lib.mkOption {
        type = lib.types.nullOr (lib.types.strMatching "^/.*$");
        default = null;
        description = ''
          Optional explicit path to `delivery-forecasts.sqlite3` (opened strictly
          read-only if present).
        '';
      };
      projectsFile = lib.mkOption {
        type = lib.types.nullOr (lib.types.strMatching "^/.*$");
        default = null;
        example = "/home/operator/.local/share/homelab/kitchen/projects.toml";
        description = "Optional `projects.toml` path passed to `order-up-server --projects`.";
      };
      policyFile = lib.mkOption {
        type = lib.types.str;
        default = "/etc/order-up/gate-policy.toml";
        description = "Gate policy file passed to `order-up-server --policy`.";
      };
      paseoUrl = lib.mkOption {
        type = lib.types.nullOr (lib.types.strMatching "^https?://(\\[[0-9A-Fa-f:]+]|[A-Za-z0-9._-]+)(:[0-9]+)?(/[A-Za-z0-9._~/-]*)?$");
        default = null;
        example = "https://paseo.example.test";
        description = "Optional Paseo web base URL passed to `order-up-server --paseo-url`.";
      };
      memoryMax = lib.mkOption {
        type = lib.types.str;
        default = "256M";
        description = "Hard memory ceiling (`MemoryMax`) for the `order-up-server` user unit.";
      };
      readWrite = lib.mkOption {
        type = lib.types.bool;
        default = false;
        description = ''
          Enable guarded read-write mode (`--read-write`) on `order-up-server`
          so it opens `runs.sqlite3` via `sole-writer` with mandatory browser
          CSRF and loopback local-API guards. Keep `false` while another service
          writes to this database.
        '';
      };
      controller = lib.mkOption {
        type = lib.types.bool;
        default = false;
        description = ''
          Run the unified Rust order up controller tick loop, pipeline
          supervisor, outbox drainer, PR watcher, rollout receipt collector,
          Prometheus textfile exporter, and `/api/v1/rpc` dispatcher inside
          `order-up-server` (`--controller --config`). Requires
          `readWrite = true` and `configFile != null`. Do not enable while
          another writer is active.
        '';
      };
      configFile = lib.mkOption {
        type = lib.types.nullOr (lib.types.strMatching "^/.*$");
        default = null;
        example = "/home/operator/.config/paseo-lific-kitchen/config.json";
        description = ''
          Absolute path to `config.json` passed to `order-up-server --config`
          when `services.order-up.server.controller = true`.
        '';
      };
    };
    autodeploy = {
      enable = lib.mkOption {
        type = lib.types.bool;
        default = false;
        description = ''
          Auto-deploy order up user-space components from
          `services.order-up.autodeploy.branch` on a systemd user timer.
          NixOS host modules under `nix/` are never auto-deployed.
        '';
      };
      repo = lib.mkOption {
        type = lib.types.strMatching "^[^-].*$";
        default = "ssh://git@source.invalid/example/order-up.git";
        description = "Git URL or local bare repository path polled by auto-deploy.";
      };
      branch = lib.mkOption {
        type = lib.types.strMatching "^[A-Za-z0-9][A-Za-z0-9._/-]*$";
        default = "main";
        description = "Git branch tracked by auto-deploy.";
      };
      pluginDir = lib.mkOption {
        type = lib.types.strMatching "^/.*$";
        default = "/home/${config.services.order-up.user}/repos/paseo-lific-kitchen";
        defaultText = lib.literalExpression ''"/home/''${config.services.order-up.user}/repos/paseo-lific-kitchen"'';
        description = "Absolute host directory where the Paseo lific-inbox plugin is installed.";
      };
      interval = lib.mkOption {
        type = lib.types.str;
        default = "2min";
        description = "Systemd timer interval (`OnUnitInactiveSec`) between auto-deploy passes.";
      };
      boardEnabled = lib.mkOption {
        type = lib.types.bool;
        default = config.services.order-up.board.enable;
        defaultText = lib.literalExpression "config.services.order-up.board.enable";
        description = "Whether auto-deploy builds, swaps, and health-checks the builder board.";
      };
      boardPort = lib.mkOption {
        type = lib.types.port;
        default = config.services.order-up.board.port;
        defaultText = lib.literalExpression "config.services.order-up.board.port";
        description = "Loopback port polled by auto-deploy for builder board health checks.";
      };
      hostRevisionFile = lib.mkOption {
        type = lib.types.strMatching "^/.*$";
        default = "/etc/nixos/vendor/order-up-revision";
        description = "Host file recording the NixOS-activated order up commit SHA for pending nix/ diff detection.";
      };
    };
  };
}
