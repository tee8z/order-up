# order up reference

Use **order up** through its unified web UI (`order-up-server`) or the Paseo plugin to manage work across enrolled repositories.

**Calls** (and **Now** in Paseo) show decisions for the configured owner and unassigned human requests. The controller checks the configured owner again whenever a blocker clears. New tasks target the projects visible to the connected tracker account. Set `default_task_project` in `~/.config/order-up/config.json` to preselect a project. Saving creates a backlog task, and repository choices come from the targets enrolled for that project.

Lific stores tasks, acceptance criteria, replies, blockers, and run milestones. The plugin connects to `order-up-server` and `order-up-board` over loopback HTTP and Server-Sent Events (SSE). Coding and independent review agents run as ordinary Paseo sessions.

For an ordinary workstream decision, add a Lific person blocker for the configured owner. Start its note with `Paseo decision` on its own line, then give the evidence, recommendation, and exact question. The Paseo plugin opens one chat for that question after an agent turn. Opening Workstreams also checks for pending questions. Use **Reply in Paseo** to open the chat. Reply with `Decision:` followed by your final choice. Order Up records that text and the chat link on the issue, then clears the matching blocker. Production releases still require fresh approval through the release workflow.

A later `Decision:` reply in the same chat adds a revision to the recorded choice. The revision belongs to the original question and leaves other blockers open. If the tracker is unavailable, Order Up saves the latest valid choice when it reconnects. The conversation stays in Paseo.

```mermaid
flowchart LR
    Owner["Owner (Web UI or Paseo)"]
    Server["order-up-server (API + Controller)"]
    Lific["Lific Tracker"]
    Paseo["Paseo Daemon"]
    Coder["Coding Agent (factory-coder)"]
    Verifier["Verifier (factory-check)"]
    Reviewer["Review Agent (Other Provider)"]
    GitHub["GitHub Draft PR"]

    Owner <--> Server
    Server <--> Lific
    Server --> Paseo
    Paseo --> Coder
    Coder -->|"Working-tree patch"| Server
    Server -->|"Signed bundle"| Verifier
    Verifier -->|"Verification receipt"| Server
    Server -->|"Diff + JSON schema"| Reviewer
    Reviewer -->|"Structured verdict"| Server
    Server -->|"Owner requests publish"| GitHub
```

## Architecture

order up runs as compiled Rust services backed by `sole-writer` SQLite, Axum, Maud, and pinned htmx 4.0. Three privilege domains cooperate on a single-host builder:

1. **Operator account:** runs `order-up-server` (unified web UI, loopback JSON API, SSE streams, and embedded controller), `order-up-board`, `order-up-autodeploy`, `order-up-gate` (`lab-gate`), and the Paseo daemon.
2. **Isolated coding account (`factory-coder`):** runs coding and review CLIs inside a Landlock-isolated sandbox with egress limited to an HTTPS CONNECT proxy (`127.0.0.1:841`).
3. **Credential-free verification account (`factory-check`):** runs `order-up-verifier` via fixed `sudo` rules (`paseo-factory-check` and `order-up-review-browser`) with zero publishing or release credentials.

```mermaid
flowchart TD
    subgraph Operator["Operator Account"]
        Server["order-up-server (Web UI + API + Controller)"]
        DB[("runs.sqlite3 (sole-writer WAL)")]
        Board["order-up-board (127.0.0.1:8740)"]
        Gate["order-up-gate (Shared 18 GiB / 18 Jobs Pool)"]
        Auto["order-up-autodeploy (User Timer)"]
        Paseo["Paseo Daemon (127.0.0.1:6767 + Plugin)"]
    end

    subgraph Coding["factory-coder Account"]
        Sandbox["Isolated Coding & Review CLIs"]
        Proxy["Squid HTTPS Proxy (127.0.0.1:841)"]
    end

    subgraph Checking["factory-check Account (Fixed Sudo)"]
        Verifier["order-up-verifier (paseo-factory-check)"]
        CheckDir["/var/lib/paseo-factory/checks/run/attempt"]
    end

    Inputs["/var/lib/paseo-factory/inputs (Read-Only Git Bundles)"]
    Registry["factory/projects.toml + Base .order-up.toml"]
    Lific["Lific Tracker (Local or Remote)"]
    GitHub["GitHub"]

    Server <--> DB
    Server <-->|"Issues, comments, milestones"| Lific
    Server -->|"JSON RPC & CLI"| Paseo
    Paseo --> Sandbox
    Sandbox --> Proxy
    Server -->|"Signed bundles"| Inputs
    Server -->|"sudo -u factory-check"| Verifier
    Verifier --> Gate
    Gate --> Board
    Inputs --> Verifier
    Verifier --> CheckDir
    Registry --> Server
    Registry --> Verifier
    Server -->|"Draft PRs & CI watch"| GitHub
    Auto -.->|"Builds via lab-gate"| Gate
```

- One controller instance holds `controller.lock` inside `order-up-server --read-write --controller`.
- Each tick writes a heartbeat, flushes pending Lific comments from the durable outbox, runs due triage, and polls active coding sessions.
- Coding, packaging, independent review, and draft publication hold no builder capacity claim.
- Verifier runs and manual `lab-gate` commands share one capacity pool under `~/.local/state/lab-build/pool/`.
- The controller checks the durable builder reservation (`builder-slot`) before admission and before invoking `paseo-factory-check`.
- The verifier refuses profile digest mismatches, reused workspaces, edits to protected verification/deployment paths, and check runs that mutate `HEAD` or tracked files.

## Web UI, JSON API, and Paseo plugin

### Unified server (`order-up-server`)

`order-up-server` serves the web UI, real-time SSE streams, loopback JSON API, Prometheus metrics, and optional embedded controller from loopback (`127.0.0.1:8741` by default). Put a tunnel-only reverse proxy in front of it and list allowed hostnames with `--allow-host`. Requests carrying an unknown `Host` header receive HTTP `421`.

Top-level web views use the Architectural Michelin Pass theme. They combine Maud, pinned htmx 4.0, SVG induction burners, thermal-chit cards, and `paseo://` native app deep links:

| Route | Purpose | Live SSE Stream |
| --- | --- | --- |
| `/` | **Orders:** active tickets, work-order cards, and project overview | `/events/orders` |
| `/calls` | **Calls:** owner attention queue (stopped runs, ready PRs, tracker questions) | `/events/calls` |
| `/flow`, `/flow/{kind}` | **Flow:** repository value-stream map and kind-filtered routes | `/events/flow` |
| `/orders/{id}`, `/runs/{id}` | Order drill-in, planned vs. actual route, evidence, and amendments | — |
| `/workstreams`, `/workstreams/{issue_ref}` | Roadmap dependency graphs, logbook timings, and attempt history | `/events/workstreams` |
| `/signals` | Daily triage reports, alert diffs, and incident intake | `/events/signals` |
| `/builder/` | Embedded builder gate board (`order-up-board` mounted at `/builder/`, JSON at `/builder/api/{board,health}.json`) | `/builder/events`, `/builder/api/events` |
| `/health` | **Health:** builder gate swimlane, queue wait causes, agent fail streaks, and model/project stats (`?hours=24\|48\|168`) | — |
| `/ready`, `/metrics` | Readiness probe and Prometheus metrics | — |

Security controls on `order-up-server`:

- **Strict CSP:** blocks inline scripts and inline styles (`default-src 'none'`, same-origin assets, `frame-src paseo:` for native Paseo deep links).
- **Read-only by default:** omit `--read-write` to reject all write requests with HTTP `405`.
- **Browser CSRF guard:** HTML form posts verify same-origin headers and reject mismatches with HTTP `403`.
- **Loopback local API guard:** writes to `/api/v1/*` require the non-simple `x-order-up-local` header (legacy `x-orderup-local` also accepted). Pass `--api-token TOKEN` to also require constant-time verification of `x-order-up-token`.

Key `/api/v1/*` routes include `/api/v1/summary`, `/api/v1/digest`, `/api/v1/overview`, `/api/v1/flow`, `/api/v1/orders`, `/api/v1/orders/{id}`, `/api/v1/desk`, `/api/v1/rpc`, `/api/v1/runs`, `/api/v1/runs/attach`, `/api/v1/board`, `/api/v1/workstreams`, `/api/v1/signals`, `/api/v1/builder`, `/api/v1/health`, `/api/v1/tests`, `/api/v1/land-queue`, `/api/v1/lessons`, `/api/v1/lessons/consolidation-brief`, `/api/v1/cluster`, `/api/v1/delivery`, and `/api/v1/intake`.

### Standalone builder board (`order-up-board`)

`order-up-board` runs as a read-only service on `127.0.0.1:8740` serving `/`, `/board`, `/events` (SSE), and `/api/board.json`. See [crates/order-up-board/README.md](crates/order-up-board/README.md) for routes, flags, and data sources.

### Paseo plugin (`plugin/`)

The Paseo plugin (`id: lific-inbox`, `paseo >=0.17.3 <0.22.0`) talks to `order-up-server` (`ORDER_UP_SERVER_API`) and `order-up-board` (`ORDER_UP_BOARD_API`) over loopback only. It adds:

- **order up** sidebar header item (one live row per connected host at the top of the sidebar on both mobile and desktop) showing live pass and SSE coding/gating/queued counts, opening **Now**;
- **order up work** sidebar view with lamps and tap-to-open agent links;
- **order up** agent side panel displaying workstream progress, live gate status, and **File under…**;
- workspace row stage badges and three main tabs (**Now**, **Builder** with Land Queue, and **Health** with Test Health). The value-stream **Flow** view remains on the web dashboard (`/flow`).
- **Automated Paseo SDK release tracking:** `order-up-controller` checks npm `@getpaseo/plugin` (`latest` and `beta` dist-tags) every 6 hours against `paseo-plugin.json` and files a deduplicated `factory-proposed` issue whenever a newer minor line appears (including pre-release betas, before mobile/desktop apps auto-update). Use `node plugin/scripts/check-paseo-compat.mjs --version <ver> --bump` to verify TypeScript + plugin tests against both the `0.17.3` floor and the new SDK before opening a PR.

### Multiple hosts in Paseo

One Paseo client can connect to multiple independent order up hosts at the same time (for example, a cloud-based `work` host and a single-box home `lab` host). Each host runs its own `order-up-server`, `order-up-board`, tracker connection, `projects.toml`, and Paseo daemon with the same plugin package:

- **Per-host live sidebar rows:** each connected host registers a host-scoped sidebar header contribution ID derived from its Paseo `serverId`. When 2+ hosts connect (or when `ORDER_UP_HOST_ALIAS` / `host_alias` is configured), each row carries `order up` plus its host alias (`order up · work`, `order up · lab · 2 at the pass · 3 coding`) and opens that host's screen directly to **Now**. Single-host installs without an explicit alias stay plain `order up`.
- **Host identity and web links:** set `services.order-up.hostAlias` and `services.order-up.publicUrl` (or `ORDER_UP_HOST_ALIAS`, `ORDER_UP_URL`, `ORDER_UP_BOARD_URL`, or `host_alias` / `public_url` in `config.json` and `--host-alias` / `--public-url` on `order-up-server`). When no public URL is configured, external web buttons hide cleanly rather than pointing at another host.
- **Cloud vs. single-box backends:** single-box hosts use local `lab-gate` pools and `factory-coder`/`factory-check` accounts. Cloud hosts use `--runtime remote` with optional Kubernetes Sandboxes (`cluster.mode = "kubernetes"`, `SandboxClaim` workers, `ResourceQuota` backpressure, and `/api/v1/cluster*` endpoints).

See [plugin/OVERVIEW.md](plugin/OVERVIEW.md) for detailed plugin usage.

## Agent communication and efficiency tooling

Interactive agents and automated workers on a builder host use push-based completion callbacks instead of polling loops.

```mermaid
sequenceDiagram
    participant Agent as Paseo Agent (PASEO_AGENT_ID)
    participant Guard as paseo-job-guard (PreToolUse Hook)
    participant Job as lab-job (User Systemd Unit)
    participant Gate as lab-gate (Shared Pool)
    participant Paseo as Paseo Daemon Queue

    Agent->>Guard: run_command / Bash ("lab-job NAME -- lab-gate ...")
    Guard-->>Agent: Allow (blocks sleep-polls, Monitor, in-slice builds)
    Agent->>Job: Start lab-job-NAME outside paseo-agents.slice
    Job-->>Agent: Started (state ~/.local/state/lab-job/NAME.json)
    Note over Agent: Agent ends turn (no polling, prompt cache stays warm)
    Job->>Gate: Acquire slot, run command with CPU/RAM/timeout/watchdog
    Gate-->>Job: Exit code + filtered journal
    Job->>Paseo: paseo agent send $PASEO_AGENT_ID --behavior queue --no-wait
    Paseo-->>Agent: Single compact wakeup message
```

`services.order-up.agentTools` (defined in [nix/agent-tools.nix](nix/agent-tools.nix) and [crates/order-up-gate/src/job_tools.rs](crates/order-up-gate/src/job_tools.rs)) installs these primitives:

| Tool / Hook | Role |
| --- | --- |
| `lab-job` / `lab-job-run` | Runs heavy commands in a transient user systemd unit (`lab-job-NAME`) outside `paseo-agents.slice`, writes atomic JSON status to `~/.local/state/lab-job/NAME.json`, and sends one queued Paseo message on exit (`[lab-job] lab-job-NAME finished (ok)` on 0, or exit code + bounded 25-line / 1,800-char noise-filtered tail on failure) |
| `lab-job-wait` | Synchronous waiter for short (`<4m`) jobs when an immediate result is needed |
| `paseo-handoff` | Extracts a bounded briefing (default 6,000 chars) from `paseo agent logs --filter text`, `git status -sb`, `git diff --stat`, and recent `lab-job` states |
| `paseo-job-guard` | Cross-harness `PreToolUse` hook (Claude Code `Bash\|Monitor\|Read`, Codex `Bash`, Antigravity `run_command\|schedule`) blocking sleep-polling loops, job monitors/timers, main-thread raster image reads, and heavy in-slice builds |
| `order-up-paseo-prompt` | Reconciles Paseo's global `appendSystemPrompt` enforcing telegraphic handoffs (`STATUS \| FILES:LINE \| VERIFIED \| NEXT`), model routing, disposable image subagents, and non-polling job workflows |
| `order-up-git`, `order-up-pr` | Concise git branch/squash/restack and GitHub PR status/thread/land-queue helpers, paired with global `commit-msg` and `pre-push` hooks (including queued-branch push protection) |
| `order-up-tests` | Agent-queryable test health CLI (`show` / `list`, `--json`) reporting `healthy`, `flaky`, `broken`, or `unknown` from `/api/v1/tests` with offline `lab-build` history fallback |
| `order-up-worktree` | Safe git worktree lifecycle CLI (`ls`, `ps`, `env`, `prune`, `trash`, `restore`, `gc`) with process/port inspection, deterministic `ORDER_UP_PORT_*` offsets, optional `[worktree].teardown`, and 24-hour same-filesystem trash |
| `order-up-doc-check`, `order-up-audit-scan` | Fast markdown validation (fences, relative links, Mermaid types, sentence word limits) and repository audit scanners |

Token-hygiene defaults (`services.order-up.agentTools.tokenHygiene`) give main coordinator sessions a 1-hour prompt cache TTL so caches survive 5–15 minute gate waits. Short-lived subagents use a 5-minute TTL, capped inline tool outputs, and lower-cost defaults (`CLAUDE_CODE_SUBAGENT_MODEL=sonnet`, `CLAUDE_CODE_SUBAGENT_EFFORT=medium`).

### Session labels and filing

order up tags every session it launches with exact Paseo labels: `order-up.run`, `order-up.session`, `order-up.role`, and (for reviews) `order-up.review` and `order-up.head`.

Readers accept both `order-up.*` and legacy `factory.*` names so in-flight sessions survive upgrades cleanly. Dual label queries deduplicate overlapping matches without collapsing distinct sessions inside one query.

An agent started by hand carries no run label. Use **File under…** in its Paseo **order up** side panel to associate it with a workstream locally without writing to Lific. An automated run label always outranks a manual filing.

## Run lifecycle

A run moves through fixed stages. The controller persists every transition in `runs.sqlite3` via `sole-writer` and mirrors milestones to Lific through a durable outbox.

```mermaid
flowchart LR
    claiming --> queued --> preparing
    preparing -->|"Task run"| coding
    coding --> packaging --> verification_queued --> checking
    preparing -->|"Stage run"| checking
    checking -->|"Task checks pass"| review_queued --> reviewing
    reviewing -->|"Pass"| ready
    checking -->|"Stage finished"| done
    ready -->|"Owner requests draft PR"| publish_queued
    publish_queued --> publishing --> pr_open
    pr_open --> merged
    pr_open --> closed
```

- **Packaging:** applies the coder's working-tree patch to the frozen base, scans the staged diff with Gitleaks, rejects edits to protected paths, checks test integrity, and SSH-signs the candidate commit.
- **Verification queue:** signed candidates wait in `verification_queued` when the builder is busy. Passing verification records a receipt pinned to run, attempt, head, tree, base, policy digest, and task fingerprint, then advances to `review_queued` in one transaction.
- **Independent lanes:** each coding slot runs its own worker for checkout prep, model calls, and packaging. Verifier workers size from the shared pool. Separate lanes handle reviews, draft PR publication, PR watching, and 10-minute stage-catalog refreshes.
- **Restart recovery:** before launching a coder or reviewer, the controller persists session UUID, provider, model, bundle, base revision, and deadline. After a restart it reconnects to live sessions by label without spending another daily start. Interrupted verifications replay from the beginning in a fresh verifier directory.
- **Live intra-attempt loop guard (`loop_guard`):** on each active coder poll, the controller inspects trailing ingested `attempt_events` (`window_events`, default `24`) for three deterministic loop signals with zero LLM calls: repeated normalized tool errors (`max_repeated_tool_errors`, default `4`), identical tool invocations without intervening mutating progress (`max_identical_tool_calls`, default `6`), and edit/failure oscillations on one target path (`max_edit_fail_cycles`, default `4`). Modes: `off`, `observe` (records deduplicated `loop_guard` events and Prometheus counters only), or `recover` (default — stops the thrashing session, captures a checkpoint with pivot guidance in `last_error`, and triggers bounded auto-recovery via `recovery_policy.auto_recover_on` including `"loop_detected"`, escalating to `needs_you` if budget is exhausted).
- **Failure and retry:** execution failures move to `needs_you` with retained logs. Stopping a run moves it to `cancelled`. Retrying returns `failed`, `needs_you`, or `interrupted` runs to `queued` up to `max_attempts` (default 3 total attempts / 2 retries) while task text and verification policy match.

### Controller RPC operations

`POST /api/v1/rpc` (on loopback `order-up-server`) dispatches typed controller actions:

- Issue and run actions: `snapshot`, `detail`, `create`, `reply`, `edit`, `clear_wait`, `update`, `queue`, `enqueue_run`, `attach_session`, `cancel`, `retry`, `publish`, `schedule`, and `order_status`.
- Land queue actions: `land_queue_add`, `land_queue_remove`, and `land_queue_status`.
- Provider and recovery actions: `agents` (`enable`, `disable`, `prefer`, `coder`, `reviewer`, `model`), `coder_slots`, `release_coder_slot`, `abandon_publication`, and `builder_watcher` (`status`, `configure`, `run_now`, `dismiss_escalation`).

Queue an enrolled issue run directly through RPC:

```sh
curl -fsS -H 'content-type: application/json' -H 'x-order-up-local: 1' \
  -d '{"action":"queue","issue_id":123,"seq":1,"target_id":"demo"}' \
  http://127.0.0.1:8741/api/v1/rpc
```

Queue a trackerless run or adopt an existing Paseo session in remote/PA mode:

```sh
curl -fsS -H 'content-type: application/json' -H 'x-order-up-local: 1' \
  -d '{"target_id":"demo","title":"Fix retry backoff","instructions":"Ensure jittered exponential backoff on HTTP 429."}' \
  http://127.0.0.1:8741/api/v1/runs

curl -fsS -H 'content-type: application/json' -H 'x-order-up-local: 1' \
  -d '{"target_id":"demo","agent_id":"550e8400-e29b-41d4-a716-446655440000","provider":"codex","title":"Adopt active fix","instructions":"Finish the retry backoff fix and open a draft PR."}' \
  http://127.0.0.1:8741/api/v1/runs/attach
```

## Follow up on a published pull request

Every five minutes the PR watcher polls open order up pull requests by GitHub URL. When a PR merges or closes, the controller updates the run and posts one notice.

The watcher detects two hosted GitHub Actions problems without spending coding rounds: billing holds and incompatible Ubuntu Playwright runner images. Suppose a required GitHub Actions job passes on rerun after a named Rust test failed on the prior attempt. The watcher then files a `factory-proposed` backlog task linking both jobs and the original issue.

Enable automated follow-up runs per target with `pr_repair_after` in `config.json` (timezone-qualified ISO timestamp cutoff). Once enrolled, an open draft PR allows up to two owner-feedback runs and two CI-fix runs:

- **Owner feedback:** triggered by an owner change request (including inline comments) or a top-level owner comment starting with `@order-up`, `Please`, `Fix`, or `Update` after the PR opened or after the previous head was acknowledged. Other accounts cannot trigger rounds.
- **CI failure:** triggered when a required GitHub Actions job fails with a recognized Rust/pytest test failure or Rust compiler error and recorded runner exit.
- **Execution:** each child starts from the published commit, verifies, passes independent review, and pushes a signed direct child commit to the existing PR branch. Remote tip drift, changed task text, withdrawn feedback, or policy changes halt the update.
- **Rebased PR tracking:** when an open PR is rebased onto a newer base commit, the PR watcher updates `published_head` and keeps refreshing CI diagnostics, owner feedback, and flake checks on the live commit.

## Change identity and Land Queue

### Change identity (`git patch-id`)

When the controller packages a candidate, it records the commit's stable `git patch-id --stable` digest and changed paths in `change_identities`.

If a run rebases onto a newer base commit without changing its patch content, full verification always re-runs against the new base. Independent review can carry forward automatically when the `patch-id` matches a prior passing review and intervening base commits touched only disjoint, non-manifest files.

### Per-repository Land Queue

Ready PRs can be handed off to the controller-owned Land Queue instead of making coding agents loop on manual rebases and re-gates:

```mermaid
flowchart LR
    Queued["queued"] --> Rebasing["rebasing"]
    Rebasing --> Verifying["verifying"]
    Verifying --> Waiting["waiting_checks"]
    Waiting --> Merging["merging"]
    Merging --> Merged["merged"]
    Rebasing -->|"Conflict or push"| Dequeued["dequeued"]
    Verifying -->|"Gate failed"| Dequeued
    Waiting -->|"Checks failed"| Dequeued
```

- **Strict per-repo serialization:** one active landing operation runs per enrolled repository at a time.
- **Rebase and verify:** the controller fetches the latest `origin/<base>`, rebases with SSH signing, pushes via `--force-with-lease`, runs scope-aware `quick` and `verification` checks on the exact rebased SHA, posts the commit status, waits for required GitHub checks, and merges via the normal branch-protected merge path (never `--admin`).
- **Test/staging merges vs. production releases:** PRs that pass verification, independent review, and branch protection can land automatically (for example, deploying to a test or staging site). Production releases and signed release tags still require explicit human approval, surfacing in **Calls** / **Now** and alerting the human driver via configured push channels (`ntfy` or Buzz).
- **Stop pushing once queued:** the global `pre-push` hook checks `/api/v1/land-queue` (500ms timeout, fail-open when offline) and blocks pushes to actively queued branches unless `ORDER_UP_FORCE_PUSH_QUEUED=1` is set. Any commit pushed after queueing dequeues the PR with a clear explanation.
- **Optional small-batch landing:** set `land_batch_size` (`2`–`4`, default `1`) in `config.json` to stack consecutive queued PRs for a single verification run. If cancelling member diffs would skip any path-scoped stage on the combined tip, the batch falls back to individual verification. When a batch passes, the controller lands every verified PR in order without re-verifying (including across GitHub squash-merges): before pushing and merging each PR, it verifies live `origin/<base>` tree, rebased candidate tree, `.order-up.toml` policy hash, target base branch, and PR head. If `main` or policy drifts (including while paused in `waiting_checks`), a PR is retargeted or changes, or checks pause, remaining PRs return to `queued` for fresh verification. If a batch fails, the controller bisects the batch automatically so clean PRs still land. Before bisecting, the controller ranks members by path scope: if exactly one member's own changed paths match the failed stage's `paths`/`always_on` globs (or, for a multi-member match, only one member touches a file whose name appears in the failing test names), that PR is dequeued directly with a failure card noting it was chosen as the suspect, and the remaining members are re-verified on the new tip (never landed unverified). Ambiguous cases (several or zero candidates) fall back to bisection. Speculative trains already blame the first failing lane, so they are unaffected.
- **Known-flaky retry:** when a verification fails and every failing test extracted from the log tail is currently `flaky` in Test Health (`order-up-tests show '<test>' --json`), the controller re-runs verification on the same rebased head before dequeuing (or bisecting a batch / dequeuing a speculative lane). The budget is `land_flaky_retries` in `config.json` (default `1`, clamped to `0`–`2`; `0` disables). Failures with no extracted test names, or with any unknown, broken, or healthy test, dequeue immediately. A pass after a retry records each failed test as a `flaky` outcome (source `land_queue_flaky_retry`); an exhausted retry dequeues as usual and notes the retries in the dequeue reason and the failure card's `retries` field.
- **Transient execution-error requeue:** when single-entry landing or speculative receipt promotion hits a transient execution/infrastructure error (verifier/network/git failure, not a gate failure), the controller returns the PR to `queued` (preserving any valid `passed` speculative receipt during promotion) up to `land_exec_error_retries` times (default `2`, clamped to `0`–`5`; `0` disables) on the same queued head before dequeuing with a structured failure card noting the retries spent. Permanent policy refusals (such as modifying protected verification policy files) dequeue immediately with a `POLICY_REFUSAL` failure card.
- **Coalescing window:** with `land_batch_size` > 1, set `land_coalesce_secs` (`0`–`120`, default `0` = off) in `config.json` to hold a short batch until the oldest queued PR is that many seconds old, so near-simultaneous adds batch together. A full batch never waits, and no entry waits longer than the window from its own `queued_at` (the window is evaluated on controller ticks, so a hold can overshoot by up to `tick_seconds`). PRs that already passed a batch and stack children are never held.
- **Failure cards:** every dequeue persists a bounded (at most 2 KiB of JSON, tail truncated first, secrets scrubbed) `failure_card` in the nullable `land_queue.failure_card` column: `kind` (`verification_failed`, `checks_failed`, `conflict`, `pushed_after_queue`, `other`), `stage`, `summary`, `failed_tests`, `tail`, `base`, `head`, `log_path`, `retry_command` (the failed stage's manifest argv under `lab-gate --project <repo> --isolated`), `requeue_command`, plus extension fields `notes` and `retries`. The card appears in `GET /api/v1/land-queue` entries, `order-up-pr queue show` (human and `--json`), the PR dequeue comment, and `/calls`. Rows dequeued before the column existed have no card.
- **Stacked PRs (`blocked`):** a PR whose base is another open PR's head branch is queued automatically as a stack child (or name the parent explicitly with `order-up-pr queue add --after <PR>` / RPC field `after_pr`). The child enters the non-terminal `blocked` state with `depends_on_pr` and waits while the parent is queued or in progress. When the parent merges, the controller retargets the child to the default branch (GitHub API base update if GitHub did not already), rebases only the child's own commits (`stack_base..head`, so the parent's merged commits are not replayed), and the child proceeds as a normal `queued` entry. If the parent is merely dequeued, children stay `blocked` with a reason naming the parent and resume once it is re-queued and merges. If the parent is cancelled or closed unmerged, children are dequeued with an explanation. Unrelated entries keep landing, `blocked` children still count as actively queued for the pre-push guard, and `order-up-pr queue show|list`, `/api/v1/land-queue`, and `/calls` show the parent. Children must be stacked directly on the parent's queued or rebased head; otherwise the rebase reports `REBASE_CONFLICT`.
- **CLI and API:** manage queued PRs with `order-up-pr queue add [--after PR]|show|list|cancel` or inspect live state at `GET /api/v1/land-queue` and on `/calls`.

### Speculative Parallel Lanes (Kubernetes / High-Capacity Hosts)

Single-host builders default `land_speculative_lanes` to `1` (disabled) so verification stays within their 18 GiB / 18-job shared gate pool.

On Kubernetes clusters or high-capacity multi-node hosts, set `land_speculative_lanes` (`2`–`8`) in `config.json` to enable speculative parallel landing lanes (`LAB-107`):

```mermaid
flowchart LR
    Base["origin/main (B)"] --> L0["Lane 0: B + PR1"]
    L0 --> L1["Lane 1: B + PR1 + PR2"]
    L1 --> L2["Lane 2: B + PR1 + PR2 + PR3"]
    L0 -->|"Fail"| Cancel["Cancel Downstream Lanes 1..2"]
    L0 -->|"Pass"| Promote["Promote Prefix in Strict Order"]
    L1 -->|"Pass"| Promote
```

- **Concurrent isolated verification:** each lane verifies its cumulative stack in a private local checkout with a dedicated child cancellation token.
- **Cascading invalidation:** if lane `k` fails, downstream lanes `k+1..` cancel immediately and return to `queued` without blame, while passing predecessors `0..k` still land.
- **Cryptographic tree promotion:** passing lanes persist `(speculative_tree, policy_hash)` in `land_speculative_lanes`. Each promoted PR rebases onto live `origin/<base>` (including GitHub squash-merge commits) and promotes without re-verifying only when the resulting git tree SHA and `.order-up.toml` digest match byte-for-byte. Any external drift on `main` invalidates the lane and triggers fresh verification.
- **Formal model:** [formal/tla/SpeculativeLanes.tla](formal/tla/SpeculativeLanes.tla) models lane planning, cascading invalidation, and tree/policy-gated promotion; run `formal/tla/check.sh` (TLC via `nixpkgs#tlaplus`). See [formal/tla/README.md](formal/tla/README.md) for invariants and the documented broken variants.
- **Observability:** active and recent speculative lanes appear in `GET /api/v1/land-queue`, `order-up-pr queue list`, and `/calls`.

## Projects and stage manifests

[factory/projects.toml](factory/projects.toml) enrolls repositories with their tracker project, GitHub target, base branch, commit status context, and deployment policy. Optional per-target fields support out-of-tree `manifest` paths, DCO `signoff = true`, `merge_method` (`squash`, `merge`, `rebase`), and `post_review_comment = true`. It declares no commands. Both the controller and verifier load their own copy of `projects.toml`, and every run pins its profile digest.

| Inbox project | Repository targets | Deployment policy |
| --- | --- | --- |
| Operations (`OPS`) | `example/order-up` | User-space auto-deploy after merge to `main`; NixOS modules via host flake |
| Demo (`DEMO`) | `example/demo` | Verified merges deploy to staging; production requires fresh owner approval for the signed tag and commit |

### Repository stage manifests

Each repository declares what order up runs in a version 2 manifest at its root. Both controller and verifier read the manifest from the run's **base commit**, never from the candidate, and verify its policy hash. Any candidate editing `.order-up.toml`, `.orderup.toml`, or `.factory.toml` stops for manual review.

Canonical name: `.order-up.toml` (`.orderup.toml` and `.factory.toml` remain supported fallbacks when `.order-up.toml` is absent). If `.order-up.toml` exists and is invalid, the run stops without falling back.

```toml
version = 2
type = "rust-workspace"

[stages.test]
name = "Workspace tests"
trigger = ["verification"]
argv = ["nix", "develop", "--no-update-lock-file", "--command", "cargo", "nextest", "run", "--workspace", "--locked"]
hours = 2
```

- **Project types** in [factory/types](factory/types) provide reusable stage sets: `rust-workspace` (quick format/type checks, `flake-check`, `test`) and `nix-flake` (`flake-check`).
- **Stage fields:** `name`, `trigger`, `cwd`, `argv`, `hours` (default `3`), and `log_mib` (default `64`). Optional fields add `paths` and `always_on` scope globs, `findings` (`"cargo-mutants"` only; parsed from tool output files, never stdout), `env` allowlisted to safe cross-language build/runtime variables (`TZ`, `LC_ALL`, `LC_TIME`, `LC_NUMERIC`, `LC_COLLATE`, `NO_COLOR`, `CI`, `CARGO_INCREMENTAL`, `RUSTC_WRAPPER`, `RUST_BACKTRACE`, `RUST_LOG`, `SQLX_OFFLINE`, `NODE_ENV`, `FORCE_COLOR`, `PYTHONDONTWRITEBYTECODE`, `PYTHONUTF8`, `PYTHONHASHSEED`, `PYTHONWARNINGS`, `CGO_ENABLED`, `GOGC`, `GOMAXPROCS` — `HOME`, `USER`, `LOGNAME`, `PATH`, `LANG`, `GIT_TERMINAL_PROMPT`, and code-injection vars like `LD_PRELOAD` / `NODE_OPTIONS` / `PYTHONPATH` / `RUSTFLAGS` stay protected), and bounded `env_matrix` (1–16 env tables using the same allowlist; each case runs in a fresh process). Stages without `paths` always run; `paths`, `always_on`, `env`, and `env_matrix` all participate in the policy digest and match `base..head` identically in controller and verifier.
- **Triggers:** `quick` (fast pre-gate phase run before `verification` on signed candidates, recording `first_quick_results` and failing fast before heavy checks), `verification` (pre-review gate), `on-demand` (base branch head), `post-merge-batch`, `scheduled`, `pre-release`, `extended` (verified candidate), and `post-staging-deploy` (verified candidate while staging serves its exact revision).
- **Optional `[worktree]` section:** repositories can declare `teardown`, `port_base`, `port_stride`, and `trash_ttl_hours` for `order-up-worktree`.
- **Manifest planning:** run `order-up-verifier plan --repo DIR --target ID [--rev REV]` to inspect resolved stages and policy digests.

### Pre-verification security and test integrity

Before signing a candidate, the controller scans the staged Git diff with Gitleaks. Any finding or scanner error moves the run to `needs_you` and discards raw scanner output.

Next, `crates/order-up-controller/src/integrity.rs` compares base and candidate trees, logging counts under `TEST_INTEGRITY` for the reviewer. Removed test declarations or new test skips stop the run in `needs_you` unless the task acceptance criteria contain this standalone authorization line before queueing:

```text
Factory: tests may be removed
```

Removed/changed assertions and new Rust `todo!` / `unimplemented!` calls are flagged for independent review.

### Rust maintenance tasks

Defined in [factory/tasks](factory/tasks) alongside [factory/prompts](factory/prompts):

| Task | Required input | Pre-review evidence |
| --- | --- | --- |
| `implement` | Task instructions & acceptance criteria | Signed candidate + full verification gate |
| `dependency-update` | Workspace directory, crate name, exact version | Verifier updates lockfile and runs quick checks first; signed candidate must preserve the verified lockfile digest |
| `flaky-test` | Workspace directory, exact Rust test name, recent failure output | `order-up-verifier repeat-test` runs the named test 20 times; every invocation must run and pass exactly one matching test |
| `regression-fix` | Workspace directory (default `.`), exact Rust test name, optional bug report | `order-up-verifier regression-proof` overlays only dedicated test changes (`tests/**`, `*_test.rs`, `*_tests.rs`, `tests.rs`) onto `FACTORY_BASE`, proves the named test compiles and `FAILED` on baseline, then proves it passes (`ok`) on the candidate before review |
| `bootstrap-verification` | Enrolled `target_id` (plus optional `surface` / `focus_features` via `action: "bootstrap_verification"`) | Strictly allowlisted to regular non-executable files at `.order-up.toml` and `.agents/skills/**`; `order-up-verifier` statically validates the drafted `.order-up.toml` (stages, `env`/`env_matrix`, `[app]`/`[app.criteria]`, `cwd` containment) and the five skill pillars (`Launch`, `Doctor`, `Drive`, `Evidence`, `Cleanup`) without executing unreviewed candidate commands, then opens a human-reviewed draft PR |
| `skill-consolidate` | Enrolled `target_id` and bounded consolidation brief from unconsolidated Orderup `work_lessons` | Strictly allowlisted to regular files at `AGENTS.md` (outside protected prefixes) and `.agents/skills/**` (no symlinks/gitlinks/executables; ordinary tasks still protect `AGENTS.md` and `.agents/`), reviewed independently, and opened as a draft PR requiring human review and manual merge (not auto-landed via Land Queue); merging atomically stamps the included lessons consolidated |

Draft pull requests include verification evidence, test integrity details, and limitations. Each stage, regression proof, browser check, and independent review shows `PASS`, `FAIL`, or `NOT_RUN`. Limitations list path-filtered stages, unrun manifest triggers, and non-blocking reviewer findings.

Inspect recorded lessons and repeat-violation rollups via `GET /api/lessons` (or `/api/v1/lessons`), and preview the brief via `GET /api/lessons/consolidation-brief?target=<id>&limit=100`. Trigger or dry-run consolidation via `POST /api/v1/rpc` (`action: "consolidate_skills"` with optional `dry_run`, `min_lessons`, and `limit`, or `action: "mark_lessons_consolidated"` to stamp IDs explicitly).

### Verifier CLI (`order-up-verifier`)

The NixOS module wraps `order-up-verifier` as `paseo-factory-check` (`check`) and `order-up-review-browser` (`browser-target`) with reviewed data files from `factory/` baked into the Nix store. Full subcommand set:

| Subcommand | Purpose |
| --- | --- |
| `check` | Unpacks signed candidate bundle, verifies profile/manifest digests, runs verification/stage checks as `factory-check` |
| `browser-target` | Launches isolated candidate app + Playwright driver for UI acceptance checks |
| `plan` | Resolves `.order-up.toml` / project type stages and computes policy hash for a checkout |
| `repeat-test` | Runs one Rust test 20 times for flaky-test verification |
| `regression-proof` | Executes an exact Rust test once asserting either baseline `FAILED` (`--expect fail`) or candidate `ok` (`--expect pass`) |
| `coder-launch` | Launches sandboxed `factory-coder` provider CLI or read-only patch collector |
| `opencode-probe` | Probes an OpenCode provider/model configuration |
| `backup` | Takes a consistent SQLite backup (`order-up-verifier backup SOURCE DEST`) |
| `linode-snapshot`, `linode-serve` | Collects or serves a private read-only monitoring snapshot |

Each verifier stage receives the base commit in `FACTORY_BASE` and a relative unified diff in `FACTORY_DIFF`. Numbered candidate rounds use `<run>-<attempt>-rN-candidate.bundle` and isolated replay workspaces.

### Browser acceptance for UI projects

UI repositories can declare `[app]` (`start`, `ready_url`) and `[app.criteria]` in `.order-up.toml`. After building the candidate, `order-up-verifier` starts the app in a private loopback namespace (`HOST=127.0.0.1`, `PORT` from `ready_url`). It then runs each criterion in a fresh Playwright context via [factory/browser-driver.cjs](factory/browser-driver.cjs).

During review, each assigned reviewer receives a dedicated instance from the verified checkout and invokes:

```sh
bash .git/order-up-browser.sh '{"op":"check","criterion":"save"}'
```

`step: 0` means the criterion passed; a positive number identifies the failing step. Because an isolated reviewer sees `.git` through a discarded overlay, the launcher bind-mounts `.git/order-up-browser` read-only over the overlay so FIFO requests reach the controller safely. A passing review requires passing verdicts and bounded observations for every declared browser criterion.

## Isolated coding sandbox and model providers

`services.order-up.providers.<name>` (configured in [nix/factory-coder.nix](nix/factory-coder.nix) and [nix/factory-coder-registry.nix](nix/factory-coder-registry.nix)) provisions the `factory-coder` system account with private home `/var/lib/factory-coder/home` and sticky exchange directory `/var/lib/factory-coder/work`.

- **IPC and network isolation:** `factory-coder-ipc` applies Linux Landlock scoping (`LANDLOCK_SCOPE_ABSTRACT_UNIX_SOCKET | LANDLOCK_SCOPE_SIGNAL`). Outbound network access is restricted by nftables strictly to the local Squid HTTPS CONNECT proxy at `127.0.0.1:841`, which rejects private IPs and verifies TLS ClientHello SNI against the adapter host allowlist.
- **Adapter host allowlists (overridable via `proxyHosts`):**

| Adapter | Default allowed hosts | Implement mode | Review mode |
| --- | --- | --- | --- |
| `codex` | `chatgpt.com`, `auth.openai.com` | `auto` | `read-only` |
| `claude` | `api.anthropic.com`, `platform.claude.com` | `acceptEdits` | `plan` |
| `antigravity` | `accounts.google.com`, `oauth2.googleapis.com`, `www.googleapis.com`, `daily-cloudcode-pa.googleapis.com`, `cloudcode-pa.googleapis.com`, `aicode.googleapis.com` | `auto` | `plan` |
| `opencode` | `openrouter.ai` (plus loopback established replies to local `opencode serve`) | `build` | `plan` |
| `gemini` | `generativelanguage.googleapis.com` | `yolo` | `plan` |

- **Patch collection:** the coding checkout is writable with read-only `.git`; reviewers receive a read-only checkout. A separate network-free collector reads the tree with 64 MiB scratch and an 8 MiB patch cap.
- **Login & status:** sign in interactively via `factory-coder-login <provider>` and verify end-to-end turns through the proxy with `factory-coder-login status`.
- **Provider registration:** `factory-coder-providers.service` registers `factory-<name>` aliases in Paseo (disabling daemon tools and web tools) and writes `/etc/paseo-factory/agents.toml`.

### Model families, review independence, and verdicts

The reviewed policy ([factory/agents.toml](factory/agents.toml) or generated `/etc/paseo-factory/agents.toml`, version 1 or 2) pins allowed models, coder preference order, review models, and second-opinion floors:

- **Independence hierarchy:** the controller prefers a reviewer from another model family (`other-provider`), then another pinned model (`other-model`), then a fresh session (`fresh-session`). Models with unknown family never qualify for `other-provider`.
- **Second-opinion floors:** sensitive targets (`demo` in the default template) require two separate passing reviewer sessions.
- **Structured JSON verdict:** reviewers run with `--output-schema` matching [factory/review-schema.json](factory/review-schema.json) (`verdict`, `findings[]`, `test_integrity`, `within_task_scope`, optional `decisions_honored` and `browser_criteria`). When owner decisions exist in the task discussion, both coding and independent review prompts include them and require `decisions_honored`.
- **Deterministic escalation & bounded revision:** `crates/order-up-adapters/src/paseo.rs::evaluate_verdict` overrides `"pass"` to `"escalate"` whenever `within_task_scope` is false, `decisions_honored` is false, `test_integrity.weakened` or `hardcoded_or_special_cased` is true, any `major` or `blocker` finding exists, or any browser criterion failed. When independent review returns actionable `"changes"` (not `"escalate"`), the controller automatically queues at most one bounded coder revision round carrying the prior candidate diff and findings forward through full re-verification and fresh review before escalating to `needs_you`.
- **Parallel domain review specialists (`review_fanout`):** opt-in (`enabled: false` by default) in `config.json`. When enabled and changed files meet `min_changed_files`, the deterministic router selects up to `max_specialists` read-only lenses (`security`, `migrations`, `concurrency`, `test_integrity`). Specialists run concurrently over their scoped file subsets, persist `review_specialist:<lens>` sub-rounds, and synthesize findings deterministically into the primary verdict without dropping blockers or majors.
- **Cooldown & failover:** terminal authentication or quota errors place a provider in cooldown (default 4 hours) and automatically retry the step on the next available provider in a fresh checkout.

### Limits

| Limit | Default |
| --- | --- |
| Open order up pull requests | `3` across enrolled repositories (`limits.max_open_prs`) |
| Daily starts | `6` per UTC day (`limits.max_daily_starts`) |
| Concurrent coding sessions | `2` (`limits.max_coding_sessions`) |
| Total attempts per run | `3` (2 retries; `max_attempts`) |
| Coding deadline | `45` minutes (from `factory/tasks/implement.toml`) |
| Review deadline | `15` minutes |
| Verification deadline | `3` hours (or stage `hours`) |
| Minimum free disk | `100 GiB` |

If an unresolved coding launch holds a slot, inspect active slots with `POST /api/v1/rpc` (`coder_slots`). Release confirmed-dead sessions via `release_coder_slot`, or clear confirmed-absent PR writes via `abandon_publication`.

## Concurrent builder gates and capacity model

`order-up-gate` (`lab-gate`, implemented in [crates/order-up-gate/src/slots.rs](crates/order-up-gate/src/slots.rs), [gate.rs](crates/order-up-gate/src/gate.rs), [runtime.rs](crates/order-up-gate/src/runtime.rs), and [watchdog.rs](crates/order-up-gate/src/watchdog.rs)) arbitrates CPU, memory, and lock budgets across manual checks, CI gates, and automated verifier runs.

```mermaid
flowchart LR
    Req["Gate Request (CLI or Verifier)"]
    Res{"builder-slot Released?"}
    Class{"Admission Mode"}
    Shared["Shared Pool (Up to 3 Gates, 18 GiB, 18 Jobs)"]
    Bg["Background Lane (1 Gate, max 17 GiB, max 14 Jobs)"]
    Excl["Exclusive Lane (Whole Builder)"]
    Run["Systemd Cgroup (MemoryMax, Bounded Swap, CPUQuota, Isolated sccache)"]
    Watch["Wall-Clock Timeout & Hung-Test Watchdog (Exit 124)"]

    Req --> Res
    Res -->|"Exit 75 (Reserved)"| Hold["Refuse / Wait for Owner Release"]
    Res -->|"Exit 0"| Class
    Class -->|"--memory-gb N --jobs N"| Shared
    Class -->|"--background"| Bg
    Class -->|"--exclusive"| Excl
    Shared --> Run
    Bg --> Run
    Excl --> Run
    Run --> Watch
```

### Shared pool budgets and isolation

```text
shared_memory = min(18 GiB, host_memory - 13 GiB)
shared_jobs   = min(18, host_threads)
max_gates     = 3 concurrent gates
```

- **Host reserve:** `13 GiB` stays reserved for the OS, Paseo daemon, active agents, and host services.
- **Hard cgroup bounds:** every admitted worker runs in a transient user systemd unit with `MemoryMax`, `MemorySwapMax=0` (or a `4G` zram swap cushion for non-exclusive Nix evaluations so brief evaluator peaks do not hard-kill at `MemoryMax`), `CPUQuota` (`jobs * 100%`), `ManagedOOMMemoryPressure=kill`, and its own `SCCACHE_SERVER_UDS` socket so concurrent gates never contend on one `sccache` daemon.
- **Admission modes:**
  - **Ordinary measured (`--memory-gb N --jobs N`):** shares the 18 GiB / 18 jobs / 3 gates pool when budgets and locks fit. Admission never shrinks a declared budget.
  - **Background (`--background`):** at most one background gate at a time, capped at **17 GiB and 14 CPU jobs**, leaving room for at least one small ordinary check.
  - **Exclusive (`--exclusive`):** holds the whole builder for VM gates, large Nix checks, and unmeasured work. An older exclusive waiter drains the pool so smaller requests cannot starve it.
- **Lock scopes:** default admission holds repository-wide exclusion. Pass `--isolated` when checkout, `CARGO_TARGET_DIR`, ports, and databases are private (locks resolved worktree + target dir only). Pass `--project-fixtures` to share a checkout/target lock plus a project fixture lock. Every claim also holds legacy lock files in shared mode so older wrappers cannot bypass the ledger (`~/.local/state/lab-build/pool/`). Never nest `lab-gate` calls.

```sh
lab-gate --project owner/repository --memory-gb 4 --jobs 4 -- bash scripts/check.sh
lab-gate --project owner/repository --background --isolated --memory-gb 6 --jobs 6 -- bash scripts/campaign.sh
lab-gate --project owner/repository --exclusive -- bash scripts/full-vm-gate.sh
```

### Wall-clock timeouts and hung-test watchdog

Admitted payloads enforce two automatic guards (starting only after admission, never while queued):

- **Wall-clock timeout:** defaults to `30m` for ordinary/background gates and `90m` for exclusive gates (backed by systemd `RuntimeMaxSec`).
- **Hung-test watchdog:** defaults to `5m` of silence after observing a Rust `libtest` 60-second warning or `cargo-nextest` `SLOW` line on stdout/stderr or redirected log files.

Configure defaults in `/etc/order-up/gate-policy.toml` under `[timeouts]` (`ordinary_seconds`, `background_seconds`, `exclusive_seconds`, `hung_test_seconds`) or per-class `max_runtime_seconds`, and validate with `order-up-gate validate-policy`. Override per invocation with `--timeout DURATION` and `--hung-test-timeout DURATION|off`.

When either guard triggers, `lab-gate` dumps the live cgroup process/thread tree, drains the cgroup, records `timed_out = true` in `~/.local/state/lab-build/history/YYYY-MM-DD.jsonl`, and exits `124`.

### Sharded stages and ordered verification phases

Stage contracts declare `jobs_per_shard`, `mem_per_shard_gb`, `exclusive`, `shardable`, `shard_flag`, `isolation`, `results_glob`, `merge_argv`, `warmup_artifact`, `warmup_into`, and `shard_blocked_by`. Sharded runs execute each partition in its own git worktree and unpack staged warmup archives when present. They merge `results_glob` files even after partial failures, and `shard_blocked_by` sizes the run to one shard.

Verification stages may also declare an ordered `phases` table alongside their complete `argv`. Compatible controllers hold the candidate checkout lock while admitting each phase independently (`fixtures`, `exclusive`, `background`). They drain each worker cgroup via `lab-gate-cleanup` and learn memory budgets (`ceil(peak * 1.5 / GiB) + 1`) from passing phases.

```mermaid
flowchart LR
    Lock["Lock Candidate Checkout"] --> Admit["Admit Next Phase"]
    Admit --> Verify["Run Credential-Free Verifier"]
    Verify --> Clean["Drain Worker Cgroup (lab-gate-cleanup)"]
    Clean --> Release["Release Pool Capacity"]
    Release --> More{"More Phases?"}
    More -->|"Yes"| Admit
    More -->|"No"| Done["Record Complete Verification Receipt"]
```

For phase-aware repository entrypoints, run them directly under `lab-job` without an outer `lab-gate` wrapper:

```sh
lab-job repo-gate -- bash scripts/local-gate.sh --phased --report
```

## Work orders, board, flow map, and delivery times

### Derived stages and work-order kinds

Every workstream stage on the board is derived strictly from recorded evidence:

| Stage | Evidence |
| --- | --- |
| Shaping | Open issue with no run, or run before coding |
| Coding | Run in coding or packaging |
| Verifying | Run queued for or inside verification |
| Review | Run queued for, inside, or finished with review |
| PR | Run publishing or with an open pull request |
| Merged | Run merged or stage run completed |
| Live | Verified rollout receipt for that pull request's revision |

Work orders follow versioned route kinds in [factory/kinds](factory/kinds) (`refit`, `repair`, `upkeep`, `new-build`). Owners can amend a live order's route with optimistic concurrency (`expectedRev`) and a required reason. Amendments cover recording evidence, adding/skipping/reordering stations, changing kind, splitting a linked order, or accepting/declining a route version.

### Notifications (`ntfy`)

The controller pushes once when an item **enters** Calls / Needs you. More than three pushes in ten minutes collapse into one digest. Configure optional push delivery in `config.json`:

```json
{
  "ntfy": {
    "server": "https://push.example",
    "topic": "order-up",
    "token_file": "~/.config/order-up/push.token"
  }
}
```

Without `ntfy`, notifications stay quiet and nothing fails.

### Delivery times, forecasts, and deployment timings

- **Logbook:** combines Lific audit timestamps, controller attempt intervals, GitHub PR open/close/merge observations, and verified deployment receipts without double-counting concurrent phases.
- **Forecasts:** once a cohort has at least ten comparable finishes at the current elapsed age, the controller computes 50th and 80th percentile wall-clock ranges and stores immutable 30-minute snapshots in `delivery-forecasts.sqlite3`. Open owner decisions and unresolved dependencies pause estimates.
- **Deployment timings:** [factory/deployment-sources.toml](factory/deployment-sources.toml) maps root-owned Prometheus textfile rollout receipts to environments and enrolled repositories. Each verified receipt records the exact revision and monotonic remote deploy duration across restarts.

## Monitoring and snapshots

Daily weekday triage (`America/New_York`, disabled until enabled in Schedule) reads monitors declared in [factory/monitoring.toml](factory/monitoring.toml) via [crates/order-up-controller/src/monitoring.rs](crates/order-up-controller/src/monitoring.rs):

| Kind | Reads | Key fields |
| --- | --- | --- |
| `lab-app` | Prometheus & Loki metrics, readiness, alerts, build version, and log level counts | `app`, `role`, `location` |
| `readiness` | HTTP readiness URL | `url` |
| `snapshot` | Private JSON snapshot endpoint matching the snapshot contract | `url`, `origin`, optional `enabled_file`, `max_age_seconds` (180), `timeout_seconds` (35) |
| `autodeploy` | Last deployed revisions from lab autodeploy records | — |

One triage report stays open at a time (`order up triage · DATE`, source `order-up:triage:DATE`; legacy `Factory triage` titles remain readable). Reports carry aggregate metrics and coverage gaps only—never raw logs or private rows—and assign the owner only when firing alerts require attention.

### Snapshot contract

External monitoring hosts (for example, over a dedicated WireGuard peer) serve a read-only `GET /snapshot` JSON document checked for:

- payload size `<= 64 KiB`;
- `schema_version == 1` and matching `origin`;
- UTC ISO-8601 `collected_at` within `max_age_seconds`;
- `readings` map containing `readiness`, `readiness_sample_age_seconds`, `scrapes`, `grafana_alerts`, `application_log_counts_1h`, `server_errors_15m`, and `deployed_revision`.

Monitors with `enabled_file` stay dormant until that file exists under the config directory (`~/.config/order-up/`, with legacy fallback `~/.config/paseo-lific-factory/`).

### Optional AI Builder Watcher

`builder_watcher` (in [crates/order-up-controller/src/builder_watcher.rs](crates/order-up-controller/src/builder_watcher.rs)) is an **optional, off-by-default** throughput supervisor toggleable via RPC (`action: "builder_watcher"`) or the Paseo **Ops → Schedule** tab:

- **Hybrid trigger:** every 5 minutes (configurable `tripwire_interval_secs`) a cheap deterministic check inspects `runs.sqlite3`, pending coder slots, Land Queue state, live provider health, `lab-gate` pool/history (`~/.local/state/lab-build/`), disk free space, and memory — spending **zero LLM calls when healthy**. A read-only structured AI review session wakes immediately on anomalies (subject to `anomaly_cooldown_secs`, default 30m) or on a periodic throughput audit interval (`audit_interval_secs`, default 4h). Always respects `builder-slot`.
- **Two modes:**
  - `shadow` (default when enabled): logs validated would-be Tier 0 actions without mutating controller state, files deduplicated `factory-proposed` issues for systemic bottlenecks, and escalates unfixable blockers to the owner.
  - `remediate`: additionally executes allowlisted, reversible Tier 0 actions (`prefer_provider`, `disable_provider`, `release_coder_slot`, `retry_run`) with safety invariants (never disables the last healthy provider, never retries under `execution_hold`, never releases a manually held slot), per-action cooldowns, and an hourly cap.
- **Paseo escalation path:** when the watcher detects a blocker it cannot safely fix, it files a deduplicated `builder-watcher` + `escalation` issue, keeps its Paseo watcher session unarchived (quiet runs are archived automatically), injects a priority-1 `WATCHER · ESCALATION` card into `order_up_board.needsYou` (bumping Paseo's sidebar attention badge and firing `ntfy` if configured), and clears automatically when the linked issue closes or the escalation is dismissed in Paseo.

## NixOS modules, auto-deploy, state, and recovery

### NixOS flake modules

Import `nixosModules.default` for composable `services.order-up.*` configuration, or `nixosModules.allInOne` for a single-host turnkey deployment:

| Module / Option group | What it provisions |
| --- | --- |
| `services.order-up.enable` | `factory-check` account, `paseo-factory-check` & `order-up-review-browser` sudo rules, `lab-gate-cleanup`, `builder-slot`, `gitleaks`, `/var/lib/paseo-factory/{inputs,checks}` |
| `services.order-up.server` | `order-up-server.service` user unit (loopback `:8741`, `--read-write`, `--controller`, `--config`, `--allow-host`, `--paseo-url`) |
| `services.order-up.board` | `order-up-board.service` user unit (read-only loopback `:8740`) |
| `services.order-up.autodeploy` | `order-up-autodeploy.timer` & CLI (`run`, `deploy`, `rollback`, `retry`, `status`) updating user-space server, board, and plugin via `lab-gate` |
| `services.order-up.paseo` | Optional managed `paseo.service` (`paseo.manage = true`), `paseo-agents.slice` memory ceiling, and `order-up-paseo-prompt` reconciler |
| `services.order-up.lific` | `mode = "local"` (managed loopback `lific.service`), `"remote"` (`order-up-lific-mcp` wrapper), or `"disabled"` |
| `services.order-up.providers` | `factory-coder` account, Squid proxy (`127.0.0.1:841`), nftables egress clamp, `factory-coder-login`, and `factory-coder-providers.service` |
| `services.order-up.agentTools` | `lab-job`, `lab-job-wait`, `paseo-handoff`, `paseo-job-guard`, `order-up-git`, `order-up-pr`, `order-up-tests`, `order-up-worktree`, `order-up-doc-check`, `order-up-audit-scan`, global Git hooks, and Claude/Codex/Antigravity token-hygiene configs |

### Configuration, database, and backups

- **Controller configuration:** pass `--read-write --controller --config FILE`. The server requires an explicit file. See the [minimal configuration](README.md#configuring-it).
- **Builder reservation:** `builder-slot` checks `ORDER_UP_CONFIG`, then `~/.config/order-up/config.json`, then the legacy `~/.config/paseo-lific-factory/config.json`.
- **Database:** the controller uses `runs.sqlite3` under `state` unless you pass `--db PATH`. Use an explicit path for standalone read-only access.
- **Offline migrations:** stop `order-up-server.service` first, then run `order-up migrate <status|adopt-baseline|up|down> --database PATH`.
- **Pinned-SHA benchmarks:** validate or replay historical task suites across solo and cross-provider routing profiles with `order-up benchmark <list|validate|run> benchmarks/<suite-slug> --repo DIR`. Pass `--dry-run` to verify pinned commits and prompt templates before live Paseo runs.
- **Cross-provider advisor MCP & tiered routing:** configure opt-in `[advisor_policy]` and `[recon_policy]` in `agents.toml` (`advisor_model`, `recon_model`, `max_calls`, `checkpoints`, `require_other_family`). Coding CLIs consult the advisor via `order-up advisor-mcp`, forwarding stdio JSON-RPC to `POST /api/v1/mcp/advisor`. Pre-coding recon emits a backwards-compatible ordered step plan (`steps`, `risks`, `split_recommended`), persisted in `rounds` (`kind = "recon"`) and `attempt_events`. On retries, order up builds an explicit **Replan Brief** comparing planned vs. touched files and completed vs. remaining steps. Inspect active plans and replan diffs on `/runs/{id}` and `GET /api/v1/runs/{id}/checkpoints`.
- **Consistent backup:** run `order-up-verifier backup SOURCE DEST` before off-host Restic backups. Provider secrets never enter verifier workspaces or queue backups.
- **Tracker abstraction:** `crates/order-up-adapters/src/tracker.rs` maps tracker errors into `Unavailable` (keep local state and retry via durable outbox), `Refused` (settle without retrying), and `Conflict` (re-read and decide again).

### Service diagnostics

Inspect running user services and host policy on a builder host:

```sh
systemctl --user status order-up-server.service order-up-board.service order-up-autodeploy.timer
journalctl --user -u order-up-server.service -n 50
order-up-autodeploy status
order-up-gate validate-policy
paseo plugin ls --json
```

## Remote Paseo daemon mode (Buzz)

OrderUp can run directly inside a hosted per-developer Paseo daemon container (`--runtime remote` or `ORDER_UP_RUNTIME=remote`) without systemd, `sudo -u factory-check`, or Lific.

In this mode each developer's Paseo daemon runs a single `order-up-server` binary alongside `paseo` and `buzz`:

- **Read-only daemon, writing Sandboxes:** configure `buzz` in `config.json` to delegate coding, independent review, and notifications over the Buzz relay (`buzz --format json messages send|thread`). Remote Buzz Sandboxes sign commits, push branches, and reply in-thread with a fenced `order-up-result` or `order-up-review` JSON block.
- **No `order-up-board` sidecar needed:** set `ORDER_UP_SERVER_API=http://127.0.0.1:8741` on the Paseo daemon. The OrderUp Paseo plugin reads `/builder/api/board.json` directly from `order-up-server`.
- **Zero-`gh` read-only GitHub & Git auth:** in `remote` mode, `order-up-server` uses a native `reqwest` GitHub REST/GraphQL client (`HttpGitHubClient`, refusing write calls by default unless `github_write_enabled: true`) and leaves Git credential handling to `~/.gitconfig` (e.g. `paseo-code credential`), so no `gh` binary is required in the container.
- **Real GitHub CI verification (`RemoteCiVerifier`):** polls GitHub check runs and commit statuses for the candidate SHA and feeds failures into OrderUp's Test Health and automated CI-fix loops (set `remote_ci_require_checks: true` to fail when a repo reports zero checks).
- **Activity digest API:** `GET /api/v1/digest?hours=24&repos=owner/repo` exports bounded per-instance run summaries for cross-developer aggregation.
- **Trackerless PA intake & session adoption:** omit `lific_url` / `key_file` to run with `NoopTracker`. Create runs via `POST /api/v1/runs` or adopt live Paseo sessions via `POST /api/v1/runs/attach`.
- **Buzz auto-discovery:** instead of listing `buzz.agents` inline, set `BUZZ_PASEO_AGENTS`, `BUZZ_PASEO_AGENTS_FILE`, or `buzz_agents_file` plus optional `provider_families` and `remote_paseo_cwd`.
- **Kubernetes Sandbox control plane:** set `cluster.mode = "kubernetes"` (or run in-cluster with `ORDER_UP_K8S_*` env vars) to inspect `Sandbox` and `SandboxClaim` workers, enforce `ResourceQuota` backpressure, and operate `/api/v1/cluster*` endpoints.
- **Work-lesson store & repeat-violation tagging:** reviewers tag findings with `rule_ref`, `repeat_violation`, and `deterministic_check_candidate`. The controller persists lessons from review findings, gate retries, and owner waits into `work_lessons`, served at `GET /api/v1/lessons` and exported to `/metrics`.

For hosted Paseo providers, follow the [Buzz and Paseo guide](docs/buzz-paseo.md). The following alternative uses the Buzz CLI directly. Set the channel and both agent keys before starting the controller.

```json
{
  "state": "/data/order-up",
  "runtime": "remote",
  "owner": "alice",
  "host_alias": "buzz",
  "remote_ci_require_checks": true,
  "projects_file": "/data/order-up/projects.toml",
  "buzz": {
    "cli_path": "/usr/local/bin/buzz",
    "channel_id": "00000000-0000-4000-8000-000000000001",
    "agents": {
      "codex-sandbox": {
        "pubkey": "<64-hex-nostr-pubkey>",
        "family": "openai",
        "models": ["gpt-5.4"]
      },
      "claude-sandbox": {
        "pubkey": "<64-hex-nostr-pubkey>",
        "family": "anthropic",
        "models": ["claude-sonnet-4-6"]
      }
    }
  }
}
```

## Standalone non-Nix operation

Build the server, admin CLI and board with Cargo. A full workspace build also needs DuckDB for Fleet. Run each server example separately.

```sh
# 1. Build binaries and initialize SQLite schema
cargo build --release --locked -p order-up-server -p order-up-board --bins
mkdir -p ~/.local/state/order-up
./target/release/order-up migrate up --database ~/.local/state/order-up/runs.sqlite3 --create

# 2. Run unified UI + API (read-only by default; add --read-write --controller --config for execution)
./target/release/order-up-server \
  --listen 127.0.0.1:8741 \
  --db ~/.local/state/order-up/runs.sqlite3 \
  --projects ./factory/projects.toml

# 3. Run in remote/container mode (no systemd or local factory-check needed)
./target/release/order-up-server \
  --read-write --controller --runtime remote \
  --config /data/order-up/config.json \
  --db /data/order-up/runs.sqlite3 \
  --listen 127.0.0.1:8741

# 4. Run standalone read-only gate board
./target/release/order-up-board --listen 127.0.0.1:8740
```

See [factory/ACTIVATION.md](factory/ACTIVATION.md) for the complete validation, migration, NixOS rollout, and end-to-end verification runbook.
