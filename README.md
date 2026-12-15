# order up

order up turns a tracker issue or a task from a Paseo assistant into a reviewed pull request. It asks the owner when work needs a decision.

[Try the local dashboard](#3-standalone-local-binaries-no-nixos-required) · [Connect Buzz and Paseo](docs/buzz-paseo.md) · [Contribute](CONTRIBUTING.md)

A coding agent works in isolation. The controller verifies the change and requests an independent review. When checks and independent review pass, queued PRs targeting test or staging sites can merge automatically through the Land Queue under branch protection. Production releases always require human approval and alert the human driver when ready.

![Orders dashboard with no active runs in a fresh read-only session](docs/orders.png)

## Source distribution

Use a fresh database for this distribution. Its baseline schema uses the demo target.
Do not reuse a database or shared gate directory from a private development build.

Autodeploy is off by default. Before enabling it, set `services.order-up.autodeploy.repo` to a trusted repository you control.
The standalone autodeployer accepts `--repo`. The default URL uses the reserved `.invalid` domain.
Replace the example registry with your own. Historical benchmark commits are unavailable in this source distribution.
See [the contributor guide](CONTRIBUTING.md) for fixture coverage.

## Architecture

```mermaid
flowchart LR
    Owner["Owner (Web UI / Paseo / Lific)"]
    Server["order-up-server (Web UI + SSE + API + Controller)"]
    DB[("sole-writer SQLite (runs.sqlite3)")]
    Lific["Lific Tracker (Issues, Blockers, Milestones)"]
    Paseo["Paseo Daemon (Coding & Review Sessions)"]
    Coder["factory-coder (Isolated Sandbox + Proxy)"]
    Gate["order-up-gate (18 GiB / 18 jobs / 3 gates)"]
    Board["order-up-board (Read-Only Gate Queue + SSE)"]
    Verifier["order-up-verifier (factory-check, No Credentials)"]
    GitHub["GitHub (Draft PRs & CI Watch)"]

    Owner <--> Server
    Owner <--> Paseo
    Owner <--> Lific
    Server <--> DB
    Server <--> Lific
    Server <--> Paseo
    Paseo --> Coder
    Server -->|"Signed bundle + fixed sudo"| Verifier
    Verifier --> Gate
    Gate --> Board
    Server -->|"Draft PRs & CI poll"| GitHub
```

## What it does

| Stage | What happens |
| --- | --- |
| Shaping | The issue is queued against an enrolled repository. |
| Coding | An isolated session writes the change and leaves a working-tree patch. |
| Verifying | A credential-free verifier runs the repository's own checks against the signed candidate. |
| Review | A separate model provider reviews the verified candidate and returns a structured JSON verdict. |
| PR | A draft pull request is opened for the exact verified commit. |
| Merged | A person merges the pull request, or the Land Queue merges it automatically once checks, review, and branch protection pass (for example, deploying to a test or staging site). |
| Release approval | Production releases and release tags stop at the pass and alert the human driver (**Calls** / **Now** plus configured `ntfy` or Buzz push alerts). |
| Live | A rollout receipt confirms the revision reached an environment. |

Every stage above comes from recorded evidence. No stage is set by hand.

**order up's web UI** (`order-up-server`) and **Paseo plugin** share the Architectural Michelin Pass theme with real-time Server-Sent Events (SSE), SVG induction burners, and thermal-chit cards. **Orders** and **Flow** show in-flight work across enrolled projects. **Calls** (and **Now** in Paseo) hold only what needs a person: a stopped run, a verified commit ready to publish, or an open tracker question. **Builder** shows live gate slots, waiting queues, and active coding sessions, while **Health** surfaces gate bottlenecks, stuck agents, and test health.

## Features

- **Isolated coding and credential-free verification:** coding agents run inside Landlock/bubblewrap sandboxes (`factory-coder`) or remote Sandboxes. A separate credential-free verifier (`factory-check`) or GitHub CI (`RemoteCiVerifier`) validates each signed candidate against the repository's `.order-up.toml` stage manifest at the frozen base commit.
- **Cross-provider independent review & work-lesson store:** reviews run on an independent model family with structured JSON verdicts, `rule_ref` repeat-violation tagging, and automatic persistence of recurring lessons (`GET /api/v1/lessons`).
- **Land Queue & speculative lanes:** serializes rebases onto `main`/`master`, carries forward clean disjoint reviews via `git patch-id`, supports batch bisection (`land_batch_size`) and speculative parallel verification (`land_speculative_lanes`) with cryptographic tree promotion, and guards active branches via a `pre-push` hook.
- **Builder admission gate & hung-test watchdog:** `order-up-gate` (`lab-gate`) coordinates shared (`18 GiB / 18 jobs / 3 slots`), `--background`, and `--exclusive` runs with cgroup cleanup, OOM reporting, and silence-based hung-test detection (`exit 124`).
- **Test health tracking:** aggregates verifier runs, `lab-gate` JSONL history, and GitHub Actions rerun flakes into `healthy`, `flaky`, or `broken` status (`GET /api/v1/tests` and `order-up-tests`).
- **Playwright browser review:** runs declarative UI criteria and interactive FIFO browser sessions against candidate builds via `order-up-review-browser`.
- **Flexible deployment & Kubernetes Sandboxes:** runs as a single-host NixOS stack, composable NixOS modules, standalone non-Nix Cargo binaries, or a `--runtime remote` Paseo daemon sidecar with Buzz relay, trackerless PA intake (`/api/v1/runs`), and Kubernetes `Sandbox`/`SandboxClaim` integration (`/api/v1/cluster`).

## Ways to run order up

order up is built in Rust across eleven workspace crates backed by [`sole-writer`](https://crates.io/crates/sole-writer) SQLite, Axum, Maud, and pinned htmx 4.0, packaged with NixOS flake modules and standard Cargo builds.

### 1. Turnkey single-host NixOS (`nixosModules.allInOne`)

The module enables the server, board, verifier, isolated coder, managed Paseo and local Lific.
The controller stays off by default. To run it, [create the configuration file](#configuring-it) first and enable it explicitly as shown below.
Replace `operator` with your local account.

```nix
{
  imports = [ order-up.nixosModules.allInOne ];
  services.order-up = {
    user = "operator";
    hostAlias = "lab";
    publicUrl = "https://order-up.example.test";
    server.controller = true;
    server.configFile = "/home/operator/.config/order-up/config.json";
  };
}
```

The bundled registry and monitoring files are examples. Prepare a reviewed `./factory` directory with your registry, `types/`, monitoring files and policies. Keep credentials outside this directory because Nix copies it into the store.

```nix
{
  services.order-up = {
    server.projectsFile = "${./factory}/projects.toml";
    verifier.projectsFile = ./factory/projects.toml;
    verifier.monitoringFile = ./factory/monitoring.toml;
  };
}
```

The controller and verifier must agree on each target's profile digest. When upgrading, set both registry options together to preserve existing enrollments.

### 2. Composable NixOS split modules (`nixosModules.default`)

Import `nixosModules.default` and enable only the components you need (for example, a builder host pointing at a remote Lific instance):

```nix
{
  imports = [ order-up.nixosModules.default ];
  services.order-up = {
    enable = true;
    user = "operator";
    server = {
      enable = true;
      readWrite = true;
      controller = true;
      configFile = "/home/operator/.config/order-up/config.json";
      projectsFile = "${./factory}/projects.toml";
    };
    verifier.projectsFile = ./factory/projects.toml;
    verifier.monitoringFile = ./factory/monitoring.toml;
    board.enable = true;
    paseo.manage = true;
    lific = { mode = "remote"; url = "https://lific.example.test"; };
  };
}
```

### 3. Standalone local binaries (no NixOS required)

Start in the repository root with the [pinned Rust toolchain](rust-toolchain.toml). This demo uses bundled SQLite and skips the optional DuckDB fleet crate.
Use a fresh state directory for the demo. If you have existing data, choose a different path in both commands.

```sh
cargo build --release --locked -p order-up-server -p order-up-board --bins
mkdir -p ~/.local/state/order-up
./target/release/order-up migrate up --database ~/.local/state/order-up/runs.sqlite3 --create

# Read-only web UI & loopback API
./target/release/order-up-server \
  --listen 127.0.0.1:8741 \
  --db ~/.local/state/order-up/runs.sqlite3 \
  --projects ./factory/projects.toml
```

Keep the server running. In a second terminal, check readiness and optionally start the builder board.

```sh
curl -fsS http://127.0.0.1:8741/ready
./target/release/order-up-board --listen 127.0.0.1:8740
```

Open [the dashboard](http://127.0.0.1:8741/). Expect `"ready":true` and `"mode":"read-only"` from the readiness check.
Explore Orders, then open Builder. A new database has no runs. This demo starts no agents and needs no credentials.
Press Ctrl+C in each terminal to stop the services.

![Builder dashboard showing an idle queue](docs/builder.png)

| Symptom | Next step |
| --- | --- |
| Connection refused | Check that the server terminal is still running and the URL uses port 8741. |
| Database cannot open | Check the path and permissions. For a new database, run the migration above before starting the read-only server. |
| HTTP 421 | Use the loopback URL above. Only allow a proxy host after you configure authentication. |
| Writes return HTTP 405 | The demo is read-only. Use the controller instructions below for real work. |

### 4. Remote Paseo daemon sidecar (`--runtime remote`, Buzz, trackerless, or Kubernetes)

Follow the [Buzz and Paseo guide](docs/buzz-paseo.md) to configure providers, enroll a repository and install the plugin. Remote mode polls GitHub CI. **Set `remote_ci_require_checks` to `true`.**
By default, verification can pass if no checks appear during the grace period.
The hosted guide requires checks. Lific, systemd and the local verifier are optional.

```sh
./target/release/order-up-server \
  --read-write --controller --runtime remote \
  --config /data/order-up/config.json \
  --db /data/order-up/runs.sqlite3 \
  --listen 127.0.0.1:8741

# In a second terminal, queue real work for the enrolled demo target
curl -fsS -H 'content-type: application/json' -H 'x-order-up-local: 1' \
  -d '{"target_id":"demo","title":"Fix retry backoff","instructions":"Add jittered backoff on 429."}' \
  http://127.0.0.1:8741/api/v1/runs
```

### 5. Multi-host Paseo plugin & Fleet Digest

Install `plugin/` into Paseo (`>=0.17.3 <0.22.0`) and point `ORDER_UP_SERVER_API` at `http://127.0.0.1:8741`. One Paseo client can connect to multiple order up hosts simultaneously (each with its own `ORDER_UP_HOST_ALIAS`), and external tools can aggregate per-instance run activity via `GET /api/v1/digest?hours=24`.

## Configuring it

For a local controller, save this minimal JSON as `~/.config/order-up/config.json`. Replace the owner with your tracker identity.

```json
{
  "state": "~/.local/state/order-up",
  "owner": "operator"
}
```

The server requires `--read-write --controller --config FILE` to run the controller. NixOS passes these flags for the enabled controller.
Keep the state directory private. Stop the read-only demo before starting the controller on the same port.
For real work, configure providers and supply a reviewed registry through `--projects FILE` or `projects_file`.
Use [the activation guide](factory/ACTIVATION.md) for a local builder or [the hosted guide](docs/buzz-paseo.md) for a remote daemon.

| Key | Meaning |
| --- | --- |
| `state` | Required directory for the controller lock and default database |
| `owner` | Who order up asks when it needs a person |
| `lific_url`, `key_file` | Tracker endpoint and file holding its API key |
| `report_project` | Project holding order up's own triage reports |
| `live_environments` | Environment names that count as shipped |
| `limits` | Caps on coding sessions, daily starts, open PRs, and attempts |
| `ntfy` | Optional push channel for newly surfaced owner calls |
| `projects_file` | Path to the target registry, overridden by `--projects` |
| `remote_ci_require_checks` | Set to `true` to fail remote verification when no checks appear |

A tracker address must use `https`, or loopback `http` for local fixtures, because a credential travels on every request.

## Guardrails

- It will not bypass branch protection (never uses `--admin`) or skip the configured verification policy. Verified PRs targeting test or staging sites may merge automatically through the Land Queue once checks and review pass.
- It will not cut a production release or push a production tag without fresh human approval; when release approval is needed, it alerts the human driver via **Calls** / **Now** and configured push channels (`ntfy` / Buzz).
- It will not treat a tracker reply as production release approval.
- It will not retry a run that has exhausted its attempts; it offers a fresh run instead.

On a local NixOS builder, the account that writes code (`factory-coder`) is not the account that verifies it (`factory-check`), and neither holds publishing or release credentials.

## Layout

| Path | Contents |
| --- | --- |
| `crates/order-up-core/` | Pure domain types, work-order routes, station derivation, and read-model projections |
| `crates/order-up-db/` | SQLite access, `sqlx::migrate!` schema migrations, baseline adoption, and `sole-writer` durable WAL store |
| `crates/order-up-adapters/` | External adapters: Lific tracker, GitHub CLI, Paseo CLI, verifier, `ntfy`, and git mirrors |
| `crates/order-up-controller/` | Controller tick loop, pipeline supervisor, outbox, PR watcher, rollout receipts, monitoring, and RPC dispatcher |
| `crates/order-up-webkit/` | Shared Maud UI shell, Architectural Michelin Pass stylesheet, SSE script, and pinned htmx 4.0 assets |
| `crates/order-up-board/` | Standalone read-only builder gate queue board with SSE (`order-up-board`) |
| `crates/order-up-server/` | Unified web UI, loopback JSON API, SSE streams, embedded controller host, and offline migration CLI (`order-up-server`, `order-up`) |
| `crates/order-up-verifier/` | Isolated candidate verifier, browser review target, coder sandbox launcher, backup CLI, and snapshot reader (`order-up-verifier`) |
| `crates/order-up-autodeploy/` | Pure-Rust user-space auto-deployer for `order-up-server`, `order-up-board`, and the Paseo plugin (`order-up-autodeploy`) |
| `crates/order-up-gate/` | Builder admission gate, hung-test watchdog, cgroup cleanup, reservation probe, `lab-job`, and `paseo-handoff` (`order-up-gate`, `lab-gate`) |
| `crates/order-up-fleet/` | Optional read-only multi-instance Fleet aggregator (Litestream LTX streaming + DuckDB Parquet analytics + fail-closed ACL HTTP/SSE/MCP) |
| `plugin/` | Paseo plugin: loopback HTTP/SSE client, Now/Builder/Health/Fleet tabs, Roadmap/Inbox screens, side panel gate monitor, and sidebar header rows |
| `nix/` | NixOS modules (`services.order-up.*`) for the server, board, verifier, coding sandbox, autodeploy, Paseo, Lific, and agent tools |
| `factory/` | Reviewed TOML data files (projects, kinds, tasks, prompts, types, monitoring) and Playwright browser driver |
| `benchmarks/` | Pinned-SHA benchmark suites (`benchmarks/<suite-slug>/suite.yaml` + `tasks/*.yaml`) for comparing models, prompts, and cross-provider routing profiles |
| `tests/` | NixOS VM integration tests covering server, board, autodeploy, verifier, browser review, coder isolation, and all-in-one stack |
| `fuzz/` | `cargo-fuzz` targets covering gate policies, redaction, manifests, board assembly, autodeploy inputs, and adapter parsers |
| `ORDER-UP.md` | Full technical reference: architecture, agent communication, gate budgets, configuration, and operations |

## Quality checks and verification

See [the contributor guide](CONTRIBUTING.md) for prerequisites. Use `just qa` for routine checks. Fuzzing, mutation tests and VM checks run separately.

```sh
just qa                                                         # full local suite: check, proptest, audit, doc-check, audit-scan, plugin
just check                                                      # fmt, clippy -D warnings, cargo test --workspace
just proptest 512                                               # property-based test suites across the workspace (custom case count)
just audit                                                      # cargo-machete, cargo-deny (advisories/licenses/sources), cargo-audit
just doc-check                                                  # markdown fences, relative links, Mermaid, and sentence limits
just audit-scan                                                 # secrets, unsafe/unwrap count, cargo-audit, cargo-deny, Nix exposure
just plugin                                                     # Paseo plugin tsc --noEmit + Node unit tests
just fuzz-check                                                 # type-check all 9 libFuzzer targets (nightly + cargo-fuzz)
just fuzz-all 15                                                # smoke-fuzz all 9 targets for 15s each (nightly + cargo-fuzz)
just mutants -p order-up-core -f crates/order-up-core/src/actor.rs  # targeted mutation testing via cargo-mutants
just flake-fast                                                 # fast Nix checks: plugin, order-up-stack-modes, agent-tools
just flake-all                                                  # full Nix flake check including all 10 NixOS VM integration tests
```

## Reviewer evals

Use a running local Paseo daemon to compare two reviewer models or try extra reviewer instructions. The command uses `paseo` and `git` from `PATH`, and selects the daemon through `PASEO_HOME` or `~/.paseo`. Choose provider and model IDs from `paseo provider ls` and `paseo provider models PROVIDER`.

```sh
order-up review-eval --list
order-up review-eval codex BASE_MODEL claude CHALLENGER_MODEL \
  --case premature-acknowledgment --repeats 1 > review-eval.json
```

Omit `--case` to run the full 12-case synthetic corpus. The default is three trials per reviewer per case. For an instructions-only comparison, pass the same provider and model twice and add `--challenger-instructions FILE`. Each trial opens a fresh review session on an isolated checkout. It uses `plan` or `read-only` mode when advertised, and the provider default otherwise. The fixtures simulate candidates whose verification has passed.

The JSON report includes paired verdicts, commit IDs, latency in milliseconds, and separate counts for clean patches held and defects passed. A finding matches when its file, line range, and severity agree with the label. Read the finding text to confirm it describes the expected defect. Provider token and cost totals are unavailable through the structured review adapter. Trial errors are reported separately and cause a nonzero exit. The eval is advisory and runs outside the factory pipeline.

## Documentation

- [ORDER-UP.md](ORDER-UP.md) — complete technical reference and operations guide.
- [docs/order-up.md](docs/order-up.md) — product decision and shared workspace model.
- [plugin/OVERVIEW.md](plugin/OVERVIEW.md) — Paseo plugin screens, side panel, and loopback bridge.
- [crates/order-up-board/README.md](crates/order-up-board/README.md) — standalone builder gate queue board.
- [factory/ACTIVATION.md](factory/ACTIVATION.md) — validation, migration, activation, and verification runbook.
- [CONTRIBUTING.md](CONTRIBUTING.md) — local setup, verification workflow, and pull request checklist.
- [SECURITY.md](SECURITY.md) — privilege boundaries, deployment assumptions, and vulnerability reporting.

## License

Dual-licensed under either of [MIT](LICENSE-MIT) or [Apache-2.0](LICENSE-APACHE), at your option.
