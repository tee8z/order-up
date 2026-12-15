# Order Up

Order Up coordinates AI coding agents from a tracker ticket or Paseo task to a reviewed pull request.
It checks each change, asks a different model family to review it, and sends requested fixes back to the coding agent.

> Built in Rust and battle-tested on **Rust workspaces** (native Cargo dependency-graph scoping, dead-dependency checks and regression proofs) and **Nix flakes**. Any repository can enroll with custom `.order-up.toml` stages, though non-Rust stacks are less tested.

[Try it locally](#try-it-locally) · [Investigate a run](docs/observability.md) · [Choose a setup](#architecture) · [Operations](docs/operations.md) · [Contribute](CONTRIBUTING.md)

https://github.com/user-attachments/assets/af3dc55f-700a-445d-b301-11dd8638e237

*60-second walkthrough of a single-developer local controller with synthetic tickets: Orders dashboard, Cargo dependency-graph change detection, The Pass speculative merge queue, cross-model assumptions, Calls, and self-improving Dreams.*

## What Order Up does

| Capability | What you can see or do |
| --- | --- |
| [Autonomous delivery](docs/delivery.md) | Follow a ticket through coding, review and the merge queue. Step in when an agent needs a decision. |
| [Independent review](docs/review.md) | Compare assumptions from the coder and reviewer. Add specialist reviews for sensitive changes. |
| [Structured agent handoffs](docs/protocol.md) | Pass bounded typed packets and schema-enforced verdicts instead of raw chat transcripts. |
| [Self-correction](docs/self-correction.md) | Turn repeated mistakes into proposed skill updates or regression checks. |
| [Automatic recovery](docs/recovery.md) | Detect an agent stuck in a loop and retry from a verified checkpoint when possible. |
| [Local PR gate & verification](docs/operations.md#replace-github-actions-with-a-local-pr-gate) | Replace GitHub Actions runners on your own box with diff-scoped local checks, warm caches and GitHub commit statuses. Inspect [verification receipts](docs/verification.md). |
| [Paseo integration](plugin/OVERVIEW.md) | Start tasks, watch live runs and forecasts, open agent threads and answer **Calls** from desktop or mobile with the included Paseo plugin. |
| [Fleet visibility](docs/fleet.md) | Compare activity, test health and model evaluations across controllers. |

![Orders dashboard with a decision, two drafts, active coding, review, verification and recent merges](docs/orders.png)

*Example with synthetic tickets. The [read-only demo](#try-it-locally) starts with an empty queue.*

## Try it locally

From the repository root, use the [pinned Rust toolchain](rust-toolchain.toml). This read-only demo needs no credentials and starts no agents.
Use a fresh database. Earlier development builds have a different baseline checksum.

```sh
cargo build --release --locked -p order-up-server --bins
state="$(mktemp -d)"
./target/release/order-up migrate up --database "$state/runs.sqlite3" --create
./target/release/order-up-server --listen 127.0.0.1:8741 \
  --db "$state/runs.sqlite3" --projects ./kitchen/projects.toml
```

Open [Orders](http://127.0.0.1:8741/) to see the empty queue. [Builder](http://127.0.0.1:8741/builder/) shows worker activity.
Check [readiness](http://127.0.0.1:8741/ready) for `"ready":true` and `"mode":"read-only"`. Press Ctrl+C to stop.

## How a ticket moves

This diagram shows local verification. In the [hosted workflow](docs/buzz-paseo.md#follow-a-task-from-paseo-to-github), a Buzz agent opens the draft first so Order Up can check its commit on GitHub.

```mermaid
flowchart TD
    H["Head Chef assigns a ticket"] --> L["Line Cook prepares a patch"]
    L --> E["Expeditor runs checks"]
    E -->|Passed| S["Sous Chef reviews the change"]
    E -->|Retry| L
    S -->|Changes requested| L
    S -->|Approved| P["Draft pull request"]
    P -->|Ready and queued| Q["The Pass merges after required checks"]
```

The Sous Chef reviews independently using a different model family. If a decision needs you, the Head Chef flags it in **Calls**.

**Kitchen Brigade** shows the worker pool. Open **Flow** to see where a ticket is waiting.
Production releases require fresh human approval.

## Architecture

[Explore the architecture](docs/architecture.md) or choose a guide for your setup.

| Goal | Guide |
| --- | --- |
| Run agents and checks on a local builder | [NixOS setup](docs/nixos.md) |
| Replace GitHub Actions runners on your own box | [Local PR gate](docs/operations.md#replace-github-actions-with-a-local-pr-gate) |
| Follow runs and answer Calls from Paseo (desktop or mobile) | [Paseo plugin](plugin/OVERVIEW.md) |
| Start tasks in Paseo and run agents in remote sandboxes | [Buzz and Paseo](docs/buzz-paseo.md) |
| See activity and model evaluations across multiple controllers | [Fleet](docs/fleet.md) |
| Enroll a repository, configure checks or recover a controller | [Operations](docs/operations.md) |

Fleet is optional. Each controller manages its own work.

## Configuring it

For Linear teams, see [Configure Linear](docs/linear.md). For optional starter skills, see [Starter skills](docs/self-correction.md#starter-skills).

For a local controller, save this minimal JSON as `~/.config/order-up/config.json`. Replace the owner with your tracker identity.

```json
{
  "state": "~/.local/state/order-up",
  "owner": "operator"
}
```

This file sets the controller owner and state directory. Follow the [NixOS setup](docs/nixos.md) to connect providers and repositories.
For hosted workers, [configure Paseo](docs/buzz-paseo.md) and set `remote_ci_require_checks` to `true`.
Otherwise verification can pass when GitHub reports no checks.

Keep the dashboard private. Read the [security guide](SECURITY.md) before enabling writes or connecting a proxy.

[Local PR gate](docs/operations.md#replace-github-actions-with-a-local-pr-gate) · [Search recent runs](docs/observability.md#search-recent-runs) · [Paseo plugin](plugin/OVERVIEW.md) · [Standalone board](crates/order-up-board/README.md)

## License

Dual-licensed under either of [MIT](LICENSE-MIT) or [Apache-2.0](LICENSE-APACHE), at your option.
