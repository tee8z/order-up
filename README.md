# Order Up

Order Up coordinates AI coding agents from a tracker ticket or Paseo task to a reviewed pull request.
It checks each change, asks a different model family to review it, and sends requested fixes back to the coding agent.

[Try it locally](#try-it-locally) · [Investigate a run](docs/observability.md) · [Choose a setup](#architecture) · [Operations](docs/operations.md) · [Contribute](CONTRIBUTING.md)

## What Order Up does

| Capability | What you can see or do |
| --- | --- |
| [Autonomous delivery](docs/delivery.md) | Follow a ticket through coding, review and the merge queue. Step in when an agent needs a decision. |
| [Independent review](docs/review.md) | Compare assumptions from the coder and reviewer. Add specialist reviews for sensitive changes. |
| [Self-correction](docs/self-correction.md) | Turn repeated mistakes into proposed skill updates or regression checks. |
| [Automatic recovery](docs/recovery.md) | Detect an agent stuck in a loop and retry from a verified checkpoint when possible. |
| [Verification](docs/verification.md) | See which checks ran on a specific commit and which checks the controller skipped. |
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
| Start tasks in Paseo and run agents in remote sandboxes | [Buzz and Paseo](docs/buzz-paseo.md) |
| See activity and model evaluations across multiple controllers | [Fleet](docs/fleet.md) |
| Enroll a repository, configure checks or recover a controller | [Operations](docs/operations.md) |

Fleet is optional. Each controller manages its own work.

## Configuring it

For Linear teams, see [Configure Linear](docs/linear.md).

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

[Local PR gate](docs/operations.md#replace-github-actions-with-a-local-pr-gate) · [Paseo plugin](plugin/OVERVIEW.md) · [Standalone board](crates/order-up-board/README.md)

## Search recent runs

[Investigate a stalled run](docs/observability.md) with the dashboard, Builder Watcher and event history.

With the controller enabled, register `order-up advisor-mcp` as a stdio server for a trusted owner client. You can also send one request from the shell. Replace `order-up` in the arguments with the target key from your projects file.

```sh
echo '{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"history_search","arguments":{"target_id":"order-up","query":"PR 16"}}}' | order-up advisor-mcp
```

Use `history_read` with the same `target_id` and the citation from a hit.

| Citation | What it shows |
| --- | --- |
| `receipt_id` | PR, revision and verified stages. A carried receipt is marked `reused`. |
| `queue_id` | A failed check or verification, even if the PR later merged or closed. Log tails and retry commands stay private. |
| `run_id`, `attempt`, `seq` | Nearby agent-run events and related lesson IDs. |

For a queue failure, `outcome` describes the failed attempt. `queue_state` and `ts` show the entry’s current state and last update. After a PR merges or closes, `revision` is null if the failure card omitted the failed commit.

`history_query` lists up to 25 recent PR records separately from agent attempts. A run or attempt filter limits the response to agent history. A passing receipt does not prove that the PR merged. Always verify the current change independently.

The owner bridge can read any configured target. Receipts require the current target, repository and profile digest. Queue failures record only target and repository. The in-memory index includes up to 256 receipts, 128 queue failures and 1,024 scrubbed events from the last 512 events per run across 64 runs. Standalone failures without a stored failure card are unavailable. Raw agent messages and tool calls are excluded.

## License

Dual-licensed under either of [MIT](LICENSE-MIT) or [Apache-2.0](LICENSE-APACHE), at your option.
