# order up

Order Up coordinates AI coding agents from a tracker ticket or Paseo task to a reviewed pull request.
It checks each change, asks a different model family to review it, and sends requested fixes back to the coding agent.

[Try it locally](#try-it-locally) · [Set up NixOS](kitchen/ACTIVATION.md) · [Run in the cloud with Buzz and Paseo](docs/buzz-paseo.md) · [Contribute](CONTRIBUTING.md)

![Orders dashboard in dark mode with an empty queue](docs/orders.png)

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

```mermaid
flowchart TD
    UI["Orders dashboard"] -->|HTTP| Server["order-up-server"]
    Plugin["Paseo plugin"] -->|Local API| Server
    Server -->|Runs and events| DB[("SQLite")]
    Server -->|Write mode| Chef["Head Chef · controller"]
    Chef <-->|Tickets and decisions| Tracker["Issue tracker"]
    Chef -->|Code and review| Sessions["Paseo sessions"]
    Chef -->|Signed bundle| Checks["Expeditor"]
    Checks --> Gate["Local build queue"]
    Gate -->|Status| Board["Builder board"]
    Chef <-->|Pull requests and remote CI| GitHub["GitHub"]
```

The local demo reads from SQLite. Enable the controller to assign tickets, run checks and open pull requests.

## Configuring it

For a local controller, save this minimal JSON as `~/.config/order-up/config.json`. Replace the owner with your tracker identity.

```json
{
  "state": "~/.local/state/order-up",
  "owner": "operator"
}
```

This file sets the controller owner and state directory. Follow the [NixOS setup](kitchen/ACTIVATION.md) to connect providers and repositories.
For hosted workers, [configure Paseo](docs/buzz-paseo.md) and set `remote_ci_require_checks` to `true`.
Otherwise verification can pass when GitHub reports no checks.

Keep the dashboard private. Read the [security guide](SECURITY.md) before enabling writes or connecting a proxy.

[Operations](ORDER-UP.md) · [Local PR gate](ORDER-UP.md#replace-github-actions-with-a-local-pr-gate) · [Paseo plugin](plugin/OVERVIEW.md) · [Standalone board](crates/order-up-board/README.md)

## License

Dual-licensed under either of [MIT](LICENSE-MIT) or [Apache-2.0](LICENSE-APACHE), at your option.
