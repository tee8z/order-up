# order up

Turn a tracker ticket or a Paseo task into a reviewed pull request. Follow the work in a local dashboard and step in when a decision needs you.

[Try it locally](#try-it-locally) · [Set up NixOS](factory/ACTIVATION.md) · [Use hosted Paseo](docs/buzz-paseo.md) · [Contribute](CONTRIBUTING.md)

![Orders dashboard in a fresh read-only session](docs/orders.png)

## Try it locally

From the repository root, use the [pinned Rust toolchain](rust-toolchain.toml). This read-only demo needs no credentials and starts no agents.
Use a fresh database. Private development builds used a different schema baseline.

```sh
cargo build --release --locked -p order-up-server --bins
state="$(mktemp -d)"
./target/release/order-up migrate up --database "$state/runs.sqlite3" --create
./target/release/order-up-server --listen 127.0.0.1:8741 \
  --db "$state/runs.sqlite3" --projects ./factory/projects.toml
```

Open [Orders](http://127.0.0.1:8741/) to see the empty queue. [Builder](http://127.0.0.1:8741/builder/) shows worker activity.
Check [readiness](http://127.0.0.1:8741/ready) for `"ready":true` and `"mode":"read-only"`. Press Ctrl+C to stop.

## How a ticket moves

| Role | Responsibility |
| --- | --- |
| Head Chef | The controller assigns tickets and asks for decisions in **Calls**. |
| Line Cook | An isolated coding agent prepares the change. |
| Expeditor | The verifier runs checks against the candidate commit. |
| Sous Chef | A different model family reviews the change. |
| The Pass | The merge queue lands approved pull requests after required checks pass. |

**Kitchen Brigade** shows the worker pool. Open **Flow** to see where a ticket is waiting.
Production releases require fresh human approval.

## Configuring it

For a local controller, save this minimal JSON as `~/.config/order-up/config.json`. Replace the owner with your tracker identity.

```json
{
  "state": "~/.local/state/order-up",
  "owner": "operator"
}
```

This file sets the controller owner and state directory. Follow the [NixOS setup](factory/ACTIVATION.md) to connect providers and repositories.
For hosted workers, [configure Paseo](docs/buzz-paseo.md) and set `remote_ci_require_checks` to `true`.
Otherwise verification can pass when GitHub reports no checks.

Keep the dashboard private. Read the [security guide](SECURITY.md) before enabling writes or connecting a proxy.

[Operations](ORDER-UP.md) · [Paseo plugin](plugin/OVERVIEW.md) · [Standalone board](crates/order-up-board/README.md)

## License

Dual-licensed under either of [MIT](LICENSE-MIT) or [Apache-2.0](LICENSE-APACHE), at your option.
