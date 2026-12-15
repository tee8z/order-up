# Standalone builder board

The board shows running checks, queued work and the Kitchen Brigade. It reads local state and never starts jobs.
The main server already includes [Builder](../../README.md#try-it-locally). Run this separate board for a dedicated read-only display.

## Run

```sh
cargo run -p order-up-board -- --listen 127.0.0.1:8740
```

| Option | Default |
| --- | --- |
| `--listen ADDRESS:PORT` | `127.0.0.1:8740` (loopback addresses only) |
| `--allow-host NAME` | None; repeat for each allowed tunnel hostname (unknown `Host` returns HTTP `421` to block DNS rebinding) |
| `--paseo-url URL` | None; when set, cards with a Paseo agent link directly to `URL/h/<server-id>/agent/<agent-id>` and `paseo://` |
| `--paseo-cgroup DIR` | `/sys/fs/cgroup/system.slice/paseo.service` |
| `--home DIR` | `$HOME` |
| `--policy FILE` | `$ORDER_UP_GATE_POLICY`, else `/etc/order-up/gate-policy.toml` |
| `--cgroup-root DIR` | `/sys/fs/cgroup/user.slice/user-UID.slice/user@UID.service/app.slice` |

Run `order-up-board` as the operator user in that user's systemd manager so `systemctl --user` responds. The service needs `XDG_RUNTIME_DIR` and `systemctl` on `PATH`. Without systemd access, the board cannot read live cgroup memory and marks records as stopped.

On NixOS, enable `services.order-up.enable = true` and `services.order-up.board.enable = true`. Configure `services.order-up.board.allowedHosts` for the tunnel hostname and front `127.0.0.1:<port>` with a tunnel-only reverse proxy.


Open `/` for the dashboard or `/api/board.json` for the snapshot. See [the security guide](../../SECURITY.md) before configuring a proxy.
