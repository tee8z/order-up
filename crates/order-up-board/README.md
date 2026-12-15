# order-up-board

`order-up-board` is a read-only web page and JSON/SSE feed that shows `builder` as one box. The box shows the gates running now, styled as Architectural Michelin Pass induction burners and thermal-chit cards. Below the box, the page lists waiting gates in admission order, active coding sessions, and recently completed gates.

```text
+ builder ---------------------------------------------------+
| WHOLE BUILDER                  (an exclusive gate holds it all) |
|   example/demo  tests  demo-rf3  running 52 min  21 of 27 GiB |
|   format done > clippy done > tests running                     |
+----------------------------------------------------------------+
Waiting, in admission order
  1. example/demo   shared slot  1 GiB  waiting 53 min
     Waits for: An older gate request is waiting for capacity
```

With no exclusive gate, the box shows the shared slots (at most 3 gates sharing 18 GiB and 18 CPU jobs). `order-up-server` mounts this same board at `/builder/` inside the unified web UI.

## Data flow

```mermaid
flowchart LR
    Pool["pool/claim-*.json & wait-*.json"]
    History["history/YYYY-MM-DD.jsonl"]
    Policy["/etc/order-up/gate-policy.toml"]
    Systemd["systemctl --user & cgroup v2"]
    PaseoState["~/.paseo agent metadata"]
    Board["order-up-board (Read-Only Axum + Maud)"]
    Browser["Browser (htmx 4.0 + SSE /events)"]
    Plugin["Paseo Plugin (Builder Lanes + Sidebar)"]
    Server["order-up-server (/builder/ mount)"]

    Pool --> Board
    History --> Board
    Policy --> Board
    Systemd --> Board
    PaseoState --> Board
    Board -->|"HTML + SSE"| Browser
    Board -->|"JSON + SSE"| Plugin
    Board -.->|"Shared library"| Server
```

## What it reads

| Source | Contents |
| --- | --- |
| `~/.local/state/lab-build/pool/claim-*.json` | Running gates written by `order-up-gate` (`crates/order-up-gate/src/slots.rs`) |
| `~/.local/state/lab-build/pool/wait-*.json` | Waiting gate requests in admission order |
| `~/.local/state/lab-build/history/YYYY-MM-DD.jsonl` | Gate events written by `crates/order-up-gate/src/history.rs`: wait reasons, phases, timeouts, recent results |
| `/etc/order-up/gate-policy.toml` | Default class priority used to order records without an explicit priority |
| `systemctl --user show` | Whether each owner unit is active, plus its bound command unit |
| `memory.current` in the user app slice | Live memory usage of each running gate and `paseo.service` |

The board takes no lock and never writes or deletes any file. It never exposes process environments; it reads only `HOME` and `ORDER_UP_GATE_POLICY` for defaults. It does not decide admission: queue order follows `order-up-gate`'s scheduler, and each wait reason comes directly from the waiter's record.

A record whose owner unit has stopped neither runs nor waits. `order-up-gate` clears stale records at the next admission. Until then, the board lists them under "Stopped, not yet cleared" and excludes them from active counts.

The phase trail joins admissions with the same caller unit, working directory, and Paseo agent when each queues within 15 minutes of the previous finish. Every agent shell shares `paseo.service` as its systemd caller, so the caller unit alone does not identify a task.

## Routes

| Route | Response |
| --- | --- |
| `GET /` | Full HTML page with real-time SSE updates (`/events`) and htmx 4.0 fallback |
| `GET /board` | Board HTML fragment only |
| `GET /events` | Server-Sent Events stream pushing live HTML board changes (capped at 32 concurrent clients) |
| `GET /api/board.json` | JSON snapshot of slots, waiting gates, coding sessions, and counts (`running_count`, `waiting_count`) |
| `GET /api/health.json` | JSON builder health report (`?hours=24\|48\|168`) with wait causes, agent streaks, and model/project stats |
| `GET /api/events` | Server-Sent Events stream pushing live JSON `board` payloads for plugins and API clients |
| `GET /assets/board.css` | Embedded stylesheet (Architectural Michelin Pass palette, SVG induction burners, thermal-chit cards) |
| `GET /assets/htmx-4.0.0.min.js` | Embedded pinned htmx 4.0.0 asset (same-origin CSP, no inline scripts) |
| `GET /assets/live-sse.js` | Embedded strict-CSP `EventSource` live-refresh script |

Every URL in the page is relative. Serve the page behind a URL ending in `/`.

Responses set strict security headers (`default-src 'none'`, same-origin scripts/styles/connections, `frame-src paseo:` for native Paseo app deep links, `form-action 'none'`, `frame-ancestors 'none'`).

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
