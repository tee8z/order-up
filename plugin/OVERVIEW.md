# order up Paseo plugin

The order up plugin (`id: lific-inbox`, name `order up`) brings attention queues, live builder and Land Queue monitoring, and factory/test health diagnostics into Paseo. You can create tasks, answer blockers, inspect test health, and monitor builder gates without leaving Paseo.

order up agents appear as ordinary Paseo sessions and open directly from run cards. Coding agents run in isolated sessions (`factory-coder`) or your configured Paseo setup. On single-host Linux builders, a credential-free account (`factory-check`) runs each repository's configured checks.

This plugin requires Paseo `>=0.17.3 <0.22.0` and a local `order-up-server` endpoint. Lific and standalone `order-up-board` are optional in remote or unified mode.

## Plugin architecture

```mermaid
flowchart LR
    UI["Paseo App (Desktop / Web / Mobile)"]
    Server["Plugin Server Handlers (plugin/index.server.ts)"]
    OrderUp["order-up-server (127.0.0.1:8741 HTTP + RPC)"]
    Board["order-up-board (127.0.0.1:8740 JSON + SSE)"]
    Lific["Lific Tracker (via order-up-server)"]

    UI <-->|"Paseo RPC & Subscriptions"| Server
    Server <-->|"ORDER_UP_SERVER_API (loopback only)"| OrderUp
    Server <-->|"ORDER_UP_BOARD_API (SSE + poll fallback)"| Board
    OrderUp <--> Lific
```

The plugin server enforces strict loopback-only URL validation, redirect refusal, timeouts, and bounded response sizes (`256 KiB` for board payloads). Set `ORDER_UP_SERVER_API` (default `http://127.0.0.1:8741`), `ORDER_UP_BOARD_API` (default `http://127.0.0.1:8740/api/board.json`), and optional `ORDER_UP_API_TOKEN` in the Paseo daemon environment (`services.order-up.paseo` sets the defaults automatically).

For multi-host Paseo setups (for example, a cloud `work` host alongside a single-box `lab` host), configure `ORDER_UP_HOST_ALIAS` and optional `ORDER_UP_URL` / `ORDER_UP_BOARD_URL`. Each connected host registers one live sidebar header row (`order up · work`, `order up · lab · 2 at the pass · 3 coding`). The row renders at the top of both mobile and desktop sidebars with independent pass counts and SSE builder streams. When no public URL is set on a host, external web links hide cleanly instead of linking to another host.

## Paseo surfaces

All plugin views share the Architectural Michelin Pass theme with dark/light palette tokens, thermal-chit cards, and Andon status lamps.

| Surface | What it shows |
| --- | --- |
| Sidebar header: **order up** | One live row per connected host at the top of the sidebar showing pass attention and SSE coding/gating/queued counts; opens **Now** |
| Sidebar view: **order up work** | Slim live builder pulse bar (when active), active runs, attention lamps, and direct tap-to-open agent links |
| Agent side panel: **order up** | Current workstream, station progress, live gate monitor for that agent, and **File under…** |
| Workspace row badge | Current order up stage on each workspace row, highlighted when awaiting a human decision |
| Main screen: **order up** | Five native tabs (**Now**, **Builder**, **Evals**, **Health**, **Providers**, plus **Fleet** when enabled) and header controls for **+ New task** and **Web ↗** |
| Dedicated screens | **order up · Roadmap** (`workstreams`) and **order up · Inbox** (`inbox`) |

## Main screen tabs

### Now (Andon attention queue)

**Now** shows only items that genuinely need your call right now:

- stopped runs with retry or fresh-run actions;
- verified commits ready for draft PR publication with verification confidence badges (`Clean first pass`, `Passed after N refires`, or fail streaks);
- open tracker decisions assigned to the configured owner;
- active agents requiring attention or reporting errors, plus live Witness alerts for thrashing (≥3 consecutive gate failures) or hung (`exit 124`) sessions;
- daily triage reports carrying firing alerts.

### Builder (live Builder Lanes, Land Queue & Managed Runs)

**Builder** streams live gate state over Server-Sent Events from `order-up-board` (falling back to polling if SSE disconnects) and reads Land Queue entries (`/api/v1/land-queue`) and fast SQLite-backed runs (`/api/v1/runs`) from `order-up-server`. It displays:

- **Whole builder** (exclusive gate) or the **3 shared slots** (`18 GiB` / `18 jobs` combined);
- queued gate requests in admission order with wait reasons;
- live coding sessions correlated with active gates and tap-to-open agent chats;
- **Land Queue** entries (active and recently dequeued PRs, stack dependencies, structured failure cards with collapsible log tails, and speculative parallel lanes when enabled);
- **Managed Runs** (active controller-managed runs and recent history with coder/reviewer models, advisor/recon/lesson badges, and quick controls);
- recent gate finishes and stale records awaiting cleanup.

### Evals (Model Scorecards, self-explaining Eval Catalog & Run History)

**Evals** surfaces what each evaluation suite tests and compares live and benchmarked model performance side by side (`/api/v1/models/performance`, `/api/v1/evals/catalog`, `/api/v1/evals/runs`, `/api/v1/evals/run`):

- **Model Scorecard**: live coding pass rates, independent review verdicts, builder gate pass rates, Cross-Provider Advisor rescue rates, latest Reviewer Eval results, and pinned-SHA Coding Benchmark scores across routing topologies (`solo` vs `coder+advisor`);
- **Eval Catalog**: browsable breakdown of the 12 embedded Reviewer Eval synthetic diff cases (4 clean / false-hold checks + 8 defect detection checks) and discovered pinned-SHA coding benchmark suites, tasks, and routing topologies;
- **Persisted Run History & On-Demand Launcher**: expandable trial-level run history (persisting both CLI and API runs) plus a launcher for running Reviewer Evals or Coding Benchmarks on demand.

### Health (bottlenecks, test health, self-correction & automation)

**Health** aggregates `24h`, `48h`, or `7d` of `lab-gate` history correlated with Paseo agent metadata (`/api/health.json`) alongside 14-day test health verdicts (`/api/v1/tests`), structured work lessons (`/api/v1/lessons`), and fast schedule/watcher state (`/api/v1/schedule`). It surfaces:

- **Flow efficiency** (`run / (run + queue wait)`), pass rate, refire rate, and whole-builder share;
- **Wait-cause attribution** (whole-builder drains, capacity pool full, same-repo locks) and a **2-hour builder swimlane** exposing drain cliffs;
- **Agent-level stuck/thrashing witness** (repeat gate fail streaks, `exit 124` timeouts, errored or long-running turns) with live `Active | All` scope toggle and 1-tap `Chat ↗`;
- **Models & providers** pass/rework comparison and **per-project** p50/p90 latency plus unmeasured whole-builder offenders;
- **Test Health (14d)** showing broken, flaky, and healthy counts plus broken/flaky test rows filtered by the selected repository;
- **Self-Correction & Learning**: repeat-violation rates, top repeated rules, deterministic-check promotion candidates, Cross-Provider Advisor rescues & checkpoint counts, `skill-consolidate` status/trigger, and recent lessons;
- **Automation & Schedule**: instant-loading weekday triage schedule editor and Builder Watcher status/mode/escalations/actions.

### Providers (routing assignments, collapsible catalogs & inline scorecards)

**Providers** (`/api/v1/providers`) manages active routing assignments (**Coding**, **Independent Review**, **Cross-Provider Advisor**, **Codebase Recon**) and enrolled order up providers. It includes collapsible Coding/Review model catalogs, inline performance/eval pills, host Paseo diagnostics, and cleaned active session rows.

> The value-stream **Flow** map, **Evals** (`/evals`), **Health** (`/health`), and **Providers** (`/providers`) also mirror on the `order-up-server` web dashboard (reachable via **Web ↗**).

### Task controls

Use **+ New task** in the header to create backlog tasks or inspect open tasks without leaving the main screen; planning conversations live directly in Paseo chat.

## Workstreams & daily reports

The **order up · Roadmap** screen renders the Lific dependency graph on phone or desktop and refreshes every 30 seconds. Arrows connect each prerequisite to the issue it unblocks. Tap any card to view evidence, dependents, and checklists, or tap **Discuss this step** to open a persistent read-only discussion session.

Configure optional workstream overrides in `~/.config/order-up/order-up.json` (falling back to `~/.config/paseo-lific-factory/order-up.json`):

| Key | Purpose |
| --- | --- |
| `plan` | Lific plan identifier supplied by the board API. Keep it stable to preserve discussion links. |
| `include` | Extra issue identifiers to display |
| `groups` | Named initiatives (`id`, `title`, `issues`) |
| `roadmap_title` | Display heading for ungrouped plan steps |
| `incident_projects` | Override monitored project list for incident discovery |
| `pull_requests` | Optional `{ repository, number }` links |
| `campaign` | Optional mutation campaign progress (`title`, `plan`, `plan_file`, `result_dirs`) |

**System status** lists the seven most recent dated triage reports, comparing alerts and readiness checks against the previous report. Open **Bring to order up** on any service card to create a backlog incident or link an open incident with dated evidence.

If Lific cannot confirm an intake write, the builder saves a recovery receipt in `~/.local/state/order-up/intake/<reading-hash>.json`. Inspect the receipt and verify in Lific whether the write succeeded before retrying.

## Defaults and safety boundaries

By default, order up permits two coding sessions, six starts per UTC day, three open PRs, and two retries per run. A passed run creates a draft pull request for its exact verified commit only when requested. Production tag pushes always require fresh owner approval; plugin replies never grant release approval.
