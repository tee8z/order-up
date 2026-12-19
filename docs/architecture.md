# Order Up architecture

Each Order Up controller manages its own queue, agent sessions and verification.
Choose where those agents run. Add [Fleet](fleet.md) if you need to see work across controllers.

## Local builder

```mermaid
flowchart TD
    UI["Orders dashboard"] -->|HTTP| Server["order-up-server"]
    Plugin["Paseo plugin"] -->|Local API| Server
    Server -->|Runs and events| DB[("SQLite")]
    Server -->|Controller mode| Chef["Head Chef · controller"]
    Chef <-->|Tickets and decisions| Tracker["Issue tracker"]
    Chef -->|Code and review| Sessions["Paseo sessions"]
    Chef -->|Signed bundle| Checks["Expeditor"]
    Checks --> Gate["Local build queue"]
    Gate -->|Status| Board["Builder board"]
    Chef <-->|Pull requests and statuses| GitHub["GitHub"]
```

The [local demo](../README.md#try-it-locally) reads from SQLite. Enable the controller to assign tickets, run checks and open pull requests.

The [NixOS guide](nixos.md) sets up the accounts and services on a builder.
The controller starts coding and review sessions through Paseo, dispatching stage changes immediately via `tokio::sync::Notify`.
The Expeditor runs the repository's [verification stages](operations.md#define-checks) under a separate account.
After verification and independent review, `auto_open_pr` (default `true`) updates PR evidence (`update_pr_body`) and promotes the PR to ready for review (`mark_pr_ready`).
Set `auto_open_pr = false` to pause at `stage = "ready"` and publish drafts only.

## Hosted agents

In the [Buzz and Paseo setup](buzz-paseo.md), each developer runs a controller alongside their Paseo daemon.
The assistant submits a task over HTTP, waking `Controller::serve_with_lock` through `Notify`.
With direct job events (`sandbox_manager_url`, `sandbox_manager_token_file`, `ingest_url`), the controller ingests scoped telemetry directly on `POST /api/v1/job-events`, bypassing `buzz-job-receiver`.
It starts each sandbox via `POST /v1/jobs/start` from the bridge's bind callback, on the real thread root.
Without `sandbox_manager_url`, the controller falls back to the Buzz ACP bridge and relay bind path.

The coding agent pushes a branch and opens a draft PR.
In remote `ForgeCi` mode, Order Up polls GitHub checks and runs cross-family review in parallel on the exact immutable `head` SHA.
Polling uses a 10s grace period and backs off from 3s to 10s after 60s.
The run advances only when both pass on identical `(run, attempt, head, tree)`.
Keep `remote_ci_require_checks` enabled so missing checks fail verification.
When `github_write_enabled` is `true`, `HttpGitHubConfig` uses `GITHUB_WRITE_TOKEN_FILE`, falling back to `GITHUB_TOKEN_FILE` or `GITHUB_READ_TOKEN_FILE`.
`mark_pr_ready` opens the PR, and `merge = "review"` targets immediately enroll in the Land Queue under any configured `[targets.<id>.merge.auto_bounds]`.

## Visibility across controllers

[Fleet](fleet.md) reads replicas of each developer's SQLite database.
It provides a shared view of active work, checks and model evaluations.
Each controller still assigns its own tasks and manages its own [merge queue](operations.md#merge-through-the-pass).

## Further reading

- [Inter-agent message format](protocol.md) explains bounded handoff packets, schema-enforced verdicts and owner escalations.
- [Account boundaries](operations.md#local-account-boundaries) explain which accounts can code, verify and publish.
- [Paseo plugin](../plugin/OVERVIEW.md) describes how to follow a ticket and respond to questions.
- [Standalone board](../crates/order-up-board/README.md) shows builder activity on a dedicated display.
