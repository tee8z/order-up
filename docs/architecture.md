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
The controller starts coding and review sessions through Paseo.
The Expeditor runs the repository's [verification stages](operations.md#define-checks) under a separate account.
After verification and independent review, the controller can publish the draft pull request.

## Hosted agents

In the [Buzz and Paseo setup](buzz-paseo.md), each developer gets a controller alongside their Paseo daemon.
The assistant submits a task over HTTP. The controller uses the Paseo CLI to start a session with a Buzz provider.
The Buzz ACP bridge carries messages between the Paseo daemon and the Buzz relay. The relay delivers them to the sandbox.

The coding agent opens a draft pull request before verification.
Order Up checks the exact commit on GitHub, then asks a different model family to review the change.
Keep `remote_ci_require_checks` enabled so missing checks fail verification.

## Visibility across controllers

[Fleet](fleet.md) reads replicas of each developer's SQLite database.
It provides a shared view of active work, checks and model evaluations.
Each controller still assigns its own tasks and manages its own [merge queue](operations.md#merge-through-the-pass).

## Further reading

- [Inter-agent message format](protocol.md) explains bounded handoff packets, schema-enforced verdicts and owner escalations.
- [Account boundaries](operations.md#local-account-boundaries) explain which accounts can code, verify and publish.
- [Paseo plugin](../plugin/OVERVIEW.md) describes how to follow a ticket and respond to questions.
- [Standalone board](../crates/order-up-board/README.md) shows builder activity on a dedicated display.
