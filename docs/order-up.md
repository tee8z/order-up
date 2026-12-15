# Product decision · order up

**Accepted November 26, 2026. Finalized as lowercase order up (`order-up` / `order-up-*`) December 10, 2026.** The whole project is named **order up** (`order-up` / `order-up-*` on crates.io).

The first decision called the pipeline "the factory". On December 9–10, the owner standardized on **order up** across crates, CLI, web UI, docs, and NixOS modules. Prose and UI use lowercase `order up`; identifiers use hyphenated `order-up`. Older identifiers such as `.orderup.toml`, `.factory.toml`, and `services.orderup.*` remain accepted as backwards-compatible aliases during transition.

A kitchen pass moves orders cleanly from ticket to plating, check, and service. We want that same clarity for a product team. An engineer can come to order up to explore an idea before opening a ticket. When the team agrees on the approach, the system carries work through verified checks and review quietly.

## A shared workspace

In order up, people and agents use Paseo conversations and the unified web UI to shape work together. A thread follows work from the first sketch through its production result. Any teammate joining later can see why the team chose an approach.

```mermaid
flowchart LR
    Draft["On the drawing board (Ideas & Prototypes)"]
    Signals["Signals (Production Observations & Alerts)"]
    Underway["Underway (Flow, Builder, Verifying, Review)"]
    Calls["Needs your call (Decisions & Approvals)"]
    Shipped["Shipped (Merged & Verified Live)"]

    Draft --> Underway
    Signals -->|"Bring to order up"| Draft
    Signals -->|"Confirmed incident"| Underway
    Underway <-->|"Blockers & PR publish"| Calls
    Underway --> Shipped
    Shipped -.->|"Compare outcome"| Signals
```

| View | What belongs here |
| --- | --- |
| On the drawing board | Ideas, competing approaches, and prototypes the team can try |
| Underway | Work in implementation, verification, review, or rollout, with its current evidence |
| Shipped | Changes that reached production, with the deployed revision and outcome |
| Signals | Observations from production, including failures and usage patterns |
| Needs your call | A question for a specific person, with the tradeoff, evidence, and context to decide |

**Needs your call** can appear at any stage. The whole team can see the work in flight. An interruption reaches only the person whose judgment or authorization moves the work forward. Keep questions, checks, and release controls in plain language.

## Bring to order up

**Bring to order up** turns a production signal into shared work. Carry the original observation, affected users, relevant revision, and discussion into the repair or experiment. When it ships, return to the original signal to verify whether the change helped.

For example, a spike in payment timeouts can trigger an agreed recovery check within existing authorization. Record the result. If a provider may still complete a payment, ask the payments owner whether retrying could charge twice. That decision travels with the fix through verification and rollout.

A signal can also start creative work. If customers repeatedly abandon one onboarding step, a designer can bring that observation to the drawing board. Teammates can try two alternatives and compare abandonment at the same step after launch.

## Delivery sequence and current state

The backend port to Rust is complete:

- **Core & storage:** `order-up-core` (routes, kinds, stations, read models) and `order-up-db` (`sole-writer` SQLite WAL + `sqlx::migrate!` migrations).
- **Orchestration & isolation:** `order-up-controller`, `order-up-adapters`, `order-up-verifier`, `order-up-gate`, and `order-up-autodeploy`.
- **Surfaces:** `order-up-server` (unified Maud + htmx 4.0 + SSE web UI, loopback JSON API, embedded controller), `order-up-board`, `order-up-webkit`, and the Paseo plugin (`plugin/`).
- **Packaging:** NixOS flake modules (`nixosModules.default` and turnkey `nixosModules.allInOne`) with VM integration suites.

Verified PRs targeting test or staging sites may merge automatically under branch protection once checks and review pass. Production releases always require fresh human approval and alert the human driver.

## Workstreams on a phone

Open the dependency graph to find the next decision. An arrow runs from a prerequisite to the work it unblocks. A milestone contains its checklist. Two activities sharing a builder can compete for capacity without depending on each other's completion.

Tap a step to read its status, evidence, and dependencies. Open its discussion to ask a question with that step already in context. Return to the same discussion from the graph. Both the Paseo plugin and the responsive web UI serve this workflow.

GitHub Actions visualizes dependency edges and links directly to jobs. Buildkite makes human approval visible as a first-class step. Linear attaches discussion directly to each issue across surfaces. These patterns inform the graph, **Needs your call**, and step discussions. References: [GitHub Actions](https://docs.github.com/en/actions/how-tos/monitor-workflows/use-the-visualization-graph), [Buildkite](https://buildkite.com/docs/pipelines/configure/step-types/block-step), [Linear](https://linear.app/docs/slack).

## Work that needs attention

The home view groups steps by outcome. Active workstreams include implementation, verification, human decisions, and investigations. A finished or cancelled stream moves to Closed. A planned stream remains in All until work starts. Opening a stream shows its dependency graph, evidence, and discussions.

order up intake supplies a stable tracker issue ID. The first accepted run for an independent issue registers its stream on the next refresh. Retries and pull requests belong to that same issue. Named initiatives can group several issues under one heading.

System status (and **Signals**) show dated observations from weekday triage. A daily report records normal operation, firing alerts, and coverage gaps with its observation date. When an engineer confirms an incident, label the tracker issue `incident` in a monitored project and link the source report. The incident appears in Active, including investigations that require no code change. Record follow-up observations on the same issue, close it after verifying recovery, and keep its discussion accessible in Closed.
