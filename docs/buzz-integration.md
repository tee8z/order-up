# Buzz and The Pass

Buzz is an optional remote execution transport for coding and review sandboxes.
In hosted deployments, Order Up can launch Buzz sandboxes directly through `POST /v1/jobs/start` and receive scoped telemetry on `POST /api/v1/job-events`.
See [Direct sandbox-manager job start and HTTP job events](buzz-paseo.md#direct-sandbox-manager-job-start-and-http-job-events) for setup and legacy fallback behavior.

[The Pass](order-up.md) also runs without Buzz or a forge API.
The controller verifies independent review, any enabled `[targets.<id>.merge.auto_bounds]`, and required approvals on the exact source head.
Neither a Buzz relay message nor a job-event payload can approve or merge a change.
Use the local operator surfaces, the configured merge policy, or an enrolled controller-launched agent.
