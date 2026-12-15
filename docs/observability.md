# Investigate a stalled run

Start with the ticket identifier. A run waiting for a decision, a run waiting for capacity and an agent repeating work need different responses.

| Symptom | Where to look | Next action |
| --- | --- | --- |
| A run needs a decision | **Orders** and **Calls** | Read the question and the linked run before answering. |
| Work is queued | **Flow** and **Builder** | Check available workers and pending verification jobs. |
| A coder repeats the same command | Run log and Paseo thread | Compare attempts and inspect [loop recovery](recovery.md). |
| A check fails across runs | **Health** and event history | Compare the stage, commit and failure details. |
| Several hosts appear idle | [Fleet](fleet.md) | Check replica freshness before interpreting activity. |

## Read the example dashboard

In the [sample Orders dashboard](../README.md#what-order-up-does), DEMO-228 needs an owner to choose a retention period.
DEMO-225 has resumed coding after a checkpoint. Open the run log to see what survived the retry.
DEMO-223 is still verifying, so check the stage result before treating the export change as ready.

## Trace an attempt

A compiler check failed again. Did this attempt run it against the new commit, or did the controller replay an earlier result?

Use the [history search example](../README.md#search-recent-runs) with a trusted owner client.
The owner bridge can read all configured targets. Keep its access private.

1. Call `history_search` with the target and a distinctive phrase from the error.
2. Pass the same target, run ID, attempt and sequence number to `history_read`. Inspect nearby events and related lessons.
3. Use `history_query` to compare stage failures, fresh passes and replays. Check the commit prefix when present.
4. Verify the current candidate independently before treating the problem as resolved.

History searches a bounded sample of scrubbed controller and verifier summaries.
A target profile change can hide older events. An empty result does not establish that a failure never occurred.

## Monitor the builder

[Builder Watcher](../crates/order-up-controller/src/builder_watcher.rs) is disabled by default.
For a new installation, merge this fragment into the [controller configuration](../README.md#configuring-it).
Review the provider settings and permissions first. Analysis sessions can incur model costs.

```json
{
  "builder_watcher": {
    "enabled": true,
    "mode": "shadow"
  }
}
```

If the controller already has saved watcher settings, those take precedence over the configuration file.
Confirm the active mode under **Health**.

By default, the watcher checks for anomalies every five minutes without a model call.
An anomaly can trigger a read-only analysis session. A separate throughput audit runs every four hours by default.
Open **Health** and inspect **Builder watcher** for the latest summary, errors and escalations.

- **Shadow** records proposed actions. It can still file issues and escalate blockers to the owner.
- **Remediate** also allows bounded actions such as retrying a run or releasing a coder slot, subject to checks and cooldowns.

If one run stalls repeatedly, inspect its history before changing a builder-wide setting.
If a pattern spans runs, review the [lessons and proposed checks](self-correction.md).
