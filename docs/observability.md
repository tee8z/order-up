# Investigate a stalled run

Start with the ticket identifier. A run waiting for a decision, a run waiting for capacity and an agent repeating work need different responses.

| Symptom | Where to look | Next action |
| --- | --- | --- |
| A run needs a decision | **Orders** and **Calls** | Read the question and the linked run before answering. |
| Work is queued | **Flow** and **Builder** | Check available workers and pending verification jobs. |
| A coder repeats the same command | Run log and Paseo thread | Compare attempts and inspect [loop recovery](recovery.md). |
| A check fails across runs | **Health** and event history | Compare the stage, commit and failure details. |
| Several hosts appear idle | [Fleet](fleet.md) | Check replica freshness before interpreting activity. |

## Inspect a sampled grade

Open `GET /api/v1/quality-scores?repos=owner/repo&status=scored` as the owner.
Follow a passing or failing grade’s `trace_url` to
`GET /api/v1/runs/{id}/trace?target=TARGET&repos=FORGE/OWNER/REPO&score_id=SCORE`.
The server checks the current target, repository and forge against the grade and
the run’s recorded provenance or PR identity. Missing grades, conflicts and
out-of-scope requests return 404. Local remotes use an unambiguous bare
`owner/repo` slug and require matching creation-time provenance with an empty
forge authority. Their PR URLs are ignored. A saved link grants no access by itself.

The stable `trace_id` is the run ID. Compare the grade’s attempt and role with
the latest 128 retained events through that attempt, in attempt and sequence
order. `retries` counts earlier attempts. Events carry opaque evidence IDs,
source-derived roles, normalized tool names, status and coarse error classes.
A reused verifier pass carries status `replayed` for the `quick`, `verification`
and `regression-proof` phases.
The latest 32 session records show measured duration in seconds by attempt and
role. Individual tool durations are unavailable. Each list reports truncation
separately. Empty lists can mean evidence expired or was never recorded.

For remote implementation grades, `turn_refs` lists up to 128 distinct turns in
UUID order. The reader verifies the coding session, launch project, repository,
target, attempt, role, assignment version, provider and model before matching usage. Initial and final measurements
share one canonical v4 UUID. Older databases and unmatched assignments return
an empty list. Check `turn_refs_truncated` for additional matches.

Match Ghost Kitchen’s authorized replay using the lowercase SHA-256 hex digest
of `buzz-turn-v1:<trace_id>:<attempt>:implement:<turn_ref>` with a decimal
attempt. A reference grants no transcript access and cannot establish whether
replay data still exists.

The trace excludes prompts, arguments, paths, summaries and raw errors.
The reserved `friction` list is empty until exit interviews are connected.
Advisor history search and citation access retain their existing restrictions.

## Check reported cost per merged PR

Orders shows 30 days of reported session spend per merged PR when both spend and merge evidence are available.
Fleet uses the same calculation for the selected repositories and window.
Use `GET /api/v1/autonomy?window_days=30` to inspect the underlying counts.

- `total_cost_usd` includes every role and attempt on non-cancelled terminal runs updated in the window, including failed work.
- `merged_prs` counts distinct GitHub PR URLs for the matching repository on merged runs, delivery events or merged land queue entries.
  A completed run alone does not establish a merge. Multiple runs can share a PR.
- `reported_cost_per_merged_pr_usd` divides reported spend by that count. Missing positive spend or zero known merges yields `null`.
- Compare `runs_with_reported_cost` with `terminal_runs` before comparing costs. One positive charge counts a run even if some sessions lack prices.

This measures reported session costs. Missing prices can understate spend and missing PR identities can inflate the ratio.
Each group deduplicates independently, so the same PR can appear under multiple model pairings.

## Check hosted worker pickup

Open the run in **Order Up** and compare the current attempt with its Paseo thread.
The coding stage starts when Paseo accepts the session. Check for worker activity or a subscription refusal in the thread.
If a retry reports a missing result, inspect the previous attempt for the original blocker.

For a provisioning wait, compare **Builder** with pending pods and namespace quotas.
Suspended sandboxes without pods and retained terminal pods do not count as active workers.
The controller still counts draining pods and enforces Kubernetes quotas.

Automatic assignment prefers another eligible Paseo Buzz worker when the first choice already has a coding assignment.
An explicit coder pin takes precedence. Different workers can share a subscription, so the worker manager still enforces account limits.

## Read the example dashboard

In the [sample Orders dashboard](../README.md#what-order-up-does), DEMO-228 needs an owner to choose a retention period.
DEMO-225 has resumed coding after a checkpoint. Open the run log to see what survived the retry.
DEMO-223 is still verifying, so check the stage result before treating the export change as ready.

## Trace an attempt

A compiler check failed again. Did this attempt run it against the new commit, or did the controller replay an earlier result?

Use [Search recent runs](#search-recent-runs) with a trusted owner client.
The owner bridge can read all configured targets. Keep its access private.

1. Call `history_search` with the target and a distinctive phrase from the error.
2. Pass the same target, run ID, attempt and sequence number to `history_read`. Inspect nearby events and related lessons.
3. Use `history_query` to compare stage failures, fresh passes and replays. Check the commit prefix when present.
4. Verify the current candidate independently before treating the problem as resolved.

History searches recent evidence and the latest [dream index](self-correction.md#dream-history-index).
A target profile change can hide older events. An empty result does not establish that a failure never occurred.

## Search recent runs

With the controller enabled, register `order-up advisor-mcp` as a stdio server for a trusted owner client. You can also send one request from the shell. Replace `order-up` in the arguments with the target key from your projects file.

```sh
echo '{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"history_search","arguments":{"target_id":"order-up","query":"PR 16"}}}' | order-up advisor-mcp
```

Use `history_read` with the same `target_id` and the citation from a hit.

| Citation | What it shows |
| --- | --- |
| `lesson_id` | Scrubbed lesson, linked run, attempt when recorded and current consolidation status. |
| `receipt_id` | PR, revision and verified stages. A carried receipt is marked `reused`. |
| `queue_id` | A failed check or verification, even if the PR later merged or closed. Log tails and retry commands stay private. |
| `run_id`, `attempt`, `seq` | Nearby agent-run events and related lesson IDs. |

For a queue failure, `outcome` describes the failed attempt. `queue_state` and `ts` show the entry’s current state and last update. After a PR merges or closes, `revision` is null if the failure card omitted the failed commit.

`history_query` lists up to 25 recent PR records separately from agent attempts. A run or attempt filter limits the response to agent history. A passing receipt does not prove that the PR merged. Always verify the current change independently.

The owner bridge can read any configured target. Receipts require the current target, repository and profile digest. Queue failures record only target and repository. The recent sample includes up to 256 receipts, 128 queue failures and 1,024 scrubbed events from the last 512 events per run across 64 runs. Standalone failures without a stored failure card are unavailable. Raw agent messages and tool calls are excluded.

Search also checks up to 32 ranked citations from the dream index against the live database.
It combines matching records with the recent sample, removes duplicates and returns up to ten hits.
Pass only the citation fields for one row type to `history_read`.
Use a lesson’s run ID and optional attempt with `history_query` to inspect recent outcomes.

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
