# Investigate a stalled run

Start with the ticket identifier. A run waiting for a decision, a run waiting for capacity and an agent repeating work need different responses.

| Symptom | Where to look | Next action |
| --- | --- | --- |
| A run needs a decision | **Orders** and **Calls** | Read the question and the linked run before answering. |
| Work is queued | **Flow** and **Builder** | Check available workers and pending verification jobs. |
| A coder repeats the same command | Run log and Paseo thread | Compare attempts and inspect [loop recovery](recovery.md). |
| A check fails across runs | **Health** and event history | Compare the stage, commit and failure details. |
| Several hosts appear idle | [Fleet](fleet.md) | Check replica freshness before interpreting activity. |

## Explain a coder assignment

For the first implementation attempt, use the [local shadow check](#check-one-assignment-locally).
The controller keeps the underlying `coder_assignment` detail private.
The existing `coder` and `session` identify the assignment. Older records lack
`routing`. Treat them as unknown instead of reconstructing the pool from current settings.

In `routing.version` 1, `candidates` lists each eligible runner's adapter, preferred
model and family in preference order. A pin restricts the pool to one runner.
`selected_index` is zero-based. The reason is `pinned`, `priority` or `prefer_idle`.
Only automatic hosted selection records `busy`, measured in the assignment transaction.
If every eligible hosted runner is busy, the first choice keeps priority.

The record includes the preferences revision, verification manifest hash, task
category, instruction byte count and whether the task follows feedback.
Join outcomes by run, attempt and session. Keep unused alternatives unlabeled.
A hosted model such as `buzz` can stand for a later subscription selection.
Require execution evidence before attributing the outcome to a specific model.

### Interpret the shadow prediction

The controller writes `routing.shadow` before assignment. It never uses the
prediction to select a coder, retry work or authorize a launch.
Set `ORDER_UP_DISABLE_CODER_SHADOW=1` on the controller and restart it to disable
scoring and execution markers. The controller waits at most 50 ms for a marker
write. A queued write may still finish later. Verification proceeds either way.

The CPU-only `first_full_failure_beta_v1` model estimates failure risk among
attempts that reach full verification. It examines the last 512 run records
and keeps up to 30 days of matching target, profile and verification manifest history.
Each sample needs a matching first-attempt assignment and session. The stage receipt
must fall within the first full verification round. Receipts can be replaced,
and timestamps have only second precision. A receipt at either boundary counts
only when a matching `coder_verification` record follows that full round before
the next one. The controller writes this record after actual execution and skips
it on replay. Older receipts strictly inside the first round remain eligible.
A verifier failure can have infrastructure causes. Differences in task mix can also skew scores.

Scores follow candidate order. For each provider and model, the estimate is
`(failures + 1) / (observations + 2)`. A score requires at least ten observations.
Only `ranked` includes a zero-based `recommended_index`. Its 95% Wilson interval
must lie below every other candidate's interval. Treat separation as a heuristic.

| Status | Interpretation |
| --- | --- |
| `insufficient_history` or `overlap` | At least one score is missing or the estimates do not separate. |
| `score_only` | A pinned or sole candidate has enough history for a risk estimate. |
| `no_comparison` | Retry or empty candidate pool. |
| `unresolved_model` | The pool includes a hosted runner or an unknown model. |
| `timeout` or `unavailable` | The history read exceeded 50 ms or failed. |
| `disabled` | The controller has the disable variable set. |

### Check one assignment locally

After a normal implementation assignment, request
`GET /api/v1/runs/{id}/coder-shadow` on the loopback listener. Send
`X-Order-Up-Local: 1` and the configured owner credential in `X-Order-Up-Token`.
Keep the token out of command history and reports. Without a configured token,
or with an observer bearer or tunnel host, the server returns 403. A missing,
ambiguous or unsupported assignment returns 404.

Check `model`, `status` and `selected_score` for the recorded forecast or
abstention. Compare `selected_index` with `expected_index`.
`selection_matches_policy` checks the recorded choice and reason against the
saved pin, eligible order and occupancy at assignment. It cannot independently
verify eligibility before the snapshot. A different `recommended_index` is
valid. Report a policy mismatch for investigation. The check never starts a run.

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

The trace excludes prompts, arguments, paths, free-form notes and raw errors.
The `friction` list renders fixed phrases for authorized interview codes
matching the graded attempt and role. Local evidence UUIDs are separate
from hosted turn digests.
Advisor history search and citation access retain their existing restrictions.

## Track completed work per human interruption

Open **Evals → Verified Autonomy** or read `interruption_weeks` in `GET /api/v1/autonomy?window_days=30`.
Each row divides completed tasks by distinct requests for human input.
For example, 12 completed tasks and three requests yield 4.00 completed tasks per interruption.

- Weeks start Monday UTC. The first and last rows cover only observed seconds in the selected window.
  Tracking starts at migration 34 because resolved decision links were previously discarded.
- A top-level task counts once per target and issue, falling back to its order or run for untracked work.
  Its first successful delivery needs passing verification and approval when reviewed.
  Retries, follow-ups, stages and PR review jobs add no completions.
- Count owner Calls, worker questions, delivered tracker decisions and explicit feedback questions when first surfaced.
  An unanswered request counts immediately. Replies, reminders and passive shares add nothing.
  A generic Call counts once with a unique tracker decision on the same issue when their agent or question matches.
- With no requests, the ratio is null. The counts distinguish uninterrupted work from an idle week.
  Missing history is unavailable. Repository and target filters omit the trend because tracker decisions can lack repository ownership.

Prometheus exports the current week as `order_up_verified_tasks_week_to_date` and `order_up_human_interruptions_week_to_date`.
The gauge `order_up_completed_per_interruption_week_to_date` appears after the first request.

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

### Query history with SQL

The fixed tools return a recent sample in fixed shapes. Use `history_sql` to write your own retrieval over the full scoped history. For example, compare passing and failing attempts, group lessons by file or area, or rank events with FTS5.

```sh
echo '{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"history_sql","arguments":{"target_id":"order-up","sql":"SELECT area, count(*) FROM lessons GROUP BY area ORDER BY 2 DESC"}}}' | order-up advisor-mcp
```

Each call builds a private in-memory snapshot. The snapshot contains only rows the fixed tools can already return for the current target and profile:

| Table | Contents |
| --- | --- |
| `runs` | Run ID, issue identifier, title, stage, attempt, timestamps, PR URL. |
| `events` | Verifier and controller events only, with scrubbed summaries and the verified commit prefix. |
| `lessons` | Scrubbed work lessons with their source, scope, area, rule and file metadata. |
| `verifications` | PR receipts and queue failures, with the same metadata as `history_read`. |
| `events_fts`, `lessons_fts`, `verifications_fts` | FTS5 indexes. Join on `rowid` to the base table. |

Limits per snapshot: 5,000 runs, 50,000 events, 20,000 lessons and 10,000 verification records. `snapshot.truncated` reports when a limit applies. The live database is never attached. Raw agent messages and tool calls are excluded.

The query must be one read-only `SELECT` or `WITH` statement. An authorizer denies `ATTACH`, `PRAGMA`, writes and schema changes. The only pragma it permits is `PRAGMA data_version` with no argument, because FTS5 reads it internally. Table-valued pragma functions such as `pragma_table_info` are denied, and so are `randomblob`, `zeroblob`, `fts3_tokenizer` and `load_extension`. Use the schema returned with each error instead. A call returns up to 200 rows and 64 KiB, and stops after 2 seconds or after it writes 32 MiB to SQLite temp files. Each value is capped at 8 KiB, which fits every snapshot cell. At most two calls run at once. A busy call returns an error after 10 seconds. A rejected or failing query returns `error` with the schema. Cite results with `history_read` before you rely on them.

## Compare runtime traces

A fix compiles and the tests pass. Did the failing code path change, or did the run avoid it?

[spanshot](https://docs.rs/spanshot/0.1.0/spanshot/) records instrumented `tracing` spans and provides the `order-up trace` reports.
The CLI reads version 1 JSONL recordings from earlier Order Up builds and other spanshot consumers, including Ghost Kitchen’s relay.

`order-up-server` and `order-up` both call `spanshot::try_init_from_env("ORDER_UP_TRACE")` at startup.
Use `ORDER_UP_TRACE` for `<PREFIX>` in the CLI help.
With `ORDER_UP_TRACE_FILE` unset they behave exactly as before. A bad trace setting prints a warning and never blocks startup.
`cargo test` binaries in instrumented Order Up crates also initialize `spanshot` automatically when `ORDER_UP_TRACE_FILE` or `SPANSHOT_FILE` is set.
When recording is enabled during tests, panics emit a shape-only `ERROR` mark on the active span without copying assertion payloads.
During `regression-proof`, `order-up-verifier` captures before and after traces automatically, diffs them, and attaches the bounded summary to review, PR evidence and the Paseo run card.

These paths carry spans today. Everything else stays silent.

| Area | Spans |
| --- | --- |
| Land queue | `land.plan`, `land.tick`, `land.repository`, `land.target`, `land.entry`, `land.batch`, `land.speculative`, `land.forge`, `land.dequeue` |
| Land verification | `land.verify`, `land.verify_pass`, `land.policies`, `land.pr_verify`, `verifier.phase` |
| Run lifecycle | `run.step`, `run.coding`, `run.observe`, `run.verify`, `run.verify_phase`, `run.verify_stages`, `run.stage_outcome`, `run.review` |
| Sole-writer writes | `db.insert_run`, `db.run_event`, `db.update_run`, `db.land_state` |

Every span uses `skip_all`, so no argument value reaches the trace.
Fields carry only identifiers, stage names and outcomes, such as `entry_id`, `pr` and `phase`.

The largest futures, such as `land.entry` and `run.verify`, open their span at the call site instead.
`#[instrument]` wraps a body in another async block, and a debug-build poll frame holds that extra state on the stack.
Adding it to those futures overflowed a test thread's stack. Keep using `.instrument(...)` there.

| Variable | Effect |
| --- | --- |
| `ORDER_UP_TRACE_FILE` | Appends one JSON line per finished root span to this file. Unset turns recording off. |
| `ORDER_UP_TRACE_SLOW_MS` | Keeps spans at least this slow in full. The default is 5. |
| `ORDER_UP_TRACE_PLAIN_FIELDS` | Comma-separated field names to record as plain text. Add `message` to keep event messages. |

Each closed span folds into its parent:

- A span stays in full when it is slow, has an `ERROR` or `WARN` event, or keeps a child.
- A parent keeps at most 32 such children, or 64 when the extra children contain errors.
- Other sibling spans with the same name fold into one counted group, such as `db_query ×14`. The group counts any folded errors.
- Field values become their shape, such as `str(12)` or `u64`, unless the field is on the plain-text list.
- Events record their source location, so the trace points to the code without copying values.
- The layer ignores `ERROR` and `WARN` events outside any span.

The layer creates the trace file with owner-only permissions. Do not commit trace files, because plain-text fields can contain private data.

1. Reproduce the problem with `ORDER_UP_TRACE_FILE=before.jsonl`.
2. Apply the fix and run the same steps with `ORDER_UP_TRACE_FILE=after.jsonl`.
3. Compare the recordings and attach the output as verification evidence.

```sh
order-up trace show before.jsonl --errors
order-up trace diff before.jsonl after.jsonl
```

The diff reports the first point where matching root trees differ.
It then lists error changes, added or removed call paths, call counts and per-call duration changes.
A path that one run folded and the other kept is counted as hidden, not as added.
Lower `ORDER_UP_TRACE_SLOW_MS` to expand those paths.
Record both runs with the same settings, because a different threshold can move the first divergence.
Add `--json` to either command for machine-readable output.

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

Periodic and manual audits sample up to 64 successful runs updated in seven days.
The watcher skips histories over 96 transitions and runs with recorded owner questions or pauses.
It ranks delays seen on at least two runs. Parallel waits count once. Overlaps between causes stay unassigned.
Repeated preparation and coding after a recorded review revision are candidates for investigation. Timings cannot establish avoidable savings.

The comparison pairs newer and older runs by target, profile, stage, attempt count and measured phases per attempt.
It compares per-run means and peak concurrent coding in the sample. Two or more pairs must agree before reporting an association.
Check the referenced tickets and authorized grade traces for interview evidence before proposing a change.
The summary omits unchanged findings. Findings cannot trigger remediation, issues or owner alerts.

- **Shadow** records proposed actions. It can still file issues and escalate blockers to the owner.
- **Remediate** also allows bounded actions such as retrying a run or releasing a coder slot, subject to checks and cooldowns.

If one run stalls repeatedly, inspect its history before changing a builder-wide setting.
If a pattern spans runs, review the [lessons and proposed checks](self-correction.md).

## Optional exit interviews

Exit interviews are off by default. A background sweep considers one run
per minute from the past hour. Eligible stages are `done`, `merged`, `closed`
and `failed` with a finished implementation session. A stable hash of the
run ID selects 26 of 256 buckets. Failures, retries and runs with recorded
tool errors qualify in 128 buckets. A durable claim limits each run to one
dispatch across retries, restarts and concurrent replicas.

### Local prerequisites

The controller skips local interviews unless an operator sets
`ORDER_UP_EXIT_LAUNCHER` to a trusted billing launcher. This is an external
prerequisite. Order Up ships the client and a synthetic test fixture.
A stock Claude CLI cannot serve as the launcher. Its budget option can
overshoot on the first request.

Use a local Paseo daemon with Claude session persistence. Keep the daemon
store, launcher, its parent directories and configuration outside worker
control. Use a canonical absolute executable path without symlinks or
group or world write permission. The launcher must use the inspected
worker’s Claude account, configuration directory and working directory.
The controller verifies the local Paseo 0.21 agent record, native session
handle, canonical attempt directory, run, role and session labels. Hosted
endpoints, Buzz and other providers are ineligible for this path.

### Billing launcher protocol v1

The controller starts the executable directly with no arguments, an empty
environment, working directory `/`, private stdin and stdout pipes and
discarded stderr. Exchange UTF-8 lines terminated by LF. Keep all data in
memory except the minimum durable reservation ledger. Never log payloads,
native handles or credentials.

1. Read one compact JSON line of at most 8,192 bytes. Expect `action`
   equal to `reserve`, `version` 1, `provider` claude, `fork_only` true,
   empty `tools`, `max_turns` 1, `max_output_tokens` 1024,
   `max_cost_microusd` 500000 and `expires_at` in Unix seconds within
   60 seconds. Bind the exact `scope` fields `target_id`, `repository`,
   `forge_authority`, `trace_id`, `attempt`, `role` (implement),
   `session_uuid`, `agent_id`, `native_session`, `cwd` and `evidence_id`.
2. Before any model call, atomically reserve up to USD 0.50 for that
   scope and reject replay across restarts. The launcher must exclusively
   mediate provider access through a billing gateway. Require a known model,
   a conservative preflight bound for all input, cache, output, overhead
   and retries, and an enforceable cumulative ceiling. Refuse unknown prices,
   unbounded token counts, excess charges or unavailable budget. Respond
   `denied` on refusal. Otherwise write `reserved <uuid> <original line>`
   using a fresh canonical lowercase v4 UUID and the byte-exact request.
   Flush stdout. The controller trusts this external billing boundary.
3. Wait for one JSON line on the same pipe. The controller rechecks
   the registry mapping, live worker status, native session handle,
   authorization, terminal assignment and expiry before sending `action`
   equal to `fork`, the matching `reservation_id` and `argv`. Validate the
   exact fork arguments in `order-up-adapters/src/command/interview.rs`.
   Consume the reservation once before starting the pinned Claude binary
   directly in the verified directory. Require print, bare and safe modes,
   UUID resume with session fork, no persistence, no tools, strict MCP,
   disabled slash commands, one turn and JSON output. Enforce
   `CLAUDE_CODE_MAX_OUTPUT_TOKENS=1024`. Bare mode skips OAuth and keychain
   discovery. Supply only gateway credentials from protected launcher
   configuration. Disable managed hooks and plugins independently because
   safe mode can retain them. Never allow direct provider fallback.
4. Return a single Claude JSON result of at most 65,536 bytes and exit.
   Include actual input, cache and output usage. A missing or null
   `total_cost_usd` means unknown spend. Zero means a confirmed free call.
   Report actual charges even on failure. Keep the original session intact.
   Abort on EOF before dispatch, revocation, expiry or parent termination.
   Release unused funds without reopening the reservation. Keep descendants
   in the launcher process group. The controller kills the group on task
   cancellation or a 30-second timeout. The gateway must also enforce
   expiry independently if the controller or launcher crashes.

Leave the setting unset whenever any prerequisite is unavailable. Removing
it stops new interviews while withdrawal reconciliation continues.

### Authorize and withdraw evidence

Apply migration 0033 through the normal database upgrade. Downgrade is
allowed only while the table is empty. Removing receipts after use would
allow a second dispatch. Set
`ORDER_UP_EXIT_AUTHORITY` on the controller and trace readers to an absolute
path to the same trusted, read-only local JSON file. Keep it outside the
runs database backup and worker workspaces. The file must be at most
256 KiB. Replace the expired example timestamp with a Unix expiry up to
24 hours ahead.

```json
{
  "target_id": "demo",
  "repository": "acme/app",
  "forge_authority": "github.com",
  "valid_until_unix": 1700000000,
  "withdrawn_runs": ["example-run-id"]
}
```

Only the trusted withdrawal authority should replace this file. Publish all
withdrawn run IDs atomically before acknowledging withdrawal and retain them
across renewals. A withdrawal covers every item from the run within its
creation-time target, repository and forge. A conflicting PR URL prevents
dispatch, publication and recall. It cannot prevent withdrawal. Every trace
read consults the authority even on a stale SQLite snapshot. Missing, invalid,
expired or out-of-scope authority suppresses recall. The controller checks
the current registry and immutable run provenance, rechecks authority
before inference and publication and clears withdrawn notes on its next
sweep. Keep the authority unavailable during restore until the latest
withdrawal state is verified. Never restore an old authority alongside a
snapshot.

### Interpret results

A smooth run may return `{"friction":[]}`. Each of up to four items
contains a distinct category and an impact code. Any extra field,
including a summary or suggested fix, invalidates the answer. Only
codes are persisted. The authorized trace reader renders fixed summary
and fix phrases shared with hosted interviews. It matches the grade's
target, run, attempt and implementation role in one database snapshot.
Withdrawal suppresses every attempt of the run.

Inspect `exit_interviews` for status, USD and separate input and output
tokens. Input includes cache reads and writes. Unknown usage stays null.
Withdrawal keeps the first completion’s numeric usage even if the reply
arrives after revocation. Duplicate reports cannot change it.
A crash can leave a pending claim, preventing duplicate spending. Skips,
invalid responses, timeouts and outages have no effect on the PR, run
result or coding spend.

Treat friction as a hypothesis. Each opaque evidence ID points to a worker
session on the run trace. Before proposing changes, corroborate recurring
claims with independent runs and their authorized trace evidence. Recheck
all source permissions at use time and discard or recompute derived summaries
when a source is withdrawn. Do not cache interview text in recall indexes.
