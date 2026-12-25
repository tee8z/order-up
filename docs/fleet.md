# Monitor multiple Order Up controllers with Fleet

Use Fleet to answer questions across developers' [Order Up deployments](architecture.md).
Which pull requests are waiting to merge? Is the same test failing on several hosts? How do review models compare?

Fleet is an optional, read-only service. Each controller still owns its queue, starts agents and decides when to merge.

## How data reaches Paseo

```mermaid
flowchart TD
    A[("Developer A · runs.sqlite3")] -->|Litestream| Store["LTX files by developer"]
    B[("Developer B · runs.sqlite3")] -->|Litestream| Store
    Store -->|Snapshots and changes| Cache[("Fleet SQLite replicas")]
    Cache -->|Live activity| Fleet["order-up-fleet"]
    Cache -->|Selected fields| Warehouse["Parquet and DuckDB"]
    Warehouse -->|Historical analytics| Fleet
    Fleet -->|Authorized results| Server["Local order-up-server proxy"]
    Server -->|Loopback| Plugin["Fleet view in Paseo"]
    Fleet -->|Read-only tools| MCP["MCP client"]
```

Fleet applies Litestream changes to a local copy of each developer's database.
The live view streams updates through server-sent events. Historical reports refresh separately, so a new run can appear before the charts update.

| Question | Where to look |
| --- | --- |
| What shipped last month? | Open [Delivery](#review-delivery-history) and select the dates. Review merged pull requests and deployments separately. |
| Is work moving? | Check active runs, queued pull requests and recent merges in the Fleet view. |
| Is a test unreliable? | Check test health for failures and flaky results across hosts. |
| Which model should I investigate? | Compare evaluation scores over the same time window and repository filter. |
| Which models fix failed checks? | Compare [retries and recovery times](fleet-recovery.md) in Fleet analytics. |
| Is the data current? | Check each replica's health and lag before interpreting an empty queue. |

## Trace a feature across kitchens

In Builder or Health, open **Fleet timeline** when the Fleet proxy is configured.
The local timeline above it works without Fleet. Choose a repository and group by
agent, feature, worker or developer to compare work on the same time axis.
Pause live updates to inspect an earlier window. Focus a bar and press Enter
for its original timestamps, including time outside the selected range.

Elapsed time spans the first through last visible activity. Task time adds
concurrent work and excludes time already covered by child intervals. Two
simultaneous ten-minute tasks therefore show ten minutes elapsed and twenty
task-minutes. Queue time appears separately. Missing observations leave
coverage uncertain. A stale open interval ends visually at its last observation.

The read-only endpoints are `/api/v1/timeline` and `/api/v1/fleet/timeline`.
Supply `from_ms` and `to_ms` in Unix milliseconds, up to 31 days apart, and
optionally `repo`. Pass each returned `next_offset` as `offset` without changing
the filters until it is null. A page holds up to 100 intervals. The browser
marks totals as partial after 20 pages. Narrow the time range or filter by
repository to see more detail. Local gate history uses up to eight UTC day files.

Fleet retains the latest 50,000 eligible intervals per developer and repository
in its projection. A named run must match the configured repository binding.
Fleet scopes grouping identifiers to their source and omits local run links.
Only viewers with full source access see that source's status and replication lag.
Each request checks current grants before combining results. A missing replica,
unsupported schema or limited history can leave gaps. Check the source labels
for **missing**, **unavailable** or **partial** before treating an empty range
as idle time.

## Connect a Fleet service

This example assumes Litestream already replicates each host's `runs.sqlite3` and both services run on the same machine.
For distributed deployments, use a private, authenticated connection from each server to Fleet.

### Prepare the replicas and access policy

Fleet reads indexed LZ4 page blocks from Litestream 0.5.17. It checks the page index and file checksum before applying a replica, even when the writer disables database checksums. A rejected file leaves the last published snapshot in place. Use a fresh Litestream restore to check the source independently.

1. Give each developer a unique directory under the replication root, such as `replicas/alice/ltx/` and `replicas/bob/ltx/`.
2. Grant Fleet read access to the replicas and a separate writable work directory for caches and analytics.
3. From the authenticated controller's `GET /api/v1/kitchen` response, record the canonical `kitchen_id`. Confirm the owner and target map against the controller's approved project configuration.
4. Create a private `auth.toml` file. Replace the sample kitchen ID and tokens. The prefix is one directory name relative to the configured local root or S3 prefix. Give each writer access to its own prefix only.
5. Add one source per developer and one token per viewing host. A viewer needs both the developer and repository grants.

```toml
[[sources]]
prefix = "alice"
kitchen_id = "d84ad0e6-386d-4a48-8f03-b29e4f3f6c12"
dev_id = "alice"
target_repositories = { demo = "example/demo" }

[[tokens]]
subject = "demo-host"
token = "<replace-with-a-private-token>"
allowed_developers = ["alice"]
allowed_repos = ["example/demo"]

[[tokens]]
subject = "prometheus"
token = "<replace-with-a-different-private-token>"
metrics = true
```

### Upgrade a repository-only policy

Upgrade source controllers through migration 0018 and confirm each replica includes the new kitchen identity. Before starting the new Fleet binary, add `[[sources]]` and `allowed_developers` to the existing private policy. Move metrics scrapers to dedicated credentials. Keep the service private during the switch because older binaries ignore the new restrictions.

Remove leading and trailing whitespace from policy subjects, developer IDs and repository names. For HS256 JWTs, enumerate both grants for each exact subject. Existing signed claims can narrow these lists. A JWT alone cannot grant access to an unlisted subject.

```toml
[jwt]
hs256_secret = "<replace-with-a-private-signing-key>"
issuer = "example-issuer"
audience = "order-up-fleet"

[jwt.subject_repos]
"demo-viewer" = ["example/demo"]

[jwt.subject_developers]
"demo-viewer" = ["alice"]
```

Fleet rejects missing source configuration and duplicate prefixes, kitchens or developer IDs at startup. Unknown prefixes and replicas with missing or mismatched kitchen IDs contribute no results. Old Parquet partitions stay invisible until Fleet verifies and projects the source again. Check restricted and full viewers separately before enabling access.

### Start Fleet

Start the [Fleet service](../crates/order-up-fleet/src/main.rs) from the directory containing `replicas/` and `auth.toml`.

```sh
order-up-fleet --listen 127.0.0.1:8742 \
  --local-store ./replicas --work-dir ./fleet-work --auth-config ./auth.toml
```

For an S3-compatible store, replace `--local-store` with `--s3-endpoint`, `--s3-bucket` and `--s3-prefix`.
Use credentials with access to list and read the replication objects.

### Connect the Paseo host

1. On `order-up-server`, set `ORDER_UP_FLEET_URL=http://127.0.0.1:8742`.
2. Set `ORDER_UP_FLEET_TOKEN_FILE` to a private file containing only the matching token. Restart the server.
3. Open **Fleet** in the [Paseo plugin](../plugin/OVERVIEW.md). Confirm a known run from an allowed repository appears after replication.

### Read the Today dashboard

**Today** shows work across the developers and repositories your host can access. It uses the local date and time zone shown in the heading.

| Group | What it includes |
| --- | --- |
| Needs you | Runs waiting for a decision, including older requests |
| Active | Queued and running work, including overnight runs |
| Other activity today | Other runs created or updated since local midnight, including open pull requests, completions, failures and cancellations |

Each run appears once under its latest status. Two developers can have different runs with the same ID.
Search by developer, repository, issue, title or stage. Search covers every row, including those behind **Show all**.
The analytics window below the dashboard is independent of the day filter.

**Partial data** means some activity may be missing or out of date. If Fleet is offline, check the connection and your access before treating a quiet dashboard as a quiet day.

### Review delivery history

Open **Fleet → Delivery** for the past 30 calendar days, including today. Choose 7 or 90 days, or enter both dates for a custom range of up to 366 days. The dates include both endpoints in your local time zone. For a previous quarter, use the first and last dates of that quarter.

Filter by repository, project (the configured target ID) or team. Team membership comes from the current [developer directory](../crates/order-up-fleet/src/config.rs). Select a count to see its evidence, newest first. Use the page controls to reach older records.

| Count | Evidence |
| --- | --- |
| Merged | One per GitHub pull request with a recorded merge in PR history, a run transition or the land queue. Queue entries use the time the queue recorded the merge. |
| Completed | One per kitchen and run ID with a dated `done` transition. |
| Deployed | One per repository, target, environment and full revision with a recorded rollout start and finish. Check the environment before reporting a production release. |
| Needs attention now | Current failures, requests for a decision and active runs at least 24 hours old. This list is independent of the dates. |

One task can appear under several counts. A merged PR alone provides no deployment evidence. When kitchens report the same outcome, Fleet uses the earliest matching record across the selected sources. A team filter limits those sources, so team counts can overlap.

Fleet can only report evidence retained in the authorized kitchen replicas. The history can extend beyond the live activity window. A missing timestamp, an unlinked merge or a rollout without a finish time leaves a gap. **Partial data** also appears when a source is missing, delayed, or has restricted health information.

The read-only `GET /api/v1/fleet/delivery` endpoint accepts RFC 3339 `from` (inclusive) and `until` (exclusive) timestamps. Optional filters are `repo`, `project`, `team` and `kind` (`all`, `merged`, `completed`, `deployed` or `attention`). The default `all` includes historical events only. Counts cover the filtered scope before paging. The selected list uses zero-based `offset` and `limit` from 1 to 100, defaulting to 50.

## Check for gaps in replica history

When Fleet loses access to the store, it marks previously loaded replicas as `error` and keeps their last verified history visible to authorized viewers. A missing or empty prefix, a gap in the transaction sequence or a corrupt LTX file affects only that kitchen. Other kitchens can keep syncing. A kitchen that has never loaded appears as missing in the timeline. If Fleet cannot verify a replacement database's kitchen identity, it drops that source from the view.

Check the prefix and restore any missing or damaged files. Fleet retries on the next sync and publishes the batch only when it can reach the highest transaction it has seen for that kitchen. Fleet remembers that number until the process restarts.

On each poll, Fleet checks the files that produced the current database, including the snapshot. It uses S3 ETags or local file metadata when available and reads the contents when the store supplies no version. If a file changed or disappeared, or the last sync failed, Fleet needs a complete replay starting at a snapshot to verify the kitchen identity. If the replay reaches the same transaction and reproduces the published database, the error clears and the original sync time still determines lag.

## Access and privacy

The local server authenticates to Fleet on behalf of its clients. Scope its token to developers and repositories every user of that server may see. Omitting either list or leaving it empty grants no data access.
Fleet uses the configured developer ID for attribution, even when replica aliases collide. It ignores owner, link and target mappings in replicated settings. Unknown targets and conflicting repository links are excluded.

Snapshots, streams, analytics and read-only Model Context Protocol (MCP) tools share these restrictions. A viewer with partial repository access can see authorized rows. Replica status, lag, transaction IDs and repository-independent review evaluations require access to every configured repository for that developer. The `metrics = true` grant exposes fleet-wide counters and lag through `/metrics`. Keep it separate from viewer tokens.

Replace the policy file atomically to revoke a viewer. Fleet reloads grants on each request and each stream sample. A changed grant, expired credential or unreadable policy closes the stream. Restart Fleet after changing source bindings. Until then Fleet denies requests against the changed policy.

Fleet [selects fields](../crates/order-up-fleet/src/replica.rs) for reporting and excludes task instructions, review replies and raw logs.
The underlying replication files and SQLite caches can still contain sensitive data.
Restrict access to the store, work directory and token files. Keep them outside version control.

### First verification evidence

Fleet computes private verification counts on demand. Existing policies grant
no learning access. Only the separate delivery policy below allows an aggregate
to leave Fleet. No learning result controls routing. The in-process reader checks the current token's developer
and repository permissions and requires exactly one matching entry in
`learning_grants`. Each entry binds `subject`, `organization` (repository owner),
`developer`, `kitchen_id`, `repository`, `expires_at_unix` and an explicit
`withdrawn_runs` list. It checks the policy again before returning counts.
Keep withdrawals in the operator policy so a restored replica cannot undo them.

Only a healthy, verified replica contributes. Each read replaces the counts for
one kitchen, target, profile, verification manifest, task category, adapter and
model over the last 30 days. One first-attempt session contributes at most once.
Fleet requires a matching assignment, the first full round, its execution marker
and a matching stage receipt. The marker and receipt must share an execution ID.
The receipt must match the verified tree and manifest. Failures must also match
the failed stage. Older records without execution IDs supply no samples.
Replays, cancellations, withdrawals and unresolved
hosted models are excluded. SQLite compares assignment fields internally.
Predictions never supply labels or determine inclusion. Raw round detail and
training counts stay out of dashboards, streams, MCP and Parquet.

### Refresh private organization counts

To opt into periodic refresh, set `cohorts` on each participating learning grant.
Each item must specify the exact `target`, `profile_hash`, `stage_hash`,
`task_kind`, `adapter` and `model`. Omit the list or empty it to stop refresh.
Use one uniquely identified static policy subject with access to each participating
developer and repository. Fleet cannot infer JWT claims during a background poll.
Duplicate subjects and conflicting grants disable the affected contributions.

The existing Fleet poll refreshes changed sources and rechecks grants, replica
health and the 30-day window even when no events arrive. Late receipts,
corrections and withdrawals replace the affected counts. Use the same subject,
repository and cohort across kitchens. The internal organization total excludes
the receiving kitchen, including when that kitchen has substantial history.
A newly enrolled kitchen with a healthy replica can use the same calculation.
Unavailable evidence differs from a confirmed count of zero.

Keep `learning-cursors-v1.json` in the private Fleet work directory across restarts.
It stores hashed kitchen keys, transaction positions and chain fingerprints.
Leave `learning-cursors-v1.lock` in place. Fleet holds this lock while it caches
cursors or completes a write. A replacement engine skips learning until it can
acquire the lock and reread the cursor file on a subsequent poll.

Fleet rebuilds counts in memory from authorized replicas. An older transaction
or a changed chain at the same position cannot contribute. After replacing
storage objects, a newer verified transaction may be required. Restore a damaged
cursor file from a trusted backup before resuming learning.

### Deliver private estimates

Delivery is off by default. First configure the learning grants above.
For each participating kitchen and repository, add a `delivery` object to
its learning grant. Both contributors and recipients must opt in.

- Add a dedicated static credential to `delivery_tokens` and set
  `delivery.subject` to its unique subject. Grant only the recipient developer
  and repository, without metrics. Keep the trainer credential inside Fleet.
  Delivery credentials cannot read dashboards. Viewer credentials and JWTs
  cannot claim a delivery channel.
- Assign a unique random UUIDv4 to `delivery.channel`. Configure the same
  channel and exact cohort set at the recipient. Never recycle a channel
  across kitchens, repositories or organizations. Use only non-sensitive
  labels for targets, adapters, task classes and exact model versions.
- Use a private connection with authenticated TLS or a trusted local tunnel.
  Do not expose this endpoint through a dashboard, public proxy or MCP.

Fleet excludes the receiving kitchen, even if it has substantial history.
The recipient must have a healthy verified replica. It needs no local samples.
For each other kitchen, each exact cohort and each of the last 29 **complete**
UTC days, require at least ten observations, three failures and three passes.
These days fit entirely inside the rolling 30-day verification window.

The first supported group fixes its membership and outcomes. Fleet omits
a changed group. It also omits a new group if even one run previously
contributed to another day or cohort in the same kitchen.
This prevents a corrected timestamp from revealing a single outcome by
subtraction across releases.
Corrections still update private counts. A later complete day can contribute
independently. Small or missing groups return no estimate. This rule protects
individual outcomes against simple subtraction. In a two-kitchen organization
a recipient can infer the other kitchen's supported aggregate.

Keep the private cursor file across restarts. Delivery stores group and version
fingerprints and one kitchen-scoped fingerprint per released run. These
sensitive markers remain after expiry or withdrawal so a corrected replica
cannot reuse those observations. They contain no raw run IDs or individual
outcomes. Allow space for the growing history. Never reset or roll back
the file to resume publication. Disable delivery by removing the delivery
objects before downgrading. Older readers may reject the extended file.
Keep publication disabled if the original release history is unavailable.

#### Receive a replacement

Use `GET /api/v1/fleet/learning` with the recipient bearer token. The credential
selects the entire scope. Send no kitchen identifiers or client filters.
Schema 1 reports a channel version, validity times in Unix seconds, a half-open
training window and one result per configured cohort. Supported results carry
observations and failures. Estimate first-full failure risk as
`(failures + 1) / (observations + 2)`. Calibration remains `unvalidated`.
Treat `suppressed` as unavailable.

After accepting a snapshot, send its version in `X-Fleet-After`. Fleet checks
the live policy and replica state again on each poll. A change returns a
complete replacement. An unchanged request ends with 204 after 20 seconds.
Repeat on timeout and reconnect. Versions refresh each minute on the existing
Fleet poll and expire within two minutes, earlier at grant expiry or UTC midnight.

Use [Receiver](../crates/order-up-core/src/fleet_learning.rs) to validate the
channel, exact cohort set, schema, support, expiry and increasing version
before replacing the local estimate. Persist the accepted version per channel.
Gaps are safe because snapshots are complete. On 401 or 403 invalidate the
estimate immediately. On 409 keep the prior version floor and investigate
rollback. Retry transient failures with backoff and fall back to local data
at expiry.

#### Subscribe a kitchen in shadow mode

The controller subscribes only when `ORDER_UP_FLEET_LEARNING_FILE` points
to a private JSON file at startup. Leave this variable unset for local scoring.
The controller reads the file once. Subsequent Fleet updates need no restart.
The existing `ORDER_UP_DISABLE_CODER_SHADOW` switch disables both predictors.

Use an absolute path to a regular file with mode `0600` or `0400`.
Keep it outside checkouts and away from agent processes.
The following example uses placeholders. Match the kitchen identity from
its database and the channel, repository and complete cohort set from Fleet.
Use a dedicated delivery credential for each subscription.

```json
{
  "kitchen_id": "2e26a046-685a-4da3-baa4-f47c4ff7cad8",
  "origin": "https://fleet.example",
  "subscriptions": [{
    "repository": "example/project",
    "channel": "82d39065-236d-487d-8caf-64b53fa531ef",
    "token": "REPLACE_WITH_DELIVERY_TOKEN",
    "cohorts": [{
      "target": "demo",
      "profile_hash": "REPLACE_WITH_PROFILE_HASH",
      "stage_hash": "REPLACE_WITH_STAGE_HASH",
      "task_kind": "implement",
      "adapter": "codex",
      "model": "REPLACE_WITH_EXACT_MODEL"
    }]
  }]
}
```

Use an HTTPS origin without a path, credentials, query or fragment.
Only trusted tunnels on `127.0.0.1` or `[::1]` may use HTTP.
The client ignores proxy settings and rejects redirects.
Configure up to eight distinct repositories and 128 cohorts per repository.
Configuration and individual responses each have a 256 KiB limit.

Each channel persists its accepted version and issue time under the controller
state directory in `fleet-learning-<channel>.json`. Keep these files across
restarts and rollbacks. The controller waits for a newer complete snapshot
before using Fleet again. Failed persistence stops that subscription.
Authorization loss, rollback and incompatible updates clear cached estimates.
During an outage the last valid estimate remains available until expiry.
Once either clock observes expiry, moving the wall clock back cannot restore
that estimate. A newer authorized version is required.
After a restart the subscriber retries a busy channel lock while a previous
save finishes. It reads the durable version before polling again.
Unset the file variable and restart the controller to disable the subscriber.
Keep the version files when disabling it.

The assignment records optional `routing.learning` scores in candidate order
after selecting the coder. Missing or suppressed peers contribute no score.
The original `routing.shadow` diagnostic and its minimum support stay unchanged.
With no local history the combined estimate equals the peer estimate.
Otherwise the advisory calculation uses separate smoothed probabilities.
Local support uses recent provider and model history for the target, profile
and verification stage. Fleet support also requires the exact task kind and adapter.

Peer support starts at the smaller of 20 and the peer observation count.
Divide that support by `1 + snapshot_age_seconds / 60` and by
`1 + 4 * abs(local_probability - fleet_probability)`.
The peer weight is the discounted support divided by its sum with local observations.
These weights are experimental. Scores never change eligibility, pins, quotas,
selection, review or verification. Only confirmed outcomes supply training evidence.

#### Compare shadow forecasts privately

`FleetAppState::shadow_evaluation_for` evaluates one healthy kitchen and one
explicitly granted cohort on demand. It checks live permissions before and
after reading the verified replica. Keep these small aggregates inside Fleet.
There is no HTTP route, warehouse export or recurring evaluation job.

The denominator is the confirmed first full verification outcomes in the
last 30 days, including decisions without forecasts. Unverified work has
no label. Evaluate only the selected coder using the probabilities saved
at assignment. Never reconstruct an earlier prediction from current history.
Fleet's evidence window must end at the start of the assignment's UTC day.
The private diagnostic records the scoring second (`scored_at`). Subtract
the snapshot age from that time to check the receiver's minute alignment.
The assignment writer can record a different second. Both times must fit
the same two-minute validity limit and precede or match verification.
Older records without scoring time and invalid windows count as abstentions
for Fleet and the blend. They still contribute to the verified total.

- For each predictor, divide `scored` by `verified` to measure coverage.
  Report `abstained` separately. This includes missing, unsupported and
  invalid forecasts. The local diagnostic abstains below ten observations.
  Ranked and overlapping pools require support for every candidate.
  With insufficient history, the selected coder can still have a valid
  score if another candidate lacks support.
  A local term inside the blend cannot substitute for that diagnostic.
- Compare accuracy only on decisions with all three predictions. For each
  paired forecast the Brier score averages the squared difference between
  its probability and the outcome (failure 1, pass 0). Lower is better.
  Compare the mean predicted probability with the paired failure rate.
  No pairs means no accuracy estimate. No authorized replica means no report.
- Review the overall result and the chronological breakdown by UTC
  verification day. Boundary days can be partial. Replace old reports
  after corrections or withdrawals. Do not sum overlapping reads.

For a live exchange, hold the receiving kitchen's local history fixed and
compare the peer and combined probabilities on subsequent eligible decisions.
Confirm that the change follows a newly supported peer batch. A newer
version alone can reflect a routine refresh. Measure time to UTC close,
publication, adoption and the next decision separately. Repeat in reverse.
Three sequential round trips need three qualifying days per source, in
addition to a supported baseline for numeric comparisons. Keep an unrelated
organization isolated throughout. These checks require separate authorization.

## Check the connection

Run `curl -fsS http://127.0.0.1:8742/ready` on the Fleet host. Expect `ok` when the service is listening.
Check the data path separately.

| Symptom | Next step |
| --- | --- |
| Fleet is unavailable in Paseo | Check the local server's Fleet URL and confirm it can reach the service. |
| A request returns HTTP 401 | Check that the token file matches the Fleet policy and the server can read it. |
| A known run is missing | Check both viewer grants, the trusted target map, kitchen ID and replication prefix. |

## Recover a controller on startup

Add `--restore-from s3://example/replicas/alice` to the existing `order-up-server --read-write --controller --config …` command.
Use one replica URL per controller. Provide the Litestream CLI on `PATH` and supply credentials through the environment. For the S3 URL above, allow bucket location lookup, prefix listing and object reads.
Use a version that supports `ltx -level all -json`, such as Litestream 0.5.18.
Keep credentials out of the command line.

The controller takes its lock first. An existing database skips the download but must match its saved kitchen identity. See [restore and replication](kubernetes-litestream.md) for the identity file, recovery checks and sidecar startup order.
For a missing database, [Litestream restore](https://litestream.io/reference/restore/) runs with `-if-replica-exists` in a private directory beside the intended database.
If Litestream exits successfully without writing a database, Order Up lists transaction files across all compaction levels.
Only a successful empty listing with no saved kitchen identity allows normal initialization. Any remaining transaction files may indicate a damaged replica and stop startup.
Check the URL carefully because an unused prefix also looks empty.

Order Up checks SQLite integrity and the runs table before installing the restored file.
Restore errors, a 30-minute timeout, or leftover SQLite sidecars stop startup.
Preserve the volume and investigate before trying again. Starting without recovery can fork the controller's history.

### Practice a restore

1. Save a list of recent run IDs from the controller before the drill. Allow for replication lag.
2. Use the same replica URL and credentials on a machine with private scratch space.
3. Restore to an unused path and check the recovered data.

```sh
scratch=$(mktemp -d)
litestream restore -o "$scratch/runs.sqlite3" s3://example/replicas/alice
sqlite3 -readonly "$scratch/runs.sqlite3" 'PRAGMA integrity_check;'
sqlite3 -readonly "$scratch/runs.sqlite3" 'SELECT id FROM runs ORDER BY created DESC LIMIT 20;'
```

Expect `ok` and compare the IDs with the saved list. Investigate gaps before any cutover.
Protect the scratch copy as controller data and dispose of it after the drill.
