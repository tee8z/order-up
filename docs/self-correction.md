# Self-correction and dreams

Suppose an export fails halfway through and a retry duplicates the first page.
An agent fixes the bug. How can the next agent avoid making the same mistake in another exporter?

Order Up records lessons from completed work and failed attempts. A lesson can lead to clearer instructions or an automated check.
Both paths change the repository through review. The underlying model weights stay the same.

```mermaid
flowchart TD
    A["Verification failures and review findings"] --> B["Work lessons by target"]
    B -->|Consolidate| C["Draft clearer agent instructions"]
    B -->|Repeated eligible findings| D["Propose a regression check"]
    D -->|Operator queues upkeep| E["Implement a test or lint"]
    C --> F["Verification and independent review"]
    E --> F
    F --> G["Draft pull request"]
    G -->|Merge| H["Future runs use the updated repository"]
```

## Group lessons by area

To share lessons across directories, add named areas to a target in `projects.toml`.

```toml
[targets.example.areas]
billing = ["src/payments/**", "tests/invoice_*.rs"]
storage = ["src/storage/**", "migrations/**"]
```

Use target-style names and repository-relative globs. If patterns overlap, the first area name in alphabetical order wins.
Order Up saves that name with each matching review finding or inline comment.
A coder sees recent lessons for names and paths in the task or reconnaissance notes, along with repository-wide guidance.
Unmatched subdirectories do not contribute repository-wide guidance.

Without configured areas, Order Up uses the first two path components, such as `crates/example`.
Existing rows keep their original assignments. Older rows without an area still support path matching in coder prompts.

To preview one stored area, use `GET /api/v1/lessons/consolidation-brief?target=example&area=billing`.
Pass `"area": "billing"` with `"target_id": "example"` to the `consolidate_skills` action to select the same lessons.
This filter applies before counting and limiting lessons. Omit it for all areas, including older rows without assignments.
Scheduled consolidation continues to cover the whole target.

## Dreams and skill consolidation

“Dreams” is a nickname for consolidating lessons. The controller calls this task `skill-consolidate`.

Scheduled dreams are enabled by default for every enrolled target on controllers that allow direct queuing.
Every 24 hours (`interval_secs = 86400`), the controller checks each enabled target for at least 3 unconsolidated lessons (`min_unconsolidated_lessons = 3`, capped at `limit = 100`).
It skips targets with an active `skill-consolidate` run and defers during an execution hold or builder reservation.
When a target qualifies, the controller queues a draft PR run for review.

Health groups runs by target, consolidation task, area and the set of included lesson IDs.
Changing their order does not create a new batch. Open drafts and active runs reserve the target.
An owner decision or deterministic handoff failure blocks automatic replay of that batch.
A latest failure of `publication_unavailable` pauses all scheduled batches for that target, even when lessons change.
After restoring publication access, use **Retry** on the stopped run or **Consolidate** for the current lesson set.
**Retry** keeps the run’s own draft. A different active run or confirmed open draft prevents competing retries.
A legacy stopped run with an unconfirmed PR pauses scheduling. Check the linked PR before choosing **Consolidate**.
Cancellation releases the reservation and retains the prior PR link. A recorded closure also releases the draft reservation.
A malformed execution hold pauses scheduling. A hold or lesson change during intake skips the check without counting a failure.
Other failed or interrupted batches can retry after one day, then two days, with three runs total.
Health shows the earliest retry time in UTC. Execution still requires a due sweep.
Suppressed checks refresh the history index and preserve all prior runs.

Configure or opt out per target in `projects.toml`:

```toml
[targets.example.dreams]
enabled = true                 # set false to opt out for this target
interval_secs = 86400          # minimum 300 when enabled
min_unconsolidated_lessons = 3 # minimum 1
limit = 100                    # 1..=500
```

To disable automatic scheduled dreams across all targets while keeping on-demand runs available, set `"dreams_scheduler_enabled": false` in the controller `config.json`.

You can also run consolidation on demand from **Health**:

1. Open **Health** and preview the skill consolidation brief. Look for repeated violations and conflicting guidance.
2. On a controller with writes enabled, select **Consolidate** for the affected target.
3. Review the draft changes to `AGENTS.md` or `.agents/skills/`. Check that the guidance belongs in this repository.
4. After merge, confirm that the included lessons appear as consolidated.

For the export bug, the proposed skill might tell agents to check the saved cursor before retrying a page.
The [consolidation prompt](../kitchen/prompts/skill-consolidate-v1.txt) keeps personal preferences separate and treats lesson text as untrusted input.
It asks the agent to propose changes to verification policy separately.

## Nightly regression-fix runs

The nightly sweep can queue a `regression-fix` run for each new failing Rust test on a target's default branch.
It is off by default. Opt in per target in `projects.toml`:

```toml
[targets.example.nightly]
auto_regression_fix = true            # default false
auto_regression_fix_max_per_sweep = 2 # 1..=10
```

The controller reads exact test names from the failing stage's log tail.
It queues at most one run per `(target, test, main SHA)` and skips a test that already has an open `regression-fix` run.
It skips and logs flaky tests using the same stored history as Land Queue retries (up to 2,000 observations over 14 days and open flake proposals).
The interactive `order-up-tests` report can also include local gate events that have not been stored.
A flaky result for any nextest binary suppresses automatic repairs for that test path.
Names that are not exact Rust test paths are not queued.

For push delivery from GitHub checks and private Alertmanager alerts, see [Event-driven repairs](repair-events.md). These mappings are independent of the nightly setting.

## Dream history index

Scheduled dreams and on-demand consolidation rebuild a local SQLite full-text index for the target.
The refresh runs even below the lesson threshold. Previews skip it.
No extra model calls are required.

The index covers scrubbed controller and verifier events, lessons linked to matching runs, verification receipts and queue failure metadata.
It includes consolidated lessons. Historical lessons do not override current instructions.
Use [history search](observability.md#search-recent-runs) to find and read citations.

Keep the private `dreams-<hash>.sqlite3` files beside the controller database out of replication and source control.
Each refresh reads a snapshot in batches and replaces the target’s file after a successful build.
Allow disk space for both generations during refresh.
Search rechecks citations against live rows. Deleted records disappear from results immediately and from the index on the next successful rebuild.

If the controller logs `dream history refresh failed`, check free space and directory permissions.
The previous file remains available. Missing or unreadable files leave recent history searchable.
The next sweep or on-demand consolidation retries the rebuild.
Disabling scheduled dreams stops automatic refreshes and leaves existing files in place.

## Lesson freshness

The historical lesson list keeps all records.
Consolidation and regression proposals use observed lessons for 90 days and inferred lessons for 30 days.
Stated preferences and instructions have no age limit.
A newer instruction supersedes older lessons with the same target, scope and nonempty rule reference.
Consolidated instructions still supersede those lessons. Invalid or future timestamps cannot supply evidence.
The controller checks freshness again when someone requests a proposal.

## When a rule deserves a test

A test can reproduce the bug by interrupting an export, retrying it and checking each row appears once.
In **Health**, open **Proposed regression checks** and compare the two source runs.
Two distinct runs must flag the same qualifying review rule for the same target.
An efficiency suggestion or owner preference alone cannot qualify.

[Queue an upkeep run](operations.md#turn-recurring-findings-into-regression-checks) to implement the check.
Consolidating instructions preserves the evidence for that proposal.

## Look for the same bug elsewhere

Local controllers can also [compare related integrations](operations.md#discover-related-integration-failures) after a fix merges.
For example, a reviewer could compare the CSV export fix with the JSON exporter.
This optional discovery pass proposes a repair in **Calls** and leaves the decision to the owner.

Use [reviewer evaluations](review.md#compare-reviewers) to check whether a reviewer catches known faults while accepting correct changes.

## Starter skills

Order Up works with each repository's own `AGENTS.md` and `.agents/skills/` files. It does not require external skills.

If a repository does not have skills yet, you can install optional reusable skills from [`tee8z/agent-skills`](https://github.com/tee8z/agent-skills). The pack covers Rust backend style, PR review, security audits, stacked PRs, CRAP scoring, and system docs.

```sh
npx skills add tee8z/agent-skills --list
npx skills add tee8z/agent-skills --skill rust-backend-engineering --skill pr-review
```

Omit `--global` to install skills into the repository's `.agents/skills/` directory so your team can review and customize them. Add `--global` to install them once on a builder host.

## Nightly friction triage

During each scheduled dreams sweep, Order Up also triages unconsolidated `order-up-friction` complaints recorded across coding sessions:

1. **Decay:** Uncorroborated single-run complaints older than `friction_retention_days` (default `30`) are pruned automatically while corroborated clusters and consolidated audit history remain intact.
2. **Corroboration:** Only clusters reported by at least 2 independent runs (`distinct_runs >= 2`) are eligible for action.
3. **Risk-aware routing** (capped at `friction_max_per_sweep`, default `2` per target per sweep):
   - **Low-risk repo papercuts** (`stale_docs`, `broken_script`, or `flaky_test` with repository-relative paths strictly outside `protected_paths`) queue a deduped `friction-upkeep` run (`upkeep` kind) that stays a **draft PR** for human review after normal verification and independent review. If an earlier automated upkeep run for the same fingerprint failed or was cancelled, recurring friction escalates to an owner issue instead of silently suppressing or looping.
   - **Risky, protected-path, or infrastructure friction** (`sandbox_tool`, `slow_build`, `unclear_spec`, `other`, pathless complaints, targets using git-queue without draft PRs, or any path touching `protected_paths`) files a single deduped `kitchen-proposed` issue with an owner decision wait instead of opening a PR.
4. **Consolidation:** Every triaged or already-deduped cluster is marked consolidated and linked to the resulting upkeep run or tracker issue so it is not re-queued on subsequent sweeps.

Configure or opt out per target under `[targets.<id>.dreams]` in `projects.toml`:

```toml
[targets.example.dreams]
friction_triage = true        # set false to disable nightly friction triage (decay still runs)
friction_max_per_sweep = 2    # 1..=10 corroborated clusters triaged per sweep
friction_retention_days = 30  # 1..=365 days before uncorroborated complaints expire
```
