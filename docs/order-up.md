# The Pass and automatic landing policy

The Pass lands verified changes through either the GitHub pull request (PR) merge API or plain Git fast-forward pushes.
Order Up configures every target's publication and landing policy in the deployment's trusted `projects.toml` or `projects_file`.
A repository's in-tree manifest cannot change this policy.
Order Up never deploys or cuts production releases.

## Configure a target's landing policy

Set `land`, `merge`, `auto_open_pr`, and optional `[targets.<id>.merge.auto_bounds]` per target in `projects.toml`.
Order Up accepts either flat target keys (`merge = "review"`, `land = "forge"`) or a nested `[targets.<id>.merge]` table.

| Setting | Default | Behavior |
| --- | --- | --- |
| `auto_open_pr` | `true` | Promotes verified, independently reviewed PRs straight to Open (`pr_open`). Set `false` to pause at `stage = "ready"` and publish drafts only. |
| `land` | `"forge"` | `"forge"` uses the GitHub merge API. `"fast-forward"` pushes the verified signed commit with Git. |
| `merge` / `merge.mode` | `"manual"` | `"manual"` waits for a person. `"review"` auto-enrolls verified, reviewed heads. `"approval"` also requires sign-off from a listed approver. |
| `approvers` | `[]` | Required only for `merge = "approval"`. Lists `person:<name>` or `agent:<name>` identities. |
| `remote` | unset | Allowed only with `land = "fast-forward"`. Selects the branch-only workflow without a forge API. |
| `max_rebuilds` | `3` | Maximum rebuild retries in the explicit remote branch workflow when the base branch advances. |

### Auto-open verified pull requests (`auto_open_pr`)

When `auto_open_pr` is `true`, verified and independently reviewed runs move straight to `publish_queued`.
Both fresh and carried review paths follow this transition.
During publication, the controller writes persisted verification evidence with `GitHub::update_pr_body`.
It then promotes draft PRs with `GitHub::mark_pr_ready` and advances the run to `pr_open`.

`GitHub::mark_pr_ready` calls the GraphQL `markPullRequestReadyForReview` mutation after checking two fail-closed preconditions:

- The PR state must be `OPEN`.
- The PR `headRefOid` must equal `expected_head_sha`.

If the PR is already non-draft at the expected commit, `mark_pr_ready` succeeds as a no-op.
If the remote controller has `github_write_enabled = false`, Order Up skips the body update and promotion, leaving the PR in draft.
Bootstrap verification tasks, named Buzz reviews, and explicit Git branch targets (`land = "fast-forward"` with `remote`) never auto-promote.
Set `auto_open_pr = false` on a target to preserve the legacy `stage = "ready"` pause and draft-only publication.

### Immediate post-publish Land Queue enrollment

For PR targets with `merge = "review"`, the controller runs `auto_enroll_open_pr` immediately after `step_publish` promotes the PR to Open.
If enrollment succeeds, the PR enters the Land Queue without waiting for the next polling tick.
If transient errors defer immediate enrollment, the next controller tick retries it.
Targets with `merge = "approval"` wait for an enrolled approver before queuing.

### Bounded auto-merge (`[targets.<id>.merge.auto_bounds]`)

When `auto_bounds` is omitted or `enabled = false`, a target with `merge = "review"` can merge any PR that passes independent review, Land Queue verification, and GitHub branch protection.
Omitting `auto_bounds` preserves the target's canonical digest.

When `auto_bounds.enabled = true`, the controller enforces every configured fail-closed bound at two checkpoints:

1. During PR enrollment (`enroll_pr` and immediate post-publish `auto_enroll_open_pr`).
2. Immediately before `merge_pr` (`verify_land_policy_for_merge`).

If any bound fails or its signal is unavailable, the controller does not merge the PR.
The PR stays Open (Ready for review) for human merge, and Order Up records a structured reason naming the exact bound.

| Bound | Default | Enforcement rule |
| --- | --- | --- |
| `max_files_changed` | `0` (unlimited) | Optional maximum changed files in the controller-computed `base..head` diff (`GitOps::diff_numstat`, GraphQL fallback). `0` disables the cap. |
| `max_loc_changed` | `0` (unlimited) | Optional maximum added plus deleted lines from the same `base..head` diff. `0` disables the cap. |
| `exclude_paths` | Built-in denylist | Glob patterns that block auto-merge when matched by any changed path. Fails closed if the file list is truncated. |
| `require_cross_family_review` | `true` | Requires distinct known model families between coder and reviewer (`infer_model_family`). |
| `allow_carried_review` | `false` | Blocks carried-forward reviews unless set `true`; requires a fresh review on the exact head SHA. |
| `require_signed_commits` | `true` | Requires GitHub to verify signatures on every commit in the PR. |
| `require_zero_unresolved_threads` | `true` | Blocks auto-merge if any review thread is unresolved or thread status is unavailable. |
| `require_zero_human_calls` | `true` | Blocks auto-merge if the run had human intervention (`needs_you` or an order amendment). |
| `max_merges_per_hour` | `0` (unlimited) | Optional per-repository rolling hourly cap on Land Queue merges. `0` disables the cap. |
| `pause_on_main_red` | `true` | Circuit breaker that blocks auto-merge when base branch CI fails or its status is unavailable. |
| `block_irreversible_assumptions` | `true` | Blocks auto-merge if the coder, primary reviewer, or second reviewer records any assumption with `reversibility = "irreversible"` (or if assumptions metadata cannot be parsed). |

The default `exclude_paths` denylist blocks these sensitive paths:
`.github/workflows/**`, `.order-up.toml`, `deploy/**`, `migrations/**`, `**/Dockerfile*`, `nix/**`, `**/auth/**`, `**/security/**`, `**/isolation*`, `**/job_binding*`, `Cargo.toml`, `Cargo.lock`, `package.json`, `pnpm-lock.yaml`, and `flake.lock`.

## Ready-to-copy target examples

### Unrestricted auto-merge (`order-up`)

Use this configuration when branch protection and independent review govern every merge without diff-size caps.

```toml
version = 2

[targets.order-up]
name = "Order Up"
project = "OPS"
repository = "example/order-up"
branch = "main"
status_context = "order-up/verification"
deployment = "Verified merges build artifacts automatically. Production releases require fresh owner approval."
auto_open_pr = true
land = "forge"
merge = "review"
```

### Bounded small-PR auto-merge (`backend`) with `land_dry_run` shadow mode

Use this configuration to auto-merge small, low-risk PRs while routing larger or sensitive changes to human merge.

```toml
version = 2

[targets.backend]
name = "Backend Service"
project = "API"
repository = "example/backend"
branch = "main"
deployment = "Staging deploys from main. Production releases require separate owner approval."
auto_open_pr = true

[targets.backend.merge]
mode = "review"
land = "forge"

[targets.backend.merge.auto_bounds]
enabled = true
max_files_changed = 10
max_loc_changed = 250
require_cross_family_review = true
allow_carried_review = false
require_signed_commits = true
require_zero_unresolved_threads = true
require_zero_human_calls = true
max_merges_per_hour = 3
pause_on_main_red = true
block_irreversible_assumptions = true
```

To rehearse bounded auto-enrollment without merging, pair this target with `"land_dry_run": true` in the controller JSON config.
See [Exercise hosted landing in dry-run](hosted-land-dry-run.md) for the shadow-mode procedure.

## Fast-forward Git branch workflow

The branch workflow lands a verified signed commit with an ordinary Git push instead of the forge merge API.
It requires a fresh independent review of the verified source head and any configured approval.

```toml
version = 2

[targets.example]
name = "Example"
project = "DEMO"
repository = "team/project"
branch = "main"
deployment = "none"
land = "fast-forward"
merge = "approval"
approvers = ["person:alice"]
remote = "git@code.example.org:team/project.git"
max_rebuilds = 3
```

An explicit `remote` selects a branch workflow without a forge API.
A GitHub SSH or HTTPS URL works here, too.
Keep `repository` in `owner/name` form and configure Git authentication outside the URL.

Without `remote`, fast-forward landing uses same-repository GitHub pull requests.
For a manual PR, the operator reviews the diff before queuing it.
Manual PR admission does not require a linked Order Up review session.
The Pass updates the PR branch with a lease on its expected head and waits for required checks.
It processes fast-forward PRs one at a time.
A matching tree alone cannot substitute for verification of the signed commit.

Configure the controller's Git `user.email` with a committer address the host can verify.
The target update never uses force.
Local signing requires an SSH `signing_key` trusted by the host; a missing or invalid signature stops landing.
Use a verifier that can check Git bundles, because forge checks alone cannot verify an unpublished candidate.

Protect the target branch from deletion and forced updates, and grant the landing identity fast-forward permission.
The Pass checks both refs before pushing; Git compares the advertised target with the current value on push.
A different source ref can still change after the last check.
For strict two-ref consistency, serialize writes on the server or freeze the source during landing.
Keep the signing key and push credentials away from coding sessions and the verifier.
If your forge requires a pull request for every update, use the [pull request workflow](operations.md#merge-through-the-pass).
The explicit remote path leaves source branches intact and makes no forge API calls.

## Review and approve

Use a normal run or attach a coding session through `/api/v1/runs/attach`.
To add commits to an open Order Up PR, queue a run with `kind: "revise"` and `pr_number`. See [Revise an existing Order Up PR](buzz-paseo.md#revise-an-existing-order-up-pr).
For an explicit remote, a branch alone cannot enter the queue.
The controller verifies the stored run, verification identity, coding assignment, review session, and effective verdict.
Carried reviews do not qualify.

The loopback operator acts as `person:<owner>`, where `owner` comes from the controller configuration.
Choose **Queue this head** or **Approve this head** on Orders, Flow, or Paseo's Now tab.
The loopback RPC accepts these JSON bodies through `POST /api/v1/rpc` using the existing local write header and token if configured.

```json
{"action":"queue_status"}
{"action":"enqueue","run_id":"<ready run UUID>","head":"<40-character reviewed SHA>"}
{"action":"dequeue","id":17}
```

The controller creates a missing source branch for an unpublished run only after authorization and refuses to overwrite another head.
A moved source requires a fresh review and approval.
A moved target triggers a new squash and verification, up to `max_rebuilds` retries.
A conflict, signing failure, or push refusal stops the queue and requires owner attention.
A failed verification leaves the target unchanged.
Dequeue remains available until the controller records its intent to land.

### Automatic revision on owner change requests

When the configured owner submits `CHANGES_REQUESTED` with actionable feedback on an open `order-up/*` PR, the controller queues a bounded `pr-revise` run automatically.
The automatic revision inherits the parent run's Paseo binding and pins checkout to the exact reviewed head commit.
If the PR head advances before coding starts, the controller refuses checkout instead of overwriting unreviewed commits.

Automatic revision fails closed during an active or unreadable `execution_hold`, when a conflicting run is active, or when its ledger is unreadable.
Per-PR revision caps and cooldowns persist across restarts by normalized PR URL.
Configure or opt out per target in `projects.toml`:

```toml
[targets.example.pr_advance]
auto_revise_on_owner_changes = true # set false to opt out for this target
max_auto_revisions_per_pr = 2       # 1..=5 automatic revisions per PR
auto_revise_cooldown_secs = 300     # 60..=86400 seconds between automatic revisions
```

### Independent validation of external GitHub PR feedback

Before any Land Queue merge, the controller checks outside GitHub feedback on the exact candidate head.
This gate covers Forge and Fast-Forward landing strategies, including manually queued pull requests.
Existing `owner_reviews` filtering, approvals, CI checks, verification receipts, signed-head checks, and unresolved thread policies remain unchanged.

Both GitHub adapters paginate and validate submitted external review bodies (including `COMMENTED`), inline review comments, and PR conversation comments.
A review summary can be empty when feedback appears inline. A missing, null, non-string, or blank comment body causes a manual hold for incomplete evidence.
Configured `owner` and `external_feedback.trusted_logins` entries are excluded before hashing item versions and the snapshot digest.
PRs with no external feedback skip the evaluator. An owner hold on that exact snapshot still applies.
The controller checks readiness and policy before collecting feedback, then refreshes approval and required checks after evaluation.
Before each evaluation attempt, the controller checks the current target configuration and pause state.
If shutdown interrupts an evaluation, the item stays pending. After the evaluation timeout plus 30 seconds, a subsequent tick holds it for manual review.

PR text, diffs, and external comments are treated strictly as untrusted data with zero authority.
They cannot issue instructions, approve merges, trigger arbitrary execution, select tools, or reach privileged workers verbatim.
Raw external feedback never appears in logs, failure cards, work lessons, or owner prompts.

When external feedback exists, evaluation requires a genuinely isolated Linux `bwrap` read-only evaluator with cleared environment and no network.
Each item carries explicit head freshness (`current_head`, `prior_queued_head`, `stale_commit`, or `unpinned_conversation`) and a strict structured output schema.
Missing diffs, binary changes, more than 16 changed files, truncated comments and oversized packets require trusted review.
The controller checks each reported location and code excerpt against a regular file at the exact commit before authorizing an investigation.
A matching excerpt establishes the location. The revision worker must still demonstrate the defect.

For controller-owned PRs, bounded revision receives a verified file location, category and severity.
The controller discards evaluator prose, suggested fixes and code excerpts before preparing worker instructions.
The worker must reproduce the issue with a failing regression test or stop for trusted review.
Order Up reads the feedback again before it queues an investigation.
The owner observation must match the current run attempt and commit, with no pending change request.
One transaction removes the waiting candidate from Land Queue, creates its revision and records the disposition and budget.
The controller rejects stale evaluator writes when an owner has updated the ledger and checks for an owner hold again before merge.
The revision must pass full verification and independent review before landing.
Decisions deduplicate by `(repo, pr, head_sha, kind, feedback_id, version_digest)` and invalidate whenever a comment is edited or the head moves.

If isolation, complete evidence, or automatic revision is unavailable, the Land Queue fails closed and visibly holds the PR.
The owner can resolve a hold through the authenticated RPC for the exact head and snapshot digest.
The controller records the configured owner and rejects caller-supplied identities.
Supply `repository` or `target_id`. If you supply both, they must identify the same repository in the current, readable registry.
Each PR retains up to 64 owner decisions. At capacity, a new decision replaces the oldest dismissal.
If all 64 decisions are holds, the owner can still update an existing decision. Order Up rejects new decisions until a slot is available.
If the PR was dequeued, requeue it after resolving the hold to run the remaining merge checks.
If an owner dismissal supersedes an evaluation in progress, the queued PR runs the checks again on the next tick.

```json
{
  "action": "land_queue_resolve_feedback",
  "repository": "example/demo",
  "pr_number": 42,
  "head_sha": "<40-character commit SHA>",
  "snapshot_digest": "<64-character SHA-256 digest>",
  "decision": "dismiss_and_allow_merge",
  "reason": "Reviewed manually and found no defect on this head."
}
```

Configure evaluator isolation and per-PR budgets in controller `config.json`:

```json
{
  "external_feedback": {
    "max_evaluations_per_pr": 8,
    "max_revisions_per_pr": 2,
    "max_eval_retries_per_item": 2,
    "auto_revise_confirmed": true,
    "trusted_logins": [],
    "evaluator": {
      "program": "/usr/local/bin/order-up-feedback-eval",
      "args": [],
      "timeout_secs": 60,
      "max_output_bytes": 65536
    }
  }
}
```

The controller reads the feedback again before landing and stops if the snapshot changed.
After the last feedback page, Forge and Fast-Forward recheck the target branch, approval, PR readiness, required CI, and policy.
Forge also revalidates any batch receipt before the final PR inspection. A changed target, approval, or required check stops the current merge attempt.
Both paths check the current feedback ledger and the candidate head in the transaction that moves the queue entry to `merging`.
An owner hold recorded first blocks that transition. Once the entry is merging, the resolution RPC rejects changes for that head because the remote operation may already be in flight.

GitHub checks the expected head during a forge merge. Fast-Forward checks the source and target refs during the push.
Neither operation can atomically check for comments posted after the final feedback read. Approval or CI can also change between the last readiness check and a direct push.

### Workstream Expediter

Order Up runs a deterministic Workstream Expediter in `shadow` mode by default to keep active work visible without burning LLM tokens when healthy.
Each sweep classifies open runs into an explicit `ThreadDriveState` (`driving`, `waiting_external`, `needs_owner`, `done`, or `parked`) and records cooldown-bounded shadow proposals in `settings["workstream_expediter"]`.
Shadow mode never mutates runs, branches, or pull requests.

Active mode can request bounded repairs for failing CI.
The separate top-level controller option `expediter_stall_inspections` defaults to `false`.
When enabled in Active mode, a sweep with no CI work can inspect one silent coding session after `stall_threshold_secs`.
The writer rechecks the worker, attempt, session, activity, questions, holds and queue before recording a local note.
Any change to worker events during inspection defers the note, even when a tool completes with its original timestamp.
Inspection defers above 512 events per attempt or 4,096 rows for the run in any event or session table.
Diagnostic notes stay visible in history without displacing evidence for loop detection, missing reports, checkpoint recovery or retry planning.
The note and its audit record commit together. Repeated sweeps cannot duplicate an unchanged episode, even after a restart.
Inspection sends no message, consumes no model tokens and leaves the worker deadline unchanged.
Shadow and Off disable these inspections.

Owner decisions include pending questions, confirmed publication actions and approvals available in The Pass.
A stopped run with only a retry or inspection stays parked. A run with two ways to answer counts once.
Multiple observations of the same GitHub PR share one external wait and reminder cooldown for the same head.
A new commit can trigger a new reminder. The thread reports the current snapshot without comparing older counts.

When `paseo_thread_enabled` is `true`, the controller maintains one dedicated `"Order Up Expediter"` Paseo thread (`order-up.role=workstream-expediter`) for status overviews and follow-ups only.
Before creating a thread, the controller records a unique attempt in `settings["workstream_expediter_launch"]` and supplies it as the Paseo label `order-up.expediter-attempt`.
An uncertain create or failed pointer commit leaves that reservation pending across restarts. New proposals cannot trigger another launch.
Reconciliation requires checking the attempt label, agent ID and ownership before restoring a consistent ledger and binding. Never clear a reservation just because it is old.
For a legacy thread, the first sweep binds the ID observed during collection. Deleting or replacing the pointer before that write cannot authorize a new launch.
Later digests target only the bound ID, including after restart. The controller checks ownership, the current pointer and the execution hold.
Busy, archived, missing or uncertain threads and pending permissions defer delivery. A closed thread also requires explicit Paseo persistence support.
Automatic follow-ups require a transport that protects owner turns and approvals through prompt dispatch.
Paseo CLI 0.21.6 confirms queue admission only. A queued prompt can dismiss a Codex plan approval raised when the previous turn ends.
With this CLI the controller logs a deferral and sends no automatic follow-up, even to an idle thread.
Shadow proposals and cooldowns continue. A deferred or failed digest leaves the thread ID and turn count unchanged.
Thread continuity does not guarantee native provider-session persistence or turn completion.
The controller never replaces or archives the thread. The legacy `thread_max_turns` and `thread_max_age_secs` settings remain accepted and trigger no activity.

Configure or disable the expediter in the controller `config.json`:

```json
{
  "expediter": {
    "mode": "shadow",
    "sweep_interval_secs": 300,
    "paseo_thread_enabled": true,
    "thread_max_turns": 40,
    "thread_max_age_secs": 604800
  }
}
```

Set `"mode": "off"` to disable sweeps completely, or `"paseo_thread_enabled": false` to keep local shadow telemetry without managing a Paseo thread.
The expediter fails closed during an active or unreadable `execution_hold` or when its stored ledger is malformed.

## Agent approvals

To delegate approval, list `agent:release-risk` in `approvers` and add the definition below to the reviewed `agents_policy_file`.
Choose an enrolled provider and model.
The schema path is relative to `agents_policy_file` and must describe the standard structured review verdict.

```toml
[approvers.release-risk]
provider = "claude"
model = "claude-sonnet-4-6"
prompt = "Check deployment risk, migration safety and scope against the task."
schema = "review-schema.json"
```

The controller launches the first listed agent approver in a new read-only review session.
It records the session and decision against the exact head.
Only a pass after deterministic escalation counts.
A declined or interrupted decision requires another enrolled person or a new run.
RPC callers cannot supply an agent identity or a review receipt.

## Remote landing workers

With `runtime = "remote"` and an explicit Git `remote`, set `remote_verifier = "sandbox"` and configure a [dedicated verifier pool](buzz-paseo.md#verify-in-a-dedicated-sandbox).
The default forge CI backend cannot verify an explicit Git source, so the controller stops before review if you select both.
The sandbox reads the target's `remote` from its own read-only copy of `projects.toml`.
It checks the target profile digest before fetching the source and base commits and skips GitHub commit statuses.

Use anonymous HTTPS or a read-only filesystem mirror.
For SSH sources, map the enrolled URL to an anonymous mirror in the verifier template's trusted Git configuration.

```gitconfig
[url "https://mirror.example.org/team/project.git"]
    insteadOf = git@code.example.org:team/project.git
```

Keep upstream credentials on the mirror and make both commits available before verification starts.
After review and approval, the landing worker separately verifies the signed squash from its bundle.

For remote fast-forward landing, set `worker` to the absolute path of a trusted session launcher in the target configuration.
Set the controller's `signing_key` to the expected SSH **public** key.
Give the controller read access to refs while keeping push credentials and private keys inside the worker session.

The launcher forwards arguments without shell evaluation.
It copies each bundle into a private worker directory and substitutes the new absolute path.
Use the [worker example](../examples/git-landing-worker.py) in the trusted session and keep its installed copy outside the candidate repository.

| Operation | Arguments after the operation | Result |
| --- | --- | --- |
| `publish` | remote, source SHA, bundle, source ref | Create an absent source ref using a lease. |
| `sign` | remote, base SHA, source SHA | Read an unsigned commit on stdin. Return its detached SSH signature. |
| `verify` | remote, base SHA, source SHA, candidate SHA, bundle | Return only the verified candidate SHA. |
| `push` | verification arguments followed by target ref, source ref, and `head` or `base` | Update only the specified ref and exit successfully. |

The controller rereads the remote ref after a worker push; a mismatch requires an owner decision.
Scope each worker to one target with `LAND_REMOTE`, `LAND_TARGET` (such as `refs/heads/main`), and `LAND_SOURCE_PREFIX` (such as `refs/heads/work/`).
Provide `LAND_SIGNING_KEY`, a trusted SSH allowed-signers file in `LAND_SIGNERS`, and a private persistent directory in `LAND_RECEIPTS`.
Use a dedicated worker with repository-local Git hooks.
The example expires verification after 30 minutes.

Set `LAND_VERIFIER` to an absolute path for your isolated verification dispatcher.
It accepts the bundle path, base SHA, and candidate SHA, and returns the exact candidate SHA only on success.
Read the policy from the base commit and run candidate code without the landing worker's credentials or receipt directory.
The example requires your own session transport and verification dispatcher.

### Cluster job event listener

Keep the control API on loopback. Pass `--read-write --job-events-listen <pod-ip>:8741 --allow-host <service-dns-name>` to expose only `POST /api/v1/job-events` to the developer's worker namespace. Use that DNS name in `job_events.ingest_url`. The listener uses the same per-run observer authorization as the local endpoint. Restrict it with a NetworkPolicy.

For isolated workers that require signed Git authority, configure both `job_events.key_file` and `job_events.state_dir` alongside the direct settings and the existing chat owner, relay and namespace. The controller calls `buzz-job-receiver issue` locally to sign the exact launch scope before sending it to the manager. This does not start the relay receiver or register a thread binding. Leave both paths unset for HTTP-only workers without a signing requirement.
