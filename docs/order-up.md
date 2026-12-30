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

### Workstream Expediter

Order Up runs a deterministic Workstream Expediter in `shadow` mode by default to keep active work visible without burning LLM tokens when healthy.
Each sweep classifies open runs into an explicit `ThreadDriveState` (`driving`, `waiting_external`, `needs_owner`, `done`, or `parked`) and records cooldown-bounded proposals in `settings["workstream_expediter"]`.
Shadow mode never mutates runs, branches, or pull requests.

Opting into `"mode": "active"` enables allowlisted dispatch with fail-closed authority checks.
The controller never mutates runs or pull requests when authority, ownership, hold state, check freshness, or worker state is missing, stale, or ambiguous:

- `nudge_or_inspect`: sends one bounded check-in nudge to a confirmed-idle, run-owned coder worker in stage `coding` with no pending permissions or active callbacks.
  It never nudges review, watcher, or expediter agents and never archives or stops workers.
- `enqueue_revise_for_ci`: queues a bounded `pr-revise` run through the atomic auto-revise transaction on a non-draft `order-up/*` pull request.
  Live required failing checks must match the grace-elapsed observed check set on the exact tracked head.
- `nudge_owner_or_auto_land`: enrolls a non-draft `order-up/*` pull request into the protected Land Queue when target merge policy is `review` (non-git-queue, no named review).
  It requires `MERGEABLE` and `CLEAN` state, zero failing or pending checks, zero unresolved threads, exact-head verification and review PASS, and passing `AutoMergeBounds`.
  Otherwise, it defers without enrolling.
- `emit_action_brief`: delivers actionable owner decision briefs to the dedicated Expediter Paseo thread and records `executed` only after confirmed delivery.

Active dispatch is independent of the optional Paseo digest thread.
When `paseo_thread_enabled` is `true`, the controller maintains one dedicated `"Order Up Expediter"` Paseo thread (`order-up.role=workstream-expediter`) for status overviews and follow-ups only.
The controller posts to that thread only when new proposals, active outcomes, or owner briefs fire and never interrupts an active turn.
When the thread reaches `thread_max_turns` (default `40`) or `thread_max_age_secs` (default 7 days) while idle, the controller opens a fresh thread seeded from SQLite.
Rotation retains the prior dedicated thread without automatic archival until Paseo supports atomic conditional idle archival.

Configure, pause, or disable the expediter in the controller `config.json`:

```json
{
  "expediter": {
    "mode": "shadow",
    "sweep_interval_secs": 300,
    "proposal_cooldown_secs": 3600,
    "max_proposals_per_pass": 20,
    "paseo_thread_enabled": true,
    "thread_max_turns": 40,
    "thread_max_age_secs": 604800
  }
}
```

Each sweep caps newly emitted proposals (and therefore active dispatches) at `max_proposals_per_pass` (default `20`, supported range `1..=100`).
Before active dispatch runs, accepted proposal fingerprints persist with `proposal_cooldown_secs` (default `3600` seconds, range `60..=86400`).
This suppresses duplicate nudges, revisions, enrollments, and briefs across repeated sweeps or restarts until the cooldown expires or the fingerprint changes.
To stop active dispatch, set `"mode": "off"` (disables sweeps completely) or return to `"mode": "shadow"` (observe-only).
Setting `"paseo_thread_enabled": false` only disables the digest thread and does not stop active dispatch.
The expediter fails closed during an active or unreadable `execution_hold` or when its stored ledger is malformed.
Hold checks run before Paseo mutations and inside Land Queue and auto-revise transactions.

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
