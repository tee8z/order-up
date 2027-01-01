# Operate Order Up

[Local demo](../README.md#try-it-locally) · [NixOS](nixos.md) · [Hosted Paseo](buzz-paseo.md) · [Security](../SECURITY.md)

## Enroll a repository

1. Copy [the sample registry](../kitchen/projects.toml). Set the repository, base branch and tracker project for each target.
2. Put `.order-up.toml` on the target's base branch. Review the commands before you enable the target.
3. Pass the registry to the Head Chef with `--projects FILE` or `projects_file` in the controller configuration. The CLI flag takes precedence.
4. Give the Expeditor the same registry and type definitions. If profile digests differ, update both copies before retrying.

The target key in `[targets.demo]` is the `target_id` for API requests. Keep credentials outside the registry.

### Check actions for a retained draft

Read `GET /api/v1/runs/{id}/pr-status` for the observed head, revision owner, permitted actions and reasons for denied actions.
Refresh the status after ownership or branch changes. A status response grants no permission to change a PR.
If a revision owns the draft, wait for it to finish. Reconcile a pending close before attempting promotion.
For tracked work, both recovery actions require the original title and description to match the current issue.
Refresh after a tracker outage. Queue a fresh run if the task changed.

For an eligible interruption, request `verify_pr` to repeat verification and independent review on the same head without publishing.
Use `resume_pr` only when the target permits resuming the existing workflow.
Both actions share a single retry per attempt.
An infrastructure escalation qualifies only with a recognized checkout failure and no substantive objection.
An isolated socket path or an ambiguous message still requires review.

For hosted read-only Git review through the direct sandbox manager, configure both `job_events.key_file` and `job_events.state_dir` for scope signing.
Set `job_events.relay_url` to a WebSocket endpoint without credentials, query or fragment.
Set `job_events.chat_owner_pubkey` to the chat owner's 64-character lowercase hex public key and `job_events.namespace` to the developer's Kubernetes namespace.
The controller refuses incomplete signing settings and relay-only job-event reviews before reserving a sandbox. Ordinary HTTP event delivery can still use ingest credentials alone.
On a person-only approval target, the draft still requires explicit promotion through `publish_pr` after fresh checks and review.
A merge requires separate authorization.

### Publish the independent review

Set `post_review_comment = true` on a target in both registries before queuing a run to post the reviewer and verified commit on publication.
This applies to newly created drafts and matching open drafts, including drafts recovered after a lost response.
The controller needs GitHub comment access. A read-only controller leaves publication to an external writer.
If the run summary reports a missing comment, check the PR for the reviewed commit before posting manually.
With `auto_open_pr = true`, the controller posts the review while the PR is a draft, then checks the head again before marking it ready.
A failed comment leaves the draft for manual follow-up. With `auto_open_pr = false`, publication leaves the PR in draft.

### Review root instructions

Set `allow_root_agents_md_edits = true` in both trusted registries for a forge target to let ordinary jobs propose edits to the existing root `AGENTS.md`.
The file must stay a non-executable regular file. New files, deletion, nested instruction files and other protected paths retain their existing restrictions.
Verification and independent review still apply. The default is off. Finish active runs before changing either setting because the target digest changes.

## Scheduling limits

Set `limits.max_setup_failures` in `config.json` to a positive integer (default 3).
The third setup failure stops retries at the default setting. Setup retries and
review fixes do not consume `limits.max_attempts`. See [retry budgets](recovery.md#retry-budgets).

Order Up counts starts, open pull requests, and concurrent coding sessions without limiting them by default.
Host memory (through `lab-gate`) and Kubernetes autoscaling bound real throughput. Each order still gets three attempts by default.
Verification, review, and publication steps run in parallel across distinct runs, and the Land Queue lands every repository concurrently while it serializes landings within one repository.

To cap concurrent coders, specify a positive `limits.max_coding_sessions`.
To set a daily budget, specify a positive `limits.max_daily_starts` in `config.json`.
Assignments count even if the worker declines the task. The budget resets at midnight UTC.
To limit draft publication across enrolled repositories, set a positive `limits.max_open_prs`.
Omit either option to disable its check. Flow represents an unlimited count as `9007199254740991`, JavaScript’s largest safe integer.
The controller treats this value and larger legacy values as unlimited.

## Hosted shell loop detection

Paseo sometimes reports only an MCP tool name such as `mcp.buzz-dev-mcp.shell` in an
`execute` event. Different commands then share the same digest. The controller
excludes these labels and Paseo calls with no target from identical-call detection.
The adapter cannot distinguish their arguments from a status such as `other -> ok`. Repeated errors, visible
commands and the coding deadline still have their usual checks.

## Hosted coding timeouts

A hosted coding session gets 45 minutes to complete its first tool call.
Each newly observed successful tool call extends the deadline to 45 minutes
after that activity. Replayed events, failed calls, running tools and final
log snapshots do not extend it. Local coding sessions keep their original deadline.
After local checks and publication, workers should return the result while
Order Up tracks external CI.

## Isolated job delivery

For hosted jobs with isolated reporting, the worker can use `buzz-job-git` on images configured for the controller and project.
The helper checks out a shallow copy and publishes the staged tree through the provider's signing process.
For an existing Order Up draft, use the same `--pr NUMBER` on status, checkout and publish.
Keep the token, signing key and relay identity out of the tools shell.
A successful publish reports the verified branch, full commit and draft URL. Order Up checks that result independently.

Upgrade the Sandbox manager and worker before enabling the new controller. Older managers reject the revision field.
For isolated direct `pr-revise` jobs, the controller pins the verified PR number, branch, and live head in `job_events.revision`.
Workers supporting this field can update an authorized open PR created by another run. A free-form task mentioning a PR does not supply this grant.

For ordinary isolated direct jobs, the controller sends the base commit, target-effective protected paths, and `allow_root_agents_md_edits` flag to the Git helper in `ORDER_UP_PUBLISH_POLICY`.
Upgraded helpers check the full proposed tree before signing. The controller still checks the fetched branch, including jobs on older images.
Leave independent review to Order Up. The isolated shell cannot run the provider for `buzz-subagent review`.

If an ordinary job already published a protected edit, the controller keeps the rejected draft number and head separately from accepted candidates.
On Retry it checks the draft, repository, branch, base and commit before asking the worker to repair the same PR.
If the draft moved, inspect it before starting more work. A rejected draft never authorizes edits to a ready PR.

When the manager supplies model families and a Claude account is already in use, automatic placement prefers another eligible vendor.
Explicit pins and disabled providers still apply. The manager makes the final admission decision.
An exact subscription refusal on an otherwise unanswered turn requires attention. It does not trigger another request for a report or a credential cooldown.

## Coder handoff contract

Order Up adds one handoff contract to every coder prompt, chosen from the controller's own runtime.
A local controller collects the edits from its checkout.
With `runtime = "remote"` or a `buzz` block, the worker signs, pushes and opens or updates the draft.

Installed prompt files describe the task, not the handoff.
On remote runs, Order Up replaces the exact handoff clauses that earlier prompt files shipped with.
Other wording stays, including a deployment's own rules about committing or pushing. The contract states that it overrides them; edit a copy that still conflicts.

A remote run that delivers nothing stops with a category and a link to its attempt history.
The link is absolute when `public_url` is set.

| Category | Meaning |
| --- | --- |
| `publication_unavailable` | The worker could not sign, push or open the draft. Grant access, then retry. |
| `missing_result` | The worker ended without a pushed branch and commit. |
| `invalid_result` | The reported branch or commit was malformed. |
| `worker_reported_error` | The worker reported another failure. |
| `coding_session_error` | The session failed without a result block. |
| `rejected_handoff` | The reported branch, commit or draft did not pass the controller's checks. |
| `reply_unreadable` | The worker's reply could not be read on ten observations in a row. |
| `worker_lookup_failed` | After a restart, ten lookups in a row could not say whether the earlier worker exists. |

A failed read or lookup never launches another worker. The retry count is held in memory, so a controller restart starts it again.
On Buzz, a result block stays current until the next launch or resume in that thread.

The worker's free-text reason is not copied into the run summary. Attempt events can still hold worker text.
A merged PR consolidates lessons only when its head is the run's verified candidate or a head the Land Queue verified.
Verification and review failures keep their own messages.

## Missing hosted coding reports

A worker can finish its turn with a progress update while its tests continue.
If the worker completed a tool call, Order Up can request the report once from the same idle Paseo session.
This keeps the original attempt, deadline and verification checks. It never takes a commit from a progress message.
An idle session gets up to a minute to pick up that request. A missing result still requires attention.

## Accept signed Buzz requests

Dispatch is off by default. Leave `ORDER_UP_DISPATCH_SCOPE` unset to keep it off.
Use a relay and Buzz CLI that support signed dispatch events (kind 30184).
Each controller needs its own gateway identity. Keep the owner's signing key outside the controller.

1. Configure `owner`, `state` and `projects_file` in the controller configuration. Use the default database under `state` for reconciliation.
2. Set `ORDER_UP_DISPATCH_SCOPE` to the single JSON object enrolled for this controller on the relay.
   Include `community`, `destination`, `owner_key`, `gateway`, `channel`, `owner`, `target` and `repository`.
   Use UUIDs for community, destination and channel. Use lowercase hex for public keys.
   Match the configured owner name, registry target and repository. If set, `BUZZ_PASEO_OWNER` must match `owner_key`.
3. Install the CLI at `/usr/local/bin/buzz` or specify its trusted absolute path in `ORDER_UP_DISPATCH_CLI`.
   Start the server with `--read-write --controller --config CONFIG`.
4. Have the request author approve the signed task for that repository and controller. Authorize result reads separately.
   The controller records the attempt before sending the claim. It checks permission again before launching work.

After a lost reply, use the same configuration and gateway identity.
Supply the signed thread root and request event ID in lowercase hex.

```sh
order-up-server reconcile-buzz CONFIG ROOT HANDOFF_ID
```

This command only reads. An authorized match returns `admitted` with a run ID.
An authorized miss after a confirmed claim returns `pending`. Denial or missing evidence returns exit code 2 without a run ID.
Never retry an uncertain claim or delete its marker. Resolve the original request before approving another.
An unconfirmed claim can delay later requests until the owner withdraws it or it expires.

To disable dispatch, withdraw execution and read permissions, drain released work and remove the scope.
Preserve the database. Migration 0015 refuses downgrade after a claim attempt or admission.

### Protect local API writes

For a hosted controller, mount a Secret and start the server with
`--api-token-file /run/order-up/api/token`. Use 32 to 4096 visible ASCII
characters without spaces, optionally followed by one LF or CRLF. The server
reads the file once before starting. Missing, invalid or conflicting token
sources stop startup. Do not combine the flag with `--api-token`.
Rotate the file and restart the controller and its trusted client together.
Only the client needs the token for the `X-Order-Up-Token` header.
Keep the API on loopback and leave the file out of worker and assistant mounts.

### Plan one build in a shared thread

Order Up exposes an opt-in [controller interface](../crates/order-up-controller/src/controller/buzz_intake/hosted/planning.rs)
for a trusted Buzz or Paseo host. The buttons below describe the proposed host UI.
The controller ships without a host implementation, chat command or public endpoint.
Ordinary signed dispatch stays available on threads without a recorded offer.

1. **Ready to build** opens a brief with the thread, repository, title, instructions,
   acceptance checks, one builder and an optional reviewer. Default to the initiating developer's kitchen.
   The host must authenticate the initiator, verify current membership and grants,
   and route the offer to the selected kitchen's enrolled scope. Give the action
   a stable UUID. Call `record_build_control` with a `PlanningControls` provider.
   Only display the offer once the controller has recorded it. Keep discussion,
   quotes, copied task JSON and agent replies separate from the controls.
2. **Decline build** records the selected builder's refusal. Return to planning.
   A new offer needs the next revision and a fresh action ID. Start at revision 1.
   Keep the exact brief in the host. The controller records its digest.
3. **Accept build** requires the selected builder to inspect the exact revision
   and sign the existing v1 task using the brief title and `BuildBrief::task_instructions`
   for solo builds or `BuildBrief::reviewed_task_instructions` with the pinned
   kitchen UUID for a named review.
   Bind the authenticated click to that signed event ID. Record the acceptance
   before the owner issues the separate private relay reservation. The controller
   checks the signed task against the brief and checks current channel access.
   Neither an offer nor an acceptance starts work by itself.
4. The scheduler checks the accepted event and scope before claiming it.
   Existing dispatch, membership, launch, result-read and required review checks
   still apply. Acceptance grants no merge or release permission. Recover a lost
   action acknowledgement with the same action ID and exact contents. For an
   uncertain relay or run acknowledgement use the read-only reconciliation above.

The fence covers one controller database and one channel and thread root. A host
with multiple independent kitchens needs a shared authority to prevent competing
offers across databases.

### Require review by a second kitchen

Keep this option disabled unless the host implements
[`ReviewAuthority`](../crates/order-up-controller/src/controller/buzz_intake/hosted/review.rs)
and installs it on the controller before starting the scheduler. The v1 dispatch
grant alone cannot prove a review. Only local draft publication supports this
contract. Remote coding and Git queue targets reject named offers.

The host must verify a distinct reviewer and kitchen at planning and claim time.
For each verdict, verify the signed event, current membership and scoped permission
against the original repository, thread, accepted brief, run, attempt and full
commit SHA. Use `record_review` with a stable action UUID. Replay the same signed
event after a lost reply. Wait for the run to reach `ready` before recording a
verdict. A request for changes returns the run to the owner in `needs_you`.
Use Retry to prepare a new commit and obtain a fresh verdict. Retrying the
same rejected commit cannot clear that decision.

The controller checks the recorded approval against fresh host evidence before
draft publication and on retries. Missing or revoked evidence blocks publication.
The controller checks the remote commit before opening a draft and confirms the
pull request URL, repository, base, branch and commit before reporting success.
GitHub creates drafts by branch name. If the branch moves during creation,
inspect the resulting draft before retrying from publication attention.
The land queue can rebase and push a different commit, so it refuses these
drafts. Automatic conflict replacement is also unavailable. A review grants
no write, merge or deployment permission. Keep the ordinary checks and
independent repository review in place.

Migration 0024 keeps ordinary and solo tasks compatible with the previous
controller. Named tasks require a pinned reviewer kitchen to claim the task
and a distinct admission fingerprint to execute it. After a binary rollback,
return to a review-aware controller to resume these tasks. The down migration
refuses to discard any named offer or review.

Upgrade the scheduler before enabling planning. Migration 0021 protects accepted
claims and reserved threads from older writers and refuses rollback once an
offer exists. Preserve the action records with the admission database.
An out-of-order or conflicting relay reservation can block later deliveries.
Reconcile it and have the owner withdraw it when appropriate.

## Define checks

The controller reads stages from the frozen base commit. A candidate cannot change its own verification commands.
This minimal example runs the target's locked Cargo tests.

```toml
version = 2

[stages.test]
name = "Workspace tests"
trigger = ["verification"]
argv = ["cargo", "test", "--workspace", "--locked"]
hours = 2
```

See [this repository's manifest](../.order-up.toml) for path filters, resource budgets and quick checks.
[Project types](../kitchen/types) supply reusable stages.
Local stages receive `KITCHEN_BASE` and `KITCHEN_DIFF` (a read-only unified diff relative to `cwd`) so opt-in stages can run [diff-scoped mutation checks](verification.md#check-diff-scoped-mutation-coverage) or other diff-aware checks.
Inspect the resolved plan before submitting work.

```sh
order-up-verifier plan --repo DIR --target ID
```

## Replace GitHub Actions with a local PR gate

Order Up runs checks on your builder and posts a commit status to GitHub. GitHub enforces that status before merging.

1. [Enroll the repository](#enroll-a-repository) and [define its checks](#define-checks) on the base branch. Merge the checks you plan to keep before switching.
2. Set `status_context = "order-up/verification"` under the target in both registries, as in [the demo target](../kitchen/projects.toml). Activate the updated configuration on the controller and verifier.
3. Let the controller read the repository and pull requests and write commit statuses. Keep GitHub credentials off the [verifier](../SECURITY.md#separate-coding-verification-and-publishing).
4. Choose a reviewed draft PR that targets the enrolled branch and exercises a configured check. Use a branch in the same repository.

```sh
# Run on the builder with your repository and PR number.
repo=example/demo
pr=42
order-up-pr verify "$pr" --repo "$repo"

# Check progress without queuing a merge.
order-up-pr receipts "$pr" --repo "$repo"
order-up-pr status "$pr" --repo "$repo"
```

Verification runs asynchronously and leaves the PR open. Confirm GitHub shows a passing `order-up/verification` status on the latest commit before switching.

5. Edit the [branch protection rule](https://docs.github.com/en/repositories/configuring-branches-and-merges-in-your-repository/managing-protected-branches/managing-a-branch-protection-rule) for `main`. Require a pull request, an up-to-date branch and `order-up/verification`. Remove only the checks you replaced.
6. If no other workflows need Actions, [disable it for the repository](https://docs.github.com/en/repositories/managing-your-repositorys-settings-and-features/enabling-features-for-your-repository/managing-github-actions-settings-for-a-repository).
7. [Queue a reviewed PR](#merge-through-the-pass). Confirm the new status passes before the merge.

Use a separate, manually reviewed PR for changes to `.order-up.toml` or `.github/`, including workflow removal. The automatic verifier refuses those paths.

If a receipt exists but GitHub still blocks the PR, check the commit SHA and the controller’s status permissions.
The status name must match exactly in both registries and the branch rule.

### Land a reviewed CI policy or Nix update

Use the local land queue for a separately reviewed PR that edits an existing
`.order-up.toml`. It can also edit a regular `justfile` or `Justfile` and
remove an obsolete YAML workflow directly under `.github/workflows/`.

The same process supports a separate PR that edits only the existing
`nix/options.nix`. The file must remain a regular, non-executable file
(Git mode `100644`). Any other change in that diff, including a manifest or
documentation edit, blocks verification.

For the separate doctest rollout, add `scope = "doctest-ci"` to the reviewed
PR record below in both registries. This scope requires exactly six changes.

| Operation | Git mode | Paths |
| --- | --- | --- |
| Edit | Keep `100644` | `TESTING.md`, `scripts/ci/test_stages.py`, `scripts/ci/unit.sh` |
| Edit | Keep `100755` | `scripts/ci/build-archive.sh`, `scripts/run-tests.sh` |
| Add | Set `100644` | `scripts/ci/doctests.sh` |

Both passes execute the candidate scripts. Check their failure handling and
test selection before registering the pair. Omitting the scope keeps script
changes blocked. Other protected paths stay blocked in either case.

For a cook provider update, add `scope = "cook-nix"` to the reviewed PR
record. The cook provider registry and launcher decide how Kitchen agent
sessions start and which sandbox they get. The diff must edit at least one of
`nix/order-up-cook-registry.nix` and `nix/order-up-cook-launcher.nix`. It can
also edit `tests/order-up-provider-registry-vm.nix`; other tests land separately.
Every change must be an in-place edit that keeps Git mode `100644`. Any other
path, addition, deletion, rename or mode change blocks verification.

The registry file is a NixOS module, so an edit can change any host option
after deploy, including sudo rules and services. The launcher sets the
sudo-launched cook commands and their sandbox. Review the full evaluated host
configuration diff, not only the sandbox and sudo settings. Deploy a controller
and verifier that know the `cook-nix` scope before you register it. An older
build rejects the unknown scope and fails to load the registry for every target.

For a broader NixOS module or flake update, add `scope = "nix-modules"` to the
reviewed PR record. The diff must change at least one `nix/**/*.nix` file,
`flake.nix`, or `flake.lock`. Flake files allow in-place `100644` edits only.
Files under `nix/` must end in `.nix` and stay regular `100644` files.
Unprotected files in the same PR must also stay regular `100644` files.
Additions, edits, and deletions are allowed within those paths, so renames
between allowed paths validate both endpoints under `--no-renames`. Verification
refuses non-`.nix` scripts under `nix/`, `.order-up.toml`, `justfile`,
workflows, `AGENTS.md`, executables, symlinks, gitlinks, and mode changes.
Deploy a controller and verifier that recognize `nix-modules` before
registering it in `projects.toml`.

1. Update the branch to the current base. Have an independent reviewer inspect
   the exact commits, including every command and script that both policies run.
2. After approval, the registry operator records the PR number and full lowercase
   commit IDs under the target in both trusted copies of `projects.toml`.
   Use the actual reviewed revisions in place of these examples.

   ```toml
   [targets.demo.policy_review]
   pr = 42
   base = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
   head = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
   ```

3. Activate both registries and queue the PR alone with
   `order-up-pr queue add 42 --repo example/demo`. Standalone verification,
   batches and speculative lanes cannot use the review.
4. Confirm the required status and merge through the queue. Remove the review
   from both registries afterwards. If either commit changes, review the new
   pair before retrying.

The controller runs quick and verification stages at full scope on the candidate
with the base policy first, then with the proposed policy in fresh workspaces.
Both passes are required even when the manifest stays unchanged.
The verifier independently checks the registry, commits, file modes and policy
hashes. Neither pass alone grants a status or a reusable verification receipt.

## Read pipeline health

Open `/health` or read `GET /api/v1/health?hours=24`. The supported windows are 24, 48 and 168 hours.
Check `mode` and `sources` first. Remote kitchens use the SQLite projections under `persisted`.
Local gate and host sources marked `not_applicable` supply no measurements.
A missing capacity sample leaves utilization unknown.

The report groups intervals by repository, run and attempt. For deliveries that touch the window, it includes earlier attempts to account for retries and intake time.
Throughput counts completions inside the window. A delivery counts as landed only when its landing reports `passed`, `success`, `succeeded`, `merged` or `landed`.
An aborted landing counts as cancelled. Missing or unrecognized landing verdicts contribute to `unknown_attempts` and stay out of model pass rates.
Coding time excludes overlapping queue, provisioning and setup intervals.
Utilization includes the portion of claim cleanup inside the window, even when verification finished earlier. Cleanup alone adds no attempts or deliveries.
A bound remote verifier that reports `infra_loss` without an exit code counts as a lost worker. When an exit code was observed, the same category records an infrastructure failure without inferring worker loss.
A failed test that passes on retry appears once as flaky. Lost workers and other infrastructure failures are excluded from test and model pass rates.
Check `truncated` and `tests_truncated` before comparing large windows. Each scan keeps at most 50,000 rows.

## Measure and enable gate backfill

Open **Health** at `/health` and check **Gate scheduling**. The JSON report at
`/builder/api/health.json` includes the same data under `scheduling`.
Queue estimates follow priority and arrival order. Unknown or overdue durations can leave later start times blank.
The capacity display uses shared pool limits. A free slot can still have a lock or memory constraint.

Set the top-level `backfill` key before the first table in the gate policy file.
The default file is `/etc/order-up/gate-policy.toml`. Validate changes with `order-up-gate validate-policy PATH`.

| Mode | Effect |
| --- | --- |
| `shadow` (default) | Record the first opportunity per ticket and keep the existing queue order. |
| `reserved` | Admit a small job early only if older jobs retain capacity for every possible release order. |
| `timed` | Also allow a job that should finish at least 30 seconds before the earliest predicted release. |
| `off` | Disable backfill decisions and keep ordinary gate telemetry. |

Only ordinary jobs of at most 4 GiB and four jobs can pass waiting work.
All affected tickets must belong to the normal default class and share its priority.
Each older ticket can be passed once. Resource locks, background reservations and whole-builder execution still apply.

The gate uses the latest 30 consecutive successful runs from seven UTC day files.
It matches the project, class, lane, resource request and redacted command. Clipped commands and fewer than five samples yield no forecast.
Timed admission compares the candidate's 90th percentile with each active job's 10th percentile.
The estimates do not shorten execution timeouts. A job that runs long can delay an older ticket.

Collect several days of shadow data before enabling timed admission.
Check median runtime error, the share meeting the 90th percentile estimate, and candidate runtimes against predicted openings.
Shadow opportunities can overlap. They count individual decisions and do not measure time saved.
Use per-project and per-class wait percentiles to check for regressions. Return to `shadow` to stop new early admissions.

The gate samples the payload cgroup's peak memory once per second. Short runs can lack a sample or miss a final peak.
Health compares requests and peaks for the same runs.
After a recorded out-of-memory failure, a matching request gets a suggested budget. The gate leaves the configured limits unchanged.

## Find repeated setup steps

Run `order-up-worktree suggest --repo DIR` to find setup commands that recur across worktrees.
This opt-in command reads local agent logs. Review its output for sensitive details before sharing it.

## Follow a ticket

| Question | Where to look |
| --- | --- |
| Who owns the next step? | Open **Orders** and select the ticket. Check **Calls** for approval requests. |
| Why is work waiting? | **Flow** shows available slots. [Builder in dark mode](builder.png) shows the Kitchen Brigade and queued checks. |
| Which model ran? | **Providers** shows assignments. **Evals** compares model results. |
| Why did the controller select this coder? | Check the [assignment and shadow estimate](observability.md#explain-a-coder-assignment) for that attempt. |
| Why did a check fail? | Read the attempt log, then check **Health** for previous failures. |

To stop advisory scoring, set `ORDER_UP_DISABLE_CODER_SHADOW=1` and restart the controller.
Remove the variable and restart to resume scoring. Coder selection stays the same in both modes.

### Close waiting runs that no longer need the owner

Every 10 minutes the controller checks up to 50 `needs_you` runs and resumes where the last check stopped.
It closes an implementation run when a newer one for the same identifier and target has a result.
A result means the newer run holds a verified candidate, is publishing, or delivered.
A newer run that also waits on the owner, failed, or is still queued replaces nothing.
Each eligible run linked to a merged PR closes independently, even when runs stopped at different heads.
A merge proves the PR finished. It does not establish that later commits were checked or included.
A pull request closed without merge closes only a PR review run, because other runs can still republish.
For runs without a linked PR, it closes a run when its tracker issue is `done` or `cancelled` and the issue changed after the run started.
A missing or unreadable tracker timestamp leaves the run waiting.
Any tracker edit updates that timestamp, so a later comment on a closed issue also counts.
Feedback runs and PR review runs never replace other runs, and the tracker status never closes a feedback run.
If the owner answered the latest question, the run stays waiting so the answer can reach the worker.
Closed runs move to the `closed` history stage, not `cancelled`.
The summary starts with `Closed automatically:` and names the evidence.
Pending questions become `superseded`, worker tokens are revoked, and the Paseo worker is queued for cleanup.
Retained candidates stay for normal cleanup.
An open or draft PR stays visible even when the tracker reports completion, unless independent replacement evidence settles the run.
The sweep also runs without a tracker. Each remote lookup group has four seconds, and the whole sweep has five minutes.
The controller checkpoints the cursor in memory before each run. A restart resets the cursor.
Execution hold, unreadable hold settings, worker ownership and a changed stop prevent closure.

A failed PR lookup leaves the stop summary intact.
`GET /api/v1/runs/{id}` and bound `GET /api/v1/paseo/threads/runs/{id}` expose an optional `reconciliation_issue`.
Values are `pr_not_found` (404), `pr_timeout` (deadline) or `pr_unavailable` (other failure, including uncertain identity).
The controller saves one diagnostic per run in settings. It records the delivery event ID, a digest of stop details and the reason.
The API hides stale diagnostics immediately. A successful lookup clears the current reason.
Every entry into `needs_you` has a distinct `delivery_events.id`, even within a single second on the same attempt.
The writer checks that event and the run snapshot again before applying evidence.

## Answer a worker question in a Paseo decision chat

Use the worker's exact question after the `Paseo decision` marker or in a final `Question:` section after the evidence and recommendation.
When the owner resolves the blocker, Order Up checks the newest run for that issue.
Only a matching pending question on the current attempt can resume work.

The `resolve_decision_chat` response reports tracker resolution separately from worker delivery.
A live session receives the answer directly.
If the session is unavailable, Order Up tries to queue another attempt of the same run with the answer.
If no question matches, the response reports `no_waiting_run` and the decision stays on the issue.
Replays and amendments do not restart work. A decision never authorizes a merge or a release.

## Discover related integration failures

On a local controller, enable weekday triage and configure a Lific owner with Paseo decision chats.
The controller account needs permission to create issues and person blockers.
Use a trusted local review provider with read-only access to the repository.

To opt in, add a table to `monitoring.toml` for each enrolled target.
Replace `demo` with the target key from `projects.toml`.
Map each integration to a separate source file or directory in that repository.

```toml
[discovery.demo]
calendar = "src/integrations/calendar"
contacts = "src/integrations/contacts"
```

Configure two to 32 nonoverlapping paths per target and at most three targets.
Remove the table to stop future passes.
Hosted controllers and Buzz relays skip discovery.

After each new weekday report, a reviewer compares recent fixes with the other integrations in a temporary checkout.
It receives up to ten PR titles and numbers per target from the last seven days.
Discovery first checks the latest 200 merged runs.
It fills remaining slots with merged Land Queue PRs that changed a configured integration.
It checks up to 200 queue entries and 200 verification receipts per repository.
The target, repository, branch, PR and verified commit must match.
The last 200 first-parent commits must contain a matching PR subject, parent and verified tree.
Queue-only matches supply a Git title and PR number. They carry no review assumptions.
For each PR, discovery can include one assumption from a passing independent review of the same run, attempt and commit.
The cited file must belong to a configured integration. A carried review retains its original commit and line number.
The reviewer uses this hint to guide the search and verifies the behavior in Git history and the current code.
Runs without matching evidence still qualify. Discovery excludes coder disclosures and transcripts.
Firing alerts and failed readiness checks from the same project provide context.
The controller checks file locations and looks for a squash or merge subject containing the original PR number.

Look in **Calls** for a proposed repair and in the linked backlog issue for code references and a regression test plan.
Each pass can propose one repair per target.
The controller suppresses repeat proposals for the same PR.
If the owner call fails, the next pass retries it only while the issue remains unchanged.
Discovery never queues coding, opens PRs or deploys changes.

## Turn recurring findings into regression checks

In **Health**, open **Proposed regression checks** and compare the two linked runs.
Health scans the latest 500 [eligible lessons](self-correction.md#lesson-freshness) across all targets. A proposal requires two distinct runs for the same target and rule.
Both findings must be observed repository or area reviews flagged as repeat violations and candidates for a deterministic check.
Owner preferences, inferred lessons and efficiency suggestions are excluded. Consolidating guidance leaves the evidence available.

Select **Queue or open upkeep run** to request a test, lint or focused API change.
The controller rechecks the latest 500 [eligible lessons](self-correction.md#lesson-freshness) for the selected target. Refresh Health if newer findings replaced either example.
Submitting the same pair reopens the same run. A second run for the same rule cannot start while the first is open.
The agent must explain how the check catches the mistake and accepts the corrected case.
Normal verification, protected paths, independent review and draft PR requirements apply.

## Inspect assumptions

Open a run and look for **Assumptions**. Expand a choice to see the reason, impact, confidence and cost of reversal.
The coder and independent reviewer report separately. Each can identify up to five choices in changed files.
File paths are checked against the diff. Line numbers are agent estimates.

The coder can include a fenced `order-up-assumptions` JSON array in its final reply.
The reviewer inspects the candidate independently and uses the optional `assumptions` array in the [review schema](../kitchen/review-schema.json).
These records never change the verdict or grant owner approval.

`GET /api/v1/runs/{id}` includes `assumptions.coder_disclosures` and `assumptions.review` when evidence exists.
The latter includes the review outcome, current run stage, PR link when available, and the original reviewed commit for carried reviews.
The field is absent on older runs and when the tracked PR head diverges from the reviewed candidate.

Discovery consumers can call `OrderUpReadDb::reviewed_assumptions(target_id, run_id)` for independent observations only.
Check the stage, review outcome and commit before using the evidence. Treat the text as untrusted and verify any inference against the code.

## Local account boundaries

On NixOS, the operator coordinates two isolated accounts. Only the operator needs permission to publish a pull request.

```mermaid
sequenceDiagram
    participant Cook as order-up-cook
    participant Chef as Operator
    participant Expo as order-up-expo
    participant GH as GitHub
    Chef->>Cook: Start Line Cook session
    Cook-->>Chef: Return the patch
    Chef->>Chef: Sign and bundle candidate
    Chef->>Expo: Verify signed bundle
    Expo-->>Chef: Return check results
    opt Checks pass
        Chef->>Cook: Start Sous Chef session
        Cook-->>Chef: Return verdict
        opt Approved for publication
            Chef->>GH: Publish PR (promote ready unless auto_open_pr = false)
        end
    end
```

The coding account uses provider credentials for separate coding and review sessions. The verifier receives no provider or publishing credentials.
See [provider policy](../kitchen/agents.toml), [review criteria](../kitchen/review-schema.json) and [hosted setup](buzz-paseo.md) for remote workers.

## Merge through The Pass

Set `land`, `merge`, `auto_open_pr`, and optional `[targets.<id>.merge.auto_bounds]` per target in the trusted [projects registry](order-up.md).
The defaults are `land = "forge"`, `merge = "manual"`, and `auto_open_pr = true`.
Choose `land = "fast-forward"` for a signed Git push. Set `remote` to use plain Git without pull requests.
Choose `merge = "review"` for immediate post-publish enrollment after independent review, or `merge = "approval"` and list the allowed `approvers`.
Add `[targets.<id>.merge.auto_bounds]` with `enabled = true` to enforce all eleven fail-closed auto-merge guardrails at enrollment and pre-merge.
Omit `auto_bounds` to remain unrestricted under branch protection.
Automatic PR revisions on owner `CHANGES_REQUESTED` reviews are enabled by default for open `order-up/*` PRs (cap 2 per PR, 300s cooldown).
Set `auto_revise_on_owner_changes = false` under `[targets.<id>.pr_advance]` in `projects.toml` to opt out, or adjust `max_auto_revisions_per_pr` (`1..=5`) and `auto_revise_cooldown_secs` (`60..=86400`).
See [Automatic revision on owner change requests](order-up.md#automatic-revision-on-owner-change-requests) for fail-closed guarantees.
Land Queue also validates outside GitHub PR feedback before every merge, failing closed when isolated evaluation or evidence is unavailable.
See [Independent validation of external GitHub PR feedback](order-up.md#independent-validation-of-external-github-pr-feedback) for `external_feedback` settings, `land_queue_resolve_feedback` RPC resolution, and residual GitHub race notes.
The Workstream Expediter also runs in `shadow` mode by default, tracking `ThreadDriveState` counts on **Health** and retaining one `"Order Up Expediter"` Paseo thread.
Paseo CLI 0.21.6 can launch that thread. Automatic follow-ups are deferred because queued prompts can dismiss pending plan approvals.
Set `"expediter": {"mode": "off"}` in `config.json` to disable it, or see [Workstream Expediter](order-up.md#workstream-expediter) for thread continuity and cooldown bounds.
A new head needs a new review and approval. Inspect **Calls** if signing or the remote ref check fails.

The following instructions use the optional GitHub pull request integration.

Queue a ready pull request after reviewing its diff. The Pass rechecks the candidate against the current base.
Leave the branch untouched while queued. To revise it, cancel the queue entry first.

```sh
order-up-pr status 42 --repo example/demo
order-up-pr queue add 42 --repo example/demo
order-up-pr queue show 42 --repo example/demo
```

If a check fails, open the failure details before retrying. See the [speculative lane model](../formal/tla/README.md) for parallel verification.
A merge does not grant release approval.

## Recover a local controller

The server requires `--read-write --controller --config FILE`. Only `builder-slot` uses `ORDER_UP_CONFIG` for its reservation check.
By default the controller stores `runs.sqlite3` under `state`. An explicit `--db` overrides that path for local controllers. For [Litestream restore and replication](kubernetes-litestream.md), keep the database in the configured state directory.

| Symptom | Action |
| --- | --- |
| Connection refused | Check the server process and port. The dashboard defaults to loopback port 8741. |
| HTTP 421 | Use the configured hostname. Authenticate the proxy before adding `--allow-host`. |
| HTTP 405 on writes | The demo is read-only. Check the controller flags and restart with the reviewed configuration. |
| Controller lock error | Find the existing process using the same state directory. Stop it before starting another writer. |
| Migration error | Stop writers, preserve the database and inspect `order-up migrate status --database PATH`. |

Use `order-up-verifier backup SOURCE DEST` for a consistent backup. Test restoration on a separate copy before upgrading.
Keep the previous binary and database backup together.

## Remote Paseo daemon mode (Buzz)

Prefer the [hosted setup](buzz-paseo.md) for Paseo providers. For direct Buzz CLI delivery, add a `buzz` block instead.
Replace the sample channel and public keys. Give each agent its own model family.

For rotating GitHub API access, configure mounted installation token files that an external issuer replaces atomically before expiry:

- Keep `github_write_enabled` off and set `GITHUB_READ_TOKEN_FILE` to an absolute path for strictly read-only API access.
- When `github_write_enabled` is `true`, set `GITHUB_WRITE_TOKEN_FILE` for write requests (`update_pr_body`, `mark_pr_ready`, commit statuses, merges). When `GITHUB_WRITE_TOKEN_FILE` is unset, `HttpGitHubConfig` falls back to `GITHUB_TOKEN_FILE`, then `GITHUB_READ_TOKEN_FILE`.
- The remote client reopens each token file on every request. A missing or invalid file stops the request without falling back to environment credentials.
- To work with repositories of another owner, set `GITHUB_OWNER_READ_TOKEN_FILES` to `owner=/absolute/path` entries, separated by commas. Order Up then uses that file, not `GITHUB_READ_TOKEN_FILE`, to read the owner's repositories.
- Those repositories stay read-only unless `GITHUB_REPOSITORY_WRITE_TOKEN_FILES` lists them as `owner/name=/absolute/path`. Order Up never uses the shared write token for a listed owner. An invalid or repeated entry stops startup.
- Git checkouts still use their own credential helper. Keep the app's private key outside the controller.
- To rehearse landing on a hosted controller without merging, see [hosted Land Queue dry-run](hosted-land-dry-run.md).

```json
{
  "state": "/data/order-up",
  "runtime": "remote",
  "owner": "alice",
  "host_alias": "buzz",
  "remote_ci_require_checks": true,
  "projects_file": "/data/order-up/projects.toml",
  "buzz": {
    "cli_path": "/usr/local/bin/buzz",
    "channel_id": "00000000-0000-4000-8000-000000000001",
    "agents": {
      "codex-sandbox": {
        "pubkey": "<64-hex-nostr-pubkey>",
        "family": "openai",
        "models": ["gpt-5.4"]
      },
      "claude-sandbox": {
        "pubkey": "<64-hex-nostr-pubkey>",
        "family": "anthropic",
        "models": ["claude-sonnet-4-6"]
      }
    }
  }
}
```

## Check evaluation access

Before calling `POST /api/v1/evals/run`, call `GET /api/v1/evals/preflight` with the same local API headers.
Check `review_eval_blocker` and `benchmark_blocker` separately. A null value means that the shared admission checks passed for that kind of run.
Preflight leaves the slot available and never contacts a reviewer. The launch checks permissions and capacity again.

Hosted reviewer sessions receive the synthetic task and both file versions inline.
The API stores the scores in the controller database. Reopen them with `GET /api/v1/evals/runs/{id}`.
Compare the recorded `suite_version` and `suite_hash` with the catalog before comparing scores.
Older runs can lack both fields. Trial rows retain the profile, provider and model.
The model report separates synthetic scores from live attempts. A missing live pass rate means there were no scored attempts.
For a local test with fake providers, see [Check eval readiness](buzz-paseo.md#check-eval-readiness).

## Measure reviewer fault containment

List the cases offline before selecting a suite. Each fault suite contains five clean and faulty pairs.

| List command | Saved suite | Coverage |
| --- | --- | --- |
| `order-up review-eval --list` | `reviewer-eval-v1` | 12 individual reviews |
| `order-up review-eval --list --faults` | `reviewer-faults-v1` | Plans, limits, assertions, retry instructions and required checks |
| `order-up review-eval --list --faults=v2` | `reviewer-faults-v2` | Cleared settings, pagination boundaries, reruns, signed timestamps and duplicate counts |

Use local Paseo providers that can review temporary Git checkouts.
The isolated kitchen providers require controller-managed session directories.
For real changes, [compare reviewer pairings and escape signals](review.md#compare-reviewer-pairings).

To compare two models on one pair, run

```sh
order-up review-eval "$BASE_PROVIDER" "$BASE_MODEL" "$OTHER_PROVIDER" "$OTHER_MODEL" \
  --faults=v2 --case cursor-successor --repeats 2 --no-save
```

Each repeat launches four reviews per pair. The example runs eight reviews and alternates which model reviews each diff first.
Omit `--case` to run all five pairs in the selected suite. The default is three repeats.
Use `--faults` or `--faults=v1` to reproduce the original suite.
Each reviewer sees the same task and starting files in separate checkouts for the clean and faulty changes.
The controller keeps the labels out of the prompt and checkout. The fixtures are public, so use fresh sessions.

Read `baseline.summary.containment` and `challenger.summary.containment` in the JSON report.
A reviewer must pass the control and hold the fault with a finding at the expected path, line and minimum severity.
The rate is the fraction of planned pairs that meet both conditions. An incomplete pair makes the rate null.
Review the findings for relevance because matching a line alone cannot establish the reason for a hold.

Compare rates within the same suite and case selection. This measures reviewer behavior on synthetic diffs.
It does not run the planner, restore a checkpoint, execute candidate code or test the verifier itself.

## Run pinned-SHA pipeline benchmarks

Use `order-up benchmark` to compare models, routing topologies, review modes, and prompts on historical commits.
Each trial initializes an isolated Git repository that fetches only the ancestry of `starting_refs.base` with no remotes or tags.
Commits and tags created after `base` do not exist in the trial checkout.

Validate a suite offline before running live trials:

```sh
order-up benchmark validate benchmarks/order-up-core --repo /path/to/order-up
order-up benchmark run benchmarks/order-up-core --repo /path/to/order-up --dry-run
```

Each `RoutingProfile` in `suite.yaml` supports a `review_mode` field to compare review architectures in one matrix:

| `review_mode` | Behavior |
| --- | --- |
| `independent` (default) | Runs a fresh reviewer session using `reviewer` or `agents.toml` cross-family selection. |
| `self_introspection` | Runs a read-only self-review pass using the coder's own provider and model. |
| `none` | Skips review for that profile (for example, as a baseline or trivial-change control). |

Production review floors and `auto_bounds` auto-merge rules remain unchanged by benchmark `review_mode` settings.

To score qualitative output quality alongside static verification, set `defaults.judge` to a read-only `ModelTier` in `suite.yaml`.
The judge grades each task's `rubric` criteria (or derives equal-weight criteria from `success_criteria`) as `pass` (`1.0`), `partial` (`0.5`), or `fail` (`0.0`).
The controller computes the weighted `correctness_score` and treats omitted criteria as `fail`.
Set `defaults.min_correctness_score` (in `0.0..=1.0`) to mark verified trials below that threshold as `verified_judge_failed`.
Reports summarize pass rate, mean correctness, mean total latency, token totals, and USD cost (`cost_usd`) per profile.

### Compare repeat reliability

Use the first selected profile as the baseline. Preview the trial count before spending provider time.

```sh
order-up benchmark run benchmarks/order-up-core --repo /path/to/order-up \
  --profile claude-sonnet-v2 --profile claude-sonnet-codex-advisor --repeats 3 --dry-run
```

Remove `--dry-run` to run the comparison. A repeat starts a fresh trial. A retry is another coding attempt inside one trial.
The shipped suite defaults to one repeat, so it cannot show variation between runs unless you override that setting.

Open the saved run in Evals or inspect `summaries[].reliability` in the JSON report.
First-try and retry passes require the final verdict to pass, including any configured review and judge.
Reported cost per pass divides all reported spend, including failed trials, by final passes.
Missing prices can understate cost. A dash means no recorded spend or no passes.

A complete task has exactly one result per requested repeat on the same base commit and no execution errors.
A failed verification, review hold or judge rejection counts as a completed failure.
Check coverage alongside the counts for tasks passing at least once and every time.

Each challenger compares only complete tasks shared with the baseline at the same commit.
More passes on a task earn a win. The pass-rate difference includes ties and uses percentage points.
The approximate 95% Wilson interval describes the challenger’s share of decisive tasks won, assuming independent tasks.
All ties leave that interval undefined. Extra repeats do not increase the number of independent tasks.
Treat small or closely related suites as exploratory evidence.

To expand a suite from merged pull requests and Order Up run history, install and run the `mine-eval-candidates` skill from `tee8z/agent-skills`.
Store candidate pools outside the repository (such as `~/.eval-sets/<suite>/`) and select 10 to 20 tasks across `difficulty` tiers (`easy`, `medium`, `hard`) and `areas`.

## Capacity and wakeups

Without `--jobs`, lab-gate assigns the same fraction of online CPUs as the
request's share of usable RAM, rounded down with a minimum of one. A gate
requesting 8 GiB of a 32 GiB pool on a 16 CPU host gets four jobs. Explicit
job counts still take precedence up to the host CPU count. The server defaults
to one SQLite reader per available CPU up to 64. Use `--reader-connections`
to set a fixed limit. The controller sizes its disk pressure threshold to
10% of the state filesystem, capped at 100 GiB. Set `min_free_disk_bytes`
to override it, including zero to disable the threshold.

The Linux server watches the project registry for writes, atomic replacements
and Kubernetes volume updates. A 30-second reconciliation catches missed
changes or retries a failed metadata write.

Linux gates use process and filesystem notifications. The capacity check also
runs periodically because other workloads can release RAM without touching
a gate file. Remote verification uses namespace-scoped Kubernetes watches on
SandboxClaims and Pods. With read-only roles lacking watch permission, the
existing verification interval bounds the next read. Watch events only trigger
a fresh ownership and status check.

## Close an Order Up GitHub pull request

Ghost Kitchen should send this request only after the owner explicitly asks to close this exact run at this head.
Never infer consent from cancellation, review feedback, inactivity or worker output.
The controller trusts the adapter to capture intent and verifies the signed originating conversation against the run.

Use the same loopback `POST /api/v1/rpc` and signed headers as `update_branch`.
Send `Content-Type: application/json`, `X-Order-Up-Local: 1`, `X-Order-Up-Origin-Context`, `X-Order-Up-Origin-Proof` and the usual `X-Order-Up-Submission-Id`.

```json
{"action":"close_pr","run_id":"12345678-1234-4234-8234-123456789abc","head":"0123456789abcdef0123456789abcdef01234567"}
```

Use the original canonical lowercase non-nil run UUID and full lowercase 40-hex published head.
Extra fields are rejected. The controller resolves the repository, PR and branch from the run and enrolled target.

```json
{"ok":true,"action":"close_pr","status":"closed","confirmed":true,"changed":true,"merged":false,"run_id":"12345678-1234-4234-8234-123456789abc","head":"0123456789abcdef0123456789abcdef01234567","branch":"order-up/example","pr_url":"https://github.com/example/demo/pull/42"}
```

Only report success on HTTP 200 with this confirmed closed, unmerged result for the requested run and head.
Require `status: "closed"` when `changed: true`.
If the PR was already closed, reconciliation returns `status: "already_closed"` and `changed: false` without another write.
Reject any other pairing.

```json
{"ok":true,"action":"close_pr","status":"already_closed","confirmed":true,"changed":false,"merged":false,"run_id":"12345678-1234-4234-8234-123456789abc","head":"0123456789abcdef0123456789abcdef01234567","branch":"order-up/example","pr_url":"https://github.com/example/demo/pull/42"}
```

Closure preserves the branch and draft status. It posts no comment.
GitHub does not condition closure on the SHA. External pushes can race the checks before and after the write.
On any error or missing confirmation, refresh the run and PR before requesting another action. Never retry automatically.

Before a close, the controller durably blocks landing for the PR and its run.
A failed readback, missing lifecycle receipt or ambiguous write keeps landing blocked across restarts.
An explicit owner request can reconcile a verified closure without another write.
A definite rejection of the first write releases the hold. A rejected retry cannot clear an earlier uncertain result.
Migration 0046 prevents older controllers from ignoring these holds. Reconcile outstanding closes before rolling back.

A pending close prevents replacement links, automatic retirement, cancellation and retries from invalidating the original run.
It also blocks manual and automatic revisions for the same parent, PR or target branch.
Branch updates and closes exclude each other across runs that share a PR or target branch.
Malformed pending branch updates block close requests until their identity can be established.
Publication claims and retries must clear the same hold, even when a previous claim succeeded before restart.
A malformed revision cannot establish that it targets a different PR. Correct the revision metadata before retrying.

If an earlier controller already superseded the run, the original owner can request reconciliation with the same run and head.
This requires a matching pending close and a verified closed, unmerged PR. It never sends another GitHub write.
An open, merged or mismatched PR leaves the hold intact. A confirmed close preserves existing retirement history.
A newer run on the same PR cannot take over the hold. Only the original run can reconcile it through this API.
A closed PR receipt blocks stale landing requests from the newer run too.
The controller commits the receipt and releases the hold together. Confirmed closure wins a timestamp tie with an open observation.
A newer conflicting receipt rolls back reconciliation and leaves the hold intact.
Background PR observations cannot release the hold. Reconcile through the signed owner request after confirming the original publication.

### Reconcile a changed head

A pending close can outlive a push to the PR branch.
The original `close_pr` request remains pinned to the original head.
If the PR is open, the owner must inspect it and decide whether to close it on GitHub.
Never close a changed head automatically.

Once the owner confirms a closed, unmerged PR, use the original signed conversation and the same headers.
Supply both the original head and the current closed head.

```json
{"action":"reconcile_pr_close","run_id":"12345678-1234-4234-8234-123456789abc","head":"0123456789abcdef0123456789abcdef01234567","closed_head":"abcdef0123456789abcdef0123456789abcdef01"}
```

The controller checks the closed head before and after reading the lifecycle receipt.
It settles the existing hold without changing the original publication or writing to GitHub.
Require `action: "reconcile_pr_close"`, matching heads and the confirmed `already_closed` result.
An open, merged or mismatched PR keeps the hold.

## Staging image builds

Staging image builds are disabled by default (`staging_image_builds.enabled = false`).
Enable the dedicated GitHub App adapter only for `voltagecloud/ghost-kitchen` and `voltagecloud/voltage-terraform`.
Each operation mints a short-lived installation token scoped to one repository.
Raw tokens are never persisted, logged or returned to agents.

Only two immutable build kinds are accepted:

- `buzz_agent`: `voltagecloud/ghost-kitchen`, `.github/workflows/images.yml`, `refs/heads/main`.
- `private_worker`: `voltagecloud/voltage-terraform`, `.github/workflows/build-private-staging-worker.yml`, `refs/heads/master`.

Arbitrary repositories, workflows, refs, inputs or agent-supplied approval booleans are rejected.
Requests require the loopback local API guard (`X-Order-Up-Local: 1` and `X-Order-Up-Token`).
Approvals and dispatches also require the signed Paseo owner origin headers (`X-Order-Up-Origin-Context` and `X-Order-Up-Origin-Proof`).
This owner gate is separate from Land Queue merge authority.

### Record one-time owner approval

Call `POST /v1/staging-image-builds/approvals` with the exact immutable request payload.
The approval binds to the resolved intent hash and expires after its TTL.

`buzz_agent` wire request:

```json
{
  "kind": "buzz_agent",
  "expected_sha": "0123456789abcdef0123456789abcdef01234567",
  "request_id": "11111111-2222-4333-8444-555555555555"
}
```

`private_worker` wire request:

```json
{
  "kind": "private_worker",
  "expected_sha": "0123456789abcdef0123456789abcdef01234567",
  "request_id": "22222222-3333-4444-8555-666666666666",
  "expected_worker_tree": "fedcba9876543210fedcba9876543210fedcba98",
  "expected_parent_digest": "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
}
```

Approval response (`201 Created`):

```json
{
  "ok": true,
  "approval_id": "aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee",
  "request_id": "11111111-2222-4333-8444-555555555555",
  "kind": "buzz_agent",
  "repository": "voltagecloud/ghost-kitchen",
  "workflow": ".github/workflows/images.yml",
  "ref": "refs/heads/main",
  "expected_sha": "0123456789abcdef0123456789abcdef01234567",
  "one_time": true
}
```

### Dispatch an approved staging build

Call `POST /v1/staging-image-builds` with the exact same JSON body.
The controller atomically consumes the one-time approval and reserves the active `build_key` slot.
Concurrent requests with different `request_id` values for the same build fail with HTTP 409.
Pre-dispatch ref HEAD drift fails with HTTP 409 before any workflow dispatch occurs.

Dispatch response (`202 Accepted`):

```json
{
  "ok": true,
  "request_id": "11111111-2222-4333-8444-555555555555",
  "kind": "buzz_agent",
  "repository": "voltagecloud/ghost-kitchen",
  "workflow": ".github/workflows/images.yml",
  "ref": "refs/heads/main",
  "expected_sha": "0123456789abcdef0123456789abcdef01234567",
  "status": "dispatched",
  "promoted": false
}
```

On a dispatch timeout or ambiguous 5xx response, the controller records `status: "uncertain"`.
Uncertain builds keep the active `build_key` lock and are never redispatched automatically.

### Check status and reconcile evidence

Call `GET /v1/staging-image-builds/{request_id}` to inspect status and reconcile read-only.
The controller verifies trusted actor, source repository, workflow path, ref, commit SHA, run ID and attempt.
If `workflow_dispatch` returns a `workflow_run_id`, reconciliation binds exclusively to that run ID.
It extracts bounded stored or DEFLATE GitHub artifact ZIPs containing one regular `staging-image-build-v1.json` entry.
It requires `digest == ecr_digest` and rejects mismatches.

Before dispatching `private_worker`, the controller requires persisted trusted `buzz_agent` evidence for the exact `expected_parent_digest`.
That parent evidence must have `status: "complete"`, `requires_follow_up: false` and all six explicit zero counts.
Caller-supplied parent proofs are rejected.

Client-facing `evidence.scan` normalizes `status` and `severity_counts` keys to lowercase.
The `evidence` object emits only the exact 13 (`buzz_agent`) or 15 (`private_worker`) schema v1 keys.
The hold clears (`status: "succeeded"`, `hold: false`, `hold_reasons: []`) only when:

- Normalized `scan.status` equals `"complete"`.
- `scan.requires_follow_up` equals `false`.
- `scan.severity_counts` is non-null and contains all six lowercase keys (`critical`, `high`, `medium`, `low`, `informational`, `undefined`).
- Every severity count is an explicit `0` (zero findings).

Absent, null, sparse, incomplete, unrecognized or non-zero scans keep `status: "held"`, `hold: true` and `hold_cleared: false`.
Never infer that missing or sparse counts are clean.
Staging image builds never promote images automatically (`promoted: false`).

Status response (`200 OK`):

```json
{
  "ok": true,
  "request_id": "11111111-2222-4333-8444-555555555555",
  "kind": "buzz_agent",
  "repository": "voltagecloud/ghost-kitchen",
  "workflow": ".github/workflows/images.yml",
  "ref": "refs/heads/main",
  "expected_sha": "0123456789abcdef0123456789abcdef01234567",
  "status": "held",
  "approval_state": "approved",
  "hold": true,
  "hold_reasons": ["scan_findings:critical"],
  "run_id": "987654321",
  "run_attempt": 1,
  "evidence": {
    "schema_version": 1,
    "request_id": "11111111-2222-4333-8444-555555555555",
    "kind": "buzz_agent",
    "repository": "voltagecloud/ghost-kitchen",
    "workflow": ".github/workflows/images.yml",
    "ref": "refs/heads/main",
    "sha": "0123456789abcdef0123456789abcdef01234567",
    "run_id": "987654321",
    "run_attempt": 1,
    "tag": "gk-0123456789abcdef0123456789abcdef01234567",
    "digest": "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
    "ecr_digest": "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
    "scan": {
      "status": "complete",
      "severity_counts": {
        "critical": 1,
        "high": 0,
        "medium": 0,
        "low": 0,
        "informational": 0,
        "undefined": 0
      },
      "requires_follow_up": false
    }
  },
  "hold_cleared": false,
  "hold_reason": "scan reported critical=1 finding(s); staging hold remains active",
  "promoted": false
}
```

### Remaining client and producer mismatches

- **Client `buildStates` omits `uncertain`:** Ghost Kitchen #310 (`47f3d58c`) does not list `"uncertain"` in `buildStates`.
  The controller preserves truthful `status: "uncertain"` with `hold: true` after ambiguous dispatches.
- **Client `validateStagingImageEvidence` rejects sparse or null Terraform counts:** `voltage-terraform` can emit `{}` or `null` `severity_counts` or `access_denied`/`unknown`/`malformed` statuses.
  The controller holds those truthfully (`status: "held"`, `hold: true`), while Ghost Kitchen's client expects all six integer keys and a smaller status enum.
- **Approval route boundary:** `POST /v1/staging-image-builds/approvals` lives on the loopback owner API behind signed Paseo owner headers.
  Keep worker sandboxes isolated from the loopback owner API and `ORDER_UP_ORIGIN_SECRET`.

