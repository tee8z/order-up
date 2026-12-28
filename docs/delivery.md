# Follow a change through delivery

A pull request (PR), a merge, and a deployment are separate events.
Use the run to inspect coding and review, the merge queue to follow integration, and rollout records to identify a deployed revision.

## From ticket to pull request

The controller assigns the task, coordinates [verification](verification.md), and requests [independent review](review.md).
Event-driven `tokio::sync::Notify` wakeups on RPCs and `StepSupervisor` worker completions dispatch each transition immediately instead of waiting for `tick_seconds`.
Under `[recon_policy]` in `agents.toml`, small first-attempt runs skip pre-coding recon by default (`run_on_small_first_attempt = false`, `min_first_attempt_instructions_chars = 600`); retries and larger tasks still run recon.
If the reviewer asks for changes, the coder gets another attempt within the configured limits.
If the run needs a decision, open **Calls**.

| Setup | Verification, review, and publication |
| --- | --- |
| [Local builder](architecture.md#local-builder) | Runs local checks, then independent review. With `auto_open_pr = true` (default), the controller publishes evidence and promotes the PR to Open (`pr_open`). |
| [Hosted Buzz agents](buzz-paseo.md) | The coding sandbox pushes a branch and opens a draft PR. In `ForgeCi` mode, Order Up polls GitHub checks (10s grace, 3s to 10s backoff) and runs cross-family review in parallel on the exact immutable `head` SHA, cancelling the sibling task if either fails. |

When `auto_open_pr` and GitHub writes are enabled, passing runs update PR evidence with `update_pr_body`.
The controller then promotes drafts via `mark_pr_ready`, guarded by `OPEN` state and exact `expected_head_sha`.
Set `auto_open_pr = false` on a target to keep the legacy manual `stage = "ready"` pause and draft-only publication.

## Verify and merge through The Pass

The target's [landing policy](order-up.md) controls admission and publication.
With `merge = "manual"`, a person queues the change.
With `merge = "review"`, the controller immediately enrolls newly opened PRs into the Land Queue after publication (`auto_enroll_open_pr`).
With `merge = "approval"`, an enrolled person or agent must also approve that head.
When `[targets.<id>.merge.auto_bounds]` has `enabled = true`, the controller enforces all eleven fail-closed bounds at enrollment and before `merge_pr` (`verify_land_policy_for_merge`).
When `[targets.<id>.merge.risk_gate]` uses `mode = "observe"`, a separate read-only agent records a five-axis risk breakdown and rollback comment without blocking merge.
When `risk_gate` uses `mode = "enforce"`, only eligible low-risk PRs auto-merge; all others fail closed at enrollment and before `merge_pr`.
Non-qualifying PRs stay Open for human merge with a structured reason.
When `auto_bounds` and `risk_gate` are omitted or off, `merge = "review"` targets remain unrestricted under Land Queue verification and GitHub branch protection.
The default `land = "forge"` uses the forge merge API. With `fast-forward`, Git pushes the exact verified signed candidate.
If the target advances, The Pass rebuilds and rechecks the candidate. An explicit Git remote allows delivery without a PR.

For a reviewed PR, [queue it through The Pass](operations.md#merge-through-the-pass) when you intend to merge.
For verification alone, use the [local PR gate](operations.md#replace-github-actions-with-a-local-pr-gate).

Use these read-only commands to follow an example PR. Replace the repository and number.

```sh
order-up-pr status 42 --repo example/demo
order-up-pr queue show 42 --repo example/demo
order-up-pr receipts 42 --repo example/demo
```

Compare the queued head, the rebased candidate and the verification receipt.
The queue can reuse a passing receipt when the Git tree and verification policy match.
If the base changes, the queue must establish that the receipt still applies.
To revise a queued branch, cancel the entry before pushing another commit.

If a controller-owned PR has a textual conflict during rebase, The Pass dequeues it so other PRs can proceed.
The controller can retry without counting a strike.
`land_conflict_recoveries` defaults to one attempt per PR. Set it to zero to disable recovery or two to allow a second attempt.

Recovery skips protected paths. It applies the PR diff to the latest base and includes prior review findings and assumptions.
The controller requires full verification and a fresh independent review.
It pushes with `--force-with-lease` before requeuing the PR.

## How parallel verification works

The controller defaults to one lane per repository.
On builders with capacity, `land_speculative_lanes` can enable two to eight lanes.
For three queued changes, the queue can check these candidates concurrently.

| Lane | Candidate |
| --- | --- |
| 1 | Current base plus A |
| 2 | Current base plus A and B |
| 3 | Current base plus A, B and C |

Merges still follow queue order.
If B drops out, the result for A + B + C cannot establish that A + C passes.
The queue checks the new combination against available receipts.
The [formal queue model](../formal/tla/README.md) describes the assumptions behind this behavior.

## Interpret a forecast

When a forecast is available in Paseo, select **View forecasts**.
Read the endpoint, prediction time and comparable group together.
The typical estimate is the 50th percentile of remaining time. The upper estimate is the 80th percentile.

For example, a 20-minute typical estimate made at noon points to 12:20.
It does not restart each time you open the panel. Check how many comparable runs finished and how many remain unresolved.
A missing estimate gives no completion time.

## Confirm deployment separately

When [rollout receipts](../crates/order-up-controller/src/rollout_receipts.rs) are configured, compare the observed revision with the merged change for the intended environment.
If the receipt is missing, check the deployment system before reporting success.
Production releases require separate human approval.
