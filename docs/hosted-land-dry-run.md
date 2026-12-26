# Exercise hosted landing in dry-run

Use this page to prove a hosted (remote or Kubernetes) controller can walk the Land Queue without merging anything. Dry-run is a write guard. It grants no merge authority.

## What dry-run does

Set `land_dry_run` to `true` in the controller configuration. It defaults to `false`, and a controller without the setting behaves exactly as before. The local builder never sets it.

```json
{
  "runtime": "remote",
  "github_write_enabled": false,
  "land_dry_run": true
}
```

With the setting on, the Land Queue talks to GitHub through a guard. Reads pass through. Writes are suppressed and logged as `order-up land dry-run` events.

| Operation | Dry-run result |
| --- | --- |
| Inspect PR, list checks, read reviews | Passes through to GitHub. |
| Commit status, PR comment, `update_pr_body` | Suppressed and recorded. Reports success. |
| PR creation, retargeting a PR base, `mark_pr_ready` | Suppressed, recorded, and refused with `DRY_RUN_SIMULATED`. |
| Merge | Checked, recorded at most once, then always refused. |

### Shadow-testing `[targets.<id>.merge.auto_bounds]`

`land_dry_run` wraps only the Land Queue's GitHub client (`DryRunGitHub`).
It works with immediate post-publish Land Queue auto-enrollment (`merge = "review"`) and per-repo `[targets.<id>.merge.auto_bounds]`.
Configure a target such as `backend` with `[targets.backend.merge.auto_bounds]` enabled in `projects.toml` (see [Ready-to-copy target examples](order-up.md#ready-to-copy-target-examples)) alongside `"land_dry_run": true` in `config.json`.
The controller evaluates all eleven fail-closed bounds at enrollment and before `merge_pr` (`verify_land_policy_for_merge`).
It records the structured human-merge reason for non-qualifying PRs and logs `SimulatedLanding` for qualifying PRs without merging.
Keep `"github_write_enabled": false` for a strictly read-only proof.
Set `"github_write_enabled": true` only if you want `step_publish` to promote drafts to Open while `DryRunGitHub` still blocks every Land Queue merge.

A merge is checked against what GitHub would enforce. It is refused when any
of these hold:

- The PR is closed or draft.
- The head differs from the verified commit.
- The base is behind or conflicting.
- The review decision is not `APPROVED`.
- Another landing holds the repository lock.

A merge that passes every check is the one simulated landing. The guard records it, then returns `DRY_RUN_SIMULATED ... nothing was merged`. The queue dequeues the entry with `MERGE_FAILED: DRY_RUN_SIMULATED ...`. It never records `Merged`, so the database does not claim a merge that did not happen. A second merge in the same process is refused because the budget is one.

The guard covers GitHub API writes. It does not stop `git push` from a checkout. Keep the hosted Git credential read-only so a push fails closed. Leave `github_write_enabled` off and keep Fleet out of this proof.

## Run it

1. Confirm the effective settings: `runtime` is `remote`, `github_write_enabled` is `false` and `land_dry_run` is `true`. Do this before queueing anything.
2. Use a throwaway PR in an enrolled test repository. Approve it and let required checks pass.
3. Queue it with `land_queue_add`.
4. Read the entry. Expect `dequeued` with a reason that starts `MERGE_FAILED: DRY_RUN_SIMULATED`. Confirm on GitHub that the PR is still open and has no new statuses or comments from the controller.
5. Count `order-up land dry-run` log lines with `SimulatedLanding`. There must be exactly one.

To test the refusals, repeat with a PR that has no approval, a moved head, or a base that moved ahead. The reason names the refusal and nothing is simulated.

## Recover

| Failure | Dry-run signal | Recovery |
| --- | --- | --- |
| Stale base | `Refused ... StaleBase`; entry dequeued. | Rebase the PR on the base branch, wait for checks, queue again. |
| Stale head | `Refused ... StaleHead`; the queue also reports new commits after queueing. | Stop pushing to a queued PR. Queue again after the push. |
| Missing approval | `Refused ... MissingApproval`. | Get the required approval on the current head, queue again. |
| Lock contention | `Refused ... LockHeld`. Does not use the landing budget. | Wait for the other landing. Queue again. Never delete a lock by hand. |
| Lost response | `SimulatedLanding` with `response_lost`; retryable error. | In a real run this means the merge may have happened. Check the PR state on GitHub first. If merged, do nothing; the dequeued-entry reconcile records it. If open, queue again. |
| Restart mid-landing | Entry left in `rebasing`, `verifying` or `merging`. | No action. The next tick checks GitHub. A merged PR is recorded as merged. Otherwise the entry returns to `queued` with `Recovered interrupted landing attempt; retrying.` The in-memory budget resets, so one more simulated landing is possible. |

For a database restore after pod loss, see [restore and replication](kubernetes-litestream.md).

## Decisions that stay separate

Passing this dry-run does not enable merging. These stay separate owner decisions, each made explicitly and on its own record:

- Turning on automatic merging for hosted controllers, which means `github_write_enabled` and a hosted merge policy.
- Release and deployment controls, which are independent of landing. A landed commit is not a release.
- Enrolling hosted controllers in Fleet.

The local Land Queue on the builder keeps its own merge policy. GitHub's native auto-merge setting is a third, separate control. This change alters none of them.
