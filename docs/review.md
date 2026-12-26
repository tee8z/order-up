# Review an agent's change

A passing test proves only what the test covers. A reviewer can still ask whether a retry duplicates data or a migration loses existing rows.
Order Up assigns the primary review to a different model family from the coder.

## Inspect the decision

1. Open the run and compare the diff with the task and [verification evidence](verification.md).
2. Expand **Assumptions**. Compare the coder's disclosures with the reviewer's independent observations.
3. Check the impact and cost of reversing each choice. If the choice needs an owner decision, open **Calls**.

For example, a coder might assume that exports expire after seven days.
The reviewer can flag the risk to users who download monthly reports, even when the tests pass.
[Assumption records](operations.md#inspect-assumptions) explain choices. They grant no approval and do not change the verdict.
When `[targets.<id>.merge.auto_bounds]` is enabled, `block_irreversible_assumptions` (default `true`) keeps any PR with an `irreversible` coder or reviewer assumption open for human merge and lists it under **Limitations**.

## Add specialist reviews

Specialist review is off by default. To enable it, merge this fragment into the [controller configuration](../README.md#configuring-it).
Additional sessions can incur model costs.

```json
{
  "review_fanout": {
    "enabled": true,
    "min_changed_files": 3,
    "max_specialists": 3
  }
}
```

With these settings, a change must touch at least three distinct files to qualify.
The [router](../crates/order-up-controller/src/review_fanout.rs) selects up to three specialists by path. A change can match none.

| Specialist | Example question |
| --- | --- |
| Security | Does the new endpoint enforce the repository access policy? |
| Migrations | Can the migration preserve existing rows with missing values? |
| Concurrency | Can two workers claim the same job after a restart? |
| Test integrity | Did the patch weaken an assertion to make a test pass? |

Specialists inspect their assigned files in parallel. The controller combines findings with the primary review and removes duplicates.
A blocker escalates the decision. A specialist can request changes even when the primary reviewer passed the patch.
Check for specialist errors before assuming every requested review completed.

## Compare reviewers

Use [paired fault evaluations](operations.md#measure-reviewer-fault-containment) to compare providers on the same tasks.
Each pair contains a correct change and a change with a known fault.
The reviewer must accept the control and flag the fault at the expected location and severity.
Rejecting every change would fail the control.

Inspect the finding itself. A matching line number alone cannot tell you whether the reviewer understood the defect.

## Compare reviewer pairings

The reviewer lists findings and evaluates test integrity and scope before returning a verdict.
The controller still checks each verdict and can escalate a reported pass.

Use a review floor in `agents.toml` to request a second independent session.

```toml
[[floors]]
targets = ["example"]
second_opinion = true
below_other_provider = "mixed"

[pairing]
followup_days = 14
minimum_runs = 20
```

The default `two-fresh-reviews` adds a second fresh session when the primary review falls below cross-family independence.
With `mixed`, Order Up asks the coder's model and another model to review the same change independently.
If only one model qualifies, it gets two fresh sessions. Both reviews must pass.
The primary reviewer keeps any explicit pin. Neither session receives the other's findings.
After a clean rebase, Order Up checks each required assignment against the current policy before reusing a review.
A single review from before you enabled `mixed` cannot satisfy the new policy.

Prometheus includes target, coder provider and model, reviewer provider and model, role and independence on these counters.

| Counter | What it counts |
| --- | --- |
| `kitchen_review_pairing_verdicts_total` | Each reviewer's effective verdict before combining opinions and specialist results |
| `kitchen_review_findings_total` | Findings by severity |
| `kitchen_review_overlap_total` | Matches under the second reviewer's labels, grouped by `first_only`, `second_only` and `both` |
| `kitchen_review_escapes_total` and its alias `factory_review_escapes_total` | Published runs with each later signal |

Overlap uses exact file paths. Sort locations by line number and pair the earliest unmatched lines within three lines of each other, inclusive.
Each finding can match once. A location match does not prove that the reviewers found the same defect.

A signal counts once per run and source, even after a restart. Both reviewers share attribution for the change.

| Signal | Evidence |
| --- | --- |
| `owner` | The owner requests changes or posts inline feedback after the pass on that head |
| `ci` | A required forge job fails after the pass on that head |
| `followup` | Another fix starts on the same target and tracker issue within 14 days of publication by default |
| `revert` | A later Git commit explicitly reverts the landed commit |
| `stage` | A failed `post-merge-batch` or `post-staging-deploy` receipt covers a revision containing the change |

A follow-up qualifies through its feedback parent, a `regression-fix` task or a title starting with “fix”, “bugfix” or “regression”.
History scans use the latest 1,000 first-parent commits at target checkout and after a failed standalone post-merge stage.
Order Up identifies a landing by the exact head, a recorded rollout revision or a matching PR subject and tree.
Idle targets need a fresh checkout to observe new reverts.

The daily monitoring report shows published run counts and the number of runs with signals.
Ranks compare the fraction of runs with signals within each target, lowest first.
Each pairing needs `minimum_runs` published runs to qualify. Small samples stay visible without a rank.
Inspect the underlying evidence before changing policy. A failing stage can implicate several unrelated changes.
Order Up never edits the policy from these measurements.
