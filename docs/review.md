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
