# Verify a change

A successful check answers a specific question about a specific commit.
Start with the planned checks, then compare the recorded results with the pull request head.

## Preview the local plan

From a feature branch with an up-to-date `origin/main`, run the following command.
Substitute the repository's base branch if it differs.

```sh
order-up-pr plan --base origin/main --rev HEAD --json
```

The [scope planner](../crates/order-up-controller/src/scope.rs) uses changed paths and repository policy to select stages and phases.
For a Cargo workspace, it can include packages that depend transitively on a changed crate.
For example, a change to a shared parser can affect both an importer and a command-line client.

Check the selected packages and skipped stages. If a required consumer is missing, inspect the repository's scope and path rules.
The preview does not execute the checks.
The local verifier uses the [policy from the base commit](operations.md#define-checks), so a candidate cannot weaken its own checks.

## Prove a regression fix

For a supported Rust `regression-fix` task, the `regression-proof` stage checks the same named test twice.

| Checkout | Expected result |
| --- | --- |
| Fresh base with the candidate's dedicated test changes | The named test compiles, runs and fails. |
| Candidate with the fix | The same test runs and passes. |

If both runs pass, the test did not demonstrate the original defect.
A compilation failure on the base also fails to establish the defect.
See the [regression verifier](../crates/order-up-verifier/src/tasks.rs) for test and workspace restrictions.

## Read the pull request evidence

For controller-generated drafts, the [evidence renderer](../crates/order-up-controller/src/pr_evidence.rs) uses persisted records for the verified commit.
Look for verification, regression proof, browser acceptance, test integrity and independent review where applicable.

- **PASS** records successful evidence for that check.
- **FAIL** identifies a failed check. Inspect the corresponding stage before retrying.
- **`NOT_RUN`** means the report has no conclusive result for this check. Read **Limitations** before deciding whether coverage is sufficient.

In the [hosted workflow](buzz-paseo.md), the sandbox opens the draft first.
Check the exact commit on GitHub and keep `remote_ci_require_checks` enabled.
Before merging, [The Pass](delivery.md) checks the candidate against the current base.

## Trace task criteria to checks

For controller-created PRs, give each criterion a short public ID in the task description.
Put the check key at the end of the same line.

```text
[AC-mul] Multiply two integers correctly [check:verification/unit]
[AC-save] Display the saved value after reload [check:browser/save]
[AC-docs] Document the change
```

Use `quick/<stage>`, `verification/<stage>`, `browser/<criterion>`, `regression-proof`, `bootstrap-verify`, `independent-review` or `remote-ci`.
Use up to 80 ASCII letters, digits, dots, hyphens, underscores or slashes per ID suffix and check key.
The PR shows up to 64 IDs with the recorded check result for the verified commit.
Local stages inherit their round result. Skipped stages show `NOT_RUN`.
Missing records show `NO_EVIDENCE`. Missing links show `UNMAPPED`.
The controller omits private task prose. Reviewers still assess whether each check exercises its criterion.
Existing tasks without links get a manual coverage reminder. Publication rules stay unchanged.

## Recover a sandbox verification

For the sandbox backend, the controller records the claim UID, namespace, task,
candidate, base, policy hashes and deadline in the owning kitchen's
`sandbox_receipts` table before polling. It commits the validated evidence and
verification interval before requesting deletion with a UID precondition.
A missing or expired worker yields `infra_loss`. Failure to obtain a claim
yields `deferred`. Only a matching exit code and a validated failing control
record yield `stage_failed`.

Startup and periodic sweeps retry pending cleanup. For a claim with no
committed result, they read the verifier container again while the lease
remains valid. A temporary lookup failure leaves the claim pending.
Recovery preserves evidence for inspection without posting another status,
authorizing a landing or launching another worker. Normal pull request and
landing receipts still require the enclosing controller operation to finish.
If the controller stops before recording the claim returned by Kubernetes,
the claim's shutdown deadline bounds its lifetime.
