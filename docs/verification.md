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

### Rust test concurrency

For each shard, the verifier sets `RUST_TEST_THREADS` and `NEXTEST_TEST_THREADS` to the admitted job count or the stage's `jobs_per_shard`, whichever is smaller.
It keeps a lower positive numeric limit already supplied for either runner.
The same defaults apply to ordinary stages, named parts and tests run from a prebuilt archive.
`CARGO_BUILD_JOBS` continues to control compilation separately.
An explicit test runner command-line flag can override its environment default.

## Prove a regression fix

For a supported Rust `regression-fix` task, the `regression-proof` stage checks the same named test twice.

| Checkout | Expected result |
| --- | --- |
| Fresh base with the candidate's dedicated test changes | The named test compiles, runs and fails. |
| Candidate with the fix | The same test runs and passes. |

If both runs pass, the test did not demonstrate the original defect.
A compilation failure on the base also fails to establish the defect.
When the test emits `spanshot` traces, the verifier also records before and after span trees and attaches a bounded runtime trace diff.
Repositories can declare an optional `[trace]` section (`env_prefix` and `slow_ms`) in `.order-up.toml`; otherwise the verifier uses `SPANSHOT` with a 5 ms threshold.
See the [regression verifier](../crates/order-up-verifier/src/tasks.rs) for test and workspace restrictions.

## Read the pull request evidence

For controller-generated drafts, the [evidence renderer](../crates/order-up-controller/src/pr_evidence.rs) uses persisted records for the verified commit.
Look for verification, regression proof, browser acceptance, test integrity and independent review where applicable.

- **PASS** records successful evidence for that check.
- **FAIL** identifies a failed check. Inspect the corresponding stage before retrying.
- **`NOT_RUN`** means the report has no conclusive result for this check. Read **Limitations** before deciding whether coverage is sufficient.

In the [hosted workflow](buzz-paseo.md), the sandbox pushes a branch and opens a draft PR first.
In `ForgeCi` mode, Order Up checks GitHub CI and runs independent cross-family review in parallel on the exact immutable commit.
`RemoteCiVerifierConfig` uses a 10-second `initial_grace_period`, polling every 3 seconds and backing off to 10 seconds after 60 seconds.
The run advances only when both pass on identical `(run, attempt, head, tree)`.
Keep `remote_ci_require_checks` enabled so missing checks fail verification.
Before merging, [The Pass](delivery.md) rechecks the candidate against the current base and any enabled `[targets.<id>.merge.auto_bounds]`.

## Trace task criteria to checks

For controller-created PRs, give each criterion a short public ID in the task description.
Put the check key at the end of the same line.

```text
[AC-mul] Multiply two integers correctly [check:verification/unit]
[AC-exact] Multiply two integers with an exact unit test [check:test/math::mul_works]
[AC-save] Display the saved value after reload [check:browser/save]
[AC-docs] Document the change
```

Use `quick/<stage>`, `verification/<stage>`, `test/<exact_test_name>`, `browser/<criterion>`, `regression-proof`, `bootstrap-verify`, `lint-proof`, `independent-review` or `remote-ci`.
Use up to 80 ASCII letters, digits, dots, hyphens, underscores or slashes per ID suffix and stage/criterion key.
For `test/<exact_test_name>`, use an exact Rust libtest path (`foo` or `mod::foo`, up to 128 ASCII identifier characters).
Named tests require a Rust workspace with tracked `Cargo.toml` and `Cargo.lock` files at its root.
After the verification stages pass, the local verifier runs up to 16 unique named tests.
Cargo and libtest must confirm that each name matches exactly one test, which must run and pass.
Missing, ignored, ambiguous, or failing named tests fail the `acceptance-tests` verification stage.
On remote CI, `test/<exact_test_name>` does not run locally and reports `NO_EVIDENCE`.
The PR shows up to 64 IDs with the recorded check result for the verified commit.
Local stages inherit their round result. Skipped stages show `NOT_RUN`.
Missing records show `NO_EVIDENCE`. Missing links show `UNMAPPED`.
The controller omits private task prose. Reviewers still assess whether each check exercises its criterion.
Existing tasks without links get a manual coverage reminder. Publication rules stay unchanged.

### What a named test witness proves

A `PASS` row for `test/<exact_test_name>` states that, in a detached worktree at the
candidate head, the name resolved to exactly one non-ignored test under the standard
libtest harness, and that libtest reported it as the single passing test of that run.
That is evidence against an absent, renamed, ignored, duplicated or failing test.

All of a run's witnesses share one writable checkout and build directory. After each
witness, Order Up re-checks that the checkout still matches the signed commit: a moved
`HEAD`, a modified tracked file, or a new untracked path Cargo could compile — a
`tests/<name>.rs`, a manifest, a `build.rs` — fails the stage and names the test that
left it. Ignored files count, because `.gitignore` is itself tracked.

That re-check is hygiene, not isolation, and it is worth being precise about which one.
It catches a witness that mutates the checkout naively — the shape an honest candidate's
bug takes. It is not a boundary against a candidate written to defeat it, because
witnesses run unsandboxed and hold write access to more than the paths it inspects:

- The shared Cargo target directory. A witness can replace the compiled test binary in
  `deps/` at its own `current_exe()` path; the next witness's build sees a fresh
  fingerprint, skips `rustc`, and runs whatever is there. No recompilation, and nothing
  in the checkout changes.
- The checkout's Git metadata. `update-index --assume-unchanged` (or `--skip-worktree`)
  on a tracked test file, or repointing the worktree's gitdir at a decoy, leaves `HEAD`,
  `status` and the untracked listing all clean while Cargo builds the edited tree.
- Paths `git ls-files --others` does not descend into or follow — a nested `.git` inside
  `tests/<name>/`, or a `tests/<name>` symlink into the parent temporary directory —
  both of which Cargo still discovers and compiles.
- Configuration Cargo reads from outside the checkout. A `.cargo/config.toml` in the
  parent directory can set a target `runner` or an `rustc-wrapper` that fabricates the
  listing and the result without any test existing at all.
- A tracked `build.rs` generating a test from a fixture an earlier witness wrote, which
  the source filter does not read as source.

Only the last of these needs the candidate's tracked code to cooperate.

The verdict itself is likewise uncovered: it is read from the test process's own standard
output, which a registered test can write directly before exiting successfully, without
the assertion that follows ever running. Closing these paths means running witnesses
under a real sandbox and taking the verdict from a trusted execution boundary. Until
then, treat a witness as a coverage check on an honest candidate, not as a sandbox: a
reviewer still reads the test.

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

## Read the remote Builder

With `--runtime remote`, Builder reads the kitchen's SQLite projections.
The verifier records changes to pod placement and waiting reason while polling
the original claim. Unchanged placement refreshes once a minute. Builder groups
those pods by their recorded node, with unassigned pods under **Unscheduled /
Pending**. This view covers the developer's observed work only. It requires no
cluster-wide node list.

`/builder/api/board.json` and `/api/v1/builder` return up to 24 active rows.
Use `?offset=N` to skip N rows. Each page includes the full totals and
`remote.omitted` counts rows outside the page. A changing queue can move page
boundaries. Refresh the first page to resume live updates. Worker and capacity
coverage are independent. Observations older than five minutes are stale.
Missing quota values are null. A recorded zero remains zero.

Each `/builder/api/events` event replaces the first page. The server budgets
256 KiB including UTF-8 framing. Reconnect with `Last-Event-ID` to skip an
unchanged page. On HTTP 410 fetch a snapshot and reconnect without a cursor.
If the stream fails, the plugin polls snapshots until it can reconnect.

## Check diff-scoped mutation coverage

Each local verification stage receives `KITCHEN_BASE` (the frozen base commit) and `KITCHEN_DIFF` (a read-only unified diff relative to `cwd` between base and candidate).
For high-risk Rust crates or modules, you can opt into a diff-scoped `cargo-mutants` stage in `.order-up.toml` so mutations only run against changed lines:

```toml
[stages.mutants-diff]
name = "Diff-scoped mutation check"
trigger = ["verification"]
paths = ["crates/core/src/**"]
hours = 1
jobs_per_shard = 4
mem_per_shard_gb = 8
argv = [
  "sh", "-c",
  "set -eu; test -s \"${KITCHEN_DIFF:-}\" || exit 0; out=\"$(mktemp -d)\"; trap 'rm -rf \"$out\"' EXIT; env -u CARGO_TARGET_DIR cargo mutants -p my-core --in-diff \"$KITCHEN_DIFF\" --jobs \"${CARGO_BUILD_JOBS:-2}\" --output \"$out\""
]
```

Ensure `cargo-mutants` is available in the stage's environment (or wrap the command with `nix develop --no-update-lock-file --command`).
Keep `paths` and `-p` scoped to critical crates, or use `trigger = ["extended"]` to run diff-scoped mutations outside routine PR verification.
Updating `.order-up.toml` requires a separately reviewed CI policy PR; see [Land a reviewed CI policy update](operations.md#land-a-reviewed-ci-policy-or-nix-update).

## Graduate recurring findings into declarative AST lints

When recurring lessons are flagged `deterministic_check_candidate` across at least two distinct runs within the decay window, an enrolled target can opt into declarative AST lint graduation under `[targets.<id>.dreams]`:

```toml
[targets.example.dreams]
enabled = true
lint_graduation = true
lint_graduation_max_per_sweep = 1
lint_graduation_decay_days = 30
```

During Dreams sweeps, the controller deduplicates corroborated clusters and opens draft `lint-graduation` upkeep PRs for human review.
The [verifier](../crates/order-up-verifier/src/tasks.rs) enforces a strict declarative allowlist:

- Only non-executable regular files under `.ast-grep/rules/*.yml`, `.ast-grep/tests/*.yml`, and additive `disallowed-methods`, `disallowed-types`, or `disallowed-macros` entries in root `clippy.toml` are permitted.
- `.order-up.toml`, `sgconfig.yml`, `scripts/`, `nix/`, and product code remain blocked.
- Every added or updated `ast-grep` rule must include paired `valid:` and `invalid:` cases under `.ast-grep/tests/*.yml`, pass `ast-grep test` under a verifier-synthesized temporary `sgconfig.yml`, and scan cleanly against the frozen base commit.

To enforce merged `.ast-grep/rules/*.yml` rules on later PRs without weakening them, use the base-frozen [ast-grep type](../kitchen/types/ast-grep.toml) (`type = "ast-grep"`).
You can also add a `[stages.ast-grep]` stage in `.order-up.toml` that loads rules strictly from `KITCHEN_BASE`.
Updating `.order-up.toml` requires a separately reviewed CI policy PR.

## Scheduled test-suite weeding audit

An enrolled target can opt into periodic read-only test-suite weeding audits under `[targets.<id>.dreams]` in `projects.toml` and optional `[test_weeding]` policy in `.order-up.toml`:

```toml
# projects.toml
[targets.example.dreams]
enabled = true
test_weeding = true
test_weeding_max_per_sweep = 1
test_weeding_cooldown_days = 14
test_weeding_slow_ms = 5000
```

```toml
# .order-up.toml
[test_weeding]
enabled = true
max_findings = 10
slow_ms = 5000
exclude_paths = ["vendor/**"]
critical_paths = ["crates/core/**"]
playground_paths = ["examples/**", "playground/**", "demos/**"]
require_mutation_non_regression = true
require_crap_non_regression = true
max_removed_tests_per_pr = 10
```

During Dreams sweeps, the controller scans the frozen base tree read-only alongside persisted per-test runtime and flakiness telemetry (`test_case_results`) to flag four categories:

- Brittle DOM, HTML, CSS snapshot, or private-field assertions coupled to internals.
- Ad-hoc mock harnesses that diverge from production capability boundaries.
- Slow or flaky tests exceeding `slow_ms` or relying on repeated wall-clock sleeps.
- Over-tested playground or demo surfaces relative to configured `critical_paths`.

When findings surface, the controller deduplicates by audit fingerprint and opens a bounded **draft** `test-weeding` cleanup PR (`never` auto-merged).
The pipeline still rejects added skips, enforces `max_removed_tests_per_pr` and `protected_paths`, requires full verification plus independent review, and reports before/after test counts and wall-clock runtime on the draft PR.
Updating `.order-up.toml` requires a separately reviewed CI policy PR.

## Visual Browser QA Evidence

The Rust CDP browser driver captures bounded JPEG screenshots for declared browser criteria.
Each criterion records up to three frames, including final or failing states.
Screenshots are validated for JPEG/PNG magic bytes, SHA-256 digests, and strict byte caps.
Raw bytes stay in SQLite and never enter PR descriptions or local-path links.
PR descriptions and Paseo run cards display sanitized artifact references, dimensions, and previews.

## Opt-In Post-Staging Draft Revert PRs

Targets can opt in via `[targets.<id>.post_staging_revert]` with `enabled = true`.
When a `post-staging-deploy` stage fails on a newly landed commit, Order Up prepares a clean revert branch.
Order Up opens a draft PR linking the failing stage, receipt, runtime trace diff, and screenshots.
Draft revert PRs never auto-promote, never auto-merge, and leave all production release gates untouched.
Production-deployed targets, merge commits, revert commits, stale commits, and conflicting reverts are skipped cleanly.
