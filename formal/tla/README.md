# Speculative lane TLA+ model

`SpeculativeLanes.tla` models the speculative-lane train in
`crates/order-up-controller/src/land_queue.rs` (`process_speculative_train`,
`process_single_entry`) and `crates/order-up-core/src/land_queue.rs`
(`plan_speculative_train`, `resolve_speculative_train`, `can_promote_speculative_lane`).

Run it (needs Nix; TLC comes from `nixpkgs#tlaplus`, ~20 s):

    formal/tla/check.sh          # good + broken variants
    formal/tla/check.sh good     # faithful model only

## What is checked (`SpeculativeLanes.cfg`: 4 PRs, 3 lanes, 1 external drift, 1 error, 1 withdrawal, 2 exec-error retries)

- `NoUnverifiedMerge`: every merged `(tree, policy)` was passed by some verification run.
- `NoBadMerge`: a PR whose content fails verification never merges.
- `MergeOrder`: merges follow queue order.
- `PassedLaneGood`: a `passed` receipt only exists for a passing tree.
- `TerminalCorrect`, `NoPrematureLoss`, and `Drains` (liveness, weak fairness): the queue drains and every
  good, non-withdrawn PR lands (including those ahead of or behind a failing PR) without losing a good PR
  to a transient execution error within `MaxExecRetries`.

## Broken variants (must fail; `formal/tla/check.sh broken` asserts TLC exit 12)

- `Broken_NoTreeCheck.cfg` (`CheckTree = FALSE`): promotion ignores the
  `speculative_tree == actual_tree` comparison. TLC finds `NoUnverifiedMerge` violated
  (a PR merges on a tree that main drift or a withdrawn predecessor made different from the receipt).
- `Broken_NoPolicyCheck.cfg` (`CheckPolicy = FALSE`): promotion ignores the `.order-up.toml`
  policy digest. Same invariant is violated after a policy change.

## Abstractions

- A tree is `(set of PRs, external drift counter)`; a PR is either good or bad for every tree containing it.
- Policy hash is a counter independent of the tree (it can come from a config fallback manifest).
- Fewer than two queued entries use the single-entry path, and leading `passed` receipts use the receipt-promotion loop. Transient execution errors in either path requeue the PR (preserving valid `passed` receipts during promotion) up to `MaxExecRetries` consecutive errors (`land_exec_error_retries`, default 2) on the same head before dequeuing into `lost`. `NoPrematureLoss` asserts that no good PR is lost unless it exhausts all `MaxExecRetries` retries (and that `lost = {}` whenever `ErrBudget <= MaxExecRetries`, so a single transient error never loses a good PR). Permanent policy refusals dequeue immediately and are outside the transient-error model.
- Verification is credited to the policy captured at train start; the controller re-resolves the policy inside `verify_land_commit`, so a policy change landing between the two is not modelled (known gap).
- `PromoteErr` models transient execution errors in both the receipt-promotion loop and the post-train promotion loop (both share bounded requeue-then-dequeue via `handle_single_entry_error`).
- Ticks are sequential: a train fully resolves before promotion starts; GitHub checks and the merge API are folded into the merge step.
- Not modelled: repo/base-branch grouping, rebase conflicts (train truncation), PR merged on GitHub externally, crash recovery (`invalidate_interrupted_speculative_lanes`).
- Receipts are one-per-PR in the model; the controller keeps rows and uses the latest `passed` one. An older matching receipt is still safe because the tree and policy comparison is exact.

## Signed fast-forward landing

`FastForward.tla` models one candidate as its parent and reviewed source.
Either ref may advance between approval, signing, verification and the last pre-push check.
The model assumes a stable source after that check. Enforce this with server-side serialization if concurrent writers can change the source during a push.
Git checks the old value only on the ref being updated.
A changed base requires a new signed candidate and receipt. A new source also needs fresh approval.
`ExactLanding` checks that an accepted push matches the current pair and its evidence.
`Drains` assumes finitely many ref updates, successful checks and fair scheduling.
The model abstracts transport errors and credential checks. Integration tests cover those failures.
Run `formal/tla/check.sh good` to check both models.
