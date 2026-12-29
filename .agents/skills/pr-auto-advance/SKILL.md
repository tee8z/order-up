---
name: pr-auto-advance
description: Invariants for automatic PR revision admission, durable recovery, provenance matching, collision handling, ledger caps, and strict revision task parsing.
---

# PR Auto-Advance and Automatic Revision Admission

Use this skill when editing PR auto-advance ledgers, admission transactions, durable recovery, or automatic revision task parsing.

- [rust-boundary-modeling](../rust-boundary-modeling/SKILL.md)
- [pr_advance.rs (core)](../../../crates/order-up-core/src/pr_advance.rs)
- [pr_advance.rs (db)](../../../crates/order-up-db/src/pr_advance.rs)
- [pr_advance.rs (controller)](../../../crates/order-up-controller/src/pr_advance.rs)
- [lessons.rs](../../../crates/order-up-core/src/lessons.rs) and [full_pipeline.rs](../../../crates/order-up-controller/tests/full_pipeline.rs)

## Admission token and strict task parsing

- **Enforce exact cross-field identity inside `AdmitAutoReviseRunRequest::try_new`**: Verify that `pr_url` parses to the exact `pr_number` and `repository` (not merely matching caller-supplied fields independently). Keep token fields private, consume by value, and maintain `compile_fail` doctests proving direct construction and double submission fail.
- **Reject padded or mismatched task fields everywhere**: Validate raw unpadded `kind`, `head_branch`, `auto_revise_batch_key`, `pr_url`, and `queued_head` (exactly 40 hexadecimal characters, checked before any trimming) consistently across admission, durable recovery, and `pr_revise_inputs` in [lessons.rs](../../../crates/order-up-core/src/lessons.rs).
- **Keep `kind` classification aligned with `run_task_kind`**: Do not let whitespace-padded `" pr-revise "` classify as a revision in `run_task_kind` while returning `NotRevise` in strict automatic-revision validation.
- **Reject contradictory `pr_number` and `pr_url` in execution parsers**: Execution-side revision parsing must reject queued tasks whose `pr_number` disagrees with `pr_url` rather than letting checkout proceed against one PR while recording against another.

## Transactional admission, provenance, and collision safety

- **Re-check `execution_hold` and parent PR ownership inside the transaction**: Never rely solely on an earlier snapshot. Confirm `execution_hold` is clear (failing closed on unreadable/malformed settings) and confirm the parent still owns the observed `pr_open` PR before calling `record_run_event` with stage `pr_open` or enqueuing, so a settled parent cannot be reopened.
- **Require matching `run_provenance.repository` on recovery and collision checks**: Check stored provenance repository during durable recovery and active collision verification. In `provenance_matches_repo`, treat empty or whitespace-only persisted repository strings as malformed (`false`), never as absent; only a missing row or `NULL` is absent.
- **Never conflate arbitrary DB conflicts or submission IDs with idempotent deduplication**: On both unbound inserts (`OrderWriteError::Domain(OrderUpError::Conflict(_))`) and Paseo-bound inserts (`insert_run_with_paseo_binding`, where submission IDs may contain `:`), verify the existing run's exact task identity and repository before treating a conflict as deduplicated. Unrelated collisions must return conflict without mutating the ledger or consuming revision budget.

## Ledger decoding and capped-batch notifications

- **Fail closed on malformed ledgers**: Distinguish absent (`None`) from corrupt ledgers instead of substituting an empty ledger, and reject positional JSON arrays (`[{}]`, `[0,0,0]`) in `AutoReviseLedger::try_parse`. Because `try_parse` currently accepts `Option<&Value>` (after `serde_json::Value` has already collapsed duplicate keys), reject duplicate object keys during raw JSON decoding before building a `Value`, or change the parser's input boundary to accept raw JSON text.
- **Track all notified capped batches, not only the latest**: Record notified capped batch keys in a bounded set rather than storing only the single most recent key so `A -> B -> A` (after a review dismissal or head rollback) does not emit duplicate settings writes and parent events.

## Regression test matrix

- **Cover admission, recovery, and collision invariants in table-driven tests**: In [full_pipeline.rs](../../../crates/order-up-controller/tests/full_pipeline.rs) and DB unit tests, mutate every validated admission field independently (including `queued_head` and whitespace-only padding), test stale parent admission, assert `OrderWriteError::Domain(OrderUpError::Conflict(_))` explicitly on collisions, and verify unrelated run-ID collisions leave the ledger unchanged.
