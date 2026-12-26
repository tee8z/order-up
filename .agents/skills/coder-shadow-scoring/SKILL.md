---
name: coder-shadow-scoring
description: Invariants for advisory coder shadow scoring, verification receipt attribution SQL, and prospective evaluation SQL.
---

# Coder Shadow Scoring and Evaluation SQL

Use this skill when editing advisory shadow scoring or verification evaluation SQL.

- [coder_shadow.rs](../../../crates/order-up-controller/src/coder_shadow.rs)
- [coder_history.rs](../../../crates/order-up-db/src/coder_history.rs)
- [verification.sql](../../../crates/order-up-fleet/src/engine/verification.sql)
- [evaluation.sql](../../../crates/order-up-fleet/src/engine/verification/evaluation.sql)

## Non-blocking advisory I/O and fallback tests

- **Bound every advisory write and read**: Guard both shadow history queries (`score_with_deadline`) and execution marker writes (`record_execution`) with `tokio::time::timeout(IO_TIMEOUT, ...)`. Never await `record_round` or marker writes without a deadline.
- **Short-circuit when disabled or non-first attempt**: Return immediately when `run.attempt != 1 || disabled()` before queueing any advisory database write. Stalled advisory I/O must never delay failure handling or status publication, and ambiguous timed-out writes must not be retried.
- **End-to-end assignment coverage**: Exercise prediction timeout, database error (`unavailable`), and disabled scoring (`disabled`) through coder assignment. Assert both that the selected coder is preserved and that the expected advisory status is persisted.

## First-round verification receipt attribution

- **Select earliest full round first**: Always resolve the first full round (`ORDER BY id LIMIT 1`) before checking eligibility.
- **Bind receipts to the exact first execution**: Never treat `EXISTS` on `(run_id, attempt, head, outcome)` or an inclusive `s.recorded_at BETWEEN v.started AND v.finished` check alone as proof of a fresh execution. A replayed first round can share the same timestamp second with a replacement receipt written before the later full round commits.
- **Exact attribution rules**:
  - In [coder_history.rs](../../../crates/order-up-db/src/coder_history.rs), accept a receipt only when its timestamp is strictly interior (`v.started < s.recorded_at < v.finished`) or when a `coder_verification` execution marker follows `v.id` with no intervening `full` round and matches `head`, `started`, `outcome`, and `stage_hash`.
  - In [verification.sql](../../../crates/order-up-fleet/src/engine/verification.sql), join `rounds m` (`kind = 'coder_verification'`, 36-character `execution_id`) to `verifier_stage_receipts s` on matching `execution_id`, with no intervening `full` round between `v.id` and `m.id`.
  - For failed first rounds in `verification.sql`, validate `v.detail` against `s.tree`, `s.stage_hash`, `r.profile_hash`, `r.target_id`, and non-empty `s.stage_name = json_extract(v.detail, '$.failed_stage')`. Never accept an arbitrary non-empty receipt tree.
- **Avoid degenerate database fixtures**: In `coder_history` tests, vary `target_id` independently of `profile_hash` and include multiple full rounds per run so regressions in target filtering or earliest-round selection fail tests.

## Prospective evaluation SQL (`evaluation.sql`)

- **Never drop verified labels**: Malformed forecasts, bad chronology, or invalid snapshots must evaluate to `NULL` abstentions, never filter out a verified outcome row.
- **Enforce pool-wide support and status consistency**:
  - Singletons (`n = 1`) must only accept `status = 'score_only'`. Do not accept `insufficient_history` for a populated singleton record.
  - Multi-candidate pools (`n > 1`) may accept `ranked`, `overlap`, or `insufficient_history`, and must validate every element of `routing.shadow.scores` using the weakest entry (`min(...)`).
  - Only `insufficient_history` may contain sparse candidates (`observations` in `0..=9` with `null` probability). Both `ranked` and `overlap` require every candidate in the pool to have `observations >= 10` and a numeric probability in `[0, 1]`. Any malformed entry invalidates every status.
- **Enforce snapshot alignment and prohibit future peer evidence**:
  - Require integer `scored_at`, `age_seconds`, and `window_end`, with `scored_at <= verification_time`.
  - Check `age_seconds BETWEEN 0 AND 2 * PERIOD - 1` and exact receiver period alignment `(scored_at - age_seconds) % PERIOD = 0`.
  - Check `scored_at - age_seconds >= window_end`, `decided - (scored_at - age_seconds) BETWEEN 0 AND 2 * PERIOD - 1`, and `window_end` equal to UTC start-of-day for both `scored_at` and `decided`. Peer evidence windows ending after scoring or decision time must never contribute fleet or combined scores.
