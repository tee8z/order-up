---
name: review-verdicts-and-redaction
description: Invariants for Buzz and Paseo review verdict extraction, tie-breaker independence, dispute finding identity, and credential redaction across persistence and notices.
---

# Review Verdicts, Independence, and Redaction

Use this skill when editing Buzz or Paseo verdict extraction, tie-breaker selection, review disputes, or secret scrubbing.

- [CONTRIBUTING.md](../../../CONTRIBUTING.md#rust-modeling-and-control-flow)
- [rust-boundary-modeling](../rust-boundary-modeling/SKILL.md)
- [buzz.rs](../../../crates/order-up-adapters/src/buzz.rs) and [paseo.rs](../../../crates/order-up-adapters/src/paseo.rs)
- [paseo_threads.rs](../../../crates/order-up-db/src/paseo_threads.rs)
- [pipeline.rs](../../../crates/order-up-controller/src/pipeline.rs) and [config.rs](../../../crates/order-up-controller/src/config.rs)
- [land_queue.rs](../../../crates/order-up-core/src/land_queue.rs)

## Verdict extraction across Buzz and Paseo

- **Keep extraction rules identical across transports and roles**: Apply the same strict verdict parser to ordinary reviewers and tie-breakers across Buzz threads, remote Paseo logs, raw CLI stdout, and local recovery.
- **Reject duplicate keys and positional arrays**: Never decode raw verdict JSON or envelopes through `serde_json::Value` before duplicate-key rejection and object-shape validation. Duplicate `"verdict"` or `"decision"` keys, or positional arrays matching a struct layout, must fail closed.
- **Fail closed on any trailing or malformed correction**: A newer malformed correction must invalidate any earlier pass or `accept_coder` ruling rather than falling back to the stale verdict. Reject all of these forms:
  - Inline same-line corrections following a verdict (`{...} Correction: [invalid]`) or immediately adjacent tokens (`}[tru]`, `}[tru`, or a second adjacent object).
  - Previous-line correction labels with Markdown formatting (`**Correction:**\n`) or backtick-wrapped malformed payloads (``Correction:\n`[invalid]` ``).
  - Post-fence malformed arrays, standalone malformed literals (`[tru]`), and malformed corrections in later messages.
- **Handle prompt-injecting and unanswered turns uniformly**: Exercise `user_message`, `agent_message`, `heartbeat`, `change_request_update`, prompt-injecting `tool_call` boundaries, and prose-only follow-ups consistently for both review roles.

## Tie-breaker independence and participant attribution

- **Bind Buzz independence to the remote public key across attempts**: Validate independence against the remote agent's 64-hex public key (`BuzzAgentConfig::pubkey`), not only provider ID or advertised model. Persist originating pubkey identity on receipts so removing or rebinding a provider between attempts cannot let the same agent adjudicate its own finding.
- **Require complete, well-formed participant lists**: Never treat a nonempty filtered `participating_reviewers` list as complete when any entry is malformed (empty provider or model) or when a secondary or specialist reviewer is omitted. Reject incomplete lists or recover all participants from the originating receipt.
- **Bind legacy receipt recovery to exact revision origin**: Recover legacy participating reviewers only from the receipt matching the revision's `from_attempt` and `from_head`, never from the latest arbitrary `changes` receipt up to the prior attempt.
- **Parse legacy specialist receipts strictly**: Reject duplicate `reviewer` or `second_review` keys instead of parsing through `serde_json::Value`. Never treat any non-null `error` field (such as `error: false` alongside `verdict: "pass"`) as proof that a specialist failed and may be excluded from conflict checks.

## Dispute finding identity and unconditional redaction

- **Never fall back from a fingerprint mismatch to lossy matching**: When finding fingerprints differ, do not treat findings as equal after whitespace normalization, secret redaction (`src/sk-alpha.rs` vs `src/sk-beta.rs` becoming `src/[REDACTED]`), or persistence truncation (shared 240-char paths or 1,000-char summaries, including trailing whitespace trimmed after capping).
- **Scrub secrets unconditionally across every persisted and outbound surface**: Do not gate redaction on active disputes. Sanitize primary and secondary findings, echoed upheld findings, restored originals omitted by reviewers, `original_finding.lens`, `review_checks[*].proof`, `test_integrity.notes`, `specialist_outcomes`, `matched_files`, revision records, and outgoing notices.
- **Keep sanitization and revalidation aligned**: Validate proofs and sanitized fields after scrubbing using the exact revalidation character cap and nonempty check. Control characters or redaction expansion must never produce a persisted pass that fails revalidation.
- **Protect nested credential assignments in auth schemes**: In `scrub_secrets` ([land_queue.rs](../../../crates/order-up-core/src/land_queue.rs)), stop scheme-value scanning (`Bearer ...`) before consuming credential assignment keys (`token:`, `access_token:`, or dot-qualified keys like `config.access_token:`) so the assigned secret is redacted instead of left exposed.

## Shared regression test matrices

- **Share one malformed-verdict corpus across transports**: In [adapters.rs](../../../crates/order-up-adapters/tests/adapters.rs), drive both reviewer roles across Buzz, remote Paseo logs, raw CLI stdout, and local recovery with one table covering duplicate keys, positional arrays, Markdown/inline/adjacent/post-fence malformed corrections, and unanswered turns.
- **Assert end-to-end redaction and independence in pipeline tests**: In [full_pipeline.rs](../../../crates/order-up-controller/tests/full_pipeline.rs), run synthetic credentials through acceptance, overturn, and uphold outcomes, asserting zero leakage across every persisted round, specialist record, revision detail, and outgoing notice.
