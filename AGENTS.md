# Order Up Agent Instructions

Keep this file concise. Put area-specific procedures in `.agents/skills/` and load them on demand.

## Repository references

- Development setup, checks, and Rust modeling rules: [CONTRIBUTING.md](CONTRIBUTING.md)
- Review pairing and landing policy: [ORDER-UP.md](ORDER-UP.md)
- System architecture: [docs/architecture.md](docs/architecture.md)

## Always-on engineering rules

- **Rust modeling**: Use wrapped-struct enums (never inline struct variants or multi-field tuple payloads for runtime states or actions), linear consuming typestates with `compile_fail` doctests, and strict boundary parsers (no `serde_json::Value` pre-decoding or silent empty fallbacks on corrupt persisted state). Keep constructors, sanitizers, variant guards, and layered parsers aligned; load [rust-boundary-modeling](.agents/skills/rust-boundary-modeling/SKILL.md) and see [CONTRIBUTING.md](CONTRIBUTING.md#rust-modeling-and-control-flow).
- **Formatting**: Keep Rust edits compliant with `rustfmt` conventions. Avoid unwrapped match arms or broken call chains that fail the quick `fmt` stage.
- **Test integrity**: Never delete or weaken existing tests, or add skips (`#[ignore]`, `.skip`), to make a run pass. Order Up's `TEST_INTEGRITY` check rejects removed or skipped tests.
- **Secret and error redaction**: Never weaken existing secret redactors or error sanitizers, or expose raw credentials, private filesystem paths, or parser diagnostics in persisted state, notices, or UI errors.
- **Operator docs and Markdown checks**: When adding routes, CLI flags, or configuration keys (especially default-on behaviors), document defaults, limits, and opt-out instructions in [README.md](README.md), [docs/operations.md](docs/operations.md), or [plugin/OVERVIEW.md](plugin/OVERVIEW.md) — not only `docs/order-up.md` ([CONTRIBUTING.md](CONTRIBUTING.md#pull-request-guidelines)). Label every fenced code block, keep prose sentences at 30 words or fewer, verify relative links, and run `just doc-check` ([nix/order-up-doc-check.sh](nix/order-up-doc-check.sh)).
- **Task shutdown**: When shutting down a background supervisor that owns a nested `JoinSet`, cancel cleanly and await `JoinSet::shutdown().await` on child tasks so file locks and single-flight guards release before restart.
- **Token-efficient inspection**: Group related findings by subsystem, then validate in one pass using targeted `rg` symbol searches and bounded line ranges. Avoid repeated full-file reads, review incremental edits with focused diffs, and cap routine command output to concise excerpts.

## On-demand area skills

Load the matching skill before editing files in its scope.

| Skill | When to load |
| --- | --- |
| [fleet-learning](.agents/skills/fleet-learning/SKILL.md) | Editing `crates/order-up-controller/src/fleet_learning*`, `crates/order-up-controller/src/controller.rs` background task shutdown, `crates/order-up-fleet/src/engine/learning*`, `crates/order-up-fleet/src/engine/verification.rs`, or `crates/order-up-fleet/tests/fleet_integration/`. |
| [coder-shadow-scoring](.agents/skills/coder-shadow-scoring/SKILL.md) | Editing `crates/order-up-controller/src/coder_shadow.rs`, `crates/order-up-db/src/coder_history.rs`, `crates/order-up-fleet/src/engine/verification.sql`, or `crates/order-up-fleet/src/engine/verification/evaluation.sql`. |
| [rust-boundary-modeling](.agents/skills/rust-boundary-modeling/SKILL.md) | Adding or editing validated Rust domain types, wrapped-struct enums, linear typestates, sanitizer-validator boundaries, or strict JSON/DB decoders (`crates/order-up-core/src/forge.rs`, `crates/order-up-core/src/pr_advance.rs`, `crates/order-up-db/src/paseo_threads.rs`, `crates/order-up-adapters/src/paseo.rs`, `crates/order-up-verifier/src/coder_launch.rs`). |
| [pr-auto-advance](.agents/skills/pr-auto-advance/SKILL.md) | Editing automatic PR revision admission, durable recovery, ledger caps, or revision task parsing (`crates/order-up-core/src/pr_advance.rs`, `crates/order-up-db/src/pr_advance.rs`, `crates/order-up-controller/src/pr_advance.rs`, `crates/order-up-core/src/lessons.rs`, `crates/order-up-controller/tests/full_pipeline.rs`). |
| [review-pairing-and-independence](.agents/skills/review-pairing-and-independence/SKILL.md) | Editing review pairing floors, cross-family model resolution, specialist selection, or auto-merge bounds (`crates/order-up-core/src/autonomy.rs`, `crates/order-up-controller/src/config.rs`, `crates/order-up-controller/src/controller/auto_bounds.rs`, `crates/order-up-controller/src/review_fanout.rs`). |
| [review-verdicts-and-redaction](.agents/skills/review-verdicts-and-redaction/SKILL.md) | Editing Buzz/Paseo verdict extraction, tie-breaker independence, review disputes, finding identity, or secret redaction (`crates/order-up-adapters/src/buzz.rs`, `crates/order-up-adapters/src/paseo.rs`, `crates/order-up-controller/src/pipeline.rs`, `crates/order-up-controller/src/config.rs`, `crates/order-up-core/src/land_queue.rs`). |
| [verifier-scopes-and-isolation](.agents/skills/verifier-scopes-and-isolation/SKILL.md) | Editing verifier Git diff scope enforcement, cook subprocess supervision, or NixOS remote proxy URL checks (`crates/order-up-verifier/src/check.rs`, `crates/order-up-verifier/src/coder_launch.rs`, `nix/order-up-cook.nix`, `flake.nix`). |
| [plugin-catchup-redaction](.agents/skills/plugin-catchup-redaction/SKILL.md) | Editing Paseo plugin catch-up state, credential scrubbing, RPC error sanitization, or redaction tests (`plugin/shared/catchup.ts`, `plugin/server/catchup.ts`, `plugin/client/board-error.ts`, `plugin/client/board.tsx`, `plugin/tests/catchup-redaction.test.mjs`). |
