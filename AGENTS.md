# Order Up Agent Instructions

Keep this file concise. Put area-specific procedures in `.agents/skills/` and load them on demand.

## Repository references

- Development setup, checks, and Rust modeling rules: [CONTRIBUTING.md](CONTRIBUTING.md)
- Review pairing and landing policy: [ORDER-UP.md](ORDER-UP.md)
- System architecture: [docs/architecture.md](docs/architecture.md)

## Always-on engineering rules

- **Rust modeling**: Prefer wrapped-struct enums, linear consuming typestates, and typed boundary parsing over raw `serde_json::Value` probing or boolean flags. See [CONTRIBUTING.md](CONTRIBUTING.md#rust-modeling-and-control-flow).
- **Formatting**: Keep Rust edits compliant with `rustfmt` conventions. Avoid unwrapped match arms or broken call chains that fail the quick `fmt` stage.
- **Test integrity**: Never delete existing tests or add skips (`#[ignore]`, `.skip`) to make a run pass. Order Up's `TEST_INTEGRITY` check rejects removed or skipped tests.
- **Markdown checks**: Label every fenced code block, keep prose sentences at 30 words or fewer, and verify relative links. See [nix/order-up-doc-check.sh](nix/order-up-doc-check.sh).
- **Task shutdown**: When shutting down a background supervisor that owns a nested `JoinSet`, cancel cleanly and await `JoinSet::shutdown().await` on child tasks so file locks and single-flight guards release before restart.
- **Token-efficient inspection**: Use targeted `rg` searches and bounded line ranges to validate code against docs or lessons. Avoid repeated full-file reads.

## On-demand area skills

Load the matching skill before editing files in its scope.

| Skill | When to load |
| --- | --- |
| [fleet-learning](.agents/skills/fleet-learning/SKILL.md) | Editing `crates/order-up-controller/src/fleet_learning*`, `crates/order-up-controller/src/controller.rs` background task shutdown, `crates/order-up-fleet/src/engine/learning*`, `crates/order-up-fleet/src/engine/verification.rs`, or `crates/order-up-fleet/tests/fleet_integration/`. |
| [coder-shadow-scoring](.agents/skills/coder-shadow-scoring/SKILL.md) | Editing `crates/order-up-controller/src/coder_shadow.rs`, `crates/order-up-db/src/coder_history.rs`, `crates/order-up-fleet/src/engine/verification.sql`, or `crates/order-up-fleet/src/engine/verification/evaluation.sql`. |
