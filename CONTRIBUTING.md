# Contributing to order up

Thank you for contributing to order up. This repository contains eleven Rust workspace crates, a Paseo TypeScript plugin, NixOS modules, VM integration tests, property tests, and libFuzzer targets.

## Local development environment

The Nix development shell supplies Gitleaks for controller tests. It sets `DUCKDB_LIB_DIR` and `DUCKDB_INCLUDE_DIR` for the optional `order-up-fleet` crate.

The shell includes Cargo Machete, Cargo Deny and Cargo Audit. The first audit needs network access for the advisory database.

For manual setup, install the [pinned Rust toolchain](rust-toolchain.toml), Git, Gitleaks, DuckDB development files, `just`, ripgrep, Node.js 22 and npm.
Install `cargo-machete`, `cargo-deny` and `cargo-audit` for dependency checks. Run `npm ci --prefix plugin` to use local plugin tools without Nix.
Use `just check` for Rust changes and `just plugin` for plugin changes. Shared builder operators should follow the [activation runbook](docs/nixos.md).

```sh
nix develop
just --list
```

## Pull request checks

A maintainer queues reviewed pull requests in Order Up. The required `order-up/verification` status appears on the commit that Order Up checks.
Every change gets documentation and dependency checks. The [verification manifest](.order-up.toml) selects additional Rust, plugin and Nix checks by changed path.
If you push a new commit, ask the maintainer to verify it again.

The [verification manifest](.order-up.toml) calls the `order-up-check` recipe in the [justfile](justfile).
On a builder, the recipe uses Nix. In a cluster, it uses the tools and locked inputs in the runner image.
A change to the manifest or the justfile selects the full check set.

The cluster evaluates the NixOS module checks. The builder also builds them.
If `flake.lock` differs from the image copy, the module check fails. Verify the change on a builder or rebuild the image first.

## Running quality checks

For pull requests, Order Up runs Clippy and tests on changed crates and their downstream dependents.
Run `order-up-pr plan --base origin/main` to inspect the selection.
Changes to manifests, the lockfile or the toolchain trigger workspace checks. Tests also use the whole workspace when kitchen fixtures change or the changed-file list is truncated.
Use `just check` for a full local Rust pass. Both `just check` and `just qa` accept a property case count and run each suite once.

The benchmark CLI tests use the historical commits pinned in `benchmarks/order-up-core/tasks/` when available. If only some commits are present, fetch the full history before testing.

Source archives and fresh repositories without any pinned commits use a temporary Git fixture. This exercises the CLI and stage manifest. Reproducing the original benchmark results still requires the original commits.

Run checks before opening a pull request:

```sh
# Fast local verification (fmt, clippy -D warnings, workspace tests)
just check

# Property-based tests across the workspace (default 256 cases; bump for deeper sweeps)
just proptest 512

# Dependency hygiene, license allowlist, and RustSec advisories
just audit

# Markdown linting and deterministic security pre-scan
just doc-check
just audit-scan

# Paseo plugin typecheck and unit tests
just plugin

# One-command combined local QA suite
just qa
```

### Fuzzing and mutation testing

Fuzz targets live in a standalone workspace under [fuzz/Cargo.toml](fuzz/Cargo.toml) and require nightly Rust with `cargo-fuzz`:

```sh
just fuzz-check
just fuzz gate_redaction 30
just fuzz-all 10
```

Scoped mutation testing uses `cargo-mutants` and [.cargo/mutants.toml](.cargo/mutants.toml):

```sh
just mutants-diff
just mutants -p order-up-core -f crates/order-up-core/src/actor.rs
```

### NixOS checks and VM tests

```sh
# Fast module and plugin evaluation checks
just flake-fast

# Full NixOS VM integration suite (requires KVM and ample memory)
just flake-all
```

## Rust modeling and control flow

Prefer strong algebraic types over raw `serde_json::Value` probing, stringly-typed discriminants, option bags, or boolean state flags.

- Use wrapped-struct enums (`Variant(VariantStruct)` or `Box<VariantStruct>`) for commands, RPC actions, protocol messages, and runtime states.
- Put variant-specific data, validation, and methods on each inner struct `impl`. Keep shared behavior and exhaustive `match` dispatch on the outer enum `impl`.
- Use linear consuming typestates (`self -> NextState`) for multi-step lifecycles, authorization gates, and side-effect execution. Verify unrepresentable transitions with `compile_fail` doctests and real validator-bound proofs.
- Parse untrusted JSON and database rows into typed models at the boundary while preserving existing wire compatibility and fail-closed safety.

Clippy rejects production `unwrap`, `expect` and `panic!` in the controller's land queue and in the core, database and controller scorer modules.
Tests can still use them. During review, trace each outcome to its validation and finalization steps. Flag inconsistent behavior and cite the rule it violates.

## Pull request guidelines

- Open pull requests against `main` from a feature branch using conventional commit messages (`feat:`, `fix:`, `docs:`, `test:`, `chore:`).
- Keep commits focused and signed. Avoid mixing unrelated refactors with bug fixes.
- Update [README.md](README.md), [operations guide](docs/operations.md), or [plugin/OVERVIEW.md](plugin/OVERVIEW.md) when adding routes, CLI flags, or configuration keys, and verify with `just doc-check`.
- Never commit credentials, private keys, internal IPs, or personal environment paths.
