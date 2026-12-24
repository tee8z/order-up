set shell := ["bash", "-euo", "pipefail", "-c"]

# List available recipes.
default:
    @just --list

# Format check, strict clippy, and full workspace unit/integration/property tests.
check $PROPTEST_CASES=env_var_or_default("PROPTEST_CASES", "256"):
    cargo fmt --all -- --check
    cargo clippy --locked --workspace --all-targets -- -D warnings
    cargo test --locked --workspace

# Run property-based test suites across all workspace crates with configurable case count (default: 256).
proptest $PROPTEST_CASES="256":
    cargo test --locked --workspace --test properties

# Run dependency hygiene, license, and RustSec advisory checks.
audit:
    cargo machete
    cargo deny check advisories licenses sources
    cargo audit

# Validate Markdown fences, relative links, Mermaid diagrams, and sentence limits.
doc-check max_words="30":
    bash nix/order-up-doc-check.sh --max-words {{max_words}}

# Run deterministic security/hygiene pre-scan on the repository.
audit-scan:
    bash nix/order-up-audit-scan.sh .

# Type-check and run unit tests for the Paseo plugin (uses Nix check if plugin/node_modules is absent).
plugin:
    if [ -d plugin/node_modules ]; then \
        plugin/node_modules/.bin/tsc -p plugin/tsconfig.json --noEmit; \
        node --experimental-strip-types --test plugin/tests/*.test.mjs; \
    else \
        nix build --no-link --no-update-lock-file .#checks.x86_64-linux.plugin; \
    fi

# Run fast non-VM Nix checks (plugin, stack modes, agent tools).
flake-fast:
    nix build --no-link --no-update-lock-file \
        .#checks.x86_64-linux.plugin \
        .#checks.x86_64-linux.order-up-stack-modes \
        .#checks.x86_64-linux.agent-tools

# Run full NixOS flake check including all VM integration tests (heavy; run via lab-gate --exclusive on shared hosts).
flake-all:
    nix flake check --no-update-lock-file --max-jobs 1

# Run the complete local quality suite: Rust checks, property tests, dependency audit, docs, audit scan, and plugin tests.
qa cases="256": (check cases) audit doc-check audit-scan plugin

# Type-check all libFuzzer targets in fuzz/ (run inside a nightly shell with cargo-fuzz).
fuzz-check:
    RUSTFLAGS="--cfg fuzzing" cargo check --manifest-path fuzz/Cargo.toml --bins

# Run one libFuzzer target for `seconds` (run inside a nightly shell with cargo-fuzz).
fuzz target="gate_redaction" seconds="30":
    cargo fuzz run {{target}} -- -max_total_time={{seconds}}

# Smoke-run every libFuzzer target for `seconds` each (run inside a nightly shell with cargo-fuzz).
fuzz-all seconds="10":
    for target in gate_redaction gate_policy gate_cleanup_json gate_watchdog manifest_stages board_records board_assembly autodeploy_inputs adapter_parsers; do \
        echo "=== fuzzing $target (${seconds}s) ==="; \
        cargo fuzz run "$target" -- -max_total_time={{seconds}}; \
    done

# Run mutation testing with cargo-mutants (uses .cargo/mutants.toml).
[positional-arguments]
mutants *args:
    env -u CARGO_TARGET_DIR cargo mutants "$@"

# Run mutation testing scoped only to changes against `base` (default: main).
mutants-diff base="main":
    env -u CARGO_TARGET_DIR cargo mutants --in-diff <(git diff {{base}}...HEAD)

# Run one check from .order-up.toml on a builder or a cluster runner.
[positional-arguments]
order-up-check +args:
    #!/usr/bin/env bash
    # A builder has Nix and enters the dev shell. A cluster runner has no internet
    # access. Its image holds the same tools, the plugin's registry settings and the
    # locked flake inputs, and names them in the file below.
    set -euo pipefail

    runner=/usr/local/share/order-up-runner/env
    if [[ -f $runner ]]; then
      # shellcheck disable=SC1090
      source "$runner"
    fi

    case ${1:-} in
      run)
        shift
        if [[ -f $runner ]]; then
          exec "$@"
        fi
        exec nix develop --no-update-lock-file --command "$@"
        ;;
      plugin)
        if [[ ! -f $runner ]]; then
          exec nix build --no-link --no-update-lock-file .#checks.x86_64-linux.plugin
        fi
        cd plugin
        npm ci --ignore-scripts --no-audit --no-fund
        npm run typecheck
        exec node --experimental-strip-types --test tests/*.test.mjs
        ;;
      modules)
        checks=(order-up-stack-modes agent-tools)
        if [[ ! -f $runner ]]; then
          exec nix build --no-link --no-update-lock-file "${checks[@]/#/.#checks.x86_64-linux.}"
        fi
        # Evaluate every module assertion. Only a builder also builds the checks.
        if ! cmp -s flake.lock "$ORDER_UP_RUNNER_FLAKE_LOCK"; then
          echo "This change updates flake.lock. Rebuild the runner image or verify it on a builder." >&2
          exit 1
        fi
        mapfile -t inputs < "$ORDER_UP_RUNNER_FLAKE_INPUTS.paths"
        nix copy --no-check-sigs --from "file://$ORDER_UP_RUNNER_FLAKE_INPUTS" "${inputs[@]}"
        for check in "${checks[@]}"; do
          nix eval --no-update-lock-file --raw ".#checks.x86_64-linux.$check.drvPath"
          echo
        done
        ;;
      *)
        echo "usage: just order-up-check run COMMAND... | plugin | modules" >&2
        exit 2
        ;;
    esac
