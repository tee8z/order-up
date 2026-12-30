{ lib, rustPlatform, clippy, rustfmt, git, gitleaks, openssh, ripgrep, which, duckdb }:

# Workspace-wide Rust check: rustfmt, clippy (-D warnings across all targets),
# and unit/integration tests for every crate in the Cargo workspace. Built from
# Cargo workspace files and the repository fixtures exercised by its tests.
rustPlatform.buildRustPackage {
  pname = "order-up-rust-check";
  version = "0.1.0";

  src = lib.fileset.toSource {
    root = ../.;
    fileset = lib.fileset.unions [
      ../Cargo.toml
      ../Cargo.lock
      ../README.md
      ../docs/buzz-paseo.md
      ../.order-up.toml
      ../benchmarks/code-intel-ab
      ../benchmarks/order-up-core
      ../crates
      ../kitchen/agents.toml
      ../kitchen/kinds
      ../kitchen/projects.toml
      ../kitchen/prompts
      ../kitchen/review-schema.json
      ../kitchen/tasks
      ../kitchen/types
      ../nix/order-up-audit-scan.sh
    ];
  };

  cargoLock.lockFile = ../Cargo.lock;
  nativeBuildInputs = [ clippy rustfmt git ];
  # The land queue signs test commits with ssh-keygen. The audit script uses rg.
  # Evaluation tests locate Git with which before installing their stalling shims.
  nativeCheckInputs = [ gitleaks openssh ripgrep which ];
  buildInputs = [ duckdb ];
  DUCKDB_LIB_DIR = "${duckdb.lib}/lib";
  DUCKDB_INCLUDE_DIR = "${duckdb.dev}/include";

  # Match the verification profile and keep concurrent test links within memory.
  CARGO_PROFILE_DEV_DEBUG = "0";
  preBuild = ''
    jobs="$NIX_BUILD_CORES"
    if (( jobs < 1 || jobs > 4 )); then jobs=4; fi
    export CARGO_BUILD_JOBS="$jobs"
    # libtest otherwise runs database-heavy tests across all visible host CPUs.
    export RUST_TEST_THREADS="$jobs"
  '';

  buildPhase = ''
    runHook preBuild
    cargo fmt --all -- --check
    cargo clippy --workspace --all-targets --frozen -- -D warnings
    runHook postBuild
  '';

  checkPhase = ''
    runHook preCheck
    cargo test --workspace --frozen
    runHook postCheck
  '';

  installPhase = ''
    touch $out
  '';
}
