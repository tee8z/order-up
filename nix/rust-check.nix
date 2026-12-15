{ lib, rustPlatform, clippy, rustfmt, git, gitleaks, duckdb }:

# Workspace-wide Rust check: rustfmt, clippy (-D warnings across all targets),
# and unit/integration tests for every crate in the Cargo workspace. Built from
# Cargo workspace files and benchmark integration fixtures.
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
      ../benchmarks/order-up-core
      ../crates
      ../factory/agents.toml
      ../factory/projects.toml
      ../factory/prompts
      ../factory/types
    ];
  };

  cargoLock.lockFile = ../Cargo.lock;
  nativeBuildInputs = [ clippy rustfmt git ];
  nativeCheckInputs = [ gitleaks ];
  buildInputs = [ duckdb ];
  DUCKDB_LIB_DIR = "${duckdb.lib}/lib";
  DUCKDB_INCLUDE_DIR = "${duckdb.dev}/include";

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
