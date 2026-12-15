{ lib, rustPlatform, git }:

# order up's isolated verifier, browser review target, sandboxed coder launcher,
# SQLite snapshot backup, and Linode monitoring snapshot CLI (crates/order-up-verifier).
rustPlatform.buildRustPackage {
  pname = "order-up-verifier";
  version = "0.1.0";

  src = lib.fileset.toSource {
    root = ../.;
    fileset = lib.fileset.unions [
      ../Cargo.toml
      ../Cargo.lock
      ../crates
    ];
  };

  cargoLock.lockFile = ../Cargo.lock;
  nativeCheckInputs = [ git ];
  cargoBuildFlags = [ "-p" "order-up-verifier" ];
  cargoTestFlags = [ "-p" "order-up-verifier" ];

  meta = {
    description = "order up isolated verifier, browser review target, and coder sandbox launcher";
    mainProgram = "order-up-verifier";
  };
}
