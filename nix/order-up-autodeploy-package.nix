{ lib, rustPlatform, git, gnutar }:

# Pure-Rust user-space auto-deployer for order up (crates/order-up-autodeploy).
rustPlatform.buildRustPackage {
  pname = "order-up-autodeploy";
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
  nativeCheckInputs = [ git gnutar ];
  cargoBuildFlags = [ "-p" "order-up-autodeploy" ];
  cargoTestFlags = [ "-p" "order-up-autodeploy" ];

  meta = {
    description = "Pure-Rust user-space auto-deployer for order up";
    mainProgram = "order-up-autodeploy";
  };
}
