{ lib, rustPlatform, git }:

# order up's builder admission gate, privileged cgroup cleanup helper, builder
# reservation probe, policy validator, and Paseo/systemd agent job utilities
# (crates/order-up-gate).
rustPlatform.buildRustPackage {
  pname = "order-up-gate";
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
  cargoBuildFlags = [ "-p" "order-up-gate" ];
  cargoTestFlags = [ "-p" "order-up-gate" ];

  meta = {
    description = "order up builder admission gate, cgroup cleanup helper, and agent job tools";
    mainProgram = "order-up-gate";
  };
}
