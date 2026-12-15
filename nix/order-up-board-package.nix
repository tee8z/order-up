{ lib, rustPlatform }:

# The order up read-only builder queue board (crates/order-up-board). Built from the
# Cargo workspace files only so controller or plugin edits do not rebuild it.
rustPlatform.buildRustPackage {
  pname = "order-up-board";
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
  cargoBuildFlags = [ "-p" "order-up-board" ];
  cargoTestFlags = [ "-p" "order-up-board" ];

  meta = {
    description = "order up read-only view of the builder gate admission queue";
    mainProgram = "order-up-board";
  };
}
