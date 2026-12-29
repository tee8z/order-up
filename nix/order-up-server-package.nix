{ lib, rustPlatform, git, which }:

# The unified order up web UI, loopback JSON API, and Rust controller
# (crates/order-up-server), composing crates/order-up-board alongside the Orders,
# Flow, Order, Workstreams, and Signals views. Installs both `order-up-server`
# and `order-up` binaries.
rustPlatform.buildRustPackage {
  pname = "order-up-server";
  version = "0.1.0";

  src = lib.fileset.toSource {
    root = ../.;
    fileset = lib.fileset.unions [
      ../Cargo.toml
      ../Cargo.lock
      ../.order-up.toml
      ../benchmarks/code-intel-ab
      ../benchmarks/order-up-core
      ../crates
      ../kitchen/agents.toml
      ../kitchen/kinds
      ../kitchen/projects.toml
      ../kitchen/prompts
      ../kitchen/tasks
      ../kitchen/types
      ../plugin/tests/fixtures/focus.json
    ];
  };

  cargoLock.lockFile = ../Cargo.lock;
  cargoBuildFlags = [ "-p" "order-up-server" ];
  cargoTestFlags = [ "-p" "order-up-server" ];
  # Evaluation tests load the shipped code-intel-ab suite and locate Git with
  # which before installing their stalling shims.
  nativeCheckInputs = [ git which ];

  meta = {
    description = "Unified order up web UI, loopback JSON API, and Rust controller";
    mainProgram = "order-up-server";
  };
}
