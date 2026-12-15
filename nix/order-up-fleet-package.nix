{ lib, rustPlatform, duckdb }:

# Optional read-only OrderUp Fleet aggregator (crates/order-up-fleet).
# Links against system `pkgs.duckdb` (`libduckdb`) rather than compiling bundled C++ DuckDB.
rustPlatform.buildRustPackage {
  pname = "order-up-fleet";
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
  buildInputs = [ duckdb ];
  DUCKDB_LIB_DIR = "${duckdb.lib}/lib";
  DUCKDB_INCLUDE_DIR = "${duckdb.dev}/include";

  cargoBuildFlags = [ "-p" "order-up-fleet" ];
  cargoTestFlags = [ "-p" "order-up-fleet" ];

  meta = {
    description = "Optional OrderUp Fleet aggregator (Litestream LTX streaming + DuckDB analytics)";
    mainProgram = "order-up-fleet";
  };
}
