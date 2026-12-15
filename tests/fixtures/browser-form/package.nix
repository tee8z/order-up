{ pkgs }:
let
  archive = pkgs.fetchurl {
    url = "https://registry.npmjs.org/htmx.org/-/htmx.org-4.0.0.tgz";
    hash = "sha512-T/171FUY93Kdfp8t+DnHdk45QvKRiBhVhhrwSzrXgUi4pHKvhp77dUA/qg8FAjsFWPIHNbmUuIdCrcVHuiZWng==";
  };
  htmx = pkgs.runCommand "order-up-form-htmx.js" { } ''
    tar -xOf ${archive} package/dist/htmx.min.js > "$out"
  '';
in pkgs.rustPlatform.buildRustPackage {
  pname = "order-up-form-fixture";
  version = "0.1.0";
  src = ./.;
  cargoLock.lockFile = ./Cargo.lock;
  ORDER_UP_FIXTURE_HTMX = htmx;
}
