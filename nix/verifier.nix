{ pkgs, source, projectsFile ? source + "/projects.toml", monitoringFile ? source + "/monitoring.toml" }:
# The isolated verifier: `paseo-factory-check` and `order-up-review-browser` run
# order up's compiled Rust `order-up-verifier` binary with reviewed data files
# (projects.toml, monitoring.toml, types/, tasks/, prompts/) from `source`.
let
  inherit (pkgs) lib;
  browserDriver = import ./factory-browser.nix { inherit pkgs source; };
  orderUpVerifier = pkgs.callPackage ./order-up-verifier-package.nix { };
  runtimePath = "/run/current-system/sw/bin:${lib.makeBinPath [ pkgs.git pkgs.bash pkgs.coreutils pkgs.python3 pkgs.nix pkgs.gnutar pkgs.zstd pkgs.sccache ]}";
  verifier = pkgs.runCommand "paseo-factory-verifier" { } ''
    mkdir -p $out/share/order-up $out/bin
    cp ${lib.escapeShellArg "${projectsFile}"} $out/share/order-up/projects.toml
    cp ${lib.escapeShellArg "${monitoringFile}"} $out/share/order-up/monitoring.toml
    cp -r ${source}/types ${source}/tasks ${source}/prompts $out/share/order-up/
    if [ -d ${source}/manifests ]; then
      cp -r ${source}/manifests $out/share/order-up/
    fi
    cat > $out/bin/paseo-factory-check <<EOF
#!${pkgs.runtimeShell}
export PATH=${runtimePath}
export ORDER_UP_BROWSER_DRIVER=${browserDriver}
export ORDER_UP_VERIFIER_SCCACHE=${pkgs.sccache}/bin/sccache
exec ${orderUpVerifier}/bin/order-up-verifier check --data-dir $out/share/order-up "\$@"
EOF
    cat > $out/bin/order-up-review-browser <<EOF
#!${pkgs.runtimeShell}
export PATH=${runtimePath}
export ORDER_UP_BROWSER_DRIVER=${browserDriver}
exec ${orderUpVerifier}/bin/order-up-verifier browser-target --data-dir $out/share/order-up "\$@"
EOF
    chmod +x $out/bin/paseo-factory-check $out/bin/order-up-review-browser
  '';
in
verifier
