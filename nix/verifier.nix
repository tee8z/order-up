{
  pkgs,
  source,
  projectsFile ? source + "/projects.toml",
  monitoringFile ? source + "/monitoring.toml",
  manifestsDir ? null,
  cacheBackend ? "sccache",
  mbxPackage ? null,
  mbxMaxTotalSize ? "60GiB",
  mbxMinFreeSize ? "120GiB",
  mbxShareWorkspaceRoot ? false,
}:
# The isolated verifier: `order-up-expo` and `order-up-review-browser` run
# order up's compiled Rust `order-up-verifier` binary with reviewed data files
# (projects.toml, monitoring.toml, types/, tasks/, prompts/) from `source`.
let
  inherit (pkgs) lib;
  useMbx = cacheBackend == "mbx" && mbxPackage != null;
  orderUpVerifier = pkgs.callPackage ./order-up-verifier-package.nix { };
  bombadil = pkgs.callPackage ./bombadil-package.nix { };
  browserDriver = import ./kitchen-browser.nix { inherit pkgs orderUpVerifier; };
  fuzzDriver = import ./kitchen-fuzz.nix { inherit pkgs orderUpVerifier bombadil; };
  baseRuntimePath = "/run/current-system/sw/bin:${lib.makeBinPath [ pkgs.git pkgs.bash pkgs.coreutils pkgs.python3 pkgs.nix pkgs.gnutar pkgs.zstd pkgs.sccache pkgs.clang pkgs.mold ]}";
  expoPath =
    if useMbx
    then "$out/libexec/order-up-nix-wrap:${mbxPackage}/libexec/mbx:${baseRuntimePath}"
    else baseRuntimePath;
  mbxExports = lib.optionalString useMbx (lib.concatStringsSep "\n" (
    [
      "export ORDER_UP_VERIFIER_CACHE_BACKEND=mbx"
      "export ORDER_UP_VERIFIER_MBX=${mbxPackage}/bin/mbx"
      "export ORDER_UP_VERIFIER_MBX_SHIM_DIR=${mbxPackage}/libexec/mbx"
    ]
    ++ lib.optional (mbxMaxTotalSize != null && mbxMaxTotalSize != "")
      "export MBX_GC_MAX_TOTAL_SIZE=${lib.escapeShellArg mbxMaxTotalSize}"
    ++ lib.optional (mbxMinFreeSize != null && mbxMinFreeSize != "")
      "export MBX_GC_MIN_FREE_SIZE=${lib.escapeShellArg mbxMinFreeSize}"
    ++ lib.optional mbxShareWorkspaceRoot
      "export MBX_SHARE_WORKSPACE_ROOT=1"
  ));
  verifier = pkgs.runCommand "paseo-kitchen-verifier" { } ''
    mkdir -p $out/share/order-up $out/bin
    cp ${lib.escapeShellArg "${projectsFile}"} $out/share/order-up/projects.toml
    cp ${lib.escapeShellArg "${monitoringFile}"} $out/share/order-up/monitoring.toml
    cp -r ${source}/types ${source}/tasks ${source}/prompts $out/share/order-up/
    if [ -d ${source}/manifests ]; then
      cp -r ${source}/manifests $out/share/order-up/
      chmod -R u+w $out/share/order-up/manifests
    fi
    ${lib.optionalString (manifestsDir != null) ''
      if [ ! -d ${lib.escapeShellArg "${manifestsDir}"} ]; then
        echo "services.order-up.verifier.manifestsDir must be a directory: ${lib.escapeShellArg "${manifestsDir}"}" >&2
        exit 1
      fi
      mkdir -p $out/share/order-up/manifests
      cp -rL --no-preserve=mode ${lib.escapeShellArg "${manifestsDir}"}/. $out/share/order-up/manifests/
    ''}
    ${lib.optionalString useMbx ''
      mkdir -p $out/libexec/order-up-nix-wrap
      cat > $out/libexec/order-up-nix-wrap/nix <<'WRAP'
#!${pkgs.bash}/bin/bash
set -euo pipefail
REAL_NIX=${pkgs.nix}/bin/nix
if [[ "''${1:-}" == "develop" && -n "''${ORDER_UP_VERIFIER_MBX_SHIM_DIR:-}" && "''${MBX_DISABLE:-0}" != "1" ]]; then
  prefix=()
  while [[ $# -gt 0 ]]; do
    case "$1" in
      --command|-c)
        flag="$1"
        shift
        if [[ $# -gt 0 ]]; then
          exec "$REAL_NIX" "''${prefix[@]}" "$flag" ${pkgs.bash}/bin/bash -c 'PATH="$1:$PATH"; shift; exec "$@"' _ "$ORDER_UP_VERIFIER_MBX_SHIM_DIR" "$@"
        else
          exec "$REAL_NIX" "''${prefix[@]}" "$flag"
        fi
        ;;
      *)
        prefix+=("$1")
        shift
        ;;
    esac
  done
  exec "$REAL_NIX" "''${prefix[@]}"
fi
exec "$REAL_NIX" "$@"
WRAP
      chmod +x $out/libexec/order-up-nix-wrap/nix
    ''}
    cat > $out/bin/order-up-expo <<EOF
#!${pkgs.runtimeShell}
export PATH=${expoPath}
export ORDER_UP_BROWSER_DRIVER=${browserDriver}
export ORDER_UP_FUZZ_DRIVER=${fuzzDriver}
export ORDER_UP_VERIFIER_SCCACHE=${pkgs.sccache}/bin/sccache
export ORDER_UP_VERIFIER_LINKER=${pkgs.clang}/bin/clang
export ORDER_UP_VERIFIER_MOLD=${pkgs.mold}/bin/mold
${mbxExports}
exec ${orderUpVerifier}/bin/order-up-verifier check --data-dir $out/share/order-up "\$@"
EOF
    cat > $out/bin/order-up-review-browser <<EOF
#!${pkgs.runtimeShell}
export PATH=${baseRuntimePath}
export ORDER_UP_BROWSER_DRIVER=${browserDriver}
exec ${orderUpVerifier}/bin/order-up-verifier browser-target --data-dir $out/share/order-up "\$@"
EOF
    chmod +x $out/bin/order-up-expo $out/bin/order-up-review-browser
  '';
in
verifier
