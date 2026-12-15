{ pkgs, providers ? null }:
let
  inherit (pkgs) lib;
  providersLib = import ./providers-lib.nix { inherit lib; };
  defaultEntries = {
    codex = {
      adapter = "codex";
      credentialFile = null;
      probeModel = builtins.head providersLib.legacyPolicy.providers.codex.models;
    };
    claude = {
      adapter = "claude";
      credentialFile = "claude-setup-token";
      probeModel = builtins.head providersLib.legacyPolicy.providers.claude.models;
    };
  };
  entries =
    if providers == null then defaultEntries
    else lib.mapAttrs (_: spec: {
      adapter = spec.adapter;
      credentialFile = spec.credentialFile;
      probeModel = builtins.head spec.models;
    } // lib.optionalAttrs (spec.adapter == "opencode") {
      clientBin = lib.getExe' spec.package "opencode";
    }) providers;
  manifest = pkgs.writeText "factory-coder-login-providers.json" (builtins.toJSON entries);
  orderUpVerifier = pkgs.callPackage ./order-up-verifier-package.nix { };
in
# Signs the coding account in through the same launchers, sandbox and proxy
# its sessions use, and checks one model turn per provider.
pkgs.writeShellApplication {
  name = "factory-coder-login";
  runtimeInputs = [ pkgs.coreutils pkgs.gawk pkgs.gnused pkgs.getent pkgs.jq orderUpVerifier ];
  text = ''
    manifest=${manifest}
    ${builtins.readFile ./factory-coder-login.sh}
  '';
}
