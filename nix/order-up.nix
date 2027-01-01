{ config, lib, pkgs, ... }:
let
  cfg = config.services.order-up;
  user = cfg.user;
  source = ../kitchen;
  orderUpGate = pkgs.callPackage ./order-up-gate-package.nix { };
  cleanup = pkgs.writeShellScriptBin "lab-gate-cleanup" ''
    exec ${orderUpGate}/bin/order-up-gate gate-cleanup ${lib.escapeShellArg user} "$@"
  '';
  builderSlot = pkgs.writeShellScriptBin "builder-slot" ''
    exec ${orderUpGate}/bin/order-up-gate builder-slot "$@"
  '';
  verifier = import ./verifier.nix {
    inherit pkgs source;
    inherit (cfg.verifier)
      projectsFile
      monitoringFile
      manifestsDir
      cacheBackend
      mbxPackage
      mbxMaxTotalSize
      mbxMinFreeSize
      mbxShareWorkspaceRoot
      ;
  };
in {
  imports = [ ./options.nix ./agent-tools.nix ./paseo.nix ./lific.nix ./order-up-cook.nix ./order-up-board.nix ./order-up-server.nix ./autodeploy.nix ];

  config = lib.mkIf cfg.enable {
    assertions = [{
      assertion = cfg.verifier.cacheBackend != "mbx" || cfg.verifier.mbxPackage != null;
      message = "services.order-up.verifier.mbxPackage must be set when cacheBackend = \"mbx\".";
    }];
    environment.etc."lab-agents/AGENTS.md".text = lib.mkAfter ''

      ## Builder reservation

      - Before any build, test, lint, mutation run, or Nix eval, run `builder-slot`. Exit 75, missing helper, or read error = reserved: do not start build work, change the reservation, or stop/signal/take locks from its owner.
      - Only the owner's explicit confirmation releases a reservation (not elapsed time or idle gaps). After release, admit work through the kitchen controller or `lab-gate` without nesting lock wrappers. Read-only inspection, editing, inbox, and monitoring remain available.
    '';
    # The operator starts sessions through Paseo. Workers run under separate accounts.
    # The verifier and the reserved coding account have separate identities.
    users.groups.kitchen-read = { };
    users.groups.order-up-expo = { };
    users.users.${user}.extraGroups = [ "kitchen-read" ];
    users.users.order-up-expo = {
      isSystemUser = true;
      group = "order-up-expo";
      extraGroups = [ "kitchen-read" "kvm" ];
      home = "/var/lib/paseo-kitchen/checks";
      createHome = true;
    };
    environment.systemPackages = [ verifier cleanup builderSlot pkgs.gitleaks ];
    systemd.tmpfiles.rules = [
      "d /var/lib/paseo-kitchen 0755 root root -"
      "d /var/lib/paseo-kitchen/inputs 2750 ${user} kitchen-read -"
      "d /var/lib/paseo-kitchen/checks 0700 order-up-expo order-up-expo -"
    ];
    security.sudo.extraRules = [{
      users = [ user ]; runAs = "order-up-expo";
      commands = map (name: { command = "${verifier}/bin/${name}"; options = [ "NOPASSWD" ]; }) [ "order-up-expo" "order-up-review-browser" ];
    } {
      users = [ user ]; runAs = "root";
      commands = [{ command = "${cleanup}/bin/lab-gate-cleanup"; options = [ "NOPASSWD" ]; }];
    }];
  };
}
