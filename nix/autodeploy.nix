{ config, lib, pkgs, ... }:
# Runs order up's pure-Rust user-space auto-deployer as a systemd user timer for
# services.order-up.user, outside paseo.service. Builds run through lab-gate;
# NixOS host modules under nix/ are never auto-deployed.
let
  cfg = config.services.order-up;
  auto = cfg.autodeploy;
  autodeployPkg = pkgs.callPackage ./order-up-autodeploy-package.nix { };
  toolPath = lib.makeBinPath (
    [
      pkgs.git
      pkgs.gnutar
      pkgs.openssh
      pkgs.coreutils
      pkgs.systemd
      config.nix.package
    ]
    ++ lib.optional (cfg.paseo.package != null) cfg.paseo.package
  );
  baseArgs = [
    "--repo" auto.repo
    "--branch" auto.branch
    "--plugin-dir" auto.pluginDir
    (if cfg.server.enable then "--server-enabled" else "--no-server-enabled")
    "--server-port" (toString cfg.server.port)
    (if auto.boardEnabled then "--board-enabled" else "--no-board-enabled")
    "--board-port" (toString auto.boardPort)
    "--host-revision-file" auto.hostRevisionFile
    "--nix-bin" "${config.nix.package}/bin/nix"
  ];
  mkCli = name: pkgs.writeShellScriptBin name ''
    set -eu
    if [ "$(${pkgs.coreutils}/bin/id -un)" != ${lib.escapeShellArg cfg.user} ]; then
      printf '%s: run as %s\n' ${lib.escapeShellArg name} ${lib.escapeShellArg cfg.user} >&2
      exit 1
    fi
    local_bin=""
    if [ -n "''${HOME:-}" ]; then
      local_bin="''${HOME}/.local/bin:"
    fi
    export PATH="''${local_bin}${toolPath}:/run/wrappers/bin:/run/current-system/sw/bin''${PATH:+:$PATH}"
    exec ${lib.getExe autodeployPkg} \
      ${lib.escapeShellArgs baseArgs} "$@"
  '';
  cli = mkCli "order-up-autodeploy";
  legacyOrderupCli = mkCli "orderup-autodeploy";
in
{
  imports = [ ./options.nix ];

  config = lib.mkMerge [
    {
      assertions = [
        {
          assertion = !auto.enable || cfg.enable;
          message = "services.order-up.autodeploy.enable requires services.order-up.enable.";
        }
        {
          assertion = !auto.enable || !auto.boardEnabled || cfg.board.enable;
          message = "services.order-up.autodeploy.boardEnabled requires services.order-up.board.enable.";
        }
        {
          assertion = !auto.enable || (!(lib.hasInfix ".." auto.branch) && !(lib.hasSuffix "/" auto.branch));
          message = "services.order-up.autodeploy.branch must not contain '..' or end with '/'.";
        }
      ];
    }
    (lib.mkIf (cfg.enable && auto.enable) {
      users.users.${cfg.user}.linger = lib.mkDefault true;

      environment.systemPackages = [ cli legacyOrderupCli ];

      systemd.user.services.order-up-autodeploy = {
        description = "Auto-deploy order up user-space components from ${auto.branch}";
        after = [ "network-online.target" ];
        # Timer-driven oneshot build (up to 35m): never stop/restart synchronously
        # during `switch-to-configuration`, or NixOS activation can time out waiting
        # on a full rebuild. The next timer tick picks up the new unit cleanly.
        restartIfChanged = false;
        stopIfChanged = false;
        unitConfig.ConditionUser = cfg.user;
        serviceConfig = {
          Type = "oneshot";
          ExecStart = "${cli}/bin/order-up-autodeploy run";
          TimeoutStartSec = "35min";
          Nice = 10;
          UMask = "0077";
          NoNewPrivileges = true;
        };
      };

      systemd.user.timers.order-up-autodeploy = {
        description = "Poll order up ${auto.branch} for user-space auto-deploy";
        wantedBy = [ "timers.target" ];
        unitConfig.ConditionUser = cfg.user;
        timerConfig = {
          OnBootSec = "2min";
          OnUnitInactiveSec = auto.interval;
          AccuracySec = "15s";
        };
      };
    })
  ];
}
