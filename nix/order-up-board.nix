{ config, lib, pkgs, utils, ... }:
# Runs order up's read-only builder board as a user service for the operator,
# outside paseo.service, bound to loopback only. A tunnel-only reverse proxy
# publishes it.
let
  cfg = config.services.order-up;
  board = cfg.board;
  # When autodeploy is enabled, run the user-managed Nix store binary pointed at
  # by ~/.local/state/order-up-autodeploy/current-board if it resolves to a
  # canonical /nix/store/<hash>-<name>/bin/{order-up-board,orderup-board,builder-board} executable,
  # and fall back to the NixOS-packaged binary otherwise. The NixOS unit always owns
  # the flags (--listen, --allow-host, --policy, --paseo-url) and sandbox settings.
  boardEntrypoint = pkgs.writeShellScript "order-up-board-entrypoint" ''
    set -eu
    link="''${HOME:-}/.local/state/order-up-autodeploy/current-board"
    if [ -n "''${HOME:-}" ] && [ -L "$link" ]; then
      for candidate in "$link/bin/order-up-board" "$link/bin/orderup-board" "$link/bin/builder-board"; do
        resolved=$(${pkgs.coreutils}/bin/readlink -e -- "$candidate" 2>/dev/null || true)
        if printf '%s\0' "$resolved" | LC_ALL=C ${pkgs.gnugrep}/bin/grep -Ezq '^/nix/store/[0-9a-df-np-sv-z]{32}-[A-Za-z0-9+._?-]+/bin/(order-up-board|orderup-board|builder-board)$' && [ -x "$resolved" ] && [ -f "$resolved" ]; then
          exec "$resolved" "$@"
        fi
      done
    fi
    exec ${lib.getExe board.package} "$@"
  '';
  boardExec = if cfg.autodeploy.enable then "${boardEntrypoint}" else (lib.getExe board.package);
in
{
  imports = [ ./options.nix ];

  config = lib.mkMerge [
    {
      assertions = [{
        assertion = !board.enable || cfg.enable;
        message = "services.order-up.board.enable requires services.order-up.enable.";
      }];
    }
    (lib.mkIf (cfg.enable && board.enable) {
      # Keep the operator's user manager running at boot so the board answers
      # without an interactive login session.
      users.users.${cfg.user}.linger = lib.mkDefault true;

      systemd.user.services.order-up-board = {
        description = "order up read-only builder queue board";
        wantedBy = [ "default.target" ];
        path = [ pkgs.systemd ];
        unitConfig.ConditionUser = cfg.user;
        serviceConfig = {
          Type = "simple";
          ExecStart = utils.escapeSystemdExecArgs (
            [
              boardExec
              "--listen" "127.0.0.1:${toString board.port}"
              "--policy" board.policyFile
            ]
            ++ lib.concatMap (host: [ "--allow-host" host ]) board.allowedHosts
            ++ lib.optionals (board.paseoUrl != null) [ "--paseo-url" board.paseoUrl ]
          );
          Restart = "on-failure";
          RestartSec = "2s";
          MemoryMax = board.memoryMax;
          NoNewPrivileges = true;
          UMask = "0077";
        };
      };
    })
  ];
}
