{ config, lib, pkgs, utils, ... }:
# Runs order up's unified web UI, loopback JSON API, and (when enabled) sole-writer
# Rust controller as a user service for the operator, outside paseo.service, bound
# to loopback only. A tunnel-only reverse proxy publishes the web UI.
let
  cfg = config.services.order-up;
  srv = cfg.server;
  # When autodeploy is enabled, run the user-managed Nix store binary pointed at
  # by ~/.local/state/order-up-autodeploy/current-server if it resolves to a
  # canonical /nix/store/<hash>-<name>/bin/{order-up-server,orderup-server} executable,
  # falling back to the NixOS-packaged binary otherwise. The NixOS unit always owns flags and sandbox.
  serverEntrypoint = pkgs.writeShellScript "order-up-server-entrypoint" ''
    set -eu
    link="''${HOME:-}/.local/state/order-up-autodeploy/current-server"
    if [ -n "''${HOME:-}" ] && [ -L "$link" ]; then
      for candidate in "$link/bin/order-up-server" "$link/bin/orderup-server"; do
        resolved=$(${pkgs.coreutils}/bin/readlink -e -- "$candidate" 2>/dev/null || true)
        if printf '%s\0' "$resolved" | LC_ALL=C ${pkgs.gnugrep}/bin/grep -Ezq '^/nix/store/[0-9a-df-np-sv-z]{32}-[A-Za-z0-9+._?-]+/bin/(order-up-server|orderup-server)$' && [ -x "$resolved" ] && [ -f "$resolved" ]; then
          exec "$resolved" "$@"
        fi
      done
    fi
    exec ${lib.getExe srv.package} "$@"
  '';
  serverExec = if cfg.autodeploy.enable then "${serverEntrypoint}" else (lib.getExe srv.package);
in
{
  imports = [ ./options.nix ];

  config = lib.mkMerge [
    {
      assertions = [
        {
          assertion = !srv.enable || cfg.enable;
          message = "services.order-up.server.enable requires services.order-up.enable.";
        }
        {
          assertion = !srv.controller || srv.readWrite;
          message = "services.order-up.server.controller requires services.order-up.server.readWrite = true.";
        }
        {
          assertion = !srv.controller || srv.configFile != null;
          message = "services.order-up.server.controller requires services.order-up.server.configFile.";
        }
      ];
    }
    (lib.mkIf (cfg.enable && srv.enable) {
      users.users.${cfg.user}.linger = lib.mkDefault true;

      systemd.user.services.order-up-server = {
        description =
          if srv.controller then
            "order up unified web UI, JSON API, and Rust controller"
          else if srv.readWrite then
            "order up unified read-write web UI and JSON API"
          else
            "order up unified read-only web UI and JSON API";
        wantedBy = [ "default.target" ];
        after = lib.optionals srv.controller [ "network-online.target" ];
        path =
          [ pkgs.systemd ]
          ++ lib.optionals srv.controller [
            pkgs.git
            pkgs.gh
            pkgs.gitleaks
            pkgs.openssh
          ];
        unitConfig.ConditionUser = cfg.user;
        serviceConfig = {
          Type = "simple";
          ExecStart = utils.escapeSystemdExecArgs (
            [
              serverExec
              "--listen" "127.0.0.1:${toString srv.port}"
              "--policy" srv.policyFile
            ]
            ++ lib.optionals srv.readWrite [ "--read-write" ]
            ++ lib.optionals srv.controller [ "--controller" "--config" srv.configFile ]
            ++ lib.optionals (srv.dbPath != null) [ "--db" srv.dbPath ]
            ++ lib.optionals (srv.forecastsDbPath != null) [ "--forecasts-db" srv.forecastsDbPath ]
            ++ lib.optionals (srv.projectsFile != null) [ "--projects" srv.projectsFile ]
            ++ lib.concatMap (host: [ "--allow-host" host ]) srv.allowedHosts
            ++ lib.optionals (srv.paseoUrl != null) [ "--paseo-url" srv.paseoUrl ]
            ++ lib.optionals (cfg.hostAlias != null) [ "--host-alias" cfg.hostAlias ]
            ++ lib.optionals (cfg.publicUrl != null) [ "--public-url" cfg.publicUrl ]
          );
          Restart = "on-failure";
          RestartSec = "2s";
          TimeoutStopSec = if srv.controller then "30" else "10";
          MemoryMax = srv.memoryMax;
          # Controller mode runs sudo -n -u factory-check paseo-factory-check and
          # needs /run/wrappers/bin + /run/current-system/sw/bin on PATH.
          NoNewPrivileges = !srv.controller;
          UMask = "0077";
        } // lib.optionalAttrs srv.controller {
          Environment = [
            "PATH=/run/wrappers/bin:/run/current-system/sw/bin"
          ];
        };
      };
    })
  ];
}
