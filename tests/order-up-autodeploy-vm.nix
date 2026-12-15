{ pkgs, factoryModule }:
# Proves order up's user-space auto-deployer module (nix/autodeploy.nix) and
# builder-board runtime entrypoint (nix/order-up-board.nix):
# - installs the timer/service and CLI for services.order-up.user only;
# - runs outside paseo.service under user@UID.service and never restarts paseo;
# - switches order-up-board.service to a second Nix store package via
#   current-board and rejects symlinks outside /nix/store (including paths with
#   embedded newlines), falling back to the NixOS-packaged binary;
# - runs end-to-end deploy, idempotent noop, nix/ pending detection, systemd
#   service execution (NoNewPrivileges=true, UMask=0077), rollback, and post-
#   rollback skip against a local bare Git repo and live builder-board HTTP.
let
  baseBoard = pkgs.callPackage ../nix/order-up-board-package.nix { };
  baseServer = pkgs.callPackage ../nix/order-up-server-package.nix { };
  # Second distinct Nix store derivations wrapping the real binaries so the VM
  # proves ExecStart switched live store paths for both board and server.
  altBoard = pkgs.runCommand "order-up-board-alt-0.1.0" { } ''
    mkdir -p "$out/bin"
    cat > "$out/bin/order-up-board" <<'EOF'
    #!${pkgs.runtimeShell}
    touch "''${HOME}/.local/state/order-up-autodeploy/alt-board-ran"
    exec ${baseBoard}/bin/order-up-board "$@"
    EOF
    chmod 0755 "$out/bin/order-up-board"
  '';
  altServer = pkgs.runCommand "order-up-server-alt-0.1.0" { } ''
    mkdir -p "$out/bin"
    cat > "$out/bin/order-up-server" <<'EOF'
    #!${pkgs.runtimeShell}
    touch "''${HOME}/.local/state/order-up-autodeploy/alt-server-ran"
    exec ${baseServer}/bin/order-up-server "$@"
    EOF
    chmod 0755 "$out/bin/order-up-server"
  '';
  fakePaseo = pkgs.writeShellScriptBin "paseo" ''
    set -eu
    state="''${HOME}/.paseo/fake-plugin-status"
    status="running"
    if [ -f "$state" ]; then
      status=$(cat "$state")
    fi
    if [ "''${1:-}" = "plugin" ] && [ "''${2:-}" = "ls" ]; then
      printf '[{"id":"lific-inbox","path":"%s/repos/paseo-lific-factory","status":"%s"}]\n' "$HOME" "$status"
      exit 0
    fi
    if [ "''${1:-}" = "plugin" ] && [ "''${2:-}" = "reload" ]; then
      echo '{"ok":true}'
      exit 0
    fi
    exit 0
  '';
in
pkgs.testers.runNixOSTest {
  name = "factory-autodeploy";
  nodes.machine = {
    imports = [ factoryModule ];
    services.order-up = {
      enable = true;
      user = "operator";
      board = {
        enable = true;
        port = 8740;
        allowedHosts = [ "order-up.lab.example" ];
      };
      server = {
        enable = true;
        port = 8741;
        allowedHosts = [ "order-up.lab.example" ];
      };
      autodeploy = {
        enable = true;
        repo = "/var/tmp/order-up-origin.git";
        branch = "main";
        pluginDir = "/home/operator/repos/paseo-lific-factory";
        hostRevisionFile = "/var/tmp/host-order-up-revision";
        interval = "10min";
      };
    };
    system.stateVersion = "26.05";
    virtualisation.memorySize = 1536;
    virtualisation.cores = 2;
    services.factory-coder.codex = pkgs.writeShellScriptBin "codex" "exit 1";
    services.factory-coder.claude = pkgs.writeShellScriptBin "claude" "exit 1";
    users.users.operator = { isNormalUser = true; homeMode = "0700"; };
    users.users.other = { isNormalUser = true; homeMode = "0700"; };
    environment.systemPackages = [ pkgs.git pkgs.python3 fakePaseo ];
    systemd.services.paseo = {
      wantedBy = [ "multi-user.target" ];
      serviceConfig = {
        ExecStart = "${pkgs.coreutils}/bin/sleep infinity";
        MemoryAccounting = true;
      };
    };
  };
  testScript = ''
    import json
    import shlex

    alt_board = "${altBoard}"
    alt_server = "${altServer}"

    machine.start()
    machine.wait_for_unit("multi-user.target")
    machine.wait_for_unit("paseo.service")
    paseo_id_before = machine.succeed("systemctl show paseo.service -p InvocationID -p MainPID").strip()

    uid = machine.succeed("id -u operator").strip()
    machine.wait_for_unit(f"user@{uid}.service")
    op = f"runuser -u operator -- env XDG_RUNTIME_DIR=/run/user/{uid} DBUS_SESSION_BUS_ADDRESS=unix:path=/run/user/{uid}/bus "

    machine.wait_until_succeeds(
        op + "systemctl --user is-active order-up-board.service",
        timeout=30,
    )
    machine.wait_until_succeeds(
        op + "systemctl --user is-active order-up-autodeploy.timer",
        timeout=30,
    )
    machine.wait_for_open_port(8740)

    # Isolation: board runs in user@UID.service, never inside paseo.service.
    board_cg = machine.succeed(
        op + "systemctl --user show order-up-board.service -p ControlGroup --value"
    ).strip()
    assert f"user@{uid}.service" in board_cg and "paseo.service" not in board_cg, board_cg

    # ConditionUser keeps the timer off other users, and the CLI refuses non-operator users.
    other_uid = machine.succeed("id -u other").strip()
    machine.succeed("loginctl enable-linger other")
    machine.wait_for_unit(f"user@{other_uid}.service")
    other = f"runuser -u other -- env XDG_RUNTIME_DIR=/run/user/{other_uid} "
    other_timer = machine.succeed(
        other + "systemctl --user show order-up-autodeploy.timer -p ActiveState --value"
    ).strip()
    assert other_timer == "inactive", f"unexpected timer state for other: {other_timer}"
    machine.fail(other + "order-up-autodeploy status")

    # Seed plugin directory (preserving node_modules and .git) and test entrypoint security.
    setup_script = """
    set -eu
    mkdir -p /home/operator/repos/paseo-lific-factory/node_modules/keeppkg
    echo 'keep' > /home/operator/repos/paseo-lific-factory/node_modules/keeppkg/index.js
    mkdir -p /home/operator/repos/paseo-lific-factory/.git
    echo 'ref: refs/heads/main' > /home/operator/repos/paseo-lific-factory/.git/HEAD
    printf '{"id":"lific-inbox"}\n' > /home/operator/repos/paseo-lific-factory/paseo-plugin.json
    echo 'v0' > /home/operator/repos/paseo-lific-factory/index.client.tsx
    mkdir -p /home/operator/.paseo
    printf '{"pluginsEnabled":true}\n' > /home/operator/.paseo/config.json
    mkdir -p /home/operator/.local/state/order-up-autodeploy

    # Security test 1: symlink outside /nix/store must be ignored by order-up-board-entrypoint.
    mkdir -p /home/operator/evil/bin
    printf '#!/bin/sh\necho EVIL > /home/operator/evil-ran\nexit 1\n' > /home/operator/evil/bin/order-up-board
    chmod 0755 /home/operator/evil/bin/order-up-board
    ln -sfn /home/operator/evil /home/operator/.local/state/order-up-autodeploy/current-board
    """
    machine.succeed(op + f"bash -c {shlex.quote(setup_script)}")
    machine.succeed(op + "systemctl --user restart order-up-board.service")
    machine.wait_until_succeeds(
        op + "systemctl --user is-active order-up-board.service",
        timeout=20,
    )
    machine.fail("test -e /home/operator/evil-ran")

    # Security test 2 (B1): path containing an embedded newline + fake /nix/store second line must be ignored.
    newline_script = """
    import os, pathlib
    evil_dir = pathlib.Path("/home/operator/nl-evil\\n/nix/store/" + "0" * 32 + "-pwn")
    (evil_dir / "bin").mkdir(parents=True, exist_ok=True)
    bin_path = evil_dir / "bin/order-up-board"
    bin_path.write_text("#!/bin/sh\\necho NL_EVIL > /home/operator/nl-evil-ran\\nexit 1\\n")
    bin_path.chmod(0o755)
    link = pathlib.Path("/home/operator/.local/state/order-up-autodeploy/current-board")
    if link.is_symlink() or link.exists():
        link.unlink()
    os.symlink(str(evil_dir), str(link))
    """
    machine.succeed(op + f"python3 -c {shlex.quote(newline_script)}")
    machine.succeed(op + "systemctl --user restart order-up-board.service")
    machine.wait_until_succeeds(
        op + "systemctl --user is-active order-up-board.service",
        timeout=20,
    )
    machine.fail("test -e /home/operator/nl-evil-ran")
    machine.succeed(op + "rm -f /home/operator/.local/state/order-up-autodeploy/current-board")

    # Build a local bare git repo with two commits (commit 2 changes nix/ and plugin/).
    repo_script = """
    set -eu
    export GIT_AUTHOR_NAME=Test GIT_AUTHOR_EMAIL=test@example.test
    export GIT_COMMITTER_NAME=Test GIT_COMMITTER_EMAIL=test@example.test
    git init -q --bare -b main /var/tmp/order-up-origin.git
    work=$(mktemp -d)
    git init -q -b main "$work"
    git -C "$work" remote add origin /var/tmp/order-up-origin.git
    mkdir -p "$work/plugin" "$work/nix"
    printf '{"id":"lific-inbox"}\n' > "$work/plugin/paseo-plugin.json"
    echo 'v1' > "$work/plugin/index.client.tsx"
    echo '# nix v1' > "$work/nix/order-up-board.nix"
    git -C "$work" add -A
    git -C "$work" commit -q -m 'v1'
    git -C "$work" push -q origin main
    git -C "$work" rev-parse HEAD > /var/tmp/host-order-up-revision

    echo 'v2' > "$work/plugin/index.client.tsx"
    echo '# nix v2' > "$work/nix/order-up-board.nix"
    git -C "$work" add -A
    git -C "$work" commit -q -m 'v2'
    git -C "$work" push -q origin main
    git -C "$work" rev-parse HEAD > /var/tmp/sha2
    rm -rf "$work"
    """
    machine.succeed(op + f"bash -c {shlex.quote(repo_script)}")
    sha2 = machine.succeed("cat /var/tmp/sha2").strip()

    # Seed minimal runs.sqlite3 with real runs.stage column so order-up-server /ready
    # and order-up-autodeploy quiescence checks run against the production schema.
    seed_db = """
    import pathlib, sqlite3
    state = pathlib.Path("/home/operator/.local/state/paseo-lific-factory")
    state.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(state / "runs.sqlite3")
    conn.execute("PRAGMA journal_mode = WAL")
    conn.execute("CREATE TABLE IF NOT EXISTS settings (key TEXT PRIMARY KEY, value TEXT NOT NULL)")
    conn.execute("CREATE TABLE IF NOT EXISTS runs (id TEXT PRIMARY KEY, stage TEXT NOT NULL)")
    conn.execute(
        "INSERT OR REPLACE INTO settings (key, value) VALUES (?, ?)",
        ("execution_hold", '{"enabled":false}'),
    )
    conn.execute("INSERT OR REPLACE INTO runs (id, stage) VALUES ('parked-1', 'needs_you'), ('busy-1', 'coding')")
    conn.commit()
    conn.close()
    """
    machine.succeed(op + f"python3 -c {shlex.quote(seed_db)}")
    machine.succeed(op + "systemctl --user reset-failed order-up-server.service || true")
    machine.succeed(op + "systemctl --user restart order-up-server.service")
    machine.wait_until_succeeds(
        op + "systemctl --user is-active order-up-server.service",
        timeout=30,
    )
    machine.wait_for_open_port(8741)

    # Run order-up-autodeploy using local build hooks that link altServer + altBoard as Nix store outputs.
    # Exercise real quiescence checking (no --skip-controller): busy 'coding' run must defer deploy.
    run_cmd = (
        op
        + "order-up-autodeploy "
        + "--server-build-cmd=ln --server-build-cmd=-sfn "
        + f"--server-build-cmd={shlex.quote(alt_server)} "
        + "--server-build-cmd={out_link} "
        + "--board-build-cmd=ln --board-build-cmd=-sfn "
        + f"--board-build-cmd={shlex.quote(alt_board)} "
        + "--board-build-cmd={out_link} "
        + "run"
    )
    wait_out = machine.succeed(run_cmd).strip()
    assert wait_out == "waiting", f"expected waiting while coding run active, got: {wait_out!r}"
    wait_status = json.loads(machine.succeed(op + "order-up-autodeploy status --json"))
    assert "busy-1" in (wait_status.get("waiting") or {}).get("reason", ""), wait_status

    # Park the active run (needs_you must not block deploy) and verify rollout completes cleanly.
    clear_busy = """
    import sqlite3
    conn = sqlite3.connect("/home/operator/.local/state/paseo-lific-factory/runs.sqlite3")
    conn.execute("UPDATE runs SET stage = 'needs_you' WHERE id = 'busy-1'")
    conn.commit()
    conn.close()
    """
    machine.succeed(op + f"python3 -c {shlex.quote(clear_busy)}")
    machine.succeed(run_cmd)

    # Verify BOTH altServer and altBoard are actually executing inside their systemd units!
    machine.wait_until_succeeds("test -f /home/operator/.local/state/order-up-autodeploy/alt-server-ran", timeout=15)
    machine.wait_until_succeeds("test -f /home/operator/.local/state/order-up-autodeploy/alt-board-ran", timeout=15)
    assert machine.succeed("cat /home/operator/repos/paseo-lific-factory/index.client.tsx").strip() == "v2"
    assert machine.succeed("cat /home/operator/repos/paseo-lific-factory/node_modules/keeppkg/index.js").strip() == "keep"
    assert machine.succeed("cat /home/operator/repos/paseo-lific-factory/.git/HEAD").strip() == "ref: refs/heads/main"

    # Exercise the real systemd user unit (NoNewPrivileges=true, UMask=0077) on an idempotent noop pass!
    machine.succeed(op + "systemctl --user start order-up-autodeploy.service")
    svc_result = machine.succeed(
        op + "systemctl --user show order-up-autodeploy.service -p Result -p NoNewPrivileges --value"
    ).strip().splitlines()
    assert svc_result == ["success", "yes"], svc_result

    # Status reports deployed sha2, both store paths, and pending nix/ diff against host-order-up-revision.
    status_json = json.loads(machine.succeed(op + "order-up-autodeploy status --json"))
    assert status_json["deployed"]["revision"] == sha2, status_json
    assert status_json["deployed"]["nix_pending_files"] == ["nix/order-up-board.nix"], status_json
    assert status_json["current_server"] == alt_server, status_json
    assert status_json["current_board"] == alt_board, status_json
    assert status_json["rollback_available"] is True, status_json

    # Rollback restores v0 plugin and removes current-server & current-board (falling back to packaged bins).
    machine.succeed(op + "order-up-autodeploy --skip-controller rollback")
    assert machine.succeed("cat /home/operator/repos/paseo-lific-factory/index.client.tsx").strip() == "v0"
    assert machine.succeed("cat /home/operator/repos/paseo-lific-factory/node_modules/keeppkg/index.js").strip() == "keep"
    assert machine.succeed("cat /home/operator/repos/paseo-lific-factory/.git/HEAD").strip() == "ref: refs/heads/main"
    machine.fail("test -L /home/operator/.local/state/order-up-autodeploy/current-server")
    machine.fail("test -L /home/operator/.local/state/order-up-autodeploy/current-board")
    machine.wait_until_succeeds(
        op + "systemctl --user is-active order-up-server.service",
        timeout=15,
    )
    machine.wait_until_succeeds(
        op + "systemctl --user is-active order-up-board.service",
        timeout=15,
    )
    after_rb = json.loads(machine.succeed(op + "order-up-autodeploy status --json"))
    assert after_rb["last_attempt"]["result"] == "rolled_back", after_rb

    # Next pass skips the rolled-back commit instead of re-deploying it.
    machine.succeed(run_cmd)
    assert machine.succeed("cat /home/operator/repos/paseo-lific-factory/index.client.tsx").strip() == "v0"

    # paseo.service was never restarted across deploy or rollback.
    paseo_id_after = machine.succeed("systemctl show paseo.service -p InvocationID -p MainPID").strip()
    assert paseo_id_after == paseo_id_before, (paseo_id_before, paseo_id_after)
  '';
}
