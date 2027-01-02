# KVM VM check proving order up's turnkey all-in-one NixOS module boots
# order up server (8741), order up board (8740), managed Paseo daemon (6767),
# and local Lific issue tracker/inbox (8383) together with zero manual setup.
{ pkgs, allInOneModule }:

pkgs.testers.runNixOSTest {
  name = "order-up-all-in-one";

  nodes.machine = { pkgs, ... }: {
    imports = [ allInOneModule ];

    virtualisation = {
      memorySize = 2048;
      cores = 2;
    };

    users.users.operator = {
      isNormalUser = true;
      group = "users";
      home = "/home/operator";
      createHome = true;
    };

    services.order-up.user = "operator";
    services.order-up.verifier.projectsFile = pkgs.writeText "site-projects.toml"
      ("# site registry\n" + builtins.readFile ../kitchen/projects.toml);
    services.order-up.verifier.monitoringFile = pkgs.writeText "site-monitoring.toml"
      ("# site monitors\n" + builtins.readFile ../kitchen/monitoring.toml);
    services.order-up.verifier.manifestsDir = pkgs.writeTextDir "site-demo.toml"
      "# site fallback manifest\nversion = 2\n";
    services.order-up-cook.codex = pkgs.writeShellScriptBin "codex" "exit 1";
    services.order-up-cook.claude = pkgs.writeShellScriptBin "claude" "exit 1";
    system.stateVersion = "26.05";

    environment.systemPackages = [ pkgs.curl pkgs.sqlite ];
  };

  testScript = ''
    import json

    machine.start()
    machine.wait_for_unit("multi-user.target")

    # Each role owns a private directory that the other cannot enter.
    cook_uid = machine.succeed("id -u order-up-cook").strip()
    expo_uid = machine.succeed("id -u order-up-expo").strip()
    assert cook_uid != expo_uid and "0" not in (cook_uid, expo_uid)
    for user, own, other in [
        ("order-up-cook", "/var/lib/order-up-cook/home", "/var/lib/paseo-kitchen/checks"),
        ("order-up-expo", "/var/lib/paseo-kitchen/checks", "/var/lib/order-up-cook/home"),
    ]:
        machine.succeed(f"runuser -u {user} -- test -w {own}")
        machine.fail(f"runuser -u {user} -- test -x {other}")

    verifier = machine.succeed("readlink -f $(command -v order-up-expo)").strip()
    data = verifier.rsplit("/", 2)[0] + "/share/order-up"
    machine.succeed(f"grep -Fx '# site registry' {data}/projects.toml")
    machine.succeed(f"grep -Fx '# site monitors' {data}/monitoring.toml")
    machine.succeed(f"grep -Fx '# site fallback manifest' {data}/manifests/site-demo.toml")

    uid = machine.succeed("id -u operator").strip()
    machine.wait_for_unit(f"user@{uid}.service")
    op = f"runuser -u operator -- env XDG_RUNTIME_DIR=/run/user/{uid} DBUS_SESSION_BUS_ADDRESS=unix:path=/run/user/{uid}/bus "

    # 1. Generated 0600 secrets outside /nix/store.
    for secret in [
        "/var/lib/order-up/secrets/paseo.env",
        "/var/lib/order-up/secrets/lific-admin-password",
    ]:
        mode = machine.succeed(f"stat -c %a {secret}").strip()
        assert mode == "600", f"{secret} mode was {mode}"

    # 2. Local Lific daemon is healthy, initialized its DB, and serves HTTP on 127.0.0.1:8383.
    machine.wait_for_unit("lific.service")
    machine.wait_for_open_port(8383)
    machine.succeed("test -s /var/lib/lific/lific.db")
    machine.succeed("test -f /var/lib/lific/initialized")
    lific_status = machine.succeed("curl -s -o /dev/null -w '%{http_code}' http://127.0.0.1:8383/").strip()
    assert lific_status in ("200", "301", "302", "307", "308"), f"unexpected Lific status: {lific_status}"
    machine.succeed("command -v lific")
    machine.succeed("command -v order-up-lific-mcp")

    # 3. Managed Paseo daemon is active on 127.0.0.1:6767 with order up & Lific env wired.
    machine.wait_for_unit("paseo.service")
    machine.wait_for_open_port(6767)
    paseo_env = machine.succeed("systemctl show paseo.service -p Environment --value")
    assert "ORDER_UP_SERVER_API=http://127.0.0.1:8741" in paseo_env, paseo_env
    assert "ORDER_UP_BOARD_API=http://127.0.0.1:8740/api/board.json" in paseo_env, paseo_env
    assert "ORDER_UP_LIFIC_URL=http://127.0.0.1:8383" in paseo_env, paseo_env
    machine.succeed("grep -q '## Lific work tracking' /etc/lab-agents/AGENTS.md")

    # 4. order up server (8741, read-write) & builder board (8740) are up and serving JSON/HTML.
    machine.wait_until_succeeds(op + "systemctl --user is-active order-up-server.service", timeout=30)
    machine.wait_for_open_port(8741)
    ready = machine.succeed("curl -fsS http://127.0.0.1:8741/ready")
    assert "ok" in ready.lower(), ready

    machine.wait_until_succeeds(op + "systemctl --user is-active order-up-board.service", timeout=30)
    machine.wait_for_open_port(8740)
    board = json.loads(machine.succeed("curl -fsS http://127.0.0.1:8740/api/board.json"))
    assert isinstance(board, dict), board

    # 5. Isolation: paseo-agents.slice exists and order-up-server runs outside paseo.service.
    slice_mem = machine.succeed(op + "systemctl --user show paseo-agents.slice -p MemoryMax --value").strip()
    assert slice_mem not in ("", "infinity"), f"paseo-agents.slice MemoryMax missing: {slice_mem}"
    srv_cg = machine.succeed(op + "systemctl --user show order-up-server.service -p ControlGroup --value").strip()
    assert f"user@{uid}.service" in srv_cg and "paseo.service" not in srv_cg, srv_cg
  '';
}
