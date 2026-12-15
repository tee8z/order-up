{ pkgs, factoryModule }:
# Proves the NixOS module for order up's builder board (nix/order-up-board.nix):
# runs as a user service for services.order-up.user outside paseo.service,
# enforces its MemoryMax, binds loopback only, queries live systemd user units
# and cgroup memory, enforces --allow-host against DNS rebinding, and stays
# read-only.
pkgs.testers.runNixOSTest {
  name = "factory-board";
  nodes.machine = {
    imports = [ factoryModule ];
    services.order-up = {
      enable = true;
      user = "operator";
      board = {
        enable = true;
        port = 8740;
        allowedHosts = [ "order-up.lab.example" ];
        paseoUrl = "https://paseo.lab.example";
        memoryMax = "128M";
      };
    };
    system.stateVersion = "26.05";
    virtualisation.memorySize = 1536;
    virtualisation.cores = 2;
    services.factory-coder.codex = pkgs.writeShellScriptBin "codex" "exit 1";
    services.factory-coder.claude = pkgs.writeShellScriptBin "claude" "exit 1";
    users.users.operator = { isNormalUser = true; homeMode = "0700"; };
    users.users.other = { isNormalUser = true; homeMode = "0700"; };
    environment.systemPackages = [ pkgs.iproute2 pkgs.python3 ];
    # A stand-in system service so the test can assert the board sits outside it
    # and can read paseo.service's cgroup memory.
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
    import time

    machine.start()
    machine.wait_for_unit("multi-user.target")
    machine.wait_for_unit("paseo.service")

    uid = machine.succeed("id -u operator").strip()
    # Linger comes from services.order-up.board; user@UID.service starts at boot.
    machine.wait_for_unit(f"user@{uid}.service")
    operator = f"runuser -u operator -- env XDG_RUNTIME_DIR=/run/user/{uid} "
    machine.wait_until_succeeds(
        operator + "systemctl --user is-active order-up-board.service",
        timeout=30,
    )
    machine.wait_for_open_port(8740)

    # ConditionUser keeps the board off any other account.
    other_uid = machine.succeed("id -u other").strip()
    machine.succeed("loginctl enable-linger other")
    machine.wait_for_unit(f"user@{other_uid}.service")
    other = f"runuser -u other -- env XDG_RUNTIME_DIR=/run/user/{other_uid} "
    other_state = machine.succeed(
        other + "systemctl --user show order-up-board.service -p ActiveState --value"
    ).strip()
    assert other_state == "inactive", f"unexpected state for other user: {other_state}"

    # Isolation: user manager cgroup (never paseo.service) and configured MemoryMax.
    props = machine.succeed(
        operator + "systemctl --user show order-up-board.service -p ControlGroup -p MemoryMax"
    )
    kv = dict(line.split("=", 1) for line in props.strip().splitlines() if "=" in line)
    cgroup = kv.get("ControlGroup", "")
    assert f"user@{uid}.service" in cgroup, f"not in user manager cgroup: {cgroup}"
    assert "paseo.service" not in cgroup, f"board ran inside paseo.service: {cgroup}"
    assert kv.get("MemoryMax") == str(128 * 1024 * 1024), f"unexpected MemoryMax: {kv}"

    # Loopback only.
    listeners = machine.succeed("ss -H -ltn 'sport = :8740'").strip().splitlines()
    assert listeners, "no listener on 8740"
    for line in listeners:
        local = line.split()[3]
        assert local == "127.0.0.1:8740", f"non-loopback listener: {line}"

    # Start a live user gate unit and seed a running claim plus a stopped waiter.
    machine.succeed(
        operator
        + "systemd-run --user --unit=lab-gate-vmtest.service --slice=app.slice "
        + "--property=MemoryAccounting=yes /run/current-system/sw/bin/sleep 300"
    )
    machine.wait_until_succeeds(
        operator + "systemctl --user is-active lab-gate-vmtest.service",
        timeout=15,
    )
    now = time.time()
    pool = "/home/operator/.local/state/lab-build/pool"
    machine.succeed(f"runuser -u operator -- mkdir -p {pool}")
    claim = json.dumps({
        "project": "example/order-up",
        "lane": "exclusive",
        "mem_gb": 1,
        "jobs": 2,
        "class": "normal",
        "priority": 50,
        "owner": "lab-gate-vmtest.service",
        "label": "vm smoke",
        "admitted_at": now - 30,
    })
    stale = json.dumps({
        "project": "example/order-up",
        "lane": "ordinary",
        "mem_gb": 1,
        "jobs": 1,
        "class": "normal",
        "priority": 50,
        "owner": "lab-gate-dead.service",
        "label": "stale waiter",
        "queued_at": now - 60,
        "order": 1,
    })
    agent_json = json.dumps({
        "id": "agent-coding",
        "title": "Implement work units",
        "provider": "antigravity",
        "runtimeInfo": {"model": "gemini-4-neon"},
        "cwd": "/home/operator/work",
        "lastStatus": "running",
        "requiresAttention": False,
        "internal": False,
    })
    seed = (
        f"import pathlib; "
        f"pathlib.Path({pool!r}, 'claim-vmtest.json').write_text({claim!r}); "
        f"pathlib.Path({pool!r}, 'wait-0001-dead.json').write_text({stale!r}); "
        f"paseo_dir = pathlib.Path('/home/operator/.paseo'); "
        f"(paseo_dir / 'agents' / 'ws').mkdir(parents=True, exist_ok=True); "
        f"(paseo_dir / 'server-id').write_text('srv_vmtest\\n'); "
        f"(paseo_dir / 'agents' / 'ws' / 'agent-coding.json').write_text({agent_json!r})"
    )
    machine.succeed(f"runuser -u operator -- python3 -c {shlex.quote(seed)}")

    # Probe HTTP inside the VM through a small Python snippet so headers and status codes are exact.
    probe = r"""
    import http.client, json

    def req(method, path, host):
        conn = http.client.HTTPConnection("127.0.0.1", 8740, timeout=5)
        conn.request(method, path, headers={"Host": host})
        resp = conn.getresponse()
        body = resp.read().decode("utf-8", "replace")
        conn.close()
        return resp.status, body

    status, body = req("GET", "/api/board.json", "order-up.lab.example")
    assert status == 200, (status, body)
    data = json.loads(body)
    assert data["running_count"] == 1, data
    assert data["waiting_count"] == 0, data
    assert data["coding_count"] == 1, data
    assert data["coding"][0]["paseo_url"] == "https://paseo.lab.example/h/srv_vmtest/agent/agent-coding", data
    assert data["paseo_memory_gb"] is not None and data["paseo_memory_gb"] > 0, data
    assert len(data["stale"]) == 1 and data["stale"][0]["owner"] == "lab-gate-dead.service", data
    item = data["layout"]["items"][0]
    assert item["title"] == "vm smoke", item
    assert item["memory_gb"] is not None and item["memory_gb"] > 0, item

    status, html = req("GET", "/", "order-up.lab.example")
    assert status == 200 and 'id="board"' in html and "vm smoke" in html, (status, html[:200])
    assert "Implement work units" in html and "https://paseo.lab.example/h/srv_vmtest/agent/agent-coding" in html, html[:400]

    status, _ = req("GET", "/assets/htmx-4.0.0.min.js", "order-up.lab.example")
    assert status == 200, status

    status, _ = req("GET", "/", "attacker.example")
    assert status == 421, status

    for path in ("/", "/api/board.json"):
        status, _ = req("POST", path, "order-up.lab.example")
        assert status == 405, (path, status)

    print("board-probe-ok")
    """
    out = machine.succeed(f"python3 -c {shlex.quote(probe)}").strip()
    assert out == "board-probe-ok", out

    # Read-only guarantee: the board never deletes stale tickets.
    machine.succeed(f"test -f {pool}/wait-0001-dead.json")
  '';
}
