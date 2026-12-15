{ pkgs, factoryModule }:
# Proves the NixOS module for order up's unified web server
# (nix/order-up-server.nix): runs as a user service for services.order-up.user
# outside paseo.service, enforces MemoryMax, binds loopback only, serves all
# read-only Maud + htmx views, composes order-up-board at /builder/, serves
# /ready, /metrics, and /api/v1/*, enforces --allow-host (421), and refuses
# every non-GET/HEAD method (405) while keeping runs.sqlite3 strictly read-only.
pkgs.testers.runNixOSTest {
  name = "factory-server";
  nodes.machine = {
    imports = [ factoryModule ];
    services.order-up = {
      enable = true;
      user = "operator";
      server = {
        enable = true;
        port = 8741;
        allowedHosts = [ "order-up.lab.example" ];
        paseoUrl = "https://paseo.lab.example";
        projectsFile = "/home/operator/.local/share/homelab/factory/projects.toml";
        memoryMax = "256M";
      };
    };
    system.stateVersion = "26.05";
    virtualisation.memorySize = 1536;
    virtualisation.cores = 2;
    services.order-up-cook.codex = pkgs.writeShellScriptBin "codex" "exit 1";
    services.order-up-cook.claude = pkgs.writeShellScriptBin "claude" "exit 1";
    users.users.operator = { isNormalUser = true; homeMode = "0700"; };
    users.users.other = { isNormalUser = true; homeMode = "0700"; };
    environment.systemPackages = [ pkgs.iproute2 pkgs.python3 ];
    systemd.services.paseo = {
      wantedBy = [ "multi-user.target" ];
      serviceConfig = {
        ExecStart = "${pkgs.coreutils}/bin/sleep infinity";
        MemoryAccounting = true;
      };
    };
  };
  testScript = ''
    import shlex

    machine.start()
    machine.wait_for_unit("multi-user.target")
    machine.wait_for_unit("paseo.service")

    uid = machine.succeed("id -u operator").strip()
    machine.wait_for_unit(f"user@{uid}.service")
    operator = f"runuser -u operator -- env XDG_RUNTIME_DIR=/run/user/{uid} "

    # Seed a realistic runs.sqlite3, projects.toml, live gate unit, and Paseo agent file.
    seed_script = r"""
    import json, pathlib, sqlite3, time

    home = pathlib.Path("/home/operator")
    state = home / ".local/state/paseo-lific-factory"
    state.mkdir(parents=True, exist_ok=True)
    db_path = state / "runs.sqlite3"
    conn = sqlite3.connect(db_path)
    conn.execute("PRAGMA journal_mode = WAL")
    schema = "\n".join([
      "CREATE TABLE settings (key TEXT PRIMARY KEY, value TEXT NOT NULL);",
      "CREATE TABLE kind_versions (kind TEXT NOT NULL, version INTEGER NOT NULL, definition TEXT NOT NULL, sha256 TEXT NOT NULL, recorded TEXT NOT NULL, PRIMARY KEY(kind, version));",
      "CREATE TABLE orders (id TEXT PRIMARY KEY, kind TEXT NOT NULL, kind_version INTEGER NOT NULL, kind_sha256 TEXT NOT NULL, inputs TEXT NOT NULL DEFAULT '[]', target_id TEXT NOT NULL DEFAULT ''' , title TEXT NOT NULL, state TEXT NOT NULL DEFAULT 'open', route_rev INTEGER NOT NULL DEFAULT 1, split_from TEXT, created TEXT NOT NULL, updated TEXT NOT NULL);",
      "CREATE TABLE order_issues (order_id TEXT NOT NULL, issue_id INTEGER NOT NULL, identifier TEXT NOT NULL, role TEXT NOT NULL, PRIMARY KEY(order_id, issue_id));",
      "CREATE TABLE order_routes (order_id TEXT NOT NULL, rev INTEGER NOT NULL, stations TEXT NOT NULL, created TEXT NOT NULL, PRIMARY KEY(order_id, rev));",
      "CREATE TABLE order_amendments (id TEXT PRIMARY KEY, order_id TEXT NOT NULL, action TEXT NOT NULL, from_rev INTEGER NOT NULL, to_rev INTEGER, detail TEXT NOT NULL DEFAULT '{}', actor TEXT NOT NULL, reason TEXT NOT NULL, at TEXT NOT NULL);",
      "CREATE TABLE station_evidence (id TEXT PRIMARY KEY, order_id TEXT NOT NULL, station_key TEXT NOT NULL, entry TEXT NOT NULL, payload TEXT NOT NULL DEFAULT '{}', actor TEXT NOT NULL, reason TEXT NOT NULL DEFAULT ''' , at TEXT NOT NULL);",
      "CREATE TABLE order_splits (order_id TEXT NOT NULL, rev INTEGER NOT NULL, identity TEXT NOT NULL, status TEXT NOT NULL, asks INTEGER NOT NULL DEFAULT 0, issue_id INTEGER, identifier TEXT, child_id TEXT, updated TEXT NOT NULL, PRIMARY KEY(order_id, rev));",
      "CREATE TABLE route_offers (order_id TEXT NOT NULL, kind TEXT NOT NULL, from_version INTEGER NOT NULL, to_version INTEGER NOT NULL, proposed_rev INTEGER, state TEXT NOT NULL DEFAULT 'offered', offered TEXT NOT NULL, decided_by TEXT, decided_at TEXT, reason TEXT, PRIMARY KEY(order_id, kind, to_version));",
      "CREATE TABLE runs (id TEXT PRIMARY KEY, issue_id INTEGER NOT NULL, identifier TEXT NOT NULL, title TEXT NOT NULL, instructions TEXT NOT NULL, fingerprint TEXT NOT NULL, stage TEXT NOT NULL, attempt INTEGER NOT NULL DEFAULT 1, created TEXT NOT NULL, updated TEXT NOT NULL, head TEXT, tree TEXT, agent_id TEXT, summary TEXT NOT NULL DEFAULT ''' , pr_url TEXT, cancel INTEGER NOT NULL DEFAULT 0, base TEXT, target_id TEXT NOT NULL DEFAULT 'order-up', profile_hash TEXT NOT NULL DEFAULT ''' , stage_id TEXT NOT NULL DEFAULT ''' , stage_hash TEXT, stage_spec TEXT, task_spec TEXT, feedback_parent TEXT, published_head TEXT, published_branch TEXT, order_id TEXT);",
      "CREATE TABLE run_transitions (run_id TEXT NOT NULL, attempt INTEGER NOT NULL, stage TEXT NOT NULL, stamp TEXT, PRIMARY KEY (run_id, attempt, stage));",
      "CREATE TABLE delivery_events (id INTEGER PRIMARY KEY, run_id TEXT NOT NULL, attempt INTEGER NOT NULL, stage TEXT NOT NULL, stamp TEXT NOT NULL, head TEXT, pr_url TEXT);",
      "CREATE TABLE rounds (id INTEGER PRIMARY KEY, run_id TEXT NOT NULL, attempt INTEGER NOT NULL, round INTEGER NOT NULL, kind TEXT NOT NULL, head TEXT, started TEXT, finished TEXT, outcome TEXT, detail TEXT, reviewer_provider TEXT);",
      "CREATE TABLE review_handles (round_id INTEGER PRIMARY KEY, session TEXT NOT NULL UNIQUE, deadline REAL NOT NULL, agent_id TEXT, reply TEXT);",
      "CREATE TABLE coding_sessions (run_id TEXT NOT NULL, attempt INTEGER NOT NULL, session TEXT NOT NULL UNIQUE, base TEXT NOT NULL, bundle TEXT NOT NULL, provider TEXT NOT NULL, model TEXT NOT NULL, preferences TEXT NOT NULL, deadline REAL NOT NULL, agent_id TEXT, coder_family TEXT, PRIMARY KEY (run_id, attempt));",
      "CREATE TABLE pending_coder_cleanup (session TEXT PRIMARY KEY, run_id TEXT NOT NULL, attempt INTEGER NOT NULL, provider TEXT NOT NULL, model TEXT NOT NULL, agent_id TEXT, manual INTEGER NOT NULL DEFAULT 0);",
      "CREATE TABLE released_coder_slots (session TEXT PRIMARY KEY, run_id TEXT NOT NULL, released TEXT NOT NULL);",
      "CREATE TABLE published_pr_times (run_id TEXT NOT NULL, attempt INTEGER NOT NULL, created_at TEXT NOT NULL, PRIMARY KEY (run_id, attempt));",
      "CREATE TABLE verifier_results (run_id TEXT NOT NULL, attempt INTEGER NOT NULL, generation INTEGER NOT NULL, result TEXT NOT NULL, PRIMARY KEY (run_id, attempt, generation));",
      "CREATE TABLE delivery_deployments (run_id TEXT NOT NULL, attempt INTEGER NOT NULL, target TEXT NOT NULL, revision TEXT NOT NULL, environment TEXT NOT NULL, observed_at REAL NOT NULL, PRIMARY KEY (run_id, attempt, target, revision, environment, observed_at));",
      "CREATE TABLE delivery_rollouts (source TEXT NOT NULL, app TEXT NOT NULL, target TEXT NOT NULL, repository TEXT NOT NULL, branch TEXT NOT NULL, environment TEXT NOT NULL, profile_hash TEXT NOT NULL, revision TEXT NOT NULL, sample_key REAL NOT NULL, started REAL, finished REAL, duration REAL, observed REAL NOT NULL, PRIMARY KEY (source, app, revision, sample_key));",
      "CREATE TABLE delivery_rollout_prs (repository TEXT NOT NULL, revision TEXT NOT NULL, url TEXT NOT NULL, PRIMARY KEY (repository, revision, url));",
      "CREATE TABLE starts (id INTEGER PRIMARY KEY, run_id TEXT, started TEXT);",
    ])
    conn.executescript(schema)
    kind_def = {
        "kind": "refit", "name": "Refit", "version": 1,
        "description": "Standard code refit.", "suggest_for": [], "inputs": [],
        "stations": [
            {"id": "queued", "name": "Queued", "type": "software.queue", "needs": [], "expects": [], "produces": ["run"], "decider": "controller"},
            {"id": "coding", "name": "Coding", "type": "software.build", "needs": ["run"], "expects": [], "produces": ["candidate"], "decider": "agent", "task": "implement"},
            {"id": "decision", "name": "Your call", "type": "software.decision", "needs": ["candidate"], "expects": [], "produces": ["approval"], "decider": "owner"},
        ],
    }
    route_entries = [{"key": st["id"], "origin": "kind", "station": st} for st in kind_def["stations"]]
    conn.execute("INSERT INTO kind_versions VALUES('refit', 1, ?, 'sha1', '2026-12-01T00:00:00Z')", (json.dumps(kind_def),))
    conn.execute("INSERT INTO orders(id, kind, kind_version, kind_sha256, target_id, title, state, route_rev, created, updated) VALUES('ord-vm', 'refit', 1, 'sha1', 'order-up', 'VM Server Check', 'open', 1, '2026-12-09T10:00:00Z', '2026-12-09T11:00:00Z')")
    conn.execute("INSERT INTO order_issues VALUES('ord-vm', 88, 'LAB-88', 'primary')")
    conn.execute("INSERT INTO order_routes VALUES('ord-vm', 1, ?, '2026-12-09T10:00:00Z')", (json.dumps(route_entries),))
    conn.execute("INSERT INTO runs(id, issue_id, identifier, title, instructions, fingerprint, stage, attempt, created, updated, head, summary, pr_url, target_id, order_id) VALUES('run-vm', 88, 'LAB-88', 'VM Server Check', 'test', 'fpvm', 'ready', 1, '2026-12-09T10:05:00Z', '2026-12-09T11:05:00Z', 'deadbeef1234', 'Ready in VM', 'https://github.com/example/order-up/pull/132', 'order-up', 'ord-vm')")
    conn.execute("INSERT INTO run_transitions VALUES('run-vm', 1, 'ready', '2026-12-09T11:05:00Z')")
    conn.execute("INSERT INTO settings VALUES('order_up_board', ?)", (json.dumps({"projects": [], "unfiled": [], "needsYou": [], "needsYouCount": 1, "observed": "2026-12-09T11:05:00Z"}),))
    conn.commit()
    conn.close()

    proj_dir = home / ".local/share/homelab/factory"
    proj_dir.mkdir(parents=True, exist_ok=True)
    (proj_dir / "projects.toml").write_text(
        'version = 2\n\n[targets.order-up]\nname = "order up"\nproject = "LAB"\n'
        'repository = "example/order-up"\nbranch = "main"\n'
        'status_context = "factory/verification"\ndeployment = "Manual."\n'
    )

    pool = home / ".local/state/lab-build/pool"
    pool.mkdir(parents=True, exist_ok=True)
    now = time.time()
    (pool / "claim-vm.json").write_text(json.dumps({
        "project": "example/order-up", "lane": "exclusive", "mem_gb": 1, "jobs": 2,
        "class": "normal", "priority": 50, "owner": "lab-gate-vmserver.service",
        "label": "server vm gate", "admitted_at": now - 20,
    }))
    """
    machine.succeed(f"runuser -u operator -- python3 -c {shlex.quote(seed_script)}")

    machine.succeed(
        operator
        + "systemd-run --user --unit=lab-gate-vmserver.service --slice=app.slice "
        + "--property=MemoryAccounting=yes /run/current-system/sw/bin/sleep 300"
    )
    machine.wait_until_succeeds(
        operator + "systemctl --user is-active lab-gate-vmserver.service",
        timeout=15,
    )

    # Restart once DB exists (in case it started before seeding) and wait for active + port 8741.
    machine.succeed(operator + "systemctl --user restart order-up-server.service")
    machine.wait_until_succeeds(
        operator + "systemctl --user is-active order-up-server.service",
        timeout=30,
    )
    machine.wait_for_open_port(8741)

    # ConditionUser keeps order-up-server off any other account.
    other_uid = machine.succeed("id -u other").strip()
    machine.succeed("loginctl enable-linger other")
    machine.wait_for_unit(f"user@{other_uid}.service")
    other = f"runuser -u other -- env XDG_RUNTIME_DIR=/run/user/{other_uid} "
    other_state = machine.succeed(
        other + "systemctl --user show order-up-server.service -p ActiveState --value"
    ).strip()
    assert other_state == "inactive", f"unexpected state for other user: {other_state}"

    # Isolation: user manager cgroup (never paseo.service) and MemoryMax.
    props = machine.succeed(
        operator + "systemctl --user show order-up-server.service -p ControlGroup -p MemoryMax"
    )
    kv = dict(line.split("=", 1) for line in props.strip().splitlines() if "=" in line)
    cgroup = kv.get("ControlGroup", "")
    assert f"user@{uid}.service" in cgroup, f"not in user manager cgroup: {cgroup}"
    assert "paseo.service" not in cgroup, f"server ran inside paseo.service: {cgroup}"
    assert kv.get("MemoryMax") == str(256 * 1024 * 1024), f"unexpected MemoryMax: {kv}"

    # Loopback only.
    listeners = machine.succeed("ss -H -ltn 'sport = :8741'").strip().splitlines()
    assert listeners, "no listener on 8741"
    for line in listeners:
        local = line.split()[3]
        assert local == "127.0.0.1:8741", f"non-loopback listener: {line}"

    # Probe HTTP views, composed builder-board, JSON API, /ready, /metrics, 421, and 405.
    probe = r"""
    import http.client, json

    def req(method, path, host, headers=None):
        conn = http.client.HTTPConnection("127.0.0.1", 8741, timeout=5)
        h = {"Host": host}
        if headers:
            h.update(headers)
        conn.request(method, path, headers=h)
        resp = conn.getresponse()
        body = resp.read().decode("utf-8", "replace")
        conn.close()
        return resp.status, dict(resp.getheaders()), body

    st, _, body = req("GET", "/ready", "127.0.0.1:8741")
    assert st == 200 and json.loads(body)["ready"] is True, (st, body)

    st, _, body = req("GET", "/metrics", "127.0.0.1:8741")
    assert st == 200 and "order_up_db_ready 1" in body and "order_up_builder_running 1" in body, (st, body)

    for path, needle in [
        ("/", "VM Server Check"),
        ("/", "order up"),
        ("/fragments/orders", 'id="orders-board"'),
        ("/flow", "Flow map"),
        ("/flow/refit?target=order-up", "Refit"),
        ("/orders/ord-vm", "ord-vm"),
        ("/runs/run-vm", "Logbook transitions"),
        ("/workstreams", "Workstreams"),
        ("/workstreams/LAB-88", "Workstream LAB-88"),
        ("/signals", "Signals &amp; health"),
        ("/builder/", "server vm gate"),
        ("/builder/board", "server vm gate"),
        ("/assets/htmx-4.0.0.min.js", "htmx"),
        ("/assets/order-up.css", "--accent"),
        ("/assets/orderup.css", "--accent"),
        ("/assets/board.css", ".builder"),
    ]:
        st, _, body = req("GET", path, "order-up.lab.example")
        assert st == 200 and needle in body, (path, st, body[:300])

    st, _, body = req("GET", "/api/v1/summary", "127.0.0.1:8741")
    assert st == 200
    summary = json.loads(body)
    assert summary["openOrders"] == 1 and summary["builderRunning"] == 1, summary

    st, _, body = req("GET", "/api/v1/orders/ord-vm", "127.0.0.1:8741")
    assert st == 200 and json.loads(body)["order"]["id"] == "ord-vm"

    st, _, _ = req("GET", "/", "attacker.example")
    assert st == 421, st

    for method in ("POST", "PUT", "DELETE", "PATCH"):
        for path in ("/", "/orders/ord-vm", "/api/v1/summary", "/builder/"):
            st, _, _ = req(method, path, "order-up.lab.example")
            assert st == 405, (method, path, st)

    print("server-probe-ok")
    """
    out = machine.succeed(f"python3 -c {shlex.quote(probe)}").strip()
    assert out == "server-probe-ok", out

    # Phase 2/3 verification: adopt-baseline migration on a full 0001_baseline DB,
    # --read-write --controller lock mutual exclusion, /api/v1/rpc, /api/v1/phase/activity,
    # and clean SIGTERM drain.
    rw_setup = r"""
    import json, pathlib, sqlite3
    home = pathlib.Path("/home/operator")
    rw_state = home / ".local/state/order-up-rw-test"
    rw_state.mkdir(parents=True, exist_ok=True)
    db_path = rw_state / "runs.sqlite3"
    conn = sqlite3.connect(db_path)
    conn.execute("PRAGMA journal_mode = WAL")
    conn.executescript(pathlib.Path("${../crates/order-up-db/migrations/0001_baseline.up.sql}").read_text())
    conn.commit()
    conn.close()
    key_file = rw_state / "lific.key"
    key_file.write_text("dummy-test-key\n")
    key_file.chmod(0o600)
    (rw_state / "config.json").write_text(json.dumps({
        "state": str(rw_state),
        "lific_url": "http://127.0.0.1:1",
        "key_file": str(key_file),
        "owner": "operator",
        "projects_file": str(home / ".local/share/homelab/factory/projects.toml"),
        "min_free_disk_bytes": 0,
        "tick_seconds": 60,
    }))
    """
    machine.succeed(f"runuser -u operator -- python3 -c {shlex.quote(rw_setup)}")
    server_bin = machine.succeed(
        operator + "systemctl --user show order-up-server.service -p ExecStart --value"
    )
    # Extract executable path from ExecStart ({ path=... ; argv[]=... })
    bin_path = server_bin.split("path=", 1)[1].split(" ", 1)[0].strip()

    machine.succeed(
        f"runuser -u operator -- {shlex.quote(bin_path)} migrate adopt-baseline "
        f"--database /home/operator/.local/state/order-up-rw-test/runs.sqlite3"
    )

    machine.succeed(
        operator
        + "systemd-run --user --unit=order-up-controller-test.service --slice=app.slice "
        + f"{shlex.quote(bin_path)} --listen 127.0.0.1:8742 --read-write --controller "
        + "--config /home/operator/.local/state/order-up-rw-test/config.json "
        + "--allow-host order-up.lab.example"
    )
    machine.wait_until_succeeds(
        operator + "systemctl --user is-active order-up-controller-test.service",
        timeout=30,
    )
    machine.wait_for_open_port(8742)

    # Second controller on the same state directory must fail fast on controller.lock.
    machine.fail(
        f"runuser -u operator -- {shlex.quote(bin_path)} --listen 127.0.0.1:8743 --read-write --controller "
        + "--config /home/operator/.local/state/order-up-rw-test/config.json"
    )

    rw_probe = r"""
    import http.client, json

    def req(method, path, host, body=None, headers=None):
        conn = http.client.HTTPConnection("127.0.0.1", 8742, timeout=5)
        h = {"Host": host}
        if headers:
            h.update(headers)
        data = None
        if body is not None:
            data = json.dumps(body).encode("utf-8")
            h["Content-Type"] = "application/json"
        conn.request(method, path, body=data, headers=h)
        resp = conn.getresponse()
        raw = resp.read().decode("utf-8", "replace")
        conn.close()
        return resp.status, raw

    st, raw = req("GET", "/ready", "127.0.0.1:8742")
    assert st == 200, (st, raw)
    ready = json.loads(raw)
    assert ready["ready"] is True and ready["mode"] == "controller", ready

    # Missing X-Order-Up-Local rejected with 403
    st, _ = req("POST", "/api/v1/rpc", "127.0.0.1:8742", {"action": "coder_slots"})
    assert st == 403, st

    # Loopback RPC with X-Order-Up-Local succeeds
    st, raw = req("POST", "/api/v1/rpc", "127.0.0.1:8742", {"action": "coder_slots"}, {"X-Order-Up-Local": "1"})
    assert st == 200 and json.loads(raw) == [], (st, raw)

    # Phase activity write + clear succeeds over loopback
    act = {
        "run_id": "run-vm", "attempt": 1, "target": "order-up",
        "revision": "deadbeef1234", "pid": 1234, "boot": "vm-boot-1",
        "started": "2026-12-09T11:05:00Z",
    }
    st, raw = req("POST", "/api/v1/phase/activity", "127.0.0.1:8742", act, {"X-Order-Up-Local": "1"})
    assert st == 200 and json.loads(raw)["ok"] is True, (st, raw)
    st, raw = req("DELETE", "/api/v1/phase/activity", "127.0.0.1:8742", act, {"X-Order-Up-Local": "1"})
    assert st == 200 and json.loads(raw)["ok"] is True, (st, raw)

    # WriterObserver metrics reflect committed writes through sole-writer, and durable receipt
    # lookup endpoint responds cleanly (404 on unknown UUID, 400 on invalid UUID).
    st, raw = req("GET", "/metrics", "127.0.0.1:8742")
    assert st == 200, (st, raw)
    metrics_map = {}
    for line in raw.splitlines():
        if line and not line.startswith("#"):
            k, _, v = line.partition(" ")
            metrics_map[k] = v
    assert int(metrics_map["order_up_writer_active"]) >= 0, metrics_map
    assert int(metrics_map['order_up_writer_outcomes_total{outcome="committed"}']) >= 2, metrics_map
    st, _ = req("GET", "/api/v1/operations/11111111-1111-4111-8111-111111111111", "127.0.0.1:8742")
    assert st == 404, st
    st, _ = req("GET", "/api/v1/operations/not-a-uuid", "127.0.0.1:8742")
    assert st == 400, st

    print("controller-probe-ok")
    """
    out2 = machine.succeed(f"python3 -c {shlex.quote(rw_probe)}").strip()
    assert out2 == "controller-probe-ok", out2

    # Clean SIGTERM drain exits 0 and checkpoints WAL cleanly (no leftover -wal bytes).
    machine.succeed(operator + "systemctl --user stop order-up-controller-test.service")
    result = machine.succeed(
        operator + "systemctl --user show order-up-controller-test.service -p Result --value"
    ).strip()
    assert result in ("success", ""), f"unexpected stop result: {result}"
    machine.succeed(
        "test ! -s /home/operator/.local/state/order-up-rw-test/runs.sqlite3-wal"
    )
  '';
}
