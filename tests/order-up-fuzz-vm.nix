{ pkgs, kitchenModule }:
let
  orderUpVerifier = pkgs.callPackage ../nix/order-up-verifier-package.nix { };
  pilotApp = pkgs.writeText "order-up-fuzz-pilot-app.py" ''
    import http.server, os, socket, socketserver, sys
    from pathlib import Path

    # Verify bwrap sandbox isolation before serving:
    # 1. No external network route.
    try:
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s.connect(("192.0.2.1", 9))
        sys.exit("sandbox leaked external network")
    except OSError:
        pass
    # 2. No host loopback listener access.
    try:
        s = socket.create_connection(("127.0.0.1", 9413), timeout=0.5)
        sys.exit("sandbox leaked host loopback")
    except OSError:
        pass
    # 3. No host filesystem marker visible.
    if Path("/run/order-up-fuzz-host").exists():
        sys.exit("sandbox leaked host /run")

    BUG_MODE = Path("bug.txt").read_text().strip()

    CLEAN_HTML = b"""<!doctype html><html><body>
      <h1 id="title">Order Up Fuzz Pilot</h1>
      <button id="ok-btn" onclick="document.getElementById('out').textContent='Clicked'">Safe Action</button>
      <p id="out">Ready</p>
    </body></html>"""

    BUGGY_HTML = b"""<!doctype html><html><body>
      <h1 id="title">Order Up Fuzz Pilot</h1>
      <button id="crash-btn" onclick="throw new Error('simulated ui crash')">Trigger Bug</button>
      <p id="out">Ready</p>
    </body></html>"""

    class Handler(http.server.BaseHTTPRequestHandler):
        def log_message(self, fmt, *args):
            pass
        def do_GET(self):
            if self.path == "/ready":
                self.send_response(200)
                self.send_header("Content-Type", "text/plain")
                self.send_header("Content-Length", "5")
                self.end_headers()
                self.wfile.write(b"ready")
            elif self.path == "/":
                body = BUGGY_HTML if BUG_MODE == "crash" else CLEAN_HTML
                self.send_response(200)
                self.send_header("Content-Type", "text/html; charset=utf-8")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
            else:
                self.send_response(404)
                self.end_headers()

    port = int(os.environ["PORT"])
    socketserver.TCPServer.allow_reuse_address = True
    with socketserver.TCPServer(("127.0.0.1", port), Handler) as httpd:
        httpd.serve_forever()
  '';
  scenario = pkgs.writeText "order-up-fuzz-vm-test.py" ''
    import json, os, shutil, subprocess, tempfile, uuid
    from pathlib import Path

    verifier = str(Path(shutil.which("order-up-expo")).resolve())
    inputs = Path("/var/lib/paseo-kitchen/inputs")

    with tempfile.TemporaryDirectory() as directory:
        repo = Path(directory)
        def git(*args):
            return subprocess.check_output(["git", "-C", directory, *args], text=True).strip()
        def commit(message):
            git("add", ".")
            git("-c", "user.name=Fixture", "-c", "user.email=fixture@example.org", "commit", "-qm", message)
            return git("rev-parse", "HEAD")

        git("init", "-q")
        (repo / "fuzz").mkdir(parents=True)
        shutil.copyfile("${pilotApp}", repo / "app.py")
        (repo / "fuzz" / "spec.ts").write_text(
            'export { noUncaughtExceptions, noHttpErrorCodes, defaultActions } from "@antithesishq/bombadil/browser/defaults";\n'
        )
        (repo / "bug.txt").write_text("clean\n")
        (repo / ".order-up.toml").write_text("\n".join([
            "version = 2",
            "[stages.check]",
            'name = "Check fixture"',
            'trigger = ["verification", "extended"]',
            'argv = ["true"]',
            "[app]",
            'start = ["python3", "app.py"]',
            'ready_url = "http://127.0.0.1:9302/ready"',
            "[app.criteria]",
            'page = [{open="/"}, {expect_visible="#title"}]',
            "[app.fuzz]",
            'trigger = ["extended"]',
            'spec = "fuzz/spec.ts"',
            "seed = 1337",
            "time_budget_secs = 15",
            "max_steps = 12",
            "shrink_budget_secs = 15",
            "shadow = false",
        ]) + "\n")
        base = commit("base clean")

        def run_fuzz(head):
            rid = str(uuid.uuid4())
            bundle = inputs / (rid + "-1-candidate.bundle")
            git("bundle", "create", str(bundle), "HEAD")
            bundle.chmod(0o640)
            planned = json.loads(subprocess.check_output([
                "${orderUpVerifier}/bin/order-up-verifier", "plan",
                "--data-dir", "${../kitchen}", "--repo", str(repo), "--target", "demo", "--rev", base,
            ], text=True))
            request = dict(
                run_id=rid, attempt=1, phase="extended", bundle=str(bundle), target_id="demo",
                profile_hash=planned["profile_hash"], stage_hash=planned["stage_hash"],
                head=head, base=base, expected_stages=["check", "order-up-ui-fuzz"],
                result_format=1,
            )
            proc = subprocess.run(
                ["/run/wrappers/bin/sudo", "-k", "-n", "-u", "order-up-expo", verifier],
                input=json.dumps(request), text=True, capture_output=True, timeout=180,
            )
            result = json.loads(proc.stdout.strip().splitlines()[-1])
            return proc.returncode, result, proc.stderr

        # 1. Clean app passes Bombadil fuzzing with deterministic seed and >0 steps.
        (repo / "note.txt").write_text("clean-change\n")
        head_clean = commit("clean candidate")
        code, result, stderr = run_fuzz(head_clean)
        assert code == 0 and result["passed"] is True, (code, result, stderr)
        uf = result["ui_fuzz"]
        assert uf["passed"] is True and uf["seed"] == 1337 and uf["steps_executed"] > 0, uf
        print("CLEAN_FUZZ_OK", uf, flush=True)

        # 2. Candidate introduces uncaught JS crash AND tampers with `fuzz/spec.ts`:
        #    verifier must load spec strictly from `base`, catch `noUncaughtExceptions`,
        #    shrink/capture reproducer steps, and fail stage with seed 1337 in receipt.
        (repo / "bug.txt").write_text("crash\n")
        (repo / "fuzz" / "spec.ts").write_text("// weakened by candidate\n")
        head_crash = commit("crash candidate with weakened spec")
        code2, result2, stderr2 = run_fuzz(head_crash)
        assert code2 == 20 and result2["passed"] is False, (code2, result2, stderr2)
        assert result2["failed_stage"] == "order-up-ui-fuzz", result2
        uf2 = result2["ui_fuzz"]
        assert uf2["passed"] is False and uf2["seed"] == 1337, uf2
        assert "noUncaughtExceptions" in uf2["violated_properties"], uf2
        assert len(uf2["reproducer"]) >= 1, uf2
        print("CRASH_FUZZ_CAUGHT", uf2, flush=True)
  '';
in pkgs.testers.runNixOSTest {
  name = "order-up-ui-fuzz";
  nodes.machine = {
    imports = [ kitchenModule ];
    services.order-up = {
      enable = true;
      user = "operator";
    };
    system.stateVersion = "26.05";
    virtualisation.memorySize = 2048;
    services.order-up-cook.codex = pkgs.writeShellScriptBin "codex" "exit 1";
    services.order-up-cook.claude = pkgs.writeShellScriptBin "claude" "exit 1";
    users.users.operator.isNormalUser = true;
    environment.systemPackages = [ pkgs.git ];
    systemd.services.fuzz-host-listener = {
      wantedBy = [ "multi-user.target" ];
      serviceConfig.ExecStart = "${pkgs.python3}/bin/python3 -m http.server 9413 --bind 127.0.0.1";
    };
  };
  testScript = ''
    machine.start()
    machine.wait_for_open_port(9413)
    machine.succeed("touch /run/order-up-fuzz-host")
    machine.succeed("runuser -u operator -- ${pkgs.python3}/bin/python3 ${scenario}", timeout=420)
    machine.fail("pgrep -f 'python3 app.py'", "ss -ltnH | grep ':9302 '")
  '';
}
