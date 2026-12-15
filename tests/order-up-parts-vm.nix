{ pkgs, factoryModule }:
let
  orderUpVerifier = pkgs.callPackage ../nix/order-up-verifier-package.nix { };
  scenario = pkgs.writeText "factory-parts-rust.py" ''
    """Exercise real Rust order-up-verifier parts, cgroup limits, and Rust lab-gate-cleanup in a VM."""
    import json, os, shutil, subprocess, tempfile, time, uuid
    from pathlib import Path

    def gone(pid):
        try:
            return Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()[0] == "Z"
        except FileNotFoundError:
            return True

    def stop_unit(unit):
        uid = os.getuid()
        group = Path(f"/sys/fs/cgroup/user.slice/user-{uid}.slice/user@{uid}.service/app.slice") / unit
        cleanup = str(Path(shutil.which("lab-gate-cleanup")).resolve())
        for _ in range(30):
            subprocess.run(["systemctl", "--user", "stop", unit], capture_output=True)
            try:
                events = dict(line.split() for line in (group / "cgroup.events").read_text().splitlines())
                populated = events.get("populated") != "0"
            except FileNotFoundError:
                populated = False
            if not populated:
                return
            subprocess.run(
                ["/run/wrappers/bin/sudo", "-k", "-n", cleanup],
                input=json.dumps({"unit": unit}), text=True, capture_output=True,
            )
            time.sleep(0.2)
        raise AssertionError(f"Unit {unit} cgroup remained populated")

    verifier = str(Path(shutil.which("paseo-factory-check")).resolve())
    cleanup = str(Path(shutil.which("lab-gate-cleanup")).resolve())
    inputs = Path("/var/lib/paseo-factory/inputs")

    with tempfile.TemporaryDirectory() as temporary:
        root = Path(temporary)
        os.chdir(root)
        secret = Path.home() / "operator-secret"
        secret.write_text("must-not-reach-repository-code")
        os.environ["OPERATOR_SECRET_FIXTURE"] = secret.read_text()

        for mode in ("pass", "cancel", "controller-stop"):
            cancel = mode != "pass"
            repo = root / mode
            repo.mkdir()
            rid = str(uuid.uuid4())
            marker = Path("/tmp") / ("factory-cancel-" + rid)
            receipt_file = inputs / f"{rid}-1-candidate-verification-1-parts.json"

            first = "\n".join([
                "import os, pwd, subprocess, time",
                "from pathlib import Path",
                "assert pwd.getpwuid(os.getuid()).pw_name == 'factory-check'",
                "assert 'OPERATOR_SECRET_FIXTURE' not in os.environ",
                f"denied = subprocess.run(['/run/wrappers/bin/sudo', '-n', {cleanup!r}], input='{{\"unit\":\"lab-gate-denied-fixture.service\"}}', text=True, capture_output=True, timeout=5)",
                "assert denied.returncode != 0, 'repository code could invoke privileged gate cleanup'",
                "try:",
                "    Path('/home/operator/operator-secret').read_text()",
                "except PermissionError:",
                "    pass",
                "else:",
                "    raise AssertionError('operator credential was readable')",
                "try:",
                f"    Path({str(receipt_file)!r}).write_text('forged')",
                "except PermissionError:",
                "    pass",
                "else:",
                "    raise AssertionError('candidate could forge the controller receipt')",
                "child = subprocess.Popen(['sleep', '300'], start_new_session=True)",
                "Path('child').write_text(str(child.pid))",
            ]) + "\n"
            if cancel:
                first += f"Path({str(marker)!r}).write_text(str(child.pid)); Path({str(marker)!r}).chmod(0o644)\ntime.sleep(300)\n"
            second = "\n".join([
                "from pathlib import Path",
                "pid = Path('child').read_text()",
                "process = Path('/proc') / pid / 'stat'",
                "assert not process.exists() or process.read_text().rsplit(')', 1)[1].split()[0] == 'Z', 'previous phase left an orphan'",
                "group = Path('/sys/fs/cgroup') / Path('/proc/self/cgroup').read_text().split('0::', 1)[1].strip().lstrip('/')",
                "assert (group / 'memory.max').read_text().strip() == str(1024**3)",
                "quota, period = map(int, (group / 'cpu.max').read_text().split())",
                "assert quota == period",
                "print('bounded phase and cleanup verified', flush=True)",
            ]) + "\n"
            manifest = ["version = 2", "[stages.gate]", 'name = "Gate"', 'trigger = ["verification"]', 'argv = ["false"]']
            for name, code in (("build", first), ("tests", second)):
                manifest += [
                    f"[stages.gate.phases.{name}]",
                    f'name = "{name}"',
                    "argv = " + json.dumps(["python3", "-c", code]),
                    "mem_per_shard_gb = 1",
                    "jobs_per_shard = 1",
                    'fixtures = "checkout"',
                ]
            (repo / ".orderup.toml").write_text("\n".join(manifest) + "\n")

            def git(*args):
                return subprocess.check_output(["git", "-C", str(repo), *args], text=True).strip()

            git("init", "-q")
            git("add", ".orderup.toml")
            git("-c", "user.name=Fixture", "-c", "user.email=fixture@example.invalid", "commit", "-qm", "fixture")
            head = git("rev-parse", "HEAD")
            bundle = inputs / (rid + "-1-candidate.bundle")
            git("bundle", "create", str(bundle), "HEAD")
            bundle.chmod(0o640)

            planned = json.loads(subprocess.check_output([
                "${orderUpVerifier}/bin/order-up-verifier", "plan",
                "--data-dir", "${../factory}", "--repo", str(repo), "--target", "demo", "--rev", head,
            ], text=True))

            IDENTITY_KEYS = (
                "run_id", "attempt", "round", "generation", "base", "head",
                "phase", "target_id", "profile_hash", "stage_hash", "bundle", "stage",
            )

            def make_req(part_index):
                return {
                    "run_id": rid, "attempt": 1, "bundle": str(bundle), "target_id": "demo",
                    "profile_hash": planned["profile_hash"], "stage_hash": planned["stage_hash"],
                    "head": head, "base": head, "expected_stages": ["gate"],
                    "part": part_index, "result_format": 1,
                }

            def write_receipt(req, completed):
                identity = {k: req[k] for k in IDENTITY_KEYS if k in req}
                receipt_file.write_text(json.dumps({
                    "version": 1, "identity": identity, "completed": completed,
                }) + "\n")
                receipt_file.chmod(0o640)

            write_receipt(make_req(0), [])

            def run_part(part_index, watch_cancel=False):
                unit = f"lab-gate-{uuid.uuid4().hex}.service"
                req = make_req(part_index)
                argv = [
                    "systemd-run", "--user", "--wait", "--pipe", "--collect", "--quiet",
                    "--same-dir", "--expand-environment=no", "--service-type=exec",
                    f"--unit={unit}",
                    "-p", "MemoryMax=1G", "-p", "MemorySwapMax=0", "-p", "OOMPolicy=kill",
                    "-p", "CPUQuota=100%", "-p", "KillMode=control-group", "-p", "TimeoutStopSec=15s",
                    "-p", "BindsTo=paseo-factory.service", "-p", "After=paseo-factory.service",
                    "-p", f"ExecStopPost=-/run/wrappers/bin/sudo -k -n {cleanup} --unit {unit}",
                    "--", "/run/wrappers/bin/sudo", "-k", "-n", "-u", "factory-check", verifier,
                ]
                proc = subprocess.Popen(argv, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
                proc.stdin.write(json.dumps(req))
                proc.stdin.close()
                try:
                    if watch_cancel:
                        deadline = time.monotonic() + 45
                        while not marker.exists():
                            assert proc.poll() is None, (proc.returncode, proc.stdout.read(), proc.stderr.read())
                            assert time.monotonic() < deadline, "timed out waiting for child marker"
                            time.sleep(0.05)
                        if mode == "controller-stop":
                            subprocess.run(["systemctl", "--user", "stop", "paseo-factory.service"], check=True)
                            proc.wait(timeout=30)
                        else:
                            stop_unit(unit)
                            proc.wait(timeout=30)
                        return proc.returncode, proc.stdout.read(), proc.stderr.read()
                    out, err = proc.communicate(timeout=60)
                    return proc.returncode, out, err
                finally:
                    stop_unit(unit)

            if not cancel:
                rc1, out1, err1 = run_part(0)
                assert rc1 == 0, (rc1, out1, err1)
                res1 = json.loads(out1.strip().splitlines()[-1])
                assert res1["passed"] is True and res1["part"] == 0, res1
                write_receipt(make_req(1), [["gate", "build"]])
                rc2, out2, err2 = run_part(1)
                assert rc2 == 0, (rc2, out2, err2)
                res2 = json.loads(out2.strip().splitlines()[-1])
                assert res2["passed"] is True and res2["part"] == 1, res2
                assert "bounded phase and cleanup verified" in err2, err2
            else:
                if mode == "controller-stop":
                    subprocess.run(["systemctl", "--user", "start", "paseo-factory.service"], check=True)
                rc, out, err = run_part(0, watch_cancel=True)
                assert rc != 0, (rc, out, err)
                deadline = time.monotonic() + 10
                pid = int(marker.read_text())
                while not gone(pid) and time.monotonic() < deadline:
                    time.sleep(0.05)
                assert gone(pid), f"{mode}: cancelled worker left a descendant pid={pid}"
        print("FACTORY_PARTS_VM_PASS", flush=True)
  '';
in
pkgs.testers.runNixOSTest {
  name = "factory-verification-parts";
  nodes.machine = {
    imports = [ factoryModule ];
    services.order-up = { enable = true; user = "operator"; };
    system.stateVersion = "26.05";
    virtualisation.memorySize = 1536;
    virtualisation.cores = 2;
    services.factory-coder.codex = pkgs.writeShellScriptBin "codex" "exit 1";
    services.factory-coder.claude = pkgs.writeShellScriptBin "claude" "exit 1";
    users.users.operator = { isNormalUser = true; homeMode = "0700"; };
    environment.systemPackages = [ pkgs.git pkgs.python3 ];
    systemd.user.services.paseo-factory = {
      wantedBy = [ "default.target" ];
      serviceConfig.ExecStart = "${pkgs.coreutils}/bin/sleep infinity";
    };
  };
  testScript = ''
    machine.start()
    machine.wait_for_unit("multi-user.target")
    machine.succeed("loginctl enable-linger operator")
    uid = machine.succeed("id -u operator").strip()
    machine.wait_for_unit("user@" + uid + ".service")
    operator = "runuser -u operator -- env XDG_RUNTIME_DIR=/run/user/" + uid + " "
    machine.succeed(operator + "systemctl --user start paseo-factory.service")
    machine.succeed(operator + "${pkgs.python3}/bin/python3 ${scenario}", timeout=180)
  '';
}
