{ pkgs, kitchenModule }:
let
  fixture = import ./fixtures/browser-form/package.nix { inherit pkgs; };
  orderUpVerifier = pkgs.callPackage ../nix/order-up-verifier-package.nix { };
  scenario = pkgs.writeText "order-up-browser-acceptance.py" ''
    import json, os, shutil, stat, subprocess, tempfile, threading, uuid
    from pathlib import Path

    verifier = str(Path(shutil.which("order-up-expo")).resolve())
    review_target = str(Path(shutil.which("order-up-review-browser")).resolve())
    inputs = Path("/var/lib/paseo-kitchen/inputs")
    shared_work = Path("/var/lib/order-up-cook/work")

    def prepare_review_checkout(run_id, session, base, bundle):
        dest = shared_work / run_id / "1" / "review" / session
        flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
        fd = os.open(shared_work, flags)
        try:
            for name in dest.parent.relative_to(shared_work).parts:
                try:
                    os.mkdir(name, mode=0o700, dir_fd=fd)
                except FileExistsError:
                    pass
                child = os.open(name, flags, dir_fd=fd)
                os.close(fd)
                fd = child
                os.fchmod(fd, 0o2750)
            os.mkdir(dest.name, mode=0o700, dir_fd=fd)
        finally:
            os.close(fd)
        os.umask(0o027)
        git = ["env", "GIT_CONFIG_NOSYSTEM=1", "GIT_CONFIG_GLOBAL=/dev/null", "GIT_TEMPLATE_DIR=",
               "git", "-c", "core.hooksPath=/dev/null"]
        subprocess.run([*git, "clone", "--no-local", "--no-checkout", str(bundle), str(dest)], check=True)
        subprocess.run([*git, "config", "core.hooksPath", "/dev/null"], cwd=dest, check=True)
        subprocess.run([*git, "checkout", "--detach", base], cwd=dest, check=True)
        for parent, dirs, files, dfd in os.fwalk(dest):
            if Path(parent) == dest:
                dirs.remove(".git")
            for name in files:
                mode = os.stat(name, dir_fd=dfd, follow_symlinks=False).st_mode
                if stat.S_ISREG(mode):
                    os.chmod(name, (mode & 0o700) | 0o040 | ((mode & 0o100) >> 3), dir_fd=dfd)
            if Path(parent) != dest:
                os.fchmod(dfd, 0o2750)
        os.chmod(dest, 0o2750)
        return dest

    with tempfile.TemporaryDirectory() as directory:
        repo = Path(directory)
        def git(*args):
            return subprocess.check_output(["git", "-C", directory, *args], text=True).strip()
        def commit(message):
            git("add", ".")
            git("-c", "user.name=Fixture", "-c", "user.email=fixture@example.org", "commit", "-qm", message)
            return git("rev-parse", "HEAD")

        git("init", "-q")
        repo.joinpath(".orderup.toml").write_text("\n".join([
            "version = 2",
            "[stages.build]",
            'name = "Build fixture"',
            'trigger = ["verification"]',
            'argv = ["cp", "${fixture}/bin/order-up-form-fixture", "./server"]',
            "[app]",
            'start = ["./server"]',
            'ready_url = "http://127.0.0.1:9301/ready"',
            "[app.criteria]",
            'page = [{open="/"}, {expect_visible="#name"}]',
            'save = [{open="/"}, {fill="#name",value="OrderUp"}, {click="button"}, {expect_text="#result",value="Saved OrderUp"}]',
        ]) + "\n")
        repo.joinpath("action.txt").write_text("/save")
        base = commit("base")

        for action, should_pass in [("/missing", False), ("/save", True)]:
            repo.joinpath("action.txt").write_text(action)
            head = commit(action)
            rid = str(uuid.uuid4())
            bundle = inputs / (rid + "-1-candidate.bundle")
            git("bundle", "create", str(bundle), "HEAD")
            bundle.chmod(0o640)
            planned = json.loads(subprocess.check_output([
                "${orderUpVerifier}/bin/order-up-verifier", "plan",
                "--data-dir", "${../kitchen}", "--repo", str(repo), "--target", "demo", "--rev", base,
            ], text=True))
            request = dict(
                run_id=rid, attempt=1, bundle=str(bundle), target_id="demo",
                profile_hash=planned["profile_hash"], stage_hash=planned["stage_hash"],
                head=head, base=base, expected_stages=planned["verification_stages"],
                browser={"page": 2, "save": 4}, result_format=1,
            )
            proc = subprocess.run(
                ["/run/wrappers/bin/sudo", "-k", "-n", "-u", "order-up-expo", verifier],
                input=json.dumps(request), text=True, capture_output=True, timeout=180,
            )
            result = json.loads(proc.stdout.strip().splitlines()[-1])
            if should_pass:
                assert proc.returncode == 0 and result["passed"] is True, (proc.returncode, result, proc.stderr)
            else:
                assert proc.returncode == 20 and result["passed"] is False, (proc.returncode, result, proc.stderr)
                assert result["failed_stage"] == "order-up-ui-acceptance", result
                assert "BROWSER save: failed at step 4" in proc.stderr, proc.stderr
            assert result["head"] == head
            assert result["browser"] == {"page": 0, "save": 0 if should_pass else 4}, result
            print(result, flush=True)

            if should_pass:
                session = str(uuid.uuid4())
                checkout = prepare_review_checkout(rid, session, head, bundle)
                channel_dir = checkout / ".git" / "order-up-browser"
                channel_dir.mkdir(mode=0o2750)
                fifo = channel_dir / "requests"
                os.mkfifo(fifo, 0o660)
                os.chmod(fifo, 0o660)
                helper_sh = checkout / ".git" / "order-up-browser.sh"
                helper_sh.write_text(Path("${../kitchen}/review-browser.sh").read_text())
                helper_sh.chmod(0o640)

                launch = dict(
                    run_id=rid, attempt=1, checkout=result["browser_checkout"],
                    target_id="demo", base=base, head=head, tree=git("rev-parse", "HEAD^{tree}"),
                    profile_hash=planned["profile_hash"], stage_hash=planned["stage_hash"],
                )
                target_proc = subprocess.Popen(
                    ["/run/wrappers/bin/sudo", "-k", "-n", "-u", "order-up-expo", review_target],
                    stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
                )
                target_proc.stdin.write(json.dumps(launch) + "\n")
                target_proc.stdin.flush()
                ready = json.loads(target_proc.stdout.readline())
                assert ready.get("ready") is True, ready

                stop_evt = threading.Event()
                relay_err = []
                def relay():
                    try:
                        # Keep one read/write handle open so writers don't stall on EOF.
                        fd = os.open(fifo, os.O_RDWR)
                        with os.fdopen(fd, "r", buffering=1) as reader:
                            while not stop_evt.is_set():
                                line = reader.readline()
                                if not line or line.strip() == "__STOP__":
                                    break
                                req_id, payload = line.rstrip("\n").split("\t", 1)
                                target_proc.stdin.write(payload + "\n")
                                target_proc.stdin.flush()
                                reply_line = target_proc.stdout.readline()
                                tmp = channel_dir / (req_id + ".tmp")
                                tmp.write_text(reply_line)
                                tmp.chmod(0o640)
                                tmp.rename(channel_dir / (req_id + ".json"))
                    except Exception as exc:
                        relay_err.append(exc)

                t = threading.Thread(target=relay, daemon=True)
                t.start()
                try:
                    env = dict(os.environ, PASEO_AGENT_CWD=str(checkout))
                    response = subprocess.check_output(
                        ["order-up-cook-codex", "exercise-form"], env=env, text=True, timeout=150
                    )
                    results = list(map(json.loads, response.splitlines()))
                    assert results[0] == results[1] == {"step": 0}, results
                    assert results[2] == {"error": "invalid_input"}, results
                    assert results[3]["step"] == 0 and "Waiting" in results[3]["text"], results
                    assert results[4]["step"] == 0 and "Saved OrderUp" in results[4]["text"], results
                finally:
                    stop_evt.set()
                    with open(fifo, "w") as w:
                        w.write("__STOP__\n")
                    t.join(timeout=10)
                    target_proc.stdin.close()
                    target_proc.wait(timeout=30)
                assert not relay_err, relay_err
  '';
in pkgs.testers.runNixOSTest {
  name = "order-up-browser-acceptance";
  nodes.machine = {
    imports = [ kitchenModule ];
    services.order-up = {
      enable = true;
      user = "operator";
    };
    system.stateVersion = "26.05";
    virtualisation.memorySize = 1792;
    services.order-up-cook.codex = pkgs.writeShellScriptBin "codex" ''
      set -eu
      ask() { bash .git/order-up-browser.sh "$1"; }
      test "$1" = exercise-form
      test ! -w action.txt
      # The channel passes the .git overlay read-only: requests reach the
      # controller's FIFO, but the session cannot plant a reply.
      if touch .git/order-up-browser/forged.json 2>/dev/null; then exit 1; fi
      ask '{"op":"check","criterion":"page"}'
      ask '{"op":"check","criterion":"save"}'
      ask '{"op":"try","steps":[]}'
      ask '{"op":"try","steps":[{"open":"/"}],"inspect":"#result"}'
      ask '{"op":"try","steps":[{"open":"/"},{"fill":"//input[@id=\"name\"]","value":"OrderUp"},{"click":"form >> role=button[name=\"Save\"]"},{"expect_text":"p:has-text(\"Saved OrderUp\")","value":"Saved OrderUp"}],"inspect":"text=Saved OrderUp"}'
    '';
    services.order-up-cook.claude = pkgs.writeShellScriptBin "claude" "exit 1";
    users.users.operator.isNormalUser = true;
    environment.systemPackages = [ pkgs.git ];
    systemd.services.browser-host-listener = {
      wantedBy = [ "multi-user.target" ];
      serviceConfig.ExecStart = "${pkgs.python3}/bin/python3 -m http.server 9412 --bind 127.0.0.1";
    };
  };
  testScript = ''
    machine.start()
    machine.wait_for_open_port(9412)
    machine.succeed("touch /run/order-up-fixture-host")
    machine.succeed("runuser -u operator -- ${pkgs.python3}/bin/python3 ${scenario}",timeout=420)
    machine.fail("pgrep -f '^./server$'", "ss -ltnH | grep ':9301 '")
  '';
}
