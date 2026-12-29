{ pkgs, kitchenModule }:
let
  workspaceFixture = pkgs.writeText "workspace-fixture.py" ''
    import os, stat, subprocess, sys
    from pathlib import Path

    operation, role, run, session, base = sys.argv[1:]
    os.umask(0o077)
    shared = Path("/var/lib/order-up-cook/work")
    dest = shared / run / "1" / role / session
    bundle = Path("/var/lib/paseo-kitchen/inputs") / (run + "-1-base.bundle")
    if operation == "prepare":
        flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
        fd = os.open(shared, flags)
        try:
            for name in dest.parent.relative_to(shared).parts:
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
        writable = role == "implement"
        dmode = 0o2770 if writable else 0o2750
        for parent, dirs, files, dfd in os.fwalk(dest):
            if Path(parent) == dest:
                dirs.remove(".git")
            for name in files:
                mode = os.stat(name, dir_fd=dfd, follow_symlinks=False).st_mode
                if stat.S_ISREG(mode):
                    group = 0o060 if writable else 0o040
                    os.chmod(name, (mode & 0o700) | group | ((mode & 0o100) >> 3), dir_fd=dfd)
            if Path(parent) != dest:
                os.fchmod(dfd, dmode)
        os.chmod(dest, dmode)
        print(dest)
    else:
        patch = subprocess.check_output(["/run/current-system/sw/bin/order-up-cook-patch", str(dest)])
        sys.stdout.buffer.write(patch)
  '';
  providerProbe = provider: pkgs.writeScriptBin provider ''
    #!${pkgs.python3}/bin/python3 -I
    import json, os, socket, ssl, subprocess, sys
    from pathlib import Path
    from urllib.parse import urlparse
    if sys.argv[1:] == ["--version"]:
        print("${provider} probe")
    elif sys.argv[1:2] == ["https-via-proxy"]:
        host = sys.argv[2]
        parsed = urlparse(os.environ["HTTPS_PROXY"])
        raw = socket.create_connection((parsed.hostname, parsed.port), timeout=6)
        try:
            raw.sendall(f"CONNECT {host}:443 HTTP/1.1\r\nHost: {host}:443\r\n\r\n".encode("ascii"))
            resp = b""
            while b"\r\n\r\n" not in resp:
                chunk = raw.recv(4096)
                if not chunk:
                    break
                resp += chunk
            status_line = resp.split(b"\r\n", 1)[0].decode("ascii", "replace")
            if " 200 " not in status_line:
                print(status_line, file=sys.stderr)
                sys.exit(1)
            ctx = ssl._create_unverified_context()
            with ctx.wrap_socket(raw, server_hostname=host) as tls:
                tls.sendall(f"GET /health.txt HTTP/1.1\r\nHost: {host}\r\nConnection: close\r\n\r\n".encode("ascii"))
                body = b""
                while True:
                    chunk = tls.recv(4096)
                    if not chunk:
                        break
                    body += chunk
            http_status = body.split(b"\r\n", 1)[0].decode("ascii", "replace")
            if " 200 " not in http_status:
                print(http_status, file=sys.stderr)
                sys.exit(1)
            print(body.split(b"\r\n\r\n", 1)[-1].decode("utf-8", "replace").strip())
        finally:
            raw.close()
    else:
        cwd = Path.cwd()
        if sys.argv[1] == "edit":
            (cwd / "result").mkdir(exist_ok=True)
            (cwd / "result" / "answer.txt").write_text(sys.stdin.read())
            (cwd / "base.txt").write_text("updated\n")
            binary = cwd / "result" / "private.bin"
            binary.write_bytes(b"fixture\x00binary")
            binary.chmod(0o600)
        if sys.argv[1] == "git":
            print(subprocess.check_output(["git", "show", "HEAD:base.txt"], text=True).strip())
            subprocess.run(["git", "status", "--porcelain"], check=True, stdout=subprocess.DEVNULL)
            print(subprocess.check_output(["git", "diff", "--name-only"], text=True).strip())
            sys.exit(0)
        if sys.argv[1] == "write-metadata":
            (cwd / ".git" / "fixture").write_text("unexpected")
        if sys.argv[1] == "sandbox-mounts":
            # Claude Code's Bash sandbox creates these as mount points.
            (cwd / ".git" / "hooks").mkdir(exist_ok=True)
            (cwd / ".git" / "config.lock").touch()
            (cwd / ".git" / "config.worktree").touch()
        state = Path.home() / (".codex" if "${provider}" == "codex" else ".claude")
        (state / "fixture-state").touch()
        if "${provider}" == "codex":
            cfg_text = Path("/etc/codex/config.toml").read_text()
            provider_config = all(s in cfg_text for s in (
                "tool_output_token_limit = 6000",
                "model_auto_compact_token_limit = 200000",
                'model_verbosity = "low"',
                'model_reasoning_summary = "concise"',
                "sleep_tool = false",
            ))
        else:
            cfg_json = json.loads(Path("/etc/claude-code/managed-settings.json").read_text())
            pre_tool_hooks = cfg_json.get("hooks", {}).get("PreToolUse") or []
            guard_cmd = (
                pre_tool_hooks[0].get("hooks", [{}])[0].get("command", "")
                if pre_tool_hooks
                else ""
            )
            provider_config = (
                cfg_json.get("autoCompactWindow") == 200000
                and cfg_json.get("bashOutputMaxChars") == 12000
                and cfg_json.get("promptCacheTtl") == "5m"
                and cfg_json.get("subagentPromptCacheTtl") == "5m"
                and cfg_json.get("disableClaudeAiConnectors") is True
                and cfg_json.get("env", {}).get("CLAUDE_CODE_AUTO_COMPACT_WINDOW") == "200000"
                and cfg_json.get("env", {}).get("ENABLE_TOOL_SEARCH") == "true"
                and cfg_json.get("env", {}).get("MAX_MCP_OUTPUT_TOKENS") == "8000"
                and cfg_json.get("env", {}).get("CLAUDE_CODE_FILE_READ_MAX_OUTPUT_TOKENS") == "16000"
                and cfg_json.get("env", {}).get("CLAUDE_CODE_SUBAGENT_MODEL") == "sonnet"
                and cfg_json.get("env", {}).get("CLAUDE_CODE_SUBAGENT_EFFORT") == "medium"
                and cfg_json.get("env", {}).get("CLAUDE_CODE_SUBAGENT_PROMPT_CACHE_TTL") == "5m"
                and bool(guard_cmd)
                and Path(guard_cmd).is_file()
            )
        net_ifaces = [
            line.split(":", 1)[0].strip()
            for line in Path("/proc/net/dev").read_text().splitlines()[2:]
            if ":" in line
        ]
        try:
            with socket.create_connection(("127.0.0.1", 8080), timeout=1):
                host_http_reachable = True
        except OSError:
            host_http_reachable = False
        print(json.dumps({
            "uid": os.getuid(), "cwd": str(cwd), "proxy": os.environ["HTTPS_PROXY"],
            "net_ifaces": net_ifaces, "host_http_reachable": host_http_reachable,
            "token": os.environ.get("CLAUDE_CODE_OAUTH_TOKEN") == "fixture-model-token",
            "foreign_state": (Path.home() / (".claude" if "${provider}" == "codex" else ".codex")).exists(),
            "host_marker": Path("/run/host-marker").exists(), "host_db": Path("/nix/var/nix").exists(),
            "operator_env": "ORDER_UP_OPERATOR_FIXTURE" in os.environ,
            "other_workspace": (cwd.parent / "sibling-marker").exists(),
            "provider_config": provider_config,
        }))
  '';
in pkgs.testers.runNixOSTest {
  name = "order-up-cook-isolation";
  nodes.machine = { config, ... }: {
    imports = [ kitchenModule ];
    services.order-up = { enable = true; user = "operator"; };
    system.stateVersion = "26.05";
    virtualisation.memorySize = 768;
    services.order-up-cook.codex = providerProbe "codex";
    services.order-up-cook.claude = providerProbe "claude";
    users.users.operator = { isNormalUser = true; homeMode = "0700"; };
    environment.systemPackages = [ pkgs.curl pkgs.openssl pkgs.util-linux pkgs.gitMinimal ];
    # Serve the real policy names entirely inside the test VM.
    networking.hosts."192.0.2.44" = [ "chatgpt.com" "auth.openai.com" "api.anthropic.com" "platform.claude.com" "other.invalid" ];
    environment.etc."coder-test-proxy.conf".text = config.services.squid.configText;
    systemd.services.coder-test-tls = {
      wantedBy = [ "multi-user.target" ];
      after = [ "network.target" ];
      serviceConfig = {
        RuntimeDirectory = "coder-test-tls";
        WorkingDirectory = "/run/coder-test-tls";
        ExecStart = "${pkgs.openssl}/bin/openssl s_server -quiet -WWW -accept 0.0.0.0:443 -cert fixture.crt -key fixture.key";
      };
      preStart = ''
        ${pkgs.iproute2}/bin/ip address replace 192.0.2.44/32 dev lo
        ${pkgs.openssl}/bin/openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -noenc \
          -subj /CN=fixture -addext 'subjectAltName=DNS:chatgpt.com,DNS:auth.openai.com,DNS:api.anthropic.com,DNS:platform.claude.com,DNS:other.invalid,IP:192.0.2.44' \
          -keyout fixture.key -out fixture.crt
        echo order-up-model-fixture > health.txt
      '';
    };
    systemd.services.coder-test-other-port = {
      wantedBy = [ "multi-user.target" ];
      after = [ "coder-test-tls.service" ];
      requires = [ "coder-test-tls.service" ];
      serviceConfig = {
        WorkingDirectory = "/run/coder-test-tls";
        ExecStart = "${pkgs.openssl}/bin/openssl s_server -quiet -WWW -accept 0.0.0.0:8443 -cert fixture.crt -key fixture.key";
      };
    };
    systemd.services.coder-test-http = {
      wantedBy = [ "multi-user.target" ];
      serviceConfig.ExecStart = "${pkgs.python3}/bin/python3 -m http.server 8080 --bind ::";
    };
  };

  testScript = ''
    machine.start()
    machine.wait_for_unit("multi-user.target")
    machine.wait_for_unit("nftables.service")
    machine.wait_for_unit("coder-test-http.service")
    machine.wait_for_open_port(8080)

    account = machine.succeed("getent passwd order-up-cook").strip().split(":")
    assert account[5] == "/var/lib/order-up-cook/home" and account[6].endswith("/nologin"), account
    groups = machine.succeed("id -Gn order-up-cook").split()
    assert set(groups) == {"order-up-cook", "kitchen-work", "kitchen-read"}, groups
    coder = "runuser -u order-up-cook -- "
    operator = "runuser -u operator -- "
    inputs = "/var/lib/paseo-kitchen/inputs"
    work = "/var/lib/order-up-cook/work"
    machine.succeed(f"{operator} install -m 0640 /dev/null {inputs}/sample.bundle")
    machine.succeed(f"{coder} test -r {inputs}/sample.bundle")
    machine.fail(f"{coder} test -w {inputs}/sample.bundle", f"{coder} test -w {inputs}")
    machine.succeed(f"{coder} touch {account[5]}/preferences")
    machine.fail(f"{operator} test -x {account[5]}", f"{coder} test -x /home/operator")

    machine.succeed(f"{operator} mkdir -m 2770 {work}/job")
    machine.succeed(f"{coder} install -m 0660 /dev/null {work}/job/result")
    machine.succeed(f"{operator} test -w {work}/job/result")
    machine.fail(f"{coder} mv {work}/job {work}/renamed")

    import json
    run_id = "00000000-0000-4000-8000-000000000011"
    session = "00000000-0000-4000-8000-000000000012"
    machine.succeed("touch /run/host-marker")
    machine.succeed(f"{coder}sh -c 'umask 077; echo fixture-model-token > {account[5]}/claude-setup-token'")
    source = "/tmp/workspace-source"
    bundle = f"{inputs}/{run_id}-1-base.bundle"
    machine.succeed(f"{operator}sh -c 'git init -q {source}; cd {source}; echo tracked > base.txt; git add base.txt; git -c user.name=Fixture -c user.email=fixture@invalid commit -qm base; git bundle create {bundle} HEAD'")
    base = machine.succeed(f"{operator}git -C {source} rev-parse HEAD").strip()
    fixture = f"{operator}${pkgs.python3}/bin/python3 ${workspaceFixture}"
    def checkout(role):
        parent = f"{work}/{run_id}/1/{role}"
        dest = f"{parent}/{session}"
        prepare = f"{fixture} prepare {role} {run_id} {session} {base}"
        assert machine.succeed(prepare).strip() == dest
        machine.fail(prepare)
        machine.succeed(f"{operator}touch {parent}/sibling-marker", f"{operator}install -m 0660 /dev/null {dest}/.git/fixture")
        return dest
    writable = checkout("implement")
    readonly = checkout("review")
    coder_uid = int(account[2])
    def launch(provider, path):
        return operator + f"env ORDER_UP_OPERATOR_FIXTURE=private PASEO_AGENT_CWD={path} order-up-cook-{provider} "
    for provider in ("codex", "claude"):
        assert machine.succeed(operator + f"order-up-cook-{provider} --version").strip() == provider + " probe"
        request = launch(provider, writable)
        details = json.loads(machine.succeed("echo stdio-fixture | " + request + "edit"))
        assert details == {"uid": coder_uid, "cwd": writable, "proxy":"http://127.0.0.1:10841",
                           "net_ifaces": ["lo"], "host_http_reachable": False,
                           "token":provider == "claude", "foreign_state":False, "host_marker":False,
                           "host_db":False, "operator_env":False, "other_workspace":False, "provider_config":True}, details
        assert machine.succeed(f"{operator}cat {writable}/result/answer.txt").strip() == "stdio-fixture"
        assert machine.succeed(launch(provider, writable) + "git").split() == ["tracked", "base.txt"]
        assert machine.succeed(launch(provider, readonly) + "git").split() == ["tracked"]
        # .git is an overlay with a discarded upper layer. New entries, such as Claude
        # Code's sandbox mount points, succeed. Changing existing metadata needs a copy-up
        # that keeps the operator's owner, which the session cannot map, so it fails. Either
        # way nothing reaches the checkout's real metadata, which is checked below.
        machine.succeed(request + "sandbox-mounts", launch(provider, readonly) + "sandbox-mounts")
        machine.execute(request + "write-metadata")
        machine.fail(launch(provider, readonly) + "edit </dev/null", launch(provider, "/tmp") + "inspect")
    for checkout_path in (writable, readonly):
        machine.succeed(f"test ! -s {checkout_path}/.git/fixture", f"test ! -e {checkout_path}/.git/config.lock",
                        f"test ! -e {checkout_path}/.git/config.worktree")
    machine.succeed(f"test ! -e {readonly}/result")
    machine.fail(f"{operator}test -r {writable}/result/private.bin", f"{operator}order-up-cook-patch {readonly}")
    machine.succeed(f"{fixture} result implement {run_id} {session} {base} > /tmp/candidate.patch")
    machine.succeed(f"{operator}git -C {source} apply --index /tmp/candidate.patch")
    assert machine.succeed(f"{operator}cat {source}/base.txt {source}/result/answer.txt").split() == ["updated", "stdio-fixture"]
    machine.succeed(f"cmp {source}/result/private.bin {writable}/result/private.bin")
    assert machine.succeed(f"{operator}git -C {writable} diff --cached --name-only").strip() == ""
    # The first asset fits in scratch space but exceeds the patch limit. The
    # second exhausts scratch while Git is still adding its objects.
    for size, diagnostic in [(9, "Patch exceeds 8 MiB"), (66, "Could not stage changes in the 64 MiB temporary filesystem")]:
        machine.succeed(f"{operator}dd if=/dev/urandom of={writable}/large.bin bs=1M count={size} status=none")
        machine.fail(f"{operator}order-up-cook-patch {writable} >/tmp/oversize.patch 2>/tmp/oversize.err", timeout=50)
        machine.succeed("test ! -s /tmp/oversize.patch")
        error = machine.succeed("cat /tmp/oversize.err")
        assert diagnostic in error, error
    machine.succeed(f"{operator}rm {writable}/large.bin")
    # Collection runs under a 512 MiB address-space limit, and Git's index preload
    # starts a thread per core whose stack reservations count against it. On the
    # builder that failed with "unable to create threaded lstat" at 28,456 entries
    # across 24 cores. This VM has one core, so it cannot reproduce the exhaustion
    # at any index size; the guard is that every Git call disables the preload.
    runner = machine.succeed(
        "grep -o '/nix/store/[^ ]*/bin/order-up-cook-launch' "
        "$(readlink -f $(command -v order-up-cook-patch)) | head -1").strip()
    collect = machine.succeed(
        f"grep -o '/nix/store/[^ \"]*-kitchen-collect-patch' {runner} | head -1").strip()
    assert int(machine.succeed(f"grep -c 'core.preloadIndex=false' {collect}")) == 4
    machine.succeed(f"{operator}mkdir -p {writable}/many")
    machine.succeed(f"{operator}sh -c 'for i in $(seq 1 1500); do echo $i > {writable}/many/f$i.txt; done'")
    machine.succeed(f"{operator}order-up-cook-patch {writable} > /tmp/many.patch 2>/tmp/many.err", timeout=120)
    machine.succeed("test -s /tmp/many.patch")
    assert int(machine.succeed("grep -c '^diff --git' /tmp/many.patch")) >= 1500
    machine.succeed(f"{operator}rm -r {writable}/many")
    # The checkout's objects belong to the operator, and the collector cannot freshen
    # them. Without a refreshed index, Git rewrote every tracked blob into scratch,
    # so a one-line change to a repository with more than 64 MiB of tracked content
    # failed with "Out of diskspace". Claude's write journal stays out of the patch.
    git = f"{operator}git -C {writable} -c user.name=Fixture -c user.email=fixture@invalid"
    machine.succeed(f"{operator}mkdir {writable}/bulk")
    machine.succeed(f"{operator}sh -c 'for i in $(seq 1 70); do dd if=/dev/urandom of={writable}/bulk/b$i.bin bs=1M count=1 status=none; done'")
    machine.succeed(f"{git} add bulk", f"{git} commit -qm bulk", f"{git} repack -adq")
    machine.succeed(f"{operator}sh -c 'echo refreshed >> {writable}/base.txt'")
    machine.succeed(f"{coder}mkdir -p {writable}/.claude/.cc-writes", f"{coder}sh -c 'echo journal > {writable}/.claude/.cc-writes/entry'")
    machine.succeed(f"{operator}order-up-cook-patch {writable} > /tmp/bulk.patch 2>/tmp/bulk.err", timeout=120)
    # Earlier steps left base.txt and result/ changed, so those are expected too.
    paths = [line.split()[2][2:] for line in machine.succeed("grep '^diff --git' /tmp/bulk.patch").splitlines()]
    assert "base.txt" in paths and not any(p.startswith((".claude/", "bulk/")) for p in paths), paths
    machine.succeed("grep -qx '+refreshed' /tmp/bulk.patch")
    machine.succeed(f"{git} reset -q HEAD~1", f"{operator}rm -r {writable}/bulk",
                    f"{operator}sed -i '$ d' {writable}/base.txt", f"{coder}rm -r {writable}/.claude")
    machine.succeed(f"{operator}mv {work}/{run_id}/1/implement {work}/{run_id}/1/moved")
    machine.succeed(f"{operator}ln -s moved {work}/{run_id}/1/implement")
    machine.fail(launch("codex", writable) + "inspect")

    for url in ("http://127.0.0.1:8080/", "http://[::1]:8080/"):
        probe = f"curl --noproxy '*' --max-time 2 --fail --silent --output /dev/null '{url}'"
        machine.succeed(operator + probe)
        machine.fail(coder + probe)
    machine.wait_for_unit("squid.service")
    for dependency in ("Wants", "After"):
        units = machine.succeed(f"systemctl show squid.service --property={dependency} --value")
        assert "network-online.target" in units.split(), (dependency, units)
    machine.wait_for_unit("coder-test-tls.service")
    proxy = "curl --noproxy '<none>' --proxy http://127.0.0.1:841 --max-time 6 --silent"
    def wait_for_proxy():
        machine.wait_until_succeeds(f"{coder}{proxy} -o /dev/null -w '%{{response_code}}' http://chatgpt.com/ | grep -qx 403", timeout=30)

    wait_for_proxy()
    trust = "--cacert /run/coder-test-tls/fixture.crt"
    for host in ("chatgpt.com", "auth.openai.com", "api.anthropic.com", "platform.claude.com"):
        url = f"https://{host}/health.txt"
        assert machine.succeed(f"{coder}{proxy} --fail {trust} {url}").strip() == "order-up-model-fixture"
    # Verify private-netns providers tunnel approved model hosts through the bridged Unix socket
    # and still reject unapproved hosts via Squid.
    for provider, host in (("codex", "chatgpt.com"), ("claude", "api.anthropic.com")):
        assert machine.succeed(operator + f"order-up-cook-{provider} https-via-proxy {host}").strip() == "order-up-model-fixture"
        machine.fail(operator + f"order-up-cook-{provider} https-via-proxy other.invalid")
    machine.fail(f"{operator}{proxy} --fail {trust} {url}")
    direct = f"{operator}curl --noproxy '*' --max-time 6 --fail --silent {trust}"
    def require_proxy_denial(url):
        # A real TLS service with a trusted fixture certificate is available at this address.
        assert machine.succeed(f"{direct} {url}").strip() == "order-up-model-fixture", url
        machine.fail(f"{coder}{proxy} --fail {trust} {url}")

    for host in ("other.invalid", "chatgpt.com:8443", "192.0.2.44"):
        require_proxy_denial(f"https://{host}/health.txt")

    # Each TLS name works individually. Only its own CONNECT authority may carry it.
    handshake = f"{coder}openssl s_client -proxy 127.0.0.1:841 -connect chatgpt.com:443 -brief -verify_return_error -CAfile /run/coder-test-tls/fixture.crt"
    machine.succeed(handshake + " -servername chatgpt.com </dev/null")
    machine.fail(handshake + " -servername auth.openai.com </dev/null", handshake + " -noservername </dev/null")
    machine.fail(f"{coder}{proxy} --fail --proxytunnel http://chatgpt.com:443/health.txt")

    # Point one approved name at a private address in the disposable VM.
    machine.succeed("sed -i 's/ platform.claude.com//; $a127.0.0.1 platform.claude.com' /etc/hosts")
    machine.succeed("systemctl restart squid")
    wait_for_proxy()
    require_proxy_denial("https://platform.claude.com/health.txt")

    # Exercise the routing guard if the listener starts without TLS inspection.
    source = machine.succeed("cut -d' ' -f2 /etc/coder-test-proxy.conf").strip()
    machine.succeed(f"sed '/^http_port /s/ ssl-bump.*//' {source} > /run/coder-test-no-peek.conf")
    machine.succeed("mkdir -p /run/systemd/system/squid.service.d")
    machine.succeed("printf '%s\\n' '[Service]' 'ExecStart=' 'ExecStart=${pkgs.squid}/bin/squid --foreground -YCs -f /run/coder-test-no-peek.conf' > /run/systemd/system/squid.service.d/fixture.conf")
    machine.succeed("systemctl daemon-reload && systemctl restart squid")
    wait_for_proxy()
    require_proxy_denial("https://chatgpt.com/health.txt")
    rules = machine.succeed("nft -n list chain inet order-up-cook output")
    import re
    assert re.search(r"counter packets [1-9][0-9]* bytes .* drop", rules), rules
  '';
}
