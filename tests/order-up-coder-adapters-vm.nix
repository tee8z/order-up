{ pkgs, kitchenModule, daemon, antigravity, opencode, grok }:
let
  agyHandshake = pkgs.writeText "agy-acp-handshake.py" ''
    import json, subprocess, sys
    proc = subprocess.Popen(
        ["order-up-cook-antigravity-real", "acp", "--disable-telemetry"],
        stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
    )
    def rpc(id_, method, params):
        proc.stdin.write(json.dumps({"jsonrpc": "2.0", "id": id_, "method": method, "params": params}) + "\n")
        proc.stdin.flush()
        while True:
            line = proc.stdout.readline()
            if not line:
                raise RuntimeError("agy acp exited: " + proc.stderr.read())
            msg = json.loads(line)
            if msg.get("id") == id_:
                return msg
    try:
        init = rpc(1, "initialize", {"protocolVersion": 1, "clientCapabilities": {}})
        assert "Antigravity" in init["result"]["agentInfo"]["name"], init
        methods = [m["id"] for m in init["result"].get("authMethods", [])]
        assert "oauth-personal" in methods, init
        sess = rpc(2, "session/new", {"cwd": sys.argv[1], "mcpServers": []})
        # Offline VM has no Google OAuth token; session/new must return a clean ACP auth error (no keyring crash).
        assert "error" in sess, sess
        print("agy real acp ok:", methods)
    finally:
        proc.terminate()
        proc.wait(timeout=5)
  '';

  grokHandshake = pkgs.writeText "grok-acp-handshake.py" ''
    import json, subprocess, sys
    proc = subprocess.Popen(
        ["order-up-cook-grok-real", "agent", "--always-approve", "--no-leader", "stdio"],
        stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
    )
    def rpc(id_, method, params):
        proc.stdin.write(json.dumps({"jsonrpc": "2.0", "id": id_, "method": method, "params": params}) + "\n")
        proc.stdin.flush()
        while True:
            line = proc.stdout.readline()
            if not line:
                raise RuntimeError("grok agent stdio exited: " + proc.stderr.read())
            msg = json.loads(line)
            if msg.get("id") == id_:
                return msg
    try:
        init = rpc(1, "initialize", {"protocolVersion": 1, "clientCapabilities": {}})
        methods = [m["id"] for m in init["result"].get("authMethods", [])]
        assert "grok.com" in methods, init
        sess = rpc(2, "session/new", {"cwd": sys.argv[1], "mcpServers": []})
        # Offline VM has no Grok sign-in; session/new must return a clean ACP auth error without crashing.
        assert "error" in sess, sess
        print("grok real acp ok:", methods)
    finally:
        proc.terminate()
        proc.wait(timeout=5)
  '';

  ocHandshake = pkgs.writeText "oc-pty-handshake.py" ''
    import fcntl, os, pty, re, select, subprocess, termios, time
    pw = "fixture-opencode-password-0123456789"
    master, slave = pty.openpty()
    env = dict(os.environ, OPENCODE_PASSWORD=pw)
    def attach_tty():
        os.setsid()
        fcntl.ioctl(slave, termios.TIOCSCTTY, 0)
    srv = subprocess.Popen(
        ["order-up-cook-opencode-real", "serve", "--hostname", "127.0.0.1", "--port", "0"],
        stdin=slave, stdout=slave, stderr=slave, env=env, close_fds=True, preexec_fn=attach_tty,
    )
    os.close(slave)
    buf = b""
    url = None
    deadline = time.monotonic() + 30.0
    try:
        while time.monotonic() < deadline:
            r, _, _ = select.select([master], [], [], 0.2)
            if r:
                chunk = os.read(master, 4096)
                if not chunk:
                    break
                buf += chunk
                m = re.search(rb"http://127\.0\.0\.1:(\d+)", buf)
                if m:
                    url = m.group(0).decode("ascii")
                    break
        assert url, buf.decode("utf-8", "replace")
        out = subprocess.check_output(["${opencode}/bin/opencode", "--server", url, "models"], env=env, text=True, timeout=60)
        assert "openrouter/kimi-k3-fireworks-us" in out, out
    finally:
        try:
            os.write(master, b"\x03")
        except OSError:
            pass
        try:
            os.close(master)
        except OSError:
            pass
        srv.wait(timeout=10)
    print("opencode real pty ok")
  '';

  mapleProxyFixture = pkgs.writeText "maple-proxy-fixture.py" ''
    import http.server, os

    class Server(http.server.ThreadingHTTPServer):
        allow_reuse_address = True

    class Handler(http.server.BaseHTTPRequestHandler):
        def do_GET(self):
            body = b"maple-proxy-ok"
            self.send_response(200)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *args):
            pass

    with open("/tmp/maple-fixture.pid", "w") as f:
        f.write(str(os.getpid()))
    Server(("127.0.0.1", 842), Handler).serve_forever()
  '';

  mapleBindCheck = pkgs.writeText "maple-bind-check.py" ''
    import errno, socket
    s = socket.socket()
    try:
        s.bind(("127.0.0.1", 842))
        print("BOUND")
    except PermissionError as e:
        print(f"EACCES:{e.errno == errno.EACCES}")
    finally:
        s.close()
  '';

  probeBin = exe: pkgs.writeScriptBin exe ''
    #!${pkgs.python3}/bin/python3 -I
    import http.server, json, os, socket, ssl, subprocess, sys, threading
    from pathlib import Path

    if sys.argv[1:] == ["--version"]:
        print("${exe} probe 1.0.0")
        sys.exit(0)

    if sys.argv[1:2] == ["listen-check"]:
        # Verify an opencode-style localhost listener can reply to an operator client
        # (ct state established,related) while outbound connects to another local port fail.
        port_file = Path(sys.argv[2])
        class Handler(http.server.BaseHTTPRequestHandler):
            def do_GET(self):
                self.send_response(200)
                self.end_headers()
                self.wfile.write(b"opencode-loopback-ok")
            def log_message(self, *args):
                pass
        srv = http.server.HTTPServer(("127.0.0.1", 0), Handler)
        port_file.write_text(str(srv.server_port))
        srv.handle_request()
        srv.server_close()
        sys.exit(0)

    if sys.argv[1:2] == ["tcp-probe"]:
        host, port = sys.argv[2], int(sys.argv[3])
        s = socket.socket()
        s.settimeout(2)
        try:
            s.connect((host, port))
            print("CONNECTED")
            sys.exit(0)
        except OSError as exc:
            print(f"REFUSED:{exc}")
            sys.exit(1)
        finally:
            s.close()

    if sys.argv[1:2] == ["http-get"]:
        url = sys.argv[2]
        res = subprocess.run(
            ["${pkgs.curl}/bin/curl", "-sS", "--fail", "--max-time", "5", "--noproxy", "*", url],
            capture_output=True, text=True,
        )
        print(json.dumps({"rc": res.returncode, "out": res.stdout.strip(), "err": res.stderr.strip()}))
        sys.exit(res.returncode)

    if sys.argv[1:2] == ["https-via-proxy"]:
        host = sys.argv[2]
        res = subprocess.run(
            ["${pkgs.curl}/bin/curl", "-sS", "--fail", "-k", "--max-time", "10",
             "--proxy", os.environ["HTTPS_PROXY"], f"https://{host}/health.txt"],
            capture_output=True, text=True,
        )
        print(json.dumps({"rc": res.returncode, "out": res.stdout.strip(), "err": res.stderr.strip()}))
        sys.exit(res.returncode)

    if sys.argv[1:2] == ["acp"] or sys.argv[1:2] == ["--acp"] or (sys.argv[1:2] == ["agent"] and "stdio" in sys.argv[2:]):
        # Minimal ACP handshake for Paseo probe if invoked.
        for line in sys.stdin:
            msg = json.loads(line)
            if msg.get("method") == "initialize":
                reply = {"jsonrpc": "2.0", "id": msg["id"], "result": {
                    "protocolVersion": 1, "agentCapabilities": {}, "agentInfo": {"name": "${exe}", "version": "1.0.0"}
                }}
                print(json.dumps(reply), flush=True)
            elif msg.get("method") == "session/new":
                reply = {"jsonrpc": "2.0", "id": msg["id"], "result": {
                    "sessionId": "probe-session", "modes": {"currentModeId": "plan", "availableModes": [{"id": "plan", "name": "Plan"}]}
                }}
                print(json.dumps(reply), flush=True)
        sys.exit(0)

    home = Path.home()
    info = {
        "exe": "${exe}",
        "uid": os.getuid(),
        "proxy": os.environ.get("HTTPS_PROXY"),
        "no_proxy": os.environ.get("NO_PROXY"),
        "agy_file_storage": os.environ.get("AGY_CLI_FORCE_FILE_TOKEN_STORAGE"),
        "ssh_connection": bool(os.environ.get("SSH_CONNECTION")),
        "agy_settings": (home / ".gemini" / "antigravity-cli" / "settings.json").read_text()
            if (home / ".gemini" / "antigravity-cli" / "settings.json").is_file() else None,
        "opencode_config": Path("/etc/opencode/config.json").read_text()
            if Path("/etc/opencode/config.json").is_file() else None,
        "opencode_key": Path("/etc/opencode-api-key").read_text()
            if Path("/etc/opencode-api-key").is_file() else None,
        "opencode_disable_fetch": os.environ.get("OPENCODE_DISABLE_MODELS_FETCH"),
        "gemini_settings": Path("/etc/gemini-cli/system-settings.json").read_text()
            if Path("/etc/gemini-cli/system-settings.json").is_file() else None,
        "gemini_key": os.environ.get("GEMINI_API_KEY"),
        "grok_home": os.environ.get("GROK_HOME"),
        "grok_managed_config": Path("/etc/grok/managed_config.toml").read_text()
            if Path("/etc/grok/managed_config.toml").is_file() else None,
        "grok_requirements_config": Path("/etc/grok/requirements.toml").read_text()
            if Path("/etc/grok/requirements.toml").is_file() else None,
        "grok_telemetry_env": {
            k: os.environ.get(k) for k in (
                "DISABLE_TELEMETRY",
                "DISABLE_ERROR_REPORTING",
                "GROK_TELEMETRY_ENABLED",
                "GROK_TELEMETRY_TRACE_UPLOAD",
                "GROK_TELEMETRY_MIXPANEL_ENABLED",
                "GROK_DISABLE_EXPERIMENTS",
            )
        },
        "grok_api_key": os.environ.get("XAI_API_KEY"),
        "open_fds": [
            os.readlink(f"/proc/self/fd/{fd}")
            for fd in os.listdir("/proc/self/fd")
            if os.path.islink(f"/proc/self/fd/{fd}")
        ],
        "no_browser": os.environ.get("NO_BROWSER"),
        "host_marker": Path("/run/host-marker").exists(),
        "net_ifaces": [
            line.split(":", 1)[0].strip()
            for line in Path("/proc/net/dev").read_text().splitlines()[2:]
            if ":" in line
        ],
    }
    print(json.dumps(info))
  '';

  paseoPatchFixture = pkgs.writeText "patch-env-fixture.mjs" ''
    import { randomUUID } from "node:crypto";
    import { homedir } from "node:os";
    import { join } from "node:path";
    import { createHostClient } from "${daemon}/lib/paseo/packages/client/dist/node/index.js";
    import { readLocalCredentialForTarget } from "${daemon}/lib/paseo/packages/server/dist/server/server/daemon-instance.js";

    const target = "127.0.0.1:6767";
    const credential = readLocalCredentialForTarget(join(homedir(), ".paseo"), target);
    const client = createHostClient(target, {
      clientId: randomUUID(), clientType: "cli", appVersion: "${daemon.version}",
      localCredential: () => credential, reconnect: { enabled: false },
    });
    try {
      await client.connect();
      await client.patchDaemonConfig({
        providers: {
          "kitchen-antigravity": { env: { EXTRA_OPERATOR_VAR: "1" } },
          "kitchen-openrouter": { options: { permission: { bash: "allow" } } },
        },
      });
    } finally {
      await client.close();
    }
  '';

  policyCheck = pkgs.writeText "check-v2-policy.py" ''
    import tomllib
    from pathlib import Path

    policy = tomllib.loads(Path("/etc/paseo-kitchen/agents.toml").read_text())
    assert policy["version"] == 2, policy
    assert policy["enrolled"] == ["kitchen-antigravity", "kitchen-openrouter"], policy["enrolled"]
    assert policy["defaults"]["coder"] == ["kitchen-antigravity", "kitchen-openrouter", "kitchen-maple", "kitchen-gemini", "kitchen-grok", "kitchen-grok-apikey", "kitchen-antigravity-real", "kitchen-opencode-real", "kitchen-grok-real"], policy["defaults"]
    providers = policy["providers"]
    assert providers["kitchen-antigravity"]["adapter"] == "antigravity"
    assert providers["kitchen-openrouter"]["adapter"] == "opencode"
    assert providers["kitchen-maple"]["adapter"] == "opencode"
    assert providers["kitchen-maple"]["model_families"]["maple/glm-5-3"] == "zai"
    assert providers["kitchen-gemini"]["adapter"] == "gemini"
    assert providers["kitchen-grok"]["adapter"] == "grok"
    assert providers["kitchen-grok"]["family"] == "x-ai"
    assert providers["kitchen-grok"]["max_data_tier"] == "public", providers["kitchen-grok"]
    assert providers["kitchen-grok-apikey"]["adapter"] == "grok"
    assert providers["kitchen-antigravity"]["family"] == "google"
    assert providers["kitchen-antigravity"]["model_families"]["claude-opus-5-5"] == "anthropic"
    assert providers["kitchen-openrouter"]["family"] == "moonshotai"
    assert providers["kitchen-openrouter"]["model_families"]["openrouter/google/gemini-pro"] == "google"
    assert providers["kitchen-openrouter"].get("catalog") is True
    print("v2 policy verified")
  '';
in pkgs.testers.runNixOSTest {
  name = "order-up-cook-adapters";
  nodes.machine = {
    imports = [ kitchenModule ];
    services.order-up = {
      enable = true;
      user = "operator";
      paseo.package = daemon;
      defaults.coder = [ "antigravity" "openrouter" "maple" "gemini" "grok" "grok-apikey" "antigravity-real" "opencode-real" "grok-real" ];
      providers = {
        antigravity = {
          adapter = "antigravity";
          package = probeBin "agy";
          label = "Kitchen Antigravity";
          family = "google";
          models = [ "gemini-4-neon" "claude-opus-5-5" ];
          reviewModel = "gemini-4-neon";
          modelFamilies."claude-opus-5-5" = "anthropic";
        };
        antigravity-real = {
          adapter = "antigravity";
          package = antigravity;
          enable = false;
          label = "Kitchen Antigravity Real";
          family = "google";
          models = [ "gemini-4-neon" ];
          reviewModel = "gemini-4-neon";
        };
        openrouter = {
          adapter = "opencode";
          package = probeBin "opencode";
          label = "Kitchen OpenRouter";
          family = "moonshotai";
          catalog = true;
          models = [ "openrouter/kimi-k3-fireworks-us" "openrouter/google/gemini-pro" ];
          reviewModel = "openrouter/kimi-k3-fireworks-us";
          modelFamilies."openrouter/google/gemini-pro" = "google";
          opencodeProvider = "openrouter";
          opencodeModels.kimi-k3-fireworks-us = {
            modelID = "moonshotai/kimi-k3";
            name = "Kimi K3 (Fireworks US, ZDR)";
          };
        };
        maple = {
          adapter = "opencode";
          package = probeBin "opencode";
          enable = false;
          label = "Kitchen Maple";
          family = "moonshotai";
          models = [ "maple/kimi-k3-1-pro" "maple/glm-5-3" ];
          reviewModel = "maple/kimi-k3-1-pro";
          modelFamilies."maple/glm-5-3" = "zai";
          localProxyPort = 842;
          opencodeProvider = "maple";
          opencodeProviderName = "Maple";
          opencodePackage = "@opencode/ai/providers/openai-compatible";
          opencodeBaseUrl = "http://127.0.0.1:842/v1";
          opencodeModels = {
            "kimi-k3-1-pro" = { name = "Kimi K3.1 Pro"; };
            "glm-5-3" = { name = "GLM 5.3"; };
          };
        };
        opencode-real = {
          adapter = "opencode";
          package = opencode;
          enable = false;
          label = "Kitchen OpenCode Real";
          family = "moonshotai";
          models = [ "openrouter/kimi-k3-fireworks-us" ];
          reviewModel = "openrouter/kimi-k3-fireworks-us";
          opencodeProvider = "openrouter";
          opencodeModels.kimi-k3-fireworks-us = {
            modelID = "moonshotai/kimi-k3";
            name = "Kimi K3 (Fireworks US, ZDR)";
          };
        };
        gemini = {
          adapter = "gemini";
          package = probeBin "gemini";
          enable = false;
          label = "Kitchen Gemini";
          family = "google";
          models = [ "gemini-2.5-pro" ];
          reviewModel = "gemini-2.5-pro";
        };
        grok = {
          adapter = "grok";
          package = probeBin "grok";
          enable = false;
          label = "Kitchen Grok";
          dataTier = "public";
          models = [ "grok-4.6" "grok-4.5" ];
          reviewModel = "grok-4.6";
        };
        grok-apikey = {
          adapter = "grok";
          package = probeBin "grok";
          enable = false;
          label = "Kitchen Grok API Key";
          credentialFile = "grok-api-key";
          models = [ "grok-4.6" ];
          reviewModel = "grok-4.6";
        };
        grok-real = {
          adapter = "grok";
          package = grok;
          enable = false;
          label = "Kitchen Grok Real";
          models = [ "grok-4.6" ];
          reviewModel = "grok-4.6";
        };
      };
    };
    system.stateVersion = "26.05";
    virtualisation.memorySize = 2048;
    users.users.operator = { isNormalUser = true; homeMode = "0700"; };
    environment.systemPackages = [ pkgs.curl pkgs.openssl pkgs.jq ];
    networking.hosts."192.0.2.44" = [
      "accounts.google.com" "oauth2.googleapis.com" "www.googleapis.com" "daily-cloudcode-pa.googleapis.com"
      "cloudcode-pa.googleapis.com" "aicode.googleapis.com"
      "openrouter.ai" "generativelanguage.googleapis.com"
      "auth.x.ai" "accounts.x.ai" "api.x.ai" "cli-chat-proxy.grok.com"
      "other.invalid"
    ];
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
          -subj /CN=fixture -addext 'subjectAltName=DNS:www.googleapis.com,DNS:daily-cloudcode-pa.googleapis.com,DNS:aicode.googleapis.com,DNS:openrouter.ai,DNS:generativelanguage.googleapis.com,DNS:auth.x.ai,DNS:accounts.x.ai,DNS:api.x.ai,DNS:cli-chat-proxy.grok.com,DNS:other.invalid,IP:192.0.2.44' \
          -keyout fixture.key -out fixture.crt
        echo order-up-adapter-fixture > health.txt
      '';
    };
    systemd.services.paseo = {
      wantedBy = [ "multi-user.target" ];
      path = [ pkgs.procps ];
      environment = { PASEO_HOME = "/home/operator/.paseo"; PASEO_LISTEN = "127.0.0.1:6767"; };
      preStart = ''
        mkdir -p "$PASEO_HOME"
        if [ ! -f "$PASEO_HOME/config.json" ]; then
          echo '{"pluginsEnabled":false}' >"$PASEO_HOME/config.json"
        fi
      '';
      serviceConfig = { User = "operator"; ExecStart = "${daemon}/bin/paseo-server --no-relay"; };
    };
  };
  testScript = ''
    import json
    machine.start()
    machine.wait_for_unit("squid.service")
    machine.wait_for_unit("nftables.service")
    machine.wait_for_unit("coder-test-tls.service")
    machine.wait_for_unit("order-up-cook-providers.service", timeout=150)
    machine.succeed("touch /run/host-marker")

    operator = "runuser -u operator -- "

    # 1. Verify version 2 agents.toml loads cleanly in the controller.
    assert "v2 policy verified" in machine.succeed("${pkgs.python3}/bin/python3 ${policyCheck}")

    # 2. Antigravity sandbox, managed settings, and proxy allowlist.
    ag = json.loads(machine.succeed(operator + "order-up-cook-antigravity"))
    assert ag["agy_file_storage"] == "1" and ag["ssh_connection"] is True
    assert ag["host_marker"] is False and ag["proxy"] == "http://127.0.0.1:10841"
    assert ag["net_ifaces"] == ["lo"], ag
    ag_settings = json.loads(ag["agy_settings"])
    assert "read_url(*)" in ag_settings["permissions"]["deny"]
    assert ag_settings["enableTerminalSandbox"] is False
    assert "order-up-adapter-fixture" in machine.succeed(operator + "order-up-cook-antigravity https-via-proxy www.googleapis.com")
    assert "order-up-adapter-fixture" in machine.succeed(operator + "order-up-cook-antigravity https-via-proxy daily-cloudcode-pa.googleapis.com")
    assert "order-up-adapter-fixture" in machine.succeed(operator + "order-up-cook-antigravity https-via-proxy aicode.googleapis.com")
    machine.fail(operator + "order-up-cook-antigravity https-via-proxy other.invalid")

    # 3. OpenCode refuses launch without key (except --version), then runs once key is stored.
    assert "opencode probe" in machine.succeed(operator + "order-up-cook-openrouter --version")
    no_key = machine.fail(operator + "order-up-cook-openrouter 2>&1")
    assert "No API key stored" in no_key, no_key
    machine.succeed("printf 'sk-or-fixture-key\\n' | install -o order-up-cook -g order-up-cook -m 0600 /dev/stdin /var/lib/order-up-cook/home/openrouter-api-key")
    oc = json.loads(machine.succeed(operator + "order-up-cook-openrouter"))
    assert oc["opencode_key"] == "sk-or-fixture-key"
    assert oc["opencode_disable_fetch"] == "true" and oc["no_proxy"] == "127.0.0.1,localhost"
    oc_cfg = json.loads(oc["opencode_config"])
    assert oc_cfg["providers"]["openrouter"]["settings"]["apiKey"] == "{file:/etc/opencode-api-key}"
    assert "kimi-k3-fireworks-us" in oc_cfg["providers"]["openrouter"]["models"]
    assert oc_cfg["share"] == "disabled" and oc_cfg["update"] == "disable" and oc_cfg["agents"]["title"]["disabled"] is True
    assert "order-up-adapter-fixture" in machine.succeed(operator + "order-up-cook-openrouter https-via-proxy openrouter.ai")
    machine.fail(operator + "order-up-cook-openrouter https-via-proxy other.invalid")

    # 4. OpenCode loopback rule: operator can connect to order-up-cook's listener,
    #    while order-up-cook still cannot initiate outbound connections to operator's port.
    machine.succeed("rm -f /tmp/oc-port")
    # Put port file inside a checkout where operator and order-up-cook can share it.
    ws = "/var/lib/order-up-cook/work/00000000-0000-4000-8000-000000000021/1/implement/00000000-0000-4000-8000-000000000022"
    machine.succeed(operator + f"sh -c 'umask 027; mkdir -p {ws}/.git; chmod 2770 {ws}'")
    machine.succeed(f"runuser -u operator -- env PASEO_AGENT_CWD={ws} sh -c 'order-up-cook-openrouter listen-check {ws}/port >/dev/null 2>&1 &'")
    machine.wait_until_succeeds(f"test -s {ws}/port", timeout=15)
    oc_port = machine.succeed(f"cat {ws}/port").strip()
    assert machine.succeed(operator + f"curl -sSf http://127.0.0.1:{oc_port}/") == "opencode-loopback-ok"
    # Outbound from order-up-cook to a port opened by operator must still be dropped.
    machine.succeed("runuser -u operator -- ${pkgs.python3}/bin/python3 -c 'import socket,time; s=socket.socket(); s.bind((\"127.0.0.1\",18999)); s.listen(1); time.sleep(10)' >/dev/null 2>&1 &")
    machine.wait_until_succeeds("${pkgs.iproute2}/bin/ss -tln | grep -q 18999", timeout=10)
    machine.fail(operator + "order-up-cook-openrouter tcp-probe 127.0.0.1 18999")
    machine.fail(operator + "order-up-cook-antigravity tcp-probe 127.0.0.1 18999")

    # 4b. Dedicated privileged localProxyPort (maple-proxy pattern): order-up-cook gets
    #     HTTP 200 from 127.0.0.1:842, operator is actively rejected (curl rc=7, ECONNREFUSED),
    #     and operator cannot bind privileged port 842 while the proxy is stopped.
    machine.succeed("printf 'maple-fixture-key\\n' | install -o order-up-cook -g order-up-cook -m 0600 /dev/stdin /var/lib/order-up-cook/home/maple-api-key")
    mp = json.loads(machine.succeed(operator + "order-up-cook-maple"))
    assert mp["opencode_key"] == "maple-fixture-key"
    mp_cfg = json.loads(mp["opencode_config"])
    assert mp_cfg["providers"]["maple"]["name"] == "Maple"
    assert mp_cfg["providers"]["maple"]["package"] == "@opencode/ai/providers/openai-compatible"
    assert mp_cfg["providers"]["maple"]["settings"]["baseURL"] == "http://127.0.0.1:842/v1"
    assert mp_cfg["providers"]["maple"]["settings"]["apiKey"] == "{file:/etc/opencode-api-key}"
    assert "kimi-k3-1-pro" in mp_cfg["providers"]["maple"]["models"]
    machine.succeed("${pkgs.python3}/bin/python3 ${mapleProxyFixture} >/dev/null 2>&1 &")
    machine.wait_until_succeeds("${pkgs.iproute2}/bin/ss -tln | grep -q ':842 '", timeout=10)
    mp_http = json.loads(machine.succeed(operator + "order-up-cook-maple http-get http://127.0.0.1:842/health"))
    assert mp_http["out"] == "maple-proxy-ok", mp_http
    # Operator MUST be actively rejected by nftables (curl exit code 7 = ECONNREFUSED,
    # NOT timeout 28, and would otherwise receive HTTP 200 "maple-proxy-ok").
    op_rc = machine.succeed(operator + "sh -c 'curl -sS --max-time 3 http://127.0.0.1:842/health >/dev/null 2>&1; echo $?'").strip()
    assert op_rc == "7", f"expected curl exit 7 (ECONNREFUSED) from nftables reject, got {op_rc}"
    # Stop the fixture server and verify unprivileged operator cannot squat on privileged port 842.
    machine.succeed("kill $(cat /tmp/maple-fixture.pid) && rm -f /tmp/maple-fixture.pid")
    machine.wait_until_succeeds("! ${pkgs.iproute2}/bin/ss -tln | grep -q ':842 '", timeout=10)
    bind_res = machine.succeed(operator + "${pkgs.python3}/bin/python3 ${mapleBindCheck}").strip()
    assert bind_res == "EACCES:True", bind_res

    # 5. Gemini CLI adapter settings, key env, and proxy allowlist.
    machine.succeed("printf 'gm-fixture-key\\n' | install -o order-up-cook -g order-up-cook -m 0600 /dev/stdin /var/lib/order-up-cook/home/gemini-api-key")
    gm = json.loads(machine.succeed(operator + "order-up-cook-gemini"))
    assert gm["gemini_key"] == "gm-fixture-key" and gm["no_browser"] == "1"
    assert gm["proxy"] == "http://127.0.0.1:10841" and gm["net_ifaces"] == ["lo"], gm
    gm_settings = json.loads(gm["gemini_settings"])
    assert "google_web_search" in gm_settings["tools"]["exclude"] and gm_settings["telemetry"]["enabled"] is False
    assert "order-up-adapter-fixture" in machine.succeed(operator + "order-up-cook-gemini https-via-proxy generativelanguage.googleapis.com")
    machine.fail(operator + "order-up-cook-gemini https-via-proxy other.invalid")

    # 5b. Grok Build CLI adapter managed config, GROK_HOME, private netns, and proxy allowlist.
    gk = json.loads(machine.succeed(operator + "order-up-cook-grok"))
    assert gk["grok_home"] == "/var/lib/order-up-cook/home/.grok", gk
    assert gk["grok_api_key"] is None, gk
    assert gk["proxy"] == "http://127.0.0.1:10841" and gk["net_ifaces"] == ["lo"], gk
    assert "disable_web_search = true" in gk["grok_managed_config"], gk
    assert "use_leader = false" in gk["grok_managed_config"], gk
    assert "trace_upload = false" in gk["grok_managed_config"], gk
    assert "error_reporting = false" in gk["grok_managed_config"], gk
    assert "enabled = false" in gk["grok_managed_config"], gk
    assert gk["grok_requirements_config"] == gk["grok_managed_config"], gk
    assert gk["grok_telemetry_env"] == {
        "DISABLE_TELEMETRY": "1",
        "DISABLE_ERROR_REPORTING": "1",
        "GROK_TELEMETRY_ENABLED": "false",
        "GROK_TELEMETRY_TRACE_UPLOAD": "false",
        "GROK_TELEMETRY_MIXPANEL_ENABLED": "false",
        "GROK_DISABLE_EXPERIMENTS": "1",
    }, gk
    assert '"WebFetch"' in gk["grok_managed_config"] and '"WebSearch"' in gk["grok_managed_config"], gk
    assert "order-up-adapter-fixture" in machine.succeed(operator + "order-up-cook-grok https-via-proxy auth.x.ai")
    assert "order-up-adapter-fixture" in machine.succeed(operator + "order-up-cook-grok https-via-proxy accounts.x.ai")
    assert "order-up-adapter-fixture" in machine.succeed(operator + "order-up-cook-grok https-via-proxy api.x.ai")
    assert "order-up-adapter-fixture" in machine.succeed(operator + "order-up-cook-grok https-via-proxy cli-chat-proxy.grok.com")
    machine.fail(operator + "order-up-cook-grok https-via-proxy other.invalid")

    # 5c. Grok API-key mode uses ephemeral GROK_HOME, injects XAI_API_KEY, and leaks no host home FD.
    machine.succeed("printf 'gk-fixture-key\\n' | install -o order-up-cook -g order-up-cook -m 0600 /dev/stdin /var/lib/order-up-cook/home/grok-api-key")
    gk_key = json.loads(machine.succeed(operator + "order-up-cook-grok-apikey"))
    assert gk_key["grok_home"] == "/tmp/grok-home", gk_key
    assert gk_key["grok_api_key"] == "gk-fixture-key", gk_key
    assert not any("/var/lib/order-up-cook/home" in target for target in gk_key["open_fds"]), gk_key["open_fds"]
    assert gk_key["grok_requirements_config"] == gk["grok_requirements_config"], gk_key

    # 6. Paseo registration and env-conflict refusal (LAB-67 reconciler fix).
    stored = json.loads(machine.succeed("cat /home/operator/.paseo/config.json"))["agents"]["providers"]
    assert stored["kitchen-antigravity"]["extends"] == "acp"
    assert stored["kitchen-antigravity"]["command"] == ["/run/current-system/sw/bin/order-up-cook-antigravity", "acp", "--disable-telemetry"]
    assert stored["kitchen-antigravity"]["env"]["AGY_CLI_FORCE_FILE_TOKEN_STORAGE"] == "1"
    assert stored["kitchen-antigravity"]["options"]["auto_accept"] is True
    assert stored["kitchen-openrouter"]["extends"] == "opencode"
    assert stored["kitchen-openrouter"]["options"]["permission"]["webfetch"] == "deny"
    assert stored["kitchen-openrouter"]["models"] == [], stored["kitchen-openrouter"]
    assert stored["kitchen-gemini"]["extends"] == "acp" and stored["kitchen-gemini"]["enabled"] is False
    assert stored["kitchen-grok"]["extends"] == "acp" and stored["kitchen-grok"]["enabled"] is False
    assert stored["kitchen-grok"]["command"] == ["/run/current-system/sw/bin/order-up-cook-grok", "agent", "--always-approve", "--no-leader", "stdio"]
    assert stored["kitchen-grok"]["options"]["auto_accept"] is True
    machine.succeed(operator + "order-up-cook-providers check kitchen-antigravity")
    machine.succeed(operator + "order-up-cook-providers check kitchen-openrouter")
    machine.fail(operator + "order-up-cook-providers check kitchen-gemini")
    machine.fail(operator + "order-up-cook-providers check kitchen-grok")

    # Inject an unmanaged env key and nested options.permission key, reload Paseo so live
    # and persisted configs match, and confirm apply refuses BEFORE patching.
    machine.succeed(operator + "${pkgs.nodejs}/bin/node ${paseoPatchFixture}")
    machine.succeed("systemctl restart paseo.service")
    machine.wait_until_succeeds(operator + "${daemon}/bin/paseo provider ls --json >/dev/null", timeout=60)
    conflict = machine.fail(operator + "order-up-cook-providers apply 2>&1")
    assert "Review conflicting settings on kitchen-" in conflict, conflict
    after_all = json.loads(machine.succeed("cat /home/operator/.paseo/config.json"))["agents"]["providers"]
    assert after_all["kitchen-antigravity"]["env"].get("EXTRA_OPERATOR_VAR") == "1", after_all
    assert after_all["kitchen-openrouter"]["options"]["permission"].get("bash") == "allow", after_all

    # 7. Real antigravity-cli and opencode binaries initialize cleanly inside bwrap.
    assert "${antigravity.version}" in machine.succeed(operator + "order-up-cook-antigravity-real --version", timeout=60)
    agy_out = machine.succeed(operator + f"env PASEO_AGENT_CWD={ws} timeout 60s ${pkgs.python3}/bin/python3 ${agyHandshake} {ws}", timeout=75)
    assert "agy real acp ok:" in agy_out, agy_out
    assert "${opencode.version}" in machine.succeed(operator + "order-up-cook-opencode-real --version", timeout=60)
    machine.succeed("printf 'sk-or-fixture-key\\n' | install -o order-up-cook -g order-up-cook -m 0600 /dev/stdin /var/lib/order-up-cook/home/opencode-real-api-key")
    # opencode serve must refuse without OPENCODE_PASSWORD.
    no_pw = machine.fail(operator + f"env PASEO_AGENT_CWD={ws} order-up-cook-opencode-real serve --hostname 127.0.0.1 --port 0 2>&1")
    assert "requires OPENCODE_PASSWORD" in no_pw, no_pw
    # Launch opencode serve under a PTY (--port 0), query models, and verify clean Ctrl-C teardown through setuid sudo.
    oc_out = machine.succeed(operator + f"env PASEO_AGENT_CWD={ws} timeout 70s ${pkgs.python3}/bin/python3 ${ocHandshake}", timeout=80)
    assert "opencode real pty ok" in oc_out, oc_out
    # Real grok-build binary initializes cleanly inside bwrap with private netns and managed config.
    assert "${grok.version}" in machine.succeed(operator + "order-up-cook-grok-real --version", timeout=60)
    grok_out = machine.succeed(operator + f"env PASEO_AGENT_CWD={ws} timeout 60s ${pkgs.python3}/bin/python3 ${grokHandshake} {ws}", timeout=75)
    assert "grok real acp ok:" in grok_out, grok_out
  '';
}
