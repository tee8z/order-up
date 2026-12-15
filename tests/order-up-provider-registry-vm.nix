{ pkgs, factoryModule, daemon, codex, claude }:
let
  orderUpVerifier = pkgs.callPackage ../nix/order-up-verifier-package.nix { };
  verifierResult = pkgs.writeText "verify-stage-result.py" ''
    import json, shutil, subprocess, tempfile, uuid
    from pathlib import Path

    with tempfile.TemporaryDirectory() as temp:
        repo = Path(temp)
        def git(*args):
            return subprocess.check_output(["${pkgs.git}/bin/git", "-C", temp, *args], text=True).strip()
        git("init", "-q")
        (repo / ".orderup.toml").write_text('version=2\n[stages.widget]\nname="Widget"\ntrigger=["verification"]\nargv=["false"]\n')
        git("add", ".orderup.toml")
        git("-c", "user.name=Fixture", "-c", "user.email=fixture@example.org", "commit", "-qm", "fixture")
        head = git("rev-parse", "HEAD")
        run_id = str(uuid.uuid4())
        bundle = Path("/var/lib/paseo-factory/inputs") / (run_id + "-1-candidate.bundle")
        git("bundle", "create", str(bundle), "HEAD")
        bundle.chmod(0o640)
        planned = json.loads(subprocess.check_output([
            "${orderUpVerifier}/bin/order-up-verifier", "plan",
            "--data-dir", "${../factory}", "--repo", str(repo), "--target", "demo", "--rev", head,
        ], text=True))
        request = dict(
            run_id=run_id, attempt=1, bundle=str(bundle), target_id="demo",
            profile_hash=planned["profile_hash"], stage_hash=planned["stage_hash"],
            head=head, base=head, expected_stages=["widget"], result_format=1,
        )
        helper = str(Path(shutil.which("paseo-factory-check")).resolve())
        proc = subprocess.run(
            ["/run/wrappers/bin/sudo", "-k", "-n", "-u", "factory-check", helper],
            input=json.dumps(request), text=True, capture_output=True, timeout=60,
        )
        assert proc.returncode == 20, (proc.returncode, proc.stdout, proc.stderr)
        result = json.loads(proc.stdout.strip().splitlines()[-1])
        assert result["passed"] is False and result["failed_stage"] == "widget", result
        assert "exited with status 1" in proc.stderr, proc.stderr
        assert "SHARD" in proc.stderr, proc.stderr
  '';
  route = pkgs.writeText "verify-factory-routing.py" ''
    import tomllib
    from pathlib import Path

    deployed = Path("/etc/paseo-factory/agents.toml")
    policy = tomllib.loads(deployed.read_text())
    assert policy["enrolled"] == ["factory-codex"], policy
    assert set(policy["providers"]) == {"factory-codex", "factory-claude"}, policy
  '';
  fixture = pkgs.writeText "registry-fixture.mjs" ''
    import { createHostClient } from "${daemon}/lib/paseo/packages/client/dist/node/index.js";
    import { readLocalCredentialForTarget } from "${daemon}/lib/paseo/packages/server/dist/server/server/daemon-instance.js";
    const target = "127.0.0.1:6767";
    const client = createHostClient(target, {clientId: "registry-vm-fixture", clientType: "cli",
      appVersion: "${daemon.version}", reconnect: {enabled: false},
      localCredential: () => readLocalCredentialForTarget("/home/operator/.paseo", target)});
    try {
      await client.connect();
      if (process.argv[2] === "disable") await client.patchDaemonConfig({providers: {"factory-codex": {enabled: false}}});
      if (process.argv[2] === "conflict") await client.patchDaemonConfig({providers: {"factory-codex": {command: ["/bin/false"]}}});
      console.log(JSON.stringify((await client.getDaemonConfig()).config.providers.codex.label));
    } finally {
      await client.close();
    }
  '';
in pkgs.testers.runNixOSTest {
  name = "factory-provider-registration";
  nodes.machine = {
    imports = [ factoryModule ];
    services.order-up = { enable = true; user = "operator"; paseo.package = daemon; };
    system.stateVersion = "26.05";
    users.users.operator.isNormalUser = true;
    virtualisation.memorySize = 2048;
    services.factory-coder = {
      inherit codex claude;
      enabledProviders = [ "codex" ];
    };
    systemd.services.paseo = {
      wantedBy = [ "multi-user.target" ];
      environment = { PASEO_HOME = "/home/operator/.paseo"; PASEO_LISTEN = "127.0.0.1:6767"; };
      preStart = ''
        mkdir -p "$PASEO_HOME"
        if [ ! -f "$PASEO_HOME/config.json" ]; then
          echo '{"agents":{"providers":{"codex":{"label":"Operator Codex"}}},"pluginsEnabled":false}' >"$PASEO_HOME/config.json"
        fi
      '';
      serviceConfig = { User = "operator"; ExecStart = "${daemon}/bin/paseo-server --no-relay"; };
    };
  };
  testScript = ''
    import json
    machine.start()
    machine.wait_for_unit("factory-coder-providers.service", timeout=150)
    settings = "/home/operator/.paseo/config.json"
    stored = json.loads(machine.succeed("cat " + settings))
    assert stored["pluginsEnabled"] is False
    overrides = stored["agents"]["providers"]
    assert overrides["codex"] == {"label": "Operator Codex"}, overrides["codex"]
    for name in ("codex", "claude"):
        spec = overrides["factory-" + name]
        assert spec["enabled"] == (name == "codex") and spec["extends"] == name
        assert spec["command"] == ["/run/current-system/sw/bin/factory-coder-" + name]
        assert spec["paseoTools"] == {"enabled": False} and "WebSearch" in spec["disallowedTools"]
        assert len(spec["models"]) == 2
    assert overrides["factory-codex"]["options"]["web_search"] == "disabled"
    before = machine.succeed("systemctl show paseo -p MainPID --value; stat -c '%i %y' " + settings)
    machine.succeed("systemctl restart factory-coder-providers.service")
    assert machine.succeed("systemctl show paseo -p MainPID --value; stat -c '%i %y' " + settings) == before
    operator = "runuser -u operator -- "
    register = operator + "factory-coder-providers "
    machine.succeed(register + "check factory-codex")
    machine.fail(register + "check factory-claude")
    machine.succeed(operator + "env PATH=${pkgs.git}/bin:$PATH ${pkgs.python3}/bin/python3 ${verifierResult}")
    machine.succeed(operator + "${pkgs.python3}/bin/python3 ${route}")
    ls = operator + "${daemon}/bin/paseo provider ls --json"
    machine.wait_until_succeeds(ls + """ | ${pkgs.jq}/bin/jq -e 'any(.[]; .provider == "factory-codex" and .status == "available" and .enabled == "Enabled")'""", timeout=110)
    listing = json.loads(machine.succeed(ls))
    assert next(item for item in listing if item["provider"] == "factory-claude")["enabled"] == "Disabled"
    command = operator + "${pkgs.nodejs}/bin/node ${fixture} "
    machine.succeed(command + "disable")
    machine.fail(register + "check factory-codex")
    machine.succeed(operator + f"sed -i 's/Operator Codex/Operator pending/' {settings}")
    machine.succeed(register + "apply", register + "check factory-codex")
    assert json.loads(machine.succeed(command + "inspect")) == "Operator Codex"
    assert json.loads(machine.succeed("cat " + settings))["agents"]["providers"]["codex"]["label"] == "Operator pending"
    machine.succeed(command + "disable")
    machine.succeed(operator + f"sed -i 's|/run/current-system/sw/bin/factory-coder-claude|/bin/false|' {settings}")
    machine.fail(register + "apply", register + "check factory-codex")
    disk = json.loads(machine.succeed("cat " + settings))["agents"]["providers"]
    assert disk["factory-claude"]["command"] == ["/bin/false"] and disk["factory-codex"]["enabled"] is False
    machine.succeed(operator + f"sed -i 's|/bin/false|/run/current-system/sw/bin/factory-coder-claude|' {settings}")
    machine.succeed(command + "conflict")
    machine.fail(register + "apply", register + "check factory-codex")
    assert json.loads(machine.succeed("cat " + settings))["agents"]["providers"]["factory-codex"]["command"] == ["/bin/false"]
    machine.succeed(operator + "mkdir -p /tmp/registry-other/.paseo",
                    """echo '{"listen":"127.0.0.1:7777"}' > /tmp/registry-other/.paseo/paseo.pid""")
    machine.succeed("echo 'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa' > /tmp/registry-other/.paseo/local-credential")
    failed = machine.fail(operator + "env HOME=/tmp/registry-other factory-coder-providers apply 2>&1")
    assert "no matching instance credential" in failed, failed
  '';
}
