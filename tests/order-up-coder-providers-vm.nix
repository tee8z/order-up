{ pkgs, kitchenModule, codex, claude }:
let
  handshake = pkgs.writeText "kitchen-provider-handshake.py" ''
    import json
    import os
    import signal
    import subprocess
    import sys

    provider = sys.argv[1]
    if provider == "codex":
        args = ["app-server"]
        request = {"method": "initialize", "id": 1, "params": {"clientInfo": {"name": "order-up-fixture", "version": "1"}}}
    else:
        args = ["--print", "--verbose", "--input-format", "stream-json", "--output-format", "stream-json"]
        request = {"type": "control_request", "request_id": "fixture", "request": {"subtype": "initialize"}}
    process = subprocess.Popen(["order-up-cook-" + provider, *args], stdin=subprocess.PIPE,
                               stdout=subprocess.PIPE, text=True, start_new_session=True)
    try:
        process.stdin.write(json.dumps(request) + "\n")
        process.stdin.flush()
        for line in process.stdout:
            reply = json.loads(line)
            if provider == "codex" and reply.get("id") == 1:
                assert reply["result"]["userAgent"], reply
                break
            if provider == "claude" and reply.get("type") == "control_response":
                assert reply["response"]["request_id"] == "fixture" and reply["response"]["subtype"] == "success", reply
                break
        else:
            raise RuntimeError(f"{provider} exited before initialization")
        print(provider + " initialized")
    finally:
        process.stdin.close()
        try:
            process.wait(timeout=5)
        except subprocess.TimeoutExpired:
            os.killpg(process.pid, signal.SIGTERM)
            process.wait(timeout=5)
  '';
in pkgs.testers.runNixOSTest {
  name = "order-up-cook-providers";
  nodes.machine = {
    imports = [ kitchenModule ];
    services.order-up = { enable = true; user = "operator"; };
    system.stateVersion = "26.05";
    virtualisation.memorySize = 1536;
    services.order-up-cook = { inherit codex claude; };
    users.users.operator.isNormalUser = true;
  };
  testScript = ''
    machine.start()
    machine.wait_for_unit("multi-user.target")
    workspace = "/var/lib/order-up-cook/work/00000000-0000-4000-8000-000000000011/1/implement/00000000-0000-4000-8000-000000000012"
    operator = "runuser -u operator -- "
    machine.succeed(operator + f"sh -c 'umask 027; mkdir -p {workspace}/.git; chmod 2770 {workspace}'")
    for provider, version in [("codex", "${codex.version}"), ("claude", "${claude.version}")]:
        assert version in machine.succeed(operator + f"order-up-cook-{provider} --version", timeout=60)
        reply = machine.succeed(operator + f"env PASEO_AGENT_CWD={workspace} timeout 60s ${pkgs.python3}/bin/python3 ${handshake} {provider}", timeout=75)
        assert provider + " initialized" in reply
  '';
}
