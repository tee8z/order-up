# Run order up alongside Buzz and Paseo

Use one controller and one persistent SQLite directory per developer. The controller connects to the developer's Paseo daemon. Buzz agents in remote sandboxes do the coding and review.

## Package the image

The Buzz daemon Dockerfile can build the server and copy the plugin from a source checkout. Add this argument to the existing Buzz image build.

```sh
--build-context order-up-src=/absolute/path/to/order-up
```

For a repeatable release build, supply both arguments below instead. Use a source archive with a single top-level directory. Pin the checksum of the exact archive bytes in the consuming repository.

```sh
--build-arg ORDER_UP_TARBALL_URL="$archive_url" \
--build-arg ORDER_UP_TARBALL_SHA256="$archive_sha256"
```

Without either source, the daemon image omits order up. Check the resulting image before enabling the sibling container.

```sh
docker run --rm --entrypoint sh "$IMAGE" -ec '
  command -v paseo
  test -x /usr/local/bin/order-up-server
  test -r /opt/paseo-buzz/order-up/paseo-plugin.json
  /usr/local/bin/order-up-server --help
'
```

## Configure the controller

Mount a writable volume at `/data/order-up`. Save this example as `/data/order-up/projects.toml` and replace the repository and branch. The table key `demo` is the API target ID. Each target repository needs an `.order-up.toml` verification stage (or a `manifest` entry in `projects.toml`).

```toml
version = 2

[targets.demo]
name = "Demo"
project = "DEMO"
repository = "example/demo"
branch = "main"
deployment = "Open a draft pull request for review."
```

Save the following as `/data/order-up/config.json`. Replace the owner and adjust both paths to match the daemon. The agent file must contain the same provider list used by Buzz.

```json
{
  "state": "/data/order-up",
  "runtime": "remote",
  "owner": "alice",
  "host_alias": "buzz",
  "projects_file": "/data/order-up/projects.toml",
  "buzz_agents_file": "/etc/paseo-buzz/agents/agents.json",
  "remote_paseo_cwd": "/home/paseo/assistant",
  "github_write_enabled": false,
  "remote_ci_require_checks": true
}
```

Share the daemon's `PASEO_HOME` with the controller. Check that `paseo provider ls --json` shows providers from two model families for independent review. Omit the `buzz` block when using Paseo providers. Adding it selects the [direct Buzz CLI adapter](../ORDER-UP.md#remote-paseo-daemon-mode-buzz).

The example leaves GitHub writes disabled on the controller. Give the sandbox its own scoped permission to push a branch and create a draft PR.
Keep `remote_ci_require_checks` enabled. Omitting it allows verification to pass when GitHub reports no checks.

Supply `GITHUB_READ_TOKEN` through the runtime environment for private repositories. Grant read access to repository contents, pull requests, checks and commit statuses. Remote Git operations also need Git credentials in `~/.gitconfig` for private checkouts. With the configuration above, verification fails if GitHub reports no checks after the grace period.

## Start and verify

Run this command in the sibling container. The writer applies migrations on startup. Back up existing state before upgrading.

```sh
order-up-server --read-write --controller --runtime remote \
  --config /data/order-up/config.json \
  --db /data/order-up/runs.sqlite3 --listen 127.0.0.1:8741
```

Set `ORDER_UP_SERVER_API=http://127.0.0.1:8741` and `ORDER_UP_HOST_ALIAS=buzz` on the Paseo daemon. The containers must share loopback. Keep the API private to this developer.

Run these read-only checks from the daemon container. Expect HTTP 200 and controller mode from the readiness check. Confirm the order up plugin appears in Paseo.

```sh
curl -fsS http://127.0.0.1:8741/ready
curl -fsS http://127.0.0.1:8741/api/v1/summary
```

## Hand off one task

Use a disposable repository for the first run. This request starts work and can incur model costs. Send the same JSON as the text of the assistant's `order_up_write` operation `enqueue_run`.

```sh
curl -fsS -H 'Content-Type: application/json' -H 'X-Order-Up-Local: 1' \
  -d '{"target_id":"demo","title":"Document setup","instructions":"Add local setup steps to README.md and open a draft PR."}' \
  http://127.0.0.1:8741/api/v1/runs
```

To adopt an existing session instead, use `attach_session` or `POST /api/v1/runs/attach`. Include the same fields plus `agent_id` (Paseo agent UUID) and `provider` (registered provider ID).

Confirm the run appears in Paseo, the agent creates the expected draft PR, GitHub checks cover its exact commit and a different model family reviews it. Verify that a restart preserves the run.

To disable the integration, stop intake and wait for active runs to finish. Remove the daemon variables and sibling container together. Retain the volume for recovery.
