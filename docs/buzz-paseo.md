# Run Order Up in the cloud with Buzz and Paseo

Start a task in **Paseo** and follow it there through review. **Buzz** runs the coding and review agents in remote sandboxes.
**Order Up** keeps track of the work, checks the commit on GitHub, and sends feedback to the coding agent.

## What runs where

This guide assumes you already have a hosted Paseo daemon with Buzz providers and a working sandbox pool.
Run one Order Up controller alongside each developer's daemon. In Kubernetes, the two containers share a pod.

```mermaid
flowchart TD
    App["Paseo app"] <-->|Encrypted connection| Relay["Paseo relay"]
    subgraph Pod["One pod per developer"]
        subgraph Paseo["Paseo container"]
            Daemon["Paseo daemon · assistant and plugin"]
            Daemon <-->|Agent Client Protocol| Bridge["Buzz ACP bridge"]
        end
        subgraph OrderUp["Order Up container"]
            Controller["Order Up controller"] <-->|Commands and results| CLI["Paseo CLI"]
        end
        Daemon -->|Tasks and status queries over HTTP| Controller
        CLI <-->|Agent sessions| Daemon
    end
    Relay <--> Daemon
    Controller -->|Run history| DB[("Persistent SQLite volume")]
    Bridge <-->|Thread messages| Buzz["Buzz relay"]
    Buzz <-->|Tasks and replies| Agents["Buzz agent sandboxes"]
    Agents -->|Coding agent pushes branch and opens draft| GH["GitHub"]
    Controller -->|Read branch, pull request and checks| GH
```

Keep the controller API on the pod's loopback interface. Only the Paseo daemon needs to reach it.
Give each developer a separate persistent volume so the run history survives pod replacement.
For a read-only view across developers, [connect Fleet](fleet.md) to replicas of those databases.

## How Order Up controls Buzz agents

**Task intake.** The Paseo assistant submits your task to Order Up over the pod's local HTTP API.
The plugin uses the same API to show run status.

**Agent control.** Order Up calls back into the same Paseo daemon through the Paseo CLI.
It runs `paseo run` with the selected Buzz provider to start a coding or review session.
The daemon launches `buzz acp-bridge`, which translates Agent Client Protocol (ACP) requests into Buzz thread messages.
The sandbox manager starts or resumes a sandbox for the thread.

**Results.** Agent replies travel back through the Buzz relay and bridge to the Paseo daemon.
Order Up uses `paseo agent inspect` to check session state. It reads commit checks separately from GitHub.

This path uses [Paseo providers](#configure-the-controller). The optional [direct Buzz CLI adapter](operations.md#remote-paseo-daemon-mode-buzz) bypasses Paseo for agent communication.

## Follow a task from Paseo to GitHub

After [setup](#package-the-image), try this request in Paseo using the `demo` target from this guide.

> Hand this task to Order Up for target `demo`. Add local setup steps to README.md and open a draft pull request.

1. **Hand off the task.** The assistant calls `order_up_write` with `enqueue_run`. Order Up records a run without requiring a tracker issue.
2. **Open the draft.** Order Up starts a coding session through Paseo. The Buzz coding agent edits the README, pushes a branch, and opens a draft pull request (PR).
3. **Check the commit.** Order Up reads GitHub checks for the exact commit the agent pushed. With this configuration, missing checks fail verification after the grace period.
4. **Review the change.** After checks pass, Order Up starts a separate Paseo session with a reviewer from another model family. If the reviewer requests fixes, the coding agent revises the branch and Order Up checks the new commit.
5. **Inspect the result.** Open **Builder** in the [Paseo plugin](../plugin/OVERVIEW.md) to follow the run. Open the draft on GitHub to inspect the diff and checks.

If a Buzz agent is already working on the change, ask the assistant to [attach that session](#hand-off-one-task).
Order Up can follow the existing session without starting a second coding agent.

## Package the image

The Buzz daemon Dockerfile can build the server and copy the plugin from a source checkout.
Use the same image for the Paseo daemon and the Order Up controller. Add this argument to the existing Buzz image build.

```sh
--build-context order-up-src=/absolute/path/to/order-up
```

For a repeatable release build, supply both arguments below instead. Use a source archive with a single top-level directory. Pin the checksum of the exact archive bytes in the consuming repository.

```sh
--build-arg ORDER_UP_TARBALL_URL="$archive_url" \
--build-arg ORDER_UP_TARBALL_SHA256="$archive_sha256"
```

Without either source, the daemon image omits Order Up. Check the resulting image before enabling the controller container.

```sh
docker run --rm --entrypoint sh "$IMAGE" -ec '
  command -v paseo
  test -x /usr/local/bin/order-up-server
  test -r /opt/paseo-buzz/order-up/paseo-plugin.json
  /usr/local/bin/order-up-server --help
'
```

### Check eval readiness

The server binary includes the reviewer corpus and the versioned `order-up-core` benchmark suite.
At startup it extracts the suite into a temporary directory. Project and working-directory suites take precedence.
To supply your own suites, mount their directory read-only and set `ORDER_UP_BENCHMARKS_DIR` to its mount point.
This skips extraction. An empty mount with no project or working-directory suites leaves the benchmark catalog empty.
If temporary storage is unavailable, the server logs the extraction error and keeps reviewer evaluations available.

Call the local API with the same headers you would use to launch a run.
Include the configured write token when required.

```sh
curl -fsS -H 'X-Order-Up-Local: 1' http://127.0.0.1:8741/api/v1/evals/preflight
```

Open **Evals → Run eval** to see the admission check for the selected kind of evaluation.
A null `review_eval_blocker` means the controller can admit a reviewer request.
Launch still validates the request and checks provider availability during execution.
Use `GET /api/v1/evals/catalog` for case IDs and `GET /api/v1/evals/runs/{id}` for saved scores.

A zero `benchmark_suites` count means no valid suite was found under the active policy.
Check the mount, task files and policy before trying a benchmark.
A configured remote verifier cannot replay the local Git bundles produced by the benchmark runner.
The controller rejects these runs before starting an agent. Reviewer cases remain available independently.

Test a packaged server locally with Python 3 and Git.
The test runs the server on loopback with a fake Paseo CLI and a temporary database.
It checks one embedded case without benchmarks, restarts read-only, then checks both scores and the packaged suite.

```sh
python3 tests/hosted-evals.py "$server_package/bin/order-up-server"
```

For an unpackaged binary, add `--benchmarks ./benchmarks` to supply the suite on restart.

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
  "remote_ci_require_checks": true,
  "remote_ci_required_actions_check": "CI Result"
}
```

Choose one daemon selector. The controller refuses to start if both `PASEO_HOME` and `PASEO_HOST` are nonempty.

- For a shared home, mount the same `PASEO_HOME` in both containers. Run `paseo provider ls --json` from the controller.
- For separate homes, clear `PASEO_HOME` on the controller. Set `PASEO_HOST=127.0.0.1:6767` and supply the daemon's `PASEO_PASSWORD`. Run `paseo provider ls --json --host "$PASEO_HOST"` from the controller.

Confirm that the list includes providers from two model families for independent review.
The Buzz ACP bridge advertises no Paseo modes. For those providers, Order Up sends the provider and model without `--mode`.
The remote worker controls its permissions. A review role alone does not enforce a read-only filesystem.

Omit the `buzz` block when using Paseo providers. Adding it selects the [direct Buzz CLI adapter](operations.md#remote-paseo-daemon-mode-buzz).

### Route hosted job events through a workspace

For hosted `job_events`, select an active private workspace with `buzz paseo workspace list --owner <owner-pubkey>`.
Check that the owner, gateway and workers can all post there. Copy the directory and channel UUID from the signed listing into the controller config.

```json
{
  "remote_paseo_cwd": "/home/paseo/workspaces/dev",
  "remote_paseo_workspace": {
    "directory": "dev",
    "channel_id": "c655fa7e-7ac6-463a-83b3-c6c1b04aeda9"
  }
}
```

Order Up reserves the channel for the configured daemon working directory and the public key for the selected provider.
The bridge checks the current workspace and membership before posting. A changed channel fails the bind. Verify the new route before updating the pin.
This works with separate homes and requires no gateway signing key in Order Up.

The workspace overrides any legacy provider channel. Outside a workspace, omit the pin and use a provider with a default channel.
A missing or mismatched workspace pin blocks a workspace launch. Shared channel directories are unsupported for job events.

### GitHub access

| Component | Access for this workflow |
| --- | --- |
| Order Up controller | Keep `github_write_enabled` off. Use [a rotating token file](operations.md#remote-paseo-daemon-mode-buzz) or `GITHUB_READ_TOKEN` with read access to contents, pull requests, checks and commit statuses. Configure Git credentials separately for private checkouts. |
| Buzz coding sandbox | Give the agent separate credentials scoped to the target repository so it can push a branch and open a draft PR. |

For the default `remote_verifier = "forge-ci"`, keep `remote_ci_require_checks` enabled.
If both check settings are omitted, verification can pass when GitHub reports no checks.

The example requires the GitHub Actions job `CI Result`. Omit `remote_ci_required_actions_check` for repositories without a required Actions job.
Use the exact job name and keep it unique across workflows.
Order Up checks the latest run by job name on the candidate commit. It does not match a specific workflow file.
A matching legacy status, a different app, or a skipped or neutral run cannot satisfy this requirement.
If the check never appears, verification fails even when other checks pass.
With a named job, The Pass verifies each PR separately and checks its head again before merge.
It skips receipt reuse, speculative lanes and batch verification for this mode.

### Verify in a dedicated sandbox

To run the repository’s stages in a sandbox, remove `remote_ci_required_actions_check` and merge these settings into the controller’s JSON configuration.

```json
{
  "runtime": "remote",
  "remote_verifier": "sandbox",
  "remote_verifier_template": "order-up-verifier",
  "github_write_enabled": true
}
```

The controller needs Kubernetes worker access through in-cluster discovery or `cluster.mode = "kubernetes"`. Grant it permission to create, get and delete SandboxClaims and list pods in the developer's namespace. A missing backend or template name prevents startup. Sandbox verification ignores `remote_ci_require_checks` and never falls back to forge CI.

Set `remote_verifier_template` to the dedicated SandboxWarmPool name. Its `sandboxTemplateRef` must select the credential-free verifier template.
The [v1beta1 claim API](https://github.com/kubernetes-sigs/agent-sandbox/blob/main/extensions/api/v1beta1/sandboxclaim_types.go) selects templates through `warmPoolRef`. Supplying an environment variable requests a cold start.
Keep the verifier pool separate from the coding pool. Set `replicas: 0` because idle pods lack a verification request. Use a fresh pod with `restartPolicy: Never` and a container named `verifier` running `order-up-verifier sandbox`. Set `ORDER_UP_DATA_DIR` to a read-only copy of the enrolled `projects.toml`, type definitions and any fallback manifests. Supply writable scratch space. Disable service account token mounting and omit forge tokens, tracker keys, signing keys, cluster credentials and coding-agent secrets. Limit network egress to the registries and caches needed by the stages.

Check admission rules before switching a controller. A policy restricted to a coding warm pool or to coding environment variables will reject these claims.
Permit the controller to select only the designated verifier template and supply `ORDER_UP_VERIFY` and the `sandbox.users.io/order-up-verification` pod label.
Keep the credential and network restrictions on the verifier template. Preserve coding worker restrictions separately.

The claim supplies `ORDER_UP_VERIFY` with the exact candidate and base SHAs and verification metadata. For GitHub PRs it includes the canonical GitHub URL. For [explicit Git remotes](order-up.md#remote-landing-workers) the sandbox looks up the source in its read-only target registry.

Use a read-only Git cache that can serve both SHAs anonymously inside the sandbox. For private repositories, configure Git's `url.<mirror>.insteadOf` in the template to map the source URL to an HTTPS or filesystem mirror. Keep upstream authentication on the cache. A commit that exists only on the controller, such as an unpublished rebase, cannot pass until the cache can serve it.

The worker fetches read-only, checks ancestry, reads the base manifest and checks the policy digest. A candidate manifest edit requires manual review. Each phase uses the shortest selected stage's `hours` budget (default one hour). The controller reads the verifier's exit code and bounded control record from its Kubernetes termination message (`/dev/termination-log`). A lost or expired worker, stale claim, wrong SHA or policy mismatch cannot produce a passing receipt.

The controller records its intent before requesting a claim. If the create response is lost, it looks up the original name and checks the namespace, pool, lease, task labels and a unique creation marker. Restrict claim creation to the controller. Before the API returns a UID, a copy of all claim metadata would be indistinguishable from the original. A missing claim can still arrive until its lease expires. A bound claim is deleted only with a matching Kubernetes UID. The controller saves the result before requesting deletion and retries cleanup after a restart.

When quota is full, the pipeline requeues the same attempt with a retry deadline. Capacity delays and lost workers are separate from failed checks. Three infrastructure losses for the same gate stop automatic replacement. The pipeline checks the attempt, candidate, stage and cancellation flag in the same transaction that stores the verification receipt. A late pass cannot advance a cancelled run.

For branch protection set `status_context` on the target in `projects.toml`. Give only the controller a `GITHUB_TOKEN` with commit status write permission.
Require that context on the branch. Leave `github_write_enabled` off for a read-only controller that records receipts without publishing statuses.

### Compare quota decisions

Remote controllers compare coding admissions with a shadow ledger for the first 128 candidates per tick.
Sandbox verifier launches sample namespace capacity in parallel with claim creation.
If the claim request finishes first, the controller skips the unfinished observation.
The shadow decision never rejects a launch. Kubernetes makes the final admission decision.
Debug logs named `cluster quota shadow` report the scope, sample count and number of differences.

The controller stores pending holds in SQLite under `quota_shadow:v1:<namespace>`.
A fresh observation retires a hold when the session or claim appears. The shadow counts an active session or pending claim until a pod takes its place. A worker claim and its sandbox share one unit of demand.
Unconfirmed holds expire within 120 seconds or at the verifier deadline, whichever comes first.
A definite admission rejection or successful UID-bound cancellation releases the verifier hold. A transport error leaves it available for reconciliation.
The shadow uses the existing one-pod request and reported CPU and memory usage. It does not infer template requests from controller resources.
Only the ordered coding queue simulates backfill. A waiting head can be passed once and has three retries after its first fit failure.
Changes in limits, usage or pending demand reset the retry budget. No shadow operation creates or retries a Kubernetes claim.

### Check a verifier image locally

On Linux with Docker and jq, run the following from the repository root with a trusted local image.

```sh
bash tests/verifier-mirror/run.sh order-up-verifier:local
```

The script builds a disposable image with a synthetic repository, an anonymous file mirror and three claims.
Each case runs in a new container without networking or host mounts. It checks the passing and failing stage
receipts against the requested revisions and policy, then checks that an unrelated repository is refused.
The script removes the generated image tag on exit. Docker can retain cached layers.

This exercises the verifier binary and its Git mapping. Test the default entrypoint, actual termination message,
HTTPS trust, namespace isolation and claim cleanup separately in a disposable cluster.
Never publish this fixture image or use it for real work.

### Exercise Kubernetes locally

Run this opt-in test on a disposable Linux Docker host with cgroup v2.
It requires Bash, Python 3, jq, curl, GNU coreutils, k3d 5.8.3 and kubectl 1.36.
The node is a privileged container. The script uses the local Docker socket and a private kubeconfig.
It binds the API to loopback and needs network access to download the pinned release and images.

```sh
bash tests/k3d/run.sh
```

The test creates one K3s server with a 4 GiB limit and applies a two-CPU limit after creation.
Each namespace has its own controller identity, one-claim quota, Git mirror and persistent volume.
A cold worker checks its mirror, tries the other mirror and writes a synthetic result.
The test checks the claim and pod relationship, then saves the result to the owner's volume.
After removing workers and replacing the owner pods, both results must still be readable.

The test then raises one kitchen's claim quota to four and fills every slot.
The API must refuse a fifth claim. The fixture cancels one live worker, waits for quota to return and resubmits the waiting claim.
The other worker pods must keep their UIDs. The same exercise runs at a quota of two.
Each round ends with zero claims, sandboxes and worker pods.

The worker and owner are test doubles. The test covers Kubernetes behavior.
It does not run the Order Up controller or test a hosted cluster, private CA or real repository.
Use the image check above for the verifier binary.

The script deletes its cluster on exit and checks for leftover resources.
After a forced interruption, identify the exact trial name from the first output line.
Use `k3d cluster delete NAME` for that trial only. Docker may retain cached images.

## Start and verify

For replicated controllers, see [startup recovery and the restore drill](fleet.md#recover-a-controller-on-startup) before enabling `--restore-from`.

Back up existing state before upgrading. Run this command in the controller container. The writer applies migrations on startup.

```sh
order-up-server --read-write --controller --runtime remote \
  --config /data/order-up/config.json \
  --db /data/order-up/runs.sqlite3 --listen 127.0.0.1:8741
```

Set `ORDER_UP_SERVER_API=http://127.0.0.1:8741` and `ORDER_UP_HOST_ALIAS=buzz` on the Paseo daemon. The containers must share loopback. Keep the API private to this developer.

Run these read-only checks from the daemon container. Expect HTTP 200 and controller mode from the readiness check. Confirm the Order Up plugin appears in Paseo.

```sh
curl -fsS http://127.0.0.1:8741/ready
curl -fsS http://127.0.0.1:8741/api/v1/summary
```

## Hand off one task

Use a disposable repository for the first run. This request starts work and can incur model costs.
On hosts without backlog projects, open **New task**, select an enrolled repository and enter a title and acceptance criteria.
**Start order** queues work immediately. On hosts with backlog projects, saving a task leaves it in the backlog.

To submit the same order from another interface, use the [Paseo prompt](#follow-a-task-from-paseo-to-github) or run this request from the daemon container.

```sh
curl -fsS -H 'Content-Type: application/json' -H 'X-Order-Up-Local: 1' \
  -d '{"target_id":"demo","title":"Document setup","instructions":"Add local setup steps to README.md and open a draft PR."}' \
  http://127.0.0.1:8741/api/v1/runs
```

| Starting point | Assistant operation | Controller endpoint | Expected response |
| --- | --- | --- | --- |
| New task | `enqueue_run` | `POST /api/v1/runs` | `run_id` and stage `queued` |
| Existing coding session | `attach_session` | `POST /api/v1/runs/attach` | `run_id` and stage `coding` |

For either operation, pass the JSON body as the `text` argument to `order_up_write`.
For `attach_session`, add `agent_id` (Paseo agent UUID) and `provider` (registered provider ID) to the example body.

Find the run in Paseo and open its draft PR. Confirm GitHub checks cover the exact commit and a different model family reviews it. Verify that a restart preserves the run.

## Troubleshoot a stalled run

| Symptom | What to check |
| --- | --- |
| The assistant has no `order_up_write` tool | Check `ORDER_UP_SERVER_API` on the daemon. Confirm that `/ready` responds from inside its container. |
| A branch exists without a draft PR | Check the coding sandbox's PR permissions. Open a draft for the pushed branch and confirm its head matches the agent's commit. |
| Verification reports no checks | Confirm the repository runs CI on draft PRs or branch pushes. Check the reported commit on GitHub and the controller's read permissions. |

To disable the integration, stop intake and wait for active runs to finish. Remove the daemon variables and controller container together. Retain the volume for recovery.
