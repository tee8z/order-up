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
    Controller -->|Checks, review evidence, mark_pr_ready, merge| GH
```

Keep local write endpoints restricted to the pod's loopback interface.
When direct HTTP job events are enabled, expose `POST /api/v1/job-events` only on the internal cluster service; bearer-token authentication (`VerifiedObserverScope`) guards that route.
Give each developer a separate persistent volume so the run history survives pod replacement.
For a read-only view across developers, [connect Fleet](fleet.md) to replicas of those databases.

## How Order Up controls Buzz agents

**Task intake and wakeups.** The Paseo assistant submits tasks over the pod's local HTTP API (`POST /api/v1/runs` or `POST /api/v1/rpc`).
State-changing RPCs and `StepSupervisor` worker completions notify `Controller::serve_with_lock` through `tokio::sync::Notify`.
The controller dispatches newly enqueued runs and stage transitions immediately instead of waiting for `tick_seconds`.

**Pre-coding recon gating.** Under `[recon_policy]` in `agents.toml`, `run_on_small_first_attempt` defaults to `false` and `min_first_attempt_instructions_chars` defaults to `600`.
Small first-attempt tasks skip pre-coding recon by default.
Retries (`attempt > 1`), tasks with at least 600 trimmed instruction characters, and opt-in policies (`run_on_small_first_attempt = true`) still run recon.

**Direct job start and telemetry.** When `job_events.sandbox_manager_url`, `job_events.sandbox_manager_token_file`, and `job_events.ingest_url` are set, Order Up starts coding sandboxes through `POST /v1/jobs/start` and stops failed launches through `POST /v1/jobs/stop`.
The start happens in the `/api/v1/job-events/bind-thread` callback, on the real thread root, before the bridge publishes the mention.
Sandboxes post structured observations directly to `POST /api/v1/job-events` using a per-launch `VerifiedObserverScope` bearer token.
This direct path eliminates `buzz-job-receiver bind` and the in-cluster `buzz-job-receiver serve` sidecar.
When `sandbox_manager_url` is omitted, Order Up keeps the legacy bind and relay fallback.

**Direct delivery flow.**

```mermaid
flowchart LR
    Enqueue["enqueue_run / RPC"] --> Wake["Controller Notify wakeup"]
    Wake --> Bind["Bridge bind-thread callback"]
    Bind --> Start["POST /v1/jobs/start"]
    Start --> Sandbox["Buzz coding sandbox"]
    Sandbox -->|"Bearer token · dedup job-event:run:attempt:seq"| Events["POST /api/v1/job-events"]
    Sandbox -->|"Push & draft PR on head SHA"| Join{"Parallel on exact head SHA"}
    Join -->|"10s grace · 3s -> 10s poll"| CI["Remote ForgeCi checks"]
    Join -->|"Cross-family model"| Review["Independent review"]
    CI -->|"Fail -> cancel & stop review"| Retry["Coder retry"]
    Review -->|"Changes -> cancel CI poll"| Retry
    CI -->|"Pass"| Gate{"Fail-closed join"}
    Review -->|"Pass"| Gate
    Gate -->|"auto_open_pr = true"| Ready["update_pr_body + mark_pr_ready"]
    Gate -->|"auto_open_pr = false"| Pause["stage = ready (draft)"]
    Ready -->|"merge = review"| Queue["LandQueue + auto_bounds"]
    Queue -->|"All bounds pass"| Merge["merge_pr (or DryRunGitHub)"]
    Queue -->|"Bound exceeded"| Human["Stay Open for human merge"]
```

**Agent session bridge.** Order Up launches coding and review prompts through the Paseo CLI (`paseo run`) against the local Paseo daemon.
The daemon runs `buzz acp-bridge`, which carries Agent Client Protocol (ACP) turns over the Buzz relay to the sandbox.
This path uses [Paseo providers](#configure-the-controller). The optional [direct Buzz CLI adapter](operations.md#remote-paseo-daemon-mode-buzz) bypasses Paseo for agent communication.

## Follow a task from Paseo to GitHub

After [setup](#package-the-image), try this request in Paseo using the `demo` target from this guide.

> Hand this task to Order Up for target `demo`. Add local setup steps to README.md and open a pull request.

1. **Hand off the task.** The assistant calls `order_up_write` with `enqueue_run`. The RPC wakes `Controller::serve_with_lock` via `Notify` without requiring a tracker issue.
2. **Start the coding sandbox.** Order Up skips recon on short first attempts. When direct job events are enabled, it calls `POST /v1/jobs/start` when the bridge binds the coding session's thread, before the bridge publishes the mention. The Buzz agent edits the repository, pushes a branch, and opens a draft PR.
3. **Verify and review in parallel.** On standard remote `ForgeCi` runs, Order Up polls GitHub checks and runs cross-family review concurrently on the exact `head` SHA.
   - `RemoteCiVerifierConfig` waits 10 seconds (`initial_grace_period`) before failing on empty checks. It polls every 3 seconds and backs off to 10 seconds after 60 seconds.
   - Both CI and independent review must pass on identical `(run, attempt, head, tree)` before advancing.
   - If CI fails, Order Up cancels and stops any in-flight review session. Completed review findings stay recorded on a late CI failure.
   - If the reviewer requests changes, Order Up cancels CI polling immediately and returns the run to the coder.
4. **Promote to Open and enroll in The Pass.** When `auto_open_pr` and `github_write_enabled` are both `true`, the controller updates the PR body via `update_pr_body`. It promotes the draft via `mark_pr_ready` (GraphQL `markPullRequestReadyForReview` guarded by `OPEN` state and `expected_head_sha`) and moves to `pr_open`. Targets with `merge = "review"` immediately run `auto_enroll_open_pr` into the Land Queue under any enabled `[targets.<id>.merge.auto_bounds]`.
5. **Inspect the result.** Open **Builder** in the [Paseo plugin](../plugin/OVERVIEW.md) to follow the run. Open the PR on GitHub to inspect the diff, checks, and evidence.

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

### Hosted review format

Paseo and Buzz send the JSON Schema for each review inline. Return one JSON object in an `order-up-review` code block. Include only fields declared in the schema.

Each finding needs a `severity` of `blocker`, `major` or `minor`, plus `file`, `line` and `summary`. Put the failure scenario and suggested fix in `summary`. An invalid response stops the run even when the reviewer reports `pass`.

### Limit assignments by persona

For auto-discovered providers, add a `roles` array to each entry in the Buzz agents JSON. Use `"roles": ["coder"]` for a worker that implements changes and `"roles": ["reviewer"]` for a reviewer. The other supported roles are `advisor` and `recon`. An empty array disables all four assignments. Unknown role names grant nothing.

An explicit list takes precedence over legacy name matching. For older rosters, Order Up checks whole words in provider IDs and display labels, including IDs with public-key suffixes. It recognizes Brokkr and Bifrost as coders, Tyr, Loki, Forseti and Heimdall as reviewers, and Frigg as a manager outside the assignment pool. Unrecognized names retain their previous eligibility. Set explicit roles for custom specialists.

When using an explicit `agents.toml` policy, set `coder = false` on each provider that cannot implement changes. Use the existing `review`, `advisor` and `recon` flags for the other roles. A pin cannot override a role restriction. If a previously pinned coder becomes ineligible, clear the pin or select an eligible worker.

### Direct sandbox-manager job start and HTTP job events

To eliminate the in-cluster `buzz-job-receiver` sidecar and `buzz-job-receiver bind`, configure `job_events` with `sandbox_manager_url`, `sandbox_manager_token_file`, and `ingest_url`.

```json
{
  "job_events": {
    "sandbox_manager_url": "http://buzz-sandbox-manager.example.svc.cluster.local:8081",
    "sandbox_manager_token_file": "/var/run/secrets/buzz/sandbox-manager-token",
    "ingest_url": "http://order-up-server.example.svc.cluster.local:8741/api/v1/job-events",
    "developer": "alice",
    "isolated": true
  }
}
```

| Field | Required | Behavior |
| --- | --- | --- |
| `sandbox_manager_url` | Yes (for direct mode) | Base `http://` or `https://` URL of `buzz-sandbox-manager`. Enables direct `POST /v1/jobs/start` and `POST /v1/jobs/stop`. |
| `sandbox_manager_token_file` | Yes (for direct mode) | Path to a rotating bearer token file reread on every manager call. |
| `ingest_url` | Yes (for direct mode) | Direct `POST /api/v1/job-events` endpoint URL sent to the sandbox. |
| `developer` | No | Developer identifier sent to `POST /v1/jobs/start`. Defaults to `owner`. |
| `isolated` | No | Defaults to `true`. Instructs isolated sandboxes to use `buzz-job-git`. |
| `key_file`, `state_dir` | No | Omit both (the default) to start direct jobs without Nostr `ScopeGrant` signing. Set both only to opt into signed launch scopes through `buzz-job-receiver issue`. |

Direct mode does not need `receiver_cli_path`, `relay_url`, `manager_pubkey`, `chat_owner_pubkey`, or `namespace`.
The manager bearer token and the scoped `ingest_token` authenticate every launch.

When `sandbox_manager_url` is set, Order Up executes this direct flow:

1. Before launching the coding session, Order Up mints a per-launch `Observer::Gate` bearer token scoped to the target repository and run.
2. Order Up holds the start request in a single-use reservation and prepends a `<!-- order-up-bind:<nonce> -->` marker to the prompt.
3. `buzz acp-bridge` signs the thread root and calls `POST /api/v1/job-events/bind-thread` before it publishes the mention.
4. Order Up posts `DirectJobStartRequest` to `POST /v1/jobs/start` with that thread root, the scope, `ingest_url`, and minted `ingest_token`. The mention then reaches the job sandbox, so the manager does not start a second sandbox for the thread.
5. Order Up sets `allow_open_revision = true` only when revising an existing controller-owned PR on an `order-up/*` branch. Initial draft creation always sends `allow_open_revision = false`.
6. If launching the coding session fails, Order Up burns the reservation and calls `POST /v1/jobs/stop` for a sandbox that already started.
7. The sandbox posts batches of up to 256 `job_observation` events to `POST /api/v1/job-events` with `Authorization: Bearer <token>`.
8. `order-up-server` resolves the bearer token into `VerifiedObserverScope`, enforces scope authorization, and deduplicates events on `job-event:<run>:<attempt>:<seq>`.

This direct path bypasses `buzz-job-receiver bind` and the `buzz-job-receiver serve` sidecar.
The bind callback waits at most 210 seconds (or `timeout_secs`, if lower) for the start, below the bridge's 240-second callback timeout.
When `sandbox_manager_url` is omitted, Order Up preserves the legacy bind and relay workflow below.

### Optional implementation turn usage

Upgrade Order Up and any relay receiver before enabling usage on a Ghost Kitchen
manager. Enable it only for newly assigned jobs. An older assignment has no
stored usage scope, so Order Up refuses its reports. Local single-binary sessions
continue to use the adapter summary.

For direct HTTP, send the [turn usage fixture](../crates/order-up-server/tests/fixtures/turn-usage.json)
as the event payload. The session and project come from the direct scope. The
relay receiver adds these two fields from the verified binding to the observation.
Order Up checks them against the implementation assignment, repository, target,
run and attempt. It obtains the provider and model from the coding session.

For direct HTTP retries, Order Up compares the body using the original event
timestamp when the stored session and project match the verified assignment.
This covers runner results and usage in the same batch. Relay events and older
events without a recorded direct scope still require the original timestamp.

A direct sequence identifies one observation across all kinds. Repeated delivery
through either transport counts once per session, turn UUID and initial flag.
Conflicting measurements fail without a receipt. Send explicit nulls for missing
measurements. To protect aggregate reports from overflow, Order Up rejects a
turn or cumulative session exceeding 2,147,483,647 for any token counter or
1,000,000,000,000 microdollars ($1 million). The turn ledger retains nulls
and integer microdollars. Session totals sum each reported field independently,
falling back to adapter values when a field is absent throughout the session.
A missing field without an adapter value displays as zero in the existing
reports. Partial reports can therefore undercount spend. Usage cannot satisfy
a verification gate or authorize a merge.

### Legacy workspace bind fallback

When `job_events` is enabled without `sandbox_manager_url`, the bind callback runs `buzz-job-receiver bind` instead of starting a sandbox.
For that legacy path, select an active private workspace with `buzz paseo workspace list --owner <owner-pubkey>`.
Check that the owner, gateway, and workers can all post there, then copy the directory and channel UUID from the signed listing into `config.json`.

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
The bridge checks the current workspace and membership before posting; a changed channel fails the bind.
This works with separate homes and requires no gateway signing key in Order Up.
The workspace overrides any legacy provider channel.
A missing or mismatched workspace pin blocks a workspace launch, and shared channel directories are unsupported for job events.

### GitHub access

| Component | Access for this workflow |
| --- | --- |
| Order Up controller (`github_write_enabled = false`) | Strictly read-only; `HttpGitHubClient` refuses all writes locally without sending HTTP requests. Supply `GITHUB_READ_TOKEN_FILE` (reopened per request) or `GITHUB_READ_TOKEN` with read access to contents, PRs, checks, and commit statuses. |
| Order Up controller (`github_write_enabled = true`) | Enables PR body evidence updates (`update_pr_body`), draft promotion (`mark_pr_ready`), commit statuses, and Land Queue merges. Supply `GITHUB_WRITE_TOKEN_FILE` (reopened per write request); when unset, Order Up falls back to `GITHUB_TOKEN_FILE`, then `GITHUB_READ_TOKEN_FILE`. |
| Buzz coding sandbox | Give the agent separate repository-scoped credentials so it can push a branch and open a draft PR. |

For per-target `auto_open_pr` and `[targets.<id>.merge.auto_bounds]` examples (unrestricted `order-up` and bounded `backend`), see [The Pass and automatic landing policy](order-up.md#ready-to-copy-target-examples).

For the default `remote_verifier = "forge-ci"`, keep `remote_ci_require_checks` enabled.
If both check settings are omitted, verification can pass when GitHub reports no checks.
`RemoteCiVerifierConfig` uses a 10-second `initial_grace_period` and polls every 3 seconds initially, backing off to 10 seconds after 60 seconds.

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

### Cluster pre-flight admission

The controller samples namespace capacity before each coding start, but the verdict is advisory by default.
Starts proceed when the snapshot looks saturated, stale, or slow to provision. The resulting `Pending` pod drives the Cluster Autoscaler, and Kubernetes `ResourceQuota` admission stays authoritative.
To hold coding starts on the pre-flight verdict instead, set `cluster.enforce_preflight_quota = true`.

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
| Existing Order Up PR | `enqueue_run` with `kind: "revise"` | `POST /api/v1/runs` | `run_id` and stage `queued` |
| Read-only PR review | `enqueue_run` with `kind: "review"` | `POST /api/v1/runs` | `run_id` and stage `queued` |

For either operation, pass the JSON body as the `text` argument to `order_up_write`.
For `attach_session`, add `agent_id` (Paseo agent UUID) and `provider` (registered provider ID) to the example body.

Find the run in Paseo and open its pull request. Confirm GitHub checks and independent cross-family review cover the exact commit, and verify that a restart preserves the run.

### Revise an existing Order Up PR

A normal run always starts from the target branch and opens a new PR.
To change a PR that Order Up already opened, set `kind` to `"revise"` and add `pr_number` or `pr_url`.
The assistant tool `order_up_enqueue_run` uses this kind for "update PR #N" requests.

```json
{"target_id":"demo","title":"Update the docs in PR #111","instructions":"Update the setup steps to match the new flags.","kind":"revise","pr_number":111}
```

Order Up accepts the request only when all of these conditions are true:

- The PR is open and in the target repository.
- The PR head branch starts with `order-up/` and is not in a fork.
- The PR targets the target's configured branch.
- No other active run is working on the PR. A run in `pr_open` only observes the PR, so it does not block a revision.

Otherwise the request fails with a reason. Queue a normal run instead.

The coder starts from the live PR head and adds commits to the same branch.
Order Up checks the PR again before coding and fetches the exact head that GitHub reports.
Packaging rejects a candidate that does not descend from that head.
Publication fast-forwards the branch and updates the existing PR.
Order Up never force-pushes a revision and never opens a second PR.
Automatic Land Queue conflict recovery is off for revision runs, because it force-pushes.

The run base is the merge-base of the PR head and the target branch.
Verification, independent review, protected-path checks and the secret scan therefore cover the whole PR, not only the new commits.
A PR that already changes protected paths cannot be revised. Queue a normal run for that work.

## Merge refusal recovery

A refused GitHub merge no longer dequeues a verified PR unconditionally. The
Land Queue re-reads the PR and classifies the refusal:

| Refusal | Behavior |
| --- | --- |
| Required check expected or pending, or a transient GitHub error | Stays in `waiting_checks`. Retries back off from 15 s to 300 s, up to 12 times. |
| Base moved, head modified by the controller's own rebase, or GitHub reports a conflict | Returns to `queued`. The normal cycle runs again: rebase with lease, renewed verification, wait for the required checks of the new SHA, merge. Up to 5 advances. |
| A required check failed | Dequeued as `checks_failed`. |
| Permission, branch protection or review policy refusal | Dequeued as `MERGE_DENIED` with context. Nothing bypasses it. |
| PR merged, closed, drafted, retargeted or pushed to by someone else | Settled by the existing rules. An external push dequeues as `pushed_after_queue` and needs new verification and review. |
| Unrecognized refusal | Dequeued as `MERGE_FAILED`, as before. |

The retry ledger (`land_merge_recovery:<entry id>`) records counts, the next
attempt time and the head lineage in the database, so it survives restarts.
Exhausted budgets dequeue as `MERGE_RECOVERY_EXHAUSTED` with the spent counts,
heads and last refusal on the failure card. Each step appears as a
`landing_recovery` event on the run's Paseo card, and a dequeue as a
`landing_attention` event. Only `landing_attention` wakes the originating chat.
A refusal that arrives while GitHub still reports pending checks is treated as a
moved base when the target tip is no longer an ancestor of the verified head
or GitHub reports the PR as behind.

A `merge_pr` request for a run whose entry was dequeued as `MERGE_FAILED` or
`MERGE_RECOVERY_EXHAUSTED` recovers it in place. The controller revalidates
the original run evidence, enrollment authorization and automatic merge bounds,
requires the live PR head to equal the controller's recorded rebase, and
requires the patch identity to match the originally reviewed patch. The queue
also preserves that original reviewed patch identity across successive rebases
and stops the merge with a `landing_attention` notice if a rebase alters the
resulting patch. Recovery increments its counter atomically with the requeue
and keeps the prior failure visible in the entry reason and Paseo event. It
then revives the same queue entry, so no run, PR or entry is duplicated, and
the queue reruns every gate. A repeat request while the entry is active returns
`queued`. A request after the merge returns `merged`. Each entry accepts three
recoveries. Anything else is refused with an explanation: other dequeue
reasons, an externally changed branch, a changed patch, stale review, changed
policy or exceeded auto-merge bounds. When an already-promoted PR stops for
review, policy or patch drift, request a fresh independent review on its
current head with `enqueue_run` (`kind: "review"` and `pr_number`).

## Complete an existing PR from Paseo

The loopback endpoint `POST /api/v1/rpc` accepts `publish_pr`, `merge_pr` and
`resume_pr` as actions. Supply only `action`, the original `run_id` and the
full candidate SHA in `head`. The controller derives the repository, branch,
PR and owner from its own records. Hosted controllers require GitHub writes
and required CI checks. These actions apply to forge targets using review
mode. They cannot act as an enrolled approver.

- `publish_pr` queues a verified candidate for publication, retries a
  publication awaiting attention or promotes an existing verified draft.
  Promotion can write to GitHub even when merge simulation is enabled.
- `merge_pr` requests landing with the controller's existing verification
  and review evidence. It refuses dry-run mode. Inspect the Land Queue and
  the forge for the final outcome. If the PR's landing was already dequeued
  by a merge refusal (a legacy `MERGE_FAILED` entry or an exhausted merge
  retry budget), the same request recovers it: see
  [Merge refusal recovery](#merge-refusal-recovery).
- `resume_pr` can recheck a retained draft once after an invalid verdict
  or an interrupted hosted review. It requires a passing quick check and
  the same task, open draft, branch, commit and target policy. Verification and independent review run
  again on the same attempt. Changes requested during that review go back
  to the owner. A failed review verdict needs a separate decision.

When a verdict fails schema validation, `retry` uses that same check on the
draft. It never sends the retained draft back to the coder for this failure.
If Paseo lost contact, pickup is uncertain, or the previous controller reported
an unexpected `agentId`, check the original Buzz thread first.
The worker could still be running. Use `resume_pr` with the original run ID
and full commit only after ruling out an active review.
If the one resume has already run, inspect the draft and worker history before
deciding on a separate review.

### Correct draft text and retire replaced work

These loopback RPC actions require the signed Paseo conversation that started
the run. The assistant supplies run IDs. The controller looks up the target
and PR and retains its existing GitHub credentials.

1. Read `draft_description` with `run_id` and full `head` from the run that
   recorded the draft's current commit. For a revised PR this can be a later
   run. The response includes the description and its `body_sha256`.
2. Call `edit_draft_description` with the same fields, `body_sha256`, a unique
   literal `old_text` excerpt and its replacement `new_text`. The controller
   checks the draft, branch, base, repository, policy, head and body, edits
   the excerpt, then reads the result back. A concurrent GitHub edit can still
   race the write. After any uncertain result, read the draft again before
   deciding whether another edit is needed. Verification and review stay unchanged.
3. When a new implementation replaces a stopped run on a different PR, call
   `link_replacement` with the stopped `run_id`, its `attempt` and `replacement_run_id` in the
   same conversation and target. Link each stopped run separately. A link
   applies to the stopped attempt and takes effect on confirmed merge.
   The same operation works after the replacement has merged.

After a confirmed merge, stopped implementation runs for the same PR in the
same chat move to history automatically. The original card shows **Superseded**
and points to the merged work. Order Up preserves the prior result in the
thread event and leaves active runs, pending questions and independent reviews
alone. This operation never closes a PR on GitHub.

### Follow a resumed pull request

When you resume a draft from a different verified Paseo conversation on the same server, Order Up adds a read-only card after your assistant finishes its turn.
The card follows verification, independent review and publication. The chat gets a notice when the run needs attention or finishes.
The original chat keeps its controls and worker history. An archived chat stays archived.

The daemon supplies the signed conversation identity. Keep using the original run ID and commit. Do not add a chat ID to the request.
Recovery keeps the same attempt. A new review result can therefore appear after a formatting error without starting another coding worker.

## Troubleshoot a stalled run

| Symptom | What to check |
| --- | --- |
| The assistant has no `order_up_write` tool | Check `ORDER_UP_SERVER_API` on the daemon. Confirm that `/ready` responds from inside its container. |
| A branch exists without a draft PR | Check the coding sandbox's PR permissions. Open a draft for the pushed branch and confirm its head matches the agent's commit. |
| Verification reports no checks | Confirm the repository runs CI on draft PRs or branch pushes. Check the reported commit on GitHub and the controller's read permissions. |

To disable the integration, stop intake and wait for active runs to finish. Remove the daemon variables and controller container together. Retain the volume for recovery.

### Optional hosted exit interviews

This feature is off by default. Do not enable it until both ends support the
contract and the independent withdrawal sidecar is integrated.
The fixtures in `test-fixtures/exit-interview*-v1.json` are synthetic. Their
clock is 1800000000 Unix seconds.

An operator explicitly pins one known assignment model and positive conservative
`input_microusd_per_token` and `output_microusd_per_token` ceilings in
`job_events.exit_interview`. The controller omits the field on ordinary
launches, plain HTTP transports, signed relay grants, non-isolated jobs,
unknown prices or model mismatches, and whenever `ORDER_UP_EXIT_LAUNCHER`
is set, even to an invalid path. The writer also checks this setting before
staging, activation, claim, grant check and submission. Keep it unset on
both controller and server for hosted interviews. Managers whose Git policy requires Nostr grants are incompatible
with this grantless isolated mode. Keep interviews off for those jobs and
preserve their existing Git policy, grants and launch path. Never retry an
incompatible job with weaker Git permissions. Both the manager and ingest endpoints must use trusted HTTPS
without userinfo, query or fragment. The internal listener must be reachable
only through authenticated infrastructure with TLS termination and no request
body or credential logging. Pin the exact ingest URL on the manager using
`BUZZ_EXIT_INTERVIEW_INGEST_URL`. Older managers reject the new field.

After verifying the one-use bridge reservation, Order Up stages a hash for
the actual channel, root, agent, assignment round, session, target, forge and
repository. Only the manager receives the random `job_events.exit_interview_token`
at launch. It must mount it separately at mode 0400 for the agent alone.
Keep it out of environment variables, prompts, logs, sockets, relays and
outboxes. No launch retry is made for interviews. The manager must return
`exit_interview_expires_at` on successful start. The earliest of this time,
the original coding deadline and four hours bounds access. Missing confirmation
or an expiry more than four hours ahead leaves no usable capability. Coding observer expiry and revocation are unchanged.

The agent posts a claim to `{ingest_url}/exit-interview` using only the
interview bearer. HTTP 202 permits a bounded retry only while naturally idle
in the same live session. HTTP 204 skips. The worker must never wait for the
run or keep the sandbox alive. Coding often ends before verification and review,
so many jobs will already be gone. A coder exit alone cannot yield a grant.
The run must reach done, merged, closed or failed and have matching durable
non-initial turn usage. The writer orders completed turns by direct producer
sequence, never receipt time. A replay of an existing turn cannot change its
position. Newer turns invalidate an outstanding grant at check and submission.
The stable SHA-256 run cohort uses 26 of 256 buckets
for ordinary successes and 128 for failures, retries or runs with recorded tool errors.

A 200 grant lasts at most 50 seconds. Reserve 4096 input and 256 output
tokens against a ceiling of 50000 micro-USD using checked arithmetic. The
agent must check the identical grant again before posting the closed v1
result to `{ingest_url}/exit-interview/result`. HTTP 204 acknowledges the
committed report or its identical replay. Interview usage remains separate
from coding spend. Treat the fixed vocabulary as advisory, never as evidence
for a change without independent corroboration.

Both processes need the same trusted absolute `ORDER_UP_EXIT_AUTHORITY`
file with target_id, repository, forge_authority, valid_until_unix (within
one day) and withdrawn_runs. The writer rereads it for each operation.
Cancellation, reassignment, stop and withdrawal invalidate access.
A periodic sweep removes withdrawn reports and expired unfinished work.

Migration 0034 tracks direct bindings and turn order. Local and hosted
interviews reserve one shared dispatch per run in `exit_interviews`.
Authorized traces display only the matching grade attempt and implement role.
Local evidence uses an independent UUID. Hosted evidence uses the worker
turn digest and must join the original assignment and final usage in the
same snapshot. Only category and impact codes are stored for friction.

A conflicting primary PR URL blocks grants, submissions and reads. Interview
withdrawal follows the launch target, repository and forge even during a PR
conflict. Stopping the worker burns its bearer. A completed report retains
its proof, so a later authorized usage write can still invalidate it. When
a trace exceeds 128 turns, the authorized supporting turn takes the last
slot if necessary. Rolling back 0034 removes hosted proof and leaves the
0033 receipt in place to prevent another dispatch on upgrade.

Before enablement, add the independent withdrawal sidecar at staging,
consumption, publication and recall for every contributing run. Withhold
mixed summaries and recompute from permitted sources only.
