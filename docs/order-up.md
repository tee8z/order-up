# The Pass for Git branches

The Pass can land a change using Git, the verifier and the controller database.
The branch workflow requires a fresh independent review of the verified source head and any approval mandated by the target. It fast-forwards the target to the exact signed
commit it verified. Order Up never releases.

## Enroll a target

Set the merge policy in the deployment's trusted `projects.toml` or `projects_file`.
A repository's stage manifest cannot change it.

```toml
version = 2

[targets.example]
name = "Example"
project = "DEMO"
repository = "team/project"
branch = "main"
deployment = "none"
land = "fast-forward"
merge = "approval"
approvers = ["person:alice"]
remote = "git@code.example.org:team/project.git"
max_rebuilds = 3
```

| Setting | Behavior |
| --- | --- |
| `land = "forge"` (default) | Use the existing pull request and forge merge API. |
| `land = "fast-forward"` | Push the verified signed candidate to the target with an ordinary Git push. |
| `merge = "manual"` (default) | A person queues the reviewed head. |
| `merge = "review"` | Queue automatically after verification and a passing independent review of the exact head. |
| `merge = "approval"` | Also require approval from a listed person or controller-launched agent for that head. |

Set `approvers` only for approval mode. Set `remote` only for fast-forward landing.
For pull requests, automatic enrollment waits for an open, published, non-draft request linked to the exact reviewed run.
An explicit remote selects a branch workflow without a forge API. A GitHub SSH or HTTPS URL works here, too.
Keep the repository identifier in `owner/name` form. Configure Git authentication outside the URL.

Without `remote`, fast-forward landing uses same-repository GitHub pull requests.
For a manual PR, the operator reviews the diff before queuing it. Manual PR admission does not require a linked Order Up review session.
The Pass updates the request branch with a lease on its expected head and waits for required checks.
It processes fast-forward PRs one at a time. A matching tree alone cannot substitute for verification of the signed commit.
Configure the controller's Git `user.email` with a committer address the host can verify.
The target update never uses force. GitHub can recognize the merge when the target contains the request head.

Local signing requires an SSH `signing_key` trusted by the host. A missing or invalid signature stops landing.
Use a verifier that can check Git bundles. Forge checks alone cannot verify an unpublished candidate.

Protect the target from deletion and forced updates. Grant the landing identity permission to fast-forward it.
The Pass checks both refs before pushing. Git compares the advertised target with the current value when accepting the update.
A different source ref can still change after the last check. For strict two-ref consistency, serialize writes on the server or freeze the source during landing. Keep the signing key and push credentials
away from coding sessions and the verifier. If your forge requires a pull
request or mandatory forge statuses for every update, use the
[pull request workflow](operations.md#merge-through-the-pass).
The explicit remote path leaves source branches intact and makes no API calls to
create, annotate, or close pull requests.

## Review and approve

Use a normal run or attach a coding session through `/api/v1/runs/attach`.
For an explicit remote, a branch alone cannot enter the queue. The controller checks its stored run,
verification identity, coding assignment, review session and effective verdict.
Carried reviews do not qualify.

The loopback operator acts as `person:<owner>`, where `owner` comes from the
controller configuration. Choose **Queue this head** or **Approve this head** on Orders, Flow, or Paseo's Now tab. The
loopback RPC accepts these JSON bodies through `POST /api/v1/rpc` using the
existing local write header and token if configured.

```json
{"action":"queue_status"}
{"action":"enqueue","run_id":"<ready run UUID>","head":"<40-character reviewed SHA>"}
{"action":"dequeue","id":17}
```

The controller creates a missing source branch for an unpublished run only
after authorization. It refuses to overwrite another head. A moved source
requires a fresh review and approval. A moved target causes a new squash
and verification. The explicit remote workflow limits these retries to `max_rebuilds`. A conflict, signing failure, or push
refusal needs attention. A failed verification leaves the target unchanged.
Dequeue is available until the controller records its intent to land.

## Agent approvals

To delegate approval, list `agent:release-risk` in `approvers` and add the
following definition to the reviewed `agents_policy_file`. Choose an enrolled
provider and model. The schema path is relative to that file and must describe
the standard structured review verdict.

```toml
[approvers.release-risk]
provider = "claude"
model = "claude-sonnet-4-6"
prompt = "Check deployment risk, migration safety and scope against the task."
schema = "review-schema.json"
```

The controller launches the first listed agent approver in a new read-only review
session. It records the session and decision against the exact head. Only a pass
after deterministic escalation counts. A declined or interrupted decision
requires another enrolled person or a new run. RPC callers cannot supply an
agent identity or a review receipt.

## Remote landing workers

With `runtime = "remote"` and an explicit Git `remote`, set `remote_verifier = "sandbox"` and configure a [dedicated verifier pool](buzz-paseo.md#verify-in-a-dedicated-sandbox).
The default forge CI backend cannot verify an explicit Git source. The controller stops before review if you select that combination.
The sandbox reads the target's `remote` from its own read-only copy of the same `projects.toml`. It checks the target profile digest before fetching the source and base commits. This workflow skips GitHub commit statuses.

Use anonymous HTTPS or a read-only filesystem mirror. For SSH sources, map the enrolled URL to an anonymous mirror in the verifier template's trusted Git configuration. For example, the target above can use this mapping.

```gitconfig
[url "https://mirror.example.org/team/project.git"]
    insteadOf = git@code.example.org:team/project.git
```

Keep upstream credentials on the mirror. Make both commits available before starting verification.
After review and approval, the landing worker separately verifies the signed squash from its bundle.

For remote fast-forward landing, set `worker` to the absolute path of a trusted session launcher in the target configuration.
Set the controller's `signing_key` to the expected SSH **public** key.
Give the controller read access to the refs. Keep push credentials and private keys in the worker session.

The launcher forwards arguments without shell evaluation. It copies each bundle into a private worker directory and substitutes the new absolute path.
Use the [worker example](../examples/git-landing-worker.py) in the trusted session. Keep its installed copy outside the candidate repository.

| Operation | Arguments after the operation | Result |
| --- | --- | --- |
| `publish` | remote, source SHA, bundle, source ref | Create an absent source ref using a lease. |
| `sign` | remote, base SHA, source SHA | Read an unsigned commit on stdin. Return its detached SSH signature. |
| `verify` | remote, base SHA, source SHA, candidate SHA, bundle | Return only the verified candidate SHA. |
| `push` | verification arguments followed by target ref, source ref and `head` or `base` | Update only the specified ref and exit successfully. |

The controller rereads the remote ref after a worker push. A mismatch needs an owner decision.
Scope each worker to a single target using `LAND_REMOTE`, `LAND_TARGET` (such as `refs/heads/main`) and `LAND_SOURCE_PREFIX` (such as `refs/heads/work/`).
Provide `LAND_SIGNING_KEY`, a trusted SSH allowed-signers file in `LAND_SIGNERS` and a private persistent directory in `LAND_RECEIPTS`.
Use a dedicated worker with repository-local Git hooks. The example expires verification after 30 minutes.

Set `LAND_VERIFIER` to an absolute path for your isolated verification dispatcher.
It accepts the bundle path, base SHA and candidate SHA, and returns the exact candidate SHA only on success.
Read the policy from the base. Run candidate code in a separate environment without the landing worker's credentials or receipt directory.
The example requires your own session transport and verification dispatcher.
