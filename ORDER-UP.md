# Operating order up

[Local demo](README.md#try-it-locally) · [NixOS](kitchen/ACTIVATION.md) · [Hosted Paseo](docs/buzz-paseo.md) · [Security](SECURITY.md)

## Enroll a repository

1. Copy [the sample registry](kitchen/projects.toml). Set the repository, base branch and tracker project for each target.
2. Put `.order-up.toml` on the target's base branch. Review the commands before you enable the target.
3. Pass the registry to the Head Chef with `--projects FILE` or `projects_file` in the controller configuration. The CLI flag takes precedence.
4. Give the Expeditor the same registry and type definitions. If profile digests differ, update both copies before retrying.

The target key in `[targets.demo]` is the `target_id` for API requests. Keep credentials outside the registry.

## Define checks

The controller reads stages from the frozen base commit. A candidate cannot change its own verification commands.
This minimal example runs the target's locked Cargo tests.

```toml
version = 2

[stages.test]
name = "Workspace tests"
trigger = ["verification"]
argv = ["cargo", "test", "--workspace", "--locked"]
hours = 2
```

See [this repository's manifest](.order-up.toml) for path filters, resource budgets and quick checks.
[Project types](kitchen/types) supply reusable stages.
Inspect the resolved plan before submitting work.

```sh
order-up-verifier plan --repo DIR --target ID
```

## Find repeated setup steps

Run `order-up-worktree suggest --repo DIR` to find setup commands that recur across worktrees.
This opt-in command reads local agent logs. Review its output for sensitive details before sharing it.

## Follow a ticket

| Question | Where to look |
| --- | --- |
| Who owns the next step? | Open **Orders** and select the ticket. Check **Calls** for approval requests. |
| Why is work waiting? | **Flow** shows available slots. [Builder in dark mode](docs/builder.png) shows the Kitchen Brigade and queued checks. |
| Which model ran? | **Providers** shows assignments. **Evals** compares model results. |
| Why did a check fail? | Read the attempt log, then check **Health** for previous failures. |

## Turn recurring findings into regression checks

In **Health**, open **Proposed regression checks** and compare the two linked runs.
Health scans the latest 500 lessons across all targets. A proposal requires two distinct runs for the same target and rule.
Both findings must be observed repository or area reviews flagged as repeat violations and candidates for a deterministic check.
Owner preferences, inferred lessons and efficiency suggestions are excluded. Consolidating guidance leaves the evidence available.

Select **Queue or open upkeep run** to request a test, lint or focused API change.
The controller rechecks the latest 500 lessons for the selected target. Refresh Health if newer findings replaced either example.
Submitting the same pair reopens the same run. A second run for the same rule cannot start while the first is open.
The agent must explain how the check catches the mistake and accepts the corrected case.
Normal verification, protected paths, independent review and draft PR requirements apply.

## Local account boundaries

On NixOS, the operator coordinates two isolated accounts. Only the operator needs permission to publish a pull request.

```mermaid
sequenceDiagram
    participant Cook as order-up-cook
    participant Chef as Operator
    participant Expo as order-up-expo
    participant GH as GitHub
    Chef->>Cook: Start Line Cook session
    Cook-->>Chef: Return the patch
    Chef->>Chef: Sign and bundle candidate
    Chef->>Expo: Verify signed bundle
    Expo-->>Chef: Return check results
    opt Checks pass
        Chef->>Cook: Start Sous Chef session
        Cook-->>Chef: Return verdict
        opt Approved for publication
            Chef->>GH: Open draft PR at verified commit
        end
    end
```

The coding account uses provider credentials for separate coding and review sessions. The verifier receives no provider or publishing credentials.
See [provider policy](kitchen/agents.toml), [review criteria](kitchen/review-schema.json) and [hosted setup](docs/buzz-paseo.md) for remote workers.

## Merge through The Pass

Queue a ready pull request after reviewing its diff. The Pass rechecks the candidate against the current base.
Leave the branch untouched while queued. To revise it, cancel the queue entry first.

```sh
order-up-pr status 42 --repo example/demo
order-up-pr queue add 42 --repo example/demo
order-up-pr queue show 42 --repo example/demo
```

If a check fails, open the failure details before retrying. See the [speculative lane model](formal/tla/README.md) for parallel verification.
A merge does not grant release approval.

## Recover a local controller

The server requires `--read-write --controller --config FILE`. Only `builder-slot` uses `ORDER_UP_CONFIG` for its reservation check.
By default the controller stores `runs.sqlite3` under `state`. An explicit `--db` overrides that path.

| Symptom | Action |
| --- | --- |
| Connection refused | Check the server process and port. The dashboard defaults to loopback port 8741. |
| HTTP 421 | Use the configured hostname. Authenticate the proxy before adding `--allow-host`. |
| HTTP 405 on writes | The demo is read-only. Check the controller flags and restart with the reviewed configuration. |
| Controller lock error | Find the existing process using the same state directory. Stop it before starting another writer. |
| Migration error | Stop writers, preserve the database and inspect `order-up migrate status --database PATH`. |

Use `order-up-verifier backup SOURCE DEST` for a consistent backup. Test restoration on a separate copy before upgrading.
Keep the previous binary and database backup together.

## Remote Paseo daemon mode (Buzz)

Prefer the [hosted setup](docs/buzz-paseo.md) for Paseo providers. For direct Buzz CLI delivery, add a `buzz` block instead.
Replace the sample channel and public keys. Give each agent its own model family.

```json
{
  "state": "/data/order-up",
  "runtime": "remote",
  "owner": "alice",
  "host_alias": "buzz",
  "remote_ci_require_checks": true,
  "projects_file": "/data/order-up/projects.toml",
  "buzz": {
    "cli_path": "/usr/local/bin/buzz",
    "channel_id": "00000000-0000-4000-8000-000000000001",
    "agents": {
      "codex-sandbox": {
        "pubkey": "<64-hex-nostr-pubkey>",
        "family": "openai",
        "models": ["gpt-5.4"]
      },
      "claude-sandbox": {
        "pubkey": "<64-hex-nostr-pubkey>",
        "family": "anthropic",
        "models": ["claude-sonnet-4-6"]
      }
    }
  }
}
```
