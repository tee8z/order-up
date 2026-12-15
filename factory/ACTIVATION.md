# Validation, migration, and activation

This runbook covers validating changes in `order-up`, migrating an existing SQLite state database, activating NixOS host modules, and proving the end-to-end pipeline on a builder host.

## Deployment boundaries

NixOS host activation and user-space auto-deploy own separate layers:

```mermaid
flowchart TD
    PR["Merged PR on order-up (main)"]
    Host["NixOS Host Rollout (host flake)"]
    Auto["order-up-autodeploy (User Timer, Every 5m)"]
    SysUnits["OS Accounts, Sudo Rules, Verifier, Gate Policy, Agent Tools"]
    UserUnits["order-up-server, order-up-board, Paseo Plugin"]

    PR -->|"Pin flake input & deploy"| Host
    Host --> SysUnits
    Host -->|"Default fallback binaries"| UserUnits
    PR -->|"Builds via lab-gate"| Auto
    Auto -->|"Atomically updates current-* symlinks & restarts"| UserUnits
```

- **NixOS host rollout:** deploys system modules under `nix/` (OS accounts `factory-check` and `factory-coder`, sudo rules, `order-up-verifier` / `paseo-factory-check`, `order-up-gate` / `lab-gate`, `/etc/order-up/gate-policy.toml`, agent tools, and unit sandboxes).
- **User-space auto-deploy (`order-up-autodeploy`):** polls `main`, builds `order-up-server`, `order-up-board`, and the Paseo plugin through `lab-gate`, verifies health, and restarts the user services. It never modifies NixOS system modules or `/etc`.

## 1. Check builder reservation

Sections 1 and 2 apply to managed hosts with `builder-slot`, `lab-job` and `lab-gate`. For development on a personal machine, use [the contributor guide](../CONTRIBUTING.md).
Replace `example/order-up` with your repository name in the commands below.

Before running any build, test, lint, or Nix evaluation on a shared builder host, check the reservation:

```sh
builder-slot
```

- Exit `0`: reservation released; proceed using `lab-job` and `lab-gate`.
- Exit `75` (or error): builder reserved; stop and wait for explicit owner confirmation before running build work.

Do not infer release from idle processes or elapsed time. Do not nest `lab-gate` inside another lock-taking wrapper.

## 2. Validate on a builder host

Run fast local checks first, then batch Nix checks inside `lab-job` outside `paseo-agents.slice`:

```sh
just doc-check
lab-job order-up-checks -- lab-gate --project example/order-up --memory-gb 6 --jobs 6 -- nix develop --no-update-lock-file --command just check
```

Run Nix flake and VM integration checks under `--exclusive`:

```sh
lab-job order-up-nix -- lab-gate --project example/order-up --exclusive -- nix build --no-link \
  .#checks.x86_64-linux.rust \
  .#checks.x86_64-linux.plugin \
  .#checks.x86_64-linux.agent-tools \
  .#checks.x86_64-linux.order-up-stack-modes \
  .#checks.x86_64-linux.order-up-server \
  .#checks.x86_64-linux.order-up-board \
  .#checks.x86_64-linux.order-up-autodeploy \
  .#checks.x86_64-linux.order-up-all-in-one
```

Additional VM suites cover isolated components when those layers change: `order-up-parts`, `order-up-browser`, `order-up-coder`, `order-up-coder-adapters`, `order-up-coder-providers`, and `order-up-provider-registry`.

## 3. Migrate an existing database

Before upgrading an existing `runs.sqlite3` from a pre-SQLx installation, stop all database writers first:

```sh
systemctl --user stop order-up-server.service
systemctl --user stop paseo-factory.service 2>/dev/null || true
```

Inspect schema status, adopt the baseline (takes an automatic `VACUUM INTO` backup), and apply forward migrations:

```sh
order-up migrate status --database ~/.local/state/order-up/runs.sqlite3
order-up migrate adopt-baseline --database ~/.local/state/order-up/runs.sqlite3
order-up migrate up --database ~/.local/state/order-up/runs.sqlite3
```

For a brand-new database, pass `--create` to `order-up migrate up`. Re-running `adopt-baseline` on an already-adopted database is idempotent.

## 4. Activate NixOS modules

Before updating the host pin, configure the [site registry and verifier inputs](../README.md#1-turnkey-single-host-nixos-nixosmodulesallinone). Keep the controller's registry beside its type definitions and policies. Use the same registry for the verifier. Check that the controller and verifier use matching types and target profiles. Keep credentials outside the Nix store.

Your host configuration flake consumes `order-up` as a pinned flake input:

1. Merge the PR in `order-up`.
2. Update the `order-up` flake input in your host configuration (`nix flake update order-up`) and deploy.
3. Confirm host services and policy validation:

```sh
order-up-gate validate-policy
systemctl status factory-coder-providers.service order-up-paseo-prompt.service
systemctl --user status order-up-server.service order-up-board.service order-up-autodeploy.timer
factory-coder-login status
```

4. Reload the Paseo plugin if updated outside `order-up-autodeploy`, and confirm `paseo plugin ls --json` lists the plugin enabled.

If `order-up-autodeploy` is enabled, inspect its state with:

```sh
order-up-autodeploy status
```

Use `order-up-autodeploy rollback` to return to the previous user-space generation if a user-space update regresses.

## 5. Prove the pipeline end to end

Verify the live controller, verifier, reviewer, and publication path on a prepared low-risk task:

1. Confirm `order-up-server.service` answers `GET http://127.0.0.1:8741/ready` and `order-up-board.service` answers `GET http://127.0.0.1:8740/api/board.json`.
2. Confirm enrolled repositories carry valid `.order-up.toml` version 2 manifests on their base branches.
3. Queue the test task from the Paseo plugin or web UI.
4. Confirm every stage completes with recorded evidence: coding, Gitleaks & test-integrity scan, signed candidate bundle, isolated `paseo-factory-check` verification, independent cross-provider structured review, and exact-commit PR creation.
5. Cancel a separate queued task and confirm it launches no worker.
6. Confirm the candidate commit, tree, policy digest, logs, and PR URL appear on the tracker issue and in **Orders** / **Flow**.
