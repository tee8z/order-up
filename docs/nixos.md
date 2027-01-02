# Run Order Up on NixOS

Start with a fresh host or an isolated test machine. Supply the Order Up flake as `order-up` in your host module.
Create the [controller configuration](../README.md#configuring-it) for the operator. Set `owner` to your tracker identity.

## Enable the stack

The all-in-one module provides the server, board, workers, Paseo and local Lific. The Head Chef stays off until you enable the controller.
Replace `operator` and prepare [the registry](operations.md#enroll-a-repository) under `./kitchen` with the monitoring file, policies and `types/` directory.
Nix copies these files to the store. Keep credentials elsewhere.

```nix
{
  imports = [ order-up.nixosModules.allInOne ];
  services.order-up = {
    user = "operator";
    server = {
      controller = true;
      configFile = "/home/operator/.config/order-up/config.json";
      projectsFile = "${./kitchen}/projects.toml";
    };
    verifier.projectsFile = ./kitchen/projects.toml;
    verifier.monitoringFile = ./kitchen/monitoring.toml;
    verifier.manifestsDir = ./kitchen/manifests;
  };
}
```

Set `verifier.manifestsDir` when targets use out-of-tree `manifest = "manifests/<name>.toml"` files. Keep the same `manifests/` directory beside `server.projectsFile` so the controller resolves matching paths.

For a split installation, import `nixosModules.default` and enable only the [components you need](../nix/options.nix).
For controller mode, enable `server.readWrite` as well as `server.controller`.

## Check the installation

After activating the host, verify the accounts and services as the operator.

```sh
id order-up-cook
id order-up-expo
systemctl --user status order-up-server.service order-up-board.service
curl -fsS http://127.0.0.1:8741/ready
```

Expect distinct user IDs and `"mode":"controller"`. Configure two independent model families before starting a ticket.
Run `order-up-cook-login status` to test access. This sends one request per provider and may incur charges.
Use a disposable repository and confirm the draft PR matches the verified commit.

For GitHub repositories, [test the local PR gate](operations.md#replace-github-actions-with-a-local-pr-gate) before replacing required checks.

## Upgrade safely

The Line Cook uses `/var/lib/order-up-cook/home` for provider credentials. The Expeditor owns `/var/lib/paseo-kitchen/checks`.
If you used earlier account names, drain jobs and stop the controller first.
Back up the database and provision fresh accounts together with the matching launchers, firewall and sudo rules.
Sign in again with `order-up-cook-login`. Never share provider credentials with the Expeditor.
Check account ownership before restarting. Restore the previous system generation and its database backup if the checks fail.

Autodeploy is off by default. Set `services.order-up.autodeploy.repo` to a trusted source before enabling it. The default URL is intentionally unreachable.
Use `order-up-autodeploy rollback` for user-space changes. Host module changes require a NixOS generation switch.

### Allow for queue time during automatic deployments

The systemd service allows 35 minutes for the entire rollout, including waits for build capacity.
If the server and board each wait 90 minutes and build for 30 minutes, allow another five minutes for setup and recovery.
To use that budget, add this override to the host configuration.

```nix
{ lib, ... }:
{
  systemd.user.services.order-up-autodeploy.serviceConfig.TimeoutStartSec =
    lib.mkForce "4h5min";
}
```

This setting changes only the systemd deadline. Individual build limits still apply.
After activation, run `systemctl --user show order-up-autodeploy.service -p TimeoutStartUSec` to confirm the effective limit.

## Shared builders

On managed builders, run `builder-slot` first. If it fails, stop until the owner releases the reservation.
Submit checks through one admission gate. Adjust the repository name and budget for your host.

```sh
lab-job order-up-checks -- lab-gate --project example/order-up --memory-gb 6 --jobs 6 -- nix develop --command just check
```

### Verifier Cargo cache retention

Run the `order-up-verifier` package as the verifier account with Git on its path.
First update the verifier and let any checks or browser reviews started with the
previous version finish. Older sessions do not hold the workspace lock.

Inventory caches idle for at least 24 hours with the following command.
The threshold can range from 1 to 8760 hours.

```sh
order-up-verifier cache-gc 24
```

The JSON report counts inspected checkouts, measured profiles, removals and errors.
Compare `estimated_cache_bytes` with `estimated_eligible_bytes` to see how much
space you could recover. If `busy` is true, a check or browser review holds the
workspace lock. The report is partial. Try again when the verifier is idle.

To remove eligible caches, run `order-up-verifier cache-gc 24 --apply`.
Pass `--retire-hours 48` (must be at least the cache threshold) to also retire
completely idle checkouts and remove empty run directories once every entry in
the checkout has aged past the retirement threshold.
This checks eligibility again and reports `estimated_removed_bytes` and
`estimated_retired_bytes`.
Estimates count allocated blocks in single-link files. Check filesystem free
space to confirm actual savings. The command does not schedule future runs.

Cargo-tagged `target/debug`, `target/release`, cross-target triple profiles
(`target/<triple>/{debug,release}`), and auxiliary Cargo build directories
(`target/fuzz`, `target/mutants`, `target/llvm-cov-target`, `target/nextest`)
in verifier clones (including `-shardN` worktrees) qualify. For standard and
triple profiles, the command removes `deps`, `build`, `incremental`,
`.fingerprint` and `examples` after the profile directory and all candidate
files have aged past the threshold.
It skips tracked targets, locked builds and cache trees containing symlinks.
Checkouts (unless retired via `--retire-hours`), top-level binaries, reports,
shared compiler caches and worktree trash remain in place.

To inspect total workspace disk allocation without deleting anything, run:

```sh
order-up-verifier storage-inventory 24
```

This read-only, bounded inventory reports aggregate allocated bytes across
`checkout_files_bytes`, `git_objects_bytes`, `retained_cargo_bytes`,
`prunable_cargo_bytes` and `remaining_bytes` without following symlinks,
crossing mount points, double-counting hard links or logging private paths.
