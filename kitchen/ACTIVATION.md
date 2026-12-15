# Run order up on NixOS

Start with a fresh host or an isolated test machine. Supply the order up flake as `order-up` in your host module.
Create the [controller configuration](../README.md#configuring-it) for the operator. Set `owner` to your tracker identity.

## Enable the stack

The all-in-one module provides the server, board, workers, Paseo and local Lific. The Head Chef stays off until you enable the controller.
Replace `operator` and prepare [the registry](../ORDER-UP.md#enroll-a-repository) under `./kitchen` with the monitoring file, policies and `types/` directory.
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
  };
}
```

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

For GitHub repositories, [test the local PR gate](../ORDER-UP.md#replace-github-actions-with-a-local-pr-gate) before replacing required checks.

## Upgrade safely

The Line Cook uses `/var/lib/order-up-cook/home` for provider credentials. The Expeditor owns `/var/lib/paseo-kitchen/checks`.
If you used earlier account names, drain jobs and stop the controller first.
Back up the database and provision fresh accounts together with the matching launchers, firewall and sudo rules.
Sign in again with `order-up-cook-login`. Never share provider credentials with the Expeditor.
Check account ownership before restarting. Restore the previous system generation and its database backup if the checks fail.

Autodeploy is off by default. Set `services.order-up.autodeploy.repo` to a trusted source before enabling it. The default URL is intentionally unreachable.
Use `order-up-autodeploy rollback` for user-space changes. Host module changes require a NixOS generation switch.

## Shared builders

On managed builders, run `builder-slot` first. If it fails, stop until the owner releases the reservation.
Submit checks through one admission gate. Adjust the repository name and budget for your host.

```sh
lab-job order-up-checks -- lab-gate --project example/order-up --memory-gb 6 --jobs 6 -- nix develop --command just check
```
