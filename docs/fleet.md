# Monitor multiple Order Up controllers with Fleet

Use Fleet to answer questions across developers' [Order Up deployments](architecture.md).
Which pull requests are waiting to merge? Is the same test failing on several hosts? How do review models compare?

Fleet is an optional, read-only service. Each controller still owns its queue, starts agents and decides when to merge.

## How data reaches Paseo

```mermaid
flowchart TD
    A[("Developer A · runs.sqlite3")] -->|Litestream| Store["LTX files by developer"]
    B[("Developer B · runs.sqlite3")] -->|Litestream| Store
    Store -->|Snapshots and changes| Cache[("Fleet SQLite replicas")]
    Cache -->|Live activity| Fleet["order-up-fleet"]
    Cache -->|Selected fields| Warehouse["Parquet and DuckDB"]
    Warehouse -->|Historical analytics| Fleet
    Fleet -->|Authorized results| Server["Local order-up-server proxy"]
    Server -->|Loopback| Plugin["Fleet view in Paseo"]
    Fleet -->|Read-only tools| MCP["MCP client"]
```

Fleet applies Litestream changes to a local copy of each developer's database.
The live view streams updates through server-sent events. Historical reports refresh separately, so a new run can appear before the charts update.

| Question | Where to look |
| --- | --- |
| Is work moving? | Check active runs, queued pull requests and recent merges in the Fleet view. |
| Is a test unreliable? | Check test health for failures and flaky results across hosts. |
| Which model should I investigate? | Compare evaluation scores over the same time window and repository filter. |
| Which models fix failed checks? | Compare [retries and recovery times](fleet-recovery.md) in Fleet analytics. |
| Is the data current? | Check each replica's health and lag before interpreting an empty queue. |

## Connect a Fleet service

This example assumes Litestream already replicates each host's `runs.sqlite3` and both services run on the same machine.
For distributed deployments, use a private, authenticated connection from each server to Fleet.

### Prepare the replicas and access policy

1. Give each developer a unique directory under the replication root, such as `replicas/alice/ltx/` and `replicas/bob/ltx/`.
2. Grant Fleet read access to the replicas and a separate writable work directory for caches and analytics.
3. Create a private `auth.toml` file. Replace the placeholder with a unique random token.
4. List the repositories this host can see in `allowed_repos`.

```toml
[[tokens]]
subject = "demo-host"
token = "<replace-with-a-private-token>"
allowed_repos = ["example/demo"]
```

### Start Fleet

Start the [Fleet service](../crates/order-up-fleet/src/main.rs) from the directory containing `replicas/` and `auth.toml`.

```sh
order-up-fleet --listen 127.0.0.1:8742 \
  --local-store ./replicas --work-dir ./fleet-work --auth-config ./auth.toml
```

For an S3-compatible store, replace `--local-store` with `--s3-endpoint`, `--s3-bucket` and `--s3-prefix`.
Use credentials with access to list and read the replication objects.

### Connect the Paseo host

1. On `order-up-server`, set `ORDER_UP_FLEET_URL=http://127.0.0.1:8742`.
2. Set `ORDER_UP_FLEET_TOKEN_FILE` to a private file containing only the matching token. Restart the server.
3. Open **Fleet** in the [Paseo plugin](../plugin/OVERVIEW.md). Confirm a known run from an allowed repository appears after replication.

## Access and privacy

The local server authenticates to Fleet on behalf of its clients. Scope its token to repositories every user of that server may see.
An empty `allowed_repos` list grants access to no repositories.
The same repository filtering applies to snapshots, streams, analytics and read-only Model Context Protocol (MCP) tools.

Fleet [selects fields](../crates/order-up-fleet/src/replica.rs) for reporting and excludes task instructions, review replies and raw logs.
The underlying replication files and SQLite caches can still contain sensitive data.
Restrict access to the store, work directory and token files. Keep them outside version control.

## Check the connection

Run `curl -fsS http://127.0.0.1:8742/ready` on the Fleet host. Expect `ok` when the service is listening.
Check the data path separately.

| Symptom | Next step |
| --- | --- |
| Fleet is unavailable in Paseo | Check the local server's Fleet URL and confirm it can reach the service. |
| A request returns HTTP 401 | Check that the token file matches the Fleet policy and the server can read it. |
| A known run is missing | Verify the repository name in `allowed_repos`, then check the developer's replication prefix and lag. |

## Recover a controller on startup

Add `--restore-from s3://example/replicas/alice` to the existing `order-up-server --read-write --controller --config …` command.
Use one replica URL per controller. Give the service a Litestream executable on its path and read access through its environment.
Use a version that supports `ltx -level all -json`, such as Litestream 0.5.18.
Keep credentials out of the command line.

The controller takes its lock first. If the database exists, startup skips recovery.
For a missing database, [Litestream restore](https://litestream.io/reference/restore/) runs with `-if-replica-exists` in a private directory beside the intended database.
If Litestream exits successfully without writing a database, Order Up lists transaction files across all compaction levels.
Only a successful empty listing allows normal initialization. Any remaining transaction files may indicate a damaged replica and stop startup.
Check the URL carefully because an unused prefix also looks empty.

Order Up checks SQLite integrity and the runs table before installing the restored file.
Restore errors, a 30-minute timeout, or leftover SQLite sidecars stop startup.
Preserve the volume and investigate before trying again. Starting without recovery can fork the controller's history.

### Practice a restore

1. Save a list of recent run IDs from the controller before the drill. Allow for replication lag.
2. Use the same replica URL and credentials on a machine with private scratch space.
3. Restore to an unused path and check the recovered data.

```sh
scratch=$(mktemp -d)
litestream restore -o "$scratch/runs.sqlite3" s3://example/replicas/alice
sqlite3 -readonly "$scratch/runs.sqlite3" 'PRAGMA integrity_check;'
sqlite3 -readonly "$scratch/runs.sqlite3" 'SELECT id FROM runs ORDER BY created DESC LIMIT 20;'
```

Expect `ok` and compare the IDs with the saved list. Investigate gaps before any cutover.
Protect the scratch copy as controller data and dispose of it after the drill.
