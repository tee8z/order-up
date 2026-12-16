# Run a controller with Litestream on Kubernetes

Use this pattern to give a hosted controller an independent, restorable backup.
One pod owns the controller's volume. A Litestream sidecar replicates its `runs.sqlite3` to object storage under a prefix that belongs to one developer.
[Fleet](fleet.md) reads every prefix with a separate read-only credential.

## Pod layout

```mermaid
flowchart LR
    subgraph Pod["Controller pod (Recreate, one replica)"]
        Restore["init: order-up-server restore"] --> Sidecar["native sidecar: litestream replicate"]
        Restore --> Server["order-up-server --controller"]
        Server -->|"control socket: flush, no wait"| Sidecar
    end
    Volume[("ReadWriteOnce volume · runs.sqlite3")] --- Pod
    Sidecar -->|"writer credential: order-up/alice/*"| Store[("Object store")]
    Server -->|"read: litestream ltx"| Store
    Fleet["order-up-fleet"] -->|"read-only credential: order-up/*"| Store
```

| Step | Container | What it does |
| --- | --- | --- |
| 1 | `restore` init container | Takes the controller lock and restores only when the database is missing. |
| 2 | `litestream` native sidecar | Replicates the database to the developer's prefix and serves a private control socket. |
| 3 | `order-up-server` | Opens the database, runs the controller and reports replication health. |

## Keep one writer

- Set the Deployment strategy to `Recreate` and `replicas: 1`. The old pod must stop before the new pod mounts the volume.
- Use a `ReadWriteOnce` volume. Never share one database between two controllers.
- Order Up takes `controller.lock` in the state directory before it restores or opens the database. The server retains the lock through HTTP, writer and runtime shutdown. A competing controller fails at startup.

A rolling update would start the new pod while the old one still writes. Its lock attempt then fails, and the pod restarts until the old one exits.

## Restore before replication starts

The restore must finish before Litestream starts. Litestream otherwise replicates whatever file the server creates, and that file can supersede the replica.
List the `restore` init container before the sidecar. Kubernetes starts init containers in order and waits for each regular one to finish.

```sh
order-up-server restore --config /config/order-up.json --from s3://example-bucket/order-up/alice
```

Set `state` in the controller config to the mounted state directory, for example `/data/order-up`.
The init command targets `runs.sqlite3` in that directory. Use that path for Litestream. Omit the server's optional `--db` override when restoring or replicating a controller.
The command stages the backup beside the database and checks it before installation.

- `PRAGMA integrity_check` returns `ok`.
- The runs table is readable. The command reports the run count and the newest run ID.
- The `kitchen_identity` table must contain exactly one canonical UUIDv4. A missing table fails recovery if the migration history includes version 0018 or later. Earlier replicas can acquire their first identity at startup.

For a replica with an identity, the restore command saves it in `runs.sqlite3.kitchen-id` on the volume before installing the database. Keep that file with the database. The init command checks an existing database against the saved identity before the sidecar starts. The server verifies it again after migrations on every startup. If installation stops after saving the identity, retry with the same kitchen's replica. A different or empty replica fails recovery.

An existing database is never overwritten. On a fresh volume with no saved identity, an empty prefix lets the server create a new database. Verify the configured prefix before first use. On an empty volume the identity comes from the supplied replica, so a successful restore alone cannot establish that the operator selected the correct kitchen.
Any other failure exits with status 2, and the pod does not start. Preserve the volume and investigate before you retry.

The server also accepts `--restore-from URL` and runs the same restore after it takes its lock.
Use the init container whenever a sidecar replicates the volume.

## Configure the sidecar

Run Litestream 0.5.17 or newer as a [native sidecar](https://kubernetes.io/docs/concepts/workloads/pods/sidecar-containers/). Set up an init container with `restartPolicy: Always`.
Kubernetes stops a native sidecar only after the main container exits, so the sidecar's shutdown sync sees the final writes.
Versions from 0.5.16 write LZ4 page blocks that 0.5.15 and older cannot read. Never restore those replicas with an older binary.

```yaml
socket:
  enabled: true
  path: /run/litestream/control.sock
  permissions: 384 # 0600
shutdown-sync-timeout: 30s
dbs:
  - path: /data/order-up/runs.sqlite3
    replica:
      type: s3
      bucket: example-bucket
      region: us-east-1
      path: order-up/alice
      sync-interval: 1m
```

Install `litestream` 0.5.17 or newer on `PATH` in both the restore and server images.
Run all three containers as the same non-root UID with writable state and socket directories so they can access the private identity file and socket.
Grant the restore container read and list access and the server list access to the same replica prefix. Keep replication write access with the sidecar.
For the S3 URLs shown here, also grant both CLI callers `s3:GetBucketLocation` on the bucket. The sidecar configuration supplies a region only to the sidecar.

Share `/run/litestream` between the sidecar and the server with an `emptyDir` volume. Keep the socket private to the pod.

## Shut down cleanly

On `SIGTERM` the server stops accepting requests, lets the controller drain, then lets the sole writer drain admitted writes and close its connections. The sidecar may keep SQLite open, so a final checkpoint is not guaranteed.
The following deadlines reserve time for the sidecar to upload the final writes.

| Stage | Bound |
| --- | --- |
| HTTP connections drain | 5 s |
| Controller and forecast readers share `--shutdown-grace-secs` | 30 s by default |
| Sole writer drains admitted writes and closes connections | remaining controller budget or 10 s, whichever is longer |
| Runtime waits for remaining blocking tasks | 5 s |
| Litestream shutdown sync (`shutdown-sync-timeout`) | 30 s |

Set `terminationGracePeriodSeconds: 90` with these defaults. Raise it if you raise either timeout.
A controller that overruns its grace is abandoned, and the server exits with status 2. The process holds the controller lock through runtime shutdown. Blocking tasks that exceed the final five seconds may be interrupted when the process exits. Committed data is safe in the WAL, and the next start recovers it.

## Report replication health

Start the server with the socket and the same replica URL.

```sh
order-up-server --read-write --controller --config /config/order-up.json \
  --litestream-socket /run/litestream/control.sock \
  --litestream-replica s3://example-bucket/order-up/alice
```

Every minute the server asks the sidecar to copy pending WAL frames into local LTX files and reads the newest local transaction.
The request carries neither `wait` nor `timeout`. Litestream ties a timed or waiting request to that request's lifetime and can roll back its own read transaction when the request returns.
The server then lists all replica levels with `litestream ltx` and records the highest transaction any level covers.
Each check lists the entire replica. The server rejects output larger than 8 MiB. Litestream 0.5.17 buffers the full listing in memory before the server checks its size. Configure retention and compaction, then measure peak memory and list costs with a representative replica before rollout.

A flush counts as a success when the replica covers its position, at the time of the flush.
An idle database is covered at once, so it stays healthy without heartbeat writes. A busy database ages until its uploads catch up.

| Signal | Meaning |
| --- | --- |
| `GET /api/v1/replication` | `configured: false` without Litestream; otherwise `state`, `lag_seconds`, `observed_txid`, `replicated_txid` and `error` |
| `healthy` | A covered flush is newer than `--replication-stale-secs` (900 by default). |
| `lagging` | No covered flush within that window. Uploads are slow or stopped. |
| `failed` | The latest check could not flush or list the replica. The API returns null positions and Prometheus omits their gauges. |
| `order_up_litestream_last_success_timestamp_seconds` | Unix seconds of the latest covered flush, or zero until the first confirmation. |

For the default threshold, alert when `time() - order_up_litestream_last_success_timestamp_seconds > 900` persists for two minutes. This catches a replica that never uploads and gives the first check time to finish. The API reports a null success time until the first confirmation.

Health is advisory. A replication failure never stops the controller or changes `/ready`.
Error values are fixed categories. Provider output stays out of logs and responses because it can contain credentials or object keys.

## Scope object-store access

Give each developer's writer a credential limited to its own prefix. It needs no other developer's objects.
This example uses AWS IAM. Translate it for another S3-compatible store.

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": ["s3:GetBucketLocation"],
      "Resource": "arn:aws:s3:::example-bucket"
    },
    {
      "Effect": "Allow",
      "Action": ["s3:ListBucket"],
      "Resource": "arn:aws:s3:::example-bucket",
      "Condition": { "StringLike": { "s3:prefix": "order-up/alice/*" } }
    },
    {
      "Effect": "Allow",
      "Action": ["s3:GetObject", "s3:PutObject", "s3:DeleteObject", "s3:AbortMultipartUpload"],
      "Resource": "arn:aws:s3:::example-bucket/order-up/alice/*"
    }
  ]
}
```

Give Fleet one read-only credential. Grant `s3:ListBucket` on `order-up/*` and `s3:GetObject` on `arn:aws:s3:::example-bucket/order-up/*`.
Never grant Fleet `PutObject` or `DeleteObject`. Bind each prefix to its kitchen in the [Fleet policy](fleet.md#prepare-the-replicas-and-access-policy).

Deliver credentials through a Secret as environment variables. Keep them out of command lines and URLs.

## Practice a restore

The [restore drill](../crates/order-up-server/src/restore_drill.rs) runs with the server tests when Litestream is available. It skips when the CLI is absent.
Install Litestream 0.5.17 or newer on `PATH` before running the drill.

```sh
litestream version
cargo test -p order-up-server --bin order-up-server drill_restores_two_sources_from_distinct_prefixes -- --nocapture
```
It replicates two synthetic kitchens to distinct prefixes of a local `file://` store with a real Litestream binary. Then it restores each prefix into scratch space.
The drill checks integrity, newest run IDs, kitchen identity and idle health. It compares a new write against a frozen copy of the replica to detect lag, then checks that the live replica catches up. It also verifies the last write before shutdown survives the restore.
Run as a non-root user to test directory permissions. With source B's prefix unreadable, source A still replicates and restores, B cannot restore, and B's objects stay unchanged.
A file store cannot model IAM, so test the policy above against your object store separately.

To drill against the real store, follow [Practice a restore](fleet.md#practice-a-restore) with the developer's own credential.
Also confirm that the credential cannot list or read another developer's prefix.
