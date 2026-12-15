# Use Linear as the issue tracker

Use a separate controller state directory for each tracker and each Linear mapping.
Stop the controller before changing its configuration. Omit the top-level Lific
settings `lific_url` and `key_file` when using Linear. Supplying only one Lific
setting or combining either with Linear prevents startup. Configuring
`default_task_project` requires a tracker. Queue-only installations can still
omit the tracker and the default task project.

## Keep credentials in a command

Add this block to the controller configuration. Use the same Linear team keys in
the repository registry.

```json
{
  "linear": {
    "teams": ["OPS", "DEV"],
    "program": "/usr/local/bin/order-up-linear"
  }
}
```

**Only append to the team list.** Order Up packs the zero-based team index and
the issue number into `(index << 32) | number`. Here `OPS-42` maps to 42 and
`DEV-42` maps to 4294967338. Removing, replacing or moving a key can redirect
existing work to a different team. Order Up validates each list at startup,
without comparing it to earlier configurations. Configure 1 to 100 distinct
keys in uppercase.

The controller starts `program` directly with no arguments for each request.
The default is `order-up-linear` on PATH. The command reads one JSON object
with `query` and `variables` from stdin, authenticates to Linear and writes the
GraphQL response envelope to stdout. Pass through GraphQL errors even when the
response includes partial data. Exit nonzero for transport failures. The
controller limits each call to 20 seconds and 8 MiB of stdout.
Rate limits and temporary service failures are retryable. Stale writes report a conflict.
Other GraphQL errors refuse the request, including responses with partial data.

For example, a local helper can use a protected curl header file supplied by a
credential manager. Store the complete Authorization header in that file and
restrict access to the helper account. Keep credentials out of the controller
configuration, environment, command arguments and output.

```sh
#!/bin/sh
exec curl --disable --silent --show-error --max-time 18 \
  --header @/run/credentials/linear-header \
  --header 'Content-Type: application/json' \
  --data-binary @- https://api.linear.app/graphql
```

The command backend leaves person blockers and clearing waits unsupported.
It uses the issue's `updatedAt` in epoch milliseconds for `seq`.

## Existing direct HTTP configuration

The controller also accepts the original mapping of Linear team UUIDs to
permanent numeric slots. This mode reads the API key file directly. Keep the
file readable only by the controller user.

```json
{
  "linear": {
    "key_file": "~/.config/order-up/linear.key",
    "teams": {
      "12340000-0000-4000-8000-000000000000": 1
    },
    "question_label": "needs-call"
  }
}
```

Use 1 to 100 teams with distinct slots from 1 through 2097151. Keep every
assignment permanent. This mode retains microsecond revisions and person
blockers. The adapter adds the question label, creating it if needed, then
posts a comment naming the owner. Remove the label in Linear to clear the
question. If posting fails after labeling, check the issue before retrying.

## Task operations

Both modes list open tasks, read and post comments, create backlog issues, edit
tasks, link related issues and update status. Identical comments on a task
reuse a client ID. A duplicate may return a refusal. Provision any labels
needed by intake workflows, such as `kitchen-proposed`, on the team first.

The `update` RPC accepts a team's exact workflow state name or a generic
status. Generic values select the matching state with the lowest position.

| Order Up status | Linear state type |
| --- | --- |
| `backlog` | `backlog` (also includes `triage` on reads) |
| `todo` | `unstarted` |
| `active` | `started` |
| `done` | `completed` |
| `cancelled` | `canceled` |

Status and content edits re-fetch the issue and compare its revision before
writing. A concurrent edit can still occur between requests. When creating
an issue, Order Up appends a final paragraph beginning with `Order Up source:`.
Leave that paragraph intact so a retry can find the issue by source and title
or marker, even after completion.

Limit credential access to the selected teams and required operations.
See the [Linear GraphQL guide](https://linear.app/developers/graphql) for key setup.
