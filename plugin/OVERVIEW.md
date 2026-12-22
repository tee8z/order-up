# Paseo plugin

Install `plugin/` in Paseo. The plugin ID is `lific-inbox`.
The daemon range is `>=0.17.3 <0.22.0`. Apps can update independently from `>=0.17.3`.
Paseo 0.19 and later use `requirements.app` for the client bundle.
Earlier apps use the daemon range.

Daemons before 0.19 reject the `app` key. For these hosts, install a copy with only the daemon range.
Run from the repository root and use the printed directory as the plugin source.

```sh
mkdir -p "$HOME/.local/share/order-up"
legacy=$(mktemp -d "$HOME/.local/share/order-up/plugin.XXXXXXXX")
cp -R plugin/index.* plugin/client plugin/server plugin/shared plugin/OVERVIEW.md "$legacy/"
jq 'del(.requirements.app)' plugin/paseo-plugin.json > "$legacy/paseo-plugin.json"
printf '%s\n' "$legacy"
```

Set `ORDER_UP_SERVER_API=http://127.0.0.1:8741` on the daemon. Give each connected host a distinct `ORDER_UP_HOST_ALIAS`.
See [hosted setup](../docs/buzz-paseo.md) for containers and [Fleet](../docs/fleet.md) for activity across hosts.

## Daily workflow

1. Open **Now** to answer a question or inspect a stopped ticket.
2. Use **+ New task** to create work. Check the target and branch before submitting.
3. Follow live work in **Builder**. Use **Awaiting PR review**, **Recent**, and **Dequeue history** to inspect other runs.
4. Use **Health** to investigate repeated failures. Compare results in **Evals** before changing **Providers**.

Choose different model families for the Line Cook and Sous Chef. The Head Chef coordinates runs. The Expeditor checks each candidate.
Production releases require separate approval.

## Reading the counts

The sidebar and **Now** count decisions and stopped attempts once per card.
**Builder** opens on **Active**. A managed run can use several workers.
Coding counts running agents, and gating counts running verification workers.
Queued and provisioning workers have separate counts.

The controller samples Kubernetes every 30 seconds. Worker data expires after
five minutes. A successful empty cluster poll establishes idle status even
after a long quiet period. When telemetry goes stale, inspect the last
observation under **Cloud workers**. The dashboard also flags a saved **Now**
snapshot more than three minutes old.

Use **Dismiss** on a stopped attempt you no longer plan to retry. This moves
it to history and keeps the earlier result. Answer pending questions first.
**Clear resolved** rechecks stopped attempts across projects against recorded
merges in this kitchen. Both controls leave GitHub branches and PRs unchanged.

## Troubleshooting

If the plugin is read-only, check `/ready` on the configured host. The server must report `controller` for managed runs.
If Lific cannot confirm a ticket, inspect `~/.local/state/order-up/intake/` before submitting again.
For workstream overrides, use `~/.config/order-up/order-up.json`. Keep the plan identifier stable to preserve discussion links.

## Draft corrections and replacements

The original conversation can correct draft text without a coding run.
After a merge, the card labels replaced attempts **Superseded** and keeps their history.
See [draft corrections and replacement runs](../docs/buzz-paseo.md#correct-draft-text-and-retire-replaced-work) for the controller operations.
