# Paseo plugin

Install `plugin/` in Paseo (`>=0.17.3 <0.22.0`). The plugin ID is `lific-inbox`.
Set `ORDER_UP_SERVER_API=http://127.0.0.1:8741` on the daemon. Give each connected host a distinct `ORDER_UP_HOST_ALIAS`.
See [hosted setup](../docs/buzz-paseo.md) for containers and [Fleet](../docs/fleet.md) for activity across hosts.

## Daily workflow

1. Open **Now** to answer a question or inspect a stopped ticket.
2. Use **+ New task** to create work. Check the target and branch before submitting.
3. Follow the Kitchen Brigade in **Builder**. The Pass shows queued pull requests and recent failures.
4. Use **Health** to investigate repeated failures. Compare results in **Evals** before changing **Providers**.

Choose different model families for the Line Cook and Sous Chef. The Head Chef coordinates runs. The Expeditor checks each candidate.
Production releases require separate approval.

## Troubleshooting

If the plugin is read-only, check `/ready` on the configured host. The server must report `controller` for managed runs.
If Lific cannot confirm a ticket, inspect `~/.local/state/order-up/intake/` before submitting again.
For workstream overrides, use `~/.config/order-up/order-up.json`. Keep the plan identifier stable to preserve discussion links.
