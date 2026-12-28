# Paseo plugin

Install `plugin/` in Paseo. The plugin ID is `lific-inbox`.
The daemon range is `>=0.17.3 <0.23.0`. Apps can update independently from `>=0.17.3`.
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
Set `ORDER_UP_EMBEDDED_IN_GHOST_KITCHEN=1` on a hosted Ghost Kitchen daemon to hide the duplicate top-level `order up` sidebar row while keeping the screen available.
See [hosted setup](../docs/buzz-paseo.md) for containers and [Fleet](../docs/fleet.md) for activity across hosts.

## Daily workflow

1. Open **Now** to triage blockers, review finished threads, and track active work across projects. **Now** opens in **Board** layout by default; switch to **List** for the classic Andon view. In **Board** layout, blocking cards display an inline source-of-truth excerpt and typed visual blocks (`Show`, at most one `Ask`, or `Unstick`) so you can verify context before acting. Mark a finished item **✓ Checked** to move it to **Done today** until newer activity arrives.
2. Use **+ New task** to create work. Check the target and branch before submitting.
3. Follow the Kitchen Brigade in **Builder**. The Pass shows queued pull requests and recent failures.
4. Use **Health** to investigate repeated failures. Compare results in **Evals** before changing **Providers**.

Choose different model families for the Line Cook and Sous Chef. The Head Chef coordinates runs. The Expeditor checks each candidate.
Production releases require separate approval.

## Follow a run in chat

Select **Details** on a managed run card. **Route** shows the stations reached in each
attempt. Expand a station for recent updates, worker outcomes and check results.
A failed check stays in the route after a retry. Dashed circles show possible next
stations. They carry no time estimate.

**Agents** places worker sessions and checks on a shared time axis. Open a worker
below the chart to read its transcript. Handoffs count consecutive lanes that change
roles without overlapping. A dash means timing or result data is unavailable.

The full snapshot includes up to 96 recent stage transitions and 48 check and review
rounds. Older servers show a route based on thread events. Chat delivery and incremental
event responses omit the extra history.

## Troubleshooting

If the plugin is read-only, check `/ready` on the configured host. The server must report `controller` for managed runs.
If Lific cannot confirm a ticket, inspect `~/.local/state/order-up/intake/` before submitting again.
For workstream overrides, use `~/.config/order-up/order-up.json`. Keep the plan identifier stable to preserve discussion links.

## Draft corrections and replacements

The original conversation can correct draft text without a coding run.
After a merge, the card labels replaced attempts **Superseded** and keeps their history.
See [draft corrections and replacement runs](../docs/buzz-paseo.md#correct-draft-text-and-retire-replaced-work) for the controller operations.

## Owner decisions

Open **Inbox → Needs you** to see each open owner question. A matching implementation
run appears with the question. Follow-ups, separate questions and failed checks
keep their own actions. Use **View task** for the run history. **Reply in Paseo**
checks the current request before opening its delivered conversation. If the
request changed, refresh and read the replacement before answering.

The count shows the last known items during an outage. Older controllers can
show the task without the question text. A task comment on a Paseo decision
adds context and leaves the question open.

For a hosted run with a pending worker question, **Open question** checks the
current attempt, question, host and originating conversation. It opens that
conversation. A worker session stays separate from the owner conversation.
If the controller cannot verify a wait's recipient, use the original decision
chat. Unavailable requester and request time fields are labeled explicitly.

## Review optional shares

Open **Inbox → Needs you → Optional shares** below the decisions. Select **Review share** to read the exact revision.
A new revision replaces the previous summary and starts unread. Reading a share leaves every decision open.
**Snooze 24h** hides the revision for a day. **Archive** hides it until you restore it.
To bring either back early, open **Snoozed & archived** and choose **Restore**.
Select **Load older shares** to retrieve earlier pages, including archived results.
A separate paged request keeps large share histories out of the decision list.
These choices follow the owner across devices after refresh. They leave the chat read position unchanged.
Weekday triage points to the private digest and keeps previews out of tracker reports.

## Share an optional result

In the conversation that started a run, use `order_up_share_result` with the run ID, attempt, stable `item_id`, positive integer `revision` and summary. Add a question, recommendation and labeled options when feedback would help. Keep routine updates in the team thread. Use the existing decision flow when work must stop for an answer.

When an item includes a `recommendation` on a local host, **RunFeedback** promotes it to a one-click primary button and folds free-form replies behind **Custom reply**.

## Action Briefs in chat and Now

Interactive sessions also receive the `order_up_post_brief` tool. Use it to post a scannable card instead of a long prose summary:

- One-sentence `lead` with optional clickable `lead_link`.
- Up to 6 uniform `rows` (`primary` metric or signal, optional `secondary` detail, optional `@actor` pill, optional external `url`).
- One-sentence concrete `proposal`.
- Strictly at most one prominent `primary_action` (such as a one-click reply or link) and one subtle `secondary_action` drill-down.

Action Briefs appear at turn end in the chat timeline and mirror into **Now** as typed `Show` and `Ask` blocks. One-click brief replies execute idempotently through `order-up.brief.act` and reject production release approvals, rollback approvals, admin merges, and formal `Decision:` replies.

The lead can credit an implementation or visual worker from this attempt by supplying its `author_agent_id` and an immutable `artifact_ref`. The reference grants no access to the artifact.

- The tool posts to `/api/v1/runs/{id}/shares` with the signed conversation headers. The daemon supplies the owner as `recipient`. Retry the same content with the same revision. Increment the revision to replace an item and request fresh feedback.
- Read the latest item and answer at `GET /api/v1/runs/{id}/shares/{item_id}` or in the bound run snapshot’s `shares` list.
- The owner bridge posts `item_id`, `revision`, `attempt`, `recipient`, `conversation_agent_id` and `answer` to `/api/v1/runs/{id}/reply`. Retry the same answer after a lost acknowledgement. Refresh on conflict. Feedback appears in the original conversation without starting a turn or approving a merge or release.
