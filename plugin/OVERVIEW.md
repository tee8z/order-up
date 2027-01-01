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

1. Open **Now** to triage blockers, review finished threads, and track active work across projects. **Now** opens in **Board** layout by default; switch to **List** for the classic Andon view. In **Board** layout, blocking cards display an inline source-of-truth excerpt and typed visual blocks (`Show`, at most one `Ask`, or `Unstick`) so you can verify context before acting. Use **Acknowledge** to move an eligible update to **History** until newer activity arrives.
2. Use **+ New task** to create work. Check the target and branch before submitting.
3. Follow the Kitchen Brigade in **Builder**. The Pass shows queued pull requests and recent failures.
4. Use **Health** to investigate repeated failures. Compare results in **Evals** before changing **Providers**.

Choose different model families for the Line Cook and Sous Chef. The Head Chef coordinates runs. The Expeditor checks each candidate.
Production releases require separate approval.

## Check the Expediter

Open **Now** with all projects selected to see the latest counts for this host.
The **order up** panel beside the Expediter chat shows the same card.
Clients with chat footer support also show it below the conversation.
**Open Now** takes you to the existing decision controls.
Use **View activity** on Now when the web dashboard is available to inspect recent actions.

Counts describe runs across all projects on the current host. A single run can have several ways to respond.
The card hides counts when a sweep is stale, unavailable or on hold.
It shows **Status unavailable** if the controller cannot confirm the execution hold, including on older controller versions.
Opening or refreshing it never starts a model turn, posts a message or answers a question.
Closing the conversation leaves the card available in Now.

## Open a personal assistant

On a standalone host with enrolled subscriptions, select **Now → Personal assistant → Check subscriptions** with all projects selected.
Choose **Open Claude chat** or **Open Codex chat** to confirm the proposed provider.
If capacity changes, confirm the new choice. Each subscription keeps a separate chat.
No conversation, approvals, prompts or schedules transfer between accounts.
The assistant opens without a message. The Expediter and its existing thread remain independent.

### Enroll existing Paseo chats

On the standalone host, choose a dedicated foreground chat for each subscription.
Use stock Codex in `read-only` mode or stock Claude in `plan` mode.
Choose a specific model covered by the plan and disable API fallback and paid overages.
Keep each chat open and idle with no pending approvals.
Use `paseo ls` to find its ID.

Stock Paseo starts a provider session before a new chat can report its own account.
Order Up therefore only navigates to an existing enrolled chat. It never starts, wakes or replaces one.

Run this command locally for each chat, replacing the ID and model.
It prints an enrollment entry only for a provider account UUID or a Claude account and organization UUID pair.
Check the plan and account in Paseo before enrolling.

```sh
agent='<chat-uuid>'
model='<exact-model-id>'
paseo usage ls --agent "$agent" --refresh --json | node -e '
  const { createHash } = require("node:crypto")
  const [agent, model] = process.argv.slice(1)
  const uuid = /^[0-9a-f]{8}-[0-9a-f]{4}-[1-8][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i
  const rows = JSON.parse(require("node:fs").readFileSync(0, "utf8"))
  const native = rows.filter(r => ["claude", "codex"].includes(r.sourceId))
  if (native.length !== 1 || !uuid.test(agent)) process.exit(1)
  const { id, sourceId, report } = native[0]
  const keys = id.slice(sourceId.length + 1).split(".")
  if (!id.startsWith(sourceId + ":") || report.status !== "available" ||
      keys.length !== (sourceId === "codex" ? 1 : 2) || !keys.every(k => uuid.test(k))) process.exit(1)
  const pin = createHash("sha256").update(id).digest("hex")
  console.log(sourceId + "/" + model + "@" + pin + ":" + agent)
' "$agent" "$model"
```

Set `ORDER_UP_PERSONAL_SUBSCRIPTIONS` in the Order Up plugin process environment.
Join entries in preference order with commas. Use at most one chat per provider.

```text
ORDER_UP_PERSONAL_SUBSCRIPTIONS=claude/<model>@<fingerprint>:<chat-uuid>,codex/<model>@<fingerprint>:<chat-uuid>
```

Leaving the variable unset disables this action. Keep fingerprints private.
The plugin needs the stock `paseo` CLI on its path and the matching local daemon home.
The controller must report explicit interactive cooldown status, a fresh Active or Shadow sweep and a clear hold.
Both buttons check the provider list and the exact chat’s session, plan, account and remaining quota.
Readings expire after five minutes. Purchased credits cannot restore a depleted window.
If the chat closes, reopen it in Paseo before retrying. A different account requires a new enrollment.
Stock Paseo controls later user turns. Order Up cannot enforce billing changes made inside a running provider session.

## Review worker questions in Expediter

Open **Now → Expediter → Review questions**. The deck follows the current project filter.
Each card shows one pending question. Select **Review answers** to see the recommendation and up to two alternatives when they fit the question.
Tap an answer to fill the editable field or write your own. Only **Send answer** submits your reply.
**Skip** leaves the question open. **Previous** returns to the prior card.

When a suggestion is missing, a read-only decision model receives the scrubbed title, question and options.
Opening the deck requests advice for the current question and prepares the next card. A model failure leaves manual answers available.
Hosted replies go through the original chat. The question remains on Now until the worker receives the answer.
Protected questions require their original discussion. An unlinked task stays read-only.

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

On a local host, `RunFeedback` promotes a `recommendation` to a one-click primary button and folds free-form replies behind **Custom reply**.

The lead can credit an implementation or visual worker from this attempt by supplying its `author_agent_id` and an immutable `artifact_ref`. The reference grants no access to the artifact.

- The tool posts to `/api/v1/runs/{id}/shares` with the signed conversation headers. The daemon supplies the owner as `recipient`. Retry the same content with the same revision. Increment the revision to replace an item and request fresh feedback.
- Read the latest item and answer at `GET /api/v1/runs/{id}/shares/{item_id}` or in the bound run snapshot’s `shares` list.
- The owner bridge posts `item_id`, `revision`, `attempt`, `recipient`, `conversation_agent_id` and `answer` to `/api/v1/runs/{id}/reply`. Retry the same answer after a lost acknowledgement. Refresh on conflict. Feedback appears in the original conversation without starting a turn or approving a merge or release.

## Now and Ghost Kitchen attention counts

Read `GET /api/v1/summary` for `attentionCounts`. A null value means the stored board is pending or unavailable. Do not render that as zero.

Each `GET /api/v1/workstreams` entry in `needsYou` contributes once to its `section`. Count entries by key, never by title or PR URL.

- `now` counts explicit decisions, including pending questions, publication decisions and escalations that request a decision.
- Pending questions override age and maintenance. Match the run and raw attempt. For older snapshots missing the raw attempt, match the run ID alone.
- `stopped` keeps recent failures, interruptions and other inspection or retry options accessible. A missing timestamp does not make a failure a decision.
- `maintenance` includes other `skill-consolidate` stops. Nightly `regression-fix` and `dependency-update` stops follow the regular attention rules.
- `earlier` includes other stops whose `movedAt` is at least 72 hours old.
- `waiting` covers work queued for another worker or system.
- `unresolved` sums those five fields.

Use `attentionCounts.now` for the controller contribution to project and sidebar attention badges. The legacy `needsYouCount` also considers offers and overview counts.

Add live permission requests and actionable Pass approvals. Show agent errors, stale gates and diagnostic alerts under **Stopped**. A linked stop never consumes a permission request or approval.
Count an approval once per run. Skip approvals covered by a current run decision, superseded heads, pending branch updates and changed target policies.
Git-only targets use the queue for approval. For existing PRs, the board refresh checks publication status, sharing observations across runs for five minutes and retaining confirmed merges.
Closed, superseded or unconfirmed publication candidates remain available for inspection. These checks only affect presentation.
Each standalone installation uses its own sidebar row, even if host discovery stalls. Check **Settings → Sidebar** for hidden rows.
Open the row to see **Now** for that host. With all projects selected, attention, working and ready count the same cards on both surfaces.
**Builder** shows the separate queue and gate totals.
While counts load, the row shows **syncing**. If a source fails or the board, queue or viewer snapshot expires, the row identifies the unavailable source and hides partial totals.

The summary API cannot observe local Paseo agents or device preferences. The shared fixture in `tests/fixtures/focus.json` gives two controller actions and four combined actions.

Show running work and unseen finished updates separately. Neither contributes to attention. Waiting also includes passive queue rows and viewer snoozes.
Tiles, sidebar and the Now badge use the same owner actions. Acknowledging or snoozing an update removes it from update counts on all three surfaces.
History includes recent completions, acknowledged cards, and idle threads whose Paseo attention flag already cleared. Unchecked finished turns with a timestamp leave ready after 24 hours; same-day expirations move to History. A workstream timestamp change alone does not invalidate a viewer choice.

Last sync records the latest successful board read. Last work uses visible source activity across sections. Controller snapshots older than three minutes show as read-only.

Acknowledge moves eligible updates to History. Snooze moves them to Waiting for one hour. Reopen undoes either choice. Hard blockers cannot be acknowledged or snoozed.

Opening a thread acknowledges the displayed update after successful navigation dispatch. Asynchronous navigation must resolve. Failed navigation, cached updates and changed evidence leave the update unread.
Cached workstreams still allow navigation to tasks, history and links. Builder failures pause escalation dismissal. Queue failures pause approvals.

### Viewer storage and rollback

The plugin screen supplies no verified account ID. The viewer is the local Paseo device profile, partitioned by host ID.
Paseo stores `now-focus` version 1 in device settings. Reloads and restarts preserve marks. Profiles do not sync across devices. People sharing one profile and host share its marks.

Existing host Checked timestamps, acknowledgements and watermarks remain effective. Reopening a legacy check overrides only that exact record for this viewer.
The plugin leaves the host catch-up file unchanged by viewer actions. Storage errors pause viewer changes until settings reload. Resetting invalid settings requires confirmation and clears Now choices across hosts on this device.
The optional `missingSince` field tracks a missing card across complete snapshots. Pruning requires two successful observations at least one day apart. Failed or partial reads never trigger pruning.

Upgrade the controller and server before the plugin. Allow one board refresh for maintenance and attempt metadata. Older clients can still count stopped work until you upgrade the plugin.
Rollback restores the previous plugin and binaries without a database migration. Older plugins ignore the device settings and continue reading host Checked records.
