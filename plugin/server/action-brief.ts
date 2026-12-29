// Server-side Action Brief store, agent tool (`order_up_post_brief`), turn-end timeline
// delivery, and idempotent one-click action RPCs (`order-up.brief.act` / `order-up.brief.state`).

import { randomUUID } from "node:crypto";
import { mkdir, readFile, rename, writeFile } from "node:fs/promises";
import { homedir } from "node:os";
import { dirname, join } from "node:path";
import {
  defineAgentTool,
  type PluginHandlerContext,
  type PluginHookContext,
  type PluginHookPayload,
  type PluginServerContext,
} from "@getpaseo/plugin/server";
import { z } from "zod";
import {
  ACTION_BRIEF_ACTION_TONES,
  ACTION_BRIEF_KIND,
  ACTION_BRIEF_TONES,
  ACTION_BRIEF_VERSION,
  MAX_BRIEF_ACTION_LABEL_LEN,
  MAX_BRIEF_ACTOR_LEN,
  MAX_BRIEF_ID_LEN,
  MAX_BRIEF_LEAD_LEN,
  MAX_BRIEF_LINK_LABEL_LEN,
  MAX_BRIEF_MESSAGE_LEN,
  MAX_BRIEF_PRIMARY_LEN,
  MAX_BRIEF_PROPOSAL_LEN,
  MAX_BRIEF_ROWS,
  MAX_BRIEF_SECONDARY_LEN,
  actionBriefDataSchema,
  isProtectedBriefReplyMessage,
  orderUpBriefAct,
  orderUpBriefState,
  sanitizeActionBrief,
  type ActionBriefData,
} from "../shared/action-brief";
import { scrubCatchupText } from "../shared/catchup";
import {
  markCatchupBriefActed,
  recordCatchupBrief,
  serializeWrite,
  stampCatchupBriefTurnId,
} from "./catchup";

const MAX_BRIEF_RECORDS = 200;
const BRIEF_RETENTION_MS = 30 * 24 * 60 * 60 * 1000;
const DECISION_METADATA_KEY = "order-up-decision";

const persistedBriefRecordSchema = z.object({
  agentId: z.string().min(1).max(128),
  brief: actionBriefDataSchema,
  turnId: z.string().max(128).nullable().optional(),
  pendingTimelineAppend: z.boolean().default(false),
  actedSlot: z.enum(["primary", "secondary"]).nullable().optional(),
  actedLabel: z.string().max(MAX_BRIEF_ACTION_LABEL_LEN).nullable().optional(),
  actedAtMs: z.number().int().nonnegative().nullable().optional(),
});

const persistedBriefStoreSchema = z.object({
  records: z.record(z.string().max(240), persistedBriefRecordSchema),
  updatedAt: z.number().int().nonnegative(),
});

type PersistedBriefRecord = z.infer<typeof persistedBriefRecordSchema>;
type PersistedBriefStore = z.infer<typeof persistedBriefStoreSchema>;

export function resolveActionBriefStoreFile(env: NodeJS.ProcessEnv = process.env): string {
  const explicit = env.ORDER_UP_ACTION_BRIEFS_FILE?.trim();
  if (explicit) return explicit;
  return join(env.HOME?.trim() || homedir(), ".local/state/order-up/action-briefs.json");
}

function recordKey(agentId: string, briefId: string): string {
  return `${agentId}:${briefId}`;
}

function emptyStore(nowMs = Date.now()): PersistedBriefStore {
  return { records: {}, updatedAt: nowMs };
}

function pruneStore(store: PersistedBriefStore, nowMs: number): PersistedBriefStore {
  const cutoff = nowMs - BRIEF_RETENTION_MS;
  const entries = Object.entries(store.records)
    .filter(([, rec]) => rec.brief.createdAtMs >= cutoff)
    .sort((a, b) => b[1].brief.createdAtMs - a[1].brief.createdAtMs)
    .slice(0, MAX_BRIEF_RECORDS);
  return {
    records: Object.fromEntries(entries),
    updatedAt: nowMs,
  };
}

async function readStore(file: string): Promise<PersistedBriefStore> {
  let raw: string;
  try {
    raw = await readFile(file, "utf8");
  } catch (error) {
    if ((error as NodeJS.ErrnoException)?.code === "ENOENT") return emptyStore();
    throw error;
  }
  try {
    return persistedBriefStoreSchema.parse(JSON.parse(raw));
  } catch {
    throw new Error("Invalid action-brief store file.");
  }
}

async function writeStore(file: string, store: PersistedBriefStore): Promise<void> {
  await mkdir(dirname(file), { recursive: true, mode: 0o700 });
  const temp = `${file}.${randomUUID()}.tmp`;
  await writeFile(temp, `${JSON.stringify(store)}\n`, { mode: 0o600 });
  await rename(temp, file);
}

function isOrderUpWorker(request: PluginHookPayload<"agent.open.before">["request"]): boolean {
  const labels = request.labels ?? {};
  const metadata = request.metadata ?? {};
  return Boolean(
    labels.order_up_run ||
      labels["order-up-run"] ||
      metadata.order_up_worker === true ||
      metadata[DECISION_METADATA_KEY],
  );
}

export const ACTION_BRIEF_PROMPT_GUIDANCE = [
  "Keep status, triage, workload, and recommendation responses concise and actionable:",
  "skip greetings, emoji section headers, and sign-offs; lead with the core signal, list scannable sorted facts, and state one concrete recommendation.",
  "When a response has a scannable summary or a clear next action, call order_up_post_brief so Paseo renders a clean card with a one-click primary button instead of a wall of text, then keep your chat text brief so it does not duplicate the card.",
  "Never use order_up_post_brief for production release approvals, rollback approvals, admin merges, or formal Decision: replies.",
].join(" ");

const toolActionInputSchema = z
  .object({
    label: z.string().trim().min(1).max(MAX_BRIEF_ACTION_LABEL_LEN),
    kind: z.enum(["reply", "open_url"]),
    message: z.string().trim().min(1).max(MAX_BRIEF_MESSAGE_LEN).optional(),
    url: z.string().trim().min(1).max(512).optional(),
    tone: z.enum(ACTION_BRIEF_ACTION_TONES).optional(),
  })
  .strict();

export const postBriefToolInputSchema = z
  .object({
    brief_id: z.string().trim().min(1).max(MAX_BRIEF_ID_LEN).optional(),
    lead: z
      .string()
      .trim()
      .min(1)
      .max(MAX_BRIEF_LEAD_LEN)
      .describe(
        "Single-sentence core signal (no greeting or emoji heading). Wrap key entities in **bold**.",
      ),
    lead_link: z
      .object({
        label: z.string().trim().min(1).max(MAX_BRIEF_LINK_LABEL_LEN),
        url: z.string().trim().min(1).max(512),
      })
      .strict()
      .optional(),
    rows: z
      .array(
        z
          .object({
            primary: z
              .string()
              .trim()
              .min(1)
              .max(MAX_BRIEF_PRIMARY_LEN)
              .describe("Bold leading count or signal, e.g. '5 in progress'."),
            secondary: z
              .string()
              .trim()
              .min(1)
              .max(MAX_BRIEF_SECONDARY_LEN)
              .optional()
              .describe("Muted companion metric or detail, e.g. '2 completed'."),
            actor: z
              .string()
              .trim()
              .min(1)
              .max(MAX_BRIEF_ACTOR_LEN)
              .optional()
              .describe("Owner or agent pill, e.g. '@Tomás Rivera'."),
            url: z.string().trim().min(1).max(512).optional(),
            tone: z.enum(ACTION_BRIEF_TONES).optional(),
          })
          .strict(),
      )
      .max(MAX_BRIEF_ROWS)
      .optional()
      .describe("Up to 6 uniform scannable rows sorted by priority or count."),
    proposal: z
      .string()
      .trim()
      .min(1)
      .max(MAX_BRIEF_PROPOSAL_LEN)
      .optional()
      .describe("Concrete 1-sentence recommendation. Wrap issue/target names in **bold**."),
    primary_action: toolActionInputSchema
      .optional()
      .describe(
        "Single prominent commit button naming the exact action (e.g. 'Move both issues').",
      ),
    secondary_action: toolActionInputSchema
      .optional()
      .describe("Single subtle drill-down button (e.g. 'View workload')."),
  })
  .strict();

export type ActionBriefOptions = {
  readonly env?: NodeJS.ProcessEnv;
  readonly file?: string;
  readonly catchupFile?: string;
  readonly now?: () => number;
};

async function appendBriefToTimeline(
  paseo: PluginHookContext["paseo"],
  agentId: string,
  brief: ActionBriefData,
): Promise<boolean> {
  const ref = paseo?.agents?.ref?.(agentId);
  if (!ref?.timeline || typeof ref.timeline.append !== "function") return false;
  await ref.timeline.append({
    type: "plugin",
    id: `order-up-brief:${brief.briefId}`,
    kind: ACTION_BRIEF_KIND,
    version: ACTION_BRIEF_VERSION,
    data: brief,
  } as Parameters<typeof ref.timeline.append>[0]);
  return true;
}

export function buildPostBriefTool(options: ActionBriefOptions = {}) {
  const env = options.env ?? process.env;
  const now = options.now ?? (() => Date.now());
  const storeFile = options.file ?? resolveActionBriefStoreFile(env);

  return defineAgentTool({
    name: "order_up_post_brief",
    description:
      "Post a scannable, one-click actionable summary card into this conversation and the Now board. Lead with one core signal sentence, up to 6 sorted uniform rows, one concrete proposal sentence, one specific primary button (e.g. 'Move both issues'), and at most one secondary drill-down button. Never use for production release, rollback, admin merge, or formal Decision: approvals.",
    input: postBriefToolInputSchema,
    async execute(input, { agent }) {
      const createdAtMs = Math.max(0, Math.floor(now()));
      const sanitized = sanitizeActionBrief(
        {
          briefId: input.brief_id,
          lead: input.lead,
          leadLink: input.lead_link ?? null,
          rows: input.rows ?? [],
          proposal: input.proposal ?? null,
          primaryAction: input.primary_action ?? null,
          secondaryAction: input.secondary_action ?? null,
          createdAtMs,
        },
        scrubCatchupText,
        { fallbackBriefId: randomUUID(), nowMs: createdAtMs },
      );
      if (!sanitized.ok) {
        return { isError: true, text: sanitized.error };
      }
      const brief = sanitized.brief;
      const key = recordKey(agent.id, brief.briefId);

      await serializeWrite(storeFile, async () => {
        const current = await readStore(storeFile);
        const existing = current.records[key];
        const nextRecord: PersistedBriefRecord = {
          agentId: agent.id,
          brief,
          turnId: existing?.turnId ?? null,
          pendingTimelineAppend: true,
          actedSlot: existing?.actedSlot ?? null,
          actedLabel: existing?.actedLabel ?? null,
          actedAtMs: existing?.actedAtMs ?? null,
        };
        const next = pruneStore(
          {
            records: { ...current.records, [key]: nextRecord },
            updatedAt: createdAtMs,
          },
          createdAtMs,
        );
        await writeStore(storeFile, next);
      });

      // Mirror into catch-up state so the Now board shows the structured Show/Ask blocks immediately.
      try {
        await recordCatchupBrief(
          `agent:${agent.id}`,
          { ...brief, turnId: null, actedSlot: null, actedLabel: null, actedAtMs: null },
          { file: options.catchupFile, nowMs: createdAtMs },
        );
      } catch {
        // Best-effort mirror to catch-up state; chat timeline card remains authoritative.
      }

      return {
        text: JSON.stringify({
          brief_id: brief.briefId,
          status: "queued_for_turn_end",
          note: "Card will appear at the end of this turn; keep your reply concise so it does not duplicate the card.",
        }),
      };
    },
  });
}

/**
 * Flushes staged Action Briefs onto the agent timeline at turn end so Paseo renders
 * them as full-width interactive cards rather than folding them into the tool summary.
 */
export async function flushPendingActionBriefs(
  event: PluginHookPayload<"agent.turn.after">,
  context: PluginHookContext,
  options: ActionBriefOptions = {},
): Promise<number> {
  if (event.agent.background) return 0;
  const env = options.env ?? process.env;
  const now = options.now ?? (() => Date.now());
  const storeFile = options.file ?? resolveActionBriefStoreFile(env);
  const agentId = event.agent.id;

  let pending: PersistedBriefRecord[] = [];
  try {
    const store = await readStore(storeFile);
    pending = Object.values(store.records)
      .filter((rec) => rec.agentId === agentId && rec.pendingTimelineAppend)
      .sort((a, b) => a.brief.createdAtMs - b.brief.createdAtMs);
  } catch {
    return 0;
  }
  if (pending.length === 0) return 0;

  if (event.outcome.kind !== "completed") {
    // Discard un-flushed staged briefs from failed/canceled turns.
    const dropIds = new Set(pending.map((rec) => recordKey(rec.agentId, rec.brief.briefId)));
    await serializeWrite(storeFile, async () => {
      const current = await readStore(storeFile);
      const nextRecords = { ...current.records };
      for (const key of dropIds) {
        if (nextRecords[key]?.pendingTimelineAppend) delete nextRecords[key];
      }
      await writeStore(storeFile, pruneStore({ records: nextRecords, updatedAt: now() }, now()));
    }).catch(() => {});
    return 0;
  }

  let flushed = 0;
  const deliveredKeys: string[] = [];
  for (const rec of pending) {
    try {
      const ok = await appendBriefToTimeline(context.paseo, agentId, rec.brief);
      if (ok) {
        deliveredKeys.push(recordKey(rec.agentId, rec.brief.briefId));
        flushed += 1;
      }
    } catch {
      // Leave pending for retry on a future turn or inspect.
    }
  }

  if (deliveredKeys.length > 0) {
    const deliveredSet = new Set(deliveredKeys);
    await serializeWrite(storeFile, async () => {
      const current = await readStore(storeFile);
      const nextRecords = { ...current.records };
      for (const key of deliveredSet) {
        const rec = nextRecords[key];
        if (!rec) continue;
        nextRecords[key] = {
          ...rec,
          turnId: event.turnId ?? rec.turnId ?? null,
          pendingTimelineAppend: false,
        };
      }
      await writeStore(storeFile, pruneStore({ records: nextRecords, updatedAt: now() }, now()));
    }).catch(() => {});

    if (event.turnId) {
      const lastFlushed = pending[pending.length - 1];
      if (lastFlushed && deliveredSet.has(recordKey(lastFlushed.agentId, lastFlushed.brief.briefId))) {
        await stampCatchupBriefTurnId(
          `agent:${agentId}`,
          lastFlushed.brief.briefId,
          event.turnId,
          { file: options.catchupFile, nowMs: now() },
        ).catch(() => {});
      }
    }
  }

  return flushed;
}

async function sendBriefReply(
  paseo: PluginHandlerContext["paseo"],
  agentId: string,
  message: string,
  messageId: string,
): Promise<void> {
  const ref = paseo.agents.ref(agentId);
  try {
    await ref.send(message, { activeTurnBehavior: "queue", messageId } as Parameters<typeof ref.send>[1]);
  } catch (error) {
    const text = error instanceof Error ? error.message : String(error);
    if (!/activeTurnBehavior|unknown.*option|invalid.*param|unrecognized/i.test(text)) {
      throw error;
    }
    await ref.send(message, { messageId });
  }
}

export async function briefStateHandler(
  input: { agentId: string; briefId: string },
  _context: PluginHandlerContext,
  options: ActionBriefOptions = {},
): Promise<{
  actedSlot: "primary" | "secondary" | null;
  actedLabel: string | null;
  actedAtMs: number | null;
}> {
  const storeFile = options.file ?? resolveActionBriefStoreFile(options.env);
  try {
    const store = await readStore(storeFile);
    const rec = store.records[recordKey(input.agentId, input.briefId)];
    if (!rec) return { actedSlot: null, actedLabel: null, actedAtMs: null };
    return {
      actedSlot: rec.actedSlot ?? null,
      actedLabel: rec.actedLabel ?? null,
      actedAtMs: rec.actedAtMs ?? null,
    };
  } catch {
    return { actedSlot: null, actedLabel: null, actedAtMs: null };
  }
}

export async function briefActHandler(
  input: { agentId: string; briefId: string; slot: "primary" | "secondary" },
  context: PluginHandlerContext,
  options: ActionBriefOptions = {},
): Promise<{
  status: "sent" | "already_acted" | "not_found" | "unavailable";
  actedSlot?: "primary" | "secondary" | null;
  actedLabel?: string | null;
  actedAtMs?: number | null;
}> {
  const storeFile = options.file ?? resolveActionBriefStoreFile(options.env);
  const now = options.now ?? (() => Date.now());
  const key = recordKey(input.agentId, input.briefId);

  const claim = await serializeWrite(storeFile, async () => {
    const current = await readStore(storeFile);
    const rec = current.records[key];
    if (!rec) return { kind: "not_found" as const };
    if (rec.actedSlot) {
      return {
        kind: "already_acted" as const,
        actedSlot: rec.actedSlot,
        actedLabel: rec.actedLabel ?? null,
        actedAtMs: rec.actedAtMs ?? null,
      };
    }
    const action = input.slot === "primary" ? rec.brief.primaryAction : rec.brief.secondaryAction;
    if (!action || action.kind !== "reply") return { kind: "not_found" as const };
    if (isProtectedBriefReplyMessage(action.message)) {
      return { kind: "unavailable" as const };
    }
    const actedAtMs = Math.max(0, Math.floor(now()));
    const updated: PersistedBriefRecord = {
      ...rec,
      actedSlot: input.slot,
      actedLabel: action.label,
      actedAtMs,
    };
    const next = pruneStore(
      {
        records: { ...current.records, [key]: updated },
        updatedAt: actedAtMs,
      },
      actedAtMs,
    );
    await writeStore(storeFile, next);
    return {
      kind: "claimed" as const,
      action,
      actedAtMs,
    };
  });

  if (claim.kind === "not_found") return { status: "not_found" };
  if (claim.kind === "unavailable") return { status: "unavailable" };
  if (claim.kind === "already_acted") {
    return {
      status: "already_acted",
      actedSlot: claim.actedSlot,
      actedLabel: claim.actedLabel,
      actedAtMs: claim.actedAtMs,
    };
  }

  try {
    await sendBriefReply(
      context.paseo,
      input.agentId,
      claim.action.message,
      `order-up-brief-act:${input.briefId}:${input.slot}`,
    );
  } catch (error) {
    // Roll back claim if Paseo did not accept the message so the operator can retry.
    await serializeWrite(storeFile, async () => {
      const current = await readStore(storeFile);
      const rec = current.records[key];
      if (!rec || rec.actedAtMs !== claim.actedAtMs) return;
      const rolledBack: PersistedBriefRecord = {
        ...rec,
        actedSlot: null,
        actedLabel: null,
        actedAtMs: null,
      };
      await writeStore(
        storeFile,
        pruneStore({ records: { ...current.records, [key]: rolledBack }, updatedAt: now() }, now()),
      );
    }).catch(() => {});
    throw error;
  }

  // Mirror acted status into catch-up state so the Now board updates immediately.
  try {
    await markCatchupBriefActed(
      `agent:${input.agentId}`,
      input.briefId,
      { slot: input.slot, label: claim.action.label, atMs: claim.actedAtMs },
      { file: options.catchupFile, nowMs: claim.actedAtMs },
    );
  } catch {
    // Best-effort catch-up sync.
  }

  return {
    status: "sent",
    actedSlot: input.slot,
    actedLabel: claim.action.label,
    actedAtMs: claim.actedAtMs,
  };
}

export function registerActionBriefs(server: PluginServerContext, options: ActionBriefOptions = {}) {
  const env = options.env ?? process.env;
  const enableAgentTools = (env.ORDER_UP_PASEO_AGENT_TOOLS ?? "1").trim() !== "0";
  const postBriefTool = buildPostBriefTool(options);

  server.handle(orderUpBriefState, (input, context) => briefStateHandler(input, context, options));
  server.handle(orderUpBriefAct, (input, context) => briefActHandler(input, context, options));

  const stopOpenHook = server.addHook("agent.open.before", async ({ request }) => {
    if (request.purpose !== "interactive" || isOrderUpWorker(request)) return;
    const caps = (request as { capabilities?: { tools?: boolean; appendSystemPrompt?: boolean } }).capabilities;
    const canAttachTool = enableAgentTools && caps?.tools !== false;
    const canAppendPrompt = caps?.appendSystemPrompt !== false;
    if (!canAttachTool && !canAppendPrompt) return;
    return {
      ...request,
      ...(canAttachTool ? { tools: [...(request.tools ?? []), postBriefTool] } : {}),
      ...(canAppendPrompt
        ? { appendSystemPrompt: [...(request.appendSystemPrompt ?? []), ACTION_BRIEF_PROMPT_GUIDANCE] }
        : {}),
    };
  });

  const stopTurnHook = server.addHook("agent.turn.after", async (event, context) => {
    await flushPendingActionBriefs(event, context, options);
  });

  return () => {
    stopOpenHook();
    stopTurnHook();
  };
}
