import { randomUUID } from "node:crypto";
import { mkdir, readFile, rename, writeFile } from "node:fs/promises";
import { homedir } from "node:os";
import { dirname, join } from "node:path";
import type {
  PluginHandlerContext,
  PluginHookContext,
  PluginHookPayload,
} from "@getpaseo/plugin/server";
import {
  sanitizeActionBrief,
  stripInlineEmphasis,
  type ActionBriefSummary,
} from "../shared/action-brief";
import {
  MAX_KEY_LEN,
  MAX_WATERMARK_LEN,
  catchupStateSchema,
  cleanReceiptText,
  scrubCatchupText,
  type CatchupReceipt,
  type CatchupState,
} from "../shared/catchup";

export const MAX_STORE_ENTRIES = 500;
export const RETENTION_MS = 30 * 24 * 60 * 60 * 1000;
const MAX_BACKFILL_PER_CALL = 8;
const BACKFILL_TIMEOUT_MS = 2_000;
const MAX_ATTEMPTED_BACKFILL = 500;

export function resolveCatchupStateFile(env: NodeJS.ProcessEnv = process.env): string {
  const explicit = env.ORDER_UP_CATCHUP_STATE_FILE?.trim();
  if (explicit) return explicit;
  return join(env.HOME?.trim() || homedir(), ".local/state/order-up/catchup-state.json");
}

function emptyState(nowMs = Date.now()): CatchupState {
  return { checked: {}, receipts: {}, updatedAt: nowMs };
}

function pruneRecord<T>(
  record: Record<string, T>,
  timestampOf: (value: T) => number,
  nowMs: number,
): Record<string, T> {
  const cutoff = nowMs - RETENTION_MS;
  const entries = Object.entries(record)
    .filter(([key, value]) => key.length > 0 && key.length <= MAX_KEY_LEN && timestampOf(value) >= cutoff)
    .sort((a, b) => timestampOf(b[1]) - timestampOf(a[1]))
    .slice(0, MAX_STORE_ENTRIES);
  return Object.fromEntries(entries);
}

export function pruneCatchupState(state: CatchupState, nowMs = Date.now()): CatchupState {
  const cutoff = nowMs - RETENTION_MS;
  const ackMap = state.checkedAck ?? {};
  const wmMap = state.watermarks ?? {};
  const retainedCheckedEntries = Object.entries(state.checked)
    .filter(([key, ts]) => {
      if (key.length === 0 || key.length > MAX_KEY_LEN) return false;
      const retentionTs = Math.max(ts, ackMap[key] ?? 0);
      return retentionTs >= cutoff;
    })
    .sort(
      (a, b) =>
        Math.max(b[1], ackMap[b[0]] ?? 0) - Math.max(a[1], ackMap[a[0]] ?? 0),
    )
    .slice(0, MAX_STORE_ENTRIES);
  const checked = Object.fromEntries(retainedCheckedEntries);
  const checkedAckEntries: [string, number][] = [];
  const watermarkEntries: [string, string][] = [];
  for (const [key] of retainedCheckedEntries) {
    const ack = ackMap[key];
    if (typeof ack === "number" && Number.isFinite(ack) && ack >= 0) {
      checkedAckEntries.push([key, Math.floor(ack)]);
    }
    const wm = wmMap[key];
    if (typeof wm === "string" && wm.length > 0 && wm.length <= MAX_WATERMARK_LEN) {
      watermarkEntries.push([key, wm]);
    }
  }
  const prunedBriefs = state.briefs
    ? pruneRecord(state.briefs, (b) => b.createdAtMs, nowMs)
    : undefined;
  return {
    checked,
    ...(checkedAckEntries.length > 0 ? { checkedAck: Object.fromEntries(checkedAckEntries) } : {}),
    ...(watermarkEntries.length > 0 ? { watermarks: Object.fromEntries(watermarkEntries) } : {}),
    receipts: pruneRecord(state.receipts, (r) => r.at, nowMs),
    ...(prunedBriefs && Object.keys(prunedBriefs).length > 0 ? { briefs: prunedBriefs } : {}),
    updatedAt: state.updatedAt,
  };
}

/**
 * Reads persisted catch-up state from disk.
 * Returns an empty state ONLY when the file does not exist yet (`ENOENT`).
 * Throws on I/O errors or corrupt/invalid JSON so callers never silently wipe persisted state.
 */
export async function readCatchupStateFile(file: string): Promise<CatchupState> {
  let raw: string;
  try {
    raw = await readFile(file, "utf8");
  } catch (error) {
    if ((error as NodeJS.ErrnoException)?.code === "ENOENT") {
      return emptyState();
    }
    throw error;
  }
  try {
    return catchupStateSchema.parse(JSON.parse(raw));
  } catch {
    // Parser diagnostics can quote file contents or private record keys.
    throw new Error("Invalid catch-up state file.");
  }
}

async function writeCatchupStateFile(file: string, state: CatchupState): Promise<void> {
  await mkdir(dirname(file), { recursive: true, mode: 0o700 });
  const temp = `${file}.${randomUUID()}.tmp`;
  await writeFile(temp, `${JSON.stringify(state)}\n`, { mode: 0o600 });
  await rename(temp, file);
}

// Per-file serialized write queue so concurrent turn hooks and check RPCs never clobber updates.
const writeChains = new Map<string, Promise<void>>();

export function serializeWrite<T>(file: string, task: () => Promise<T>): Promise<T> {
  const previous = writeChains.get(file) ?? Promise.resolve();
  const next = previous.then(task);
  // Swallow rejection on the tracked chain so a failed write never triggers an unhandledRejection
  // in Node 22 while the caller still receives the original rejection via `next`.
  const tracked = next.then(
    () => undefined,
    () => undefined,
  ).finally(() => {
    if (writeChains.get(file) === tracked) {
      writeChains.delete(file);
    }
  });
  writeChains.set(file, tracked);
  return next;
}

export type TimelineEntryLike = {
  readonly turnId?: string | null;
  readonly item: {
    readonly type: string;
    readonly text?: string;
    readonly message?: string;
  };
};

/**
 * Extracts a concise plain-text receipt from a tail slice of Paseo timeline entries.
 * When `turnId` is provided, strictly scopes to entries matching that turn so a newer
 * turn's message is never misattributed to `turnId`. When `turnId` is omitted (lazy backfill),
 * scans the latest entries in the tail slice.
 */
export function extractTurnReceipt(
  entries: readonly TimelineEntryLike[],
  turnId?: string | null,
): { text: string; source: "excerpt" | "status" } | null {
  const candidates = turnId
    ? entries.filter((entry) => entry.turnId === turnId)
    : entries;

  if (candidates.length === 0) return null;

  for (let i = candidates.length - 1; i >= 0; i -= 1) {
    const item = candidates[i]?.item;
    if (!item) continue;
    if (item.type === "assistant_message" && typeof item.text === "string") {
      const cleaned = cleanReceiptText(item.text);
      if (cleaned) return { text: cleaned, source: "excerpt" };
    }
  }

  for (let i = candidates.length - 1; i >= 0; i -= 1) {
    const item = candidates[i]?.item;
    if (!item) continue;
    if ((item.type === "error" || item.type === "notification") && typeof item.message === "string") {
      const cleaned = cleanReceiptText(item.message);
      if (cleaned) return { text: cleaned, source: "status" };
    }
  }

  return null;
}

export async function recordCatchupReceipt(
  key: string,
  receipt: CatchupReceipt,
  options: { file?: string; nowMs?: number } = {},
): Promise<CatchupState> {
  const file = options.file ?? resolveCatchupStateFile();
  const nowMs = options.nowMs ?? Date.now();
  return serializeWrite(file, async () => {
    const current = await readCatchupStateFile(file);
    const existing = current.receipts[key];
    // Never overwrite a newer receipt with an older backfill read.
    if (existing && existing.at > receipt.at) {
      return current;
    }
    const next = pruneCatchupState(
      {
        checked: current.checked,
        checkedAck: current.checkedAck,
        watermarks: current.watermarks,
        receipts: { ...current.receipts, [key]: receipt },
        briefs: current.briefs,
        updatedAt: nowMs,
      },
      nowMs,
    );
    await writeCatchupStateFile(file, next);
    return next;
  });
}

export async function recordCatchupBrief(
  key: string,
  brief: ActionBriefSummary,
  options: { file?: string; nowMs?: number } = {},
): Promise<CatchupState> {
  const file = options.file ?? resolveCatchupStateFile();
  const nowMs = options.nowMs ?? Date.now();
  return serializeWrite(file, async () => {
    const current = await readCatchupStateFile(file);
    const existing = current.briefs?.[key];
    if (existing && existing.createdAtMs > brief.createdAtMs) {
      return current;
    }
    const leadPlain = cleanReceiptText(stripInlineEmphasis(brief.lead)) ?? "Action brief posted.";
    const existingReceipt = current.receipts[key];
    const nextReceipts =
      !existingReceipt || brief.createdAtMs >= existingReceipt.at
        ? {
            ...current.receipts,
            [key]: {
              text: leadPlain,
              at: brief.createdAtMs,
              source: "summary" as const,
              turnId: brief.turnId ?? null,
            },
          }
        : current.receipts;
    const next = pruneCatchupState(
      {
        checked: current.checked,
        checkedAck: current.checkedAck,
        watermarks: current.watermarks,
        receipts: nextReceipts,
        briefs: { ...(current.briefs ?? {}), [key]: brief },
        updatedAt: nowMs,
      },
      nowMs,
    );
    await writeCatchupStateFile(file, next);
    return next;
  });
}

export async function stampCatchupBriefTurnId(
  key: string,
  briefId: string,
  turnId: string | null,
  options: { file?: string; nowMs?: number } = {},
): Promise<void> {
  if (!turnId) return;
  const file = options.file ?? resolveCatchupStateFile();
  const nowMs = options.nowMs ?? Date.now();
  await serializeWrite(file, async () => {
    const current = await readCatchupStateFile(file);
    const existing = current.briefs?.[key];
    if (!existing || existing.briefId !== briefId) return;
    const updated: ActionBriefSummary = { ...existing, turnId };
    const next = pruneCatchupState(
      {
        checked: current.checked,
        checkedAck: current.checkedAck,
        watermarks: current.watermarks,
        receipts: current.receipts,
        briefs: { ...(current.briefs ?? {}), [key]: updated },
        updatedAt: nowMs,
      },
      nowMs,
    );
    await writeCatchupStateFile(file, next);
  });
}

export async function markCatchupBriefActed(
  key: string,
  briefId: string,
  acted: { slot: "primary" | "secondary"; label: string; atMs: number },
  options: { file?: string; nowMs?: number } = {},
): Promise<void> {
  const file = options.file ?? resolveCatchupStateFile();
  const nowMs = options.nowMs ?? Date.now();
  await serializeWrite(file, async () => {
    const current = await readCatchupStateFile(file);
    const existing = current.briefs?.[key];
    if (!existing || existing.briefId !== briefId) return;
    const updated: ActionBriefSummary = {
      ...existing,
      actedSlot: acted.slot,
      actedLabel: acted.label,
      actedAtMs: acted.atMs,
    };
    const next = pruneCatchupState(
      {
        checked: current.checked,
        checkedAck: current.checkedAck,
        watermarks: current.watermarks,
        receipts: current.receipts,
        briefs: { ...(current.briefs ?? {}), [key]: updated },
        updatedAt: nowMs,
      },
      nowMs,
    );
    await writeCatchupStateFile(file, next);
  });
}

function normalizeWatermarkId(raw: string | null | undefined): string | null {
  if (typeof raw !== "string") return null;
  const trimmed = raw.trim();
  if (!trimmed) return null;
  return trimmed.slice(0, MAX_WATERMARK_LEN);
}

export async function markCatchupChecked(
  key: string,
  checkedAtMs?: number,
  options: { file?: string; nowMs?: number; watermarkId?: string | null } = {},
): Promise<{
  key: string;
  checkedAtMs: number;
  acknowledgedAtMs: number;
  watermarkId: string | null;
}> {
  const file = options.file ?? resolveCatchupStateFile();
  const nowMs = options.nowMs ?? Date.now();
  const safeNow = Math.max(0, Math.floor(nowMs));
  const targetTs =
    typeof checkedAtMs === "number" && Number.isFinite(checkedAtMs) && checkedAtMs > 0
      ? Math.min(Math.floor(checkedAtMs), safeNow)
      : safeNow;
  const incomingWm = normalizeWatermarkId(options.watermarkId);
  const effective = await serializeWrite(file, async () => {
    const current = await readCatchupStateFile(file);
    // Preserve already-persisted monotonic timestamps without clamping them backward on clock rollback.
    const prev = current.checked[key] ?? 0;
    const nextTs = Math.max(prev, targetTs);
    const prevAck = current.checkedAck?.[key] ?? 0;
    const nextAck = Math.max(prevAck, safeNow);
    const nextWatermarks: Record<string, string> = { ...(current.watermarks ?? {}) };
    if (targetTs > prev) {
      if (incomingWm) nextWatermarks[key] = incomingWm;
      else delete nextWatermarks[key];
    } else if (targetTs === prev && incomingWm) {
      nextWatermarks[key] = incomingWm;
    }
    const effectiveWm = nextWatermarks[key] ?? null;
    const next = pruneCatchupState(
      {
        checked: { ...current.checked, [key]: nextTs },
        checkedAck: { ...(current.checkedAck ?? {}), [key]: nextAck },
        ...(Object.keys(nextWatermarks).length > 0 ? { watermarks: nextWatermarks } : {}),
        receipts: current.receipts,
        briefs: current.briefs,
        updatedAt: safeNow,
      },
      safeNow,
    );
    await writeCatchupStateFile(file, next);
    return { checkedAtMs: nextTs, acknowledgedAtMs: nextAck, watermarkId: effectiveWm };
  });
  return {
    key,
    checkedAtMs: effective.checkedAtMs,
    acknowledgedAtMs: effective.acknowledgedAtMs,
    watermarkId: effective.watermarkId,
  };
}

export async function unmarkCatchupChecked(
  key: string,
  options: { file?: string; nowMs?: number } = {},
): Promise<{ key: string }> {
  const file = options.file ?? resolveCatchupStateFile();
  const nowMs = options.nowMs ?? Date.now();
  await serializeWrite(file, async () => {
    const current = await readCatchupStateFile(file);
    const hasChecked = key in current.checked;
    const hasAck = Boolean(current.checkedAck && key in current.checkedAck);
    const hasWm = Boolean(current.watermarks && key in current.watermarks);
    if (!hasChecked && !hasAck && !hasWm) return;
    const checked = { ...current.checked };
    delete checked[key];
    const checkedAck = current.checkedAck ? { ...current.checkedAck } : undefined;
    if (checkedAck) delete checkedAck[key];
    const watermarks = current.watermarks ? { ...current.watermarks } : undefined;
    if (watermarks) delete watermarks[key];
    const next = pruneCatchupState(
      {
        checked,
        checkedAck,
        watermarks,
        receipts: current.receipts,
        briefs: current.briefs,
        updatedAt: nowMs,
      },
      nowMs,
    );
    await writeCatchupStateFile(file, next);
  });
  return { key };
}

async function fetchAgentTailReceipt(
  paseo: PluginHookContext["paseo"],
  agentId: string,
  turnId?: string | null,
): Promise<{ text: string; source: "excerpt" | "status" } | null> {
  let timer: ReturnType<typeof setTimeout> | undefined;
  try {
    const page = await Promise.race([
      paseo.agents.ref(agentId).timeline.refetch({
        direction: "tail",
        limit: 1,
        wholeTurns: true,
      }),
      new Promise<never>((_, reject) => {
        timer = setTimeout(() => reject(new Error("timeout")), BACKFILL_TIMEOUT_MS);
      }),
    ]);
    return extractTurnReceipt(page.entries as readonly TimelineEntryLike[], turnId);
  } catch {
    return null;
  } finally {
    if (timer !== undefined) clearTimeout(timer);
  }
}

/**
 * Paseo `agent.turn.after` hook: best-effort capture of a clean 1-2 line receipt for every
 * completed, failed, or canceled non-background turn so mobile cards show what changed without
 * opening chats. Errors are swallowed so transient store issues never fail the daemon hook.
 */
export async function catchupTurnEnded(
  event: PluginHookPayload<"agent.turn.after">,
  context: PluginHookContext,
  options: { file?: string; nowMs?: number } = {},
): Promise<void> {
  if (event.agent.background) return;
  const key = `agent:${event.agent.id}`;
  const nowMs = options.nowMs ?? Date.now();

  try {
    if (event.outcome.kind === "failed") {
      const text = cleanReceiptText(event.outcome.error.message) ?? "Turn failed";
      await recordCatchupReceipt(
        key,
        { text, at: nowMs, source: "status", turnId: event.turnId },
        { file: options.file, nowMs },
      );
      return;
    }

    if (event.outcome.kind === "canceled") {
      const text = cleanReceiptText(event.outcome.reason) ?? "Turn canceled";
      await recordCatchupReceipt(
        key,
        { text, at: nowMs, source: "status", turnId: event.turnId },
        { file: options.file, nowMs },
      );
      return;
    }

    const extracted = await fetchAgentTailReceipt(context.paseo, event.agent.id, event.turnId);
    if (!extracted) return;
    await recordCatchupReceipt(
      key,
      { text: extracted.text, at: nowMs, source: extracted.source, turnId: event.turnId },
      { file: options.file, nowMs },
    );
  } catch {
    // Best-effort hook: preserve unreadable/corrupt store on disk without crashing daemon hook.
  }
}

// Track recent backfill attempts with bounded size and expiry so missing/empty agents
// aren't re-fetched on every poll and memory stays bounded over the daemon's lifetime.
const attemptedBackfill = new Map<string, number>();
export const BACKFILL_RETRY_COOLDOWN_MS = 60_000;

function pruneAttemptedBackfill(nowMs: number): void {
  for (const [id, ts] of attemptedBackfill.entries()) {
    if (nowMs - ts >= BACKFILL_RETRY_COOLDOWN_MS) {
      attemptedBackfill.delete(id);
    }
  }
  while (attemptedBackfill.size > MAX_ATTEMPTED_BACKFILL) {
    const oldest = attemptedBackfill.keys().next().value;
    if (oldest === undefined) break;
    attemptedBackfill.delete(oldest);
  }
}

export function clearAttemptedBackfillForTest(): void {
  attemptedBackfill.clear();
}

export async function catchupStateHandler(
  input: { agentIds?: string[] },
  { paseo }: PluginHandlerContext,
  options: { file?: string; nowMs?: number } = {},
): Promise<CatchupState> {
  const file = options.file ?? resolveCatchupStateFile();
  const nowMs = options.nowMs ?? Date.now();
  let state = await readCatchupStateFile(file);

  const requested = input.agentIds ?? [];
  if (requested.length > 0 && paseo) {
    pruneAttemptedBackfill(nowMs);
    const missing: string[] = [];
    for (const agentId of requested) {
      if (missing.length >= MAX_BACKFILL_PER_CALL) break;
      const key = `agent:${agentId}`;
      if (state.receipts[key]) continue;
      const lastAttempt = attemptedBackfill.get(agentId) ?? 0;
      if (nowMs - lastAttempt < BACKFILL_RETRY_COOLDOWN_MS) continue;
      attemptedBackfill.set(agentId, nowMs);
      missing.push(agentId);
    }
    pruneAttemptedBackfill(nowMs);

    if (missing.length > 0) {
      const results = await Promise.all(
        missing.map(async (agentId) => ({
          agentId,
          extracted: await fetchAgentTailReceipt(paseo, agentId, null),
        })),
      );
      const found = results.filter(
        (row): row is { agentId: string; extracted: { text: string; source: "excerpt" | "status" } } =>
          row.extracted !== null,
      );
      if (found.length > 0) {
        state = await serializeWrite(file, async () => {
          const current = await readCatchupStateFile(file);
          const nextReceipts = { ...current.receipts };
          for (const { agentId, extracted } of found) {
            const key = `agent:${agentId}`;
            if (!nextReceipts[key]) {
              nextReceipts[key] = {
                text: extracted.text,
                at: nowMs,
                source: extracted.source,
                turnId: null,
              };
            }
          }
          const next = pruneCatchupState(
            {
              checked: current.checked,
              checkedAck: current.checkedAck,
              watermarks: current.watermarks,
              receipts: nextReceipts,
              briefs: current.briefs,
              updatedAt: nowMs,
            },
            nowMs,
          );
          await writeCatchupStateFile(file, next);
          return next;
        });
      }
    }
  }

  // Project only the RPC response, after any backfill has reloaded the file.
  // Schema-valid receipts and briefs may predate the current redaction rules.
  const receipts = { ...state.receipts };
  for (const [key, receipt] of Object.entries(state.receipts)) {
    // The board needs at and turnId for checked-state comparisons even when
    // no displayable text survives.
    const text = cleanReceiptText(receipt.text) ?? "Receipt unavailable.";
    receipts[key] = { ...receipt, text };
  }
  let briefs: Record<string, ActionBriefSummary> | undefined;
  if (state.briefs) {
    const sanitizedBriefs: Record<string, ActionBriefSummary> = {};
    for (const [key, brief] of Object.entries(state.briefs)) {
      const cleaned = sanitizeActionBrief(brief, scrubCatchupText, {
        fallbackBriefId: brief.briefId,
        nowMs: brief.createdAtMs,
      });
      if (!cleaned.ok) continue;
      sanitizedBriefs[key] = {
        ...cleaned.brief,
        ...(brief.turnId !== undefined ? { turnId: brief.turnId } : {}),
        ...(brief.actedSlot ? { actedSlot: brief.actedSlot } : {}),
        ...(brief.actedLabel ? { actedLabel: scrubCatchupText(brief.actedLabel).slice(0, 36) } : {}),
        ...(brief.actedAtMs !== undefined ? { actedAtMs: brief.actedAtMs } : {}),
      };
    }
    if (Object.keys(sanitizedBriefs).length > 0) briefs = sanitizedBriefs;
  }
  return { ...state, receipts, ...(briefs ? { briefs } : {}) };
}

export async function catchupCheckHandler(
  input: { key: string; checkedAtMs?: number; watermarkId?: string | null },
): Promise<{
  key: string;
  checkedAtMs: number;
  acknowledgedAtMs: number;
  watermarkId: string | null;
}> {
  return markCatchupChecked(input.key, input.checkedAtMs, { watermarkId: input.watermarkId });
}

export async function catchupUncheckHandler(
  input: { key: string },
): Promise<{ key: string }> {
  return unmarkCatchupChecked(input.key);
}
