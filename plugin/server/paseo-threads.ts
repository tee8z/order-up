import { createHmac, randomUUID } from "node:crypto";
import { readFile } from "node:fs/promises";
import { homedir } from "node:os";
import { join } from "node:path";
import {
  defineAgentTool,
  type PluginHookContext,
  type PluginHookPayload,
  type PluginServerContext,
  type PluginSubscriptionContext,
} from "@getpaseo/plugin/server";
import { z } from "zod";

type PaseoApi = PluginHookContext["paseo"];
import {
  RUN_CARD_KIND,
  RUN_CARD_VERSION,
  RUN_NOTICE_KIND,
  RUN_NOTICE_VERSION,
  attemptTranscriptSchema,
  orderUpThreadAttemptTranscript,
  orderUpThreadRunCancel,
  orderUpThreadRunReply,
  orderUpThreadRunRetry,
  orderUpThreadRunRuntimeTrace,
  orderUpThreadRunSnapshot,
  orderUpThreadRunSubscribe,
  orderUpThreadRunVisualArtifacts,
  runRuntimeTraceSchema,
  runThreadSnapshotSchema,
  runVisualArtifactsSchema,
  currentFeedback,
  matchesShare,
  protectedQuestion,
  runShareSchema,
  presentResumedPr,
  type RunThreadEvent,
  type RunThreadSnapshot,
} from "../shared/paseo-threads";
import {
  LOCAL_API_HEADER,
  LOCAL_API_TOKEN_HEADER,
  extractErrorMessage,
  orderUpGet,
  orderUpPost,
  resolveServerApi,
} from "./order-up-http";

export const ORIGIN_CONTEXT_HEADER = "x-order-up-origin-context";
export const ORIGIN_PROOF_HEADER = "x-order-up-origin-proof";
export const SUBMISSION_ID_HEADER = "x-order-up-submission-id";
export const ORIGIN_SECRET_FILE_ENV = "ORDER_UP_ORIGIN_SECRET_FILE";
const ORIGIN_KEY_FILENAME = ".order-up-origin.key";

const FORBIDDEN_INPUT_KEYS = new Set([
  "origin",
  "paseo_origin",
  "paseo_agent_id",
  "conversation_agent_id",
  "paseo_server_id",
  "paseo_workspace_id",
  "destination",
  "chat_id",
  "parent_agent_id",
  "owner",
  "_verified_paseo_origin",
]);

function paseoHomeDir(env: NodeJS.ProcessEnv = process.env): string {
  const explicit = env.PASEO_HOME?.trim();
  if (explicit) return explicit;
  return join(env.HOME?.trim() || homedir(), ".paseo");
}

export async function readOriginSecret(env: NodeJS.ProcessEnv = process.env): Promise<string | null> {
  const fromFile = env.ORDER_UP_ORIGIN_SECRET_FILE?.trim();
  if (fromFile) {
    try {
      const raw = (await readFile(fromFile, "utf8")).trim();
      return raw.length >= 32 && raw.length <= 4096 && !/[\x00-\x1f\x7f]/.test(raw) ? raw : null;
    } catch {
      return null;
    }
  }
  const fromEnv = env.ORDER_UP_ORIGIN_SECRET?.trim();
  if (fromEnv && fromEnv.length >= 32) return fromEnv;
  try {
    const raw = (await readFile(join(paseoHomeDir(env), ORIGIN_KEY_FILENAME), "utf8")).trim();
    return raw.length >= 32 ? raw : null;
  } catch {
    return null;
  }
}

export async function readLocalServerId(
  paseo?: PaseoApi,
  env: NodeJS.ProcessEnv = process.env,
): Promise<string | null> {
  const fromEnv = env.PASEO_SERVER_ID?.trim();
  if (fromEnv) return fromEnv;
  if (paseo) {
    try {
      const listing = await paseo.hosts.list();
      const id = listing?.self?.serverId?.trim();
      if (id) return id;
    } catch {
      // fall through to file
    }
  }
  try {
    const raw = (await readFile(join(paseoHomeDir(env), "server-id"), "utf8")).trim();
    return raw || null;
  } catch {
    return null;
  }
}

export function signOriginPayload(
  payload: {
    owner: string;
    server_id: string;
    agent_id: string;
    workspace_id?: string | null;
    issued_at?: number;
  },
  secret: string,
): { context: string; proof: string } {
  const canonical = {
    v: 1,
    owner: payload.owner,
    server_id: payload.server_id,
    agent_id: payload.agent_id,
    workspace_id: payload.workspace_id ?? null,
    issued_at: payload.issued_at ?? Math.floor(Date.now() / 1000),
  };
  const context = Buffer.from(JSON.stringify(canonical), "utf8").toString("base64url");
  const proof = createHmac("sha256", secret).update(context, "utf8").digest("hex");
  return { context, proof };
}

let cachedKitchenIdentity: { owner: string | null; serverId: string | null; fetchedAt: number } | null = null;

async function readKitchenIdentity(env: NodeJS.ProcessEnv = process.env): Promise<{
  owner: string | null;
  serverId: string | null;
}> {
  const now = Date.now();
  if (cachedKitchenIdentity && now - cachedKitchenIdentity.fetchedAt < 30_000) {
    return { owner: cachedKitchenIdentity.owner, serverId: cachedKitchenIdentity.serverId };
  }
  try {
    const reply = await orderUpGet("/api/v1/kitchen", { timeoutMs: 3_000, maxBytes: 16_384, env });
    if (reply.status === 200) {
      const parsed = JSON.parse(reply.body) as { owner?: unknown; paseo_server_id?: unknown };
      const owner = typeof parsed.owner === "string" && parsed.owner.trim() ? parsed.owner.trim() : null;
      const serverId =
        typeof parsed.paseo_server_id === "string" && parsed.paseo_server_id.trim()
          ? parsed.paseo_server_id.trim()
          : null;
      cachedKitchenIdentity = { owner, serverId, fetchedAt: now };
      return { owner, serverId };
    }
  } catch {
    // controller may still be starting
  }
  const fallbackOwner = env.ORDER_UP_OWNER?.trim() || null;
  return { owner: fallbackOwner, serverId: null };
}

async function orderUpPostWithHeaders(
  path: string,
  payload: unknown,
  extraHeaders: Record<string, string>,
  env: NodeJS.ProcessEnv = process.env,
): Promise<{ status: number; body: string }> {
  const base = resolveServerApi(env);
  const headers: Record<string, string> = {
    accept: "application/json",
    "content-type": "application/json",
    [LOCAL_API_HEADER]: "1",
    ...extraHeaders,
  };
  const token = env.ORDER_UP_API_TOKEN?.trim() || env.ORDERUP_API_TOKEN?.trim();
  if (token) headers[LOCAL_API_TOKEN_HEADER] = token;
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), 30_000);
  try {
    const response = await fetch(`${base}${path}`, {
      method: "POST",
      headers,
      body: JSON.stringify(payload),
      redirect: "error",
      signal: controller.signal,
    });
    const text = await response.text();
    if (Buffer.byteLength(text) > 512 * 1024) {
      throw new Error("order up server response exceeded size limit.");
    }
    return { status: response.status, body: text };
  } finally {
    clearTimeout(timer);
  }
}

function isOrderUpWorkerRequest(request: PluginHookPayload<"agent.open.before">["request"]): boolean {
  if (request.background) return true;
  const labels = request.labels ?? {};
  return Boolean(labels["order-up.run"] || labels["kitchen.run"] || labels["order-up.watcher-run"]);
}

function stripAndRejectForbiddenKeys(obj: Record<string, unknown>): void {
  for (const key of Object.keys(obj)) {
    if (FORBIDDEN_INPUT_KEYS.has(key)) {
      throw new Error(`Origin or destination field "${key}" cannot be supplied by the model.`);
    }
  }
}

export type ParentInspectResult =
  | {
      status: "ok";
      exists: true;
      archived: boolean;
      turnActive?: boolean;
      agentId?: string;
    }
  | {
      status: "not_found";
      exists: false;
      archived: false;
    }
  | {
      status: "transient_error";
      exists?: false;
      archived?: false;
      error?: string;
    }
  | {
      status: "id_mismatch";
      exists?: false;
      archived?: false;
      returnedAgentId?: string | null;
    }
  | {
      status?: undefined;
      exists: boolean;
      archived: boolean;
      turnActive?: boolean;
      agentId?: string;
    };

export type QuestionPendingCheckResult = boolean | "pending" | "resolved" | "transient_error";

export type AckResult = void | { ok?: boolean; status?: number };

export type TimelineConfirmResult = "confirmed" | "absent" | "unknown";

export interface ReconcileAdapter {
  inspectParent(agentId: string): Promise<ParentInspectResult>;
  appendTimeline(
    agentId: string,
    item: { type: "plugin"; id: string; kind: string; version: number; data: Record<string, unknown> },
  ): Promise<void>;
  /**
   * Optional active wakeup prompt delivered into the originating Paseo
   * assistant conversation on actionable or terminal run events (ready,
   * review_complete, question, failed, sandbox_failed, needs_input, etc.).
   * Deduplicated via `messageId`.
   */
  wakeParent?(
    agentId: string,
    prompt: string,
    options: { messageId: string },
  ): Promise<void>;
  /**
   * Optional canonical timeline scan for a deterministic plugin timeline item
   * after an uncertain append outcome:
   * - `"confirmed"`: exact deterministic item was positively observed.
   * - `"absent"`: complete paginated scan proved the item was never written.
   * - `"unknown"`: scan failed or was incomplete; cannot prove absence.
   */
  confirmTimelineItem?(agentId: string, itemId: string, kind: string): Promise<TimelineConfirmResult>;
  /**
   * Optional canonical timeline scan for an accepted deterministic wake message
   * after an uncertain send outcome.
   */
  confirmWakeMessage?(agentId: string, messageId: string, prompt: string): Promise<TimelineConfirmResult>;
  /**
   * Optional live verification called before delayed delivery of a `question`
   * notice to confirm the question is still pending on the server.
   */
  verifyQuestionPending?(
    runId: string,
    attempt: number,
    questionId: string,
  ): Promise<QuestionPendingCheckResult>;
  ack(
    runId: string,
    body: {
      card_message_id?: string;
      delivered_event_ids?: string[];
      parent_unavailable?: boolean;
      reason?: string;
    },
  ): Promise<AckResult>;
}

export const PARENT_DEFER_BASE_MS = 1_000;
export const PARENT_DEFER_MAX_MS = 60_000;
export const CONFIRMED_MISS_THRESHOLD = 2;
export const MAX_ACK_EVENT_IDS = 100;
export const TIMELINE_SCAN_PAGE_LIMIT = 60;
export const TIMELINE_SCAN_MAX_PAGES = 20;

export function computeDeferBackoffMs(
  attempt: number,
  baseMs: number = PARENT_DEFER_BASE_MS,
  maxMs: number = PARENT_DEFER_MAX_MS,
): number {
  const safeAttempt = Math.max(1, Math.floor(attempt));
  const exp = Math.min(safeAttempt - 1, 20);
  return Math.min(maxMs, baseMs * Math.pow(2, exp));
}

export interface EventDeliveryState {
  seq?: number;
  timelineStatus: "pending" | "sent" | "uncertain" | "conflict";
  timelineOutcomeUnknown?: boolean;
  wakeStatus: "not_needed" | "pending" | "sent" | "uncertain" | "conflict";
  acked: boolean;
}

export interface RunReconcileState {
  maxSeq: number;
  ids: Set<string>;
  cardPlaced: boolean;
  bindingKey?: string;
  consecutiveParentMisses?: number;
  deferAttempts?: number;
  nextAttemptAt?: number;
  cardAckPending?: boolean;
  cardUncertain?: boolean;
  cardOutcomeUnknown?: boolean;
  cardConflict?: boolean;
  deferredEvents?: Set<string>;
  eventDelivery?: Map<string, EventDeliveryState>;
  resumedDelivery?: Map<string, "sent" | "uncertain" | "outcome_unknown" | "conflict">;
  resumedAcked?: Set<string>;
}

export interface ReconcileOptions {
  hostedChatReplies?: boolean;
  localOwner?: string | null;
  now?: () => number;
  backoffBaseMs?: number;
  backoffMaxMs?: number;
}

type NormalizedParentInspect =
  | { status: "ok"; archived: boolean; turnActive: boolean; agentId: string }
  | { status: "not_found" }
  | { status: "transient_error" }
  | { status: "id_mismatch" };

function normalizeParentInspection(expectedAgentId: string, raw: ParentInspectResult): NormalizedParentInspect {
  if (!raw || typeof raw !== "object") return { status: "transient_error" };
  if (raw.status === "transient_error") return { status: "transient_error" };
  if (raw.status === "id_mismatch") return { status: "id_mismatch" };
  if (raw.status === "not_found") return { status: "not_found" };
  if (raw.status === "ok" || raw.exists) {
    if (raw.agentId !== undefined && raw.agentId !== expectedAgentId) {
      return { status: "id_mismatch" };
    }
    return {
      status: "ok",
      archived: Boolean(raw.archived),
      turnActive: Boolean(raw.turnActive),
      agentId: raw.agentId ?? expectedAgentId,
    };
  }
  return { status: "not_found" };
}

function isKeyConflictError(err: unknown): boolean {
  return err instanceof Error && err.message.includes("agent_request_key_conflict");
}

function isOutcomeUnknownError(err: unknown): boolean {
  return err instanceof Error && err.message.includes("agent_request_outcome_unknown");
}

function retireDeferral(state: RunReconcileState): void {
  state.nextAttemptAt = undefined;
  state.deferAttempts = 0;
}

function minUnresolvedSeq(
  state: RunReconcileState,
  pendingNotices: ReadonlyArray<{ ev: RunThreadEvent }>,
): number | undefined {
  let minSeq: number | undefined;
  for (const item of pendingNotices) {
    if (minSeq === undefined || item.ev.seq < minSeq) minSeq = item.ev.seq;
  }
  if (state.eventDelivery) {
    for (const entry of state.eventDelivery.values()) {
      const resolved =
        entry.timelineStatus === "sent" &&
        (entry.wakeStatus === "sent" || entry.wakeStatus === "not_needed") &&
        entry.acked;
      if (!resolved && entry.seq !== undefined) {
        if (minSeq === undefined || entry.seq < minSeq) minSeq = entry.seq;
      }
    }
  }
  return minSeq;
}

async function invokeAck(
  adapter: ReconcileAdapter,
  runId: string,
  body: Parameters<ReconcileAdapter["ack"]>[1],
): Promise<void> {
  const result = await adapter.ack(runId, body);
  if (result && typeof result === "object") {
    if ("ok" in result && result.ok === false) {
      throw new Error("Order Up ack was not accepted.");
    }
    if (
      "status" in result &&
      typeof result.status === "number" &&
      (result.status < 200 || result.status >= 300)
    ) {
      throw new Error(`Order Up ack failed (HTTP ${result.status}).`);
    }
  }
}

async function ackInBatches(
  adapter: ReconcileAdapter,
  runId: string,
  cardMessageId: string | undefined,
  eventIds: string[],
  onBatchAcked: (ackedCard: boolean, ackedIds: string[]) => void,
): Promise<void> {
  if (!cardMessageId && eventIds.length === 0) return;
  if (eventIds.length === 0) {
    await invokeAck(adapter, runId, { card_message_id: cardMessageId });
    onBatchAcked(true, []);
    return;
  }
  for (let i = 0; i < eventIds.length; i += MAX_ACK_EVENT_IDS) {
    const chunk = eventIds.slice(i, i + MAX_ACK_EVENT_IDS);
    const includeCard = i === 0 && Boolean(cardMessageId);
    await invokeAck(adapter, runId, {
      ...(includeCard ? { card_message_id: cardMessageId } : {}),
      delivered_event_ids: chunk,
    });
    onBatchAcked(includeCard, chunk);
  }
}

function validateBindingKey(
  snapshot: RunThreadSnapshot,
  localServerId: string | null,
  options?: { localOwner?: string | null },
): string | null {
  const { binding } = snapshot;
  const server = localServerId?.trim() ?? "";
  if (!server) return null;
  if (binding.run_id !== snapshot.run_id || !binding.run_id.trim()) return null;
  if (!binding.owner.trim() || !binding.paseo_server_id.trim()) return null;
  if (!binding.conversation_agent_id.trim() || !binding.submission_id.trim()) return null;
  if (binding.paseo_server_id !== server) return null;
  if (options && "localOwner" in options) {
    const expectedOwner = options.localOwner?.trim() ?? "";
    if (!expectedOwner || binding.owner !== expectedOwner) return null;
  }
  return JSON.stringify([
    binding.run_id,
    binding.owner,
    binding.paseo_server_id,
    binding.conversation_agent_id,
    binding.submission_id,
  ]);
}

export function isQuestionStillPending(
  snapshot: RunThreadSnapshot,
  attempt: number,
  questionId: string | null,
  eventRunId: string,
): boolean {
  if (typeof eventRunId !== "string" || !eventRunId.trim() || eventRunId !== snapshot.run_id) {
    return false;
  }
  if (attempt !== snapshot.attempt) return false;
  const normalizedId = typeof questionId === "string" ? questionId.trim() : "";
  if (!normalizedId) return false;
  const pq = snapshot.pending_question;
  if (!pq) return false;
  if (pq.status !== "pending") return false;
  if (pq.run_id !== snapshot.run_id) return false;
  if (pq.attempt !== attempt) return false;
  if (!pq.question_id.trim() || pq.question_id !== normalizedId) return false;
  return true;
}

function recordDeferral(
  state: RunReconcileState,
  now: () => number,
  backoffBaseMs: number,
  backoffMaxMs: number,
): void {
  state.deferAttempts = (state.deferAttempts ?? 0) + 1;
  state.nextAttemptAt = now() + computeDeferBackoffMs(state.deferAttempts, backoffBaseMs, backoffMaxMs);
}

const WAKE_EVENT_KINDS = new Set([
  "ready",
  "merged",
  "failed",
  "cancelled",
  "needs_input",
  "question",
  "worker_missing_result",
  "background_workspace_error",
  "sandbox_failed",
  "review_complete",
  "landing_attention",
]);

/**
 * True when hosted deployments route worker question answers through the main
 * chat composer + hosted MCP tools (`order_up_read` / `order_up_write`) instead
 * of the card's inline reply form and plugin-registered agent tools.
 */
export function isHostedChatRepliesEnabled(env: NodeJS.ProcessEnv = process.env): boolean {
  const raw = env.ORDER_UP_HOSTED_CHAT_REPLIES?.trim().toLowerCase();
  return raw === "1" || raw === "true";
}

/**
 * Format a structured wake prompt for the originating Paseo Personal Assistant
 * thread when a bound Order Up run hits an actionable or terminal event.
 */
export function formatAssistantWakePrompt(
  snapshot: RunThreadSnapshot,
  ev: RunThreadEvent,
  payload: Record<string, unknown>,
  options?: { hostedChatReplies?: boolean },
): string | null {
  if (!WAKE_EVENT_KINDS.has(ev.kind)) return null;
  const hosted = options?.hostedChatReplies ?? isHostedChatRepliesEnabled();
  const lines = [
    `[Order Up] Run ${snapshot.identifier} (${snapshot.title}) — ${ev.kind} (stage: ${ev.stage}, attempt ${ev.attempt})`,
    ev.summary,
  ];
  if (snapshot.pr_url) {
    lines.push(`PR: ${snapshot.pr_url}${snapshot.pr_is_draft ? " (draft)" : ""}`);
  }
  if (ev.kind === "question" && typeof payload.question_id === "string" && payload.question_id) {
    const guidance = hosted
      ? "Wait for a clear owner answer in chat. Check order_up_read pending_questions, then use order_up_write reply_question once for this exact question."
      : "Ask the developer or call order_up_reply_question when answered.";
    lines.push(
      `Question ID: ${payload.question_id} (run_id=${snapshot.run_id}, attempt=${ev.attempt}). ${guidance}`,
    );
  }
  return lines.join("\n");
}

// A resume receipt is written by the controller after verifying the signed
// interactive chat. It never transfers the original card or wakes a second agent.
async function reconcileResumedPr(
  snapshot: RunThreadSnapshot,
  adapter: ReconcileAdapter,
  state: RunReconcileState,
): Promise<boolean> {
  const { run_id: runId, attempt, events, binding } = snapshot;
  const base = `run:${runId}:att:${attempt}:pr_resume`;
  // Multiple read-only retries can share an attempt. Only the latest marker
  // owns the current snapshot, even when its caller is the original chat.
  const marker = events
    .filter((ev) => ev.run_id === runId && ev.attempt === attempt && ev.kind === "pr_resume")
    .sort((a, b) => b.seq - a.seq)[0];
  if (!marker) return false;
  const markerId = marker.event_id;
  if (markerId !== base && !(markerId.startsWith(base) && /^:review-[1-9]\d*$/.test(markerId.slice(base.length)))) return false;
  const pending = events.filter((ev) =>
    ev.run_id === runId && ev.attempt === attempt && !ev.delivered_to_chat &&
    (ev === marker || (ev.kind === "pr_resume_notice" && ev.event_id.startsWith(markerId + ":notice:") &&
      ev.seq > marker.seq && ev.stage === snapshot.stage)),
  );
  if (!pending.length) return false;
  const observer = z.object({ observer_agent_id: z.string().uuid() }).safeParse(JSON.parse(marker.payload_json));
  if (!observer.success) return false;
  const agentId = observer.data.observer_agent_id;
  if (agentId === binding.conversation_agent_id) return false;
  let rawChat: ParentInspectResult;
  try {
    rawChat = await adapter.inspectParent(agentId);
  } catch {
    return true;
  }
  const chat = normalizeParentInspection(agentId, rawChat);
  if (chat.status === "transient_error" || chat.status === "id_mismatch") return true;
  if (chat.status !== "ok" || chat.archived || chat.turnActive) return false;

  state.resumedDelivery ??= new Map();
  state.resumedAcked ??= new Set();
  const pr = snapshot.pr_url?.match(/\/pull\/(\d+)$/)?.[1];
  const title = pr ? `PR #${pr} · ${snapshot.identifier}` : snapshot.identifier;
  const common = { runId, title, targetId: snapshot.target_id };
  const confirmedIds: string[] = [];
  let needsRetry = false;
  for (const ev of pending) {
    const id = `order-up-follow:${ev.event_id}`;
    const card = ev === marker;
    const itemKind = card ? RUN_CARD_KIND : RUN_NOTICE_KIND;
    let status = state.resumedDelivery.get(id);
    if (!status && state.ids.has(id)) {
      status = "sent";
      state.resumedDelivery.set(id, "sent");
    }
    if (status === "conflict") {
      continue;
    }
    if (status === "uncertain" || status === "outcome_unknown") {
      const probe: TimelineConfirmResult =
        typeof adapter.confirmTimelineItem === "function"
          ? await adapter.confirmTimelineItem(agentId, id, itemKind).catch(() => "unknown" as const)
          : "unknown";
      if (probe === "confirmed") {
        status = "sent";
        state.resumedDelivery.set(id, "sent");
        state.ids.add(id);
      } else if (probe === "absent" && status === "uncertain") {
        status = undefined;
      } else {
        needsRetry = true;
        continue;
      }
    }
    if (!status) {
      try {
        await adapter.appendTimeline(agentId, {
          type: "plugin", id,
          kind: itemKind,
          version: card ? RUN_CARD_VERSION : RUN_NOTICE_VERSION,
          data: card ? { ...common, identifier: snapshot.identifier, readOnly: true } : {
            ...common, eventId: ev.event_id, seq: ev.seq, attempt, stage: ev.stage,
            kind: ev.stage === "needs_you" ? "needs_input" : ev.stage,
            summary: presentResumedPr(snapshot).headline,
            prUrl: snapshot.pr_url, prIsDraft: snapshot.pr_is_draft,
            checksStatus: snapshot.checks_status, reviewStatus: snapshot.review_status,
          },
        });
        status = "sent";
        state.resumedDelivery.set(id, "sent");
        state.ids.add(id);
      } catch (err) {
        state.resumedDelivery.set(
          id,
          isKeyConflictError(err) ? "conflict" : isOutcomeUnknownError(err) ? "outcome_unknown" : "uncertain",
        );
        needsRetry = true;
        continue;
      }
    }
    if (status === "sent" && !state.resumedAcked.has(ev.event_id)) {
      confirmedIds.push(ev.event_id);
    }
  }
  await ackInBatches(adapter, runId, undefined, confirmedIds, (_ackedCard, ackedIds) => {
    for (const ackedId of ackedIds) state.resumedAcked!.add(ackedId);
  });
  return needsRetry;
}

function parseEventPayload(raw: string): Record<string, unknown> {
  try {
    const parsed = JSON.parse(raw);
    if (parsed && typeof parsed === "object" && !Array.isArray(parsed)) {
      return parsed as Record<string, unknown>;
    }
  } catch {
    // ignore malformed auxiliary payload
  }
  return {};
}

/**
 * Pure, testable reconciliation step for one bound run snapshot:
 * - Enforces binding to owner, local server, conversation, and submission.
 * - Transient lookup errors and mismatched IDs defer with bounded exponential backoff
 *   and never mark the chat unavailable or redirect to another chat.
 * - Requires two consecutive confirmed misses before marking unavailable; archived
 *   chats are marked unavailable immediately.
 * - Verifies `question` notices are still pending before delayed delivery.
 * - Places ONE card keyed by `order-up-run-card:<runId>` and ONE notice per event keyed by
 *   `order-up-notice:<eventId>` (wake keyed by `order-up-wake:<eventId>`), avoiding duplicate
 *   sends on uncertain results, key conflicts, or failed acknowledgments.
 * - Requires successful ack responses.
 */
export async function reconcileBoundRunSnapshot(
  snapshot: RunThreadSnapshot,
  localServerId: string | null,
  adapter: ReconcileAdapter,
  seenEventsByRun: Map<string, RunReconcileState>,
  options?: ReconcileOptions,
): Promise<void> {
  const hostedChatReplies = options?.hostedChatReplies ?? isHostedChatRepliesEnabled();
  const now = options?.now ?? Date.now;
  const backoffBaseMs = options?.backoffBaseMs ?? PARENT_DEFER_BASE_MS;
  const backoffMaxMs = options?.backoffMaxMs ?? PARENT_DEFER_MAX_MS;

  const bindingKey = validateBindingKey(snapshot, localServerId, options);
  if (!bindingKey) {
    const existingState = seenEventsByRun.get(snapshot.run_id);
    if (existingState) retireDeferral(existingState);
    return;
  }

  const { binding } = snapshot;
  const state: RunReconcileState = seenEventsByRun.get(snapshot.run_id) ?? {
    maxSeq: 0,
    ids: new Set<string>(),
    cardPlaced: Boolean(binding.card_message_id),
  };
  seenEventsByRun.set(snapshot.run_id, state);
  if (state.bindingKey && state.bindingKey !== bindingKey) {
    retireDeferral(state);
    return;
  }
  state.bindingKey = bindingKey;
  state.eventDelivery ??= new Map<string, EventDeliveryState>();
  state.deferredEvents ??= new Set<string>();

  let resumedNeedsRetry = false;
  if (localServerId) {
    try {
      resumedNeedsRetry = await reconcileResumedPr(snapshot, adapter, state);
    } catch {
      // A failed receipt stays pending and must not block delivery to the original chat.
      resumedNeedsRetry = true;
    }
  }
  if (binding.parent_unavailable) {
    if (resumedNeedsRetry) recordDeferral(state, now, backoffBaseMs, backoffMaxMs);
    else retireDeferral(state);
    return;
  }

  if (binding.card_message_id) {
    state.cardPlaced = true;
    state.cardAckPending = false;
    state.cardUncertain = false;
    state.cardOutcomeUnknown = false;
    state.cardConflict = false;
  }

  const pendingNotices: Array<{
    ev: RunThreadEvent;
    payload: Record<string, unknown>;
    questionId: string | null;
  }> = [];
  const retryReceipts: string[] = [];
  const nonHistorySeqs: number[] = [];
  for (const ev of snapshot.events) {
    // Reject missing, blank, or foreign event run_id before any state change, send, or ack.
    if (typeof ev.run_id !== "string" || !ev.run_id.trim() || ev.run_id !== snapshot.run_id) {
      continue;
    }
    if (!ev.record_in_history || ev.delivered_to_chat) {
      if (ev.delivered_to_chat) {
        state.eventDelivery.set(ev.event_id, {
          seq: ev.seq,
          timelineStatus: "sent",
          wakeStatus: "sent",
          acked: true,
        });
        state.deferredEvents.delete(ev.event_id);
      }
      nonHistorySeqs.push(ev.seq);
      state.ids.add(ev.event_id);
      continue;
    }

    const payload = parseEventPayload(ev.payload_json);
    const questionId =
      typeof payload.question_id === "string" && payload.question_id.trim()
        ? payload.question_id.trim()
        : null;

    const existing = state.eventDelivery.get(ev.event_id);
    if (existing) {
      existing.seq = ev.seq;
      if (existing.timelineStatus === "conflict" || existing.wakeStatus === "conflict") {
        // Key conflict means a different intent collided on this key: never resend or falsely ack.
        continue;
      }
      if (existing.timelineStatus === "uncertain") {
        if (typeof adapter.confirmTimelineItem === "function") {
          if (ev.kind === "question") state.deferredEvents.add(ev.event_id);
          pendingNotices.push({ ev, payload, questionId });
        }
        continue;
      }
      if (existing.wakeStatus === "uncertain") {
        if (typeof adapter.confirmWakeMessage === "function") {
          if (ev.kind === "question") state.deferredEvents.add(ev.event_id);
          pendingNotices.push({ ev, payload, questionId });
        }
        continue;
      }
      if (
        existing.timelineStatus === "sent" &&
        (existing.wakeStatus === "sent" || existing.wakeStatus === "not_needed")
      ) {
        if (!existing.acked) retryReceipts.push(ev.event_id);
        continue;
      }
      // Timeline was already sent, only wake is still pending: re-check question pending state.
      if (ev.kind === "question") {
        state.deferredEvents.add(ev.event_id);
        if (!isQuestionStillPending(snapshot, ev.attempt, questionId, ev.run_id)) {
          existing.wakeStatus = "not_needed";
          continue;
        }
      }
      pendingNotices.push({ ev, payload, questionId });
      continue;
    }

    // A skipped question was never delivered. Never retry a receipt for it.
    if (
      ev.kind === "question" &&
      !isQuestionStillPending(snapshot, ev.attempt, questionId, ev.run_id)
    ) {
      continue;
    }
    if (state.ids.has(ev.event_id)) {
      retryReceipts.push(ev.event_id);
      continue;
    }
    // Feedback is paged by receipt. A later decision can arrive before the
    // next feedback page, so use the stable event ID for these notices.
    if (ev.kind !== "share_reply" && ev.seq <= state.maxSeq) continue;
    pendingNotices.push({ ev, payload, questionId });
  }

  // Advance maxSeq only for non-history/already-delivered events strictly before any unresolved seq.
  const preSendUnresolved = minUnresolvedSeq(state, pendingNotices);
  for (const seq of nonHistorySeqs) {
    if ((preSendUnresolved === undefined || seq < preSendUnresolved) && seq > state.maxSeq) {
      state.maxSeq = seq;
    }
  }

  const retryCardAck = Boolean(!binding.card_message_id && state.cardAckPending);
  if (retryCardAck || retryReceipts.length > 0) {
    const cardId = retryCardAck ? `order-up-run-card:${snapshot.run_id}` : undefined;
    await ackInBatches(adapter, snapshot.run_id, cardId, retryReceipts, (ackedCard, ackedIds) => {
      if (ackedCard) state.cardAckPending = false;
      for (const id of ackedIds) {
        const entry = state.eventDelivery!.get(id);
        if (entry) entry.acked = true;
        state.ids.add(id);
      }
    });
  }

  const needsCardSend = !binding.card_message_id && !state.cardPlaced && !state.cardUncertain && !state.cardConflict;
  const needsCardConfirm = Boolean(
    !binding.card_message_id &&
      state.cardUncertain &&
      !state.cardConflict &&
      typeof adapter.confirmTimelineItem === "function",
  );
  if (!needsCardSend && !needsCardConfirm && pendingNotices.length === 0) {
    if (resumedNeedsRetry) recordDeferral(state, now, backoffBaseMs, backoffMaxMs);
    else retireDeferral(state);
    return;
  }

  if (state.nextAttemptAt !== undefined && now() < state.nextAttemptAt) return;

  const markQuestionsDeferred = () => {
    for (const item of pendingNotices) {
      if (item.ev.kind === "question") state.deferredEvents!.add(item.ev.event_id);
    }
  };

  let rawParent: ParentInspectResult;
  try {
    rawParent = await adapter.inspectParent(binding.conversation_agent_id);
  } catch (err) {
    rawParent = {
      status: "transient_error",
      exists: false,
      archived: false,
      error: err instanceof Error ? err.message : "Transient parent lookup failure",
    };
  }
  const parent = normalizeParentInspection(binding.conversation_agent_id, rawParent);

  if (parent.status === "transient_error" || parent.status === "id_mismatch") {
    state.consecutiveParentMisses = 0;
    markQuestionsDeferred();
    recordDeferral(state, now, backoffBaseMs, backoffMaxMs);
    return;
  }

  if (parent.status === "not_found") {
    state.consecutiveParentMisses = (state.consecutiveParentMisses ?? 0) + 1;
    if (state.consecutiveParentMisses < CONFIRMED_MISS_THRESHOLD) {
      markQuestionsDeferred();
      recordDeferral(state, now, backoffBaseMs, backoffMaxMs);
      return;
    }
    await invokeAck(adapter, snapshot.run_id, {
      parent_unavailable: true,
      reason: "Originating conversation is deleted or inaccessible; retaining result in Order Up and Inbox.",
    });
    state.consecutiveParentMisses = 0;
    state.deferAttempts = 0;
    state.nextAttemptAt = undefined;
    return;
  }

  if (parent.archived) {
    await invokeAck(adapter, snapshot.run_id, {
      parent_unavailable: true,
      reason: "Originating conversation was archived; retaining result in Order Up and Inbox.",
    });
    state.consecutiveParentMisses = 0;
    state.deferAttempts = 0;
    state.nextAttemptAt = undefined;
    return;
  }

  state.consecutiveParentMisses = 0;
  state.deferAttempts = 0;
  state.nextAttemptAt = undefined;

  // Paseo folds items before the final assistant reply into the tool summary.
  // The agent.turn.after hook reconciles again, even if the run hasn't changed.
  if (parent.turnActive) {
    markQuestionsDeferred();
    return;
  }

  let needsBackoff = resumedNeedsRetry;
  let cardMessageId: string | undefined;
  const cardId = `order-up-run-card:${snapshot.run_id}`;
  let shouldSendCard = needsCardSend;
  if (needsCardConfirm && typeof adapter.confirmTimelineItem === "function") {
    const probe = await adapter
      .confirmTimelineItem(binding.conversation_agent_id, cardId, RUN_CARD_KIND)
      .catch(() => "unknown" as const);
    if (probe === "confirmed") {
      state.cardUncertain = false;
      state.cardOutcomeUnknown = false;
      state.cardPlaced = true;
      state.cardAckPending = true;
      cardMessageId = cardId;
    } else if (probe === "absent" && !state.cardOutcomeUnknown) {
      state.cardUncertain = false;
      shouldSendCard = true;
    } else {
      needsBackoff = true;
    }
  }
  if (shouldSendCard) {
    try {
      await adapter.appendTimeline(binding.conversation_agent_id, {
        type: "plugin",
        id: cardId,
        kind: RUN_CARD_KIND,
        version: RUN_CARD_VERSION,
        data: {
          runId: snapshot.run_id,
          identifier: snapshot.identifier,
          targetId: snapshot.target_id,
          title: snapshot.title,
          submissionId: binding.submission_id,
          ...(hostedChatReplies ? { hostedChatReplies: true } : {}),
        },
      });
      state.cardPlaced = true;
      state.cardAckPending = true;
      cardMessageId = cardId;
    } catch (err) {
      if (isKeyConflictError(err)) {
        state.cardConflict = true;
      } else {
        state.cardUncertain = true;
        if (isOutcomeUnknownError(err)) state.cardOutcomeUnknown = true;
        needsBackoff = true;
      }
      // Do not block unrelated notices because card placement failed.
      markQuestionsDeferred();
    }
  }

  const checkLiveQuestionPending = async (
    ev: RunThreadEvent,
    questionId: string | null,
  ): Promise<"pending" | "resolved" | "transient_error"> => {
    if (!questionId || !isQuestionStillPending(snapshot, ev.attempt, questionId, ev.run_id)) {
      return "resolved";
    }
    if (typeof adapter.verifyQuestionPending !== "function") return "pending";
    try {
      const res = await adapter.verifyQuestionPending(snapshot.run_id, ev.attempt, questionId);
      if (res === true || res === "pending") return "pending";
      if (res === false || res === "resolved") return "resolved";
      return "transient_error";
    } catch {
      return "transient_error";
    }
  };

  const deliveredIds: string[] = [];
  const deliveredSeqs: number[] = [];
  for (const { ev, payload, questionId } of pendingNotices) {
    const wakePrompt = formatAssistantWakePrompt(snapshot, ev, payload, { hostedChatReplies });
    const needsWake = Boolean(wakePrompt && typeof adapter.wakeParent === "function");
    const entry: EventDeliveryState = state.eventDelivery.get(ev.event_id) ?? {
      seq: ev.seq,
      timelineStatus: "pending",
      wakeStatus: needsWake ? "pending" : "not_needed",
      acked: false,
    };
    entry.seq = ev.seq;
    state.eventDelivery.set(ev.event_id, entry);

    const noticeId = `order-up-notice:${ev.event_id}`;
    if (entry.timelineStatus === "uncertain") {
      if (ev.kind === "question") state.deferredEvents.add(ev.event_id);
      const probe: TimelineConfirmResult =
        typeof adapter.confirmTimelineItem === "function"
          ? await adapter
              .confirmTimelineItem(binding.conversation_agent_id, noticeId, RUN_NOTICE_KIND)
              .catch(() => "unknown" as const)
          : "unknown";
      if (probe === "confirmed") {
        entry.timelineStatus = "sent";
        entry.timelineOutcomeUnknown = false;
      } else if (probe === "absent" && !entry.timelineOutcomeUnknown) {
        // Complete canonical scan proved notice was never written: recover with same deterministic ID.
        entry.timelineStatus = "pending";
      } else {
        needsBackoff = true;
        continue;
      }
    }

    if (entry.timelineStatus === "pending") {
      if (ev.kind === "question") {
        if (!questionId || !isQuestionStillPending(snapshot, ev.attempt, questionId, ev.run_id)) {
          state.deferredEvents.delete(ev.event_id);
          continue;
        }
        if (state.deferredEvents.has(ev.event_id)) {
          const check = await checkLiveQuestionPending(ev, questionId);
          if (check === "resolved") {
            state.deferredEvents.delete(ev.event_id);
            continue;
          }
          if (check === "transient_error") {
            needsBackoff = true;
            continue;
          }
        }
      }

      try {
        await adapter.appendTimeline(binding.conversation_agent_id, {
          type: "plugin",
          id: noticeId,
          kind: RUN_NOTICE_KIND,
          version: RUN_NOTICE_VERSION,
          data: {
            runId: snapshot.run_id,
            eventId: ev.event_id,
            seq: ev.seq,
            attempt: ev.attempt,
            kind: ev.kind,
            stage: ev.stage,
            title: snapshot.title,
            targetId: snapshot.target_id,
            summary: ev.summary,
            questionId,
            prUrl: snapshot.pr_url,
            prIsDraft: snapshot.pr_is_draft,
            checksStatus: snapshot.checks_status,
            reviewStatus: snapshot.review_status,
          },
        });
        entry.timelineStatus = "sent";
        entry.timelineOutcomeUnknown = false;
      } catch (err) {
        if (isKeyConflictError(err)) {
          entry.timelineStatus = "conflict";
        } else {
          entry.timelineStatus = "uncertain";
          if (isOutcomeUnknownError(err)) entry.timelineOutcomeUnknown = true;
          needsBackoff = true;
          if (ev.kind === "question") state.deferredEvents.add(ev.event_id);
        }
        // Do not let an unresolved item suppress unrelated later notices.
        continue;
      }
    }

    const wakeMessageId = `order-up-wake:${ev.event_id}`;
    if (entry.timelineStatus === "sent" && entry.wakeStatus === "uncertain") {
      if (ev.kind === "question") state.deferredEvents.add(ev.event_id);
      const probe: TimelineConfirmResult =
        wakePrompt && typeof adapter.confirmWakeMessage === "function"
          ? await adapter
              .confirmWakeMessage(binding.conversation_agent_id, wakeMessageId, wakePrompt)
              .catch(() => "unknown" as const)
          : "unknown";
      if (probe === "confirmed") {
        entry.wakeStatus = "sent";
      } else {
        // A scan miss alone cannot disprove an in-flight, queued, rejected, or outcome-unknown wake:
        // hold without resending or falsely acking until positive acceptance is observed.
        needsBackoff = true;
        continue;
      }
    }

    if (
      entry.timelineStatus === "sent" &&
      entry.wakeStatus === "pending" &&
      wakePrompt &&
      typeof adapter.wakeParent === "function"
    ) {
      if (ev.kind === "question") {
        // Recheck delayed questions immediately before wake (including confirmed uncertain appends & pending wakes).
        if (!questionId || !isQuestionStillPending(snapshot, ev.attempt, questionId, ev.run_id)) {
          entry.wakeStatus = "not_needed";
          state.deferredEvents.delete(ev.event_id);
          continue;
        }
        if (state.deferredEvents.has(ev.event_id)) {
          const check = await checkLiveQuestionPending(ev, questionId);
          if (check === "resolved") {
            entry.wakeStatus = "not_needed";
            state.deferredEvents.delete(ev.event_id);
            continue;
          }
          if (check === "transient_error") {
            needsBackoff = true;
            continue;
          }
        }
      }

      try {
        await adapter.wakeParent(binding.conversation_agent_id, wakePrompt, {
          messageId: wakeMessageId,
        });
        entry.wakeStatus = "sent";
      } catch (err) {
        if (isKeyConflictError(err)) {
          entry.wakeStatus = "conflict";
        } else {
          entry.wakeStatus = "uncertain";
          needsBackoff = true;
          if (ev.kind === "question") state.deferredEvents.add(ev.event_id);
        }
        continue;
      }
    }

    if (
      entry.timelineStatus === "sent" &&
      (entry.wakeStatus === "sent" || entry.wakeStatus === "not_needed")
    ) {
      state.ids.add(ev.event_id);
      state.deferredEvents.delete(ev.event_id);
      deliveredIds.push(ev.event_id);
      deliveredSeqs.push(ev.seq);
    }
  }

  if (needsBackoff) {
    recordDeferral(state, now, backoffBaseMs, backoffMaxMs);
  }

  await ackInBatches(adapter, snapshot.run_id, cardMessageId, deliveredIds, (ackedCard, ackedIds) => {
    if (ackedCard) state.cardAckPending = false;
    for (const id of ackedIds) {
      const entry = state.eventDelivery!.get(id);
      if (entry) entry.acked = true;
    }
  });

  // Advance maxSeq only for events strictly below any still-unresolved seq, so out-of-order
  // delivery of later notices never drops an earlier unseen event on a subsequent snapshot.
  const postAckUnresolved = minUnresolvedSeq(state, []);
  for (const seq of [...nonHistorySeqs, ...deliveredSeqs]) {
    if ((postAckUnresolved === undefined || seq < postAckUnresolved) && seq > state.maxSeq) {
      state.maxSeq = seq;
    }
  }
}

type TimelineEntryVerdict = "confirmed" | "ambiguous" | "none";

async function scanAgentTimeline(
  ref: ReturnType<PaseoApi["agents"]["ref"]>,
  classifyEntry: (entry: { item?: unknown; turnId?: string | null }) => TimelineEntryVerdict,
): Promise<TimelineConfirmResult> {
  if (typeof ref.timeline?.refetch !== "function") return "unknown";
  const isValidCanonicalPage = (p: unknown): p is {
    projection?: unknown;
    epoch?: unknown;
    reset?: unknown;
    staleCursor?: unknown;
    gap?: unknown;
    hasOlder?: unknown;
    startCursor?: { seq?: unknown; epoch?: unknown } | null;
    entries?: unknown[];
    error?: unknown;
  } => {
    if (!p || typeof p !== "object") return false;
    const obj = p as Record<string, unknown>;
    if (obj.error) return false;
    if (!Array.isArray(obj.entries)) return false;
    if (obj.projection !== "canonical") return false;
    if (obj.gap === true || obj.reset === true || obj.staleCursor === true) return false;
    return true;
  };
  try {
    let page: unknown = await ref.timeline.refetch({
      direction: "tail",
      projection: "canonical",
      limit: TIMELINE_SCAN_PAGE_LIMIT,
      wholeTurns: true,
    });
    let pages = 0;
    let sawAmbiguous = false;
    for (;;) {
      if (!isValidCanonicalPage(page)) return "unknown";
      for (const entry of page.entries ?? []) {
        const verdict = classifyEntry(entry as { item?: unknown; turnId?: string | null });
        if (verdict === "confirmed") return "confirmed";
        if (verdict === "ambiguous") sawAmbiguous = true;
      }
      if (!page.hasOlder) return sawAmbiguous ? "unknown" : "absent";
      pages++;
      if (pages >= TIMELINE_SCAN_MAX_PAGES) return "unknown";
      const cursor = page.startCursor;
      if (!cursor || typeof cursor.seq !== "number" || typeof cursor.epoch !== "string") {
        return "unknown";
      }
      const nextPage: unknown = await ref.timeline.refetch({
        direction: "before",
        projection: "canonical",
        cursor: { seq: cursor.seq, epoch: cursor.epoch },
        limit: TIMELINE_SCAN_PAGE_LIMIT,
        wholeTurns: true,
      });
      if (!isValidCanonicalPage(nextPage)) return "unknown";
      if (nextPage.epoch !== cursor.epoch) return "unknown";
      if (nextPage.startCursor && typeof nextPage.startCursor.seq === "number" && nextPage.startCursor.seq >= cursor.seq) {
        return "unknown";
      }
      page = nextPage;
    }
  } catch {
    return "unknown";
  }
}

export function makePaseoReconcileAdapter(
  paseo: PaseoApi,
  env: NodeJS.ProcessEnv = process.env,
): ReconcileAdapter {
  return {
    async inspectParent(agentId: string): Promise<ParentInspectResult> {
      try {
        const ref = paseo.agents.ref(agentId);
        const refreshed = await ref.refresh();
        // Per @getpaseo/client (`refresh(): Promise<PaseoAgentRefetchResult | null>`),
        // a missing agent resolves to top-level `null`.
        if (refreshed === null) {
          return { status: "not_found", exists: false, archived: false };
        }
        if (!refreshed || typeof refreshed !== "object" || !("agent" in refreshed)) {
          return {
            status: "transient_error",
            exists: false,
            archived: false,
            error: "Malformed parent refresh response",
          };
        }
        const agent = refreshed.agent;
        if (!agent || typeof agent !== "object") {
          return {
            status: "transient_error",
            exists: false,
            archived: false,
            error: "Malformed parent agent payload",
          };
        }
        if (typeof agent.id !== "string" || agent.id !== agentId) {
          return {
            status: "id_mismatch",
            exists: false,
            archived: false,
            returnedAgentId: typeof agent.id === "string" ? agent.id : null,
          };
        }
        return {
          status: "ok",
          exists: true,
          archived: Boolean(agent.archivedAt),
          turnActive: agent.activeTurn === undefined ? agent.status === "running" : agent.activeTurn !== null,
          agentId: agent.id,
        };
      } catch (err) {
        // Never infer deletion from thrown errors (including unrelated 404s).
        return {
          status: "transient_error",
          exists: false,
          archived: false,
          error: err instanceof Error ? err.message : "Transient parent lookup error",
        };
      }
    },
    async appendTimeline(agentId, item) {
      const ref = paseo.agents.ref(agentId);
      if (typeof ref.timeline?.append !== "function") {
        throw new Error("Paseo client does not support plugin timeline items.");
      }
      await ref.timeline.append(item as never);
    },
    async wakeParent(agentId, prompt, { messageId }) {
      const ref = paseo.agents.ref(agentId);
      if (typeof ref.send !== "function") {
        throw new Error("Paseo client does not support sending agent messages.");
      }
      await ref.send(prompt, { messageId });
    },
    async confirmTimelineItem(agentId, itemId, kind) {
      const ref = paseo.agents.ref(agentId);
      return scanAgentTimeline(ref, (entry) => {
        const item = entry?.item as { type?: unknown; id?: unknown; kind?: unknown } | undefined;
        return item?.type === "plugin" && item.id === itemId && item.kind === kind ? "confirmed" : "none";
      });
    },
    async confirmWakeMessage(agentId, messageId, prompt) {
      const ref = paseo.agents.ref(agentId);
      // Paseo retains rejected/queued prompts as user_message items without a provider turnId.
      // Only a user_message with a non-empty turnId, matching prompt, and exact deterministic
      // clientMessageId/messageId counts as accepted delivery. Rejected, queued, or unidentified
      // matching messages classify as "ambiguous" -> "unknown" (held without resend or false ack).
      return scanAgentTimeline(ref, (entry) => {
        const item = entry?.item as {
          type?: unknown;
          text?: unknown;
          clientMessageId?: unknown;
          messageId?: unknown;
        } | undefined;
        if (item?.type !== "user_message") return "none";
        const matchesId = item.clientMessageId === messageId || item.messageId === messageId;
        const hasAnyId = Boolean(
          (typeof item.clientMessageId === "string" && item.clientMessageId.trim()) ||
            (typeof item.messageId === "string" && item.messageId.trim()),
        );
        const hasTurn = typeof entry?.turnId === "string" && entry.turnId.trim().length > 0;
        if (matchesId && item.text === prompt && hasTurn) return "confirmed";
        if (matchesId || (!hasAnyId && item.text === prompt)) return "ambiguous";
        return "none";
      });
    },
    async verifyQuestionPending(runId, attempt, questionId) {
      const live = await fetchRunSnapshot(runId, env, true);
      if (live.error !== null) return "transient_error";
      if (!live.snapshot) return "resolved";
      return isQuestionStillPending(live.snapshot, attempt, questionId, runId) ? "pending" : "resolved";
    },
    async ack(runId, body) {
      const reply = await orderUpPost(
        `/api/v1/paseo/threads/runs/${encodeURIComponent(runId)}/ack`,
        body,
        {
          timeoutMs: 10_000,
          maxBytes: 16_384,
          env,
        },
      );
      if (reply.status < 200 || reply.status >= 300) {
        throw new Error(extractErrorMessage(reply.body, `Order Up ack failed (HTTP ${reply.status}).`));
      }
      if (!reply.body.trim()) {
        throw new Error("Order Up ack returned empty response.");
      }
      let parsed: unknown;
      try {
        parsed = JSON.parse(reply.body);
      } catch {
        throw new Error("Order Up ack returned malformed JSON.");
      }
      if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) {
        throw new Error("Order Up ack returned unexpected receipt.");
      }
      const receipt = parsed as { run_id?: unknown; delivered_count?: unknown };
      if (receipt.run_id !== runId) {
        throw new Error("Order Up ack returned mismatched run_id receipt.");
      }
      const expectedMax = Array.isArray(body.delivered_event_ids) ? body.delivered_event_ids.length : 0;
      if (
        typeof receipt.delivered_count !== "number" ||
        !Number.isSafeInteger(receipt.delivered_count) ||
        receipt.delivered_count < 0 ||
        receipt.delivered_count > expectedMax
      ) {
        throw new Error("Order Up ack returned invalid delivered_count receipt.");
      }
    },
  };
}

export async function fetchRunSnapshot(
  runId: string,
  env: NodeJS.ProcessEnv = process.env,
  feedbackOnly = false,
): Promise<{ snapshot: RunThreadSnapshot | null; error: string | null }> {
  try {
    // Feedback needs the live binding, question and shares. Exclude historical
    // events so they cannot exhaust the bounded response before validation.
    const query = feedbackOnly ? `?after_seq=${Number.MAX_SAFE_INTEGER}` : "";
    const reply = await orderUpGet(`/api/v1/paseo/threads/runs/${encodeURIComponent(runId)}${query}`, {
      timeoutMs: 10_000,
      maxBytes: 512 * 1024,
      env,
    });
    if (reply.status === 404) return { snapshot: null, error: null };
    if (reply.status !== 200) {
      return { snapshot: null, error: extractErrorMessage(reply.body, `HTTP ${reply.status}`) };
    }
    const parsed = runThreadSnapshotSchema.parse(JSON.parse(reply.body));
    return { snapshot: parsed, error: null };
  } catch (err) {
    return {
      snapshot: null,
      error: err instanceof Error ? err.message : "Could not reach Order Up server.",
    };
  }
}

function parseSseBlock(block: string): { event: string | null; data: string | null } {
  let event: string | null = null;
  const dataLines: string[] = [];
  for (const rawLine of block.split(/\r?\n/)) {
    if (!rawLine || rawLine.startsWith(":")) continue;
    if (rawLine.startsWith("event:")) event = rawLine.slice(6).trim();
    else if (rawLine.startsWith("data:")) {
      const rest = rawLine.slice(5);
      dataLines.push(rest.startsWith(" ") ? rest.slice(1) : rest);
    }
  }
  return { event, data: dataLines.length > 0 ? dataLines.join("\n") : null };
}

async function readFreshDeliveryIdentity(
  paseo: PaseoApi,
  env: NodeJS.ProcessEnv = process.env,
): Promise<{ ok: true; owner: string; serverId: string } | { ok: false }> {
  try {
    const [reply, localServerId] = await Promise.all([
      orderUpGet("/api/v1/kitchen", { timeoutMs: 3_000, maxBytes: 16_384, env }),
      readLocalServerId(paseo, env),
    ]);
    if (reply.status !== 200 || !localServerId) return { ok: false };
    const parsed = JSON.parse(reply.body) as { owner?: unknown; paseo_server_id?: unknown };
    const owner = typeof parsed.owner === "string" && parsed.owner.trim() ? parsed.owner.trim() : null;
    const kitchenServerId =
      typeof parsed.paseo_server_id === "string" && parsed.paseo_server_id.trim()
        ? parsed.paseo_server_id.trim()
        : null;
    if (!owner) return { ok: false };
    if (kitchenServerId && kitchenServerId !== localServerId) return { ok: false };
    return { ok: true, owner, serverId: localServerId };
  } catch {
    return { ok: false };
  }
}

/**
 * Background reconciler linking `order-up-server`'s `/api/v1/paseo/threads/events`
 * SSE stream to originating Paseo conversations. Reconnects cleanly after
 * controller or daemon restarts without duplicating cards or notices, and schedules
 * coalesced bounded retries for deferred work and failed acks even on an idle stream.
 */
export function createThreadReconciler(
  env: NodeJS.ProcessEnv = process.env,
  options?: {
    hostedChatReplies?: boolean;
    now?: () => number;
    backoffBaseMs?: number;
    backoffMaxMs?: number;
    setTimer?: (fn: () => void, ms: number) => unknown;
    clearTimer?: (handle: unknown) => void;
  },
) {
  const stop = new AbortController();
  const seenEvents = new Map<string, RunReconcileState>();
  const hostedChatReplies = options?.hostedChatReplies ?? isHostedChatRepliesEnabled(env);
  const now = options?.now ?? Date.now;
  const backoffBaseMs = Math.max(1, options?.backoffBaseMs ?? PARENT_DEFER_BASE_MS);
  const backoffMaxMs = Math.max(backoffBaseMs, options?.backoffMaxMs ?? PARENT_DEFER_MAX_MS);
  const setTimerFn = options?.setTimer ?? ((fn: () => void, ms: number) => setTimeout(fn, ms));
  const clearTimerFn = options?.clearTimer ?? ((handle: unknown) => clearTimeout(handle as ReturnType<typeof setTimeout>));
  let paseo: PaseoApi | null = null;
  let running = false;
  let inFlight: Promise<void> = Promise.resolve();
  let retryTimer: unknown = null;
  let retryScheduledAt: number | null = null;
  let batchFailureAttempts = 0;

  const clearRetryTimer = () => {
    if (retryTimer !== null) {
      clearTimerFn(retryTimer);
      retryTimer = null;
      retryScheduledAt = null;
    }
  };

  const scheduleRetry = (delayMs: number) => {
    if (stop.signal.aborted) return;
    // Never schedule a zero-delay spin loop.
    const clamped = Math.max(1, Math.min(Math.ceil(delayMs), backoffMaxMs));
    const targetAt = now() + clamped;
    // Coalesce: keep an existing timer if it will fire at or before targetAt.
    if (retryTimer !== null && retryScheduledAt !== null && retryScheduledAt <= targetAt) {
      return;
    }
    clearRetryTimer();
    retryScheduledAt = targetAt;
    retryTimer = setTimerFn(() => {
      retryTimer = null;
      retryScheduledAt = null;
      if (stop.signal.aborted) return;
      void pollOnce();
    }, clamped);
  };

  const schedulePendingWorkRetry = (hadBatchFailure: boolean) => {
    if (stop.signal.aborted) return;
    let earliestNextAttemptAt: number | null = null;
    let hasUnackedWork = false;
    for (const state of seenEvents.values()) {
      if (state.nextAttemptAt !== undefined) {
        if (earliestNextAttemptAt === null || state.nextAttemptAt < earliestNextAttemptAt) {
          earliestNextAttemptAt = state.nextAttemptAt;
        }
      }
      if (state.cardAckPending) hasUnackedWork = true;
      if (state.eventDelivery) {
        for (const entry of state.eventDelivery.values()) {
          if (
            !entry.acked &&
            entry.timelineStatus === "sent" &&
            (entry.wakeStatus === "sent" || entry.wakeStatus === "not_needed")
          ) {
            hasUnackedWork = true;
            break;
          }
        }
      }
    }
    if (hadBatchFailure || hasUnackedWork) {
      batchFailureAttempts++;
      // Always apply positive bounded exponential backoff on failures; never let an overdue
      // nextAttemptAt collapse failure backoff to 0ms.
      scheduleRetry(computeDeferBackoffMs(batchFailureAttempts, backoffBaseMs, backoffMaxMs));
      return;
    }
    batchFailureAttempts = 0;
    if (earliestNextAttemptAt !== null) {
      const remaining = earliestNextAttemptAt - now();
      scheduleRetry(remaining > 0 ? remaining : backoffBaseMs);
    }
  };

  const processBatch = (runs: RunThreadSnapshot[]) => {
    inFlight = inFlight
      .then(async () => {
        if (!paseo || stop.signal.aborted) return;
        const identity = await readFreshDeliveryIdentity(paseo, env);
        if (!identity.ok) {
          if (runs.length > 0 || seenEvents.size > 0) {
            schedulePendingWorkRetry(true);
          }
          return;
        }
        const presentRunIds = new Set(runs.map((r) => r.run_id));
        for (const [runId, state] of seenEvents.entries()) {
          if (!presentRunIds.has(runId)) {
            // Retire stale deadlines for disappeared runs without losing delivery history or active follow-ups.
            retireDeferral(state);
          }
        }
        const adapter = makePaseoReconcileAdapter(paseo, env);
        let hadFailure = false;
        for (const snap of runs) {
          if (stop.signal.aborted) break;
          try {
            await reconcileBoundRunSnapshot(snap, identity.serverId, adapter, seenEvents, {
              hostedChatReplies,
              localOwner: identity.owner,
              now,
              backoffBaseMs,
              backoffMaxMs,
            });
          } catch {
            hadFailure = true;
          }
        }
        schedulePendingWorkRetry(hadFailure);
      })
      .catch(() => {
        schedulePendingWorkRetry(true);
      });
    return inFlight;
  };

  const pollOnce = async () => {
    if (!paseo || stop.signal.aborted) return;
    try {
      const serverId = await readLocalServerId(paseo, env);
      const qs = serverId ? `?delivery=true&server_id=${encodeURIComponent(serverId)}` : "?delivery=true";
      const reply = await orderUpGet(`/api/v1/paseo/threads/runs${qs}`, {
        timeoutMs: 10_000,
        maxBytes: 2 * 1024 * 1024,
        env,
      });
      if (reply.status !== 200) {
        schedulePendingWorkRetry(true);
        return;
      }
      const parsed = JSON.parse(reply.body) as { runs?: unknown };
      if (!Array.isArray(parsed.runs)) {
        schedulePendingWorkRetry(true);
        return;
      }
      const valid: RunThreadSnapshot[] = [];
      for (const item of parsed.runs) {
        const res = runThreadSnapshotSchema.safeParse(item);
        if (res.success) valid.push(res.data);
      }
      await processBatch(valid);
    } catch {
      schedulePendingWorkRetry(true);
    }
  };

  const loop = async () => {
    while (!stop.signal.aborted) {
      try {
        const base = resolveServerApi(env);
        const serverId = paseo ? await readLocalServerId(paseo, env) : null;
        const qs = serverId ? `?delivery=true&server_id=${encodeURIComponent(serverId)}` : "?delivery=true";
        const sseHeaders: Record<string, string> = { accept: "text/event-stream" };
        const token = env.ORDER_UP_API_TOKEN?.trim() || env.ORDERUP_API_TOKEN?.trim();
        if (token) sseHeaders[LOCAL_API_TOKEN_HEADER] = token;
        const response = await fetch(`${base}/api/v1/paseo/threads/events${qs}`, {
          headers: sseHeaders,
          redirect: "error",
          signal: stop.signal,
        });
        if (!response.ok || !response.body) {
          await pollOnce();
          await sleep(2_500, stop.signal);
          continue;
        }
        const reader = response.body.getReader();
        const decoder = new TextDecoder();
        let buffer = "";
        try {
          while (!stop.signal.aborted) {
            const { done, value } = await reader.read();
            if (done) break;
            buffer += decoder.decode(value, { stream: true });
            if (buffer.length > 2 * 1024 * 1024) {
              buffer = "";
              break;
            }
            let sep = buffer.indexOf("\n\n");
            while (sep !== -1) {
              const block = buffer.slice(0, sep);
              buffer = buffer.slice(sep + 2);
              const { event, data } = parseSseBlock(block);
              if (event === "thread_runs" && data) {
                try {
                  const parsed = JSON.parse(data) as { runs?: unknown };
                  if (Array.isArray(parsed.runs)) {
                    const valid: RunThreadSnapshot[] = [];
                    for (const item of parsed.runs) {
                      const res = runThreadSnapshotSchema.safeParse(item);
                      if (res.success) valid.push(res.data);
                    }
                    await processBatch(valid);
                  }
                } catch {
                  // ignore malformed frame
                }
              }
              sep = buffer.indexOf("\n\n");
            }
          }
        } finally {
          reader.releaseLock();
        }
      } catch {
        if (!stop.signal.aborted) await pollOnce();
      }
      if (!stop.signal.aborted) await sleep(2_000, stop.signal);
    }
  };

  return {
    attach(api: PaseoApi) {
      paseo = api;
      if (!running) {
        running = true;
        void loop();
      }
    },
    reconcileNow() {
      return pollOnce();
    },
    close() {
      stop.abort();
      clearRetryTimer();
    },
  };
}

function sleep(ms: number, signal: AbortSignal): Promise<void> {
  return new Promise((resolve) => {
    if (signal.aborted) return resolve();
    const timer = setTimeout(() => {
      signal.removeEventListener("abort", onAbort);
      resolve();
    }, ms);
    const onAbort = () => {
      clearTimeout(timer);
      resolve();
    };
    signal.addEventListener("abort", onAbort, { once: true });
  });
}

/** Description for `order_up_enqueue_run`; tells the assistant which run kind fits a request. */
export const ENQUEUE_RUN_TOOL_DESCRIPTION =
  "Submit work to Order Up bound to THIS Paseo conversation. Order Up runs coding, retries, verification and independent review in a background workspace and updates one live card in this chat. Pick the kind: " +
  "(1) Normal run (omit kind): new work. Order Up starts from the current default branch and opens a new PR. " +
  '(2) kind="revise" with pr_number or pr_url: for "update/revise/fix PR #N" requests that need code changes on an existing Order Up PR (head branch order-up/*, same repository, open). Order Up starts from that PR\'s current head, adds commits to the same branch and updates the same PR; it never opens a second PR or force-pushes. It rejects closed PRs, forks, non-order-up branches and PRs another active run is still working on. For description-only edits use draft_description and edit_draft_description when available. Do not queue a coding job for PR text. ' +
  '(3) kind="review" with pr_number or pr_url: read-only independent review of a PR; no code changes, no branch push, verdict reported back to this chat. ' +
  "Reuse the same submission_id only when retrying after an uncertain/dropped response; omit submission_id for a fresh submission.";

/** PR-targeted kinds need a PR reference; return a user-facing error when it is missing. */
export function prTargetedKindError(input: { kind?: string; pr_number?: number; pr_url?: string }): string | null {
  const kind = input.kind?.trim().toLowerCase();
  const prTargeted = kind === "revise" || kind === "pr-revise" || kind === "review" || kind === "pr-review";
  if (!prTargeted || input.pr_number || input.pr_url?.trim()) return null;
  return `kind="${input.kind}" needs pr_number or pr_url for a pull request in the target repository.`;
}

function buildOrderUpAgentTools(
  reconciler: ReturnType<typeof createThreadReconciler>,
  env: NodeJS.ProcessEnv = process.env,
  options?: { hostedChatReplies?: boolean },
) {
  const hostedChatReplies = options?.hostedChatReplies ?? isHostedChatRepliesEnabled(env);
  const enqueueTool = defineAgentTool({
    name: "order_up_enqueue_run",
    description: ENQUEUE_RUN_TOOL_DESCRIPTION,
    input: z.object({
      target_id: z.string().trim().min(1).max(128),
      title: z.string().trim().min(1).max(240),
      instructions: z.string().trim().min(20).max(65_536),
      identifier: z.string().trim().max(64).optional(),
      kind: z
        .string()
        .trim()
        .max(64)
        .optional()
        .describe(
          'Omit for a normal run off the default branch. "revise" continues an existing Order Up PR (order-up/* branch) with new commits; "review" runs a read-only review of a PR. Both need pr_number or pr_url.',
        ),
      pr_number: z.number().int().positive().optional().describe("Pull request number in the target repository (kind=revise or review)."),
      pr_url: z.string().trim().min(1).max(512).optional().describe("Pull request URL in the target repository (kind=revise or review)."),
      submission_id: z.string().trim().min(8).max(128).optional(),
    }).strict(),
    async execute(input, { agent, paseo }) {
      reconciler.attach(paseo);
      stripAndRejectForbiddenKeys(input as unknown as Record<string, unknown>);
      const prKindError = prTargetedKindError(input);
      if (prKindError) return { isError: true, text: prKindError };
      const secret = await readOriginSecret(env);
      const identity = await readKitchenIdentity(env);
      const serverId = (await readLocalServerId(paseo, env)) ?? identity.serverId;
      const owner = identity.owner;
      if (!secret || !serverId || !owner) {
        return {
          isError: true,
          text: "Order Up conversation binding is unavailable (missing origin secret, owner, or Paseo server ID).",
        };
      }
      const { context, proof } = signOriginPayload(
        {
          owner,
          server_id: serverId,
          agent_id: agent.id,
          workspace_id: agent.workspaceId ?? null,
        },
        secret,
      );
      const submissionId = input.submission_id ?? randomUUID();
      const { submission_id: _unused, ...body } = input;
      const reply = await orderUpPostWithHeaders(
        "/api/v1/runs",
        body,
        {
          [ORIGIN_CONTEXT_HEADER]: context,
          [ORIGIN_PROOF_HEADER]: proof,
          [SUBMISSION_ID_HEADER]: submissionId,
        },
        env,
      );
      if (reply.status !== 200) {
        return { isError: true, text: extractErrorMessage(reply.body, `Order Up HTTP ${reply.status}`) };
      }
      await reconciler.reconcileNow();
      return { text: reply.body };
    },
  });

  const shareTool = defineAgentTool({
    name: "order_up_share_result",
    description: "Share a concise result or optional feedback question from this conversation's bound run. Continue work. Keep routine progress private and use the decision flow for blockers. Reuse item_id and revision on retry, increase revision for replacements. Credit a worker only for an explicit artifact.",
    input: z.object({
      run_id: z.string().uuid(),
      attempt: z.number().int().positive(),
      item_id: z.string().regex(/^[A-Za-z0-9_-]{1,96}$/),
      revision: z.number().int().positive(),
      summary: z.string().trim().min(1).max(600),
      question: z.string().trim().min(1).max(400).optional(),
      recommendation: z.string().trim().min(1).max(400).optional(),
      options: z.array(z.string().trim().min(1).max(120)).max(8).optional(),
      artifact_ref: z.string().trim().min(1).max(512).optional(),
      author_agent_id: z.string().uuid().optional(),
    }).strict(),
    async execute(input, { agent, paseo }) {
      reconciler.attach(paseo);
      const secret = await readOriginSecret(env);
      const identity = await readKitchenIdentity(env);
      const serverId = (await readLocalServerId(paseo, env)) ?? identity.serverId;
      if (!secret || !identity.owner || !serverId) {
        return { isError: true, text: "A verified Order Up conversation is required." };
      }
      const { context, proof } = signOriginPayload({
        owner: identity.owner, server_id: serverId, agent_id: agent.id,
        workspace_id: agent.workspaceId ?? null,
      }, secret);
      const { run_id, ...post } = input;
      const reply = await orderUpPostWithHeaders(
        `/api/v1/runs/${encodeURIComponent(run_id)}/shares`,
        { ...post, recipient: identity.owner, author_agent_id: post.author_agent_id ?? agent.id },
        {
          [ORIGIN_CONTEXT_HEADER]: context,
          [ORIGIN_PROOF_HEADER]: proof,
          [SUBMISSION_ID_HEADER]: randomUUID(),
        }, env,
      );
      if (reply.status !== 200) {
        return { isError: true, text: extractErrorMessage(reply.body, `Order Up HTTP ${reply.status}`) };
      }
      await reconciler.reconcileNow();
      return { text: reply.body };
    },
  });

  const replyTool = defineAgentTool({
    name: "order_up_reply_question",
    description:
      "Deliver the developer's answer to a pending Order Up worker question in this conversation. Supply exact run_id, attempt, question_id, and answer. Never enqueue a second run for a reply and never treat a reply as production release approval. If multiple tasks in this chat have pending questions, ask the developer which one before calling this tool.",
    input: z.object({
      run_id: z.string().trim().min(1).max(128),
      attempt: z.number().int().positive(),
      question_id: z.string().trim().min(1).max(128),
      answer: z.string().trim().min(1).max(12_000),
      reply_id: z.string().trim().max(128).optional(),
    }),
    async execute(input, { paseo }) {
      reconciler.attach(paseo);
      const reply = await orderUpPost(
        `/api/v1/runs/${encodeURIComponent(input.run_id)}/reply`,
        {
          attempt: input.attempt,
          question_id: input.question_id,
          answer: input.answer,
          ...(input.reply_id ? { reply_id: input.reply_id } : {}),
        },
        { timeoutMs: 30_000, maxBytes: 65_536, env },
      );
      if (reply.status !== 200) {
        return { isError: true, text: extractErrorMessage(reply.body, `Order Up HTTP ${reply.status}`) };
      }
      await reconciler.reconcileNow();
      return { text: reply.body };
    },
  });

  return hostedChatReplies ? [enqueueTool, shareTool] : [enqueueTool, shareTool, replyTool];
}

export function registerPaseoThreads(server: PluginServerContext, env: NodeJS.ProcessEnv = process.env) {
  const hostedChatReplies = isHostedChatRepliesEnabled(env);
  const reconciler = createThreadReconciler(env, { hostedChatReplies });
  const agentTools = buildOrderUpAgentTools(reconciler, env, { hostedChatReplies });
  const enableAgentTools = (env.ORDER_UP_PASEO_AGENT_TOOLS ?? "1").trim() !== "0";

  server.handle(orderUpThreadRunSnapshot, async ({ runId, feedbackOnly }, { paseo }) => {
    reconciler.attach(paseo);
    const snap = await fetchRunSnapshot(runId, env, feedbackOnly);
    return { ...snap, hostedChatReplies };
  });

  server.handle(orderUpThreadRunSubscribe, ({ runId }, context: PluginSubscriptionContext<{ snapshot: RunThreadSnapshot | null; error?: string | null; hostedChatReplies?: boolean }>) => {
    reconciler.attach(context.paseo);
    let lastJson = "";
    const pushIfChanged = async (snapshot: RunThreadSnapshot | null, error: string | null) => {
      const payload = { snapshot, error, hostedChatReplies };
      const encoded = JSON.stringify(payload);
      if (encoded === lastJson) return;
      lastJson = encoded;
      await context.push(payload).catch(() => {});
    };

    const runStream = async () => {
      const initial = await fetchRunSnapshot(runId, env);
      if (context.signal.aborted) return;
      await pushIfChanged(initial.snapshot, initial.error);

      while (!context.signal.aborted) {
        try {
          const base = resolveServerApi(env);
          const sseHeaders: Record<string, string> = { accept: "text/event-stream" };
          const token = env.ORDER_UP_API_TOKEN?.trim() || env.ORDERUP_API_TOKEN?.trim();
          if (token) sseHeaders[LOCAL_API_TOKEN_HEADER] = token;
          const response = await fetch(
            `${base}/api/v1/paseo/threads/events?run_id=${encodeURIComponent(runId)}`,
            {
              headers: sseHeaders,
              redirect: "error",
              signal: context.signal,
            },
          );
          if (!response.ok || !response.body) {
            const snap = await fetchRunSnapshot(runId, env);
            if (!context.signal.aborted) await pushIfChanged(snap.snapshot, snap.error);
            await sleep(2_000, context.signal);
            continue;
          }
          const reader = response.body.getReader();
          const decoder = new TextDecoder();
          let buffer = "";
          try {
            while (!context.signal.aborted) {
              const { done, value } = await reader.read();
              if (done) break;
              buffer += decoder.decode(value, { stream: true });
              if (buffer.length > 1024 * 1024) {
                buffer = "";
                break;
              }
              let sep = buffer.indexOf("\n\n");
              while (sep !== -1) {
                const block = buffer.slice(0, sep);
                buffer = buffer.slice(sep + 2);
                const { event, data } = parseSseBlock(block);
                if (event === "thread_runs" && data) {
                  try {
                    const parsed = JSON.parse(data) as { runs?: unknown };
                    if (Array.isArray(parsed.runs) && parsed.runs.length > 0) {
                      const res = runThreadSnapshotSchema.safeParse(parsed.runs[0]);
                      if (res.success) await pushIfChanged(res.data, null);
                    }
                  } catch {
                    // ignore malformed SSE frame
                  }
                }
                sep = buffer.indexOf("\n\n");
              }
            }
          } finally {
            reader.releaseLock();
          }
        } catch {
          if (!context.signal.aborted) {
            const snap = await fetchRunSnapshot(runId, env);
            if (!context.signal.aborted) await pushIfChanged(snap.snapshot, snap.error);
          }
        }
        if (!context.signal.aborted) await sleep(2_000, context.signal);
      }
    };

    void runStream();
  });

  server.handle(orderUpThreadRunReply, async ({ target, answer }, { paseo }) => {
    if (hostedChatReplies) {
      throw new Error("Hosted mode routes question answers through the main chat composer.");
    }
    // Never trust owner or host assertions from a cached card. Read the current
    // controller identity without the agent-tool cache or environment fallback.
    const [identity, localServer, live] = await Promise.all([
      orderUpGet("/api/v1/kitchen", { env, maxBytes: 16_384 }),
      readLocalServerId(paseo, env),
      fetchRunSnapshot(target.runId, env, true),
    ]);
    if (identity.status !== 200 || live.error) throw new Error("Cannot verify reply scope.");
    const kitchen = JSON.parse(identity.body);
    const item = live.snapshot && currentFeedback(live.snapshot, target);
    const stale = { status: "stale" as const };
    if (!item || kitchen.owner !== target.recipient || localServer !== target.serverId ||
        (kitchen.paseo_server_id && kitchen.paseo_server_id !== localServer)) return stale;
    const accepted = { status: "accepted" as const };
    if ("prompt" in item) {
      if (protectedQuestion(item)) return stale;
    } else {
      if (!item.question || answer.length > 1600) return stale;
      if (item.answer !== undefined) return item.answer === answer ? accepted : stale;
    }
    const payload = "prompt" in item
      ? { attempt: item.attempt, question_id: item.question_id, owner: kitchen.owner, answer }
      : { attempt: item.attempt, item_id: item.item_id, revision: item.revision,
          recipient: kitchen.owner, conversation_agent_id: item.conversation_agent_id, answer };
    const reply = await orderUpPost(
      `/api/v1/runs/${encodeURIComponent(target.runId)}/reply`, payload,
      { timeoutMs: 30_000, maxBytes: 65_536, env },
    );
    if (reply.status === 409 || reply.status === 404) return stale;
    if (reply.status !== 200) throw new Error("Reply not confirmed.");
    const receipt = JSON.parse(reply.body);
    if (target.kind === "question") {
      if (receipt.delivered !== true || receipt.question_id !== target.questionId ||
          receipt.run_id !== target.runId || receipt.attempt !== target.attempt) {
        throw new Error("Question reply not confirmed.");
      }
    } else {
      const share = runShareSchema.parse(receipt);
      if (share.answer !== answer || !matchesShare(share, target)) {
        throw new Error("Feedback not confirmed.");
      }
    }
    void reconciler.reconcileNow();
    return accepted;
  });

  server.handle(orderUpThreadRunCancel, async ({ runId }, { paseo }) => {
    reconciler.attach(paseo);
    const reply = await orderUpPost(
      "/api/v1/rpc",
      { action: "cancel", run_id: runId },
      { timeoutMs: 30_000, maxBytes: 32_768, env },
    );
    if (reply.status !== 200) {
      throw new Error(extractErrorMessage(reply.body, `Could not cancel run (HTTP ${reply.status}).`));
    }
    const parsed = JSON.parse(reply.body) as { message?: string };
    void reconciler.reconcileNow();
    return { message: parsed.message ?? "Stop requested." };
  });

  server.handle(orderUpThreadRunRetry, async ({ runId }, { paseo }) => {
    reconciler.attach(paseo);
    const reply = await orderUpPost(
      "/api/v1/rpc",
      { action: "retry", run_id: runId },
      { timeoutMs: 30_000, maxBytes: 32_768, env },
    );
    if (reply.status !== 200) {
      throw new Error(extractErrorMessage(reply.body, `Could not retry run (HTTP ${reply.status}).`));
    }
    const parsed = JSON.parse(reply.body) as { message?: string };
    void reconciler.reconcileNow();
    return { message: parsed.message ?? "Retry queued." };
  });

  server.handle(orderUpThreadAttemptTranscript, async ({ runId, agentId, tail }, { paseo }) => {
    reconciler.attach(paseo);
    const qs = tail ? `?tail=${encodeURIComponent(String(tail))}` : "";
    const reply = await orderUpGet(
      `/api/v1/paseo/threads/runs/${encodeURIComponent(runId)}/attempts/${encodeURIComponent(agentId)}/transcript${qs}`,
      { timeoutMs: 15_000, maxBytes: 512 * 1024, env },
    );
    if (reply.status !== 200) {
      throw new Error(extractErrorMessage(reply.body, `Could not read attempt transcript (HTTP ${reply.status}).`));
    }
    return attemptTranscriptSchema.parse(JSON.parse(reply.body));
  });

  server.handle(orderUpThreadRunRuntimeTrace, async ({ runId }, { paseo }) => {
    reconciler.attach(paseo);
    const reply = await orderUpGet(
      `/api/v1/paseo/threads/runs/${encodeURIComponent(runId)}/runtime-trace`,
      { timeoutMs: 15_000, maxBytes: 196_608, env },
    );
    if (reply.status !== 200) {
      throw new Error(extractErrorMessage(reply.body, `Could not read runtime trace diff (HTTP ${reply.status}).`));
    }
    return runRuntimeTraceSchema.parse(JSON.parse(reply.body));
  });

  server.handle(orderUpThreadRunVisualArtifacts, async ({ runId }, { paseo }) => {
    reconciler.attach(paseo);
    const reply = await orderUpGet(
      `/api/v1/paseo/threads/runs/${encodeURIComponent(runId)}/visual-artifacts`,
      { timeoutMs: 15_000, maxBytes: 768 * 1024, env },
    );
    if (reply.status !== 200) {
      throw new Error(extractErrorMessage(reply.body, `Could not read visual browser QA artifacts (HTTP ${reply.status}).`));
    }
    return runVisualArtifactsSchema.parse(JSON.parse(reply.body));
  });

  // Trusted daemon hook: captures verified (owner, server_id, agent_id, workspace_id)
  // for interactive user conversations, signs them with the daemon-shared HMAC key,
  // and injects them into the session env (and agent tools on non-hosted daemons).
  const stopOpenHook = server.addHook(
    "agent.open.before",
    async ({ request }: PluginHookPayload<"agent.open.before">, { paseo }: PluginHookContext) => {
      reconciler.attach(paseo);
      if (request.purpose !== "interactive" || isOrderUpWorkerRequest(request)) {
        if (
          request.env &&
          ("ORDER_UP_ORIGIN_SECRET" in request.env || "ORDER_UP_ORIGIN_SECRET_FILE" in request.env)
        ) {
          const nextEnv: Record<string, string> = { ...request.env };
          delete nextEnv.ORDER_UP_ORIGIN_SECRET;
          delete nextEnv.ORDER_UP_ORIGIN_SECRET_FILE;
          return { ...request, env: nextEnv };
        }
        return;
      }
      const secret = await readOriginSecret(env);
      const identity = await readKitchenIdentity(env);
      const serverId = (await readLocalServerId(paseo, env)) ?? identity.serverId;
      const owner = identity.owner;
      const nextEnv: Record<string, string> = { ...(request.env ?? {}) };
      // Never leak raw origin-signing secret paths or values into spawned agent/MCP environments.
      delete nextEnv.ORDER_UP_ORIGIN_SECRET;
      delete nextEnv.ORDER_UP_ORIGIN_SECRET_FILE;
      if (secret && serverId && owner) {
        const { context, proof } = signOriginPayload(
          {
            owner,
            server_id: serverId,
            agent_id: request.agentId,
            workspace_id: request.workspaceId ?? null,
          },
          secret,
        );
        nextEnv.ORDER_UP_ORIGIN_CONTEXT = context;
        nextEnv.ORDER_UP_ORIGIN_PROOF = proof;
        nextEnv.PASEO_SERVER_ID = serverId;
      }
      const nextTools = enableAgentTools ? [...(request.tools ?? []), ...agentTools] : request.tools;
      const replyGuidance =
        "When an Order Up task started in this conversation is waiting on an owner question, route answers through Order Up's reply action (never enqueue a second task, never treat a reply as merge or release approval). If a plain chat reply could apply to multiple Order Up tasks waiting on input in this conversation, ask the developer which task they are answering first.";
      return {
        ...request,
        env: nextEnv,
        tools: nextTools,
        appendSystemPrompt: [...(request.appendSystemPrompt ?? []), replyGuidance],
      };
    },
  );

  const stopCreateHook = server.addHook("agent.create.after", async (_payload, { paseo }) => {
    reconciler.attach(paseo);
  });

  const stopTurnHook = server.addHook("agent.turn.after", async (_payload, { paseo }) => {
    reconciler.attach(paseo);
    void reconciler.reconcileNow();
  });

  return () => {
    stopOpenHook();
    stopCreateHook();
    stopTurnHook();
    reconciler.close();
  };
}
