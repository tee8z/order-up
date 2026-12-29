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
  runRuntimeTraceSchema,
  runThreadSnapshotSchema,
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

export interface ReconcileAdapter {
  inspectParent(agentId: string): Promise<{ exists: boolean; archived: boolean; turnActive?: boolean }>;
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
  ack(
    runId: string,
    body: {
      card_message_id?: string;
      delivered_event_ids?: string[];
      parent_unavailable?: boolean;
      reason?: string;
    },
  ): Promise<void>;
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
  seen: Set<string>,
) {
  const { run_id: runId, attempt, events, binding } = snapshot;
  const markerId = `run:${runId}:att:${attempt}:pr_resume`;
  const marker = events.find((ev) => ev.event_id === markerId && ev.kind === "pr_resume");
  if (!marker || marker.run_id !== runId || marker.attempt !== attempt) return;
  const pending = events.filter((ev) =>
    ev.run_id === runId && ev.attempt === attempt && !ev.delivered_to_chat &&
    (ev === marker || (ev.kind === "pr_resume_notice" && ev.event_id.startsWith(markerId + ":notice:") &&
      ev.seq > marker.seq && ev.stage === snapshot.stage)),
  );
  if (!pending.length) return;
  const observer = z.object({ observer_agent_id: z.string().uuid() }).safeParse(JSON.parse(marker.payload_json));
  if (!observer.success) return;
  const agentId = observer.data.observer_agent_id;
  if (agentId === binding.conversation_agent_id) return;
  const chat = await adapter.inspectParent(agentId);
  if (!chat.exists || chat.archived || chat.turnActive) return;

  const pr = snapshot.pr_url?.match(/\/pull\/(\d+)$/)?.[1];
  const title = pr ? `PR #${pr} · ${snapshot.identifier}` : snapshot.identifier;
  const common = { runId, title, targetId: snapshot.target_id };
  for (const ev of pending) {
    const id = `order-up-follow:${ev.event_id}`;
    if (!seen.has(id)) {
      const card = ev === marker;
      await adapter.appendTimeline(agentId, {
        type: "plugin", id,
        kind: card ? RUN_CARD_KIND : RUN_NOTICE_KIND,
        version: card ? RUN_CARD_VERSION : RUN_NOTICE_VERSION,
        data: card ? { ...common, identifier: snapshot.identifier, readOnly: true } : {
          ...common, eventId: ev.event_id, seq: ev.seq, attempt, stage: ev.stage,
          kind: ev.stage === "needs_you" ? "needs_input" : ev.stage,
          summary: presentResumedPr(snapshot).headline,
          prUrl: snapshot.pr_url, prIsDraft: snapshot.pr_is_draft,
          checksStatus: snapshot.checks_status, reviewStatus: snapshot.review_status,
        },
      });
      seen.add(id);
    }
  }
  await adapter.ack(runId, { delivered_event_ids: pending.map((ev) => ev.event_id) });
}

/**
 * Pure, testable reconciliation step for one bound run snapshot:
 * - Never revives or redirects if the parent conversation is archived/deleted/inaccessible.
 * - Places ONE card keyed by `order-up-run-card:<runId>`.
 * - Records each `record_in_history && !delivered_to_chat` event ONCE with deterministic ID
 *   `order-up-notice:<eventId>`, ignoring out-of-order or already-delivered events.
 */
export async function reconcileBoundRunSnapshot(
  snapshot: RunThreadSnapshot,
  localServerId: string | null,
  adapter: ReconcileAdapter,
  seenEventsByRun: Map<string, { maxSeq: number; ids: Set<string>; cardPlaced: boolean }>,
  options?: { hostedChatReplies?: boolean },
): Promise<void> {
  const hostedChatReplies = options?.hostedChatReplies ?? isHostedChatRepliesEnabled();
  const { binding } = snapshot;
  if (localServerId && binding.paseo_server_id !== localServerId) return;
  const state = seenEventsByRun.get(snapshot.run_id) ?? {
    maxSeq: 0,
    ids: new Set<string>(),
    cardPlaced: Boolean(binding.card_message_id),
  };
  seenEventsByRun.set(snapshot.run_id, state);
  if (localServerId) {
    try {
      await reconcileResumedPr(snapshot, adapter, state.ids);
    } catch {
      // A failed receipt stays pending and must not block delivery to the original chat.
    }
  }
  if (binding.parent_unavailable) return;

  const needsCard = !binding.card_message_id && !state.cardPlaced;
  const pendingNotices: RunThreadEvent[] = [];
  const retryReceipts: string[] = [];
  for (const ev of snapshot.events) {
    if (!ev.record_in_history || ev.delivered_to_chat) {
      // A later progress event must not advance past a deferred history notice.
      if (pendingNotices.length === 0 && ev.seq > state.maxSeq) state.maxSeq = ev.seq;
      state.ids.add(ev.event_id);
      continue;
    }
    // A skipped question was never delivered. Never retry a receipt for it.
    if (ev.kind === "question" && ev.attempt !== snapshot.attempt) continue;
    if (state.ids.has(ev.event_id)) {
      if (ev.kind === "share_reply" || ev.kind === "question") retryReceipts.push(ev.event_id);
      continue;
    }
    // Feedback is paged by receipt. A later decision can arrive before the
    // next feedback page, so use the stable event ID for these notices.
    if (ev.kind !== "share_reply" && ev.seq <= state.maxSeq) continue;
    pendingNotices.push(ev);
  }
  if (retryReceipts.length) await adapter.ack(snapshot.run_id, { delivered_event_ids: retryReceipts });
  if (!needsCard && pendingNotices.length === 0) return;

  const parent = await adapter.inspectParent(binding.conversation_agent_id);
  if (!parent.exists || parent.archived) {
    const reason = parent.archived
      ? "Originating conversation was archived; retaining result in Order Up and Inbox."
      : "Originating conversation is deleted or inaccessible; retaining result in Order Up and Inbox.";
    await adapter.ack(snapshot.run_id, { parent_unavailable: true, reason });
    return;
  }

  // Paseo folds items before the final assistant reply into the tool summary.
  // The agent.turn.after hook reconciles again, even if the run hasn't changed.
  if (parent.turnActive) return;

  let cardMessageId: string | undefined;
  if (needsCard) {
    const id = `order-up-run-card:${snapshot.run_id}`;
    await adapter.appendTimeline(binding.conversation_agent_id, {
      type: "plugin",
      id,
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
    cardMessageId = id;
  }

  const deliveredIds: string[] = [];
  for (const ev of pendingNotices) {
    let payload: Record<string, unknown> = {};
    try {
      const parsed = JSON.parse(ev.payload_json);
      if (parsed && typeof parsed === "object" && !Array.isArray(parsed)) {
        payload = parsed as Record<string, unknown>;
      }
    } catch {
      // ignore malformed auxiliary payload
    }
    const noticeId = `order-up-notice:${ev.event_id}`;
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
        questionId: typeof payload.question_id === "string" ? payload.question_id : null,
        prUrl: snapshot.pr_url,
        prIsDraft: snapshot.pr_is_draft,
        checksStatus: snapshot.checks_status,
        reviewStatus: snapshot.review_status,
      },
    });
    const wakePrompt = formatAssistantWakePrompt(snapshot, ev, payload, { hostedChatReplies });
    if (wakePrompt && typeof adapter.wakeParent === "function") {
      await adapter.wakeParent(binding.conversation_agent_id, wakePrompt, {
        messageId: `order-up-wake:${ev.event_id}`,
      });
    }
    state.ids.add(ev.event_id);
    if (ev.seq > state.maxSeq) state.maxSeq = ev.seq;
    deliveredIds.push(ev.event_id);
  }

  if (cardMessageId || deliveredIds.length > 0) {
    await adapter.ack(snapshot.run_id, {
      ...(cardMessageId ? { card_message_id: cardMessageId } : {}),
      ...(deliveredIds.length > 0 ? { delivered_event_ids: deliveredIds } : {}),
    });
  }
}

function makePaseoReconcileAdapter(paseo: PaseoApi, env: NodeJS.ProcessEnv = process.env): ReconcileAdapter {
  return {
    async inspectParent(agentId: string) {
      try {
        const ref = paseo.agents.ref(agentId);
        const refreshed = await ref.refresh();
        const agent = refreshed?.agent;
        if (!agent || agent.id !== agentId) return { exists: false, archived: false };
        return {
          exists: true,
          archived: Boolean(agent.archivedAt),
          turnActive: agent.activeTurn === undefined ? agent.status === "running" : agent.activeTurn !== null,
        };
      } catch {
        return { exists: false, archived: false };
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
      if (typeof ref.send !== "function") return;
      await ref.send(prompt, { messageId });
    },
    async ack(runId, body) {
      await orderUpPost(`/api/v1/paseo/threads/runs/${encodeURIComponent(runId)}/ack`, body, {
        timeoutMs: 10_000,
        maxBytes: 16_384,
        env,
      });
    },
  };
}

async function fetchRunSnapshot(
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

/**
 * Background reconciler linking `order-up-server`'s `/api/v1/paseo/threads/events`
 * SSE stream to originating Paseo conversations. Reconnects cleanly after
 * controller or daemon restarts without duplicating cards or notices.
 */
function createThreadReconciler(
  env: NodeJS.ProcessEnv = process.env,
  options?: { hostedChatReplies?: boolean },
) {
  const stop = new AbortController();
  const seenEvents = new Map<string, { maxSeq: number; ids: Set<string>; cardPlaced: boolean }>();
  const hostedChatReplies = options?.hostedChatReplies ?? isHostedChatRepliesEnabled(env);
  let paseo: PaseoApi | null = null;
  let running = false;
  let inFlight: Promise<void> = Promise.resolve();

  const processBatch = (runs: RunThreadSnapshot[]) => {
    inFlight = inFlight
      .then(async () => {
        if (!paseo || stop.signal.aborted) return;
        const localServerId = await readLocalServerId(paseo, env);
        const adapter = makePaseoReconcileAdapter(paseo, env);
        for (const snap of runs) {
          if (stop.signal.aborted) break;
          try {
            await reconcileBoundRunSnapshot(snap, localServerId, adapter, seenEvents, {
              hostedChatReplies,
            });
          } catch {
            // retry on next SSE event or poll
          }
        }
      })
      .catch(() => {});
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
      if (reply.status !== 200) return;
      const parsed = JSON.parse(reply.body) as { runs?: unknown };
      if (!Array.isArray(parsed.runs)) return;
      const valid: RunThreadSnapshot[] = [];
      for (const item of parsed.runs) {
        const res = runThreadSnapshotSchema.safeParse(item);
        if (res.success) valid.push(res.data);
      }
      await processBatch(valid);
    } catch {
      // retry on next reconnect tick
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
