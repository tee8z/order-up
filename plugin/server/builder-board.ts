import type { PluginSubscriptionContext } from "@getpaseo/plugin/server";
import {
  builderSummary,
  type BuilderCodingAgent,
  type BuilderCodingUnit,
  type BuilderGateItem,
  type BuilderLayout,
  type BuilderPhase,
  type BuilderRecentGate,
  type BuilderRepeatFailure,
  type BuilderStaleGate,
  type BuilderSummary,
  type BuilderWitnessAlert,
  type BuilderWorkUnit,
} from "../shared/builder-board";
import { normalizeWebRootUrl, sanitizeExternalUrl } from "../shared/host";

const DEFAULT_API_URL = "http://127.0.0.1:8740/api/board.json";
const FETCH_TIMEOUT_MS = 2500;
const SSE_CONNECT_TIMEOUT_MS = 5000;
const SSE_RETRY_MS = 1500;
const FALLBACK_POLL_MS = 2000;
const MAX_SSE_BUFFER_CHARS = 2 * 1024 * 1024;
export const MAX_RESPONSE_BYTES = 2 * 1024 * 1024;
const MAX_ACTIVE_UNITS = 64;
const MAX_GATE_ITEMS = 64;
const MAX_RECENT_GATES = 24;
const MAX_STALE_GATES = 32;
const MAX_WITNESS_ALERTS = 12;

const STATIONS = new Set(["coding", "verifying", "queued"]);
const SIGNALS = new Set(["stopped", "decision", "moving", "waiting", "idle"]);
const PHASE_STATES = new Set(["done", "failed", "stopped", "running", "waiting"]);
const WITNESS_KINDS = new Set(["thrashing", "hung", "long_turn"]);
const MAX_PHASES = 16;

function parsePhases(raw: unknown): BuilderPhase[] {
  if (!Array.isArray(raw)) return [];
  const out: BuilderPhase[] = [];
  for (const item of raw) {
    if (out.length >= MAX_PHASES) break;
    if (!isRecord(item)) continue;
    const title = optionalString(item.title);
    const state = typeof item.state === "string" && PHASE_STATES.has(item.state)
      ? (item.state as BuilderPhase["state"])
      : null;
    if (title && state) {
      out.push({
        title,
        state,
        queuedMinutes: nonNegNumber(item.queued_minutes),
        ranMinutes: nonNegNumber(item.ran_minutes),
      });
    }
  }
  return out;
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function nonNegInt(value: unknown, fallback = 0): number {
  return typeof value === "number" && Number.isSafeInteger(value) && value >= 0 ? value : fallback;
}

function safeInt(value: unknown, fallback: number): number {
  return typeof value === "number" && Number.isSafeInteger(value) ? value : fallback;
}

function nonNegNumber(value: unknown): number | null {
  return typeof value === "number" && Number.isFinite(value) && value >= 0 ? value : null;
}

function posInt(value: unknown): number | null {
  return typeof value === "number" && Number.isSafeInteger(value) && value >= 1 ? value : null;
}

function optionalString(value: unknown): string | null {
  return typeof value === "string" && value.trim().length > 0 ? value.trim() : null;
}

function parseSignal(
  value: unknown,
  fallback: BuilderGateItem["signal"],
): BuilderGateItem["signal"] {
  return typeof value === "string" && SIGNALS.has(value)
    ? (value as BuilderGateItem["signal"])
    : fallback;
}

function unreachableSummary(url: string | null, errorMessage: string | null = null): BuilderSummary {
  return {
    reachable: false,
    errorMessage,
    running: 0,
    waiting: 0,
    url,
    coding: 0,
    attention: 0,
    errors: 0,
    gateFull: false,
    gateBlocked: false,
    nextWaitSummary: null,
    queueOldestMinutes: null,
    recentMedianWaitMinutes: null,
    recentMedianRunMinutes: null,
    poolGb: 0,
    poolJobs: 0,
    memTotalGb: 0,
    paseoMemoryGb: null,
    paseoMemoryMaxGb: null,
    agentsMemoryGb: null,
    agentsMemoryMaxGb: null,
    layout: null,
    waitingGates: [],
    codingUnits: [],
    recentGates: [],
    repeatFailures: [],
    activeUnits: [],
    staleGates: [],
    witnessAlerts: [],
  };
}

function parseGateItem(
  raw: unknown,
  fallbackSignal: BuilderGateItem["signal"],
  fallbackQueuePos: number | null = null,
): BuilderGateItem | null {
  if (!isRecord(raw)) return null;
  const project = optionalString(raw.project) ?? "unknown project";
  const title = optionalString(raw.title) ?? optionalString(raw.agent_title);
  if (!title) return null;
  return {
    project,
    lane: optionalString(raw.lane) ?? "exclusive",
    priority: safeInt(raw.priority, 50),
    budgetGb: nonNegNumber(raw.budget_gb),
    jobs: typeof raw.jobs === "number" && Number.isSafeInteger(raw.jobs) && raw.jobs >= 0 ? raw.jobs : null,
    title,
    place: optionalString(raw.place),
    agentId: optionalString(raw.agent),
    agentProvider: optionalString(raw.agent_provider),
    agentModel: optionalString(raw.agent_model),
    issueRef: optionalString(raw.issue_ref),
    signal: parseSignal(raw.signal, fallbackSignal),
    attentionReason: optionalString(raw.attention_reason),
    minutes: nonNegNumber(raw.minutes),
    queuedMinutes: nonNegNumber(raw.queued_minutes),
    memoryGb: nonNegNumber(raw.memory_gb),
    reason: optionalString(raw.reason),
    displayReason: optionalString(raw.display_reason),
    queuePosition: posInt(raw.queue_position) ?? fallbackQueuePos,
    wasRunning: typeof raw.was_running === "boolean" ? raw.was_running : fallbackSignal === "moving",
    command: optionalString(raw.command),
    caller: optionalString(raw.caller),
    run: optionalString(raw.run),
    phases: parsePhases(raw.phases),
  };
}

function parseLayout(raw: unknown): BuilderLayout | null {
  if (!isRecord(raw)) return null;
  if (raw.mode === "exclusive") {
    const items: BuilderGateItem[] = [];
    if (Array.isArray(raw.items)) {
      for (const entry of raw.items) {
        if (items.length >= MAX_GATE_ITEMS) break;
        const parsed = parseGateItem(entry, "moving");
        if (parsed) items.push(parsed);
      }
    }
    return { mode: "exclusive", items };
  }
  if (raw.mode === "shared") {
    const slots: Array<BuilderGateItem | null> = [];
    if (Array.isArray(raw.slots)) {
      for (const entry of raw.slots) {
        if (slots.length >= MAX_GATE_ITEMS) break;
        slots.push(entry === null ? null : parseGateItem(entry, "moving"));
      }
    }
    return {
      mode: "shared",
      slots,
      usedGb: nonNegNumber(raw.used_gb) ?? 0,
      usedJobs: nonNegInt(raw.used_jobs),
      limitGb: nonNegInt(raw.limit_gb),
      limitJobs: nonNegInt(raw.limit_jobs),
    };
  }
  return null;
}

function parseWaitingGates(raw: unknown): BuilderGateItem[] {
  if (!Array.isArray(raw)) return [];
  const out: BuilderGateItem[] = [];
  for (let i = 0; i < raw.length && out.length < MAX_GATE_ITEMS; i += 1) {
    const parsed = parseGateItem(raw[i], "waiting", i + 1);
    if (parsed) out.push(parsed);
  }
  return out;
}

function parseCodingUnits(raw: unknown): BuilderCodingUnit[] {
  if (!Array.isArray(raw)) return [];
  const out: BuilderCodingUnit[] = [];
  for (const item of raw) {
    if (out.length >= MAX_ACTIVE_UNITS) break;
    if (!isRecord(item)) continue;
    const key = optionalString(item.key);
    const title = optionalString(item.title);
    if (!key || !title) continue;
    const agents: BuilderCodingAgent[] = [];
    if (Array.isArray(item.agents)) {
      for (const rawAgent of item.agents) {
        if (!isRecord(rawAgent)) continue;
        const id = optionalString(rawAgent.id);
        if (!id) continue;
        agents.push({
          id,
          provider: optionalString(rawAgent.provider),
          model: optionalString(rawAgent.model) ?? optionalString(rawAgent.provider),
          role: optionalString(rawAgent.role),
          status: optionalString(rawAgent.status) ?? "running",
          requiresAttention: Boolean(rawAgent.requires_attention),
          attentionReason: optionalString(rawAgent.attention_reason),
        });
      }
    }
    out.push({
      key,
      project: optionalString(item.project),
      issueRef: optionalString(item.issue_ref),
      title,
      place: optionalString(item.place),
      signal: parseSignal(item.signal, "moving"),
      attentionReason: optionalString(item.attention_reason),
      minutes: nonNegNumber(item.minutes),
      agents,
      phases: parsePhases(item.phases),
    });
  }
  return out;
}

function parseRecentGates(raw: unknown): BuilderRecentGate[] {
  if (!Array.isArray(raw)) return [];
  const out: BuilderRecentGate[] = [];
  for (const item of raw) {
    if (out.length >= MAX_RECENT_GATES) break;
    if (!isRecord(item)) continue;
    const project = optionalString(item.project) ?? "unknown project";
    const title = optionalString(item.title);
    const outcome = optionalString(item.outcome);
    const agoMinutes = nonNegNumber(item.ago_minutes);
    if (!title || !outcome || agoMinutes === null) continue;
    out.push({
      project,
      title,
      outcome,
      ok: Boolean(item.ok),
      queuedMinutes: nonNegNumber(item.queued_minutes),
      ranMinutes: nonNegNumber(item.ran_minutes),
      agoMinutes,
      lane: optionalString(item.lane),
      agentId: optionalString(item.paseo_agent),
    });
  }
  return out;
}

function parseRepeatFailures(
  raw: unknown,
  recentGates: readonly BuilderRecentGate[],
): BuilderRepeatFailure[] {
  if (Array.isArray(raw)) {
    const out: BuilderRepeatFailure[] = [];
    for (const item of raw) {
      if (!isRecord(item)) continue;
      const project = optionalString(item.project);
      const count = posInt(item.count);
      if (project && count && count >= 2) {
        out.push({ project, count });
      }
    }
    return out;
  }
  const counts = new Map<string, number>();
  for (const gate of recentGates) {
    if (!gate.ok) {
      counts.set(gate.project, (counts.get(gate.project) ?? 0) + 1);
    }
  }
  return [...counts.entries()]
    .filter(([, count]) => count >= 2)
    .sort((a, b) => b[1] - a[1] || a[0].localeCompare(b[0]))
    .map(([project, count]) => ({ project, count }));
}

function parseActiveUnits(raw: unknown): BuilderWorkUnit[] {
  if (!Array.isArray(raw)) return [];
  const out: BuilderWorkUnit[] = [];
  for (const item of raw) {
    if (out.length >= MAX_ACTIVE_UNITS) break;
    if (!isRecord(item)) continue;
    const station = typeof item.station === "string" && STATIONS.has(item.station)
      ? (item.station as BuilderWorkUnit["station"])
      : null;
    if (station !== "verifying" && station !== "queued") continue;
    const key = optionalString(item.key);
    const title = optionalString(item.title);
    if (!key || !title) continue;
    const signal = parseSignal(item.signal, station === "verifying" ? "moving" : "waiting");
    const agentIds: string[] = [];
    if (Array.isArray(item.agents)) {
      for (const agent of item.agents) {
        if (isRecord(agent)) {
          const id = optionalString(agent.id);
          if (id) agentIds.push(id);
        }
      }
    }
    out.push({
      key,
      agentIds,
      project: optionalString(item.project),
      title,
      place: optionalString(item.place),
      station,
      signal,
      gateLane: optionalString(item.gate_lane),
      queuePosition: posInt(item.queue_position),
      waitReason: optionalString(item.wait_reason),
      minutes: nonNegNumber(item.minutes),
      issueRef: optionalString(item.issue_ref),
    });
  }
  return out;
}

function parseStaleGates(raw: unknown): BuilderStaleGate[] {
  if (!Array.isArray(raw)) return [];
  const out: BuilderStaleGate[] = [];
  for (const item of raw) {
    if (out.length >= MAX_STALE_GATES) break;
    if (!isRecord(item)) continue;
    const project = optionalString(item.project) ?? "unknown project";
    const title = optionalString(item.title) ?? optionalString(item.agent_title);
    if (!title) continue;
    out.push({
      project,
      title,
      place: optionalString(item.place),
      agentId: optionalString(item.agent),
      minutes: nonNegNumber(item.minutes),
      owner: optionalString(item.owner),
      wasRunning: typeof item.was_running === "boolean" ? item.was_running : false,
    });
  }
  return out;
}

function parseWitnessAlerts(raw: unknown): BuilderWitnessAlert[] {
  if (!Array.isArray(raw)) return [];
  const out: BuilderWitnessAlert[] = [];
  for (const item of raw) {
    if (out.length >= MAX_WITNESS_ALERTS) break;
    if (!isRecord(item)) continue;
    const kind =
      typeof item.kind === "string" && WITNESS_KINDS.has(item.kind)
        ? (item.kind as BuilderWitnessAlert["kind"])
        : null;
    const agentId = optionalString(item.agent_id);
    const title = optionalString(item.title);
    const summary = optionalString(item.summary);
    if (!kind || !agentId || !title || !summary) continue;
    out.push({
      kind,
      agentId,
      title,
      project: optionalString(item.project),
      model: optionalString(item.model),
      failStreak: nonNegInt(item.fail_streak),
      minutes: nonNegNumber(item.minutes),
      summary,
    });
  }
  return out;
}

function isLoopbackHost(hostname: string): boolean {
  return hostname === "127.0.0.1" || hostname === "localhost" || hostname === "[::1]";
}

export function resolveBoardApi(env: NodeJS.ProcessEnv = process.env): string | null {
  const explicit =
    env.ORDER_UP_BOARD_API?.trim() || env.ORDERUP_BOARD_API?.trim();
  const serverFallback =
    env.ORDER_UP_SERVER_API?.trim() || env.ORDERUP_SERVER_API?.trim();
  const raw =
    explicit ||
    (serverFallback
      ? `${serverFallback.replace(/\/+$/, "")}/builder/api/board.json`
      : DEFAULT_API_URL);
  try {
    const parsed = new URL(raw);
    if (
      parsed.protocol !== "http:" ||
      !isLoopbackHost(parsed.hostname) ||
      parsed.username ||
      parsed.password
    ) {
      return null;
    }
    return parsed.toString();
  } catch {
    return null;
  }
}

export function resolveBoardUrl(env: NodeJS.ProcessEnv = process.env): string | null {
  const explicit = sanitizeExternalUrl(env.ORDER_UP_BOARD_URL ?? env.ORDERUP_BOARD_URL);
  if (explicit) return explicit;
  const webRoot = normalizeWebRootUrl(env.ORDER_UP_URL ?? env.ORDERUP_URL);
  if (webRoot) return `${webRoot}builder/`;
  return null;
}

async function readBoundedText(response: Response, maxBytes: number): Promise<string | null> {
  const contentLength = response.headers.get("content-length");
  if (contentLength !== null) {
    const length = Number(contentLength);
    if (Number.isFinite(length) && length > maxBytes) {
      await response.body?.cancel().catch(() => {});
      return null;
    }
  }
  if (!response.body) return "";
  const reader = response.body.getReader();
  const chunks: Uint8Array[] = [];
  let total = 0;
  try {
    while (true) {
      const { done, value } = await reader.read();
      if (done) break;
      total += value.byteLength;
      if (total > maxBytes) {
        await reader.cancel().catch(() => {});
        return null;
      }
      chunks.push(value);
    }
  } finally {
    reader.releaseLock();
  }
  return Buffer.concat(chunks, total).toString("utf8");
}

export function parseBoardPayload(payload: unknown, url: string | null): BuilderSummary {
  if (!isRecord(payload)) {
    return unreachableSummary(url, "Builder board returned an invalid JSON payload.");
  }
  const running = payload.running_count;
  const waiting = payload.waiting_count;
  if (
    typeof running !== "number" ||
    typeof waiting !== "number" ||
    !Number.isSafeInteger(running) ||
    !Number.isSafeInteger(waiting) ||
    running < 0 ||
    waiting < 0
  ) {
    return unreachableSummary(url, "Builder board payload is missing running/waiting counts.");
  }
  const recentGates = parseRecentGates(payload.recent);
  return builderSummary.parse({
    reachable: true,
    errorMessage: null,
    running,
    waiting,
    url,
    coding: nonNegInt(payload.coding_count),
    attention: nonNegInt(payload.attention_count),
    errors: nonNegInt(payload.error_count),
    gateFull: typeof payload.gate_full === "boolean" ? payload.gate_full : false,
    gateBlocked: typeof payload.gate_blocked === "boolean" ? payload.gate_blocked : false,
    nextWaitSummary: optionalString(payload.next_wait_summary),
    queueOldestMinutes: nonNegNumber(payload.queue_oldest_minutes),
    recentMedianWaitMinutes: nonNegNumber(payload.recent_median_wait_minutes),
    recentMedianRunMinutes: nonNegNumber(payload.recent_median_run_minutes),
    poolGb: nonNegNumber(payload.pool_gb) ?? 0,
    poolJobs: nonNegInt(payload.pool_jobs),
    memTotalGb: nonNegNumber(payload.mem_total_gb) ?? 0,
    paseoMemoryGb: nonNegNumber(payload.paseo_memory_gb),
    paseoMemoryMaxGb: nonNegNumber(payload.paseo_memory_max_gb),
    agentsMemoryGb: nonNegNumber(payload.agents_memory_gb),
    agentsMemoryMaxGb: nonNegNumber(payload.agents_memory_max_gb),
    layout: parseLayout(payload.layout),
    ...(payload.remote ? { remote: payload.remote } : {}),
    ...(payload.details_omitted === true ? { detailsOmitted: true } : {}),
    waitingGates: parseWaitingGates(payload.waiting),
    codingUnits: parseCodingUnits(payload.coding),
    recentGates,
    repeatFailures: parseRepeatFailures(payload.repeat_failures, recentGates),
    activeUnits: parseActiveUnits(payload.work_units),
    staleGates: parseStaleGates(payload.stale),
    witnessAlerts: parseWitnessAlerts(payload.witness_alerts),
  });
}

export async function readBuilderBoard(
  env: NodeJS.ProcessEnv = process.env,
  offset = 0,
): Promise<BuilderSummary> {
  const url = resolveBoardUrl(env);
  const api = resolveBoardApi(env);
  if (!api) {
    return unreachableSummary(url, "Builder API URL must be an http:// loopback address.");
  }
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), FETCH_TIMEOUT_MS);
  try {
    const page = new URL(api);
    if (offset > 0) page.searchParams.set("offset", String(offset));
    const response = await fetch(page, {
      method: "GET",
      headers: { accept: "application/json" },
      redirect: "error",
      signal: controller.signal,
    });
    if (!response.ok) {
      await response.body?.cancel().catch(() => {});
      return unreachableSummary(url, `Builder board returned HTTP ${response.status}.`);
    }
    const body = await readBoundedText(response, MAX_RESPONSE_BYTES);
    if (body === null) {
      return unreachableSummary(url, "Builder board response exceeded size limit.");
    }
    const payload: unknown = JSON.parse(body);
    return parseBoardPayload(payload, url);
  } catch (err) {
    const detail = err instanceof Error && err.name === "AbortError"
      ? "Timed out connecting to local builder board."
      : err instanceof Error && err.message
        ? err.message
        : "Could not reach local builder board.";
    return unreachableSummary(url, detail);
  } finally {
    clearTimeout(timer);
  }
}

export function resolveBoardEventsUrl(apiUrl: string | null): string | null {
  if (!apiUrl) return null;
  try {
    const parsed = new URL(apiUrl);
    if (
      parsed.protocol !== "http:" ||
      !isLoopbackHost(parsed.hostname) ||
      parsed.username ||
      parsed.password
    ) {
      return null;
    }
    if (parsed.pathname.endsWith("/api/board.json")) {
      parsed.pathname = parsed.pathname.slice(0, -"/api/board.json".length) + "/events";
    } else if (parsed.pathname.endsWith("/board.json")) {
      parsed.pathname = parsed.pathname.slice(0, -"/board.json".length) + "/events";
    } else {
      parsed.pathname = "/events";
    }
    parsed.search = "";
    parsed.hash = "";
    return parsed.toString();
  } catch {
    return null;
  }
}

export function resolveBoardJsonEventsUrl(apiUrl: string | null): string | null {
  if (!apiUrl) return null;
  try {
    const parsed = new URL(apiUrl);
    if (
      parsed.protocol !== "http:" ||
      !isLoopbackHost(parsed.hostname) ||
      parsed.username ||
      parsed.password
    ) {
      return null;
    }
    if (parsed.pathname.endsWith("/api/board.json")) {
      parsed.pathname = parsed.pathname.slice(0, -"/api/board.json".length) + "/api/events";
    } else if (parsed.pathname.endsWith("/board.json")) {
      parsed.pathname = parsed.pathname.slice(0, -"/board.json".length) + "/api/events";
    } else {
      parsed.pathname = "/api/events";
    }
    parsed.search = "";
    parsed.hash = "";
    return parsed.toString();
  } catch {
    return null;
  }
}

function parseSseFrame(frame: string): { event: string; data: string; id: string | null } | null {
  let id: string | null = null;
  let eventName = "message";
  const dataLines: string[] = [];
  for (const rawLine of frame.split("\n")) {
    if (!rawLine || rawLine.startsWith(":")) continue;
    const colon = rawLine.indexOf(":");
    const field = colon === -1 ? rawLine : rawLine.slice(0, colon);
    let value = colon === -1 ? "" : rawLine.slice(colon + 1);
    if (value.startsWith(" ")) value = value.slice(1);
    if (field === "id" && /^[a-z0-9._:-]{1,128}$/i.test(value)) {
      id = value;
    } else if (field === "event") {
      eventName = value;
    } else if (field === "data") {
      dataLines.push(value);
    }
  }
  if (dataLines.length === 0) return null;
  return { event: eventName, data: dataLines.join("\n"), id };
}

function waitAbortable(ms: number, signal: AbortSignal): Promise<void> {
  if (signal.aborted) return Promise.resolve();
  return new Promise((resolve) => {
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

// The caller can select a page. Only the daemon selects the endpoint.
export async function builderBoardSummary(input: { offset?: number } = {}): Promise<BuilderSummary> {
  return readBuilderBoard(process.env, input.offset);
}

/**
 * Real-time Paseo subscription backed directly by the builder's structured JSON SSE stream
 * (`/api/events` or `/builder/api/events`), pushing parsed `BuilderSummary` frames directly
 * without extra `/api/board.json` polling requests. Transparently falls back to legacy
 * `/events` + `/api/board.json` if `/api/events` is 404, or to timed loopback reads while
 * reconnecting.
 */
export function startBuilderBoardStream(
  ctx: Pick<PluginSubscriptionContext<BuilderSummary>, "push" | "signal">,
  env: NodeJS.ProcessEnv = process.env,
): void {
  const signal = ctx.signal;
  const boardUrl = resolveBoardUrl(env);
  let lastSerialized = "";
  let cursor: string | null = null;

  async function emitIfChanged(next: BuilderSummary): Promise<void> {
    if (signal.aborted) return;
    const serialized = JSON.stringify(next);
    if (serialized === lastSerialized) return;
    lastSerialized = serialized;
    await ctx.push(next);
  }

  async function pushLatestFromHttp(): Promise<void> {
    if (signal.aborted) return;
    cursor = null;
    const next = await readBuilderBoard(env);
    await emitIfChanged(next);
  }

  async function consumeJsonSse(eventsUrl: string): Promise<"connected" | "not_found" | "error"> {
    const reqController = new AbortController();
    const onAbort = () => reqController.abort();
    signal.addEventListener("abort", onAbort, { once: true });
    const connectTimer = setTimeout(() => reqController.abort(), SSE_CONNECT_TIMEOUT_MS);
    try {
      const response = await fetch(eventsUrl, {
        method: "GET",
        headers: { accept: "text/event-stream", "cache-control": "no-cache", ...(cursor ? { "last-event-id": cursor } : {}) },
        redirect: "error",
        signal: reqController.signal,
      });
      clearTimeout(connectTimer);
      if (response.status === 410 && cursor) {
        await response.body?.cancel().catch(() => {});
        await pushLatestFromHttp();
        return "connected";
      }
      if (response.status === 404 || response.status === 405) {
        await response.body?.cancel().catch(() => {});
        return "not_found";
      }
      if (!response.ok || !response.body) {
        await response.body?.cancel().catch(() => {});
        return "error";
      }
      const reader = response.body.getReader();
      // Count wire bytes per frame, including CRLF and the terminating blank
      // line. Chunks may contain multiple frames or split a UTF-8 codepoint.
      const decoder = new TextDecoder("utf-8", { fatal: true });
      const frame = new Uint8Array(MAX_RESPONSE_BYTES);
      let size = 0;
      let idle = setTimeout(() => reqController.abort(), 45000);
      try {
        while (!signal.aborted) {
          const { done, value } = await reader.read();
          if (done) break;
          clearTimeout(idle);
          idle = setTimeout(() => reqController.abort(), 45000);
          for (const byte of value) {
            if (size === frame.length) return "error";
            frame[size++] = byte;
            if (byte !== 10) continue;
            const previous = size - (frame[size - 2] === 13 ? 3 : 2);
            if (frame[previous] !== 10) continue;
            const raw = decoder.decode(frame.subarray(0, size)).replace(/\r\n/g, "\n");
            size = 0;
            const parsedFrame = parseSseFrame(raw);
            if (!parsedFrame || (parsedFrame.event !== "board" && parsedFrame.event !== "message")) continue;
            const summary = parseBoardPayload(JSON.parse(parsedFrame.data), boardUrl);
            if (!summary.reachable) return "error";
            await emitIfChanged(summary);
            cursor = parsedFrame.id;
          }
        }
        if (size) return "error";
      } finally {
        clearTimeout(idle);
        reqController.abort();
        await reader.cancel().catch(() => {});
        reader.releaseLock();
      }
      return "connected";
    } catch {
      return "error";
    } finally {
      clearTimeout(connectTimer);
      reqController.abort();
      signal.removeEventListener("abort", onAbort);
    }
  }

  async function consumeLegacyFragmentSse(eventsUrl: string): Promise<boolean> {
    const reqController = new AbortController();
    const onAbort = () => reqController.abort();
    signal.addEventListener("abort", onAbort, { once: true });
    const connectTimer = setTimeout(() => reqController.abort(), SSE_CONNECT_TIMEOUT_MS);
    try {
      const response = await fetch(eventsUrl, {
        method: "GET",
        headers: { accept: "text/event-stream", "cache-control": "no-cache" },
        redirect: "error",
        signal: reqController.signal,
      });
      clearTimeout(connectTimer);
      if (!response.ok || !response.body) {
        await response.body?.cancel().catch(() => {});
        return false;
      }
      const reader = response.body.getReader();
      const decoder = new TextDecoder("utf-8");
      let buffer = "";
      let overflowSawData = false;
      try {
        while (!signal.aborted) {
          const { done, value } = await reader.read();
          if (done) break;
          buffer += decoder.decode(value, { stream: true }).replace(/\r\n/g, "\n");
          if (buffer.length > MAX_SSE_BUFFER_CHARS) {
            if (buffer.includes("data:")) overflowSawData = true;
            buffer = buffer.slice(buffer.length - MAX_SSE_BUFFER_CHARS);
          }
          let sepIdx = buffer.indexOf("\n\n");
          let sawEvent = false;
          while (sepIdx !== -1) {
            const frame = buffer.slice(0, sepIdx);
            buffer = buffer.slice(sepIdx + 2);
            if (overflowSawData || frame.includes("data:")) {
              sawEvent = true;
            }
            overflowSawData = false;
            sepIdx = buffer.indexOf("\n\n");
          }
          if (sawEvent) {
            await pushLatestFromHttp();
          }
        }
      } finally {
        reqController.abort();
        await reader.cancel().catch(() => {});
        reader.releaseLock();
      }
      return true;
    } catch {
      return false;
    } finally {
      clearTimeout(connectTimer);
      reqController.abort();
      signal.removeEventListener("abort", onAbort);
    }
  }

  void (async () => {
    try {
      const apiUrl = resolveBoardApi(env);
      const jsonEventsUrl = resolveBoardJsonEventsUrl(apiUrl);
      const legacyEventsUrl = resolveBoardEventsUrl(apiUrl);
      let preferJsonSse = Boolean(jsonEventsUrl);

      while (!signal.aborted) {
        if (preferJsonSse && jsonEventsUrl) {
          const status = await consumeJsonSse(jsonEventsUrl);
          if (signal.aborted) break;
          if (status === "connected") {
            await waitAbortable(SSE_RETRY_MS, signal);
            continue;
          }
          if (status === "not_found") {
            preferJsonSse = false;
            await pushLatestFromHttp();
            continue;
          }
          // Connection error (builder restarting/down): push status, brief fallback, then retry JSON SSE.
          await pushLatestFromHttp();
          for (let i = 0; i < 3 && !signal.aborted; i += 1) {
            await waitAbortable(FALLBACK_POLL_MS, signal);
            await pushLatestFromHttp();
          }
          continue;
        }

        if (legacyEventsUrl) {
          if (!lastSerialized) await pushLatestFromHttp();
          const connected = await consumeLegacyFragmentSse(legacyEventsUrl);
          if (signal.aborted) break;
          if (connected) {
            await waitAbortable(SSE_RETRY_MS, signal);
            await pushLatestFromHttp();
            continue;
          }
        }

        // Fallback poll when SSE endpoints are unavailable, then retry SSE.
        await pushLatestFromHttp();
        for (let i = 0; i < 4 && !signal.aborted; i += 1) {
          await waitAbortable(FALLBACK_POLL_MS, signal);
          await pushLatestFromHttp();
        }
        if (jsonEventsUrl) preferJsonSse = true;
      }
    } catch {
      // Subscription ended or aborted cleanly.
    }
  })();
}

type StreamSubscriber = Pick<PluginSubscriptionContext<BuilderSummary>, "push" | "signal">;

/**
 * Multiplexes many Paseo client subscriptions onto a single upstream SSE connection to the
 * local builder board. Opens lazily when the first subscriber joins, replays the cached
 * latest snapshot immediately to new joiners, and closes cleanly when the last leaves.
 */
export function createBuilderBoardHub(env: NodeJS.ProcessEnv = process.env) {
  const subscribers = new Set<StreamSubscriber>();
  let latest: BuilderSummary | null = null;
  let upstream: AbortController | null = null;

  function ensureUpstream(): void {
    if (upstream) return;
    const controller = new AbortController();
    upstream = controller;
    startBuilderBoardStream(
      {
        signal: controller.signal,
        async push(next: BuilderSummary) {
          latest = next;
          const targets = [...subscribers];
          await Promise.allSettled(
            targets.map((sub) => (sub.signal.aborted ? Promise.resolve() : sub.push(next))),
          );
        },
      },
      env,
    );
  }

  function stopUpstreamIfIdle(): void {
    if (subscribers.size > 0 || !upstream) return;
    upstream.abort();
    upstream = null;
    latest = null;
  }

  return {
    subscribe(ctx: StreamSubscriber): void {
      if (ctx.signal.aborted) return;
      subscribers.add(ctx);
      ctx.signal.addEventListener(
        "abort",
        () => {
          subscribers.delete(ctx);
          stopUpstreamIfIdle();
        },
        { once: true },
      );
      if (latest) {
        void Promise.resolve(ctx.push(latest)).catch(() => {});
      }
      ensureUpstream();
    },
    subscriberCount(): number {
      return subscribers.size;
    },
  };
}

let defaultHub: ReturnType<typeof createBuilderBoardHub> | null = null;

export function builderBoardStream(
  _input: Record<string, never>,
  ctx: PluginSubscriptionContext<BuilderSummary>,
): void {
  if (!defaultHub) {
    defaultHub = createBuilderBoardHub(process.env);
  }
  defaultHub.subscribe(ctx);
}
