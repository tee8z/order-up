import {
  builderHealthReport,
  type AgentHealthRow,
  type BuilderHealthReport,
  type HealthWindowHours,
  type ModelHealthRow,
  type ProjectHealthRow,
  type RamAdviceStat,
  type TimelineSpan,
  type WaitCauseStat,
} from "../shared/health";
import { MAX_RESPONSE_BYTES, resolveBoardApi } from "./builder-board";

const FETCH_TIMEOUT_MS = 4000;
const MAX_WAIT_CAUSES = 8;
const MAX_TIMELINE_SPANS = 80;
const MAX_AGENT_ROWS = 20;
const MAX_MODEL_ROWS = 12;
const MAX_PROJECT_ROWS = 16;

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function nonNegInt(value: unknown, fallback = 0): number {
  return typeof value === "number" && Number.isSafeInteger(value) && value >= 0 ? value : fallback;
}

function nonNegNumber(value: unknown): number | null {
  return typeof value === "number" && Number.isFinite(value) && value >= 0 ? value : null;
}

function pctNumber(value: unknown): number | null {
  if (typeof value !== "number" || !Number.isFinite(value)) return null;
  return Math.min(100, Math.max(0, value));
}

function optionalString(value: unknown): string | null {
  return typeof value === "string" && value.trim().length > 0 ? value.trim() : null;
}

function unreachableHealth(
  windowHours: HealthWindowHours,
  errorMessage: string | null = null,
): BuilderHealthReport {
  return {
    reachable: false,
    errorMessage,
    windowHours,
    totalGates: 0,
    passedGates: 0,
    failedGates: 0,
    hungGates: 0,
    cancelledGates: 0,
    passRatePct: null,
    refireRatePct: null,
    exclusiveGates: 0,
    sharedGates: 0,
    backgroundGates: 0,
    exclusivePct: null,
    totalWaitMinutes: 0,
    totalRunMinutes: 0,
    flowEfficiencyPct: null,
    waitP50Minutes: null,
    waitP90Minutes: null,
    waitMaxMinutes: null,
    runP50Minutes: null,
    runP90Minutes: null,
    runMaxMinutes: null,
    stuckAgentCount: 0,
    timelineHours: 2,
    timeline: [],
    waitCauses: [],
    agents: [],
    models: [],
    projects: [],
    ramAdvice: [],
  };
}

/**
 * Derive the loopback `/api/health.json?hours=N` URL from the configured board API URL.
 */
export function resolveHealthApi(
  boardApiUrl: string | null,
  hours: HealthWindowHours = 48,
): string | null {
  if (!boardApiUrl) return null;
  try {
    const parsed = new URL(boardApiUrl);
    if (
      parsed.protocol !== "http:" ||
      (parsed.hostname !== "127.0.0.1" &&
        parsed.hostname !== "localhost" &&
        parsed.hostname !== "[::1]") ||
      parsed.username ||
      parsed.password
    ) {
      return null;
    }
    const basePath = parsed.pathname
      .replace(/\/api\/board\.json\/?$/, "")
      .replace(/\/+$/, "");
    parsed.pathname = `${basePath}/api/health.json`;
    parsed.search = `?hours=${hours}`;
    parsed.hash = "";
    return parsed.toString();
  } catch {
    return null;
  }
}

function parseWaitCauses(raw: unknown): WaitCauseStat[] {
  if (!Array.isArray(raw)) return [];
  const out: WaitCauseStat[] = [];
  for (const item of raw) {
    if (out.length >= MAX_WAIT_CAUSES) break;
    if (!isRecord(item)) continue;
    const cause = optionalString(item.cause);
    if (!cause) continue;
    out.push({
      cause,
      admissions: nonNegInt(item.admissions),
      events: nonNegInt(item.events),
      totalWaitMinutes: nonNegNumber(item.total_wait_minutes) ?? 0,
      p90WaitMinutes: nonNegNumber(item.p90_wait_minutes),
      sharePct: pctNumber(item.share_pct) ?? 0,
    });
  }
  return out;
}

function parseTimeline(raw: unknown): TimelineSpan[] {
  if (!Array.isArray(raw)) return [];
  const out: TimelineSpan[] = [];
  for (const item of raw) {
    if (out.length >= MAX_TIMELINE_SPANS) break;
    if (!isRecord(item)) continue;
    const project = optionalString(item.project) ?? "unknown project";
    const title = optionalString(item.title);
    const queuedOffsetMin = nonNegNumber(item.queued_offset_min);
    const endOffsetMin = nonNegNumber(item.end_offset_min);
    if (!title || queuedOffsetMin === null || endOffsetMin === null) continue;
    out.push({
      project,
      title,
      lane: optionalString(item.lane) ?? "exclusive",
      slot: nonNegInt(item.slot),
      queuedOffsetMin,
      admittedOffsetMin: nonNegNumber(item.admitted_offset_min),
      endOffsetMin: Math.max(queuedOffsetMin, endOffsetMin),
      outcome: optionalString(item.outcome) ?? "ok",
      agentId: optionalString(item.agent_id),
    });
  }
  return out;
}

function parseAgents(raw: unknown): AgentHealthRow[] {
  if (!Array.isArray(raw)) return [];
  const out: AgentHealthRow[] = [];
  for (const item of raw) {
    if (out.length >= MAX_AGENT_ROWS) break;
    if (!isRecord(item)) continue;
    const agentId = optionalString(item.agent_id);
    const title = optionalString(item.title);
    if (!agentId || !title) continue;
    const recentOutcomes: string[] = [];
    if (Array.isArray(item.recent_outcomes)) {
      for (const o of item.recent_outcomes) {
        if (recentOutcomes.length >= 10) break;
        if (typeof o === "string" && o.trim()) recentOutcomes.push(o.trim());
      }
    }
    out.push({
      agentId,
      title,
      project: optionalString(item.project),
      model: optionalString(item.model),
      provider: optionalString(item.provider),
      status: optionalString(item.status) ?? "idle",
      requiresAttention: Boolean(item.requires_attention),
      attentionReason: optionalString(item.attention_reason),
      gates: nonNegInt(item.gates),
      passed: nonNegInt(item.passed),
      failed: nonNegInt(item.failed),
      hung: nonNegInt(item.hung),
      cancelled: nonNegInt(item.cancelled),
      failStreak: nonNegInt(item.fail_streak),
      stuckReason: optionalString(item.stuck_reason),
      totalWaitMinutes: nonNegNumber(item.total_wait_minutes) ?? 0,
      totalRunMinutes: nonNegNumber(item.total_run_minutes) ?? 0,
      recentOutcomes,
      lastGateTitle: optionalString(item.last_gate_title),
      lastActivityMinutes: nonNegNumber(item.last_activity_minutes),
    });
  }
  return out;
}

function parseModels(raw: unknown): ModelHealthRow[] {
  if (!Array.isArray(raw)) return [];
  const out: ModelHealthRow[] = [];
  for (const item of raw) {
    if (out.length >= MAX_MODEL_ROWS) break;
    if (!isRecord(item)) continue;
    const model = optionalString(item.model);
    if (!model) continue;
    out.push({
      model,
      provider: optionalString(item.provider),
      agents: nonNegInt(item.agents),
      gates: nonNegInt(item.gates),
      passed: nonNegInt(item.passed),
      failed: nonNegInt(item.failed),
      hung: nonNegInt(item.hung),
      passRatePct: pctNumber(item.pass_rate_pct),
      avgFailsPerAgent: nonNegNumber(item.avg_fails_per_agent) ?? 0,
      totalRunMinutes: nonNegNumber(item.total_run_minutes) ?? 0,
      totalWaitMinutes: nonNegNumber(item.total_wait_minutes) ?? 0,
    });
  }
  return out;
}

function parseProjects(raw: unknown): ProjectHealthRow[] {
  if (!Array.isArray(raw)) return [];
  const out: ProjectHealthRow[] = [];
  for (const item of raw) {
    if (out.length >= MAX_PROJECT_ROWS) break;
    if (!isRecord(item)) continue;
    const project = optionalString(item.project);
    if (!project) continue;
    out.push({
      project,
      gates: nonNegInt(item.gates),
      passed: nonNegInt(item.passed),
      failed: nonNegInt(item.failed),
      passRatePct: pctNumber(item.pass_rate_pct),
      exclusiveGates: nonNegInt(item.exclusive_gates),
      waitP50Minutes: nonNegNumber(item.wait_p50_minutes),
      waitP90Minutes: nonNegNumber(item.wait_p90_minutes),
      runP50Minutes: nonNegNumber(item.run_p50_minutes),
      runP90Minutes: nonNegNumber(item.run_p90_minutes),
      totalWaitMinutes: nonNegNumber(item.total_wait_minutes) ?? 0,
      totalRunMinutes: nonNegNumber(item.total_run_minutes) ?? 0,
      topSlowJob: optionalString(item.top_slow_job),
      unmeasuredOffender: Boolean(item.unmeasured_offender),
    });
  }
  return out;
}

function parseRamAdvice(rawScheduling: unknown): RamAdviceStat[] {
  if (!isRecord(rawScheduling) || !Array.isArray(rawScheduling.groups)) return [];
  const out: RamAdviceStat[] = [];
  for (const item of rawScheduling.groups) {
    if (out.length >= MAX_PROJECT_ROWS) break;
    if (!isRecord(item)) continue;
    const project = optionalString(item.project);
    const advice = optionalString(item.advice);
    if (!project || !advice) continue;
    out.push({
      project,
      gateClass: optionalString(item.class) ?? "normal",
      gates: nonNegInt(item.gates),
      meanRequestGib: nonNegNumber(item.mean_request_gib),
      meanPeakGib: nonNegNumber(item.mean_peak_gib),
      advice,
    });
  }
  return out;
}

export function parseHealthPayload(
  payload: unknown,
  fallbackWindowHours: HealthWindowHours = 48,
): BuilderHealthReport {
  if (!isRecord(payload)) {
    return unreachableHealth(fallbackWindowHours, "Health endpoint returned an invalid JSON payload.");
  }
  const totalGates = payload.total_gates;
  if (typeof totalGates !== "number" || !Number.isSafeInteger(totalGates) || totalGates < 0) {
    return unreachableHealth(fallbackWindowHours, "Health payload is missing gate totals.");
  }
  return builderHealthReport.parse({
    reachable: true,
    errorMessage: null,
    windowHours: nonNegInt(payload.window_hours, fallbackWindowHours) || fallbackWindowHours,
    totalGates,
    passedGates: nonNegInt(payload.passed_gates),
    failedGates: nonNegInt(payload.failed_gates),
    hungGates: nonNegInt(payload.hung_gates),
    cancelledGates: nonNegInt(payload.cancelled_gates),
    passRatePct: pctNumber(payload.pass_rate_pct),
    refireRatePct: pctNumber(payload.refire_rate_pct),
    exclusiveGates: nonNegInt(payload.exclusive_gates),
    sharedGates: nonNegInt(payload.shared_gates),
    backgroundGates: nonNegInt(payload.background_gates),
    exclusivePct: pctNumber(payload.exclusive_pct),
    totalWaitMinutes: nonNegNumber(payload.total_wait_minutes) ?? 0,
    totalRunMinutes: nonNegNumber(payload.total_run_minutes) ?? 0,
    flowEfficiencyPct: pctNumber(payload.flow_efficiency_pct),
    waitP50Minutes: nonNegNumber(payload.wait_p50_minutes),
    waitP90Minutes: nonNegNumber(payload.wait_p90_minutes),
    waitMaxMinutes: nonNegNumber(payload.wait_max_minutes),
    runP50Minutes: nonNegNumber(payload.run_p50_minutes),
    runP90Minutes: nonNegNumber(payload.run_p90_minutes),
    runMaxMinutes: nonNegNumber(payload.run_max_minutes),
    stuckAgentCount: nonNegInt(payload.stuck_agent_count),
    timelineHours: nonNegInt(payload.timeline_hours, 2) || 2,
    timeline: parseTimeline(payload.timeline),
    waitCauses: parseWaitCauses(payload.wait_causes),
    agents: parseAgents(payload.agents),
    models: parseModels(payload.models),
    projects: parseProjects(payload.projects),
    ramAdvice: parseRamAdvice(payload.scheduling),
  });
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
  return Buffer.concat(chunks).toString("utf8");
}

export async function readBuilderHealth(
  hours: HealthWindowHours = 48,
  env: NodeJS.ProcessEnv = process.env,
): Promise<BuilderHealthReport> {
  const api = resolveHealthApi(resolveBoardApi(env), hours);
  if (!api) {
    return unreachableHealth(hours, "Builder API URL must be an http:// loopback address.");
  }
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), FETCH_TIMEOUT_MS);
  try {
    const response = await fetch(api, {
      method: "GET",
      headers: { accept: "application/json" },
      redirect: "error",
      signal: controller.signal,
    });
    if (!response.ok) {
      await response.body?.cancel().catch(() => {});
      return unreachableHealth(
        hours,
        response.status === 404
          ? "Health diagnostics require an updated order-up-board binary (/api/health.json)."
          : `Health endpoint returned HTTP ${response.status}.`,
      );
    }
    const body = await readBoundedText(response, MAX_RESPONSE_BYTES);
    if (body === null) {
      return unreachableHealth(hours, "Health response exceeded size limit.");
    }
    return parseHealthPayload(JSON.parse(body), hours);
  } catch (err) {
    const detail =
      err instanceof Error && err.name === "AbortError"
        ? "Timed out reading local builder health."
        : err instanceof Error && err.message
          ? err.message
          : "Could not reach local builder health endpoint.";
    return unreachableHealth(hours, detail);
  } finally {
    clearTimeout(timer);
  }
}

export async function builderHealthHandler(input: {
  hours?: HealthWindowHours;
}): Promise<BuilderHealthReport> {
  return readBuilderHealth(input.hours ?? 48);
}
