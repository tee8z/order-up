// Pure Role Swimlane & Brigade Summary view models (zero React Native / SDK imports).
// Derives real, timestamp-grounded role lanes from observed Order Up attempt steps and
// multi-agent Builder coding units — never guesses % complete, fabricates durations,
// or double-counts ambiguous/out-of-order intervals.

import type { BuilderCodingUnit } from "../shared/builder-board";
import { formatDurationCompact } from "../shared/catchup";
import type { Attempt } from "../shared/workstreams";
import { runStageLabel } from "./board-view";

export type SwimlaneRoleId = "prep" | "coder" | "gate" | "reviewer" | "pass";
export type SwimlaneSpanKind = "work" | "wait" | "terminal";
export type SwimlaneTone = "accent" | "warning" | "danger" | "success" | "muted";

export type SwimlaneSpan = {
  readonly id: string;
  readonly role: SwimlaneRoleId;
  readonly stage: string;
  readonly label: string;
  readonly kind: SwimlaneSpanKind;
  readonly tone: SwimlaneTone;
  readonly startMs: number | null;
  readonly endMs: number | null;
  readonly durationMs: number | null;
  readonly durationText: string | null;
  /** True when the event is instantaneous (zero duration / marker-only, no fabricated bar width). */
  readonly isInstant: boolean;
  /** True proportional offset (0..100) within the attempt's observed [minMs, maxMs] window. */
  readonly startPct: number;
  /** True proportional width (0..100) within the observed window (`0` for instantaneous events). */
  readonly widthPct: number;
  readonly atText: string | null;
};

export type SwimlaneLane = {
  readonly role: SwimlaneRoleId;
  readonly label: string;
  readonly spans: readonly SwimlaneSpan[];
};

export type AttemptSwimlaneModel = {
  readonly lanes: readonly SwimlaneLane[];
  readonly hasTimeline: boolean;
  readonly totalMs: number | null;
  readonly workMs: number;
  readonly waitMs: number;
  readonly stepCount: number;
  readonly handoffCount: number;
  readonly summaryText: string;
};

export type BrigadeRoleGroup = {
  readonly role: string;
  readonly count: number;
  readonly active: boolean;
  readonly needsAttention: boolean;
};

export type BrigadeRoleSummary = {
  readonly activeRole: string | null;
  readonly groups: readonly BrigadeRoleGroup[];
  readonly totalAgents: number;
  readonly multiAgent: boolean;
};

const ROLE_ORDER: readonly SwimlaneRoleId[] = ["prep", "coder", "gate", "reviewer", "pass"];

const ROLE_LABELS: Readonly<Record<SwimlaneRoleId, string>> = {
  prep: "Prep",
  coder: "Coder",
  gate: "Gate",
  reviewer: "Review",
  pass: "Pass",
};

const WAIT_STAGES = new Set<string>([
  "queued",
  "claiming",
  "verification_queued",
  "review_queued",
  "publish_queued",
  "needs_you",
]);

const FAILURE_STAGES = new Set<string>(["failed", "interrupted", "cancelled"]);
const SUCCESS_STAGES = new Set<string>(["merged", "done", "ready", "pr_open"]);

export function classifyStageRole(stage: string): SwimlaneRoleId {
  const s = stage.trim().toLowerCase();
  if (s === "queued" || s === "claiming" || s === "preparing" || s === "shaping" || s === "planning" || s === "recon") {
    return "prep";
  }
  if (s === "coding" || s === "packaging" || s === "implementing" || s === "fixing" || s === "revising") {
    return "coder";
  }
  if (s === "verification_queued" || s === "checking" || s === "verifying" || s === "testing" || s === "building") {
    return "gate";
  }
  if (s === "review_queued" || s === "reviewing" || s === "review" || s === "advisor") {
    return "reviewer";
  }
  return "pass";
}

function classifySpanKind(stage: string): SwimlaneSpanKind {
  const s = stage.trim().toLowerCase();
  if (WAIT_STAGES.has(s)) return "wait";
  if (FAILURE_STAGES.has(s) || SUCCESS_STAGES.has(s) || s === "closed") return "terminal";
  return "work";
}

function classifySpanTone(stage: string, kind: SwimlaneSpanKind, outcome: string, isLast: boolean): SwimlaneTone {
  const s = stage.trim().toLowerCase();
  const out = outcome.trim().toLowerCase();
  if (FAILURE_STAGES.has(s) || (isLast && FAILURE_STAGES.has(out))) return "danger";
  if (s === "needs_you" || s === "publication_attention" || s === "publication_retry") return "warning";
  if (SUCCESS_STAGES.has(s) || (isLast && SUCCESS_STAGES.has(out))) return "success";
  if (kind === "wait") return "muted";
  return "accent";
}

function parseIsoMs(raw: string | null | undefined): number | null {
  if (!raw || typeof raw !== "string") return null;
  const ms = Date.parse(raw);
  return Number.isFinite(ms) && ms > 0 ? ms : null;
}

function formatSpanDuration(ms: number | null): string | null {
  if (ms === null || !Number.isFinite(ms) || ms <= 0) return null;
  if (ms < 60_000) {
    const secs = Math.max(1, Math.round(ms / 1000));
    return `${secs}s`;
  }
  return formatDurationCompact(ms);
}

/**
 * Derives a real-span Role Swimlane model from one Order Up `Attempt`.
 * Preserves true proportional geometry, marks zero-length steps as instantaneous markers,
 * leaves ambiguous/out-of-order intervals uncounted, and returns `null` when steps are empty.
 */
export function buildAttemptSwimlane(
  attempt: Pick<Attempt, "steps" | "started" | "updated" | "outcome">,
): AttemptSwimlaneModel | null {
  const steps = attempt.steps ?? [];
  if (steps.length === 0) return null;

  const parsedStepTimes = steps.map((step) => parseIsoMs(step.at));
  const startedMs = parseIsoMs(attempt.started);
  const updatedMs = parseIsoMs(attempt.updated);

  // Detect missing/invalid or non-monotonic step timestamps: if any step lacks a
  // valid timestamp or recorded steps move backward in time, refuse to fabricate a
  // proportional timeline (otherwise untimed steps would falsely sit at 0%).
  let allTimestampsValid = true;
  let monotonic = true;
  let lastRecordedMs: number | null = null;
  let minMs: number | null = null;
  let maxMs: number | null = null;
  const observe = (ts: number | null) => {
    if (ts === null) return;
    minMs = minMs === null ? ts : Math.min(minMs, ts);
    maxMs = maxMs === null ? ts : Math.max(maxMs, ts);
  };
  for (const ts of parsedStepTimes) {
    if (ts === null) {
      allTimestampsValid = false;
      continue;
    }
    if (lastRecordedMs !== null && ts < lastRecordedMs) {
      monotonic = false;
    }
    lastRecordedMs = ts;
    observe(ts);
  }
  const timelineTrusted = allTimestampsValid && monotonic;
  if (minMs !== null && timelineTrusted) {
    if (startedMs !== null && startedMs <= minMs) observe(startedMs);
    if (updatedMs !== null && updatedMs >= maxMs!) observe(updatedMs);
  }

  const totalMs =
    timelineTrusted && minMs !== null && maxMs !== null && maxMs > minMs ? maxMs - minMs : null;
  const hasTimeline = totalMs !== null && totalMs > 0;

  let workMs = 0;
  let waitMs = 0;
  let handoffCount = 0;
  let prevRole: SwimlaneRoleId | null = null;

  const spansByRole = new Map<SwimlaneRoleId, SwimlaneSpan[]>();

  for (let i = 0; i < steps.length; i += 1) {
    const step = steps[i];
    const role = classifyStageRole(step.stage);
    const kind = classifySpanKind(step.stage);
    const isLast = i === steps.length - 1;
    const tone = classifySpanTone(step.stage, kind, attempt.outcome, isLast);
    if (prevRole !== null && prevRole !== role) {
      handoffCount += 1;
    }
    prevRole = role;

    const startMs = parsedStepTimes[i];
    let endMs: number | null = null;
    if (monotonic && startMs !== null) {
      // Only attribute duration to the immediately adjacent step (or attempt.updated for the final step).
      // Never skip over missing or earlier intermediate timestamps.
      if (i < parsedStepTimes.length - 1) {
        const nextTs = parsedStepTimes[i + 1];
        if (nextTs !== null && nextTs >= startMs) {
          endMs = nextTs;
        }
      } else if (updatedMs !== null && updatedMs >= startMs) {
        endMs = updatedMs;
      }
    }

    const durationMs =
      startMs !== null && endMs !== null && endMs >= startMs ? endMs - startMs : null;
    if (durationMs !== null && durationMs > 0) {
      if (kind === "wait") waitMs += durationMs;
      else if (kind === "work") workMs += durationMs;
    }

    let startPct = 0;
    let widthPct = 0;
    let isInstant = true;
    if (hasTimeline && minMs !== null && totalMs !== null && totalMs > 0 && startMs !== null) {
      startPct = Math.max(0, Math.min(100, ((startMs - minMs) / totalMs) * 100));
      if (endMs !== null && endMs > startMs) {
        const endPct = Math.max(startPct, Math.min(100, ((endMs - minMs) / totalMs) * 100));
        widthPct = Math.max(0, endPct - startPct);
        isInstant = widthPct === 0;
      }
    }

    const span: SwimlaneSpan = {
      id: `${i}:${step.stage}`,
      role,
      stage: step.stage,
      label: runStageLabel(step.stage),
      kind,
      tone,
      startMs,
      endMs,
      durationMs,
      durationText: formatSpanDuration(durationMs),
      isInstant,
      startPct,
      widthPct,
      atText: step.at ?? null,
    };

    const list = spansByRole.get(role) ?? [];
    list.push(span);
    spansByRole.set(role, list);
  }

  const lanes: SwimlaneLane[] = [];
  for (const role of ROLE_ORDER) {
    const spans = spansByRole.get(role);
    if (spans && spans.length > 0) {
      lanes.push({ role, label: ROLE_LABELS[role], spans });
    }
  }

  const summaryParts: string[] = [];
  if (workMs >= 60_000) summaryParts.push(`${formatDurationCompact(workMs)} work`);
  if (waitMs >= 60_000) summaryParts.push(`${formatDurationCompact(waitMs)} queued`);
  summaryParts.push(`${steps.length} ${steps.length === 1 ? "step" : "steps"}`);
  if (handoffCount > 0) {
    summaryParts.push(`${handoffCount} ${handoffCount === 1 ? "handoff" : "handoffs"}`);
  }

  return {
    lanes,
    hasTimeline,
    totalMs,
    workMs,
    waitMs,
    stepCount: steps.length,
    handoffCount,
    summaryText: summaryParts.join(" · "),
  };
}

function normalizeRoleLabel(raw: string | null | undefined): string {
  const trimmed = (raw ?? "").trim();
  if (!trimmed) return "Agent";
  return trimmed.charAt(0).toUpperCase() + trimmed.slice(1);
}

/**
 * Summarizes participating roles on a `BuilderCodingUnit` so multi-agent brigades
 * display a calm collapsed role stack (active role + participating counts) and expand on demand.
 */
export function buildBrigadeSummary(
  unit: Pick<BuilderCodingUnit, "agents">,
): BrigadeRoleSummary {
  const agents = unit.agents ?? [];
  if (agents.length === 0) {
    return { activeRole: null, groups: [], totalAgents: 0, multiAgent: false };
  }

  const activeAgent =
    agents.find((a) => a.status === "running" || a.status === "initializing") ??
    agents.find((a) => a.requiresAttention) ??
    agents[0];
  const activeRole = normalizeRoleLabel(activeAgent?.role);

  const byKey = new Map<string, { role: string; count: number; active: boolean; needsAttention: boolean }>();
  for (const agent of agents) {
    const label = normalizeRoleLabel(agent.role);
    const key = label.toLowerCase();
    const isRunning = agent.status === "running" || agent.status === "initializing";
    const existing = byKey.get(key);
    if (existing) {
      existing.count += 1;
      existing.active = existing.active || isRunning;
      existing.needsAttention = existing.needsAttention || Boolean(agent.requiresAttention);
    } else {
      byKey.set(key, {
        role: label,
        count: 1,
        active: isRunning,
        needsAttention: Boolean(agent.requiresAttention),
      });
    }
  }

  const groups = [...byKey.values()].sort((a, b) => {
    if (a.active !== b.active) return a.active ? -1 : 1;
    if (a.needsAttention !== b.needsAttention) return a.needsAttention ? -1 : 1;
    return a.role.localeCompare(b.role);
  });

  return {
    activeRole,
    groups,
    totalAgents: agents.length,
    multiAgent: agents.length >= 2,
  };
}
