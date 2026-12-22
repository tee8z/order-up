import { defineRpc, defineSubscription } from "@getpaseo/plugin";
import { z } from "zod";
import { normalizeHostAlias, sanitizeExternalUrl } from "./host";

const boardUrl = z
  .string()
  .url()
  .refine((value) => sanitizeExternalUrl(value) !== null, "Expected an http(s) URL without credentials");

const signalEnum = z.enum(["stopped", "decision", "moving", "waiting", "idle"]);
const phaseStateEnum = z.enum(["done", "failed", "stopped", "running", "waiting"]);

export const builderPhase = z.object({
  title: z.string(),
  state: phaseStateEnum,
  queuedMinutes: z.number().nonnegative().nullable().optional(),
  ranMinutes: z.number().nonnegative().nullable().optional(),
});

export const builderWorkUnit = z.object({
  key: z.string(),
  agentIds: z.array(z.string()),
  project: z.string().nullable(),
  title: z.string(),
  place: z.string().nullable(),
  station: z.enum(["coding", "verifying", "queued"]),
  signal: signalEnum,
  gateLane: z.string().nullable(),
  queuePosition: z.number().int().positive().nullable(),
  waitReason: z.string().nullable(),
  minutes: z.number().nonnegative().nullable(),
  issueRef: z.string().nullable(),
});

export const builderGateItem = z.object({
  project: z.string(),
  lane: z.string(),
  priority: z.number().int().default(50),
  budgetGb: z.number().nonnegative().nullable(),
  jobs: z.number().int().nonnegative().nullable(),
  title: z.string(),
  place: z.string().nullable(),
  agentId: z.string().nullable(),
  agentProvider: z.string().nullable().default(null),
  agentModel: z.string().nullable(),
  issueRef: z.string().nullable(),
  signal: signalEnum,
  attentionReason: z.string().nullable(),
  minutes: z.number().nonnegative().nullable(),
  queuedMinutes: z.number().nonnegative().nullable().optional(),
  memoryGb: z.number().nonnegative().nullable(),
  reason: z.string().nullable(),
  displayReason: z.string().nullable(),
  queuePosition: z.number().int().positive().nullable(),
  wasRunning: z.boolean().default(false),
  command: z.string().nullable().default(null),
  caller: z.string().nullable().default(null),
  run: z.string().nullable().default(null),
  phases: z.array(builderPhase).default([]),
});

export const builderLayout = z.discriminatedUnion("mode", [
  z.object({
    mode: z.literal("exclusive"),
    items: z.array(builderGateItem),
  }),
  z.object({
    mode: z.literal("shared"),
    slots: z.array(builderGateItem.nullable()),
    usedGb: z.number().nonnegative(),
    usedJobs: z.number().int().nonnegative(),
    limitGb: z.number().int().nonnegative(),
    limitJobs: z.number().int().nonnegative(),
  }),
]);

export const builderCodingAgent = z.object({
  id: z.string(),
  provider: z.string().nullable().default(null),
  model: z.string().nullable(),
  role: z.string().nullable(),
  status: z.string(),
  requiresAttention: z.boolean().default(false),
  attentionReason: z.string().nullable().default(null),
});

export const builderCodingUnit = z.object({
  key: z.string(),
  project: z.string().nullable(),
  issueRef: z.string().nullable(),
  title: z.string(),
  place: z.string().nullable(),
  signal: signalEnum,
  attentionReason: z.string().nullable(),
  minutes: z.number().nonnegative().nullable(),
  agents: z.array(builderCodingAgent).default([]),
  phases: z.array(builderPhase).default([]),
});

export const builderRecentGate = z.object({
  project: z.string(),
  title: z.string(),
  outcome: z.string(),
  ok: z.boolean(),
  queuedMinutes: z.number().nonnegative().nullable().optional(),
  ranMinutes: z.number().nonnegative().nullable(),
  agoMinutes: z.number().nonnegative(),
  lane: z.string().nullable().default(null),
  agentId: z.string().nullable().default(null),
});

export const builderRepeatFailure = z.object({
  project: z.string(),
  count: z.number().int().positive(),
});

export const builderStaleGate = z.object({
  project: z.string(),
  title: z.string(),
  place: z.string().nullable(),
  agentId: z.string().nullable(),
  minutes: z.number().nonnegative().nullable(),
  owner: z.string().nullable(),
  wasRunning: z.boolean().default(false),
});

export const builderWitnessAlert = z.object({
  kind: z.enum(["thrashing", "hung", "long_turn"]),
  agentId: z.string(),
  title: z.string(),
  project: z.string().nullable(),
  model: z.string().nullable(),
  failStreak: z.number().int().nonnegative(),
  minutes: z.number().nonnegative().nullable(),
  summary: z.string(),
});

const coverage = z.enum(["fresh", "stale", "missing", "unavailable"]);
const count = z.number().int().nonnegative();

const remoteBuilder = z.object({
  // Managed work was dispatched by this kitchen; observed CI is only watched.
  // `total` and the state counters below describe managed work only.
  activity: z.enum(["idle", "observed", "managed"]).default("idle"),
  observed: count.default(0),
  coverage,
  observed_ms: count.nullable(),
  total: count,
  omitted: count,
  offset: count,
  running: count,
  coding: count,
  provisioning: count,
  queued: count,
  degraded: count,
  capacity: z.object({
    coverage,
    observed_ms: count.nullable(),
    scope: z.string().nullable(),
    quota_cpu_millis: count.nullable(),
    used_cpu_millis: count.nullable(),
    quota_mem_mib: count.nullable(),
    used_mem_mib: count.nullable(),
    slots_total: count.nullable(),
    slots_used: count.nullable(),
  }),
  workers: z.array(z.object({
    id: z.string(),
    origin: z.enum(["managed", "observed"]).default("managed"),
    repo: z.string(),
    pod: z.string().nullable(),
    node_name: z.string().nullable(),
    node_total: count,
    node_degraded: count,
    role: z.string(),
    state: z.enum(["queued", "provisioning", "running"]),
    reason: z.string().nullable(),
    observed_ms: count,
    stale: z.boolean(),
  })).max(24),
});

export type RemoteBuilder = z.infer<typeof remoteBuilder>;

// Badges refer to the entire node, including pods on other pages.
export function groupWorkers(page: RemoteBuilder) {
  const groups = new Map<string, RemoteBuilder["workers"]>();
  for (const worker of page.workers) {
    const key = worker.origin === "observed"
      ? "Observed CI"
      : worker.state === "queued" ? "Ticket Rail" : worker.node_name || "Unscheduled / Pending";
    const group = groups.get(key);
    if (group) group.push(worker);
    else groups.set(key, [worker]);
  }
  return Array.from(groups);
}

export const builderSummary = z.object({
  remote: remoteBuilder.optional(),
  detailsOmitted: z.boolean().optional(),
  reachable: z.boolean(),
  errorMessage: z.string().nullable().default(null),
  running: z.number().int().nonnegative(),
  waiting: z.number().int().nonnegative(),
  url: boardUrl.nullable().default(null),
  coding: z.number().int().nonnegative().default(0),
  attention: z.number().int().nonnegative().default(0),
  errors: z.number().int().nonnegative().default(0),
  gateFull: z.boolean().default(false),
  gateBlocked: z.boolean().default(false),
  nextWaitSummary: z.string().nullable().default(null),
  queueOldestMinutes: z.number().nonnegative().nullable().default(null),
  recentMedianWaitMinutes: z.number().nonnegative().nullable().optional(),
  recentMedianRunMinutes: z.number().nonnegative().nullable().optional(),
  poolGb: z.number().nonnegative().default(0),
  poolJobs: z.number().int().nonnegative().default(0),
  memTotalGb: z.number().nonnegative().default(0),
  paseoMemoryGb: z.number().nonnegative().nullable().default(null),
  paseoMemoryMaxGb: z.number().nonnegative().nullable().default(null),
  agentsMemoryGb: z.number().nonnegative().nullable().default(null),
  agentsMemoryMaxGb: z.number().nonnegative().nullable().default(null),
  layout: builderLayout.nullable().default(null),
  waitingGates: z.array(builderGateItem).default([]),
  codingUnits: z.array(builderCodingUnit).default([]),
  recentGates: z.array(builderRecentGate).default([]),
  repeatFailures: z.array(builderRepeatFailure).default([]),
  activeUnits: z.array(builderWorkUnit).default([]),
  staleGates: z.array(builderStaleGate).default([]),
  witnessAlerts: z.array(builderWitnessAlert).default([]),
});

export const orderUpBuilderBoard = defineRpc({
  name: "order-up.builder",
  input: z.object({ offset: count.max(4294967295).optional() }),
  output: builderSummary,
});

export const orderUpBuilderStream = defineSubscription({
  name: "order-up.builder.stream",
  input: z.object({}),
  event: builderSummary,
});

export type BuilderPhase = z.infer<typeof builderPhase>;
export type BuilderWorkUnit = z.infer<typeof builderWorkUnit>;
export type BuilderGateItem = z.infer<typeof builderGateItem>;
export type BuilderLayout = z.infer<typeof builderLayout>;
export type BuilderCodingAgent = z.infer<typeof builderCodingAgent>;
export type BuilderCodingUnit = z.infer<typeof builderCodingUnit>;
export type BuilderRecentGate = z.infer<typeof builderRecentGate>;
export type BuilderRepeatFailure = z.infer<typeof builderRepeatFailure>;
export type BuilderStaleGate = z.infer<typeof builderStaleGate>;
export type BuilderWitnessAlert = z.infer<typeof builderWitnessAlert>;
export type BuilderSummary = z.infer<typeof builderSummary>;

export function orderUpWebUrl(url: string | null | undefined): string | null {
  const safe = sanitizeExternalUrl(url);
  if (!safe) return null;
  const parsed = new URL(safe);
  const stripped = parsed.pathname.replace(/\/builder\/?$/, "/");
  parsed.pathname = stripped.endsWith("/") ? stripped : `${stripped}/`;
  parsed.search = "";
  parsed.hash = "";
  return parsed.toString();
}

type PulseSource = Pick<BuilderSummary, "reachable" | "running" | "waiting"> & {
  remote?: RemoteBuilder;
  coding?: number;
  codingUnits?: readonly Pick<BuilderCodingUnit, "signal">[];
  gateBlocked?: boolean;
  layout?: { mode: "exclusive" | "shared" } | null;
};

/**
 * The builder at a glance: agents writing code, gates running in a slot, and gates
 * queued for a slot. A workstream with a gate up and a second agent still coding
 * counts in both places, because both are happening.
 */
export type BuilderPulse = {
  coding: number;
  gating: number;
  queued: number;
  blocked: boolean;
  exclusive: boolean;
  provisioning?: number;
  other?: number;
};

// The board's coding bench also holds agents that stopped with an error or wait on
// the owner. Those are not coding; the order up row counts them as "at the pass".
export function builderPulse(summary: PulseSource | null | undefined): BuilderPulse | null {
  if (!summary || !summary.reachable) return null;
  if (summary.remote && summary.remote.coverage !== "fresh") return null;
  const held = (summary.codingUnits ?? []).filter(
    (unit) => unit.signal === "stopped" || unit.signal === "decision",
  ).length;
  return {
    coding: Math.max(0, (summary.coding ?? 0) - held),
    gating: summary.running,
    queued: summary.waiting,
    blocked: Boolean(summary.gateBlocked),
    exclusive: summary.layout?.mode === "exclusive",
    ...(summary.remote ? {
      provisioning: summary.remote.provisioning,
      other: Math.max(0, summary.remote.running - summary.remote.coding - summary.running),
    } : {}),
  };
}

/**
 * `2 coding · 1 gating · 3 queued`; coding and gating always show, queued only when
 * a gate waits. Exclusive runs label the gate count `whole`, and a blocked queue
 * carries `⊘` so a stuck head-of-queue stands out at a glance.
 */
export function builderPulseLabel(pulse: BuilderPulse): string {
  if (pulse.coding + pulse.gating + pulse.queued + (pulse.provisioning ?? 0) + (pulse.other ?? 0) === 0) return "idle";
  const gatingWord = pulse.exclusive && pulse.gating > 0 ? "whole" : "gating";
  const parts = [`${pulse.coding} coding`, `${pulse.gating} ${gatingWord}`];
  if (pulse.queued > 0) {
    parts.push(`${pulse.blocked ? "⊘ " : ""}${pulse.queued} queued`);
  }
  if (pulse.provisioning) parts.push(`${pulse.provisioning} provisioning`);
  if (pulse.other) parts.push(`${pulse.other} other running`);
  return parts.join(" · ");
}

/** Spoken label for screen readers (avoids raw symbols like `⊘`). */
export function builderPulseA11y(pulse: BuilderPulse): string {
  if (pulse.coding + pulse.gating + pulse.queued + (pulse.provisioning ?? 0) + (pulse.other ?? 0) === 0) return "Builder idle";
  const gatingPart =
    pulse.exclusive && pulse.gating > 0
      ? `${pulse.gating} whole builder`
      : `${pulse.gating} gating`;
  const parts = [`${pulse.coding} coding`, gatingPart];
  if (pulse.queued > 0) {
    parts.push(`${pulse.queued} queued${pulse.blocked ? ", blocked" : ""}`);
  }
  if (pulse.provisioning) parts.push(`${pulse.provisioning} provisioning`);
  if (pulse.other) parts.push(`${pulse.other} other running`);
  return `Builder: ${parts.join(", ")}`;
}

// The sidebar row is narrow and its Cpu icon already names the builder, so live
// counts drop the "Builder" prefix to keep all three numbers on one line.
// In multi-host sessions, a short host alias keeps each host's footer row distinct.
export function builderRowLabel(
  summary: PulseSource | undefined,
  failed = false,
  hostAlias?: string | null,
): string {
  const alias = normalizeHostAlias(hostAlias);
  const builderPrefix = alias ? `Builder · ${alias}` : "Builder";
  if (failed) return `${builderPrefix}: unreachable`;
  if (!summary) return builderPrefix;
  if (summary.remote && summary.remote.coverage !== "fresh") {
    const watched = summary.remote.observed > 0 ? ` · ${summary.remote.observed} observed` : "";
    return `${builderPrefix}: ${summary.remote.coverage}${watched}`;
  }
  if (summary.remote?.provisioning) {
    const watched = summary.remote.observed > 0 ? ` · ${summary.remote.observed} observed` : "";
    return `${summary.remote.running} running · ${summary.remote.provisioning} provisioning · ${summary.remote.queued} queued${watched}`;
  }
  const pulse = builderPulse(summary);
  if (!pulse) return `${builderPrefix}: unreachable`;
  const label = builderPulseLabel(pulse);
  if (label === "idle") return `${builderPrefix}: idle`;
  return alias ? `${alias} · ${label}` : label;
}
