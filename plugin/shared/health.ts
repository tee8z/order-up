import { defineRpc } from "@getpaseo/plugin";
import { z } from "zod";

export const healthWindowHours = z.union([z.literal(24), z.literal(48), z.literal(168)]);
export type HealthWindowHours = z.infer<typeof healthWindowHours>;

export const waitCauseStat = z.object({
  cause: z.string(),
  admissions: z.number().int().nonnegative(),
  events: z.number().int().nonnegative(),
  totalWaitMinutes: z.number().nonnegative(),
  p90WaitMinutes: z.number().nonnegative().nullable(),
  sharePct: z.number().min(0).max(100),
});

export const timelineSpan = z.object({
  project: z.string(),
  title: z.string(),
  lane: z.string(),
  slot: z.number().int().nonnegative(),
  queuedOffsetMin: z.number().nonnegative(),
  admittedOffsetMin: z.number().nonnegative().nullable(),
  endOffsetMin: z.number().nonnegative(),
  outcome: z.string(),
  agentId: z.string().nullable(),
});

export const agentHealthRow = z.object({
  agentId: z.string(),
  title: z.string(),
  project: z.string().nullable(),
  model: z.string().nullable(),
  provider: z.string().nullable(),
  status: z.string(),
  requiresAttention: z.boolean(),
  attentionReason: z.string().nullable(),
  gates: z.number().int().nonnegative(),
  passed: z.number().int().nonnegative(),
  failed: z.number().int().nonnegative(),
  hung: z.number().int().nonnegative(),
  cancelled: z.number().int().nonnegative(),
  failStreak: z.number().int().nonnegative(),
  stuckReason: z.string().nullable(),
  totalWaitMinutes: z.number().nonnegative(),
  totalRunMinutes: z.number().nonnegative(),
  recentOutcomes: z.array(z.string()),
  lastGateTitle: z.string().nullable(),
  lastActivityMinutes: z.number().nonnegative().nullable(),
});

export const modelHealthRow = z.object({
  model: z.string(),
  provider: z.string().nullable(),
  agents: z.number().int().nonnegative(),
  gates: z.number().int().nonnegative(),
  passed: z.number().int().nonnegative(),
  failed: z.number().int().nonnegative(),
  hung: z.number().int().nonnegative(),
  passRatePct: z.number().min(0).max(100).nullable(),
  avgFailsPerAgent: z.number().nonnegative(),
  totalRunMinutes: z.number().nonnegative(),
  totalWaitMinutes: z.number().nonnegative(),
});

export const projectHealthRow = z.object({
  project: z.string(),
  gates: z.number().int().nonnegative(),
  passed: z.number().int().nonnegative(),
  failed: z.number().int().nonnegative(),
  passRatePct: z.number().min(0).max(100).nullable(),
  exclusiveGates: z.number().int().nonnegative(),
  waitP50Minutes: z.number().nonnegative().nullable(),
  waitP90Minutes: z.number().nonnegative().nullable(),
  runP50Minutes: z.number().nonnegative().nullable(),
  runP90Minutes: z.number().nonnegative().nullable(),
  totalWaitMinutes: z.number().nonnegative(),
  totalRunMinutes: z.number().nonnegative(),
  topSlowJob: z.string().nullable(),
  unmeasuredOffender: z.boolean(),
});

export const ramAdviceStat = z.object({
  project: z.string(),
  gateClass: z.string(),
  gates: z.number().int().nonnegative(),
  meanRequestGib: z.number().nonnegative().nullable(),
  meanPeakGib: z.number().nonnegative().nullable(),
  advice: z.string(),
});

export const builderHealthReport = z.object({
  reachable: z.boolean(),
  errorMessage: z.string().nullable().default(null),
  windowHours: z.number().int().positive(),
  totalGates: z.number().int().nonnegative(),
  passedGates: z.number().int().nonnegative(),
  failedGates: z.number().int().nonnegative(),
  hungGates: z.number().int().nonnegative(),
  cancelledGates: z.number().int().nonnegative(),
  passRatePct: z.number().min(0).max(100).nullable(),
  refireRatePct: z.number().min(0).max(100).nullable(),
  exclusiveGates: z.number().int().nonnegative(),
  sharedGates: z.number().int().nonnegative(),
  backgroundGates: z.number().int().nonnegative(),
  exclusivePct: z.number().min(0).max(100).nullable(),
  totalWaitMinutes: z.number().nonnegative(),
  totalRunMinutes: z.number().nonnegative(),
  flowEfficiencyPct: z.number().min(0).max(100).nullable(),
  waitP50Minutes: z.number().nonnegative().nullable(),
  waitP90Minutes: z.number().nonnegative().nullable(),
  waitMaxMinutes: z.number().nonnegative().nullable(),
  runP50Minutes: z.number().nonnegative().nullable(),
  runP90Minutes: z.number().nonnegative().nullable(),
  runMaxMinutes: z.number().nonnegative().nullable(),
  stuckAgentCount: z.number().int().nonnegative(),
  timelineHours: z.number().int().positive(),
  timeline: z.array(timelineSpan),
  waitCauses: z.array(waitCauseStat),
  agents: z.array(agentHealthRow),
  models: z.array(modelHealthRow),
  projects: z.array(projectHealthRow),
  ramAdvice: z.array(ramAdviceStat).default([]),
});

export type WaitCauseStat = z.infer<typeof waitCauseStat>;
export type TimelineSpan = z.infer<typeof timelineSpan>;
export type AgentHealthRow = z.infer<typeof agentHealthRow>;
export type ModelHealthRow = z.infer<typeof modelHealthRow>;
export type ProjectHealthRow = z.infer<typeof projectHealthRow>;
export type RamAdviceStat = z.infer<typeof ramAdviceStat>;
export type BuilderHealthReport = z.infer<typeof builderHealthReport>;

export const orderUpHealth = defineRpc({
  name: "order-up.health",
  input: z.object({
    hours: healthWindowHours.optional(),
  }),
  output: builderHealthReport,
});

export function formatHealthMinutes(minutes: number | null | undefined): string {
  if (minutes == null || !Number.isFinite(minutes) || minutes < 0) return "—";
  if (minutes < 1) return "<1m";
  if (minutes < 60) return `${Math.round(minutes)}m`;
  const hours = minutes / 60;
  return hours < 10 ? `${hours.toFixed(1)}h` : `${Math.round(hours)}h`;
}

export function formatHealthPct(pct: number | null | undefined): string {
  if (pct == null || !Number.isFinite(pct)) return "—";
  return `${Math.round(pct)}%`;
}
