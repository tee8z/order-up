import { defineRpc, defineSubscription } from "@getpaseo/plugin";
import { z } from "zod";
import { landQueueState, safeHttpsUrl } from "./land-queue";
import { testHealthCounts, testHealthStatus } from "./test-health";
import { verifiedAutonomyReportSchema } from "./autonomy";

// Cover a 25-hour local day plus an hour of slack on both transports.
export const FLEET_TODAY_HOURS = 26;

export const FLEET_ANALYTICS_WINDOWS = ["24h", "7d", "30d", "90d"] as const;
export const fleetAnalyticsWindowSchema = z.enum(FLEET_ANALYTICS_WINDOWS);
export type FleetAnalyticsWindow = z.infer<typeof fleetAnalyticsWindowSchema>;

const fleetDeliveryKindSchema = z.enum(["merged", "deployed", "completed", "attention"]);
const deliveryFilter = z.string().trim().min(1).optional();
// Allow a 366-day viewer-local range crossing a fall-back transition.
const MAX_DELIVERY_WINDOW_MS = (366 * 24 + 1) * 60 * 60 * 1000;

export const fleetDeliveryQuerySchema = z.strictObject({
  from: z.iso.datetime(),
  until: z.iso.datetime(),
  kind: z.enum(["all", ...fleetDeliveryKindSchema.options]).optional(),
  repo: deliveryFilter,
  project: deliveryFilter,
  team: deliveryFilter,
  offset: z.number().int().min(0).max(0xffff_ffff).optional(),
  limit: z.number().int().min(1).max(100).optional(),
}).refine(({ from, until }) => {
  const duration = Date.parse(until) - Date.parse(from);
  return duration > 0 && duration <= MAX_DELIVERY_WINDOW_MS;
}, "Select a delivery range of up to 366 days.");

const deliveryTimestamp = z.iso.datetime({ offset: true });
export const fleetDeliveryItemSchema = z.object({
  kind: fleetDeliveryKindSchema,
  at: deliveryTimestamp,
  repository: z.string(),
  source: z.string(),
  team: z.string().nullable(),
  target_id: z.string().nullable(),
  run_id: z.string().nullable(),
  identifier: z.string().nullable(),
  title: z.string().nullable(),
  pr_url: z.string().nullable(),
  environment: z.string().nullable(),
  revision: z.string().nullable(),
  stage: z.string().nullable(),
  reason: z.enum(["failed", "decision", "aging"]).nullable(),
});

const deliveryCount = z.number().int().nonnegative();
export const fleetDeliverySchema = z.object({
  from: deliveryTimestamp,
  until: deliveryTimestamp,
  observed_at: deliveryTimestamp,
  partial: z.boolean(),
  counts: z.record(fleetDeliveryKindSchema, deliveryCount),
  total: deliveryCount,
  items: z.array(fleetDeliveryItemSchema).max(100),
  repositories: z.array(z.string()),
  teams: z.array(z.string()),
  projects: z.array(z.string()),
});

export type FleetDeliveryKind = z.infer<typeof fleetDeliveryKindSchema>;
export type FleetDeliveryQuery = z.infer<typeof fleetDeliveryQuerySchema>;
export type FleetDeliveryItem = z.infer<typeof fleetDeliveryItemSchema>;
export type FleetDelivery = z.infer<typeof fleetDeliverySchema>;

export const fleetTestHealthEntrySchema = z.object({
  repository: z.string(),
  test_name: z.string(),
  health_status: testHealthStatus,
  pass_count: z.number().int().nonnegative(),
  fail_count: z.number().int().nonnegative(),
  flake_count: z.number().int().nonnegative(),
  hung_count: z.number().int().nonnegative(),
  distinct_heads_failed: z.number().int().nonnegative(),
  last_outcome: z.string(),
  last_observed: z.string(),
  last_head: z.string().nullable().optional(),
  last_url: z.string().nullable().optional(),
  open_flake_issue: z.string().nullable().optional(),
});

export const fleetTestHealthReportSchema = z.object({
  window_days: z.number().int().positive(),
  repository: z.string().nullable().optional(),
  query: z.string().nullable().optional(),
  counts: testHealthCounts,
  tests: z.array(fleetTestHealthEntrySchema).default([]),
});

export const fleetReplicaHealthSchema = z.enum(["healthy", "lagging", "stale", "error"]);
export type FleetReplicaHealth = z.infer<typeof fleetReplicaHealthSchema>;

export const fleetReplicaStatusSchema = z.object({
  dev_id: z.string(),
  owner: z.string().nullable().optional(),
  host_alias: z.string().nullable().optional(),
  last_txid: z.number().int().nonnegative().nullable().optional(),
  last_synced_at: z.string().nullable().optional(),
  lag_secs: z.number().int().nonnegative().nullable().optional(),
  health: fleetReplicaHealthSchema,
  last_error: z.string().nullable().optional(),
  repositories: z.array(z.string()).default([]),
});

export const fleetDigestItemSchema = z.object({
  source: z.string(),
  run_id: z.string(),
  target_id: z.string(),
  repository: z.string().nullable().optional(),
  identifier: z.string(),
  title: z.string(),
  stage: z.string(),
  pr_url: z.string().nullable().optional(),
  created: z.string(),
  updated: z.string(),
  active: z.boolean(),
  needs_you: z.boolean(),
});

export const fleetWindowSummarySchema = z.object({
  total_in_window: z.number().int().nonnegative(),
  started: z.number().int().nonnegative(),
  active: z.number().int().nonnegative(),
  needs_you: z.number().int().nonnegative(),
  pr_open: z.number().int().nonnegative(),
  merged: z.number().int().nonnegative(),
  failed: z.number().int().nonnegative(),
  closed_or_cancelled: z.number().int().nonnegative(),
});

export const fleetActivityDigestSchema = z.object({
  schema_version: z.number().int().positive(),
  host_alias: z.string().nullable().optional(),
  public_url: z.string().nullable().optional(),
  observed_at: z.string(),
  window_hours: z.number().int().positive(),
  sources: z.array(z.string()).default([]),
  active_count: z.number().int().nonnegative(),
  needs_you_count: z.number().int().nonnegative(),
  stage_counts: z.record(z.string(), z.number().int().nonnegative()).default({}),
  window_summary: fleetWindowSummarySchema,
  items: z.array(fleetDigestItemSchema).default([]),
});

export const fleetLandQueueItemSchema = z.object({
  source: z.string(),
  repository: z.string(),
  pr_number: z.number().int().positive(),
  pr_url: z.string(),
  branch: z.string(),
  base_branch: z.string(),
  state: landQueueState,
  batch_id: z.string().nullable().optional(),
  run_id: z.string().nullable().optional(),
  queued_by: z.string(),
  queued_at: z.string(),
  updated_at: z.string(),
});

export const fleetSnapshotSchema = z.object({
  reachable: z.boolean().default(true),
  polling: z.boolean().optional(),
  errorMessage: z.string().nullable().optional(),
  schema_version: z.number().int().positive().default(1),
  observed_at: z.string().default(""),
  window_hours: z.number().int().positive().default(24),
  digest: fleetActivityDigestSchema.nullable().default(null),
  land_queue: z.array(fleetLandQueueItemSchema).default([]),
  test_health: fleetTestHealthReportSchema.nullable().default(null),
  replicas: z.array(fleetReplicaStatusSchema).default([]),
});

export const fleetThroughputSummarySchema = z.object({
  started: z.number().int().nonnegative(),
  verified: z.number().int().nonnegative(),
  pr_opened: z.number().int().nonnegative(),
  merged: z.number().int().nonnegative(),
  failed: z.number().int().nonnegative(),
  active: z.number().int().nonnegative(),
});

export const fleetRepoVelocitySchema = z.object({
  repository: z.string(),
  started: z.number().int().nonnegative(),
  pr_opened: z.number().int().nonnegative(),
  merged: z.number().int().nonnegative(),
  failed: z.number().int().nonnegative(),
  active: z.number().int().nonnegative(),
  developers: z.number().int().nonnegative(),
});

export const fleetDeveloperVelocitySchema = z.object({
  dev_id: z.string(),
  team: z.string().nullable().optional(),
  role: z.string().nullable().optional(),
  started: z.number().int().nonnegative(),
  pr_opened: z.number().int().nonnegative(),
  merged: z.number().int().nonnegative(),
  active: z.number().int().nonnegative(),
});

export const fleetStageCycleTimeSchema = z.object({
  stage: z.string(),
  samples: z.number().int().nonnegative(),
  p50_secs: z.number().nonnegative(),
  p90_secs: z.number().nonnegative(),
});

export const fleetModelMetricsSchema = z.object({
  provider: z.string(),
  model: z.string(),
  sessions: z.number().int().nonnegative(),
  review_rounds: z.number().int().nonnegative(),
  passed_rounds: z.number().int().nonnegative(),
  rework_rounds: z.number().int().nonnegative(),
  pass_rate: z.number().min(0).max(1),
  rework_rate: z.number().min(0).max(1),
});

export const fleetRolloutStatsSchema = z.object({
  repository: z.string(),
  environment: z.string(),
  rollouts: z.number().int().nonnegative(),
  p50_duration_secs: z.number().nonnegative().nullable().optional(),
  p90_duration_secs: z.number().nonnegative().nullable().optional(),
});

export const fleetEvalSummarySchema = z.object({
  total_runs: z.number().int().nonnegative().default(0),
  review_eval_runs: z.number().int().nonnegative().default(0),
  benchmark_runs: z.number().int().nonnegative().default(0),
  completed_runs: z.number().int().nonnegative().default(0),
  failed_runs: z.number().int().nonnegative().default(0),
  running_runs: z.number().int().nonnegative().default(0),
  total_trials: z.number().int().nonnegative().default(0),
  developers: z.number().int().nonnegative().default(0),
  last_run_at: z.string().nullable().optional(),
});

export const fleetModelEvalScoreSchema = z.object({
  provider: z.string(),
  model: z.string(),
  topology: z.string().nullable().optional(),
  developers: z.number().int().nonnegative().default(0),
  eval_runs: z.number().int().nonnegative().default(0),
  review_eval_trials: z.number().int().nonnegative().default(0),
  review_clean_trials: z.number().int().nonnegative().default(0),
  review_defect_trials: z.number().int().nonnegative().default(0),
  false_holds: z.number().int().nonnegative().default(0),
  defects_passed: z.number().int().nonnegative().default(0),
  location_misses: z.number().int().nonnegative().default(0),
  review_errors: z.number().int().nonnegative().default(0),
  false_hold_rate: z.number().min(0).max(1).nullable().optional(),
  defect_catch_rate: z.number().min(0).max(1).nullable().optional(),
  review_avg_elapsed_ms: z.number().int().nonnegative().nullable().optional(),
  benchmark_trials: z.number().int().nonnegative().default(0),
  benchmark_passed: z.number().int().nonnegative().default(0),
  benchmark_pass_rate: z.number().min(0).max(1).nullable().optional(),
  benchmark_avg_elapsed_ms: z.number().int().nonnegative().nullable().optional(),
  total_tokens: z.number().int().nonnegative().default(0),
  advisor_calls: z.number().int().nonnegative().default(0),
  advisor_rescued: z.number().int().nonnegative().default(0),
  last_eval_at: z.string().nullable().optional(),
});

export const fleetEvalRunSummarySchema = z.object({
  dev_id: z.string(),
  id: z.string(),
  kind: z.string(),
  suite_slug: z.string(),
  title: z.string(),
  status: z.string(),
  trigger_source: z.string().default("cli"),
  repository: z.string().nullable().optional(),
  baseline_provider: z.string().nullable().optional(),
  baseline_model: z.string().nullable().optional(),
  challenger_provider: z.string().nullable().optional(),
  challenger_model: z.string().nullable().optional(),
  total_trials: z.number().int().nonnegative().default(0),
  passed_trials: z.number().int().nonnegative().default(0),
  failed_trials: z.number().int().nonnegative().default(0),
  error_trials: z.number().int().nonnegative().default(0),
  false_holds: z.number().int().nonnegative().default(0),
  defects_passed: z.number().int().nonnegative().default(0),
  blocker_misses: z.number().int().nonnegative().default(0),
  total_elapsed_ms: z.number().int().nonnegative().default(0),
  total_tokens: z.number().int().nonnegative().default(0),
  created_at: z.string(),
  finished_at: z.string().nullable().optional(),
});

export const fleetLessonsSummarySchema = z.object({
  total_lessons: z.number().int().nonnegative().default(0),
  unconsolidated_lessons: z.number().int().nonnegative().default(0),
  consolidated_lessons: z.number().int().nonnegative().default(0),
  review_findings: z.number().int().nonnegative().default(0),
  repeat_violations: z.number().int().nonnegative().default(0),
  repeat_rate: z.number().min(0).max(1).default(0),
  review_repeat_violations: z.number().int().nonnegative().default(0),
  review_repeat_rate: z.number().min(0).max(1).default(0),
  deterministic_check_candidates: z.number().int().nonnegative().default(0),
  developers: z.number().int().nonnegative().default(0),
  repositories: z.number().int().nonnegative().default(0),
  by_source_kind: z.record(z.string(), z.number().int().nonnegative()).default({}),
});

export const fleetRepeatRuleStatSchema = z.object({
  repository: z.string(),
  rule_ref: z.string(),
  count: z.number().int().nonnegative(),
  unconsolidated_count: z.number().int().nonnegative().default(0),
  deterministic_candidates: z.number().int().nonnegative().default(0),
  developers: z.number().int().nonnegative().default(0),
  last_seen_at: z.string().nullable().optional(),
});

export const fleetAnalyticsSchema = z.object({
  reachable: z.boolean().default(true),
  errorMessage: z.string().nullable().optional(),
  schema_version: z.number().int().positive().default(1),
  observed_at: z.string().default(""),
  window: fleetAnalyticsWindowSchema.default("24h"),
  window_hours: z.number().int().positive().default(24),
  repository_filter: z.string().nullable().optional(),
  developer_filter: z.string().nullable().optional(),
  throughput: fleetThroughputSummarySchema.default({
    started: 0,
    verified: 0,
    pr_opened: 0,
    merged: 0,
    failed: 0,
    active: 0,
  }),
  by_repository: z.array(fleetRepoVelocitySchema).default([]),
  by_developer: z.array(fleetDeveloperVelocitySchema).default([]),
  cycle_times: z.array(fleetStageCycleTimeSchema).default([]),
  models: z.array(fleetModelMetricsSchema).default([]),
  rollouts: z.array(fleetRolloutStatsSchema).default([]),
  test_health: fleetTestHealthReportSchema.nullable().default(null),
  eval_summary: fleetEvalSummarySchema.default(() => ({
    total_runs: 0,
    review_eval_runs: 0,
    benchmark_runs: 0,
    completed_runs: 0,
    failed_runs: 0,
    running_runs: 0,
    total_trials: 0,
    developers: 0,
    last_run_at: null,
  })),
  model_evals: z.array(fleetModelEvalScoreSchema).default([]),
  recent_eval_runs: z.array(fleetEvalRunSummarySchema).default([]),
  lessons_summary: fleetLessonsSummarySchema.default(() => ({
    total_lessons: 0,
    unconsolidated_lessons: 0,
    consolidated_lessons: 0,
    review_findings: 0,
    repeat_violations: 0,
    repeat_rate: 0,
    review_repeat_violations: 0,
    review_repeat_rate: 0,
    deterministic_check_candidates: 0,
    developers: 0,
    repositories: 0,
    by_source_kind: {},
  })),
  top_repeat_rules: z.array(fleetRepeatRuleStatSchema).default([]),
  autonomy: verifiedAutonomyReportSchema.nullable().optional(),
});

export const orderUpFleetDigest = defineRpc({
  name: "order-up.fleet.digest",
  input: z.object({
    hours: z.number().int().min(1).max(168).optional(),
  }),
  output: fleetSnapshotSchema,
});

export const orderUpFleetDelivery = defineRpc({
  name: "order-up.fleet.delivery",
  input: fleetDeliveryQuerySchema,
  output: fleetDeliverySchema,
});

export const orderUpFleetAnalytics = defineRpc({
  name: "order-up.fleet.analytics",
  input: z.object({
    window: fleetAnalyticsWindowSchema.optional(),
    repo: z.string().optional(),
    dev: z.string().optional(),
  }),
  output: fleetAnalyticsSchema,
});

export const orderUpFleetStream = defineSubscription({
  name: "order-up.fleet.stream",
  input: z.object({}),
  event: fleetSnapshotSchema,
});

export type FleetReplicaStatus = z.infer<typeof fleetReplicaStatusSchema>;
export type FleetDigestItem = z.infer<typeof fleetDigestItemSchema>;
export type FleetLandQueueItem = z.infer<typeof fleetLandQueueItemSchema>;
export type FleetTestHealthEntry = z.infer<typeof fleetTestHealthEntrySchema>;
export type FleetTestHealthReport = z.infer<typeof fleetTestHealthReportSchema>;
export type FleetSnapshot = z.infer<typeof fleetSnapshotSchema>;
export type FleetRepoVelocity = z.infer<typeof fleetRepoVelocitySchema>;
export type FleetDeveloperVelocity = z.infer<typeof fleetDeveloperVelocitySchema>;
export type FleetStageCycleTime = z.infer<typeof fleetStageCycleTimeSchema>;
export type FleetModelMetrics = z.infer<typeof fleetModelMetricsSchema>;
export type FleetRolloutStats = z.infer<typeof fleetRolloutStatsSchema>;
export type FleetEvalSummary = z.infer<typeof fleetEvalSummarySchema>;
export type FleetModelEvalScore = z.infer<typeof fleetModelEvalScoreSchema>;
export type FleetEvalRunSummary = z.infer<typeof fleetEvalRunSummarySchema>;
export type FleetLessonsSummary = z.infer<typeof fleetLessonsSummarySchema>;
export type FleetRepeatRuleStat = z.infer<typeof fleetRepeatRuleStatSchema>;
export type FleetAnalytics = z.infer<typeof fleetAnalyticsSchema>;

export function unhealthyFleetTests(
  report: FleetTestHealthReport | null | undefined,
): FleetTestHealthEntry[] {
  if (!report) return [];
  return report.tests
    .filter((t) => t.health_status === "broken" || t.health_status === "flaky")
    .sort((a, b) => {
      if (a.health_status !== b.health_status) {
        return a.health_status === "broken" ? -1 : 1;
      }
      const aInc = a.fail_count + a.hung_count + a.flake_count;
      const bInc = b.fail_count + b.hung_count + b.flake_count;
      if (aInc !== bInc) return bInc - aInc;
      return a.test_name.localeCompare(b.test_name);
    });
}

export function sortFleetModelEvals(
  rows: readonly FleetModelEvalScore[],
): FleetModelEvalScore[] {
  return [...rows].sort((a, b) => {
    const aTrials = a.review_eval_trials + a.benchmark_trials;
    const bTrials = b.review_eval_trials + b.benchmark_trials;
    if (aTrials !== bTrials) return bTrials - aTrials;
    if (a.developers !== b.developers) return b.developers - a.developers;
    const provCmp = a.provider.localeCompare(b.provider);
    if (provCmp !== 0) return provCmp;
    const modelCmp = a.model.localeCompare(b.model);
    if (modelCmp !== 0) return modelCmp;
    return (a.topology ?? "").localeCompare(b.topology ?? "");
  });
}

export function formatEvalDurationMs(ms: number | null | undefined): string {
  if (ms === null || ms === undefined || !Number.isFinite(ms) || ms < 0) return "—";
  if (ms < 1000) return `${Math.round(ms)}ms`;
  const secs = ms / 1000;
  if (secs < 60) return secs >= 10 ? `${Math.round(secs)}s` : `${secs.toFixed(1)}s`;
  const mins = Math.floor(secs / 60);
  const rem = Math.round(secs - mins * 60);
  return rem > 0 ? `${mins}m ${rem}s` : `${mins}m`;
}

export function formatCompactTokens(tokens: number | null | undefined): string {
  if (tokens === null || tokens === undefined || !Number.isFinite(tokens) || tokens < 0) {
    return "0";
  }
  if (tokens < 1_000) return String(Math.round(tokens));
  if (tokens < 1_000_000) {
    const k = tokens / 1_000;
    return k >= 100 ? `${Math.round(k)}k` : `${k.toFixed(1)}k`;
  }
  const m = tokens / 1_000_000;
  return `${m.toFixed(1)}M`;
}

export function formatTopologyLabel(topology: string | null | undefined): string | null {
  const clean = topology?.trim();
  if (!clean) return null;
  switch (clean) {
    case "single":
      return "single";
    case "coder_advisor":
      return "Line Cook + advisor";
    case "recon_coder":
      return "recon + Line Cook";
    case "recon_coder_advisor":
      return "recon + Line Cook + advisor";
    default:
      return clean.replace(/_/g, " ");
  }
}

export function formatEvalKindLabel(kind: string): string {
  switch (kind.trim().toLowerCase()) {
    case "review_eval":
      return "Sous Chef Eval";
    case "benchmark":
      return "Benchmark";
    default:
      return kind;
  }
}

export function formatCycleDuration(secs: number | null | undefined): string {
  if (secs === null || secs === undefined || !Number.isFinite(secs) || secs < 0) return "—";
  if (secs < 60) return `${Math.round(secs)}s`;
  const mins = secs / 60;
  if (mins < 60) return `${Math.round(mins)}m`;
  const hrs = mins / 60;
  return hrs >= 10 ? `${Math.round(hrs)}h` : `${hrs.toFixed(1)}h`;
}

export function formatLag(secs: number | null | undefined): string {
  if (secs === null || secs === undefined || !Number.isFinite(secs) || secs < 0) return "unknown";
  if (secs < 60) return `${Math.round(secs)}s lag`;
  const mins = Math.round(secs / 60);
  if (mins < 60) return `${mins}m lag`;
  return `${Math.round(mins / 60)}h lag`;
}

export function formatRatePct(rate: number): string {
  if (!Number.isFinite(rate)) return "0%";
  return `${Math.round(Math.max(0, Math.min(1, rate)) * 100)}%`;
}

export function safeFleetPrUrl(raw: string | null | undefined): string | null {
  return safeHttpsUrl(raw);
}
