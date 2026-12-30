import { defineRpc } from "@getpaseo/plugin";
import { z } from "zod";
import { agentPreferences, builderWatcherState } from "./contracts";

export const evalKind = z.enum(["review_eval", "benchmark"]);
export type EvalKind = z.infer<typeof evalKind>;

export const evalRunStatus = z.enum(["queued", "running", "completed", "failed", "cancelled"]);
export type EvalRunStatus = z.infer<typeof evalRunStatus>;

export const evalRunRecord = z.object({
  id: z.string(),
  kind: evalKind,
  suite_slug: z.string(),
  title: z.string(),
  status: evalRunStatus,
  trigger_source: z.string(),
  baseline_provider: z.string().nullish(),
  baseline_model: z.string().nullish(),
  challenger_provider: z.string().nullish(),
  challenger_model: z.string().nullish(),
  target_id: z.string().nullish(),
  repository: z.string().nullish(),
  repeats: z.number().int(),
  total_trials: z.number().int(),
  passed_trials: z.number().int(),
  failed_trials: z.number().int(),
  error_trials: z.number().int(),
  false_holds: z.number().int(),
  defects_passed: z.number().int(),
  blocker_misses: z.number().int(),
  total_elapsed_ms: z.number().int(),
  total_tokens: z.number().int(),
  summary_json: z.unknown().default({}),
  error_message: z.string().nullish(),
  created_at: z.string(),
  finished_at: z.string().nullish(),
});
export type EvalRunRecord = z.infer<typeof evalRunRecord>;

const count = z.number().int().nonnegative();
const reliabilityRow = z.object({
  profile_id: z.string(),
  trials_total: count,
  errors_count: count,
  reliability: z.object({
    first_attempt_passes: count,
    retry_passes: count,
    tasks_total: count,
    complete_tasks: count,
    passed_any: count,
    passed_all: count,
    cost_per_pass_usd: z.number().nullish(),
    comparison: z.object({
      baseline: z.string(),
      wins: count,
      ties: count,
      losses: count,
      pass_delta_pp: z.number().nullable(),
      win_interval_95: z.tuple([z.number(), z.number()]).nullish(),
    }).nullish(),
  }),
});

export function benchmarkReliability(summary: unknown) {
  const result = z.object({ summaries: z.array(z.unknown()) }).safeParse(summary);
  if (!result.success) return [];
  return result.data.summaries.flatMap((raw) => {
    const parsed = reliabilityRow.safeParse(raw);
    if (!parsed.success) return [];
    const { profile_id, trials_total, errors_count, reliability: r } = parsed.data;
    const lines = [
      `${r.first_attempt_passes}/${trials_total} passed first try · ${r.retry_passes} passed after retry · ${errors_count} errors`,
      `${r.complete_tasks}/${r.tasks_total} tasks complete`,
    ];
    if (r.cost_per_pass_usd != null) lines[0] += ` · $${r.cost_per_pass_usd.toFixed(4)} reported per pass`;
    if (r.complete_tasks > 0) {
      lines[1] += ` · ${r.passed_any} passed at least once · ${r.passed_all} passed every time`;
    }
    const c = r.comparison;
    if (c) {
      const outcome = c.pass_delta_pp == null ? "no matching complete tasks" :
        `${c.wins} wins, ${c.ties} ties, ${c.losses} losses by task (${c.pass_delta_pp.toFixed(1)} pp pass rate)`;
      lines.push(`vs ${c.baseline} — ${outcome}`);
      if (c.win_interval_95) {
        const bounds = c.win_interval_95.map((value) => (value * 100).toFixed(1));
        lines.push(`95% interval for win share excluding ties ${bounds.join("–")}%`);
      }
    }
    return [{ profile: profile_id, text: lines.join("\n") }];
  });
}

export const evalTrialRecord = z.object({
  id: z.string(),
  eval_run_id: z.string(),
  case_id: z.string(),
  profile_id: z.string(),
  provider: z.string(),
  model: z.string(),
  topology: z.string().nullish(),
  repeat_index: z.number().int(),
  outcome: z.string(),
  passed: z.boolean(),
  false_hold: z.boolean(),
  defect_passed: z.boolean(),
  expected_location_missed: z.boolean().nullish(),
  elapsed_ms: z.number().int(),
  input_tokens: z.number().int(),
  output_tokens: z.number().int(),
  total_tokens: z.number().int(),
  advisor_calls: z.number().int(),
  advisor_rescued: z.boolean(),
  detail_json: z.unknown().default({}),
  created_at: z.string(),
});
export type EvalTrialRecord = z.infer<typeof evalTrialRecord>;

export const evalRunSummary = z.object({
  total_runs: z.number().int().default(0),
  review_eval_runs: z.number().int().default(0),
  benchmark_runs: z.number().int().default(0),
  running_runs: z.number().int().default(0),
  last_run_at: z.string().nullish(),
});
export type EvalRunSummary = z.infer<typeof evalRunSummary>;

export const reviewerEvalExpectedSummary = z.object({
  severity: z.string(),
  first_line: z.number().int(),
  last_line: z.number().int(),
  summary: z.string(),
});

export const reviewerEvalCaseSummary = z.object({
  id: z.string(),
  kind: z.string(),
  task: z.string(),
  path: z.string(),
  expected: reviewerEvalExpectedSummary.nullish(),
});
export type ReviewerEvalCaseSummary = z.infer<typeof reviewerEvalCaseSummary>;

export const reviewerEvalCatalog = z.object({
  suite_slug: z.string(),
  version: z.number().int(),
  name: z.string(),
  description: z.string(),
  clean_cases: z.number().int(),
  defect_cases: z.number().int(),
  cases: z.array(reviewerEvalCaseSummary).default([]),
});
export type ReviewerEvalCatalog = z.infer<typeof reviewerEvalCatalog>;

export const benchmarkTaskCatalogEntry = z.object({
  slug: z.string(),
  title: z.string(),
  base_sha: z.string(),
  prompt_summary: z.string(),
  tags: z.array(z.string()).default([]),
});
export type BenchmarkTaskCatalogEntry = z.infer<typeof benchmarkTaskCatalogEntry>;

export const benchmarkProfileCatalogEntry = z.object({
  id: z.string(),
  description: z.string(),
  topology: z.string(),
  coder_provider: z.string(),
  coder_model: z.string(),
  advisor_provider: z.string().nullish(),
  advisor_model: z.string().nullish(),
  recon_provider: z.string().nullish(),
  recon_model: z.string().nullish(),
  prompt_version: z.string(),
});
export type BenchmarkProfileCatalogEntry = z.infer<typeof benchmarkProfileCatalogEntry>;

export const benchmarkSuiteCatalogEntry = z.object({
  slug: z.string(),
  name: z.string(),
  description: z.string(),
  default_target: z.string().nullish(),
  default_repository: z.string().nullish(),
  tasks: z.array(benchmarkTaskCatalogEntry).default([]),
  profiles: z.array(benchmarkProfileCatalogEntry).default([]),
});
export type BenchmarkSuiteCatalogEntry = z.infer<typeof benchmarkSuiteCatalogEntry>;

export const evalCatalogResult = z.object({
  reachable: z.boolean(),
  errorMessage: z.string().nullable().default(null),
  reviewer_eval: reviewerEvalCatalog.nullable().default(null),
  benchmark_suites: z.array(benchmarkSuiteCatalogEntry).default([]),
});
export type EvalCatalogResult = z.infer<typeof evalCatalogResult>;

export const evalRunsResult = z.object({
  reachable: z.boolean(),
  errorMessage: z.string().nullable().default(null),
  summary: evalRunSummary,
  runs: z.array(evalRunRecord).default([]),
});
export type EvalRunsResult = z.infer<typeof evalRunsResult>;

export const evalRunDetailResult = z.object({
  reachable: z.boolean(),
  errorMessage: z.string().nullable().default(null),
  run: evalRunRecord.nullable().default(null),
  trials: z.array(evalTrialRecord).default([]),
});
export type EvalRunDetailResult = z.infer<typeof evalRunDetailResult>;

export const launchEvalResult = z.object({
  ok: z.boolean(),
  errorMessage: z.string().nullable().default(null),
  run: evalRunRecord.nullable().default(null),
});
export type LaunchEvalResult = z.infer<typeof launchEvalResult>;

export const modelReviewEvalScore = z.object({
  eval_run_id: z.string(),
  at: z.string(),
  role: z.string(),
  trials: z.number().int(),
  clean_reviews: z.number().int(),
  defect_reviews: z.number().int(),
  false_holds: z.number().int(),
  defects_passed: z.number().int(),
  location_misses: z.number().int(),
  errors: z.number().int(),
  avg_elapsed_ms: z.number().int(),
});
export type ModelReviewEvalScore = z.infer<typeof modelReviewEvalScore>;

export const modelBenchmarkScore = z.object({
  eval_run_id: z.string(),
  at: z.string(),
  suite_slug: z.string(),
  profile_id: z.string(),
  topology: z.string().nullish(),
  trials: z.number().int(),
  passed: z.number().int(),
  pass_rate_pct: z.number(),
  avg_elapsed_ms: z.number().int(),
  total_tokens: z.number().int(),
  advisor_calls: z.number().int(),
  advisor_rescued: z.number().int(),
});
export type ModelBenchmarkScore = z.infer<typeof modelBenchmarkScore>;

export const modelPerformanceRow = z.object({
  provider: z.string(),
  model: z.string(),
  coding_runs: z.number().int().default(0),
  coding_verified: z.number().int().default(0),
  coding_failed: z.number().int().default(0),
  coding_pass_rate_pct: z.number().nullish(),
  review_rounds: z.number().int().default(0),
  review_passed: z.number().int().default(0),
  review_held: z.number().int().default(0),
  review_pass_rate_pct: z.number().nullish(),
  advisor_rounds: z.number().int().default(0),
  advisor_succeeded: z.number().int().default(0),
  advisor_rescued_runs: z.number().int().default(0),
  advisor_rescue_rate_pct: z.number().nullish(),
  recon_rounds: z.number().int().default(0),
  recon_succeeded: z.number().int().default(0),
  gate_agents: z.number().int().default(0),
  gates: z.number().int().default(0),
  gate_pass_rate_pct: z.number().nullish(),
  avg_fails_per_agent: z.number().nullish(),
  hung_gates: z.number().int().default(0),
  gate_run_minutes: z.number().default(0),
  gate_wait_minutes: z.number().default(0),
  latest_review_eval: modelReviewEvalScore.nullish(),
  latest_benchmark: modelBenchmarkScore.nullish(),
  benchmark_profiles: z.array(modelBenchmarkScore).default([]),
});
export type ModelPerformanceRow = z.infer<typeof modelPerformanceRow>;

export const advisorCheckpointCount = z.object({
  checkpoint: z.string(),
  total: z.number().int(),
  succeeded: z.number().int(),
});

export const advisorPerformanceSummary = z.object({
  total_rounds: z.number().int().default(0),
  succeeded_rounds: z.number().int().default(0),
  error_rounds: z.number().int().default(0),
  consulted_runs: z.number().int().default(0),
  rescued_runs: z.number().int().default(0),
  rescue_rate_pct: z.number().nullish(),
  by_checkpoint: z.array(advisorCheckpointCount).default([]),
});
export type AdvisorPerformanceSummary = z.infer<typeof advisorPerformanceSummary>;

export const modelsPerformanceResult = z.object({
  reachable: z.boolean(),
  errorMessage: z.string().nullable().default(null),
  window_days: z.number().int().default(14),
  gate_window_hours: z.number().int().default(48),
  observed_at: z.string().nullable().default(null),
  eval_summary: evalRunSummary,
  advisor_summary: advisorPerformanceSummary,
  models: z.array(modelPerformanceRow).default([]),
});
export type ModelsPerformanceResult = z.infer<typeof modelsPerformanceResult>;

export const skillConsolidateSummary = z.object({
  unconsolidated_lessons: z.number().int().default(0),
  repeat_violations: z.number().int().default(0),
  deterministic_candidates: z.number().int().default(0),
  latest_run_id: z.string().nullish(),
  latest_run_stage: z.string().nullish(),
  latest_run_target: z.string().nullish(),
  latest_run_updated: z.string().nullish(),
  latest_run_pr_url: z.string().nullish(),
});
export type SkillConsolidateSummary = z.infer<typeof skillConsolidateSummary>;

export const scheduleConfig = z.object({
  enabled: z.boolean().default(false),
  hour: z.number().int().min(0).max(23).default(9),
  minute: z.number().int().min(0).max(59).default(0),
  timezone: z.string().default("America/New_York"),
  last: z.string().nullish(),
});
export type ScheduleConfig = z.infer<typeof scheduleConfig>;

export const scheduleSnapshotResult = z.object({
  reachable: z.boolean(),
  errorMessage: z.string().nullable().default(null),
  // Why `reachable` is false: the server could not be reached, or it answered with a
  // payload that does not match this contract. Neither is a permission decision.
  errorKind: z.enum(["unreachable", "invalid_payload"]).nullable().default(null),
  observed_at: z.string().nullable().default(null),
  read_only: z.boolean().default(true),
  controller_live: z.boolean().default(false),
  worker_ready: z.boolean().nullable().default(null),
  health_message: z.string().default(""),
  schedule: scheduleConfig.nullable().default(null),
  builder_watcher: builderWatcherState.nullable().default(null),
  // Set when only the optional `builder_watcher` section was unusable; the rest of the
  // snapshot (and its access decision) is still valid.
  builder_watcher_error: z.string().nullable().default(null),
  skill_consolidate: skillConsolidateSummary,
});
export type ScheduleSnapshotResult = z.infer<typeof scheduleSnapshotResult>;

export type ScheduleAccessReason =
  | "loading"
  | "unreachable"
  | "invalid_payload"
  | "read_only"
  | "controller_offline";

export interface ScheduleAccess {
  canMutate: boolean;
  reason: ScheduleAccessReason | null;
  label: string;
  detail: string | null;
}

/**
 * The single write-access decision for Ops views. Mutation is allowed only when the
 * snapshot was reachable and valid, the server is not read-only, and the controller is
 * live; every other state names its own reason instead of a generic "Read-only".
 */
export function scheduleAccess(data: ScheduleSnapshotResult | null | undefined): ScheduleAccess {
  if (!data) {
    return { canMutate: false, reason: "loading", label: "Checking access…", detail: null };
  }
  if (!data.reachable) {
    if (data.errorKind === "invalid_payload") {
      return {
        canMutate: false,
        reason: "invalid_payload",
        label: "Schedule unreadable — view only",
        detail: data.errorMessage,
      };
    }
    return {
      canMutate: false,
      reason: "unreachable",
      label: "Server unreachable — view only",
      detail: data.errorMessage,
    };
  }
  if (data.read_only !== false) {
    return { canMutate: false, reason: "read_only", label: "Read-only server", detail: null };
  }
  if (data.controller_live !== true) {
    return {
      canMutate: false,
      reason: "controller_offline",
      label: "Head Chef offline — view only",
      detail: data.health_message || null,
    };
  }
  return { canMutate: true, reason: null, label: "Head Chef live", detail: null };
}

export const fastRunSummary = z.object({
  fixRound: z.number().int().optional(), canRetry: z.boolean().optional(),
  attemptLabel: z.string().optional(),
  id: z.string(),
  issue_id: z.number().int(),
  identifier: z.string(),
  title: z.string(),
  target_id: z.string(),
  stage: z.string(),
  attempt: z.number().int(),
  active: z.boolean(),
  created: z.string(),
  updated: z.string(),
  head: z.string().nullish(),
  agent_id: z.string().nullish(),
  summary: z.string().nullish(),
  pr_url: z.string().nullish(),
  order_id: z.string().nullish(),
  task_kind: z.string().nullish(),
  coder_provider: z.string().nullish(),
  coder_model: z.string().nullish(),
  reviewer_provider: z.string().nullish(),
  reviewer_model: z.string().nullish(),
  advisor_rounds: z.number().int().default(0),
  recon_rounds: z.number().int().default(0),
  lessons_count: z.number().int().default(0),
});
export type FastRunSummary = z.infer<typeof fastRunSummary>;

export const fastRunsResult = z.object({
  reachable: z.boolean(),
  errorMessage: z.string().nullable().default(null),
  observed_at: z.string().nullable().default(null),
  total_runs: z.number().int().default(0),
  active_runs: z.number().int().default(0),
  runs: z.array(fastRunSummary).default([]),
});
export type FastRunsResult = z.infer<typeof fastRunsResult>;

export const providerHostMode = z.enum(["local_builder", "ghost_kitchen_remote"]);
export type ProviderHostMode = z.infer<typeof providerHostMode>;

export const credentialOwner = z.enum(["operator", "isolated_cook", "hosted_runner"]);
export type CredentialOwner = z.infer<typeof credentialOwner>;

export const connectionUse = z.enum([
  "autonomous_coding",
  "interactive_sessions",
  "usage_reporting",
]);
export type ConnectionUse = z.infer<typeof connectionUse>;

export const authMechanismKind = z.enum([
  "device_code",
  "browser_callback",
  "authorize_code_paste",
  "api_key",
  "setup_token",
  "unsupported",
]);
export type AuthMechanismKind = z.infer<typeof authMechanismKind>;

export const installState = z.discriminatedUnion("state", [
  z.object({ state: z.literal("missing"), hint: z.string() }),
  z.object({
    state: z.literal("ready"),
    adapter_version: z.string().nullish(),
    native_version: z.string().nullish(),
  }),
  z.object({
    state: z.literal("incompatible_version"),
    detected: z.string(),
    required: z.string(),
    action: z.string(),
  }),
]);
export type InstallState = z.infer<typeof installState>;

export const authState = z.discriminatedUnion("state", [
  z.object({ state: z.literal("missing") }),
  z.object({
    state: z.literal("awaiting_user"),
    session_id: z.string(),
    mechanism: authMechanismKind,
  }),
  z.object({
    state: z.literal("connected"),
    account_label: z.string().nullish(),
    auth_method: z.string().nullish(),
  }),
  z.object({ state: z.literal("locked"), unlock_hint: z.string() }),
  z.object({ state: z.literal("expired"), reason: z.string() }),
]);
export type AuthState = z.infer<typeof authState>;

export const verificationFailureCategory = z.enum([
  "auth_expired",
  "quota_exhausted",
  "model_unavailable",
  "proxy_outage",
  "incompatible_client",
  "sandbox_config_error",
  "probe_timeout",
  "other",
]);
export type VerificationFailureCategory = z.infer<typeof verificationFailureCategory>;

export const verificationFailure = z.object({
  failed_at: z.string(),
  credential_saved: z.boolean(),
  category: verificationFailureCategory,
  message: z.string(),
});
export type VerificationFailure = z.infer<typeof verificationFailure>;

export const verificationState = z.discriminatedUnion("state", [
  z.object({ state: z.literal("never_checked") }),
  z.object({ state: z.literal("running"), started_at: z.string() }),
  z.object({
    state: z.literal("passed"),
    verified_at: z.string(),
    model: z.string().nullish(),
  }),
  verificationFailure.extend({ state: z.literal("failed") }),
]);
export type VerificationState = z.infer<typeof verificationState>;

export const billingScope = z.enum([
  "subscription",
  "api_key_limit",
  "prepaid_credits",
  "rate_limit",
  "estimated_spend",
  "unknown",
]);
export type BillingScope = z.infer<typeof billingScope>;

export const billingEvidence = z.discriminatedUnion("kind", [
  z.object({ kind: z.literal("verified_provider_identity"), provider_account_id: z.string() }),
  z.object({ kind: z.literal("key_scoped") }),
  z.object({ kind: z.literal("estimated_local") }),
  z.object({ kind: z.literal("unknown") }),
]);
export type BillingEvidence = z.infer<typeof billingEvidence>;

export const usageTone = z.enum(["default", "ok", "warning", "danger"]);
export type UsageTone = z.infer<typeof usageTone>;

export const usageWindow = z.object({
  id: z.string(),
  label: z.string(),
  short_label: z.string().nullish(),
  used_pct: z.number().nullish(),
  remaining_pct: z.number().nullish(),
  resets_at: z.string().nullish(),
  duration_seconds: z.number().int().nonnegative().nullish(),
  summary: z.boolean().default(false),
  tone: usageTone.default("default"),
});
export type UsageWindow = z.infer<typeof usageWindow>;

export const usageBalance = z.object({
  id: z.string(),
  label: z.string(),
  unit: z.string(),
  used: z.number().nullish(),
  remaining: z.number().nullish(),
  limit: z.number().nullish(),
  resets_at: z.string().nullish(),
  tone: usageTone.default("default"),
});
export type UsageBalance = z.infer<typeof usageBalance>;

export const usageDetail = z.object({
  id: z.string(),
  label: z.string(),
  value: z.string(),
});
export type UsageDetail = z.infer<typeof usageDetail>;

export const accountUsageReport = z.object({
  report_id: z.string(),
  source_id: z.string(),
  source_label: z.string(),
  provider: z.string().nullish(),
  account_label: z.string().nullish(),
  plan_label: z.string().nullish(),
  billing_scope: billingScope,
  billing_evidence: billingEvidence,
  observed_at: z.string().nullish(),
  fetched_at: z.string().nullish(),
  successful_at: z.string().nullish(),
  windows: z.array(usageWindow).default([]),
  balances: z.array(usageBalance).default([]),
  details: z.array(usageDetail).default([]),
  is_stale: z.boolean().default(false),
});
export type AccountUsageReport = z.infer<typeof accountUsageReport>;

export const usageState = z.discriminatedUnion("state", [
  z.object({ state: z.literal("unsupported"), reason: z.string().nullish() }),
  z.object({ state: z.literal("needs_authorization"), reason: z.string() }),
  z.object({ state: z.literal("insufficient_scope"), detail: z.string() }),
  z.object({
    state: z.literal("rate_limited"),
    retry_at: z.string().nullish(),
    cached: accountUsageReport.nullish(),
  }),
  accountUsageReport.extend({ state: z.literal("fresh") }),
  z.object({
    state: z.literal("stale"),
    report: accountUsageReport,
    reason: z.string(),
  }),
  z.object({ state: z.literal("unavailable"), reason: z.string() }),
]);
export type UsageState = z.infer<typeof usageState>;

export const enrollmentState = z.discriminatedUnion("state", [
  z.object({ state: z.literal("disabled") }),
  z.object({ state: z.literal("awaiting_deployment"), pending_change: z.string().nullish() }),
  z.object({ state: z.literal("enabled"), roles: z.array(z.string()).default([]) }),
]);
export type EnrollmentState = z.infer<typeof enrollmentState>;

export const nextProviderAction = z.enum([
  "none",
  "connect",
  "connect_usage",
  "verify_coding",
  "retry_verification",
  "reconnect",
  "unlock",
  "refresh_usage",
  "enable_for_jobs",
  "manage_in_ghost_kitchen",
  "upgrade_client",
]);
export type NextProviderAction = z.infer<typeof nextProviderAction>;

export const providerConnectionSnapshot = z.object({
  provider_id: z.string(),
  display_name: z.string(),
  adapter: z.string().nullish(),
  family: z.string().nullish(),
  owner: credentialOwner,
  host_mode: providerHostMode,
  supported_uses: z.array(connectionUse).default([]),
  install: installState,
  auth: authState,
  verification: verificationState,
  usage: usageState,
  enrollment: enrollmentState,
  last_observed_at: z.string(),
  next_action: nextProviderAction,
  replacement_behavior: z
    .discriminatedUnion("mode", [
      z.object({
        mode: z.literal("staged_verified_before_activate"),
        broker_name: z.string(),
      }),
      z.object({
        mode: z.literal("in_place_replacement_required"),
        disclosure: z.string(),
      }),
    ])
    .nullish(),
});
export type ProviderConnectionSnapshot = z.infer<typeof providerConnectionSnapshot>;

const onboardingSessionMetaFields = {
  session_id: z.string(),
  operator: z.string(),
  provider_id: z.string(),
  owner: credentialOwner,
  uses: z.array(connectionUse),
  mechanism: authMechanismKind,
  created_at: z.number().int(),
  expires_at: z.number().int(),
  updated_at: z.number().int(),
};

export const persistedOnboardingSession = z.discriminatedUnion("state", [
  z.object({ state: z.literal("starting"), ...onboardingSessionMetaFields }),
  z.object({ state: z.literal("awaiting_user"), ...onboardingSessionMetaFields }),
  z.object({ state: z.literal("verifying"), ...onboardingSessionMetaFields }),
  z.object({
    state: z.literal("ready"),
    ...onboardingSessionMetaFields,
    verified_at: z.string(),
    account_label: z.string().nullish(),
  }),
  z.object({
    state: z.literal("credential_saved_failed_verify"),
    ...onboardingSessionMetaFields,
    failure: verificationFailure,
    saved_connection_revision: z.number().int().nullish(),
  }),
  z.object({ state: z.literal("expired"), ...onboardingSessionMetaFields }),
  z.object({ state: z.literal("cancelled"), ...onboardingSessionMetaFields }),
  z.object({
    state: z.literal("failed"),
    ...onboardingSessionMetaFields,
    reason: z.string(),
  }),
]);
export type PersistedOnboardingSession = z.infer<typeof persistedOnboardingSession>;

export const providerConnectionsResult = z.object({
  reachable: z.boolean(),
  errorMessage: z.string().nullable().default(null),
  observed_at: z.string().nullable().default(null),
  host_mode: providerHostMode.default("local_builder"),
  usage_stale: z.boolean().default(false),
  credential_writer_available: z.boolean().default(false),
  connections: z.array(providerConnectionSnapshot).default([]),
  usage_reports: z.array(accountUsageReport).default([]),
});
export type ProviderConnectionsResult = z.infer<typeof providerConnectionsResult>;

export const verifyProviderResult = z.object({
  ok: z.boolean(),
  errorMessage: z.string().nullable().default(null),
  connection: providerConnectionSnapshot.nullable().default(null),
});
export type VerifyProviderResult = z.infer<typeof verifyProviderResult>;

export const upstreamRevocationMode = z.discriminatedUnion("mode", [
  z.object({
    mode: z.literal("provider_dashboard_required"),
    dashboard_hint: z.string(),
  }),
  z.object({
    mode: z.literal("local_session_only"),
  }),
]);

export const providerDisconnectOutcome = z.object({
  provider_id: z.string(),
  disconnected_at: z.string(),
  uses: z.array(connectionUse).default([]),
  auth: authState,
  verification: verificationState,
  usage: usageState,
  effect: z.object({
    local_state_cleared: z.boolean(),
    local_credentials_removed: z.boolean().default(false),
    disables_future_jobs: z.boolean(),
    isolated_cook_unchanged: z.boolean(),
    active_runs_in_flight: z.number().int().default(0),
    upstream_revocation: upstreamRevocationMode,
    disclosure: z.string(),
  }),
});
export type ProviderDisconnectOutcome = z.infer<typeof providerDisconnectOutcome>;

export const disconnectProviderResult = z.object({
  ok: z.boolean(),
  conflict: z.boolean().default(false),
  errorMessage: z.string().nullable().default(null),
  outcome: providerDisconnectOutcome.nullable().default(null),
});
export type DisconnectProviderResult = z.infer<typeof disconnectProviderResult>;

export const onboardingSessionResult = z.object({
  ok: z.boolean(),
  errorMessage: z.string().nullable().default(null),
  session: persistedOnboardingSession.nullable().default(null),
});
export type OnboardingSessionResult = z.infer<typeof onboardingSessionResult>;

export const providersSnapshotResult = z.object({
  reachable: z.boolean(),
  errorMessage: z.string().nullable().default(null),
  observed_at: z.string().nullable().default(null),
  read_only: z.boolean().default(true),
  host_mode: providerHostMode.default("local_builder"),
  usage_stale: z.boolean().default(false),
  credential_writer_available: z.boolean().default(false),
  health: z
    .object({
      worker_ready: z.boolean().default(false),
      controller_live: z.boolean().default(false),
      message: z.string().default(""),
    })
    .nullable()
    .default(null),
  agents: agentPreferences.nullable().default(null),
  connections: z.array(providerConnectionSnapshot).default([]),
  usage_reports: z.array(accountUsageReport).default([]),
});
export type ProvidersSnapshotResult = z.infer<typeof providersSnapshotResult>;

export const workLesson = z.object({
  id: z.string(),
  target_id: z.string(),
  run_id: z.string().nullish(),
  attempt: z.number().int().nullish(),
  issue_ref: z.string().nullish(),
  pr_url: z.string().nullish(),
  source_kind: z.string(),
  explicitness: z.string(),
  scope: z.string(),
  rule_ref: z.string().nullish(),
  repeat_violation: z.boolean().default(false),
  deterministic_check_candidate: z.boolean().default(false),
  summary: z.string(),
  file_path: z.string().nullish(),
  created_at: z.string(),
  consolidated_at: z.string().nullish(),
});
export type WorkLesson = z.infer<typeof workLesson>;

export const repeatRuleStat = z.object({
  rule_ref: z.string(),
  count: z.number().int(),
});

export const workLessonSummary = z.object({
  total_lessons: z.number().int().default(0),
  unconsolidated_lessons: z.number().int().default(0),
  review_findings: z.number().int().default(0),
  repeat_violations: z.number().int().default(0),
  repeat_rate: z.number().default(0),
  review_repeat_violations: z.number().int().default(0),
  review_repeat_rate: z.number().default(0),
  deterministic_check_candidates: z.number().int().default(0),
  by_source_kind: z.record(z.string(), z.number().int()).default({}),
  unconsolidated_by_target: z.record(z.string(), z.number().int()).default({}),
  top_repeated_rules: z.array(repeatRuleStat).default([]),
});
export type WorkLessonSummary = z.infer<typeof workLessonSummary>;

export const lessonsResult = z.object({
  reachable: z.boolean(),
  errorMessage: z.string().nullable().default(null),
  summary: workLessonSummary,
  lessons: z.array(workLesson).default([]),
});
export type LessonsResult = z.infer<typeof lessonsResult>;

export const repeatRuleBriefItem = z.object({
  rule_ref: z.string(),
  count: z.number().int(),
  sample_findings: z.array(z.string()).default([]),
});

export const consolidationBriefResult = z.object({
  reachable: z.boolean(),
  errorMessage: z.string().nullable().default(null),
  target_id: z.string().nullish(),
  total_unconsolidated: z.number().int().default(0),
  included_lessons: z.number().int().default(0),
  truncated: z.boolean().default(false),
  lesson_ids: z.array(z.string()).default([]),
  repeat_rules: z.array(repeatRuleBriefItem).default([]),
  deterministic_candidate_count: z.number().int().default(0),
  owner_profile_count: z.number().int().default(0),
  summary: workLessonSummary,
  markdown: z.string().default(""),
});
export type ConsolidationBriefResult = z.infer<typeof consolidationBriefResult>;

export const evalPreflight = z.object({
  review_eval_blocker: z.string().nullable(),
  benchmark_blocker: z.string().nullable(),
  benchmark_verifier: z.string().nullable(),
});
export const orderUpEvalPreflight = defineRpc({
  name: "order-up.evals.preflight",
  input: z.object({}),
  output: evalPreflight,
});

export function evalBlockerMessage(check: z.infer<typeof evalPreflight>, kind: EvalKind): string | null {
  const blocker = kind === "review_eval" ? check.review_eval_blocker : check.benchmark_blocker;
  if (blocker === null) return null;
  if (kind === "benchmark" && (blocker === "remote_bundle_unsupported" ||
      (blocker === "no_configured_target" && ["forge-ci", "sandbox"].includes(check.benchmark_verifier ?? "")))) {
    return "This host cannot verify local benchmark bundles. Run the pinned tasks on a local builder.";
  }
  const messages: Record<string, string> = {
    execution_hold: "Execution is on hold.",
    run_in_progress: "Another evaluation is running.",
    builder_reserved: "The builder is reserved.",
    no_valid_suites: "No valid benchmark suites were found.",
    no_configured_target: "Configure a local checkout for the benchmark target.",
    read_only: "This controller is read-only.",
    write_access_required: "Launching evaluations requires write access.",
    controller_disabled: "The controller is disabled.",
    verifier_unavailable: "The verifier is unavailable.",
  };
  return messages[blocker] ?? `Evaluation unavailable (${blocker}).`;
}

export const orderUpEvalCatalog = defineRpc({
  name: "order-up.evals.catalog",
  input: z.object({}),
  output: evalCatalogResult,
});

export const orderUpEvalRuns = defineRpc({
  name: "order-up.evals.runs",
  input: z.object({
    kind: evalKind.optional(),
    limit: z.number().int().min(1).max(200).optional(),
  }),
  output: evalRunsResult,
});

export const orderUpEvalRunDetail = defineRpc({
  name: "order-up.evals.detail",
  input: z.object({
    id: z.string().min(1).max(128),
  }),
  output: evalRunDetailResult,
});

export const orderUpLaunchEval = defineRpc({
  name: "order-up.evals.launch",
  input: z.object({
    kind: evalKind,
    baseline_provider: z.string().max(64).optional(),
    baseline_model: z.string().max(128).optional(),
    challenger_provider: z.string().max(64).optional(),
    challenger_model: z.string().max(128).optional(),
    case_id: z.string().max(128).optional(),
    challenger_instructions: z.string().max(4000).optional(),
    suite_slug: z.string().max(128).optional(),
    target_id: z.string().max(64).optional(),
    profile_filter: z.array(z.string().max(128)).max(16).optional(),
    task_filter: z.array(z.string().max(128)).max(32).optional(),
    repeats: z.number().int().min(1).max(5).optional(),
    max_attempts: z.number().int().min(1).max(5).optional(),
    run_review: z.boolean().optional(),
  }),
  output: launchEvalResult,
});

export const orderUpModelsPerformance = defineRpc({
  name: "order-up.models.performance",
  input: z.object({
    days: z.number().int().min(1).max(365).optional(),
    hours: z.number().int().min(1).max(168).optional(),
  }),
  output: modelsPerformanceResult,
});

export const orderUpSchedule = defineRpc({
  name: "order-up.schedule",
  input: z.object({}),
  output: scheduleSnapshotResult,
});

export const orderUpRuns = defineRpc({
  name: "order-up.runs",
  input: z.object({
    limit: z.number().int().min(1).max(200).optional(),
    stage: z.string().max(64).optional(),
  }),
  output: fastRunsResult,
});

export const orderUpProviders = defineRpc({
  name: "order-up.providers",
  input: z.object({
    refresh: z.boolean().optional(),
  }),
  output: providersSnapshotResult,
});

export const orderUpProviderConnections = defineRpc({
  name: "order-up.providers.connections",
  input: z.object({
    refresh: z.boolean().optional(),
  }),
  output: providerConnectionsResult,
});

export const orderUpProviderVerify = defineRpc({
  name: "order-up.providers.verify",
  input: z.object({
    provider_id: z.string().min(1).max(128),
    model: z.string().max(128).optional(),
  }),
  output: verifyProviderResult,
});

export const orderUpProviderDisconnect = defineRpc({
  name: "order-up.providers.disconnect",
  input: z.object({
    provider_id: z.string().min(1).max(128),
    uses: z.array(connectionUse).max(3).optional(),
    force: z.boolean().optional(),
  }),
  output: disconnectProviderResult,
});

export const orderUpProviderOnboardingStart = defineRpc({
  name: "order-up.providers.onboarding.start",
  input: z.object({
    provider_id: z.string().min(1).max(128),
    uses: z.array(connectionUse).min(1).max(3),
    mechanism: authMechanismKind,
    ttl_secs: z.number().int().min(60).max(3600).optional(),
  }),
  output: onboardingSessionResult,
});

export const orderUpProviderOnboardingGet = defineRpc({
  name: "order-up.providers.onboarding.get",
  input: z.object({
    session_id: z.string().min(1).max(128),
  }),
  output: onboardingSessionResult,
});

export const orderUpProviderOnboardingSubmit = defineRpc({
  name: "order-up.providers.onboarding.submit",
  input: z.object({
    session_id: z.string().min(1).max(128),
    api_key: z.string().max(4096).optional(),
    account_label: z.string().max(128).optional(),
    verify_coding: z.boolean().optional(),
    retry_verification: z.boolean().optional(),
    stage_replacement: z.boolean().optional(),
    model: z.string().max(128).optional(),
  }),
  output: onboardingSessionResult,
});

export const orderUpProviderOnboardingCancel = defineRpc({
  name: "order-up.providers.onboarding.cancel",
  input: z.object({
    session_id: z.string().min(1).max(128),
  }),
  output: onboardingSessionResult,
});

export const orderUpLessons = defineRpc({
  name: "order-up.lessons",
  input: z.object({
    target: z.string().max(128).optional(),
    unconsolidated: z.boolean().optional(),
    limit: z.number().int().min(1).max(500).optional(),
  }),
  output: lessonsResult,
});

export const orderUpConsolidationBrief = defineRpc({
  name: "order-up.lessons.brief",
  input: z.object({
    target: z.string().max(128).optional(),
    limit: z.number().int().min(1).max(500).optional(),
  }),
  output: consolidationBriefResult,
});

/**
 * Match a `(provider, model)` pair against `ModelPerformanceRow[]`, restricted strictly
 * to exact `(provider, model)` or isolated `kitchen-<provider>` <-> bare `<provider>` aliases
 * so one provider never inherits another provider's metrics for the same model ID.
 */
export function findModelPerformance(
  rows: readonly ModelPerformanceRow[] | null | undefined,
  provider: string | null | undefined,
  model: string | null | undefined,
): ModelPerformanceRow | null {
  if (!rows || rows.length === 0) return null;
  const prov = provider?.trim().toLowerCase() ?? "";
  const mod = model?.trim().toLowerCase() ?? "";
  if (!prov || !mod) return null;

  const exact = rows.find(
    (r) => r.provider.trim().toLowerCase() === prov && r.model.trim().toLowerCase() === mod,
  );
  if (exact) return exact;

  const bareProv = prov.replace(/^kitchen-/, "");
  const isolatedProv = bareProv ? `kitchen-${bareProv}` : "";
  return (
    rows.find((r) => {
      const rp = r.provider.trim().toLowerCase();
      return (
        r.model.trim().toLowerCase() === mod &&
        (rp === bareProv || rp === isolatedProv)
      );
    }) ?? null
  );
}

/** Compact latency formatter for eval/benchmark timings (ms -> s / m). */
export function formatElapsedMs(ms: number | null | undefined): string {
  if (ms == null || !Number.isFinite(ms) || ms <= 0) return "—";
  if (ms < 1000) return `${Math.round(ms)}ms`;
  const secs = ms / 1000;
  if (secs < 60) return `${secs.toFixed(1)}s`;
  const mins = Math.floor(secs / 60);
  const rem = Math.round(secs % 60);
  return rem > 0 ? `${mins}m ${rem}s` : `${mins}m`;
}

/** Compact token formatter (e.g. `14.2k`, `1.3M`). */
export function formatTokenCount(tokens: number | null | undefined): string {
  if (tokens == null || !Number.isFinite(tokens) || tokens <= 0) return "0";
  if (tokens < 1000) return String(Math.round(tokens));
  if (tokens < 1_000_000) return `${(tokens / 1000).toFixed(1)}k`;
  return `${(tokens / 1_000_000).toFixed(2)}M`;
}

/** Format a fractional rate (0..1) or percentage (0..100) cleanly. */
export function formatPctValue(pct: number | null | undefined): string {
  if (pct == null || !Number.isFinite(pct)) return "—";
  return `${Math.round(pct)}%`;
}
