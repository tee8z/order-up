import {
  consolidationBriefResult,
  evalCatalogResult,
  evalPreflight,
  evalRunDetailResult,
  evalRunRecord,
  evalRunsResult,
  fastRunsResult,
  launchEvalResult,
  lessonsResult,
  modelsPerformanceResult,
  onboardingSessionResult,
  persistedOnboardingSession,
  providerConnectionSnapshot,
  providerConnectionsResult,
  providersSnapshotResult,
  scheduleSnapshotResult,
  verifyProviderResult,
  type AuthMechanismKind,
  type ConnectionUse,
  type ConsolidationBriefResult,
  type EvalCatalogResult,
  type EvalKind,
  type EvalRunDetailResult,
  type EvalRunsResult,
  type FastRunsResult,
  type LaunchEvalResult,
  type LessonsResult,
  type ModelsPerformanceResult,
  type OnboardingSessionResult,
  type ProviderConnectionsResult,
  type ProvidersSnapshotResult,
  type ScheduleSnapshotResult,
  type VerifyProviderResult,
} from "../shared/ops-api";
import {
  verifiedAutonomyResultSchema,
  type VerifiedAutonomyResult,
} from "../shared/autonomy";
import { builderWatcherState, type BuilderWatcherState } from "../shared/contracts";
import { extractErrorMessage, orderUpGet, orderUpPost } from "./order-up-http";

const EMPTY_EVAL_SUMMARY = {
  total_runs: 0,
  review_eval_runs: 0,
  benchmark_runs: 0,
  running_runs: 0,
  last_run_at: null,
};

const EMPTY_ADVISOR_SUMMARY = {
  total_rounds: 0,
  succeeded_rounds: 0,
  error_rounds: 0,
  consulted_runs: 0,
  rescued_runs: 0,
  rescue_rate_pct: null,
  by_checkpoint: [],
};

const EMPTY_SKILL_CONSOLIDATE = {
  unconsolidated_lessons: 0,
  repeat_violations: 0,
  deterministic_candidates: 0,
  latest_run_id: null,
  latest_run_stage: null,
  latest_run_target: null,
  latest_run_updated: null,
  latest_run_pr_url: null,
};

const EMPTY_LESSON_SUMMARY = {
  total_lessons: 0,
  unconsolidated_lessons: 0,
  review_findings: 0,
  repeat_violations: 0,
  repeat_rate: 0,
  review_repeat_violations: 0,
  review_repeat_rate: 0,
  deterministic_check_candidates: 0,
  by_source_kind: {},
  unconsolidated_by_target: {},
  top_repeated_rules: [],
};

async function getJson(
  path: string,
  timeoutMs = 8_000,
  env: NodeJS.ProcessEnv = process.env,
): Promise<
  { ok: true; data: unknown } | { ok: false; error: string; kind: "unreachable" | "invalid_payload" }
> {
  try {
    const reply = await orderUpGet(path, { timeoutMs, env });
    if (reply.status < 200 || reply.status >= 300) {
      return {
        ok: false,
        error: extractErrorMessage(reply.body, `order-up-server returned HTTP ${reply.status}`),
        kind: "unreachable",
      };
    }
    try {
      return { ok: true, data: JSON.parse(reply.body) };
    } catch {
      return {
        ok: false,
        error: `order-up-server returned invalid JSON for ${path}`,
        kind: "invalid_payload",
      };
    }
  } catch (err) {
    return { ok: false, error: err instanceof Error ? err.message : String(err), kind: "unreachable" };
  }
}

export async function readEvalCatalog(
  env: NodeJS.ProcessEnv = process.env,
): Promise<EvalCatalogResult> {
  const res = await getJson("/api/v1/evals/catalog", 8_000, env);
  if (!res.ok) {
    return {
      reachable: false,
      errorMessage: res.error,
      reviewer_eval: null,
      benchmark_suites: [],
    };
  }
  const parsed = evalCatalogResult.safeParse({
    reachable: true,
    errorMessage: null,
    ...(typeof res.data === "object" && res.data !== null ? res.data : {}),
  });
  if (!parsed.success) {
    return {
      reachable: false,
      errorMessage: "Unexpected eval catalog payload from order-up-server.",
      reviewer_eval: null,
      benchmark_suites: [],
    };
  }
  return parsed.data;
}

export async function readEvalRuns(
  input: { kind?: EvalKind; limit?: number } = {},
  env: NodeJS.ProcessEnv = process.env,
): Promise<EvalRunsResult> {
  const params = new URLSearchParams();
  if (input.kind) params.set("kind", input.kind);
  if (input.limit) params.set("limit", String(Math.min(200, Math.max(1, input.limit))));
  const qs = params.toString();
  const path = qs ? `/api/v1/evals/runs?${qs}` : "/api/v1/evals/runs";
  const res = await getJson(path, 8_000, env);
  if (!res.ok) {
    return {
      reachable: false,
      errorMessage: res.error,
      summary: EMPTY_EVAL_SUMMARY,
      runs: [],
    };
  }
  const parsed = evalRunsResult.safeParse({
    reachable: true,
    errorMessage: null,
    ...(typeof res.data === "object" && res.data !== null ? res.data : {}),
  });
  if (!parsed.success) {
    return {
      reachable: false,
      errorMessage: "Unexpected eval runs payload from order-up-server.",
      summary: EMPTY_EVAL_SUMMARY,
      runs: [],
    };
  }
  return parsed.data;
}

export async function readEvalRunDetail(
  input: { id: string },
  env: NodeJS.ProcessEnv = process.env,
): Promise<EvalRunDetailResult> {
  const encoded = encodeURIComponent(input.id.trim());
  const res = await getJson(`/api/v1/evals/runs/${encoded}`, 8_000, env);
  if (!res.ok) {
    return {
      reachable: false,
      errorMessage: res.error,
      run: null,
      trials: [],
    };
  }
  const parsed = evalRunDetailResult.safeParse({
    reachable: true,
    errorMessage: null,
    ...(typeof res.data === "object" && res.data !== null ? res.data : {}),
  });
  if (!parsed.success) {
    return {
      reachable: false,
      errorMessage: "Unexpected eval run detail payload from order-up-server.",
      run: null,
      trials: [],
    };
  }
  return parsed.data;
}

export async function launchEvalRun(
  input: Record<string, unknown>,
  env: NodeJS.ProcessEnv = process.env,
): Promise<LaunchEvalResult> {
  try {
    const reply = await orderUpPost("/api/v1/evals/run", input, { timeoutMs: 15_000, env });
    if (reply.status < 200 || reply.status >= 300) {
      return {
        ok: false,
        errorMessage: extractErrorMessage(
          reply.body,
          `order-up-server rejected eval launch (HTTP ${reply.status})`,
        ),
        run: null,
      };
    }
    const raw = JSON.parse(reply.body);
    const parsed = evalRunRecord.safeParse(raw);
    if (!parsed.success) {
      return {
        ok: false,
        errorMessage: "Unexpected eval launch response from order-up-server.",
        run: null,
      };
    }
    return {
      ok: true,
      errorMessage: null,
      run: parsed.data,
    };
  } catch (err) {
    return {
      ok: false,
      errorMessage: err instanceof Error ? err.message : String(err),
      run: null,
    };
  }
}

export async function readModelsPerformance(
  input: { days?: number; hours?: number } = {},
  env: NodeJS.ProcessEnv = process.env,
): Promise<ModelsPerformanceResult> {
  const params = new URLSearchParams();
  if (input.days) params.set("days", String(Math.min(365, Math.max(1, input.days))));
  if (input.hours) params.set("hours", String(Math.min(168, Math.max(1, input.hours))));
  const qs = params.toString();
  const path = qs ? `/api/v1/models/performance?${qs}` : "/api/v1/models/performance";
  const res = await getJson(path, 10_000, env);
  if (!res.ok) {
    return {
      reachable: false,
      errorMessage: res.error,
      window_days: input.days ?? 14,
      gate_window_hours: input.hours ?? 48,
      observed_at: null,
      eval_summary: EMPTY_EVAL_SUMMARY,
      advisor_summary: EMPTY_ADVISOR_SUMMARY,
      models: [],
    };
  }
  const parsed = modelsPerformanceResult.safeParse({
    reachable: true,
    errorMessage: null,
    ...(typeof res.data === "object" && res.data !== null ? res.data : {}),
  });
  if (!parsed.success) {
    return {
      reachable: false,
      errorMessage: "Unexpected model performance payload from order-up-server.",
      window_days: input.days ?? 14,
      gate_window_hours: input.hours ?? 48,
      observed_at: null,
      eval_summary: EMPTY_EVAL_SUMMARY,
      advisor_summary: EMPTY_ADVISOR_SUMMARY,
      models: [],
    };
  }
  return parsed.data;
}

function scheduleFailure(
  errorKind: "unreachable" | "invalid_payload",
  errorMessage: string,
): ScheduleSnapshotResult {
  // Fail closed: an unusable answer never grants write access.
  return {
    reachable: false,
    errorMessage,
    errorKind,
    observed_at: null,
    read_only: true,
    controller_live: false,
    worker_ready: null,
    health_message: "",
    schedule: null,
    builder_watcher: null,
    builder_watcher_error: null,
    skill_consolidate: EMPTY_SKILL_CONSOLIDATE,
  };
}

function zodIssueSummary(error: { issues: ReadonlyArray<{ path: PropertyKey[]; message: string }> }): string {
  return error.issues
    .slice(0, 3)
    .map((issue) => `${issue.path.map(String).join(".") || "(root)"}: ${issue.message}`)
    .join("; ");
}

// The optional builder watcher section is parsed on its own so an old or malformed
// settings row degrades only that panel, never the whole schedule snapshot.
function parseBuilderWatcher(raw: unknown): {
  builder_watcher: BuilderWatcherState | null;
  builder_watcher_error: string | null;
} {
  if (raw === null || raw === undefined) return { builder_watcher: null, builder_watcher_error: null };
  if (typeof raw !== "object" || Array.isArray(raw)) {
    return { builder_watcher: null, builder_watcher_error: "Builder watcher state is not an object." };
  }
  if (!("config" in raw)) return { builder_watcher: null, builder_watcher_error: null };
  const parsed = builderWatcherState.safeParse(raw);
  if (!parsed.success) {
    return {
      builder_watcher: null,
      builder_watcher_error: `Builder watcher state is unreadable (${zodIssueSummary(parsed.error)}).`,
    };
  }
  return { builder_watcher: parsed.data, builder_watcher_error: null };
}

export async function readScheduleSnapshot(
  env: NodeJS.ProcessEnv = process.env,
): Promise<ScheduleSnapshotResult> {
  const res = await getJson("/api/v1/schedule", 5_000, env);
  if (!res.ok) return scheduleFailure(res.kind, res.error);
  if (typeof res.data !== "object" || res.data === null || Array.isArray(res.data)) {
    return scheduleFailure("invalid_payload", "Unexpected schedule payload from order-up-server: not a JSON object.");
  }
  const raw = res.data as Record<string, unknown>;
  const watcher = parseBuilderWatcher(raw.builder_watcher);
  const parsed = scheduleSnapshotResult.safeParse({
    reachable: true,
    errorMessage: null,
    errorKind: null,
    observed_at: raw.observed_at ?? null,
    read_only: raw.read_only ?? true,
    controller_live: raw.controller_live ?? false,
    worker_ready: raw.worker_ready ?? null,
    health_message: raw.health_message ?? "",
    schedule: raw.schedule && typeof raw.schedule === "object" && Object.keys(raw.schedule).length > 0 ? raw.schedule : null,
    builder_watcher: watcher.builder_watcher,
    builder_watcher_error: watcher.builder_watcher_error,
    skill_consolidate: raw.skill_consolidate ?? EMPTY_SKILL_CONSOLIDATE,
  });
  if (!parsed.success) {
    return scheduleFailure(
      "invalid_payload",
      `Unexpected schedule payload from order-up-server (${zodIssueSummary(parsed.error)}).`,
    );
  }
  return parsed.data;
}

export async function readFastRuns(
  input: { limit?: number; stage?: string } = {},
  env: NodeJS.ProcessEnv = process.env,
): Promise<FastRunsResult> {
  const params = new URLSearchParams();
  if (input.limit) params.set("limit", String(Math.min(200, Math.max(1, input.limit))));
  if (input.stage?.trim()) params.set("stage", input.stage.trim());
  const qs = params.toString();
  const path = qs ? `/api/v1/runs?${qs}` : "/api/v1/runs";
  const res = await getJson(path, 5_000, env);
  if (!res.ok) {
    return {
      reachable: false,
      errorMessage: res.error,
      observed_at: null,
      total_runs: 0,
      active_runs: 0,
      runs: [],
    };
  }
  const parsed = fastRunsResult.safeParse({
    reachable: true,
    errorMessage: null,
    ...(typeof res.data === "object" && res.data !== null ? res.data : {}),
  });
  if (!parsed.success) {
    return {
      reachable: false,
      errorMessage: "Unexpected runs payload from order-up-server.",
      observed_at: null,
      total_runs: 0,
      active_runs: 0,
      runs: [],
    };
  }
  return parsed.data;
}

export async function readProvidersSnapshot(
  input: { refresh?: boolean } = {},
  env: NodeJS.ProcessEnv = process.env,
): Promise<ProvidersSnapshotResult> {
  const path = input.refresh ? "/api/v1/providers?refresh=true" : "/api/v1/providers";
  const res = await getJson(path, input.refresh ? 15_000 : 6_000, env);
  if (!res.ok) {
    return {
      reachable: false,
      errorMessage: res.error,
      observed_at: null,
      read_only: true,
      host_mode: "local_builder",
      usage_stale: false,
      health: null,
      agents: null,
      connections: [],
      usage_reports: [],
    };
  }
  const raw = typeof res.data === "object" && res.data !== null ? (res.data as Record<string, unknown>) : {};
  const agentsRaw =
    raw.agents && typeof raw.agents === "object" && "order" in raw.agents ? raw.agents : null;
  const parsed = providersSnapshotResult.safeParse({
    reachable: true,
    errorMessage: null,
    observed_at: raw.observed_at ?? null,
    read_only: raw.read_only ?? true,
    host_mode: raw.host_mode ?? "local_builder",
    usage_stale: raw.usage_stale ?? false,
    health: raw.health ?? null,
    agents: agentsRaw,
    connections: Array.isArray(raw.connections) ? raw.connections : [],
    usage_reports: Array.isArray(raw.usage_reports) ? raw.usage_reports : [],
  });
  if (!parsed.success) {
    return {
      reachable: false,
      errorMessage: "Unexpected providers payload from order-up-server.",
      observed_at: null,
      read_only: true,
      host_mode: "local_builder",
      usage_stale: false,
      health: null,
      agents: null,
      connections: [],
      usage_reports: [],
    };
  }
  return parsed.data;
}

export async function readProviderConnections(
  input: { refresh?: boolean } = {},
  env: NodeJS.ProcessEnv = process.env,
): Promise<ProviderConnectionsResult> {
  const path = input.refresh
    ? "/api/v1/providers/connections?refresh=true"
    : "/api/v1/providers/connections";
  const res = await getJson(path, input.refresh ? 15_000 : 6_000, env);
  if (!res.ok) {
    return {
      reachable: false,
      errorMessage: res.error,
      observed_at: null,
      host_mode: "local_builder",
      usage_stale: false,
      connections: [],
      usage_reports: [],
    };
  }
  const parsed = providerConnectionsResult.safeParse({
    reachable: true,
    errorMessage: null,
    ...(typeof res.data === "object" && res.data !== null ? res.data : {}),
  });
  if (!parsed.success) {
    return {
      reachable: false,
      errorMessage: "Unexpected provider connections payload from order-up-server.",
      observed_at: null,
      host_mode: "local_builder",
      usage_stale: false,
      connections: [],
      usage_reports: [],
    };
  }
  return parsed.data;
}

export async function verifyProviderConnection(
  input: { provider_id: string; model?: string },
  env: NodeJS.ProcessEnv = process.env,
): Promise<VerifyProviderResult> {
  try {
    const encoded = encodeURIComponent(input.provider_id.trim());
    const reply = await orderUpPost(
      `/api/v1/providers/${encoded}/verify`,
      input.model ? { model: input.model } : {},
      { timeoutMs: 190_000, env },
    );
    if (reply.status < 200 || reply.status >= 300) {
      return {
        ok: false,
        errorMessage: extractErrorMessage(
          reply.body,
          `order-up-server rejected provider verification (HTTP ${reply.status})`,
        ),
        connection: null,
      };
    }
    const parsed = providerConnectionSnapshot.safeParse(JSON.parse(reply.body));
    if (!parsed.success) {
      return {
        ok: false,
        errorMessage: "Unexpected verification response from order-up-server.",
        connection: null,
      };
    }
    return verifyProviderResult.parse({ ok: true, errorMessage: null, connection: parsed.data });
  } catch (err) {
    return {
      ok: false,
      errorMessage: err instanceof Error ? err.message : String(err),
      connection: null,
    };
  }
}

function parseOnboardingResponse(
  status: number,
  body: string,
  fallbackAction: string,
): OnboardingSessionResult {
  if (status < 200 || status >= 300) {
    return {
      ok: false,
      errorMessage: extractErrorMessage(body, `order-up-server rejected ${fallbackAction} (HTTP ${status})`),
      session: null,
    };
  }
  let raw: unknown;
  try {
    raw = JSON.parse(body);
  } catch {
    return {
      ok: false,
      errorMessage: `order-up-server returned invalid JSON for ${fallbackAction}.`,
      session: null,
    };
  }
  const parsed = persistedOnboardingSession.safeParse(raw);
  if (!parsed.success) {
    return {
      ok: false,
      errorMessage: `Unexpected onboarding session response for ${fallbackAction}.`,
      session: null,
    };
  }
  return onboardingSessionResult.parse({ ok: true, errorMessage: null, session: parsed.data });
}

export async function startProviderOnboarding(
  input: {
    provider_id: string;
    uses: ConnectionUse[];
    mechanism: AuthMechanismKind;
    ttl_secs?: number;
  },
  env: NodeJS.ProcessEnv = process.env,
): Promise<OnboardingSessionResult> {
  try {
    const reply = await orderUpPost("/api/v1/providers/onboarding/start", input, {
      timeoutMs: 10_000,
      env,
    });
    return parseOnboardingResponse(reply.status, reply.body, "onboarding start");
  } catch (err) {
    return {
      ok: false,
      errorMessage: err instanceof Error ? err.message : String(err),
      session: null,
    };
  }
}

export async function getProviderOnboarding(
  input: { session_id: string },
  env: NodeJS.ProcessEnv = process.env,
): Promise<OnboardingSessionResult> {
  const encoded = encodeURIComponent(input.session_id.trim());
  const res = await getJson(`/api/v1/providers/onboarding/${encoded}`, 8_000, env);
  if (!res.ok) {
    return { ok: false, errorMessage: res.error, session: null };
  }
  const parsed = persistedOnboardingSession.safeParse(res.data);
  if (!parsed.success) {
    return {
      ok: false,
      errorMessage: "Unexpected onboarding session payload from order-up-server.",
      session: null,
    };
  }
  return { ok: true, errorMessage: null, session: parsed.data };
}

export async function submitProviderOnboarding(
  input: {
    session_id: string;
    api_key?: string;
    account_label?: string;
    verify_coding?: boolean;
    retry_verification?: boolean;
    model?: string;
  },
  env: NodeJS.ProcessEnv = process.env,
): Promise<OnboardingSessionResult> {
  try {
    const { session_id, ...payload } = input;
    const encoded = encodeURIComponent(session_id.trim());
    const reply = await orderUpPost(`/api/v1/providers/onboarding/${encoded}/submit`, payload, {
      timeoutMs: 190_000,
      env,
    });
    return parseOnboardingResponse(reply.status, reply.body, "onboarding submit");
  } catch (err) {
    return {
      ok: false,
      errorMessage: err instanceof Error ? err.message : String(err),
      session: null,
    };
  }
}

export async function cancelProviderOnboarding(
  input: { session_id: string },
  env: NodeJS.ProcessEnv = process.env,
): Promise<OnboardingSessionResult> {
  try {
    const encoded = encodeURIComponent(input.session_id.trim());
    const reply = await orderUpPost(`/api/v1/providers/onboarding/${encoded}/cancel`, {}, {
      timeoutMs: 10_000,
      env,
    });
    return parseOnboardingResponse(reply.status, reply.body, "onboarding cancel");
  } catch (err) {
    return {
      ok: false,
      errorMessage: err instanceof Error ? err.message : String(err),
      session: null,
    };
  }
}

export async function readLessons(
  input: { target?: string; unconsolidated?: boolean; limit?: number } = {},
  env: NodeJS.ProcessEnv = process.env,
): Promise<LessonsResult> {
  const params = new URLSearchParams();
  if (input.target?.trim()) params.set("target", input.target.trim());
  if (input.unconsolidated) params.set("unconsolidated", "true");
  if (input.limit) params.set("limit", String(Math.min(500, Math.max(1, input.limit))));
  const qs = params.toString();
  const path = qs ? `/api/v1/lessons?${qs}` : "/api/v1/lessons";
  const res = await getJson(path, 6_000, env);
  if (!res.ok) {
    return {
      reachable: false,
      errorMessage: res.error,
      summary: EMPTY_LESSON_SUMMARY,
      lessons: [],
    };
  }
  const parsed = lessonsResult.safeParse({
    reachable: true,
    errorMessage: null,
    ...(typeof res.data === "object" && res.data !== null ? res.data : {}),
  });
  if (!parsed.success) {
    return {
      reachable: false,
      errorMessage: "Unexpected lessons payload from order-up-server.",
      summary: EMPTY_LESSON_SUMMARY,
      lessons: [],
    };
  }
  return parsed.data;
}

export async function readConsolidationBrief(
  input: { target?: string; limit?: number } = {},
  env: NodeJS.ProcessEnv = process.env,
): Promise<ConsolidationBriefResult> {
  const params = new URLSearchParams();
  if (input.target?.trim()) params.set("target", input.target.trim());
  if (input.limit) params.set("limit", String(Math.min(500, Math.max(1, input.limit))));
  const qs = params.toString();
  const path = qs
    ? `/api/v1/lessons/consolidation-brief?${qs}`
    : "/api/v1/lessons/consolidation-brief";
  const res = await getJson(path, 6_000, env);
  if (!res.ok) {
    return {
      reachable: false,
      errorMessage: res.error,
      target_id: input.target ?? null,
      total_unconsolidated: 0,
      included_lessons: 0,
      truncated: false,
      lesson_ids: [],
      repeat_rules: [],
      deterministic_candidate_count: 0,
      owner_profile_count: 0,
      summary: EMPTY_LESSON_SUMMARY,
      markdown: "",
    };
  }
  const parsed = consolidationBriefResult.safeParse({
    reachable: true,
    errorMessage: null,
    ...(typeof res.data === "object" && res.data !== null ? res.data : {}),
  });
  if (!parsed.success) {
    return {
      reachable: false,
      errorMessage: "Unexpected consolidation brief payload from order-up-server.",
      target_id: input.target ?? null,
      total_unconsolidated: 0,
      included_lessons: 0,
      truncated: false,
      lesson_ids: [],
      repeat_rules: [],
      deterministic_candidate_count: 0,
      owner_profile_count: 0,
      summary: EMPTY_LESSON_SUMMARY,
      markdown: "",
    };
  }
  return parsed.data;
}

export async function readEvalPreflight(env: NodeJS.ProcessEnv = process.env) {
  const res = await getJson("/api/v1/evals/preflight", 8_000, env);
  if (!res.ok) throw new Error("Could not check evaluation availability.");
  return evalPreflight.parse(res.data);
}
export const evalPreflightHandler = () => readEvalPreflight();

const EMPTY_AUTONOMY_METRICS = {
  terminal_runs: 0,
  cancelled_runs: 0,
  verified_merged_runs: 0,
  unverified_merged_runs: 0,
  first_pass_merged_runs: 0,
  assisted_verified_runs: 0,
  total_retry_cycles: 0,
  verified_files_changed: 0,
  verified_insertions: 0,
  verified_deletions: 0,
  verified_loc: 0,
  runs_with_loc: 0,
  total_tokens: 0,
  total_cost_usd: 0,
  total_sandbox_minutes: 0,
  runs_with_sandbox_time: 0,
};

export async function readVerifiedAutonomy(
  input: { window_days?: number; target?: string } = {},
  env: NodeJS.ProcessEnv = process.env,
): Promise<VerifiedAutonomyResult> {
  const days = Math.min(365, Math.max(1, input.window_days ?? 30));
  const params = new URLSearchParams({ window_days: String(days) });
  if (input.target?.trim()) params.set("target", input.target.trim());
  const res = await getJson(`/api/v1/autonomy?${params.toString()}`, 8_000, env);
  if (!res.ok) {
    return {
      reachable: false,
      errorMessage: res.error,
      schema_version: 1,
      observed_at: "",
      window_days: days,
      target_filter: input.target ?? null,
      repository_filter: null,
      overall: EMPTY_AUTONOMY_METRICS,
      by_repository: [],
      by_line_cook_family: [],
      by_pairing: [],
    };
  }
  const parsed = verifiedAutonomyResultSchema.safeParse({
    reachable: true,
    errorMessage: null,
    ...(typeof res.data === "object" && res.data !== null ? res.data : {}),
  });
  if (!parsed.success) {
    return {
      reachable: false,
      errorMessage: "Unexpected autonomy payload from order-up-server.",
      schema_version: 1,
      observed_at: "",
      window_days: days,
      target_filter: input.target ?? null,
      repository_filter: null,
      overall: EMPTY_AUTONOMY_METRICS,
      by_repository: [],
      by_line_cook_family: [],
      by_pairing: [],
    };
  }
  return parsed.data;
}

export const evalCatalogHandler = () => readEvalCatalog();
export const evalRunsHandler = (input: { kind?: EvalKind; limit?: number } = {}) => readEvalRuns(input);
export const evalRunDetailHandler = (input: { id: string }) => readEvalRunDetail(input);
export const launchEvalHandler = (input: Record<string, unknown>) => launchEvalRun(input);
export const verifiedAutonomyHandler = (input: { window_days?: number; target?: string } = {}) =>
  readVerifiedAutonomy(input);
export const modelsPerformanceHandler = (input: { days?: number; hours?: number } = {}) =>
  readModelsPerformance(input);
export const scheduleSnapshotHandler = () => readScheduleSnapshot();
export const fastRunsHandler = (input: { limit?: number; stage?: string } = {}) => readFastRuns(input);
export const providersSnapshotHandler = (input: { refresh?: boolean } = {}) =>
  readProvidersSnapshot(input);
export const providerConnectionsHandler = (input: { refresh?: boolean } = {}) =>
  readProviderConnections(input);
export const providerVerifyHandler = (input: { provider_id: string; model?: string }) =>
  verifyProviderConnection(input);
export const providerOnboardingStartHandler = (input: {
  provider_id: string;
  uses: ConnectionUse[];
  mechanism: AuthMechanismKind;
  ttl_secs?: number;
}) => startProviderOnboarding(input);
export const providerOnboardingGetHandler = (input: { session_id: string }) =>
  getProviderOnboarding(input);
export const providerOnboardingSubmitHandler = (input: {
  session_id: string;
  api_key?: string;
  account_label?: string;
  verify_coding?: boolean;
  retry_verification?: boolean;
  model?: string;
}) => submitProviderOnboarding(input);
export const providerOnboardingCancelHandler = (input: { session_id: string }) =>
  cancelProviderOnboarding(input);
export const lessonsHandler = (
  input: { target?: string; unconsolidated?: boolean; limit?: number } = {},
) => readLessons(input);
export const consolidationBriefHandler = (
  input: { target?: string; limit?: number } = {},
) => readConsolidationBrief(input);
