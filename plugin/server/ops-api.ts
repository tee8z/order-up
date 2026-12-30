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
  providerDisconnectOutcome,
  providersSnapshotResult,
  scheduleSnapshotResult,
  verifyProviderResult,
  type AuthMechanismKind,
  type ConnectionUse,
  type ConsolidationBriefResult,
  type DisconnectProviderResult,
  type EvalCatalogResult,
  type EvalKind,
  type EvalRunDetailResult,
  type EvalRunsResult,
  type FastRunsResult,
  type LaunchEvalResult,
  type LessonsResult,
  type ModelsPerformanceResult,
  type OnboardingSessionResult,
  type PersistedOnboardingSession,
  type ProviderConnectionSnapshot,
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
import { scrubCatchupText } from "../shared/catchup";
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

async function getSanitizedProviderJson(
  path: string,
  timeoutMs: number,
  env: NodeJS.ProcessEnv,
  fallbackAction: string,
): Promise<{ ok: true; data: unknown } | { ok: false; error: string }> {
  try {
    const reply = await orderUpGet(path, { timeoutMs, env });
    if (reply.status < 200 || reply.status >= 300) {
      const fallback = `order-up-server rejected ${fallbackAction} (HTTP ${reply.status}).`;
      return {
        ok: false,
        error: extractStrictJsonErrorMessage(reply.body, fallback),
      };
    }
    try {
      return { ok: true, data: JSON.parse(reply.body) };
    } catch {
      return {
        ok: false,
        error: `order-up-server returned invalid JSON for ${fallbackAction}.`,
      };
    }
  } catch (err) {
    return {
      ok: false,
      error: sanitizeClientErrorMessage(
        err instanceof Error ? err.message : String(err),
        `Could not reach order-up-server for ${fallbackAction}.`,
      ),
    };
  }
}

export async function readProvidersSnapshot(
  input: { refresh?: boolean } = {},
  env: NodeJS.ProcessEnv = process.env,
): Promise<ProvidersSnapshotResult> {
  const path = input.refresh ? "/api/v1/providers?refresh=true" : "/api/v1/providers";
  const res = await getSanitizedProviderJson(
    path,
    input.refresh ? 15_000 : 6_000,
    env,
    "providers snapshot",
  );
  if (!res.ok) {
    return {
      reachable: false,
      errorMessage: res.error,
      observed_at: null,
      read_only: true,
      host_mode: "local_builder",
      usage_stale: false,
      credential_writer_available: false,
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
    credential_writer_available: raw.credential_writer_available === true,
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
      credential_writer_available: false,
      health: null,
      agents: null,
      connections: [],
      usage_reports: [],
    };
  }
  return {
    ...parsed.data,
    connections: parsed.data.connections.map(sanitizeConnectionSnapshot),
  };
}

export async function readProviderConnections(
  input: { refresh?: boolean } = {},
  env: NodeJS.ProcessEnv = process.env,
): Promise<ProviderConnectionsResult> {
  const path = input.refresh
    ? "/api/v1/providers/connections?refresh=true"
    : "/api/v1/providers/connections";
  const res = await getSanitizedProviderJson(
    path,
    input.refresh ? 15_000 : 6_000,
    env,
    "provider connections",
  );
  if (!res.ok) {
    return {
      reachable: false,
      errorMessage: res.error,
      observed_at: null,
      host_mode: "local_builder",
      usage_stale: false,
      credential_writer_available: false,
      connections: [],
      usage_reports: [],
    };
  }
  const raw =
    typeof res.data === "object" && res.data !== null
      ? (res.data as Record<string, unknown>)
      : null;
  if (!raw || !Array.isArray(raw.connections)) {
    return {
      reachable: false,
      errorMessage: "Unexpected provider connections payload from order-up-server.",
      observed_at: null,
      host_mode: "local_builder",
      usage_stale: false,
      credential_writer_available: false,
      connections: [],
      usage_reports: [],
    };
  }
  const parsed = providerConnectionsResult.safeParse({
    observed_at: raw.observed_at ?? null,
    host_mode: raw.host_mode ?? "local_builder",
    usage_stale: raw.usage_stale ?? false,
    credential_writer_available: raw.credential_writer_available === true,
    connections: raw.connections,
    usage_reports: Array.isArray(raw.usage_reports) ? raw.usage_reports : [],
    reachable: true,
    errorMessage: null,
  });
  if (!parsed.success) {
    return {
      reachable: false,
      errorMessage: "Unexpected provider connections payload from order-up-server.",
      observed_at: null,
      host_mode: "local_builder",
      usage_stale: false,
      credential_writer_available: false,
      connections: [],
      usage_reports: [],
    };
  }
  return {
    ...parsed.data,
    connections: parsed.data.connections.map(sanitizeConnectionSnapshot),
  };
}

export async function verifyProviderConnection(
  input: { provider_id: string; model?: string },
  env: NodeJS.ProcessEnv = process.env,
): Promise<VerifyProviderResult> {
  let reply: { status: number; body: string };
  try {
    const encoded = encodeURIComponent(input.provider_id.trim());
    reply = await orderUpPost(
      `/api/v1/providers/${encoded}/verify`,
      input.model ? { model: input.model } : {},
      { timeoutMs: 190_000, env },
    );
  } catch (err) {
    return {
      ok: false,
      errorMessage: sanitizeClientErrorMessage(
        err instanceof Error ? err.message : String(err),
        "Could not reach order-up-server to verify provider.",
      ),
      connection: null,
    };
  }
  if (reply.status < 200 || reply.status >= 300) {
    const fallback = `order-up-server rejected provider verification (HTTP ${reply.status}).`;
    return {
      ok: false,
      errorMessage: extractStrictJsonErrorMessage(reply.body, fallback),
      connection: null,
    };
  }
  let raw: unknown;
  try {
    raw = JSON.parse(reply.body);
  } catch {
    return {
      ok: false,
      errorMessage: "order-up-server returned invalid JSON for provider verification.",
      connection: null,
    };
  }
  const parsed = providerConnectionSnapshot.safeParse(raw);
  if (!parsed.success) {
    return {
      ok: false,
      errorMessage: "Unexpected verification response from order-up-server.",
      connection: null,
    };
  }
  return verifyProviderResult.parse({
    ok: true,
    errorMessage: null,
    connection: sanitizeConnectionSnapshot(parsed.data),
  });
}

function safeOnboardingFailureMessage(
  category: string | null | undefined,
  credentialSaved = true,
): string {
  if (!credentialSaved) {
    switch (category) {
      case "auth_expired":
        return "Coding verification failed: the provider rejected or expired the session. Reconnect or replace the credential.";
      case "quota_exhausted":
        return "Coding verification failed: the provider reported exhausted quota. Retry verification when quota resets.";
      case "model_unavailable":
        return "Coding verification failed: the selected verification model was unavailable. Retry verification with another configured model.";
      case "proxy_outage":
        return "Coding verification failed: the isolated cook proxy could not be reached. Retry verification once connectivity recovers.";
      case "incompatible_client":
        return "Coding verification failed: the provider CLI version on this host was incompatible.";
      case "sandbox_config_error":
        return "Coding verification failed: the isolated cook sandbox configuration failed.";
      case "probe_timeout":
        return "Coding verification failed: coding verification timed out before completing. Retry verification.";
      default:
        return "Coding verification failed. Check provider authentication and host configuration, then retry.";
    }
  }
  switch (category) {
    case "auth_expired":
      return "Credential saved, but the provider rejected or expired the session during verification. Replace the credential or retry verification.";
    case "quota_exhausted":
      return "Credential saved, but the provider reported exhausted quota during verification. Retry verification when quota resets.";
    case "model_unavailable":
      return "Credential saved, but the selected verification model was unavailable. Retry verification with another configured model.";
    case "proxy_outage":
      return "Credential saved, but the isolated cook proxy could not be reached during verification. Retry verification once connectivity recovers.";
    case "incompatible_client":
      return "Credential saved, but the provider CLI version on this host was incompatible during verification.";
    case "sandbox_config_error":
      return "Credential saved, but the isolated cook sandbox configuration failed during verification.";
    case "probe_timeout":
      return "Credential saved, but coding verification timed out before completing. Retry verification without re-entering credentials.";
    default:
      return "Credential saved, but coding verification failed. Retry verification or replace the credential.";
  }
}

function sanitizeConnectionSnapshot(
  conn: ProviderConnectionSnapshot,
): ProviderConnectionSnapshot {
  if (conn.verification.state !== "failed") {
    return conn;
  }
  return {
    ...conn,
    verification: {
      ...conn.verification,
      message: safeOnboardingFailureMessage(
        conn.verification.category,
        conn.verification.credential_saved,
      ),
    },
  };
}

function sanitizeOnboardingSession(
  session: PersistedOnboardingSession,
): PersistedOnboardingSession {
  if (session.state === "credential_saved_failed_verify") {
    return {
      ...session,
      failure: {
        ...session.failure,
        message: safeOnboardingFailureMessage(
          session.failure.category,
          session.failure.credential_saved,
        ),
      },
    };
  }
  if (session.state === "failed") {
    return {
      ...session,
      reason: "Provider onboarding failed on the host.",
    };
  }
  return session;
}

type OnboardingRpcAction = "start" | "status" | "submit" | "retry" | "cancel";

function onboardingActionLabel(action: OnboardingRpcAction): string {
  switch (action) {
    case "start":
      return "onboarding start";
    case "status":
      return "onboarding status";
    case "submit":
      return "credential submission";
    case "retry":
      return "verification retry";
    case "cancel":
      return "onboarding cancel";
  }
}

function fixedOnboardingErrorMessage(action: OnboardingRpcAction, status: number): string {
  if (status === 400) {
    switch (action) {
      case "start":
        return "The provider onboarding request was rejected. Check the selected options and try again.";
      case "status":
        return "The onboarding status request was rejected.";
      case "submit":
        return "The provider credential or request fields were rejected. Check the format and try again.";
      case "retry":
        return "The verification retry request was rejected.";
      case "cancel":
        return "The onboarding cancellation request was rejected.";
    }
  }
  if (status === 403) {
    return "This host denied provider onboarding changes.";
  }
  if (status === 404) {
    return "The onboarding session was not found. Start a new connection attempt.";
  }
  if (status === 409) {
    switch (action) {
      case "start":
        return "Could not start provider onboarding because another session or host state conflicted.";
      case "status":
        return "Could not read onboarding status because the session or host state changed.";
      case "submit":
        return "Could not save provider credential because the onboarding session or host state changed.";
      case "retry":
        return "Could not retry provider verification because the onboarding session or host state changed.";
      case "cancel":
        return "Could not cancel onboarding because the session or host state changed.";
    }
  }
  return `order-up-server rejected ${onboardingActionLabel(action)} (HTTP ${status}).`;
}

function parseOnboardingResponse(
  status: number,
  body: string,
  action: OnboardingRpcAction,
): OnboardingSessionResult {
  const actionLabel = onboardingActionLabel(action);
  if (status < 200 || status >= 300) {
    return {
      ok: false,
      errorMessage: fixedOnboardingErrorMessage(action, status),
      session: null,
    };
  }
  let raw: unknown;
  try {
    raw = JSON.parse(body);
  } catch {
    return {
      ok: false,
      errorMessage: `order-up-server returned invalid JSON for ${actionLabel}.`,
      session: null,
    };
  }
  const parsed = persistedOnboardingSession.safeParse(raw);
  if (!parsed.success) {
    return {
      ok: false,
      errorMessage: `Unexpected onboarding session response for ${actionLabel}.`,
      session: null,
    };
  }
  return onboardingSessionResult.parse({
    ok: true,
    errorMessage: null,
    session: sanitizeOnboardingSession(parsed.data),
  });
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
    // Revalidate live credential-writer availability before creating any
    // secret-bearing (`api_key` / `setup_token`) onboarding session so direct
    // plugin RPCs or capability drops after UI preflight cannot strand an
    // active awaiting session on a writerless server.
    if (input.mechanism === "api_key" || input.mechanism === "setup_token") {
      const capability = await readProviderConnections({ refresh: false }, env);
      if (!capability.reachable) {
        return {
          ok: false,
          errorMessage:
            "Could not confirm credential writer availability; no onboarding session was started.",
          session: null,
        };
      }
      if (capability.credential_writer_available !== true) {
        return {
          ok: false,
          errorMessage:
            "No authorized credential writer is configured on this host; no onboarding session was started.",
          session: null,
        };
      }
    }
    const reply = await orderUpPost("/api/v1/providers/onboarding/start", input, {
      timeoutMs: 10_000,
      env,
    });
    return parseOnboardingResponse(reply.status, reply.body, "start");
  } catch {
    return {
      ok: false,
      errorMessage: "Could not reach order-up-server for provider onboarding.",
      session: null,
    };
  }
}

export async function getProviderOnboarding(
  input: { session_id: string },
  env: NodeJS.ProcessEnv = process.env,
): Promise<OnboardingSessionResult> {
  try {
    const encoded = encodeURIComponent(input.session_id.trim());
    const reply = await orderUpGet(`/api/v1/providers/onboarding/${encoded}`, {
      timeoutMs: 8_000,
      env,
    });
    return parseOnboardingResponse(reply.status, reply.body, "status");
  } catch {
    return {
      ok: false,
      errorMessage: "Could not reach order-up-server for provider onboarding.",
      session: null,
    };
  }
}

const MAX_SANITIZE_INPUT_CHARS = 4096;

function isAsciiLetter(code: number): boolean {
  return (code >= 65 && code <= 90) || (code >= 97 && code <= 122);
}

function isAsciiAlnum(code: number): boolean {
  return isAsciiLetter(code) || (code >= 48 && code <= 57);
}

function isSchemeChar(code: number): boolean {
  // RFC 3986 scheme = ALPHA *( ALPHA / DIGIT / "+" / "-" / "." )
  return isAsciiAlnum(code) || code === 43 || code === 45 || code === 46;
}

function isWhitespaceCode(code: number): boolean {
  return (
    code <= 0x20 ||
    code === 0x7f ||
    code === 0x00a0 ||
    code === 0x1680 ||
    (code >= 0x2000 && code <= 0x200a) ||
    code === 0x2028 ||
    code === 0x2029 ||
    code === 0x202f ||
    code === 0x205f ||
    code === 0x3000 ||
    code === 0xfeff
  );
}

function isUrlHardTerminator(code: number): boolean {
  // Stop URL token scanning only at whitespace or ASCII delimiters that cannot
  // appear unescaped in a URL (double quotes, angle/curly brackets, backticks).
  // Valid URL punctuation (`;`, `,`, `'`, `(`, `)`, `:`, `@`, `[`, `]`) and
  // Unicode quotation marks (`‘`, `’`, `“`, `”`) stay inside the token so
  // internal apostrophes/punctuation cannot hide a query or authority delimiter;
  // enclosing quotes are trimmed only as paired outer wrappers in the scanner.
  return (
    isWhitespaceCode(code) ||
    code === 34 /* " */ ||
    code === 60 /* < */ ||
    code === 62 /* > */ ||
    code === 96 /* ` */ ||
    code === 123 /* { */ ||
    code === 125 /* } */
  );
}

function matchingClosingQuote(openCode: number): number {
  switch (openCode) {
    case 39 /* ' */:
      return 39 /* ' */;
    case 0x2018 /* ‘ */:
    case 0x2019 /* ’ */:
      return 0x2019 /* ’ */;
    case 0x201c /* “ */:
    case 0x201d /* ” */:
      return 0x201d /* ” */;
    default:
      return 0;
  }
}

function isTrailingProsePunctuation(code: number): boolean {
  return (
    code === 46 /* . */ ||
    code === 44 /* , */ ||
    code === 59 /* ; */ ||
    code === 58 /* : */ ||
    code === 33 /* ! */ ||
    code === 63 /* ? */
  );
}

function isEmbeddedRelativeDelimiter(code: number): boolean {
  // Match the outer scanner's non-alphanumeric, non-slash scheme-relative
  // boundary (including Unicode quotes `‘`/`’`/`“`/`”` and Markdown `_`/`~`/`*`
  // wrappers) while excluding ordinary path-segment characters (`-`, `.`, `/`)
  // so benign repeated-slash paths such as `/packages//@scope/name` stay intact.
  return (
    !isAsciiAlnum(code) &&
    code !== 47 /* / */ &&
    code !== 45 /* - */ &&
    code !== 46 /* . */
  );
}

// Recognizes when `//` at `slashIndex` inside a URL span begins an embedded
// absolute (`scheme://...`) or delimiter-separated scheme-relative (`//...`) URL
// rather than an ordinary repeated-slash path separator such as `/packages//@scope/name`.
function isEmbeddedUrlStart(text: string, slashIndex: number, minIndex: number): boolean {
  if (slashIndex <= minIndex) return false;
  const prev = text.charCodeAt(slashIndex - 1);
  if (prev === 58 /* : */) {
    let schemeStart = slashIndex - 1;
    while (schemeStart > minIndex && isSchemeChar(text.charCodeAt(schemeStart - 1))) {
      schemeStart--;
    }
    return schemeStart < slashIndex - 1 && isAsciiLetter(text.charCodeAt(schemeStart));
  }
  return isEmbeddedRelativeDelimiter(prev);
}

function isSensitiveUrlSpan(text: string, authorityStart: number, urlEnd: number): boolean {
  let inAuthority = true;
  for (let i = authorityStart; i < urlEnd; i++) {
    const code = text.charCodeAt(i);
    if (code === 63 /* ? */ || code === 35 /* # */) {
      return true;
    }
    if (code === 47 /* / */) {
      if (
        i + 1 < urlEnd &&
        text.charCodeAt(i + 1) === 47 /* // */ &&
        isEmbeddedUrlStart(text, i, authorityStart)
      ) {
        // Embedded `scheme://...` or delimiter-separated `//userinfo@host`
        // (including extra leading `/` or `\` such as
        // `https://one.example/path,https:///u:fixture@proxy.example/v1`) starts
        // a new authority; skip all contiguous `/` and `\` before scanning for `@`.
        inAuthority = true;
        i += 2;
        while (
          i < urlEnd &&
          (text.charCodeAt(i) === 47 /* / */ || text.charCodeAt(i) === 92 /* \ */)
        ) {
          i++;
        }
        i--;
      } else {
        inAuthority = false;
      }
      continue;
    }
    if (inAuthority && code === 64 /* @ */) {
      return true;
    }
  }
  return false;
}

function isSpecialNetworkScheme(schemeLower: string): boolean {
  return (
    schemeLower === "http" ||
    schemeLower === "https" ||
    schemeLower === "ws" ||
    schemeLower === "wss" ||
    schemeLower === "ftp"
  );
}

// Strictly O(N) linear URL scanner that consumes complete absolute (`scheme://...`)
// and scheme-relative (`//...`) URLs — including extra leading slashes on special
// network schemes (`https:///...`), valid internal punctuation (`;`, `,`, `'`, `)`,
// IPv6 brackets), and Markdown formatting wrappers (bold, italic, strike, inline
// code) — and redacts any URL carrying authority userinfo, a query string, or a
// fragment while preserving benign path `@` segments.
function redactSensitiveUrls(text: string): string {
  let searchFrom = 0;
  let emittedCursor = 0;
  let out = "";

  while (searchFrom < text.length) {
    const slashPos = text.indexOf("//", searchFrom);
    if (slashPos === -1) break;

    let urlStart = -1;
    let schemeLower = "";
    let isSchemeRelative = false;
    if (slashPos > 0 && text.charCodeAt(slashPos - 1) === 58 /* : */) {
      // Bound backward scan by `searchFrom` so every character is visited O(1) times total.
      let schemeStart = slashPos - 1;
      while (schemeStart > searchFrom && isSchemeChar(text.charCodeAt(schemeStart - 1))) {
        schemeStart--;
      }
      while (schemeStart < slashPos - 1 && !isAsciiLetter(text.charCodeAt(schemeStart))) {
        schemeStart++;
      }
      if (schemeStart < slashPos - 1) {
        urlStart = schemeStart;
        schemeLower = text.slice(schemeStart, slashPos - 1).toLowerCase();
      }
    }

    if (urlStart === -1) {
      // Scheme-relative `//`: accept at start of string or after any non-alphanumeric,
      // non-slash boundary (including whitespace, quotes, brackets, and Markdown emphasis).
      const prevCode = slashPos > 0 ? text.charCodeAt(slashPos - 1) : 0;
      if (slashPos === 0 || (!isAsciiAlnum(prevCode) && prevCode !== 47 /* / */)) {
        urlStart = slashPos;
        isSchemeRelative = true;
      }
    }

    if (urlStart === -1) {
      searchFrom = slashPos + 2;
      continue;
    }

    let authorityStart = slashPos + 2;
    // Per WHATWG URL parsing, special network schemes (http, https, ws, wss, ftp)
    // and scheme-relative URLs skip extra leading `/` or `\` before the authority.
    if (isSchemeRelative || isSpecialNetworkScheme(schemeLower)) {
      while (
        authorityStart < text.length &&
        (text.charCodeAt(authorityStart) === 47 /* / */ ||
          text.charCodeAt(authorityStart) === 92 /* \ */)
      ) {
        authorityStart++;
      }
    }
    let rawEnd = authorityStart;
    let openParens = 0;
    let closeParens = 0;
    let openBrackets = 0;
    let closeBrackets = 0;
    while (rawEnd < text.length && !isUrlHardTerminator(text.charCodeAt(rawEnd))) {
      const code = text.charCodeAt(rawEnd);
      if (code === 40 /* ( */) openParens++;
      else if (code === 41 /* ) */) closeParens++;
      else if (code === 91 /* [ */) openBrackets++;
      else if (code === 93 /* ] */) closeBrackets++;
      rawEnd++;
    }

    if (rawEnd === authorityStart) {
      searchFrom = authorityStart;
      continue;
    }

    // Detect immediate leading Markdown emphasis run (`*`, `_`, `~`) or enclosing
    // quote (`'`, `‘`, `’`, `“`, `”`), bounded by `searchFrom` to preserve O(N) total work.
    let leadChar = 0;
    let leadRun = 0;
    let leadCloseQuote = 0;
    if (urlStart > searchFrom) {
      const prev = text.charCodeAt(urlStart - 1);
      if (prev === 42 /* * */ || prev === 95 /* _ */ || prev === 126 /* ~ */) {
        leadChar = prev;
        let p = urlStart - 1;
        while (p >= searchFrom && text.charCodeAt(p) === leadChar) {
          leadRun++;
          p--;
        }
      } else {
        leadCloseQuote = matchingClosingQuote(prev);
      }
    }

    // Trim only unmatched closing brackets, matching outer wrappers, and trailing
    // end-of-token prose punctuation in O(1) per trimmed char.
    let urlEnd = rawEnd;
    let trimmedEmphasis = false;
    let trimmedQuote = false;
    while (urlEnd > authorityStart) {
      const last = text.charCodeAt(urlEnd - 1);
      if (last === 41 /* ) */ && closeParens > openParens) {
        closeParens--;
        urlEnd--;
        continue;
      }
      if (last === 93 /* ] */ && closeBrackets > openBrackets) {
        closeBrackets--;
        urlEnd--;
        continue;
      }
      if (leadCloseQuote !== 0 && last === leadCloseQuote && !trimmedQuote) {
        trimmedQuote = true;
        urlEnd--;
        continue;
      }
      if (leadRun > 0 && !trimmedEmphasis && urlEnd - leadRun >= authorityStart) {
        let matches = true;
        for (let k = 0; k < leadRun; k++) {
          if (text.charCodeAt(urlEnd - 1 - k) !== leadChar) {
            matches = false;
            break;
          }
        }
        if (matches) {
          trimmedEmphasis = true;
          urlEnd -= leadRun;
          continue;
        }
      }
      if (isTrailingProsePunctuation(last)) {
        urlEnd--;
        continue;
      }
      break;
    }

    if (urlEnd > authorityStart && isSensitiveUrlSpan(text, authorityStart, urlEnd)) {
      out += text.slice(emittedCursor, urlStart) + "[redacted-url]";
      emittedCursor = urlEnd;
    }

    searchFrom = Math.max(urlEnd, authorityStart);
  }

  if (emittedCursor === 0) return text;
  return out + text.slice(emittedCursor);
}

function trimTrailingHighSurrogate(text: string): string {
  if (text.length === 0) return text;
  const last = text.charCodeAt(text.length - 1);
  return last >= 0xd800 && last <= 0xdbff ? text.slice(0, -1) : text;
}

type BoundedScrubInput =
  | { kind: "ok"; bounded: string; truncated: boolean }
  | { kind: "oversized_opaque_token" };

function boundForRegexScrubbing(text: string): BoundedScrubInput {
  if (text.length <= MAX_SANITIZE_INPUT_CHARS) {
    return { kind: "ok", bounded: text, truncated: false };
  }
  let cut = MAX_SANITIZE_INPUT_CHARS;
  // Never slice a non-whitespace token in half at the bound: if the cut falls
  // inside a token, back up to the preceding whitespace. If the first token
  // itself exceeds MAX_SANITIZE_INPUT_CHARS (no preceding whitespace), fail
  // closed to the fallback instead of exposing any prefix of an opaque token.
  if (!isWhitespaceCode(text.charCodeAt(cut))) {
    let ws = cut - 1;
    while (ws > 0 && !isWhitespaceCode(text.charCodeAt(ws))) {
      ws--;
    }
    if (ws === 0) {
      return { kind: "oversized_opaque_token" };
    }
    cut = ws;
  }
  const bounded = trimTrailingHighSurrogate(text.slice(0, cut)).trimEnd();
  if (!bounded) {
    return { kind: "oversized_opaque_token" };
  }
  return { kind: "ok", bounded, truncated: true };
}

function sanitizeClientErrorMessage(raw: string, fallback: string): string {
  const collapsed = raw.replace(/[\r\n\t]+/g, " ").trim();
  if (!collapsed) return fallback;
  // Bound the original input BEFORE any length-reducing redaction so an oversized
  // opaque token (such as `privatePrefix!//u:p@` + 5000 chars) cannot shrink below
  // MAX_SANITIZE_INPUT_CHARS and expose its prefix instead of failing closed.
  const boundedInput = boundForRegexScrubbing(collapsed);
  if (boundedInput.kind === "oversized_opaque_token") {
    return fallback;
  }
  const { bounded, truncated } = boundedInput;
  const scrubbed = redactSensitiveUrls(
    scrubCatchupText(redactSensitiveUrls(bounded))
      // Scrub quoted/unquoted Bearer tokens and key-value credential assignments
      // before displaying in the UI.
      .replace(/\bBearer\s+["']?[A-Za-z0-9._~+/=-]+["']?/gi, "Bearer [redacted]")
      .replace(
        /\b(?:access_token|refresh_token|id_token|client_secret|api[_-]?key|token|secret|password)\s*[:=]\s*["']?[^\s"',;}\])]+["']?/gi,
        "[redacted]",
      ),
  );
  if (scrubbed.length > 240) {
    return `${trimTrailingHighSurrogate(scrubbed.slice(0, 237))}...`;
  }
  return truncated ? `${scrubbed}...` : scrubbed;
}

function extractStrictJsonErrorMessage(body: string, fallback: string): string {
  try {
    const parsed = JSON.parse(body) as { error?: unknown };
    if (typeof parsed?.error === "string" && parsed.error.trim().length > 0) {
      return sanitizeClientErrorMessage(parsed.error, fallback);
    }
  } catch {
    // Malformed non-2xx body: never echo raw diagnostics to the client.
  }
  return fallback;
}

// Exceeds order-up-server's 30s server-side Maple logout timeout so a slow native
// logout after a committed disconnect does not look like a client timeout.
export const DISCONNECT_TIMEOUT_MS = 45_000;

export async function disconnectProvider(
  input: { provider_id: string; uses?: ConnectionUse[]; force?: boolean },
  env: NodeJS.ProcessEnv = process.env,
): Promise<DisconnectProviderResult> {
  try {
    const encoded = encodeURIComponent(input.provider_id.trim());
    const payload: Record<string, unknown> = {};
    if (input.uses && input.uses.length > 0) payload.uses = input.uses;
    if (input.force) payload.force = true;
    const reply = await orderUpPost(`/api/v1/providers/${encoded}/disconnect`, payload, {
      timeoutMs: DISCONNECT_TIMEOUT_MS,
      env,
    });
    if (reply.status < 200 || reply.status >= 300) {
      const fallback = `order-up-server rejected provider disconnect (HTTP ${reply.status}).`;
      return {
        ok: false,
        conflict: reply.status === 409,
        errorMessage: extractStrictJsonErrorMessage(reply.body, fallback),
        outcome: null,
      };
    }
    let decoded: unknown;
    try {
      decoded = JSON.parse(reply.body);
    } catch {
      return {
        ok: false,
        conflict: false,
        errorMessage: "Received malformed disconnect response from order-up-server.",
        outcome: null,
      };
    }
    const parsed = providerDisconnectOutcome.safeParse(decoded);
    if (!parsed.success) {
      return {
        ok: false,
        conflict: false,
        errorMessage: "Unexpected disconnect response from order-up-server.",
        outcome: null,
      };
    }
    return { ok: true, conflict: false, errorMessage: null, outcome: parsed.data };
  } catch {
    return {
      ok: false,
      conflict: false,
      errorMessage:
        "Timed out or lost connection waiting for disconnect confirmation; refreshing provider status to verify whether disconnect completed.",
      outcome: null,
    };
  }
}

export async function submitProviderOnboarding(
  input: {
    session_id: string;
    api_key?: string;
    account_label?: string;
    verify_coding?: boolean;
    retry_verification?: boolean;
    stage_replacement?: boolean;
    model?: string;
  },
  env: NodeJS.ProcessEnv = process.env,
): Promise<OnboardingSessionResult> {
  try {
    // Revalidate live credential-writer availability before forwarding any raw
    // secret to `order-up-server` (server-side `/onboarding/start` succeeds even
    // without a writer). Secret-free verification retries (`api_key === undefined`)
    // bypass this gate so saved-credential retries remain available.
    if (input.api_key !== undefined) {
      const capability = await readProviderConnections({ refresh: false }, env);
      if (!capability.reachable) {
        return {
          ok: false,
          errorMessage: "Could not confirm credential writer availability; no secret was sent.",
          session: null,
        };
      }
      if (capability.credential_writer_available !== true) {
        // Best-effort cancel the capability-blocked awaiting session so it does
        // not linger active on a writerless server and block future attempts.
        try {
          await cancelProviderOnboarding({ session_id: input.session_id }, env);
        } catch {
          // Session may already be terminal.
        }
        return {
          ok: false,
          errorMessage:
            "No authorized credential writer is configured on this host; no secret was sent.",
          session: null,
        };
      }
    }
    const { session_id, ...payload } = input;
    const isSecretSubmit = input.api_key !== undefined;
    const encoded = encodeURIComponent(session_id.trim());
    const reply = await orderUpPost(`/api/v1/providers/onboarding/${encoded}/submit`, payload, {
      timeoutMs: 190_000,
      env,
    });
    return parseOnboardingResponse(reply.status, reply.body, isSecretSubmit ? "submit" : "retry");
  } catch {
    return {
      ok: false,
      errorMessage: "Could not reach order-up-server for provider onboarding.",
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
    return parseOnboardingResponse(reply.status, reply.body, "cancel");
  } catch {
    return {
      ok: false,
      errorMessage: "Could not reach order-up-server for provider onboarding.",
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
export const providerDisconnectHandler = (input: {
  provider_id: string;
  uses?: ConnectionUse[];
  force?: boolean;
}) => disconnectProvider(input);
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
  stage_replacement?: boolean;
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
