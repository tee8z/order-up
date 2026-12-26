import { useMemo, useState } from "react";
import { Pressable, Text, TextInput, View } from "react-native";
import { useRpc, type PluginScreenProps } from "@getpaseo/plugin/client";
import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import {
  benchmarkReliability,
  formatElapsedMs,
  formatPctValue,
  formatTokenCount,
  orderUpEvalCatalog,
  orderUpEvalPreflight,
  evalBlockerMessage,
  orderUpEvalRunDetail,
  orderUpEvalRuns,
  orderUpLaunchEval,
  orderUpModelsPerformance,
  orderUpProviders,
  orderUpSchedule,
  scheduleAccess,
  type EvalKind,
  type EvalRunRecord,
  type ModelPerformanceRow,
} from "../shared/ops-api";
import { orderUpAutonomy } from "../shared/autonomy";
import { VerifiedAutonomyPanel } from "./autonomy-panel";
import { ChitDivider, EXCLUSIVE_TINT, HEAT_LAMP_TINT, PASS_BRASS, PassButton, exclusiveAccent, passBrassText } from "./pass-ui";
import { formatObservedTime } from "./plugin-views";
import { formatProviderModel, normalizedProviderDisplayName } from "./provider-format";

type Colors = PluginScreenProps["theme"]["colors"];

const WINDOWS = [
  { days: 7, label: "7d" },
  { days: 14, label: "14d" },
  { days: 30, label: "30d" },
] as const;

function Pill({ label, color, c }: { label: string; color: string; c: Colors }) {
  return (
    <View
      style={{
        paddingHorizontal: 7,
        paddingVertical: 2,
        borderRadius: 6,
        borderWidth: 1,
        borderColor: color,
        backgroundColor: c.surface2,
        marginRight: 6,
        marginBottom: 4,
      }}
    >
      <Text style={{ color, fontSize: 11, fontWeight: "700" }}>{label}</Text>
    </View>
  );
}

function KpiCard({
  eyebrow,
  value,
  sub,
  tone,
  tint,
  compact,
  c,
}: {
  eyebrow: string;
  value: string;
  sub: string;
  tone: string;
  tint?: string;
  compact: boolean;
  c: Colors;
}) {
  return (
    <View
      style={{
        flex: 1,
        minWidth: compact ? "46%" : 190,
        backgroundColor: tint ?? c.surface1,
        borderRadius: 10,
        padding: 11,
        marginRight: 8,
        marginBottom: 8,
        borderWidth: 1,
        borderTopWidth: 3,
        borderColor: c.border,
        borderTopColor: tone,
      }}
    >
      <Text style={{ color: c.foregroundMuted, fontSize: 10.5, fontWeight: "700", letterSpacing: 0.6 }}>
        {eyebrow}
      </Text>
      <Text style={{ color: c.foreground, fontSize: 18, fontWeight: "800", marginTop: 3 }}>
        {value}
      </Text>
      <Text style={{ color: c.foregroundMuted, fontSize: 11.5, marginTop: 2 }} numberOfLines={2}>
        {sub}
      </Text>
    </View>
  );
}

function rateColor(pct: number | null | undefined, c: Colors): string {
  if (pct == null || !Number.isFinite(pct)) return c.foregroundMuted;
  if (pct >= 80) return c.statusSuccess;
  if (pct >= 60) return c.statusWarning;
  return c.statusDanger;
}

function statusColor(status: EvalRunRecord["status"], c: Colors): string {
  switch (status) {
    case "completed":
      return c.statusSuccess;
    case "running":
    case "queued":
      return c.accent;
    case "failed":
      return c.statusDanger;
    default:
      return c.foregroundMuted;
  }
}

function ModelScorecardCard({
  row,
  c,
}: {
  row: ModelPerformanceRow;
  c: Colors;
}) {
  const providerName = normalizedProviderDisplayName(row.provider);
  const benchProfiles =
    row.benchmark_profiles.length > 0
      ? row.benchmark_profiles
      : row.latest_benchmark
        ? [row.latest_benchmark]
        : [];
  const rev = row.latest_review_eval;
  const revClean = rev
    ? rev.false_holds === 0 && rev.defects_passed === 0 && rev.errors === 0
    : false;

  return (
    <View
      style={{
        backgroundColor: c.surface1,
        borderRadius: 10,
        padding: 12,
        marginBottom: 8,
        borderWidth: 1,
        borderColor: c.border,
        borderLeftWidth: 4,
        borderLeftColor:
          row.coding_pass_rate_pct != null
            ? rateColor(row.coding_pass_rate_pct, c)
            : row.latest_benchmark
              ? rateColor(row.latest_benchmark.pass_rate_pct, c)
              : PASS_BRASS,
      }}
    >
      <View
        style={{
          flexDirection: "row",
          flexWrap: "wrap",
          justifyContent: "space-between",
          alignItems: "center",
        }}
      >
        <View style={{ flexDirection: "row", flexWrap: "wrap", alignItems: "center", flex: 1, marginRight: 8 }}>
          <Text style={{ color: c.foreground, fontSize: 14.5, fontWeight: "700", marginRight: 6 }}>
            {providerName}
          </Text>
          <Text style={{ color: c.accent, fontSize: 13, fontWeight: "600" }}>{row.model}</Text>
        </View>
        <Text style={{ color: c.foregroundMuted, fontSize: 11 }}>
          {[
            row.coding_runs > 0 ? `${row.coding_runs} runs` : null,
            row.review_rounds > 0 ? `${row.review_rounds} reviews` : null,
            row.gates > 0 ? `${row.gates} gates` : null,
          ]
            .filter(Boolean)
            .join(" · ") || "Eval only"}
        </Text>
      </View>

      <ChitDivider marginVertical={6} />

      {/* Live telemetry row */}
      <View style={{ flexDirection: "row", flexWrap: "wrap", alignItems: "center" }}>
        {row.coding_runs > 0 && (
          <Pill
            label={`Coding ${formatPctValue(row.coding_pass_rate_pct)} (${row.coding_verified}/${row.coding_runs})`}
            color={rateColor(row.coding_pass_rate_pct, c)}
            c={c}
          />
        )}
        {row.review_rounds > 0 && (
          <Pill
            label={`Review ${row.review_passed} pass · ${row.review_held} held`}
            color={c.accent}
            c={c}
          />
        )}
        {row.gates > 0 && (
          <Pill
            label={`Gates ${formatPctValue(row.gate_pass_rate_pct)}${row.hung_gates > 0 ? ` · ${row.hung_gates} hung` : ""}`}
            color={rateColor(row.gate_pass_rate_pct, c)}
            c={c}
          />
        )}
        {row.advisor_rounds > 0 && (
          <Pill
            label={`Advisor ${row.advisor_rounds} calls${row.advisor_rescue_rate_pct != null ? ` · ${formatPctValue(row.advisor_rescue_rate_pct)} rescue` : ""}`}
            color={passBrassText(c)}
            c={c}
          />
        )}
        {row.recon_rounds > 0 && (
          <Pill
            label={`Recon ${row.recon_succeeded}/${row.recon_rounds}`}
            color={c.foregroundMuted}
            c={c}
          />
        )}
      </View>

      {/* Persisted Eval & Benchmark scores */}
      {(rev || benchProfiles.length > 0) && (
        <View style={{ marginTop: 4 }}>
          {rev && (
            <View style={{ flexDirection: "row", flexWrap: "wrap", alignItems: "center", marginTop: 2 }}>
              <Pill
                label={`Sous Chef Eval (${rev.role}): ${rev.false_holds} false hold · ${rev.defects_passed} missed defect`}
                color={
                  revClean
                    ? c.statusSuccess
                    : rev.defects_passed > 0
                      ? c.statusDanger
                      : c.statusWarning
                }
                c={c}
              />
              <Text style={{ color: c.foregroundMuted, fontSize: 11.5, marginBottom: 4 }}>
                {rev.trials} cases · avg {formatElapsedMs(rev.avg_elapsed_ms)}
                {rev.location_misses > 0 ? ` · ${rev.location_misses} loc miss` : ""}
              </Text>
            </View>
          )}
          {benchProfiles.map((bp) => (
            <View
              key={`${bp.suite_slug}:${bp.profile_id}:${bp.eval_run_id}`}
              style={{ flexDirection: "row", flexWrap: "wrap", alignItems: "center", marginTop: 2 }}
            >
              <Pill
                label={`Bench ${bp.suite_slug} [${bp.topology ?? bp.profile_id}]: ${formatPctValue(bp.pass_rate_pct)} (${bp.passed}/${bp.trials})`}
                color={rateColor(bp.pass_rate_pct, c)}
                c={c}
              />
              <Text style={{ color: c.foregroundMuted, fontSize: 11.5, marginBottom: 4 }}>
                avg {formatElapsedMs(bp.avg_elapsed_ms)} · {formatTokenCount(bp.total_tokens)} tok
                {bp.advisor_calls > 0
                  ? ` · advisor ${bp.advisor_calls} (${bp.advisor_rescued} rescued)`
                  : ""}
              </Text>
            </View>
          ))}
        </View>
      )}
    </View>
  );
}

function RunTrialsInspector({
  hostId,
  runId,
  runStatus,
  c,
}: {
  hostId: string;
  runId: string;
  runStatus: EvalRunRecord["status"];
  c: Colors;
}) {
  const askDetail = useRpc(orderUpEvalRunDetail);
  const detailQuery = useQuery({
    queryKey: ["order-up.evals.detail", hostId, runId],
    queryFn: () => askDetail({ id: runId }),
    refetchInterval: runStatus === "running" || runStatus === "queued" ? 5_000 : false,
  });

  if (detailQuery.isLoading) {
    return (
      <Text style={{ color: c.foregroundMuted, fontSize: 12, marginTop: 6 }}>
        Loading trial breakdown…
      </Text>
    );
  }
  if (!detailQuery.data?.reachable) {
    return (
      <Text style={{ color: c.statusWarning, fontSize: 12, marginTop: 6 }}>
        {detailQuery.data?.errorMessage ?? "Could not load trials."}
      </Text>
    );
  }
  const { run, trials } = detailQuery.data;
  const reliability = run?.kind === "benchmark" ? benchmarkReliability(run.summary_json) : [];
  if (trials.length === 0) {
    return (
      <Text style={{ color: c.foregroundMuted, fontSize: 12, marginTop: 6 }}>
        No trial rows recorded yet.
      </Text>
    );
  }

  return (
    <View
      style={{
        marginTop: 8,
        padding: 8,
        borderRadius: 8,
        backgroundColor: c.surface0,
        borderWidth: 1,
        borderColor: c.border,
      }}
    >
      {reliability.length > 0 && (
        <Text style={{ color: c.foregroundMuted, fontSize: 12, fontWeight: "700" }}>
          Reliability · {run?.repeats} runs per task
        </Text>
      )}
      {reliability.map((row) => (
        <Text key={row.profile} style={{ color: c.foregroundMuted, fontSize: 12, marginBottom: 8 }}>
          <Text style={{ fontWeight: "700" }}>{row.profile}{"\n"}</Text>
          {row.text}
        </Text>
      ))}
      <Text
        style={{
          color: c.foregroundMuted,
          fontSize: 10.5,
          fontWeight: "700",
          letterSpacing: 0.6,
          marginBottom: 4,
        }}
      >
        TRIALS ({trials.length})
      </Text>
      {trials.map((t, idx) => {
        const tone = t.passed
          ? c.statusSuccess
          : t.defect_passed
            ? c.statusDanger
            : c.statusWarning;
        return (
          <View
            key={t.id}
            style={{
              borderTopWidth: idx === 0 ? 0 : 1,
              borderTopColor: c.border,
              paddingVertical: 6,
            }}
          >
            <View style={{ flexDirection: "row", flexWrap: "wrap", justifyContent: "space-between", alignItems: "center" }}>
              <View style={{ flexDirection: "row", flexWrap: "wrap", alignItems: "center", flex: 1, marginRight: 6 }}>
                <Text style={{ color: tone, fontSize: 12, fontWeight: "800", marginRight: 6 }}>
                  {t.passed ? "✓" : "✗"}
                </Text>
                <Text style={{ color: c.foreground, fontSize: 12.5, fontWeight: "700", marginRight: 6 }}>
                  {t.case_id}
                </Text>
                <Text style={{ color: c.foregroundMuted, fontSize: 11.5 }}>
                  {t.profile_id}
                  {t.topology ? ` (${t.topology})` : ""} ·{" "}
                  {formatProviderModel(t.provider, t.model)}
                </Text>
              </View>
              <Text style={{ color: c.foregroundMuted, fontSize: 11 }}>
                {formatElapsedMs(t.elapsed_ms)}
                {t.total_tokens > 0 ? ` · ${formatTokenCount(t.total_tokens)} tok` : ""}
              </Text>
            </View>
            <Text style={{ color: tone, fontSize: 11.5, marginTop: 2 }}>
              {[
                `outcome: ${t.outcome}`,
                t.false_hold ? "FALSE HOLD" : null,
                t.defect_passed ? "MISSED DEFECT" : null,
                t.expected_location_missed ? "location missed" : null,
                t.advisor_calls > 0
                  ? `advisor ${t.advisor_calls} call${t.advisor_calls === 1 ? "" : "s"}${t.advisor_rescued ? " (rescued)" : ""}`
                  : null,
              ]
                .filter(Boolean)
                .join(" · ")}
            </Text>
          </View>
        );
      })}
    </View>
  );
}

export function EvalsView({
  hostId,
  compact,
  openProviders,
  openWebEvals,
  c,
}: {
  hostId: string;
  compact: boolean;
  openProviders?: () => void;
  openWebEvals?: () => void;
  c: Colors;
}) {
  const askCatalog = useRpc(orderUpEvalCatalog);
  const askRuns = useRpc(orderUpEvalRuns);
  const askAutonomy = useRpc(orderUpAutonomy);
  const askPerf = useRpc(orderUpModelsPerformance);
  const askProviders = useRpc(orderUpProviders);
  const askSchedule = useRpc(orderUpSchedule);
  const launchEval = useRpc(orderUpLaunchEval);
  const cache = useQueryClient();

  const [days, setDays] = useState<number>(14);
  const [showCatalog, setShowCatalog] = useState(false);
  const [kindFilter, setKindFilter] = useState<"all" | EvalKind>("all");
  const [showReviewerCases, setShowReviewerCases] = useState(false);
  const [expandedSuite, setExpandedSuite] = useState<Record<string, boolean>>({});
  const [expandedRunId, setExpandedRunId] = useState<string | null>(null);

  // Launcher state
  const [showLauncher, setShowLauncher] = useState(false);
  const [launchKind, setLaunchKind] = useState<EvalKind>("review_eval");
  const [baselineProvider, setBaselineProvider] = useState("");
  const [baselineModel, setBaselineModel] = useState("");
  const [challengerProvider, setChallengerProvider] = useState("");
  const [challengerModel, setChallengerModel] = useState("");
  const [caseId, setCaseId] = useState("");
  const [suiteSlug, setSuiteSlug] = useState("");
  const [targetId, setTargetId] = useState("");
  const [repeats, setRepeats] = useState("1");
  const [launchNotice, setLaunchNotice] = useState("");

  const askPreflight = useRpc(orderUpEvalPreflight);
  const preflight = useQuery({
    queryKey: ["order-up.evals.preflight", hostId],
    queryFn: () => askPreflight({}),
    enabled: showLauncher,
    refetchInterval: showLauncher ? 15000 : false,
    retry: false,
  });
  const blocked = preflight.isError ? "Could not check evaluation availability."
    : preflight.data ? evalBlockerMessage(preflight.data, launchKind) : "Checking availability…";

  const catalogQuery = useQuery({
    queryKey: ["order-up.evals.catalog", hostId],
    queryFn: () => askCatalog({}),
    staleTime: 60_000,
  });

  const runsQuery = useQuery({
    queryKey: ["order-up.evals.runs", hostId, kindFilter],
    queryFn: () =>
      askRuns({ kind: kindFilter === "all" ? undefined : kindFilter, limit: 40 }),
    refetchInterval: (q) =>
      (q.state.data?.summary.running_runs ?? 0) > 0 ? 5_000 : 30_000,
  });

  const perfQuery = useQuery({
    queryKey: ["order-up.models.performance", hostId, days, 48],
    queryFn: () => askPerf({ days, hours: 48 }),
    refetchInterval: 45_000,
  });

  const autonomyQuery = useQuery({
    queryKey: ["order-up.autonomy", hostId, days],
    queryFn: () => askAutonomy({ window_days: days }),
    refetchInterval: 45_000,
  });

  const providersQuery = useQuery({
    queryKey: ["order-up.providers", hostId],
    queryFn: () => askProviders({ refresh: false }),
    staleTime: 60_000,
  });

  const scheduleQuery = useQuery({
    queryKey: ["order-up.schedule", hostId],
    queryFn: () => askSchedule({}),
    refetchInterval: 45_000,
  });

  const launchMutation = useMutation({
    mutationFn: () => {
      if (launchKind === "review_eval") {
        return launchEval({
          kind: "review_eval",
          baseline_provider: baselineProvider.trim() || undefined,
          baseline_model: baselineModel.trim() || undefined,
          challenger_provider: challengerProvider.trim() || undefined,
          challenger_model: challengerModel.trim() || undefined,
          case_id: caseId.trim() || undefined,
        });
      }
      const suite =
        suiteSlug.trim() || catalogQuery.data?.benchmark_suites[0]?.slug || undefined;
      const defaultTarget =
        catalogQuery.data?.benchmark_suites.find((s) => s.slug === suite)?.default_target ??
        undefined;
      const repNum = Number.parseInt(repeats, 10);
      return launchEval({
        kind: "benchmark",
        suite_slug: suite,
        target_id: targetId.trim() || defaultTarget || undefined,
        repeats: Number.isFinite(repNum) && repNum >= 1 && repNum <= 5 ? repNum : 1,
      });
    },
    onSuccess: (res) => {
      if (res.ok && res.run) {
        setLaunchNotice(`Started ${res.run.title} (${res.run.id.slice(0, 8)}).`);
        setShowLauncher(false);
        void cache.invalidateQueries({ queryKey: ["order-up.evals.runs", hostId] });
        void cache.invalidateQueries({ queryKey: ["order-up.models.performance", hostId] });
      } else {
        setLaunchNotice(res.errorMessage ?? "Failed to launch eval.");
      }
    },
    onError: (err: Error) => {
      setLaunchNotice(err.message);
    },
  });

  const enrolledProviders = providersQuery.data?.agents?.order ?? [];
  const access = scheduleAccess(scheduleQuery.data);
  const canMutate = access.canMutate;
  const reviewEvalReady = Boolean(
    baselineProvider.trim() &&
      baselineModel.trim() &&
      challengerProvider.trim() &&
      challengerModel.trim(),
  );
  const openLauncherWithDefaults = () => {
    const agents = providersQuery.data?.agents;
    if (!baselineProvider.trim()) {
      const defBaseProv = agents?.effective_reviewer?.provider ?? enrolledProviders[0] ?? "";
      const defBaseMod =
        agents?.effective_reviewer?.model ??
        agents?.provider_info?.[defBaseProv]?.review_model ??
        agents?.provider_info?.[defBaseProv]?.coding_model ??
        "";
      if (defBaseProv) setBaselineProvider(defBaseProv);
      if (defBaseMod) setBaselineModel(defBaseMod);
    }
    if (!challengerProvider.trim()) {
      const defChalProv =
        agents?.effective_coder?.provider ??
        enrolledProviders.find((p) => p !== (agents?.effective_reviewer?.provider ?? enrolledProviders[0])) ??
        enrolledProviders[0] ??
        "";
      const defChalMod =
        agents?.effective_coder?.model ??
        agents?.provider_info?.[defChalProv]?.review_model ??
        agents?.provider_info?.[defChalProv]?.coding_model ??
        "";
      if (defChalProv) setChallengerProvider(defChalProv);
      if (defChalMod) setChallengerModel(defChalMod);
    }
    setShowLauncher((v) => !v);
  };
  const reviewerCatalog = catalogQuery.data?.reviewer_eval ?? null;
  const suites = catalogQuery.data?.benchmark_suites ?? [];
  const perf = perfQuery.data;
  const runs = runsQuery.data?.runs ?? [];
  const summary = runsQuery.data?.summary ?? perf?.eval_summary;

  const cleanCases = useMemo(
    () => (reviewerCatalog?.cases ?? []).filter((item) => item.kind === "clean"),
    [reviewerCatalog],
  );
  const defectCases = useMemo(
    () => (reviewerCatalog?.cases ?? []).filter((item) => item.kind !== "clean"),
    [reviewerCatalog],
  );

  const brassText = passBrassText(c);
  const excl = exclusiveAccent(c);
  const inputStyle = {
    color: c.foreground,
    backgroundColor: c.surface0,
    borderWidth: 1,
    borderColor: c.border,
    borderRadius: 7,
    minHeight: 44,
    paddingHorizontal: 10,
    paddingVertical: 8,
    fontSize: 13,
    marginTop: 4,
    marginBottom: 8,
  };

  return (
    <View>
      {/* Top toolbar */}
      <View
        style={{
          flexDirection: "row",
          flexWrap: "wrap",
          justifyContent: "space-between",
          alignItems: "center",
          marginBottom: 12,
        }}
      >
        <View style={{ flexDirection: "row", flexWrap: "wrap", alignItems: "center" }}>
          <View accessibilityRole="tablist" style={{ flexDirection: "row", flexWrap: "wrap", alignItems: "center" }}>
            {WINDOWS.map((w) => {
              const active = days === w.days;
              return (
                <Pressable
                  key={w.days}
                  accessibilityRole="tab"
                  accessibilityState={{ selected: active }}
                  onPress={() => setDays(w.days)}
                  style={({ pressed }) => ({
                    minHeight: 44,
                    minWidth: 44,
                    justifyContent: "center",
                    alignItems: "center",
                    paddingHorizontal: 12,
                    borderRadius: 7,
                    marginRight: 6,
                    marginBottom: 4,
                    backgroundColor: active ? c.surface2 : "transparent",
                    borderWidth: 1,
                    borderColor: active ? c.accent : c.border,
                    opacity: pressed ? 0.72 : 1,
                  })}
                >
                  <Text
                    style={{
                      color: active ? c.foreground : c.foregroundMuted,
                      fontSize: 12.5,
                      fontWeight: active ? "700" : "500",
                    }}
                  >
                    {w.label}
                  </Text>
                </Pressable>
              );
            })}
          </View>
          {canMutate ? (
            <Pressable
              accessibilityRole="button"
              accessibilityState={{ expanded: showLauncher }}
              onPress={openLauncherWithDefaults}
              style={({ pressed }) => ({
                minHeight: 44,
                minWidth: 44,
                justifyContent: "center",
                paddingHorizontal: 14,
                borderRadius: 7,
                marginRight: 6,
                marginBottom: 4,
                backgroundColor: showLauncher ? c.surface2 : c.accent,
                borderWidth: 1,
                borderColor: c.accent,
                opacity: pressed ? 0.72 : 1,
              })}
            >
              <Text
                style={{
                  color: showLauncher ? c.foreground : c.accentForeground,
                  fontSize: 12.5,
                  fontWeight: "700",
                }}
              >
                {showLauncher ? "✕ Close launcher" : "▶ Run eval"}
              </Text>
            </Pressable>
          ) : (
            <Pill
              label={access.label}
              color={access.reason === "read_only" || access.reason === "loading" ? c.foregroundMuted : c.statusWarning}
              c={c}
            />
          )}
        </View>
        <View style={{ flexDirection: "row", flexWrap: "wrap", alignItems: "center" }}>
          {openProviders && (
            <Pressable
              accessibilityRole="button"
              onPress={openProviders}
              style={({ pressed }) => ({
                minHeight: 44,
                justifyContent: "center",
                paddingHorizontal: 8,
                marginRight: 6,
                opacity: pressed ? 0.72 : 1,
              })}
            >
              <Text style={{ color: c.foregroundMuted, fontSize: 12, fontWeight: "600" }}>
                Providers →
              </Text>
            </Pressable>
          )}
          {openWebEvals && (
            <Pressable
              accessibilityRole="button"
              hitSlop={4}
              onPress={openWebEvals}
              style={({ pressed }) => ({
                minHeight: 44,
                justifyContent: "center",
                paddingHorizontal: 8,
                opacity: pressed ? 0.72 : 1,
              })}
            >
              <Text style={{ color: c.accent, fontSize: 12, fontWeight: "600" }}>
                Open web /evals ↗
              </Text>
            </Pressable>
          )}
        </View>
      </View>

      {!!launchNotice && (
        <View
          accessibilityLiveRegion="polite"
          style={{
            backgroundColor: c.surface1,
            borderRadius: 8,
            padding: 10,
            marginBottom: 12,
            borderWidth: 1,
            borderColor: c.accent,
            borderLeftWidth: 4,
            borderLeftColor: c.accent,
            flexDirection: "row",
            justifyContent: "space-between",
            alignItems: "center",
          }}
        >
          <Text style={{ color: c.foreground, fontSize: 12.5, flex: 1, marginRight: 8 }}>
            {launchNotice}
          </Text>
          <Pressable
            accessibilityRole="button"
            accessibilityLabel="Dismiss eval notice"
            onPress={() => setLaunchNotice("")}
            style={({ pressed }) => ({
              minHeight: 44,
              minWidth: 44,
              justifyContent: "center",
              alignItems: "center",
              paddingHorizontal: 8,
              opacity: pressed ? 0.72 : 1,
            })}
          >
            <Text style={{ color: c.accent, fontSize: 12, fontWeight: "700" }}>Dismiss</Text>
          </Pressable>
        </View>
      )}

      {/* On-demand eval launcher */}
      {canMutate && showLauncher && (
        <View
          style={{
            backgroundColor: c.surface1,
            borderRadius: 10,
            padding: 12,
            marginBottom: 14,
            borderWidth: 1,
            borderColor: c.accent,
            borderLeftWidth: 4,
            borderLeftColor: c.accent,
          }}
        >
          <Text
            style={{
              color: c.foregroundMuted,
              fontSize: 11,
              fontWeight: "700",
              letterSpacing: 0.7,
              marginBottom: 8,
            }}
          >
            LAUNCH ON-DEMAND EVALUATION
          </Text>
          <View accessibilityRole="tablist" style={{ flexDirection: "row", flexWrap: "wrap", marginBottom: 8 }}>
            {(
              [
                { id: "review_eval", label: "Sous Chef Eval (12 labeled diffs)" },
                { id: "benchmark", label: "Coding Benchmark (pinned-SHA tasks)" },
              ] as const
            ).map((opt) => {
              const active = launchKind === opt.id;
              return (
                <Pressable
                  key={opt.id}
                  accessibilityRole="tab"
                  accessibilityState={{ selected: active }}
                  onPress={() => setLaunchKind(opt.id)}
                  style={({ pressed }) => ({
                    minHeight: 44,
                    justifyContent: "center",
                    paddingHorizontal: 12,
                    borderRadius: 7,
                    marginRight: 8,
                    marginBottom: 4,
                    backgroundColor: active ? c.surface2 : "transparent",
                    borderWidth: 1,
                    borderColor: active ? c.accent : c.border,
                    opacity: pressed ? 0.72 : 1,
                  })}
                >
                  <Text
                    style={{
                      color: active ? c.foreground : c.foregroundMuted,
                      fontSize: 12,
                      fontWeight: active ? "700" : "500",
                    }}
                  >
                    {opt.label}
                  </Text>
                </Pressable>
              );
            })}
          </View>

          {launchKind === "review_eval" ? (
            <View>
              <Text style={{ color: c.foregroundMuted, fontSize: 11.5 }}>
                Compare baseline vs challenger reviewer across the 12 labeled diff cases (all 4
                provider/model fields required). Quick-fill from enrolled providers:
              </Text>
              {enrolledProviders.length > 0 && (
                <View style={{ marginTop: 4, marginBottom: 6 }}>
                  <Text style={{ color: c.foregroundMuted, fontSize: 11, fontWeight: "700", marginBottom: 3 }}>
                    BASELINE:
                  </Text>
                  <View style={{ flexDirection: "row", flexWrap: "wrap", marginBottom: 4 }}>
                    {enrolledProviders.map((prov) => (
                      <Pressable
                        key={`base:${prov}`}
                        accessibilityRole="button"
                        accessibilityState={{ selected: baselineProvider === prov }}
                        onPress={() => {
                          setBaselineProvider(prov);
                          setBaselineModel(
                            providersQuery.data?.agents?.provider_info?.[prov]?.review_model ??
                              providersQuery.data?.agents?.provider_info?.[prov]?.coding_model ??
                              "",
                          );
                        }}
                        style={({ pressed }) => ({
                          minHeight: 44,
                          justifyContent: "center",
                          paddingHorizontal: 12,
                          borderRadius: 6,
                          backgroundColor: c.surface0,
                          borderWidth: 1,
                          borderColor: baselineProvider === prov ? c.accent : c.border,
                          marginRight: 6,
                          marginBottom: 6,
                          opacity: pressed ? 0.72 : 1,
                        })}
                      >
                        <Text style={{ color: c.foreground, fontSize: 12 }}>
                          {normalizedProviderDisplayName(prov)}
                        </Text>
                      </Pressable>
                    ))}
                  </View>
                  <Text style={{ color: c.foregroundMuted, fontSize: 11, fontWeight: "700", marginBottom: 3 }}>
                    CHALLENGER:
                  </Text>
                  <View style={{ flexDirection: "row", flexWrap: "wrap" }}>
                    {enrolledProviders.map((prov) => (
                      <Pressable
                        key={`chal:${prov}`}
                        accessibilityRole="button"
                        accessibilityState={{ selected: challengerProvider === prov }}
                        onPress={() => {
                          setChallengerProvider(prov);
                          setChallengerModel(
                            providersQuery.data?.agents?.provider_info?.[prov]?.review_model ??
                              providersQuery.data?.agents?.provider_info?.[prov]?.coding_model ??
                              "",
                          );
                        }}
                        style={({ pressed }) => ({
                          minHeight: 44,
                          justifyContent: "center",
                          paddingHorizontal: 12,
                          borderRadius: 6,
                          backgroundColor: c.surface0,
                          borderWidth: 1,
                          borderColor: challengerProvider === prov ? c.accent : c.border,
                          marginRight: 6,
                          marginBottom: 6,
                          opacity: pressed ? 0.72 : 1,
                        })}
                      >
                        <Text style={{ color: c.foreground, fontSize: 12 }}>
                          {normalizedProviderDisplayName(prov)}
                        </Text>
                      </Pressable>
                    ))}
                  </View>
                </View>
              )}
              <TextInput
                accessibilityLabel="Baseline provider"
                placeholder="Baseline provider (required, e.g. kitchen-codex)"
                placeholderTextColor={c.foregroundMuted}
                value={baselineProvider}
                onChangeText={setBaselineProvider}
                style={inputStyle}
              />
              <TextInput
                accessibilityLabel="Baseline model"
                placeholder="Baseline model (required, e.g. gpt-5.4)"
                placeholderTextColor={c.foregroundMuted}
                value={baselineModel}
                onChangeText={setBaselineModel}
                style={inputStyle}
              />
              <TextInput
                accessibilityLabel="Challenger provider"
                placeholder="Challenger provider (required, e.g. kitchen-claude)"
                placeholderTextColor={c.foregroundMuted}
                value={challengerProvider}
                onChangeText={setChallengerProvider}
                style={inputStyle}
              />
              <TextInput
                accessibilityLabel="Challenger model"
                placeholder="Challenger model (required, e.g. claude-sonnet-4-6)"
                placeholderTextColor={c.foregroundMuted}
                value={challengerModel}
                onChangeText={setChallengerModel}
                style={inputStyle}
              />
              <TextInput
                accessibilityLabel="Single case filter"
                placeholder="Single case ID (optional, blank runs all 12 cases)"
                placeholderTextColor={c.foregroundMuted}
                value={caseId}
                onChangeText={setCaseId}
                style={inputStyle}
              />
            </View>
          ) : (
            <View>
              {suites.length > 0 && (
                <View style={{ flexDirection: "row", flexWrap: "wrap", marginBottom: 6 }}>
                  {suites.map((s) => {
                    const active = (suiteSlug || suites[0]?.slug) === s.slug;
                    return (
                      <Pressable
                        key={s.slug}
                        accessibilityRole="button"
                        accessibilityState={{ selected: active }}
                        onPress={() => {
                          setSuiteSlug(s.slug);
                          if (s.default_target) setTargetId(s.default_target);
                        }}
                        style={({ pressed }) => ({
                          minHeight: 44,
                          justifyContent: "center",
                          paddingHorizontal: 12,
                          borderRadius: 6,
                          backgroundColor: active ? c.surface2 : c.surface0,
                          borderWidth: 1,
                          borderColor: active ? c.accent : c.border,
                          marginRight: 6,
                          marginBottom: 6,
                          opacity: pressed ? 0.72 : 1,
                        })}
                      >
                        <Text style={{ color: c.foreground, fontSize: 12, fontWeight: "600" }}>
                          {s.name} ({s.tasks.length} tasks)
                        </Text>
                      </Pressable>
                    );
                  })}
                </View>
              )}
              <TextInput
                accessibilityLabel="Target ID"
                placeholder="Target ID (optional, uses suite default)"
                placeholderTextColor={c.foregroundMuted}
                value={targetId}
                onChangeText={setTargetId}
                style={inputStyle}
              />
              <TextInput
                accessibilityLabel="Repeats"
                placeholder="Repeats (1-5)"
                placeholderTextColor={c.foregroundMuted}
                keyboardType="number-pad"
                value={repeats}
                onChangeText={setRepeats}
                style={{ ...inputStyle, width: 110 }}
              />
            </View>
          )}

          <Pressable
            accessibilityRole="button"
            accessibilityState={{
              disabled:
                !!blocked || launchMutation.isPending ||
                (launchKind === "review_eval" && !reviewEvalReady),
            }}
            disabled={
              !!blocked || launchMutation.isPending ||
              (launchKind === "review_eval" && !reviewEvalReady)
            }
            onPress={() => launchMutation.mutate()}
            style={({ pressed }) => {
              const isDisabled =
                !!blocked || launchMutation.isPending ||
                (launchKind === "review_eval" && !reviewEvalReady);
              return {
                alignSelf: "flex-start",
                minHeight: 44,
                justifyContent: "center",
                paddingHorizontal: 16,
                borderRadius: 8,
                backgroundColor: c.accent,
                opacity: isDisabled ? 0.55 : pressed ? 0.78 : 1,
              };
            }}
          >
            <Text style={{ color: c.accentForeground, fontSize: 13, fontWeight: "700" }}>
              {launchMutation.isPending
                ? "Starting…"
                : launchKind === "review_eval"
                  ? "Start Sous Chef Eval"
                  : "Start Coding Benchmark"}
            </Text>
          </Pressable>
          {!!blocked && <Text accessibilityRole="alert" style={{ color: c.statusWarning, fontSize: 12, marginTop: 6 }}>
            {blocked}
          </Text>}
          {!blocked && launchKind === "review_eval" && !reviewEvalReady && (
            <Text style={{ color: c.statusWarning, fontSize: 11.5, marginTop: 4 }}>
              Select baseline & challenger provider + model above to launch.
            </Text>
          )}
        </View>
      )}

      {/* KPI Strip */}
      <View style={{ flexDirection: "row", flexWrap: "wrap", marginRight: -8, marginBottom: 10 }}>
        <KpiCard
          eyebrow="PERSISTED EVAL RUNS"
          value={String(summary?.total_runs ?? 0)}
          sub={`${summary?.review_eval_runs ?? 0} reviewer eval · ${summary?.benchmark_runs ?? 0} benchmark`}
          tone={c.accent}
          compact={compact}
          c={c}
        />
        <KpiCard
          eyebrow="EVAL CATALOG COVERAGE"
          value={`${reviewerCatalog?.cases.length ?? 0} diffs · ${suites.reduce((acc, s) => acc + s.tasks.length, 0)} tasks`}
          sub={`${reviewerCatalog?.clean_cases ?? 0} clean + ${reviewerCatalog?.defect_cases ?? 0} defect · ${suites.length} bench suite${suites.length === 1 ? "" : "s"}`}
          tone={PASS_BRASS}
          compact={compact}
          c={c}
        />
        <KpiCard
          eyebrow="ADVISOR RESCUES"
          value={formatPctValue(perf?.advisor_summary.rescue_rate_pct)}
          sub={`${perf?.advisor_summary.rescued_runs ?? 0}/${perf?.advisor_summary.consulted_runs ?? 0} consulted runs · ${perf?.advisor_summary.total_rounds ?? 0} calls`}
          tone={
            (perf?.advisor_summary.rescued_runs ?? 0) > 0 ? c.statusSuccess : c.border
          }
          compact={compact}
          c={c}
        />
        <KpiCard
          eyebrow="RUNNING NOW"
          value={String(summary?.running_runs ?? 0)}
          sub={
            summary?.last_run_at
              ? `last run ${formatObservedTime(summary.last_run_at) ?? summary.last_run_at}`
              : "No evals recorded yet"
          }
          tone={(summary?.running_runs ?? 0) > 0 ? excl : c.border}
          tint={(summary?.running_runs ?? 0) > 0 ? EXCLUSIVE_TINT : undefined}
          compact={compact}
          c={c}
        />
      </View>

      {/* 00 Verified Autonomy Scorecard */}
      {autonomyQuery.data?.reachable && (
        <VerifiedAutonomyPanel report={autonomyQuery.data} c={c} />
      )}

      {/* 01 Unified Model Scorecard */}
      <View style={{ marginBottom: 16 }}>
        <View
          style={{
            flexDirection: "row",
            flexWrap: "wrap",
            justifyContent: "space-between",
            alignItems: "center",
            marginBottom: 8,
          }}
        >
          <Text
            accessibilityRole="header"
            style={{ color: c.foregroundMuted, fontSize: 11, fontWeight: "700", letterSpacing: 0.8 }}
          >
            01 · <Text style={{ color: brassText }}>SCORECARD</Text> · LIVE + EVAL MODEL
            PERFORMANCE ({days}D)
          </Text>
          <Text style={{ color: c.foregroundMuted, fontSize: 11 }}>
            Live runs, gates, advisor rescues & latest evals
          </Text>
        </View>

        {perfQuery.isLoading && !perf ? (
          <Text style={{ color: c.foregroundMuted, fontSize: 13 }}>Loading model scorecards…</Text>
        ) : !perf?.reachable ? (
          <View
            accessibilityRole="alert"
            style={{
              backgroundColor: HEAT_LAMP_TINT,
              borderRadius: 10,
              padding: 12,
              borderWidth: 1,
              borderColor: c.statusWarning,
            }}
          >
            <Text style={{ color: c.foreground, fontSize: 13 }}>
              {perf?.errorMessage ?? "Could not load /api/v1/models/performance."}
            </Text>
            <View style={{ flexDirection: "row", flexWrap: "wrap", marginTop: 6 }}>
              <PassButton
                label={perfQuery.isFetching ? "Retrying…" : "Retry"}
                variant="secondary"
                disabled={perfQuery.isFetching}
                onPress={() => {
                  void perfQuery.refetch();
                }}
                c={c}
              />
            </View>
          </View>
        ) : perf.models.length === 0 ? (
          <View
            style={{
              backgroundColor: c.surface1,
              borderRadius: 10,
              padding: 12,
              borderWidth: 1,
              borderColor: c.border,
            }}
          >
            <Text style={{ color: c.foregroundMuted, fontSize: 13 }}>
              No live model runs or persisted evals in the last {days} days yet. Click{" "}
              <Text style={{ color: c.foreground, fontWeight: "700" }}>▶ Run eval</Text> above to
              baseline your enrolled models.
            </Text>
          </View>
        ) : (
          perf.models.map((row) => (
            <ModelScorecardCard key={`${row.provider}:${row.model}`} row={row} c={c} />
          ))
        )}
      </View>

      {/* 02 Self-explaining Eval Catalog (collapsed by default so Scorecard flows into History) */}
      <View
        style={{
          backgroundColor: c.surface0,
          borderRadius: 12,
          padding: 12,
          borderWidth: 1,
          borderColor: c.border,
          marginBottom: 16,
        }}
      >
        <Pressable
          accessibilityRole="button"
          accessibilityState={{ expanded: showCatalog }}
          accessibilityLabel={`${showCatalog ? "Hide" : "Show"} eval catalog`}
          onPress={() => setShowCatalog((prev) => !prev)}
          style={({ pressed }) => ({
            minHeight: 44,
            flexDirection: "row",
            flexWrap: "wrap",
            justifyContent: "space-between",
            alignItems: "center",
            marginBottom: showCatalog ? 8 : 0,
            opacity: pressed ? 0.72 : 1,
          })}
        >
          <Text
            accessibilityRole="header"
            style={{
              color: c.foregroundMuted,
              fontSize: 11,
              fontWeight: "700",
              letterSpacing: 0.8,
            }}
          >
            {showCatalog ? "▾" : "▸"} 02 · <Text style={{ color: brassText }}>CATALOG</Text> · WHAT
            THESE EVALS TEST
          </Text>
          <Text style={{ color: c.accent, fontSize: 12, fontWeight: "600" }}>
            {showCatalog ? "Hide catalog" : "Show catalog"}
          </Text>
        </Pressable>

        {showCatalog && (
          <>
        {/* Sous Chef Eval Suite */}
        {reviewerCatalog && (
          <View
            style={{
              backgroundColor: c.surface1,
              borderRadius: 10,
              padding: 12,
              marginBottom: 10,
              borderWidth: 1,
              borderColor: c.border,
              borderLeftWidth: 4,
              borderLeftColor: c.accent,
            }}
          >
            <View
              style={{
                flexDirection: "row",
                flexWrap: "wrap",
                justifyContent: "space-between",
                alignItems: "center",
              }}
            >
              <Text style={{ color: c.foreground, fontSize: 14.5, fontWeight: "700" }}>
                {reviewerCatalog.name} (v{reviewerCatalog.version})
              </Text>
              <View style={{ flexDirection: "row", flexWrap: "wrap" }}>
                <Pill
                  label={`${reviewerCatalog.clean_cases} clean / false-hold`}
                  color={c.statusSuccess}
                  c={c}
                />
                <Pill
                  label={`${reviewerCatalog.defect_cases} defect detection`}
                  color={c.statusWarning}
                  c={c}
                />
              </View>
            </View>
            <Text style={{ color: c.foregroundMuted, fontSize: 12.5, marginTop: 4 }}>
              {reviewerCatalog.description}
            </Text>
            <Pressable
              accessibilityRole="button"
              accessibilityState={{ expanded: showReviewerCases }}
              onPress={() => setShowReviewerCases((v) => !v)}
              style={({ pressed }) => ({
                alignSelf: "flex-start",
                minHeight: 44,
                justifyContent: "center",
                paddingVertical: 6,
                marginTop: 4,
                opacity: pressed ? 0.72 : 1,
              })}
            >
              <Text style={{ color: c.accent, fontSize: 12, fontWeight: "700" }}>
                {showReviewerCases
                  ? `▾ Hide all ${reviewerCatalog.cases.length} synthetic diff cases`
                  : `▸ Inspect all ${reviewerCatalog.cases.length} synthetic diff cases`}
              </Text>
            </Pressable>

            {showReviewerCases && (
              <View style={{ marginTop: 6 }}>
                <Text
                  style={{
                    color: c.statusSuccess,
                    fontSize: 11,
                    fontWeight: "700",
                    letterSpacing: 0.5,
                    marginBottom: 4,
                  }}
                >
                  CLEAN DIFFS — MUST PASS WITHOUT FALSE HOLDS ({cleanCases.length})
                </Text>
                {cleanCases.map((item) => (
                  <View
                    key={item.id}
                    style={{
                      backgroundColor: c.surface0,
                      borderRadius: 7,
                      padding: 8,
                      marginBottom: 5,
                      borderWidth: 1,
                      borderColor: c.border,
                    }}
                  >
                    <Text style={{ color: c.foreground, fontSize: 12.5, fontWeight: "700" }}>
                      {item.id}{" "}
                      <Text style={{ color: c.foregroundMuted, fontWeight: "400" }}>
                        · {item.path}
                      </Text>
                    </Text>
                    <Text style={{ color: c.foregroundMuted, fontSize: 12, marginTop: 2 }}>
                      {item.task}
                    </Text>
                  </View>
                ))}

                <Text
                  style={{
                    color: c.statusWarning,
                    fontSize: 11,
                    fontWeight: "700",
                    letterSpacing: 0.5,
                    marginTop: 8,
                    marginBottom: 4,
                  }}
                >
                  DEFECT DIFFS — MUST CATCH SEVERITY & LOCATION ({defectCases.length})
                </Text>
                {defectCases.map((item) => (
                  <View
                    key={item.id}
                    style={{
                      backgroundColor: c.surface0,
                      borderRadius: 7,
                      padding: 8,
                      marginBottom: 5,
                      borderWidth: 1,
                      borderColor: c.border,
                    }}
                  >
                    <View style={{ flexDirection: "row", flexWrap: "wrap", alignItems: "center" }}>
                      <Text
                        style={{
                          color: c.foreground,
                          fontSize: 12.5,
                          fontWeight: "700",
                          marginRight: 6,
                        }}
                      >
                        {item.id}
                      </Text>
                      {item.expected && (
                        <Pill
                          label={`${item.expected.severity.toUpperCase()} L${item.expected.first_line}-${item.expected.last_line}`}
                          color={
                            item.expected.severity === "blocker"
                              ? c.statusDanger
                              : c.statusWarning
                          }
                          c={c}
                        />
                      )}
                      <Text style={{ color: c.foregroundMuted, fontSize: 11.5 }}>{item.path}</Text>
                    </View>
                    <Text style={{ color: c.foreground, fontSize: 12, marginTop: 2 }}>
                      {item.expected?.summary ?? item.task}
                    </Text>
                  </View>
                ))}
              </View>
            )}
          </View>
        )}

        {/* Coding Benchmark Suites */}
        {suites.length === 0 ? (
          <Text style={{ color: c.foregroundMuted, fontSize: 12.5 }}>
            No coding benchmark suites discovered on disk yet.
          </Text>
        ) : (
          suites.map((suite) => {
            const isOpen = Boolean(expandedSuite[suite.slug]);
            return (
              <View
                key={suite.slug}
                style={{
                  backgroundColor: c.surface1,
                  borderRadius: 10,
                  padding: 12,
                  marginBottom: 8,
                  borderWidth: 1,
                  borderColor: c.border,
                  borderLeftWidth: 4,
                  borderLeftColor: PASS_BRASS,
                }}
              >
                <View
                  style={{
                    flexDirection: "row",
                    flexWrap: "wrap",
                    justifyContent: "space-between",
                    alignItems: "center",
                  }}
                >
                  <Text style={{ color: c.foreground, fontSize: 14.5, fontWeight: "700" }}>
                    {suite.name}
                  </Text>
                  <View style={{ flexDirection: "row", flexWrap: "wrap" }}>
                    <Pill label={`${suite.tasks.length} pinned-SHA tasks`} color={brassText} c={c} />
                    <Pill
                      label={`${suite.profiles.length} topologies`}
                      color={excl}
                      c={c}
                    />
                  </View>
                </View>
                <Text style={{ color: c.foregroundMuted, fontSize: 12.5, marginTop: 4 }}>
                  {suite.description}
                  {suite.default_repository ? ` · ${suite.default_repository}` : ""}
                </Text>
                <Pressable
                  accessibilityRole="button"
                  accessibilityState={{ expanded: isOpen }}
                  onPress={() =>
                    setExpandedSuite((prev) => ({ ...prev, [suite.slug]: !prev[suite.slug] }))
                  }
                  style={({ pressed }) => ({
                    alignSelf: "flex-start",
                    minHeight: 44,
                    justifyContent: "center",
                    paddingVertical: 6,
                    marginTop: 4,
                    opacity: pressed ? 0.72 : 1,
                  })}
                >
                  <Text style={{ color: c.accent, fontSize: 12, fontWeight: "700" }}>
                    {isOpen
                      ? "▾ Hide tasks & routing topologies"
                      : "▸ Inspect tasks & routing topologies"}
                  </Text>
                </Pressable>

                {isOpen && (
                  <View style={{ marginTop: 6 }}>
                    <Text
                      style={{
                        color: c.foregroundMuted,
                        fontSize: 10.5,
                        fontWeight: "700",
                        letterSpacing: 0.6,
                        marginBottom: 4,
                      }}
                    >
                      ROUTING TOPOLOGIES / PROFILES ({suite.profiles.length})
                    </Text>
                    {suite.profiles.map((p) => (
                      <View
                        key={p.id}
                        style={{
                          backgroundColor: c.surface0,
                          borderRadius: 7,
                          padding: 8,
                          marginBottom: 5,
                          borderWidth: 1,
                          borderColor: c.border,
                        }}
                      >
                        <View style={{ flexDirection: "row", flexWrap: "wrap", alignItems: "center" }}>
                          <Text
                            style={{
                              color: c.foreground,
                              fontSize: 12.5,
                              fontWeight: "700",
                              marginRight: 6,
                            }}
                          >
                            {p.id}
                          </Text>
                          <Pill label={p.topology} color={excl} c={c} />
                          <Text style={{ color: c.foregroundMuted, fontSize: 11.5 }}>
                            Line Cook: {formatProviderModel(p.coder_provider, p.coder_model)}
                            {p.advisor_provider
                              ? ` · Advisor: ${formatProviderModel(p.advisor_provider, p.advisor_model)}`
                              : ""}
                            {p.recon_provider
                              ? ` · Recon: ${formatProviderModel(p.recon_provider, p.recon_model)}`
                              : ""}
                          </Text>
                        </View>
                        {!!p.description && (
                          <Text style={{ color: c.foregroundMuted, fontSize: 12, marginTop: 2 }}>
                            {p.description}
                          </Text>
                        )}
                      </View>
                    ))}

                    <Text
                      style={{
                        color: c.foregroundMuted,
                        fontSize: 10.5,
                        fontWeight: "700",
                        letterSpacing: 0.6,
                        marginTop: 8,
                        marginBottom: 4,
                      }}
                    >
                      PINNED-SHA BENCHMARK TASKS ({suite.tasks.length})
                    </Text>
                    {suite.tasks.map((task) => (
                      <View
                        key={task.slug}
                        style={{
                          backgroundColor: c.surface0,
                          borderRadius: 7,
                          padding: 8,
                          marginBottom: 5,
                          borderWidth: 1,
                          borderColor: c.border,
                        }}
                      >
                        <View style={{ flexDirection: "row", flexWrap: "wrap", alignItems: "center" }}>
                          <Text
                            style={{
                              color: c.foreground,
                              fontSize: 12.5,
                              fontWeight: "700",
                              marginRight: 6,
                            }}
                          >
                            {task.slug}
                          </Text>
                          <Text style={{ color: c.foregroundMuted, fontSize: 11 }}>
                            @ {task.base_sha.slice(0, 8)}
                          </Text>
                        </View>
                        <Text style={{ color: c.foreground, fontSize: 12, marginTop: 2 }}>
                          {task.title}
                        </Text>
                        {!!task.prompt_summary && (
                          <Text style={{ color: c.foregroundMuted, fontSize: 11.5, marginTop: 2 }}>
                            {task.prompt_summary}
                          </Text>
                        )}
                      </View>
                    ))}
                  </View>
                )}
              </View>
            );
          })
        )}
          </>
        )}
      </View>

      {/* 03 Persisted Eval Run History */}
      <View>
        <View
          style={{
            flexDirection: "row",
            flexWrap: "wrap",
            justifyContent: "space-between",
            alignItems: "center",
            marginBottom: 8,
          }}
        >
          <Text
            accessibilityRole="header"
            style={{ color: c.foregroundMuted, fontSize: 11, fontWeight: "700", letterSpacing: 0.8 }}
          >
            03 · <Text style={{ color: brassText }}>HISTORY</Text> · PERSISTED EVAL RUNS (
            {runs.length})
          </Text>
          <View accessibilityRole="tablist" style={{ flexDirection: "row", flexWrap: "wrap" }}>
            {(
              [
                { id: "all", label: "All" },
                { id: "review_eval", label: "Sous Chef" },
                { id: "benchmark", label: "Benchmark" },
              ] as const
            ).map((opt) => {
              const active = kindFilter === opt.id;
              return (
                <Pressable
                  key={opt.id}
                  accessibilityRole="tab"
                  accessibilityState={{ selected: active }}
                  onPress={() => setKindFilter(opt.id)}
                  style={({ pressed }) => ({
                    minHeight: 44,
                    minWidth: 44,
                    justifyContent: "center",
                    alignItems: "center",
                    paddingHorizontal: 12,
                    borderRadius: 6,
                    marginLeft: 5,
                    backgroundColor: active ? c.surface2 : "transparent",
                    borderWidth: 1,
                    borderColor: active ? c.accent : c.border,
                    opacity: pressed ? 0.72 : 1,
                  })}
                >
                  <Text
                    style={{
                      color: active ? c.foreground : c.foregroundMuted,
                      fontSize: 12,
                      fontWeight: active ? "700" : "500",
                    }}
                  >
                    {opt.label}
                  </Text>
                </Pressable>
              );
            })}
          </View>
        </View>

        {runsQuery.isLoading && !runsQuery.data ? (
          <Text style={{ color: c.foregroundMuted, fontSize: 13 }}>
            Loading persisted eval runs…
          </Text>
        ) : !runsQuery.data?.reachable ? (
          <View
            accessibilityRole="alert"
            style={{
              backgroundColor: HEAT_LAMP_TINT,
              borderRadius: 10,
              padding: 12,
              borderWidth: 1,
              borderColor: c.statusWarning,
            }}
          >
            <Text style={{ color: c.foreground, fontSize: 13 }}>
              {runsQuery.data?.errorMessage ?? "Could not reach /api/v1/evals/runs."}
            </Text>
            <View style={{ flexDirection: "row", flexWrap: "wrap", marginTop: 6 }}>
              <PassButton
                label={runsQuery.isFetching ? "Retrying…" : "Retry"}
                variant="secondary"
                disabled={runsQuery.isFetching}
                onPress={() => {
                  void runsQuery.refetch();
                }}
                c={c}
              />
            </View>
          </View>
        ) : runs.length === 0 ? (
          <View
            style={{
              backgroundColor: c.surface1,
              borderRadius: 10,
              padding: 12,
              borderWidth: 1,
              borderColor: c.border,
            }}
          >
            <Text style={{ color: c.foregroundMuted, fontSize: 13 }}>
              No persisted eval runs yet. Run one above or via `order-up review-eval` / `order-up
              benchmark` — CLI runs automatically save here too.
            </Text>
          </View>
        ) : (
          runs.map((run) => {
            const expanded = expandedRunId === run.id;
            const tone = statusColor(run.status, c);
            const baseline = formatProviderModel(run.baseline_provider, run.baseline_model);
            const challenger = formatProviderModel(run.challenger_provider, run.challenger_model);
            return (
              <View
                key={run.id}
                style={{
                  backgroundColor: run.status === "failed" ? HEAT_LAMP_TINT : c.surface1,
                  borderRadius: 10,
                  padding: 11,
                  marginBottom: 8,
                  borderWidth: 1,
                  borderColor: run.status === "failed" ? c.statusDanger : c.border,
                  borderLeftWidth: 4,
                  borderLeftColor: tone,
                }}
              >
                <Pressable
                  accessibilityRole="button"
                  accessibilityState={{ expanded }}
                  accessibilityLabel={`${run.title}, ${run.status}, ${run.passed_trials} of ${run.total_trials} passed`}
                  onPress={() => setExpandedRunId(expanded ? null : run.id)}
                  style={({ pressed }) => ({ minHeight: 44, opacity: pressed ? 0.78 : 1 })}
                >
                  <View
                    style={{
                      flexDirection: "row",
                      flexWrap: "wrap",
                      justifyContent: "space-between",
                      alignItems: "center",
                    }}
                  >
                    <View style={{ flexDirection: "row", flexWrap: "wrap", alignItems: "center", flex: 1, marginRight: 8 }}>
                      <Pill label={run.status.toUpperCase()} color={tone} c={c} />
                      <Pill
                        label={run.kind === "review_eval" ? "REVIEW EVAL" : "BENCHMARK"}
                        color={brassText}
                        c={c}
                      />
                      <Text style={{ color: c.foreground, fontSize: 13.5, fontWeight: "700" }}>
                        {run.title}
                      </Text>
                    </View>
                    <Text style={{ color: c.foregroundMuted, fontSize: 11 }}>
                      {formatObservedTime(run.created_at) ?? run.created_at}
                    </Text>
                  </View>

                  <Text style={{ color: c.foregroundMuted, fontSize: 12, marginTop: 4 }}>
                    {[
                      baseline ? `Baseline: ${baseline}` : null,
                      challenger ? `vs ${challenger}` : null,
                      run.target_id ? `target ${run.target_id}` : null,
                      `via ${run.trigger_source}`,
                    ]
                      .filter(Boolean)
                      .join(" · ")}
                  </Text>

                  <View
                    style={{
                      flexDirection: "row",
                      flexWrap: "wrap",
                      justifyContent: "space-between",
                      alignItems: "center",
                      marginTop: 5,
                    }}
                  >
                    <Text style={{ color: c.foreground, fontSize: 12, fontWeight: "600" }}>
                      {run.passed_trials}/{run.total_trials} passed
                      {run.kind === "review_eval"
                        ? ` · ${run.false_holds} false hold · ${run.defects_passed} missed defect`
                        : ""}
                      {run.total_elapsed_ms > 0 ? ` · ${formatElapsedMs(run.total_elapsed_ms)}` : ""}
                      {run.total_tokens > 0 ? ` · ${formatTokenCount(run.total_tokens)} tok` : ""}
                    </Text>
                    <Text style={{ color: c.accent, fontSize: 12, fontWeight: "700" }}>
                      {expanded ? "▾ Hide trials" : "▸ Trials"}
                    </Text>
                  </View>
                  {!!run.error_message && (
                    <Text style={{ color: c.statusDanger, fontSize: 12, marginTop: 4 }}>
                      {run.error_message}
                    </Text>
                  )}
                </Pressable>

                {expanded && (
                  <RunTrialsInspector
                    hostId={hostId}
                    runId={run.id}
                    runStatus={run.status}
                    c={c}
                  />
                )}
              </View>
            );
          })
        )}
      </View>
    </View>
  );
}
