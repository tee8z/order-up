import { useState } from "react";
import { Pressable, Text, View } from "react-native";
import { useRpc, type PluginScreenProps } from "@getpaseo/plugin/client";
import { useQuery } from "@tanstack/react-query";
import {
  FLEET_ANALYTICS_WINDOWS,
  formatCompactTokens,
  formatCycleDuration,
  formatEvalDurationMs,
  formatEvalKindLabel,
  formatLag,
  formatRatePct,
  formatTopologyLabel,
  orderUpFleetAnalytics,
  safeFleetPrUrl,
  sortFleetModelEvals,
  unhealthyFleetTests,
  type FleetAnalyticsWindow,
  type FleetModelEvalScore,
  type FleetReplicaStatus,
} from "../shared/fleet";
import { runStageLabel } from "./board-view";
import { HEAT_LAMP_TINT, PASS_BRASS } from "./pass-ui";
import { formatObservedTime } from "./plugin-views";
import { formatProviderModel } from "./provider-format";
import { useFleetLive } from "./use-fleet-live";

type Colors = PluginScreenProps["theme"]["colors"];

function replicaTone(health: FleetReplicaStatus["health"], c: Colors): string {
  switch (health) {
    case "healthy":
      return c.statusSuccess;
    case "lagging":
      return c.statusWarning;
    case "error":
    case "stale":
      return c.statusDanger;
  }
}

function evalStatusTone(status: string, c: Colors): string {
  switch (status.trim().toLowerCase()) {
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

function reviewEvalScoreTone(row: FleetModelEvalScore, c: Colors): string {
  if (row.defects_passed > 0) return c.statusDanger;
  if (row.false_holds > 0 || row.review_errors > 0 || row.location_misses > 0) {
    return c.statusWarning;
  }
  return c.statusSuccess;
}

function benchmarkScoreTone(passRate: number | null | undefined, c: Colors): string {
  if (passRate === null || passRate === undefined) return c.foregroundMuted;
  if (passRate >= 0.8) return c.statusSuccess;
  if (passRate >= 0.5) return c.statusWarning;
  return c.statusDanger;
}

function KpiCard({
  eyebrow,
  value,
  sub,
  tone,
  compact,
  c,
}: {
  eyebrow: string;
  value: string;
  sub: string;
  tone: string;
  compact: boolean;
  c: Colors;
}) {
  return (
    <View
      style={{
        flex: 1,
        minWidth: compact ? "46%" : 170,
        backgroundColor: c.surface1,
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
      <Text style={{ color: c.foreground, fontSize: 19, fontWeight: "800", marginTop: 3 }}>
        {value}
      </Text>
      <Text style={{ color: c.foregroundMuted, fontSize: 11.5, marginTop: 2 }} numberOfLines={2}>
        {sub}
      </Text>
    </View>
  );
}

export function FleetView({
  hostId,
  compact,
  openUrl,
  c,
}: {
  hostId: string;
  compact: boolean;
  openUrl: (url: string) => void;
  c: Colors;
}) {
  const [window, setWindow] = useState<FleetAnalyticsWindow>("7d");
  const [repoFilter, setRepoFilter] = useState<string | null>(null);

  const live = useFleetLive(hostId);
  const fetchAnalytics = useRpc(orderUpFleetAnalytics);
  const analytics = useQuery({
    queryKey: ["order-up.fleet.analytics", hostId, window, repoFilter ?? "all"],
    queryFn: () => fetchAnalytics({ window, repo: repoFilter ?? undefined }),
    staleTime: 15_000,
    refetchInterval: 30_000,
    retry: false,
  });

  const snap = live.data;
  const digest = snap?.digest ?? null;
  const activeItems = (digest?.items ?? []).filter((item) => item.active || item.needs_you);
  const recentShipped = (digest?.items ?? []).filter(
    (item) => !item.active && (item.stage === "pr_open" || item.stage === "merged" || item.stage === "done"),
  );
  const activeLandQueue = (snap?.land_queue ?? []).filter((lq) =>
    ["queued", "rebasing", "verifying", "waiting_checks", "merging", "blocked"].includes(lq.state),
  );
  const replicas = snap?.replicas ?? [];
  const unhealthy = unhealthyFleetTests(analytics.data?.test_health ?? snap?.test_health);
  const observedLabel = formatObservedTime(snap?.observed_at);

  return (
    <View>
      {/* Live Fleet Pulse Header & Replica Freshness */}
      <View
        style={{
          backgroundColor: c.surface1,
          borderRadius: 10,
          padding: 13,
          marginBottom: 14,
          borderWidth: 1,
          borderColor: c.border,
        }}
      >
        <View style={{ flexDirection: "row", flexWrap: "wrap", alignItems: "center", justifyContent: "space-between" }}>
          <View style={{ flexDirection: "row", alignItems: "center", flexWrap: "wrap" }}>
            <Text style={{ color: c.foregroundMuted, fontSize: 11, fontWeight: "700", letterSpacing: 0.8, marginRight: 8 }}>
              <Text style={{ color: PASS_BRASS }}>FLEET PULSE</Text> · LIVE ACROSS DEVELOPERS
            </Text>
            <Text
              style={{
                color: live.liveStream ? c.statusSuccess : c.foregroundMuted,
                fontSize: 11.5,
                fontWeight: "700",
              }}
            >
              {live.liveStream ? "● SSE live" : live.isLoading ? "Connecting…" : "Polling"}
            </Text>
          </View>
          {observedLabel && (
            <Text style={{ color: c.foregroundMuted, fontSize: 11.5 }}>
              Synced {observedLabel}
            </Text>
          )}
        </View>

        {snap && !snap.reachable && (
          <Text accessibilityRole="alert" style={{ color: c.statusWarning, fontSize: 12.5, marginTop: 8 }}>
            Fleet aggregator unreachable: {snap.errorMessage ?? "check order-up-fleet connection"}
          </Text>
        )}

        {/* Per-developer replica freshness chips */}
        {replicas.length > 0 && (
          <View style={{ flexDirection: "row", flexWrap: "wrap", marginTop: 10 }}>
            {replicas.map((rep) => {
              const tone = replicaTone(rep.health, c);
              return (
                <View
                  key={rep.dev_id}
                  style={{
                    flexDirection: "row",
                    alignItems: "center",
                    paddingHorizontal: 8,
                    paddingVertical: 4,
                    borderRadius: 7,
                    borderWidth: 1,
                    borderColor: c.border,
                    backgroundColor: c.surface0,
                    marginRight: 6,
                    marginBottom: 6,
                  }}
                >
                  <View
                    style={{
                      width: 7,
                      height: 7,
                      borderRadius: 4,
                      backgroundColor: tone,
                      marginRight: 6,
                    }}
                  />
                  <Text style={{ color: c.foreground, fontSize: 12, fontWeight: "600" }}>
                    {rep.host_alias ?? rep.dev_id}
                  </Text>
                  <Text style={{ color: c.foregroundMuted, fontSize: 11, marginLeft: 5 }}>
                    {rep.health === "error" ? "err" : formatLag(rep.lag_secs)}
                  </Text>
                </View>
              );
            })}
          </View>
        )}
      </View>

      {/* Active In-Flight Across Fleet */}
      <View style={{ marginBottom: 16 }}>
        <Text
          accessibilityRole="header"
          style={{ color: c.foregroundMuted, fontSize: 11, fontWeight: "700", letterSpacing: 0.8, marginBottom: 8 }}
        >
          <Text style={{ color: PASS_BRASS }}>IN FLIGHT</Text> · ACTIVE ACROSS FLEET ({activeItems.length})
        </Text>
        {activeItems.length === 0 ? (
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
              {live.isLoading ? "Loading live fleet state…" : "No active runs across authorized repositories right now."}
            </Text>
          </View>
        ) : (
          <View
            style={{
              backgroundColor: c.surface1,
              borderRadius: 10,
              paddingHorizontal: 12,
              paddingVertical: 4,
              borderWidth: 1,
              borderColor: c.border,
            }}
          >
            {activeItems.slice(0, 20).map((item, idx) => {
              const safePr = safeFleetPrUrl(item.pr_url);
              return (
                <View
                  key={`${item.source}:${item.run_id}`}
                  style={{
                    paddingVertical: 9,
                    borderTopWidth: idx === 0 ? 0 : 1,
                    borderTopColor: c.surface2,
                    backgroundColor: item.needs_you ? HEAT_LAMP_TINT : "transparent",
                  }}
                >
                  <View style={{ flexDirection: "row", flexWrap: "wrap", justifyContent: "space-between", alignItems: "center" }}>
                    <Text style={{ color: c.foreground, fontSize: 13.5, fontWeight: "600", flexShrink: 1, marginRight: 8 }}>
                      {item.identifier ? `${item.identifier} · ` : ""}
                      {item.title}
                    </Text>
                    <Text
                      style={{
                        color: item.needs_you ? c.statusWarning : c.accent,
                        fontSize: 12,
                        fontWeight: "700",
                      }}
                    >
                      {runStageLabel(item.stage)}
                    </Text>
                  </View>
                  <View style={{ flexDirection: "row", flexWrap: "wrap", alignItems: "center", marginTop: 3 }}>
                    <Text style={{ color: c.foregroundMuted, fontSize: 12 }}>
                      {item.source}
                      {item.repository ? ` · ${item.repository}` : ""}
                    </Text>
                    {safePr && (
                      <Pressable onPress={() => openUrl(safePr)} style={{ marginLeft: 8 }}>
                        <Text style={{ color: c.accent, fontSize: 12, fontWeight: "600" }}>PR ↗</Text>
                      </Pressable>
                    )}
                  </View>
                </View>
              );
            })}
          </View>
        )}
      </View>

      {/* Fleet activity at The Pass & Recent PRs/Merges */}
      {(activeLandQueue.length > 0 || recentShipped.length > 0) && (
        <View style={{ marginBottom: 16 }}>
          {activeLandQueue.length > 0 && (
            <View style={{ marginBottom: 12 }}>
              <Text
                accessibilityRole="header"
                style={{ color: c.foregroundMuted, fontSize: 11, fontWeight: "700", letterSpacing: 0.8, marginBottom: 6 }}
              >
                <Text style={{ color: PASS_BRASS }}>THE PASS</Text> · ACTIVE ({activeLandQueue.length})
              </Text>
              <View
                style={{
                  backgroundColor: c.surface1,
                  borderRadius: 10,
                  paddingHorizontal: 12,
                  paddingVertical: 4,
                  borderWidth: 1,
                  borderColor: c.border,
                }}
              >
                {activeLandQueue.slice(0, 10).map((lq, idx) => {
                  const prUrl = safeFleetPrUrl(lq.pr_url);
                  return (
                    <View
                      key={`${lq.source}:${lq.repository}#${lq.pr_number}`}
                      style={{
                        flexDirection: "row",
                        flexWrap: "wrap",
                        justifyContent: "space-between",
                        alignItems: "center",
                        paddingVertical: 8,
                        borderTopWidth: idx === 0 ? 0 : 1,
                        borderTopColor: c.surface2,
                      }}
                    >
                      <Text style={{ color: c.foreground, fontSize: 13, fontWeight: "600" }}>
                        {lq.repository} #{lq.pr_number} · {lq.source}
                      </Text>
                      <View style={{ flexDirection: "row", alignItems: "center" }}>
                        <Text style={{ color: c.accent, fontSize: 12, fontWeight: "700", marginRight: 8 }}>
                          {lq.state}
                        </Text>
                        {prUrl && (
                          <Pressable onPress={() => openUrl(prUrl)}>
                            <Text style={{ color: c.accent, fontSize: 12 }}>PR ↗</Text>
                          </Pressable>
                        )}
                      </View>
                    </View>
                  );
                })}
              </View>
            </View>
          )}

          {recentShipped.length > 0 && (
            <View>
              <Text
                accessibilityRole="header"
                style={{ color: c.foregroundMuted, fontSize: 11, fontWeight: "700", letterSpacing: 0.8, marginBottom: 6 }}
              >
                <Text style={{ color: PASS_BRASS }}>RECENT SHIPPED</Text> · PRs & MERGES (24h)
              </Text>
              <View
                style={{
                  backgroundColor: c.surface1,
                  borderRadius: 10,
                  paddingHorizontal: 12,
                  paddingVertical: 4,
                  borderWidth: 1,
                  borderColor: c.border,
                }}
              >
                {recentShipped.slice(0, 8).map((item, idx) => {
                  const prUrl = safeFleetPrUrl(item.pr_url);
                  return (
                    <View
                      key={`recent:${item.source}:${item.run_id}`}
                      style={{
                        flexDirection: "row",
                        flexWrap: "wrap",
                        justifyContent: "space-between",
                        alignItems: "center",
                        paddingVertical: 7,
                        borderTopWidth: idx === 0 ? 0 : 1,
                        borderTopColor: c.surface2,
                      }}
                    >
                      <Text style={{ color: c.foreground, fontSize: 12.5, flexShrink: 1, marginRight: 8 }}>
                        <Text style={{ fontWeight: "600" }}>{item.source}</Text>
                        {item.repository ? ` · ${item.repository}` : ""} · {item.title}
                      </Text>
                      <View style={{ flexDirection: "row", alignItems: "center" }}>
                        <Text
                          style={{
                            color: item.stage === "merged" || item.stage === "done" ? c.statusSuccess : c.accent,
                            fontSize: 12,
                            fontWeight: "700",
                            marginRight: prUrl ? 8 : 0,
                          }}
                        >
                          {runStageLabel(item.stage)}
                        </Text>
                        {prUrl && (
                          <Pressable onPress={() => openUrl(prUrl)}>
                            <Text style={{ color: c.accent, fontSize: 12 }}>PR ↗</Text>
                          </Pressable>
                        )}
                      </View>
                    </View>
                  );
                })}
              </View>
            </View>
          )}
        </View>
      )}

      {/* Company Velocity & Usage (DuckDB Analytics) */}
      <View style={{ marginTop: 6 }}>
        <View style={{ flexDirection: "row", flexWrap: "wrap", alignItems: "center", justifyContent: "space-between", marginBottom: 10 }}>
          <Text
            accessibilityRole="header"
            style={{ color: c.foregroundMuted, fontSize: 11, fontWeight: "700", letterSpacing: 0.8 }}
          >
            <Text style={{ color: PASS_BRASS }}>COMPANY VELOCITY & USAGE</Text> · DUCKDB ANALYTICS
            {repoFilter ? ` · ${repoFilter}` : ""}
          </Text>
          <View style={{ flexDirection: "row", alignItems: "center", marginTop: compact ? 6 : 0 }}>
            {repoFilter && (
              <Pressable
                onPress={() => setRepoFilter(null)}
                style={{
                  paddingHorizontal: 9,
                  paddingVertical: 5,
                  borderRadius: 7,
                  borderWidth: 1,
                  borderColor: c.border,
                  marginRight: 6,
                }}
              >
                <Text style={{ color: c.foregroundMuted, fontSize: 12 }}>All repos ×</Text>
              </Pressable>
            )}
            {FLEET_ANALYTICS_WINDOWS.map((win) => {
              const selected = window === win;
              return (
                <Pressable
                  key={win}
                  accessibilityRole="button"
                  accessibilityState={{ selected }}
                  onPress={() => setWindow(win)}
                  style={{
                    paddingHorizontal: 10,
                    paddingVertical: 5,
                    borderRadius: 7,
                    marginLeft: 4,
                    backgroundColor: selected ? c.surface2 : "transparent",
                    borderWidth: 1,
                    borderColor: selected ? c.accent : c.border,
                  }}
                >
                  <Text
                    style={{
                      color: selected ? c.foreground : c.foregroundMuted,
                      fontSize: 12,
                      fontWeight: selected ? "700" : "500",
                    }}
                  >
                    {win}
                  </Text>
                </Pressable>
              );
            })}
          </View>
        </View>

        {analytics.isError && (
          <Text accessibilityRole="alert" style={{ color: c.statusWarning, fontSize: 12.5, marginBottom: 10 }}>
            Analytics unavailable: {analytics.error instanceof Error ? analytics.error.message : "RPC failed"}
          </Text>
        )}

        {analytics.data && !analytics.data.reachable && (
          <Text accessibilityRole="alert" style={{ color: c.statusWarning, fontSize: 12.5, marginBottom: 10 }}>
            Analytics unavailable: {analytics.data.errorMessage ?? "upstream error"}
          </Text>
        )}

        {analytics.data && analytics.data.reachable && (
          <>
            {/* Throughput Funnel KPI Strip */}
            <View style={{ flexDirection: "row", flexWrap: "wrap", marginRight: -8, marginBottom: 8 }}>
              <KpiCard
                eyebrow="STARTED"
                value={String(analytics.data.throughput.started)}
                sub={`${analytics.data.throughput.active} active right now`}
                tone={c.accent}
                compact={compact}
                c={c}
              />
              <KpiCard
                eyebrow="VERIFIED"
                value={String(analytics.data.throughput.verified)}
                sub={`${analytics.data.throughput.failed} failed`}
                tone={PASS_BRASS}
                compact={compact}
                c={c}
              />
              <KpiCard
                eyebrow="PRs OPENED"
                value={String(analytics.data.throughput.pr_opened)}
                sub={`across ${analytics.data.by_repository.length} repos`}
                tone={c.accent}
                compact={compact}
                c={c}
              />
              <KpiCard
                eyebrow="MERGED"
                value={String(analytics.data.throughput.merged)}
                sub={`across ${analytics.data.by_developer.length} developers`}
                tone={c.statusSuccess}
                compact={compact}
                c={c}
              />
            </View>

            {/* Per-Repo Breakdown */}
            {analytics.data.by_repository.length > 0 && (
              <View
                style={{
                  backgroundColor: c.surface1,
                  borderRadius: 10,
                  padding: 12,
                  marginBottom: 12,
                  borderWidth: 1,
                  borderColor: c.border,
                }}
              >
                <Text style={{ color: c.foregroundMuted, fontSize: 11, fontWeight: "700", letterSpacing: 0.6, marginBottom: 6 }}>
                  BY REPOSITORY (TAP TO FILTER)
                </Text>
                {analytics.data.by_repository.map((row, idx) => (
                  <Pressable
                    key={row.repository}
                    onPress={() => setRepoFilter((prev) => (prev === row.repository ? null : row.repository))}
                    style={{
                      flexDirection: "row",
                      flexWrap: "wrap",
                      justifyContent: "space-between",
                      paddingVertical: 7,
                      borderTopWidth: idx === 0 ? 0 : 1,
                      borderTopColor: c.surface2,
                    }}
                  >
                    <Text style={{ color: repoFilter === row.repository ? c.accent : c.foreground, fontSize: 13, fontWeight: "600" }}>
                      {row.repository}
                    </Text>
                    <Text style={{ color: c.foregroundMuted, fontSize: 12 }}>
                      {row.merged} merged · {row.pr_opened} PRs · {row.active} active · {row.developers} devs
                    </Text>
                  </Pressable>
                ))}
              </View>
            )}

            {/* Per-Developer Breakdown */}
            {analytics.data.by_developer.length > 0 && (
              <View
                style={{
                  backgroundColor: c.surface1,
                  borderRadius: 10,
                  padding: 12,
                  marginBottom: 12,
                  borderWidth: 1,
                  borderColor: c.border,
                }}
              >
                <Text style={{ color: c.foregroundMuted, fontSize: 11, fontWeight: "700", letterSpacing: 0.6, marginBottom: 6 }}>
                  BY DEVELOPER
                </Text>
                {analytics.data.by_developer.map((dev, idx) => (
                  <View
                    key={dev.dev_id}
                    style={{
                      flexDirection: "row",
                      flexWrap: "wrap",
                      justifyContent: "space-between",
                      paddingVertical: 7,
                      borderTopWidth: idx === 0 ? 0 : 1,
                      borderTopColor: c.surface2,
                    }}
                  >
                    <Text style={{ color: c.foreground, fontSize: 13, fontWeight: "600" }}>
                      {dev.dev_id}
                      {dev.team ? ` · ${dev.team}` : ""}
                      {dev.role ? ` (${dev.role})` : ""}
                    </Text>
                    <Text style={{ color: c.foregroundMuted, fontSize: 12 }}>
                      {dev.merged} merged · {dev.pr_opened} PRs · {dev.started} started · {dev.active} active
                    </Text>
                  </View>
                ))}
              </View>
            )}

            {/* Station Cycle Times p50 / p90 */}
            {analytics.data.cycle_times.length > 0 && (
              <View
                style={{
                  backgroundColor: c.surface1,
                  borderRadius: 10,
                  padding: 12,
                  marginBottom: 12,
                  borderWidth: 1,
                  borderColor: c.border,
                }}
              >
                <Text style={{ color: c.foregroundMuted, fontSize: 11, fontWeight: "700", letterSpacing: 0.6, marginBottom: 6 }}>
                  STATION CYCLE TIMES
                </Text>
                {analytics.data.cycle_times.map((ct, idx) => (
                  <View
                    key={ct.stage}
                    style={{
                      flexDirection: "row",
                      justifyContent: "space-between",
                      paddingVertical: 6,
                      borderTopWidth: idx === 0 ? 0 : 1,
                      borderTopColor: c.surface2,
                    }}
                  >
                    <Text style={{ color: c.foreground, fontSize: 12.5, fontWeight: "600" }}>
                      {runStageLabel(ct.stage)}
                    </Text>
                    <Text style={{ color: c.foregroundMuted, fontSize: 12 }}>
                      p50 {formatCycleDuration(ct.p50_secs)} · p90 {formatCycleDuration(ct.p90_secs)} · n={ct.samples}
                    </Text>
                  </View>
                ))}
              </View>
            )}

            {/* Model / Provider Pass & Rework Rates */}
            {analytics.data.models.length > 0 && (
              <View
                style={{
                  backgroundColor: c.surface1,
                  borderRadius: 10,
                  padding: 12,
                  marginBottom: 12,
                  borderWidth: 1,
                  borderColor: c.border,
                }}
              >
                <Text style={{ color: c.foregroundMuted, fontSize: 11, fontWeight: "700", letterSpacing: 0.6, marginBottom: 6 }}>
                  MODEL PASS & REWORK RATES
                </Text>
                {analytics.data.models.map((m, idx) => (
                  <View
                    key={`${m.provider}:${m.model}`}
                    style={{
                      flexDirection: "row",
                      flexWrap: "wrap",
                      justifyContent: "space-between",
                      paddingVertical: 6,
                      borderTopWidth: idx === 0 ? 0 : 1,
                      borderTopColor: c.surface2,
                    }}
                  >
                    <Text style={{ color: c.foreground, fontSize: 12.5, fontWeight: "600" }}>
                      {formatProviderModel(m.provider, m.model) ?? m.model}
                    </Text>
                    <Text style={{ color: c.foregroundMuted, fontSize: 12 }}>
                      {m.sessions} sessions · pass {formatRatePct(m.pass_rate)} · rework {formatRatePct(m.rework_rate)}
                    </Text>
                  </View>
                ))}
              </View>
            )}

            {/* Fleet Evals & Cross-Host Model Scorecard */}
            <View
              style={{
                backgroundColor: c.surface1,
                borderRadius: 10,
                padding: 12,
                marginBottom: 12,
                borderWidth: 1,
                borderColor: c.border,
              }}
            >
              <View style={{ flexDirection: "row", flexWrap: "wrap", justifyContent: "space-between", alignItems: "center", marginBottom: 8 }}>
                <Text
                  accessibilityRole="header"
                  style={{ color: c.foregroundMuted, fontSize: 11, fontWeight: "700", letterSpacing: 0.6 }}
                >
                  <Text style={{ color: PASS_BRASS }}>FLEET EVALS</Text> · CROSS-HOST MODEL SCORECARD
                </Text>
                {analytics.data.eval_summary.total_runs > 0 && (
                  <Text style={{ color: c.foregroundMuted, fontSize: 11.5 }}>
                    {analytics.data.eval_summary.total_runs} runs ({analytics.data.eval_summary.review_eval_runs} review · {analytics.data.eval_summary.benchmark_runs} bench) · {analytics.data.eval_summary.total_trials} trials · {analytics.data.eval_summary.developers} {analytics.data.eval_summary.developers === 1 ? "dev" : "devs"}
                    {analytics.data.eval_summary.running_runs > 0
                      ? ` · ${analytics.data.eval_summary.running_runs} running`
                      : ""}
                  </Text>
                )}
              </View>

              {analytics.data.model_evals.length === 0 && analytics.data.recent_eval_runs.length === 0 ? (
                <Text style={{ color: c.foregroundMuted, fontSize: 12.5 }}>
                  No persisted reviewer evals or coding benchmarks across authorized repositories in this window.
                </Text>
              ) : (
                <>
                  {sortFleetModelEvals(analytics.data.model_evals).map((row, idx) => {
                    const topologyLabel = formatTopologyLabel(row.topology);
                    return (
                      <View
                        key={`${row.provider}:${row.model}:${row.topology ?? "default"}`}
                        style={{
                          paddingVertical: 8,
                          borderTopWidth: idx === 0 ? 0 : 1,
                          borderTopColor: c.surface2,
                        }}
                      >
                        <View style={{ flexDirection: "row", flexWrap: "wrap", justifyContent: "space-between", alignItems: "center" }}>
                          <View style={{ flexDirection: "row", flexWrap: "wrap", alignItems: "center", flexShrink: 1, marginRight: 8 }}>
                            <Text style={{ color: c.foreground, fontSize: 13, fontWeight: "700" }}>
                              {formatProviderModel(row.provider, row.model) ?? row.model}
                            </Text>
                            {topologyLabel && (
                              <View
                                style={{
                                  marginLeft: 6,
                                  paddingHorizontal: 6,
                                  paddingVertical: 2,
                                  borderRadius: 5,
                                  backgroundColor: c.surface0,
                                  borderWidth: 1,
                                  borderColor: c.border,
                                }}
                              >
                                <Text style={{ color: c.foregroundMuted, fontSize: 10.5, fontWeight: "600" }}>
                                  {topologyLabel}
                                </Text>
                              </View>
                            )}
                          </View>
                          <Text style={{ color: c.foregroundMuted, fontSize: 11.5 }}>
                            {row.developers} {row.developers === 1 ? "dev" : "devs"} · {row.eval_runs} {row.eval_runs === 1 ? "run" : "runs"}
                          </Text>
                        </View>

                        {row.review_eval_trials > 0 && (
                          <Text
                            style={{
                              color: reviewEvalScoreTone(row, c),
                              fontSize: 12,
                              fontWeight: "600",
                              marginTop: 4,
                            }}
                          >
                            Review eval: {row.false_holds} false holds
                            {row.false_hold_rate !== null && row.false_hold_rate !== undefined
                              ? ` (${formatRatePct(row.false_hold_rate)})`
                              : ""}
                            {" · "}
                            {row.defects_passed} missed defects
                            {row.defect_catch_rate !== null && row.defect_catch_rate !== undefined
                              ? ` (${formatRatePct(row.defect_catch_rate)} caught)`
                              : ""}
                            {row.location_misses > 0 ? ` · ${row.location_misses} loc miss` : ""}
                            {row.review_errors > 0 ? ` · ${row.review_errors} err` : ""}
                            {" · "}
                            {row.review_eval_trials} trials
                            {row.review_avg_elapsed_ms !== null && row.review_avg_elapsed_ms !== undefined
                              ? ` · avg ${formatEvalDurationMs(row.review_avg_elapsed_ms)}`
                              : ""}
                          </Text>
                        )}

                        {row.benchmark_trials > 0 && (
                          <Text
                            style={{
                              color: benchmarkScoreTone(row.benchmark_pass_rate, c),
                              fontSize: 12,
                              fontWeight: "600",
                              marginTop: 3,
                            }}
                          >
                            Benchmark: {row.benchmark_passed}/{row.benchmark_trials} passed (
                            {formatRatePct(row.benchmark_pass_rate ?? 0)})
                            {row.benchmark_avg_elapsed_ms !== null && row.benchmark_avg_elapsed_ms !== undefined
                              ? ` · avg ${formatEvalDurationMs(row.benchmark_avg_elapsed_ms)}`
                              : ""}
                            {row.total_tokens > 0 ? ` · ${formatCompactTokens(row.total_tokens)} tok` : ""}
                            {row.advisor_calls > 0
                              ? ` · advisor ${row.advisor_rescued}/${row.advisor_calls} rescued`
                              : ""}
                          </Text>
                        )}
                      </View>
                    );
                  })}

                  {analytics.data.recent_eval_runs.length > 0 && (
                    <View
                      style={{
                        marginTop: analytics.data.model_evals.length > 0 ? 10 : 0,
                        paddingTop: analytics.data.model_evals.length > 0 ? 8 : 0,
                        borderTopWidth: analytics.data.model_evals.length > 0 ? 1 : 0,
                        borderTopColor: c.border,
                      }}
                    >
                      <Text style={{ color: c.foregroundMuted, fontSize: 10.5, fontWeight: "700", letterSpacing: 0.6, marginBottom: 4 }}>
                        RECENT EVAL RUNS
                      </Text>
                      {analytics.data.recent_eval_runs.slice(0, 8).map((run, idx) => (
                        <View
                          key={`${run.dev_id}:${run.id}`}
                          style={{
                            flexDirection: "row",
                            flexWrap: "wrap",
                            justifyContent: "space-between",
                            alignItems: "center",
                            paddingVertical: 6,
                            borderTopWidth: idx === 0 ? 0 : 1,
                            borderTopColor: c.surface2,
                          }}
                        >
                          <View style={{ flexShrink: 1, marginRight: 8 }}>
                            <Text style={{ color: c.foreground, fontSize: 12.5, fontWeight: "600" }}>
                              {formatEvalKindLabel(run.kind)} · {run.title || run.suite_slug}
                            </Text>
                            <Text style={{ color: c.foregroundMuted, fontSize: 11.5, marginTop: 1 }}>
                              {run.dev_id} · {run.repository ?? "synthetic"} · {run.passed_trials}/{run.total_trials} passed
                              {run.kind === "review_eval"
                                ? ` · ${run.false_holds} FH · ${run.defects_passed} missed`
                                : run.total_tokens > 0
                                  ? ` · ${formatCompactTokens(run.total_tokens)} tok`
                                  : ""}
                            </Text>
                          </View>
                          <Text
                            style={{
                              color: evalStatusTone(run.status, c),
                              fontSize: 11.5,
                              fontWeight: "700",
                            }}
                          >
                            {run.status}
                          </Text>
                        </View>
                      ))}
                    </View>
                  )}
                </>
              )}
            </View>

            {/* Fleet Self-Correction & Repeat-Violation Hotspots */}
            <View
              style={{
                backgroundColor: c.surface1,
                borderRadius: 10,
                padding: 12,
                marginBottom: 12,
                borderWidth: 1,
                borderColor: c.border,
              }}
            >
              <View style={{ flexDirection: "row", flexWrap: "wrap", justifyContent: "space-between", alignItems: "center", marginBottom: 8 }}>
                <Text
                  accessibilityRole="header"
                  style={{ color: c.foregroundMuted, fontSize: 11, fontWeight: "700", letterSpacing: 0.6 }}
                >
                  <Text style={{ color: PASS_BRASS }}>SELF-CORRECTION</Text> · REPEAT-VIOLATION HOTSPOTS
                </Text>
                {analytics.data.lessons_summary.total_lessons > 0 && (
                  <Text style={{ color: c.foregroundMuted, fontSize: 11.5 }}>
                    {analytics.data.lessons_summary.total_lessons} lessons · {analytics.data.lessons_summary.unconsolidated_lessons} pending · {analytics.data.lessons_summary.developers} {analytics.data.lessons_summary.developers === 1 ? "dev" : "devs"}
                  </Text>
                )}
              </View>

              {analytics.data.lessons_summary.total_lessons === 0 && analytics.data.top_repeat_rules.length === 0 ? (
                <Text style={{ color: c.foregroundMuted, fontSize: 12.5 }}>
                  No work lessons recorded across authorized repositories in this window.
                </Text>
              ) : (
                <>
                  <View style={{ flexDirection: "row", flexWrap: "wrap", marginRight: -8, marginBottom: 6 }}>
                    <KpiCard
                      eyebrow="REPEAT VIOLATIONS"
                      value={`${analytics.data.lessons_summary.repeat_violations} (${formatRatePct(analytics.data.lessons_summary.repeat_rate)})`}
                      sub={`${analytics.data.lessons_summary.review_repeat_violations}/${analytics.data.lessons_summary.review_findings} review findings repeated`}
                      tone={
                        analytics.data.lessons_summary.repeat_violations === 0
                          ? c.statusSuccess
                          : analytics.data.lessons_summary.repeat_rate >= 0.3
                            ? c.statusDanger
                            : c.statusWarning
                      }
                      compact={compact}
                      c={c}
                    />
                    <KpiCard
                      eyebrow="BACKLOG & LINT CANDIDATES"
                      value={String(analytics.data.lessons_summary.unconsolidated_lessons)}
                      sub={`${analytics.data.lessons_summary.consolidated_lessons} consolidated · ${analytics.data.lessons_summary.deterministic_check_candidates} lint candidates`}
                      tone={
                        analytics.data.lessons_summary.deterministic_check_candidates > 0
                          ? PASS_BRASS
                          : c.accent
                      }
                      compact={compact}
                      c={c}
                    />
                  </View>

                  {analytics.data.top_repeat_rules.length === 0 ? (
                    <Text style={{ color: c.statusSuccess, fontSize: 12.5, fontWeight: "600" }}>
                      ✓ No shared repeat-violation hotspots across authorized repositories.
                    </Text>
                  ) : (
                    analytics.data.top_repeat_rules.slice(0, 10).map((rule, idx) => (
                      <Pressable
                        key={`${rule.repository}:${rule.rule_ref}`}
                        onPress={() => setRepoFilter((prev) => (prev === rule.repository ? null : rule.repository))}
                        style={{
                          flexDirection: "row",
                          flexWrap: "wrap",
                          justifyContent: "space-between",
                          alignItems: "center",
                          paddingVertical: 7,
                          borderTopWidth: idx === 0 ? 0 : 1,
                          borderTopColor: c.surface2,
                        }}
                      >
                        <View style={{ flexShrink: 1, marginRight: 8 }}>
                          <Text style={{ color: c.foreground, fontSize: 12.5, fontWeight: "700" }}>
                            {rule.rule_ref}
                          </Text>
                          <Text style={{ color: c.foregroundMuted, fontSize: 11.5 }}>
                            {rule.repository}
                          </Text>
                        </View>
                        <Text
                          style={{
                            color: rule.count >= 3 ? c.statusDanger : c.statusWarning,
                            fontSize: 12,
                            fontWeight: "700",
                          }}
                        >
                          {rule.count}× repeat · {rule.developers} {rule.developers === 1 ? "dev" : "devs"}
                          {rule.unconsolidated_count > 0 ? ` · ${rule.unconsolidated_count} pending` : ""}
                          {rule.deterministic_candidates > 0 ? ` · ${rule.deterministic_candidates} lint` : ""}
                        </Text>
                      </Pressable>
                    ))
                  )}
                </>
              )}
            </View>

            {/* Org-Wide Test Health Radar */}
            <View
              style={{
                backgroundColor: c.surface1,
                borderRadius: 10,
                padding: 12,
                marginBottom: 12,
                borderWidth: 1,
                borderColor: c.border,
              }}
            >
              <Text style={{ color: c.foregroundMuted, fontSize: 11, fontWeight: "700", letterSpacing: 0.6, marginBottom: 6 }}>
                ORG-WIDE TEST HEALTH RADAR
              </Text>
              {unhealthy.length === 0 ? (
                <Text style={{ color: c.statusSuccess, fontSize: 12.5, fontWeight: "600" }}>
                  ✓ No broken or flaky tests detected across authorized repositories.
                </Text>
              ) : (
                unhealthy.slice(0, 12).map((t, idx) => (
                  <View
                    key={`${t.repository}:${t.test_name}`}
                    style={{
                      flexDirection: "row",
                      flexWrap: "wrap",
                      justifyContent: "space-between",
                      paddingVertical: 6,
                      borderTopWidth: idx === 0 ? 0 : 1,
                      borderTopColor: c.surface2,
                    }}
                  >
                    <Text style={{ color: c.foreground, fontSize: 12.5, fontWeight: "600", flexShrink: 1, marginRight: 8 }}>
                      {t.repository} · {t.test_name}
                    </Text>
                    <Text
                      style={{
                        color: t.health_status === "broken" ? c.statusDanger : c.statusWarning,
                        fontSize: 12,
                        fontWeight: "700",
                      }}
                    >
                      {t.health_status} ({t.fail_count}F / {t.flake_count}FL / {t.pass_count}P)
                    </Text>
                  </View>
                ))
              )}
            </View>
          </>
        )}
      </View>
    </View>
  );
}
