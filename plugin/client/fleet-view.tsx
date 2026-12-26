import { useEffect, useState } from "react";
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
  type FleetSnapshot,
} from "../shared/fleet";
import { VerifiedAutonomyPanel } from "./autonomy-panel";
import { runStageLabel } from "./board-view";
import { FleetDeliveryView } from "./fleet-delivery-view";
import { fleetCoverage, fleetDay, type FleetDay } from "./fleet-today";
import { FleetToday } from "./fleet-today-view";
import { PassButton, passBrassText } from "./pass-ui";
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

type FleetProps = {
  hostId: string;
  compact: boolean;
  openUrl: (url: string) => void;
  c: Colors;
};

export function FleetView(props: FleetProps) {
  return <FleetHost key={props.hostId} {...props} />;
}

function FleetHost(props: FleetProps) {
  const { c } = props;
  const [tab, setTab] = useState<"Today" | "Analytics" | "Delivery">("Today");
  const [day, setDay] = useState(() => fleetDay());
  useEffect(() => {
    // A quiet fleet may send no new snapshot overnight.
    const timer = setTimeout(() => setDay(fleetDay()), Math.max(1, day.end - Date.now()));
    return () => clearTimeout(timer);
  }, [day]);

  return (
    <View>
      <View accessibilityRole="tablist" style={{ flexDirection: "row", flexWrap: "wrap", gap: 6, marginBottom: 12 }}>
        {(["Today", "Analytics", "Delivery"] as const).map(name => (
          <Pressable key={name} accessibilityRole="tab" accessibilityState={{ selected: tab === name }}
            onPress={() => setTab(name)} style={({ pressed }) => ({
              minHeight: 44, justifyContent: "center", paddingHorizontal: 16, borderRadius: 8,
              backgroundColor: tab === name ? c.surface2 : "transparent",
              borderWidth: 1, borderColor: tab === name ? c.accent : c.border,
              opacity: pressed ? 0.72 : 1,
            })}>
            <Text style={{ color: tab === name ? c.foreground : c.foregroundMuted, fontSize: 14, fontWeight: "700" }}>
              {name}
            </Text>
          </Pressable>
        ))}
      </View>
      {tab === "Today" ? (
        <TodayView {...props} day={day} />
      ) : tab === "Analytics" ? (
        <FleetAnalyticsTab {...props} day={day} />
      ) : (
        <FleetDeliveryView {...props} day={day} />
      )}
    </View>
  );
}

function FleetAnalyticsTab({ hostId, compact, c, day }: FleetProps & { day: FleetDay }) {
  const live = useFleetLive(hostId);
  const snap = live.data;
  const coverage = snap ? fleetCoverage(snap, day) : "offline";
  const available = coverage !== "offline";
  if (live.isLoading && !snap) {
    return <Text style={{ color: c.foregroundMuted, fontSize: 13 }}>Loading fleet analytics…</Text>;
  }
  if (!available || !snap) {
    return (
      <View style={{ backgroundColor: c.surface1, borderRadius: 10, padding: 13, borderWidth: 1, borderColor: c.border }}>
        <Text accessibilityRole="alert" style={{ color: c.statusWarning, fontSize: 12.5 }}>
          Fleet analytics unavailable while fleet snapshot is offline.
        </Text>
      </View>
    );
  }
  return (
    <View>
      {coverage === "partial" && (
        <View
          style={{
            backgroundColor: c.surface1,
            borderRadius: 10,
            padding: 11,
            marginBottom: 12,
            borderWidth: 1,
            borderColor: c.statusWarning,
            borderLeftWidth: 4,
            borderLeftColor: c.statusWarning,
          }}
        >
          <Text accessibilityRole="alert" style={{ color: c.statusWarning, fontSize: 12.5, fontWeight: "600" }}>
            Partial data · Some fleet hosts are unavailable or lagging; analytics totals may be incomplete.
          </Text>
        </View>
      )}
      <FleetAnalytics hostId={hostId} compact={compact} c={c} snap={snap} />
    </View>
  );
}

function TodayView({ hostId, compact, openUrl, c, day }: FleetProps & { day: FleetDay }) {
  const live = useFleetLive(hostId);
  const snap = live.data;
  const coverage = snap ? fleetCoverage(snap, day) : "offline";
  const available = coverage !== "offline";
  const replicas = available ? snap?.replicas ?? [] : [];
  const observedLabel = available ? formatObservedTime(snap?.observed_at) : null;
  const activeLandQueue = (available ? snap?.land_queue ?? [] : []).filter((lq) =>
    ["queued", "rebasing", "verifying", "waiting_checks", "merging", "blocked"].includes(lq.state),
  );

  return (
    <View>
      <View style={{ backgroundColor: c.surface1, borderRadius: 10, padding: 13, marginBottom: 12, borderWidth: 1, borderColor: c.border }}>
        <View style={{ flexDirection: "row", flexWrap: "wrap", justifyContent: "space-between", alignItems: "center" }}>
          <Text accessibilityRole="header" style={{ color: c.foreground, fontSize: 19, fontWeight: "800" }}>
            Today <Text style={{ color: c.foregroundMuted, fontSize: 13, fontWeight: "500" }}>· {day.label} · {day.zone}</Text>
          </Text>
          <Text style={{ color: available ? c.statusSuccess : c.foregroundMuted, fontSize: 12, fontWeight: "600" }}>
            {live.isLoading ? "Connecting…" : !available ? "Offline" : live.liveStream ? "● Connected" : "Polling"}
            {observedLabel ? ` · Synced ${observedLabel}` : ""}
          </Text>
        </View>
        <Text style={{ color: c.foregroundMuted, fontSize: 12.5, marginTop: 4 }}>
          Active runs and pending decisions from any day, plus changes since midnight across your authorized repositories.
        </Text>
        {!live.isLoading && !available && (
          <Text accessibilityRole="alert" style={{ color: c.statusWarning, fontSize: 12.5, marginTop: 8 }}>
            Fleet data unavailable. Check your connection and access.
          </Text>
        )}
        {coverage === "partial" && (
          <Text accessibilityRole="alert" style={{ color: c.statusWarning, fontSize: 12.5, marginTop: 8 }}>
            Partial data · Some activity may be missing or out of date.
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
                    {rep.health === "healthy" ? formatLag(rep.lag_secs) : rep.health}
                  </Text>
                </View>
              );
            })}
          </View>
        )}
      </View>

      {available && snap?.digest && (
        <FleetToday day={day} items={snap.digest.items} partial={coverage === "partial"} c={c} openUrl={openUrl} />
      )}

      {activeLandQueue.length > 0 && (
        <View style={{ marginBottom: 12 }}>
          <Text
            accessibilityRole="header"
            style={{ color: c.foregroundMuted, fontSize: 11, fontWeight: "700", letterSpacing: 0.8, marginBottom: 6 }}
          >
            <Text style={{ color: passBrassText(c) }}>THE PASS</Text> · ACTIVE ({activeLandQueue.length})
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
            {activeLandQueue.map((lq, idx) => {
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
                      <Pressable
                        accessibilityRole="link"
                        accessibilityLabel={`Open PR #${lq.pr_number} for ${lq.repository}`}
                        hitSlop={8}
                        onPress={() => openUrl(prUrl)}
                        style={({ pressed }) => ({ minHeight: 44, minWidth: 44, justifyContent: "center", paddingHorizontal: 6, opacity: pressed ? 0.65 : 1 })}
                      >
                        <Text style={{ color: c.accent, fontSize: 12, fontWeight: "600" }}>PR ↗</Text>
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
  );
}

function FleetAnalytics({ hostId, compact, c, snap }: Omit<FleetProps, "openUrl"> & { snap: FleetSnapshot }) {
  const [window, setWindow] = useState<FleetAnalyticsWindow>("7d");
  const [repoFilter, setRepoFilter] = useState<string | null>(null);

  const fetchAnalytics = useRpc(orderUpFleetAnalytics);
  const analytics = useQuery({
    queryKey: ["order-up.fleet.analytics", hostId, window, repoFilter ?? "all"],
    queryFn: () => fetchAnalytics({ window, repo: repoFilter ?? undefined }),
    gcTime: 0,
    refetchInterval: 30_000,
    retry: false,
  });

  const unhealthy = unhealthyFleetTests(analytics.data?.test_health ?? snap.test_health);
  return (
    <View>
      {/* Company Velocity & Usage (DuckDB Analytics) */}
      <View style={{ marginTop: 6 }}>
        <View style={{ flexDirection: "row", flexWrap: "wrap", alignItems: "center", justifyContent: "space-between", marginBottom: 10 }}>
          <Text
            accessibilityRole="header"
            style={{ color: c.foregroundMuted, fontSize: 11, fontWeight: "700", letterSpacing: 0.8 }}
          >
            <Text style={{ color: passBrassText(c) }}>COMPANY VELOCITY & USAGE</Text> · DUCKDB ANALYTICS
            {repoFilter ? ` · ${repoFilter}` : ""}
          </Text>
          <View style={{ flexDirection: "row", flexWrap: "wrap", alignItems: "center", marginTop: compact ? 6 : 0 }}>
            {repoFilter && (
              <Pressable
                accessibilityRole="button"
                accessibilityLabel="Clear repository filter"
                onPress={() => setRepoFilter(null)}
                style={({ pressed }) => ({
                  minHeight: 44,
                  justifyContent: "center",
                  paddingHorizontal: 10,
                  borderRadius: 7,
                  borderWidth: 1,
                  borderColor: c.border,
                  marginRight: 6,
                  opacity: pressed ? 0.72 : 1,
                })}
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
                  style={({ pressed }) => ({
                    minHeight: 44,
                    minWidth: 44,
                    justifyContent: "center",
                    alignItems: "center",
                    paddingHorizontal: 10,
                    borderRadius: 7,
                    marginLeft: 4,
                    backgroundColor: selected ? c.surface2 : "transparent",
                    borderWidth: 1,
                    borderColor: selected ? c.accent : c.border,
                    opacity: pressed ? 0.72 : 1,
                  })}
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
          <View style={{ flexDirection: "row", flexWrap: "wrap", alignItems: "center", gap: 8, marginBottom: 10 }}>
            <Text accessibilityRole="alert" style={{ color: c.statusWarning, fontSize: 12.5, flexShrink: 1 }}>
              Analytics unavailable: {analytics.error instanceof Error ? analytics.error.message : "RPC failed"}
            </Text>
            <PassButton label="Retry" variant="secondary" c={c} onPress={() => { void analytics.refetch(); }} />
          </View>
        )}

        {analytics.data && !analytics.data.reachable && (
          <View style={{ flexDirection: "row", flexWrap: "wrap", alignItems: "center", gap: 8, marginBottom: 10 }}>
            <Text accessibilityRole="alert" style={{ color: c.statusWarning, fontSize: 12.5, flexShrink: 1 }}>
              Analytics unavailable: {analytics.data.errorMessage ?? "upstream error"}
            </Text>
            <PassButton label="Retry" variant="secondary" c={c} onPress={() => { void analytics.refetch(); }} />
          </View>
        )}

        {!analytics.isError && analytics.data && analytics.data.reachable && (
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
                tone={passBrassText(c)}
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
                eyebrow="MERGED OR DONE"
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
                    accessibilityRole="button"
                    accessibilityState={{ selected: repoFilter === row.repository }}
                    accessibilityLabel={`Filter by ${row.repository}, ${row.merged} merged or done, ${row.active} active`}
                    onPress={() => setRepoFilter((prev) => (prev === row.repository ? null : row.repository))}
                    style={({ pressed }) => ({
                      minHeight: 44,
                      flexDirection: "row",
                      flexWrap: "wrap",
                      justifyContent: "space-between",
                      alignItems: "center",
                      paddingVertical: 8,
                      borderTopWidth: idx === 0 ? 0 : 1,
                      borderTopColor: c.surface2,
                      opacity: pressed ? 0.72 : 1,
                    })}
                  >
                    <Text style={{ color: repoFilter === row.repository ? c.accent : c.foreground, fontSize: 13, fontWeight: "600" }}>
                      {row.repository}
                    </Text>
                    <Text style={{ color: c.foregroundMuted, fontSize: 12 }}>
                      {row.merged} merged or done · {row.pr_opened} PRs · {row.active} active · {row.developers} devs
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
                      {dev.merged} merged or done · {dev.pr_opened} PRs · {dev.started} started · {dev.active} active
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

            {/* Fleet Verified Autonomy */}
            <VerifiedAutonomyPanel
              report={analytics.data.autonomy}
              headingPrefix="FLEET AUTONOMY"
              scopeLabel="FLEET EVAL"
              c={c}
            />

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
                  <Text style={{ color: passBrassText(c) }}>FLEET EVALS</Text> · CROSS-HOST MODEL SCORECARD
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
                  <Text style={{ color: passBrassText(c) }}>SELF-CORRECTION</Text> · REPEAT-VIOLATION HOTSPOTS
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
                          ? passBrassText(c)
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
                        accessibilityRole="button"
                        accessibilityState={{ selected: repoFilter === rule.repository }}
                        accessibilityLabel={`Filter by ${rule.repository}, rule ${rule.rule_ref}, ${rule.count} repeats`}
                        onPress={() => setRepoFilter((prev) => (prev === rule.repository ? null : rule.repository))}
                        style={({ pressed }) => ({
                          minHeight: 44,
                          flexDirection: "row",
                          flexWrap: "wrap",
                          justifyContent: "space-between",
                          alignItems: "center",
                          paddingVertical: 8,
                          borderTopWidth: idx === 0 ? 0 : 1,
                          borderTopColor: c.surface2,
                          opacity: pressed ? 0.72 : 1,
                        })}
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
