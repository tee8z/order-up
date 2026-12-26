import { useEffect, useMemo, useState } from "react";
import { Pressable, Text, TextInput, View } from "react-native";
import { useRpc, type PluginScreenProps } from "@getpaseo/plugin/client";
import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { kitchenRpc } from "../shared/contracts";
import { orderUpLandQueue, safeHttpsUrl } from "../shared/land-queue";
import {
  formatPctValue,
  orderUpConsolidationBrief,
  orderUpLessons,
  orderUpModelsPerformance,
  orderUpSchedule,
  scheduleAccess,
} from "../shared/ops-api";
import { ChitDivider, HEAT_LAMP_TINT, PASS_BRASS, PassButton, passBrassText } from "./pass-ui";

type Colors = PluginScreenProps["theme"]["colors"];

function cleanRpcError(raw: string): string {
  return raw
    .replace(/^Request failed:\s*/i, "")
    .replace(/\s+requestType=\S+/g, "")
    .replace(/\s+code=\S+/g, "")
    .trim();
}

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
        maxWidth: "100%",
        flexShrink: 1,
      }}
    >
      <Text numberOfLines={1} style={{ color, fontSize: 11, fontWeight: "700" }}>
        {label}
      </Text>
    </View>
  );
}

function StatTile({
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
        minWidth: compact ? "46%" : 185,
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

function ActionButton({
  label,
  onPress,
  disabled = false,
  tone = "subtle",
  c,
}: {
  label: string;
  onPress: () => void;
  disabled?: boolean;
  tone?: "primary" | "subtle" | "ghost";
  c: Colors;
}) {
  return (
    <View style={{ marginRight: 6, marginTop: 5, maxWidth: "100%", flexShrink: 1 }}>
      <PassButton
        label={label}
        onPress={onPress}
        disabled={disabled}
        variant={tone === "primary" ? "primary" : tone === "ghost" ? "subtle" : "secondary"}
        c={c}
      />
    </View>
  );
}

/**
 * 07 · SELF-CORRECTION & LEARNING panel inside Health (`LAB-146`).
 * Surfaces `work_lessons` repeat-violation rates, per-target repeated rules,
 * consolidation brief preview, deterministic-check promotion candidates,
 * `skill-consolidate` status/trigger (read-write only), Cross-Provider Advisor rescues,
 * and The Pass self-correction summary (flaky retries & failure-card kinds).
 */
export function SelfCorrectionPanel({
  hostId,
  compact,
  openUrl,
  openEvals,
  c,
}: {
  hostId: string;
  compact: boolean;
  openUrl?: (url: string) => void;
  openEvals?: () => void;
  c: Colors;
}) {
  const askLessons = useRpc(orderUpLessons);
  const askBrief = useRpc(orderUpConsolidationBrief);
  const askPerf = useRpc(orderUpModelsPerformance);
  const askSchedule = useRpc(orderUpSchedule);
  const askLandQueue = useRpc(orderUpLandQueue);
  const kitchen = useRpc(kitchenRpc);
  const cache = useQueryClient();

  const [showLessons, setShowLessons] = useState(false);
  const [showBrief, setShowBrief] = useState(false);
  const [notice, setNotice] = useState("");

  const lessonsQuery = useQuery({
    queryKey: ["order-up.lessons", hostId, "all"],
    queryFn: () => askLessons({ limit: 500 }),
    refetchInterval: 45_000,
  });

  const briefQuery = useQuery({
    queryKey: ["order-up.lessons.brief", hostId],
    queryFn: () => askBrief({ limit: 200 }),
    refetchInterval: 60_000,
  });

  const perfQuery = useQuery({
    queryKey: ["order-up.models.performance", hostId, 14, 48],
    queryFn: () => askPerf({ days: 14, hours: 48 }),
    refetchInterval: 60_000,
  });

  const scheduleQuery = useQuery({
    queryKey: ["order-up.schedule", hostId],
    queryFn: () => askSchedule({}),
    refetchInterval: 45_000,
  });

  const landQueueQuery = useQuery({
    queryKey: ["order-up.land-queue", hostId, "self-correction"],
    queryFn: () => askLandQueue({ limit: 50 }),
    refetchInterval: 45_000,
  });

  const consolidateMutation = useMutation({
    mutationFn: (targetId: string) =>
      kitchen({ action: "consolidate_skills", target_id: targetId }),
    onSuccess: (res) => {
      setNotice(res.message ?? "Queued skill consolidation.");
      void cache.invalidateQueries({ queryKey: ["order-up.lessons", hostId] });
      void cache.invalidateQueries({ queryKey: ["order-up.lessons.brief", hostId] });
      void cache.invalidateQueries({ queryKey: ["order-up.schedule", hostId] });
    },
    onError: (err: Error) => {
      setNotice(cleanRpcError(err.message));
    },
  });

  const lessonsData = lessonsQuery.data;
  const summary = lessonsData?.summary;
  const lessons = lessonsData?.lessons ?? [];
  const brief = briefQuery.data;
  const advisor = perfQuery.data?.advisor_summary;
  const skill = scheduleQuery.data?.skill_consolidate;
  const access = scheduleAccess(scheduleQuery.data);
  const canMutate = access.canMutate;

  const repeatPct =
    lessonsData?.reachable && summary
      ? (summary.review_findings > 0 ? summary.review_repeat_rate : summary.repeat_rate) * 100
      : null;
  const repeatTone =
    repeatPct == null
      ? c.border
      : repeatPct >= 25
        ? c.statusDanger
        : repeatPct >= 10
          ? c.statusWarning
          : c.statusSuccess;

  // Complete per-target unconsolidated counts from aggregate SQL summary (unbounded by display limit).
  const unconsolidatedTargets = useMemo(() => {
    const byTarget = summary?.unconsolidated_by_target;
    if (byTarget && Object.keys(byTarget).length > 0) {
      return Object.entries(byTarget)
        .filter(([, count]) => count > 0)
        .sort((a, b) => b[1] - a[1] || a[0].localeCompare(b[0]));
    }
    const counts = new Map<string, number>();
    for (const lesson of lessons) {
      if (!lesson.consolidated_at && lesson.target_id) {
        counts.set(lesson.target_id, (counts.get(lesson.target_id) ?? 0) + 1);
      }
    }
    return [...counts.entries()].sort((a, b) => b[1] - a[1] || a[0].localeCompare(b[0]));
  }, [summary?.unconsolidated_by_target, lessons]);

  // Per-target repeated rule breakdown so operators see which repo/target drives repeats.
  const repeatRulesByTarget = useMemo(() => {
    const map = new Map<string, { target: string; rule: string; count: number }>();
    for (const lesson of lessons) {
      if (!lesson.repeat_violation || !lesson.rule_ref) continue;
      const key = `${lesson.target_id}::${lesson.rule_ref}`;
      const existing = map.get(key);
      if (existing) existing.count += 1;
      else map.set(key, { target: lesson.target_id, rule: lesson.rule_ref, count: 1 });
    }
    return [...map.values()].sort((a, b) => b.count - a.count || a.target.localeCompare(b.target));
  }, [lessons]);

  // The Pass self-correction summary (auto-retries + failure-card breakdown).
  const lqSummary = useMemo(() => {
    const lq = landQueueQuery.data;
    if (!lq || !lq.reachable) return null;
    let totalRetries = 0;
    const byKind = new Map<string, number>();
    let withCards = 0;
    for (const entry of lq.entries) {
      const card = entry.failureCard;
      if (card) {
        withCards += 1;
        totalRetries += card.retries;
        byKind.set(card.kind, (byKind.get(card.kind) ?? 0) + 1);
      }
    }
    return {
      merged: lq.counts.merged,
      dequeued: lq.counts.dequeued,
      active: lq.activeCount,
      totalRetries,
      withCards,
      byKind: [...byKind.entries()].sort((a, b) => b[1] - a[1]),
    };
  }, [landQueueQuery.data]);

  const latestConsolidateHref = safeHttpsUrl(skill?.latest_run_pr_url);

  return (
    <View
      style={{
        backgroundColor: c.surface0,
        borderRadius: 12,
        padding: 12,
        borderWidth: 1,
        borderColor: c.border,
        marginTop: 14,
      }}
    >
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
          06 · <Text style={{ color: passBrassText(c) }}>SELF-CORRECTION</Text> · LESSONS, REPEAT
          VIOLATIONS & ADVISOR
        </Text>
        {openEvals && (
          <Pressable
            accessibilityRole="button"
            onPress={openEvals}
            style={({ pressed }) => ({
              minHeight: 44,
              justifyContent: "center",
              paddingHorizontal: 8,
              opacity: pressed ? 0.72 : 1,
            })}
          >
            <Text style={{ color: c.accent, fontSize: 12, fontWeight: "700" }}>
              Model scorecards →
            </Text>
          </Pressable>
        )}
      </View>

      {!!notice && (
        <View
          accessibilityLiveRegion="polite"
          style={{
            backgroundColor: c.surface1,
            borderRadius: 8,
            padding: 9,
            marginBottom: 10,
            borderWidth: 1,
            borderColor: c.accent,
            flexDirection: "row",
            justifyContent: "space-between",
            alignItems: "center",
          }}
        >
          <Text style={{ color: c.foreground, fontSize: 12, flex: 1, marginRight: 8 }}>{notice}</Text>
          <Pressable
            accessibilityRole="button"
            accessibilityLabel="Dismiss notice"
            onPress={() => setNotice("")}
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

      {lessonsData && !lessonsData.reachable && (
        <View
          style={{
            backgroundColor: HEAT_LAMP_TINT,
            borderRadius: 8,
            padding: 9,
            marginBottom: 10,
            borderWidth: 1,
            borderColor: c.statusWarning,
          }}
        >
          <Text style={{ color: c.foreground, fontSize: 12 }}>
            Lessons unavailable: {lessonsData.errorMessage ?? "Could not reach /api/v1/lessons."}
          </Text>
        </View>
      )}

      {/* KPI Strip */}
      <View style={{ flexDirection: "row", flexWrap: "wrap", marginRight: -8, marginBottom: 6 }}>
        <StatTile
          eyebrow="REPEAT-VIOLATION RATE"
          value={repeatPct != null ? `${Math.round(repeatPct)}%` : "—"}
          sub={
            lessonsData?.reachable && summary
              ? `${summary.repeat_violations} repeat / ${summary.total_lessons} total lessons`
              : lessonsQuery.isLoading
                ? "Loading lessons…"
                : "Unavailable"
          }
          tone={repeatTone}
          tint={repeatPct != null && repeatPct >= 25 ? HEAT_LAMP_TINT : undefined}
          compact={compact}
          c={c}
        />
        <StatTile
          eyebrow="UNCONSOLIDATED LESSONS"
          value={
            brief?.reachable
              ? String(brief.total_unconsolidated)
              : lessonsData?.reachable && summary
                ? String(summary.unconsolidated_lessons)
                : "—"
          }
          sub={
            skill?.latest_run_stage
              ? `last consolidate: ${skill.latest_run_stage}${skill.latest_run_target ? ` (${skill.latest_run_target})` : ""}`
              : brief?.reachable
                ? `${brief.included_lessons} in consolidation brief`
                : "Waiting for skill-consolidate"
          }
          tone={
            (brief?.total_unconsolidated ?? summary?.unconsolidated_lessons ?? 0) >= 5
              ? c.statusWarning
              : c.accent
          }
          compact={compact}
          c={c}
        />
        <StatTile
          eyebrow="DETERMINISTIC CANDIDATES"
          value={
            lessonsData?.reachable && summary
              ? String(summary.deterministic_check_candidates)
              : "—"
          }
          sub={
            brief?.reachable
              ? `${brief.deterministic_candidate_count} unconsolidated · ${brief.owner_profile_count} owner rules`
              : "Rules promotable into lint/gate checks"
          }
          tone={
            (summary?.deterministic_check_candidates ?? 0) > 0 ? PASS_BRASS : c.border
          }
          compact={compact}
          c={c}
        />
        <StatTile
          eyebrow="ADVISOR RESCUE RATE"
          value={perfQuery.data?.reachable ? formatPctValue(advisor?.rescue_rate_pct) : "—"}
          sub={
            perfQuery.data?.reachable && advisor
              ? `${advisor.rescued_runs}/${advisor.consulted_runs} consulted runs · ${advisor.total_rounds} calls`
              : perfQuery.isLoading
                ? "Loading advisor telemetry…"
                : "Unavailable"
          }
          tone={(advisor?.rescued_runs ?? 0) > 0 ? c.statusSuccess : c.border}
          compact={compact}
          c={c}
        />
      </View>

      {/* Top repeated rules (by target & consolidation brief) + Advisor checkpoints & The Pass self-correction */}
      <View style={{ flexDirection: compact ? "column" : "row", alignItems: "flex-start" }}>
        <View
          style={{
            flex: 1,
            width: compact ? "100%" : undefined,
            backgroundColor: c.surface1,
            borderRadius: 10,
            padding: 11,
            borderWidth: 1,
            borderColor: c.border,
            marginRight: compact ? 0 : 10,
            marginBottom: 10,
          }}
        >
          <Text
            style={{
              color: c.foregroundMuted,
              fontSize: 10.5,
              fontWeight: "700",
              letterSpacing: 0.6,
              marginBottom: 6,
            }}
          >
            TOP REPEATED RULES BY TARGET
          </Text>
          {repeatRulesByTarget.length > 0 ? (
            repeatRulesByTarget.slice(0, 8).map((item, idx) => (
              <View
                key={`${item.target}:${item.rule}`}
                style={{
                  borderTopWidth: idx === 0 ? 0 : 1,
                  borderTopColor: c.border,
                  paddingVertical: 6,
                  flexDirection: "row",
                  flexWrap: "wrap",
                  justifyContent: "space-between",
                  alignItems: "center",
                }}
              >
                <View style={{ flex: 1, marginRight: 8 }}>
                  <Text numberOfLines={1} style={{ color: c.foreground, fontSize: 12.5, fontWeight: "600" }}>
                    {item.rule}
                  </Text>
                  <Text style={{ color: c.foregroundMuted, fontSize: 11 }}>{item.target}</Text>
                </View>
                <Pill label={`×${item.count}`} color={c.statusWarning} c={c} />
              </View>
            ))
          ) : summary && summary.top_repeated_rules.length > 0 ? (
            summary.top_repeated_rules.slice(0, 8).map((rule, idx) => (
              <View
                key={rule.rule_ref}
                style={{
                  borderTopWidth: idx === 0 ? 0 : 1,
                  borderTopColor: c.border,
                  paddingVertical: 6,
                  flexDirection: "row",
                  justifyContent: "space-between",
                  alignItems: "center",
                }}
              >
                <Text
                  numberOfLines={1}
                  style={{ color: c.foreground, fontSize: 12.5, fontWeight: "600", flex: 1, marginRight: 8 }}
                >
                  {rule.rule_ref}
                </Text>
                <Pill label={`×${rule.count}`} color={c.statusWarning} c={c} />
              </View>
            ))
          ) : (
            <Text style={{ color: c.foregroundMuted, fontSize: 12 }}>
              No repeated rule violations recorded yet.
            </Text>
          )}
        </View>

        <View
          style={{
            flex: 1,
            width: compact ? "100%" : undefined,
            backgroundColor: c.surface1,
            borderRadius: 10,
            padding: 11,
            borderWidth: 1,
            borderColor: c.border,
            marginBottom: 10,
          }}
        >
          <Text
            style={{
              color: c.foregroundMuted,
              fontSize: 10.5,
              fontWeight: "700",
              letterSpacing: 0.6,
              marginBottom: 6,
            }}
          >
            ADVISOR CHECKPOINTS & RECOVERY AT THE PASS
          </Text>
          {advisor && advisor.by_checkpoint.length > 0 ? (
            advisor.by_checkpoint.map((cp, idx) => (
              <View
                key={cp.checkpoint}
                style={{
                  borderTopWidth: idx === 0 ? 0 : 1,
                  borderTopColor: c.border,
                  paddingVertical: 5,
                  flexDirection: "row",
                  justifyContent: "space-between",
                  alignItems: "center",
                }}
              >
                <Text style={{ color: c.foreground, fontSize: 12.5, fontWeight: "600" }}>
                  {cp.checkpoint}
                </Text>
                <Text style={{ color: c.foregroundMuted, fontSize: 12 }}>
                  {cp.succeeded}/{cp.total} ok
                </Text>
              </View>
            ))
          ) : (
            <Text style={{ color: c.foregroundMuted, fontSize: 12 }}>
              No cross-provider advisor consultations in this window.
            </Text>
          )}

          {lqSummary && (
            <>
              <ChitDivider marginVertical={8} />
              <Text
                style={{
                  color: c.foregroundMuted,
                  fontSize: 10.5,
                  fontWeight: "700",
                  letterSpacing: 0.6,
                  marginBottom: 4,
                }}
              >
                AUTOMATIC RECOVERY AT THE PASS
              </Text>
              <Text style={{ color: c.foreground, fontSize: 12 }}>
                {lqSummary.merged} merged · {lqSummary.dequeued} dequeued · {lqSummary.totalRetries} auto-retr
                {lqSummary.totalRetries === 1 ? "y" : "ies"}
              </Text>
              {lqSummary.byKind.length > 0 && (
                <View style={{ flexDirection: "row", flexWrap: "wrap", marginTop: 4 }}>
                  {lqSummary.byKind.map(([kind, count]) => (
                    <Pill key={kind} label={`${kind} ×${count}`} color={c.statusWarning} c={c} />
                  ))}
                </View>
              )}
            </>
          )}

          <ChitDivider marginVertical={8} />

          <View style={{ flexDirection: "row", flexWrap: "wrap", alignItems: "center" }}>
            {canMutate ? (
              unconsolidatedTargets.map(([targetId, count]) => (
                <ActionButton
                  key={targetId}
                  label={`Consolidate ${targetId} (${count})`}
                  tone="primary"
                  disabled={consolidateMutation.isPending}
                  onPress={() => consolidateMutation.mutate(targetId)}
                  c={c}
                />
              ))
            ) : (
              unconsolidatedTargets.length > 0 && (
                <Text style={{ color: c.foregroundMuted, fontSize: 11.5 }}>
                  {access.label} · {unconsolidatedTargets.map(([t, n]) => `${t} (${n})`).join(", ")} ready for consolidation
                </Text>
              )
            )}
            {latestConsolidateHref && openUrl && (
              <ActionButton
                label="Latest consolidate PR ↗"
                tone="ghost"
                onPress={() => openUrl(latestConsolidateHref)}
                c={c}
              />
            )}
          </View>
        </View>
      </View>

      {/* Collapsible Consolidation Brief preview + Recent Lessons */}
      <View style={{ flexDirection: "row", flexWrap: "wrap", alignItems: "center" }}>
        {brief?.reachable && brief.markdown.length > 0 && (
          <Pressable
            accessibilityRole="button"
            accessibilityState={{ expanded: showBrief }}
            onPress={() => setShowBrief((v) => !v)}
            style={({ pressed }) => ({
              minHeight: 44,
              justifyContent: "center",
              paddingRight: 16,
              opacity: pressed ? 0.72 : 1,
            })}
          >
            <Text style={{ color: c.accent, fontSize: 12, fontWeight: "700" }}>
              {showBrief
                ? "▾ Hide consolidation brief"
                : `▸ Preview consolidation brief (${brief.included_lessons}/${brief.total_unconsolidated})`}
            </Text>
          </Pressable>
        )}
        {lessons.length > 0 && (
          <Pressable
            accessibilityRole="button"
            accessibilityState={{ expanded: showLessons }}
            onPress={() => setShowLessons((v) => !v)}
            style={({ pressed }) => ({
              minHeight: 44,
              justifyContent: "center",
              opacity: pressed ? 0.72 : 1,
            })}
          >
            <Text style={{ color: c.accent, fontSize: 12, fontWeight: "700" }}>
              {showLessons
                ? `▾ Hide recent work lessons (${lessons.length})`
                : `▸ Inspect recent work lessons (${lessons.length})`}
            </Text>
          </Pressable>
        )}
      </View>

      {showBrief && brief?.reachable && brief.markdown.length > 0 && (
        <View
          style={{
            backgroundColor: c.surface1,
            borderRadius: 10,
            padding: 10,
            borderWidth: 1,
            borderColor: c.border,
            marginTop: 6,
          }}
        >
          <Text selectable style={{ color: c.foreground, fontSize: 11.5, fontFamily: "monospace" }}>
            {brief.markdown}
          </Text>
        </View>
      )}

      {showLessons && lessons.length > 0 && (
        <View
          style={{
            backgroundColor: c.surface1,
            borderRadius: 10,
            paddingHorizontal: 10,
            paddingVertical: 4,
            borderWidth: 1,
            borderColor: c.border,
            marginTop: 6,
          }}
        >
          {lessons.slice(0, 20).map((lesson, idx) => (
            <View
              key={lesson.id}
              style={{
                borderTopWidth: idx === 0 ? 0 : 1,
                borderTopColor: c.border,
                paddingVertical: 8,
              }}
            >
              <View style={{ flexDirection: "row", flexWrap: "wrap", alignItems: "center" }}>
                <Pill label={lesson.target_id} color={passBrassText(c)} c={c} />
                <Pill label={lesson.source_kind} color={c.accent} c={c} />
                {lesson.repeat_violation && (
                  <Pill label="REPEAT VIOLATION" color={c.statusDanger} c={c} />
                )}
                {lesson.deterministic_check_candidate && (
                  <Pill label="DETERMINISTIC CHECK" color={c.statusWarning} c={c} />
                )}
                {lesson.consolidated_at && (
                  <Pill label="Consolidated" color={c.statusSuccess} c={c} />
                )}
                {!!lesson.rule_ref && (
                  <Text style={{ color: c.foregroundMuted, fontSize: 11.5, marginBottom: 4 }}>
                    {lesson.rule_ref}
                  </Text>
                )}
              </View>
              <Text style={{ color: c.foreground, fontSize: 12.5, marginTop: 2 }}>
                {lesson.summary}
              </Text>
              {(lesson.file_path || lesson.issue_ref) && (
                <Text style={{ color: c.foregroundMuted, fontSize: 11, marginTop: 2 }}>
                  {[lesson.issue_ref, lesson.file_path].filter(Boolean).join(" · ")}
                </Text>
              )}
            </View>
          ))}
        </View>
      )}
    </View>
  );
}

/**
 * 08 · AUTOMATION & SCHEDULE panel inside Health (`LAB-144`).
 * Powered by fast SQLite-only `GET /api/v1/schedule` (instant load, zero Lific/Paseo blocking)
 * with live controls via `kitchenRpc` (hidden in read-only / controller-offline mode).
 */
export function AutomationSchedulePanel({
  hostId,
  compact,
  sectionNum = "04",
  c,
}: {
  hostId: string;
  compact: boolean;
  sectionNum?: string;
  c: Colors;
}) {
  const askSchedule = useRpc(orderUpSchedule);
  const kitchen = useRpc(kitchenRpc);
  const cache = useQueryClient();

  const [hour, setHour] = useState("09");
  const [minute, setMinute] = useState("00");
  const [dirty, setDirty] = useState(false);
  const [notice, setNotice] = useState("");

  const scheduleKey = ["order-up.schedule", hostId];
  const scheduleQuery = useQuery({
    queryKey: scheduleKey,
    queryFn: () => askSchedule({}),
    refetchInterval: 45_000,
  });

  const data = scheduleQuery.data;
  const access = scheduleAccess(data);
  const canMutate = access.canMutate;

  useEffect(() => {
    if (!data?.schedule || dirty) return;
    setHour(String(data.schedule.hour).padStart(2, "0"));
    setMinute(String(data.schedule.minute).padStart(2, "0"));
  }, [data?.schedule?.hour, data?.schedule?.minute, dirty]);

  const mutation = useMutation({
    mutationFn: (input: Parameters<typeof kitchen>[0]) => kitchen(input),
    onSuccess: (res) => {
      if (res.message) setNotice(res.message);
      setDirty(false);
      void cache.invalidateQueries({ queryKey: scheduleKey });
      void cache.invalidateQueries({ queryKey: ["order-up.board", hostId] });
    },
    onError: (err: Error) => {
      setNotice(cleanRpcError(err.message));
    },
  });

  const parsedHour = Number.parseInt(hour, 10);
  const parsedMin = Number.parseInt(minute, 10);
  const validTime =
    /^\d{1,2}$/.test(hour.trim()) &&
    /^\d{1,2}$/.test(minute.trim()) &&
    parsedHour >= 0 &&
    parsedHour <= 23 &&
    parsedMin >= 0 &&
    parsedMin <= 59;

  const sched = data?.schedule;
  const schedEnabled = Boolean(sched?.enabled);
  const configuredTime = sched
    ? `${String(sched.hour).padStart(2, "0")}:${String(sched.minute).padStart(2, "0")}`
    : `${hour.padStart(2, "0")}:${minute.padStart(2, "0")}`;

  const bw = data?.builder_watcher;
  const bwEnabled = Boolean(bw?.config.enabled);
  const bwMode = bw?.config.mode ?? "shadow";
  const openEscalations = (bw?.active_escalations ?? []).filter((e) => !e.dismissed);
  const latestRun = bw?.recent_runs?.[0] ?? null;
  const tripwireMins = Math.round((bw?.config.tripwire_interval_secs ?? 300) / 60);
  const auditHours = Math.round((bw?.config.audit_interval_secs ?? 14400) / 3600);

  return (
    <View
      style={{
        backgroundColor: c.surface0,
        borderRadius: 12,
        padding: 12,
        borderWidth: 1,
        borderColor: c.border,
        marginTop: 14,
      }}
    >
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
          {sectionNum} · <Text style={{ color: passBrassText(c) }}>AUTOMATION</Text> · SCHEDULE & BUILDER WATCHER
        </Text>
        {data && (
          <Text style={{ color: c.foregroundMuted, fontSize: 11.5 }}>
            {access.canMutate ? `● ${access.label}` : `○ ${access.label}`}
            {data.worker_ready === false ? " · verifier paused" : ""}
          </Text>
        )}
      </View>

      {!!notice && (
        <View
          accessibilityLiveRegion="polite"
          style={{
            backgroundColor: c.surface1,
            borderRadius: 8,
            padding: 9,
            marginBottom: 10,
            borderWidth: 1,
            borderColor: c.accent,
            flexDirection: "row",
            justifyContent: "space-between",
            alignItems: "center",
          }}
        >
          <Text style={{ color: c.foreground, fontSize: 12, flex: 1, marginRight: 8 }}>{notice}</Text>
          <Pressable
            accessibilityRole="button"
            accessibilityLabel="Dismiss schedule notice"
            onPress={() => setNotice("")}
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

      {scheduleQuery.isLoading && !data ? (
        <Text style={{ color: c.foregroundMuted, fontSize: 13 }}>Loading schedule…</Text>
      ) : !data?.reachable ? (
        <Text style={{ color: c.statusWarning, fontSize: 13 }}>
          {data?.errorMessage ?? "Could not reach /api/v1/schedule."}
        </Text>
      ) : (
        <View style={{ flexDirection: compact ? "column" : "row", alignItems: "flex-start" }}>
          {/* Weekday triage schedule */}
          <View
            style={{
              flex: 1,
              width: compact ? "100%" : undefined,
              backgroundColor: c.surface1,
              borderRadius: 10,
              padding: 12,
              borderWidth: 1,
              borderColor: c.border,
              borderLeftWidth: 4,
              borderLeftColor: schedEnabled ? c.statusSuccess : c.border,
              marginRight: compact ? 0 : 10,
              marginBottom: 10,
            }}
          >
            <View style={{ flexDirection: "row", flexWrap: "wrap", justifyContent: "space-between", alignItems: "center" }}>
              <Text style={{ color: c.foreground, fontSize: 14.5, fontWeight: "700" }}>
                Weekday triage
              </Text>
              <Pill
                label={
                  schedEnabled ? `● On · ${configuredTime} ET` : `○ Paused · ${configuredTime} ET`
                }
                color={schedEnabled ? c.statusSuccess : c.foregroundMuted}
                c={c}
              />
            </View>
            <Text style={{ color: c.foregroundMuted, fontSize: 12, marginTop: 3 }}>
              Posts a daily decision list in Paseo. Uses zero agent calls.
              {sched?.last ? ` Last run: ${sched.last}.` : ""}
            </Text>

            {canMutate && (
              <>
                <ChitDivider marginVertical={8} />
                <View style={{ flexDirection: "row", flexWrap: "wrap", alignItems: "center" }}>
                  <TextInput
                    accessibilityLabel="Triage hour"
                    value={hour}
                    onChangeText={(v) => {
                      setDirty(true);
                      setHour(v);
                    }}
                    keyboardType="number-pad"
                    maxLength={2}
                    style={{
                      color: c.foreground,
                      backgroundColor: c.surface0,
                      borderWidth: 1,
                      borderColor: validTime ? c.border : c.statusDanger,
                      borderRadius: 7,
                      width: 52,
                      minHeight: 44,
                      paddingVertical: 6,
                      textAlign: "center",
                      fontWeight: "700",
                      fontSize: 14,
                    }}
                  />
                  <Text style={{ color: c.foregroundMuted, fontWeight: "700", marginHorizontal: 5 }}>:</Text>
                  <TextInput
                    accessibilityLabel="Triage minute"
                    value={minute}
                    onChangeText={(v) => {
                      setDirty(true);
                      setMinute(v);
                    }}
                    keyboardType="number-pad"
                    maxLength={2}
                    style={{
                      color: c.foreground,
                      backgroundColor: c.surface0,
                      borderWidth: 1,
                      borderColor: validTime ? c.border : c.statusDanger,
                      borderRadius: 7,
                      width: 52,
                      minHeight: 44,
                      paddingVertical: 6,
                      textAlign: "center",
                      fontWeight: "700",
                      fontSize: 14,
                      marginRight: 10,
                    }}
                  />
                  <ActionButton
                    label={schedEnabled ? "Save" : "Enable"}
                    tone="primary"
                    disabled={!validTime || mutation.isPending}
                    onPress={() =>
                      mutation.mutate({
                        action: "schedule",
                        enabled: true,
                        hour: parsedHour,
                        minute: parsedMin,
                      })
                    }
                    c={c}
                  />
                  <ActionButton
                    label="Pause"
                    tone="ghost"
                    disabled={!schedEnabled || mutation.isPending}
                    onPress={() =>
                      mutation.mutate({
                        action: "schedule",
                        enabled: false,
                        hour: sched?.hour ?? 9,
                        minute: sched?.minute ?? 0,
                      })
                    }
                    c={c}
                  />
                </View>
              </>
            )}
          </View>

          {/* Builder Watcher */}
          <View
            style={{
              flex: 1.25,
              width: compact ? "100%" : undefined,
              backgroundColor: openEscalations.length > 0 ? HEAT_LAMP_TINT : c.surface1,
              borderRadius: 10,
              padding: 12,
              borderWidth: 1,
              borderColor: openEscalations.length > 0 ? c.statusDanger : c.border,
              borderLeftWidth: 4,
              borderLeftColor:
                openEscalations.length > 0
                  ? c.statusDanger
                  : bwEnabled
                    ? bwMode === "remediate"
                      ? c.statusSuccess
                      : PASS_BRASS
                    : c.border,
              marginBottom: 10,
            }}
          >
            <View style={{ flexDirection: "row", flexWrap: "wrap", justifyContent: "space-between", alignItems: "center" }}>
              <Text style={{ color: c.foreground, fontSize: 14.5, fontWeight: "700" }}>
                Builder watcher
              </Text>
              <Pill
                label={
                  bwEnabled
                    ? bwMode === "remediate"
                      ? "● Active remediation"
                      : "● Shadow + escalate"
                    : "○ Off"
                }
                color={
                  bwEnabled
                    ? bwMode === "remediate"
                      ? c.statusSuccess
                      : passBrassText(c)
                    : c.foregroundMuted
                }
                c={c}
              />
            </View>
            <Text style={{ color: c.foregroundMuted, fontSize: 12, marginTop: 3 }}>
              {tripwireMins}m tripwire · {auditHours}h audit
              {bw?.last_status ? ` · last status: ${bw.last_status}` : ""}
            </Text>
            {!!data?.builder_watcher_error && (
              <Text style={{ color: c.statusWarning, fontSize: 12, marginTop: 4 }}>
                {data.builder_watcher_error}
              </Text>
            )}
            {!!bw?.last_summary && (
              <Text style={{ color: c.foreground, fontSize: 12.5, marginTop: 5 }}>
                {bw.last_summary}
              </Text>
            )}
            {!!bw?.last_error && (
              <Text style={{ color: c.statusDanger, fontSize: 12, marginTop: 4 }}>
                Last error: {bw.last_error}
              </Text>
            )}

            {openEscalations.length > 0 && (
              <View style={{ marginTop: 8 }}>
                <Text style={{ color: c.statusDanger, fontSize: 11, fontWeight: "700", marginBottom: 4 }}>
                  ACTIVE ESCALATIONS ({openEscalations.length})
                </Text>
                {openEscalations.map((esc) => (
                  <View
                    key={esc.fingerprint}
                    style={{
                      backgroundColor: c.surface0,
                      borderRadius: 7,
                      padding: 8,
                      marginBottom: 5,
                      borderWidth: 1,
                      borderColor: c.statusDanger,
                    }}
                  >
                    <Text style={{ color: c.foreground, fontSize: 12.5, fontWeight: "700" }}>
                      {esc.issue_ref ? `${esc.issue_ref} · ` : ""}
                      {esc.title}
                    </Text>
                    <Text style={{ color: c.foregroundMuted, fontSize: 11.5, marginTop: 2 }}>
                      {esc.reason}
                    </Text>
                    {canMutate && (
                      <ActionButton
                        label="Dismiss"
                        tone="ghost"
                        disabled={mutation.isPending}
                        onPress={() =>
                          mutation.mutate({
                            action: "builder_watcher",
                            operation: "dismiss_escalation",
                            fingerprint: esc.fingerprint,
                          })
                        }
                        c={c}
                      />
                    )}
                  </View>
                ))}
              </View>
            )}

            {latestRun && latestRun.actions.length > 0 && (
              <View style={{ marginTop: 6 }}>
                <Text style={{ color: c.foregroundMuted, fontSize: 10.5, fontWeight: "700" }}>
                  LATEST ACTIONS ({latestRun.mode})
                </Text>
                {latestRun.actions.slice(0, 3).map((a, idx) => (
                  <Text
                    key={`${a.action}:${a.target}:${idx}`}
                    style={{ color: c.foregroundMuted, fontSize: 11.5, marginTop: 2 }}
                  >
                    • {a.outcome}: {a.action} ({a.target}) — {a.reason}
                  </Text>
                ))}
              </View>
            )}

            {canMutate && (
              <>
                <ChitDivider marginVertical={8} />
                <View style={{ flexDirection: "row", flexWrap: "wrap" }}>
                  <ActionButton
                    label={bwEnabled ? "Pause watcher" : "Enable watcher"}
                    tone={bwEnabled ? "ghost" : "primary"}
                    disabled={mutation.isPending}
                    onPress={() =>
                      mutation.mutate({
                        action: "builder_watcher",
                        operation: "configure",
                        enabled: !bwEnabled,
                      })
                    }
                    c={c}
                  />
                  <ActionButton
                    label={bwMode === "shadow" ? "Switch to remediate" : "Switch to shadow"}
                    tone="ghost"
                    disabled={mutation.isPending}
                    onPress={() =>
                      mutation.mutate({
                        action: "builder_watcher",
                        operation: "configure",
                        mode: bwMode === "shadow" ? "remediate" : "shadow",
                      })
                    }
                    c={c}
                  />
                  <ActionButton
                    label="Run review now"
                    tone="ghost"
                    disabled={mutation.isPending}
                    onPress={() =>
                      mutation.mutate({
                        action: "builder_watcher",
                        operation: "run_now",
                      })
                    }
                    c={c}
                  />
                </View>
              </>
            )}
          </View>
        </View>
      )}
    </View>
  );
}
