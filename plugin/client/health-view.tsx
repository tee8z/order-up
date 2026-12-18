import { useState } from "react";
import { Pressable, Text, View } from "react-native";
import { useRpc, type PluginScreenProps } from "@getpaseo/plugin/client";
import { useQuery } from "@tanstack/react-query";
import {
  formatHealthMinutes,
  formatHealthPct,
  orderUpHealth,
  type AgentHealthRow,
  type BuilderHealthReport,
  type HealthWindowHours,
  type ModelHealthRow,
  type ProjectHealthRow,
  type TimelineSpan,
  type WaitCauseStat,
} from "../shared/health";
import { safeHttpsUrl } from "../shared/land-queue";
import {
  orderUpTestsHealth,
  unhealthyTests,
  type TestHealthCounts,
  type TestHealthEntry,
  type TestHealthReport,
} from "../shared/test-health";
import { EXCLUSIVE_TINT, HEAT_LAMP_TINT, PassButton, exclusiveAccent, passBrassText } from "./pass-ui";
import { formatProviderModel } from "./provider-format";
import { AutomationSchedulePanel, SelfCorrectionPanel } from "./self-correction-panel";

type Colors = PluginScreenProps["theme"]["colors"];

const WINDOWS: readonly { hours: HealthWindowHours; label: string }[] = [
  { hours: 24, label: "24h" },
  { hours: 48, label: "48h" },
  { hours: 168, label: "7d" },
];

function KpiCard({
  eyebrow,
  value,
  sub,
  toneColor,
  tint,
  compact,
  c,
}: {
  eyebrow: string;
  value: string;
  sub: string;
  toneColor: string;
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
        borderTopColor: toneColor,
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

function SwimlaneGantt({
  spans,
  timelineHours,
  c,
}: {
  spans: readonly TimelineSpan[];
  timelineHours: number;
  c: Colors;
}) {
  const rows = [
    { key: "whole", label: "Whole", match: (s: TimelineSpan) => s.lane === "exclusive" },
    { key: "s1", label: "S1", match: (s: TimelineSpan) => s.lane !== "exclusive" && s.slot === 0 },
    { key: "s2", label: "S2", match: (s: TimelineSpan) => s.lane !== "exclusive" && s.slot === 1 },
    { key: "s3", label: "S3", match: (s: TimelineSpan) => s.lane !== "exclusive" && s.slot >= 2 },
  ];
  const totalMin = Math.max(1, timelineHours * 60);
  const pct = (m: number) => Math.max(0, Math.min(100, (m / totalMin) * 100));

  return (
    <View style={{ marginTop: 10 }}>
      <View style={{ flexDirection: "row", justifyContent: "space-between", alignItems: "center", marginBottom: 6 }}>
        <Text style={{ color: c.foregroundMuted, fontSize: 11, fontWeight: "700", letterSpacing: 0.6 }}>
          LAST {timelineHours}H BUILDER SWIMLANE
        </Text>
        <Text style={{ color: c.foregroundMuted, fontSize: 11 }}>
          amber wait · violet whole · green/red run
        </Text>
      </View>
      {spans.length === 0 ? (
        <Text style={{ color: c.foregroundMuted, fontSize: 12 }}>
          No gate activity in the last {timelineHours} hours.
        </Text>
      ) : (
        <View
          accessible
          accessibilityLabel={`Last ${timelineHours} hours builder swimlane with ${spans.length} gate runs across whole-builder and shared slots`}
          style={{
            backgroundColor: c.surface1,
            borderRadius: 9,
            padding: 10,
            borderWidth: 1,
            borderColor: c.border,
          }}
        >
          {rows.map((row, idx) => {
            const items = spans.filter(row.match);
            return (
              <View
                key={row.key}
                style={{
                  flexDirection: "row",
                  alignItems: "center",
                  paddingVertical: 5,
                  borderTopWidth: idx === 0 ? 0 : 1,
                  borderTopColor: c.border,
                }}
              >
                <Text
                  style={{
                    width: 44,
                    fontSize: 11,
                    fontWeight: "700",
                    color: row.key === "whole" ? exclusiveAccent(c) : c.foregroundMuted,
                  }}
                >
                  {row.label}
                </Text>
                <View
                  style={{
                    flex: 1,
                    height: 16,
                    borderRadius: 4,
                    backgroundColor: c.surface0,
                    position: "relative",
                    overflow: "hidden",
                  }}
                >
                  {items.map((span, sIdx) => {
                    const qLeft = pct(span.queuedOffsetMin);
                    const eRight = pct(span.endOffsetMin);
                    const admLeft = span.admittedOffsetMin != null ? pct(span.admittedOffsetMin) : null;
                    const waitWidth =
                      admLeft != null ? Math.max(0, admLeft - qLeft) : Math.max(1.2, eRight - qLeft);
                    const runWidth = admLeft != null ? Math.max(1.2, eRight - admLeft) : 0;
                    const runColor =
                      span.lane === "exclusive"
                        ? exclusiveAccent(c)
                        : span.outcome === "ok"
                          ? c.statusSuccess
                          : span.outcome === "fail" || span.outcome === "hung"
                            ? c.statusDanger
                            : c.accent;
                    return (
                      <View
                        key={`${span.project}:${span.queuedOffsetMin}:${sIdx}`}
                        pointerEvents="none"
                        style={{ position: "absolute", left: 0, right: 0, top: 0, bottom: 0 }}
                      >
                        {waitWidth > 0.3 && (
                          <View
                            style={{
                              position: "absolute",
                              left: `${qLeft}%`,
                              width: `${Math.min(100 - qLeft, waitWidth)}%`,
                              top: 6,
                              height: 4,
                              borderRadius: 2,
                              backgroundColor: c.statusWarning,
                              opacity: 0.55,
                            }}
                          />
                        )}
                        {admLeft != null && runWidth > 0 && (
                          <View
                            style={{
                              position: "absolute",
                              left: `${admLeft}%`,
                              width: `${Math.min(100 - admLeft, runWidth)}%`,
                              top: 2,
                              height: 12,
                              borderRadius: 3,
                              backgroundColor: runColor,
                            }}
                          />
                        )}
                      </View>
                    );
                  })}
                </View>
              </View>
            );
          })}
          <View style={{ flexDirection: "row", justifyContent: "space-between", paddingLeft: 44, marginTop: 4 }}>
            <Text style={{ color: c.foregroundMuted, fontSize: 10 }}>-{totalMin}m</Text>
            <Text style={{ color: c.foregroundMuted, fontSize: 10 }}>-{Math.round(totalMin / 2)}m</Text>
            <Text style={{ color: c.foregroundMuted, fontSize: 10 }}>now</Text>
          </View>
        </View>
      )}
    </View>
  );
}

function WaitCausesPanel({ causes, c }: { causes: readonly WaitCauseStat[]; c: Colors }) {
  if (causes.length === 0) {
    return (
      <Text style={{ color: c.foregroundMuted, fontSize: 12, marginTop: 8 }}>
        No queue wait causes recorded in this window.
      </Text>
    );
  }
  return (
    <View style={{ marginTop: 10 }}>
      <Text style={{ color: c.foregroundMuted, fontSize: 11, fontWeight: "700", letterSpacing: 0.6, marginBottom: 6 }}>
        WAIT-CAUSE ATTRIBUTION
      </Text>
      {causes.map((row) => {
        const isDrain = row.cause.toLowerCase().includes("whole-builder");
        const barColor = isDrain ? exclusiveAccent(c) : c.statusWarning;
        return (
          <View key={row.cause} style={{ marginBottom: 8 }}>
            <View style={{ flexDirection: "row", justifyContent: "space-between", alignItems: "baseline" }}>
              <Text style={{ color: c.foreground, fontSize: 12.5, fontWeight: "600", flex: 1, marginRight: 8 }}>
                {row.cause}
              </Text>
              <Text style={{ color: c.foregroundMuted, fontSize: 11.5 }}>
                {formatHealthMinutes(row.totalWaitMinutes)} · {row.admissions} gates · p90{" "}
                {formatHealthMinutes(row.p90WaitMinutes)} ({Math.round(row.sharePct)}%)
              </Text>
            </View>
            <View
              style={{
                height: 6,
                borderRadius: 999,
                backgroundColor: c.surface2,
                overflow: "hidden",
                marginTop: 4,
              }}
            >
              <View
                style={{
                  height: "100%",
                  width: `${Math.max(2, Math.min(100, Math.round(row.sharePct)))}%`,
                  backgroundColor: barColor,
                  borderRadius: 999,
                }}
              />
            </View>
          </View>
        );
      })}
    </View>
  );
}

function isArchivedStatus(status: string): boolean {
  return status === "archived" || status === "ended" || status === "closed";
}

function AgentRowCard({
  agent,
  liveAgentIds,
  openAgent,
  c,
}: {
  agent: AgentHealthRow;
  liveAgentIds: ReadonlySet<string>;
  openAgent?: (id: string) => void;
  c: Colors;
}) {
  const archived = isArchivedStatus(agent.status);
  const canOpen = Boolean(openAgent && (liveAgentIds.has(agent.agentId) || !archived));
  const severe = !archived && (agent.status === "error" || agent.failStreak >= 3 || agent.hung > 0);
  const stuck = !archived && Boolean(agent.stuckReason);
  const borderCol = severe ? c.statusDanger : stuck ? c.statusWarning : c.border;

  return (
    <View
      style={{
        backgroundColor: stuck ? HEAT_LAMP_TINT : c.surface1,
        borderRadius: 9,
        padding: 10,
        marginBottom: 7,
        borderWidth: 1,
        borderColor: borderCol,
        borderLeftWidth: 3,
        borderLeftColor: severe
          ? c.statusDanger
          : stuck
            ? c.statusWarning
            : archived
              ? c.border
              : c.statusSuccess,
      }}
    >
      <View style={{ flexDirection: "row", justifyContent: "space-between", alignItems: "center" }}>
        <View style={{ flex: 1, marginRight: 8 }}>
          <Text style={{ color: c.foreground, fontSize: 13, fontWeight: "700" }} numberOfLines={1}>
            {agent.title}
          </Text>
          <Text style={{ color: c.foregroundMuted, fontSize: 11.5, marginTop: 1 }} numberOfLines={1}>
            {[
              agent.project ? agent.project.split("/").pop() : null,
              formatProviderModel(agent.provider, agent.model),
              agent.status,
              agent.lastGateTitle ? `last: ${agent.lastGateTitle}` : null,
            ]
              .filter(Boolean)
              .join(" · ")}
          </Text>
        </View>
        {canOpen && (
          <Pressable
            accessibilityRole="button"
            accessibilityLabel={`Open chat for ${agent.title}`}
            hitSlop={4}
            onPress={() => openAgent!(agent.agentId)}
            style={({ pressed }) => ({
              minHeight: 44,
              minWidth: 44,
              justifyContent: "center",
              alignItems: "center",
              paddingHorizontal: 12,
              borderRadius: 7,
              backgroundColor: c.surface2,
              borderWidth: 1,
              borderColor: c.border,
              opacity: pressed ? 0.72 : 1,
            })}
          >
            <Text style={{ color: c.accent, fontSize: 12, fontWeight: "700" }}>Chat ↗</Text>
          </Pressable>
        )}
      </View>

      <View style={{ flexDirection: "row", flexWrap: "wrap", alignItems: "center", justifyContent: "space-between", marginTop: 6 }}>
        <View style={{ flexDirection: "row", flexWrap: "wrap", alignItems: "center", marginRight: 8 }}>
          {agent.stuckReason && !archived ? (
            <Text
              style={{
                color: severe ? c.statusDanger : c.statusWarning,
                fontSize: 11.5,
                fontWeight: "700",
                marginRight: 10,
              }}
            >
              {severe ? "■ " : "! "}
              {agent.stuckReason}
            </Text>
          ) : archived ? (
            <Text style={{ color: c.foregroundMuted, fontSize: 11.5, fontWeight: "600", marginRight: 10 }}>
              · {agent.status === "ended" ? "Ended" : agent.status === "closed" ? "Closed" : "Archived"}
            </Text>
          ) : (
            <Text style={{ color: c.statusSuccess, fontSize: 11.5, fontWeight: "600", marginRight: 10 }}>
              ✓ Nominal
            </Text>
          )}
          {agent.recentOutcomes.length > 0 && (
            <View
              accessible
              accessibilityLabel={`Recent gate outcomes: ${agent.recentOutcomes.join(", ")}`}
              style={{ flexDirection: "row", alignItems: "center", marginRight: 8 }}
            >
              {agent.recentOutcomes.map((o, idx) => (
                <View
                  key={`${agent.agentId}:o:${idx}`}
                  style={{
                    width: 7,
                    height: 9,
                    borderRadius: 2,
                    marginRight: 2,
                    backgroundColor:
                      o === "ok"
                        ? c.statusSuccess
                        : o === "fail" || o === "hung"
                          ? c.statusDanger
                          : c.foregroundMuted,
                  }}
                />
              ))}
            </View>
          )}
        </View>
        <Text style={{ color: c.foregroundMuted, fontSize: 11.5 }}>
          {agent.gates > 0
            ? `${agent.passed}✓ ${agent.failed}✗ · wait ${formatHealthMinutes(agent.totalWaitMinutes)} · run ${formatHealthMinutes(agent.totalRunMinutes)}`
            : agent.lastActivityMinutes != null
              ? `active ${formatHealthMinutes(agent.lastActivityMinutes)}`
              : "no gates yet"}
        </Text>
      </View>
    </View>
  );
}

function ModelRow({ model, first, c }: { model: ModelHealthRow; first: boolean; c: Colors }) {
  const passTone =
    model.passRatePct == null
      ? c.foregroundMuted
      : model.passRatePct >= 80
        ? c.statusSuccess
        : model.passRatePct >= 60
          ? c.statusWarning
          : c.statusDanger;
  return (
    <View
      style={{
        borderTopWidth: first ? 0 : 1,
        borderTopColor: c.border,
        paddingVertical: 8,
        flexDirection: "row",
        flexWrap: "wrap",
        justifyContent: "space-between",
        alignItems: "center",
      }}
    >
      <View style={{ marginRight: 8 }}>
        <Text style={{ color: c.foreground, fontSize: 13, fontWeight: "700" }}>{model.model}</Text>
        <Text style={{ color: c.foregroundMuted, fontSize: 11.5 }}>
          {model.agents} {model.agents === 1 ? "agent" : "agents"} · {model.gates} gates ·{" "}
          {model.avgFailsPerAgent.toFixed(1)} fails/agent
          {model.hung > 0 ? ` · ${model.hung} hung` : ""}
        </Text>
      </View>
      <View style={{ alignItems: "flex-end" }}>
        <Text style={{ color: passTone, fontSize: 13, fontWeight: "700" }}>
          {formatHealthPct(model.passRatePct)} pass
        </Text>
        <Text style={{ color: c.foregroundMuted, fontSize: 11.5 }}>
          run {formatHealthMinutes(model.totalRunMinutes)} · wait {formatHealthMinutes(model.totalWaitMinutes)}
        </Text>
      </View>
    </View>
  );
}

function ProjectRow({
  project,
  first,
  selected,
  compact,
  onSelect,
  c,
}: {
  project: ProjectHealthRow;
  first: boolean;
  selected: boolean;
  compact: boolean;
  onSelect: () => void;
  c: Colors;
}) {
  const excl = exclusiveAccent(c);
  return (
    <Pressable
      accessibilityRole="button"
      accessibilityState={{ selected }}
      onPress={onSelect}
      style={({ pressed }) => ({
        borderTopWidth: first ? 0 : 1,
        borderTopColor: c.border,
        minHeight: 44,
        paddingVertical: 10,
        paddingHorizontal: 8,
        borderRadius: 6,
        backgroundColor: selected ? c.surface2 : "transparent",
        opacity: pressed ? 0.72 : 1,
        flexDirection: "row",
        flexWrap: "wrap",
        justifyContent: "space-between",
        alignItems: "center",
      })}
    >
      <View style={{ flex: 1, minWidth: compact ? 0 : 160, marginRight: 8 }}>
        <View style={{ flexDirection: "row", flexWrap: "wrap", alignItems: "center" }}>
          <Text style={{ color: c.foreground, fontSize: 13, fontWeight: "700", marginRight: 6 }}>
            {project.project}
          </Text>
          {project.unmeasuredOffender && (
            <View
              style={{
                paddingHorizontal: 6,
                paddingVertical: 1,
                borderRadius: 5,
                borderWidth: 1,
                borderColor: excl,
                backgroundColor: EXCLUSIVE_TINT,
              }}
            >
              <Text style={{ color: excl, fontSize: 10.5, fontWeight: "700" }}>
                {project.exclusiveGates} whole · needs contract
              </Text>
            </View>
          )}
        </View>
        <Text style={{ color: c.foregroundMuted, fontSize: 11.5, marginTop: 2 }}>
          {project.gates} gates · {formatHealthPct(project.passRatePct)} pass
          {project.topSlowJob ? ` · slowest: ${project.topSlowJob}` : ""}
        </Text>
      </View>
      <View style={{ alignItems: "flex-end" }}>
        <Text style={{ color: c.foreground, fontSize: 12, fontWeight: "600" }}>
          wait p50 {formatHealthMinutes(project.waitP50Minutes)} / p90 {formatHealthMinutes(project.waitP90Minutes)}
        </Text>
        <Text style={{ color: c.foregroundMuted, fontSize: 11.5 }}>
          run p50 {formatHealthMinutes(project.runP50Minutes)} / p90 {formatHealthMinutes(project.runP90Minutes)} · total{" "}
          {formatHealthMinutes(project.totalWaitMinutes + project.totalRunMinutes)}
        </Text>
      </View>
    </Pressable>
  );
}

function TestHealthRowCard({
  entry,
  first,
  compact,
  openUrl,
  c,
}: {
  entry: TestHealthEntry;
  first: boolean;
  compact: boolean;
  openUrl?: (url: string) => void;
  c: Colors;
}) {
  const broken = entry.healthStatus === "broken";
  const tone = broken ? c.statusDanger : c.statusWarning;
  const repoShort = entry.repository.split("/").pop() ?? entry.repository;
  const ciHref = safeHttpsUrl(entry.lastUrl);
  const statParts = [
    entry.failCount > 0 ? `${entry.failCount} fail` : "",
    entry.hungCount > 0 ? `${entry.hungCount} hung` : "",
    entry.flakeCount > 0 ? `${entry.flakeCount} flake` : "",
    entry.passCount > 0 ? `${entry.passCount} pass` : "",
    entry.distinctHeadsFailed > 1 ? `${entry.distinctHeadsFailed} heads` : "",
  ].filter(Boolean);

  return (
    <View
      style={{
        borderTopWidth: first ? 0 : 1,
        borderTopColor: c.border,
        paddingVertical: 9,
        flexDirection: "row",
        flexWrap: "wrap",
        justifyContent: "space-between",
        alignItems: "center",
      }}
    >
      <View style={{ flex: 1, minWidth: compact ? 0 : 200, marginRight: 8 }}>
        <View style={{ flexDirection: "row", flexWrap: "wrap", alignItems: "center" }}>
          <View
            style={{
              paddingHorizontal: 6,
              paddingVertical: 1,
              borderRadius: 5,
              borderWidth: 1,
              borderColor: tone,
              backgroundColor: broken ? c.surface2 : HEAT_LAMP_TINT,
              marginRight: 6,
            }}
          >
            <Text style={{ color: tone, fontSize: 10.5, fontWeight: "700" }}>
              {broken ? "■ BROKEN" : "! FLAKY"}
            </Text>
          </View>
          <Text style={{ color: c.foreground, fontSize: 12.5, fontWeight: "700", marginRight: 6 }}>
            {repoShort}
          </Text>
          <Text selectable style={{ color: c.foreground, fontSize: 12.5, flexShrink: 1 }} numberOfLines={2}>
            {entry.testName}
          </Text>
        </View>
        <View style={{ flexDirection: "row", flexWrap: "wrap", alignItems: "center", marginTop: 3 }}>
          <Text style={{ color: c.foregroundMuted, fontSize: 11.5, marginRight: 8 }}>
            {statParts.length > 0 ? statParts.join(" · ") : `last: ${entry.lastOutcome}`}
          </Text>
          {entry.openFlakeIssue && (
            <View
              style={{
                paddingHorizontal: 6,
                paddingVertical: 1,
                borderRadius: 5,
                borderWidth: 1,
                borderColor: c.border,
                backgroundColor: c.surface2,
              }}
            >
              <Text style={{ color: c.foregroundMuted, fontSize: 10.5, fontWeight: "600" }}>
                issue: {entry.openFlakeIssue}
              </Text>
            </View>
          )}
        </View>
      </View>
      {ciHref && openUrl && (
        <Pressable
          accessibilityRole="button"
          accessibilityLabel={`Open CI link for ${entry.testName}`}
          hitSlop={4}
          onPress={() => openUrl(ciHref)}
          style={({ pressed }) => ({
            minHeight: 44,
            minWidth: 44,
            justifyContent: "center",
            alignItems: "center",
            paddingHorizontal: 12,
            borderRadius: 6,
            borderWidth: 1,
            borderColor: c.border,
            backgroundColor: c.surface2,
            opacity: pressed ? 0.72 : 1,
          })}
        >
          <Text style={{ color: c.accent, fontSize: 12, fontWeight: "700" }}>CI ↗</Text>
        </Pressable>
      )}
    </View>
  );
}

function TestHealthPanel({
  report,
  isLoading,
  projectFilter,
  matchesProject,
  serverFiltered,
  compact,
  openUrl,
  c,
}: {
  report: TestHealthReport | undefined;
  isLoading: boolean;
  projectFilter: string | null;
  matchesProject: (candidate: string | null) => boolean;
  serverFiltered: boolean;
  compact: boolean;
  openUrl?: (url: string) => void;
  c: Colors;
}) {
  const matchedTests = report
    ? serverFiltered
      ? report.tests
      : report.tests.filter((t) => matchesProject(t.repository))
    : [];
  const counts: TestHealthCounts =
    report && !serverFiltered && projectFilter
      ? matchedTests.reduce<TestHealthCounts>(
          (acc, t) => {
            acc[t.healthStatus] += 1;
            return acc;
          },
          { healthy: 0, flaky: 0, broken: 0, unknown: 0 },
        )
      : report?.counts ?? { healthy: 0, flaky: 0, broken: 0, unknown: 0 };
  const alerts = unhealthyTests(matchedTests);
  const shown = alerts.slice(0, 20);
  const extraCount = Math.max(0, alerts.length - shown.length);
  const windowDays = report?.windowDays ?? 14;

  return (
    <View
      style={{
        backgroundColor: c.surface1,
        borderRadius: 12,
        padding: 12,
        borderWidth: 1,
        borderColor: counts.broken > 0 ? c.statusDanger : counts.flaky > 0 ? c.statusWarning : c.border,
        marginBottom: 14,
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
          style={{ color: c.foregroundMuted, fontSize: 11, fontWeight: "700", letterSpacing: 0.8, marginRight: 8 }}
        >
          06 · <Text style={{ color: passBrassText(c) }}>TESTS</Text> · TEST HEALTH ({windowDays}D)
        </Text>
        {report?.reachable && (
          <View style={{ flexDirection: "row", flexWrap: "wrap", alignItems: "center" }}>
            <Text
              style={{
                color: counts.broken > 0 ? c.statusDanger : c.foregroundMuted,
                fontSize: 11.5,
                fontWeight: counts.broken > 0 ? "700" : "500",
                marginRight: 8,
              }}
            >
              {counts.broken} broken
            </Text>
            <Text
              style={{
                color: counts.flaky > 0 ? c.statusWarning : c.foregroundMuted,
                fontSize: 11.5,
                fontWeight: counts.flaky > 0 ? "700" : "500",
                marginRight: 8,
              }}
            >
              {counts.flaky} flaky
            </Text>
            <Text style={{ color: c.statusSuccess, fontSize: 11.5, fontWeight: "600" }}>
              {counts.healthy} healthy
            </Text>
          </View>
        )}
      </View>

      {isLoading && !report ? (
        <Text style={{ color: c.foregroundMuted, fontSize: 12.5 }}>Reading test health…</Text>
      ) : !report || !report.reachable ? (
        <Text style={{ color: c.foregroundMuted, fontSize: 12.5 }}>
          {report?.errorMessage ?? "Test health endpoint (/api/v1/tests) unavailable."}
        </Text>
      ) : shown.length === 0 ? (
        <Text style={{ color: c.statusSuccess, fontSize: 12.5, fontWeight: "600" }}>
          ✓ No broken or flaky tests recorded{projectFilter ? ` for ${projectFilter}` : ""} in the last {windowDays} days.
        </Text>
      ) : (
        <>
          {shown.map((entry, idx) => (
            <TestHealthRowCard
              key={`th:${entry.repository}:${entry.testName}`}
              entry={entry}
              first={idx === 0}
              compact={compact}
              openUrl={openUrl}
              c={c}
            />
          ))}
          {extraCount > 0 && (
            <Text style={{ color: c.foregroundMuted, fontSize: 11.5, marginTop: 4 }}>
              +{extraCount} more broken/flaky {extraCount === 1 ? "test" : "tests"} (run `order-up-tests list` for full list)
            </Text>
          )}
        </>
      )}
    </View>
  );
}

export function HealthView({
  hostId,
  compact,
  projectFilter,
  onClearProjectFilter,
  onSelectProjectFilter,
  liveAgentIds,
  openAgent,
  openUrl,
  openEvals,
  openWebHealth,
  c,
}: {
  hostId: string;
  compact: boolean;
  projectFilter: string | null;
  onClearProjectFilter: () => void;
  onSelectProjectFilter: (project: string | null) => void;
  liveAgentIds: ReadonlySet<string>;
  openAgent?: (id: string) => void;
  openUrl?: (url: string) => void;
  openEvals?: () => void;
  openWebHealth?: (hours: HealthWindowHours) => void;
  c: Colors;
}) {
  const [hours, setHours] = useState<HealthWindowHours>(48);
  const [agentScope, setAgentScope] = useState<"active" | "all">("active");
  const ask = useRpc(orderUpHealth);
  const askTests = useRpc(orderUpTestsHealth);
  const query = useQuery<BuilderHealthReport>({
    queryKey: ["order-up.health", hostId, hours],
    queryFn: () => ask({ hours }),
    refetchInterval: 30000,
  });
  const serverRepoFilter = projectFilter && projectFilter.includes("/") ? projectFilter : undefined;
  const testsQuery = useQuery<TestHealthReport>({
    queryKey: ["order-up.tests", hostId, serverRepoFilter ?? ""],
    queryFn: () => askTests({ repo: serverRepoFilter, days: 14, limit: 100 }),
    refetchInterval: 30000,
  });

  const data = query.data;
  const refreshing = query.isFetching || testsQuery.isFetching;

  const toolbar = (
    <View
      style={{
        flexDirection: "row",
        flexWrap: "wrap",
        justifyContent: "space-between",
        alignItems: "center",
        marginBottom: 12,
      }}
    >
      <View accessibilityRole="tablist" style={{ flexDirection: "row", flexWrap: "wrap", alignItems: "center" }}>
        {WINDOWS.map((w) => {
          const selected = hours === w.hours;
          return (
            <Pressable
              key={w.hours}
              accessibilityRole="tab"
              accessibilityState={{ selected }}
              onPress={() => setHours(w.hours)}
              style={({ pressed }) => ({
                minHeight: 44,
                minWidth: 44,
                justifyContent: "center",
                alignItems: "center",
                paddingHorizontal: 14,
                borderRadius: 8,
                marginRight: 6,
                marginBottom: 4,
                backgroundColor: selected ? c.surface2 : "transparent",
                borderWidth: 1,
                borderColor: selected ? c.accent : c.border,
                opacity: pressed ? 0.72 : 1,
              })}
            >
              <Text
                style={{
                  color: selected ? c.foreground : c.foregroundMuted,
                  fontSize: 12.5,
                  fontWeight: selected ? "700" : "500",
                }}
              >
                {selected ? "• " : ""}
                {w.label}
              </Text>
            </Pressable>
          );
        })}
        {!!projectFilter && (
          <Pressable
            accessibilityRole="button"
            accessibilityLabel={`Clear project filter ${projectFilter}`}
            onPress={onClearProjectFilter}
            style={({ pressed }) => ({
              minHeight: 44,
              justifyContent: "center",
              paddingHorizontal: 12,
              borderRadius: 8,
              marginBottom: 4,
              backgroundColor: HEAT_LAMP_TINT,
              borderWidth: 1,
              borderColor: c.statusWarning,
              opacity: pressed ? 0.72 : 1,
            })}
          >
            <Text style={{ color: c.statusWarning, fontSize: 12, fontWeight: "700" }}>
              Project: {projectFilter} ×
            </Text>
          </Pressable>
        )}
      </View>
      <View style={{ flexDirection: "row", alignItems: "center" }}>
        <Pressable
          accessibilityRole="button"
          accessibilityLabel="Refresh health diagnostics"
          accessibilityState={{ disabled: refreshing }}
          disabled={refreshing}
          hitSlop={4}
          onPress={() => {
            void query.refetch();
            void testsQuery.refetch();
          }}
          style={({ pressed }) => ({
            minHeight: 44,
            minWidth: 44,
            justifyContent: "center",
            alignItems: "center",
            paddingHorizontal: 12,
            borderRadius: 7,
            borderWidth: 1,
            borderColor: c.border,
            marginRight: 8,
            opacity: refreshing ? 0.55 : pressed ? 0.72 : 1,
          })}
        >
          <Text style={{ color: c.foregroundMuted, fontSize: 12, fontWeight: "600" }}>
            {refreshing ? "Refreshing…" : "Refresh"}
          </Text>
        </Pressable>
        {openWebHealth && (
          <Pressable
            accessibilityRole="button"
            accessibilityLabel="Open kitchen health in web browser"
            hitSlop={4}
            onPress={() => openWebHealth(hours)}
            style={({ pressed }) => ({
              minHeight: 44,
              justifyContent: "center",
              paddingHorizontal: 8,
              opacity: pressed ? 0.72 : 1,
            })}
          >
            <Text style={{ color: c.accent, fontSize: 12, fontWeight: "600" }}>Web /health ↗</Text>
          </Pressable>
        )}
      </View>
    </View>
  );

  if (query.isLoading && !data) {
    return (
      <View>
        {toolbar}
        <Text style={{ color: c.foregroundMuted, fontSize: 14 }}>Reading kitchen health history…</Text>
      </View>
    );
  }

  if (!data || !data.reachable) {
    return (
      <View>
        {toolbar}
        <View
          accessibilityRole="alert"
          style={{
            backgroundColor: c.surface1,
            borderRadius: 10,
            padding: 14,
            borderWidth: 1,
            borderColor: c.statusWarning,
            borderLeftWidth: 4,
            borderLeftColor: c.statusWarning,
          }}
        >
          <Text style={{ color: c.foreground, fontSize: 15, fontWeight: "700" }}>
            Health diagnostics unavailable
          </Text>
          <Text style={{ color: c.foregroundMuted, fontSize: 13, marginTop: 4 }}>
            {data?.errorMessage ?? "Could not reach local builder health endpoint (/api/health.json)."}
          </Text>
          <Text style={{ color: c.foregroundMuted, fontSize: 12, marginTop: 6 }}>
            Verify ORDER_UP_SERVER_API and check /ready on the order-up-server host.
          </Text>
          <View style={{ flexDirection: "row", flexWrap: "wrap", marginTop: 8 }}>
            <PassButton
              label={refreshing ? "Retrying…" : "Retry"}
              variant="primary"
              disabled={refreshing}
              onPress={() => {
                void query.refetch();
                void testsQuery.refetch();
              }}
              c={c}
            />
          </View>
        </View>
        <SelfCorrectionPanel
          hostId={hostId}
          compact={compact}
          openUrl={openUrl}
          openEvals={openEvals}
          c={c}
        />
        <AutomationSchedulePanel hostId={hostId} compact={compact} c={c} />
      </View>
    );
  }

  const totalTime = data.totalRunMinutes + data.totalWaitMinutes;
  const runShare = totalTime > 0 ? Math.round((data.totalRunMinutes / totalTime) * 100) : 0;
  const waitShare = totalTime > 0 ? 100 - runShare : 0;
  const brassText = passBrassText(c);
  const excl = exclusiveAccent(c);

  const matchesProject = (candidate: string | null) => {
    if (!projectFilter) return true;
    if (!candidate) return false;
    const normFilter = projectFilter.toLowerCase();
    const normCand = candidate.toLowerCase();
    return (
      normCand === normFilter ||
      normCand.endsWith("/" + normFilter) ||
      normFilter.endsWith("/" + normCand)
    );
  };

  const projectAgents = data.agents.filter((a) => matchesProject(a.project));
  const activeAgents = projectAgents.filter((a) => !isArchivedStatus(a.status));
  const visibleAgents = agentScope === "active" ? activeAgents : projectAgents;
  const visibleTimeline = data.timeline.filter((s) => matchesProject(s.project));

  const effTone =
    data.flowEfficiencyPct == null
      ? c.border
      : data.flowEfficiencyPct < 40
        ? c.statusWarning
        : data.flowEfficiencyPct >= 65
          ? c.statusSuccess
          : c.accent;

  return (
    <View>
      {toolbar}

      {/* 01 Throughput & Flow Efficiency */}
      <Text
        accessibilityRole="header"
        style={{ color: c.foregroundMuted, fontSize: 11, fontWeight: "700", letterSpacing: 0.8, marginBottom: 8 }}
      >
        01 · <Text style={{ color: brassText }}>THROUGHPUT</Text> · LAST {data.windowHours}H
      </Text>
      <View style={{ flexDirection: "row", flexWrap: "wrap", marginRight: -8, marginBottom: 8 }}>
        <KpiCard
          eyebrow="GATES & PASS RATE"
          value={`${data.totalGates} · ${formatHealthPct(data.passRatePct)}`}
          sub={`${data.passedGates} ✓ · ${data.failedGates} ✗ · ${data.cancelledGates} cancelled`}
          toneColor={
            data.passRatePct != null && data.passRatePct < 70
              ? c.statusDanger
              : data.passRatePct != null && data.passRatePct >= 85
                ? c.statusSuccess
                : c.accent
          }
          compact={compact}
          c={c}
        />
        <KpiCard
          eyebrow="FLOW EFFICIENCY"
          value={formatHealthPct(data.flowEfficiencyPct)}
          sub={`${formatHealthMinutes(data.totalRunMinutes)} run vs ${formatHealthMinutes(data.totalWaitMinutes)} queue wait`}
          toneColor={effTone}
          tint={data.flowEfficiencyPct != null && data.flowEfficiencyPct < 40 ? HEAT_LAMP_TINT : undefined}
          compact={compact}
          c={c}
        />
        <KpiCard
          eyebrow="WHOLE-BUILDER SHARE"
          value={formatHealthPct(data.exclusivePct)}
          sub={`${data.exclusiveGates} whole · ${data.sharedGates} shared · ${data.hungGates} hung (124)`}
          toneColor={data.exclusivePct != null && data.exclusivePct >= 30 ? excl : c.border}
          tint={data.exclusivePct != null && data.exclusivePct >= 30 ? EXCLUSIVE_TINT : undefined}
          compact={compact}
          c={c}
        />
        <KpiCard
          eyebrow="STUCK / THRASHING AGENTS"
          value={String(data.stuckAgentCount)}
          sub={`wait p90 ${formatHealthMinutes(data.waitP90Minutes)} · run p90 ${formatHealthMinutes(data.runP90Minutes)}`}
          toneColor={data.stuckAgentCount > 0 ? c.statusWarning : c.statusSuccess}
          tint={data.stuckAgentCount > 0 ? HEAT_LAMP_TINT : undefined}
          compact={compact}
          c={c}
        />
      </View>

      {/* 02 Where Time Goes */}
      <View
        style={{
          backgroundColor: c.surface0,
          borderRadius: 12,
          padding: 12,
          borderWidth: 1,
          borderColor: c.border,
          marginBottom: 14,
        }}
      >
        <Text
          accessibilityRole="header"
          style={{ color: c.foregroundMuted, fontSize: 11, fontWeight: "700", letterSpacing: 0.8 }}
        >
          02 · <Text style={{ color: brassText }}>BOTTLENECKS</Text> · WHERE TIME GOES
        </Text>

        {totalTime > 0 && (
          <View style={{ marginTop: 10 }}>
            <View style={{ flexDirection: "row", flexWrap: "wrap", justifyContent: "space-between", marginBottom: 4 }}>
              <Text style={{ color: c.statusSuccess, fontSize: 12, fontWeight: "700" }}>
                Run {formatHealthMinutes(data.totalRunMinutes)} ({runShare}%) · p50 {formatHealthMinutes(data.runP50Minutes)} / p90 {formatHealthMinutes(data.runP90Minutes)}
              </Text>
              <Text style={{ color: c.statusWarning, fontSize: 12, fontWeight: "700" }}>
                Queue wait {formatHealthMinutes(data.totalWaitMinutes)} ({waitShare}%) · p50 {formatHealthMinutes(data.waitP50Minutes)} / p90 {formatHealthMinutes(data.waitP90Minutes)}
              </Text>
            </View>
            <View
              accessible
              accessibilityLabel={`Time split: ${runShare}% running, ${waitShare}% queue wait`}
              style={{
                height: 10,
                borderRadius: 999,
                backgroundColor: c.surface2,
                overflow: "hidden",
                flexDirection: "row",
              }}
            >
              {runShare > 0 && (
                <View style={{ width: `${runShare}%`, height: "100%", backgroundColor: c.statusSuccess }} />
              )}
              {waitShare > 0 && (
                <View style={{ width: `${waitShare}%`, height: "100%", backgroundColor: c.statusWarning }} />
              )}
            </View>
          </View>
        )}

        <WaitCausesPanel causes={data.waitCauses} c={c} />
        <SwimlaneGantt spans={visibleTimeline} timelineHours={data.timelineHours} c={c} />
      </View>

      {/* 03 Stuck & High-Friction Agents */}
      <View
        style={{
          backgroundColor: c.surface0,
          borderRadius: 12,
          padding: 12,
          borderWidth: 1,
          borderColor: c.border,
          marginBottom: 14,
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
          <View style={{ flexDirection: "row", flexWrap: "wrap", alignItems: "center", marginRight: 8 }}>
            <Text
              accessibilityRole="header"
              style={{ color: c.foregroundMuted, fontSize: 11, fontWeight: "700", letterSpacing: 0.8, marginRight: 10 }}
            >
              03 · <Text style={{ color: brassText }}>WITNESS</Text> · AGENTS ({visibleAgents.length})
            </Text>
            <View accessibilityRole="tablist" style={{ flexDirection: "row", alignItems: "center" }}>
              {(
                [
                  { id: "active", label: `Active (${activeAgents.length})` },
                  { id: "all", label: `All (${projectAgents.length})` },
                ] as const
              ).map((opt) => {
                const selected = agentScope === opt.id;
                return (
                  <Pressable
                    key={opt.id}
                    accessibilityRole="tab"
                    accessibilityState={{ selected }}
                    onPress={() => setAgentScope(opt.id)}
                    style={({ pressed }) => ({
                      minHeight: 44,
                      minWidth: 44,
                      justifyContent: "center",
                      alignItems: "center",
                      paddingHorizontal: 12,
                      borderRadius: 6,
                      marginRight: 6,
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
                      {opt.label}
                    </Text>
                  </Pressable>
                );
              })}
            </View>
          </View>
          <Text style={{ color: c.foregroundMuted, fontSize: 11 }}>Ranked by live stuck / rework friction</Text>
        </View>
        {visibleAgents.length === 0 ? (
          <View style={{ flexDirection: "row", flexWrap: "wrap", alignItems: "center" }}>
            <Text style={{ color: c.foregroundMuted, fontSize: 12.5, marginRight: 8 }}>
              {agentScope === "active" && projectAgents.length > 0
                ? `No active agents${projectFilter ? ` for ${projectFilter}` : ""} right now.`
                : `No agent runs recorded${projectFilter ? ` for ${projectFilter}` : ""} in this window.`}
            </Text>
            {agentScope === "active" && projectAgents.length > 0 && (
              <Pressable
                accessibilityRole="button"
                hitSlop={4}
                onPress={() => setAgentScope("all")}
                style={({ pressed }) => ({
                  minHeight: 44,
                  justifyContent: "center",
                  paddingHorizontal: 8,
                  opacity: pressed ? 0.72 : 1,
                })}
              >
                <Text style={{ color: c.accent, fontSize: 12.5, fontWeight: "700" }}>
                  Show archived ({projectAgents.length}) ›
                </Text>
              </Pressable>
            )}
          </View>
        ) : (
          visibleAgents.map((agent) => (
            <AgentRowCard
              key={agent.agentId}
              agent={agent}
              liveAgentIds={liveAgentIds}
              openAgent={openAgent}
              c={c}
            />
          ))
        )}
      </View>

      {/* 04 Models & Providers + 05 Projects & Unmeasured Offenders */}
      <View style={{ flexDirection: compact ? "column" : "row", alignItems: "flex-start" }}>
        <View
          style={{
            flex: 1,
            width: compact ? "100%" : undefined,
            backgroundColor: c.surface1,
            borderRadius: 12,
            padding: 12,
            borderWidth: 1,
            borderColor: c.border,
            marginRight: compact ? 0 : 12,
            marginBottom: 14,
          }}
        >
          <View style={{ flexDirection: "row", justifyContent: "space-between", alignItems: "center", marginBottom: 6 }}>
            <Text
              accessibilityRole="header"
              style={{ color: c.foregroundMuted, fontSize: 11, fontWeight: "700", letterSpacing: 0.8 }}
            >
              04 · <Text style={{ color: brassText }}>HARNESS</Text> · MODELS & PROVIDERS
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
                  Evals & Scorecards →
                </Text>
              </Pressable>
            )}
          </View>
          {data.models.length === 0 ? (
            <Text style={{ color: c.foregroundMuted, fontSize: 12.5 }}>No model-attributed runs yet.</Text>
          ) : (
            data.models.map((m, idx) => <ModelRow key={m.model} model={m} first={idx === 0} c={c} />)
          )}
        </View>

        <View
          style={{
            flex: 1.35,
            width: compact ? "100%" : undefined,
            backgroundColor: c.surface1,
            borderRadius: 12,
            padding: 12,
            borderWidth: 1,
            borderColor: c.border,
            marginBottom: 14,
          }}
        >
          <View style={{ flexDirection: "row", justifyContent: "space-between", alignItems: "center", marginBottom: 6 }}>
            <Text
              accessibilityRole="header"
              style={{ color: c.foregroundMuted, fontSize: 11, fontWeight: "700", letterSpacing: 0.8 }}
            >
              05 · <Text style={{ color: brassText }}>REPOS</Text> · SLOWDOWNS & OFFENDERS
            </Text>
            <Text style={{ color: c.foregroundMuted, fontSize: 11 }}>Tap repo to filter</Text>
          </View>
          {data.projects.length === 0 ? (
            <Text style={{ color: c.foregroundMuted, fontSize: 12.5 }}>No project gates recorded yet.</Text>
          ) : (
            data.projects.map((p, idx) => (
              <ProjectRow
                key={p.project}
                project={p}
                first={idx === 0}
                selected={projectFilter === p.project}
                compact={compact}
                onSelect={() => onSelectProjectFilter(projectFilter === p.project ? null : p.project)}
                c={c}
              />
            ))
          )}
        </View>
      </View>

      {/* 06 Test Health (broken & flaky tests from /api/v1/tests) */}
      <TestHealthPanel
        report={testsQuery.data}
        isLoading={testsQuery.isLoading}
        projectFilter={projectFilter}
        matchesProject={matchesProject}
        serverFiltered={Boolean(serverRepoFilter)}
        compact={compact}
        openUrl={openUrl}
        c={c}
      />

      {/* 07 Self-Correction & Learning (work_lessons, repeat violations, Advisor rescues) */}
      <SelfCorrectionPanel
        hostId={hostId}
        compact={compact}
        openUrl={openUrl}
        openEvals={openEvals}
        c={c}
      />

      {/* 08 Automation & Schedule (Weekday Triage + Builder Watcher via fast /api/v1/schedule) */}
      <AutomationSchedulePanel hostId={hostId} compact={compact} c={c} />
    </View>
  );
}
