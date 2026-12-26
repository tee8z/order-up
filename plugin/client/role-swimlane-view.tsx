// Lightweight, TPS-faithful Role Swimlane and Brigade Role Strip views.
// Renders only observed real spans with true proportional geometry (no guessed % complete,
// no ticking second-hand playheads, no clipped pill text or low-contrast color-only signals).

import { useMemo, useState } from "react";
import { Pressable, Text, View } from "react-native";
import type { PluginScreenProps } from "@getpaseo/plugin/client";
import type { BuilderCodingUnit } from "../shared/builder-board";
import type { Attempt } from "../shared/workstreams";
import { runStageLabel } from "./board-view";
import { formatProviderModel } from "./provider-format";
import {
  buildAttemptSwimlane,
  buildBrigadeSummary,
  type SwimlaneTone,
} from "./role-swimlane";

type Colors = PluginScreenProps["theme"]["colors"];

function spanColor(tone: SwimlaneTone, c: Colors): string {
  switch (tone) {
    case "danger":
      return c.statusDanger;
    case "warning":
      return c.statusWarning;
    case "success":
      return c.statusSuccess;
    case "accent":
      return c.accent;
    default:
      return c.foregroundMuted;
  }
}

/**
 * Compact proportional Role Swimlane for `AttemptCard` inside `LOGBOOK · WHAT HAPPENED`.
 * Shows real stage spans by role (`Prep`, `Coder`, `Gate`, `Review`, `Pass`) using exact
 * observed geometry (bars for real durations, dots for instantaneous events) with high-contrast
 * labels below each lane track and an optional `▸ Timestamps` toggle when a timeline exists.
 */
export function AttemptSwimlane({
  attempt,
  c,
}: {
  attempt: Attempt;
  c: Colors;
}) {
  const [showRawSteps, setShowRawSteps] = useState(false);
  const model = useMemo(() => buildAttemptSwimlane(attempt), [attempt]);
  if (!model) return null;

  return (
    <View testID={`attempt-swimlane-${attempt.attempt}`} style={{ marginTop: 8 }}>
      <View
        style={{
          flexDirection: "row",
          flexWrap: "wrap",
          justifyContent: "space-between",
          alignItems: "center",
          marginBottom: 6,
        }}
      >
        <Text
          testID="attempt-swimlane-summary"
          style={{
            color: c.foregroundMuted,
            fontSize: 11.5,
            fontWeight: "600",
            fontVariant: ["tabular-nums"],
            marginRight: 8,
          }}
        >
          {model.summaryText}
        </Text>
        {model.hasTimeline && (
          <Pressable
            accessibilityRole="button"
            accessibilityState={{ expanded: showRawSteps }}
            accessibilityLabel={showRawSteps ? "Hide step timestamps" : "Show step timestamps"}
            onPress={() => setShowRawSteps((prev) => !prev)}
            style={({ pressed }) => ({
              minHeight: 44,
              justifyContent: "center",
              paddingHorizontal: 8,
              borderRadius: 6,
              borderWidth: 1,
              borderColor: c.border,
              opacity: pressed ? 0.72 : 1,
            })}
          >
            <Text style={{ color: c.foregroundMuted, fontSize: 11, fontWeight: "600" }}>
              {showRawSteps ? "▾ Timestamps" : "▸ Timestamps"}
            </Text>
          </Pressable>
        )}
      </View>

      {model.hasTimeline && (
        <View
          testID="attempt-swimlane-lanes"
          style={{
            backgroundColor: c.surface0,
            borderRadius: 8,
            borderWidth: 1,
            borderColor: c.border,
            paddingHorizontal: 10,
            paddingVertical: 6,
          }}
        >
          {model.lanes.map((lane, laneIdx) => {
            const laneSummary = lane.spans
              .map((s) => (s.durationText ? `${s.label} (${s.durationText})` : s.label))
              .join(" · ");
            return (
              <View
                key={lane.role}
                testID={`attempt-swimlane-lane-${lane.role}`}
                style={{
                  paddingVertical: 6,
                  borderTopWidth: laneIdx === 0 ? 0 : 1,
                  borderTopColor: c.surface2,
                }}
              >
                <View style={{ flexDirection: "row", alignItems: "center" }}>
                  <Text
                    numberOfLines={1}
                    style={{
                      width: 56,
                      color: c.foreground,
                      fontSize: 11.5,
                      fontWeight: "700",
                      marginRight: 8,
                    }}
                  >
                    {lane.label}
                  </Text>
                  <View
                    accessible
                    accessibilityLabel={`${lane.label}: ${laneSummary}`}
                    style={{
                      flex: 1,
                      height: 12,
                      justifyContent: "center",
                      position: "relative",
                      backgroundColor: c.surface1,
                      borderRadius: 6,
                      overflow: "hidden",
                    }}
                  >
                    {lane.spans.map((span) => {
                      const tone = spanColor(span.tone, c);
                      const isWait = span.kind === "wait";
                      if (span.isInstant) {
                        const markerLeft = Math.max(0, Math.min(98, span.startPct));
                        return (
                          <View
                            key={span.id}
                            testID={`attempt-swimlane-marker-${span.stage}`}
                            style={{
                              position: "absolute",
                              left: `${markerLeft}%`,
                              top: 2,
                              width: 8,
                              height: 8,
                              borderRadius: 4,
                              backgroundColor: tone,
                              marginLeft: markerLeft > 90 ? -6 : 0,
                            }}
                          />
                        );
                      }
                      return (
                        <View
                          key={span.id}
                          testID={`attempt-swimlane-span-${span.stage}`}
                          style={{
                            position: "absolute",
                            left: `${span.startPct}%`,
                            width: `${span.widthPct}%`,
                            top: 2,
                            bottom: 2,
                            borderRadius: 4,
                            backgroundColor: isWait ? "transparent" : tone,
                            borderWidth: isWait ? 1 : 0,
                            borderStyle: isWait ? "dashed" : "solid",
                            borderColor: tone,
                          }}
                        />
                      );
                    })}
                  </View>
                </View>
                <Text
                  style={{
                    marginLeft: 64,
                    marginTop: 3,
                    color: c.foregroundMuted,
                    fontSize: 11,
                    lineHeight: 15,
                    fontVariant: ["tabular-nums"],
                  }}
                >
                  {laneSummary}
                </Text>
              </View>
            );
          })}
        </View>
      )}

      {(showRawSteps || !model.hasTimeline) && (
        <View testID="attempt-swimlane-timestamps" style={{ marginTop: 6 }}>
          {attempt.steps.map((step, index) => (
            <View
              key={`${step.stage}:${index}`}
              style={{ flexDirection: "row", flexWrap: "wrap", marginTop: 4 }}
            >
              <Text
                style={{
                  color: c.foregroundMuted,
                  fontSize: 12,
                  minWidth: 112,
                  marginRight: 10,
                  fontVariant: ["tabular-nums"],
                }}
              >
                {step.at ?? "not recorded"}
              </Text>
              <Text style={{ color: c.foreground, fontSize: 12, flexShrink: 1 }}>
                {runStageLabel(step.stage)}
              </Text>
            </View>
          ))}
        </View>
      )}
    </View>
  );
}

/**
 * Collapsible multi-agent Brigade Role Strip for `Builder` `CodingCard`.
 * Keeps single-agent cards unchanged; collapses 2+ agent brigades into a calm role stack
 * with explicit non-color attention markers and expands on demand to per-agent rows with short IDs.
 */
export function BrigadeRoleStrip({
  unit,
  openAgent,
  c,
}: {
  unit: Pick<BuilderCodingUnit, "key" | "agents">;
  openAgent?: (id: string) => void;
  c: Colors;
}) {
  const [expanded, setExpanded] = useState(false);
  const summary = useMemo(() => buildBrigadeSummary(unit), [unit]);
  if (!summary.multiAgent) return null;

  return (
    <View testID={`brigade-role-strip-${unit.key}`} style={{ marginTop: 6 }}>
      <View
        style={{
          flexDirection: "row",
          flexWrap: "wrap",
          alignItems: "center",
          justifyContent: "space-between",
        }}
      >
        <View style={{ flexDirection: "row", flexWrap: "wrap", alignItems: "center", flexShrink: 1, marginRight: 6 }}>
          {summary.groups.map((group) => {
            const borderColor = group.needsAttention
              ? c.statusWarning
              : group.active
                ? c.accent
                : c.border;
            const textColor = group.needsAttention
              ? c.statusWarning
              : group.active
                ? c.foreground
                : c.foregroundMuted;
            const statusPrefix = group.needsAttention ? "! " : group.active ? "● " : "";
            const a11yParts = [
              group.role,
              group.count > 1 ? `${group.count} agents` : null,
              group.needsAttention ? "needs attention" : group.active ? "active" : null,
            ].filter(Boolean);
            return (
              <View
                key={group.role}
                accessible
                accessibilityLabel={a11yParts.join(", ")}
                style={{
                  flexDirection: "row",
                  alignItems: "center",
                  paddingHorizontal: 7,
                  paddingVertical: 2,
                  borderRadius: 999,
                  borderWidth: 1,
                  borderColor,
                  backgroundColor: group.active ? c.surface2 : "transparent",
                  marginRight: 5,
                  marginBottom: 4,
                }}
              >
                <Text
                  accessible={false}
                  style={{
                    color: textColor,
                    fontSize: 11,
                    fontWeight: group.active || group.needsAttention ? "700" : "500",
                    fontVariant: ["tabular-nums"],
                  }}
                >
                  {`${statusPrefix}${group.role}${group.count > 1 ? ` ×${group.count}` : ""}`}
                </Text>
              </View>
            );
          })}
        </View>
        <Pressable
          accessibilityRole="button"
          accessibilityState={{ expanded }}
          accessibilityLabel={
            expanded
              ? `Collapse ${summary.totalAgents} brigade agents`
              : `Expand ${summary.totalAgents} brigade agents`
          }
          onPress={() => setExpanded((prev) => !prev)}
          style={({ pressed }) => ({
            minHeight: 44,
            justifyContent: "center",
            paddingHorizontal: 9,
            borderRadius: 7,
            borderWidth: 1,
            borderColor: expanded ? c.accent : c.border,
            backgroundColor: expanded ? c.surface2 : "transparent",
            opacity: pressed ? 0.72 : 1,
          })}
        >
          <Text style={{ color: c.foregroundMuted, fontSize: 11.5, fontWeight: "600", fontVariant: ["tabular-nums"] }}>
            {expanded ? `▾ ${summary.totalAgents} agents` : `▸ ${summary.totalAgents} agents`}
          </Text>
        </Pressable>
      </View>

      {expanded && (
        <View
          testID={`brigade-agent-lanes-${unit.key}`}
          style={{
            marginTop: 6,
            backgroundColor: c.surface0,
            borderRadius: 8,
            borderWidth: 1,
            borderColor: c.border,
            paddingHorizontal: 9,
            paddingVertical: 5,
          }}
        >
          {unit.agents.map((agent, idx) => {
            const isRunning = agent.status === "running" || agent.status === "initializing";
            const dotColor = agent.requiresAttention
              ? c.statusWarning
              : isRunning
                ? c.accent
                : c.foregroundMuted;
            const roleLabel = (agent.role ?? "agent").trim() || "agent";
            const displayRole = roleLabel.charAt(0).toUpperCase() + roleLabel.slice(1);
            const shortId = agent.id.slice(0, 8);
            const provModel = formatProviderModel(agent.provider, agent.model);
            const attentionText = agent.requiresAttention
              ? agent.attentionReason
                ? `! ${agent.attentionReason}`
                : "! needs attention"
              : null;
            return (
              <View
                key={agent.id}
                style={{
                  flexDirection: "row",
                  flexWrap: "wrap",
                  alignItems: "center",
                  justifyContent: "space-between",
                  paddingVertical: 4,
                  borderTopWidth: idx === 0 ? 0 : 1,
                  borderTopColor: c.surface2,
                }}
              >
                <View style={{ flexDirection: "row", flexWrap: "wrap", alignItems: "center", flexShrink: 1, marginRight: 6 }}>
                  <Text style={{ color: dotColor, fontSize: 11, fontWeight: "800", marginRight: 5 }}>
                    {agent.requiresAttention ? "!" : "●"}
                  </Text>
                  <Text style={{ color: c.foreground, fontSize: 12, fontWeight: "700", marginRight: 6 }}>
                    {displayRole}
                  </Text>
                  {!!provModel && (
                    <Text style={{ color: c.foregroundMuted, fontSize: 11.5, marginRight: 6 }}>
                      {provModel}
                    </Text>
                  )}
                  <Text style={{ color: c.foregroundMuted, fontSize: 11, fontVariant: ["tabular-nums"], marginRight: 6 }}>
                    {`${shortId} · ${agent.status}`}
                  </Text>
                  {attentionText && (
                    <Text style={{ color: c.statusWarning, fontSize: 11, fontWeight: "700" }}>
                      {attentionText}
                    </Text>
                  )}
                </View>
                {openAgent && (
                  <Pressable
                    accessibilityRole="button"
                    accessibilityLabel={`Open ${roleLabel} thread ${shortId}${agent.requiresAttention ? ", needs attention" : ""}`}
                    onPress={() => openAgent(agent.id)}
                    style={({ pressed }) => ({
                      minHeight: 44,
                      justifyContent: "center",
                      paddingHorizontal: 9,
                      borderRadius: 6,
                      borderWidth: 1,
                      borderColor: agent.requiresAttention ? c.statusWarning : c.border,
                      opacity: pressed ? 0.72 : 1,
                    })}
                  >
                    <Text
                      accessible={false}
                      style={{
                        color: agent.requiresAttention ? c.statusWarning : c.accent,
                        fontSize: 11.5,
                        fontWeight: "600",
                        fontVariant: ["tabular-nums"],
                      }}
                    >
                      {`Open ${shortId} ↗`}
                    </Text>
                  </Pressable>
                )}
              </View>
            );
          })}
        </View>
      )}
    </View>
  );
}
