import { useState } from "react";
import { Pressable, Text, View } from "react-native";
import { useRpc, type PluginScreenProps } from "@getpaseo/plugin/client";
import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { kitchenRpc } from "../shared/contracts";
import { orderUpFlow } from "../shared/flow";
import {
  builderPulse,
  groupWorkers,
  orderUpBuilderBoard,
  type RemoteBuilder,
  type BuilderCodingUnit,
  type BuilderGateItem,
  type BuilderPhase,
  type BuilderRecentGate,
  type BuilderStaleGate,
  type BuilderSummary,
  type BuilderWitnessAlert,
} from "../shared/builder-board";
import {
  isSpeculativeLaneActive,
  landQueueStateLabel,
  orderUpLandQueue,
  safeHttpsUrl,
  visibleLandQueueEntries,
  type LandQueueEntry,
  type LandQueueFailureCard,
  type LandQueueSnapshot,
  type SpeculativeLaneRecord,
} from "../shared/land-queue";
import {
  orderUpSchedule,
  scheduleAccess,
  type FastRunSummary,
  type FastRunsResult,
} from "../shared/ops-api";
import { signalSpec, type AndonSignal } from "./andon-view";
import { buildWorkInMotion, managedRunActivity, formatObservedTime, type WorkInMotionRow } from "./plugin-views";
import { formatProviderModel } from "./provider-format";
import {
  BridgeBurner,
  ChitDivider,
  EXCLUSIVE_TINT,
  HEAT_LAMP_TINT,
  InductionBurner,
  MiniBurner,
  PassButton,
  exclusiveAccent,
  passBrassText,
} from "./pass-ui";

type Colors = PluginScreenProps["theme"]["colors"];

function gb(value: number): string {
  const fixed = Math.abs(value) < 0.05 ? 0 : value;
  return Math.abs(fixed - Math.round(fixed)) < 0.05 ? String(Math.round(fixed)) : fixed.toFixed(1);
}

function duration(minutes: number | null): string {
  if (minutes === null || !Number.isFinite(minutes)) return "";
  if (minutes < 1) return "<1m";
  if (minutes < 60) return `${Math.round(minutes)}m`;
  const hours = Math.floor(minutes / 60);
  const rem = Math.round(minutes % 60);
  return rem > 0 ? `${hours}h ${rem}m` : `${hours}h`;
}

function laneLabel(lane: string): string {
  switch (lane) {
    case "ordinary":
      return "shared slot";
    case "background":
      return "background";
    default:
      return "whole builder";
  }
}

function humanAttention(reason: string | null): string {
  if (!reason) return "Needs your input in Paseo";
  const trimmed = reason.trim();
  if (/^finished$/i.test(trimmed)) return "Ready for your review";
  if (/^permission$/i.test(trimmed)) return "Waiting for permission";
  return trimmed;
}

function signalColor(signal: AndonSignal, c: Colors): string {
  switch (signalSpec(signal).tone) {
    case "danger":
      return c.statusDanger;
    case "warning":
      return c.statusWarning;
    case "accent":
      return c.accent;
    case "success":
      return c.statusSuccess;
    default:
      return c.foregroundMuted;
  }
}

function MeterBar({
  label,
  used,
  max,
  unit,
  c,
}: {
  label: string;
  used: number;
  max: number;
  unit: string;
  c: Colors;
}) {
  const ratio = max > 0 ? Math.min(1, Math.max(0, used / max)) : 0;
  const fillColor =
    ratio >= 0.9 ? c.statusDanger : ratio >= 0.75 ? c.statusWarning : c.accent;
  const free = Math.max(0, max - used);
  return (
    <View style={{ flex: 1, minWidth: 180, marginRight: 12, marginBottom: 6 }}>
      <View
        style={{
          flexDirection: "row",
          justifyContent: "space-between",
          alignItems: "baseline",
          marginBottom: 4,
        }}
      >
        <Text style={{ color: c.foregroundMuted, fontSize: 12, fontWeight: "600" }}>{label}</Text>
        <Text style={{ color: c.foreground, fontSize: 12, fontWeight: "600" }}>
          {gb(used)} / {gb(max)} {unit}{" "}
          <Text style={{ color: c.foregroundMuted, fontWeight: "400" }}>({gb(free)} free)</Text>
        </Text>
      </View>
      <View
        style={{
          height: 7,
          borderRadius: 999,
          backgroundColor: c.surface2,
          overflow: "hidden",
          borderWidth: 1,
          borderColor: c.border,
        }}
      >
        <View
          style={{
            height: "100%",
            width: `${Math.round(ratio * 100)}%`,
            backgroundColor: fillColor,
            borderRadius: 999,
          }}
        />
      </View>
    </View>
  );
}

function PhaseTrail({ phases, c }: { phases: readonly BuilderPhase[]; c: Colors }) {
  if (!phases || phases.length === 0) return null;
  return (
    <View style={{ flexDirection: "row", flexWrap: "wrap", alignItems: "center", marginTop: 6 }}>
      {phases.map((phase, idx) => {
        const tone =
          phase.state === "done"
            ? c.statusSuccess
            : phase.state === "running"
              ? c.accent
              : phase.state === "failed"
                ? c.statusDanger
                : c.foregroundMuted;
        const symbol =
          phase.state === "done"
            ? "✓"
            : phase.state === "running"
              ? "▶"
              : phase.state === "failed"
                ? "✗"
                : phase.state === "stopped"
                  ? "■"
                  : "○";
        const phaseDur =
          phase.ranMinutes != null
            ? duration(phase.ranMinutes)
            : phase.queuedMinutes != null && phase.queuedMinutes >= 0.25
              ? duration(phase.queuedMinutes)
              : "";
        return (
          <View key={`${phase.title}:${idx}`} style={{ flexDirection: "row", alignItems: "center", marginBottom: 4 }}>
            {idx > 0 && (
              <Text style={{ color: c.border, fontSize: 11, marginHorizontal: 3 }}>→</Text>
            )}
            <View
              style={{
                paddingHorizontal: 6,
                paddingVertical: 1,
                borderRadius: 5,
                borderWidth: 1,
                borderColor: phase.state === "waiting" || phase.state === "stopped" ? c.border : tone,
                backgroundColor: c.surface2,
              }}
            >
              <Text
                style={{
                  color: tone,
                  fontSize: 11,
                  fontWeight: phase.state === "running" ? "700" : "600",
                }}
              >
                {symbol} {phase.title}{phaseDur ? ` ${phaseDur}` : ""}
              </Text>
            </View>
          </View>
        );
      })}
    </View>
  );
}

function ItemDetailsToggle({
  command,
  caller,
  run,
  c,
}: {
  command: string | null;
  caller: string | null;
  run: string | null;
  c: Colors;
}) {
  const [open, setOpen] = useState(false);
  if (!command && !caller && !run) return null;
  return (
    <View style={{ marginTop: 6 }}>
      <Pressable
        accessibilityRole="button"
        accessibilityState={{ expanded: open }}
        onPress={() => setOpen((v) => !v)}
        style={({ pressed }) => ({
          alignSelf: "flex-start",
          minHeight: 44,
          justifyContent: "center",
          paddingRight: 8,
          opacity: pressed ? 0.72 : 1,
        })}
      >
        <Text style={{ color: c.foregroundMuted, fontSize: 12, fontWeight: "600" }}>
          {open ? "▾ Hide details" : "▸ Details"}
        </Text>
      </Pressable>
      {open && (
        <View
          style={{
            marginTop: 4,
            padding: 8,
            borderRadius: 6,
            backgroundColor: c.surface2,
            borderWidth: 1,
            borderColor: c.border,
          }}
        >
          {(caller || run) && (
            <Text style={{ color: c.foregroundMuted, fontSize: 11 }}>
              {[caller ? `unit ${caller}` : null, run ? `run ${run}` : null].filter(Boolean).join(" · ")}
            </Text>
          )}
          {!!command && (
            <Text selectable style={{ color: c.foreground, fontSize: 11, marginTop: caller || run ? 3 : 0 }}>
              {command}
            </Text>
          )}
        </View>
      )}
    </View>
  );
}

function OpenThreadChip({
  agentId,
  label = "Open thread",
  openAgent,
  c,
}: {
  agentId: string | null;
  label?: string;
  openAgent?: (id: string) => void;
  c: Colors;
}) {
  if (!agentId || !openAgent) return null;
  return (
    <Pressable
      accessibilityRole="button"
      accessibilityLabel={`${label} ${agentId.slice(0, 8)}`}
      onPress={() => openAgent(agentId)}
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
        marginRight: 6,
        marginTop: 6,
        opacity: pressed ? 0.72 : 1,
      })}
    >
      <Text style={{ color: c.accent, fontSize: 12, fontWeight: "600" }}>{label} ↗</Text>
    </Pressable>
  );
}

function GateSlotCard({
  label,
  item,
  blocked,
  exclusive = false,
  remGb,
  remJobs,
  compact,
  liveAgentIds,
  openAgent,
  c,
}: {
  label: string;
  item: BuilderGateItem | null;
  blocked: boolean;
  exclusive?: boolean;
  remGb: number;
  remJobs: number;
  compact: boolean;
  liveAgentIds: ReadonlySet<string>;
  openAgent?: (id: string) => void;
  c: Colors;
}) {
  const excl = exclusiveAccent(c);
  const slotStyle = {
    flex: compact ? undefined : 1,
    minWidth: compact ? "100%" as const : 260,
    backgroundColor: exclusive ? EXCLUSIVE_TINT : !item && blocked ? HEAT_LAMP_TINT : c.surface1,
    borderRadius: 10,
    padding: 12,
    marginBottom: 10,
    marginRight: compact ? 0 : 10,
    borderWidth: 1,
    borderStyle: item ? ("solid" as const) : ("dashed" as const),
    borderColor: exclusive ? excl : item ? c.border : blocked ? c.statusWarning : c.border,
    borderLeftWidth: item ? 4 : 1,
    borderLeftColor: exclusive
      ? excl
      : item
        ? signalColor(item.signal, c)
        : blocked
          ? c.statusWarning
          : c.border,
  };

  if (!item) {
    return (
      <View style={slotStyle}>
        <View style={{ flexDirection: "row", justifyContent: "space-between", alignItems: "center" }}>
          <View style={{ flexDirection: "row", alignItems: "center" }}>
            <InductionBurner state={blocked ? "holding" : "cold"} c={c} />
            <Text style={{ color: c.foregroundMuted, fontSize: 11, fontWeight: "700", letterSpacing: 0.7 }}>
              {label.toUpperCase()}
            </Text>
          </View>
          <View
            style={{
              paddingHorizontal: 7,
              paddingVertical: 2,
              borderRadius: 999,
              borderWidth: 1,
              borderColor: blocked ? c.statusWarning : c.statusSuccess,
            }}
          >
            <Text
              style={{
                color: blocked ? c.statusWarning : c.statusSuccess,
                fontSize: 11,
                fontWeight: "700",
              }}
            >
              {blocked ? "BLOCKED" : "FREE"}
            </Text>
          </View>
        </View>
        <Text style={{ color: blocked ? c.statusWarning : c.foregroundMuted, fontSize: 13, marginTop: 6 }}>
          {blocked
            ? `Held for #1 · ${gb(remGb)} GiB, ${remJobs} ${remJobs === 1 ? "job" : "jobs"} free`
            : `Ready · ${gb(remGb)} GiB, ${remJobs} ${remJobs === 1 ? "job" : "jobs"} available`}
        </Text>
      </View>
    );
  }

  const canOpen = Boolean(item.agentId && openAgent && liveAgentIds.has(item.agentId));
  const spec = signalSpec(item.signal);
  const providerLabel = formatProviderModel(item.agentProvider, item.agentModel);
  return (
    <View style={slotStyle}>
      <View style={{ flexDirection: "row", justifyContent: "space-between", alignItems: "center" }}>
        <View style={{ flexDirection: "row", alignItems: "center", flexShrink: 1, marginRight: 8 }}>
          {exclusive ? <BridgeBurner /> : <InductionBurner state="firing" c={c} />}
          <View>
            <Text style={{ color: exclusive ? excl : c.foregroundMuted, fontSize: 11, fontWeight: "700", letterSpacing: 0.7, marginRight: 8 }}>
              {label.toUpperCase()}
            </Text>
            {exclusive && (
              <Text style={{ color: c.foregroundMuted, fontSize: 10 }}>
                Bridged induction range · 100% pool
              </Text>
            )}
          </View>
          {(item.signal === "stopped" || item.signal === "decision") && (
            <Text style={{ color: signalColor(item.signal, c), fontSize: 11, fontWeight: "700" }}>
              {spec.symbol} {spec.word}
            </Text>
          )}
        </View>
        {item.minutes !== null && (
          <Text style={{ color: exclusive ? excl : c.accent, fontSize: 12, fontWeight: "600" }}>
            firing {duration(item.minutes)}
          </Text>
        )}
      </View>

      <ChitDivider marginVertical={7} />

      <View style={{ flexDirection: "row", flexWrap: "wrap", alignItems: "center" }}>
        {!!item.issueRef && (
          <View
            style={{
              paddingHorizontal: 6,
              paddingVertical: 1,
              borderRadius: 4,
              borderWidth: 1,
              borderColor: c.border,
              backgroundColor: c.surface2,
              marginRight: 6,
            }}
          >
            <Text style={{ color: c.foreground, fontSize: 11, fontWeight: "700" }}>{item.issueRef}</Text>
          </View>
        )}
        <Text style={{ color: c.foreground, fontSize: 14, fontWeight: "700", marginRight: 6 }}>
          {item.project}
        </Text>
        {!!item.place && (
          <Text style={{ color: c.foregroundMuted, fontSize: 12 }} numberOfLines={1}>
            · {item.place}
          </Text>
        )}
        {!!providerLabel && (
          <View
            style={{
              paddingHorizontal: 6,
              paddingVertical: 1,
              borderRadius: 5,
              borderWidth: 1,
              borderColor: c.border,
              backgroundColor: c.surface2,
              marginLeft: 6,
            }}
          >
            <Text style={{ color: c.foreground, fontSize: 11, fontWeight: "600" }} numberOfLines={1}>
              {providerLabel}
            </Text>
          </View>
        )}
      </View>

      <Text style={{ color: c.foreground, fontSize: 13, marginTop: 3 }} numberOfLines={2}>
        {item.title}
      </Text>

      {(item.signal === "decision" || item.attentionReason) && (
        <Text style={{ color: c.statusWarning, fontSize: 12, fontWeight: "600", marginTop: 4 }}>
          ! {humanAttention(item.attentionReason)}
        </Text>
      )}

      <View style={{ flexDirection: "row", flexWrap: "wrap", alignItems: "center", marginTop: 6 }}>
        {item.budgetGb !== null && (
          <Text style={{ color: c.foregroundMuted, fontSize: 12, marginRight: 10 }}>
            {item.memoryGb !== null
              ? `${gb(item.memoryGb)} live / ${gb(item.budgetGb)} GiB`
              : `${gb(item.budgetGb)} GiB reserved`}
          </Text>
        )}
        {item.jobs !== null && (
          <Text style={{ color: c.foregroundMuted, fontSize: 12 }}>
            {item.jobs} {item.jobs === 1 ? "job" : "jobs"}
          </Text>
        )}
      </View>

      <PhaseTrail phases={item.phases} c={c} />
      <ItemDetailsToggle command={item.command} caller={item.caller} run={item.run} c={c} />
      {canOpen && <OpenThreadChip agentId={item.agentId} openAgent={openAgent} c={c} />}
    </View>
  );
}

function WaitingRow({
  item,
  index,
  gateBlocked,
  nextWaitSummary,
  liveAgentIds,
  openAgent,
  c,
}: {
  item: BuilderGateItem;
  index: number;
  gateBlocked: boolean;
  nextWaitSummary: string | null;
  liveAgentIds: ReadonlySet<string>;
  openAgent?: (id: string) => void;
  c: Colors;
}) {
  const rank = item.queuePosition ?? index + 1;
  const isHead = rank === 1;
  const isExclusive = item.lane === "exclusive";
  const reason =
    item.displayReason ??
    (isHead && gateBlocked && nextWaitSummary ? nextWaitSummary : item.reason);
  const waitColor =
    item.minutes !== null && item.minutes >= 30
      ? c.statusDanger
      : item.minutes !== null && item.minutes >= 10
        ? c.statusWarning
        : c.foregroundMuted;
  const canOpen = Boolean(item.agentId && openAgent && liveAgentIds.has(item.agentId));
  const providerLabel = formatProviderModel(item.agentProvider, item.agentModel);

  return (
    <View
      style={{
        backgroundColor: isHead && gateBlocked ? HEAT_LAMP_TINT : c.surface1,
        borderRadius: 10,
        padding: 11,
        marginBottom: 8,
        borderWidth: 1,
        borderColor: isHead && gateBlocked ? c.statusWarning : c.border,
        borderLeftWidth: 4,
        borderLeftColor: isExclusive ? exclusiveAccent(c) : isHead && gateBlocked ? c.statusWarning : c.border,
      }}
    >
      <View style={{ flexDirection: "row", justifyContent: "space-between", alignItems: "center" }}>
        <View style={{ flexDirection: "row", flexWrap: "wrap", alignItems: "center", flex: 1, marginRight: 8 }}>
          <Text style={{ color: isHead ? c.statusWarning : c.foregroundMuted, fontSize: 13, fontWeight: "700", marginRight: 8 }}>
            #{rank}
          </Text>
          <View
            style={{
              paddingHorizontal: 6,
              paddingVertical: 1,
              borderRadius: 4,
              borderWidth: 1,
              borderColor: isExclusive ? exclusiveAccent(c) : c.border,
              marginRight: 6,
            }}
          >
            <Text style={{ color: isExclusive ? exclusiveAccent(c) : c.foregroundMuted, fontSize: 11, fontWeight: "600" }}>
              {laneLabel(item.lane)}
            </Text>
          </View>
          {item.priority !== 50 && (
            <Text style={{ color: c.foregroundMuted, fontSize: 11, marginRight: 6 }}>
              prio {item.priority}
            </Text>
          )}
          <Text style={{ color: c.foreground, fontSize: 13, fontWeight: "700", marginRight: 6 }}>
            {item.project}
          </Text>
          <Text style={{ color: c.foreground, fontSize: 13 }} numberOfLines={1}>
            {item.title}
          </Text>
        </View>
        {item.minutes !== null && (
          <Text style={{ color: waitColor, fontSize: 12, fontWeight: "600" }}>
            waiting {duration(item.minutes)}
          </Text>
        )}
      </View>

      <ChitDivider marginVertical={5} />

      <View style={{ flexDirection: "row", flexWrap: "wrap", alignItems: "center" }}>
        {!isExclusive && item.budgetGb !== null && (
          <Text style={{ color: c.foregroundMuted, fontSize: 12, marginRight: 10 }}>
            {gb(item.budgetGb)} GiB
            {item.jobs !== null ? ` · ${item.jobs} ${item.jobs === 1 ? "job" : "jobs"}` : ""}
          </Text>
        )}
        {!!item.place && (
          <Text style={{ color: c.foregroundMuted, fontSize: 12, marginRight: 10 }}>{item.place}</Text>
        )}
        {!!providerLabel && (
          <View
            style={{
              paddingHorizontal: 6,
              paddingVertical: 1,
              borderRadius: 5,
              borderWidth: 1,
              borderColor: c.border,
              backgroundColor: c.surface2,
              marginRight: 8,
            }}
          >
            <Text style={{ color: c.foreground, fontSize: 11, fontWeight: "600" }} numberOfLines={1}>
              {providerLabel}
            </Text>
          </View>
        )}
        {!!reason && (
          <Text style={{ color: isHead && gateBlocked ? c.statusWarning : c.foregroundMuted, fontSize: 12, flexShrink: 1 }}>
            {reason}
          </Text>
        )}
      </View>

      <PhaseTrail phases={item.phases} c={c} />
      <ItemDetailsToggle command={item.command} caller={item.caller} run={item.run} c={c} />
      {canOpen && <OpenThreadChip agentId={item.agentId} openAgent={openAgent} c={c} />}
    </View>
  );
}

function CodingCard({
  unit,
  compact,
  openAgent,
  c,
}: {
  unit: BuilderCodingUnit;
  compact: boolean;
  openAgent?: (id: string) => void;
  c: Colors;
}) {
  const lamp = signalColor(unit.signal, c);
  const spec = signalSpec(unit.signal);
  return (
    <View
      style={{
        flex: compact ? undefined : 1,
        minWidth: compact ? "100%" : 280,
        backgroundColor: unit.signal === "decision" ? HEAT_LAMP_TINT : c.surface1,
        borderRadius: 10,
        padding: 12,
        marginBottom: 10,
        marginRight: compact ? 0 : 10,
        borderWidth: 1,
        borderColor: unit.signal === "stopped" || unit.signal === "decision" ? lamp : c.border,
        borderLeftWidth: 4,
        borderLeftColor: lamp,
      }}
    >
      <View style={{ flexDirection: "row", justifyContent: "space-between", alignItems: "center" }}>
        <View style={{ flexDirection: "row", flexWrap: "wrap", alignItems: "center", flex: 1, marginRight: 8 }}>
          <Text style={{ color: lamp, fontSize: 11, fontWeight: "700", marginRight: 6 }}>
            {spec.symbol} {spec.word}
          </Text>
          {!!unit.issueRef && (
            <Text style={{ color: c.foreground, fontSize: 11, fontWeight: "700", marginRight: 6 }}>
              {unit.issueRef}
            </Text>
          )}
          {!!unit.project && (
            <Text style={{ color: c.foreground, fontSize: 13, fontWeight: "700" }} numberOfLines={1}>
              {unit.project}
            </Text>
          )}
        </View>
        {unit.minutes !== null && (
          <Text style={{ color: c.foregroundMuted, fontSize: 12 }}>{duration(unit.minutes)}</Text>
        )}
      </View>

      <ChitDivider marginVertical={6} />

      <Text style={{ color: c.foreground, fontSize: 13 }} numberOfLines={2}>
        {unit.title}
      </Text>

      {(unit.signal === "decision" || unit.attentionReason) && (
        <Text style={{ color: c.statusWarning, fontSize: 12, fontWeight: "600", marginTop: 4 }}>
          ! {humanAttention(unit.attentionReason)}
        </Text>
      )}

      {!!unit.place && (
        <Text style={{ color: c.foregroundMuted, fontSize: 12, marginTop: 3 }}>{unit.place}</Text>
      )}

      <PhaseTrail phases={unit.phases} c={c} />

      {unit.agents.length > 0 && (
        <View style={{ flexDirection: "row", flexWrap: "wrap", marginTop: 2 }}>
          {unit.agents.map((agent) => {
            const provModel = formatProviderModel(agent.provider, agent.model);
            const labelParts = [provModel, agent.role, agent.id.slice(0, 8)].filter(Boolean);
            return (
              <OpenThreadChip
                key={agent.id}
                agentId={agent.id}
                label={labelParts.join(" · ")}
                openAgent={openAgent}
                c={c}
              />
            );
          })}
        </View>
      )}
    </View>
  );
}

function StaleGateCard({
  stale,
  liveAgentIds,
  openAgent,
  c,
}: {
  stale: BuilderStaleGate;
  liveAgentIds: ReadonlySet<string>;
  openAgent?: (id: string) => void;
  c: Colors;
}) {
  const canOpen = Boolean(stale.agentId && openAgent && liveAgentIds.has(stale.agentId));
  return (
    <View
      style={{
        backgroundColor: c.surface1,
        borderRadius: 10,
        padding: 11,
        marginBottom: 8,
        borderWidth: 1,
        borderColor: c.statusDanger,
        borderLeftWidth: 4,
        borderLeftColor: c.statusDanger,
      }}
    >
      <View style={{ flexDirection: "row", justifyContent: "space-between", alignItems: "center" }}>
        <Text style={{ color: c.foreground, fontSize: 13, fontWeight: "700", flex: 1, marginRight: 8 }}>
          ■ {stale.project} · {stale.title}
        </Text>
        {stale.minutes !== null && (
          <Text style={{ color: c.statusDanger, fontSize: 12, fontWeight: "600" }}>
            stale · {stale.wasRunning ? "running" : "queued"} {duration(stale.minutes)}
          </Text>
        )}
      </View>
      <Text style={{ color: c.foregroundMuted, fontSize: 12, marginTop: 3 }}>
        Gate unit stopped; lab-gate clears this record at the next admission.
      </Text>
      {canOpen && <OpenThreadChip agentId={stale.agentId} openAgent={openAgent} c={c} />}
    </View>
  );
}

function RecentGateRow({
  gate,
  first,
  liveAgentIds,
  openAgent,
  c,
}: {
  gate: BuilderRecentGate;
  first: boolean;
  liveAgentIds: ReadonlySet<string>;
  openAgent?: (id: string) => void;
  c: Colors;
}) {
  const tone = gate.ok ? c.statusSuccess : c.statusDanger;
  const canOpen = Boolean(gate.agentId && openAgent && liveAgentIds.has(gate.agentId));
  return (
    <View
      style={{
        borderTopWidth: first ? 0 : 1,
        borderTopColor: c.border,
        paddingVertical: 8,
        flexDirection: "row",
        flexWrap: "wrap",
        alignItems: "center",
        justifyContent: "space-between",
      }}
    >
      <View style={{ flexDirection: "row", flexWrap: "wrap", alignItems: "center", flex: 1, marginRight: 8 }}>
        <Text style={{ color: tone, fontSize: 12, fontWeight: "700", marginRight: 8 }}>
          {gate.ok ? "✓" : "✗"} {gate.outcome}
        </Text>
        {!!gate.lane && gate.lane !== "ordinary" && (
          <Text style={{ color: c.statusWarning, fontSize: 11, fontWeight: "600", marginRight: 6 }}>
            [{laneLabel(gate.lane)}]
          </Text>
        )}
        <Text style={{ color: c.foreground, fontSize: 13, fontWeight: "600", marginRight: 6 }}>
          {gate.project}
        </Text>
        <Text style={{ color: c.foregroundMuted, fontSize: 12 }} numberOfLines={1}>
          {gate.title}
        </Text>
      </View>
      <View style={{ flexDirection: "row", alignItems: "center" }}>
        <Text style={{ color: c.foregroundMuted, fontSize: 12 }}>
          {gate.queuedMinutes != null && gate.queuedMinutes >= 0.25
            ? `waited ${duration(gate.queuedMinutes)} · `
            : ""}
          {gate.ranMinutes !== null ? `ran ${duration(gate.ranMinutes)} · ` : ""}
          {duration(gate.agoMinutes)} ago
        </Text>
        {canOpen && (
          <Pressable
            accessibilityRole="button"
            accessibilityLabel={`Open thread for ${gate.title}`}
            onPress={() => openAgent!(gate.agentId!)}
            style={({ pressed }) => ({
              marginLeft: 8,
              minHeight: 44,
              minWidth: 44,
              justifyContent: "center",
              alignItems: "center",
              paddingHorizontal: 8,
              opacity: pressed ? 0.72 : 1,
            })}
          >
            <Text style={{ color: c.accent, fontSize: 12, fontWeight: "600" }}>Thread ↗</Text>
          </Pressable>
        )}
      </View>
    </View>
  );
}

function WitnessStrip({
  alerts,
  liveAgentIds,
  openAgent,
  openHealth,
  c,
}: {
  alerts: readonly BuilderWitnessAlert[];
  liveAgentIds: ReadonlySet<string>;
  openAgent?: (id: string) => void;
  openHealth?: (project?: string) => void;
  c: Colors;
}) {
  if (alerts.length === 0) return null;
  const hasSevere = alerts.some((a) => a.kind === "thrashing" || a.kind === "hung");
  const borderCol = hasSevere ? c.statusDanger : c.statusWarning;
  return (
    <View
      style={{
        backgroundColor: hasSevere ? c.surface1 : HEAT_LAMP_TINT,
        borderRadius: 12,
        padding: 12,
        borderWidth: 1,
        borderColor: borderCol,
        borderLeftWidth: 4,
        borderLeftColor: borderCol,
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
          style={{ color: borderCol, fontSize: 11, fontWeight: "700", letterSpacing: 0.8, marginRight: 8 }}
        >
          WITNESS · AGENTS NEEDING A LOOK ({alerts.length})
        </Text>
        {openHealth && (
          <Pressable
            accessibilityRole="button"
            accessibilityLabel="Inspect all agents in Health"
            onPress={() => openHealth()}
            style={({ pressed }) => ({
              minHeight: 44,
              justifyContent: "center",
              paddingHorizontal: 8,
              opacity: pressed ? 0.72 : 1,
            })}
          >
            <Text style={{ color: c.accent, fontSize: 12, fontWeight: "700" }}>Open Health ›</Text>
          </Pressable>
        )}
      </View>
      {alerts.map((alert, idx) => {
        const severe = alert.kind === "thrashing" || alert.kind === "hung";
        const tone = severe ? c.statusDanger : c.statusWarning;
        const badge =
          alert.kind === "thrashing"
            ? "■ THRASHING"
            : alert.kind === "hung"
              ? "■ HUNG"
              : "! LONG TURN";
        const repoLabel = alert.project ? alert.project.split("/").pop() : null;
        const canOpen = Boolean(openAgent && liveAgentIds.has(alert.agentId));
        return (
          <View
            key={`witness:${alert.agentId}`}
            style={{
              borderTopWidth: idx === 0 ? 0 : 1,
              borderTopColor: c.border,
              paddingTop: idx === 0 ? 0 : 8,
              marginTop: idx === 0 ? 0 : 8,
              flexDirection: "row",
              flexWrap: "wrap",
              justifyContent: "space-between",
              alignItems: "center",
            }}
          >
            <View style={{ flex: 1, minWidth: 180, marginRight: 8 }}>
              <View style={{ flexDirection: "row", flexWrap: "wrap", alignItems: "center" }}>
                <View
                  style={{
                    paddingHorizontal: 6,
                    paddingVertical: 1,
                    borderRadius: 5,
                    borderWidth: 1,
                    borderColor: tone,
                    backgroundColor: c.surface2,
                    marginRight: 6,
                  }}
                >
                  <Text style={{ color: tone, fontSize: 10.5, fontWeight: "700" }}>{badge}</Text>
                </View>
                {!!repoLabel && (
                  <Text style={{ color: c.foreground, fontSize: 12.5, fontWeight: "700", marginRight: 6 }}>
                    {repoLabel}
                  </Text>
                )}
                <Text style={{ color: c.foreground, fontSize: 12.5, flexShrink: 1 }} numberOfLines={1}>
                  {alert.title}
                </Text>
              </View>
              <Text style={{ color: c.foregroundMuted, fontSize: 11.5, marginTop: 2 }}>
                {alert.summary}
                {alert.model ? ` · ${alert.model}` : ""}
              </Text>
            </View>
            <View style={{ flexDirection: "row", alignItems: "center", marginTop: 4 }}>
              {canOpen && (
                <Pressable
                  accessibilityRole="button"
                  accessibilityLabel={`Open chat for ${alert.title}`}
                  onPress={() => openAgent!(alert.agentId)}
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
                    marginRight: openHealth ? 8 : 0,
                    opacity: pressed ? 0.72 : 1,
                  })}
                >
                  <Text style={{ color: c.accent, fontSize: 12, fontWeight: "700" }}>Chat ↗</Text>
                </Pressable>
              )}
              {openHealth && (
                <Pressable
                  accessibilityRole="button"
                  accessibilityLabel={`Inspect ${alert.project ?? "kitchen"} in Health`}
                  onPress={() => openHealth(alert.project ?? undefined)}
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
                  <Text style={{ color: c.foregroundMuted, fontSize: 12, fontWeight: "600" }}>
                    Health ›
                  </Text>
                </Pressable>
              )}
            </View>
          </View>
        );
      })}
    </View>
  );
}

function WorkInMotionStrip({
  rows,
  witnessAlerts,
  liveAgentIds,
  openAgent,
  c,
}: {
  rows: readonly WorkInMotionRow[];
  witnessAlerts: readonly BuilderWitnessAlert[];
  liveAgentIds: ReadonlySet<string>;
  openAgent?: (id: string) => void;
  c: Colors;
}) {
  if (rows.length === 0) return null;
  const witnessByAgent = new Map<string, BuilderWitnessAlert>();
  for (const alert of witnessAlerts) {
    if (!witnessByAgent.has(alert.agentId)) {
      witnessByAgent.set(alert.agentId, alert);
    }
  }
  return (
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
      <View style={{ flexDirection: "row", flexWrap: "wrap", justifyContent: "space-between", alignItems: "center", marginBottom: 8 }}>
        <Text
          accessibilityRole="header"
          style={{ color: c.foregroundMuted, fontSize: 11, fontWeight: "700", letterSpacing: 0.8, marginRight: 8 }}
        >
          <Text style={{ color: passBrassText(c) }}>ACTIVE TICKETS</Text> · WORK IN MOTION ({rows.length})
        </Text>
        <Text style={{ color: c.foregroundMuted, fontSize: 11 }}>Tap a live row to open chat · ↩︎ fail re-preps</Text>
      </View>
      {rows.map((row) => {
        const canOpen = Boolean(row.agentId && openAgent && liveAgentIds.has(row.agentId));
        const inGate = Boolean(row.gateLabel);
        const inQueue = row.queuePosition !== null;
        const gateColor = row.exclusive ? exclusiveAccent(c) : c.accent;
        const codingReturned = row.inCoding && row.refiredFromGate && !inGate && !inQueue;
        const repoLabel = row.project ? row.project.split("/").pop() : row.place;
        const codingDur = duration(row.codingMinutes);
        const queueDur = duration(row.queueMinutes);
        const gateDur = duration(row.gateMinutes);
        const providerLabel = formatProviderModel(row.provider, row.model);
        const rowWitness = row.agentId ? witnessByAgent.get(row.agentId) ?? null : null;
        const witnessSevere =
          rowWitness != null && (rowWitness.kind === "thrashing" || rowWitness.kind === "hung");
        const witnessLabel = !rowWitness
          ? null
          : rowWitness.kind === "thrashing"
            ? rowWitness.failStreak > 0
              ? `■ ${rowWitness.failStreak} fails in a row`
              : "■ Thrashing"
            : rowWitness.kind === "hung"
              ? "■ hung (124)"
              : `! ${duration(rowWitness.minutes) || "25m+"} no gate`;
        const content = (
          <View
            style={{
              backgroundColor: codingReturned ? HEAT_LAMP_TINT : c.surface1,
              borderRadius: 9,
              padding: 10,
              marginBottom: 6,
              borderWidth: 1,
              borderColor: witnessSevere
                ? c.statusDanger
                : codingReturned || rowWitness
                  ? c.statusWarning
                  : c.border,
              borderLeftWidth: 3,
              borderLeftColor: witnessSevere
                ? c.statusDanger
                : inGate
                  ? gateColor
                  : inQueue
                    ? c.statusWarning
                    : codingReturned || rowWitness
                      ? c.statusWarning
                      : signalColor(row.signal, c),
            }}
          >
            <View style={{ flexDirection: "row", justifyContent: "space-between", alignItems: "center" }}>
              <View style={{ flexDirection: "row", flexWrap: "wrap", alignItems: "center", flex: 1, marginRight: 8 }}>
                {!!row.issueRef && (
                  <Text style={{ color: c.foreground, fontSize: 11, fontWeight: "700", marginRight: 6 }}>
                    {row.issueRef}
                  </Text>
                )}
                {!!repoLabel && (
                  <Text style={{ color: c.foreground, fontSize: 13, fontWeight: "700", marginRight: 6 }}>
                    {repoLabel}
                  </Text>
                )}
                <Text style={{ color: c.foreground, fontSize: 13, flexShrink: 1 }} numberOfLines={1}>
                  {row.title}
                </Text>
                {!!providerLabel && (
                  <View
                    style={{
                      paddingHorizontal: 6,
                      paddingVertical: 1,
                      borderRadius: 5,
                      borderWidth: 1,
                      borderColor: c.border,
                      backgroundColor: c.surface2,
                      marginLeft: 6,
                    }}
                  >
                    <Text style={{ color: c.foreground, fontSize: 10.5, fontWeight: "600" }} numberOfLines={1}>
                      {providerLabel}
                    </Text>
                  </View>
                )}
                {witnessLabel && (
                  <View
                    style={{
                      paddingHorizontal: 6,
                      paddingVertical: 1,
                      borderRadius: 5,
                      borderWidth: 1,
                      borderColor: witnessSevere ? c.statusDanger : c.statusWarning,
                      backgroundColor: c.surface2,
                      marginLeft: 6,
                    }}
                  >
                    <Text
                      style={{
                        color: witnessSevere ? c.statusDanger : c.statusWarning,
                        fontSize: 10.5,
                        fontWeight: "700",
                      }}
                    >
                      {witnessLabel}
                    </Text>
                  </View>
                )}
              </View>
              {canOpen && (
                <Text style={{ color: c.accent, fontSize: 12, fontWeight: "700" }}>Chat ↗</Text>
              )}
            </View>
            {row.refiredFromGate && (
              <Text style={{ color: codingReturned ? c.statusWarning : passBrassText(c), fontSize: 11, fontWeight: "700", marginTop: 4 }}>
                {codingReturned
                  ? `↩︎ Sent back from gate${row.lastFailedGateOutcome ? ` (${row.lastFailedGateOutcome})` : ""} · back in Coding`
                  : `↩︎ Retrying after gate fail${row.lastFailedGateOutcome ? ` (${row.lastFailedGateOutcome})` : ""}`}
              </Text>
            )}
            <View style={{ flexDirection: "row", flexWrap: "wrap", alignItems: "center", marginTop: 6 }}>
              <Text
                style={{
                  fontSize: 11,
                  fontWeight: "700",
                  color: codingReturned
                    ? c.statusWarning
                    : row.inCoding
                      ? signalColor(row.signal, c)
                      : c.statusSuccess,
                }}
              >
                {codingReturned
                  ? `↩︎ Coding${codingDur ? ` ${codingDur}` : ""}`
                  : row.inCoding
                    ? `${signalSpec(row.signal).symbol} Coding${codingDur ? ` ${codingDur}` : ""}`
                    : "✓ Coding"}
              </Text>
              <Text style={{ color: inQueue || inGate ? c.accent : c.border, fontSize: 11, marginHorizontal: 6 }}>→</Text>
              <Text
                style={{
                  fontSize: 11,
                  fontWeight: inQueue ? "700" : "600",
                  color: inQueue
                    ? row.exclusive && !row.queueBlocked
                      ? exclusiveAccent(c)
                      : c.statusWarning
                    : inGate
                      ? c.statusSuccess
                      : c.foregroundMuted,
                }}
              >
                {inQueue
                  ? `▽ #${row.queuePosition}${row.exclusive ? " whole" : ""}${queueDur ? ` ${queueDur}` : ""}`
                  : inGate
                    ? `✓ Queue${row.queueMinutes != null && row.queueMinutes >= 0.25 && queueDur ? ` ${queueDur}` : ""}`
                    : "· Queue"}
              </Text>
              <Text
                style={{
                  color: row.queueBlocked ? c.statusWarning : inGate ? gateColor : c.border,
                  fontSize: 11,
                  marginHorizontal: 6,
                }}
              >
                {row.queueBlocked ? "⊘" : "→"}
              </Text>
              <Text
                style={{
                  fontSize: 11,
                  fontWeight: inGate ? "700" : "600",
                  color: inGate ? gateColor : row.queueBlocked ? c.statusWarning : c.foregroundMuted,
                }}
              >
                {inGate ? `▶ ${row.gateLabel}${gateDur ? ` ${gateDur}` : ""}` : "· Gate"}
              </Text>
              <Text
                style={{
                  color: row.refiredFromGate ? c.statusWarning : c.border,
                  fontSize: 11,
                  fontWeight: row.refiredFromGate ? "700" : "500",
                  marginLeft: 6,
                }}
              >
                ↩︎
              </Text>
              {row.phases.length > 0 && (
                <View
                  accessible
                  accessibilityLabel={`Phases: ${row.phases.map((p) => `${p.title} ${p.state}`).join(", ")}`}
                  style={{ flexDirection: "row", alignItems: "center", marginLeft: 10 }}
                >
                  {row.phases.map((p, idx) => (
                    <View
                      key={`${p.title}:${idx}`}
                      style={{
                        width: 7,
                        height: 7,
                        borderRadius: 4,
                        marginRight: 3,
                        backgroundColor:
                          p.state === "done"
                            ? c.statusSuccess
                            : p.state === "running"
                              ? c.accent
                              : p.state === "failed"
                                ? c.statusDanger
                                : c.border,
                      }}
                    />
                  ))}
                </View>
              )}
            </View>
          </View>
        );
        if (canOpen) {
          return (
            <Pressable
              key={row.key}
              accessibilityRole="button"
              accessibilityLabel={`Open chat for ${row.title}`}
              onPress={() => openAgent!(row.agentId!)}
              style={({ pressed }) => ({ opacity: pressed ? 0.78 : 1 })}
            >
              {content}
            </Pressable>
          );
        }
        return <View key={row.key}>{content}</View>;
      })}
    </View>
  );
}

function LandQueueFailureCardView({
  card,
  c,
}: {
  card: LandQueueFailureCard;
  c: Colors;
}) {
  const [showTail, setShowTail] = useState(false);
  return (
    <View
      style={{
        marginTop: 7,
        padding: 8,
        borderRadius: 7,
        backgroundColor: c.surface0,
        borderWidth: 1,
        borderColor: c.statusDanger,
      }}
    >
      <View style={{ flexDirection: "row", flexWrap: "wrap", alignItems: "center" }}>
        <View
          style={{
            paddingHorizontal: 6,
            paddingVertical: 1,
            borderRadius: 5,
            borderWidth: 1,
            borderColor: c.statusDanger,
            backgroundColor: c.surface2,
            marginRight: 6,
            marginBottom: 3,
          }}
        >
          <Text style={{ color: c.statusDanger, fontSize: 10.5, fontWeight: "700" }}>
            {card.kind.toUpperCase()}
            {card.stage ? ` · ${card.stage}` : ""}
          </Text>
        </View>
        {card.retries > 0 && (
          <Text style={{ color: c.foregroundMuted, fontSize: 11, marginBottom: 3 }}>
            {card.retries} auto-retr{card.retries === 1 ? "y" : "ies"}
          </Text>
        )}
      </View>
      {!!card.summary && (
        <Text style={{ color: c.foreground, fontSize: 12, marginTop: 2 }}>{card.summary}</Text>
      )}
      {card.failedTests.length > 0 && (
        <View style={{ flexDirection: "row", flexWrap: "wrap", marginTop: 5 }}>
          {card.failedTests.slice(0, 8).map((t) => (
            <View
              key={t}
              style={{
                paddingHorizontal: 6,
                paddingVertical: 1,
                borderRadius: 4,
                backgroundColor: c.surface2,
                borderWidth: 1,
                borderColor: c.statusWarning,
                marginRight: 5,
                marginBottom: 4,
              }}
            >
              <Text style={{ color: c.statusWarning, fontSize: 11, fontWeight: "600" }}>{t}</Text>
            </View>
          ))}
        </View>
      )}
      {!!card.notes && (
        <Text style={{ color: c.foregroundMuted, fontSize: 11.5, marginTop: 3 }}>{card.notes}</Text>
      )}
      {!!card.retryCommand && (
        <Text selectable style={{ color: c.foregroundMuted, fontSize: 11, marginTop: 4 }}>
          Repro: {card.retryCommand}
        </Text>
      )}
      {!!card.requeueCommand && (
        <Text selectable style={{ color: c.foregroundMuted, fontSize: 11, marginTop: 2 }}>
          Requeue: {card.requeueCommand}
        </Text>
      )}
      {!!card.tail && (
        <View style={{ marginTop: 4 }}>
          <Pressable
            accessibilityRole="button"
            accessibilityState={{ expanded: showTail }}
            onPress={() => setShowTail((v) => !v)}
            style={({ pressed }) => ({
              alignSelf: "flex-start",
              minHeight: 44,
              justifyContent: "center",
              paddingRight: 8,
              opacity: pressed ? 0.72 : 1,
            })}
          >
            <Text style={{ color: c.accent, fontSize: 12, fontWeight: "700" }}>
              {showTail ? "▾ Hide failure log tail" : "▸ Show failure log tail"}
            </Text>
          </Pressable>
          {showTail && (
            <Text
              selectable
              style={{
                color: c.foreground,
                fontSize: 11,
                fontFamily: "monospace",
                backgroundColor: c.surface1,
                borderRadius: 6,
                padding: 8,
                marginTop: 4,
                borderWidth: 1,
                borderColor: c.border,
              }}
            >
              {card.tail}
            </Text>
          )}
        </View>
      )}
    </View>
  );
}

function ManagedRunsPanel({
  hostId,
  runsData,
  isLoading,
  openAgent,
  openUrl,
  c,
}: {
  hostId: string;
  runsData: FastRunsResult | undefined;
  isLoading: boolean;
  openAgent?: (id: string) => void;
  openUrl?: (url: string) => void;
  c: Colors;
}) {
  const kitchen = useRpc(kitchenRpc);
  const askSchedule = useRpc(orderUpSchedule);
  const cache = useQueryClient();
  const [scope, setScope] = useState<"active" | "prs" | "all">("active");
  const [notice, setNotice] = useState("");
  const readFlow = useRpc(orderUpFlow);
  const targets = useQuery({
    queryKey: ["order-up.retry-targets", hostId],
    queryFn: async () => (await readFlow({})).targets.map(t => t.id),
    enabled: runsData?.runs.some(r => ["failed", "needs_you", "interrupted"].includes(r.stage)) ?? false,
    refetchInterval: 30000,
    retry: false,
  });
  const schedQuery = useQuery({
    queryKey: ["order-up.schedule", hostId],
    queryFn: () => askSchedule({}),
    staleTime: 30_000,
  });
  const access = scheduleAccess(schedQuery.data);
  const canMutate = access.canMutate;

  const actionMutation = useMutation({
    mutationFn: (input: Parameters<typeof kitchen>[0]) => kitchen(input),
    onSuccess: (res) => {
      setNotice(res.message ?? "Updated run.");
      void cache.invalidateQueries({ queryKey: ["order-up.runs", hostId] });
      void cache.invalidateQueries({ queryKey: ["order-up.board", hostId] });
    },
    onError: (err: Error) => {
      setNotice(err.message);
    },
  });

  if (isLoading && !runsData) {
    return null;
  }
  if (!runsData || !runsData.reachable) {
    return <Text style={{ color:c.statusWarning }}>Managed run status unknown</Text>;
  }

  const { active: activeRuns, awaiting, activeCount, awaitingCount } = managedRunActivity(runsData);
  const shownRuns = scope === "active" ? activeRuns : scope === "prs" ? awaiting
    : [...runsData.runs].sort((a, b) => b.updated.localeCompare(a.updated)).slice(0, 25);
  const scopeCount = scope === "active" ? activeCount : scope === "prs" ? awaitingCount : shownRuns.length;

  const stageTone = (run: FastRunSummary): string => {
    if (run.stage === "failed" || run.stage === "interrupted") return c.statusDanger;
    if (run.stage === "needs_you" || run.stage === "ready" || run.stage === "publication_attention") {
      return c.statusWarning;
    }
    if (run.stage === "published" || run.stage === "merged" || run.stage === "done") {
      return c.statusSuccess;
    }
    return run.active ? c.accent : c.foregroundMuted;
  };

  return (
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
          05 · <Text style={{ color: passBrassText(c) }}>ORDER UP</Text> · MANAGED RUNS (
          {activeCount} active · {runsData.total_runs} total)
        </Text>
        <View accessibilityRole="tablist" style={{ flexDirection: "row", alignItems: "center" }}>
          {(
            [
              { id: "active", label: `Active (${activeCount})` },
              { id: "prs", label: `Awaiting PR review (${awaitingCount})` },
              { id: "all", label: `Recent (${Math.min(25, runsData.runs.length)})` },
            ] as const
          ).map((opt) => {
            const selected = scope === opt.id;
            return (
              <Pressable
                key={opt.id}
                accessibilityRole="tab"
                accessibilityState={{ selected }}
                onPress={() => setScope(opt.id)}
                style={({ pressed }) => ({
                  minHeight: 44,
                  minWidth: 44,
                  justifyContent: "center",
                  alignItems: "center",
                  paddingHorizontal: 12,
                  borderRadius: 6,
                  marginLeft: 5,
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

      {!!notice && (
        <View
          accessibilityLiveRegion="polite"
          style={{
            backgroundColor: c.surface1,
            borderRadius: 7,
            padding: 8,
            marginBottom: 8,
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
            accessibilityLabel="Dismiss managed runs notice"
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

      {/* Only explains hidden run actions; it says nothing about run history. */}
      {!canMutate && access.reason !== "loading" && shownRuns.length > 0 && (
        <Text style={{ color: c.foregroundMuted, fontSize: 11.5, marginBottom: 8 }}>
          Run actions unavailable · {access.label}
          {access.detail ? ` (${access.detail})` : ""}
        </Text>
      )}

      {scopeCount > shownRuns.length && <Text style={{color:c.foregroundMuted}}>
        Showing {shownRuns.length} of {scopeCount} runs
      </Text>}
      {shownRuns.length === 0 && scopeCount === 0 ? (
        <Text style={{ color: c.foregroundMuted, fontSize: 12.5 }}>
          {scope === "active"
            ? "No active controller-managed runs right now (ad-hoc Paseo coding sessions appear in 01 PREP above)."
            : scope === "prs" ? "No runs awaiting PR review." : "No controller-managed runs recorded yet."}
        </Text>
      ) : (
        shownRuns.map((run, idx) => {
          const tone = stageTone(run);
          const coder = formatProviderModel(run.coder_provider, run.coder_model);
          const reviewer = formatProviderModel(run.reviewer_provider, run.reviewer_model);
          const prHref = safeHttpsUrl(run.pr_url);
          const canRetry =
            ["failed", "needs_you", "interrupted"].includes(run.stage) && run.attempt < 3 &&
            !targets.isError && targets.data?.includes(run.target_id);
          const canPublish =
            (run.stage === "ready" || run.stage === "publication_attention") && Boolean(run.head);
          return (
            <View
              key={run.id}
              style={{
                backgroundColor:
                  run.stage === "needs_you" || run.stage === "ready" ? HEAT_LAMP_TINT : c.surface1,
                borderRadius: 9,
                padding: 10,
                marginTop: idx === 0 ? 0 : 7,
                borderWidth: 1,
                borderColor: run.stage === "failed" ? c.statusDanger : c.border,
                borderLeftWidth: 3,
                borderLeftColor: tone,
              }}
            >
              <View style={{ flexDirection: "row", flexWrap: "wrap", justifyContent: "space-between", alignItems: "center" }}>
                <View style={{ flexDirection: "row", flexWrap: "wrap", alignItems: "center", flex: 1, marginRight: 8 }}>
                  <View
                    style={{
                      paddingHorizontal: 6,
                      paddingVertical: 1,
                      borderRadius: 5,
                      borderWidth: 1,
                      borderColor: tone,
                      backgroundColor: c.surface2,
                      marginRight: 6,
                      marginBottom: 2,
                    }}
                  >
                    <Text style={{ color: tone, fontSize: 10.5, fontWeight: "700" }}>
                      {run.stage.replace(/_/g, " ").toUpperCase()}
                    </Text>
                  </View>
                  <Text style={{ color: c.foreground, fontSize: 12.5, fontWeight: "700", marginRight: 6 }}>
                    {run.identifier}
                  </Text>
                  <Text style={{ color: c.foregroundMuted, fontSize: 11.5 }}>
                    {run.target_id} · attempt {run.attempt}
                    {run.task_kind ? ` · ${run.task_kind}` : ""}
                  </Text>
                </View>
                <Text style={{ color: c.foregroundMuted, fontSize: 11 }}>
                  {formatObservedTime(run.updated) ?? run.updated}
                </Text>
              </View>

              <Text style={{ color: c.foreground, fontSize: 13.5, fontWeight: "600", marginTop: 4 }} numberOfLines={2}>
                {run.title}
              </Text>
              {!!run.summary && (
                <Text style={{ color: c.foregroundMuted, fontSize: 12, marginTop: 2 }} numberOfLines={2}>
                  {run.summary}
                </Text>
              )}

              <View style={{ flexDirection: "row", flexWrap: "wrap", alignItems: "center", marginTop: 5 }}>
                {coder && (
                  <View
                    style={{
                      paddingHorizontal: 6,
                      paddingVertical: 1,
                      borderRadius: 5,
                      borderWidth: 1,
                      borderColor: c.border,
                      backgroundColor: c.surface2,
                      marginRight: 6,
                      marginBottom: 3,
                    }}
                  >
                    <Text style={{ color: c.foreground, fontSize: 11, fontWeight: "600" }}>
                      Line Cook · {coder}
                    </Text>
                  </View>
                )}
                {reviewer && (
                  <View
                    style={{
                      paddingHorizontal: 6,
                      paddingVertical: 1,
                      borderRadius: 5,
                      borderWidth: 1,
                      borderColor: c.statusSuccess,
                      backgroundColor: c.surface2,
                      marginRight: 6,
                      marginBottom: 3,
                    }}
                  >
                    <Text style={{ color: c.statusSuccess, fontSize: 11, fontWeight: "600" }}>
                      Sous Chef · {reviewer}
                    </Text>
                  </View>
                )}
                {run.advisor_rounds > 0 && (
                  <View
                    style={{
                      paddingHorizontal: 6,
                      paddingVertical: 1,
                      borderRadius: 5,
                      borderWidth: 1,
                      borderColor: passBrassText(c),
                      backgroundColor: c.surface2,
                      marginRight: 6,
                      marginBottom: 3,
                    }}
                  >
                    <Text style={{ color: passBrassText(c), fontSize: 11, fontWeight: "700" }}>
                      Advisor ×{run.advisor_rounds}
                    </Text>
                  </View>
                )}
                {run.recon_rounds > 0 && (
                  <View
                    style={{
                      paddingHorizontal: 6,
                      paddingVertical: 1,
                      borderRadius: 5,
                      borderWidth: 1,
                      borderColor: c.border,
                      backgroundColor: c.surface2,
                      marginRight: 6,
                      marginBottom: 3,
                    }}
                  >
                    <Text style={{ color: c.foregroundMuted, fontSize: 11, fontWeight: "600" }}>
                      Recon ×{run.recon_rounds}
                    </Text>
                  </View>
                )}
                {run.lessons_count > 0 && (
                  <View
                    style={{
                      paddingHorizontal: 6,
                      paddingVertical: 1,
                      borderRadius: 5,
                      borderWidth: 1,
                      borderColor: c.statusWarning,
                      backgroundColor: c.surface2,
                      marginRight: 6,
                      marginBottom: 3,
                    }}
                  >
                    <Text style={{ color: c.statusWarning, fontSize: 11, fontWeight: "700" }}>
                      {run.lessons_count} lesson{run.lessons_count === 1 ? "" : "s"}
                    </Text>
                  </View>
                )}
              </View>

              <View style={{ flexDirection: "row", flexWrap: "wrap", alignItems: "center", marginTop: 4 }}>
                {run.agent_id && openAgent && (
                  <OpenThreadChip agentId={run.agent_id} label="Chat" openAgent={openAgent} c={c} />
                )}
                {prHref && openUrl && (
                  <Pressable
                    accessibilityRole="button"
                    accessibilityLabel={`Open PR for ${run.identifier}`}
                    onPress={() => openUrl(prHref)}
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
                      marginRight: 6,
                      marginTop: 6,
                      opacity: pressed ? 0.72 : 1,
                    })}
                  >
                    <Text style={{ color: c.accent, fontSize: 12, fontWeight: "600" }}>PR ↗</Text>
                  </Pressable>
                )}
                {canMutate && canPublish && run.head && (
                  <Pressable
                    accessibilityRole="button"
                    accessibilityState={{ disabled: actionMutation.isPending }}
                    disabled={actionMutation.isPending}
                    onPress={() =>
                      actionMutation.mutate({ action: "publish", run_id: run.id, head: run.head! })
                    }
                    style={({ pressed }) => ({
                      minHeight: 44,
                      minWidth: 44,
                      justifyContent: "center",
                      alignItems: "center",
                      paddingHorizontal: 12,
                      borderRadius: 7,
                      backgroundColor: c.statusWarning,
                      marginRight: 6,
                      marginTop: 6,
                      opacity: actionMutation.isPending ? 0.55 : pressed ? 0.78 : 1,
                    })}
                  >
                    <Text style={{ color: c.accentForeground, fontSize: 12, fontWeight: "700" }}>
                      Publish PR
                    </Text>
                  </Pressable>
                )}
                {canMutate && canRetry && (
                  <Pressable
                    accessibilityRole="button"
                    accessibilityState={{ disabled: actionMutation.isPending }}
                    disabled={actionMutation.isPending}
                    onPress={() => actionMutation.mutate({ action: "retry", run_id: run.id })}
                    style={({ pressed }) => ({
                      minHeight: 44,
                      minWidth: 44,
                      justifyContent: "center",
                      alignItems: "center",
                      paddingHorizontal: 12,
                      borderRadius: 7,
                      backgroundColor: c.surface2,
                      borderWidth: 1,
                      borderColor: c.statusWarning,
                      marginRight: 6,
                      marginTop: 6,
                      opacity: actionMutation.isPending ? 0.55 : pressed ? 0.72 : 1,
                    })}
                  >
                    <Text style={{ color: c.statusWarning, fontSize: 12, fontWeight: "700" }}>
                      Retry
                    </Text>
                  </Pressable>
                )}
                {canMutate && run.active && !["pr_open","publishing","publication_retry","publication_attention"].includes(run.stage) && (
                  <Pressable
                    accessibilityRole="button"
                    accessibilityState={{ disabled: actionMutation.isPending }}
                    disabled={actionMutation.isPending}
                    onPress={() => actionMutation.mutate({ action: "cancel", run_id: run.id })}
                    style={({ pressed }) => ({
                      minHeight: 44,
                      minWidth: 44,
                      justifyContent: "center",
                      alignItems: "center",
                      paddingHorizontal: 12,
                      borderRadius: 7,
                      borderWidth: 1,
                      borderColor: c.border,
                      marginRight: 6,
                      marginTop: 6,
                      opacity: actionMutation.isPending ? 0.55 : pressed ? 0.72 : 1,
                    })}
                  >
                    <Text style={{ color: c.foregroundMuted, fontSize: 12, fontWeight: "600" }}>
                      Stop
                    </Text>
                  </Pressable>
                )}
              </View>
            </View>
          );
        })
      )}
    </View>
  );
}

function LandQueuePanel({
  snapshot,
  openUrl,
  c,
}: {
  snapshot: LandQueueSnapshot | undefined;
  openUrl?: (url: string) => void;
  c: Colors;
}) {
  const [history, setHistory] = useState(false);
  if (!snapshot || !snapshot.reachable) return null;
  const live = visibleLandQueueEntries(snapshot, 0);
  const dequeued = snapshot.entries.filter(entry => entry.state === "dequeued");
  const entries = history ? [...live, ...dequeued] : live;
  const activeLanes = snapshot.speculativeLanes.filter((l) => isSpeculativeLaneActive(l.state));
  if (live.length === 0 && activeLanes.length === 0 && dequeued.length === 0) return null;

  const lanesByEntry = new Map<number, SpeculativeLaneRecord[]>();
  for (const lane of activeLanes) {
    const bucket = lanesByEntry.get(lane.entryId);
    if (bucket) bucket.push(lane);
    else lanesByEntry.set(lane.entryId, [lane]);
  }

  const stateTone = (entry: LandQueueEntry): string => {
    switch (entry.state) {
      case "dequeued":
        return c.statusDanger;
      case "verifying":
      case "merging":
        return c.accent;
      case "merged":
        return c.statusSuccess;
      default:
        return c.statusWarning;
    }
  };

  return (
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
          <Text style={{ color: passBrassText(c) }}>THE PASS</Text> ·{" "}
          {`${snapshot.activeCount} ACTIVE`}
          {snapshot.activeSpeculativeLanes > 0
            ? ` · ${snapshot.activeSpeculativeLanes} SPECULATIVE`
            : ""}
        </Text>
        <Text style={{ color: c.foregroundMuted, fontSize: 11 }}>
          {[
            snapshot.counts.verifying > 0 ? `${snapshot.counts.verifying} verifying` : "",
            snapshot.counts.merging > 0 ? `${snapshot.counts.merging} merging` : "",
            snapshot.counts.waitingChecks > 0 ? `${snapshot.counts.waitingChecks} waiting checks` : "",
            snapshot.counts.queued > 0 ? `${snapshot.counts.queued} queued` : "",
          ]
            .filter(Boolean)
            .join(" · ")}
        </Text>
      </View>

      {dequeued.length > 0 && <PassButton
        label={history ? "Hide dequeue history" : `Dequeue history (${dequeued.length})`}
        variant="subtle" onPress={() => setHistory(!history)} c={c}/>}
      {entries.map((entry, idx) => {
        const tone = stateTone(entry);
        const repoShort = entry.repository.split("/").pop() ?? entry.repository;
        const prHref = safeHttpsUrl(entry.prUrl);
        const entryLanes = lanesByEntry.get(entry.id) ?? [];
        return (
          <View
            key={`lq:${entry.id}:${entry.prNumber}`}
            style={{
              backgroundColor: entry.state === "dequeued" ? HEAT_LAMP_TINT : c.surface1,
              borderRadius: 9,
              padding: 10,
              marginTop: idx === 0 ? 0 : 7,
              borderWidth: 1,
              borderColor: entry.state === "dequeued" ? c.statusDanger : c.border,
              borderLeftWidth: 3,
              borderLeftColor: tone,
            }}
          >
            <View style={{ flexDirection: "row", flexWrap: "wrap", justifyContent: "space-between", alignItems: "center" }}>
              <View style={{ flexDirection: "row", flexWrap: "wrap", alignItems: "center", flex: 1, marginRight: 8 }}>
                <View
                  style={{
                    paddingHorizontal: 6,
                    paddingVertical: 1,
                    borderRadius: 5,
                    borderWidth: 1,
                    borderColor: tone,
                    backgroundColor: c.surface2,
                    marginRight: 6,
                  }}
                >
                  <Text style={{ color: tone, fontSize: 10.5, fontWeight: "700" }}>
                    {landQueueStateLabel(entry.state).toUpperCase()}
                  </Text>
                </View>
                <Text style={{ color: c.foreground, fontSize: 13, fontWeight: "700", marginRight: 6 }}>
                  {repoShort}#{entry.prNumber}
                </Text>
                <Text style={{ color: c.foregroundMuted, fontSize: 12, flexShrink: 1 }} numberOfLines={1}>
                  {entry.branch} → {entry.baseBranch}
                </Text>
                {entry.dependsOnPr != null && (
                  <View
                    style={{
                      paddingHorizontal: 6,
                      paddingVertical: 1,
                      borderRadius: 5,
                      borderWidth: 1,
                      borderColor: passBrassText(c),
                      backgroundColor: c.surface2,
                      marginLeft: 6,
                    }}
                  >
                    <Text style={{ color: passBrassText(c), fontSize: 10.5, fontWeight: "700" }}>
                      after #{entry.dependsOnPr}
                    </Text>
                  </View>
                )}
                {entryLanes.map((lane) => {
                  const laneTone = lane.state === "passed" ? c.statusSuccess : exclusiveAccent(c);
                  return (
                    <View
                      key={`lane:${lane.id}`}
                      style={{
                        paddingHorizontal: 6,
                        paddingVertical: 1,
                        borderRadius: 5,
                        borderWidth: 1,
                        borderColor: laneTone,
                        backgroundColor: lane.state === "passed" ? c.surface2 : EXCLUSIVE_TINT,
                        marginLeft: 6,
                      }}
                    >
                      <Text style={{ color: laneTone, fontSize: 10.5, fontWeight: "700" }}>
                        lane #{lane.laneIndex + 1} · {lane.state}
                      </Text>
                    </View>
                  );
                })}
              </View>
              {prHref && openUrl && (
                <Pressable
                  accessibilityRole="button"
                  accessibilityLabel={`Open PR #${entry.prNumber} in browser`}
                  hitSlop={4}
                  onPress={() => openUrl(prHref)}
                  style={({ pressed }) => ({
                    minHeight: 44,
                    minWidth: 44,
                    justifyContent: "center",
                    alignItems: "center",
                    paddingHorizontal: 8,
                    opacity: pressed ? 0.72 : 1,
                  })}
                >
                  <Text style={{ color: c.accent, fontSize: 12, fontWeight: "700" }}>PR ↗</Text>
                </Pressable>
              )}
            </View>
            {(entry.reason.length > 0 || entry.failingChecks.length > 0) && (
              <Text
                style={{
                  color: entry.state === "dequeued" ? c.statusDanger : c.foregroundMuted,
                  fontSize: 11.5,
                  marginTop: 4,
                }}
                numberOfLines={2}
              >
                {[
                  entry.reason,
                  entry.failingChecks.length > 0 ? `failing: ${entry.failingChecks.join(", ")}` : "",
                ]
                  .filter(Boolean)
                  .join(" · ")}
              </Text>
            )}
            {entry.failureCard && <LandQueueFailureCardView card={entry.failureCard} c={c} />}
          </View>
        );
      })}
    </View>
  );
}

// The counters above already describe managed work, so only say something when
// the board is not doing any: the raw enum word is not a label for a reader.
function activityLabel(activity: "idle" | "observed" | "managed"): string {
  if (activity === "observed") return " · watching CI only";
  if (activity === "idle") return " · idle";
  return "";
}

function RemoteFloor({ hostId, first, c }: { hostId: string; first: RemoteBuilder; c: Colors }) {
  const read = useRpc(orderUpBuilderBoard);
  const [offset, setOffset] = useState(0);
  const query = useQuery({
    queryKey: ["order-up.builder.page", hostId, offset],
    queryFn: () => read({ offset }),
    enabled: offset > 0,
    refetchInterval: offset > 0 ? 10000 : false,
    retry: false,
  });
  const page = offset === 0 ? first : query.data?.remote;
  const capacity = first.capacity;
  const time = (ms: number | null) => ms === null ? "" : ` · ${new Date(ms).toLocaleString()}`;
  const value = (n: number | null) => n ?? "—";
  const next = page && offset + page.workers.length;
  return (
    <View style={{ borderRadius: 10, padding: 12, marginBottom: 12, backgroundColor: c.surface0 }}>
      <Text accessibilityRole="header" style={{ color: c.foreground, fontWeight: "700", fontSize: 13 }}>
        Cloud workers · {first.coverage}{time(first.observed_ms)}
      </Text>
      <Text style={{ color: capacity.coverage === "fresh" ? c.foregroundMuted : c.statusWarning, fontSize: 12, marginVertical: 4 }}>
        Capacity · {capacity.coverage}{time(capacity.observed_ms)}
        {capacity.observed_ms !== null &&
          ` · ${capacity.scope ?? "quota"} · ${value(capacity.slots_used)}/${value(capacity.slots_total)} slots · ` +
          `${value(capacity.used_cpu_millis)}/${value(capacity.quota_cpu_millis)} mCPU · ` +
          `${value(capacity.used_mem_mib)}/${value(capacity.quota_mem_mib)} MiB`}
      </Text>
      {first.coverage !== "fresh" ? <Text style={{color:c.statusWarning}}>Worker activity unknown</Text> : (
        <Text style={{ color: c.foregroundMuted, fontSize: 12 }}>
          {first.running} running · {first.provisioning} provisioning · {first.queued} queued · {first.observed} observed{activityLabel(first.activity)}
        </Text>
      )}
      {!page && <Text style={{ color: c.foregroundMuted }}>{query.isLoading ? "Loading workers…" : "Worker page unavailable"}</Text>}
      {page && groupWorkers(page).map(([name, workers]) => {
        const { node_total, node_degraded } = workers[0];
        const badge = name === "Observed CI" ? "observed" : name === "Ticket Rail" ? "queued" : node_degraded ? `${node_degraded} degraded` : "healthy";
        return (
          <View key={name} style={{ paddingTop: 8 }}>
            <Text numberOfLines={1} style={{ color: c.foreground, fontSize: 12, fontWeight: "600" }}>
              {name} · {node_total} · <Text style={{ color: name === "Observed CI" ? c.foregroundMuted : node_degraded ? c.statusWarning : c.statusSuccess }}>{badge}</Text>
            </Text>
            <View style={{ flexDirection: "row", flexWrap: "wrap" }}>
              {workers.map((worker) => (
                <View key={worker.id} style={{ maxWidth: "100%", marginTop: 4, marginRight: 6, padding: 6, borderRadius: 6, backgroundColor: c.surface1 }}>
                  <Text numberOfLines={1} style={{ color: c.foreground, fontSize: 11 }}>{worker.pod ?? worker.repo} · {worker.role}</Text>
                  <Text numberOfLines={2} style={{ color: worker.stale || worker.reason ? c.statusWarning : c.foregroundMuted, fontSize: 11 }}>
                    {worker.state}{worker.stale ? " · stale" : ""}{worker.reason ? ` · ${worker.reason}` : ""}
                  </Text>
                </View>
              ))}
            </View>
          </View>
        );
      })}
      <View style={{ flexDirection: "row", alignItems: "center", marginTop: 6 }}>
        {offset > 0 && (
          <Pressable
            accessibilityRole="button"
            onPress={() => setOffset(0)}
            hitSlop={4}
            style={({ pressed }) => ({
              minHeight: 44,
              justifyContent: "center",
              paddingRight: 12,
              opacity: pressed ? 0.72 : 1,
            })}
          >
            <Text style={{ color: c.accent, fontWeight: "600" }}>First page</Text>
          </Pressable>
        )}
        {page && page.omitted > 0 && <Text style={{ color: c.foregroundMuted, fontSize: 12 }}>
          {page.total + page.observed} total · {page.omitted} omitted
        </Text>}
        {page && next !== undefined && next > offset && next < page.total + page.observed && (
          <Pressable
            accessibilityRole="button"
            onPress={() => setOffset(next)}
            hitSlop={4}
            style={({ pressed }) => ({
              minHeight: 44,
              justifyContent: "center",
              paddingLeft: 12,
              opacity: pressed ? 0.72 : 1,
            })}
          >
            <Text style={{ color: c.accent, fontWeight: "600" }}>Next →</Text>
          </Pressable>
        )}
      </View>
    </View>
  );
}

export function BuilderLanes({
  hostId,
  runsQuery,
  builder,
  isLoading,
  liveStream = false,
  compact,
  liveAgentIds,
  openAgent,
  openHealth,
  openUrl,
  openWeb,
  onRefresh,
  c,
}: {
  hostId: string;
  runsQuery: {data?: FastRunsResult; isLoading: boolean; isError: boolean};
  builder: BuilderSummary | undefined;
  isLoading: boolean;
  liveStream?: boolean;
  compact: boolean;
  liveAgentIds: ReadonlySet<string>;
  openAgent?: (id: string) => void;
  openHealth?: (project?: string) => void;
  openUrl?: (url: string) => void;
  openWeb?: () => void;
  onRefresh: () => void;
  c: Colors;
}) {
  const askLandQueue = useRpc(orderUpLandQueue);
  const landQueueQuery = useQuery<LandQueueSnapshot>({
    queryKey: ["order-up.land-queue", hostId],
    queryFn: () => askLandQueue({ limit: 30 }),
    refetchInterval: 15000,
  });

  if (isLoading && !builder) {
    return <Text style={{ color: c.foregroundMuted, fontSize: 14 }}>Reading builder floor…</Text>;
  }

  if (!builder || !builder.reachable) {
    return (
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
          Builder board unreachable
        </Text>
        <Text style={{ color: c.foregroundMuted, fontSize: 13, marginTop: 4 }}>
          {builder?.errorMessage ?? "Could not reach local builder board API (/api/board.json)."}
        </Text>
        <Text style={{ color: c.foregroundMuted, fontSize: 12, marginTop: 6 }}>
          Check that order-up-server is running (/ready) and ORDER_UP_SERVER_API points to this builder host.
        </Text>
        <View style={{ flexDirection: "row", flexWrap: "wrap", gap: 8, marginTop: 10 }}>
          <PassButton label="Retry" variant="primary" onPress={onRefresh} c={c} />
          {openWeb && <PassButton label="Open Web ↗" variant="subtle" onPress={openWeb} c={c} />}
        </View>
      </View>
    );
  }

  const brassText = passBrassText(c);
  const excl = exclusiveAccent(c);

  const passedCount = builder.recentGates.filter((g) => g.ok).length;
  const failedCount = builder.recentGates.length - passedCount;
  const motionRows = buildWorkInMotion(builder);
  const refiredInCodingCount = motionRows.filter(
    (r) => r.refiredFromGate && r.inCoding && !r.gateLabel && r.queuePosition === null,
  ).length;
  const refiredRetryingCount = motionRows.filter(
    (r) => r.refiredFromGate && (Boolean(r.gateLabel) || r.queuePosition !== null),
  ).length;
  const refireHot = failedCount > 0 || refiredInCodingCount > 0 || refiredRetryingCount > 0;
  const pulse = builderPulse(builder);
  const unknown = !pulse;
  const shared = builder.layout?.mode === "shared" ? builder.layout : null;
  const exclusive = builder.layout?.mode === "exclusive" ? builder.layout : null;
  const remGb = shared ? Math.max(0, shared.limitGb - shared.usedGb) : 0;
  const remJobs = shared ? Math.max(0, shared.limitJobs - shared.usedJobs) : 0;
  const activeCoding = pulse?.coding ?? 0;
  const longestCodingMinutes = builder.codingUnits.reduce<number | null>(
    (max, u) => (u.minutes !== null && (max === null || u.minutes > max) ? u.minutes : max),
    null,
  );
  const headIsExclusive = builder.waitingGates[0]?.lane === "exclusive";
  const exclusiveElapsed = exclusive?.items[0]?.minutes ?? null;

  return (
    <View>
      {/* Top Left-to-Right Pipeline Strip */}
      <View
        style={{
          backgroundColor: c.surface0,
          borderRadius: 12,
          padding: 10,
          borderWidth: 1,
          borderColor: c.border,
          marginBottom: 12,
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
          <View style={{ flexDirection: "row", flexWrap: "wrap", alignItems: "center", flexShrink: 1, marginRight: 8 }}>
            {!compact && (
              <Text style={{ color: c.foregroundMuted, fontSize: 10, fontWeight: "700", letterSpacing: 0.8, marginRight: 10 }}>
                01 PREP → 02 TICKET RAIL → 03 THE RANGE → 04 PLATED · ↩︎ FAIL RE-PREPS
              </Text>
            )}
            <Text
              style={{
                color: liveStream ? c.statusSuccess : c.foregroundMuted,
                fontSize: 11,
                fontWeight: "600",
              }}
            >
              {liveStream ? "● SSE live" : "reconnecting…"}
            </Text>
          </View>
          {openWeb && (
            <Pressable
              accessibilityRole="button"
              hitSlop={4}
              onPress={openWeb}
              style={({ pressed }) => ({
                minHeight: 44,
                justifyContent: "center",
                paddingHorizontal: 8,
                opacity: pressed ? 0.72 : 1,
              })}
            >
              <Text style={{ color: c.accent, fontSize: 12, fontWeight: "600" }}>Open web board ↗</Text>
            </Pressable>
          )}
        </View>
        <View style={{ flexDirection: "row", flexWrap: compact ? "wrap" : "nowrap", alignItems: "stretch" }}>
          <View
            style={{
              flex: 1,
              minWidth: compact ? "46%" : 150,
              backgroundColor: c.surface1,
              borderRadius: 10,
              padding: 10,
              marginRight: compact ? 8 : 0,
              marginBottom: compact ? 8 : 0,
              borderWidth: 1,
              borderTopWidth: 3,
              borderColor: c.border,
              borderTopColor:
                builder.errors > 0
                  ? c.statusDanger
                  : builder.attention > 0
                    ? c.statusWarning
                    : activeCoding > 0
                      ? c.accent
                      : c.border,
            }}
          >
            <Text style={{ color: c.foregroundMuted, fontSize: 10.5, fontWeight: "700" }}>
              01 · <Text style={{ color: brassText }}>PREP</Text> · CODING
            </Text>
            <Text style={{ color: c.foreground, fontSize: 17, fontWeight: "700", marginTop: 2 }}>
              {unknown ? "—" : activeCoding === 0 ? "Idle" : `${activeCoding} coding`}
            </Text>
            <Text style={{ color: c.foregroundMuted, fontSize: 12, marginTop: 2 }} numberOfLines={1}>
              {unknown ? "Activity unknown" : builder.errors > 0
                ? `■ ${builder.errors} stopped`
                : builder.attention > 0
                  ? `! ${builder.attention} at the pass`
                  : [
                      activeCoding > 0 && longestCodingMinutes !== null
                        ? `longest ${duration(longestCodingMinutes)}`
                        : null,
                      builder.agentsMemoryGb !== null
                        ? `agents ${gb(builder.agentsMemoryGb)}${builder.agentsMemoryMaxGb ? `/${gb(builder.agentsMemoryMaxGb)}` : ""} GiB`
                        : null,
                    ]
                      .filter(Boolean)
                      .join(" · ") || (activeCoding > 0 ? "Coding in progress" : "No agents coding")}
            </Text>
          </View>

          {!compact && (
            <View style={{ justifyContent: "center", alignItems: "center", width: 22 }}>
              <Text style={{ color: activeCoding > 0 || builder.waiting > 0 ? c.accent : c.border, fontSize: 14, fontWeight: "700" }}>
                →
              </Text>
            </View>
          )}

          <View
            style={{
              flex: 1,
              minWidth: compact ? "46%" : 150,
              backgroundColor: builder.gateBlocked ? HEAT_LAMP_TINT : c.surface1,
              borderRadius: 10,
              padding: 10,
              marginBottom: compact ? 8 : 0,
              borderWidth: 1,
              borderTopWidth: 3,
              borderColor: builder.gateBlocked ? c.statusWarning : c.border,
              borderTopColor: builder.gateBlocked || builder.waiting > 0 ? c.statusWarning : c.border,
            }}
          >
            <Text style={{ color: c.foregroundMuted, fontSize: 10.5, fontWeight: "700" }}>
              02 · <Text style={{ color: brassText }}>TICKET RAIL</Text> · QUEUE
            </Text>
            <Text style={{ color: c.foreground, fontSize: 17, fontWeight: "700", marginTop: 2 }}>
              {unknown ? "—" : builder.waiting === 0 ? "Clear" : `${builder.waiting} queued`}
            </Text>
            <Text style={{ color: builder.gateBlocked ? c.statusWarning : c.foregroundMuted, fontSize: 12, marginTop: 2 }} numberOfLines={1}>
              {unknown ? "Activity unknown" : builder.waiting === 0
                ? "ready to admit"
                : [
                    builder.queueOldestMinutes !== null
                      ? `oldest ${duration(builder.queueOldestMinutes)}`
                      : "waiting for slot",
                    builder.gateBlocked
                      ? headIsExclusive
                        ? "draining for whole"
                        : "held"
                      : null,
                  ]
                    .filter(Boolean)
                    .join(" · ")}
            </Text>
          </View>

          {!compact && (
            <View style={{ justifyContent: "center", alignItems: "center", width: 24 }}>
              <Text style={{ color: builder.gateBlocked ? c.statusWarning : builder.waiting > 0 || builder.running > 0 ? c.accent : c.border, fontSize: 14, fontWeight: "700" }}>
                {builder.gateBlocked ? "⊘" : "→"}
              </Text>
            </View>
          )}

          <View
            style={{
              flex: 1.18,
              minWidth: compact ? "46%" : 175,
              backgroundColor: exclusive ? EXCLUSIVE_TINT : c.surface1,
              borderRadius: 10,
              padding: 10,
              marginRight: compact ? 8 : 0,
              marginBottom: compact ? 8 : 0,
              borderWidth: 1,
              borderTopWidth: 3,
              borderColor: exclusive ? excl : builder.gateBlocked ? c.statusWarning : c.border,
              borderTopColor: exclusive
                ? excl
                : builder.gateBlocked
                  ? c.statusWarning
                  : builder.running > 0
                    ? c.accent
                    : c.border,
            }}
          >
            <Text style={{ color: c.foregroundMuted, fontSize: 10.5, fontWeight: "700" }}>
              03 · <Text style={{ color: brassText }}>THE RANGE</Text> · EXPEDITOR LANES
            </Text>
            <Text style={{ color: exclusive ? excl : c.foreground, fontSize: 17, fontWeight: "700", marginTop: 2 }}>
              {unknown ? "—" : exclusive
                ? "Whole builder"
                : shared
                  ? builder.running === 0
                    ? "Open"
                    : `${builder.running} / ${shared.slots.length} burners`
                  : `${builder.running} gating`}
            </Text>
            {exclusive && (
              <Text style={{ color: excl, fontSize: 10.5, fontWeight: "700", marginTop: 3 }}>
                Bridged · 100% range{exclusiveElapsed !== null ? ` · ${duration(exclusiveElapsed)}` : ""}
              </Text>
            )}
            {shared && (
              <View style={{ flexDirection: "row", flexWrap: "wrap", alignItems: "center", marginTop: 4 }}>
                {shared.slots.map((slot, idx) => (
                  <View
                    key={`pip-${idx}`}
                    style={{ flexDirection: "row", alignItems: "center", marginRight: 8 }}
                  >
                    <MiniBurner
                      state={slot ? "firing" : builder.gateBlocked ? "holding" : "cold"}
                      c={c}
                    />
                    <Text
                      style={{
                        fontSize: 10.5,
                        fontWeight: "700",
                        color: slot ? c.accent : builder.gateBlocked ? c.statusWarning : c.foregroundMuted,
                      }}
                    >
                      S{idx + 1}{slot && slot.minutes !== null ? ` ${duration(slot.minutes)}` : ""}
                    </Text>
                  </View>
                ))}
              </View>
            )}
            <Text style={{ color: builder.gateBlocked ? c.statusWarning : c.foregroundMuted, fontSize: 12, marginTop: 3 }} numberOfLines={1}>
              {builder.remote ? (unknown ? "Activity unknown" : `${builder.remote.provisioning} provisioning`) : shared
                ? `${gb(shared.usedGb)}/${shared.limitGb} GiB · ${shared.usedJobs}/${shared.limitJobs} jobs`
                : `${gb(builder.poolGb)} GiB · ${builder.poolJobs} jobs`}
            </Text>
          </View>

          {!compact && (
            <View style={{ justifyContent: "center", alignItems: "center", width: 22 }}>
              <Text style={{ color: builder.repeatFailures.length > 0 ? c.statusDanger : builder.running > 0 ? c.accent : passedCount > 0 ? c.statusSuccess : c.border, fontSize: 14, fontWeight: "700" }}>
                →
              </Text>
            </View>
          )}

          <View
            style={{
              flex: 1,
              minWidth: compact ? "46%" : 150,
              backgroundColor: c.surface1,
              borderRadius: 10,
              padding: 10,
              borderWidth: 1,
              borderTopWidth: 3,
              borderColor: builder.repeatFailures.length > 0 ? c.statusDanger : c.border,
              borderTopColor: builder.repeatFailures.length > 0 ? c.statusDanger : failedCount > 0 ? c.statusWarning : passedCount > 0 ? c.statusSuccess : c.border,
            }}
          >
            <Text style={{ color: c.foregroundMuted, fontSize: 10.5, fontWeight: "700" }}>
              04 · <Text style={{ color: brassText }}>PLATED</Text> · RECENT
            </Text>
            <View style={{ flexDirection: "row", alignItems: "baseline", marginTop: 2 }}>
              <Text style={{ color: c.statusSuccess, fontSize: 17, fontWeight: "700" }}>{passedCount} ✓</Text>
              <Text style={{ color: c.foregroundMuted, fontSize: 15 }}> · </Text>
              <Text
                style={{
                  color: failedCount > 0 ? c.statusDanger : c.foregroundMuted,
                  fontSize: 17,
                  fontWeight: "700",
                }}
              >
                {failedCount} ✗
              </Text>
            </View>
            {builder.recentGates.length > 0 && (
              <View
                accessible
                accessibilityLabel={`Recent gates: ${passedCount} passed, ${failedCount} failed`}
                style={{ flexDirection: "row", marginTop: 3 }}
              >
                {[...builder.recentGates].reverse().map((g, i) => (
                  <View
                    key={`spark-${i}`}
                    style={{
                      width: 8,
                      height: 9,
                      borderRadius: 2,
                      marginRight: 3,
                      backgroundColor: g.ok ? c.statusSuccess : c.statusDanger,
                    }}
                  />
                ))}
              </View>
            )}
            {builder.repeatFailures.length > 0 && openHealth ? (
              <Pressable
                accessibilityRole="button"
                accessibilityLabel={`Inspect ${builder.repeatFailures[0].project} failures in Health`}
                hitSlop={4}
                onPress={() => openHealth(builder.repeatFailures[0].project)}
                style={({ pressed }) => ({
                  minHeight: 44,
                  justifyContent: "center",
                  marginTop: 2,
                  opacity: pressed ? 0.72 : 1,
                })}
              >
                <Text style={{ color: c.statusDanger, fontSize: 12, fontWeight: "700" }} numberOfLines={1}>
                  ■ {builder.repeatFailures[0].project} ×{builder.repeatFailures[0].count} ›
                </Text>
              </Pressable>
            ) : (
              <Text style={{ color: builder.repeatFailures.length > 0 ? c.statusDanger : c.foregroundMuted, fontSize: 12, marginTop: 2 }} numberOfLines={1}>
                {builder.repeatFailures.length > 0
                  ? `■ ${builder.repeatFailures[0].project} ×${builder.repeatFailures[0].count}`
                  : builder.recentGates.length === 0
                    ? "no recent history"
                    : failedCount === 0
                      ? `last ${builder.recentGates.length} passed`
                      : `${failedCount} failed recently`}
              </Text>
            )}
            {(builder.recentMedianRunMinutes != null ||
              (builder.recentMedianWaitMinutes != null && builder.recentMedianWaitMinutes >= 0.25)) && (
              <Text style={{ color: c.foregroundMuted, fontSize: 11, marginTop: 1 }} numberOfLines={1}>
                med{" "}
                {[
                  builder.recentMedianRunMinutes != null
                    ? `${duration(builder.recentMedianRunMinutes)} run`
                    : null,
                  builder.recentMedianWaitMinutes != null && builder.recentMedianWaitMinutes >= 0.25
                    ? `${duration(builder.recentMedianWaitMinutes)} wait`
                    : null,
                ]
                  .filter(Boolean)
                  .join(" · ")}
              </Text>
            )}
          </View>
        </View>
        <View
          style={{
            marginTop: 8,
            paddingTop: 6,
            paddingHorizontal: 8,
            paddingBottom: 4,
            borderTopWidth: 1,
            borderStyle: "dashed",
            borderColor: refireHot ? c.statusWarning : c.border,
            borderRadius: 6,
            backgroundColor: refireHot ? HEAT_LAMP_TINT : "transparent",
            flexDirection: "row",
            flexWrap: "wrap",
            alignItems: "center",
          }}
        >
          <Text
            style={{
              color: refireHot ? c.statusWarning : brassText,
              fontSize: 11,
              fontWeight: "700",
              marginRight: 6,
            }}
          >
            ↩︎ REFIRE LOOP
          </Text>
          <Text style={{ color: refireHot ? c.foreground : c.foregroundMuted, fontSize: 11, flexShrink: 1 }}>
            {refireHot
              ? [
                  refiredInCodingCount > 0 ? `${refiredInCodingCount} back in Coding` : "",
                  refiredRetryingCount > 0 ? `${refiredRetryingCount} re-gating` : "",
                  failedCount > 0 ? `${failedCount} failed gate${failedCount === 1 ? "" : "s"}` : "",
                ]
                  .filter(Boolean)
                  .join(" · ") + " · returns to 01 PREP"
              : "Failed gate or review sends ticket back to 01 PREP · Coding"}
          </Text>
        </View>
      </View>

      {builder.detailsOmitted && (
        <Text style={{ color: c.statusWarning, marginBottom: 8 }}>
          Only totals are available. Worker details exceeded the snapshot size limit.
        </Text>
      )}

      <WitnessStrip
        alerts={builder.witnessAlerts}
        liveAgentIds={liveAgentIds}
        openAgent={openAgent}
        openHealth={openHealth}
        c={c}
      />

      <WorkInMotionStrip
        rows={motionRows}
        witnessAlerts={builder.witnessAlerts}
        liveAgentIds={liveAgentIds}
        openAgent={openAgent}
        c={c}
      />

      {builder.detailsOmitted && !builder.remote ? null : builder.remote ? (
        <RemoteFloor key={hostId} first={builder.remote} hostId={hostId} c={c} />
      ) : (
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
        {/* 01 Coding Bench */}
        <View style={{ marginBottom: builder.codingUnits.length > 0 ? 10 : 8 }}>
          <View style={{ flexDirection: "row", flexWrap: "wrap", justifyContent: "space-between", alignItems: "center", marginBottom: builder.codingUnits.length > 0 ? 8 : 0 }}>
            <Text
              accessibilityRole="header"
              style={{ color: c.foregroundMuted, fontSize: 11, fontWeight: "700", letterSpacing: 0.8, marginRight: 8 }}
            >
              01 · <Text style={{ color: brassText }}>PREP</Text> · KITCHEN BRIGADE ({builder.codingUnits.length})
            </Text>
            {builder.codingUnits.length === 0 && (
              <Text style={{ color: c.foregroundMuted, fontSize: 12 }}>No agents coding</Text>
            )}
          </View>
          {builder.codingUnits.length > 0 && (
            <View style={{ flexDirection: compact ? "column" : "row", flexWrap: "wrap" }}>
              {builder.codingUnits.map((unit) => (
                <CodingCard
                  key={unit.key}
                  unit={unit}
                  compact={compact}
                  openAgent={openAgent}
                  c={c}
                />
              ))}
            </View>
          )}
        </View>

        {/* 02 Waiting Queue */}
        <View style={{ borderTopWidth: 1, borderTopColor: c.border, paddingTop: 8, marginBottom: builder.waitingGates.length > 0 ? 10 : 8 }}>
          <View style={{ flexDirection: "row", flexWrap: "wrap", justifyContent: "space-between", alignItems: "center", marginBottom: builder.waitingGates.length > 0 ? 8 : 0 }}>
            <Text
              accessibilityRole="header"
              style={{ color: c.foregroundMuted, fontSize: 11, fontWeight: "700", letterSpacing: 0.8, marginRight: 8 }}
            >
              02 · <Text style={{ color: brassText }}>TICKET RAIL</Text> · WAITING, IN ADMISSION ORDER
            </Text>
            <Text style={{ color: c.foregroundMuted, fontSize: 12 }}>
              {builder.waitingGates.length === 0
                ? "Nothing queued"
                : `${builder.waitingGates.length} queued`}
            </Text>
          </View>
          {builder.waitingGates.map((item, idx) => (
            <WaitingRow
              key={`wait:${item.project}:${item.title}:${idx}`}
              item={item}
              index={idx}
              gateBlocked={builder.gateBlocked}
              nextWaitSummary={builder.nextWaitSummary}
              liveAgentIds={liveAgentIds}
              openAgent={openAgent}
              c={c}
            />
          ))}
        </View>

        {/* 03 Verification Gate Lanes */}
        <View style={{ borderTopWidth: 1, borderTopColor: c.border, paddingTop: 10 }}>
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
              style={{ color: exclusive ? excl : c.foregroundMuted, fontSize: 11, fontWeight: "700", letterSpacing: 0.8 }}
            >
              03 · <Text style={{ color: brassText }}>THE RANGE</Text> · EXPEDITOR · {exclusive ? "WHOLE BUILDER LANE" : "SHARED LANES"}
            </Text>
            {builder.paseoMemoryGb !== null && (
              <Text style={{ color: c.foregroundMuted, fontSize: 12 }}>
                paseo {gb(builder.paseoMemoryGb)}
                {builder.paseoMemoryMaxGb ? `/${gb(builder.paseoMemoryMaxGb)}` : ""} GiB
              </Text>
            )}
          </View>

          {shared && (
            <View style={{ flexDirection: "row", flexWrap: "wrap", marginBottom: 6 }}>
              <MeterBar label="Reserved RAM" used={shared.usedGb} max={shared.limitGb} unit="GiB" c={c} />
              <MeterBar label="Reserved jobs" used={shared.usedJobs} max={shared.limitJobs} unit="jobs" c={c} />
              {builder.agentsMemoryGb !== null && builder.agentsMemoryMaxGb !== null && (
                <MeterBar
                  label="Coding agents slice"
                  used={builder.agentsMemoryGb}
                  max={builder.agentsMemoryMaxGb}
                  unit="GiB"
                  c={c}
                />
              )}
              {builder.paseoMemoryGb !== null && builder.paseoMemoryMaxGb !== null && (
                <MeterBar
                  label="paseo.service"
                  used={builder.paseoMemoryGb}
                  max={builder.paseoMemoryMaxGb}
                  unit="GiB"
                  c={c}
                />
              )}
            </View>
          )}

          {builder.gateBlocked && (
            <View
              style={{
                backgroundColor: HEAT_LAMP_TINT,
                borderRadius: 8,
                padding: 9,
                marginBottom: 10,
                borderWidth: 1,
                borderColor: c.statusWarning,
                borderLeftWidth: 4,
                borderLeftColor: c.statusWarning,
              }}
            >
              <Text style={{ color: c.statusWarning, fontSize: 13, fontWeight: "600" }}>
                ▽ {builder.nextWaitSummary ?? "Shared pool blocked waiting on head of queue"}
              </Text>
            </View>
          )}

          {exclusive &&
            exclusive.items.map((item, idx) => (
              <GateSlotCard
                key={`excl:${item.project}:${item.title}:${idx}`}
                label="Whole builder"
                item={item}
                blocked={false}
                exclusive={true}
                remGb={0}
                remJobs={0}
                compact={true}
                liveAgentIds={liveAgentIds}
                openAgent={openAgent}
                c={c}
              />
            ))}

          {shared && (
            <View style={{ flexDirection: compact ? "column" : "row", flexWrap: "wrap" }}>
              {shared.slots.map((slot, idx) => (
                <GateSlotCard
                  key={`slot-${idx + 1}`}
                  label={`Slot ${idx + 1}`}
                  item={slot}
                  blocked={builder.gateBlocked}
                  remGb={remGb}
                  remJobs={remJobs}
                  compact={compact}
                  liveAgentIds={liveAgentIds}
                  openAgent={openAgent}
                  c={c}
                />
              ))}
            </View>
          )}
        </View>
      </View>

      )}

      {/* Active admissions with optional dequeue history */}
      <LandQueuePanel snapshot={landQueueQuery.data} openUrl={openUrl} c={c} />

      {/* Managed Runs & Recent History (fast /api/v1/runs) */}
      <ManagedRunsPanel
        hostId={hostId}
        runsData={runsQuery.isError ? undefined : runsQuery.data}
        isLoading={runsQuery.isLoading}
        openAgent={openAgent}
        openUrl={openUrl}
        c={c}
      />

      {/* Stale / Stopped Gates */}
      {builder.staleGates.length > 0 && (
        <View style={{ marginBottom: 16 }}>
          <Text
            accessibilityRole="header"
            style={{ color: c.statusDanger, fontSize: 11, fontWeight: "700", letterSpacing: 0.8, marginBottom: 8 }}
          >
            STOPPED, NOT YET CLEARED ({builder.staleGates.length})
          </Text>
          {builder.staleGates.map((stale, idx) => (
            <StaleGateCard
              key={`stale:${stale.owner ?? stale.title}:${idx}`}
              stale={stale}
              liveAgentIds={liveAgentIds}
              openAgent={openAgent}
              c={c}
            />
          ))}
        </View>
      )}

      {/* Recently Ended */}
      {builder.recentGates.length > 0 && (
        <View style={{ marginBottom: 12 }}>
          <View style={{ flexDirection: "row", flexWrap: "wrap", alignItems: "center", marginBottom: 8 }}>
            <Text
              accessibilityRole="header"
              style={{ color: c.foregroundMuted, fontSize: 11, fontWeight: "700", letterSpacing: 0.8, marginRight: 10 }}
            >
              04 · <Text style={{ color: brassText }}>PLATED</Text> · RECENTLY ENDED ({builder.recentGates.length})
            </Text>
            {builder.repeatFailures.map((rf) =>
              openHealth ? (
                <Pressable
                  key={rf.project}
                  accessibilityRole="button"
                  accessibilityLabel={`Inspect ${rf.project} repeat failures in Health`}
                  onPress={() => openHealth(rf.project)}
                  style={({ pressed }) => ({
                    minHeight: 44,
                    justifyContent: "center",
                    paddingHorizontal: 12,
                    borderRadius: 6,
                    borderWidth: 1,
                    borderColor: c.statusDanger,
                    marginRight: 8,
                    marginBottom: 4,
                    opacity: pressed ? 0.72 : 1,
                  })}
                >
                  <Text style={{ color: c.statusDanger, fontSize: 12, fontWeight: "700" }}>
                    ■ {rf.project} ×{rf.count} ›
                  </Text>
                </Pressable>
              ) : (
                <View
                  key={rf.project}
                  style={{
                    paddingHorizontal: 7,
                    paddingVertical: 2,
                    borderRadius: 6,
                    borderWidth: 1,
                    borderColor: c.statusDanger,
                    marginRight: 6,
                  }}
                >
                  <Text style={{ color: c.statusDanger, fontSize: 11, fontWeight: "700" }}>
                    ■ {rf.project} ×{rf.count}
                  </Text>
                </View>
              ),
            )}
          </View>
          <View
            style={{
              backgroundColor: c.surface1,
              borderRadius: 10,
              paddingHorizontal: 12,
              borderWidth: 1,
              borderColor: c.border,
            }}
          >
            {builder.recentGates.map((gate, idx) => (
              <RecentGateRow
                key={`recent:${gate.project}:${gate.title}:${idx}`}
                gate={gate}
                first={idx === 0}
                liveAgentIds={liveAgentIds}
                openAgent={openAgent}
                c={c}
              />
            ))}
          </View>
        </View>
      )}
    </View>
  );
}
