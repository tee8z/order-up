import { useEffect, useState, type ReactNode } from "react";
import { Pressable, StyleSheet, Text, View } from "react-native";
import type { PluginTimelineItemProps } from "@getpaseo/plugin/client";
import { Icon } from "@getpaseo/plugin/client/ui";
import type { CardTone, RunThreadSnapshot } from "../shared/paseo-threads";
import { duration, hasHandoff, progress, roleLabel, stations, type Leg, type Progress } from "./run-progress";

type Colors = PluginTimelineItemProps<unknown>["theme"]["colors"];

export function toneColor(tone: CardTone, colors: Colors): string {
  switch (tone) {
    case "active": return colors.accent;
    case "warning": return colors.statusWarning;
    case "success": return colors.statusSuccess;
    case "danger": return colors.statusDanger;
    default: return colors.foregroundMuted;
  }
}

function RouteRow({ leg, colors, last }: { leg: Leg; colors: Colors; last: boolean }) {
  const [expanded, setExpanded] = useState<boolean>();
  const open = expanded ?? (leg.tone === "active" || leg.tone === "danger" || leg.tone === "warning");
  const tint = toneColor(leg.tone, colors);
  const muted = { color: colors.foregroundMuted };
  const symbols = { active: "●", warning: "!", success: "✓", danger: "×", muted: "·" };
  return (
    <View style={styles.row}>
      <View style={styles.spine}>
        <View style={[styles.node, { borderColor: tint, backgroundColor: colors.surface1 }]}>
          <Text style={[styles.bold, { color: tint }]}>{symbols[leg.tone]}</Text>
        </View>
        {!last && <View style={[styles.line, { backgroundColor: colors.border }]} />}
      </View>
      <View style={styles.flex}>
        <Pressable accessibilityRole="button" accessibilityState={{ expanded: open }}
          onPress={() => setExpanded(!open)} style={styles.control}>
          <View style={styles.flex}>
            <Text style={[styles.bold, { color: colors.foreground }]}>
              {leg.station}{leg.attempt > 1 ? " · " + leg.attempt : ""}
            </Text>
            <Text style={[styles.small, { color: tint }]}>{leg.outcome}</Text>
          </View>
          <Text style={[styles.time, muted]}>{duration(leg.start, leg.end)}</Text>
          <Icon name={open ? "ChevronUp" : "ChevronDown"} size={14} color={colors.foregroundMuted} />
        </Pressable>
        {open && <View style={[styles.steps, { backgroundColor: colors.surface0 }]}>
          {leg.steps.map((step, i) => <Text selectable key={i} style={[styles.small, muted]}>{step}</Text>)}
        </View>}
      </View>
    </View>
  );
}

function Route({ data, colors }: { data: Progress; colors: Colors }) {
  return <View>
    {data.route.map((leg, i) => <RouteRow key={leg.attempt + "-" + i + leg.station}
      leg={leg} colors={colors} last={i === data.route.length - 1 && !data.future.length} />)}
    {!data.route.length && <Text style={[styles.small, { color: colors.foregroundMuted }]}>No route recorded yet.</Text>}
    {data.future.map(station => <View key={station} style={styles.ghost}>
      <View style={[styles.node, { borderStyle: "dashed", borderColor: colors.border }]} />
      <Text style={[styles.small, { color: colors.foregroundMuted }]}>{station}</Text>
    </View>)}
  </View>;
}

function Lanes({ data, colors }: { data: Progress; colors: Colors }) {
  const { origin, end, bars } = data;
  if (origin == null || end == null || origin >= end || !bars.length) return null;
  const position = (t: number) => Math.max(0, Math.min(100, (t - origin) * 100 / (end - origin)));
  const muted = { color: colors.foregroundMuted };
  return <View style={{ marginBottom: 10 }}>
    <View style={styles.axis}>
      <Text style={[styles.time, muted]}>0s</Text>
      <Text style={[styles.time, muted]}>{duration(origin, (origin + end) / 2)}</Text>
      <Text style={[styles.time, muted]}>{data.live || data.waiting ? "Now" : data.elapsed}</Text>
    </View>
    {bars.map((bar, i) => {
      const prev = bars[i - 1];
      const color = toneColor(bar.tone, colors);
      const start = bar.start == null ? null : position(bar.start);
      const width = start == null || bar.end == null ? null : position(bar.end) - start;
      const elapsed = duration(bar.start, bar.end);
      const handoff = hasHandoff(prev, bar);
      return <View key={i} style={[styles.lane, prev && prev.attempt !== bar.attempt && { borderTopColor: colors.border, borderTopWidth: 1 }]} accessible
        accessibilityLabel={[bar.label, bar.detail, "Attempt " + bar.attempt, elapsed].join(", ")}>
        <View style={styles.laneName}>
          <Text numberOfLines={1} style={[styles.bold, { color: colors.foreground }]}>{bar.label}{bar.attempt > 1 ? " · " + bar.attempt : ""}</Text>
          <Text numberOfLines={1} style={[styles.small, muted]}>{bar.detail}</Text>
        </View>
        <View style={[styles.track, { backgroundColor: colors.surface0,
          borderRightColor: data.live || data.waiting ? colors.accent : colors.border }]}>
          <View style={[styles.tick, { backgroundColor: colors.border }]} />
          {start != null && handoff && <View style={[styles.connector, { left: `${start}%`, borderColor: colors.foregroundMuted }]} />}
          {start != null && width != null && width >= 0 &&
            <View style={[styles.bar, { left: `${start}%`, width: `${width}%`, backgroundColor: color }]} />}
          {width == null && <Text style={[styles.small, muted]}> —</Text>}
        </View>
      </View>;
    })}
  </View>;
}

export function RunProgress({ snapshot, colors, headline, tone, children }: {
  snapshot: RunThreadSnapshot; colors: Colors; headline: string; tone: CardTone; children: ReactNode;
}) {
  const [expanded, setExpanded] = useState(false);
  const [tab, setTab] = useState<"Route" | "Agents">("Route");
  const [now, setNow] = useState(Date.now);
  const data = progress(snapshot, now);
  const ticking = data.live || data.waiting;
  useEffect(() => {
    if (!ticking) return;
    setNow(Date.now());
    const id = setInterval(() => setNow(Date.now()), 1000);
    return () => clearInterval(id);
  }, [ticking]);

  const color = toneColor(tone, colors);
  const muted = { color: colors.foregroundMuted };
  const worker = data.active[0];
  const who = worker ? [roleLabel(worker.role), worker.model || worker.provider,
    data.active.length > 1 ? "+" + (data.active.length - 1) : null].filter(Boolean).join(" · ")
    : data.waiting ? "Waiting for your answer" : "Order Up";
  const stats = [
    ["Runtime", data.elapsed], ["Attempt", String(snapshot.attempt)],
    ["Checks", snapshot.checks_status || "—"], ["Review", snapshot.review_status || "—"],
    ["Handoffs", String(data.handoffs)],
  ];
  return <View style={{ gap: 10 }}>
    <View style={[styles.now, { backgroundColor: colors.surface0 }]}>
      <View style={[styles.avatar, { borderColor: color }]}>
        <Text style={[styles.bold, { color }]}>{worker ? roleLabel(worker.role)[0] : data.waiting ? "?" : "OU"}</Text>
      </View>
      <View style={styles.flex}>
        <Text numberOfLines={1} style={[styles.bold, { color }]}>{who}</Text>
        <Text selectable style={[styles.body, { color: colors.foreground }]}>{headline}</Text>
      </View>
      <Text style={[styles.time, muted]}>{data.timer}</Text>
    </View>
    <View style={{ flexDirection: "row", gap: 4 }}>
      {stations.map(station => {
        const visits = data.route.filter(leg => leg.station === station);
        const latest = visits.at(-1);
        const tint = latest ? toneColor(latest.tone, colors) : colors.border;
        return <View key={station} style={styles.flex}>
          <View style={{ height: 4, borderRadius: 2, backgroundColor: tint }} />
          <Text numberOfLines={1} adjustsFontSizeToFit style={[styles.segment, { color: latest ? tint : colors.foregroundMuted }]}>
            {station}{visits.length > 1 ? " ↻" + (visits.length - 1) : ""}
          </Text>
        </View>;
      })}
    </View>
    <View style={styles.controls}>
      {expanded && (["Route", "Agents"] as const).map(name =>
        <Pressable key={name} accessibilityRole="tab" accessibilityState={{ selected: tab === name }}
          onPress={() => setTab(name)} style={[styles.tab, tab === name && { backgroundColor: colors.surface2 }]}>
          <Text style={[styles.bold, { color: tab === name ? colors.foreground : colors.foregroundMuted }]}>{name}</Text>
        </Pressable>)}
      <Pressable accessibilityRole="button" accessibilityState={{ expanded }} onPress={() => setExpanded(!expanded)}
        style={[styles.control, { marginLeft: "auto" }]}>
        <Text style={[styles.small, muted]}>{expanded ? "Hide details" : "Details"}</Text>
        <Icon name={expanded ? "ChevronUp" : "ChevronDown"} color={colors.foregroundMuted} size={14} />
      </Pressable>
    </View>
    {expanded && (tab === "Route" ? <Route data={data} colors={colors} />
      : <View><Lanes data={data} colors={colors} />{children}</View>)}
    <View style={styles.stats}>
      {stats.map(([label, value]) => <View key={label}>
        <Text style={[styles.small, muted]}>{label}</Text>
        <Text style={[styles.bold, { color: value === "pass" ? colors.statusSuccess :
          value === "fail" || value === "changes" ? colors.statusDanger : colors.foreground }]}>{value}</Text>
      </View>)}
    </View>
  </View>;
}

const styles = StyleSheet.create({
  flex: { flex: 1, minWidth: 0 },
  row: { flexDirection: "row", gap: 10 },
  control: { minHeight: 44, flexDirection: "row", alignItems: "center", gap: 6, paddingVertical: 5 },
  controls: { flexDirection: "row", alignItems: "center", flexWrap: "wrap", gap: 4 },
  tab: { minHeight: 44, paddingHorizontal: 12, borderRadius: 8, justifyContent: "center" },
  small: { fontSize: 12, lineHeight: 17 },
  body: { fontSize: 14, lineHeight: 20 },
  bold: { fontSize: 13, lineHeight: 18, fontWeight: "600" },
  segment: { fontSize: 11, textAlign: "center", marginTop: 4 },
  time: { fontSize: 12, fontVariant: ["tabular-nums"] },
  now: { flexDirection: "row", alignItems: "center", gap: 9, borderRadius: 10, padding: 10 },
  avatar: { width: 30, height: 30, borderRadius: 15, borderWidth: 1, alignItems: "center", justifyContent: "center" },
  stats: { flexDirection: "row", flexWrap: "wrap", gap: 8, justifyContent: "space-between" },
  spine: { alignItems: "center", paddingTop: 10 },
  node: { width: 22, height: 22, borderRadius: 11, borderWidth: 1, alignItems: "center", justifyContent: "center" },
  line: { width: 1, flex: 1, marginBottom: -10 },
  steps: { borderRadius: 8, padding: 9, marginBottom: 6, gap: 5 },
  ghost: { flexDirection: "row", alignItems: "center", gap: 10, minHeight: 34 },
  axis: { marginLeft: 94, flexDirection: "row", justifyContent: "space-between" },
  lane: { height: 46, flexDirection: "row", alignItems: "center" },
  laneName: { width: 94, paddingRight: 8 },
  track: { flex: 1, height: 36, justifyContent: "center", borderRightWidth: 2 },
  tick: { width: 1, height: "100%", position: "absolute", left: "50%" },
  connector: { position: "absolute", height: 46, bottom: 18, borderLeftWidth: 1, borderStyle: "dashed" },
  bar: { position: "absolute", minWidth: 2, height: 15, borderRadius: 4 },
});
