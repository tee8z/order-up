import { useMemo, useState } from "react";
import { Pressable, Text, TextInput, View } from "react-native";
import type { PluginScreenProps } from "@getpaseo/plugin/client";
import { safeFleetPrUrl, type FleetDigestItem } from "../shared/fleet";
import { fleetChangeTime, fleetRunKey, fleetStageLabel, fleetToday, type FleetDay } from "./fleet-today";
import { HEAT_LAMP_TINT } from "./pass-ui";

type Colors = PluginScreenProps["theme"]["colors"];
type TodayProps = {
  c: Colors;
  items: FleetDigestItem[];
  day: FleetDay;
  openUrl: (url: string) => void;
};

const categories = [
  ["decisions", "Needs you"],
  ["active", "Active"],
  ["other", "Other activity today"],
] as const;
type Category = typeof categories[number][0];
const PREVIEW_COUNT = 20;

function changeLabel(item: FleetDigestItem, day: FleetDay) {
  const time = fleetChangeTime(item);
  if (!Number.isFinite(time)) return "Time unavailable";
  const date = new Date(time);
  const clock = date.toLocaleTimeString([], { hour: "2-digit", minute: "2-digit" });
  if (time >= day.start && time < day.end) return clock;
  return date.toLocaleDateString([], { month: "short", day: "numeric", year: "numeric" }) + " · " + clock;
}

function stageTone(item: FleetDigestItem, c: Colors) {
  if (item.needs_you) return c.statusWarning;
  if (item.stage === "failed") return c.statusDanger;
  if (item.stage === "merged" || item.stage === "done") return c.statusSuccess;
  if (item.active || item.stage === "pr_open") return c.accent;
  return c.foregroundMuted;
}

function RunGroup({ c, items, day, openUrl, label }: TodayProps & { label: string }) {
  const [expanded, setExpanded] = useState(false);
  if (!items.length) return null;

  return (
    <View style={{ marginBottom: 16 }}>
      <Text accessibilityRole="header" style={{ color: c.foreground, fontSize: 14, fontWeight: "700", marginBottom: 6 }}>
        {label} · {items.length}
      </Text>
      <View style={{ backgroundColor: c.surface1, borderRadius: 10, borderWidth: 1, borderColor: c.border, overflow: "hidden" }}>
        {(expanded ? items : items.slice(0, PREVIEW_COUNT)).map((item, index) => {
          const url = safeFleetPrUrl(item.pr_url);
          return (
            <View key={fleetRunKey(item)} style={{
              paddingHorizontal: 12, paddingVertical: 10,
              borderTopWidth: index ? 1 : 0, borderTopColor: c.surface2,
              backgroundColor: item.needs_you ? HEAT_LAMP_TINT : "transparent",
            }}>
              <View style={{ flexDirection: "row", flexWrap: "wrap", justifyContent: "space-between", alignItems: "center" }}>
                <Text style={{ color: c.foreground, fontSize: 13.5, fontWeight: "600", flexShrink: 1, marginRight: 8 }}>
                  {item.identifier ? `${item.identifier} · ` : ""}{item.title || item.run_id}
                </Text>
                <Text style={{ color: stageTone(item, c), fontSize: 12, fontWeight: "700" }}>
                  {fleetStageLabel(item.stage)}
                </Text>
              </View>
              <View style={{ flexDirection: "row", flexWrap: "wrap", alignItems: "center", marginTop: 4 }}>
                <Text style={{ color: c.foregroundMuted, fontSize: 12, flexShrink: 1 }}>
                  <Text style={{ fontWeight: "600" }}>{item.source}</Text>
                  {" · "}{item.repository || "Repository unavailable"} · {changeLabel(item, day)}
                </Text>
                {url && (
                  <Pressable accessibilityRole="link" accessibilityLabel={`Open PR for ${item.title}`}
                    onPress={() => openUrl(url)} hitSlop={8}
                    style={({ pressed }) => ({ marginLeft: 6, minHeight: 44, minWidth: 44, justifyContent: "center", paddingHorizontal: 6, opacity: pressed ? 0.65 : 1 })}>
                    <Text style={{ color: c.accent, fontSize: 12, fontWeight: "600" }}>PR ↗</Text>
                  </Pressable>
                )}
              </View>
            </View>
          );
        })}
        {items.length > PREVIEW_COUNT && (
          <Pressable accessibilityRole="button" accessibilityState={{ expanded }}
            onPress={() => setExpanded(!expanded)}
            style={({ pressed }) => ({ minHeight: 44, justifyContent: "center", paddingHorizontal: 12, paddingVertical: 10, borderTopWidth: 1, borderTopColor: c.border, opacity: pressed ? 0.72 : 1 })}>
            <Text style={{ color: c.accent, fontSize: 12.5, fontWeight: "600" }}>
              {expanded ? "Show fewer" : `Show all ${items.length} · ${label}`}
            </Text>
          </Pressable>
        )}
      </View>
    </View>
  );
}

export function FleetToday({ c, items, day, openUrl, partial }: TodayProps & { partial: boolean }) {
  const [search, setSearch] = useState("");
  const [category, setCategory] = useState<Category | null>(null);
  const { groups, total, matched } = useMemo(() => fleetToday(items, day, search), [items, day, search]);
  const shown = category ? groups[category].length : matched;
  const filters = [["all", "All runs"], ...categories] as const;
  return (
    <View>
      {total > 0 && (
        <>
          <View style={{ flexDirection: "row", alignItems: "center", marginBottom: 10 }}>
            <TextInput accessibilityLabel="Filter fleet activity" placeholder="Developer, repository, issue, title or stage"
              placeholderTextColor={c.foregroundMuted} autoCapitalize="none" autoCorrect={false}
              value={search} onChangeText={setSearch} style={{
                flex: 1, minHeight: 44, color: c.foreground, fontSize: 13, backgroundColor: c.surface1,
                borderWidth: 1, borderColor: c.border, borderRadius: 8, paddingHorizontal: 10, paddingVertical: 8,
              }} />
            {(search || category) ? (
              <Pressable accessibilityRole="button" onPress={() => { setSearch(""); setCategory(null); }}
                style={({ pressed }) => ({ minHeight: 44, justifyContent: "center", paddingHorizontal: 10, opacity: pressed ? 0.65 : 1 })}>
                <Text style={{ color: c.accent, fontSize: 12, fontWeight: "600" }}>Clear filters</Text>
              </Pressable>
            ) : null}
          </View>
          <View style={{ flexDirection: "row", flexWrap: "wrap", marginBottom: 8 }}>
            {filters.map(([key, label]) => {
              const selected = key === (category ?? "all");
              const count = key === "all" ? matched : groups[key].length;
              return (
                <Pressable key={key} accessibilityRole="button" accessibilityState={{ selected }}
                  onPress={() => setCategory(key === "all" ? null : key)}
                  style={({ pressed }) => ({
                    minHeight: 44, justifyContent: "center",
                    paddingHorizontal: 12, paddingVertical: 8, marginRight: 6, marginBottom: 6, borderRadius: 8,
                    borderWidth: 1, borderColor: selected ? c.accent : c.border, backgroundColor: selected ? c.surface2 : c.surface1,
                    opacity: pressed ? 0.72 : 1,
                  })}>
                  <Text style={{ color: selected ? c.foreground : c.foregroundMuted, fontSize: 12, fontWeight: "600", fontVariant: ["tabular-nums"] }}>
                    {label} · {count}
                  </Text>
                </Pressable>
              );
            })}
          </View>
        </>
      )}
      {!shown && (
        <Text style={{ color: c.foregroundMuted, fontSize: 13, marginBottom: 16 }}>
          {total ? "No runs match these filters." : partial ? "No runs in the available data."
            : "No active runs, outstanding decisions or changes today in your authorized repositories."}
        </Text>
      )}
      {categories.map(([key, label]) => (!category || category === key) && (
        <RunGroup key={key} label={label} items={groups[key]} c={c} day={day} openUrl={openUrl} />
      ))}
    </View>
  );
}
