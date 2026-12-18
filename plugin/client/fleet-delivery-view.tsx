import { useState } from "react";
import { Pressable, Text, TextInput, View } from "react-native";
import { useQuery } from "@tanstack/react-query";
import { useRpc, type PluginScreenProps } from "@getpaseo/plugin/client";
import {
  orderUpFleetDelivery, safeFleetPrUrl,
  type FleetDelivery, type FleetDeliveryItem, type FleetDeliveryKind, type FleetDeliveryQuery,
} from "../shared/fleet";
import {
  DELIVERY_PRESETS, deliveryDates, deliveryEvidence, deliveryPage, deliveryScopeAvailable, deliveryWindow,
  type DeliveryDates, type DeliveryFilters, type DeliveryPeriod,
} from "./fleet-delivery";
import { fleetStageLabel, type FleetDay } from "./fleet-today";

type Colors = PluginScreenProps["theme"]["colors"];
type Props = {
  c: Colors;
  compact: boolean;
  hostId: string;
  day: FleetDay;
  openUrl: (url: string) => void;
};
type Selection = { filters: DeliveryFilters; kind: FleetDeliveryKind | "all" };
const PAGE_SIZE = 20;
const row = { flexDirection: "row", flexWrap: "wrap", alignItems: "center", gap: 8 } as const;
const metrics = [
  ["merged", "Merged", "Distinct pull requests"],
  ["deployed", "Deployed", "Verified rollouts"],
  ["completed", "Completed", "Runs that reached done"],
  ["attention", "Needs attention", "Current · any date"],
] as const;

function Button({ c, label, press, selected, disabled = false }: {
  c: Colors; label: string; press: () => void; selected?: boolean; disabled?: boolean;
}) {
  return (
    <Pressable accessibilityRole="button" accessibilityState={{ selected, disabled }} disabled={disabled}
      onPress={press} style={({ pressed }) => ({
        minHeight: 44, minWidth: 44, maxWidth: "100%", justifyContent: "center", paddingHorizontal: 12,
        backgroundColor: selected ? c.surface2 : c.surface1, borderRadius: 8,
        borderWidth: 1, borderColor: selected ? c.accent : c.border, opacity: disabled ? 0.52 : pressed ? 0.72 : 1,
      })}>
      <Text style={{ color: selected ? c.foreground : c.accent, fontSize: 13, fontWeight: "600" }}>{label}</Text>
    </Pressable>
  );
}

function DateFields({ c, day, dates, apply, cancel }: Pick<Props, "c" | "day"> & {
  dates: DeliveryDates; apply: (dates: DeliveryDates) => void; cancel: () => void;
}) {
  const [draft, setDraft] = useState(dates);
  const result = deliveryWindow(draft, day);
  return (
    <View style={{ gap: 6 }}>
      <View style={{ ...row, alignItems: "flex-end" }}>
        {(["start", "end"] as const).map(key => {
          const label = key === "start" ? "From" : "Through";
          return (
            <View key={key} style={{ gap: 4 }}>
              <Text style={{ color: c.foregroundMuted, fontSize: 12 }}>{label}</Text>
              <TextInput accessibilityLabel={`${label} date, YYYY-MM-DD`} placeholder="YYYY-MM-DD"
                placeholderTextColor={c.foregroundMuted} autoCorrect={false} maxLength={10}
                value={draft[key]} onChangeText={value => setDraft({ ...draft, [key]: value })}
                style={{ color: c.foreground, borderWidth: 1, borderColor: c.border, borderRadius: 8,
                  fontSize: 14, padding: 9, minHeight: 44, minWidth: 122 }} />
            </View>
          );
        })}
        <Button c={c} label="Apply dates" disabled={typeof result === "string"} press={() => apply(draft)} />
        <Button c={c} label="Cancel" press={cancel} />
      </View>
      {typeof result === "string" && <Text accessibilityRole="alert" style={{ color: c.statusWarning, fontSize: 13 }}>{result}</Text>}
    </View>
  );
}

const scopes = [
  ["repo", "Repository", "repositories"], ["project", "Project", "projects"], ["team", "Team", "teams"],
] as const;

function Filters({ c, data, filters, set }: {
  c: Colors; data: FleetDelivery; filters: DeliveryFilters; set: (filters: DeliveryFilters) => void;
}) {
  const [active, setActive] = useState<keyof DeliveryFilters>();
  const [search, setSearch] = useState("");
  const scope = scopes.find(([key]) => key === active);
  const values = scope ? data[scope[2]] : [];
  const options = values.filter(value => value.toLowerCase().includes(search.trim().toLowerCase()));
  function choose(next: DeliveryFilters) {
    setActive(undefined);
    setSearch("");
    set(next);
  }
  return (
    <View style={{ gap: 8 }}>
      <View style={row}>
        {scopes.map(([key, label]) => (
          <Button key={key} c={c} selected={active === key || !!filters[key]}
            label={`${label} · ${filters[key] || "All"} ${active === key ? "▴" : "▾"}`}
            press={() => { setSearch(""); setActive(active === key ? undefined : key); }} />
        ))}
        {Object.values(filters).some(Boolean) && <Button c={c} label="Clear filters" press={() => choose({})} />}
      </View>
      {scope && active && (
        <View style={row}>
          {values.length > 10 && <TextInput accessibilityLabel={`Filter ${scope[2]}`} placeholder={`Find ${scope[2]}`}
            autoCorrect={false} autoCapitalize="none" placeholderTextColor={c.foregroundMuted}
            value={search} onChangeText={setSearch} style={{
              color: c.foreground, borderColor: c.border, borderWidth: 1, padding: 10, borderRadius: 8, width: "100%",
            }} />}
          <Button c={c} label={`All ${scope[2]}`} selected={!filters[active]} press={() => choose({ ...filters, [active]: undefined })} />
          {options.map(value => <Button c={c} key={value} label={value} selected={filters[active] === value}
            press={() => choose({ ...filters, [active]: value })} />)}
          {!options.length && <Text style={{ color: c.foregroundMuted, fontSize: 13 }}>No matching {scope[2]}.</Text>}
        </View>
      )}
    </View>
  );
}

function Evidence({ c, item, openUrl }: Pick<Props, "c" | "openUrl"> & { item: FleetDeliveryItem }) {
  const { label, headline, details } = deliveryEvidence(item);
  const url = safeFleetPrUrl(item.pr_url);
  const tone = item.reason === "failed" ? c.statusDanger : item.kind === "attention" ? c.statusWarning : c.statusSuccess;
  return (
    <View style={{ borderTopWidth: 1, borderTopColor: c.border, padding: 12, gap: 4 }}>
      <View style={row}>
        <Text style={{ color: tone, fontWeight: "700", fontSize: 12 }}>{label}</Text>
        <Text style={{ color: c.foregroundMuted, fontSize: 12 }}>
          {item.kind === "attention" ? "Updated " : ""}{new Date(item.at).toLocaleString()}
        </Text>
        {url && <Pressable accessibilityRole="link" accessibilityLabel={`Open PR for ${headline}`}
          onPress={() => openUrl(url)} hitSlop={8}
          style={({ pressed }) => ({ minHeight: 44, minWidth: 44, justifyContent: "center", paddingHorizontal: 4, opacity: pressed ? 0.65 : 1 })}>
          <Text style={{ color: c.accent, fontSize: 13, fontWeight: "700" }}>PR {url.match(/\/pull\/(\d+)/)?.[1]} ↗</Text>
        </Pressable>}
      </View>
      <Text selectable style={{ color: c.foreground, fontSize: 14, fontWeight: "600" }}>{headline}</Text>
      <Text style={{ color: c.foregroundMuted, fontSize: 12.5 }}>
        {[headline !== item.repository && item.repository, item.target_id, item.source, item.team,
          item.kind === "attention" && item.stage && fleetStageLabel(item.stage)].filter(Boolean).join(" · ")}
      </Text>
      {!!details && <Text selectable style={{ color: c.foregroundMuted, fontSize: 12 }}>{details}</Text>}
    </View>
  );
}

export function FleetDeliveryView(props: Props) {
  const { day, c } = props;
  const [period, setPeriod] = useState<DeliveryPeriod>(30);
  const [editing, setEditing] = useState(false);
  const [selection, setSelection] = useState<Selection>({ filters: {}, kind: "all" });
  const dates = deliveryDates(period, day);
  const range = deliveryWindow(dates, day);
  function apply(value: DeliveryPeriod) {
    setPeriod(value);
    setEditing(false);
  }
  return (
    <View style={{ gap: 12 }}>
      <View style={{ ...row, justifyContent: "space-between" }}>
        <Text accessibilityRole="header" style={{ color: c.foreground, fontSize: 19, fontWeight: "800" }}>Delivery</Text>
        <View style={row}>
          {DELIVERY_PRESETS.map(days => <Button c={c} key={days} label={`${days} days`}
            selected={!editing && period === days} press={() => apply(days)} />)}
          <Button c={c} label="Custom" selected={editing || typeof period === "object"} press={() => setEditing(true)} />
        </View>
      </View>
      {editing && <DateFields c={c} day={day} dates={dates} apply={apply} cancel={() => setEditing(false)} />}
      <Text style={{ color: c.foregroundMuted, fontSize: 13 }}>{dates.start} through {dates.end} · {day.zone}</Text>
      {typeof range === "string" ? <Text accessibilityRole="alert" style={{ color: c.statusWarning }}>{range}</Text>
        : <Results key={range.from + range.until} {...props} range={range} selection={selection} change={setSelection} />}
    </View>
  );
}

// Remount for each date range (including midnight) to restart paging while
// preserving the viewer's category and filters.
function Results({ hostId, c, compact, openUrl, range, selection, change }: Props & {
  range: Pick<FleetDeliveryQuery, "from" | "until">; selection: Selection; change: (next: Selection) => void;
}) {
  const { filters, kind } = selection;
  const read = useRpc(orderUpFleetDelivery);
  const [offset, setOffset] = useState(0);
  const input: FleetDeliveryQuery = { ...range, ...filters, kind, offset, limit: PAGE_SIZE };
  const result = useQuery({
    queryKey: ["order-up.fleet.delivery", hostId, input],
    queryFn: () => read(input),
    gcTime: 0,
    retry: false,
    refetchInterval: 30_000,
  });
  function show(next: Selection["kind"], scope = filters) {
    change({ kind: next, filters: scope });
    setOffset(0);
  }
  // React Query retains the previous response on refresh failure, even when
  // access has been withdrawn. Hide counts, rows and options together.
  const data = result.data;
  const unavailable = result.isError || result.isPaused;
  if (unavailable || (data && !deliveryScopeAvailable(data, filters))) {
    return (
      <View style={row}>
        <Text accessibilityRole="alert" style={{ color: c.statusWarning, fontSize: 13 }}>
          {unavailable ? "Delivery unavailable. Check your connection and access."
            : "A selected filter is no longer available. Clear filters to see current data."}
        </Text>
        <Button c={c} label="Retry" press={() => void result.refetch()} />
        <Button c={c} label="Clear filters" press={() => show("all", {})} />
      </View>
    );
  }
  if (!data) return <Text style={{ color: c.foregroundMuted }}>Loading delivery…</Text>;
  const { previous, next, label } = deliveryPage(offset, PAGE_SIZE, data.total);
  const heading = kind === "all" ? "All delivery events" : kind === "attention" ? "Needs attention now"
    : metrics.find(([key]) => key === kind)?.[1];
  return (
    <View style={{ gap: 12 }}>
      <View style={row}>
        <Text style={{ color: c.foregroundMuted, fontSize: 12 }}>Observed {new Date(data.observed_at).toLocaleString()}</Text>
        <Button c={c} label={result.isFetching ? "Refreshing…" : "Refresh"} disabled={result.isFetching} press={() => void result.refetch()} />
      </View>
      <Filters c={c} data={data} filters={filters} set={values => show(kind, values)} />
      {data.partial && <Text accessibilityRole="alert" style={{ color: c.statusWarning, fontSize: 13 }}>
        Partial data · Some sources may be stale or unavailable, or access may limit freshness checks.
      </Text>}
      <View style={{ flexDirection: "row", flexWrap: "wrap", gap: 8 }}>
        {metrics.map(([key, name, explanation]) => {
          const selected = key === kind;
          const tone = key === "attention" && data.counts[key] ? c.statusWarning : c.foreground;
          return (
            <Pressable key={key} accessibilityRole="button" accessibilityState={{ selected }}
              onPress={() => show(selected ? "all" : key)} style={({ pressed }) => ({
                flexGrow: 1, flexBasis: compact ? "46%" : 145, borderWidth: 1, borderRadius: 10,
                backgroundColor: selected ? c.surface2 : c.surface1, borderColor: selected ? c.accent : c.border,
                padding: 11, gap: 3, opacity: pressed ? 0.72 : 1,
              })}>
              <Text style={{ color: selected ? c.accent : tone, fontSize: 13, fontWeight: "700" }}>{name}</Text>
              <Text style={{ color: tone, fontSize: 23, fontWeight: "800", fontVariant: ["tabular-nums"] }}>{data.counts[key]}</Text>
              <Text style={{ color: c.foregroundMuted, fontSize: 12 }}>{explanation}</Text>
            </Pressable>
          );
        })}
      </View>
      <Text style={{ color: c.foregroundMuted, fontSize: 12.5 }}>
        History covers retained events in your authorized repositories. A change can count in multiple categories.
        {" "}Select a count to see its evidence.
      </Text>
      <View style={{ backgroundColor: c.surface1, borderWidth: 1, borderColor: c.border, borderRadius: 10 }}>
        <View style={{ ...row, padding: 12, justifyContent: "space-between" }}>
          <Text accessibilityRole="header" style={{ color: c.foreground, fontSize: 15, fontWeight: "700" }}>
            {heading}{label && ` · ${label}`}
          </Text>
          {kind !== "all" && <Button c={c} label="All delivery events" press={() => show("all")} />}
        </View>
        {kind === "attention" && <Text style={{ color: c.foregroundMuted, fontSize: 13, paddingHorizontal: 12, paddingBottom: 10 }}>
          Failed runs, pending decisions and active runs created at least 24 hours ago, regardless of the selected dates.
        </Text>}
        {data.items.map((item, index) => <Evidence key={`${item.kind}:${item.at}:${item.pr_url ?? item.target_id ?? index}`} c={c} item={item} openUrl={openUrl} />)}
        {!data.items.length && <Text style={{ color: c.foregroundMuted, fontSize: 13, padding: 12 }}>
          {offset ? "This page is now empty." : data.partial ? "No matches in the available data."
            : kind === "attention" ? "No runs need attention for these filters." : "No matching events for these dates and filters."}
        </Text>}
        {(previous !== null || next !== null) && <View style={{ ...row, justifyContent: "space-between", padding: 12 }}>
          <Button c={c} label="Previous" disabled={previous === null} press={() => setOffset(previous ?? 0)} />
          <Text style={{ color: c.foregroundMuted, fontSize: 13 }}>{label}</Text>
          <Button c={c} label="Next" disabled={next === null} press={() => setOffset(next ?? 0)} />
        </View>}
      </View>
    </View>
  );
}
