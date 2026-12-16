import type { FleetDigestItem, FleetSnapshot } from "../shared/fleet";
import { runStageLabel } from "./board-view";

export function fleetStageLabel(stage: string) {
  return stage === "cancelled" || stage === "canceled" ? "Cancelled" : runStageLabel(stage);
}

// Construct each midnight in local time. A calendar day may span 23 or 25 hours.
export function fleetDay(now = new Date()) {
  const year = now.getFullYear();
  const month = now.getMonth();
  const day = now.getDate();
  return {
    start: new Date(year, month, day).getTime(),
    end: new Date(year, month, day + 1).getTime(),
    label: now.toLocaleDateString([], { weekday: "short", month: "short", day: "numeric" }),
    zone: Intl.DateTimeFormat().resolvedOptions().timeZone,
  };
}

export type FleetDay = ReturnType<typeof fleetDay>;

export function fleetRunKey(item: FleetDigestItem): string {
  return JSON.stringify([item.source, item.run_id]);
}

export function fleetChangeTime(item: FleetDigestItem): number {
  const updated = Date.parse(item.updated);
  return Number.isFinite(updated) ? updated : Date.parse(item.created);
}

export function fleetToday(items: readonly FleetDigestItem[], day: FleetDay, search = "") {
  const withinDay = (ms: number) => ms >= day.start && ms < day.end;
  const latest = new Map<string, FleetDigestItem>();
  for (const item of items) {
    const key = fleetRunKey(item);
    const previous = latest.get(key);
    if (!previous || !Number.isFinite(fleetChangeTime(previous)) ||
        fleetChangeTime(item) > fleetChangeTime(previous)) {
      latest.set(key, item);
    }
  }

  const groups: Record<"active" | "decisions" | "other", FleetDigestItem[]> = {
    active: [], decisions: [], other: [],
  };
  const needle = search.trim().toLowerCase();
  let total = 0;
  let matched = 0;
  for (const item of latest.values()) {
    if (!item.active && !item.needs_you &&
        !withinDay(Date.parse(item.created)) && !withinDay(Date.parse(item.updated))) continue;
    total++;
    if (needle && ![item.source, item.repository, item.identifier, item.title, item.stage, fleetStageLabel(item.stage)]
      .some(value => value?.toLowerCase().includes(needle))) continue;
    matched++;
    const group = item.needs_you ? "decisions" : item.active ? "active" : "other";
    groups[group].push(item);
  }

  for (const rows of Object.values(groups)) {
    rows.sort((a, b) => {
      const aTime = fleetChangeTime(a);
      const bTime = fleetChangeTime(b);
      return (Number.isFinite(bTime) ? bTime : -Infinity) - (Number.isFinite(aTime) ? aTime : -Infinity)
        || a.source.localeCompare(b.source) || a.run_id.localeCompare(b.run_id);
    });
  }
  return { groups, total, matched };
}

export function fleetCoverage(snapshot: FleetSnapshot, day: FleetDay) {
  const { digest, replicas } = snapshot;
  if (!snapshot.reachable || !digest) return "offline";
  const reported = new Set(replicas.map(replica => replica.dev_id));
  if (replicas.some(replica => replica.health !== "healthy")
      || digest.sources.some(source => !reported.has(source))
      || digest.items.filter(item => item.active).length < digest.active_count
      || digest.items.filter(item => item.needs_you).length < digest.needs_you_count
      || digest.items.length < digest.window_summary.total_in_window
      || Date.parse(digest.observed_at) - digest.window_hours * 3_600_000 > day.start) {
    return "partial";
  }
  return "available";
}
