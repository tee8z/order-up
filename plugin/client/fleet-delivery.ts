import type { FleetDelivery, FleetDeliveryItem, FleetDeliveryQuery } from "../shared/fleet";
import type { FleetDay } from "./fleet-today";

export const DELIVERY_PRESETS = [7, 30, 90] as const;
export type DeliveryDates = { start: string; end: string };
export type DeliveryPeriod = typeof DELIVERY_PRESETS[number] | DeliveryDates;
export type DeliveryFilters = Pick<FleetDeliveryQuery, "repo" | "project" | "team">;

function localDate(date: Date) {
  return [date.getFullYear(), String(date.getMonth() + 1).padStart(2, "0"),
    String(date.getDate()).padStart(2, "0")].join("-");
}

export function deliveryDates(period: DeliveryPeriod, day: FleetDay): DeliveryDates {
  if (typeof period !== "number") return period;
  const today = new Date(day.start);
  const first = new Date(today.getFullYear(), today.getMonth(), today.getDate() - period + 1);
  return { start: localDate(first), end: localDate(today) };
}

function parseDate(value: string) {
  if (!/^\d{4}-\d{2}-\d{2}$/.test(value)) return null;
  const [year, month, date] = value.split("-").map(Number);
  const midnight = new Date(year, month - 1, date);
  return localDate(midnight) === value ? midnight : null;
}

// The fields include both dates. Construct the next midnight in local time
// before converting to UTC so spring and autumn clock changes stay in range.
export function deliveryWindow({ start, end }: DeliveryDates, day: FleetDay) {
  const first = parseDate(start);
  const last = parseDate(end);
  if (!first || !last) return "Enter valid dates in YYYY-MM-DD format.";
  if (last < first) return "End date must be on or after the start date.";
  if (last.getTime() > day.start) return "Choose dates through today.";
  const until = new Date(last.getFullYear(), last.getMonth(), last.getDate() + 1);
  const limit = new Date(first.getFullYear(), first.getMonth(), first.getDate() + 366);
  if (until > limit || until.getTime() - first.getTime() > (366 * 24 + 1) * 3_600_000) {
    return "Choose up to 366 days.";
  }
  return { from: first.toISOString(), until: until.toISOString() };
}

// A background refresh can narrow the visible scope without failing outright.
// Never echo an obsolete selection back into a filter label.
export function deliveryScopeAvailable(data: FleetDelivery, filters: DeliveryFilters) {
  return (!filters.repo || data.repositories.includes(filters.repo))
    && (!filters.team || data.teams.includes(filters.team))
    && (!filters.project || data.projects.includes(filters.project));
}

export function deliveryPage(offset: number, size: number, total: number) {
  const last = Math.max(0, Math.ceil(total / size) - 1) * size;
  return {
    previous: offset ? Math.min(last, offset - size) : null,
    next: offset < last ? offset + size : null,
    label: offset < total ? `${offset + 1}–${Math.min(offset + size, total)} of ${total}` : null,
  };
}

export function deliveryEvidence(item: FleetDeliveryItem) {
  const reason = { failed: "Failed", decision: "Needs a decision", aging: "Run age 24h+" };
  const label = item.kind === "attention" ? (item.reason ? reason[item.reason] : "Needs attention")
    : item.kind === "merged" ? "Merged" : item.kind === "completed" ? "Completed" : "Deployed";
  const headline = [item.identifier, item.title].filter(Boolean).join(" · ")
    || item.environment || item.repository;
  const details = [
    item.environment && item.environment !== headline && item.environment,
    item.revision && `Revision ${item.revision}`,
    item.run_id && `Run ${item.run_id}`,
  ].filter(Boolean).join(" · ");
  return { label, headline, details };
}
