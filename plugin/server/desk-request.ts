import type { OrderChange } from "../shared/orders";

// Who acts when a person changes an order from a Paseo app. The plugin exposes these
// changes to every app connected to this host's daemon. On this single-owner host a
// connected app is the owner's own device, so every change is recorded as the owner's.
// The client never names the actor: its requests carry no actor field (the schema is
// strict), and this is the only place one is set.
export const ACTOR = "owner";

// A station id from the name a person typed: lower case words joined by hyphens, as kind
// files name stations. The desk gives it a number when the order already used it.
export function stationId(name:string):string {
  const words = name.toLowerCase().normalize("NFKD").replace(/[^a-z0-9]+/g, "-").replace(/^[^a-z]+/, "")
    .slice(0, 32).replace(/-+$/, "");
  return words || "station";
}

// The order desk's request (factory/order_desk.py) for one change. A split and its retry
// are run in the background by the server, not here.
export function deskRequest(input:Exclude<OrderChange, {action:"retry_split"}>):Record<string, unknown> {
  const common = {actor:ACTOR, order_id:input.orderId, expected_rev:input.expectedRev, reason:input.reason};
  switch (input.action) {
    case "record": {
      const payload:Record<string, unknown> = {};
      if (input.options !== undefined || input.choice !== undefined) {
        payload.options = input.options ?? [];
        payload.choice = input.choice ?? null;
      }
      if (input.evidence?.trim()) payload.evidence = input.evidence.trim();
      return {action:"record", ...common, station:input.station, payload};
    }
    case "add": {
      const id = stationId(input.name);
      return {action:"amend", ...common, amendment:"add", after:input.after,
        station:{id, name:input.name.trim(), type:input.type, needs:[], produces:[id], decider:input.decider}};
    }
    case "skip":
    case "reorder":
      return {action:"amend", ...common, amendment:input.action, stations:input.stations};
    case "change_kind":
      return {action:"amend", ...common, amendment:"change_kind", kind:input.kind};
    case "split":
      return {action:"amend", ...common, amendment:"split", kind:input.kind, title:input.title.trim(),
        ...(input.description?.trim() ? {description:input.description.trim()} : {})};
    case "abandon_split":
      return {action:"amend", ...common, amendment:"abandon_split"};
    case "accept_version":
    case "decline_version":
      return {action:"amend", ...common, amendment:input.action, version:input.version};
  }
}
