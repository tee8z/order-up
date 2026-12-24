// What the flow map says about each station and ticket, kept apart from the rendering so
// it can be read and tested on its own. Nothing here imports the SDK.
//
// The map follows a value stream map: stations in route order, the queue in front of
// each, and an andon signal on the station where a problem is. Every signal is a symbol
// and a word as well as a colour, so it reads without colour.

type RetryInfo = {attempt:number; attempts?:number; fixRound?:number; canRetry?:boolean; attemptLabel?:string};

// Older controllers only supplied attempt counts.
export function retryAllowed(run:RetryInfo):boolean {
  return run.canRetry ?? (run.attempt < (run.attempts ?? 3));
}

export function isRefired(run:{attempt?:number; fixRound?:number}):boolean {
  return (run.fixRound ?? 0) > 0 || (run.attempt ?? 1) > 1;
}

export function attemptLabel(run:RetryInfo):string {
  if (run.fixRound) return "fix round " + run.fixRound + "/3";
  return "attempt " + (run.attemptLabel ?? (run.attempt + "/" + (run.attempts ?? 3)));
}

export type TicketState = "moving"|"waiting"|"decision"|"stopped"|"stopping"|"done"|"cancelled"|"closed";
// A state is any word: one this plugin does not know reads as unknown, not as an error.
export type Ticket = {runId:string; issueRef:string|null; title:string; state:string;
  waiting:boolean; fixRound?:number; attempt:number; attempts:number; since:string|null; started:string|null;
  failedCheck:string|null; placed:boolean; summary:string; offRoute?:unknown};
export type Station = {id:string; label:string; tickets:readonly Ticket[]};
export type Tone = "attention"|"accent"|"muted";
export type Signal = {symbol:string; word:string; tone:Tone};

const STATE_SIGNALS:Record<TicketState, Signal> = {
  stopped:{symbol:"■", word:"Stopped", tone:"attention"},
  decision:{symbol:"!", word:"Your call", tone:"attention"},
  stopping:{symbol:"◼", word:"Stopping", tone:"muted"},
  moving:{symbol:"▶", word:"Moving", tone:"accent"},
  waiting:{symbol:"▽", word:"Waiting", tone:"muted"},
  done:{symbol:"✓", word:"Done", tone:"muted"},
  cancelled:{symbol:"◻", word:"Cancelled", tone:"muted"},
  closed:{symbol:"◻", word:"Closed", tone:"muted"},
};

// The order a station's signal is chosen in: a stopped line outranks a decision, which
// outranks work that is moving. A station with nothing at it is idle, not healthy.
const PRIORITY:readonly TicketState[] = ["stopped", "decision", "stopping", "moving", "waiting", "done", "cancelled", "closed"];

export function ticketSignal(ticket:{state:string}):Signal {
  return STATE_SIGNALS[ticket.state as TicketState] ?? {symbol:"?", word:"Unknown", tone:"muted"};
}

export function stationSignal(station:{tickets:readonly {state:string; offRoute?:unknown}[]}):Signal {
  // A ticket drawn here whose order is at a station this route lacks is not waiting
  // here: its own line says where it is, and the station's signal does not take it.
  const here = station.tickets.filter(ticket => !ticket.offRoute);
  for (const state of PRIORITY) {
    if (here.some(ticket => ticket.state === state)) return STATE_SIGNALS[state];
  }
  // Tickets in states this plugin does not know: the station is not idle, its state is unknown.
  if (here.length) return {symbol:"?", word:"Unknown", tone:"muted"};
  const away = station.tickets.length - here.length;
  if (away) return {symbol:"↳", word:away + " off this route", tone:"muted"};
  return {symbol:"·", word:"Idle", tone:"muted"};
}

// Age in coarse units. Stages last minutes to days, so seconds would be false precision.
export function age(from:string|null|undefined, now:number):string|null {
  if (!from || !Number.isFinite(now)) return null;
  const at = Date.parse(from);
  if (!Number.isFinite(at)) return null;
  const minutes = Math.floor((now - at) / 60000);
  if (minutes < 1) return "<1m";
  if (minutes < 60) return minutes + "m";
  const hours = Math.floor(minutes / 60);
  if (hours < 48) return hours + "h";
  return Math.floor(hours / 24) + "d";
}

// Oldest active dwell time at a station (across on-route tickets), for the value stream rail.
export function stationOldestAge(station:Station, now:number):string|null {
  const here = station.tickets.filter(ticket => !ticket.offRoute);
  if (!here.length) return null;
  let oldestMs:number|null = null;
  for (const ticket of here) {
    const raw = ticket.since ?? ticket.started;
    if (!raw) continue;
    const ms = Date.parse(raw);
    if (!Number.isFinite(ms)) continue;
    if (oldestMs === null || ms < oldestMs) oldestMs = ms;
  }
  return oldestMs === null ? null : age(new Date(oldestMs).toISOString(), now);
}

// The queue in front of a station: how many wait, and how long the oldest has waited.
// The oldest wait is the number that says whether the queue is moving.
export function queueLine(station:Station, now:number):string|null {
  const queued = station.tickets.filter(ticket => ticket.waiting && !ticket.offRoute);
  if (!queued.length) return null;
  const oldest = queued.map(ticket => ticket.since).filter((s):s is string => !!s).sort()[0];
  const waited = age(oldest, now);
  return queued.length + " waiting" + (waited ? " · oldest " + waited : "");
}

// What one ticket row says after its title: where it stopped or how long it has been
// here, and its attempt when it is not the first.
export function ticketLine(ticket:Ticket, now:number):string {
  const here = age(ticket.since, now);
  const parts:string[] = [];
  const signal = ticketSignal(ticket);
  if (ticket.state === "stopped") {
    parts.push(signal.symbol + " Stopped" + (ticket.failedCheck ? " at " + ticket.failedCheck : "") +
      (here ? " " + here + " ago" : ""));
  } else if (ticket.state === "done") {
    parts.push(signal.symbol + " " + signal.word + (here ? " " + here + " ago" : ""));
  } else {
    parts.push(signal.symbol + " " + signal.word + (here ? " · " + here + " here" : ""));
  }
  const total = age(ticket.started, now);
  if (total && ticket.state !== "done") parts.push(total + " since queued");
  if (isRefired(ticket)) parts.push(attemptLabel(ticket));
  if (!ticket.placed) parts.push("where it stopped is not recorded");
  return parts.join(" · ");
}

// A limit as a pull signal: in use over allowed, and the word "full" when nothing more
// can start. Full is not an error, it is the reason the next task waits.
export function capacity(used:number, limit:number):{label:string; full:boolean} {
  // Flow reserves the largest safe integer for an unlimited budget.
  if (limit >= Number.MAX_SAFE_INTEGER) return {label:String(used), full:false};
  const full = used >= limit;
  return {label:used + "/" + limit + (full ? " full" : ""), full};
}

// How many tickets a repository has on its route, and whether any has stopped. Used
// to choose which repository to open first and to mark the choices.
// With routes, it counts what they show: an order that waits for the owner at a station
// the pipeline does not run is a decision there, though its run is done.
export function load(target:{stations:readonly Station[]; routes?:readonly KindRoute[]|null;
    deployed?:{tickets:readonly Tagged[]}}):{inFlight:number; stopped:number; decisions:number} {
  const routes = drawnRoutes(target);
  const tickets:readonly {state:string}[] = routes
    ? routes.flatMap(route => [...route.stations.flatMap(station => station.tickets),
      ...deployedAfter(route, target.deployed?.tickets ?? [])])
    : target.stations.flatMap(station => station.tickets);
  let inFlight = 0, stopped = 0, decisions = 0;
  for (const ticket of tickets) {
    if (ticket.state === "done") continue;
    inFlight += 1;
    if (ticket.state === "stopped") stopped += 1;
    if (ticket.state === "decision") decisions += 1;
  }
  return {inFlight, stopped, decisions};
}

// The repository to show first: the one that needs a person, then the busiest, then by
// name. A remembered choice wins while it still exists.
export function firstTarget<T extends {id:string; name:string; stations:readonly Station[];
    routes?:readonly KindRoute[]|null; deployed?:{tickets:readonly Tagged[]}}>(
    targets:readonly T[], chosen:string|null):T|null {
  if (chosen) {
    const kept = targets.find(target => target.id === chosen);
    if (kept) return kept;
  }
  const ranked = [...targets].sort((left, right) => {
    const a = load(left), b = load(right);
    return (b.stopped + b.decisions) - (a.stopped + a.decisions) || b.inFlight - a.inFlight ||
      left.name.localeCompare(right.name);
  });
  return ranked[0] ?? null;
}

// Open tracker work that has no run: the inventory in front of the route. It belongs
// to a project, not to one repository, so a project with several repositories shows
// the same list on each.
export type Waiting = {issueRef:string|null; title:string; status:string|null; runId:string|null; tracked:boolean};

export function notQueued<W extends Waiting>(workstreams:readonly W[]):W[] {
  return workstreams.filter(row => !row.runId && row.tracked && !!row.issueRef &&
    ["active", "todo", "backlog"].includes(row.status ?? ""));
}

// Kinds of work. Each work order has a kind, and the map draws each order once, under its
// kind's route. A controller from before kinds sends no routes; the map then shows the
// one route it sends.
export type KindRoute = {kind:string|null; name:string;
  stations:readonly {id:string; type?:string|null; tickets:readonly {state:string}[]}[]};
type Tagged = {kind?:string|null; state:string};
export type KindChip = {key:string|null; label:string; count:number; stopped:number; decisions:number};

function count(routes:readonly KindRoute[]):{count:number; stopped:number; decisions:number} {
  let total = 0, stopped = 0, decisions = 0;
  for (const route of routes) {
    for (const station of route.stations) {
      for (const ticket of station.tickets) {
        total += 1;
        if (ticket.state === "stopped") stopped += 1;
        if (ticket.state === "decision") decisions += 1;
      }
    }
  }
  return {count:total, stopped, decisions};
}

export const routeKey = (route:{kind:string|null}):string => route.kind ?? "";

// The routes to draw, or null to draw the one route a controller before kinds sends.
// An empty list is not a route: the map then draws that one route too.
export function drawnRoutes<R>(target:{routes?:readonly R[]|null}):readonly R[]|null {
  return target.routes && target.routes.length ? target.routes : null;
}

// A chip or a repository says each kind of attention it holds, each with its symbol.
export function attention(counts:{stopped:number; decisions:number}):string {
  return (counts.stopped ? " ■" + counts.stopped : "") + (counts.decisions ? " !" + counts.decisions : "");
}

// The deployed tickets drawn after a route: those of its kind, when the route has no
// deployment station of its own. A route with one draws them on it.
export function deployedAfter<T extends Tagged>(route:KindRoute, deployed:readonly T[]):T[] {
  if (route.stations.some(station => stationType(station) === "software.deploy")) return [];
  return deployed.filter(ticket => (ticket.kind ?? null) === route.kind);
}

// All, then each kind in use, with how many orders each holds, deployed ones included.
export function kindChips(routes:readonly KindRoute[], deployed:readonly Tagged[] = []):KindChip[] {
  const whole = (route:KindRoute):KindRoute => ({...route,
    stations:[...route.stations, {id:"deployed", type:"software.deploy", tickets:deployedAfter(route, deployed)}]});
  const all = routes.map(whole);
  return [{key:null, label:"All", ...count(all)},
    ...all.map(route => ({key:routeKey(route), label:route.name, ...count([route])}))];
}

// The routes to draw: the chosen kind's, or every route when none is chosen or the
// chosen kind has no orders now.
export function shownRoutes<R extends {kind:string|null}>(routes:readonly R[], chosen:string|null):readonly R[] {
  const kept = chosen === null ? undefined : routes.find(route => routeKey(route) === chosen);
  return kept ? [kept] : routes;
}

// The ticket's label begins with its kind, so a person reads which route it is on.
export function ticketLabel(ticket:{issueRef:string|null}, kindName:string):string {
  return [kindName, ticket.issueRef].filter(Boolean).join(" · ");
}

export type Skip = {key:string; name:string; reason:string; actor:string|null};
export type Offer = {toVersion:number; summary?:string|null; blocked?:string|null; noChange:boolean};
export type OrderTicket = {amended?:number; skipped?:readonly Skip[]; offer?:Offer|null;
  offRoute?:{key:string; name:string; origin:string}|null; orderUnknown?:string|null};
export type Mark = {symbol:string; word:string; text:string; tone:Tone};

// What a ticket says about its order's route. Every mark is a symbol and a word.
export function orderMarks(ticket:OrderTicket, shown = 3):Mark[] {
  const marks:Mark[] = [];
  if (ticket.orderUnknown) {
    marks.push({symbol:"?", word:"Order unknown", text:"? Work order not read: " + ticket.orderUnknown,
      tone:"attention"});
  }
  if (ticket.offRoute) {
    const where = ticket.offRoute.origin === "added" ? ", added to this order\u2019s route" : ", not on this kind\u2019s route";
    marks.push({symbol:"↳", word:"At " + ticket.offRoute.name, text:"↳ At " + ticket.offRoute.name + where, tone:"accent"});
  }
  if (ticket.amended) {
    marks.push({symbol:"✎", word:"Route amended", text:"✎ Route amended (" + ticket.amended + ")", tone:"muted"});
  }
  const skipped = ticket.skipped ?? [];
  for (const skip of skipped.slice(0, shown)) {
    const by = skip.actor && skip.actor !== "controller" ? " · by " + skip.actor : "";
    marks.push({symbol:"↷", word:"Skipped", text:"↷ Skipped " + skip.name + (skip.reason ? ": " + skip.reason : "") + by,
      tone:"muted"});
  }
  if (skipped.length > shown) {
    marks.push({symbol:"↷", word:"Skipped", text:"↷ " + (skipped.length - shown) + " more skipped", tone:"muted"});
  }
  const offer = ticket.offer;
  if (offer) {
    const what = offer.blocked ? "cannot be accepted now: " + offer.blocked
      : offer.noChange ? "no change to pending stations" : offer.summary ?? "";
    marks.push({symbol:"↻", word:"Route v" + offer.toVersion + " available",
      text:"↻ Route v" + offer.toVersion + " available" + (what ? " · " + what : ""),
      tone:offer.noChange && !offer.blocked ? "muted" : "accent"});
  }
  return marks;
}

// Limits attach to a station type, so a kind whose build station has another id still
// shows the coding limit. A controller from before kinds sends no type; its station ids
// are today's route.
const TYPE_OF:Record<string, string> = {queued:"software.queue", coding:"software.build",
  verification:"software.verify", review:"software.review", decision:"software.decision",
  pr:"software.publish", merged:"software.merge", deployed:"software.deploy"};

export function stationType(station:{id:string; type?:string|null}):string|null {
  return station.type ?? TYPE_OF[station.id] ?? null;
}

const REWORK_TARGET_TYPE = "software.build";
const REWORK_REASONS:Record<string, string> = {
  "software.verify":"failed gate",
  "software.review":"changes requested",
  "software.decision":"sent back",
};

// Short reason a station can send an item back to Coding, or null for stations outside the rework loop.
export function reworkReason(station:{id:string; type?:string|null}):string|null {
  const kind = stationType(station);
  return kind ? (REWORK_REASONS[kind] ?? null) : null;
}

export type ReworkStation = {
  id:string;
  label:string;
  type?:string|null;
  tickets:readonly {state:string; fixRound?:number; attempt?:number; attempts?:number; followUp?:unknown; offRoute?:unknown}[];
};

export type RouteReworkSummary = {
  hasLoop:boolean;
  targetLabel:string;
  sourceLabels:string[];
  buildIndex:number;
  lastSourceIndex:number;
  refiredCount:number;
  atRiskCount:number;
};

const TERMINAL_STATES = new Set(["done", "cancelled", "closed"]);

// Summarizes the rework / refire return loop (Verification, Review, Your call -> Coding)
// on a route so both the rail header and vertical station timeline can show where work loops back.
export function routeReworkSummary(stations:readonly ReworkStation[]):RouteReworkSummary {
  const buildIndex = stations.findIndex(station => stationType(station) === REWORK_TARGET_TYPE);
  const sourceLabels:string[] = [];
  let lastSourceIndex = -1;
  let refiredCount = 0;
  let atRiskCount = 0;

  stations.forEach((station, idx) => {
    const isSource = buildIndex >= 0 && idx > buildIndex && reworkReason(station) !== null;
    if (isSource) {
      sourceLabels.push(station.label);
      lastSourceIndex = idx;
    }
    for (const ticket of station.tickets) {
      if (ticket.offRoute) continue;
      const active = !TERMINAL_STATES.has(ticket.state);
      if (active && (isRefired(ticket) || Boolean(ticket.followUp))) {
        refiredCount += 1;
      }
      if (isSource && (ticket.state === "stopped" || ticket.state === "decision")) {
        atRiskCount += 1;
      }
    }
  });

  return {
    hasLoop:buildIndex >= 0 && sourceLabels.length > 0,
    targetLabel:buildIndex >= 0 ? stations[buildIndex].label : "Coding",
    sourceLabels,
    buildIndex,
    lastSourceIndex,
    refiredCount,
    atRiskCount,
  };
}

// Explicit callout on a ticket when it has already looped back (attempt > 1) or is stopped/waiting
// at a review or verification station where changes send it back to Coding.
export function ticketRefireNote(
  ticket:{state:string; fixRound?:number; attempt:number; attempts:number},
  station:{id:string; type?:string|null},
):{text:string; tone:Tone}|null {
  if (isRefired(ticket)) {
    const attentionState = ticket.state === "stopped" || ticket.state === "decision";
    return {
      text:"↩︎ Refired · " + attemptLabel(ticket),
      tone:attentionState ? "attention" : "accent",
    };
  }
  const reason = reworkReason(station);
  if (reason && (ticket.state === "stopped" || ticket.state === "decision")) {
    return {
      text:"↩︎ " + (ticket.state === "stopped" ? "Retry" : "Send back") + " returns to Coding (" + reason + ")",
      tone:"attention",
    };
  }
  return null;
}

export type TargetConfigState = "configured"|"unconfigured"|"stale_error";

// Distinguishes a repository with a readable .order-up.toml stage manifest from one enrolled
// without a project config file so Flow does not draw a hollow automated Refit route for it.
export function targetConfigState(target:{
  checksRead:string|null;
  checksError:string|null;
  stations?:readonly {checks?:readonly unknown[]}[];
  extended?:{checks?:readonly unknown[]};
  deployed?:{checks?:readonly unknown[]};
  line?:readonly unknown[];
}):TargetConfigState {
  const hasChecks = Boolean(
    target.stations?.some(s => (s.checks?.length ?? 0) > 0) ||
    (target.extended?.checks?.length ?? 0) > 0 ||
    (target.deployed?.checks?.length ?? 0) > 0 ||
    (target.line?.length ?? 0) > 0,
  );
  if (!target.checksRead && !hasChecks && !!target.checksError) {
    return "unconfigured";
  }
  if (target.checksError) {
    return "stale_error";
  }
  return "configured";
}

function normalizeProjectToken(value:string):string {
  return value.toLowerCase().replace(/[^a-z0-9]/g, "");
}

// Paseo projects on this host that have no enrolled target in projects.toml (e.g. homelab,
// sole-writer, investigation). Shown in Flow as ad-hoc projects rather than hidden or given
// a fake Refit route.
export function unconfiguredPaseoProjects<P extends {key:string; label:string}>(
  paseoProjects:readonly P[],
  targets:readonly {id:string; name:string; project?:string|null; repository?:string|null}[],
):P[] {
  const enrolledTokens = new Set<string>();
  const addToken = (raw:string|null|undefined) => {
    if (!raw) return;
    const tok = normalizeProjectToken(raw);
    if (tok) enrolledTokens.add(tok);
  };
  for (const target of targets) {
    addToken(target.id);
    addToken(target.name);
    addToken(target.project);
    if (target.repository) {
      addToken(target.repository);
      const parts = target.repository.split("/");
      for (const part of parts) addToken(part);
    }
  }
  return paseoProjects.filter(project => {
    const keyTok = normalizeProjectToken(project.key);
    const labelTok = normalizeProjectToken(project.label);
    const keyMatched = keyTok.length > 0 && enrolledTokens.has(keyTok);
    const labelMatched = labelTok.length > 0 && enrolledTokens.has(labelTok);
    return !keyMatched && !labelMatched;
  });
}
