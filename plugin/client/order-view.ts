// What the order detail says, kept apart from the rendering so it can be read and tested on
// its own. Nothing here imports the SDK.
//
// The detail is a job traveler: the route the order was planned on beside the route it
// actually takes, each station's status, and every change with who made it, when and why.
// Every status is a symbol and a word as well as a colour.

export type Tone = "attention"|"accent"|"muted";
export type Signal = {symbol:string; word:string; tone:Tone};

type Station = {key:string; name:string; status:string; waiting:boolean; derived:boolean; reason:string|null;
  origin:string; pipeline:boolean; type:string};

// A station's status on the actual route. A station skipped by an amendment and one the
// order passed without evidence (a soft rule the controller recorded) read differently.
export function stationStatus(station:Pick<Station, "status"|"waiting"|"derived">):Signal {
  switch (station.status) {
    case "done": return {symbol:"✓", word:"Done", tone:"muted"};
    case "active": return station.waiting ? {symbol:"▽", word:"Waiting", tone:"muted"}
      : {symbol:"▶", word:"Here now", tone:"accent"};
    case "stopped": return {symbol:"■", word:"Stopped", tone:"attention"};
    case "skipped": return station.derived ? {symbol:"?", word:"Passed without evidence", tone:"attention"}
      : {symbol:"↷", word:"Skipped", tone:"muted"};
    case "pending": return {symbol:"·", word:"Ahead", tone:"muted"};
    default: return {symbol:"?", word:"Unknown", tone:"muted"};
  }
}

// Where an actual station came from, when not from the order's first route.
export function originMark(origin:string):string|null {
  if (origin === "added") return "+ Added";
  if (origin === "kind-change") return "↺ From the kind change";
  if (origin === "version") return "↻ From a newer version";
  return null;
}

// Symbols the stock fonts draw on a phone and a desktop; the flow map uses the same ones.
const ACTION_SYMBOLS:Record<string, string> = {add:"+", skip:"↷", reorder:"↕", change_kind:"↺", split:"↗",
  abandon_split:"◻", accept_version:"↻", decline_version:"✕"};

export function amendmentSymbol(action:string):string {
  return ACTION_SYMBOLS[action] ?? "✎";
}

// Who made a change, in words. The owner is "you" on the owner's own screen.
export function actorName(actor:string):string {
  if (actor === "owner") return "you (owner)";
  if (actor === "controller") return "the controller";
  return actor.replace(/^person:/, "").replace(/^agent:/, "agent ");
}

// A recorded time, shortened for a phone: the date and the minute, in UTC so two people
// reading one record see one time.
export function when(at:string|null|undefined):string {
  if (!at) return "not yet recorded";
  const parsed = new Date(at);
  if (Number.isNaN(parsed.getTime())) return at;
  return parsed.toISOString().slice(0, 16).replace("T", " ") + " UTC";
}

// What the controller recorded under the soft rules, in words. Kept apart from amendments.
export function softRuleText(rule:{name:string; entry:string; reason:string; recorded:boolean}):string {
  if (rule.entry === "skipped") return "? " + rule.name + " passed without evidence";
  if (rule.entry === "missing-expected") return "? Missing input at " + rule.name + ": " + rule.reason;
  return "· " + rule.name + ": " + rule.reason;
}

// The pending stations a reorder may move. The pipeline keeps its own order, so its
// stations stay in their places and the others move around them.
export type Slot = {key:string; name:string; fixed:boolean};

export function reorderSlots(stations:readonly Station[]):Slot[] {
  return stations.filter(station => station.status === "pending")
    .map(station => ({key:station.key, name:station.name, fixed:station.pipeline}));
}

// Move one movable station to the previous (-1) or next (+1) movable place.
export function moveSlot(slots:readonly Slot[], index:number, delta:-1|1):Slot[] {
  if (slots[index]?.fixed !== false) return [...slots];
  let other = index + delta;
  while (other >= 0 && other < slots.length && slots[other].fixed) other += delta;
  if (other < 0 || other >= slots.length) return [...slots];
  const moved = [...slots];
  [moved[index], moved[other]] = [moved[other], moved[index]];
  return moved;
}

export function canMove(slots:readonly Slot[], index:number, delta:-1|1):boolean {
  return moveSlot(slots, index, delta).some((slot, at) => slot.key !== slots[at].key);
}

// The changes that are hard to undo. Each needs a second step that names its effect.
export type Change = "record"|"add"|"skip"|"reorder"|"change_kind"|"split"|"abandon_split"|"retry_split"|
  "accept_version"|"decline_version";

export function confirmation(change:Change, facts:{station?:string; pipeline?:boolean; kind?:string; title?:string;
    project?:string; issue?:string|null; rejected?:boolean; version?:number; fromVersion?:number}):string|null {
  switch (change) {
    case "skip":
      return facts.pipeline
        ? "Skip " + facts.station + " for this stopped run attempt. The order no longer waits there; a retry or a " +
          "new run takes the station up again. The skip is recorded with your reason."
        : "Skip " + facts.station + ". It stays on the route as skipped, with your reason, and the order moves past " +
          "it. Add it again to undo.";
    case "change_kind":
      return "Make this a " + facts.kind + " order. Done and skipped stations keep their evidence. The order takes " +
        "the remaining stations of " + facts.kind + "; its stations before the order's place are recorded as " +
        "skipped. A run in flight is not touched.";
    case "split":
      return "Create a new tracker ticket" + (facts.project ? " in " + facts.project : "") + " and a linked " +
        facts.kind + " order. The tracker is asked in the background; this screen does not wait. A ticket it " +
        "creates stays in the tracker even if you abandon the split later.";
    case "retry_split":
      return "Ask the tracker again for “" + facts.title + "”, a " + facts.kind + " order, with the details first " +
        "asked. If the tracker already made the ticket, Retry finds and links it rather than making a second one. " +
        "Your reason is recorded with the split.";
    case "abandon_split":
      if (facts.rejected) {
        return "Give up this split. The tracker refused it, so no ticket exists. This revision is then free for a " +
          "different split.";
      }
      return "Stop waiting for the split's ticket. " + (facts.issue
        ? "Ticket " + facts.issue + " stays in the tracker and belongs to no order; close it there if it is not wanted."
        : "If the tracker made the ticket, it stays there and belongs to no order.") +
        " Other changes to this order are possible again.";
    case "decline_version":
      return "Keep this order on version " + facts.fromVersion + ". The offer of version " + facts.version +
        " closes and is not made again; a later version is offered when one is recorded.";
    default:
      return null;
  }
}

// How a refused change reads. A route that moved is not retried: the person reloads,
// reads the order again and decides again.
export function refusalText(result:{message:string; moved:boolean}):{title:string; body:string} {
  return result.moved
    ? {title:"■ Not changed: the route moved since you opened it",
      body:result.message + " Nothing was written, and it was not sent again."}
    : {title:"■ Not changed", body:result.message};
}

// The options of a decision, one per line or separated by commas, and what is wrong with
// them in words: the same limits the server applies (2 to 12 options, each at most 200
// characters), so the screen says so before anything is sent.
export const MAX_OPTIONS = 12;

export function decisionOptions(text:string):{choices:string[]; problem:string|null} {
  const choices = text.split(/\n|,/).map(item => item.trim()).filter(Boolean);
  let problem:string|null = null;
  if (choices.length < 2) problem = "List at least two options.";
  else if (choices.length > MAX_OPTIONS) {
    problem = "A decision keeps 2 to " + MAX_OPTIONS + " options; you listed " + choices.length +
      ". Merge or drop some.";
  } else if (choices.some(item => item.length > 200)) problem = "Each option is at most 200 characters.";
  else if (new Set(choices).size !== choices.length) problem = "Each option is listed once.";
  return {choices, problem};
}

// A failure the server reports in a program's words (a schema's issue list) reads as a
// plain refusal; anything else is already a sentence and is shown as it is.
export function plainError(message:string):string {
  const trimmed = message.trim();
  if (trimmed.startsWith("[") || trimmed.startsWith("{") || /"code"\s*:/.test(trimmed)) {
    return "This change was not sent: order up did not accept its fields. Reload the order and try again.";
  }
  return trimmed;
}

// The kind chips earn their place only when the repository has an order drawn: with none,
// "All · 0" and one empty kind say nothing the route does not.
export function showsChips(chips:readonly {key:string|null; count:number}[]):boolean {
  return (chips.find(chip => chip.key === null)?.count ?? 0) > 0;
}
