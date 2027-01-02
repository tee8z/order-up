// What the order up home shows for each row, kept apart from the rendering so it can be
// read and tested on its own. Nothing here imports the SDK.

export type Track = {stage:string; index:number; stages:readonly string[]};
export type Mark = {stage:string; label:string; state:"done"|"here"|"ahead"};

const STAGE_LABELS:Record<string,string> = {shaping:"Shaping", coding:"Coding",
  verifying:"Verifying", review:"Review", pr:"PR", merged:"Merged", live:"Live"};

const ACTION_LABELS:Record<string,string> = {retry:"Retry", queue:"Queue a fresh run",
  publish:"Publish draft PR", decide:"Answer", open:"Open"};

// Why an agent wants a person, in the words the person would use.
const ATTENTION:Record<string,string> = {permission:"wants permission",
  error:"stopped with an error", finished:"turn finished"};

// What a run was doing, in the inbox's existing words, so one stage does not read two
// ways on two screens.
const RUN_STAGE_LABELS:Record<string,string> = {queued:"Queued", claiming:"Queuing",
  preparing:"Preparing", coding:"Building the change", packaging:"Saving candidate",
  verification_queued:"Waiting for verification", checking:"Running checks",
  review_queued:"Waiting for review", reviewing:"Sous Chef review", ready:"Ready for review",
  publish_queued:"Preparing pull request", publishing:"Publishing draft",
  publication_attention:"Checking publication", publication_retry:"Retrying publication",
  pr_open:"Pull request open", merged:"Pull request merged", closed:"Pull request closed",
  needs_you:"Needs you", failed:"Checks failed", interrupted:"Interrupted",
  cancelled:"Stopped", done:"Complete"};

export function runStageLabel(stage:string):string {
  return RUN_STAGE_LABELS[stage] ?? stage;
}

// How long one attempt took, said plainly. Null when order up did not record both ends.
export function took(from:string|null, to:string|null):string|null {
  if (!from || !to) return null;
  const seconds = Math.round((Date.parse(to) - Date.parse(from)) / 1000);
  if (!Number.isFinite(seconds) || seconds < 0) return null;
  if (seconds < 60) return seconds + "s";
  if (seconds < 3600) return Math.round(seconds / 60) + "m";
  return Math.floor(seconds / 3600) + "h " + Math.round((seconds % 3600) / 60) + "m";
}

export function stageLabel(stage:string, status?:string|null):string {
  if (stage === "review" && status === "done") return "Review complete";
  return STAGE_LABELS[stage] ?? stage;
}

export function actionLabel(action:string):string {
  return ACTION_LABELS[action] ?? "Open";
}

// The track as a row of marks. A stage the board does not know still renders, at the
// start, rather than dropping the row.
export function marks(track:Track):Mark[] {
  const here = track.stages.indexOf(track.stage);
  return track.stages.map((stage, index) => ({stage, label:stageLabel(stage),
    state: index < here ? "done" : index === here ? "here" : "ahead"}));
}

export type Row = {track:Track; status?:string|null; needsYou:boolean; deployedTo:string|null; prs:readonly string[];
  attempt:number|null; tracked:boolean};

// Where the work is, in one phrase. A row that needs the owner keeps its position and
// is marked instead: the reason belongs to the Needs-you strip, which carries it in
// full, and a row that replaced its stage with "Needs you" lost what the track is for.
export function signal(row:Row):{label:string; attention:boolean} {
  if (row.track.stage === "live") {
    return {label:row.deployedTo ? "Live · " + row.deployedTo : "Live", attention:row.needsYou};
  }
  if (row.track.stage === "pr" && row.prs.length) {
    return {label:"PR " + pullNumber(row.prs[0]), attention:row.needsYou};
  }
  return {label:stageLabel(row.track.stage, row.status), attention:row.needsYou};
}

export function pullNumber(url:string):string {
  const match = /\/pull\/(\d+)/.exec(url);
  return match ? "#" + match[1] : url;
}

// What else is true of a row, said in words rather than by colour alone.
export function note(row:Row):string|null {
  const parts = [];
  if (row.needsYou) parts.push("needs you");
  if ((row.attempt ?? 1) > 1) parts.push("attempt " + row.attempt);
  if (!row.tracked) parts.push("closed in the tracker");
  return parts.length ? parts.join(" · ") : null;
}

export type Agent = {id:string; provider:string; model?:string|null; status:string; requiresAttention:boolean;
  attentionReason:string|null; labels:Readonly<Record<string,string>>;
  metadata?:Readonly<Record<string,unknown>>; backgroundWork?:{readonly count:number}};

// The chip beside a row: who is working, and whether it is waiting on a person.
export function chip(agent:Agent):{label:string; attention:boolean} {
  const cleanModel = agent.model?.trim() || "";
  const bare = agent.provider.replace(/^kitchen-/, "");
  const who = cleanModel && cleanModel.toLowerCase() !== bare.toLowerCase() && cleanModel.toLowerCase() !== agent.provider.toLowerCase()
    ? `${agent.provider} · ${cleanModel}`
    : agent.provider;
  if (agent.requiresAttention) {
    return {label:who + " · " + (ATTENTION[agent.attentionReason ?? ""] ?? "wants you"),
      attention:true};
  }
  const count = agent.backgroundWork?.count ?? 0;
  const status = agent.status === "idle" && count
    ? count + (count === 1 ? " background job" : " background jobs") : agent.status;
  return {label:who + " · " + status, attention:false};
}

export function activeTurn(agent:Agent):boolean {
  return agent.status === "running" || agent.status === "initializing" ||
    (agent.status !== "closed" && agent.status !== "error" && agent.attentionReason === "permission");
}

export function working(agent:Agent):boolean {
  return activeTurn(agent) || (agent.status === "idle" && (agent.backgroundWork?.count ?? 0) > 0);
}

// Attention first, then what is running, then the rest. A board that listed agents in
// whatever order it received them put the ones wanting an answer below the idle ones.
export function rank(agent:Agent):number {
  if (agent.requiresAttention) return 0;
  if (agent.status === "running") return 1;
  return 2;
}

export function wantsOwner(agent:Agent):boolean {
  return agent.requiresAttention;
}

// An agent carries the run it belongs to. Grouping by that is the whole join between
// live agents and the board: a row shows the agents for its own run and no others.
// Where a person filed an agent, as opposed to the run order up started it for.
export const FILED_KEY = "order-up";

export function filedUnder(agent:Agent):string|null {
  const filed = agent.metadata?.[FILED_KEY];
  if (!filed || typeof filed !== "object") return null;
  const where = (filed as {workstream?:unknown}).workstream;
  return typeof where === "string" && where ? where : null;
}

export const RUN_LABEL = "order-up.run";
// The name it replaced. Sessions started before the rename carry this one until they
// finish, and a board that read only the new name would show them as unfiled.
export const FORMER_RUN_LABEL = "kitchen.run";
export const UNFILED = "unfiled";

export function isOrderUpThread(agent:Agent):boolean {
  return !!(agent.labels[RUN_LABEL] || agent.labels[FORMER_RUN_LABEL]);
}

// How an agent is grouped: the run it was started for, else the workstream somebody
// filed it under. order up's own claim outranks a person's, since a worker belongs to
// the run that created it.
export function runOf(agent:Agent):string {
  return agent.labels[RUN_LABEL] || agent.labels[FORMER_RUN_LABEL] || filedUnder(agent) || UNFILED;
}

type SidebarPlace = {project:string; issue:string; title:string};
type SidebarProject = {label:string; workstreams:readonly {
  issueRef:string|null; title:string; runId:string|null; tracked:boolean; status:string|null;
  laneRuns?:readonly string[]}[]};

export function sidebarDirectory(host:string, projects:readonly SidebarProject[], labels:readonly {key:string}[]) {
  const tickets = new Map<string, SidebarPlace>();
  for (const group of labels) {
    let parsed: unknown;
    try {
      parsed = JSON.parse(group.key);
    } catch {
      continue;
    }
    if (!Array.isArray(parsed) || parsed.length < 4) continue;
    const [source, issue, project, title] = parsed as [string, string, string, string];
    const key = JSON.stringify([source, issue]);
    if (!tickets.has(key)) tickets.set(key, {issue, project, title});
  }
  const places = new Map<string, SidebarPlace>();
  const retained = new Map<string, Map<string, {title:string; runIds:readonly string[]}>>();
  for (const project of projects) {
    for (const row of project.workstreams) {
      if (!row.issueRef) continue;
      const place = {project:project.label, issue:row.issueRef, title:row.title};
      places.set(row.issueRef, place);
      const runIds = [row.runId, ...(row.laneRuns ?? [])].filter((id):id is string => !!id);
      if (!runIds.length) continue;
      for (const id of runIds) places.set(id, place);
      if (!row.tracked || !["backlog", "todo", "active"].includes(row.status ?? "")) continue;
      const name = tickets.get(JSON.stringify([host, row.issueRef]))?.project || project.label;
      const rows = retained.get(name) ?? new Map<string, {title:string; runIds:readonly string[]}>();
      rows.set(row.issueRef, {title:row.title, runIds});
      retained.set(name, rows);
    }
  }
  return {host, places, tickets, retained};
}

export function missingAttemptThreads(runIds:readonly string[], attempts:readonly {
    runId:string; attempt:number; agentIds:readonly string[]}[], visible:readonly {id:string}[]) {
  const seen = new Set(visible.map(ref => ref.id));
  return attempts.filter(row => runIds.includes(row.runId)).flatMap(row => row.agentIds.flatMap(id => {
    if (seen.has(id)) return [];
    seen.add(id);
    return [{id, attempt:row.attempt}];
  }));
}

function decodedLabel(value:string):string {
  try { return decodeURIComponent(value); }
  catch { return value; }
}

export function sidebarLabel(agent:Agent & {hostId:string}) {
  return JSON.stringify([agent.hostId, agent.labels["order-up.workstream"], decodedLabel(agent.labels["order-up.project"]),
    decodedLabel(agent.labels["order-up.title"] ?? "")]);
}

export function sidebarPlace(agent:Agent & {hostId:string}, directory:ReturnType<typeof sidebarDirectory>) {
  const run = agent.labels[RUN_LABEL] || agent.labels[FORMER_RUN_LABEL];
  const reference = agent.labels["order-up.workstream"] || (!run && filedUnder(agent)) || "";
  const row = directory.host === agent.hostId ? directory.places.get(run) ?? directory.places.get(reference) : undefined;
  const issue = row?.issue || reference;
  if (!issue) return null;
  const ticket = directory.tickets.get(JSON.stringify([agent.hostId, issue]));
  return {project:ticket?.project || row?.project || issue.split("-")[0], issue,
    title:row?.title || ticket?.title || ""};
}

export type Grouped<Item> = readonly {readonly key:string; readonly items:readonly Item[]}[];

export function agentsOf<Item>(runId:string|null, groups:Grouped<Item>,
    issueRef?:string|null, laneRuns:readonly string[] = []):readonly Item[] {
  const keys = [runId, issueRef, ...laneRuns].filter((key):key is string => !!key);
  return keys.flatMap(key => groups.find(group => group.key === key)?.items ?? []);
}

// Agents somebody started by hand belong to no run. They are still work in progress, so
// the board offers them on their own rather than leaving them out.
export function handStarted<Item>(groups:Grouped<Item>):readonly Item[] {
  return groups.find(group => group.key === UNFILED)?.items ?? [];
}

// How many attempts a run has had, of how many it may have. Said only when both are
// known, and only for a run, because an issue has no attempts.
export function attempts(item:{attempt?:number|null; attempts?:number|null}):string|null {
  if (!item.attempt || !item.attempts) return null;
  return "attempt " + item.attempt + " of " + item.attempts;
}

// Matching an agent to the work it is doing. The board already says which run carries
// a workstream, so the agent's own run label is the whole join.
export type Placed = {issueRef:string|null; title:string; stage:string; status?:string|null; needsYou:boolean;
  runId:string|null; attempt:number|null; laneRuns?:readonly string[]};

export function placeOf<Item extends Placed>(key:string|null|undefined, rows:readonly Item[]):Item|null {
  if (!key) return null;
  return rows.find(row => row.runId === key || row.issueRef === key || !!row.laneRuns?.includes(key)) ?? null;
}

// Every row the board holds, wherever it filed it. A panel asks about one agent and
// does not care which card its work appeared under.
export function everyRow<Row>(board:{projects:readonly {workstreams:readonly Row[]}[];
    unfiled:readonly Row[]}|null|undefined):readonly Row[] {
  if (!board) return [];
  return [...board.projects.flatMap(project => project.workstreams), ...board.unfiled];
}

// What a workspace row says about itself: the stage of the work being done in it, and
// whether that work is waiting on a person. Nothing to say is a valid answer.
export function badge(place:Placed|null):{label:string; tone:"muted"|"warning"}|null {
  if (!place) return null;
  return {label:stageLabel(place.stage, place.status), tone:place.needsYou ? "warning" : "muted"};
}

// Work in motion: what needs a person, what an agent is on now, and what moved lately.
// A board that lists everything equally buries the handful that is actually live.
export type Movable = Row & {issueRef:string|null; title:string; movedAt:string|null;
  runId:string|null; laneRuns?:readonly string[]};

export const RECENT_HOURS = 48;

export function moving<Item extends Movable>(rows:readonly Item[], groups:Grouped<unknown>,
    now:number, within = RECENT_HOURS):readonly Item[] {
  const live = new Set(groups.filter(group => group.key !== UNFILED && group.items.length)
    .map(group => group.key));
  const hasAgent = (row:Item) => !!(row.runId && live.has(row.runId) ||
    row.issueRef && live.has(row.issueRef) || row.laneRuns?.some(id => live.has(id)));
  const recent = (row:Item) => {
    if (hasAgent(row)) return true;
    if (!row.movedAt) return false;
    const age = (now - Date.parse(row.movedAt)) / 3600000;
    return Number.isFinite(age) && age >= 0 && age < within;
  };
  return rows.filter(recent).sort((left, right) => {
    if (hasAgent(left) !== hasAgent(right)) return hasAgent(left) ? -1 : 1;
    return Date.parse(right.movedAt ?? "") - Date.parse(left.movedAt ?? "");
  });
}
