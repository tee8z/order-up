// What the Tasks and Runs tabs show, kept apart from the rendering so it can be read and
// tested on its own. Nothing here imports the SDK.

export type RunLike = {id:string; identifier:string; attempt:number; created:string; updated:string;
  stage_id?:string; feedback_parent?:string|null};
export type IssueLike = {identifier:string; status:string; updated_at?:string|null; created_at?:string|null};

// A tracker timestamp without an offset is UTC. A run timestamp carries its offset.
export function stamp(value:string|null|undefined):number|null {
  if (!value) return null;
  const iso = /[zZ]|[+-]\d\d:?\d\d$/.test(value) ? value : value.replace(" ", "T") + "Z";
  const parsed = Date.parse(iso);
  return Number.isFinite(parsed) ? parsed : null;
}

// How long ago something moved, said plainly. Null when the time is not known, so a
// card never claims a freshness nobody recorded.
export function ago(value:string|null|undefined, now:number):string|null {
  const at = stamp(value);
  if (at === null) return null;
  const seconds = Math.round((now - at) / 1000);
  if (seconds < 60) return "just now";
  if (seconds < 3600) return Math.floor(seconds / 60) + "m ago";
  if (seconds < 86400) return Math.floor(seconds / 3600) + "h ago";
  return Math.floor(seconds / 86400) + "d ago";
}

// The order runs of one ticket take: when the run started, then its attempt. Attempts
// count within one run, so a fresh run queued after an exhausted one starts again at 1
// and must still replace it. The same order the board uses.
function later(left:RunLike, right:RunLike):boolean {
  const [a, b] = [left.created || "", right.created || ""];
  return a !== b ? a > b : (left.attempt || 0) >= (right.attempt || 0);
}

// Which line of work a run belongs to. Retries of one ticket share a line. A check run
// queued on the base branch and a pull request follow-up carry the ticket's identifier
// too, but each is its own line: letting either one supersede the ticket's run hid that
// run's pull request, its feedback and its retry.
export function laneOf(run:RunLike):string {
  if (run.stage_id) return run.identifier + " · stage " + run.stage_id;
  if (run.feedback_parent) return run.identifier + " · follow-up of " + run.feedback_parent;
  return run.identifier;
}

// One run per line of work: the run that is order up's position on it now. Superseded
// runs are kept beside it, newest first, for a person who asks for them. A retry is a
// separate try at the same work, and listing every try as its own card asked the same
// question several times.
export function currentRuns<Run extends RunLike>(runs:readonly Run[]):{
    current:Run[]; earlier:Map<string, Run[]>} {
  const newest = new Map<string, Run>();
  const loose:Run[] = [];
  for (const run of runs) {
    if (!run.identifier) { loose.push(run); continue; }
    const seen = newest.get(laneOf(run));
    if (!seen || later(run, seen)) newest.set(laneOf(run), run);
  }
  const earlier = new Map<string, Run[]>();
  for (const run of runs) {
    if (!run.identifier) continue;
    const lane = laneOf(run);
    if (newest.get(lane)?.id === run.id) continue;
    const list = earlier.get(lane) ?? [];
    list.push(run);
    earlier.set(lane, list);
  }
  for (const list of earlier.values()) list.sort((a, b) => (later(a, b) ? -1 : 1));
  const current = [...newest.values(), ...loose];
  current.sort((a, b) => (stamp(b.updated) ?? 0) - (stamp(a.updated) ?? 0));
  return {current, earlier};
}

const STATUS_ORDER:Record<string, number> = {active:0, todo:1, backlog:2};

function statusRank(status:string):number {
  return STATUS_ORDER[status] ?? 3;
}

export type TaskGroup<Issue> = {project:string; issues:Issue[]; active:number};

// Open tasks under the project they belong to. Work in progress first, then what is
// ready, then the backlog, and the most recently touched first within each. The tracker
// listed backlog first, which put the work moving now at the bottom of the tab.
export function taskGroups<Issue extends IssueLike>(issues:readonly Issue[]):TaskGroup<Issue>[] {
  const groups = new Map<string, Issue[]>();
  for (const issue of issues) {
    const project = issue.identifier.includes("-") ? issue.identifier.slice(0, issue.identifier.lastIndexOf("-")) : issue.identifier;
    const list = groups.get(project) ?? [];
    list.push(issue);
    groups.set(project, list);
  }
  const touched = (issue:Issue) => stamp(issue.updated_at) ?? stamp(issue.created_at) ?? 0;
  const result = [...groups.entries()].map(([project, list]) => {
    list.sort((a, b) => statusRank(a.status) - statusRank(b.status) || touched(b) - touched(a));
    return {project, issues:list, active:list.filter(issue => issue.status === "active").length};
  });
  const latest = (group:TaskGroup<Issue>) => Math.max(0, ...group.issues.map(touched));
  result.sort((a, b) => b.active - a.active || latest(b) - latest(a) || a.project.localeCompare(b.project));
  return result;
}

// When the tab last read its data, and whether it is reading now. The tab refreshes on
// its own, and a person needs to see that it did.
export function readAt(updated:number, fetching:boolean, now:number):string {
  if (!updated) return fetching ? "Reading…" : "Not read yet";
  const when = new Date(updated).toLocaleTimeString([], {hour:"2-digit", minute:"2-digit", second:"2-digit"});
  const age = Math.max(0, Math.round((now - updated) / 1000));
  return "Read " + when + (age >= 60 ? " (" + Math.floor(age / 60) + "m ago)" : "") + (fetching ? " · refreshing…" : "");
}

export type CatalogModel = {id:string; label:string};
export const MODEL_ID = /^[a-zA-Z0-9][a-zA-Z0-9.[\]_:/-]{0,99}$/;
const FAMILY_ID = /^[a-z0-9][a-z0-9-]{0,39}$/;

// Vendor segment of a 3-part `<route>/<vendor>/<model>` slug, matching factory/agents.py.
export function slugFamily(model:string|null|undefined):string|null {
  if (!model) return null;
  const parts = model.split("/");
  if (parts.length !== 3 || !parts.every(Boolean)) return null;
  return FAMILY_ID.test(parts[1]) ? parts[1] : null;
}

// Pinned models first, then live catalog entries matching the filter, bounded for the UI.
export function filterCatalogModels(
  pinned:readonly string[],
  catalog:readonly CatalogModel[],
  query:string,
  limit = 12,
):CatalogModel[] {
  const needle = query.trim().toLowerCase();
  const labels = new Map(catalog.map(entry => [entry.id, entry.label]));
  const combined:CatalogModel[] = [];
  const seen = new Set<string>();
  for (const id of pinned) {
    if (seen.has(id)) continue;
    seen.add(id);
    combined.push({id, label: labels.get(id) ?? id});
  }
  for (const entry of catalog) {
    if (seen.has(entry.id)) continue;
    seen.add(entry.id);
    combined.push(entry);
  }
  const filtered = needle
    ? combined.filter(entry => entry.id.toLowerCase().includes(needle) || entry.label.toLowerCase().includes(needle))
    : combined;
  return filtered.slice(0, limit);
}

export type RunTone = "danger" | "warning" | "accent" | "success" | "muted";

/** Map a managed run stage to its Andon / Michelin Pass semantic tone. */
export function runTone(stage: string): RunTone {
  switch (stage) {
    case "failed":
    case "interrupted":
      return "danger";
    case "needs_you":
    case "ready":
    case "publication_attention":
    case "pr_open":
      return "warning";
    case "merged":
    case "done":
      return "success";
    case "preparing":
    case "coding":
    case "packaging":
    case "checking":
    case "reviewing":
    case "publishing":
    case "publication_retry":
      return "accent";
    default:
      return "muted";
  }
}

export function formatScheduleTime(hour: number, minute: number): string {
  const h = Number.isFinite(hour) ? Math.max(0, Math.min(23, Math.trunc(hour))) : 9;
  const m = Number.isFinite(minute) ? Math.max(0, Math.min(59, Math.trunc(minute))) : 0;
  return `${String(h).padStart(2, "0")}:${String(m).padStart(2, "0")}`;
}

export function isValidScheduleTime(hour: string, minute: string): boolean {
  if (!/^\d{1,2}$/.test(hour) || !/^\d{1,2}$/.test(minute)) return false;
  const h = Number(hour);
  const m = Number(minute);
  return h >= 0 && h <= 23 && m >= 0 && m <= 59;
}
