import {hasBlockingBlock, type CatchupCard} from "../shared/catchup";
import {builderPulse, type BuilderSummary} from "../shared/builder-board";
import {buildAndonBoard, type AndonBoardModel} from "./andon-view";
import {buildCatchupBoard,filterCatchupBoardModel, summarizeCatchupProjects, type CatchupBoardModel} from "./catchup-view";

export const sections = ["now", "stopped", "waiting", "maintenance", "earlier", "history"] as const;
export type Section = typeof sections[number];
export type Mark = {revision:string; until:number | null};
export type Marks = ReadonlyMap<string, Mark>;

export function canDefer(card: CatchupCard): boolean {
  return card.bucket === "ready_to_check" && card.canCheck && !card.passHead &&
    card.statusTone !== "danger" && !hasBlockingBlock(card.blocks);
}

// Workstream timestamps also move on bookkeeping writes. Retain stage and
// PR identity, and keep actual turn timestamps for agent-only updates.
function stableRevision(key:string, value:string):string {
  if (!key.startsWith("workstream:")) return value;
  try {
    const parts = JSON.parse(value);
    if (!Array.isArray(parts)) return value;
    if (typeof parts[2] === "string") parts[2] = parts[2].replace(/^t:\d+\|?/, "");
    parts[3] = null;
    return JSON.stringify(parts);
  } catch { return value; }
}

export function revision(card: CatchupCard): string {
  const isWorkstream = card.key.startsWith("workstream:");
  const watermark = isWorkstream && typeof card.watermarkId === "string"
    ? card.watermarkId.replace(/^t:\d+\|?/, "")
    : card.watermarkId;
  return JSON.stringify([card.runId, card.agentId, watermark,
    isWorkstream ? null : card.activityMs,
    card.revision, card.statusLine, card.prUrl, card.passHead, card.statusTone,
    card.blocks?.map(b => [b.id,b.revision,b.updatedAtMs])]);
}

export function markCard(marks: Marks, card: CatchupCard, until: number | null): Marks {
  if (!canDefer(card)) return marks;
  const next = new Map(marks);
  next.set(card.key,{revision:revision(card),until});
  return next;
}

export function focusBoard(model: CatchupBoardModel, marks: Marks, section: Section) {
  const counts = {now:0,stopped:0,waiting:0,maintenance:0,earlier:0,history:0};
  const now = {attention:0,running:0,updates:0};
  const visible = new Set<string>();
  const labels = new Map<string,string>();
  let activity = 0;
  const recent: CatchupCard[] = [];
  for (const card of model.cards) {
    activity = Math.max(activity,card.activityMs || 0);
    const mark = marks.get(card.key);
    let group: Section = card.section ?? "now";
    if (card.bucket === "done_today") {
      group = "history";
      recent.push(card);
    } else if (canDefer(card) && mark && stableRevision(card.key,mark.revision) === revision(card)) {
      if (mark.until === null) {
        group = "history";
        labels.set(card.key,"Acknowledged");
      } else if (mark.until > model.nowMs) {
        group = "waiting";
        labels.set(card.key,"Snoozed until "+new Date(mark.until).toLocaleTimeString());
      }
    } else if (card.bucket === "ready_to_check" && !card.unseen && !hasBlockingBlock(card.blocks)) {
      group = "waiting";
    }
    if (group === "now") now[nowCategory(card)]++;
    counts[group]++;
    if (group === section) visible.add(card.key);
  }
  const cards = model.cards.map(card => {
    // The phone filter and desktop columns must include approval requests
    // in the same owner-action bucket as the attention badge.
    if (card.action === "approve_pass") return {...card,bucket:"needs_you" as const};
    const label = labels.get(card.key);
    if (!label) return card;
    return {...card,viewerMarked:true,statusLine:label+" · "+card.statusLine,canCheck:false,unseen:false,
      bucket:section==="history" ? "done_today" as const : card.bucket};
  });
  return {counts,now,activity,recent:recent.sort((a,b)=>b.activityMs-a.activityMs).slice(0,3),
    model:filterCatchupBoardModel({...model,cards},null,visible)};
}

// The controller rebuilds the stored snapshot once per minute, independently of RPC success.
export function staleObservation(observed:string|null|undefined, nowMs:number):boolean {
  const at = Date.parse(observed ?? "");
  return !Number.isFinite(at) || nowMs-at > 180_000;
}


type Snapshot<T> = {data?: T; isError: boolean; dataUpdatedAt: number};

export function attentionSources(
  board: Snapshot<{pending: boolean; observed: string | null}>,
  queue: Snapshot<{git_queue?: readonly unknown[]}>,
  nowMs: number,
) {
  return {
    board: board.isError || !board.data || board.data.pending ||
      nowMs - board.dataUpdatedAt > 60_000 || staleObservation(board.data.observed, nowMs),
    queue: queue.isError || !queue.data?.git_queue || nowMs - queue.dataUpdatedAt > 60_000,
  };
}

function nowCategory(card: CatchupCard) {
  if (card.bucket === "needs_you" || card.action === "approve_pass") return "attention";
  return card.bucket === "in_progress" ? "running" : "updates";
}

export function focusProjects(model: CatchupBoardModel, section: Section) {
  const breakdown = new Map<string, {attention:number;running:number;updates:number}>();
  for (const card of model.cards) {
    const counts = breakdown.get(card.containerKey) ?? {attention:0,running:0,updates:0};
    counts[nowCategory(card)]++;
    breakdown.set(card.containerKey,counts);
  }
  return summarizeCatchupProjects(model,section === "history").map(project => {
    const counts = breakdown.get(project.key)!;
    const label = section === "now" ? [
      counts.attention && attentionLabel(counts.attention),
      counts.running && counts.running+" working",
      counts.updates && updateLabel(counts.updates),
    ].filter(Boolean).join(" · ") : String(counts.attention+counts.running+counts.updates);
    return {...project, labelCounts:label, now:counts};
  });
}

export function attentionLabel(n:number) {
  return n === 1 ? "1 needs attention" : n+" need attention";
}

export function updateLabel(n:number) {
  return n+" ready";
}

export function countSidebarWorking(
  builder: BuilderSummary | null | undefined,
  andon: Pick<AndonBoardModel, "inFlight">,
): number {
  const pulse = builderPulse(builder);
  const coveredAgentIds = new Set<string>();
  const coveredIssueRefs = new Set<string>();
  let knownActiveUnits = 0;
  if (builder?.reachable) {
    for (const unit of builder.codingUnits ?? []) {
      if (unit.signal === "stopped" || unit.signal === "decision") continue;
      knownActiveUnits += 1;
      if (unit.issueRef) coveredIssueRefs.add(unit.issueRef);
      for (const agent of unit.agents) {
        coveredAgentIds.add(agent.id);
      }
    }
  }
  let extraWorking = 0;
  const seenExtraIssues = new Set<string>();
  for (const row of andon.inFlight) {
    if (row.station !== "working") continue;
    if (row.agentId && coveredAgentIds.has(row.agentId)) continue;
    if (row.issueRef && (coveredIssueRefs.has(row.issueRef) || seenExtraIssues.has(row.issueRef))) {
      continue;
    }
    if (row.issueRef) seenExtraIssues.add(row.issueRef);
    extraWorking += 1;
  }
  const benchWorking = pulse?.coding ?? 0;
  const unidentifiedBench = Math.max(0, benchWorking - knownActiveUnits);
  return knownActiveUnits + Math.max(unidentifiedBench, extraWorking);
}

export function sidebarCounts(input: Parameters<typeof buildAndonBoard>[0],
    viewer: {state:Parameters<typeof buildCatchupBoard>[0]["catchupState"]; marks: Marks}) {
  const model = buildCatchupBoard({...input,andon:buildAndonBoard(input),catchupState:viewer.state});
  return focusBoard(model,viewer.marks,"now").now;
}

export function sidebarRowCounts(input: Parameters<typeof buildAndonBoard>[0],
    viewer: {state:Parameters<typeof buildCatchupBoard>[0]["catchupState"]; marks: Marks}) {
  const andon = buildAndonBoard(input);
  const model = buildCatchupBoard({...input,andon,catchupState:viewer.state});
  const now = focusBoard(model,viewer.marks,"now").now;
  return {...now, working: countSidebarWorking(input.builder, andon)};
}
