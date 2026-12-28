import {hasBlockingBlock, type CatchupCard} from "../shared/catchup";
import {filterCatchupBoardModel, type CatchupBoardModel} from "./catchup-view";

export const sections = ["now", "waiting", "maintenance", "earlier", "history"] as const;
export type Section = typeof sections[number];
export type Mark = {revision:string; until:number | null};
export type Marks = ReadonlyMap<string, Mark>;

export function canDefer(card: CatchupCard): boolean {
  return card.bucket === "ready_to_check" && card.canCheck && !card.passHead &&
    card.statusTone !== "danger" && !hasBlockingBlock(card.blocks);
}

function revision(card: CatchupCard): string {
  return JSON.stringify([card.runId, card.agentId, card.watermarkId, card.activityMs,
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
  const counts = {now:0,waiting:0,maintenance:0,earlier:0,history:0};
  const visible = new Set<string>();
  let activity = 0;
  const recent: CatchupCard[] = [];
  for (const card of model.cards) {
    activity = Math.max(activity,card.activityMs || 0);
    const mark = marks.get(card.key);
    let group: Section = card.section ?? "now";
    if (card.bucket === "done_today") {
      group = "history";
      recent.push(card);
    } else if (canDefer(card) && mark && mark.revision === revision(card)) {
      if (mark.until === null) group = "history";
      else if (mark.until > model.nowMs) group = "waiting";
    } else if (card.bucket === "ready_to_check" && !card.unseen && !hasBlockingBlock(card.blocks)) {
      group = "waiting";
    }
    counts[group]++;
    if (group === section) visible.add(card.key);
  }
  return {counts,activity,recent:recent.sort((a,b)=>b.activityMs-a.activityMs).slice(0,3),
    model:filterCatchupBoardModel(model,null,visible)};
}
