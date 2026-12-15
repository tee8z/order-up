import type {Delivery} from "../shared/delivery";

const signals={
  done:["✓","Done","statusSuccess"], merged:["✓","Merged","statusSuccess"],
  needs_call:["!","Your call","statusWarning"], discussing:["…","In discussion","accent"],
  blocked:["Ⅱ","Waiting","foregroundMuted"], failed:["×","Failed","statusDanger"],
  cancelled:["×","Cancelled","foregroundMuted"], closed:["–","Closed","foregroundMuted"],
  planned:["○","Planned","foregroundMuted"], todo:["○","Ready","foregroundMuted"],
  queued:["○","Queued","foregroundMuted"], coding:["▶","Building","accent"],
  checking:["▶","Checking","accent"], reviewing:["▶","In review","accent"],
  publishing:["▶","Publishing","accent"], open:["○","Open PR","accent"],
  draft:["○","Draft","foregroundMuted"], active:["▶","Underway","accent"],
  incomplete:["○","Incomplete","foregroundMuted"],
  unknown:["?","Unknown","foregroundMuted"],
} as const;
type Signal=keyof typeof signals;
const trackerSignals:Record<string,Signal>={
  completed:"done",backlog:"planned",waiting:"blocked",
  unavailable:"unknown",
};
const runningSignals:Record<string,Signal>={
  claiming:"queued",queued:"queued",verification_queued:"queued",review_queued:"queued",publish_queued:"queued",
  preparing:"coding",coding:"coding",packaging:"coding",checking:"checking",reviewing:"reviewing",
  publishing:"publishing",publication_retry:"queued",pr_open:"open",
  ready:"needs_call",needs_you:"needs_call",failed:"needs_call",interrupted:"needs_call",publication_attention:"needs_call",
};

const terminal=new Set<Signal>(["done","cancelled","closed","merged","failed"]);
function signalFor(state:string|undefined):Signal {
  if(!state) return "unknown";
  if(Object.hasOwn(trackerSignals,state)) return trackerSignals[state];
  return Object.hasOwn(signals,state)?state as Signal:"unknown";
}

export function logbookSummary(data:Delivery|undefined, boardState?:string, issueRef?:string, runStage?:string) {
  const board=signalFor(boardState), measured=signalFor(data?.state);
  const mismatch=board!=="unknown" && measured!=="unknown" && board!==measured &&
    (terminal.has(board) || terminal.has(measured));
  let key=board==="unknown"?measured:board;
  if(key==="active" || key==="planned" || key==="todo") {
    if(runStage) {
      // Inbox detail supplies the newest run, including a completed run that superseded an older hold.
      if(Object.hasOwn(runningSignals,runStage)) key=runningSignals[runStage];
    } else if(data && !mismatch && issueRef) {
      // The ledger emits attempts in order within each run. A retry supersedes its previous stage.
      const latest=new Map(data.attempts.filter(a=>a.ref===issueRef).map(a=>[a.run,a]));
      const current=[...latest.values()].filter(a=>a.end===null && Object.hasOwn(runningSignals,a.state));
      if(current.length===1) key=runningSignals[current[0].state];
    }
  }
  return {signal:signals[key],elapsed:mismatch?null:data?.elapsed??null,mismatch};
}
