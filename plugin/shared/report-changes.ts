// Compare only states actually present in two dated observations.
import type {Observation} from "./report";

type State = "Firing" | "Pending" | "Failing" | "Unavailable" | "Ready" | "Normal";
type Signal = {monitor:string; service:string; name:string; state:State; observed:number; privateSample:boolean};
type Report = {observed:string; observations:Observation[]};
export type ChangeKind = "First seen" | "Changed" | "Recovered" | "No fresh reading" | "Seen again";
export type ReportChange = {kind:ChangeKind; service:string; signal:string; detail:string};

const stateRank:State[]=["Normal","Ready","Unavailable","Pending","Failing","Firing"];
const adverse=(state:State|undefined)=>!!state && state!=="Ready" && state!=="Normal";

function signals(report:Report) {
  const result = new Map<string,Signal>();
  const times = new Map<string,number>();
  const privateMonitors = new Set<string>();
  for (const item of report.observations) {
    const stamp = item.lines.find(line=>line.startsWith("Private observation: "));
    const observed = Date.parse(stamp ? stamp.slice("Private observation: ".length).replace(/\.$/,"") : report.observed);
    // Earlier reports placed the project between the service and location.
    const project = /\[([A-Z][A-Z0-9]*)\]/.exec(item.name);
    const service = item.name.replace(/\s*\[[A-Z][A-Z0-9]*\]/,"").trim();
    const monitor = JSON.stringify([project?.[1],service]);
    times.set(monitor,Math.max(times.get(monitor) ?? -Infinity,observed));
    if (stamp) privateMonitors.add(monitor);
    const add = (type:string,name:string,state:State) => {
      const key = JSON.stringify([project?.[1],service,type,name]);
      const prior=result.get(key);
      // Compare the latest sample. At the same instant prefer the adverse state.
      if (!prior || observed>prior.observed || (observed===prior.observed && stateRank.indexOf(state)>stateRank.indexOf(prior.state)))
        result.set(key,{monitor,service,name,state,observed,privateSample:!!stamp});

    };
    const first = item.lines[0] || "";
    if (/^(?:readiness failing|not ready\b|check failed\b)/i.test(first)) add("probe","Readiness","Failing");
    else if (/^(?:readiness passing|ready\b)/i.test(first)) add("probe","Readiness","Ready");
    else if (/^(?:readiness (?:unknown|not covered)|access restricted|check unavailable|unreachable)/i.test(first))
      add("probe","Readiness","Unavailable");
    for (const line of item.lines) {
      const match=/^(firing|alerting|pending|normal|resolved):\s*(.+?)(?:\s+\([^()]*\))?\.?$/i.exec(line);
      if (!match) continue;
      const state = match[1].toLowerCase();
      add("alert",match[2],state==="pending"?"Pending":state==="firing"||state==="alerting"?"Firing":"Normal");
    }
  }
  return {result,times,privateMonitors};
}

export function compareReports(previous:Report,current:Report):ReportChange[] | null {
  const {result:before,times,privateMonitors}=signals(previous), now=signals(current);
  const after=now.result, baseline=Date.parse(previous.observed);
  if (!Number.isFinite(baseline) || !before.size) return null;
  const changes: ReportChange[]=[];
  for (const key of new Set([...after.keys(),...before.keys()])) {
    const old=before.get(key), latest=after.get(key);
    const known=latest || old!;
    const previousTime=times.get(known.monitor) ?? baseline;
    const fresh=latest && Number.isFinite(latest.observed) && latest.observed>Math.max(previousTime,baseline) &&
      latest.observed<=Date.parse(current.observed) &&
      latest.observed===now.times.get(known.monitor) &&
      (!(privateMonitors.has(known.monitor) || now.privateMonitors.has(known.monitor)) || latest.privateSample);
    const missingProbe=old?.name==="Readiness" && !fresh;
    if (!missingProbe && !adverse(old?.state) && !adverse(latest?.state)) continue;
    let kind:ChangeKind, detail:string;
    if (!fresh) {
      kind="No fresh reading"; detail=old ? "Previously "+old.state.toLowerCase() : "No newer observation";
    } else if (!adverse(old?.state)) {
      kind="First seen"; detail=latest.state;
    } else if (old!.state===latest.state) {
      kind="Seen again"; detail=latest.state;
    } else {
      kind=(latest.state==="Ready" && old!.state==="Failing") || latest.state==="Normal" ? "Recovered" : "Changed";
      detail=old!.state+" → "+latest.state;
    }
    changes.push({kind,service:known.service,signal:known.name,detail});
  }
  return changes;
}
