import type { CardTone, RunThreadSnapshot, RunWorkerSession } from "../shared/paseo-threads";

export const stations = ["Claim", "Code", "Verify", "Review", "Publish", "Land"] as const;
type Station = typeof stations[number];
const stageMap = new Map<string, Station>([
  ["queued", "Claim"], ["claiming", "Claim"], ["preparing", "Claim"],
  ["coding", "Code"], ["packaging", "Code"],
  ["verification_queued", "Verify"], ["verifying", "Verify"], ["checking", "Verify"],
  ["review_queued", "Review"], ["reviewing", "Review"],
  ["publish_queued", "Publish"], ["publishing", "Publish"], ["publication_retry", "Publish"],
  ["publication_attention", "Publish"], ["ready", "Publish"], ["pr_open", "Publish"],
  ["merged", "Land"], ["landing", "Land"],
]);

const stopped = new Set(["needs_you", "failed", "interrupted", "publication_attention",
  "ready", "pr_open", "closed", "cancelled", "merged", "done"]);
const failed = new Set(["fail", "failed", "changes", "escalate", "error"]);
export const roleLabel = (role: string) => role === "implement" ? "Coder"
  : role === "review" ? "Reviewer" : role.replaceAll("_", " ");

function time(value?: string | null) {
  const ms = Date.parse(value ?? "");
  return Number.isFinite(ms) ? ms : null;
}

export function duration(from: number | null, to: number | null) {
  if (from == null || to == null || to < from) return "—";
  const sec = Math.floor((to - from) / 1000);
  if (sec >= 3600) return Math.floor(sec / 3600) + "h " + Math.floor(sec / 60) % 60 + "m";
  return sec < 60 ? sec + "s" : Math.floor(sec / 60) + "m " + String(sec % 60).padStart(2, "0") + "s";
}

export interface Leg {
  station: Station;
  attempt: number;
  start: number | null;
  end: number | null;
  paused: boolean;
  steps: string[];
  outcome: string;
  tone: CardTone;
}

function milestones(s: RunThreadSnapshot) {
  const rows = s.history?.milestones.length ? [...s.history.milestones]
    : s.events.map(e => ({ attempt: e.attempt, stage: e.stage, stamp: e.created }));
  const last = rows.at(-1);
  if (last?.attempt !== s.attempt || last.stage !== s.stage) {
    rows.push({ attempt: s.attempt, stage: s.stage, stamp: s.updated });
  }
  return rows;
}

interface LaneTime {
  label: string;
  start: number | null;
  end: number | null;
}

export function hasHandoff(prev: LaneTime | undefined, next: LaneTime) {
  return !!prev && prev.label !== next.label && prev.end != null &&
    next.start != null && prev.end <= next.start;
}

function workerTone(worker: RunWorkerSession, active: boolean): CardTone {
  if (active) return "active";
  if (failed.has(worker.status) || failed.has(worker.outcome ?? "")) return "danger";
  if (worker.status === "needs_input" || worker.status === "needs_you") return "warning";
  return worker.status === "done" ? "success" : "muted";
}

function isActive(worker: RunWorkerSession, s: RunThreadSnapshot) {
  if (worker.attempt !== s.attempt || !["starting", "running"].includes(worker.status)) return false;
  // The answer RPC sets running/answered but retains finished from needs_input.
  if (worker.role === "implement") return s.stage === "coding" && (!worker.finished || worker.outcome === "answered");
  if (worker.finished) return false;
  // A fresh review can run in parallel with verification.
  return !worker.role.includes("review") || s.stage === "checking" || s.stage === "reviewing";
}

function workerSpans(worker: RunWorkerSession, route: Leg[], active: boolean, now: number) {
  const tone = workerTone(worker, active);
  const end = active ? now : time(worker.finished);
  let start = time(worker.started);
  const spans: Array<{ worker: RunWorkerSession; start: number | null; end: number | null; tone: CardTone }> = [];
  if (worker.role === "implement" && start != null && end != null) {
    // One persisted worker can span several questions. Leave each wait unpainted.
    const coding = route.filter(leg => leg.attempt === worker.attempt && leg.station === "Code");
    for (const [i, leg] of coding.entries()) {
      const resume = coding[i + 1]?.start;
      if (!leg.paused || leg.end == null || resume == null ||
          leg.end < start || resume < leg.end || resume > end || resume <= start) continue;
      spans.push({ worker, start, end: leg.end, tone: "warning" });
      start = resume;
    }
    // Older snapshots may retain only the most recent return to coding.
    const resumed = coding.at(-1)?.start;
    if (active && worker.outcome === "answered" && resumed != null && resumed > start && resumed <= now) {
      const pause = time(worker.finished);
      if (pause != null && pause >= start && pause <= resumed) spans.push({ worker, start, end: pause, tone: "warning" });
      start = resumed;
    }
  }
  spans.push({ worker, start, end, tone });
  return spans;
}

export function progress(s: RunThreadSnapshot, now: number) {
  const live = stageMap.has(s.stage) && !stopped.has(s.stage);
  const waiting = s.stage === "needs_you" && !!s.pending_question;
  const origin = time(s.history?.created) ?? time(s.binding.created);
  const end = live || waiting ? now : time(s.updated);
  const route: Leg[] = [];
  for (const m of milestones(s)) {
    const prev = route.at(-1);
    const station = stageMap.get(m.stage);
    const start = time(m.stamp) ?? (m.attempt === 1 && m.stage === "queued" ? origin : null);
    const label = m.stage.replaceAll("_", " ");
    if (prev && prev.attempt === m.attempt && (!station || (prev.station === station && !prev.paused))) {
      if (prev.steps.at(-1) !== label) prev.steps.push(label);
      if (stopped.has(m.stage)) {
        prev.end = start;
        prev.paused = ["needs_you", "failed", "interrupted", "publication_attention"].includes(m.stage);
      }
      continue;
    }
    if (prev && prev.end == null) prev.end = start;
    if (station) route.push({ station, attempt: m.attempt, start, end: null,
      steps: [label], outcome: "", tone: "muted", paused: m.stage === "publication_attention" });
  }
  const current = route.at(-1);
  if (current && current.end == null) current.end = end;
  const active = live ? s.attempts.filter(worker => isActive(worker, s)) : [];
  const spans = s.attempts.flatMap(worker => workerSpans(worker, route, active.includes(worker), now));

  for (const [i, leg] of route.entries()) {
    const { attempt, station } = leg;
    const next = route.slice(i + 1).find(l => l.station === station && l.attempt === attempt);
    const repeated = route.slice(0, i).some(l => l.station === station && l.attempt === attempt);
    // Assign activity once, even when a question sends the same worker back to coding.
    const belongs = (started: number | null) => {
      if (started == null) return !next;
      return (!repeated || leg.start == null || started >= leg.start) &&
        (!next || (next.start != null && started < next.start));
    };
    const here = leg === current && attempt === s.attempt;
    const rounds = s.history?.rounds.filter(r => r.attempt === attempt && belongs(time(r.started)) &&
      (station === "Review" ? r.kind === "review" : station === "Verify" && r.kind !== "review")) ?? [];
    for (const r of rounds) {
      const elapsed = duration(time(r.started), time(r.finished));
      leg.steps.push([r.kind, r.outcome, elapsed === "—" ? null : elapsed].filter(Boolean).join(" · "));
    }
    const workers = spans.filter(({ worker, start, end }) => {
      if (worker.attempt !== attempt || !belongs(start)) return false;
      if (worker.role === "implement") return station === "Code";
      if (!worker.role.includes("review")) return false;
      if (station === "Review") return true;
      // Checking can include parallel review. A reviewer starting at the
      // handoff to Review belongs only to that next station.
      if (station !== "Verify" || !leg.steps.includes("checking")) return false;
      if (here && active.includes(worker)) return true;
      return start != null && leg.end != null && start < leg.end &&
        (end != null ? leg.start != null && end > leg.start : active.includes(worker));
    });
    for (const { worker, tone } of workers) {
      const state = tone === "warning" ? "waiting for input" : tone === "active" ? worker.status : worker.outcome || worker.status;
      leg.steps.push([roleLabel(worker.role), worker.model || worker.provider, state].join(" · "));
    }
    const events = s.events.filter(e => e.attempt === attempt && belongs(time(e.created)) && stageMap.get(e.stage) === station);
    for (const e of events.slice(-4)) if (e.summary && !leg.steps.includes(e.summary)) leg.steps.push(e.summary);
    const latest = next || attempt !== s.attempt ? null
      : station === "Verify" ? s.checks_status : station === "Review" ? s.review_status : null;
    const verdict = rounds.at(-1)?.outcome ?? latest;
    const problem = verdict && failed.has(verdict) ? verdict : null;
    if (here && !live) {
      leg.tone = waiting || s.stage === "needs_you" ? "warning"
        : ["cancelled", "closed"].includes(s.stage) ? "muted"
        : ["done", "merged", "ready", "pr_open"].includes(s.stage) ? "success" : "danger";
      leg.outcome = waiting ? "Waiting for your answer" : problem ?? s.stage.replaceAll("_", " ");
    } else if (here) {
      leg.tone = "active";
      leg.outcome = s.stage.replaceAll("_", " ");
    } else if (problem || leg.paused) {
      // A quick pass cannot discharge a full verification failure.
      const kind = rounds.at(-1)?.kind;
      const later = s.history?.rounds.filter(r => r.attempt > attempt &&
        (r.kind === kind || (kind === "quick" && r.kind === "full")));
      const recovered = !!problem && later?.at(-1)?.outcome === "pass";
      leg.tone = recovered ? "muted" : "warning";
      leg.outcome = [problem ?? "Stopped", recovered ? "passed on retry"
        : s.attempt > attempt ? "retried" : next ? "resumed" : null].filter(Boolean).join(" · ");
    } else {
      leg.tone = verdict === "pass" ? "success" : "muted";
      leg.outcome = verdict || workers.at(-1)?.worker.outcome || (station === "Claim" ? "Claimed" : leg.steps[0]);
    }
  }

  const future = live && current ? stations.slice(stations.indexOf(current.station) + 1) : [];
  const bars = spans.map(({ worker, start, end, tone }) => ({
    label: roleLabel(worker.role), detail: worker.model || worker.provider, attempt: worker.attempt,
    start, end, tone,
  }));
  for (const leg of route) {
    if (bars.some(b => b.attempt === leg.attempt &&
      (leg.station === "Code" && b.label === "Coder" || leg.station === "Review" && /review/i.test(b.label)))) continue;
    bars.push({ label: leg.station === "Verify" ? "Checks" : "Order Up", detail: leg.station,
      start: leg.start, end: leg.end, attempt: leg.attempt, tone: leg.tone });
  }
  bars.sort((a, b) => (a.start ?? Infinity) - (b.start ?? Infinity));
  const handoffs = bars.filter((bar, i) => hasHandoff(bars[i - 1], bar)).length;
  return { route, future, bars, handoffs, active, live, waiting, origin, end,
    elapsed: duration(origin, end), timer: waiting ? duration(time(s.pending_question?.created), now)
      : live ? duration(current?.start ?? origin, now) : duration(origin, end) };
}
export type Progress = ReturnType<typeof progress>;
