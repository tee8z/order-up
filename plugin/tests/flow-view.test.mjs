import assert from "node:assert/strict";
import test from "node:test";
import {attemptLabel, retryAllowed, age, capacity, firstTarget, load, notQueued, queueLine, reworkReason, routeReworkSummary,
  stationOldestAge, stationSignal, targetConfigState, ticketLine, ticketRefireNote, ticketSignal,
  unconfiguredPaseoProjects} from "../client/flow-view.ts";

const NOW = Date.parse("2026-12-04T03:00:00Z");
const ticket = (state, extra = {}) => ({runId:state + Math.random(), issueRef:"DEMO-1", title:"Pilot", state,
  waiting:state === "waiting", attempt:1, attempts:3, since:"2026-12-04T02:00:00Z",
  started:"2026-12-03T21:00:00Z", failedCheck:null, placed:true, summary:"", ...extra});

test("a station signals its most urgent ticket, and says idle when empty", () => {
  assert.equal(stationSignal({tickets:[ticket("moving"), ticket("stopped")]}).word, "Stopped");
  assert.equal(stationSignal({tickets:[ticket("moving"), ticket("decision")]}).word, "Your call");
  assert.equal(stationSignal({tickets:[ticket("waiting"), ticket("moving")]}).word, "Moving");
  assert.deepEqual(stationSignal({tickets:[]}), {symbol:"·", word:"Idle", tone:"muted"});
});

test("every signal carries a symbol and a word, not colour alone", () => {
  for (const state of ["moving", "waiting", "decision", "stopped", "stopping", "done", "cancelled", "closed"]) {
    const signal = ticketSignal({state});
    assert.ok(signal.symbol.length > 0 && signal.word.length > 0, state);
  }
  assert.equal(ticketSignal({state:"something new"}).word, "Unknown");
  assert.equal(ticketSignal({state:"cancelled"}).word, "Cancelled");
  assert.equal(stationSignal({tickets:[ticket("cancelled"), ticket("waiting")]}).word, "Waiting");
});

test("age is coarse, because stages last minutes to days", () => {
  assert.equal(age("2026-12-04T02:59:40Z", NOW), "<1m");
  assert.equal(age("2026-12-04T02:15:00Z", NOW), "45m");
  assert.equal(age("2026-12-03T21:32:07+00:00", NOW), "5h");
  assert.equal(age("2026-11-29T22:28:29+00:00", NOW), "4d");
  assert.equal(age(null, NOW), null);
});

test("stationOldestAge picks the oldest on-route ticket dwell age", () => {
  assert.equal(stationOldestAge({id:"coding", label:"Coding", tickets:[]}, NOW), null);
  assert.equal(
    stationOldestAge({
      id:"coding",
      label:"Coding",
      tickets:[
        ticket("moving", {since:"2026-12-04T02:45:00Z"}),
        ticket("moving", {since:"2026-12-04T02:10:00Z"}),
        ticket("moving", {since:"2026-12-03T12:00:00Z", offRoute:{key:"other", name:"Other", origin:"custom"}}),
      ],
    }, NOW),
    "50m",
  );
});

test("the queue in front of a station says how many wait and the oldest wait", () => {
  const station = {id:"verification", label:"Verification", tickets:[
    ticket("waiting", {since:"2026-12-04T01:00:00Z"}), ticket("waiting", {since:"2026-12-04T02:30:00Z"}),
    ticket("moving")]};
  assert.equal(queueLine(station, NOW), "2 waiting · oldest 2h");
  assert.equal(queueLine({...station, tickets:[ticket("moving")]}, NOW), null);
});

test("a stopped ticket says where it stopped, how long ago, and its attempt", () => {
  const line = ticketLine(ticket("stopped", {failedCheck:"gate", attempt:3, since:"2026-12-03T21:32:07+00:00"}), NOW);
  assert.equal(line, "■ Stopped at gate 5h ago · 6h since queued · attempt 3/3");
  assert.equal(ticketLine(ticket("moving"), NOW), "▶ Moving · 1h here · 6h since queued");
  assert.match(ticketLine(ticket("stopped", {placed:false}), NOW), /where it stopped is not recorded$/);
});

test("a limit reads as in use over allowed, and says full", () => {
  assert.deepEqual(capacity(1, 2), {label:"1/2", full:false});
  assert.deepEqual(capacity(1, 1), {label:"1/1 full", full:true});
});

test("unlimited starts and open PRs show just their counts", () => {
  assert.deepEqual(capacity(9, Number.MAX_SAFE_INTEGER), {label:"9", full:false});
  assert.deepEqual(capacity(0, Number.MAX_SAFE_INTEGER), {label:"0", full:false});
});

test("the first repository shown is the one that needs a person", () => {
  const target = (id, name, tickets) => ({id, name, stations:[{id:"coding", label:"Coding", tickets}]});
  const targets = [target("coordinator", "Coordinator", [ticket("moving"), ticket("moving")]),
    target("demo", "Demo", [ticket("stopped")]), target("oracle", "Oracle", [])];
  assert.equal(firstTarget(targets, null).id, "demo");
  assert.equal(firstTarget(targets, "oracle").id, "oracle");
  assert.equal(firstTarget(targets, "retired").id, "demo");
  assert.equal(firstTarget([], null), null);
  assert.deepEqual(load(targets[1]), {inFlight:1, stopped:1, decisions:0});
});

test("open tracker work with no run is the inventory in front of the route", () => {
  const rows = [{issueRef:"DEMO-46", title:"Trial", status:"active", runId:null, tracked:true},
    {issueRef:"DEMO-1", title:"Pilot", status:"active", runId:"r", tracked:true},
    {issueRef:"DEMO-2", title:"Done", status:"done", runId:null, tracked:true},
    {issueRef:"DEMO-3", title:"Gone", status:null, runId:null, tracked:false}];
  assert.deepEqual(notQueued(rows).map(row => row.issueRef), ["DEMO-46"]);
});

test("routeReworkSummary identifies send-back loop and counts refired and at-risk orders", () => {
  const stations = [
    {id:"queued", label:"Queued", type:"software.queue", tickets:[]},
    {id:"coding", label:"Coding", type:"software.build", tickets:[ticket("moving", {attempt:2, attempts:3})]},
    {id:"verification", label:"Verification", type:"software.verify", tickets:[ticket("stopped", {failedCheck:"test"})]},
    {id:"review", label:"Review", type:"software.review", tickets:[]},
    {id:"decision", label:"Your call", type:"software.decision", tickets:[ticket("decision")]},
    {id:"pr", label:"Pull request", type:"software.publish", tickets:[]},
    {id:"merged", label:"Merged", type:"software.merge", tickets:[ticket("done", {attempt:3})]},
  ];
  assert.equal(reworkReason(stations[2]), "failed gate");
  assert.equal(reworkReason(stations[3]), "changes requested");
  assert.equal(reworkReason(stations[4]), "sent back");
  assert.equal(reworkReason(stations[1]), null);

  const summary = routeReworkSummary(stations);
  assert.equal(summary.hasLoop, true);
  assert.equal(summary.targetLabel, "Coding");
  assert.deepEqual(summary.sourceLabels, ["Verification", "Review", "Your call"]);
  assert.equal(summary.buildIndex, 1);
  assert.equal(summary.lastSourceIndex, 4);
  // Done tickets with attempt > 1 do not count as active refires.
  assert.equal(summary.refiredCount, 1);
  assert.equal(summary.atRiskCount, 2);

  assert.equal(
    ticketRefireNote(stations[1].tickets[0], stations[1])?.text,
    "↩︎ Refired · attempt 2/3",
  );
  assert.match(
    ticketRefireNote(stations[2].tickets[0], stations[2])?.text ?? "",
    /Retry returns to Coding \(failed gate\)/,
  );
  assert.equal(ticketRefireNote(ticket("moving"), stations[1]), null);
});

test("targetConfigState separates unconfigured targets from configured and stale-error targets", () => {
  assert.equal(
    targetConfigState({checksRead:null, checksError:"no .order-up.toml", stations:[{checks:[]}]}),
    "unconfigured",
  );
  assert.equal(
    targetConfigState({checksRead:"2026-12-10T02:00:00Z", checksError:"network error", stations:[]}),
    "stale_error",
  );
  assert.equal(
    targetConfigState({checksRead:"2026-12-10T02:00:00Z", checksError:null, stations:[]}),
    "configured",
  );
});

test("unconfiguredPaseoProjects keeps only projects not enrolled in targets", () => {
  const paseo = [
    {key:"example", label:"example"},
    {key:"homelab", label:"homelab"},
    {key:"orderup", label:"orderup"},
    {key:"sole-writer", label:"sole-writer"},
    {key:"demo", label:"demo"},
  ];
  const targets = [
    {id:"coordinator", name:"Demo Suite · Coordinator", project:"FCAST", repository:"example/coordinator"},
    {id:"order-up", name:"order up", project:"LAB", repository:"example/order-up"},
    {id:"demo", name:"Demo", project:"DEMO", repository:"example/demo"},
  ];
  assert.deepEqual(
    unconfiguredPaseoProjects(paseo, targets).map(p => p.key),
    ["homelab", "sole-writer"],
  );
});

// iOS draws a bare U+21A9 as a blue emoji button. Every refire arrow in the plugin
// carries U+FE0E (text presentation) so it takes the theme color like the text around it.
test("every refire arrow asks for text presentation, not the emoji glyph", async () => {
  const {readdir, readFile} = await import("node:fs/promises");
  for (const dir of ["../client/", "../shared/"]) {
    const root = new URL(dir, import.meta.url);
    for (const name of await readdir(root)) {
      if (!/\.tsx?$/.test(name)) continue;
      const source = await readFile(new URL(name, root), "utf8");
      assert.doesNotMatch(source, /↩(?!︎)/, name + " has a bare refire arrow");
    }
  }
});

test("server retry decisions override legacy limits in both directions", () => {
  assert.equal(retryAllowed({attempt:4, canRetry:true}), true);
  assert.equal(retryAllowed({attempt:1, canRetry:false}), false);
  assert.equal(retryAllowed({attempt:2}), true);
  assert.equal(retryAllowed({attempt:3}), false);
  assert.equal(retryAllowed({attempt:3, attempts:4}), true);
  assert.equal(attemptLabel({attempt:4, attemptLabel:"2/3"}), "attempt 2/3");
});

test("fix rounds refire without consuming a coding attempt", () => {
  const fix = ticket("moving", {fixRound:3});
  assert.match(ticketLine(fix, NOW), /fix round 3\/3/);
  assert.match(ticketRefireNote(fix, {id:"coding"}).text, /Refired · fix round 3\/3/);
  assert.equal(routeReworkSummary([{id:"coding", label:"Coding", tickets:[fix]}]).refiredCount, 1);
});
