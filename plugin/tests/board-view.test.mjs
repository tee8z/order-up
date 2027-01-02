import assert from "node:assert/strict";
import test from "node:test";
import {UNFILED, actionLabel, activeTurn, agentsOf, attempts, badge, chip, everyRow, filedUnder, handStarted, marks, missingAttemptThreads, moving, note, placeOf, pullNumber, rank, runOf, runStageLabel, sidebarDirectory, sidebarLabel, sidebarPlace, signal, stageLabel, took, wantsOwner, working} from "../client/board-view.ts";

const STAGES = ["shaping","coding","verifying","review","pr","merged","live"];
const track = (stage) => ({stage, index:STAGES.indexOf(stage), stages:STAGES});
const row = (stage, extra = {}) => ({track:track(stage), needsYou:false, deployedTo:null,
  prs:[], attempt:1, tracked:true, ...extra});
const agent = (id, extra = {}) => ({id, provider:"claude", status:"running",
  requiresAttention:false, attentionReason:null, labels:{}, ...extra});

test("a hand-filed chat, its worker and its reviewer map to one ticket on their own host", () => {
  const filed = agent("hand", {hostId:"builder", status:"idle", metadata:{"order-up":{workstream:"LAB-17"}}});
  const worker = (hostId, issue, project) => agent("worker", {hostId,
    labels:{"order-up.workstream":issue, "order-up.project":project, "order-up.title":"Ticket%20title"}});
  const other = worker("another", "LAB-17", "Other%20repo");
  const workers = [worker("builder", "LAB-17", "Lab%20repo"), other,
    worker("another", "LAB-88", "Second"), worker("another", "OPS-3", "Second")];
  const directory = sidebarDirectory("builder", [{label:"Home Lab",
    workstreams:[{issueRef:"LAB-17", title:"Pilot", runId:"current", status:"active", tracked:true}]}], workers.map(a => ({key:sidebarLabel(a)})));
  const place = {project:"Lab repo", issue:"LAB-17", title:"Pilot"};
  assert.deepEqual(sidebarPlace(filed, directory), place);
  assert.deepEqual(sidebarPlace(workers[0], directory), place);
  assert.deepEqual(sidebarPlace({...filed, labels:{"kitchen.run":"current"}}, directory), place);
  assert.deepEqual(sidebarPlace({...filed, hostId:"another"}, directory),
    {project:"Other repo", issue:"LAB-17", title:"Ticket title"});
  assert.deepEqual(sidebarPlace({...filed, hostId:"offline"}, directory),
    {project:"LAB", issue:"LAB-17", title:""});
  assert.equal(sidebarPlace({...filed, labels:{"order-up.run":"unrelated"}}, directory), null);
  assert.equal(sidebarPlace({...filed, metadata:{}}, directory), null);
  assert.equal(sidebarPlace(workers[2], directory).project, "Second");
  assert.equal(sidebarPlace(workers[3], directory).project, "Second");
});

test("an open ticket keeps one sidebar entry when all its attempt threads are archived", () => {
  const run = {issueRef:"LAB-17", title:"Pilot", runId:"current", status:"active", tracked:true};
  const directory = sidebarDirectory("builder", [{label:"Lab", workstreams:[run, run,
    {...run, issueRef:"LAB-18", status:"done"}, {...run, issueRef:"LAB-19", tracked:false},
    {...run, issueRef:"LAB-20", runId:null}]}], []);
  assert.deepEqual([...directory.retained.get("Lab")], [["LAB-17", {title:"Pilot", runIds:["current"]}]]);
  const history = [{runId:"old", attempt:1, agentIds:["previous"]},
    {runId:"current", attempt:1, agentIds:["one","one","review"]},
    {runId:"current", attempt:2, agentIds:["two"]}];
  assert.deepEqual(missingAttemptThreads(["current"], history, [{id:"two"}]),
    [{id:"one", attempt:1}, {id:"review", attempt:1}]);
});

test("a ticket's check runs and PR follow-ups keep their threads on that ticket", () => {
  const row = {issueRef:"DEMO-9", title:"Signup", runId:"parent", status:"active", tracked:true,
    laneRuns:["follow-up", "gate"]};
  const checksOnly = {issueRef:"DEMO-5", title:"Baseline", runId:null, status:"backlog", tracked:true,
    laneRuns:["gate-5"]};
  const directory = sidebarDirectory("builder", [{label:"Demo", workstreams:[row, checksOnly]}], []);
  // A follow-up's reviewer carries only its run label, and still lands on the ticket.
  const reviewer = agent("r", {hostId:"builder", labels:{"order-up.run":"follow-up"}});
  assert.deepEqual(sidebarPlace(reviewer, directory), {project:"Demo", issue:"DEMO-9", title:"Signup"});
  assert.deepEqual(directory.retained.get("Demo").get("DEMO-9").runIds, ["parent", "follow-up", "gate"]);
  assert.deepEqual(directory.retained.get("Demo").get("DEMO-5").runIds, ["gate-5"],
    "a ticket with only check runs keeps its saved attempts");
  const history = [{runId:"parent", attempt:1, agentIds:["coder"]}, {runId:"follow-up", attempt:1, agentIds:["fixer"]},
    {runId:"other", attempt:1, agentIds:["elsewhere"]}];
  assert.deepEqual(missingAttemptThreads(["parent", "follow-up"], history, []),
    [{id:"coder", attempt:1}, {id:"fixer", attempt:1}]);
  const groups = [{key:"follow-up", items:["fixer"]}, {key:"parent", items:["coder"]}];
  assert.deepEqual(agentsOf("parent", groups, "DEMO-9", row.laneRuns), ["coder", "fixer"]);
  const placed = [{...row, stage:"pr", needsYou:false, attempt:1}];
  assert.equal(placeOf("follow-up", placed).issueRef, "DEMO-9");
});

test("a track renders as what is done, where it is, and what is ahead", () => {
  const marked = marks(track("verifying"));
  assert.deepEqual(marked.map(m => m.state),
    ["done","done","here","ahead","ahead","ahead","ahead"]);
  assert.equal(marked[2].label, "Verifying");
});

test("a stage the board does not know still renders, at the start", () => {
  assert.deepEqual(marks({stage:"shipped", index:0, stages:STAGES}).map(m => m.state),
    ["ahead","ahead","ahead","ahead","ahead","ahead","ahead"]);
  assert.equal(stageLabel("shipped"), "shipped");
});

test("a row says the most specific true thing and never two things", () => {
  assert.deepEqual(signal(row("coding")), {label:"Coding", attention:false});
  assert.deepEqual(signal(row("pr", {prs:["https://github.com/example/order-up/pull/512"]})),
    {label:"PR #512", attention:false});
  assert.deepEqual(signal(row("live", {deployedTo:"production"})),
    {label:"Live · production", attention:false});
  assert.deepEqual(signal(row("merged")), {label:"Merged", attention:false});
});

test("a row needing the owner keeps its position and is marked", () => {
  const stuck = row("coding", {needsYou:true, attempt:2});
  assert.deepEqual(signal(stuck), {label:"Coding", attention:true});
  assert.equal(note(stuck), "needs you · attempt 2");
});

test("a pull request with no number is still shown as itself", () => {
  assert.equal(pullNumber("https://example.test/review/9"), "https://example.test/review/9");
});

test("a retry and work closed in the tracker are both said once", () => {
  assert.equal(note(row("coding")), null);
  assert.equal(note(row("coding", {needsYou:true})), "needs you");
  assert.equal(note(row("coding", {attempt:3})), "attempt 3");
  assert.equal(note(row("merged", {tracked:false})), "closed in the tracker");
  assert.equal(note(row("merged", {attempt:2, tracked:false})), "attempt 2 · closed in the tracker");
});

test("an agent chip says who is working, or what it wants", () => {
  assert.deepEqual(chip(agent("a")), {label:"claude · running", attention:false});
  assert.deepEqual(chip(agent("a", {provider:"antigravity", model:"gemini-4-neon"})),
    {label:"antigravity · gemini-4-neon · running", attention:false});
  assert.deepEqual(chip(agent("a", {requiresAttention:true, attentionReason:"permission"})),
    {label:"claude · wants permission", attention:true});
  assert.deepEqual(chip(agent("a", {requiresAttention:true, attentionReason:"finished"})),
    {label:"claude · turn finished", attention:true});
  assert.equal(chip(agent("a", {requiresAttention:true, attentionReason:null})).label,
    "claude · wants you");
});

test("an agent is grouped by the run it carries, and otherwise as unfiled", () => {
  assert.equal(runOf(agent("a", {labels:{"order-up.run":"run-1"}})), "run-1");
  assert.equal(runOf(agent("b")), UNFILED);
  assert.equal(runOf(agent("c", {labels:{"order-up.run":""}})), UNFILED);
});

test("a session started before the rename is still placed on the board", () => {
  assert.equal(runOf(agent("a", {labels:{"kitchen.run":"run-1"}})), "run-1");
  assert.equal(runOf(agent("b", {labels:{"order-up.run":"run-2", "kitchen.run":"run-1"}})), "run-2",
    "the current name wins where a session carries both");
});

test("a row shows the agents for its own run and no others", () => {
  const groups = [{key:"run-1", items:["a","b"]}, {key:"run-2", items:["c"]},
    {key:UNFILED, items:["d"]}];
  assert.deepEqual(agentsOf("run-1", groups), ["a","b"]);
  assert.deepEqual(agentsOf("run-2", groups), ["c"]);
  assert.deepEqual(agentsOf(null, groups), [], "a row with no run shows no agents");
  assert.deepEqual(agentsOf("run-9", groups), [], "a run with no agent shows none");
});

test("agents somebody started by hand are offered rather than left out", () => {
  assert.deepEqual(handStarted([{key:"run-1", items:["a"]}, {key:UNFILED, items:["d","e"]}]),
    ["d","e"]);
  assert.deepEqual(handStarted([{key:"run-1", items:["a"]}]), []);
});

test("how many attempts a run has had is said only when both numbers are known", () => {
  assert.equal(attempts({attempt:3, attempts:3}), "attempt 3 of 3");
  assert.equal(attempts({attempt:1, attempts:3}), "attempt 1 of 3");
  assert.equal(attempts({attempt:3}), null, "an unknown limit must not be implied");
  assert.equal(attempts({attempts:3}), null, "an issue has no attempts");
});

test("every action the board offers has words a person can act on", () => {
  for (const [action, label] of [["retry","Retry"],["queue","Queue a fresh run"],
      ["publish","Publish draft PR"],["decide","Answer"],["open","Open"]]) {
    assert.equal(actionLabel(action), label);
  }
  assert.equal(actionLabel("something-new"), "Open");
});

test("working shows ongoing activity and permission waits", () => {
  for (const status of ["closed", "idle", "error"]) {
    assert.equal(working(agent("a", {status})), false, status);
  }
  for (const status of ["running", "initializing"]) {
    assert.equal(working(agent("a", {status})), true, status);
  }
  assert.equal(working(agent("a", {status:"idle", attentionReason:"permission"})), true);
  assert.equal(working(agent("a", {status:"idle", attentionReason:"finished"})), false);
  const shell = agent("a", {status:"idle", backgroundWork:{count:2}});
  assert.equal(working(shell), true);
  assert.equal(activeTurn(shell), false);
  assert.equal(chip(shell).label, "claude · 2 background jobs");
});

test("agents are offered attention first, then what is running", () => {
  const wanting = agent("a", {status:"idle", requiresAttention:true, attentionReason:"finished"});
  const busy = agent("b", {status:"running"});
  const quiet = agent("c", {status:"idle"});
  assert.deepEqual([wanting, quiet, busy].sort((x, y) => rank(x) - rank(y)).map(a => a.id),
    ["a","b","c"]);
  assert.equal(wantsOwner(wanting), true);
  assert.equal(wantsOwner(busy), false);
});

test("a run stage reads the same here as it does in the inbox", () => {
  assert.equal(runStageLabel("coding"), "Building the change");
  assert.equal(runStageLabel("needs_you"), "Needs you");
  assert.equal(runStageLabel("cancelled"), "Stopped");
  assert.equal(runStageLabel("something-new"), "something-new", "an unknown stage is shown as it is");
});

test("how long an attempt took is said plainly, or not at all", () => {
  const start = "2026-11-30T19:56:02+00:00";
  assert.equal(took(start, "2026-11-30T19:56:40+00:00"), "38s");
  assert.equal(took(start, "2026-11-30T19:59:13+00:00"), "3m");
  assert.equal(took(start, "2026-11-30T21:30:02+00:00"), "1h 34m");
  assert.equal(took(start, null), null, "order up did not record both ends");
  assert.equal(took(null, start), null);
  assert.equal(took("2026-11-30T19:59:13+00:00", start), null, "time does not run backwards");
});

const placed = (runId, extra = {}) => ({issueRef:"DEMO-1", title:"Document the preflight",
  stage:"coding", needsYou:false, runId, attempt:2, ...extra});

test("an agent is matched to its work by the run it carries", () => {
  const rows = [placed("run-1"), placed("run-2", {issueRef:"DEMO-5"})];
  assert.equal(placeOf("run-2", rows).issueRef, "DEMO-5");
  assert.equal(placeOf("DEMO-5", rows).runId, "run-2");
  assert.equal(placeOf("run-9", rows), null, "a run the board does not hold places nothing");
  assert.equal(placeOf(null, rows), null);
  assert.equal(placeOf(undefined, rows), null);
});

test("a panel asks about one agent, not about which card its work sits under", () => {
  const board = {projects:[{workstreams:[placed("run-1")]}, {workstreams:[placed("run-2")]}],
    unfiled:[placed("run-3")]};
  assert.deepEqual(everyRow(board).map(row => row.runId), ["run-1","run-2","run-3"]);
  assert.deepEqual(everyRow(null), []);
});

test("a workspace row says the stage, and says it louder when it waits on a person", () => {
  assert.deepEqual(badge(placed("review-1", {stage:"review", status:"done"})),
    {label:"Review complete", tone:"muted"});
  assert.deepEqual(signal(row("review", {status:"done"})), {label:"Review complete", attention:false});
  assert.deepEqual(signal(row("review")), {label:"Review", attention:false});
  assert.deepEqual(badge(placed("run-1")), {label:"Coding", tone:"muted"});
  assert.deepEqual(badge(placed("run-1", {needsYou:true, stage:"verifying"})),
    {label:"Verifying", tone:"warning"});
  assert.equal(badge(null), null, "nothing to say is a valid answer");
});

const movable = (id, extra = {}) => ({issueRef:"DEMO-" + id, title:"Work " + id,
  track:track("coding"), needsYou:false, deployedTo:null, prs:[], attempt:1, tracked:true,
  runId:"run-" + id, movedAt:"2026-12-03T00:00:00+00:00", ...extra});
const NOW = Date.parse("2026-12-03T02:00:00+00:00");

test("in motion starts with active work and leaves old blockers in needs you", () => {
  const rows = [movable(1, {movedAt:"2026-11-01T00:00:00+00:00"}),
    movable(2), movable(3, {needsYou:true, movedAt:"2026-11-01T00:00:00+00:00"})];
  const shown = moving(rows, [{key:"run-2", items:["a"]}], NOW);
  assert.deepEqual(shown.map(row => row.issueRef), ["DEMO-2"],
    "old blockers belong in needs you");
  assert.equal(shown.find(row => row.issueRef === "DEMO-1"), undefined,
    "a row that has not moved in a month is not recent");
});

test("work nothing has ever run is not in motion", () => {
  assert.deepEqual(moving([movable(9, {movedAt:null, runId:null})], [], NOW), [],
    "the shaping rows that fill a board are exactly what this leaves out");
});

test("a row an agent is on counts however long ago it moved", () => {
  const stale = movable(4, {movedAt:"2026-01-01T00:00:00+00:00"});
  assert.equal(moving([stale], [{key:"run-4", items:["a"]}], NOW).length, 1);
  assert.equal(moving([stale], [{key:"DEMO-4", items:["a"]}], NOW).length, 1,
    "a hand-started thread filed by issue counts");
  assert.equal(moving([stale], [{key:UNFILED, items:["a"]}], NOW).length, 0,
    "an agent nobody filed is not working this row");
  assert.equal(moving([{...stale, laneRuns:["follow-up-4"]}], [{key:"follow-up-4", items:["a"]}], NOW).length, 1,
    "an agent on the ticket's PR follow-up counts");
});

test("recency is read from when the work moved, not from when it was looked at", () => {
  const justNow = movable(5, {movedAt:"2026-12-03T01:59:00+00:00"});
  const old = movable(6, {movedAt:"2026-11-30T01:00:00+00:00"});
  assert.deepEqual(moving([old, justNow], [], NOW).map(r => r.issueRef), ["DEMO-5"]);
  assert.equal(moving([movable(7, {movedAt:"not a time"})], [], NOW).length, 0);
});

test("an agent somebody filed joins the work they filed it under", () => {
  const filed = agent("a", {metadata:{"order-up":{workstream:"DEMO-1"}}});
  assert.equal(runOf(filed), "DEMO-1");
  assert.equal(filedUnder(filed), "DEMO-1");
  assert.equal(runOf(agent("b", {metadata:{"order-up":{}}})), UNFILED, "filed under nothing is unfiled");
  assert.equal(runOf(agent("c", {metadata:{other:"x"}})), UNFILED);
});

test("the run order up started an agent for outranks where a person filed it", () => {
  const both = agent("a", {labels:{"order-up.run":"run-1"}, metadata:{"order-up":{workstream:"DEMO-9"}}});
  assert.equal(runOf(both), "run-1", "a worker belongs to the run that created it");
});

test("a row shows the agents on its run and the ones filed under it", () => {
  const groups = [{key:"run-1", items:["worker"]}, {key:"DEMO-1", items:["filed"]}];
  assert.deepEqual(agentsOf("run-1", groups, "DEMO-1"), ["worker","filed"]);
  assert.deepEqual(agentsOf(null, groups, "DEMO-1"), ["filed"]);
  assert.deepEqual(agentsOf("run-1", groups, null), ["worker"]);
});
