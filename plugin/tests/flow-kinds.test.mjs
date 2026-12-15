import assert from "node:assert/strict";
import test from "node:test";
import {readFileSync} from "node:fs";
import {fileURLToPath} from "node:url";
import {dirname, join} from "node:path";
import {flowDocument as before} from "./fixtures/flow-c126d8c.ts";
import {flowDocument} from "../shared/flow.ts";
import {attention, deployedAfter, drawnRoutes, firstTarget, kindChips, load, orderMarks, queueLine, shownRoutes,
  stationSignal, stationType, ticketLabel} from "../client/flow-view.ts";

// Snapshotted flow document with four kinds, an amended route, skipped stations,
// and two offers (one of which changes nothing).
const here = dirname(fileURLToPath(import.meta.url));
const printed = JSON.parse(readFileSync(join(here, "fixtures", "flow-document.json"), "utf8"));

// Every ticket the map draws: on a kind's route, or after a route with no deployment station.
const drawn = document => document.targets.flatMap(target => (target.routes ?? []).flatMap(route => [
  ...route.stations.flatMap(station => station.tickets.map(ticket => ({route:route.kind, station:station.id, ticket}))),
  ...deployedAfter(route, target.deployed.tickets).map(ticket => ({route:route.kind, station:"deployed", ticket}))]));
const REFS = ["DEMO-12", "DEMO-14", "DEMO-15", "DEMO-16", "DEMO-17", "DEMO-18"];
const demo = document => document.targets.find(target => target.id === "demo");
const oracle = document => document.targets.find(target => target.id === "oracle");

test("a plugin installed before kinds still parses the document a controller with kinds prints", () => {
  const old = before.parse(printed);
  // It reads today's route, with every order on it once, and drops what it does not know.
  const legacy = demo(old).stations.flatMap(station => station.tickets.map(ticket => ticket.issueRef))
    .concat(demo(old).deployed.tickets.map(ticket => ticket.issueRef));
  assert.deepEqual(legacy.sort(), REFS);
  assert.equal("routes" in demo(old), false);
  assert.equal(oracle(old).stations.length, 7);
  // The schema is strict where it matters: a state it does not list rejects the whole
  // document, which is why the controller adds none.
  const changed = structuredClone(printed);
  demo(changed).stations[1].tickets[0].state = "awaiting";
  assert.throws(() => before.parse(changed));
  assert.equal(flowDocument.safeParse(changed).success, true);
});

test("this plugin parses the routes, with each order once under its own kind", () => {
  const document = flowDocument.parse(printed);
  const tickets = drawn(document);
  assert.deepEqual(tickets.map(item => item.ticket.issueRef).sort(), REFS);
  for (const item of tickets) assert.equal(item.route, item.ticket.kind, item.ticket.issueRef);
  const upkeep = tickets.find(item => item.ticket.issueRef === "DEMO-15").ticket;
  assert.equal(upkeep.offer.noChange, true);
  const chips = kindChips(demo(document).routes, demo(document).deployed.tickets);
  assert.deepEqual(chips.map(chip => [chip.label, chip.count]),
    [["All", 6], ["New build", 1], ["Refit", 2], ["Repair", 2], ["Upkeep", 1]]);
  assert.deepEqual(chips.find(chip => chip.label === "Repair").stopped, 1);
});

test("this plugin still reads a controller from before kinds", () => {
  const old = structuredClone(printed);
  for (const target of old.targets) {
    delete target.routes;
    for (const ticket of [...target.stations.flatMap(station => station.tickets), ...target.deployed.tickets]) {
      for (const field of ["kind", "kindVersion", "amended", "skipped", "offer"]) delete ticket[field];
    }
    for (const station of target.stations) delete station.type;
  }
  const document = flowDocument.parse(old);
  assert.equal(demo(document).routes, undefined);
  assert.equal(drawnRoutes(demo(document)), null);
  // Limits still find their stations by today's ids.
  assert.deepEqual(demo(document).stations.map(stationType),
    ["software.queue", "software.build", "software.verify", "software.review", "software.decision",
      "software.publish", "software.merge"]);
});

test("a deployed order counts on its kind's chip, and is drawn after a route with no deployment station", () => {
  const refit = {kind:"refit", name:"Refit", stations:[{id:"merged", type:"software.merge", tickets:[]}]};
  const repair = {kind:"repair", name:"Repair", stations:[{id:"deploy", type:"software.deploy",
    tickets:[{state:"waiting"}]}]};
  const deployed = [{kind:"refit", state:"done"}, {kind:null, state:"done"}];
  assert.deepEqual(deployedAfter(refit, deployed), [deployed[0]]);
  assert.deepEqual(deployedAfter(repair, deployed), []);
  assert.deepEqual(kindChips([refit, repair], deployed).map(chip => [chip.label, chip.count]),
    [["All", 2], ["Refit", 1], ["Repair", 1]]);
});

test("a repository with no run shows today's route, and an empty route list draws the stations", () => {
  const document = flowDocument.parse(printed);
  const routes = drawnRoutes(oracle(document));
  assert.deepEqual(routes.map(route => [route.kind, route.name]), [["refit", "Refit"]]);
  assert.deepEqual(routes[0].stations.slice(0, 7).map(station => station.id),
    ["queued", "coding", "verification", "review", "decision", "pr", "merged"]);
  assert.deepEqual(kindChips(routes, []).map(chip => [chip.label, chip.count]), [["All", 0], ["Refit", 0]]);
  assert.equal(drawnRoutes({...oracle(document), routes:[]}), null);
  assert.equal(drawnRoutes({}), null);
});

test("an owner decision on a kind's route counts on the repository, beside a stopped order", () => {
  const document = flowDocument.parse(printed);
  assert.deepEqual(load(demo(document)), {inFlight:5, stopped:1, decisions:1});
  // Today's route alone shows the merged Repair as done, with no decision.
  assert.deepEqual(load({...demo(document), routes:undefined}), {inFlight:4, stopped:1, decisions:0});
  assert.equal(firstTarget(document.targets, null).id, "demo");
  assert.equal(attention({stopped:1, decisions:2}), " ■1 !2");
  assert.equal(attention({stopped:0, decisions:1}), " !1");
  assert.equal(attention({stopped:0, decisions:0}), "");
});

test("a station signals only the orders at it, not one drawn there that is at a station off the route", () => {
  const away = {state:"decision", waiting:false, offRoute:{key:"tell", name:"Tell", origin:"added"}};
  assert.deepEqual(stationSignal({tickets:[away]}), {symbol:"↳", word:"1 off this route", tone:"muted"});
  assert.equal(stationSignal({tickets:[away, {state:"waiting"}]}).word, "Waiting");
  assert.equal(queueLine({tickets:[{...away, state:"waiting", waiting:true, since:null}]}, Date.now()), null);
  const document = flowDocument.parse(printed);
  const deploy = drawnRoutes(demo(document)).find(route => route.kind === "repair").stations
    .find(station => station.type === "software.deploy");
  assert.equal(stationSignal(deploy).word, "1 off this route");
});

test("kind chips filter the routes, and a kind with no orders now shows them all", () => {
  const routes = [{kind:"repair", name:"Repair", stations:[]}, {kind:null, name:"No work order", stations:[]}];
  assert.deepEqual(shownRoutes(routes, "repair").map(route => route.name), ["Repair"]);
  assert.deepEqual(shownRoutes(routes, "").map(route => route.name), ["No work order"]);
  assert.deepEqual(shownRoutes(routes, null).length, 2);
  assert.deepEqual(shownRoutes(routes, "upkeep").length, 2);
});

test("a ticket's label starts with its kind, and each order mark is a symbol and a word", () => {
  assert.equal(ticketLabel({issueRef:"DEMO-12"}, "Repair"), "Repair · DEMO-12");
  assert.equal(ticketLabel({issueRef:null}, "Repair"), "Repair");
  const marks = orderMarks({amended:2, offRoute:{key:"tell", name:"Tell affected customers", origin:"added"},
    skipped:[{key:"reproduce", name:"Reproduce", reason:"passed without evidence", actor:"controller"},
      {key:"approach", name:"Choose the approach", reason:"Agreed in DEMO-9.", actor:"owner"}],
    offer:{toVersion:3, summary:"Pending stations: 1 added.", noChange:false}});
  assert.deepEqual(marks.map(mark => mark.text), [
    "↳ At Tell affected customers, added to this order’s route",
    "✎ Route amended (2)",
    "↷ Skipped Reproduce: passed without evidence",
    "↷ Skipped Choose the approach: Agreed in DEMO-9. · by owner",
    "↻ Route v3 available · Pending stations: 1 added."]);
  for (const mark of marks) assert.ok(mark.symbol && mark.word && mark.text.startsWith(mark.symbol + " "), mark.text);
  assert.equal(orderMarks({offer:{toVersion:2, summary:"No pending station changes.", noChange:true}})[0].text,
    "↻ Route v2 available · no change to pending stations");
  assert.equal(orderMarks({offer:{toVersion:2, blocked:"Review needs review", noChange:false}})[0].text,
    "↻ Route v2 available · cannot be accepted now: Review needs review");
  const many = orderMarks({skipped:["a", "b", "c", "d", "e"].map(key => ({key, name:key, reason:"", actor:null}))});
  assert.deepEqual(many.map(mark => mark.text).slice(-2), ["↷ Skipped c", "↷ 2 more skipped"]);
  assert.deepEqual(orderMarks({}), []);
  assert.deepEqual(orderMarks({orderUnknown:"ValueError: broken route"})[0],
    {symbol:"?", word:"Order unknown", text:"? Work order not read: ValueError: broken route", tone:"attention"});
});

test("a station whose tickets are in states this plugin does not know says unknown, not idle", () => {
  assert.equal(stationSignal({tickets:[{state:"awaiting"}]}).word, "Unknown");
  assert.equal(stationSignal({tickets:[]}).word, "Idle");
});
