import assert from "node:assert/strict";
import test from "node:test";
import {readFileSync} from "node:fs";
import {fileURLToPath} from "node:url";
import {dirname, join} from "node:path";
import {orderChangeInput, orderDetail} from "../shared/orders.ts";
import {ACTOR, deskRequest, stationId} from "../server/desk-request.ts";
import {kindChips} from "../client/flow-view.ts";
import {amendmentSymbol, canMove, confirmation, decisionOptions, moveSlot, plainError, refusalText, reorderSlots,
  showsChips, softRuleText, stationStatus} from "../client/order-view.ts";

// Snapshotted order detail documents covering amendments, soft rules, skipped stations, and offers.
const here = dirname(fileURLToPath(import.meta.url));
const printed = JSON.parse(readFileSync(join(here, "fixtures", "flow-details.json"), "utf8"));
const ORDER = "6f1c1a52-6f43-4b8e-9d4e-0d6b3c1e2a10";
const base = {orderId:ORDER, expectedRev:2, reason:"Because."};
const CHANGES = [
  {action:"record", ...base, station:"tell-customers", evidence:"Mail batch"},
  {action:"record", ...base, station:"approach", options:["A", "B"], choice:"B"},
  {action:"add", ...base, after:"merged", name:"Tell support", type:"record", decider:"owner"},
  {action:"skip", ...base, stations:["tell-support"]},
  {action:"reorder", ...base, stations:["a", "b"]},
  {action:"change_kind", ...base, kind:"refit"},
  {action:"split", ...base, kind:"refit", title:"Excel export"},
  {action:"abandon_split", ...base},
  {action:"accept_version", ...base, version:2},
  {action:"decline_version", ...base, version:2},
];

test("every order's detail parses, with its planned route beside the actual one", () => {
  assert.deepEqual(Object.keys(printed).sort(), ["DEMO-12", "DEMO-14", "DEMO-15", "DEMO-16", "DEMO-17", "DEMO-18"]);
  for (const [ref, raw] of Object.entries(printed)) {
    const detail = orderDetail.parse(raw);
    const actual = detail.rows.map(row => row.actual).filter(Boolean);
    assert.deepEqual(actual, detail.stations.map(station => station.key), ref);
    assert.equal(detail.planned.stations.length, detail.rows.filter(row => row.planned).length, ref);
  }
  const flaky = orderDetail.parse(printed["DEMO-16"]);
  assert.deepEqual(flaky.amendments.map(row => [row.summary, row.actor, row.reason]),
    [["Added Security review after Review", "owner", "The fix touches the session cookie."]]);
  // The soft rule and the amendment are two records, read two ways.
  assert.ok(flaky.softRules.some(rule => rule.key === "reproduce" && rule.entry === "skipped"));
  assert.deepEqual(stationStatus(flaky.stations[0]), {symbol:"?", word:"Passed without evidence", tone:"attention"});
  assert.equal(softRuleText(flaky.softRules[0]), "? Reproduce passed without evidence");
  const owner = orderDetail.parse(printed["DEMO-17"]);
  assert.deepEqual(stationStatus(owner.stations[0]), {symbol:"↷", word:"Skipped", tone:"muted"});
  assert.equal(orderDetail.parse(printed["DEMO-14"]).offer.toVersion, 2);
});

test("the client cannot name the actor: every change refuses an actor field", () => {
  for (const change of CHANGES) {
    assert.equal(orderChangeInput.safeParse(change).success, true, change.action);
    for (const actor of ["owner", "controller", "agent", "person:someone"]) {
      assert.equal(orderChangeInput.safeParse({...change, actor}).success, false, change.action + " " + actor);
    }
    assert.equal(orderChangeInput.safeParse({...change, reason:"  "}).success, false, change.action + " without a reason");
    assert.equal(orderChangeInput.safeParse({...change, expectedRev:undefined}).success, false,
      change.action + " without the revision seen");
  }
  assert.equal(orderChangeInput.safeParse({action:"retry_split", orderId:ORDER, expectedRev:2, actor:"owner"}).success, false);
});

test("the server sets the actor itself, as the owner, on every request to the desk", () => {
  assert.equal(ACTOR, "owner");
  for (const change of CHANGES) {
    const request = deskRequest(orderChangeInput.parse(change));
    assert.equal(request.actor, "owner", change.action);
    assert.equal(request.expected_rev, 2, change.action);
    assert.equal(request.reason, "Because.", change.action);
  }
  const added = deskRequest(orderChangeInput.parse(CHANGES[2]));
  assert.deepEqual(added.station, {id:"tell-support", name:"Tell support", type:"record", needs:[],
    produces:["tell-support"], decider:"owner"});
  assert.deepEqual(deskRequest(orderChangeInput.parse(CHANGES[1])).payload, {options:["A", "B"], choice:"B"});
  assert.equal(stationId("  2nd Security Review!  "), "nd-security-review");
  assert.equal(stationId("☃"), "station");
});

test("reorder moves only stations the pipeline does not run", () => {
  const stations = [
    {key:"coding", name:"Coding", status:"active", pipeline:true},
    {key:"verification", name:"Verification", status:"pending", pipeline:true},
    {key:"a", name:"A", status:"pending", pipeline:false},
    {key:"merged", name:"Merged", status:"pending", pipeline:true},
    {key:"b", name:"B", status:"pending", pipeline:false},
  ];
  const slots = reorderSlots(stations);
  assert.deepEqual(slots.map(slot => slot.key), ["verification", "a", "merged", "b"]);
  assert.equal(canMove(slots, 0, 1), false);
  assert.equal(canMove(slots, 1, -1), false);
  assert.deepEqual(moveSlot(slots, 1, 1).map(slot => slot.key), ["verification", "b", "merged", "a"]);
});

test("hard-to-undo changes name their effect; a moved route reads as such", () => {
  for (const change of ["skip", "change_kind", "split", "abandon_split", "retry_split", "decline_version"]) {
    assert.ok(confirmation(change, {station:"Tell support", kind:"Refit", version:2, fromVersion:1}), change);
  }
  for (const change of ["record", "add", "reorder", "accept_version"]) assert.equal(confirmation(change, {}), null);
  assert.match(confirmation("skip", {station:"Verification", pipeline:true}), /retry or a new run takes/);
  const moved = refusalText({message:"The order’s route is at revision 3, not 2.", moved:true});
  assert.match(moved.title, /route moved/);
  assert.match(moved.body, /Nothing was written, and it was not sent again\./);
  assert.equal(refusalText({message:"No.", moved:false}).title, "■ Not changed");
  assert.equal(amendmentSymbol("skip"), "↷");
});

test("a decision's options: the screen and the schema keep the same limits, in plain words", () => {
  const record = {action:"record", ...base, station:"approach", choice:"o1"};
  for (const count of [1, 2, 12, 13]) {
    const listed = Array.from({length:count}, (_, index) => "o" + (index + 1));
    const screen = decisionOptions(listed.join("\n"));
    const schema = orderChangeInput.safeParse({...record, options:listed}).success;
    assert.equal(screen.problem === null, schema, count + " options");
    assert.deepEqual(screen.choices, listed);
  }
  assert.equal(decisionOptions(Array.from({length:13}, (_, i) => "o" + i).join(", ")).problem,
    "A decision keeps 2 to 12 options; you listed 13. Merge or drop some.");
  assert.equal(decisionOptions("A\nA").problem, "Each option is listed once.");
  assert.equal(orderChangeInput.safeParse({...record, options:["A", "A"], choice:"A"}).success, false);
  assert.equal(decisionOptions("x".repeat(201) + "\nB").problem, "Each option is at most 200 characters.");
  assert.equal(orderChangeInput.safeParse({...record, options:["x".repeat(201), "B"], choice:"B"}).success, false);
  // A schema's issue list never reaches the person as it is.
  const raw = JSON.stringify(orderChangeInput.safeParse({...record, options:["A"]}).error.issues);
  assert.match(plainError(raw), /^This change was not sent/);
  assert.equal(plainError("The order desk is unavailable."), "The order desk is unavailable.");
});

test("a retry and an abandon of a refused split name their effect", () => {
  assert.match(confirmation("retry_split", {title:"Excel export", kind:"Refit"}),
    /Ask the tracker again for “Excel export”, a Refit order.*finds and links it/);
  assert.match(confirmation("abandon_split", {rejected:true}), /refused it, so no ticket exists/);
  assert.match(confirmation("abandon_split", {issue:"DEMO-100"}), /Ticket DEMO-100 stays in the tracker/);
});

test("kind chips show only when the repository has an order drawn", () => {
  const empty = [{kind:"refit", name:"Refit", stations:[{id:"queued", tickets:[]}]}];
  assert.equal(showsChips(kindChips(empty, [])), false);
  const one = [{kind:"refit", name:"Refit", stations:[{id:"queued", tickets:[{state:"waiting"}]}]}];
  assert.equal(showsChips(kindChips(one, [])), true);
  assert.equal(showsChips(kindChips(empty, [{kind:"refit", state:"done"}])), true);
});
