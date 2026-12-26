import assert from "node:assert/strict";
import test from "node:test";
import {readFileSync} from "node:fs";
import {fileURLToPath} from "node:url";
import {dirname, join} from "node:path";
import {orderChangeInput, orderDetail} from "../shared/orders.ts";
import {ACTOR, deskRequest, stationId} from "../server/desk-request.ts";

// Security and schema regression tests for the order-change RPC registered in `plugin/index.server.ts`.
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

test("every snapshotted order detail parses with planned and actual routes", () => {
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
  assert.ok(flaky.softRules.some(rule => rule.key === "reproduce" && rule.entry === "skipped"));
  assert.equal(orderDetail.parse(printed["DEMO-14"]).offer.toVersion, 2);
});

test("the client cannot name the actor: every change refuses an actor field and requires reason + expectedRev", () => {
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
