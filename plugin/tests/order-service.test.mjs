import assert from "node:assert/strict";
import test from "node:test";
import {readFileSync} from "node:fs";
import {register} from "node:module";
import {fileURLToPath} from "node:url";
import {dirname, join} from "node:path";

// The plugin server's order handlers (server/order-service.ts), over a desk that answers
// here. Each test removes the need for one guard; removing the guard fails it.
register("./ts-resolve.mjs", import.meta.url);
const {orderService} = await import("../server/order-service.ts");

const here = dirname(fileURLToPath(import.meta.url));
const printed = JSON.parse(readFileSync(join(here, "fixtures", "flow-details.json"), "utf8"));
const ORDER = printed["DEMO-14"].order.id;
const settle = async () => { for (let i = 0; i < 5; i += 1) await new Promise(done => setTimeout(done, 0)); };
const deferred = () => { let resolve; const promise = new Promise(done => { resolve = done; }); return {promise, resolve}; };
const split = {action:"split", orderId:ORDER, expectedRev:1, reason:"Its own change.", kind:"refit", title:"Excel export"};
const unhandled = [];
process.on("unhandledRejection", error => unhandled.push(error));

// A desk over one detail document. splitAnswer decides how a split or a retry answers.
function desk({detail = printed["DEMO-14"], splitAnswer = async () => ({done:{message:"Split made."}})} = {}) {
  const calls = [];
  const call = async request => {
    calls.push(request);
    if (request.action === "detail") return {detail:structuredClone(detail)};
    if (request.amendment === "split" || request.action === "retry_split") return splitAnswer(request);
    return {done:{message:"Changed."}};
  };
  return {calls, call, asked:kind => calls.filter(request => request.action === kind || request.amendment === kind)};
}

test("a split holds its order while it asks the tracker, and only one asks", async () => {
  const held = deferred();
  const fake = desk({splitAnswer:() => held.promise});
  const service = orderService(fake.call);
  assert.equal((await service.orderChange(split)).outcome, "pending");
  const again = await service.orderChange(split);
  assert.deepEqual([again.outcome, again.moved], ["refused", false]);
  assert.match(again.message, /already asking the tracker/);
  const skip = await service.orderChange({action:"skip", orderId:ORDER, expectedRev:1, reason:"No.", stations:["merged"]});
  assert.match(skip.message, /asking the tracker/);
  assert.equal(fake.asked("split").length, 1);
  assert.equal(fake.asked("skip").length, 0);
  assert.equal((await service.orderDetailOf({orderId:ORDER})).pendingSplit.state, "asking");
  held.resolve({done:{message:"Split into a refit order with issue DEMO-100."}});
  await settle();
  const shown = (await service.orderDetailOf({orderId:ORDER})).pendingSplit;
  assert.deepEqual([shown.state, shown.message], ["done", "Split into a refit order with issue DEMO-100."]);
  assert.equal((await service.orderChange({action:"skip", orderId:ORDER, expectedRev:1, reason:"No.",
    stations:["merged"]})).outcome, "done");
});

test("a split based on a moved route is refused before the tracker is asked", async () => {
  const moved = structuredClone(printed["DEMO-14"]);
  moved.order.routeRev = 2;
  const fake = desk({detail:moved});
  const service = orderService(fake.call);
  for (const input of [split, {action:"retry_split", orderId:ORDER, expectedRev:1, reason:"Again."}]) {
    const result = await service.orderChange(input);
    assert.deepEqual([result.outcome, result.moved], ["refused", true], input.action);
    assert.match(result.message, /route is at revision 2, not 1/);
  }
  assert.equal(fake.asked("split").length + fake.asked("retry_split").length, 0);
  // The order is not left held by the refused request.
  assert.equal((await service.orderDetailOf({orderId:ORDER})).pendingSplit, null);
});

test("a retry needs a split the store says can be retried, and takes its details from there", async () => {
  const none = desk();
  const refused = await orderService(none.call).orderChange({action:"retry_split", orderId:ORDER, expectedRev:1,
    reason:"Again."});
  assert.deepEqual([refused.outcome, refused.moved], ["refused", false]);
  assert.match(refused.message, /No split of revision 1 is waiting or refused/);
  assert.equal(none.asked("retry_split").length, 0);

  const stored = structuredClone(printed["DEMO-14"]);
  stored.splits = [{rev:1, status:"rejected", title:"Excel export", kind:"refit", kindName:"Refit", issue:null,
    child:null, updated:"2026-12-08T12:00:00+00:00", waiting:false, retry:true, abandon:true, advice:"Retry or abandon."}];
  const fake = desk({detail:stored});
  const service = orderService(fake.call);
  assert.equal((await service.orderChange({action:"retry_split", orderId:ORDER, expectedRev:1, reason:"Again."})).outcome,
    "pending");
  assert.deepEqual(fake.asked("retry_split"), [{action:"retry_split", actor:"owner", order_id:ORDER, expected_rev:1,
    reason:"Again."}]);
  const shown = (await service.orderDetailOf({orderId:ORDER})).pendingSplit;
  assert.deepEqual([shown.kind, shown.title], ["refit", "Excel export"]);
});

test("the server parses every change and every detail again", async () => {
  const fake = desk();
  const service = orderService(fake.call);
  const skip = {action:"skip", orderId:ORDER, expectedRev:1, reason:"No.", stations:["merged"]};
  for (const bad of [{...skip, actor:"owner"}, {...skip, actor:"agent"}, {...split, actor:"person:someone"},
    {...skip, reason:" "}, {...skip, action:"delete"}, {...skip, expectedRev:0}]) {
    await assert.rejects(service.orderChange(bad), JSON.stringify(bad));
  }
  assert.equal(fake.calls.length, 0);
  const broken = structuredClone(printed["DEMO-14"]);
  delete broken.order.routeRev;
  await assert.rejects(orderService(desk({detail:broken}).call).orderDetailOf({orderId:ORDER}));
});

test("a failure in the background never leaves a split asking", async () => {
  for (const splitAnswer of [async () => ({}), async () => { throw new Error("The order desk is unavailable."); }]) {
    const service = orderService(desk({splitAnswer}).call);
    assert.equal((await service.orderChange(split)).outcome, "pending");
    await settle();
    const shown = (await service.orderDetailOf({orderId:ORDER})).pendingSplit;
    assert.equal(shown.state, "refused");
    assert.match(shown.message, /order desk/);
    assert.ok(shown.finished);
    assert.equal((await service.orderChange(split)).outcome, "pending", "the order is free to split again");
    await settle();
  }
  assert.deepEqual(unhandled, []);
});

test("a finished split's answer is shown for ten minutes", async () => {
  let clock = Date.parse("2026-12-08T12:00:00Z");
  const service = orderService(desk().call, () => clock);
  await service.orderChange(split);
  await settle();
  assert.equal((await service.orderDetailOf({orderId:ORDER})).pendingSplit.state, "done");
  clock += 11 * 60 * 1000;
  assert.equal((await service.orderDetailOf({orderId:ORDER})).pendingSplit, null);
});
