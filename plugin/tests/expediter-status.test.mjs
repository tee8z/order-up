import assert from "node:assert/strict";
import { register } from "node:module";
import test from "node:test";

register("./tsx-test-loader.mjs", import.meta.url);
register("./expediter-status-loader.mjs", import.meta.url);
const { projectExpediterStatus } = await import("../shared/expediter-status.ts");
const { readExpediterStatus } = await import("../server/expediter-status.ts");
const { contributeExpediterFooter, ExpediterStatusCard } = await import("../client/expediter-status.tsx");
const paseo = await import("@getpaseo/plugin/client");
const query = await import("virtual:expediter-query");

const counts = { driving: 2, needsOwner: 1, waitingExternal: 4, parked: 3 };
const driveCounts = { ...counts, done: 200, runId: "private" };
const summary = (overrides = {}) => ({
  hold: null, expediterHold: "clear", hostAlias: "private",
  expediter: { mode: "active", driveCounts, corrupt: false, pendingProposalsCount: 32, ...overrides },
});

test("only open run counts reach the card, with no reasons, IDs, history or proposal totals", () => {
  for (const mode of ["active", "shadow"]) {
    assert.deepEqual(projectExpediterStatus(summary({ mode })), { state: mode, counts });
  }
  assert.deepEqual(projectExpediterStatus({ ...summary(), expediterHold: "held", hold: "private" }), { state: "held" });
  assert.deepEqual(projectExpediterStatus(summary({ corrupt: true })), { state: "corrupt" });
  assert.deepEqual(projectExpediterStatus(summary({ mode: "off" })), { state: "off" });
  assert.deepEqual(projectExpediterStatus(summary({ driveCounts: null })), { state: "stale" });
});

test("fresh counts require explicit matching hold evidence even on older servers", () => {
  for (const mode of ["active", "shadow"]) {
    const fresh = summary({ mode });
    for (const raw of [
      { hold: null, expediter: fresh.expediter },
      { ...fresh, expediterHold: null },
      { ...fresh, expediterHold: "unreadable" },
      { ...fresh, expediterHold: "held" },
      { ...fresh, hold: "private" },
      { ...fresh, hold: undefined },
    ]) {
      assert.deepEqual(projectExpediterStatus(raw), { state: "unavailable" });
    }
  }
});

test("unrecognized or partial snapshots never become a reassuring zero", () => {
  for (const raw of [null, {}, { expediter: summary().expediter }, summary({ mode: "other" }),
    summary({ corrupt: "false" }), summary({ driveCounts: {} }),
    ...[-1, 0.1, "1", null, 2 ** 32].map(needsOwner => summary({ driveCounts: { ...driveCounts, needsOwner } }))]) {
    assert.deepEqual(projectExpediterStatus(raw), { state: "unavailable" });
  }
});

test("the status read makes just one bounded summary GET and contains diagnostic failures", async t => {
  const env = { ORDER_UP_SERVER_API: "http://127.0.0.1:17007" };
  const requests = [];
  const replies = [new Response(JSON.stringify(summary())), new Response("private", { status: 503 }),
    new Response("private"), new Response("x".repeat(65537))];
  t.mock.method(globalThis, "fetch", async (url, init) => {
    requests.push([String(url), init.method, init.redirect]);
    if (!replies.length) throw new Error("private");
    return replies.shift();
  });
  assert.deepEqual(await readExpediterStatus(env), { state: "active", counts });
  for (let i = 0; i < 4; ++i) assert.deepEqual(await readExpediterStatus(env), { state: "unavailable" });
  assert.deepEqual(requests, Array(5).fill([env.ORDER_UP_SERVER_API + "/api/v1/summary", "GET", "error"]));
});

function children(node) {
  if (Array.isArray(node)) return node.flatMap(children);
  if (node == null || typeof node === "boolean") return [];
  return node.props ? [node, ...children(node.props.children)] : [String(node)];
}
const text = tree => children(tree).filter(x => typeof x === "string").join("");

test("older clients skip the footer, matching chats can open Now without a turn or an answer", async t => {
  assert.equal(contributeExpediterFooter({}), undefined);
  let footer, removed = false;
  const stop = contributeExpediterFooter({ addChatFooterItem(item) {
    footer = item.Component;
    return () => { removed = true; };
  }});
  const screens = [];
  const props = { host: { id: "one" }, agentId: "original", theme: { colors: {} }, openScreen: x => screens.push(x) };
  const agent = { id: "original", hostId: "one", labels: { "order-up.role": "workstream-expediter" } };
  for (const change of [{ id: "other" }, { hostId: "other" }, { background: true }, { labels: {} }]) {
    paseo.setAgent({ ...agent, ...change });
    assert.equal(footer(props), null);
  }
  paseo.setAgent({ ...agent, status: "closed" });
  const card = footer(props);
  assert.equal(card.type, ExpediterStatusCard);
  query.setResult({ isSuccess: true, data: { state: "active", counts } });
  const tree = card.type(card.props);
  assert.match(text(tree), /1 needs you · 2 in progress · 4 waiting · 3 parked/);
  assert.deepEqual(query.options.queryKey, ["order-up.expediter.status", "one"]);
  let reads = 0;
  paseo.__setRpcMock("order-up.expediter.status", () => { ++reads; return { state: "held" }; });
  t.after(() => paseo.__clearRpcMocks());
  assert.deepEqual(await query.options.queryFn(), { state: "held" });
  assert.equal(reads, 1);
  assert.equal(screens.length, 0);
  children(tree).find(item => item.props?.label === "Open Now").props.onPress();
  assert.equal(screens.length, 1);
  assert.equal(screens[0].screenId, "order-up");
  assert.equal(screens[0].params.tab, "Now");
  assert.equal(reads, 1);
  stop();
  assert.equal(removed, true);
});

test("stale, offline and failed refreshes hide previous counts and diagnostics", () => {
  for (const overrides of [{ isStale: true }, { isPaused: true }, { isSuccess: false, isError: true }]) {
    query.setResult({ isSuccess: true, data: { state: "active", counts }, error: "private", ...overrides });
    const rendered = text(ExpediterStatusCard({ hostId: "two", c: {} }));
    assert.match(rendered, /Status unavailable/);
    assert.doesNotMatch(rendered, /needs you|private/);
    assert.equal(query.options.queryKey[1], "two");
  }
});
