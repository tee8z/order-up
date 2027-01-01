import assert from "node:assert/strict";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { register } from "node:module";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";

register("./tsx-test-loader.mjs", import.meta.url);
const { digest, matchesSession, selectSubscription, subscriptionPool } =
  await import("../server/personal-subscriptions.ts");
const { handlePersonalAssistant } = await import("../server/personal-assistant.ts");
const { readHostInfo } = await import("../server/host.ts");
const { personalAssistant } = await import("../shared/personal-assistant.ts");
const { PersonalAssistant } = await import("../client/personal-assistant.tsx");
const { __beginRender } = await import("react");
const { __setRpcMock } = await import("@getpaseo/plugin/client");

const now = Date.now();
const at = delta => new Date(now + delta).toISOString();
const providers = ["claude", "codex"];
const plan = p => p === "codex" ? "plus" : "Max 5x";
const ids = {
  codex: "ad0957c4-f330-414f-8258-50cf55365563",
  claude: "49d75e98-1638-4d57-924b-63afd8dabf66",
};
const userId = "11fafce8-93cf-49ad-b4d3-cd36219272a1";
const orgId = "31ac80fe-662a-494f-9fa8-64502aba1540";
const accountId = p => p === "codex" ? userId : userId + "." + orgId;
const reportId = p => p + ":" + accountId(p);
const order = providers.map(p => p + "/model-1@" + digest(reportId(p)) + ":" + ids[p]).join(",");
const pool = subscriptionPool(order);
const choose = data => selectSubscription(pool, data, now)?.provider;
const account = p => ({
  source_id: p, provider: p, report_id: reportId(p), source_label: p,
  billing_scope: "subscription", billing_evidence: { kind: "verified_provider_identity", provider_account_id: accountId(p) },
  plan_label: plan(p), fetched_at: at(0), successful_at: at(0), is_stale: false,
  windows: [{ id: "weekly", label: "Week", remaining_pct: 55, used_pct: 45, summary: true, resets_at: at(86400000) }],
});
const data = () => ({
  host_mode: "local_builder", observed_at: at(0), read_only: false, health: { controller_live: true }, usage_stale: false,
  interactive_cooldowns: { codex: "clear", claude: "clear" },
  agents: { disabled: [], cooldowns: {}, builder_providers: providers.map(provider => ({
    provider, available: true, status: "available", isolated: true, error_detail: null,
  })) },
  connections: providers.map(p => ({
    provider_id: p, display_name: p, owner: "operator", host_mode: "local_builder",
    supported_uses: ["usage_reporting", "interactive_sessions"], install: { state: "ready" },
    auth: { state: "connected", auth_method: null }, verification: { state: "never_checked" }, enrollment: { state: "disabled" },
    usage: { state: "fresh", ...account(p) }, next_action: "none", last_observed_at: at(0),
  })),
  usage_reports: providers.map(account),
});
const scoped = p => ({
  id: reportId(p), sourceId: p, fetchedAt: at(0), successfulAt: at(0),
  report: { status: "available", planLabel: plan(p), windows: [
    { id: "weekly", remainingPct: 55, usedPct: 45, summary: true, resetsAt: at(86400000) },
  ] },
});

test("personal enrollment pins native providers, models and report fingerprints in order", () => {
  assert.equal(choose(data()), "claude");
  assert.equal(selectSubscription([...pool].reverse(), data(), now).provider, "codex");
  for (const invalid of [undefined, "", order + ",", order + "," + order,
    order.replace("claude", "openrouter"), order.replace("codex", "kitchen-codex"),
    order.replace(ids.codex, ids.claude), order.replace(":" + ids.claude, ""),
    order.replace("model-1", "../../private"), "codex/model@bad"]) {
    assert.deepEqual(subscriptionPool(invalid), []);
  }
  assert.equal(selectSubscription([{ ...pool[0], reportHash: digest("other") }], data(), now), null);
  assert.equal(personalAssistant.input.safeParse({ action: "check", hostId: "one", model: "other" }).success, false);
});

test("only enrolled live operator connections qualify, with no fallback to a worker or API", () => {
  for (const change of [
    d => d.agents.disabled.push("claude"), d => d.agents.cooldowns.claude = {},
    d => d.interactive_cooldowns.claude = "active", d => d.interactive_cooldowns.claude = "unknown",
    d => d.interactive_cooldowns.claude = "disabled", d => delete d.interactive_cooldowns.claude,
    d => d.agents.builder_providers[0].available = false,
    d => d.agents.builder_providers[0].error_detail = "private",
    d => d.connections[0].owner = "isolated_cook", d => d.connections[0].provider_id = "kitchen-claude",
    d => d.connections[0].auth.auth_method = "api_key", d => d.connections[0].auth = { state: "missing" },
    d => d.connections[0].supported_uses = ["autonomous_coding"],
    d => d.connections[0].usage = { state: "stale", reason: "private", report: account("claude") },
    d => d.usage_reports[0].is_stale = true, d => d.usage_reports.push(account("claude")),
    d => d.usage_reports.shift(), d => d.connections.push(d.connections[0]),
  ]) {
    const d = data();
    change(d);
    assert.equal(choose(d), "codex", String(change));
    assert.equal(selectSubscription([pool[0]], d, now), null);
  }
});

test("credential-locator hashes and incomplete Claude identities fail even if explicitly pinned", () => {
  for (const route of pool) {
    const p = route.provider;
    const locator = digest(JSON.stringify({ store: p, path: "/fixture/login" }));
    const invalid = p === "claude" ? [locator, userId, userId + "." + locator] : [locator, userId + "." + orgId];
    for (const key of invalid) {
      const d = data();
      const id = p + ":" + key;
      const pinned = { ...route, reportHash: digest(id), plan: plan(p) };
      const report = d.usage_reports.find(r => r.source_id === p);
      report.report_id = id;
      report.billing_evidence.provider_account_id = key;
      d.connections.find(c => c.provider_id === p).usage = { ...report, state: "fresh" };
      assert.equal(selectSubscription([pinned], d, now), null);
      assert.equal(matchesSession(pinned, [{ ...scoped(p), id }], now), false);
    }
  }
});

test("default policy isolation is separate from interactive ownership and explicit cooldowns", () => {
  const d = data();
  assert.equal(choose(d), "claude");
  d.agents.builder_providers[0].isolated = false;
  assert.equal(choose(d), "claude");
  d.interactive_cooldowns.claude = "active";
  assert.equal(choose(d), "codex");
  delete d.interactive_cooldowns.codex;
  assert.equal(choose(d), undefined);
});

test("paid credits, stale windows and missing, contradictory or exhausted evidence never authorize", () => {
  for (const change of [
    r => r.billing_scope = "api_key_limit", r => r.billing_evidence = { kind: "unknown" },
    r => r.source_id = "other", r => r.provider = "other", r => r.plan_label = "Free",
    r => r.successful_at = at(-300000), r => r.fetched_at = at(1), r => r.observed_at = "invalid",
    r => r.details = [{ id: "extra_usage", label: "Other", value: "Enabled" }],
    r => r.details = [{ id: "subscription_status", label: "Plan", value: "expired" }],
    r => r.windows = [], r => r.windows[0].resets_at = at(0), r => r.windows[0].remaining_pct = null,
    r => r.windows[0].remaining_pct = 101, r => r.windows[0].used_pct = 97,
    r => r.windows[0].id = "extra_usage", r => r.windows.push(r.windows[0]),
    r => { r.windows.push({ ...r.windows[0], id: "short", used_pct: 100, remaining_pct: 0 });
      r.balances = [{ id: "credits", label: "Credits", unit: "usd", remaining: 500 }]; },
  ]) {
    const d = data();
    change(d.usage_reports[0]);
    d.connections[0].usage = { ...d.usage_reports[0], state: "fresh" };
    assert.equal(choose(d), "codex", String(change));
  }
});

test("the actual session must supply its own fresh unambiguous matching account and quota", () => {
  const route = selectSubscription(pool, data(), now);
  const r = scoped("claude");
  assert.equal(matchesSession(route, [r], now), true);
  for (const rows of [null, [], [r, r], [scoped("codex")], [{ ...r, id: "claude:other" }],
    [{ ...r, provider: "pi" }], [{ ...r, defaultEnabled: false }],
    [{ ...r, refreshDeferred: {} }], [{ ...r, successfulAt: at(-300000) }],
    ...[{ status: "error" }, { problem: {} }, { planLabel: "Pro" }, { observedAt: at(1) },
      { windows: [] }, { windows: [{ ...r.report.windows[0], usedPct: 100, remainingPct: 0 }] },
      { details: [{ id: "extra_usage", value: "Enabled" }] },
    ].map(change => [{ ...r, report: { ...r.report, ...change } }]),
  ]) assert.equal(matchesSession(route, rows, now), false);
});

async function fixture(t) {
  const dir = await mkdtemp(join(tmpdir(), "personal-assistant-"));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const env = { HOME: dir, PASEO_HOME: dir, ORDER_UP_PERSONAL_SUBSCRIPTIONS: order };
  const hostId = "local-host";
  await writeFile(join(dir, "server-id"), hostId);
  const state = {
    agents: new Map(pool.map(({ agentId, provider, model }) => [agentId, {
      id: agentId, provider, model, labels: {}, pendingPermissions: [], status: "idle",
      usageScopeKey: agentId + ":" + model, currentModeId: provider === "codex" ? "read-only" : "plan",
    }])),
    created: [], reads: [], snapshot: data(),
    scoped: new Map(providers.map(p => [ids[p], [scoped(p)]])),
    summary: { hold: null, expediterHold: "clear", expediter: {
      mode: "active", corrupt: false, driveCounts: { driving: 1, parked: 0, waitingExternal: 0, needsOwner: 0, done: 2 },
    } },
  };
  const paseo = {
    hosts: { list: async () => ({ self: { serverId: hostId } }) },
    agents: {
      async create(request) {
        state.created.push(request);
        throw new Error("No launch is allowed");
      },
      ref: id => ({ refresh: async () => ({ agent: state.agents.get(id) }) }),
    },
  };
  t.mock.method(globalThis, "fetch", async (url, init) => {
    assert.equal(init.method, "GET");
    if (String(url).endsWith("/api/v1/providers?refresh=true")) return Response.json(state.snapshot);
    assert.ok(String(url).endsWith("/api/v1/summary"));
    return Response.json(state.summary);
  });
  state.call = (request = {}) => handlePersonalAssistant({ action: "open", expected: "claude", hostId, ...request },
    { paseo }, env, async (home, id) => {
      assert.equal(home, dir);
      assert.ok(state.agents.has(id));
      state.reads.push(id);
      state.onRead?.(state.agents.get(id));
      return state.scoped.get(id);
    });
  state.env = env;
  return state;
}

test("standalone only, scoped to a matching daemon and a clear execution hold", async t => {
  const f = await fixture(t);
  const info = () => readHostInfo(f.env, { consultServer: false });
  assert.equal((await info()).personalAssistant, true);
  assert.equal((await f.call({ hostId: "remote" })).state, "unavailable");
  for (const variable of ["ORDER_UP_EMBEDDED_IN_GHOST_KITCHEN", "ORDER_UP_HOSTED_CHAT_REPLIES"]) {
    f.env[variable] = "true";
    assert.equal((await info()).personalAssistant, undefined);
    assert.equal((await f.call()).state, "unavailable");
    delete f.env[variable];
  }
  for (const change of [{ read_only: true }, { usage_stale: true }, { host_mode: "ghost_kitchen_remote" },
    { health: { controller_live: false } }, { observed_at: undefined }, { interactive_cooldowns: undefined }]) {
    f.snapshot = { ...data(), ...change };
    assert.equal((await f.call()).state, "unavailable");
  }
  f.snapshot = data();
  f.summary.expediterHold = "held";
  f.summary.hold = "private";
  assert.deepEqual(await f.call(), { state: "held" });
  f.summary.expediterHold = undefined;
  assert.deepEqual(await f.call(), { state: "unavailable" });
  assert.equal(f.created.length, 0);
});

test("checks do nothing to chats and changed availability requires another confirmation", async t => {
  const f = await fixture(t);
  assert.deepEqual(await f.call({ action: "check" }), { state: "ready", provider: "claude" });
  assert.deepEqual(f.reads, [ids.claude]);
  f.snapshot.agents.disabled.push("claude");
  assert.deepEqual(await f.call(), { state: "ready", provider: "codex" });
  f.snapshot.agents.disabled.push("codex");
  assert.deepEqual(await f.call(), { state: "no_capacity" });
  assert.equal(f.created.length, 0);
});

test("one foreground chat per account even on simultaneous opens, without prompts or automation", async t => {
  const f = await fixture(t);
  const [one, two] = await Promise.all([f.call(), f.call()]);
  assert.deepEqual(one, { state: "open", agentId: ids.claude });
  assert.deepEqual(two, one);
  assert.deepEqual(await f.call(), one);
  f.snapshot.agents.disabled.push("claude");
  const other = await f.call({ expected: "codex" });
  assert.deepEqual(other, { state: "open", agentId: ids.codex });
  assert.equal(f.created.length, 0);
});

test("global usage and null auth cannot substitute for native scoped evidence at either press", async t => {
  const f = await fixture(t);
  f.scoped.clear();
  assert.deepEqual(await f.call({ action: "check" }), { state: "unconfirmed" });
  assert.deepEqual(await f.call(), { state: "unconfirmed" });
  f.scoped.set(ids.claude, [scoped("claude")]);
  assert.deepEqual(await f.call({ action: "check" }), { state: "ready", provider: "claude" });
  f.scoped.set(ids.codex, [scoped("codex")]);
  for (const reading of [[], [scoped("codex")], [{ ...scoped("claude"), id: "claude:" + orgId + "." + userId }]]) {
    f.scoped.set(ids.claude, reading);
    assert.deepEqual(await f.call(), { state: "ready", provider: "codex" });
  }
  assert.equal(f.created.length, 0);
});

test("a hold arriving during scoped verification prevents navigation", async t => {
  const f = await fixture(t);
  f.onRead = () => {
    f.summary.expediterHold = "held";
    f.summary.hold = "private";
  };
  assert.deepEqual(await f.call(), { state: "held" });
  assert.equal(f.created.length, 0);
});

test("an uncertain session, an interrupted read or a changed scope never launches a replacement", async t => {
  const f = await fixture(t);
  f.env.ORDER_UP_PERSONAL_SUBSCRIPTIONS = order.split(",")[0];
  f.onRead = () => { throw new Error("/private/diagnostic"); };
  assert.deepEqual(await f.call(), { state: "unconfirmed" });
  f.onRead = null;
  assert.deepEqual(await f.call(), { state: "open", agentId: ids.claude });
  const agent = { ...f.agents.get(ids.claude) };
  f.onRead = current => { current.usageScopeKey = "replacement:model-1"; };
  assert.deepEqual(await f.call(), { state: "unconfirmed" });
  f.onRead = null;
  for (const drift of [{ archivedAt: at(0) }, { model: "other" }, { provider: "codex" }, { background: true },
    { usageScopeKey: null }, { usageScopeKey: "original:other" }, { currentModeId: "full-access" },
    { status: "closed" }, { status: "running" },
    { pendingPermissions: [{}] }, { activeTurn: {} }, { runtimeInfo: { provider: "claude", model: "other" } },
    { labels: { "order-up.role": "workstream-expediter" } }]) {
    f.agents.set(agent.id, { ...agent, ...drift });
    assert.deepEqual(await f.call(), { state: "unconfirmed" });
  }
  f.agents.clear();
  assert.deepEqual(await f.call(), { state: "unconfirmed" });
  assert.equal(f.created.length, 0);
});

test("Now confirms the named provider before navigation and hides failed RPC diagnostics", async () => {
  const states = [], opened = [], requests = [];
  const answers = [{ state: "ready", provider: "claude" }, { state: "ready", provider: "codex" },
    { state: "open", agentId: "native" }];
  __setRpcMock(personalAssistant.name, input => {
    requests.push(input);
    if (!answers.length) throw new Error("/private/diagnostic");
    return answers.shift();
  });
  function render() {
    __beginRender(states);
    return PersonalAssistant({ hostId: "one", openAgent: async id => opened.push(id), c: {} });
  }
  const press = async label => {
    const button = render().props.children[0].props.children[1].props;
    assert.equal(button.label, label);
    button.onPress();
    button.onPress();
    await new Promise(resolve => setImmediate(resolve));
  };
  await press("Check subscriptions");
  await press("Open Claude chat");
  assert.deepEqual(opened, []);
  await press("Open Codex chat");
  assert.deepEqual(opened, ["native"]);
  assert.deepEqual(requests.map(r => r.action), ["check", "open", "open"]);
  await press("Check subscriptions");
  assert.match(JSON.stringify(render()), /Couldn’t verify/);
  assert.doesNotMatch(JSON.stringify(render()), /private/);
});
