import assert from "node:assert/strict";
import http from "node:http";
import { register } from "node:module";
import test from "node:test";

register("./ts-resolve.mjs", import.meta.url);

const {
  MAX_HOST_ALIAS_LEN,
  hostContributionId,
  hostSidebarTitle,
  normalizeHostAlias,
  normalizeWebRootUrl,
  resolveHostDisplayAlias,
  sanitizeExternalUrl,
  shouldShowHostAlias,
} = await import("../shared/host.ts");
const { readHostInfo, resolveHostAlias, resolveWebUrl } = await import("../server/host.ts");
const { orderUpRowLabel } = await import("../client/plugin-views.ts");

const PASEO_ID_RE = /^[a-z][a-z0-9-]*$/;

function listen(handler) {
  return new Promise((resolve, reject) => {
    const server = http.createServer(handler);
    server.on("error", reject);
    server.listen(0, "127.0.0.1", () => {
      const address = server.address();
      resolve({
        url: `http://127.0.0.1:${address.port}`,
        close: () =>
          new Promise((done) => {
            server.closeAllConnections?.();
            server.close(done);
          }),
      });
    });
  });
}

test("normalizeHostAlias trims, collapses spaces, rejects control chars, and caps length", () => {
  assert.equal(normalizeHostAlias("  lab  "), "lab");
  assert.equal(normalizeHostAlias("work   cloud"), "work cloud");
  assert.equal(normalizeHostAlias("   "), null);
  assert.equal(normalizeHostAlias(null), null);
  assert.equal(normalizeHostAlias("bad\nalias"), null);
  assert.equal(normalizeHostAlias("bad\x00alias"), null);
  assert.equal(normalizeHostAlias("a".repeat(50))?.length, MAX_HOST_ALIAS_LEN);
});

test("hostContributionId produces Paseo-valid, deterministic, collision-resistant IDs per serverId", () => {
  assert.equal(hostContributionId("order-up", null), "order-up");
  assert.equal(hostContributionId("order-up", "   "), "order-up");
  assert.equal(hostContributionId("builder-board", ""), "builder-board");

  const labId = hostContributionId("order-up", "srv_DemoBuilder1");
  const workId = hostContributionId("order-up", "srv_DemoRemote02");
  assert.match(labId, PASEO_ID_RE);
  assert.match(workId, PASEO_ID_RE);
  assert.notEqual(labId, workId);
  assert.equal(labId, hostContributionId("order-up", "srv_DemoBuilder1"));

  // Case-sensitive Paseo serverIds must never collide after slug lowercasing.
  const upper = hostContributionId("order-up", "srv_AbCdEf");
  const lower = hostContributionId("order-up", "srv_abcdef");
  assert.match(upper, PASEO_ID_RE);
  assert.match(lower, PASEO_ID_RE);
  assert.notEqual(upper, lower);

  // Non-ASCII or punctuation-only IDs still satisfy Paseo's strict regex.
  const weird = hostContributionId("builder-board", "///___");
  assert.match(weird, PASEO_ID_RE);
});

test("resolveHostDisplayAlias, shouldShowHostAlias, and hostSidebarTitle follow multi-host precedence", () => {
  assert.equal(
    resolveHostDisplayAlias({ configuredAlias: "work", hostLabel: "cloud-box-1", serverId: "srv_1" }),
    "work",
  );
  assert.equal(
    resolveHostDisplayAlias({ configuredAlias: null, hostLabel: "builder", serverId: "srv_1" }),
    "builder",
  );
  assert.equal(
    resolveHostDisplayAlias({ configuredAlias: "  ", hostLabel: "", serverId: "srv_1" }),
    "srv_1",
  );
  assert.equal(resolveHostDisplayAlias({}), "host");

  assert.equal(shouldShowHostAlias(1, null), false);
  assert.equal(shouldShowHostAlias(1, "   "), false);
  assert.equal(shouldShowHostAlias(2, null), true);
  assert.equal(shouldShowHostAlias(1, "lab"), true);

  assert.equal(hostSidebarTitle("order up", null), "order up");
  assert.equal(hostSidebarTitle("order up", "work"), "order up · work");
  assert.equal(hostSidebarTitle("Builder", "lab"), "Builder · lab");
});

test("orderUpRowLabel keeps order up visible on both single-host and aliased multi-host sidebar header rows", () => {
  const pulse = { coding: 1, gating: 1, queued: 0, blocked: false, exclusive: false };
  const exclusivePulse = { coding: 0, gating: 1, queued: 0, blocked: false, exclusive: true };
  assert.equal(orderUpRowLabel(0, null), "order up");
  assert.equal(orderUpRowLabel(0, null, "work"), "order up · work");
  assert.equal(orderUpRowLabel(2, null, "lab"), "order up · lab · 2 need attention");
  assert.equal(orderUpRowLabel(0, pulse, "lab"), "order up · lab · 1 working · 1 gating");
  assert.equal(orderUpRowLabel(0, exclusivePulse, "builder"), "order up · builder · 1 whole");
  assert.equal(orderUpRowLabel(2, pulse, "work"), "order up · work · 2 need attention · 1 working · 1 gating");
});

test("sanitizeExternalUrl and normalizeWebRootUrl reject unsafe or credentialed URLs", () => {
  assert.equal(sanitizeExternalUrl("https://order-up.work.example/builder/"), "https://order-up.work.example/builder/");
  assert.equal(normalizeWebRootUrl("https://order-up.work.example?x=1#y"), "https://order-up.work.example/");
  assert.equal(sanitizeExternalUrl("javascript:alert(1)"), null);
  assert.equal(sanitizeExternalUrl("https://user:pass@order-up.work.example/"), null);
  assert.equal(normalizeWebRootUrl(""), null);
});

test("readHostInfo resolves env vars, falls back to /api/v1/summary, and never invents a lab URL", async () => {
  assert.equal(resolveHostAlias({ ORDER_UP_HOST_ALIAS: "work" }), "work");
  assert.equal(resolveWebUrl({}), null);
  assert.equal(
    resolveWebUrl({ ORDER_UP_BOARD_URL: "https://order-up.work.example/builder/" }),
    "https://order-up.work.example/",
  );

  // Explicit env vars skip server consultation and derive boardUrl from ORDER_UP_URL.
  const fromEnv = await readHostInfo(
    {
      ORDER_UP_HOST_ALIAS: "work",
      ORDER_UP_URL: "https://order-up.work.example",
    },
    { consultServer: false },
  );
  assert.deepEqual(fromEnv, {
    alias: "work",
    webUrl: "https://order-up.work.example/",
    boardUrl: "https://order-up.work.example/builder/",
    fleetEnabled: false,
    embeddedInGhostKitchen: false,
  });

  // Unconfigured host returns nulls instead of leaking another host's domain.
  const empty = await readHostInfo({}, { consultServer: false });
  assert.deepEqual(empty, {
    alias: null,
    webUrl: null,
    boardUrl: null,
    fleetEnabled: false,
    embeddedInGhostKitchen: false,
  });

  // When env vars are unset, falls back to local order-up-server /api/v1/summary.
  const srv = await listen((req, res) => {
    assert.equal(req.url, "/api/v1/summary");
    res.writeHead(200, { "content-type": "application/json" });
    res.end(
      JSON.stringify({
        needsYouCount: 0,
        hostAlias: "work",
        publicUrl: "https://order-up.work.example",
        fleetEnabled: true,
      }),
    );
  });
  try {
    const fromServer = await readHostInfo({ ORDER_UP_SERVER_API: srv.url });
    assert.deepEqual(fromServer, {
      alias: "work",
      webUrl: "https://order-up.work.example/",
      boardUrl: "https://order-up.work.example/builder/",
      fleetEnabled: true,
      embeddedInGhostKitchen: false,
    });

    // Env overrides server values when both exist, while still picking up fleetEnabled.
    const envWins = await readHostInfo({
      ORDER_UP_SERVER_API: srv.url,
      ORDER_UP_HOST_ALIAS: "prod-work",
    });
    assert.equal(envWins.alias, "prod-work");
    assert.equal(envWins.webUrl, "https://order-up.work.example/");
    assert.equal(envWins.fleetEnabled, true);
  } finally {
    await srv.close();
  }
});

test("standalone sidebar rows survive unavailable host listings and late discovery after unload", async () => {
  const { registerOrderUpRow } = await import("../client/sidebar-registration.ts");
  const rows = new Map();
  const install = (identity) => registerOrderUpRow({
    rpc: () => identity,
    paseo: { hosts: { list: async () => { throw new Error("offline"); } } },
    addSidebarHeaderItem({ id, title }) {
      assert.equal(rows.has(id), false);
      rows.set(id, title);
      return () => rows.delete(id);
    },
  }, () => null);
  const first = install(Promise.resolve({ serverId: "a", alias: "First" }));
  assert.ok(rows.has("order-up"));
  await new Promise(setImmediate);
  const second = install(Promise.resolve({ serverId: "b", alias: "Second" }));
  await new Promise(setImmediate);
  assert.deepEqual([...rows.values()], ["order up · First", "order up · Second"]);
  first();
  second();
  const late = install(Promise.resolve({ serverId: "late" }));
  late();
  await new Promise(setImmediate);
  assert.equal(rows.size, 0);
  const fallback = install(Promise.reject(new Error("offline")));
  await new Promise(setImmediate);
  assert.ok(rows.has("order-up"));
  fallback();
});

test("collapsed rows bind from Paseo while host RPC stalls and tolerate rejected startup cleanup", async () => {
  const { registerOrderUpRow } = await import("../client/sidebar-registration.ts");
  const pending = Promise.withResolvers();
  const rows = new Set();
  const stop = registerOrderUpRow({
    rpc: () => pending.promise,
    paseo: { hosts: { list: async () => ({ self: { serverId: "east", label: "East" } }) } },
    addSidebarHeaderItem({ id }) {
      rows.add(id);
      return async () => {
        rows.delete(id);
        if (id === "order-up") throw new Error("already removed");
      };
    },
  }, () => null);
  await new Promise(setImmediate);
  assert.deepEqual([...rows], [hostContributionId("order-up", "east")]);
  pending.resolve({ serverId: "late" });
  await new Promise(setImmediate);
  assert.deepEqual([...rows], [hostContributionId("order-up", "east")]);
  await stop();
  assert.equal(rows.size, 0);
});
