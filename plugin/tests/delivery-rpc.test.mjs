import assert from "node:assert/strict";
import { once } from "node:events";
import http from "node:http";
import { register } from "node:module";
import test from "node:test";

register("./ts-resolve.mjs", import.meta.url);

const { fleetDeliveryQuerySchema } = await import("../shared/fleet.ts");
const { readFleetDelivery } = await import("../server/fleet.ts");

const range = { from: "2026-11-01T04:00:00.000Z", until: "2026-11-02T05:00:00.000Z" };
const page = {
  ...range,
  observed_at: "2026-11-03T00:00:00+00:00",
  partial: true,
  counts: { merged: 2, deployed: 1, completed: 2, attention: 3 },
  total: 3,
  items: [{
    kind: "attention",
    at: "2026-11-02T22:30:00Z",
    repository: "org/app",
    source: "alice",
    team: "R&D",
    target_id: "app+docs",
    run_id: "run-42",
    identifier: "APP-42",
    title: "Publish docs",
    pr_url: null,
    environment: null,
    revision: null,
    stage: "failed",
    reason: "failed",
  }],
  repositories: ["org/app"],
  projects: ["app+docs"],
  teams: ["R&D"],
};

async function loopback(t, handler) {
  const server = http.createServer(handler);
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  t.after(() => new Promise((resolve) => server.close(resolve)));
  return { ORDER_UP_SERVER_API: `http://127.0.0.1:${server.address().port}` };
}

test("delivery forwards read-only filters, pagination and partial coverage over loopback", async (t) => {
  const requests = [];
  const env = await loopback(t, (req, res) => {
    requests.push({ method: req.method, url: req.url, auth: req.headers.authorization });
    res.end(JSON.stringify(page));
  });
  const query = {
    ...range, kind: "attention", repo: "org/app", project: "app+docs", team: "R&D",
    offset: 0, limit: 1,
  };
  assert.deepEqual(await readFleetDelivery(query, env), page);
  assert.deepEqual(requests, [{
    method: "GET",
    url: `/api/v1/fleet/delivery?${new URLSearchParams(query)}`,
    auth: undefined,
  }]);
});

test("delivery rejects invalid ranges, blank filters and out-of-bounds pages", () => {
  assert.deepEqual(fleetDeliveryQuerySchema.parse(range), range);
  const max = { ...range, until: "2027-11-02T05:00:00Z", offset: 0xffff_ffff, limit: 100 };
  assert.deepEqual(fleetDeliveryQuerySchema.parse(max), max);
  for (const invalid of [
    { from: undefined }, { until: range.from }, { until: "2026-11-01" },
    { until: "2027-11-02T05:00:00.001Z" }, { from: "2026-11-01T00:00:00-04:00" },
    { kind: "unknown" }, { team: " " }, { token: "untrusted" }, { limit: 0 },
    { limit: 101 }, { limit: 1.5 }, { offset: -1 }, { offset: 2 ** 32 },
  ]) {
    assert.equal(fleetDeliveryQuerySchema.safeParse({ ...range, ...invalid }).success, false);
  }
});

test("delivery never presents denied or malformed replies as an empty page", async (t) => {
  await assert.rejects(readFleetDelivery(range, { ORDER_UP_SERVER_API: "http://external.invalid" }), /loopback/);
  let status = 403;
  let body = JSON.stringify({ error: "private detail" });
  const env = await loopback(t, (_req, res) => {
    res.writeHead(status);
    res.end(body);
  });
  await assert.rejects(readFleetDelivery(range, env), { message: "Fleet delivery failed (HTTP 403)." });
  status = 200;
  for (const invalid of [
    "invalid JSON",
    JSON.stringify({ ...page, partial: undefined }),
    JSON.stringify({ ...page, counts: { merged: 2 } }),
    JSON.stringify({ ...page, items: [{ ...page.items[0], kind: "all" }] }),
  ]) {
    body = invalid;
    await assert.rejects(readFleetDelivery(range, env), /Unexpected Fleet delivery payload/);
  }
});
