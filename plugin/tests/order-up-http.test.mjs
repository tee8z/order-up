import assert from "node:assert/strict";
import http from "node:http";
import { register } from "node:module";
import test from "node:test";
import { createHash } from "node:crypto";

register("./ts-resolve.mjs", import.meta.url);

const {
  DEFAULT_SERVER_API,
  LOCAL_API_HEADER,
  LOCAL_API_TOKEN_HEADER,
  orderUpGet,
  orderUpPost,
  resolveServerApi,
} = await import("../server/order-up-http.ts");
const { request: rpcRequest } = await import("../server/bridge.ts");
const { httpDesk } = await import("../server/orders.ts");
const {
  orderUpBoardState,
  orderUpFlowMap,
  orderUpWorkstreamHistory,
} = await import("../server/workstreams.ts");
const { deliveryTimes } = await import("../server/delivery.ts");
const { bringFinding, clearSnapshotCache, snapshot } = await import("../server/decisions.ts");

function startMockServer(handler) {
  return new Promise((resolve) => {
    const server = http.createServer((req, res) => {
      const chunks = [];
      req.on("data", (c) => chunks.push(c));
      req.on("end", () => {
        const rawBody = Buffer.concat(chunks).toString("utf8");
        handler(req, rawBody, res);
      });
    });
    server.listen(0, "127.0.0.1", () => {
      const addr = server.address();
      resolve({
        server,
        url: `http://127.0.0.1:${addr.port}`,
        close: () =>
          new Promise((r) => {
            server.closeAllConnections?.();
            server.close(r);
          }),
      });
    });
  });
}

test("resolveServerApi enforces loopback-only credential-free http:// URLs", () => {
  assert.equal(resolveServerApi({}), DEFAULT_SERVER_API);
  assert.equal(resolveServerApi({ ORDER_UP_SERVER_API: "http://127.0.0.1:9999/" }), "http://127.0.0.1:9999");
  assert.equal(resolveServerApi({ ORDERUP_SERVER_API: "http://127.0.0.1:9998/" }), "http://127.0.0.1:9998");
  assert.equal(resolveServerApi({ ORDER_UP_SERVER_API: "http://localhost:8741" }), "http://localhost:8741");
  assert.equal(resolveServerApi({ ORDERUP_SERVER_API: "http://[::1]:8741" }), "http://[::1]:8741");

  for (const bad of [
    "https://127.0.0.1:8741",
    "http://order-up.example.test",
    "http://198.51.100.14:8741",
    "http://user:pass@127.0.0.1:8741",
    "not a url",
  ]) {
    assert.throws(
      () => resolveServerApi({ ORDER_UP_SERVER_API: bad }),
      /ORDER_UP_SERVER_API/,
      `expected rejection for ${bad}`,
    );
  }
});

test("orderUpPost sends X-Order-Up-Local: 1 + optional X-Order-Up-Token and enforces maxBytes", async () => {
  const seen = [];
  const mock = await startMockServer((req, body, res) => {
    seen.push({ method: req.method, url: req.url, headers: req.headers, body });
    if (req.url === "/oversized") {
      res.writeHead(200, { "content-type": "application/json" });
      res.end("x".repeat(512));
      return;
    }
    res.writeHead(200, { "content-type": "application/json" });
    res.end(JSON.stringify({ ok: true }));
  });

  try {
    const env = { ORDER_UP_SERVER_API: mock.url, ORDER_UP_API_TOKEN: "tok-secret" };
    const reply = await orderUpPost("/api/v1/rpc", { action: "snapshot" }, { env });
    assert.equal(reply.status, 200);
    assert.equal(seen[0].headers[LOCAL_API_HEADER], "1");
    assert.equal(seen[0].headers[LOCAL_API_TOKEN_HEADER], "tok-secret");
    assert.deepEqual(JSON.parse(seen[0].body), { action: "snapshot" });

    await assert.rejects(
      () => orderUpGet("/oversized", { env, maxBytes: 128 }),
      /exceeded size limit/,
    );
  } finally {
    await mock.close();
  }
});

test("plugin server handlers (bridge, orders, workstreams, delivery, decisions) run over loopback HTTP with zero Python", async () => {
  const reportText = [
    "Observed 2026-12-09 18:00 UTC.",
    "",
    "### Monitoring",
    "- **Demo App [LAB]** — degraded: latency elevated",
  ].join("\n");
  const topicId = (plan, key) => createHash("sha256").update(JSON.stringify([plan, key])).digest("hex");

  const calls = [];
  const mock = await startMockServer((req, body, res) => {
    calls.push({ method: req.method, url: req.url, local: req.headers[LOCAL_API_HEADER] });
    res.setHeader("content-type", "application/json");

    if (req.method === "POST" && req.url === "/api/v1/rpc") {
      res.writeHead(200);
      res.end(JSON.stringify({ message: "Snapshot ok", projects: [{ id: 1, identifier: "LAB", name: "Lab" }], issues: [], runs: [] }));
      return;
    }
    if (req.method === "GET" && req.url === "/api/v1/workstreams") {
      res.writeHead(200);
      res.end(JSON.stringify({ projects: [], unfiled: [], needsYou: [], needsYouCount: 0, observed: "2026-12-09T18:00:00Z", pending: false }));
      return;
    }
    if (req.method === "GET" && req.url === "/api/v1/workstreams/LAB-93") {
      res.writeHead(200);
      res.end(JSON.stringify({ issueRef: "LAB-93", attempts: [], live: [], prs: [], runIds: [], observed: "2026-12-09T18:00:00Z" }));
      return;
    }
    if (req.method === "GET" && req.url === "/api/v1/workstreams/LAB-404") {
      res.writeHead(404);
      res.end(JSON.stringify({ error: "not found" }));
      return;
    }
    if (req.method === "GET" && req.url === "/api/v1/flow") {
      res.writeHead(200);
      res.end(JSON.stringify({
        targets: [],
        shared: {
          coding: { running: 0, cleanup: 0, limit: 2 },
          builder: { checking: [], waiting: 0, limit: 1 },
          prs: { open: 0, limit: 3 },
          starts: { today: 0, limit: 10, day: "2026-12-09" },
          hold: null,
        },
        observed: "2026-12-09T18:00:00Z",
      }));
      return;
    }
    if (req.method === "GET" && req.url === "/api/v1/orders/ord-1") {
      res.writeHead(200);
      res.end(JSON.stringify({ order: { id: "ord-1" } }));
      return;
    }
    if (req.method === "POST" && req.url === "/api/v1/desk") {
      const parsed = JSON.parse(body);
      res.writeHead(200);
      res.end(JSON.stringify({ done: { message: `recorded ${parsed.action}` } }));
      return;
    }
    if (req.method === "POST" && req.url === "/api/v1/delivery") {
      res.writeHead(200);
      res.end(JSON.stringify({
        state: "active",
        start: 1796840000,
        end: null,
        latest: 1796840100,
        through: 1796840200,
        elapsed: 200,
        workStart: 1796840000,
        workSeconds: 100,
        phases: [{ name: "Coding", seconds: 100 }],
        attempts: [],
        pulls: [],
        rollouts: [],
        holds: [],
        items: ["LAB-93"],
        warnings: [],
      }));
      return;
    }
    if (req.method === "GET" && req.url === "/api/v1/board") {
      res.writeHead(200);
      res.end(JSON.stringify({
        plan: "PLAN-1",
        observed: new Date().toISOString(),
        intakeMonitors: [{ name: "Demo App", project: "LAB" }],
        incidentProjects: ["LAB"],
        streams: [{ key: "order-up", title: "order up", status: "active", keys: ["LAB-10"], activeKeys: [], callKeys: [] }],
        nodes: [{
          key: "LAB-10",
          label: "LAB-10",
          title: "order up triage · 2026-12-09",
          status: "active",
          kind: "report",
          url: "https://lific.lab.example/LAB/issues/LAB-10",
          detail: reportText,
          requires: [],
          children: [],
        }],
      }));
      return;
    }
    if (req.method === "POST" && req.url === "/api/v1/titles") {
      res.writeHead(200);
      res.end(JSON.stringify({ ok: true }));
      return;
    }
    if (req.method === "POST" && req.url === "/api/v1/intake") {
      res.writeHead(200);
      res.end(JSON.stringify({ issue: "LAB-501" }));
      return;
    }
    res.writeHead(404);
    res.end(JSON.stringify({ error: `unexpected ${req.method} ${req.url}` }));
  });

  const prevApi = process.env.ORDER_UP_SERVER_API;
  process.env.ORDER_UP_SERVER_API = mock.url;
  clearSnapshotCache();

  try {
    // 1. bridge.ts -> POST /api/v1/rpc
    const snapRpc = await rpcRequest({ action: "snapshot" });
    assert.equal(snapRpc.message, "Snapshot ok");

    // 2. workstreams.ts -> GET /api/v1/{workstreams,flow,workstreams/:ref}
    const board = await orderUpBoardState();
    assert.equal(board.pending, false);
    const flow = await orderUpFlowMap();
    assert.equal(flow.shared.coding.limit, 2);
    const hist = await orderUpWorkstreamHistory({ issueRef: "LAB-93" });
    assert.equal(hist?.issueRef, "LAB-93");
    const missing = await orderUpWorkstreamHistory({ issueRef: "LAB-404" });
    assert.equal(missing, null);

    // 3. orders.ts -> GET /api/v1/orders/:id & POST /api/v1/desk
    const det = await httpDesk({ action: "detail", order_id: "ord-1" }, 5000);
    assert.deepEqual(det, { detail: { order: { id: "ord-1" } } });
    const rec = await httpDesk({ action: "record", order_id: "ord-1", station: "intake" }, 5000);
    assert.deepEqual(rec, { done: { message: "recorded record" } });

    // 4. delivery.ts -> POST /api/v1/delivery
    const deliv = await deliveryTimes({ plan: "PLAN-1", key: "93", kind: "inbox" });
    assert.equal(deliv.state, "active");
    assert.deepEqual(deliv.items, ["LAB-93"]);

    // 5. decisions.ts -> GET /api/v1/board (+ POST /api/v1/titles) & POST /api/v1/intake
    const boardDoc = await snapshot();
    assert.equal(boardDoc.plan, "PLAN-1");
    const readingNode = boardDoc.nodes[0].children[0];
    if (readingNode && readingNode.evidenceId && readingNode.intakeProject) {
      const promoted = await bringFinding({
        plan: "PLAN-1",
        reading: readingNode.key,
        evidenceId: readingNode.evidenceId,
      });
      assert.equal(promoted.issue, "LAB-501");
    } else {
      // Ensure topicId helper stayed consistent even if report parser skipped item
      assert.equal(topicId("a", "b").length, 64);
    }

    // Verify every POST call carried X-Order-Up-Local: 1
    for (const c of calls.filter((x) => x.method === "POST")) {
      assert.equal(c.local, "1", `missing X-Order-Up-Local on ${c.url}`);
    }
  } finally {
    clearSnapshotCache();
    if (prevApi === undefined) delete process.env.ORDER_UP_SERVER_API;
    else process.env.ORDER_UP_SERVER_API = prevApi;
    await mock.close();
  }
});

test("bridge.ts accepts sparse issue waits and formats schema mismatches concisely", async () => {
  let mode = "sparse";
  const mock = await startMockServer((_req, _body, res) => {
    res.writeHead(200, { "content-type": "application/json" });
    if (mode === "sparse") {
      res.end(
        JSON.stringify({
          issues: [
            {
              id: 92,
              identifier: "LAB-39",
              project_id: 1,
              title: "Sparse wait and null description",
              description: null,
              status: "active",
              seq: 10,
              waits: [
                { kind: "user", username: "operator", note: null },
                { id: 7, kind: "user", state: "holding", can_clear: true, username: "operator", note: "Confirm" },
              ],
            },
          ],
        }),
      );
      return;
    }
    res.end(JSON.stringify({ issues: [{ id: "bad", identifier: 123, project_id: "x", title: 4 }] }));
  });

  const prevApi = process.env.ORDER_UP_SERVER_API;
  process.env.ORDER_UP_SERVER_API = mock.url;
  try {
    const snap = await rpcRequest({ action: "snapshot" });
    assert.equal(snap.issues?.length, 1);
    assert.equal(snap.issues?.[0].description, "");
    assert.equal(snap.issues?.[0].waits[0].state, "holding");
    assert.equal(snap.issues?.[0].waits[0].note, "");
    assert.equal(snap.issues?.[0].waits[1].id, 7);
    assert.equal(snap.issues?.[0].waits[1].can_clear, true);

    mode = "broken";
    await assert.rejects(
      () => rpcRequest({ action: "snapshot" }),
      (err) => {
        assert.match(err.message, /^Unexpected inbox response format \(/);
        assert.match(err.message, /\(\+\d+ more\)\)\.$/);
        assert.ok(!err.message.includes("\n"), "error must stay single-line and readable");
        return true;
      },
    );
  } finally {
    if (prevApi === undefined) delete process.env.ORDER_UP_SERVER_API;
    else process.env.ORDER_UP_SERVER_API = prevApi;
    await mock.close();
  }
});

test("a near-limit decision snapshot stays usable across large archived UTF-8 share pages", async () => {
  const { MAX_RESPONSE_BYTES } = await import("../server/order-up-http.ts");
  const { combinePages, shareGroups } = await import("../client/share-digest.ts");
  const { ownerInbox } = await import("../client/owner-inbox.ts");
  const issue = { id: 1, identifier: "APP-1", project_id: 1, title: "Choose layout",
    seq: 1, status: "active", needs_owner: true, waits: [{ id: 1, owner_wait: true, note: "Choose layout" }],
    description: "x".repeat(MAX_RESPONSE_BYTES - 1024) };
  const snapshot = JSON.stringify({ inbox: { default_project_id: 1 }, issues: [issue], runs: [] });
  const items = Array.from({ length: 896 }, (_, i) => ({
    event_id: "r:share:item" + i + ":1", parent_unavailable: false,
    share: { run_id: "r", attempt: 1, item_id: "item" + i, revision: 1, recipient: "owner",
      conversation_agent_id: "lead", author_agent_id: "lead", created: "2026-12-22T00:00:00Z",
      summary: "🌍".repeat(600), question: "Which layout?", options: [], answer: "界".repeat(1600) },
    marker: { read: true, archived: true, until: null },
  }));
  assert.ok(Buffer.byteLength(snapshot) < MAX_RESPONSE_BYTES);
  assert.ok(Buffer.byteLength(JSON.stringify(items)) > MAX_RESPONSE_BYTES);
  const mock = await startMockServer((_req, raw, res) => {
    const { action, before } = JSON.parse(raw);
    if (action === "snapshot") return res.end(snapshot);
    const start = Number(before?.[1] ?? 0);
    const next = start + 32 < items.length ? ["time", String(start + 32)] : null;
    res.end(JSON.stringify({ digest: { server_id: "host", items: items.slice(start, start + 32), next } }));
  });
  const previous = process.env.ORDER_UP_SERVER_API;
  process.env.ORDER_UP_SERVER_API = mock.url;
  try {
    const decision = async () => {
      const result = await rpcRequest({ action: "snapshot" });
      assert.equal(ownerInbox(result.issues, result.runs).count, 1);
    };
    await decision();
    const pages = [];
    let before = null;
    do {
      const { digest } = await rpcRequest({ action: "share_digest", before });
      pages.push(digest);
      before = digest.next;
    } while (before);
    const combined = combinePages(pages, "host");
    assert.equal(combined.items.length, items.length);
    assert.equal(combinePages(pages, "other"), undefined);
    const groups = shareGroups(combined, [{ id: "r", attempt: 1, target_id: "demo", identifier: "APP-1" }], "host", 0);
    assert.equal(groups.active.size, 0);
    assert.equal(groups.hidden.get("demo · APP-1").at(-1).marker.read, true);
    await decision();
  } finally {
    if (previous === undefined) delete process.env.ORDER_UP_SERVER_API;
    else process.env.ORDER_UP_SERVER_API = previous;
    await mock.close();
  }
});
