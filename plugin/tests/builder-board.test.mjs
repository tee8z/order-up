import assert from "node:assert/strict";
import http from "node:http";
import { register } from "node:module";
import test from "node:test";

register("./ts-resolve.mjs", import.meta.url);
const {
  builderPulse,
  groupWorkers,
  builderPulseA11y,
  builderRowLabel,
  builderSummary,
  orderUpWebUrl,
} = await import("../shared/builder-board.ts");

const SAMPLE_BOARD_URL = "https://order-up.example.test/builder/";

const emptyExtras = {
  errorMessage: null,
  coding: 0,
  attention: 0,
  errors: 0,
  gateFull: false,
  gateBlocked: false,
  nextWaitSummary: null,
  queueOldestMinutes: null,
  recentMedianWaitMinutes: null,
  recentMedianRunMinutes: null,
  poolGb: 0,
  poolJobs: 0,
  memTotalGb: 0,
  paseoMemoryGb: null,
  paseoMemoryMaxGb: null,
  agentsMemoryGb: null,
  agentsMemoryMaxGb: null,
  layout: null,
  waitingGates: [],
  codingUnits: [],
  recentGates: [],
  repeatFailures: [],
  activeUnits: [],
  staleGates: [],
  witnessAlerts: [],
};
const {
  MAX_RESPONSE_BYTES,
  builderBoardSummary,
  createBuilderBoardHub,
  parseBoardPayload,
  readBuilderBoard,
  resolveBoardApi,
  resolveBoardEventsUrl,
  resolveBoardJsonEventsUrl,
  resolveBoardUrl,
  startBuilderBoardStream,
} = await import("../server/builder-board.ts");

function listen(handler) {
  return new Promise((resolve, reject) => {
    const server = http.createServer(handler);
    server.on("error", reject);
    server.listen(0, "127.0.0.1", () => {
      const address = server.address();
      resolve({
        server,
        url: `http://127.0.0.1:${address.port}/api/board.json`,
        close: () =>
          new Promise((done) => {
            server.closeAllConnections?.();
            server.close(done);
          }),
      });
    });
  });
}

test("builderRowLabel formats loading, live counts, unreachable, and RPC failure states", () => {
  assert.equal(builderRowLabel(undefined), "Builder");
  assert.equal(builderRowLabel(undefined, false, "lab"), "Builder · lab");
  assert.equal(builderRowLabel(undefined, true), "Builder: unreachable");
  assert.equal(builderRowLabel(undefined, true, "work"), "Builder · work: unreachable");
  const live = { reachable: true, coding: 2, running: 1, waiting: 8, url: SAMPLE_BOARD_URL };
  assert.equal(builderRowLabel(live), "2 working · 8 queued · 1 gating");
  assert.equal(builderRowLabel(live, false, "lab"), "lab · 2 working · 8 queued · 1 gating");
  assert.equal(builderRowLabel(live, true), "Builder: unreachable");
  // Working and gating keep their places at zero so the two are always comparable.
  assert.equal(builderRowLabel({ ...live, coding: 3, running: 0, waiting: 0 }), "3 working · 0 gating");
  assert.equal(builderRowLabel({ ...live, coding: 0, waiting: 0 }), "0 working · 1 gating");
  // A board from before coding counts still reports its gates in pipeline order.
  assert.equal(
    builderRowLabel({ reachable: true, running: 1, waiting: 2, url: SAMPLE_BOARD_URL }),
    "0 working · 2 queued · 1 gating",
  );
  assert.equal(
    builderRowLabel({ reachable: true, running: 0, waiting: 0, url: SAMPLE_BOARD_URL }),
    "Builder: idle",
  );
  assert.equal(
    builderRowLabel({ reachable: true, running: 0, waiting: 0, url: SAMPLE_BOARD_URL }, false, "work"),
    "Builder · work: idle",
  );
  // An agent that stopped or waits on the owner sits on the coding bench but is not working.
  const bench = [{ signal: "stopped" }, { signal: "decision" }, { signal: "moving" }];
  assert.deepEqual(builderPulse({ ...live, coding: 3, codingUnits: bench }), {
    coding: 1,
    gating: 1,
    queued: 8,
    blocked: false,
    exclusive: false,
  });
  // Exclusive whole-builder runs and blocked queues stand out in pipeline order.
  assert.deepEqual(
    builderPulse({ ...live, gateBlocked: true, layout: { mode: "exclusive" } }),
    { coding: 2, gating: 1, queued: 8, blocked: true, exclusive: true },
  );
  assert.equal(
    builderRowLabel({ ...live, gateBlocked: true, layout: { mode: "exclusive" } }),
    "2 working · ⊘ 8 queued · 1 whole",
  );
  assert.equal(
    builderRowLabel({ ...live, waiting: 0, layout: { mode: "exclusive" } }),
    "2 working · 1 whole",
  );
  assert.equal(
    builderRowLabel({ ...live, gateBlocked: true, layout: { mode: "shared" } }),
    "2 working · ⊘ 8 queued · 1 gating",
  );
  assert.equal(
    builderPulseA11y(builderPulse({ ...live, gateBlocked: true, layout: { mode: "exclusive" } })),
    "Builder: 2 working, 8 queued, blocked, 1 whole builder",
  );
  assert.equal(
    builderPulseA11y(builderPulse({ reachable: true, running: 0, waiting: 0, url: SAMPLE_BOARD_URL })),
    "Builder idle",
  );
  assert.equal(
    builderRowLabel({ ...live, coding: 1, running: 0, waiting: 0, codingUnits: [{ signal: "decision" }] }),
    "Builder: idle",
  );
  assert.equal(builderPulse({ ...live, reachable: false }), null);
  assert.equal(builderPulse(undefined), null);
  assert.equal(
    builderRowLabel({ reachable: false, running: 0, waiting: 0, url: SAMPLE_BOARD_URL }),
    "Builder: unreachable",
  );
});

test("readBuilderBoard reads running and waiting counts from loopback /api/board.json", async () => {
  let seenPath = null;
  const srv = await listen((req, res) => {
    seenPath = req.url;
    res.writeHead(200, { "content-type": "application/json" });
    res.end(JSON.stringify({ running_count: 2, waiting_count: 5 }));
  });
  try {
    const summary = await readBuilderBoard({
      ORDER_UP_BOARD_API: srv.url,
      ORDER_UP_BOARD_URL: "https://order-up.lab.example/builder/",
    });
    assert.equal(seenPath, "/api/board.json");
    assert.deepEqual(summary, {
      reachable: true,
      running: 2,
      waiting: 5,
      url: "https://order-up.lab.example/builder/",
      ...emptyExtras,
    });
  } finally {
    await srv.close();
  }
});

test("readBuilderBoard projects verifying/queued work units and stale gates for the Andon board", async () => {
  const srv = await listen((_req, res) => {
    res.writeHead(200, { "content-type": "application/json" });
    res.end(
      JSON.stringify({
        running_count: 1,
        waiting_count: 2,
        coding_count: 3,
        attention_count: 1,
        error_count: 0,
        gate_full: true,
        gate_blocked: true,
        next_wait_summary: "Exclusive gate waiting for shared slot",
        queue_oldest_minutes: 9.5,
        work_units: [
          {
            key: "agent:bench-only",
            project: "example/demo",
            title: "Bench coding unit",
            station: "coding",
            signal: "decision",
            agents: [{ id: "bench-only" }],
          },
          {
            key: "agent:verifying-1",
            project: "example/coordinator",
            title: "Coordinator checks",
            place: "feat/admin",
            station: "verifying",
            signal: "moving",
            gate_lane: "ordinary",
            minutes: 3.2,
            agents: [{ id: "agent-v1" }],
          },
          {
            key: "gate:deploy",
            project: "example/nixos-config",
            title: "lab-nixos-deploy-build-gated",
            place: "master",
            station: "queued",
            signal: "waiting",
            gate_lane: "exclusive",
            queue_position: 2,
            wait_reason: "An older gate request is waiting for capacity",
            minutes: 8.0,
            agents: [],
          },
        ],
        stale: [
          {
            project: "example/syncapp",
            title: "Stuck gate",
            place: "main",
            agent: "agent-stale",
            minutes: 25.0,
            owner: "lab-job-stuck.service",
          },
        ],
      }),
    );
  });
  try {
    const summary = await readBuilderBoard({ ORDER_UP_BOARD_API: srv.url });
    assert.equal(summary.reachable, true);
    assert.equal(summary.coding, 3);
    assert.equal(summary.attention, 1);
    assert.equal(summary.gateFull, true);
    assert.equal(summary.gateBlocked, true);
    assert.equal(summary.nextWaitSummary, "Exclusive gate waiting for shared slot");
    assert.equal(summary.queueOldestMinutes, 9.5);
    // Coding-bench-only units are omitted from activeUnits; verifying & queued are kept.
    assert.equal(summary.activeUnits.length, 2);
    assert.deepEqual(summary.activeUnits[0], {
      key: "agent:verifying-1",
      agentIds: ["agent-v1"],
      project: "example/coordinator",
      title: "Coordinator checks",
      place: "feat/admin",
      station: "verifying",
      signal: "moving",
      gateLane: "ordinary",
      queuePosition: null,
      waitReason: null,
      minutes: 3.2,
      issueRef: null,
    });
    assert.equal(summary.activeUnits[1].queuePosition, 2);
    assert.deepEqual(summary.staleGates, [
      {
        project: "example/syncapp",
        title: "Stuck gate",
        place: "main",
        agentId: "agent-stale",
        minutes: 25.0,
        owner: "lab-job-stuck.service",
        wasRunning: false,
      },
    ]);
  } finally {
    await srv.close();
  }
});

test("orderUpWebUrl derives the web root from the builder URL safely without hardcoded host fallbacks", () => {
  assert.equal(orderUpWebUrl(null), null);
  assert.equal(orderUpWebUrl(undefined), null);
  assert.equal(
    orderUpWebUrl("https://order-up.lab.example/builder"),
    "https://order-up.lab.example/",
  );
  assert.equal(
    orderUpWebUrl("https://order-up.lab.example/custom/builder/"),
    "https://order-up.lab.example/custom/",
  );
  assert.equal(orderUpWebUrl("javascript:alert(1)"), null);
  assert.equal(orderUpWebUrl("https://user:pass@order-up.lab.example/builder/"), null);
});

test("builderBoardSummary ignores the RPC input object and reads process.env", async () => {
  const srv = await listen((_req, res) => {
    res.writeHead(200, { "content-type": "application/json" });
    res.end(JSON.stringify({ running_count: 1, waiting_count: 3 }));
  });
  const prevApi = process.env.ORDER_UP_BOARD_API;
  const prevUrl = process.env.ORDER_UP_BOARD_URL;
  process.env.ORDER_UP_BOARD_API = srv.url;
  process.env.ORDER_UP_BOARD_URL = "https://order-up.lab.example/builder/";
  try {
    const summary = await builderBoardSummary({});
    assert.deepEqual(summary, {
      reachable: true,
      running: 1,
      waiting: 3,
      url: "https://order-up.lab.example/builder/",
      ...emptyExtras,
    });
  } finally {
    if (prevApi === undefined) delete process.env.ORDER_UP_BOARD_API;
    else process.env.ORDER_UP_BOARD_API = prevApi;
    if (prevUrl === undefined) delete process.env.ORDER_UP_BOARD_URL;
    else process.env.ORDER_UP_BOARD_URL = prevUrl;
    await srv.close();
  }
});

test("readBuilderBoard marks the board unreachable on errors, bad payloads, redirects, and oversized bodies", async () => {
  const huge = JSON.stringify({
    running_count: 1,
    waiting_count: 0,
    pad: "x".repeat(MAX_RESPONSE_BYTES + 1024),
  });
  const cases = [
    (_req, res) => { res.writeHead(503); res.end("down"); },
    (_req, res) => { res.writeHead(200, { "content-type": "application/json" }); res.end("{bad"); },
    (_req, res) => {
      res.writeHead(200, { "content-type": "application/json" });
      res.end(JSON.stringify({ running_count: -1, waiting_count: 0 }));
    },
    (_req, res) => {
      res.writeHead(200, { "content-type": "application/json" });
      res.end(JSON.stringify({ running_count: 1.5, waiting_count: 0 }));
    },
    (_req, res) => {
      res.writeHead(200, { "content-type": "application/json" });
      res.end(JSON.stringify({ running_count: "2", waiting_count: 0 }));
    },
    (_req, res) => {
      res.writeHead(200, { "content-type": "application/json" });
      res.end(JSON.stringify({}));
    },
    (_req, res) => {
      res.writeHead(200, { "content-type": "application/json" });
      res.end("null");
    },
    (_req, res) => {
      res.writeHead(200, { "content-type": "application/json" });
      res.end("[]");
    },
    (_req, res) => {
      res.writeHead(200, { "content-type": "application/json" });
      res.end(huge);
    },
    (_req, res) => {
      res.writeHead(302, { location: "http://127.0.0.1:1/other" });
      res.end();
    },
  ];
  for (const handler of cases) {
    const srv = await listen(handler);
    try {
      const summary = await readBuilderBoard({ ORDER_UP_BOARD_API: srv.url });
      assert.equal(summary.reachable, false);
      assert.ok(typeof summary.errorMessage === "string" && summary.errorMessage.length > 0);
      assert.deepEqual({ ...summary, errorMessage: null }, {
        reachable: false,
        running: 0,
        waiting: 0,
        url: null,
        ...emptyExtras,
      });
    } finally {
      await srv.close();
    }
  }
});

test("readBuilderBoard returns unreachable with the board URL when nothing listens", async () => {
  const srv = await listen((_req, res) => { res.end(); });
  const closedUrl = srv.url;
  await srv.close();
  const summary = await readBuilderBoard({ ORDER_UP_BOARD_API: closedUrl });
  assert.equal(summary.reachable, false);
  assert.ok(typeof summary.errorMessage === "string" && summary.errorMessage.length > 0);
  assert.deepEqual({ ...summary, errorMessage: null }, {
    reachable: false,
    running: 0,
    waiting: 0,
    url: null,
    ...emptyExtras,
  });
});

test("resolveBoardApi, resolveBoardUrl, and builderSummary enforce loopback/scheme and reject credentials", async () => {
  assert.equal(resolveBoardApi({}), "http://127.0.0.1:8740/api/board.json");
  assert.equal(resolveBoardApi({ ORDER_UP_BOARD_API: "   " }), "http://127.0.0.1:8740/api/board.json");
  assert.equal(
    resolveBoardApi({ ORDER_UP_SERVER_API: "http://127.0.0.1:8741/" }),
    "http://127.0.0.1:8741/builder/api/board.json",
  );
  assert.equal(
    resolveBoardApi({ ORDER_UP_BOARD_API: "http://localhost:8740/api/board.json" }),
    "http://localhost:8740/api/board.json",
  );
  assert.equal(
    resolveBoardApi({ ORDER_UP_BOARD_API: "http://[::1]:8740/api/board.json" }),
    "http://[::1]:8740/api/board.json",
  );
  for (const bad of [
    "http://169.254.169.254/latest/meta-data/",
    "https://127.0.0.1:8740/api/board.json",
    "http://attacker.example/api/board.json",
    "http://user:pass@127.0.0.1:8740/api/board.json",
    "not a url",
  ]) {
    assert.equal(resolveBoardApi({ ORDER_UP_BOARD_API: bad }), null, bad);
  }
  const blocked = await readBuilderBoard({ ORDER_UP_BOARD_API: "http://attacker.example/api/board.json" });
  assert.equal(blocked.reachable, false);
  assert.ok(typeof blocked.errorMessage === "string" && blocked.errorMessage.length > 0);
  assert.deepEqual({ ...blocked, errorMessage: null }, {
    reachable: false,
    running: 0,
    waiting: 0,
    url: null,
    ...emptyExtras,
  });

  assert.equal(resolveBoardUrl({}), null);
  assert.equal(resolveBoardUrl({ ORDER_UP_BOARD_URL: "   " }), null);
  assert.equal(
    resolveBoardUrl({ ORDER_UP_URL: "https://order-up.work.example" }),
    "https://order-up.work.example/builder/",
  );
  assert.equal(
    resolveBoardUrl({ ORDER_UP_BOARD_URL: "https://builder.example.test/" }),
    "https://builder.example.test/",
  );
  assert.equal(
    resolveBoardUrl({ ORDER_UP_BOARD_URL: "http://127.0.0.1:8740/" }),
    "http://127.0.0.1:8740/",
  );
  for (const bad of [
    "javascript:alert(1)",
    "file:///etc/passwd",
    "https://user:pass@order-up.example.test/builder/",
    "not a url",
  ]) {
    assert.equal(resolveBoardUrl({ ORDER_UP_BOARD_URL: bad }), null, bad);
    assert.equal(
      builderSummary.safeParse({ reachable: true, running: 0, waiting: 0, url: bad }).success,
      false,
      bad,
    );
  }
  assert.equal(
    builderSummary.safeParse({ reachable: true, running: 0, waiting: 0, url: null }).success,
    true,
  );
});

test("readBuilderBoard parses full Builder Lanes layout, waiting queue, coding bench, recent gates, and memory", async () => {
  const srv = await listen((_req, res) => {
    res.writeHead(200, { "content-type": "application/json" });
    res.end(
      JSON.stringify({
        running_count: 1,
        waiting_count: 1,
        coding_count: 1,
        attention_count: 0,
        error_count: 0,
        pool_gb: 27,
        pool_jobs: 24,
        mem_total_gb: 31,
        agents_memory_gb: 2.3,
        agents_memory_max_gb: 10.0,
        paseo_memory_gb: 1.3,
        paseo_memory_max_gb: 4.0,
        gate_full: true,
        gate_blocked: true,
        next_wait_summary: "6 GiB, 14 jobs left — #1 (acme/app) needs 18 GiB, 4 jobs",
        layout: {
          mode: "shared",
          used_gb: 12.0,
          used_jobs: 4,
          limit_gb: 18,
          limit_jobs: 18,
          slots: [
            {
              project: "acme/app",
              lane: "ordinary",
              priority: 50,
              budget_gb: 12.0,
              jobs: 4,
              title: "app-verify-1",
              place: "main",
              agent: "agent-1",
              agent_provider: "antigravity",
              agent_model: "gemini-4-neon",
              signal: "moving",
              minutes: 2.0,
              memory_gb: 3.8,
            },
            null,
            null,
          ],
        },
        waiting: [
          {
            project: "acme/worker",
            lane: "ordinary",
            priority: 60,
            budget_gb: 18.0,
            jobs: 4,
            title: "crap.sh · tests",
            place: "feat/x",
            agent: "agent-2",
            signal: "waiting",
            minutes: 3.0,
            queue_position: 1,
            display_reason: "6 GiB, 14 jobs left — #1 (acme/app) needs 18 GiB, 4 jobs",
          },
        ],
        coding: [
          {
            key: "agent:agent-3",
            project: "acme/service",
            issue_ref: "ACME-4",
            title: "Implement SSE",
            place: "feat/sse",
            signal: "moving",
            minutes: 1.0,
            agents: [{ id: "agent-3", provider: "antigravity", model: "gemini-4", role: "implement", status: "running" }],
          },
        ],
        recent: [
          { project: "acme/service", title: "check-2", outcome: "exit 1", ok: false, ran_minutes: 4.0, ago_minutes: 2.0, lane: "ordinary", paseo_agent: "agent-3" },
          { project: "acme/service", title: "check-1", outcome: "exit 1", ok: false, ran_minutes: 3.0, ago_minutes: 9.0, lane: "exclusive" },
        ],
        repeat_failures: [{ project: "acme/service", count: 2 }],
      }),
    );
  });
  try {
    const summary = await readBuilderBoard({ ORDER_UP_BOARD_API: srv.url });
    assert.equal(summary.reachable, true);
    assert.equal(summary.errorMessage, null);
    assert.equal(summary.agentsMemoryGb, 2.3);
    assert.equal(summary.agentsMemoryMaxGb, 10.0);
    assert.equal(summary.layout?.mode, "shared");
    if (summary.layout?.mode === "shared") {
      assert.equal(summary.layout.slots.length, 3);
      assert.equal(summary.layout.slots[0]?.title, "app-verify-1");
      assert.equal(summary.layout.slots[0]?.agentProvider, "antigravity");
      assert.equal(summary.layout.slots[0]?.agentModel, "gemini-4-neon");
      assert.equal(summary.layout.slots[0]?.memoryGb, 3.8);
      assert.equal(summary.layout.slots[1], null);
    }
    assert.equal(summary.waitingGates.length, 1);
    assert.equal(summary.waitingGates[0].priority, 60);
    assert.equal(summary.waitingGates[0].queuePosition, 1);
    assert.equal(summary.codingUnits.length, 1);
    assert.equal(summary.codingUnits[0].issueRef, "ACME-4");
    assert.equal(summary.codingUnits[0].agents[0]?.provider, "antigravity");
    assert.equal(summary.codingUnits[0].agents[0]?.model, "gemini-4");
    assert.equal(summary.recentGates.length, 2);
    assert.deepEqual(summary.repeatFailures, [{ project: "acme/service", count: 2 }]);
  } finally {
    await srv.close();
  }
});

test("resolveBoardEventsUrl derives loopback SSE path safely", () => {
  assert.equal(
    resolveBoardEventsUrl("http://127.0.0.1:8740/api/board.json"),
    "http://127.0.0.1:8740/events",
  );
  assert.equal(
    resolveBoardEventsUrl("http://127.0.0.1:8741/builder/api/board.json"),
    "http://127.0.0.1:8741/builder/events",
  );
  assert.equal(resolveBoardEventsUrl("https://order-up.lab.example/api/board.json"), null);
  assert.equal(resolveBoardEventsUrl("http://10.0.0.1:8740/api/board.json"), null);
  assert.equal(resolveBoardEventsUrl(null), null);
});

test("resolveBoardJsonEventsUrl derives loopback JSON SSE path safely", () => {
  assert.equal(
    resolveBoardJsonEventsUrl("http://127.0.0.1:8740/api/board.json"),
    "http://127.0.0.1:8740/api/events",
  );
  assert.equal(
    resolveBoardJsonEventsUrl("http://127.0.0.1:8741/builder/api/board.json"),
    "http://127.0.0.1:8741/builder/api/events",
  );
  assert.equal(resolveBoardJsonEventsUrl("https://order-up.lab.example/api/board.json"), null);
  assert.equal(resolveBoardJsonEventsUrl("http://10.0.0.1:8740/api/board.json"), null);
  assert.equal(resolveBoardJsonEventsUrl(null), null);
});

test("startBuilderBoardStream streams structured JSON directly from /api/events without polling /api/board.json", async () => {
  let boardJsonRequests = 0;
  let sseRes = null;
  const srv = await listen((req, res) => {
    if (req.url === "/api/events") {
      res.writeHead(200, {
        "content-type": "text/event-stream",
        "cache-control": "no-cache",
      });
      res.write(`event: board\ndata: ${JSON.stringify({ running_count: 1, waiting_count: 2 })}\n\n`);
      sseRes = res;
      return;
    }
    if (req.url === "/api/board.json") {
      boardJsonRequests += 1;
    }
    res.writeHead(404);
    res.end();
  });
  const controller = new AbortController();
  const pushed = [];
  let onPush = null;
  try {
    startBuilderBoardStream(
      {
        signal: controller.signal,
        async push(ev) {
          pushed.push(ev);
          onPush?.();
        },
      },
      { ORDER_UP_BOARD_API: srv.url },
    );

    const waitForCount = (target) =>
      new Promise((resolve, reject) => {
        if (pushed.length >= target) return resolve();
        const timer = setTimeout(
          () => reject(new Error(`timed out waiting for ${target} pushes (got ${pushed.length})`)),
          2500,
        );
        onPush = () => {
          if (pushed.length >= target) {
            clearTimeout(timer);
            resolve();
          }
        };
      });

    await waitForCount(1);
    assert.equal(pushed[0].running, 1);
    assert.equal(pushed[0].waiting, 2);
    assert.equal(boardJsonRequests, 0, "should not poll /api/board.json when /api/events is live");

    // Duplicate SSE board payload is diff-gated.
    sseRes.write(`event: board\ndata: ${JSON.stringify({ running_count: 1, waiting_count: 2 })}\n\n`);
    sseRes.write(`: keep-alive\n\n`);
    await new Promise((r) => setTimeout(r, 120));
    assert.equal(pushed.length, 1);

    // State transition arrives straight over JSON SSE with zero HTTP polling.
    sseRes.write(`event: board\ndata: ${JSON.stringify({ running_count: 3, waiting_count: 0 })}\n\n`);
    await waitForCount(2);
    assert.equal(pushed[1].running, 3);
    assert.equal(pushed[1].waiting, 0);
    assert.equal(boardJsonRequests, 0);
  } finally {
    controller.abort();
    sseRes?.end();
    await srv.close();
  }
});

test("createBuilderBoardHub shares one upstream SSE connection across many subscribers and closes when idle", async () => {
  let sseConnections = 0;
  let sseClosed = 0;
  let sseRes = null;
  const srv = await listen((req, res) => {
    if (req.url === "/api/events") {
      sseConnections += 1;
      res.writeHead(200, { "content-type": "text/event-stream", "cache-control": "no-cache" });
      res.write(`event: board\ndata: ${JSON.stringify({ running_count: 2, waiting_count: 1 })}\n\n`);
      sseRes = res;
      req.on("close", () => {
        sseClosed += 1;
      });
      return;
    }
    res.writeHead(404);
    res.end();
  });

  const hub = createBuilderBoardHub({ ORDER_UP_BOARD_API: srv.url });
  const c1 = new AbortController();
  const c2 = new AbortController();
  const p1 = [];
  const p2 = [];

  try {
    hub.subscribe({ signal: c1.signal, async push(ev) { p1.push(ev); } });
    for (let i = 0; i < 40 && p1.length < 1; i += 1) await new Promise((r) => setTimeout(r, 25));
    assert.equal(p1.length, 1);
    assert.equal(p1[0].running, 2);
    assert.equal(sseConnections, 1);

    // Second subscriber receives cached snapshot immediately without opening a second SSE stream.
    hub.subscribe({ signal: c2.signal, async push(ev) { p2.push(ev); } });
    for (let i = 0; i < 40 && p2.length < 1; i += 1) await new Promise((r) => setTimeout(r, 15));
    assert.equal(p2.length, 1);
    assert.equal(p2[0].running, 2);
    assert.equal(sseConnections, 1);
    assert.equal(hub.subscriberCount(), 2);

    // Upstream update fans out to both subscribers.
    sseRes.write(`event: board\ndata: ${JSON.stringify({ running_count: 0, waiting_count: 0 })}\n\n`);
    for (let i = 0; i < 40 && (p1.length < 2 || p2.length < 2); i += 1) {
      await new Promise((r) => setTimeout(r, 25));
    }
    assert.equal(p1[1].running, 0);
    assert.equal(p2[1].running, 0);
    assert.equal(sseConnections, 1);

    // Aborting both subscribers tears down the upstream SSE stream cleanly.
    c1.abort();
    assert.equal(hub.subscriberCount(), 1);
    c2.abort();
    assert.equal(hub.subscriberCount(), 0);
    for (let i = 0; i < 40 && sseClosed < 1; i += 1) await new Promise((r) => setTimeout(r, 25));
    assert.equal(sseClosed, 1);
  } finally {
    c1.abort();
    c2.abort();
    sseRes?.end();
    await srv.close();
  }
});

test("startBuilderBoardStream falls back to legacy /events + /api/board.json when /api/events is 404", async () => {
  let state = { running_count: 1, waiting_count: 0 };
  let sseRes = null;
  const srv = await listen((req, res) => {
    if (req.url === "/api/events") {
      res.writeHead(404);
      res.end("not found");
      return;
    }
    if (req.url === "/events") {
      res.writeHead(200, {
        "content-type": "text/event-stream",
        "cache-control": "no-cache",
      });
      res.write(": connected\n\n");
      sseRes = res;
      return;
    }
    res.writeHead(200, { "content-type": "application/json" });
    res.end(JSON.stringify(state));
  });
  const controller = new AbortController();
  const pushed = [];
  let onPush = null;
  try {
    startBuilderBoardStream(
      {
        signal: controller.signal,
        async push(ev) {
          pushed.push(ev);
          onPush?.();
        },
      },
      { ORDER_UP_BOARD_API: srv.url },
    );

    const waitForCount = (target) =>
      new Promise((resolve, reject) => {
        if (pushed.length >= target) return resolve();
        const timer = setTimeout(() => reject(new Error(`timed out waiting for ${target} pushes (got ${pushed.length})`)), 2500);
        onPush = () => {
          if (pushed.length >= target) {
            clearTimeout(timer);
            resolve();
          }
        };
      });

    await waitForCount(1);
    assert.equal(pushed[0].running, 1);
    assert.equal(pushed[0].waiting, 0);

    // Wait briefly for SSE handler to attach
    for (let i = 0; i < 40 && !sseRes; i += 1) {
      await new Promise((r) => setTimeout(r, 20));
    }
    assert.ok(sseRes, "SSE client should connect to /events");

    // Duplicate SSE event with unchanged state should be diff-gated (no extra push).
    sseRes.write("event: fragment\ndata: {\"html\":\"<div/>\"}\n\n");
    await new Promise((r) => setTimeout(r, 120));
    assert.equal(pushed.length, 1);

    // State change + SSE frame triggers immediate push.
    state = { running_count: 2, waiting_count: 1 };
    sseRes.write("event: fragment\ndata: {\"html\":\"<div>2</div>\"}\n\n");
    await waitForCount(2);
    assert.equal(pushed[1].running, 2);
    assert.equal(pushed[1].waiting, 1);
  } finally {
    controller.abort();
    sseRes?.end();
    await srv.close();
  }
});

test("parseBoardPayload preserves per-step queued/run timings on slots, phases, recent gates, and medians", () => {
  const summary = parseBoardPayload(
    {
      running_count: 1,
      waiting_count: 0,
      recent_median_wait_minutes: 1.5,
      recent_median_run_minutes: 3.2,
      layout: {
        mode: "shared",
        used_gb: 4,
        used_jobs: 4,
        limit_gb: 18,
        limit_jobs: 18,
        slots: [
          {
            project: "acme/app",
            lane: "ordinary",
            title: "tests",
            minutes: 4.0,
            queued_minutes: 1.5,
            phases: [
              { title: "fmt", state: "done", queued_minutes: 0.1, ran_minutes: 0.4 },
              { title: "tests", state: "running", queued_minutes: 1.5, ran_minutes: 4.0 },
            ],
          },
          null,
          null,
        ],
      },
      recent: [
        {
          project: "acme/app",
          title: "fmt",
          outcome: "exit 0",
          ok: true,
          queued_minutes: 1.5,
          ran_minutes: 3.2,
          ago_minutes: 5.0,
        },
      ],
    },
    "https://order-up.example.test/builder/",
  );

  assert.equal(summary.recentMedianWaitMinutes, 1.5);
  assert.equal(summary.recentMedianRunMinutes, 3.2);
  assert.equal(summary.layout?.mode, "shared");
  if (summary.layout?.mode === "shared") {
    assert.equal(summary.layout.slots[0]?.queuedMinutes, 1.5);
    assert.equal(summary.layout.slots[0]?.phases[0]?.ranMinutes, 0.4);
    assert.equal(summary.layout.slots[0]?.phases[1]?.queuedMinutes, 1.5);
  }
  assert.equal(summary.recentGates[0]?.queuedMinutes, 1.5);
  assert.equal(summary.recentGates[0]?.ranMinutes, 3.2);

  // Older servers omitting step timing fields and negative/NaN values normalize cleanly to null.
  const legacy = parseBoardPayload(
    {
      running_count: 1,
      waiting_count: 0,
      recent_median_wait_minutes: -2,
      recent_median_run_minutes: Number.NaN,
      layout: {
        mode: "shared",
        used_gb: 4,
        used_jobs: 4,
        limit_gb: 18,
        limit_jobs: 18,
        slots: [
          {
            project: "acme/app",
            lane: "ordinary",
            title: "tests",
            minutes: 4.0,
            queued_minutes: -1,
            phases: [{ title: "fmt", state: "done" }],
          },
          null,
          null,
        ],
      },
      recent: [
        {
          project: "acme/app",
          title: "fmt",
          outcome: "exit 0",
          ok: true,
          ran_minutes: 1.0,
          ago_minutes: 2.0,
        },
      ],
    },
    "https://order-up.example.test/builder/",
  );
  assert.equal(legacy.recentMedianWaitMinutes, null);
  assert.equal(legacy.recentMedianRunMinutes, null);
  if (legacy.layout?.mode === "shared") {
    assert.equal(legacy.layout.slots[0]?.queuedMinutes, null);
    assert.equal(legacy.layout.slots[0]?.phases[0]?.queuedMinutes, null);
    assert.equal(legacy.layout.slots[0]?.phases[0]?.ranMinutes, null);
  }
  assert.equal(legacy.recentGates[0]?.queuedMinutes, null);
  assert.deepEqual(legacy.witnessAlerts, []);
});

test("parseBoardPayload parses witness_alerts, filters invalid kinds, and enforces cap", () => {
  const summary = parseBoardPayload(
    {
      running_count: 1,
      waiting_count: 0,
      witness_alerts: [
        {
          kind: "thrashing",
          agent_id: "ag-thrash",
          title: "Fix flaky tests",
          project: "example/order-up",
          model: "sonnet",
          fail_streak: 4,
          minutes: 2.5,
          summary: "4 gate fails in a row",
        },
        {
          kind: "hung",
          agent_id: "ag-hung",
          title: "VM check",
          project: "example/nixos-config",
          model: null,
          fail_streak: 1,
          minutes: 5,
          summary: "Latest gate hung (exit 124) 5m ago",
        },
        {
          kind: "long_turn",
          agent_id: "ag-long",
          title: "Big refactor",
          project: "operator/demo",
          model: "gemini-4-neon",
          fail_streak: 0,
          minutes: 31,
          summary: "Running 31m with no gate yet",
        },
        {
          kind: "unknown_kind",
          agent_id: "ag-bad",
          title: "Ignored",
          summary: "Should be skipped",
        },
        {
          kind: "thrashing",
          agent_id: "",
          title: "Missing ID",
          summary: "Should be skipped",
        },
      ],
    },
    "https://order-up.example.test/builder/",
  );

  assert.equal(summary.witnessAlerts.length, 3);
  assert.deepEqual(summary.witnessAlerts[0], {
    kind: "thrashing",
    agentId: "ag-thrash",
    title: "Fix flaky tests",
    project: "example/order-up",
    model: "sonnet",
    failStreak: 4,
    minutes: 2.5,
    summary: "4 gate fails in a row",
  });
  assert.equal(summary.witnessAlerts[1].kind, "hung");
  assert.equal(summary.witnessAlerts[2].kind, "long_turn");
});

function cloudBoard(total, id, offset = 0) {
  const row = {
    id, repo: "acme/demo", pod: "pod-猫", node_name: "node-a", node_total: total - 1,
    node_degraded: 2, role: "verifier", state: "running", reason: null,
    observed_ms: 123, stale: false,
  };
  return {
    running_count: total - 1, waiting_count: 0,
    remote: {
      coverage: "fresh", observed_ms: 123, total, offset, omitted: total - 2,
      running: total - 1, coding: 0, provisioning: 1, queued: 0, degraded: 3,
      capacity: {
        coverage: "stale", observed_ms: 100, scope: "namespace", quota_cpu_millis: 8000,
        used_cpu_millis: 0, quota_mem_mib: null, used_mem_mib: null, slots_total: 10000, slots_used: null,
      },
      workers: [row, { ...row, id: "pending", node_name: null, node_total: 1,
        node_degraded: 1, pod: null, state: "provisioning", reason: "Scheduling" }],
    },
  };
}

test("remote groups preserve hidden degradation, unscheduled pods, and zero vs missing capacity", async () => {
  const srv = await listen((req, res) => {
    assert.equal(req.url, "/api/board.json?offset=24");
    res.end(JSON.stringify(cloudBoard(5000, "worker", 24)));
  });
  try {
    const page = await readBuilderBoard({ ORDER_UP_BOARD_API: srv.url }, 24);
    assert.equal(page.layout, null);
    assert.equal(page.remote.offset, 24);
    assert.equal(page.remote.omitted, 4998);
    assert.equal(page.remote.capacity.used_cpu_millis, 0);
    assert.equal(page.remote.capacity.used_mem_mib, null);
    const groups = groupWorkers(page.remote);
    assert.deepEqual(groups.map(([name]) => name), ["node-a", "Unscheduled / Pending"]);
    assert.equal(groups[0][1][0].node_degraded, 2);
    assert.equal(groups[1][1][0].reason, "Scheduling");
    assert.equal(builderRowLabel(page), "0 queued · 1 provisioning · 4999 running");
    assert.equal(
      builderRowLabel({ ...page, remote: { ...page.remote, provisioning: 0, queued: 2, running: 5, observed: 3 } }),
      "2 queued · 0 provisioning · 5 running · 3 observed",
    );
    assert.equal(
      builderRowLabel({ ...page, remote: { ...page.remote, provisioning: 0, queued: 0, running: 0, observed: 0 } }),
      "Builder: idle",
    );
    assert.equal(builderRowLabel({ ...page, remote: { ...page.remote, coverage: "missing" } }), "Builder: missing");
  } finally {
    await srv.close();
  }
});

test("expired cursor triggers a snapshot and duplicate-free convergence after a dropped frame", { timeout: 9000 }, async () => {
  const abort = new AbortController();
  const ids = [];
  const pushed = [];
  let polls = 0;
  const current = cloudBoard(5001, "new");
  const srv = await listen((req, res) => {
    if (req.url === "/api/board.json") {
      polls++;
      res.end(JSON.stringify(current));
      return;
    }
    ids.push(req.headers["last-event-id"]);
    if (ids.length === 2) {
      res.writeHead(410).end();
      return;
    }
    res.writeHead(200, { "content-type": "text/event-stream" });
    if (ids.length === 1) {
      const raw = Buffer.from(`id: old\r\nevent: board\r\ndata: ${JSON.stringify(cloudBoard(5000, "old"))}\r\n\r\n`);
      const split = raw.indexOf("猫") + 1;
      res.write(raw.subarray(0, split));
      res.end(raw.subarray(split));
    } else {
      res.write(`id: new\nevent: board\ndata: ${JSON.stringify(current)}\n\n` +
        `id: next\nevent: board\ndata: ${JSON.stringify(cloudBoard(5002, "next"))}\n\n`);
    }
  });
  try {
    await new Promise((resolve) => {
      startBuilderBoardStream({ signal: abort.signal, push: async (page) => {
        pushed.push(page.remote.workers[0].id);
        if (page.remote.total === 5002) resolve();
      } }, { ORDER_UP_BOARD_API: srv.url });
    });
    assert.deepEqual(ids, [undefined, "old", undefined]);
    assert.deepEqual(pushed, ["old", "new", "next"]);
    assert.equal(polls, 1);
  } finally {
    abort.abort();
    await srv.close();
  }
});

test("builder board accepts payloads above 256 KiB up to MAX_RESPONSE_BYTES", async () => {
  const srv = await listen((_req, res) => {
    const payload = JSON.stringify({
      ...cloudBoard(10, "large"),
      pad: "x".repeat(320 * 1024),
    });
    assert.ok(Buffer.byteLength(payload) > 256 * 1024);
    assert.ok(Buffer.byteLength(payload) < MAX_RESPONSE_BYTES);
    res.end(payload);
  });
  try {
    const summary = await readBuilderBoard({ ORDER_UP_BOARD_API: srv.url });
    assert.equal(summary.reachable, true);
    assert.equal(summary.remote?.total, 10);
  } finally {
    await srv.close();
  }
});

test("multibyte wire frame over the byte cap falls back to polling", { timeout: 6000 }, async () => {
  const abort = new AbortController();
  const pushed = [];
  let polls = 0;
  const srv = await listen((req, res) => {
    if (req.url === "/api/events") {
      const frame = `event: board\ndata: ${JSON.stringify({ ...cloudBoard(5000, "bad"), extra: "猫".repeat(Math.floor(MAX_RESPONSE_BYTES / 2)) })}\n\n`;
      assert.ok(frame.length < MAX_RESPONSE_BYTES && Buffer.byteLength(frame) > MAX_RESPONSE_BYTES);
      res.writeHead(200, { "content-type": "text/event-stream" }).write(frame);
    } else {
      res.end(JSON.stringify(cloudBoard(5000 + ++polls, `poll-${polls}`)));
    }
  });
  try {
    await new Promise((resolve) => {
      startBuilderBoardStream({ signal: abort.signal, push: async (page) => {
        pushed.push(page.remote.workers[0].id);
        if (polls === 2) resolve();
      } }, { ORDER_UP_BOARD_API: srv.url });
    });
    assert.deepEqual(pushed, ["poll-1", "poll-2"]);
  } finally {
    abort.abort();
    await srv.close();
  }
});

test("oversized detail fallback remains visible with its original totals", () => {
  const summary = parseBoardPayload({ running_count: 5050, waiting_count: 10, details_omitted: true }, null);
  assert.equal(summary.detailsOmitted, true);
  assert.equal(summary.running, 5050);
  assert.equal(summary.waiting, 10);
});
