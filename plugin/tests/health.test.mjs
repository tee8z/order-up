import assert from "node:assert/strict";
import http from "node:http";
import { register } from "node:module";
import test from "node:test";

register("./ts-resolve.mjs", import.meta.url);
const { formatHealthMinutes, formatHealthPct } = await import("../shared/health.ts");
const { MAX_RESPONSE_BYTES } = await import("../server/builder-board.ts");
const { parseHealthPayload, readBuilderHealth, resolveHealthApi } = await import(
  "../server/health.ts"
);

function listen(handler) {
  return new Promise((resolve, reject) => {
    const server = http.createServer(handler);
    server.on("error", reject);
    server.listen(0, "127.0.0.1", () => {
      const address = server.address();
      resolve({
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

test("resolveHealthApi derives loopback health URL and rejects remote or credentialed URLs", () => {
  assert.equal(
    resolveHealthApi("http://127.0.0.1:8740/api/board.json", 48),
    "http://127.0.0.1:8740/api/health.json?hours=48",
  );
  assert.equal(
    resolveHealthApi("http://localhost:8741/builder/api/board.json", 168),
    "http://localhost:8741/builder/api/health.json?hours=168",
  );
  assert.equal(
    resolveHealthApi("http://127.0.0.1:8740/", 24),
    "http://127.0.0.1:8740/api/health.json?hours=24",
  );
  assert.equal(resolveHealthApi("https://127.0.0.1:8740/api/board.json", 24), null);
  assert.equal(resolveHealthApi("http://example.com/api/board.json", 24), null);
  assert.equal(resolveHealthApi("http://user:pass@127.0.0.1:8740/api/board.json", 24), null);
});

test("parseHealthPayload normalizes metrics, wait causes, timeline, agents, models, and projects", () => {
  const report = parseHealthPayload({
    window_hours: 48,
    total_gates: 20,
    passed_gates: 14,
    failed_gates: 5,
    hung_gates: 1,
    cancelled_gates: 1,
    pass_rate_pct: 73.7,
    refire_rate_pct: 26.3,
    exclusive_gates: 8,
    shared_gates: 12,
    background_gates: 0,
    exclusive_pct: 40.0,
    total_wait_minutes: 180.5,
    total_run_minutes: 60.0,
    flow_efficiency_pct: 24.9,
    wait_p50_minutes: 2.0,
    wait_p90_minutes: 14.2,
    wait_max_minutes: 45.0,
    run_p50_minutes: 1.5,
    run_p90_minutes: 4.1,
    run_max_minutes: 12.0,
    stuck_agent_count: 1,
    timeline_hours: 2,
    timeline: [
      {
        project: "example/coordinator",
        title: "verify",
        lane: "exclusive",
        slot: 0,
        queued_offset_min: 10.0,
        admitted_offset_min: 15.0,
        end_offset_min: 20.0,
        outcome: "fail",
        agent_id: "a1",
      },
    ],
    wait_causes: [
      {
        cause: "Whole-builder drain (no budget contract)",
        admissions: 7,
        events: 14,
        total_wait_minutes: 120.0,
        p90_wait_minutes: 18.0,
        share_pct: 66.5,
      },
    ],
    agents: [
      {
        agent_id: "a1",
        title: "Fix verify",
        project: "example/coordinator",
        model: "gemini-4-neon",
        provider: "antigravity",
        status: "running",
        requires_attention: false,
        attention_reason: null,
        gates: 4,
        passed: 1,
        failed: 3,
        hung: 0,
        cancelled: 0,
        fail_streak: 3,
        stuck_reason: "Thrashing: 3 gate fails in a row",
        total_wait_minutes: 30.0,
        total_run_minutes: 10.0,
        recent_outcomes: ["ok", "fail", "fail", "fail"],
        last_gate_title: "verify",
        last_activity_minutes: 2.0,
      },
    ],
    models: [
      {
        model: "gemini-4-neon",
        provider: "antigravity",
        agents: 1,
        gates: 4,
        passed: 1,
        failed: 3,
        hung: 0,
        pass_rate_pct: 25.0,
        avg_fails_per_agent: 3.0,
        total_run_minutes: 10.0,
        total_wait_minutes: 30.0,
      },
    ],
    projects: [
      {
        project: "example/coordinator",
        gates: 8,
        passed: 3,
        failed: 5,
        pass_rate_pct: 37.5,
        exclusive_gates: 6,
        wait_p50_minutes: 4.0,
        wait_p90_minutes: 20.0,
        run_p50_minutes: 2.0,
        run_p90_minutes: 5.0,
        total_wait_minutes: 90.0,
        total_run_minutes: 20.0,
        top_slow_job: "verify",
        unmeasured_offender: true,
      },
    ],
  });

  assert.equal(report.reachable, true);
  assert.equal(report.totalGates, 20);
  assert.equal(report.flowEfficiencyPct, 24.9);
  assert.equal(report.waitCauses[0]?.cause, "Whole-builder drain (no budget contract)");
  assert.equal(report.agents[0]?.failStreak, 3);
  assert.equal(report.models[0]?.passRatePct, 25);
  assert.equal(report.projects[0]?.unmeasuredOffender, true);
  assert.equal(report.timeline.length, 1);

  const bad = parseHealthPayload({ hello: "world" }, 24);
  assert.equal(bad.reachable, false);
  assert.equal(bad.windowHours, 24);

  // Out-of-range percentages and negative/NaN numbers clamp cleanly.
  const clamped = parseHealthPayload({
    window_hours: 48,
    total_gates: 2,
    pass_rate_pct: 150,
    flow_efficiency_pct: -12,
    total_wait_minutes: -5,
    wait_p90_minutes: Number.NaN,
  });
  assert.equal(clamped.reachable, true);
  assert.equal(clamped.passRatePct, 100);
  assert.equal(clamped.flowEfficiencyPct, 0);
  assert.equal(clamped.totalWaitMinutes, 0);
  assert.equal(clamped.waitP90Minutes, null);
});

test("readBuilderHealth fetches loopback JSON and handles 404, bad JSON, and oversized bodies gracefully", async () => {
  let mode = "ok";
  const srv = await listen((req, res) => {
    if (mode === "404") {
      res.writeHead(404);
      res.end("not found");
      return;
    }
    if (mode === "bad-json") {
      res.writeHead(200, { "content-type": "application/json" });
      res.end("{not-json");
      return;
    }
    if (mode === "huge") {
      res.writeHead(200, { "content-type": "application/json" });
      res.end(" ".repeat(MAX_RESPONSE_BYTES + 1024));
      return;
    }
    if (req.url === "/api/health.json?hours=24") {
      res.writeHead(200, { "content-type": "application/json" });
      res.end(JSON.stringify({ window_hours: 24, total_gates: 3, passed_gates: 3 }));
      return;
    }
    res.writeHead(404);
    res.end();
  });

  try {
    const ok = await readBuilderHealth(24, { ORDER_UP_BOARD_API: srv.url });
    assert.equal(ok.reachable, true);
    assert.equal(ok.totalGates, 3);
    assert.equal(ok.passedGates, 3);

    mode = "404";
    const legacy = await readBuilderHealth(24, { ORDER_UP_BOARD_API: srv.url });
    assert.equal(legacy.reachable, false);
    assert.match(legacy.errorMessage ?? "", /\/api\/health\.json/);

    mode = "bad-json";
    const malformed = await readBuilderHealth(24, { ORDER_UP_BOARD_API: srv.url });
    assert.equal(malformed.reachable, false);

    mode = "huge";
    const huge = await readBuilderHealth(24, { ORDER_UP_BOARD_API: srv.url });
    assert.equal(huge.reachable, false);
    assert.match(huge.errorMessage ?? "", /size limit/i);
  } finally {
    await srv.close();
  }
});

test("health duration and percent formatters stay concise", () => {
  assert.equal(formatHealthMinutes(0.4), "<1m");
  assert.equal(formatHealthMinutes(12.4), "12m");
  assert.equal(formatHealthMinutes(150), "2.5h");
  assert.equal(formatHealthMinutes(900), "15h");
  assert.equal(formatHealthMinutes(null), "—");
  assert.equal(formatHealthMinutes(-1), "—");
  assert.equal(formatHealthPct(27.6), "28%");
  assert.equal(formatHealthPct(null), "—");
});

test("parseHealthPayload extracts RAM budget advice from scheduling groups", () => {
  const parsed = parseHealthPayload({
    window_hours: 24,
    total_gates: 31,
    scheduling: {
      groups: [
        {
          project: "adbatch/trupe",
          class: "normal",
          gates: 31,
          mean_request_gib: 15.3,
          mean_peak_gib: 5.0,
          advice: "Over-requested: 15.3 GiB avg vs 5.0 GiB avg peak (max 6.2 GiB across 31 gates). Consider ~9 GiB.",
        },
        {
          project: "tee8z/noaa-oracle",
          class: "normal",
          gates: 10,
          mean_request_gib: 6.0,
          mean_peak_gib: 3.8,
          advice: null,
        },
      ],
    },
  });
  assert.equal(parsed.ramAdvice.length, 1);
  assert.equal(parsed.ramAdvice[0].project, "adbatch/trupe");
  assert.equal(parsed.ramAdvice[0].gateClass, "normal");
  assert.equal(parsed.ramAdvice[0].gates, 31);
  assert.match(parsed.ramAdvice[0].advice, /Consider ~9 GiB/);
});
