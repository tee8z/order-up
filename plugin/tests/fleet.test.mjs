import assert from "node:assert/strict";
import http from "node:http";
import { register } from "node:module";
import test from "node:test";

register("./ts-resolve.mjs", import.meta.url);

const {
  formatCompactTokens,
  formatCycleDuration,
  formatEvalDurationMs,
  formatEvalKindLabel,
  formatLag,
  formatRatePct,
  formatTopologyLabel,
  safeFleetPrUrl,
  sortFleetModelEvals,
} = await import("../shared/fleet.ts");
const {
  createFleetStreamHub,
  parseFleetAnalyticsJson,
  readFleetAnalytics,
  readFleetDigest,
  readFleetEvals,
} = await import("../server/fleet.ts");
const { readHostInfo } = await import("../server/host.ts");
const {
  ORDER_UP_TABS,
  parseOrderUpTab,
  visibleOrderUpTabs,
} = await import("../client/plugin-views.ts");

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

test("standalone hosts hide Fleet tab and never request /api/v1/fleet/*", async () => {
  assert.deepEqual(visibleOrderUpTabs(false), ORDER_UP_TABS);
  assert.deepEqual(visibleOrderUpTabs(true), [...ORDER_UP_TABS, "Fleet"]);
  assert.equal(parseOrderUpTab("Fleet", false), null);
  assert.equal(parseOrderUpTab("Fleet", true), "Fleet");

  const requestedPaths = [];
  const srv = await listen((req, res) => {
    requestedPaths.push(req.url);
    if (req.url === "/api/v1/summary") {
      res.writeHead(200, { "content-type": "application/json" });
      res.end(JSON.stringify({ needsYouCount: 0, fleetEnabled: false }));
      return;
    }
    res.writeHead(404);
    res.end();
  });
  try {
    const info = await readHostInfo({ ORDER_UP_SERVER_API: srv.url });
    assert.equal(info.fleetEnabled, false);
    assert.deepEqual(requestedPaths, ["/api/v1/summary"]);
  } finally {
    await srv.close();
  }
});

test("fleet client enforces loopback guard and reads digest, analytics, and multiplexed SSE", async () => {
  // Non-loopback ORDER_UP_SERVER_API fails closed without contacting remote host.
  const denied = await readFleetDigest({}, { ORDER_UP_SERVER_API: "https://evil.example.com" });
  assert.equal(denied.reachable, false);
  assert.match(denied.errorMessage ?? "", /loopback/i);

  const sampleSnapshot = {
    schema_version: 1,
    observed_at: "2026-12-12T12:00:00+00:00",
    window_hours: 24,
    digest: {
      schema_version: 1,
      observed_at: "2026-12-12T12:00:00+00:00",
      window_hours: 24,
      sources: ["alice"],
      active_count: 1,
      needs_you_count: 0,
      stage_counts: { coding: 1 },
      window_summary: {
        total_in_window: 1,
        started: 1,
        active: 1,
        needs_you: 0,
        pr_open: 0,
        merged: 0,
        failed: 0,
        closed_or_cancelled: 0,
      },
      items: [
        {
          source: "alice",
          run_id: "r1",
          target_id: "alpha",
          repository: "org/alpha",
          identifier: "ALP-1",
          title: "Fleet task",
          stage: "coding",
          pr_url: "https://github.com/org/alpha/pull/10",
          created: "2026-12-12T11:00:00+00:00",
          updated: "2026-12-12T11:55:00+00:00",
          active: true,
          needs_you: false,
        },
      ],
    },
    land_queue: [],
    test_health: {
      window_days: 14,
      repository: null,
      query: null,
      counts: { healthy: 0, flaky: 0, broken: 0, unknown: 0 },
      tests: [],
    },
    replicas: [
      {
        dev_id: "alice",
        host_alias: "alice-pod",
        last_txid: 4,
        last_synced_at: "2026-12-12T11:59:58+00:00",
        lag_secs: 2,
        health: "healthy",
        repositories: ["org/alpha"],
      },
    ],
  };

  const sampleAnalytics = {
    schema_version: 1,
    observed_at: "2026-12-12T12:00:00+00:00",
    window: "7d",
    window_hours: 168,
    throughput: { started: 5, verified: 4, pr_opened: 4, merged: 3, failed: 1, active: 1 },
    by_repository: [
      { repository: "org/alpha", started: 5, pr_opened: 4, merged: 3, failed: 1, active: 1, developers: 2 },
    ],
    by_developer: [
      { dev_id: "alice", team: "platform", role: "staff", started: 3, pr_opened: 3, merged: 2, active: 1 },
    ],
    cycle_times: [{ stage: "coding", samples: 4, p50_secs: 600, p90_secs: 1200 }],
    models: [
      {
        provider: "claude",
        model: "opus-4",
        sessions: 4,
        review_rounds: 5,
        passed_rounds: 4,
        rework_rounds: 1,
        pass_rate: 0.8,
        rework_rate: 0.2,
      },
    ],
    rollouts: [{ repository: "org/alpha", environment: "production", rollouts: 2, p50_duration_secs: 95, p90_duration_secs: 140 }],
    test_health: {
      window_days: 14,
      repository: null,
      query: null,
      counts: { healthy: 1, flaky: 0, broken: 0, unknown: 0 },
      tests: [],
    },
  };

  let sseConnections = 0;
  const srv = await listen((req, res) => {
    if (req.url?.startsWith("/api/v1/fleet/digest")) {
      res.writeHead(200, { "content-type": "application/json" });
      res.end(JSON.stringify(sampleSnapshot));
      return;
    }
    if (req.url?.startsWith("/api/v1/fleet/analytics")) {
      res.writeHead(200, { "content-type": "application/json" });
      res.end(JSON.stringify(sampleAnalytics));
      return;
    }
    if (req.url?.startsWith("/api/v1/fleet/stream")) {
      sseConnections += 1;
      res.writeHead(200, { "content-type": "text/event-stream", "cache-control": "no-store" });
      res.write(`event: fleet\ndata: ${JSON.stringify(sampleSnapshot)}\n\n`);
      return;
    }
    res.writeHead(404);
    res.end();
  });

  try {
    const digest = await readFleetDigest({ hours: 24 }, { ORDER_UP_SERVER_API: srv.url });
    assert.equal(digest.reachable, true);
    assert.equal(digest.digest?.active_count, 1);
    assert.equal(digest.replicas[0]?.dev_id, "alice");

    const analytics = await readFleetAnalytics({ window: "7d" }, { ORDER_UP_SERVER_API: srv.url });
    assert.equal(analytics.reachable, true);
    assert.equal(analytics.throughput.merged, 3);
    assert.equal(analytics.by_developer[0]?.team, "platform");

    // Verify multiplexed SSE delivers live snapshot to two subscribers over one upstream stream.
    const hub = createFleetStreamHub({ ORDER_UP_SERVER_API: srv.url });
    const ac1 = new AbortController();
    const ac2 = new AbortController();
    const received1 = [];
    const received2 = [];
    const gotBoth = new Promise((resolve) => {
      const check = () => {
        if (received1.length > 0 && received2.length > 0) resolve();
      };
      hub.subscribe({
        signal: ac1.signal,
        push(next) {
          received1.push(next);
          check();
        },
      });
      hub.subscribe({
        signal: ac2.signal,
        push(next) {
          received2.push(next);
          check();
        },
      });
    });
    await gotBoth;
    assert.equal(sseConnections, 1);
    assert.equal(received1[0].replicas[0].dev_id, "alice");
    assert.equal(received2[0].replicas[0].dev_id, "alice");
    ac1.abort();
    ac2.abort();
    assert.equal(hub.subscriberCount(), 0);
  } finally {
    await srv.close();
  }
});

test("fleet formatting and URL sanitization helpers work cleanly", () => {
  assert.equal(formatCycleDuration(45), "45s");
  assert.equal(formatCycleDuration(600), "10m");
  assert.equal(formatCycleDuration(5400), "1.5h");
  assert.equal(formatCycleDuration(null), "—");
  assert.equal(formatLag(5), "5s lag");
  assert.equal(formatLag(180), "3m lag");
  assert.equal(formatRatePct(0.824), "82%");
  assert.equal(safeFleetPrUrl("https://github.com/org/alpha/pull/1"), "https://github.com/org/alpha/pull/1");
  assert.equal(safeFleetPrUrl("javascript:alert(1)"), null);
  assert.equal(formatEvalDurationMs(450), "450ms");
  assert.equal(formatEvalDurationMs(2340), "2.3s");
  assert.equal(formatEvalDurationMs(72_000), "1m 12s");
  assert.equal(formatEvalDurationMs(null), "—");
  assert.equal(formatCompactTokens(840), "840");
  assert.equal(formatCompactTokens(12_400), "12.4k");
  assert.equal(formatCompactTokens(1_500_000), "1.5M");
  assert.equal(formatTopologyLabel("coder_advisor"), "Line Cook + advisor");
  assert.equal(formatTopologyLabel("recon_coder_advisor"), "recon + Line Cook + advisor");
  assert.equal(formatTopologyLabel(""), null);
  assert.equal(formatEvalKindLabel("review_eval"), "Sous Chef Eval");
  assert.equal(formatEvalKindLabel("benchmark"), "Benchmark");
});

test("fleet analytics decodes cross-host eval scorecards, repeat rules, and legacy responses", async () => {
  // 1. Legacy analytics JSON without Phase 5 fields decodes cleanly with defaults.
  const legacy = parseFleetAnalyticsJson(
    JSON.stringify({
      schema_version: 1,
      observed_at: "2026-12-12T12:00:00+00:00",
      window: "7d",
      window_hours: 168,
      throughput: { started: 1, verified: 1, pr_opened: 1, merged: 1, failed: 0, active: 0 },
      by_repository: [],
      by_developer: [],
      cycle_times: [],
      models: [],
      rollouts: [],
      test_health: null,
    }),
    "7d",
  );
  assert.equal(legacy.eval_summary.total_runs, 0);
  assert.deepEqual(legacy.model_evals, []);
  assert.deepEqual(legacy.recent_eval_runs, []);
  assert.equal(legacy.lessons_summary.total_lessons, 0);
  assert.deepEqual(legacy.top_repeat_rules, []);

  // 2. Full Phase 5 analytics payload served via /api/v1/fleet/evals decodes cleanly.
  const richPayload = {
    schema_version: 1,
    observed_at: "2026-12-12T12:00:00+00:00",
    window: "30d",
    window_hours: 720,
    throughput: { started: 5, verified: 4, pr_opened: 4, merged: 3, failed: 1, active: 0 },
    by_repository: [],
    by_developer: [],
    cycle_times: [],
    models: [],
    rollouts: [],
    test_health: null,
    eval_summary: {
      total_runs: 3,
      review_eval_runs: 2,
      benchmark_runs: 1,
      completed_runs: 3,
      failed_runs: 0,
      running_runs: 0,
      total_trials: 14,
      developers: 2,
      last_run_at: "2026-12-12T11:30:00+00:00",
    },
    model_evals: [
      {
        provider: "claude",
        model: "sonnet-4",
        topology: "coder_advisor",
        developers: 1,
        eval_runs: 1,
        review_eval_trials: 0,
        review_clean_trials: 0,
        review_defect_trials: 0,
        false_holds: 0,
        defects_passed: 0,
        location_misses: 0,
        review_errors: 0,
        benchmark_trials: 4,
        benchmark_passed: 4,
        benchmark_pass_rate: 1.0,
        benchmark_avg_elapsed_ms: 9500,
        total_tokens: 1500,
        advisor_calls: 2,
        advisor_rescued: 1,
        last_eval_at: "2026-12-12T11:00:00+00:00",
      },
      {
        provider: "claude",
        model: "opus-4",
        topology: null,
        developers: 2,
        eval_runs: 2,
        review_eval_trials: 6,
        review_clean_trials: 3,
        review_defect_trials: 3,
        false_holds: 0,
        defects_passed: 0,
        location_misses: 0,
        review_errors: 0,
        false_hold_rate: 0,
        defect_catch_rate: 1,
        review_avg_elapsed_ms: 1300,
        benchmark_trials: 0,
        benchmark_passed: 0,
        total_tokens: 0,
        advisor_calls: 0,
        advisor_rescued: 0,
        last_eval_at: "2026-12-12T11:30:00+00:00",
      },
    ],
    recent_eval_runs: [
      {
        dev_id: "carol",
        id: "ev-carol-rev-1",
        kind: "review_eval",
        suite_slug: "reviewer-eval-v1",
        title: "Carol claude/opus-4 eval",
        status: "completed",
        trigger_source: "cli",
        repository: null,
        baseline_provider: "claude",
        baseline_model: "opus-4",
        total_trials: 2,
        passed_trials: 2,
        failed_trials: 0,
        error_trials: 0,
        false_holds: 0,
        defects_passed: 0,
        blocker_misses: 0,
        total_elapsed_ms: 2600,
        total_tokens: 0,
        created_at: "2026-12-12T11:30:00+00:00",
        finished_at: "2026-12-12T11:31:00+00:00",
      },
    ],
    lessons_summary: {
      total_lessons: 5,
      unconsolidated_lessons: 4,
      consolidated_lessons: 1,
      review_findings: 3,
      repeat_violations: 4,
      repeat_rate: 0.8,
      review_repeat_violations: 3,
      review_repeat_rate: 1.0,
      deterministic_check_candidates: 2,
      developers: 2,
      repositories: 1,
      by_source_kind: { review_finding: 3, gate_retry: 1, owner_decision: 1 },
    },
    top_repeat_rules: [
      {
        repository: "org/alpha",
        rule_ref: "AGENTS.md#cargo-fmt",
        count: 3,
        unconsolidated_count: 2,
        deterministic_candidates: 2,
        developers: 2,
        last_seen_at: "2026-12-12T11:35:00+00:00",
      },
    ],
  };

  let requestedUrl = "";
  const srv = await listen((req, res) => {
    requestedUrl = req.url ?? "";
    if (requestedUrl.startsWith("/api/v1/fleet/evals")) {
      res.writeHead(200, { "content-type": "application/json" });
      res.end(JSON.stringify(richPayload));
      return;
    }
    res.writeHead(404);
    res.end();
  });

  try {
    const evals = await readFleetEvals(
      { window: "30d", repo: "org/alpha" },
      { ORDER_UP_SERVER_API: srv.url },
    );
    assert.equal(requestedUrl, "/api/v1/fleet/evals?window=30d&repo=org%2Falpha");
    assert.equal(evals.reachable, true);
    assert.equal(evals.eval_summary.total_runs, 3);
    assert.equal(evals.eval_summary.developers, 2);
    assert.equal(evals.model_evals.length, 2);
    const sorted = sortFleetModelEvals(evals.model_evals);
    assert.equal(sorted[0].model, "opus-4");
    assert.equal(sorted[0].defect_catch_rate, 1);
    assert.equal(sorted[1].topology, "coder_advisor");
    assert.equal(sorted[1].advisor_rescued, 1);
    assert.equal(evals.recent_eval_runs[0].dev_id, "carol");
    assert.equal(evals.lessons_summary.repeat_violations, 4);
    assert.equal(evals.top_repeat_rules[0].rule_ref, "AGENTS.md#cargo-fmt");
    assert.equal(evals.top_repeat_rules[0].developers, 2);
  } finally {
    await srv.close();
  }
});
