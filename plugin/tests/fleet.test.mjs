import assert from "node:assert/strict";
import http from "node:http";
import { register } from "node:module";
import test from "node:test";

register("./ts-resolve.mjs", import.meta.url);

const { fleetCoverage, fleetDay, fleetRunKey, fleetToday } = await import("../client/fleet-today.ts");
const {
  FLEET_TODAY_HOURS,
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

function fleetSnapshot() {
  return {
    schema_version: 1,
    observed_at: "2026-12-12T12:00:00+00:00",
    window_hours: 26,
    digest: {
      schema_version: 1,
      observed_at: "2026-12-12T12:00:00+00:00",
      window_hours: 26,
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

  const sampleSnapshot = fleetSnapshot();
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

  const streamPaths = [];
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
      streamPaths.push(req.url);
      res.writeHead(200, { "content-type": "text/event-stream", "cache-control": "no-store" });
      res.write(`event: fleet\ndata: ${JSON.stringify(sampleSnapshot)}\n\n`);
      return;
    }
    res.writeHead(404);
    res.end();
  });

  try {
    const digest = await readFleetDigest({ hours: FLEET_TODAY_HOURS }, { ORDER_UP_SERVER_API: srv.url });
    assert.equal(digest.reachable, true);
    assert.equal(digest.polling, true);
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
    assert.deepEqual(streamPaths, ["/api/v1/fleet/stream?hours=26"]);
    assert.equal(received1[0].replicas[0].dev_id, "alice");
    assert.equal(received1[0].polling, false);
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

test("Today uses local midnight through a 25-hour day and rolls over without dropping active work", () => {
  const previous = process.env.TZ;
  process.env.TZ = "America/New_York";
  try {
    const day = fleetDay(new Date("2026-11-01T23:50:00-05:00"));
    assert.equal(day.zone, "America/New_York");
    assert.equal(day.end - day.start, 25 * 3_600_000);
    assert.equal(FLEET_TODAY_HOURS, 26);
    const run = fleetSnapshot().digest.items[0];
    const old = "2026-10-29T23:00:00-04:00";
    const closed = { ...run, stage: "closed", active: false, created: old, updated: old };
    const rows = [
      { ...run, run_id: "overnight", created: old, updated: old },
      { ...closed, run_id: "waiting", stage: "ready", needs_you: true },
      { ...closed, run_id: "before", updated: "2026-11-01T03:59:59Z" },
      { ...closed, run_id: "start", created: "2026-11-01T04:00:00Z", updated: "" },
      { ...closed, run_id: "end", updated: "2026-11-02T04:59:59Z" },
      { ...closed, run_id: "next", updated: "2026-11-02T05:00:00Z" },
      { ...closed, run_id: "invalid", updated: "unknown" },
    ];
    const today = fleetToday(rows, day);
    assert.equal(today.total, 4);
    assert.deepEqual(today.groups.other.map(r => r.run_id), ["end", "start"]);
    assert.deepEqual(today.groups.active.map(r => r.run_id), ["overnight"]);
    assert.deepEqual(today.groups.decisions.map(r => r.run_id), ["waiting"]);
    const tomorrow = fleetToday(rows, fleetDay(new Date(day.end)));
    assert.deepEqual(tomorrow.groups.other.map(r => r.run_id), ["next"]);
    assert.equal(tomorrow.total, 3);
    const spring = fleetDay(new Date("2026-03-08T04:00:00-04:00"));
    assert.equal(spring.end - spring.start, 23 * 3_600_000);
  } finally {
    if (previous === undefined) delete process.env.TZ;
    else process.env.TZ = previous;
  }
});

test("Today deduplicates before filtering, keeps distinct developers and sorts each group by instant", () => {
  const day = fleetDay(new Date(2026, 11, 12));
  const at = minutes => new Date(day.start + minutes * 60_000).toISOString();
  const run = { ...fleetSnapshot().digest.items[0], created: at(0), updated: at(1) };
  const closed = ["closed", "cancelled", "canceled", "done", "failed", "merged", "pr_open", "unknown"];
  const rows = [
    ...closed.map((stage, index) => ({
      ...run, run_id: String(index), active: false, stage, updated: at(index + 2),
    })),
    { ...run, source: "bob" },
    { ...run, source: "carol", updated: at(2) },
    { ...run, active: false, stage: "failed", title: "New title", updated: at(15) },
    { ...run, title: "Old title" },
  ];
  const { groups, total } = fleetToday(rows, day);
  assert.deepEqual(groups.active.map(r => r.source), ["carol", "bob"]);
  assert.deepEqual(groups.other.map(r => r.stage), ["failed", ...closed.reverse()]);
  assert.equal(groups.other[0].title, "New title");
  assert.equal(total, 11);
  assert.equal(fleetToday(rows, day, "old title").matched, 0);
  assert.equal(fleetToday(rows, day, " BOB ").matched, 1);
  assert.notEqual(fleetRunKey({ source: "a:b", run_id: "c" }), fleetRunKey({ source: "a", run_id: "b:c" }));
});

test("Today filters the complete authorized snapshot, including runs past the first 20", () => {
  const run = fleetSnapshot().digest.items[0];
  const day = fleetDay(new Date(run.created));
  const rows = Array.from({ length: 45 }, (_, i) => ({
    ...run, run_id: String(i), repository: i === 44 ? "org/extra" : run.repository,
  }));
  assert.equal(fleetToday(rows, day).groups.active.length, 45);
  assert.equal(fleetToday(rows, day, "Building the change").matched, 45);
  assert.equal(fleetToday([{ ...run, stage: "checking" }], day, "running checks").matched, 1);
  const result = fleetToday(rows, day, "ORG/EXTRA");
  assert.equal(result.total, 45);
  assert.equal(result.matched, 1);
  assert.equal(result.groups.active[0].run_id, "44");
  assert.equal(fleetToday(rows.slice(0, 44), day, "org/extra").matched, 0);
});

test("Today distinguishes empty authorized data, unavailable digests and partial replicas", () => {
  const snapshot = { ...fleetSnapshot(), reachable: true };
  const day = fleetDay(new Date(snapshot.observed_at));
  snapshot.digest.items = [];
  snapshot.digest.active_count = 0;
  snapshot.digest.window_summary.total_in_window = 0;
  assert.equal(fleetCoverage(snapshot, day), "available");
  assert.equal(fleetCoverage({ ...snapshot, replicas: [] }, day), "partial");
  for (const key of ["active_count", "needs_you_count"]) {
    assert.equal(fleetCoverage({ ...snapshot, digest: { ...snapshot.digest, [key]: 1 } }, day), "partial");
  }
  assert.equal(fleetCoverage({ ...snapshot, digest: null }, day), "offline");
  assert.equal(fleetCoverage({ ...snapshot, reachable: false }, day), "offline");
  for (const health of ["error", "lagging", "stale"]) {
    snapshot.replicas[0].health = health;
    assert.equal(fleetCoverage(snapshot, day), "partial");
  }
});

test("Fleet discards rows and replay data when revocation closes a live stream", { timeout: 5000 }, async () => {
  const srv = await listen((_req, res) => {
    res.writeHead(200, { "content-type": "text/event-stream" });
    res.end(`event: fleet\ndata: ${JSON.stringify(fleetSnapshot())}\n\n`);
  });
  const controller = new AbortController();
  try {
    const hub = createFleetStreamHub({ ORDER_UP_SERVER_API: srv.url });
    const first = [];
    await new Promise(resolve => hub.subscribe({
      signal: controller.signal,
      push(next) {
        first.push(next);
        if (!next.reachable) resolve();
      },
    }));
    assert.equal(first[0].digest.items.length, 1);
    assert.equal(first[1].digest, null);
    const replay = await new Promise(resolve => hub.subscribe({ signal: controller.signal, push: resolve }));
    assert.equal(replay.reachable, false);
    assert.deepEqual(replay.replicas, []);
    assert.equal(replay.digest, null);
  } finally {
    controller.abort();
    await srv.close();
  }
});

test("A stream with only headers and a heartbeat falls back to a labeled HTTP snapshot", { timeout: 12000 }, async () => {
  const paths = [];
  const srv = await listen((req, res) => {
    paths.push(req.url);
    if (req.url.includes("stream")) {
      res.writeHead(200, { "content-type": "text/event-stream" });
      res.write(": keepalive\n\n");
      return;
    }
    res.writeHead(200, { "content-type": "application/json" });
    res.end(JSON.stringify(fleetSnapshot()));
  });
  const controller = new AbortController();
  try {
    const hub = createFleetStreamHub({ ORDER_UP_SERVER_API: srv.url });
    const result = await new Promise(resolve => hub.subscribe({ signal: controller.signal, push: resolve }));
    assert.deepEqual(paths, ["/api/v1/fleet/stream?hours=26", "/api/v1/fleet/digest?hours=26"]);
    assert.equal(result.polling, true);
    assert.equal(result.digest.items.length, 1);
  } finally {
    controller.abort();
    await srv.close();
  }
});

test("Fleet HTTP fallback requests the same 26 hours and fails closed on denied access", { timeout: 5000 }, async () => {
  const paths = [];
  const srv = await listen((req, res) => {
    paths.push(req.url);
    res.writeHead(req.url.includes("stream") ? 503 : 403);
    res.end(JSON.stringify({ error: "Permission denied" }));
  });
  const controller = new AbortController();
  try {
    const hub = createFleetStreamHub({ ORDER_UP_SERVER_API: srv.url });
    const result = await new Promise(resolve => hub.subscribe({
      signal: controller.signal,
      push(next) {
        if (paths.length >= 2) resolve(next);
      },
    }));
    assert.deepEqual(paths, ["/api/v1/fleet/stream?hours=26", "/api/v1/fleet/digest?hours=26"]);
    assert.equal(result.reachable, false);
    assert.equal(result.digest, null);
  } finally {
    controller.abort();
    await srv.close();
  }
});
