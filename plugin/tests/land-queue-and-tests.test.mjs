import assert from "node:assert/strict";
import http from "node:http";
import { register } from "node:module";
import test from "node:test";

register("./ts-resolve.mjs", import.meta.url);
const {
  isLandQueueActiveState,
  isSpeculativeLaneActive,
  landQueueStateLabel,
  safeHttpsUrl,
  visibleLandQueueEntries,
} = await import("../shared/land-queue.ts");
const { parseLandQueuePayload, readLandQueue } = await import("../server/land-queue.ts");
const { unhealthyTests } = await import("../shared/test-health.ts");
const { parseTestHealthPayload, readTestHealth } = await import("../server/test-health.ts");

function listen(handler) {
  return new Promise((resolve, reject) => {
    const server = http.createServer(handler);
    server.on("error", reject);
    server.listen(0, "127.0.0.1", () => {
      const address = server.address();
      resolve({
        baseUrl: `http://127.0.0.1:${address.port}`,
        close: () =>
          new Promise((done) => {
            server.closeAllConnections?.();
            server.close(done);
          }),
      });
    });
  });
}

test("safeHttpsUrl permits credential-free https URLs and rejects unsafe schemes", () => {
  assert.equal(
    safeHttpsUrl("https://github.com/example/order-up/pull/183"),
    "https://github.com/example/order-up/pull/183",
  );
  assert.equal(safeHttpsUrl("http://github.com/example/order-up/pull/183"), null);
  assert.equal(safeHttpsUrl("javascript:alert(1)"), null);
  assert.equal(safeHttpsUrl("https://user:pass@github.com/example/order-up"), null);
  assert.equal(safeHttpsUrl("   "), null);
  assert.equal(safeHttpsUrl(null), null);
});

test("parseLandQueuePayload normalizes entries, speculative lanes, and filters active + dequeued rows", () => {
  const snapshot = parseLandQueuePayload({
    active_count: 2,
    active_speculative_lanes: 1,
    counts: {
      queued: 1,
      rebasing: 0,
      verifying: 1,
      waiting_checks: 0,
      merging: 0,
      merged: 1,
      dequeued: 1,
      cancelled: 0,
    },
    entries: [
      {
        id: 1,
        repository: "example/order-up",
        target_id: "order-up",
        pr_number: 185,
        pr_url: "https://github.com/example/order-up/pull/185",
        branch: "feat/a",
        base_branch: "main",
        queued_head: "aaaa",
        rebased_head: "bbbb",
        patch_id: "cccc",
        run_id: "run-1",
        state: "verifying",
        reason: "",
        failing_checks: [],
        batch_id: "batch-1",
        queued_by: "agent",
        queued_at: "2026-12-11T20:00:00Z",
        updated_at: "2026-12-11T20:01:00Z",
      },
      {
        id: 2,
        repository: "example/order-up",
        target_id: "order-up",
        pr_number: 186,
        pr_url: "https://github.com/example/order-up/pull/186",
        branch: "feat/b",
        base_branch: "main",
        queued_head: "dddd",
        rebased_head: null,
        patch_id: null,
        run_id: null,
        state: "merged",
        reason: "merged cleanly",
        failing_checks: [],
        batch_id: null,
        queued_by: "agent",
        queued_at: "2026-12-11T19:00:00Z",
        updated_at: "2026-12-11T19:10:00Z",
      },
      {
        id: 3,
        repository: "example/order-up",
        target_id: "order-up",
        pr_number: 187,
        pr_url: "https://github.com/example/order-up/pull/187",
        branch: "feat/c",
        base_branch: "main",
        queued_head: "eeee",
        rebased_head: null,
        patch_id: null,
        run_id: null,
        state: "dequeued",
        reason: "verification failed",
        failing_checks: ["rust-check", "plugin"],
        batch_id: null,
        queued_by: "agent",
        queued_at: "2026-12-11T19:20:00Z",
        updated_at: "2026-12-11T19:25:00Z",
      },
      {
        id: 4,
        repository: "example/order-up",
        target_id: "order-up",
        pr_number: 188,
        pr_url: "https://github.com/example/order-up/pull/188",
        branch: "feat/d",
        base_branch: "main",
        queued_head: "ffff",
        rebased_head: null,
        patch_id: null,
        run_id: null,
        state: "queued",
        reason: "",
        failing_checks: [],
        batch_id: null,
        queued_by: "agent",
        queued_at: "2026-12-11T20:02:00Z",
        updated_at: "2026-12-11T20:02:00Z",
      },
    ],
    speculative_lanes: [
      {
        id: 9,
        train_id: "train-1",
        entry_id: 4,
        repository: "example/order-up",
        pr_number: 188,
        lane_index: 1,
        base_sha: "0000",
        queued_head: "ffff",
        speculative_head: "1111",
        speculative_tree: "2222",
        policy_hash: "3333",
        predecessor_entry_ids: [1],
        state: "verifying",
        detail: "verifying lane 2",
        created_at: "2026-12-11T20:02:00Z",
        updated_at: "2026-12-11T20:02:30Z",
      },
    ],
  });

  assert.equal(snapshot.reachable, true);
  assert.equal(snapshot.activeCount, 2);
  assert.equal(snapshot.activeSpeculativeLanes, 1);
  assert.equal(snapshot.counts.dequeued, 1);
  assert.equal(isLandQueueActiveState("verifying"), true);
  assert.equal(isLandQueueActiveState("dequeued"), false);
  assert.equal(isSpeculativeLaneActive("verifying"), true);
  assert.equal(isSpeculativeLaneActive("invalidated"), false);
  assert.equal(landQueueStateLabel("waiting_checks"), "Waiting checks");

  const nowMs = Date.parse("2026-12-11T20:05:00Z");
  const visible = visibleLandQueueEntries(snapshot, 5, nowMs);
  assert.deepEqual(
    visible.map((e) => e.prNumber),
    [185, 188, 187],
  );
  // Stale dequeued entries (>4h old) are omitted from the live Builder panel.
  const staleVisible = visibleLandQueueEntries(
    snapshot,
    5,
    Date.parse("2026-12-12T02:00:00Z"),
  );
  assert.deepEqual(
    staleVisible.map((e) => e.prNumber),
    [185, 188],
  );
  // A dequeued entry superseded by a newer entry (e.g. merged) for the same PR is omitted.
  const superseded = visibleLandQueueEntries(
    {
      entries: [
        ...snapshot.entries,
        {
          ...snapshot.entries[2],
          id: 5,
          state: "merged",
          updatedAt: "2026-12-11T19:50:00Z",
        },
      ],
    },
    5,
    nowMs,
  );
  assert.deepEqual(
    superseded.map((e) => e.prNumber),
    [185, 188],
  );
  assert.equal(snapshot.speculativeLanes[0]?.laneIndex, 1);

  const bad = parseLandQueuePayload({ nope: true });
  assert.equal(bad.reachable, false);
});

test("readLandQueue fetches loopback /api/v1/land-queue and degrades gracefully on errors", async () => {
  let mode = "ok";
  let lastUrl = "";
  const srv = await listen((req, res) => {
    lastUrl = req.url ?? "";
    if (mode === "500") {
      res.writeHead(500, { "content-type": "application/json" });
      res.end(JSON.stringify({ error: "db busy" }));
      return;
    }
    if (mode === "bad-json") {
      res.writeHead(200, { "content-type": "application/json" });
      res.end("{broken");
      return;
    }
    res.writeHead(200, { "content-type": "application/json" });
    res.end(
      JSON.stringify({
        active_count: 0,
        active_speculative_lanes: 0,
        counts: {
          queued: 0,
          rebasing: 0,
          verifying: 0,
          waiting_checks: 0,
          merging: 0,
          merged: 0,
          dequeued: 0,
          cancelled: 0,
        },
        entries: [],
        speculative_lanes: [],
      }),
    );
  });

  try {
    const env = { ORDER_UP_SERVER_API: srv.baseUrl };
    const ok = await readLandQueue({ repo: "example/order-up", activeOnly: true, limit: 25 }, env);
    assert.equal(ok.reachable, true);
    assert.equal(lastUrl, "/api/v1/land-queue?repo=example%2Forder-up&active_only=true&limit=25");

    mode = "500";
    const err = await readLandQueue({}, env);
    assert.equal(err.reachable, false);
    assert.equal(err.errorMessage, "db busy");

    mode = "bad-json";
    const bad = await readLandQueue({}, env);
    assert.equal(bad.reachable, false);
  } finally {
    await srv.close();
  }
});

test("parseTestHealthPayload and unhealthyTests rank broken tests ahead of flaky tests", () => {
  const report = parseTestHealthPayload({
    window_days: 14,
    repository: "example/order-up",
    query: null,
    counts: { healthy: 1, flaky: 2, broken: 1, unknown: 0 },
    tests: [
      {
        repository: "example/order-up",
        test_name: "zeta::healthy_test",
        health_status: "healthy",
        pass_count: 10,
        fail_count: 0,
        flake_count: 0,
        hung_count: 0,
        distinct_heads_failed: 0,
        last_outcome: "pass",
        last_observed: "2026-12-11T20:00:00Z",
        last_head: "aaaa",
        last_url: null,
        open_flake_issue: null,
      },
      {
        repository: "example/order-up",
        test_name: "alpha::flaky_minor",
        health_status: "flaky",
        pass_count: 5,
        fail_count: 1,
        flake_count: 1,
        hung_count: 0,
        distinct_heads_failed: 1,
        last_outcome: "flaky",
        last_observed: "2026-12-11T20:00:00Z",
        last_head: "bbbb",
        last_url: "https://github.com/example/order-up/actions/runs/1",
        open_flake_issue: "LAB-200",
      },
      {
        repository: "example/order-up",
        test_name: "beta::flaky_noisy",
        health_status: "flaky",
        pass_count: 3,
        fail_count: 2,
        flake_count: 3,
        hung_count: 1,
        distinct_heads_failed: 3,
        last_outcome: "hung",
        last_observed: "2026-12-11T20:05:00Z",
        last_head: "cccc",
        last_url: null,
        open_flake_issue: null,
      },
      {
        repository: "example/order-up",
        test_name: "gamma::broken_test",
        health_status: "broken",
        pass_count: 0,
        fail_count: 4,
        flake_count: 0,
        hung_count: 0,
        distinct_heads_failed: 2,
        last_outcome: "fail",
        last_observed: "2026-12-11T20:10:00Z",
        last_head: "dddd",
        last_url: null,
        open_flake_issue: null,
      },
    ],
  });

  assert.equal(report.reachable, true);
  assert.equal(report.counts.broken, 1);
  assert.equal(report.counts.flaky, 2);
  const alerts = unhealthyTests(report.tests);
  assert.deepEqual(
    alerts.map((t) => t.testName),
    ["gamma::broken_test", "beta::flaky_noisy", "alpha::flaky_minor"],
  );
  assert.equal(alerts[2]?.openFlakeIssue, "LAB-200");

  const bad = parseTestHealthPayload({ wrong: true }, 7);
  assert.equal(bad.reachable, false);
  assert.equal(bad.windowDays, 7);
});

test("readTestHealth fetches loopback /api/v1/tests and handles 404 and bad JSON", async () => {
  let mode = "ok";
  let lastUrl = "";
  const srv = await listen((req, res) => {
    lastUrl = req.url ?? "";
    if (mode === "404") {
      res.writeHead(404);
      res.end("not found");
      return;
    }
    if (mode === "bad-json") {
      res.writeHead(200, { "content-type": "application/json" });
      res.end("not json");
      return;
    }
    res.writeHead(200, { "content-type": "application/json" });
    res.end(
      JSON.stringify({
        window_days: 14,
        repository: "example/demo",
        query: null,
        counts: { healthy: 2, flaky: 0, broken: 0, unknown: 0 },
        tests: [],
      }),
    );
  });

  try {
    const env = { ORDER_UP_SERVER_API: srv.baseUrl };
    const ok = await readTestHealth({ repo: "example/demo", days: 14, limit: 50 }, env);
    assert.equal(ok.reachable, true);
    assert.equal(ok.counts.healthy, 2);
    assert.equal(lastUrl, "/api/v1/tests?days=14&repo=example%2Fdemo&limit=50");

    mode = "404";
    const nf = await readTestHealth({ days: 7 }, env);
    assert.equal(nf.reachable, false);
    assert.equal(nf.windowDays, 7);

    mode = "bad-json";
    const bj = await readTestHealth({ days: 14 }, env);
    assert.equal(bj.reachable, false);
  } finally {
    await srv.close();
  }
});
