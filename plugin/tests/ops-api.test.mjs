import assert from "node:assert/strict";
import http from "node:http";
import { register } from "node:module";
import test from "node:test";

register("./ts-resolve.mjs", import.meta.url);

const {
  benchmarkReliability,
  evalBlockerMessage,
  findModelPerformance,
  formatElapsedMs,
  formatPctValue,
  formatTokenCount,
  scheduleAccess,
} = await import("../shared/ops-api.ts");
const {
  DISCONNECT_TIMEOUT_MS,
  cancelProviderOnboarding,
  disconnectProvider,
  getProviderOnboarding,
  launchEvalRun,
  readConsolidationBrief,
  readEvalCatalog,
  readEvalPreflight,
  readEvalRunDetail,
  readEvalRuns,
  readFastRuns,
  readLessons,
  readModelsPerformance,
  readProviderConnections,
  readProvidersSnapshot,
  readScheduleSnapshot,
  startProviderOnboarding,
  submitProviderOnboarding,
  verifyProviderConnection,
} = await import("../server/ops-api.ts");
const { parseLandQueuePayload } = await import("../server/land-queue.ts");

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

test("findModelPerformance matches exact, kitchen-prefixed, and bare provider pairs", () => {
  const rows = [
    {
      provider: "kitchen-claude",
      model: "claude-sonnet-4-6",
      coding_runs: 10,
      coding_verified: 9,
      coding_failed: 1,
      coding_pass_rate_pct: 90,
      review_rounds: 0,
      review_passed: 0,
      review_held: 0,
      advisor_rounds: 0,
      advisor_succeeded: 0,
      advisor_rescued_runs: 0,
      recon_rounds: 0,
      recon_succeeded: 0,
      gate_agents: 0,
      gates: 0,
      hung_gates: 0,
      gate_run_minutes: 0,
      gate_wait_minutes: 0,
      benchmark_profiles: [],
    },
  ];
  assert.equal(findModelPerformance(rows, "kitchen-claude", "claude-sonnet-4-6")?.coding_verified, 9);
  assert.equal(findModelPerformance(rows, "claude", "claude-sonnet-4-6")?.coding_verified, 9);
  // Must NOT cross-attribute kitchen-claude's score to a different provider carrying the same model ID.
  assert.equal(findModelPerformance(rows, "kitchen-openrouter", "claude-sonnet-4-6"), null);
  assert.equal(findModelPerformance(rows, "codex", "gpt-5.4"), null);
  assert.equal(formatElapsedMs(450), "450ms");
  assert.equal(formatElapsedMs(2300), "2.3s");
  assert.equal(formatElapsedMs(125_000), "2m 5s");
  assert.equal(formatTokenCount(14_250), "14.3k");
  assert.equal(formatPctValue(88.4), "88%");
});

test("parseLandQueuePayload preserves failure_card and depends_on_pr stack metadata", () => {
  const snap = parseLandQueuePayload({
    active_count: 1,
    active_speculative_lanes: 0,
    counts: {
      queued: 0,
      rebasing: 0,
      verifying: 0,
      waiting_checks: 0,
      merging: 0,
      merged: 0,
      dequeued: 1,
      cancelled: 0,
    },
    entries: [
      {
        id: 77,
        repository: "example/order-up",
        target_id: "order-up",
        pr_number: 229,
        pr_url: "https://github.com/example/order-up/pull/229",
        branch: "feat/child",
        base_branch: "main",
        queued_head: "abc123",
        rebased_head: null,
        patch_id: null,
        run_id: null,
        state: "dequeued",
        reason: "gate failed",
        failing_checks: ["rust-check"],
        depends_on_pr: 228,
        stack_base: "9c479c4",
        failure_card: {
          kind: "test_failure",
          stage: "rust-tests",
          summary: "1 test failed",
          failed_tests: ["eval_persistence::roundtrip"],
          tail: "assertion failed at line 42",
          retry_command: "cargo test eval_persistence",
          requeue_command: "order-up-pr queue add 229",
          retries: 1,
        },
        batch_id: null,
        queued_by: "agent",
        queued_at: "2026-12-13T20:00:00Z",
        updated_at: "2026-12-13T20:05:00Z",
      },
    ],
    speculative_lanes: [],
  });
  assert.equal(snap.entries.length, 1);
  assert.equal(snap.entries[0].dependsOnPr, 228);
  assert.equal(snap.entries[0].stackBase, "9c479c4");
  assert.equal(snap.entries[0].failureCard?.kind, "test_failure");
  assert.deepEqual(snap.entries[0].failureCard?.failedTests, ["eval_persistence::roundtrip"]);
});

test("ops-api server readers round-trip all Phase 1 endpoints over loopback and fail closed on non-loopback", async () => {
  const denied = await readEvalCatalog({ ORDER_UP_SERVER_API: "https://evil.example.com" });
  assert.equal(denied.reachable, false);
  assert.match(denied.errorMessage ?? "", /loopback/i);

  const srv = await listen((req, res) => {
    const url = new URL(req.url ?? "/", "http://127.0.0.1");
    res.writeHead(200, { "content-type": "application/json" });
    if (url.pathname === "/api/v1/evals/catalog") {
      res.end(
        JSON.stringify({
          reviewer_eval: {
            suite_slug: "reviewer-eval-v1",
            version: 1,
            name: "Reviewer Eval",
            description: "12 synthetic diff cases",
            clean_cases: 4,
            defect_cases: 8,
            cases: [
              { id: "clean-1", kind: "clean", task: "Refactor", path: "src/lib.rs", expected: null },
            ],
          },
          benchmark_suites: [],
        }),
      );
      return;
    }
    if (url.pathname === "/api/v1/evals/runs") {
      res.end(
        JSON.stringify({
          summary: { total_runs: 1, review_eval_runs: 1, benchmark_runs: 0, running_runs: 0 },
          runs: [
            {
              id: "eval-1",
              kind: "review_eval",
              suite_slug: "reviewer-eval-v1",
              title: "Reviewer Eval",
              status: "completed",
              trigger_source: "api",
              repeats: 1,
              total_trials: 12,
              passed_trials: 12,
              failed_trials: 0,
              error_trials: 0,
              false_holds: 0,
              defects_passed: 0,
              blocker_misses: 0,
              total_elapsed_ms: 4200,
              total_tokens: 12000,
              summary_json: {},
              created_at: "2026-12-13T20:00:00Z",
            },
          ],
        }),
      );
      return;
    }
    if (url.pathname === "/api/v1/evals/runs/eval-1") {
      res.end(
        JSON.stringify({
          run: {
            id: "eval-1",
            kind: "review_eval",
            suite_slug: "reviewer-eval-v1",
            title: "Reviewer Eval",
            status: "completed",
            trigger_source: "api",
            repeats: 1,
            total_trials: 1,
            passed_trials: 1,
            failed_trials: 0,
            error_trials: 0,
            false_holds: 0,
            defects_passed: 0,
            blocker_misses: 0,
            total_elapsed_ms: 4200,
            total_tokens: 12000,
            summary_json: {},
            created_at: "2026-12-13T20:00:00Z",
          },
          trials: [
            {
              id: "tr-1",
              eval_run_id: "eval-1",
              case_id: "clean-1",
              profile_id: "baseline",
              provider: "kitchen-codex",
              model: "gpt-5.4",
              repeat_index: 0,
              outcome: "passed",
              passed: true,
              false_hold: false,
              defect_passed: false,
              elapsed_ms: 900,
              input_tokens: 100,
              output_tokens: 50,
              total_tokens: 150,
              advisor_calls: 0,
              advisor_rescued: false,
              detail_json: {},
              created_at: "2026-12-13T20:00:00Z",
            },
          ],
        }),
      );
      return;
    }
    if (url.pathname === "/api/v1/evals/run" && req.method === "POST") {
      res.end(
        JSON.stringify({
          id: "eval-2",
          kind: "review_eval",
          suite_slug: "reviewer-eval-v1",
          title: "Reviewer Eval",
          status: "running",
          trigger_source: "api",
          repeats: 1,
          total_trials: 0,
          passed_trials: 0,
          failed_trials: 0,
          error_trials: 0,
          false_holds: 0,
          defects_passed: 0,
          blocker_misses: 0,
          total_elapsed_ms: 0,
          total_tokens: 0,
          summary_json: {},
          created_at: "2026-12-13T20:01:00Z",
        }),
      );
      return;
    }
    if (url.pathname === "/api/v1/models/performance") {
      res.end(
        JSON.stringify({
          window_days: 14,
          gate_window_hours: 48,
          observed_at: "2026-12-13T20:00:00Z",
          eval_summary: { total_runs: 1, review_eval_runs: 1, benchmark_runs: 0, running_runs: 0 },
          advisor_summary: {
            total_rounds: 3,
            succeeded_rounds: 3,
            error_rounds: 0,
            consulted_runs: 2,
            rescued_runs: 2,
            rescue_rate_pct: 100,
            by_checkpoint: [{ checkpoint: "post_gate_fail", total: 3, succeeded: 3 }],
          },
          models: [],
        }),
      );
      return;
    }
    if (url.pathname === "/api/v1/schedule") {
      res.end(
        JSON.stringify({
          observed_at: "2026-12-13T20:00:00Z",
          read_only: false,
          controller_live: true,
          worker_ready: true,
          health_message: "ok",
          schedule: { enabled: true, hour: 9, minute: 30, timezone: "America/New_York", last: null },
          builder_watcher: {},
          skill_consolidate: { unconsolidated_lessons: 4, repeat_violations: 2, deterministic_candidates: 1 },
        }),
      );
      return;
    }
    if (url.pathname === "/api/v1/runs") {
      res.end(
        JSON.stringify({
          observed_at: "2026-12-13T20:00:00Z",
          total_runs: 1,
          active_runs: 1,
          runs: [
            {
              id: "run-1",
              issue_id: 144,
              identifier: "LAB-144",
              title: "Flatten Ops UI",
              target_id: "order-up",
              stage: "coding",
              attempt: 1,
              active: true,
              created: "2026-12-13T19:00:00Z",
              updated: "2026-12-13T20:00:00Z",
              advisor_rounds: 1,
              recon_rounds: 1,
              lessons_count: 2,
            },
          ],
        }),
      );
      return;
    }
    if (url.pathname === "/api/v1/providers") {
      res.end(
        JSON.stringify({
          observed_at: "2026-12-13T20:00:00Z",
          read_only: false,
          health: { worker_ready: true, controller_live: true, message: "ok" },
          agents: {
            revision: 3,
            order: ["kitchen-claude", "kitchen-codex"],
            disabled: [],
            coder: "kitchen-claude",
            reviewer: "kitchen-codex",
            advisor: "kitchen-codex",
            recon: "kitchen-claude",
          },
        }),
      );
      return;
    }
    if (url.pathname === "/api/v1/lessons/consolidation-brief") {
      res.end(
        JSON.stringify({
          target_id: null,
          total_unconsolidated: 4,
          included_lessons: 4,
          truncated: false,
          lesson_ids: ["l-1", "l-2"],
          repeat_rules: [
            { rule_ref: "no-unwrap", count: 2, sample_findings: ["Avoid unwrap in handlers"] },
          ],
          deterministic_candidate_count: 1,
          owner_profile_count: 0,
          summary: {
            total_lessons: 5,
            unconsolidated_lessons: 4,
            review_findings: 4,
            repeat_violations: 2,
            repeat_rate: 0.4,
            review_repeat_violations: 2,
            review_repeat_rate: 0.5,
            deterministic_check_candidates: 1,
            by_source_kind: { review: 4 },
            top_repeated_rules: [{ rule_ref: "no-unwrap", count: 2 }],
          },
          markdown: "# Consolidation brief\n- no-unwrap",
        }),
      );
      return;
    }
    if (url.pathname === "/api/v1/lessons") {
      res.end(
        JSON.stringify({
          summary: {
            total_lessons: 5,
            unconsolidated_lessons: 4,
            review_findings: 4,
            repeat_violations: 2,
            repeat_rate: 0.4,
            review_repeat_violations: 2,
            review_repeat_rate: 0.5,
            deterministic_check_candidates: 1,
            by_source_kind: { review: 4, gate: 1 },
            top_repeated_rules: [{ rule_ref: "no-unwrap", count: 2 }],
          },
          lessons: [],
        }),
      );
      return;
    }
    res.end(JSON.stringify({}));
  });

  try {
    const env = { ORDER_UP_SERVER_API: srv.baseUrl };
    const cat = await readEvalCatalog(env);
    assert.equal(cat.reachable, true);
    assert.equal(cat.reviewer_eval?.clean_cases, 4);

    const runs = await readEvalRuns({ kind: "review_eval" }, env);
    assert.equal(runs.reachable, true);
    assert.equal(runs.runs.length, 1);

    const detail = await readEvalRunDetail({ id: "eval-1" }, env);
    assert.equal(detail.reachable, true);
    assert.equal(detail.trials.length, 1);

    const launched = await launchEvalRun({ kind: "review_eval" }, env);
    assert.equal(launched.ok, true);
    assert.equal(launched.run?.status, "running");

    const perf = await readModelsPerformance({ days: 14 }, env);
    assert.equal(perf.reachable, true);
    assert.equal(perf.advisor_summary.rescued_runs, 2);

    const sched = await readScheduleSnapshot(env);
    assert.equal(sched.reachable, true);
    assert.equal(sched.read_only, false);
    assert.equal(sched.schedule?.hour, 9);
    assert.equal(sched.skill_consolidate.unconsolidated_lessons, 4);

    const fastRuns = await readFastRuns({ limit: 10 }, env);
    assert.equal(fastRuns.reachable, true);
    assert.equal(fastRuns.active_runs, 1);

    const prov = await readProvidersSnapshot({}, env);
    assert.equal(prov.reachable, true);
    assert.equal(prov.read_only, false);
    assert.equal(prov.agents?.advisor, "kitchen-codex");

    const les = await readLessons({}, env);
    assert.equal(les.reachable, true);
    assert.equal(les.summary.top_repeated_rules[0]?.rule_ref, "no-unwrap");

    const brief = await readConsolidationBrief({}, env);
    assert.equal(brief.reachable, true);
    assert.equal(brief.total_unconsolidated, 4);
    assert.equal(brief.repeat_rules[0]?.sample_findings[0], "Avoid unwrap in handlers");
  } finally {
    await srv.close();
  }
});

test("readProvidersSnapshot fails closed to read_only=true when omitted or unreachable", async () => {
  const srv = await listen((req, res) => {
    res.writeHead(200, { "content-type": "application/json" });
    res.end(
      JSON.stringify({
        observed_at: "2026-12-13T20:00:00Z",
        health: { worker_ready: true, controller_live: true, message: "ok" },
        agents: {
          revision: 1,
          order: ["kitchen-claude"],
          disabled: [],
          coder: null,
          reviewer: null,
        },
      }),
    );
  });
  try {
    const prov = await readProvidersSnapshot({}, { ORDER_UP_SERVER_API: srv.baseUrl });
    assert.equal(prov.reachable, true);
    assert.equal(prov.read_only, true);
  } finally {
    await srv.close();
  }

  const offline = await readProvidersSnapshot({}, { ORDER_UP_SERVER_API: "http://127.0.0.1:1" });
  assert.equal(offline.reachable, false);
  assert.equal(offline.read_only, true);
});

// Exactly what `GET /api/v1/schedule` returns for a fresh database (zero `settings` rows)
// on a read-only server with no controller; see
// `fresh_database_schedule_snapshot_satisfies_plugin_contract` in
// `crates/order-up-server/tests/evals_and_fast_apis.rs`.
const FRESH_DB_SCHEDULE = {
  observed_at: "2026-12-13T12:00:00Z",
  read_only: true,
  controller_live: false,
  health_message: "The order up controller is offline. Queued tasks are retained.",
  schedule: { enabled: false, hour: 9, minute: 0, last: null },
  builder_watcher: {
    config: {
      enabled: false,
      mode: "shadow",
      tripwire_interval_secs: 300,
      audit_interval_secs: 14400,
      anomaly_cooldown_secs: 1800,
      provider: null,
      model: null,
      max_remediations_per_hour: 3,
      max_issues_per_day: 4,
    },
    active_escalations: [],
    recent_runs: [],
  },
  skill_consolidate: { unconsolidated_lessons: 0, repeat_violations: 0, deterministic_candidates: 0 },
};

async function scheduleFrom(payload) {
  const srv = await listen((req, res) => {
    res.writeHead(200, { "content-type": "application/json" });
    res.end(typeof payload === "string" ? payload : JSON.stringify(payload));
  });
  try {
    return await readScheduleSnapshot({ ORDER_UP_SERVER_API: srv.baseUrl });
  } finally {
    await srv.close();
  }
}

test("readScheduleSnapshot accepts the fresh-database payload as reachable", async () => {
  const sched = await scheduleFrom(FRESH_DB_SCHEDULE);
  assert.equal(sched.reachable, true);
  assert.equal(sched.errorKind, null);
  assert.equal(sched.errorMessage, null);
  assert.equal(sched.schedule?.timezone, "America/New_York");
  assert.deepEqual(sched.builder_watcher?.config, FRESH_DB_SCHEDULE.builder_watcher.config);
  assert.equal(sched.builder_watcher_error, null);
  const access = scheduleAccess(sched);
  assert.equal(access.canMutate, false);
  assert.equal(access.reason, "read_only");
});

test("readScheduleSnapshot fills defaults for an old partial builder_watcher row", async () => {
  const sched = await scheduleFrom({
    ...FRESH_DB_SCHEDULE,
    read_only: false,
    controller_live: true,
    worker_ready: true,
    health_message: "ok",
    builder_watcher: {
      config: { enabled: true, mode: "remediate", tripwire_interval_secs: 600, audit_interval_secs: 7200 },
      last_status: "clean",
    },
  });
  assert.equal(sched.reachable, true);
  assert.equal(sched.builder_watcher_error, null);
  assert.deepEqual(sched.builder_watcher?.config, {
    enabled: true,
    mode: "remediate",
    tripwire_interval_secs: 600,
    audit_interval_secs: 7200,
    anomaly_cooldown_secs: 1800,
    max_remediations_per_hour: 3,
    max_issues_per_day: 4,
  });
  assert.deepEqual(sched.builder_watcher?.recent_runs, []);
  assert.deepEqual(sched.builder_watcher?.active_escalations, []);
  assert.equal(sched.builder_watcher?.last_status, "clean");
  const access = scheduleAccess(sched);
  assert.equal(access.canMutate, true);
  assert.equal(access.reason, null);
});

test("a malformed builder_watcher section degrades only that section", async () => {
  const sched = await scheduleFrom({
    ...FRESH_DB_SCHEDULE,
    read_only: false,
    controller_live: true,
    builder_watcher: { config: { enabled: "yes", mode: "turbo" }, recent_runs: "nope" },
  });
  assert.equal(sched.reachable, true);
  assert.equal(sched.errorKind, null);
  assert.equal(sched.builder_watcher, null);
  assert.match(sched.builder_watcher_error ?? "", /Builder watcher state is unreadable/);
  assert.equal(sched.controller_live, true);
  assert.equal(sched.schedule?.hour, 9);
  assert.equal(scheduleAccess(sched).canMutate, true);
});

test("an invalid top-level schedule payload fails closed with a distinct reason", async () => {
  // Claims write access, but the schedule itself breaks the contract.
  const invalid = await scheduleFrom({
    ...FRESH_DB_SCHEDULE,
    read_only: false,
    controller_live: true,
    schedule: { enabled: true, hour: 99, minute: 0, last: null },
  });
  assert.equal(invalid.reachable, false);
  assert.equal(invalid.errorKind, "invalid_payload");
  assert.match(invalid.errorMessage ?? "", /Unexpected schedule payload.*schedule\.hour/);
  assert.equal(invalid.read_only, true);
  assert.equal(invalid.controller_live, false);
  const access = scheduleAccess(invalid);
  assert.equal(access.canMutate, false);
  assert.equal(access.reason, "invalid_payload");
  assert.notEqual(access.label, scheduleAccess({ ...invalid, reachable: true, errorKind: null }).label);

  const wrongType = await scheduleFrom({ ...FRESH_DB_SCHEDULE, read_only: "no", controller_live: true });
  assert.equal(wrongType.reachable, false);
  assert.equal(wrongType.errorKind, "invalid_payload");
  assert.equal(scheduleAccess(wrongType).canMutate, false);

  const notObject = await scheduleFrom([FRESH_DB_SCHEDULE]);
  assert.equal(notObject.reachable, false);
  assert.equal(notObject.errorKind, "invalid_payload");
  assert.equal(scheduleAccess(notObject).canMutate, false);

  const notJson = await scheduleFrom("<html>proxy error</html>");
  assert.equal(notJson.reachable, false);
  assert.equal(notJson.errorKind, "invalid_payload");
});

test("scheduleAccess separates unreachable, read-only, and controller-offline states", async () => {
  const offline = await readScheduleSnapshot({ ORDER_UP_SERVER_API: "http://127.0.0.1:1" });
  assert.equal(offline.reachable, false);
  assert.equal(offline.errorKind, "unreachable");
  const unreachable = scheduleAccess(offline);
  assert.equal(unreachable.canMutate, false);
  assert.equal(unreachable.reason, "unreachable");

  const live = await scheduleFrom({ ...FRESH_DB_SCHEDULE, read_only: false, controller_live: true });
  assert.equal(scheduleAccess(live).canMutate, true);
  const controllerOffline = scheduleAccess({ ...live, controller_live: false });
  assert.equal(controllerOffline.canMutate, false);
  assert.equal(controllerOffline.reason, "controller_offline");
  const readOnly = scheduleAccess({ ...live, read_only: true });
  assert.equal(readOnly.canMutate, false);
  assert.equal(readOnly.reason, "read_only");
  assert.equal(scheduleAccess(undefined).reason, "loading");

  const labels = new Set([unreachable, controllerOffline, readOnly].map((a) => a.label));
  assert.equal(labels.size, 3);
});

test("eval admission checks only authenticate the preflight and block each kind separately", async () => {
  const requests = [];
  const srv = await listen((req, res) => {
    requests.push([req.method, req.url, req.headers["x-order-up-local"], req.headers["x-order-up-token"]]);
    res.end(JSON.stringify({
      benchmark_blocker: "no_configured_target", benchmark_verifier: "forge-ci",
      review_eval_blocker: null,
    }));
  });
  try {
    const env = { ORDER_UP_SERVER_API: srv.baseUrl, ORDER_UP_API_TOKEN: "fixture" };
    const admission = await readEvalPreflight(env);
    assert.equal(evalBlockerMessage(admission, "review_eval"), null);
    assert.match(evalBlockerMessage(admission, "benchmark"), /local builder/);
    assert.equal(evalBlockerMessage({ ...admission, benchmark_blocker: null }, "benchmark"), null);
    assert.match(evalBlockerMessage({ ...admission, review_eval_blocker: "execution_hold" }, "review_eval"), /on hold/);
    await readEvalCatalog(env);
    assert.deepEqual(requests, [
      ["GET", "/api/v1/evals/preflight", "1", "fixture"],
      ["GET", "/api/v1/evals/catalog", undefined, undefined],
    ]);
  } finally {
    await srv.close();
  }
});

test("direct order intake requires a repository and separate acceptance criteria", async () => {
  const { kitchenRpc } = await import("../shared/contracts.ts");
  const order = { action: "enqueue_run", target_id: "example", title: "Test",
    instructions: "Verify that the suite passes.", identifier: "ignored" };
  const parsed = kitchenRpc.input.parse(order);
  assert.equal(parsed.target_id, "example");
  assert.equal(parsed.identifier, undefined);
  for (const change of [{ target_id: "" }, { target_id: "   " }, { title: " " }, { instructions: "too short" }]) {
    assert.equal(kitchenRpc.input.safeParse({ ...order, ...change }).success, false);
  }
  assert.equal(kitchenRpc.output.parse({ identifier: "PA-01234567" }).identifier, "PA-01234567");
});

test("benchmark reliability handles legacy reports and shows matched outcomes", () => {
  assert.deepEqual(benchmarkReliability({}), []);
  const row = {
    profile_id: "advisor", trials_total: 6, errors_count: 1,
    reliability: {
      first_attempt_passes: 2, retry_passes: 1, cost_per_pass_usd: 0.3,
      tasks_total: 3, complete_tasks: 2, passed_any: 2, passed_all: 1,
      comparison: {
        baseline: "solo", wins: 1, ties: 1, losses: 0, pass_delta_pp: 25,
        win_interval_95: [0.20655, 1],
      },
    },
  };
  const rows = benchmarkReliability({ summaries: [{ profile_id: "legacy" }, row] });
  assert.equal(rows.length, 1);
  assert.equal(rows[0].profile, "advisor");
  assert.ok(rows[0].text.includes("2/6 passed first try · 1 passed after retry"));
  assert.ok(rows[0].text.includes("$0.3000 reported per pass"));
  assert.ok(rows[0].text.includes("2/3 tasks complete"));
  assert.ok(rows[0].text.includes("vs solo — 1 wins, 1 ties, 0 losses by task (25.0 pp"));
  assert.ok(rows[0].text.includes("20.7–100.0%"));
});

test("provider onboarding and connection readers round-trip typed states, stale usage, and remote host mode", async () => {
  const sampleReport = {
    report_id: "maple:acct_123",
    source_id: "maple",
    source_label: "Maple",
    provider: "maple",
    account_label: "Personal",
    plan_label: "Max",
    billing_scope: "subscription",
    billing_evidence: { kind: "verified_provider_identity", provider_account_id: "acct_123" },
    observed_at: "2026-12-29T23:00:00Z",
    windows: [],
    balances: [
      { id: "credits", label: "Plan credits remaining", unit: "credits", remaining: 199500, limit: 200000, tone: "ok" },
    ],
    details: [],
    is_stale: false,
  };
  const sampleConn = {
    provider_id: "kitchen-maple",
    display_name: "Maple",
    adapter: "opencode",
    family: "maple",
    owner: "isolated_cook",
    host_mode: "local_builder",
    supported_uses: ["autonomous_coding"],
    install: { state: "ready", native_version: "0.0.34" },
    auth: { state: "connected", account_label: "Personal", auth_method: "api_key" },
    verification: {
      state: "failed",
      failed_at: "2026-12-29T23:01:00Z",
      credential_saved: true,
      category: "proxy_outage",
      message: "Credential saved; verification failed because the model proxy is unreachable.",
    },
    usage: { state: "fresh", ...sampleReport },
    enrollment: { state: "disabled" },
    last_observed_at: "2026-12-29T23:01:00Z",
    next_action: "retry_verification",
  };
  const sampleSession = {
    state: "credential_saved_failed_verify",
    session_id: "onb_1234",
    operator: "owner",
    provider_id: "kitchen-maple",
    owner: "isolated_cook",
    uses: ["autonomous_coding"],
    mechanism: "api_key",
    created_at: 1000,
    expires_at: 1900,
    updated_at: 1020,
    failure: {
      failed_at: "2026-12-29T23:01:00Z",
      credential_saved: true,
      category: "proxy_outage",
      message: "Credential saved; proxy unreachable.",
    },
  };

  const srv = await listen(async (req, res) => {
    const url = new URL(req.url ?? "/", "http://127.0.0.1");
    res.setHeader("content-type", "application/json");
    if (url.pathname === "/api/v1/providers") {
      res.writeHead(200);
      res.end(
        JSON.stringify({
          observed_at: "2026-12-29T23:01:00Z",
          read_only: false,
          host_mode: "ghost_kitchen_remote",
          usage_stale: true,
          health: { worker_ready: true, controller_live: true, message: "ready" },
          agents: null,
          connections: [{ ...sampleConn, host_mode: "ghost_kitchen_remote", next_action: "manage_in_ghost_kitchen" }],
          usage_reports: [{ ...sampleReport, is_stale: true }],
        }),
      );
      return;
    }
    if (url.pathname === "/api/v1/providers/connections") {
      res.end(
        JSON.stringify({
          observed_at: "2026-12-29T23:01:00Z",
          host_mode: "local_builder",
          usage_stale: false,
          credential_writer_available: true,
          connections: [sampleConn],
          usage_reports: [sampleReport],
        }),
      );
      return;
    }
    if (url.pathname === "/api/v1/providers/kitchen-maple/verify" && req.method === "POST") {
      res.end(JSON.stringify({ ...sampleConn, verification: { state: "passed", verified_at: "2026-12-29T23:02:00Z", model: "maple/kimi-k2-5" }, next_action: "enable_for_jobs" }));
      return;
    }
    if (url.pathname === "/api/v1/providers/malformed-verify/verify" && req.method === "POST") {
      res.writeHead(200);
      res.end("not-json verify_secret_excerpt_99");
      return;
    }
    if (url.pathname === "/api/v1/providers/onboarding/start" && req.method === "POST") {
      res.end(JSON.stringify({ ...sampleSession, state: "awaiting_user" }));
      return;
    }
    if (url.pathname === "/api/v1/providers/onboarding/onb_1234" && req.method === "GET") {
      res.end(JSON.stringify(sampleSession));
      return;
    }
    if (url.pathname === "/api/v1/providers/onboarding/onb_1234/submit" && req.method === "POST") {
      res.end(JSON.stringify(sampleSession));
      return;
    }
    if (url.pathname === "/api/v1/providers/onboarding/onb_1234/cancel" && req.method === "POST") {
      res.end(JSON.stringify({ ...sampleSession, state: "cancelled" }));
      return;
    }
    if (url.pathname === "/api/v1/providers/kitchen-maple/disconnect" && req.method === "POST") {
      const chunks = [];
      for await (const chunk of req) chunks.push(chunk);
      const body = JSON.parse(Buffer.concat(chunks).toString("utf8") || "{}");
      if (!body.force) {
        res.writeHead(409);
        res.end(
          JSON.stringify({
            error:
              'Cannot disconnect: 1 run active (Bearer "quoted-secret-123" access_token=tok_abc999 https://alice:pw123@proxy.internal/v1 /var/lib/order-up-cook/home/key.pem).',
          }),
        );
        return;
      }
      res.writeHead(200);
      res.end(JSON.stringify({
        provider_id: "kitchen-maple",
        disconnected_at: "2026-12-29T23:10:00Z",
        uses: ["autonomous_coding"],
        auth: { state: "missing" },
        verification: { state: "never_checked" },
        usage: { state: "unsupported", reason: null },
        effect: {
          local_state_cleared: true,
          local_credentials_removed: false,
          disables_future_jobs: true,
          isolated_cook_unchanged: false,
          active_runs_in_flight: 1,
          upstream_revocation: {
            mode: "provider_dashboard_required",
            dashboard_hint: "Revoke the key in the Maple dashboard.",
          },
          disclosure: "Disabled future autonomous dispatch for 'kitchen-maple'.",
        },
      }));
      return;
    }
    if (url.pathname === "/api/v1/providers/bad-json/disconnect" && req.method === "POST") {
      res.writeHead(200);
      res.end("{not valid json");
      return;
    }
    if (url.pathname === "/api/v1/providers/malformed-error/disconnect" && req.method === "POST") {
      res.writeHead(502);
      res.end("<html>upstream failed with /var/lib/order-up-cook/home/api-key access_token=raw999</html>");
      return;
    }
    if (url.pathname === "/api/v1/providers/onboarding/onb_raw_502" && req.method === "GET") {
      res.writeHead(502);
      res.end("<html>gateway failed at /var/lib/order-up-cook/session.json Bearer \"secret-get-99\"</html>");
      return;
    }
    if (url.pathname === "/api/v1/providers/disc_json_err/disconnect" && req.method === "POST") {
      res.writeHead(500, { "content-type": "application/json" });
      res.end(JSON.stringify({
        error: "lookup failed for https://user:getpw123@maple.internal/v1 access_token=get_tok_88 /var/lib/order-up-cook/state.db",
      }));
      return;
    }
    if (url.pathname === "/api/v1/providers/disc_pass_only_url/disconnect" && req.method === "POST") {
      res.writeHead(500, { "content-type": "application/json" });
      res.end(JSON.stringify({
        error: "upstream proxy failed at https://:fixturePassword@proxy.example/v1",
      }));
      return;
    }
    if (url.pathname === "/api/v1/providers/disc_user_only_url/disconnect" && req.method === "POST") {
      res.writeHead(500, { "content-type": "application/json" });
      res.end(JSON.stringify({
        error: "upstream proxy failed at https://fixtureCredential@proxy.example/v1",
      }));
      return;
    }
    if (url.pathname === "/api/v1/providers/disc_userinfo_variants/disconnect" && req.method === "POST") {
      res.writeHead(500, { "content-type": "application/json" });
      res.end(JSON.stringify({
        error:
          "err https://fixtureUser:@proxy.example/v1 https://a:p@ss@proxy.example/v1 //:relPass@proxy.example/v1 //relUser@proxy.example/v1",
      }));
      return;
    }
    if (url.pathname === "/api/v1/providers/disc_path_at_and_frag/disconnect" && req.method === "POST") {
      res.writeHead(500, { "content-type": "application/json" });
      res.end(JSON.stringify({
        error:
          "see https://registry.npmjs.org/@getpaseo/plugin and //registry.npmjs.org/@getpaseo/plugin not https://proxy.example/v1#fragSecret99",
      }));
      return;
    }
    if (url.pathname === "/api/v1/providers/disc_subdelim_userinfo/disconnect" && req.method === "POST") {
      res.writeHead(500, { "content-type": "application/json" });
      res.end(JSON.stringify({
        error:
          "fail (https://u:fixt)ure@proxy.example/v1) https://u:fixt)ure@[::1]:8443/v1",
      }));
      return;
    }
    if (url.pathname === "/api/v1/providers/disc_rel_wrapped_userinfo/disconnect" && req.method === "POST") {
      res.writeHead(500, { "content-type": "application/json" });
      res.end(JSON.stringify({
        error:
          "//u:fixt'ure@proxy.example/v1 <//u:fixt'ure@proxy.example/v1> [//u:fixt'ure@proxy.example/v1]",
      }));
      return;
    }
    if (url.pathname === "/api/v1/providers/disc_url_punctuation/disconnect" && req.method === "POST") {
      res.writeHead(500, { "content-type": "application/json" });
      res.end(JSON.stringify({
        error:
          "err https://host/a;b?code=fixture123 //host/path#one,two https://u:pw@host/a;b,c",
      }));
      return;
    }
    if (url.pathname === "/api/v1/providers/disc_markdown_userinfo/disconnect" && req.method === "POST") {
      res.writeHead(500, { "content-type": "application/json" });
      res.end(JSON.stringify({
        error:
          "**//u:fixture@host** _//u:fixture@host_ ~~//u:fixture@host~~ `//u:fixture@host` **//registry.npmjs.org/@getpaseo/plugin**",
      }));
      return;
    }
    if (url.pathname === "/api/v1/providers/disc_huge_alnum/disconnect" && req.method === "POST") {
      res.writeHead(500, { "content-type": "application/json" });
      res.end(JSON.stringify({
        error: "z".repeat(250_000),
      }));
      return;
    }
    if (url.pathname === "/api/v1/providers/disc_huge_first_token_tail/disconnect" && req.method === "POST") {
      res.writeHead(500, { "content-type": "application/json" });
      res.end(JSON.stringify({
        error: `${"z".repeat(5_000)} trailing diagnostic prose`,
      }));
      return;
    }
    if (url.pathname === "/api/v1/providers/disc_prose_before_huge_token/disconnect" && req.method === "POST") {
      res.writeHead(500, { "content-type": "application/json" });
      res.end(JSON.stringify({
        error: `upstream failed ${"z".repeat(250_000)}`,
      }));
      return;
    }
    if (url.pathname === "/api/v1/providers/disc_huge_prose/disconnect" && req.method === "POST") {
      res.writeHead(500, { "content-type": "application/json" });
      res.end(JSON.stringify({
        error: "word ".repeat(50_000),
      }));
      return;
    }
    if (url.pathname === "/api/v1/providers/disc_unicode_quotes/disconnect" && req.method === "POST") {
      res.writeHead(500, { "content-type": "application/json" });
      res.end(JSON.stringify({
        error:
          "https://host/it\u2019s?code=fixture123 https://u:fixt\u2019ure@proxy.example/v1 \u201c//u:fixture@host\u201d \u2018https://host/it\u2019s?code=q2\u2019 \u201chttps://registry.npmjs.org/@getpaseo/plugin\u201d",
      }));
      return;
    }
    if (url.pathname === "/api/v1/providers/disc_extra_slashes/disconnect" && req.method === "POST") {
      res.writeHead(500, { "content-type": "application/json" });
      res.end(JSON.stringify({
        error:
          "https:///u:fixture@proxy.example/v1 https:////u:fixture@proxy.example/v1 ///u:fixture@proxy.example/v1 https:///registry.npmjs.org/@getpaseo/plugin",
      }));
      return;
    }
    if (url.pathname === "/api/v1/providers/disc_embedded_extra_slashes/disconnect" && req.method === "POST") {
      res.writeHead(500, { "content-type": "application/json" });
      res.end(JSON.stringify({
        error:
          "https://one.example/path,https:///u:fixture@proxy.example/v1 https://one.example/path,https:///registry.npmjs.org/@getpaseo/plugin https://one.example/path,//u:fixture@proxy.example/v1 https://one.example/path,///u:fixture@proxy.example/v1",
      }));
      return;
    }
    if (url.pathname === "/api/v1/providers/disc_repeated_slash_paths/disconnect" && req.method === "POST") {
      res.writeHead(500, { "content-type": "application/json" });
      res.end(JSON.stringify({
        error:
          "https://registry.example/packages//@scope/name https://registry.example/packages///@scope/name https://one.example/path,//registry.npmjs.org/@getpaseo/plugin",
      }));
      return;
    }
    if (url.pathname === "/api/v1/providers/disc_embedded_wrappers/disconnect" && req.method === "POST") {
      res.writeHead(500, { "content-type": "application/json" });
      res.end(JSON.stringify({
        error:
          "https://one.example/path,\u201c//user:fixture@proxy.example/v1\u201d https://one.example/path,\u2018//user:fixture@proxy.example/v1\u2019 https://one.example/path,_//user:fixture@proxy.example/v1_ https://one.example/path,~~//user:fixture@proxy.example/v1~~ https://one.example/path,\u201c//registry.npmjs.org/@getpaseo/plugin\u201d",
      }));
      return;
    }
    if (url.pathname === "/api/v1/providers/disc_oversized_url_prefix/disconnect" && req.method === "POST") {
      res.writeHead(500, { "content-type": "application/json" });
      res.end(JSON.stringify({
        error: `privatePrefix!//u:p@${"z".repeat(5_000)}`,
      }));
      return;
    }
    if (url.pathname === "/api/v1/providers/disc_oversized_second_token_url_prefix/disconnect" && req.method === "POST") {
      res.writeHead(500, { "content-type": "application/json" });
      res.end(JSON.stringify({
        error: `err privatePrefix!//u:p@${"z".repeat(5_000)}`,
      }));
      return;
    }
    if (url.pathname === "/api/v1/providers/disc_huge_cred_url/disconnect" && req.method === "POST") {
      res.writeHead(500, { "content-type": "application/json" });
      res.end(JSON.stringify({
        error: `err https://:fixtureBigPass@${"a".repeat(200_000)}.example/v1`,
      }));
      return;
    }
    if (url.pathname === "/api/v1/providers/userinfo-post/verify" && req.method === "POST") {
      res.writeHead(502, { "content-type": "application/json" });
      res.end(JSON.stringify({
        error:
          "probe failed via https://:postPass99@proxy.example/v1 and https://postTok99@proxy.example/v1",
      }));
      return;
    }
    res.writeHead(404);
    res.end("{}");
  });

  const brokenGetSrv = await listen((req, res) => {
    const url = new URL(req.url ?? "/", "http://127.0.0.1");
    if (url.pathname === "/api/v1/providers/connections" && url.searchParams.get("refresh") === "true") {
      res.writeHead(200, { "content-type": "application/json" });
      res.end(JSON.stringify({
        reachable: false,
        errorMessage: "spoofed Bearer \"spoof-secret-77\" /var/lib/order-up-cook/key",
        connections: [],
      }));
      return;
    }
    if (url.pathname === "/api/v1/providers/connections") {
      res.writeHead(502);
      res.end("<html>raw error /var/lib/order-up-cook/key.txt access_token=conn_leak_77</html>");
      return;
    }
    if (url.pathname === "/api/v1/providers") {
      res.writeHead(500, { "content-type": "application/json" });
      res.end(JSON.stringify({
        error: "snapshot failed Bearer \"prov-secret-55\" /var/lib/order-up-cook/providers.json",
      }));
      return;
    }
    res.writeHead(404);
    res.end("{}");
  });

  try {
    const env = { ORDER_UP_SERVER_API: srv.baseUrl };
    const providers = await readProvidersSnapshot({}, env);
    assert.equal(providers.reachable, true);
    assert.equal(providers.host_mode, "ghost_kitchen_remote");
    assert.equal(providers.usage_stale, true);
    assert.equal(providers.connections.length, 1);
    assert.equal(providers.connections[0].next_action, "manage_in_ghost_kitchen");
    assert.equal(providers.usage_reports[0].is_stale, true);

    const conns = await readProviderConnections({}, env);
    assert.equal(conns.reachable, true);
    assert.equal(conns.connections[0].verification.state, "failed");
    assert.equal(conns.connections[0].usage.state, "fresh");
    assert.equal(conns.connections[0].usage.balances[0].remaining, 199500);

    const verified = await verifyProviderConnection({ provider_id: "kitchen-maple" }, env);
    assert.equal(verified.ok, true);
    assert.equal(verified.connection?.verification.state, "passed");
    assert.equal(verified.connection?.next_action, "enable_for_jobs");

    const started = await startProviderOnboarding(
      { provider_id: "kitchen-maple", uses: ["autonomous_coding"], mechanism: "api_key" },
      env,
    );
    assert.equal(started.ok, true);
    assert.equal(started.session?.state, "awaiting_user");

    const fetched = await getProviderOnboarding({ session_id: "onb_1234" }, env);
    assert.equal(fetched.ok, true);
    assert.equal(fetched.session?.state, "credential_saved_failed_verify");

    const submitted = await submitProviderOnboarding(
      { session_id: "onb_1234", retry_verification: true },
      env,
    );
    assert.equal(submitted.ok, true);
    assert.equal(submitted.session?.state, "credential_saved_failed_verify");

    const cancelled = await cancelProviderOnboarding({ session_id: "onb_1234" }, env);
    assert.equal(cancelled.ok, true);
    assert.equal(cancelled.session?.state, "cancelled");

    const blockedDisconnect = await disconnectProvider({ provider_id: "kitchen-maple" }, env);
    assert.equal(blockedDisconnect.ok, false);
    assert.equal(blockedDisconnect.conflict, true);
    assert.equal(blockedDisconnect.errorMessage?.includes("quoted-secret-123"), false);
    assert.equal(blockedDisconnect.errorMessage?.includes("tok_abc999"), false);
    assert.equal(blockedDisconnect.errorMessage?.includes("pw123"), false);
    assert.equal(blockedDisconnect.errorMessage?.includes("/var/lib/order-up-cook"), false);

    const malformedDisconnect = await disconnectProvider({ provider_id: "bad-json" }, env);
    assert.equal(malformedDisconnect.ok, false);
    assert.equal(malformedDisconnect.errorMessage, "Received malformed disconnect response from order-up-server.");

    const malformedErrorDisconnect = await disconnectProvider({ provider_id: "malformed-error" }, env);
    assert.equal(malformedErrorDisconnect.ok, false);
    assert.equal(
      malformedErrorDisconnect.errorMessage,
      "order-up-server rejected provider disconnect (HTTP 502).",
    );

    const malformedVerify = await verifyProviderConnection({ provider_id: "malformed-verify" }, env);
    assert.equal(malformedVerify.ok, false);
    assert.equal(malformedVerify.connection, null);
    assert.equal(
      malformedVerify.errorMessage,
      "order-up-server returned invalid JSON for provider verification.",
    );
    assert.equal(malformedVerify.errorMessage?.includes("verify_secret_excerpt_99"), false);

    const forcedDisconnect = await disconnectProvider(
      { provider_id: "kitchen-maple", force: true },
      env,
    );
    assert.equal(forcedDisconnect.ok, true);
    assert.equal(forcedDisconnect.outcome?.effect.active_runs_in_flight, 1);
    assert.equal(forcedDisconnect.outcome?.effect.local_credentials_removed, false);
    assert.equal(
      forcedDisconnect.outcome?.effect.upstream_revocation.mode,
      "provider_dashboard_required",
    );
    assert.ok(
      DISCONNECT_TIMEOUT_MS >= 45_000,
      `disconnect timeout (${DISCONNECT_TIMEOUT_MS}ms) must exceed server-side 30s logout window`,
    );
    const ambiguousDisconnect = await disconnectProvider(
      { provider_id: "maple" },
      { ORDER_UP_SERVER_API: "http://127.0.0.1:1" },
    );
    assert.equal(ambiguousDisconnect.ok, false);
    assert.equal(
      ambiguousDisconnect.errorMessage?.includes("refreshing provider status"),
      true,
    );

    // Onboarding GET non-2xx uses fixed safe messages; disconnect JSON error responses
    // exercise `extractStrictJsonErrorMessage` URL/secret scrubbing and linear bounding.
    const rawOnboardingGet = await getProviderOnboarding({ session_id: "onb_raw_502" }, env);
    assert.equal(rawOnboardingGet.ok, false);
    assert.equal(
      rawOnboardingGet.errorMessage,
      "order-up-server rejected onboarding status (HTTP 502).",
    );

    const scrubbedDisconnectErr = await disconnectProvider({ provider_id: "disc_json_err" }, env);
    assert.equal(scrubbedDisconnectErr.ok, false);
    assert.equal(scrubbedDisconnectErr.errorMessage?.includes("getpw123"), false);
    assert.equal(scrubbedDisconnectErr.errorMessage?.includes("get_tok_88"), false);
    assert.equal(scrubbedDisconnectErr.errorMessage?.includes("/var/lib/order-up-cook"), false);

    // URL userinfo with password-only (`https://:pass@host`) or username-only
    // (`https://cred@host`), empty-password, multiple `@`, scheme-relative userinfo,
    // and fragments MUST be redacted while preserving benign path `@` segments.
    const passOnlyUrlErr = await disconnectProvider({ provider_id: "disc_pass_only_url" }, env);
    assert.equal(passOnlyUrlErr.ok, false);
    assert.equal(passOnlyUrlErr.errorMessage, "upstream proxy failed at [redacted-url]");

    const userOnlyUrlErr = await disconnectProvider({ provider_id: "disc_user_only_url" }, env);
    assert.equal(userOnlyUrlErr.ok, false);
    assert.equal(userOnlyUrlErr.errorMessage, "upstream proxy failed at [redacted-url]");

    const userinfoVariantsErr = await disconnectProvider(
      { provider_id: "disc_userinfo_variants" },
      env,
    );
    assert.equal(userinfoVariantsErr.ok, false);
    assert.equal(
      userinfoVariantsErr.errorMessage,
      "err [redacted-url] [redacted-url] [redacted-url] [redacted-url]",
    );

    const pathAtAndFragErr = await disconnectProvider(
      { provider_id: "disc_path_at_and_frag" },
      env,
    );
    assert.equal(pathAtAndFragErr.ok, false);
    assert.equal(
      pathAtAndFragErr.errorMessage,
      "see https://registry.npmjs.org/@getpaseo/plugin and //registry.npmjs.org/@getpaseo/plugin not [redacted-url]",
    );

    const subdelimUserinfoErr = await disconnectProvider(
      { provider_id: "disc_subdelim_userinfo" },
      env,
    );
    assert.equal(subdelimUserinfoErr.ok, false);
    assert.equal(
      subdelimUserinfoErr.errorMessage,
      "fail ([redacted-url]) [redacted-url]",
    );

    const relWrappedUserinfoErr = await disconnectProvider(
      { provider_id: "disc_rel_wrapped_userinfo" },
      env,
    );
    assert.equal(relWrappedUserinfoErr.ok, false);
    assert.equal(
      relWrappedUserinfoErr.errorMessage,
      "[redacted-url] <[redacted-url]> [[redacted-url]]",
    );

    // Complete URLs containing internal `;` and `,` punctuation must be consumed
    // whole before masking (never leaking query/fragment suffixes).
    const urlPunctuationErr = await disconnectProvider(
      { provider_id: "disc_url_punctuation" },
      env,
    );
    assert.equal(urlPunctuationErr.ok, false);
    assert.equal(
      urlPunctuationErr.errorMessage,
      "err [redacted-url] [redacted-url] [redacted-url]",
    );

    // Markdown formatting boundaries (`**...**`, `_..._`, `~~...~~`, `` `...` ``)
    // must redact scheme-relative credentials while preserving benign path `@` segments.
    const markdownUserinfoErr = await disconnectProvider(
      { provider_id: "disc_markdown_userinfo" },
      env,
    );
    assert.equal(markdownUserinfoErr.ok, false);
    assert.equal(
      markdownUserinfoErr.errorMessage,
      "**[redacted-url]** _[redacted-url]_ ~~[redacted-url]~~ `[redacted-url]` **//registry.npmjs.org/@getpaseo/plugin**",
    );

    // Internal Unicode quotation marks (`’`) inside URLs or userinfo must not
    // terminate scanning early, while paired enclosing Unicode quotes trim cleanly
    // and preserve benign path `@` segments.
    const unicodeQuotesErr = await disconnectProvider({ provider_id: "disc_unicode_quotes" }, env);
    assert.equal(unicodeQuotesErr.ok, false);
    assert.equal(
      unicodeQuotesErr.errorMessage,
      "[redacted-url] [redacted-url] \u201c[redacted-url]\u201d \u2018[redacted-url]\u2019 \u201chttps://registry.npmjs.org/@getpaseo/plugin\u201d",
    );

    // Oversized opaque first tokens (>4096 chars with no preceding whitespace)
    // must fail closed to the generic fallback without exposing any prefix,
    // while legitimate short prose before an oversized token or multi-word prose
    // runs linearly and stays safely bounded.
    const alnumStartMs = Date.now();
    const hugeAlnumErr = await disconnectProvider({ provider_id: "disc_huge_alnum" }, env);
    const alnumElapsedMs = Date.now() - alnumStartMs;
    assert.equal(hugeAlnumErr.ok, false);
    assert.equal(
      hugeAlnumErr.errorMessage,
      "order-up-server rejected provider disconnect (HTTP 500).",
    );
    assert.equal(hugeAlnumErr.errorMessage?.includes("zzzz"), false);
    assert.ok(
      alnumElapsedMs < 1500,
      `250 KiB oversized opaque token sanitization took ${alnumElapsedMs}ms (expected linear <1500ms)`,
    );

    const hugeFirstTokenTailErr = await disconnectProvider(
      { provider_id: "disc_huge_first_token_tail" },
      env,
    );
    assert.equal(hugeFirstTokenTailErr.ok, false);
    assert.equal(
      hugeFirstTokenTailErr.errorMessage,
      "order-up-server rejected provider disconnect (HTTP 500).",
    );
    assert.equal(hugeFirstTokenTailErr.errorMessage?.includes("zzzz"), false);

    const proseBeforeHugeErr = await disconnectProvider(
      { provider_id: "disc_prose_before_huge_token" },
      env,
    );
    assert.equal(proseBeforeHugeErr.ok, false);
    assert.equal(proseBeforeHugeErr.errorMessage, "upstream failed...");
    assert.equal(proseBeforeHugeErr.errorMessage?.includes("zzzz"), false);

    const hugeProseStartMs = Date.now();
    const hugeProseErr = await disconnectProvider({ provider_id: "disc_huge_prose" }, env);
    const hugeProseElapsedMs = Date.now() - hugeProseStartMs;
    assert.equal(hugeProseErr.ok, false);
    assert.equal(hugeProseErr.errorMessage?.length, 240);
    assert.equal(hugeProseErr.errorMessage?.startsWith("word word word "), true);
    assert.equal(hugeProseErr.errorMessage?.endsWith("..."), true);
    assert.ok(
      hugeProseElapsedMs < 1500,
      `250 KiB prose sanitization took ${hugeProseElapsedMs}ms (expected linear <1500ms)`,
    );

    const credUrlStartMs = Date.now();
    const hugeCredUrlErr = await disconnectProvider({ provider_id: "disc_huge_cred_url" }, env);
    const credUrlElapsedMs = Date.now() - credUrlStartMs;
    assert.equal(hugeCredUrlErr.ok, false);
    assert.equal(hugeCredUrlErr.errorMessage, "err...");
    assert.equal(hugeCredUrlErr.errorMessage?.includes("fixtureBigPass"), false);
    assert.ok(
      credUrlElapsedMs < 1500,
      `200 KiB credentialed URL error sanitization took ${credUrlElapsedMs}ms (expected linear <1500ms)`,
    );

    // Extra leading slashes on special network schemes and scheme-relative URLs
    // must still redact authority userinfo while preserving benign path `@` segments.
    const extraSlashesErr = await disconnectProvider({ provider_id: "disc_extra_slashes" }, env);
    assert.equal(extraSlashesErr.ok, false);
    assert.equal(
      extraSlashesErr.errorMessage,
      "[redacted-url] [redacted-url] [redacted-url] https:///registry.npmjs.org/@getpaseo/plugin",
    );

    const embeddedExtraSlashesErr = await disconnectProvider(
      { provider_id: "disc_embedded_extra_slashes" },
      env,
    );
    assert.equal(embeddedExtraSlashesErr.ok, false);
    assert.equal(
      embeddedExtraSlashesErr.errorMessage,
      "[redacted-url] https://one.example/path,https:///registry.npmjs.org/@getpaseo/plugin [redacted-url] [redacted-url]",
    );

    const repeatedSlashPathsErr = await disconnectProvider(
      { provider_id: "disc_repeated_slash_paths" },
      env,
    );
    assert.equal(repeatedSlashPathsErr.ok, false);
    assert.equal(
      repeatedSlashPathsErr.errorMessage,
      "https://registry.example/packages//@scope/name https://registry.example/packages///@scope/name https://one.example/path,//registry.npmjs.org/@getpaseo/plugin",
    );

    const embeddedWrappersErr = await disconnectProvider(
      { provider_id: "disc_embedded_wrappers" },
      env,
    );
    assert.equal(embeddedWrappersErr.ok, false);
    assert.equal(
      embeddedWrappersErr.errorMessage,
      "[redacted-url] [redacted-url] [redacted-url] [redacted-url] https://one.example/path,\u201c//registry.npmjs.org/@getpaseo/plugin\u201d",
    );

    // Oversized opaque token checks must run BEFORE URL redaction so a prefix
    // attached to an oversized credentialed URL cannot shrink and leak its prefix.
    const oversizedPrefixErr = await disconnectProvider(
      { provider_id: "disc_oversized_url_prefix" },
      env,
    );
    assert.equal(oversizedPrefixErr.ok, false);
    assert.equal(
      oversizedPrefixErr.errorMessage,
      "order-up-server rejected provider disconnect (HTTP 500).",
    );
    assert.equal(oversizedPrefixErr.errorMessage?.includes("privatePrefix"), false);

    const oversizedSecondPrefixErr = await disconnectProvider(
      { provider_id: "disc_oversized_second_token_url_prefix" },
      env,
    );
    assert.equal(oversizedSecondPrefixErr.ok, false);
    assert.equal(oversizedSecondPrefixErr.errorMessage, "err...");
    assert.equal(oversizedSecondPrefixErr.errorMessage?.includes("privatePrefix"), false);

    const postUserinfoErr = await verifyProviderConnection({ provider_id: "userinfo-post" }, env);
    assert.equal(postUserinfoErr.ok, false);
    assert.equal(postUserinfoErr.connection, null);
    assert.equal(
      postUserinfoErr.errorMessage,
      "probe failed via [redacted-url] and [redacted-url]",
    );

    const brokenEnv = { ORDER_UP_SERVER_API: brokenGetSrv.baseUrl };
    const rawConnsGet = await readProviderConnections({}, brokenEnv);
    assert.equal(rawConnsGet.reachable, false);
    assert.equal(
      rawConnsGet.errorMessage,
      "order-up-server rejected provider connections (HTTP 502).",
    );

    const spoofedConnsGet = await readProviderConnections({ refresh: true }, brokenEnv);
    assert.equal(spoofedConnsGet.reachable, true);
    assert.equal(spoofedConnsGet.errorMessage, null);

    const scrubbedProvidersGet = await readProvidersSnapshot({}, brokenEnv);
    assert.equal(scrubbedProvidersGet.reachable, false);
    assert.equal(scrubbedProvidersGet.errorMessage?.includes("prov-secret-55"), false);
    assert.equal(scrubbedProvidersGet.errorMessage?.includes("/var/lib/order-up-cook"), false);
  } finally {
    await srv.close();
    await brokenGetSrv.close();
  }
});

test("startProviderOnboarding and submitProviderOnboarding fail closed on stale or failed writer capability while preserving non-secret starts and secret-free retries", async () => {
  let capabilityMode = "no_writer";
  const startBodies = [];
  const submitBodies = [];
  const cancelledIds = [];

  const capSrv = await listen(async (req, res) => {
    const url = new URL(req.url ?? "/", "http://127.0.0.1");
    if (url.pathname === "/api/v1/providers/connections" && req.method === "GET") {
      if (capabilityMode === "error") {
        res.writeHead(502, { "content-type": "text/plain" });
        res.end("upstream unavailable");
        return;
      }
      const payload = {
        observed_at: "2026-12-30T12:00:00Z",
        host_mode: "local_builder",
        usage_stale: false,
        connections: [],
        usage_reports: [],
      };
      if (capabilityMode === "no_writer") {
        payload.credential_writer_available = false;
      } else if (capabilityMode === "writer_ready") {
        payload.credential_writer_available = true;
      }
      res.writeHead(200, { "content-type": "application/json" });
      res.end(JSON.stringify(payload));
      return;
    }
    if (url.pathname === "/api/v1/providers/onboarding/start" && req.method === "POST") {
      const chunks = [];
      for await (const chunk of req) chunks.push(chunk);
      const parsedBody = JSON.parse(Buffer.concat(chunks).toString("utf8"));
      startBodies.push(parsedBody);
      // Mirrors real `order-up-server` behavior: start succeeds even with no writer.
      res.writeHead(200, { "content-type": "application/json" });
      res.end(JSON.stringify({
        state: "awaiting_user",
        session_id: "onb_cap_1",
        operator: "local",
        provider_id: parsedBody.provider_id,
        owner: parsedBody.provider_id.startsWith("kitchen-") ? "isolated_cook" : "operator",
        uses: parsedBody.uses,
        mechanism: parsedBody.mechanism,
        created_at: 1000,
        updated_at: 1000,
        expires_at: 1900,
      }));
      return;
    }
    if (url.pathname.startsWith("/api/v1/providers/onboarding/") && url.pathname.endsWith("/submit") && req.method === "POST") {
      const chunks = [];
      for await (const chunk of req) chunks.push(chunk);
      submitBodies.push(JSON.parse(Buffer.concat(chunks).toString("utf8")));
      res.writeHead(200, { "content-type": "application/json" });
      res.end(JSON.stringify({
        state: "ready",
        session_id: "onb_cap_1",
        operator: "local",
        provider_id: "kitchen-maple",
        owner: "isolated_cook",
        uses: ["autonomous_coding"],
        mechanism: "api_key",
        created_at: 1000,
        updated_at: 1002,
        expires_at: 1900,
        verified_at: "2026-12-30T12:00:02Z",
      }));
      return;
    }
    if (url.pathname.startsWith("/api/v1/providers/onboarding/") && url.pathname.endsWith("/cancel") && req.method === "POST") {
      const sid = url.pathname.split("/")[5];
      cancelledIds.push(sid);
      res.writeHead(200, { "content-type": "application/json" });
      res.end(JSON.stringify({
        state: "cancelled",
        session_id: sid,
        operator: "local",
        provider_id: "kitchen-maple",
        owner: "isolated_cook",
        uses: ["autonomous_coding"],
        mechanism: "api_key",
        created_at: 1000,
        updated_at: 1001,
        expires_at: 1900,
      }));
      return;
    }
    res.writeHead(404);
    res.end("{}");
  });

  try {
    const env = { ORDER_UP_SERVER_API: capSrv.baseUrl };

    // Secret-bearing starts (`api_key` and `setup_token`) MUST fail closed with ZERO
    // POST /onboarding/start requests whenever writer capability is false, omitted, or errored.
    for (const mode of ["no_writer", "omitted", "error"]) {
      capabilityMode = mode;
      for (const [provider_id, mechanism] of [
        ["kitchen-maple", "api_key"],
        ["kitchen-claude", "setup_token"],
      ]) {
        const blockedStart = await startProviderOnboarding(
          { provider_id, uses: ["autonomous_coding"], mechanism },
          env,
        );
        assert.equal(blockedStart.ok, false, `expected blocked start for ${mechanism} in mode=${mode}`);
        assert.equal(startBodies.length, 0, `must not POST /onboarding/start for ${mechanism} in mode=${mode}`);
        assert.match(blockedStart.errorMessage ?? "", /no onboarding session was started/i);
      }
    }

    // Non-secret starts (`browser_callback`, `device_code`) bypass the writer gate
    // and still succeed even when no credential writer is configured.
    capabilityMode = "no_writer";
    const browserStart = await startProviderOnboarding(
      { provider_id: "maple", uses: ["usage_reporting"], mechanism: "browser_callback" },
      env,
    );
    assert.equal(browserStart.ok, true);
    assert.equal(startBodies.length, 1);

    // When writer capability IS available, secret-bearing starts succeed normally.
    capabilityMode = "writer_ready";
    const apiKeyStart = await startProviderOnboarding(
      { provider_id: "kitchen-maple", uses: ["autonomous_coding"], mechanism: "api_key" },
      env,
    );
    assert.equal(apiKeyStart.ok, true);
    assert.equal(startBodies.length, 2);

    // If writer capability disappears or errors AFTER start, `submitProviderOnboarding`
    // MUST still fail closed without posting the secret to `/submit`, and cancel
    // capability-blocked sessions on reachable writerless servers.
    for (const [mode, secret] of [
      ["no_writer", "fixture_secret_blocked_no_writer"],
      ["omitted", "fixture_secret_blocked_omitted"],
      ["error", "fixture_secret_blocked_refresh_err"],
    ]) {
      capabilityMode = mode;
      const blocked = await submitProviderOnboarding(
        { session_id: "onb_cap_1", api_key: secret, verify_coding: true },
        env,
      );
      assert.equal(blocked.ok, false, `expected blocked submit in mode=${mode}`);
      assert.equal(submitBodies.length, 0, `secret must not be posted in mode=${mode}`);
      assert.match(blocked.errorMessage ?? "", /no secret was sent/i);
      assert.equal((blocked.errorMessage ?? "").includes(secret), false);
    }
    assert.deepEqual(
      cancelledIds,
      ["onb_cap_1", "onb_cap_1"],
      "reachable writerless capability rejections must best-effort cancel the awaiting session",
    );

    // Secret-free verification retries MUST succeed under both `no_writer` and `error`.
    for (const mode of ["no_writer", "error"]) {
      capabilityMode = mode;
      const retry = await submitProviderOnboarding(
        { session_id: "onb_cap_1", retry_verification: true },
        env,
      );
      assert.equal(retry.ok, true, `secret-free retry must succeed in mode=${mode}`);
      assert.equal(retry.session?.state, "ready");
    }
    assert.equal(submitBodies.length, 2);
    assert.deepEqual(submitBodies[0], { retry_verification: true });
    assert.deepEqual(submitBodies[1], { retry_verification: true });

    // Positive control: when live server advertises `credential_writer_available: true`,
    // api_key submission is forwarded normally.
    capabilityMode = "writer_ready";
    const allowed = await submitProviderOnboarding(
      { session_id: "onb_cap_1", api_key: "fixture_secret_allowed_99", verify_coding: true },
      env,
    );
    assert.equal(allowed.ok, true);
    assert.equal(allowed.session?.state, "ready");
    assert.equal(submitBodies.length, 3);
    assert.deepEqual(submitBodies[2], {
      api_key: "fixture_secret_allowed_99",
      verify_coding: true,
    });
  } finally {
    await capSrv.close();
  }
});

test("onboarding RPCs and connection verification readers never echo arbitrary opaque credentials in errors or failure messages", async () => {
  const opaqueCred = "opaqueSyntheticCred77665544";
  const failedConn = (credentialSaved, category) => ({
    provider_id: "kitchen-maple",
    display_name: "Kitchen Maple",
    adapter: "maple",
    family: "maple",
    owner: "isolated_cook",
    host_mode: "local_builder",
    supported_uses: ["autonomous_coding"],
    install: { state: "ready" },
    auth: { state: "connected", account_label: "Ops", auth_method: "api_key" },
    verification: {
      state: "failed",
      failed_at: "2026-12-30T12:00:02Z",
      credential_saved: credentialSaved,
      category,
      message: `upstream echoed ${opaqueCred}`,
    },
    usage: { state: "unsupported", reason: null },
    enrollment: { state: "disabled" },
    last_observed_at: "2026-12-30T12:00:02Z",
    next_action: "retry_verification",
  });
  const opaqueSrv = await listen(async (req, res) => {
    const url = new URL(req.url ?? "/", "http://127.0.0.1");
    if (url.pathname === "/api/v1/providers" && req.method === "GET") {
      res.writeHead(200, { "content-type": "application/json" });
      res.end(JSON.stringify({
        observed_at: "2026-12-30T12:00:00Z",
        read_only: false,
        host_mode: "local_builder",
        usage_stale: false,
        credential_writer_available: true,
        health: { worker_ready: true, controller_live: true, message: "ready" },
        agents: null,
        connections: [failedConn(true, "proxy_outage")],
        usage_reports: [],
      }));
      return;
    }
    if (url.pathname === "/api/v1/providers/connections" && req.method === "GET") {
      res.writeHead(200, { "content-type": "application/json" });
      res.end(JSON.stringify({
        observed_at: "2026-12-30T12:00:00Z",
        host_mode: "local_builder",
        usage_stale: false,
        credential_writer_available: true,
        connections: [failedConn(false, "auth_expired")],
        usage_reports: [],
      }));
      return;
    }
    if (url.pathname === "/api/v1/providers/kitchen-maple/verify" && req.method === "POST") {
      res.writeHead(200, { "content-type": "application/json" });
      res.end(JSON.stringify(failedConn(false, "probe_timeout")));
      return;
    }
    if (url.pathname === "/api/v1/providers/onboarding/start" && req.method === "POST") {
      res.writeHead(500, { "content-type": "application/json" });
      res.end(JSON.stringify({ error: `start error ${opaqueCred}` }));
      return;
    }
    if (url.pathname === "/api/v1/providers/onboarding/onb_echo_400/submit" && req.method === "POST") {
      res.writeHead(400, { "content-type": "application/json" });
      res.end(JSON.stringify({ error: `rejected raw value ${opaqueCred} without prefix` }));
      return;
    }
    if (url.pathname === "/api/v1/providers/onboarding/onb_echo_retry_409/submit" && req.method === "POST") {
      res.writeHead(409, { "content-type": "application/json" });
      res.end(JSON.stringify({ error: `retry failed echoing ${opaqueCred}` }));
      return;
    }
    if (url.pathname === "/api/v1/providers/onboarding/onb_echo_status_500" && req.method === "GET") {
      res.writeHead(500, { "content-type": "application/json" });
      res.end(JSON.stringify({ error: `status lookup leaked ${opaqueCred}` }));
      return;
    }
    if (url.pathname === "/api/v1/providers/onboarding/onb_echo_cancel_500/cancel" && req.method === "POST") {
      res.writeHead(500, { "content-type": "application/json" });
      res.end(JSON.stringify({ error: `cancel leaked ${opaqueCred}` }));
      return;
    }
    if (url.pathname === "/api/v1/providers/onboarding/onb_echo_fail_verify/submit" && req.method === "POST") {
      res.writeHead(200, { "content-type": "application/json" });
      res.end(JSON.stringify({
        state: "credential_saved_failed_verify",
        session_id: "onb_echo_fail_verify",
        operator: "local",
        provider_id: "kitchen-maple",
        owner: "isolated_cook",
        uses: ["autonomous_coding"],
        mechanism: "api_key",
        created_at: 1000,
        updated_at: 1002,
        expires_at: 1900,
        failure: {
          failed_at: "2026-12-30T12:00:02Z",
          credential_saved: true,
          category: "proxy_outage",
          message: `upstream echoed ${opaqueCred}`,
        },
      }));
      return;
    }
    if (url.pathname === "/api/v1/providers/onboarding/onb_echo_fail_verify" && req.method === "GET") {
      res.writeHead(200, { "content-type": "application/json" });
      res.end(JSON.stringify({
        state: "credential_saved_failed_verify",
        session_id: "onb_echo_fail_verify",
        operator: "local",
        provider_id: "kitchen-maple",
        owner: "isolated_cook",
        uses: ["autonomous_coding"],
        mechanism: "api_key",
        created_at: 1000,
        updated_at: 1002,
        expires_at: 1900,
        failure: {
          failed_at: "2026-12-30T12:00:02Z",
          credential_saved: true,
          category: "auth_expired",
          message: `reconciled echoed ${opaqueCred}`,
        },
      }));
      return;
    }
    if (url.pathname === "/api/v1/providers/onboarding/onb_echo_failed" && req.method === "GET") {
      res.writeHead(200, { "content-type": "application/json" });
      res.end(JSON.stringify({
        state: "failed",
        session_id: "onb_echo_failed",
        operator: "local",
        provider_id: "kitchen-maple",
        owner: "isolated_cook",
        uses: ["autonomous_coding"],
        mechanism: "api_key",
        created_at: 1000,
        updated_at: 1002,
        expires_at: 1900,
        reason: `broker error ${opaqueCred}`,
      }));
      return;
    }
    res.writeHead(404);
    res.end("{}");
  });

  try {
    const env = { ORDER_UP_SERVER_API: opaqueSrv.baseUrl };
    const rejectedSubmit = await submitProviderOnboarding(
      { session_id: "onb_echo_400", api_key: opaqueCred },
      env,
    );
    assert.equal(rejectedSubmit.ok, false);
    assert.equal((rejectedSubmit.errorMessage ?? "").includes(opaqueCred), false);

    // Non-2xx onboarding status GET, secret-free retry submit, start, and cancel
    // MUST return fixed safe errors and never echo unprefixed opaque credentials.
    const rejectedRetry = await submitProviderOnboarding(
      { session_id: "onb_echo_retry_409", retry_verification: true },
      env,
    );
    assert.equal(rejectedRetry.ok, false);
    assert.equal((rejectedRetry.errorMessage ?? "").includes(opaqueCred), false);
    assert.match(rejectedRetry.errorMessage ?? "", /retry provider verification/i);

    const rejectedStatus = await getProviderOnboarding(
      { session_id: "onb_echo_status_500" },
      env,
    );
    assert.equal(rejectedStatus.ok, false);
    assert.equal((rejectedStatus.errorMessage ?? "").includes(opaqueCred), false);
    assert.equal(
      rejectedStatus.errorMessage,
      "order-up-server rejected onboarding status (HTTP 500).",
    );

    const rejectedStart = await startProviderOnboarding(
      { provider_id: "kitchen-maple", uses: ["autonomous_coding"], mechanism: "api_key" },
      env,
    );
    assert.equal(rejectedStart.ok, false);
    assert.equal((rejectedStart.errorMessage ?? "").includes(opaqueCred), false);

    const rejectedCancel = await cancelProviderOnboarding(
      { session_id: "onb_echo_cancel_500" },
      env,
    );
    assert.equal(rejectedCancel.ok, false);
    assert.equal((rejectedCancel.errorMessage ?? "").includes(opaqueCred), false);

    // Connection snapshots from providers snapshot, connections list, and targeted
    // verify MUST map failed `verification.message` to fixed category-based text.
    const snapRes = await readProvidersSnapshot({}, env);
    assert.equal(snapRes.reachable, true);
    assert.equal(snapRes.connections[0].verification.state, "failed");
    assert.equal(snapRes.connections[0].verification.message.includes(opaqueCred), false);
    assert.match(snapRes.connections[0].verification.message, /Credential saved.*proxy/i);

    const connsRes = await readProviderConnections({}, env);
    assert.equal(connsRes.reachable, true);
    assert.equal(connsRes.connections[0].verification.state, "failed");
    assert.equal(connsRes.connections[0].verification.message.includes(opaqueCred), false);
    assert.match(connsRes.connections[0].verification.message, /Coding verification failed.*expired/i);

    const verifyRes = await verifyProviderConnection({ provider_id: "kitchen-maple" }, env);
    assert.equal(verifyRes.ok, true);
    assert.equal(verifyRes.connection?.verification.state, "failed");
    assert.equal(verifyRes.connection?.verification.message.includes(opaqueCred), false);
    assert.match(verifyRes.connection?.verification.message ?? "", /Coding verification failed.*timed out/i);

    const directFailVerify = await submitProviderOnboarding(
      { session_id: "onb_echo_fail_verify", api_key: opaqueCred, verify_coding: true },
      env,
    );
    assert.equal(directFailVerify.ok, true);
    assert.equal(directFailVerify.session?.state, "credential_saved_failed_verify");
    assert.equal(directFailVerify.session?.failure.category, "proxy_outage");
    assert.equal(directFailVerify.session?.failure.message.includes(opaqueCred), false);

    const reconciledFailVerify = await getProviderOnboarding(
      { session_id: "onb_echo_fail_verify" },
      env,
    );
    assert.equal(reconciledFailVerify.ok, true);
    assert.equal(reconciledFailVerify.session?.state, "credential_saved_failed_verify");
    assert.equal(reconciledFailVerify.session?.failure.category, "auth_expired");
    assert.equal(reconciledFailVerify.session?.failure.message.includes(opaqueCred), false);

    const reconciledFailed = await getProviderOnboarding(
      { session_id: "onb_echo_failed" },
      env,
    );
    assert.equal(reconciledFailed.ok, true);
    assert.equal(reconciledFailed.session?.state, "failed");
    assert.equal(reconciledFailed.session?.reason.includes(opaqueCred), false);
  } finally {
    await opaqueSrv.close();
  }
});
