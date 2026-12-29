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
  cancelProviderOnboarding,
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

  const srv = await listen((req, res) => {
    const url = new URL(req.url ?? "/", "http://127.0.0.1");
    res.writeHead(200, { "content-type": "application/json" });
    if (url.pathname === "/api/v1/providers") {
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
  } finally {
    await srv.close();
  }
});
