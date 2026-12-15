import assert from "node:assert/strict";
import http from "node:http";
import { register } from "node:module";
import test from "node:test";

register("./ts-resolve.mjs", import.meta.url);

const {
  findModelPerformance,
  formatElapsedMs,
  formatPctValue,
  formatTokenCount,
} = await import("../shared/ops-api.ts");
const {
  launchEvalRun,
  readConsolidationBrief,
  readEvalCatalog,
  readEvalRunDetail,
  readEvalRuns,
  readFastRuns,
  readLessons,
  readModelsPerformance,
  readProvidersSnapshot,
  readScheduleSnapshot,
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
