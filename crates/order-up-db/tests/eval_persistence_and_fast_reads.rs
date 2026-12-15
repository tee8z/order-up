//! Integration tests for `0010_compatible_eval_runs` persistence, unified
//! model performance aggregation, fast bounded runs, and fast SQLite-only schedule snapshots (`LAB-143`).

use order_up_core::evals::{EvalKind, EvalRunStatus, RecordEvalRunRequest, RecordEvalTrialRequest};
use order_up_db::migrations::{execute, Action, Command};
use order_up_db::{persist_eval_run_to_sqlite_path, OrderUpReadDb, OrderUpWriteDb};
use serde_json::json;
use sqlx::{sqlite::SqliteConnectOptions, Connection, SqliteConnection};
use tempfile::TempDir;
use time::macros::datetime;
use tokio_util::sync::CancellationToken;

#[tokio::test]
async fn eval_runs_record_upsert_list_detail_and_cli_persist() {
    let tmp = TempDir::new().unwrap();
    let db_path = tmp.path().join("evals.sqlite3");

    let (wdb, writer) = OrderUpWriteDb::open(&db_path, 8, None).await.unwrap();
    let cancel = CancellationToken::new();
    let handle = tokio::spawn({
        let cancel = cancel.clone();
        async move { writer.run(cancel).await }
    });

    // 1. Insert running review_eval row.
    let initial = RecordEvalRunRequest {
        id: Some("eval-1".to_owned()),
        kind: EvalKind::ReviewEval,
        suite_slug: "reviewer-eval-v1".to_owned(),
        title: "codex/gpt-6.3-astra vs claude/claude-opus-5".to_owned(),
        status: EvalRunStatus::Running,
        trigger_source: "api".to_owned(),
        baseline_provider: Some("codex".to_owned()),
        baseline_model: Some("gpt-6.3-astra".to_owned()),
        challenger_provider: Some("claude".to_owned()),
        challenger_model: Some("claude-opus-5".to_owned()),
        target_id: None,
        repository: None,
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
        summary_json: json!({ "state": "running" }),
        error_message: None,
        created_at: Some("2026-12-13T10:00:00+00:00".to_owned()),
        finished_at: None,
        trials: Vec::new(),
    };
    let saved = wdb.record_eval_run(initial).await.unwrap();
    assert_eq!(saved.id, "eval-1");
    assert_eq!(saved.status, EvalRunStatus::Running);

    let rdb = wdb.read_handle();
    let (summary, list) = rdb.list_eval_runs(None, 20).await.unwrap();
    assert_eq!(summary.total_runs, 1);
    assert_eq!(summary.running_runs, 1);
    assert_eq!(summary.review_eval_runs, 1);
    assert_eq!(list.len(), 1);

    // 2. Upsert same run to completed with trials (and updated challenger model to verify upsert attribution).
    let completed = RecordEvalRunRequest {
        id: Some("eval-1".to_owned()),
        kind: EvalKind::ReviewEval,
        suite_slug: "reviewer-eval-v1".to_owned(),
        title: "codex/gpt-6.3-astra vs claude/claude-opus-5".to_owned(),
        status: EvalRunStatus::Completed,
        trigger_source: "api".to_owned(),
        baseline_provider: Some("codex".to_owned()),
        baseline_model: Some("gpt-6.3-astra".to_owned()),
        challenger_provider: Some("claude".to_owned()),
        challenger_model: Some("claude-opus-5-5".to_owned()),
        target_id: None,
        repository: None,
        repeats: 1,
        total_trials: 2,
        passed_trials: 1,
        failed_trials: 1,
        error_trials: 0,
        false_holds: 1,
        defects_passed: 0,
        blocker_misses: 0,
        total_elapsed_ms: 3_500,
        total_tokens: 0,
        summary_json: json!({ "baseline": { "false_holds": 1 }, "challenger": { "false_holds": 0 } }),
        error_message: None,
        created_at: Some("2026-12-13T10:00:00+00:00".to_owned()),
        finished_at: Some("2026-12-13T10:00:04+00:00".to_owned()),
        trials: vec![
            RecordEvalTrialRequest {
                id: None,
                case_id: "descriptive-parameter".to_owned(),
                profile_id: "baseline".to_owned(),
                provider: "codex".to_owned(),
                model: "gpt-6.3-astra".to_owned(),
                topology: None,
                repeat_index: 1,
                outcome: "false_hold".to_owned(),
                passed: false,
                false_hold: true,
                defect_passed: false,
                expected_location_missed: None,
                elapsed_ms: 2_000,
                input_tokens: 0,
                output_tokens: 0,
                total_tokens: 0,
                advisor_calls: 0,
                advisor_rescued: false,
                detail_json: json!({ "decision": "changes" }),
                created_at: Some("2026-12-13T10:00:02+00:00".to_owned()),
            },
            RecordEvalTrialRequest {
                id: None,
                case_id: "descriptive-parameter".to_owned(),
                profile_id: "challenger".to_owned(),
                provider: "claude".to_owned(),
                model: "claude-opus-5".to_owned(),
                topology: None,
                repeat_index: 1,
                outcome: "pass".to_owned(),
                passed: true,
                false_hold: false,
                defect_passed: false,
                expected_location_missed: None,
                elapsed_ms: 1_500,
                input_tokens: 0,
                output_tokens: 0,
                total_tokens: 0,
                advisor_calls: 0,
                advisor_rescued: false,
                detail_json: json!({ "decision": "pass" }),
                created_at: Some("2026-12-13T10:00:04+00:00".to_owned()),
            },
        ],
    };
    let updated = wdb.record_eval_run(completed).await.unwrap();
    assert_eq!(updated.status, EvalRunStatus::Completed);
    assert_eq!(updated.false_holds, 1);
    assert_eq!(
        updated.challenger_model.as_deref(),
        Some("claude-opus-5-5"),
        "upsert must update challenger attribution"
    );

    // 2b. Verify cancel_in_progress_eval_runs reconciles orphaned running rows.
    let orphan = RecordEvalRunRequest {
        id: Some("eval-orphan".to_owned()),
        kind: EvalKind::ReviewEval,
        suite_slug: "reviewer-eval-v1".to_owned(),
        title: "orphaned eval".to_owned(),
        status: EvalRunStatus::Running,
        trigger_source: "api".to_owned(),
        baseline_provider: Some("codex".to_owned()),
        baseline_model: Some("gpt-6.3-astra".to_owned()),
        challenger_provider: None,
        challenger_model: None,
        target_id: None,
        repository: None,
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
        summary_json: json!({}),
        error_message: None,
        created_at: Some("2026-12-13T10:05:00+00:00".to_owned()),
        finished_at: None,
        trials: Vec::new(),
    };
    wdb.record_eval_run(orphan).await.unwrap();
    let cancelled = wdb
        .cancel_in_progress_eval_runs("restarted".to_owned())
        .await
        .unwrap();
    assert_eq!(cancelled, 1);
    let orphan_after = rdb
        .eval_run_detail("eval-orphan")
        .await
        .unwrap()
        .expect("orphan row");
    assert_eq!(orphan_after.run.status, EvalRunStatus::Cancelled);
    assert_eq!(orphan_after.run.error_message.as_deref(), Some("restarted"));
    assert!(orphan_after.run.finished_at.is_some());

    let detail = rdb
        .eval_run_detail("eval-1")
        .await
        .unwrap()
        .expect("detail");
    assert_eq!(detail.run.total_trials, 2);
    assert_eq!(detail.trials.len(), 2);
    assert!(detail
        .trials
        .iter()
        .any(|t| t.profile_id == "baseline" && t.false_hold));
    assert!(detail
        .trials
        .iter()
        .any(|t| t.profile_id == "challenger" && t.passed));

    cancel.cancel();
    let _ = handle.await;

    // 3. Direct CLI SQLite persistence appends a benchmark run cleanly.
    let bench_req = RecordEvalRunRequest {
        id: Some("bench-1".to_owned()),
        kind: EvalKind::Benchmark,
        suite_slug: "order-up-core".to_owned(),
        title: "Order Up Core (1 profile × 1 task)".to_owned(),
        status: EvalRunStatus::Completed,
        trigger_source: "cli".to_owned(),
        baseline_provider: Some("claude".to_owned()),
        baseline_model: Some("claude-sonnet-5".to_owned()),
        challenger_provider: None,
        challenger_model: None,
        target_id: Some("order-up".to_owned()),
        repository: Some("example/order-up".to_owned()),
        repeats: 1,
        total_trials: 1,
        passed_trials: 1,
        failed_trials: 0,
        error_trials: 0,
        false_holds: 0,
        defects_passed: 0,
        blocker_misses: 0,
        total_elapsed_ms: 12_000,
        total_tokens: 4_500,
        summary_json: json!({ "pass_rate": 1.0 }),
        error_message: None,
        created_at: Some("2026-12-13T10:10:00+00:00".to_owned()),
        finished_at: Some("2026-12-13T10:10:12+00:00".to_owned()),
        trials: vec![RecordEvalTrialRequest {
            id: None,
            case_id: "gate-nix-wrapper-detection".to_owned(),
            profile_id: "claude-sonnet-codex-advisor".to_owned(),
            provider: "claude".to_owned(),
            model: "claude-sonnet-5".to_owned(),
            topology: Some("coder+advisor".to_owned()),
            repeat_index: 1,
            outcome: "passed".to_owned(),
            passed: true,
            false_hold: false,
            defect_passed: false,
            expected_location_missed: None,
            elapsed_ms: 12_000,
            input_tokens: 3_000,
            output_tokens: 1_500,
            total_tokens: 4_500,
            advisor_calls: 1,
            advisor_rescued: true,
            detail_json: json!({ "verified": true }),
            created_at: Some("2026-12-13T10:10:12+00:00".to_owned()),
        }],
    };
    let persisted = persist_eval_run_to_sqlite_path(&db_path, &bench_req)
        .await
        .unwrap();
    assert_eq!(persisted.id, "bench-1");
    assert_eq!(persisted.kind, EvalKind::Benchmark);

    let rdb2 = OrderUpReadDb::open(&db_path).await.unwrap();
    let (sum2, only_bench) = rdb2
        .list_eval_runs(Some(EvalKind::Benchmark), 10)
        .await
        .unwrap();
    assert_eq!(sum2.total_runs, 3);
    assert_eq!(sum2.review_eval_runs, 2);
    assert_eq!(sum2.benchmark_runs, 1);
    assert_eq!(only_bench.len(), 1);
    assert_eq!(only_bench[0].id, "bench-1");

    // 4. Multi-profile benchmark run sharing (claude, claude-sonnet-5) preserves both solo & advisor topologies.
    let multi_bench = RecordEvalRunRequest {
        id: Some("bench-multi".to_owned()),
        kind: EvalKind::Benchmark,
        suite_slug: "order-up-core".to_owned(),
        title: "Order Up Core (2 profiles × 1 task)".to_owned(),
        status: EvalRunStatus::Completed,
        trigger_source: "cli".to_owned(),
        baseline_provider: Some("claude".to_owned()),
        baseline_model: Some("claude-sonnet-5".to_owned()),
        challenger_provider: Some("claude".to_owned()),
        challenger_model: Some("claude-sonnet-5".to_owned()),
        target_id: Some("order-up".to_owned()),
        repository: Some("example/order-up".to_owned()),
        repeats: 1,
        total_trials: 2,
        passed_trials: 1,
        failed_trials: 1,
        error_trials: 0,
        false_holds: 0,
        defects_passed: 0,
        blocker_misses: 0,
        total_elapsed_ms: 20_000,
        total_tokens: 9_000,
        summary_json: json!({}),
        error_message: None,
        created_at: Some("2026-12-13T10:20:00+00:00".to_owned()),
        finished_at: Some("2026-12-13T10:20:20+00:00".to_owned()),
        trials: vec![
            RecordEvalTrialRequest {
                id: None,
                case_id: "gate-nix-wrapper-detection".to_owned(),
                profile_id: "claude-sonnet-v2".to_owned(),
                provider: "claude".to_owned(),
                model: "claude-sonnet-5".to_owned(),
                topology: Some("solo".to_owned()),
                repeat_index: 1,
                outcome: "failed_verification".to_owned(),
                passed: false,
                false_hold: false,
                defect_passed: false,
                expected_location_missed: None,
                elapsed_ms: 8_000,
                input_tokens: 2_000,
                output_tokens: 1_000,
                total_tokens: 3_000,
                advisor_calls: 0,
                advisor_rescued: false,
                detail_json: json!({}),
                created_at: Some("2026-12-13T10:20:08+00:00".to_owned()),
            },
            RecordEvalTrialRequest {
                id: None,
                case_id: "gate-nix-wrapper-detection".to_owned(),
                profile_id: "claude-sonnet-codex-advisor".to_owned(),
                provider: "claude".to_owned(),
                model: "claude-sonnet-5".to_owned(),
                topology: Some("coder+advisor".to_owned()),
                repeat_index: 1,
                outcome: "passed".to_owned(),
                passed: true,
                false_hold: false,
                defect_passed: false,
                expected_location_missed: None,
                elapsed_ms: 12_000,
                input_tokens: 4_000,
                output_tokens: 2_000,
                total_tokens: 6_000,
                advisor_calls: 1,
                advisor_rescued: true,
                detail_json: json!({}),
                created_at: Some("2026-12-13T10:20:20+00:00".to_owned()),
            },
        ],
    };
    persist_eval_run_to_sqlite_path(&db_path, &multi_bench)
        .await
        .unwrap();
    let perf = rdb2
        .model_performance_from_db(14, datetime!(2026-12-13 12:00:00 UTC))
        .await
        .unwrap();
    let sonnet = perf
        .models
        .get(&("claude".to_owned(), "claude-sonnet-5".to_owned()))
        .expect("sonnet row");
    assert_eq!(sonnet.benchmark_profiles.len(), 2);
    assert!(sonnet
        .benchmark_profiles
        .iter()
        .any(|p| p.profile_id == "claude-sonnet-v2" && p.topology.as_deref() == Some("solo")));
    assert!(sonnet
        .benchmark_profiles
        .iter()
        .any(|p| p.profile_id == "claude-sonnet-codex-advisor"
            && p.topology.as_deref() == Some("coder+advisor")
            && p.advisor_rescued == 1));

    // Missing DB path fails clearly.
    let err = persist_eval_run_to_sqlite_path(&tmp.path().join("missing.sqlite3"), &bench_req)
        .await
        .unwrap_err();
    assert!(err.to_string().contains("does not exist"));
}

#[tokio::test]
async fn model_performance_recent_runs_and_schedule_snapshot_fast() {
    let tmp = TempDir::new().unwrap();
    let db_path = tmp.path().join("fast.sqlite3");

    execute(Command {
        action: Action::Up,
        path: db_path.clone(),
        target: None,
        create: true,
        allow_data_loss: false,
        backup: None,
    })
    .await
    .unwrap();

    let mut conn = SqliteConnection::connect_with(
        &SqliteConnectOptions::new()
            .filename(&db_path)
            .foreign_keys(true),
    )
    .await
    .unwrap();

    let now = datetime!(2026-12-13 12:00:00 UTC);
    let hb = now.unix_timestamp() as f64 - 10.0;

    sqlx::query("INSERT INTO settings (key, value) VALUES ('heartbeat', ?)")
        .bind(hb.to_string())
        .execute(&mut conn)
        .await
        .unwrap();
    sqlx::query(
        "INSERT INTO settings (key, value) VALUES ('schedule', '{\"enabled\":true,\"hour\":9,\"minute\":30,\"last\":\"2026-12-12\"}')",
    )
    .execute(&mut conn)
    .await
    .unwrap();

    // Seed two runs: one active (coding), one verified/done with advisor rescue + lesson,
    // plus one skill-consolidate run.
    sqlx::query(
        "INSERT INTO runs (id, issue_id, identifier, title, instructions, fingerprint, stage, attempt, created, updated, target_id, task_spec)
         VALUES
         ('run-active', 10, 'LAB-10', 'Active feature', 'build', 'fp-a', 'coding', 1, '2026-12-13T11:50:00+00:00', '2026-12-13T11:55:00+00:00', 'order-up', NULL),
         ('run-done', 11, 'LAB-11', 'Rescued fix', 'fix', 'fp-d', 'done', 1, '2026-12-13T10:00:00+00:00', '2026-12-13T11:00:00+00:00', 'order-up', NULL),
         ('run-sc', 0, 'skill-consolidate-1', 'Consolidate lessons', 'consolidate', 'fp-sc', 'pr_open', 1, '2026-12-13T09:00:00+00:00', '2026-12-13T09:30:00+00:00', 'order-up', '{\"kind\":\"skill-consolidate\"}')",
    )
    .execute(&mut conn)
    .await
    .unwrap();

    sqlx::query(
        "INSERT INTO coding_sessions (run_id, attempt, session, base, bundle, provider, model, preferences, deadline, coder_family)
         VALUES
         ('run-done', 1, 's1', 'main', '/tmp/b', 'factory-claude', 'claude-opus-5', '{}', 1900000000.0, 'anthropic'),
         ('run-active', 1, 's2', 'main', '/tmp/b2', 'factory-claude', 'claude-opus-5', '{}', 1900000000.0, 'anthropic')",
    )
    .execute(&mut conn)
    .await
    .unwrap();

    sqlx::query(
        "INSERT INTO rounds (run_id, attempt, round, kind, outcome, reviewer_provider, detail)
         VALUES
         ('run-done', 1, 1, 'review', 'pass', 'factory-codex', '{\"reviewer\":{\"provider\":\"factory-codex\",\"model\":\"gpt-6.3-astra\"}}'),
         ('run-active', 1, 1, 'review', 'escalate', 'factory-codex', '{\"reviewer\":{\"provider\":\"factory-codex\",\"model\":\"gpt-6.3-astra\"}}'),
         ('run-done', 1, 1, 'advisor', 'advised', 'factory-codex', '{\"checkpoint\":\"repeated_error\",\"advisor\":{\"provider\":\"factory-codex\",\"model\":\"gpt-6.3-astra\"}}'),
         ('run-done', 1, 1, 'recon', 'ok', 'factory-antigravity', '{\"recon\":{\"provider\":\"factory-antigravity\",\"model\":\"gemini-4-flash\"}}')",
    )
    .execute(&mut conn)
    .await
    .unwrap();

    sqlx::query(
        "INSERT INTO work_lessons (id, target_id, run_id, attempt, source_kind, explicitness, scope, rule_ref, repeat_violation, deterministic_check_candidate, summary, created_at)
         VALUES
         ('wl-1', 'order-up', 'run-done', 1, 'review_finding', 'observed', 'repo', 'AGENTS.md#fmt', 1, 1, 'Always run cargo fmt', '2026-12-13T11:00:00+00:00')",
    )
    .execute(&mut conn)
    .await
    .unwrap();
    conn.close().await.unwrap();

    let rdb = OrderUpReadDb::open(&db_path).await.unwrap();

    // Fast schedule snapshot (SQLite-only mode reports worker_ready = None rather than guessing)
    let sched = rdb.schedule_snapshot_fast(now).await.unwrap();
    assert!(sched.controller_live);
    assert_eq!(sched.worker_ready, None);
    assert_eq!(sched.schedule["enabled"], true);
    assert_eq!(sched.schedule["minute"], 30);
    assert_eq!(sched.skill_consolidate.unconsolidated_lessons, 1);
    assert_eq!(sched.skill_consolidate.repeat_violations, 1);
    assert_eq!(sched.skill_consolidate.deterministic_candidates, 1);
    assert_eq!(
        sched.skill_consolidate.latest_run_id.as_deref(),
        Some("run-sc")
    );

    // Fast bounded runs snapshot (active first!)
    let runs = rdb.recent_runs_fast(10, None, now).await.unwrap();
    assert_eq!(runs.total_runs, 3);
    assert_eq!(runs.active_runs, 2); // coding + pr_open
    assert!(runs.runs[0].active);
    let done_row = runs.runs.iter().find(|r| r.id == "run-done").unwrap();
    assert_eq!(done_row.coder_provider.as_deref(), Some("factory-claude"));
    assert_eq!(done_row.coder_model.as_deref(), Some("claude-opus-5"));
    assert_eq!(done_row.reviewer_provider.as_deref(), Some("factory-codex"));
    assert_eq!(done_row.reviewer_model.as_deref(), Some("gpt-6.3-astra"));
    assert_eq!(done_row.advisor_rounds, 1);
    assert_eq!(done_row.recon_rounds, 1);
    assert_eq!(done_row.lessons_count, 1);

    // Model performance aggregation
    let perf = rdb.model_performance_from_db(14, now).await.unwrap();
    assert_eq!(perf.advisor_summary.total_rounds, 1);
    assert_eq!(perf.advisor_summary.rescued_runs, 1);
    assert_eq!(perf.advisor_summary.rescue_rate_pct, Some(100.0));
    assert_eq!(perf.advisor_summary.by_checkpoint.len(), 1);
    assert_eq!(
        perf.advisor_summary.by_checkpoint[0].checkpoint,
        "repeated_error"
    );

    let claude = perf
        .models
        .get(&("factory-claude".to_owned(), "claude-opus-5".to_owned()))
        .expect("claude model row");
    assert_eq!(claude.coding_runs, 2);
    assert_eq!(claude.coding_verified, 1);

    let codex = perf
        .models
        .get(&("factory-codex".to_owned(), "gpt-6.3-astra".to_owned()))
        .expect("codex model row");
    assert_eq!(codex.review_rounds, 2);
    assert_eq!(codex.review_passed, 1);
    assert_eq!(codex.review_held, 1);
    assert_eq!(codex.review_pass_rate_pct, Some(50.0));
    assert_eq!(codex.advisor_rounds, 1);
    assert_eq!(codex.advisor_rescued_runs, 1);

    // Pre-migration graceful read (down to version 9 drops eval_runs)
    execute(Command {
        action: Action::Down,
        path: db_path.clone(),
        target: Some(9),
        create: false,
        allow_data_loss: false,
        backup: None,
    })
    .await
    .unwrap();
    let rdb_pre = OrderUpReadDb::open(&db_path).await.unwrap();
    let (sum_pre, list_pre) = rdb_pre.list_eval_runs(None, 10).await.unwrap();
    assert_eq!(sum_pre.total_runs, 0);
    assert!(list_pre.is_empty());
}
