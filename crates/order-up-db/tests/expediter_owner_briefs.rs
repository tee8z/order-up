//! Integration tests for accurate Workstream Expediter owner briefs layered on
//! the shared `evaluate_run_proposal_candidate` / `ExpediterTargetPolicy`
//! freshness & hold architecture:
//! 1. Unknown write outcome takes precedence over matching worker questions
//!    (including when outcome becomes unknown before sole-writer persistence).
//! 2. Sole-writer rechecks ALL planned proposals and ALL tracked runs (nudge ->
//!    question, cancellation, non-owner -> owner transitions, answered/replaced
//!    questions, healthy peer preservation, exact audit/counts/zero rejected cooldown).
//! 3. Live in-tx refresh of PR owner feedback, target policy, head/attempt, and
//!    exact fractional timestamps with zero recycled plan reasons.
//! 4. Strict exact validation of `run_questions.status` and `run_worker_sessions`
//!    `role`/`status` including malformed textual values at both read & write boundaries.
//! 5. Neutral legacy reasons & no historical reply advice surfaced as current
//!    across status/digest/handoff, plus both synthetic cases.

use std::collections::BTreeMap;

use order_up_core::config::ProjectRegistry;
use order_up_core::expediter::{
    build_thread_digest, build_thread_handoff, evaluate_expediter_sweep,
    render_expediter_proposal_detail, ActionablePendingQuestion, DriveStateCounts,
    ExpediterActionKind, ExpediterConfig, ExpediterProposal, ExpediterState, ExpediterSweepPlan,
    ExpediterTargetPolicy, OwnerBriefEvidence, OwnerBriefKind, PendingQuestionEvidence,
    ThreadDriveState, TrackedRunDrive, WORKSTREAM_EXPEDITER_SETTING_KEY,
};
use order_up_core::parse_strict_rfc3339_utc;
use order_up_db::{
    ExpediterSweepOutcome, OrderUpWriteDb, RecordExpediterSweepInput, RecordExpediterSweepRequest,
};
use serde_json::json;
use sqlx::sqlite::SqliteConnectOptions;
use sqlx::{ConnectOptions, Executor, Row};
use tempfile::TempDir;
use tokio_util::sync::CancellationToken;

struct RunSeed<'a> {
    run_id: &'a str,
    issue_id: i64,
    identifier: &'a str,
    stage: &'a str,
    attempt: i64,
    agent_id: Option<&'a str>,
    summary: &'a str,
    updated_rfc3339: &'a str,
}

async fn open_raw_conn(path: &std::path::Path) -> sqlx::SqliteConnection {
    SqliteConnectOptions::new()
        .filename(path)
        .connect()
        .await
        .expect("connect sqlite")
}

async fn insert_run_raw(conn: &mut sqlx::SqliteConnection, seed: &RunSeed<'_>) {
    sqlx::query(
        "INSERT INTO runs (
            id, issue_id, identifier, title, instructions, fingerprint,
            stage, attempt, created, updated, agent_id, summary, target_id
         ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'demo')",
    )
    .bind(seed.run_id)
    .bind(seed.issue_id)
    .bind(seed.identifier)
    .bind(format!("Title {}", seed.identifier))
    .bind("Synthetic test instructions")
    .bind(format!("fp-{}", seed.run_id))
    .bind(seed.stage)
    .bind(seed.attempt)
    .bind(seed.updated_rfc3339)
    .bind(seed.updated_rfc3339)
    .bind(seed.agent_id)
    .bind(seed.summary)
    .execute(&mut *conn)
    .await
    .expect("insert run");
}

#[allow(clippy::too_many_arguments)]
async fn insert_question_raw(
    conn: &mut sqlx::SqliteConnection,
    question_id: &str,
    run_id: &str,
    attempt: i64,
    worker_agent_id: Option<&str>,
    prompt: &str,
    status: &str,
    stamp: &str,
) {
    sqlx::query(
        "INSERT INTO run_questions (
            question_id, run_id, attempt, worker_agent_id, prompt, status, created, updated
         ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
    )
    .bind(question_id)
    .bind(run_id)
    .bind(attempt)
    .bind(worker_agent_id)
    .bind(prompt)
    .bind(status)
    .bind(stamp)
    .bind(stamp)
    .execute(&mut *conn)
    .await
    .expect("insert run_question");
}

async fn insert_worker_session_raw(
    conn: &mut sqlx::SqliteConnection,
    run_id: &str,
    attempt: i64,
    session_uuid: &str,
    agent_id: Option<&str>,
    status: &str,
    started: &str,
) {
    sqlx::query(
        "INSERT INTO run_worker_sessions (
            run_id, attempt, role, session_uuid, agent_id, provider, model, status, started
         ) VALUES (?, ?, 'implement', ?, ?, 'codex', 'test-model', ?, ?)",
    )
    .bind(run_id)
    .bind(attempt)
    .bind(session_uuid)
    .bind(agent_id)
    .bind(status)
    .bind(started)
    .execute(&mut *conn)
    .await
    .expect("insert run_worker_session");
}

fn demo_registry(auto_revise_on_owner_changes: bool, max_auto_revisions: u32) -> ProjectRegistry {
    let toml = format!(
        r#"
version = 2
[targets.demo]
name = "Demo"
repository = "example/demo"
branch = "main"
project = "DEMO"
deployment = "None"

[targets.demo.pr_advance]
auto_revise_on_owner_changes = {auto_revise_on_owner_changes}
max_auto_revisions_per_pr = {max_auto_revisions}
"#
    );
    ProjectRegistry::from_toml_str(&toml).expect("valid demo registry")
}

async fn close_writer(writer: sole_writer::Writer) {
    let shutdown = CancellationToken::new();
    shutdown.cancel();
    writer.run(shutdown).await.expect("writer shutdown");
}

#[tokio::test]
async fn unknown_write_outcome_preserved_and_takes_precedence_over_matching_question() {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("owner_brief_unknown_write.sqlite3");
    let (db, writer) = OrderUpWriteDb::open(&db_path, 16, None).await.unwrap();
    let mut raw = open_raw_conn(&db_path).await;

    let updated_stamp = "2026-12-30T08:33:54Z";
    let now = parse_strict_rfc3339_utc("2026-12-30T21:55:00Z").unwrap();
    let now_unix = now.unix_timestamp();

    // 1. Synthetic Case 1: `needs_you` attempt 1, unknown write outcome, no worker/head/PR URL,
    //    explicit empty `run_questions`.
    insert_run_raw(
        &mut raw,
        &RunSeed {
            run_id: "run-unknown-case1",
            issue_id: -101,
            identifier: "SYN-101",
            stage: "needs_you",
            attempt: 1,
            agent_id: None,
            summary: "write outcome unknown during review handoff; preserve for reconciliation",
            updated_rfc3339: updated_stamp,
        },
    )
    .await;

    // 2. Unknown write outcome WITH a matching active pending question at planning time:
    //    unknown write MUST take precedence (reconcile only, no reply/nudge/replay).
    insert_run_raw(
        &mut raw,
        &RunSeed {
            run_id: "run-unknown-with-q",
            issue_id: -102,
            identifier: "SYN-102",
            stage: "needs_you",
            attempt: 2,
            agent_id: Some("worker-u2"),
            summary: "write outcome unknown after push; reconcile before touching worker",
            updated_rfc3339: updated_stamp,
        },
    )
    .await;
    insert_worker_session_raw(
        &mut raw,
        "run-unknown-with-q",
        2,
        "sess-u2",
        Some("worker-u2"),
        "needs_input",
        updated_stamp,
    )
    .await;
    insert_question_raw(
        &mut raw,
        "q-u2",
        "run-unknown-with-q",
        2,
        Some("worker-u2"),
        "Should we continue?",
        "pending",
        updated_stamp,
    )
    .await;

    // 3. Matching pending question at planning time whose outcome becomes unknown
    //    BEFORE sole-writer persistence: writer MUST reject stale question brief with
    //    zero cooldown and refresh `tracked_runs` to `UnknownWriteOutcome`.
    insert_run_raw(
        &mut raw,
        &RunSeed {
            run_id: "run-q-becomes-unknown",
            issue_id: -103,
            identifier: "SYN-103",
            stage: "needs_you",
            attempt: 1,
            agent_id: Some("worker-u3"),
            summary: "Should we proceed with schema change?",
            updated_rfc3339: updated_stamp,
        },
    )
    .await;
    insert_worker_session_raw(
        &mut raw,
        "run-q-becomes-unknown",
        1,
        "sess-u3",
        Some("worker-u3"),
        "needs_input",
        updated_stamp,
    )
    .await;
    insert_question_raw(
        &mut raw,
        "q-u3",
        "run-q-becomes-unknown",
        1,
        Some("worker-u3"),
        "Should we proceed with schema change?",
        "pending",
        updated_stamp,
    )
    .await;

    let reg = demo_registry(true, 2);
    let policies = ExpediterTargetPolicy::map_from_registry(&reg);
    let cfg = ExpediterConfig::default();

    let inputs = db
        .read_handle()
        .collect_expediter_inputs(&reg)
        .await
        .unwrap();
    let plan = evaluate_expediter_sweep(&inputs.run_inputs, &BTreeMap::new(), &cfg, false, now);
    assert_eq!(plan.proposals.len(), 3);
    let planned_u3 = plan
        .proposals
        .iter()
        .find(|p| p.run_id == "run-q-becomes-unknown")
        .unwrap();
    assert!(matches!(
        planned_u3.owner_brief.as_ref().unwrap().kind,
        OwnerBriefKind::PendingWorkerQuestion(_)
    ));

    // Mutate `run-q-becomes-unknown` to an unknown write outcome BEFORE persistence
    // (leaving `q-u3` still `pending` in `run_questions`).
    sqlx::query(
        "UPDATE runs SET summary = 'write outcome unknown during delivery; reconcile' WHERE id = 'run-q-becomes-unknown'",
    )
    .execute(&mut raw)
    .await
    .unwrap();

    let req = RecordExpediterSweepRequest::try_new_at_nanos(
        RecordExpediterSweepInput {
            observed_thread: None,
            config: cfg.clone(),
            plan,
            terminal_runs_count: inputs.terminal_runs_count,
            now_unix,
            target_policies: policies.clone(),
            pass_heads: Default::default(),
        },
        now.unix_timestamp_nanos(),
    )
    .unwrap();
    let ExpediterSweepOutcome::Recorded(rec) = db.record_expediter_sweep(req).await.unwrap() else {
        panic!("expected Recorded");
    };

    // Only SYN-101 and SYN-102 were accepted; stale SYN-103 question brief was rejected with 0 cooldown.
    assert_eq!(rec.new_proposals.len(), 2);
    assert!(rec
        .new_proposals
        .iter()
        .all(|p| p.run_id != "run-q-becomes-unknown"));
    assert_eq!(rec.state.recent_proposals.len(), 2);
    assert_eq!(rec.state.cooldowns.len(), 2);

    // Every tracked run (including refreshed SYN-103) is `UnknownWriteOutcome`, NEVER `PendingWorkerQuestion`.
    assert_eq!(rec.state.drive_counts.needs_owner, 3);
    for run in &rec.state.tracked_runs {
        let brief = run.owner_brief.as_ref().expect("owner brief");
        assert!(
            matches!(brief.kind, OwnerBriefKind::UnknownWriteOutcome { .. }),
            "{} must be UnknownWriteOutcome, got {:?}",
            run.run_id,
            brief.kind
        );
    }

    let digest = build_thread_digest(&rec.state, &rec.new_proposals, now_unix);
    let handoff = build_thread_handoff(&rec.state, None, &rec.new_proposals, now_unix);
    for surface in [&digest, &handoff] {
        assert!(!surface.contains("owner reply eligible"));
        assert!(surface.contains("unknown write outcome preserved for reconciliation"));
        assert!(surface.contains("do not reply, nudge, or replay"));
    }
    // Handoff tracked-runs section must already show SYN-103 as unknown write outcome.
    let syn103_line = handoff.lines().find(|l| l.contains("SYN-103")).unwrap();
    assert!(syn103_line.contains("unknown write outcome preserved for reconciliation"));
    assert!(!syn103_line.contains("owner reply eligible"));

    // Next sweep emits SYN-103 as `UnknownWriteOutcome` (not blocked by rejected cooldown).
    let inputs_2 = db
        .read_handle()
        .collect_expediter_inputs(&reg)
        .await
        .unwrap();
    let prev_2 =
        ExpediterState::try_parse_str(inputs_2.existing_state_raw_text.as_deref(), Some(&cfg))
            .unwrap();
    let plan_2 = evaluate_expediter_sweep(
        &inputs_2.run_inputs,
        &prev_2.cooldowns,
        &cfg,
        false,
        now + time::Duration::seconds(60),
    );
    assert_eq!(plan_2.proposals.len(), 1);
    assert_eq!(plan_2.proposals[0].run_id, "run-q-becomes-unknown");
    assert!(matches!(
        plan_2.proposals[0].owner_brief.as_ref().unwrap().kind,
        OwnerBriefKind::UnknownWriteOutcome { .. }
    ));

    // Verify SYN-101 row remains untouched in SQLite for reconciliation.
    let row = sqlx::query(
        "SELECT stage, attempt, agent_id, head, pr_url, summary, updated FROM runs WHERE id = 'run-unknown-case1'",
    )
    .fetch_one(&mut raw)
    .await
    .unwrap();
    assert_eq!(row.get::<String, _>("stage"), "needs_you");
    assert_eq!(row.get::<i64, _>("attempt"), 1);
    assert_eq!(row.get::<Option<String>, _>("agent_id"), None);
    assert_eq!(row.get::<Option<String>, _>("head"), None);
    assert_eq!(row.get::<Option<String>, _>("pr_url"), None);
    assert_eq!(row.get::<String, _>("updated"), updated_stamp);

    close_writer(writer).await;
}

#[tokio::test]
async fn synthetic_review_finding_distinguishes_unavailable_vs_explicit_none() {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("owner_brief_case2.sqlite3");
    let (db, writer) = OrderUpWriteDb::open(&db_path, 16, None).await.unwrap();
    let mut raw = open_raw_conn(&db_path).await;

    let stamp = "2026-12-31T14:20:00Z";
    let now = parse_strict_rfc3339_utc("2026-12-31T14:50:00Z").unwrap();
    let now_unix = now.unix_timestamp();

    insert_run_raw(
        &mut raw,
        &RunSeed {
            run_id: "run-review-case2",
            issue_id: -201,
            identifier: "SYN-201",
            stage: "publication_attention",
            attempt: 3,
            agent_id: Some("worker-rev-3"),
            summary: "Independent review requested changes.",
            updated_rfc3339: stamp,
        },
    )
    .await;
    // Companion stopped `needs_you` run with only a review finding (no pending question,
    // no unknown write outcome) MUST stay `Parked` and never inflate `needs_owner`.
    insert_run_raw(
        &mut raw,
        &RunSeed {
            run_id: "run-stopped-review",
            issue_id: -202,
            identifier: "SYN-202",
            stage: "needs_you",
            attempt: 2,
            agent_id: Some("worker-rev-stop"),
            summary: "Independent review requested changes.",
            updated_rfc3339: stamp,
        },
    )
    .await;
    insert_worker_session_raw(
        &mut raw,
        "run-review-case2",
        3,
        "sess-rev-3",
        Some("worker-rev-3"),
        "completed",
        stamp,
    )
    .await;
    let detail_json = json!({
        "verdict": {
            "verdict": "changes",
            "findings": [{
                "severity": "major",
                "file": "src/service.rs",
                "line": 88,
                "summary": "unchecked error branch drops retry state"
            }]
        }
    })
    .to_string();
    sqlx::query(
        "INSERT INTO rounds (run_id, attempt, round, kind, outcome, detail)
         VALUES ('run-review-case2', 3, 1, 'review', 'changes', ?),
                ('run-stopped-review', 2, 1, 'review', 'changes', ?)",
    )
    .bind(&detail_json)
    .bind(&detail_json)
    .execute(&mut raw)
    .await
    .unwrap();

    let reg = demo_registry(true, 2);
    let policies = ExpediterTargetPolicy::map_from_registry(&reg);
    let cfg = ExpediterConfig::default();

    // Explicit `None` when `run_questions` schema exists and has 0 rows.
    let inputs_none = db
        .read_handle()
        .collect_expediter_inputs(&reg)
        .await
        .unwrap();
    let case2_input = inputs_none
        .run_inputs
        .iter()
        .find(|r| r.run_id == "run-review-case2")
        .unwrap();
    assert_eq!(case2_input.question_evidence, PendingQuestionEvidence::None);
    let plan_none =
        evaluate_expediter_sweep(&inputs_none.run_inputs, &BTreeMap::new(), &cfg, false, now);
    assert_eq!(plan_none.drive_counts.needs_owner, 1);
    assert_eq!(plan_none.drive_counts.parked, 1);
    assert_eq!(plan_none.proposals.len(), 1);
    assert_eq!(plan_none.proposals[0].run_id, "run-review-case2");
    let mut state_none = ExpediterState::default();
    let accepted_none = state_none.apply_sweep(&plan_none, now_unix);
    for surface in [
        build_thread_digest(&state_none, &accepted_none, now_unix),
        build_thread_handoff(&state_none, None, &accepted_none, now_unix),
    ] {
        assert!(surface.contains("attempt 3"));
        assert!(surface.contains("worker worker-rev-3"));
        assert!(surface.contains("no pending worker question"));
        assert!(surface.contains("independent review finding (changes)"));
        assert!(surface.contains("src/service.rs:88"));
        assert!(!surface.contains("SYN-202"));
        assert!(!surface.contains("question evidence unavailable"));
        assert!(!surface.contains("owner reply eligible"));
    }

    // `Unavailable` when `run_questions` has corrupt BLOB prompt.
    sqlx::query(
        "INSERT INTO run_questions (question_id, run_id, attempt, worker_agent_id, prompt, status, created, updated)
         VALUES ('q-corrupt', 'run-review-case2', 3, 'worker-rev-3', X'deadbeef', 'pending', ?, ?)",
    )
    .bind(stamp)
    .bind(stamp)
    .execute(&mut raw)
    .await
    .unwrap();
    let inputs_corrupt = db
        .read_handle()
        .collect_expediter_inputs(&reg)
        .await
        .unwrap();
    let case2_corrupt = inputs_corrupt
        .run_inputs
        .iter()
        .find(|r| r.run_id == "run-review-case2")
        .unwrap();
    assert_eq!(
        case2_corrupt.question_evidence,
        PendingQuestionEvidence::Unavailable
    );
    let plan_unavail = evaluate_expediter_sweep(
        &inputs_corrupt.run_inputs,
        &BTreeMap::new(),
        &cfg,
        false,
        now,
    );
    let req_unavail = RecordExpediterSweepRequest::try_new_at_nanos(
        RecordExpediterSweepInput {
            observed_thread: None,
            config: cfg,
            plan: plan_unavail,
            terminal_runs_count: inputs_corrupt.terminal_runs_count,
            now_unix,
            target_policies: policies,
            pass_heads: Default::default(),
        },
        now.unix_timestamp_nanos(),
    )
    .unwrap();
    let ExpediterSweepOutcome::Recorded(rec_unavail) =
        db.record_expediter_sweep(req_unavail).await.unwrap()
    else {
        panic!("expected Recorded");
    };
    for surface in [
        build_thread_digest(&rec_unavail.state, &rec_unavail.new_proposals, now_unix),
        build_thread_handoff(
            &rec_unavail.state,
            None,
            &rec_unavail.new_proposals,
            now_unix,
        ),
    ] {
        assert!(surface.contains("question evidence unavailable"));
        assert!(surface.contains("independent review finding (changes)"));
        assert!(!surface.contains("no pending worker question"));
        assert!(!surface.contains("owner reply eligible"));
    }

    // `Unavailable` when `run_questions` table is absent (legacy replica).
    raw.execute("DELETE FROM run_questions").await.unwrap();
    raw.execute("DROP TABLE run_questions").await.unwrap();
    let inputs_missing_tbl = db
        .read_handle()
        .collect_expediter_inputs(&reg)
        .await
        .unwrap();
    let case2_missing = inputs_missing_tbl
        .run_inputs
        .iter()
        .find(|r| r.run_id == "run-review-case2")
        .unwrap();
    assert_eq!(
        case2_missing.question_evidence,
        PendingQuestionEvidence::Unavailable
    );

    // Later `pass` review round supersedes stale `changes` round.
    sqlx::query(
        "INSERT INTO rounds (run_id, attempt, round, kind, outcome, detail)
         VALUES ('run-review-case2', 3, 2, 'review', 'pass', '{}')",
    )
    .execute(&mut raw)
    .await
    .unwrap();
    let inputs_superseded = db
        .read_handle()
        .collect_expediter_inputs(&reg)
        .await
        .unwrap();
    let case2_sup = inputs_superseded
        .run_inputs
        .iter()
        .find(|r| r.run_id == "run-review-case2")
        .unwrap();
    assert_eq!(case2_sup.review_finding, None);

    close_writer(writer).await;
}

#[tokio::test]
async fn malformed_textual_question_and_session_statuses_fail_closed_at_read_and_write() {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("owner_brief_status_validation.sqlite3");
    let (db, writer) = OrderUpWriteDb::open(&db_path, 16, None).await.unwrap();
    let mut raw = open_raw_conn(&db_path).await;

    let stamp = "2026-12-31T10:00:00Z";
    let now = parse_strict_rfc3339_utc("2026-12-31T10:20:00Z").unwrap();
    let now_unix = now.unix_timestamp();

    let reg = demo_registry(true, 2);
    let policies = ExpediterTargetPolicy::map_from_registry(&reg);
    let cfg = ExpediterConfig::default();

    // Seed one clean matched pending question control.
    insert_run_raw(
        &mut raw,
        &RunSeed {
            run_id: "run-status-ctrl",
            issue_id: -301,
            identifier: "SYN-301",
            stage: "needs_you",
            attempt: 2,
            agent_id: Some("worker-s2"),
            summary: "Should we preserve compatibility?",
            updated_rfc3339: stamp,
        },
    )
    .await;
    insert_worker_session_raw(
        &mut raw,
        "run-status-ctrl",
        2,
        "sess-s2",
        Some("worker-s2"),
        "needs_input",
        stamp,
    )
    .await;
    insert_question_raw(
        &mut raw,
        "q-s2",
        "run-status-ctrl",
        2,
        Some("worker-s2"),
        "Should we preserve compatibility?",
        "pending",
        stamp,
    )
    .await;

    // Plan the valid control while clean.
    let clean_inputs = db
        .read_handle()
        .collect_expediter_inputs(&reg)
        .await
        .unwrap();
    assert!(matches!(
        clean_inputs.run_inputs[0].question_evidence,
        PendingQuestionEvidence::Actionable(_)
    ));
    let clean_plan =
        evaluate_expediter_sweep(&clean_inputs.run_inputs, &BTreeMap::new(), &cfg, false, now);
    assert_eq!(clean_plan.proposals.len(), 1);

    // 1. Malformed textual `run_questions.status` values MUST fail closed to `Unavailable`
    //    at BOTH `collect_expediter_inputs` AND `record_expediter_sweep` (rejecting stale plan
    //    with zero cooldown).
    for bad_q_status in ["PENDING", " pending ", "bogus", ""] {
        sqlx::query("UPDATE run_questions SET status = ? WHERE question_id = 'q-s2'")
            .bind(bad_q_status)
            .execute(&mut raw)
            .await
            .unwrap();
        let read_inputs = db
            .read_handle()
            .collect_expediter_inputs(&reg)
            .await
            .unwrap();
        assert_eq!(
            read_inputs.run_inputs[0].question_evidence,
            PendingQuestionEvidence::Unavailable,
            "malformed question status `{bad_q_status}` must yield Unavailable on read"
        );
        let req = RecordExpediterSweepRequest::try_new_at_nanos(
            RecordExpediterSweepInput {
                observed_thread: None,
                config: cfg.clone(),
                plan: clean_plan.clone(),
                terminal_runs_count: 0,
                now_unix,
                target_policies: policies.clone(),
                pass_heads: Default::default(),
            },
            now.unix_timestamp_nanos(),
        )
        .unwrap();
        let ExpediterSweepOutcome::Recorded(rec) = db.record_expediter_sweep(req).await.unwrap()
        else {
            panic!("expected Recorded");
        };
        assert!(
            rec.new_proposals.is_empty(),
            "writer must reject stale plan when question status is `{bad_q_status}`"
        );
        assert!(rec.state.cooldowns.is_empty());
        assert_eq!(rec.state.drive_counts.needs_owner, 0);
        assert_eq!(rec.state.drive_counts.parked, 1);
        assert_eq!(
            rec.state.tracked_runs[0].drive_state,
            ThreadDriveState::Parked
        );
        assert!(rec.state.tracked_runs[0].owner_brief.is_none());
        assert!(rec.state.tracked_runs[0]
            .reason
            .contains("question evidence unavailable"));
    }

    // Restore valid question status `'pending'`.
    raw.execute("UPDATE run_questions SET status = 'pending' WHERE question_id = 'q-s2'")
        .await
        .unwrap();

    // 2. Malformed textual `run_worker_sessions.status` values (wrong case, padded,
    //    unknown, empty) MUST fail closed to `Unavailable` at BOTH read and writer boundaries;
    //    explicit inactive statuses (`stopped`, `completed`) MUST downgrade to `MismatchedOrAmbiguous`.
    for bad_s_status in ["RUNNING", " needs_input ", "bogus", "", "errored"] {
        sqlx::query("UPDATE run_worker_sessions SET status = ? WHERE session_uuid = 'sess-s2'")
            .bind(bad_s_status)
            .execute(&mut raw)
            .await
            .unwrap();
        let read_inputs = db
            .read_handle()
            .collect_expediter_inputs(&reg)
            .await
            .unwrap();
        assert_eq!(
            read_inputs.run_inputs[0].question_evidence,
            PendingQuestionEvidence::Unavailable,
            "malformed session status `{bad_s_status}` must yield Unavailable on read"
        );
        let req = RecordExpediterSweepRequest::try_new_at_nanos(
            RecordExpediterSweepInput {
                observed_thread: None,
                config: cfg.clone(),
                plan: clean_plan.clone(),
                terminal_runs_count: 0,
                now_unix,
                target_policies: policies.clone(),
                pass_heads: Default::default(),
            },
            now.unix_timestamp_nanos(),
        )
        .unwrap();
        let ExpediterSweepOutcome::Recorded(rec) = db.record_expediter_sweep(req).await.unwrap()
        else {
            panic!("expected Recorded");
        };
        assert!(
            rec.new_proposals.is_empty(),
            "writer must reject stale plan when session status is `{bad_s_status}`"
        );
        assert!(rec.state.cooldowns.is_empty());
        assert_eq!(rec.state.drive_counts.needs_owner, 0);
        assert_eq!(rec.state.drive_counts.parked, 1);
        assert_eq!(
            rec.state.tracked_runs[0].drive_state,
            ThreadDriveState::Parked
        );
        assert!(rec.state.tracked_runs[0].owner_brief.is_none());
        assert!(rec.state.tracked_runs[0]
            .reason
            .contains("question evidence unavailable"));
    }

    for inactive_status in ["stopped", "completed", "closed"] {
        sqlx::query("UPDATE run_worker_sessions SET status = ? WHERE session_uuid = 'sess-s2'")
            .bind(inactive_status)
            .execute(&mut raw)
            .await
            .unwrap();
        let read_inputs = db
            .read_handle()
            .collect_expediter_inputs(&reg)
            .await
            .unwrap();
        assert!(
            matches!(
                read_inputs.run_inputs[0].question_evidence,
                PendingQuestionEvidence::MismatchedOrAmbiguous { .. }
            ),
            "inactive session status `{inactive_status}` must downgrade to MismatchedOrAmbiguous"
        );
    }

    // 3. Malformed textual `run_worker_sessions.role` (`IMPLEMENT` / ` implement `)
    //    must also fail closed to `Unavailable`.
    raw.execute("UPDATE run_worker_sessions SET status = 'needs_input', role = 'IMPLEMENT' WHERE session_uuid = 'sess-s2'")
        .await
        .unwrap();
    let bad_role_inputs = db
        .read_handle()
        .collect_expediter_inputs(&reg)
        .await
        .unwrap();
    assert_eq!(
        bad_role_inputs.run_inputs[0].question_evidence,
        PendingQuestionEvidence::Unavailable
    );

    // Restoring exact `'implement'` + `'needs_input'` accepts the clean plan.
    raw.execute("UPDATE run_worker_sessions SET role = 'implement', status = 'needs_input' WHERE session_uuid = 'sess-s2'")
        .await
        .unwrap();
    let req_ok = RecordExpediterSweepRequest::try_new_at_nanos(
        RecordExpediterSweepInput {
            observed_thread: None,
            config: cfg,
            plan: clean_plan,
            terminal_runs_count: 0,
            now_unix,
            target_policies: policies,
            pass_heads: Default::default(),
        },
        now.unix_timestamp_nanos(),
    )
    .unwrap();
    let ExpediterSweepOutcome::Recorded(rec_ok) = db.record_expediter_sweep(req_ok).await.unwrap()
    else {
        panic!("expected Recorded");
    };
    assert_eq!(rec_ok.new_proposals.len(), 1);

    close_writer(writer).await;
}

#[tokio::test]
async fn writer_rechecks_all_planned_and_tracked_runs_across_races_and_preserves_healthy_peer() {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("owner_brief_all_runs_races.sqlite3");
    let (db, writer) = OrderUpWriteDb::open(&db_path, 16, None).await.unwrap();
    let mut raw = open_raw_conn(&db_path).await;

    let stalled_stamp = "2026-12-31T09:00:00Z";
    let fresh_stamp = "2026-12-31T10:15:00Z";
    let now = parse_strict_rfc3339_utc("2026-12-31T10:20:00Z").unwrap();
    let now_unix = now.unix_timestamp();

    // 1. `run-nudge`: stalled in `coding` (`NudgeOrInspect` planned) -> transitions to
    //    `needs_you` with matched pending question BEFORE write (`nudge -> question` race).
    insert_run_raw(
        &mut raw,
        &RunSeed {
            run_id: "run-nudge",
            issue_id: -401,
            identifier: "RACE-1",
            stage: "coding",
            attempt: 1,
            agent_id: Some("worker-n1"),
            summary: "Working",
            updated_rfc3339: stalled_stamp,
        },
    )
    .await;

    // 2. `run-cancel`: stalled in `coding` (`NudgeOrInspect` planned) -> cancelled BEFORE write.
    insert_run_raw(
        &mut raw,
        &RunSeed {
            run_id: "run-cancel",
            issue_id: -402,
            identifier: "RACE-2",
            stage: "coding",
            attempt: 1,
            agent_id: Some("worker-c1"),
            summary: "Working",
            updated_rfc3339: stalled_stamp,
        },
    )
    .await;

    // 3. `run-owner-trans`: fresh `coding` (NO proposal, `Driving` tracked) -> transitions to
    //    `needs_you` with review finding BEFORE write (non-owner tracked run race).
    insert_run_raw(
        &mut raw,
        &RunSeed {
            run_id: "run-owner-trans",
            issue_id: -403,
            identifier: "RACE-3",
            stage: "coding",
            attempt: 1,
            agent_id: Some("worker-t1"),
            summary: "Coding fresh",
            updated_rfc3339: fresh_stamp,
        },
    )
    .await;

    // 4. `run-ans`: `needs_you` with matched pending question -> answered & resumed `coding` BEFORE write.
    insert_run_raw(
        &mut raw,
        &RunSeed {
            run_id: "run-ans",
            issue_id: -404,
            identifier: "RACE-4",
            stage: "needs_you",
            attempt: 1,
            agent_id: Some("worker-a1"),
            summary: "Option A or B?",
            updated_rfc3339: stalled_stamp,
        },
    )
    .await;
    insert_question_raw(
        &mut raw,
        "q-ans-1",
        "run-ans",
        1,
        Some("worker-a1"),
        "Option A or B?",
        "pending",
        stalled_stamp,
    )
    .await;

    // 5. `run-rep`: `needs_you` with `q-rep-1` -> superseded & replaced by `q-rep-2` BEFORE write.
    insert_run_raw(
        &mut raw,
        &RunSeed {
            run_id: "run-rep",
            issue_id: -405,
            identifier: "RACE-5",
            stage: "needs_you",
            attempt: 1,
            agent_id: Some("worker-r1"),
            summary: "First question?",
            updated_rfc3339: stalled_stamp,
        },
    )
    .await;
    insert_question_raw(
        &mut raw,
        "q-rep-1",
        "run-rep",
        1,
        Some("worker-r1"),
        "First question?",
        "pending",
        stalled_stamp,
    )
    .await;

    // 6. `run-healthy`: healthy peer with matched pending question `q-ok-1` (unchanged).
    insert_run_raw(
        &mut raw,
        &RunSeed {
            run_id: "run-healthy",
            issue_id: -406,
            identifier: "RACE-6",
            stage: "needs_you",
            attempt: 2,
            agent_id: Some("worker-h2"),
            summary: "Approve schema version?",
            updated_rfc3339: stalled_stamp,
        },
    )
    .await;
    insert_question_raw(
        &mut raw,
        "q-ok-1",
        "run-healthy",
        2,
        Some("worker-h2"),
        "Approve schema version?",
        "pending",
        stalled_stamp,
    )
    .await;

    let reg = demo_registry(true, 2);
    let policies = ExpediterTargetPolicy::map_from_registry(&reg);
    let cfg = ExpediterConfig::default();

    let inputs_1 = db
        .read_handle()
        .collect_expediter_inputs(&reg)
        .await
        .unwrap();
    let plan_1 = evaluate_expediter_sweep(&inputs_1.run_inputs, &BTreeMap::new(), &cfg, false, now);
    // 5 proposals planned (all except fresh `run-owner-trans`), 6 tracked runs.
    assert_eq!(plan_1.proposals.len(), 5);
    assert_eq!(plan_1.tracked_runs.len(), 6);

    // Concurrent races before sole-writer commit:
    // A. `run-nudge`: `coding` -> `needs_you` + pending question `q-n1`.
    raw.execute("UPDATE runs SET stage = 'needs_you', summary = 'Need approval on API?' WHERE id = 'run-nudge'")
        .await
        .unwrap();
    insert_question_raw(
        &mut raw,
        "q-n1",
        "run-nudge",
        1,
        Some("worker-n1"),
        "Need approval on API?",
        "pending",
        stalled_stamp,
    )
    .await;

    // B. `run-cancel`: cancelled.
    raw.execute("UPDATE runs SET cancel = 1, stage = 'cancelled' WHERE id = 'run-cancel'")
        .await
        .unwrap();

    // C. `run-owner-trans`: `coding` -> `publication_attention` with review finding.
    raw.execute("UPDATE runs SET stage = 'publication_attention', summary = 'Review changes requested' WHERE id = 'run-owner-trans'")
        .await
        .unwrap();
    sqlx::query(
        "INSERT INTO rounds (run_id, attempt, round, kind, outcome, detail)
         VALUES ('run-owner-trans', 1, 1, 'review', 'changes', ?)",
    )
    .bind(json!({"verdict": {"summary": "fix missing bounds check"}}).to_string())
    .execute(&mut raw)
    .await
    .unwrap();

    // D. `run-ans`: question answered & resumed `coding` with fresh timestamp.
    raw.execute("UPDATE run_questions SET status = 'answered' WHERE question_id = 'q-ans-1'")
        .await
        .unwrap();
    sqlx::query("UPDATE runs SET stage = 'coding', updated = ? WHERE id = 'run-ans'")
        .bind(fresh_stamp)
        .execute(&mut raw)
        .await
        .unwrap();

    // E. `run-rep`: `q-rep-1` superseded & replaced by `q-rep-2`.
    raw.execute("UPDATE run_questions SET status = 'superseded' WHERE question_id = 'q-rep-1'")
        .await
        .unwrap();
    insert_question_raw(
        &mut raw,
        "q-rep-2",
        "run-rep",
        1,
        Some("worker-r1"),
        "Replacement question?",
        "pending",
        stalled_stamp,
    )
    .await;

    let req_1 = RecordExpediterSweepRequest::try_new_at_nanos(
        RecordExpediterSweepInput {
            observed_thread: None,
            config: cfg.clone(),
            plan: plan_1,
            terminal_runs_count: inputs_1.terminal_runs_count,
            now_unix,
            target_policies: policies.clone(),
            pass_heads: Default::default(),
        },
        now.unix_timestamp_nanos(),
    )
    .unwrap();
    let ExpediterSweepOutcome::Recorded(rec_1) = db.record_expediter_sweep(req_1).await.unwrap()
    else {
        panic!("expected Recorded");
    };

    // Audit & cooldown assertions: ONLY healthy peer `run-healthy` was recorded!
    // Zero rejected proposals in `new_proposals`, `recent_proposals`, or `cooldowns`.
    assert_eq!(rec_1.new_proposals.len(), 1);
    assert_eq!(rec_1.new_proposals[0].run_id, "run-healthy");
    assert_eq!(rec_1.state.recent_proposals.len(), 1);
    assert_eq!(rec_1.state.recent_proposals[0].run_id, "run-healthy");
    assert_eq!(rec_1.state.cooldowns.len(), 1);
    assert!(rec_1
        .state
        .cooldowns
        .contains_key(&rec_1.new_proposals[0].fingerprint));

    // Exact live `drive_counts` and `tracked_runs` refreshed across ALL runs:
    assert_eq!(rec_1.state.drive_counts.driving, 1); // run-ans
    assert_eq!(rec_1.state.drive_counts.needs_owner, 4); // run-nudge, run-owner-trans, run-rep, run-healthy
    assert_eq!(rec_1.state.drive_counts.done, 1); // run-cancel
    assert_eq!(rec_1.state.tracked_runs.len(), 5);
    let tracked_by_id: BTreeMap<&str, &TrackedRunDrive> = rec_1
        .state
        .tracked_runs
        .iter()
        .map(|r| (r.run_id.as_str(), r))
        .collect();
    assert!(!tracked_by_id.contains_key("run-cancel"));
    assert_eq!(
        tracked_by_id["run-ans"].drive_state,
        ThreadDriveState::Driving
    );
    assert!(tracked_by_id["run-ans"].owner_brief.is_none());
    assert!(matches!(
        &tracked_by_id["run-nudge"].owner_brief.as_ref().unwrap().kind,
        OwnerBriefKind::PendingWorkerQuestion(q) if q.question_id == "q-n1"
    ));
    assert!(matches!(
        &tracked_by_id["run-owner-trans"]
            .owner_brief
            .as_ref()
            .unwrap()
            .kind,
        OwnerBriefKind::IndependentReviewFinding { .. }
    ));
    assert!(matches!(
        &tracked_by_id["run-rep"].owner_brief.as_ref().unwrap().kind,
        OwnerBriefKind::PendingWorkerQuestion(q) if q.question_id == "q-rep-2"
    ));

    // Handoff reflects live transitions with zero stale questions/cancelled runs.
    let handoff = build_thread_handoff(&rec_1.state, None, &rec_1.new_proposals, now_unix);
    assert!(!handoff.contains("RACE-2"));
    assert!(!handoff.contains("q-ans-1"));
    assert!(!handoff.contains("q-rep-1"));
    assert!(handoff.contains("q-n1"));
    assert!(handoff.contains("q-rep-2"));
    assert!(handoff.contains("fix missing bounds check"));

    // Immediate next sweep emits `run-nudge` (`q-n1`) and `run-rep` (`q-rep-2`) cleanly
    // (zero blocked cooldowns from earlier rejected proposals), while `run-healthy` stays
    // in cooldown!
    let now_2 = now + time::Duration::seconds(60);
    let inputs_2 = db
        .read_handle()
        .collect_expediter_inputs(&reg)
        .await
        .unwrap();
    let prev_2 =
        ExpediterState::try_parse_str(inputs_2.existing_state_raw_text.as_deref(), Some(&cfg))
            .unwrap();
    let plan_2 =
        evaluate_expediter_sweep(&inputs_2.run_inputs, &prev_2.cooldowns, &cfg, false, now_2);
    let prop_ids: Vec<&str> = plan_2.proposals.iter().map(|p| p.run_id.as_str()).collect();
    assert!(prop_ids.contains(&"run-nudge"));
    assert!(prop_ids.contains(&"run-rep"));
    assert!(!prop_ids.contains(&"run-healthy"));

    close_writer(writer).await;
}

#[tokio::test]
async fn writer_refreshes_pr_open_feedback_head_attempt_policy_and_timestamps_without_recycling_reason(
) {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("owner_brief_pr_open_refresh.sqlite3");
    let (db, writer) = OrderUpWriteDb::open(&db_path, 16, None).await.unwrap();
    let mut raw = open_raw_conn(&db_path).await;

    let head_a = "a".repeat(40);
    let head_b = "b".repeat(40);
    let pr_url = "https://github.com/example/demo/pull/701";
    let old_stamp = "2026-12-31T10:00:00.000Z";
    let obs_stamp = "2026-12-31T10:01:00.000Z";
    let now = parse_strict_rfc3339_utc("2026-12-31T10:05:00.200Z").unwrap();
    let now_unix = now.unix_timestamp();

    insert_run_raw(
        &mut raw,
        &RunSeed {
            run_id: "run-pr-owner",
            issue_id: -701,
            identifier: "PR-701",
            stage: "pr_open",
            attempt: 1,
            agent_id: None,
            summary: "PR #701 open",
            updated_rfc3339: old_stamp,
        },
    )
    .await;
    sqlx::query(
        "UPDATE runs SET pr_url = ?, published_head = ?, head = ? WHERE id = 'run-pr-owner'",
    )
    .bind(pr_url)
    .bind(&head_a)
    .bind(&head_a)
    .execute(&mut raw)
    .await
    .unwrap();
    let cr_reviews = json!([{
        "id": 9001,
        "state": "CHANGES_REQUESTED",
        "submitted_at": "2026-12-31T10:00:30.000Z"
    }])
    .to_string();
    sqlx::query(
        "INSERT INTO pr_owner_feedback (run_id, attempt, head, pr_url, owner, observed, reviews)
         VALUES ('run-pr-owner', 1, ?, ?, 'owner', ?, ?)",
    )
    .bind(&head_a)
    .bind(pr_url)
    .bind(obs_stamp)
    .bind(&cr_reviews)
    .execute(&mut raw)
    .await
    .unwrap();

    // Target opts out of auto-revise => `pr_open` with unhandled owner CHANGES_REQUESTED
    // classifies as `NeedsOwner` (`EmitActionBrief`).
    let reg_disabled = demo_registry(false, 2);
    let policies_disabled = ExpediterTargetPolicy::map_from_registry(&reg_disabled);
    let reg_enabled = demo_registry(true, 2);
    let policies_enabled = ExpediterTargetPolicy::map_from_registry(&reg_enabled);
    let cfg = ExpediterConfig::default();

    let inputs = db
        .read_handle()
        .collect_expediter_inputs(&reg_disabled)
        .await
        .unwrap();
    let plan = evaluate_expediter_sweep(&inputs.run_inputs, &BTreeMap::new(), &cfg, false, now);
    assert_eq!(plan.proposals.len(), 1);
    assert_eq!(
        plan.proposals[0].action,
        ExpediterActionKind::EmitActionBrief
    );
    assert_eq!(plan.proposals[0].drive_state, ThreadDriveState::NeedsOwner);

    // Case A: Review resolved (`APPROVED`) before write -> writer MUST reject (no recycled reason!),
    // consume 0 cooldown, and refresh `tracked_runs` + `drive_counts` to `WaitingExternal`.
    let approved_reviews = json!([{
        "id": 9002,
        "state": "APPROVED",
        "submitted_at": "2026-12-31T10:04:00.000Z"
    }])
    .to_string();
    sqlx::query("UPDATE pr_owner_feedback SET reviews = ? WHERE run_id = 'run-pr-owner'")
        .bind(&approved_reviews)
        .execute(&mut raw)
        .await
        .unwrap();
    let req_resolved = RecordExpediterSweepRequest::try_new_at_nanos(
        RecordExpediterSweepInput {
            observed_thread: None,
            config: cfg.clone(),
            plan: plan.clone(),
            terminal_runs_count: 0,
            now_unix,
            target_policies: policies_disabled.clone(),
            pass_heads: Default::default(),
        },
        now.unix_timestamp_nanos(),
    )
    .unwrap();
    let ExpediterSweepOutcome::Recorded(rec_resolved) =
        db.record_expediter_sweep(req_resolved).await.unwrap()
    else {
        panic!("expected Recorded");
    };
    assert!(rec_resolved.new_proposals.is_empty());
    assert!(rec_resolved.state.cooldowns.is_empty());
    assert_eq!(rec_resolved.state.drive_counts.needs_owner, 0);
    assert_eq!(rec_resolved.state.drive_counts.waiting_external, 1);
    assert_eq!(
        rec_resolved.state.tracked_runs[0].drive_state,
        ThreadDriveState::WaitingExternal
    );
    assert!(rec_resolved.state.tracked_runs[0].owner_brief.is_none());

    // Restore `CHANGES_REQUESTED` feedback.
    sqlx::query("UPDATE pr_owner_feedback SET reviews = ? WHERE run_id = 'run-pr-owner'")
        .bind(&cr_reviews)
        .execute(&mut raw)
        .await
        .unwrap();

    // Case B: PR head changed (`head_a` -> `head_b`) before write -> writer MUST reject.
    sqlx::query("UPDATE runs SET published_head = ?, head = ? WHERE id = 'run-pr-owner'")
        .bind(&head_b)
        .bind(&head_b)
        .execute(&mut raw)
        .await
        .unwrap();
    let req_head = RecordExpediterSweepRequest::try_new_at_nanos(
        RecordExpediterSweepInput {
            observed_thread: None,
            config: cfg.clone(),
            plan: plan.clone(),
            terminal_runs_count: 0,
            now_unix,
            target_policies: policies_disabled.clone(),
            pass_heads: Default::default(),
        },
        now.unix_timestamp_nanos(),
    )
    .unwrap();
    let ExpediterSweepOutcome::Recorded(rec_head) =
        db.record_expediter_sweep(req_head).await.unwrap()
    else {
        panic!("expected Recorded");
    };
    assert!(rec_head.new_proposals.is_empty());
    assert!(rec_head.state.cooldowns.is_empty());
    assert_eq!(
        rec_head.state.tracked_runs[0].drive_state,
        ThreadDriveState::WaitingExternal
    );

    // Restore `head_a`.
    sqlx::query("UPDATE runs SET published_head = ?, head = ? WHERE id = 'run-pr-owner'")
        .bind(&head_a)
        .bind(&head_a)
        .execute(&mut raw)
        .await
        .unwrap();

    // Case C: `runs.updated` newly refreshed sub-second inside `needs_owner_brief_secs`
    // (`10:00:00.500Z` vs `now = 10:05:00.200Z` => 299.7s < 300s) -> writer MUST reject.
    raw.execute("UPDATE runs SET updated = '2026-12-31T10:00:00.500Z' WHERE id = 'run-pr-owner'")
        .await
        .unwrap();
    let req_ts = RecordExpediterSweepRequest::try_new_at_nanos(
        RecordExpediterSweepInput {
            observed_thread: None,
            config: cfg.clone(),
            plan: plan.clone(),
            terminal_runs_count: 0,
            now_unix,
            target_policies: policies_disabled.clone(),
            pass_heads: Default::default(),
        },
        now.unix_timestamp_nanos(),
    )
    .unwrap();
    let ExpediterSweepOutcome::Recorded(rec_ts) = db.record_expediter_sweep(req_ts).await.unwrap()
    else {
        panic!("expected Recorded");
    };
    assert!(rec_ts.new_proposals.is_empty());
    assert!(rec_ts.state.cooldowns.is_empty());

    // Restore `old_stamp`.
    sqlx::query("UPDATE runs SET updated = ? WHERE id = 'run-pr-owner'")
        .bind(old_stamp)
        .execute(&mut raw)
        .await
        .unwrap();

    // Case D: Target policy flipped (`auto_revise_on_owner_changes: true`) -> writer MUST reject.
    let req_policy = RecordExpediterSweepRequest::try_new_at_nanos(
        RecordExpediterSweepInput {
            observed_thread: None,
            config: cfg.clone(),
            plan: plan.clone(),
            terminal_runs_count: 0,
            now_unix,
            target_policies: policies_enabled,
            pass_heads: Default::default(),
        },
        now.unix_timestamp_nanos(),
    )
    .unwrap();
    let ExpediterSweepOutcome::Recorded(rec_policy) =
        db.record_expediter_sweep(req_policy).await.unwrap()
    else {
        panic!("expected Recorded");
    };
    assert!(rec_policy.new_proposals.is_empty());
    assert!(rec_policy.state.cooldowns.is_empty());
    assert_eq!(
        rec_policy.state.tracked_runs[0].drive_state,
        ThreadDriveState::WaitingExternal
    );

    // Case E: `attempt` bumped (`1 -> 2`) -> writer MUST reject.
    raw.execute("UPDATE runs SET attempt = 2 WHERE id = 'run-pr-owner'")
        .await
        .unwrap();
    let req_att = RecordExpediterSweepRequest::try_new_at_nanos(
        RecordExpediterSweepInput {
            observed_thread: None,
            config: cfg.clone(),
            plan: plan.clone(),
            terminal_runs_count: 0,
            now_unix,
            target_policies: policies_disabled.clone(),
            pass_heads: Default::default(),
        },
        now.unix_timestamp_nanos(),
    )
    .unwrap();
    let ExpediterSweepOutcome::Recorded(rec_att) =
        db.record_expediter_sweep(req_att).await.unwrap()
    else {
        panic!("expected Recorded");
    };
    assert!(rec_att.new_proposals.is_empty());
    assert!(rec_att.state.cooldowns.is_empty());

    // Valid control: restoring `attempt = 1` with matching policy accepts cleanly.
    raw.execute("UPDATE runs SET attempt = 1 WHERE id = 'run-pr-owner'")
        .await
        .unwrap();
    let req_ok = RecordExpediterSweepRequest::try_new_at_nanos(
        RecordExpediterSweepInput {
            observed_thread: None,
            config: cfg,
            plan,
            terminal_runs_count: 0,
            now_unix,
            target_policies: policies_disabled,
            pass_heads: Default::default(),
        },
        now.unix_timestamp_nanos(),
    )
    .unwrap();
    let ExpediterSweepOutcome::Recorded(rec_ok) = db.record_expediter_sweep(req_ok).await.unwrap()
    else {
        panic!("expected Recorded");
    };
    assert_eq!(rec_ok.new_proposals.len(), 1);
    assert_eq!(rec_ok.state.drive_counts.needs_owner, 1);

    close_writer(writer).await;
}

#[tokio::test]
async fn execution_hold_writer_validation_and_neutral_legacy_ledger_restore() {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("owner_brief_hold_legacy.sqlite3");
    let (db, writer) = OrderUpWriteDb::open(&db_path, 16, None).await.unwrap();
    let mut raw = open_raw_conn(&db_path).await;

    let stamp = "2026-12-31T12:00:00Z";
    let now = parse_strict_rfc3339_utc("2026-12-31T12:20:00Z").unwrap();
    let now_unix = now.unix_timestamp();

    insert_run_raw(
        &mut raw,
        &RunSeed {
            run_id: "run-hold",
            issue_id: -501,
            identifier: "SYN-501",
            stage: "needs_you",
            attempt: 1,
            agent_id: Some("worker-hold"),
            summary: "Hold test question",
            updated_rfc3339: stamp,
        },
    )
    .await;
    insert_question_raw(
        &mut raw,
        "q-hold-1",
        "run-hold",
        1,
        Some("worker-hold"),
        "Can we proceed?",
        "pending",
        stamp,
    )
    .await;

    let reg = demo_registry(true, 2);
    let policies = ExpediterTargetPolicy::map_from_registry(&reg);
    let cfg = ExpediterConfig::default();

    // Plan while unheld, then enable `execution_hold` before sole-writer commit.
    let inputs = db
        .read_handle()
        .collect_expediter_inputs(&reg)
        .await
        .unwrap();
    let plan = evaluate_expediter_sweep(&inputs.run_inputs, &BTreeMap::new(), &cfg, false, now);
    assert_eq!(plan.proposals.len(), 1);
    db.set_setting("execution_hold".to_owned(), json!({ "enabled": true }))
        .await
        .unwrap();
    let req = RecordExpediterSweepRequest::try_new_at_nanos(
        RecordExpediterSweepInput {
            observed_thread: None,
            config: cfg.clone(),
            plan,
            terminal_runs_count: 0,
            now_unix,
            target_policies: policies.clone(),
            pass_heads: Default::default(),
        },
        now.unix_timestamp_nanos(),
    )
    .unwrap();
    let ExpediterSweepOutcome::Recorded(rec) = db.record_expediter_sweep(req).await.unwrap() else {
        panic!("expected Recorded");
    };
    assert!(rec.hold_active);
    assert!(rec.new_proposals.is_empty());
    assert!(rec.state.cooldowns.is_empty());

    // Writer admission rejects spoofed `owner_brief` invariants.
    let spoofed_brief = OwnerBriefEvidence {
        attempt: 1,
        assigned_worker: Some("worker-hold".to_owned()),
        tracked_head: None,
        question_evidence: PendingQuestionEvidence::Unavailable,
        kind: OwnerBriefKind::PendingWorkerQuestion(ActionablePendingQuestion {
            attempt: 1,
            question_id: "q-spoof".to_owned(),
            worker_agent_id: "worker-hold".to_owned(),
            prompt_excerpt: Some("spoofed".to_owned()),
        }),
    };
    assert!(
        RecordExpediterSweepRequest::try_new(RecordExpediterSweepInput {
            observed_thread: None,
            config: cfg.clone(),
            plan: ExpediterSweepPlan {
                drive_counts: DriveStateCounts::default(),
                tracked_runs: Vec::new(),
                proposals: vec![ExpediterProposal {
                    fingerprint: "fp-spoof".to_owned(),
                    run_id: "run-hold".to_owned(),
                    identifier: "SYN-501".to_owned(),
                    target_id: "demo".to_owned(),
                    pr_url: None,
                    drive_state: ThreadDriveState::NeedsOwner,
                    action: ExpediterActionKind::EmitActionBrief,
                    reason: "spoofed".to_owned(),
                    proposed_at: now_unix,
                    owner_brief: Some(spoofed_brief),
                }],
                active_ci_authorizations: BTreeMap::new(),
            },
            terminal_runs_count: 0,
            now_unix,
            target_policies: policies.clone(),
            pass_heads: Default::default(),
        })
        .is_err()
    );

    // Un-evidenced `EmitActionBrief` (`owner_brief: None`) is dropped fail-closed in-tx.
    db.set_setting("execution_hold".to_owned(), json!({ "enabled": false }))
        .await
        .unwrap();
    let unevidenced_req = RecordExpediterSweepRequest::try_new_at_nanos(
        RecordExpediterSweepInput {
            observed_thread: None,
            config: cfg,
            plan: ExpediterSweepPlan {
                drive_counts: DriveStateCounts::default(),
                tracked_runs: Vec::new(),
                proposals: vec![ExpediterProposal {
                    fingerprint: "fp-unevidenced".to_owned(),
                    run_id: "run-hold".to_owned(),
                    identifier: "SYN-501".to_owned(),
                    target_id: "demo".to_owned(),
                    pr_url: None,
                    drive_state: ThreadDriveState::NeedsOwner,
                    action: ExpediterActionKind::EmitActionBrief,
                    reason: "unbacked".to_owned(),
                    proposed_at: now_unix,
                    owner_brief: None,
                }],
                active_ci_authorizations: BTreeMap::new(),
            },
            terminal_runs_count: 0,
            now_unix,
            target_policies: policies,
            pass_heads: Default::default(),
        },
        now.unix_timestamp_nanos(),
    )
    .unwrap();
    let ExpediterSweepOutcome::Recorded(unev_rec) =
        db.record_expediter_sweep(unevidenced_req).await.unwrap()
    else {
        panic!("expected Recorded");
    };
    assert!(unev_rec.new_proposals.is_empty());
    assert!(unev_rec.state.cooldowns.is_empty());

    // Legacy stored ledger in SQLite carrying pre-structured `"requires owner decision or reply"`
    // text must be neutralized on `expediter_status_json`, Health helper, digest, and handoff.
    let legacy_json = json!({
        "config": ExpediterConfig::default(),
        "last_sweep_at": now_unix,
        "last_summary": "0 driving · 0 waiting · 1 needs owner · 0 parked (1 new shadow proposal(s))",
        "drive_counts": {"driving": 0, "waiting_external": 0, "needs_owner": 1, "done": 0, "parked": 0},
        "tracked_runs": [{
            "run_id": "run-hold",
            "identifier": "SYN-501",
            "target_id": "demo",
            "stage": "needs_you",
            "drive_state": "needs_owner",
            "reason": "stage needs_you requires owner decision or reply",
            "updated_at": now_unix,
            "pr_url": null
        }],
        "recent_proposals": [{
            "fingerprint": "fp-leg-1",
            "run_id": "run-hold",
            "identifier": "SYN-501",
            "target_id": "demo",
            "pr_url": null,
            "drive_state": "needs_owner",
            "action": "emit_action_brief",
            "reason": "SYN-501 owner brief: stage needs_you requires owner decision or reply",
            "proposed_at": now_unix
        }],
        "cooldowns": {},
        "thread": null
    });
    db.set_setting(WORKSTREAM_EXPEDITER_SETTING_KEY.to_owned(), legacy_json)
        .await
        .unwrap();
    let legacy_raw_before: String =
        sqlx::query_scalar("SELECT value FROM settings WHERE key = 'workstream_expediter'")
            .fetch_one(&mut raw)
            .await
            .unwrap();
    let status_val = db
        .read_handle()
        .expediter_status_json()
        .await
        .unwrap()
        .unwrap();
    let sched_val = db
        .read_handle()
        .schedule_snapshot_fast(now)
        .await
        .unwrap()
        .expediter
        .unwrap();
    let legacy_raw_after: String =
        sqlx::query_scalar("SELECT value FROM settings WHERE key = 'workstream_expediter'")
            .fetch_one(&mut raw)
            .await
            .unwrap();
    assert_eq!(
        legacy_raw_before, legacy_raw_after,
        "legacy status/schedule reads must not mutate SQLite"
    );
    for view in [&status_val, &sched_val] {
        let status_text = view.to_string();
        assert!(!status_text.contains("requires owner decision or reply"));
        assert!(!status_text.contains("owner reply eligible"));
        assert!(!status_text.contains("owner decision required"));
        assert!(status_text.contains("historical legacy owner-attention record"));
        assert!(status_text.contains("legacy owner-attention record"));
    }
    let restored = ExpediterState::try_parse(Some(&status_val), None).unwrap();
    for surface in [
        render_expediter_proposal_detail(&restored, &restored.recent_proposals[0], true),
        build_thread_digest(&restored, &restored.recent_proposals, now_unix),
        build_thread_handoff(&restored, None, &restored.recent_proposals, now_unix),
    ] {
        assert!(!surface.contains("requires owner decision or reply"));
        assert!(!surface.contains("owner reply eligible"));
        assert!(!surface.contains("owner decision required"));
        assert!(surface.contains("legacy owner-attention record"));
    }

    close_writer(writer).await;
}

#[tokio::test]
async fn mismatched_and_ambiguous_pending_questions_block_stall_nudge_in_planning_and_writer_then_recover(
) {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("owner_brief_nudge_mismatch_r6.sqlite3");
    let (db, writer) = OrderUpWriteDb::open(&db_path, 16, None).await.unwrap();
    let mut raw = open_raw_conn(&db_path).await;

    let reg = demo_registry(true, 3);
    let policies = ExpediterTargetPolicy::map_from_registry(&reg);
    let cfg = ExpediterConfig::default();
    let now = parse_strict_rfc3339_utc("2026-12-30T12:00:00Z").unwrap();
    let now_unix = now.unix_timestamp();
    let aged_ts = "2026-12-30T11:00:00Z";

    // Two aged coding runs: affected run (`run-nudge-mm`) + healthy peer (`run-nudge-peer`).
    insert_run_raw(
        &mut raw,
        &RunSeed {
            run_id: "run-nudge-mm",
            issue_id: 601,
            identifier: "SYN-601",
            stage: "coding",
            attempt: 1,
            agent_id: Some("worker-mm-1"),
            summary: "",
            updated_rfc3339: aged_ts,
        },
    )
    .await;
    insert_run_raw(
        &mut raw,
        &RunSeed {
            run_id: "run-nudge-peer",
            issue_id: 602,
            identifier: "SYN-602",
            stage: "coding",
            attempt: 1,
            agent_id: Some("worker-peer-1"),
            summary: "",
            updated_rfc3339: aged_ts,
        },
    )
    .await;

    // Baseline plan: both aged coding runs cleanly propose `NudgeOrInspect`.
    let base_inputs = db
        .read_handle()
        .collect_expediter_inputs(&reg)
        .await
        .unwrap();
    let base_plan =
        evaluate_expediter_sweep(&base_inputs.run_inputs, &BTreeMap::new(), &cfg, false, now);
    assert_eq!(base_plan.proposals.len(), 2);
    let fp_mm = base_plan
        .proposals
        .iter()
        .find(|p| p.run_id == "run-nudge-mm")
        .unwrap()
        .fingerprint
        .clone();
    let fp_peer = base_plan
        .proposals
        .iter()
        .find(|p| p.run_id == "run-nudge-peer")
        .unwrap()
        .fingerprint
        .clone();

    // Case 1: Current-attempt wrong-worker pending question arrives BEFORE persistence.
    insert_question_raw(
        &mut raw,
        "q-wrong-worker-1",
        "run-nudge-mm",
        1,
        Some("worker-other-9"),
        "Should we keep strict parsing?",
        "pending",
        "2026-12-30T11:55:00Z",
    )
    .await;

    // Planning must also block stall nudge when mismatched question is already present.
    let pre_plan_wrong_inputs = db
        .read_handle()
        .collect_expediter_inputs(&reg)
        .await
        .unwrap();
    let pre_plan_wrong = evaluate_expediter_sweep(
        &pre_plan_wrong_inputs.run_inputs,
        &BTreeMap::new(),
        &cfg,
        false,
        now,
    );
    assert_eq!(pre_plan_wrong.proposals.len(), 1);
    assert_eq!(pre_plan_wrong.proposals[0].run_id, "run-nudge-peer");

    // Sole writer must reject the stale `NudgeOrInspect` for `run-nudge-mm` with zero
    // stale proposal, zero cooldown, zero audit entry, while preserving healthy peer.
    let req_wrong = RecordExpediterSweepRequest::try_new_at_nanos(
        RecordExpediterSweepInput {
            observed_thread: None,
            config: cfg.clone(),
            plan: base_plan.clone(),
            terminal_runs_count: 0,
            now_unix,
            target_policies: policies.clone(),
            pass_heads: Default::default(),
        },
        now.unix_timestamp_nanos(),
    )
    .unwrap();
    let ExpediterSweepOutcome::Recorded(rec_wrong) =
        db.record_expediter_sweep(req_wrong).await.unwrap()
    else {
        panic!("expected Recorded");
    };
    assert_eq!(rec_wrong.new_proposals.len(), 1);
    assert_eq!(rec_wrong.new_proposals[0].run_id, "run-nudge-peer");
    assert_eq!(rec_wrong.state.recent_proposals.len(), 1);
    assert_eq!(rec_wrong.state.recent_proposals[0].run_id, "run-nudge-peer");
    assert!(!rec_wrong.state.cooldowns.contains_key(&fp_mm));
    assert!(rec_wrong.state.cooldowns.contains_key(&fp_peer));
    let tracked_mm = rec_wrong
        .state
        .tracked_runs
        .iter()
        .find(|r| r.run_id == "run-nudge-mm")
        .unwrap();
    assert_eq!(tracked_mm.drive_state, ThreadDriveState::Driving);
    assert!(tracked_mm.reason.contains("stall nudge withheld"));

    // Case 2: Ambiguous multiple current-attempt pending questions arrive BEFORE persistence.
    sqlx::query("DELETE FROM run_questions WHERE run_id = 'run-nudge-mm'")
        .execute(&mut raw)
        .await
        .unwrap();
    db.delete_setting(WORKSTREAM_EXPEDITER_SETTING_KEY.to_owned())
        .await
        .unwrap();
    insert_question_raw(
        &mut raw,
        "q-ambig-1",
        "run-nudge-mm",
        1,
        Some("worker-mm-1"),
        "First pending question?",
        "pending",
        "2026-12-30T11:55:00Z",
    )
    .await;
    insert_question_raw(
        &mut raw,
        "q-ambig-2",
        "run-nudge-mm",
        1,
        Some("worker-mm-1"),
        "Second pending question?",
        "pending",
        "2026-12-30T11:56:00Z",
    )
    .await;

    // Pre-planning blocks ambiguous pending question too.
    let pre_plan_ambig_inputs = db
        .read_handle()
        .collect_expediter_inputs(&reg)
        .await
        .unwrap();
    let pre_plan_ambig = evaluate_expediter_sweep(
        &pre_plan_ambig_inputs.run_inputs,
        &BTreeMap::new(),
        &cfg,
        false,
        now,
    );
    assert_eq!(pre_plan_ambig.proposals.len(), 1);
    assert_eq!(pre_plan_ambig.proposals[0].run_id, "run-nudge-peer");

    // Sole writer rejects stale `NudgeOrInspect` for `run-nudge-mm` and preserves healthy peer.
    let req_ambig = RecordExpediterSweepRequest::try_new_at_nanos(
        RecordExpediterSweepInput {
            observed_thread: None,
            config: cfg.clone(),
            plan: base_plan,
            terminal_runs_count: 0,
            now_unix,
            target_policies: policies.clone(),
            pass_heads: Default::default(),
        },
        now.unix_timestamp_nanos(),
    )
    .unwrap();
    let ExpediterSweepOutcome::Recorded(rec_ambig) =
        db.record_expediter_sweep(req_ambig).await.unwrap()
    else {
        panic!("expected Recorded");
    };
    assert_eq!(rec_ambig.new_proposals.len(), 1);
    assert_eq!(rec_ambig.new_proposals[0].run_id, "run-nudge-peer");
    assert_eq!(rec_ambig.state.recent_proposals.len(), 1);
    assert!(!rec_ambig.state.cooldowns.contains_key(&fp_mm));
    assert!(rec_ambig.state.cooldowns.contains_key(&fp_peer));

    // Case 3: Genuine clear/recovery control — resolve both ambiguous questions and confirm
    // `run-nudge-mm` immediately recovers `NudgeOrInspect` at the SAME timestamp (zero wasted
    // cooldown) while `run-nudge-peer` stays suppressed by its recorded cooldown.
    sqlx::query("UPDATE run_questions SET status = 'answered' WHERE run_id = 'run-nudge-mm'")
        .execute(&mut raw)
        .await
        .unwrap();
    let recovered_inputs = db
        .read_handle()
        .collect_expediter_inputs(&reg)
        .await
        .unwrap();
    let recovered_plan = evaluate_expediter_sweep(
        &recovered_inputs.run_inputs,
        &rec_ambig.state.cooldowns,
        &cfg,
        false,
        now,
    );
    assert_eq!(recovered_plan.proposals.len(), 1);
    assert_eq!(recovered_plan.proposals[0].run_id, "run-nudge-mm");
    assert_eq!(
        recovered_plan.proposals[0].action,
        ExpediterActionKind::NudgeOrInspect
    );
    let req_rec = RecordExpediterSweepRequest::try_new_at_nanos(
        RecordExpediterSweepInput {
            observed_thread: None,
            config: cfg,
            plan: recovered_plan,
            terminal_runs_count: 0,
            now_unix,
            target_policies: policies,
            pass_heads: Default::default(),
        },
        now.unix_timestamp_nanos(),
    )
    .unwrap();
    let ExpediterSweepOutcome::Recorded(rec_ok) = db.record_expediter_sweep(req_rec).await.unwrap()
    else {
        panic!("expected Recorded");
    };
    assert_eq!(rec_ok.new_proposals.len(), 1);
    assert_eq!(rec_ok.new_proposals[0].run_id, "run-nudge-mm");
    assert!(rec_ok.state.cooldowns.contains_key(&fp_mm));
    assert!(rec_ok.state.cooldowns.contains_key(&fp_peer));

    close_writer(writer).await;
}

#[tokio::test]
async fn pr_owner_decision_binds_exact_reviewed_tracked_head_across_writer_race_and_cooldowns() {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("owner_brief_pr_head_r6.sqlite3");
    let (db, writer) = OrderUpWriteDb::open(&db_path, 16, None).await.unwrap();
    let mut raw = open_raw_conn(&db_path).await;

    let reg = demo_registry(false, 2);
    let policies = ExpediterTargetPolicy::map_from_registry(&reg);
    let cfg = ExpediterConfig::default();
    let now = parse_strict_rfc3339_utc("2026-12-30T12:00:00Z").unwrap();
    let now_unix = now.unix_timestamp();
    let pr_url = "https://github.com/example/demo/pull/99";
    // Heads differ ONLY in their final hex character to prove full 40-char binding.
    let head_1 = format!("{}1", "d".repeat(39));
    let head_2 = format!("{}2", "d".repeat(39));
    let same_updated = "2026-12-30T11:30:00Z";
    let same_observed = "2026-12-30T11:55:00Z";
    let same_reviews =
        r#"[{"id":901,"state":"CHANGES_REQUESTED","submitted_at":"2026-12-30T11:50:00Z"}]"#;

    insert_run_raw(
        &mut raw,
        &RunSeed {
            run_id: "run-pr-head",
            issue_id: 701,
            identifier: "SYN-701",
            stage: "pr_open",
            attempt: 1,
            agent_id: None,
            summary: "",
            updated_rfc3339: same_updated,
        },
    )
    .await;
    sqlx::query(
        "UPDATE runs SET pr_url = ?, published_head = ?, head = ? WHERE id = 'run-pr-head'",
    )
    .bind(pr_url)
    .bind(&head_1)
    .bind(&head_1)
    .execute(&mut raw)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO pr_owner_feedback (run_id, attempt, head, pr_url, owner, observed, reviews)
         VALUES ('run-pr-head', 1, ?, ?, 'owner', ?, ?)",
    )
    .bind(&head_1)
    .bind(pr_url)
    .bind(same_observed)
    .bind(same_reviews)
    .execute(&mut raw)
    .await
    .unwrap();

    // Plan on `head_1`.
    let inputs_h1 = db
        .read_handle()
        .collect_expediter_inputs(&reg)
        .await
        .unwrap();
    let plan_h1 =
        evaluate_expediter_sweep(&inputs_h1.run_inputs, &BTreeMap::new(), &cfg, false, now);
    assert_eq!(plan_h1.proposals.len(), 1);
    let fp_h1 = plan_h1.proposals[0].fingerprint.clone();
    assert_eq!(
        plan_h1.proposals[0]
            .owner_brief
            .as_ref()
            .unwrap()
            .tracked_head
            .as_deref(),
        Some(head_1.as_str())
    );

    // 1. Race: BOTH `runs.published_head` AND `pr_owner_feedback.head` advance to `head_2`
    //    with the EXACT SAME timestamps (`runs.updated`, `observed`) and review reason.
    //    Sole writer MUST reject the stale `head_1` proposal with zero cooldown/audit and
    //    refresh `tracked_runs` to `head_2`.
    sqlx::query("UPDATE runs SET published_head = ?, head = ? WHERE id = 'run-pr-head'")
        .bind(&head_2)
        .bind(&head_2)
        .execute(&mut raw)
        .await
        .unwrap();
    sqlx::query("UPDATE pr_owner_feedback SET head = ? WHERE run_id = 'run-pr-head'")
        .bind(&head_2)
        .execute(&mut raw)
        .await
        .unwrap();

    let race_req = RecordExpediterSweepRequest::try_new_at_nanos(
        RecordExpediterSweepInput {
            observed_thread: None,
            config: cfg.clone(),
            plan: plan_h1.clone(),
            terminal_runs_count: 0,
            now_unix,
            target_policies: policies.clone(),
            pass_heads: Default::default(),
        },
        now.unix_timestamp_nanos(),
    )
    .unwrap();
    let ExpediterSweepOutcome::Recorded(rec_race) =
        db.record_expediter_sweep(race_req).await.unwrap()
    else {
        panic!("expected Recorded");
    };
    assert!(
        rec_race.new_proposals.is_empty(),
        "stale head_1 proposal must be rejected when run+feedback advanced to head_2"
    );
    assert!(rec_race.state.recent_proposals.is_empty());
    assert!(rec_race.state.cooldowns.is_empty());
    assert_eq!(
        rec_race.state.tracked_runs[0]
            .owner_brief
            .as_ref()
            .unwrap()
            .tracked_head
            .as_deref(),
        Some(head_2.as_str())
    );

    // 2. Cooldown isolation + same-head suppression control:
    //    Reset to `head_1`, record `head_1` proposal (`fp_h1` in cooldowns), confirm same-head
    //    re-sweep is suppressed, then advance BOTH run and feedback to `head_2` (same timestamps
    //    and review reason) and confirm a distinct `head_2` proposal IS eligible and accepted.
    db.delete_setting(WORKSTREAM_EXPEDITER_SETTING_KEY.to_owned())
        .await
        .unwrap();
    sqlx::query("UPDATE runs SET published_head = ?, head = ? WHERE id = 'run-pr-head'")
        .bind(&head_1)
        .bind(&head_1)
        .execute(&mut raw)
        .await
        .unwrap();
    sqlx::query("UPDATE pr_owner_feedback SET head = ? WHERE run_id = 'run-pr-head'")
        .bind(&head_1)
        .execute(&mut raw)
        .await
        .unwrap();

    let accept_h1_req = RecordExpediterSweepRequest::try_new_at_nanos(
        RecordExpediterSweepInput {
            observed_thread: None,
            config: cfg.clone(),
            plan: plan_h1,
            terminal_runs_count: 0,
            now_unix,
            target_policies: policies.clone(),
            pass_heads: Default::default(),
        },
        now.unix_timestamp_nanos(),
    )
    .unwrap();
    let ExpediterSweepOutcome::Recorded(rec_h1) =
        db.record_expediter_sweep(accept_h1_req).await.unwrap()
    else {
        panic!("expected Recorded");
    };
    assert_eq!(rec_h1.new_proposals.len(), 1);
    assert!(rec_h1.state.cooldowns.contains_key(&fp_h1));

    // Valid same-head suppression control: immediate re-sweep on `head_1` is suppressed.
    let same_inputs = db
        .read_handle()
        .collect_expediter_inputs(&reg)
        .await
        .unwrap();
    let same_plan = evaluate_expediter_sweep(
        &same_inputs.run_inputs,
        &rec_h1.state.cooldowns,
        &cfg,
        false,
        now,
    );
    assert!(
        same_plan.proposals.is_empty(),
        "valid same-head re-sweep must remain suppressed by head_1 cooldown"
    );

    // Advance BOTH run and feedback to `head_2` with identical timestamps and review reason.
    sqlx::query("UPDATE runs SET published_head = ?, head = ? WHERE id = 'run-pr-head'")
        .bind(&head_2)
        .bind(&head_2)
        .execute(&mut raw)
        .await
        .unwrap();
    sqlx::query("UPDATE pr_owner_feedback SET head = ? WHERE run_id = 'run-pr-head'")
        .bind(&head_2)
        .execute(&mut raw)
        .await
        .unwrap();

    let inputs_h2 = db
        .read_handle()
        .collect_expediter_inputs(&reg)
        .await
        .unwrap();
    let plan_h2 = evaluate_expediter_sweep(
        &inputs_h2.run_inputs,
        &rec_h1.state.cooldowns,
        &cfg,
        false,
        now,
    );
    assert_eq!(
        plan_h2.proposals.len(),
        1,
        "new reviewed head_2 must be distinct and eligible despite head_1 cooldown"
    );
    let fp_h2 = plan_h2.proposals[0].fingerprint.clone();
    assert_ne!(fp_h2, fp_h1);
    assert_eq!(
        plan_h2.proposals[0]
            .owner_brief
            .as_ref()
            .unwrap()
            .tracked_head
            .as_deref(),
        Some(head_2.as_str())
    );

    let accept_h2_req = RecordExpediterSweepRequest::try_new_at_nanos(
        RecordExpediterSweepInput {
            observed_thread: None,
            config: cfg,
            plan: plan_h2,
            terminal_runs_count: 0,
            now_unix,
            target_policies: policies,
            pass_heads: Default::default(),
        },
        now.unix_timestamp_nanos(),
    )
    .unwrap();
    let ExpediterSweepOutcome::Recorded(rec_h2) =
        db.record_expediter_sweep(accept_h2_req).await.unwrap()
    else {
        panic!("expected Recorded");
    };
    assert_eq!(rec_h2.new_proposals.len(), 1);
    assert_eq!(rec_h2.new_proposals[0].fingerprint, fp_h2);
    assert!(rec_h2.state.cooldowns.contains_key(&fp_h1));
    assert!(rec_h2.state.cooldowns.contains_key(&fp_h2));

    close_writer(writer).await;
}

#[tokio::test]
async fn status_json_schedule_snapshot_and_health_label_prior_proposals_historical_without_read_mutation(
) {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("owner_brief_historical_status_r6.sqlite3");
    let (db, writer) = OrderUpWriteDb::open(&db_path, 16, None).await.unwrap();
    let mut raw = open_raw_conn(&db_path).await;

    let reg = demo_registry(false, 2);
    let policies = ExpediterTargetPolicy::map_from_registry(&reg);
    let cfg = ExpediterConfig::default();
    let t1 = parse_strict_rfc3339_utc("2026-12-30T12:00:00Z").unwrap();
    let t1_unix = t1.unix_timestamp();
    let t2 = parse_strict_rfc3339_utc("2026-12-30T12:05:00Z").unwrap();
    let t2_unix = t2.unix_timestamp();

    // Seed two runs: (A) genuinely pending worker question, (B) genuinely active PR owner review.
    let head_1 = "e".repeat(40);
    let pr_url = "https://github.com/example/demo/pull/108";
    insert_run_raw(
        &mut raw,
        &RunSeed {
            run_id: "run-hist-q",
            issue_id: 801,
            identifier: "SYN-801",
            stage: "needs_you",
            attempt: 1,
            agent_id: Some("worker-hist-1"),
            summary: "waiting for answer",
            updated_rfc3339: "2026-12-30T11:30:00Z",
        },
    )
    .await;
    insert_question_raw(
        &mut raw,
        "q-hist-801",
        "run-hist-q",
        1,
        Some("worker-hist-1"),
        "Proceed with schema index?",
        "pending",
        "2026-12-30T11:35:00Z",
    )
    .await;
    insert_run_raw(
        &mut raw,
        &RunSeed {
            run_id: "run-hist-pr",
            issue_id: 802,
            identifier: "SYN-802",
            stage: "pr_open",
            attempt: 1,
            agent_id: None,
            summary: "",
            updated_rfc3339: "2026-12-30T11:30:00Z",
        },
    )
    .await;
    sqlx::query(
        "UPDATE runs SET pr_url = ?, published_head = ?, head = ? WHERE id = 'run-hist-pr'",
    )
    .bind(pr_url)
    .bind(&head_1)
    .bind(&head_1)
    .execute(&mut raw)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO pr_owner_feedback (run_id, attempt, head, pr_url, owner, observed, reviews)
         VALUES ('run-hist-pr', 1, ?, ?, 'owner', '2026-12-30T11:55:00Z',
                 '[{\"id\":802,\"state\":\"CHANGES_REQUESTED\",\"submitted_at\":\"2026-12-30T11:50:00Z\"}]')",
    )
    .bind(&head_1)
    .bind(pr_url)
    .execute(&mut raw)
    .await
    .unwrap();

    // Sweep 1 (genuine current controls): both proposals accepted.
    let in_1 = db
        .read_handle()
        .collect_expediter_inputs(&reg)
        .await
        .unwrap();
    let plan_1 = evaluate_expediter_sweep(&in_1.run_inputs, &BTreeMap::new(), &cfg, false, t1);
    assert_eq!(plan_1.proposals.len(), 2);
    let req_1 = RecordExpediterSweepRequest::try_new_at_nanos(
        RecordExpediterSweepInput {
            observed_thread: None,
            config: cfg.clone(),
            plan: plan_1,
            terminal_runs_count: 0,
            now_unix: t1_unix,
            target_policies: policies.clone(),
            pass_heads: Default::default(),
        },
        t1.unix_timestamp_nanos(),
    )
    .unwrap();
    let ExpediterSweepOutcome::Recorded(rec_1) = db.record_expediter_sweep(req_1).await.unwrap()
    else {
        panic!("expected Recorded sweep 1");
    };
    assert_eq!(rec_1.new_proposals.len(), 2);

    // Genuine current controls on digest & handoff keep live accuracy.
    let digest_1 = build_thread_digest(&rec_1.state, &rec_1.new_proposals, t1_unix);
    let handoff_1 = build_thread_handoff(&rec_1.state, None, &rec_1.new_proposals, t1_unix);
    for surface in [&digest_1, &handoff_1] {
        assert!(surface.contains("actionable pending question q-hist-801"));
        assert!(surface.contains("owner reply eligible"));
        assert!(surface.contains("owner decision required"));
        assert!(surface.contains("eeeeeeeeeeee"));
    }

    // Even right after Sweep 1, `recent_proposals` on status JSON & schedule snapshot label
    // recorded proposals explicitly historical with zero live directives, while `tracked_runs`
    // retains the live current snapshot and raw SQLite is NOT mutated on read.
    let raw_before_1: String =
        sqlx::query_scalar("SELECT value FROM settings WHERE key = 'workstream_expediter'")
            .fetch_one(&mut raw)
            .await
            .unwrap();
    let status_1 = db
        .read_handle()
        .expediter_status_json()
        .await
        .unwrap()
        .unwrap();
    let sched_1 = db
        .read_handle()
        .schedule_snapshot_fast(t1)
        .await
        .unwrap()
        .expediter
        .unwrap();
    let raw_after_1: String =
        sqlx::query_scalar("SELECT value FROM settings WHERE key = 'workstream_expediter'")
            .fetch_one(&mut raw)
            .await
            .unwrap();
    assert_eq!(raw_before_1, raw_after_1, "reads must never mutate SQLite");
    for json_view in [&status_1, &sched_1] {
        let parsed = ExpediterState::try_parse(Some(json_view), None).unwrap();
        assert_eq!(parsed.recent_proposals.len(), 2);
        for prop in &parsed.recent_proposals {
            assert!(prop.reason.contains("historical proposal"));
            assert!(!prop.reason.contains("owner reply eligible"));
            assert!(!prop.reason.contains("owner decision required"));
        }
        // Genuine current control on `tracked_runs`.
        let tr_q = parsed
            .tracked_runs
            .iter()
            .find(|r| r.run_id == "run-hist-q")
            .unwrap();
        assert!(tr_q.reason.contains("owner reply eligible"));
        let tr_pr = parsed
            .tracked_runs
            .iter()
            .find(|r| r.run_id == "run-hist-pr")
            .unwrap();
        assert!(tr_pr.reason.contains("owner decision required"));
    }

    // Now answer `q-hist-801` (moving `run-hist-q` back to `coding`) AND supersede the PR review
    // (`CHANGES_REQUESTED` -> `APPROVED`), then run Sweep 2.
    sqlx::query("UPDATE run_questions SET status = 'answered' WHERE question_id = 'q-hist-801'")
        .execute(&mut raw)
        .await
        .unwrap();
    sqlx::query("UPDATE runs SET stage = 'coding', updated = '2026-12-30T12:04:00Z' WHERE id = 'run-hist-q'")
        .execute(&mut raw)
        .await
        .unwrap();
    sqlx::query(
        "UPDATE pr_owner_feedback
         SET observed = '2026-12-30T12:04:00Z',
             reviews = '[{\"id\":803,\"state\":\"APPROVED\",\"submitted_at\":\"2026-12-30T12:03:00Z\"}]'
         WHERE run_id = 'run-hist-pr'",
    )
    .execute(&mut raw)
    .await
    .unwrap();

    let in_2 = db
        .read_handle()
        .collect_expediter_inputs(&reg)
        .await
        .unwrap();
    let plan_2 =
        evaluate_expediter_sweep(&in_2.run_inputs, &rec_1.state.cooldowns, &cfg, false, t2);
    assert!(plan_2.proposals.is_empty());
    let req_2 = RecordExpediterSweepRequest::try_new_at_nanos(
        RecordExpediterSweepInput {
            observed_thread: None,
            config: cfg,
            plan: plan_2,
            terminal_runs_count: 0,
            now_unix: t2_unix,
            target_policies: policies,
            pass_heads: Default::default(),
        },
        t2.unix_timestamp_nanos(),
    )
    .unwrap();
    let ExpediterSweepOutcome::Recorded(rec_2) = db.record_expediter_sweep(req_2).await.unwrap()
    else {
        panic!("expected Recorded sweep 2");
    };
    assert_eq!(rec_2.state.recent_proposals.len(), 2);
    assert_eq!(rec_2.state.drive_counts.needs_owner, 0);

    // Durable audit history is preserved in SQLite and status/schedule JSON, while ZERO live
    // reply or owner-decision directives appear anywhere across status JSON, schedule snapshot,
    // Health renderer, or stale digest/handoff, with ZERO mutation on read.
    let raw_before_2: String =
        sqlx::query_scalar("SELECT value FROM settings WHERE key = 'workstream_expediter'")
            .fetch_one(&mut raw)
            .await
            .unwrap();
    let status_2 = db
        .read_handle()
        .expediter_status_json()
        .await
        .unwrap()
        .unwrap();
    let sched_2 = db
        .read_handle()
        .schedule_snapshot_fast(t2)
        .await
        .unwrap()
        .expediter
        .unwrap();
    let raw_after_2: String =
        sqlx::query_scalar("SELECT value FROM settings WHERE key = 'workstream_expediter'")
            .fetch_one(&mut raw)
            .await
            .unwrap();
    assert_eq!(raw_before_2, raw_after_2, "reads must never mutate SQLite");

    for json_view in [&status_2, &sched_2] {
        let text = json_view.to_string();
        assert!(
            !text.contains("owner reply eligible"),
            "status/schedule JSON leaked live reply advice after answer: {text}"
        );
        assert!(
            !text.contains("owner decision required"),
            "status/schedule JSON leaked live owner-decision directive after review superseded: {text}"
        );
        let parsed = ExpediterState::try_parse(Some(json_view), None).unwrap();
        assert_eq!(parsed.recent_proposals.len(), 2);
        let hist_q = parsed
            .recent_proposals
            .iter()
            .find(|p| p.run_id == "run-hist-q")
            .unwrap();
        assert!(hist_q.reason.contains("historical proposal"));
        assert!(hist_q.reason.contains("pending question q-hist-801"));
        assert!(hist_q.owner_brief.is_some());
        let hist_pr = parsed
            .recent_proposals
            .iter()
            .find(|p| p.run_id == "run-hist-pr")
            .unwrap();
        assert!(hist_pr.reason.contains("historical proposal"));
        assert!(hist_pr.reason.contains("prior owner-decision notice"));
        assert_eq!(
            hist_pr
                .owner_brief
                .as_ref()
                .unwrap()
                .tracked_head
                .as_deref(),
            Some(head_1.as_str())
        );

        // Shared Health helper and stale digest/handoff also render explicitly historical.
        for prop in &parsed.recent_proposals {
            let health_line = render_expediter_proposal_detail(&parsed, prop, true);
            assert!(health_line.contains("historical proposal"));
            assert!(!health_line.contains("owner reply eligible"));
            assert!(!health_line.contains("owner decision required"));
        }
        let stale_digest = build_thread_digest(&parsed, &rec_1.new_proposals, t2_unix);
        let stale_handoff = build_thread_handoff(&parsed, None, &rec_1.new_proposals, t2_unix);
        for stale_surface in [&stale_digest, &stale_handoff] {
            assert!(stale_surface.contains("historical proposal"));
            assert!(!stale_surface.contains("owner reply eligible"));
            assert!(!stale_surface.contains("owner decision required"));
        }
    }

    close_writer(writer).await;
}

#[tokio::test]
async fn stopped_work_board_publish_pass_heads_and_canonical_observer_revalidated_in_tx() {
    let dir = TempDir::new().unwrap();
    let db_path = dir
        .path()
        .join("owner_brief_decisions_and_observers.sqlite3");
    let (db, writer) = OrderUpWriteDb::open(&db_path, 16, None).await.unwrap();
    let mut raw = open_raw_conn(&db_path).await;

    let reg = demo_registry(true, 2);
    let policies = ExpediterTargetPolicy::map_from_registry(&reg);
    let cfg = ExpediterConfig::default();
    let stamp = "2026-12-30T10:00:00Z";
    let now = parse_strict_rfc3339_utc("2026-12-30T11:00:00Z").unwrap();
    let now_unix = now.unix_timestamp();
    let head_a = "a".repeat(40);
    let head_b = "b".repeat(40);
    let pr_url = "https://github.com/example/demo/pull/412";

    // 1. Stopped `needs_you`, `failed`, `interrupted`, and obsolete `ready` (not in
    //    `order_up_board`) stay `Parked` with zero proposals.
    for (i, stage) in ["needs_you", "failed", "interrupted", "ready"]
        .iter()
        .enumerate()
    {
        insert_run_raw(
            &mut raw,
            &RunSeed {
                run_id: &format!("run-park-{i}"),
                issue_id: -900 - (i as i64),
                identifier: &format!("PARK-{i}"),
                stage,
                attempt: 1,
                agent_id: None,
                summary: "stopped without current owner action",
                updated_rfc3339: stamp,
            },
        )
        .await;
    }

    // 2. Confirmed publishable draft (`stage = 'ready'` + matching `order_up_board`).
    insert_run_raw(
        &mut raw,
        &RunSeed {
            run_id: "run-publish-ready",
            issue_id: -910,
            identifier: "PUB-910",
            stage: "ready",
            attempt: 2,
            agent_id: None,
            summary: "verified draft ready",
            updated_rfc3339: stamp,
        },
    )
    .await;
    sqlx::query("UPDATE runs SET head = ?, published_head = ? WHERE id = 'run-publish-ready'")
        .bind(&head_a)
        .bind(&head_a)
        .execute(&mut raw)
        .await
        .unwrap();
    // Serialize a REAL `order_up_board` document using `build_stored_board` with `max_attempts = 2`
    // so both `runs.attempt = 2` and `runs.attempt = 3` share identical displayed `attempt = 2`,
    // while `rawAttempt = 2` strictly distinguishes the stored publishable attempt!
    let budgets = order_up_core::model::RetryBudgets {
        limits: order_up_core::config::Limits {
            max_attempts: 2,
            ..order_up_core::config::Limits::default()
        },
        counts: BTreeMap::new(),
    };
    let seeded_runs = db.read_handle().all_runs().await.unwrap();
    let pub_row_before = seeded_runs
        .iter()
        .find(|r| r.id == "run-publish-ready")
        .unwrap();
    assert_eq!(budgets.displayed_attempt(pub_row_before), 2);
    let board_stops = BTreeMap::from([("run-park-3".to_owned(), "obsolete draft")]);
    let real_board = order_up_core::workstreams::build_stored_board(
        &seeded_runs,
        &reg,
        "operator",
        &budgets,
        "",
        now,
        &board_stops,
    );
    let board_json = serde_json::to_value(&real_board).unwrap();
    let pub_entry = board_json["needsYou"]
        .as_array()
        .unwrap()
        .iter()
        .find(|v| v["runId"] == "run-publish-ready")
        .expect("real serialized board must contain run-publish-ready");
    assert_eq!(pub_entry["action"], "publish");
    assert_eq!(pub_entry["stage"], "ready");
    assert_eq!(pub_entry["attempt"], 2);
    assert_eq!(pub_entry["rawAttempt"], 2);
    let obsolete_entry = board_json["needsYou"]
        .as_array()
        .unwrap()
        .iter()
        .find(|v| v["runId"] == "run-park-3")
        .expect("real serialized board must contain run-park-3");
    assert_eq!(
        obsolete_entry["action"], "open",
        "obsolete ready draft must serialize with action=open on real board"
    );
    db.set_setting("order_up_board".to_owned(), board_json)
        .await
        .unwrap();

    // 3. Open PR eligible in The Pass (`pass_heads` matched to `head == published_head`).
    insert_run_raw(
        &mut raw,
        &RunSeed {
            run_id: "run-pass-cur",
            issue_id: -911,
            identifier: "PASS-911",
            stage: "pr_open",
            attempt: 1,
            agent_id: None,
            summary: "PR open awaiting Pass",
            updated_rfc3339: stamp,
        },
    )
    .await;
    sqlx::query(
        "UPDATE runs SET pr_url = ?, head = ?, published_head = ? WHERE id = 'run-pass-cur'",
    )
    .bind(pr_url)
    .bind(&head_a)
    .bind(&head_a)
    .execute(&mut raw)
    .await
    .unwrap();

    // Duplicate older observer for the SAME PR with different URL casing & older reviewed head.
    insert_run_raw(
        &mut raw,
        &RunSeed {
            run_id: "run-pass-old",
            issue_id: -912,
            identifier: "PASS-912",
            stage: "pr_open",
            attempt: 1,
            agent_id: None,
            summary: "Older PR observer",
            updated_rfc3339: "2026-12-30T10:30:00Z",
        },
    )
    .await;
    sqlx::query(
        "UPDATE runs SET pr_url = ?, head = ?, published_head = ? WHERE id = 'run-pass-old'",
    )
    .bind("https://github.com/EXAMPLE/DEMO/pull/412/")
    .bind(&head_b)
    .bind(&head_a)
    .execute(&mut raw)
    .await
    .unwrap();

    let mut pass_heads = BTreeMap::new();
    pass_heads.insert("run-pass-cur".to_owned(), head_a.clone());

    let mut inputs = db
        .read_handle()
        .collect_expediter_inputs(&reg)
        .await
        .unwrap();
    assert_eq!(
        inputs
            .run_inputs
            .iter()
            .find(|r| r.run_id == "run-publish-ready")
            .unwrap()
            .owner_action,
        Some(order_up_core::expediter::OwnerAction::Publish),
        "real serialized board at matching rawAttempt=2 must grant OwnerAction::Publish"
    );
    for inp in &mut inputs.run_inputs {
        inp.include_pass(pass_heads.get(&inp.run_id));
    }
    let plan = evaluate_expediter_sweep(&inputs.run_inputs, &BTreeMap::new(), &cfg, false, now);
    assert_eq!(plan.drive_counts.parked, 4);
    assert_eq!(plan.drive_counts.needs_owner, 2);
    assert_eq!(plan.proposals.len(), 2);
    assert!(plan
        .proposals
        .iter()
        .any(|p| p.run_id == "run-publish-ready"));
    assert!(plan.proposals.iter().any(|p| p.run_id == "run-pass-cur"));
    assert!(plan.tracked_runs.iter().all(|r| r.run_id != "run-pass-old"));

    // Race A: leave `settings["order_up_board"]` UNCHANGED (`attempt: 2, rawAttempt: 2`),
    // advance ONLY `run-publish-ready.attempt = 3` (identical displayed `attempt == 2`!),
    // AND advance `run-pass-cur.published_head` to `head_b` (making Pass stale).
    // Both `collect_expediter_inputs` AND writer revalidation MUST drop stale Publish to `Parked`
    // and reject BOTH stale proposals with zero cooldown!
    raw.execute("UPDATE runs SET attempt = 3 WHERE id = 'run-publish-ready'")
        .await
        .unwrap();
    let pub_row_after = db
        .read_handle()
        .run_by_id("run-publish-ready")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(pub_row_after.attempt, 3);
    assert_eq!(
        budgets.displayed_attempt(&pub_row_after),
        2,
        "displayed attempt stays identical at 2 while raw attempt advanced 2 -> 3"
    );
    let inputs_after_attempt = db
        .read_handle()
        .collect_expediter_inputs(&reg)
        .await
        .unwrap();
    assert_eq!(
        inputs_after_attempt
            .run_inputs
            .iter()
            .find(|r| r.run_id == "run-publish-ready")
            .unwrap()
            .owner_action,
        None,
        "unchanged stored rawAttempt=2 must become stale after runs.attempt advances to 3"
    );
    sqlx::query("UPDATE runs SET published_head = ? WHERE id = 'run-pass-cur'")
        .bind(&head_b)
        .execute(&mut raw)
        .await
        .unwrap();

    let req_stale = RecordExpediterSweepRequest::try_new_at_nanos(
        RecordExpediterSweepInput {
            observed_thread: None,
            config: cfg.clone(),
            plan: plan.clone(),
            terminal_runs_count: 0,
            now_unix,
            target_policies: policies.clone(),
            pass_heads: pass_heads.clone(),
        },
        now.unix_timestamp_nanos(),
    )
    .unwrap();
    let ExpediterSweepOutcome::Recorded(rec_stale) =
        db.record_expediter_sweep(req_stale).await.unwrap()
    else {
        panic!("expected Recorded");
    };
    assert!(rec_stale.new_proposals.is_empty());
    assert!(rec_stale.state.cooldowns.is_empty());
    assert_eq!(rec_stale.state.drive_counts.needs_owner, 0);
    assert_eq!(rec_stale.state.drive_counts.parked, 5);
    assert_eq!(rec_stale.state.drive_counts.waiting_external, 1);

    // Race B: restore `published_head = head_a` on `run-pass-cur`, clear ledger, and plan
    // a clean Pass proposal for `run-pass-cur`. Before commit:
    // (B1) a late `pending_pr_branch_update` row arrives -> writer MUST reject stale Pass brief
    //      with 0 cooldown and refresh `tracked_runs` to `WaitingExternal` (no misleading Pass brief);
    // (B2) after clearing branch update, an active `land_queue` entry arrives -> writer MUST reject
    //      Pass proposal with 0 cooldown and update PR to `Driving`.
    db.delete_setting(WORKSTREAM_EXPEDITER_SETTING_KEY.to_owned())
        .await
        .unwrap();
    sqlx::query("UPDATE runs SET published_head = ? WHERE id = 'run-pass-cur'")
        .bind(&head_a)
        .execute(&mut raw)
        .await
        .unwrap();
    let mut in_pass = db
        .read_handle()
        .collect_expediter_inputs(&reg)
        .await
        .unwrap();
    for inp in &mut in_pass.run_inputs {
        inp.include_pass(pass_heads.get(&inp.run_id));
    }
    let plan_pass =
        evaluate_expediter_sweep(&in_pass.run_inputs, &BTreeMap::new(), &cfg, false, now);
    assert_eq!(plan_pass.proposals.len(), 1);
    assert_eq!(plan_pass.proposals[0].run_id, "run-pass-cur");

    // B1: late `pending_pr_branch_update` invalidates Pass in writer revalidation.
    let pending_key =
        order_up_db::controller_store::pending_pr_branch_update_key("run-pass-cur", 1);
    db.set_setting(pending_key.clone(), json!({"pending": true}))
        .await
        .unwrap();
    let req_pbu = RecordExpediterSweepRequest::try_new_at_nanos(
        RecordExpediterSweepInput {
            observed_thread: None,
            config: cfg.clone(),
            plan: plan_pass.clone(),
            terminal_runs_count: 0,
            now_unix,
            target_policies: policies.clone(),
            pass_heads: pass_heads.clone(),
        },
        now.unix_timestamp_nanos(),
    )
    .unwrap();
    let ExpediterSweepOutcome::Recorded(rec_pbu) =
        db.record_expediter_sweep(req_pbu).await.unwrap()
    else {
        panic!("expected Recorded");
    };
    assert!(
        rec_pbu.new_proposals.is_empty(),
        "late pending_pr_branch_update must reject planned Pass brief in-tx"
    );
    assert!(rec_pbu.state.cooldowns.is_empty());
    assert_eq!(rec_pbu.state.drive_counts.needs_owner, 0);
    assert_eq!(rec_pbu.state.drive_counts.waiting_external, 1);
    let tracked_pbu = rec_pbu
        .state
        .tracked_runs
        .iter()
        .find(|r| r.run_id == "run-pass-cur")
        .unwrap();
    assert_eq!(tracked_pbu.drive_state, ThreadDriveState::WaitingExternal);
    assert!(tracked_pbu.owner_brief.is_none());
    db.delete_setting(pending_key).await.unwrap();
    db.delete_setting(WORKSTREAM_EXPEDITER_SETTING_KEY.to_owned())
        .await
        .unwrap();

    // B2: active `land_queue` row rejects Pass brief in-tx and updates PR to `Driving`.
    sqlx::query(
        "INSERT INTO land_queue (repository, target_id, pr_number, pr_url, branch, base_branch, queued_head, state, queued_by, queued_at, updated_at)
         VALUES ('example/demo', 'demo', 412, ?, 'order-up/pr-412', 'main', ?, 'queued', 'operator', ?, ?)",
    )
    .bind(pr_url)
    .bind(&head_a)
    .bind(stamp)
    .bind(stamp)
    .execute(&mut raw)
    .await
    .unwrap();
    let req_lq = RecordExpediterSweepRequest::try_new_at_nanos(
        RecordExpediterSweepInput {
            observed_thread: None,
            config: cfg.clone(),
            plan: plan_pass.clone(),
            terminal_runs_count: 0,
            now_unix,
            target_policies: policies.clone(),
            pass_heads: pass_heads.clone(),
        },
        now.unix_timestamp_nanos(),
    )
    .unwrap();
    let ExpediterSweepOutcome::Recorded(rec_lq) = db.record_expediter_sweep(req_lq).await.unwrap()
    else {
        panic!("expected Recorded");
    };
    assert!(rec_lq.new_proposals.is_empty());
    assert!(rec_lq.state.cooldowns.is_empty());
    assert_eq!(rec_lq.state.drive_counts.driving, 1);
    assert_eq!(rec_lq.state.drive_counts.needs_owner, 0);

    // Race C: remove `land_queue`, then test canonical observer takeover in-tx:
    // plan on `run-pass-old` (without `run-pass-cur` having Pass yet), then before commit
    // promote a newer observer `run-pass-cur` via `pass_heads` -> stale `run-pass-old`
    // proposal is rejected with 0 cooldown and `tracked_runs` adopts `run-pass-cur`!
    raw.execute("DELETE FROM land_queue").await.unwrap();
    db.delete_setting(WORKSTREAM_EXPEDITER_SETTING_KEY.to_owned())
        .await
        .unwrap();
    let later = now + time::Duration::hours(5);
    sqlx::query("UPDATE runs SET head = ?, published_head = ? WHERE id = 'run-pass-old'")
        .bind(&head_a)
        .bind(&head_a)
        .execute(&mut raw)
        .await
        .unwrap();
    sqlx::query("UPDATE runs SET head = ?, published_head = ? WHERE id = 'run-pass-cur'")
        .bind(&head_b)
        .bind(&head_a)
        .execute(&mut raw)
        .await
        .unwrap();
    let in_old = db
        .read_handle()
        .collect_expediter_inputs(&reg)
        .await
        .unwrap();
    let plan_old =
        evaluate_expediter_sweep(&in_old.run_inputs, &BTreeMap::new(), &cfg, false, later);
    assert_eq!(plan_old.proposals.len(), 1);
    assert_eq!(plan_old.proposals[0].run_id, "run-pass-old");

    // Now before write, `run-pass-cur` reviews `head_a` and receives Pass eligibility.
    sqlx::query("UPDATE runs SET head = ?, published_head = ? WHERE id = 'run-pass-cur'")
        .bind(&head_a)
        .bind(&head_a)
        .execute(&mut raw)
        .await
        .unwrap();
    let req_takeover = RecordExpediterSweepRequest::try_new_at_nanos(
        RecordExpediterSweepInput {
            observed_thread: None,
            config: cfg.clone(),
            plan: plan_old,
            terminal_runs_count: 0,
            now_unix: later.unix_timestamp(),
            target_policies: policies.clone(),
            pass_heads: pass_heads.clone(),
        },
        later.unix_timestamp_nanos(),
    )
    .unwrap();
    let ExpediterSweepOutcome::Recorded(rec_takeover) =
        db.record_expediter_sweep(req_takeover).await.unwrap()
    else {
        panic!("expected Recorded");
    };
    assert!(
        rec_takeover.new_proposals.is_empty(),
        "non-canonical superseded PR observer proposal must be rejected in-tx"
    );
    assert!(rec_takeover.state.cooldowns.is_empty());
    assert_eq!(rec_takeover.state.drive_counts.needs_owner, 1);
    assert_eq!(rec_takeover.state.drive_counts.waiting_external, 0);
    assert!(
        rec_takeover
            .state
            .tracked_runs
            .iter()
            .any(|r| r.run_id == "run-pass-cur" && r.drive_state == ThreadDriveState::NeedsOwner),
        "tracked_runs must adopt replacement canonical observer for the PR"
    );

    // Race D: canonical observer `A` (`run-pass-cur`) becomes (D1) terminal (`stage = 'merged'`)
    // AND (D2) cancelled (`cancel = 1` while `stage = 'pr_open'`) after planning while open
    // sibling `B` (`run-pass-old`) remains on the SAME PR:
    // writer MUST count `A` independently in `drive_counts.done`, adopt `B` ONCE in
    // `tracked_runs` (so the open PR is never hidden), and transfer ZERO proposal,
    // authorization, or cooldown from `A` to `B`!
    for (label, sql_stmt) in [
        (
            "terminal_stage",
            "UPDATE runs SET stage = 'merged' WHERE id = 'run-pass-cur'",
        ),
        (
            "cancelled_flag",
            "UPDATE runs SET cancel = 1 WHERE id = 'run-pass-cur'",
        ),
    ] {
        db.delete_setting(WORKSTREAM_EXPEDITER_SETTING_KEY.to_owned())
            .await
            .unwrap();
        raw.execute("UPDATE runs SET stage = 'pr_open', cancel = 0 WHERE id = 'run-pass-cur'")
            .await
            .unwrap();
        let mut in_d = db
            .read_handle()
            .collect_expediter_inputs(&reg)
            .await
            .unwrap();
        for inp in &mut in_d.run_inputs {
            inp.include_pass(pass_heads.get(&inp.run_id));
        }
        let plan_d =
            evaluate_expediter_sweep(&in_d.run_inputs, &BTreeMap::new(), &cfg, false, later);
        assert_eq!(plan_d.proposals.len(), 1, "{label}: expected A planned");
        assert_eq!(plan_d.proposals[0].run_id, "run-pass-cur");

        raw.execute(sql_stmt).await.unwrap();
        let req_d = RecordExpediterSweepRequest::try_new_at_nanos(
            RecordExpediterSweepInput {
                observed_thread: None,
                config: cfg.clone(),
                plan: plan_d,
                terminal_runs_count: 0,
                now_unix: later.unix_timestamp(),
                target_policies: policies.clone(),
                pass_heads: pass_heads.clone(),
            },
            later.unix_timestamp_nanos(),
        )
        .unwrap();
        let ExpediterSweepOutcome::Recorded(rec_d) =
            db.record_expediter_sweep(req_d).await.unwrap()
        else {
            panic!("{label}: expected Recorded");
        };
        assert!(
            rec_d.new_proposals.is_empty(),
            "{label}: A's proposal must never transfer to B"
        );
        assert!(
            rec_d.state.cooldowns.is_empty(),
            "{label}: A's cooldown must never burn or transfer to B"
        );
        assert!(
            rec_d.state.pending_active_proposals.is_empty(),
            "{label}: zero authorization transferred"
        );
        assert_eq!(
            rec_d.state.drive_counts.done, 1,
            "{label}: A must be counted independently in done"
        );
        assert_eq!(
            rec_d.state.drive_counts.waiting_external, 1,
            "{label}: open sibling B must be adopted so PR is not hidden"
        );
        assert_eq!(rec_d.state.drive_counts.needs_owner, 0);
        let b_matches: Vec<_> = rec_d
            .state
            .tracked_runs
            .iter()
            .filter(|r| r.run_id == "run-pass-old")
            .collect();
        assert_eq!(
            b_matches.len(),
            1,
            "{label}: B must be adopted exactly once"
        );
        assert_eq!(b_matches[0].drive_state, ThreadDriveState::WaitingExternal);
    }

    close_writer(writer).await;
}
