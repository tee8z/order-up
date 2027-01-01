use std::collections::BTreeMap;

use order_up_core::config::ProjectRegistry;
use order_up_core::expediter::{
    ci_check_identity, ci_revise_batch_key, evaluate_expediter_sweep, ActiveCiAuthorization,
    ExpediterActionKind, ExpediterActionOutcome, ExpediterActionRecord, ExpediterConfig,
    ExpediterMode, ExpediterProposal, ExpediterState, ExpediterSummary, ExpediterSweepPlan,
    ExpediterTargetPolicy, PendingActiveCiAuthorization, ThreadDriveState, MAX_RECENT_ACTIONS,
    PR_WATCH_OBSERVATIONS_TAINTED_KEY, WORKSTREAM_EXPEDITER_SETTING_KEY,
};
use order_up_core::lessons::PR_REVISE_TASK;
use order_up_core::parse_strict_rfc3339_utc;
use order_up_core::pr_advance::{AutoReviseLedger, PR_AUTO_REVISE_SETTING_KEY};
use order_up_db::controller_store::pending_pr_branch_update_key;
use order_up_db::{
    AdmitAutoReviseRunRequest, AdmitCiReviseRunInput, AutoReviseAdmitOutcome,
    CreatePaseoBindingRequest, CreateRunQuestionRequest, ExpediterCiAdmitGuard,
    ExpediterSweepOutcome, InsertRunRequest, OrderUpWriteDb, PendingPrBranchUpdate,
    PendingPrBranchUpdateStatus, RecordExpediterActionsInput, RecordExpediterActionsRequest,
    RecordExpediterSweepInput, RecordExpediterSweepRequest, UpdateRunFieldsRequest,
    UpsertPrCiObservationRequest, UpsertPrOwnerFeedbackRequest,
};
use serde_json::json;
use sole_writer::Writer;
use sqlx::{sqlite::SqliteConnectOptions, Connection, Row, SqliteConnection};
use tempfile::TempDir;
use tokio_util::sync::CancellationToken;

#[path = "support/pending_close.rs"]
mod pending_close;

async fn setup() -> (TempDir, OrderUpWriteDb, Writer, SqliteConnection) {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("runs.sqlite3");
    let (db, writer) = OrderUpWriteDb::open(&path, 32, None).await.unwrap();
    let conn = SqliteConnection::connect_with(&SqliteConnectOptions::new().filename(&path))
        .await
        .unwrap();
    (dir, db, writer, conn)
}

async fn close_writer(writer: Writer) {
    let shutdown = CancellationToken::new();
    shutdown.cancel();
    writer.run(shutdown).await.unwrap();
}

fn demo_registry() -> ProjectRegistry {
    ProjectRegistry::from_toml_str(
        r#"
version = 2
[targets.demo]
name = "Demo"
repository = "acme/demo"
branch = "main"
project = "DEMO"
deployment = "None"
"#,
    )
    .unwrap()
}

const PR_URL: &str = "https://github.com/acme/demo/pull/42";
const BRANCH: &str = "order-up/demo-42";

async fn seed_parent_pr_with_binding(
    db: &OrderUpWriteDb,
    conn: &mut SqliteConnection,
    run_id: &str,
    head: &str,
    updated_rfc3339: &str,
) {
    let reg = demo_registry();
    let profile = &reg.targets["demo"];
    db.insert_run_with_paseo_binding_and_repository(
        InsertRunRequest {
            run_id: Some(run_id.to_owned()),
            issue_id: -42001,
            identifier: "DEMO-42".to_owned(),
            title: "Open PR run".to_owned(),
            instructions: "Implement feature.".to_owned(),
            fingerprint: format!("fp-{run_id}"),
            target_id: "demo".to_owned(),
            profile_hash: profile.digest(),
            stage_id: String::new(),
            stage_hash: None,
            stage_spec: None,
            task_spec: None,
            feedback_parent: None,
            attach_kind: None,
            initial_stage: "pr_open".to_owned(),
            initial_summary: "PR #42 open.".to_owned(),
        },
        CreatePaseoBindingRequest {
            owner: "alice".to_owned(),
            paseo_server_id: "srv_test".to_owned(),
            conversation_agent_id: "agent-parent-42".to_owned(),
            workspace_id: Some("wks_42".to_owned()),
            submission_id: format!("sub-{run_id}"),
            mode: "managed".to_owned(),
        },
        profile.repository.clone(),
        profile.trusted_forge_authority(),
    )
    .await
    .unwrap();
    db.update_run_fields(UpdateRunFieldsRequest {
        run_id: run_id.to_owned(),
        pr_url: Some(PR_URL.to_owned()),
        published_branch: Some(BRANCH.to_owned()),
        published_head: Some(head.to_owned()),
        head: Some(head.to_owned()),
        ..Default::default()
    })
    .await
    .unwrap();
    sqlx::query("UPDATE runs SET updated = ?, created = ? WHERE id = ?")
        .bind(updated_rfc3339)
        .bind(updated_rfc3339)
        .bind(run_id)
        .execute(conn)
        .await
        .unwrap();
}

async fn seed_clean_owner_fb(
    db: &OrderUpWriteDb,
    run_id: &str,
    head: &str,
    owner: &str,
    observed: &str,
) {
    db.upsert_pr_owner_feedback(UpsertPrOwnerFeedbackRequest {
        run_id: run_id.to_owned(),
        attempt: 1,
        head: head.to_owned(),
        pr_url: PR_URL.to_owned(),
        owner: owner.to_owned(),
        observed: observed.to_owned(),
        reviews_json: "[]".to_owned(),
    })
    .await
    .unwrap();
}

async fn seed_failing_ci_obs(
    db: &OrderUpWriteDb,
    run_id: &str,
    head: &str,
    observed: &str,
    check_name: &str,
    completed: &str,
) {
    let hash = ci_check_identity(check_name);
    db.upsert_pr_ci_observation(UpsertPrCiObservationRequest {
        run_id: run_id.to_owned(),
        attempt: 1,
        head: head.to_owned(),
        pr_url: PR_URL.to_owned(),
        observed: observed.to_owned(),
        checks_json: json!({
            "101": {
                "name": check_name,
                "name_hash": hash,
                "completed": completed,
                "active_failure": true,
                "url": "https://example.invalid/check/101"
            }
        })
        .to_string(),
    })
    .await
    .unwrap();
}

#[allow(clippy::too_many_arguments)]
fn build_ci_admit_input(
    child_run_id: &str,
    parent_run_id: &str,
    head: &str,
    check_name: &str,
    owner: &str,
    grace_secs: u64,
    max_cap: u32,
    cooldown_secs: u64,
    now_unix: i64,
    sweep_seq: u64,
) -> AdmitCiReviseRunInput {
    let reg = demo_registry();
    let profile = &reg.targets["demo"];
    let norm_url = PR_URL.to_ascii_lowercase();
    let hashes = vec![ci_check_identity(check_name)];
    let batch_key = ci_revise_batch_key(&norm_url, head, &hashes);
    let auth = ActiveCiAuthorization {
        attempt: 1,
        normalized_pr_url: norm_url.clone(),
        tracked_head: head.to_owned(),
        batch_key: batch_key.clone(),
        failing_identities: hashes.clone(),
    };
    let expected_fingerprint = auth.expected_fingerprint(parent_run_id);
    let task_spec = json!({
        "inputs": {
            "kind": PR_REVISE_TASK,
            "pr_number": 42,
            "pr_url": norm_url,
            "head_branch": BRANCH,
            "queued_head": head,
            "auto_revise_batch_key": batch_key,
            "source_run_id": parent_run_id,
            "expediter_ci_checks": [check_name],
        }
    })
    .to_string();
    AdmitCiReviseRunInput {
        run_req: InsertRunRequest {
            run_id: Some(child_run_id.to_owned()),
            issue_id: -(now_unix.abs() % 100_000 + 50_000),
            identifier: "DEMO-42".to_owned(),
            title: format!("Fix failing CI on PR #42: {check_name}"),
            instructions: "Fix failing required CI check.".to_owned(),
            fingerprint: format!("fp-{child_run_id}"),
            target_id: "demo".to_owned(),
            profile_hash: profile.digest(),
            stage_id: String::new(),
            stage_hash: None,
            stage_spec: None,
            task_spec: Some(task_spec),
            feedback_parent: Some(parent_run_id.to_owned()),
            attach_kind: Some("refit".to_owned()),
            initial_stage: "queued".to_owned(),
            initial_summary: "Expediter auto-queued CI revision.".to_owned(),
        },
        parent_run_id: parent_run_id.to_owned(),
        parent_attempt: 1,
        target_id: "demo".to_owned(),
        pr_number: 42,
        normalized_pr_url: norm_url,
        head_branch: BRANCH.to_owned(),
        tracked_head: head.to_owned(),
        batch_key,
        ci_guard: ExpediterCiAdmitGuard {
            sweep_seq,
            expected_last_sweep_at: now_unix,
            expected_fingerprint,
            expected_owner: owner.to_owned(),
            expected_failed_identities: hashes,
            ci_grace_secs: grace_secs,
        },
        max_auto_revisions_per_pr: max_cap,
        auto_revise_cooldown_secs: cooldown_secs,
        repository: profile.repository.clone(),
        forge_authority: profile.trusted_forge_authority(),
        now_unix,
    }
}

async fn seed_active_auth_for_test(
    db: &OrderUpWriteDb,
    sweep_seq: u64,
    parent_run_id: &str,
    head: &str,
    check_name: &str,
    now_unix: i64,
) {
    let norm_url = PR_URL.to_ascii_lowercase();
    let hashes = vec![ci_check_identity(check_name)];
    let batch_key = ci_revise_batch_key(&norm_url, head, &hashes);
    let auth = ActiveCiAuthorization {
        attempt: 1,
        normalized_pr_url: norm_url,
        tracked_head: head.to_owned(),
        batch_key,
        failing_identities: hashes,
    };
    let fingerprint = auth.expected_fingerprint(parent_run_id);
    let state = ExpediterState {
        config: ExpediterConfig {
            mode: ExpediterMode::Active,
            ..Default::default()
        },
        sweep_seq,
        last_sweep_at: Some(now_unix),
        pending_active_proposals: vec![PendingActiveCiAuthorization {
            sweep_seq,
            fingerprint,
            run_id: parent_run_id.to_owned(),
            target_id: "demo".to_owned(),
            ci_authorization: auth,
        }],
        ..Default::default()
    };
    db.set_setting(
        WORKSTREAM_EXPEDITER_SETTING_KEY.to_owned(),
        serde_json::to_value(&state).unwrap(),
    )
    .await
    .unwrap();
}

async fn commit_real_active_sweep(
    db: &OrderUpWriteDb,
    reg: &ProjectRegistry,
    now_dt: time::OffsetDateTime,
) -> (u64, i64, Vec<ExpediterProposal>) {
    let cfg = ExpediterConfig {
        mode: ExpediterMode::Active,
        pr_ci_grace_secs: 600,
        ..Default::default()
    };
    let inputs = db
        .read_handle()
        .collect_expediter_inputs(reg)
        .await
        .unwrap();
    let prev = ExpediterState::try_parse_str(inputs.existing_state_raw_text.as_deref(), Some(&cfg))
        .unwrap();
    let plan = evaluate_expediter_sweep(
        &inputs.run_inputs,
        &prev.cooldowns,
        &cfg,
        inputs.hold_active,
        now_dt,
    );
    let req = RecordExpediterSweepRequest::try_new_at_nanos(
        RecordExpediterSweepInput {
            observed_thread: prev.thread,
            config: cfg,
            plan,
            terminal_runs_count: inputs.terminal_runs_count,
            now_unix: now_dt.unix_timestamp(),
            target_policies: ExpediterTargetPolicy::map_from_registry(reg),
            pass_heads: Default::default(),
        },
        now_dt.unix_timestamp_nanos(),
    )
    .unwrap();
    match db.record_expediter_sweep(req).await.unwrap() {
        ExpediterSweepOutcome::Recorded(rec) => (
            rec.state.sweep_seq,
            rec.state.last_sweep_at.unwrap(),
            rec.new_proposals,
        ),
        other => panic!("expected Recorded sweep, got {other:?}"),
    }
}

async fn count_child_runs(conn: &mut SqliteConnection, parent_id: &str) -> i64 {
    sqlx::query_scalar("SELECT COUNT(*) FROM runs WHERE feedback_parent = ?")
        .bind(parent_id)
        .fetch_one(conn)
        .await
        .unwrap()
}

#[test]
fn ci_revise_admission_token_validation_rejects_invalid_inputs() {
    let head = "1".repeat(40);
    let now_unix = 1_798_000_000;
    let now_nanos = i128::from(now_unix) * 1_000_000_000;

    // Valid baseline succeeds.
    let ok_input = build_ci_admit_input(
        "c-ok",
        "p-1",
        &head,
        "cargo-test",
        "alice",
        600,
        2,
        600,
        now_unix,
        1,
    );
    assert!(AdmitAutoReviseRunRequest::try_new_ci_at_nanos(ok_input, now_nanos).is_ok());

    // Zero sweep_seq or non-positive expected_last_sweep_at fails closed.
    let bad_seq = build_ci_admit_input(
        "c-seq0",
        "p-1",
        &head,
        "cargo-test",
        "alice",
        600,
        2,
        600,
        now_unix,
        0,
    );
    assert!(AdmitAutoReviseRunRequest::try_new_ci_at_nanos(bad_seq, now_nanos).is_err());

    let mut bad_sweep_at = build_ci_admit_input(
        "c-sat0",
        "p-1",
        &head,
        "cargo-test",
        "alice",
        600,
        2,
        600,
        now_unix,
        1,
    );
    bad_sweep_at.ci_guard.expected_last_sweep_at = 0;
    assert!(AdmitAutoReviseRunRequest::try_new_ci_at_nanos(bad_sweep_at, now_nanos).is_err());

    // Mismatched expected_fingerprint fails closed.
    let mut bad_fp = build_ci_admit_input(
        "c-fp",
        "p-1",
        &head,
        "cargo-test",
        "alice",
        600,
        2,
        600,
        now_unix,
        1,
    );
    bad_fp.ci_guard.expected_fingerprint = "forged-fingerprint".to_owned();
    assert!(AdmitAutoReviseRunRequest::try_new_ci_at_nanos(bad_fp, now_nanos).is_err());

    // Unsorted / duplicate expected_failed_identities fail closed.
    let mut dup_hashes = build_ci_admit_input(
        "c-dup-hash",
        "p-1",
        &head,
        "cargo-test",
        "alice",
        600,
        2,
        600,
        now_unix,
        1,
    );
    let h0 = dup_hashes.ci_guard.expected_failed_identities[0].clone();
    dup_hashes.ci_guard.expected_failed_identities.push(h0);
    assert!(AdmitAutoReviseRunRequest::try_new_ci_at_nanos(dup_hashes, now_nanos).is_err());

    // Grace below minimum (60s).
    let bad_grace = build_ci_admit_input(
        "c-1",
        "p-1",
        &head,
        "cargo-test",
        "alice",
        10,
        2,
        600,
        now_unix,
        1,
    );
    assert!(AdmitAutoReviseRunRequest::try_new_ci_at_nanos(bad_grace, now_nanos).is_err());

    // Blank owner.
    let bad_owner = build_ci_admit_input(
        "c-2",
        "p-1",
        &head,
        "cargo-test",
        "   ",
        600,
        2,
        600,
        now_unix,
        1,
    );
    assert!(AdmitAutoReviseRunRequest::try_new_ci_at_nanos(bad_owner, now_nanos).is_err());

    // Empty or non-64-hex failing check identities.
    let mut empty_hashes = build_ci_admit_input(
        "c-3",
        "p-1",
        &head,
        "cargo-test",
        "alice",
        600,
        2,
        600,
        now_unix,
        1,
    );
    empty_hashes.ci_guard.expected_failed_identities.clear();
    assert!(AdmitAutoReviseRunRequest::try_new_ci_at_nanos(empty_hashes, now_nanos).is_err());

    let mut bad_hash = build_ci_admit_input(
        "c-4",
        "p-1",
        &head,
        "cargo-test",
        "alice",
        600,
        2,
        600,
        now_unix,
        1,
    );
    bad_hash.ci_guard.expected_failed_identities = vec!["not-a-sha256".to_owned()];
    assert!(AdmitAutoReviseRunRequest::try_new_ci_at_nanos(bad_hash, now_nanos).is_err());

    // Tampered batch_key not matching canonical ci_revise_batch_key.
    let mut bad_batch = build_ci_admit_input(
        "c-5",
        "p-1",
        &head,
        "cargo-test",
        "alice",
        600,
        2,
        600,
        now_unix,
        1,
    );
    bad_batch.batch_key = "forged-batch-key".to_owned();
    assert!(AdmitAutoReviseRunRequest::try_new_ci_at_nanos(bad_batch, now_nanos).is_err());

    // Non-queued initial stage.
    let mut bad_stage = build_ci_admit_input(
        "c-6",
        "p-1",
        &head,
        "cargo-test",
        "alice",
        600,
        2,
        600,
        now_unix,
        1,
    );
    bad_stage.run_req.initial_stage = "coding".to_owned();
    assert!(AdmitAutoReviseRunRequest::try_new_ci_at_nanos(bad_stage, now_nanos).is_err());
}

#[tokio::test]
async fn ci_revise_admit_happy_path_idempotency_restart_durability_cap_and_cooldown() {
    let (_dir, db, writer, mut conn) = setup().await;
    let reg = demo_registry();
    let head1 = "1".repeat(40);
    let head2 = "2".repeat(40);
    let head3 = "3".repeat(40);
    let created = "2026-12-30T10:00:00Z";
    let fail1_ts = "2026-12-30T10:00:00.500Z";
    let obs1_ts = "2026-12-30T10:05:00Z";
    let t1_dt = parse_strict_rfc3339_utc("2026-12-30T10:10:00.500Z").unwrap(); // exact 600s grace
    let t1_unix = t1_dt.unix_timestamp();
    let t1_nanos = t1_dt.unix_timestamp_nanos();

    db.mutations().clock().pin(Some(t1_dt));
    seed_parent_pr_with_binding(&db, &mut conn, "parent-42", &head1, created).await;
    seed_clean_owner_fb(&db, "parent-42", &head1, "alice", obs1_ts).await;
    seed_failing_ci_obs(&db, "parent-42", &head1, obs1_ts, "cargo-test", fail1_ts).await;

    // 1. Commit a real Active sweep first so durable authorization exists, then
    //    admit atomically (inheriting parent Paseo binding and consuming the
    //    single-use authorization).
    let (seq1, sweep1_at, props1) = commit_real_active_sweep(&db, &reg, t1_dt).await;
    assert_eq!(seq1, 1);
    assert_eq!(sweep1_at, t1_unix);
    assert_eq!(props1.len(), 1);

    let request = || {
        AdmitAutoReviseRunRequest::try_new_ci_at_nanos(
            build_ci_admit_input(
                "child-1",
                "parent-42",
                &head1,
                "cargo-test",
                "alice",
                600,
                2,
                600,
                t1_unix,
                seq1,
            ),
            t1_nanos,
        )
        .unwrap()
    };
    close_writer(writer).await;
    drop(db);
    pending_close::assert_held_after_restart(&_dir, &mut conn, "parent-42", 42, BRANCH, request)
        .await;
    let (db, writer) = OrderUpWriteDb::open(&_dir.path().join("runs.sqlite3"), 32, None)
        .await
        .unwrap();
    db.mutations().clock().pin(Some(t1_dt));
    let req1 = request();
    let out1 = db.admit_auto_revise_run(req1).await.unwrap();
    assert!(matches!(
        out1,
        AutoReviseAdmitOutcome::Queued(ref q) if q.newly_inserted && q.run_id == "child-1"
    ));
    assert_eq!(count_child_runs(&mut conn, "parent-42").await, 1);

    // Single-use authorization must have been consumed atomically in the same transaction.
    let exp_after_1 = ExpediterState::try_parse_str(
        db.read_handle()
            .collect_expediter_inputs(&reg)
            .await
            .unwrap()
            .existing_state_raw_text
            .as_deref(),
        None,
    )
    .unwrap();
    assert!(exp_after_1.pending_active_proposals.is_empty());

    let child_row = db
        .read_handle()
        .run_by_id("child-1")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(child_row.stage, "queued");
    assert_eq!(child_row.feedback_parent.as_deref(), Some("parent-42"));
    let inherited = db
        .read_handle()
        .paseo_binding_for_run("child-1")
        .await
        .unwrap()
        .expect("inherited binding");
    assert_eq!(inherited.conversation_agent_id, "agent-parent-42");
    assert!(inherited.submission_id.starts_with("auto-revise:"));

    let parent_after = db
        .read_handle()
        .run_by_id("parent-42")
        .await
        .unwrap()
        .unwrap();
    assert!(
        parent_after
            .summary
            .contains("Expediter auto-queued CI revision")
            && parent_after.summary.contains("child-1"),
        "expected CI revision summary on parent, got: {}",
        parent_after.summary
    );

    // 2. Mark child-1 closed, delete pr_auto_revise_state (simulating restart + state reset),
    //    and confirm BOTH planner (`collect_expediter_inputs`) AND writer (`admit_auto_revise_run`)
    //    reconstruct the handled batch from durable `runs` without duplicating work!
    sqlx::query("UPDATE runs SET stage = 'closed' WHERE id = 'child-1'")
        .execute(&mut conn)
        .await
        .unwrap();
    sqlx::query("DELETE FROM settings WHERE key = ?")
        .bind(PR_AUTO_REVISE_SETTING_KEY)
        .execute(&mut conn)
        .await
        .unwrap();

    let inputs_after_reset = db
        .read_handle()
        .collect_expediter_inputs(&reg)
        .await
        .unwrap();
    let p_input = inputs_after_reset
        .run_inputs
        .iter()
        .find(|r| r.run_id == "parent-42")
        .unwrap();
    assert!(
        p_input.ci_revise_batch_handled,
        "durable runs history must mark CI batch already handled after ledger deletion"
    );
    let active_cfg = ExpediterConfig {
        mode: ExpediterMode::Active,
        pr_ci_grace_secs: 600,
        ..Default::default()
    };
    let plan_after_reset = evaluate_expediter_sweep(
        &inputs_after_reset.run_inputs,
        &BTreeMap::new(),
        &active_cfg,
        false,
        t1_dt,
    );
    assert!(
        plan_after_reset.proposals.is_empty(),
        "already-handled CI batch must not re-plan in Active mode after restart"
    );

    seed_active_auth_for_test(&db, 2, "parent-42", &head1, "cargo-test", t1_unix + 700).await;
    let repeat_req = AdmitAutoReviseRunRequest::try_new_ci_at_nanos(
        build_ci_admit_input(
            "child-1-dup",
            "parent-42",
            &head1,
            "cargo-test",
            "alice",
            600,
            2,
            600,
            t1_unix + 700,
            2,
        ),
        i128::from(t1_unix + 700) * 1_000_000_000,
    )
    .unwrap();
    assert_eq!(
        db.admit_auto_revise_run(repeat_req).await.unwrap(),
        AutoReviseAdmitOutcome::AlreadyHandled
    );
    assert_eq!(count_child_runs(&mut conn, "parent-42").await, 1);

    // 3. New head within cooldown (t1 + 100s < 600s cooldown) -> Cooldown.
    let fail2_ts = "2026-12-30T10:01:00Z";
    let obs2_ts = "2026-12-30T10:11:00Z";
    db.update_run_fields(UpdateRunFieldsRequest {
        run_id: "parent-42".to_owned(),
        published_head: Some(head2.clone()),
        head: Some(head2.clone()),
        ..Default::default()
    })
    .await
    .unwrap();
    seed_clean_owner_fb(&db, "parent-42", &head2, "alice", obs2_ts).await;
    seed_failing_ci_obs(&db, "parent-42", &head2, obs2_ts, "cargo-clippy", fail2_ts).await;

    let t2_early_dt = parse_strict_rfc3339_utc("2026-12-30T10:12:00Z").unwrap();
    db.mutations().clock().pin(Some(t2_early_dt));
    seed_active_auth_for_test(
        &db,
        3,
        "parent-42",
        &head2,
        "cargo-clippy",
        t2_early_dt.unix_timestamp(),
    )
    .await;
    let cd_req = AdmitAutoReviseRunRequest::try_new_ci_at_nanos(
        build_ci_admit_input(
            "child-2-early",
            "parent-42",
            &head2,
            "cargo-clippy",
            "alice",
            600,
            2,
            600,
            t2_early_dt.unix_timestamp(),
            3,
        ),
        t2_early_dt.unix_timestamp_nanos(),
    )
    .unwrap();
    assert!(matches!(
        db.admit_auto_revise_run(cd_req).await.unwrap(),
        AutoReviseAdmitOutcome::Cooldown(_)
    ));
    assert_eq!(count_child_runs(&mut conn, "parent-42").await, 1);

    // 4. After cooldown expires -> real Active sweep + admission queues child-2 (2 == cap).
    let t2_ok_dt = parse_strict_rfc3339_utc("2026-12-30T10:25:00Z").unwrap();
    db.mutations().clock().pin(Some(t2_ok_dt));
    let (seq2, _sweep2_at, props2) = commit_real_active_sweep(&db, &reg, t2_ok_dt).await;
    assert_eq!(props2.len(), 1);
    let req2 = AdmitAutoReviseRunRequest::try_new_ci_at_nanos(
        build_ci_admit_input(
            "child-2",
            "parent-42",
            &head2,
            "cargo-clippy",
            "alice",
            600,
            2,
            600,
            t2_ok_dt.unix_timestamp(),
            seq2,
        ),
        t2_ok_dt.unix_timestamp_nanos(),
    )
    .unwrap();
    assert!(matches!(
        db.admit_auto_revise_run(req2).await.unwrap(),
        AutoReviseAdmitOutcome::Queued(ref q) if q.newly_inserted && q.run_id == "child-2"
    ));
    assert_eq!(count_child_runs(&mut conn, "parent-42").await, 2);

    // 5. Third head hits CapReached even if child-2 is closed and pr_auto_revise_state is deleted.
    sqlx::query("UPDATE runs SET stage = 'closed' WHERE id = 'child-2'")
        .execute(&mut conn)
        .await
        .unwrap();
    sqlx::query("DELETE FROM settings WHERE key = ?")
        .bind(PR_AUTO_REVISE_SETTING_KEY)
        .execute(&mut conn)
        .await
        .unwrap();
    let fail3_ts = "2026-12-30T10:30:00Z";
    let obs3_ts = "2026-12-30T10:40:00Z";
    db.update_run_fields(UpdateRunFieldsRequest {
        run_id: "parent-42".to_owned(),
        published_head: Some(head3.clone()),
        head: Some(head3.clone()),
        ..Default::default()
    })
    .await
    .unwrap();
    seed_clean_owner_fb(&db, "parent-42", &head3, "alice", obs3_ts).await;
    seed_failing_ci_obs(&db, "parent-42", &head3, obs3_ts, "cargo-fmt", fail3_ts).await;

    let inputs_at_cap = db
        .read_handle()
        .collect_expediter_inputs(&reg)
        .await
        .unwrap();
    let cap_input = inputs_at_cap
        .run_inputs
        .iter()
        .find(|r| r.run_id == "parent-42")
        .unwrap();
    assert!(
        cap_input.auto_revise_cap_reached,
        "durable runs count must enforce per-PR cap even when pr_auto_revise_state was deleted"
    );

    let t3_dt = parse_strict_rfc3339_utc("2026-12-30T10:45:00Z").unwrap();
    db.mutations().clock().pin(Some(t3_dt));
    seed_active_auth_for_test(
        &db,
        seq2 + 1,
        "parent-42",
        &head3,
        "cargo-fmt",
        t3_dt.unix_timestamp(),
    )
    .await;
    let req3 = AdmitAutoReviseRunRequest::try_new_ci_at_nanos(
        build_ci_admit_input(
            "child-3",
            "parent-42",
            &head3,
            "cargo-fmt",
            "alice",
            600,
            2,
            600,
            t3_dt.unix_timestamp(),
            seq2 + 1,
        ),
        t3_dt.unix_timestamp_nanos(),
    )
    .unwrap();
    assert!(matches!(
        db.admit_auto_revise_run(req3).await.unwrap(),
        AutoReviseAdmitOutcome::CapReached(ref c) if c.queued == 2 && c.cap == 2
    ));
    assert_eq!(count_child_runs(&mut conn, "parent-42").await, 2);

    close_writer(writer).await;
}

#[tokio::test]
async fn ci_revise_admit_denials_fail_closed_with_zero_writes() {
    let (_dir, db, writer, mut conn) = setup().await;
    let head = "a".repeat(40);
    let created = "2026-12-30T10:00:00Z";
    let fail_ts = "2026-12-30T10:00:00.500Z";
    let obs_ts = "2026-12-30T10:05:00Z";
    let ok_dt = parse_strict_rfc3339_utc("2026-12-30T10:10:00.500Z").unwrap();
    db.mutations().clock().pin(Some(ok_dt));

    seed_parent_pr_with_binding(&db, &mut conn, "parent-deny", &head, created).await;
    seed_clean_owner_fb(&db, "parent-deny", &head, "alice", obs_ts).await;
    seed_failing_ci_obs(&db, "parent-deny", &head, obs_ts, "cargo-test", fail_ts).await;
    seed_active_auth_for_test(
        &db,
        1,
        "parent-deny",
        &head,
        "cargo-test",
        ok_dt.unix_timestamp(),
    )
    .await;

    let make_req = |cid: &str, now_dt: time::OffsetDateTime| {
        let mut inp = build_ci_admit_input(
            cid,
            "parent-deny",
            &head,
            "cargo-test",
            "alice",
            600,
            3,
            600,
            now_dt.unix_timestamp(),
            1,
        );
        inp.ci_guard.expected_last_sweep_at = ok_dt.unix_timestamp();
        AdmitAutoReviseRunRequest::try_new_ci_at_nanos(inp, now_dt.unix_timestamp_nanos()).unwrap()
    };

    // 1. 1ns before exact fractional grace -> ParentStale.
    let too_early = parse_strict_rfc3339_utc("2026-12-30T10:10:00.499999999Z").unwrap();
    assert_eq!(
        db.admit_auto_revise_run(make_req("d-early", too_early))
            .await
            .unwrap(),
        AutoReviseAdmitOutcome::ParentStale
    );

    // 2. Active execution_hold -> HoldActive; duplicate-key malformed hold -> HoldUnreadable.
    sqlx::query("INSERT OR REPLACE INTO settings(key, value) VALUES ('execution_hold', ?)")
        .bind(r#"{"enabled":true,"reason":"ops hold"}"#)
        .execute(&mut conn)
        .await
        .unwrap();
    assert_eq!(
        db.admit_auto_revise_run(make_req("d-hold", ok_dt))
            .await
            .unwrap(),
        AutoReviseAdmitOutcome::HoldActive
    );
    sqlx::query("INSERT OR REPLACE INTO settings(key, value) VALUES ('execution_hold', ?)")
        .bind(r#"{"enabled":true,"enabled":false}"#)
        .execute(&mut conn)
        .await
        .unwrap();
    assert!(matches!(
        db.admit_auto_revise_run(make_req("d-hold-dup", ok_dt))
            .await
            .unwrap(),
        AutoReviseAdmitOutcome::HoldUnreadable(_)
    ));
    sqlx::query("DELETE FROM settings WHERE key = 'execution_hold'")
        .execute(&mut conn)
        .await
        .unwrap();

    // 3. Corrupt / duplicate-key pr_auto_revise_state -> LedgerUnreadable.
    sqlx::query("INSERT OR REPLACE INTO settings(key, value) VALUES (?, ?)")
        .bind(PR_AUTO_REVISE_SETTING_KEY)
        .bind(r#"{"prs":{},"prs":{}}"#)
        .execute(&mut conn)
        .await
        .unwrap();
    assert!(matches!(
        db.admit_auto_revise_run(make_req("d-ledger", ok_dt))
            .await
            .unwrap(),
        AutoReviseAdmitOutcome::LedgerUnreadable(_)
    ));
    sqlx::query("DELETE FROM settings WHERE key = ?")
        .bind(PR_AUTO_REVISE_SETTING_KEY)
        .execute(&mut conn)
        .await
        .unwrap();

    // 4. pr_watch taint -> ParentStale.
    sqlx::query("INSERT OR REPLACE INTO settings(key, value) VALUES (?, ?)")
        .bind(PR_WATCH_OBSERVATIONS_TAINTED_KEY)
        .bind(r#"{"tainted":true}"#)
        .execute(&mut conn)
        .await
        .unwrap();
    assert_eq!(
        db.admit_auto_revise_run(make_req("d-taint", ok_dt))
            .await
            .unwrap(),
        AutoReviseAdmitOutcome::ParentStale
    );
    sqlx::query("DELETE FROM settings WHERE key = ?")
        .bind(PR_WATCH_OBSERVATIONS_TAINTED_KEY)
        .execute(&mut conn)
        .await
        .unwrap();

    // 5. Pending PR branch update intent -> ParentStale.
    let intent_key = pending_pr_branch_update_key("parent-deny", 1);
    let reg = demo_registry();
    db.create_pending_pr_branch_update(PendingPrBranchUpdate {
        run_id: "parent-deny".to_owned(),
        attempt: 1,
        target_id: "demo".to_owned(),
        profile_hash: reg.targets["demo"].digest(),
        repository: "acme/demo".to_owned(),
        pr_number: 42,
        pr_url: PR_URL.to_owned(),
        branch: BRANCH.to_owned(),
        base_branch: "main".to_owned(),
        previous_head: head.clone(),
        expected_base_oid: "b".repeat(40),
        expected_is_draft: false,
        actor_owner: "alice".to_owned(),
        server_id: "srv_test".to_owned(),
        conversation_agent_id: "agent-parent-42".to_owned(),
        submission_id: "sub-intent-42".to_owned(),
        status: PendingPrBranchUpdateStatus::Pending,
        observed_head: None,
        reason: None,
    })
    .await
    .unwrap();
    assert_eq!(
        db.admit_auto_revise_run(make_req("d-intent", ok_dt))
            .await
            .unwrap(),
        AutoReviseAdmitOutcome::ParentStale
    );
    sqlx::query("DELETE FROM settings WHERE key = ?")
        .bind(&intent_key)
        .execute(&mut conn)
        .await
        .unwrap();

    // 6. Pending owner question on parent -> ParentStale.
    db.create_run_question(CreateRunQuestionRequest {
        question_id: Some("q-block-42".to_owned()),
        run_id: "parent-deny".to_owned(),
        attempt: 1,
        worker_agent_id: Some("worker-42".to_owned()),
        prompt: "Should we keep compatibility?".to_owned(),
    })
    .await
    .unwrap();
    assert_eq!(
        db.admit_auto_revise_run(make_req("d-question", ok_dt))
            .await
            .unwrap(),
        AutoReviseAdmitOutcome::ParentStale
    );
    sqlx::query("DELETE FROM run_questions WHERE run_id = 'parent-deny'")
        .execute(&mut conn)
        .await
        .unwrap();

    // 7. Parent summary indicating unknown write outcome -> ParentStale.
    sqlx::query("UPDATE runs SET summary = 'Delivery outcome unknown after PR write.' WHERE id = 'parent-deny'")
        .execute(&mut conn)
        .await
        .unwrap();
    assert_eq!(
        db.admit_auto_revise_run(make_req("d-unknown-write", ok_dt))
            .await
            .unwrap(),
        AutoReviseAdmitOutcome::ParentStale
    );
    sqlx::query("UPDATE runs SET summary = 'PR #42 open.' WHERE id = 'parent-deny'")
        .execute(&mut conn)
        .await
        .unwrap();

    // 8. Owner CHANGES_REQUESTED or wrong owner -> ParentStale.
    sqlx::query("UPDATE pr_owner_feedback SET reviews = ? WHERE run_id = 'parent-deny'")
        .bind(
            json!([{ "id": 77, "state": "CHANGES_REQUESTED", "body": "Fix", "comments": [] }])
                .to_string(),
        )
        .execute(&mut conn)
        .await
        .unwrap();
    assert_eq!(
        db.admit_auto_revise_run(make_req("d-owner-cr", ok_dt))
            .await
            .unwrap(),
        AutoReviseAdmitOutcome::ParentStale
    );
    sqlx::query(
        "UPDATE pr_owner_feedback SET reviews = '[]', owner = 'bob' WHERE run_id = 'parent-deny'",
    )
    .execute(&mut conn)
    .await
    .unwrap();
    assert_eq!(
        db.admit_auto_revise_run(make_req("d-wrong-owner", ok_dt))
            .await
            .unwrap(),
        AutoReviseAdmitOutcome::ParentStale
    );
    sqlx::query("UPDATE pr_owner_feedback SET owner = 'alice' WHERE run_id = 'parent-deny'")
        .execute(&mut conn)
        .await
        .unwrap();

    // 9. Legacy CI row missing `name_hash` or mismatched check set -> ParentStale.
    sqlx::query("UPDATE pr_ci_observations SET checks = ? WHERE run_id = 'parent-deny'")
        .bind(json!({ "101": { "name": "cargo-test", "completed": fail_ts, "active_failure": true } }).to_string())
        .execute(&mut conn)
        .await
        .unwrap();
    assert_eq!(
        db.admit_auto_revise_run(make_req("d-no-hash", ok_dt))
            .await
            .unwrap(),
        AutoReviseAdmitOutcome::ParentStale
    );
    sqlx::query("UPDATE pr_ci_observations SET checks = ? WHERE run_id = 'parent-deny'")
        .bind(
            json!({
                "101": {
                    "name": "cargo-test",
                    "name_hash": ci_check_identity("cargo-test"),
                    "completed": fail_ts,
                    "active_failure": true,
                    "url": "https://example.invalid/check/101"
                }
            })
            .to_string(),
        )
        .execute(&mut conn)
        .await
        .unwrap();

    // 10. Active land_queue row with NULL run_id matching case-insensitive (repo, pr_number) -> LandQueueActive;
    //     corrupt land_queue row with blank/contradictory pr_url -> ParentStale.
    sqlx::query(
        "INSERT INTO land_queue(repository, target_id, pr_number, pr_url, branch, base_branch, queued_head, run_id, state, queued_at, updated_at)
         VALUES ('ACME/DEMO', 'demo', 42, ?, ?, 'main', ?, NULL, 'queued', ?, ?)",
    )
    .bind(PR_URL)
    .bind(BRANCH)
    .bind(&head)
    .bind(created)
    .bind(created)
    .execute(&mut conn)
    .await
    .unwrap();
    assert_eq!(
        db.admit_auto_revise_run(make_req("d-lq", ok_dt))
            .await
            .unwrap(),
        AutoReviseAdmitOutcome::LandQueueActive("queued".to_owned())
    );
    sqlx::query("UPDATE land_queue SET pr_url = 'https://github.com/other/repo/pull/999'")
        .execute(&mut conn)
        .await
        .unwrap();
    assert_eq!(
        db.admit_auto_revise_run(make_req("d-lq-corrupt", ok_dt))
            .await
            .unwrap(),
        AutoReviseAdmitOutcome::ParentStale
    );
    sqlx::query("DELETE FROM land_queue")
        .execute(&mut conn)
        .await
        .unwrap();

    // 11. Active conflicting coding run on same branch -> ConflictingRun.
    let reg = demo_registry();
    let profile = &reg.targets["demo"];
    db.insert_run_with_repository(
        InsertRunRequest {
            run_id: Some("conflict-1".to_owned()),
            issue_id: -42999,
            identifier: "DEMO-CONFLICT".to_owned(),
            title: "Active revision".to_owned(),
            instructions: "Working.".to_owned(),
            fingerprint: "fp-conflict-1".to_owned(),
            target_id: "demo".to_owned(),
            profile_hash: profile.digest(),
            stage_id: String::new(),
            stage_hash: None,
            stage_spec: None,
            task_spec: None,
            feedback_parent: None,
            attach_kind: None,
            initial_stage: "coding".to_owned(),
            initial_summary: "Coding.".to_owned(),
        },
        profile.repository.clone(),
        profile.trusted_forge_authority(),
    )
    .await
    .unwrap();
    db.update_run_fields(UpdateRunFieldsRequest {
        run_id: "conflict-1".to_owned(),
        published_branch: Some(BRANCH.to_owned()),
        ..Default::default()
    })
    .await
    .unwrap();
    assert!(matches!(
        db.admit_auto_revise_run(make_req("d-conflict", ok_dt))
            .await
            .unwrap(),
        AutoReviseAdmitOutcome::ConflictingRun(ref c) if c.run_id == "conflict-1"
    ));
    // Verification can finish while forge inspection is in flight.
    sqlx::query("UPDATE runs SET stage = 'ready' WHERE id = 'conflict-1'")
        .execute(&mut conn)
        .await
        .unwrap();
    assert!(matches!(
        db.admit_auto_revise_run(make_req("d-conflict-ready", ok_dt))
            .await
            .unwrap(),
        AutoReviseAdmitOutcome::ConflictingRun(ref c) if c.run_id == "conflict-1"
    ));
    sqlx::query("DELETE FROM runs WHERE id = 'conflict-1'")
        .execute(&mut conn)
        .await
        .unwrap();

    // Confirm ZERO child runs, ZERO ledger rows, and ZERO parent CI events across all denials!
    assert_eq!(count_child_runs(&mut conn, "parent-deny").await, 0);
    let ledger_row: Option<String> = sqlx::query_scalar("SELECT value FROM settings WHERE key = ?")
        .bind(PR_AUTO_REVISE_SETTING_KEY)
        .fetch_optional(&mut conn)
        .await
        .unwrap();
    assert!(ledger_row.is_none());

    // 12. Clean control at exact fractional grace boundary (now - completed == 600s) succeeds!
    assert!(matches!(
        db.admit_auto_revise_run(make_req("ok-control", ok_dt))
            .await
            .unwrap(),
        AutoReviseAdmitOutcome::Queued(ref q) if q.newly_inserted && q.run_id == "ok-control"
    ));
    assert_eq!(count_child_runs(&mut conn, "parent-deny").await, 1);

    // Ensure AutoReviseLedger::try_parse_str rejects duplicate keys.
    assert!(AutoReviseLedger::try_parse_str(Some(r#"{"prs":{},"prs":{}}"#)).is_err());

    close_writer(writer).await;
}

#[tokio::test]
async fn active_sweep_and_action_audit_persistence_no_shadow_replay_and_concurrent_mode_switch() {
    let (_dir, db, writer, mut conn) = setup().await;
    let now_unix = 1_798_000_000i64;
    let active_cfg = ExpediterConfig {
        mode: ExpediterMode::Active,
        ..Default::default()
    };

    // 1. RecordExpediterSweepRequest rejects unsupported actions in Active mode.
    let bad_plan = ExpediterSweepPlan {
        proposals: vec![ExpediterProposal {
            fingerprint: "fp-nudge".to_owned(),
            run_id: "run-1".to_owned(),
            identifier: "DEMO-1".to_owned(),
            target_id: "demo".to_owned(),
            drive_state: ThreadDriveState::Driving,
            action: ExpediterActionKind::NudgeOrInspect,
            reason: "Stalled.".to_owned(),
            pr_url: None,
            proposed_at: now_unix,
            owner_brief: None,
        }],
        ..Default::default()
    };
    assert!(
        RecordExpediterSweepRequest::try_new(RecordExpediterSweepInput {
            observed_thread: None,
            config: active_cfg.clone(),
            plan: bad_plan,
            terminal_runs_count: 0,
            now_unix,
            target_policies: BTreeMap::new(),
            pass_heads: Default::default(),
        })
        .is_err()
    );

    // 2. Seed an existing Shadow ledger with historical shadow proposals, then record an Active sweep.
    let mut prior_shadow = ExpediterState::default();
    prior_shadow.recent_proposals.push(ExpediterProposal {
        fingerprint: "legacy-shadow-fp".to_owned(),
        run_id: "legacy-run".to_owned(),
        identifier: "DEMO-OLD".to_owned(),
        target_id: "demo".to_owned(),
        drive_state: ThreadDriveState::WaitingExternal,
        action: ExpediterActionKind::EnqueueReviseForCi,
        reason: "Historical shadow proposal.".to_owned(),
        pr_url: Some(PR_URL.to_owned()),
        proposed_at: now_unix - 1_000,
        owner_brief: None,
    });
    db.set_setting(
        WORKSTREAM_EXPEDITER_SETTING_KEY.to_owned(),
        serde_json::to_value(&prior_shadow).unwrap(),
    )
    .await
    .unwrap();

    let sweep_req = RecordExpediterSweepRequest::try_new(RecordExpediterSweepInput {
        observed_thread: None,
        config: active_cfg.clone(),
        plan: ExpediterSweepPlan::default(),
        terminal_runs_count: 0,
        now_unix,
        target_policies: BTreeMap::new(),
        pass_heads: Default::default(),
    })
    .unwrap();
    let rec = match db.record_expediter_sweep(sweep_req).await.unwrap() {
        ExpediterSweepOutcome::Recorded(r) => r,
        other => panic!("expected Recorded, got {other:?}"),
    };
    assert_eq!(rec.state.config.mode, ExpediterMode::Active);
    assert!(rec.new_proposals.is_empty());
    assert_eq!(rec.state.recent_proposals.len(), 1);
    assert!(rec
        .state
        .last_summary
        .as_deref()
        .unwrap()
        .contains("active: 0 executed, 0 deferred, 0 failed"));

    // 3. RecordExpediterActionsRequest rejects invalid mode, zero sweep identity,
    //    or missing/extraneous spawned_run_id.
    assert!(
        RecordExpediterActionsRequest::try_new(RecordExpediterActionsInput {
            config: ExpediterConfig::default(), // Shadow
            expected_sweep_seq: rec.state.sweep_seq,
            expected_last_sweep_at: now_unix,
            actions: vec![ExpediterActionRecord {
                fingerprint: "fp-a".to_owned(),
                run_id: "r-1".to_owned(),
                identifier: "DEMO-1".to_owned(),
                target_id: "demo".to_owned(),
                pr_url: Some(PR_URL.to_owned()),
                action: ExpediterActionKind::EnqueueReviseForCi,
                outcome: ExpediterActionOutcome::Deferred,
                detail: "Deferred.".to_owned(),
                spawned_run_id: None,
                recorded_at: now_unix,
            }],
        })
        .is_err()
    );
    assert!(
        RecordExpediterActionsRequest::try_new(RecordExpediterActionsInput {
            config: active_cfg.clone(),
            expected_sweep_seq: 0,
            expected_last_sweep_at: now_unix,
            actions: vec![ExpediterActionRecord {
                fingerprint: "fp-seq0".to_owned(),
                run_id: "r-1".to_owned(),
                identifier: "DEMO-1".to_owned(),
                target_id: "demo".to_owned(),
                pr_url: Some(PR_URL.to_owned()),
                action: ExpediterActionKind::EnqueueReviseForCi,
                outcome: ExpediterActionOutcome::Deferred,
                detail: "Deferred.".to_owned(),
                spawned_run_id: None,
                recorded_at: now_unix,
            }],
        })
        .is_err()
    );
    assert!(
        RecordExpediterActionsRequest::try_new(RecordExpediterActionsInput {
            config: active_cfg.clone(),
            expected_sweep_seq: rec.state.sweep_seq,
            expected_last_sweep_at: now_unix,
            actions: vec![ExpediterActionRecord {
                fingerprint: "fp-b".to_owned(),
                run_id: "r-1".to_owned(),
                identifier: "DEMO-1".to_owned(),
                target_id: "demo".to_owned(),
                pr_url: Some(PR_URL.to_owned()),
                action: ExpediterActionKind::EnqueueReviseForCi,
                outcome: ExpediterActionOutcome::Executed,
                detail: "Queued.".to_owned(),
                spawned_run_id: None, // invalid: Executed requires spawned_run_id
                recorded_at: now_unix,
            }],
        })
        .is_err()
    );

    // 4. Valid action audit batch persists for the exact originating sweep,
    //    scrubs secrets, updates last_summary, and caps at MAX_RECENT_ACTIONS.
    let mut actions = Vec::new();
    for i in 0..20 {
        actions.push(ExpediterActionRecord {
            fingerprint: format!("fp-exec-{i}"),
            run_id: format!("r-{i}"),
            identifier: format!("DEMO-{i}"),
            target_id: "demo".to_owned(),
            pr_url: Some(format!("https://user:secret@github.com/acme/demo/pull/{i}")),
            action: ExpediterActionKind::EnqueueReviseForCi,
            outcome: ExpediterActionOutcome::Executed,
            detail: format!("Queued child-{i} with ghp_1234567890abcdefghijklmnopqrstuvwxyz"),
            spawned_run_id: Some(format!("child-{i}")),
            recorded_at: now_unix + i,
        });
    }
    let req_a1 = RecordExpediterActionsRequest::try_new(RecordExpediterActionsInput {
        config: active_cfg.clone(),
        expected_sweep_seq: rec.state.sweep_seq,
        expected_last_sweep_at: now_unix,
        actions,
    })
    .unwrap();
    let updated = db
        .record_expediter_actions(req_a1)
        .await
        .unwrap()
        .expect("recorded in Active mode");
    assert_eq!(updated.recent_actions.len(), 20);
    assert!(updated.recent_actions[0]
        .pr_url
        .as_deref()
        .is_some_and(|u| !u.contains("secret")));
    assert!(!updated.recent_actions[0].detail.contains("ghp_"));
    assert!(updated
        .last_summary
        .as_deref()
        .unwrap()
        .contains("active: 20 executed, 0 deferred, 0 failed"));

    // ExpediterSummary in Active mode must report mode=Active and pending_proposals_count=0
    // (never extrapolating historical shadow recent_proposals).
    let summary = ExpediterSummary::from_state(&updated, now_unix + 10);
    assert_eq!(summary.mode, ExpediterMode::Active);
    assert_eq!(summary.pending_proposals_count, 0);
    assert!(summary.drive_counts.is_some());

    // Record a newer sweep (sweep_seq = 2); a late outcome batch from sweep_seq = 1
    // MUST return Ok(None) without overwriting sweep_seq = 2's summary or recent_actions!
    let sweep2_at = now_unix + 15;
    let sweep2_req = RecordExpediterSweepRequest::try_new(RecordExpediterSweepInput {
        observed_thread: None,
        config: active_cfg.clone(),
        plan: ExpediterSweepPlan::default(),
        terminal_runs_count: 0,
        now_unix: sweep2_at,
        target_policies: BTreeMap::new(),
        pass_heads: Default::default(),
    })
    .unwrap();
    let rec2 = match db.record_expediter_sweep(sweep2_req).await.unwrap() {
        ExpediterSweepOutcome::Recorded(r) => r,
        other => panic!("expected Recorded sweep 2, got {other:?}"),
    };
    assert_eq!(rec2.state.sweep_seq, rec.state.sweep_seq + 1);
    let summary_sweep2 = rec2.state.last_summary.clone();

    let stale_sweep1_audit = RecordExpediterActionsRequest::try_new(RecordExpediterActionsInput {
        config: active_cfg.clone(),
        expected_sweep_seq: rec.state.sweep_seq,
        expected_last_sweep_at: now_unix,
        actions: vec![ExpediterActionRecord {
            fingerprint: "fp-superseded".to_owned(),
            run_id: "r-superseded".to_owned(),
            identifier: "DEMO-OLD".to_owned(),
            target_id: "demo".to_owned(),
            pr_url: Some(PR_URL.to_owned()),
            action: ExpediterActionKind::EnqueueReviseForCi,
            outcome: ExpediterActionOutcome::Failed,
            detail: "Late failure from sweep 1.".to_owned(),
            spawned_run_id: None,
            recorded_at: sweep2_at,
        }],
    })
    .unwrap();
    assert!(
        db.record_expediter_actions(stale_sweep1_audit)
            .await
            .unwrap()
            .is_none(),
        "late action audit from superseded sweep 1 must no-op"
    );
    let stored_after_superseded_raw: String =
        sqlx::query_scalar("SELECT value FROM settings WHERE key = ?")
            .bind(WORKSTREAM_EXPEDITER_SETTING_KEY)
            .fetch_one(&mut conn)
            .await
            .unwrap();
    let stored_after_superseded =
        ExpediterState::try_parse_str(Some(&stored_after_superseded_raw), None).unwrap();
    assert_eq!(stored_after_superseded.last_summary, summary_sweep2);
    assert!(!stored_after_superseded
        .recent_actions
        .iter()
        .any(|a| a.run_id == "r-superseded"));

    // Add 15 more deferred actions on current sweep 2 -> capped at MAX_RECENT_ACTIONS (30).
    let mut more = Vec::new();
    for i in 20..35 {
        more.push(ExpediterActionRecord {
            fingerprint: format!("fp-def-{i}"),
            run_id: format!("r-{i}"),
            identifier: format!("DEMO-{i}"),
            target_id: "demo".to_owned(),
            pr_url: Some(PR_URL.to_owned()),
            action: ExpediterActionKind::EnqueueReviseForCi,
            outcome: ExpediterActionOutcome::Deferred,
            detail: "Deferred: hold active.".to_owned(),
            spawned_run_id: None,
            recorded_at: sweep2_at + i,
        });
    }
    let req_a2 = RecordExpediterActionsRequest::try_new(RecordExpediterActionsInput {
        config: active_cfg.clone(),
        expected_sweep_seq: rec2.state.sweep_seq,
        expected_last_sweep_at: sweep2_at,
        actions: more,
    })
    .unwrap();
    let capped = db
        .record_expediter_actions(req_a2)
        .await
        .unwrap()
        .expect("recorded second batch");
    assert_eq!(capped.recent_actions.len(), MAX_RECENT_ACTIONS);
    assert!(capped
        .last_summary
        .as_deref()
        .unwrap()
        .contains("active: 0 executed, 15 deferred, 0 failed"));

    // 5. Concurrent switch away from Active (`off`) before `record_expediter_actions`
    //    must fail closed (`Ok(None)`) without overwriting the stored `off` state!
    let mut off_state = capped.clone();
    off_state.config.mode = ExpediterMode::Off;
    sqlx::query("INSERT OR REPLACE INTO settings(key, value) VALUES (?, ?)")
        .bind(WORKSTREAM_EXPEDITER_SETTING_KEY)
        .bind(serde_json::to_string(&off_state).unwrap())
        .execute(&mut conn)
        .await
        .unwrap();

    let late_req = RecordExpediterActionsRequest::try_new(RecordExpediterActionsInput {
        config: active_cfg,
        expected_sweep_seq: rec2.state.sweep_seq,
        expected_last_sweep_at: sweep2_at,
        actions: vec![ExpediterActionRecord {
            fingerprint: "fp-late".to_owned(),
            run_id: "r-late".to_owned(),
            identifier: "DEMO-LATE".to_owned(),
            target_id: "demo".to_owned(),
            pr_url: Some(PR_URL.to_owned()),
            action: ExpediterActionKind::EnqueueReviseForCi,
            outcome: ExpediterActionOutcome::Deferred,
            detail: "Late audit.".to_owned(),
            spawned_run_id: None,
            recorded_at: sweep2_at + 100,
        }],
    })
    .unwrap();
    assert!(
        db.record_expediter_actions(late_req)
            .await
            .unwrap()
            .is_none(),
        "concurrent mode switch away from Active must no-op without mutating stored state"
    );
    let stored_raw: String = sqlx::query_scalar("SELECT value FROM settings WHERE key = ?")
        .bind(WORKSTREAM_EXPEDITER_SETTING_KEY)
        .fetch_one(&mut conn)
        .await
        .unwrap();
    let stored = ExpediterState::try_parse_str(Some(&stored_raw), None).unwrap();
    assert_eq!(stored.config.mode, ExpediterMode::Off);
    assert!(!stored.recent_actions.iter().any(|a| a.run_id == "r-late"));

    // Verify stored schema has no unexpected rows.
    let row = sqlx::query("SELECT COUNT(*) AS c FROM runs")
        .fetch_one(&mut conn)
        .await
        .unwrap();
    assert_eq!(row.get::<i64, _>("c"), 0);

    close_writer(writer).await;
}

#[tokio::test]
async fn ci_revise_writer_enforces_active_sweep_authorization_single_use_and_rejects_a_to_b_drift()
{
    let (_dir, db, writer, mut conn) = setup().await;
    let reg = demo_registry();
    let head = "d".repeat(40);
    let created = "2026-12-30T10:00:00Z";
    let fail_a_ts = "2026-12-30T10:00:00Z";
    let obs_a_ts = "2026-12-30T10:05:00Z";
    let t1_dt = parse_strict_rfc3339_utc("2026-12-30T10:15:00Z").unwrap();
    let t1_unix = t1_dt.unix_timestamp();
    let t1_nanos = t1_dt.unix_timestamp_nanos();

    db.mutations().clock().pin(Some(t1_dt));
    seed_parent_pr_with_binding(&db, &mut conn, "parent-auth", &head, created).await;
    seed_clean_owner_fb(&db, "parent-auth", &head, "alice", obs_a_ts).await;
    seed_failing_ci_obs(&db, "parent-auth", &head, obs_a_ts, "check-a", fail_a_ts).await;

    // 1. Absent workstream_expediter setting -> AuthorizationStale with ZERO mutations
    //    (even when max_cap == 1 and an earlier closed revision exists so CapReached
    //    would otherwise write cap_notified into pr_auto_revise_state).
    let no_sweep_req = AdmitAutoReviseRunRequest::try_new_ci_at_nanos(
        build_ci_admit_input(
            "child-no-sweep",
            "parent-auth",
            &head,
            "check-a",
            "alice",
            600,
            1,
            600,
            t1_unix,
            1,
        ),
        t1_nanos,
    )
    .unwrap();
    assert_eq!(
        db.admit_auto_revise_run(no_sweep_req).await.unwrap(),
        AutoReviseAdmitOutcome::AuthorizationStale
    );
    assert_eq!(count_child_runs(&mut conn, "parent-auth").await, 0);
    let ledger_none: Option<String> =
        sqlx::query_scalar("SELECT value FROM settings WHERE key = ?")
            .bind(PR_AUTO_REVISE_SETTING_KEY)
            .fetch_optional(&mut conn)
            .await
            .unwrap();
    assert!(ledger_none.is_none());

    // 2. Corrupt / duplicate-key workstream_expediter -> AuthorizationStale with zero writes.
    sqlx::query("INSERT OR REPLACE INTO settings(key, value) VALUES (?, ?)")
        .bind(WORKSTREAM_EXPEDITER_SETTING_KEY)
        .bind(r#"{"config":{"mode":"active"},"config":{"mode":"off"}}"#)
        .execute(&mut conn)
        .await
        .unwrap();
    let corrupt_exp_req = AdmitAutoReviseRunRequest::try_new_ci_at_nanos(
        build_ci_admit_input(
            "child-corrupt-exp",
            "parent-auth",
            &head,
            "check-a",
            "alice",
            600,
            2,
            600,
            t1_unix,
            1,
        ),
        t1_nanos,
    )
    .unwrap();
    assert_eq!(
        db.admit_auto_revise_run(corrupt_exp_req).await.unwrap(),
        AutoReviseAdmitOutcome::AuthorizationStale
    );
    sqlx::query("DELETE FROM settings WHERE key = ?")
        .bind(WORKSTREAM_EXPEDITER_SETTING_KEY)
        .execute(&mut conn)
        .await
        .unwrap();

    // 3. Commit real Active sweep 1 authorizing check-a.
    let (seq1, sweep1_at, props1) = commit_real_active_sweep(&db, &reg, t1_dt).await;
    assert_eq!(seq1, 1);
    assert_eq!(sweep1_at, t1_unix);
    assert_eq!(props1.len(), 1);

    // 3a. A->B drift: DB observation changes to valid grace-elapsed check-b on the
    //     SAME PR and head while sweep 1 authorized check-a.
    let obs_b_ts = "2026-12-30T10:15:01Z";
    seed_failing_ci_obs(&db, "parent-auth", &head, obs_b_ts, "check-b", fail_a_ts).await;
    let t1b_dt = parse_strict_rfc3339_utc("2026-12-30T10:15:02Z").unwrap();
    db.mutations().clock().pin(Some(t1b_dt));

    // Trying to reconstruct and admit check-b under sweep 1 fails AuthorizationStale!
    let mut b_under_a_inp = build_ci_admit_input(
        "child-b-under-a",
        "parent-auth",
        &head,
        "check-b",
        "alice",
        600,
        2,
        600,
        t1b_dt.unix_timestamp(),
        seq1,
    );
    b_under_a_inp.ci_guard.expected_last_sweep_at = sweep1_at;
    let b_under_a_req = AdmitAutoReviseRunRequest::try_new_ci_at_nanos(
        b_under_a_inp,
        t1b_dt.unix_timestamp_nanos(),
    )
    .unwrap();
    assert_eq!(
        db.admit_auto_revise_run(b_under_a_req).await.unwrap(),
        AutoReviseAdmitOutcome::AuthorizationStale
    );

    // Trying to admit original check-a while live DB holds check-b fails ParentStale!
    let mut stale_a_inp = build_ci_admit_input(
        "child-stale-a",
        "parent-auth",
        &head,
        "check-a",
        "alice",
        600,
        2,
        600,
        t1b_dt.unix_timestamp(),
        seq1,
    );
    stale_a_inp.ci_guard.expected_last_sweep_at = sweep1_at;
    let stale_a_req =
        AdmitAutoReviseRunRequest::try_new_ci_at_nanos(stale_a_inp, t1b_dt.unix_timestamp_nanos())
            .unwrap();
    assert_eq!(
        db.admit_auto_revise_run(stale_a_req).await.unwrap(),
        AutoReviseAdmitOutcome::ParentStale
    );
    assert_eq!(count_child_runs(&mut conn, "parent-auth").await, 0);

    // Restore check-a observation for remaining sweep-1 authorization checks.
    seed_failing_ci_obs(
        &db,
        "parent-auth",
        &head,
        "2026-12-30T10:15:03Z",
        "check-a",
        fail_a_ts,
    )
    .await;
    let t1c_dt = parse_strict_rfc3339_utc("2026-12-30T10:15:04Z").unwrap();
    db.mutations().clock().pin(Some(t1c_dt));

    // 3b. Wrong expected_last_sweep_at -> AuthorizationStale.
    let mut wrong_ts_inp = build_ci_admit_input(
        "child-wrong-ts",
        "parent-auth",
        &head,
        "check-a",
        "alice",
        600,
        2,
        600,
        t1c_dt.unix_timestamp(),
        seq1,
    );
    wrong_ts_inp.ci_guard.expected_last_sweep_at = sweep1_at + 1;
    let wrong_ts_req =
        AdmitAutoReviseRunRequest::try_new_ci_at_nanos(wrong_ts_inp, t1c_dt.unix_timestamp_nanos())
            .unwrap();
    assert_eq!(
        db.admit_auto_revise_run(wrong_ts_req).await.unwrap(),
        AutoReviseAdmitOutcome::AuthorizationStale
    );

    // 3c. Mode switched to Shadow or Off mid-dispatch -> AuthorizationStale AND
    //     late action audit returns Ok(None) preserving switched state!
    let saved_active_raw: String = sqlx::query_scalar("SELECT value FROM settings WHERE key = ?")
        .bind(WORKSTREAM_EXPEDITER_SETTING_KEY)
        .fetch_one(&mut conn)
        .await
        .unwrap();
    for switched_mode in [ExpediterMode::Shadow, ExpediterMode::Off] {
        let mut switched = ExpediterState::try_parse_str(Some(&saved_active_raw), None).unwrap();
        switched.config.mode = switched_mode;
        sqlx::query("INSERT OR REPLACE INTO settings(key, value) VALUES (?, ?)")
            .bind(WORKSTREAM_EXPEDITER_SETTING_KEY)
            .bind(serde_json::to_string(&switched).unwrap())
            .execute(&mut conn)
            .await
            .unwrap();

        let mut req_inp = build_ci_admit_input(
            "child-mode-switch",
            "parent-auth",
            &head,
            "check-a",
            "alice",
            600,
            2,
            600,
            t1c_dt.unix_timestamp(),
            seq1,
        );
        req_inp.ci_guard.expected_last_sweep_at = sweep1_at;
        let req =
            AdmitAutoReviseRunRequest::try_new_ci_at_nanos(req_inp, t1c_dt.unix_timestamp_nanos())
                .unwrap();
        assert_eq!(
            db.admit_auto_revise_run(req).await.unwrap(),
            AutoReviseAdmitOutcome::AuthorizationStale
        );

        let late_audit = RecordExpediterActionsRequest::try_new(RecordExpediterActionsInput {
            config: ExpediterConfig {
                mode: ExpediterMode::Active,
                ..Default::default()
            },
            expected_sweep_seq: seq1,
            expected_last_sweep_at: sweep1_at,
            actions: vec![ExpediterActionRecord {
                fingerprint: props1[0].fingerprint.clone(),
                run_id: "parent-auth".to_owned(),
                identifier: "DEMO-42".to_owned(),
                target_id: "demo".to_owned(),
                pr_url: Some(PR_URL.to_owned()),
                action: ExpediterActionKind::EnqueueReviseForCi,
                outcome: ExpediterActionOutcome::Deferred,
                detail: "Late audit after mode switch.".to_owned(),
                spawned_run_id: None,
                recorded_at: t1c_dt.unix_timestamp(),
            }],
        })
        .unwrap();
        assert!(db
            .record_expediter_actions(late_audit)
            .await
            .unwrap()
            .is_none());
    }

    // Restore sweep 1 active state, then commit superseding sweep 2 (simulating
    // restart / subsequent sweep revoking unconsumed sweep 1 authorization).
    sqlx::query("INSERT OR REPLACE INTO settings(key, value) VALUES (?, ?)")
        .bind(WORKSTREAM_EXPEDITER_SETTING_KEY)
        .bind(&saved_active_raw)
        .execute(&mut conn)
        .await
        .unwrap();
    let t2_dt = parse_strict_rfc3339_utc("2026-12-30T10:16:00Z").unwrap();
    db.mutations().clock().pin(Some(t2_dt));
    let (seq2, _sweep2_at, props2) = commit_real_active_sweep(&db, &reg, t2_dt).await;
    assert_eq!(seq2, 2);
    assert!(
        props2.is_empty(),
        "sweep 2 within proposal cooldown must not re-authorize check-a"
    );
    let mut superseded_inp = build_ci_admit_input(
        "child-superseded",
        "parent-auth",
        &head,
        "check-a",
        "alice",
        600,
        2,
        600,
        t2_dt.unix_timestamp(),
        seq1,
    );
    superseded_inp.ci_guard.expected_last_sweep_at = sweep1_at;
    let superseded_req = AdmitAutoReviseRunRequest::try_new_ci_at_nanos(
        superseded_inp,
        t2_dt.unix_timestamp_nanos(),
    )
    .unwrap();
    assert_eq!(
        db.admit_auto_revise_run(superseded_req).await.unwrap(),
        AutoReviseAdmitOutcome::AuthorizationStale
    );
    assert_eq!(count_child_runs(&mut conn, "parent-auth").await, 0);

    // 4. Positive control: after default proposal cooldown expires (3600s), real Active
    //    sweep 3 issues a fresh single-use authorization for check-a -> Queued,
    //    pending_active_proposals is atomically cleared, and immediate replay
    //    returns AuthorizationStale even if the child row is removed.
    let obs_t3_ts = "2026-12-30T11:15:00Z";
    seed_clean_owner_fb(&db, "parent-auth", &head, "alice", obs_t3_ts).await;
    seed_failing_ci_obs(&db, "parent-auth", &head, obs_t3_ts, "check-a", fail_a_ts).await;
    let t3_dt = parse_strict_rfc3339_utc("2026-12-30T11:20:00Z").unwrap();
    db.mutations().clock().pin(Some(t3_dt));
    let (seq3, sweep3_at, props3) = commit_real_active_sweep(&db, &reg, t3_dt).await;
    assert_eq!(seq3, 3);
    assert_eq!(props3.len(), 1);

    let mut ok_inp = build_ci_admit_input(
        "child-ok-auth",
        "parent-auth",
        &head,
        "check-a",
        "alice",
        600,
        2,
        600,
        t3_dt.unix_timestamp(),
        seq3,
    );
    ok_inp.ci_guard.expected_last_sweep_at = sweep3_at;
    let ok_req =
        AdmitAutoReviseRunRequest::try_new_ci_at_nanos(ok_inp, t3_dt.unix_timestamp_nanos())
            .unwrap();
    assert!(matches!(
        db.admit_auto_revise_run(ok_req).await.unwrap(),
        AutoReviseAdmitOutcome::Queued(ref q) if q.newly_inserted && q.run_id == "child-ok-auth"
    ));
    assert_eq!(count_child_runs(&mut conn, "parent-auth").await, 1);

    let state_after_ok = ExpediterState::try_parse_str(
        db.read_handle()
            .collect_expediter_inputs(&reg)
            .await
            .unwrap()
            .existing_state_raw_text
            .as_deref(),
        None,
    )
    .unwrap();
    assert!(
        state_after_ok.pending_active_proposals.is_empty(),
        "single-use authorization must be consumed atomically on admission"
    );

    // Even if the child row and auto-revise ledger are wiped, replaying sweep 3's
    // already-consumed authorization MUST fail closed with AuthorizationStale.
    sqlx::query("DELETE FROM runs WHERE id = 'child-ok-auth'")
        .execute(&mut conn)
        .await
        .unwrap();
    sqlx::query("DELETE FROM settings WHERE key = ?")
        .bind(PR_AUTO_REVISE_SETTING_KEY)
        .execute(&mut conn)
        .await
        .unwrap();
    let mut replay_inp = build_ci_admit_input(
        "child-replay-auth",
        "parent-auth",
        &head,
        "check-a",
        "alice",
        600,
        2,
        600,
        t3_dt.unix_timestamp(),
        seq3,
    );
    replay_inp.ci_guard.expected_last_sweep_at = sweep3_at;
    let replay_req =
        AdmitAutoReviseRunRequest::try_new_ci_at_nanos(replay_inp, t3_dt.unix_timestamp_nanos())
            .unwrap();
    assert_eq!(
        db.admit_auto_revise_run(replay_req).await.unwrap(),
        AutoReviseAdmitOutcome::AuthorizationStale
    );
    assert_eq!(count_child_runs(&mut conn, "parent-auth").await, 0);

    close_writer(writer).await;
}
