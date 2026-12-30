//! Integration tests for the consuming typestate validator and write-time
//! guarded reconciliation of `pending_coder_cleanup` records left by legacy
//! local-cook attempts rejected before coder launch (`OUOSS-79`).

use std::path::Path;

use order_up_core::model::{invalid_cook_attempt_message, AttemptCeiling, LOCAL_COOK_MAX_ATTEMPT};
use order_up_core::needs_you::{NeedsYouResolution, Superseded};
use order_up_db::{
    CheckoutCheckOutcome, CoderLookupObservation, InsertRunRequest, OrderUpWriteDb,
    RecordAttemptEventRequest, RecordCodingSessionRequest, RecordRoundRequest,
    RecordRunCheckpointRequest, RecordRunEventRequest, RecordWorkerSessionRequest,
    SessionCheckOutcome, UnlaunchedCookCandidate, UnlaunchedOverLimitCleanupOutcome,
    UnlaunchedOverLimitCleanupProof, UpdateRunFieldsRequest,
};
use serde_json::json;
use sole_writer::Writer;
use sqlx::SqlitePool;
use tempfile::TempDir;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

async fn close_writer(writer: Writer) {
    let shutdown = CancellationToken::new();
    shutdown.cancel();
    writer.run(shutdown).await.unwrap();
}

struct SeededLegacyRun {
    run_id: String,
    attempt: i64,
    session: String,
}

async fn mint_valid_proof(
    db: &OrderUpWriteDb,
    cook_root: &Path,
    case: &SeededLegacyRun,
) -> UnlaunchedOverLimitCleanupProof {
    let entry = db
        .pending_coder_cleanups()
        .await
        .unwrap()
        .into_iter()
        .find(|r| r.session == case.session)
        .expect("pending_coder_cleanup row must exist");
    let coding = db
        .coding_session(&case.run_id, case.attempt)
        .await
        .unwrap()
        .expect("coding_sessions row must exist");
    let candidate =
        UnlaunchedCookCandidate::prepare(AttemptCeiling::LocalCook, cook_root, &entry, &coding)
            .expect("eligible candidate must prepare");
    let awaiting = match candidate.verify_db_and_absent_checkout(db).await.unwrap() {
        CheckoutCheckOutcome::ReadyForLookup(next) => next,
        other => panic!("expected ReadyForLookup, got {other:?}"),
    };
    match awaiting
        .verify_session_and_recheck_checkout(|_, _| async { CoderLookupObservation::Absent })
        .await
    {
        SessionCheckOutcome::Verified(proof) => proof,
        other => panic!("expected Verified proof, got {other:?}"),
    }
}

async fn seed_closed_legacy_unlaunched_run(
    db: &OrderUpWriteDb,
    pool: &SqlitePool,
    issue_id: i64,
    attempt: i64,
    provider: &str,
    model: &str,
    failure_summary: &str,
) -> SeededLegacyRun {
    let session = Uuid::new_v4().to_string();
    let inserted = db
        .insert_run(InsertRunRequest {
            run_id: None,
            issue_id,
            identifier: format!("SYN-{issue_id}"),
            title: format!("Synthetic over-limit attempt {attempt}"),
            instructions: "Synthetic test fixture.".to_owned(),
            fingerprint: format!("fp-{issue_id}"),
            target_id: "demo".to_owned(),
            profile_hash: "prof-1".to_owned(),
            stage_id: String::new(),
            stage_hash: Some("stage-1".to_owned()),
            stage_spec: None,
            task_spec: None,
            feedback_parent: None,
            attach_kind: None,
            initial_stage: "queued".to_owned(),
            initial_summary: "Queued".to_owned(),
        })
        .await
        .unwrap();
    let run_id = inserted.run_id;

    // Seed a prior attempt 1 checkpoint to verify reconciliation preserves it.
    db.record_run_checkpoint(RecordRunCheckpointRequest {
        id: None,
        run_id: run_id.clone(),
        attempt: 1,
        created_at: None,
        trigger: "verify_fail".to_owned(),
        storage_kind: "local_patch".to_owned(),
        base_sha: "1".repeat(40),
        head_sha: Some("2".repeat(40)),
        tree_sha: Some("3".repeat(40)),
        patch_path: Some(format!("/tmp/synthetic-{run_id}-att1.patch")),
        remote_branch: None,
        buzz_channel_id: None,
        buzz_thread_root: None,
        buzz_agent_pubkey: None,
        buzz_sandbox_name: None,
        buzz_checkpoint_key: None,
        buzz_checkpoint_src: None,
        provider: Some(provider.to_owned()),
        model: Some(model.to_owned()),
        profile_hash: "prof-1".to_owned(),
        stage_hash: Some("stage-1".to_owned()),
        fingerprint: format!("fp-{issue_id}"),
        changed_paths: vec!["src/lib.rs".to_owned()],
        diffstat: Some("1 file changed".to_owned()),
        progress_json: "{}".to_owned(),
        verification_status: "valid".to_owned(),
        invalidation_reason: None,
        verified_at: Some("2026-12-26T10:00:00+00:00".to_owned()),
    })
    .await
    .unwrap();

    // Advance legacy raw attempt counter directly to `attempt` (pre-OUOSS-43 state).
    sqlx::query("UPDATE runs SET attempt = ?, stage = 'queued', agent_id = NULL WHERE id = ?")
        .bind(attempt)
        .bind(&run_id)
        .execute(pool)
        .await
        .unwrap();

    db.record_run_event(RecordRunEventRequest {
        run_id: run_id.clone(),
        stage: "preparing".to_owned(),
        summary: "Preparing clean checkout of `main`.".to_owned(),
        stamp: Some("2026-12-26T15:10:08+00:00".to_owned()),
        notice: Some("queued".to_owned()),
        emit_outbox: false,
    })
    .await
    .unwrap();

    db.begin_coding_assignment(
        (provider.to_owned(), model.to_owned()),
        RecordCodingSessionRequest {
            run_id: run_id.clone(),
            attempt,
            session: session.clone(),
            base: "a".repeat(40),
            bundle: format!("/tmp/synthetic-inputs/{run_id}-{attempt}-base.bundle"),
            provider: provider.to_owned(),
            model: model.to_owned(),
            preferences_json: "{}".to_owned(),
            deadline_unix: 1_798_300_509.0,
            agent_id: None,
            coder_family: Some("synthetic".to_owned()),
        },
        RecordRoundRequest {
            run_id: run_id.clone(),
            attempt,
            round: 1,
            kind: "coder_assignment".to_owned(),
            head: None,
            started: "2026-12-26T15:10:09+00:00".to_owned(),
            finished: Some("2026-12-26T15:10:09+00:00".to_owned()),
            outcome: Some("assigned".to_owned()),
            detail: Some(
                json!({
                    "assignment_version": 1,
                    "role": "implement",
                    "session": session,
                    "coder": { "provider": provider, "model": model },
                })
                .to_string(),
            ),
            reviewer_provider: None,
        },
        None,
    )
    .await
    .unwrap()
    .expect("coding assignment commits");

    // Controller checkpoint restoration occurs before `cook_session` (valid positive attempts).
    if attempt > 0 {
        db.append_attempt_events(
            run_id.clone(),
            attempt,
            vec![RecordAttemptEventRequest {
                ts: Some("2026-12-26T15:10:09+00:00".to_owned()),
                source: "controller".to_owned(),
                kind: "checkpoint".to_owned(),
                tool_name: Some("recover".to_owned()),
                target: Some(format!("patch:/tmp/synthetic-{run_id}-att1.patch")),
                status: Some("restored".to_owned()),
                summary: "Restored verified checkpoint from attempt 1.".to_owned(),
                digest: Some("3".repeat(40)),
                source_event_id: format!("checkpoint:recover:{attempt}:synthetic"),
            }],
        )
        .await
        .unwrap();
    }

    db.record_run_event(RecordRunEventRequest {
        run_id: run_id.clone(),
        stage: "needs_you".to_owned(),
        summary: failure_summary.to_owned(),
        stamp: Some("2026-12-26T15:10:10+00:00".to_owned()),
        notice: None,
        emit_outbox: false,
    })
    .await
    .unwrap();

    let stop = order_up_db::needs_you::waiting(pool)
        .await
        .unwrap()
        .into_iter()
        .find(|stop| stop.run.id == run_id)
        .expect("seeded run must be waiting");
    assert_eq!(stop.run.attempt, attempt);
    let closed = db
        .reconcile_needs_you(
            stop,
            std::sync::Arc::new(|_| false),
            order_up_db::needs_you::Observation::Close(NeedsYouResolution::Superseded(
                Superseded {
                    replacement_run_id: Uuid::new_v4().to_string(),
                    replacement_identifier: format!("SYN-{issue_id}-NEW"),
                    replacement_stage: "pr_open".to_owned(),
                },
            )),
        )
        .await
        .unwrap();
    assert!(closed, "needs_you run must close and queue cleanup");

    SeededLegacyRun {
        run_id,
        attempt,
        session,
    }
}

#[tokio::test]
async fn unlaunched_over_limit_cleanup_reconciles_attempts_4_and_5_released_and_unreleased() {
    let tmp = TempDir::new().unwrap();
    let cook_root = tmp.path().join("cook-root");
    std::fs::create_dir_all(&cook_root).unwrap();
    let db_path = tmp.path().join("runs.sqlite3");
    let (db, writer) = OrderUpWriteDb::open(&db_path, 32, None).await.unwrap();
    let pool = SqlitePool::connect(&format!("sqlite://{}", db_path.display()))
        .await
        .unwrap();

    let a4_unreleased = seed_closed_legacy_unlaunched_run(
        &db,
        &pool,
        101,
        4,
        "provider-alpha",
        "model-a",
        &invalid_cook_attempt_message(4),
    )
    .await;
    let a4_released = seed_closed_legacy_unlaunched_run(
        &db,
        &pool,
        102,
        4,
        "provider-alpha",
        "model-a",
        &invalid_cook_attempt_message(4),
    )
    .await;
    let a5_unreleased = seed_closed_legacy_unlaunched_run(
        &db,
        &pool,
        103,
        5,
        "provider-beta",
        "model-b",
        &invalid_cook_attempt_message(5),
    )
    .await;
    let a5_released = seed_closed_legacy_unlaunched_run(
        &db,
        &pool,
        104,
        5,
        "provider-beta",
        "model-b",
        &invalid_cook_attempt_message(5),
    )
    .await;

    db.release_coder_slot(a4_released.run_id.clone(), a4_released.session.clone())
        .await
        .unwrap();
    db.release_coder_slot(a5_released.run_id.clone(), a5_released.session.clone())
        .await
        .unwrap();

    assert_eq!(db.pending_coder_cleanups().await.unwrap().len(), 4);
    assert_eq!(db.coding_slots_used().await.unwrap(), 2);

    // Also verify owner_calls evidence alone (when run_thread_events has no row).
    sqlx::query("DELETE FROM run_thread_events WHERE run_id = ?")
        .bind(&a5_unreleased.run_id)
        .execute(&pool)
        .await
        .unwrap();

    for case in [&a4_unreleased, &a4_released, &a5_unreleased, &a5_released] {
        // Mint two proofs concurrently to test write-time idempotency as well.
        let proof_first = mint_valid_proof(&db, &cook_root, case).await;
        let proof_second = mint_valid_proof(&db, &cook_root, case).await;

        let first = db
            .complete_unlaunched_over_limit_coder_cleanup(proof_first)
            .await
            .unwrap();
        assert_eq!(first, UnlaunchedOverLimitCleanupOutcome::Reconciled);

        // Idempotent when a second proof arrives after the row was already removed.
        let second = db
            .complete_unlaunched_over_limit_coder_cleanup(proof_second)
            .await
            .unwrap();
        assert_eq!(second, UnlaunchedOverLimitCleanupOutcome::Preserved);

        // Checkpoints, recovery events, coding_sessions, and run row remain intact.
        assert!(
            db.coding_session(&case.run_id, case.attempt)
                .await
                .unwrap()
                .is_some(),
            "coding_sessions must remain preserved"
        );
        assert!(
            db.latest_run_checkpoint(&case.run_id, Some(1))
                .await
                .unwrap()
                .is_some(),
            "prior checkpoint must remain preserved"
        );
        assert_eq!(
            db.list_attempt_events(&case.run_id, Some(case.attempt), 20)
                .await
                .unwrap()
                .len(),
            1,
            "recovery attempt event must remain preserved"
        );
    }

    assert!(db.pending_coder_cleanups().await.unwrap().is_empty());
    assert_eq!(db.coding_slots_used().await.unwrap(), 0);
    // Audit rows in released_coder_slots remain preserved.
    let released_count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM released_coder_slots")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(released_count, 2);

    pool.close().await;
    close_writer(writer).await;
}

#[tokio::test]
async fn unlaunched_over_limit_cleanup_validator_and_write_rechecks_reject_negative_controls() {
    let tmp = TempDir::new().unwrap();
    let cook_root = tmp.path().join("cook-root");
    std::fs::create_dir_all(&cook_root).unwrap();
    let db_path = tmp.path().join("runs.sqlite3");
    let (db, writer) = OrderUpWriteDb::open(&db_path, 32, None).await.unwrap();
    let pool = SqlitePool::connect(&format!("sqlite://{}", db_path.display()))
        .await
        .unwrap();

    // 1. Valid boundary (attempt == LOCAL_COOK_MAX_ATTEMPT == 3) rejected by prepare.
    let valid_boundary = seed_closed_legacy_unlaunched_run(
        &db,
        &pool,
        201,
        LOCAL_COOK_MAX_ATTEMPT,
        "provider-alpha",
        "model-a",
        &invalid_cook_attempt_message(LOCAL_COOK_MAX_ATTEMPT),
    )
    .await;
    let vb_entry = db
        .pending_coder_cleanups()
        .await
        .unwrap()
        .into_iter()
        .find(|r| r.session == valid_boundary.session)
        .unwrap();
    let vb_coding = db
        .coding_session(&valid_boundary.run_id, valid_boundary.attempt)
        .await
        .unwrap()
        .unwrap();
    assert!(UnlaunchedCookCandidate::prepare(
        AttemptCeiling::LocalCook,
        &cook_root,
        &vb_entry,
        &vb_coding,
    )
    .is_none());

    // 2. Non-local runtime (AttemptCeiling::Unbounded) and non-directory cook root rejected.
    let runtime_case = seed_closed_legacy_unlaunched_run(
        &db,
        &pool,
        202,
        4,
        "provider-alpha",
        "model-a",
        &invalid_cook_attempt_message(4),
    )
    .await;
    let rt_entry = db
        .pending_coder_cleanups()
        .await
        .unwrap()
        .into_iter()
        .find(|r| r.session == runtime_case.session)
        .unwrap();
    let rt_coding = db
        .coding_session(&runtime_case.run_id, runtime_case.attempt)
        .await
        .unwrap()
        .unwrap();
    assert!(UnlaunchedCookCandidate::prepare(
        AttemptCeiling::Unbounded,
        &cook_root,
        &rt_entry,
        &rt_coding,
    )
    .is_none());
    let missing_root = tmp.path().join("unmounted-cook-root");
    let missing_cand = UnlaunchedCookCandidate::prepare(
        AttemptCeiling::LocalCook,
        &missing_root,
        &rt_entry,
        &rt_coding,
    )
    .unwrap();
    assert!(matches!(
        missing_cand
            .verify_db_and_absent_checkout(&db)
            .await
            .unwrap(),
        CheckoutCheckOutcome::Uncertain
    ));

    // 3. Write-time recheck: manual hold flipped after proof issued.
    let manual_case = seed_closed_legacy_unlaunched_run(
        &db,
        &pool,
        203,
        4,
        "provider-alpha",
        "model-a",
        &invalid_cook_attempt_message(4),
    )
    .await;
    let manual_proof = mint_valid_proof(&db, &cook_root, &manual_case).await;
    db.mark_pending_coder_cleanup_manual(manual_case.session.clone())
        .await
        .unwrap();
    assert_eq!(
        db.complete_unlaunched_over_limit_coder_cleanup(manual_proof)
            .await
            .unwrap(),
        UnlaunchedOverLimitCleanupOutcome::Preserved
    );

    // 4. Write-time recheck: bound agent on pending_coder_cleanup, coding_sessions, or runs.
    let bound_pending = seed_closed_legacy_unlaunched_run(
        &db,
        &pool,
        204,
        4,
        "provider-alpha",
        "model-a",
        &invalid_cook_attempt_message(4),
    )
    .await;
    let bound_pending_proof = mint_valid_proof(&db, &cook_root, &bound_pending).await;
    sqlx::query("UPDATE pending_coder_cleanup SET agent_id = ? WHERE session = ?")
        .bind(Uuid::new_v4().to_string())
        .bind(&bound_pending.session)
        .execute(&pool)
        .await
        .unwrap();
    assert_eq!(
        db.complete_unlaunched_over_limit_coder_cleanup(bound_pending_proof)
            .await
            .unwrap(),
        UnlaunchedOverLimitCleanupOutcome::Preserved
    );

    let bound_session = seed_closed_legacy_unlaunched_run(
        &db,
        &pool,
        205,
        4,
        "provider-alpha",
        "model-a",
        &invalid_cook_attempt_message(4),
    )
    .await;
    let bound_session_proof = mint_valid_proof(&db, &cook_root, &bound_session).await;
    sqlx::query("UPDATE coding_sessions SET agent_id = ? WHERE run_id = ? AND attempt = ?")
        .bind(Uuid::new_v4().to_string())
        .bind(&bound_session.run_id)
        .bind(bound_session.attempt)
        .execute(&pool)
        .await
        .unwrap();
    assert_eq!(
        db.complete_unlaunched_over_limit_coder_cleanup(bound_session_proof)
            .await
            .unwrap(),
        UnlaunchedOverLimitCleanupOutcome::Preserved
    );

    let bound_run = seed_closed_legacy_unlaunched_run(
        &db,
        &pool,
        206,
        4,
        "provider-alpha",
        "model-a",
        &invalid_cook_attempt_message(4),
    )
    .await;
    let bound_run_proof = mint_valid_proof(&db, &cook_root, &bound_run).await;
    db.update_run_fields(UpdateRunFieldsRequest {
        run_id: bound_run.run_id.clone(),
        agent_id: Some(Uuid::new_v4().to_string()),
        ..Default::default()
    })
    .await
    .unwrap();
    assert_eq!(
        db.complete_unlaunched_over_limit_coder_cleanup(bound_run_proof)
            .await
            .unwrap(),
        UnlaunchedOverLimitCleanupOutcome::Preserved
    );

    // 5. Write-time recheck: changed session (coding_sessions.session != pending_coder_cleanup.session).
    let changed_session = seed_closed_legacy_unlaunched_run(
        &db,
        &pool,
        207,
        4,
        "provider-alpha",
        "model-a",
        &invalid_cook_attempt_message(4),
    )
    .await;
    let changed_session_proof = mint_valid_proof(&db, &cook_root, &changed_session).await;
    sqlx::query("UPDATE coding_sessions SET session = ? WHERE run_id = ? AND attempt = ?")
        .bind(Uuid::new_v4().to_string())
        .bind(&changed_session.run_id)
        .bind(changed_session.attempt)
        .execute(&pool)
        .await
        .unwrap();
    assert_eq!(
        db.complete_unlaunched_over_limit_coder_cleanup(changed_session_proof)
            .await
            .unwrap(),
        UnlaunchedOverLimitCleanupOutcome::Preserved
    );

    // 6. Missing positive pre-launch failure evidence (missing agent_id alone is insufficient).
    let missing_positive = seed_closed_legacy_unlaunched_run(
        &db,
        &pool,
        208,
        4,
        "provider-alpha",
        "model-a",
        "Preparing interrupted before completion",
    )
    .await;
    let mp_entry = db
        .pending_coder_cleanups()
        .await
        .unwrap()
        .into_iter()
        .find(|r| r.session == missing_positive.session)
        .unwrap();
    let mp_coding = db
        .coding_session(&missing_positive.run_id, missing_positive.attempt)
        .await
        .unwrap()
        .unwrap();
    let mp_cand = UnlaunchedCookCandidate::prepare(
        AttemptCeiling::LocalCook,
        &cook_root,
        &mp_entry,
        &mp_coding,
    )
    .unwrap();
    assert!(matches!(
        mp_cand.verify_db_and_absent_checkout(&db).await.unwrap(),
        CheckoutCheckOutcome::Ineligible
    ));

    // 7. Write-time recheck: worker launch recorded in run_worker_sessions.
    let worker_started = seed_closed_legacy_unlaunched_run(
        &db,
        &pool,
        209,
        4,
        "provider-alpha",
        "model-a",
        &invalid_cook_attempt_message(4),
    )
    .await;
    let worker_started_proof = mint_valid_proof(&db, &cook_root, &worker_started).await;
    db.record_worker_session(RecordWorkerSessionRequest {
        run_id: worker_started.run_id.clone(),
        attempt: worker_started.attempt,
        role: "implement".to_owned(),
        session_uuid: worker_started.session.clone(),
        agent_id: None,
        workspace_id: None,
        provider: "provider-alpha".to_owned(),
        model: "model-a".to_owned(),
        status: "starting".to_owned(),
        outcome: None,
    })
    .await
    .unwrap();
    assert_eq!(
        db.complete_unlaunched_over_limit_coder_cleanup(worker_started_proof)
            .await
            .unwrap(),
        UnlaunchedOverLimitCleanupOutcome::Preserved
    );

    // 8. Write-time recheck: reached `coding` stage in history.
    let reached_coding = seed_closed_legacy_unlaunched_run(
        &db,
        &pool,
        210,
        4,
        "provider-alpha",
        "model-a",
        &invalid_cook_attempt_message(4),
    )
    .await;
    let reached_coding_proof = mint_valid_proof(&db, &cook_root, &reached_coding).await;
    sqlx::query(
        "INSERT INTO delivery_events (run_id, attempt, stage, stamp) VALUES (?, ?, 'coding', '2026-12-26T15:10:09+00:00')",
    )
    .bind(&reached_coding.run_id)
    .bind(reached_coding.attempt)
    .execute(&pool)
    .await
    .unwrap();
    assert_eq!(
        db.complete_unlaunched_over_limit_coder_cleanup(reached_coding_proof)
            .await
            .unwrap(),
        UnlaunchedOverLimitCleanupOutcome::Preserved
    );

    // 9. Write-time recheck: empty bundle and active stage.
    let empty_bundle = seed_closed_legacy_unlaunched_run(
        &db,
        &pool,
        211,
        5,
        "provider-alpha",
        "model-a",
        &invalid_cook_attempt_message(5),
    )
    .await;
    let empty_bundle_proof = mint_valid_proof(&db, &cook_root, &empty_bundle).await;
    sqlx::query("UPDATE coding_sessions SET bundle = '' WHERE run_id = ? AND attempt = ?")
        .bind(&empty_bundle.run_id)
        .bind(empty_bundle.attempt)
        .execute(&pool)
        .await
        .unwrap();
    assert_eq!(
        db.complete_unlaunched_over_limit_coder_cleanup(empty_bundle_proof)
            .await
            .unwrap(),
        UnlaunchedOverLimitCleanupOutcome::Preserved
    );

    let active_run = seed_closed_legacy_unlaunched_run(
        &db,
        &pool,
        212,
        5,
        "provider-alpha",
        "model-a",
        &invalid_cook_attempt_message(5),
    )
    .await;
    let active_run_proof = mint_valid_proof(&db, &cook_root, &active_run).await;
    sqlx::query("UPDATE runs SET stage = 'preparing' WHERE id = ?")
        .bind(&active_run.run_id)
        .execute(&pool)
        .await
        .unwrap();
    assert_eq!(
        db.complete_unlaunched_over_limit_coder_cleanup(active_run_proof)
            .await
            .unwrap(),
        UnlaunchedOverLimitCleanupOutcome::Preserved
    );

    // 10. Malformed nonpositive attempts (0 and -1) rejected by prepare.
    for (idx, bad_attempt) in [(213_i64, 0_i64), (214_i64, -1_i64)] {
        let nonpositive = seed_closed_legacy_unlaunched_run(
            &db,
            &pool,
            idx,
            bad_attempt,
            "provider-alpha",
            "model-a",
            &invalid_cook_attempt_message(bad_attempt),
        )
        .await;
        let np_entry = db
            .pending_coder_cleanups()
            .await
            .unwrap()
            .into_iter()
            .find(|r| r.session == nonpositive.session)
            .unwrap();
        let np_coding = db
            .coding_session(&nonpositive.run_id, nonpositive.attempt)
            .await
            .unwrap()
            .unwrap();
        assert!(
            UnlaunchedCookCandidate::prepare(
                AttemptCeiling::LocalCook,
                &cook_root,
                &np_entry,
                &np_coding,
            )
            .is_none(),
            "malformed attempt {bad_attempt} must be rejected by validator"
        );
    }

    // 11. Checkout created during lookup yields Contradictory hold and persists manual=1.
    let fs_race = seed_closed_legacy_unlaunched_run(
        &db,
        &pool,
        215,
        4,
        "provider-alpha",
        "model-a",
        &invalid_cook_attempt_message(4),
    )
    .await;
    let fs_entry = db
        .pending_coder_cleanups()
        .await
        .unwrap()
        .into_iter()
        .find(|r| r.session == fs_race.session)
        .unwrap();
    let fs_coding = db
        .coding_session(&fs_race.run_id, fs_race.attempt)
        .await
        .unwrap()
        .unwrap();
    let fs_cand = UnlaunchedCookCandidate::prepare(
        AttemptCeiling::LocalCook,
        &cook_root,
        &fs_entry,
        &fs_coding,
    )
    .unwrap();
    let awaiting = match fs_cand.verify_db_and_absent_checkout(&db).await.unwrap() {
        CheckoutCheckOutcome::ReadyForLookup(next) => next,
        other => panic!("expected ReadyForLookup, got {other:?}"),
    };
    let race_dir = cook_root
        .join(&fs_race.run_id)
        .join(fs_race.attempt.to_string());
    let outcome = awaiting
        .verify_session_and_recheck_checkout(|_, _| {
            let race_dir = race_dir.clone();
            async move {
                std::fs::create_dir_all(&race_dir).unwrap();
                CoderLookupObservation::Absent
            }
        })
        .await;
    let hold = match outcome {
        SessionCheckOutcome::Contradictory(hold) => hold,
        other => panic!("expected Contradictory hold on checkout race, got {other:?}"),
    };
    db.hold_contradictory_coder_cleanup(hold).await.unwrap();
    let held_row = db
        .pending_coder_cleanups()
        .await
        .unwrap()
        .into_iter()
        .find(|r| r.session == fs_race.session)
        .unwrap();
    assert_eq!(
        held_row.manual, 1,
        "contradictory race must persist manual=1"
    );

    // 12. Combined checkout-appears-during-lookup + uncertain lookup gives checkout
    // presence precedence over transient uncertainty and persists manual=1.
    let fs_race_uncertain = seed_closed_legacy_unlaunched_run(
        &db,
        &pool,
        216,
        5,
        "provider-beta",
        "model-b",
        &invalid_cook_attempt_message(5),
    )
    .await;
    let fru_entry = db
        .pending_coder_cleanups()
        .await
        .unwrap()
        .into_iter()
        .find(|r| r.session == fs_race_uncertain.session)
        .unwrap();
    let fru_coding = db
        .coding_session(&fs_race_uncertain.run_id, fs_race_uncertain.attempt)
        .await
        .unwrap()
        .unwrap();
    let fru_cand = UnlaunchedCookCandidate::prepare(
        AttemptCeiling::LocalCook,
        &cook_root,
        &fru_entry,
        &fru_coding,
    )
    .unwrap();
    let fru_awaiting = match fru_cand.verify_db_and_absent_checkout(&db).await.unwrap() {
        CheckoutCheckOutcome::ReadyForLookup(next) => next,
        other => panic!("expected ReadyForLookup, got {other:?}"),
    };
    let fru_race_dir = cook_root
        .join(&fs_race_uncertain.run_id)
        .join(fs_race_uncertain.attempt.to_string());
    let fru_outcome = fru_awaiting
        .verify_session_and_recheck_checkout(|_, _| {
            let fru_race_dir = fru_race_dir.clone();
            async move {
                std::fs::create_dir_all(&fru_race_dir).unwrap();
                CoderLookupObservation::Uncertain
            }
        })
        .await;
    let fru_hold = match fru_outcome {
        SessionCheckOutcome::Contradictory(hold) => hold,
        other => {
            panic!("expected Contradictory hold on combined race+outage, got {other:?}")
        }
    };
    db.hold_contradictory_coder_cleanup(fru_hold).await.unwrap();
    let fru_held_row = db
        .pending_coder_cleanups()
        .await
        .unwrap()
        .into_iter()
        .find(|r| r.session == fs_race_uncertain.session)
        .unwrap();
    assert_eq!(
        fru_held_row.manual, 1,
        "combined checkout race + uncertain lookup must persist manual=1"
    );

    // All 16 negative-control cleanup rows remain preserved.
    assert_eq!(db.pending_coder_cleanups().await.unwrap().len(), 16);

    pool.close().await;
    close_writer(writer).await;
}
