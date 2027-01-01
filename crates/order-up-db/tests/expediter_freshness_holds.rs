use std::collections::{BTreeMap, BTreeSet};

use order_up_core::config::ProjectRegistry;
use order_up_core::expediter::{
    evaluate_expediter_sweep, proposal_fingerprint, DriveStateCounts, ExpediterActionKind,
    ExpediterConfig, ExpediterProposal, ExpediterSweepPlan, ExpediterTargetPolicy,
    ObservationUpsertOutcome, ThreadDriveState, TrackedRunDrive, INVALID_CI_OBSERVATION_JSON,
    INVALID_OWNER_FEEDBACK_JSON, PR_WATCH_OBSERVATIONS_TAINTED_KEY,
    WORKSTREAM_EXPEDITER_SETTING_KEY,
};
use order_up_core::pr_advance::{review_batch_key, AutoReviseLedger, PR_AUTO_REVISE_SETTING_KEY};
use order_up_core::settings::ExecutionHoldState;
use order_up_core::{parse_strict_rfc3339_utc, OrderUpError};
use order_up_db::controller_store::pending_pr_branch_update_key;
use order_up_db::{
    AdmitAutoReviseRunInput, AdmitAutoReviseRunRequest, AutoReviseAdmitOutcome,
    ExpediterSweepOutcome, InsertRunRequest, OrderUpWriteDb, OrderWriteError,
    PendingPrBranchUpdate, PendingPrBranchUpdateStatus, RecordExpediterSweepInput,
    RecordExpediterSweepRequest, UpdateRunFieldsRequest, UpsertPrCiObservationRequest,
    UpsertPrOwnerFeedbackRequest,
};
use serde_json::json;
use sole_writer::Writer;
use sqlx::{sqlite::SqliteConnectOptions, Connection, SqliteConnection};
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

struct OpenPrSeed<'a> {
    run_id: &'a str,
    issue_id: i64,
    pr_url: &'a str,
    branch: &'a str,
    head: &'a str,
    updated_rfc3339: &'a str,
}

async fn seed_open_pr_run(db: &OrderUpWriteDb, conn: &mut SqliteConnection, seed: OpenPrSeed<'_>) {
    let reg = demo_registry();
    let profile = &reg.targets["demo"];
    db.insert_run_with_repository(
        InsertRunRequest {
            run_id: Some(seed.run_id.to_owned()),
            issue_id: seed.issue_id,
            identifier: format!("DEMO-{}", seed.issue_id.abs()),
            title: format!("PR for {}", seed.run_id),
            instructions: "Test PR.".to_owned(),
            fingerprint: format!("fp-{}", seed.run_id),
            target_id: "demo".to_owned(),
            profile_hash: profile.digest(),
            stage_id: String::new(),
            stage_hash: None,
            stage_spec: None,
            task_spec: None,
            feedback_parent: None,
            attach_kind: None,
            initial_stage: "pr_open".to_owned(),
            initial_summary: "Open PR.".to_owned(),
        },
        profile.repository.clone(),
        profile.trusted_forge_authority(),
    )
    .await
    .unwrap();
    db.update_run_fields(UpdateRunFieldsRequest {
        run_id: seed.run_id.to_owned(),
        pr_url: Some(seed.pr_url.to_owned()),
        published_branch: Some(seed.branch.to_owned()),
        published_head: Some(seed.head.to_owned()),
        head: Some(seed.head.to_owned()),
        ..Default::default()
    })
    .await
    .unwrap();
    sqlx::query("UPDATE runs SET updated = ?, created = ? WHERE id = ?")
        .bind(seed.updated_rfc3339)
        .bind(seed.updated_rfc3339)
        .bind(seed.run_id)
        .execute(conn)
        .await
        .unwrap();
}

#[tokio::test]
async fn fractional_grace_and_missing_malformed_future_evidence_across_reader_and_writer() {
    let (_dir, db, writer, mut conn) = setup().await;
    let reg = demo_registry();
    let cfg = ExpediterConfig::default(); // pr_ci_grace_secs = 600
    let head = "1".repeat(40);
    let pr_url = "https://github.com/acme/demo/pull/101";
    let old_updated = "2026-12-30T04:00:00Z";
    seed_open_pr_run(
        &db,
        &mut conn,
        OpenPrSeed {
            run_id: "r-frac",
            issue_id: -101,
            pr_url,
            branch: "order-up/frac-101",
            head: &head,
            updated_rfc3339: old_updated,
        },
    )
    .await;

    let fail_ts = "2026-12-30T10:00:00.900Z";
    db.upsert_pr_ci_observation(UpsertPrCiObservationRequest {
        run_id: "r-frac".to_owned(),
        attempt: 1,
        head: head.clone(),
        pr_url: pr_url.to_owned(),
        observed: fail_ts.to_owned(),
        checks_json: json!({
            "10": {
                "name": "cargo-test",
                "completed": fail_ts,
                "active_failure": true
            }
        })
        .to_string(),
    })
    .await
    .unwrap();

    let inputs = db
        .read_handle()
        .collect_expediter_inputs(&reg)
        .await
        .unwrap();
    let before = parse_strict_rfc3339_utc("2026-12-30T10:10:00.100Z").unwrap();
    let boundary = parse_strict_rfc3339_utc("2026-12-30T10:10:00.900Z").unwrap();

    // 599.2s elapsed: MUST withhold proposal even though whole seconds differ by 600.
    let plan_before =
        evaluate_expediter_sweep(&inputs.run_inputs, &BTreeMap::new(), &cfg, false, before);
    assert!(
        plan_before.proposals.is_empty(),
        "withhold 600s grace at 10:10:00.100Z for 10:00:00.900Z failure"
    );

    // Exact 600.0s boundary: eligible and accepted by writer.
    let plan_at =
        evaluate_expediter_sweep(&inputs.run_inputs, &BTreeMap::new(), &cfg, false, boundary);
    assert_eq!(plan_at.proposals.len(), 1);
    assert_eq!(
        plan_at.proposals[0].action,
        ExpediterActionKind::EnqueueReviseForCi
    );

    let req = RecordExpediterSweepRequest::try_new_at_nanos(
        RecordExpediterSweepInput {
            observed_thread: None,
            config: cfg.clone(),
            plan: plan_at.clone(),
            terminal_runs_count: 0,
            now_unix: boundary.unix_timestamp(),
            target_policies: ExpediterTargetPolicy::map_from_registry(&reg),
            pass_heads: Default::default(),
        },
        boundary.unix_timestamp_nanos(),
    )
    .unwrap();
    let ExpediterSweepOutcome::Recorded(rec) = db.record_expediter_sweep(req).await.unwrap() else {
        panic!("expected Recorded sweep");
    };
    assert_eq!(rec.new_proposals.len(), 1);

    // Missing/null/malformed `completed` on active failure MUST NOT substitute `observed`
    // or fall back to old `runs.updated`, and MUST suppress clean-CI proposals too.
    for (idx, checks_json) in [
        r#"{"10":{"name":"cargo-test","active_failure":true}}"#,
        r#"{"10":{"name":"cargo-test","completed":null,"active_failure":true}}"#,
        r#"{"10":{"name":"cargo-test","completed":"2026-12-30X10:00:00Z","active_failure":true}}"#,
    ]
    .into_iter()
    .enumerate()
    {
        let obs = format!("2026-12-30T10:00:0{}Z", idx + 2);
        db.upsert_pr_ci_observation(UpsertPrCiObservationRequest {
            run_id: "r-frac".to_owned(),
            attempt: 1,
            head: head.clone(),
            pr_url: pr_url.to_owned(),
            observed: obs,
            checks_json: checks_json.to_owned(),
        })
        .await
        .unwrap();
        let in_bad = db
            .read_handle()
            .collect_expediter_inputs(&reg)
            .await
            .unwrap();
        let r = in_bad
            .run_inputs
            .iter()
            .find(|r| r.run_id == "r-frac")
            .unwrap();
        assert!(
            r.ci_observation_invalid,
            "expected invalid for {checks_json}"
        );
        let p =
            evaluate_expediter_sweep(&in_bad.run_inputs, &BTreeMap::new(), &cfg, false, boundary);
        assert!(p.proposals.is_empty());
    }

    // Future check completion masked by an older failure MUST NOT make old work eligible.
    db.upsert_pr_ci_observation(UpsertPrCiObservationRequest {
        run_id: "r-frac".to_owned(),
        attempt: 1,
        head: head.clone(),
        pr_url: pr_url.to_owned(),
        observed: "2026-12-30T10:00:10Z".to_owned(),
        checks_json: json!({
            "10": {"name": "older-check", "completed": "2026-12-30T09:00:00Z", "active_failure": true},
            "11": {"name": "future-check", "completed": "2026-12-30T10:15:00Z", "active_failure": true}
        })
        .to_string(),
    })
    .await
    .unwrap();
    let in_future = db
        .read_handle()
        .collect_expediter_inputs(&reg)
        .await
        .unwrap();
    let plan_future = evaluate_expediter_sweep(
        &in_future.run_inputs,
        &BTreeMap::new(),
        &cfg,
        false,
        boundary,
    );
    assert!(plan_future.proposals.is_empty());

    // Malformed `runs.updated` MUST NOT fall back to old `runs.created`.
    sqlx::query("UPDATE runs SET updated = 'not-a-date' WHERE id = 'r-frac'")
        .execute(&mut conn)
        .await
        .unwrap();
    db.upsert_pr_ci_observation(UpsertPrCiObservationRequest {
        run_id: "r-frac".to_owned(),
        attempt: 1,
        head,
        pr_url: pr_url.to_owned(),
        observed: "2026-12-30T10:00:20Z".to_owned(),
        checks_json: "{}".to_owned(),
    })
    .await
    .unwrap();
    let in_bad_upd = db
        .read_handle()
        .collect_expediter_inputs(&reg)
        .await
        .unwrap();
    let bad_upd_run = in_bad_upd
        .run_inputs
        .iter()
        .find(|r| r.run_id == "r-frac")
        .unwrap();
    assert!(bad_upd_run.updated_invalid);
    let plan_bad_upd = evaluate_expediter_sweep(
        &in_bad_upd.run_inputs,
        &BTreeMap::new(),
        &cfg,
        false,
        boundary,
    );
    assert!(plan_bad_upd.proposals.is_empty());

    close_writer(writer).await;
}

#[tokio::test]
async fn observation_writer_enforces_strict_timestamps_equal_second_conflicts_and_corrupt_recovery()
{
    let (_dir, db, writer, mut conn) = setup().await;
    let reg = demo_registry();
    let head = "2".repeat(40);
    let pr_url = "https://github.com/acme/demo/pull/102";
    seed_open_pr_run(
        &db,
        &mut conn,
        OpenPrSeed {
            run_id: "r-obs",
            issue_id: -102,
            pr_url,
            branch: "order-up/obs-102",
            head: &head,
            updated_rfc3339: "2026-12-30T04:00:00Z",
        },
    )
    .await;

    // 1. Reject malformed `observed` timestamps at both observation writers.
    for bad_obs in [
        "",
        "not-a-timestamp",
        "2026-12-30X10:00:00Z",
        " 2026-12-30T10:00:00Z",
        "2026-12-30T23:59:60Z",
        "2026-12-30T10:00:00.1234567891Z",
    ] {
        assert!(db
            .upsert_pr_ci_observation(UpsertPrCiObservationRequest {
                run_id: "r-obs".to_owned(),
                attempt: 1,
                head: head.clone(),
                pr_url: pr_url.to_owned(),
                observed: bad_obs.to_owned(),
                checks_json: "{}".to_owned(),
            })
            .await
            .is_err());
        assert!(db
            .upsert_pr_owner_feedback(UpsertPrOwnerFeedbackRequest {
                run_id: "r-obs".to_owned(),
                attempt: 1,
                head: head.clone(),
                pr_url: pr_url.to_owned(),
                owner: "operator".to_owned(),
                observed: bad_obs.to_owned(),
                reviews_json: "[]".to_owned(),
            })
            .await
            .is_err());
    }

    // 1b. Reject empty, short, and 40-byte non-hex heads at `advance_pr_watch_published_head`
    // without mutating `runs.published_head`.
    let non_hex_40 = "z".repeat(40);
    for bad_head in ["", "abc", non_hex_40.as_str()] {
        let err = db
            .advance_pr_watch_published_head(
                "r-obs".to_owned(),
                1,
                Some(head.clone()),
                Some(head.clone()),
                bad_head.to_owned(),
            )
            .await
            .expect_err("malformed head must be rejected");
        assert!(
            matches!(err, OrderWriteError::Domain(OrderUpError::InvalidData(_))),
            "expected InvalidData for bad head {bad_head:?}, got {err:?}"
        );
    }
    assert_eq!(
        db.read_handle()
            .run_by_id("r-obs")
            .await
            .unwrap()
            .unwrap()
            .published_head
            .as_deref(),
        Some(head.as_str())
    );

    // 2. Seed valid CI and owner feedback at 10:00:00.100Z -> Accepted.
    assert_eq!(
        db.upsert_pr_ci_observation(UpsertPrCiObservationRequest {
            run_id: "r-obs".to_owned(),
            attempt: 1,
            head: head.clone(),
            pr_url: pr_url.to_owned(),
            observed: "2026-12-30T10:00:00.100Z".to_owned(),
            checks_json: "{}".to_owned(),
        })
        .await
        .unwrap(),
        ObservationUpsertOutcome::Accepted
    );
    assert_eq!(
        db.upsert_pr_owner_feedback(UpsertPrOwnerFeedbackRequest {
            run_id: "r-obs".to_owned(),
            attempt: 1,
            head: head.clone(),
            pr_url: pr_url.to_owned(),
            owner: "operator".to_owned(),
            observed: "2026-12-30T10:00:00.100Z".to_owned(),
            reviews_json: "[]".to_owned(),
        })
        .await
        .unwrap(),
        ObservationUpsertOutcome::Accepted
    );

    // 3. Unmatched run (wrong head / unknown run), identical tie in the same UTC second
    // (different offset), and strictly older observations return exact typed outcomes.
    assert_eq!(
        db.upsert_pr_ci_observation(UpsertPrCiObservationRequest {
            run_id: "r-obs".to_owned(),
            attempt: 1,
            head: "9".repeat(40),
            pr_url: pr_url.to_owned(),
            observed: "2026-12-30T10:00:05Z".to_owned(),
            checks_json: "{}".to_owned(),
        })
        .await
        .unwrap(),
        ObservationUpsertOutcome::UnmatchedRun
    );
    assert_eq!(
        db.upsert_pr_owner_feedback(UpsertPrOwnerFeedbackRequest {
            run_id: "r-obs".to_owned(),
            attempt: 1,
            head: "9".repeat(40),
            pr_url: pr_url.to_owned(),
            owner: "operator".to_owned(),
            observed: "2026-12-30T10:00:05Z".to_owned(),
            reviews_json: "[]".to_owned(),
        })
        .await
        .unwrap(),
        ObservationUpsertOutcome::UnmatchedRun
    );
    assert_eq!(
        db.upsert_pr_ci_observation(UpsertPrCiObservationRequest {
            run_id: "r-obs".to_owned(),
            attempt: 1,
            head: head.clone(),
            pr_url: pr_url.to_owned(),
            observed: "2026-12-30T12:00:00.100+02:00".to_owned(),
            checks_json: "{}".to_owned(),
        })
        .await
        .unwrap(),
        ObservationUpsertOutcome::IdenticalTie
    );
    assert_eq!(
        db.upsert_pr_owner_feedback(UpsertPrOwnerFeedbackRequest {
            run_id: "r-obs".to_owned(),
            attempt: 1,
            head: head.clone(),
            pr_url: pr_url.to_owned(),
            owner: "operator".to_owned(),
            observed: "2026-12-30T12:00:00.100+02:00".to_owned(),
            reviews_json: "[]".to_owned(),
        })
        .await
        .unwrap(),
        ObservationUpsertOutcome::IdenticalTie
    );
    assert_eq!(
        db.upsert_pr_ci_observation(UpsertPrCiObservationRequest {
            run_id: "r-obs".to_owned(),
            attempt: 1,
            head: head.clone(),
            pr_url: pr_url.to_owned(),
            observed: "2026-12-30T09:59:59.999Z".to_owned(),
            checks_json:
                r#"{"9":{"name":"stale","completed":"2026-12-30T09:59:59Z","active_failure":true}}"#
                    .to_owned(),
        })
        .await
        .unwrap(),
        ObservationUpsertOutcome::IgnoredStale
    );
    assert_eq!(
        db.upsert_pr_owner_feedback(UpsertPrOwnerFeedbackRequest {
            run_id: "r-obs".to_owned(),
            attempt: 1,
            head: head.clone(),
            pr_url: pr_url.to_owned(),
            owner: "operator".to_owned(),
            observed: "2026-12-30T09:59:59.999Z".to_owned(),
            reviews_json: r#"[{"id":7,"state":"CHANGES_REQUESTED"}]"#.to_owned(),
        })
        .await
        .unwrap(),
        ObservationUpsertOutcome::IgnoredStale
    );
    let in_tie = db
        .read_handle()
        .collect_expediter_inputs(&reg)
        .await
        .unwrap();
    let r_tie = in_tie
        .run_inputs
        .iter()
        .find(|r| r.run_id == "r-obs")
        .unwrap();
    assert!(!r_tie.ci_observation_invalid);
    assert!(r_tie.failing_ci_checks.is_empty());

    // 4. Conflicting observation in the SAME UTC second marks both CI and owner feedback INVALID.
    assert_eq!(
        db.upsert_pr_ci_observation(UpsertPrCiObservationRequest {
            run_id: "r-obs".to_owned(),
            attempt: 1,
            head: head.clone(),
            pr_url: pr_url.to_owned(),
            observed: "2026-12-30T10:00:00.900Z".to_owned(),
            checks_json: r#"{"10":{"name":"cargo-test","completed":"2026-12-30T10:00:00Z","active_failure":true}}"#.to_owned(),
        })
        .await
        .unwrap(),
        ObservationUpsertOutcome::InvalidatedConflict
    );
    assert_eq!(
        db.upsert_pr_owner_feedback(UpsertPrOwnerFeedbackRequest {
            run_id: "r-obs".to_owned(),
            attempt: 1,
            head: head.clone(),
            pr_url: pr_url.to_owned(),
            owner: "operator".to_owned(),
            observed: "2026-12-30T12:00:00+02:00".to_owned(),
            reviews_json: r#"[{"id":7,"state":"CHANGES_REQUESTED"}]"#.to_owned(),
        })
        .await
        .unwrap(),
        ObservationUpsertOutcome::InvalidatedConflict
    );

    let stored_ci: String =
        sqlx::query_scalar("SELECT checks FROM pr_ci_observations WHERE run_id = 'r-obs'")
            .fetch_one(&mut conn)
            .await
            .unwrap();
    assert_eq!(stored_ci, INVALID_CI_OBSERVATION_JSON);
    let stored_fb: String =
        sqlx::query_scalar("SELECT reviews FROM pr_owner_feedback WHERE run_id = 'r-obs'")
            .fetch_one(&mut conn)
            .await
            .unwrap();
    assert_eq!(stored_fb, INVALID_OWNER_FEEDBACK_JSON);

    let in_conflict = db
        .read_handle()
        .collect_expediter_inputs(&reg)
        .await
        .unwrap();
    let r_conflict = in_conflict
        .run_inputs
        .iter()
        .find(|r| r.run_id == "r-obs")
        .unwrap();
    assert!(r_conflict.ci_observation_invalid);
    assert!(r_conflict.owner_feedback_invalid);

    // 5. Strictly newer UTC second recovers cleanly, including from corrupt stored `observed`.
    sqlx::query("UPDATE pr_ci_observations SET observed = 'corrupt-ts' WHERE run_id = 'r-obs'")
        .execute(&mut conn)
        .await
        .unwrap();
    db.upsert_pr_ci_observation(UpsertPrCiObservationRequest {
        run_id: "r-obs".to_owned(),
        attempt: 1,
        head: head.clone(),
        pr_url: pr_url.to_owned(),
        observed: "2026-12-30T10:00:01Z".to_owned(),
        checks_json: "{}".to_owned(),
    })
    .await
    .unwrap();
    db.upsert_pr_owner_feedback(UpsertPrOwnerFeedbackRequest {
        run_id: "r-obs".to_owned(),
        attempt: 1,
        head,
        pr_url: pr_url.to_owned(),
        owner: "operator".to_owned(),
        observed: "2026-12-30T10:00:01Z".to_owned(),
        reviews_json: "[]".to_owned(),
    })
    .await
    .unwrap();
    let in_recovered = db
        .read_handle()
        .collect_expediter_inputs(&reg)
        .await
        .unwrap();
    let r_rec = in_recovered
        .run_inputs
        .iter()
        .find(|r| r.run_id == "r-obs")
        .unwrap();
    assert!(!r_rec.ci_observation_invalid);
    assert!(!r_rec.owner_feedback_invalid);

    close_writer(writer).await;
}

#[tokio::test]
async fn writer_revalidates_fresh_evidence_and_drops_invalidated_proposals() {
    let (_dir, db, writer, mut conn) = setup().await;
    let reg = demo_registry();
    let cfg = ExpediterConfig::default();
    let head = "3".repeat(40);
    let pr_url = "https://github.com/acme/demo/pull/103";
    seed_open_pr_run(
        &db,
        &mut conn,
        OpenPrSeed {
            run_id: "r-stale-writer",
            issue_id: -103,
            pr_url,
            branch: "order-up/stale-103",
            head: &head,
            updated_rfc3339: "2026-12-30T04:00:00Z",
        },
    )
    .await;

    let fail_ts = "2026-12-30T10:00:00.900Z";
    db.upsert_pr_ci_observation(UpsertPrCiObservationRequest {
        run_id: "r-stale-writer".to_owned(),
        attempt: 1,
        head: head.clone(),
        pr_url: pr_url.to_owned(),
        observed: fail_ts.to_owned(),
        checks_json: json!({
            "10": {"name": "cargo-test", "completed": fail_ts, "active_failure": true}
        })
        .to_string(),
    })
    .await
    .unwrap();

    // Plan succeeds while observation is valid and at exact 600s boundary.
    let inputs = db
        .read_handle()
        .collect_expediter_inputs(&reg)
        .await
        .unwrap();
    let boundary = parse_strict_rfc3339_utc("2026-12-30T10:10:00.900Z").unwrap();
    let plan =
        evaluate_expediter_sweep(&inputs.run_inputs, &BTreeMap::new(), &cfg, false, boundary);
    assert_eq!(plan.proposals.len(), 1);

    // Before writer commits, a failed refresh invalidates the CI observation.
    db.upsert_pr_ci_observation(UpsertPrCiObservationRequest {
        run_id: "r-stale-writer".to_owned(),
        attempt: 1,
        head,
        pr_url: pr_url.to_owned(),
        observed: "2026-12-30T10:05:00Z".to_owned(),
        checks_json: INVALID_CI_OBSERVATION_JSON.to_owned(),
    })
    .await
    .unwrap();

    let req = RecordExpediterSweepRequest::try_new_at_nanos(
        RecordExpediterSweepInput {
            observed_thread: None,
            config: cfg,
            plan,
            terminal_runs_count: 0,
            now_unix: boundary.unix_timestamp(),
            target_policies: ExpediterTargetPolicy::map_from_registry(&reg),
            pass_heads: Default::default(),
        },
        boundary.unix_timestamp_nanos(),
    )
    .unwrap();
    let ExpediterSweepOutcome::Recorded(rec) = db.record_expediter_sweep(req).await.unwrap() else {
        panic!("expected Recorded");
    };
    assert!(
        rec.new_proposals.is_empty(),
        "writer must drop proposal whose CI evidence was invalidated before commit"
    );

    close_writer(writer).await;
}

#[tokio::test]
async fn corrupt_sqlite_rows_fail_closed_without_panicking() {
    let (_dir, db, writer, mut conn) = setup().await;
    let reg = demo_registry();
    let cfg = ExpediterConfig::default();
    let head = "4".repeat(40);
    let pr_url = "https://github.com/acme/demo/pull/104";
    seed_open_pr_run(
        &db,
        &mut conn,
        OpenPrSeed {
            run_id: "r-corrupt",
            issue_id: -104,
            pr_url,
            branch: "order-up/corrupt-104",
            head: &head,
            updated_rfc3339: "2026-12-30T04:00:00Z",
        },
    )
    .await;

    // Inject raw BLOB values into TEXT columns (valid in SQLite dynamic typing) to prove
    // neither reader nor writer panics on corrupt rows.
    sqlx::query(
        "INSERT INTO pr_ci_observations (run_id, attempt, head, pr_url, observed, checks)
         VALUES ('r-corrupt', 1, X'deadbeef', ?, X'0102', X'0304')",
    )
    .bind(pr_url)
    .execute(&mut conn)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO pr_owner_feedback (run_id, attempt, head, pr_url, owner, observed, reviews)
         VALUES ('r-corrupt', 1, ?, X'deadbeef', 'op', X'0102', X'0304')",
    )
    .bind(&head)
    .execute(&mut conn)
    .await
    .unwrap();

    let inputs = db
        .read_handle()
        .collect_expediter_inputs(&reg)
        .await
        .unwrap();
    let run = inputs
        .run_inputs
        .iter()
        .find(|r| r.run_id == "r-corrupt")
        .unwrap();
    assert!(run.ci_observation_invalid);
    assert!(run.owner_feedback_invalid);

    let now = parse_strict_rfc3339_utc("2026-12-30T12:00:00Z").unwrap();
    let plan = evaluate_expediter_sweep(&inputs.run_inputs, &BTreeMap::new(), &cfg, false, now);
    assert!(plan.proposals.is_empty());

    // Valid refresh recovers the corrupt BLOB rows cleanly without panicking.
    db.upsert_pr_ci_observation(UpsertPrCiObservationRequest {
        run_id: "r-corrupt".to_owned(),
        attempt: 1,
        head: head.clone(),
        pr_url: pr_url.to_owned(),
        observed: "2026-12-30T12:00:00Z".to_owned(),
        checks_json: "{}".to_owned(),
    })
    .await
    .unwrap();
    db.upsert_pr_owner_feedback(UpsertPrOwnerFeedbackRequest {
        run_id: "r-corrupt".to_owned(),
        attempt: 1,
        head,
        pr_url: pr_url.to_owned(),
        owner: "op".to_owned(),
        observed: "2026-12-30T12:00:00Z".to_owned(),
        reviews_json: "[]".to_owned(),
    })
    .await
    .unwrap();
    let recovered = db
        .read_handle()
        .collect_expediter_inputs(&reg)
        .await
        .unwrap();
    let run_rec = recovered
        .run_inputs
        .iter()
        .find(|r| r.run_id == "r-corrupt")
        .unwrap();
    assert!(!run_rec.ci_observation_invalid);
    assert!(!run_rec.owner_feedback_invalid);

    close_writer(writer).await;
}

#[tokio::test]
async fn shared_strict_execution_hold_blocks_planning_sweep_and_auto_revise_admission_including_mid_flight_hold(
) {
    let (_dir, db, writer, mut conn) = setup().await;
    let reg = demo_registry();
    let cfg = ExpediterConfig::default();
    let head = "5".repeat(40);
    let pr_url = "https://github.com/acme/demo/pull/105";
    let branch = "order-up/hold-105";
    seed_open_pr_run(
        &db,
        &mut conn,
        OpenPrSeed {
            run_id: "r-hold",
            issue_id: -105,
            pr_url,
            branch,
            head: &head,
            updated_rfc3339: "2026-12-30T04:00:00Z",
        },
    )
    .await;
    let fail_ts = "2026-12-30T10:00:00Z";
    db.upsert_pr_ci_observation(UpsertPrCiObservationRequest {
        run_id: "r-hold".to_owned(),
        attempt: 1,
        head: head.clone(),
        pr_url: pr_url.to_owned(),
        observed: fail_ts.to_owned(),
        checks_json: json!({
            "10": {"name": "cargo-test", "completed": fail_ts, "active_failure": true}
        })
        .to_string(),
    })
    .await
    .unwrap();

    // Plan while execution_hold is clear.
    assert_eq!(
        db.read_handle().read_execution_hold_strict().await.unwrap(),
        ExecutionHoldState::Clear
    );
    let inputs = db
        .read_handle()
        .collect_expediter_inputs(&reg)
        .await
        .unwrap();
    assert!(!inputs.hold_active);
    let now = parse_strict_rfc3339_utc("2026-12-30T10:20:00Z").unwrap();
    let plan = evaluate_expediter_sweep(&inputs.run_inputs, &BTreeMap::new(), &cfg, false, now);
    assert_eq!(plan.proposals.len(), 1);

    let make_admit_req = |batch_key: &str, child_id: &str| {
        let task_spec = json!({
            "inputs": {
                "kind": "pr-revise",
                "pr_number": 105,
                "pr_url": pr_url,
                "head_branch": branch,
                "queued_head": head,
                "auto_revise_batch_key": batch_key,
            }
        })
        .to_string();
        AdmitAutoReviseRunRequest::try_new_at_nanos(
            AdmitAutoReviseRunInput {
                run_req: InsertRunRequest {
                    run_id: Some(child_id.to_owned()),
                    issue_id: -1050,
                    identifier: "DEMO-105".to_owned(),
                    title: "Auto-revise PR #105".to_owned(),
                    instructions: "Address owner review.".to_owned(),
                    fingerprint: format!("fp-{child_id}"),
                    target_id: "demo".to_owned(),
                    profile_hash: reg.targets["demo"].digest(),
                    stage_id: String::new(),
                    stage_hash: None,
                    stage_spec: None,
                    task_spec: Some(task_spec),
                    feedback_parent: Some("r-hold".to_owned()),
                    attach_kind: None,
                    initial_stage: "queued".to_owned(),
                    initial_summary: "Queued auto-revise.".to_owned(),
                },
                parent_run_id: "r-hold".to_owned(),
                parent_attempt: 1,
                target_id: "demo".to_owned(),
                pr_number: 105,
                normalized_pr_url: pr_url.to_owned(),
                head_branch: branch.to_owned(),
                tracked_head: head.clone(),
                batch_key: batch_key.to_owned(),
                review_count: 1,
                max_auto_revisions_per_pr: 3,
                auto_revise_cooldown_secs: 60,
                repository: "acme/demo".to_owned(),
                forge_authority: None,
                now_unix: now.unix_timestamp(),
            },
            now.unix_timestamp_nanos(),
        )
        .unwrap()
    };

    // Seed matching live owner review feedback on `r-hold` so hold-clear control can admit.
    let ok_batch = review_batch_key(pr_url, &head, &[501]);
    assert_eq!(
        db.upsert_pr_owner_feedback(UpsertPrOwnerFeedbackRequest {
            run_id: "r-hold".to_owned(),
            attempt: 1,
            head: head.clone(),
            pr_url: pr_url.to_owned(),
            owner: "operator".to_owned(),
            observed: "2026-12-30T10:05:00Z".to_owned(),
            reviews_json: json!([{
                "id": 501,
                "state": "CHANGES_REQUESTED",
                "body": "Please fix before merge",
                "submitted_at": "2026-12-30T10:04:00Z",
                "comments": []
            }])
            .to_string(),
        })
        .await
        .unwrap(),
        ObservationUpsertOutcome::Accepted
    );

    // 1. Set active hold AND duplicate-key corrupt hold BETWEEN planning and admission:
    // both Expediter sweep writer and auto-revise admission MUST fail closed identically.
    for (raw_hold, expected_state, expect_active_outcome) in [
        (
            r#"{"enabled":true,"reason":"maintenance"}"#,
            ExecutionHoldState::Active,
            true,
        ),
        (
            r#"{"enabled":true,"enabled":false}"#,
            ExecutionHoldState::Unreadable,
            false,
        ),
        ("{corrupt", ExecutionHoldState::Unreadable, false),
    ] {
        sqlx::query("INSERT OR REPLACE INTO settings (key, value) VALUES ('execution_hold', ?)")
            .bind(raw_hold)
            .execute(&mut conn)
            .await
            .unwrap();
        assert_eq!(
            db.read_handle().read_execution_hold_strict().await.unwrap(),
            expected_state,
            "raw_hold={raw_hold}"
        );
        let held_inputs = db
            .read_handle()
            .collect_expediter_inputs(&reg)
            .await
            .unwrap();
        assert!(
            held_inputs.hold_active,
            "collect must see hold for {raw_hold}"
        );

        let sweep_req = RecordExpediterSweepRequest::try_new_at_nanos(
            RecordExpediterSweepInput {
                observed_thread: None,
                config: cfg.clone(),
                plan: plan.clone(),
                terminal_runs_count: 0,
                now_unix: now.unix_timestamp(),
                target_policies: ExpediterTargetPolicy::map_from_registry(&reg),
                pass_heads: Default::default(),
            },
            now.unix_timestamp_nanos(),
        )
        .unwrap();
        let ExpediterSweepOutcome::Recorded(rec) =
            db.record_expediter_sweep(sweep_req).await.unwrap()
        else {
            panic!("expected Recorded");
        };
        assert!(rec.hold_active);
        assert!(
            rec.new_proposals.is_empty(),
            "sweep writer must suppress proposals when hold is set mid-flight ({raw_hold})"
        );

        let admit_outcome = db
            .admit_auto_revise_run(make_admit_req(&ok_batch, "r-child-held"))
            .await
            .unwrap();
        if expect_active_outcome {
            assert_eq!(admit_outcome, AutoReviseAdmitOutcome::HoldActive);
        } else {
            assert!(
                matches!(admit_outcome, AutoReviseAdmitOutcome::HoldUnreadable(_)),
                "expected HoldUnreadable for {raw_hold}, got {admit_outcome:?}"
            );
        }
        assert!(db
            .read_handle()
            .run_by_id("r-child-held")
            .await
            .unwrap()
            .is_none());
    }

    // 2. Valid control: once hold is explicitly cleared, both sweep writer and auto-revise admit.
    sqlx::query(
        "INSERT OR REPLACE INTO settings (key, value) VALUES ('execution_hold', '{\"enabled\":false}')",
    )
    .execute(&mut conn)
    .await
    .unwrap();
    assert_eq!(
        db.read_handle().read_execution_hold_strict().await.unwrap(),
        ExecutionHoldState::Clear
    );
    let clear_sweep = RecordExpediterSweepRequest::try_new_at_nanos(
        RecordExpediterSweepInput {
            observed_thread: None,
            config: cfg,
            plan,
            terminal_runs_count: 0,
            now_unix: now.unix_timestamp(),
            target_policies: ExpediterTargetPolicy::map_from_registry(&reg),
            pass_heads: Default::default(),
        },
        now.unix_timestamp_nanos(),
    )
    .unwrap();
    let ExpediterSweepOutcome::Recorded(clear_rec) =
        db.record_expediter_sweep(clear_sweep).await.unwrap()
    else {
        panic!("expected Recorded");
    };
    assert!(!clear_rec.hold_active);
    assert_eq!(clear_rec.new_proposals.len(), 1);

    let ok_admit = db
        .admit_auto_revise_run(make_admit_req(&ok_batch, "r-child-ok"))
        .await
        .unwrap();
    assert!(matches!(ok_admit, AutoReviseAdmitOutcome::Queued(q) if q.newly_inserted));
    assert!(db
        .read_handle()
        .run_by_id("r-child-ok")
        .await
        .unwrap()
        .is_some());

    close_writer(writer).await;
}

#[tokio::test]
async fn admit_auto_revise_revalidates_parent_identity_live_review_batch_and_active_conflicts() {
    let (_dir, db, writer, mut conn) = setup().await;
    let reg = demo_registry();
    let head = "6".repeat(40);
    let other_head = "7".repeat(40);
    let pr_url = "https://github.com/acme/demo/pull/106";
    let branch = "order-up/rev-106";
    let now = parse_strict_rfc3339_utc("2026-12-30T10:20:00.500Z").unwrap();
    let batch_701 = review_batch_key(pr_url, &head, &[701]);

    let build_req = |parent_id: &str,
                     parent_attempt: i64,
                     req_head: &str,
                     req_branch: &str,
                     batch_key: &str,
                     child_id: &str| {
        let task_spec = json!({
            "inputs": {
                "kind": "pr-revise",
                "pr_number": 106,
                "pr_url": pr_url,
                "head_branch": req_branch,
                "queued_head": req_head,
                "auto_revise_batch_key": batch_key,
            }
        })
        .to_string();
        AdmitAutoReviseRunRequest::try_new_at_nanos(
            AdmitAutoReviseRunInput {
                run_req: InsertRunRequest {
                    run_id: Some(child_id.to_owned()),
                    issue_id: -1060,
                    identifier: "DEMO-106".to_owned(),
                    title: "Auto-revise PR #106".to_owned(),
                    instructions: "Address review.".to_owned(),
                    fingerprint: format!("fp-{child_id}"),
                    target_id: "demo".to_owned(),
                    profile_hash: reg.targets["demo"].digest(),
                    stage_id: String::new(),
                    stage_hash: None,
                    stage_spec: None,
                    task_spec: Some(task_spec),
                    feedback_parent: Some(parent_id.to_owned()),
                    attach_kind: None,
                    initial_stage: "queued".to_owned(),
                    initial_summary: "Queued auto-revise.".to_owned(),
                },
                parent_run_id: parent_id.to_owned(),
                parent_attempt,
                target_id: "demo".to_owned(),
                pr_number: 106,
                normalized_pr_url: pr_url.to_owned(),
                head_branch: req_branch.to_owned(),
                tracked_head: req_head.to_owned(),
                batch_key: batch_key.to_owned(),
                review_count: 1,
                max_auto_revisions_per_pr: 3,
                auto_revise_cooldown_secs: 60,
                repository: "acme/demo".to_owned(),
                forge_authority: None,
                now_unix: now.unix_timestamp(),
            },
            now.unix_timestamp_nanos(),
        )
        .unwrap()
    };

    // 1. Missing parent run -> ParentStale.
    assert_eq!(
        db.admit_auto_revise_run(build_req(
            "r-missing-parent",
            1,
            &head,
            branch,
            &batch_701,
            "c-missing"
        ))
        .await
        .unwrap(),
        AutoReviseAdmitOutcome::ParentStale
    );

    seed_open_pr_run(
        &db,
        &mut conn,
        OpenPrSeed {
            run_id: "r-reval",
            issue_id: -106,
            pr_url,
            branch,
            head: &head,
            updated_rfc3339: "2026-12-30T08:00:00Z",
        },
    )
    .await;

    // 2. Missing pr_owner_feedback row -> ParentStale.
    assert_eq!(
        db.admit_auto_revise_run(build_req("r-reval", 1, &head, branch, &batch_701, "c-nofb"))
            .await
            .unwrap(),
        AutoReviseAdmitOutcome::ParentStale
    );

    // 3. Seed valid matching review [701], then verify attempt / head / branch / URL drift.
    db.upsert_pr_owner_feedback(UpsertPrOwnerFeedbackRequest {
        run_id: "r-reval".to_owned(),
        attempt: 1,
        head: head.clone(),
        pr_url: pr_url.to_owned(),
        owner: "operator".to_owned(),
        observed: "2026-12-30T10:10:00Z".to_owned(),
        reviews_json: json!([{
            "id": 701,
            "state": "CHANGES_REQUESTED",
            "body": "Fix it",
            "submitted_at": "2026-12-30T10:09:00Z",
            "comments": []
        }])
        .to_string(),
    })
    .await
    .unwrap();

    // Attempt mismatch (parent is attempt 1, request asks for attempt 2).
    assert_eq!(
        db.admit_auto_revise_run(build_req(
            "r-reval",
            2,
            &head,
            branch,
            &batch_701,
            "c-attempt"
        ))
        .await
        .unwrap(),
        AutoReviseAdmitOutcome::ParentStale
    );
    // Head mismatch.
    assert_eq!(
        db.admit_auto_revise_run(build_req(
            "r-reval",
            1,
            &other_head,
            branch,
            &review_batch_key(pr_url, &other_head, &[701]),
            "c-head"
        ))
        .await
        .unwrap(),
        AutoReviseAdmitOutcome::ParentStale
    );
    // Branch mismatch.
    assert_eq!(
        db.admit_auto_revise_run(build_req(
            "r-reval",
            1,
            &head,
            "order-up/other-branch",
            &batch_701,
            "c-branch"
        ))
        .await
        .unwrap(),
        AutoReviseAdmitOutcome::ParentStale
    );
    // Parent PR URL drifted in DB.
    sqlx::query(
        "UPDATE runs SET pr_url = 'https://github.com/acme/demo/pull/999' WHERE id = 'r-reval'",
    )
    .execute(&mut conn)
    .await
    .unwrap();
    assert_eq!(
        db.admit_auto_revise_run(build_req("r-reval", 1, &head, branch, &batch_701, "c-url"))
            .await
            .unwrap(),
        AutoReviseAdmitOutcome::ParentStale
    );
    sqlx::query("UPDATE runs SET pr_url = ? WHERE id = 'r-reval'")
        .bind(pr_url)
        .execute(&mut conn)
        .await
        .unwrap();

    // 4. Replaced observation (review 702 replaces 701) -> ParentStale for batch 701.
    db.upsert_pr_owner_feedback(UpsertPrOwnerFeedbackRequest {
        run_id: "r-reval".to_owned(),
        attempt: 1,
        head: head.clone(),
        pr_url: pr_url.to_owned(),
        owner: "operator".to_owned(),
        observed: "2026-12-30T10:11:00Z".to_owned(),
        reviews_json: json!([{
            "id": 702,
            "state": "CHANGES_REQUESTED",
            "body": "Different review batch",
            "submitted_at": "2026-12-30T10:10:30Z",
            "comments": []
        }])
        .to_string(),
    })
    .await
    .unwrap();
    assert_eq!(
        db.admit_auto_revise_run(build_req(
            "r-reval",
            1,
            &head,
            branch,
            &batch_701,
            "c-replaced"
        ))
        .await
        .unwrap(),
        AutoReviseAdmitOutcome::ParentStale
    );

    // 5. Withdrawn/approved observation (`reviews = []`) -> ParentStale.
    db.upsert_pr_owner_feedback(UpsertPrOwnerFeedbackRequest {
        run_id: "r-reval".to_owned(),
        attempt: 1,
        head: head.clone(),
        pr_url: pr_url.to_owned(),
        owner: "operator".to_owned(),
        observed: "2026-12-30T10:12:00Z".to_owned(),
        reviews_json: "[]".to_owned(),
    })
    .await
    .unwrap();
    assert_eq!(
        db.admit_auto_revise_run(build_req(
            "r-reval",
            1,
            &head,
            branch,
            &batch_701,
            "c-withdrawn"
        ))
        .await
        .unwrap(),
        AutoReviseAdmitOutcome::ParentStale
    );

    // 6. Invalidated observation (`INVALID_OWNER_FEEDBACK_JSON`) -> ParentStale.
    db.upsert_pr_owner_feedback(UpsertPrOwnerFeedbackRequest {
        run_id: "r-reval".to_owned(),
        attempt: 1,
        head: head.clone(),
        pr_url: pr_url.to_owned(),
        owner: "operator".to_owned(),
        observed: "2026-12-30T10:13:00Z".to_owned(),
        reviews_json: INVALID_OWNER_FEEDBACK_JSON.to_owned(),
    })
    .await
    .unwrap();
    assert_eq!(
        db.admit_auto_revise_run(build_req(
            "r-reval",
            1,
            &head,
            branch,
            &batch_701,
            "c-invalid"
        ))
        .await
        .unwrap(),
        AutoReviseAdmitOutcome::ParentStale
    );

    // 7. Future-dated review `submitted_at` (`10:20:00.600Z` > `now` `10:20:00.500Z`) -> ParentStale.
    db.upsert_pr_owner_feedback(UpsertPrOwnerFeedbackRequest {
        run_id: "r-reval".to_owned(),
        attempt: 1,
        head: head.clone(),
        pr_url: pr_url.to_owned(),
        owner: "operator".to_owned(),
        observed: "2026-12-30T10:14:00Z".to_owned(),
        reviews_json: json!([{
            "id": 701,
            "state": "CHANGES_REQUESTED",
            "body": "Future submitted_at",
            "submitted_at": "2026-12-30T10:20:00.600Z",
            "comments": []
        }])
        .to_string(),
    })
    .await
    .unwrap();
    assert_eq!(
        db.admit_auto_revise_run(build_req(
            "r-reval", 1, &head, branch, &batch_701, "c-future"
        ))
        .await
        .unwrap(),
        AutoReviseAdmitOutcome::ParentStale
    );

    // 8. Restore valid review [701], then verify durable observation taint -> ParentStale.
    db.upsert_pr_owner_feedback(UpsertPrOwnerFeedbackRequest {
        run_id: "r-reval".to_owned(),
        attempt: 1,
        head: head.clone(),
        pr_url: pr_url.to_owned(),
        owner: "operator".to_owned(),
        observed: "2026-12-30T10:15:00Z".to_owned(),
        reviews_json: json!([{
            "id": 701,
            "state": "CHANGES_REQUESTED",
            "body": "Valid live batch",
            "submitted_at": "2026-12-30T10:14:30Z",
            "comments": []
        }])
        .to_string(),
    })
    .await
    .unwrap();
    db.set_setting(
        PR_WATCH_OBSERVATIONS_TAINTED_KEY.to_owned(),
        json!({ "tainted": true }),
    )
    .await
    .unwrap();
    assert_eq!(
        db.admit_auto_revise_run(build_req(
            "r-reval",
            1,
            &head,
            branch,
            &batch_701,
            "c-tainted"
        ))
        .await
        .unwrap(),
        AutoReviseAdmitOutcome::ParentStale
    );
    db.delete_setting(PR_WATCH_OBSERVATIONS_TAINTED_KEY.to_owned())
        .await
        .unwrap();

    // 8b. Pending/unresolved, malformed, or unreadable `pending_pr_branch_update` intent
    // inserted AFTER valid observation must refuse admission fail-closed with zero child
    // or ledger writes (then succeed once removed).
    db.create_pending_pr_branch_update(PendingPrBranchUpdate {
        run_id: "r-reval".to_owned(),
        attempt: 1,
        target_id: "demo".to_owned(),
        profile_hash: reg.targets["demo"].digest(),
        repository: "acme/demo".to_owned(),
        pr_url: pr_url.to_owned(),
        pr_number: 106,
        branch: branch.to_owned(),
        base_branch: "main".to_owned(),
        previous_head: head.clone(),
        expected_base_oid: "0".repeat(40),
        expected_is_draft: true,
        actor_owner: "operator".to_owned(),
        server_id: "srv-1".to_owned(),
        conversation_agent_id: "agent-1".to_owned(),
        submission_id: "sub-1".to_owned(),
        status: PendingPrBranchUpdateStatus::Pending,
        observed_head: None,
        reason: None,
    })
    .await
    .unwrap();
    assert_eq!(
        db.admit_auto_revise_run(build_req(
            "r-reval",
            1,
            &head,
            branch,
            &batch_701,
            "c-pending"
        ))
        .await
        .unwrap(),
        AutoReviseAdmitOutcome::ParentStale
    );
    assert!(db
        .read_handle()
        .run_by_id("c-pending")
        .await
        .unwrap()
        .is_none());

    let pending_key = pending_pr_branch_update_key("r-reval", 1);
    for raw_bad in [r#"{"corrupted":true}"#, "{not-json"] {
        sqlx::query("INSERT OR REPLACE INTO settings (key, value) VALUES (?, ?)")
            .bind(&pending_key)
            .bind(raw_bad)
            .execute(&mut conn)
            .await
            .unwrap();
        assert_eq!(
            db.admit_auto_revise_run(build_req(
                "r-reval",
                1,
                &head,
                branch,
                &batch_701,
                "c-bad-pend"
            ))
            .await
            .unwrap(),
            AutoReviseAdmitOutcome::ParentStale
        );
    }
    sqlx::query("INSERT OR REPLACE INTO settings (key, value) VALUES (?, X'deadbeef')")
        .bind(&pending_key)
        .execute(&mut conn)
        .await
        .unwrap();
    assert_eq!(
        db.admit_auto_revise_run(build_req(
            "r-reval",
            1,
            &head,
            branch,
            &batch_701,
            "c-blob-pend"
        ))
        .await
        .unwrap(),
        AutoReviseAdmitOutcome::ParentStale
    );
    assert!(db
        .setting_value(PR_AUTO_REVISE_SETTING_KEY)
        .await
        .unwrap()
        .is_none());
    db.delete_setting(pending_key).await.unwrap();

    // 9. Concurrent active `pr-revise` run on the same PR -> ConflictingRun.
    db.insert_run_with_repository(
        InsertRunRequest {
            run_id: Some("r-active-revise".to_owned()),
            issue_id: -1061,
            identifier: "DEMO-106-ACT".to_owned(),
            title: "Active revision".to_owned(),
            instructions: "In progress.".to_owned(),
            fingerprint: "fp-r-active-revise".to_owned(),
            target_id: "demo".to_owned(),
            profile_hash: reg.targets["demo"].digest(),
            stage_id: String::new(),
            stage_hash: None,
            stage_spec: None,
            task_spec: Some(
                json!({
                    "inputs": {
                        "kind": "pr-revise",
                        "pr_number": 106,
                        "pr_url": pr_url,
                        "head_branch": branch,
                        "queued_head": head,
                    }
                })
                .to_string(),
            ),
            feedback_parent: Some("r-reval".to_owned()),
            attach_kind: None,
            initial_stage: "coding".to_owned(),
            initial_summary: "Active.".to_owned(),
        },
        "acme/demo".to_owned(),
        None,
    )
    .await
    .unwrap();
    assert!(matches!(
        db.admit_auto_revise_run(build_req(
            "r-reval", 1, &head, branch, &batch_701, "c-conflict"
        ))
        .await
        .unwrap(),
        AutoReviseAdmitOutcome::ConflictingRun(c) if c.run_id == "r-active-revise"
    ));
    // Verification can finish while forge inspection is in flight.
    sqlx::query("UPDATE runs SET stage = 'ready' WHERE id = 'r-active-revise'")
        .execute(&mut conn)
        .await
        .unwrap();
    assert!(matches!(
        db.admit_auto_revise_run(build_req(
            "r-reval", 1, &head, branch, &batch_701, "c-conflict-ready"
        ))
        .await
        .unwrap(),
        AutoReviseAdmitOutcome::ConflictingRun(c) if c.run_id == "r-active-revise"
    ));

    // 10. Clear conflict -> valid control admits cleanly.
    sqlx::query("UPDATE runs SET stage = 'done' WHERE id = 'r-active-revise'")
        .execute(&mut conn)
        .await
        .unwrap();
    close_writer(writer).await;
    drop(db);
    pending_close::assert_held_after_restart(&_dir, &mut conn, "r-reval", 106, branch, || {
        build_req("r-reval", 1, &head, branch, &batch_701, "c-ok")
    })
    .await;
    let (db, writer) = OrderUpWriteDb::open(&_dir.path().join("runs.sqlite3"), 32, None)
        .await
        .unwrap();
    let ok = db
        .admit_auto_revise_run(build_req("r-reval", 1, &head, branch, &batch_701, "c-ok"))
        .await
        .unwrap();
    assert!(
        matches!(ok, AutoReviseAdmitOutcome::Queued(q) if q.newly_inserted && q.run_id == "c-ok")
    );

    close_writer(writer).await;
}

#[tokio::test]
async fn record_expediter_sweep_refuses_missing_run_drift_unhandled_owner_changes_and_future_submitted_at(
) {
    let (_dir, db, writer, mut conn) = setup().await;
    let reg = demo_registry();
    let cfg = ExpediterConfig::default();
    let head = "8".repeat(40);
    let pr_url = "https://github.com/acme/demo/pull/108";
    seed_open_pr_run(
        &db,
        &mut conn,
        OpenPrSeed {
            run_id: "r-wcheck",
            issue_id: -108,
            pr_url,
            branch: "order-up/wcheck-108",
            head: &head,
            updated_rfc3339: "2026-12-30T04:00:00Z",
        },
    )
    .await;

    let now = parse_strict_rfc3339_utc("2026-12-30T10:20:00.100Z").unwrap();
    let now_unix = now.unix_timestamp();

    // 1. Missing run proposal must be dropped (no synthetic bypass).
    let missing_prop = ExpediterProposal {
        fingerprint: proposal_fingerprint(
            ExpediterActionKind::NudgeOwnerOrAutoLand,
            "r-does-not-exist",
            "pr_open",
            &format!("stale-pr:{head}"),
        ),
        run_id: "r-does-not-exist".to_owned(),
        identifier: "DEMO-999".to_owned(),
        target_id: "demo".to_owned(),
        pr_url: Some(pr_url.to_owned()),
        drive_state: ThreadDriveState::WaitingExternal,
        action: ExpediterActionKind::NudgeOwnerOrAutoLand,
        reason: "stale".to_owned(),
        proposed_at: now_unix,
        owner_brief: None,
    };
    let req = RecordExpediterSweepRequest::try_new_at_nanos(
        RecordExpediterSweepInput {
            observed_thread: None,
            config: cfg.clone(),
            plan: ExpediterSweepPlan {
                drive_counts: DriveStateCounts::default(),
                tracked_runs: vec![TrackedRunDrive {
                    run_id: "r-does-not-exist".to_owned(),
                    identifier: "DEMO-999".to_owned(),
                    target_id: "demo".to_owned(),
                    stage: "pr_open".to_owned(),
                    drive_state: ThreadDriveState::WaitingExternal,
                    reason: "stale".to_owned(),
                    pr_url: Some(pr_url.to_owned()),
                    updated_at: now_unix,
                    owner_brief: None,
                }],
                proposals: vec![missing_prop],
                active_ci_authorizations: BTreeMap::new(),
            },
            terminal_runs_count: 0,
            now_unix,
            target_policies: ExpediterTargetPolicy::map_from_registry(&reg),
            pass_heads: Default::default(),
        },
        now.unix_timestamp_nanos(),
    )
    .unwrap();
    let ExpediterSweepOutcome::Recorded(rec) = db.record_expediter_sweep(req).await.unwrap() else {
        panic!("expected Recorded");
    };
    assert!(
        rec.new_proposals.is_empty(),
        "writer must refuse missing run proposals"
    );

    // 2. Plan a valid NudgeOwnerOrAutoLand for r-wcheck, then verify identity / URL / attempt / head drift.
    let base_inputs = db
        .read_handle()
        .collect_expediter_inputs(&reg)
        .await
        .unwrap();
    let valid_plan =
        evaluate_expediter_sweep(&base_inputs.run_inputs, &BTreeMap::new(), &cfg, false, now);
    assert_eq!(valid_plan.proposals.len(), 1);
    assert_eq!(
        valid_plan.proposals[0].action,
        ExpediterActionKind::NudgeOwnerOrAutoLand
    );

    for mut mutated_plan in [
        {
            let mut p = valid_plan.clone();
            p.proposals[0].identifier = "DEMO-OTHER".to_owned();
            p
        },
        {
            let mut p = valid_plan.clone();
            p.proposals[0].target_id = "other-target".to_owned();
            p
        },
        {
            let mut p = valid_plan.clone();
            p.proposals[0].pr_url = Some("https://github.com/acme/demo/pull/999".to_owned());
            p
        },
    ] {
        mutated_plan.proposals[0].proposed_at = now_unix;
        let req = RecordExpediterSweepRequest::try_new_at_nanos(
            RecordExpediterSweepInput {
                observed_thread: None,
                config: cfg.clone(),
                plan: mutated_plan,
                terminal_runs_count: 0,
                now_unix,
                target_policies: ExpediterTargetPolicy::map_from_registry(&reg),
                pass_heads: Default::default(),
            },
            now.unix_timestamp_nanos(),
        )
        .unwrap();
        let ExpediterSweepOutcome::Recorded(r) = db.record_expediter_sweep(req).await.unwrap()
        else {
            panic!("expected Recorded");
        };
        assert!(
            r.new_proposals.is_empty(),
            "identity/URL drift must drop proposal"
        );
    }

    // Head drift in DB drops the planned PR-scoped `NudgeOwnerOrAutoLand` proposal,
    // while attempt drift (`attempt = 2`) drops an attempt-bound failing-CI proposal
    // because `pr_ci_observations` is keyed strictly by `(run_id, attempt)`.
    sqlx::query("UPDATE runs SET published_head = ? WHERE id = 'r-wcheck'")
        .bind("9".repeat(40))
        .execute(&mut conn)
        .await
        .unwrap();
    let ExpediterSweepOutcome::Recorded(r_head) = db
        .record_expediter_sweep(
            RecordExpediterSweepRequest::try_new_at_nanos(
                RecordExpediterSweepInput {
                    observed_thread: None,
                    config: cfg.clone(),
                    plan: valid_plan.clone(),
                    terminal_runs_count: 0,
                    now_unix,
                    target_policies: ExpediterTargetPolicy::map_from_registry(&reg),
                    pass_heads: Default::default(),
                },
                now.unix_timestamp_nanos(),
            )
            .unwrap(),
        )
        .await
        .unwrap()
    else {
        panic!("expected Recorded");
    };
    assert!(r_head.new_proposals.is_empty());
    sqlx::query("UPDATE runs SET published_head = ? WHERE id = 'r-wcheck'")
        .bind(&head)
        .execute(&mut conn)
        .await
        .unwrap();

    // Attempt drift (`attempt = 1 -> 2`) on failing-CI observation drops the planned CI proposal.
    db.upsert_pr_ci_observation(order_up_db::UpsertPrCiObservationRequest {
        run_id: "r-wcheck".to_owned(),
        attempt: 1,
        head: head.clone(),
        pr_url: pr_url.to_owned(),
        observed: "2026-12-30T10:15:00Z".to_owned(),
        checks_json: json!({
            "1081": {
                "name": "cargo-test",
                "completed": "2026-12-30T10:00:00Z",
                "active_failure": true
            }
        })
        .to_string(),
    })
    .await
    .unwrap();
    let ci_inputs = db
        .read_handle()
        .collect_expediter_inputs(&reg)
        .await
        .unwrap();
    let ci_plan =
        evaluate_expediter_sweep(&ci_inputs.run_inputs, &BTreeMap::new(), &cfg, false, now);
    assert_eq!(ci_plan.proposals.len(), 1);
    assert_eq!(
        ci_plan.proposals[0].action,
        ExpediterActionKind::EnqueueReviseForCi
    );
    sqlx::query("UPDATE runs SET attempt = 2 WHERE id = 'r-wcheck'")
        .execute(&mut conn)
        .await
        .unwrap();
    let ExpediterSweepOutcome::Recorded(r_att) = db
        .record_expediter_sweep(
            RecordExpediterSweepRequest::try_new_at_nanos(
                RecordExpediterSweepInput {
                    observed_thread: None,
                    config: cfg.clone(),
                    plan: ci_plan,
                    terminal_runs_count: 0,
                    now_unix,
                    target_policies: ExpediterTargetPolicy::map_from_registry(&reg),
                    pass_heads: Default::default(),
                },
                now.unix_timestamp_nanos(),
            )
            .unwrap(),
        )
        .await
        .unwrap()
    else {
        panic!("expected Recorded");
    };
    assert!(r_att.new_proposals.is_empty());
    sqlx::query("DELETE FROM pr_ci_observations WHERE run_id = 'r-wcheck'")
        .execute(&mut conn)
        .await
        .unwrap();
    sqlx::query("UPDATE runs SET attempt = 1 WHERE id = 'r-wcheck'")
        .execute(&mut conn)
        .await
        .unwrap();

    // 3. Unhandled owner CHANGES_REQUESTED arriving after planning blocks NudgeOwnerOrAutoLand at writer.
    db.upsert_pr_owner_feedback(UpsertPrOwnerFeedbackRequest {
        run_id: "r-wcheck".to_owned(),
        attempt: 1,
        head: head.clone(),
        pr_url: pr_url.to_owned(),
        owner: "operator".to_owned(),
        observed: "2026-12-30T10:15:00Z".to_owned(),
        reviews_json: json!([{
            "id": 801,
            "state": "CHANGES_REQUESTED",
            "body": "Needs work",
            "submitted_at": "2026-12-30T10:14:00Z",
            "comments": []
        }])
        .to_string(),
    })
    .await
    .unwrap();
    let ExpediterSweepOutcome::Recorded(r_own) = db
        .record_expediter_sweep(
            RecordExpediterSweepRequest::try_new_at_nanos(
                RecordExpediterSweepInput {
                    observed_thread: None,
                    config: cfg.clone(),
                    plan: valid_plan.clone(),
                    terminal_runs_count: 0,
                    now_unix,
                    target_policies: ExpediterTargetPolicy::map_from_registry(&reg),
                    pass_heads: Default::default(),
                },
                now.unix_timestamp_nanos(),
            )
            .unwrap(),
        )
        .await
        .unwrap()
    else {
        panic!("expected Recorded");
    };
    assert!(
        r_own.new_proposals.is_empty(),
        "unhandled owner CHANGES_REQUESTED must block stale PR nudge at writer"
    );

    // 4. Future review `submitted_at` (10:20:00.200Z) vs now (10:20:00.100Z) is rejected by
    // exact fractional instant at BOTH reader/evaluator AND writer, then accepted at 10:20:00.200Z.
    db.upsert_pr_owner_feedback(UpsertPrOwnerFeedbackRequest {
        run_id: "r-wcheck".to_owned(),
        attempt: 1,
        head: head.clone(),
        pr_url: pr_url.to_owned(),
        owner: "operator".to_owned(),
        observed: "2026-12-30T10:16:00Z".to_owned(),
        reviews_json: json!([{
            "id": 802,
            "state": "COMMENTED",
            "body": "Future comment",
            "submitted_at": "2026-12-30T10:20:00.200Z",
            "comments": []
        }])
        .to_string(),
    })
    .await
    .unwrap();
    let future_inputs = db
        .read_handle()
        .collect_expediter_inputs(&reg)
        .await
        .unwrap();
    assert!(
        evaluate_expediter_sweep(
            &future_inputs.run_inputs,
            &BTreeMap::new(),
            &cfg,
            false,
            now
        )
        .proposals
        .is_empty(),
        "reader/evaluator must withhold proposals when review submitted_at is 100ms in the future"
    );
    let ExpediterSweepOutcome::Recorded(r_fut) = db
        .record_expediter_sweep(
            RecordExpediterSweepRequest::try_new_at_nanos(
                RecordExpediterSweepInput {
                    observed_thread: None,
                    config: cfg.clone(),
                    plan: valid_plan.clone(),
                    terminal_runs_count: 0,
                    now_unix,
                    target_policies: ExpediterTargetPolicy::map_from_registry(&reg),
                    pass_heads: Default::default(),
                },
                now.unix_timestamp_nanos(),
            )
            .unwrap(),
        )
        .await
        .unwrap()
    else {
        panic!("expected Recorded");
    };
    assert!(
        r_fut.new_proposals.is_empty(),
        "writer must reject proposals when review submitted_at is 100ms in the future"
    );

    // 5. At exact submitted_at instant (10:20:00.200Z), active Land Queue still blocks,
    // and once cleared, the valid real-backed control records cleanly.
    let at_exact = parse_strict_rfc3339_utc("2026-12-30T10:20:00.200Z").unwrap();
    let exact_plan = evaluate_expediter_sweep(
        &future_inputs.run_inputs,
        &BTreeMap::new(),
        &cfg,
        false,
        at_exact,
    );
    assert_eq!(exact_plan.proposals.len(), 1);

    sqlx::query(
        "INSERT INTO land_queue (repository, target_id, pr_number, pr_url, branch, base_branch, queued_head, run_id, state, queued_at, updated_at)
         VALUES ('acme/demo', 'demo', 108, ?, 'order-up/wcheck-108', 'main', ?, 'r-wcheck', 'queued', '2026-12-30T10:19:00Z', '2026-12-30T10:19:00Z')",
    )
    .bind(pr_url)
    .bind(&head)
    .execute(&mut conn)
    .await
    .unwrap();
    let ExpediterSweepOutcome::Recorded(r_lq) = db
        .record_expediter_sweep(
            RecordExpediterSweepRequest::try_new_at_nanos(
                RecordExpediterSweepInput {
                    observed_thread: None,
                    config: cfg.clone(),
                    plan: exact_plan.clone(),
                    terminal_runs_count: 0,
                    now_unix: at_exact.unix_timestamp(),
                    target_policies: ExpediterTargetPolicy::map_from_registry(&reg),
                    pass_heads: Default::default(),
                },
                at_exact.unix_timestamp_nanos(),
            )
            .unwrap(),
        )
        .await
        .unwrap()
    else {
        panic!("expected Recorded");
    };
    assert!(
        r_lq.new_proposals.is_empty(),
        "active land_queue entry must suppress stale PR proposal at writer"
    );

    sqlx::query("DELETE FROM land_queue WHERE run_id = 'r-wcheck'")
        .execute(&mut conn)
        .await
        .unwrap();
    let ExpediterSweepOutcome::Recorded(r_ok) = db
        .record_expediter_sweep(
            RecordExpediterSweepRequest::try_new_at_nanos(
                RecordExpediterSweepInput {
                    observed_thread: None,
                    config: cfg,
                    plan: exact_plan,
                    terminal_runs_count: 0,
                    now_unix: at_exact.unix_timestamp(),
                    target_policies: ExpediterTargetPolicy::map_from_registry(&reg),
                    pass_heads: Default::default(),
                },
                at_exact.unix_timestamp_nanos(),
            )
            .unwrap(),
        )
        .await
        .unwrap()
    else {
        panic!("expected Recorded");
    };
    assert_eq!(r_ok.new_proposals.len(), 1);

    close_writer(writer).await;
}

#[tokio::test]
async fn admit_auto_revise_refuses_corrupt_dedup_task_spec_provenance_and_created_rows() {
    let (_dir, db, writer, mut conn) = setup().await;
    let reg = demo_registry();
    let head = "a".repeat(40);
    let pr_url = "https://github.com/acme/demo/pull/109";
    let branch = "order-up/corrupt-109";
    let now = parse_strict_rfc3339_utc("2026-12-30T10:30:00Z").unwrap();
    let batch_901 = review_batch_key(pr_url, &head, &[901]);

    seed_open_pr_run(
        &db,
        &mut conn,
        OpenPrSeed {
            run_id: "r-corrupt-parent",
            issue_id: -109,
            pr_url,
            branch,
            head: &head,
            updated_rfc3339: "2026-12-30T08:00:00Z",
        },
    )
    .await;
    db.upsert_pr_owner_feedback(UpsertPrOwnerFeedbackRequest {
        run_id: "r-corrupt-parent".to_owned(),
        attempt: 1,
        head: head.clone(),
        pr_url: pr_url.to_owned(),
        owner: "operator".to_owned(),
        observed: "2026-12-30T10:25:00Z".to_owned(),
        reviews_json: json!([{
            "id": 901,
            "state": "CHANGES_REQUESTED",
            "body": "Fix it",
            "submitted_at": "2026-12-30T10:24:00Z",
            "comments": []
        }])
        .to_string(),
    })
    .await
    .unwrap();

    let make_req = |child_id: &str| {
        let task_spec = json!({
            "inputs": {
                "kind": "pr-revise",
                "pr_number": 109,
                "pr_url": pr_url,
                "head_branch": branch,
                "queued_head": head,
                "auto_revise_batch_key": batch_901,
            }
        })
        .to_string();
        AdmitAutoReviseRunRequest::try_new_at_nanos(
            AdmitAutoReviseRunInput {
                run_req: InsertRunRequest {
                    run_id: Some(child_id.to_owned()),
                    issue_id: -1090,
                    identifier: "DEMO-109".to_owned(),
                    title: "Auto-revise PR #109".to_owned(),
                    instructions: "Address owner review.".to_owned(),
                    fingerprint: format!("fp-{child_id}"),
                    target_id: "demo".to_owned(),
                    profile_hash: reg.targets["demo"].digest(),
                    stage_id: String::new(),
                    stage_hash: None,
                    stage_spec: None,
                    task_spec: Some(task_spec),
                    feedback_parent: Some("r-corrupt-parent".to_owned()),
                    attach_kind: None,
                    initial_stage: "queued".to_owned(),
                    initial_summary: "Queued auto-revise.".to_owned(),
                },
                parent_run_id: "r-corrupt-parent".to_owned(),
                parent_attempt: 1,
                target_id: "demo".to_owned(),
                pr_number: 109,
                normalized_pr_url: pr_url.to_owned(),
                head_branch: branch.to_owned(),
                tracked_head: head.clone(),
                batch_key: batch_901.clone(),
                review_count: 1,
                max_auto_revisions_per_pr: 3,
                auto_revise_cooldown_secs: 60,
                repository: "acme/demo".to_owned(),
                forge_authority: None,
                now_unix: now.unix_timestamp(),
            },
            now.unix_timestamp_nanos(),
        )
        .unwrap()
    };

    // Seed a helper run row we will corrupt in each failure mode.
    db.insert_run_with_repository(
        InsertRunRequest {
            run_id: Some("r-bad-row".to_owned()),
            issue_id: -1091,
            identifier: "DEMO-109-BAD".to_owned(),
            title: "Bad row".to_owned(),
            instructions: "Placeholder.".to_owned(),
            fingerprint: "fp-bad-row".to_owned(),
            target_id: "demo".to_owned(),
            profile_hash: reg.targets["demo"].digest(),
            stage_id: String::new(),
            stage_hash: None,
            stage_spec: None,
            task_spec: None,
            feedback_parent: None,
            attach_kind: None,
            initial_stage: "done".to_owned(),
            initial_summary: "Done.".to_owned(),
        },
        "acme/demo".to_owned(),
        None,
    )
    .await
    .unwrap();

    // 1. Corrupt BLOB `task_spec` on active run refuses admission without panicking.
    sqlx::query("UPDATE runs SET stage = 'coding', task_spec = X'deadbeef' WHERE id = 'r-bad-row'")
        .execute(&mut conn)
        .await
        .unwrap();
    let err1 = db
        .admit_auto_revise_run(make_req("c-bad-active"))
        .await
        .expect_err("BLOB active task_spec must refuse admission");
    assert!(matches!(
        err1,
        OrderWriteError::Domain(OrderUpError::InvalidData(_))
    ));

    // 2. Corrupt non-JSON historical `task_spec` refuses admission.
    sqlx::query("UPDATE runs SET stage = 'done', task_spec = '{corrupt' WHERE id = 'r-bad-row'")
        .execute(&mut conn)
        .await
        .unwrap();
    let err2 = db
        .admit_auto_revise_run(make_req("c-bad-json"))
        .await
        .expect_err("corrupt historical task_spec JSON must refuse admission");
    assert!(matches!(
        err2,
        OrderWriteError::Domain(OrderUpError::InvalidData(_))
    ));

    // 3. Corrupt BLOB `run_provenance.repository` refuses admission.
    let valid_hist_spec = json!({
        "inputs": {
            "kind": "pr-revise",
            "pr_number": 109,
            "pr_url": pr_url,
            "head_branch": branch,
            "queued_head": head,
            "auto_revise_batch_key": "older-batch-key",
        }
    })
    .to_string();
    sqlx::query("UPDATE runs SET task_spec = ? WHERE id = 'r-bad-row'")
        .bind(&valid_hist_spec)
        .execute(&mut conn)
        .await
        .unwrap();
    sqlx::query("UPDATE run_provenance SET repository = X'deadbeef' WHERE run_id = 'r-bad-row'")
        .execute(&mut conn)
        .await
        .unwrap();
    let err3 = db
        .admit_auto_revise_run(make_req("c-bad-prov"))
        .await
        .expect_err("BLOB run_provenance.repository must refuse admission");
    assert!(matches!(
        err3,
        OrderWriteError::Domain(OrderUpError::InvalidData(_))
    ));

    // 4. Malformed AND BLOB `runs.created` on matching auto-revise history row refuse admission.
    sqlx::query("UPDATE run_provenance SET repository = 'acme/demo' WHERE run_id = 'r-bad-row'")
        .execute(&mut conn)
        .await
        .unwrap();
    sqlx::query("UPDATE runs SET created = 'not-a-date' WHERE id = 'r-bad-row'")
        .execute(&mut conn)
        .await
        .unwrap();
    let err4 = db
        .admit_auto_revise_run(make_req("c-bad-created-str"))
        .await
        .expect_err("malformed history created timestamp must refuse admission");
    assert!(matches!(
        err4,
        OrderWriteError::Domain(OrderUpError::InvalidData(_))
    ));
    sqlx::query("UPDATE runs SET created = X'010203' WHERE id = 'r-bad-row'")
        .execute(&mut conn)
        .await
        .unwrap();
    let err5 = db
        .admit_auto_revise_run(make_req("c-bad-created-blob"))
        .await
        .expect_err("BLOB history created column must refuse admission");
    assert!(matches!(
        err5,
        OrderWriteError::Domain(OrderUpError::InvalidData(_))
    ));

    // 5. Corrupt BLOB `run_provenance.repository` on dedup run-ID collision refuses admission.
    sqlx::query(
        "UPDATE runs SET task_spec = NULL, created = '2026-12-30T08:00:00Z' WHERE id = 'r-bad-row'",
    )
    .execute(&mut conn)
    .await
    .unwrap();
    sqlx::query("UPDATE run_provenance SET repository = X'deadbeef' WHERE run_id = 'r-bad-row'")
        .execute(&mut conn)
        .await
        .unwrap();
    let err6 = db
        .admit_auto_revise_run(make_req("r-bad-row"))
        .await
        .expect_err("corrupt dedup run_provenance.repository must refuse admission");
    assert!(matches!(
        err6,
        OrderWriteError::Domain(OrderUpError::InvalidData(_))
    ));

    // Zero child runs created and ledger untouched across all corruption failures.
    assert!(db
        .setting_value(order_up_core::pr_advance::PR_AUTO_REVISE_SETTING_KEY)
        .await
        .unwrap()
        .is_none());

    // 6. Clean control admits once corruption is removed.
    sqlx::query("UPDATE run_provenance SET repository = 'acme/demo' WHERE run_id = 'r-bad-row'")
        .execute(&mut conn)
        .await
        .unwrap();
    let ok = db
        .admit_auto_revise_run(make_req("c-clean-ok"))
        .await
        .unwrap();
    assert!(matches!(ok, AutoReviseAdmitOutcome::Queued(q) if q.newly_inserted));

    close_writer(writer).await;
}

#[tokio::test]
async fn pending_question_planner_to_writer_accepts_while_pending_and_rejects_after_resolution() {
    let (_dir, db, writer, mut conn) = setup().await;
    let reg = demo_registry();
    let profile = &reg.targets["demo"];
    let cfg = ExpediterConfig::default();

    db.insert_run_with_repository(
        InsertRunRequest {
            run_id: Some("r-pq".to_owned()),
            issue_id: -110,
            identifier: "DEMO-110".to_owned(),
            title: "Run with pending question".to_owned(),
            instructions: "Do work.".to_owned(),
            fingerprint: "fp-r-pq".to_owned(),
            target_id: "demo".to_owned(),
            profile_hash: profile.digest(),
            stage_id: String::new(),
            stage_hash: None,
            stage_spec: None,
            task_spec: None,
            feedback_parent: None,
            attach_kind: None,
            initial_stage: "coding".to_owned(),
            initial_summary: "Waiting on owner question.".to_owned(),
        },
        profile.repository.clone(),
        profile.trusted_forge_authority(),
    )
    .await
    .unwrap();
    sqlx::query("UPDATE runs SET updated = '2026-12-30T09:00:00Z', created = '2026-12-30T09:00:00Z', agent_id = 'worker-pq-1' WHERE id = 'r-pq'")
        .execute(&mut conn)
        .await
        .unwrap();
    sqlx::query(
        "INSERT INTO run_questions (question_id, run_id, attempt, worker_agent_id, prompt, status, created, updated)
         VALUES ('q-110', 'r-pq', 1, 'worker-pq-1', 'Which option?', 'pending', '2026-12-30T09:00:00Z', '2026-12-30T09:00:00Z')",
    )
    .execute(&mut conn)
    .await
    .unwrap();

    let now = parse_strict_rfc3339_utc("2026-12-30T10:00:00Z").unwrap();
    let inputs = db
        .read_handle()
        .collect_expediter_inputs(&reg)
        .await
        .unwrap();
    let plan = evaluate_expediter_sweep(&inputs.run_inputs, &BTreeMap::new(), &cfg, false, now);
    assert_eq!(plan.proposals.len(), 1);
    assert_eq!(
        plan.proposals[0].action,
        ExpediterActionKind::EmitActionBrief
    );
    assert_eq!(plan.proposals[0].drive_state, ThreadDriveState::NeedsOwner);

    // 1. Writer MUST accept the planner's pending-question proposal while still pending.
    let req_pending = RecordExpediterSweepRequest::try_new_at_nanos(
        RecordExpediterSweepInput {
            observed_thread: None,
            config: cfg.clone(),
            plan: plan.clone(),
            terminal_runs_count: 0,
            now_unix: now.unix_timestamp(),
            target_policies: ExpediterTargetPolicy::map_from_registry(&reg),
            pass_heads: Default::default(),
        },
        now.unix_timestamp_nanos(),
    )
    .unwrap();
    let ExpediterSweepOutcome::Recorded(rec_ok) =
        db.record_expediter_sweep(req_pending).await.unwrap()
    else {
        panic!("expected Recorded");
    };
    assert_eq!(
        rec_ok.new_proposals.len(),
        1,
        "writer must accept pending-question EmitActionBrief using shared reason & fingerprint"
    );

    // 2. Clear ledger cooldowns, resolve the question, and resubmit stale plan -> writer MUST reject.
    db.delete_setting(WORKSTREAM_EXPEDITER_SETTING_KEY.to_owned())
        .await
        .unwrap();
    sqlx::query("UPDATE run_questions SET status = 'answered' WHERE question_id = 'q-110'")
        .execute(&mut conn)
        .await
        .unwrap();
    let req_resolved = RecordExpediterSweepRequest::try_new_at_nanos(
        RecordExpediterSweepInput {
            observed_thread: None,
            config: cfg,
            plan,
            terminal_runs_count: 0,
            now_unix: now.unix_timestamp(),
            target_policies: ExpediterTargetPolicy::map_from_registry(&reg),
            pass_heads: Default::default(),
        },
        now.unix_timestamp_nanos(),
    )
    .unwrap();
    let ExpediterSweepOutcome::Recorded(rec_after) =
        db.record_expediter_sweep(req_resolved).await.unwrap()
    else {
        panic!("expected Recorded");
    };
    assert!(
        rec_after.new_proposals.is_empty(),
        "writer must reject pending-question EmitActionBrief once question is resolved"
    );

    close_writer(writer).await;
}

#[tokio::test]
async fn tracked_head_fallback_only_on_null_published_head_across_expediter_and_auto_revise() {
    let (_dir, db, writer, mut conn) = setup().await;
    let reg = demo_registry();
    let cfg = ExpediterConfig::default();
    let valid_head = "b".repeat(40);
    let pr_url = "https://github.com/acme/demo/pull/111";
    let branch = "order-up/head-111";
    let now = parse_strict_rfc3339_utc("2026-12-30T10:30:00Z").unwrap();
    let batch_key = review_batch_key(pr_url, &valid_head, &[1111]);

    seed_open_pr_run(
        &db,
        &mut conn,
        OpenPrSeed {
            run_id: "r-head-fb",
            issue_id: -111,
            pr_url,
            branch,
            head: &valid_head,
            updated_rfc3339: "2026-12-30T04:00:00Z",
        },
    )
    .await;
    db.upsert_pr_ci_observation(UpsertPrCiObservationRequest {
        run_id: "r-head-fb".to_owned(),
        attempt: 1,
        head: valid_head.clone(),
        pr_url: pr_url.to_owned(),
        observed: "2026-12-30T10:00:00Z".to_owned(),
        checks_json: json!({
            "111": {
                "name": "cargo-test",
                "completed": "2026-12-30T10:00:00Z",
                "active_failure": true
            }
        })
        .to_string(),
    })
    .await
    .unwrap();
    db.upsert_pr_owner_feedback(UpsertPrOwnerFeedbackRequest {
        run_id: "r-head-fb".to_owned(),
        attempt: 1,
        head: valid_head.clone(),
        pr_url: pr_url.to_owned(),
        owner: "operator".to_owned(),
        observed: "2026-12-30T10:05:00Z".to_owned(),
        reviews_json: json!([{
            "id": 1111,
            "state": "CHANGES_REQUESTED",
            "body": "Fix it",
            "submitted_at": "2026-12-30T10:04:00Z",
            "comments": []
        }])
        .to_string(),
    })
    .await
    .unwrap();

    // Capture a valid planned CI proposal while published_head is valid.
    let baseline_inputs = db
        .read_handle()
        .collect_expediter_inputs(&reg)
        .await
        .unwrap();
    let baseline_plan = evaluate_expediter_sweep(
        &baseline_inputs.run_inputs,
        &BTreeMap::new(),
        &cfg,
        false,
        now,
    );
    assert_eq!(baseline_plan.proposals.len(), 1);

    let make_admit = |child_id: &str| {
        let task_spec = json!({
            "inputs": {
                "kind": "pr-revise",
                "pr_number": 111,
                "pr_url": pr_url,
                "head_branch": branch,
                "queued_head": valid_head,
                "auto_revise_batch_key": batch_key,
            }
        })
        .to_string();
        AdmitAutoReviseRunRequest::try_new_at_nanos(
            AdmitAutoReviseRunInput {
                run_req: InsertRunRequest {
                    run_id: Some(child_id.to_owned()),
                    issue_id: -1110,
                    identifier: "DEMO-111".to_owned(),
                    title: "Auto-revise PR #111".to_owned(),
                    instructions: "Address review.".to_owned(),
                    fingerprint: format!("fp-{child_id}"),
                    target_id: "demo".to_owned(),
                    profile_hash: reg.targets["demo"].digest(),
                    stage_id: String::new(),
                    stage_hash: None,
                    stage_spec: None,
                    task_spec: Some(task_spec),
                    feedback_parent: Some("r-head-fb".to_owned()),
                    attach_kind: None,
                    initial_stage: "queued".to_owned(),
                    initial_summary: "Queued.".to_owned(),
                },
                parent_run_id: "r-head-fb".to_owned(),
                parent_attempt: 1,
                target_id: "demo".to_owned(),
                pr_number: 111,
                normalized_pr_url: pr_url.to_owned(),
                head_branch: branch.to_owned(),
                tracked_head: valid_head.clone(),
                batch_key: batch_key.clone(),
                review_count: 1,
                max_auto_revisions_per_pr: 3,
                auto_revise_cooldown_secs: 60,
                repository: "acme/demo".to_owned(),
                forge_authority: None,
                now_unix: now.unix_timestamp(),
            },
            now.unix_timestamp_nanos(),
        )
        .unwrap()
    };

    // 1. Explicitly empty, whitespace, padded, short, and non-hex `published_head` values
    // MUST NOT fall back to valid older `head` in Expediter reader, Expediter writer, or auto-revise.
    let padded_head = format!(" {valid_head} ");
    let non_hex_40 = "z".repeat(40);
    for (idx, bad_ph) in [
        "",
        "   ",
        padded_head.as_str(),
        "short-sha",
        non_hex_40.as_str(),
    ]
    .into_iter()
    .enumerate()
    {
        sqlx::query("UPDATE runs SET published_head = ?, head = ? WHERE id = 'r-head-fb'")
            .bind(bad_ph)
            .bind(&valid_head)
            .execute(&mut conn)
            .await
            .unwrap();

        let bad_in = db
            .read_handle()
            .collect_expediter_inputs(&reg)
            .await
            .unwrap();
        let r = bad_in
            .run_inputs
            .iter()
            .find(|r| r.run_id == "r-head-fb")
            .unwrap();
        assert!(
            r.tracked_head.is_none(),
            "bad published_head {bad_ph:?} must not fall back to head"
        );
        assert!(r.ci_observation_invalid);
        assert!(r.owner_feedback_invalid);
        assert!(
            evaluate_expediter_sweep(&bad_in.run_inputs, &BTreeMap::new(), &cfg, false, now)
                .proposals
                .is_empty()
        );

        let ExpediterSweepOutcome::Recorded(w_res) = db
            .record_expediter_sweep(
                RecordExpediterSweepRequest::try_new_at_nanos(
                    RecordExpediterSweepInput {
                        observed_thread: None,
                        config: cfg.clone(),
                        plan: baseline_plan.clone(),
                        terminal_runs_count: 0,
                        now_unix: now.unix_timestamp(),
                        target_policies: ExpediterTargetPolicy::map_from_registry(&reg),
                        pass_heads: Default::default(),
                    },
                    now.unix_timestamp_nanos(),
                )
                .unwrap(),
            )
            .await
            .unwrap()
        else {
            panic!("expected Recorded");
        };
        assert!(
            w_res.new_proposals.is_empty(),
            "writer must reject bad published_head {bad_ph:?}"
        );

        assert_eq!(
            db.admit_auto_revise_run(make_admit(&format!("c-bad-ph-{idx}")))
                .await
                .unwrap(),
            AutoReviseAdmitOutcome::ParentStale,
            "auto-revise must reject bad published_head {bad_ph:?}"
        );
    }

    // 2. SQLite BLOB `published_head` with valid `head` also fails closed across both consumers.
    sqlx::query("UPDATE runs SET published_head = X'deadbeef', head = ? WHERE id = 'r-head-fb'")
        .bind(&valid_head)
        .execute(&mut conn)
        .await
        .unwrap();
    let blob_in = db
        .read_handle()
        .collect_expediter_inputs(&reg)
        .await
        .unwrap();
    let r_blob = blob_in
        .run_inputs
        .iter()
        .find(|r| r.run_id == "r-head-fb")
        .unwrap();
    assert!(r_blob.tracked_head.is_none());
    assert!(r_blob.ci_observation_invalid);
    assert!(r_blob.owner_feedback_invalid);
    let ExpediterSweepOutcome::Recorded(w_blob) = db
        .record_expediter_sweep(
            RecordExpediterSweepRequest::try_new_at_nanos(
                RecordExpediterSweepInput {
                    observed_thread: None,
                    config: cfg.clone(),
                    plan: baseline_plan.clone(),
                    terminal_runs_count: 0,
                    now_unix: now.unix_timestamp(),
                    target_policies: ExpediterTargetPolicy::map_from_registry(&reg),
                    pass_heads: Default::default(),
                },
                now.unix_timestamp_nanos(),
            )
            .unwrap(),
        )
        .await
        .unwrap()
    else {
        panic!("expected Recorded");
    };
    assert!(w_blob.new_proposals.is_empty());
    let blob_admit_err = db
        .admit_auto_revise_run(make_admit("c-blob-ph"))
        .await
        .expect_err("BLOB published_head must refuse admission");
    assert!(matches!(
        blob_admit_err,
        OrderWriteError::Domain(OrderUpError::InvalidData(_))
    ));

    // 3. Valid absence control (`published_head IS NULL`, valid `head`) falls back cleanly
    // across Expediter reader, Expediter writer, AND auto-revise admission.
    sqlx::query("UPDATE runs SET published_head = NULL, head = ? WHERE id = 'r-head-fb'")
        .bind(&valid_head)
        .execute(&mut conn)
        .await
        .unwrap();
    let null_in = db
        .read_handle()
        .collect_expediter_inputs(&reg)
        .await
        .unwrap();
    let r_null = null_in
        .run_inputs
        .iter()
        .find(|r| r.run_id == "r-head-fb")
        .unwrap();
    assert_eq!(r_null.tracked_head.as_deref(), Some(valid_head.as_str()));
    assert!(!r_null.ci_observation_invalid);
    assert!(!r_null.owner_feedback_invalid);
    let null_plan =
        evaluate_expediter_sweep(&null_in.run_inputs, &BTreeMap::new(), &cfg, false, now);
    assert_eq!(null_plan.proposals.len(), 1);

    let ExpediterSweepOutcome::Recorded(w_null) = db
        .record_expediter_sweep(
            RecordExpediterSweepRequest::try_new_at_nanos(
                RecordExpediterSweepInput {
                    observed_thread: None,
                    config: cfg,
                    plan: null_plan,
                    terminal_runs_count: 0,
                    now_unix: now.unix_timestamp(),
                    target_policies: ExpediterTargetPolicy::map_from_registry(&reg),
                    pass_heads: Default::default(),
                },
                now.unix_timestamp_nanos(),
            )
            .unwrap(),
        )
        .await
        .unwrap()
    else {
        panic!("expected Recorded");
    };
    assert_eq!(w_null.new_proposals.len(), 1);

    let ok_admit = db
        .admit_auto_revise_run(make_admit("c-null-ph-ok"))
        .await
        .unwrap();
    assert!(matches!(ok_admit, AutoReviseAdmitOutcome::Queued(q) if q.newly_inserted));

    close_writer(writer).await;
}

#[tokio::test]
async fn writer_revalidates_exact_target_policy_and_live_auto_revise_reason_precedence() {
    let (_dir, db, writer, mut conn) = setup().await;
    let enabled_reg = demo_registry();
    let mut disabled_reg = demo_registry();
    disabled_reg
        .targets
        .get_mut("demo")
        .unwrap()
        .pr_advance
        .auto_revise_on_owner_changes = false;

    let cfg = ExpediterConfig::default();
    let head = "d".repeat(40);
    let pr_url = "https://github.com/acme/demo/pull/112";
    let now = parse_strict_rfc3339_utc("2026-12-30T10:30:00Z").unwrap();
    let now_unix = now.unix_timestamp();

    seed_open_pr_run(
        &db,
        &mut conn,
        OpenPrSeed {
            run_id: "r-pol",
            issue_id: -112,
            pr_url,
            branch: "order-up/pol-112",
            head: &head,
            updated_rfc3339: "2026-12-30T08:00:00Z",
        },
    )
    .await;
    db.upsert_pr_owner_feedback(UpsertPrOwnerFeedbackRequest {
        run_id: "r-pol".to_owned(),
        attempt: 1,
        head: head.clone(),
        pr_url: pr_url.to_owned(),
        owner: "operator".to_owned(),
        observed: "2026-12-30T10:00:00Z".to_owned(),
        reviews_json: json!([{
            "id": 1201,
            "state": "CHANGES_REQUESTED",
            "body": "Needs change",
            "submitted_at": "2026-12-30T09:59:00Z",
            "comments": []
        }])
        .to_string(),
    })
    .await
    .unwrap();

    // Case A: Cap reached at planning -> cleared before submission -> writer MUST reject;
    // restoring cap -> writer MUST accept.
    let cap = enabled_reg.targets["demo"]
        .pr_advance
        .max_auto_revisions_per_pr;
    let mut capped_ledger = AutoReviseLedger::default();
    let open_set = BTreeSet::from([pr_url.to_owned()]);
    for i in 0..cap {
        capped_ledger.record_queued(
            pr_url.to_owned(),
            format!("earlier-batch-{i}"),
            format!("rev-prev-{i}"),
            now_unix - 1_000 + i64::from(i),
            &open_set,
        );
    }
    db.set_setting(
        PR_AUTO_REVISE_SETTING_KEY.to_owned(),
        serde_json::to_value(&capped_ledger).unwrap(),
    )
    .await
    .unwrap();

    let cap_inputs = db
        .read_handle()
        .collect_expediter_inputs(&enabled_reg)
        .await
        .unwrap();
    let cap_plan =
        evaluate_expediter_sweep(&cap_inputs.run_inputs, &BTreeMap::new(), &cfg, false, now);
    assert_eq!(cap_plan.proposals.len(), 1);
    assert!(cap_plan.proposals[0]
        .reason
        .contains("auto-revise cap reached"));

    // Clear ledger before writer commits -> live run is no longer cap-reached!
    db.delete_setting(PR_AUTO_REVISE_SETTING_KEY.to_owned())
        .await
        .unwrap();
    let ExpediterSweepOutcome::Recorded(r_cleared) = db
        .record_expediter_sweep(
            RecordExpediterSweepRequest::try_new_at_nanos(
                RecordExpediterSweepInput {
                    observed_thread: None,
                    config: cfg.clone(),
                    plan: cap_plan.clone(),
                    terminal_runs_count: 0,
                    now_unix,
                    target_policies: ExpediterTargetPolicy::map_from_registry(&enabled_reg),
                    pass_heads: Default::default(),
                },
                now.unix_timestamp_nanos(),
            )
            .unwrap(),
        )
        .await
        .unwrap()
    else {
        panic!("expected Recorded");
    };
    assert!(
        r_cleared.new_proposals.is_empty(),
        "writer must reject cap-reached proposal once cap is cleared before commit"
    );

    // Restore cap -> writer accepts exact cap-reached proposal.
    db.set_setting(
        PR_AUTO_REVISE_SETTING_KEY.to_owned(),
        serde_json::to_value(&capped_ledger).unwrap(),
    )
    .await
    .unwrap();
    let ExpediterSweepOutcome::Recorded(r_capped_ok) = db
        .record_expediter_sweep(
            RecordExpediterSweepRequest::try_new_at_nanos(
                RecordExpediterSweepInput {
                    observed_thread: None,
                    config: cfg.clone(),
                    plan: cap_plan.clone(),
                    terminal_runs_count: 0,
                    now_unix,
                    target_policies: ExpediterTargetPolicy::map_from_registry(&enabled_reg),
                    pass_heads: Default::default(),
                },
                now.unix_timestamp_nanos(),
            )
            .unwrap(),
        )
        .await
        .unwrap()
    else {
        panic!("expected Recorded");
    };
    assert_eq!(r_capped_ok.new_proposals.len(), 1);

    // Case B: Disabled vs enabled target policy.
    // Even while cap is reached, submitting a `disabled` proposal under `enabled` policy
    // MUST be rejected (no plausible-reason allowlist), and vice versa.
    db.delete_setting(WORKSTREAM_EXPEDITER_SETTING_KEY.to_owned())
        .await
        .unwrap();
    let disabled_inputs = db
        .read_handle()
        .collect_expediter_inputs(&disabled_reg)
        .await
        .unwrap();
    let disabled_plan = evaluate_expediter_sweep(
        &disabled_inputs.run_inputs,
        &BTreeMap::new(),
        &cfg,
        false,
        now,
    );
    assert_eq!(disabled_plan.proposals.len(), 1);
    assert!(disabled_plan.proposals[0]
        .reason
        .contains("automatic revision is disabled"));

    let ExpediterSweepOutcome::Recorded(r_mismatch_en) = db
        .record_expediter_sweep(
            RecordExpediterSweepRequest::try_new_at_nanos(
                RecordExpediterSweepInput {
                    observed_thread: None,
                    config: cfg.clone(),
                    plan: disabled_plan.clone(),
                    terminal_runs_count: 0,
                    now_unix,
                    target_policies: ExpediterTargetPolicy::map_from_registry(&enabled_reg),
                    pass_heads: Default::default(),
                },
                now.unix_timestamp_nanos(),
            )
            .unwrap(),
        )
        .await
        .unwrap()
    else {
        panic!("expected Recorded");
    };
    assert!(
        r_mismatch_en.new_proposals.is_empty(),
        "writer must reject disabled-reason proposal when target policy enables auto-revise"
    );

    let ExpediterSweepOutcome::Recorded(r_mismatch_dis) = db
        .record_expediter_sweep(
            RecordExpediterSweepRequest::try_new_at_nanos(
                RecordExpediterSweepInput {
                    observed_thread: None,
                    config: cfg.clone(),
                    plan: cap_plan,
                    terminal_runs_count: 0,
                    now_unix,
                    target_policies: ExpediterTargetPolicy::map_from_registry(&disabled_reg),
                    pass_heads: Default::default(),
                },
                now.unix_timestamp_nanos(),
            )
            .unwrap(),
        )
        .await
        .unwrap()
    else {
        panic!("expected Recorded");
    };
    assert!(
        r_mismatch_dis.new_proposals.is_empty(),
        "writer must reject cap-reached proposal when target policy disables auto-revise (planner precedence)"
    );

    let ExpediterSweepOutcome::Recorded(r_dis_ok) = db
        .record_expediter_sweep(
            RecordExpediterSweepRequest::try_new_at_nanos(
                RecordExpediterSweepInput {
                    observed_thread: None,
                    config: cfg.clone(),
                    plan: disabled_plan.clone(),
                    terminal_runs_count: 0,
                    now_unix,
                    target_policies: ExpediterTargetPolicy::map_from_registry(&disabled_reg),
                    pass_heads: Default::default(),
                },
                now.unix_timestamp_nanos(),
            )
            .unwrap(),
        )
        .await
        .unwrap()
    else {
        panic!("expected Recorded");
    };
    assert_eq!(r_dis_ok.new_proposals.len(), 1);

    // Case C: Unreadable ledger + planner precedence (`disabled` beats `ledger unreadable`).
    db.delete_setting(WORKSTREAM_EXPEDITER_SETTING_KEY.to_owned())
        .await
        .unwrap();
    sqlx::query("INSERT OR REPLACE INTO settings (key, value) VALUES (?, '{corrupt')")
        .bind(PR_AUTO_REVISE_SETTING_KEY)
        .execute(&mut conn)
        .await
        .unwrap();
    let corrupt_en_inputs = db
        .read_handle()
        .collect_expediter_inputs(&enabled_reg)
        .await
        .unwrap();
    let corrupt_en_plan = evaluate_expediter_sweep(
        &corrupt_en_inputs.run_inputs,
        &BTreeMap::new(),
        &cfg,
        false,
        now,
    );
    assert_eq!(corrupt_en_plan.proposals.len(), 1);
    assert!(corrupt_en_plan.proposals[0]
        .reason
        .contains("auto-revise ledger is unreadable"));

    // Under disabled policy + corrupt ledger, planner precedence selects `disabled` (NOT unreadable).
    let ExpediterSweepOutcome::Recorded(r_prec_reject) = db
        .record_expediter_sweep(
            RecordExpediterSweepRequest::try_new_at_nanos(
                RecordExpediterSweepInput {
                    observed_thread: None,
                    config: cfg.clone(),
                    plan: corrupt_en_plan.clone(),
                    terminal_runs_count: 0,
                    now_unix,
                    target_policies: ExpediterTargetPolicy::map_from_registry(&disabled_reg),
                    pass_heads: Default::default(),
                },
                now.unix_timestamp_nanos(),
            )
            .unwrap(),
        )
        .await
        .unwrap()
    else {
        panic!("expected Recorded");
    };
    assert!(
        r_prec_reject.new_proposals.is_empty(),
        "disabled target policy takes precedence over unreadable ledger"
    );

    // Under enabled policy + corrupt ledger, writer accepts exact unreadable-ledger proposal.
    let ExpediterSweepOutcome::Recorded(r_unr_ok) = db
        .record_expediter_sweep(
            RecordExpediterSweepRequest::try_new_at_nanos(
                RecordExpediterSweepInput {
                    observed_thread: None,
                    config: cfg.clone(),
                    plan: corrupt_en_plan.clone(),
                    terminal_runs_count: 0,
                    now_unix,
                    target_policies: ExpediterTargetPolicy::map_from_registry(&enabled_reg),
                    pass_heads: Default::default(),
                },
                now.unix_timestamp_nanos(),
            )
            .unwrap(),
        )
        .await
        .unwrap()
    else {
        panic!("expected Recorded");
    };
    assert_eq!(r_unr_ok.new_proposals.len(), 1);

    // Repair ledger -> stale unreadable-ledger proposal is now rejected.
    db.delete_setting(WORKSTREAM_EXPEDITER_SETTING_KEY.to_owned())
        .await
        .unwrap();
    db.delete_setting(PR_AUTO_REVISE_SETTING_KEY.to_owned())
        .await
        .unwrap();
    let ExpediterSweepOutcome::Recorded(r_repaired) = db
        .record_expediter_sweep(
            RecordExpediterSweepRequest::try_new_at_nanos(
                RecordExpediterSweepInput {
                    observed_thread: None,
                    config: cfg,
                    plan: corrupt_en_plan,
                    terminal_runs_count: 0,
                    now_unix,
                    target_policies: ExpediterTargetPolicy::map_from_registry(&enabled_reg),
                    pass_heads: Default::default(),
                },
                now.unix_timestamp_nanos(),
            )
            .unwrap(),
        )
        .await
        .unwrap()
    else {
        panic!("expected Recorded");
    };
    assert!(
        r_repaired.new_proposals.is_empty(),
        "writer must reject unreadable-ledger proposal once ledger is repaired"
    );

    close_writer(writer).await;
}

#[tokio::test]
async fn pending_pr_branch_update_blocks_expediter_planning_and_writer_without_consuming_cooldown()
{
    let (_dir, db, writer, mut conn) = setup().await;
    let reg = demo_registry();
    let cfg = ExpediterConfig::default();

    let head_a = "a".repeat(40);
    let head_b = "b".repeat(40);
    let url_a = "https://github.com/acme/demo/pull/601";
    let url_b = "https://github.com/acme/demo/pull/602";

    seed_open_pr_run(
        &db,
        &mut conn,
        OpenPrSeed {
            run_id: "run-pending-a",
            issue_id: -601,
            pr_url: url_a,
            branch: "order-up/pending-a",
            head: &head_a,
            updated_rfc3339: "2026-12-30T05:00:00Z",
        },
    )
    .await;
    seed_open_pr_run(
        &db,
        &mut conn,
        OpenPrSeed {
            run_id: "run-healthy-b",
            issue_id: -602,
            pr_url: url_b,
            branch: "order-up/healthy-b",
            head: &head_b,
            updated_rfc3339: "2026-12-30T05:00:00Z",
        },
    )
    .await;

    let checks_json = json!({
        "6011": {
            "name": "cargo-test",
            "completed": "2026-12-30T10:00:00Z",
            "url": "https://example.invalid/6011",
            "active_failure": true
        }
    })
    .to_string();
    for (run_id, head, pr_url) in [
        ("run-pending-a", &head_a, url_a),
        ("run-healthy-b", &head_b, url_b),
    ] {
        db.upsert_pr_ci_observation(UpsertPrCiObservationRequest {
            run_id: run_id.to_owned(),
            attempt: 1,
            head: head.clone(),
            pr_url: pr_url.to_owned(),
            observed: "2026-12-30T10:01:00Z".to_owned(),
            checks_json: checks_json.clone(),
        })
        .await
        .unwrap();
        db.upsert_pr_owner_feedback(UpsertPrOwnerFeedbackRequest {
            run_id: run_id.to_owned(),
            attempt: 1,
            head: head.clone(),
            pr_url: pr_url.to_owned(),
            owner: "owner".to_owned(),
            observed: "2026-12-30T10:01:00Z".to_owned(),
            reviews_json: "[]".to_owned(),
        })
        .await
        .unwrap();
    }

    // Confirm durable taint is Clear throughout.
    assert!(db
        .setting_value(PR_WATCH_OBSERVATIONS_TAINTED_KEY)
        .await
        .unwrap()
        .is_none());

    let sweep_ts = parse_strict_rfc3339_utc("2026-12-30T10:15:00Z").unwrap();
    let sweep_unix = sweep_ts.unix_timestamp();
    let sweep_nanos = sweep_ts.unix_timestamp_nanos();
    let pending_key = pending_pr_branch_update_key("run-pending-a", 1);

    let valid_intent_json = serde_json::to_string(&PendingPrBranchUpdate {
        run_id: "run-pending-a".to_owned(),
        attempt: 1,
        target_id: "demo".to_owned(),
        profile_hash: reg.targets["demo"].digest(),
        repository: "acme/demo".to_owned(),
        pr_url: url_a.to_owned(),
        pr_number: 601,
        branch: "order-up/pending-a".to_owned(),
        base_branch: "main".to_owned(),
        previous_head: head_a.clone(),
        expected_base_oid: "0".repeat(40),
        expected_is_draft: true,
        actor_owner: "operator".to_owned(),
        server_id: "srv-1".to_owned(),
        conversation_agent_id: "agent-1".to_owned(),
        submission_id: "sub-601".to_owned(),
        status: PendingPrBranchUpdateStatus::Pending,
        observed_head: None,
        reason: None,
    })
    .unwrap();

    // 1. Introduce intent BEFORE planning (valid unresolved JSON, malformed JSON, and SQLite BLOB).
    for label in ["unresolved_json", "malformed_json", "blob_value"] {
        match label {
            "unresolved_json" => {
                sqlx::query("INSERT OR REPLACE INTO settings (key, value) VALUES (?1, ?2)")
                    .bind(&pending_key)
                    .bind(&valid_intent_json)
                    .execute(&mut conn)
                    .await
                    .unwrap();
            }
            "malformed_json" => {
                sqlx::query("INSERT OR REPLACE INTO settings (key, value) VALUES (?1, '{corrupt')")
                    .bind(&pending_key)
                    .execute(&mut conn)
                    .await
                    .unwrap();
            }
            "blob_value" => {
                sqlx::query(
                    "INSERT OR REPLACE INTO settings (key, value) VALUES (?1, X'deadbeef')",
                )
                .bind(&pending_key)
                .execute(&mut conn)
                .await
                .unwrap();
            }
            _ => unreachable!(),
        }
        let inputs = db
            .read_handle()
            .collect_expediter_inputs(&reg)
            .await
            .unwrap();
        let in_a = inputs
            .run_inputs
            .iter()
            .find(|r| r.run_id == "run-pending-a")
            .unwrap();
        let in_b = inputs
            .run_inputs
            .iter()
            .find(|r| r.run_id == "run-healthy-b")
            .unwrap();
        assert!(
            in_a.ci_observation_invalid && in_a.owner_feedback_invalid,
            "before-planning {label}: affected PR must fail closed"
        );
        assert!(
            !in_b.ci_observation_invalid && !in_b.owner_feedback_invalid,
            "before-planning {label}: unrelated healthy PR must stay valid"
        );
        let plan = evaluate_expediter_sweep(
            &inputs.run_inputs,
            &BTreeMap::new(),
            &cfg,
            inputs.hold_active,
            sweep_ts,
        );
        assert_eq!(
            plan.proposals.len(),
            1,
            "before-planning {label}: only healthy PR should propose"
        );
        assert_eq!(plan.proposals[0].run_id, "run-healthy-b");
        assert_eq!(
            plan.proposals[0].action,
            ExpediterActionKind::EnqueueReviseForCi
        );
    }

    // 2. Introduce intent AFTER planning and BEFORE write: writer must reject stale proposal
    // without consuming cooldown for affected PR while still recording unrelated healthy PR.
    db.delete_setting(pending_key.clone()).await.unwrap();
    let baseline_inputs = db
        .read_handle()
        .collect_expediter_inputs(&reg)
        .await
        .unwrap();
    let two_pr_plan = evaluate_expediter_sweep(
        &baseline_inputs.run_inputs,
        &BTreeMap::new(),
        &cfg,
        baseline_inputs.hold_active,
        sweep_ts,
    );
    assert_eq!(two_pr_plan.proposals.len(), 2);
    let fp_a = two_pr_plan
        .proposals
        .iter()
        .find(|p| p.run_id == "run-pending-a")
        .unwrap()
        .fingerprint
        .clone();
    let fp_b = two_pr_plan
        .proposals
        .iter()
        .find(|p| p.run_id == "run-healthy-b")
        .unwrap()
        .fingerprint
        .clone();

    for label in ["unresolved_json", "malformed_json", "blob_value"] {
        db.delete_setting(WORKSTREAM_EXPEDITER_SETTING_KEY.to_owned())
            .await
            .unwrap();
        match label {
            "unresolved_json" => {
                sqlx::query("INSERT OR REPLACE INTO settings (key, value) VALUES (?1, ?2)")
                    .bind(&pending_key)
                    .bind(&valid_intent_json)
                    .execute(&mut conn)
                    .await
                    .unwrap();
            }
            "malformed_json" => {
                sqlx::query("INSERT OR REPLACE INTO settings (key, value) VALUES (?1, '{corrupt')")
                    .bind(&pending_key)
                    .execute(&mut conn)
                    .await
                    .unwrap();
            }
            "blob_value" => {
                sqlx::query(
                    "INSERT OR REPLACE INTO settings (key, value) VALUES (?1, X'deadbeef')",
                )
                .bind(&pending_key)
                .execute(&mut conn)
                .await
                .unwrap();
            }
            _ => unreachable!(),
        }
        let req = RecordExpediterSweepRequest::try_new_at_nanos(
            RecordExpediterSweepInput {
                observed_thread: None,
                config: cfg.clone(),
                plan: two_pr_plan.clone(),
                terminal_runs_count: 0,
                now_unix: sweep_unix,
                target_policies: ExpediterTargetPolicy::map_from_registry(&reg),
                pass_heads: Default::default(),
            },
            sweep_nanos,
        )
        .unwrap();
        let ExpediterSweepOutcome::Recorded(rec) = db.record_expediter_sweep(req).await.unwrap()
        else {
            panic!("expected Recorded");
        };
        assert_eq!(
            rec.new_proposals.len(),
            1,
            "after-planning {label}: writer must drop affected PR and keep healthy PR"
        );
        assert_eq!(rec.new_proposals[0].run_id, "run-healthy-b");
        assert!(
            !rec.state.cooldowns.contains_key(&fp_a),
            "after-planning {label}: dropped affected PR must NOT consume cooldown"
        );
        assert!(
            rec.state.cooldowns.contains_key(&fp_b),
            "after-planning {label}: healthy PR must record normally"
        );
    }

    // 3. Resolve intent + record fresh observation -> affected PR regains normal eligibility
    // immediately at the exact same timestamp (proving zero cooldown was consumed).
    db.delete_setting(pending_key).await.unwrap();
    db.upsert_pr_ci_observation(UpsertPrCiObservationRequest {
        run_id: "run-pending-a".to_owned(),
        attempt: 1,
        head: head_a.clone(),
        pr_url: url_a.to_owned(),
        observed: "2026-12-30T10:14:00Z".to_owned(),
        checks_json,
    })
    .await
    .unwrap();
    db.upsert_pr_owner_feedback(UpsertPrOwnerFeedbackRequest {
        run_id: "run-pending-a".to_owned(),
        attempt: 1,
        head: head_a,
        pr_url: url_a.to_owned(),
        owner: "owner".to_owned(),
        observed: "2026-12-30T10:14:00Z".to_owned(),
        reviews_json: "[]".to_owned(),
    })
    .await
    .unwrap();

    let recovered_inputs = db
        .read_handle()
        .collect_expediter_inputs(&reg)
        .await
        .unwrap();
    let recovered_a = recovered_inputs
        .run_inputs
        .iter()
        .find(|r| r.run_id == "run-pending-a")
        .unwrap();
    assert!(!recovered_a.ci_observation_invalid && !recovered_a.owner_feedback_invalid);
    let recovered_plan = evaluate_expediter_sweep(
        &recovered_inputs.run_inputs,
        &BTreeMap::new(),
        &cfg,
        recovered_inputs.hold_active,
        sweep_ts,
    );
    let rec_req = RecordExpediterSweepRequest::try_new_at_nanos(
        RecordExpediterSweepInput {
            observed_thread: None,
            config: cfg,
            plan: recovered_plan,
            terminal_runs_count: 0,
            now_unix: sweep_unix,
            target_policies: ExpediterTargetPolicy::map_from_registry(&reg),
            pass_heads: Default::default(),
        },
        sweep_nanos,
    )
    .unwrap();
    let ExpediterSweepOutcome::Recorded(final_rec) =
        db.record_expediter_sweep(rec_req).await.unwrap()
    else {
        panic!("expected Recorded");
    };
    assert_eq!(
        final_rec.new_proposals.len(),
        1,
        "resolved affected PR must immediately record without wasted cooldown while healthy PR stays on cooldown"
    );
    assert_eq!(final_rec.new_proposals[0].run_id, "run-pending-a");
    assert_eq!(
        final_rec.new_proposals[0].action,
        ExpediterActionKind::EnqueueReviseForCi
    );

    close_writer(writer).await;
}

#[tokio::test]
async fn evals_recent_runs_fast_and_needs_you_waiting_fail_closed_on_blob_published_head() {
    let (dir, db, writer, mut conn) = setup().await;
    let reg = demo_registry();
    let profile = &reg.targets["demo"];
    let good_head = "c".repeat(40);
    let now = parse_strict_rfc3339_utc("2026-12-30T10:15:00Z").unwrap();

    // Seed one healthy pr_open run and one current needs_you run.
    seed_open_pr_run(
        &db,
        &mut conn,
        OpenPrSeed {
            run_id: "run-eval-good",
            issue_id: -701,
            pr_url: "https://github.com/acme/demo/pull/701",
            branch: "order-up/eval-good",
            head: &good_head,
            updated_rfc3339: "2026-12-30T10:00:00Z",
        },
    )
    .await;
    db.insert_run_with_repository(
        InsertRunRequest {
            run_id: Some("run-needs-you-blob".to_owned()),
            issue_id: -702,
            identifier: "DEMO-702".to_owned(),
            title: "Current needs_you row".to_owned(),
            instructions: "Test needs_you.".to_owned(),
            fingerprint: "fp-needs-you-702".to_owned(),
            target_id: "demo".to_owned(),
            profile_hash: profile.digest(),
            stage_id: String::new(),
            stage_hash: None,
            stage_spec: None,
            task_spec: None,
            feedback_parent: None,
            attach_kind: None,
            initial_stage: "needs_you".to_owned(),
            initial_summary: "Needs owner input.".to_owned(),
        },
        profile.repository.clone(),
        profile.trusted_forge_authority(),
    )
    .await
    .unwrap();
    db.update_run_fields(UpdateRunFieldsRequest {
        run_id: "run-needs-you-blob".to_owned(),
        head: Some(good_head.clone()),
        published_head: Some(good_head.clone()),
        ..Default::default()
    })
    .await
    .unwrap();

    let pool = sqlx::SqlitePool::connect_with(
        SqliteConnectOptions::new().filename(dir.path().join("runs.sqlite3")),
    )
    .await
    .unwrap();

    // 1. Good-row controls: both readers succeed and return expected rows.
    let good_fast = db
        .read_handle()
        .recent_runs_fast(20, None, now)
        .await
        .expect("recent_runs_fast should succeed on valid rows");
    assert_eq!(good_fast.runs.len(), 2);

    let good_waiting = order_up_db::needs_you::waiting(&pool)
        .await
        .expect("needs_you::waiting should succeed on valid rows");
    assert_eq!(good_waiting.len(), 1);
    assert_eq!(good_waiting[0].run.id, "run-needs-you-blob");

    // 2. Corrupt published_head = X'deadbeef' on the current needs_you row:
    // both actual readers must return Err without panicking.
    sqlx::query("UPDATE runs SET published_head = X'deadbeef' WHERE id = 'run-needs-you-blob'")
        .execute(&mut conn)
        .await
        .unwrap();
    assert!(
        db.read_handle()
            .recent_runs_fast(20, None, now)
            .await
            .is_err(),
        "evals::recent_runs_fast must return Err rather than panicking on BLOB published_head"
    );
    assert!(
        order_up_db::needs_you::waiting(&pool).await.is_err(),
        "needs_you::waiting must return Err rather than panicking on BLOB published_head"
    );

    // 3. Repair published_head -> both readers recover cleanly.
    sqlx::query("UPDATE runs SET published_head = ?1 WHERE id = 'run-needs-you-blob'")
        .bind(&good_head)
        .execute(&mut conn)
        .await
        .unwrap();
    let repaired_fast = db
        .read_handle()
        .recent_runs_fast(20, None, now)
        .await
        .expect("recent_runs_fast should recover after repair");
    assert_eq!(repaired_fast.runs.len(), 2);
    let repaired_waiting = order_up_db::needs_you::waiting(&pool)
        .await
        .expect("needs_you::waiting should recover after repair");
    assert_eq!(repaired_waiting.len(), 1);
    assert_eq!(repaired_waiting[0].run.id, "run-needs-you-blob");

    pool.close().await;
    close_writer(writer).await;
}
