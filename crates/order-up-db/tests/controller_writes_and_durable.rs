//! Integration tests for `OrderUpWriteDb` controller mutations, startup recovery
//! across all executing stages, stop settlement, station/offer ticks, and
//! crash-safe WAL replay + deduplication of durable `outbox` and `publication_claims`
//! commands via `sole-writer`'s `durable` journal.

use std::collections::{BTreeMap, HashSet};
use std::time::Duration;

use order_up_core::kinds::{KindDefinition, StationDef};
use order_up_db::{
    verifier_identity, AbandonPublicationRequest, BrowserReviewCheckRequest,
    BrowserReviewReplyRequest, ClaimPublicationRequest, CompletePublicationRequest,
    DurableSplitCommand, EnqueueOutboxRequest, InsertRunRequest, KeepKindVersionRequest,
    OrderUpWriteDb, OrderWriteError, PhaseActivityRequest, RecordCodingSessionRequest,
    RecordDeploymentRequest, RecordRoundRequest, RecordRunEventRequest, RecordTerminalPrRequest,
    RecordVerifierExecutionRequest, RecordWorkLessonRequest, RepeatRuleStat,
    UpdateRunFieldsRequest, ORDER_SPLITS_QUEUE,
};
use sole_writer::durable::{journal_path, State as DurableState};
use sole_writer::{WriteError, Writer, DEFAULT_QUEUE_WAIT};
use tempfile::TempDir;
use time::macros::datetime;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

#[ctor::ctor(unsafe)]
fn init_spanshot_for_db_integration_tests() {
    use std::cell::Cell;
    use tracing::span::Id;
    use tracing::Subscriber;
    use tracing_subscriber::layer::{Context, Layer, SubscriberExt as _};
    use tracing_subscriber::registry::LookupSpan;

    thread_local! {
        static THREAD_PANIC_EPOCH: Cell<u64> = const { Cell::new(0) };
        static MARKED_PANIC_EPOCH: Cell<u64> = const { Cell::new(0) };
    }

    struct PanicMarkLayer;
    impl<S> Layer<S> for PanicMarkLayer
    where
        S: Subscriber + for<'a> LookupSpan<'a>,
    {
        fn on_exit(&self, id: &Id, _ctx: Context<'_, S>) {
            if !std::thread::panicking() {
                return;
            }
            let epoch = THREAD_PANIC_EPOCH.with(Cell::get);
            if epoch == 0 {
                return;
            }
            let already_marked = MARKED_PANIC_EPOCH.with(|marked| {
                if marked.get() == epoch {
                    true
                } else {
                    marked.set(epoch);
                    false
                }
            });
            if !already_marked {
                let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    tracing::error!(parent: id.clone(), panic = true);
                }));
            }
        }
    }

    let cfg = match spanshot::TraceConfig::from_env_prefix("ORDER_UP_TRACE") {
        Ok(Some(found)) => Some(found),
        Ok(None) => spanshot::TraceConfig::from_env_prefix(spanshot::DEFAULT_ENV_PREFIX)
            .ok()
            .flatten(),
        Err(err) => {
            eprintln!("order-up-db integration test trace disabled: {err}");
            None
        }
    };
    let Some((path, mut config)) = cfg else {
        return;
    };
    config.plain_fields.clear();
    let layer = match spanshot::CompactTreeLayer::append_to(&path, config) {
        Ok(layer) => layer,
        Err(err) => {
            eprintln!("order-up-db integration test trace disabled: {err}");
            return;
        }
    };
    let subscriber = tracing_subscriber::registry()
        .with(layer)
        .with(PanicMarkLayer);
    if tracing::subscriber::set_global_default(subscriber).is_ok() {
        let previous = std::panic::take_hook();
        std::panic::set_hook(Box::new(move |info| {
            THREAD_PANIC_EPOCH.with(|epoch| {
                let next = epoch.get().wrapping_add(1);
                epoch.set(if next == 0 { 1 } else { next });
            });
            previous(info);
        }));
    }
}

async fn close_writer(writer: Writer) {
    let shutdown = CancellationToken::new();
    shutdown.cancel();
    writer.run(shutdown).await.unwrap();
}

fn refit_v1() -> KindDefinition {
    KindDefinition {
        kind: "refit".to_owned(),
        version: 1,
        name: "Refit".to_owned(),
        description: "Standard code refit.".to_owned(),
        suggest_for: vec![],
        inputs: vec!["issue".to_owned()],
        stations: vec![StationDef {
            id: "queued".to_owned(),
            name: "Queued".to_owned(),
            kind: "software.queue".to_owned(),
            needs: vec![],
            expects: vec![],
            produces: vec!["run".to_owned()],
            decider: "controller".to_owned(),
            task: None,
            segment: None,
            segment_version: None,
            fanout: None,
        }],
    }
}

fn refit_v2() -> KindDefinition {
    let mut def = refit_v1();
    def.version = 2;
    def.stations.push(StationDef {
        id: "decision".to_owned(),
        name: "Owner call".to_owned(),
        kind: "software.decision".to_owned(),
        needs: vec!["run".to_owned()],
        expects: vec![],
        produces: vec!["approval".to_owned()],
        decider: "owner".to_owned(),
        task: None,
        segment: None,
        segment_version: None,
        fanout: None,
    });
    def
}

fn sample_run_req(issue_id: i64, ident: &str, stage: &str) -> InsertRunRequest {
    InsertRunRequest {
        run_id: None,
        issue_id,
        identifier: ident.to_owned(),
        title: format!("Task {ident}"),
        instructions: "Implement feature with full test coverage and clean verification."
            .to_owned(),
        fingerprint: format!("fp-{ident}"),
        target_id: "order-up".to_owned(),
        profile_hash: "prof-hash-1".to_owned(),
        stage_id: String::new(),
        stage_hash: Some("stage-hash-1".to_owned()),
        stage_spec: None,
        task_spec: None,
        feedback_parent: None,
        attach_kind: Some("refit".to_owned()),
        initial_stage: stage.to_owned(),
        initial_summary: format!("Initial {stage}"),
    }
}

#[tokio::test]
async fn run_pr_observation_failure_rolls_back_the_run_and_delivery_event() {
    use sqlx::ConnectOptions as _;
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("runs.sqlite3");
    let (db, writer) = OrderUpWriteDb::open(&path, 32, None).await.unwrap();
    let id = db
        .insert_run_with_repository(
            sample_run_req(101, "T-101", "publishing"),
            "acme/repo".into(),
            Some("github.com".into()),
        )
        .await
        .unwrap()
        .run_id;
    let read = db.read_handle();
    let original = read.run_by_id(&id).await.unwrap().unwrap();
    let mut conn = sqlx::sqlite::SqliteConnectOptions::new()
        .filename(&path)
        .connect()
        .await
        .unwrap();
    sqlx::query(
        "CREATE TRIGGER reject_observation BEFORE INSERT ON run_pr_observations
         BEGIN SELECT RAISE(ABORT, 'forced observation failure'); END",
    )
    .execute(&mut conn)
    .await
    .unwrap();
    let err = db
        .update_run_fields(UpdateRunFieldsRequest {
            run_id: id.clone(),
            stage: Some("pr_open".into()),
            pr_url: Some("https://other.example/other/repo/pull/2".into()),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert!(
        err.to_string().contains("forced observation failure"),
        "{err}"
    );
    assert_eq!(read.run_by_id(&id).await.unwrap().unwrap(), original);
    let intact: bool = sqlx::query_scalar(
        "SELECT o.state = 'blank' AND o.parser_version = 1
            AND p.repository = 'acme/repo' AND p.forge_authority = 'github.com'
            AND (SELECT count(*) FROM delivery_events WHERE run_id = o.run_id) = 1
         FROM run_pr_observations o JOIN run_provenance p USING (run_id) WHERE o.run_id = ?",
    )
    .bind(&id)
    .fetch_one(&mut conn)
    .await
    .unwrap();
    assert!(intact);
    close_writer(writer).await;
}

#[tokio::test]
async fn startup_recovery_reconciles_all_executing_stages_and_settles_stops() {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("runs.sqlite3");
    let (db, writer) = OrderUpWriteDb::open(&db_path, 32, None).await.unwrap();
    db.mutations()
        .clock()
        .pin(Some(datetime!(2026-12-09 18:00:00 UTC)));

    db.keep_kind_version(KeepKindVersionRequest {
        definition: refit_v1(),
        sha256: "sha-v1".to_owned(),
    })
    .await
    .unwrap();

    // 1. Run stuck in `publishing` with complete base/head/tree -> moves to `publication_attention`.
    let pub_run = db
        .insert_run(sample_run_req(101, "LAB-101", "publishing"))
        .await
        .unwrap();
    db.update_run_fields(UpdateRunFieldsRequest {
        run_id: pub_run.run_id.clone(),
        base: Some("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".to_owned()),
        head: Some("bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb".to_owned()),
        tree: Some("cccccccccccccccccccccccccccccccccccccccc".to_owned()),
        ..Default::default()
    })
    .await
    .unwrap();

    // 2. Run stuck in `checking` with matching verifier execution identity -> `verification_queued`.
    let chk_run = db
        .insert_run(sample_run_req(102, "LAB-102", "checking"))
        .await
        .unwrap();
    db.update_run_fields(UpdateRunFieldsRequest {
        run_id: chk_run.run_id.clone(),
        base: Some("1111111111111111111111111111111111111111".to_owned()),
        head: Some("2222222222222222222222222222222222222222".to_owned()),
        tree: Some("3333333333333333333333333333333333333333".to_owned()),
        ..Default::default()
    })
    .await
    .unwrap();
    let chk_row = db
        .read_handle()
        .run_by_id(&chk_run.run_id)
        .await
        .unwrap()
        .unwrap();
    db.record_verifier_execution(RecordVerifierExecutionRequest {
        run_id: chk_run.run_id.clone(),
        attempt: 1,
        generation: 1,
        identity: verifier_identity(&chk_row),
        inputs_json: "{}".to_owned(),
    })
    .await
    .unwrap();

    // 3. Run stuck in `coding` WITH coding_sessions row -> kept in `coding` for reattach.
    let cod_run = db
        .insert_run(sample_run_req(103, "LAB-103", "coding"))
        .await
        .unwrap();
    db.record_coding_session(RecordCodingSessionRequest {
        run_id: cod_run.run_id.clone(),
        attempt: 1,
        session: Uuid::new_v4().to_string(),
        base: "4444444444444444444444444444444444444444".to_owned(),
        bundle: "/tmp/base.bundle".to_owned(),
        provider: "codex".to_owned(),
        model: "gpt-5.4".to_owned(),
        preferences_json: "{}".to_owned(),
        deadline_unix: datetime!(2026-12-09 19:00:00 UTC).unix_timestamp() as f64,
        agent_id: Some("agent-103".to_owned()),
        coder_family: Some("openai".to_owned()),
    })
    .await
    .unwrap();

    // 4. Run stuck in `preparing` (no recoverable checkpoint) -> moves to `interrupted`.
    let prep_run = db
        .insert_run(sample_run_req(104, "LAB-104", "preparing"))
        .await
        .unwrap();

    // 4b. Run stuck in `preparing` AFTER recording `coding_sessions` -> moves back to
    //     `queued` so `step_queued_to_coding` can adopt any already-launched worker.
    let prep_assigned_run = db
        .insert_run(sample_run_req(106, "LAB-106", "preparing"))
        .await
        .unwrap();
    db.record_coding_session(RecordCodingSessionRequest {
        run_id: prep_assigned_run.run_id.clone(),
        attempt: 1,
        session: Uuid::new_v4().to_string(),
        base: "6666666666666666666666666666666666666666".to_owned(),
        bundle: "/tmp/base-106.bundle".to_owned(),
        provider: "codex".to_owned(),
        model: "gpt-5.4".to_owned(),
        preferences_json: "{}".to_owned(),
        deadline_unix: datetime!(2026-12-09 19:00:00 UTC).unix_timestamp() as f64,
        agent_id: None,
        coder_family: Some("openai".to_owned()),
    })
    .await
    .unwrap();

    // 5. Run stuck in `reviewing` with active review handle -> moves to `review_queued`.
    let rev_run = db
        .insert_run(sample_run_req(105, "LAB-105", "reviewing"))
        .await
        .unwrap();
    db.update_run_fields(UpdateRunFieldsRequest {
        run_id: rev_run.run_id.clone(),
        head: Some("5555555555555555555555555555555555555555".to_owned()),
        ..Default::default()
    })
    .await
    .unwrap();
    let round_id = db
        .record_round(RecordRoundRequest {
            run_id: rev_run.run_id.clone(),
            attempt: 1,
            round: 1,
            kind: "review".to_owned(),
            head: Some("5555555555555555555555555555555555555555".to_owned()),
            started: "2026-12-09T17:50:00Z".to_owned(),
            finished: None,
            outcome: None,
            detail: None,
            reviewer_provider: Some("claude".to_owned()),
        })
        .await
        .unwrap();
    // Seed `review_handles` across a simulated restart so recovery finds the saved review handle.
    close_writer(writer).await;
    {
        use sqlx::ConnectOptions;
        let mut raw_conn = sqlx::sqlite::SqliteConnectOptions::new()
            .filename(&db_path)
            .connect()
            .await
            .unwrap();
        sqlx::query("INSERT INTO review_handles (round_id, session, deadline) VALUES (?, ?, ?)")
            .bind(round_id)
            .bind(Uuid::new_v4().to_string())
            .bind(datetime!(2026-12-09 19:00:00 UTC).unix_timestamp() as f64)
            .execute(&mut raw_conn)
            .await
            .unwrap();
    }
    let (db, writer) = OrderUpWriteDb::open(&db_path, 32, None).await.unwrap();
    db.mutations()
        .clock()
        .pin(Some(datetime!(2026-12-09 18:00:00 UTC)));

    let mut profiles = BTreeMap::new();
    profiles.insert(
        "order-up".to_owned(),
        (
            "example/order-up".to_owned(),
            "main".to_owned(),
            "prof-hash-1".to_owned(),
        ),
    );
    let recovered = db.recover_interrupted_runs(profiles).await.unwrap();
    assert_eq!(
        recovered.moved_to_publication_attention,
        vec![pub_run.run_id.clone()]
    );
    assert_eq!(
        recovered.moved_to_review_queued,
        vec![rev_run.run_id.clone()]
    );
    assert_eq!(
        recovered.moved_to_verification_queued,
        vec![chk_run.run_id.clone()]
    );
    assert_eq!(recovered.kept_coding_reattach, vec![cod_run.run_id.clone()]);
    assert_eq!(
        recovered.moved_to_queued_adoption,
        vec![prep_assigned_run.run_id.clone()]
    );
    assert_eq!(recovered.interrupted_run_ids, vec![prep_run.run_id.clone()]);

    let prep_assigned_after = db
        .read_handle()
        .run_by_id(&prep_assigned_run.run_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(prep_assigned_after.stage, "queued");

    let pub_after = db
        .read_handle()
        .run_by_id(&pub_run.run_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(pub_after.stage, "publication_attention");
    assert!(db
        .publication_claim(&pub_run.run_id)
        .await
        .unwrap()
        .is_some());

    // Settle stops: request cancel on `chk_run` (now in verification_queued) and expire `cod_run` clock.
    db.request_cancel(chk_run.run_id.clone()).await.unwrap();
    db.mutations()
        .clock()
        .pin(Some(datetime!(2026-12-09 20:00:00 UTC)));
    let coder_stopped = db.settle_stops(HashSet::new()).await.unwrap();
    assert!(coder_stopped);

    let chk_final = db
        .read_handle()
        .run_by_id(&chk_run.run_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(chk_final.stage, "cancelled");
    let cod_final = db
        .read_handle()
        .run_by_id(&cod_run.run_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(cod_final.stage, "needs_you");

    // Offer tick & station tick.
    db.keep_kind_version(KeepKindVersionRequest {
        definition: refit_v2(),
        sha256: "sha-v2".to_owned(),
    })
    .await
    .unwrap();
    let offer_out = db.run_offer_tick(String::new(), 10).await.unwrap();
    assert!(offer_out.offers_created >= 1);

    let station_out = db
        .run_station_tick(String::new(), 10, vec!["staging".to_owned()])
        .await
        .unwrap();
    assert!(station_out.visited >= 1);

    // Phase activity + deployment + browser review round-trips.
    let act = PhaseActivityRequest {
        run_id: chk_run.run_id.clone(),
        attempt: 1,
        target: "order-up".to_owned(),
        revision: "2222222222222222222222222222222222222222".to_owned(),
        pid: 4242,
        boot: "boot-test-1".to_owned(),
        started: "2026-12-09T18:01:00Z".to_owned(),
    };
    db.record_phase_activity(act.clone()).await.unwrap();
    db.clear_phase_activity(act).await.unwrap();
    db.record_delivery_deployment(RecordDeploymentRequest {
        run_id: chk_run.run_id.clone(),
        attempt: 1,
        target: "order-up".to_owned(),
        revision: "2222222222222222222222222222222222222222".to_owned(),
        environment: "staging".to_owned(),
        observed_at: 1_796_840_000.0,
    })
    .await
    .unwrap();
    db.record_browser_review_reply(BrowserReviewReplyRequest {
        session: "sess-1".to_owned(),
        head: "2222222222222222222222222222222222222222".to_owned(),
        request_id: "req-1".to_owned(),
        command_json: r#"{"op":"navigate"}"#.to_owned(),
        reply_json: Some(r#"{"ok":true}"#.to_owned()),
    })
    .await
    .unwrap();
    db.record_browser_review_check(BrowserReviewCheckRequest {
        session: "sess-1".to_owned(),
        head: "2222222222222222222222222222222222222222".to_owned(),
        criterion: "renders header".to_owned(),
        step: 1,
    })
    .await
    .unwrap();

    close_writer(writer).await;
}

const CRASH_DB: &str = "ORDER_UP_TEST_CRASH_DB";
const CRASH_EXIT: i32 = 73;

fn replay_requests() -> (EnqueueOutboxRequest, ClaimPublicationRequest) {
    let outbox = EnqueueOutboxRequest {
        op_key: "crash-test-msg".to_owned(),
        issue_id: 200,
        content: "Durable outbox message after crash".to_owned(),
    };
    let claim = ClaimPublicationRequest {
        run_id: "crash-test-run".to_owned(),
        repository: "example/order-up".to_owned(),
        base_ref: "main".to_owned(),
        branch: "order-up/lab-200".to_owned(),
        head: "deadbeefdeadbeefdeadbeefdeadbeefdeadbeef".to_owned(),
    };
    (outbox, claim)
}

#[tokio::test]
#[ignore = "child process of the durable replay test"]
async fn crash_after_journaling_before_sqlite_apply() {
    let Some(path) = std::env::var_os(CRASH_DB) else {
        return;
    };
    let db_path = std::path::Path::new(&path);
    let (db, _writer) = OrderUpWriteDb::open(db_path, 16, None).await.unwrap();
    let (outbox, claim) = replay_requests();
    let run_id = claim.run_id.clone();
    db.insert_run(InsertRunRequest {
        run_id: Some(run_id.clone()),
        ..sample_run_req(200, "LAB-200", "publish_queued")
    })
    .await
    .unwrap();
    db.update_run_fields(UpdateRunFieldsRequest {
        run_id: run_id.clone(),
        head: Some(claim.head.clone()),
        tree: Some("cafebabecafebabecafebabecafebabecafebabe".to_owned()),
        base: Some("1234567812345678123456781234567812345678".to_owned()),
        ..Default::default()
    })
    .await
    .unwrap();

    let (reached, _release) = db.mutations().hold();
    reached.await.unwrap();
    for cmd in [
        DurableSplitCommand::EnqueueOutbox(outbox.clone()),
        DurableSplitCommand::ClaimPublication(claim),
    ] {
        let receipt = db.submit_durable_split(cmd).await.unwrap();
        assert_eq!(receipt.state, DurableState::Queued);
    }

    let wal = journal_path(db_path, ORDER_SPLITS_QUEUE).unwrap();
    assert!(std::fs::metadata(wal).unwrap().len() > 0);
    assert!(db.publication_claim(&run_id).await.unwrap().is_none());
    assert!(db
        .list_unsent_outbox(10)
        .await
        .unwrap()
        .iter()
        .all(|row| row.content != outbox.content));
    // Exit with the writer still held. No Rust destructors or graceful drain.
    std::process::exit(CRASH_EXIT);
}

async fn wait_for_prior_writes(db: &OrderUpWriteDb) {
    // The writer processes recovery and earlier admissions before this hold.
    let (reached, release) = db.mutations().hold();
    tokio::time::timeout(Duration::from_secs(5), reached)
        .await
        .expect("writer did not finish earlier commands")
        .expect("writer stopped before reaching the hold");
    release.send(()).unwrap();
}

async fn ready_draft_and_revision(db: &OrderUpWriteDb) -> (String, InsertRunRequest) {
    let prior = db
        .insert_run(sample_run_req(101, "T-101", "ready"))
        .await
        .unwrap()
        .run_id;
    let url = "https://github.com/acme/repo/pull/42";
    let branch = "order-up/example";
    let head = "a".repeat(40);
    db.update_run_fields(UpdateRunFieldsRequest {
        run_id: prior.clone(),
        head: Some(head.clone()),
        published_head: Some(head.clone()),
        published_branch: Some(branch.into()),
        pr_url: Some(url.into()),
        ..Default::default()
    })
    .await
    .unwrap();
    let task = serde_json::json!({"inputs":{
        "kind":"pr-revise", "pr_number":42, "pr_url":url, "head_branch":branch,
        "queued_head":head, "prior_run_id":prior, "prior_stage":"ready", "prior_head":head
    }});
    (
        prior,
        InsertRunRequest {
            task_spec: Some(task.to_string()),
            ..sample_run_req(102, "T-102", "queued")
        },
    )
}

#[tokio::test]
async fn pr_revise_predecessor_cancel_serializes_with_admission_and_failure() {
    let dir = TempDir::new().unwrap();
    let (db, writer) = OrderUpWriteDb::open(&dir.path().join("runs.sqlite3"), 16, None)
        .await
        .unwrap();
    let (prior, revision) = ready_draft_and_revision(&db).await;
    let child = db.insert_run(revision.clone()).await.unwrap().run_id;
    // No child PR URL yet. The audited run ID already protects the predecessor.
    let err = db.request_cancel(prior.clone()).await.unwrap_err();
    assert!(
        err.to_string().contains("active draft replacement"),
        "{err}"
    );
    db.record_run_event(RecordRunEventRequest {
        run_id: child,
        stage: "failed".into(),
        summary: "Verification failed".into(),
        stamp: None,
        notice: None,
        emit_outbox: false,
    })
    .await
    .unwrap();
    let old = db.read_handle().run_by_id(&prior).await.unwrap().unwrap();
    assert_eq!(old.stage, "ready");
    assert!(!old.is_cancelled());

    // Now cancellation wins before the next revision commits its stale inspection.
    db.request_cancel(prior).await.unwrap();
    let err = db.insert_run(revision).await.unwrap_err();
    assert!(
        err.to_string()
            .contains("Draft publication changed during revision admission"),
        "{err}"
    );
    close_writer(writer).await;
}

#[tokio::test]
async fn pr_revise_publication_protects_predecessor_and_rechecks_legacy_cancellation() {
    use sqlx::ConnectOptions as _;
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("runs.sqlite3");
    let (db, writer) = OrderUpWriteDb::open(&path, 16, None).await.unwrap();
    let (prior, revision) = ready_draft_and_revision(&db).await;
    let child = db.insert_run(revision).await.unwrap().run_id;
    let claim = ClaimPublicationRequest {
        run_id: child.clone(),
        repository: "acme/repo".into(),
        base_ref: "main".into(),
        branch: "order-up/example".into(),
        head: "b".repeat(40),
    };
    let url = "https://github.com/acme/repo/pull/42";
    db.update_run_fields(UpdateRunFieldsRequest {
        run_id: child.clone(),
        head: Some(claim.head.clone()),
        stage: Some("ready".into()),
        published_branch: Some(claim.branch.clone()),
        pr_url: Some(url.into()),
        ..Default::default()
    })
    .await
    .unwrap();

    // Inject prior-version state that the current writer can no longer produce.
    let mut conn = sqlx::sqlite::SqliteConnectOptions::new()
        .filename(&path)
        .connect()
        .await
        .unwrap();
    let legacy_cancel = |flag: bool| {
        sqlx::query("UPDATE runs SET cancel = ? WHERE id = ?")
            .bind(flag)
            .bind(prior.clone())
    };
    legacy_cancel(true).execute(&mut conn).await.unwrap();
    let err = db
        .queue_publish(child.clone(), claim.head.clone())
        .await
        .unwrap_err();
    assert!(err.to_string().contains("predecessor changed"), "{err}");
    legacy_cancel(false).execute(&mut conn).await.unwrap();
    db.queue_publish(child.clone(), claim.head.clone())
        .await
        .unwrap();
    legacy_cancel(true).execute(&mut conn).await.unwrap();
    let err = db
        .claim_publication_durable(claim.clone())
        .await
        .unwrap_err();
    assert!(err.to_string().contains("predecessor changed"), "{err}");
    assert!(db.publication_claim(&child).await.unwrap().is_none());

    legacy_cancel(false).execute(&mut conn).await.unwrap();
    db.claim_publication_durable(claim.clone()).await.unwrap();
    let err = db.request_cancel(prior.clone()).await.unwrap_err();
    assert!(
        err.to_string().contains("active draft replacement"),
        "{err}"
    );
    legacy_cancel(true).execute(&mut conn).await.unwrap();
    let err = db
        .claim_publication_durable(claim.clone())
        .await
        .unwrap_err();
    assert!(err.to_string().contains("predecessor changed"), "{err}");
    let err = db
        .resume_publishing(child.clone(), claim.head)
        .await
        .unwrap_err();
    assert!(err.to_string().contains("predecessor changed"), "{err}");

    legacy_cancel(false).execute(&mut conn).await.unwrap();
    db.complete_publication_durable(CompletePublicationRequest {
        run_id: child.clone(),
        pr_url: url.into(),
        summary: "Replaced draft".into(),
    })
    .await
    .unwrap();
    let old = db.read_handle().run_by_id(&prior).await.unwrap().unwrap();
    assert_eq!(old.stage, "done");
    assert!(!old.is_cancelled());
    assert_eq!(
        db.read_handle()
            .run_by_id(&child)
            .await
            .unwrap()
            .unwrap()
            .stage,
        "pr_open"
    );
    close_writer(writer).await;
}

#[tokio::test]
async fn session_usage_review_preserves_original_on_conflict_and_read_error() {
    use sqlx::ConnectOptions as _;
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("usage.sqlite3");
    let (db, writer) = OrderUpWriteDb::open(&path, 16, None).await.unwrap();
    let id = "r:1:review:4cc47221-abeb-46cc-a058-d487ff1dcb73";
    let request: order_up_db::RecordSessionUsageRequest =
        serde_json::from_value(serde_json::json!({
            "id":id, "run_id":"r", "target_id":"order-up", "attempt":1, "role":"review",
            "provider":"codex", "model":"gpt", "total_tokens":41, "cost_usd":0.25,
            "created_at":"2026-12-12T20:00:00Z"
        }))
        .unwrap();
    let read = db.read_handle();
    assert!(read.session_usage_by_id(id).await.unwrap().is_none());
    db.record_session_usage(request.clone()).await.unwrap();
    let original = read.session_usage_by_id(id).await.unwrap().unwrap();
    db.record_session_usage(request.clone()).await.unwrap();
    for conflict in [
        order_up_db::RecordSessionUsageRequest {
            total_tokens: 999,
            ..request.clone()
        },
        order_up_db::RecordSessionUsageRequest {
            cost_usd: 8.75,
            ..request.clone()
        },
        order_up_db::RecordSessionUsageRequest {
            role: "advisor".into(),
            ..request.clone()
        },
        order_up_db::RecordSessionUsageRequest {
            run_id: "other".into(),
            ..request.clone()
        },
    ] {
        let err = db.record_session_usage(conflict).await.unwrap_err();
        assert!(
            err.to_string().contains("Conflicting review session usage"),
            "{err}"
        );
    }
    // An undecodable row is not an absent one. Neither the reader nor the writer
    // may treat this failure as permission to replace the committed measurement.
    let mut conn = sqlx::sqlite::SqliteConnectOptions::new()
        .filename(&path)
        .connect()
        .await
        .unwrap();
    sqlx::query("UPDATE session_usage SET model = X'80' WHERE id = ?")
        .bind(id)
        .execute(&mut conn)
        .await
        .unwrap();
    assert!(read.session_usage_by_id(id).await.is_err());
    assert!(db.record_session_usage(request).await.is_err());
    sqlx::query("UPDATE session_usage SET model = 'gpt' WHERE id = ?")
        .bind(id)
        .execute(&mut conn)
        .await
        .unwrap();
    assert_eq!(
        read.session_usage_by_id(id).await.unwrap().unwrap(),
        original
    );
    close_writer(writer).await;
}

#[tokio::test]
async fn pending_close_blocks_publication_replay_and_resume_after_restart() {
    use sqlx::Connection;

    let dir = TempDir::new().unwrap();
    let path = dir.path().join("publication.sqlite3");
    let (db, writer) = OrderUpWriteDb::open(&path, 16, None).await.unwrap();
    let (_, cached) = replay_requests();
    let replay = ClaimPublicationRequest {
        run_id: "new-claim".into(),
        repository: "another/repo".into(),
        ..cached.clone()
    };
    let unrelated = ClaimPublicationRequest {
        run_id: "different-branch".into(),
        branch: "order-up/unrelated".into(),
        ..cached.clone()
    };
    for (id, claim, target) in [
        (200, &cached, "alias"),
        (201, &replay, "order-up"),
        (202, &unrelated, "order-up"),
    ] {
        db.insert_run(InsertRunRequest {
            run_id: Some(claim.run_id.clone()),
            target_id: target.into(),
            ..sample_run_req(id, &format!("LAB-{id}"), "publish_queued")
        })
        .await
        .unwrap();
        db.update_run_fields(UpdateRunFieldsRequest {
            run_id: claim.run_id.clone(),
            head: Some(claim.head.clone()),
            ..Default::default()
        })
        .await
        .unwrap();
    }
    let original = db.claim_publication_durable(cached.clone()).await.unwrap();
    // The journal rejects a different payload for the same operation ID
    // before admission. An identical replay still returns the original receipt.
    let changed = ClaimPublicationRequest {
        branch: unrelated.branch.clone(),
        ..cached.clone()
    };
    let err = db.claim_publication_durable(changed).await.unwrap_err();
    assert!(matches!(
        err,
        OrderWriteError::Durable(sole_writer::durable::SubmitError::Conflict)
    ));
    assert_eq!(
        db.claim_publication_durable(cached.clone()).await.unwrap(),
        original
    );
    close_writer(writer).await;
    drop(db);

    // Simulate a previous writer leaving a successful claim and an unresolved
    // close. The cached claim matches only by repository, the new one by target.
    let mut conn = sqlx::SqliteConnection::connect_with(
        &sqlx::sqlite::SqliteConnectOptions::new().filename(&path),
    )
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO pending_pr_closes(repository, pr_number, run_id, target_id, branch)
         VALUES ('Example/Order-Up', 42, 'owner', 'order-up', ?)",
    )
    .bind(&cached.branch)
    .execute(&mut conn)
    .await
    .unwrap();
    conn.close().await.unwrap();

    let (db, writer) = OrderUpWriteDb::open(&path, 16, None).await.unwrap();
    for result in [
        db.claim_publication_durable(cached.clone())
            .await
            .map(|_| ()),
        db.resume_publishing(cached.run_id, cached.head).await,
    ] {
        assert!(matches!(
            result,
            Err(OrderWriteError::Domain(
                order_up_core::OrderUpError::Conflict(_)
            ))
        ));
    }

    // Submit directly to exercise the writer even when preflight would refuse.
    let command = DurableSplitCommand::ClaimPublication(replay.clone());
    let op_id = command.operation_id();
    db.submit_durable_split(command).await.unwrap();
    wait_for_prior_writes(&db).await;
    let receipt = db.durable_split_status(op_id).await.unwrap().unwrap();
    assert_eq!(receipt.state, DurableState::Rejected);
    assert_eq!(receipt.error_code.as_deref(), Some("conflict"));
    assert!(db
        .publication_claim(&replay.run_id)
        .await
        .unwrap()
        .is_none());
    let run = db
        .read_handle()
        .run_by_id(&replay.run_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(run.stage, "publish_queued");
    assert!(run.published_branch.is_none());

    let receipt = db
        .claim_publication_durable(unrelated.clone())
        .await
        .unwrap();
    assert_eq!(receipt.state, DurableState::Succeeded);

    // Keep the journal payload identical and change only the live claim.
    // Replaying the receipt must not recreate a claim that was removed.
    db.delete_publication_claim(unrelated.run_id.clone())
        .await
        .unwrap();
    let err = db
        .claim_publication_durable(unrelated.clone())
        .await
        .unwrap_err();
    assert!(
        matches!(
            &err,
            OrderWriteError::Domain(order_up_core::OrderUpError::Conflict(reason))
                if reason == "Publication claim changed"
        ),
        "{err}"
    );
    assert!(db
        .publication_claim(&unrelated.run_id)
        .await
        .unwrap()
        .is_none());
    close_writer(writer).await;
}

#[tokio::test]
async fn durable_outbox_and_publication_claims_survive_crash_replay_and_deduplicate() {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("durable.sqlite3");
    // Aborting a Tokio task can leave SQLx worker threads closing SQLite handles.
    // Waiting for process exit ensures those threads cannot race the reopen.
    let child = tokio::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--ignored",
            "--exact",
            "crash_after_journaling_before_sqlite_apply",
        ])
        .env(CRASH_DB, &db_path)
        .kill_on_drop(true)
        .output()
        .await
        .unwrap();
    assert_eq!(child.status.code(), Some(CRASH_EXIT), "{child:?}");

    let (outbox_req, claim_req) = replay_requests();
    let run_id = claim_req.run_id.clone();
    let outbox_op_id = DurableSplitCommand::EnqueueOutbox(outbox_req.clone()).operation_id();
    let claim_op_id = DurableSplitCommand::ClaimPublication(claim_req).operation_id();
    let (db, writer) = OrderUpWriteDb::open(&db_path, 16, None).await.unwrap();
    wait_for_prior_writes(&db).await;
    for id in [outbox_op_id, claim_op_id] {
        let receipt = db.durable_split_status(id).await.unwrap().unwrap();
        assert_eq!(receipt.state, DurableState::Succeeded, "{receipt:?}");
    }

    // Verify both materialized cleanly and deduplicate on identical resubmission.
    let pending = db.list_unsent_outbox(10).await.unwrap();
    let matching: Vec<_> = pending
        .iter()
        .filter(|r| r.content == outbox_req.content)
        .collect();
    assert_eq!(matching.len(), 1);
    let outbox_id = matching[0].id;

    let dedup = db.enqueue_outbox_durable(outbox_req.clone()).await.unwrap();
    assert_eq!(dedup.operation_id, outbox_op_id);
    assert_eq!(dedup.state, DurableState::Succeeded);
    let still_one: Vec<_> = db
        .list_unsent_outbox(10)
        .await
        .unwrap()
        .into_iter()
        .filter(|r| r.content == outbox_req.content)
        .collect();
    assert_eq!(still_one.len(), 1);

    // Durable mark_outbox_sent.
    let sent_rcpt = db.mark_outbox_sent_durable(outbox_id).await.unwrap();
    assert_eq!(sent_rcpt.state, DurableState::Succeeded);
    assert!(db
        .list_unsent_outbox(10)
        .await
        .unwrap()
        .into_iter()
        .all(|r| r.id != outbox_id));

    // Verify publication claim materialized & run moved to `publishing`.
    let claim = db.publication_claim(&run_id).await.unwrap().unwrap();
    assert_eq!(claim.branch, "order-up/lab-200");
    let run_now = db.read_handle().run_by_id(&run_id).await.unwrap().unwrap();
    assert_eq!(run_now.stage, "publishing");

    // Force the caller's deadline to expire after admission, before SQLite apply.
    let completion = CompletePublicationRequest {
        run_id: run_id.clone(),
        pr_url: "https://github.com/example/order-up/pull/999".to_owned(),
        summary: "Draft PR opened.".to_owned(),
    };
    let id = DurableSplitCommand::CompletePublication(completion.clone()).operation_id();
    let (reached, release) = db.mutations().hold();
    reached.await.unwrap();
    let started = tokio::time::Instant::now();
    let result = db.complete_publication_durable(completion.clone()).await;
    assert!(
        matches!(
            result,
            Err(OrderWriteError::Write(WriteError::OutcomeUnknown))
        ),
        "{result:?}"
    );
    assert!(started.elapsed() >= DEFAULT_QUEUE_WAIT);
    let pending = db.durable_split_status(id).await.unwrap().unwrap();
    assert_eq!(pending.state, DurableState::Queued);
    assert!(db.publication_claim(&run_id).await.unwrap().is_some());

    // Reconcile by ID before testing deduplication. The first submission alone
    // must have committed the transition and cleared the claim.
    release.send(()).unwrap();
    wait_for_prior_writes(&db).await;
    let committed = db.durable_split_status(id).await.unwrap().unwrap();
    assert_eq!(committed.state, DurableState::Succeeded);
    assert!(db.publication_claim(&run_id).await.unwrap().is_none());
    let run_open = db.read_handle().run_by_id(&run_id).await.unwrap().unwrap();
    assert_eq!(run_open.stage, "pr_open");
    assert_eq!(
        run_open.pr_url.as_deref(),
        Some("https://github.com/example/order-up/pull/999")
    );

    let duplicate = db.complete_publication_durable(completion).await.unwrap();
    assert_eq!(duplicate, committed);

    // Test durable abandon_publication on a second run stuck in publication_attention.
    let stuck = db
        .insert_run(sample_run_req(201, "LAB-201", "publish_queued"))
        .await
        .unwrap();
    db.update_run_fields(UpdateRunFieldsRequest {
        run_id: stuck.run_id.clone(),
        head: Some("eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee".to_owned()),
        ..Default::default()
    })
    .await
    .unwrap();
    db.claim_publication_durable(ClaimPublicationRequest {
        run_id: stuck.run_id.clone(),
        repository: "example/order-up".to_owned(),
        base_ref: "main".to_owned(),
        branch: "order-up/lab-201".to_owned(),
        head: "eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee".to_owned(),
    })
    .await
    .unwrap();
    db.record_run_event(RecordRunEventRequest {
        run_id: stuck.run_id.clone(),
        stage: "publication_attention".to_owned(),
        summary: "Stuck publish".to_owned(),
        stamp: None,
        notice: None,
        emit_outbox: false,
    })
    .await
    .unwrap();
    let ab_rcpt = db
        .abandon_publication_durable(AbandonPublicationRequest {
            run_id: stuck.run_id.clone(),
            head: "eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee".to_owned(),
            reason: "Owner confirmed no PR exists".to_owned(),
        })
        .await
        .unwrap();
    assert_eq!(ab_rcpt.state, DurableState::Succeeded);
    assert!(db.publication_claim(&stuck.run_id).await.unwrap().is_none());
    assert!(db
        .next_due_abandoned_publication(f64::MAX)
        .await
        .unwrap()
        .is_some());

    close_writer(writer).await;
}

#[tokio::test]
async fn work_lessons_record_query_unconsolidated_and_summarize_repeat_rates() {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("lessons.sqlite3");
    let (db, writer) = OrderUpWriteDb::open(&db_path, 32, None).await.unwrap();
    db.mutations()
        .clock()
        .pin(Some(datetime!(2026-12-12 18:00:00 UTC)));

    // Insert all four source kinds across two targets.
    let id1 = db
        .record_work_lesson(RecordWorkLessonRequest {
            id: Some("rf-1".to_owned()),
            target_id: "order-up".to_owned(),
            run_id: Some("run-1".to_owned()),
            attempt: Some(1),
            issue_ref: Some("LAB-119".to_owned()),
            pr_url: Some("https://github.com/example/order-up/pull/190".to_owned()),
            source_kind: "review_finding".to_owned(),
            explicitness: "observed".to_owned(),
            scope: "area".to_owned(),
            rule_ref: Some("AGENTS.md#gate-hygiene".to_owned()),
            repeat_violation: true,
            deterministic_check_candidate: true,
            summary: "[major] Forgot cargo fmt before submitting gate".to_owned(),
            area: None,
            file_path: Some("crates/order-up-controller/src/pipeline.rs".to_owned()),
            created_at: Some("2026-12-12T18:00:01+00:00".to_owned()),
        })
        .await
        .unwrap();
    assert_eq!(id1, "rf-1");

    // Duplicate deterministic ID is ignored idempotently.
    db.record_work_lesson(RecordWorkLessonRequest {
        id: Some("rf-1".to_owned()),
        target_id: "order-up".to_owned(),
        run_id: Some("run-1".to_owned()),
        attempt: Some(1),
        issue_ref: Some("LAB-119".to_owned()),
        pr_url: None,
        source_kind: "review_finding".to_owned(),
        explicitness: "observed".to_owned(),
        scope: "area".to_owned(),
        rule_ref: Some("AGENTS.md#gate-hygiene".to_owned()),
        repeat_violation: true,
        deterministic_check_candidate: true,
        summary: "duplicate should be ignored".to_owned(),
        area: None,
        file_path: None,
        created_at: Some("2026-12-12T18:00:01+00:00".to_owned()),
    })
    .await
    .unwrap();

    db.record_work_lessons(vec![
        RecordWorkLessonRequest {
            id: Some("rf-2".to_owned()),
            target_id: "order-up".to_owned(),
            run_id: Some("run-2".to_owned()),
            attempt: Some(1),
            issue_ref: Some("LAB-120".to_owned()),
            pr_url: None,
            source_kind: "review_finding".to_owned(),
            explicitness: "observed".to_owned(),
            scope: "repo".to_owned(),
            rule_ref: Some("AGENTS.md#gate-hygiene".to_owned()),
            repeat_violation: true,
            deterministic_check_candidate: false,
            summary: "[major] Ran unformatted crate through lab-gate".to_owned(),
            area: None,
            file_path: Some("Cargo.toml".to_owned()),
            created_at: Some("2026-12-12T18:00:02+00:00".to_owned()),
        },
        RecordWorkLessonRequest {
            id: Some("rf-3".to_owned()),
            target_id: "order-up".to_owned(),
            run_id: Some("run-3".to_owned()),
            attempt: Some(1),
            issue_ref: Some("LAB-121".to_owned()),
            pr_url: None,
            source_kind: "review_finding".to_owned(),
            explicitness: "observed".to_owned(),
            scope: "area".to_owned(),
            rule_ref: Some("docs/quality.md#traits".to_owned()),
            repeat_violation: false,
            deterministic_check_candidate: false,
            summary: "[minor] Prefer borrowing slice".to_owned(),
            area: None,
            file_path: Some("crates/order-up-db/src/store.rs".to_owned()),
            created_at: Some("2026-12-12T18:00:03+00:00".to_owned()),
        },
        RecordWorkLessonRequest {
            id: Some("gr-1".to_owned()),
            target_id: "order-up".to_owned(),
            run_id: Some("run-3".to_owned()),
            attempt: Some(1),
            issue_ref: Some("LAB-121".to_owned()),
            pr_url: None,
            source_kind: "gate_retry".to_owned(),
            explicitness: "observed".to_owned(),
            scope: "repo".to_owned(),
            rule_ref: None,
            repeat_violation: false,
            deterministic_check_candidate: true,
            summary: "Verification stage `clippy` failed on unused import".to_owned(),
            area: None,
            file_path: None,
            created_at: Some("2026-12-12T18:00:04+00:00".to_owned()),
        },
        RecordWorkLessonRequest {
            id: Some("pr-1".to_owned()),
            target_id: "order-up".to_owned(),
            run_id: Some("run-1".to_owned()),
            attempt: Some(1),
            issue_ref: Some("LAB-119".to_owned()),
            pr_url: Some("https://github.com/example/order-up/pull/190".to_owned()),
            source_kind: "pr_comment".to_owned(),
            explicitness: "instructed".to_owned(),
            scope: "area".to_owned(),
            rule_ref: Some("docs/naming.md#product".to_owned()),
            repeat_violation: true,
            deterministic_check_candidate: false,
            summary: "Use Orderup instead of legacy product name in comments".to_owned(),
            area: None,
            file_path: Some("crates/order-up-server/src/api.rs".to_owned()),
            created_at: Some("2026-12-12T18:00:05+00:00".to_owned()),
        },
        RecordWorkLessonRequest {
            id: None, // auto-generated UUID
            target_id: "demo".to_owned(),
            run_id: None,
            attempt: None,
            issue_ref: Some("LAB-122".to_owned()),
            pr_url: None,
            source_kind: "owner_decision".to_owned(),
            explicitness: "stated".to_owned(),
            scope: "owner_profile".to_owned(),
            rule_ref: None,
            repeat_violation: false,
            deterministic_check_candidate: false,
            summary: "Keep migration tests verifying every index explicitly".to_owned(),
            area: None,
            file_path: None,
            created_at: Some("2026-12-12T18:00:06+00:00".to_owned()),
        },
    ])
    .await
    .unwrap();

    // Invalid source_kind / explicitness / scope / overlong rule_ref are rejected cleanly.
    assert!(db
        .record_work_lesson(RecordWorkLessonRequest {
            id: None,
            target_id: "order-up".to_owned(),
            run_id: None,
            attempt: None,
            issue_ref: None,
            pr_url: None,
            source_kind: "bogus".to_owned(),
            explicitness: "observed".to_owned(),
            scope: "repo".to_owned(),
            rule_ref: None,
            repeat_violation: false,
            deterministic_check_candidate: false,
            summary: "bad".to_owned(),
            area: None,
            file_path: None,
            created_at: None,
        })
        .await
        .is_err());

    // Query per target and summarize repeat rates + top repeated rules.
    let order_up_lessons = db
        .list_work_lessons(Some("order-up"), true, 50)
        .await
        .unwrap();
    assert_eq!(order_up_lessons.len(), 5);
    assert_eq!(order_up_lessons[0].id, "pr-1");

    let order_up_summary = db
        .summarize_work_lessons(Some("order-up"), false)
        .await
        .unwrap();
    assert_eq!(order_up_summary.total_lessons, 5);
    assert_eq!(order_up_summary.unconsolidated_lessons, 5);
    assert_eq!(order_up_summary.review_findings, 3);
    assert_eq!(order_up_summary.repeat_violations, 3);
    assert_eq!(order_up_summary.review_repeat_violations, 2);
    assert!((order_up_summary.repeat_rate - 0.6).abs() < 1e-9);
    assert!((order_up_summary.review_repeat_rate - (2.0 / 3.0)).abs() < 1e-9);
    assert_eq!(order_up_summary.deterministic_check_candidates, 2);
    assert_eq!(
        order_up_summary.top_repeated_rules,
        vec![
            RepeatRuleStat {
                rule_ref: "AGENTS.md#gate-hygiene".to_owned(),
                count: 2,
            },
            RepeatRuleStat {
                rule_ref: "docs/naming.md#product".to_owned(),
                count: 1,
            },
        ]
    );

    // Global metrics snapshot includes work_lessons rollups.
    let snap = db.read_handle().metrics_snapshot_data().await.unwrap();
    assert_eq!(snap.work_lessons.len(), 4);

    close_writer(writer).await;

    // Mark one lesson consolidated and verify `unconsolidated_only = true` filters it out via OrderUpReadDb.
    let mut raw_conn = <sqlx::SqliteConnection as sqlx::Connection>::connect_with(
        &sqlx::sqlite::SqliteConnectOptions::new().filename(&db_path),
    )
    .await
    .unwrap();
    sqlx::query(
        "UPDATE work_lessons SET consolidated_at = '2026-12-12T19:00:00+00:00' WHERE id = 'rf-1'",
    )
    .execute(&mut raw_conn)
    .await
    .unwrap();
    sqlx::Connection::close(raw_conn).await.unwrap();

    let read_db = order_up_db::OrderUpReadDb::open(&db_path).await.unwrap();
    let (uncons_summary, uncons_lessons) = read_db
        .lessons_report(Some("order-up"), true, 50)
        .await
        .unwrap();
    assert_eq!(uncons_lessons.len(), 4);
    assert!(uncons_lessons.iter().all(|l| l.id != "rf-1"));
    assert_eq!(uncons_summary.total_lessons, 4);
    assert_eq!(uncons_summary.repeat_violations, 2);
    assert_eq!(uncons_summary.deterministic_check_candidates, 1);
    read_db.close().await;
}

#[tokio::test]
async fn work_lessons_mark_consolidated_is_idempotent_and_updates_brief() {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("lessons-consolidate.sqlite3");
    let (db, writer) = OrderUpWriteDb::open(&db_path, 32, None).await.unwrap();
    db.mutations()
        .clock()
        .pin(Some(datetime!(2026-12-12 20:00:00 UTC)));

    db.record_work_lessons(vec![
        RecordWorkLessonRequest {
            id: Some("c-1".to_owned()),
            target_id: "order-up".to_owned(),
            run_id: Some("run-1".to_owned()),
            attempt: Some(1),
            issue_ref: Some("LAB-120".to_owned()),
            pr_url: None,
            source_kind: "review_finding".to_owned(),
            explicitness: "observed".to_owned(),
            scope: "area".to_owned(),
            rule_ref: Some("AGENTS.md#gate-hygiene".to_owned()),
            repeat_violation: true,
            deterministic_check_candidate: true,
            summary: "Run cargo fmt before gate submission".to_owned(),
            area: None,
            file_path: Some("crates/order-up-db/src/store.rs".to_owned()),
            created_at: Some("2026-12-12T19:00:01+00:00".to_owned()),
        },
        RecordWorkLessonRequest {
            id: Some("c-2".to_owned()),
            target_id: "order-up".to_owned(),
            run_id: Some("run-2".to_owned()),
            attempt: Some(1),
            issue_ref: Some("LAB-120".to_owned()),
            pr_url: None,
            source_kind: "owner_decision".to_owned(),
            explicitness: "instructed".to_owned(),
            scope: "owner_profile".to_owned(),
            rule_ref: None,
            repeat_violation: false,
            deterministic_check_candidate: false,
            summary: "Prefer telegraphic handoffs".to_owned(),
            area: None,
            file_path: None,
            created_at: Some("2026-12-12T19:00:02+00:00".to_owned()),
        },
        RecordWorkLessonRequest {
            id: Some("c-3".to_owned()),
            target_id: "order-up".to_owned(),
            run_id: Some("run-3".to_owned()),
            attempt: Some(1),
            issue_ref: Some("LAB-120".to_owned()),
            pr_url: None,
            source_kind: "pr_comment".to_owned(),
            explicitness: "stated".to_owned(),
            scope: "repo".to_owned(),
            rule_ref: None,
            repeat_violation: false,
            deterministic_check_candidate: false,
            summary: "Always use Orderup naming in docs".to_owned(),
            area: None,
            file_path: None,
            created_at: Some("2026-12-12T19:00:03+00:00".to_owned()),
        },
    ])
    .await
    .unwrap();

    // Empty input is a zero-update no-op.
    assert_eq!(
        db.mark_work_lessons_consolidated(Vec::new(), None)
            .await
            .unwrap(),
        0
    );

    // Consolidation brief sees all 3 unconsolidated rows.
    let brief_before = db
        .build_consolidation_brief(Some("order-up"), 50)
        .await
        .unwrap();
    assert_eq!(brief_before.total_unconsolidated, 3);
    assert_eq!(brief_before.included_lessons, 3);
    assert_eq!(brief_before.owner_profile_count, 1);
    assert_eq!(brief_before.deterministic_candidate_count, 1);

    // Stamp c-1 and c-2 with an explicit timestamp (duplicate + unknown IDs handled cleanly).
    let updated = db
        .mark_work_lessons_consolidated(
            vec![
                "c-1".to_owned(),
                "c-2".to_owned(),
                "c-1".to_owned(),
                "does-not-exist".to_owned(),
            ],
            Some("2026-12-12T20:10:00+00:00".to_owned()),
        )
        .await
        .unwrap();
    assert_eq!(updated, 2);

    // Re-stamping c-1 and c-2 with a later timestamp is idempotent (0 updated, original stamp preserved).
    let repeat_updated = db
        .mark_work_lessons_consolidated(
            vec!["c-1".to_owned(), "c-2".to_owned()],
            Some("2026-12-12T21:00:00+00:00".to_owned()),
        )
        .await
        .unwrap();
    assert_eq!(repeat_updated, 0);

    // Stamping c-2 + c-3 with None uses writer clock and only updates c-3.
    let partial_updated = db
        .mark_work_lessons_consolidated(vec!["c-2".to_owned(), "c-3".to_owned()], None)
        .await
        .unwrap();
    assert_eq!(partial_updated, 1);

    let all = db
        .list_work_lessons(Some("order-up"), false, 50)
        .await
        .unwrap();
    let by_id: std::collections::HashMap<_, _> = all
        .into_iter()
        .map(|l| (l.id.clone(), l.consolidated_at))
        .collect();
    assert_eq!(
        by_id.get("c-1").and_then(|v| v.as_deref()),
        Some("2026-12-12T20:10:00+00:00")
    );
    assert_eq!(
        by_id.get("c-2").and_then(|v| v.as_deref()),
        Some("2026-12-12T20:10:00+00:00")
    );
    assert_eq!(
        by_id.get("c-3").and_then(|v| v.as_deref()),
        Some("2026-12-12T20:00:00+00:00")
    );

    let brief_after = db
        .build_consolidation_brief(Some("order-up"), 50)
        .await
        .unwrap();
    assert_eq!(brief_after.total_unconsolidated, 0);
    assert_eq!(brief_after.included_lessons, 0);
    assert!(brief_after.lesson_ids.is_empty());

    close_writer(writer).await;
}

#[tokio::test]
async fn work_lessons_consolidation_brief_prioritizes_explicitness_before_sql_limit() {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("lessons-explicitness-sql.sqlite3");
    let (db, writer) = OrderUpWriteDb::open(&db_path, 32, None).await.unwrap();

    db.mutations()
        .clock()
        .pin(Some(datetime!(2026-12-13 12:00 UTC)));
    // Seed older `instructed` and `stated` lessons, followed by 5 newer `observed` lessons.
    let mut batch = vec![
        RecordWorkLessonRequest {
            id: Some("old-instructed".to_owned()),
            target_id: "order-up".to_owned(),
            run_id: None,
            attempt: None,
            issue_ref: None,
            pr_url: None,
            source_kind: "owner_decision".to_owned(),
            explicitness: "instructed".to_owned(),
            scope: "repo".to_owned(),
            rule_ref: None,
            repeat_violation: false,
            deterministic_check_candidate: false,
            summary: "Older explicit owner instruction".to_owned(),
            area: None,
            file_path: None,
            created_at: Some("2026-12-10T01:00:00+00:00".to_owned()),
        },
        RecordWorkLessonRequest {
            id: Some("old-stated".to_owned()),
            target_id: "order-up".to_owned(),
            run_id: None,
            attempt: None,
            issue_ref: None,
            pr_url: None,
            source_kind: "pr_comment".to_owned(),
            explicitness: "stated".to_owned(),
            scope: "repo".to_owned(),
            rule_ref: None,
            repeat_violation: false,
            deterministic_check_candidate: false,
            summary: "Older stated preference".to_owned(),
            area: None,
            file_path: None,
            created_at: Some("2026-12-10T02:00:00+00:00".to_owned()),
        },
    ];
    for i in 0..5 {
        batch.push(RecordWorkLessonRequest {
            id: Some(format!("new-observed-{i}")),
            target_id: "order-up".to_owned(),
            run_id: None,
            attempt: None,
            issue_ref: None,
            pr_url: None,
            source_kind: "review_finding".to_owned(),
            explicitness: "observed".to_owned(),
            scope: "area".to_owned(),
            rule_ref: None,
            repeat_violation: false,
            deterministic_check_candidate: false,
            summary: format!("Newer observed finding {i}"),
            area: None,
            file_path: Some("crates/order-up-db/src/store.rs".to_owned()),
            created_at: Some(format!("2026-12-12T20:00:0{i}+00:00")),
        });
    }
    db.record_work_lessons(batch).await.unwrap();

    // With SQL LIMIT = 2, explicitness-first ordering must retain `old-instructed` and `old-stated`
    // rather than evicting them in favor of newer `observed` findings.
    let brief = db
        .build_consolidation_brief(Some("order-up"), 2)
        .await
        .unwrap();
    assert_eq!(brief.total_unconsolidated, 7);
    assert_eq!(brief.included_lessons, 2);
    assert!(brief.truncated);
    assert_eq!(
        brief.lesson_ids,
        vec!["old-instructed".to_owned(), "old-stated".to_owned()]
    );

    close_writer(writer).await;
}

#[tokio::test]
async fn work_lessons_atomic_merge_stamping_on_terminal_pr_settlement() {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("lessons-atomic-merge.sqlite3");
    let (db, writer) = OrderUpWriteDb::open(&db_path, 32, None).await.unwrap();
    db.mutations()
        .clock()
        .pin(Some(datetime!(2026-12-12 20:30:00 UTC)));

    db.record_work_lessons(vec![
        RecordWorkLessonRequest {
            id: Some("m-1".to_owned()),
            target_id: "order-up".to_owned(),
            run_id: None,
            attempt: None,
            issue_ref: None,
            pr_url: None,
            source_kind: "review_finding".to_owned(),
            explicitness: "observed".to_owned(),
            scope: "repo".to_owned(),
            rule_ref: None,
            repeat_violation: false,
            deterministic_check_candidate: false,
            summary: "Lesson settled via settle_terminal_pr".to_owned(),
            area: None,
            file_path: None,
            created_at: Some("2026-12-12T19:00:01+00:00".to_owned()),
        },
        RecordWorkLessonRequest {
            id: Some("m-2".to_owned()),
            target_id: "order-up".to_owned(),
            run_id: None,
            attempt: None,
            issue_ref: None,
            pr_url: None,
            source_kind: "review_finding".to_owned(),
            explicitness: "observed".to_owned(),
            scope: "repo".to_owned(),
            rule_ref: None,
            repeat_violation: false,
            deterministic_check_candidate: false,
            summary: "Lesson settled via settle_existing_terminal_pr".to_owned(),
            area: None,
            file_path: None,
            created_at: Some("2026-12-12T19:00:02+00:00".to_owned()),
        },
        RecordWorkLessonRequest {
            id: Some("m-3".to_owned()),
            target_id: "order-up".to_owned(),
            run_id: None,
            attempt: None,
            issue_ref: None,
            pr_url: None,
            source_kind: "review_finding".to_owned(),
            explicitness: "observed".to_owned(),
            scope: "repo".to_owned(),
            rule_ref: None,
            repeat_violation: false,
            deterministic_check_candidate: false,
            summary: "Lesson settled via record_late_abandoned_pr".to_owned(),
            area: None,
            file_path: None,
            created_at: Some("2026-12-12T19:00:03+00:00".to_owned()),
        },
        RecordWorkLessonRequest {
            id: Some("m-closed".to_owned()),
            target_id: "order-up".to_owned(),
            run_id: None,
            attempt: None,
            issue_ref: None,
            pr_url: None,
            source_kind: "review_finding".to_owned(),
            explicitness: "observed".to_owned(),
            scope: "repo".to_owned(),
            rule_ref: None,
            repeat_violation: false,
            deterministic_check_candidate: false,
            summary: "Lesson from closed PR stays unconsolidated".to_owned(),
            area: None,
            file_path: None,
            created_at: Some("2026-12-12T19:00:04+00:00".to_owned()),
        },
    ])
    .await
    .unwrap();

    let mk_spec = |ids: &[&str]| {
        Some(
            serde_json::json!({
                "inputs": {
                    "kind": "skill-consolidate",
                    "target_id": "order-up",
                    "lesson_ids": ids,
                }
            })
            .to_string(),
        )
    };

    // 1. Closed PR must NOT stamp m-closed consolidated.
    let closed_run = db
        .insert_run(InsertRunRequest {
            run_id: Some("run-closed".to_owned()),
            issue_id: -101,
            identifier: "SKILLS-101".to_owned(),
            title: "Close test".to_owned(),
            instructions: "Consolidation test instructions long enough".to_owned(),
            fingerprint: "fp-101".to_owned(),
            target_id: "order-up".to_owned(),
            profile_hash: "ph".to_owned(),
            stage_id: String::new(),
            stage_hash: None,
            stage_spec: None,
            task_spec: mk_spec(&["m-closed"]),
            feedback_parent: None,
            attach_kind: None,
            initial_stage: "pr_open".to_owned(),
            initial_summary: "open".to_owned(),
        })
        .await
        .unwrap();
    let closed_url = "https://github.com/example/order-up/pull/901".to_owned();
    db.update_run_fields(UpdateRunFieldsRequest {
        run_id: closed_run.run_id.clone(),
        pr_url: Some(closed_url.clone()),
        ..Default::default()
    })
    .await
    .unwrap();
    assert!(db
        .settle_terminal_pr(
            RecordTerminalPrRequest {
                run_id: closed_run.run_id,
                attempt: 1,
                expected_stage: "pr_open".to_owned(),
                expected_pr_url: Some(closed_url.clone()),
                merged_head: None,
                terminal_stage: "closed".to_owned(),
                pr_url: closed_url,
                opened_at: "2026-12-12T20:00:00+00:00".to_owned(),
                finished_at: "2026-12-12T20:05:00+00:00".to_owned(),
            },
            None,
        )
        .await
        .unwrap());

    // 2. Merged PR via `settle_terminal_pr` atomically stamps m-1 with `finished_at`.
    let merged_run = db
        .insert_run(InsertRunRequest {
            run_id: Some("run-merged".to_owned()),
            issue_id: -102,
            identifier: "SKILLS-102".to_owned(),
            title: "Merge test".to_owned(),
            instructions: "Consolidation test instructions long enough".to_owned(),
            fingerprint: "fp-102".to_owned(),
            target_id: "order-up".to_owned(),
            profile_hash: "ph".to_owned(),
            stage_id: String::new(),
            stage_hash: None,
            stage_spec: None,
            task_spec: mk_spec(&["m-1"]),
            feedback_parent: None,
            attach_kind: None,
            initial_stage: "pr_open".to_owned(),
            initial_summary: "open".to_owned(),
        })
        .await
        .unwrap();
    let merged_url = "https://github.com/example/order-up/pull/902".to_owned();
    db.update_run_fields(UpdateRunFieldsRequest {
        run_id: merged_run.run_id.clone(),
        pr_url: Some(merged_url.clone()),
        head: Some("a".repeat(40)),
        ..Default::default()
    })
    .await
    .unwrap();
    assert!(db
        .settle_terminal_pr(
            RecordTerminalPrRequest {
                run_id: merged_run.run_id,
                attempt: 1,
                expected_stage: "pr_open".to_owned(),
                expected_pr_url: Some(merged_url.clone()),
                merged_head: Some("a".repeat(40)),
                terminal_stage: "merged".to_owned(),
                pr_url: merged_url,
                opened_at: "2026-12-12T20:00:00+00:00".to_owned(),
                finished_at: "2026-12-12T20:15:00+00:00".to_owned(),
            },
            None,
        )
        .await
        .unwrap());

    // 3. Merged PR via `settle_existing_terminal_pr` atomically stamps m-2.
    let existing_run = db
        .insert_run(InsertRunRequest {
            run_id: Some("run-existing-merged".to_owned()),
            issue_id: -103,
            identifier: "SKILLS-103".to_owned(),
            title: "Existing merge test".to_owned(),
            instructions: "Consolidation test instructions long enough".to_owned(),
            fingerprint: "fp-103".to_owned(),
            target_id: "order-up".to_owned(),
            profile_hash: "ph".to_owned(),
            stage_id: String::new(),
            stage_hash: None,
            stage_spec: None,
            task_spec: mk_spec(&["m-2"]),
            feedback_parent: None,
            attach_kind: None,
            initial_stage: "publish_queued".to_owned(),
            initial_summary: "publish".to_owned(),
        })
        .await
        .unwrap();
    db.update_run_fields(UpdateRunFieldsRequest {
        run_id: existing_run.run_id.clone(),
        head: Some("c".repeat(40)),
        ..Default::default()
    })
    .await
    .unwrap();
    db.settle_existing_terminal_pr(
        "https://github.com/example/order-up/pull/903".to_owned(),
        "c".repeat(40),
        RecordRunEventRequest {
            run_id: existing_run.run_id,
            stage: "merged".to_owned(),
            summary: "Already merged".to_owned(),
            stamp: Some("2026-12-12T20:20:00+00:00".to_owned()),
            notice: None,
            emit_outbox: false,
        },
    )
    .await
    .unwrap();

    // 4. Merged late abandoned PR via `record_late_abandoned_pr` atomically stamps m-3.
    let late_run = db
        .insert_run(InsertRunRequest {
            run_id: Some("run-late-merged".to_owned()),
            issue_id: -104,
            identifier: "SKILLS-104".to_owned(),
            title: "Late abandoned merge test".to_owned(),
            instructions: "Consolidation test instructions long enough".to_owned(),
            fingerprint: "fp-104".to_owned(),
            target_id: "order-up".to_owned(),
            profile_hash: "ph".to_owned(),
            stage_id: String::new(),
            stage_hash: None,
            stage_spec: None,
            task_spec: mk_spec(&["m-3"]),
            feedback_parent: None,
            attach_kind: None,
            initial_stage: "publication_attention".to_owned(),
            initial_summary: "abandoned".to_owned(),
        })
        .await
        .unwrap();
    db.record_late_abandoned_pr(
        late_run.run_id,
        "https://github.com/example/order-up/pull/904".to_owned(),
        "merged".to_owned(),
    )
    .await
    .unwrap();

    let all = db
        .list_work_lessons(Some("order-up"), false, 50)
        .await
        .unwrap();
    let by_id: std::collections::HashMap<_, _> = all
        .into_iter()
        .map(|l| (l.id.clone(), l.consolidated_at))
        .collect();
    assert_eq!(
        by_id.get("m-1").and_then(|v| v.as_deref()),
        Some("2026-12-12T20:15:00+00:00")
    );
    assert_eq!(
        by_id.get("m-2").and_then(|v| v.as_deref()),
        Some("2026-12-12T20:20:00+00:00")
    );
    assert_eq!(
        by_id.get("m-3").and_then(|v| v.as_deref()),
        Some("2026-12-12T20:30:00+00:00")
    );
    assert_eq!(by_id.get("m-closed").and_then(|v| v.as_deref()), None);

    close_writer(writer).await;
}

#[tokio::test]
async fn session_usage_record_query_summarize_and_metrics_snapshot() {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("session-usage.sqlite3");
    let (db, writer) = OrderUpWriteDb::open(&db_path, 32, None).await.unwrap();

    db.record_session_usage(order_up_db::RecordSessionUsageRequest {
        id: Some("run-u1:1:implement:s1".to_owned()),
        target_id: "order-up".to_owned(),
        run_id: "run-u1".to_owned(),
        attempt: 1,
        role: "implement".to_owned(),
        provider: "codex".to_owned(),
        model: "gpt-6.2-sol".to_owned(),
        input_tokens: 90_000,
        output_tokens: 3_200,
        cached_tokens: 80_000,
        cache_write_tokens: 0,
        total_tokens: 0,
        cost_usd: 0.25,
        duration_secs: Some(120),
        tool_calls: 22,
        tool_errors: 2,
        repeated_file_reads: 3,
        files_changed: 4,
        insertions: 110,
        deletions: 15,
        efficiency_rating: None,
        efficiency_suggestions: 0,
        created_at: Some("2026-12-12T20:00:00+00:00".to_owned()),
    })
    .await
    .unwrap();

    db.record_session_usage(order_up_db::RecordSessionUsageRequest {
        id: Some("run-u1:1:review:s2".to_owned()),
        target_id: "order-up".to_owned(),
        run_id: "run-u1".to_owned(),
        attempt: 1,
        role: "review".to_owned(),
        provider: "claude".to_owned(),
        model: "claude-opus-5".to_owned(),
        input_tokens: 25_000,
        output_tokens: 1_500,
        cached_tokens: 10_000,
        cache_write_tokens: 4_000,
        total_tokens: 0,
        cost_usd: 0.18,
        duration_secs: Some(45),
        tool_calls: 6,
        tool_errors: 0,
        repeated_file_reads: 0,
        files_changed: 4,
        insertions: 110,
        deletions: 15,
        efficiency_rating: Some("moderate".to_owned()),
        efficiency_suggestions: 2,
        created_at: Some("2026-12-12T20:03:00+00:00".to_owned()),
    })
    .await
    .unwrap();

    let run_rows = db.run_session_usage("run-u1", 1).await.unwrap();
    assert_eq!(run_rows.len(), 2);
    let coder = run_rows.iter().find(|r| r.role == "implement").unwrap();
    assert_eq!(coder.input_tokens, 90_000);
    assert_eq!(coder.total_tokens, 173_200);
    assert_eq!(coder.repeated_file_reads, 3);

    let summary = db.summarize_session_usage(Some("order-up")).await.unwrap();
    assert_eq!(summary.total_sessions, 2);
    assert_eq!(summary.input_tokens, 115_000);
    assert_eq!(summary.output_tokens, 4_700);
    assert_eq!(summary.cached_tokens, 90_000);
    assert_eq!(summary.cache_write_tokens, 4_000);
    assert!((summary.cost_usd - 0.43).abs() < 1e-9);
    assert_eq!(summary.efficiency_suggestions, 2);
    assert_eq!(
        summary
            .by_rating
            .get(&order_up_core::usage::EfficiencyRating::Moderate),
        Some(&1)
    );

    let snap = db.read_handle().metrics_snapshot_data().await.unwrap();
    assert_eq!(snap.session_usage.len(), 2);
    assert_eq!(snap.efficiency_ratings.len(), 1);
    assert_eq!(snap.efficiency_ratings[0].rating, "moderate");
    assert_eq!(snap.efficiency_ratings[0].count, 1);

    // Efficiency suggestions stored in `work_lessons` must NOT dilute `review_repeat_rate`.
    db.record_work_lessons(vec![
        RecordWorkLessonRequest {
            id: Some("review-finding:r1:1:h1:0".to_owned()),
            target_id: "order-up".to_owned(),
            run_id: Some("r1".to_owned()),
            attempt: Some(1),
            issue_ref: None,
            pr_url: None,
            source_kind: "review_finding".to_owned(),
            explicitness: "observed".to_owned(),
            scope: "repo".to_owned(),
            rule_ref: Some("AGENTS.md#fmt".to_owned()),
            repeat_violation: true,
            deterministic_check_candidate: false,
            summary: "[major] Repeat violation".to_owned(),
            area: None,
            file_path: None,
            created_at: None,
        },
        RecordWorkLessonRequest {
            id: Some("review-efficiency:r1:1:h1:0".to_owned()),
            target_id: "order-up".to_owned(),
            run_id: Some("r1".to_owned()),
            attempt: Some(1),
            issue_ref: None,
            pr_url: None,
            source_kind: "review_finding".to_owned(),
            explicitness: "observed".to_owned(),
            scope: "repo".to_owned(),
            rule_ref: Some("efficiency:prompt:implement-v2.txt".to_owned()),
            repeat_violation: false,
            deterministic_check_candidate: false,
            summary: "[efficiency:high:prompt] Trim prompt".to_owned(),
            area: None,
            file_path: None,
            created_at: None,
        },
    ])
    .await
    .unwrap();
    let lesson_summary = db
        .summarize_work_lessons(Some("order-up"), false)
        .await
        .unwrap();
    assert_eq!(lesson_summary.review_findings, 1);
    assert_eq!(lesson_summary.review_repeat_violations, 1);
    assert!((lesson_summary.review_repeat_rate - 1.0).abs() < 1e-9);
    let snap2 = db.read_handle().metrics_snapshot_data().await.unwrap();
    assert!(snap2
        .work_lessons
        .iter()
        .any(|r| r.source_kind == "efficiency_review" && r.total == 1));
    assert!(snap2
        .work_lessons
        .iter()
        .any(|r| r.source_kind == "review_finding" && r.total == 1 && r.repeat_violations == 1));

    close_writer(writer).await;
}

#[tokio::test]
async fn session_usage_degrades_gracefully_on_pre_0012_database() {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("pre-0012.sqlite3");
    order_up_db::migrations::execute(order_up_db::migrations::Command {
        action: order_up_db::migrations::Action::Up,
        path: db_path.clone(),
        target: Some(11),
        create: true,
        allow_data_loss: false,
        backup: None,
    })
    .await
    .unwrap();

    // Open read-only and read-write handles via raw migration-pinned DB.
    let read_db = order_up_db::OrderUpReadDb::open(&db_path).await.unwrap();
    assert!(read_db
        .list_session_usage(None, None, None, 10)
        .await
        .unwrap()
        .is_empty());
    let summary = read_db.summarize_session_usage(None).await.unwrap();
    assert_eq!(summary.total_sessions, 0);
    let snap = read_db.metrics_snapshot_data().await.unwrap();
    assert!(snap.session_usage.is_empty());
    assert!(snap.efficiency_ratings.is_empty());

    // Direct ControllerStore::record_session_usage is a no-op when `session_usage` table is absent.
    use sqlx::ConnectOptions as _;
    let mut conn = sqlx::sqlite::SqliteConnectOptions::new()
        .filename(&db_path)
        .connect()
        .await
        .unwrap();
    let store = order_up_db::ControllerStore::new(
        order_up_db::OrderUpReadStore,
        order_up_db::OrderUpWriteStore::new(order_up_db::OrderUpReadStore),
    );
    let id = store
        .record_session_usage(
            &mut conn,
            &order_up_db::RecordSessionUsageRequest {
                id: Some("pre-0012-noop".to_owned()),
                target_id: "order-up".to_owned(),
                run_id: "r-old".to_owned(),
                attempt: 1,
                role: "implement".to_owned(),
                provider: "codex".to_owned(),
                model: "gpt-6.2-sol".to_owned(),
                input_tokens: 100,
                output_tokens: 50,
                cached_tokens: 0,
                cache_write_tokens: 0,
                total_tokens: 150,
                cost_usd: 0.01,
                duration_secs: Some(10),
                tool_calls: 1,
                tool_errors: 0,
                repeated_file_reads: 0,
                files_changed: 1,
                insertions: 5,
                deletions: 1,
                efficiency_rating: None,
                efficiency_suggestions: 0,
                created_at: None,
            },
            datetime!(2026-12-12 20:30:00 UTC),
        )
        .await
        .unwrap();
    assert_eq!(id, "pre-0012-noop");
}

#[tokio::test]
async fn replayable_harness_events_checkpoints_and_stage_receipts_round_trip() {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("harness.sqlite3");
    let (db, writer) = OrderUpWriteDb::open(&db_path, 32, None).await.unwrap();

    // 1. Idempotent attempt_events append with monotonic seq and dedup by source_event_id.
    let batch = vec![
        order_up_db::RecordAttemptEventRequest {
            ts: None,
            source: "paseo_tool".to_owned(),
            kind: "tool_call".to_owned(),
            tool_name: Some("read_file".to_owned()),
            target: Some("crates/order-up-db/src/harness.rs".to_owned()),
            status: Some("ok".to_owned()),
            summary: "read_file(harness.rs) -> ok".to_owned(),
            digest: Some("abc".to_owned()),
            source_event_id: "paseo:tool:call-1".to_owned(),
        },
        order_up_db::RecordAttemptEventRequest {
            ts: None,
            source: "paseo_tool".to_owned(),
            kind: "tool_call".to_owned(),
            tool_name: Some("bash".to_owned()),
            target: Some("cargo test".to_owned()),
            status: Some("fail".to_owned()),
            summary: "bash(cargo test) -> fail".to_owned(),
            digest: Some("def".to_owned()),
            source_event_id: "paseo:tool:call-2".to_owned(),
        },
    ];
    let inserted = db
        .append_attempt_events("run-h1".to_owned(), 1, batch.clone())
        .await
        .unwrap();
    assert_eq!(inserted, 2);

    // Re-appending the same batch + 1 new item inserts only the 1 new item at seq=3.
    let mut batch2 = batch;
    batch2.push(order_up_db::RecordAttemptEventRequest {
        ts: None,
        source: "buzz_thread".to_owned(),
        kind: "checkpoint".to_owned(),
        tool_name: None,
        target: Some("pubkey".to_owned()),
        status: Some("ok".to_owned()),
        summary: "Saved milestone checkpoint".to_owned(),
        digest: Some("ghi".to_owned()),
        source_event_id: "buzz:evt-3".to_owned(),
    });
    let inserted2 = db
        .append_attempt_events("run-h1".to_owned(), 1, batch2)
        .await
        .unwrap();
    assert_eq!(inserted2, 1);

    let events = db.list_attempt_events("run-h1", Some(1), 50).await.unwrap();
    assert_eq!(events.len(), 3);
    assert_eq!(
        events.iter().map(|e| e.seq).collect::<Vec<_>>(),
        vec![1, 2, 3]
    );
    assert_eq!(events[2].kind, "checkpoint");

    // Bounded limit returns the latest N rows in chronological order.
    let tail_two = db.list_attempt_events("run-h1", Some(1), 2).await.unwrap();
    assert_eq!(
        tail_two.iter().map(|e| e.seq).collect::<Vec<_>>(),
        vec![2, 3]
    );

    // 2. Multi-backend run_checkpoints CRUD + verification status update.
    let cp_id = db
        .record_run_checkpoint(order_up_db::RecordRunCheckpointRequest {
            id: None,
            run_id: "run-h1".to_owned(),
            attempt: 1,
            created_at: None,
            trigger: "coder_error".to_owned(),
            storage_kind: "buzz_sandbox".to_owned(),
            base_sha: "1".repeat(40),
            head_sha: None,
            tree_sha: None,
            patch_path: None,
            remote_branch: None,
            buzz_channel_id: Some("00000000-0000-4000-8000-000000000001".to_owned()),
            buzz_thread_root: Some("a".repeat(64)),
            buzz_agent_pubkey: Some("b".repeat(64)),
            buzz_sandbox_name: Some("sb-tyr-1".to_owned()),
            buzz_checkpoint_key: Some("dev/gen1/cp.tar.gz".to_owned()),
            buzz_checkpoint_src: Some("receipt".to_owned()),
            provider: Some("tyr".to_owned()),
            model: Some("buzz".to_owned()),
            profile_hash: "prof-1".to_owned(),
            stage_hash: Some("stage-1".to_owned()),
            fingerprint: "fp-1".to_owned(),
            changed_paths: vec!["crates/order-up-db/src/harness.rs".to_owned()],
            diffstat: Some("1 file changed".to_owned()),
            progress_json: "{\"next_step\":\"fix test\"}".to_owned(),
            verification_status: "pending".to_owned(),
            invalidation_reason: None,
            verified_at: None,
        })
        .await
        .unwrap()
        .expect("checkpoint id");

    let updated = db
        .update_checkpoint_verification(cp_id.clone(), "valid".to_owned(), None)
        .await
        .unwrap();
    assert!(updated);
    let latest = db
        .latest_run_checkpoint("run-h1", Some(1))
        .await
        .unwrap()
        .expect("latest checkpoint");
    assert_eq!(latest.id, cp_id);
    assert_eq!(latest.seq, 1);
    assert_eq!(latest.storage_kind, "buzz_sandbox");
    assert_eq!(latest.verification_status, "valid");
    assert!(latest.verified_at.is_some());

    // 3. verifier_stage_receipts upsert and lookup.
    db.record_verifier_stage_receipt(order_up_db::RecordVerifierStageReceiptRequest {
        run_id: "run-h1".to_owned(),
        head: "2".repeat(40),
        tree: "3".repeat(40),
        stage_hash: "stage-1".to_owned(),
        phase: "quick".to_owned(),
        stage_name: "clippy".to_owned(),
        inputs_digest: "dig-1".to_owned(),
        outcome: "pass".to_owned(),
        duration_ms: Some(1250),
        attempt: 1,
        execution_id: None,
        recorded_at: None,
    })
    .await
    .unwrap();
    let receipts = db
        .list_verifier_stage_receipts(
            "run-h1",
            &"2".repeat(40),
            &"3".repeat(40),
            "stage-1",
            "quick",
        )
        .await
        .unwrap();
    assert_eq!(receipts.len(), 1);
    assert_eq!(receipts[0].stage_name, "clippy");
    assert_eq!(receipts[0].inputs_digest, "dig-1");
    assert_eq!(receipts[0].outcome, "pass");

    close_writer(writer).await;
}

#[tokio::test]
async fn replayable_harness_degrades_gracefully_on_pre_0013_database() {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("pre-0013.sqlite3");
    order_up_db::migrations::execute(order_up_db::migrations::Command {
        action: order_up_db::migrations::Action::Up,
        path: db_path.clone(),
        target: Some(12),
        create: true,
        allow_data_loss: false,
        backup: None,
    })
    .await
    .unwrap();

    let read_db = order_up_db::OrderUpReadDb::open(&db_path).await.unwrap();
    let unavailable = read_db
        .history(
            "demo",
            "example/demo",
            "hash",
            order_up_db::history::HistoryRequest::Search {
                query: "test".into(),
            },
        )
        .await
        .unwrap();
    assert_eq!(unavailable["available"], false);
    assert_eq!(unavailable["attempt_events_available"], false);
    assert_eq!(unavailable["sample_verifications"], 0);
    assert!(read_db
        .list_attempt_events("r-old", Some(1), 10)
        .await
        .unwrap()
        .is_empty());
    assert!(read_db
        .latest_run_checkpoint("r-old", None)
        .await
        .unwrap()
        .is_none());
    assert!(read_db
        .list_verifier_stage_receipts("r-old", "h", "t", "s", "quick")
        .await
        .unwrap()
        .is_empty());

    use sqlx::ConnectOptions as _;
    let mut conn = sqlx::sqlite::SqliteConnectOptions::new()
        .filename(&db_path)
        .connect()
        .await
        .unwrap();
    let inserted = order_up_db::harness::append_attempt_events(
        &mut conn,
        "r-old",
        1,
        &[order_up_db::RecordAttemptEventRequest {
            ts: None,
            source: "controller".to_owned(),
            kind: "note".to_owned(),
            tool_name: None,
            target: None,
            status: None,
            summary: "noop".to_owned(),
            digest: None,
            source_event_id: "noop-1".to_owned(),
        }],
        datetime!(2026-12-14 16:00:00 UTC),
    )
    .await
    .unwrap();
    assert_eq!(inserted, 0);
}

#[tokio::test]
async fn history_scopes_search_context_and_retry_counts_to_current_profile() {
    use order_up_db::history::HistoryRequest::*;
    use order_up_db::RecordAttemptEventRequest;
    let dir = TempDir::new().unwrap();
    let (db, writer) = OrderUpWriteDb::open(&dir.path().join("history.sqlite3"), 16, None)
        .await
        .unwrap();
    let reader = db.read_handle();
    let scope = ("order-up", "prof-hash-1");
    let event = |source: &str, kind: &str, status: &str, summary: &str| RecordAttemptEventRequest {
        ts: None,
        source: source.into(),
        kind: kind.into(),
        status: Some(status.into()),
        summary: summary.into(),
        source_event_id: format!("{source}:1:0123456789ab:{status}"),
        target: None,
        tool_name: None,
        digest: None,
    };
    for (i, id) in ["mine", "other", "retargeted"].into_iter().enumerate() {
        let mut req = sample_run_req(i as i64 + 1, id, "done");
        req.run_id = Some(id.into());
        if i == 1 {
            req.target_id = "another".into();
        }
        if i == 2 {
            req.profile_hash = "old".into();
        }
        db.insert_run(req).await.unwrap();
        db.append_attempt_events(
            id.into(),
            1,
            vec![
                event(
                    "verifier",
                    "stage_fail",
                    "fail",
                    "Clippy failed token=hiddenvalue",
                ),
                event("paseo_text", "note", "ok", "Clippy private transcript"),
            ],
        )
        .await
        .unwrap();
    }
    let search = |q: &str| Search { query: q.into() };
    let read = |id: &str, seq| {
        Read(order_up_db::history::Citation::Event {
            run_id: id.into(),
            attempt: 1,
            seq,
        })
    };
    let hits = reader
        .history(scope.0, "example/demo", scope.1, search("clippy failed"))
        .await
        .unwrap();
    let hits = hits["result"]["hits"].as_array().unwrap();
    assert_eq!(hits.len(), 1);
    assert_eq!(hits[0]["run_id"], "mine");
    assert_eq!(hits[0]["seq"], 1);
    assert_eq!(hits[0]["head_prefix"], "0123456789ab");
    assert!(!hits[0].to_string().contains("hiddenvalue"));
    for q in ["hiddenvalue", "transcript"] {
        let result = reader
            .history(scope.0, "example/demo", scope.1, search(q))
            .await
            .unwrap();
        assert_eq!(result["result"]["hits"], serde_json::json!([]));
    }
    for (id, seq) in [("other", 1), ("retargeted", 1), ("mine", 2), ("missing", 1)] {
        let result = reader
            .history(scope.0, "example/demo", scope.1, read(id, seq))
            .await
            .unwrap();
        assert_eq!(result["result"]["events"], serde_json::json!([]));
    }
    db.append_attempt_events(
        "mine".into(),
        2,
        vec![
            event("verifier", "stage_pass", "ok", "Clippy passed"),
            event("verifier", "stage_pass", "replayed", "Replayed tests"),
        ],
    )
    .await
    .unwrap();
    let result = reader
        .history(scope.0, "example/demo", scope.1, read("mine", 1))
        .await
        .unwrap();
    let window = &result["result"]["events"];
    assert_eq!(window.as_array().unwrap().len(), 3);
    assert!(window[0]["summary"]
        .as_str()
        .unwrap()
        .contains("[REDACTED]"));
    assert_eq!(window[1]["attempt"], 2);
    let result = reader
        .history(
            scope.0,
            "example/demo",
            scope.1,
            Query {
                run_id: None,
                attempt: None,
            },
        )
        .await
        .unwrap();
    let rows = result["result"]["attempts"].as_array().unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0]["retry"], true);
    assert_eq!(rows[0]["stage_passes"], 1);
    assert_eq!(rows[0]["replayed"], 1);
    assert_eq!(rows[1]["stage_failures"], 1);
    assert!(reader
        .history(scope.0, "example/demo", "", search("test"))
        .await
        .is_err());
    assert!(reader
        .history(scope.0, "example/demo", scope.1, search("***"))
        .await
        .is_err());
    close_writer(writer).await;
}

#[tokio::test]
async fn history_sql_sees_only_the_scoped_snapshot() {
    use order_up_db::RecordAttemptEventRequest;
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("history-sql.sqlite3");
    let (db, writer) = OrderUpWriteDb::open(&db_path, 16, None).await.unwrap();
    let reader = db.read_handle();
    let scope = ("order-up", "prof-hash-1");
    let event = |source: &str, kind: &str, status: &str, summary: &str| RecordAttemptEventRequest {
        ts: None,
        source: source.into(),
        kind: kind.into(),
        status: Some(status.into()),
        summary: summary.into(),
        source_event_id: format!("{source}:1:0123456789ab:{status}"),
        target: None,
        tool_name: None,
        digest: None,
    };
    for (i, id) in ["mine", "other", "retargeted"].into_iter().enumerate() {
        let mut req = sample_run_req(i as i64 + 1, id, "done");
        req.run_id = Some(id.into());
        if i == 1 {
            req.target_id = "another".into();
        }
        if i == 2 {
            req.profile_hash = "old".into();
        }
        db.insert_run(req).await.unwrap();
        db.append_attempt_events(
            id.into(),
            1,
            vec![
                event(
                    "verifier",
                    "stage_fail",
                    "fail",
                    "Clippy failed token=hiddenvalue",
                ),
                event("paseo_text", "note", "ok", "Clippy private transcript"),
            ],
        )
        .await
        .unwrap();
    }
    let sql = |q: &str| order_up_db::history::HistoryRequest::Sql { sql: q.into() };
    let run = |q: &'static str| {
        let reader = reader.clone();
        async move {
            reader
                .history(scope.0, "example/demo", scope.1, sql(q))
                .await
                .unwrap()["result"]
                .clone()
        }
    };

    let all = run("SELECT run_id, source, summary, head_prefix FROM events").await;
    assert_eq!(all["row_count"], 1, "{all}");
    assert_eq!(all["rows"][0][0], "mine");
    assert_eq!(all["rows"][0][1], "verifier");
    assert_eq!(all["rows"][0][3], "0123456789ab");
    assert!(!all.to_string().contains("hiddenvalue"));
    assert!(!all.to_string().contains("transcript"));
    assert_eq!(all["snapshot"]["runs"], 1);

    let fts = run(
        "SELECT e.run_id, bm25(events_fts) FROM events_fts JOIN events e ON e.rowid=events_fts.rowid
         WHERE events_fts MATCH 'clippy'",
    )
    .await;
    assert_eq!(fts["row_count"], 1, "{fts}");

    let runs = run("SELECT run_id, stage FROM runs").await;
    assert_eq!(runs["rows"], serde_json::json!([["mine", "done"]]));

    // The live database file cannot be reached from the snapshot.
    let path = db_path.display().to_string().replace('\'', "''");
    let attach = reader
        .history(
            scope.0,
            "example/demo",
            scope.1,
            sql(&format!("ATTACH DATABASE '{path}' AS live")),
        )
        .await
        .unwrap();
    assert!(attach["result"]["error"].is_string(), "{attach}");
    for q in [
        "SELECT 1; DROP TABLE events",
        "UPDATE events SET summary=''",
    ] {
        let rejected = run(q).await;
        assert!(rejected["error"].is_string(), "{q}: {rejected}");
        assert!(rejected["schema"].as_str().unwrap().contains("events("));
    }
    let bad = run("SELECT nope FROM events").await;
    assert!(bad["error"].as_str().unwrap().contains("nope"), "{bad}");

    assert!(reader
        .history(scope.0, "example/demo", "", sql("SELECT 1"))
        .await
        .is_err());
    close_writer(writer).await;
}

#[tokio::test]
async fn lesson_reuse_filters_age_and_newer_decisions_without_erasing_history() {
    let dir = TempDir::new().unwrap();
    let (db, writer) = OrderUpWriteDb::open(&dir.path().join("fresh.sqlite3"), 32, None)
        .await
        .unwrap();
    let now = datetime!(2026-12-13 12:00 UTC);
    db.mutations().clock().pin(Some(now));
    let lesson = |id: &str, explicitness: &str, rule: &str, days: i64| RecordWorkLessonRequest {
        id: Some(id.into()),
        target_id: "demo".into(),
        run_id: Some(id.into()),
        attempt: Some(1),
        issue_ref: None,
        pr_url: None,
        source_kind: if explicitness == "instructed" {
            "owner_decision"
        } else {
            "review_finding"
        }
        .into(),
        explicitness: explicitness.into(),
        scope: "repo".into(),
        rule_ref: Some(rule.into()),
        repeat_violation: explicitness == "observed",
        deterministic_check_candidate: true,
        summary: id.into(),
        area: None,
        file_path: None,
        created_at: Some(
            (now - time::Duration::days(days))
                .format(&time::format_description::well_known::Rfc3339)
                .unwrap(),
        ),
    };
    let mut other = lesson("other", "instructed", "fmt", 1);
    other.target_id = "different".into();
    db.record_work_lessons(vec![
        lesson("retained", "stated", "docs", 400),
        lesson("replaced", "observed", "lint", 3),
        lesson("decision", "instructed", "lint", 2),
        lesson("expired", "observed", "fmt", 91),
        lesson("boundary", "observed", "fmt", 90),
        lesson("guess", "inferred", "fmt", 31),
        lesson("future", "instructed", "docs", -1),
        other,
    ])
    .await
    .unwrap();
    let brief = db
        .build_consolidation_brief(Some("demo"), 50)
        .await
        .unwrap();
    assert_eq!(brief.total_unconsolidated, 3);
    assert_eq!(brief.lesson_ids.len(), 3);
    let rows = db
        .read_handle()
        .promotion_lessons(Some("demo"), now)
        .await
        .unwrap();
    assert_eq!(
        rows.iter().map(|r| r.id.as_str()).collect::<Vec<_>>(),
        ["decision", "boundary", "retained"]
    );
    assert_eq!(
        db.list_work_lessons(Some("demo"), true, 50)
            .await
            .unwrap()
            .len(),
        7
    );
    close_writer(writer).await;
}

#[tokio::test]
async fn history_cites_scoped_pr_evidence_without_agent_attempts() {
    use order_up_db::history::{Citation, HistoryRequest};
    use serde_json::json;
    use sqlx::ConnectOptions as _;

    let dir = TempDir::new().unwrap();
    let path = dir.path().join("pr-history.sqlite3");
    order_up_db::migrations::execute(order_up_db::migrations::Command {
        action: order_up_db::migrations::Action::Up,
        path: path.clone(),
        target: Some(12),
        create: true,
        allow_data_loss: false,
        backup: None,
    })
    .await
    .unwrap();
    let mut conn = sqlx::sqlite::SqliteConnectOptions::new()
        .filename(&path)
        .connect()
        .await
        .unwrap();
    let head = "a".repeat(40);
    for (id, target, repo, profile, source) in [
        (1, "demo", "org/demo", "current", "pr_verify"),
        (2, "demo", "org/demo", "current", "land_queue"),
        (3, "demo", "org/private", "current", "land_queue"),
        (4, "other", "org/demo", "current", "pr_verify"),
        (5, "demo", "org/demo", "previous", "pr_verify"),
    ] {
        let scope = if id == 2 {
            json!({"carry_from_receipt_id":1})
        } else {
            json!({"private":"excluded"})
        };
        sqlx::query(
            "INSERT INTO verification_receipts
          (id,target_id,repository,profile_hash,source,commit_sha,pr_number,scope_json,
           base_sha,tree_sha,policy_hash,tier,verified_at,changed_paths_json,passed_stages_json)
          VALUES (?,?,?,?,?,?,16,?,'base','tree','policy','pr','2026-12-15T00:01:00+00:00',?,?)",
        )
        .bind(id)
        .bind(target)
        .bind(repo)
        .bind(profile)
        .bind(source)
        .bind(&head)
        .bind(scope.to_string())
        .bind(r#"["excluded.rs"]"#)
        .bind(r#"["fmt","clippy","ghp_excluded"]"#)
        .execute(&mut conn)
        .await
        .unwrap();
    }
    for (id, repo, kind) in [
        (1, "org/demo", "verification_failed"),
        (2, "org/secret", "checks_failed"),
        (3, "org/demo", "conflict"),
    ] {
        let card =
            json!({"kind":kind,"stage":"clippy","tail":"excluded","retry_command":"excluded"});
        sqlx::query("INSERT INTO land_queue
          (id,repository,target_id,pr_number,pr_url,branch,base_branch,queued_head,state,queued_at,updated_at,failure_card)
          VALUES (?,?,'demo',16,'private','branch','main',?,'dequeued','ts','2026-12-15T00:00:00+00:00',?)")
          .bind(id).bind(repo).bind(&head).bind(card.to_string()).execute(&mut conn).await.unwrap();
    }
    let reader = order_up_db::OrderUpReadDb::open(&path).await.unwrap();
    let history = |request| reader.history("demo", "org/demo", "current", request);
    let results = history(HistoryRequest::Search {
        query: "PR #16 clippy".into(),
    })
    .await
    .unwrap();
    assert_eq!(results["sample_events"], 0);
    assert_eq!(results["sample_verifications"], 3);
    let hits = results["result"]["hits"].as_array().unwrap();
    assert_eq!(hits.len(), 3);
    assert!(!results.to_string().contains("excluded"));
    for hit in hits {
        assert_eq!(hit["pr_number"], 16);
        assert_eq!(hit["revision"], head);
        assert!(hit.get("attempt").is_none());
        assert!(hit.get("run_id").is_none());
    }
    for (id, outcome) in [(1, "passed"), (2, "reused")] {
        let result = history(HistoryRequest::Read(Citation::Receipt { receipt_id: id }))
            .await
            .unwrap();
        assert_eq!(result["result"]["verification"]["outcome"], outcome);
        assert!(!result.to_string().contains("excluded"));
    }
    let failure = history(HistoryRequest::Read(Citation::Failure { queue_id: 1 }))
        .await
        .unwrap();
    assert_eq!(failure["result"]["verification"]["outcome"], "failed");
    assert_eq!(failure["result"]["verification"]["queue_state"], "dequeued");
    for citation in [
        Citation::Receipt { receipt_id: 3 },
        Citation::Receipt { receipt_id: 4 },
        Citation::Receipt { receipt_id: 5 },
        Citation::Failure { queue_id: 2 },
        Citation::Failure { queue_id: 3 },
    ] {
        let denied = history(HistoryRequest::Read(citation)).await.unwrap();
        assert_eq!(denied["result"], json!({"verification":null}));
    }
    let summary = history(HistoryRequest::Query {
        run_id: None,
        attempt: None,
    })
    .await
    .unwrap();
    assert_eq!(summary["result"]["attempts"], json!([]));
    assert_eq!(
        summary["result"]["verifications"].as_array().unwrap().len(),
        3
    );
    let filtered = history(HistoryRequest::Query {
        run_id: Some("missing".into()),
        attempt: None,
    })
    .await
    .unwrap();
    assert_eq!(filtered["sample_verifications"], 0);
    assert!(filtered["result"].get("verifications").is_none());
    assert!(serde_json::from_value::<HistoryRequest>(
        json!({"history_read":{"queue_id":1,"receipt_id":2}})
    )
    .is_err());

    // Reconciliation retains failure cards but can overwrite the rebased head.
    let later_head = "b".repeat(40);
    for (id, state, kind, failed_head) in [
        (4, "merged", "verification_failed", Some(&head)),
        (5, "cancelled", "checks_failed", None),
        (6, "merged", "pushed_after_queue", None),
    ] {
        let card = json!({"kind":kind,"head":failed_head,"tail":"excluded"});
        sqlx::query("INSERT INTO land_queue
          (id,repository,target_id,pr_number,pr_url,branch,base_branch,queued_head,rebased_head,state,queued_at,updated_at,failure_card)
          VALUES (?,'org/demo','demo',17,'private','branch','main',?,?,?,'ts','2026-12-15T00:02:00+00:00',?)")
          .bind(id).bind(&later_head).bind(&later_head).bind(state).bind(card.to_string())
          .execute(&mut conn).await.unwrap();
    }
    let results = history(HistoryRequest::Search {
        query: "PR 17 failed".into(),
    })
    .await
    .unwrap();
    let hits = results["result"]["hits"].as_array().unwrap();
    assert_eq!(hits.len(), 2);
    assert!(!results.to_string().contains("excluded"));
    for (id, state, revision) in [(4, "merged", json!(head)), (5, "cancelled", json!(null))] {
        assert!(hits.iter().any(|hit| hit["queue_id"] == id));
        let read = history(HistoryRequest::Read(Citation::Failure { queue_id: id }))
            .await
            .unwrap();
        let record = &read["result"]["verification"];
        assert_eq!(record["outcome"], "failed");
        assert_eq!(record["queue_state"], state);
        assert_eq!(record["revision"], revision);
    }
}

#[tokio::test]
async fn verifier_pass_and_start_require_the_current_uncancelled_candidate() {
    use order_up_core::land_queue::{VerificationReceiptSource, VerificationTier};
    use order_up_db::RecordVerificationReceiptRequest;

    let dir = TempDir::new().unwrap();
    let (db, writer) = OrderUpWriteDb::open(&dir.path().join("runs.sqlite3"), 32, None)
        .await
        .unwrap();
    for (number, case) in ["queued_stop", "running_stop", "stale", "pass"]
        .into_iter()
        .enumerate()
    {
        let id = db
            .insert_run(sample_run_req(
                301 + number as i64,
                case,
                "verification_queued",
            ))
            .await
            .unwrap()
            .run_id;
        db.update_run_fields(UpdateRunFieldsRequest {
            run_id: id.clone(),
            base: Some("a".repeat(40)),
            head: Some("b".repeat(40)),
            tree: Some("c".repeat(40)),
            ..Default::default()
        })
        .await
        .unwrap();
        let read = db.read_handle();
        let run = read.run_by_id(&id).await.unwrap().unwrap();
        let event = |stage: &str| RecordRunEventRequest {
            run_id: id.clone(),
            stage: stage.into(),
            summary: stage.into(),
            stamp: None,
            notice: None,
            emit_outbox: true,
        };
        let start = || {
            db.begin_verification(
                RecordVerifierExecutionRequest {
                    run_id: id.clone(),
                    attempt: run.attempt,
                    generation: 1,
                    identity: verifier_identity(&run),
                    inputs_json: "{}".into(),
                },
                event("checking"),
            )
        };
        if case == "queued_stop" {
            db.request_cancel(id.clone()).await.unwrap();
        }
        assert_eq!(start().await.unwrap().is_some(), case != "queued_stop");
        assert!(start().await.unwrap().is_none());
        if case == "running_stop" {
            db.request_cancel(id.clone()).await.unwrap();
        }
        if case == "stale" {
            db.update_run_fields(UpdateRunFieldsRequest {
                run_id: id.clone(),
                head: Some("d".repeat(40)),
                ..Default::default()
            })
            .await
            .unwrap();
        }
        let pass = || {
            db.complete_verification_pass(
                verifier_identity(&run),
                Some((1, r#"{"phase":"verification","passed":true}"#.into())),
                RecordRoundRequest {
                    run_id: id.clone(),
                    attempt: run.attempt,
                    round: 1,
                    kind: "full".into(),
                    head: run.head.clone(),
                    started: "2026-12-09T18:00:00Z".into(),
                    finished: None,
                    outcome: Some("pass".into()),
                    detail: None,
                    reviewer_provider: None,
                },
                event("review_queued"),
                Some(RecordVerificationReceiptRequest {
                    target_id: run.target_id.clone(),
                    repository: "example/demo".into(),
                    base_sha: run.base.clone().unwrap(),
                    commit_sha: run.head.clone().unwrap(),
                    tree_sha: run.tree.clone().unwrap(),
                    policy_hash: run.stage_hash.clone().unwrap(),
                    profile_hash: run.profile_hash.clone(),
                    tier: VerificationTier::Pr,
                    source: VerificationReceiptSource::Pipeline,
                    patch_id: None,
                    changed_paths: vec![],
                    passed_stages: vec!["test".into()],
                    scope_json: "{}".into(),
                    run_id: Some(id.clone()),
                    pr_number: None,
                }),
            )
        };
        assert_eq!(pass().await.unwrap().is_some(), case == "pass");
        assert!(pass().await.unwrap().is_none());
        let actual = read.run_by_id(&id).await.unwrap().unwrap();
        let expected_stage = match case {
            "pass" => "review_queued",
            "stale" => "checking",
            _ => "cancelled",
        };
        assert_eq!(actual.stage, expected_stage);
        let counts: (i64, i64, i64, i64) = sqlx::query_as(
            "SELECT (SELECT count(*) FROM verifier_executions WHERE run_id = ?1),
                    (SELECT count(*) FROM verifier_results WHERE run_id = ?1),
                    (SELECT count(*) FROM rounds WHERE run_id = ?1),
                    (SELECT count(*) FROM verification_receipts WHERE run_id = ?1)",
        )
        .bind(&id)
        .fetch_one(db.readers())
        .await
        .unwrap();
        let written = i64::from(case == "pass");
        assert_eq!(
            counts,
            (i64::from(case != "queued_stop"), written, written, written),
            "{case}"
        );
    }
    close_writer(writer).await;
}

#[tokio::test]
async fn verifier_stop_fences_late_creates_and_results_but_allows_uid_cleanup() {
    use order_up_core::sandbox::{
        SandboxAttempt, SandboxCompletion, SandboxCreate, SandboxDisposition, SandboxUpdate,
        WorkerTaskHandle,
    };
    use serde_json::json;

    let dir = TempDir::new().unwrap();
    let (db, writer) = OrderUpWriteDb::open(&dir.path().join("runs.sqlite3"), 32, None)
        .await
        .unwrap();
    let read = db.read_handle();
    let id = db
        .insert_run(sample_run_req(303, "STOP-1", "checking"))
        .await
        .unwrap()
        .run_id;
    let other = db
        .insert_run(sample_run_req(304, "STOP-2", "checking"))
        .await
        .unwrap()
        .run_id;
    let now = db.now().unix_timestamp_nanos() as i64;
    let intent = |task: &str, run_id: &str| SandboxAttempt {
        task_id: task.into(),
        request: json!({
            "run_id": run_id, "attempt": 1, "phase": "quick", "repository": "example/demo",
            "head": "a".repeat(40), "base": "b".repeat(40),
            "stage_hash": "c".repeat(64), "profile_hash": "d".repeat(64)
        }),
        started_at_ns: now,
        lease_expires_at_ns: now + 120_000_000_000,
        create: Some(SandboxCreate {
            namespace: "kitchen".into(),
            template: "verify".into(),
            marker: Uuid::new_v4(),
        }),
        cancel_requested: false,
        claim: None,
        claimed_at_ns: None,
    };
    let mut active = intent("verify-active", &id);
    let sibling = intent("verify-sibling", &other);
    for attempt in [&active, &sibling] {
        db.record_sandbox_update(attempt.clone(), SandboxUpdate::Intent)
            .await
            .unwrap();
    }
    db.request_cancel(id.clone()).await.unwrap();
    db.request_cancel(id.clone()).await.unwrap();
    assert!(
        read.sandbox_receipt(&active.task_id)
            .await
            .unwrap()
            .unwrap()
            .0
            .cancel_requested
    );
    assert_eq!(
        read.sandbox_receipt(&sibling.task_id)
            .await
            .unwrap()
            .unwrap()
            .0,
        sibling
    );
    for stale in [active.clone(), intent("verify-next", &id)] {
        assert!(db
            .record_sandbox_update(stale, SandboxUpdate::Intent)
            .await
            .is_err());
    }
    // The POST returned after the stop. A stale caller can still bind the
    // exact UID for cleanup, but can neither clear the stop nor commit a pass.
    active.claimed_at_ns = Some(now + 1);
    active.claim = Some(WorkerTaskHandle {
        namespace: "kitchen".into(),
        claim_name: format!("worker-{}", active.task_id),
        claim_uid: Some(Uuid::new_v4().to_string()),
        task_id: active.task_id.clone(),
        sandbox_name: None,
    });
    db.record_sandbox_update(active.clone(), SandboxUpdate::Claimed)
        .await
        .unwrap();
    let mut result = SandboxCompletion {
        outcome: SandboxDisposition::Passed,
        observed_at_ns: now + 2,
        worker: None,
        node_name: None,
        exit_code: Some(0),
        evidence: Some(json!({"passed":true})),
    };
    assert!(db
        .record_sandbox_update(active.clone(), SandboxUpdate::Finished(result.clone()))
        .await
        .is_err());
    result.outcome = SandboxDisposition::Cancelled;
    result.exit_code = None;
    result.evidence = None;
    db.record_sandbox_update(active.clone(), SandboxUpdate::Finished(result.clone()))
        .await
        .unwrap();
    db.record_sandbox_update(active.clone(), SandboxUpdate::Released)
        .await
        .unwrap();
    let (saved, completion, released) = read
        .sandbox_receipt(&active.task_id)
        .await
        .unwrap()
        .unwrap();
    assert!(saved.cancel_requested);
    assert_eq!(completion, Some(result));
    assert!(released.is_some());
    db.settle_stops(HashSet::from([id.clone()])).await.unwrap();
    assert_eq!(
        read.run_by_id(&id).await.unwrap().unwrap().stage,
        "checking"
    );
    db.settle_stops(HashSet::new()).await.unwrap();
    assert_eq!(
        read.run_by_id(&id).await.unwrap().unwrap().stage,
        "cancelled"
    );
    assert_eq!(
        read.run_by_id(&other).await.unwrap().unwrap().stage,
        "checking"
    );
    close_writer(writer).await;
}

#[tokio::test]
async fn verifier_deferral_requeues_only_the_current_uncancelled_attempt() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("runs.sqlite3");
    let (db, writer) = OrderUpWriteDb::open(&path, 32, None).await.unwrap();
    let id = db
        .insert_run(sample_run_req(229, "VERIFY-1", "checking"))
        .await
        .unwrap()
        .run_id;
    let read = db.read_handle();
    let expected = read.run_by_id(&id).await.unwrap().unwrap();
    let until = (db.now().unix_timestamp() + 30) as f64;
    let mut stale_attempt = expected.clone();
    stale_attempt.attempt += 1;
    let mut stale_candidate = expected.clone();
    stale_candidate.head = Some("a".repeat(40));
    for stale in [stale_attempt, stale_candidate] {
        db.record_verifier_deferral(stale, until, "stale".into())
            .await
            .unwrap();
        assert!(db.verifier_deferrals().await.unwrap().is_empty());
        assert_eq!(read.run_by_id(&id).await.unwrap().unwrap(), expected);
    }

    db.record_verifier_deferral(expected.clone(), until, "waiting for capacity".into())
        .await
        .unwrap();
    // A late delivery after the stage transition must not extend the wait.
    db.record_verifier_deferral(expected, until + 30.0, "duplicate".into())
        .await
        .unwrap();
    let queued = read.run_by_id(&id).await.unwrap().unwrap();
    assert_eq!(queued.stage, "verification_queued");
    assert_eq!(queued.attempt, 1);
    assert_eq!(queued.summary, "waiting for capacity");
    let deadlines = BTreeMap::from([((id, 1), until)]);
    assert_eq!(db.verifier_deferrals().await.unwrap(), deadlines);

    let stopped = db
        .insert_run(sample_run_req(230, "VERIFY-2", "checking"))
        .await
        .unwrap()
        .run_id;
    let expected = read.run_by_id(&stopped).await.unwrap().unwrap();
    db.request_cancel(stopped.clone()).await.unwrap();
    db.record_verifier_deferral(expected, until, "waiting for capacity".into())
        .await
        .unwrap();
    assert_eq!(
        read.run_by_id(&stopped).await.unwrap().unwrap().stage,
        "cancelled"
    );
    assert_eq!(db.verifier_deferrals().await.unwrap(), deadlines);
    close_writer(writer).await;
}

#[tokio::test]
async fn verifier_deferral_rolls_back_deadline_when_stage_change_fails() {
    use sqlx::ConnectOptions as _;
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("runs.sqlite3");
    let (db, writer) = OrderUpWriteDb::open(&path, 32, None).await.unwrap();
    let id = db
        .insert_run(sample_run_req(229, "VERIFY-1", "checking"))
        .await
        .unwrap()
        .run_id;
    let mut conn = sqlx::sqlite::SqliteConnectOptions::new()
        .filename(&path)
        .connect()
        .await
        .unwrap();
    sqlx::query(
        "CREATE TRIGGER reject_requeue BEFORE UPDATE OF stage ON runs
         WHEN NEW.stage = 'verification_queued'
         BEGIN SELECT RAISE(ABORT, 'forced requeue failure'); END",
    )
    .execute(&mut conn)
    .await
    .unwrap();
    sqlx::Connection::close(conn).await.unwrap();

    let read = db.read_handle();
    let expected = read.run_by_id(&id).await.unwrap().unwrap();
    let until = (db.now().unix_timestamp() + 30) as f64;
    let err = db
        .record_verifier_deferral(expected.clone(), until, "waiting for capacity".into())
        .await
        .unwrap_err();
    assert!(err.to_string().contains("forced requeue failure"), "{err}");
    assert!(db.verifier_deferrals().await.unwrap().is_empty());
    assert_eq!(read.run_by_id(&id).await.unwrap().unwrap(), expected);
    close_writer(writer).await;
}

#[tokio::test]
async fn pr_evidence_records_at_generation_isolates_one_verifier_execution() {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("evidence-generation.sqlite3");
    let (db, writer) = OrderUpWriteDb::open(&db_path, 32, None).await.unwrap();

    let head = "f".repeat(40);
    let run = db
        .insert_run(InsertRunRequest {
            run_id: Some("run-evidence-generation".to_owned()),
            issue_id: 294,
            identifier: "LAB-294".to_owned(),
            title: "Scope replayed evidence to its generation".to_owned(),
            instructions: "Replay must not read a later execution's verdict".to_owned(),
            fingerprint: "fp-294".to_owned(),
            target_id: "order-up".to_owned(),
            profile_hash: "ph-294".to_owned(),
            stage_id: String::new(),
            stage_hash: None,
            stage_spec: None,
            task_spec: None,
            feedback_parent: None,
            attach_kind: None,
            initial_stage: "checking".to_owned(),
            initial_summary: "checking".to_owned(),
        })
        .await
        .unwrap();

    let gen1_result = format!(
        r#"{{"phase":"verification","head":"{head}","passed":true,"failed_stage":null,"acceptance_tests":{{"math::mul_works":"pass"}}}}"#
    );
    let gen2_result = format!(
        r#"{{"phase":"verification","head":"{head}","passed":false,"failed_stage":"unit"}}"#
    );

    for (generation, result) in [(1i64, &gen1_result), (2i64, &gen2_result)] {
        db.record_verifier_execution(RecordVerifierExecutionRequest {
            run_id: run.run_id.clone(),
            attempt: 1,
            generation,
            identity: format!(r#"{{"head":"{head}","generation":{generation}}}"#),
            inputs_json: format!(r#"{{"generation":{generation}}}"#),
        })
        .await
        .unwrap();
        db.record_verifier_result(run.run_id.clone(), 1, generation, result.clone())
            .await
            .unwrap();
    }

    // Unscoped reads are for rendering and take the newest generation.
    let latest = db.pr_evidence_records(&run.run_id, 1, &head).await.unwrap();
    assert_eq!(
        latest.verifier_result.as_deref(),
        Some(gen2_result.as_str())
    );
    assert_eq!(
        latest.verifier_inputs.as_deref(),
        Some(r#"{"generation":2}"#)
    );

    // A generation-scoped read authorizes a replay, so it must see only that execution:
    // generation 1 must not be shadowed by generation 2's later failing verdict.
    let scoped1 = db
        .pr_evidence_records_at_generation(&run.run_id, 1, &head, 1)
        .await
        .unwrap();
    assert_eq!(
        scoped1.verifier_result.as_deref(),
        Some(gen1_result.as_str())
    );
    assert_eq!(
        scoped1.verifier_inputs.as_deref(),
        Some(r#"{"generation":1}"#)
    );

    let scoped2 = db
        .pr_evidence_records_at_generation(&run.run_id, 1, &head, 2)
        .await
        .unwrap();
    assert_eq!(
        scoped2.verifier_result.as_deref(),
        Some(gen2_result.as_str())
    );

    // A generation that never ran yields no evidence rather than the newest one.
    let scoped3 = db
        .pr_evidence_records_at_generation(&run.run_id, 1, &head, 3)
        .await
        .unwrap();
    assert!(scoped3.verifier_result.is_none());
    assert!(scoped3.verifier_inputs.is_none());

    // A different head is never satisfied by this head's evidence.
    let other_head = "a".repeat(40);
    let scoped_other = db
        .pr_evidence_records_at_generation(&run.run_id, 1, &other_head, 1)
        .await
        .unwrap();
    assert!(scoped_other.verifier_result.is_none());

    close_writer(writer).await;
}

#[tokio::test]
async fn verifier_results_and_executions_refuse_terminal_state_regression() {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("verifier-guard.sqlite3");
    let (db, writer) = OrderUpWriteDb::open(&db_path, 32, None).await.unwrap();

    let kid1 = order_up_db::controller_events::kitchen_id(db.readers())
        .await
        .unwrap()
        .expect("kitchen_id must be seeded on open");

    let run = db
        .insert_run(InsertRunRequest {
            run_id: Some("run-verif-guard".to_owned()),
            issue_id: 220,
            identifier: "LAB-220".to_owned(),
            title: "Guard terminal verifier rows".to_owned(),
            instructions: "Verify terminal verifier results cannot regress".to_owned(),
            fingerprint: "fp-220".to_owned(),
            target_id: "order-up".to_owned(),
            profile_hash: "ph-220".to_owned(),
            stage_id: String::new(),
            stage_hash: None,
            stage_spec: None,
            task_spec: None,
            feedback_parent: None,
            attach_kind: None,
            initial_stage: "checking".to_owned(),
            initial_summary: "checking".to_owned(),
        })
        .await
        .unwrap();

    // 1. Record initial execution + non-terminal quick result.
    db.record_verifier_execution(RecordVerifierExecutionRequest {
        run_id: run.run_id.clone(),
        attempt: 1,
        generation: 1,
        identity: "id-initial".to_owned(),
        inputs_json: r#"{"phase":"verification"}"#.to_owned(),
    })
    .await
    .unwrap();
    db.record_verifier_result(
        run.run_id.clone(),
        1,
        1,
        r#"{"phase":"quick","passed":true}"#.to_owned(),
    )
    .await
    .unwrap();

    // 2. Advance to terminal verification verdict.
    let terminal_json = r#"{"phase":"verification","passed":true,"failed_stage":null}"#;
    db.record_verifier_result(run.run_id.clone(), 1, 1, terminal_json.to_owned())
        .await
        .unwrap();

    // 3. Late non-terminal `quick` or malformed result MUST NOT overwrite terminal verdict.
    db.record_verifier_result(
        run.run_id.clone(),
        1,
        1,
        r#"{"phase":"quick","passed":false}"#.to_owned(),
    )
    .await
    .unwrap();
    db.record_verifier_result(run.run_id.clone(), 1, 1, "not-json".to_owned())
        .await
        .unwrap();

    // 4. Late verifier_executions update for a terminal generation MUST NOT overwrite identity/inputs.
    db.record_verifier_execution(RecordVerifierExecutionRequest {
        run_id: run.run_id.clone(),
        attempt: 1,
        generation: 1,
        identity: "id-regressed".to_owned(),
        inputs_json: r#"{"phase":"quick"}"#.to_owned(),
    })
    .await
    .unwrap();

    let stored_result: String = sqlx::query_scalar(
        "SELECT result FROM verifier_results WHERE run_id = ? AND attempt = 1 AND generation = 1",
    )
    .bind(&run.run_id)
    .fetch_one(db.readers())
    .await
    .unwrap();
    assert_eq!(stored_result, terminal_json);

    let (stored_id, stored_inputs): (String, String) = sqlx::query_as(
        "SELECT identity, inputs FROM verifier_executions WHERE run_id = ? AND attempt = 1 AND generation = 1",
    )
    .bind(&run.run_id)
    .fetch_one(db.readers())
    .await
    .unwrap();
    assert_eq!(stored_id, "id-initial");
    assert_eq!(stored_inputs, r#"{"phase":"verification"}"#);

    close_writer(writer).await;

    // 5. Reopen DB (simulated restart) -> kitchen_id persists unchanged.
    let (db2, writer2) = OrderUpWriteDb::open(&db_path, 32, None).await.unwrap();
    let kid2 = order_up_db::controller_events::kitchen_id(db2.readers())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(kid1, kid2, "kitchen_id must survive restart");
    close_writer(writer2).await;
}

#[tokio::test]
async fn hosted_coding_deadline_tracks_success_once_per_tool_call() {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("runs.sqlite3");
    let (db, writer) = OrderUpWriteDb::open(&db_path, 32, None).await.unwrap();
    let start = datetime!(2026-12-09 18:00:00 UTC);
    let at = |minutes: i64| start + time::Duration::minutes(minutes);
    let epoch = |minutes| at(minutes).unix_timestamp() as f64;
    db.mutations().clock().pin(Some(start));
    db.keep_kind_version(KeepKindVersionRequest {
        definition: refit_v1(),
        sha256: "sha-v1".into(),
    })
    .await
    .unwrap();
    let run = db
        .insert_run(sample_run_req(103, "LAB-103", "coding"))
        .await
        .unwrap();
    let id = run.run_id;
    db.record_coding_session(RecordCodingSessionRequest {
        run_id: id.clone(),
        attempt: 1,
        session: Uuid::new_v4().to_string(),
        base: "4".repeat(40),
        bundle: "/tmp/base.bundle".into(),
        provider: "codex".into(),
        model: "gpt-5.4".into(),
        preferences_json: "{}".into(),
        deadline_unix: epoch(45),
        agent_id: Some("agent-103".into()),
        coder_family: Some("openai".into()),
    })
    .await
    .unwrap();
    let event = |key: &str, status: &str| order_up_db::RecordAttemptEventRequest {
        ts: None,
        source: "paseo_tool".into(),
        kind: "tool_call".into(),
        tool_name: Some("execute".into()),
        target: Some("cargo test".into()),
        status: Some(status.into()),
        summary: status.into(),
        digest: None,
        source_event_id: format!("paseo:tool:{key}"),
    };
    let deadline = || async { db.coding_session(&id, 1).await.unwrap().unwrap().deadline };
    let poll = |agent: &str, events| {
        db.append_remote_coder_events(id.clone(), 1, agent.to_owned(), events)
    };
    db.mutations().clock().pin(Some(at(25)));
    db.append_attempt_events(id.clone(), 1, vec![event("snapshot", "ok")])
        .await
        .unwrap();
    poll("other", vec![event("wrong", "ok")]).await.unwrap();
    let mut stale = event("old", "ok");
    stale.ts = Some("2026-12-09T17:40:00Z".into());
    poll(
        "agent-103",
        vec![stale, event("failed", "fail"), event("long", "running")],
    )
    .await
    .unwrap();
    assert_eq!(deadline().await, epoch(45));

    db.mutations().clock().pin(Some(at(33)));
    assert_eq!(
        poll("agent-103", vec![event("long", "ok")]).await.unwrap(),
        0
    );
    assert_eq!(deadline().await, epoch(78));
    db.mutations().clock().pin(Some(at(55)));
    poll("agent-103", vec![event("long", "ok")]).await.unwrap();
    assert_eq!(deadline().await, epoch(78));
    let mut future = event("second", "ok");
    future.ts = Some("2026-12-10T18:00:00Z".into());
    poll("agent-103", vec![future]).await.unwrap();
    assert_eq!(deadline().await, epoch(100));

    db.mutations().clock().pin(Some(at(100)));
    poll("agent-103", vec![event("expired", "ok")])
        .await
        .unwrap();
    assert_eq!(deadline().await, epoch(100));
    db.mutations().clock().pin(Some(at(95)));
    db.request_cancel(id.clone()).await.unwrap();
    poll("agent-103", vec![event("cancelled", "ok")])
        .await
        .unwrap();
    assert_eq!(deadline().await, epoch(100));
    close_writer(writer).await;
}

#[tokio::test]
async fn dream_history_restores_old_evidence_and_rechecks_each_citation() {
    use order_up_db::history::{Citation, HistoryRequest};
    use order_up_db::{OrderUpReadDb, RecordAttemptEventRequest};
    use sqlx::ConnectOptions;

    let dir = TempDir::new().unwrap();
    let path = dir.path().join("runs.sqlite3");
    let (db, writer) = OrderUpWriteDb::open(&path, 16, None).await.unwrap();
    let mut run = sample_run_req(1, "one", "done");
    run.run_id = Some("old".into());
    db.insert_run(run).await.unwrap();
    let event = |i: usize, source: &str, text: &str| RecordAttemptEventRequest {
        ts: None,
        source: source.into(),
        kind: "note".into(),
        status: Some("ok".into()),
        summary: text.into(),
        source_event_id: format!("event-{i}"),
        target: None,
        tool_name: None,
        digest: None,
    };
    let mut rows = vec![
        event(0, "controller", "quartz retry token=hiddenvalue"),
        event(1, "paseo_text", "quartz privatepayload"),
    ];
    rows.extend((2..520).map(|i| event(i, "verifier", "ordinary stage")));
    db.append_attempt_events("old".into(), 1, rows)
        .await
        .unwrap();
    db.record_work_lesson(RecordWorkLessonRequest {
        id: Some("lesson-1".into()),
        target_id: "order-up".into(),
        run_id: Some("old".into()),
        attempt: Some(1),
        issue_ref: None,
        pr_url: None,
        source_kind: "gate_retry".into(),
        explicitness: "observed".into(),
        scope: "repo".into(),
        rule_ref: None,
        repeat_violation: false,
        deterministic_check_candidate: false,
        summary: "quartz lesson password=privatepassword".into(),
        area: None,
        file_path: None,
        created_at: None,
    })
    .await
    .unwrap();
    let (target, repo, profile) = ("order-up", "org/order-up", "prof-hash-1");
    let search = || HistoryRequest::Search {
        query: "quartz".into(),
    };
    let read = || {
        HistoryRequest::Read(Citation::Lesson {
            lesson_id: "lesson-1".into(),
        })
    };
    let before = db
        .read_handle()
        .history(target, repo, profile, search())
        .await
        .unwrap();
    assert_eq!(before["result"]["hits"], serde_json::json!([]));
    assert_eq!(
        db.rebuild_dream_history(target, repo, profile)
            .await
            .unwrap(),
        520
    );
    let file = std::fs::read_dir(dir.path())
        .unwrap()
        .flatten()
        .find(|entry| entry.file_name().to_string_lossy().starts_with("dreams-"))
        .unwrap()
        .path();
    let bytes = std::fs::read(&file).unwrap();
    for text in ["hiddenvalue", "privatepayload", "privatepassword"] {
        assert!(!bytes
            .windows(text.len())
            .any(|part| part == text.as_bytes()));
    }
    db.append_attempt_events(
        "old".into(),
        2,
        vec![event(521, "controller", "quartz fresh")],
    )
    .await
    .unwrap();
    close_writer(writer).await;
    let reader = OrderUpReadDb::open(&path).await.unwrap();
    let result = reader
        .history(target, repo, profile, search())
        .await
        .unwrap();
    let hits = result["result"]["hits"].as_array().unwrap();
    assert_eq!(hits.len(), 3, "{result}");
    assert!(hits.iter().any(|hit| hit["lesson_id"] == "lesson-1"));
    assert!(hits
        .iter()
        .any(|hit| hit["seq"] == 1 && hit["attempt"] == 1));
    let old = reader
        .history(
            target,
            repo,
            profile,
            HistoryRequest::Read(Citation::Event {
                run_id: "old".into(),
                attempt: 1,
                seq: 1,
            }),
        )
        .await
        .unwrap();
    assert_eq!(old["result"]["events"][0]["seq"], 1);
    assert_eq!(old["result"]["related_lesson_ids"][0], "lesson-1");
    assert!(!old.to_string().contains("privatepayload"));
    let lesson = reader.history(target, repo, profile, read()).await.unwrap();
    assert_eq!(lesson["result"]["lesson"]["run_id"], "old");
    assert!(!lesson.to_string().contains("privatepassword"));
    for (other, digest) in [("elsewhere", profile), (target, "new-profile")] {
        let result = reader.history(other, repo, digest, search()).await.unwrap();
        assert_eq!(result["result"]["hits"], serde_json::json!([]));
        let denied = reader.history(other, repo, digest, read()).await.unwrap();
        assert!(denied["result"]["lesson"].is_null());
    }
    // A stale index must never return evidence after source retention.
    let mut conn = sqlx::sqlite::SqliteConnectOptions::new()
        .filename(&path)
        .connect()
        .await
        .unwrap();
    sqlx::query("DELETE FROM attempt_events WHERE attempt=1")
        .execute(&mut conn)
        .await
        .unwrap();
    sqlx::query("DELETE FROM work_lessons")
        .execute(&mut conn)
        .await
        .unwrap();
    let after = reader
        .history(target, repo, profile, search())
        .await
        .unwrap();
    assert_eq!(after["result"]["hits"].as_array().unwrap().len(), 1);
    assert!(after.to_string().contains("fresh"));
    std::fs::write(file, b"broken cache").unwrap();
    let fallback = reader
        .history(target, repo, profile, search())
        .await
        .unwrap();
    assert_eq!(fallback["result"]["hits"], after["result"]["hits"]);
    reader.close().await;
    drop(conn);
    let (db, writer) = OrderUpWriteDb::open(&path, 16, None).await.unwrap();
    assert_eq!(
        db.rebuild_dream_history(target, repo, profile)
            .await
            .unwrap(),
        1
    );
    close_writer(writer).await;
}

#[tokio::test]
async fn dream_history_pages_receipts_and_failures_independently() {
    use order_up_db::history::HistoryRequest;
    use sqlx::ConnectOptions;

    let dir = TempDir::new().unwrap();
    let path = dir.path().join("runs.sqlite3");
    let mut conn = sqlx::sqlite::SqliteConnectOptions::new()
        .filename(&path)
        .create_if_missing(true)
        .connect()
        .await
        .unwrap();
    order_up_db::migrations::MIGRATOR
        .run(&mut conn)
        .await
        .unwrap();
    sqlx::query("WITH RECURSIVE ids(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM ids WHERE i<258)
        INSERT INTO verification_receipts
        (target_id,repository,profile_hash,source,commit_sha,pr_number,base_sha,tree_sha,policy_hash,tier,verified_at,passed_stages_json)
        SELECT 'demo','org/demo','current','pr_verify','head',i,'base',i,'policy','pr','ts',
               CASE WHEN i=1 THEN json_array('rarecheck') ELSE '[]' END FROM ids")
        .execute(&mut conn).await.unwrap();
    sqlx::query("WITH RECURSIVE ids(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM ids WHERE i<130)
        INSERT INTO land_queue
        (repository,target_id,pr_number,pr_url,branch,base_branch,queued_head,state,queued_at,updated_at,failure_card)
        SELECT 'org/demo','demo',i,'private','branch','main','head','dequeued','ts','ts',
               json_object('kind','verification_failed','stage', CASE WHEN i=1 THEN 'rarecheck' ELSE 'test' END,
                           'tail','excluded') FROM ids")
        .execute(&mut conn).await.unwrap();
    drop(conn);
    let (db, writer) = OrderUpWriteDb::open(&path, 16, None).await.unwrap();
    let count = db
        .rebuild_dream_history("demo", "org/demo", "current")
        .await
        .unwrap();
    assert_eq!(count, 388);
    let reader = db.read_handle();
    let search = || HistoryRequest::Search {
        query: "rarecheck".into(),
    };
    let result = reader
        .history("demo", "org/demo", "current", search())
        .await
        .unwrap();
    let hits = result["result"]["hits"].as_array().unwrap();
    assert_eq!(hits.len(), 2, "{result}");
    assert!(hits.iter().any(|hit| hit["receipt_id"] == 1));
    assert!(hits.iter().any(|hit| hit["queue_id"] == 1));
    assert!(!result.to_string().contains("excluded"));
    let denied = reader
        .history("demo", "org/other", "current", search())
        .await
        .unwrap();
    assert_eq!(denied["result"]["hits"], serde_json::json!([]));
    close_writer(writer).await;
}
