//! Observed GitHub Actions jobs recorded by the controller (LAB-255):
//! idempotent re-polls, late and missing completions, observed vs managed vs
//! idle on Builder and Health, redaction, and no writes to receipts or the
//! land queue.

use order_up_core::builder::{Activity, Origin};
use order_up_db::controller_events::ObserverScope;
use order_up_db::controller_events::{
    decode_batch, kitchen_id, observed_interval_id, ObservedGateBatch, ObservedGateJob,
};
use order_up_db::OrderUpWriteDb;
use serde_json::json;
use sqlx::SqlitePool;
use tempfile::TempDir;
use time::macros::datetime;
use time::OffsetDateTime;

const REPO: &str = "acme/widgets";
const HEAD: &str = "0123456789abcdef0123456789abcdef01234567";
const MIN: i64 = 60_000_000_000;

fn ns(at: OffsetDateTime) -> i64 {
    at.unix_timestamp_nanos() as i64
}

fn t0() -> OffsetDateTime {
    datetime!(2026-12-15 18:00:00 UTC)
}

fn job(
    status: &str,
    conclusion: Option<&str>,
    started: Option<i64>,
    done: Option<i64>,
) -> ObservedGateJob {
    ObservedGateJob {
        check_run_id: 7001,
        workflow_run_id: Some(555),
        run_attempt: Some(1),
        name: "ci / test".to_owned(),
        status: status.to_owned(),
        conclusion: conclusion.map(str::to_owned),
        started_at_ns: started,
        completed_at_ns: done,
        required: true,
    }
}

fn batch(jobs: Vec<ObservedGateJob>) -> ObservedGateBatch {
    ObservedGateBatch {
        repo: REPO.to_owned(),
        pr_number: Some(42),
        head_sha: HEAD.to_owned(),
        jobs,
    }
}

async fn open(dir: &TempDir) -> (OrderUpWriteDb, sole_writer::Writer) {
    let (db, writer) = OrderUpWriteDb::open(&dir.path().join("o.sqlite3"), 32, None)
        .await
        .unwrap();
    db.mutations().clock().pin(Some(t0()));
    (db, writer)
}

fn at(db: &OrderUpWriteDb, when: OffsetDateTime) {
    db.mutations().clock().pin(Some(when));
}

async fn count(pool: &SqlitePool, sql: &str) -> i64 {
    sqlx::query_scalar(sqlx::AssertSqlSafe(sql.to_owned()))
        .fetch_one(pool)
        .await
        .unwrap()
}

async fn interval(pool: &SqlitePool, id: &str) -> (i64, Option<i64>, i64, i64) {
    sqlx::query_as(
        "SELECT started_at_ns, finished_at_ns, last_observed_at_ns, status_rank
         FROM execution_intervals WHERE interval_id = ?",
    )
    .bind(id)
    .fetch_one(pool)
    .await
    .unwrap()
}

async fn stop(writer: sole_writer::Writer) {
    let shutdown = tokio_util::sync::CancellationToken::new();
    shutdown.cancel();
    writer.run(shutdown).await.unwrap();
}

#[tokio::test]
async fn repeated_polls_are_idempotent_and_never_move_timings() {
    let dir = TempDir::new().unwrap();
    let (db, writer) = open(&dir).await;
    let pool = db.read_handle().readers().clone();
    let started = ns(t0()) - 5 * MIN;
    let done = ns(t0()) - MIN;
    let finished = job("completed", Some("success"), Some(started), Some(done));
    let id = observed_interval_id(REPO, &finished);

    let first = db
        .record_observed_gate_jobs(batch(vec![finished.clone()]))
        .await
        .unwrap();
    assert_eq!(
        first.recorded, 2,
        "no queue wait was seen, so only start and end"
    );
    let rows = count(&pool, "SELECT COUNT(*) FROM controller_events").await;
    let before = interval(&pool, &id).await;
    assert_eq!(before.0, started);
    assert_eq!(before.1, Some(done));

    // Later polls (even minutes on) repeat the same observation.
    for minutes in [1, 7, 30] {
        at(&db, t0() + time::Duration::minutes(minutes));
        let again = db
            .record_observed_gate_jobs(batch(vec![finished.clone()]))
            .await
            .unwrap();
        assert_eq!(again.recorded, 0);
    }
    assert_eq!(
        count(&pool, "SELECT COUNT(*) FROM controller_events").await,
        rows
    );
    assert_eq!(
        count(&pool, "SELECT COUNT(*) FROM controller_event_conflicts").await,
        0
    );
    assert_eq!(interval(&pool, &id).await, before);
    stop(writer).await;
}

#[tokio::test]
async fn queued_then_running_then_late_completion_records_each_phase_once() {
    let dir = TempDir::new().unwrap();
    let (db, writer) = open(&dir).await;
    let pool = db.read_handle().readers().clone();
    let base = ns(t0());
    let queued = job("queued", None, Some(base - 2 * MIN), None);
    let job_id = observed_interval_id(REPO, &queued);
    let queue_id = format!("{job_id}-q");

    db.record_observed_gate_jobs(batch(vec![queued.clone()]))
        .await
        .unwrap();
    let q = interval(&pool, &queue_id).await;
    assert_eq!((q.0, q.1, q.3), (base - 2 * MIN, None, 0), "queued, open");

    at(&db, t0() + time::Duration::minutes(3));
    let running = job("in_progress", None, Some(base + MIN), None);
    db.record_observed_gate_jobs(batch(vec![running.clone()]))
        .await
        .unwrap();
    assert_eq!(
        interval(&pool, &queue_id).await.1,
        Some(base + MIN),
        "queue ended at start"
    );
    let j = interval(&pool, &job_id).await;
    assert_eq!((j.0, j.1), (base + MIN, None));

    // The completion is only seen 20 minutes after it happened.
    at(&db, t0() + time::Duration::minutes(25));
    let done = job(
        "completed",
        Some("failure"),
        Some(base + MIN),
        Some(base + 5 * MIN),
    );
    db.record_observed_gate_jobs(batch(vec![done.clone()]))
        .await
        .unwrap();
    db.record_observed_gate_jobs(batch(vec![done]))
        .await
        .unwrap();
    let j = interval(&pool, &job_id).await;
    assert_eq!((j.0, j.1, j.3), (base + MIN, Some(base + 5 * MIN), 20));
    let (reason, category): (String, String) = sqlx::query_as(
        "SELECT end_reason, failure_category FROM execution_intervals WHERE interval_id = ?",
    )
    .bind(&job_id)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(
        (reason.as_str(), category.as_str()),
        ("failure", "ci_failed")
    );
    assert_eq!(
        count(&pool, "SELECT COUNT(*) FROM controller_event_conflicts").await,
        0
    );
    assert_eq!(
        count(
            &pool,
            "SELECT COUNT(*) FROM execution_intervals WHERE kind = 'queue'"
        )
        .await,
        1
    );
    stop(writer).await;
}

#[tokio::test]
async fn end_before_start_in_any_order_projects_the_same_interval() {
    let dir = TempDir::new().unwrap();
    let (db, writer) = open(&dir).await;
    let pool = db.read_handle().readers().clone();
    let kitchen = kitchen_id(&pool).await.unwrap().unwrap();
    let job = job("completed", Some("success"), None, None);
    let interval_id = observed_interval_id(REPO, &job);
    let event = |kind: &str, src: &str, time: i64| {
        json!({
            "schema_version": 1, "observer": "gate", "kind": kind, "source_event_id": src,
            "interval_id": interval_id, "kitchen_id": kitchen, "repo": REPO,
            "source_time_ns": time,
            "payload": {"provider": "github-actions", "runtime": "remote", "end_reason": "success"}
        })
    };
    // The end arrives first, then the start it belongs to, then a duplicate end.
    let batch = json!({"events": [
        event("end", "late-end", 900),
        event("start", "early-start", 100),
        event("end", "other-end", 700),
    ]});
    let events = decode_batch(batch.to_string().as_bytes()).unwrap();
    db.ingest_controller_events(events.authorize(ObserverScope::owner(kitchen)).unwrap())
        .await
        .unwrap();
    let row = interval(&pool, &interval_id).await;
    assert_eq!((row.0, row.1), (100, Some(900)), "{row:?}");
    stop(writer).await;
}

#[tokio::test]
async fn a_job_that_never_completes_stays_open_and_is_reported_stale() {
    let dir = TempDir::new().unwrap();
    let (db, writer) = open(&dir).await;
    let pool = db.read_handle().readers().clone();
    let base = ns(t0());
    let running = job("in_progress", None, Some(base - MIN), None);
    let id = observed_interval_id(REPO, &running);
    db.record_observed_gate_jobs(batch(vec![running]))
        .await
        .unwrap();

    let fresh = order_up_db::health::report(&pool, base + MIN, 24)
        .await
        .unwrap();
    assert_eq!((fresh.observed_ci.running, fresh.observed_ci.stale), (1, 0));

    // Ten minutes later nothing heard: still open, never given an end.
    let later = base + 10 * MIN;
    let row = interval(&pool, &id).await;
    assert_eq!(row.1, None);
    let health = order_up_db::health::report(&pool, later, 24).await.unwrap();
    assert_eq!(
        (health.observed_ci.running, health.observed_ci.stale),
        (0, 1)
    );
    let (builder, _) = order_up_db::builder::snapshot(&pool, later, 0)
        .await
        .unwrap();
    assert_eq!(builder.workers.len(), 1);
    assert!(builder.workers[0].stale);
    // Builder and Health must not disagree about the same row: Health calls it
    // stale, so Builder must not call the board active on the strength of it.
    // The row stays visible and counted, which is how an orphan is noticed.
    assert_eq!(
        builder.activity,
        Activity::Idle,
        "a job last seen ten minutes ago is not current activity"
    );
    assert_eq!(builder.observed, 1, "but it is still shown, flagged stale");

    // Past the retention horizon it is gone from the board entirely, so an
    // interval the Land Queue stopped polling cannot sit there for ever.
    let (aged, _) = order_up_db::builder::snapshot(&pool, base + 7 * 3_600_000_000_000, 0)
        .await
        .unwrap();
    assert_eq!((aged.observed, aged.workers.len()), (0, 0));
    assert_eq!(aged.activity, Activity::Idle);
    stop(writer).await;
}

#[tokio::test]
async fn builder_and_health_tell_observed_from_managed_and_idle() {
    let dir = TempDir::new().unwrap();
    let (db, writer) = open(&dir).await;
    let pool = db.read_handle().readers().clone();
    let now = ns(t0());

    let (idle, _) = order_up_db::builder::snapshot(&pool, now, 0).await.unwrap();
    assert_eq!(idle.activity, Activity::Idle);
    assert_eq!((idle.total, idle.observed, idle.omitted), (0, 0, 0));

    db.record_observed_gate_jobs(batch(vec![job("in_progress", None, Some(now - MIN), None)]))
        .await
        .unwrap();
    let (observed, _) = order_up_db::builder::snapshot(&pool, now, 0).await.unwrap();
    assert_eq!(observed.activity, Activity::Observed);
    assert_eq!(
        (observed.total, observed.running, observed.observed),
        (0, 0, 1)
    );
    assert_eq!(observed.workers.len(), 1);
    assert_eq!(observed.workers[0].origin, Origin::Observed);
    assert_eq!(observed.workers[0].pod.as_deref(), Some("ci / test"));
    assert_eq!(
        observed.observed_ms, None,
        "observed CI is not worker coverage"
    );

    // A managed worker the kitchen dispatched.
    let kitchen = kitchen_id(&pool).await.unwrap().unwrap();
    let managed = json!({"events": [{
        "schema_version": 1, "observer": "controller", "kind": "start",
        "source_event_id": "managed-1", "interval_id": "managed-1", "kitchen_id": kitchen,
        "repo": REPO, "source_time_ns": now - MIN,
        "payload": {"runtime": "remote", "claim_uid": "uid-1", "worker": "pod-1", "role": "verify"}
    }]});
    db.ingest_controller_events(
        decode_batch(managed.to_string().as_bytes())
            .unwrap()
            .authorize(ObserverScope::owner(kitchen))
            .unwrap(),
    )
    .await
    .unwrap();
    let (both, _) = order_up_db::builder::snapshot(&pool, now, 0).await.unwrap();
    assert_eq!(both.activity, Activity::Managed);
    assert_eq!((both.total, both.running, both.observed), (1, 1, 1));
    assert_eq!(both.gating, 1);
    assert_eq!(both.omitted, 0);
    let origins: Vec<_> = both.workers.iter().map(|w| w.origin).collect();
    assert_eq!(origins, [Origin::Managed, Origin::Observed]);

    // Health keeps managed attempts clean of watched CI and reports it apart.
    let health = order_up_db::health::report(&pool, now, 24).await.unwrap();
    assert_eq!(
        health.attempts, 1,
        "only the managed interval is an attempt"
    );
    assert_eq!(health.observed_ci.jobs, 1);
    stop(writer).await;
}

#[tokio::test]
async fn recording_never_touches_receipts_or_the_land_queue_and_redacts_secrets() {
    let dir = TempDir::new().unwrap();
    let (db, writer) = open(&dir).await;
    let pool = db.read_handle().readers().clone();
    let tables = ["verification_receipts", "land_queue"];
    let mut before = Vec::new();
    for t in tables {
        before.push(count(&pool, &format!("SELECT COUNT(*) FROM {t}")).await);
    }
    let mut leaky = job("completed", Some("success"), Some(1), Some(2));
    leaky.name = "deploy API_KEY=abcdefghijklmnop12345678 ghp_abcdefghijklmnopqrstuv".to_owned();
    db.record_observed_gate_jobs(batch(vec![leaky]))
        .await
        .unwrap();
    for (t, was) in tables.iter().zip(before) {
        assert_eq!(
            count(&pool, &format!("SELECT COUNT(*) FROM {t}")).await,
            was
        );
    }
    let stored: Vec<(String, Option<String>, String)> =
        sqlx::query_as("SELECT observer, gate, payload_json FROM controller_events")
            .fetch_all(&pool)
            .await
            .unwrap();
    assert!(!stored.is_empty());
    for (observer, gate, payload) in stored {
        assert_eq!(observer, "gate");
        for text in gate.iter().chain([&payload]) {
            assert!(!text.contains("abcdefghijklmnop"), "{text}");
            assert!(!text.contains("ghp_abcdef"), "{text}");
        }
    }
    stop(writer).await;
}

#[tokio::test]
async fn health_says_so_when_it_cannot_show_every_observed_job() {
    // `MAX_OBSERVED` keeps one Health read finite. Truncating without saying so
    // would make a partial count read as the whole truth, which is worse than a
    // slow query: an operator would compare an undercount against reality and
    // conclude CI was quiet.
    let dir = TempDir::new().unwrap();
    let (db, writer) = open(&dir).await;
    let pool = db.read_handle().readers().clone();
    let base = ns(t0());

    let over_the_cap = 5_001;
    let jobs: Vec<_> = (0..over_the_cap)
        .map(|i| ObservedGateJob {
            check_run_id: 100_000 + i as u64,
            name: format!("ci / job-{i:05}"),
            ..job(
                "completed",
                Some("success"),
                Some(base - MIN),
                Some(base - MIN / 2),
            )
        })
        .collect();
    db.record_observed_gate_jobs(batch(jobs)).await.unwrap();

    let health = order_up_db::health::report(&pool, base + MIN, 24)
        .await
        .unwrap();
    assert!(
        health.observed_ci.truncated,
        "past the cap Health must admit the list is cut short"
    );
    assert_eq!(
        health.observed_ci.jobs, 5_000,
        "exactly the cap is kept: a wrong cap or an off-by-one must fail here, \
         which `jobs <= inserted` would not catch"
    );

    stop(writer).await;
}
