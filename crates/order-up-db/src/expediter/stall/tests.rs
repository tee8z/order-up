//! Offline integration tests for the guarded bounded Expediter stall-inspection
//! note operation (`OrderUpWriteDb::record_expediter_stall_inspection`):
//! 1. One durable factual/bounded note across duplicates and writer restarts,
//!    zero raw worker output leakage, zero self-rearming on own note, and full
//!    invariance of `runs`, `coding_sessions.deadline`, `outbox`, Shadow
//!    proposals/cooldowns (`settings["workstream_expediter"]`), and `/api/v1/summary`.
//! 2. In-place `paseo_tool` completion on an older `seq`, fractional nanosecond
//!    boundaries, timezone offset / lexical-inversion ordering on both
//!    `attempt_events.ts` and `run_worker_sessions.started`, stale evidence
//!    races, and legitimate new stall episodes.
//! 3. Long worker/session identities (>256 chars) without truncation collisions
//!    and strict `coding_sessions.session == run_worker_sessions.session_uuid`
//!    binding.
//! 4. Session identity mismatch, duplicate active `implement` sessions (even
//!    for the same agent), and same-agent session replacement regressions.
//! 5. Retained `run_worker_sessions.finished` counted in resumed worker
//!    activity (UTC nanos), `finished < started` / future `finished` deferral,
//!    recent `needs_input` transition, exact threshold, stale evidence, and
//!    legitimate new episode.
//! 6. Strict fail-closed holds and ledgers (`execution_hold`,
//!    `workstream_expediter`, `workstream_expediter_launch`,
//!    `pr_auto_revise_state`), request token validation, cancellation, unknown
//!    write outcomes, pending worker questions, active Land Queue / `pr-revise`
//!    exclusions, missing/unreadable `land_queue` deferral, matched worker/
//!    session invariants, and unreadable/future evidence deferral — with zero
//!    ledger/cooldown touch on rejection.
//! 7. Explicit distinction between `AlreadyRecorded` (later-clock replay using
//!    stored event time, never recomputing silence from retry time),
//!    `Deferred(TableUnavailable)` (pre-0013 DB), and `ConflictingEvent`
//!    (including matching-prefix corrupt suffixes, tampered fields, oversized
//!    notes, and premature stored timestamps) with zero state changes on refusal.

use super::{
    ExpediterStallInspectionDeferral, ExpediterStallInspectionOutcome,
    RecordExpediterStallInspectionInput, RecordExpediterStallInspectionRequest,
};
use std::path::Path;

use crate::{
    ExpediterSweepOutcome, OrderUpWriteDb, RecordAttemptEventRequest, RecordExpediterSweepInput,
    RecordExpediterSweepRequest,
};
use order_up_core::config::ProjectRegistry;
use order_up_core::expediter::{
    evaluate_expediter_sweep, expediter_stall_episode_digest, expediter_stall_source_event_id,
    ExpediterActionKind, ExpediterConfig, ExpediterMode, ExpediterState, ExpediterTargetPolicy,
    EXPEDITER_STALL_INSPECT_EVENT_PREFIX, EXPEDITER_STALL_INSPECT_KIND,
    EXPEDITER_STALL_INSPECT_SOURCE, EXPEDITER_STALL_INSPECT_STATUS,
    EXPEDITER_STALL_INSPECT_SUMMARY_PREFIX, EXPEDITER_STALL_INSPECT_TOOL_NAME,
    MAX_EXPEDITER_STALL_NOTE_CHARS, WORKSTREAM_EXPEDITER_SETTING_KEY,
};
use order_up_core::parse_strict_rfc3339_utc;
use order_up_core::pr_advance::PR_AUTO_REVISE_SETTING_KEY;
use sqlx::sqlite::SqliteConnectOptions;
use sqlx::{ConnectOptions, Executor, Row};
use tempfile::TempDir;
use tokio_util::sync::CancellationToken;

fn nanos(rfc3339: &str) -> i128 {
    parse_strict_rfc3339_utc(rfc3339)
        .expect("valid test rfc3339")
        .unix_timestamp_nanos()
}

fn unix(rfc3339: &str) -> i64 {
    parse_strict_rfc3339_utc(rfc3339)
        .expect("valid test rfc3339")
        .unix_timestamp()
}

async fn open_raw_conn(path: &Path) -> sqlx::SqliteConnection {
    SqliteConnectOptions::new()
        .filename(path)
        .connect()
        .await
        .expect("connect sqlite")
}

async fn close_writer(writer: sole_writer::Writer) {
    let shutdown = CancellationToken::new();
    shutdown.cancel();
    writer.run(shutdown).await.expect("writer shutdown");
}

fn demo_registry() -> ProjectRegistry {
    let toml = r#"
version = 2
[targets.demo]
name = "Demo"
repository = "example/demo"
branch = "main"
project = "DEMO"
deployment = "None"
"#;
    ProjectRegistry::from_toml_str(toml).expect("valid demo registry")
}

struct CodingRunFixture<'a> {
    run_id: &'a str,
    issue_id: i64,
    identifier: &'a str,
    attempt: i64,
    worker_agent_id: &'a str,
    session_uuid: &'a str,
    updated_rfc3339: &'a str,
    started_rfc3339: &'a str,
    deadline_unix: f64,
    summary: &'a str,
    pr_url: Option<&'a str>,
}

async fn seed_coding_run(raw: &mut sqlx::SqliteConnection, f: &CodingRunFixture<'_>) {
    sqlx::query(
        "INSERT INTO runs (
            id, issue_id, identifier, title, instructions, fingerprint,
            stage, attempt, created, updated, agent_id, summary, target_id, pr_url
         ) VALUES (?, ?, ?, ?, ?, ?, 'coding', ?, ?, ?, ?, ?, 'demo', ?)",
    )
    .bind(f.run_id)
    .bind(f.issue_id)
    .bind(f.identifier)
    .bind(format!("Title {}", f.identifier))
    .bind("Synthetic offline stall inspection test")
    .bind(format!("fp-{}", f.run_id))
    .bind(f.attempt)
    .bind(f.updated_rfc3339)
    .bind(f.updated_rfc3339)
    .bind(f.worker_agent_id)
    .bind(f.summary)
    .bind(f.pr_url)
    .execute(&mut *raw)
    .await
    .expect("insert coding run");

    sqlx::query(
        "INSERT INTO coding_sessions (
            run_id, attempt, session, base, bundle, provider, model, preferences, deadline, agent_id
         ) VALUES (?, ?, ?, 'deadbeef', '/tmp/b', 'codex', 'test-model', '{}', ?, ?)",
    )
    .bind(f.run_id)
    .bind(f.attempt)
    .bind(f.session_uuid)
    .bind(f.deadline_unix)
    .bind(f.worker_agent_id)
    .execute(&mut *raw)
    .await
    .expect("insert coding_sessions");

    sqlx::query(
        "INSERT INTO run_worker_sessions (
            run_id, attempt, role, session_uuid, agent_id, provider, model, status, started
         ) VALUES (?, ?, 'implement', ?, ?, 'codex', 'test-model', 'running', ?)",
    )
    .bind(f.run_id)
    .bind(f.attempt)
    .bind(f.session_uuid)
    .bind(f.worker_agent_id)
    .bind(f.started_rfc3339)
    .execute(&mut *raw)
    .await
    .expect("insert run_worker_sessions");
}

struct StallReqArgs<'a> {
    cfg: &'a ExpediterConfig,
    run_id: &'a str,
    attempt: i64,
    updated: &'a str,
    worker: &'a str,
    session_uuid: &'a str,
    session_finished: Option<&'a str>,
    latest_worker_progress: Option<&'a str>,
    now: &'a str,
}

fn build_req(args: StallReqArgs<'_>) -> RecordExpediterStallInspectionRequest {
    let now_ns = nanos(args.now);
    RecordExpediterStallInspectionRequest::try_new_at_nanos(
        RecordExpediterStallInspectionInput {
            config: args.cfg.clone(),
            run_id: args.run_id.to_owned(),
            expected_attempt: args.attempt,
            expected_stage: "coding".to_owned(),
            expected_updated_nanos: nanos(args.updated),
            expected_worker_agent_id: args.worker.to_owned(),
            expected_session_uuid: args.session_uuid.to_owned(),
            expected_session_finished_nanos: args.session_finished.map(nanos),
            expected_latest_worker_progress_nanos: args.latest_worker_progress.map(nanos),
            now_unix: unix(args.now),
        },
        now_ns,
    )
    .expect("valid stall inspection request")
}

#[tokio::test]
async fn durable_note_dedups_across_restarts_never_self_rearms_and_preserves_state_and_shadow() {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("stall_inspect_durable.sqlite3");
    let (db, writer) = OrderUpWriteDb::open(&db_path, 16, None).await.unwrap();
    let mut raw = open_raw_conn(&db_path).await;

    let updated = "2026-12-30T10:00:00.250Z";
    let worker_ev_ts = "2026-12-30T10:05:00.500Z";
    let first_now = "2026-12-30T10:36:00.500Z";
    let deadline_before = (unix(updated) + 2_700) as f64;
    let raw_run_summary = "RAW_WORKER_SUMMARY_MARKER_DO_NOT_ECHO stdout=secret_trace_123";
    let raw_tool_output = "RAW_TOOL_OUTPUT_MARKER_DO_NOT_ECHO panic in foo.rs";

    seed_coding_run(
        &mut raw,
        &CodingRunFixture {
            run_id: "run-stall-1",
            issue_id: -201,
            identifier: "SYN-201",
            attempt: 1,
            worker_agent_id: "worker-stall-001",
            session_uuid: "sess-stall-001",
            updated_rfc3339: updated,
            started_rfc3339: updated,
            deadline_unix: deadline_before,
            summary: raw_run_summary,
            pr_url: None,
        },
    )
    .await;

    // Seed one older non-controller worker event carrying raw worker text.
    db.append_attempt_events(
        "run-stall-1".to_owned(),
        1,
        vec![RecordAttemptEventRequest {
            ts: Some(worker_ev_ts.to_owned()),
            source: "paseo_tool".to_owned(),
            kind: "tool_call".to_owned(),
            tool_name: Some("bash".to_owned()),
            target: Some("cargo test".to_owned()),
            status: Some("ok".to_owned()),
            summary: raw_tool_output.to_owned(),
            digest: Some("d-old".to_owned()),
            source_event_id: "paseo:tool:old-1".to_owned(),
        }],
    )
    .await
    .unwrap();

    // Run a normal Shadow sweep FIRST so `settings["workstream_expediter"]` holds
    // an active Shadow `NudgeOrInspect` proposal & cooldown for `run-stall-1`.
    let cfg = ExpediterConfig::default();
    let registry = demo_registry();
    let sweep_now = parse_strict_rfc3339_utc(first_now).unwrap();
    let inputs = db
        .read_handle()
        .collect_expediter_inputs(&registry)
        .await
        .unwrap();
    let prev_state =
        ExpediterState::try_parse_str(inputs.existing_state_raw_text.as_deref(), Some(&cfg))
            .unwrap();
    let plan = evaluate_expediter_sweep(
        &inputs.run_inputs,
        &prev_state.cooldowns,
        &cfg,
        inputs.hold_active,
        sweep_now,
    );
    assert_eq!(plan.proposals.len(), 1);
    assert_eq!(
        plan.proposals[0].action,
        ExpediterActionKind::NudgeOrInspect
    );

    let sweep_req = RecordExpediterSweepRequest::try_new_at_nanos(
        RecordExpediterSweepInput {
            observed_thread: prev_state.thread,
            config: cfg.clone(),
            plan,
            terminal_runs_count: inputs.terminal_runs_count,
            now_unix: sweep_now.unix_timestamp(),
            target_policies: ExpediterTargetPolicy::map_from_registry(&registry),
            pass_heads: Default::default(),
        },
        sweep_now.unix_timestamp_nanos(),
    )
    .unwrap();
    let ExpediterSweepOutcome::Recorded(rec) = db.record_expediter_sweep(sweep_req).await.unwrap()
    else {
        panic!("shadow sweep must succeed");
    };
    assert_eq!(rec.new_proposals.len(), 1);

    // Shadow sweep itself must NEVER write a stall-inspection attempt_event.
    let pre_events = db
        .list_attempt_events("run-stall-1", Some(1), 50)
        .await
        .unwrap();
    assert_eq!(pre_events.len(), 1);
    assert_ne!(
        pre_events[0].tool_name.as_deref(),
        Some(EXPEDITER_STALL_INSPECT_TOOL_NAME)
    );

    // Snapshot durable state before the guarded stall inspection call.
    let ledger_before: String = sqlx::query_scalar("SELECT value FROM settings WHERE key = ?")
        .bind(WORKSTREAM_EXPEDITER_SETTING_KEY)
        .fetch_one(&mut raw)
        .await
        .unwrap();
    let run_before: (String, i64, String, Option<String>, String, i64) = sqlx::query_as(
        "SELECT stage, attempt, updated, agent_id, summary, cancel FROM runs WHERE id = ?",
    )
    .bind("run-stall-1")
    .fetch_one(&mut raw)
    .await
    .unwrap();
    let outbox_before: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM outbox")
        .fetch_one(&mut raw)
        .await
        .unwrap();
    let summary_before = db
        .read_handle()
        .expediter_summary_with_hold(sweep_now.unix_timestamp())
        .await
        .unwrap();

    // 1. First guarded stall inspection call succeeds EVEN WITH active Shadow cooldown.
    let req1 = build_req(StallReqArgs {
        cfg: &cfg,
        run_id: "run-stall-1",
        attempt: 1,
        updated,
        worker: "worker-stall-001",
        session_uuid: "sess-stall-001",
        session_finished: None,
        latest_worker_progress: Some(worker_ev_ts),
        now: first_now,
    });
    let out1 = db.record_expediter_stall_inspection(req1).await.unwrap();
    let (recorded_seq, recorded_eid, recorded_digest, recorded_summary) = match out1 {
        ExpediterStallInspectionOutcome::Recorded {
            seq,
            source_event_id,
            episode_digest,
            summary,
        } => (seq, source_event_id, episode_digest, summary),
        other => panic!("expected Recorded, got {other:?}"),
    };
    assert_eq!(recorded_seq, 2);
    assert_eq!(recorded_eid.len(), 91);
    assert!(recorded_eid.starts_with(EXPEDITER_STALL_INSPECT_EVENT_PREFIX));
    assert_eq!(recorded_digest.len(), 64);
    assert!(recorded_summary.starts_with(EXPEDITER_STALL_INSPECT_SUMMARY_PREFIX));
    assert!(recorded_summary.contains("stage=coding"));
    assert!(recorded_summary.contains("attempt=1"));
    assert!(recorded_summary.contains("worker=worker-stall-001"));
    assert!(recorded_summary.contains("session_id=sess-stall-001"));
    assert!(recorded_summary.contains("session=running"));
    assert!(recorded_summary.contains("silent=1860s"));
    assert!(recorded_summary.contains("threshold=1800s"));
    assert!(recorded_summary.contains("worker_events=1"));
    assert!(recorded_summary.contains("last_worker_progress=2026-12-30T10:05:00.5Z"));
    assert!(recorded_summary.contains("session_finished=none"));
    assert!(recorded_summary.contains("read-only note; no worker nudge sent"));
    assert!(recorded_summary.chars().count() <= MAX_EXPEDITER_STALL_NOTE_CHARS);
    // Strictly free of raw worker output from `runs.summary` and prior `attempt_events`.
    assert!(!recorded_summary.contains("RAW_WORKER_SUMMARY_MARKER"));
    assert!(!recorded_summary.contains("secret_trace_123"));
    assert!(!recorded_summary.contains("RAW_TOOL_OUTPUT_MARKER"));
    assert!(!recorded_summary.contains("foo.rs"));

    // Verify exact persisted `attempt_events` columns.
    let events_after = db
        .list_attempt_events("run-stall-1", Some(1), 50)
        .await
        .unwrap();
    assert_eq!(events_after.len(), 2);
    let note_row = &events_after[1];
    assert_eq!(note_row.seq, recorded_seq);
    assert_eq!(note_row.source, EXPEDITER_STALL_INSPECT_SOURCE);
    assert_eq!(note_row.kind, EXPEDITER_STALL_INSPECT_KIND);
    assert_eq!(
        note_row.tool_name.as_deref(),
        Some(EXPEDITER_STALL_INSPECT_TOOL_NAME)
    );
    assert_eq!(note_row.target.as_deref(), Some("coding"));
    assert_eq!(
        note_row.status.as_deref(),
        Some(EXPEDITER_STALL_INSPECT_STATUS)
    );
    assert_eq!(note_row.digest.as_deref(), Some(recorded_digest.as_str()));
    assert_eq!(note_row.source_event_id, recorded_eid);
    assert_eq!(note_row.summary, recorded_summary);

    // Verify zero mutation to `runs`, `coding_sessions.deadline`, `outbox`, Shadow ledger, or `/api/v1/summary`.
    let ledger_after: String = sqlx::query_scalar("SELECT value FROM settings WHERE key = ?")
        .bind(WORKSTREAM_EXPEDITER_SETTING_KEY)
        .fetch_one(&mut raw)
        .await
        .unwrap();
    assert_eq!(ledger_after, ledger_before);
    let run_after: (String, i64, String, Option<String>, String, i64) = sqlx::query_as(
        "SELECT stage, attempt, updated, agent_id, summary, cancel FROM runs WHERE id = ?",
    )
    .bind("run-stall-1")
    .fetch_one(&mut raw)
    .await
    .unwrap();
    assert_eq!(run_after, run_before);
    let deadline_after: f64 =
        sqlx::query_scalar("SELECT deadline FROM coding_sessions WHERE run_id = ? AND attempt = ?")
            .bind("run-stall-1")
            .bind(1_i64)
            .fetch_one(&mut raw)
            .await
            .unwrap();
    assert!((deadline_after - deadline_before).abs() < f64::EPSILON);
    let outbox_after: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM outbox")
        .fetch_one(&mut raw)
        .await
        .unwrap();
    assert_eq!(outbox_after, outbox_before);
    let summary_after = db
        .read_handle()
        .expediter_summary_with_hold(sweep_now.unix_timestamp())
        .await
        .unwrap();
    assert_eq!(summary_after, summary_before);

    // 2. Duplicate call immediately at same timestamp returns `AlreadyRecorded` with zero new rows.
    let dup_req = build_req(StallReqArgs {
        cfg: &cfg,
        run_id: "run-stall-1",
        attempt: 1,
        updated,
        worker: "worker-stall-001",
        session_uuid: "sess-stall-001",
        session_finished: None,
        latest_worker_progress: Some(worker_ev_ts),
        now: first_now,
    });
    assert_eq!(
        db.record_expediter_stall_inspection(dup_req).await.unwrap(),
        ExpediterStallInspectionOutcome::AlreadyRecorded {
            seq: recorded_seq,
            source_event_id: recorded_eid.clone(),
            episode_digest: recorded_digest.clone(),
        }
    );
    assert_eq!(
        db.list_attempt_events("run-stall-1", Some(1), 50)
            .await
            .unwrap()
            .len(),
        2
    );

    // 3. Restart sole-writer DB completely and call again both 10m later AND 65m later
    //    (past another full `stall_threshold_secs` after our own note's timestamp):
    //    must STILL return `AlreadyRecorded` — proves restart idempotency (validating
    //    original silence from stored `ts`, NOT retry time!) AND zero self-rearming!
    drop(raw);
    drop(db);
    close_writer(writer).await;

    let (db2, writer2) = OrderUpWriteDb::open(&db_path, 16, None).await.unwrap();
    for later_now in ["2026-12-30T10:46:00.500Z", "2026-12-30T11:41:00.500Z"] {
        let restarted_req = build_req(StallReqArgs {
            cfg: &cfg,
            run_id: "run-stall-1",
            attempt: 1,
            updated,
            worker: "worker-stall-001",
            session_uuid: "sess-stall-001",
            session_finished: None,
            latest_worker_progress: Some(worker_ev_ts),
            now: later_now,
        });
        assert_eq!(
            db2.record_expediter_stall_inspection(restarted_req)
                .await
                .unwrap(),
            ExpediterStallInspectionOutcome::AlreadyRecorded {
                seq: recorded_seq,
                source_event_id: recorded_eid.clone(),
                episode_digest: recorded_digest.clone(),
            }
        );
    }
    assert_eq!(
        db2.list_attempt_events("run-stall-1", Some(1), 50)
            .await
            .unwrap()
            .len(),
        2
    );

    // 4. Subsequent Shadow sweep retains unchanged cooldown behavior (still suppressed within 1h).
    let inputs2 = db2
        .read_handle()
        .collect_expediter_inputs(&registry)
        .await
        .unwrap();
    let prev2 =
        ExpediterState::try_parse_str(inputs2.existing_state_raw_text.as_deref(), Some(&cfg))
            .unwrap();
    let sweep2_now = parse_strict_rfc3339_utc("2026-12-30T10:46:00.500Z").unwrap();
    let plan2 = evaluate_expediter_sweep(
        &inputs2.run_inputs,
        &prev2.cooldowns,
        &cfg,
        inputs2.hold_active,
        sweep2_now,
    );
    assert!(plan2.proposals.is_empty());

    drop(db2);
    close_writer(writer2).await;
}

#[tokio::test]
async fn inplace_tool_completion_fractional_boundaries_lexical_inversion_stale_race_and_new_episode(
) {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("stall_inspect_progress.sqlite3");
    let (db, writer) = OrderUpWriteDb::open(&db_path, 16, None).await.unwrap();
    let mut raw = open_raw_conn(&db_path).await;

    let updated = "2026-12-30T10:00:00.000Z";
    let cfg = ExpediterConfig::default(); // stall_threshold_secs = 1800

    seed_coding_run(
        &mut raw,
        &CodingRunFixture {
            run_id: "run-prog-1",
            issue_id: -202,
            identifier: "SYN-202",
            attempt: 1,
            worker_agent_id: "worker-prog-1",
            session_uuid: "sess-prog-1",
            updated_rfc3339: updated,
            started_rfc3339: updated,
            deadline_unix: (unix(updated) + 3_600) as f64,
            summary: "coding",
            pr_url: None,
        },
    )
    .await;

    // 1. Insert `seq = 1` running `paseo_tool` call at 10:00:00Z, then `seq = 2`
    //    `paseo_text` at 10:00:10Z.
    let seq1_start = "2026-12-30T10:00:00Z";
    let seq2_ts = "2026-12-30T10:00:10Z";
    db.append_remote_coder_events(
        "run-prog-1".to_owned(),
        1,
        "worker-prog-1".to_owned(),
        vec![
            RecordAttemptEventRequest {
                ts: Some(seq1_start.to_owned()),
                source: "paseo_tool".to_owned(),
                kind: "tool_call".to_owned(),
                tool_name: Some("bash".to_owned()),
                target: Some("cargo test".to_owned()),
                status: Some("running".to_owned()),
                summary: "running long build".to_owned(),
                digest: Some("d-tool-1".to_owned()),
                source_event_id: "paseo:call:long-1".to_owned(),
            },
            RecordAttemptEventRequest {
                ts: Some(seq2_ts.to_owned()),
                source: "paseo_text".to_owned(),
                kind: "note".to_owned(),
                tool_name: None,
                target: None,
                status: None,
                summary: "waiting on build".to_owned(),
                digest: None,
                source_event_id: "paseo:text:2".to_owned(),
            },
        ],
    )
    .await
    .unwrap();

    // Record episode 1 once silent past 30m (at 10:30:10.000Z).
    let ep1 = db
        .record_expediter_stall_inspection(build_req(StallReqArgs {
            cfg: &cfg,
            run_id: "run-prog-1",
            attempt: 1,
            updated,
            worker: "worker-prog-1",
            session_uuid: "sess-prog-1",
            session_finished: None,
            latest_worker_progress: Some(seq2_ts),
            now: "2026-12-30T10:30:10.000Z",
        }))
        .await
        .unwrap();
    let ep1_digest = match ep1 {
        ExpediterStallInspectionOutcome::Recorded {
            seq,
            episode_digest,
            ..
        } => {
            assert_eq!(seq, 3);
            episode_digest
        }
        other => panic!("expected episode 1 Recorded, got {other:?}"),
    };

    // 2. Complete `seq = 1` IN PLACE at 10:35:00.100Z (older `seq = 1 < seq = 2`!
    //    AND use non-UTC `+01:00` offset `11:35:00.100+01:00` == `10:35:00.100Z` to
    //    simultaneously defeat lexical SQL `MAX(ts)` ordering!).
    let seq1_completed_offset = "2026-12-30T11:35:00.100+01:00";
    let seq1_completed_utc = "2026-12-30T10:35:00.100Z";
    db.append_remote_coder_events(
        "run-prog-1".to_owned(),
        1,
        "worker-prog-1".to_owned(),
        vec![RecordAttemptEventRequest {
            ts: Some(seq1_completed_offset.to_owned()),
            source: "paseo_tool".to_owned(),
            kind: "tool_call".to_owned(),
            tool_name: Some("bash".to_owned()),
            target: Some("cargo test".to_owned()),
            status: Some("ok".to_owned()),
            summary: "build passed".to_owned(),
            digest: Some("d-tool-1-done".to_owned()),
            source_event_id: "paseo:call:long-1".to_owned(),
        }],
    )
    .await
    .unwrap();

    // Confirm `seq = 1` was updated IN PLACE (still seq 1, still 3 total rows).
    let evs = db
        .list_attempt_events("run-prog-1", Some(1), 50)
        .await
        .unwrap();
    assert_eq!(evs.len(), 3);
    assert_eq!(evs[0].seq, 1);
    assert_eq!(evs[0].status.as_deref(), Some("ok"));
    assert_eq!(evs[0].ts, seq1_completed_offset);

    // 3. At 10:50:00Z (`runs.updated` is 50m old, `seq = 2` is 49m50s old,
    //    but `seq = 1` completed in place only 15m ago): MUST defer!
    for planned_progress in [Some(seq2_ts), Some(seq1_completed_utc)] {
        let res = db
            .record_expediter_stall_inspection(build_req(StallReqArgs {
                cfg: &cfg,
                run_id: "run-prog-1",
                attempt: 1,
                updated,
                worker: "worker-prog-1",
                session_uuid: "sess-prog-1",
                session_finished: None,
                latest_worker_progress: planned_progress,
                now: "2026-12-30T10:50:00.000Z",
            }))
            .await
            .unwrap();
        assert_eq!(
            res,
            ExpediterStallInspectionOutcome::Deferred(
                ExpediterStallInspectionDeferral::RecentWorkerProgressOrThresholdNotMet
            )
        );
    }

    // 4. Exact nanosecond fractional boundary: 1ns BEFORE 30m after `10:35:00.100Z` -> defer!
    let shy_res = db
        .record_expediter_stall_inspection(build_req(StallReqArgs {
            cfg: &cfg,
            run_id: "run-prog-1",
            attempt: 1,
            updated,
            worker: "worker-prog-1",
            session_uuid: "sess-prog-1",
            session_finished: None,
            latest_worker_progress: Some(seq1_completed_utc),
            now: "2026-12-30T11:05:00.099999999Z",
        }))
        .await
        .unwrap();
    assert_eq!(
        shy_res,
        ExpediterStallInspectionOutcome::Deferred(
            ExpediterStallInspectionDeferral::RecentWorkerProgressOrThresholdNotMet
        )
    );

    // 5. At exact threshold `11:05:00.100000000Z`:
    //    - Stale caller still expecting `seq2_ts` -> `Deferred(StaleEvidence)`!
    let stale_res = db
        .record_expediter_stall_inspection(build_req(StallReqArgs {
            cfg: &cfg,
            run_id: "run-prog-1",
            attempt: 1,
            updated,
            worker: "worker-prog-1",
            session_uuid: "sess-prog-1",
            session_finished: None,
            latest_worker_progress: Some(seq2_ts),
            now: "2026-12-30T11:05:00.100000000Z",
        }))
        .await
        .unwrap();
    assert_eq!(
        stale_res,
        ExpediterStallInspectionOutcome::Deferred(ExpediterStallInspectionDeferral::StaleEvidence)
    );

    //    - Fresh caller observing the in-place completion `10:35:00.100Z` -> legitimate NEW episode!
    let ep2 = db
        .record_expediter_stall_inspection(build_req(StallReqArgs {
            cfg: &cfg,
            run_id: "run-prog-1",
            attempt: 1,
            updated,
            worker: "worker-prog-1",
            session_uuid: "sess-prog-1",
            session_finished: None,
            latest_worker_progress: Some(seq1_completed_utc),
            now: "2026-12-30T11:05:00.100000000Z",
        }))
        .await
        .unwrap();
    let ep2_digest = match ep2 {
        ExpediterStallInspectionOutcome::Recorded {
            seq,
            episode_digest,
            summary,
            ..
        } => {
            assert_eq!(seq, 4);
            assert!(summary.contains("last_worker_progress=2026-12-30T10:35:00.1Z"));
            episode_digest
        }
        other => panic!("expected episode 2 Recorded, got {other:?}"),
    };
    assert_ne!(ep2_digest, ep1_digest);

    // 6. Legitimate new episode when `runs.updated` shifts by 1 nanosecond
    //    (10:00:00.000000000Z -> 10:00:00.000000001Z): stale old nanos defers,
    //    fresh 1ns-shifted nanos records a distinct episode!
    let updated_plus_1ns = "2026-12-30T10:00:00.000000001Z";
    sqlx::query("UPDATE runs SET updated = ? WHERE id = ?")
        .bind(updated_plus_1ns)
        .bind("run-prog-1")
        .execute(&mut raw)
        .await
        .unwrap();
    assert_eq!(
        db.record_expediter_stall_inspection(build_req(StallReqArgs {
            cfg: &cfg,
            run_id: "run-prog-1",
            attempt: 1,
            updated,
            worker: "worker-prog-1",
            session_uuid: "sess-prog-1",
            session_finished: None,
            latest_worker_progress: Some(seq1_completed_utc),
            now: "2026-12-30T11:06:00.100Z",
        }))
        .await
        .unwrap(),
        ExpediterStallInspectionOutcome::Deferred(ExpediterStallInspectionDeferral::StaleEvidence)
    );
    let ep3 = db
        .record_expediter_stall_inspection(build_req(StallReqArgs {
            cfg: &cfg,
            run_id: "run-prog-1",
            attempt: 1,
            updated: updated_plus_1ns,
            worker: "worker-prog-1",
            session_uuid: "sess-prog-1",
            session_finished: None,
            latest_worker_progress: Some(seq1_completed_utc),
            now: "2026-12-30T11:06:00.100Z",
        }))
        .await
        .unwrap();
    match ep3 {
        ExpediterStallInspectionOutcome::Recorded {
            seq,
            episode_digest,
            ..
        } => {
            assert_eq!(seq, 5);
            assert_ne!(episode_digest, ep2_digest);
        }
        other => panic!("expected 1ns-shifted episode Recorded, got {other:?}"),
    }

    // 7. Lexical inversion check on `attempt_events.ts` (`".100Z"` < `"Z"` lexically):
    //    `seq = 1` at `10:00:00.100Z` vs `seq = 2` at `10:00:00Z` (both in same second).
    seed_coding_run(
        &mut raw,
        &CodingRunFixture {
            run_id: "run-lex-1",
            issue_id: -203,
            identifier: "SYN-203",
            attempt: 1,
            worker_agent_id: "worker-lex-1",
            session_uuid: "sess-lex-1",
            updated_rfc3339: "2026-12-30T10:00:00Z",
            started_rfc3339: "2026-12-30T10:00:00Z",
            deadline_unix: (unix("2026-12-30T10:00:00Z") + 3_600) as f64,
            summary: "coding",
            pr_url: None,
        },
    )
    .await;
    db.append_attempt_events(
        "run-lex-1".to_owned(),
        1,
        vec![
            RecordAttemptEventRequest {
                ts: Some("2026-12-30T10:00:00.100Z".to_owned()),
                source: "paseo_tool".to_owned(),
                kind: "tool_call".to_owned(),
                tool_name: Some("read".to_owned()),
                target: Some("a.rs".to_owned()),
                status: Some("ok".to_owned()),
                summary: "later fractional instant".to_owned(),
                digest: None,
                source_event_id: "lex-ev-1".to_owned(),
            },
            RecordAttemptEventRequest {
                ts: Some("2026-12-30T10:00:00Z".to_owned()),
                source: "paseo_tool".to_owned(),
                kind: "tool_call".to_owned(),
                tool_name: Some("read".to_owned()),
                target: Some("b.rs".to_owned()),
                status: Some("ok".to_owned()),
                summary: "earlier whole-second instant".to_owned(),
                digest: None,
                source_event_id: "lex-ev-2".to_owned(),
            },
        ],
    )
    .await
    .unwrap();
    // At 10:30:00.050Z: 30m0.05s past `10:00:00Z` (which lexically looks greater!),
    // but only 29m59.95s past `10:00:00.100Z` -> MUST defer!
    assert_eq!(
        db.record_expediter_stall_inspection(build_req(StallReqArgs {
            cfg: &cfg,
            run_id: "run-lex-1",
            attempt: 1,
            updated: "2026-12-30T10:00:00Z",
            worker: "worker-lex-1",
            session_uuid: "sess-lex-1",
            session_finished: None,
            latest_worker_progress: Some("2026-12-30T10:00:00.100Z"),
            now: "2026-12-30T10:30:00.050Z",
        }))
        .await
        .unwrap(),
        ExpediterStallInspectionOutcome::Deferred(
            ExpediterStallInspectionDeferral::RecentWorkerProgressOrThresholdNotMet
        )
    );
    // At exact 10:30:00.100Z -> Recorded!
    assert!(matches!(
        db.record_expediter_stall_inspection(build_req(StallReqArgs {
            cfg: &cfg,
            run_id: "run-lex-1",
            attempt: 1,
            updated: "2026-12-30T10:00:00Z",
            worker: "worker-lex-1",
            session_uuid: "sess-lex-1",
            session_finished: None,
            latest_worker_progress: Some("2026-12-30T10:00:00.100Z"),
            now: "2026-12-30T10:30:00.100Z",
        }))
        .await
        .unwrap(),
        ExpediterStallInspectionOutcome::Recorded { .. }
    ));

    drop(raw);
    drop(db);
    close_writer(writer).await;
}

#[tokio::test]
async fn long_worker_ids_exceeding_256_chars_never_collide_on_source_event_id() {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("stall_inspect_long_worker.sqlite3");
    let (db, writer) = OrderUpWriteDb::open(&db_path, 16, None).await.unwrap();
    let mut raw = open_raw_conn(&db_path).await;

    let updated = "2026-12-30T10:00:00Z";
    let now = "2026-12-30T10:40:00Z";
    let cfg = ExpediterConfig::default();

    let worker_a = format!("{}-a", "w".repeat(300));
    let worker_b = format!("{}-b", "w".repeat(300));
    assert!(worker_a.len() > 256);

    seed_coding_run(
        &mut raw,
        &CodingRunFixture {
            run_id: "run-long-w",
            issue_id: -204,
            identifier: "SYN-204",
            attempt: 1,
            worker_agent_id: &worker_a,
            session_uuid: "sess-long-a",
            updated_rfc3339: updated,
            started_rfc3339: updated,
            deadline_unix: (unix(updated) + 3_600) as f64,
            summary: "coding",
            pr_url: None,
        },
    )
    .await;

    let out_a = db
        .record_expediter_stall_inspection(build_req(StallReqArgs {
            cfg: &cfg,
            run_id: "run-long-w",
            attempt: 1,
            updated,
            worker: &worker_a,
            session_uuid: "sess-long-a",
            session_finished: None,
            latest_worker_progress: None,
            now,
        }))
        .await
        .unwrap();
    let (eid_a, sum_a) = match out_a {
        ExpediterStallInspectionOutcome::Recorded {
            source_event_id,
            summary,
            ..
        } => (source_event_id, summary),
        other => panic!("expected worker_a Recorded, got {other:?}"),
    };
    assert_eq!(eid_a.len(), 91);
    assert!(sum_a.chars().count() <= MAX_EXPEDITER_STALL_NOTE_CHARS);

    // Reassign run + `run_worker_sessions` to `worker_b` (`sess-long-b`), initially leaving
    // `coding_sessions.session` at `sess-long-a` -> MUST defer as `WorkerOrSessionMismatch`!
    sqlx::query("UPDATE runs SET agent_id = ? WHERE id = 'run-long-w'")
        .bind(&worker_b)
        .execute(&mut raw)
        .await
        .unwrap();
    sqlx::query(
        "UPDATE coding_sessions SET agent_id = ? WHERE run_id = 'run-long-w' AND attempt = 1",
    )
    .bind(&worker_b)
    .execute(&mut raw)
    .await
    .unwrap();
    sqlx::query(
        "UPDATE run_worker_sessions SET status = 'superseded' WHERE session_uuid = 'sess-long-a'",
    )
    .execute(&mut raw)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO run_worker_sessions (
            run_id, attempt, role, session_uuid, agent_id, provider, model, status, started
         ) VALUES ('run-long-w', 1, 'implement', 'sess-long-b', ?, 'codex', 'test-model', 'running', '2026-12-30T10:00:01Z')",
    )
    .bind(&worker_b)
    .execute(&mut raw)
    .await
    .unwrap();

    assert_eq!(
        db.record_expediter_stall_inspection(build_req(StallReqArgs {
            cfg: &cfg,
            run_id: "run-long-w",
            attempt: 1,
            updated,
            worker: &worker_b,
            session_uuid: "sess-long-b",
            session_finished: None,
            latest_worker_progress: None,
            now,
        }))
        .await
        .unwrap(),
        ExpediterStallInspectionOutcome::Deferred(
            ExpediterStallInspectionDeferral::WorkerOrSessionMismatch
        )
    );

    // Now align `coding_sessions.session` to `'sess-long-b'` as well -> succeeds with distinct 91-char ID!
    sqlx::query(
        "UPDATE coding_sessions SET session = 'sess-long-b' WHERE run_id = 'run-long-w' AND attempt = 1",
    )
    .execute(&mut raw)
    .await
    .unwrap();

    let out_b = db
        .record_expediter_stall_inspection(build_req(StallReqArgs {
            cfg: &cfg,
            run_id: "run-long-w",
            attempt: 1,
            updated,
            worker: &worker_b,
            session_uuid: "sess-long-b",
            session_finished: None,
            latest_worker_progress: None,
            now,
        }))
        .await
        .unwrap();
    let eid_b = match out_b {
        ExpediterStallInspectionOutcome::Recorded {
            seq,
            source_event_id,
            ..
        } => {
            assert_eq!(seq, 2);
            source_event_id
        }
        other => panic!("expected worker_b distinct Recorded, got {other:?}"),
    };
    assert_eq!(eid_b.len(), 91);
    assert_ne!(eid_a, eid_b);

    drop(raw);
    drop(db);
    close_writer(writer).await;
}

#[tokio::test]
async fn session_identity_mismatch_duplicate_active_same_agent_and_replacement_regressions() {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("stall_inspect_sessions.sqlite3");
    let (db, writer) = OrderUpWriteDb::open(&db_path, 16, None).await.unwrap();
    let mut raw = open_raw_conn(&db_path).await;

    let updated = "2026-12-30T10:00:00Z";
    let now = "2026-12-30T10:40:00Z";
    let cfg = ExpediterConfig::default();

    seed_coding_run(
        &mut raw,
        &CodingRunFixture {
            run_id: "run-sess-1",
            issue_id: -209,
            identifier: "SYN-209",
            attempt: 1,
            worker_agent_id: "worker-same",
            session_uuid: "sess-1",
            updated_rfc3339: updated,
            started_rfc3339: updated,
            deadline_unix: (unix(updated) + 3_600) as f64,
            summary: "coding",
            pr_url: None,
        },
    )
    .await;

    // 1. `coding_sessions.session` mismatch against `run_worker_sessions.session_uuid`
    //    even for the exact same agent -> `WorkerOrSessionMismatch`.
    sqlx::query(
        "UPDATE coding_sessions SET session = 'sess-other' WHERE run_id = 'run-sess-1' AND attempt = 1",
    )
    .execute(&mut raw)
    .await
    .unwrap();
    assert_eq!(
        db.record_expediter_stall_inspection(build_req(StallReqArgs {
            cfg: &cfg,
            run_id: "run-sess-1",
            attempt: 1,
            updated,
            worker: "worker-same",
            session_uuid: "sess-1",
            session_finished: None,
            latest_worker_progress: None,
            now,
        }))
        .await
        .unwrap(),
        ExpediterStallInspectionOutcome::Deferred(
            ExpediterStallInspectionDeferral::WorkerOrSessionMismatch
        )
    );
    sqlx::query(
        "UPDATE coding_sessions SET session = 'sess-1' WHERE run_id = 'run-sess-1' AND attempt = 1",
    )
    .execute(&mut raw)
    .await
    .unwrap();

    // 2. Duplicate active `implement` sessions for the EXACT SAME agent (`running` + `running`,
    //    and `running` + `starting`) -> MUST defer as `WorkerOrSessionMismatch`!
    for dup_status in ["running", "starting"] {
        sqlx::query(
            "INSERT OR REPLACE INTO run_worker_sessions (
                run_id, attempt, role, session_uuid, agent_id, provider, model, status, started
             ) VALUES ('run-sess-1', 1, 'implement', 'sess-dup-same-agent', 'worker-same', 'codex', 'test-model', ?, '2026-12-30T09:59:00Z')",
        )
        .bind(dup_status)
        .execute(&mut raw)
        .await
        .unwrap();
        assert_eq!(
            db.record_expediter_stall_inspection(build_req(StallReqArgs {
                cfg: &cfg,
                run_id: "run-sess-1",
                attempt: 1,
                updated,
                worker: "worker-same",
                session_uuid: "sess-1",
                session_finished: None,
                latest_worker_progress: None,
                now,
            }))
            .await
            .unwrap(),
            ExpediterStallInspectionOutcome::Deferred(
                ExpediterStallInspectionDeferral::WorkerOrSessionMismatch
            )
        );
    }
    sqlx::query("DELETE FROM run_worker_sessions WHERE session_uuid = 'sess-dup-same-agent'")
        .execute(&mut raw)
        .await
        .unwrap();

    // Zero writes during rejections.
    assert_eq!(
        db.list_attempt_events("run-sess-1", Some(1), 50)
            .await
            .unwrap()
            .len(),
        0
    );

    // 3. Valid episode 1 for `sess-1` -> Recorded.
    let ep1_digest = match db
        .record_expediter_stall_inspection(build_req(StallReqArgs {
            cfg: &cfg,
            run_id: "run-sess-1",
            attempt: 1,
            updated,
            worker: "worker-same",
            session_uuid: "sess-1",
            session_finished: None,
            latest_worker_progress: None,
            now,
        }))
        .await
        .unwrap()
    {
        ExpediterStallInspectionOutcome::Recorded {
            seq,
            episode_digest,
            ..
        } => {
            assert_eq!(seq, 1);
            episode_digest
        }
        other => panic!("expected sess-1 Recorded, got {other:?}"),
    };

    // 4. Same-agent session replacement (`sess-1` superseded -> `sess-2` active for the
    //    SAME `worker-same` and SAME `runs.updated`):
    //    - Stale request expecting `sess-1` MUST defer as `StaleEvidence` (cannot reuse
    //      `sess-1`'s `AlreadyRecorded` or stale evidence!).
    //    - Fresh request observing `sess-2` produces a distinct episode identity and records
    //      Episode 2 once `sess-2` passes the stall threshold!
    sqlx::query(
        "UPDATE run_worker_sessions SET status = 'superseded', finished = '2026-12-30T10:01:00Z' WHERE session_uuid = 'sess-1'",
    )
    .execute(&mut raw)
    .await
    .unwrap();
    sqlx::query(
        "UPDATE coding_sessions SET session = 'sess-2' WHERE run_id = 'run-sess-1' AND attempt = 1",
    )
    .execute(&mut raw)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO run_worker_sessions (
            run_id, attempt, role, session_uuid, agent_id, provider, model, status, started
         ) VALUES ('run-sess-1', 1, 'implement', 'sess-2', 'worker-same', 'codex', 'test-model', 'running', '2026-12-30T10:01:00Z')",
    )
    .execute(&mut raw)
    .await
    .unwrap();

    assert_eq!(
        db.record_expediter_stall_inspection(build_req(StallReqArgs {
            cfg: &cfg,
            run_id: "run-sess-1",
            attempt: 1,
            updated,
            worker: "worker-same",
            session_uuid: "sess-1",
            session_finished: None,
            latest_worker_progress: None,
            now,
        }))
        .await
        .unwrap(),
        ExpediterStallInspectionOutcome::Deferred(ExpediterStallInspectionDeferral::StaleEvidence)
    );

    let ep2_digest = match db
        .record_expediter_stall_inspection(build_req(StallReqArgs {
            cfg: &cfg,
            run_id: "run-sess-1",
            attempt: 1,
            updated,
            worker: "worker-same",
            session_uuid: "sess-2",
            session_finished: None,
            latest_worker_progress: None,
            now,
        }))
        .await
        .unwrap()
    {
        ExpediterStallInspectionOutcome::Recorded {
            seq,
            episode_digest,
            summary,
            ..
        } => {
            assert_eq!(seq, 2);
            assert!(summary.contains("session_id=sess-2"));
            episode_digest
        }
        other => panic!("expected sess-2 Recorded, got {other:?}"),
    };
    assert_ne!(ep2_digest, ep1_digest);

    drop(raw);
    drop(db);
    close_writer(writer).await;
}

#[tokio::test]
async fn resumed_session_retained_finished_counts_as_activity_and_invalid_finished_defers() {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("stall_inspect_resumed_finished.sqlite3");
    let (db, writer) = OrderUpWriteDb::open(&db_path, 16, None).await.unwrap();
    let mut raw = open_raw_conn(&db_path).await;

    let updated = "2026-12-30T10:00:00Z";
    let cfg = ExpediterConfig::default(); // stall_threshold_secs = 1800

    seed_coding_run(
        &mut raw,
        &CodingRunFixture {
            run_id: "run-fin-1",
            issue_id: -210,
            identifier: "SYN-210",
            attempt: 1,
            worker_agent_id: "worker-fin-1",
            session_uuid: "sess-fin-1",
            updated_rfc3339: updated,
            started_rfc3339: updated,
            deadline_unix: (unix(updated) + 7_200) as f64,
            summary: "coding",
            pr_url: None,
        },
    )
    .await;

    // 1. Corrupt `finished < started` and future `finished > now_nanos` both defer fail-closed.
    sqlx::query(
        "UPDATE run_worker_sessions SET finished = '2026-12-30T09:59:59.999999999Z' WHERE session_uuid = 'sess-fin-1'",
    )
    .execute(&mut raw)
    .await
    .unwrap();
    assert_eq!(
        db.record_expediter_stall_inspection(build_req(StallReqArgs {
            cfg: &cfg,
            run_id: "run-fin-1",
            attempt: 1,
            updated,
            worker: "worker-fin-1",
            session_uuid: "sess-fin-1",
            session_finished: None,
            latest_worker_progress: None,
            now: "2026-12-30T10:35:00Z",
        }))
        .await
        .unwrap(),
        ExpediterStallInspectionOutcome::Deferred(
            ExpediterStallInspectionDeferral::UnreadableOrFutureEvidence
        )
    );
    sqlx::query(
        "UPDATE run_worker_sessions SET finished = '2026-12-30T10:35:00.000000001Z' WHERE session_uuid = 'sess-fin-1'",
    )
    .execute(&mut raw)
    .await
    .unwrap();
    assert_eq!(
        db.record_expediter_stall_inspection(build_req(StallReqArgs {
            cfg: &cfg,
            run_id: "run-fin-1",
            attempt: 1,
            updated,
            worker: "worker-fin-1",
            session_uuid: "sess-fin-1",
            session_finished: None,
            latest_worker_progress: None,
            now: "2026-12-30T10:35:00Z",
        }))
        .await
        .unwrap(),
        ExpediterStallInspectionOutcome::Deferred(
            ExpediterStallInspectionDeferral::UnreadableOrFutureEvidence
        )
    );

    // Clear `finished` and record Episode 1 at `10:35:00Z`.
    sqlx::query("UPDATE run_worker_sessions SET finished = NULL WHERE session_uuid = 'sess-fin-1'")
        .execute(&mut raw)
        .await
        .unwrap();
    let ep1_digest = match db
        .record_expediter_stall_inspection(build_req(StallReqArgs {
            cfg: &cfg,
            run_id: "run-fin-1",
            attempt: 1,
            updated,
            worker: "worker-fin-1",
            session_uuid: "sess-fin-1",
            session_finished: None,
            latest_worker_progress: None,
            now: "2026-12-30T10:35:00Z",
        }))
        .await
        .unwrap()
    {
        ExpediterStallInspectionOutcome::Recorded {
            seq,
            episode_digest,
            ..
        } => {
            assert_eq!(seq, 1);
            episode_digest
        }
        other => panic!("expected ep1 Recorded, got {other:?}"),
    };

    // 2. Simulate a real `needs_input` -> `running` transition (matching
    //    `paseo_threads::record_worker_session` `COALESCE(excluded.finished, finished)`
    //    retaining `finished = 10:40:00.500Z`, while `runs.updated` & `started` stay `10:00:00Z`).
    let retained_fin = "2026-12-30T10:40:00.500Z";
    sqlx::query(
        "UPDATE run_worker_sessions SET status = 'running', finished = ? WHERE session_uuid = 'sess-fin-1'",
    )
    .bind(retained_fin)
    .execute(&mut raw)
    .await
    .unwrap();

    // 2a. Recent transition (14m59.5s after `10:40:00.500Z`): MUST defer even though
    //     `runs.updated` and `started` are 55m old!
    for expected_fin in [None, Some(retained_fin)] {
        assert_eq!(
            db.record_expediter_stall_inspection(build_req(StallReqArgs {
                cfg: &cfg,
                run_id: "run-fin-1",
                attempt: 1,
                updated,
                worker: "worker-fin-1",
                session_uuid: "sess-fin-1",
                session_finished: expected_fin,
                latest_worker_progress: None,
                now: "2026-12-30T10:55:00Z",
            }))
            .await
            .unwrap(),
            ExpediterStallInspectionOutcome::Deferred(
                ExpediterStallInspectionDeferral::RecentWorkerProgressOrThresholdNotMet
            )
        );
    }

    // 2b. Exact fractional threshold: 1ns BEFORE 30m after `10:40:00.500Z` -> MUST defer!
    assert_eq!(
        db.record_expediter_stall_inspection(build_req(StallReqArgs {
            cfg: &cfg,
            run_id: "run-fin-1",
            attempt: 1,
            updated,
            worker: "worker-fin-1",
            session_uuid: "sess-fin-1",
            session_finished: Some(retained_fin),
            latest_worker_progress: None,
            now: "2026-12-30T11:10:00.499999999Z",
        }))
        .await
        .unwrap(),
        ExpediterStallInspectionOutcome::Deferred(
            ExpediterStallInspectionDeferral::RecentWorkerProgressOrThresholdNotMet
        )
    );

    // 2c. At exact `11:10:00.500000000Z`:
    //     - Stale caller expecting `session_finished = None` (pre-transition) -> `StaleEvidence`!
    assert_eq!(
        db.record_expediter_stall_inspection(build_req(StallReqArgs {
            cfg: &cfg,
            run_id: "run-fin-1",
            attempt: 1,
            updated,
            worker: "worker-fin-1",
            session_uuid: "sess-fin-1",
            session_finished: None,
            latest_worker_progress: None,
            now: "2026-12-30T11:10:00.500000000Z",
        }))
        .await
        .unwrap(),
        ExpediterStallInspectionOutcome::Deferred(ExpediterStallInspectionDeferral::StaleEvidence)
    );

    //     - Fresh caller observing `session_finished = Some(retained_fin)` -> legitimate NEW episode!
    let (ep2_eid, ep2_digest) = match db
        .record_expediter_stall_inspection(build_req(StallReqArgs {
            cfg: &cfg,
            run_id: "run-fin-1",
            attempt: 1,
            updated,
            worker: "worker-fin-1",
            session_uuid: "sess-fin-1",
            session_finished: Some(retained_fin),
            latest_worker_progress: None,
            now: "2026-12-30T11:10:00.500000000Z",
        }))
        .await
        .unwrap()
    {
        ExpediterStallInspectionOutcome::Recorded {
            seq,
            source_event_id,
            episode_digest,
            summary,
        } => {
            assert_eq!(seq, 2);
            assert!(summary.contains("silent=1800s"));
            assert!(summary.contains("session_finished=2026-12-30T10:40:00.5Z"));
            (source_event_id, episode_digest)
        }
        other => panic!("expected ep2 Recorded, got {other:?}"),
    };
    assert_ne!(ep2_digest, ep1_digest);

    // 2d. Later-clock replay at `12:00:00Z` -> `AlreadyRecorded` (validates against stored
    //     event time `11:10:00.5Z`, NOT retry time `12:00:00Z`!).
    assert_eq!(
        db.record_expediter_stall_inspection(build_req(StallReqArgs {
            cfg: &cfg,
            run_id: "run-fin-1",
            attempt: 1,
            updated,
            worker: "worker-fin-1",
            session_uuid: "sess-fin-1",
            session_finished: Some(retained_fin),
            latest_worker_progress: None,
            now: "2026-12-30T12:00:00Z",
        }))
        .await
        .unwrap(),
        ExpediterStallInspectionOutcome::AlreadyRecorded {
            seq: 2,
            source_event_id: ep2_eid,
            episode_digest: ep2_digest,
        }
    );

    drop(raw);
    drop(db);
    close_writer(writer).await;
}

#[tokio::test]
async fn strict_holds_ledgers_questions_exclusions_sessions_and_unreadable_evidence_defer_without_writes(
) {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("stall_inspect_guards.sqlite3");
    let (db, writer) = OrderUpWriteDb::open(&db_path, 16, None).await.unwrap();
    let mut raw = open_raw_conn(&db_path).await;

    let updated = "2026-12-30T10:00:00Z";
    let now = "2026-12-30T10:40:00Z";
    let cfg = ExpediterConfig::default();

    // 0. Request constructor validation rejects Off mode, non-coding stages, bad clocks, and unsafe IDs.
    let mut off_cfg = cfg.clone();
    off_cfg.mode = ExpediterMode::Off;
    assert!(RecordExpediterStallInspectionRequest::try_new_at_nanos(
        RecordExpediterStallInspectionInput {
            config: off_cfg,
            run_id: "run-g".to_owned(),
            expected_attempt: 1,
            expected_stage: "coding".to_owned(),
            expected_updated_nanos: nanos(updated),
            expected_worker_agent_id: "worker-g".to_owned(),
            expected_session_uuid: "sess-g".to_owned(),
            expected_session_finished_nanos: None,
            expected_latest_worker_progress_nanos: None,
            now_unix: unix(now),
        },
        nanos(now),
    )
    .is_err());
    for bad_stage in [
        "queued",
        "preparing",
        "packaging",
        "checking",
        "reviewing",
        "pr_open",
        "needs_you",
        "done",
        " coding ",
    ] {
        assert!(RecordExpediterStallInspectionRequest::try_new_at_nanos(
            RecordExpediterStallInspectionInput {
                config: cfg.clone(),
                run_id: "run-g".to_owned(),
                expected_attempt: 1,
                expected_stage: bad_stage.to_owned(),
                expected_updated_nanos: nanos(updated),
                expected_worker_agent_id: "worker-g".to_owned(),
                expected_session_uuid: "sess-g".to_owned(),
                expected_session_finished_nanos: None,
                expected_latest_worker_progress_nanos: None,
                now_unix: unix(now),
            },
            nanos(now),
        )
        .is_err());
    }
    assert!(RecordExpediterStallInspectionRequest::try_new_at_nanos(
        RecordExpediterStallInspectionInput {
            config: cfg.clone(),
            run_id: "run-g".to_owned(),
            expected_attempt: 1,
            expected_stage: "coding".to_owned(),
            expected_updated_nanos: nanos(updated),
            expected_worker_agent_id: "worker-g".to_owned(),
            expected_session_uuid: " bad session ".to_owned(),
            expected_session_finished_nanos: None,
            expected_latest_worker_progress_nanos: None,
            now_unix: unix(now),
        },
        nanos(now),
    )
    .is_err());
    assert!(RecordExpediterStallInspectionRequest::try_new_at_nanos(
        RecordExpediterStallInspectionInput {
            config: cfg.clone(),
            run_id: "run-g".to_owned(),
            expected_attempt: 1,
            expected_stage: "coding".to_owned(),
            expected_updated_nanos: nanos("2026-12-30T10:40:01Z"),
            expected_worker_agent_id: "worker-g".to_owned(),
            expected_session_uuid: "sess-g".to_owned(),
            expected_session_finished_nanos: None,
            expected_latest_worker_progress_nanos: None,
            now_unix: unix(now),
        },
        nanos(now),
    )
    .is_err());
    assert!(RecordExpediterStallInspectionRequest::try_new_at_nanos(
        RecordExpediterStallInspectionInput {
            config: cfg.clone(),
            run_id: "run-g".to_owned(),
            expected_attempt: 1,
            expected_stage: "coding".to_owned(),
            expected_updated_nanos: nanos(updated),
            expected_worker_agent_id: "worker-g".to_owned(),
            expected_session_uuid: "sess-g".to_owned(),
            expected_session_finished_nanos: Some(nanos("2026-12-30T10:40:01Z")),
            expected_latest_worker_progress_nanos: None,
            now_unix: unix(now),
        },
        nanos(now),
    )
    .is_err());

    let pr_url = "https://github.com/example/demo/pull/42";
    seed_coding_run(
        &mut raw,
        &CodingRunFixture {
            run_id: "run-g",
            issue_id: -205,
            identifier: "SYN-205",
            attempt: 1,
            worker_agent_id: "worker-g",
            session_uuid: "sess-g",
            updated_rfc3339: updated,
            started_rfc3339: updated,
            deadline_unix: (unix(updated) + 3_600) as f64,
            summary: "coding",
            pr_url: Some(pr_url),
        },
    )
    .await;

    let valid_ledger = serde_json::to_string(&ExpediterState::default()).unwrap();
    sqlx::query("INSERT OR REPLACE INTO settings (key, value) VALUES (?, ?)")
        .bind(WORKSTREAM_EXPEDITER_SETTING_KEY)
        .bind(&valid_ledger)
        .execute(&mut raw)
        .await
        .unwrap();

    let req_g = |fin: Option<&str>| {
        build_req(StallReqArgs {
            cfg: &cfg,
            run_id: "run-g",
            attempt: 1,
            updated,
            worker: "worker-g",
            session_uuid: "sess-g",
            session_finished: fin,
            latest_worker_progress: None,
            now,
        })
    };

    // 1. Strict `execution_hold` checks (active, duplicate key, malformed, BLOB).
    for bad_hold in [
        r#"{"enabled":true}"#,
        r#"{"enabled":true,"enabled":false}"#,
        r#"{"enabled":"false"}"#,
        "{",
    ] {
        sqlx::query("INSERT OR REPLACE INTO settings (key, value) VALUES ('execution_hold', ?)")
            .bind(bad_hold)
            .execute(&mut raw)
            .await
            .unwrap();
        assert_eq!(
            db.record_expediter_stall_inspection(req_g(None))
                .await
                .unwrap(),
            ExpediterStallInspectionOutcome::Deferred(
                ExpediterStallInspectionDeferral::ExecutionHoldActive
            )
        );
    }
    sqlx::query(
        "INSERT OR REPLACE INTO settings (key, value) VALUES ('execution_hold', X'deadbeef')",
    )
    .execute(&mut raw)
    .await
    .unwrap();
    assert_eq!(
        db.record_expediter_stall_inspection(req_g(None))
            .await
            .unwrap(),
        ExpediterStallInspectionOutcome::Deferred(
            ExpediterStallInspectionDeferral::ExecutionHoldActive
        )
    );
    sqlx::query(
        "INSERT OR REPLACE INTO settings (key, value) VALUES ('execution_hold', '{\"enabled\":false}')",
    )
    .execute(&mut raw)
    .await
    .unwrap();

    // 2. Strict `workstream_expediter` (corrupt, dup keys, off), `workstream_expediter_launch`,
    //    and `pr_auto_revise_state` ledgers.
    for bad_exp in [
        "{",
        r#"{"config":{"mode":"shadow","mode":"shadow"}}"#,
        r#"{"unknown_field":1}"#,
    ] {
        sqlx::query("INSERT OR REPLACE INTO settings (key, value) VALUES (?, ?)")
            .bind(WORKSTREAM_EXPEDITER_SETTING_KEY)
            .bind(bad_exp)
            .execute(&mut raw)
            .await
            .unwrap();
        assert_eq!(
            db.record_expediter_stall_inspection(req_g(None))
                .await
                .unwrap(),
            ExpediterStallInspectionOutcome::Deferred(
                ExpediterStallInspectionDeferral::LedgerUnreadable
            )
        );
    }
    let mut off_state = ExpediterState::default();
    off_state.config.mode = ExpediterMode::Off;
    sqlx::query("INSERT OR REPLACE INTO settings (key, value) VALUES (?, ?)")
        .bind(WORKSTREAM_EXPEDITER_SETTING_KEY)
        .bind(serde_json::to_string(&off_state).unwrap())
        .execute(&mut raw)
        .await
        .unwrap();
    assert_eq!(
        db.record_expediter_stall_inspection(req_g(None))
            .await
            .unwrap(),
        ExpediterStallInspectionOutcome::Deferred(ExpediterStallInspectionDeferral::ExpediterOff)
    );
    sqlx::query("INSERT OR REPLACE INTO settings (key, value) VALUES (?, ?)")
        .bind(WORKSTREAM_EXPEDITER_SETTING_KEY)
        .bind(&valid_ledger)
        .execute(&mut raw)
        .await
        .unwrap();

    sqlx::query("INSERT OR REPLACE INTO settings (key, value) VALUES ('workstream_expediter_launch', '{\"pending\":\"a\",\"pending\":\"b\"}')")
        .execute(&mut raw)
        .await
        .unwrap();
    assert_eq!(
        db.record_expediter_stall_inspection(req_g(None))
            .await
            .unwrap(),
        ExpediterStallInspectionOutcome::Deferred(
            ExpediterStallInspectionDeferral::LedgerUnreadable
        )
    );
    sqlx::query("DELETE FROM settings WHERE key = 'workstream_expediter_launch'")
        .execute(&mut raw)
        .await
        .unwrap();

    for bad_ar in ["{", r#"{"prs":{},"prs":{}}"#, r#"{"prs":"bad"}"#] {
        sqlx::query("INSERT OR REPLACE INTO settings (key, value) VALUES (?, ?)")
            .bind(PR_AUTO_REVISE_SETTING_KEY)
            .bind(bad_ar)
            .execute(&mut raw)
            .await
            .unwrap();
        assert_eq!(
            db.record_expediter_stall_inspection(req_g(None))
                .await
                .unwrap(),
            ExpediterStallInspectionOutcome::Deferred(
                ExpediterStallInspectionDeferral::LedgerUnreadable
            )
        );
    }
    sqlx::query("INSERT OR REPLACE INTO settings (key, value) VALUES (?, X'cafe')")
        .bind(PR_AUTO_REVISE_SETTING_KEY)
        .execute(&mut raw)
        .await
        .unwrap();
    assert_eq!(
        db.record_expediter_stall_inspection(req_g(None))
            .await
            .unwrap(),
        ExpediterStallInspectionOutcome::Deferred(
            ExpediterStallInspectionDeferral::LedgerUnreadable
        )
    );
    sqlx::query("DELETE FROM settings WHERE key = ?")
        .bind(PR_AUTO_REVISE_SETTING_KEY)
        .execute(&mut raw)
        .await
        .unwrap();

    // 3. Cancellation, unknown write outcome, stage/attempt drift.
    sqlx::query("UPDATE runs SET cancel = 1 WHERE id = 'run-g'")
        .execute(&mut raw)
        .await
        .unwrap();
    assert_eq!(
        db.record_expediter_stall_inspection(req_g(None))
            .await
            .unwrap(),
        ExpediterStallInspectionOutcome::Deferred(
            ExpediterStallInspectionDeferral::RunCancelledOrMissing
        )
    );
    sqlx::query("UPDATE runs SET cancel = 0, summary = 'write outcome unknown during push' WHERE id = 'run-g'")
        .execute(&mut raw)
        .await
        .unwrap();
    assert_eq!(
        db.record_expediter_stall_inspection(req_g(None))
            .await
            .unwrap(),
        ExpediterStallInspectionOutcome::Deferred(
            ExpediterStallInspectionDeferral::UnknownWriteOutcome
        )
    );
    sqlx::query("UPDATE runs SET summary = 'coding', stage = 'packaging' WHERE id = 'run-g'")
        .execute(&mut raw)
        .await
        .unwrap();
    assert_eq!(
        db.record_expediter_stall_inspection(req_g(None))
            .await
            .unwrap(),
        ExpediterStallInspectionOutcome::Deferred(ExpediterStallInspectionDeferral::StaleEvidence)
    );
    sqlx::query("UPDATE runs SET stage = 'coding', attempt = 2 WHERE id = 'run-g'")
        .execute(&mut raw)
        .await
        .unwrap();
    assert_eq!(
        db.record_expediter_stall_inspection(req_g(None))
            .await
            .unwrap(),
        ExpediterStallInspectionOutcome::Deferred(ExpediterStallInspectionDeferral::StaleEvidence)
    );
    sqlx::query("UPDATE runs SET attempt = 1 WHERE id = 'run-g'")
        .execute(&mut raw)
        .await
        .unwrap();

    // 4. Active `land_queue` & active `pr-revise` exclusions (and corrupt `land_queue` rows).
    sqlx::query(
        "INSERT INTO land_queue (
            repository, target_id, pr_number, pr_url, branch, base_branch, queued_head,
            run_id, state, queued_at, updated_at
         ) VALUES ('example/demo', 'demo', 42, ?, 'fix/demo', 'main', 'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa', 'run-g', 'verifying', ?, ?)",
    )
    .bind(pr_url)
    .bind(updated)
    .bind(updated)
    .execute(&mut raw)
    .await
    .unwrap();
    assert_eq!(
        db.record_expediter_stall_inspection(req_g(None))
            .await
            .unwrap(),
        ExpediterStallInspectionOutcome::Deferred(
            ExpediterStallInspectionDeferral::ExcludedByQueueOrRevision
        )
    );
    sqlx::query("UPDATE land_queue SET run_id = NULL WHERE pr_number = 42")
        .execute(&mut raw)
        .await
        .unwrap();
    assert_eq!(
        db.record_expediter_stall_inspection(req_g(None))
            .await
            .unwrap(),
        ExpediterStallInspectionOutcome::Deferred(
            ExpediterStallInspectionDeferral::ExcludedByQueueOrRevision
        )
    );
    for bad_lq_sql in [
        "UPDATE land_queue SET run_id = 'run-g', state = 'bogus_state' WHERE pr_number = 42",
        "UPDATE land_queue SET state = 'VERIFYING' WHERE pr_number = 42",
        "UPDATE land_queue SET state = X'dead' WHERE pr_number = 42",
        "UPDATE land_queue SET state = 'verifying', run_id = X'beef' WHERE pr_number = 42",
    ] {
        sqlx::query(bad_lq_sql).execute(&mut raw).await.unwrap();
        assert_eq!(
            db.record_expediter_stall_inspection(req_g(None))
                .await
                .unwrap(),
            ExpediterStallInspectionOutcome::Deferred(
                ExpediterStallInspectionDeferral::UnreadableOrFutureEvidence
            )
        );
    }
    sqlx::query("UPDATE land_queue SET run_id = 'run-g', state = 'dequeued' WHERE pr_number = 42")
        .execute(&mut raw)
        .await
        .unwrap();

    // Active `pr-revise` run targeting `pr_url` excludes `run-g`, and malformed `pr-revise` defers.
    let revise_spec = serde_json::json!({
        "inputs": {
            "kind": "pr-revise",
            "pr_number": 42,
            "pr_url": pr_url,
            "head_branch": "order-up/demo-42",
        }
    })
    .to_string();
    sqlx::query(
        "INSERT INTO runs (
            id, issue_id, identifier, title, instructions, fingerprint,
            stage, attempt, created, updated, target_id, task_spec
         ) VALUES ('run-revise-active', -206, 'SYN-206', 'Revise', 'Revise PR', 'fp-rev',
                   'coding', 1, ?, ?, 'demo', ?)",
    )
    .bind(updated)
    .bind(updated)
    .bind(&revise_spec)
    .execute(&mut raw)
    .await
    .unwrap();
    assert_eq!(
        db.record_expediter_stall_inspection(req_g(None))
            .await
            .unwrap(),
        ExpediterStallInspectionOutcome::Deferred(
            ExpediterStallInspectionDeferral::ExcludedByQueueOrRevision
        )
    );
    let malformed_revise_spec = serde_json::json!({
        "inputs": {
            "kind": "pr-revise",
            "pr_number": 42,
            "pr_url": pr_url,
        }
    })
    .to_string();
    sqlx::query("UPDATE runs SET task_spec = ? WHERE id = 'run-revise-active'")
        .bind(&malformed_revise_spec)
        .execute(&mut raw)
        .await
        .unwrap();
    assert_eq!(
        db.record_expediter_stall_inspection(req_g(None))
            .await
            .unwrap(),
        ExpediterStallInspectionOutcome::Deferred(
            ExpediterStallInspectionDeferral::UnreadableOrFutureEvidence
        )
    );
    sqlx::query("UPDATE runs SET task_spec = ?, stage = 'done' WHERE id = 'run-revise-active'")
        .bind(&revise_spec)
        .execute(&mut raw)
        .await
        .unwrap();

    // 5. Pending questions (actionable, mismatched worker, malformed status, answered control).
    sqlx::query(
        "INSERT INTO run_questions (
            question_id, run_id, attempt, worker_agent_id, prompt, status, created, updated
         ) VALUES ('q-1', 'run-g', 1, 'worker-g', 'Need clarification', 'pending', ?, ?)",
    )
    .bind(updated)
    .bind(updated)
    .execute(&mut raw)
    .await
    .unwrap();
    assert_eq!(
        db.record_expediter_stall_inspection(req_g(None))
            .await
            .unwrap(),
        ExpediterStallInspectionOutcome::Deferred(
            ExpediterStallInspectionDeferral::PendingQuestionBlocks
        )
    );
    sqlx::query(
        "UPDATE run_questions SET worker_agent_id = 'worker-other' WHERE question_id = 'q-1'",
    )
    .execute(&mut raw)
    .await
    .unwrap();
    assert_eq!(
        db.record_expediter_stall_inspection(req_g(None))
            .await
            .unwrap(),
        ExpediterStallInspectionOutcome::Deferred(
            ExpediterStallInspectionDeferral::PendingQuestionBlocks
        )
    );
    sqlx::query("UPDATE run_questions SET status = 'PENDING' WHERE question_id = 'q-1'")
        .execute(&mut raw)
        .await
        .unwrap();
    assert_eq!(
        db.record_expediter_stall_inspection(req_g(None))
            .await
            .unwrap(),
        ExpediterStallInspectionOutcome::Deferred(
            ExpediterStallInspectionDeferral::UnreadableOrFutureEvidence
        )
    );
    sqlx::query("UPDATE run_questions SET status = 'answered' WHERE question_id = 'q-1'")
        .execute(&mut raw)
        .await
        .unwrap();

    // 6. Matched worker/session guards + lexical-inversion ordering on `run_worker_sessions.started`
    //    + fresh session started time + malformed status/role/timestamp.
    sqlx::query(
        "UPDATE coding_sessions SET agent_id = 'worker-other' WHERE run_id = 'run-g' AND attempt = 1",
    )
    .execute(&mut raw)
    .await
    .unwrap();
    assert_eq!(
        db.record_expediter_stall_inspection(req_g(None))
            .await
            .unwrap(),
        ExpediterStallInspectionOutcome::Deferred(
            ExpediterStallInspectionDeferral::WorkerOrSessionMismatch
        )
    );
    sqlx::query(
        "UPDATE coding_sessions SET agent_id = 'worker-g' WHERE run_id = 'run-g' AND attempt = 1",
    )
    .execute(&mut raw)
    .await
    .unwrap();

    // Lexical-inversion on `run_worker_sessions.started`: `sess-g` is at `10:00:00Z` (running, worker-g),
    // newer `sess-g-failed` is at `10:00:00.100Z` (failed, worker-other). Lexically `.100Z < Z`.
    sqlx::query(
        "INSERT INTO run_worker_sessions (
            run_id, attempt, role, session_uuid, agent_id, provider, model, status, started
         ) VALUES ('run-g', 1, 'implement', 'sess-g-failed', 'worker-other', 'codex', 'test-model', 'failed', '2026-12-30T10:00:00.100Z')",
    )
    .execute(&mut raw)
    .await
    .unwrap();
    assert_eq!(
        db.record_expediter_stall_inspection(req_g(None))
            .await
            .unwrap(),
        ExpediterStallInspectionOutcome::Deferred(
            ExpediterStallInspectionDeferral::WorkerOrSessionMismatch
        )
    );
    sqlx::query("DELETE FROM run_worker_sessions WHERE session_uuid = 'sess-g-failed'")
        .execute(&mut raw)
        .await
        .unwrap();

    sqlx::query(
        "UPDATE run_worker_sessions SET status = 'needs_input' WHERE session_uuid = 'sess-g'",
    )
    .execute(&mut raw)
    .await
    .unwrap();
    assert_eq!(
        db.record_expediter_stall_inspection(req_g(None))
            .await
            .unwrap(),
        ExpediterStallInspectionOutcome::Deferred(
            ExpediterStallInspectionDeferral::WorkerOrSessionMismatch
        )
    );

    sqlx::query("UPDATE run_worker_sessions SET status = 'RUNNING' WHERE session_uuid = 'sess-g'")
        .execute(&mut raw)
        .await
        .unwrap();
    assert_eq!(
        db.record_expediter_stall_inspection(req_g(None))
            .await
            .unwrap(),
        ExpediterStallInspectionOutcome::Deferred(
            ExpediterStallInspectionDeferral::UnreadableOrFutureEvidence
        )
    );

    sqlx::query("UPDATE run_worker_sessions SET status = 'running', started = '2026-12-30T10:25:00Z' WHERE session_uuid = 'sess-g'")
        .execute(&mut raw)
        .await
        .unwrap();
    assert_eq!(
        db.record_expediter_stall_inspection(req_g(None))
            .await
            .unwrap(),
        ExpediterStallInspectionOutcome::Deferred(
            ExpediterStallInspectionDeferral::RecentWorkerProgressOrThresholdNotMet
        )
    );

    let resumed_fin = "2026-12-30T10:05:00Z";
    sqlx::query(
        "UPDATE run_worker_sessions SET started = ?, finished = ? WHERE session_uuid = 'sess-g'",
    )
    .bind(updated)
    .bind(resumed_fin)
    .execute(&mut raw)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO attempt_events (
            run_id, attempt, seq, ts, source, kind, summary, source_event_id
         ) VALUES ('run-g', 1, 1, '2026-12-30 10:01:00', 'paseo_tool', 'tool_call', 'bad ts', 'bad-ts-1')",
    )
    .execute(&mut raw)
    .await
    .unwrap();
    assert_eq!(
        db.record_expediter_stall_inspection(req_g(Some(resumed_fin)))
            .await
            .unwrap(),
        ExpediterStallInspectionOutcome::Deferred(
            ExpediterStallInspectionDeferral::UnreadableOrFutureEvidence
        )
    );
    sqlx::query(
        "UPDATE attempt_events SET ts = '2026-12-30T10:45:00Z' WHERE source_event_id = 'bad-ts-1'",
    )
    .execute(&mut raw)
    .await
    .unwrap();
    assert_eq!(
        db.record_expediter_stall_inspection(req_g(Some(resumed_fin)))
            .await
            .unwrap(),
        ExpediterStallInspectionOutcome::Deferred(
            ExpediterStallInspectionDeferral::UnreadableOrFutureEvidence
        )
    );
    sqlx::query("DELETE FROM attempt_events WHERE source_event_id = 'bad-ts-1'")
        .execute(&mut raw)
        .await
        .unwrap();

    // Verify ZERO rows written and ZERO ledger mutation across ALL rejections above.
    assert_eq!(
        db.list_attempt_events("run-g", Some(1), 50)
            .await
            .unwrap()
            .len(),
        0
    );
    let ledger_unchanged: String = sqlx::query_scalar("SELECT value FROM settings WHERE key = ?")
        .bind(WORKSTREAM_EXPEDITER_SETTING_KEY)
        .fetch_one(&mut raw)
        .await
        .unwrap();
    assert_eq!(ledger_unchanged, valid_ledger);

    // 7. BLOB `runs.summary`, future `runs.updated`, tied `started`, concurrent active worker,
    //    then valid control with resumed `finished`, non-UTC `+01:00` `runs.updated`, and
    //    recent controller bookkeeping note.
    sqlx::query("UPDATE runs SET summary = X'deadbeef' WHERE id = 'run-g'")
        .execute(&mut raw)
        .await
        .unwrap();
    assert_eq!(
        db.record_expediter_stall_inspection(req_g(Some(resumed_fin)))
            .await
            .unwrap(),
        ExpediterStallInspectionOutcome::Deferred(
            ExpediterStallInspectionDeferral::UnreadableOrFutureEvidence
        )
    );
    sqlx::query(
        "UPDATE runs SET summary = 'coding', updated = '2026-12-30T10:45:00Z' WHERE id = 'run-g'",
    )
    .execute(&mut raw)
    .await
    .unwrap();
    assert_eq!(
        db.record_expediter_stall_inspection(req_g(Some(resumed_fin)))
            .await
            .unwrap(),
        ExpediterStallInspectionOutcome::Deferred(
            ExpediterStallInspectionDeferral::UnreadableOrFutureEvidence
        )
    );
    sqlx::query("UPDATE runs SET updated = '2026-12-30T11:00:00+01:00' WHERE id = 'run-g'")
        .execute(&mut raw)
        .await
        .unwrap();

    sqlx::query(
        "INSERT INTO run_worker_sessions (
            run_id, attempt, role, session_uuid, agent_id, provider, model, status, started
         ) VALUES ('run-g', 1, 'implement', 'sess-g-tie', 'worker-g', 'codex', 'test-model', 'starting', '2026-12-30T10:00:00.000Z')",
    )
    .execute(&mut raw)
    .await
    .unwrap();
    assert_eq!(
        db.record_expediter_stall_inspection(req_g(Some(resumed_fin)))
            .await
            .unwrap(),
        ExpediterStallInspectionOutcome::Deferred(
            ExpediterStallInspectionDeferral::WorkerOrSessionMismatch
        )
    );
    sqlx::query("DELETE FROM run_worker_sessions WHERE session_uuid = 'sess-g-tie'")
        .execute(&mut raw)
        .await
        .unwrap();

    sqlx::query(
        "INSERT INTO run_worker_sessions (
            run_id, attempt, role, session_uuid, agent_id, provider, model, status, started
         ) VALUES ('run-g', 1, 'implement', 'sess-g-other-active', 'worker-other', 'codex', 'test-model', 'running', '2026-12-30T09:59:00Z')",
    )
    .execute(&mut raw)
    .await
    .unwrap();
    assert_eq!(
        db.record_expediter_stall_inspection(req_g(Some(resumed_fin)))
            .await
            .unwrap(),
        ExpediterStallInspectionOutcome::Deferred(
            ExpediterStallInspectionDeferral::WorkerOrSessionMismatch
        )
    );
    sqlx::query("DELETE FROM run_worker_sessions WHERE session_uuid = 'sess-g-other-active'")
        .execute(&mut raw)
        .await
        .unwrap();

    db.append_attempt_events(
        "run-g".to_owned(),
        1,
        vec![RecordAttemptEventRequest {
            ts: Some("2026-12-30T10:35:00Z".to_owned()),
            source: "controller".to_owned(),
            kind: "note".to_owned(),
            tool_name: Some("loop_guard".to_owned()),
            target: Some("bash".to_owned()),
            status: Some("observed".to_owned()),
            summary: "controller bookkeeping note".to_owned(),
            digest: Some("err:bash:0123456789abcdef".to_owned()),
            source_event_id: "loop_guard:1:observed:ctrl".to_owned(),
        }],
    )
    .await
    .unwrap();

    assert!(matches!(
        db.record_expediter_stall_inspection(req_g(Some(resumed_fin)))
            .await
            .unwrap(),
        ExpediterStallInspectionOutcome::Recorded { seq: 2, .. }
    ));

    drop(raw);
    drop(db);
    close_writer(writer).await;
}

#[tokio::test]
async fn distinguishes_duplicate_from_missing_table_and_corrupt_or_conflicting_event() {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("stall_inspect_conflicts.sqlite3");
    let (db, writer) = OrderUpWriteDb::open(&db_path, 16, None).await.unwrap();
    let mut raw = open_raw_conn(&db_path).await;

    let updated = "2026-12-30T10:00:00Z";
    let now = "2026-12-30T10:40:00Z";
    let cfg = ExpediterConfig::default();
    let deadline = (unix(updated) + 3_600) as f64;

    seed_coding_run(
        &mut raw,
        &CodingRunFixture {
            run_id: "run-conf",
            issue_id: -207,
            identifier: "SYN-207",
            attempt: 1,
            worker_agent_id: "worker-conf",
            session_uuid: "sess-conf",
            updated_rfc3339: updated,
            started_rfc3339: updated,
            deadline_unix: deadline,
            summary: "coding",
            pr_url: None,
        },
    )
    .await;

    let valid_ledger = serde_json::to_string(&ExpediterState::default()).unwrap();
    sqlx::query("INSERT OR REPLACE INTO settings (key, value) VALUES (?, ?)")
        .bind(WORKSTREAM_EXPEDITER_SETTING_KEY)
        .bind(&valid_ledger)
        .execute(&mut raw)
        .await
        .unwrap();

    let expected_digest = expediter_stall_episode_digest(
        "run-conf",
        1,
        "coding",
        nanos(updated),
        "worker-conf",
        "sess-conf",
        None,
        None,
    );
    let expected_eid = expediter_stall_source_event_id(&expected_digest);

    let req_conf = |at: &str| {
        build_req(StallReqArgs {
            cfg: &cfg,
            run_id: "run-conf",
            attempt: 1,
            updated,
            worker: "worker-conf",
            session_uuid: "sess-conf",
            session_finished: None,
            latest_worker_progress: None,
            now: at,
        })
    };

    // 1. Conflicting `controller/note` row occupying the exact `source_event_id`
    //    with mismatched digest / tool_name -> `ConflictingEvent` (NOT `AlreadyRecorded`).
    sqlx::query(
        "INSERT INTO attempt_events (
            run_id, attempt, seq, ts, source, kind, tool_name, target, status, summary, digest, source_event_id
         ) VALUES ('run-conf', 1, 7, ?, 'controller', 'note', 'other_tool', 'coding', 'inspected', 'unrelated note', 'wrong-digest', ?)",
    )
    .bind(now)
    .bind(&expected_eid)
    .execute(&mut raw)
    .await
    .unwrap();
    assert_eq!(
        db.record_expediter_stall_inspection(req_conf(now))
            .await
            .unwrap(),
        ExpediterStallInspectionOutcome::ConflictingEvent {
            seq: 7,
            source_event_id: expected_eid.clone(),
        }
    );

    // 2. Conflicting non-controller `paseo_tool` row on exact `source_event_id` -> `ConflictingEvent`.
    sqlx::query(
        "UPDATE attempt_events SET source = 'paseo_tool', kind = 'tool_call', tool_name = 'bash' WHERE source_event_id = ?",
    )
    .bind(&expected_eid)
    .execute(&mut raw)
    .await
    .unwrap();
    assert_eq!(
        db.record_expediter_stall_inspection(req_conf(now))
            .await
            .unwrap(),
        ExpediterStallInspectionOutcome::ConflictingEvent {
            seq: 7,
            source_event_id: expected_eid.clone(),
        }
    );

    // 3. Remove conflict -> clean `Recorded` at `10:40:00Z`, then genuine replay at
    //    `10:40:00Z`, `10:55:00Z`, and `11:45:00Z` -> `AlreadyRecorded` (verifying
    //    factual silence is recomputed from stored `10:40:00Z`, never retry time!).
    sqlx::query("DELETE FROM attempt_events WHERE run_id = 'run-conf'")
        .execute(&mut raw)
        .await
        .unwrap();
    let original_summary = match db
        .record_expediter_stall_inspection(req_conf(now))
        .await
        .unwrap()
    {
        ExpediterStallInspectionOutcome::Recorded {
            seq: 1, summary, ..
        } => summary,
        other => panic!("expected clean Recorded seq=1, got {other:?}"),
    };
    assert!(original_summary.contains("silent=2400s"));

    for replay_now in [now, "2026-12-30T10:55:00Z", "2026-12-30T11:45:00Z"] {
        assert_eq!(
            db.record_expediter_stall_inspection(req_conf(replay_now))
                .await
                .unwrap(),
            ExpediterStallInspectionOutcome::AlreadyRecorded {
                seq: 1,
                source_event_id: expected_eid.clone(),
                episode_digest: expected_digest.clone(),
            }
        );
    }

    // 4. Matching-prefix CORRUPT notes occupying exact `source_event_id` & `digest`
    //    MUST return `ConflictingEvent` (NOT `AlreadyRecorded`) with zero state changes:
    //    - corrupt suffix leaking arbitrary text
    //    - tampered `silent=` value
    //    - oversized matching-prefix note (> MAX_EXPEDITER_STALL_NOTE_CHARS)
    //    - premature stored `ts` (before stall threshold)
    let summary_before_corrupt = db
        .read_handle()
        .expediter_summary_with_hold(unix("2026-12-30T11:45:00Z"))
        .await
        .unwrap();
    let oversized = format!(
        "{original_summary} {}",
        "x".repeat(MAX_EXPEDITER_STALL_NOTE_CHARS + 50)
    );
    let tampered_silent = original_summary.replace("silent=2400s", "silent=9999s");
    for corrupt_summary in [
        format!("{EXPEDITER_STALL_INSPECT_SUMMARY_PREFIX} CORRUPT_SUFFIX raw worker leak"),
        tampered_silent,
        oversized,
    ] {
        sqlx::query("UPDATE attempt_events SET summary = ? WHERE source_event_id = ?")
            .bind(&corrupt_summary)
            .bind(&expected_eid)
            .execute(&mut raw)
            .await
            .unwrap();
        assert_eq!(
            db.record_expediter_stall_inspection(req_conf("2026-12-30T11:45:00Z"))
                .await
                .unwrap(),
            ExpediterStallInspectionOutcome::ConflictingEvent {
                seq: 1,
                source_event_id: expected_eid.clone(),
            }
        );
        // Existing row untouched and zero additional rows inserted.
        let evs = db
            .list_attempt_events("run-conf", Some(1), 50)
            .await
            .unwrap();
        assert_eq!(evs.len(), 1);
        assert_eq!(evs[0].summary, corrupt_summary);
    }

    // Premature stored `ts` (only 10m after `runs.updated`) -> `ConflictingEvent`.
    sqlx::query("UPDATE attempt_events SET ts = '2026-12-30T10:10:00Z', summary = ? WHERE source_event_id = ?")
        .bind(&original_summary)
        .bind(&expected_eid)
        .execute(&mut raw)
        .await
        .unwrap();
    assert_eq!(
        db.record_expediter_stall_inspection(req_conf("2026-12-30T11:45:00Z"))
            .await
            .unwrap(),
        ExpediterStallInspectionOutcome::ConflictingEvent {
            seq: 1,
            source_event_id: expected_eid.clone(),
        }
    );

    // 5. Pre-0013 DB without `attempt_events` table -> explicitly `Deferred(TableUnavailable)`
    //    (distinct from `AlreadyRecorded` and `ConflictingEvent`).
    raw.execute("DROP TABLE attempt_events").await.unwrap();
    assert_eq!(
        db.record_expediter_stall_inspection(req_conf(now))
            .await
            .unwrap(),
        ExpediterStallInspectionOutcome::Deferred(
            ExpediterStallInspectionDeferral::TableUnavailable
        )
    );

    // Verify ZERO state changes across all refusals (ledger, deadline, outbox, summary).
    let ledger_after: String = sqlx::query_scalar("SELECT value FROM settings WHERE key = ?")
        .bind(WORKSTREAM_EXPEDITER_SETTING_KEY)
        .fetch_one(&mut raw)
        .await
        .unwrap();
    assert_eq!(ledger_after, valid_ledger);
    let deadline_after: f64 = sqlx::query_scalar(
        "SELECT deadline FROM coding_sessions WHERE run_id = 'run-conf' AND attempt = 1",
    )
    .fetch_one(&mut raw)
    .await
    .unwrap();
    assert!((deadline_after - deadline).abs() < f64::EPSILON);
    let outbox_cnt: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM outbox")
        .fetch_one(&mut raw)
        .await
        .unwrap();
    assert_eq!(outbox_cnt, 0);
    assert_eq!(
        db.read_handle()
            .expediter_summary_with_hold(unix("2026-12-30T11:45:00Z"))
            .await
            .unwrap(),
        summary_before_corrupt
    );

    drop(raw);
    drop(db);
    close_writer(writer).await;
}

#[tokio::test]
async fn missing_land_queue_run_questions_or_worker_sessions_table_defers_fail_closed() {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("stall_inspect_missing_tables.sqlite3");
    let (db, writer) = OrderUpWriteDb::open(&db_path, 16, None).await.unwrap();
    let mut raw = open_raw_conn(&db_path).await;

    let updated = "2026-12-30T10:00:00Z";
    let now = "2026-12-30T10:40:00Z";
    let cfg = ExpediterConfig::default();

    seed_coding_run(
        &mut raw,
        &CodingRunFixture {
            run_id: "run-missing",
            issue_id: -208,
            identifier: "SYN-208",
            attempt: 1,
            worker_agent_id: "worker-missing",
            session_uuid: "sess-missing",
            updated_rfc3339: updated,
            started_rfc3339: updated,
            deadline_unix: (unix(updated) + 3_600) as f64,
            summary: "coding",
            pr_url: None,
        },
    )
    .await;

    let valid_ledger = serde_json::to_string(&ExpediterState::default()).unwrap();
    sqlx::query("INSERT OR REPLACE INTO settings (key, value) VALUES (?, ?)")
        .bind(WORKSTREAM_EXPEDITER_SETTING_KEY)
        .bind(&valid_ledger)
        .execute(&mut raw)
        .await
        .unwrap();

    let req_missing = || {
        build_req(StallReqArgs {
            cfg: &cfg,
            run_id: "run-missing",
            attempt: 1,
            updated,
            worker: "worker-missing",
            session_uuid: "sess-missing",
            session_finished: None,
            latest_worker_progress: None,
            now,
        })
    };

    // 1. Missing `land_queue` table MUST defer fail-closed with zero writes!
    raw.execute("DROP TABLE land_queue").await.unwrap();
    assert_eq!(
        db.record_expediter_stall_inspection(req_missing())
            .await
            .unwrap(),
        ExpediterStallInspectionOutcome::Deferred(
            ExpediterStallInspectionDeferral::UnreadableOrFutureEvidence
        )
    );
    assert_eq!(
        db.list_attempt_events("run-missing", Some(1), 50)
            .await
            .unwrap()
            .len(),
        0
    );

    // 2. Incomplete `land_queue` schema (missing required columns) also defers fail-closed.
    raw.execute("CREATE TABLE land_queue (id INTEGER PRIMARY KEY)")
        .await
        .unwrap();
    assert_eq!(
        db.record_expediter_stall_inspection(req_missing())
            .await
            .unwrap(),
        ExpediterStallInspectionOutcome::Deferred(
            ExpediterStallInspectionDeferral::UnreadableOrFutureEvidence
        )
    );
    assert_eq!(
        db.list_attempt_events("run-missing", Some(1), 50)
            .await
            .unwrap()
            .len(),
        0
    );

    // 2b. `land_queue` schema missing `repository`/`pr_number` (active identity
    //     columns) must ALSO defer fail-closed with zero writes.
    raw.execute("DROP TABLE land_queue").await.unwrap();
    raw.execute(
        "CREATE TABLE land_queue (
            id INTEGER PRIMARY KEY,
            pr_url TEXT NOT NULL,
            run_id TEXT,
            state TEXT NOT NULL
         )",
    )
    .await
    .unwrap();
    assert_eq!(
        db.record_expediter_stall_inspection(req_missing())
            .await
            .unwrap(),
        ExpediterStallInspectionOutcome::Deferred(
            ExpediterStallInspectionDeferral::UnreadableOrFutureEvidence
        )
    );
    assert_eq!(
        db.list_attempt_events("run-missing", Some(1), 50)
            .await
            .unwrap()
            .len(),
        0
    );

    // Restore valid minimal `land_queue` schema (including `repository` and `pr_number`)
    // to isolate `run_questions` and `run_worker_sessions`.
    raw.execute("DROP TABLE land_queue").await.unwrap();
    raw.execute(
        "CREATE TABLE land_queue (
            id INTEGER PRIMARY KEY,
            repository TEXT NOT NULL,
            pr_number INTEGER NOT NULL,
            pr_url TEXT NOT NULL,
            run_id TEXT,
            state TEXT NOT NULL
         )",
    )
    .await
    .unwrap();

    // 3. Missing `run_questions` table must fail closed.
    raw.execute("DROP TABLE run_questions").await.unwrap();
    assert_eq!(
        db.record_expediter_stall_inspection(req_missing())
            .await
            .unwrap(),
        ExpediterStallInspectionOutcome::Deferred(
            ExpediterStallInspectionDeferral::UnreadableOrFutureEvidence
        )
    );
    assert_eq!(
        db.list_attempt_events("run-missing", Some(1), 50)
            .await
            .unwrap()
            .len(),
        0
    );

    // 4. Missing `run_worker_sessions` table must also fail closed.
    raw.execute("DROP TABLE run_worker_sessions").await.unwrap();
    assert_eq!(
        db.record_expediter_stall_inspection(req_missing())
            .await
            .unwrap(),
        ExpediterStallInspectionOutcome::Deferred(
            ExpediterStallInspectionDeferral::UnreadableOrFutureEvidence
        )
    );
    assert_eq!(
        db.list_attempt_events("run-missing", Some(1), 50)
            .await
            .unwrap()
            .len(),
        0
    );

    let ledger_after: String = sqlx::query_scalar("SELECT value FROM settings WHERE key = ?")
        .bind(WORKSTREAM_EXPEDITER_SETTING_KEY)
        .fetch_one(&mut raw)
        .await
        .unwrap();
    assert_eq!(ledger_after, valid_ledger);

    drop(raw);
    drop(db);
    close_writer(writer).await;
}

#[tokio::test]
async fn land_queue_active_identity_case_consistency_and_unrelated_controls() {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("stall_inspect_land_queue_identity.sqlite3");
    let (db, writer) = OrderUpWriteDb::open(&db_path, 16, None).await.unwrap();
    let mut raw = open_raw_conn(&db_path).await;

    const UPDATED: &str = "2026-12-30T10:00:00Z";
    const NOW: &str = "2026-12-30T10:40:00Z";
    let updated = UPDATED;
    let now = NOW;
    let deadline = (unix(updated) + 3_600) as f64;
    let cfg = ExpediterConfig::default();
    let run_pr_url = "https://github.com/Example/Demo/pull/42";

    seed_coding_run(
        &mut raw,
        &CodingRunFixture {
            run_id: "run-lq",
            issue_id: -209,
            identifier: "SYN-209",
            attempt: 1,
            worker_agent_id: "worker-lq",
            session_uuid: "sess-lq",
            updated_rfc3339: updated,
            started_rfc3339: updated,
            deadline_unix: deadline,
            summary: "coding",
            pr_url: Some(run_pr_url),
        },
    )
    .await;
    // Second run with `pr_url = NULL` to verify direct `run_id` exclusion independently.
    seed_coding_run(
        &mut raw,
        &CodingRunFixture {
            run_id: "run-lq-direct",
            issue_id: -210,
            identifier: "SYN-210",
            attempt: 1,
            worker_agent_id: "worker-lq-direct",
            session_uuid: "sess-lq-direct",
            updated_rfc3339: updated,
            started_rfc3339: updated,
            deadline_unix: deadline,
            summary: "coding",
            pr_url: None,
        },
    )
    .await;
    // Third run is a `pr-revise` task (`runs.pr_url = NULL`) targeting `Example/Demo#42`.
    seed_coding_run(
        &mut raw,
        &CodingRunFixture {
            run_id: "run-lq-revise",
            issue_id: -211,
            identifier: "SYN-211",
            attempt: 1,
            worker_agent_id: "worker-lq-revise",
            session_uuid: "sess-lq-revise",
            updated_rfc3339: updated,
            started_rfc3339: updated,
            deadline_unix: deadline,
            summary: "coding",
            pr_url: None,
        },
    )
    .await;
    let self_revise_spec = serde_json::json!({
        "inputs": {
            "kind": "pr-revise",
            "pr_number": 42,
            "pr_url": "https://github.com/EXAMPLE/demo/pull/42/",
            "head_branch": "order-up/syn-211",
        }
    })
    .to_string();
    sqlx::query("UPDATE runs SET task_spec = ? WHERE id = 'run-lq-revise'")
        .bind(&self_revise_spec)
        .execute(&mut raw)
        .await
        .unwrap();

    let valid_ledger = serde_json::to_string(&ExpediterState::default()).unwrap();
    sqlx::query("INSERT OR REPLACE INTO settings (key, value) VALUES (?, ?)")
        .bind(WORKSTREAM_EXPEDITER_SETTING_KEY)
        .bind(&valid_ledger)
        .execute(&mut raw)
        .await
        .unwrap();

    let summary_before = db
        .read_handle()
        .expediter_summary_with_hold(unix(now))
        .await
        .unwrap();

    let req_for = |run_id: &'static str, worker: &'static str, sess: &'static str| {
        build_req(StallReqArgs {
            cfg: &cfg,
            run_id,
            attempt: 1,
            updated,
            worker,
            session_uuid: sess,
            session_finished: None,
            latest_worker_progress: None,
            now,
        })
    };

    struct ZeroSideEffectsCtx<'a> {
        db: &'a OrderUpWriteDb,
        valid_ledger: &'a str,
        summary_before: &'a (
            order_up_core::settings::ExecutionHoldState,
            Option<order_up_core::expediter::ExpediterSummary>,
        ),
        deadline: f64,
    }
    let zero_ctx = ZeroSideEffectsCtx {
        db: &db,
        valid_ledger: &valid_ledger,
        summary_before: &summary_before,
        deadline,
    };

    async fn assert_zero_side_effects(
        raw: &mut sqlx::SqliteConnection,
        ctx: &ZeroSideEffectsCtx<'_>,
        run_id: &str,
    ) {
        assert_eq!(
            ctx.db
                .list_attempt_events(run_id, Some(1), 50)
                .await
                .unwrap()
                .len(),
            0,
            "denial must write zero attempt_events for {run_id}"
        );
        let run_row = sqlx::query("SELECT stage, attempt, updated, summary FROM runs WHERE id = ?")
            .bind(run_id)
            .fetch_one(&mut *raw)
            .await
            .unwrap();
        assert_eq!(run_row.get::<String, _>("stage"), "coding");
        assert_eq!(run_row.get::<i64, _>("attempt"), 1);
        assert_eq!(run_row.get::<String, _>("updated"), UPDATED);
        assert_eq!(run_row.get::<String, _>("summary"), "coding");
        let live_deadline: f64 = sqlx::query_scalar(
            "SELECT deadline FROM coding_sessions WHERE run_id = ? AND attempt = 1",
        )
        .bind(run_id)
        .fetch_one(&mut *raw)
        .await
        .unwrap();
        assert_eq!(live_deadline, ctx.deadline);
        let outbox_count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM outbox")
            .fetch_one(&mut *raw)
            .await
            .unwrap();
        assert_eq!(outbox_count, 0);
        let ledger_now: String = sqlx::query_scalar("SELECT value FROM settings WHERE key = ?")
            .bind(WORKSTREAM_EXPEDITER_SETTING_KEY)
            .fetch_one(&mut *raw)
            .await
            .unwrap();
        assert_eq!(ledger_now, ctx.valid_ledger);
        assert_eq!(
            &ctx.db
                .read_handle()
                .expediter_summary_with_hold(unix(NOW))
                .await
                .unwrap(),
            ctx.summary_before
        );
    }

    async fn reset_lq(
        raw: &mut sqlx::SqliteConnection,
        repo: &str,
        pr_num: i64,
        url: &str,
        run_id: Option<&str>,
        state: &str,
    ) {
        sqlx::query("DELETE FROM land_queue")
            .execute(&mut *raw)
            .await
            .unwrap();
        sqlx::query(
            "INSERT INTO land_queue (
                repository, target_id, pr_number, pr_url, branch, base_branch, queued_head,
                run_id, state, queued_at, updated_at
             ) VALUES (?, 'demo', ?, ?, 'fix/demo', 'main', 'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa', ?, ?, ?, ?)",
        )
        .bind(repo)
        .bind(pr_num)
        .bind(url)
        .bind(run_id)
        .bind(state)
        .bind(UPDATED)
        .bind(UPDATED)
        .execute(&mut *raw)
        .await
        .unwrap();
    }

    // 1. Case-insensitive repo + PR match with `run_id = NULL` (first with `run-lq-revise`
    //    terminal so ONLY `land_queue` can exclude `run-lq`, then for `run-lq-revise` itself
    //    with `runs.pr_url = NULL`).
    sqlx::query("UPDATE runs SET stage = 'done' WHERE id = 'run-lq-revise'")
        .execute(&mut raw)
        .await
        .unwrap();
    for (repo, url) in [
        ("example/demo", "https://github.com/example/demo/pull/42"),
        ("EXAMPLE/DEMO", "https://github.com/example/DEMO/pull/42/"),
        ("Example/demo", "https://GitHub.com/EXAMPLE/Demo/pull/42"),
    ] {
        reset_lq(&mut raw, repo, 42, url, None, "verifying").await;
        assert_eq!(
            db.record_expediter_stall_inspection(req_for("run-lq", "worker-lq", "sess-lq"))
                .await
                .unwrap(),
            ExpediterStallInspectionOutcome::Deferred(
                ExpediterStallInspectionDeferral::ExcludedByQueueOrRevision
            ),
            "case-insensitive active queue match must exclude runs.pr_url ({repo}, {url})"
        );
        assert_zero_side_effects(&mut raw, &zero_ctx, "run-lq").await;
    }

    sqlx::query("UPDATE runs SET stage = 'coding' WHERE id = 'run-lq-revise'")
        .execute(&mut raw)
        .await
        .unwrap();
    for (repo, url) in [
        ("example/demo", "https://github.com/example/demo/pull/42"),
        ("EXAMPLE/DEMO", "https://github.com/example/DEMO/pull/42/"),
    ] {
        reset_lq(&mut raw, repo, 42, url, None, "verifying").await;
        assert_eq!(
            db.record_expediter_stall_inspection(req_for(
                "run-lq-revise",
                "worker-lq-revise",
                "sess-lq-revise",
            ))
            .await
            .unwrap(),
            ExpediterStallInspectionOutcome::Deferred(
                ExpediterStallInspectionDeferral::ExcludedByQueueOrRevision
            ),
            "case-insensitive active queue match must exclude pr-revise ({repo}, {url})"
        );
        assert_zero_side_effects(&mut raw, &zero_ctx, "run-lq-revise").await;
    }
    // Verify case-insensitive `pr-revise` exclusion with an empty `land_queue`.
    sqlx::query("DELETE FROM land_queue")
        .execute(&mut raw)
        .await
        .unwrap();
    assert_eq!(
        db.record_expediter_stall_inspection(req_for("run-lq", "worker-lq", "sess-lq"))
            .await
            .unwrap(),
        ExpediterStallInspectionOutcome::Deferred(
            ExpediterStallInspectionDeferral::ExcludedByQueueOrRevision
        ),
        "case-insensitive active pr-revise run must exclude run-lq when land_queue is empty"
    );
    assert_zero_side_effects(&mut raw, &zero_ctx, "run-lq").await;
    sqlx::query("UPDATE runs SET stage = 'done' WHERE id = 'run-lq-revise'")
        .execute(&mut raw)
        .await
        .unwrap();

    // 2. Direct `run_id` exclusion works even when target run has `pr_url = NULL`.
    reset_lq(
        &mut raw,
        "other/repo",
        99,
        "https://github.com/other/repo/pull/99",
        Some("run-lq-direct"),
        "queued",
    )
    .await;
    assert_eq!(
        db.record_expediter_stall_inspection(req_for(
            "run-lq-direct",
            "worker-lq-direct",
            "sess-lq-direct",
        ))
        .await
        .unwrap(),
        ExpediterStallInspectionOutcome::Deferred(
            ExpediterStallInspectionDeferral::ExcludedByQueueOrRevision
        )
    );
    assert_zero_side_effects(&mut raw, &zero_ctx, "run-lq-direct").await;

    // 3. Same repo+PR with `run_id = NULL` and blank, malformed, or contradictory `pr_url`
    //    MUST defer fail-closed (`UnreadableOrFutureEvidence`) with zero writes!
    for (label, repo, pr_num, url) in [
        ("same repo+PR blank URL", "Example/Demo", 42, ""),
        ("same repo+PR whitespace URL", "example/demo", 42, "   "),
        (
            "same repo+PR malformed URL",
            "Example/Demo",
            42,
            "not-a-url",
        ),
        (
            "same repo+PR non-pull URL",
            "example/demo",
            42,
            "https://github.com/example/demo/issues/42",
        ),
        (
            "same repo+PR trailing path URL",
            "example/demo",
            42,
            "https://github.com/example/demo/pull/42/files",
        ),
        (
            "same repo+PR query string URL",
            "example/demo",
            42,
            "https://github.com/example/demo/pull/42?x=1",
        ),
        (
            "same repo+PR contradictory repo in URL",
            "Example/Demo",
            42,
            "https://github.com/other/repo/pull/42",
        ),
        (
            "same repo+PR contradictory PR number in URL",
            "Example/Demo",
            42,
            "https://github.com/example/demo/pull/99",
        ),
        (
            "reverse contradiction: unrelated repo+PR but URL points to our PR",
            "other/repo",
            99,
            "https://github.com/example/demo/pull/42",
        ),
        (
            "unrelated repo+PR with blank URL (incomplete queue row)",
            "other/repo",
            99,
            "",
        ),
        (
            "blank repository with matching URL",
            "",
            42,
            "https://github.com/example/demo/pull/42",
        ),
        (
            "invalid repository format",
            "no-slash",
            42,
            "https://github.com/example/demo/pull/42",
        ),
        (
            "padded repository",
            " example/demo ",
            42,
            "https://github.com/example/demo/pull/42",
        ),
        (
            "dot segment repository",
            "../demo",
            42,
            "https://github.com/example/demo/pull/42",
        ),
        (
            "zero pr_number",
            "example/demo",
            0,
            "https://github.com/example/demo/pull/42",
        ),
        (
            "negative pr_number",
            "example/demo",
            -42,
            "https://github.com/example/demo/pull/42",
        ),
    ] {
        reset_lq(&mut raw, repo, pr_num, url, None, "verifying").await;
        assert_eq!(
            db.record_expediter_stall_inspection(req_for("run-lq", "worker-lq", "sess-lq"))
                .await
                .unwrap(),
            ExpediterStallInspectionOutcome::Deferred(
                ExpediterStallInspectionDeferral::UnreadableOrFutureEvidence
            ),
            "incomplete/contradictory active queue row must defer fail-closed: {label}"
        );
        assert_zero_side_effects(&mut raw, &zero_ctx, "run-lq").await;
    }

    // 4. Corrupt SQLite storage types / blank `run_id` on active queue rows also defer fail-closed.
    reset_lq(
        &mut raw,
        "other/repo",
        99,
        "https://github.com/other/repo/pull/99",
        None,
        "queued",
    )
    .await;
    for bad_sql in [
        "UPDATE land_queue SET run_id = ''",
        "UPDATE land_queue SET run_id = ' run-other '",
        "UPDATE land_queue SET run_id = NULL, pr_number = 'not-a-number'",
        "UPDATE land_queue SET pr_number = X'dead'",
        "UPDATE land_queue SET pr_number = 99, repository = X'beef'",
        "UPDATE land_queue SET repository = 'other/repo', pr_url = X'dead'",
    ] {
        sqlx::query(bad_sql).execute(&mut raw).await.unwrap();
        assert_eq!(
            db.record_expediter_stall_inspection(req_for("run-lq", "worker-lq", "sess-lq"))
                .await
                .unwrap(),
            ExpediterStallInspectionOutcome::Deferred(
                ExpediterStallInspectionDeferral::UnreadableOrFutureEvidence
            ),
            "corrupt land_queue storage must defer: {bad_sql}"
        );
        assert_zero_side_effects(&mut raw, &zero_ctx, "run-lq").await;
    }

    // 5. Malformed target `runs.pr_url` also defers fail-closed (cannot bypass queue check).
    sqlx::query("DELETE FROM land_queue")
        .execute(&mut raw)
        .await
        .unwrap();
    for bad_run_url in ["", "not-a-url", "https://github.com/example/demo/issues/42"] {
        sqlx::query("UPDATE runs SET pr_url = ? WHERE id = 'run-lq'")
            .bind(bad_run_url)
            .execute(&mut raw)
            .await
            .unwrap();
        assert_eq!(
            db.record_expediter_stall_inspection(req_for("run-lq", "worker-lq", "sess-lq"))
                .await
                .unwrap(),
            ExpediterStallInspectionOutcome::Deferred(
                ExpediterStallInspectionDeferral::UnreadableOrFutureEvidence
            ),
            "malformed runs.pr_url must defer: {bad_run_url:?}"
        );
        assert_zero_side_effects(&mut raw, &zero_ctx, "run-lq").await;
    }
    sqlx::query("UPDATE runs SET pr_url = ? WHERE id = 'run-lq'")
        .bind(run_pr_url)
        .execute(&mut raw)
        .await
        .unwrap();

    // 6. Contradictory active `pr-revise` (`pr_number` disagrees with `pr_url`) defers fail-closed.
    let bad_other_revise = serde_json::json!({
        "inputs": {
            "kind": "pr-revise",
            "pr_number": 99,
            "pr_url": "https://github.com/example/demo/pull/42",
            "head_branch": "order-up/demo-42",
        }
    })
    .to_string();
    sqlx::query("UPDATE runs SET stage = 'coding', task_spec = ? WHERE id = 'run-lq-revise'")
        .bind(&bad_other_revise)
        .execute(&mut raw)
        .await
        .unwrap();
    assert_eq!(
        db.record_expediter_stall_inspection(req_for("run-lq", "worker-lq", "sess-lq"))
            .await
            .unwrap(),
        ExpediterStallInspectionOutcome::Deferred(
            ExpediterStallInspectionDeferral::UnreadableOrFutureEvidence
        )
    );
    assert_zero_side_effects(&mut raw, &zero_ctx, "run-lq").await;
    // Mark `run-lq-revise` terminal so it no longer excludes `run-lq`.
    sqlx::query("UPDATE runs SET task_spec = ?, stage = 'done' WHERE id = 'run-lq-revise'")
        .bind(&self_revise_spec)
        .execute(&mut raw)
        .await
        .unwrap();

    // 7. Healthy unrelated controls: active queue rows for a different repo (same PR #42,
    //    `run_id = NULL`), same repo different PR (#99, `run_id = Some("run-other")`),
    //    and a terminal (`dequeued`) row for our own PR MUST NOT block stall inspection!
    sqlx::query("DELETE FROM land_queue")
        .execute(&mut raw)
        .await
        .unwrap();
    sqlx::query(
        "INSERT INTO land_queue (
            repository, target_id, pr_number, pr_url, branch, base_branch, queued_head,
            run_id, state, queued_at, updated_at
         ) VALUES
            ('Other/Repo', 'other', 42, 'https://github.com/other/repo/pull/42', 'fix/42', 'main', 'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa', NULL, 'verifying', ?, ?),
            ('Example/Demo', 'demo', 99, 'https://github.com/EXAMPLE/demo/pull/99/', 'fix/99', 'main', 'bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb', 'run-other', 'queued', ?, ?),
            ('example/demo', 'demo', 42, '', 'fix/42', 'main', 'cccccccccccccccccccccccccccccccccccccccc', NULL, 'dequeued', ?, ?)",
    )
    .bind(updated)
    .bind(updated)
    .bind(updated)
    .bind(updated)
    .bind(updated)
    .bind(updated)
    .execute(&mut raw)
    .await
    .unwrap();

    let recorded = db
        .record_expediter_stall_inspection(req_for("run-lq", "worker-lq", "sess-lq"))
        .await
        .unwrap();
    assert!(
        matches!(recorded, ExpediterStallInspectionOutcome::Recorded { seq: 1, .. }),
        "healthy unrelated active queue entries and terminal own entry must allow stall inspection, got {recorded:?}"
    );
    let recorded_direct = db
        .record_expediter_stall_inspection(req_for(
            "run-lq-direct",
            "worker-lq-direct",
            "sess-lq-direct",
        ))
        .await
        .unwrap();
    assert!(
        matches!(
            recorded_direct,
            ExpediterStallInspectionOutcome::Recorded { seq: 1, .. }
        ),
        "healthy unrelated active queue entries must allow unlinked run stall inspection, got {recorded_direct:?}"
    );

    drop(raw);
    drop(db);
    close_writer(writer).await;
}

async fn plan_inspection(
    db: &OrderUpWriteDb,
    mode: ExpediterMode,
    at: &str,
) -> RecordExpediterSweepRequest {
    let registry = demo_registry();
    let cfg = ExpediterConfig {
        mode,
        ..Default::default()
    };
    let now = parse_strict_rfc3339_utc(at).unwrap();
    db.mutations().clock().pin(Some(now));
    let reader = db.read_handle();
    let inputs = reader.collect_expediter_inputs(&registry).await.unwrap();
    let state =
        ExpediterState::try_parse_str(inputs.existing_state_raw_text.as_deref(), Some(&cfg))
            .unwrap();
    let plan = evaluate_expediter_sweep(
        &inputs.run_inputs,
        &state.cooldowns,
        &cfg,
        inputs.hold_active,
        now,
    );
    let request = RecordExpediterSweepRequest::try_new_at_nanos(
        RecordExpediterSweepInput {
            observed_thread: state.thread.clone(),
            config: cfg,
            plan,
            terminal_runs_count: inputs.terminal_runs_count,
            now_unix: now.unix_timestamp(),
            target_policies: ExpediterTargetPolicy::map_from_registry(&registry),
            pass_heads: Default::default(),
        },
        now.unix_timestamp_nanos(),
    )
    .unwrap();
    reader
        .prepare_stall_inspection(request, &inputs.run_inputs, &state)
        .await
        .unwrap()
}

#[tokio::test]
async fn active_stall_sweep_serializes_note_and_audit_and_preserves_worker_window() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("active.sqlite3");
    let (db, writer) = OrderUpWriteDb::open(&path, 16, None).await.unwrap();
    let mut raw = open_raw_conn(&path).await;
    let start = "2026-12-30T10:00:00Z";
    seed_coding_run(
        &mut raw,
        &CodingRunFixture {
            run_id: "run-a",
            issue_id: 10,
            identifier: "DEMO-10",
            attempt: 1,
            worker_agent_id: "worker-a",
            session_uuid: "session-a",
            updated_rfc3339: start,
            started_rfc3339: start,
            deadline_unix: (unix(start) + 7200) as f64,
            summary: "Coding",
            pr_url: None,
        },
    )
    .await;
    let active = ExpediterMode::Active;
    for mode in [ExpediterMode::Shadow, ExpediterMode::Off] {
        let req = plan_inspection(&db, mode, "2026-12-30T10:32:00Z").await;
        assert!(req.inspection.is_none());
    }
    let first = plan_inspection(&db, active, "2026-12-30T10:32:00Z").await;
    assert!(first.inspection.is_none());
    db.record_expediter_sweep(first).await.unwrap();

    let stale = plan_inspection(&db, active, "2026-12-30T10:37:00Z").await;
    assert!(stale.inspection.is_some());
    db.append_attempt_events(
        "run-a".to_owned(),
        1,
        vec![RecordAttemptEventRequest {
            ts: Some("2026-12-30T10:36:59Z".to_owned()),
            source: "paseo_tool".to_owned(),
            kind: "tool_call".to_owned(),
            tool_name: Some("bash".to_owned()),
            target: None,
            status: Some("ok".to_owned()),
            summary: "Worker activity".to_owned(),
            digest: None,
            source_event_id: "worker-progress".to_owned(),
        }],
    )
    .await
    .unwrap();
    let ExpediterSweepOutcome::Recorded(r) = db.record_expediter_sweep(stale).await.unwrap() else {
        panic!()
    };
    assert_eq!(r.stall_inspections, 0);
    assert!(r.state.recent_actions.is_empty() && r.state.cooldowns.is_empty());

    let at = "2026-12-30T11:07:00Z";
    let req = plan_inspection(&db, active, at).await;
    assert!(req.inspection.is_some());
    // A rejected ledger write must also roll back the newly inserted event.
    raw.execute("CREATE TRIGGER refuse_audit BEFORE INSERT ON settings WHEN NEW.key = 'workstream_expediter' BEGIN SELECT RAISE(ABORT, 'reject audit'); END").await.unwrap();
    raw.execute("CREATE TRIGGER refuse_update BEFORE UPDATE ON settings WHEN NEW.key = 'workstream_expediter' BEGIN SELECT RAISE(ABORT, 'reject update'); END").await.unwrap();
    assert!(db.record_expediter_sweep(req).await.is_err());
    raw.execute("DROP TRIGGER refuse_audit").await.unwrap();
    raw.execute("DROP TRIGGER refuse_update").await.unwrap();
    assert_eq!(
        db.list_attempt_events("run-a", Some(1), 8)
            .await
            .unwrap()
            .len(),
        1
    );

    let stale_clock = plan_inspection(&db, active, at).await;
    db.mutations().clock().pin(Some(
        parse_strict_rfc3339_utc("2026-12-30T11:06:59Z").unwrap(),
    ));
    let ExpediterSweepOutcome::Recorded(r) = db.record_expediter_sweep(stale_clock).await.unwrap()
    else {
        panic!()
    };
    assert_eq!(r.stall_inspections, 0);
    let req = plan_inspection(&db, active, "2026-12-30T11:12:00Z").await;
    let ExpediterSweepOutcome::Recorded(r) = db.record_expediter_sweep(req).await.unwrap() else {
        panic!()
    };
    assert_eq!(r.stall_inspections, 1);
    assert!(r.new_proposals.is_empty() && r.state.pending_active_proposals.is_empty());
    assert_eq!(r.state.recent_actions.len(), 1);
    let action = &r.state.recent_actions[0];
    assert_eq!(action.action, ExpediterActionKind::NudgeOrInspect);
    assert!(action.spawned_run_id.is_none());
    assert_eq!(
        r.state.cooldowns.get(&action.fingerprint),
        Some(&unix("2026-12-30T11:12:00Z"))
    );
    let full = db.list_attempt_events("run-a", Some(1), 1).await.unwrap();
    assert_eq!(
        full[0].tool_name.as_deref(),
        Some(EXPEDITER_STALL_INSPECT_TOOL_NAME)
    );
    let evidence = db
        .read_handle()
        .list_worker_evidence_events("run-a", Some(1), 1)
        .await
        .unwrap();
    assert_eq!(evidence[0].source_event_id, "worker-progress");
    let retry = plan_inspection(&db, active, "2026-12-30T11:17:00Z").await;
    assert!(retry.inspection.is_none());
    let later = plan_inspection(&db, active, "2026-12-30T12:17:00Z").await;
    let ExpediterSweepOutcome::Recorded(r) = db.record_expediter_sweep(later).await.unwrap() else {
        panic!()
    };
    assert_eq!(r.stall_inspections, 0);
    assert_eq!(r.state.recent_actions.len(), 1);
    assert_eq!(
        db.list_attempt_events("run-a", Some(1), 8)
            .await
            .unwrap()
            .len(),
        2
    );
    close_writer(writer).await;
}

#[tokio::test]
async fn active_stall_sweep_rejects_completion_with_unchanged_max_timestamp() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("completion.sqlite3");
    let (db, writer) = OrderUpWriteDb::open(&path, 16, None).await.unwrap();
    let mut raw = open_raw_conn(&path).await;
    let start = "2026-12-30T10:00:00Z";
    seed_coding_run(
        &mut raw,
        &CodingRunFixture {
            run_id: "run-progress",
            issue_id: 11,
            identifier: "DEMO-11",
            attempt: 1,
            worker_agent_id: "worker-a",
            session_uuid: "session-a",
            updated_rfc3339: start,
            started_rfc3339: start,
            deadline_unix: (unix(start) + 7200) as f64,
            summary: "Coding",
            pr_url: None,
        },
    )
    .await;
    let mode = ExpediterMode::Active;
    let first = plan_inspection(&db, mode, "2026-12-30T10:32:00Z").await;
    db.record_expediter_sweep(first).await.unwrap();
    let call = |id: &str, ts: &str, status: &str| RecordAttemptEventRequest {
        ts: Some(ts.into()),
        source: "paseo_tool".into(),
        kind: "tool_call".into(),
        tool_name: Some("execute".into()),
        target: None,
        status: Some(status.into()),
        summary: "Tool activity".into(),
        digest: None,
        source_event_id: id.into(),
    };
    let newest = "2026-12-30T10:02:00Z";
    db.append_remote_coder_events(
        "run-progress".into(),
        1,
        "worker-a".into(),
        vec![
            call("older", start, "running"),
            call("latest", newest, "running"),
        ],
    )
    .await
    .unwrap();

    // First complete the newest call with only a status change. Then complete
    // the older row with a later time that still predates the newest call.
    for (sweep_at, id, finished_at) in [
        ("2026-12-30T10:37:00Z", "latest", newest),
        ("2026-12-30T10:42:00Z", "older", "2026-12-30T10:01:00Z"),
    ] {
        let request = plan_inspection(&db, mode, sweep_at).await;
        assert!(request.inspection.is_some());
        db.append_remote_coder_events(
            "run-progress".into(),
            1,
            "worker-a".into(),
            vec![call(id, finished_at, "ok")],
        )
        .await
        .unwrap();
        let ExpediterSweepOutcome::Recorded(recorded) =
            db.record_expediter_sweep(request).await.unwrap()
        else {
            panic!("sweep must succeed without a stall note")
        };
        assert_eq!(recorded.stall_inspections, 0);
        assert!(recorded.state.cooldowns.is_empty());
        assert!(recorded.state.recent_actions.is_empty());
        let rows = db
            .list_attempt_events("run-progress", Some(1), 10)
            .await
            .unwrap();
        assert_eq!(rows.len(), 2);
        let updated = rows.iter().find(|row| row.source_event_id == id).unwrap();
        assert_eq!(updated.status.as_deref(), Some("ok"));
        assert_eq!(updated.ts, finished_at);
    }
    let stable = plan_inspection(&db, mode, "2026-12-30T10:47:00Z").await;
    let ExpediterSweepOutcome::Recorded(recorded) =
        db.record_expediter_sweep(stable).await.unwrap()
    else {
        panic!("unchanged evidence should qualify")
    };
    assert_eq!(recorded.stall_inspections, 1);
    close_writer(writer).await;
}

#[tokio::test]
async fn inspection_never_infers_silence_from_partial_history() {
    use super::{observe_events, MAX_INSPECTION_EVENTS, MAX_RUN_KEYS_PER_TABLE};
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("limits.sqlite3");
    let (_db, writer) = OrderUpWriteDb::open(&path, 16, None).await.unwrap();
    let mut raw = open_raw_conn(&path).await;
    let now = nanos("2026-12-30T11:00:00Z");
    let seed = "WITH RECURSIVE series(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM series WHERE n < ?)
        INSERT INTO attempt_events(run_id,attempt,seq,ts,source,kind,summary,source_event_id)
        SELECT 'worker', ?, n, '2026-12-30T10:00:00Z', 'paseo_text', 'note', 'progress', 'event-' || n FROM series";
    sqlx::query(seed)
        .bind(MAX_INSPECTION_EVENTS as i64 + 1)
        .bind(1)
        .execute(&mut raw)
        .await
        .unwrap();
    assert!(observe_events(&mut raw, "worker", 1, now, None)
        .await
        .unwrap()
        .is_none());
    sqlx::query("DELETE FROM attempt_events WHERE seq > ?")
        .bind(MAX_INSPECTION_EVENTS as i64)
        .execute(&mut raw)
        .await
        .unwrap();
    sqlx::query(seed)
        .bind(MAX_RUN_KEYS_PER_TABLE - MAX_INSPECTION_EVENTS as i64)
        .bind(2)
        .execute(&mut raw)
        .await
        .unwrap();
    assert_eq!(
        observe_events(&mut raw, "worker", 1, now, None)
            .await
            .unwrap()
            .unwrap()
            .worker_count,
        MAX_INSPECTION_EVENTS
    );
    sqlx::query(seed)
        .bind(1)
        .bind(3)
        .execute(&mut raw)
        .await
        .unwrap();
    assert!(observe_events(&mut raw, "worker", 1, now, None)
        .await
        .unwrap()
        .is_none());
    raw.execute("UPDATE attempt_events SET run_id = CAST('worker' AS BLOB) WHERE attempt = 3")
        .await
        .unwrap();
    raw.execute("DELETE FROM attempt_events WHERE attempt = 2")
        .await
        .unwrap();
    assert!(observe_events(&mut raw, "worker", 1, now, None)
        .await
        .unwrap()
        .is_none());
    raw.execute("UPDATE attempt_events SET run_id = CAST('unrelated' AS BLOB) WHERE attempt = 3")
        .await
        .unwrap();
    assert!(observe_events(&mut raw, "worker", 1, now, None)
        .await
        .unwrap()
        .is_some());
    close_writer(writer).await;
}

#[tokio::test]
async fn inspection_validates_session_keys_only_for_the_selected_run() {
    use super::InspectionHistory;

    let dir = TempDir::new().unwrap();
    let path = dir.path().join("session-keys.sqlite3");
    let (_db, writer) = OrderUpWriteDb::open(&path, 16, None).await.unwrap();
    let mut raw = open_raw_conn(&path).await;
    let start = "2026-12-30T10:00:00Z";
    seed_coding_run(
        &mut raw,
        &CodingRunFixture {
            run_id: "run-session",
            issue_id: 12,
            identifier: "DEMO-12",
            attempt: 1,
            worker_agent_id: "worker-a",
            session_uuid: "session-a",
            updated_rfc3339: start,
            started_rfc3339: start,
            deadline_unix: (unix(start) + 7200) as f64,
            summary: "Coding",
            pr_url: None,
        },
    )
    .await;
    raw.execute("UPDATE coding_sessions SET run_id = CAST(run_id AS BLOB)")
        .await
        .unwrap();
    raw.execute("UPDATE run_worker_sessions SET attempt = 'invalid'")
        .await
        .unwrap();
    for table in [InspectionHistory::Coding, InspectionHistory::Workers] {
        assert!(!table.keys_valid(&mut raw, "run-session").await.unwrap());
        assert!(table.keys_valid(&mut raw, "another-run").await.unwrap());
    }
    close_writer(writer).await;
}

#[tokio::test]
async fn retry_window_preserves_older_attempt_evidence_across_inspections() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("retry-window.sqlite3");
    let (db, writer) = OrderUpWriteDb::open(&path, 16, None).await.unwrap();
    let run = "run-retry";
    let event = |id: &str| RecordAttemptEventRequest {
        ts: None,
        source: "paseo_text".into(),
        kind: "note".into(),
        tool_name: None,
        target: None,
        status: None,
        summary: "Worker progress".into(),
        digest: None,
        source_event_id: id.into(),
    };
    db.append_attempt_events(
        run.into(),
        1,
        vec![RecordAttemptEventRequest {
            kind: "error".into(),
            summary: "Prior failure".into(),
            ..event("failure")
        }],
    )
    .await
    .unwrap();
    db.append_attempt_events(
        run.into(),
        2,
        vec![
            event("progress"),
            RecordAttemptEventRequest {
                source: EXPEDITER_STALL_INSPECT_SOURCE.into(),
                tool_name: Some(EXPEDITER_STALL_INSPECT_TOOL_NAME.into()),
                status: Some(EXPEDITER_STALL_INSPECT_STATUS.into()),
                ..event("inspection")
            },
        ],
    )
    .await
    .unwrap();
    let history = db.list_attempt_events(run, None, 2).await.unwrap();
    assert_eq!(history[1].source_event_id, "inspection");
    let reader = db.read_handle();
    let across = reader
        .list_worker_evidence_events(run, None, 2)
        .await
        .unwrap();
    assert_eq!(across.len(), 2);
    assert_eq!(across[0].source_event_id, "failure");
    assert_eq!(across[1].source_event_id, "progress");
    let current = reader
        .list_worker_evidence_events(run, Some(2), 2)
        .await
        .unwrap();
    assert_eq!(current.len(), 1);
    assert_eq!(current[0].source_event_id, "progress");
    close_writer(writer).await;
}
