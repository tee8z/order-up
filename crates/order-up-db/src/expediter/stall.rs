//! Transactional, local stall inspection. The only production write is part of
//! an Active sweep. The low-level test entry point is absent in release builds.
use super::*;
use crate::harness::{
    append_attempt_events, RecordAttemptEventRequest, ALLOWED_EVENT_KINDS, ALLOWED_EVENT_SOURCES,
};
use order_up_core::expediter::{
    expediter_stall_episode_digest, expediter_stall_source_event_id,
    render_expediter_stall_inspection_note, ExpediterStallInspectionNoteParams,
    EXPEDITER_STALL_INSPECT_KIND, EXPEDITER_STALL_INSPECT_SOURCE, EXPEDITER_STALL_INSPECT_STATUS,
    EXPEDITER_STALL_INSPECT_TOOL_NAME, MAX_EXPEDITER_STALL_NOTE_CHARS,
};
use order_up_core::lessons::{parse_pr_revise_task, ParsedPrReviseTask};
use order_up_core::try_format_utc_rfc3339;

#[cfg(test)]
mod tests;

/// Unvalidated inputs used to construct [`RecordExpediterStallInspectionRequest`].
#[derive(Debug)]
pub struct RecordExpediterStallInspectionInput {
    pub config: ExpediterConfig,
    pub run_id: String,
    pub expected_attempt: i64,
    pub expected_stage: String,
    /// Exact UTC nanosecond `runs.updated` timestamp observed when planning.
    pub expected_updated_nanos: i128,
    /// Exact matched worker `agent_id` observed across `runs`, `coding_sessions`,
    /// and the sole active `implement` session in `run_worker_sessions`.
    pub expected_worker_agent_id: String,
    /// Exact matched session identifier (`coding_sessions.session` ==
    /// `run_worker_sessions.session_uuid`) observed when planning so same-agent
    /// session replacement cannot reuse stale planned evidence or episode identity.
    pub expected_session_uuid: String,
    /// Exact retained `run_worker_sessions.finished` UTC nanosecond timestamp
    /// observed on the active `implement` session (`None` unless the session
    /// resumed after a prior `needs_input` transition).
    pub expected_session_finished_nanos: Option<i128>,
    /// Latest non-controller `attempt_events` UTC nanosecond timestamp observed
    /// when planning (`None` if no non-controller events existed for `(run_id, attempt)`).
    pub expected_latest_worker_progress_nanos: Option<i128>,
    /// Whole-second floor of `now_nanos` (`now_nanos.div_euclid(1_000_000_000)`).
    pub now_unix: i64,
}

/// Validated evidence for one attempt, bound to an observed session.
#[derive(Debug)]
pub struct RecordExpediterStallInspectionRequest {
    config: ExpediterConfig,
    run_id: String,
    expected_attempt: i64,
    expected_stage: String,
    expected_updated_nanos: i128,
    expected_worker_agent_id: String,
    expected_session_uuid: String,
    expected_session_finished_nanos: Option<i128>,
    expected_latest_worker_progress_nanos: Option<i128>,
    now_nanos: i128,
}

impl RecordExpediterStallInspectionRequest {
    /// Builds a validated stall-inspection token carrying exact nanosecond
    /// `now_nanos` (whose whole-second floor must match `input.now_unix`).
    pub fn try_new_at_nanos(
        input: RecordExpediterStallInspectionInput,
        now_nanos: i128,
    ) -> Result<Self> {
        input.config.validate()?;
        if input.config.mode == ExpediterMode::Off {
            return Err(OrderUpError::InvalidData(
                "expediter stall inspection is disabled when mode is `off`".to_owned(),
            ));
        }
        validate_safe_identity("stall_inspection.run_id", &input.run_id)?;
        if input.expected_attempt < 1 {
            return Err(OrderUpError::InvalidData(
                "expediter stall inspection requires expected_attempt >= 1".to_owned(),
            ));
        }
        if input.expected_stage != "coding" {
            return Err(OrderUpError::InvalidData(
                "expediter stall inspection is scoped strictly to stage `coding`".to_owned(),
            ));
        }
        validate_safe_identity(
            "stall_inspection.worker_agent_id",
            &input.expected_worker_agent_id,
        )?;
        validate_safe_identity(
            "stall_inspection.session_uuid",
            &input.expected_session_uuid,
        )?;
        if input.now_unix <= 0 {
            return Err(OrderUpError::InvalidData(
                "expediter stall inspection requires positive now_unix".to_owned(),
            ));
        }
        if now_nanos.div_euclid(1_000_000_000) != i128::from(input.now_unix) {
            return Err(OrderUpError::InvalidData(
                "expediter stall inspection `now_nanos` must match `now_unix`".to_owned(),
            ));
        }
        let now_dt = OffsetDateTime::from_unix_timestamp_nanos(now_nanos).map_err(|_| {
            OrderUpError::InvalidData(
                "expediter stall inspection `now_nanos` is out of UTC range".to_owned(),
            )
        })?;
        if try_format_utc_rfc3339(now_dt).is_none() {
            return Err(OrderUpError::InvalidData(
                "expediter stall inspection `now_nanos` is outside canonical UTC years".to_owned(),
            ));
        }
        if input.expected_updated_nanos <= 0 || input.expected_updated_nanos > now_nanos {
            return Err(OrderUpError::InvalidData(
                "expediter stall inspection `expected_updated_nanos` must be positive and non-future"
                    .to_owned(),
            ));
        }
        if let Some(fin) = input.expected_session_finished_nanos {
            if fin <= 0 || fin > now_nanos {
                return Err(OrderUpError::InvalidData(
                    "expediter stall inspection `expected_session_finished_nanos` must be positive and non-future"
                        .to_owned(),
                ));
            }
            let valid_fin = OffsetDateTime::from_unix_timestamp_nanos(fin)
                .ok()
                .and_then(try_format_utc_rfc3339)
                .is_some();
            if !valid_fin {
                return Err(OrderUpError::InvalidData(
                    "expediter stall inspection `expected_session_finished_nanos` is outside canonical UTC years"
                        .to_owned(),
                ));
            }
        }
        if let Some(lp) = input.expected_latest_worker_progress_nanos {
            if lp <= 0 || lp > now_nanos {
                return Err(OrderUpError::InvalidData(
                    "expediter stall inspection `expected_latest_worker_progress_nanos` must be positive and non-future"
                        .to_owned(),
                ));
            }
            let valid_lp = OffsetDateTime::from_unix_timestamp_nanos(lp)
                .ok()
                .and_then(try_format_utc_rfc3339)
                .is_some();
            if !valid_lp {
                return Err(OrderUpError::InvalidData(
                    "expediter stall inspection `expected_latest_worker_progress_nanos` is outside canonical UTC years"
                        .to_owned(),
                ));
            }
        }
        Ok(Self {
            config: input.config,
            run_id: input.run_id,
            expected_attempt: input.expected_attempt,
            expected_stage: input.expected_stage,
            expected_updated_nanos: input.expected_updated_nanos,
            expected_worker_agent_id: input.expected_worker_agent_id,
            expected_session_uuid: input.expected_session_uuid,
            expected_session_finished_nanos: input.expected_session_finished_nanos,
            expected_latest_worker_progress_nanos: input.expected_latest_worker_progress_nanos,
            now_nanos,
        })
    }
}

/// Specific fail-closed deferral reason returned when
/// [`record_expediter_stall_inspection`] refuses to write a stall-inspection
/// note (always leaving `attempt_events`, `runs`, `coding_sessions`, `outbox`,
/// and all settings ledgers/cooldowns untouched).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ExpediterStallInspectionDeferral {
    ExecutionHoldActive,
    ExpediterOff,
    LedgerUnreadable,
    TableUnavailable,
    RunCancelledOrMissing,
    StaleEvidence,
    UnknownWriteOutcome,
    PendingQuestionBlocks,
    ExcludedByQueueOrRevision,
    WorkerOrSessionMismatch,
    RecentWorkerProgressOrThresholdNotMet,
    UnreadableOrFutureEvidence,
    NotEligible,
}

/// Atomic sole-writer outcome of [`record_expediter_stall_inspection`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ExpediterStallInspectionOutcome {
    /// Persisted exactly one factual, bounded `controller/note` row into
    /// `attempt_events` without mutating `runs`, `coding_sessions.deadline`,
    /// `outbox`, `settings["workstream_expediter"]`, or cooldowns.
    Recorded {
        seq: i64,
        source_event_id: String,
        episode_digest: String,
        summary: String,
    },
    /// The exact inspection note for this episode was already durably recorded
    /// in `attempt_events` (idempotent duplicate / post-restart call).
    AlreadyRecorded {
        seq: i64,
        source_event_id: String,
        episode_digest: String,
    },
    /// An existing `attempt_events` row occupies `(run_id, attempt, source_event_id)`
    /// with mismatched or unreadable metadata (refused fail-closed).
    ConflictingEvent { seq: i64, source_event_id: String },
    /// Deferred fail-closed with zero durable mutations.
    Deferred(ExpediterStallInspectionDeferral),
}

async fn attempt_events_schema_available(conn: &mut SqliteConnection) -> Result<bool> {
    table_has_columns(
        conn,
        "PRAGMA table_info(attempt_events)",
        &[
            "run_id",
            "attempt",
            "seq",
            "ts",
            "source",
            "kind",
            "tool_name",
            "target",
            "status",
            "summary",
            "digest",
            "source_event_id",
        ],
    )
    .await
}

async fn land_queue_schema_available(conn: &mut SqliteConnection) -> Result<bool> {
    table_has_columns(
        conn,
        "PRAGMA table_info(land_queue)",
        &["repository", "pr_number", "pr_url", "run_id", "state"],
    )
    .await
}

fn parse_strict_pr_url(raw: &str) -> Option<PrRef> {
    if raw.is_empty() || raw != raw.trim() {
        return None;
    }
    let pr = PrRef::parse(raw)?;
    if pr.repo().path().has_dot_segment() {
        return None;
    }
    let without_opt_slash = raw.strip_suffix('/').unwrap_or(raw);
    if without_opt_slash.to_ascii_lowercase() != pr.canonical_url() {
        return None;
    }
    Some(pr)
}

fn is_terminal_run_stage(stage: &str) -> bool {
    matches!(
        stage,
        "done" | "merged" | "closed" | "cancelled" | "superseded" | "abandoned"
    )
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StallSessionStatusKind {
    ActiveRunning,
    NeedsInput,
    Inactive,
    Malformed,
}

fn classify_stall_session_status(status: &str) -> StallSessionStatusKind {
    match status {
        "starting" | "running" => StallSessionStatusKind::ActiveRunning,
        "needs_input" => StallSessionStatusKind::NeedsInput,
        "done" | "completed" | "failed" | "cancelled" | "superseded" | "abandoned" | "stopped"
        | "closed" => StallSessionStatusKind::Inactive,
        _ => StallSessionStatusKind::Malformed,
    }
}

struct MatchedStallSession {
    session_uuid: String,
    status: String,
    started_nanos: i128,
    finished_nanos: Option<i128>,
}

enum StallSessionValidation {
    Matched(MatchedStallSession),
    Mismatch,
    UnreadableOrFuture,
}

async fn validate_matched_coding_worker_session(
    conn: &mut SqliteConnection,
    run_id: &str,
    attempt: i64,
    expected_worker_agent_id: &str,
    now_nanos: i128,
) -> Result<StallSessionValidation> {
    // 1. `coding_sessions` must exist, be readable, and bind the exact worker
    //    plus a valid `session` identifier matching the active worker session.
    if !has_table(conn, "coding_sessions").await? {
        return Ok(StallSessionValidation::UnreadableOrFuture);
    }
    if !InspectionHistory::Coding.keys_valid(conn, run_id).await? {
        return Ok(StallSessionValidation::UnreadableOrFuture);
    }
    let cs_row = sqlx::query(
        "SELECT session, agent_id, deadline FROM coding_sessions WHERE run_id = ? AND attempt = ?",
    )
    .bind(run_id)
    .bind(attempt)
    .fetch_optional(&mut *conn)
    .await
    .map_err(db_err)?;
    let Some(cs_row) = cs_row else {
        return Ok(StallSessionValidation::Mismatch);
    };
    let (Ok(cs_session), Ok(cs_agent), Ok(cs_deadline)) = (
        cs_row.try_get::<String, _>("session"),
        cs_row.try_get::<Option<String>, _>("agent_id"),
        cs_row.try_get::<f64, _>("deadline"),
    ) else {
        return Ok(StallSessionValidation::UnreadableOrFuture);
    };
    if !cs_deadline.is_finite()
        || validate_safe_identity("coding_sessions.session", &cs_session).is_err()
    {
        return Ok(StallSessionValidation::UnreadableOrFuture);
    }
    if cs_agent.as_deref() != Some(expected_worker_agent_id) {
        return Ok(StallSessionValidation::Mismatch);
    }

    // 2. `run_worker_sessions` (`role = 'implement'`) must exist, be strictly
    //    readable, and contain EXACTLY ONE active (`starting`/`running`)
    //    `implement` session whose `session_uuid == coding_sessions.session`
    //    and `agent_id == expected_worker_agent_id`, with no newer or tied
    //    `implement` session by exact UTC nanosecond `started` timestamp.
    if !run_worker_sessions_schema_available(conn).await? {
        return Ok(StallSessionValidation::UnreadableOrFuture);
    }
    if !InspectionHistory::Workers.keys_valid(conn, run_id).await? {
        return Ok(StallSessionValidation::UnreadableOrFuture);
    }
    let s_rows = sqlx::query(
        "SELECT role, session_uuid, agent_id, status, started, finished
         FROM run_worker_sessions
         WHERE run_id = ? AND attempt = ?",
    )
    .bind(run_id)
    .bind(attempt)
    .fetch_all(&mut *conn)
    .await
    .map_err(db_err)?;

    struct ParsedImplSession {
        session_uuid: String,
        agent_id: Option<String>,
        status: String,
        status_kind: StallSessionStatusKind,
        started_nanos: i128,
        finished_nanos: Option<i128>,
    }

    let mut parsed = Vec::with_capacity(s_rows.len());
    for row in s_rows {
        let Ok(role) = row.try_get::<String, _>("role") else {
            return Ok(StallSessionValidation::UnreadableOrFuture);
        };
        if role != "implement" {
            if role.trim().eq_ignore_ascii_case("implement") {
                return Ok(StallSessionValidation::UnreadableOrFuture);
            }
            continue;
        }
        let (Ok(session_uuid), Ok(agent_id), Ok(status), Ok(started), Ok(finished)) = (
            row.try_get::<String, _>("session_uuid"),
            row.try_get::<Option<String>, _>("agent_id"),
            row.try_get::<String, _>("status"),
            row.try_get::<String, _>("started"),
            row.try_get::<Option<String>, _>("finished"),
        ) else {
            return Ok(StallSessionValidation::UnreadableOrFuture);
        };
        if validate_safe_identity("run_worker_sessions.session_uuid", &session_uuid).is_err() {
            return Ok(StallSessionValidation::UnreadableOrFuture);
        }
        let status_kind = classify_stall_session_status(&status);
        if status_kind == StallSessionStatusKind::Malformed {
            return Ok(StallSessionValidation::UnreadableOrFuture);
        }
        let Some(started_dt) = parse_strict_rfc3339_utc(&started) else {
            return Ok(StallSessionValidation::UnreadableOrFuture);
        };
        let started_nanos = started_dt.unix_timestamp_nanos();
        if started_nanos > now_nanos {
            return Ok(StallSessionValidation::UnreadableOrFuture);
        }
        let finished_nanos = if let Some(fin_raw) = finished.as_deref() {
            let Some(fin_dt) = parse_strict_rfc3339_utc(fin_raw) else {
                return Ok(StallSessionValidation::UnreadableOrFuture);
            };
            let fin_ns = fin_dt.unix_timestamp_nanos();
            if fin_ns < started_nanos || fin_ns > now_nanos {
                return Ok(StallSessionValidation::UnreadableOrFuture);
            }
            Some(fin_ns)
        } else {
            None
        };
        parsed.push(ParsedImplSession {
            session_uuid,
            agent_id,
            status,
            status_kind,
            started_nanos,
            finished_nanos,
        });
    }

    // Require EXACTLY ONE active `implement` session (rejecting duplicate active
    // sessions even when both belong to the same agent).
    let active_rows: Vec<&ParsedImplSession> = parsed
        .iter()
        .filter(|s| s.status_kind == StallSessionStatusKind::ActiveRunning)
        .collect();
    if active_rows.len() != 1 {
        return Ok(StallSessionValidation::Mismatch);
    }
    let active = active_rows[0];
    if active.session_uuid != cs_session
        || active.agent_id.as_deref() != Some(expected_worker_agent_id)
    {
        return Ok(StallSessionValidation::Mismatch);
    }

    // Refuse if any other `implement` session started at or after the active
    // session (strict UTC nanosecond comparison, preventing lexical inversion
    // or ambiguous same-instant ties).
    if parsed
        .iter()
        .any(|s| s.session_uuid != active.session_uuid && s.started_nanos >= active.started_nanos)
    {
        return Ok(StallSessionValidation::Mismatch);
    }

    Ok(StallSessionValidation::Matched(MatchedStallSession {
        session_uuid: active.session_uuid.clone(),
        status: active.status.clone(),
        started_nanos: active.started_nanos,
        finished_nanos: active.finished_nanos,
    }))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ExistingStallNote {
    Matching { seq: i64 },
    Conflicting { seq: i64 },
}

struct ExistingStallNoteContext<'a> {
    stage: &'a str,
    attempt: i64,
    worker_agent_id: &'a str,
    session_uuid: &'a str,
    session_status: &'a str,
    session_finished_nanos: Option<i128>,
    worker_event_count: usize,
    latest_worker_progress_nanos: Option<i128>,
    effective_activity_nanos: i128,
    stall_threshold_secs: u64,
    stall_threshold_nanos: i128,
    episode_digest: &'a str,
    now_nanos: i128,
}

fn classify_existing_stall_note_row(
    row: &sqlx::sqlite::SqliteRow,
    seq: i64,
    ctx: &ExistingStallNoteContext<'_>,
) -> std::result::Result<ExistingStallNote, ()> {
    let (
        Ok(ts),
        Ok(source),
        Ok(kind),
        Ok(tool_name),
        Ok(target),
        Ok(status),
        Ok(summary),
        Ok(digest),
    ) = (
        row.try_get::<String, _>("ts"),
        row.try_get::<String, _>("source"),
        row.try_get::<String, _>("kind"),
        row.try_get::<Option<String>, _>("tool_name"),
        row.try_get::<Option<String>, _>("target"),
        row.try_get::<Option<String>, _>("status"),
        row.try_get::<String, _>("summary"),
        row.try_get::<Option<String>, _>("digest"),
    )
    else {
        return Ok(ExistingStallNote::Conflicting { seq });
    };
    let metadata_matches = source == EXPEDITER_STALL_INSPECT_SOURCE
        && kind == EXPEDITER_STALL_INSPECT_KIND
        && tool_name.as_deref() == Some(EXPEDITER_STALL_INSPECT_TOOL_NAME)
        && target.as_deref() == Some(ctx.stage)
        && status.as_deref() == Some(EXPEDITER_STALL_INSPECT_STATUS)
        && digest.as_deref() == Some(ctx.episode_digest);
    if !metadata_matches {
        return Ok(ExistingStallNote::Conflicting { seq });
    }
    let Some(note_dt) = parse_strict_rfc3339_utc(&ts) else {
        return Ok(ExistingStallNote::Conflicting { seq });
    };
    let note_ts_nanos = note_dt.unix_timestamp_nanos();
    if note_ts_nanos > ctx.now_nanos {
        return Err(());
    }
    // Validate factual content and bounds against the original event timestamp
    // (never recomputing original silence from retry time) so genuine later-
    // clock replays deduplicate while matching-prefix corrupt notes conflict.
    let Some(orig_elapsed_nanos) = note_ts_nanos.checked_sub(ctx.effective_activity_nanos) else {
        return Ok(ExistingStallNote::Conflicting { seq });
    };
    if orig_elapsed_nanos < ctx.stall_threshold_nanos {
        return Ok(ExistingStallNote::Conflicting { seq });
    }
    let orig_silent_secs = i64::try_from(orig_elapsed_nanos / 1_000_000_000).unwrap_or(i64::MAX);
    let expected_summary =
        render_expediter_stall_inspection_note(&ExpediterStallInspectionNoteParams {
            stage: ctx.stage,
            attempt: ctx.attempt,
            worker_agent_id: ctx.worker_agent_id,
            session_uuid: ctx.session_uuid,
            session_status: ctx.session_status,
            silent_secs: orig_silent_secs,
            threshold_secs: ctx.stall_threshold_secs,
            worker_event_count: ctx.worker_event_count,
            session_finished_nanos: ctx.session_finished_nanos,
            latest_worker_progress_nanos: ctx.latest_worker_progress_nanos,
        });
    if summary.chars().count() > MAX_EXPEDITER_STALL_NOTE_CHARS || summary != expected_summary {
        return Ok(ExistingStallNote::Conflicting { seq });
    }
    Ok(ExistingStallNote::Matching { seq })
}

// Each table has an index starting with (run_id, attempt). Stop at the
// first excess key and refuse to infer silence from any partial history.
const MAX_RUN_KEYS_PER_TABLE: i64 = 4096;
const MAX_INSPECTION_EVENTS: usize = 512;

enum InspectionHistory {
    Coding,
    Workers,
    Events,
}

impl InspectionHistory {
    async fn keys_valid(&self, conn: &mut SqliteConnection, run_id: &str) -> Result<bool> {
        // Include byte-identical BLOB keys so malformed storage cannot hide this
        // run's activity. No unrelated run needs to be scanned by the writer.
        let mut query = sqlx::QueryBuilder::<sqlx::Sqlite>::new("SELECT COUNT(*) <= ");
        query
            .push_bind(MAX_RUN_KEYS_PER_TABLE)
            .push(
                " AND COUNT(*) = COUNT(CASE WHEN
                     typeof(run_id) = 'text' AND typeof(attempt) = 'integer' THEN 1 END)
                 FROM (SELECT run_id, attempt FROM ",
            )
            .push(match self {
                Self::Coding => "coding_sessions",
                Self::Workers => "run_worker_sessions",
                Self::Events => "attempt_events",
            })
            .push(" WHERE run_id IN (")
            .push_bind(run_id)
            .push(", CAST(")
            .push_bind(run_id)
            .push(" AS BLOB)) LIMIT ")
            .push_bind(MAX_RUN_KEYS_PER_TABLE + 1)
            .push(")");
        query
            .build_query_scalar::<bool>()
            .fetch_one(&mut *conn)
            .await
            .map_err(db_err)
    }
}

struct ObservedEvents {
    latest: Option<i128>,
    worker_count: usize,
    fingerprint: [u8; 32],
    episode: Option<(i64, sqlx::sqlite::SqliteRow)>,
}

#[derive(Debug)]
pub(crate) enum EventExpectation {
    Planned([u8; 32]),
    #[cfg(test)]
    WriterFixture,
}

impl EventExpectation {
    fn matches(&self, observed: &ObservedEvents) -> bool {
        match self {
            Self::Planned(fingerprint) => *fingerprint == observed.fingerprint,
            #[cfg(test)]
            Self::WriterFixture => true,
        }
    }
}

async fn observe_events(
    conn: &mut SqliteConnection,
    run_id: &str,
    attempt: i64,
    now_nanos: i128,
    episode_id: Option<&str>,
) -> Result<Option<ObservedEvents>> {
    use sha2::{Digest, Sha256};

    if !InspectionHistory::Events.keys_valid(conn, run_id).await? {
        return Ok(None);
    }
    let rows = sqlx::query(
        "SELECT seq, ts, source, kind, tool_name, target, status, summary, digest, source_event_id
         FROM attempt_events WHERE run_id = ? AND attempt = ?
         ORDER BY seq LIMIT ?",
    )
    .bind(run_id)
    .bind(attempt)
    .bind((MAX_INSPECTION_EVENTS + 1) as i64)
    .fetch_all(&mut *conn)
    .await
    .map_err(db_err)?;
    if rows.len() > MAX_INSPECTION_EVENTS {
        return Ok(None);
    }
    let mut episode = None;
    let mut latest = None;
    let mut worker_count = 0;
    let mut changes = Sha256::new();
    for row in rows {
        let (Ok(seq), Ok(id)) = (
            row.try_get::<i64, _>("seq"),
            row.try_get::<&str, _>("source_event_id"),
        ) else {
            return Ok(None);
        };
        if Some(id) == episode_id {
            episode = Some((seq, row));
            continue;
        }
        let (Ok(ts), Ok(source), Ok(kind)) = (
            row.try_get::<&str, _>("ts"),
            row.try_get::<&str, _>("source"),
            row.try_get::<&str, _>("kind"),
        ) else {
            return Ok(None);
        };
        let Some(dt) = parse_strict_rfc3339_utc(ts) else {
            return Ok(None);
        };
        let nanos = dt.unix_timestamp_nanos();
        if nanos > now_nanos
            || !ALLOWED_EVENT_SOURCES.contains(&source)
            || !ALLOWED_EVENT_KINDS.contains(&kind)
        {
            return Ok(None);
        }
        if source == EXPEDITER_STALL_INSPECT_SOURCE {
            continue;
        }
        latest = latest.max(Some(nanos));
        worker_count += 1;
        // A completion can retain both seq and creation time. Bind every
        // worker row in sequence order, including all mutable fields, without
        // retaining raw tool output in the plan. Distinguish NULL from empty.
        changes.update(seq.to_be_bytes());
        for field in [
            "ts",
            "source",
            "kind",
            "tool_name",
            "target",
            "status",
            "summary",
            "digest",
            "source_event_id",
        ] {
            match row.try_get::<Option<&str>, _>(field) {
                Ok(Some(value)) => {
                    changes.update((value.len() as u64).to_be_bytes());
                    changes.update(value.as_bytes());
                }
                Ok(None) => changes.update(u64::MAX.to_be_bytes()),
                Err(_) => return Ok(None),
            }
        }
    }
    Ok(Some(ObservedEvents {
        latest,
        worker_count,
        fingerprint: changes.finalize().into(),
        episode,
    }))
}

/// Atomically revalidates all strict run, session, hold, ledger, question,
/// queue/revision, and worker-progress invariants inside the sole-writer
/// transaction and persists at most one factual, bounded `controller/note` row
/// into `attempt_events` via [`append_attempt_events`].
pub(crate) async fn record_expediter_stall_inspection(
    conn: &mut SqliteConnection,
    req: &RecordExpediterStallInspectionRequest,
    expected_events: &EventExpectation,
) -> std::result::Result<ExpediterStallInspectionOutcome, OrderWriteError> {
    use ExpediterStallInspectionDeferral as Defer;
    use ExpediterStallInspectionOutcome as Out;

    // 1. Fail-closed `execution_hold` recheck (strict duplicate-key-rejecting raw text).
    match read_execution_hold_strict(conn).await {
        Ok(state) if !state.is_held() => {}
        _ => return Ok(Out::Deferred(Defer::ExecutionHoldActive)),
    }

    // 2. Strict fail-closed validation of Expediter, launch-guard, and auto-revise
    //    ledgers without mutating any setting or cooldown entry.
    match setting_raw_text(conn, WORKSTREAM_EXPEDITER_SETTING_KEY).await {
        Ok(None) => {}
        Ok(Some(raw)) => match ExpediterState::try_parse_str(Some(&raw), Some(&req.config)) {
            Ok(state) if state.config.mode == ExpediterMode::Off => {
                return Ok(Out::Deferred(Defer::ExpediterOff));
            }
            Ok(_) => {}
            Err(_) => return Ok(Out::Deferred(Defer::LedgerUnreadable)),
        },
        Err(_) => return Ok(Out::Deferred(Defer::LedgerUnreadable)),
    }
    if launch_guard(conn).await.is_err() {
        return Ok(Out::Deferred(Defer::LedgerUnreadable));
    }
    match setting_raw_text(conn, PR_AUTO_REVISE_SETTING_KEY).await {
        Ok(None) => {}
        Ok(Some(raw)) => {
            if parse_json_no_duplicate_keys(&raw)
                .and_then(|v| AutoReviseLedger::try_parse(Some(&v)))
                .is_err()
            {
                return Ok(Out::Deferred(Defer::LedgerUnreadable));
            }
        }
        Err(_) => return Ok(Out::Deferred(Defer::LedgerUnreadable)),
    }

    // 3. Verify `attempt_events` schema availability explicitly so pre-0013 DBs
    //    are distinguished from duplicate or conflicting events.
    if !attempt_events_schema_available(conn).await? {
        return Ok(Out::Deferred(Defer::TableUnavailable));
    }

    // 4. Exact strict revalidation of the target `runs` row.
    let run_row = sqlx::query(
        "SELECT id, identifier, target_id, stage, attempt, cancel, updated,
                pr_url, agent_id, summary, task_spec
         FROM runs
         WHERE id = ?",
    )
    .bind(&req.run_id)
    .fetch_optional(&mut *conn)
    .await
    .map_err(db_err)?;
    let Some(run_row) = run_row else {
        return Ok(Out::Deferred(Defer::RunCancelledOrMissing));
    };
    let (
        Ok(run_id),
        Ok(identifier),
        Ok(target_id),
        Ok(stage),
        Ok(attempt),
        Ok(cancel),
        Ok(updated_opt),
        Ok(pr_url),
        Ok(agent_id),
        Ok(summary_opt),
        Ok(task_spec),
    ) = (
        run_row.try_get::<String, _>("id"),
        run_row.try_get::<String, _>("identifier"),
        run_row.try_get::<String, _>("target_id"),
        run_row.try_get::<String, _>("stage"),
        run_row.try_get::<i64, _>("attempt"),
        run_row.try_get::<i64, _>("cancel"),
        run_row.try_get::<Option<String>, _>("updated"),
        run_row.try_get::<Option<String>, _>("pr_url"),
        run_row.try_get::<Option<String>, _>("agent_id"),
        run_row.try_get::<Option<String>, _>("summary"),
        run_row.try_get::<Option<String>, _>("task_spec"),
    )
    else {
        return Ok(Out::Deferred(Defer::UnreadableOrFutureEvidence));
    };
    if run_id != req.run_id {
        return Ok(Out::Deferred(Defer::UnreadableOrFutureEvidence));
    }
    if cancel != 0 || is_terminal_run_stage(&stage) {
        return Ok(Out::Deferred(Defer::RunCancelledOrMissing));
    }
    let summary_raw = summary_opt.unwrap_or_default();
    if is_unknown_write_outcome_summary(&summary_raw) {
        return Ok(Out::Deferred(Defer::UnknownWriteOutcome));
    }
    let Some(updated_dt) = updated_opt.as_deref().and_then(parse_strict_rfc3339_utc) else {
        return Ok(Out::Deferred(Defer::UnreadableOrFutureEvidence));
    };
    let live_updated_nanos = updated_dt.unix_timestamp_nanos();
    let live_updated_unix = updated_dt.unix_timestamp();
    if live_updated_nanos > req.now_nanos {
        return Ok(Out::Deferred(Defer::UnreadableOrFutureEvidence));
    }
    if attempt != req.expected_attempt
        || stage != req.expected_stage
        || live_updated_nanos != req.expected_updated_nanos
    {
        return Ok(Out::Deferred(Defer::StaleEvidence));
    }
    if agent_id.as_deref() != Some(req.expected_worker_agent_id.as_str()) {
        return Ok(Out::Deferred(Defer::WorkerOrSessionMismatch));
    }

    // 5. Active Land Queue and active `pr-revise` exclusions (fail-closed on
    //    incomplete, unreadable, or contradictory identity evidence).
    let run_pr = match pr_url.as_deref() {
        None => None,
        Some(raw) => match parse_strict_pr_url(raw) {
            Some(pr) => Some(pr),
            None => return Ok(Out::Deferred(Defer::UnreadableOrFutureEvidence)),
        },
    };
    let self_revise_pr = match parse_pr_revise_task(task_spec.as_deref()) {
        ParsedPrReviseTask::Valid(rv) => {
            let Some(pr) = parse_strict_pr_url(&rv.pr_url) else {
                return Ok(Out::Deferred(Defer::UnreadableOrFutureEvidence));
            };
            if pr.number() != rv.pr_number {
                return Ok(Out::Deferred(Defer::UnreadableOrFutureEvidence));
            }
            Some(pr)
        }
        ParsedPrReviseTask::Invalid(_) => {
            return Ok(Out::Deferred(Defer::UnreadableOrFutureEvidence));
        }
        ParsedPrReviseTask::NotRevise => None,
    };
    if let (Some(rp), Some(sp)) = (&run_pr, &self_revise_pr) {
        if rp.repo().path() != sp.repo().path() || rp.number() != sp.number() {
            return Ok(Out::Deferred(Defer::UnreadableOrFutureEvidence));
        }
    }
    let matches_target_pr_key = |repo: &RepoPath, pr_number: u64| -> bool {
        run_pr
            .as_ref()
            .is_some_and(|p| p.repo().path() == repo && p.number() == pr_number)
            || self_revise_pr
                .as_ref()
                .is_some_and(|p| p.repo().path() == repo && p.number() == pr_number)
    };

    if !land_queue_schema_available(conn).await? {
        return Ok(Out::Deferred(Defer::UnreadableOrFutureEvidence));
    }
    let lq_rows = sqlx::query(
        "SELECT repository, pr_number, pr_url, run_id, state,
                typeof(repository) AS repository_type,
                typeof(pr_number) AS pr_number_type,
                typeof(pr_url) AS pr_url_type,
                typeof(run_id) AS run_id_type,
                typeof(state) AS state_type
         FROM land_queue
         WHERE state NOT IN ('merged', 'dequeued', 'cancelled')
            OR typeof(state) != 'text'",
    )
    .fetch_all(&mut *conn)
    .await
    .map_err(db_err)?;
    for row in lq_rows {
        let (Ok(state_type), Ok(repo_type), Ok(num_type), Ok(url_type), Ok(run_id_type)) = (
            row.try_get::<String, _>("state_type"),
            row.try_get::<String, _>("repository_type"),
            row.try_get::<String, _>("pr_number_type"),
            row.try_get::<String, _>("pr_url_type"),
            row.try_get::<String, _>("run_id_type"),
        ) else {
            return Ok(Out::Deferred(Defer::UnreadableOrFutureEvidence));
        };
        if state_type != "text"
            || repo_type != "text"
            || num_type != "integer"
            || url_type != "text"
            || (run_id_type != "null" && run_id_type != "text")
        {
            return Ok(Out::Deferred(Defer::UnreadableOrFutureEvidence));
        }
        let (Ok(lq_state), Ok(lq_repo_raw), Ok(lq_pr_number_raw), Ok(lq_pr_url), Ok(lq_run_id)) = (
            row.try_get::<String, _>("state"),
            row.try_get::<String, _>("repository"),
            row.try_get::<i64, _>("pr_number"),
            row.try_get::<String, _>("pr_url"),
            row.try_get::<Option<String>, _>("run_id"),
        ) else {
            return Ok(Out::Deferred(Defer::UnreadableOrFutureEvidence));
        };
        if !matches!(
            lq_state.as_str(),
            "queued" | "blocked" | "rebasing" | "verifying" | "waiting_checks" | "merging"
        ) {
            return Ok(Out::Deferred(Defer::UnreadableOrFutureEvidence));
        }
        if let Some(ref rid) = lq_run_id {
            if validate_safe_identity("land_queue.run_id", rid).is_err() {
                return Ok(Out::Deferred(Defer::UnreadableOrFutureEvidence));
            }
        }
        let Some(lq_repo) = RepoPath::parse(&lq_repo_raw).filter(|r| !r.has_dot_segment()) else {
            return Ok(Out::Deferred(Defer::UnreadableOrFutureEvidence));
        };
        let Some(lq_pr_number) = u64::try_from(lq_pr_number_raw).ok().filter(|&n| n >= 1) else {
            return Ok(Out::Deferred(Defer::UnreadableOrFutureEvidence));
        };
        let Some(lq_url_ref) = parse_strict_pr_url(&lq_pr_url) else {
            return Ok(Out::Deferred(Defer::UnreadableOrFutureEvidence));
        };
        if *lq_url_ref.repo().path() != lq_repo || lq_url_ref.number() != lq_pr_number {
            return Ok(Out::Deferred(Defer::UnreadableOrFutureEvidence));
        }
        if lq_run_id.as_deref() == Some(req.run_id.as_str())
            || matches_target_pr_key(&lq_repo, lq_pr_number)
        {
            return Ok(Out::Deferred(Defer::ExcludedByQueueOrRevision));
        }
    }

    let open_rows = sqlx::query(
        "SELECT id, stage, cancel, task_spec FROM runs
         WHERE (cancel = 0 OR typeof(cancel) != 'integer')
           AND (stage NOT IN ('done', 'merged', 'closed', 'cancelled', 'superseded', 'abandoned')
                OR typeof(stage) != 'text')",
    )
    .fetch_all(&mut *conn)
    .await
    .map_err(db_err)?;
    for row in open_rows {
        let (Ok(other_id), Ok(other_stage), Ok(other_cancel), Ok(other_task_spec)) = (
            row.try_get::<String, _>("id"),
            row.try_get::<String, _>("stage"),
            row.try_get::<i64, _>("cancel"),
            row.try_get::<Option<String>, _>("task_spec"),
        ) else {
            return Ok(Out::Deferred(Defer::UnreadableOrFutureEvidence));
        };
        if other_cancel != 0
            || !ACTIVE_STAGES.contains(&other_stage.as_str())
            || other_stage == "pr_open"
        {
            continue;
        }
        match parse_pr_revise_task(other_task_spec.as_deref()) {
            ParsedPrReviseTask::Valid(rv) => {
                let Some(rv_pr) = parse_strict_pr_url(&rv.pr_url) else {
                    return Ok(Out::Deferred(Defer::UnreadableOrFutureEvidence));
                };
                if rv_pr.number() != rv.pr_number {
                    return Ok(Out::Deferred(Defer::UnreadableOrFutureEvidence));
                }
                if run_pr.as_ref().is_some_and(|p| {
                    p.repo().path() == rv_pr.repo().path() && p.number() == rv_pr.number()
                }) || (other_id != req.run_id
                    && self_revise_pr.as_ref().is_some_and(|p| {
                        p.repo().path() == rv_pr.repo().path() && p.number() == rv_pr.number()
                    }))
                {
                    return Ok(Out::Deferred(Defer::ExcludedByQueueOrRevision));
                }
            }
            ParsedPrReviseTask::Invalid(_) => {
                return Ok(Out::Deferred(Defer::UnreadableOrFutureEvidence));
            }
            ParsedPrReviseTask::NotRevise => {}
        }
    }

    // 6. Matched active worker session across `coding_sessions` + `run_worker_sessions`
    //    ordered by exact UTC nanosecond `started` timestamps (never lexical order).
    let matched_session = match validate_matched_coding_worker_session(
        conn,
        &req.run_id,
        attempt,
        &req.expected_worker_agent_id,
        req.now_nanos,
    )
    .await?
    {
        StallSessionValidation::Matched(s) => s,
        StallSessionValidation::Mismatch => {
            return Ok(Out::Deferred(Defer::WorkerOrSessionMismatch));
        }
        StallSessionValidation::UnreadableOrFuture => {
            return Ok(Out::Deferred(Defer::UnreadableOrFutureEvidence));
        }
    };
    if matched_session.session_uuid != req.expected_session_uuid {
        return Ok(Out::Deferred(Defer::StaleEvidence));
    }

    // 7. Strict pending worker-question validation: only verified `None` allows
    //    stall inspection (blocks actionable, mismatched/ambiguous, and unreadable).
    let questions_snap = load_run_questions_snapshot(conn).await?;
    let pending_rows = questions_snap
        .pending_by_run
        .get(&req.run_id)
        .map(Vec::as_slice)
        .unwrap_or(&[]);
    let latest_impl = LatestImplementSession {
        agent_id: Some(req.expected_worker_agent_id.clone()),
        status_kind: WorkerSessionStatusKind::Active,
    };
    let question_evidence = resolve_pending_question_evidence(
        questions_snap.schema_ok,
        questions_snap.table_corrupt,
        questions_snap.corrupt_runs.contains(&req.run_id),
        attempt,
        Some(&req.expected_worker_agent_id),
        Some(Ok(&latest_impl)),
        pending_rows,
    );
    match &question_evidence {
        PendingQuestionEvidence::None => {}
        PendingQuestionEvidence::Unavailable => {
            return Ok(Out::Deferred(Defer::UnreadableOrFutureEvidence));
        }
        PendingQuestionEvidence::Actionable(_)
        | PendingQuestionEvidence::MismatchedOrAmbiguous { .. } => {
            return Ok(Out::Deferred(Defer::PendingQuestionBlocks));
        }
    }

    // 8. Recheck the complete worker history for this attempt under the writer lock.
    let episode_digest = expediter_stall_episode_digest(
        &req.run_id,
        attempt,
        &stage,
        live_updated_nanos,
        &req.expected_worker_agent_id,
        &req.expected_session_uuid,
        req.expected_session_finished_nanos,
        req.expected_latest_worker_progress_nanos,
    );
    let expected_source_event_id = expediter_stall_source_event_id(&episode_digest);

    let Some(events) = observe_events(
        conn,
        &req.run_id,
        attempt,
        req.now_nanos,
        Some(&expected_source_event_id),
    )
    .await?
    else {
        return Ok(Out::Deferred(Defer::UnreadableOrFutureEvidence));
    };
    if !expected_events.matches(&events) {
        return Ok(Out::Deferred(Defer::StaleEvidence));
    }
    let live_latest_worker_progress_nanos = events.latest;
    let worker_event_count = events.worker_count;

    // 9. Exact nanosecond stall-silence threshold (counting `runs.updated`,
    //    matched `session.started`, retained `session.finished` from resumed
    //    `needs_input` transitions, and non-controller `attempt_events`), stale
    //    evidence recheck, and full factual/bounded replay vs conflict check.
    let stall_threshold_nanos = i128::from(req.config.stall_threshold_secs) * 1_000_000_000;
    let effective_activity_nanos = live_updated_nanos
        .max(matched_session.started_nanos)
        .max(matched_session.finished_nanos.unwrap_or(i128::MIN))
        .max(live_latest_worker_progress_nanos.unwrap_or(i128::MIN));
    let Some(elapsed_nanos) = req.now_nanos.checked_sub(effective_activity_nanos) else {
        return Ok(Out::Deferred(Defer::UnreadableOrFutureEvidence));
    };
    if elapsed_nanos < stall_threshold_nanos {
        return Ok(Out::Deferred(Defer::RecentWorkerProgressOrThresholdNotMet));
    }
    if matched_session.finished_nanos != req.expected_session_finished_nanos
        || live_latest_worker_progress_nanos != req.expected_latest_worker_progress_nanos
    {
        return Ok(Out::Deferred(Defer::StaleEvidence));
    }

    let note_ctx = ExistingStallNoteContext {
        stage: &stage,
        attempt,
        worker_agent_id: &req.expected_worker_agent_id,
        session_uuid: &matched_session.session_uuid,
        session_status: &matched_session.status,
        session_finished_nanos: matched_session.finished_nanos,
        worker_event_count,
        latest_worker_progress_nanos: live_latest_worker_progress_nanos,
        effective_activity_nanos,
        stall_threshold_secs: req.config.stall_threshold_secs,
        stall_threshold_nanos,
        episode_digest: &episode_digest,
        now_nanos: req.now_nanos,
    };
    let existing_note = match events.episode {
        Some((seq, row)) => match classify_existing_stall_note_row(&row, seq, &note_ctx) {
            Ok(classified) => Some(classified),
            Err(()) => return Ok(Out::Deferred(Defer::UnreadableOrFutureEvidence)),
        },
        None => None,
    };
    if let Some(ExistingStallNote::Conflicting { seq }) = existing_note {
        return Ok(Out::ConflictingEvent {
            seq,
            source_event_id: expected_source_event_id,
        });
    }

    // 10. Defense-in-depth parity with the shared core classifier/evaluator.
    let live_input = RunDriveInput {
        run_id: run_id.clone(),
        identifier,
        target_id,
        stage: stage.clone(),
        attempt,
        assigned_worker: Some(req.expected_worker_agent_id.clone()),
        cancel: false,
        updated_unix: live_updated_unix,
        updated_nanos: Some(live_updated_nanos),
        updated_invalid: false,
        pr_url,
        tracked_head: None,
        reviewed_head: None,
        owner_action: None,
        failing_ci_identities: Vec::new(),
        ci_revise_batch_handled: false,
        has_owner_changes_requested: false,
        question_evidence,
        unknown_write_outcome: false,
        review_finding: None,
        owner_summary: None,
        in_active_land_queue: false,
        has_active_revise_run: false,
        failing_ci_checks: Vec::new(),
        ci_failed_since_unix: None,
        ci_failed_since_nanos: None,
        ci_failed_latest_nanos: None,
        ci_observed_nanos: None,
        ci_observation_invalid: false,
        has_unhandled_owner_changes: false,
        owner_feedback_observed_nanos: None,
        owner_feedback_latest_submitted_nanos: None,
        owner_feedback_invalid: false,
        auto_revise_enabled: false,
        auto_revise_cap_reached: false,
        auto_revise_budget_unreadable: false,
        auto_bounds_enabled: false,
    };
    if !live_input.eligible_for_stall_inspection(&req.config, req.now_nanos) {
        return Ok(Out::Deferred(Defer::NotEligible));
    }

    // 11. Return idempotent duplicate if this exact episode is already recorded.
    if let Some(ExistingStallNote::Matching { seq }) = existing_note {
        return Ok(Out::AlreadyRecorded {
            seq,
            source_event_id: expected_source_event_id,
            episode_digest,
        });
    }

    // 12. Persist exactly one factual, bounded `controller/note` via the shared
    //     writer helper (`live_agent = None` -> zero deadline mutation).
    let now_dt = OffsetDateTime::from_unix_timestamp_nanos(req.now_nanos).map_err(|_| {
        OrderUpError::InvalidData("invalid expediter stall inspection timestamp".to_owned())
    })?;
    let Some(note_ts) = try_format_utc_rfc3339(now_dt) else {
        return Ok(Out::Deferred(Defer::UnreadableOrFutureEvidence));
    };
    let silent_secs = i64::try_from(elapsed_nanos / 1_000_000_000).unwrap_or(i64::MAX);
    let summary = render_expediter_stall_inspection_note(&ExpediterStallInspectionNoteParams {
        stage: &stage,
        attempt,
        worker_agent_id: &req.expected_worker_agent_id,
        session_uuid: &matched_session.session_uuid,
        session_status: &matched_session.status,
        silent_secs,
        threshold_secs: req.config.stall_threshold_secs,
        worker_event_count,
        session_finished_nanos: matched_session.finished_nanos,
        latest_worker_progress_nanos: live_latest_worker_progress_nanos,
    });
    let inserted = append_attempt_events(
        conn,
        &req.run_id,
        attempt,
        &[RecordAttemptEventRequest {
            ts: Some(note_ts),
            source: EXPEDITER_STALL_INSPECT_SOURCE.to_owned(),
            kind: EXPEDITER_STALL_INSPECT_KIND.to_owned(),
            tool_name: Some(EXPEDITER_STALL_INSPECT_TOOL_NAME.to_owned()),
            target: Some(stage.clone()),
            status: Some(EXPEDITER_STALL_INSPECT_STATUS.to_owned()),
            summary: summary.clone(),
            digest: Some(episode_digest.clone()),
            source_event_id: expected_source_event_id.clone(),
        }],
        now_dt,
    )
    .await?;

    let persisted_row = sqlx::query(
        "SELECT seq, ts, source, kind, tool_name, target, status, summary, digest
         FROM attempt_events
         WHERE run_id = ? AND attempt = ? AND source_event_id = ?",
    )
    .bind(&req.run_id)
    .bind(attempt)
    .bind(&expected_source_event_id)
    .fetch_optional(&mut *conn)
    .await
    .map_err(db_err)?;

    let Some(row) = persisted_row else {
        return Ok(Out::Deferred(Defer::TableUnavailable));
    };
    let Ok(seq) = row.try_get::<i64, _>("seq") else {
        return Ok(Out::Deferred(Defer::UnreadableOrFutureEvidence));
    };
    if inserted == 1 {
        return Ok(Out::Recorded {
            seq,
            source_event_id: expected_source_event_id,
            episode_digest,
            summary,
        });
    }
    match classify_existing_stall_note_row(&row, seq, &note_ctx) {
        Ok(ExistingStallNote::Matching { seq }) => Ok(Out::AlreadyRecorded {
            seq,
            source_event_id: expected_source_event_id,
            episode_digest,
        }),
        Ok(ExistingStallNote::Conflicting { seq }) => Ok(Out::ConflictingEvent {
            seq,
            source_event_id: expected_source_event_id,
        }),
        Err(()) => Ok(Out::Deferred(Defer::UnreadableOrFutureEvidence)),
    }
}

/// A read-side observation, not a standalone write capability.
#[derive(Debug)]
pub(super) struct PlannedInspection {
    pub(super) sweep_seq: u64,
    target_id: String,
    fingerprint: String,
    evidence: RecordExpediterStallInspectionRequest,
    events: EventExpectation,
}

fn cooldown_key(input: &RunDriveInput) -> String {
    order_up_core::expediter::proposal_fingerprint(
        ExpediterActionKind::NudgeOrInspect,
        &input.run_id,
        &input.stage,
        &format!("attempt:{}:inspection", input.attempt),
    )
}

/// Inspect at most one coding session when the sweep has no CI work. Advance the
/// starting position each sweep so a silent or unreadable worker cannot starve peers.
pub(crate) async fn prepare(
    conn: &mut SqliteConnection,
    mut sweep: RecordExpediterSweepRequest,
    runs: &[RunDriveInput],
    previous: &ExpediterState,
) -> Result<RecordExpediterSweepRequest> {
    if sweep.config.mode != ExpediterMode::Active
        || previous.config != sweep.config
        || previous.last_sweep_at.is_none_or(|t| t >= sweep.now_unix)
        || !sweep.plan.proposals.is_empty()
        || previous.sweep_seq == u64::MAX
        || !attempt_events_schema_available(conn).await?
    {
        return Ok(sweep);
    }
    let mut eligible = runs
        .iter()
        .filter(|run| {
            run.eligible_for_stall_inspection(&sweep.config, sweep.now_nanos)
                && sweep.target_policies.contains_key(&run.target_id)
                && sweep.plan.tracked_runs.iter().any(|tracked| {
                    tracked.run_id == run.run_id && tracked.drive_state == ThreadDriveState::Driving
                })
                && previous.cooldowns.get(&cooldown_key(run)).is_none_or(|t| {
                    sweep.now_unix.saturating_sub(*t) >= sweep.config.proposal_cooldown_secs as i64
                })
        })
        .collect::<Vec<_>>();
    if eligible.is_empty() {
        return Ok(sweep);
    }
    eligible.sort_unstable_by(|a, b| a.run_id.cmp(&b.run_id));
    let run = eligible[previous.sweep_seq as usize % eligible.len()];
    let (Some(worker), Some(updated)) = (&run.assigned_worker, run.updated_nanos) else {
        return Ok(sweep);
    };
    let StallSessionValidation::Matched(session) = validate_matched_coding_worker_session(
        conn,
        &run.run_id,
        run.attempt,
        worker,
        sweep.now_nanos,
    )
    .await?
    else {
        return Ok(sweep);
    };

    let Some(events) =
        observe_events(conn, &run.run_id, run.attempt, sweep.now_nanos, None).await?
    else {
        return Ok(sweep);
    };
    let progress = events.latest;
    let latest = updated
        .max(session.started_nanos)
        .max(session.finished_nanos.unwrap_or(i128::MIN))
        .max(progress.unwrap_or(i128::MIN));
    if sweep.now_nanos.saturating_sub(latest)
        < i128::from(sweep.config.stall_threshold_secs) * 1_000_000_000
    {
        return Ok(sweep);
    }
    let candidate = RecordExpediterStallInspectionInput {
        config: sweep.config.clone(),
        run_id: run.run_id.clone(),
        expected_attempt: run.attempt,
        expected_stage: run.stage.clone(),
        expected_updated_nanos: updated,
        expected_worker_agent_id: worker.clone(),
        expected_session_uuid: session.session_uuid,
        expected_session_finished_nanos: session.finished_nanos,
        expected_latest_worker_progress_nanos: progress,
        now_unix: sweep.now_unix,
    };
    if let Ok(evidence) =
        RecordExpediterStallInspectionRequest::try_new_at_nanos(candidate, sweep.now_nanos)
    {
        sweep.inspection = Some(PlannedInspection {
            sweep_seq: previous.sweep_seq,
            target_id: run.target_id.clone(),
            fingerprint: cooldown_key(run),
            evidence,
            events: EventExpectation::Planned(events.fingerprint),
        });
    }
    Ok(sweep)
}

pub(super) async fn commit_inspection(
    conn: &mut SqliteConnection,
    planned: &PlannedInspection,
    state: &mut ExpediterState,
    now: i64,
) -> std::result::Result<bool, OrderWriteError> {
    if state.config.mode != ExpediterMode::Active
        || planned.evidence.config != state.config
        || state.cooldowns.len() >= order_up_core::expediter::MAX_COOLDOWN_ENTRIES
        || state.cooldowns.contains_key(&planned.fingerprint)
    {
        return Ok(false);
    }
    let Some(tracked) = state.tracked_runs.iter().find(|t| {
        t.run_id == planned.evidence.run_id
            && t.stage == "coding"
            && t.drive_state == ThreadDriveState::Driving
            && t.target_id == planned.target_id
    }) else {
        return Ok(false);
    };
    let mut record = ExpediterActionRecord {
        fingerprint: planned.fingerprint.clone(),
        run_id: tracked.run_id.clone(),
        identifier: tracked.identifier.clone(),
        target_id: tracked.target_id.clone(),
        pr_url: tracked.pr_url.clone(),
        action: ExpediterActionKind::NudgeOrInspect,
        outcome: order_up_core::expediter::ExpediterActionOutcome::Executed,
        detail: "Recorded a local stall inspection. No worker message sent.".to_owned(),
        spawned_run_id: None,
        recorded_at: now,
    };
    record.sanitize_display_fields();
    record.validate()?;
    let outcome =
        record_expediter_stall_inspection(conn, &planned.evidence, &planned.events).await?;
    if !matches!(outcome, ExpediterStallInspectionOutcome::Recorded { .. }) {
        return Ok(false);
    }
    state.cooldowns.insert(planned.fingerprint.clone(), now);
    if !state.record_actions_for_sweep(state.sweep_seq, now, vec![record]) {
        return Err(
            OrderUpError::InvalidData("Inconsistent stall inspection audit".to_owned()).into(),
        );
    }
    Ok(true)
}
