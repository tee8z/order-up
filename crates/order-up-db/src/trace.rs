//! Read-only projection for a sampled grade. Raw harness rows never leave SQLite.

use order_up_core::scorers::resolve_run_scoped_identity;
use order_up_core::{OrderUpError, Result};
use serde::Serialize;
use sha2::{Digest, Sha256};
use sqlx::{FromRow, SqliteConnection};

use crate::scorers::has_table;

const EVENT_LIMIT: usize = 128;
const SESSION_LIMIT: usize = 32;
const TURN_LIMIT: usize = 128;

/// The server derives repository and forge from the selected registry profile.
pub struct TraceScope<'a> {
    pub target_id: &'a str,
    pub repository: &'a str,
    pub forge_authority: &'a str,
    pub run_id: &'a str,
    pub score_id: &'a str,
}

#[derive(Debug, Serialize)]
pub struct ExecutionTrace {
    trace_id: String,
    attempt: i64,
    role: &'static str,
    retries: i64,
    timeline: Vec<TraceEvent>,
    timeline_truncated: bool,
    sessions: Vec<TraceSession>,
    sessions_truncated: bool,
    turn_refs: Vec<TurnReference>,
    turn_refs_truncated: bool,
    friction: Vec<crate::exit_interviews::FrictionItem>,
}

#[derive(Debug, Serialize)]
struct TraceEvent {
    attempt: i64,
    role: &'static str,
    at: Option<String>,
    kind: String,
    tool: Option<&'static str>,
    status: &'static str,
    error_class: Option<&'static str>,
    evidence_id: String,
}

#[derive(Debug, Serialize, FromRow)]
struct TraceSession {
    attempt: i64,
    role: String,
    duration_secs: Option<i64>,
    tool_calls: i64,
    tool_errors: i64,
}

#[derive(FromRow)]
struct Grade {
    attempt: i64,
    role: String,
    pr_url: Option<String>,
    repository: Option<String>,
    forge_authority: Option<String>,
}

fn db_error(err: sqlx::Error) -> OrderUpError {
    OrderUpError::Database(err.to_string())
}

pub(crate) async fn read_trace_sql(
    conn: &mut SqliteConnection,
    scope: &TraceScope<'_>,
) -> Result<Option<ExecutionTrace>> {
    if !has_table(conn, "post_run_quality_scores").await?
        || !has_table(conn, "run_provenance").await?
    {
        return Ok(None);
    }
    let grade = sqlx::query_as::<_, Grade>(
        "SELECT q.attempt, q.role,
                CASE WHEN trim(q.forge_authority) != '' THEN r.pr_url END AS pr_url,
                p.repository, p.forge_authority
         FROM post_run_quality_scores q JOIN runs r ON r.id=q.run_id AND r.target_id=q.target_id
         LEFT JOIN run_provenance p ON p.run_id=r.id
         WHERE q.id=? AND q.run_id=? AND q.target_id=? AND q.status='scored'
           AND q.attempt BETWEEN 1 AND r.attempt
           AND lower(trim(q.repository))=lower(?) AND lower(trim(q.forge_authority))=?
           AND (p.run_id IS NULL OR p.target_id=r.target_id)",
    )
    .bind(scope.score_id)
    .bind(scope.run_id)
    .bind(scope.target_id)
    .bind(scope.repository)
    .bind(scope.forge_authority)
    .fetch_optional(&mut *conn)
    .await
    .map_err(db_error)?;
    let Some(grade) = grade else { return Ok(None) };
    // A local score can only use the creation-time identity. Never fall
    // back to a PR URL or return an unverified URL in the projection.
    let provenance = grade.repository.zip(grade.forge_authority);
    let Some((repo, forge)) =
        resolve_run_scoped_identity(provenance.as_ref(), grade.pr_url.as_deref())
    else {
        return Ok(None);
    };
    if forge != scope.forge_authority || !repo.eq_ignore_ascii_case(scope.repository) {
        return Ok(None);
    }

    let (mut turn_refs, turn_refs_truncated, supporting) =
        read_turn_refs(conn, scope, grade.attempt, &grade.role).await?;
    let mut timeline = read_events(conn, scope.run_id, grade.attempt).await?;
    let timeline_truncated = timeline.len() > EVENT_LIMIT;
    timeline.truncate(EVENT_LIMIT);
    timeline.reverse();
    let mut sessions = read_sessions(conn, scope, grade.attempt).await?;
    let sessions_truncated = sessions.len() > SESSION_LIMIT;
    sessions.truncate(SESSION_LIMIT);
    sessions.reverse();
    // Read friction last, on the same authorized snapshot and grade.
    let mut friction = crate::exit_interviews::trace_friction_sql(
        conn,
        scope.target_id,
        scope.run_id,
        grade.attempt,
        &grade.role,
    )
    .await?;
    // Never signal a withheld interview by changing the visible reference
    // list. Local fork evidence uses UUIDs and has no worker turn.
    if let Some(id) = friction
        .first()
        .map(|n| &n.evidence_id)
        .filter(|id| id.len() == 64)
    {
        if !turn_refs.iter().any(|t| t.evidence_id == *id) {
            if let Some(reference) = supporting.filter(|t| t.evidence_id == *id) {
                turn_refs.truncate(TURN_LIMIT - 1);
                turn_refs.push(reference);
            } else {
                friction.clear();
            }
        }
    }
    Ok(Some(ExecutionTrace {
        trace_id: scope.run_id.to_owned(),
        attempt: grade.attempt,
        role: safe_name(
            &grade.role,
            &["implement", "review", "second-review", "advisor", "recon"],
        ),
        retries: grade.attempt - 1,
        timeline,
        timeline_truncated,
        sessions,
        sessions_truncated,
        turn_refs,
        turn_refs_truncated,
        friction,
    }))
}

#[derive(Debug, Serialize)]
struct TurnReference {
    trace_id: String,
    attempt: String,
    role: &'static str,
    turn_ref: String,
    evidence_id: String,
}

pub(crate) fn turn_digest(run: &str, attempt: i64, turn: &str) -> String {
    let key = format!("buzz-turn-v1:{run}:{attempt}:implement:{turn}");
    format!("{:x}", Sha256::digest(key))
}

/// Match the Ghost Kitchen NIP-JE identifier alphabet and decimal attempt
/// encoding. The digest is a correlation key, never a transcript capability.
fn turn_reference(run: &str, attempt: i64, turn_ref: String) -> Option<TurnReference> {
    let turn = uuid::Uuid::parse_str(&turn_ref).ok()?;
    if turn.get_version_num() != 4 || turn.to_string() != turn_ref {
        return None;
    }
    let evidence_id = turn_digest(run, attempt, &turn_ref);
    Some(TurnReference {
        trace_id: run.to_owned(),
        attempt: attempt.to_string(),
        role: "implement",
        turn_ref,
        evidence_id,
    })
}

async fn read_turn_refs(
    conn: &mut SqliteConnection,
    scope: &TraceScope<'_>,
    attempt: i64,
    role: &str,
) -> Result<(Vec<TurnReference>, bool, Option<TurnReference>)> {
    let run = scope.run_id;
    if role != "implement"
        || run.is_empty()
        || run.len() > 64
        || !run
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.' | b'-'))
        || !has_table(conn, "job_turn_usage").await?
        || !has_table(conn, "session_usage").await?
    {
        return Ok((Vec::new(), false, None));
    }

    // Recheck the receiver's assignment before joining accounting rows. Valid
    // registry target IDs are already valid Buzz project IDs at launch.
    let session: Option<String> =
        sqlx::query_scalar("SELECT session FROM coding_sessions WHERE run_id=? AND attempt=?")
            .bind(run)
            .bind(attempt)
            .fetch_optional(&mut *conn)
            .await
            .map_err(db_error)?;
    let Some(session) = session else {
        return Ok((Vec::new(), false, None));
    };
    if !uuid::Uuid::parse_str(&session).is_ok_and(|id| !id.is_nil() && id.to_string() == session) {
        return Ok((Vec::new(), false, None));
    }

    let assignment = crate::controller_events::job_usage::verified_assignment(
        conn,
        run,
        attempt,
        &session,
        scope.repository,
        scope.target_id,
        None,
    )
    .await?;
    let Some((target, provider, model)) = assignment else {
        return Ok((Vec::new(), false, None));
    };
    if target != scope.target_id {
        return Ok((Vec::new(), false, None));
    }

    // The usage key includes the session. Group initial/final measurements
    // before limiting so a turn consumes just one slot.
    let mut ids: Vec<String> = sqlx::query_scalar(
        "SELECT j.turn_id FROM session_usage s JOIN job_turn_usage j ON j.session_usage_id=s.id
         WHERE s.id=? AND s.target_id=? AND s.run_id=? AND s.attempt=? AND s.role='implement'
           AND s.provider=? AND s.model=?
           AND j.turn_id GLOB '????????-????-4???-????-????????????'
           AND length(replace(j.turn_id,'-',''))=32
           AND j.turn_id NOT GLOB '*[^0-9a-f-]*'
         GROUP BY j.turn_id ORDER BY j.turn_id LIMIT ?",
    )
    .bind(format!("{run}:{attempt}:implement:{session}"))
    .bind(scope.target_id)
    .bind(run)
    .bind(attempt)
    .bind(provider)
    .bind(model)
    .bind(TURN_LIMIT as i64 + 1)
    .fetch_all(&mut *conn)
    .await
    .map_err(db_error)?;
    let truncated = ids.len() > TURN_LIMIT;
    ids.truncate(TURN_LIMIT);
    let refs = ids
        .into_iter()
        .filter_map(|id| turn_reference(run, attempt, id))
        .collect();
    // Fetch at most one extra candidate inside this snapshot. It is only
    // exposed when the verified final usage and authorized digest match.
    let supporting = if truncated && has_table(conn, "hosted_interviews").await? {
        let turn: Option<String> = sqlx::query_scalar(
            "SELECT final_turn FROM hosted_current WHERE run_id=? AND attempt=? AND session=?
            AND result_hash IS NOT NULL AND final_turn IS NOT NULL",
        )
        .bind(run)
        .bind(attempt)
        .bind(&session)
        .fetch_optional(conn)
        .await
        .map_err(db_error)?;
        turn.and_then(|id| turn_reference(run, attempt, id))
    } else {
        None
    };
    Ok((refs, truncated, supporting))
}

async fn read_sessions(
    conn: &mut SqliteConnection,
    scope: &TraceScope<'_>,
    attempt: i64,
) -> Result<Vec<TraceSession>> {
    if !has_table(conn, "session_usage").await? {
        return Ok(Vec::new());
    }
    sqlx::query_as(
        "SELECT attempt, role, CASE WHEN duration_secs >= 0 THEN duration_secs END AS duration_secs,
                tool_calls, tool_errors FROM session_usage
         WHERE run_id=? AND target_id=? AND attempt BETWEEN 1 AND ?
           AND role IN ('implement','review','second-review','advisor','recon')
         ORDER BY attempt DESC, created_at DESC, id DESC LIMIT ?")
        .bind(scope.run_id).bind(scope.target_id).bind(attempt).bind(SESSION_LIMIT as i64 + 1)
        .fetch_all(conn).await.map_err(db_error)
}

#[derive(FromRow)]
struct Event {
    attempt: i64,
    seq: i64,
    at: Option<String>,
    source: String,
    kind: String,
    tool_name: Option<String>,
    status: Option<String>,
}

async fn read_events(
    conn: &mut SqliteConnection,
    run_id: &str,
    attempt: i64,
) -> Result<Vec<TraceEvent>> {
    if !has_table(conn, "attempt_events").await? {
        return Ok(Vec::new());
    }
    let rows = sqlx::query_as::<_, Event>(
        "SELECT attempt, seq, strftime('%Y-%m-%dT%H:%M:%fZ',ts) AS at, source, kind, tool_name, status
         FROM attempt_events WHERE run_id=? AND attempt BETWEEN 1 AND ?
           AND kind IN ('tool_call','tool_result','checkpoint','stage_pass','stage_fail','error','note')
         ORDER BY attempt DESC, seq DESC LIMIT ?")
        .bind(run_id).bind(attempt).bind(EVENT_LIMIT as i64 + 1)
        .fetch_all(conn).await.map_err(db_error)?;
    Ok(rows.into_iter().map(|row| row.project(run_id)).collect())
}

fn safe_name(raw: &str, names: &[&'static str]) -> &'static str {
    names
        .iter()
        .copied()
        .find(|name| name.eq_ignore_ascii_case(raw))
        .unwrap_or("other")
}

impl Event {
    fn project(self, run_id: &str) -> TraceEvent {
        let role = match self.source.as_str() {
            "paseo_tool" | "paseo_text" | "buzz_thread" => "implement",
            "verifier" | "lab_job" => "verify",
            "controller" | "mcp_checkpoint" | "sandbox" => "controller",
            _ => "unknown",
        };
        let tool = self.tool_name.as_deref().map(|raw| {
            safe_name(
                raw,
                &[
                    "bash",
                    "shell",
                    "exec_command",
                    "write_stdin",
                    "apply_patch",
                    "read",
                    "write",
                    "edit",
                    "grep",
                    "glob",
                    "read_file",
                    "list_files",
                    "search",
                    "quick",
                    "verification",
                    "regression-proof",
                    "fast",
                    "full",
                    "loop_guard",
                    "auto_recovery",
                ],
            )
        });
        let status = match self
            .status
            .as_deref()
            .unwrap_or_default()
            .to_ascii_lowercase()
            .as_str()
        {
            "timeout" | "timed_out" => "timeout",
            "denied" | "permission_denied" => "denied",
            "fail" | "failed" | "failure" | "error" => "failed",
            _ if matches!(self.kind.as_str(), "stage_fail" | "error") => "failed",
            "ok" | "pass" | "passed" | "success" | "completed" | "succeeded" => "success",
            "replayed" => "replayed",
            _ if self.kind == "stage_pass" => "success",
            "running" | "queued" | "pending" => "pending",
            "cancelled" | "canceled" => "cancelled",
            _ => "unknown",
        };
        let error_class = match status {
            "timeout" | "denied" => Some(status),
            "failed" if role == "verify" => Some("verification"),
            "failed" if self.kind.starts_with("tool_") => Some("tool"),
            "failed" => Some("execution"),
            _ => None,
        };
        let digest = Sha256::digest(format!(
            "attempt_event:{run_id}:{}:{}",
            self.attempt, self.seq
        ));
        TraceEvent {
            attempt: self.attempt,
            role,
            at: self.at,
            kind: self.kind,
            tool,
            status,
            error_class,
            evidence_id: format!("{digest:x}"),
        }
    }
}
