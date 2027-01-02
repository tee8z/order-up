//! Non-blocking, sampled post-run quality scorer sweep runner (`LAB-114`).
//!
//! Runs read-only LLM-as-a-judge evaluations asynchronously after completed and
//! stopped runs outside the merge path. Every judge dispatch is atomically claimed
//! in SQLite (with UTC-day invocation and USD spend-cap reservation) before calling
//! Paseo, uses an allowlisted read-only mode in an isolated scratch directory, and
//! recovers/stops/archives orphaned agents on timeout, cancellation, or restart.

#![cfg_attr(
    not(test),
    deny(clippy::unwrap_used, clippy::expect_used, clippy::panic)
)]

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::{LazyLock, Mutex as StdMutex};
use std::time::{Duration, Instant, SystemTime};

use anyhow::Result;
use order_up_adapters::paseo::{LaunchStructuredTurnRequest, Paseo};
use order_up_core::config::{ProjectRegistry, TargetProfile};
use order_up_core::forge::PrRef;
use order_up_core::format_utc_seconds;
use order_up_core::scorers::{
    is_allowed_read_only_judge_mode, parse_judge_response, sanitize_bounded, should_sample_run,
    JudgeUsage, ParsedJudgeVerdict, QualityEvidenceRef, QualityScoreStatus, QualityScorerRubric,
    RecordQualityScoreRequest, MAX_SCORE_EVIDENCE_REFS,
};
use order_up_db::{
    ClaimQualityScoreDispatchRequest, ClaimQualityScoreOutcome,
    FinalizeQualityScoreDispatchRequest, FinalizeQualityScoreOutcome, OrderUpWriteDb,
    QualityScorerCandidate,
};
use serde_json::json;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

/// Default lookback window (hours) scanned by each post-run quality scorer sweep.
pub const DEFAULT_SCORER_SWEEP_LOOKBACK_HOURS: i64 = 72;

/// Maximum candidate runs inspected per opted-in target during one sweep pass.
pub const MAX_SCORER_CANDIDATES_PER_TARGET: i64 = 40;

/// Best-effort timeout for post-turn judge telemetry capture and agent stop/archive cleanup.
const JUDGE_CLEANUP_TIMEOUT: Duration = Duration::from_secs(5);

/// Total time budget for pending-cleanup reconciliation at the start of a sweep so
/// shutdown/cancellation never stalls across many hanging lookups.
const RECONCILE_TOTAL_DEADLINE: Duration = Duration::from_secs(10);

/// Maximum pending cleanup items reconciled during one sweep pass.
const MAX_RECONCILE_ITEMS_PER_SWEEP: usize = 50;

/// Extra lease grace (seconds) beyond `timeout_secs` fencing active dispatches from
/// overlapping cleanup sweeps.
const LEASE_GRACE_SECS: i64 = 30;

/// Number of clean empty session lookups required before concluding an ambiguous
/// dispatch never created a Paseo session.
const MAX_EMPTY_CLEANUP_RECONCILE_ATTEMPTS: u32 = 3;

/// Delay (seconds) before re-probing an ambiguous dispatch after an empty session lookup
/// so concurrent sweeps cannot exhaust retries within one visibility gap.
const EMPTY_LOOKUP_RETRY_DELAY_SECS: i64 = 15;

/// Backoff (seconds) applied to a failing cleanup row so persistent errors cannot starve
/// newer recoverable orphaned agents across bounded sweeps.
const FAILED_CLEANUP_BACKOFF_SECS: i64 = 30;

/// Minimum age before an untracked `schema-*.json` file on disk (not in active memory and
/// not referenced by a pending DB row) is treated as a pre-claim crash leftover and removed.
const STALE_UNTRACKED_SCHEMA_AGE: Duration = Duration::from_secs(60);

/// Maximum tracked pending schema paths loaded in one stale-schema sweep query.
const MAX_TRACKED_SCHEMA_PATHS_QUERY: i64 = 1000;

/// Maximum directory entries inspected per sweep during stale untracked schema cleanup
/// so a huge backlog is drained incrementally without blocking shutdown.
const MAX_STALE_SCHEMA_SCAN_PER_SWEEP: usize = 128;

/// Short bounded cleanup window when a live judge turn is cancelled during shutdown.
const CANCELLED_TURN_CLEANUP_TIMEOUT: Duration = Duration::from_secs(2);

/// Maximum cached open directory-traversal streams across distinct scorer directories.
const MAX_CACHED_SCHEMA_SWEEP_STREAMS: usize = 16;

/// One step produced by a resumable directory traversal stream.
enum SchemaDirStep {
    Entry(Option<String>),
    End,
}

#[async_trait::async_trait]
trait SchemaDirStream: Send {
    async fn next_entry(&mut self) -> std::io::Result<SchemaDirStep>;
}

#[async_trait::async_trait]
trait SchemaDirOpener: Send + Sync {
    async fn open(&self, dir: &Path) -> std::io::Result<Box<dyn SchemaDirStream>>;
}

struct TokioSchemaDirStream {
    rd: tokio::fs::ReadDir,
}

#[async_trait::async_trait]
impl SchemaDirStream for TokioSchemaDirStream {
    async fn next_entry(&mut self) -> std::io::Result<SchemaDirStep> {
        match self.rd.next_entry().await? {
            Some(entry) => Ok(SchemaDirStep::Entry(
                entry.file_name().to_str().map(str::to_owned),
            )),
            None => Ok(SchemaDirStep::End),
        }
    }
}

struct TokioSchemaDirOpener;

#[async_trait::async_trait]
impl SchemaDirOpener for TokioSchemaDirOpener {
    async fn open(&self, dir: &Path) -> std::io::Result<Box<dyn SchemaDirStream>> {
        let rd = tokio::fs::read_dir(dir).await?;
        Ok(Box::new(TokioSchemaDirStream { rd }))
    }
}

/// In-process registry protecting actively prepared schema files from stale-file sweeping
/// during the brief window between `fs::write` and `claim_quality_score_dispatch`.
static ACTIVE_SCHEMA_PATHS: LazyLock<StdMutex<BTreeSet<PathBuf>>> =
    LazyLock::new(|| StdMutex::new(BTreeSet::new()));

type PendingNextEntryFuture = Pin<
    Box<dyn Future<Output = (Box<dyn SchemaDirStream>, std::io::Result<SchemaDirStep>)> + Send>,
>;

enum SchemaDirState {
    Idle(Box<dyn SchemaDirStream>),
    Reading(PendingNextEntryFuture),
}

/// Cancellation-safe resumable directory traversal handle paired with any entry whose
/// post-enumeration processing was interrupted by cancellation or deadline so the next
/// sweep resumes seamlessly without reopening the directory or skipping files.
struct ResumableSchemaDir {
    state: Option<SchemaDirState>,
    pending_name: Option<String>,
}

impl ResumableSchemaDir {
    fn new(stream: Box<dyn SchemaDirStream>) -> Self {
        Self {
            state: Some(SchemaDirState::Idle(stream)),
            pending_name: None,
        }
    }

    /// Cancellation-safe step: if dropped while `next_entry()` is pending (due to
    /// timeout or cancellation), the in-flight future stays owned by `self` and
    /// resumes on the next sweep without reopening or losing directory progress.
    async fn next_step(&mut self) -> std::io::Result<SchemaDirStep> {
        if matches!(self.state, Some(SchemaDirState::Idle(_))) {
            if let Some(SchemaDirState::Idle(mut stream)) = self.state.take() {
                let fut: PendingNextEntryFuture = Box::pin(async move {
                    let res = stream.next_entry().await;
                    (stream, res)
                });
                self.state = Some(SchemaDirState::Reading(fut));
            }
        }
        let fut = match self.state.as_mut() {
            Some(SchemaDirState::Reading(fut)) => fut,
            _ => unreachable!("ResumableSchemaDir state transitioned to Reading"),
        };
        let (stream, res) = fut.await;
        self.state = Some(SchemaDirState::Idle(stream));
        res
    }
}

/// In-process resumable directory traversal streams per scorer directory so bounded
/// stale-schema sweeps advance through arbitrarily large directories across sweeps
/// while charging every enumerated entry against the per-sweep work budget.
static SCHEMA_SWEEP_STREAMS: LazyLock<tokio::sync::Mutex<BTreeMap<PathBuf, ResumableSchemaDir>>> =
    LazyLock::new(|| tokio::sync::Mutex::new(BTreeMap::new()));

/// RAII cleanup guard ensuring temporary JSON Schema files are tracked while active
/// and removed on normal return, error, timeout, or cancellation.
struct TempSchemaGuard {
    path: PathBuf,
}

impl TempSchemaGuard {
    fn new(path: PathBuf) -> Self {
        if let Ok(mut guard) = ACTIVE_SCHEMA_PATHS.lock() {
            guard.insert(path.clone());
        }
        Self { path }
    }
}

impl Drop for TempSchemaGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.path);
        if let Ok(mut guard) = ACTIVE_SCHEMA_PATHS.lock() {
            guard.remove(&self.path);
        }
    }
}

#[derive(Clone)]
struct SweepTiming {
    turn_timeout: Option<Duration>,
    reconcile_deadline: Duration,
    empty_lookup_retry_delay_secs: i64,
    failed_cleanup_backoff_secs: i64,
    stale_untracked_schema_age: Duration,
    max_stale_schema_scan: usize,
    #[cfg(test)]
    schema_scan_step_delay: Option<Duration>,
    #[cfg(test)]
    schema_scan_started: Option<std::sync::Arc<tokio::sync::Notify>>,
    #[cfg(test)]
    schema_dir_opener: Option<std::sync::Arc<dyn SchemaDirOpener>>,
}

impl Default for SweepTiming {
    fn default() -> Self {
        Self {
            turn_timeout: None,
            reconcile_deadline: RECONCILE_TOTAL_DEADLINE,
            empty_lookup_retry_delay_secs: EMPTY_LOOKUP_RETRY_DELAY_SECS,
            failed_cleanup_backoff_secs: FAILED_CLEANUP_BACKOFF_SECS,
            stale_untracked_schema_age: STALE_UNTRACKED_SCHEMA_AGE,
            max_stale_schema_scan: MAX_STALE_SCHEMA_SCAN_PER_SWEEP,
            #[cfg(test)]
            schema_scan_step_delay: None,
            #[cfg(test)]
            schema_scan_started: None,
            #[cfg(test)]
            schema_dir_opener: None,
        }
    }
}

/// Resolves the authoritative repository for a historical candidate run before dispatch
/// or persistence, failing closed if run-time provenance (creation-time `run_provenance`,
/// historical PR URL, `verification_phase_telemetry`, `land_queue`, or prior scores) is
/// missing, unparseable, or disagrees with the target's current repository mapping.
fn resolve_candidate_repository(
    candidate: &QualityScorerCandidate,
    profile: &TargetProfile,
) -> Option<(String, String)> {
    let current_repo = profile.repository.trim();
    if current_repo.is_empty() {
        return None;
    }
    let trusted_authority = profile.trusted_forge_authority();
    let expected_rp_auth = trusted_authority.as_deref().unwrap_or("");
    for recorded_auth in &candidate.provenance_forge_authorities {
        if !recorded_auth.eq_ignore_ascii_case(expected_rp_auth) {
            return None;
        }
    }
    for prov_repo in &candidate.provenance_repositories {
        if !prov_repo.eq_ignore_ascii_case(current_repo) {
            return None;
        }
    }
    let mut forge_qualified_sources = usize::from(
        !candidate.provenance_forge_authorities.is_empty()
            && !candidate.provenance_repositories.is_empty(),
    );
    if let Some(raw_url) = candidate
        .pr_url
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        if let Some(expected_auth) = trusted_authority.as_deref() {
            let pr = PrRef::parse(raw_url)?;
            let repo = pr.repo();
            if !repo
                .authority()
                .as_str()
                .eq_ignore_ascii_case(expected_auth)
                || !repo.path().as_str().eq_ignore_ascii_case(current_repo)
            {
                return None;
            }
            forge_qualified_sources += 1;
        }
        // When `trusted_authority` is `None` (local/non-web remote), the URL is
        // unverified and contributes no positive provenance.
    }
    if trusted_authority.is_some() {
        // Web-forge targets require forge-qualified evidence (`run_provenance` with
        // matching authority or verified PR URL) so slug-only legacy records cannot
        // cross a same-slug forge reassignment.
        if forge_qualified_sources == 0 {
            return None;
        }
    } else if candidate.provenance_repositories.is_empty() {
        return None;
    }
    Some((
        current_repo.to_owned(),
        expected_rp_auth.to_ascii_lowercase(),
    ))
}

/// Summary counts produced by one post-run quality scorer sweep pass.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct QualityScorerSweepReport {
    pub targets_checked: usize,
    pub scored: usize,
    pub skipped: usize,
    pub invalid: usize,
    pub unavailable: usize,
    pub already_recorded: usize,
    pub cleanups_reconciled: usize,
}

/// JSON Schema enforced on read-only post-run quality judge structured turns.
pub fn quality_scorer_output_schema_json(rubric: &QualityScorerRubric) -> serde_json::Value {
    let labels: Vec<serde_json::Value> = rubric
        .labels
        .iter()
        .map(|l| serde_json::Value::String(l.label.clone()))
        .collect();
    json!({
        "$schema": "http://json-schema.org/draft-07/schema#",
        "type": "object",
        "additionalProperties": false,
        "required": ["label", "reason"],
        "properties": {
            "label": {
                "type": "string",
                "enum": labels
            },
            "score": {
                "type": ["number", "null"],
                "minimum": 0.0,
                "maximum": 1.0
            },
            "reason": {
                "type": "string",
                "minLength": 1,
                "maxLength": 512
            },
            "evidence_refs": {
                "type": "array",
                "maxItems": MAX_SCORE_EVIDENCE_REFS,
                "items": {
                    "type": "object",
                    "additionalProperties": false,
                    "required": ["kind", "ref_id"],
                    "properties": {
                        "kind": { "type": "string", "minLength": 1, "maxLength": 48 },
                        "ref_id": { "type": "string", "minLength": 1, "maxLength": 160 },
                        "attempt": { "type": ["integer", "null"] },
                        "role": { "type": ["string", "null"], "maxLength": 48 },
                        "turn_id": { "type": ["string", "null"], "maxLength": 160 },
                        "note": { "type": ["string", "null"], "maxLength": 160 }
                    }
                }
            }
        }
    })
}

fn build_judge_prompt(
    target_id: &str,
    profile: &TargetProfile,
    candidate: &QualityScorerCandidate,
    rubric: &QualityScorerRubric,
) -> String {
    let label_lines: Vec<String> = rubric
        .labels
        .iter()
        .map(|l| format!("- `{}` (score={:.2}): {}", l.label, l.score, l.description))
        .collect();
    let evidence_json =
        serde_json::to_string_pretty(&candidate.evidence_refs).unwrap_or_else(|_| "[]".to_owned());
    let summary_excerpt = sanitize_bounded(&candidate.summary, 400);
    let title_excerpt = sanitize_bounded(&candidate.title, 160);
    format!(
        "You are a read-only post-run quality scorer evaluating one completed or stopped coding run.\n\
         Do NOT modify files, run mutating commands, or propose PR actions. Grade strictly from the\n\
         sanitized run evidence below and respond with JSON matching the required schema.\n\n\
         Rubric: `{}` (version `{}`)\n\
         Passing score: {:.2}\n\
         Criteria: {}\n\
         Allowed discrete labels:\n{}\n\n\
         Run evidence:\n\
         - target_id: `{}`\n\
         - repository: `{}`\n\
         - run_id: `{}`\n\
         - identifier: `{}`\n\
         - title: `{}`\n\
         - terminal_stage: `{}`\n\
         - attempt_count: {}\n\
         - evidence_state: `{}`\n\
         - coder: {} / {}\n\
         - diff_stats: files_changed={:?}, insertions={:?}, deletions={:?}\n\
         - tool_churn: tool_calls={:?}, tool_errors={:?}, repeated_file_reads={:?}\n\
         - review_rounds: {}, verifier_rounds: {}, verifier_failures: {}\n\
         - needs_owner_transitions: {}\n\
         - run_summary: `{}`\n\
         - evidence_refs:\n{}\n\n\
         Return a JSON object with `label` (one of the allowed discrete labels), optional `score`\n\
         matching that label's rubric score, concise non-empty `reason` (<= 512 chars), and optional\n\
         safe `evidence_refs` citing the provided IDs.",
        rubric.id,
        rubric.version,
        rubric.passing_score,
        rubric.description,
        label_lines.join("\n"),
        target_id,
        profile.repository,
        candidate.run_id,
        candidate.identifier,
        title_excerpt,
        candidate.stage,
        candidate.attempt,
        candidate.evidence_state().as_str(),
        candidate.coder_provider.as_deref().unwrap_or("unknown"),
        candidate.coder_model.as_deref().unwrap_or("unknown"),
        candidate.files_changed,
        candidate.insertions,
        candidate.deletions,
        candidate.tool_calls,
        candidate.tool_errors,
        candidate.repeated_file_reads,
        candidate.review_round_count,
        candidate.verifier_round_count,
        candidate.verifier_fail_count,
        candidate.needs_owner_transitions,
        summary_excerpt,
        evidence_json,
    )
}

fn merge_evidence_refs(
    base: &[QualityEvidenceRef],
    extra: &[QualityEvidenceRef],
) -> Vec<QualityEvidenceRef> {
    let mut out = Vec::new();
    let mut seen: BTreeSet<(String, String)> = BTreeSet::new();
    for item in base.iter().chain(extra.iter()) {
        if out.len() >= MAX_SCORE_EVIDENCE_REFS {
            break;
        }
        if let Some(clean) = item.sanitized() {
            let key = (clean.kind.clone(), clean.ref_id.clone());
            if seen.insert(key) {
                out.push(clean);
            }
        }
    }
    out
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CleanupOutcome {
    /// Known or discovered agent(s) were stopped/archived cleanly.
    Cleaned,
    /// `review_sessions` succeeded cleanly but returned zero visible agents;
    /// keep ambiguous launches pending under the retry policy rather than declaring success.
    EmptyLookup,
    /// Lookup, stop, or archive failed or timed out; keep pending for retry.
    Failed,
    /// Sweep cancellation or total reconciliation deadline fired; abort reconciliation promptly.
    CancelledOrDeadline,
}

async fn run_bounded_paseo_call<T, Fut>(
    cancel: &CancellationToken,
    deadline: Instant,
    fut: Fut,
) -> std::result::Result<order_up_adapters::AdapterResult<T>, CleanupOutcome>
where
    Fut: std::future::Future<Output = order_up_adapters::AdapterResult<T>>,
{
    let remaining = deadline.saturating_duration_since(Instant::now());
    if cancel.is_cancelled() || remaining.is_zero() {
        return Err(CleanupOutcome::CancelledOrDeadline);
    }
    let per_call = JUDGE_CLEANUP_TIMEOUT.min(remaining);
    tokio::select! {
        biased;
        _ = cancel.cancelled() => Err(CleanupOutcome::CancelledOrDeadline),
        res = tokio::time::timeout(per_call, fut) => match res {
            Ok(inner) => Ok(inner),
            Err(_) => {
                if Instant::now() >= deadline {
                    Err(CleanupOutcome::CancelledOrDeadline)
                } else {
                    Err(CleanupOutcome::Failed)
                }
            }
        }
    }
}

/// Removes an abandoned session-specific schema file if its path is strictly inside
/// `scorer_dir` and matches `schema-*.json`.
async fn remove_abandoned_schema_file(scorer_dir: &Path, schema_path: Option<&str>) {
    let Some(raw) = schema_path.map(str::trim).filter(|s| !s.is_empty()) else {
        return;
    };
    let path = Path::new(raw);
    let is_owned_schema = path.parent() == Some(scorer_dir)
        && path
            .file_name()
            .and_then(|n| n.to_str())
            .is_some_and(|n| n.starts_with("schema-") && n.ends_with(".json"));
    if is_owned_schema {
        let _ = tokio::fs::remove_file(path).await;
    }
}

/// Stops (when `stop_first` is true) and archives all ephemeral judge agents matching
/// `known_agent_id` or the pre-assigned `(judge_run_uuid, judge_session_uuid)` labels.
async fn cleanup_judge_agents(
    paseo: &dyn Paseo,
    known_agent_id: Option<Uuid>,
    judge_run_uuid: Uuid,
    judge_session_uuid: Uuid,
    stop_first: bool,
    cancel: &CancellationToken,
    deadline: Instant,
) -> CleanupOutcome {
    let mut ids: BTreeSet<Uuid> = BTreeSet::new();
    if let Some(aid) = known_agent_id {
        ids.insert(aid);
    } else {
        match run_bounded_paseo_call(
            cancel,
            deadline,
            paseo.review_sessions(judge_run_uuid, judge_session_uuid),
        )
        .await
        {
            Ok(Ok(found)) => {
                for raw in found {
                    if let Ok(parsed) = Uuid::parse_str(raw.trim()) {
                        ids.insert(parsed);
                    }
                }
                if ids.is_empty() {
                    return CleanupOutcome::EmptyLookup;
                }
            }
            Ok(Err(_)) => return CleanupOutcome::Failed,
            Err(outcome) => return outcome,
        }
    }

    let mut all_ok = true;
    for aid in ids {
        if stop_first {
            match run_bounded_paseo_call(cancel, deadline, paseo.stop_agent(aid)).await {
                Ok(Ok(())) => {}
                Ok(Err(_)) => all_ok = false,
                Err(CleanupOutcome::CancelledOrDeadline) => {
                    return CleanupOutcome::CancelledOrDeadline;
                }
                Err(_) => all_ok = false,
            }
        }
        match run_bounded_paseo_call(cancel, deadline, paseo.archive_agent(aid)).await {
            Ok(Ok(())) => {}
            Ok(Err(_)) => all_ok = false,
            Err(CleanupOutcome::CancelledOrDeadline) => {
                return CleanupOutcome::CancelledOrDeadline;
            }
            Err(_) => all_ok = false,
        }
    }
    if all_ok {
        CleanupOutcome::Cleaned
    } else {
        CleanupOutcome::Failed
    }
}

/// Sweeps stale untracked `schema-*.json` files left behind by a crash between
/// schema creation and DB claim, strictly bounded by `cancel`, the remaining
/// reconciliation `deadline`, and `timing.max_stale_schema_scan` so shutdown never
/// stalls and large backlogs drain incrementally across sweeps.
async fn sweep_untracked_stale_schema_files(
    db: &OrderUpWriteDb,
    scorer_dir: &Path,
    cancel: &CancellationToken,
    deadline: Instant,
    timing: &SweepTiming,
) {
    let remaining_now = || deadline.saturating_duration_since(Instant::now());
    let rem = remaining_now();
    if cancel.is_cancelled() || rem.is_zero() {
        return;
    }

    let (tracked_db, truncated) = tokio::select! {
        biased;
        _ = cancel.cancelled() => return,
        res = tokio::time::timeout(rem, db.list_active_scorer_schema_paths(MAX_TRACKED_SCHEMA_PATHS_QUERY)) => {
            match res {
                Ok(Ok(pair)) => pair,
                Ok(Err(err)) => {
                    tracing::warn!(
                        error = %err,
                        "order-up-controller: failed to list tracked scorer schema paths; skipping stale file sweep"
                    );
                    return;
                }
                Err(_) => return,
            }
        }
    };
    if truncated {
        tracing::warn!(
            limit = MAX_TRACKED_SCHEMA_PATHS_QUERY,
            "order-up-controller: pending scorer schema table exceeded safety bound; deferring untracked file sweep"
        );
        return;
    }

    let active_mem: BTreeSet<PathBuf> = ACTIVE_SCHEMA_PATHS
        .lock()
        .map(|g| g.clone())
        .unwrap_or_default();

    let rem = remaining_now();
    if cancel.is_cancelled() || rem.is_zero() {
        return;
    }

    // Resume an open directory traversal stream for this directory if one is parked
    // from a prior bounded sweep; otherwise open a fresh stream. Never enumerate up
    // front — every `next_entry()` call is charged directly against `max_scan`.
    let existing_stream = {
        let mut streams = SCHEMA_SWEEP_STREAMS.lock().await;
        streams.remove(scorer_dir)
    };
    let mut resumable = match existing_stream {
        Some(resumable) => resumable,
        None => {
            #[cfg(test)]
            let opener: std::sync::Arc<dyn SchemaDirOpener> = timing
                .schema_dir_opener
                .clone()
                .unwrap_or_else(|| std::sync::Arc::new(TokioSchemaDirOpener));
            #[cfg(not(test))]
            let opener = TokioSchemaDirOpener;

            let stream = tokio::select! {
                biased;
                _ = cancel.cancelled() => return,
                res = tokio::time::timeout(rem, opener.open(scorer_dir)) => match res {
                    Ok(Ok(stream)) => stream,
                    _ => return,
                }
            };
            ResumableSchemaDir::new(stream)
        }
    };

    let now_sys = SystemTime::now();
    let max_scan = timing.max_stale_schema_scan.max(1);
    let mut keep_stream = true;

    for _ in 0..max_scan {
        let rem = remaining_now();
        if cancel.is_cancelled() || rem.is_zero() {
            break;
        }

        let name = if let Some(pending) = resumable.pending_name.take() {
            pending
        } else {
            tokio::select! {
                biased;
                _ = cancel.cancelled() => {
                    // `next_step()` owns the in-flight future in `SchemaDirState::Reading`;
                    // keep the handle parked so the next sweep resumes without reopening.
                    break;
                }
                res = tokio::time::timeout(rem, resumable.next_step()) => match res {
                    Ok(Ok(SchemaDirStep::Entry(Some(name)))) => name,
                    Ok(Ok(SchemaDirStep::Entry(None))) => continue,
                    Ok(Ok(SchemaDirStep::End)) | Ok(Err(_)) => {
                        keep_stream = false;
                        break;
                    }
                    Err(_) => {
                        // Deadline expired while waiting for the next directory entry;
                        // retain the in-flight stream so traversal resumes on the next sweep.
                        break;
                    }
                }
            }
        };

        #[cfg(test)]
        {
            if let Some(ref notify) = timing.schema_scan_started {
                notify.notify_waiters();
            }
            if let Some(step_delay) = timing.schema_scan_step_delay {
                let rem_step = remaining_now();
                if cancel.is_cancelled() || rem_step.is_zero() {
                    resumable.pending_name = Some(name);
                    break;
                }
                tokio::select! {
                    biased;
                    _ = cancel.cancelled() => {
                        resumable.pending_name = Some(name);
                        break;
                    }
                    res = tokio::time::timeout(rem_step, tokio::time::sleep(step_delay)) => {
                        if res.is_err() {
                            resumable.pending_name = Some(name);
                            break;
                        }
                    }
                }
            }
        }

        let is_schema = name.starts_with("schema-") && name.ends_with(".json");
        if !is_schema {
            continue;
        }
        let path = scorer_dir.join(&name);
        if active_mem.contains(&path) {
            continue;
        }
        let path_str = path.to_string_lossy();
        if tracked_db.contains(path_str.as_ref()) {
            continue;
        }
        let is_stale = if timing.stale_untracked_schema_age.is_zero() {
            true
        } else {
            let rem_meta = remaining_now();
            if cancel.is_cancelled() || rem_meta.is_zero() {
                resumable.pending_name = Some(name);
                break;
            }
            let meta = tokio::select! {
                biased;
                _ = cancel.cancelled() => {
                    resumable.pending_name = Some(name);
                    break;
                }
                res = tokio::time::timeout(rem_meta, tokio::fs::metadata(&path)) => match res {
                    Ok(Ok(m)) => m,
                    Ok(Err(_)) => continue,
                    Err(_) => {
                        resumable.pending_name = Some(name);
                        break;
                    }
                }
            };
            meta.modified()
                .ok()
                .and_then(|mtime| now_sys.duration_since(mtime).ok())
                .is_some_and(|age| age >= timing.stale_untracked_schema_age)
        };
        if is_stale {
            let rem_rm = remaining_now();
            if cancel.is_cancelled() || rem_rm.is_zero() {
                resumable.pending_name = Some(name);
                break;
            }
            let rm_res = tokio::select! {
                biased;
                _ = cancel.cancelled() => {
                    resumable.pending_name = Some(name);
                    break;
                }
                res = tokio::time::timeout(rem_rm, tokio::fs::remove_file(&path)) => res,
            };
            if rm_res.is_err() {
                resumable.pending_name = Some(name);
                break;
            }
        }
    }

    if keep_stream {
        let mut streams = SCHEMA_SWEEP_STREAMS.lock().await;
        if streams.len() >= MAX_CACHED_SCHEMA_SWEEP_STREAMS && !streams.contains_key(scorer_dir) {
            if let Some(oldest) = streams.keys().next().cloned() {
                streams.remove(&oldest);
            }
        }
        streams.insert(scorer_dir.to_path_buf(), resumable);
    }
}

/// Atomically claims and reconciles due `cleanup_pending = 1` rows one at a time,
/// enforcing lease ownership, retry spacing for empty lookups, backoff for failing rows,
/// bounded shutdown cancellation, and stale pre-claim schema cleanup.
async fn reconcile_pending_scorer_cleanups(
    db: &OrderUpWriteDb,
    paseo: &dyn Paseo,
    scorer_dir: &Path,
    cancel: &CancellationToken,
    timing: &SweepTiming,
) -> usize {
    if cancel.is_cancelled() {
        return 0;
    }
    let deadline = Instant::now() + timing.reconcile_deadline;
    let reconciler_owner = format!("reconcile-{}", Uuid::new_v4());
    let claim_ttl_secs =
        (timing.reconcile_deadline.as_secs().max(5) as i64).saturating_add(LEASE_GRACE_SECS);

    let mut reconciled = 0usize;
    for _ in 0..MAX_RECONCILE_ITEMS_PER_SWEEP {
        if cancel.is_cancelled() || Instant::now() >= deadline {
            break;
        }
        let item = match db
            .claim_next_pending_scorer_cleanup(reconciler_owner.clone(), claim_ttl_secs)
            .await
        {
            Ok(Some(item)) => item,
            Ok(None) => break,
            Err(err) => {
                tracing::warn!(
                    error = %err,
                    "order-up-controller: failed to claim pending scorer cleanup"
                );
                break;
            }
        };
        remove_abandoned_schema_file(scorer_dir, item.schema_path.as_deref()).await;
        let Ok(run_uuid) = Uuid::parse_str(item.judge_run_uuid.trim()) else {
            let _ = db
                .mark_scorer_cleanup_complete(item.id, reconciler_owner.clone())
                .await;
            continue;
        };
        let Ok(session_uuid) = Uuid::parse_str(item.judge_session_id.trim()) else {
            let _ = db
                .mark_scorer_cleanup_complete(item.id, reconciler_owner.clone())
                .await;
            continue;
        };
        match cleanup_judge_agents(paseo, None, run_uuid, session_uuid, true, cancel, deadline)
            .await
        {
            CleanupOutcome::Cleaned => {
                if db
                    .mark_scorer_cleanup_complete(item.id, reconciler_owner.clone())
                    .await
                    .unwrap_or(false)
                {
                    reconciled += 1;
                }
            }
            CleanupOutcome::EmptyLookup => {
                if db
                    .record_empty_scorer_cleanup_lookup(
                        item.id,
                        reconciler_owner.clone(),
                        timing.empty_lookup_retry_delay_secs,
                        MAX_EMPTY_CLEANUP_RECONCILE_ATTEMPTS,
                    )
                    .await
                    .unwrap_or(false)
                {
                    reconciled += 1;
                }
            }
            CleanupOutcome::Failed => {
                let _ = db
                    .defer_failed_scorer_cleanup(
                        item.id,
                        reconciler_owner.clone(),
                        timing.failed_cleanup_backoff_secs,
                    )
                    .await;
            }
            CleanupOutcome::CancelledOrDeadline => {
                if cancel.is_cancelled() {
                    let _ = db
                        .release_scorer_cleanup_claim(item.id, reconciler_owner.clone())
                        .await;
                } else {
                    // Slow failing row consumed the reconciliation deadline; back it off so
                    // subsequent bounded sweeps reach newer recoverable orphaned agents.
                    let _ = db
                        .defer_failed_scorer_cleanup(
                            item.id,
                            reconciler_owner.clone(),
                            timing.failed_cleanup_backoff_secs,
                        )
                        .await;
                }
                break;
            }
        }
    }
    if !cancel.is_cancelled() && Instant::now() < deadline {
        sweep_untracked_stale_schema_files(db, scorer_dir, cancel, deadline, timing).await;
    }
    reconciled
}

/// Runs one non-blocking sweep of opted-in targets' post-run quality scorers.
///
/// Errors from individual judge invocations are persisted as `unavailable` / `invalid`
/// records rather than failing the sweep.
pub async fn run_quality_scorer_sweep(
    db: &OrderUpWriteDb,
    paseo: &dyn Paseo,
    registry: &ProjectRegistry,
    scratch_root: &Path,
    cancel: CancellationToken,
) -> Result<QualityScorerSweepReport> {
    run_quality_scorer_sweep_inner(
        db,
        paseo,
        registry,
        scratch_root,
        cancel,
        SweepTiming::default(),
    )
    .await
}

/// Execute one quality scorer sweep enforcing `agent_policy`'s provider `max_data_tier`
/// against each target's configured `data_tier`.
pub async fn run_quality_scorer_sweep_with_policy(
    db: &OrderUpWriteDb,
    paseo: &dyn Paseo,
    registry: &ProjectRegistry,
    scratch_root: &Path,
    cancel: CancellationToken,
    agent_policy: &crate::config::AgentPolicy,
) -> Result<QualityScorerSweepReport> {
    run_quality_scorer_sweep_inner_with_policy(
        db,
        paseo,
        registry,
        scratch_root,
        cancel,
        SweepTiming::default(),
        Some(agent_policy),
    )
    .await
}

async fn run_quality_scorer_sweep_inner(
    db: &OrderUpWriteDb,
    paseo: &dyn Paseo,
    registry: &ProjectRegistry,
    scratch_root: &Path,
    cancel: CancellationToken,
    timing: SweepTiming,
) -> Result<QualityScorerSweepReport> {
    run_quality_scorer_sweep_inner_with_policy(
        db,
        paseo,
        registry,
        scratch_root,
        cancel,
        timing,
        None,
    )
    .await
}

async fn run_quality_scorer_sweep_inner_with_policy(
    db: &OrderUpWriteDb,
    paseo: &dyn Paseo,
    registry: &ProjectRegistry,
    scratch_root: &Path,
    cancel: CancellationToken,
    timing: SweepTiming,
    agent_policy: Option<&crate::config::AgentPolicy>,
) -> Result<QualityScorerSweepReport> {
    let sweep_owner = format!("sweep-{}", Uuid::new_v4());
    let scorer_dir = scratch_root.join("quality-scorers");

    // Reconcile any orphaned judge agents & abandoned schema files from earlier
    // timeouts, cancels, or expired leases first (strictly bounded by cancel + deadline).
    let mut report = QualityScorerSweepReport {
        cleanups_reconciled: reconcile_pending_scorer_cleanups(
            db,
            paseo,
            &scorer_dir,
            &cancel,
            &timing,
        )
        .await,
        ..Default::default()
    };
    if cancel.is_cancelled() {
        return Ok(report);
    }

    let opted_in: Vec<(&String, &TargetProfile)> = registry
        .targets
        .iter()
        .filter(|(_, profile)| profile.scorers.enabled)
        .collect();
    if opted_in.is_empty() {
        return Ok(report);
    }

    let now = db.now();
    let since_iso =
        format_utc_seconds(now - time::Duration::hours(DEFAULT_SCORER_SWEEP_LOOKBACK_HOURS));

    tokio::fs::create_dir_all(&scorer_dir).await?;

    for (target_id, profile) in opted_in {
        if cancel.is_cancelled() {
            break;
        }
        report.targets_checked += 1;
        let cfg = &profile.scorers;
        if let Err(err) = cfg.validate() {
            tracing::warn!(
                target = %target_id,
                error = %err,
                "order-up-controller: invalid scorers config; skipping target"
            );
            continue;
        }
        if !is_allowed_read_only_judge_mode(&cfg.judge_mode) {
            tracing::warn!(
                target = %target_id,
                mode = %cfg.judge_mode,
                "order-up-controller: refusing non-read-only judge_mode"
            );
            continue;
        }
        let rubrics = cfg.effective_rubrics();
        let rubric_keys: Vec<(String, String)> = rubrics
            .iter()
            .map(|r| (r.id.clone(), r.version.clone()))
            .collect();
        let trusted_forge_authority = profile.trusted_forge_authority();
        // Fails closed (empty) on pre-0031 databases lacking `post_run_quality_scores`,
        // and filters verified repository provenance (including trusted forge authority)
        // + pending rubrics BEFORE LIMIT.
        let candidates = db
            .list_quality_scorer_candidates(
                target_id,
                &profile.repository,
                trusted_forge_authority.as_deref(),
                &since_iso,
                &rubric_keys,
                MAX_SCORER_CANDIDATES_PER_TARGET,
            )
            .await?;
        let config_digest = Some(profile.digest());

        for mut candidate in candidates {
            if cancel.is_cancelled() {
                break;
            }
            // Fail closed before dispatch or persistence when historical run provenance
            // (PR URL or durable SQLite repo/forge records) disagrees with the target's
            // current repository/forge mapping so target reassignment never leaks evidence.
            let Some((resolved_repository, resolved_forge_authority)) =
                resolve_candidate_repository(&candidate, profile)
            else {
                tracing::warn!(
                    target = %target_id,
                    run_id = %candidate.run_id,
                    profile_repo = %profile.repository,
                    pr_url = ?candidate.pr_url,
                    "order-up-controller: refusing to score run whose repository provenance disagrees with current target mapping"
                );
                continue;
            };
            if trusted_forge_authority.is_none() {
                // Never expose an unverified PR URL in judge prompts, summary excerpts, or API evidence.
                if let Some(unverified) = candidate.pr_url.take() {
                    let needle = unverified.trim();
                    if !needle.is_empty() {
                        let redact = |text: &str| {
                            let text_lc = text.to_ascii_lowercase();
                            let needle_lc = needle.to_ascii_lowercase();
                            let mut out = String::with_capacity(text.len());
                            let mut cursor = 0usize;
                            while let Some(rel) = text_lc[cursor..].find(&needle_lc) {
                                let start = cursor + rel;
                                out.push_str(&text[cursor..start]);
                                out.push_str("[redacted-unverified-url]");
                                cursor = start + needle_lc.len();
                            }
                            out.push_str(&text[cursor..]);
                            out
                        };
                        candidate.title = redact(&candidate.title);
                        candidate.summary = redact(&candidate.summary);
                    }
                }
                candidate.evidence_refs.retain(|r| r.kind != "pr");
            }
            let source_event = candidate.source_event();
            let evidence_state = candidate.evidence_state();
            let is_failed_run = matches!(
                candidate.stage.as_str(),
                "failed" | "closed" | "interrupted" | "cancelled"
            );

            for rubric in &rubrics {
                if cancel.is_cancelled() {
                    break;
                }
                if candidate
                    .existing_scorers
                    .contains(&(rubric.id.clone(), rubric.version.clone()))
                {
                    report.already_recorded += 1;
                    continue;
                }

                let base_req = |status: QualityScoreStatus,
                                label: Option<String>,
                                score: Option<f64>,
                                passed: Option<bool>,
                                reason: Option<String>,
                                evidence_refs: Vec<QualityEvidenceRef>,
                                judge_usage: JudgeUsage| {
                    RecordQualityScoreRequest {
                        id: format!("qs-{}", Uuid::new_v4()),
                        target_id: target_id.clone(),
                        repository: resolved_repository.clone(),
                        forge_authority: resolved_forge_authority.clone(),
                        run_id: candidate.run_id.clone(),
                        attempt: candidate.attempt,
                        role: "implement".to_owned(),
                        source_event: source_event.clone(),
                        scorer_id: rubric.id.clone(),
                        scorer_version: rubric.version.clone(),
                        status,
                        label,
                        score,
                        passing_score: rubric.passing_score,
                        passed,
                        reason,
                        evidence_state,
                        evidence_refs,
                        run_stage: candidate.stage.clone(),
                        work_type: Some("implement".to_owned()),
                        coder_provider: candidate.coder_provider.clone(),
                        coder_model: candidate.coder_model.clone(),
                        judge_provider: cfg.judge_provider.clone(),
                        judge_model: cfg.judge_model.clone(),
                        prompt_version: Some(rubric.version.clone()),
                        checkout_sha: candidate.head_sha.clone(),
                        config_digest: config_digest.clone(),
                        worker_revision: None,
                        judge_usage,
                    }
                };

                // Preflight outcomes (`dispatched = 0`, never consume daily invocation/spend budget).
                if is_failed_run && !rubric.include_failed_runs {
                    let req = base_req(
                        QualityScoreStatus::Skipped,
                        None,
                        None,
                        None,
                        Some("failed_runs_excluded".to_owned()),
                        candidate.evidence_refs.clone(),
                        JudgeUsage::default(),
                    );
                    if db.record_quality_score(req).await?.inserted {
                        report.skipped += 1;
                    }
                    continue;
                }

                let effective_rate = rubric.effective_sampling_rate(cfg.sampling_rate);
                if !should_sample_run(
                    target_id,
                    &candidate.run_id,
                    &rubric.id,
                    &rubric.version,
                    effective_rate,
                ) {
                    let req = base_req(
                        QualityScoreStatus::Skipped,
                        None,
                        None,
                        None,
                        Some("not_sampled".to_owned()),
                        candidate.evidence_refs.clone(),
                        JudgeUsage::default(),
                    );
                    if db.record_quality_score(req).await?.inserted {
                        report.skipped += 1;
                    }
                    continue;
                }

                let (Some(judge_provider), Some(judge_model)) = (
                    cfg.judge_provider
                        .as_deref()
                        .map(str::trim)
                        .filter(|s| !s.is_empty()),
                    cfg.judge_model
                        .as_deref()
                        .map(str::trim)
                        .filter(|s| !s.is_empty()),
                ) else {
                    let req = base_req(
                        QualityScoreStatus::Unavailable,
                        None,
                        None,
                        None,
                        Some("judge_model_not_configured".to_owned()),
                        candidate.evidence_refs.clone(),
                        JudgeUsage::default(),
                    );
                    if db.record_quality_score(req).await?.inserted {
                        report.unavailable += 1;
                    }
                    continue;
                };

                if let Some(policy) = agent_policy {
                    let scoped = policy.for_data_tier(profile.data_tier);
                    let resolved_judge = scoped
                        .resolve_provider_name(judge_provider)
                        .unwrap_or_else(|| judge_provider.to_owned());
                    if scoped.providers.contains_key(&resolved_judge)
                        && !scoped.allows_data_tier(&resolved_judge)
                    {
                        let req = base_req(
                            QualityScoreStatus::Unavailable,
                            None,
                            None,
                            None,
                            Some("judge_provider_data_tier_denied".to_owned()),
                            candidate.evidence_refs.clone(),
                            JudgeUsage::default(),
                        );
                        if db.record_quality_score(req).await?.inserted {
                            report.unavailable += 1;
                        }
                        continue;
                    }
                }

                // Fail closed when a daily USD spend cap is active (`!allow_uncapped_spend`)
                // and the execution boundary cannot enforce a hard per-turn USD limit (`dispatched = 0`).
                let effective_daily_spend_cap = cfg.effective_max_spend_usd_per_day();
                if effective_daily_spend_cap.is_some()
                    && !paseo.supports_structured_turn_cost_limit(judge_provider)
                {
                    let req = base_req(
                        QualityScoreStatus::Skipped,
                        None,
                        None,
                        None,
                        Some("cost_limit_unsupported_by_provider".to_owned()),
                        candidate.evidence_refs.clone(),
                        JudgeUsage::default(),
                    );
                    if db.record_quality_score(req).await?.inserted {
                        report.skipped += 1;
                    }
                    continue;
                }

                // Prepare and guard the session-specific schema file BEFORE consuming the
                // SQLite dispatch/spend reservation so write errors never charge usage,
                // concurrent sweeps see it in ACTIVE_SCHEMA_PATHS, and drop cleans up.
                let judge_run_uuid =
                    Uuid::parse_str(&candidate.run_id).unwrap_or_else(|_| Uuid::new_v4());
                let judge_session_uuid = Uuid::new_v4();
                let schema_path = scorer_dir.join(format!(
                    "schema-{}-{}-{}.json",
                    rubric.id, rubric.version, judge_session_uuid
                ));
                let _schema_guard = TempSchemaGuard::new(schema_path.clone());
                let schema_bytes =
                    serde_json::to_vec_pretty(&quality_scorer_output_schema_json(rubric))?;
                if let Err(err) = tokio::fs::write(&schema_path, &schema_bytes).await {
                    tracing::warn!(
                        target = %target_id,
                        scorer = %rubric.id,
                        path = %schema_path.display(),
                        error = %err,
                        "order-up-controller: failed to write quality scorer schema; skipping dispatch without consuming budget"
                    );
                    report.unavailable += 1;
                    continue;
                }

                // Atomically claim the 7-field key, lease ownership, & daily invocation + spend cap
                // in SQLite BEFORE launching the external Paseo turn.
                let lease_ttl_secs = (cfg.timeout_secs as i64).saturating_add(LEASE_GRACE_SECS);
                let claim_req = ClaimQualityScoreDispatchRequest {
                    base: base_req(
                        QualityScoreStatus::Unavailable,
                        None,
                        None,
                        None,
                        Some("dispatch_in_progress".to_owned()),
                        candidate.evidence_refs.clone(),
                        JudgeUsage::default(),
                    ),
                    max_runs_per_day: cfg.max_runs_per_day,
                    max_spend_usd_per_day: effective_daily_spend_cap,
                    max_cost_per_turn_usd: cfg.max_cost_per_turn_usd,
                    judge_run_uuid: judge_run_uuid.to_string(),
                    judge_session_id: judge_session_uuid.to_string(),
                    lease_owner: sweep_owner.clone(),
                    lease_ttl_secs,
                    schema_path: Some(schema_path.to_string_lossy().into_owned()),
                };
                let (claimed_id, reserved_cost_usd) =
                    match db.claim_quality_score_dispatch(claim_req).await? {
                        ClaimQualityScoreOutcome::AlreadyRecorded => {
                            report.already_recorded += 1;
                            continue;
                        }
                        ClaimQualityScoreOutcome::Skipped { .. } => {
                            report.skipped += 1;
                            continue;
                        }
                        ClaimQualityScoreOutcome::Claimed {
                            id,
                            reserved_cost_usd,
                            ..
                        } => (id, reserved_cost_usd),
                    };

                let turn_req = LaunchStructuredTurnRequest {
                    run_id: judge_run_uuid,
                    session: judge_session_uuid,
                    role: "quality-scorer".to_owned(),
                    provider: judge_provider.to_owned(),
                    model: judge_model.to_owned(),
                    mode: cfg.judge_mode.clone(),
                    cwd: scorer_dir.clone(),
                    prompt: build_judge_prompt(target_id, profile, &candidate, rubric),
                    title: format!(
                        "Quality scorer {}/{} ({})",
                        rubric.id, rubric.version, candidate.identifier
                    ),
                    schema_path,
                    wait_timeout: format!("{}s", cfg.timeout_secs),
                    extra_labels: vec![
                        ("order_up_scorer".to_owned(), rubric.id.clone()),
                        ("order_up_scorer_version".to_owned(), rubric.version.clone()),
                        ("order_up_target".to_owned(), target_id.clone()),
                    ],
                    workspace_id: None,
                    max_cost_usd: reserved_cost_usd,
                };

                let started = Instant::now();
                let timeout = timing
                    .turn_timeout
                    .unwrap_or_else(|| Duration::from_secs(cfg.timeout_secs));
                enum LaunchOutcome {
                    Completed(
                        order_up_adapters::AdapterResult<
                            order_up_adapters::paseo::StructuredTurnResult,
                        >,
                    ),
                    TimedOut,
                    Cancelled,
                }
                let outcome = tokio::select! {
                    _ = cancel.cancelled() => LaunchOutcome::Cancelled,
                    res = tokio::time::timeout(timeout, paseo.launch_structured_turn(&turn_req)) => {
                        match res {
                            Ok(inner) => LaunchOutcome::Completed(inner),
                            Err(_) => LaunchOutcome::TimedOut,
                        }
                    }
                };
                let elapsed_ms = started.elapsed().as_millis().min(u64::MAX as u128) as u64;
                let cleanup_flags = |cleanup: CleanupOutcome| -> (bool, u32, Option<i64>) {
                    match cleanup {
                        CleanupOutcome::Cleaned => (false, 0, None),
                        CleanupOutcome::EmptyLookup => {
                            (true, 1, Some(timing.empty_lookup_retry_delay_secs))
                        }
                        CleanupOutcome::Failed | CleanupOutcome::CancelledOrDeadline => {
                            (true, 0, None)
                        }
                    }
                };

                match outcome {
                    LaunchOutcome::Completed(Ok(turn_result)) => {
                        let mut judge_usage = JudgeUsage {
                            duration_ms: Some(elapsed_ms),
                            ..Default::default()
                        };
                        if let Some(agent_id) = turn_result.agent_id {
                            if let Ok(Ok((Some(sess_usage), _))) = tokio::time::timeout(
                                JUDGE_CLEANUP_TIMEOUT,
                                paseo.capture_session_telemetry(agent_id),
                            )
                            .await
                            {
                                judge_usage.input_tokens = Some(sess_usage.input_tokens);
                                judge_usage.output_tokens = Some(sess_usage.output_tokens);
                                judge_usage.total_tokens = Some(sess_usage.total_tokens);
                                // Never fabricate missing prices: only store strictly positive finite reported USD.
                                if sess_usage.cost_usd.is_finite() && sess_usage.cost_usd > 0.0 {
                                    judge_usage.cost_usd = Some(sess_usage.cost_usd);
                                }
                            }
                        }
                        let cleanup = cleanup_judge_agents(
                            paseo,
                            turn_result.agent_id,
                            judge_run_uuid,
                            judge_session_uuid,
                            false,
                            &cancel,
                            Instant::now() + JUDGE_CLEANUP_TIMEOUT,
                        )
                        .await;
                        let (cleanup_pending, cleanup_attempts, next_cleanup_at_delay_secs) =
                            cleanup_flags(cleanup);

                        match parse_judge_response(rubric, &turn_result.payload) {
                            ParsedJudgeVerdict::Scored(verdict) => {
                                let merged_refs = merge_evidence_refs(
                                    &candidate.evidence_refs,
                                    &verdict.evidence_refs,
                                );
                                if db
                                    .finalize_quality_score_dispatch(
                                        FinalizeQualityScoreDispatchRequest {
                                            id: claimed_id,
                                            lease_owner: sweep_owner.clone(),
                                            status: QualityScoreStatus::Scored,
                                            label: Some(verdict.label),
                                            score: Some(verdict.score),
                                            passing_score: rubric.passing_score,
                                            passed: Some(verdict.passed),
                                            reason: verdict.reason,
                                            evidence_refs: merged_refs,
                                            judge_usage,
                                            cleanup_pending,
                                            cleanup_attempts,
                                            next_cleanup_at_delay_secs,
                                        },
                                    )
                                    .await?
                                    == FinalizeQualityScoreOutcome::Updated
                                {
                                    report.scored += 1;
                                }
                            }
                            ParsedJudgeVerdict::Invalid(inv) => {
                                if db
                                    .finalize_quality_score_dispatch(
                                        FinalizeQualityScoreDispatchRequest {
                                            id: claimed_id,
                                            lease_owner: sweep_owner.clone(),
                                            status: QualityScoreStatus::Invalid,
                                            label: None,
                                            score: None,
                                            passing_score: rubric.passing_score,
                                            passed: None,
                                            reason: Some(inv.reason),
                                            evidence_refs: candidate.evidence_refs.clone(),
                                            judge_usage,
                                            cleanup_pending,
                                            cleanup_attempts,
                                            next_cleanup_at_delay_secs,
                                        },
                                    )
                                    .await?
                                    == FinalizeQualityScoreOutcome::Updated
                                {
                                    report.invalid += 1;
                                }
                            }
                        }
                    }
                    LaunchOutcome::Completed(Err(adapter_err)) => {
                        let cleanup = cleanup_judge_agents(
                            paseo,
                            None,
                            judge_run_uuid,
                            judge_session_uuid,
                            true,
                            &cancel,
                            Instant::now() + JUDGE_CLEANUP_TIMEOUT,
                        )
                        .await;
                        let (cleanup_pending, cleanup_attempts, next_cleanup_at_delay_secs) =
                            cleanup_flags(cleanup);
                        if db
                            .finalize_quality_score_dispatch(FinalizeQualityScoreDispatchRequest {
                                id: claimed_id,
                                lease_owner: sweep_owner.clone(),
                                status: QualityScoreStatus::Unavailable,
                                label: None,
                                score: None,
                                passing_score: rubric.passing_score,
                                passed: None,
                                reason: Some(format!(
                                    "judge_error: {}",
                                    sanitize_bounded(&adapter_err.to_string(), 380)
                                )),
                                evidence_refs: candidate.evidence_refs.clone(),
                                judge_usage: JudgeUsage {
                                    duration_ms: Some(elapsed_ms),
                                    ..Default::default()
                                },
                                cleanup_pending,
                                cleanup_attempts,
                                next_cleanup_at_delay_secs,
                            })
                            .await?
                            == FinalizeQualityScoreOutcome::Updated
                        {
                            report.unavailable += 1;
                        }
                    }
                    LaunchOutcome::TimedOut => {
                        let cleanup = cleanup_judge_agents(
                            paseo,
                            None,
                            judge_run_uuid,
                            judge_session_uuid,
                            true,
                            &cancel,
                            Instant::now() + JUDGE_CLEANUP_TIMEOUT,
                        )
                        .await;
                        let (cleanup_pending, cleanup_attempts, next_cleanup_at_delay_secs) =
                            cleanup_flags(cleanup);
                        if db
                            .finalize_quality_score_dispatch(FinalizeQualityScoreDispatchRequest {
                                id: claimed_id,
                                lease_owner: sweep_owner.clone(),
                                status: QualityScoreStatus::Unavailable,
                                label: None,
                                score: None,
                                passing_score: rubric.passing_score,
                                passed: None,
                                reason: Some(format!("judge_timeout after {}s", cfg.timeout_secs)),
                                evidence_refs: candidate.evidence_refs.clone(),
                                judge_usage: JudgeUsage {
                                    duration_ms: Some(elapsed_ms),
                                    ..Default::default()
                                },
                                cleanup_pending,
                                cleanup_attempts,
                                next_cleanup_at_delay_secs,
                            })
                            .await?
                            == FinalizeQualityScoreOutcome::Updated
                        {
                            report.unavailable += 1;
                        }
                    }
                    LaunchOutcome::Cancelled => {
                        // Bounded short cleanup on shutdown so responsive adapters stop/archive
                        // immediately while hanging adapters leave cleanup_pending = 1.
                        let shutdown_grace = CancellationToken::new();
                        let cleanup = cleanup_judge_agents(
                            paseo,
                            None,
                            judge_run_uuid,
                            judge_session_uuid,
                            true,
                            &shutdown_grace,
                            Instant::now() + CANCELLED_TURN_CLEANUP_TIMEOUT,
                        )
                        .await;
                        let (cleanup_pending, cleanup_attempts, next_cleanup_at_delay_secs) =
                            cleanup_flags(cleanup);
                        if matches!(
                            db.finalize_quality_score_dispatch(
                                FinalizeQualityScoreDispatchRequest {
                                    id: claimed_id,
                                    lease_owner: sweep_owner.clone(),
                                    status: QualityScoreStatus::Unavailable,
                                    label: None,
                                    score: None,
                                    passing_score: rubric.passing_score,
                                    passed: None,
                                    reason: Some("judge_cancelled".to_owned()),
                                    evidence_refs: candidate.evidence_refs.clone(),
                                    judge_usage: JudgeUsage {
                                        duration_ms: Some(elapsed_ms),
                                        ..Default::default()
                                    },
                                    cleanup_pending,
                                    cleanup_attempts,
                                    next_cleanup_at_delay_secs,
                                },
                            )
                            .await,
                            Ok(FinalizeQualityScoreOutcome::Updated)
                        ) {
                            report.unavailable += 1;
                        }
                        break;
                    }
                }
            }
        }
    }

    Ok(report)
}

#[cfg(test)]
mod tests {
    use super::*;
    use async_trait::async_trait;
    use order_up_adapters::paseo::{
        AgentInspection, AgentLogs, FindSessionQuery, LaunchCoderRequest, LaunchReviewRequest,
        ObserveReviewQuery, ObservedSession, ProviderFailure, ProviderInfo, ProviderModel,
        ReviewInventoryEntry, StructuredTurnResult,
    };
    use order_up_adapters::{AdapterError, AdapterResult};
    use order_up_core::scorers::{EvidenceState, TargetScorersConfig};
    use order_up_core::usage::{SessionChurnStats, SessionUsage};
    use order_up_db::{
        InsertRunRequest, ListQualityScoresFilter, OrderUpWriteDb, RecordSessionUsageRequest,
    };
    use std::collections::BTreeMap;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Mutex;

    enum JudgeBehavior {
        Valid {
            label: &'static str,
            cost_usd: f64,
        },
        CustomPayload(serde_json::Value),
        MissingReason,
        Outage,
        SpawnThenHang {
            delay: Duration,
        },
        BarrierThenValid {
            release: std::sync::Arc<tokio::sync::Notify>,
            label: &'static str,
            cost_usd: f64,
        },
    }

    struct MockJudgePaseo {
        behavior: JudgeBehavior,
        supports_cost_limit: bool,
        calls: AtomicUsize,
        stopped: Mutex<Vec<Uuid>>,
        archived: Mutex<Vec<Uuid>>,
        observed_modes: Mutex<Vec<String>>,
        observed_max_cost_usd: Mutex<Vec<Option<f64>>>,
        observed_prompts: Mutex<Vec<String>>,
        live_sessions: Mutex<BTreeMap<(Uuid, Uuid), Uuid>>,
        hide_first_review_lookups: AtomicUsize,
        review_lookup_delay: Option<Duration>,
        spawned_notify: tokio::sync::Notify,
        lookup_started_notify: tokio::sync::Notify,
    }

    impl MockJudgePaseo {
        fn new(behavior: JudgeBehavior) -> Self {
            Self {
                behavior,
                supports_cost_limit: true,
                calls: AtomicUsize::new(0),
                stopped: Mutex::new(Vec::new()),
                archived: Mutex::new(Vec::new()),
                observed_modes: Mutex::new(Vec::new()),
                observed_max_cost_usd: Mutex::new(Vec::new()),
                observed_prompts: Mutex::new(Vec::new()),
                live_sessions: Mutex::new(BTreeMap::new()),
                hide_first_review_lookups: AtomicUsize::new(0),
                review_lookup_delay: None,
                spawned_notify: tokio::sync::Notify::new(),
                lookup_started_notify: tokio::sync::Notify::new(),
            }
        }

        fn with_cost_limit_support(mut self, supported: bool) -> Self {
            self.supports_cost_limit = supported;
            self
        }

        fn with_hidden_first_lookups(self, count: usize) -> Self {
            self.hide_first_review_lookups
                .store(count, Ordering::SeqCst);
            self
        }

        fn with_review_lookup_delay(mut self, delay: Duration) -> Self {
            self.review_lookup_delay = Some(delay);
            self
        }
    }

    #[async_trait]
    impl Paseo for MockJudgePaseo {
        fn supports_structured_turn_cost_limit(&self, _provider: &str) -> bool {
            self.supports_cost_limit
        }
        async fn providers(&self) -> AdapterResult<Vec<ProviderInfo>> {
            Ok(Vec::new())
        }
        async fn provider_models(&self, _: &str) -> AdapterResult<Vec<ProviderModel>> {
            Ok(Vec::new())
        }
        async fn inspect_agent(&self, id: Uuid) -> AdapterResult<AgentInspection> {
            Ok(AgentInspection {
                id: id.to_string(),
                status: "idle".to_owned(),
                provider: "codex".to_owned(),
                model: "gpt-5.4-mini".to_owned(),
                cwd: "/tmp".to_owned(),
                archived: false,
                pending_permissions: false,
                last_usage: None,
                created_at: None,
                updated_at: None,
                workspace_id: None,
                background: true,
                labels: BTreeMap::new(),
            })
        }
        async fn wait_provider_failure(&self, _: Uuid) -> AdapterResult<Option<ProviderFailure>> {
            Ok(None)
        }
        async fn stop_agent(&self, agent_id: Uuid) -> AdapterResult<()> {
            self.stopped.lock().unwrap().push(agent_id);
            Ok(())
        }
        async fn stop_run(&self, _: Uuid) -> AdapterResult<Vec<String>> {
            Ok(Vec::new())
        }
        async fn review_inventory(&self) -> AdapterResult<Vec<ReviewInventoryEntry>> {
            Ok(Vec::new())
        }
        async fn review_sessions(&self, run_id: Uuid, session: Uuid) -> AdapterResult<Vec<String>> {
            self.lookup_started_notify.notify_waiters();
            if let Some(delay) = self.review_lookup_delay {
                tokio::time::sleep(delay).await;
            }
            let prev = self.hide_first_review_lookups.load(Ordering::SeqCst);
            if prev > 0
                && self
                    .hide_first_review_lookups
                    .compare_exchange(prev, prev - 1, Ordering::SeqCst, Ordering::SeqCst)
                    .is_ok()
            {
                return Ok(Vec::new());
            }
            Ok(self
                .live_sessions
                .lock()
                .unwrap()
                .get(&(run_id, session))
                .map(|id| vec![id.to_string()])
                .unwrap_or_default())
        }
        async fn find_coder(&self, _: &FindSessionQuery) -> AdapterResult<Option<ObservedSession>> {
            Ok(None)
        }
        async fn observe_review(
            &self,
            _: &ObserveReviewQuery,
        ) -> AdapterResult<Option<ObservedSession>> {
            Ok(None)
        }
        async fn agent_logs(&self, id: Uuid, _: usize) -> AdapterResult<AgentLogs> {
            Ok(AgentLogs {
                agent_id: Some(id.to_string()),
                items: Vec::new(),
            })
        }
        async fn launch_coder(&self, _: &LaunchCoderRequest) -> AdapterResult<Uuid> {
            unreachable!("post-run scorer must never launch a coder")
        }
        async fn launch_structured_review(
            &self,
            _: &LaunchReviewRequest,
        ) -> AdapterResult<serde_json::Value> {
            unreachable!("post-run scorer uses launch_structured_turn")
        }
        async fn capture_session_telemetry(
            &self,
            _: Uuid,
        ) -> AdapterResult<(Option<SessionUsage>, SessionChurnStats)> {
            let cost_usd = match self.behavior {
                JudgeBehavior::Valid { cost_usd, .. }
                | JudgeBehavior::BarrierThenValid { cost_usd, .. } => cost_usd,
                _ => 0.0,
            };
            Ok((
                Some(SessionUsage {
                    input_tokens: 300,
                    output_tokens: 50,
                    cached_tokens: 0,
                    cache_write_tokens: 0,
                    total_tokens: 350,
                    cost_usd,
                }),
                SessionChurnStats::default(),
            ))
        }
        async fn launch_structured_turn(
            &self,
            req: &LaunchStructuredTurnRequest,
        ) -> AdapterResult<StructuredTurnResult> {
            assert_eq!(req.role, "quality-scorer");
            self.observed_modes.lock().unwrap().push(req.mode.clone());
            self.observed_max_cost_usd
                .lock()
                .unwrap()
                .push(req.max_cost_usd);
            self.observed_prompts
                .lock()
                .unwrap()
                .push(req.prompt.clone());
            self.calls.fetch_add(1, Ordering::SeqCst);
            let agent_id = Uuid::new_v4();
            self.live_sessions
                .lock()
                .unwrap()
                .insert((req.run_id, req.session), agent_id);
            match &self.behavior {
                JudgeBehavior::Valid { label, .. } => Ok(StructuredTurnResult {
                    agent_id: Some(agent_id),
                    payload: json!({
                        "label": label,
                        "reason": "Diff is focused and verified.",
                        "evidence_refs": [
                            { "kind": "turn", "ref_id": "turn-42", "attempt": 1, "role": "implement" }
                        ]
                    }),
                }),
                JudgeBehavior::CustomPayload(payload) => Ok(StructuredTurnResult {
                    agent_id: Some(agent_id),
                    payload: payload.clone(),
                }),
                JudgeBehavior::MissingReason => Ok(StructuredTurnResult {
                    agent_id: Some(agent_id),
                    payload: json!({
                        "label": "good"
                    }),
                }),
                JudgeBehavior::Outage => Err(AdapterError::refused(None, "judge provider offline")),
                JudgeBehavior::SpawnThenHang { delay } => {
                    self.spawned_notify.notify_waiters();
                    tokio::time::sleep(*delay).await;
                    Ok(StructuredTurnResult {
                        agent_id: Some(agent_id),
                        payload: json!({ "label": "good", "reason": "too late" }),
                    })
                }
                JudgeBehavior::BarrierThenValid { release, label, .. } => {
                    self.spawned_notify.notify_one();
                    release.notified().await;
                    Ok(StructuredTurnResult {
                        agent_id: Some(agent_id),
                        payload: json!({
                            "label": label,
                            "reason": "Completed cleanly without interference.",
                        }),
                    })
                }
            }
        }
        async fn archive_agent(&self, agent_id: Uuid) -> AdapterResult<()> {
            self.archived.lock().unwrap().push(agent_id);
            Ok(())
        }
    }

    fn registry_with_scorers(scorers: TargetScorersConfig) -> ProjectRegistry {
        let mut reg = ProjectRegistry::default();
        reg.targets.insert(
            "alpha".to_owned(),
            TargetProfile {
                name: "Alpha".to_owned(),
                project: "ALP".to_owned(),
                repository: "acme/alpha".to_owned(),
                branch: "main".to_owned(),
                status_context: None,
                deployment: "Manual.".to_owned(),
                manifest: None,
                signoff: false,
                merge_method: None,
                merge: Default::default(),
                post_review_comment: false,
                allow_root_agents_md_edits: false,
                auto_open_pr: true,
                policy_review: None,
                required_actions_checks: None,
                dreams: Default::default(),
                areas: Default::default(),
                nightly: Default::default(),
                pr_advance: Default::default(),
                scorers,
                workflow_proposals: Default::default(),
                post_staging_revert: Default::default(),
                data_tier: Default::default(),
            },
        );
        reg
    }

    async fn open_test_db() -> (
        tempfile::TempDir,
        OrderUpWriteDb,
        CancellationToken,
        tokio::task::JoinHandle<()>,
    ) {
        // Share only the closed, empty schema image. Each sweep still has
        // its own writable file, kitchen identity, WAL and writer task.
        static SCHEMA: tokio::sync::OnceCell<Vec<u8>> = tokio::sync::OnceCell::const_new();
        let schema = SCHEMA
            .get_or_init(|| async {
                let tmp = tempfile::tempdir().unwrap();
                let path = tmp.path().join("schema.sqlite3");
                order_up_db::migrations::execute(order_up_db::migrations::Command {
                    action: order_up_db::migrations::Action::Up,
                    path: path.clone(),
                    target: None,
                    create: true,
                    allow_data_loss: false,
                    backup: None,
                })
                .await
                .unwrap();
                std::fs::read(path).unwrap()
            })
            .await;
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("runs.sqlite3");
        std::fs::write(&db_path, schema).unwrap();
        let (db, writer) = OrderUpWriteDb::open(&db_path, 64, None).await.unwrap();
        let shutdown = CancellationToken::new();
        let shutdown_task = shutdown.clone();
        let handle = tokio::spawn(async move {
            let _ = writer.run(shutdown_task).await;
        });
        (dir, db, shutdown, handle)
    }

    async fn insert_terminal_run(db: &OrderUpWriteDb, run_id: &str, stage: &str, with_usage: bool) {
        db.insert_run_with_repository(
            InsertRunRequest {
                run_id: Some(run_id.to_owned()),
                issue_id: 101,
                identifier: "ALP-101".to_owned(),
                title: "Fix bug".to_owned(),
                instructions: "Fix the edge case cleanly".to_owned(),
                fingerprint: format!("fp-{run_id}"),
                target_id: "alpha".to_owned(),
                profile_hash: "ph".to_owned(),
                stage_id: "implement".to_owned(),
                stage_hash: None,
                stage_spec: None,
                task_spec: None,
                feedback_parent: None,
                attach_kind: None,
                initial_stage: stage.to_owned(),
                initial_summary: if with_usage {
                    "Verified cleanly".to_owned()
                } else {
                    String::new()
                },
            },
            "acme/alpha".to_owned(),
            Some("github.com".to_owned()),
        )
        .await
        .unwrap();
        if with_usage {
            db.record_session_usage(RecordSessionUsageRequest {
                id: Some(format!("su-{run_id}")),
                target_id: "alpha".to_owned(),
                run_id: run_id.to_owned(),
                attempt: 1,
                role: "implement".to_owned(),
                provider: "codex".to_owned(),
                model: "gpt-5.4".to_owned(),
                input_tokens: 1000,
                output_tokens: 200,
                cached_tokens: 0,
                cache_write_tokens: 0,
                total_tokens: 1200,
                cost_usd: 0.05,
                duration_secs: Some(60),
                tool_calls: 8,
                tool_errors: 0,
                repeated_file_reads: 0,
                files_changed: 2,
                insertions: 25,
                deletions: 5,
                efficiency_rating: None,
                efficiency_suggestions: 0,
                created_at: None,
            })
            .await
            .unwrap();
        }
    }

    #[tokio::test]
    async fn typed_pr_candidate_respects_forge_and_recorded_provenance() {
        let (_dir, db, shutdown, handle) = open_test_db().await;
        insert_terminal_run(&db, "run-provenance", "merged", false).await;
        let mut candidate = db
            .list_quality_scorer_candidates(
                "alpha",
                "acme/alpha",
                Some("github.com"),
                "",
                &[("quality".to_owned(), "1".to_owned())],
                1,
            )
            .await
            .unwrap()
            .pop()
            .expect("seeded terminal candidate");
        drop(db);
        shutdown.cancel();
        let _ = handle.await;

        let mut registry = registry_with_scorers(TargetScorersConfig::default());
        let profile = registry.targets.get_mut("alpha").unwrap();
        profile.repository = " Acme/Alpha ".to_owned();
        let valid = Some(" https://GitHub.COM/ACME/alpha/pulls/42/files?tab=x#y ");
        let overflow = Some("https://github.com/acme/alpha/pull/18446744073709551616");
        let repo = Some("ACME/alpha");
        let auth = Some("GITHUB.com");
        for (url, recorded_repo, recorded_auth, accepted) in [
            (valid, None, None, true),
            (valid, repo, auth, true),
            (None, repo, auth, true),
            (Some("  "), repo, auth, true),
            (None, repo, None, false),
            (None, None, auth, false),
            (valid, Some("acme/beta"), auth, false),
            (valid, repo, Some("other.example"), false),
            (
                Some("https://other.example/acme/alpha/pull/1"),
                repo,
                auth,
                false,
            ),
            (
                Some("https://github.com/acme/beta/pull/1"),
                repo,
                auth,
                false,
            ),
            (Some("not a URL"), repo, auth, false),
            (overflow, repo, auth, false),
        ] {
            candidate.pr_url = url.map(str::to_owned);
            candidate.provenance_repositories =
                recorded_repo.into_iter().map(str::to_owned).collect();
            candidate.provenance_forge_authorities =
                recorded_auth.into_iter().map(str::to_owned).collect();
            assert_eq!(
                resolve_candidate_repository(&candidate, profile),
                accepted.then(|| ("Acme/Alpha".to_owned(), "github.com".to_owned())),
                "{url:?} {recorded_repo:?} {recorded_auth:?}"
            );
        }

        // On a local remote the URL neither grants nor vetoes provenance.
        profile.merge.remote = Some("/srv/git/acme-alpha.git".to_owned());
        candidate.pr_url = valid.map(str::to_owned);
        candidate.provenance_repositories.clear();
        candidate.provenance_forge_authorities.clear();
        assert_eq!(resolve_candidate_repository(&candidate, profile), None);
        candidate.pr_url = Some("not a URL".to_owned());
        candidate
            .provenance_repositories
            .insert("acme/alpha".to_owned());
        candidate.provenance_forge_authorities.insert(String::new());
        assert_eq!(
            resolve_candidate_repository(&candidate, profile),
            Some(("Acme/Alpha".to_owned(), String::new()))
        );
    }

    #[tokio::test]
    async fn sweep_grades_idempotently_archives_judge_and_preserves_missing_price_and_evidence() {
        let (dir, db, shutdown, handle) = open_test_db().await;
        insert_terminal_run(&db, "run-complete", "merged", true).await;
        insert_terminal_run(&db, "run-missing", "failed", false).await;

        let scorers = TargetScorersConfig {
            enabled: true,
            sampling_rate: 100,
            judge_provider: Some("codex".to_owned()),
            judge_model: Some("gpt-5.4-mini".to_owned()),
            max_runs_per_day: 20,
            max_spend_usd_per_day: Some(2.0),
            max_cost_per_turn_usd: 0.25,
            timeout_secs: 10,
            ..Default::default()
        };
        let reg = registry_with_scorers(scorers);
        // Zero cost_usd simulates unobserved pricing -> stays None, never fabricated,
        // while reservation still enforces spend cap (6 * 0.25 = 1.50 <= 2.00).
        let mock = MockJudgePaseo::new(JudgeBehavior::Valid {
            label: "good",
            cost_usd: 0.0,
        });

        let first =
            run_quality_scorer_sweep(&db, &mock, &reg, dir.path(), CancellationToken::new())
                .await
                .unwrap();
        assert_eq!(first.scored, 6);
        assert_eq!(mock.calls.load(Ordering::SeqCst), 6);
        assert_eq!(mock.archived.lock().unwrap().len(), 6);
        assert!(mock
            .observed_modes
            .lock()
            .unwrap()
            .iter()
            .all(|m| m == "read-only"));

        // Second sweep performs zero new judge calls (SQL filters completed runs before LIMIT).
        let second =
            run_quality_scorer_sweep(&db, &mock, &reg, dir.path(), CancellationToken::new())
                .await
                .unwrap();
        assert_eq!(second.scored, 0);
        assert_eq!(mock.calls.load(Ordering::SeqCst), 6);

        let rows = db
            .list_quality_scores(&ListQualityScoresFilter {
                limit: 50,
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(rows.len(), 6);
        assert!(rows.iter().all(|r| r.judge_usage.cost_usd.is_none()));
        assert!(rows.iter().all(|r| r.judge_usage.total_tokens == Some(350)));
        assert!(rows
            .iter()
            .any(|r| r.run_id == "run-missing" && r.evidence_state == EvidenceState::Missing));
        assert!(rows
            .iter()
            .any(|r| r.run_id == "run-complete" && r.evidence_state == EvidenceState::Partial));

        drop(db);
        shutdown.cancel();
        let _ = handle.await;
    }

    #[tokio::test]
    async fn sweep_enforces_spend_reservation_with_missing_telemetry_and_non_counting_preflight() {
        let (dir, db, shutdown, handle) = open_test_db().await;
        insert_terminal_run(&db, "run-preflight", "merged", true).await;

        // 1. Missing judge model config records Unavailable with dispatched=0 and MUST NOT
        // consume daily invocation budget on the next sweep once configured.
        let unconfigured = TargetScorersConfig {
            enabled: true,
            sampling_rate: 100,
            judge_provider: None,
            judge_model: None,
            max_runs_per_day: 1,
            max_spend_usd_per_day: Some(0.30),
            max_cost_per_turn_usd: 0.25,
            timeout_secs: 10,
            ..Default::default()
        };
        let reg_unconf = registry_with_scorers(unconfigured);
        let mock_unconf = MockJudgePaseo::new(JudgeBehavior::Valid {
            label: "good",
            cost_usd: 0.0,
        });
        let rep0 = run_quality_scorer_sweep(
            &db,
            &mock_unconf,
            &reg_unconf,
            dir.path(),
            CancellationToken::new(),
        )
        .await
        .unwrap();
        assert_eq!(rep0.unavailable, 3);
        assert_eq!(mock_unconf.calls.load(Ordering::SeqCst), 0);

        // 2. Now configure judge with max_runs_per_day=1 and cap=0.40, max_cost_per_turn_usd=0.25.
        // Even with missing telemetry (cost_usd=0.0), turn 1 reserves 0.25 leaving 0.15 < 0.25,
        // so turn 2 is skipped with daily_budget_exhausted.
        insert_terminal_run(&db, "run-a", "merged", true).await;
        let cap_cfg = TargetScorersConfig {
            enabled: true,
            sampling_rate: 100,
            judge_provider: Some("codex".to_owned()),
            judge_model: Some("gpt-5.4-mini".to_owned()),
            max_runs_per_day: 10,
            max_spend_usd_per_day: Some(0.40),
            max_cost_per_turn_usd: 0.25,
            timeout_secs: 10,
            ..Default::default()
        };
        let reg_cap = registry_with_scorers(cap_cfg);
        let mock_missing_price = MockJudgePaseo::new(JudgeBehavior::Valid {
            label: "excellent",
            cost_usd: 0.0,
        });
        let rep_cap = run_quality_scorer_sweep(
            &db,
            &mock_missing_price,
            &reg_cap,
            dir.path(),
            CancellationToken::new(),
        )
        .await
        .unwrap();
        assert_eq!(rep_cap.scored, 1);
        assert_eq!(rep_cap.skipped, 2);
        assert_eq!(mock_missing_price.calls.load(Ordering::SeqCst), 1);

        // 3. Missing required `reason` field persists Invalid (never Scored) and leaves scored_count unchanged.
        insert_terminal_run(&db, "run-b", "merged", true).await;
        let open_cfg = TargetScorersConfig {
            enabled: true,
            sampling_rate: 100,
            judge_provider: Some("codex".to_owned()),
            judge_model: Some("gpt-5.4-mini".to_owned()),
            max_runs_per_day: 20,
            max_spend_usd_per_day: Some(10.0),
            max_cost_per_turn_usd: 0.25,
            timeout_secs: 5,
            ..Default::default()
        };
        let reg_open = registry_with_scorers(open_cfg);
        let mock_bad = MockJudgePaseo::new(JudgeBehavior::MissingReason);
        let rep_bad = run_quality_scorer_sweep(
            &db,
            &mock_bad,
            &reg_open,
            dir.path(),
            CancellationToken::new(),
        )
        .await
        .unwrap();
        assert_eq!(rep_bad.invalid, 3);
        assert_eq!(rep_bad.scored, 0);

        // 4. Judge outage persists Unavailable and cleans up any created agent without failing sweep.
        insert_terminal_run(&db, "run-c", "merged", true).await;
        let mock_outage = MockJudgePaseo::new(JudgeBehavior::Outage);
        let rep_outage = run_quality_scorer_sweep(
            &db,
            &mock_outage,
            &reg_open,
            dir.path(),
            CancellationToken::new(),
        )
        .await
        .unwrap();
        assert_eq!(rep_outage.unavailable, 3);
        assert_eq!(mock_outage.stopped.lock().unwrap().len(), 3);
        assert_eq!(mock_outage.archived.lock().unwrap().len(), 3);

        drop(db);
        shutdown.cancel();
        let _ = handle.await;
    }

    #[tokio::test]
    async fn sweep_timeout_cancel_and_restart_cleanup_orphaned_agents_and_schema_files() {
        let (dir, db, shutdown, handle) = open_test_db().await;
        insert_terminal_run(&db, "run-timeout", "merged", true).await;
        let scorers = TargetScorersConfig {
            enabled: true,
            sampling_rate: 100,
            judge_provider: Some("codex".to_owned()),
            judge_model: Some("gpt-5.4-mini".to_owned()),
            max_runs_per_day: 10,
            max_spend_usd_per_day: Some(2.0),
            max_cost_per_turn_usd: 0.25,
            timeout_secs: 5,
            rubrics: vec![order_up_core::scorers::default_quality_rubrics().remove(0)],
            ..Default::default()
        };
        let reg = registry_with_scorers(scorers);

        // 1. Timeout: agent is created before hang -> sweep stops + archives it and removes schema file.
        let mock_slow = MockJudgePaseo::new(JudgeBehavior::SpawnThenHang {
            delay: Duration::from_secs(5),
        });
        let rep = run_quality_scorer_sweep_inner(
            &db,
            &mock_slow,
            &reg,
            dir.path(),
            CancellationToken::new(),
            SweepTiming {
                turn_timeout: Some(Duration::from_millis(60)),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        assert_eq!(rep.unavailable, 1);
        assert_eq!(mock_slow.stopped.lock().unwrap().len(), 1);
        assert_eq!(mock_slow.archived.lock().unwrap().len(), 1);
        let leftover_schemas: Vec<_> = std::fs::read_dir(dir.path().join("quality-scorers"))
            .unwrap()
            .collect();
        assert!(
            leftover_schemas.is_empty(),
            "TempSchemaGuard must remove schema on timeout"
        );

        // 2. Cancellation: cancel after agent spawns -> stops + archives agent, records Unavailable, removes schema.
        insert_terminal_run(&db, "run-cancel", "merged", true).await;
        let mock_cancel = std::sync::Arc::new(MockJudgePaseo::new(JudgeBehavior::SpawnThenHang {
            delay: Duration::from_secs(5),
        }));
        let cancel_tok = CancellationToken::new();
        let cancel_trigger = cancel_tok.clone();
        let waiter = std::sync::Arc::clone(&mock_cancel);
        let trigger_task = tokio::spawn(async move {
            waiter.spawned_notify.notified().await;
            cancel_trigger.cancel();
        });
        let rep_cancel = run_quality_scorer_sweep_inner(
            &db,
            mock_cancel.as_ref(),
            &reg,
            dir.path(),
            cancel_tok,
            SweepTiming {
                turn_timeout: Some(Duration::from_secs(5)),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let _ = trigger_task.await;
        assert_eq!(rep_cancel.unavailable, 1);
        assert_eq!(mock_cancel.stopped.lock().unwrap().len(), 1);
        assert_eq!(mock_cancel.archived.lock().unwrap().len(), 1);
        let leftover_after_cancel: Vec<_> = std::fs::read_dir(dir.path().join("quality-scorers"))
            .unwrap()
            .collect();
        assert!(leftover_after_cancel.is_empty());

        // 3. Restart reconciliation with expired owner lease AND an actual leftover schema file on disk:
        // verify the next sweep stops + archives the orphaned agent, removes the abandoned schema file,
        // and does not re-dispatch.
        let orphan_run = Uuid::new_v4();
        let orphan_sess = Uuid::new_v4();
        let orphan_agent = Uuid::new_v4();
        let leftover_schema_path = dir
            .path()
            .join("quality-scorers")
            .join(format!("schema-efficiency-v1-{orphan_sess}.json"));
        std::fs::write(&leftover_schema_path, b"{}").unwrap();
        assert!(leftover_schema_path.exists());
        db.claim_quality_score_dispatch(ClaimQualityScoreDispatchRequest {
            base: RecordQualityScoreRequest {
                id: "qs-orphan".to_owned(),
                target_id: "alpha".to_owned(),
                repository: "acme/alpha".to_owned(),
                forge_authority: "github.com".to_owned(),
                run_id: "run-orphan".to_owned(),
                attempt: 1,
                role: "implement".to_owned(),
                source_event: "terminal:merged".to_owned(),
                scorer_id: "efficiency".to_owned(),
                scorer_version: "v1".to_owned(),
                status: QualityScoreStatus::Unavailable,
                label: None,
                score: None,
                passing_score: 0.7,
                passed: None,
                reason: Some("dispatch_in_progress".to_owned()),
                evidence_state: EvidenceState::Partial,
                evidence_refs: vec![],
                run_stage: "merged".to_owned(),
                work_type: Some("implement".to_owned()),
                coder_provider: None,
                coder_model: None,
                judge_provider: Some("codex".to_owned()),
                judge_model: Some("gpt-5.4-mini".to_owned()),
                prompt_version: Some("v1".to_owned()),
                checkout_sha: None,
                config_digest: None,
                worker_revision: None,
                judge_usage: JudgeUsage::default(),
            },
            max_runs_per_day: 20,
            max_spend_usd_per_day: Some(10.0),
            max_cost_per_turn_usd: 0.25,
            judge_run_uuid: orphan_run.to_string(),
            judge_session_id: orphan_sess.to_string(),
            lease_owner: "dead-sweep-owner".to_owned(),
            lease_ttl_secs: -10,
            schema_path: Some(leftover_schema_path.to_string_lossy().into_owned()),
        })
        .await
        .unwrap();
        let mock_reconcile = MockJudgePaseo::new(JudgeBehavior::Valid {
            label: "good",
            cost_usd: 0.0,
        });
        mock_reconcile
            .live_sessions
            .lock()
            .unwrap()
            .insert((orphan_run, orphan_sess), orphan_agent);
        let rep_rec = run_quality_scorer_sweep(
            &db,
            &mock_reconcile,
            &reg,
            dir.path(),
            CancellationToken::new(),
        )
        .await
        .unwrap();
        assert_eq!(rep_rec.cleanups_reconciled, 1);
        assert_eq!(
            mock_reconcile.stopped.lock().unwrap().as_slice(),
            &[orphan_agent]
        );
        assert_eq!(
            mock_reconcile.archived.lock().unwrap().as_slice(),
            &[orphan_agent]
        );
        assert!(
            !leftover_schema_path.exists(),
            "restart reconciliation must remove abandoned schema file"
        );
        assert_eq!(mock_reconcile.calls.load(Ordering::SeqCst), 0);

        drop(db);
        shutdown.cancel();
        let _ = handle.await;
    }

    #[tokio::test]
    async fn sweep_refuses_capped_dispatch_without_cost_limit_and_passes_bound_when_supported() {
        let (dir, db, shutdown, handle) = open_test_db().await;
        insert_terminal_run(&db, "run-cap-1", "merged", true).await;
        let single_rubric = order_up_core::scorers::default_quality_rubrics().remove(0);

        // 1. Provider without cost-limit enforcement under max_spend_usd_per_day:
        // zero judge launches, persisted as Skipped (`cost_limit_unsupported_by_provider`), zero daily usage.
        let scorers = TargetScorersConfig {
            enabled: true,
            sampling_rate: 100,
            judge_provider: Some("codex".to_owned()),
            judge_model: Some("gpt-5.4-mini".to_owned()),
            max_runs_per_day: 10,
            max_spend_usd_per_day: Some(0.40),
            max_cost_per_turn_usd: 0.25,
            timeout_secs: 10,
            rubrics: vec![single_rubric.clone()],
            ..Default::default()
        };
        let reg = registry_with_scorers(scorers);
        let unsupported = MockJudgePaseo::new(JudgeBehavior::Valid {
            label: "good",
            cost_usd: 0.60,
        })
        .with_cost_limit_support(false);
        let rep = run_quality_scorer_sweep(
            &db,
            &unsupported,
            &reg,
            dir.path(),
            CancellationToken::new(),
        )
        .await
        .unwrap();
        assert_eq!(rep.skipped, 1);
        assert_eq!(rep.scored, 0);
        assert_eq!(unsupported.calls.load(Ordering::SeqCst), 0);
        let today = format_utc_seconds(db.now())[..10].to_owned();
        let usage = db
            .daily_quality_scorer_usage("alpha", &today)
            .await
            .unwrap();
        assert_eq!(usage.judge_invocations, 0);

        // 2. Supported provider receives the exact reserved per-turn USD ceiling in the dispatch request.
        insert_terminal_run(&db, "run-cap-2", "merged", true).await;
        let supported = MockJudgePaseo::new(JudgeBehavior::Valid {
            label: "good",
            cost_usd: 0.0,
        })
        .with_cost_limit_support(true);
        let rep2 =
            run_quality_scorer_sweep(&db, &supported, &reg, dir.path(), CancellationToken::new())
                .await
                .unwrap();
        assert_eq!(rep2.scored, 1);
        assert_eq!(supported.calls.load(Ordering::SeqCst), 1);
        assert_eq!(
            supported.observed_max_cost_usd.lock().unwrap().as_slice(),
            &[Some(0.25)]
        );
        // Unknown actual cost remains NULL (never fabricated).
        let rows = db
            .list_quality_scores(&ListQualityScoresFilter {
                run_id: Some("run-cap-2".to_owned()),
                limit: 10,
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].status, QualityScoreStatus::Scored);
        assert!(rows[0].judge_usage.cost_usd.is_none());

        drop(db);
        shutdown.cancel();
        let _ = handle.await;
    }

    #[tokio::test]
    async fn overlapping_sweep_does_not_stop_active_healthy_judge() {
        let (dir, db, shutdown, handle) = open_test_db().await;
        insert_terminal_run(&db, "run-overlap", "merged", true).await;
        let scorers = TargetScorersConfig {
            enabled: true,
            sampling_rate: 100,
            judge_provider: Some("codex".to_owned()),
            judge_model: Some("gpt-5.4-mini".to_owned()),
            max_runs_per_day: 10,
            max_spend_usd_per_day: Some(5.0),
            max_cost_per_turn_usd: 0.25,
            timeout_secs: 30,
            rubrics: vec![order_up_core::scorers::default_quality_rubrics().remove(0)],
            ..Default::default()
        };
        let reg = registry_with_scorers(scorers);

        let release = std::sync::Arc::new(tokio::sync::Notify::new());
        let shared_mock =
            std::sync::Arc::new(MockJudgePaseo::new(JudgeBehavior::BarrierThenValid {
                release: std::sync::Arc::clone(&release),
                label: "excellent",
                cost_usd: 0.02,
            }));

        // Hold A at the judge barrier while B reconciles. Pin the lease clock
        // and poll A only up to the barrier so slow storage cannot turn this
        // live-lease test into a judge timeout or an expired-lease test.
        db.mutations().clock().pin(Some(db.now()));
        let mut sweep_a = Box::pin(run_quality_scorer_sweep(
            &db,
            shared_mock.as_ref(),
            &reg,
            dir.path(),
            CancellationToken::new(),
        ));
        tokio::select! {
            _ = shared_mock.spawned_notify.notified() => {}
            _ = &mut sweep_a => panic!("sweep A finished before reaching the judge barrier"),
        }

        // Run overlapping sweep B against the SAME DB and SAME Paseo adapter while sweep A is live.
        let rep_b = run_quality_scorer_sweep(
            &db,
            shared_mock.as_ref(),
            &reg,
            dir.path(),
            CancellationToken::new(),
        )
        .await
        .unwrap();
        assert_eq!(rep_b.cleanups_reconciled, 0);
        assert_eq!(rep_b.scored, 0);
        assert!(
            shared_mock.stopped.lock().unwrap().is_empty(),
            "overlapping sweep B must NEVER stop sweep A's healthy active judge"
        );
        assert!(
            shared_mock.archived.lock().unwrap().is_empty(),
            "overlapping sweep B must NEVER prematurely archive sweep A's active judge"
        );

        // Release sweep A and verify exactly one launch and one Scored result.
        release.notify_one();
        let rep_a = sweep_a.await.unwrap();
        assert_eq!(rep_a.scored, 1);
        assert_eq!(shared_mock.calls.load(Ordering::SeqCst), 1);
        assert!(shared_mock.stopped.lock().unwrap().is_empty());
        assert_eq!(shared_mock.archived.lock().unwrap().len(), 1);

        drop(db);
        shutdown.cancel();
        let _ = handle.await;
    }

    #[tokio::test]
    async fn ambiguous_timeout_keeps_cleanup_pending_across_empty_first_lookup_until_agent_appears()
    {
        let (dir, db, shutdown, handle) = open_test_db().await;
        insert_terminal_run(&db, "run-late-agent", "merged", true).await;
        let scorers = TargetScorersConfig {
            enabled: true,
            sampling_rate: 100,
            judge_provider: Some("codex".to_owned()),
            judge_model: Some("gpt-5.4-mini".to_owned()),
            max_runs_per_day: 10,
            max_spend_usd_per_day: Some(5.0),
            max_cost_per_turn_usd: 0.25,
            timeout_secs: 5,
            rubrics: vec![order_up_core::scorers::default_quality_rubrics().remove(0)],
            ..Default::default()
        };
        let reg = registry_with_scorers(scorers);

        // First review_sessions lookup returns empty (agent not yet indexed by Paseo);
        // second lookup returns the late agent.
        let mock = MockJudgePaseo::new(JudgeBehavior::SpawnThenHang {
            delay: Duration::from_secs(5),
        })
        .with_hidden_first_lookups(1);

        let rep1 = run_quality_scorer_sweep_inner(
            &db,
            &mock,
            &reg,
            dir.path(),
            CancellationToken::new(),
            SweepTiming {
                turn_timeout: Some(Duration::from_millis(50)),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        assert_eq!(rep1.unavailable, 1);
        assert!(mock.stopped.lock().unwrap().is_empty());
        assert!(mock.archived.lock().unwrap().is_empty());
        assert_eq!(
            db.count_all_pending_scorer_cleanups().await.unwrap(),
            1,
            "empty first lookup must leave ambiguous timeout pending for next sweep"
        );

        // Advance past next_cleanup_at retry delay; second sweep finds the late agent,
        // stops + archives it, clears pending, and makes ZERO redispatches.
        db.clear_scorer_cleanup_schedule_for_test().await.unwrap();
        let rep2 = run_quality_scorer_sweep(&db, &mock, &reg, dir.path(), CancellationToken::new())
            .await
            .unwrap();
        assert_eq!(rep2.cleanups_reconciled, 1);
        assert_eq!(mock.stopped.lock().unwrap().len(), 1);
        assert_eq!(mock.archived.lock().unwrap().len(), 1);
        assert_eq!(mock.calls.load(Ordering::SeqCst), 1, "must not redispatch");
        assert_eq!(db.count_all_pending_scorer_cleanups().await.unwrap(), 0);

        drop(db);
        shutdown.cancel();
        let _ = handle.await;
    }

    #[tokio::test]
    async fn schema_write_failure_consumes_zero_dispatch_budget() {
        use std::os::unix::fs::PermissionsExt;

        let (dir, db, shutdown, handle) = open_test_db().await;
        insert_terminal_run(&db, "run-schema-fail", "merged", true).await;
        let scorer_dir = dir.path().join("quality-scorers");
        std::fs::create_dir_all(&scorer_dir).unwrap();
        std::fs::set_permissions(&scorer_dir, std::fs::Permissions::from_mode(0o555)).unwrap();

        let scorers = TargetScorersConfig {
            enabled: true,
            sampling_rate: 100,
            judge_provider: Some("codex".to_owned()),
            judge_model: Some("gpt-5.4-mini".to_owned()),
            max_runs_per_day: 10,
            max_spend_usd_per_day: Some(1.0),
            max_cost_per_turn_usd: 0.25,
            timeout_secs: 10,
            rubrics: vec![order_up_core::scorers::default_quality_rubrics().remove(0)],
            ..Default::default()
        };
        let reg = registry_with_scorers(scorers);
        let mock = MockJudgePaseo::new(JudgeBehavior::Valid {
            label: "good",
            cost_usd: 0.01,
        });

        let rep = run_quality_scorer_sweep(&db, &mock, &reg, dir.path(), CancellationToken::new())
            .await
            .unwrap();
        // Restore permissions before assertions so TempDir cleanup always succeeds.
        let _ = std::fs::set_permissions(&scorer_dir, std::fs::Permissions::from_mode(0o755));

        assert_eq!(rep.unavailable, 1);
        assert_eq!(rep.scored, 0);
        assert_eq!(mock.calls.load(Ordering::SeqCst), 0);
        let today = format_utc_seconds(db.now())[..10].to_owned();
        let usage = db
            .daily_quality_scorer_usage("alpha", &today)
            .await
            .unwrap();
        assert_eq!(usage.judge_invocations, 0);
        assert_eq!(usage.effective_spend_usd, 0.0);
        assert!(db
            .list_pending_scorer_cleanups(10)
            .await
            .unwrap()
            .is_empty());

        drop(db);
        shutdown.cancel();
        let _ = handle.await;
    }

    #[tokio::test]
    async fn reconciliation_cancels_promptly_and_leaves_remaining_rows_recoverable() {
        let (dir, db, shutdown, handle) = open_test_db().await;
        let reg = registry_with_scorers(TargetScorersConfig::default());

        let mut seeded = Vec::new();
        for idx in 0..4 {
            let run_uuid = Uuid::new_v4();
            let sess_uuid = Uuid::new_v4();
            let agent_uuid = Uuid::new_v4();
            db.claim_quality_score_dispatch(ClaimQualityScoreDispatchRequest {
                base: RecordQualityScoreRequest {
                    id: format!("qs-hang-{idx}"),
                    target_id: "alpha".to_owned(),
                    repository: "acme/alpha".to_owned(),
                    forge_authority: "github.com".to_owned(),
                    run_id: format!("run-hang-{idx}"),
                    attempt: 1,
                    role: "implement".to_owned(),
                    source_event: "terminal:merged".to_owned(),
                    scorer_id: "efficiency".to_owned(),
                    scorer_version: "v1".to_owned(),
                    status: QualityScoreStatus::Unavailable,
                    label: None,
                    score: None,
                    passing_score: 0.7,
                    passed: None,
                    reason: Some("dispatch_in_progress".to_owned()),
                    evidence_state: EvidenceState::Partial,
                    evidence_refs: vec![],
                    run_stage: "merged".to_owned(),
                    work_type: Some("implement".to_owned()),
                    coder_provider: None,
                    coder_model: None,
                    judge_provider: Some("codex".to_owned()),
                    judge_model: Some("gpt-5.4-mini".to_owned()),
                    prompt_version: Some("v1".to_owned()),
                    checkout_sha: None,
                    config_digest: None,
                    worker_revision: None,
                    judge_usage: JudgeUsage::default(),
                },
                max_runs_per_day: 20,
                max_spend_usd_per_day: Some(10.0),
                max_cost_per_turn_usd: 0.25,
                judge_run_uuid: run_uuid.to_string(),
                judge_session_id: sess_uuid.to_string(),
                lease_owner: "dead-owner".to_owned(),
                lease_ttl_secs: -10,
                schema_path: None,
            })
            .await
            .unwrap();
            seeded.push((run_uuid, sess_uuid, agent_uuid));
        }

        let hanging = std::sync::Arc::new(
            MockJudgePaseo::new(JudgeBehavior::Valid {
                label: "good",
                cost_usd: 0.0,
            })
            .with_review_lookup_delay(Duration::from_secs(10)),
        );
        let cancel = CancellationToken::new();
        let cancel_trigger = cancel.clone();
        let waiter = std::sync::Arc::clone(&hanging);
        let trigger = tokio::spawn(async move {
            waiter.lookup_started_notify.notified().await;
            cancel_trigger.cancel();
        });

        let started = Instant::now();
        let rep = run_quality_scorer_sweep(&db, hanging.as_ref(), &reg, dir.path(), cancel)
            .await
            .unwrap();
        let elapsed = started.elapsed();
        let _ = trigger.await;
        assert_eq!(rep.cleanups_reconciled, 0);
        assert!(
            elapsed < Duration::from_secs(1),
            "reconciliation cancellation must return promptly, took {elapsed:?}"
        );
        assert_eq!(db.list_pending_scorer_cleanups(10).await.unwrap().len(), 4);

        // Subsequent uncancelled sweep recovers all 4 remaining rows cleanly.
        let responsive = MockJudgePaseo::new(JudgeBehavior::Valid {
            label: "good",
            cost_usd: 0.0,
        });
        for (run_uuid, sess_uuid, agent_uuid) in &seeded {
            responsive
                .live_sessions
                .lock()
                .unwrap()
                .insert((*run_uuid, *sess_uuid), *agent_uuid);
        }
        let rep2 =
            run_quality_scorer_sweep(&db, &responsive, &reg, dir.path(), CancellationToken::new())
                .await
                .unwrap();
        assert_eq!(rep2.cleanups_reconciled, 4);
        assert_eq!(responsive.stopped.lock().unwrap().len(), 4);
        assert_eq!(responsive.archived.lock().unwrap().len(), 4);
        assert!(db
            .list_pending_scorer_cleanups(10)
            .await
            .unwrap()
            .is_empty());

        drop(db);
        shutdown.cancel();
        let _ = handle.await;
    }

    #[tokio::test]
    async fn strict_raw_payload_validation_persists_invalid_without_entering_scored_count() {
        let (dir, db, shutdown, handle) = open_test_db().await;
        let rubric = order_up_core::scorers::default_quality_rubrics().remove(0);
        let scorers = TargetScorersConfig {
            enabled: true,
            sampling_rate: 100,
            judge_provider: Some("codex".to_owned()),
            judge_model: Some("gpt-5.4-mini".to_owned()),
            max_runs_per_day: 20,
            max_spend_usd_per_day: Some(10.0),
            max_cost_per_turn_usd: 0.25,
            timeout_secs: 10,
            rubrics: vec![rubric],
            ..Default::default()
        };
        let reg = registry_with_scorers(scorers);

        let cases = [
            (
                "run-overlong-reason",
                json!({ "label": "good", "reason": "x".repeat(513) }),
                "exceeds maxLength",
            ),
            (
                "run-padded-label",
                json!({ "label": " good ", "reason": "valid reason" }),
                "undeclared or non-canonical label",
            ),
            (
                "run-null-evidence",
                json!({ "label": "good", "reason": "valid reason", "evidence_refs": null }),
                "must be an array",
            ),
            (
                "run-score-label-mismatch",
                json!({
                    "label": "poor",
                    "score": 1.0,
                    "reason": "Score disagrees with discrete rubric label."
                }),
                "disagrees with rubric score",
            ),
            (
                "run-whitespace-reason",
                json!({ "label": "good", "score": 0.75, "reason": "   " }),
                "must be non-empty",
            ),
        ];
        let expected_count = cases.len();

        for (run_id, payload, expected_err) in cases {
            insert_terminal_run(&db, run_id, "merged", true).await;
            let mock = MockJudgePaseo::new(JudgeBehavior::CustomPayload(payload));
            let rep =
                run_quality_scorer_sweep(&db, &mock, &reg, dir.path(), CancellationToken::new())
                    .await
                    .unwrap();
            assert_eq!(rep.invalid, 1, "expected Invalid for {run_id}");
            assert_eq!(rep.scored, 0, "must not score {run_id}");
            let row = db
                .list_quality_scores(&ListQualityScoresFilter {
                    target_id: Some("alpha".to_owned()),
                    limit: 10,
                    ..Default::default()
                })
                .await
                .unwrap()
                .into_iter()
                .find(|r| r.run_id == run_id)
                .expect("persisted invalid row");
            assert_eq!(row.status, QualityScoreStatus::Invalid);
            assert!(
                row.reason
                    .as_deref()
                    .unwrap_or_default()
                    .contains(expected_err),
                "unexpected invalid reason for {run_id}: {:?}",
                row.reason
            );
        }

        let rows = db
            .list_quality_scores(&ListQualityScoresFilter {
                target_id: Some("alpha".to_owned()),
                limit: 10,
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(rows.len(), expected_count);
        assert!(rows.iter().all(|r| r.status == QualityScoreStatus::Invalid));
        let summary = order_up_core::scorers::summarize_quality_scores(&rows, None);
        assert_eq!(summary.scored_count, 0);
        assert_eq!(
            summary.invalid_count,
            u64::try_from(expected_count).expect("case count fits u64")
        );

        drop(db);
        shutdown.cancel();
        let _ = handle.await;
    }

    #[tokio::test]
    async fn sweep_skips_pre_migration_db_with_zero_judge_calls() {
        let (dir, db, shutdown, handle) = open_test_db().await;
        insert_terminal_run(&db, "run-pre", "merged", true).await;

        // Drop `post_run_quality_scores` through the sole writer to simulate a pre-0031 database.
        db.drop_quality_scores_table_for_test()
            .await
            .expect("drop quality scores table for pre-0031 simulation");

        let scorers = TargetScorersConfig {
            enabled: true,
            sampling_rate: 100,
            judge_provider: Some("codex".to_owned()),
            judge_model: Some("gpt-5.4-mini".to_owned()),
            max_runs_per_day: 20,
            max_spend_usd_per_day: Some(10.0),
            max_cost_per_turn_usd: 0.25,
            timeout_secs: 10,
            ..Default::default()
        };
        let reg = registry_with_scorers(scorers);
        let mock = MockJudgePaseo::new(JudgeBehavior::Valid {
            label: "good",
            cost_usd: 0.01,
        });

        // Two consecutive sweeps on a pre-0031 DB both succeed with zero judge dispatches.
        let r1 = run_quality_scorer_sweep(&db, &mock, &reg, dir.path(), CancellationToken::new())
            .await
            .expect("first sweep on pre-0031 DB succeeds");
        let r2 = run_quality_scorer_sweep(&db, &mock, &reg, dir.path(), CancellationToken::new())
            .await
            .expect("second sweep on pre-0031 DB succeeds");
        assert_eq!(r1.scored, 0);
        assert_eq!(r2.scored, 0);
        assert_eq!(
            mock.calls.load(Ordering::SeqCst),
            0,
            "pre-0031 DB must never dispatch paid judge turns"
        );

        drop(db);
        shutdown.cancel();
        let _ = handle.await;
    }

    #[tokio::test]
    async fn toml_registry_and_production_paseo_cli_launch_uncapped_and_refuse_capped() {
        use order_up_adapters::command::{CommandOutput, CommandRunner, CommandSpec};
        use order_up_adapters::paseo::{PaseoCliClient, PaseoConfig};

        struct RecordingPaseoRunner {
            agent_id: Uuid,
            calls: Mutex<Vec<CommandSpec>>,
            last_labels: Mutex<BTreeMap<String, String>>,
        }

        #[async_trait]
        impl CommandRunner for RecordingPaseoRunner {
            async fn run(&self, spec: CommandSpec) -> AdapterResult<CommandOutput> {
                self.calls.lock().unwrap().push(spec.clone());
                let body = if spec.args.first().map(String::as_str) == Some("workspace") {
                    let cwd = spec
                        .args
                        .windows(2)
                        .find(|w| w[0] == "--path")
                        .map(|w| w[1].as_str())
                        .unwrap_or("/tmp/qs");
                    json!({
                        "workspaceId": "wks_qs_prod",
                        "cwd": cwd,
                        "name": "Quality scorer",
                        "background": true
                    })
                } else if spec.args.first().map(String::as_str) == Some("run") {
                    let mut labels = BTreeMap::new();
                    for pair in spec.args.windows(2) {
                        if pair[0] == "--label" {
                            if let Some((k, v)) = pair[1].split_once('=') {
                                labels.insert(k.to_owned(), v.to_owned());
                            }
                        }
                    }
                    *self.last_labels.lock().unwrap() = labels;
                    json!({
                        "label": "good",
                        "reason": "Clean diff verified through production PaseoCliClient."
                    })
                } else if spec.args.first().map(String::as_str) == Some("ls") {
                    let labels = self.last_labels.lock().unwrap().clone();
                    json!([{
                        "id": self.agent_id.to_string(),
                        "labels": labels
                    }])
                } else {
                    json!({
                        "id": self.agent_id.to_string(),
                        "status": "idle",
                        "provider": "codex",
                        "model": "gpt-5.4-mini",
                        "cwd": "/tmp/qs",
                        "archived": true,
                        "items": []
                    })
                };
                Ok(CommandOutput {
                    status_code: Some(0),
                    stdout: serde_json::to_vec(&body).unwrap(),
                    stderr: Vec::new(),
                })
            }

            async fn run_tail(&self, spec: CommandSpec, _: usize) -> AdapterResult<CommandOutput> {
                self.run(spec).await
            }
        }

        let (dir, db, shutdown, handle) = open_test_db().await;
        // Seed one terminal run for target `uncapped` and one for target `capped`.
        for (target_id, repo, run_id) in [
            ("uncapped", "acme/uncapped", "run-toml-uncapped"),
            ("capped", "acme/capped", "run-toml-capped"),
        ] {
            db.insert_run_with_repository(
                InsertRunRequest {
                    run_id: Some(run_id.to_owned()),
                    issue_id: 201,
                    identifier: "TOML-1".to_owned(),
                    title: "Verify TOML production launch".to_owned(),
                    instructions: String::new(),
                    fingerprint: format!("fp-{run_id}"),
                    target_id: target_id.to_owned(),
                    profile_hash: "ph".to_owned(),
                    stage_id: "implement".to_owned(),
                    stage_hash: None,
                    stage_spec: None,
                    task_spec: None,
                    feedback_parent: None,
                    attach_kind: None,
                    initial_stage: "merged".to_owned(),
                    initial_summary: "Done".to_owned(),
                },
                repo.to_owned(),
                Some("github.com".to_owned()),
            )
            .await
            .unwrap();
        }

        let toml = r#"
version = 2

[targets.uncapped]
name = "Uncapped"
project = "UNC"
repository = "acme/uncapped"
branch = "main"
deployment = "Manual."

[targets.uncapped.scorers]
enabled = true
sampling_rate = 100
judge_provider = "codex"
judge_model = "gpt-5.4-mini"
judge_mode = "read-only"
allow_uncapped_spend = true
max_runs_per_day = 5
timeout_secs = 30

[[targets.uncapped.scorers.rubrics]]
id = "efficiency"
version = "v1"
description = "Grade diff minimality."
passing_score = 0.7
labels = [
  { label = "good", score = 0.75, description = "Solid" },
  { label = "poor", score = 0.25, description = "Weak" },
]

[targets.capped]
name = "Capped"
project = "CAP"
repository = "acme/capped"
branch = "main"
deployment = "Manual."

[targets.capped.scorers]
enabled = true
sampling_rate = 100
judge_provider = "codex"
judge_model = "gpt-5.4-mini"
judge_mode = "read-only"
max_spend_usd_per_day = 2.0
max_runs_per_day = 5
timeout_secs = 30

[[targets.capped.scorers.rubrics]]
id = "efficiency"
version = "v1"
description = "Grade diff minimality."
passing_score = 0.7
labels = [
  { label = "good", score = 0.75, description = "Solid" },
  { label = "poor", score = 0.25, description = "Weak" },
]
"#;
        let reg = ProjectRegistry::from_toml_str(toml).expect("parse real project TOML");
        let agent_id = Uuid::new_v4();
        let runner = std::sync::Arc::new(RecordingPaseoRunner {
            agent_id,
            calls: Mutex::new(Vec::new()),
            last_labels: Mutex::new(BTreeMap::new()),
        });
        let runner_dyn: std::sync::Arc<dyn CommandRunner> = runner.clone();
        let prod_paseo =
            PaseoCliClient::new(runner_dyn, PaseoConfig::new(dir.path().join("paseo-home")));

        let rep =
            run_quality_scorer_sweep(&db, &prod_paseo, &reg, dir.path(), CancellationToken::new())
                .await
                .unwrap();
        assert_eq!(rep.scored, 1, "uncapped TOML target must launch and score");
        assert_eq!(
            rep.skipped, 1,
            "capped TOML target must fail closed with cost_limit_unsupported_by_provider"
        );

        {
            let calls = runner.calls.lock().unwrap();
            let run_calls: Vec<_> = calls
                .iter()
                .filter(|c| c.args.iter().any(|a| a == "run"))
                .collect();
            assert_eq!(
                run_calls.len(),
                1,
                "production PaseoCliClient must spawn exactly 1 judge run (uncapped only), got {run_calls:?}"
            );
            assert!(run_calls[0]
                .args
                .windows(2)
                .any(|w| w == ["--mode", "read-only"]));
        }

        let capped_rows = db
            .list_quality_scores(&ListQualityScoresFilter {
                target_id: Some("capped".to_owned()),
                limit: 10,
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(capped_rows.len(), 1);
        assert_eq!(capped_rows[0].status, QualityScoreStatus::Skipped);
        assert_eq!(
            capped_rows[0].reason.as_deref(),
            Some("cost_limit_unsupported_by_provider")
        );

        drop(db);
        shutdown.cancel();
        let _ = handle.await;
    }

    #[tokio::test]
    async fn concurrent_reconcilers_consume_at_most_one_empty_retry_and_later_sweep_cleans_late_agent(
    ) {
        let (dir, db, shutdown, handle) = open_test_db().await;
        let reg = registry_with_scorers(TargetScorersConfig::default());

        let run_uuid = Uuid::new_v4();
        let sess_uuid = Uuid::new_v4();
        let late_agent = Uuid::new_v4();
        db.claim_quality_score_dispatch(ClaimQualityScoreDispatchRequest {
            base: RecordQualityScoreRequest {
                id: "qs-conc-empty".to_owned(),
                target_id: "alpha".to_owned(),
                repository: "acme/alpha".to_owned(),
                forge_authority: "github.com".to_owned(),
                run_id: "run-conc-empty".to_owned(),
                attempt: 1,
                role: "implement".to_owned(),
                source_event: "terminal:merged".to_owned(),
                scorer_id: "efficiency".to_owned(),
                scorer_version: "v1".to_owned(),
                status: QualityScoreStatus::Unavailable,
                label: None,
                score: None,
                passing_score: 0.7,
                passed: None,
                reason: Some("dispatch_in_progress".to_owned()),
                evidence_state: EvidenceState::Partial,
                evidence_refs: vec![],
                run_stage: "merged".to_owned(),
                work_type: Some("implement".to_owned()),
                coder_provider: None,
                coder_model: None,
                judge_provider: Some("codex".to_owned()),
                judge_model: Some("gpt-5.4-mini".to_owned()),
                prompt_version: Some("v1".to_owned()),
                checkout_sha: None,
                config_digest: None,
                worker_revision: None,
                judge_usage: JudgeUsage::default(),
            },
            max_runs_per_day: 20,
            max_spend_usd_per_day: Some(10.0),
            max_cost_per_turn_usd: 0.25,
            judge_run_uuid: run_uuid.to_string(),
            judge_session_id: sess_uuid.to_string(),
            lease_owner: "sweep-timeout".to_owned(),
            lease_ttl_secs: 60,
            schema_path: None,
        })
        .await
        .unwrap();
        // Simulate initial timeout with 1 empty lookup already recorded, now due for reconciliation.
        assert_eq!(
            db.finalize_quality_score_dispatch(FinalizeQualityScoreDispatchRequest {
                id: "qs-conc-empty".to_owned(),
                lease_owner: "sweep-timeout".to_owned(),
                status: QualityScoreStatus::Unavailable,
                label: None,
                score: None,
                passing_score: 0.7,
                passed: None,
                reason: Some("judge_timeout after 5s".to_owned()),
                evidence_refs: vec![],
                judge_usage: JudgeUsage::default(),
                cleanup_pending: true,
                cleanup_attempts: 1,
                next_cleanup_at_delay_secs: None,
            })
            .await
            .unwrap(),
            FinalizeQualityScoreOutcome::Updated
        );

        // Two overlapping reconcilers both receive empty lookups during the same visibility gap.
        let empty_mock = std::sync::Arc::new(
            MockJudgePaseo::new(JudgeBehavior::Valid {
                label: "good",
                cost_usd: 0.0,
            })
            .with_hidden_first_lookups(5)
            .with_review_lookup_delay(Duration::from_millis(40)),
        );
        let (r1, r2) = tokio::join!(
            run_quality_scorer_sweep(
                &db,
                empty_mock.as_ref(),
                &reg,
                dir.path(),
                CancellationToken::new(),
            ),
            run_quality_scorer_sweep(
                &db,
                empty_mock.as_ref(),
                &reg,
                dir.path(),
                CancellationToken::new(),
            ),
        );
        assert_eq!(r1.unwrap().cleanups_reconciled, 0);
        assert_eq!(r2.unwrap().cleanups_reconciled, 0);
        // Atomic claiming + next_cleanup_at ensures ONLY ONE retry was consumed (1 -> 2, NOT 3!).
        assert_eq!(
            db.scorer_cleanup_attempts_for_test("qs-conc-empty")
                .await
                .unwrap(),
            2
        );
        assert_eq!(db.count_all_pending_scorer_cleanups().await.unwrap(), 1);

        // Even another immediate sweep within the retry interval cannot consume retry #3.
        let r3 = run_quality_scorer_sweep(
            &db,
            empty_mock.as_ref(),
            &reg,
            dir.path(),
            CancellationToken::new(),
        )
        .await
        .unwrap();
        assert_eq!(r3.cleanups_reconciled, 0);
        assert_eq!(
            db.scorer_cleanup_attempts_for_test("qs-conc-empty")
                .await
                .unwrap(),
            2
        );

        // Once the retry interval elapses and Paseo exposes the late agent, a later sweep
        // cleanly stops and archives it.
        db.clear_scorer_cleanup_schedule_for_test().await.unwrap();
        let visible_mock = MockJudgePaseo::new(JudgeBehavior::Valid {
            label: "good",
            cost_usd: 0.0,
        });
        visible_mock
            .live_sessions
            .lock()
            .unwrap()
            .insert((run_uuid, sess_uuid), late_agent);
        let r4 = run_quality_scorer_sweep(
            &db,
            &visible_mock,
            &reg,
            dir.path(),
            CancellationToken::new(),
        )
        .await
        .unwrap();
        assert_eq!(r4.cleanups_reconciled, 1);
        assert_eq!(
            visible_mock.stopped.lock().unwrap().as_slice(),
            &[late_agent]
        );
        assert_eq!(
            visible_mock.archived.lock().unwrap().as_slice(),
            &[late_agent]
        );
        assert_eq!(db.count_all_pending_scorer_cleanups().await.unwrap(), 0);

        drop(db);
        shutdown.cancel();
        let _ = handle.await;
    }

    #[tokio::test]
    async fn slow_failing_cleanups_backoff_and_do_not_starve_newer_recoverable_agent() {
        struct SelectiveSlowPaseo {
            slow_keys: BTreeSet<(Uuid, Uuid)>,
            ok_sessions: BTreeMap<(Uuid, Uuid), Uuid>,
            stopped: Mutex<Vec<Uuid>>,
            archived: Mutex<Vec<Uuid>>,
        }

        #[async_trait]
        impl Paseo for SelectiveSlowPaseo {
            async fn providers(&self) -> AdapterResult<Vec<ProviderInfo>> {
                Ok(Vec::new())
            }
            async fn provider_models(&self, _: &str) -> AdapterResult<Vec<ProviderModel>> {
                Ok(Vec::new())
            }
            async fn inspect_agent(&self, _: Uuid) -> AdapterResult<AgentInspection> {
                unreachable!()
            }
            async fn wait_provider_failure(
                &self,
                _: Uuid,
            ) -> AdapterResult<Option<ProviderFailure>> {
                Ok(None)
            }
            async fn stop_agent(&self, agent_id: Uuid) -> AdapterResult<()> {
                self.stopped.lock().unwrap().push(agent_id);
                Ok(())
            }
            async fn stop_run(&self, _: Uuid) -> AdapterResult<Vec<String>> {
                Ok(Vec::new())
            }
            async fn review_inventory(&self) -> AdapterResult<Vec<ReviewInventoryEntry>> {
                Ok(Vec::new())
            }
            async fn review_sessions(
                &self,
                run_id: Uuid,
                session: Uuid,
            ) -> AdapterResult<Vec<String>> {
                if self.slow_keys.contains(&(run_id, session)) {
                    tokio::time::sleep(Duration::from_secs(5)).await;
                    return Err(AdapterError::unavailable("slow lookup failed"));
                }
                Ok(self
                    .ok_sessions
                    .get(&(run_id, session))
                    .map(|id| vec![id.to_string()])
                    .unwrap_or_default())
            }
            async fn find_coder(
                &self,
                _: &FindSessionQuery,
            ) -> AdapterResult<Option<ObservedSession>> {
                Ok(None)
            }
            async fn observe_review(
                &self,
                _: &ObserveReviewQuery,
            ) -> AdapterResult<Option<ObservedSession>> {
                Ok(None)
            }
            async fn agent_logs(&self, _: Uuid, _: usize) -> AdapterResult<AgentLogs> {
                unreachable!()
            }
            async fn launch_coder(&self, _: &LaunchCoderRequest) -> AdapterResult<Uuid> {
                unreachable!()
            }
            async fn launch_structured_review(
                &self,
                _: &LaunchReviewRequest,
            ) -> AdapterResult<serde_json::Value> {
                unreachable!()
            }
            async fn archive_agent(&self, agent_id: Uuid) -> AdapterResult<()> {
                self.archived.lock().unwrap().push(agent_id);
                Ok(())
            }
        }

        let (dir, db, shutdown, handle) = open_test_db().await;
        let reg = registry_with_scorers(TargetScorersConfig::default());

        let mut slow_keys = BTreeSet::new();
        for idx in 0..2 {
            let run_uuid = Uuid::new_v4();
            let sess_uuid = Uuid::new_v4();
            slow_keys.insert((run_uuid, sess_uuid));
            db.claim_quality_score_dispatch(ClaimQualityScoreDispatchRequest {
                base: RecordQualityScoreRequest {
                    id: format!("qs-slow-{idx}"),
                    target_id: "alpha".to_owned(),
                    repository: "acme/alpha".to_owned(),
                    forge_authority: "github.com".to_owned(),
                    run_id: format!("run-slow-{idx}"),
                    attempt: 1,
                    role: "implement".to_owned(),
                    source_event: "terminal:merged".to_owned(),
                    scorer_id: "efficiency".to_owned(),
                    scorer_version: "v1".to_owned(),
                    status: QualityScoreStatus::Unavailable,
                    label: None,
                    score: None,
                    passing_score: 0.7,
                    passed: None,
                    reason: Some("dispatch_in_progress".to_owned()),
                    evidence_state: EvidenceState::Partial,
                    evidence_refs: vec![],
                    run_stage: "merged".to_owned(),
                    work_type: Some("implement".to_owned()),
                    coder_provider: None,
                    coder_model: None,
                    judge_provider: Some("codex".to_owned()),
                    judge_model: Some("gpt-5.4-mini".to_owned()),
                    prompt_version: Some("v1".to_owned()),
                    checkout_sha: None,
                    config_digest: None,
                    worker_revision: None,
                    judge_usage: JudgeUsage::default(),
                },
                max_runs_per_day: 20,
                max_spend_usd_per_day: Some(10.0),
                max_cost_per_turn_usd: 0.25,
                judge_run_uuid: run_uuid.to_string(),
                judge_session_id: sess_uuid.to_string(),
                lease_owner: "dead-owner".to_owned(),
                lease_ttl_secs: -10,
                schema_path: None,
            })
            .await
            .unwrap();
        }

        // Seed newer recoverable row AFTER the two slow failing rows.
        let ok_run = Uuid::new_v4();
        let ok_sess = Uuid::new_v4();
        let ok_agent = Uuid::new_v4();
        db.claim_quality_score_dispatch(ClaimQualityScoreDispatchRequest {
            base: RecordQualityScoreRequest {
                id: "qs-ok-newer".to_owned(),
                target_id: "alpha".to_owned(),
                repository: "acme/alpha".to_owned(),
                forge_authority: "github.com".to_owned(),
                run_id: "run-ok-newer".to_owned(),
                attempt: 1,
                role: "implement".to_owned(),
                source_event: "terminal:merged".to_owned(),
                scorer_id: "efficiency".to_owned(),
                scorer_version: "v1".to_owned(),
                status: QualityScoreStatus::Unavailable,
                label: None,
                score: None,
                passing_score: 0.7,
                passed: None,
                reason: Some("dispatch_in_progress".to_owned()),
                evidence_state: EvidenceState::Partial,
                evidence_refs: vec![],
                run_stage: "merged".to_owned(),
                work_type: Some("implement".to_owned()),
                coder_provider: None,
                coder_model: None,
                judge_provider: Some("codex".to_owned()),
                judge_model: Some("gpt-5.4-mini".to_owned()),
                prompt_version: Some("v1".to_owned()),
                checkout_sha: None,
                config_digest: None,
                worker_revision: None,
                judge_usage: JudgeUsage::default(),
            },
            max_runs_per_day: 20,
            max_spend_usd_per_day: Some(10.0),
            max_cost_per_turn_usd: 0.25,
            judge_run_uuid: ok_run.to_string(),
            judge_session_id: ok_sess.to_string(),
            lease_owner: "dead-owner".to_owned(),
            lease_ttl_secs: -10,
            schema_path: None,
        })
        .await
        .unwrap();

        let mut ok_sessions = BTreeMap::new();
        ok_sessions.insert((ok_run, ok_sess), ok_agent);
        let paseo = SelectiveSlowPaseo {
            slow_keys,
            ok_sessions,
            stopped: Mutex::new(Vec::new()),
            archived: Mutex::new(Vec::new()),
        };

        let bounded = SweepTiming {
            reconcile_deadline: Duration::from_millis(80),
            failed_cleanup_backoff_secs: 30,
            ..Default::default()
        };
        // Sweep 1 backs off slow-0; Sweep 2 backs off slow-1; Sweep 3 reaches and archives ok_agent.
        let r1 = run_quality_scorer_sweep_inner(
            &db,
            &paseo,
            &reg,
            dir.path(),
            CancellationToken::new(),
            bounded.clone(),
        )
        .await
        .unwrap();
        let r2 = run_quality_scorer_sweep_inner(
            &db,
            &paseo,
            &reg,
            dir.path(),
            CancellationToken::new(),
            bounded.clone(),
        )
        .await
        .unwrap();
        let r3 = run_quality_scorer_sweep_inner(
            &db,
            &paseo,
            &reg,
            dir.path(),
            CancellationToken::new(),
            bounded,
        )
        .await
        .unwrap();

        assert_eq!(
            r1.cleanups_reconciled + r2.cleanups_reconciled + r3.cleanups_reconciled,
            1
        );
        assert_eq!(paseo.stopped.lock().unwrap().as_slice(), &[ok_agent]);
        assert_eq!(paseo.archived.lock().unwrap().as_slice(), &[ok_agent]);
        // Both failing rows remain pending for retry after backoff.
        assert_eq!(db.count_all_pending_scorer_cleanups().await.unwrap(), 2);

        drop(db);
        shutdown.cancel();
        let _ = handle.await;
    }

    #[tokio::test]
    async fn restart_sweeps_untracked_pre_claim_schema_preserves_active_and_uses_zero_budget() {
        let (dir, db, shutdown, handle) = open_test_db().await;
        let scorer_dir = dir.path().join("quality-scorers");
        std::fs::create_dir_all(&scorer_dir).unwrap();

        // 1. Seed a stale untracked schema file (no DB row -> simulates crash between fs::write and claim).
        let crashed_schema =
            scorer_dir.join(format!("schema-efficiency-v1-{}.json", Uuid::new_v4()));
        std::fs::write(&crashed_schema, b"{}").unwrap();

        // 2. Concurrently prepare a live schema file guarded by TempSchemaGuard (not yet claimed in DB).
        let active_schema =
            scorer_dir.join(format!("schema-efficiency-v1-{}.json", Uuid::new_v4()));
        let _active_guard = TempSchemaGuard::new(active_schema.clone());
        std::fs::write(&active_schema, b"{}").unwrap();

        let reg = registry_with_scorers(TargetScorersConfig::default());
        let mock = MockJudgePaseo::new(JudgeBehavior::Valid {
            label: "good",
            cost_usd: 0.0,
        });

        let _ = run_quality_scorer_sweep_inner(
            &db,
            &mock,
            &reg,
            dir.path(),
            CancellationToken::new(),
            SweepTiming {
                stale_untracked_schema_age: Duration::ZERO,
                ..Default::default()
            },
        )
        .await
        .unwrap();

        assert!(
            !crashed_schema.exists(),
            "stale untracked pre-claim schema file must be removed on restart sweep"
        );
        assert!(
            active_schema.exists(),
            "concurrently prepared active schema file must be preserved"
        );
        assert_eq!(mock.calls.load(Ordering::SeqCst), 0);
        let today = format_utc_seconds(db.now())[..10].to_owned();
        let usage = db
            .daily_quality_scorer_usage("alpha", &today)
            .await
            .unwrap();
        assert_eq!(usage.judge_invocations, 0);
        assert_eq!(usage.effective_spend_usd, 0.0);

        drop(_active_guard);
        assert!(!active_schema.exists());
        drop(db);
        shutdown.cancel();
        let _ = handle.await;
    }

    #[tokio::test]
    async fn reassigned_target_fails_closed_and_never_leaks_historical_run_to_new_repo_digest_or_autonomy(
    ) {
        let (dir, db, shutdown, handle) = open_test_db().await;
        // 1. Seed a historical Alpha run on target `alpha` with Alpha's PR URL.
        insert_terminal_run(&db, "run-alpha-historical", "merged", true).await;
        db.set_run_pr_url_for_test(
            "run-alpha-historical".to_owned(),
            "https://github.com/acme/alpha/pull/77".to_owned(),
        )
        .await
        .unwrap();
        // 2. Also seed a run with an unparseable PR URL -> must also fail closed.
        insert_terminal_run(&db, "run-bad-pr-url", "merged", true).await;
        db.set_run_pr_url_for_test(
            "run-bad-pr-url".to_owned(),
            "not-a-valid-forge-url".to_owned(),
        )
        .await
        .unwrap();

        // Remap target `alpha` in the live registry from `acme/alpha` -> `acme/beta`.
        let mut reg = registry_with_scorers(TargetScorersConfig {
            enabled: true,
            sampling_rate: 100,
            judge_provider: Some("codex".to_owned()),
            judge_model: Some("gpt-5.4-mini".to_owned()),
            max_runs_per_day: 20,
            max_spend_usd_per_day: Some(10.0),
            max_cost_per_turn_usd: 0.25,
            timeout_secs: 10,
            rubrics: vec![order_up_core::scorers::default_quality_rubrics().remove(0)],
            ..Default::default()
        });
        reg.targets.get_mut("alpha").unwrap().repository = "acme/beta".to_owned();

        let mock = MockJudgePaseo::new(JudgeBehavior::Valid {
            label: "excellent",
            cost_usd: 0.01,
        });
        let rep = run_quality_scorer_sweep(&db, &mock, &reg, dir.path(), CancellationToken::new())
            .await
            .unwrap();
        assert_eq!(rep.scored, 0);
        assert_eq!(rep.skipped, 0);
        assert_eq!(
            mock.calls.load(Ordering::SeqCst),
            0,
            "mismatched repository provenance must fail closed before judge dispatch"
        );

        // Verify Beta receives zero quality-score rows, zero digest quality_scores, and
        // zero autonomy quality_scores (and never sees Alpha's PR URL).
        let read_db = order_up_db::OrderUpReadDb::open(&dir.path().join("runs.sqlite3"))
            .await
            .unwrap();
        let beta_allowed: BTreeSet<String> = ["acme/beta".to_owned()].into_iter().collect();
        let beta_rows = read_db
            .list_quality_scores(&ListQualityScoresFilter {
                allowed_repos: Some(beta_allowed.clone()),
                limit: 50,
                ..Default::default()
            })
            .await
            .unwrap();
        assert!(
            beta_rows.is_empty(),
            "Beta must receive zero rows from Alpha's historical run"
        );
        let beta_digest_qs = read_db
            .quality_score_summary(None, None, Some(&beta_allowed))
            .await
            .unwrap();
        assert!(
            beta_digest_qs.is_none(),
            "Beta digest must receive zero score contribution from Alpha's historical run"
        );
        let mut target_repos = BTreeMap::new();
        target_repos.insert("alpha".to_owned(), "acme/beta".to_owned());
        let beta_autonomy = read_db
            .verified_autonomy_filtered(&target_repos, 30, None, Some(&beta_allowed), db.now())
            .await
            .unwrap();
        assert!(
            beta_autonomy.quality_scores.is_none(),
            "Beta autonomy report must receive zero score contribution from Alpha's historical run"
        );

        read_db.close().await;
        drop(db);
        shutdown.cancel();
        let _ = handle.await;
    }

    #[tokio::test]
    async fn stale_schema_sweep_honors_cancellation_and_deadline_mid_scan_and_completes_on_followup(
    ) {
        let (dir, db, shutdown, handle) = open_test_db().await;
        let scorer_dir = dir.path().join("quality-scorers");
        std::fs::create_dir_all(&scorer_dir).unwrap();
        let reg = registry_with_scorers(TargetScorersConfig::default());
        let mock = MockJudgePaseo::new(JudgeBehavior::Valid {
            label: "good",
            cost_usd: 0.0,
        });

        let active_schema =
            scorer_dir.join(format!("schema-efficiency-v1-{}.json", Uuid::new_v4()));
        let _active_guard = TempSchemaGuard::new(active_schema.clone());
        std::fs::write(&active_schema, b"{}").unwrap();

        // Part A: Cancellation arrives right after directory traversal starts.
        let mut stale_a = Vec::new();
        for _ in 0..4 {
            let p = scorer_dir.join(format!("schema-efficiency-v1-{}.json", Uuid::new_v4()));
            std::fs::write(&p, b"{}").unwrap();
            stale_a.push(p);
        }
        let scan_started = std::sync::Arc::new(tokio::sync::Notify::new());
        let cancel = CancellationToken::new();
        let cancel_trigger = cancel.clone();
        let started_waiter = std::sync::Arc::clone(&scan_started);
        let trigger = tokio::spawn(async move {
            started_waiter.notified().await;
            cancel_trigger.cancel();
        });

        let t0 = Instant::now();
        let _ = run_quality_scorer_sweep_inner(
            &db,
            &mock,
            &reg,
            dir.path(),
            cancel,
            SweepTiming {
                stale_untracked_schema_age: Duration::ZERO,
                schema_scan_step_delay: Some(Duration::from_secs(5)),
                schema_scan_started: Some(scan_started),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let elapsed_cancel = t0.elapsed();
        let _ = trigger.await;
        assert!(
            elapsed_cancel < Duration::from_secs(1),
            "cancellation mid-scan must return promptly, took {elapsed_cancel:?}"
        );
        assert!(active_schema.exists(), "active file must be preserved");

        // Follow-up uncancelled sweep cleans up all remaining stale files from Part A.
        let _ = run_quality_scorer_sweep_inner(
            &db,
            &mock,
            &reg,
            dir.path(),
            CancellationToken::new(),
            SweepTiming {
                stale_untracked_schema_age: Duration::ZERO,
                ..Default::default()
            },
        )
        .await
        .unwrap();
        assert!(
            stale_a.iter().all(|p| !p.exists()),
            "follow-up sweep must finish removing remaining stale files"
        );
        assert!(
            active_schema.exists(),
            "active file must still be preserved"
        );

        // Part B: Reconciliation deadline expires mid-scan across a backlog; partial progress
        // is preserved and subsequent sweeps finish draining the backlog.
        let mut stale_b = Vec::new();
        for _ in 0..4 {
            let p = scorer_dir.join(format!("schema-efficiency-v1-{}.json", Uuid::new_v4()));
            std::fs::write(&p, b"{}").unwrap();
            stale_b.push(p);
        }
        let t1 = Instant::now();
        let _ = run_quality_scorer_sweep_inner(
            &db,
            &mock,
            &reg,
            dir.path(),
            CancellationToken::new(),
            SweepTiming {
                reconcile_deadline: Duration::from_millis(70),
                stale_untracked_schema_age: Duration::ZERO,
                schema_scan_step_delay: Some(Duration::from_millis(35)),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let elapsed_deadline = t1.elapsed();
        assert!(
            elapsed_deadline < Duration::from_millis(400),
            "deadline expiry mid-scan must return promptly, took {elapsed_deadline:?}"
        );
        assert!(active_schema.exists(), "active file must be preserved");
        assert!(
            stale_b.iter().any(|p| p.exists()),
            "bounded deadline sweep should stop before scanning every slow entry"
        );

        // Subsequent unbounded sweeps finish removing every remaining stale file.
        for _ in 0..3 {
            let _ = run_quality_scorer_sweep_inner(
                &db,
                &mock,
                &reg,
                dir.path(),
                CancellationToken::new(),
                SweepTiming {
                    stale_untracked_schema_age: Duration::ZERO,
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        }
        assert!(
            stale_b.iter().all(|p| !p.exists()),
            "subsequent sweeps must drain remaining stale files"
        );
        assert!(active_schema.exists(), "active file must remain preserved");

        drop(_active_guard);
        drop(db);
        shutdown.cancel();
        let _ = handle.await;
    }

    #[tokio::test]
    async fn owner_cancelled_run_follows_stopped_run_rubric_policy_idempotently() {
        let (dir, db, shutdown, handle) = open_test_db().await;
        // Seed a run in `needs_you` and cancel it via the normal owner-stop path (`request_cancel`).
        insert_terminal_run(&db, "run-owner-cancelled", "needs_you", true).await;
        db.request_cancel("run-owner-cancelled".to_owned())
            .await
            .expect("owner stop transitions needs_you -> cancelled");

        let mut included = order_up_core::scorers::default_quality_rubrics().remove(0);
        included.id = "efficiency".to_owned();
        included.include_failed_runs = true;
        let mut excluded = order_up_core::scorers::default_quality_rubrics().remove(1);
        excluded.id = "test_quality".to_owned();
        excluded.include_failed_runs = false;

        let scorers = TargetScorersConfig {
            enabled: true,
            sampling_rate: 100,
            judge_provider: Some("codex".to_owned()),
            judge_model: Some("gpt-5.4-mini".to_owned()),
            max_runs_per_day: 20,
            max_spend_usd_per_day: Some(10.0),
            max_cost_per_turn_usd: 0.25,
            timeout_secs: 10,
            rubrics: vec![included, excluded],
            ..Default::default()
        };
        let reg = registry_with_scorers(scorers);
        let mock = MockJudgePaseo::new(JudgeBehavior::Valid {
            label: "mixed",
            cost_usd: 0.01,
        });

        let r1 = run_quality_scorer_sweep(&db, &mock, &reg, dir.path(), CancellationToken::new())
            .await
            .unwrap();
        assert_eq!(
            r1.scored, 1,
            "included rubric must score owner-cancelled run"
        );
        assert_eq!(
            r1.skipped, 1,
            "excluded rubric must record failed_runs_excluded skip for owner-cancelled run"
        );
        assert_eq!(mock.calls.load(Ordering::SeqCst), 1);

        let rows = db
            .list_quality_scores(&ListQualityScoresFilter {
                run_id: Some("run-owner-cancelled".to_owned()),
                limit: 10,
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(rows.len(), 2);
        let eff = rows.iter().find(|r| r.scorer_id == "efficiency").unwrap();
        assert_eq!(eff.status, QualityScoreStatus::Scored);
        assert_eq!(eff.run_stage, "cancelled");
        assert_eq!(eff.source_event, "terminal:cancelled");
        let tq = rows.iter().find(|r| r.scorer_id == "test_quality").unwrap();
        assert_eq!(tq.status, QualityScoreStatus::Skipped);
        assert_eq!(tq.reason.as_deref(), Some("failed_runs_excluded"));
        assert_eq!(tq.run_stage, "cancelled");
        assert_eq!(tq.source_event, "terminal:cancelled");

        // Second sweep is strictly idempotent: zero new dispatches and zero new rows.
        let r2 = run_quality_scorer_sweep(&db, &mock, &reg, dir.path(), CancellationToken::new())
            .await
            .unwrap();
        assert_eq!(r2.scored, 0);
        assert_eq!(r2.skipped, 0);
        assert_eq!(mock.calls.load(Ordering::SeqCst), 1);

        drop(db);
        shutdown.cancel();
        let _ = handle.await;
    }

    #[tokio::test]
    async fn verification_phase_telemetry_proves_repository_for_alpha_and_denies_remapped_beta() {
        let (dir, db, shutdown, handle) = open_test_db().await;

        // Seed a run with NO run_provenance, NO pr_url, NO land_queue, and NO prior score row —
        // only real production `verification_phase_telemetry` written via `db.record_phase_telemetry`.
        db.insert_run(InsertRunRequest {
            run_id: Some("run-pt-alpha".to_owned()),
            issue_id: 401,
            identifier: "ALP-401".to_owned(),
            title: "Telemetry-only provenance".to_owned(),
            instructions: String::new(),
            fingerprint: "fp-pt-alpha".to_owned(),
            target_id: "alpha".to_owned(),
            profile_hash: "ph".to_owned(),
            stage_id: "implement".to_owned(),
            stage_hash: None,
            stage_spec: None,
            task_spec: None,
            feedback_parent: None,
            attach_kind: None,
            initial_stage: "failed".to_owned(),
            initial_summary: "Failed verifier".to_owned(),
        })
        .await
        .unwrap();
        db.record_phase_telemetry(vec![order_up_db::RecordPhaseTelemetryRequest {
            target_id: "alpha".to_owned(),
            repository: "acme/alpha".to_owned(),
            source: order_up_core::land_queue::PhaseTelemetrySource::Pipeline,
            tier: "full".to_owned(),
            stage_key: "test".to_owned(),
            phase_name: "unit".to_owned(),
            outcome: order_up_core::land_queue::PhaseTelemetryOutcome::Failed,
            duration_ms: 1200,
            skip_reason: None,
            run_id: Some("run-pt-alpha".to_owned()),
            pr_number: None,
            head_sha: None,
        }])
        .await
        .unwrap();

        let rubrics = order_up_core::scorers::default_quality_rubrics();
        let scorers = TargetScorersConfig {
            enabled: true,
            sampling_rate: 100,
            judge_provider: Some("codex".to_owned()),
            judge_model: Some("gpt-5.4-mini".to_owned()),
            max_runs_per_day: 20,
            max_spend_usd_per_day: Some(10.0),
            max_cost_per_turn_usd: 0.25,
            timeout_secs: 10,
            rubrics: vec![rubrics[0].clone()],
            ..Default::default()
        };
        let mut reg_alpha = registry_with_scorers(scorers.clone());
        // Local/non-web remote has no web forge authority, so slug-only
        // `verification_phase_telemetry` proves Alpha and denies remapped Beta.
        reg_alpha.targets.get_mut("alpha").unwrap().merge.remote =
            Some("/srv/git/acme-alpha.git".to_owned());
        let mock_alpha = MockJudgePaseo::new(JudgeBehavior::Valid {
            label: "good",
            cost_usd: 0.01,
        });
        let r_alpha = run_quality_scorer_sweep(
            &db,
            &mock_alpha,
            &reg_alpha,
            dir.path(),
            CancellationToken::new(),
        )
        .await
        .unwrap();
        assert_eq!(
            r_alpha.scored, 1,
            "production verification_phase_telemetry must authorize scoring under Alpha"
        );
        assert_eq!(mock_alpha.calls.load(Ordering::SeqCst), 1);

        // Now seed a second Alpha telemetry-only run (still no PR URL, queue, or prior score),
        // remap target `alpha` to `acme/beta`, and verify Beta is strictly denied.
        db.insert_run(InsertRunRequest {
            run_id: Some("run-pt-alpha-2".to_owned()),
            issue_id: 402,
            identifier: "ALP-402".to_owned(),
            title: "Telemetry-only provenance 2".to_owned(),
            instructions: String::new(),
            fingerprint: "fp-pt-alpha-2".to_owned(),
            target_id: "alpha".to_owned(),
            profile_hash: "ph".to_owned(),
            stage_id: "implement".to_owned(),
            stage_hash: None,
            stage_spec: None,
            task_spec: None,
            feedback_parent: None,
            attach_kind: None,
            initial_stage: "failed".to_owned(),
            initial_summary: "Failed verifier 2".to_owned(),
        })
        .await
        .unwrap();
        db.record_phase_telemetry(vec![order_up_db::RecordPhaseTelemetryRequest {
            target_id: "alpha".to_owned(),
            repository: "acme/alpha".to_owned(),
            source: order_up_core::land_queue::PhaseTelemetrySource::Pipeline,
            tier: "full".to_owned(),
            stage_key: "test".to_owned(),
            phase_name: "unit".to_owned(),
            outcome: order_up_core::land_queue::PhaseTelemetryOutcome::Failed,
            duration_ms: 900,
            skip_reason: None,
            run_id: Some("run-pt-alpha-2".to_owned()),
            pr_number: None,
            head_sha: None,
        }])
        .await
        .unwrap();

        let mut reg_beta = registry_with_scorers(scorers);
        let beta_profile = reg_beta.targets.get_mut("alpha").unwrap();
        beta_profile.repository = "acme/beta".to_owned();
        beta_profile.merge.remote = Some("/srv/git/acme-beta.git".to_owned());
        let mock_beta = MockJudgePaseo::new(JudgeBehavior::Valid {
            label: "good",
            cost_usd: 0.01,
        });
        let r_beta = run_quality_scorer_sweep(
            &db,
            &mock_beta,
            &reg_beta,
            dir.path(),
            CancellationToken::new(),
        )
        .await
        .unwrap();
        assert_eq!(r_beta.scored, 0);
        assert_eq!(
            mock_beta.calls.load(Ordering::SeqCst),
            0,
            "remapped target Beta must not score run whose verification_phase_telemetry belongs to Alpha"
        );

        drop(db);
        shutdown.cancel();
        let _ = handle.await;
    }

    #[tokio::test]
    async fn missing_provenance_cancelled_run_fails_closed_while_recorded_provenance_scores() {
        let (dir, db, shutdown, handle) = open_test_db().await;

        // 1. Pre-publication cancelled run with ZERO provenance (no run_provenance, no PR URL,
        //    no telemetry, no land_queue) -> remapped target Beta must fail closed.
        db.insert_run(InsertRunRequest {
            run_id: Some("run-unprovenanced-cancelled".to_owned()),
            issue_id: 501,
            identifier: "ALP-501".to_owned(),
            title: "Pre-publication cancelled without provenance".to_owned(),
            instructions: String::new(),
            fingerprint: "fp-unprov-501".to_owned(),
            target_id: "alpha".to_owned(),
            profile_hash: "ph".to_owned(),
            stage_id: "implement".to_owned(),
            stage_hash: None,
            stage_spec: None,
            task_spec: None,
            feedback_parent: None,
            attach_kind: None,
            initial_stage: "needs_you".to_owned(),
            initial_summary: "Waiting".to_owned(),
        })
        .await
        .unwrap();
        db.request_cancel("run-unprovenanced-cancelled".to_owned())
            .await
            .unwrap();

        let scorers = TargetScorersConfig {
            enabled: true,
            sampling_rate: 100,
            judge_provider: Some("codex".to_owned()),
            judge_model: Some("gpt-5.4-mini".to_owned()),
            max_runs_per_day: 20,
            max_spend_usd_per_day: Some(10.0),
            max_cost_per_turn_usd: 0.25,
            timeout_secs: 10,
            rubrics: vec![order_up_core::scorers::default_quality_rubrics().remove(0)],
            ..Default::default()
        };
        let mut reg_beta = registry_with_scorers(scorers.clone());
        reg_beta.targets.get_mut("alpha").unwrap().repository = "acme/beta".to_owned();
        let mock_beta = MockJudgePaseo::new(JudgeBehavior::Valid {
            label: "good",
            cost_usd: 0.01,
        });
        let r_beta = run_quality_scorer_sweep(
            &db,
            &mock_beta,
            &reg_beta,
            dir.path(),
            CancellationToken::new(),
        )
        .await
        .unwrap();
        assert_eq!(r_beta.scored, 0);
        assert_eq!(mock_beta.calls.load(Ordering::SeqCst), 0);

        let read_db = order_up_db::OrderUpReadDb::open(&dir.path().join("runs.sqlite3"))
            .await
            .unwrap();
        let beta_allowed: BTreeSet<String> = ["acme/beta".to_owned()].into_iter().collect();
        assert!(read_db
            .list_quality_scores(&ListQualityScoresFilter {
                allowed_repos: Some(beta_allowed.clone()),
                limit: 20,
                ..Default::default()
            })
            .await
            .unwrap()
            .is_empty());
        assert!(read_db
            .quality_score_summary(None, None, Some(&beta_allowed))
            .await
            .unwrap()
            .is_none());

        // 2. New pre-publication cancelled run with recorded Alpha creation provenance
        //    (no PR URL, no telemetry, no queue entry) IS scoreable under Alpha.
        db.insert_run_with_repository(
            InsertRunRequest {
                run_id: Some("run-recorded-alpha-cancelled".to_owned()),
                issue_id: 502,
                identifier: "ALP-502".to_owned(),
                title: "Pre-publication cancelled with provenance".to_owned(),
                instructions: String::new(),
                fingerprint: "fp-prov-502".to_owned(),
                target_id: "alpha".to_owned(),
                profile_hash: "ph".to_owned(),
                stage_id: "implement".to_owned(),
                stage_hash: None,
                stage_spec: None,
                task_spec: None,
                feedback_parent: None,
                attach_kind: None,
                initial_stage: "needs_you".to_owned(),
                initial_summary: "Waiting".to_owned(),
            },
            "acme/alpha".to_owned(),
            Some("github.com".to_owned()),
        )
        .await
        .unwrap();
        db.request_cancel("run-recorded-alpha-cancelled".to_owned())
            .await
            .unwrap();

        let reg_alpha = registry_with_scorers(scorers);
        let mock_alpha = MockJudgePaseo::new(JudgeBehavior::Valid {
            label: "good",
            cost_usd: 0.01,
        });
        let r_alpha = run_quality_scorer_sweep(
            &db,
            &mock_alpha,
            &reg_alpha,
            dir.path(),
            CancellationToken::new(),
        )
        .await
        .unwrap();
        assert_eq!(
            r_alpha.scored, 1,
            "new pre-publication run with recorded Alpha provenance must score under Alpha"
        );
        assert_eq!(mock_alpha.calls.load(Ordering::SeqCst), 1);

        read_db.close().await;
        drop(db);
        shutdown.cancel();
        let _ = handle.await;
    }

    #[tokio::test]
    async fn mismatched_newer_runs_do_not_starve_older_verified_run_past_candidate_limit() {
        let (dir, db, shutdown, handle) = open_test_db().await;

        // 1. Seed 1 OLDER verified Beta run first.
        db.insert_run_with_repository(
            InsertRunRequest {
                run_id: Some("run-000-older-verified-beta".to_owned()),
                issue_id: 600,
                identifier: "BET-600".to_owned(),
                title: "Older verified Beta run".to_owned(),
                instructions: String::new(),
                fingerprint: "fp-older-beta".to_owned(),
                target_id: "alpha".to_owned(),
                profile_hash: "ph".to_owned(),
                stage_id: "implement".to_owned(),
                stage_hash: None,
                stage_spec: None,
                task_spec: None,
                feedback_parent: None,
                attach_kind: None,
                initial_stage: "merged".to_owned(),
                initial_summary: "Verified".to_owned(),
            },
            "acme/beta".to_owned(),
            Some("github.com".to_owned()),
        )
        .await
        .unwrap();

        // 2. Seed 40 NEWER mismatched / unprovenanced runs (exceeding MAX_SCORER_CANDIDATES_PER_TARGET = 40).
        for idx in 1..=40 {
            let run_id = format!("run-newer-mismatched-{idx:02}");
            if idx % 2 == 0 {
                // Mismatched Alpha provenance.
                insert_terminal_run(&db, &run_id, "merged", false).await;
            } else {
                // Missing provenance entirely.
                db.insert_run(InsertRunRequest {
                    run_id: Some(run_id.clone()),
                    issue_id: 600 + idx,
                    identifier: format!("ALP-{}", 600 + idx),
                    title: "Unprovenanced newer run".to_owned(),
                    instructions: String::new(),
                    fingerprint: format!("fp-{run_id}"),
                    target_id: "alpha".to_owned(),
                    profile_hash: "ph".to_owned(),
                    stage_id: "implement".to_owned(),
                    stage_hash: None,
                    stage_spec: None,
                    task_spec: None,
                    feedback_parent: None,
                    attach_kind: None,
                    initial_stage: "merged".to_owned(),
                    initial_summary: "Old".to_owned(),
                })
                .await
                .unwrap();
            }
        }

        let mut reg_beta = registry_with_scorers(TargetScorersConfig {
            enabled: true,
            sampling_rate: 100,
            judge_provider: Some("codex".to_owned()),
            judge_model: Some("gpt-5.4-mini".to_owned()),
            max_runs_per_day: 50,
            max_spend_usd_per_day: Some(20.0),
            max_cost_per_turn_usd: 0.25,
            timeout_secs: 10,
            rubrics: vec![order_up_core::scorers::default_quality_rubrics().remove(0)],
            ..Default::default()
        });
        reg_beta.targets.get_mut("alpha").unwrap().repository = "acme/beta".to_owned();

        let mock = MockJudgePaseo::new(JudgeBehavior::Valid {
            label: "excellent",
            cost_usd: 0.01,
        });
        let rep =
            run_quality_scorer_sweep(&db, &mock, &reg_beta, dir.path(), CancellationToken::new())
                .await
                .unwrap();
        assert_eq!(
            rep.scored, 1,
            "older verified Beta run must be scored despite 40 newer mismatched runs"
        );
        assert_eq!(
            mock.calls.load(Ordering::SeqCst),
            1,
            "none of the 40 rejected runs may be dispatched"
        );
        let rows = db
            .list_quality_scores(&ListQualityScoresFilter {
                target_id: Some("alpha".to_owned()),
                limit: 50,
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].run_id, "run-000-older-verified-beta");
        assert_eq!(rows[0].repository, "acme/beta");

        drop(db);
        shutdown.cancel();
        let _ = handle.await;
    }

    #[tokio::test]
    async fn bounded_schema_cleanup_resumes_past_persistent_protected_entries_to_remove_later_stale_file(
    ) {
        let (dir, db, shutdown, handle) = open_test_db().await;
        let scorer_dir = dir.path().join("quality-scorers");
        std::fs::create_dir_all(&scorer_dir).unwrap();

        // Seed 6 persistent entries sorted lexicographically BEFORE the stale schema file:
        // 3 unrelated files + 3 guarded active schema files (exceeding max_stale_schema_scan = 4).
        let mut keep_paths = Vec::new();
        for idx in 0..3 {
            let p = scorer_dir.join(format!("aaa-unrelated-{idx}.txt"));
            std::fs::write(&p, b"keep").unwrap();
            keep_paths.push(p);
        }
        let mut active_guards = Vec::new();
        for idx in 0..3 {
            let p = scorer_dir.join(format!("schema-aaa-active-{idx}.json"));
            let guard = TempSchemaGuard::new(p.clone());
            std::fs::write(&p, b"{}").unwrap();
            keep_paths.push(p);
            active_guards.push(guard);
        }
        let later_stale = scorer_dir.join("schema-zzz-stale.json");
        std::fs::write(&later_stale, b"{}").unwrap();

        let reg = registry_with_scorers(TargetScorersConfig::default());
        let mock = MockJudgePaseo::new(JudgeBehavior::Valid {
            label: "good",
            cost_usd: 0.0,
        });
        let bounded = SweepTiming {
            stale_untracked_schema_age: Duration::ZERO,
            max_stale_schema_scan: 4,
            ..Default::default()
        };

        // Sweep 1 + 2 cover all 7 real filesystem entries under scan budget 4,
        // removing the stale schema while preserving every protected entry regardless
        // of OS directory enumeration order.
        for _ in 0..2 {
            let _ = run_quality_scorer_sweep_inner(
                &db,
                &mock,
                &reg,
                dir.path(),
                CancellationToken::new(),
                bounded.clone(),
            )
            .await
            .unwrap();
            assert!(
                keep_paths.iter().all(|p| p.exists()),
                "every persistent unrelated and active guarded entry must remain intact"
            );
        }
        assert!(
            !later_stale.exists(),
            "resumed real-fs sweeps must reach and remove the stale schema"
        );

        drop(active_guards);
        drop(db);
        shutdown.cancel();
        let _ = handle.await;
    }

    #[tokio::test]
    async fn malformed_pr_urls_beyond_five_pages_do_not_starve_older_verified_run() {
        let (dir, db, shutdown, handle) = open_test_db().await;

        // 1. Seed one older verified Beta run whose ID also sorts strictly AFTER every
        //    `run-newer-malformed-*` under `ORDER BY updated DESC, id DESC` even within the same second.
        db.insert_run_with_repository(
            InsertRunRequest {
                run_id: Some("run-000-older-verified-beta-200".to_owned()),
                issue_id: 700,
                identifier: "BET-700".to_owned(),
                title: "Older verified Beta run".to_owned(),
                instructions: String::new(),
                fingerprint: "fp-older-beta-200".to_owned(),
                target_id: "alpha".to_owned(),
                profile_hash: "ph".to_owned(),
                stage_id: "implement".to_owned(),
                stage_hash: None,
                stage_spec: None,
                task_spec: None,
                feedback_parent: None,
                attach_kind: None,
                initial_stage: "merged".to_owned(),
                initial_summary: "Verified Beta run".to_owned(),
            },
            "acme/beta".to_owned(),
            Some("github.com".to_owned()),
        )
        .await
        .unwrap();

        // 2. Seed 200 NEWER runs (5x MAX_SCORER_CANDIDATES_PER_TARGET = 40) with
        //    matching-substring but malformed PR URLs that exact URL parsing rejects.
        let malformed_urls = [
            "https://github.com/acme/beta/pull/not-a-number",
            "https://github.com/acme/beta/pull/0123",
            "https://github.com/acme/beta/pulls/abc",
            "https://github.com/acme/beta/-/merge_requests/bad",
            "https://github.com/extra/acme/beta/pull/42",
            "https://evil.example?x=/acme/beta/pull/42",
            "https://evil.example#/acme/beta/pull/42",
        ];
        for idx in 1..=200 {
            let run_id = format!("run-newer-malformed-{idx:03}");
            db.insert_run(InsertRunRequest {
                run_id: Some(run_id.clone()),
                issue_id: 1000 + idx,
                identifier: format!("MAL-{}", 1000 + idx),
                title: "Malformed PR URL run".to_owned(),
                instructions: String::new(),
                fingerprint: format!("fp-{run_id}"),
                target_id: "alpha".to_owned(),
                profile_hash: "ph".to_owned(),
                stage_id: "implement".to_owned(),
                stage_hash: None,
                stage_spec: None,
                task_spec: None,
                feedback_parent: None,
                attach_kind: None,
                initial_stage: "merged".to_owned(),
                initial_summary: "Malformed PR URL".to_owned(),
            })
            .await
            .unwrap();
            let bad_url = malformed_urls[(idx as usize) % malformed_urls.len()];
            db.set_run_pr_url_for_test(run_id, bad_url.to_owned())
                .await
                .unwrap();
        }

        let mut reg_beta = registry_with_scorers(TargetScorersConfig {
            enabled: true,
            sampling_rate: 100,
            judge_provider: Some("codex".to_owned()),
            judge_model: Some("gpt-5.4-mini".to_owned()),
            max_runs_per_day: 50,
            max_spend_usd_per_day: Some(20.0),
            max_cost_per_turn_usd: 0.25,
            timeout_secs: 10,
            rubrics: vec![order_up_core::scorers::default_quality_rubrics().remove(0)],
            ..Default::default()
        });
        reg_beta.targets.get_mut("alpha").unwrap().repository = "acme/beta".to_owned();

        let mock = MockJudgePaseo::new(JudgeBehavior::Valid {
            label: "excellent",
            cost_usd: 0.01,
        });

        // Across repeated bounded sweeps, the older verified run must be scored
        // and none of the 200 malformed rows may launch a judge.
        let mut total_scored = 0usize;
        for _ in 0..3 {
            let rep = run_quality_scorer_sweep(
                &db,
                &mock,
                &reg_beta,
                dir.path(),
                CancellationToken::new(),
            )
            .await
            .unwrap();
            total_scored += rep.scored;
        }
        assert_eq!(
            total_scored, 1,
            "older verified Beta run must be scored despite 200 newer malformed PR URLs"
        );
        assert_eq!(
            mock.calls.load(Ordering::SeqCst),
            1,
            "none of the 200 malformed URL rows may launch a judge"
        );
        let rows = db
            .list_quality_scores(&ListQualityScoresFilter {
                target_id: Some("alpha".to_owned()),
                limit: 50,
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].run_id, "run-000-older-verified-beta-200");
        assert_eq!(rows[0].repository, "acme/beta");

        drop(db);
        shutdown.cancel();
        let _ = handle.await;
    }

    #[tokio::test]
    async fn bounded_schema_cleanup_resumes_stream_past_10000_entries_with_bounded_enumeration() {
        struct DeterministicStream {
            entries: std::sync::Arc<Vec<String>>,
            pos: usize,
            next_calls: std::sync::Arc<AtomicUsize>,
        }

        #[async_trait::async_trait]
        impl SchemaDirStream for DeterministicStream {
            async fn next_entry(&mut self) -> std::io::Result<SchemaDirStep> {
                self.next_calls.fetch_add(1, Ordering::SeqCst);
                if self.pos < self.entries.len() {
                    let name = self.entries[self.pos].clone();
                    self.pos += 1;
                    Ok(SchemaDirStep::Entry(Some(name)))
                } else {
                    Ok(SchemaDirStep::End)
                }
            }
        }

        struct DeterministicOpener {
            entries: std::sync::Arc<Vec<String>>,
            open_calls: std::sync::Arc<AtomicUsize>,
            next_calls: std::sync::Arc<AtomicUsize>,
        }

        #[async_trait::async_trait]
        impl SchemaDirOpener for DeterministicOpener {
            async fn open(&self, _dir: &Path) -> std::io::Result<Box<dyn SchemaDirStream>> {
                self.open_calls.fetch_add(1, Ordering::SeqCst);
                Ok(Box::new(DeterministicStream {
                    entries: std::sync::Arc::clone(&self.entries),
                    pos: 0,
                    next_calls: std::sync::Arc::clone(&self.next_calls),
                }))
            }
        }

        let (dir, db, shutdown, handle) = open_test_db().await;
        let scorer_dir = dir.path().join("quality-scorers");
        std::fs::create_dir_all(&scorer_dir).unwrap();

        let protected_active = scorer_dir.join("schema-protected-active.json");
        let active_guard = TempSchemaGuard::new(protected_active.clone());
        std::fs::write(&protected_active, b"{}").unwrap();

        let protected_tracked = scorer_dir.join("schema-protected-tracked.json");
        std::fs::write(&protected_tracked, b"{}").unwrap();
        // Track `protected_tracked` in DB via a pending scorer claim.
        insert_terminal_run(&db, "run-tracked-schema", "merged", false).await;
        let _ = db
            .claim_quality_score_dispatch(ClaimQualityScoreDispatchRequest {
                base: RecordQualityScoreRequest {
                    id: "claim-tracked-schema".to_owned(),
                    target_id: "alpha".to_owned(),
                    repository: "acme/alpha".to_owned(),
                    forge_authority: "github.com".to_owned(),
                    run_id: "run-tracked-schema".to_owned(),
                    attempt: 1,
                    role: "implement".to_owned(),
                    source_event: "terminal:merged".to_owned(),
                    scorer_id: "efficiency".to_owned(),
                    scorer_version: "v1".to_owned(),
                    status: QualityScoreStatus::Unavailable,
                    label: None,
                    score: None,
                    passing_score: 0.7,
                    passed: None,
                    reason: Some("dispatch_in_progress".to_owned()),
                    evidence_state: EvidenceState::Partial,
                    evidence_refs: vec![],
                    run_stage: "merged".to_owned(),
                    work_type: Some("implement".to_owned()),
                    coder_provider: None,
                    coder_model: None,
                    judge_provider: Some("codex".to_owned()),
                    judge_model: Some("gpt-5.4-mini".to_owned()),
                    prompt_version: Some("v1".to_owned()),
                    checkout_sha: None,
                    config_digest: None,
                    worker_revision: None,
                    judge_usage: JudgeUsage::default(),
                },
                max_runs_per_day: 50,
                max_spend_usd_per_day: Some(10.0),
                max_cost_per_turn_usd: 0.05,
                judge_run_uuid: Uuid::new_v4().to_string(),
                judge_session_id: Uuid::new_v4().to_string(),
                lease_owner: "owner-tracked".to_owned(),
                lease_ttl_secs: 600,
                schema_path: Some(protected_tracked.to_string_lossy().into_owned()),
            })
            .await
            .unwrap();

        let stale_beyond_10k = scorer_dir.join("schema-stale-beyond-10k.json");
        std::fs::write(&stale_beyond_10k, b"{}").unwrap();

        // Construct a deterministic directory listing with 10,050 persistent entries
        // ahead of the stale schema file (total 10,053 entries).
        let mut listing = Vec::with_capacity(10_053);
        listing.push("schema-protected-tracked.json".to_owned());
        for idx in 1..=10_050 {
            listing.push(format!("persistent-entry-{idx:05}.txt"));
        }
        listing.push("schema-protected-active.json".to_owned());
        listing.push("schema-stale-beyond-10k.json".to_owned());

        let open_calls = std::sync::Arc::new(AtomicUsize::new(0));
        let next_calls = std::sync::Arc::new(AtomicUsize::new(0));
        let opener = std::sync::Arc::new(DeterministicOpener {
            entries: std::sync::Arc::new(listing),
            open_calls: std::sync::Arc::clone(&open_calls),
            next_calls: std::sync::Arc::clone(&next_calls),
        });

        let reg = registry_with_scorers(TargetScorersConfig::default());
        let mock = MockJudgePaseo::new(JudgeBehavior::Valid {
            label: "good",
            cost_usd: 0.0,
        });
        let budget = 256usize;
        let timing = SweepTiming {
            stale_untracked_schema_age: Duration::ZERO,
            max_stale_schema_scan: budget,
            schema_dir_opener: Some(opener),
            ..Default::default()
        };

        let mut removed_on_sweep = None;
        for sweep_idx in 1..=45 {
            let before = next_calls.load(Ordering::SeqCst);
            let _ = run_quality_scorer_sweep_inner(
                &db,
                &mock,
                &reg,
                dir.path(),
                CancellationToken::new(),
                timing.clone(),
            )
            .await
            .unwrap();
            let enumerated = next_calls.load(Ordering::SeqCst) - before;
            assert!(
                enumerated <= budget,
                "sweep {sweep_idx} enumerated {enumerated} entries, exceeding budget {budget}"
            );
            assert!(
                protected_active.exists() && protected_tracked.exists(),
                "protected schema files must survive every sweep"
            );
            if sweep_idx == 1 {
                assert!(
                    stale_beyond_10k.exists(),
                    "sweep 1 must stop at budget {budget} well before entry 10,052"
                );
            }
            if !stale_beyond_10k.exists() && removed_on_sweep.is_none() {
                removed_on_sweep = Some(sweep_idx);
                break;
            }
        }

        assert!(
            removed_on_sweep.is_some(),
            "resumed directory traversal must reach and remove stale file beyond entry 10,000"
        );
        assert_eq!(
            open_calls.load(Ordering::SeqCst),
            1,
            "traversal must resume one open stream without reopening mid-pass"
        );
        assert!(protected_active.exists());
        assert!(protected_tracked.exists());

        // One more sweep after EOF must reopen a fresh directory stream.
        let _ = run_quality_scorer_sweep_inner(
            &db,
            &mock,
            &reg,
            dir.path(),
            CancellationToken::new(),
            timing,
        )
        .await
        .unwrap();
        assert_eq!(
            open_calls.load(Ordering::SeqCst),
            2,
            "after reaching EOF, the next sweep must open a fresh stream"
        );

        drop(active_guard);
        drop(db);
        shutdown.cancel();
        let _ = handle.await;
    }

    #[tokio::test]
    async fn embedded_nul_pr_urls_do_not_starve_older_verified_run() {
        let (dir, db, shutdown, handle) = open_test_db().await;

        // 1. Seed one older valid Beta run (with ID sorting strictly after all `run-newer-nul-*`).
        db.insert_run_with_repository(
            InsertRunRequest {
                run_id: Some("run-000-older-valid-beta-nul".to_owned()),
                issue_id: 800,
                identifier: "BET-800".to_owned(),
                title: "Older valid Beta run".to_owned(),
                instructions: String::new(),
                fingerprint: "fp-older-beta-nul".to_owned(),
                target_id: "alpha".to_owned(),
                profile_hash: "ph".to_owned(),
                stage_id: "implement".to_owned(),
                stage_hash: None,
                stage_spec: None,
                task_spec: None,
                feedback_parent: None,
                attach_kind: None,
                initial_stage: "merged".to_owned(),
                initial_summary: "Valid Beta run".to_owned(),
            },
            "acme/beta".to_owned(),
            Some("github.com".to_owned()),
        )
        .await
        .unwrap();

        // 2. Seed 40 newer runs whose PR URL ends in `/pull/1\0x` (embedded NUL byte
        //    after a valid-looking prefix that SQLite string functions would otherwise truncate).
        for idx in 1..=40 {
            let run_id = format!("run-newer-nul-{idx:02}");
            db.insert_run(InsertRunRequest {
                run_id: Some(run_id.clone()),
                issue_id: 2000 + idx,
                identifier: format!("NUL-{}", 2000 + idx),
                title: "Embedded NUL PR URL run".to_owned(),
                instructions: String::new(),
                fingerprint: format!("fp-{run_id}"),
                target_id: "alpha".to_owned(),
                profile_hash: "ph".to_owned(),
                stage_id: "implement".to_owned(),
                stage_hash: None,
                stage_spec: None,
                task_spec: None,
                feedback_parent: None,
                attach_kind: None,
                initial_stage: "merged".to_owned(),
                initial_summary: "Malformed NUL URL".to_owned(),
            })
            .await
            .unwrap();
            db.set_run_pr_url_for_test(
                run_id,
                format!("https://github.com/acme/beta/pull/{idx}\0x"),
            )
            .await
            .unwrap();
        }

        let mut reg_beta = registry_with_scorers(TargetScorersConfig {
            enabled: true,
            sampling_rate: 100,
            judge_provider: Some("codex".to_owned()),
            judge_model: Some("gpt-5.4-mini".to_owned()),
            max_runs_per_day: 50,
            max_spend_usd_per_day: Some(20.0),
            max_cost_per_turn_usd: 0.25,
            timeout_secs: 10,
            rubrics: vec![order_up_core::scorers::default_quality_rubrics().remove(0)],
            ..Default::default()
        });
        reg_beta.targets.get_mut("alpha").unwrap().repository = "acme/beta".to_owned();

        let mock = MockJudgePaseo::new(JudgeBehavior::Valid {
            label: "excellent",
            cost_usd: 0.01,
        });
        let rep =
            run_quality_scorer_sweep(&db, &mock, &reg_beta, dir.path(), CancellationToken::new())
                .await
                .unwrap();
        assert_eq!(
            rep.scored, 1,
            "older valid Beta run must be scored despite 40 newer embedded-NUL PR URLs"
        );
        assert_eq!(
            mock.calls.load(Ordering::SeqCst),
            1,
            "none of the 40 embedded-NUL PR URL rows may launch a judge"
        );
        let rows = db
            .list_quality_scores(&ListQualityScoresFilter {
                target_id: Some("alpha".to_owned()),
                limit: 50,
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].run_id, "run-000-older-valid-beta-nul");
        assert_eq!(rows[0].repository, "acme/beta");

        drop(db);
        shutdown.cancel();
        let _ = handle.await;
    }

    #[tokio::test]
    async fn deadline_during_next_entry_retains_traversal_progress_without_reopening() {
        struct StallingNextStream {
            entries: std::sync::Arc<Vec<String>>,
            pos: usize,
            stall_index: usize,
            gate: std::sync::Arc<tokio::sync::Notify>,
            next_calls: std::sync::Arc<AtomicUsize>,
        }

        #[async_trait::async_trait]
        impl SchemaDirStream for StallingNextStream {
            async fn next_entry(&mut self) -> std::io::Result<SchemaDirStep> {
                self.next_calls.fetch_add(1, Ordering::SeqCst);
                if self.pos == self.stall_index {
                    self.gate.notified().await;
                }
                if self.pos < self.entries.len() {
                    let name = self.entries[self.pos].clone();
                    self.pos += 1;
                    Ok(SchemaDirStep::Entry(Some(name)))
                } else {
                    Ok(SchemaDirStep::End)
                }
            }
        }

        struct StallingOpener {
            entries: std::sync::Arc<Vec<String>>,
            stall_index: usize,
            gate: std::sync::Arc<tokio::sync::Notify>,
            open_calls: std::sync::Arc<AtomicUsize>,
            next_calls: std::sync::Arc<AtomicUsize>,
        }

        #[async_trait::async_trait]
        impl SchemaDirOpener for StallingOpener {
            async fn open(&self, _dir: &Path) -> std::io::Result<Box<dyn SchemaDirStream>> {
                self.open_calls.fetch_add(1, Ordering::SeqCst);
                Ok(Box::new(StallingNextStream {
                    entries: std::sync::Arc::clone(&self.entries),
                    pos: 0,
                    stall_index: self.stall_index,
                    gate: std::sync::Arc::clone(&self.gate),
                    next_calls: std::sync::Arc::clone(&self.next_calls),
                }))
            }
        }

        let (dir, db, shutdown, handle) = open_test_db().await;
        let scorer_dir = dir.path().join("quality-scorers");
        std::fs::create_dir_all(&scorer_dir).unwrap();

        let protected_active = scorer_dir.join("schema-protected-stall.json");
        let active_guard = TempSchemaGuard::new(protected_active.clone());
        std::fs::write(&protected_active, b"{}").unwrap();

        let stale_after_stall = scorer_dir.join("schema-stale-after-stall.json");
        std::fs::write(&stale_after_stall, b"{}").unwrap();

        // Prefix of 2 retained entries followed by the stale schema whose `next_entry()`
        // stalls past sweep 1's reconciliation deadline.
        let listing = vec![
            "persistent-prefix-0.txt".to_owned(),
            "schema-protected-stall.json".to_owned(),
            "schema-stale-after-stall.json".to_owned(),
        ];

        let gate = std::sync::Arc::new(tokio::sync::Notify::new());
        let open_calls = std::sync::Arc::new(AtomicUsize::new(0));
        let next_calls = std::sync::Arc::new(AtomicUsize::new(0));
        let opener = std::sync::Arc::new(StallingOpener {
            entries: std::sync::Arc::new(listing),
            stall_index: 2,
            gate: std::sync::Arc::clone(&gate),
            open_calls: std::sync::Arc::clone(&open_calls),
            next_calls: std::sync::Arc::clone(&next_calls),
        });

        let reg = registry_with_scorers(TargetScorersConfig::default());
        let mock = MockJudgePaseo::new(JudgeBehavior::Valid {
            label: "good",
            cost_usd: 0.0,
        });

        // Sweep 1 enumerates entries 0 and 1, then expires its deadline INSIDE `next_entry()` for entry 2.
        // Entry 2 stalls until the gate opens, so the deadline always expires there; it only
        // needs enough headroom for setup and entries 0..1 to finish on a loaded host.
        let _ = run_quality_scorer_sweep_inner(
            &db,
            &mock,
            &reg,
            dir.path(),
            CancellationToken::new(),
            SweepTiming {
                reconcile_deadline: Duration::from_secs(2),
                stale_untracked_schema_age: Duration::ZERO,
                schema_dir_opener: Some(
                    std::sync::Arc::clone(&opener) as std::sync::Arc<dyn SchemaDirOpener>
                ),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        assert_eq!(open_calls.load(Ordering::SeqCst), 1);
        assert_eq!(
            next_calls.load(Ordering::SeqCst),
            3,
            "sweep 1 must have consumed prefix entries 0 and 1 and entered next_entry() for entry 2"
        );
        assert!(
            stale_after_stall.exists(),
            "entry 2 was still pending when sweep 1 deadline expired"
        );
        assert!(protected_active.exists());

        // Unblock the in-flight `next_entry()` future and run sweep 2.
        gate.notify_one();
        let _ = run_quality_scorer_sweep_inner(
            &db,
            &mock,
            &reg,
            dir.path(),
            CancellationToken::new(),
            SweepTiming {
                stale_untracked_schema_age: Duration::ZERO,
                schema_dir_opener: Some(opener),
                ..Default::default()
            },
        )
        .await
        .unwrap();

        assert!(
            !stale_after_stall.exists(),
            "sweep 2 must resume the parked in-flight next_entry() and remove the stale file"
        );
        assert!(protected_active.exists());
        assert_eq!(
            open_calls.load(Ordering::SeqCst),
            1,
            "sweep 2 must NOT reopen the directory after a deadline inside next_entry()"
        );
        assert_eq!(
            next_calls.load(Ordering::SeqCst),
            4,
            "sweep 2 must resume entry 2 and read End without re-enumerating entries 0..1"
        );

        drop(active_guard);
        drop(db);
        shutdown.cancel();
        let _ = handle.await;
    }

    #[tokio::test]
    async fn query_and_fragment_pr_paths_are_rejected_and_repo_named_pulls_scores_once() {
        let (dir, db, shutdown, handle) = open_test_db().await;

        // Part A: Runs whose only apparent PR path occurs in a query or fragment must NOT
        // qualify as Beta provenance, while a genuine Beta PR still scores.
        for (idx, (run_id, url)) in [
            (
                "run-query-spoof",
                "https://evil.example?x=/acme/beta/pull/1",
            ),
            (
                "run-fragment-spoof",
                "https://evil.example#/acme/beta/pull/2",
            ),
            ("run-genuine-beta-pr", "https://github.com/acme/beta/pull/3"),
        ]
        .into_iter()
        .enumerate()
        {
            db.insert_run(InsertRunRequest {
                run_id: Some(run_id.to_owned()),
                issue_id: 3000 + idx as i64,
                identifier: format!("QRY-{idx}"),
                title: format!("URL check {run_id}"),
                instructions: String::new(),
                fingerprint: format!("fp-{run_id}"),
                target_id: "alpha".to_owned(),
                profile_hash: "ph".to_owned(),
                stage_id: "implement".to_owned(),
                stage_hash: None,
                stage_spec: None,
                task_spec: None,
                feedback_parent: None,
                attach_kind: None,
                initial_stage: "merged".to_owned(),
                initial_summary: "URL provenance test".to_owned(),
            })
            .await
            .unwrap();
            db.set_run_pr_url_for_test(run_id.to_owned(), url.to_owned())
                .await
                .unwrap();
        }

        let mut reg_beta = registry_with_scorers(TargetScorersConfig {
            enabled: true,
            sampling_rate: 100,
            judge_provider: Some("codex".to_owned()),
            judge_model: Some("gpt-5.4-mini".to_owned()),
            max_runs_per_day: 50,
            max_spend_usd_per_day: Some(20.0),
            max_cost_per_turn_usd: 0.25,
            timeout_secs: 10,
            rubrics: vec![order_up_core::scorers::default_quality_rubrics().remove(0)],
            ..Default::default()
        });
        reg_beta.targets.get_mut("alpha").unwrap().repository = "acme/beta".to_owned();

        let mock_beta = MockJudgePaseo::new(JudgeBehavior::Valid {
            label: "excellent",
            cost_usd: 0.01,
        });
        let rep_beta = run_quality_scorer_sweep(
            &db,
            &mock_beta,
            &reg_beta,
            dir.path(),
            CancellationToken::new(),
        )
        .await
        .unwrap();
        assert_eq!(rep_beta.scored, 1);
        assert_eq!(
            mock_beta.calls.load(Ordering::SeqCst),
            1,
            "query/fragment spoof URLs must trigger zero judge launches"
        );
        let beta_rows = db
            .list_quality_scores(&ListQualityScoresFilter {
                allowed_repos: Some(BTreeSet::from(["acme/beta".to_owned()])),
                limit: 50,
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(beta_rows.len(), 1);
        assert_eq!(beta_rows[0].run_id, "run-genuine-beta-pr");

        // Part B: A repository literally named `pulls` (`acme/pulls/pull/42`) must pass
        // both core URL parsing and SQL candidate selection and score exactly once.
        let pr = PrRef::parse("https://github.com/acme/pulls/pull/42").unwrap();
        assert_eq!(pr.repo().path().as_str(), "acme/pulls");
        db.insert_run(InsertRunRequest {
            run_id: Some("run-repo-named-pulls".to_owned()),
            issue_id: 3100,
            identifier: "PLS-42".to_owned(),
            title: "Repo named pulls".to_owned(),
            instructions: String::new(),
            fingerprint: "fp-repo-named-pulls".to_owned(),
            target_id: "pulls-target".to_owned(),
            profile_hash: "ph".to_owned(),
            stage_id: "implement".to_owned(),
            stage_hash: None,
            stage_spec: None,
            task_spec: None,
            feedback_parent: None,
            attach_kind: None,
            initial_stage: "merged".to_owned(),
            initial_summary: "Repo named pulls".to_owned(),
        })
        .await
        .unwrap();
        db.set_run_pr_url_for_test(
            "run-repo-named-pulls".to_owned(),
            "https://github.com/acme/pulls/pull/42".to_owned(),
        )
        .await
        .unwrap();

        let mut reg_pulls = registry_with_scorers(TargetScorersConfig {
            enabled: true,
            sampling_rate: 100,
            judge_provider: Some("codex".to_owned()),
            judge_model: Some("gpt-5.4-mini".to_owned()),
            max_runs_per_day: 50,
            max_spend_usd_per_day: Some(20.0),
            max_cost_per_turn_usd: 0.25,
            timeout_secs: 10,
            rubrics: vec![order_up_core::scorers::default_quality_rubrics().remove(0)],
            ..Default::default()
        });
        let mut profile = reg_pulls.targets.remove("alpha").unwrap();
        profile.repository = "acme/pulls".to_owned();
        reg_pulls.targets.insert("pulls-target".to_owned(), profile);

        let mock_pulls = MockJudgePaseo::new(JudgeBehavior::Valid {
            label: "excellent",
            cost_usd: 0.01,
        });
        let rep_pulls = run_quality_scorer_sweep(
            &db,
            &mock_pulls,
            &reg_pulls,
            dir.path(),
            CancellationToken::new(),
        )
        .await
        .unwrap();
        assert_eq!(
            rep_pulls.scored, 1,
            "acme/pulls/pull/42 must be selected and scored exactly once"
        );
        assert_eq!(mock_pulls.calls.load(Ordering::SeqCst), 1);

        let pulls_rows = db
            .list_quality_scores(&ListQualityScoresFilter {
                allowed_repos: Some(BTreeSet::from(["acme/pulls".to_owned()])),
                limit: 50,
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(pulls_rows.len(), 1);
        assert_eq!(pulls_rows[0].run_id, "run-repo-named-pulls");
        assert_eq!(pulls_rows[0].repository, "acme/pulls");

        drop(db);
        shutdown.cancel();
        let _ = handle.await;
    }

    #[tokio::test]
    async fn unrelated_forge_host_is_rejected_while_configured_non_github_forge_and_durable_provenance_score(
    ) {
        let (dir, db, shutdown, handle) = open_test_db().await;

        // Part A: Target configured for default GitHub (`github.com/acme/beta`).
        // Seed two URL-only runs with identical slug `acme/beta` on different hosts
        // (no durable provenance): only the `github.com` run may launch and score.
        for (idx, (run_id, url)) in [
            (
                "run-other-forge-beta",
                "https://other.example/acme/beta/pull/42",
            ),
            ("run-github-beta", "https://github.com/acme/beta/pull/43"),
        ]
        .into_iter()
        .enumerate()
        {
            db.insert_run(InsertRunRequest {
                run_id: Some(run_id.to_owned()),
                issue_id: 4000 + idx as i64,
                identifier: format!("FRG-{idx}"),
                title: format!("Forge host check {run_id}"),
                instructions: String::new(),
                fingerprint: format!("fp-{run_id}"),
                target_id: "alpha".to_owned(),
                profile_hash: "ph".to_owned(),
                stage_id: "implement".to_owned(),
                stage_hash: None,
                stage_spec: None,
                task_spec: None,
                feedback_parent: None,
                attach_kind: None,
                initial_stage: "merged".to_owned(),
                initial_summary: "Forge provenance test".to_owned(),
            })
            .await
            .unwrap();
            db.set_run_pr_url_for_test(run_id.to_owned(), url.to_owned())
                .await
                .unwrap();
        }

        let mut reg_gh = registry_with_scorers(TargetScorersConfig {
            enabled: true,
            sampling_rate: 100,
            judge_provider: Some("codex".to_owned()),
            judge_model: Some("gpt-5.4-mini".to_owned()),
            max_runs_per_day: 50,
            max_spend_usd_per_day: Some(20.0),
            max_cost_per_turn_usd: 0.25,
            timeout_secs: 10,
            rubrics: vec![order_up_core::scorers::default_quality_rubrics().remove(0)],
            ..Default::default()
        });
        reg_gh.targets.get_mut("alpha").unwrap().repository = "acme/beta".to_owned();

        let mock_gh = MockJudgePaseo::new(JudgeBehavior::Valid {
            label: "excellent",
            cost_usd: 0.01,
        });
        let rep_gh =
            run_quality_scorer_sweep(&db, &mock_gh, &reg_gh, dir.path(), CancellationToken::new())
                .await
                .unwrap();
        assert_eq!(rep_gh.scored, 1);
        assert_eq!(
            mock_gh.calls.load(Ordering::SeqCst),
            1,
            "unrelated forge host must not launch a judge"
        );
        let gh_rows = db
            .list_quality_scores(&ListQualityScoresFilter {
                allowed_repos: Some(BTreeSet::from(["acme/beta".to_owned()])),
                limit: 50,
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(gh_rows.len(), 1);
        assert_eq!(gh_rows[0].run_id, "run-github-beta");
        assert_eq!(gh_rows[0].forge_authority, "github.com");

        // Part B: Configured non-GitHub forge (`gitlab.example.com`) accepts its own MR URL
        // and rejects a `github.com` URL for the same slug.
        for (idx, (run_id, url)) in [
            (
                "run-gitlab-reject-github",
                "https://github.com/acme/gamma/pull/9",
            ),
            (
                "run-gitlab-accept-mr",
                "https://gitlab.example.com/acme/gamma/-/merge_requests/19",
            ),
        ]
        .into_iter()
        .enumerate()
        {
            db.insert_run(InsertRunRequest {
                run_id: Some(run_id.to_owned()),
                issue_id: 4100 + idx as i64,
                identifier: format!("GLB-{idx}"),
                title: format!("GitLab forge check {run_id}"),
                instructions: String::new(),
                fingerprint: format!("fp-{run_id}"),
                target_id: "gamma".to_owned(),
                profile_hash: "ph".to_owned(),
                stage_id: "implement".to_owned(),
                stage_hash: None,
                stage_spec: None,
                task_spec: None,
                feedback_parent: None,
                attach_kind: None,
                initial_stage: "merged".to_owned(),
                initial_summary: "Non-GitHub forge test".to_owned(),
            })
            .await
            .unwrap();
            db.set_run_pr_url_for_test(run_id.to_owned(), url.to_owned())
                .await
                .unwrap();
        }

        let mut reg_gl = registry_with_scorers(TargetScorersConfig {
            enabled: true,
            sampling_rate: 100,
            judge_provider: Some("codex".to_owned()),
            judge_model: Some("gpt-5.4-mini".to_owned()),
            max_runs_per_day: 50,
            max_spend_usd_per_day: Some(20.0),
            max_cost_per_turn_usd: 0.25,
            timeout_secs: 10,
            rubrics: vec![order_up_core::scorers::default_quality_rubrics().remove(0)],
            ..Default::default()
        });
        let mut gl_profile = reg_gl.targets.remove("alpha").unwrap();
        gl_profile.repository = "acme/gamma".to_owned();
        gl_profile.merge.remote = Some("https://gitlab.example.com/acme/gamma.git".to_owned());
        reg_gl.targets.insert("gamma".to_owned(), gl_profile);

        let mock_gl = MockJudgePaseo::new(JudgeBehavior::Valid {
            label: "excellent",
            cost_usd: 0.01,
        });
        let rep_gl =
            run_quality_scorer_sweep(&db, &mock_gl, &reg_gl, dir.path(), CancellationToken::new())
                .await
                .unwrap();
        assert_eq!(
            rep_gl.scored, 1,
            "configured non-GitHub forge must score its own MR URL and reject github.com"
        );
        assert_eq!(mock_gl.calls.load(Ordering::SeqCst), 1);
        let gl_rows = db
            .list_quality_scores(&ListQualityScoresFilter {
                allowed_repos: Some(BTreeSet::from(["acme/gamma".to_owned()])),
                limit: 50,
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(gl_rows.len(), 1);
        assert_eq!(gl_rows[0].run_id, "run-gitlab-accept-mr");
        assert_eq!(gl_rows[0].forge_authority, "gitlab.example.com");

        // Part C: Local filesystem remote has no trusted forge authority: URL-only run is
        // rejected while a run with durable `run_provenance` scores normally.
        db.insert_run(InsertRunRequest {
            run_id: Some("run-local-url-only".to_owned()),
            issue_id: 4200,
            identifier: "LOC-1".to_owned(),
            title: "Local remote URL-only run".to_owned(),
            instructions: String::new(),
            fingerprint: "fp-local-url-only".to_owned(),
            target_id: "local-only".to_owned(),
            profile_hash: "ph".to_owned(),
            stage_id: "implement".to_owned(),
            stage_hash: None,
            stage_spec: None,
            task_spec: None,
            feedback_parent: None,
            attach_kind: None,
            initial_stage: "merged".to_owned(),
            initial_summary: "URL-only".to_owned(),
        })
        .await
        .unwrap();
        db.set_run_pr_url_for_test(
            "run-local-url-only".to_owned(),
            "https://github.com/acme/delta/pull/5".to_owned(),
        )
        .await
        .unwrap();
        db.insert_run_with_repository(
            InsertRunRequest {
                run_id: Some("run-local-durable".to_owned()),
                issue_id: 4201,
                identifier: "LOC-2".to_owned(),
                title: "Local remote durable run".to_owned(),
                instructions: String::new(),
                fingerprint: "fp-local-durable".to_owned(),
                target_id: "local-only".to_owned(),
                profile_hash: "ph".to_owned(),
                stage_id: "implement".to_owned(),
                stage_hash: None,
                stage_spec: None,
                task_spec: None,
                feedback_parent: None,
                attach_kind: None,
                initial_stage: "pr_open".to_owned(),
                initial_summary: "Durable provenance".to_owned(),
            },
            "acme/delta".to_owned(),
            None,
        )
        .await
        .unwrap();
        // Settle the durable local-remote run through the REAL production PR settlement
        // path (`settle_terminal_pr` -> `record_run_event`), which writes the PR URL into
        // both `runs.pr_url` and `runs.summary` (`"Pull request merged: <url>"`).
        // The run must STILL score once via durable provenance, while redacting the
        // unverified URL from BOTH the judge prompt (summary) and persisted API evidence.
        let unverified_local_url = "https://other.example/acme/delta/pull/77";
        let settled_ts = format_utc_seconds(time::OffsetDateTime::now_utc());
        let settled = db
            .settle_terminal_pr(
                order_up_db::RecordTerminalPrRequest {
                    run_id: "run-local-durable".to_owned(),
                    attempt: 1,
                    expected_stage: "pr_open".to_owned(),
                    expected_pr_url: None,
                    merged_head: None,
                    terminal_stage: "merged".to_owned(),
                    pr_url: unverified_local_url.to_owned(),
                    opened_at: settled_ts.clone(),
                    finished_at: settled_ts,
                },
                None,
            )
            .await
            .unwrap();
        assert!(settled, "production settle_terminal_pr must succeed");

        let mut reg_local = registry_with_scorers(TargetScorersConfig {
            enabled: true,
            sampling_rate: 100,
            judge_provider: Some("codex".to_owned()),
            judge_model: Some("gpt-5.4-mini".to_owned()),
            max_runs_per_day: 50,
            max_spend_usd_per_day: Some(20.0),
            max_cost_per_turn_usd: 0.25,
            timeout_secs: 10,
            rubrics: vec![order_up_core::scorers::default_quality_rubrics().remove(0)],
            ..Default::default()
        });
        let mut local_profile = reg_local.targets.remove("alpha").unwrap();
        local_profile.repository = "acme/delta".to_owned();
        local_profile.merge.remote = Some("/srv/git/acme-delta.git".to_owned());
        reg_local
            .targets
            .insert("local-only".to_owned(), local_profile);

        let mock_local = MockJudgePaseo::new(JudgeBehavior::Valid {
            label: "excellent",
            cost_usd: 0.01,
        });
        let rep_local = run_quality_scorer_sweep(
            &db,
            &mock_local,
            &reg_local,
            dir.path(),
            CancellationToken::new(),
        )
        .await
        .unwrap();
        assert_eq!(
            rep_local.scored, 1,
            "local-remote run settled via production PR path must score once while URL-only run stays excluded"
        );
        assert_eq!(mock_local.calls.load(Ordering::SeqCst), 1);
        {
            let prompts = mock_local.observed_prompts.lock().unwrap();
            assert_eq!(prompts.len(), 1);
            assert!(
                !prompts[0].contains(unverified_local_url) && !prompts[0].contains("other.example"),
                "unverified PR URL from production terminal summary must not leak into judge prompt: {}",
                prompts[0]
            );
            assert!(
                prompts[0].contains("[redacted-unverified-url]"),
                "expected redacted marker in summary excerpt: {}",
                prompts[0]
            );
        }
        let local_rows = db
            .list_quality_scores(&ListQualityScoresFilter {
                allowed_repos: Some(BTreeSet::from(["acme/delta".to_owned()])),
                limit: 50,
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(local_rows.len(), 1);
        assert_eq!(local_rows[0].run_id, "run-local-durable");
        assert!(
            local_rows[0]
                .reason
                .as_deref()
                .is_none_or(|r| !r.contains(unverified_local_url) && !r.contains("other.example")),
            "persisted score reason must not contain unverified URL"
        );
        assert!(
            local_rows[0].evidence_refs.iter().all(|r| r.kind != "pr"
                && !r.ref_id.contains(unverified_local_url)
                && !r.ref_id.contains("other.example")),
            "unverified PR URL must not appear in persisted score evidence_refs: {:?}",
            local_rows[0].evidence_refs
        );

        drop(db);
        shutdown.cancel();
        let _ = handle.await;
    }

    #[tokio::test]
    async fn same_slug_forge_reassignment_blocks_old_github_run_and_scores_new_gitlab_run() {
        let (dir, db, shutdown, handle) = open_test_db().await;

        // 1. Create a pre-publication GitHub run (empty PR URL) for `acme/beta`.
        db.insert_run_with_repository(
            InsertRunRequest {
                run_id: Some("run-old-github-same-slug".to_owned()),
                issue_id: 4300,
                identifier: "GH-1".to_owned(),
                title: "Pre-publication GitHub run".to_owned(),
                instructions: String::new(),
                fingerprint: "fp-old-gh-same-slug".to_owned(),
                target_id: "beta".to_owned(),
                profile_hash: "ph".to_owned(),
                stage_id: "implement".to_owned(),
                stage_hash: None,
                stage_spec: None,
                task_spec: None,
                feedback_parent: None,
                attach_kind: None,
                initial_stage: "failed".to_owned(),
                initial_summary: "Failed before PR on GitHub".to_owned(),
            },
            "acme/beta".to_owned(),
            Some("github.com".to_owned()),
        )
        .await
        .unwrap();

        // 2. Remap the target to GitLab while keeping the EXACT same slug `acme/beta`.
        let mut reg_gitlab = registry_with_scorers(TargetScorersConfig {
            enabled: true,
            sampling_rate: 100,
            judge_provider: Some("codex".to_owned()),
            judge_model: Some("gpt-5.4-mini".to_owned()),
            max_runs_per_day: 50,
            max_spend_usd_per_day: Some(20.0),
            max_cost_per_turn_usd: 0.25,
            timeout_secs: 10,
            rubrics: vec![order_up_core::scorers::default_quality_rubrics().remove(0)],
            ..Default::default()
        });
        let mut gl_profile = reg_gitlab.targets.remove("alpha").unwrap();
        gl_profile.repository = "acme/beta".to_owned();
        gl_profile.merge.remote = Some("https://gitlab.example.com/acme/beta.git".to_owned());
        reg_gitlab.targets.insert("beta".to_owned(), gl_profile);

        let mock = MockJudgePaseo::new(JudgeBehavior::Valid {
            label: "excellent",
            cost_usd: 0.01,
        });

        // Old GitHub run must trigger zero launches and contribute zero scores under GitLab.
        let rep_before = run_quality_scorer_sweep(
            &db,
            &mock,
            &reg_gitlab,
            dir.path(),
            CancellationToken::new(),
        )
        .await
        .unwrap();
        assert_eq!(rep_before.scored, 0);
        assert_eq!(
            mock.calls.load(Ordering::SeqCst),
            0,
            "old GitHub pre-publication run must not launch under remapped GitLab target"
        );
        let rows_before = db
            .list_quality_scores(&ListQualityScoresFilter {
                allowed_repos: Some(BTreeSet::from(["acme/beta".to_owned()])),
                limit: 50,
                ..Default::default()
            })
            .await
            .unwrap();
        assert!(rows_before.is_empty());

        // 3. Create a new GitLab run (also empty PR URL) for `acme/beta` -> must score once.
        db.insert_run_with_repository(
            InsertRunRequest {
                run_id: Some("run-new-gitlab-same-slug".to_owned()),
                issue_id: 4301,
                identifier: "GL-1".to_owned(),
                title: "Pre-publication GitLab run".to_owned(),
                instructions: String::new(),
                fingerprint: "fp-new-gl-same-slug".to_owned(),
                target_id: "beta".to_owned(),
                profile_hash: "ph".to_owned(),
                stage_id: "implement".to_owned(),
                stage_hash: None,
                stage_spec: None,
                task_spec: None,
                feedback_parent: None,
                attach_kind: None,
                initial_stage: "failed".to_owned(),
                initial_summary: "Failed before MR on GitLab".to_owned(),
            },
            "acme/beta".to_owned(),
            Some("gitlab.example.com".to_owned()),
        )
        .await
        .unwrap();

        let rep_after = run_quality_scorer_sweep(
            &db,
            &mock,
            &reg_gitlab,
            dir.path(),
            CancellationToken::new(),
        )
        .await
        .unwrap();
        assert_eq!(rep_after.scored, 1);
        assert_eq!(mock.calls.load(Ordering::SeqCst), 1);
        let rows_after = db
            .list_quality_scores(&ListQualityScoresFilter {
                allowed_repos: Some(BTreeSet::from(["acme/beta".to_owned()])),
                limit: 50,
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(rows_after.len(), 1);
        assert_eq!(rows_after[0].run_id, "run-new-gitlab-same-slug");

        drop(db);
        shutdown.cancel();
        let _ = handle.await;
    }

    #[tokio::test]
    async fn legacy_pre_migration_slug_only_telemetry_cannot_cross_forge_reassignment() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("legacy.sqlite3");

        // 1. Migrate database up to schema 30 (pre-0031, before `run_provenance` existed).
        order_up_db::migrations::execute(order_up_db::migrations::Command {
            action: order_up_db::migrations::Action::Up,
            path: db_path.clone(),
            target: Some(30),
            create: true,
            allow_data_loss: false,
            backup: None,
        })
        .await
        .unwrap();

        // Seed directly at schema 30. Opening OrderUpWriteDb here would
        // migrate before inserting the very rows we want to carry across.
        order_up_db::create_sqlite_tables_for_test(
            &db_path,
            &[
                "INSERT INTO runs (id, issue_id, identifier, title, instructions, fingerprint,
                                   stage, created, updated, target_id, profile_hash, stage_id)
                 VALUES ('run-legacy-pre-0031', 4400, 'LEG-1', 'Legacy run', '', 'fp-legacy',
                         'failed', strftime('%Y-%m-%dT%H:%M:%SZ','now'),
                         strftime('%Y-%m-%dT%H:%M:%SZ','now'), 'beta', 'ph', 'implement')",
                "INSERT INTO verification_phase_telemetry
                    (target_id, repository, source, tier, stage_key, phase_name, outcome,
                     duration_ms, run_id, recorded_at)
                 VALUES ('beta', 'acme/beta', 'pipeline', 'full', 'test', 'unit', 'failed',
                         800, 'run-legacy-pre-0031', strftime('%Y-%m-%dT%H:%M:%SZ','now'))",
            ],
        )
        .await
        .unwrap();

        // 3. Apply migration 0031 (`post_run_quality_scores` + `run_provenance`).
        order_up_db::migrations::execute(order_up_db::migrations::Command {
            action: order_up_db::migrations::Action::Up,
            path: db_path.clone(),
            target: Some(31),
            create: false,
            allow_data_loss: false,
            backup: None,
        })
        .await
        .unwrap();

        let (db, writer) = OrderUpWriteDb::open(&db_path, 32, None).await.unwrap();
        let shutdown = CancellationToken::new();
        let handle = tokio::spawn(writer.run(shutdown.clone()));

        let legacy = db
            .read_handle()
            .list_phase_telemetry(Some("beta"), Some("run-legacy-pre-0031"), None, 2)
            .await
            .unwrap();
        assert_eq!(legacy.len(), 1);
        assert_eq!(legacy[0].repository, "acme/beta");

        // 4. Remap target `beta` to GitLab under the same slug `acme/beta`.
        let mut reg_gitlab = registry_with_scorers(TargetScorersConfig {
            enabled: true,
            sampling_rate: 100,
            judge_provider: Some("codex".to_owned()),
            judge_model: Some("gpt-5.4-mini".to_owned()),
            max_runs_per_day: 50,
            max_spend_usd_per_day: Some(20.0),
            max_cost_per_turn_usd: 0.25,
            timeout_secs: 10,
            rubrics: vec![order_up_core::scorers::default_quality_rubrics().remove(0)],
            ..Default::default()
        });
        let mut gl_profile = reg_gitlab.targets.remove("alpha").unwrap();
        gl_profile.repository = "acme/beta".to_owned();
        gl_profile.merge.remote = Some("https://gitlab.example.com/acme/beta.git".to_owned());
        reg_gitlab.targets.insert("beta".to_owned(), gl_profile);

        let mock = MockJudgePaseo::new(JudgeBehavior::Valid {
            label: "excellent",
            cost_usd: 0.01,
        });

        // Legacy slug-only run must trigger ZERO launches and ZERO score rows under GitLab.
        let rep_before = run_quality_scorer_sweep(
            &db,
            &mock,
            &reg_gitlab,
            dir.path(),
            CancellationToken::new(),
        )
        .await
        .unwrap();
        assert_eq!(rep_before.scored, 0);
        assert_eq!(
            mock.calls.load(Ordering::SeqCst),
            0,
            "pre-migration slug-only telemetry must not authorize a web-forge target"
        );
        let rows_before = db
            .list_quality_scores(&ListQualityScoresFilter {
                allowed_repos: Some(BTreeSet::from(["acme/beta".to_owned()])),
                limit: 50,
                ..Default::default()
            })
            .await
            .unwrap();
        assert!(rows_before.is_empty());

        // 5. A new post-migration run with matching GitLab forge authority scores once.
        db.insert_run_with_repository(
            InsertRunRequest {
                run_id: Some("run-post-0031-gitlab".to_owned()),
                issue_id: 4401,
                identifier: "LEG-2".to_owned(),
                title: "Post-0031 GitLab run".to_owned(),
                instructions: String::new(),
                fingerprint: "fp-post-0031-gitlab".to_owned(),
                target_id: "beta".to_owned(),
                profile_hash: "ph".to_owned(),
                stage_id: "implement".to_owned(),
                stage_hash: None,
                stage_spec: None,
                task_spec: None,
                feedback_parent: None,
                attach_kind: None,
                initial_stage: "failed".to_owned(),
                initial_summary: "Failed on GitLab after 0031".to_owned(),
            },
            "acme/beta".to_owned(),
            Some("gitlab.example.com".to_owned()),
        )
        .await
        .unwrap();

        let rep_after = run_quality_scorer_sweep(
            &db,
            &mock,
            &reg_gitlab,
            dir.path(),
            CancellationToken::new(),
        )
        .await
        .unwrap();
        assert_eq!(rep_after.scored, 1);
        assert_eq!(mock.calls.load(Ordering::SeqCst), 1);
        let rows_after = db
            .list_quality_scores(&ListQualityScoresFilter {
                allowed_repos: Some(BTreeSet::from(["acme/beta".to_owned()])),
                limit: 50,
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(rows_after.len(), 1);
        assert_eq!(rows_after[0].run_id, "run-post-0031-gitlab");

        drop(db);
        shutdown.cancel();
        let _ = handle.await;
    }

    #[test]
    fn quality_scorer_output_schema_uses_draft_07_and_preserves_strict_contract() {
        use order_up_core::scorers::ScorerLabel;

        let synthetic_rubric = QualityScorerRubric {
            id: "synthetic_task_outcome".to_owned(),
            version: "v1".to_owned(),
            description: "Synthetic rubric for schema contract verification.".to_owned(),
            passing_score: 0.7,
            sampling_rate: None,
            include_failed_runs: true,
            labels: vec![
                ScorerLabel {
                    label: "good".to_owned(),
                    score: 1.0,
                    description: "Clean pass.".to_owned(),
                },
                ScorerLabel {
                    label: "acceptable".to_owned(),
                    score: 0.7,
                    description: "Minor friction.".to_owned(),
                },
                ScorerLabel {
                    label: "poor".to_owned(),
                    score: 0.0,
                    description: "Failed core criteria.".to_owned(),
                },
            ],
        };

        let default_rubric = order_up_core::scorers::default_quality_rubrics().remove(0);

        for (rubric, expected_labels) in [
            (&synthetic_rubric, vec!["good", "acceptable", "poor"]),
            (
                &default_rubric,
                vec!["excellent", "good", "mixed", "poor", "failing"],
            ),
        ] {
            let schema = quality_scorer_output_schema_json(rubric);
            let root_obj = schema.as_object().expect("schema root object");
            let schema_keys: BTreeSet<&str> = root_obj.keys().map(String::as_str).collect();
            assert_eq!(
                schema_keys,
                BTreeSet::from([
                    "$schema",
                    "type",
                    "additionalProperties",
                    "required",
                    "properties",
                ])
            );
            assert_eq!(
                schema["$schema"],
                json!("http://json-schema.org/draft-07/schema#")
            );
            assert_eq!(schema["type"], json!("object"));
            assert_eq!(schema["additionalProperties"], json!(false));
            assert_eq!(schema["required"], json!(["label", "reason"]));

            let props = schema["properties"]
                .as_object()
                .expect("root properties object");
            let root_keys: BTreeSet<&str> = props.keys().map(String::as_str).collect();
            assert_eq!(
                root_keys,
                BTreeSet::from(["label", "score", "reason", "evidence_refs"])
            );

            assert_eq!(
                props["label"],
                json!({
                    "type": "string",
                    "enum": expected_labels
                })
            );
            assert_eq!(
                props["score"],
                json!({
                    "type": ["number", "null"],
                    "minimum": 0.0,
                    "maximum": 1.0
                })
            );
            assert_eq!(
                props["reason"],
                json!({
                    "type": "string",
                    "minLength": 1,
                    "maxLength": 512
                })
            );

            let ev = &props["evidence_refs"];
            let ev_keys: BTreeSet<&str> = ev
                .as_object()
                .expect("evidence_refs schema object")
                .keys()
                .map(String::as_str)
                .collect();
            assert_eq!(ev_keys, BTreeSet::from(["type", "maxItems", "items"]));
            assert_eq!(ev["type"], json!("array"));
            assert_eq!(ev["maxItems"], json!(MAX_SCORE_EVIDENCE_REFS));

            let item = &ev["items"];
            let item_schema_keys: BTreeSet<&str> = item
                .as_object()
                .expect("evidence item schema object")
                .keys()
                .map(String::as_str)
                .collect();
            assert_eq!(
                item_schema_keys,
                BTreeSet::from(["type", "additionalProperties", "required", "properties"])
            );
            assert_eq!(item["type"], json!("object"));
            assert_eq!(item["additionalProperties"], json!(false));
            assert_eq!(item["required"], json!(["kind", "ref_id"]));
            let item_props = item["properties"]
                .as_object()
                .expect("evidence item properties object");
            let item_keys: BTreeSet<&str> = item_props.keys().map(String::as_str).collect();
            assert_eq!(
                item_keys,
                BTreeSet::from(["kind", "ref_id", "attempt", "role", "turn_id", "note"])
            );
            assert_eq!(
                item_props["kind"],
                json!({ "type": "string", "minLength": 1, "maxLength": 48 })
            );
            assert_eq!(
                item_props["ref_id"],
                json!({ "type": "string", "minLength": 1, "maxLength": 160 })
            );
            assert_eq!(
                item_props["attempt"],
                json!({ "type": ["integer", "null"] })
            );
            assert_eq!(
                item_props["role"],
                json!({ "type": ["string", "null"], "maxLength": 48 })
            );
            assert_eq!(
                item_props["turn_id"],
                json!({ "type": ["string", "null"], "maxLength": 160 })
            );
            assert_eq!(
                item_props["note"],
                json!({ "type": ["string", "null"], "maxLength": 160 })
            );
        }
    }

    #[tokio::test]
    async fn quality_scorer_sweep_refuses_public_only_judge_on_private_target() {
        use crate::config::{AgentPolicy, ProviderSpec};
        use order_up_core::config::DataTier;

        let (dir, db, shutdown, handle) = open_test_db().await;
        insert_terminal_run(&db, "run-priv-1", "merged", false).await;

        let scorers_cfg = TargetScorersConfig {
            enabled: true,
            sampling_rate: 100,
            judge_provider: Some("grok".into()),
            judge_model: Some("grok-4.6".into()),
            judge_mode: "read-only".into(),
            max_runs_per_day: 10,
            allow_uncapped_spend: true,
            ..Default::default()
        };
        let mut reg = registry_with_scorers(scorers_cfg);
        reg.targets.values_mut().next().unwrap().data_tier = DataTier::Private;

        let mut policy = AgentPolicy::default();
        policy.providers.insert(
            "kitchen-grok".into(),
            ProviderSpec {
                adapter: Some("grok".into()),
                models: vec!["grok-4.6".into()],
                review_model: Some("grok-4.6".into()),
                family: Some("x-ai".into()),
                max_data_tier: Some(DataTier::Public),
                ..Default::default()
            },
        );

        let paseo = MockJudgePaseo::new(JudgeBehavior::Valid {
            label: "good",
            cost_usd: 0.01,
        });
        let report = run_quality_scorer_sweep_with_policy(
            &db,
            &paseo,
            &reg,
            dir.path(),
            CancellationToken::new(),
            &policy,
        )
        .await
        .unwrap();

        assert_eq!(paseo.calls.load(Ordering::SeqCst), 0);
        assert!(
            report.unavailable >= 1,
            "expected unavailable score: {report:?}"
        );

        shutdown.cancel();
        let _ = handle.await;
    }
}
