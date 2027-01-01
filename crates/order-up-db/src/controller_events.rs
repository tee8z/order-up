//! Scoped, allowlisted and redacted controller attempt events (LAB-220).
//!
//! Observers (agents, gates, test runners, verifiers and the controller) report
//! versioned [`ControllerEventEnvelope`]s. [`decode_batch`] validates them,
//! drops every payload field outside a fixed allowlist, redacts secrets and
//! hashes the normalized event. The sole writer then appends each new event to
//! `controller_events` exactly once per `(observer, source_event_id)` and
//! projects it into `execution_intervals`, `worker_claims`,
//! `capacity_samples` and `test_case_results`.
//!
//! These rows are untrusted telemetry. Nothing here reads or writes
//! `verification_receipts` or `land_queue`.

mod cluster;
mod job_observations;
pub(crate) mod job_usage;
mod reported_agent;
pub use job_usage::TurnUsagePayload;
pub use reported_agent::ReportedAgentPayload;
mod observed;
pub(crate) use cluster::record as cluster_record;
pub use cluster::{
    claim_interval_id, sandbox_interval_id, ClusterCapacityObservation, ClusterObservation,
    ClusterObservationAck, ObservedClusterClaim, ObservedClusterSandbox, CLUSTER_PROVIDER,
};
pub(crate) use job_observations::summarize_in_tx as summarize_job_observations_in_tx;
pub use job_observations::{
    summarize_totals as summarize_job_observation_totals, HeavyGateSummary, JobObservationTotals,
    RunnerOutcomeTotal, RunnerSummary, WorkSplitSummary, WorkerJobObservations,
};
pub(crate) use observed::record as observed_record;
pub use observed::{
    observed_interval_id, ObservedAck, ObservedGateBatch, ObservedGateJob, OBSERVED_PROVIDER,
};

use std::borrow::Cow;
use std::collections::BTreeSet;
use std::io::Write;

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use sha2::{Digest, Sha256};
use sqlx::{Row, SqliteConnection, SqlitePool};
use time::format_description::well_known::Rfc3339;
use time::OffsetDateTime;
use uuid::Uuid;

/// The only envelope version this release accepts.
pub const SCHEMA_VERSION: i64 = 1;
const MAX_BATCH: usize = 256;
const MAX_PAYLOAD_BYTES: usize = 16 * 1024;
const MAX_FIELD_CHARS: usize = 256;
const MAX_MESSAGE_CHARS: usize = 1024;
const MAX_WINDOW_NS: i64 = 31 * 24 * 3_600 * 1_000_000_000;
const MAX_INTERVAL_LIMIT: i64 = 1_000;
const REDACTED: &str = "[REDACTED]";
const EVENT_NAMESPACE: Uuid = Uuid::from_u128(0x6f72_6465_7275_7000_8000_0000_0000_0220);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Observer {
    Agent,
    Gate,
    TestRunner,
    Verifier,
    Controller,
}

impl Observer {
    fn as_str(self) -> &'static str {
        match self {
            Self::Agent => "agent",
            Self::Gate => "gate",
            Self::TestRunner => "test_runner",
            Self::Verifier => "verifier",
            Self::Controller => "controller",
        }
    }

    fn parse(raw: &str) -> Option<Self> {
        Some(match raw {
            "agent" => Self::Agent,
            "gate" => Self::Gate,
            "test_runner" => Self::TestRunner,
            "verifier" => Self::Verifier,
            "controller" => Self::Controller,
            _ => return None,
        })
    }

    fn default_interval_kind(self) -> &'static str {
        match self {
            Self::Agent => "coding",
            Self::Gate | Self::Verifier => "verify",
            Self::TestRunner | Self::Controller => "run",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum EventKind {
    Start,
    Heartbeat,
    End,
    Point,
}

impl EventKind {
    fn as_str(self) -> &'static str {
        match self {
            Self::Start => "start",
            Self::Heartbeat => "heartbeat",
            Self::End => "end",
            Self::Point => "point",
        }
    }
}

/// Versioned wire envelope reported by an observer.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct ControllerEventEnvelope {
    schema_version: i64,
    observer: Observer,
    kind: EventKind,
    source_event_id: String,
    #[serde(default)]
    interval_id: Option<String>,
    #[serde(default)]
    parent_interval_id: Option<String>,
    kitchen_id: String,
    repo: String,
    #[serde(default)]
    feature: Option<String>,
    #[serde(default)]
    workstream_id: Option<String>,
    #[serde(default)]
    contribution_id: Option<String>,
    #[serde(default)]
    run_id: Option<String>,
    #[serde(default)]
    attempt: Option<i64>,
    #[serde(default)]
    candidate_sha: Option<String>,
    #[serde(default)]
    target_sha: Option<String>,
    #[serde(default)]
    pr_number: Option<i64>,
    #[serde(default)]
    gate: Option<String>,
    source_time_ns: i64,
    #[serde(default)]
    payload: Map<String, Value>,
}

/// Why a batch was refused. A refused batch writes nothing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EventError {
    /// The body is not a JSON event batch (`400`).
    Malformed(String),
    /// An event declares a schema version this release does not read (`422`).
    UnsupportedSchema(i64),
    /// An event breaks a field rule (`422`).
    Invalid(String),
    /// The batch or an event payload exceeds its cap (`413`).
    TooLarge(String),
    /// The caller may not report this event (`403`).
    Forbidden(String),
}

impl std::fmt::Display for EventError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Malformed(m) => write!(f, "malformed event batch: {m}"),
            Self::UnsupportedSchema(v) => write!(
                f,
                "unsupported schema_version {v}; this release reads {SCHEMA_VERSION}"
            ),
            Self::Invalid(m) => write!(f, "invalid event: {m}"),
            Self::TooLarge(m) => write!(f, "event batch too large: {m}"),
            Self::Forbidden(m) => write!(f, "event outside caller scope: {m}"),
        }
    }
}

/// Endpoint capability bound to a minted observer bearer token.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TokenCapability {
    /// General observer token accepted on `POST /api/v1/events` (and `/api/v1/job-events` when `observer == Gate`).
    #[default]
    Events,
    /// Direct coding-sandbox token restricted solely to `POST /api/v1/job-events`.
    JobEvents,
}

impl TokenCapability {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Events => "events",
            Self::JobEvents => "job_events",
        }
    }

    fn parse(raw: Option<&str>) -> Option<Self> {
        match raw {
            None | Some("events") => Some(Self::Events),
            Some("job_events") => Some(Self::JobEvents),
            _ => None,
        }
    }
}

/// What a caller may report: one kitchen, and optionally one repository,
/// observer role, run, attempt, and endpoint capability.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ObserverScope {
    pub kitchen_id: String,
    pub repo: Option<String>,
    pub observer: Option<Observer>,
    pub run_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub attempt: Option<i64>,
    pub capability: TokenCapability,
}

impl ObserverScope {
    /// The owner's scope: every repository and observer in this kitchen.
    pub fn owner(kitchen_id: String) -> Self {
        Self {
            kitchen_id,
            repo: None,
            observer: None,
            run_id: None,
            attempt: None,
            capability: TokenCapability::Events,
        }
    }

    /// Whether this token is authorized to call `POST /api/v1/events`.
    pub fn allows_controller_events(&self) -> bool {
        self.capability == TokenCapability::Events
    }
}

/// A validated, allowlisted, redacted and hashed event.
#[derive(Debug, Clone, PartialEq)]
pub struct ControllerEvent {
    event_id: String,
    observer: Observer,
    kind: EventKind,
    source_event_id: String,
    interval_id: Option<String>,
    parent_interval_id: Option<String>,
    kitchen_id: String,
    repo: String,
    feature: Option<String>,
    workstream_id: Option<String>,
    contribution_id: Option<String>,
    run_id: Option<String>,
    attempt: Option<i64>,
    candidate_sha: Option<String>,
    target_sha: Option<String>,
    pr_number: Option<i64>,
    gate: Option<String>,
    source_time_ns: i64,
    payload: ControllerEventPayload,
    payload_json: String,
    payload_hash: String,
}

impl ControllerEvent {
    /// Typed allowlisted and redacted event payload.
    pub fn payload(&self) -> &ControllerEventPayload {
        &self.payload
    }

    /// Refuse an event outside `scope` (wrong kitchen, repository, observer or run).
    pub fn authorize(&self, scope: &ObserverScope) -> Result<(), EventError> {
        if self.kitchen_id != scope.kitchen_id {
            return Err(EventError::Forbidden(format!(
                "event {} names another kitchen",
                self.source_event_id
            )));
        }
        if scope.repo.as_deref().is_some_and(|repo| repo != self.repo) {
            return Err(EventError::Forbidden(format!(
                "event {} names another repository",
                self.source_event_id
            )));
        }
        if scope.observer.is_some_and(|o| o != self.observer) {
            return Err(EventError::Forbidden(format!(
                "event {} comes from observer {}, outside the token's role",
                self.source_event_id,
                self.observer.as_str()
            )));
        }
        if scope
            .run_id
            .as_deref()
            .is_some_and(|run| self.run_id.as_deref() != Some(run))
        {
            return Err(EventError::Forbidden(format!(
                "event {} names another run",
                self.source_event_id
            )));
        }
        if scope.attempt.is_some_and(|a| self.attempt != Some(a)) {
            return Err(EventError::Forbidden(format!(
                "event {} names another attempt",
                self.source_event_id
            )));
        }
        if scope.repo.is_some() {
            if self.payload.capacity.is_some() {
                return Err(EventError::Forbidden(format!(
                    "event {} may not report kitchen-wide capacity with a repo-scoped token",
                    self.source_event_id
                )));
            }
            let is_reserved_id = |id: &str| id.starts_with("gh-") || id.starts_with("k8s-");
            if self.interval_id.as_deref().is_some_and(is_reserved_id)
                || self
                    .parent_interval_id
                    .as_deref()
                    .is_some_and(is_reserved_id)
                || self.payload.claim_uid().is_some_and(is_reserved_id)
            {
                return Err(EventError::Forbidden(format!(
                    "event {} uses a reserved controller-internal interval or claim identifier",
                    self.source_event_id
                )));
            }
        }
        Ok(())
    }
}

/// A complete, validated request. Only authorization can prepare it for dispatch.
#[derive(Debug)]
pub struct DecodedBatch(Vec<ControllerEvent>);

impl DecodedBatch {
    /// Check every event against the same scope, preserving order for positional receipts.
    /// The caller checks the token's endpoint capability before decoding.
    pub fn authorize(self, scope: ObserverScope) -> Result<AuthorizedBatch, EventError> {
        for event in &self.0 {
            event.authorize(&scope)?;
        }
        Ok(AuthorizedBatch {
            kitchen_id: scope.kitchen_id,
            events: self.0,
            direct_scopes: None,
        })
    }
}

/// Scope supplied by the direct job endpoint, never inferred from a source ID.
#[derive(Debug)]
pub struct DirectJobScope {
    pub session: String,
    pub project: String,
}

/// The sole writer accepts the checked events and their kitchen as one unit.
///
/// ```compile_fail
/// use order_up_db::controller_events::{AuthorizedBatch, DecodedBatch};
/// fn skip_scope_check(batch: DecodedBatch) -> AuthorizedBatch { batch }
/// ```
#[derive(Debug)]
pub struct AuthorizedBatch {
    kitchen_id: String,
    events: Vec<ControllerEvent>,
    direct_scopes: Option<Vec<DirectJobScope>>,
}

/// Decode a request body (`{"events": [...]}` or a bare array) into validated
/// events. Any bad event refuses the whole batch.
pub fn decode_batch(body: &[u8]) -> Result<DecodedBatch, EventError> {
    let value: Value =
        serde_json::from_slice(body).map_err(|e| EventError::Malformed(e.to_string()))?;
    let raw = match value {
        Value::Array(items) => items,
        Value::Object(mut map) => match map.remove("events") {
            Some(Value::Array(items)) if map.is_empty() => items,
            _ => {
                return Err(EventError::Malformed(
                    "expected {\"events\": [...]} and no other fields".to_owned(),
                ))
            }
        },
        _ => return Err(EventError::Malformed("expected an event array".to_owned())),
    };
    if raw.is_empty() {
        return Err(EventError::Invalid("the batch has no events".to_owned()));
    }
    if raw.len() > MAX_BATCH {
        return Err(EventError::TooLarge(format!(
            "{} events exceed the {MAX_BATCH}-event cap",
            raw.len()
        )));
    }
    raw.into_iter()
        .map(decode_event)
        .collect::<Result<_, _>>()
        .map(DecodedBatch)
}

fn decode_event(raw: Value) -> Result<ControllerEvent, EventError> {
    match raw.get("schema_version") {
        Some(Value::Number(n)) if n.as_i64() == Some(SCHEMA_VERSION) => {}
        Some(Value::Number(n)) => {
            return Err(EventError::UnsupportedSchema(n.as_i64().unwrap_or(-1)))
        }
        _ => {
            return Err(EventError::Invalid(
                "schema_version must be an integer".to_owned(),
            ))
        }
    }
    let env: ControllerEventEnvelope =
        serde_json::from_value(raw).map_err(|e| EventError::Invalid(e.to_string()))?;
    debug_assert_eq!(env.schema_version, SCHEMA_VERSION);
    let source_event_id = required(&env.source_event_id, "source_event_id")?;
    let kitchen_id = required(&env.kitchen_id, "kitchen_id")?;
    let repo = required(&env.repo, "repo")?;
    let interval_id = optional(env.interval_id.as_deref(), "interval_id")?;
    if env.kind != EventKind::Point && interval_id.is_none() {
        return Err(EventError::Invalid(format!(
            "{} events need an interval_id",
            env.kind.as_str()
        )));
    }
    if env.source_time_ns <= 0 {
        return Err(EventError::Invalid(
            "source_time_ns must be positive".to_owned(),
        ));
    }
    if env.attempt.is_some_and(|a| a < 0) || env.pr_number.is_some_and(|n| n <= 0) {
        return Err(EventError::Invalid(
            "attempt must be >= 0 and pr_number > 0".to_owned(),
        ));
    }
    let payload = ControllerEventPayload::parse_and_redact(&env.payload, env.observer, env.kind)?;
    let run_id = optional(env.run_id.as_deref(), "run_id")?;
    if payload.test_cases.is_some() && run_id.is_none() {
        return Err(EventError::Invalid("test_cases need a run_id".to_owned()));
    }
    let run_key = run_id.as_deref().unwrap_or("");
    let payload_json = payload.to_canonical_json();
    if payload_json.len() > MAX_PAYLOAD_BYTES {
        return Err(EventError::TooLarge(format!(
            "event {} payload exceeds {MAX_PAYLOAD_BYTES} bytes",
            source_event_id
        )));
    }
    let mut event = ControllerEvent {
        event_id: Uuid::new_v5(
            &EVENT_NAMESPACE,
            format!(
                "{kitchen_id}\n{repo}\n{run_key}\n{}\n{source_event_id}",
                env.observer.as_str()
            )
            .as_bytes(),
        )
        .to_string(),
        observer: env.observer,
        kind: env.kind,
        source_event_id,
        interval_id,
        parent_interval_id: optional(env.parent_interval_id.as_deref(), "parent_interval_id")?,
        kitchen_id,
        repo,
        feature: optional(env.feature.as_deref(), "feature")?,
        workstream_id: optional(env.workstream_id.as_deref(), "workstream_id")?,
        contribution_id: optional(env.contribution_id.as_deref(), "contribution_id")?,
        run_id,
        attempt: env.attempt,
        candidate_sha: sha(env.candidate_sha.as_deref(), "candidate_sha")?,
        target_sha: sha(env.target_sha.as_deref(), "target_sha")?,
        pr_number: env.pr_number,
        gate: optional(env.gate.as_deref(), "gate")?,
        source_time_ns: env.source_time_ns,
        payload,
        payload_json,
        payload_hash: String::new(),
    };
    event.payload_hash = hash_event(&event);
    Ok(event)
}

fn required(raw: &str, name: &str) -> Result<String, EventError> {
    optional(Some(raw), name)?.ok_or_else(|| EventError::Invalid(format!("{name} is required")))
}

fn optional(raw: Option<&str>, name: &str) -> Result<Option<String>, EventError> {
    let Some(value) = raw.map(str::trim).filter(|v| !v.is_empty()) else {
        return Ok(None);
    };
    if value.chars().count() > MAX_FIELD_CHARS || value.chars().any(char::is_control) {
        return Err(EventError::Invalid(format!(
            "{name} must be at most {MAX_FIELD_CHARS} printable characters"
        )));
    }
    Ok(Some(redact_text(value)))
}

fn sha(raw: Option<&str>, name: &str) -> Result<Option<String>, EventError> {
    let Some(value) = raw.map(str::trim).filter(|v| !v.is_empty()) else {
        return Ok(None);
    };
    if value.len() > 64 || !value.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(EventError::Invalid(format!(
            "{name} must be a hex object id"
        )));
    }
    Ok(Some(value.to_ascii_lowercase()))
}

/// Allowlisted execution interval kind carried in [`ControllerEventPayload::interval_kind`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum IntervalKind {
    Queue,
    Admit,
    Provision,
    Setup,
    Run,
    Cleanup,
    Review,
    Verify,
    Land,
    Coding,
}

impl IntervalKind {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Queue => "queue",
            Self::Admit => "admit",
            Self::Provision => "provision",
            Self::Setup => "setup",
            Self::Run => "run",
            Self::Cleanup => "cleanup",
            Self::Review => "review",
            Self::Verify => "verify",
            Self::Land => "land",
            Self::Coding => "coding",
        }
    }

    fn parse(raw: &str) -> Option<Self> {
        Some(match raw {
            "queue" => Self::Queue,
            "admit" => Self::Admit,
            "provision" => Self::Provision,
            "setup" => Self::Setup,
            "run" => Self::Run,
            "cleanup" => Self::Cleanup,
            "review" => Self::Review,
            "verify" => Self::Verify,
            "land" => Self::Land,
            "coding" => Self::Coding,
            _ => return None,
        })
    }
}

/// Allowlisted runtime carried in [`ControllerEventPayload::runtime`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EventRuntime {
    Local,
    Remote,
}

impl EventRuntime {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Local => "local",
            Self::Remote => "remote",
        }
    }

    fn parse(raw: &str) -> Option<Self> {
        Some(match raw {
            "local" => Self::Local,
            "remote" => Self::Remote,
            _ => return None,
        })
    }
}

/// Allowlisted interval status carried in [`ControllerEventPayload::status`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum IntervalStatus {
    Queued,
    Active,
}

impl IntervalStatus {
    const fn as_str(self) -> &'static str {
        match self {
            Self::Queued => "queued",
            Self::Active => "active",
        }
    }

    fn parse(raw: &str) -> Option<Self> {
        Some(match raw {
            "queued" => Self::Queued,
            "active" => Self::Active,
            _ => return None,
        })
    }
}

/// Allowlisted test case outcome carried in [`TestCasePayload::outcome`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TestCaseOutcome {
    Passed,
    Failed,
    Skipped,
    Flaky,
    Error,
}

impl TestCaseOutcome {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Passed => "passed",
            Self::Failed => "failed",
            Self::Skipped => "skipped",
            Self::Flaky => "flaky",
            Self::Error => "error",
        }
    }

    fn parse(raw: &str) -> Option<Self> {
        Some(match raw {
            "passed" => Self::Passed,
            "failed" => Self::Failed,
            "skipped" => Self::Skipped,
            "flaky" => Self::Flaky,
            "error" => Self::Error,
            _ => return None,
        })
    }
}

/// Typed kitchen/cluster capacity sample nested in [`ControllerEventPayload::capacity`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CapacityPayload {
    pub scope: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub quota_cpu_millis: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub quota_mem_mib: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub used_cpu_millis: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub used_mem_mib: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub slots_total: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub slots_used: Option<i64>,
}

/// Typed individual test-case measurement nested in [`ControllerEventPayload::test_cases`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TestCasePayload {
    pub suite: String,
    pub case_name: String,
    pub outcome: TestCaseOutcome,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub duration_ms: Option<i64>,
}

/// Gate reports are untrusted measurements. Keep their fields in the event
/// ledger without projecting runner outcomes into verification or test health.
#[derive(Deserialize, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub(super) enum JobObservation<'a> {
    TurnUsage(TurnUsagePayload),
    ReportedAgent(ReportedAgentPayload),
    HeavyGateAdmission {
        wait_ms: u64,
        outcome: AdmissionOutcome,
    },
    RunnerResult {
        runner: &'a str,
        outcome: RunnerOutcome,
        duration_ms: u64,
    },
    WorkSplit {
        observed_ms: u64,
        managed_ms: u64,
        idle_ms: u64,
    },
}

/// Owned, validated `heavy_gate_admission` observation payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HeavyGateAdmissionPayload {
    pub wait_ms: u64,
    pub outcome: AdmissionOutcome,
}

/// Owned, validated `runner_result` observation payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunnerResultPayload {
    pub runner: String,
    pub outcome: RunnerOutcome,
    pub duration_ms: u64,
}

/// Owned, validated `work_split` observation payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkSplitPayload {
    pub observed_ms: u64,
    pub managed_ms: u64,
    pub idle_ms: u64,
}

/// Typed owned `job_observation` wrapped enum stored on [`ControllerEventPayload`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum OwnedJobObservation {
    TurnUsage(TurnUsagePayload),
    ReportedAgent(ReportedAgentPayload),
    HeavyGateAdmission(HeavyGateAdmissionPayload),
    RunnerResult(RunnerResultPayload),
    WorkSplit(WorkSplitPayload),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum AdmissionOutcome {
    Admitted,
    TimedOut,
    Denied,
}

impl AdmissionOutcome {
    const fn as_str(self) -> &'static str {
        match self {
            Self::Admitted => "admitted",
            Self::TimedOut => "timed_out",
            Self::Denied => "denied",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum RunnerOutcome {
    Passed,
    Failed,
    Skipped,
    Errored,
}

impl RunnerOutcome {
    const fn as_str(self) -> &'static str {
        match self {
            Self::Passed => "passed",
            Self::Failed => "failed",
            Self::Skipped => "skipped",
            Self::Errored => "errored",
        }
    }
}

fn parse_job_observation(value: &Value) -> Result<OwnedJobObservation, EventError> {
    let invalid = || EventError::Invalid("invalid payload.job_observation".to_owned());
    let observation = JobObservation::deserialize(value).map_err(|_| invalid())?;
    let owned = match &observation {
        JobObservation::TurnUsage(usage) => {
            if !usage.is_valid() {
                return Err(invalid());
            }
            OwnedJobObservation::TurnUsage(usage.clone())
        }
        JobObservation::ReportedAgent(agent) => {
            if !agent.is_valid() {
                return Err(invalid());
            }
            OwnedJobObservation::ReportedAgent(agent.clone())
        }
        JobObservation::HeavyGateAdmission { wait_ms, outcome } => {
            OwnedJobObservation::HeavyGateAdmission(HeavyGateAdmissionPayload {
                wait_ms: *wait_ms,
                outcome: *outcome,
            })
        }
        JobObservation::RunnerResult {
            runner,
            outcome,
            duration_ms,
        } => {
            // Reject sensitive names instead of collapsing distinct names to the
            // same redaction marker in the event hash.
            if runner.is_empty()
                || runner.len() > 64
                || !runner
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.' | b'-'))
                || redact_text(runner) != *runner
            {
                return Err(EventError::Invalid(
                    "invalid job observation runner".to_owned(),
                ));
            }
            OwnedJobObservation::RunnerResult(RunnerResultPayload {
                runner: (*runner).to_owned(),
                outcome: *outcome,
                duration_ms: *duration_ms,
            })
        }
        JobObservation::WorkSplit {
            observed_ms,
            managed_ms,
            idle_ms,
        } => OwnedJobObservation::WorkSplit(WorkSplitPayload {
            observed_ms: *observed_ms,
            managed_ms: *managed_ms,
            idle_ms: *idle_ms,
        }),
    };
    let normalized = serde_json::to_value(&owned).map_err(|_| invalid())?;
    // Serde also accepts unit variants as objects. Only string outcomes are valid.
    if normalized != *value {
        return Err(invalid());
    }
    Ok(owned)
}

/// Strongly typed, allowlisted and redacted controller event payload decoded once
/// during [`decode_batch`].
///
/// Unknown wire fields are dropped during [`ControllerEventPayload::parse_and_redact`]
/// and omitted `Option` fields serialize identically to the legacy allowlisted map.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ControllerEventPayload {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub capacity: Option<CapacityPayload>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub claim_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub claim_uid: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub end_reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exit_code: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failure_category: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub interval_kind: Option<IntervalKind>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub job_observation: Option<OwnedJobObservation>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lease_expires_at_ns: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub measured_cpu_millis: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub measured_mem_mib: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub queue_reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub requested_cpu_millis: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub requested_mem_mib: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub role: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub runtime: Option<EventRuntime>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub slot: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stage: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub status: Option<IntervalStatus>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub test_cases: Option<Vec<TestCasePayload>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worker: Option<String>,
}

fn non_empty(value: Option<&String>) -> Option<&str> {
    value.map(String::as_str).filter(|s| !s.is_empty())
}

impl ControllerEventPayload {
    pub fn worker(&self) -> Option<&str> {
        non_empty(self.worker.as_ref())
    }
    pub fn claim_name(&self) -> Option<&str> {
        non_empty(self.claim_name.as_ref())
    }
    pub fn claim_uid(&self) -> Option<&str> {
        non_empty(self.claim_uid.as_ref())
    }
    pub fn slot(&self) -> Option<&str> {
        non_empty(self.slot.as_ref())
    }
    pub fn agent(&self) -> Option<&str> {
        non_empty(self.agent.as_ref())
    }
    pub fn provider(&self) -> Option<&str> {
        non_empty(self.provider.as_ref())
    }
    pub fn model(&self) -> Option<&str> {
        non_empty(self.model.as_ref())
    }
    pub fn role(&self) -> Option<&str> {
        non_empty(self.role.as_ref())
    }
    pub fn stage(&self) -> Option<&str> {
        non_empty(self.stage.as_ref())
    }
    pub fn queue_reason(&self) -> Option<&str> {
        non_empty(self.queue_reason.as_ref())
    }
    pub fn end_reason(&self) -> Option<&str> {
        non_empty(self.end_reason.as_ref())
    }
    pub fn failure_category(&self) -> Option<&str> {
        non_empty(self.failure_category.as_ref())
    }
    pub fn node_name(&self) -> Option<&str> {
        non_empty(self.node_name.as_ref())
    }

    fn to_canonical_json(&self) -> String {
        let mut buf = Vec::with_capacity(256);
        write_canonical_payload(&mut buf, self);
        String::from_utf8(buf).expect("canonical payload JSON is always valid UTF-8")
    }

    /// Keep only allowlisted payload fields, type-check them and redact text.
    /// Everything else (credentials, prompts, environment dumps, raw logs) is dropped.
    fn parse_and_redact(
        raw: &Map<String, Value>,
        observer: Observer,
        kind: EventKind,
    ) -> Result<Self, EventError> {
        let mut out = Self::default();
        for (key, value) in raw {
            let key = key.as_str();
            if key == "job_observation" {
                if observer != Observer::Gate || kind != EventKind::Point {
                    return Err(EventError::Invalid(
                        "job_observation requires a gate point event".to_owned(),
                    ));
                }
                out.job_observation = Some(parse_job_observation(value)?);
                continue;
            }
            if value.is_null() {
                continue;
            }
            match key {
                // Only the namespace observer can report pod placement.
                "node_name" if matches!(observer, Observer::Controller | Observer::Verifier) => {
                    let node = text(value, key, MAX_FIELD_CHARS)?;
                    if !node.trim().is_empty() {
                        out.node_name = Some(node);
                    }
                }
                "worker" => out.worker = Some(text(value, key, MAX_FIELD_CHARS)?),
                "claim_name" => out.claim_name = Some(text(value, key, MAX_FIELD_CHARS)?),
                "claim_uid" => out.claim_uid = Some(text(value, key, MAX_FIELD_CHARS)?),
                "slot" => out.slot = Some(text(value, key, MAX_FIELD_CHARS)?),
                "agent" => out.agent = Some(text(value, key, MAX_FIELD_CHARS)?),
                "provider" => out.provider = Some(text(value, key, MAX_FIELD_CHARS)?),
                "model" => out.model = Some(text(value, key, MAX_FIELD_CHARS)?),
                "role" => out.role = Some(text(value, key, MAX_FIELD_CHARS)?),
                "stage" => out.stage = Some(text(value, key, MAX_FIELD_CHARS)?),
                "queue_reason" => out.queue_reason = Some(text(value, key, MAX_FIELD_CHARS)?),
                "end_reason" => out.end_reason = Some(text(value, key, MAX_FIELD_CHARS)?),
                "failure_category" => {
                    out.failure_category = Some(text(value, key, MAX_FIELD_CHARS)?)
                }
                "message" => out.message = Some(text(value, key, MAX_MESSAGE_CHARS)?),
                "requested_cpu_millis" => out.requested_cpu_millis = Some(integer(value, key)?),
                "requested_mem_mib" => out.requested_mem_mib = Some(integer(value, key)?),
                "measured_cpu_millis" => out.measured_cpu_millis = Some(integer(value, key)?),
                "measured_mem_mib" => out.measured_mem_mib = Some(integer(value, key)?),
                "lease_expires_at_ns" => out.lease_expires_at_ns = Some(integer(value, key)?),
                "exit_code" => out.exit_code = Some(integer(value, key)?),
                "interval_kind" => {
                    out.interval_kind = Some(
                        value
                            .as_str()
                            .and_then(IntervalKind::parse)
                            .ok_or_else(|| {
                                EventError::Invalid(
                                    "payload.interval_kind must be a valid interval kind"
                                        .to_owned(),
                                )
                            })?,
                    );
                }
                "runtime" => {
                    out.runtime = Some(value.as_str().and_then(EventRuntime::parse).ok_or_else(
                        || {
                            EventError::Invalid(
                                "payload.runtime must be one of [\"local\", \"remote\"]".to_owned(),
                            )
                        },
                    )?);
                }
                "status" => {
                    out.status = Some(value.as_str().and_then(IntervalStatus::parse).ok_or_else(
                        || {
                            EventError::Invalid(
                                "payload.status must be one of [\"queued\", \"active\"]".to_owned(),
                            )
                        },
                    )?);
                }
                "capacity" => {
                    if !matches!(observer, Observer::Controller | Observer::Verifier) {
                        return Err(EventError::Invalid(format!(
                            "observer {} may not report capacity",
                            observer.as_str()
                        )));
                    }
                    out.capacity = Some(parse_capacity(value)?);
                }
                "test_cases" => {
                    if !matches!(observer, Observer::TestRunner | Observer::Verifier) {
                        return Err(EventError::Invalid(format!(
                            "observer {} may not report test_cases",
                            observer.as_str()
                        )));
                    }
                    out.test_cases = Some(parse_test_cases(value)?);
                }
                _ => {}
            }
        }
        Ok(out)
    }
}

fn text(value: &Value, key: &str, cap: usize) -> Result<String, EventError> {
    let Value::String(s) = value else {
        return Err(EventError::Invalid(format!(
            "payload.{key} must be a string"
        )));
    };
    let capped: String = s
        .chars()
        .filter(|c| !c.is_control() || *c == '\n')
        .take(cap)
        .collect();
    Ok(redact_text(capped.trim()))
}

fn integer(value: &Value, key: &str) -> Result<i64, EventError> {
    value
        .as_i64()
        .filter(|v| *v >= 0 || key == "exit_code")
        .ok_or_else(|| EventError::Invalid(format!("payload.{key} must be a non-negative integer")))
}

fn parse_capacity(value: &Value) -> Result<CapacityPayload, EventError> {
    let Value::Object(map) = value else {
        return Err(EventError::Invalid(
            "payload.capacity must be an object".to_owned(),
        ));
    };
    let scope = map
        .get("scope")
        .map(|v| text(v, "capacity.scope", MAX_FIELD_CHARS))
        .transpose()?
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "kitchen".to_owned());
    let opt_int = |field: &str| -> Result<Option<i64>, EventError> {
        map.get(field)
            .filter(|v| !v.is_null())
            .map(|v| integer(v, field))
            .transpose()
    };
    Ok(CapacityPayload {
        scope,
        quota_cpu_millis: opt_int("quota_cpu_millis")?,
        quota_mem_mib: opt_int("quota_mem_mib")?,
        used_cpu_millis: opt_int("used_cpu_millis")?,
        used_mem_mib: opt_int("used_mem_mib")?,
        slots_total: opt_int("slots_total")?,
        slots_used: opt_int("slots_used")?,
    })
}

fn parse_test_cases(value: &Value) -> Result<Vec<TestCasePayload>, EventError> {
    let Value::Array(items) = value else {
        return Err(EventError::Invalid(
            "payload.test_cases must be an array".to_owned(),
        ));
    };
    let mut out = Vec::with_capacity(items.len());
    for item in items {
        let Value::Object(map) = item else {
            return Err(EventError::Invalid(
                "each test case must be an object".to_owned(),
            ));
        };
        let field = |name: &str| {
            map.get(name)
                .map(|v| text(v, name, MAX_FIELD_CHARS))
                .transpose()?
                .filter(|s| !s.is_empty())
                .ok_or_else(|| EventError::Invalid(format!("test case {name} is required")))
        };
        let outcome = map
            .get("outcome")
            .ok_or_else(|| EventError::Invalid("test case outcome is required".to_owned()))?
            .as_str()
            .and_then(TestCaseOutcome::parse)
            .ok_or_else(|| {
                EventError::Invalid("payload.test_cases.outcome must be a valid outcome".to_owned())
            })?;
        let duration_ms = map
            .get("duration_ms")
            .filter(|v| !v.is_null())
            .map(|d| integer(d, "duration_ms"))
            .transpose()?;
        out.push(TestCasePayload {
            suite: field("suite")?,
            case_name: field("case_name")?,
            outcome,
            duration_ms,
        });
    }
    Ok(out)
}

const SENSITIVE_KEYS: &[&str] = &[
    "TOKEN",
    "SECRET",
    "PASSWORD",
    "PASSWD",
    "API_KEY",
    "APIKEY",
    "ACCESS_KEY",
    "PRIVATE_KEY",
    "CREDENTIAL",
    "AUTH",
    "COOKIE",
    "SESSION",
];

fn contains_ascii_case_insensitive(haystack: &str, needle: &str) -> bool {
    let h = haystack.as_bytes();
    let n = needle.as_bytes();
    if n.is_empty() {
        return true;
    }
    if n.len() > h.len() {
        return false;
    }
    h.windows(n.len()).any(|w| w.eq_ignore_ascii_case(n))
}

fn contains_sensitive_key(s: &str) -> bool {
    !s.is_empty()
        && SENSITIVE_KEYS
            .iter()
            .any(|k| contains_ascii_case_insensitive(s, k))
}

/// Redact credentials from free text: `KEY=value` / `key: value` pairs with a
/// sensitive key, `Bearer`/`Authorization` values, URL user-info, well-known
/// token prefixes and long high-entropy words.
pub(crate) fn redact_text(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    let mut redact_next = false;
    for piece in input.split_inclusive(char::is_whitespace) {
        let word = piece.trim_end_matches(char::is_whitespace);
        let space = &piece[word.len()..];
        if word.is_empty() {
            out.push_str(piece);
            continue;
        }
        let bare = word.trim_matches(|c: char| matches!(c, '"' | '\'' | ',' | ';' | '(' | ')'));
        let stem = bare.trim_end_matches(':');
        if redact_next {
            if stem.eq_ignore_ascii_case("bearer") || stem.eq_ignore_ascii_case("basic") {
                out.push_str(word);
                out.push_str(space);
                continue;
            }
            out.push_str(REDACTED);
            out.push_str(space);
            redact_next = false;
            continue;
        }
        if stem.eq_ignore_ascii_case("bearer")
            || stem.eq_ignore_ascii_case("basic")
            || stem.eq_ignore_ascii_case("authorization")
            || stem.eq_ignore_ascii_case("token")
            || (bare.ends_with([':', '=']) && contains_sensitive_key(&bare[..bare.len() - 1]))
        {
            out.push_str(word);
            out.push_str(space);
            redact_next = true;
            continue;
        }
        out.push_str(&redact_word(bare, word));
        out.push_str(space);
    }
    out
}

fn redact_word<'a>(bare: &str, word: &'a str) -> Cow<'a, str> {
    if let Some(at) = bare.find("://") {
        let rest = &bare[at + 3..];
        let authority = rest.split('/').next().unwrap_or("");
        if let Some(userinfo_end) = authority.rfind('@') {
            return Cow::Owned(format!(
                "{}://{REDACTED}@{}",
                &bare[..at],
                &rest[userinfo_end + 1..]
            ));
        }
        return Cow::Borrowed(word);
    }
    if let Some(sep) = bare.find(['=', ':']) {
        let key = &bare[..sep];
        if contains_sensitive_key(key) {
            return Cow::Owned(format!("{}{REDACTED}", &bare[..=sep]));
        }
        let value = &bare[sep + 1..];
        if is_secret_like(value) {
            return Cow::Owned(format!("{}{REDACTED}", &bare[..=sep]));
        }
        return Cow::Borrowed(word);
    }
    if is_secret_like(bare) {
        return Cow::Borrowed(REDACTED);
    }
    Cow::Borrowed(word)
}

fn is_secret_like(word: &str) -> bool {
    let lower = word.to_ascii_lowercase();
    if order_up_core::land_queue::CREDENTIAL_PREFIXES_CI
        .iter()
        .any(|p| lower.starts_with(p) && word.len() >= p.len() + 8)
        || order_up_core::land_queue::CREDENTIAL_PREFIXES_EXACT
            .iter()
            .any(|p| word.starts_with(p) && word.len() >= p.len() + 8)
    {
        return true;
    }
    if word.len() < 32 || word.bytes().all(|b| b.is_ascii_hexdigit()) {
        return false;
    }
    let token_chars = word
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'+' | b'/' | b'=' | b'_' | b'-'));
    let digits = word.bytes().any(|b| b.is_ascii_digit());
    let upper = word.bytes().any(|b| b.is_ascii_uppercase());
    let lower = word.bytes().any(|b| b.is_ascii_lowercase());
    token_chars && digits && upper && lower
}

struct Sha256Writer(Sha256);

impl Write for Sha256Writer {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.update(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[inline]
fn write_key<W: Write>(w: &mut W, first: &mut bool, key: &str) {
    if !*first {
        let _ = w.write_all(b",");
    }
    *first = false;
    let _ = w.write_all(b"\"");
    let _ = w.write_all(key.as_bytes());
    let _ = w.write_all(b"\":");
}

#[inline]
fn write_json_str<W: Write>(w: &mut W, s: &str) {
    serde_json::to_writer(&mut *w, s).expect("in-memory JSON string write never fails");
}

#[inline]
fn write_opt_json_str<W: Write>(w: &mut W, first: &mut bool, key: &str, value: Option<&str>) {
    if let Some(s) = value {
        write_key(w, first, key);
        write_json_str(w, s);
    }
}

#[inline]
fn write_opt_i64<W: Write>(w: &mut W, first: &mut bool, key: &str, value: Option<i64>) {
    if let Some(v) = value {
        write_key(w, first, key);
        let _ = write!(w, "{v}");
    }
}

#[inline]
fn write_nullable_str<W: Write>(w: &mut W, first: &mut bool, key: &str, value: Option<&str>) {
    write_key(w, first, key);
    match value {
        Some(s) => write_json_str(w, s),
        None => {
            let _ = w.write_all(b"null");
        }
    }
}

#[inline]
fn write_nullable_i64<W: Write>(w: &mut W, first: &mut bool, key: &str, value: Option<i64>) {
    write_key(w, first, key);
    match value {
        Some(v) => {
            let _ = write!(w, "{v}");
        }
        None => {
            let _ = w.write_all(b"null");
        }
    }
}

fn write_canonical_capacity<W: Write>(w: &mut W, cap: &CapacityPayload) {
    let CapacityPayload {
        scope,
        quota_cpu_millis,
        quota_mem_mib,
        used_cpu_millis,
        used_mem_mib,
        slots_total,
        slots_used,
    } = cap;
    let _ = w.write_all(b"{");
    let mut first = true;
    write_opt_i64(w, &mut first, "quota_cpu_millis", *quota_cpu_millis);
    write_opt_i64(w, &mut first, "quota_mem_mib", *quota_mem_mib);
    write_key(w, &mut first, "scope");
    write_json_str(w, scope);
    write_opt_i64(w, &mut first, "slots_total", *slots_total);
    write_opt_i64(w, &mut first, "slots_used", *slots_used);
    write_opt_i64(w, &mut first, "used_cpu_millis", *used_cpu_millis);
    write_opt_i64(w, &mut first, "used_mem_mib", *used_mem_mib);
    let _ = w.write_all(b"}");
}

fn write_canonical_job_observation<W: Write>(w: &mut W, obs: &OwnedJobObservation) {
    let _ = w.write_all(b"{");
    match obs {
        OwnedJobObservation::TurnUsage(u) => {
            let mut first = true;
            write_nullable_i64(w, &mut first, "cache_read_tokens", u.cache_read_tokens);
            write_nullable_i64(w, &mut first, "cache_write_tokens", u.cache_write_tokens);
            write_nullable_i64(w, &mut first, "cost_microusd", u.cost_microusd);
            write_key(w, &mut first, "initial");
            let _ = write!(w, "{}", u.initial);
            write_nullable_i64(w, &mut first, "input_tokens", u.input_tokens);
            write_key(w, &mut first, "kind");
            write_json_str(w, "turn_usage");
            write_nullable_i64(w, &mut first, "output_tokens", u.output_tokens);
            write_key(w, &mut first, "project");
            write_json_str(w, &u.project);
            write_key(w, &mut first, "role");
            write_json_str(w, &u.role);
            write_key(w, &mut first, "session");
            let _ = write!(w, r#""{}""#, u.session);
            write_nullable_i64(w, &mut first, "total_tokens", u.total_tokens);
            write_key(w, &mut first, "turn_id");
            let _ = write!(w, r#""{}""#, u.turn_id);
        }
        OwnedJobObservation::ReportedAgent(a) => {
            let mut first = true;
            write_key(w, &mut first, "adapter");
            write_json_str(w, &a.adapter);
            write_key(w, &mut first, "kind");
            write_json_str(w, "reported_agent");
            write_key(w, &mut first, "model");
            write_json_str(w, &a.model);
            write_key(w, &mut first, "project");
            write_json_str(w, &a.project);
            write_key(w, &mut first, "session");
            let _ = write!(w, r#""{}""#, a.session);
        }
        OwnedJobObservation::HeavyGateAdmission(HeavyGateAdmissionPayload { wait_ms, outcome }) => {
            let _ = write!(
                w,
                "\"kind\":\"heavy_gate_admission\",\"outcome\":\"{}\",\"wait_ms\":{wait_ms}",
                outcome.as_str()
            );
        }
        OwnedJobObservation::RunnerResult(RunnerResultPayload {
            runner,
            outcome,
            duration_ms,
        }) => {
            let _ = write!(
                w,
                "\"duration_ms\":{duration_ms},\"kind\":\"runner_result\",\"outcome\":\"{}\",\"runner\":",
                outcome.as_str()
            );
            write_json_str(w, runner);
        }
        OwnedJobObservation::WorkSplit(WorkSplitPayload {
            observed_ms,
            managed_ms,
            idle_ms,
        }) => {
            let _ = write!(
                w,
                "\"idle_ms\":{idle_ms},\"kind\":\"work_split\",\"managed_ms\":{managed_ms},\"observed_ms\":{observed_ms}"
            );
        }
    }
    let _ = w.write_all(b"}");
}

fn write_canonical_test_case<W: Write>(w: &mut W, tc: &TestCasePayload) {
    let TestCasePayload {
        suite,
        case_name,
        outcome,
        duration_ms,
    } = tc;
    let _ = w.write_all(b"{");
    let mut first = true;
    write_key(w, &mut first, "case_name");
    write_json_str(w, case_name);
    write_opt_i64(w, &mut first, "duration_ms", *duration_ms);
    write_key(w, &mut first, "outcome");
    write_json_str(w, outcome.as_str());
    write_key(w, &mut first, "suite");
    write_json_str(w, suite);
    let _ = w.write_all(b"}");
}

fn write_canonical_payload<W: Write>(w: &mut W, payload: &ControllerEventPayload) {
    let ControllerEventPayload {
        agent,
        capacity,
        claim_name,
        claim_uid,
        end_reason,
        exit_code,
        failure_category,
        interval_kind,
        job_observation,
        lease_expires_at_ns,
        measured_cpu_millis,
        measured_mem_mib,
        message,
        model,
        node_name,
        provider,
        queue_reason,
        requested_cpu_millis,
        requested_mem_mib,
        role,
        runtime,
        slot,
        stage,
        status,
        test_cases,
        worker,
    } = payload;

    let _ = w.write_all(b"{");
    let mut first = true;
    write_opt_json_str(w, &mut first, "agent", agent.as_deref());
    if let Some(cap) = capacity {
        write_key(w, &mut first, "capacity");
        write_canonical_capacity(w, cap);
    }
    write_opt_json_str(w, &mut first, "claim_name", claim_name.as_deref());
    write_opt_json_str(w, &mut first, "claim_uid", claim_uid.as_deref());
    write_opt_json_str(w, &mut first, "end_reason", end_reason.as_deref());
    write_opt_i64(w, &mut first, "exit_code", *exit_code);
    write_opt_json_str(
        w,
        &mut first,
        "failure_category",
        failure_category.as_deref(),
    );
    write_opt_json_str(
        w,
        &mut first,
        "interval_kind",
        interval_kind.map(IntervalKind::as_str),
    );
    if let Some(obs) = job_observation {
        write_key(w, &mut first, "job_observation");
        write_canonical_job_observation(w, obs);
    }
    write_opt_i64(w, &mut first, "lease_expires_at_ns", *lease_expires_at_ns);
    write_opt_i64(w, &mut first, "measured_cpu_millis", *measured_cpu_millis);
    write_opt_i64(w, &mut first, "measured_mem_mib", *measured_mem_mib);
    write_opt_json_str(w, &mut first, "message", message.as_deref());
    write_opt_json_str(w, &mut first, "model", model.as_deref());
    write_opt_json_str(w, &mut first, "node_name", node_name.as_deref());
    write_opt_json_str(w, &mut first, "provider", provider.as_deref());
    write_opt_json_str(w, &mut first, "queue_reason", queue_reason.as_deref());
    write_opt_i64(w, &mut first, "requested_cpu_millis", *requested_cpu_millis);
    write_opt_i64(w, &mut first, "requested_mem_mib", *requested_mem_mib);
    write_opt_json_str(w, &mut first, "role", role.as_deref());
    write_opt_json_str(w, &mut first, "runtime", runtime.map(EventRuntime::as_str));
    write_opt_json_str(w, &mut first, "slot", slot.as_deref());
    write_opt_json_str(w, &mut first, "stage", stage.as_deref());
    write_opt_json_str(w, &mut first, "status", status.map(IntervalStatus::as_str));
    if let Some(cases) = test_cases {
        write_key(w, &mut first, "test_cases");
        let _ = w.write_all(b"[");
        for (idx, tc) in cases.iter().enumerate() {
            if idx > 0 {
                let _ = w.write_all(b",");
            }
            write_canonical_test_case(w, tc);
        }
        let _ = w.write_all(b"]");
    }
    write_opt_json_str(w, &mut first, "worker", worker.as_deref());
    let _ = w.write_all(b"}");
}

fn hash_event(event: &ControllerEvent) -> String {
    hash_event_at(event, event.source_time_ns)
}

fn hash_event_at(event: &ControllerEvent, source_time_ns: i64) -> String {
    let ControllerEvent {
        event_id: _,
        observer,
        kind,
        source_event_id,
        interval_id,
        parent_interval_id,
        kitchen_id,
        repo,
        feature,
        workstream_id,
        contribution_id,
        run_id,
        attempt,
        candidate_sha,
        target_sha,
        pr_number,
        gate,
        source_time_ns: _,
        payload: _,
        payload_json,
        payload_hash: _,
    } = event;

    let mut w = Sha256Writer(Sha256::new());
    let _ = w.write_all(b"{");
    let mut first = true;
    write_nullable_i64(&mut w, &mut first, "attempt", *attempt);
    write_nullable_str(
        &mut w,
        &mut first,
        "candidate_sha",
        candidate_sha.as_deref(),
    );
    write_nullable_str(
        &mut w,
        &mut first,
        "contribution_id",
        contribution_id.as_deref(),
    );
    write_nullable_str(&mut w, &mut first, "feature", feature.as_deref());
    write_nullable_str(&mut w, &mut first, "gate", gate.as_deref());
    write_nullable_str(&mut w, &mut first, "interval_id", interval_id.as_deref());
    write_key(&mut w, &mut first, "kind");
    write_json_str(&mut w, kind.as_str());
    write_key(&mut w, &mut first, "kitchen_id");
    write_json_str(&mut w, kitchen_id);
    write_key(&mut w, &mut first, "observer");
    write_json_str(&mut w, observer.as_str());
    write_nullable_str(
        &mut w,
        &mut first,
        "parent_interval_id",
        parent_interval_id.as_deref(),
    );
    write_key(&mut w, &mut first, "payload");
    let _ = w.write_all(payload_json.as_bytes());
    write_nullable_i64(&mut w, &mut first, "pr_number", *pr_number);
    write_key(&mut w, &mut first, "repo");
    write_json_str(&mut w, repo);
    write_nullable_str(&mut w, &mut first, "run_id", run_id.as_deref());
    write_key(&mut w, &mut first, "schema_version");
    let _ = write!(&mut w, "{SCHEMA_VERSION}");
    write_key(&mut w, &mut first, "source_event_id");
    write_json_str(&mut w, source_event_id);
    write_key(&mut w, &mut first, "source_time_ns");
    let _ = write!(&mut w, "{source_time_ns}");
    write_nullable_str(&mut w, &mut first, "target_sha", target_sha.as_deref());
    write_nullable_str(
        &mut w,
        &mut first,
        "workstream_id",
        workstream_id.as_deref(),
    );
    let _ = w.write_all(b"}");
    hex::encode(w.0.finalize())
}

fn token_hash(token: &str) -> String {
    sha256_hex(token.as_bytes())
}

fn sha256_hex(data: &[u8]) -> String {
    hex::encode(Sha256::digest(data))
}

// ---------------------------------------------------------------------------
// Writes (sole writer only)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum AckStatus {
    /// First delivery: stored and projected.
    Accepted,
    /// Same `(observer, source_event_id)` and payload hash: nothing changed.
    Duplicate,
    /// Same `(observer, source_event_id)`, different payload: the original
    /// stays and the delivery is recorded in `controller_event_conflicts`.
    Conflict,
}

#[derive(Debug, Clone, Serialize)]
pub struct EventAck {
    pub event_id: String,
    pub observer: Observer,
    pub source_event_id: String,
    pub status: AckStatus,
    /// `false` when the interval belongs to another repository and was left alone.
    pub projected: bool,
    /// Require this confirmation before retiring a job observation. Older
    /// writers silently drop unknown payload fields and omit this flag.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub job_observation_stored: bool,
}

#[derive(Debug, Clone, Serialize)]
pub struct BatchAck {
    pub kitchen_id: String,
    pub accepted: usize,
    pub duplicates: usize,
    pub conflicts: usize,
    pub events: Vec<EventAck>,
}

pub(crate) async fn ensure_kitchen_identity(conn: &mut SqliteConnection) -> sqlx::Result<()> {
    if !has_table(conn, "kitchen_identity").await? {
        return Ok(());
    }
    sqlx::query(
        "INSERT INTO kitchen_identity (id, kitchen_id, created_at)
         VALUES (1, ?, strftime('%Y-%m-%dT%H:%M:%SZ', 'now'))
         ON CONFLICT(id) DO NOTHING",
    )
    .bind(Uuid::new_v4().to_string())
    .execute(conn)
    .await?;
    Ok(())
}

async fn has_table(conn: &mut SqliteConnection, name: &str) -> sqlx::Result<bool> {
    sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = ?)",
    )
    .bind(name)
    .fetch_one(conn)
    .await
}

async fn has_column(conn: &mut SqliteConnection, table: &str, column: &str) -> sqlx::Result<bool> {
    sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM pragma_table_info(?) WHERE name = ?)")
        .bind(table)
        .bind(column)
        .fetch_one(conn)
        .await
}

impl AuthorizedBatch {
    pub fn with_direct_scopes(mut self, scopes: Vec<DirectJobScope>) -> Result<Self, EventError> {
        if scopes.len() != self.events.len()
            || self
                .events
                .iter()
                .any(|e| e.payload.job_observation.is_none())
        {
            return Err(EventError::Invalid("invalid direct job batch".into()));
        }
        self.direct_scopes = Some(scopes);
        Ok(self)
    }

    // Internal collectors build events one at a time and can exceed the HTTP batch cap.
    fn collected(
        kitchen_id: String,
        events: Vec<ControllerEvent>,
    ) -> Result<Self, order_up_core::OrderUpError> {
        DecodedBatch(events)
            .authorize(ObserverScope::owner(kitchen_id))
            .map_err(|err| order_up_core::OrderUpError::InvalidInput(err.to_string()))
    }

    /// Append new events and apply projections inside the caller's transaction.
    pub(crate) async fn ingest(
        &self,
        conn: &mut SqliteConnection,
        received_at_ns: i64,
    ) -> Result<BatchAck, order_up_core::OrderUpError> {
        let kitchen_id = self.kitchen_id.as_str();
        let events = &self.events;
        let stored: Option<String> =
            sqlx::query_scalar("SELECT kitchen_id FROM kitchen_identity WHERE id = 1")
                .fetch_optional(&mut *conn)
                .await
                .map_err(db_err)?;
        if stored.as_deref() != Some(kitchen_id)
            || events.iter().any(|e| e.kitchen_id != kitchen_id)
        {
            return Err(order_up_core::OrderUpError::Forbidden(
                "events must name this kitchen".to_owned(),
            ));
        }
        let mut ack = BatchAck {
            kitchen_id: kitchen_id.to_owned(),
            accepted: 0,
            duplicates: 0,
            conflicts: 0,
            events: Vec::with_capacity(events.len()),
        };
        for (index, event) in events.iter().enumerate() {
            let direct = self.direct_scopes.as_ref().map(|scopes| &scopes[index]);
            let existing: Option<(String, String, i64)> = sqlx::query_as(
                "SELECT event_id, payload_hash, source_time_ns FROM controller_events
             WHERE kitchen_id = ? AND repo = ? AND COALESCE(run_id, '') = COALESCE(?, '')
               AND observer = ? AND source_event_id = ?",
            )
            .bind(&event.kitchen_id)
            .bind(&event.repo)
            .bind(&event.run_id)
            .bind(event.observer.as_str())
            .bind(&event.source_event_id)
            .fetch_optional(&mut *conn)
            .await
            .map_err(db_err)?;
            let (status, projected) = match existing {
                Some((ref original, ref hash, time))
                    if matches_delivery(conn, event, direct, original, hash, time).await? =>
                {
                    ack.duplicates += 1;
                    (AckStatus::Duplicate, false)
                }
                Some((original, hash, _)) => {
                    record_conflict(conn, event, &original, &hash, received_at_ns).await?;
                    ack.conflicts += 1;
                    (AckStatus::Conflict, false)
                }
                None => {
                    match &event.payload.job_observation {
                        Some(OwnedJobObservation::TurnUsage(usage)) => {
                            job_usage::record(conn, event, usage, received_at_ns).await?;
                        }
                        Some(OwnedJobObservation::ReportedAgent(agent)) => {
                            reported_agent::record(conn, event, agent, received_at_ns).await?;
                        }
                        _ => {}
                    }
                    insert_event(conn, event, received_at_ns).await?;
                    if let Some(scope) = direct {
                        sqlx::query("INSERT INTO direct_job_event_scopes (event_id, session, project) VALUES (?, ?, ?)")
                            .bind(&event.event_id).bind(&scope.session).bind(&scope.project)
                            .execute(&mut *conn).await.map_err(db_err)?;
                    }
                    if event.observer == Observer::Gate && event.kind == EventKind::Point {
                        job_observations::flush_pending_in_tx(conn, &event.kitchen_id)
                            .await
                            .map_err(db_err)?;
                    }
                    let projected = project(conn, event).await?;
                    ack.accepted += 1;
                    (AckStatus::Accepted, projected)
                }
            };
            ack.events.push(EventAck {
                event_id: event.event_id.clone(),
                observer: event.observer,
                source_event_id: event.source_event_id.clone(),
                status,
                projected,
                job_observation_stored: matches!(
                    status,
                    AckStatus::Accepted | AckStatus::Duplicate
                ) && event.payload.job_observation.is_some(),
            });
        }
        Ok(ack)
    }
}

fn db_err(e: sqlx::Error) -> order_up_core::OrderUpError {
    order_up_core::OrderUpError::Database(e.to_string())
}

// Only the direct HTTP sender stamps each delivery anew. Keep historical hashes
// and relay semantics intact, even for a relay using a direct-looking source ID.
async fn matches_delivery(
    conn: &mut SqliteConnection,
    event: &ControllerEvent,
    direct: Option<&DirectJobScope>,
    original: &str,
    hash: &str,
    time: i64,
) -> Result<bool, order_up_core::OrderUpError> {
    let Some(scope) = direct else {
        return Ok(hash == event.payload_hash);
    };
    let same_scope: Option<bool> = sqlx::query_scalar(
        "SELECT session = ? AND project = ? FROM direct_job_event_scopes WHERE event_id = ?",
    )
    .bind(&scope.session)
    .bind(&scope.project)
    .bind(original)
    .fetch_optional(&mut *conn)
    .await
    .map_err(db_err)?;
    match same_scope {
        // Pre-upgrade events have no stored direct scope. Retain exact replay only.
        None => return Ok(hash == event.payload_hash),
        Some(false) => return Ok(false),
        Some(true) => {}
    }
    if hash == event.payload_hash {
        return Ok(true);
    }
    if time == event.source_time_ns || hash_event_at(event, time) != hash {
        return Ok(false);
    }
    Ok(
        job_usage::assignment(conn, event, &scope.session, &scope.project)
            .await?
            .is_some(),
    )
}

async fn insert_event(
    conn: &mut SqliteConnection,
    e: &ControllerEvent,
    received_at_ns: i64,
) -> Result<(), order_up_core::OrderUpError> {
    sqlx::query(
        "INSERT INTO controller_events
         (event_id, schema_version, observer, kind, source_event_id, interval_id,
          parent_interval_id, kitchen_id, repo, feature, workstream_id, contribution_id,
          run_id, attempt, candidate_sha, target_sha, pr_number, gate, source_time_ns,
          received_at_ns, payload_json, payload_hash)
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
    )
    .bind(&e.event_id)
    .bind(SCHEMA_VERSION)
    .bind(e.observer.as_str())
    .bind(e.kind.as_str())
    .bind(&e.source_event_id)
    .bind(&e.interval_id)
    .bind(&e.parent_interval_id)
    .bind(&e.kitchen_id)
    .bind(&e.repo)
    .bind(&e.feature)
    .bind(&e.workstream_id)
    .bind(&e.contribution_id)
    .bind(&e.run_id)
    .bind(e.attempt)
    .bind(&e.candidate_sha)
    .bind(&e.target_sha)
    .bind(e.pr_number)
    .bind(&e.gate)
    .bind(e.source_time_ns)
    .bind(received_at_ns)
    .bind(&e.payload_json)
    .bind(&e.payload_hash)
    .execute(conn)
    .await
    .map_err(db_err)?;
    Ok(())
}

async fn record_conflict(
    conn: &mut SqliteConnection,
    e: &ControllerEvent,
    original_event_id: &str,
    original_hash: &str,
    received_at_ns: i64,
) -> Result<(), order_up_core::OrderUpError> {
    sqlx::query(
        "INSERT INTO controller_event_conflicts
         (observer, source_event_id, original_event_id, original_payload_hash,
          conflicting_payload_hash, conflicting_payload_json, kitchen_id, repo, received_at_ns)
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
         ON CONFLICT(kitchen_id, repo, observer, source_event_id, conflicting_payload_hash) DO NOTHING",
    )
    .bind(e.observer.as_str())
    .bind(&e.source_event_id)
    .bind(original_event_id)
    .bind(original_hash)
    .bind(&e.payload_hash)
    .bind(&e.payload_json)
    .bind(&e.kitchen_id)
    .bind(&e.repo)
    .bind(received_at_ns)
    .execute(conn)
    .await
    .map_err(db_err)?;
    Ok(())
}

/// Apply interval, claim, capacity and test-case projections. Returns `false`
/// when an existing interval or claim belongs to another kitchen/repository.
async fn project(
    conn: &mut SqliteConnection,
    e: &ControllerEvent,
) -> Result<bool, order_up_core::OrderUpError> {
    let mut projected = true;
    if let (Some(interval_id), false) = (&e.interval_id, e.kind == EventKind::Point) {
        projected &= project_interval(conn, e, interval_id).await?;
    }
    if let Some(claim_uid) = e.payload.claim_uid() {
        projected &= project_claim(conn, e, claim_uid).await?;
    }
    if projected {
        if let Some(cap) = &e.payload.capacity {
            sqlx::query(
                "INSERT INTO capacity_samples
                 (event_id, kitchen_id, repo, scope, quota_cpu_millis, quota_mem_mib,
                  used_cpu_millis, used_mem_mib, slots_total, slots_used, observed_at_ns)
                 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                 ON CONFLICT(event_id) DO NOTHING",
            )
            .bind(&e.event_id)
            .bind(&e.kitchen_id)
            .bind(&e.repo)
            .bind(&cap.scope)
            .bind(cap.quota_cpu_millis)
            .bind(cap.quota_mem_mib)
            .bind(cap.used_cpu_millis)
            .bind(cap.used_mem_mib)
            .bind(cap.slots_total)
            .bind(cap.slots_used)
            .bind(e.source_time_ns)
            .execute(&mut *conn)
            .await
            .map_err(db_err)?;
        }
        if let (Some(cases), Some(run_id)) = (&e.payload.test_cases, &e.run_id) {
            for case in cases {
                sqlx::query(
                    "INSERT INTO test_case_results
                     (kitchen_id, repo, run_id, attempt, interval_id, suite, case_name, outcome,
                      duration_ms, observed_at_ns)
                     VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                     ON CONFLICT(repo, run_id, attempt, suite, case_name) DO UPDATE SET
                         outcome = excluded.outcome,
                         duration_ms = excluded.duration_ms,
                         interval_id = COALESCE(excluded.interval_id, test_case_results.interval_id),
                         observed_at_ns = excluded.observed_at_ns
                     WHERE excluded.observed_at_ns > test_case_results.observed_at_ns
                       AND test_case_results.kitchen_id = excluded.kitchen_id",
                )
                .bind(&e.kitchen_id)
                .bind(&e.repo)
                .bind(run_id)
                .bind(e.attempt.unwrap_or(0))
                .bind(&e.interval_id)
                .bind(&case.suite)
                .bind(&case.case_name)
                .bind(case.outcome.as_str())
                .bind(case.duration_ms)
                .bind(e.source_time_ns)
                .execute(&mut *conn)
                .await
                .map_err(db_err)?;
            }
        }
    }
    Ok(projected)
}

async fn project_interval(
    conn: &mut SqliteConnection,
    e: &ControllerEvent,
    interval_id: &str,
) -> Result<bool, order_up_core::OrderUpError> {
    let payload = &e.payload;
    let terminal = e.kind == EventKind::End;
    let rank: i64 = if terminal {
        20
    } else if payload.status == Some(IntervalStatus::Queued) {
        0
    } else {
        10
    };
    let explicit_kind = payload.interval_kind.map(IntervalKind::as_str);
    let kind = explicit_kind.unwrap_or(e.observer.default_interval_kind());
    let runtime = payload
        .runtime
        .map(EventRuntime::as_str)
        .unwrap_or(EventRuntime::Local.as_str());
    let finished = terminal.then_some(e.source_time_ns);
    let res = sqlx::query(
        "INSERT INTO execution_intervals
         (interval_id, parent_interval_id, kitchen_id, repo, feature, workstream_id,
          contribution_id, run_id, attempt, kind, runtime, worker, claim_name, claim_uid, slot,
          agent, provider, model, role, stage, queue_reason, requested_cpu_millis,
          requested_mem_mib, measured_cpu_millis, measured_mem_mib, started_at_ns,
          finished_at_ns, last_observed_at_ns, end_reason, failure_category, status_rank, node_name)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17,
                 ?18, ?19, ?20, ?21, ?22, ?23, ?24, ?25, ?26, ?27, ?26, ?28, ?29, ?30, ?33)
         ON CONFLICT(interval_id) DO UPDATE SET
             parent_interval_id = COALESCE(execution_intervals.parent_interval_id, excluded.parent_interval_id),
             feature = COALESCE(execution_intervals.feature, excluded.feature),
             workstream_id = COALESCE(execution_intervals.workstream_id, excluded.workstream_id),
             contribution_id = COALESCE(execution_intervals.contribution_id, excluded.contribution_id),
             run_id = COALESCE(execution_intervals.run_id, excluded.run_id),
             attempt = COALESCE(execution_intervals.attempt, excluded.attempt),
             kind = CASE WHEN ?31 THEN excluded.kind ELSE execution_intervals.kind END,
             runtime = CASE WHEN ?32 THEN excluded.runtime ELSE execution_intervals.runtime END,
             node_name = CASE WHEN ?34 AND execution_intervals.finished_at_ns IS NULL
                 AND excluded.last_observed_at_ns >= execution_intervals.last_observed_at_ns
                 THEN COALESCE(excluded.node_name, execution_intervals.node_name)
                 ELSE COALESCE(execution_intervals.node_name, excluded.node_name) END,
             worker = CASE WHEN ?34 AND execution_intervals.finished_at_ns IS NULL
                 AND excluded.last_observed_at_ns >= execution_intervals.last_observed_at_ns
                 THEN COALESCE(excluded.worker, execution_intervals.worker)
                 ELSE COALESCE(execution_intervals.worker, excluded.worker) END,
             claim_name = COALESCE(execution_intervals.claim_name, excluded.claim_name),
             claim_uid = COALESCE(execution_intervals.claim_uid, excluded.claim_uid),
             slot = COALESCE(execution_intervals.slot, excluded.slot),
             agent = COALESCE(execution_intervals.agent, excluded.agent),
             provider = COALESCE(execution_intervals.provider, excluded.provider),
             model = COALESCE(execution_intervals.model, excluded.model),
             role = COALESCE(execution_intervals.role, excluded.role),
             stage = COALESCE(execution_intervals.stage, excluded.stage),
             queue_reason = CASE WHEN ?34 AND execution_intervals.finished_at_ns IS NULL
                 AND excluded.last_observed_at_ns >= execution_intervals.last_observed_at_ns
                 THEN excluded.queue_reason ELSE COALESCE(execution_intervals.queue_reason, excluded.queue_reason) END,
             requested_cpu_millis = COALESCE(execution_intervals.requested_cpu_millis, excluded.requested_cpu_millis),
             requested_mem_mib = COALESCE(execution_intervals.requested_mem_mib, excluded.requested_mem_mib),
             measured_cpu_millis = CASE
                 WHEN execution_intervals.measured_cpu_millis IS NULL THEN excluded.measured_cpu_millis
                 WHEN excluded.measured_cpu_millis IS NULL THEN execution_intervals.measured_cpu_millis
                 ELSE MAX(execution_intervals.measured_cpu_millis, excluded.measured_cpu_millis) END,
             measured_mem_mib = CASE
                 WHEN execution_intervals.measured_mem_mib IS NULL THEN excluded.measured_mem_mib
                 WHEN excluded.measured_mem_mib IS NULL THEN execution_intervals.measured_mem_mib
                 ELSE MAX(execution_intervals.measured_mem_mib, excluded.measured_mem_mib) END,
             started_at_ns = MIN(execution_intervals.started_at_ns, excluded.started_at_ns),
             last_observed_at_ns = MAX(execution_intervals.last_observed_at_ns, excluded.last_observed_at_ns),
             finished_at_ns = CASE WHEN execution_intervals.status_rank >= 20
                 THEN execution_intervals.finished_at_ns ELSE excluded.finished_at_ns END,
             end_reason = CASE WHEN execution_intervals.status_rank >= 20
                 THEN execution_intervals.end_reason ELSE excluded.end_reason END,
             failure_category = CASE WHEN execution_intervals.status_rank >= 20
                 THEN execution_intervals.failure_category ELSE excluded.failure_category END,
             status_rank = MAX(execution_intervals.status_rank, excluded.status_rank)
         WHERE execution_intervals.kitchen_id = excluded.kitchen_id
           AND execution_intervals.repo = excluded.repo
           AND (execution_intervals.run_id IS NULL OR execution_intervals.run_id = excluded.run_id)",
    )
    .bind(interval_id)
    .bind(&e.parent_interval_id)
    .bind(&e.kitchen_id)
    .bind(&e.repo)
    .bind(&e.feature)
    .bind(&e.workstream_id)
    .bind(&e.contribution_id)
    .bind(&e.run_id)
    .bind(e.attempt)
    .bind(kind)
    .bind(runtime)
    .bind(payload.worker())
    .bind(payload.claim_name())
    .bind(payload.claim_uid())
    .bind(payload.slot())
    .bind(payload.agent())
    .bind(payload.provider())
    .bind(payload.model())
    .bind(payload.role())
    .bind(payload.stage())
    .bind(payload.queue_reason())
    .bind(payload.requested_cpu_millis)
    .bind(payload.requested_mem_mib)
    .bind(payload.measured_cpu_millis)
    .bind(payload.measured_mem_mib)
    .bind(e.source_time_ns)
    .bind(finished)
    .bind(terminal.then(|| payload.end_reason()).flatten())
    .bind(terminal.then(|| payload.failure_category()).flatten())
    .bind(rank)
    .bind(explicit_kind.is_some())
    .bind(payload.runtime.is_some())
    .bind(payload.node_name())
    .bind(
        matches!(e.observer, Observer::Verifier | Observer::Controller)
            && e.kind == EventKind::Heartbeat
            && payload.status.is_some(),
    )
    .execute(conn)
    .await
    .map_err(db_err)?;
    Ok(res.rows_affected() > 0)
}

async fn project_claim(
    conn: &mut SqliteConnection,
    e: &ControllerEvent,
    claim_uid: &str,
) -> Result<bool, order_up_core::OrderUpError> {
    let payload = &e.payload;
    let res = sqlx::query(
        "INSERT INTO worker_claims
         (claim_uid, claim_name, kitchen_id, repo, run_id, attempt, interval_id, worker, slot,
          lease_expires_at_ns, first_observed_at_ns, last_observed_at_ns, released_at_ns, node_name)
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
         ON CONFLICT(claim_uid) DO UPDATE SET
             claim_name = COALESCE(worker_claims.claim_name, excluded.claim_name),
             run_id = COALESCE(worker_claims.run_id, excluded.run_id),
             attempt = COALESCE(worker_claims.attempt, excluded.attempt),
             interval_id = COALESCE(worker_claims.interval_id, excluded.interval_id),
             node_name = COALESCE(worker_claims.node_name, excluded.node_name),
             worker = COALESCE(worker_claims.worker, excluded.worker),
             slot = COALESCE(worker_claims.slot, excluded.slot),
             lease_expires_at_ns = CASE
                 WHEN worker_claims.lease_expires_at_ns IS NULL THEN excluded.lease_expires_at_ns
                 WHEN excluded.lease_expires_at_ns IS NULL THEN worker_claims.lease_expires_at_ns
                 ELSE MAX(worker_claims.lease_expires_at_ns, excluded.lease_expires_at_ns) END,
             first_observed_at_ns = MIN(worker_claims.first_observed_at_ns, excluded.first_observed_at_ns),
             last_observed_at_ns = MAX(worker_claims.last_observed_at_ns, excluded.last_observed_at_ns),
             released_at_ns = COALESCE(worker_claims.released_at_ns, excluded.released_at_ns)
         WHERE worker_claims.kitchen_id = excluded.kitchen_id
           AND worker_claims.repo = excluded.repo
           AND (worker_claims.run_id IS NULL OR worker_claims.run_id = excluded.run_id)",
    )
    .bind(claim_uid)
    .bind(payload.claim_name())
    .bind(&e.kitchen_id)
    .bind(&e.repo)
    .bind(&e.run_id)
    .bind(e.attempt)
    .bind(&e.interval_id)
    .bind(payload.worker())
    .bind(payload.slot())
    .bind(payload.lease_expires_at_ns)
    .bind(e.source_time_ns)
    .bind(e.source_time_ns)
    .bind((e.kind == EventKind::End).then_some(e.source_time_ns))
    .bind(payload.node_name())
    .execute(conn)
    .await
    .map_err(db_err)?;
    Ok(res.rows_affected() > 0)
}

/// A freshly minted observer token. The plaintext is returned once; only its
/// SHA-256 digest is stored.
#[derive(Debug, Clone, Serialize)]
pub struct MintedObserverToken {
    pub token: String,
    pub scope: ObserverScope,
}

pub(crate) struct MintTokenParams<'a> {
    pub(crate) observer: Observer,
    pub(crate) repo: &'a str,
    pub(crate) run_id: Option<&'a str>,
    pub(crate) attempt: Option<i64>,
    pub(crate) capability: TokenCapability,
    pub(crate) expires_at: Option<&'a str>,
    pub(crate) created_at: &'a str,
}

pub(crate) async fn mint_token(
    conn: &mut SqliteConnection,
    params: MintTokenParams<'_>,
) -> Result<MintedObserverToken, order_up_core::OrderUpError> {
    let MintTokenParams {
        observer,
        repo,
        run_id,
        attempt,
        capability,
        expires_at,
        created_at,
    } = params;
    let repo = repo.trim();
    let run_id = run_id.map(str::trim).filter(|r| !r.is_empty());
    if repo.is_empty()
        || repo.len() > MAX_FIELD_CHARS
        || run_id.is_some_and(|r| r.len() > MAX_FIELD_CHARS)
        || attempt.is_some_and(|a| a <= 0)
    {
        return Err(order_up_core::OrderUpError::InvalidInput(
            "observer tokens need a repository (and at most a short run id and positive attempt)"
                .to_owned(),
        ));
    }
    if attempt.is_some() && run_id.is_none() {
        return Err(order_up_core::OrderUpError::InvalidInput(
            "attempt-scoped observer tokens require a run_id".to_owned(),
        ));
    }
    if capability == TokenCapability::JobEvents
        && (observer != Observer::Gate || run_id.is_none() || attempt.is_none())
    {
        return Err(order_up_core::OrderUpError::InvalidInput(
            "job_events tokens require observer=gate, run_id, and positive attempt".to_owned(),
        ));
    }
    let kitchen_id: String =
        sqlx::query_scalar("SELECT kitchen_id FROM kitchen_identity WHERE id = 1")
            .fetch_one(&mut *conn)
            .await
            .map_err(db_err)?;
    let token = format!("oue_{}{}", Uuid::new_v4().simple(), Uuid::new_v4().simple());
    sqlx::query(
        "INSERT INTO controller_event_tokens
         (token_hash, observer, kitchen_id, repo, run_id, created_at, capability, attempt, expires_at)
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
    )
    .bind(token_hash(&token))
    .bind(observer.as_str())
    .bind(&kitchen_id)
    .bind(repo)
    .bind(run_id)
    .bind(created_at)
    .bind(capability.as_str())
    .bind(attempt)
    .bind(expires_at)
    .execute(conn)
    .await
    .map_err(db_err)?;
    Ok(MintedObserverToken {
        token,
        scope: ObserverScope {
            kitchen_id,
            repo: Some(repo.to_owned()),
            observer: Some(observer),
            run_id: run_id.map(str::to_owned),
            attempt,
            capability,
        },
    })
}

/// Compute the persisted SHA-256 hash for a minted observer token so callers
/// can track and revoke a single unit's token without storing the raw secret.
pub fn observer_token_hash(token: &str) -> String {
    token_hash(token)
}

/// Revoke a single observer token by its persisted `token_hash` without
/// affecting sibling review units sharing the same `(run_id, attempt)`.
pub(crate) async fn revoke_token_by_hash(
    conn: &mut SqliteConnection,
    hash: &str,
    revoked_at: &str,
) -> Result<bool, order_up_core::OrderUpError> {
    if !has_table(conn, "controller_event_tokens")
        .await
        .map_err(db_err)?
    {
        return Ok(false);
    }
    let res = sqlx::query(
        "UPDATE controller_event_tokens
         SET revoked_at = ?
         WHERE token_hash = ?
           AND revoked_at IS NULL",
    )
    .bind(revoked_at)
    .bind(hash)
    .execute(conn)
    .await
    .map_err(db_err)?;
    Ok(res.rows_affected() > 0)
}

pub(crate) async fn revoke_tokens_for_run(
    conn: &mut SqliteConnection,
    run_id: &str,
    attempt: Option<i64>,
    revoked_at: &str,
) -> Result<u64, order_up_core::OrderUpError> {
    if !has_table(conn, "controller_event_tokens")
        .await
        .map_err(db_err)?
    {
        return Ok(0);
    }
    let has_v2 = has_column(conn, "controller_event_tokens", "capability")
        .await
        .map_err(db_err)?;
    let res = match (attempt, has_v2) {
        (Some(att), true) => sqlx::query(
            "UPDATE controller_event_tokens
                 SET revoked_at = ?
                 WHERE run_id = ?
                   AND capability = 'job_events'
                   AND attempt = ?
                   AND revoked_at IS NULL",
        )
        .bind(revoked_at)
        .bind(run_id)
        .bind(att)
        .execute(conn)
        .await
        .map_err(db_err)?,
        (None, true) => sqlx::query(
            "UPDATE controller_event_tokens
                 SET revoked_at = ?
                 WHERE run_id = ?
                   AND capability = 'job_events'
                   AND revoked_at IS NULL",
        )
        .bind(revoked_at)
        .bind(run_id)
        .execute(conn)
        .await
        .map_err(db_err)?,
        (_, false) => sqlx::query(
            "UPDATE controller_event_tokens
                 SET revoked_at = ?
                 WHERE run_id = ? AND revoked_at IS NULL",
        )
        .bind(revoked_at)
        .bind(run_id)
        .execute(conn)
        .await
        .map_err(db_err)?,
    };
    Ok(res.rows_affected())
}

// ---------------------------------------------------------------------------
// Reads (read-only pool)
// ---------------------------------------------------------------------------

/// This kitchen's immutable identity, or `None` before migration 0018.
pub async fn kitchen_id(pool: &SqlitePool) -> sqlx::Result<Option<String>> {
    let mut conn = pool.acquire().await?;
    if !has_table(&mut conn, "kitchen_identity").await? {
        return Ok(None);
    }
    sqlx::query_scalar("SELECT kitchen_id FROM kitchen_identity WHERE id = 1")
        .fetch_optional(&mut *conn)
        .await
}

/// Resolve a bearer token to its scope evaluated at `now`. Revoked, expired,
/// unknown and other-kitchen tokens resolve to `None`.
pub async fn resolve_observer_token(
    pool: &SqlitePool,
    token: &str,
    now: OffsetDateTime,
) -> sqlx::Result<Option<ObserverScope>> {
    let mut conn = pool.acquire().await?;
    if token.is_empty() || !has_table(&mut conn, "controller_event_tokens").await? {
        return Ok(None);
    }
    let has_v2 = has_column(&mut conn, "controller_event_tokens", "capability").await?;
    if has_v2 {
        let row = sqlx::query(
            "SELECT t.observer, t.kitchen_id, t.repo, t.run_id, t.capability, t.attempt, t.expires_at
             FROM controller_event_tokens t JOIN kitchen_identity k ON k.kitchen_id = t.kitchen_id
             WHERE t.token_hash = ? AND t.revoked_at IS NULL",
        )
        .bind(token_hash(token))
        .fetch_optional(&mut *conn)
        .await?;
        let Some(row) = row else {
            return Ok(None);
        };
        let expires_at: Option<String> = row.try_get("expires_at")?;
        if let Some(exp) = expires_at.as_deref() {
            let Ok(exp_ts) = OffsetDateTime::parse(exp, &Rfc3339) else {
                return Ok(None);
            };
            if exp_ts <= now {
                return Ok(None);
            }
        }
        let observer_raw: String = row.try_get("observer")?;
        let cap_raw: Option<String> = row.try_get("capability")?;
        let Some(observer) = Observer::parse(&observer_raw) else {
            return Ok(None);
        };
        let Some(capability) = TokenCapability::parse(cap_raw.as_deref()) else {
            return Ok(None);
        };
        Ok(Some(ObserverScope {
            kitchen_id: row.get("kitchen_id"),
            repo: Some(row.get("repo")),
            observer: Some(observer),
            run_id: row.get("run_id"),
            attempt: row.try_get("attempt")?,
            capability,
        }))
    } else {
        let row = sqlx::query(
            "SELECT t.observer, t.kitchen_id, t.repo, t.run_id
             FROM controller_event_tokens t JOIN kitchen_identity k ON k.kitchen_id = t.kitchen_id
             WHERE t.token_hash = ? AND t.revoked_at IS NULL",
        )
        .bind(token_hash(token))
        .fetch_optional(&mut *conn)
        .await?;
        let Some(row) = row else {
            return Ok(None);
        };
        let observer: String = row.try_get("observer")?;
        Ok(Observer::parse(&observer).map(|observer| ObserverScope {
            kitchen_id: row.get("kitchen_id"),
            repo: Some(row.get("repo")),
            observer: Some(observer),
            run_id: row.get("run_id"),
            attempt: None,
            capability: TokenCapability::Events,
        }))
    }
}

/// A bounded interval window. Every interval crossing either edge is
/// returned with its own, unclamped timestamps.
#[derive(Debug, Clone)]
pub struct IntervalQuery {
    pub from_ns: i64,
    pub to_ns: i64,
    pub repo: Option<String>,
    pub run_id: Option<String>,
    pub limit: Option<i64>,
    pub now_ns: i64,
    pub stale_after_ns: i64,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum IntervalState {
    /// No end yet and observed within the stale threshold.
    #[default]
    Open,
    /// An end event arrived.
    Finished,
    /// No end and no observation within the stale threshold.
    Stale,
}

#[derive(Debug, Clone, Serialize, sqlx::FromRow)]
pub struct IntervalRow {
    pub interval_id: String,
    pub parent_interval_id: Option<String>,
    pub kitchen_id: String,
    pub repo: String,
    pub feature: Option<String>,
    pub workstream_id: Option<String>,
    pub contribution_id: Option<String>,
    pub run_id: Option<String>,
    pub attempt: Option<i64>,
    pub kind: String,
    pub runtime: String,
    pub worker: Option<String>,
    #[sqlx(default)]
    pub node_name: Option<String>,
    pub claim_name: Option<String>,
    pub claim_uid: Option<String>,
    pub slot: Option<String>,
    pub agent: Option<String>,
    pub provider: Option<String>,
    pub model: Option<String>,
    pub role: Option<String>,
    pub stage: Option<String>,
    pub queue_reason: Option<String>,
    pub requested_cpu_millis: Option<i64>,
    pub requested_mem_mib: Option<i64>,
    pub measured_cpu_millis: Option<i64>,
    pub measured_mem_mib: Option<i64>,
    pub started_at_ns: i64,
    pub finished_at_ns: Option<i64>,
    pub last_observed_at_ns: i64,
    pub end_reason: Option<String>,
    pub failure_category: Option<String>,
    pub status_rank: i64,
    #[sqlx(skip)]
    pub state: IntervalState,
}

impl IntervalRow {
    /// Finished intervals end at `finished_at_ns`; open and stale ones at their
    /// last observation, never at "now".
    fn end_ns(&self) -> i64 {
        self.finished_at_ns.unwrap_or(self.last_observed_at_ns)
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct IntervalPage {
    pub from_ns: i64,
    pub to_ns: i64,
    /// Matching intervals in the window.
    pub total: i64,
    /// Matching intervals left out by `limit`.
    pub omitted: i64,
    /// Elapsed time covered by the union of the returned intervals.
    pub wall_clock_ns: i64,
    /// Summed duration of returned intervals with no returned children, so a
    /// parent is never counted on top of its children.
    pub leaf_cumulative_ns: i64,
    pub intervals: Vec<IntervalRow>,
}

pub async fn query_intervals(
    pool: &SqlitePool,
    q: &IntervalQuery,
) -> Result<IntervalPage, order_up_core::OrderUpError> {
    if q.from_ns < 0 || q.to_ns < q.from_ns || q.to_ns - q.from_ns > MAX_WINDOW_NS {
        return Err(order_up_core::OrderUpError::InvalidInput(
            "need 0 <= from_ns <= to_ns and a window of at most 31 days".to_owned(),
        ));
    }
    let limit = q.limit.unwrap_or(200).clamp(1, MAX_INTERVAL_LIMIT);
    let repo = q.repo.as_deref().map(str::trim).filter(|s| !s.is_empty());
    let run_id = q.run_id.as_deref().map(str::trim).filter(|s| !s.is_empty());
    let mut conn = pool.acquire().await.map_err(db_err)?;
    if !has_table(&mut conn, "execution_intervals")
        .await
        .map_err(db_err)?
    {
        return Ok(IntervalPage {
            from_ns: q.from_ns,
            to_ns: q.to_ns,
            total: 0,
            omitted: 0,
            wall_clock_ns: 0,
            leaf_cumulative_ns: 0,
            intervals: Vec::new(),
        });
    }
    const WHERE: &str = "WHERE started_at_ns <= ?1
           AND (finished_at_ns IS NULL OR finished_at_ns >= ?2)
           AND (?3 IS NULL OR repo = ?3)
           AND (?4 IS NULL OR run_id = ?4)";
    let total: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT COUNT(*) FROM execution_intervals {WHERE}"
    )))
    .bind(q.to_ns)
    .bind(q.from_ns)
    .bind(repo)
    .bind(run_id)
    .fetch_one(&mut *conn)
    .await
    .map_err(db_err)?;
    let mut intervals: Vec<IntervalRow> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT * FROM execution_intervals {WHERE}
         ORDER BY started_at_ns, interval_id LIMIT ?5"
    )))
    .bind(q.to_ns)
    .bind(q.from_ns)
    .bind(repo)
    .bind(run_id)
    .bind(limit)
    .fetch_all(&mut *conn)
    .await
    .map_err(db_err)?;
    for row in &mut intervals {
        row.state = if row.finished_at_ns.is_some() {
            IntervalState::Finished
        } else if q.now_ns.saturating_sub(row.last_observed_at_ns) > q.stale_after_ns {
            IntervalState::Stale
        } else {
            IntervalState::Open
        };
    }
    let (wall_clock_ns, leaf_cumulative_ns) = durations(&intervals);
    Ok(IntervalPage {
        from_ns: q.from_ns,
        to_ns: q.to_ns,
        omitted: total - intervals.len() as i64,
        total,
        wall_clock_ns,
        leaf_cumulative_ns,
        intervals,
    })
}

/// Wall-clock union and leaf-only cumulative duration of `rows`.
fn durations(rows: &[IntervalRow]) -> (i64, i64) {
    let parents: BTreeSet<&str> = rows
        .iter()
        .filter_map(|r| r.parent_interval_id.as_deref())
        .collect();
    let leaf = rows
        .iter()
        .filter(|r| !parents.contains(r.interval_id.as_str()))
        .map(|r| (r.end_ns() - r.started_at_ns).max(0))
        .sum();
    let mut spans: Vec<(i64, i64)> = rows.iter().map(|r| (r.started_at_ns, r.end_ns())).collect();
    spans.sort_unstable();
    let mut wall = 0;
    let mut current: Option<(i64, i64)> = None;
    for (start, end) in spans {
        match current {
            Some((s, e)) if start <= e => current = Some((s, e.max(end))),
            Some((s, e)) => {
                wall += (e - s).max(0);
                current = Some((start, end));
            }
            None => current = Some((start, end)),
        }
    }
    if let Some((s, e)) = current {
        wall += (e - s).max(0);
    }
    (wall, leaf)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn event(extra: Value) -> Value {
        let mut base = serde_json::json!({
            "schema_version": 1,
            "observer": "gate",
            "kind": "start",
            "source_event_id": "e-1",
            "interval_id": "i-1",
            "kitchen_id": "k",
            "repo": "tee8z/order-up",
            "source_time_ns": 10,
        });
        if let (Value::Object(b), Value::Object(e)) = (&mut base, extra) {
            b.extend(e);
        }
        base
    }

    fn decode(v: Value) -> Result<Vec<ControllerEvent>, EventError> {
        decode_batch(serde_json::json!({ "events": [v] }).to_string().as_bytes())
            .map(|batch| batch.0)
    }

    #[test]
    fn wrapped_batch_accepts_the_limit_and_rejects_extra_fields() {
        let rows: Vec<_> = (0..MAX_BATCH)
            .map(|id| event(serde_json::json!({"source_event_id": id.to_string()})))
            .collect();
        let mut body = serde_json::json!({"events": rows});
        let decoded = decode_batch(&serde_json::to_vec(&body).unwrap()).unwrap();
        assert_eq!(decoded.0.len(), MAX_BATCH);

        body["kitchen_id"] = serde_json::json!("elsewhere");
        assert!(matches!(
            decode_batch(&serde_json::to_vec(&body).unwrap()),
            Err(EventError::Malformed(_))
        ));
    }

    #[test]
    fn internal_collections_exceeding_the_http_limit_still_check_every_kitchen() {
        let rows: Vec<_> = (0..=MAX_BATCH)
            .map(|id| {
                decode_event(event(
                    serde_json::json!({"source_event_id": id.to_string()}),
                ))
                .unwrap()
            })
            .collect();
        let batch = AuthorizedBatch::collected("k".into(), rows).unwrap();
        assert_eq!(batch.kitchen_id, "k");
        assert_eq!(batch.events.len(), MAX_BATCH + 1);
        let mut rows = batch.events;
        rows.push(decode_event(event(serde_json::json!({"kitchen_id": "elsewhere"}))).unwrap());
        assert!(matches!(
            AuthorizedBatch::collected("k".into(), rows),
            Err(order_up_core::OrderUpError::InvalidInput(_))
        ));
    }

    #[test]
    fn authorization_preserves_receipt_order_and_kitchen() {
        let raw = ["b", "a", "b"].map(|id| event(serde_json::json!({"source_event_id": id})));
        let batch = decode_batch(&serde_json::to_vec(&raw).unwrap())
            .unwrap()
            .authorize(ObserverScope::owner("k".into()))
            .unwrap();
        assert_eq!(batch.kitchen_id, "k");
        let ids: Vec<_> = batch
            .events
            .iter()
            .map(|e| e.source_event_id.as_str())
            .collect();
        assert_eq!(ids, ["b", "a", "b"]);
    }

    #[test]
    fn redacts_secrets_tokens_urls_and_env_pairs() {
        let raw = "GITHUB_TOKEN=ghp_abcdefghijklmnop1234 password: hunter2 \
                   Authorization: Bearer abc.def https://user:pw@example.com/x \
                   AWS_ACCESS_KEY_ID=AKIAABCDEFGHIJKLMNOP aB3dE5gH7jK9mN1pQ3sT5vW7yZ9bC1dE \
                   sha 0123456789abcdef0123456789abcdef01234567 plain words";
        let out = redact_text(raw);
        for secret in [
            "ghp_abcdefghijklmnop1234",
            "hunter2",
            "abc.def",
            "user:pw",
            "AKIAABCDEFGHIJKLMNOP",
            "aB3dE5gH7jK9mN1pQ3sT5vW7yZ9bC1dE",
        ] {
            assert!(!out.contains(secret), "{secret} leaked: {out}");
        }
        assert!(out.contains("GITHUB_TOKEN=[REDACTED]"));
        assert!(out.contains("https://[REDACTED]@example.com/x"));
        assert!(out.contains("0123456789abcdef0123456789abcdef01234567"));
        assert!(out.contains("plain words"));
    }

    #[test]
    fn payload_allowlist_drops_unknown_fields_and_redacts_text() {
        let events = decode(event(serde_json::json!({
            "payload": {
                "env": {"GITHUB_TOKEN": "ghp_abcdefghijklmnop1234"},
                "prompt": "write the code",
                "logs": "x".repeat(100),
                "worker": "pod-a",
                "message": "failed with API_KEY=sk-live-abcdefghijk",
                "interval_kind": "verify",
            }
        })))
        .unwrap();
        let p = &events[0].payload;
        let json_val: Value = serde_json::from_str(&events[0].payload_json).unwrap();
        let obj = json_val.as_object().unwrap();
        assert!(
            !obj.contains_key("env") && !obj.contains_key("prompt") && !obj.contains_key("logs")
        );
        assert_eq!(p.worker(), Some("pod-a"));
        assert_eq!(p.message.as_deref(), Some("failed with API_KEY=[REDACTED]"));
        assert_eq!(p.interval_kind, Some(IntervalKind::Verify));
        assert!(!events[0].payload_json.contains("sk-live"));
    }

    #[test]
    fn typed_controller_event_payload_decodes_nested_structures_and_rejects_invalid_values() {
        let events = decode(event(serde_json::json!({
            "observer": "verifier",
            "run_id": "run-7",
            "payload": {
                "runtime": "remote",
                "status": "queued",
                "interval_kind": "verify",
                "worker": "pod-1",
                "node_name": "node-a",
                "exit_code": -15,
                "capacity": {
                    "scope": "cluster",
                    "quota_cpu_millis": 8000,
                    "slots_total": 4
                },
                "test_cases": [
                    {
                        "suite": "unit",
                        "case_name": "parses_payload",
                        "outcome": "passed",
                        "duration_ms": 12
                    }
                ],
                "ignored_secret": "drop-me"
            }
        })))
        .unwrap();
        let p = events[0].payload();
        assert_eq!(p.runtime, Some(EventRuntime::Remote));
        assert_eq!(p.status, Some(IntervalStatus::Queued));
        assert_eq!(p.interval_kind, Some(IntervalKind::Verify));
        assert_eq!(p.worker(), Some("pod-1"));
        assert_eq!(p.node_name(), Some("node-a"));
        assert_eq!(p.exit_code, Some(-15));
        assert_eq!(
            p.capacity,
            Some(CapacityPayload {
                scope: "cluster".to_owned(),
                quota_cpu_millis: Some(8000),
                quota_mem_mib: None,
                used_cpu_millis: None,
                used_mem_mib: None,
                slots_total: Some(4),
                slots_used: None,
            })
        );
        assert_eq!(
            p.test_cases,
            Some(vec![TestCasePayload {
                suite: "unit".to_owned(),
                case_name: "parses_payload".to_owned(),
                outcome: TestCaseOutcome::Passed,
                duration_ms: Some(12),
            }])
        );
        let wire: Value = serde_json::from_str(&events[0].payload_json).unwrap();
        assert!(wire.get("ignored_secret").is_none());
        assert_eq!(wire["runtime"], "remote");
        assert_eq!(wire["capacity"]["scope"], "cluster");
        assert!(wire["capacity"].get("used_mem_mib").is_none());
        assert_eq!(wire["test_cases"][0]["outcome"], "passed");

        // Reject invalid enum values, negative non-exit_code integers, and unauthorized observers.
        for bad in [
            serde_json::json!({"payload": {"interval_kind": "bogus"}}),
            serde_json::json!({"payload": {"runtime": "cloud"}}),
            serde_json::json!({"payload": {"status": "running"}}),
            serde_json::json!({"payload": {"measured_mem_mib": -1}}),
            serde_json::json!({"observer": "agent", "payload": {"capacity": {"slots_total": 1}}}),
            serde_json::json!({"observer": "gate", "run_id": "run-7", "payload": {"test_cases": [{"suite": "s", "case_name": "c", "outcome": "passed"}]}}),
            serde_json::json!({"observer": "verifier", "run_id": "run-7", "payload": {"test_cases": [{"suite": "s", "case_name": "c", "outcome": "unknown"}]}}),
        ] {
            assert!(
                matches!(decode(event(bad.clone())), Err(EventError::Invalid(_))),
                "expected invalid payload rejection for {bad}"
            );
        }
    }

    #[test]
    fn job_observations_require_gate_points_and_exact_bounded_fields() {
        use serde_json::json;

        let runner = |name: &str| json!({"kind": "runner_result", "runner": name, "outcome": "failed", "duration_ms": 0});
        let point =
            |body: Value| event(json!({"kind": "point", "payload": {"job_observation": body}}));
        let valid = runner(&"a".repeat(64));
        assert!(decode(point(valid.clone())).is_ok());
        for (field, value) in [("observer", "test_runner"), ("kind", "start")] {
            let mut wrong = point(valid.clone());
            wrong[field] = json!(value);
            assert!(matches!(decode(wrong), Err(EventError::Invalid(_))));
        }
        for bad in [
            Value::Null,
            json!({"kind": "unknown"}),
            json!({"kind": "heavy_gate_admission", "wait_ms": -1, "outcome": "denied"}),
            json!({"kind": "heavy_gate_admission", "wait_ms": 0, "outcome": "passed"}),
            json!({"kind": "work_split", "managed_ms": 1, "idle_ms": 2}),
            json!({"kind": "work_split", "observed_ms": 1, "managed_ms": 1.5, "idle_ms": 0}),
            json!({"kind": "work_split", "observed_ms": 1, "managed_ms": 0, "idle_ms": 0, "logs": "raw"}),
            json!({"kind": "runner_result", "runner": "test", "outcome": "error", "duration_ms": 1}),
            json!({"kind": "runner_result", "runner": "test", "outcome": {"passed": null}, "duration_ms": 1}),
            runner(""),
            runner("bad/name"),
            runner(&"a".repeat(65)),
            runner("ghp_abcdefghijklmnop1234"),
        ] {
            assert!(
                matches!(decode(point(bad.clone())), Err(EventError::Invalid(_))),
                "{bad}"
            );
        }
    }

    #[test]
    fn rejects_unsupported_schema_bad_fields_and_oversized_batches() {
        assert_eq!(
            decode(event(serde_json::json!({"schema_version": 99}))),
            Err(EventError::UnsupportedSchema(99))
        );
        assert!(matches!(
            decode(event(serde_json::json!({"repo": "  "}))),
            Err(EventError::Invalid(_))
        ));
        assert!(matches!(
            decode(event(serde_json::json!({"interval_id": null}))),
            Err(EventError::Invalid(_))
        ));
        assert!(matches!(
            decode(event(serde_json::json!({"surprise": 1}))),
            Err(EventError::Invalid(_))
        ));
        assert!(matches!(
            decode(event(
                serde_json::json!({"payload": {"interval_kind": "nap"}})
            )),
            Err(EventError::Invalid(_))
        ));
        assert!(matches!(
            decode(event(
                serde_json::json!({"observer": "agent", "run_id": "r",
                "payload": {"test_cases": []}})
            )),
            Err(EventError::Invalid(_))
        ));
        assert!(matches!(decode_batch(b"{"), Err(EventError::Malformed(_))));
        let many: Vec<Value> = (0..=MAX_BATCH)
            .map(|_| event(serde_json::json!({})))
            .collect();
        assert!(matches!(
            decode_batch(Value::Array(many).to_string().as_bytes()),
            Err(EventError::TooLarge(_))
        ));
    }

    #[test]
    fn hash_ignores_key_order_and_event_id_is_stable_per_observer_source() {
        let a = decode(event(
            serde_json::json!({"payload": {"worker": "w", "slot": "s"}}),
        ))
        .unwrap();
        let b = decode(event(
            serde_json::json!({"payload": {"slot": "s", "worker": "w"}}),
        ))
        .unwrap();
        assert_eq!(a[0].payload_hash, b[0].payload_hash);
        assert_eq!(a[0].event_id, b[0].event_id);
        let c = decode(event(serde_json::json!({"payload": {"worker": "other"}}))).unwrap();
        assert_ne!(a[0].payload_hash, c[0].payload_hash);
        let d = decode(event(serde_json::json!({"observer": "verifier"}))).unwrap();
        assert_ne!(a[0].event_id, d[0].event_id);
    }

    #[test]
    fn repo_scoped_batches_cannot_report_capacity_or_reference_internal_ids() {
        let owner = ObserverScope::owner("k".into());
        let mut scoped = owner.clone();
        scoped.repo = Some("tee8z/order-up".into());
        for extra in [
            serde_json::json!({"interval_id": "gh-job"}),
            serde_json::json!({"parent_interval_id": "k8s-parent"}),
            serde_json::json!({"payload": {"claim_uid": "k8s-worker"}}),
            // A gate would fail decoding before the repository scope is checked.
            serde_json::json!({"observer": "verifier", "payload": {"capacity": {"slots_total": 1}}}),
        ] {
            let raw = serde_json::to_vec(&[event(extra)]).unwrap();
            assert!(matches!(
                decode_batch(&raw).unwrap().authorize(scoped.clone()),
                Err(EventError::Forbidden(_))
            ));
            decode_batch(&raw)
                .unwrap()
                .authorize(owner.clone())
                .unwrap();
        }
    }

    #[test]
    fn authorize_enforces_kitchen_repo_observer_and_run_scope() {
        let e = &decode(event(serde_json::json!({"run_id": "run-1"}))).unwrap()[0];
        let owner = ObserverScope::owner("k".to_owned());
        assert!(e.authorize(&owner).is_ok());
        assert!(e
            .authorize(&ObserverScope::owner("other".to_owned()))
            .is_err());
        let scoped = |repo: &str, observer, run: Option<&str>| ObserverScope {
            kitchen_id: "k".to_owned(),
            repo: Some(repo.to_owned()),
            observer: Some(observer),
            run_id: run.map(str::to_owned),
            attempt: None,
            capability: TokenCapability::Events,
        };
        assert!(e
            .authorize(&scoped("tee8z/order-up", Observer::Gate, Some("run-1")))
            .is_ok());
        assert!(e
            .authorize(&scoped("tee8z/other", Observer::Gate, None))
            .is_err());
        assert!(e
            .authorize(&scoped("tee8z/order-up", Observer::Verifier, None))
            .is_err());
        assert!(e
            .authorize(&scoped("tee8z/order-up", Observer::Gate, Some("run-2")))
            .is_err());
    }

    fn row(id: &str, parent: Option<&str>, start: i64, end: Option<i64>) -> IntervalRow {
        IntervalRow {
            interval_id: id.to_owned(),
            parent_interval_id: parent.map(str::to_owned),
            kitchen_id: "k".to_owned(),
            repo: "r".to_owned(),
            feature: None,
            workstream_id: None,
            contribution_id: None,
            run_id: None,
            attempt: None,
            kind: "run".to_owned(),
            runtime: "local".to_owned(),
            worker: None,
            claim_name: None,
            claim_uid: None,
            node_name: None,
            slot: None,
            agent: None,
            provider: None,
            model: None,
            role: None,
            stage: None,
            queue_reason: None,
            requested_cpu_millis: None,
            requested_mem_mib: None,
            measured_cpu_millis: None,
            measured_mem_mib: None,
            started_at_ns: start,
            finished_at_ns: end,
            last_observed_at_ns: end.unwrap_or(start + 5),
            end_reason: None,
            failure_category: None,
            status_rank: 0,
            state: IntervalState::Open,
        }
    }

    #[test]
    fn durations_union_wall_clock_and_count_leaves_only() {
        let rows = vec![
            row("p", None, 0, Some(600)),
            row("a", Some("p"), 0, Some(600)),
            row("b", Some("p"), 0, Some(600)),
            row("gap", None, 1_000, Some(1_100)),
            row("open", None, 1_050, None),
        ];
        let (wall, leaf) = durations(&rows);
        assert_eq!(wall, 600 + 100);
        assert_eq!(leaf, 600 + 600 + 100 + 5);
        assert_eq!(durations(&[]), (0, 0));
    }

    #[test]
    fn sha256_matches_nist_vectors() {
        assert_eq!(
            sha256_hex(b""),
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
        );
        assert_eq!(
            sha256_hex(b"abc"),
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
    }

    #[test]
    fn streaming_canonical_hash_matches_reference_json_across_payload_variants() {
        fn ref_sorted_json(value: &Value) -> String {
            match value {
                Value::Object(map) => {
                    let keys: BTreeSet<&String> = map.keys().collect();
                    let parts: Vec<String> = keys
                        .into_iter()
                        .map(|k| {
                            format!("{}:{}", Value::String(k.clone()), ref_sorted_json(&map[k]))
                        })
                        .collect();
                    format!("{{{}}}", parts.join(","))
                }
                Value::Array(items) => {
                    let parts: Vec<String> = items.iter().map(ref_sorted_json).collect();
                    format!("[{}]", parts.join(","))
                }
                other => other.to_string(),
            }
        }

        fn ref_hash_event(event: &ControllerEvent) -> (String, String) {
            let payload_val = serde_json::to_value(&event.payload).expect("serialize payload");
            let payload_json = ref_sorted_json(&payload_val);
            let identity = serde_json::json!({
                "schema_version": SCHEMA_VERSION,
                "observer": event.observer.as_str(),
                "kind": event.kind.as_str(),
                "source_event_id": event.source_event_id,
                "interval_id": event.interval_id,
                "parent_interval_id": event.parent_interval_id,
                "kitchen_id": event.kitchen_id,
                "repo": event.repo,
                "feature": event.feature,
                "workstream_id": event.workstream_id,
                "contribution_id": event.contribution_id,
                "run_id": event.run_id,
                "attempt": event.attempt,
                "candidate_sha": event.candidate_sha,
                "target_sha": event.target_sha,
                "pr_number": event.pr_number,
                "gate": event.gate,
                "source_time_ns": event.source_time_ns,
                "payload": payload_val,
            });
            (
                payload_json,
                sha256_hex(ref_sorted_json(&identity).as_bytes()),
            )
        }

        let payloads = [
            ControllerEventPayload::default(),
            ControllerEventPayload {
                agent: Some("agent-1".to_owned()),
                capacity: Some(CapacityPayload {
                    scope: "kitchen".to_owned(),
                    quota_cpu_millis: Some(4000),
                    quota_mem_mib: Some(8192),
                    used_cpu_millis: Some(1500),
                    used_mem_mib: Some(2048),
                    slots_total: Some(4),
                    slots_used: Some(2),
                }),
                claim_name: Some("worker-1".to_owned()),
                claim_uid: Some("uid-1".to_owned()),
                end_reason: Some("passed".to_owned()),
                exit_code: Some(-1),
                failure_category: Some("stage_failed".to_owned()),
                interval_kind: Some(IntervalKind::Verify),
                job_observation: Some(OwnedJobObservation::HeavyGateAdmission(
                    HeavyGateAdmissionPayload {
                        wait_ms: 42,
                        outcome: AdmissionOutcome::Admitted,
                    },
                )),
                lease_expires_at_ns: Some(9_000_000),
                measured_cpu_millis: Some(1200),
                measured_mem_mib: Some(512),
                message: Some("quote \" and slash \\ and newline\nunicode 🦀".to_owned()),
                model: Some("claude-sonnet".to_owned()),
                node_name: Some("node-a".to_owned()),
                provider: Some("anthropic".to_owned()),
                queue_reason: Some("capacity".to_owned()),
                requested_cpu_millis: Some(2000),
                requested_mem_mib: Some(1024),
                role: Some("verifier".to_owned()),
                runtime: Some(EventRuntime::Remote),
                slot: Some("slot-0".to_owned()),
                stage: Some("quick".to_owned()),
                status: Some(IntervalStatus::Active),
                test_cases: Some(vec![
                    TestCasePayload {
                        suite: "unit".to_owned(),
                        case_name: "case::a".to_owned(),
                        outcome: TestCaseOutcome::Passed,
                        duration_ms: Some(12),
                    },
                    TestCasePayload {
                        suite: "unit".to_owned(),
                        case_name: "case::b".to_owned(),
                        outcome: TestCaseOutcome::Flaky,
                        duration_ms: None,
                    },
                ]),
                worker: Some("worker-pod".to_owned()),
            },
            ControllerEventPayload {
                job_observation: Some(OwnedJobObservation::RunnerResult(RunnerResultPayload {
                    runner: "cargo-nextest".to_owned(),
                    outcome: RunnerOutcome::Failed,
                    duration_ms: 1234,
                })),
                status: Some(IntervalStatus::Queued),
                runtime: Some(EventRuntime::Local),
                ..Default::default()
            },
            ControllerEventPayload {
                job_observation: Some(OwnedJobObservation::WorkSplit(WorkSplitPayload {
                    observed_ms: 1000,
                    managed_ms: 800,
                    idle_ms: 200,
                })),
                ..Default::default()
            },
            ControllerEventPayload {
                job_observation: Some(OwnedJobObservation::TurnUsage(TurnUsagePayload {
                    session: uuid::Uuid::from_u128(1),
                    project: "test-project".into(),
                    role: "implement".into(),
                    turn_id: uuid::Uuid::from_u128(2),
                    initial: false,
                    input_tokens: Some(10),
                    output_tokens: Some(2),
                    total_tokens: Some(12),
                    cache_read_tokens: None,
                    cache_write_tokens: Some(0),
                    cost_microusd: None,
                })),
                ..Default::default()
            },
            ControllerEventPayload {
                job_observation: Some(OwnedJobObservation::ReportedAgent(ReportedAgentPayload {
                    session: uuid::Uuid::from_u128(1),
                    project: "test-project".into(),
                    adapter: "claude".into(),
                    model: "vendor/model-1[1m]".into(),
                })),
                ..Default::default()
            },
        ];

        for (idx, payload) in payloads.into_iter().enumerate() {
            let payload_json = payload.to_canonical_json();
            let mut event = ControllerEvent {
                event_id: format!("ev-{idx}"),
                observer: if idx % 2 == 0 {
                    Observer::Verifier
                } else {
                    Observer::Gate
                },
                kind: if idx == 0 {
                    EventKind::Point
                } else {
                    EventKind::End
                },
                source_event_id: format!("src-{idx}"),
                interval_id: (idx > 0).then(|| format!("int-{idx}")),
                parent_interval_id: (idx == 1).then(|| "parent-0".to_owned()),
                kitchen_id: "kitchen-1".to_owned(),
                repo: "owner/repo".to_owned(),
                feature: (idx == 1).then(|| "feat\"x".to_owned()),
                workstream_id: (idx == 1).then(|| "ws-1".to_owned()),
                contribution_id: (idx == 1).then(|| "contrib-1".to_owned()),
                run_id: (idx > 0).then(|| "run-1".to_owned()),
                attempt: (idx > 0).then_some(2),
                candidate_sha: (idx == 1).then(|| "deadbeef".to_owned()),
                target_sha: (idx == 1).then(|| "cafebabe".to_owned()),
                pr_number: (idx == 1).then_some(42),
                gate: (idx == 1).then(|| "quick".to_owned()),
                source_time_ns: 1_700_000_000 + idx as i64,
                payload,
                payload_json,
                payload_hash: String::new(),
            };
            event.payload_hash = hash_event(&event);
            let (expected_json, expected_hash) = ref_hash_event(&event);
            assert_eq!(
                event.payload_json, expected_json,
                "payload_json mismatch at {idx}"
            );
            assert_eq!(
                event.payload_hash, expected_hash,
                "payload_hash mismatch at {idx}"
            );
        }
    }

    #[test]
    fn redact_text_covers_nsec1_and_slack_xox_token_parity() {
        let nsec = format!("nsec1{}", "q".repeat(58));
        let xoxr = "xoxr-1234567890-abcdef123456";
        let xoxa = "xoxa-1234567890-abcdef123456";
        let xoxs = "xoxs-1234567890-abcdef123456";
        let mixed_oue = "Oue_AbCd12345678";
        let mixed_ghp = "Ghp_MixedCase1234";
        let aws_asia = "ASIAIOSFODNN7EXAMPLE";
        for secret in [
            nsec.as_str(),
            xoxr,
            xoxa,
            xoxs,
            mixed_oue,
            mixed_ghp,
            aws_asia,
        ] {
            assert!(is_secret_like(secret), "expected secret match for {secret}");
            let scrubbed = redact_text(&format!("controller saw {secret} in output"));
            assert!(
                !scrubbed.contains(secret),
                "redact_text failed to scrub {secret}: {scrubbed}"
            );
            assert!(scrubbed.contains(REDACTED));
        }
        // Exact-case prefixes (`ASIA`/`AKIA`/`eyJ`) must NOT match lowercase words.
        assert!(!is_secret_like("asia_region_identifier"));
    }
}
