//! Durable `ThreadDriveState` lifecycle model and deterministic Shadow Workstream
//! Expediter tripwires, state persistence, and persistent Paseo thread handoff.
//!
//! Zero-LLM spine:
//! - Classifies every workstream run into an explicit [`ThreadDriveState`]
//!   (`driving`, `waiting_external`, `needs_owner`, `done`, `parked`) so owner
//!   attention reflects only genuine `needs_owner` blockers.
//! - Evaluates deterministic stall/CI/review tripwires with per-fingerprint
//!   cooldowns and strict object-only, duplicate-key-rejecting JSON ledger
//!   decoding (fail-closed on corrupt stored state).
//! - Tracks the dedicated Paseo `"Order Up Expediter"` thread across controller restarts.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

use serde::de::{self, Deserializer, MapAccess, SeqAccess, Visitor};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Number, Value};
use sha2::{Digest, Sha256};
use time::OffsetDateTime;
use uuid::Uuid;

use crate::{OrderUpError, Result};

/// Settings key storing [`ExpediterState`] in `runs.sqlite3`.
pub const WORKSTREAM_EXPEDITER_SETTING_KEY: &str = "workstream_expediter";

/// Canonical invalidation payload persisted into `pr_ci_observations.checks`
/// when a refresh or same-second conflict fails closed.
pub const INVALID_CI_OBSERVATION_JSON: &str = r#"{"__invalid__":{"active_failure":"invalid"}}"#;

/// Canonical invalidation payload persisted into `pr_owner_feedback.reviews`
/// when a refresh or same-second conflict fails closed.
pub const INVALID_OWNER_FEEDBACK_JSON: &str = r#"{"invalid":true}"#;

/// Settings key tracking fail-closed PR observation taint when both persistence
/// and in-row invalidation fail during `watch_open_prs`.
pub const PR_WATCH_OBSERVATIONS_TAINTED_KEY: &str = "pr_watch_observations_tainted";

/// Parsed durable PR observation taint state (`settings["pr_watch_observations_tainted"]`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PrWatchTaintState {
    /// No PR observations are tainted.
    Clear,
    /// Only the listed `(run_id, attempt)` pairs have un-invalidated stale observations.
    Runs(BTreeSet<(String, i64)>),
    /// Legacy global marker, global watch failure, or unreadable/malformed setting:
    /// treat every `pr_open` run as tainted fail-closed.
    Global,
}

impl PrWatchTaintState {
    pub fn is_run_tainted(&self, run_id: &str, attempt: i64) -> bool {
        match self {
            Self::Clear => false,
            Self::Global => true,
            Self::Runs(runs) => runs
                .iter()
                .any(|(rid, att)| rid == run_id && *att == attempt),
        }
    }

    pub fn is_any_tainted(&self) -> bool {
        !matches!(self, Self::Clear)
    }
}

/// Strictly decodes `settings["pr_watch_observations_tainted"]` from raw JSON
/// text (rejecting duplicate keys recursively). Missing (`None`) or explicit
/// `{"tainted":false}` is [`PrWatchTaintState::Clear`]; explicit scoped
/// `{"tainted":true,"runs":[{"run_id":...,"attempt":...}, ...]}` decodes to
/// [`PrWatchTaintState::Runs`]; `{"tainted":true}` or any malformed/corrupt
/// payload fails closed to [`PrWatchTaintState::Global`].
pub fn parse_pr_watch_tainted_str(raw: Option<&str>) -> PrWatchTaintState {
    let Some(text) = raw else {
        return PrWatchTaintState::Clear;
    };
    let Ok(Value::Object(map)) = parse_json_no_duplicate_keys(text) else {
        return PrWatchTaintState::Global;
    };
    if map.len() == 1 && map.get("tainted") == Some(&Value::Bool(false)) {
        return PrWatchTaintState::Clear;
    }
    if map.len() == 2 && map.get("tainted") == Some(&Value::Bool(true)) {
        if let Some(Value::Array(items)) = map.get("runs") {
            let mut runs = BTreeSet::new();
            let mut all_valid = !items.is_empty();
            for item in items {
                let Some(obj) = item.as_object() else {
                    all_valid = false;
                    break;
                };
                if obj.len() != 2 {
                    all_valid = false;
                    break;
                }
                let run_id = obj.get("run_id").and_then(Value::as_str);
                let attempt = obj.get("attempt").and_then(Value::as_i64);
                match (run_id, attempt) {
                    (Some(rid), Some(att)) if !rid.is_empty() && rid.trim() == rid && att >= 1 => {
                        runs.insert((rid.to_owned(), att));
                    }
                    _ => {
                        all_valid = false;
                        break;
                    }
                }
            }
            if all_valid {
                return PrWatchTaintState::Runs(runs);
            }
        }
    }
    PrWatchTaintState::Global
}

/// Deterministically encodes a non-empty per-run PR observation taint set for
/// `settings["pr_watch_observations_tainted"]`.
pub fn encode_pr_watch_taint_runs(runs: &BTreeSet<(String, i64)>) -> Value {
    let entries: Vec<Value> = runs
        .iter()
        .map(|(run_id, attempt)| {
            let mut obj = Map::new();
            obj.insert("run_id".to_owned(), Value::String(run_id.clone()));
            obj.insert("attempt".to_owned(), Value::Number(Number::from(*attempt)));
            Value::Object(obj)
        })
        .collect();
    let mut root = Map::new();
    root.insert("tainted".to_owned(), Value::Bool(true));
    root.insert("runs".to_owned(), Value::Array(entries));
    Value::Object(root)
}

/// Fixed, sanitized diagnostic returned by HTTP/API and Health UI surfaces when
/// `settings["workstream_expediter"]` cannot be decoded strictly (never exposes
/// raw parser keys or malformed input fragments).
pub const CORRUPT_EXPEDITER_LEDGER_MESSAGE: &str =
    "Workstream Expediter ledger is unreadable or malformed; inspect server logs.";

/// Paseo `--label order-up.role=...` value for the dedicated Expediter thread.
/// Carrying `order-up.role` ensures `order-up-board` excludes the idle thread
/// from `attention_count` unless it errors or requests a permission.
pub const EXPEDITER_PASEO_ROLE: &str = "workstream-expediter";

/// Structured `attempt_events.source` value for bounded Expediter stall-inspection notes.
pub const EXPEDITER_STALL_INSPECT_SOURCE: &str = "controller";
/// Structured `attempt_events.kind` value for bounded Expediter stall-inspection notes.
pub const EXPEDITER_STALL_INSPECT_KIND: &str = "note";
/// Structured `attempt_events.tool_name` value for bounded Expediter stall-inspection notes.
pub const EXPEDITER_STALL_INSPECT_TOOL_NAME: &str = "expediter_stall_inspect";
/// Structured `attempt_events.status` value for bounded Expediter stall-inspection notes.
pub const EXPEDITER_STALL_INSPECT_STATUS: &str = "inspected";
/// Prefix for deterministic `attempt_events.source_event_id` values emitted by
/// bounded Expediter stall-inspection notes (`<prefix><64-hex>` = 91 ASCII chars,
/// strictly under `MAX_EVENT_SOURCE_ID_CHARS = 256` with zero truncation collisions).
pub const EXPEDITER_STALL_INSPECT_EVENT_PREFIX: &str = "expediter:stall-inspect:v1:";
/// Fixed factual prefix for bounded Expediter stall-inspection note summaries.
pub const EXPEDITER_STALL_INSPECT_SUMMARY_PREFIX: &str = "Expediter stall inspection:";
/// Strict upper bound (in UTF-8 characters) for a valid factual Expediter
/// stall-inspection note summary (far below `MAX_EVENT_SUMMARY_CHARS = 2048`).
pub const MAX_EXPEDITER_STALL_NOTE_CHARS: usize = 512;

const DEFAULT_SWEEP_INTERVAL_SECS: u64 = 300;
const MIN_SWEEP_INTERVAL_SECS: u64 = 60;
const MAX_SWEEP_INTERVAL_SECS: u64 = 3_600;

const DEFAULT_STALL_THRESHOLD_SECS: u64 = 1_800;
const MIN_STALL_THRESHOLD_SECS: u64 = 300;
const MAX_STALL_THRESHOLD_SECS: u64 = 86_400;

const DEFAULT_PR_CI_GRACE_SECS: u64 = 600;
const MIN_PR_CI_GRACE_SECS: u64 = 60;
const MAX_PR_CI_GRACE_SECS: u64 = 86_400;

const DEFAULT_PR_REVIEW_STALE_SECS: u64 = 14_400;
const MIN_PR_REVIEW_STALE_SECS: u64 = 600;
const MAX_PR_REVIEW_STALE_SECS: u64 = 7 * 86_400;

const DEFAULT_NEEDS_OWNER_BRIEF_SECS: u64 = 300;
const MIN_NEEDS_OWNER_BRIEF_SECS: u64 = 60;
const MAX_NEEDS_OWNER_BRIEF_SECS: u64 = 86_400;

const DEFAULT_PROPOSAL_COOLDOWN_SECS: u64 = 3_600;
const MIN_PROPOSAL_COOLDOWN_SECS: u64 = 300;
const MAX_PROPOSAL_COOLDOWN_SECS: u64 = 86_400;

const DEFAULT_MAX_PROPOSALS_PER_PASS: usize = 20;
const MIN_MAX_PROPOSALS_PER_PASS: usize = 1;
const MAX_MAX_PROPOSALS_PER_PASS: usize = 100;

const DEFAULT_THREAD_MAX_TURNS: u32 = 40;
const MIN_THREAD_MAX_TURNS: u32 = 5;
const MAX_THREAD_MAX_TURNS: u32 = 200;

const DEFAULT_THREAD_MAX_AGE_SECS: u64 = 7 * 86_400;
const MIN_THREAD_MAX_AGE_SECS: u64 = 3_600;
const MAX_THREAD_MAX_AGE_SECS: u64 = 30 * 86_400;

const MAX_RECENT_PROPOSALS: usize = 100;
/// Maximum persisted active-mode action outcome records retained in
/// `settings["workstream_expediter"].recent_actions`.
pub const MAX_RECENT_ACTIONS: usize = 30;
pub const MAX_COOLDOWN_ENTRIES: usize = 500;
const MAX_TRACKED_RUNS: usize = 500;

/// Minimum freshness window (seconds) for aggregate `/api/v1/summary` Expediter
/// counts; the effective window is `max(2 * sweep_interval_secs, 600)`.
pub const MIN_EXPEDITER_SUMMARY_FRESHNESS_SECS: i64 = 600;

fn default_true() -> bool {
    true
}
fn default_sweep_interval_secs() -> u64 {
    DEFAULT_SWEEP_INTERVAL_SECS
}
fn default_stall_threshold_secs() -> u64 {
    DEFAULT_STALL_THRESHOLD_SECS
}
fn default_pr_ci_grace_secs() -> u64 {
    DEFAULT_PR_CI_GRACE_SECS
}
fn default_pr_review_stale_secs() -> u64 {
    DEFAULT_PR_REVIEW_STALE_SECS
}
fn default_needs_owner_brief_secs() -> u64 {
    DEFAULT_NEEDS_OWNER_BRIEF_SECS
}
fn default_proposal_cooldown_secs() -> u64 {
    DEFAULT_PROPOSAL_COOLDOWN_SECS
}
fn default_max_proposals_per_pass() -> usize {
    DEFAULT_MAX_PROPOSALS_PER_PASS
}
fn default_thread_max_turns() -> u32 {
    DEFAULT_THREAD_MAX_TURNS
}
fn default_thread_max_age_secs() -> u64 {
    DEFAULT_THREAD_MAX_AGE_SECS
}

/// Strict JSON value deserializer that rejects duplicate object keys recursively
/// at every depth so a malformed persisted setting cannot silently collapse keys.
struct UniqueKeysValue(Value);

impl<'de> Deserialize<'de> for UniqueKeysValue {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        struct UniqueVisitor;

        impl<'de> Visitor<'de> for UniqueVisitor {
            type Value = UniqueKeysValue;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a valid JSON value without duplicate object keys")
            }

            fn visit_bool<E>(self, v: bool) -> std::result::Result<Self::Value, E> {
                Ok(UniqueKeysValue(Value::Bool(v)))
            }

            fn visit_i64<E>(self, v: i64) -> std::result::Result<Self::Value, E> {
                Ok(UniqueKeysValue(Value::Number(Number::from(v))))
            }

            fn visit_u64<E>(self, v: u64) -> std::result::Result<Self::Value, E> {
                Ok(UniqueKeysValue(Value::Number(Number::from(v))))
            }

            fn visit_f64<E>(self, v: f64) -> std::result::Result<Self::Value, E>
            where
                E: de::Error,
            {
                let num = Number::from_f64(v).ok_or_else(|| E::custom("non-finite JSON number"))?;
                Ok(UniqueKeysValue(Value::Number(num)))
            }

            fn visit_str<E>(self, v: &str) -> std::result::Result<Self::Value, E> {
                Ok(UniqueKeysValue(Value::String(v.to_owned())))
            }

            fn visit_string<E>(self, v: String) -> std::result::Result<Self::Value, E> {
                Ok(UniqueKeysValue(Value::String(v)))
            }

            fn visit_none<E>(self) -> std::result::Result<Self::Value, E> {
                Ok(UniqueKeysValue(Value::Null))
            }

            fn visit_unit<E>(self) -> std::result::Result<Self::Value, E> {
                Ok(UniqueKeysValue(Value::Null))
            }

            fn visit_seq<A>(self, mut seq: A) -> std::result::Result<Self::Value, A::Error>
            where
                A: SeqAccess<'de>,
            {
                let mut out = Vec::new();
                while let Some(item) = seq.next_element::<UniqueKeysValue>()? {
                    out.push(item.0);
                }
                Ok(UniqueKeysValue(Value::Array(out)))
            }

            fn visit_map<A>(self, mut map: A) -> std::result::Result<Self::Value, A::Error>
            where
                A: MapAccess<'de>,
            {
                let mut out = Map::new();
                while let Some((key, val)) = map.next_entry::<String, UniqueKeysValue>()? {
                    if out.contains_key(&key) {
                        return Err(de::Error::custom(format!(
                            "duplicate JSON object key `{key}`"
                        )));
                    }
                    out.insert(key, val.0);
                }
                Ok(UniqueKeysValue(Value::Object(out)))
            }
        }

        deserializer.deserialize_any(UniqueVisitor)
    }
}

/// Parses raw JSON text while rejecting duplicate object keys at any nesting depth.
pub fn parse_json_no_duplicate_keys(raw: &str) -> Result<Value> {
    serde_json::from_str::<UniqueKeysValue>(raw)
        .map(|u| u.0)
        .map_err(|e| OrderUpError::InvalidData(format!("strict JSON decode: {e}")))
}

/// Explicit lifecycle state of an Order Up workstream run.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ThreadDriveState {
    Driving,
    WaitingExternal,
    NeedsOwner,
    Done,
    Parked,
}

impl ThreadDriveState {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Driving => "driving",
            Self::WaitingExternal => "waiting_external",
            Self::NeedsOwner => "needs_owner",
            Self::Done => "done",
            Self::Parked => "parked",
        }
    }
}

/// Aggregate counts of observed runs by [`ThreadDriveState`].
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DriveStateCounts {
    pub driving: u32,
    pub waiting_external: u32,
    pub needs_owner: u32,
    pub done: u32,
    pub parked: u32,
}

impl DriveStateCounts {
    pub fn inc(&mut self, state: ThreadDriveState) {
        match state {
            ThreadDriveState::Driving => self.driving = self.driving.saturating_add(1),
            ThreadDriveState::WaitingExternal => {
                self.waiting_external = self.waiting_external.saturating_add(1);
            }
            ThreadDriveState::NeedsOwner => self.needs_owner = self.needs_owner.saturating_add(1),
            ThreadDriveState::Done => self.done = self.done.saturating_add(1),
            ThreadDriveState::Parked => self.parked = self.parked.saturating_add(1),
        }
    }
}

/// Aggregate-only drive-state counts serialized on `GET /api/v1/summary`.
///
/// Uses strict camelCase keys matching `SummaryResponse` and Ghost Kitchen's
/// `parseOrderUpExpediterSummary` contract (never emits dual snake/camel aliases).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ExpediterSummaryDriveCounts {
    pub driving: u32,
    pub waiting_external: u32,
    pub needs_owner: u32,
    pub done: u32,
    pub parked: u32,
}

impl From<&DriveStateCounts> for ExpediterSummaryDriveCounts {
    fn from(counts: &DriveStateCounts) -> Self {
        Self {
            driving: counts.driving,
            waiting_external: counts.waiting_external,
            needs_owner: counts.needs_owner,
            done: counts.done,
            parked: counts.parked,
        }
    }
}

/// Strictly aggregate-only Order Up Expediter telemetry for `GET /api/v1/summary`.
///
/// Deliberately omits all per-run, per-PR, per-target, proposal-reason,
/// thread-ID, cooldown, and parser-diagnostic fields.
///
/// Wire semantics:
/// - `pendingProposalsCount` reports the bounded shadow proposal history count
///   (`recent_proposals.len()`, capped at `MAX_RECENT_PROPOSALS`) matching Health
///   for [`ExpediterMode::Shadow`] only (retained across empty sweeps; not a
///   queue of outstanding actions and never extrapolated to non-shadow modes).
/// - When corrupt, disabled (`off`), uninitialized (`last_sweep_at == None`),
///   stale, or carrying a future/non-positive timestamp, `driveCounts` is `None`
///   (`null` on the wire) and `pendingProposalsCount` is `0`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ExpediterSummary {
    pub mode: ExpediterMode,
    pub corrupt: bool,
    pub drive_counts: Option<ExpediterSummaryDriveCounts>,
    pub pending_proposals_count: usize,
}

impl ExpediterSummary {
    /// Fixed fail-closed summary emitted when `settings["workstream_expediter"]`
    /// is present in SQLite but fails strict decoding (duplicate keys, invalid
    /// schema, unsafe identity metadata, etc.).
    pub fn corrupt() -> Self {
        Self {
            mode: ExpediterMode::Shadow,
            corrupt: true,
            drive_counts: None,
            pending_proposals_count: 0,
        }
    }

    /// Summary emitted when the Expediter is disabled (`off`) via live
    /// controller configuration or persisted ledger mode.
    pub fn off() -> Self {
        Self {
            mode: ExpediterMode::Off,
            corrupt: false,
            drive_counts: None,
            pending_proposals_count: 0,
        }
    }

    /// Projects a validated [`ExpediterState`] into strictly aggregate-only
    /// telemetry for `GET /api/v1/summary`.
    pub fn from_state(state: &ExpediterState, now_unix: i64) -> Self {
        match state.config.mode {
            ExpediterMode::Off => Self::off(),
            mode @ (ExpediterMode::Shadow | ExpediterMode::Active) => {
                let freshness_window =
                    i64::try_from(state.config.sweep_interval_secs.saturating_mul(2))
                        .unwrap_or(i64::MAX)
                        .max(MIN_EXPEDITER_SUMMARY_FRESHNESS_SECS);
                let is_fresh = state.last_sweep_at.is_some_and(|sweep_at| {
                    sweep_at > 0
                        && now_unix
                            .checked_sub(sweep_at)
                            .is_some_and(|age| (0..=freshness_window).contains(&age))
                });
                if !is_fresh {
                    return Self {
                        mode,
                        corrupt: false,
                        drive_counts: None,
                        pending_proposals_count: 0,
                    };
                }
                let pending_proposals_count = if mode == ExpediterMode::Shadow {
                    state
                        .recent_proposals
                        .iter()
                        .filter(|prop| prop.proposed_at > 0 && prop.proposed_at <= now_unix)
                        .count()
                        .min(MAX_RECENT_PROPOSALS)
                } else {
                    0
                };
                Self {
                    mode,
                    corrupt: false,
                    drive_counts: Some(ExpediterSummaryDriveCounts::from(&state.drive_counts)),
                    pending_proposals_count,
                }
            }
        }
    }
}

/// Operating mode for the Workstream Expediter.
///
/// Defaults to [`Self::Shadow`]: observes and logs proposed actions plus
/// updates the dedicated Paseo Expediter thread without mutating runs or PRs.
/// [`Self::Active`] is strictly opt-in and executes only supported bounded
/// actions (`EnqueueReviseForCi`) with fail-closed authority revalidation.
/// [`Self::Off`] is an immediate kill switch suppressing all sweeps and actions.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExpediterMode {
    #[default]
    Shadow,
    Active,
    Off,
}

impl ExpediterMode {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Shadow => "shadow",
            Self::Active => "active",
            Self::Off => "off",
        }
    }
}

/// Configuration for the controller Workstream Expediter.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExpediterConfig {
    #[serde(default)]
    pub mode: ExpediterMode,
    #[serde(default = "default_sweep_interval_secs")]
    pub sweep_interval_secs: u64,
    #[serde(default = "default_stall_threshold_secs")]
    pub stall_threshold_secs: u64,
    #[serde(default = "default_pr_ci_grace_secs")]
    pub pr_ci_grace_secs: u64,
    #[serde(default = "default_pr_review_stale_secs")]
    pub pr_review_stale_secs: u64,
    #[serde(default = "default_needs_owner_brief_secs")]
    pub needs_owner_brief_secs: u64,
    #[serde(default = "default_proposal_cooldown_secs")]
    pub proposal_cooldown_secs: u64,
    #[serde(default = "default_max_proposals_per_pass")]
    pub max_proposals_per_pass: usize,
    /// Manage one dedicated Paseo `"Order Up Expediter"` thread
    /// that receives concise shadow digests and can be queried interactively.
    #[serde(default = "default_true")]
    pub paseo_thread_enabled: bool,
    /// Legacy turn threshold retained for configuration and ledger compatibility.
    #[serde(default = "default_thread_max_turns")]
    pub thread_max_turns: u32,
    /// Legacy age threshold retained for configuration and ledger compatibility.
    #[serde(default = "default_thread_max_age_secs")]
    pub thread_max_age_secs: u64,
}

impl Default for ExpediterConfig {
    fn default() -> Self {
        Self {
            mode: ExpediterMode::Shadow,
            sweep_interval_secs: DEFAULT_SWEEP_INTERVAL_SECS,
            stall_threshold_secs: DEFAULT_STALL_THRESHOLD_SECS,
            pr_ci_grace_secs: DEFAULT_PR_CI_GRACE_SECS,
            pr_review_stale_secs: DEFAULT_PR_REVIEW_STALE_SECS,
            needs_owner_brief_secs: DEFAULT_NEEDS_OWNER_BRIEF_SECS,
            proposal_cooldown_secs: DEFAULT_PROPOSAL_COOLDOWN_SECS,
            max_proposals_per_pass: DEFAULT_MAX_PROPOSALS_PER_PASS,
            paseo_thread_enabled: true,
            thread_max_turns: DEFAULT_THREAD_MAX_TURNS,
            thread_max_age_secs: DEFAULT_THREAD_MAX_AGE_SECS,
        }
    }
}

impl ExpediterConfig {
    pub fn validate(&self) -> Result<()> {
        if !(MIN_SWEEP_INTERVAL_SECS..=MAX_SWEEP_INTERVAL_SECS).contains(&self.sweep_interval_secs)
        {
            return Err(OrderUpError::Config(format!(
                "expediter.sweep_interval_secs must be between {MIN_SWEEP_INTERVAL_SECS} and {MAX_SWEEP_INTERVAL_SECS}"
            )));
        }
        if !(MIN_STALL_THRESHOLD_SECS..=MAX_STALL_THRESHOLD_SECS)
            .contains(&self.stall_threshold_secs)
        {
            return Err(OrderUpError::Config(format!(
                "expediter.stall_threshold_secs must be between {MIN_STALL_THRESHOLD_SECS} and {MAX_STALL_THRESHOLD_SECS}"
            )));
        }
        if !(MIN_PR_CI_GRACE_SECS..=MAX_PR_CI_GRACE_SECS).contains(&self.pr_ci_grace_secs) {
            return Err(OrderUpError::Config(format!(
                "expediter.pr_ci_grace_secs must be between {MIN_PR_CI_GRACE_SECS} and {MAX_PR_CI_GRACE_SECS}"
            )));
        }
        if !(MIN_PR_REVIEW_STALE_SECS..=MAX_PR_REVIEW_STALE_SECS)
            .contains(&self.pr_review_stale_secs)
        {
            return Err(OrderUpError::Config(format!(
                "expediter.pr_review_stale_secs must be between {MIN_PR_REVIEW_STALE_SECS} and {MAX_PR_REVIEW_STALE_SECS}"
            )));
        }
        if !(MIN_NEEDS_OWNER_BRIEF_SECS..=MAX_NEEDS_OWNER_BRIEF_SECS)
            .contains(&self.needs_owner_brief_secs)
        {
            return Err(OrderUpError::Config(format!(
                "expediter.needs_owner_brief_secs must be between {MIN_NEEDS_OWNER_BRIEF_SECS} and {MAX_NEEDS_OWNER_BRIEF_SECS}"
            )));
        }
        if !(MIN_PROPOSAL_COOLDOWN_SECS..=MAX_PROPOSAL_COOLDOWN_SECS)
            .contains(&self.proposal_cooldown_secs)
        {
            return Err(OrderUpError::Config(format!(
                "expediter.proposal_cooldown_secs must be between {MIN_PROPOSAL_COOLDOWN_SECS} and {MAX_PROPOSAL_COOLDOWN_SECS}"
            )));
        }
        if !(MIN_MAX_PROPOSALS_PER_PASS..=MAX_MAX_PROPOSALS_PER_PASS)
            .contains(&self.max_proposals_per_pass)
        {
            return Err(OrderUpError::Config(format!(
                "expediter.max_proposals_per_pass must be between {MIN_MAX_PROPOSALS_PER_PASS} and {MAX_MAX_PROPOSALS_PER_PASS}"
            )));
        }
        if !(MIN_THREAD_MAX_TURNS..=MAX_THREAD_MAX_TURNS).contains(&self.thread_max_turns) {
            return Err(OrderUpError::Config(format!(
                "expediter.thread_max_turns must be between {MIN_THREAD_MAX_TURNS} and {MAX_THREAD_MAX_TURNS}"
            )));
        }
        if !(MIN_THREAD_MAX_AGE_SECS..=MAX_THREAD_MAX_AGE_SECS).contains(&self.thread_max_age_secs)
        {
            return Err(OrderUpError::Config(format!(
                "expediter.thread_max_age_secs must be between {MIN_THREAD_MAX_AGE_SECS} and {MAX_THREAD_MAX_AGE_SECS}"
            )));
        }
        Ok(())
    }
}

/// Allowlisted proposed action recorded by the Shadow Expediter.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExpediterActionKind {
    NudgeOrInspect,
    EnqueueReviseForCi,
    NudgeOwnerOrAutoLand,
    EmitActionBrief,
}

impl ExpediterActionKind {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::NudgeOrInspect => "nudge_or_inspect",
            Self::EnqueueReviseForCi => "enqueue_revise_for_ci",
            Self::NudgeOwnerOrAutoLand => "nudge_owner_or_auto_land",
            Self::EmitActionBrief => "emit_action_brief",
        }
    }
}

/// Exact structured CI-revision authorization bound to an accepted Active
/// Expediter proposal (`attempt`, canonical PR URL, full 40-hex head SHA,
/// exact sorted unique 64-hex failing check identities, and canonical batch key).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ActiveCiAuthorization {
    pub attempt: i64,
    pub normalized_pr_url: String,
    pub tracked_head: String,
    pub batch_key: String,
    pub failing_identities: Vec<String>,
}

impl ActiveCiAuthorization {
    /// Compute the canonical Active proposal fingerprint bound to this exact
    /// authorization and `run_id`.
    pub fn expected_fingerprint(&self, run_id: &str) -> String {
        let anchor = format!(
            "active:attempt:{}:ci:{}:{}",
            self.attempt, self.tracked_head, self.batch_key
        );
        proposal_fingerprint(
            ExpediterActionKind::EnqueueReviseForCi,
            run_id,
            "pr_open",
            &anchor,
        )
    }

    /// Strictly validates every bound identity field and batch-key derivation.
    pub fn validate(&self) -> Result<()> {
        if self.attempt < 1 {
            return Err(OrderUpError::InvalidData(
                "active CI authorization requires attempt >= 1".to_owned(),
            ));
        }
        let Some(pr_ref) = crate::forge::PrRef::parse_github_pr(&self.normalized_pr_url) else {
            return Err(OrderUpError::InvalidData(
                "active CI authorization requires canonical GitHub normalized_pr_url".to_owned(),
            ));
        };
        if self.normalized_pr_url != pr_ref.canonical_url() {
            return Err(OrderUpError::InvalidData(
                "active CI authorization normalized_pr_url must be canonical".to_owned(),
            ));
        }
        if !crate::is_valid_git_sha1(&self.tracked_head) {
            return Err(OrderUpError::InvalidData(
                "active CI authorization requires valid 40-hex tracked_head".to_owned(),
            ));
        }
        if self.failing_identities.is_empty() {
            return Err(OrderUpError::InvalidData(
                "active CI authorization requires non-empty failing_identities".to_owned(),
            ));
        }
        let mut prev: Option<&str> = None;
        for hash in &self.failing_identities {
            if !is_valid_sha256_hex(hash) {
                return Err(OrderUpError::InvalidData(
                    "active CI authorization contains invalid 64-hex failing identity".to_owned(),
                ));
            }
            if let Some(p) = prev {
                if hash.as_str() <= p {
                    return Err(OrderUpError::InvalidData(
                        "active CI authorization failing_identities must be strictly sorted unique"
                            .to_owned(),
                    ));
                }
            }
            prev = Some(hash.as_str());
        }
        let expected_batch = ci_revise_batch_key(
            &self.normalized_pr_url,
            &self.tracked_head,
            &self.failing_identities,
        );
        if self.batch_key != expected_batch {
            return Err(OrderUpError::InvalidData(
                "active CI authorization batch_key does not match canonical derivation".to_owned(),
            ));
        }
        Ok(())
    }
}

/// Durable single-use Active sweep authorization persisted inside
/// `settings["workstream_expediter"].pending_active_proposals` and verified
/// atomically inside `admit_auto_revise_run` before any mutation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PendingActiveCiAuthorization {
    pub sweep_seq: u64,
    pub fingerprint: String,
    pub run_id: String,
    pub target_id: String,
    pub ci_authorization: ActiveCiAuthorization,
}

impl PendingActiveCiAuthorization {
    pub fn validate(&self, current_sweep_seq: u64) -> Result<()> {
        if self.sweep_seq == 0 || self.sweep_seq != current_sweep_seq {
            return Err(OrderUpError::InvalidData(
                "pending active CI authorization sweep_seq must match current sweep_seq".to_owned(),
            ));
        }
        validate_safe_identity("pending_active_proposals.fingerprint", &self.fingerprint)?;
        validate_safe_identity("pending_active_proposals.run_id", &self.run_id)?;
        validate_safe_identity("pending_active_proposals.target_id", &self.target_id)?;
        self.ci_authorization.validate()?;
        if self.ci_authorization.expected_fingerprint(&self.run_id) != self.fingerprint {
            return Err(OrderUpError::InvalidData(
                "pending active CI authorization fingerprint mismatch".to_owned(),
            ));
        }
        Ok(())
    }
}

/// Outcome of one opt-in [`ExpediterMode::Active`] dispatch attempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExpediterActionOutcome {
    Executed,
    Deferred,
    Failed,
}

impl ExpediterActionOutcome {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Executed => "executed",
            Self::Deferred => "deferred",
            Self::Failed => "failed",
        }
    }
}

/// Durable audit record persisted in `settings["workstream_expediter"].recent_actions`
/// for one opt-in [`ExpediterMode::Active`] action attempt.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExpediterActionRecord {
    pub fingerprint: String,
    pub run_id: String,
    pub identifier: String,
    pub target_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pr_url: Option<String>,
    pub action: ExpediterActionKind,
    pub outcome: ExpediterActionOutcome,
    pub detail: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub spawned_run_id: Option<String>,
    pub recorded_at: i64,
}

impl ExpediterActionRecord {
    /// Scrub secrets and strip URL userinfo from all display fields.
    pub fn sanitize_display_fields(&mut self) {
        self.identifier = sanitize_pr_url(&self.identifier);
        self.target_id = sanitize_pr_url(&self.target_id);
        self.pr_url = self.pr_url.as_deref().map(sanitize_pr_url);
        self.detail = sanitize_pr_url(&self.detail);
    }

    /// Shared strict validation enforced identically across write-token
    /// construction and persisted ledger restoration.
    pub fn validate(&self) -> Result<()> {
        validate_safe_identity("recent_actions.fingerprint", &self.fingerprint)?;
        validate_safe_identity("recent_actions.run_id", &self.run_id)?;
        if let Some(ref spawned) = self.spawned_run_id {
            if self.outcome != ExpediterActionOutcome::Executed {
                return Err(OrderUpError::InvalidData(
                    "expediter `recent_actions.spawned_run_id` is only valid for `executed` outcomes"
                        .to_owned(),
                ));
            }
            validate_safe_identity("recent_actions.spawned_run_id", spawned)?;
        } else if self.outcome == ExpediterActionOutcome::Executed
            && self.action == ExpediterActionKind::EnqueueReviseForCi
        {
            return Err(OrderUpError::InvalidData(
                "expediter `enqueue_revise_for_ci` executed outcome requires `spawned_run_id`"
                    .to_owned(),
            ));
        }
        if self.identifier.trim().is_empty()
            || self.target_id.trim().is_empty()
            || self.detail.trim().is_empty()
            || self.recorded_at <= 0
        {
            return Err(OrderUpError::InvalidData(
                "expediter action record contains empty or invalid required fields".to_owned(),
            ));
        }
        Ok(())
    }
}

/// Lossless lowercase SHA-256 identity hash of one raw required CI check name
/// (computed on exact raw bytes without trimming so names such as `"build"` and
/// `"build "` or >150-char names never collide).
pub fn ci_check_identity(raw_name: &str) -> String {
    let mut h = Sha256::new();
    h.update(b"order-up:ci-check-name:v1\0");
    h.update((raw_name.len() as u64).to_be_bytes());
    h.update(raw_name.as_bytes());
    hex::encode(h.finalize())
}

/// Validates that `raw` is a canonical 64-character lowercase hexadecimal SHA-256 digest.
pub fn is_valid_sha256_hex(raw: &str) -> bool {
    raw.len() == 64
        && raw
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

/// Deterministic SHA-256 batch key identifying one exact failing-CI check set on
/// one exact PR head commit for `EnqueueReviseForCi` deduplication across
/// concurrent sweeps and controller restarts.
///
/// Uses explicit length-prefixed framing so sets like `["build,test"]` and
/// `["build", "test"]` never collide.
pub fn ci_revise_batch_key(
    normalized_pr_url: &str,
    tracked_head: &str,
    failed_identities: &[String],
) -> String {
    let unique: BTreeSet<&str> = failed_identities
        .iter()
        .map(String::as_str)
        .filter(|s| !s.is_empty())
        .collect();
    let mut h = Sha256::new();
    h.update(b"order-up:expediter-ci-revise:v2\0");
    h.update((normalized_pr_url.len() as u64).to_be_bytes());
    h.update(normalized_pr_url.as_bytes());
    let lower_head = tracked_head.to_ascii_lowercase();
    h.update((lower_head.len() as u64).to_be_bytes());
    h.update(lower_head.as_bytes());
    h.update((unique.len() as u64).to_be_bytes());
    for item in unique {
        h.update((item.len() as u64).to_be_bytes());
        h.update(item.as_bytes());
    }
    hex::encode(h.finalize())
}

/// Validate an opaque identity or deduplication key (`run_id`, proposal
/// `fingerprint`, `cooldowns` key) at read and write boundaries without mutating it.
///
/// Rejects empty, whitespace-padded, non-token, or credential-bearing values
/// (including Order Up's own `oue_` ingest tokens and common forge/API/JWT
/// prefixes) so unsafe metadata fails closed instead of leaking or silently
/// altering dedup keys.
pub fn validate_safe_identity(label: &str, value: &str) -> Result<()> {
    let lower = value.to_ascii_lowercase();
    let has_known_prefix = crate::land_queue::CREDENTIAL_PREFIXES_CI
        .iter()
        .any(|prefix| lower.contains(prefix))
        || crate::land_queue::CREDENTIAL_PREFIXES_EXACT
            .iter()
            .any(|prefix| value.contains(prefix));

    if value.is_empty()
        || value != value.trim()
        || !value
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.'))
        || has_known_prefix
        || crate::land_queue::scrub_secrets(value) != value
    {
        return Err(OrderUpError::InvalidData(format!(
            "expediter `{label}` contains invalid or unsafe identity metadata"
        )));
    }
    Ok(())
}

/// Maximum display length (in chars) for bounded single-line owner-brief excerpts.
const MAX_OWNER_BRIEF_EXCERPT_CHARS: usize = 200;

/// Collapse control characters and whitespace/newlines to single spaces, scrub
/// secrets & URL userinfo, and clip cleanly to a bounded single-line excerpt for
/// owner briefs.
pub fn sanitize_owner_brief_excerpt(raw: &str) -> Option<String> {
    let cleaned: String = raw
        .chars()
        .map(|c| if c.is_control() { ' ' } else { c })
        .collect();
    let single_line = cleaned.split_whitespace().collect::<Vec<_>>().join(" ");
    if single_line.is_empty() {
        return None;
    }
    let scrubbed = sanitize_pr_url(&single_line);
    let trimmed = scrubbed.trim();
    if trimmed.is_empty() {
        return None;
    }
    let mut chars = trimmed.chars();
    let clipped: String = chars.by_ref().take(MAX_OWNER_BRIEF_EXCERPT_CHARS).collect();
    if chars.next().is_some() {
        Some(format!("{}...", clipped.trim_end()))
    } else {
        Some(clipped)
    }
}

/// Returns `true` when a run summary explicitly records an unknown write,
/// sandbox-create, push, or review-pickup outcome that must be preserved for
/// reconciliation without worker reply, nudge, or replay.
pub fn is_unknown_write_outcome_summary(summary: &str) -> bool {
    let lower = summary.to_ascii_lowercase();
    lower.contains("write outcome unknown")
        || lower.contains("unknown write outcome")
        || lower.contains("unknown-write outcome")
        || lower.contains("outcome unknown")
        || lower.contains("outcome_unknown")
        || lower.contains("writeoutcomeunknown")
        || summary.starts_with(crate::model::REVIEW_INTERRUPTED)
        || summary.starts_with("Invalid structured review: unknown field `agentId`")
}

/// One verified pending worker question matched strictly to the run's current
/// attempt, assigned worker agent ID, and question ID.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ActionablePendingQuestion {
    pub attempt: i64,
    pub question_id: String,
    pub worker_agent_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prompt_excerpt: Option<String>,
}

impl ActionablePendingQuestion {
    pub fn validate(&self) -> Result<()> {
        if self.attempt < 1 {
            return Err(OrderUpError::InvalidData(
                "expediter pending question requires attempt >= 1".to_owned(),
            ));
        }
        validate_safe_identity("owner_brief.question_id", &self.question_id)?;
        validate_safe_identity("owner_brief.worker_agent_id", &self.worker_agent_id)?;
        Ok(())
    }

    pub fn sanitize_display_fields(&mut self) {
        self.prompt_excerpt = self
            .prompt_excerpt
            .as_deref()
            .and_then(sanitize_owner_brief_excerpt);
    }
}

/// Explicit worker-question evidence state for a run snapshot.
///
/// Makes inferring a pending worker question from `stage = "needs_you"` or an
/// assigned agent alone unrepresentable: only [`Self::Actionable`] may offer an
/// owner reply, and [`Self::None`] is strictly distinct from [`Self::Unavailable`].
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum PendingQuestionEvidence {
    /// Explicitly verified from storage: no pending worker question exists for
    /// this run's current attempt (including answered, superseded, cancelled,
    /// or stale-attempt questions).
    #[default]
    None,
    /// Question evidence is absent by schema or unreadable (e.g., legacy replica,
    /// missing table/columns, malformed textual status, corrupt row, or unavailable
    /// thread detail).
    Unavailable,
    /// A pending question row exists for this run/attempt but cannot be matched
    /// safely to one unique `(attempt, worker_agent_id, question_id)`, or is
    /// suppressed pending reconciliation of an unknown write outcome.
    MismatchedOrAmbiguous { reason: String },
    /// One unique pending worker question matched to `(attempt, worker_agent_id, question_id)`.
    Actionable(ActionablePendingQuestion),
}

impl PendingQuestionEvidence {
    pub fn validate(&self) -> Result<()> {
        match self {
            Self::None | Self::Unavailable => Ok(()),
            Self::MismatchedOrAmbiguous { reason } => {
                if reason.trim().is_empty() {
                    return Err(OrderUpError::InvalidData(
                        "expediter mismatched question evidence requires non-empty reason"
                            .to_owned(),
                    ));
                }
                Ok(())
            }
            Self::Actionable(q) => q.validate(),
        }
    }

    pub fn sanitize_display_fields(&mut self) {
        match self {
            Self::None | Self::Unavailable => {}
            Self::MismatchedOrAmbiguous { reason } => {
                *reason = sanitize_owner_brief_excerpt(reason)
                    .unwrap_or_else(|| "unmatched pending question".to_owned());
            }
            Self::Actionable(q) => q.sanitize_display_fields(),
        }
    }

    fn tag_str(&self) -> &'static str {
        match self {
            Self::None => "none",
            Self::Unavailable => "unavailable",
            Self::MismatchedOrAmbiguous { .. } => "mismatched",
            Self::Actionable(_) => "actionable",
        }
    }
}

/// Independent review finding evidenced on the current run attempt from `rounds`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReviewFindingEvidence {
    pub verdict: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub summary: Option<String>,
}

/// Evidenced blocker category for a [`ThreadDriveState::NeedsOwner`] run.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum OwnerBriefKind {
    /// Verified pending worker question matched to `(attempt, worker_agent_id, question_id)`.
    PendingWorkerQuestion(ActionablePendingQuestion),
    /// Unknown write/delivery/pickup outcome preserved for reconciliation; no reply,
    /// nudge, or replay may be proposed (takes precedence over any pending question).
    UnknownWriteOutcome {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        detail: Option<String>,
    },
    /// Independent review produced findings (`changes` / `escalate`) on the current
    /// attempt; not a pending worker question awaiting reply.
    IndependentReviewFinding {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        verdict: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        summary: Option<String>,
    },
    /// Separately evidenced owner decision or manual intervention without an
    /// actionable worker question.
    OwnerDecision {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        summary: Option<String>,
    },
}

/// Single matched owner-brief snapshot attached to [`TrackedRunDrive`] and
/// [`ExpediterProposal`] so digest, handoff, and health render through one shared path.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OwnerBriefEvidence {
    pub attempt: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub assigned_worker: Option<String>,
    /// Reviewed PR commit SHA when this owner brief is derived from open-PR
    /// owner review feedback (`stage == "pr_open"`), preventing stale-head
    /// acceptance or cross-head cooldown suppression.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tracked_head: Option<String>,
    pub question_evidence: PendingQuestionEvidence,
    pub kind: OwnerBriefKind,
}

impl OwnerBriefEvidence {
    /// Enforce internal binding invariants across deserialization and write tokens:
    /// `PendingWorkerQuestion` is legal iff `question_evidence` is `Actionable`
    /// with identical `(attempt, question_id, worker_agent_id)` matching `assigned_worker`.
    pub fn validate(&self) -> Result<()> {
        if self.attempt < 1 {
            return Err(OrderUpError::InvalidData(
                "expediter `owner_brief.attempt` must be >= 1".to_owned(),
            ));
        }
        if let Some(ref worker) = self.assigned_worker {
            validate_safe_identity("owner_brief.assigned_worker", worker)?;
        }
        if let Some(ref head) = self.tracked_head {
            if !crate::is_valid_git_sha1(head) {
                return Err(OrderUpError::InvalidData(
                    "expediter `owner_brief.tracked_head` must be a valid 40-hex commit SHA"
                        .to_owned(),
                ));
            }
        }
        self.question_evidence.validate()?;
        match (&self.question_evidence, &self.kind) {
            (
                PendingQuestionEvidence::Actionable(q_ev),
                OwnerBriefKind::PendingWorkerQuestion(q_k),
            ) => {
                q_k.validate()?;
                if q_ev != q_k
                    || q_ev.attempt != self.attempt
                    || self.assigned_worker.as_deref() != Some(q_ev.worker_agent_id.as_str())
                {
                    return Err(OrderUpError::InvalidData(
                        "expediter `owner_brief` actionable question does not match attempt/worker"
                            .to_owned(),
                    ));
                }
            }
            (PendingQuestionEvidence::Actionable(_), _)
            | (_, OwnerBriefKind::PendingWorkerQuestion(_)) => {
                return Err(OrderUpError::InvalidData(
                    "expediter `owner_brief` pending worker question requires matching actionable question evidence"
                        .to_owned(),
                ));
            }
            _ => {}
        }
        Ok(())
    }

    pub fn sanitize_display_fields(&mut self) {
        self.question_evidence.sanitize_display_fields();
        match &mut self.kind {
            OwnerBriefKind::PendingWorkerQuestion(q) => q.sanitize_display_fields(),
            OwnerBriefKind::UnknownWriteOutcome { detail } => {
                *detail = detail.as_deref().and_then(sanitize_owner_brief_excerpt);
            }
            OwnerBriefKind::IndependentReviewFinding { verdict, summary } => {
                *verdict = verdict.as_deref().and_then(sanitize_owner_brief_excerpt);
                *summary = summary.as_deref().and_then(sanitize_owner_brief_excerpt);
            }
            OwnerBriefKind::OwnerDecision { summary } => {
                *summary = summary.as_deref().and_then(sanitize_owner_brief_excerpt);
            }
        }
    }

    fn kind_tag(&self) -> &'static str {
        match &self.kind {
            OwnerBriefKind::PendingWorkerQuestion(_) => "pending_worker_question",
            OwnerBriefKind::UnknownWriteOutcome { .. } => "unknown_write_outcome",
            OwnerBriefKind::IndependentReviewFinding { .. } => "independent_review_finding",
            OwnerBriefKind::OwnerDecision { .. } => "owner_decision",
        }
    }
}

/// Normalize and verify whether `question_evidence` is strictly actionable for
/// `(attempt, assigned_worker)`. Any mismatch downgrades fail-closed to
/// `PendingQuestionEvidence::MismatchedOrAmbiguous`.
fn normalize_question_evidence_for_run(
    attempt: i64,
    assigned_worker: Option<&str>,
    question_evidence: &PendingQuestionEvidence,
) -> PendingQuestionEvidence {
    match question_evidence {
        PendingQuestionEvidence::None => PendingQuestionEvidence::None,
        PendingQuestionEvidence::Unavailable => PendingQuestionEvidence::Unavailable,
        PendingQuestionEvidence::MismatchedOrAmbiguous { reason } => {
            PendingQuestionEvidence::MismatchedOrAmbiguous {
                reason: sanitize_owner_brief_excerpt(reason)
                    .unwrap_or_else(|| "unmatched pending question".to_owned()),
            }
        }
        PendingQuestionEvidence::Actionable(q) => {
            if attempt < 1 {
                return PendingQuestionEvidence::MismatchedOrAmbiguous {
                    reason: "run has invalid attempt number".to_owned(),
                };
            }
            if q.attempt != attempt {
                return PendingQuestionEvidence::MismatchedOrAmbiguous {
                    reason: format!(
                        "pending question attempt {} does not match current attempt {}",
                        q.attempt, attempt
                    ),
                };
            }
            if validate_safe_identity("question_id", &q.question_id).is_err()
                || validate_safe_identity("worker_agent_id", &q.worker_agent_id).is_err()
            {
                return PendingQuestionEvidence::MismatchedOrAmbiguous {
                    reason: "pending question has invalid question_id or worker_agent_id"
                        .to_owned(),
                };
            }
            let Some(worker) = assigned_worker
                .filter(|w| !w.is_empty() && validate_safe_identity("assigned_worker", w).is_ok())
            else {
                return PendingQuestionEvidence::MismatchedOrAmbiguous {
                    reason: "current attempt has no valid assigned worker".to_owned(),
                };
            };
            if worker != q.worker_agent_id {
                return PendingQuestionEvidence::MismatchedOrAmbiguous {
                    reason: "pending question worker does not match current assigned worker"
                        .to_owned(),
                };
            }
            let mut normalized = q.clone();
            normalized.sanitize_display_fields();
            PendingQuestionEvidence::Actionable(normalized)
        }
    }
}

/// Build the canonical [`OwnerBriefEvidence`] for a `NeedsOwner` run from a
/// single matched snapshot. Shared by both sweep planning and sole-writer
/// in-transaction revalidation.
///
/// Unknown write outcomes ALWAYS take precedence over matching worker questions
/// so uncertain writes are preserved strictly for reconciliation without reply,
/// nudge, or replay.
#[allow(clippy::too_many_arguments)]
fn build_owner_brief_evidence(
    attempt: i64,
    assigned_worker: Option<&str>,
    tracked_head: Option<&str>,
    question_evidence: &PendingQuestionEvidence,
    unknown_write_outcome: bool,
    review_finding: Option<&ReviewFindingEvidence>,
    owner_summary: Option<&str>,
    fallback_decision_summary: Option<&str>,
) -> OwnerBriefEvidence {
    let safe_worker = assigned_worker
        .filter(|w| !w.is_empty() && validate_safe_identity("assigned_worker", w).is_ok())
        .map(ToOwned::to_owned);
    let safe_head = tracked_head
        .filter(|h| crate::is_valid_git_sha1(h))
        .map(ToOwned::to_owned);
    // Match against raw `attempt` before clamping so invalid attempts (< 1)
    // never accidentally match a question recorded for attempt 1.
    let mut normalized_q =
        normalize_question_evidence_for_run(attempt, safe_worker.as_deref(), question_evidence);
    let safe_attempt = attempt.max(1);
    let kind = if unknown_write_outcome {
        // Unknown write outcome overrides even a matching pending question:
        // downgrade `Actionable` so `OwnerBriefEvidence::validate` maintains the
        // strict 1:1 `Actionable <-> PendingWorkerQuestion` invariant.
        if matches!(normalized_q, PendingQuestionEvidence::Actionable(_)) {
            normalized_q = PendingQuestionEvidence::MismatchedOrAmbiguous {
                reason: "suppressed while unknown write outcome awaits reconciliation".to_owned(),
            };
        }
        OwnerBriefKind::UnknownWriteOutcome {
            detail: owner_summary.and_then(sanitize_owner_brief_excerpt),
        }
    } else if let PendingQuestionEvidence::Actionable(ref q) = normalized_q {
        OwnerBriefKind::PendingWorkerQuestion(q.clone())
    } else if let Some(finding) = review_finding {
        OwnerBriefKind::IndependentReviewFinding {
            verdict: sanitize_owner_brief_excerpt(&finding.verdict),
            summary: finding
                .summary
                .as_deref()
                .and_then(sanitize_owner_brief_excerpt)
                .or_else(|| owner_summary.and_then(sanitize_owner_brief_excerpt)),
        }
    } else {
        OwnerBriefKind::OwnerDecision {
            summary: fallback_decision_summary
                .and_then(sanitize_owner_brief_excerpt)
                .or_else(|| owner_summary.and_then(sanitize_owner_brief_excerpt)),
        }
    };
    let mut brief = OwnerBriefEvidence {
        attempt: safe_attempt,
        assigned_worker: safe_worker,
        tracked_head: safe_head,
        question_evidence: normalized_q,
        kind,
    };
    brief.sanitize_display_fields();
    brief
}

fn neutral_legacy_owner_brief(stage: Option<&str>) -> String {
    let stage_clause = stage
        .map(str::trim)
        .filter(|s| !s.is_empty() && validate_safe_identity("stage", s).is_ok())
        .map(|s| format!("stage `{s}` · "))
        .unwrap_or_default();
    format!(
        "{stage_clause}legacy owner-attention record · question evidence unavailable — do not infer pending worker question or offer reply"
    )
}

fn neutral_historical_legacy_owner_brief(stage: Option<&str>) -> String {
    let stage_clause = stage
        .map(str::trim)
        .filter(|s| !s.is_empty() && validate_safe_identity("stage", s).is_ok())
        .map(|s| format!("stage `{s}` · "))
        .unwrap_or_default();
    format!(
        "{stage_clause}historical legacy owner-attention record · question evidence unavailable — recorded in prior sweep; verify current run state and do not infer pending worker question"
    )
}

fn owner_brief_common_clauses(brief: &OwnerBriefEvidence) -> (String, String, String) {
    let worker_clause = brief
        .assigned_worker
        .as_deref()
        .map(|w| format!("worker {w}"))
        .unwrap_or_else(|| "no assigned worker".to_owned());
    let head_clause = brief
        .tracked_head
        .as_deref()
        .map(|h| {
            let short_head: String = h.chars().take(12).collect();
            format!(" · head `{short_head}`")
        })
        .unwrap_or_default();
    let question_clause = match &brief.question_evidence {
        PendingQuestionEvidence::None => "no pending worker question".to_owned(),
        PendingQuestionEvidence::Unavailable => "question evidence unavailable".to_owned(),
        PendingQuestionEvidence::MismatchedOrAmbiguous { reason } => {
            format!("unmatched worker question ({reason})")
        }
        PendingQuestionEvidence::Actionable(q) => format!(
            "actionable pending question {} (worker {})",
            q.question_id, q.worker_agent_id
        ),
    };
    (worker_clause, head_clause, question_clause)
}

/// Shared accurate owner-brief formatter for LIVE current snapshots, used
/// identically by sweep projection, [`build_thread_digest`], and
/// [`build_thread_handoff`].
///
/// Legacy records without structured `OwnerBriefEvidence` always render a
/// neutral notice without repeating historical free-text reply advice.
fn render_owner_brief_detail(stage: Option<&str>, brief: Option<&OwnerBriefEvidence>) -> String {
    let Some(brief) = brief else {
        return neutral_legacy_owner_brief(stage);
    };
    let (worker_clause, head_clause, question_clause) = owner_brief_common_clauses(brief);
    match &brief.kind {
        OwnerBriefKind::PendingWorkerQuestion(q) => {
            let prompt_suffix = q
                .prompt_excerpt
                .as_deref()
                .map(|p| format!(": \"{p}\""))
                .unwrap_or_default();
            format!(
                "attempt {} · worker {} · actionable pending question {}{} — owner reply eligible",
                q.attempt, q.worker_agent_id, q.question_id, prompt_suffix
            )
        }
        OwnerBriefKind::UnknownWriteOutcome { detail } => {
            let detail_suffix = detail
                .as_deref()
                .map(|d| format!(" (\"{d}\")"))
                .unwrap_or_default();
            format!(
                "attempt {} · {} · {} · unknown write outcome preserved for reconciliation{} — do not reply, nudge, or replay",
                brief.attempt, worker_clause, question_clause, detail_suffix
            )
        }
        OwnerBriefKind::IndependentReviewFinding { verdict, summary } => {
            let verdict_label = verdict.as_deref().unwrap_or("review");
            let summary_suffix = summary
                .as_deref()
                .map(|s| format!(": \"{s}\""))
                .unwrap_or_default();
            format!(
                "attempt {} · {} · {} · independent review finding ({}){} — no actionable worker question; do not offer worker reply",
                brief.attempt, worker_clause, question_clause, verdict_label, summary_suffix
            )
        }
        OwnerBriefKind::OwnerDecision { summary } => {
            let stage_fallback = stage
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(|s| format!("stage `{s}`"));
            let detail_suffix = summary
                .as_deref()
                .map(|s| format!(" (\"{s}\")"))
                .or_else(|| stage_fallback.map(|s| format!(" ({s})")))
                .unwrap_or_default();
            format!(
                "attempt {} · {}{} · {} · owner decision required{} — no actionable worker question; do not offer worker reply",
                brief.attempt, worker_clause, head_clause, question_clause, detail_suffix
            )
        }
    }
}

/// Shared formatter for HISTORICAL or superseded owner-brief proposals (such as
/// Health's `recent_proposals` history, `/api/v1/status` audit entries, or stale
/// proposals): explicitly labels EVERY variant historical and NEVER presents
/// live reply (`owner reply eligible`) or owner-decision (`owner decision
/// required`) directives as current actionability.
fn render_historical_owner_brief_detail(
    stage: Option<&str>,
    brief: Option<&OwnerBriefEvidence>,
) -> String {
    let Some(brief) = brief else {
        return neutral_historical_legacy_owner_brief(stage);
    };
    let (worker_clause, head_clause, question_clause) = owner_brief_common_clauses(brief);
    match &brief.kind {
        OwnerBriefKind::PendingWorkerQuestion(q) => {
            let prompt_suffix = q
                .prompt_excerpt
                .as_deref()
                .map(|p| format!(": \"{p}\""))
                .unwrap_or_default();
            format!(
                "historical proposal · attempt {} · worker {} · pending question {}{} — recorded in prior sweep; verify current run state before acting",
                q.attempt, q.worker_agent_id, q.question_id, prompt_suffix
            )
        }
        OwnerBriefKind::UnknownWriteOutcome { detail } => {
            let detail_suffix = detail
                .as_deref()
                .map(|d| format!(" (\"{d}\")"))
                .unwrap_or_default();
            format!(
                "historical proposal · attempt {} · {} · {} · prior unknown write outcome preserved for reconciliation{} — recorded in prior sweep; verify current run state (do not reply, nudge, or replay)",
                brief.attempt, worker_clause, question_clause, detail_suffix
            )
        }
        OwnerBriefKind::IndependentReviewFinding { verdict, summary } => {
            let verdict_label = verdict.as_deref().unwrap_or("review");
            let summary_suffix = summary
                .as_deref()
                .map(|s| format!(": \"{s}\""))
                .unwrap_or_default();
            format!(
                "historical proposal · attempt {} · {} · {} · prior independent review finding ({}){} — recorded in prior sweep; verify current run state",
                brief.attempt, worker_clause, question_clause, verdict_label, summary_suffix
            )
        }
        OwnerBriefKind::OwnerDecision { summary } => {
            let stage_fallback = stage
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(|s| format!("stage `{s}`"));
            let detail_suffix = summary
                .as_deref()
                .map(|s| format!(" (\"{s}\")"))
                .or_else(|| stage_fallback.map(|s| format!(" ({s})")))
                .unwrap_or_default();
            format!(
                "historical proposal · attempt {} · {}{} · {} · prior owner-decision notice{} — recorded in prior sweep; verify current run state",
                brief.attempt, worker_clause, head_clause, question_clause, detail_suffix
            )
        }
    }
}

/// Unified proposal detail renderer shared across Health (`historical = true`),
/// `/api/v1/status` audit projection (`historical = true`), [`build_thread_digest`],
/// and [`build_thread_handoff`] (`historical = false`).
///
/// Even when `historical = false`, an `EmitActionBrief` proposal is demoted to
/// historical rendering whenever `state` shows it predates `last_sweep_at`,
/// disagrees with the current `tracked_runs` snapshot, or refers to a run no
/// longer present in a non-truncated `tracked_runs` snapshot.
pub fn render_expediter_proposal_detail(
    state: &ExpediterState,
    prop: &ExpediterProposal,
    historical: bool,
) -> String {
    if prop.action != ExpediterActionKind::EmitActionBrief {
        return crate::land_queue::scrub_secrets(&prop.reason);
    }
    let current_run = state.tracked_runs.iter().find(|r| r.run_id == prop.run_id);
    let stage_hint = current_run.map(|r| r.stage.as_str());
    let Some(ref brief) = prop.owner_brief else {
        return if historical {
            neutral_historical_legacy_owner_brief(stage_hint)
        } else {
            neutral_legacy_owner_brief(stage_hint)
        };
    };
    if historical {
        return render_historical_owner_brief_detail(stage_hint, Some(brief));
    }
    let superseded_by_sweep_time = state
        .last_sweep_at
        .is_some_and(|sweep_ts| prop.proposed_at < sweep_ts);
    let disagrees_with_tracked = match current_run {
        Some(run) => {
            run.drive_state != ThreadDriveState::NeedsOwner
                || run.owner_brief.as_ref() != Some(brief)
        }
        None => state.last_sweep_at.is_some() && state.tracked_runs.len() < MAX_TRACKED_RUNS,
    };
    if superseded_by_sweep_time || disagrees_with_tracked {
        render_historical_owner_brief_detail(stage_hint, Some(brief))
    } else {
        render_owner_brief_detail(stage_hint, Some(brief))
    }
}

/// One deduplicated shadow proposal produced by [`evaluate_expediter_sweep`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExpediterProposal {
    pub fingerprint: String,
    pub run_id: String,
    pub identifier: String,
    pub target_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pr_url: Option<String>,
    pub drive_state: ThreadDriveState,
    pub action: ExpediterActionKind,
    pub reason: String,
    pub proposed_at: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner_brief: Option<OwnerBriefEvidence>,
}

/// Remove URL userinfo (`user[:pass]@`) from every `scheme://...`, leading `//...`,
/// or embedded protocol-relative `//...` authority in `raw`, then scrub credential
/// shapes with `scrub_secrets`.
pub fn sanitize_pr_url(raw: &str) -> String {
    let trimmed = raw.trim();
    let mut out = String::with_capacity(trimmed.len());
    let mut cursor = 0;
    while let Some(rel) = trimmed[cursor..].find("//") {
        let slash_pos = cursor + rel;
        let after_slashes = slash_pos + 2;
        if trimmed[after_slashes..].starts_with('/') {
            // Preserve the first `/` and re-evaluate from the second `/` so runs like
            // `///user:pass@host` still strip userinfo after the final `//`.
            out.push_str(&trimmed[cursor..slash_pos + 1]);
            cursor = slash_pos + 1;
            continue;
        }
        out.push_str(&trimmed[cursor..after_slashes]);
        let rest = &trimmed[after_slashes..];
        // Terminate only on RFC 3986 authority delimiters (`/`, `?`, `#`), WHATWG
        // backslash (`\`), whitespace, and framing quotes/angle brackets so legal
        // RFC 3986 userinfo sub-delimiters (`,`, `;`, `&`, `'`, `(`, `)`, etc.)
        // never end the authority scan before `@`.
        let auth_end = rest
            .find(['/', '?', '#', '\\', ' ', '\t', '\n', '\r', '"', '<', '>'])
            .unwrap_or(rest.len());
        let authority = &rest[..auth_end];
        if let Some((_, host)) = authority.rsplit_once('@') {
            out.push_str(host);
        } else {
            out.push_str(authority);
        }
        cursor = after_slashes + auth_end;
    }
    out.push_str(&trimmed[cursor..]);
    crate::land_queue::scrub_secrets(&out)
}

impl ExpediterProposal {
    /// Scrub credential shapes and URL userinfo from all externally supplied display fields,
    /// and neutralize legacy pre-structured `EmitActionBrief` reasons so historical reply
    /// advice never resurfaces on API, Health, digest, or handoff surfaces.
    pub fn sanitize_display_fields(&mut self) {
        self.identifier = crate::land_queue::scrub_secrets(&self.identifier);
        self.target_id = crate::land_queue::scrub_secrets(&self.target_id);
        self.pr_url = self.pr_url.as_deref().map(sanitize_pr_url);
        if let Some(ref mut brief) = self.owner_brief {
            brief.sanitize_display_fields();
            self.reason = crate::land_queue::scrub_secrets(&self.reason);
        } else if self.action == ExpediterActionKind::EmitActionBrief {
            self.reason = neutral_legacy_owner_brief(None);
        } else {
            self.reason = crate::land_queue::scrub_secrets(&self.reason);
        }
    }
}

/// One non-terminal run's projected [`ThreadDriveState`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TrackedRunDrive {
    pub run_id: String,
    pub identifier: String,
    pub target_id: String,
    pub stage: String,
    pub drive_state: ThreadDriveState,
    pub reason: String,
    pub updated_at: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pr_url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner_brief: Option<OwnerBriefEvidence>,
}

impl TrackedRunDrive {
    /// Scrub credential shapes and URL userinfo from all externally supplied display fields,
    /// and neutralize legacy pre-structured `NeedsOwner` reasons.
    pub fn sanitize_display_fields(&mut self) {
        self.identifier = crate::land_queue::scrub_secrets(&self.identifier);
        self.target_id = crate::land_queue::scrub_secrets(&self.target_id);
        self.stage = crate::land_queue::scrub_secrets(&self.stage);
        self.pr_url = self.pr_url.as_deref().map(sanitize_pr_url);
        if let Some(ref mut brief) = self.owner_brief {
            brief.sanitize_display_fields();
            self.reason = crate::land_queue::scrub_secrets(&self.reason);
        } else if self.drive_state == ThreadDriveState::NeedsOwner {
            self.reason = neutral_legacy_owner_brief(Some(&self.stage));
        } else {
            self.reason = crate::land_queue::scrub_secrets(&self.reason);
        }
    }
}

/// Historical rotation reason. Thresholds no longer trigger controller actions.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ThreadRotationReason {
    TurnLimitReached,
    AgeLimitReached,
}

/// Durable pointer and rotation counters for the dedicated Paseo Expediter thread.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExpediterThreadState {
    pub agent_id: String,
    pub created_at: i64,
    pub turn_count: u32,
    pub last_posted_at: i64,
    pub rotations: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_rotated_at: Option<i64>,
}

impl ExpediterThreadState {
    /// Shared canonical validation enforced identically by persisted ledger decoding
    /// and write-token construction.
    pub fn validate(&self) -> Result<()> {
        if self.agent_id != self.agent_id.trim() || Uuid::parse_str(&self.agent_id).is_err() {
            return Err(OrderUpError::InvalidData(
                "expediter thread requires canonical UUID `agent_id`".to_owned(),
            ));
        }
        if self.created_at <= 0 || self.last_posted_at < self.created_at {
            return Err(OrderUpError::InvalidData(
                "expediter thread timestamps are invalid".to_owned(),
            ));
        }
        if let Some(rot_at) = self.last_rotated_at {
            if rot_at <= 0 || rot_at < self.created_at {
                return Err(OrderUpError::InvalidData(
                    "expediter thread `last_rotated_at` is invalid".to_owned(),
                ));
            }
        }
        Ok(())
    }

    /// Classify legacy thresholds only. This does not authorize a post or replacement.
    #[cfg(test)]
    fn needs_rotation(&self, cfg: &ExpediterConfig, now_unix: i64) -> Option<ThreadRotationReason> {
        if self.turn_count >= cfg.thread_max_turns {
            return Some(ThreadRotationReason::TurnLimitReached);
        }
        let age = now_unix.saturating_sub(self.created_at);
        if age >= cfg.thread_max_age_secs as i64 {
            return Some(ThreadRotationReason::AgeLimitReached);
        }
        None
    }
}

/// Persistent Workstream Expediter state stored in `settings["workstream_expediter"]`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExpediterState {
    pub config: ExpediterConfig,
    /// Strictly monotonic counter incremented on every committed sweep so
    /// Active admission and audit persistence bind to the exact originating
    /// sweep and fail closed on superseded or mode-switched state.
    #[serde(default)]
    pub sweep_seq: u64,
    pub last_sweep_at: Option<i64>,
    pub last_summary: Option<String>,
    pub drive_counts: DriveStateCounts,
    pub tracked_runs: Vec<TrackedRunDrive>,
    pub recent_proposals: Vec<ExpediterProposal>,
    #[serde(default)]
    pub recent_actions: Vec<ExpediterActionRecord>,
    /// Single-use Active CI authorizations accepted by the current `sweep_seq`
    /// only; cleared on every subsequent sweep and consumed atomically by the
    /// sole writer on admission.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub pending_active_proposals: Vec<PendingActiveCiAuthorization>,
    pub cooldowns: BTreeMap<String, i64>,
    pub thread: Option<ExpediterThreadState>,
}

impl ExpediterState {
    /// Strictly decode raw JSON text stored in `settings["workstream_expediter"]`,
    /// rejecting duplicate object keys recursively before schema validation.
    pub fn try_parse_str(raw: Option<&str>, seed_cfg: Option<&ExpediterConfig>) -> Result<Self> {
        let Some(text) = raw else {
            return Self::try_parse(None, seed_cfg);
        };
        let val = parse_json_no_duplicate_keys(text).map_err(|e| {
            OrderUpError::InvalidData(format!("settings[{WORKSTREAM_EXPEDITER_SETTING_KEY}] {e}"))
        })?;
        Self::try_parse(Some(&val), seed_cfg)
    }

    /// Strictly decode a pre-parsed JSON value for `settings["workstream_expediter"]`.
    ///
    /// - `None` returns a clean default state seeded with `seed_cfg`.
    /// - Any present non-object, positional JSON array, unknown field, missing
    ///   canonical field, invalid thread ID/timestamps, or out-of-range config
    ///   fails closed with `InvalidData`.
    pub fn try_parse(value: Option<&Value>, seed_cfg: Option<&ExpediterConfig>) -> Result<Self> {
        let Some(raw) = value else {
            let mut state = Self::default();
            if let Some(cfg) = seed_cfg {
                cfg.validate()?;
                state.config = cfg.clone();
            }
            return Ok(state);
        };
        let Some(root) = raw.as_object() else {
            return Err(OrderUpError::InvalidData(format!(
                "settings[{WORKSTREAM_EXPEDITER_SETTING_KEY}] decode: expected JSON object"
            )));
        };
        if !root.get("config").is_some_and(Value::is_object) {
            return Err(OrderUpError::InvalidData(format!(
                "settings[{WORKSTREAM_EXPEDITER_SETTING_KEY}] decode: expected object `config`"
            )));
        }
        if !root.get("drive_counts").is_some_and(Value::is_object) {
            return Err(OrderUpError::InvalidData(format!(
                "settings[{WORKSTREAM_EXPEDITER_SETTING_KEY}] decode: expected object `drive_counts`"
            )));
        }
        if !root.get("cooldowns").is_some_and(Value::is_object) {
            return Err(OrderUpError::InvalidData(format!(
                "settings[{WORKSTREAM_EXPEDITER_SETTING_KEY}] decode: expected object `cooldowns`"
            )));
        }
        // An explicit null means no pointer. A pending launch can still block creation.
        if !matches!(root.get("thread"), Some(Value::Null | Value::Object(_))) {
            return Err(OrderUpError::InvalidData(format!(
                "settings[{WORKSTREAM_EXPEDITER_SETTING_KEY}] decode: `thread` must be null or JSON object"
            )));
        }
        let Some(tracked) = root.get("tracked_runs").and_then(Value::as_array) else {
            return Err(OrderUpError::InvalidData(format!(
                "settings[{WORKSTREAM_EXPEDITER_SETTING_KEY}] decode: expected array `tracked_runs`"
            )));
        };
        if tracked.iter().any(|item| !item.is_object()) {
            return Err(OrderUpError::InvalidData(format!(
                "settings[{WORKSTREAM_EXPEDITER_SETTING_KEY}] decode: every `tracked_runs` item must be an object"
            )));
        }
        let Some(proposals) = root.get("recent_proposals").and_then(Value::as_array) else {
            return Err(OrderUpError::InvalidData(format!(
                "settings[{WORKSTREAM_EXPEDITER_SETTING_KEY}] decode: expected array `recent_proposals`"
            )));
        };
        if proposals.iter().any(|item| !item.is_object()) {
            return Err(OrderUpError::InvalidData(format!(
                "settings[{WORKSTREAM_EXPEDITER_SETTING_KEY}] decode: every `recent_proposals` item must be an object"
            )));
        }
        if let Some(actions_val) = root.get("recent_actions") {
            let Some(actions) = actions_val.as_array() else {
                return Err(OrderUpError::InvalidData(format!(
                    "settings[{WORKSTREAM_EXPEDITER_SETTING_KEY}] decode: expected array `recent_actions`"
                )));
            };
            if actions.iter().any(|item| !item.is_object()) {
                return Err(OrderUpError::InvalidData(format!(
                    "settings[{WORKSTREAM_EXPEDITER_SETTING_KEY}] decode: every `recent_actions` item must be an object"
                )));
            }
        }
        if let Some(pending_val) = root.get("pending_active_proposals") {
            let Some(pending) = pending_val.as_array() else {
                return Err(OrderUpError::InvalidData(format!(
                    "settings[{WORKSTREAM_EXPEDITER_SETTING_KEY}] decode: expected array `pending_active_proposals`"
                )));
            };
            if pending.iter().any(|item| !item.is_object()) {
                return Err(OrderUpError::InvalidData(format!(
                    "settings[{WORKSTREAM_EXPEDITER_SETTING_KEY}] decode: every `pending_active_proposals` item must be an object"
                )));
            }
        }

        let mut state: Self = serde_json::from_value(raw.clone()).map_err(|e| {
            OrderUpError::InvalidData(format!(
                "settings[{WORKSTREAM_EXPEDITER_SETTING_KEY}] decode: {e}"
            ))
        })?;
        state.config.validate()?;
        if let Some(ref th) = state.thread {
            th.validate()?;
        }
        // Reject unsafe identity or deduplication keys fail-closed rather than
        // mutating them or exposing credential-bearing metadata.
        for key in state.cooldowns.keys() {
            validate_safe_identity("cooldowns key", key)?;
        }
        for run in &state.tracked_runs {
            validate_safe_identity("tracked_runs.run_id", &run.run_id)?;
            if let Some(ref brief) = run.owner_brief {
                if run.drive_state != ThreadDriveState::NeedsOwner {
                    return Err(OrderUpError::InvalidData(
                        "expediter `tracked_runs.owner_brief` is only valid for `needs_owner` runs"
                            .to_owned(),
                    ));
                }
                brief.validate()?;
            }
        }
        for prop in &state.recent_proposals {
            validate_safe_identity("recent_proposals.fingerprint", &prop.fingerprint)?;
            validate_safe_identity("recent_proposals.run_id", &prop.run_id)?;
            if let Some(ref brief) = prop.owner_brief {
                if prop.action != ExpediterActionKind::EmitActionBrief {
                    return Err(OrderUpError::InvalidData(
                        "expediter `recent_proposals.owner_brief` is only valid for `emit_action_brief` proposals"
                            .to_owned(),
                    ));
                }
                brief.validate()?;
            }
        }
        // Sanitize all restored external display text before exposing via API/Health
        // or re-persisting on later sweeps.
        if let Some(ref mut summary) = state.last_summary {
            *summary = crate::land_queue::scrub_secrets(summary);
        }
        for run in &mut state.tracked_runs {
            run.sanitize_display_fields();
        }
        for prop in &mut state.recent_proposals {
            prop.sanitize_display_fields();
        }
        for act in &mut state.recent_actions {
            act.sanitize_display_fields();
            act.validate()?;
        }
        let mut seen_pending_fps = BTreeSet::new();
        for auth in &state.pending_active_proposals {
            auth.validate(state.sweep_seq)?;
            if !seen_pending_fps.insert(auth.fingerprint.as_str()) {
                return Err(OrderUpError::InvalidData(
                    "expediter `pending_active_proposals` contains duplicate fingerprint"
                        .to_owned(),
                ));
            }
        }
        Ok(state)
    }

    /// Prepends newly recorded active-mode action outcomes ONLY when this state
    /// is still in [`ExpediterMode::Active`] and still on the exact originating
    /// `(expected_sweep_seq, expected_last_sweep_at)`. Returns `false` without
    /// mutating `recent_actions`, `pending_active_proposals`, or `last_summary`
    /// if a newer sweep or mode switch superseded the originating sweep.
    pub fn record_actions_for_sweep(
        &mut self,
        expected_sweep_seq: u64,
        expected_last_sweep_at: i64,
        mut actions: Vec<ExpediterActionRecord>,
    ) -> bool {
        if actions.is_empty()
            || expected_sweep_seq == 0
            || self.config.mode != ExpediterMode::Active
            || self.sweep_seq != expected_sweep_seq
            || self.last_sweep_at != Some(expected_last_sweep_at)
        {
            return false;
        }
        let mut executed = 0usize;
        let mut deferred = 0usize;
        let mut failed = 0usize;
        let mut recorded_fps = BTreeSet::new();
        for act in &mut actions {
            act.sanitize_display_fields();
            recorded_fps.insert(act.fingerprint.clone());
            match act.outcome {
                ExpediterActionOutcome::Executed => executed += 1,
                ExpediterActionOutcome::Deferred => deferred += 1,
                ExpediterActionOutcome::Failed => failed += 1,
            }
        }
        self.pending_active_proposals
            .retain(|p| !recorded_fps.contains(&p.fingerprint));
        actions.append(&mut self.recent_actions);
        actions.truncate(MAX_RECENT_ACTIONS);
        self.recent_actions = actions;
        self.last_summary = Some(format!(
            "{} driving · {} waiting · {} needs owner · {} parked (active: {executed} executed, {deferred} deferred, {failed} failed)",
            self.drive_counts.driving,
            self.drive_counts.waiting_external,
            self.drive_counts.needs_owner,
            self.drive_counts.parked,
        ));
        true
    }

    /// Apply a completed sweep plan inside the sole-writer transaction,
    /// enforcing per-fingerprint cooldowns, monotonic `sweep_seq`, single-use
    /// Active authorizations, and retention bounds.
    ///
    /// Returns the proposals newly accepted (not suppressed by cooldown).
    pub fn apply_sweep(
        &mut self,
        plan: &ExpediterSweepPlan,
        now_unix: i64,
    ) -> Vec<ExpediterProposal> {
        self.sweep_seq = self.sweep_seq.saturating_add(1);
        // Every new sweep supersedes and revokes any unconsumed prior-sweep
        // Active authorizations before evaluating the current sweep.
        self.pending_active_proposals.clear();

        let cooldown = self.config.proposal_cooldown_secs as i64;
        // Prune expired cooldown entries first so active unexpired fingerprints
        // are never evicted under heavy load.
        self.cooldowns
            .retain(|_, &mut prev_at| now_unix.saturating_sub(prev_at) < cooldown);

        let mut accepted = Vec::new();
        for proposal in &plan.proposals {
            if self.cooldowns.contains_key(&proposal.fingerprint) {
                continue;
            }
            if self.cooldowns.len() >= MAX_COOLDOWN_ENTRIES {
                break;
            }
            if self.config.mode == ExpediterMode::Active {
                if proposal.action != ExpediterActionKind::EnqueueReviseForCi {
                    continue;
                }
                let Some(auth) = plan.active_ci_authorizations.get(&proposal.fingerprint) else {
                    continue;
                };
                if auth.validate().is_err()
                    || auth.expected_fingerprint(&proposal.run_id) != proposal.fingerprint
                {
                    continue;
                }
                self.pending_active_proposals
                    .push(PendingActiveCiAuthorization {
                        sweep_seq: self.sweep_seq,
                        fingerprint: proposal.fingerprint.clone(),
                        run_id: proposal.run_id.clone(),
                        target_id: proposal.target_id.clone(),
                        ci_authorization: auth.clone(),
                    });
            }
            self.cooldowns
                .insert(proposal.fingerprint.clone(), now_unix);
            let mut scrubbed = proposal.clone();
            scrubbed.sanitize_display_fields();
            accepted.push(scrubbed);
        }

        // Only Shadow mode appends to `recent_proposals`. Active mode never
        // writes or replays shadow proposal history; durable Active action
        // outcomes live in `recent_actions`.
        if !accepted.is_empty() && self.config.mode == ExpediterMode::Shadow {
            let mut merged = accepted.clone();
            merged.append(&mut self.recent_proposals);
            merged.truncate(MAX_RECENT_PROPOSALS);
            self.recent_proposals = merged;
        }

        self.drive_counts = plan.drive_counts.clone();
        self.tracked_runs = plan
            .tracked_runs
            .iter()
            .take(MAX_TRACKED_RUNS)
            .cloned()
            .map(|mut run| {
                run.sanitize_display_fields();
                run
            })
            .collect();
        self.last_sweep_at = Some(now_unix);
        let summary_suffix = match self.config.mode {
            ExpediterMode::Shadow => format!("{} new shadow proposal(s)", accepted.len()),
            ExpediterMode::Active => {
                if accepted.is_empty() {
                    "active: 0 executed, 0 deferred, 0 failed".to_owned()
                } else {
                    format!("active: {} candidate(s) pending dispatch", accepted.len())
                }
            }
            ExpediterMode::Off => "disabled".to_owned(),
        };
        self.last_summary = Some(format!(
            "{} driving · {} waiting · {} needs owner · {} parked ({summary_suffix})",
            self.drive_counts.driving,
            self.drive_counts.waiting_external,
            self.drive_counts.needs_owner,
            self.drive_counts.parked,
        ));
        accepted
    }

    /// Produce a read-only status/Health projection of this durable state
    /// without mutating stored SQLite rows.
    ///
    /// Preserves durable `recent_proposals` audit entries and exact JSON schema
    /// while rewriting every `EmitActionBrief` in `recent_proposals` through the
    /// shared historical renderer so `/api/v1/status`, `/api/v1/schedule`, and
    /// Health never emit live `"owner reply eligible"` or `"owner decision
    /// required"` directives for prior proposals.
    pub fn to_status_projection(&self) -> Self {
        let mut projected = self.clone();
        for prop in &mut projected.recent_proposals {
            if prop.action == ExpediterActionKind::EmitActionBrief {
                prop.reason = render_expediter_proposal_detail(self, prop, true);
            }
        }
        projected
    }
}

/// An owner action backed by a current question, publication or eligible Pass row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OwnerAction {
    Question,
    PublicationAttention,
    Publish,
    Pass,
}

/// One strictly decoded active required CI failure entry from `pr_ci_observations.checks`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ValidCiFailure {
    pub name: String,
    /// Lossless SHA-256 hex digest of raw check name bytes when recorded by
    /// `pr_watch`. Absent only on legacy pre-upgrade rows.
    pub name_hash: Option<String>,
    pub completed_nanos: i128,
}
/// Strictly decoded `pr_ci_observations` row preserving full nanosecond
/// observation and check-completion instants.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ValidCiObservation {
    pub observed_nanos: i128,
    pub failed_names: Vec<String>,
    pub active_failures: Vec<ValidCiFailure>,
    /// Earliest completion instant (nanoseconds) among active failing checks.
    /// `None` iff `failed_names` is empty (clean/recovered observation).
    pub earliest_completed_nanos: Option<i128>,
    /// Latest completion instant (nanoseconds) among active failing checks,
    /// ensuring a future failing check is never masked by an older failure.
    pub latest_completed_nanos: Option<i128>,
}

/// Strictly decode `(pr_ci_observations.observed, pr_ci_observations.checks)`
/// at one shared boundary reused by input collection and sweep/observation writers.
///
/// Rejects:
/// - malformed/non-strict `observed` timestamps
/// - duplicate JSON keys or non-object payloads/entries
/// - non-boolean `active_failure` (absent legacy marker counts as active)
/// - malformed/non-string `completed` timestamps on any check entry
/// - malformed/non-64-hex `name_hash` when present
/// - missing/null `completed` or blank/missing `name` on any active failure
///   (never substitutes `observed` time for a missing completion timestamp)
pub fn decode_ci_observation(observed_raw: &str, checks_raw: &str) -> Option<ValidCiObservation> {
    let observed_nanos = crate::parse_strict_rfc3339_utc(observed_raw)?.unix_timestamp_nanos();
    let parsed = parse_json_no_duplicate_keys(checks_raw).ok()?;
    let map = parsed.as_object()?;
    let mut failed_names = Vec::new();
    let mut active_failures = Vec::new();
    let mut earliest_completed_nanos: Option<i128> = None;
    let mut latest_completed_nanos: Option<i128> = None;
    for entry in map.values() {
        let obj = entry.as_object()?;
        let is_active = match obj.get("active_failure") {
            None | Some(Value::Bool(true)) => true,
            Some(Value::Bool(false)) => false,
            Some(_) => return None,
        };
        let name = match obj.get("name") {
            None | Some(Value::Null) => None,
            Some(Value::String(s)) => Some(s.trim()),
            Some(_) => return None,
        };
        let name_hash = match obj.get("name_hash") {
            None | Some(Value::Null) => None,
            Some(Value::String(s)) if is_valid_sha256_hex(s) => Some(s.clone()),
            Some(_) => return None,
        };
        let completed_nanos = match obj.get("completed") {
            None | Some(Value::Null) => None,
            Some(Value::String(s)) => {
                Some(crate::parse_strict_rfc3339_utc(s)?.unix_timestamp_nanos())
            }
            Some(_) => return None,
        };
        if !is_active {
            continue;
        }
        // Active failure entries MUST carry both a non-empty display name and a
        // valid strict RFC 3339 completion instant so missing/malformed evidence
        // never substitutes observation time or falls back to run age.
        let trimmed = name.filter(|s| !s.is_empty())?;
        let comp_nanos = completed_nanos?;
        failed_names.push(trimmed.to_owned());
        active_failures.push(ValidCiFailure {
            name: trimmed.to_owned(),
            name_hash,
            completed_nanos: comp_nanos,
        });
        earliest_completed_nanos = Some(match earliest_completed_nanos {
            Some(cur) => cur.min(comp_nanos),
            None => comp_nanos,
        });
        latest_completed_nanos = Some(match latest_completed_nanos {
            Some(cur) => cur.max(comp_nanos),
            None => comp_nanos,
        });
    }
    failed_names.sort();
    failed_names.dedup();
    Some(ValidCiObservation {
        observed_nanos,
        failed_names,
        active_failures,
        earliest_completed_nanos,
        latest_completed_nanos,
    })
}

/// Strictly decoded `pr_owner_feedback` row preserving nanosecond observation
/// time and exact `CHANGES_REQUESTED` review IDs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ValidOwnerFeedback {
    pub observed_nanos: i128,
    pub latest_submitted_nanos: Option<i128>,
    pub has_changes_requested: bool,
    pub changes_requested_review_ids: Vec<u64>,
}

/// Strictly decode `(pr_owner_feedback.observed, pr_owner_feedback.reviews)` at
/// one shared boundary reused by input collection and sweep/observation writers.
///
/// Rejects malformed/non-strict `observed` or `submitted_at` timestamps,
/// duplicate JSON keys, non-array payloads, non-object entries, blank/missing
/// `state`, and zero/non-integer `id` (or missing `id` on `CHANGES_REQUESTED`).
pub fn decode_owner_feedback(observed_raw: &str, reviews_raw: &str) -> Option<ValidOwnerFeedback> {
    let observed_nanos = crate::parse_strict_rfc3339_utc(observed_raw)?.unix_timestamp_nanos();
    let parsed = parse_json_no_duplicate_keys(reviews_raw).ok()?;
    let arr = parsed.as_array()?;
    let mut has_cr = false;
    let mut review_ids = BTreeSet::new();
    let mut latest_submitted_nanos: Option<i128> = None;
    for entry in arr {
        let obj = entry.as_object()?;
        let state = obj
            .get("state")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())?;
        match obj.get("submitted_at") {
            None | Some(Value::Null) => {}
            Some(Value::String(s)) => {
                let sub_ns = crate::parse_strict_rfc3339_utc(s)?.unix_timestamp_nanos();
                latest_submitted_nanos =
                    Some(latest_submitted_nanos.map_or(sub_ns, |prev| prev.max(sub_ns)));
            }
            Some(_) => return None,
        }
        if state.eq_ignore_ascii_case("CHANGES_REQUESTED") {
            let id = obj.get("id").and_then(Value::as_u64).filter(|&id| id > 0)?;
            has_cr = true;
            review_ids.insert(id);
        } else if let Some(id_val) = obj.get("id") {
            if !id_val.is_null() && id_val.as_u64().filter(|&id| id > 0).is_none() {
                return None;
            }
        }
    }
    Some(ValidOwnerFeedback {
        observed_nanos,
        latest_submitted_nanos,
        has_changes_requested: has_cr,
        changes_requested_review_ids: review_ids.into_iter().collect(),
    })
}

/// Typed write outcome returned by PR observation upserts (`pr_ci_observations`
/// and `pr_owner_feedback`) so callers allow downstream side effects only when
/// fresh incoming evidence was actually accepted.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ObservationUpsertOutcome {
    /// Incoming observation was persisted as the current row.
    Accepted,
    /// Incoming observation matched the existing row's metadata, payload, and UTC second.
    IdenticalTie,
    /// Incoming observation had a strictly older UTC second than the stored row and was ignored.
    IgnoredStale,
    /// Backing `pr_open` run did not match `(run_id, attempt, tracked_head, pr_url)`.
    UnmatchedRun,
    /// Same-second conflict with stored row; persisted explicit invalidation marker.
    InvalidatedConflict,
}

/// Shared freshness and equal-second conflict decision used by both
/// `pr_ci_observations` and `pr_owner_feedback` writers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ObservationUpsertDecision {
    /// No valid prior timestamp, or strictly newer UTC second: write incoming row.
    AcceptIncoming,
    /// Strictly older UTC second: keep existing fresher row untouched.
    IgnoreStale,
    /// Same UTC second with identical metadata and payload: idempotent no-op.
    IgnoreIdenticalTie,
    /// Same UTC second with conflicting metadata or payload: persist explicit
    /// invalidation marker fail-closed.
    InvalidateConflict,
}

/// Decides how an incoming observation with validated UTC `incoming_observed`
/// reconciles against an existing persisted row's `existing_observed` timestamp.
///
/// - Corrupt/unparseable stored `existing_observed` allows a valid incoming
///   refresh to recover the row (`AcceptIncoming`).
/// - Strictly newer UTC second overwrites (`AcceptIncoming`).
/// - Strictly older UTC second is ignored (`IgnoreStale`).
/// - Same UTC second (`incoming.unix_timestamp() == existing.unix_timestamp()`)
///   is an idempotent no-op when metadata and payload are identical, and fails
///   closed (`InvalidateConflict`) whenever they conflict.
pub fn decide_observation_upsert(
    existing_observed: Option<&str>,
    incoming_observed: OffsetDateTime,
    metadata_and_payload_identical: bool,
) -> ObservationUpsertDecision {
    let Some(prev_dt) = existing_observed.and_then(crate::parse_strict_rfc3339_utc) else {
        return ObservationUpsertDecision::AcceptIncoming;
    };
    let incoming_sec = incoming_observed.unix_timestamp();
    let prev_sec = prev_dt.unix_timestamp();
    if incoming_sec > prev_sec {
        ObservationUpsertDecision::AcceptIncoming
    } else if incoming_sec < prev_sec {
        ObservationUpsertDecision::IgnoreStale
    } else if metadata_and_payload_identical {
        ObservationUpsertDecision::IgnoreIdenticalTie
    } else {
        ObservationUpsertDecision::InvalidateConflict
    }
}
/// Snapshot input for classifying a single run into [`ThreadDriveState`] and
/// evaluating deterministic Shadow Expediter tripwires.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunDriveInput {
    pub run_id: String,
    pub identifier: String,
    pub target_id: String,
    pub stage: String,
    pub attempt: i64,
    pub assigned_worker: Option<String>,
    pub cancel: bool,
    pub updated_unix: i64,
    /// Exact nanosecond `runs.updated` timestamp when parsed strictly from RFC 3339.
    pub updated_nanos: Option<i128>,
    /// True when `runs.updated` was missing or failed strict RFC 3339 parsing;
    /// suppresses age-based proposals instead of falling back to `runs.created`.
    pub updated_invalid: bool,
    pub pr_url: Option<String>,
    pub tracked_head: Option<String>,
    pub reviewed_head: Option<String>,
    pub owner_action: Option<OwnerAction>,
    /// Verified pending-question evidence matched strictly to `(run_id, attempt, worker, question_id)`.
    pub question_evidence: PendingQuestionEvidence,
    /// True when the run stopped with an unknown write/delivery/pickup outcome
    /// that must be preserved for reconciliation without reply, nudge, or replay.
    pub unknown_write_outcome: bool,
    /// Evidenced independent review finding (`changes` / `escalate`) on the current attempt.
    pub review_finding: Option<ReviewFindingEvidence>,
    /// Scrubbed run summary / owner-decision detail from `runs.summary`.
    pub owner_summary: Option<String>,
    pub in_active_land_queue: bool,
    pub has_active_revise_run: bool,
    pub failing_ci_checks: Vec<String>,
    /// Sorted unique lossless SHA-256 check-name hashes when EVERY active failing
    /// check in `pr_ci_observations` carried a valid `name_hash` (empty on legacy
    /// pre-upgrade rows without `name_hash`, deferring Active CI revision until
    /// `pr_watch` refreshes them).
    pub failing_ci_identities: Vec<String>,
    /// True when the exact `(pr_url, tracked_head, failing_ci_identities)` CI
    /// revision batch is already durably recorded in `pr_auto_revise_state` or
    /// historical `runs`, preventing repeat Active re-planning across restarts.
    pub ci_revise_batch_handled: bool,
    /// Earliest completion whole-second unix timestamp of active failing checks
    /// on `tracked_head`.
    pub ci_failed_since_unix: Option<i64>,
    /// Exact nanosecond completion instant of the earliest active failing check,
    /// preserving fractional grace boundaries (e.g. `10:00:00.900Z` + 600s).
    pub ci_failed_since_nanos: Option<i128>,
    /// Exact nanosecond completion instant of the latest active failing check,
    /// preventing a future failure from being masked by an older one.
    pub ci_failed_latest_nanos: Option<i128>,
    /// Exact nanosecond `pr_ci_observations.observed` timestamp for freshness checks.
    pub ci_observed_nanos: Option<i128>,
    /// True when a matching `pr_ci_observations` row exists for the current head
    /// and PR URL but failed strict decoding (e.g. duplicate keys, malformed
    /// `active_failure`, or missing/malformed timestamps); suppresses both
    /// CI-revision and clean-CI recommendations.
    pub ci_observation_invalid: bool,
    /// True whenever `pr_owner_feedback` carries ANY unsuperseded owner
    /// `CHANGES_REQUESTED` review on `tracked_head` (even if its batch was
    /// already recorded in `pr_auto_revise_state`), suppressing Active CI-only
    /// revision while owner changes remain pending.
    pub has_owner_changes_requested: bool,
    pub has_unhandled_owner_changes: bool,
    /// Exact nanosecond `pr_owner_feedback.observed` timestamp for freshness checks.
    pub owner_feedback_observed_nanos: Option<i128>,
    /// Exact nanosecond latest `submitted_at` timestamp among reviews in
    /// `pr_owner_feedback.reviews` so future-dated reviews are rejected by instant.
    pub owner_feedback_latest_submitted_nanos: Option<i128>,
    /// True when a matching `pr_owner_feedback` row exists for the current head
    /// and PR URL but failed strict decoding (e.g. duplicate keys, missing `state`,
    /// malformed timestamps, or missing/zero `id`); suppresses clean-evidence
    /// recommendations such as `NudgeOwnerOrAutoLand`.
    pub owner_feedback_invalid: bool,
    /// True when `[targets.<id>.pr_advance].auto_revise_on_owner_changes` is enabled
    /// for the run's target profile (false when opted out or target missing).
    pub auto_revise_enabled: bool,
    pub auto_revise_cap_reached: bool,
    /// True when `settings["pr_auto_revise_state"]` is present but malformed;
    /// fails closed to `NeedsOwner` on owner `CHANGES_REQUESTED`.
    pub auto_revise_budget_unreadable: bool,
    pub auto_bounds_enabled: bool,
}

impl RunDriveInput {
    /// Local observation only. A proposal to contact a worker requires separate authority.
    pub fn eligible_for_stall_inspection(&self, cfg: &ExpediterConfig, now_nanos: i128) -> bool {
        if self.stage != "coding"
            || self.cancel
            || self.updated_invalid
            || self.in_active_land_queue
            || self.has_active_revise_run
            || self.unknown_write_outcome
            || self.assigned_worker.is_none()
            || !matches!(self.question_evidence, PendingQuestionEvidence::None)
        {
            return false;
        }
        let Some(updated) = self.updated_nanos else {
            return false;
        };
        let age = now_nanos.saturating_sub(updated);
        age >= i128::from(cfg.stall_threshold_secs) * 1_000_000_000
            && classify_run_drive_state(self, &self.question_evidence, false).0
                == ThreadDriveState::Driving
    }

    fn has_future_pr_evidence(&self, now_nanos: i128) -> bool {
        self.ci_observed_nanos.is_some_and(|t| t > now_nanos)
            || self.ci_failed_latest_nanos.is_some_and(|t| t > now_nanos)
            || self
                .effective_ci_failed_since_nanos()
                .is_some_and(|t| t > now_nanos)
            || self
                .owner_feedback_observed_nanos
                .is_some_and(|t| t > now_nanos)
            || self
                .owner_feedback_latest_submitted_nanos
                .is_some_and(|t| t > now_nanos)
    }

    fn has_pr_open_pass_disqualifier(&self, now_nanos: Option<i128>) -> bool {
        if self.stage != "pr_open" {
            return false;
        }
        if !self.failing_ci_checks.is_empty()
            || self.has_owner_changes_requested
            || self.has_unhandled_owner_changes
            || self.ci_observation_invalid
            || self.owner_feedback_invalid
        {
            return true;
        }
        now_nanos.is_some_and(|now_ns| self.has_future_pr_evidence(now_ns))
    }

    /// A board decision, unknown write outcome, actionable worker question, or
    /// unsafe open-PR condition (failing CI, pending owner changes, or invalid/
    /// tainted/pending-branch-update evidence) takes precedence over a Pass card.
    pub fn include_pass(&mut self, head: Option<&String>) {
        let normalized_q = normalize_question_evidence_for_run(
            self.attempt,
            self.assigned_worker.as_deref(),
            &self.question_evidence,
        );
        if self.owner_action.is_none()
            && !self.unknown_write_outcome
            && !self.in_active_land_queue
            && !self.has_active_revise_run
            && !matches!(normalized_q, PendingQuestionEvidence::Actionable(_))
            && !self.has_pr_open_pass_disqualifier(None)
            && matches!(self.stage.as_str(), "ready" | "pr_open")
            && head.is_some()
            && head == self.reviewed_head.as_ref()
            && head == self.tracked_head.as_ref()
        {
            self.owner_action = Some(OwnerAction::Pass);
        }
    }

    fn effective_owner_action(&self, now_nanos: i128) -> Option<OwnerAction> {
        let normalized_q = normalize_question_evidence_for_run(
            self.attempt,
            self.assigned_worker.as_deref(),
            &self.question_evidence,
        );
        match self.owner_action {
            Some(OwnerAction::Pass) => {
                if self.unknown_write_outcome
                    || self.in_active_land_queue
                    || self.has_active_revise_run
                    || matches!(normalized_q, PendingQuestionEvidence::Actionable(_))
                    || self.has_pr_open_pass_disqualifier(Some(now_nanos))
                {
                    None
                } else {
                    Some(OwnerAction::Pass)
                }
            }
            // Never infer an actionable question from bare `OwnerAction::Question`
            // without a matched `PendingQuestionEvidence::Actionable`.
            Some(OwnerAction::Question) => None,
            other => other,
        }
    }

    pub fn open_pr(&self) -> Option<String> {
        let normalized_q = normalize_question_evidence_for_run(
            self.attempt,
            self.assigned_worker.as_deref(),
            &self.question_evidence,
        );
        if self.cancel
            || self.stage != "pr_open"
            || self.unknown_write_outcome
            || matches!(normalized_q, PendingQuestionEvidence::Actionable(_))
        {
            return None;
        }
        crate::forge::PrRef::parse_github_pr(self.pr_url.as_deref()?.trim())
            .map(|pr| pr.canonical_url().to_ascii_lowercase())
    }

    // Older runs can observe the same published tip after a revision. Prefer
    // an active land-queue or revision observer, then an actual valid owner
    // action (never a Pass disqualified by failing CI, pending owner changes,
    // or invalid/future evidence), then the run that reviewed the current commit.
    fn observer_priority(&self, now_nanos: i128) -> (bool, bool, bool, bool, i64, &str) {
        (
            self.in_active_land_queue || self.has_active_revise_run,
            self.effective_owner_action(now_nanos).is_some(),
            self.reviewed_head.is_some() && self.reviewed_head == self.tracked_head,
            self.has_unhandled_owner_changes
                || !self.failing_ci_checks.is_empty()
                || self.ci_observation_invalid
                || self.owner_feedback_invalid
                || self.has_future_pr_evidence(now_nanos),
            self.updated_unix,
            &self.run_id,
        )
    }

    /// Returns exact nanosecond `updated` timestamp, falling back to whole-second
    /// `updated_unix` when `updated_nanos` is unset.
    pub fn effective_updated_nanos(&self) -> i128 {
        self.updated_nanos
            .unwrap_or_else(|| i128::from(self.updated_unix) * 1_000_000_000)
    }

    /// Returns exact nanosecond CI failure start instant, falling back only to
    /// whole-second `ci_failed_since_unix` for legacy in-memory callers — never
    /// to observation time or run age.
    pub fn effective_ci_failed_since_nanos(&self) -> Option<i128> {
        self.ci_failed_since_nanos.or_else(|| {
            self.ci_failed_since_unix
                .map(|s| i128::from(s) * 1_000_000_000)
        })
    }
}

/// Collapses duplicate open-PR observers onto one canonical observer per
/// canonical GitHub PR URL before totals, cooldowns, per-pass caps, and
/// sole-writer revalidation. Folds `now_nanos` future-evidence disqualification
/// before priority selection so a disqualified Pass cannot mask a valid sibling.
/// Independent worker questions, unknown write outcomes, and non-PR runs stay separate.
pub fn select_canonical_expediter_inputs(
    inputs: &[RunDriveInput],
    now_nanos: i128,
) -> Vec<&RunDriveInput> {
    let mut observers: BTreeMap<String, &RunDriveInput> = BTreeMap::new();
    let mut ordered = Vec::new();
    for input in inputs {
        if let Some(pr) = input.open_pr() {
            let best = observers.entry(pr).or_insert(input);
            if input.observer_priority(now_nanos) > best.observer_priority(now_nanos) {
                *best = input;
            }
        } else {
            ordered.push(input);
        }
    }
    ordered.extend(observers.into_values());
    ordered.sort_by(|a, b| {
        a.updated_unix
            .cmp(&b.updated_unix)
            .then_with(|| a.run_id.cmp(&b.run_id))
    });
    ordered
}

/// Target-level policy knobs carried into the sole-writer revalidator so writer
/// commit checks re-evaluate live eligibility using the exact planner precedence
/// and reason/fingerprint construction.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ExpediterTargetPolicy {
    pub auto_revise_on_owner_changes: bool,
    pub max_auto_revisions_per_pr: u32,
    pub auto_bounds_enabled: bool,
}

impl ExpediterTargetPolicy {
    pub fn from_profile(profile: &crate::config::TargetProfile) -> Self {
        Self {
            auto_revise_on_owner_changes: profile.pr_advance.auto_revise_on_owner_changes,
            max_auto_revisions_per_pr: profile.pr_advance.max_auto_revisions_per_pr,
            auto_bounds_enabled: profile.merge.active_auto_bounds().is_some(),
        }
    }

    pub fn map_from_registry(registry: &crate::config::ProjectRegistry) -> BTreeMap<String, Self> {
        registry
            .targets
            .iter()
            .map(|(id, profile)| (id.clone(), Self::from_profile(profile)))
            .collect()
    }
}
/// Pure output of [`evaluate_expediter_sweep`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ExpediterSweepPlan {
    pub drive_counts: DriveStateCounts,
    pub tracked_runs: Vec<TrackedRunDrive>,
    pub proposals: Vec<ExpediterProposal>,
    /// Structured exact Active CI authorizations keyed 1:1 by proposal
    /// fingerprint when `mode == ExpediterMode::Active`.
    pub active_ci_authorizations: BTreeMap<String, ActiveCiAuthorization>,
}

/// Candidate action, reason text, canonical fingerprint, optional owner brief,
/// and optional Active CI authorization produced for one run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EvaluatedProposalCandidate {
    pub action: ExpediterActionKind,
    pub proposal_reason: String,
    pub fingerprint: String,
    pub owner_brief: Option<OwnerBriefEvidence>,
    pub ci_authorization: Option<ActiveCiAuthorization>,
}

/// Shared per-run classification and optional proposal candidate used by both
/// [`evaluate_expediter_sweep`] and the sole-writer evidence revalidator.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EvaluatedRunCandidate {
    pub drive_state: ThreadDriveState,
    pub reason: String,
    pub owner_brief: Option<OwnerBriefEvidence>,
    pub candidate: Option<EvaluatedProposalCandidate>,
}

fn is_terminal_stage(stage: &str) -> bool {
    matches!(
        stage,
        "done" | "merged" | "closed" | "cancelled" | "superseded" | "abandoned"
    )
}

fn is_stopped_or_ready(stage: &str) -> bool {
    matches!(
        stage,
        "needs_you" | "failed" | "interrupted" | "publication_attention" | "ready"
    )
}

fn is_driving_stage(stage: &str) -> bool {
    matches!(
        stage,
        "claiming"
            | "queued"
            | "preparing"
            | "coding"
            | "packaging"
            | "verification_queued"
            | "checking"
            | "review_queued"
            | "reviewing"
            | "publish_queued"
            | "publishing"
            | "publication_retry"
            | "landing"
    )
}

fn classify_run_drive_state(
    input: &RunDriveInput,
    normalized_q: &PendingQuestionEvidence,
    hold_active: bool,
) -> (ThreadDriveState, String, Option<OwnerBriefEvidence>) {
    if input.cancel || is_terminal_stage(input.stage.as_str()) {
        return (
            ThreadDriveState::Done,
            format!("terminal stage `{}`", input.stage),
            None,
        );
    }
    // Unknown write/delivery/pickup outcome ALWAYS takes precedence over any
    // matching worker question, Pass card, or active stage: reconcile only,
    // never reply, nudge, or replay.
    if input.unknown_write_outcome {
        let brief = build_owner_brief_evidence(
            input.attempt,
            input.assigned_worker.as_deref(),
            None,
            normalized_q,
            true,
            None,
            input.owner_summary.as_deref(),
            None,
        );
        let detail = render_owner_brief_detail(Some(&input.stage), Some(&brief));
        return (ThreadDriveState::NeedsOwner, detail, Some(brief));
    }
    if matches!(normalized_q, PendingQuestionEvidence::Actionable(_)) {
        let brief = build_owner_brief_evidence(
            input.attempt,
            input.assigned_worker.as_deref(),
            None,
            normalized_q,
            false,
            None,
            input.owner_summary.as_deref(),
            None,
        );
        let detail = render_owner_brief_detail(Some(&input.stage), Some(&brief));
        return (ThreadDriveState::NeedsOwner, detail, Some(brief));
    }
    if let Some(action) = input.owner_action {
        match action {
            OwnerAction::PublicationAttention => {
                let brief = build_owner_brief_evidence(
                    input.attempt,
                    input.assigned_worker.as_deref(),
                    input.tracked_head.as_deref(),
                    normalized_q,
                    false,
                    input.review_finding.as_ref(),
                    input.owner_summary.as_deref(),
                    Some("publication requires inspection"),
                );
                let detail = render_owner_brief_detail(Some(&input.stage), Some(&brief));
                return (ThreadDriveState::NeedsOwner, detail, Some(brief));
            }
            OwnerAction::Publish => {
                let brief = build_owner_brief_evidence(
                    input.attempt,
                    input.assigned_worker.as_deref(),
                    input.tracked_head.as_deref(),
                    normalized_q,
                    false,
                    None,
                    Some("verified draft awaiting publication"),
                    None,
                );
                let detail = render_owner_brief_detail(Some(&input.stage), Some(&brief));
                return (ThreadDriveState::NeedsOwner, detail, Some(brief));
            }
            OwnerAction::Pass => {
                let brief = build_owner_brief_evidence(
                    input.attempt,
                    input.assigned_worker.as_deref(),
                    input.tracked_head.as_deref(),
                    normalized_q,
                    false,
                    None,
                    Some("review the current commit in The Pass"),
                    None,
                );
                let detail = render_owner_brief_detail(Some(&input.stage), Some(&brief));
                return (ThreadDriveState::NeedsOwner, detail, Some(brief));
            }
            // Never infer an actionable worker question from `OwnerAction::Question`
            // without a matched `PendingQuestionEvidence::Actionable`.
            OwnerAction::Question => {}
        }
    }
    if is_stopped_or_ready(input.stage.as_str()) {
        let reason = match normalized_q {
            PendingQuestionEvidence::Unavailable => format!(
                "no current owner action in `{}` (question evidence unavailable)",
                input.stage
            ),
            PendingQuestionEvidence::MismatchedOrAmbiguous { reason } => format!(
                "no current owner action in `{}` (unmatched worker question: {reason})",
                input.stage
            ),
            PendingQuestionEvidence::None | PendingQuestionEvidence::Actionable(_) => {
                format!("no current owner action in `{}`", input.stage)
            }
        };
        return (ThreadDriveState::Parked, reason, None);
    }
    if hold_active && input.stage == "queued" {
        return (
            ThreadDriveState::Parked,
            "queued while execution_hold is active".to_owned(),
            None,
        );
    }
    if input.in_active_land_queue {
        return (
            ThreadDriveState::Driving,
            "queued in Land Queue for merge verification".to_owned(),
            None,
        );
    }
    if input.has_active_revise_run {
        return (
            ThreadDriveState::Driving,
            "active revision run in progress for this PR".to_owned(),
            None,
        );
    }
    if is_driving_stage(input.stage.as_str()) {
        let reason = match normalized_q {
            PendingQuestionEvidence::None => format!("active in stage `{}`", input.stage),
            PendingQuestionEvidence::Unavailable => format!(
                "active in stage `{}` (stall nudge withheld: question evidence unavailable)",
                input.stage
            ),
            PendingQuestionEvidence::MismatchedOrAmbiguous { reason } => format!(
                "active in stage `{}` (stall nudge withheld: unmatched worker question ({reason}))",
                input.stage
            ),
            PendingQuestionEvidence::Actionable(_) => {
                format!("active in stage `{}`", input.stage)
            }
        };
        return (ThreadDriveState::Driving, reason, None);
    }
    if input.stage == "pr_open" {
        if input.has_unhandled_owner_changes && !input.auto_revise_enabled {
            let reason_text =
                "owner requested changes and automatic revision is disabled for this target";
            let brief = build_owner_brief_evidence(
                input.attempt,
                input.assigned_worker.as_deref(),
                input.tracked_head.as_deref(),
                normalized_q,
                false,
                None,
                input.owner_summary.as_deref(),
                Some(reason_text),
            );
            let detail = render_owner_brief_detail(Some(&input.stage), Some(&brief));
            return (ThreadDriveState::NeedsOwner, detail, Some(brief));
        }
        if input.has_unhandled_owner_changes && input.auto_revise_budget_unreadable {
            let reason_text = "owner requested changes and auto-revise ledger is unreadable";
            let brief = build_owner_brief_evidence(
                input.attempt,
                input.assigned_worker.as_deref(),
                input.tracked_head.as_deref(),
                normalized_q,
                false,
                None,
                input.owner_summary.as_deref(),
                Some(reason_text),
            );
            let detail = render_owner_brief_detail(Some(&input.stage), Some(&brief));
            return (ThreadDriveState::NeedsOwner, detail, Some(brief));
        }
        if input.auto_revise_cap_reached && input.has_unhandled_owner_changes {
            let reason_text = "owner requested changes and auto-revise cap reached";
            let brief = build_owner_brief_evidence(
                input.attempt,
                input.assigned_worker.as_deref(),
                input.tracked_head.as_deref(),
                normalized_q,
                false,
                None,
                input.owner_summary.as_deref(),
                Some(reason_text),
            );
            let detail = render_owner_brief_detail(Some(&input.stage), Some(&brief));
            return (ThreadDriveState::NeedsOwner, detail, Some(brief));
        }
        if input.ci_observation_invalid || input.owner_feedback_invalid {
            return (
                ThreadDriveState::WaitingExternal,
                "open PR has unreadable cached CI or owner-review observation".to_owned(),
                None,
            );
        }
        if !input.failing_ci_checks.is_empty() {
            return (
                ThreadDriveState::WaitingExternal,
                format!(
                    "open PR has {} failing required CI check(s)",
                    input.failing_ci_checks.len()
                ),
                None,
            );
        }
        if input.has_unhandled_owner_changes {
            return (
                ThreadDriveState::WaitingExternal,
                "open PR awaiting automatic revision for owner changes".to_owned(),
                None,
            );
        }
        return (
            ThreadDriveState::WaitingExternal,
            "open PR awaiting review or landing".to_owned(),
            None,
        );
    }
    (
        ThreadDriveState::Parked,
        format!("unclassified stage `{}`", input.stage),
        None,
    )
}

pub fn proposal_fingerprint(
    action: ExpediterActionKind,
    run_id: &str,
    stage: &str,
    anchor: &str,
) -> String {
    let mut h = Sha256::new();
    h.update(b"order-up:expediter:v1\0");
    h.update(action.as_str().as_bytes());
    h.update(b"\0");
    h.update(run_id.as_bytes());
    h.update(b"\0");
    h.update(stage.as_bytes());
    h.update(b"\0");
    h.update(anchor.as_bytes());
    hex::encode(h.finalize())
}

/// Bounded, unambiguous SHA-256 episode digest for one Expediter stall
/// inspection over exact `(run_id, attempt, stage, updated_nanos,
/// worker_agent_id, session_uuid, session_finished_nanos,
/// latest_worker_progress_nanos)`.
///
/// Uses length-prefixed big-endian canonical framing so arbitrarily long worker
/// or session identities (even exceeding `MAX_EVENT_SOURCE_ID_CHARS = 256`) and
/// single-nanosecond timestamp shifts never collide or truncate.
#[allow(clippy::too_many_arguments)]
pub fn expediter_stall_episode_digest(
    run_id: &str,
    attempt: i64,
    stage: &str,
    updated_nanos: i128,
    worker_agent_id: &str,
    session_uuid: &str,
    session_finished_nanos: Option<i128>,
    latest_worker_progress_nanos: Option<i128>,
) -> String {
    let mut h = Sha256::new();
    let feed_str = |hasher: &mut Sha256, s: &str| {
        hasher.update((s.len() as u64).to_be_bytes());
        hasher.update(s.as_bytes());
    };
    let feed_opt_nanos = |hasher: &mut Sha256, opt: Option<i128>| match opt {
        None => hasher.update([0u8]),
        Some(ns) => {
            hasher.update([1u8]);
            hasher.update(ns.to_be_bytes());
        }
    };
    h.update(b"order-up:expediter:stall-inspect:v1\0");
    feed_str(&mut h, run_id);
    h.update(attempt.to_be_bytes());
    feed_str(&mut h, stage);
    h.update(updated_nanos.to_be_bytes());
    feed_str(&mut h, worker_agent_id);
    feed_str(&mut h, session_uuid);
    feed_opt_nanos(&mut h, session_finished_nanos);
    feed_opt_nanos(&mut h, latest_worker_progress_nanos);
    hex::encode(h.finalize())
}

/// Deterministic `attempt_events.source_event_id` for one stall-inspection
/// episode (`"expediter:stall-inspect:v1:<64-hex>"`, always 91 ASCII chars).
pub fn expediter_stall_source_event_id(episode_digest: &str) -> String {
    format!("{EXPEDITER_STALL_INSPECT_EVENT_PREFIX}{episode_digest}")
}

/// Verified controller-side facts rendered into one bounded Expediter
/// stall-inspection `attempt_events` note. Deliberately omits all raw worker
/// stdout, prompts, and run summaries.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ExpediterStallInspectionNoteParams<'a> {
    pub stage: &'a str,
    pub attempt: i64,
    pub worker_agent_id: &'a str,
    pub session_uuid: &'a str,
    pub session_status: &'a str,
    pub silent_secs: i64,
    pub threshold_secs: u64,
    pub worker_event_count: usize,
    pub session_finished_nanos: Option<i128>,
    pub latest_worker_progress_nanos: Option<i128>,
}

fn clip_stall_note_identity(raw: &str) -> String {
    const MAX_DISPLAY_ID_CHARS: usize = 48;
    let total_chars = raw.chars().count();
    if total_chars <= MAX_DISPLAY_ID_CHARS {
        raw.to_owned()
    } else {
        let prefix: String = raw.chars().take(MAX_DISPLAY_ID_CHARS).collect();
        format!("{prefix}..len={total_chars}")
    }
}

fn format_opt_utc_nanos_for_note(opt: Option<i128>) -> String {
    opt.and_then(|ns| OffsetDateTime::from_unix_timestamp_nanos(ns).ok())
        .and_then(crate::try_format_utc_rfc3339)
        .unwrap_or_else(|| "none".to_owned())
}

/// Renders one factual, strictly bounded `controller/note` summary for an
/// Expediter stall-inspection episode without including raw worker output.
pub fn render_expediter_stall_inspection_note(
    params: &ExpediterStallInspectionNoteParams<'_>,
) -> String {
    let display_worker = clip_stall_note_identity(params.worker_agent_id);
    let display_session = clip_stall_note_identity(params.session_uuid);
    let last_progress = format_opt_utc_nanos_for_note(params.latest_worker_progress_nanos);
    let session_finished = format_opt_utc_nanos_for_note(params.session_finished_nanos);
    let silent = params.silent_secs.max(0);
    format!(
        "{EXPEDITER_STALL_INSPECT_SUMMARY_PREFIX} stage={} attempt={} worker={display_worker} session_id={display_session} session={} silent={silent}s threshold={}s worker_events={} last_worker_progress={last_progress} session_finished={session_finished} (read-only note; no worker nudge sent).",
        params.stage,
        params.attempt,
        params.session_status,
        params.threshold_secs,
        params.worker_event_count,
    )
}

/// Sweep evaluation clock accepted by [`evaluate_expediter_sweep`]: accepts
/// either a whole-second Unix timestamp (`i64`) or a lossless UTC [`OffsetDateTime`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SweepClock {
    now_nanos: i128,
}

impl From<i64> for SweepClock {
    fn from(now_unix: i64) -> Self {
        Self {
            now_nanos: i128::from(now_unix) * 1_000_000_000,
        }
    }
}

impl From<OffsetDateTime> for SweepClock {
    fn from(dt: OffsetDateTime) -> Self {
        Self {
            now_nanos: dt.unix_timestamp_nanos(),
        }
    }
}

/// Shared per-run drive classification and proposal candidate evaluation used
/// by both [`evaluate_expediter_sweep`] and sole-writer revalidation so reason
/// strings, planner precedence, nanosecond thresholds, and fingerprints stay
/// identical by construction.
pub fn evaluate_run_proposal_candidate(
    input: &RunDriveInput,
    cfg: &ExpediterConfig,
    hold_active: bool,
    now_nanos: i128,
) -> EvaluatedRunCandidate {
    let stall_threshold_nanos = i128::from(cfg.stall_threshold_secs) * 1_000_000_000;
    let ci_grace_nanos = i128::from(cfg.pr_ci_grace_secs) * 1_000_000_000;
    let review_stale_nanos = i128::from(cfg.pr_review_stale_secs) * 1_000_000_000;
    let needs_owner_brief_nanos = i128::from(cfg.needs_owner_brief_secs) * 1_000_000_000;

    let ci_evidence_future = input.ci_observed_nanos.is_some_and(|t| t > now_nanos)
        || input.ci_failed_latest_nanos.is_some_and(|t| t > now_nanos)
        || input
            .effective_ci_failed_since_nanos()
            .is_some_and(|t| t > now_nanos);
    let owner_evidence_future = input
        .owner_feedback_observed_nanos
        .is_some_and(|t| t > now_nanos)
        || input
            .owner_feedback_latest_submitted_nanos
            .is_some_and(|t| t > now_nanos);
    let ci_invalid = input.ci_observation_invalid || ci_evidence_future;
    let owner_invalid = input.owner_feedback_invalid || owner_evidence_future;

    let mut effective_input = input.clone();
    effective_input.owner_action = input.effective_owner_action(now_nanos);
    if ci_invalid {
        effective_input.ci_observation_invalid = true;
        effective_input.failing_ci_checks.clear();
    }
    if owner_invalid {
        effective_input.owner_feedback_invalid = true;
        effective_input.has_unhandled_owner_changes = false;
    }
    let normalized_q = normalize_question_evidence_for_run(
        input.attempt,
        input.assigned_worker.as_deref(),
        &input.question_evidence,
    );
    let (drive_state, reason, owner_brief) =
        classify_run_drive_state(&effective_input, &normalized_q, hold_active);

    if cfg.mode == ExpediterMode::Off || hold_active {
        return EvaluatedRunCandidate {
            drive_state,
            reason,
            owner_brief,
            candidate: None,
        };
    }

    // Invalid or future `runs.updated` never makes age-based work eligible.
    let age_nanos = if input.updated_invalid {
        None
    } else {
        now_nanos
            .checked_sub(input.effective_updated_nanos())
            .filter(|&d| d >= 0)
    };
    let candidate = if cfg.mode == ExpediterMode::Active {
        // Opt-in Active mode plans ONLY the supported bounded `EnqueueReviseForCi`
        // action (never unsupported nudges, auto-land, or live Paseo briefs) and
        // requires verified fresh CI + clean owner feedback, valid policy/caps,
        // lossless check identities, and elapsed grace across every failing check.
        match drive_state {
            ThreadDriveState::WaitingExternal
                if input.stage == "pr_open"
                    && !input.unknown_write_outcome
                    && matches!(normalized_q, PendingQuestionEvidence::None)
                    && !ci_invalid
                    && !owner_invalid
                    && input.ci_observed_nanos.is_some()
                    && input.owner_feedback_observed_nanos.is_some()
                    && !input.has_owner_changes_requested
                    && !input.has_unhandled_owner_changes
                    && input.auto_revise_enabled
                    && !input.auto_revise_cap_reached
                    && !input.auto_revise_budget_unreadable
                    && !input.has_active_revise_run
                    && !input.in_active_land_queue
                    && !input.failing_ci_checks.is_empty()
                    && !input.failing_ci_identities.is_empty()
                    && !input.ci_revise_batch_handled
                    && input.pr_url.is_some() =>
            {
                let valid_head = input
                    .tracked_head
                    .as_deref()
                    .filter(|h| crate::is_valid_git_sha1(h));
                let norm_pr_url = input
                    .pr_url
                    .as_deref()
                    .and_then(crate::forge::PrRef::parse_github_pr)
                    .map(|pr| pr.canonical_url());
                let earliest_elapsed = input
                    .effective_ci_failed_since_nanos()
                    .and_then(|ts| now_nanos.checked_sub(ts))
                    .filter(|&elapsed| elapsed >= ci_grace_nanos);
                let latest_elapsed = input
                    .ci_failed_latest_nanos
                    .or_else(|| input.effective_ci_failed_since_nanos())
                    .and_then(|ts| now_nanos.checked_sub(ts))
                    .filter(|&elapsed| elapsed >= ci_grace_nanos);
                match (valid_head, norm_pr_url, earliest_elapsed, latest_elapsed) {
                    (Some(head), Some(pr_url), Some(elapsed), Some(_))
                        if input.attempt >= 1
                            && input
                                .failing_ci_identities
                                .iter()
                                .all(|h| is_valid_sha256_hex(h)) =>
                    {
                        let ci_age_secs = (elapsed / 1_000_000_000) as i64;
                        let short_head: String = head.chars().take(12).collect();
                        let checks_list = input
                            .failing_ci_checks
                            .iter()
                            .take(3)
                            .map(|c| crate::land_queue::scrub_secrets(c))
                            .collect::<Vec<_>>()
                            .join(", ");
                        let sorted_identities: Vec<String> = input
                            .failing_ci_identities
                            .iter()
                            .cloned()
                            .collect::<BTreeSet<_>>()
                            .into_iter()
                            .collect();
                        let ci_key = ci_revise_batch_key(&pr_url, head, &sorted_identities);
                        let ci_auth = ActiveCiAuthorization {
                            attempt: input.attempt,
                            normalized_pr_url: pr_url,
                            tracked_head: head.to_owned(),
                            batch_key: ci_key.clone(),
                            failing_identities: sorted_identities,
                        };
                        Some((
                            ExpediterActionKind::EnqueueReviseForCi,
                            crate::land_queue::scrub_secrets(&format!(
                                "Open PR for {} has failing required CI ({checks_list}) on `{short_head}` for {}m with no active revision; queue `pr-revise`.",
                                input.identifier,
                                ci_age_secs / 60
                            )),
                            format!("active:attempt:{}:ci:{head}:{ci_key}", input.attempt),
                            None,
                            Some(ci_auth),
                        ))
                    }
                    _ => None,
                }
            }
            _ => None,
        }
    } else {
        match drive_state {
            // Block stall nudges fail-closed whenever unresolved mismatched/ambiguous
            // or unavailable pending-question evidence exists for the run.
            ThreadDriveState::Driving
                if !input.in_active_land_queue
                    && !input.has_active_revise_run
                    && matches!(normalized_q, PendingQuestionEvidence::None) =>
            {
                age_nanos
                    .filter(|&elapsed| elapsed >= stall_threshold_nanos)
                    .map(|elapsed| {
                        let age_secs = (elapsed / 1_000_000_000) as i64;
                        (
                            ExpediterActionKind::NudgeOrInspect,
                            format!(
                                "Run {} has been in `{}` for {}m without stage movement; inspect worker or nudge.",
                                input.identifier,
                                input.stage,
                                age_secs / 60
                            ),
                            format!("attempt:{}:stall:{}", input.attempt, input.updated_unix),
                            None,
                            None,
                        )
                    })
            }
            ThreadDriveState::WaitingExternal
                if input.stage == "pr_open"
                    && !ci_invalid
                    && !owner_invalid
                    && !input.failing_ci_checks.is_empty()
                    && !input.has_active_revise_run
                    && !input.in_active_land_queue =>
            {
                // Require an explicit non-future CI failure timestamp past exact
                // fractional grace; never fall back to run age (`runs.updated`).
                let ci_age_nanos = input
                    .effective_ci_failed_since_nanos()
                    .and_then(|ts| now_nanos.checked_sub(ts))
                    .filter(|&elapsed| elapsed >= ci_grace_nanos);
                ci_age_nanos.map(|elapsed| {
                    let ci_age_secs = (elapsed / 1_000_000_000) as i64;
                    let head = input.tracked_head.as_deref().unwrap_or("unknown");
                    let short_head: String = head.chars().take(12).collect();
                    let checks_list = input
                        .failing_ci_checks
                        .iter()
                        .take(3)
                        .map(|c| crate::land_queue::scrub_secrets(c))
                        .collect::<Vec<_>>()
                        .join(", ");
                    (
                        ExpediterActionKind::EnqueueReviseForCi,
                        crate::land_queue::scrub_secrets(&format!(
                            "Open PR for {} has failing required CI ({checks_list}) on `{short_head}` for {}m with no active revision; propose `pr-revise`.",
                            input.identifier,
                            ci_age_secs / 60
                        )),
                        format!("ci:{head}:{checks_list}"),
                        None,
                        None,
                    )
                })
            }
            ThreadDriveState::WaitingExternal
                if input.stage == "pr_open"
                    && !ci_invalid
                    && !owner_invalid
                    && input.failing_ci_checks.is_empty()
                    && !input.has_unhandled_owner_changes
                    && !input.has_active_revise_run
                    && !input.in_active_land_queue =>
            {
                age_nanos
                    .filter(|&elapsed| elapsed >= review_stale_nanos)
                    .map(|elapsed| {
                        let age_secs = (elapsed / 1_000_000_000) as i64;
                        let head = input.tracked_head.as_deref().unwrap_or("unknown");
                        let hint = if input.auto_bounds_enabled {
                            "eligible for auto_bounds check / Land Queue enrollment"
                        } else {
                            "awaiting owner review or Land Queue enrollment"
                        };
                        (
                            ExpediterActionKind::NudgeOwnerOrAutoLand,
                            format!(
                                "Open PR for {} has had no recorded run activity for {}h. No CI failures reported ({hint}).",
                                input.identifier,
                                age_secs / 3_600
                            ),
                            format!("stale-pr:{head}"),
                            None,
                            None,
                        )
                    })
            }
            ThreadDriveState::NeedsOwner => age_nanos
                .filter(|&elapsed| elapsed >= needs_owner_brief_nanos)
                .map(|elapsed| {
                    let age_secs = (elapsed / 1_000_000_000) as i64;
                    let anchor = if effective_input.owner_action == Some(OwnerAction::Pass)
                        && !input.unknown_write_outcome
                        && !matches!(normalized_q, PendingQuestionEvidence::Actionable(_))
                    {
                        format!("pass:{}", input.tracked_head.as_deref().unwrap_or_default())
                    } else {
                        match &owner_brief {
                            Some(brief) => match &brief.kind {
                                OwnerBriefKind::PendingWorkerQuestion(q) => format!(
                                    "attempt:{}:needs-owner:q:{}:{}:{}",
                                    q.attempt,
                                    q.question_id,
                                    q.worker_agent_id,
                                    input.updated_unix
                                ),
                                _ => {
                                    let head_clause = match brief.tracked_head.as_deref() {
                                        Some(h) => format!(":head:{h}"),
                                        None if input.stage == "pr_open" => format!(
                                            ":head:{}",
                                            input.tracked_head.as_deref().unwrap_or("unknown")
                                        ),
                                        None => String::new(),
                                    };
                                    format!(
                                        "attempt:{}:needs-owner:{}:{}{}:{}:{}",
                                        brief.attempt,
                                        brief.kind_tag(),
                                        brief.question_evidence.tag_str(),
                                        head_clause,
                                        input.updated_unix,
                                        reason
                                    )
                                }
                            },
                            None => format!(
                                "attempt:{}:needs-owner:{}:{}",
                                input.attempt, input.updated_unix, reason
                            ),
                        }
                    };
                    (
                        ExpediterActionKind::EmitActionBrief,
                        format!(
                            "{} owner brief ({}m): {}",
                            input.identifier,
                            age_secs / 60,
                            reason
                        ),
                        anchor,
                        owner_brief.clone(),
                        None,
                    )
                }),
            _ => None,
        }
    }
    .map(
        |(action, proposal_reason, anchor, prop_owner_brief, ci_authorization)| {
            let fingerprint = if let Some(ref auth) = ci_authorization {
                auth.expected_fingerprint(&input.run_id)
            } else {
                let pr = input.open_pr();
                let identity = pr.as_deref().unwrap_or(&input.run_id);
                proposal_fingerprint(action, identity, &input.stage, &anchor)
            };
            EvaluatedProposalCandidate {
                action,
                proposal_reason,
                fingerprint,
                owner_brief: prop_owner_brief,
                ci_authorization,
            }
        },
    );

    EvaluatedRunCandidate {
        drive_state,
        reason,
        owner_brief,
        candidate,
    }
}

/// Pure, deterministic classifier + Shadow Expediter tripwire evaluator with
/// exact nanosecond grace and age thresholds.
///
/// Zero I/O, zero LLM calls. When `hold_active` is true, runs are still classified
/// (with queued runs marked `Parked`) and no active-mutation proposals are emitted
/// (fail-closed). Missing, malformed, or future timestamps never make work eligible.
pub fn evaluate_expediter_sweep(
    inputs: &[RunDriveInput],
    prev_cooldowns: &BTreeMap<String, i64>,
    cfg: &ExpediterConfig,
    hold_active: bool,
    now: impl Into<SweepClock>,
) -> ExpediterSweepPlan {
    let now_nanos = now.into().now_nanos;
    let mut counts = DriveStateCounts::default();
    let mut tracked_runs = Vec::new();
    let mut proposals = Vec::new();
    let mut active_ci_authorizations = BTreeMap::new();
    let now_unix = i64::try_from(now_nanos.div_euclid(1_000_000_000)).unwrap_or(0);
    let cooldown = cfg.proposal_cooldown_secs as i64;

    let ordered = select_canonical_expediter_inputs(inputs, now_nanos);

    for input in ordered {
        let eval = evaluate_run_proposal_candidate(input, cfg, hold_active, now_nanos);
        counts.inc(eval.drive_state);
        if eval.drive_state != ThreadDriveState::Done {
            let mut tracked = TrackedRunDrive {
                run_id: input.run_id.clone(),
                identifier: input.identifier.clone(),
                target_id: input.target_id.clone(),
                stage: input.stage.clone(),
                drive_state: eval.drive_state,
                reason: eval.reason,
                updated_at: input.updated_unix,
                pr_url: input.pr_url.clone(),
                owner_brief: eval.owner_brief,
            };
            tracked.sanitize_display_fields();
            tracked_runs.push(tracked);
        }

        if proposals.len() >= cfg.max_proposals_per_pass {
            continue;
        }

        if let Some(cand) = eval.candidate {
            if prev_cooldowns
                .get(&cand.fingerprint)
                .is_some_and(|&prev_at| now_unix.saturating_sub(prev_at) < cooldown)
            {
                continue;
            }
            if let Some(auth) = cand.ci_authorization {
                active_ci_authorizations.insert(cand.fingerprint.clone(), auth);
            }
            let mut proposal = ExpediterProposal {
                fingerprint: cand.fingerprint,
                run_id: input.run_id.clone(),
                identifier: input.identifier.clone(),
                target_id: input.target_id.clone(),
                pr_url: input.pr_url.clone(),
                drive_state: eval.drive_state,
                action: cand.action,
                reason: cand.proposal_reason,
                proposed_at: now_unix,
                owner_brief: cand.owner_brief,
            };
            proposal.sanitize_display_fields();
            proposals.push(proposal);
        }
    }

    ExpediterSweepPlan {
        drive_counts: counts,
        tracked_runs,
        proposals,
        active_ci_authorizations,
    }
}

/// Build a concise digest posted to the dedicated Paseo `"Order Up Expediter"`
/// thread when new shadow proposals fire.
///
/// Shares [`render_expediter_proposal_detail`] and `render_owner_brief_detail`
/// with [`build_thread_handoff`] and Health so owner briefs never infer pending
/// worker questions from `needs_you` alone and never surface historical reply
/// advice as current.
pub fn build_thread_digest(
    state: &ExpediterState,
    new_proposals: &[ExpediterProposal],
    now_unix: i64,
) -> String {
    let mut lines = vec![format!(
        "[Order Up Expediter · {} mode · ts={now_unix}]",
        state.config.mode.as_str()
    )];
    lines.push(format!(
        "Workstream state: {} driving · {} waiting_external · {} needs_owner · {} parked",
        state.drive_counts.driving,
        state.drive_counts.waiting_external,
        state.drive_counts.needs_owner,
        state.drive_counts.parked,
    ));
    if !new_proposals.is_empty() {
        lines.push(format!("New shadow proposals ({}):", new_proposals.len()));
        for prop in new_proposals.iter().take(10) {
            let pr_suffix = prop
                .pr_url
                .as_deref()
                .map(|u| format!(" ({})", sanitize_pr_url(u)))
                .unwrap_or_default();
            let rendered_reason = render_expediter_proposal_detail(state, prop, false);
            lines.push(format!(
                "- [{}] {} ({}){}: {}",
                prop.action.as_str(),
                prop.identifier,
                prop.target_id,
                pr_suffix,
                rendered_reason
            ));
        }
    }
    lines.push("Use this snapshot only. Give the current owner decision count, then one concrete next step per PR. Do not compare to previous totals or repeat parked work. Shadow mode took no actions.".to_owned());
    crate::land_queue::scrub_secrets(&lines.join("\n"))
}

/// Build the initial seed prompt when creating or auto-rotating (compacting) the
/// dedicated Paseo `"Order Up Expediter"` thread from durable SQLite state.
///
/// Shares `render_owner_brief_detail` and [`build_thread_digest`] so digest
/// and handoff render identical evidence-backed owner briefs.
pub fn build_thread_handoff(
    state: &ExpediterState,
    rotation_reason: Option<ThreadRotationReason>,
    new_proposals: &[ExpediterProposal],
    now_unix: i64,
) -> String {
    let mut lines = vec![
        "You are the **Order Up Expediter** thread — keeps active work moving (status & follow-ups only).".to_owned(),
        "Scope: provide concise status overviews and track in-flight workstreams. Do not start new features or unrelated tasks here; if asked to create new work, direct the owner to start a dedicated workspace thread.".to_owned(),
        "Durable workstream state lives in Order Up SQLite (`settings[\"workstream_expediter\"]`), not in chat memory.".to_owned(),
        "Evidence rule: never infer a pending worker question from `needs_you` or an assigned agent alone. Offer a worker reply only when an actionable pending question is explicitly matched to the current attempt, worker, and question ID. Distinguish explicit no-question from unavailable evidence, and preserve unknown write outcomes for reconciliation without reply, nudge, or replay.".to_owned(),
    ];
    if let Some(reason) = rotation_reason {
        let label = match reason {
            ThreadRotationReason::TurnLimitReached => "turn limit reached",
            ThreadRotationReason::AgeLimitReached => "age limit reached",
        };
        lines.push(format!(
            "This thread was automatically rotated ({label}) and re-seeded cleanly from SQLite."
        ));
    }
    lines.push(String::new());
    lines.push(format!(
        "Current ThreadDriveState counts: {} driving · {} waiting_external · {} needs_owner · {} parked",
        state.drive_counts.driving,
        state.drive_counts.waiting_external,
        state.drive_counts.needs_owner,
        state.drive_counts.parked,
    ));
    let active_snapshot: Vec<&TrackedRunDrive> = state
        .tracked_runs
        .iter()
        .filter(|run| run.drive_state != ThreadDriveState::Parked)
        .filter(|run| {
            !new_proposals
                .iter()
                .take(10)
                .any(|p| p.run_id == run.run_id)
        })
        .take(12)
        .collect();
    if !active_snapshot.is_empty() {
        lines.push("Tracked open workstreams:".to_owned());
        for run in active_snapshot {
            let pr_suffix = run
                .pr_url
                .as_deref()
                .map(|u| format!(" · {}", sanitize_pr_url(u)))
                .unwrap_or_default();
            let rendered_reason = if run.drive_state == ThreadDriveState::NeedsOwner {
                render_owner_brief_detail(Some(&run.stage), run.owner_brief.as_ref())
            } else {
                crate::land_queue::scrub_secrets(&run.reason)
            };
            lines.push(format!(
                "- {} [{}] ({} / {}): {}{}",
                run.identifier,
                run.drive_state.as_str(),
                run.target_id,
                run.stage,
                rendered_reason,
                pr_suffix
            ));
        }
    }
    if !new_proposals.is_empty() {
        lines.push(String::new());
        lines.push(build_thread_digest(state, new_proposals, now_unix));
    } else {
        lines.push(
            "Acknowledge this handoff briefly in 1–2 sentences and wait quietly until the owner asks for an overview or the controller posts new proposals."
                .to_owned(),
        );
    }
    crate::land_queue::scrub_secrets(&lines.join("\n"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn sample_input(run_id: &str, stage: &str, updated_unix: i64) -> RunDriveInput {
        RunDriveInput {
            run_id: run_id.to_owned(),
            identifier: format!("DEMO-{run_id}"),
            target_id: "demo".to_owned(),
            stage: stage.to_owned(),
            attempt: 1,
            assigned_worker: None,
            cancel: false,
            updated_unix,
            updated_nanos: None,
            updated_invalid: false,
            pr_url: None,
            tracked_head: None,
            reviewed_head: None,
            owner_action: match stage {
                "publication_attention" => Some(OwnerAction::PublicationAttention),
                "ready" => Some(OwnerAction::Publish),
                _ => None,
            },
            question_evidence: PendingQuestionEvidence::None,
            unknown_write_outcome: false,
            review_finding: None,
            owner_summary: None,
            in_active_land_queue: false,
            has_active_revise_run: false,
            failing_ci_checks: Vec::new(),
            failing_ci_identities: Vec::new(),
            ci_revise_batch_handled: false,
            ci_failed_since_unix: None,
            ci_failed_since_nanos: None,
            ci_failed_latest_nanos: None,
            ci_observed_nanos: None,
            ci_observation_invalid: false,
            has_owner_changes_requested: false,
            has_unhandled_owner_changes: false,
            owner_feedback_observed_nanos: None,
            owner_feedback_latest_submitted_nanos: None,
            owner_feedback_invalid: false,
            auto_revise_enabled: true,
            auto_revise_cap_reached: false,
            auto_revise_budget_unreadable: false,
            auto_bounds_enabled: false,
        }
    }

    #[test]
    fn config_default_is_shadow_and_validates_bounds() {
        let cfg = ExpediterConfig::default();
        assert_eq!(cfg.mode, ExpediterMode::Shadow);
        assert!(cfg.paseo_thread_enabled);
        assert!(cfg.validate().is_ok());

        for bad in [
            ExpediterConfig {
                sweep_interval_secs: 10,
                ..ExpediterConfig::default()
            },
            ExpediterConfig {
                stall_threshold_secs: 60,
                ..ExpediterConfig::default()
            },
            ExpediterConfig {
                thread_max_turns: 1,
                ..ExpediterConfig::default()
            },
            ExpediterConfig {
                max_proposals_per_pass: 0,
                ..ExpediterConfig::default()
            },
        ] {
            assert!(bad.validate().is_err());
        }
    }

    #[test]
    fn try_parse_fails_closed_on_malformed_positional_duplicate_keys_and_bad_thread() {
        let absent = ExpediterState::try_parse_str(None, None).unwrap();
        assert_eq!(absent.config.mode, ExpediterMode::Shadow);

        // Duplicate keys at root or nested object must fail closed.
        let valid_json = serde_json::to_string(&absent).unwrap();
        let dup_cooldown = valid_json.replacen(
            r#""cooldowns":{}"#,
            r#""cooldowns":{"a":1},"cooldowns":{}"#,
            1,
        );
        assert!(ExpediterState::try_parse_str(Some(&dup_cooldown), None).is_err());

        let mut missing_thread = serde_json::to_value(&absent).unwrap();
        missing_thread.as_object_mut().unwrap().remove("thread");
        assert!(ExpediterState::try_parse(Some(&missing_thread), None).is_err());
        assert_eq!(
            ExpediterState::try_parse_str(Some(&valid_json), None).unwrap(),
            absent
        );

        // Non-UUID thread agent_id and invalid thread timestamps must fail closed.
        for bad_thread in [
            json!({
                "agent_id": "not-a-uuid-💀",
                "created_at": 1000,
                "turn_count": 1,
                "last_posted_at": 1000,
                "rotations": 0
            }),
            json!({
                "agent_id": "00000000-0000-0000-0000-000000000001",
                "created_at": 0,
                "turn_count": 1,
                "last_posted_at": 1000,
                "rotations": 0
            }),
            json!({
                "agent_id": "00000000-0000-0000-0000-000000000001",
                "created_at": 1000,
                "turn_count": 1,
                "last_posted_at": 900,
                "rotations": 0
            }),
        ] {
            let mut val = serde_json::to_value(&absent).unwrap();
            val["thread"] = bad_thread;
            assert!(ExpediterState::try_parse(Some(&val), None).is_err());
        }

        // Positional JSON arrays and malformed structures must fail closed.
        for bad in [
            json!({}),
            json!([]),
            json!([{}, null, null, {}, [], [], {}, null]),
            json!({
                "config": ["shadow", 300, 1800, 600, 14400, 300, 3600, 20, true, 40, 604800],
                "last_sweep_at": null,
                "last_summary": null,
                "drive_counts": {"driving":0,"waiting_external":0,"needs_owner":0,"done":0,"parked":0},
                "tracked_runs": [],
                "recent_proposals": [],
                "cooldowns": {},
                "thread": null
            }),
            json!({
                "config": {},
                "last_sweep_at": null,
                "last_summary": null,
                "drive_counts": [0, 0, 0, 0, 0],
                "tracked_runs": [],
                "recent_proposals": [],
                "cooldowns": {},
                "thread": null
            }),
            json!({
                "config": {},
                "last_sweep_at": null,
                "last_summary": null,
                "drive_counts": {"driving":0,"waiting_external":0,"needs_owner":0,"done":0,"parked":0},
                "tracked_runs": [["r1", "id", "t", "coding", "driving", "ok", 1, null]],
                "recent_proposals": [],
                "cooldowns": {},
                "thread": null
            }),
            json!({
                "config": {"unknown_field": true},
                "last_sweep_at": null,
                "last_summary": null,
                "drive_counts": {"driving":0,"waiting_external":0,"needs_owner":0,"done":0,"parked":0},
                "tracked_runs": [],
                "recent_proposals": [],
                "cooldowns": {},
                "thread": null
            }),
        ] {
            assert!(
                ExpediterState::try_parse(Some(&bad), None).is_err(),
                "must reject malformed state: {bad}"
            );
        }

        // Round-trip of canonical serialized state succeeds.
        let val = serde_json::to_value(&absent).unwrap();
        assert_eq!(ExpediterState::try_parse(Some(&val), None).unwrap(), absent);
    }

    #[test]
    fn covers_full_active_and_terminal_stage_vocabulary() {
        let now = 100_000;
        let cases: &[(&str, ThreadDriveState)] = &[
            ("claiming", ThreadDriveState::Driving),
            ("queued", ThreadDriveState::Driving),
            ("preparing", ThreadDriveState::Driving),
            ("coding", ThreadDriveState::Driving),
            ("packaging", ThreadDriveState::Driving),
            ("verification_queued", ThreadDriveState::Driving),
            ("checking", ThreadDriveState::Driving),
            ("review_queued", ThreadDriveState::Driving),
            ("reviewing", ThreadDriveState::Driving),
            ("publish_queued", ThreadDriveState::Driving),
            ("publishing", ThreadDriveState::Driving),
            ("publication_retry", ThreadDriveState::Driving),
            ("landing", ThreadDriveState::Driving),
            ("pr_open", ThreadDriveState::WaitingExternal),
            ("needs_you", ThreadDriveState::Parked),
            ("failed", ThreadDriveState::Parked),
            ("interrupted", ThreadDriveState::Parked),
            ("publication_attention", ThreadDriveState::NeedsOwner),
            ("ready", ThreadDriveState::NeedsOwner),
            ("done", ThreadDriveState::Done),
            ("merged", ThreadDriveState::Done),
            ("closed", ThreadDriveState::Done),
            ("cancelled", ThreadDriveState::Done),
            ("superseded", ThreadDriveState::Done),
            ("abandoned", ThreadDriveState::Done),
        ];
        for (stage, expected) in cases {
            let input = sample_input(stage, stage, now - 10);
            let (got, _, _) =
                classify_run_drive_state(&input, &PendingQuestionEvidence::None, false);
            assert_eq!(got, *expected, "stage `{stage}` misclassified");
        }
        // Obsolete `ready` without confirmed `OwnerAction::Publish` stays Parked,
        // and bare `OwnerAction::Question` without matched actionable evidence stays Parked.
        let mut obsolete_ready = sample_input("obs-ready", "ready", now - 10);
        obsolete_ready.owner_action = None;
        assert_eq!(
            classify_run_drive_state(&obsolete_ready, &PendingQuestionEvidence::None, false).0,
            ThreadDriveState::Parked
        );
        let mut bare_q = sample_input("bare-q", "needs_you", now - 10);
        bare_q.owner_action = Some(OwnerAction::Question);
        assert_eq!(
            classify_run_drive_state(&bare_q, &PendingQuestionEvidence::None, false).0,
            ThreadDriveState::Parked
        );
    }

    #[test]
    fn stopped_runs_and_obsolete_drafts_do_not_inflate_owner_decisions() {
        let cfg = ExpediterConfig::default();
        let now = 100_000;
        let mut inputs = Vec::new();
        for (i, stage) in ["needs_you", "failed", "interrupted", "ready"]
            .iter()
            .enumerate()
        {
            let mut stop = sample_input(&format!("stop-{i}"), stage, 10);
            stop.owner_action = None;
            inputs.push(stop);
        }
        // Bare `OwnerAction::Question` without matched `PendingQuestionEvidence::Actionable`
        // must never infer an actionable question or inflate `needs_owner`.
        let mut unbacked_q = sample_input("stop-unbacked-q", "needs_you", 10);
        unbacked_q.owner_action = Some(OwnerAction::Question);
        inputs.push(unbacked_q);

        let mut question = sample_input("question", "needs_you", 10);
        question.owner_action = Some(OwnerAction::Question);
        question.assigned_worker = Some("worker-q1".into());
        question.question_evidence =
            PendingQuestionEvidence::Actionable(ActionablePendingQuestion {
                attempt: 1,
                question_id: "q-stop-1".into(),
                worker_agent_id: "worker-q1".into(),
                prompt_excerpt: Some("Choose option A or B?".into()),
            });
        inputs.push(question);
        let mut draft = sample_input("draft", "ready", 10);
        draft.owner_action = Some(OwnerAction::Publish);
        draft.reviewed_head = Some("a".repeat(40));
        draft.tracked_head = draft.reviewed_head.clone();
        draft.include_pass(Some(&"a".repeat(40)));
        assert_eq!(draft.owner_action, Some(OwnerAction::Publish));
        inputs.push(draft);

        let mut approval = sample_input("approval", "pr_open", 10);
        approval.reviewed_head = Some("b".repeat(40));
        approval.tracked_head = approval.reviewed_head.clone();
        approval.include_pass(Some(&"c".repeat(40)));
        assert_eq!(approval.owner_action, None);
        approval.include_pass(Some(&"b".repeat(40)));
        assert_eq!(approval.owner_action, Some(OwnerAction::Pass));
        inputs.push(approval);
        let plan = evaluate_expediter_sweep(&inputs, &BTreeMap::new(), &cfg, false, now);
        assert_eq!(plan.drive_counts.needs_owner, 3);
        assert_eq!(plan.drive_counts.parked, 5);
        assert_eq!(plan.proposals.len(), 3);
        assert!(plan.proposals.iter().all(|p| !p.run_id.starts_with("stop")));
    }

    #[test]
    fn one_pr_has_one_wait_one_reminder_and_one_cooldown_across_observers() {
        let cfg = ExpediterConfig {
            max_proposals_per_pass: 2,
            ..Default::default()
        };
        let now = 100_000;
        let mut current = sample_input("current", "pr_open", 500);
        current.pr_url = Some("https://github.com/acme/demo/pull/284".into());
        current.reviewed_head = Some("a".repeat(40));
        current.tracked_head = current.reviewed_head.clone();
        let mut old = current.clone();
        old.run_id = "old".into();
        old.pr_url = Some("https://github.com/Acme/Demo/pull/284/".into());
        old.reviewed_head = Some("b".repeat(40));
        old.updated_unix += 100;
        let mut older = old.clone();
        older.run_id = "older".into();
        older.updated_unix = 10;
        let mut other = current.clone();
        other.pr_url = Some("https://github.com/another/demo/pull/284".into());
        other.run_id = "other".into();
        let mut inputs = vec![old, current.clone(), older, other];
        let plan = evaluate_expediter_sweep(&inputs, &BTreeMap::new(), &cfg, false, now);
        assert_eq!(plan.drive_counts.waiting_external, 2);
        assert_eq!(plan.tracked_runs.len(), 2);
        assert_eq!(plan.proposals.len(), 2);
        assert_eq!(plan.proposals[0].run_id, "current");
        assert_eq!(plan.proposals[1].run_id, "other");
        inputs.reverse();
        assert_eq!(
            plan,
            evaluate_expediter_sweep(&inputs, &BTreeMap::new(), &cfg, false, now)
        );
        let mut state = ExpediterState::default();
        let accepted = state.apply_sweep(&plan, now);
        let digest = build_thread_digest(&state, &accepted, now);
        assert_eq!(digest.matches("acme/demo/pull/284").count(), 1);
        let handoff = build_thread_handoff(&state, None, &accepted, now);
        assert_eq!(handoff.matches("acme/demo/pull/284").count(), 1);
        current.run_id = "replacement".into();
        let sweep =
            |input| evaluate_expediter_sweep(&[input], &state.cooldowns, &cfg, false, now + 60);
        assert!(sweep(current.clone()).proposals.is_empty());
        current.tracked_head = Some("c".repeat(40));
        current.reviewed_head = current.tracked_head.clone();
        assert_eq!(sweep(current).proposals.len(), 1);
    }

    #[test]
    fn classifies_drive_states_and_emits_bounded_shadow_proposals() {
        let now = 100_000;
        let cfg = ExpediterConfig::default();

        let mut pr_ci_fail = sample_input("ci", "pr_open", now - 900);
        pr_ci_fail.pr_url = Some("https://github.com/acme/demo/pull/10".to_owned());
        pr_ci_fail.tracked_head = Some("a".repeat(40));
        pr_ci_fail.failing_ci_checks = vec!["cargo-test".to_owned()];
        pr_ci_fail.ci_failed_since_unix = Some(now - 700);

        let mut pr_stale = sample_input("stale", "pr_open", now - 20_000);
        pr_stale.pr_url = Some("https://github.com/acme/demo/pull/11".to_owned());
        pr_stale.tracked_head = Some("b".repeat(40));
        pr_stale.auto_bounds_enabled = true;

        // Corrupt auto-revise ledger + owner CHANGES_REQUESTED must fail closed to NeedsOwner.
        let mut pr_corrupt_budget = sample_input("corrupt", "pr_open", now - 600);
        pr_corrupt_budget.pr_url = Some("https://github.com/acme/demo/pull/12".to_owned());
        pr_corrupt_budget.tracked_head = Some("c".repeat(40));
        pr_corrupt_budget.has_unhandled_owner_changes = true;
        pr_corrupt_budget.auto_revise_budget_unreadable = true;

        let stalled_packaging = sample_input("stall", "packaging", now - 2_400);
        let fresh_coding = sample_input("fresh", "coding", now - 60);
        let mut needs_you = sample_input("need", "needs_you", now - 600);
        needs_you.assigned_worker = Some("worker-need-1".to_owned());
        needs_you.owner_action = Some(OwnerAction::Question);
        needs_you.question_evidence =
            PendingQuestionEvidence::Actionable(ActionablePendingQuestion {
                attempt: 1,
                question_id: "q-need-1".to_owned(),
                worker_agent_id: "worker-need-1".to_owned(),
                prompt_excerpt: Some("Choose fallback strategy?".to_owned()),
            });
        let stopped_no_action = sample_input("stopped-no-act", "needs_you", now - 600);
        let done = sample_input("done", "merged", now - 10);

        let inputs = vec![
            pr_ci_fail,
            pr_stale,
            pr_corrupt_budget,
            stalled_packaging,
            fresh_coding,
            needs_you,
            stopped_no_action,
            done,
        ];
        let plan = evaluate_expediter_sweep(&inputs, &BTreeMap::new(), &cfg, false, now);
        assert_eq!(plan.drive_counts.driving, 2);
        assert_eq!(plan.drive_counts.waiting_external, 2);
        assert_eq!(plan.drive_counts.needs_owner, 2);
        assert_eq!(plan.drive_counts.parked, 1);
        assert_eq!(plan.drive_counts.done, 1);
        assert_eq!(plan.proposals.len(), 5);

        // Apply to state and verify cooldown suppresses duplicates on immediate re-sweep.
        let mut state = ExpediterState::default();
        let accepted_1 = state.apply_sweep(&plan, now);
        assert_eq!(accepted_1.len(), 5);
        let plan_2 = evaluate_expediter_sweep(&inputs, &state.cooldowns, &cfg, false, now + 60);
        assert!(plan_2.proposals.is_empty());

        // Execution hold parks queued runs and suppresses proposals fail-closed.
        let queued = vec![sample_input("q1", "queued", now - 5_000)];
        let held_plan = evaluate_expediter_sweep(&queued, &BTreeMap::new(), &cfg, true, now);
        assert_eq!(held_plan.drive_counts.parked, 1);
        assert!(held_plan.proposals.is_empty());
    }

    #[test]
    fn thread_rotation_triggers_on_turn_limit_or_age() {
        let cfg = ExpediterConfig::default();
        let th = ExpediterThreadState {
            agent_id: "00000000-0000-0000-0000-000000000001".to_owned(),
            created_at: 10_000,
            turn_count: 10,
            last_posted_at: 10_500,
            rotations: 0,
            last_rotated_at: None,
        };
        assert!(th.validate().is_ok());
        assert_eq!(th.needs_rotation(&cfg, 11_000), None);
        assert_eq!(
            th.needs_rotation(&cfg, 10_000 + cfg.thread_max_age_secs as i64),
            Some(ThreadRotationReason::AgeLimitReached)
        );
        let full = ExpediterThreadState {
            turn_count: cfg.thread_max_turns,
            ..th
        };
        assert_eq!(
            full.needs_rotation(&cfg, 11_000),
            Some(ThreadRotationReason::TurnLimitReached)
        );
    }

    #[test]
    fn multibyte_tracked_head_and_auto_revise_eligibility_classify_safely() {
        let now = 20_000_i64;
        let cfg = ExpediterConfig::default();

        // Multibyte head crossing byte offset 12 must never panic.
        let mut ci_run = sample_input("ci-utf8", "pr_open", now - 4_000);
        ci_run.tracked_head = Some("abcdefghij🔥klmn".to_owned());
        ci_run.failing_ci_checks = vec!["check".to_owned()];
        ci_run.ci_failed_since_unix = Some(now - 900);
        let plan = evaluate_expediter_sweep(&[ci_run], &BTreeMap::new(), &cfg, false, now);
        assert_eq!(plan.proposals.len(), 1);
        assert!(plan.proposals[0].reason.contains("abcdefghij🔥k"));

        // Opted-out target with unhandled owner CHANGES_REQUESTED must surface as NeedsOwner.
        let mut opted_out = sample_input("opt-out", "pr_open", now - 100);
        opted_out.has_unhandled_owner_changes = true;
        opted_out.auto_revise_enabled = false;
        let plan = evaluate_expediter_sweep(&[opted_out], &BTreeMap::new(), &cfg, false, now);
        assert_eq!(plan.drive_counts.needs_owner, 1);
        assert!(plan.tracked_runs[0].reason.contains("disabled"));

        // Active revision run keeps the PR in Driving even if the cap was reached by that run.
        let mut revising = sample_input("rev-active", "pr_open", now - 100);
        revising.has_active_revise_run = true;
        revising.auto_revise_cap_reached = true;
        let plan = evaluate_expediter_sweep(&[revising], &BTreeMap::new(), &cfg, false, now);
        assert_eq!(plan.drive_counts.driving, 1);
        assert_eq!(plan.drive_counts.needs_owner, 0);

        // Externally supplied CI check names carrying credential assignments,
        // standalone JWTs, or AWS access keys must be scrubbed before persistence
        // in proposals or delivery to Paseo.
        let jwt_secret = "eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxMjM0NTY3ODkwIn0.sig1234567890";
        let aws_akia = "AKIAIOSFODNN7EXAMPLE";
        let aws_asia = "ASIAIOSFODNN7EXAMPLE";
        let mut secret_ci = sample_input("ci-secret", "pr_open", now - 4_000);
        secret_ci.tracked_head = Some("deadbeefcafebabe1234".to_owned());
        secret_ci.failing_ci_checks = vec![
            "deploy API_KEY=super_secret_val_42 token=ghp_fake987654321".to_owned(),
            format!("auth {jwt_secret} {aws_akia}"),
            format!("sts {aws_asia}"),
        ];
        secret_ci.ci_failed_since_unix = Some(now - 900);
        let secret_plan =
            evaluate_expediter_sweep(&[secret_ci], &BTreeMap::new(), &cfg, false, now);
        assert_eq!(secret_plan.proposals.len(), 1);
        let forbidden = [
            "super_secret_val_42",
            "ghp_fake987654321",
            jwt_secret,
            "eyJhbGciOiJIUzI1NiJ9",
            aws_akia,
            aws_asia,
        ];
        let reason = &secret_plan.proposals[0].reason;
        for secret in forbidden {
            assert!(!reason.contains(secret), "reason leaked {secret}");
        }
        let mut state = ExpediterState::default();
        let _ = state.apply_sweep(&secret_plan, now);
        let digest = build_thread_digest(&state, &secret_plan.proposals, now);
        let handoff = build_thread_handoff(&state, None, &secret_plan.proposals, now);
        for surface in [serde_json::to_string(&state).unwrap(), digest, handoff] {
            for secret in forbidden {
                assert!(!surface.contains(secret), "surface leaked {secret}");
            }
            // Scrubbing must remain idempotent across all credential shapes.
            assert_eq!(
                crate::land_queue::scrub_secrets(&surface),
                surface,
                "scrub_secrets must be idempotent"
            );
        }

        // Prefix overlap with sensitive assignment keys (including dot-qualified
        // keys and credential-bearing keys) must redact the assigned secret AND
        // redact any real credential embedded in the key itself.
        for (input_text, forbidden_parts) in [
            (
                "ASIA_ACCESS_TOKEN=private_value_123",
                &["private_value_123"][..],
            ),
            ("OUE_API_KEY=private_value_456", &["private_value_456"][..]),
            (
                "\"OUE_API_KEY\": \"private_value_789\"",
                &["private_value_789"][..],
            ),
            ("OUE_TOKEN: private_value_000", &["private_value_000"][..]),
            (
                "OUE_CONFIG.access_token=private_dot_eq_111",
                &["private_dot_eq_111"][..],
            ),
            (
                "OUE_CONFIG.access_token: private_dot_colon_222",
                &["private_dot_colon_222"][..],
            ),
            (
                "ghp_secret123456_token=private_both_333",
                &["ghp_secret123456", "private_both_333"][..],
            ),
            (
                "\"ghp_secret123456_token\": \"private_both_444\"",
                &["ghp_secret123456", "private_both_444"][..],
            ),
            (
                "oue_0123456789abcdef_token=private_both_555",
                &["oue_0123456789abcdef", "private_both_555"][..],
            ),
            (
                "AKIAIOSFODNN7EXAMPLE_token=private_both_666",
                &["AKIAIOSFODNN7EXAMPLE", "private_both_666"][..],
            ),
            (
                "Bearer ghp_nested_scheme_777_token=private_both_777",
                &["ghp_nested_scheme_777", "private_both_777"][..],
            ),
            (
                "token=ghp_nested_assign_888_token=private_both_888",
                &["ghp_nested_assign_888", "private_both_888"][..],
            ),
            (
                r#"\"ghp_escaped_json_999_token\": \"private_both_999\""#,
                &["ghp_escaped_json_999", "private_both_999"][..],
            ),
            (
                "OUE_CONFIG.ghp_embedded_dot_000_token=private_both_000",
                &["ghp_embedded_dot_000", "private_both_000"][..],
            ),
            (
                "Bearer config.OUE_TOKEN: private_qualified_111",
                &["private_qualified_111"][..],
            ),
            (
                "token=ghp_nested_bt_222_token=`private_bt_222`",
                &["ghp_nested_bt_222", "private_bt_222"][..],
            ),
            (
                "Bearer ghp_nested_bt_333_token=`private_bt_333`",
                &["ghp_nested_bt_333", "private_bt_333"][..],
            ),
            (
                r#"token=ghp_nested_eq_444_token="private_eq_444""#,
                &["ghp_nested_eq_444", "private_eq_444"][..],
            ),
            (
                r#"token=ghp_nested_esc_555_token=\"private_esc_555\""#,
                &["ghp_nested_esc_555", "private_esc_555"][..],
            ),
            (
                "Bearer config.AKIAx/access_token: private_slash_666",
                &["private_slash_666"][..],
            ),
            (
                "Bearer config.AKIAIOSFODNN7EXAMPLE/access_token: private_slash_777",
                &["AKIAIOSFODNN7EXAMPLE", "private_slash_777"][..],
            ),
            (
                "Bearer config[0].AKIAIOSFODNN7EXAMPLE/access_token: private_bracket_akia_111",
                &["AKIAIOSFODNN7EXAMPLE", "private_bracket_akia_111"][..],
            ),
            (
                "Bearer config[0].ASIAIOSFODNN7EXAMPLE/access_token: private_bracket_asia_222",
                &["ASIAIOSFODNN7EXAMPLE", "private_bracket_asia_222"][..],
            ),
            (
                "Bearer config[0].AKIAx/access_token: private_bracket_short_333",
                &["private_bracket_short_333"][..],
            ),
            (
                r#"Bearer "config:AKIAIOSFODNN7EXAMPLE/access_token": private_quoted_colon_akia_444"#,
                &["AKIAIOSFODNN7EXAMPLE", "private_quoted_colon_akia_444"][..],
            ),
            (
                r#"Bearer "config:ASIAIOSFODNN7EXAMPLE/access_token": private_quoted_colon_asia_555"#,
                &["ASIAIOSFODNN7EXAMPLE", "private_quoted_colon_asia_555"][..],
            ),
            (
                r#""config:AKIAIOSFODNN7EXAMPLE/access_token": "private_json_colon_akia_666""#,
                &["AKIAIOSFODNN7EXAMPLE", "private_json_colon_akia_666"][..],
            ),
            (
                r#""config:ASIAIOSFODNN7EXAMPLE/access_token": "private_json_colon_asia_777""#,
                &["ASIAIOSFODNN7EXAMPLE", "private_json_colon_asia_777"][..],
            ),
            (
                "token=ghp_nested_bt_ws_888_token=` Bearer private_bt_ws_888`",
                &["ghp_nested_bt_ws_888", "private_bt_ws_888"][..],
            ),
            (
                "Bearer ghp_nested_bt_ws_999_token=` Bearer private_bt_ws_999`",
                &["ghp_nested_bt_ws_999", "private_bt_ws_999"][..],
            ),
            (
                "Bearer ghp_nested_sch_ws_010_token=Bearer ` private_sch_ws_010`",
                &["ghp_nested_sch_ws_010", "private_sch_ws_010"][..],
            ),
            (
                r#"token=ghp_nested_esc_ws_020_token=\" Bearer private_esc_ws_020\""#,
                &["ghp_nested_esc_ws_020", "private_esc_ws_020"][..],
            ),
        ] {
            let scrubbed = crate::land_queue::scrub_secrets(input_text);
            for leaked_val in forbidden_parts {
                assert!(
                    !scrubbed.contains(leaked_val),
                    "scrub_secrets exposed `{leaked_val}` for `{input_text}` -> `{scrubbed}`"
                );
            }
            assert!(scrubbed.contains("[REDACTED]"));
            assert_eq!(crate::land_queue::scrub_secrets(&scrubbed), scrubbed);
        }

        // Repeated non-token `oue_` and slash-separated credential prefixes (with or
        // without an assignment delimiter) must run in linear O(n) time and still
        // scrub all secrets cleanly and idempotently.
        for (pathological, forbidden) in [
            (
                format!("{}token=after_oue_repeat_99", "oue_".repeat(25_000)),
                &["after_oue_repeat_99"][..],
            ),
            (format!("{}token", "ghp_x/".repeat(25_000)), &["ghp_x"][..]),
            (
                format!("{}token", "AKIAIOSFODNN7EXAMPLE/".repeat(25_000)),
                &["AKIAIOSFODNN7EXAMPLE"][..],
            ),
            (
                format!(
                    "{}token=after_slash_asia_99",
                    "ASIAIOSFODNN7EXAMPLE/".repeat(25_000)
                ),
                &["ASIAIOSFODNN7EXAMPLE", "after_slash_asia_99"][..],
            ),
        ] {
            let repeated_scrubbed = crate::land_queue::scrub_secrets(&pathological);
            for leaked_val in forbidden {
                assert!(
                    !repeated_scrubbed.contains(leaked_val),
                    "pathological scrub exposed `{leaked_val}`"
                );
            }
            assert_eq!(
                crate::land_queue::scrub_secrets(&repeated_scrubbed),
                repeated_scrubbed
            );
        }

        // URL userinfo must be removed from `pr_url` across sanitize_pr_url,
        // proposals, tracked runs, restored ledgers, and Paseo thread messages.
        let cred_url = "https://alice:opaque123@github.com/acme/demo/pull/1";
        assert_eq!(
            sanitize_pr_url(cred_url),
            "https://github.com/acme/demo/pull/1"
        );
        assert_eq!(
            sanitize_pr_url("https://alice:p@ss@github.com/acme/demo/pull/1?token=secret999"),
            "https://github.com/acme/demo/pull/1?token=[REDACTED]"
        );
        assert_eq!(
            sanitize_pr_url("//bob:pw99@github.com/acme/demo/pull/2"),
            "//github.com/acme/demo/pull/2"
        );
        assert_eq!(
            sanitize_pr_url("https://example.invalid/pr/1?next=//alice:opaque@other.invalid/"),
            "https://example.invalid/pr/1?next=//other.invalid/"
        );
        assert_eq!(
            sanitize_pr_url("https://example.invalid/pr/1?next=//alice:opaque@other.invalid&ok=1"),
            "https://example.invalid/pr/1?next=//other.invalid&ok=1"
        );
        assert_eq!(
            sanitize_pr_url("https://example.invalid/a///alice:opaque@other.invalid/p"),
            "https://example.invalid/a///other.invalid/p"
        );
        assert_eq!(
            sanitize_pr_url("https://alice:opaque,part;x&y@example.invalid/pr/1"),
            "https://example.invalid/pr/1"
        );
        assert_eq!(
            sanitize_pr_url(
                "https://example.invalid/pr/1?next=//alice:opaque,part;x&y@other.invalid/p"
            ),
            "https://example.invalid/pr/1?next=//other.invalid/p"
        );
        let mut prop_with_url = ExpediterProposal {
            fingerprint: "fp-url-1".to_owned(),
            run_id: "r-url-1".to_owned(),
            identifier: "DEMO-URL".to_owned(),
            target_id: "demo".to_owned(),
            pr_url: Some(cred_url.to_owned()),
            drive_state: ThreadDriveState::WaitingExternal,
            action: ExpediterActionKind::EnqueueReviseForCi,
            reason: "CI check failed".to_owned(),
            proposed_at: now,
            owner_brief: None,
        };
        let mut run_with_url = TrackedRunDrive {
            run_id: "r-url-1".to_owned(),
            identifier: "DEMO-URL".to_owned(),
            target_id: "demo".to_owned(),
            stage: "pr_open".to_owned(),
            drive_state: ThreadDriveState::WaitingExternal,
            reason: "Waiting on CI".to_owned(),
            updated_at: now,
            pr_url: Some(cred_url.to_owned()),
            owner_brief: None,
        };
        // Even before calling sanitize_display_fields, digest & handoff strip userinfo.
        let raw_state = ExpediterState {
            tracked_runs: vec![run_with_url.clone()],
            recent_proposals: vec![prop_with_url.clone()],
            ..Default::default()
        };
        let digest = build_thread_digest(&raw_state, std::slice::from_ref(&prop_with_url), now);
        let handoff =
            build_thread_handoff(&raw_state, None, std::slice::from_ref(&prop_with_url), now);
        for rendered in [&digest, &handoff] {
            assert!(!rendered.contains("opaque123"));
            assert!(!rendered.contains("alice:"));
            assert!(rendered.contains("https://github.com/acme/demo/pull/1"));
        }
        prop_with_url.sanitize_display_fields();
        run_with_url.sanitize_display_fields();
        assert_eq!(
            prop_with_url.pr_url.as_deref(),
            Some("https://github.com/acme/demo/pull/1")
        );
        assert_eq!(
            run_with_url.pr_url.as_deref(),
            Some("https://github.com/acme/demo/pull/1")
        );
        let raw_json = serde_json::to_string(&raw_state).unwrap();
        let restored = ExpediterState::try_parse_str(Some(&raw_json), None).unwrap();
        let restored_json = serde_json::to_string(&restored).unwrap();
        assert!(!restored_json.contains("opaque123"));
        assert!(!restored_json.contains("alice:"));
        assert!(restored_json.contains("https://github.com/acme/demo/pull/1"));
    }

    #[test]
    fn expediter_summary_covers_fresh_empty_sweep_stale_future_off_and_corrupt() {
        let now = 1_800_000_000;
        let cfg = ExpediterConfig::default();

        // 1. Uninitialized shadow ledger (last_sweep_at = None) omits counts and proposals.
        let uninit = ExpediterState {
            config: cfg.clone(),
            ..Default::default()
        };
        assert_eq!(
            ExpediterSummary::from_state(&uninit, now),
            ExpediterSummary {
                mode: ExpediterMode::Shadow,
                corrupt: false,
                drive_counts: None,
                pending_proposals_count: 0,
            }
        );

        // 2. Fresh shadow sweep with proposals serializes strict camelCase without snake aliases.
        let mut state = uninit;
        let first_plan = ExpediterSweepPlan {
            drive_counts: DriveStateCounts {
                driving: 1,
                waiting_external: 2,
                needs_owner: 1,
                done: 4,
                parked: 0,
            },
            tracked_runs: Vec::new(),
            proposals: vec![
                ExpediterProposal {
                    fingerprint: "fp-1".to_owned(),
                    run_id: "run-1".to_owned(),
                    identifier: "DEMO-1".to_owned(),
                    target_id: "demo".to_owned(),
                    pr_url: Some("https://github.com/acme/demo/pull/1".to_owned()),
                    drive_state: ThreadDriveState::WaitingExternal,
                    action: ExpediterActionKind::NudgeOwnerOrAutoLand,
                    reason: "Open PR idle".to_owned(),
                    proposed_at: now,
                    owner_brief: None,
                },
                ExpediterProposal {
                    fingerprint: "fp-2".to_owned(),
                    run_id: "run-2".to_owned(),
                    identifier: "DEMO-2".to_owned(),
                    target_id: "demo".to_owned(),
                    pr_url: None,
                    drive_state: ThreadDriveState::NeedsOwner,
                    action: ExpediterActionKind::EmitActionBrief,
                    reason: "Needs call".to_owned(),
                    proposed_at: now,
                    owner_brief: None,
                },
            ],
            active_ci_authorizations: BTreeMap::new(),
        };
        let accepted = state.apply_sweep(&first_plan, now);
        assert_eq!(accepted.len(), 2);

        let fresh =
            ExpediterSummary::from_state(&state, now + MIN_EXPEDITER_SUMMARY_FRESHNESS_SECS);
        assert_eq!(
            fresh,
            ExpediterSummary {
                mode: ExpediterMode::Shadow,
                corrupt: false,
                drive_counts: Some(ExpediterSummaryDriveCounts {
                    driving: 1,
                    waiting_external: 2,
                    needs_owner: 1,
                    done: 4,
                    parked: 0,
                }),
                pending_proposals_count: 2,
            }
        );
        let wire = serde_json::to_value(&fresh).unwrap();
        assert_eq!(wire["mode"], "shadow");
        assert_eq!(wire["corrupt"], false);
        assert_eq!(wire["pendingProposalsCount"], 2);
        assert_eq!(wire["driveCounts"]["waitingExternal"], 2);
        assert_eq!(wire["driveCounts"]["needsOwner"], 1);
        assert!(wire.get("pending_proposals_count").is_none());
        assert!(wire.get("drive_counts").is_none());
        assert!(wire["driveCounts"].get("waiting_external").is_none());
        assert!(wire["driveCounts"].get("needs_owner").is_none());

        // 3. Fresh empty sweep after earlier proposals updates driveCounts while preserving
        //    bounded shadow history count (matching Health for shadow mode).
        let t2 = now + 300;
        let empty_plan = ExpediterSweepPlan {
            drive_counts: DriveStateCounts {
                driving: 0,
                waiting_external: 0,
                needs_owner: 0,
                done: 6,
                parked: 1,
            },
            tracked_runs: Vec::new(),
            proposals: Vec::new(),
            active_ci_authorizations: BTreeMap::new(),
        };
        assert!(state.apply_sweep(&empty_plan, t2).is_empty());
        assert_eq!(
            ExpediterSummary::from_state(&state, t2 + 30),
            ExpediterSummary {
                mode: ExpediterMode::Shadow,
                corrupt: false,
                drive_counts: Some(ExpediterSummaryDriveCounts {
                    driving: 0,
                    waiting_external: 0,
                    needs_owner: 0,
                    done: 6,
                    parked: 1,
                }),
                pending_proposals_count: 2,
            }
        );

        // 4. Stale sweep (past freshness window) scrubs counts and proposal count.
        assert_eq!(
            ExpediterSummary::from_state(&state, t2 + MIN_EXPEDITER_SUMMARY_FRESHNESS_SECS + 1),
            ExpediterSummary {
                mode: ExpediterMode::Shadow,
                corrupt: false,
                drive_counts: None,
                pending_proposals_count: 0,
            }
        );

        // 5. Larger sweep_interval_secs widens freshness window to 2 * sweep_interval_secs.
        let mut slow_state = state.clone();
        slow_state.config.sweep_interval_secs = 1_800;
        assert!(ExpediterSummary::from_state(&slow_state, t2 + 3_600)
            .drive_counts
            .is_some());
        assert!(ExpediterSummary::from_state(&slow_state, t2 + 3_601)
            .drive_counts
            .is_none());

        // 6. Future or non-positive last_sweep_at scrubs counts and proposals fail-closed.
        for bad_sweep in [t2 + 1, t2 + 300, i64::MAX, 0, -10] {
            let mut bad = state.clone();
            bad.last_sweep_at = Some(bad_sweep);
            assert_eq!(
                ExpediterSummary::from_state(&bad, t2),
                ExpediterSummary {
                    mode: ExpediterMode::Shadow,
                    corrupt: false,
                    drive_counts: None,
                    pending_proposals_count: 0,
                },
                "expected bad last_sweep_at={bad_sweep} to be treated as non-fresh"
            );
        }

        // 7. Proposal timestamp interval:
        //    - `last_sweep_at < proposed_at <= now_unix` (e.g. retained proposal after
        //      clock rollback + empty sweep) is counted to match Health.
        //    - `proposed_at > now_unix` (strictly future at request time) is excluded.
        let mut rollback_prop = state.clone();
        rollback_prop.recent_proposals[0].proposed_at = t2 + 15;
        assert_eq!(
            ExpediterSummary::from_state(&rollback_prop, t2 + 30).pending_proposals_count,
            2
        );
        let mut future_prop = state.clone();
        future_prop.recent_proposals[0].proposed_at = t2 + 60;
        assert_eq!(
            ExpediterSummary::from_state(&future_prop, t2 + 30).pending_proposals_count,
            1
        );

        // 8. Mode `off` scrubs leftover drive_counts and recent_proposals.
        let mut off_state = state.clone();
        off_state.config.mode = ExpediterMode::Off;
        assert_eq!(
            ExpediterSummary::from_state(&off_state, t2 + 10),
            ExpediterSummary {
                mode: ExpediterMode::Off,
                corrupt: false,
                drive_counts: None,
                pending_proposals_count: 0,
            }
        );

        // 9. Corrupt ledger emits fixed safe marker with valid mode and zero counts.
        assert_eq!(
            ExpediterSummary::corrupt(),
            ExpediterSummary {
                mode: ExpediterMode::Shadow,
                corrupt: true,
                drive_counts: None,
                pending_proposals_count: 0,
            }
        );
    }

    #[test]
    fn fractional_grace_boundary_and_missing_or_future_timestamps_never_make_old_work_eligible() {
        let cfg = ExpediterConfig::default(); // pr_ci_grace_secs = 600
        let fail_dt = crate::parse_strict_rfc3339_utc("2026-12-30T10:00:00.900Z").unwrap();
        let before_boundary = crate::parse_strict_rfc3339_utc("2026-12-30T10:10:00.100Z").unwrap();
        let at_boundary = crate::parse_strict_rfc3339_utc("2026-12-30T10:10:00.900Z").unwrap();
        let old_updated = crate::parse_strict_rfc3339_utc("2026-12-30T04:00:00Z").unwrap();

        let mut ci_run = sample_input("ci-frac", "pr_open", old_updated.unix_timestamp());
        ci_run.updated_nanos = Some(old_updated.unix_timestamp_nanos());
        ci_run.pr_url = Some("https://github.com/acme/demo/pull/42".to_owned());
        ci_run.tracked_head = Some("a".repeat(40));
        ci_run.failing_ci_checks = vec!["cargo-test".to_owned()];
        ci_run.ci_failed_since_unix = Some(fail_dt.unix_timestamp());
        ci_run.ci_failed_since_nanos = Some(fail_dt.unix_timestamp_nanos());
        ci_run.ci_failed_latest_nanos = Some(fail_dt.unix_timestamp_nanos());
        ci_run.ci_observed_nanos = Some(fail_dt.unix_timestamp_nanos());

        // 599.2s elapsed: MUST withhold even though whole-second difference is 600s.
        let plan_before = evaluate_expediter_sweep(
            std::slice::from_ref(&ci_run),
            &BTreeMap::new(),
            &cfg,
            false,
            before_boundary,
        );
        assert!(
            plan_before.proposals.is_empty(),
            "must withhold 600s grace proposal at 10:10:00.100Z for 10:00:00.900Z failure"
        );

        // Exact 600.0s boundary: eligible.
        let plan_at = evaluate_expediter_sweep(
            std::slice::from_ref(&ci_run),
            &BTreeMap::new(),
            &cfg,
            false,
            at_boundary,
        );
        assert_eq!(plan_at.proposals.len(), 1);
        assert_eq!(
            plan_at.proposals[0].action,
            ExpediterActionKind::EnqueueReviseForCi
        );

        // Missing CI failure timestamp MUST NOT fall back to old run age.
        let mut missing_ci_ts = ci_run.clone();
        missing_ci_ts.ci_failed_since_unix = None;
        missing_ci_ts.ci_failed_since_nanos = None;
        missing_ci_ts.ci_failed_latest_nanos = None;
        let plan_missing =
            evaluate_expediter_sweep(&[missing_ci_ts], &BTreeMap::new(), &cfg, false, at_boundary);
        assert!(
            plan_missing.proposals.is_empty(),
            "missing CI completion timestamp must never fall back to run age"
        );

        // Future latest CI check masked by an older failure MUST suppress proposal.
        let future_dt = crate::parse_strict_rfc3339_utc("2026-12-30T10:15:00Z").unwrap();
        let mut future_masked = ci_run.clone();
        future_masked.ci_failed_latest_nanos = Some(future_dt.unix_timestamp_nanos());
        let plan_future_masked =
            evaluate_expediter_sweep(&[future_masked], &BTreeMap::new(), &cfg, false, at_boundary);
        assert!(plan_future_masked.proposals.is_empty());

        // Future CI observation timestamp suppresses clean-CI NudgeOwnerOrAutoLand too.
        let mut future_clean =
            sample_input("clean-future", "pr_open", old_updated.unix_timestamp());
        future_clean.updated_nanos = Some(old_updated.unix_timestamp_nanos());
        future_clean.pr_url = Some("https://github.com/acme/demo/pull/43".to_owned());
        future_clean.tracked_head = Some("b".repeat(40));
        future_clean.ci_observed_nanos = Some(future_dt.unix_timestamp_nanos());
        let plan_future_clean =
            evaluate_expediter_sweep(&[future_clean], &BTreeMap::new(), &cfg, false, at_boundary);
        assert!(plan_future_clean.proposals.is_empty());

        // Future owner-feedback observation suppresses clean-CI NudgeOwnerOrAutoLand too.
        let mut future_owner =
            sample_input("owner-future", "pr_open", old_updated.unix_timestamp());
        future_owner.updated_nanos = Some(old_updated.unix_timestamp_nanos());
        future_owner.pr_url = Some("https://github.com/acme/demo/pull/44".to_owned());
        future_owner.tracked_head = Some("c".repeat(40));
        future_owner.owner_feedback_observed_nanos = Some(future_dt.unix_timestamp_nanos());
        let plan_future_owner =
            evaluate_expediter_sweep(&[future_owner], &BTreeMap::new(), &cfg, false, at_boundary);
        assert!(plan_future_owner.proposals.is_empty());

        // Invalid or future `runs.updated` suppresses stall/needs-owner/stale-review proposals.
        let mut bad_updated = sample_input("bad-upd", "coding", 0);
        bad_updated.updated_invalid = true;
        let mut future_updated = sample_input("fut-upd", "needs_you", future_dt.unix_timestamp());
        future_updated.updated_nanos = Some(future_dt.unix_timestamp_nanos());
        let plan_bad_upd = evaluate_expediter_sweep(
            &[bad_updated, future_updated],
            &BTreeMap::new(),
            &cfg,
            false,
            at_boundary,
        );
        assert!(plan_bad_upd.proposals.is_empty());
    }

    #[test]
    fn shared_observation_decoders_and_equal_second_upsert_rules_enforce_strict_bounds() {
        let obs_a = "2026-12-30T10:00:00.900Z";
        let valid_ci = decode_ci_observation(
            obs_a,
            r#"{"10":{"name":"cargo-test","completed":"2026-12-30T10:00:00.900Z","active_failure":true}}"#,
        )
        .expect("valid active CI failure");
        assert_eq!(valid_ci.failed_names, vec!["cargo-test"]);
        assert_eq!(
            valid_ci.earliest_completed_nanos,
            Some(
                crate::parse_strict_rfc3339_utc(obs_a)
                    .unwrap()
                    .unix_timestamp_nanos()
            )
        );

        // Missing or null `completed` on active failure MUST NOT substitute `observed`.
        assert!(decode_ci_observation(
            obs_a,
            r#"{"10":{"name":"cargo-test","active_failure":true}}"#
        )
        .is_none());
        assert!(decode_ci_observation(
            obs_a,
            r#"{"10":{"name":"cargo-test","completed":null,"active_failure":true}}"#
        )
        .is_none());
        // Malformed `completed` or `observed` fails closed.
        assert!(decode_ci_observation(
            obs_a,
            r#"{"10":{"name":"cargo-test","completed":"not-a-time","active_failure":true}}"#
        )
        .is_none());
        assert!(decode_ci_observation(
            "2026-12-30X10:00:00Z",
            r#"{"10":{"name":"cargo-test","completed":"2026-12-30T10:00:00Z","active_failure":true}}"#
        )
        .is_none());
        // Recovered inactive check with null `completed` remains valid clean evidence.
        let recovered = decode_ci_observation(
            obs_a,
            r#"{"10":{"name":"cargo-test","completed":null,"active_failure":false}}"#,
        )
        .expect("recovered check with null completed");
        assert!(recovered.failed_names.is_empty());
        assert_eq!(recovered.earliest_completed_nanos, None);

        // Canonical invalidation sentinels always decode as None (Invalid).
        assert!(decode_ci_observation(obs_a, INVALID_CI_OBSERVATION_JSON).is_none());
        assert!(decode_owner_feedback(obs_a, INVALID_OWNER_FEEDBACK_JSON).is_none());
        assert!(
            decode_owner_feedback(obs_a, r#"[{"id":0,"state":"COMMENTED"}]"#).is_none(),
            "zero review ID must fail closed"
        );
        assert!(decode_owner_feedback(
            obs_a,
            r#"[{"id":5,"state":"COMMENTED","submitted_at":"bad"}]"#
        )
        .is_none());
        let ok_fb = decode_owner_feedback(
            obs_a,
            r#"[{"id":5,"state":"CHANGES_REQUESTED","submitted_at":"2026-12-30T10:00:00.500Z"}]"#,
        )
        .expect("valid owner feedback");
        assert!(ok_fb.has_changes_requested);
        assert_eq!(ok_fb.changes_requested_review_ids, vec![5]);
        assert_eq!(
            ok_fb.latest_submitted_nanos,
            Some(
                crate::parse_strict_rfc3339_utc("2026-12-30T10:00:00.500Z")
                    .unwrap()
                    .unix_timestamp_nanos()
            )
        );

        // Future `submitted_at` by exact fractional instant suppresses PR proposals
        // even when `observed` is non-future; equal instant is accepted.
        let cfg = ExpediterConfig::default();
        let old_upd = crate::parse_strict_rfc3339_utc("2026-12-30T04:00:00Z").unwrap();
        let mut sub_future = sample_input("sub-fut", "pr_open", old_upd.unix_timestamp());
        sub_future.updated_nanos = Some(old_upd.unix_timestamp_nanos());
        sub_future.pr_url = Some("https://github.com/acme/demo/pull/45".to_owned());
        sub_future.tracked_head = Some("d".repeat(40));
        sub_future.owner_feedback_observed_nanos = Some(
            crate::parse_strict_rfc3339_utc("2026-12-30T10:10:00.000Z")
                .unwrap()
                .unix_timestamp_nanos(),
        );
        sub_future.owner_feedback_latest_submitted_nanos = Some(
            crate::parse_strict_rfc3339_utc("2026-12-30T10:10:00.200Z")
                .unwrap()
                .unix_timestamp_nanos(),
        );
        sub_future.has_unhandled_owner_changes = true;
        sub_future.auto_revise_enabled = false;
        let before_sub = crate::parse_strict_rfc3339_utc("2026-12-30T10:10:00.100Z").unwrap();
        let at_sub = crate::parse_strict_rfc3339_utc("2026-12-30T10:10:00.200Z").unwrap();
        assert!(
            evaluate_expediter_sweep(
                std::slice::from_ref(&sub_future),
                &BTreeMap::new(),
                &cfg,
                false,
                before_sub,
            )
            .proposals
            .is_empty(),
            "future review submitted_at by fractional instant must suppress NeedsOwner/PR proposals"
        );
        assert_eq!(
            evaluate_expediter_sweep(
                std::slice::from_ref(&sub_future),
                &BTreeMap::new(),
                &cfg,
                false,
                at_sub,
            )
            .proposals
            .len(),
            1,
            "non-future review submitted_at at exact instant must be eligible"
        );

        // Strict PR observation taint decoder distinguishes Clear, per-run Runs, and fail-closed Global.
        assert_eq!(parse_pr_watch_tainted_str(None), PrWatchTaintState::Clear);
        assert_eq!(
            parse_pr_watch_tainted_str(Some(r#"{"tainted":false}"#)),
            PrWatchTaintState::Clear
        );
        let scoped_runs = BTreeSet::from([("run-a".to_owned(), 1)]);
        let encoded_scoped = encode_pr_watch_taint_runs(&scoped_runs).to_string();
        let parsed_scoped = parse_pr_watch_tainted_str(Some(&encoded_scoped));
        assert_eq!(parsed_scoped, PrWatchTaintState::Runs(scoped_runs));
        assert!(parsed_scoped.is_run_tainted("run-a", 1));
        assert!(!parsed_scoped.is_run_tainted("run-a", 2));
        assert!(!parsed_scoped.is_run_tainted("run-b", 1));
        for tainted in [
            r#"{"tainted":true}"#,
            r#"{"tainted":true,"runs":[]}"#,
            r#"{"tainted":true,"runs":[{"run_id":"","attempt":1}]}"#,
            r#"{"tainted":true,"runs":[{"run_id":"r1","attempt":0}]}"#,
            r#"{"tainted":true,"tainted":false}"#,
            r#"{"tainted":false,"extra":1}"#,
            "{}",
            "{corrupt",
        ] {
            assert_eq!(
                parse_pr_watch_tainted_str(Some(tainted)),
                PrWatchTaintState::Global,
                "must fail closed to Global for {tainted}"
            );
        }

        // Equal-second tie/conflict decisions across UTC and non-UTC offsets.
        let t_base = crate::parse_strict_rfc3339_utc("2026-12-30T10:00:00.100Z").unwrap();
        let t_same_sec = crate::parse_strict_rfc3339_utc("2026-12-30T12:00:00.900+02:00").unwrap();
        let t_newer = crate::parse_strict_rfc3339_utc("2026-12-30T10:00:01Z").unwrap();
        let t_older = crate::parse_strict_rfc3339_utc("2026-12-30T09:59:59.999Z").unwrap();

        assert_eq!(
            decide_observation_upsert(Some("corrupt"), t_base, false),
            ObservationUpsertDecision::AcceptIncoming
        );
        assert_eq!(
            decide_observation_upsert(Some("2026-12-30T10:00:00.100Z"), t_newer, false),
            ObservationUpsertDecision::AcceptIncoming
        );
        assert_eq!(
            decide_observation_upsert(Some("2026-12-30T10:00:00.100Z"), t_older, false),
            ObservationUpsertDecision::IgnoreStale
        );
        assert_eq!(
            decide_observation_upsert(Some("2026-12-30T10:00:00.100Z"), t_same_sec, true),
            ObservationUpsertDecision::IgnoreIdenticalTie
        );
        assert_eq!(
            decide_observation_upsert(Some("2026-12-30T10:00:00.100Z"), t_same_sec, false),
            ObservationUpsertDecision::InvalidateConflict
        );
    }

    #[test]
    fn owner_briefs_enforce_unknown_write_precedence_and_neutral_legacy_historical_rendering() {
        let now = 1_800_050_000_i64;
        let cfg = ExpediterConfig::default();

        // 1. Unknown write outcome MUST take precedence over a matching pending question
        //    (reconcile only — never reply, nudge, or replay).
        let mut unknown_with_matching_q = sample_input("run-unk-q", "needs_you", now - 900);
        unknown_with_matching_q.attempt = 2;
        unknown_with_matching_q.assigned_worker = Some("worker-u2".to_owned());
        unknown_with_matching_q.unknown_write_outcome = true;
        unknown_with_matching_q.owner_summary =
            Some("write outcome unknown during review submission".to_owned());
        unknown_with_matching_q.question_evidence =
            PendingQuestionEvidence::Actionable(ActionablePendingQuestion {
                attempt: 2,
                question_id: "q-u2".to_owned(),
                worker_agent_id: "worker-u2".to_owned(),
                prompt_excerpt: Some("Should we continue?".to_owned()),
            });

        // Also check unknown write outcome on an active coding stage takes precedence over NudgeOrInspect.
        let mut unknown_coding = sample_input("run-unk-code", "coding", now - 3_600);
        unknown_coding.attempt = 1;
        unknown_coding.assigned_worker = Some("worker-c1".to_owned());
        unknown_coding.unknown_write_outcome = true;
        unknown_coding.owner_summary = Some("push outcome unknown; reconcile".to_owned());

        // Synthetic Case 1 (unknown write outcome, no worker/head/PR URL, explicit None).
        let mut case1 = sample_input("run-case1", "needs_you", now - 48_060);
        case1.attempt = 1;
        case1.unknown_write_outcome = true;
        case1.question_evidence = PendingQuestionEvidence::None;
        case1.owner_summary = Some("write outcome unknown; preserve for reconciliation".to_owned());

        // Synthetic Case 2a (attempt 3, assigned worker, independent review finding on a
        // confirmed `publication_attention` owner action, Unavailable question evidence).
        let mut case2_unavail = sample_input("run-case2-u", "publication_attention", now - 900);
        case2_unavail.attempt = 3;
        case2_unavail.assigned_worker = Some("worker-rev-3".to_owned());
        case2_unavail.question_evidence = PendingQuestionEvidence::Unavailable;
        case2_unavail.review_finding = Some(ReviewFindingEvidence {
            verdict: "changes".to_owned(),
            summary: Some("[major] src/lib.rs:42 — missing error path".to_owned()),
        });

        // Synthetic Case 2b (same review finding on `publication_attention` with explicit None).
        let mut case2_none = sample_input("run-case2-n", "publication_attention", now - 850);
        case2_none.attempt = 3;
        case2_none.assigned_worker = Some("worker-rev-3b".to_owned());
        case2_none.question_evidence = PendingQuestionEvidence::None;
        case2_none.review_finding = Some(ReviewFindingEvidence {
            verdict: "changes".to_owned(),
            summary: Some("[major] src/lib.rs:42 — missing error path".to_owned()),
        });

        // Stopped `needs_you` with only an independent review finding (no pending question,
        // no unknown write outcome) MUST stay `Parked` and never inflate `needs_owner`.
        let mut stopped_review = sample_input("run-stopped-rev", "needs_you", now - 840);
        stopped_review.attempt = 3;
        stopped_review.assigned_worker = Some("worker-rev-stop".to_owned());
        stopped_review.review_finding = Some(ReviewFindingEvidence {
            verdict: "changes".to_owned(),
            summary: Some("retry-only stopped review finding".to_owned()),
        });

        // Valid control (matched pending question).
        let mut valid_q = sample_input("run-valid-q", "needs_you", now - 800);
        valid_q.attempt = 2;
        valid_q.assigned_worker = Some("worker-live-2".to_owned());
        valid_q.question_evidence =
            PendingQuestionEvidence::Actionable(ActionablePendingQuestion {
                attempt: 2,
                question_id: "q-live-42".to_owned(),
                worker_agent_id: "worker-live-2".to_owned(),
                prompt_excerpt: Some("Keep legacy flag?".to_owned()),
            });

        let plan = evaluate_expediter_sweep(
            &[
                unknown_with_matching_q,
                unknown_coding,
                case1,
                case2_unavail,
                case2_none,
                stopped_review,
                valid_q,
            ],
            &BTreeMap::new(),
            &cfg,
            false,
            now,
        );
        assert_eq!(plan.drive_counts.needs_owner, 6);
        assert_eq!(plan.drive_counts.parked, 1);
        assert_eq!(plan.proposals.len(), 6);

        let unk_q_prop = plan
            .proposals
            .iter()
            .find(|p| p.run_id == "run-unk-q")
            .unwrap();
        let unk_q_brief = unk_q_prop.owner_brief.as_ref().unwrap();
        assert!(unk_q_brief.validate().is_ok());
        assert!(matches!(
            unk_q_brief.kind,
            OwnerBriefKind::UnknownWriteOutcome { .. }
        ));
        assert!(matches!(
            unk_q_brief.question_evidence,
            PendingQuestionEvidence::MismatchedOrAmbiguous { .. }
        ));

        let unk_code_prop = plan
            .proposals
            .iter()
            .find(|p| p.run_id == "run-unk-code")
            .unwrap();
        assert_eq!(unk_code_prop.action, ExpediterActionKind::EmitActionBrief);
        assert!(matches!(
            unk_code_prop.owner_brief.as_ref().unwrap().kind,
            OwnerBriefKind::UnknownWriteOutcome { .. }
        ));

        let mut state = ExpediterState::default();
        let accepted = state.apply_sweep(&plan, now);
        let digest = build_thread_digest(&state, &accepted, now);
        let handoff = build_thread_handoff(&state, None, &accepted, now);
        for surface in [&digest, &handoff] {
            for id in ["DEMO-run-unk-q", "DEMO-run-unk-code", "DEMO-run-case1"] {
                let line = surface.lines().find(|l| l.contains(id)).unwrap();
                assert!(line.contains("unknown write outcome preserved for reconciliation"));
                assert!(line.contains("do not reply, nudge, or replay"));
                assert!(!line.contains("owner reply eligible"));
            }
            let c2u = surface
                .lines()
                .find(|l| l.contains("DEMO-run-case2-u"))
                .unwrap();
            assert!(c2u.contains("question evidence unavailable"));
            assert!(c2u.contains("independent review finding (changes)"));
            assert!(!c2u.contains("no pending worker question"));
            assert!(!c2u.contains("owner reply eligible"));

            let c2n = surface
                .lines()
                .find(|l| l.contains("DEMO-run-case2-n"))
                .unwrap();
            assert!(c2n.contains("no pending worker question"));
            assert!(c2n.contains("independent review finding (changes)"));
            assert!(!c2n.contains("question evidence unavailable"));
            assert!(!c2n.contains("owner reply eligible"));

            let ctrl = surface
                .lines()
                .find(|l| l.contains("DEMO-run-valid-q"))
                .unwrap();
            assert!(ctrl.contains("actionable pending question q-live-42"));
            assert!(ctrl.contains("owner reply eligible"));
        }

        // 2. Historical / superseded proposals (pending question, owner decision,
        //    review finding, unknown write) MUST explicitly label themselves historical
        //    and NEVER render live `owner reply eligible` or `owner decision required`
        //    directives on Health, status projection, digest, or handoff.
        let valid_prop = accepted
            .iter()
            .find(|p| p.run_id == "run-valid-q")
            .unwrap()
            .clone();
        let health_rendered = render_expediter_proposal_detail(&state, &valid_prop, true);
        assert!(health_rendered.contains("historical proposal"));
        assert!(health_rendered.contains("pending question q-live-42"));
        assert!(health_rendered.contains("recorded in prior sweep"));
        assert!(!health_rendered.contains("owner reply eligible"));
        assert!(!health_rendered.contains("owner decision required"));

        // Status projection preserves durable audit history and exact schema while
        // rewriting `recent_proposals` to explicitly historical wording without
        // mutating the original state.
        let projected = state.to_status_projection();
        assert_eq!(
            projected.recent_proposals.len(),
            state.recent_proposals.len()
        );
        let proj_q = projected
            .recent_proposals
            .iter()
            .find(|p| p.run_id == "run-valid-q")
            .unwrap();
        assert!(proj_q.reason.contains("historical proposal"));
        assert!(!proj_q.reason.contains("owner reply eligible"));
        assert!(!proj_q.reason.contains("owner decision required"));
        // Genuine current control: `tracked_runs` in status projection and current
        // digest/handoff still accurately report the active pending question.
        let proj_run = projected
            .tracked_runs
            .iter()
            .find(|r| r.run_id == "run-valid-q")
            .unwrap();
        assert!(proj_run
            .reason
            .contains("actionable pending question q-live-42"));
        assert!(proj_run.reason.contains("owner reply eligible"));
        // Round-trip schema preserved.
        let round_trip =
            ExpediterState::try_parse(Some(&serde_json::to_value(&projected).unwrap()), None)
                .unwrap();
        assert_eq!(
            round_trip.recent_proposals.len(),
            projected.recent_proposals.len()
        );

        // Superseded by a later sweep where `run-valid-q` is no longer pending a question.
        let mut later_state = state.clone();
        later_state.last_sweep_at = Some(now + 300);
        later_state
            .tracked_runs
            .retain(|r| r.run_id != "run-valid-q");
        for stale_surface in [
            build_thread_digest(&later_state, std::slice::from_ref(&valid_prop), now + 300),
            build_thread_handoff(
                &later_state,
                None,
                std::slice::from_ref(&valid_prop),
                now + 300,
            ),
        ] {
            assert!(!stale_surface.contains("owner reply eligible"));
            assert!(stale_surface.contains("historical proposal"));
            assert!(stale_surface.contains("pending question q-live-42"));
        }

        // 3. Legacy `owner_brief: None` with historical `"requires owner decision or reply"`
        //    text MUST be completely neutralized across try_parse, status projection,
        //    Health, digest, and handoff.
        let legacy_prop = ExpediterProposal {
            fingerprint: "fp-legacy-reply".to_owned(),
            run_id: "r-legacy-reply".to_owned(),
            identifier: "DEMO-LEG".to_owned(),
            target_id: "demo".to_owned(),
            pr_url: None,
            drive_state: ThreadDriveState::NeedsOwner,
            action: ExpediterActionKind::EmitActionBrief,
            reason: "DEMO-LEG owner brief: stage needs_you requires owner decision or reply"
                .to_owned(),
            proposed_at: now,
            owner_brief: None,
        };
        let legacy_run = TrackedRunDrive {
            run_id: "r-legacy-reply".to_owned(),
            identifier: "DEMO-LEG".to_owned(),
            target_id: "demo".to_owned(),
            stage: "needs_you".to_owned(),
            drive_state: ThreadDriveState::NeedsOwner,
            reason: "stage needs_you requires owner decision or reply".to_owned(),
            updated_at: now,
            pr_url: None,
            owner_brief: None,
        };
        let raw_legacy_state = ExpediterState {
            last_sweep_at: Some(now),
            tracked_runs: vec![legacy_run],
            recent_proposals: vec![legacy_prop.clone()],
            ..Default::default()
        };
        let restored = ExpediterState::try_parse(
            Some(&serde_json::to_value(&raw_legacy_state).unwrap()),
            None,
        )
        .unwrap();
        let legacy_proj = restored.to_status_projection();
        assert!(legacy_proj.recent_proposals[0]
            .reason
            .contains("historical legacy owner-attention record"));
        for rendered in [
            restored.recent_proposals[0].reason.clone(),
            restored.tracked_runs[0].reason.clone(),
            legacy_proj.recent_proposals[0].reason.clone(),
            render_expediter_proposal_detail(&raw_legacy_state, &legacy_prop, true),
            build_thread_digest(&raw_legacy_state, std::slice::from_ref(&legacy_prop), now),
            build_thread_handoff(
                &raw_legacy_state,
                None,
                std::slice::from_ref(&legacy_prop),
                now,
            ),
        ] {
            assert!(
                !rendered.contains("requires owner decision or reply"),
                "legacy reply advice leaked: {rendered}"
            );
            assert!(!rendered.contains("owner reply eligible"));
            assert!(!rendered.contains("owner decision required"));
            assert!(rendered.contains("legacy owner-attention record"));
            assert!(rendered.contains("question evidence unavailable"));
        }

        // 4. Mismatched/ambiguous or unavailable pending-question evidence MUST block
        //    stall nudges on aged driving runs, while `None` allows stall nudges.
        let mut coding_mismatched = sample_input("run-code-mm", "coding", now - 3_600);
        coding_mismatched.assigned_worker = Some("worker-a".to_owned());
        coding_mismatched.question_evidence = PendingQuestionEvidence::MismatchedOrAmbiguous {
            reason: "pending question worker does not match current assigned worker".to_owned(),
        };
        let mut coding_unavail = sample_input("run-code-unavail", "coding", now - 3_600);
        coding_unavail.assigned_worker = Some("worker-b".to_owned());
        coding_unavail.question_evidence = PendingQuestionEvidence::Unavailable;
        let mut coding_clean = sample_input("run-code-clean", "coding", now - 3_600);
        coding_clean.assigned_worker = Some("worker-c".to_owned());
        coding_clean.question_evidence = PendingQuestionEvidence::None;

        let nudge_plan = evaluate_expediter_sweep(
            &[coding_mismatched, coding_unavail, coding_clean],
            &BTreeMap::new(),
            &cfg,
            false,
            now,
        );
        assert_eq!(nudge_plan.proposals.len(), 1);
        assert_eq!(nudge_plan.proposals[0].run_id, "run-code-clean");
        assert_eq!(
            nudge_plan.proposals[0].action,
            ExpediterActionKind::NudgeOrInspect
        );

        // 5. PR-derived `OwnerDecision` binds the exact 40-char reviewed `tracked_head`:
        //    advancing head (even in final character only) produces a distinct fingerprint
        //    and brief not suppressed by the old head's cooldown, and historical rendering
        //    replaces `owner decision required` with explicit historical wording.
        let head_1 = format!("{}1", "a".repeat(39));
        let head_2 = format!("{}2", "a".repeat(39));
        let mut pr_h1 = sample_input("run-pr-hd", "pr_open", now - 900);
        pr_h1.pr_url = Some("https://github.com/acme/demo/pull/77".to_owned());
        pr_h1.tracked_head = Some(head_1.clone());
        pr_h1.has_unhandled_owner_changes = true;
        pr_h1.auto_revise_enabled = false;
        let plan_h1 =
            evaluate_expediter_sweep(&[pr_h1.clone()], &BTreeMap::new(), &cfg, false, now);
        assert_eq!(plan_h1.proposals.len(), 1);
        let prop_h1 = &plan_h1.proposals[0];
        assert_eq!(
            prop_h1
                .owner_brief
                .as_ref()
                .unwrap()
                .tracked_head
                .as_deref(),
            Some(head_1.as_str())
        );

        let mut pr_state = ExpediterState::default();
        let acc_h1 = pr_state.apply_sweep(&plan_h1, now);
        assert_eq!(acc_h1.len(), 1);

        // Same head is suppressed by cooldown.
        let plan_same =
            evaluate_expediter_sweep(&[pr_h1.clone()], &pr_state.cooldowns, &cfg, false, now + 60);
        assert!(plan_same.proposals.is_empty());

        // New head with identical timestamp and review reason produces distinct proposal.
        let mut pr_h2 = pr_h1;
        pr_h2.tracked_head = Some(head_2.clone());
        let plan_h2 =
            evaluate_expediter_sweep(&[pr_h2], &pr_state.cooldowns, &cfg, false, now + 60);
        assert_eq!(plan_h2.proposals.len(), 1);
        assert_ne!(plan_h2.proposals[0].fingerprint, prop_h1.fingerprint);
        assert_eq!(
            plan_h2.proposals[0]
                .owner_brief
                .as_ref()
                .unwrap()
                .tracked_head
                .as_deref(),
            Some(head_2.as_str())
        );

        // Historical rendering of `OwnerDecision` never emits `owner decision required`.
        let hist_pr = render_expediter_proposal_detail(&pr_state, prop_h1, true);
        assert!(hist_pr.contains("historical proposal"));
        assert!(hist_pr.contains("prior owner-decision notice"));
        assert!(!hist_pr.contains("owner decision required"));
        assert!(!hist_pr.contains("owner reply eligible"));
        let pr_proj = pr_state.to_status_projection();
        assert!(pr_proj.recent_proposals[0]
            .reason
            .contains("historical proposal"));
        assert!(!pr_proj.recent_proposals[0]
            .reason
            .contains("owner decision required"));

        // Invalid non-40-hex `tracked_head` is rejected by `OwnerBriefEvidence::validate`.
        let mut bad_head_brief = prop_h1.owner_brief.clone().unwrap();
        bad_head_brief.tracked_head = Some("not-a-sha".to_owned());
        assert!(bad_head_brief.validate().is_err());
    }

    #[test]
    fn active_mode_plans_only_supported_ci_revise_and_isolates_shadow_history() {
        let now = 200_000i64;
        let head = "a".repeat(40);
        let check_hash = ci_check_identity("ci / cargo test");
        assert!(is_valid_sha256_hex(&check_hash));
        assert_ne!(
            ci_check_identity("build"),
            ci_check_identity("build "),
            "raw check byte hash must distinguish trailing spaces"
        );
        // Length-prefixed framing prevents comma collisions.
        assert_ne!(
            ci_revise_batch_key("https://github.com/o/r/pull/1", &head, &["a,b".to_owned()]),
            ci_revise_batch_key(
                "https://github.com/o/r/pull/1",
                &head,
                &["a".to_owned(), "b".to_owned()]
            )
        );

        let mut ci_pr = sample_input("r-ci", "pr_open", now - 3_600);
        ci_pr.pr_url = Some("https://github.com/example/demo/pull/42".to_owned());
        ci_pr.tracked_head = Some(head.clone());
        ci_pr.failing_ci_checks = vec!["ci / cargo test".to_owned()];
        ci_pr.failing_ci_identities = vec![check_hash.clone()];
        ci_pr.ci_failed_since_unix = Some(now - 900);
        ci_pr.ci_failed_since_nanos = Some(i128::from(now - 900) * 1_000_000_000);
        ci_pr.ci_failed_latest_nanos = Some(i128::from(now - 900) * 1_000_000_000);
        ci_pr.ci_observed_nanos = Some(i128::from(now) * 1_000_000_000);
        ci_pr.owner_feedback_observed_nanos = Some(i128::from(now) * 1_000_000_000);

        let stalled = sample_input("r-stall", "coding", now - 7_200);
        let mut needs_owner = sample_input("r-owner", "needs_you", now - 3_600);
        needs_owner.assigned_worker = Some("worker-owner-1".to_owned());
        needs_owner.owner_action = Some(OwnerAction::Question);
        needs_owner.question_evidence =
            PendingQuestionEvidence::Actionable(ActionablePendingQuestion {
                attempt: 1,
                question_id: "q-active-test".to_owned(),
                worker_agent_id: "worker-owner-1".to_owned(),
                prompt_excerpt: Some("Approve migration?".to_owned()),
            });
        let mut stale_pr = sample_input("r-stale", "pr_open", now - 20_000);
        stale_pr.pr_url = Some("https://github.com/example/demo/pull/43".to_owned());
        stale_pr.tracked_head = Some("b".repeat(40));

        // 1. Default config stays Shadow, never Active.
        assert_eq!(ExpediterConfig::default().mode, ExpediterMode::Shadow);

        // 2. Shadow sweep records proposal & cooldown, then switching to Active does NOT
        //    replay shadow `recent_proposals`, does NOT block the live failing PR behind the
        //    shadow cooldown, and plans ONLY `EnqueueReviseForCi` (never stall/owner/auto-land).
        let shadow_cfg = ExpediterConfig::default();
        let shadow_plan = evaluate_expediter_sweep(
            &[
                ci_pr.clone(),
                stalled.clone(),
                needs_owner.clone(),
                stale_pr.clone(),
            ],
            &BTreeMap::new(),
            &shadow_cfg,
            false,
            now,
        );
        let mut state = ExpediterState {
            config: shadow_cfg,
            ..ExpediterState::default()
        };
        let shadow_accepted = state.apply_sweep(&shadow_plan, now);
        assert_eq!(shadow_accepted.len(), 4);
        assert_eq!(state.recent_proposals.len(), 4);

        let active_cfg = ExpediterConfig {
            mode: ExpediterMode::Active,
            ..ExpediterConfig::default()
        };
        let active_plan = evaluate_expediter_sweep(
            &[
                ci_pr.clone(),
                stalled.clone(),
                needs_owner.clone(),
                stale_pr.clone(),
            ],
            &state.cooldowns,
            &active_cfg,
            false,
            now + 60,
        );
        assert_eq!(active_plan.proposals.len(), 1);
        assert_eq!(
            active_plan.proposals[0].action,
            ExpediterActionKind::EnqueueReviseForCi
        );
        assert_eq!(active_plan.proposals[0].run_id, "r-ci");
        // All 4 open runs are still tracked accurately in drive_counts.
        assert_eq!(active_plan.tracked_runs.len(), 4);

        // Applying the Active sweep must NOT append to `recent_proposals` and must report
        // `pending_proposals_count == 0` in `ExpediterSummary`.
        state.config = active_cfg.clone();
        let active_accepted = state.apply_sweep(&active_plan, now + 60);
        assert_eq!(active_accepted.len(), 1);
        assert_eq!(state.recent_proposals.len(), 4);
        assert_eq!(state.pending_active_proposals.len(), 1);
        let active_sweep_seq = state.sweep_seq;
        assert!(active_sweep_seq >= 2);
        let summary = ExpediterSummary::from_state(&state, now + 60);
        assert_eq!(summary.mode, ExpediterMode::Active);
        assert_eq!(summary.pending_proposals_count, 0);
        assert!(summary.drive_counts.is_some());

        // Repeat Active sweep is suppressed by the active cooldown.
        let repeat_plan = evaluate_expediter_sweep(
            &[ci_pr.clone()],
            &state.cooldowns,
            &active_cfg,
            false,
            now + 120,
        );
        assert!(repeat_plan.proposals.is_empty());

        // Pending owner changes (even if handled), missing owner feedback, missing `name_hash`,
        // un-elapsed latest failure, opt-out, cap reached, corrupt budget, or Off mode all
        // suppress Active CI revision.
        for mutate in [
            Box::new(|r: &mut RunDriveInput| r.has_owner_changes_requested = true)
                as Box<dyn Fn(&mut RunDriveInput)>,
            Box::new(|r: &mut RunDriveInput| r.owner_feedback_observed_nanos = None),
            Box::new(|r: &mut RunDriveInput| r.failing_ci_identities.clear()),
            Box::new(|r: &mut RunDriveInput| {
                r.ci_failed_latest_nanos = Some(i128::from(now - 30) * 1_000_000_000);
            }),
            Box::new(|r: &mut RunDriveInput| r.auto_revise_enabled = false),
            Box::new(|r: &mut RunDriveInput| r.auto_revise_cap_reached = true),
            Box::new(|r: &mut RunDriveInput| r.auto_revise_budget_unreadable = true),
        ] {
            let mut blocked = ci_pr.clone();
            mutate(&mut blocked);
            let plan =
                evaluate_expediter_sweep(&[blocked], &BTreeMap::new(), &active_cfg, false, now);
            assert!(plan.proposals.is_empty());
        }

        // Durable action audit validates `spawned_run_id` and scrubs secrets + updates summary.
        let mut bad_exec = ExpediterActionRecord {
            fingerprint: active_accepted[0].fingerprint.clone(),
            run_id: "r-ci".to_owned(),
            identifier: "DEMO-42".to_owned(),
            target_id: "demo".to_owned(),
            pr_url: Some("https://user:secret@github.com/example/demo/pull/42".to_owned()),
            action: ExpediterActionKind::EnqueueReviseForCi,
            outcome: ExpediterActionOutcome::Executed,
            detail: "Queued with ghp_secret_token_123456".to_owned(),
            spawned_run_id: None,
            recorded_at: now + 60,
        };
        assert!(bad_exec.validate().is_err());
        bad_exec.spawned_run_id = Some("r-child-1".to_owned());
        bad_exec.sanitize_display_fields();
        bad_exec.validate().unwrap();
        assert!(!bad_exec.detail.contains("ghp_secret_token_123456"));
        assert!(!bad_exec.pr_url.as_deref().unwrap().contains("secret"));

        // Stale sweep_seq or wrong last_sweep_at cannot overwrite summary or mutate state.
        assert!(!state.record_actions_for_sweep(
            active_sweep_seq - 1,
            now + 60,
            vec![bad_exec.clone()]
        ));
        assert!(!state.record_actions_for_sweep(
            active_sweep_seq,
            now + 59,
            vec![bad_exec.clone()]
        ));
        assert!(state.recent_actions.is_empty());

        assert!(state.record_actions_for_sweep(active_sweep_seq, now + 60, vec![bad_exec]));
        assert_eq!(state.recent_actions.len(), 1);
        assert!(state.pending_active_proposals.is_empty());
        assert!(state
            .last_summary
            .as_deref()
            .unwrap()
            .contains("1 executed, 0 deferred, 0 failed"));
        let roundtrip =
            ExpediterState::try_parse_str(Some(&serde_json::to_string(&state).unwrap()), None)
                .unwrap();
        assert_eq!(roundtrip.recent_actions.len(), 1);
        assert_eq!(roundtrip.sweep_seq, active_sweep_seq);

        // `decode_ci_observation` validates `name_hash` strictly.
        let good_obs = decode_ci_observation(
            "2026-12-30T10:15:00Z",
            &serde_json::json!({
                "101": {
                    "name": "ci / cargo test",
                    "name_hash": check_hash,
                    "completed": "2026-12-30T10:00:00Z",
                    "active_failure": true
                }
            })
            .to_string(),
        )
        .unwrap();
        assert_eq!(good_obs.active_failures.len(), 1);
        assert_eq!(
            good_obs.active_failures[0].name_hash.as_deref(),
            Some(check_hash.as_str())
        );
        assert!(decode_ci_observation(
            "2026-12-30T10:15:00Z",
            &serde_json::json!({
                "101": {
                    "name": "ci / cargo test",
                    "name_hash": "not-a-sha256",
                    "completed": "2026-12-30T10:00:00Z",
                    "active_failure": true
                }
            })
            .to_string(),
        )
        .is_none());
    }

    #[test]
    fn current_decisions_pass_canonical_observer_and_active_ci_interactions() {
        let now = 200_000_i64;
        let head_1 = "a".repeat(40);
        let head_2 = "b".repeat(40);
        let check_hash = ci_check_identity("cargo-test");
        let pr_url = "https://github.com/example/demo/pull/401";

        // 1. `include_pass` respects strict precedence: Publish, Actionable question,
        //    unknown write outcome, active land queue, active revise, and mismatched head
        //    must NEVER be overwritten by Pass.
        let mut publish_ready = sample_input("r-pub", "ready", now - 900);
        publish_ready.reviewed_head = Some(head_1.clone());
        publish_ready.tracked_head = Some(head_1.clone());
        publish_ready.include_pass(Some(&head_1));
        assert_eq!(publish_ready.owner_action, Some(OwnerAction::Publish));

        let mut q_pr = sample_input("r-q-pr", "pr_open", now - 900);
        q_pr.pr_url = Some(pr_url.to_owned());
        q_pr.reviewed_head = Some(head_1.clone());
        q_pr.tracked_head = Some(head_1.clone());
        q_pr.assigned_worker = Some("worker-q".to_owned());
        q_pr.question_evidence = PendingQuestionEvidence::Actionable(ActionablePendingQuestion {
            attempt: 1,
            question_id: "q-pass-1".to_owned(),
            worker_agent_id: "worker-q".to_owned(),
            prompt_excerpt: Some("Continue?".to_owned()),
        });
        q_pr.include_pass(Some(&head_1));
        assert_eq!(q_pr.owner_action, None);

        let mut unk_pr = sample_input("r-unk-pr", "pr_open", now - 900);
        unk_pr.pr_url = Some(pr_url.to_owned());
        unk_pr.reviewed_head = Some(head_1.clone());
        unk_pr.tracked_head = Some(head_1.clone());
        unk_pr.unknown_write_outcome = true;
        unk_pr.include_pass(Some(&head_1));
        assert_eq!(unk_pr.owner_action, None);
        assert!(
            unk_pr.open_pr().is_none(),
            "unknown write outcome must never collapse under another PR observer"
        );

        let mut lq_pr = sample_input("r-lq-pr", "pr_open", now - 900);
        lq_pr.pr_url = Some(pr_url.to_owned());
        lq_pr.reviewed_head = Some(head_1.clone());
        lq_pr.tracked_head = Some(head_1.clone());
        lq_pr.in_active_land_queue = true;
        lq_pr.include_pass(Some(&head_1));
        assert_eq!(lq_pr.owner_action, None);

        let mut rev_pr = sample_input("r-rev-pr", "pr_open", now - 900);
        rev_pr.pr_url = Some(pr_url.to_owned());
        rev_pr.reviewed_head = Some(head_1.clone());
        rev_pr.tracked_head = Some(head_1.clone());
        rev_pr.has_active_revise_run = true;
        rev_pr.include_pass(Some(&head_1));
        assert_eq!(rev_pr.owner_action, None);

        // 2. Duplicate PR observers with matching Pass head + overdue failing required CI:
        //    - Red CI MUST disqualify Pass BEFORE canonical selection and classification,
        //      so BOTH Shadow and Active count `WaitingExternal` (NEVER `NeedsOwner`),
        //      emit ONE `EnqueueReviseForCi` repair proposal (NEVER a premature Pass brief),
        //      and consume ZERO `pass:{head}` approval cooldown!
        //    - Once CI recovers cleanly on the SAME `head_1`, Pass becomes eligible
        //      immediately with zero burned Pass cooldown, shares one PR-scoped Pass cooldown
        //      across observer replacement, and fires a fresh reminder on `head_2`.
        let mut obs_old = sample_input("obs-old", "pr_open", now - 1_800);
        obs_old.pr_url = Some("https://github.com/EXAMPLE/DEMO/pull/401/".to_owned());
        obs_old.reviewed_head = Some("c".repeat(40));
        obs_old.tracked_head = Some(head_1.clone());
        obs_old.failing_ci_checks = vec!["cargo-test".to_owned()];
        obs_old.failing_ci_identities = vec![check_hash.clone()];
        obs_old.ci_failed_since_unix = Some(now - 900);
        obs_old.ci_failed_since_nanos = Some(i128::from(now - 900) * 1_000_000_000);
        obs_old.ci_failed_latest_nanos = Some(i128::from(now - 900) * 1_000_000_000);
        obs_old.ci_observed_nanos = Some(i128::from(now) * 1_000_000_000);
        obs_old.owner_feedback_observed_nanos = Some(i128::from(now) * 1_000_000_000);

        let mut obs_cur = obs_old.clone();
        obs_cur.run_id = "obs-cur".to_owned();
        obs_cur.identifier = "DEMO-obs-cur".to_owned();
        obs_cur.pr_url = Some(pr_url.to_owned());
        obs_cur.reviewed_head = Some(head_1.clone());
        obs_cur.updated_unix = now - 1_200;
        obs_cur.include_pass(Some(&head_1));
        assert_eq!(
            obs_cur.owner_action, None,
            "red required CI must disqualify Pass in include_pass"
        );
        // Even if a caller directly forces `OwnerAction::Pass` onto a red-CI input,
        // `evaluate_expediter_sweep` must still disqualify Pass before classification.
        let mut forced_pass_red_ci = obs_cur.clone();
        forced_pass_red_ci.owner_action = Some(OwnerAction::Pass);

        let shadow_cfg = ExpediterConfig::default();
        let red_shadow_plan = evaluate_expediter_sweep(
            &[obs_old.clone(), forced_pass_red_ci.clone()],
            &BTreeMap::new(),
            &shadow_cfg,
            false,
            now,
        );
        assert_eq!(red_shadow_plan.drive_counts.needs_owner, 0);
        assert_eq!(red_shadow_plan.drive_counts.waiting_external, 1);
        assert_eq!(red_shadow_plan.tracked_runs.len(), 1);
        assert_eq!(red_shadow_plan.proposals.len(), 1);
        assert_eq!(red_shadow_plan.proposals[0].run_id, "obs-cur");
        assert_eq!(
            red_shadow_plan.proposals[0].action,
            ExpediterActionKind::EnqueueReviseForCi
        );
        let mut red_shadow_state = ExpediterState::default();
        let _ = red_shadow_state.apply_sweep(&red_shadow_plan, now);

        let active_cfg = ExpediterConfig {
            mode: ExpediterMode::Active,
            ..ExpediterConfig::default()
        };
        let active_plan = evaluate_expediter_sweep(
            &[obs_old.clone(), forced_pass_red_ci],
            &BTreeMap::new(),
            &active_cfg,
            false,
            now,
        );
        assert_eq!(active_plan.drive_counts.needs_owner, 0);
        assert_eq!(active_plan.drive_counts.waiting_external, 1);
        assert_eq!(active_plan.tracked_runs.len(), 1);
        assert_eq!(active_plan.proposals.len(), 1);
        assert_eq!(active_plan.active_ci_authorizations.len(), 1);
        assert_eq!(active_plan.proposals[0].run_id, "obs-cur");
        assert_eq!(
            active_plan.proposals[0].action,
            ExpediterActionKind::EnqueueReviseForCi
        );

        // Same-head clean recovery: once CI clears on `head_1`, clean Pass is immediately
        // eligible in Shadow (zero approval cooldown burned during red CI!), emits ONE Pass
        // brief, shares cooldown across observer replacement, re-triggers on `head_2`, and
        // emits 0 Active actions.
        let mut clean_pass = obs_cur.clone();
        clean_pass.failing_ci_checks.clear();
        clean_pass.failing_ci_identities.clear();
        clean_pass.ci_failed_since_unix = None;
        clean_pass.ci_failed_since_nanos = None;
        clean_pass.ci_failed_latest_nanos = None;
        clean_pass.include_pass(Some(&head_1));
        assert_eq!(clean_pass.owner_action, Some(OwnerAction::Pass));

        let clean_shadow_plan = evaluate_expediter_sweep(
            &[clean_pass.clone()],
            &red_shadow_state.cooldowns,
            &shadow_cfg,
            false,
            now + 60,
        );
        assert_eq!(clean_shadow_plan.drive_counts.needs_owner, 1);
        assert_eq!(clean_shadow_plan.proposals.len(), 1);
        assert_eq!(
            clean_shadow_plan.proposals[0].action,
            ExpediterActionKind::EmitActionBrief
        );
        let mut shadow_state = ExpediterState::default();
        let _ = shadow_state.apply_sweep(&clean_shadow_plan, now + 60);
        let mut obs_rep = clean_pass.clone();
        obs_rep.run_id = "obs-rep".to_owned();
        assert!(evaluate_expediter_sweep(
            &[obs_rep.clone()],
            &shadow_state.cooldowns,
            &shadow_cfg,
            false,
            now + 120
        )
        .proposals
        .is_empty());
        obs_rep.tracked_head = Some(head_2.clone());
        obs_rep.reviewed_head = Some(head_2);
        assert_eq!(
            evaluate_expediter_sweep(
                &[obs_rep],
                &shadow_state.cooldowns,
                &shadow_cfg,
                false,
                now + 120
            )
            .proposals
            .len(),
            1
        );
        assert!(evaluate_expediter_sweep(
            &[clean_pass.clone()],
            &BTreeMap::new(),
            &active_cfg,
            false,
            now
        )
        .proposals
        .is_empty());

        // 3. Invalid/unreadable, future-dated, or pending-owner-change evidence MUST
        //    disqualify Pass (zero premature Pass brief, zero Pass cooldown, zero Active CI),
        //    AND a disqualified Pass (even by future timestamp folded at `now_nanos`) MUST
        //    NOT win canonical observer priority over a valid clean Pass sibling!
        let mut future_pass = clean_pass.clone();
        future_pass.run_id = "obs-future-pass".to_owned();
        future_pass.updated_unix = now - 600;
        future_pass.ci_observed_nanos = Some(i128::from(now + 1) * 1_000_000_000);
        let future_only = evaluate_expediter_sweep(
            std::slice::from_ref(&future_pass),
            &BTreeMap::new(),
            &shadow_cfg,
            false,
            now,
        );
        assert_eq!(future_only.drive_counts.needs_owner, 0);
        assert_eq!(future_only.drive_counts.waiting_external, 1);
        assert!(future_only.proposals.is_empty());
        // Sibling competition: valid clean Pass `clean_pass` MUST beat future-disqualified
        // `future_pass` despite `future_pass` having a newer `updated_unix`.
        let sibling_plan = evaluate_expediter_sweep(
            &[future_pass, clean_pass.clone()],
            &BTreeMap::new(),
            &shadow_cfg,
            false,
            now,
        );
        assert_eq!(sibling_plan.drive_counts.needs_owner, 1);
        assert_eq!(sibling_plan.tracked_runs.len(), 1);
        assert_eq!(sibling_plan.tracked_runs[0].run_id, "obs-cur");

        for mutate in [
            Box::new(|r: &mut RunDriveInput| r.ci_observation_invalid = true)
                as Box<dyn Fn(&mut RunDriveInput)>,
            Box::new(|r: &mut RunDriveInput| r.owner_feedback_invalid = true),
            Box::new(|r: &mut RunDriveInput| {
                r.owner_feedback_observed_nanos = Some(i128::from(now + 5) * 1_000_000_000);
            }),
            Box::new(|r: &mut RunDriveInput| r.has_owner_changes_requested = true),
            Box::new(|r: &mut RunDriveInput| {
                r.has_owner_changes_requested = true;
                r.has_unhandled_owner_changes = true;
                r.auto_revise_enabled = true;
            }),
        ] {
            let mut unsafe_pass = clean_pass.clone();
            mutate(&mut unsafe_pass);
            let p_shadow = evaluate_expediter_sweep(
                std::slice::from_ref(&unsafe_pass),
                &BTreeMap::new(),
                &shadow_cfg,
                false,
                now,
            );
            assert_eq!(p_shadow.drive_counts.needs_owner, 0);
            assert!(p_shadow.proposals.is_empty());
            assert!(evaluate_expediter_sweep(
                &[unsafe_pass],
                &BTreeMap::new(),
                &active_cfg,
                false,
                now
            )
            .proposals
            .is_empty());
        }

        // Unhandled owner changes with auto-revise disabled surfaces `NeedsOwner` for owner
        // changes (NOT Pass) and does NOT consume the `pass:{head}` cooldown key.
        let mut cr_disabled = clean_pass.clone();
        cr_disabled.has_owner_changes_requested = true;
        cr_disabled.has_unhandled_owner_changes = true;
        cr_disabled.auto_revise_enabled = false;
        let cr_plan = evaluate_expediter_sweep(
            std::slice::from_ref(&cr_disabled),
            &BTreeMap::new(),
            &shadow_cfg,
            false,
            now,
        );
        assert_eq!(cr_plan.drive_counts.needs_owner, 1);
        assert_eq!(cr_plan.proposals.len(), 1);
        assert!(cr_plan.proposals[0].reason.contains("disabled"));
        let mut cr_state = ExpediterState::default();
        let _ = cr_state.apply_sweep(&cr_plan, now);
        // Once owner changes resolve cleanly on the same head, Pass is NOT blocked by `cr_state.cooldowns`.
        assert_eq!(
            evaluate_expediter_sweep(
                &[clean_pass],
                &cr_state.cooldowns,
                &shadow_cfg,
                false,
                now + 60
            )
            .proposals
            .len(),
            1
        );

        // An observer in active Land Queue beats an inactive duplicate observer for the same PR,
        // suppressing both Shadow reminders and Active CI revisions.
        let lq_beats_plan = evaluate_expediter_sweep(
            &[obs_cur.clone(), lq_pr],
            &BTreeMap::new(),
            &active_cfg,
            false,
            now,
        );
        assert_eq!(lq_beats_plan.drive_counts.driving, 1);
        assert_eq!(lq_beats_plan.drive_counts.needs_owner, 0);
        assert!(lq_beats_plan.proposals.is_empty());

        // Unknown write outcome and actionable worker question on the same PR stay separate,
        // retain strict `NeedsOwner` priority, and never trigger Active CI.
        let separate_plan = evaluate_expediter_sweep(
            &[obs_cur, unk_pr, q_pr],
            &BTreeMap::new(),
            &active_cfg,
            false,
            now,
        );
        assert_eq!(separate_plan.drive_counts.needs_owner, 2);
        assert_eq!(separate_plan.drive_counts.waiting_external, 1);
        assert_eq!(separate_plan.proposals.len(), 1);
        assert_eq!(separate_plan.proposals[0].run_id, "obs-cur");
    }

    #[test]
    fn stall_inspection_episode_identity_preserves_nanos_and_avoids_truncation_collisions() {
        let base_ns: i128 = 1_767_000_000_000_000_000;
        let d_base = expediter_stall_episode_digest(
            "run-1", 1, "coding", base_ns, "worker-a", "sess-1", None, None,
        );
        assert_eq!(d_base.len(), 64);
        assert!(d_base
            .bytes()
            .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')));

        // 1ns drift in `updated_nanos` produces a distinct episode digest.
        let d_ns = expediter_stall_episode_digest(
            "run-1",
            1,
            "coding",
            base_ns + 1,
            "worker-a",
            "sess-1",
            None,
            None,
        );
        assert_ne!(d_base, d_ns);

        // Same-agent session replacement (`sess-1` -> `sess-2`) and retained
        // `session_finished_nanos` each produce distinct episode digests.
        let d_sess2 = expediter_stall_episode_digest(
            "run-1", 1, "coding", base_ns, "worker-a", "sess-2", None, None,
        );
        let d_fin = expediter_stall_episode_digest(
            "run-1",
            1,
            "coding",
            base_ns,
            "worker-a",
            "sess-1",
            Some(base_ns + 100),
            None,
        );
        assert_ne!(d_base, d_sess2);
        assert_ne!(d_base, d_fin);

        // `None` vs `Some(0)` vs `Some(ns)` vs `Some(ns + 1)` are all distinct.
        let d_zero = expediter_stall_episode_digest(
            "run-1",
            1,
            "coding",
            base_ns,
            "worker-a",
            "sess-1",
            None,
            Some(0),
        );
        let d_prog = expediter_stall_episode_digest(
            "run-1",
            1,
            "coding",
            base_ns,
            "worker-a",
            "sess-1",
            None,
            Some(base_ns + 500_000_000),
        );
        let d_prog_1ns = expediter_stall_episode_digest(
            "run-1",
            1,
            "coding",
            base_ns,
            "worker-a",
            "sess-1",
            None,
            Some(base_ns + 500_000_001),
        );
        assert_ne!(d_base, d_zero);
        assert_ne!(d_zero, d_prog);
        assert_ne!(d_prog, d_prog_1ns);

        // Long worker & session IDs exceeding `MAX_EVENT_SOURCE_ID_CHARS` (256) that differ
        // only past byte 280 produce distinct fixed-length 91-char source_event_ids.
        let long_a = format!("{}-a", "w".repeat(300));
        let long_b = format!("{}-b", "w".repeat(300));
        let long_sess_a = format!("{}-sa", "s".repeat(300));
        let long_sess_b = format!("{}-sb", "s".repeat(300));
        let id_a = expediter_stall_source_event_id(&expediter_stall_episode_digest(
            "run-1",
            1,
            "coding",
            base_ns,
            &long_a,
            &long_sess_a,
            None,
            None,
        ));
        let id_b = expediter_stall_source_event_id(&expediter_stall_episode_digest(
            "run-1",
            1,
            "coding",
            base_ns,
            &long_b,
            &long_sess_a,
            None,
            None,
        ));
        let id_c = expediter_stall_source_event_id(&expediter_stall_episode_digest(
            "run-1",
            1,
            "coding",
            base_ns,
            &long_a,
            &long_sess_b,
            None,
            None,
        ));
        assert_eq!(id_a.len(), 91);
        assert_eq!(id_b.len(), 91);
        assert_eq!(id_c.len(), 91);
        assert!(id_a.len() < 256);
        assert_ne!(id_a, id_b);
        assert_ne!(id_a, id_c);
        assert!(id_a.starts_with(EXPEDITER_STALL_INSPECT_EVENT_PREFIX));

        // Length-prefixed framing prevents boundary concatenation collisions.
        let f1 = expediter_stall_episode_digest("ab", 1, "c", base_ns, "w", "s", None, None);
        let f2 = expediter_stall_episode_digest("a", 1, "bc", base_ns, "w", "s", None, None);
        assert_ne!(f1, f2);

        // Rendered note stays strictly factual, bounded (<= MAX_EXPEDITER_STALL_NOTE_CHARS),
        // and free of secrets even with 302-char worker and session IDs.
        let note = render_expediter_stall_inspection_note(&ExpediterStallInspectionNoteParams {
            stage: "coding",
            attempt: 2,
            worker_agent_id: &long_a,
            session_uuid: &long_sess_a,
            session_status: "running",
            silent_secs: 1_845,
            threshold_secs: 1_800,
            worker_event_count: 3,
            session_finished_nanos: Some(base_ns + 250_000_000),
            latest_worker_progress_nanos: Some(base_ns + 500_000_000),
        });
        assert!(note.starts_with(EXPEDITER_STALL_INSPECT_SUMMARY_PREFIX));
        assert!(note.contains("stage=coding"));
        assert!(note.contains("attempt=2"));
        assert!(note.contains("..len=302"));
        assert!(note.contains("session_id="));
        assert!(note.contains("..len=303"));
        assert!(note.contains("session=running"));
        assert!(note.contains("silent=1845s"));
        assert!(note.contains("threshold=1800s"));
        assert!(note.contains("worker_events=3"));
        assert!(note.contains("last_worker_progress="));
        assert!(note.contains(".5Z"));
        assert!(note.contains("session_finished="));
        assert!(note.contains(".25Z"));
        assert!(note.contains("read-only note; no worker nudge sent"));
        assert!(note.chars().count() <= MAX_EXPEDITER_STALL_NOTE_CHARS);
        assert_eq!(crate::land_queue::scrub_secrets(&note), note);
    }
}
