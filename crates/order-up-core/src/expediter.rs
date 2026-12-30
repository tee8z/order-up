//! Durable `ThreadDriveState` lifecycle model and deterministic Shadow Workstream
//! Expediter tripwires, state persistence, and auto-rotating Paseo thread handoff.
//!
//! Zero-LLM spine:
//! - Classifies every workstream run into an explicit [`ThreadDriveState`]
//!   (`driving`, `waiting_external`, `needs_owner`, `done`, `parked`) so owner
//!   attention reflects only genuine `needs_owner` blockers.
//! - Evaluates deterministic stall/CI/review tripwires with per-fingerprint
//!   cooldowns and strict object-only, duplicate-key-rejecting JSON ledger
//!   decoding (fail-closed on corrupt stored state).
//! - Tracks an optional dedicated Paseo `"Order Up Expediter"` thread and
//!   determines when to auto-rotate (compact) it cleanly from durable SQLite
//!   state without ever losing workstream context.

use std::collections::BTreeMap;
use std::fmt;

use serde::de::{self, Deserializer, MapAccess, SeqAccess, Visitor};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Number, Value};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::{OrderUpError, Result};

/// Settings key storing [`ExpediterState`] in `runs.sqlite3`.
pub const WORKSTREAM_EXPEDITER_SETTING_KEY: &str = "workstream_expediter";

/// Settings key recording that a run's reviewed head was explicitly routed to
/// human merge by target auto-merge bounds (canonical lowercase SHA).
pub fn auto_merge_routed_setting_key(run_id: &str, head: &str) -> String {
    format!(
        "auto-merge-routed:{}:{}",
        run_id.trim(),
        head.trim().to_ascii_lowercase()
    )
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
const MAX_RECENT_ACTIONS: usize = 100;
const MAX_COOLDOWN_ENTRIES: usize = 500;
pub const MAX_TRACKED_RUNS: usize = 500;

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
                        return Err(de::Error::custom("duplicate JSON object key"));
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
        .map_err(|_| OrderUpError::InvalidData("invalid strict JSON".to_owned()))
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
    fn inc(&mut self, state: ThreadDriveState) {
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
            ExpediterMode::Shadow | ExpediterMode::Active => {
                let mode = state.config.mode;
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
                // `pendingProposalsCount` reports bounded shadow proposal history
                // matching Health for Shadow mode only (never extrapolated to Active).
                let recent_shadow_count = if mode == ExpediterMode::Shadow {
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
                    pending_proposals_count: recent_shadow_count,
                }
            }
        }
    }
}

/// Operating mode for the Workstream Expediter.
///
/// - [`Self::Shadow`] (default): observes and logs proposed actions plus
///   updates the dedicated Paseo Expediter thread without mutating runs or PRs.
/// - [`Self::Active`]: executes allowlisted actions (`EnqueueReviseForCi`,
///   `NudgeOrInspect`, `EmitActionBrief`, and protected Land Queue enrollment on
///   `NudgeOwnerOrAutoLand`) with strict dispatch-time authority and fail-closed
///   guards.
/// - [`Self::Off`]: disabled; performs no sweeps or mutations.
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
    /// Manage one dedicated, auto-rotating Paseo `"Order Up Expediter"` thread
    /// that receives concise digests / Action Briefs and can be queried
    /// interactively. Disabling this flag only disables the digest thread; it
    /// does not stop `ExpediterMode::Active` dispatch (set `mode` to `"shadow"`
    /// or `"off"` to stop active dispatch).
    #[serde(default = "default_true")]
    pub paseo_thread_enabled: bool,
    /// Rotate (open a fresh thread seeded from durable SQLite state and retain
    /// the prior dedicated thread until Paseo supports atomic conditional idle
    /// archival) once the Expediter Paseo thread reaches this many
    /// controller-posted turns while idle.
    #[serde(default = "default_thread_max_turns")]
    pub thread_max_turns: u32,
    /// Rotate the Expediter Paseo thread once it reaches this age in seconds while idle.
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

/// Outcome of an active-mode Expediter action dispatch.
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

/// Read-only display view of an owner Action Brief passed to Paseo digest and
/// handoff renderers without exposing constructible or cloneable execution
/// records before confirmed delivery.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ActionBriefDigestItem<'a> {
    pub identifier: &'a str,
    pub target_id: &'a str,
    pub pr_url: Option<&'a str>,
    pub detail: &'a str,
}

/// Lossless, collision-resistant identity digest for a CI check name derived
/// from its exact original raw check name bytes
/// (`sha256("order-up:ci-check-name:v1\0" || raw_name)`), without trimming
/// whitespace so GitHub check names like `"build"` and `"build "` never collide.
///
/// Storing this one-way hash alongside the scrubbed/clipped display `name` in
/// `pr_ci_observations.checks` lets active CI recovery match long (>150-char)
/// check names and distinguish checks whose scrubbed display names collide
/// without ever storing raw secret-bearing check names in SQLite.
pub fn ci_check_identity(raw_name: &str) -> String {
    let mut h = Sha256::new();
    h.update(b"order-up:ci-check-name:v1\0");
    h.update(raw_name.as_bytes());
    hex::encode(h.finalize())
}

/// One observed active failing CI check with its sanitized display name,
/// optional lossless identity hash (`ci_check_identity(raw_name)`), and
/// earliest completion/observation timestamp (both integer seconds and exact
/// nanoseconds for subsecond-accurate grace evaluation).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObservedFailingCiCheck {
    pub display_name: String,
    pub identity_hash: Option<String>,
    pub failed_since_unix: Option<i64>,
    pub failed_since_nanos: Option<i128>,
}

impl ObservedFailingCiCheck {
    /// Returns exact nanoseconds when available, falling back to `failed_since_unix`
    /// scaled to whole seconds for legacy callers.
    pub fn effective_failed_since_nanos(&self) -> Option<i128> {
        self.failed_since_nanos.or_else(|| {
            self.failed_since_unix
                .map(|s| i128::from(s) * 1_000_000_000)
        })
    }
}

/// Durable audit record of one active-mode Expediter action attempt.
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
    pub executed_at: i64,
}

impl ExpediterActionRecord {
    /// Scrubs secrets and URL userinfo from all externally supplied display fields
    /// before persistence or UI rendering.
    pub fn sanitize_display_fields(&mut self) {
        self.identifier = sanitize_display_text(&self.identifier);
        self.target_id = sanitize_display_text(&self.target_id);
        self.detail = sanitize_display_text(&self.detail);
        if let Some(ref mut pr_url) = self.pr_url {
            *pr_url = sanitize_pr_url(pr_url);
        }
    }

    /// Shared post-sanitization validation enforced identically at both the
    /// sole-writer boundary (`RecordExpediterActionsRequest::try_new`) and
    /// persisted ledger restore (`ExpediterState::try_parse`).
    pub fn validate(&self) -> Result<()> {
        validate_safe_identity("action.fingerprint", &self.fingerprint)?;
        validate_safe_identity("action.run_id", &self.run_id)?;
        if self.identifier.trim().is_empty()
            || self.target_id.trim().is_empty()
            || self.detail.trim().is_empty()
            || self.executed_at <= 0
        {
            return Err(OrderUpError::InvalidData(
                "expediter action record contains empty or invalid required fields".to_owned(),
            ));
        }
        Ok(())
    }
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
    failed_checks: &[String],
) -> String {
    let unique: std::collections::BTreeSet<&str> = failed_checks
        .iter()
        .map(|s| s.trim())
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
    for name in unique {
        h.update((name.len() as u64).to_be_bytes());
        h.update(name.as_bytes());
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

/// One deduplicated shadow proposal produced by [`evaluate_expediter_sweep_at_nanos`].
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
}

/// Remove URL userinfo (`user[:pass]@`) from every `scheme://...`, leading `//...`,
/// or embedded protocol-relative `//...` authority in `raw`, then scrub credential
/// shapes with `scrub_secrets`.
pub fn sanitize_display_text(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    let mut cursor = 0;
    while let Some(rel) = raw[cursor..].find("//") {
        let slash_pos = cursor + rel;
        let after_slashes = slash_pos + 2;
        if raw[after_slashes..].starts_with('/') {
            // Preserve the first `/` and re-evaluate from the second `/` so runs like
            // `///user:pass@host` still strip userinfo after the final `//`.
            out.push_str(&raw[cursor..slash_pos + 1]);
            cursor = slash_pos + 1;
            continue;
        }
        out.push_str(&raw[cursor..after_slashes]);
        let rest = &raw[after_slashes..];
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
    out.push_str(&raw[cursor..]);
    crate::land_queue::scrub_secrets(&out)
}

/// Remove URL userinfo (`user[:pass]@`) and scrub credential shapes from a PR URL.
pub fn sanitize_pr_url(raw: &str) -> String {
    sanitize_display_text(raw.trim())
}

impl ExpediterProposal {
    /// Scrub credential shapes and URL userinfo from all externally supplied display fields.
    pub fn sanitize_display_fields(&mut self) {
        self.identifier = sanitize_display_text(&self.identifier);
        self.target_id = sanitize_display_text(&self.target_id);
        self.pr_url = self.pr_url.as_deref().map(sanitize_pr_url);
        self.reason = sanitize_display_text(&self.reason);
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
}

impl TrackedRunDrive {
    /// Scrub credential shapes and URL userinfo from all externally supplied display fields.
    pub fn sanitize_display_fields(&mut self) {
        self.identifier = sanitize_display_text(&self.identifier);
        self.target_id = sanitize_display_text(&self.target_id);
        self.stage = sanitize_display_text(&self.stage);
        self.pr_url = self.pr_url.as_deref().map(sanitize_pr_url);
        self.reason = sanitize_display_text(&self.reason);
    }
}

/// Reason why the dedicated Paseo Expediter thread should auto-rotate (compact).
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

    pub fn needs_rotation(
        &self,
        cfg: &ExpediterConfig,
        now_unix: i64,
    ) -> Option<ThreadRotationReason> {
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
    pub last_sweep_at: Option<i64>,
    pub last_summary: Option<String>,
    pub drive_counts: DriveStateCounts,
    pub tracked_runs: Vec<TrackedRunDrive>,
    pub recent_proposals: Vec<ExpediterProposal>,
    #[serde(default)]
    pub recent_actions: Vec<ExpediterActionRecord>,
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
        if let Some(thread_val) = root.get("thread") {
            if !thread_val.is_null() && !thread_val.is_object() {
                return Err(OrderUpError::InvalidData(format!(
                    "settings[{WORKSTREAM_EXPEDITER_SETTING_KEY}] decode: `thread` must be null or JSON object"
                )));
            }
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
        }
        for prop in &state.recent_proposals {
            validate_safe_identity("recent_proposals.fingerprint", &prop.fingerprint)?;
            validate_safe_identity("recent_proposals.run_id", &prop.run_id)?;
        }
        // Sanitize all restored external display text before exposing via API/Health
        // or re-persisting on later sweeps, and enforce shared action validation
        // identically across write and restore boundaries.
        if let Some(ref mut summary) = state.last_summary {
            *summary = sanitize_display_text(summary);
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
        Ok(state)
    }

    /// Prepends newly recorded active-mode action outcomes, scrubbing display
    /// fields and capping history at `MAX_RECENT_ACTIONS`.
    pub fn record_actions(&mut self, mut actions: Vec<ExpediterActionRecord>) {
        if actions.is_empty() {
            return;
        }
        for act in &mut actions {
            act.sanitize_display_fields();
        }
        actions.append(&mut self.recent_actions);
        actions.truncate(MAX_RECENT_ACTIONS);
        self.recent_actions = actions;
    }

    /// Apply a completed sweep plan inside the sole-writer transaction,
    /// enforcing per-fingerprint cooldowns and retention bounds.
    ///
    /// Returns the proposals newly accepted (not suppressed by cooldown).
    pub fn apply_sweep(
        &mut self,
        plan: &ExpediterSweepPlan,
        now_unix: i64,
    ) -> Vec<ExpediterProposal> {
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
            // Defer new dispatches once unexpired cooldown capacity is full
            // rather than evicting an unexpired fingerprint and risking
            // duplicate active nudges, revisions, or briefs.
            if self.cooldowns.len() >= MAX_COOLDOWN_ENTRIES {
                break;
            }
            self.cooldowns
                .insert(proposal.fingerprint.clone(), now_unix);
            let mut scrubbed = proposal.clone();
            scrubbed.sanitize_display_fields();
            accepted.push(scrubbed);
        }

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
            ExpediterMode::Active => format!("{} active action(s)", accepted.len()),
            ExpediterMode::Shadow => format!("{} new shadow proposal(s)", accepted.len()),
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
    pub agent_id: Option<String>,
    pub cancel: bool,
    pub updated_unix: i64,
    /// Full-precision nanosecond `updated` timestamp when parsed from RFC 3339,
    /// avoiding subsecond truncation in stall/stale-review/needs-owner thresholds.
    pub updated_nanos: Option<i128>,
    /// True when `runs.updated` failed strict RFC 3339 parsing; suppresses
    /// age-based Expediter proposals instead of falling back to `runs.created`.
    pub updated_invalid: bool,
    pub pr_url: Option<String>,
    pub tracked_head: Option<String>,
    pub has_pending_question: bool,
    /// Exact same-attempt pending question identifier when unambiguous.
    pub pending_question_id: Option<String>,
    /// Strict RFC 3339 nanosecond creation timestamp of `pending_question_id`.
    pub pending_question_created_nanos: Option<i128>,
    /// True when multiple pending questions or invalid question metadata exist
    /// for `(run_id, attempt)` (keeps `NeedsOwner` state but suppresses automated
    /// Action Brief dispatch fail-closed).
    pub pending_question_ambiguous: bool,
    pub in_active_land_queue: bool,
    pub has_active_revise_run: bool,
    pub failing_ci_checks: Vec<String>,
    /// Per-check completion (or observation fallback) unix timestamps keyed by
    /// check name so each failing check's grace period is evaluated individually
    /// rather than inheriting an earlier unrelated failure's timestamp.
    pub failing_ci_check_times: BTreeMap<String, i64>,
    /// Structured per-check failure records preserving lossless `identity_hash`
    /// (`ci_check_identity(raw_name)`) and per-check completion timestamps so
    /// clipped (>150-char) or redacted-colliding check names never collide.
    pub failing_ci_check_records: Vec<ObservedFailingCiCheck>,
    /// Earliest completion (or fallback observation) unix timestamp of failing
    /// checks on `tracked_head`, so repeated 5-minute PR watcher polls do not
    /// reset CI failure grace.
    pub ci_failed_since_unix: Option<i64>,
    /// True when a matching `pr_ci_observations` row exists for the current head
    /// and PR URL but failed strict decoding (e.g. duplicate keys or malformed
    /// `active_failure`); suppresses both CI-revision and clean-CI recommendations.
    pub ci_observation_invalid: bool,
    /// True ONLY when a matching `pr_ci_observations` row for the current
    /// `(run_id, attempt, tracked_head, pr_url)` exists and decoded validly.
    pub has_verified_ci_observation: bool,
    pub has_unhandled_owner_changes: bool,
    /// True when a matching `pr_owner_feedback` row exists for the current head
    /// with ANY unsuperseded owner `CHANGES_REQUESTED` review, independently of
    /// `auto_revise_ledger.handled_batches` (Active auto-land and CI revision
    /// never proceed on a head with an unsuperseded owner change request).
    pub has_owner_changes_requested: bool,
    /// True when a matching `pr_owner_feedback` row exists for the current head
    /// and PR URL but failed strict decoding (e.g. duplicate keys, missing `state`,
    /// or missing `id` on a `CHANGES_REQUESTED` review); suppresses clean-evidence
    /// recommendations such as `NudgeOwnerOrAutoLand`.
    pub owner_feedback_invalid: bool,
    /// True ONLY when a matching `pr_owner_feedback` row for the current
    /// `(run_id, attempt, tracked_head, pr_url)` exists and decoded validly.
    pub has_verified_owner_feedback: bool,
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
    /// Full-precision nanosecond `updated` timestamp, falling back to whole-second
    /// `updated_unix` when `updated_nanos` is unset.
    pub fn effective_updated_nanos(&self) -> i128 {
        self.updated_nanos
            .unwrap_or_else(|| i128::from(self.updated_unix) * 1_000_000_000)
    }
}

/// Pure output of [`evaluate_expediter_sweep_at_nanos`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ExpediterSweepPlan {
    pub drive_counts: DriveStateCounts,
    pub tracked_runs: Vec<TrackedRunDrive>,
    pub proposals: Vec<ExpediterProposal>,
}

fn is_terminal_stage(stage: &str) -> bool {
    matches!(
        stage,
        "done" | "merged" | "closed" | "cancelled" | "superseded" | "abandoned"
    )
}

fn is_owner_blocked_stage(stage: &str) -> bool {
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

pub fn classify_run_drive_state(
    input: &RunDriveInput,
    hold_active: bool,
) -> (ThreadDriveState, String) {
    if input.cancel || is_terminal_stage(input.stage.as_str()) {
        return (
            ThreadDriveState::Done,
            format!("terminal stage `{}`", input.stage),
        );
    }
    if input.has_pending_question {
        return (
            ThreadDriveState::NeedsOwner,
            "pending worker question awaiting owner reply".to_owned(),
        );
    }
    if is_owner_blocked_stage(input.stage.as_str()) {
        return (
            ThreadDriveState::NeedsOwner,
            format!("run in `{}` requires owner decision", input.stage),
        );
    }
    if hold_active && input.stage == "queued" {
        return (
            ThreadDriveState::Parked,
            "queued while execution_hold is active".to_owned(),
        );
    }
    if input.in_active_land_queue {
        return (
            ThreadDriveState::Driving,
            "queued in Land Queue for merge verification".to_owned(),
        );
    }
    if input.has_active_revise_run {
        return (
            ThreadDriveState::Driving,
            "active revision run in progress for this PR".to_owned(),
        );
    }
    if is_driving_stage(input.stage.as_str()) {
        return (
            ThreadDriveState::Driving,
            format!("active in stage `{}`", input.stage),
        );
    }
    if input.stage == "pr_open" {
        if input.has_unhandled_owner_changes && !input.auto_revise_enabled {
            return (
                ThreadDriveState::NeedsOwner,
                "owner requested changes and automatic revision is disabled for this target"
                    .to_owned(),
            );
        }
        if input.has_unhandled_owner_changes && input.auto_revise_budget_unreadable {
            return (
                ThreadDriveState::NeedsOwner,
                "owner requested changes and auto-revise ledger is unreadable".to_owned(),
            );
        }
        if input.auto_revise_cap_reached && input.has_unhandled_owner_changes {
            return (
                ThreadDriveState::NeedsOwner,
                "owner requested changes and auto-revise cap reached".to_owned(),
            );
        }
        if input.ci_observation_invalid || input.owner_feedback_invalid {
            return (
                ThreadDriveState::WaitingExternal,
                "open PR has unreadable cached CI or owner-review observation".to_owned(),
            );
        }
        if !input.failing_ci_checks.is_empty() {
            return (
                ThreadDriveState::WaitingExternal,
                format!(
                    "open PR has {} failing required CI check(s)",
                    input.failing_ci_checks.len()
                ),
            );
        }
        if input.has_unhandled_owner_changes {
            return (
                ThreadDriveState::WaitingExternal,
                "open PR awaiting automatic revision for owner changes".to_owned(),
            );
        }
        return (
            ThreadDriveState::WaitingExternal,
            "open PR awaiting review or landing".to_owned(),
        );
    }
    (
        ThreadDriveState::Parked,
        format!("unclassified stage `{}`", input.stage),
    )
}

fn proposal_fingerprint(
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

/// Returns the subset of observed failing CI checks whose OWN completion (or
/// fallback observation/run update) timestamp has elapsed at least
/// `cfg.pr_ci_grace_secs` relative to `now_nanos` (preserving full subsecond
/// precision), keeping each check's lossless `identity_hash` when recorded.
pub fn grace_elapsed_failing_check_records_at_nanos(
    input: &RunDriveInput,
    cfg: &ExpediterConfig,
    now_nanos: i128,
) -> Vec<ObservedFailingCiCheck> {
    let grace_nanos = i128::from(cfg.pr_ci_grace_secs) * 1_000_000_000;
    let fallback_since = input.ci_failed_since_unix.unwrap_or(input.updated_unix);
    let fallback_since_nanos = input
        .ci_failed_since_unix
        .map(|s| i128::from(s) * 1_000_000_000)
        .unwrap_or_else(|| input.effective_updated_nanos());
    if !input.failing_ci_check_records.is_empty() {
        let mut records: Vec<ObservedFailingCiCheck> = input
            .failing_ci_check_records
            .iter()
            .filter(|rec| {
                let since_nanos = rec
                    .effective_failed_since_nanos()
                    .unwrap_or(fallback_since_nanos);
                now_nanos.saturating_sub(since_nanos) >= grace_nanos
            })
            .cloned()
            .collect();
        records.sort_by(|a, b| {
            a.identity_hash
                .cmp(&b.identity_hash)
                .then_with(|| a.display_name.cmp(&b.display_name))
        });
        return records;
    }
    let mut names: Vec<&String> = input.failing_ci_checks.iter().collect();
    names.sort();
    names.dedup();
    names
        .into_iter()
        .filter_map(|name| {
            let since = input
                .failing_ci_check_times
                .get(name.as_str())
                .copied()
                .unwrap_or(fallback_since);
            let since_nanos = i128::from(since) * 1_000_000_000;
            (now_nanos.saturating_sub(since_nanos) >= grace_nanos).then(|| ObservedFailingCiCheck {
                display_name: name.clone(),
                identity_hash: None,
                failed_since_unix: Some(since),
                failed_since_nanos: Some(since_nanos),
            })
        })
        .collect()
}

/// Whole-second convenience wrapper around
/// [`grace_elapsed_failing_check_records_at_nanos`] for unit tests.
#[cfg(test)]
fn grace_elapsed_failing_check_records(
    input: &RunDriveInput,
    cfg: &ExpediterConfig,
    now_unix: i64,
) -> Vec<ObservedFailingCiCheck> {
    grace_elapsed_failing_check_records_at_nanos(input, cfg, i128::from(now_unix) * 1_000_000_000)
}

/// Whole-second convenience wrapper around [`evaluate_expediter_sweep_at_nanos`]
/// for unit tests.
#[cfg(test)]
fn evaluate_expediter_sweep(
    inputs: &[RunDriveInput],
    prev_cooldowns: &BTreeMap<String, i64>,
    cfg: &ExpediterConfig,
    hold_active: bool,
    now_unix: i64,
) -> ExpediterSweepPlan {
    evaluate_expediter_sweep_at_nanos(
        inputs,
        prev_cooldowns,
        cfg,
        hold_active,
        i128::from(now_unix) * 1_000_000_000,
    )
}

/// Pure, deterministic classifier + Shadow Expediter tripwire evaluator with
/// nanosecond precision so fractional-second CI completion/observation
/// timestamps never pass a grace period early due to second truncation.
///
/// Zero I/O, zero LLM calls. When `hold_active` is true, runs are still classified
/// (with queued runs marked `Parked`) and no active-mutation proposals are emitted
/// (fail-closed).
pub fn evaluate_expediter_sweep_at_nanos(
    inputs: &[RunDriveInput],
    prev_cooldowns: &BTreeMap<String, i64>,
    cfg: &ExpediterConfig,
    hold_active: bool,
    now_nanos: i128,
) -> ExpediterSweepPlan {
    let now_unix = now_nanos.div_euclid(1_000_000_000) as i64;
    let mut counts = DriveStateCounts::default();
    let mut tracked_runs = Vec::new();
    let mut proposals = Vec::new();
    let cooldown = cfg.proposal_cooldown_secs as i64;
    let unexpired_cooldowns = prev_cooldowns
        .values()
        .filter(|&&prev_at| now_unix.saturating_sub(prev_at) < cooldown)
        .count();
    let max_new_proposals = cfg
        .max_proposals_per_pass
        .min(MAX_COOLDOWN_ENTRIES.saturating_sub(unexpired_cooldowns));

    let mut ordered: Vec<&RunDriveInput> = inputs.iter().collect();
    ordered.sort_by(|a, b| {
        a.updated_unix
            .cmp(&b.updated_unix)
            .then_with(|| a.run_id.cmp(&b.run_id))
    });

    for input in ordered {
        let (drive_state, reason) = classify_run_drive_state(input, hold_active);
        counts.inc(drive_state);
        if drive_state != ThreadDriveState::Done {
            let mut tracked = TrackedRunDrive {
                run_id: input.run_id.clone(),
                identifier: input.identifier.clone(),
                target_id: input.target_id.clone(),
                stage: input.stage.clone(),
                drive_state,
                reason: reason.clone(),
                updated_at: input.updated_unix,
                pr_url: input.pr_url.clone(),
            };
            tracked.sanitize_display_fields();
            tracked_runs.push(tracked);
        }

        if cfg.mode == ExpediterMode::Off || hold_active || proposals.len() >= max_new_proposals {
            continue;
        }

        let age_nanos = now_nanos.saturating_sub(input.effective_updated_nanos());
        let age = age_nanos.div_euclid(1_000_000_000) as i64;
        let stall_threshold_nanos = i128::from(cfg.stall_threshold_secs) * 1_000_000_000;
        let pr_review_stale_nanos = i128::from(cfg.pr_review_stale_secs) * 1_000_000_000;
        let needs_owner_brief_nanos = i128::from(cfg.needs_owner_brief_secs) * 1_000_000_000;
        let candidate: Option<(ExpediterActionKind, String, String)> = match drive_state {
            ThreadDriveState::Driving
                if !input.in_active_land_queue
                    && !input.updated_invalid
                    && age_nanos >= stall_threshold_nanos =>
            {
                Some((
                    ExpediterActionKind::NudgeOrInspect,
                    format!(
                        "Run {} has been in `{}` for {}m without stage movement; inspect worker or nudge.",
                        input.identifier,
                        input.stage,
                        age / 60
                    ),
                    format!("stall:{}", input.updated_unix),
                ))
            }
            ThreadDriveState::WaitingExternal
                if input.stage == "pr_open"
                    && !input.ci_observation_invalid
                    && !input.owner_feedback_invalid
                    && !input.has_owner_changes_requested
                    && !input.has_unhandled_owner_changes
                    && !input.failing_ci_checks.is_empty()
                    && !input.has_active_revise_run
                    && !input.in_active_land_queue =>
            {
                let eligible_records =
                    grace_elapsed_failing_check_records_at_nanos(input, cfg, now_nanos);
                if !eligible_records.is_empty() {
                    let head = input.tracked_head.as_deref().unwrap_or("unknown");
                    let short_head: String = head.chars().take(12).collect();
                    let earliest_eligible = eligible_records
                        .iter()
                        .filter_map(|rec| {
                            rec.failed_since_unix.or_else(|| {
                                input
                                    .failing_ci_check_times
                                    .get(rec.display_name.as_str())
                                    .copied()
                            })
                        })
                        .min()
                        .or(input.ci_failed_since_unix);
                    let ci_age = earliest_eligible
                        .map(|ts| now_unix.saturating_sub(ts))
                        .unwrap_or(age);
                    let mut display_names: Vec<String> = eligible_records
                        .iter()
                        .map(|r| sanitize_display_text(&r.display_name))
                        .filter(|s| !s.is_empty())
                        .collect();
                    display_names.sort();
                    display_names.dedup();
                    let checks_list = display_names
                        .iter()
                        .take(3)
                        .cloned()
                        .collect::<Vec<_>>()
                        .join(", ");
                    let identity_keys: Vec<String> = eligible_records
                        .iter()
                        .map(|r| match &r.identity_hash {
                            Some(h) => format!("hash:{h}"),
                            None => format!("name:{}", r.display_name),
                        })
                        .collect();
                    let anchor_digest = ci_revise_batch_key("proposal", head, &identity_keys);
                    Some((
                        ExpediterActionKind::EnqueueReviseForCi,
                        sanitize_display_text(&format!(
                            "Open PR for {} has failing required CI ({checks_list}) on `{short_head}` for {}m with no active revision; propose `pr-revise`.",
                            input.identifier,
                            ci_age / 60
                        )),
                        format!("ci:{head}:{anchor_digest}"),
                    ))
                } else {
                    None
                }
            }
            ThreadDriveState::WaitingExternal
                if input.stage == "pr_open"
                    && !input.ci_observation_invalid
                    && !input.owner_feedback_invalid
                    && input.failing_ci_checks.is_empty()
                    && !input.has_owner_changes_requested
                    && !input.has_unhandled_owner_changes
                    && !input.has_active_revise_run
                    && !input.in_active_land_queue
                    && !input.updated_invalid
                    && age_nanos >= pr_review_stale_nanos =>
            {
                let head = input.tracked_head.as_deref().unwrap_or("unknown");
                let hint = if input.auto_bounds_enabled {
                    "eligible for auto_bounds check / Land Queue enrollment"
                } else {
                    "awaiting owner review or Land Queue enrollment"
                };
                Some((
                    ExpediterActionKind::NudgeOwnerOrAutoLand,
                    format!(
                        "Open PR for {} has been idle for {}h with no failing CI ({hint}).",
                        input.identifier,
                        age / 3_600
                    ),
                    format!("stale-pr:{head}"),
                ))
            }
            ThreadDriveState::NeedsOwner if !input.updated_invalid => {
                if input.has_pending_question {
                    if input.pending_question_ambiguous {
                        None
                    } else if let (Some(q_id), Some(q_created_nanos)) = (
                        input.pending_question_id.as_deref(),
                        input.pending_question_created_nanos,
                    ) {
                        let effective_since_nanos =
                            input.effective_updated_nanos().max(q_created_nanos);
                        let effective_age_nanos =
                            now_nanos.saturating_sub(effective_since_nanos);
                        if effective_age_nanos >= needs_owner_brief_nanos {
                            let effective_age = effective_age_nanos.div_euclid(1_000_000_000) as i64;
                            Some((
                                ExpediterActionKind::EmitActionBrief,
                                format!(
                                    "{} needs owner call ({reason}) for {}m; propose crisp Action Brief.",
                                    input.identifier,
                                    effective_age / 60
                                ),
                                format!(
                                    "needs-owner:{}:{}:q:{}",
                                    effective_since_nanos.div_euclid(1_000_000_000),
                                    reason,
                                    q_id
                                ),
                            ))
                        } else {
                            None
                        }
                    } else {
                        None
                    }
                } else if age_nanos >= needs_owner_brief_nanos {
                    Some((
                        ExpediterActionKind::EmitActionBrief,
                        format!(
                            "{} needs owner call ({reason}) for {}m; propose crisp Action Brief.",
                            input.identifier,
                            age / 60
                        ),
                        format!("needs-owner:{}:{}", input.updated_unix, reason),
                    ))
                } else {
                    None
                }
            }
            _ => None,
        };

        if let Some((action, prop_reason, anchor)) = candidate {
            let fp = proposal_fingerprint(action, &input.run_id, &input.stage, &anchor);
            if prev_cooldowns
                .get(&fp)
                .is_some_and(|&prev_at| now_unix.saturating_sub(prev_at) < cooldown)
            {
                continue;
            }
            let mut proposal = ExpediterProposal {
                fingerprint: fp,
                run_id: input.run_id.clone(),
                identifier: input.identifier.clone(),
                target_id: input.target_id.clone(),
                pr_url: input.pr_url.clone(),
                drive_state,
                action,
                reason: prop_reason,
                proposed_at: now_unix,
            };
            proposal.sanitize_display_fields();
            proposals.push(proposal);
        }
    }

    ExpediterSweepPlan {
        drive_counts: counts,
        tracked_runs,
        proposals,
    }
}

/// Build a concise digest posted to the dedicated Paseo `"Order Up Expediter"`
/// thread including active-mode action outcomes and read-only owner Action
/// Brief views awaiting confirmed delivery.
pub fn build_thread_digest_with_briefs(
    state: &ExpediterState,
    new_proposals: &[ExpediterProposal],
    action_records: &[ExpediterActionRecord],
    pending_briefs: &[ActionBriefDigestItem<'_>],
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
    if !action_records.is_empty() || !pending_briefs.is_empty() {
        let mut rendered_briefs: Vec<(&str, &str, Option<&str>, &str)> = pending_briefs
            .iter()
            .map(|b| (b.identifier, b.target_id, b.pr_url, b.detail))
            .collect();
        for a in action_records {
            if a.action == ExpediterActionKind::EmitActionBrief
                && a.outcome == ExpediterActionOutcome::Executed
            {
                rendered_briefs.push((
                    a.identifier.as_str(),
                    a.target_id.as_str(),
                    a.pr_url.as_deref(),
                    a.detail.as_str(),
                ));
            }
        }
        let other_actions: Vec<&ExpediterActionRecord> = action_records
            .iter()
            .filter(|a| {
                !(a.action == ExpediterActionKind::EmitActionBrief
                    && a.outcome == ExpediterActionOutcome::Executed)
            })
            .collect();
        if !rendered_briefs.is_empty() {
            lines.push(format!("Owner Action Briefs ({}):", rendered_briefs.len()));
            // Always include every delivered owner brief (never drop behind a 10-item cap).
            for (ident, target_id, pr_url, detail) in rendered_briefs {
                let pr_suffix = pr_url
                    .map(|u| format!(" ({})", sanitize_pr_url(u)))
                    .unwrap_or_default();
                lines.push(format!(
                    "- [action_brief] {} ({}){}: {}",
                    sanitize_display_text(ident),
                    sanitize_display_text(target_id),
                    pr_suffix,
                    sanitize_display_text(detail),
                ));
            }
        }
        if !other_actions.is_empty() {
            lines.push(format!("Active actions ({}):", other_actions.len()));
            for act in other_actions.iter().take(10) {
                let pr_suffix = act
                    .pr_url
                    .as_deref()
                    .map(|u| format!(" ({})", sanitize_pr_url(u)))
                    .unwrap_or_default();
                lines.push(format!(
                    "- [{} · {}] {} ({}){}: {}",
                    act.action.as_str(),
                    act.outcome.as_str(),
                    sanitize_display_text(&act.identifier),
                    sanitize_display_text(&act.target_id),
                    pr_suffix,
                    sanitize_display_text(&act.detail),
                ));
            }
        }
    } else if !new_proposals.is_empty() {
        let heading = if state.config.mode == ExpediterMode::Active {
            format!("Active action candidates ({}):", new_proposals.len())
        } else {
            format!("New shadow proposals ({}):", new_proposals.len())
        };
        lines.push(heading);
        for prop in new_proposals.iter().take(10) {
            let pr_suffix = prop
                .pr_url
                .as_deref()
                .map(|u| format!(" ({})", sanitize_pr_url(u)))
                .unwrap_or_default();
            lines.push(format!(
                "- [{}] {} ({}){}: {}",
                prop.action.as_str(),
                sanitize_display_text(&prop.identifier),
                sanitize_display_text(&prop.target_id),
                pr_suffix,
                sanitize_display_text(&prop.reason),
            ));
        }
    }
    let footer = match state.config.mode {
        ExpediterMode::Active => {
            "Active mode: allowlisted actions ran with fail-closed dispatch guards. Reply anytime for a status overview or to adjust expediter policy."
        }
        ExpediterMode::Shadow | ExpediterMode::Off => {
            "No mutations were executed (shadow mode). Reply anytime for a status overview or to adjust expediter policy."
        }
    };
    lines.push(footer.to_owned());
    sanitize_display_text(&lines.join("\n"))
}

/// Build the initial seed prompt when creating or auto-rotating the dedicated
/// Paseo `"Order Up Expediter"` thread, including active-mode action outcomes
/// and unfinalized owner Action Briefs awaiting confirmed delivery.
pub fn build_thread_handoff_with_briefs(
    state: &ExpediterState,
    rotation_reason: Option<ThreadRotationReason>,
    new_proposals: &[ExpediterProposal],
    action_records: &[ExpediterActionRecord],
    pending_briefs: &[ActionBriefDigestItem<'_>],
    now_unix: i64,
) -> String {
    let mut lines = vec![
        "You are the **Order Up Expediter** thread — keeps active work moving (status & follow-ups only).".to_owned(),
        "Scope: provide concise status overviews and track in-flight workstreams. Do not start new features or unrelated tasks here; if asked to create new work, direct the owner to start a dedicated workspace thread.".to_owned(),
        "Durable workstream state lives in Order Up SQLite (`settings[\"workstream_expediter\"]`), not in chat memory.".to_owned(),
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
    let active_snapshot: Vec<&TrackedRunDrive> = state.tracked_runs.iter().take(12).collect();
    if !active_snapshot.is_empty() {
        lines.push("Tracked open workstreams:".to_owned());
        for run in active_snapshot {
            let pr_suffix = run
                .pr_url
                .as_deref()
                .map(|u| format!(" · {}", sanitize_pr_url(u)))
                .unwrap_or_default();
            lines.push(format!(
                "- {} [{}] ({} / {}): {}{}",
                run.identifier,
                run.drive_state.as_str(),
                run.target_id,
                run.stage,
                run.reason,
                pr_suffix
            ));
        }
    }
    if !new_proposals.is_empty() || !action_records.is_empty() || !pending_briefs.is_empty() {
        lines.push(String::new());
        lines.push(build_thread_digest_with_briefs(
            state,
            new_proposals,
            action_records,
            pending_briefs,
            now_unix,
        ));
    } else {
        lines.push(
            "Acknowledge this handoff briefly in 1–2 sentences and wait quietly until the owner asks for an overview or the controller posts new updates."
                .to_owned(),
        );
    }
    sanitize_display_text(&lines.join("\n"))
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
            agent_id: None,
            cancel: false,
            updated_unix,
            updated_nanos: None,
            updated_invalid: false,
            pr_url: None,
            tracked_head: None,
            has_pending_question: false,
            pending_question_id: None,
            pending_question_created_nanos: None,
            pending_question_ambiguous: false,
            in_active_land_queue: false,
            has_active_revise_run: false,
            failing_ci_checks: Vec::new(),
            failing_ci_check_times: BTreeMap::new(),
            failing_ci_check_records: Vec::new(),
            ci_failed_since_unix: None,
            ci_observation_invalid: false,
            has_verified_ci_observation: true,
            has_unhandled_owner_changes: false,
            has_owner_changes_requested: false,
            owner_feedback_invalid: false,
            has_verified_owner_feedback: true,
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
            ("needs_you", ThreadDriveState::NeedsOwner),
            ("failed", ThreadDriveState::NeedsOwner),
            ("interrupted", ThreadDriveState::NeedsOwner),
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
            let (got, _) = classify_run_drive_state(&input, false);
            assert_eq!(got, *expected, "stage `{stage}` misclassified");
        }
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
        let needs_you = sample_input("need", "needs_you", now - 600);
        let done = sample_input("done", "merged", now - 10);

        let inputs = vec![
            pr_ci_fail,
            pr_stale,
            pr_corrupt_budget,
            stalled_packaging,
            fresh_coding,
            needs_you,
            done,
        ];
        let plan = evaluate_expediter_sweep(&inputs, &BTreeMap::new(), &cfg, false, now);
        assert_eq!(plan.drive_counts.driving, 2);
        assert_eq!(plan.drive_counts.waiting_external, 2);
        assert_eq!(plan.drive_counts.needs_owner, 2);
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
        let digest = build_thread_digest_with_briefs(&state, &secret_plan.proposals, &[], &[], now);
        let handoff =
            build_thread_handoff_with_briefs(&state, None, &secret_plan.proposals, &[], &[], now);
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
        };
        // Even before calling sanitize_display_fields, digest & handoff strip userinfo.
        let raw_state = ExpediterState {
            tracked_runs: vec![run_with_url.clone()],
            recent_proposals: vec![prop_with_url.clone()],
            ..Default::default()
        };
        let digest = build_thread_digest_with_briefs(
            &raw_state,
            std::slice::from_ref(&prop_with_url),
            &[],
            &[],
            now,
        );
        let handoff = build_thread_handoff_with_briefs(
            &raw_state,
            None,
            std::slice::from_ref(&prop_with_url),
            &[],
            &[],
            now,
        );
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
                },
            ],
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

        // 10. Active mode exposes fresh driveCounts while keeping pendingProposalsCount = 0
        //     (never conflating shadow proposal history with active actions).
        let mut active_state = state.clone();
        active_state.config.mode = ExpediterMode::Active;
        assert_eq!(
            ExpediterSummary::from_state(&active_state, t2 + 10),
            ExpediterSummary {
                mode: ExpediterMode::Active,
                corrupt: false,
                drive_counts: Some(ExpediterSummaryDriveCounts {
                    driving: 0,
                    waiting_external: 0,
                    needs_owner: 0,
                    done: 6,
                    parked: 1,
                }),
                pending_proposals_count: 0,
            }
        );
        assert_eq!(
            ExpediterSummary::from_state(
                &active_state,
                t2 + MIN_EXPEDITER_SUMMARY_FRESHNESS_SECS + 1
            ),
            ExpediterSummary {
                mode: ExpediterMode::Active,
                corrupt: false,
                drive_counts: None,
                pending_proposals_count: 0,
            }
        );
    }

    #[test]
    fn expediter_active_actions_redaction_identity_and_ci_batch_key() {
        let now = 1_800_000_000;
        let k1 = ci_revise_batch_key(
            "https://github.com/acme/demo/pull/7",
            &"a".repeat(40),
            &["clippy".to_owned(), "test".to_owned()],
        );
        let k2 = ci_revise_batch_key(
            "https://github.com/acme/demo/pull/7",
            &"A".repeat(40),
            &["test".to_owned(), "clippy".to_owned(), "test".to_owned()],
        );
        assert_eq!(k1, k2);
        assert_eq!(k1.len(), 64);

        let mut state = ExpediterState {
            config: ExpediterConfig {
                mode: ExpediterMode::Active,
                ..Default::default()
            },
            ..Default::default()
        };
        let act = ExpediterActionRecord {
            fingerprint: "fp-act-1".to_owned(),
            run_id: "run-act-1".to_owned(),
            identifier: "DEMO-7 https://iduser:idpass@example.invalid/x".to_owned(),
            target_id: "demo".to_owned(),
            pr_url: Some("https://alice:secret99@github.com/acme/demo/pull/7".to_owned()),
            action: ExpediterActionKind::NudgeOwnerOrAutoLand,
            outcome: ExpediterActionOutcome::Executed,
            detail: "Enrolled PR via https://bob:opaque_pw@api.example.invalid/hook with ghp_0123456789abcdef0123456789abcdef0123".to_owned(),
            executed_at: now,
        };
        state.record_actions(vec![act.clone()]);
        assert_eq!(state.recent_actions.len(), 1);
        assert_eq!(
            state.recent_actions[0].pr_url.as_deref(),
            Some("https://github.com/acme/demo/pull/7")
        );
        assert!(!state.recent_actions[0].identifier.contains("idpass"));
        assert!(!state.recent_actions[0].detail.contains("opaque_pw"));
        assert!(!state.recent_actions[0].detail.contains("ghp_"));

        // Restoring a legacy ledger strips URL userinfo from every action display field.
        let mut raw_userinfo_state = state.clone();
        raw_userinfo_state.recent_actions[0].detail =
            "Adapter error https://carol:legacy_pw@api.example.invalid/paseo".to_owned();
        let restored = ExpediterState::try_parse_str(
            Some(&serde_json::to_string(&raw_userinfo_state).unwrap()),
            None,
        )
        .unwrap();
        assert!(!restored.recent_actions[0].detail.contains("legacy_pw"));
        assert!(restored.recent_actions[0]
            .detail
            .contains("https://api.example.invalid/paseo"));

        // Digest includes ALL delivered Owner Action Briefs even when >10 non-brief actions exist.
        let mut many_actions = Vec::new();
        for idx in 0..12 {
            many_actions.push(ExpediterActionRecord {
                fingerprint: format!("fp-other-{idx}"),
                run_id: format!("run-other-{idx}"),
                identifier: format!("OTHER-{idx}"),
                target_id: "demo".to_owned(),
                pr_url: None,
                action: ExpediterActionKind::NudgeOrInspect,
                outcome: ExpediterActionOutcome::Deferred,
                detail: format!("Deferred worker {idx}"),
                executed_at: now,
            });
        }
        many_actions.push(ExpediterActionRecord {
            fingerprint: "fp-brief-tail".to_owned(),
            run_id: "run-brief-tail".to_owned(),
            identifier: "BRIEF-TAIL".to_owned(),
            target_id: "demo".to_owned(),
            pr_url: None,
            action: ExpediterActionKind::EmitActionBrief,
            outcome: ExpediterActionOutcome::Executed,
            detail: "Owner action needed: run in `failed` requires owner decision via https://u:pw99@example.invalid/r".to_owned(),
            executed_at: now,
        });
        let digest = build_thread_digest_with_briefs(&state, &[], &many_actions, &[], now);
        assert!(digest.contains("active mode"));
        assert!(digest.contains("Owner Action Briefs (1):"));
        assert!(digest.contains("BRIEF-TAIL"));
        assert!(digest.contains("run in `failed` requires owner decision"));
        assert!(!digest.contains("pw99"));
        assert!(!digest.contains("secret99"));
        assert!(!digest.contains("ghp_"));

        // Unsafe identity or invalid/empty required fields in restored `recent_actions` fail closed.
        let mut bad_state = state.clone();
        bad_state.recent_actions[0].fingerprint =
            "ghp_0123456789abcdef0123456789abcdef0123".to_owned();
        assert!(ExpediterState::try_parse_str(
            Some(&serde_json::to_string(&bad_state).unwrap()),
            None
        )
        .is_err());

        for mutator in [
            Box::new(|a: &mut ExpediterActionRecord| a.identifier = "   ".to_owned())
                as Box<dyn Fn(&mut ExpediterActionRecord)>,
            Box::new(|a: &mut ExpediterActionRecord| a.target_id = String::new()),
            Box::new(|a: &mut ExpediterActionRecord| a.detail = "  ".to_owned()),
            Box::new(|a: &mut ExpediterActionRecord| a.executed_at = 0),
        ] {
            let mut malformed = state.clone();
            mutator(&mut malformed.recent_actions[0]);
            let encoded = serde_json::to_string(&malformed).unwrap();
            assert!(
                ExpediterState::try_parse_str(Some(&encoded), None).is_err(),
                "malformed restored action must fail closed"
            );
        }

        // Strict raw-text AutoReviseLedger parsing rejects duplicate keys (e.g. shadowed budget).
        let dup_ledger = r#"{"entries":{"https://github.com/example/demo/pull/7":{"revisions_queued":2,"revisions_queued":0,"last_queued_at":100,"handled_batch_keys":[]}}}"#;
        assert!(crate::pr_advance::AutoReviseLedger::try_parse_str(Some(dup_ledger)).is_err());

        // Per-check grace filtering evaluates each failing check individually so a
        // newly failed check cannot piggyback on an earlier recovered check's timestamp.
        let mut per_check_input = sample_input("ci-grace", "pr_open", now - 3_600);
        per_check_input.pr_url = Some("https://github.com/acme/demo/pull/7".to_owned());
        per_check_input.tracked_head = Some("a".repeat(40));
        per_check_input.failing_ci_checks = vec!["old-check".to_owned(), "recent-check".to_owned()];
        per_check_input
            .failing_ci_check_times
            .insert("old-check".to_owned(), now - 1_800);
        per_check_input
            .failing_ci_check_times
            .insert("recent-check".to_owned(), now - 60);
        per_check_input.ci_failed_since_unix = Some(now - 1_800);
        let cfg = ExpediterConfig {
            mode: ExpediterMode::Active,
            pr_ci_grace_secs: 600,
            ..Default::default()
        };
        assert_eq!(
            grace_elapsed_failing_check_records(&per_check_input, &cfg, now)
                .into_iter()
                .map(|r| r.display_name)
                .collect::<Vec<_>>(),
            vec!["old-check".to_owned()]
        );

        // Unambiguous length-prefixed framing prevents comma collisions in `ci_revise_batch_key`.
        assert_ne!(
            ci_revise_batch_key(
                "https://github.com/acme/demo/pull/7",
                &"a".repeat(40),
                &["build,test".to_owned()],
            ),
            ci_revise_batch_key(
                "https://github.com/acme/demo/pull/7",
                &"a".repeat(40),
                &["build".to_owned(), "test".to_owned()],
            ),
        );

        // Lossless check identity distinguishes distinct secret-bearing names that
        // redact identically and preserves identity for >150-char names.
        assert_ne!(
            ci_check_identity("ci ghp_0123456789abcdef0123456789abcdef0001"),
            ci_check_identity("ci ghp_0123456789abcdef0123456789abcdef0002"),
        );
        let long_a = format!("{}_alpha", "x".repeat(170));
        let long_b = format!("{}_beta", "x".repeat(170));
        assert_ne!(ci_check_identity(&long_a), ci_check_identity(&long_b));
        // Distinct whitespace-padded GitHub check names must never share a hash.
        assert_ne!(ci_check_identity("build"), ci_check_identity("build "));
        assert_ne!(ci_check_identity("build"), ci_check_identity(" build"));

        // ActionBriefDigestItem renders read-only owner briefs cleanly without
        // exposing a publicly constructible Executed brief record.
        let brief_view = ActionBriefDigestItem {
            identifier: "PEND-1",
            target_id: "demo",
            pr_url: None,
            detail: "Owner action needed: run in `failed` requires owner decision",
        };
        let brief_digest = build_thread_digest_with_briefs(
            &state,
            &[],
            &[],
            std::slice::from_ref(&brief_view),
            now,
        );
        assert!(brief_digest.contains("Owner Action Briefs (1):"));
        assert!(brief_digest.contains("PEND-1"));
    }

    #[test]
    fn cooldown_storage_preserves_unexpired_fingerprints_and_defers_when_full() {
        let base = 1_750_000_000i64;
        let cfg = ExpediterConfig {
            mode: ExpediterMode::Active,
            max_proposals_per_pass: 100,
            proposal_cooldown_secs: 3_600,
            ..Default::default()
        };
        let inputs: Vec<RunDriveInput> = (0..600)
            .map(|i| sample_input(&format!("run-{i:04}"), "coding", base - 3_600))
            .collect();
        let mut state = ExpediterState {
            config: cfg.clone(),
            ..Default::default()
        };
        let mut dispatched_within_cooldown = std::collections::BTreeSet::new();

        // 7 five-minute sweeps (30m total < 1h cooldown):
        // Sweeps 0..=4 dispatch 100 each (filling the 500-entry cooldown table);
        // Sweeps 5 and 6 MUST defer (0 accepted) rather than evicting unexpired
        // fingerprints and repeating any of the first 100 runs.
        for sweep_idx in 0..7i64 {
            let now = base + sweep_idx * 300;
            let plan = evaluate_expediter_sweep(&inputs, &state.cooldowns, &cfg, false, now);
            let accepted = state.apply_sweep(&plan, now);
            if sweep_idx < 5 {
                assert_eq!(
                    accepted.len(),
                    100,
                    "sweep {sweep_idx} should fill 100 slots"
                );
            } else {
                assert_eq!(
                    accepted.len(),
                    0,
                    "sweep {sweep_idx} must defer once unexpired cooldown capacity ({MAX_COOLDOWN_ENTRIES}) is full"
                );
            }
            for prop in accepted {
                assert!(
                    dispatched_within_cooldown.insert(prop.fingerprint.clone()),
                    "unexpired fingerprint {} must never be re-dispatched within cooldown",
                    prop.fingerprint
                );
            }
            assert!(state.cooldowns.len() <= MAX_COOLDOWN_ENTRIES);
        }
        assert_eq!(dispatched_within_cooldown.len(), MAX_COOLDOWN_ENTRIES);

        // Once the first 100 fingerprints expire at base + 3600, expired entries
        // are pruned and the next sweep smoothly dispatches 100 runs without
        // evicting any still-unexpired entries from sweeps 1..=4.
        let after_first_expiry = base + 3_600;
        let plan_after =
            evaluate_expediter_sweep(&inputs, &state.cooldowns, &cfg, false, after_first_expiry);
        let accepted_after = state.apply_sweep(&plan_after, after_first_expiry);
        assert_eq!(accepted_after.len(), 100);
        assert_eq!(state.cooldowns.len(), MAX_COOLDOWN_ENTRIES);
    }

    #[test]
    fn auto_merge_routed_setting_key_canonicalizes_sha_casing() {
        let upper = "ABCDEF0123456789ABCDEF0123456789ABCDEF01";
        let lower = "abcdef0123456789abcdef0123456789abcdef01";
        assert_eq!(
            auto_merge_routed_setting_key(" run-MixCase ", &format!(" {upper} ")),
            format!("auto-merge-routed:run-MixCase:{lower}")
        );
        assert_eq!(
            auto_merge_routed_setting_key("run-MixCase", upper),
            auto_merge_routed_setting_key("run-MixCase", lower)
        );
    }

    #[test]
    fn grace_elapsed_failing_check_records_preserves_subsecond_precision() {
        let t_fail = crate::parse_strict_rfc3339_utc("2026-12-30T12:00:00.900Z").unwrap();
        let t_early = crate::parse_strict_rfc3339_utc("2026-12-30T12:05:00.100Z").unwrap();
        let t_exact = crate::parse_strict_rfc3339_utc("2026-12-30T12:05:00.900Z").unwrap();
        let mut input = sample_input("run-frac-grace", "pr_open", t_fail.unix_timestamp());
        input.failing_ci_checks = vec!["cargo test".to_owned()];
        input.failing_ci_check_records = vec![ObservedFailingCiCheck {
            display_name: "cargo test".to_owned(),
            identity_hash: Some(ci_check_identity("cargo test")),
            failed_since_unix: Some(t_fail.unix_timestamp()),
            failed_since_nanos: Some(t_fail.unix_timestamp_nanos()),
        }];
        let cfg = ExpediterConfig {
            pr_ci_grace_secs: 300,
            ..Default::default()
        };
        assert!(
            grace_elapsed_failing_check_records_at_nanos(
                &input,
                &cfg,
                t_early.unix_timestamp_nanos()
            )
            .is_empty(),
            "299.2s elapsed must NOT satisfy 300s grace period"
        );
        assert_eq!(
            grace_elapsed_failing_check_records_at_nanos(
                &input,
                &cfg,
                t_exact.unix_timestamp_nanos()
            )
            .len(),
            1,
            "300.0s elapsed must satisfy 300s grace period"
        );

        // Stall and stale-review proposals also preserve full subsecond precision.
        let t_upd = crate::parse_strict_rfc3339_utc("2026-12-30T12:00:00.900Z").unwrap();
        let t_stall_early = crate::parse_strict_rfc3339_utc("2026-12-30T12:30:00.100Z").unwrap();
        let t_stall_exact = crate::parse_strict_rfc3339_utc("2026-12-30T12:30:00.900Z").unwrap();
        let mut stall_in = sample_input("run-stall-frac", "coding", t_upd.unix_timestamp());
        stall_in.updated_nanos = Some(t_upd.unix_timestamp_nanos());
        let stall_cfg = ExpediterConfig {
            stall_threshold_secs: 1800,
            pr_review_stale_secs: 14_400,
            ..Default::default()
        };
        assert!(
            evaluate_expediter_sweep_at_nanos(
                std::slice::from_ref(&stall_in),
                &BTreeMap::new(),
                &stall_cfg,
                false,
                t_stall_early.unix_timestamp_nanos(),
            )
            .proposals
            .is_empty(),
            "1799.2s must NOT trigger 1800s stall proposal"
        );
        assert_eq!(
            evaluate_expediter_sweep_at_nanos(
                std::slice::from_ref(&stall_in),
                &BTreeMap::new(),
                &stall_cfg,
                false,
                t_stall_exact.unix_timestamp_nanos(),
            )
            .proposals
            .len(),
            1,
            "1800.0s must trigger 1800s stall proposal"
        );

        let t_stale_early = crate::parse_strict_rfc3339_utc("2026-12-30T16:00:00.100Z").unwrap();
        let t_stale_exact = crate::parse_strict_rfc3339_utc("2026-12-30T16:00:00.900Z").unwrap();
        let mut stale_in = sample_input("run-stale-frac", "pr_open", t_upd.unix_timestamp());
        stale_in.updated_nanos = Some(t_upd.unix_timestamp_nanos());
        stale_in.pr_url = Some("https://github.com/example/demo/pull/42".to_owned());
        stale_in.tracked_head = Some("a".repeat(40));
        assert!(
            evaluate_expediter_sweep_at_nanos(
                std::slice::from_ref(&stale_in),
                &BTreeMap::new(),
                &stall_cfg,
                false,
                t_stale_early.unix_timestamp_nanos(),
            )
            .proposals
            .is_empty(),
            "14399.2s must NOT trigger 14400s stale-review proposal"
        );
        assert_eq!(
            evaluate_expediter_sweep_at_nanos(
                std::slice::from_ref(&stale_in),
                &BTreeMap::new(),
                &stall_cfg,
                false,
                t_stale_exact.unix_timestamp_nanos(),
            )
            .proposals
            .len(),
            1,
            "14400.0s must trigger 14400s stale-review proposal"
        );

        let t_brief_early = crate::parse_strict_rfc3339_utc("2026-12-30T12:05:00.100Z").unwrap();
        let t_brief_exact = crate::parse_strict_rfc3339_utc("2026-12-30T12:05:00.900Z").unwrap();
        let mut brief_in = sample_input("run-brief-frac", "needs_you", t_upd.unix_timestamp());
        brief_in.updated_nanos = Some(t_upd.unix_timestamp_nanos());
        let brief_cfg = ExpediterConfig {
            needs_owner_brief_secs: 300,
            ..Default::default()
        };
        assert!(
            evaluate_expediter_sweep_at_nanos(
                std::slice::from_ref(&brief_in),
                &BTreeMap::new(),
                &brief_cfg,
                false,
                t_brief_early.unix_timestamp_nanos(),
            )
            .proposals
            .is_empty(),
            "299.2s must NOT trigger 300s EmitActionBrief proposal"
        );
        let brief_plan = evaluate_expediter_sweep_at_nanos(
            std::slice::from_ref(&brief_in),
            &BTreeMap::new(),
            &brief_cfg,
            false,
            t_brief_exact.unix_timestamp_nanos(),
        );
        assert_eq!(
            brief_plan.proposals.len(),
            1,
            "300.0s must trigger 300s EmitActionBrief proposal"
        );
        assert_eq!(
            brief_plan.proposals[0].action,
            ExpediterActionKind::EmitActionBrief
        );

        // Pending worker question with old `runs.updated` MUST age from the later
        // of `runs.updated` and `pending_question_created_nanos`, and defer when
        // question metadata is ambiguous or `runs.updated` is invalid.
        let t_old_upd = crate::parse_strict_rfc3339_utc("2026-12-30T11:40:00.000Z").unwrap();
        let mut q_brief = sample_input("run-q-frac", "coding", t_old_upd.unix_timestamp());
        q_brief.updated_nanos = Some(t_old_upd.unix_timestamp_nanos());
        q_brief.has_pending_question = true;
        q_brief.pending_question_id = Some("q-1".to_owned());
        q_brief.pending_question_created_nanos = Some(t_upd.unix_timestamp_nanos());
        assert!(
            evaluate_expediter_sweep_at_nanos(
                std::slice::from_ref(&q_brief),
                &BTreeMap::new(),
                &brief_cfg,
                false,
                t_brief_early.unix_timestamp_nanos(),
            )
            .proposals
            .is_empty(),
            "fresh pending question with old runs.updated must NOT pass before question age reaches 300s"
        );
        let q_exact_plan = evaluate_expediter_sweep_at_nanos(
            std::slice::from_ref(&q_brief),
            &BTreeMap::new(),
            &brief_cfg,
            false,
            t_brief_exact.unix_timestamp_nanos(),
        );
        assert_eq!(q_exact_plan.proposals.len(), 1);
        assert_eq!(
            q_exact_plan.proposals[0].action,
            ExpediterActionKind::EmitActionBrief
        );
        let mut q_ambig = q_brief.clone();
        q_ambig.pending_question_ambiguous = true;
        assert!(evaluate_expediter_sweep_at_nanos(
            std::slice::from_ref(&q_ambig),
            &BTreeMap::new(),
            &brief_cfg,
            false,
            t_brief_exact.unix_timestamp_nanos(),
        )
        .proposals
        .is_empty());
        let mut invalid_upd = brief_in;
        invalid_upd.updated_invalid = true;
        assert!(evaluate_expediter_sweep_at_nanos(
            std::slice::from_ref(&invalid_upd),
            &BTreeMap::new(),
            &brief_cfg,
            false,
            t_brief_exact.unix_timestamp_nanos(),
        )
        .proposals
        .is_empty());
    }
}
