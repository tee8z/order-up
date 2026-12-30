//! Provider onboarding coordinator, cheap connection status + Paseo usage
//! projection, and explicit targeted coding verification.
//!
//! Design invariants:
//! - Reading status or connections (`build_provider_connections`) NEVER triggers
//!   model inference.
//! - Live coding verification runs ONLY through [`verify_provider_coding`] when
//!   explicitly invoked, using `CommandRunner` (`Live` in production, fake in
//!   tests), and preserves saved credentials on probe failure.
//! - Onboarding sessions are strictly bound to their initiating operator, bounded
//!   in lifetime, single-use, and never persist secrets or raw authorize URLs.
//! - Remote / Ghost Kitchen hosts return `ProviderHostMode::GhostKitchenRemote`
//!   and never attempt to invoke local `order-up-cook-*` binaries remotely.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use order_up_adapters::command::{CommandRunner, CommandSpec};
use order_up_adapters::maple_oauth::DEFAULT_MAPLE_BIN;
use order_up_adapters::paseo::ProviderInfo;
use order_up_adapters::paseo_usage::PaseoUsageObservation;
use order_up_core::format_utc_seconds;
use order_up_core::provider_onboarding::{
    default_replacement_behavior_for, derive_next_action, validate_ascii_api_key,
    AccountUsageReport, AuthMechanismKind, AuthState, ConnectionUse, CredentialOwner,
    DisconnectEffect, EnrollmentState, InstallState, OnboardingSession, OnboardingTransitionError,
    PersistedOnboardingSession, ProviderConnectionSnapshot, ProviderDashboardRevocation,
    ProviderDisconnectOutcome, ProviderHostMode, ProviderInstanceId, ReplacementBehavior, Starting,
    UpstreamRevocationMode, UsageState, VerificationFailure, VerificationFailureCategory,
    VerificationState, DEFAULT_ONBOARDING_TTL_SECS,
};
use order_up_core::OrderUpError;
use order_up_db::{
    CreateOnboardingSessionOutcome, DisconnectBlocked, DisconnectCommitted, DisconnectDbOutcome,
    OnboardingSessionLookup, OrderUpWriteDb, StoredProviderConnection,
};
use serde::{Deserialize, Serialize};
use time::format_description::well_known::Rfc3339;
use time::OffsetDateTime;
use uuid::Uuid;

use crate::config::{AgentPolicy, AgentPreferences, AgentRole};

const PROBE_PROMPT: &str = "Reply with exactly the word OK and nothing else.";
const SANDBOX_PROBE_DIR: &str = "/tmp";
const PROBE_TIMEOUT: Duration = Duration::from_secs(180);

/// Age threshold after which a persisted `VerificationState::Running` connection
/// with no unexpired `verifying` onboarding session is treated as orphaned
/// (for example after an abrupt process crash) and recovered to `Failed`.
pub(crate) const STALE_RUNNING_VERIFICATION_SECS: i64 = PROBE_TIMEOUT.as_secs() as i64 + 30;

/// Request body for `POST /api/v1/providers/{id}/verify`.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct VerifyProviderRequest {
    #[serde(default)]
    pub model: Option<String>,
}

/// Request body for `POST /api/v1/providers/{id}/disconnect`.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DisconnectProviderRequest {
    /// Credential purposes being disconnected (defaults to the provider owner's uses).
    #[serde(default)]
    pub uses: Vec<ConnectionUse>,
    /// Explicitly allow disconnecting an autonomous coding provider even when
    /// active runs are executing.
    #[serde(default)]
    pub force: bool,
}

/// Request body for `POST /api/v1/providers/onboarding/start`.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StartOnboardingRequest {
    pub provider_id: String,
    pub uses: Vec<ConnectionUse>,
    pub mechanism: AuthMechanismKind,
    #[serde(default)]
    pub ttl_secs: Option<i64>,
}

/// Request body for `POST /api/v1/providers/onboarding/{session_id}/submit`.
///
/// Any supplied `api_key` is validated in-memory without ever being persisted
/// to SQLite, logs, or returned in responses.
#[derive(Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SubmitOnboardingRequest {
    /// Optional API key validated via locale-independent ASCII validation.
    #[serde(default)]
    pub api_key: Option<String>,
    /// Optional account display label observed after sign-in.
    #[serde(default)]
    pub account_label: Option<String>,
    /// When `true`, runs an explicit coding verification probe immediately after
    /// saving/confirming authentication. Usage-only flows leave this `false`.
    #[serde(default)]
    pub verify_coding: bool,
    /// When `true`, retries verification on a `credential_saved_failed_verify`
    /// session without re-submitting credentials.
    #[serde(default)]
    pub retry_verification: bool,
    /// When `true` and an existing verified connection is present for a provider
    /// that supports staged replacement, verifies the candidate before replacing
    /// the active connection state and retains the prior working connection if
    /// replacement verification fails.
    #[serde(default)]
    pub stage_replacement: bool,
    /// Optional model override for targeted verification.
    #[serde(default)]
    pub model: Option<String>,
}

impl std::fmt::Debug for SubmitOnboardingRequest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SubmitOnboardingRequest")
            .field("api_key", &self.api_key.as_ref().map(|_| "[REDACTED]"))
            .field("account_label", &self.account_label)
            .field("verify_coding", &self.verify_coding)
            .field("retry_verification", &self.retry_verification)
            .field("stage_replacement", &self.stage_replacement)
            .field("model", &self.model)
            .finish()
    }
}

/// Response payload for `GET /api/v1/providers/connections`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProviderConnectionsSnapshot {
    pub observed_at: String,
    pub host_mode: ProviderHostMode,
    pub usage_stale: bool,
    /// Whether this server has an authorized in-band credential writer configured
    /// (independent of `replacement_behavior`). When `false`, CLI and UI flows
    /// direct operators to the supported local workflow before collecting secrets.
    #[serde(default)]
    pub credential_writer_available: bool,
    pub connections: Vec<ProviderConnectionSnapshot>,
    pub usage_reports: Vec<AccountUsageReport>,
}

/// Linear proof token issued by [`CredentialStager::stage_and_verify`] after a
/// candidate credential passes isolated pre-activation verification.
///
/// Intentionally neither `Clone` nor `Copy`: every verified candidate must be
/// consumed exactly once by either [`CredentialStager::promote`] or
/// [`CredentialStager::discard`].
#[cfg_attr(not(test), allow(dead_code))]
pub(crate) struct VerifiedStagedCandidate {
    staged_id: String,
    verified_at: String,
    model: Option<String>,
}

#[cfg_attr(not(test), allow(dead_code))]
impl VerifiedStagedCandidate {
    pub(crate) fn new(staged_id: String, verified_at: String, model: Option<String>) -> Self {
        Self {
            staged_id,
            verified_at,
            model,
        }
    }

    pub(crate) fn verified_at(&self) -> &str {
        &self.verified_at
    }

    pub(crate) fn model(&self) -> Option<&str> {
        self.model.as_deref()
    }

    pub(crate) fn into_staged_id(self) -> String {
        self.staged_id
    }
}

/// Linear proof token issued by [`CredentialStager::promote`] after a verified
/// candidate has been activated in the credential store.
///
/// Intentionally neither `Clone` nor `Copy`: every promoted candidate must be
/// consumed exactly once by either [`CredentialStager::commit_promotion`] (after
/// DB activation succeeds) or [`CredentialStager::rollback_promotion`] (if DB
/// activation loses to concurrent expiry or disconnect).
#[cfg_attr(not(test), allow(dead_code))]
pub(crate) struct PromotedStagedCandidate {
    staged_id: String,
}

#[cfg_attr(not(test), allow(dead_code))]
impl PromotedStagedCandidate {
    pub(crate) fn new(staged_id: String) -> Self {
        Self { staged_id }
    }

    pub(crate) fn staged_id(&self) -> &str {
        &self.staged_id
    }

    pub(crate) fn into_staged_id(self) -> String {
        self.staged_id
    }
}

/// Error returned by [`CredentialStager::rollback_promotion`] that preserves
/// ownership of the unrolled [`PromotedStagedCandidate`] proof so callers can
/// retry rollback safely instead of discarding recovery ownership on broker
/// failure.
pub(crate) struct RollbackPromotionError {
    pub(crate) promoted: PromotedStagedCandidate,
    pub(crate) error: OrderUpError,
}

/// Outcome of probing a staged candidate credential inside an isolated context.
#[cfg_attr(not(test), allow(dead_code))]
pub(crate) enum StagedCandidateOutcome {
    Passed(VerifiedStagedCandidate),
    Failed(VerificationFailure),
}

/// Injectable capability boundary for isolated pre-activation credential staging.
///
/// Production hosts without an isolated credential broker use
/// [`NoopCredentialStager`], which fails closed instead of falsely probing an
/// existing credential.
#[async_trait]
pub(crate) trait CredentialStager: Send + Sync {
    fn replacement_behavior(
        &self,
        provider_id: &ProviderInstanceId,
        mechanism: AuthMechanismKind,
    ) -> ReplacementBehavior;

    async fn stage_and_verify(
        &self,
        provider_id: &ProviderInstanceId,
        candidate_secret: &str,
        model: Option<&str>,
    ) -> Result<StagedCandidateOutcome, OrderUpError>;

    /// Consumes a verified candidate proof and atomically promotes it into the
    /// active credential store while retaining rollback material until the
    /// returned [`PromotedStagedCandidate`] is either committed or rolled back.
    /// On error the broker cleans up any unpromoted staged artifact and leaves
    /// the prior active credential untouched.
    async fn promote(
        &self,
        candidate: VerifiedStagedCandidate,
    ) -> Result<PromotedStagedCandidate, OrderUpError>;

    /// Consumes a promoted candidate proof after durable DB activation succeeds,
    /// releasing any retained rollback backup.
    async fn commit_promotion(&self, promoted: PromotedStagedCandidate);

    /// Consumes a promoted candidate proof and restores the prior active
    /// credential if durable DB activation fails after promotion.
    ///
    /// On failure, returns the unrolled [`PromotedStagedCandidate`] proof inside
    /// [`RollbackPromotionError`] so callers preserve recoverable rollback
    /// ownership for subsequent retries.
    async fn rollback_promotion(
        &self,
        promoted: PromotedStagedCandidate,
    ) -> Result<(), RollbackPromotionError>;

    /// Consumes and deletes an unpromoted verified candidate when activation is
    /// aborted before promotion.
    async fn discard(&self, candidate: VerifiedStagedCandidate);

    /// Installs a validated candidate secret directly into the active credential
    /// store for ordinary in-place API-key / setup-token onboarding or rotation.
    /// Hosts without an authorized credential writer fail closed (`Conflict`)
    /// rather than leaving the old credential on disk and probing it.
    async fn install_in_place(
        &self,
        provider_id: &ProviderInstanceId,
        candidate_secret: &str,
    ) -> Result<(), OrderUpError>;
}

/// Default production stager when no isolated host credential broker is wired.
pub(crate) struct NoopCredentialStager;

#[async_trait]
impl CredentialStager for NoopCredentialStager {
    fn replacement_behavior(
        &self,
        provider_id: &ProviderInstanceId,
        mechanism: AuthMechanismKind,
    ) -> ReplacementBehavior {
        default_replacement_behavior_for(provider_id.credential_owner(), mechanism)
    }

    async fn stage_and_verify(
        &self,
        provider_id: &ProviderInstanceId,
        _candidate_secret: &str,
        _model: Option<&str>,
    ) -> Result<StagedCandidateOutcome, OrderUpError> {
        Err(OrderUpError::Conflict(format!(
            "Isolated pre-activation credential staging is not configured for '{}' on this host; refusing to verify against existing credentials.",
            provider_id.canonical_id()
        )))
    }

    async fn promote(
        &self,
        _candidate: VerifiedStagedCandidate,
    ) -> Result<PromotedStagedCandidate, OrderUpError> {
        Err(OrderUpError::Conflict(
            "Isolated credential staging broker is not configured on this host.".to_owned(),
        ))
    }

    async fn commit_promotion(&self, _promoted: PromotedStagedCandidate) {}

    async fn rollback_promotion(
        &self,
        promoted: PromotedStagedCandidate,
    ) -> Result<(), RollbackPromotionError> {
        Err(RollbackPromotionError {
            promoted,
            error: OrderUpError::Conflict(
                "Isolated credential staging broker is not configured on this host.".to_owned(),
            ),
        })
    }

    async fn discard(&self, _candidate: VerifiedStagedCandidate) {}

    async fn install_in_place(
        &self,
        provider_id: &ProviderInstanceId,
        _candidate_secret: &str,
    ) -> Result<(), OrderUpError> {
        Err(OrderUpError::Conflict(format!(
            "No authorized credential writer is configured for '{}' on this host; install or rotate credentials via the host login helper instead of submitting raw keys through this endpoint.",
            provider_id.canonical_id()
        )))
    }
}

fn default_mechanism_for(provider_id: &ProviderInstanceId) -> AuthMechanismKind {
    match (
        provider_id.credential_owner(),
        provider_id.base_slug().as_str(),
    ) {
        (CredentialOwner::IsolatedCook, "claude") => AuthMechanismKind::SetupToken,
        (CredentialOwner::IsolatedCook, "codex") => AuthMechanismKind::DeviceCode,
        (CredentialOwner::IsolatedCook, "antigravity") => AuthMechanismKind::AuthorizeCodePaste,
        (CredentialOwner::IsolatedCook, _) => AuthMechanismKind::ApiKey,
        (CredentialOwner::Operator, "codex") => AuthMechanismKind::DeviceCode,
        (CredentialOwner::Operator, "maple" | "antigravity") => AuthMechanismKind::BrowserCallback,
        (CredentialOwner::Operator, "openrouter" | "gemini") => AuthMechanismKind::ApiKey,
        (CredentialOwner::Operator, _) => AuthMechanismKind::BrowserCallback,
        (CredentialOwner::HostedRunner, _) => AuthMechanismKind::DeviceCode,
    }
}

fn stored_connection_matches_hint(conn: &StoredProviderConnection, hint: &str) -> bool {
    conn.provider_id.canonical_id() == hint
        || (conn.owner == CredentialOwner::Operator
            && conn.provider_id.base_slug().as_str() == hint)
}

/// Extracts the normalized usage report attached to an observation when it
/// carries a `Fresh`, `Stale`, or cached `RateLimited` reading.
fn observation_report(obs: &PaseoUsageObservation) -> Option<&AccountUsageReport> {
    match &obs.state {
        UsageState::Fresh(r) => Some(r),
        UsageState::Stale { report, .. } => Some(report),
        UsageState::RateLimited {
            cached: Some(report),
            ..
        } => Some(report),
        _ => None,
    }
}

fn parse_strictly_after(ts_raw: &str, changed_unix: i64) -> bool {
    if ts_raw.is_empty()
        || ts_raw.len() > 64
        || !ts_raw.is_ascii()
        || ts_raw
            .bytes()
            .any(|b| b.is_ascii_control() || b.is_ascii_whitespace())
        || !matches!(ts_raw.as_bytes().get(10), Some(b'T' | b't'))
    {
        return false;
    }
    OffsetDateTime::parse(ts_raw, &Rfc3339)
        .map(|ts| ts.unix_timestamp() > changed_unix)
        .unwrap_or(false)
}

/// Returns `true` ONLY when `obs` is proven to have occurred strictly after
/// the connection's account-change second `change_updated_at`:
///
/// - For observations carrying a usage balance/window report (`Fresh`, `Stale`,
///   or cached `RateLimited`), preserves strict balance isolation: suppresses
///   the entire marker second (e.g. `12:00:00.200Z` vs `12:00:00Z`), requires
///   every present reading timestamp (`observed_at` and `successful_at`) to be
///   strictly after the switch, and fails closed for cached `Stale` / cached
///   `RateLimited` readings whose own age cannot be established independently
///   of an outer refresh `fetched_at`.
/// - For balance-free error observations (`NeedsAuthorization`,
///   `InsufficientScope`, and uncached `RateLimited { cached: None, .. }`),
///   allows the observation once its outer `fetched_at` proves it was fetched
///   strictly after the account-change second so operators receive fresh
///   recovery guidance without exposing any prior account balances.
fn observation_is_post_change(obs: &PaseoUsageObservation, change_updated_at: &str) -> bool {
    if obs.reading_timestamp_invalid {
        return false;
    }
    let Ok(changed_ts) = OffsetDateTime::parse(change_updated_at, &Rfc3339) else {
        return false;
    };
    let changed_unix = changed_ts.unix_timestamp();

    let (report, is_cached_reading) = match &obs.state {
        UsageState::Fresh(r) => (r.as_ref(), false),
        UsageState::Stale { report, .. } => (report.as_ref(), true),
        UsageState::RateLimited {
            cached: Some(report),
            ..
        } => (report.as_ref(), true),
        UsageState::NeedsAuthorization { .. }
        | UsageState::InsufficientScope { .. }
        | UsageState::RateLimited { cached: None, .. } => {
            return obs
                .fetched_at
                .as_deref()
                .is_some_and(|raw| parse_strictly_after(raw, changed_unix));
        }
        UsageState::Unavailable { .. } | UsageState::Unsupported { .. } => return false,
    };

    if let Some(obs_raw) = report.observed_at.as_deref() {
        if !parse_strictly_after(obs_raw, changed_unix) {
            return false;
        }
    }
    if let Some(succ_raw) = report.successful_at.as_deref() {
        if !parse_strictly_after(succ_raw, changed_unix) {
            return false;
        }
    }
    if let Some(cached_raw) = obs.cached_fetched_at.as_deref() {
        if !parse_strictly_after(cached_raw, changed_unix) {
            return false;
        }
    }

    if report.observed_at.is_some()
        || report.successful_at.is_some()
        || obs.cached_fetched_at.is_some()
    {
        return true;
    }

    // For cached Stale/RateLimited reports, never trust outer `fetched_at` alone
    // because a post-switch outage/rate-limit envelope may not carry the cached
    // reading's age.
    if is_cached_reading {
        return false;
    }

    report
        .fetched_at
        .as_deref()
        .is_some_and(|raw| parse_strictly_after(raw, changed_unix))
}

fn is_account_changed_marker(usage: &UsageState) -> bool {
    matches!(
        usage,
        UsageState::Unavailable { reason } if reason.starts_with("Account changed")
    )
}

/// Deduplicates host usage reports only when verified provider identity proves
/// two reports refer to the same billing account, excluding observations for
/// explicitly disconnected providers and suppressing pre-change observations
/// after an account switch while preserving post-change readings (including
/// stale or rate-limited cached reports fetched after the switch).
pub(crate) fn deduplicate_usage_reports(
    observations: &[PaseoUsageObservation],
    stored_connections: &[StoredProviderConnection],
    stale: bool,
) -> Vec<AccountUsageReport> {
    let mut reports: Vec<AccountUsageReport> = Vec::new();
    for obs in observations {
        if let Some(hint) = obs.provider_hint.as_deref() {
            let suppressed = stored_connections.iter().any(|conn| {
                if !stored_connection_matches_hint(conn, hint) {
                    return false;
                }
                if matches!(conn.auth, AuthState::Missing) {
                    return true;
                }
                if is_account_changed_marker(&conn.usage) {
                    return !observation_is_post_change(obs, &conn.updated_at);
                }
                false
            });
            if suppressed {
                continue;
            }
        }
        let Some(mut report) = observation_report(obs).cloned() else {
            continue;
        };
        if stale {
            report.is_stale = true;
        }
        if reports
            .iter()
            .any(|existing| existing.shares_billing_account_with(&report))
        {
            continue;
        }
        reports.push(report);
    }
    reports
}

fn friendly_provider_name(slug: &str, live_label: Option<&str>) -> String {
    if let Some(raw) = live_label.map(str::trim).filter(|s| !s.is_empty()) {
        for prefix in ["Kitchen ", "kitchen ", "Order Up ", "order-up "] {
            if let Some(stripped) = raw.strip_prefix(prefix) {
                let s = stripped.trim();
                if !s.is_empty() {
                    return s.to_owned();
                }
            }
        }
        return raw.to_owned();
    }
    match slug {
        "antigravity" => "Antigravity".to_owned(),
        "claude" => "Claude".to_owned(),
        "codex" => "Codex".to_owned(),
        "gemini" => "Gemini".to_owned(),
        "maple" => "Maple".to_owned(),
        "opencode" => "OpenCode".to_owned(),
        "openrouter" => "OpenRouter".to_owned(),
        "grok" => "Grok".to_owned(),
        "copilot" => "GitHub Copilot".to_owned(),
        other => other.to_owned(),
    }
}

fn apply_stale_to_usage_state(state: UsageState, stale: bool) -> UsageState {
    if !stale {
        return state;
    }
    match state {
        UsageState::Fresh(mut report) => {
            report.is_stale = true;
            UsageState::Stale {
                report,
                reason: "Paseo usage refresh temporarily unavailable; showing last known reading."
                    .to_owned(),
            }
        }
        other => other,
    }
}

fn match_usage_for_provider(
    provider_id: &ProviderInstanceId,
    observations: &[PaseoUsageObservation],
    usage_stale: bool,
    stored: Option<&StoredProviderConnection>,
) -> UsageState {
    let stored_auth = stored.map(|s| &s.auth);
    let stored_usage = stored.map(|s| &s.usage);

    // Explicit disconnect suppresses stale host usage observations until the
    // operator reconnects.
    if matches!(stored_auth, Some(AuthState::Missing)) {
        return stored_usage.cloned().unwrap_or_else(|| {
            if provider_id.credential_owner() == CredentialOwner::IsolatedCook {
                UsageState::Unsupported { reason: None }
            } else {
                UsageState::NeedsAuthorization {
                    reason: "Disconnected; reconnect to resume usage reporting.".to_owned(),
                }
            }
        });
    }

    let base = provider_id.base_slug().as_str();
    let canonical = provider_id.canonical_id();

    let account_changed_marker = stored.and_then(|s| match &s.usage {
        UsageState::Unavailable { reason } if reason.starts_with("Account changed") => {
            Some((s.updated_at.as_str(), reason.as_str()))
        }
        _ => None,
    });

    // Apply the account-change boundary during candidate selection so an earlier
    // pre-switch cached entry for the same provider cannot mask a subsequent
    // eligible post-change observation, keeping per-provider and aggregate views aligned.
    let eligible = |obs: &PaseoUsageObservation| -> bool {
        account_changed_marker
            .is_none_or(|(changed_at, _)| observation_is_post_change(obs, changed_at))
    };

    // First prefer an exact canonical provider match (e.g. a dedicated cook or
    // hosted work-account meter), then match operator interactive meters only
    // for operator-owned connections so an interactive subscription never masks
    // an isolated cook API key's separate billing relationship.
    let matched = observations
        .iter()
        .find(|obs| obs.provider_hint.as_deref() == Some(canonical.as_str()) && eligible(obs))
        .or_else(|| {
            if provider_id.credential_owner() == CredentialOwner::Operator {
                observations
                    .iter()
                    .find(|obs| obs.provider_hint.as_deref() == Some(base) && eligible(obs))
            } else {
                None
            }
        });

    if let Some((_, reason)) = account_changed_marker {
        if let Some(obs) = matched {
            return apply_stale_to_usage_state(obs.state.clone(), usage_stale);
        }
        return UsageState::Unavailable {
            reason: reason.to_owned(),
        };
    }

    if let Some(obs) = matched {
        return apply_stale_to_usage_state(obs.state.clone(), usage_stale);
    }

    if let Some(prev) = stored_usage {
        return match prev {
            UsageState::Fresh(report) if usage_stale => {
                let mut stale_report = report.clone();
                stale_report.is_stale = true;
                UsageState::Stale {
                    report: stale_report,
                    reason: "Usage source temporarily unreachable; retaining last reading."
                        .to_owned(),
                }
            }
            other => other.clone(),
        };
    }

    match provider_id.credential_owner() {
        CredentialOwner::IsolatedCook => UsageState::Unsupported {
            reason: Some(
                "Isolated cook credential does not expose a separate billing meter; billing relationship unknown."
                    .to_owned(),
            ),
        },
        CredentialOwner::Operator => {
            if operator_supports_paseo_usage(base) {
                UsageState::NeedsAuthorization {
                    reason: "Sign in to connect usage reporting for this provider.".to_owned(),
                }
            } else {
                UsageState::Unsupported { reason: None }
            }
        }
        CredentialOwner::HostedRunner => UsageState::Unsupported {
            reason: Some("Managed through Ghost Kitchen hosted usage meters.".to_owned()),
        },
    }
}

fn infer_auth_from_paseo(
    live: Option<&ProviderInfo>,
    paseo_reachable: bool,
    stored: Option<&AuthState>,
) -> AuthState {
    // Honor explicit persisted disconnects and active onboarding attempts rather
    // than letting a cached Paseo catalog entry immediately mark them connected.
    if matches!(
        stored,
        Some(AuthState::AwaitingUser { .. } | AuthState::Missing)
    ) {
        return stored.cloned().unwrap_or(AuthState::Missing);
    }
    if !paseo_reachable {
        return stored.cloned().unwrap_or(AuthState::Missing);
    }
    let Some(entry) = live else {
        return stored.cloned().unwrap_or(AuthState::Missing);
    };
    if entry.is_available() {
        return match stored {
            Some(AuthState::Connected {
                account_label,
                auth_method,
            }) => AuthState::Connected {
                account_label: account_label.clone(),
                auth_method: auth_method.clone(),
            },
            _ => AuthState::Connected {
                account_label: None,
                auth_method: None,
            },
        };
    }
    if let Some(err) = entry.error_detail() {
        let lower = err.to_ascii_lowercase();
        if lower.contains("locked") || lower.contains("unlock") {
            return AuthState::Locked {
                unlock_hint: "Unlock the provider's local credential store and refresh.".to_owned(),
            };
        }
        if lower.contains("unauthorized")
            || lower.contains("expired")
            || lower.contains("not logged in")
            || lower.contains("sign in")
            || lower.contains("auth")
        {
            return AuthState::Expired {
                reason: "Provider authentication expired or signed out.".to_owned(),
            };
        }
    }
    stored.cloned().unwrap_or(AuthState::Missing)
}

fn supported_uses_for(provider_id: &ProviderInstanceId) -> Vec<ConnectionUse> {
    match provider_id.credential_owner() {
        CredentialOwner::IsolatedCook => vec![ConnectionUse::AutonomousCoding],
        CredentialOwner::Operator => {
            vec![
                ConnectionUse::InteractiveSessions,
                ConnectionUse::UsageReporting,
            ]
        }
        CredentialOwner::HostedRunner => vec![
            ConnectionUse::AutonomousCoding,
            ConnectionUse::InteractiveSessions,
            ConnectionUse::UsageReporting,
        ],
    }
}

/// Composes the secret-free, five-dimension connection list from configuration,
/// live Paseo provider status, normalized Paseo usage reports, and persisted
/// SQLite connection state. Never triggers inference.
#[allow(clippy::too_many_arguments)]
pub(crate) fn build_provider_connections(
    host_mode: ProviderHostMode,
    policy: &AgentPolicy,
    prefs: &AgentPreferences,
    live_providers: &[ProviderInfo],
    paseo_reachable: bool,
    usage_observations: &[PaseoUsageObservation],
    usage_stale: bool,
    stored_connections: &[StoredProviderConnection],
    observed_at: &str,
) -> Vec<ProviderConnectionSnapshot> {
    let live_by_name: BTreeMap<&str, &ProviderInfo> = live_providers
        .iter()
        .map(|p| (p.provider.as_str(), p))
        .collect();
    let stored_by_id: BTreeMap<String, &StoredProviderConnection> = stored_connections
        .iter()
        .map(|c| (c.provider_id.canonical_id(), c))
        .collect();
    let enrolled_set = policy.enrolled_providers();
    let disabled_set: BTreeSet<&str> = prefs.disabled.iter().map(String::as_str).collect();

    let mut seen_ids: BTreeSet<String> = BTreeSet::new();
    let mut out: Vec<ProviderConnectionSnapshot> = Vec::new();

    // 1. Configured Order Up providers (typically `kitchen-<slug>`).
    for (raw_name, spec) in &policy.providers {
        let Some(provider_id) = ProviderInstanceId::parse(raw_name) else {
            continue;
        };
        let canonical = provider_id.canonical_id();
        if !seen_ids.insert(canonical.clone()) {
            continue;
        }
        let live = live_by_name.get(raw_name.as_str()).copied();
        let stored = stored_by_id.get(&canonical).copied();
        let owner = provider_id.credential_owner();

        let install = if live.is_some() || !paseo_reachable {
            stored
                .map(|s| s.install.clone())
                .unwrap_or(InstallState::Ready {
                    adapter_version: None,
                    native_version: None,
                })
        } else {
            InstallState::Missing {
                hint: format!(
                    "Provider '{canonical}' is configured in agents.toml but not registered in Paseo."
                ),
            }
        };

        let auth = infer_auth_from_paseo(live, paseo_reachable, stored.map(|s| &s.auth));
        let verification = stored
            .map(|s| s.verification.clone())
            .unwrap_or(VerificationState::NeverChecked);
        let usage = match_usage_for_provider(&provider_id, usage_observations, usage_stale, stored);

        let enrollment =
            if enrolled_set.contains(raw_name) && !disabled_set.contains(raw_name.as_str()) {
                let mut roles = Vec::new();
                if spec.allows(AgentRole::Coder) {
                    roles.push("coder".to_owned());
                }
                if spec.allows(AgentRole::Reviewer) {
                    roles.push("reviewer".to_owned());
                }
                if spec.allows(AgentRole::Advisor) {
                    roles.push("advisor".to_owned());
                }
                if spec.allows(AgentRole::Recon) {
                    roles.push("recon".to_owned());
                }
                EnrollmentState::Enabled { roles }
            } else if let Some(EnrollmentState::AwaitingDeployment { pending_change }) =
                stored.map(|s| &s.enrollment)
            {
                EnrollmentState::AwaitingDeployment {
                    pending_change: pending_change.clone(),
                }
            } else {
                EnrollmentState::Disabled
            };

        let next_action = derive_next_action(
            host_mode,
            owner,
            &install,
            &auth,
            &verification,
            &usage,
            &enrollment,
        );

        out.push(ProviderConnectionSnapshot {
            display_name: friendly_provider_name(
                provider_id.base_slug().as_str(),
                live.and_then(ProviderInfo::label),
            ),
            adapter: Some(policy.adapter_name(raw_name).to_owned()),
            family: spec.family.clone(),
            owner,
            host_mode,
            supported_uses: supported_uses_for(&provider_id),
            install,
            auth,
            verification,
            usage,
            enrollment,
            last_observed_at: observed_at.to_owned(),
            next_action,
            replacement_behavior: Some(default_replacement_behavior_for(
                owner,
                default_mechanism_for(&provider_id),
            )),
            provider_id,
        });
    }

    // 2. Interactive Paseo host providers (not already listed above).
    for live in live_providers {
        let Some(provider_id) = ProviderInstanceId::parse(&live.provider) else {
            continue;
        };
        if provider_id.credential_owner() != CredentialOwner::Operator {
            continue;
        }
        let canonical = provider_id.canonical_id();
        if !seen_ids.insert(canonical.clone()) {
            continue;
        }
        let stored = stored_by_id.get(&canonical).copied();
        let owner = CredentialOwner::Operator;
        let install = stored
            .map(|s| s.install.clone())
            .unwrap_or(InstallState::Ready {
                adapter_version: None,
                native_version: None,
            });
        let auth = infer_auth_from_paseo(Some(live), paseo_reachable, stored.map(|s| &s.auth));
        let verification = stored
            .map(|s| s.verification.clone())
            .unwrap_or(VerificationState::NeverChecked);
        let usage = match_usage_for_provider(&provider_id, usage_observations, usage_stale, stored);
        let enrollment = EnrollmentState::Disabled;
        let next_action = derive_next_action(
            host_mode,
            owner,
            &install,
            &auth,
            &verification,
            &usage,
            &enrollment,
        );
        out.push(ProviderConnectionSnapshot {
            display_name: friendly_provider_name(provider_id.base_slug().as_str(), live.label()),
            adapter: None,
            family: None,
            owner,
            host_mode,
            supported_uses: supported_uses_for(&provider_id),
            install,
            auth,
            verification,
            usage,
            enrollment,
            last_observed_at: observed_at.to_owned(),
            next_action,
            replacement_behavior: Some(default_replacement_behavior_for(
                owner,
                default_mechanism_for(&provider_id),
            )),
            provider_id,
        });
    }

    // 3. Persisted hosted / Ghost Kitchen connections or configured-but-not-live records.
    for stored in stored_connections {
        let canonical = stored.provider_id.canonical_id();
        if !seen_ids.insert(canonical) {
            continue;
        }
        let usage = match_usage_for_provider(
            &stored.provider_id,
            usage_observations,
            usage_stale,
            Some(stored),
        );
        let next_action = derive_next_action(
            host_mode,
            stored.owner,
            &stored.install,
            &stored.auth,
            &stored.verification,
            &usage,
            &stored.enrollment,
        );
        out.push(ProviderConnectionSnapshot {
            display_name: friendly_provider_name(stored.provider_id.base_slug().as_str(), None),
            adapter: None,
            family: None,
            owner: stored.owner,
            host_mode,
            supported_uses: supported_uses_for(&stored.provider_id),
            install: stored.install.clone(),
            auth: stored.auth.clone(),
            verification: stored.verification.clone(),
            usage,
            enrollment: stored.enrollment.clone(),
            last_observed_at: observed_at.to_owned(),
            next_action,
            replacement_behavior: Some(default_replacement_behavior_for(
                stored.owner,
                default_mechanism_for(&stored.provider_id),
            )),
            provider_id: stored.provider_id.clone(),
        });
    }

    out
}

/// Classifies a targeted verification probe failure into a sanitized category
/// without exposing raw upstream payloads or credential material.
pub(crate) fn classify_probe_failure(
    exit_code: Option<i32>,
    stderr_tail: &str,
) -> (VerificationFailureCategory, String) {
    let lower = stderr_tail.to_ascii_lowercase();
    if lower.contains("401")
        || lower.contains("unauthorized")
        || lower.contains("invalid api key")
        || lower.contains("invalid_api_key")
        || lower.contains("not logged in")
        || lower.contains("authentication")
        || lower.contains("token expired")
    {
        return (
            VerificationFailureCategory::AuthExpired,
            "Credential saved; verification failed because provider authentication was rejected or expired."
                .to_owned(),
        );
    }
    if lower.contains("429")
        || lower.contains("quota")
        || lower.contains("rate limit")
        || lower.contains("insufficient_quota")
        || lower.contains("out of credits")
    {
        return (
            VerificationFailureCategory::QuotaExhausted,
            "Credential saved; verification failed because provider quota or credits are exhausted."
                .to_owned(),
        );
    }
    if lower.contains("model not found")
        || lower.contains("unknown model")
        || lower.contains("unsupported model")
    {
        return (
            VerificationFailureCategory::ModelUnavailable,
            "Credential saved; verification failed because the selected model is unavailable for this account."
                .to_owned(),
        );
    }
    if lower.contains("proxy")
        || lower.contains("connection refused")
        || lower.contains("squid")
        || lower.contains("enclave")
        || lower.contains("econnrefused")
    {
        return (
            VerificationFailureCategory::ProxyOutage,
            "Credential saved; verification failed because the model proxy or upstream endpoint is unreachable."
                .to_owned(),
        );
    }
    if lower.contains("incompatible") || lower.contains("unsupported version") {
        return (
            VerificationFailureCategory::IncompatibleClient,
            "Credential saved; verification failed because the installed provider CLI version is incompatible."
                .to_owned(),
        );
    }
    if lower.contains("no such file or directory")
        || lower.contains("sandbox")
        || lower.contains("bwrap")
        || lower.contains("permission denied")
        || lower.contains("pwd")
    {
        return (
            VerificationFailureCategory::SandboxConfigError,
            "Credential saved; verification failed due to sandbox or launcher configuration."
                .to_owned(),
        );
    }
    if lower.contains("timed out") || lower.contains("timeout") {
        return (
            VerificationFailureCategory::ProbeTimeout,
            "Credential saved; verification timed out waiting for a model response.".to_owned(),
        );
    }
    let code_note = exit_code
        .map(|c| format!(" (exit {c})"))
        .unwrap_or_default();
    (
        VerificationFailureCategory::Other,
        format!("Credential saved; verification probe did not return OK{code_note}."),
    )
}

fn build_probe_command(
    provider_id: &ProviderInstanceId,
    adapter: &str,
    model: Option<&str>,
) -> Result<CommandSpec, OrderUpError> {
    let slug = provider_id.base_slug().as_str();
    let launcher = match provider_id.credential_owner() {
        CredentialOwner::IsolatedCook => format!("order-up-cook-{slug}"),
        CredentialOwner::Operator => {
            return Err(OrderUpError::InvalidInput(
                "Targeted coding verification applies to isolated cook coding providers."
                    .to_owned(),
            ));
        }
        CredentialOwner::HostedRunner => {
            return Err(OrderUpError::Conflict(
                "Hosted accounts are verified through Ghost Kitchen Setup.".to_owned(),
            ));
        }
    };

    let spec = match adapter {
        "codex" => CommandSpec::new(
            launcher,
            vec![
                "exec".into(),
                "--skip-git-repo-check".into(),
                PROBE_PROMPT.into(),
            ],
        ),
        "claude" | "antigravity" | "gemini" => {
            CommandSpec::new(launcher, vec!["-p".into(), PROBE_PROMPT.into()])
        }
        "opencode" => {
            let probe_model = model.ok_or_else(|| {
                OrderUpError::InvalidInput(
                    "OpenCode verification requires a configured coding model.".to_owned(),
                )
            })?;
            CommandSpec::new(
                "order-up-verifier",
                vec![
                    "opencode-probe".into(),
                    slug.to_owned(),
                    "opencode".into(),
                    probe_model.to_owned(),
                    PROBE_PROMPT.into(),
                ],
            )
        }
        other => {
            return Err(OrderUpError::InvalidInput(format!(
                "Unsupported coding adapter '{other}' for verification."
            )));
        }
    };

    Ok(spec
        .with_cwd(SANDBOX_PROBE_DIR)
        .with_env("PWD", SANDBOX_PROBE_DIR)
        .without_env("PASEO_AGENT_CWD")
        .with_timeout(PROBE_TIMEOUT))
}

fn prepare_probe(
    host_mode: ProviderHostMode,
    policy: &AgentPolicy,
    provider_id: &ProviderInstanceId,
    model_override: Option<&str>,
) -> Result<(CommandSpec, Option<String>), OrderUpError> {
    if host_mode == ProviderHostMode::GhostKitchenRemote {
        return Err(OrderUpError::Conflict(
            "This host runs in Ghost Kitchen remote mode; verify hosted accounts in Ghost Kitchen Setup."
                .to_owned(),
        ));
    }

    let canonical = provider_id.canonical_id();
    let Some(spec_cfg) = policy.providers.get(&canonical) else {
        return Err(OrderUpError::NotFound(format!(
            "Provider '{canonical}' is not configured in agents.toml."
        )));
    };
    let adapter = policy.adapter_name(&canonical);
    let model = model_override
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .or_else(|| spec_cfg.models.first().map(String::as_str))
        .map(ToOwned::to_owned);

    let cmd = build_probe_command(provider_id, adapter, model.as_deref())?;
    Ok((cmd, model))
}

async fn execute_probe_command(
    db: &OrderUpWriteDb,
    runner: &dyn CommandRunner,
    cmd: CommandSpec,
    model: Option<String>,
) -> (VerificationState, String) {
    let probe_res = runner.run(cmd).await;
    let finished_at = format_utc_seconds(db.now());

    let verification = match probe_res {
        Ok(out) => {
            let stdout = String::from_utf8_lossy(&out.stdout);
            let compact: String = stdout.chars().filter(|c| !c.is_whitespace()).collect();
            let normalized = compact.trim_end_matches('.');
            if out.success() && normalized == "OK" {
                VerificationState::Passed {
                    verified_at: finished_at.clone(),
                    model,
                }
            } else {
                let stderr = String::from_utf8_lossy(&out.stderr);
                let combined = if stderr.trim().is_empty() {
                    stdout.as_ref()
                } else {
                    stderr.as_ref()
                };
                let (category, message) = classify_probe_failure(out.status_code, combined);
                VerificationState::Failed(VerificationFailure {
                    failed_at: finished_at.clone(),
                    credential_saved: true,
                    category,
                    message,
                })
            }
        }
        Err(err) => {
            let (category, message) = classify_probe_failure(None, &err.to_string());
            VerificationState::Failed(VerificationFailure {
                failed_at: finished_at.clone(),
                credential_saved: true,
                category,
                message,
            })
        }
    };

    (verification, finished_at)
}

/// Runs an explicit, targeted coding verification probe through `runner` and
/// persists the resulting [`VerificationState`] without erasing saved credentials.
///
/// Guards both the pre-probe (`Running`) and post-probe (`Passed`/`Failed`)
/// writes with the connection's monotonic `revision` so a concurrent disconnect
/// or rotation during the probe can never be overwritten by stale probe results.
pub(crate) async fn run_targeted_verification(
    db: &OrderUpWriteDb,
    runner: &dyn CommandRunner,
    host_mode: ProviderHostMode,
    policy: &AgentPolicy,
    provider_id: &ProviderInstanceId,
    model_override: Option<&str>,
    expected_revision_override: Option<i64>,
) -> Result<VerificationState, OrderUpError> {
    let (cmd, model) = prepare_probe(host_mode, policy, provider_id, model_override)?;
    let started_at = format_utc_seconds(db.now());

    let existing = db
        .read_handle()
        .get_provider_connection(provider_id.clone())
        .await?;
    let expected_revision =
        expected_revision_override.or_else(|| existing.as_ref().map(|c| c.revision));
    let mut record = existing.unwrap_or_else(|| StoredProviderConnection {
        provider_id: provider_id.clone(),
        owner: provider_id.credential_owner(),
        install: InstallState::Ready {
            adapter_version: None,
            native_version: None,
        },
        auth: AuthState::Connected {
            account_label: None,
            auth_method: None,
        },
        verification: VerificationState::NeverChecked,
        usage: UsageState::Unsupported { reason: None },
        enrollment: EnrollmentState::Disabled,
        updated_at: started_at.clone(),
        revision: 0,
    });
    record.verification = VerificationState::Running {
        started_at: started_at.clone(),
    };
    record.updated_at = started_at;
    let Some(running_revision) = db
        .upsert_provider_connection_if_revision(expected_revision, record.clone())
        .await
        .map_err(|e| OrderUpError::Database(e.to_string()))?
    else {
        return Err(OrderUpError::Conflict(
            "Provider connection changed concurrently before verification started.".to_owned(),
        ));
    };

    let mut probe_guard =
        InterruptedProbeGuard::for_explicit_verify(db.clone(), running_revision, record.clone());

    let (verification, finished_at) = execute_probe_command(db, runner, cmd, model).await;

    record.verification = verification.clone();
    // After a disconnect (`AuthState::Missing`) or expired credential, an explicit
    // verification probe that succeeds proves a working credential was reinstalled
    // out of band (e.g. via `order-up-cook-login`). Restore Connected auth without
    // modifying `settings.agents` so autonomous dispatch is never silently re-enabled.
    if matches!(verification, VerificationState::Passed { .. })
        && !matches!(record.auth, AuthState::Connected { .. })
    {
        record.auth = AuthState::Connected {
            account_label: None,
            auth_method: Some(default_mechanism_for(provider_id).as_str().to_owned()),
        };
    }
    record.updated_at = finished_at;
    let Some(_final_revision) = db
        .upsert_provider_connection_if_revision(Some(running_revision), record)
        .await
        .map_err(|e| OrderUpError::Database(e.to_string()))?
    else {
        probe_guard.disarm();
        return Err(OrderUpError::Conflict(
            "Provider connection changed concurrently during verification; probe result was discarded."
                .to_owned(),
        ));
    };

    probe_guard.disarm();
    Ok(verification)
}

fn operator_supports_paseo_usage(base_slug: &str) -> bool {
    matches!(
        base_slug,
        "maple" | "openrouter" | "codex" | "antigravity" | "claude" | "copilot"
    )
}

/// Explicitly reconnects an operator-owned provider (such as `openrouter` or
/// `gemini`) after local out-of-band credential restoration or disconnect,
/// using live non-inference Paseo availability or fresh Paseo usage evidence.
///
/// Never runs coding inference. Refuses `model_override`, refuses when Paseo
/// does not report live availability or a fresh reading strictly later than
/// the disconnect second, guards persistence with monotonic `revision` CAS
/// against concurrent changes, and invalidates prior account usage so
/// pre-disconnect cached balances cannot leak across accounts.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn reconnect_operator_provider_from_paseo(
    db: &OrderUpWriteDb,
    provider_id: &ProviderInstanceId,
    model_override: Option<&str>,
    paseo_reachable: bool,
    live_providers: &[ProviderInfo],
    usage_observations: &[PaseoUsageObservation],
    usage_stale: bool,
    expected_revision_override: Option<i64>,
) -> Result<(), OrderUpError> {
    if provider_id.credential_owner() != CredentialOwner::Operator {
        return Err(OrderUpError::InvalidInput(
            "Operator reconnection applies only to operator-owned providers.".to_owned(),
        ));
    }
    if model_override.is_some() {
        return Err(OrderUpError::InvalidInput(
            "Operator provider reconnection checks live Paseo availability or usage without running coding inference; omit `model`."
                .to_owned(),
        ));
    }

    let existing = db
        .read_handle()
        .get_provider_connection(provider_id.clone())
        .await?;
    let expected_revision =
        expected_revision_override.or_else(|| existing.as_ref().map(|c| c.revision));
    let disconnect_boundary_at = existing
        .as_ref()
        .and_then(|c| matches!(c.auth, AuthState::Missing).then_some(c.updated_at.as_str()));

    let canonical = provider_id.canonical_id();
    let base = provider_id.base_slug().as_str();

    let matching_live: Vec<&ProviderInfo> = live_providers
        .iter()
        .filter(|entry| {
            ProviderInstanceId::parse(&entry.provider).is_some_and(|parsed| parsed == *provider_id)
        })
        .collect();
    let has_conflicting_live = matching_live.len() > 1
        || matching_live.iter().any(|entry| {
            let bad_status = matches!(
                entry.extra.get("status"),
                Some(v)
                    if !v.is_null()
                        && (!v.is_string()
                            || v.as_str().is_some_and(|s| s.trim().is_empty()))
            );
            let bad_enabled = match entry.extra.get("enabled") {
                None | Some(serde_json::Value::Null) | Some(serde_json::Value::Bool(_)) => false,
                Some(serde_json::Value::String(s)) => {
                    let trimmed = s.trim();
                    !trimmed.eq_ignore_ascii_case("enabled")
                        && !trimmed.eq_ignore_ascii_case("disabled")
                }
                Some(_) => true,
            };
            let contradictory_avail = entry.available
                && entry
                    .status()
                    .is_some_and(|s| !s.eq_ignore_ascii_case("available"));
            bad_status || bad_enabled || contradictory_avail
        });
    if has_conflicting_live {
        return Err(OrderUpError::Conflict(format!(
            "Paseo reported conflicting or duplicate availability records for provider '{canonical}'; refusing reconnection until Paseo status is consistent."
        )));
    }
    let live_available = paseo_reachable
        && !matching_live.is_empty()
        && matching_live.iter().all(|entry| entry.is_available());

    let live_fresh_usage = !usage_stale
        && usage_observations.iter().any(|obs| {
            let matches_provider = obs.provider_hint.as_deref() == Some(canonical.as_str())
                || obs.provider_hint.as_deref() == Some(base);
            if !matches_provider
                || obs.reading_timestamp_invalid
                || !matches!(obs.state, UsageState::Fresh(_))
            {
                return false;
            }
            match disconnect_boundary_at {
                Some(disconnected_at) => observation_is_post_change(obs, disconnected_at),
                None => true,
            }
        });

    if !live_available && !live_fresh_usage {
        return Err(OrderUpError::Conflict(format!(
            "Provider '{canonical}' is not currently available in Paseo; restore the local operator credential or key file so Paseo reports it available or reports fresh usage, then retry verification."
        )));
    }

    let now_iso = format_utc_seconds(db.now());
    // Always persist the account-change isolation boundary for every reconnected
    // operator provider (including Gemini via live availability) so pre-disconnect
    // usage reports for any provider slug cannot bypass age checks in either view.
    let next_usage = UsageState::Unavailable {
        reason: "Account changed; waiting for a fresh usage observation.".to_owned(),
    };

    let mut record = existing.unwrap_or_else(|| StoredProviderConnection {
        provider_id: provider_id.clone(),
        owner: CredentialOwner::Operator,
        install: InstallState::Ready {
            adapter_version: None,
            native_version: None,
        },
        auth: AuthState::Missing,
        verification: VerificationState::NeverChecked,
        usage: next_usage.clone(),
        enrollment: EnrollmentState::Disabled,
        updated_at: now_iso.clone(),
        revision: 0,
    });
    record.auth = AuthState::Connected {
        account_label: None,
        auth_method: Some(default_mechanism_for(provider_id).as_str().to_owned()),
    };
    record.verification = VerificationState::NeverChecked;
    record.usage = next_usage;
    record.enrollment = EnrollmentState::Disabled;
    record.updated_at = now_iso;

    let Some(_new_revision) = db
        .upsert_provider_connection_if_revision(expected_revision, record)
        .await
        .map_err(|e| OrderUpError::Database(e.to_string()))?
    else {
        return Err(OrderUpError::Conflict(
            "Provider connection changed concurrently during operator reconnection.".to_owned(),
        ));
    };

    Ok(())
}

fn sanitize_verification_category_summary(category: VerificationFailureCategory) -> &'static str {
    match category {
        VerificationFailureCategory::AuthExpired => {
            "provider authentication was rejected or expired"
        }
        VerificationFailureCategory::QuotaExhausted => "provider quota or credits are exhausted",
        VerificationFailureCategory::ModelUnavailable => {
            "selected model is unavailable for this account"
        }
        VerificationFailureCategory::ProxyOutage => {
            "model proxy or upstream endpoint is unreachable"
        }
        VerificationFailureCategory::IncompatibleClient => {
            "installed provider CLI version is incompatible"
        }
        VerificationFailureCategory::SandboxConfigError => {
            "sandbox or launcher configuration failed"
        }
        VerificationFailureCategory::ProbeTimeout => {
            "verification timed out waiting for a model response"
        }
        VerificationFailureCategory::Other => "verification probe did not return OK",
    }
}

/// Maps internal broker or verification errors into fixed, secret-free public
/// diagnostics before persisting them to SQLite or returning them to clients.
fn sanitize_failure_reason(context: &str, err: &OrderUpError) -> String {
    let detail = match err {
        OrderUpError::NotFound(_) => "configured provider or session was not found",
        OrderUpError::RouteMoved(_) => "requested resource moved",
        OrderUpError::Forbidden(_) => "not permitted for this operator",
        OrderUpError::Conflict(_) => "provider state or staging preconditions conflicted",
        OrderUpError::InvalidInput(_) => "invalid onboarding input",
        OrderUpError::InvalidData(_) => "invalid persisted or broker state",
        OrderUpError::Config(_) => "provider or host configuration is unavailable",
        OrderUpError::Database(_) => "state persistence error",
    };
    format!("{context}: {detail}.")
}

fn sanitize_broker_error(context: &str, err: &OrderUpError) -> OrderUpError {
    let sanitized = sanitize_failure_reason(context, err);
    match err {
        OrderUpError::NotFound(_) => OrderUpError::NotFound(sanitized),
        OrderUpError::RouteMoved(_) => OrderUpError::RouteMoved(sanitized),
        OrderUpError::Forbidden(_) => OrderUpError::Forbidden(sanitized),
        OrderUpError::Conflict(_) => OrderUpError::Conflict(sanitized),
        OrderUpError::InvalidInput(_) => OrderUpError::InvalidInput(sanitized),
        OrderUpError::InvalidData(_) => OrderUpError::InvalidData(sanitized),
        OrderUpError::Config(_) => OrderUpError::Config(sanitized),
        OrderUpError::Database(_) => OrderUpError::Database(sanitized),
    }
}

async fn commit_terminal_session_state(
    db: &OrderUpWriteDb,
    expected_state: &str,
    terminal: PersistedOnboardingSession,
) -> Result<(), OrderUpError> {
    let updated = db
        .update_onboarding_session(expected_state.to_owned(), terminal)
        .await
        .map_err(|e| OrderUpError::Database(e.to_string()))?;
    if !updated {
        return Err(OrderUpError::Conflict(
            "Onboarding session expired or changed concurrently while finalizing state.".to_owned(),
        ));
    }
    Ok(())
}

fn map_transition_err(err: OnboardingTransitionError) -> OrderUpError {
    match err {
        OnboardingTransitionError::InvalidOperator
        | OnboardingTransitionError::EmptyUses
        | OnboardingTransitionError::InvalidExpiry => OrderUpError::InvalidInput(err.to_string()),
        OnboardingTransitionError::OperatorMismatch => OrderUpError::Forbidden(err.to_string()),
        OnboardingTransitionError::Expired | OnboardingTransitionError::InvalidState => {
            OrderUpError::Conflict(err.to_string())
        }
    }
}

fn supported_mechanisms_for(provider_id: &ProviderInstanceId) -> Vec<AuthMechanismKind> {
    match (
        provider_id.credential_owner(),
        provider_id.base_slug().as_str(),
    ) {
        (CredentialOwner::IsolatedCook, "claude") => vec![AuthMechanismKind::SetupToken],
        (CredentialOwner::IsolatedCook, "codex") => vec![AuthMechanismKind::DeviceCode],
        (CredentialOwner::IsolatedCook, "antigravity") => vec![
            AuthMechanismKind::AuthorizeCodePaste,
            AuthMechanismKind::BrowserCallback,
        ],
        (CredentialOwner::IsolatedCook, _) => vec![AuthMechanismKind::ApiKey],
        (CredentialOwner::Operator, "codex") => vec![AuthMechanismKind::DeviceCode],
        (CredentialOwner::Operator, "maple" | "antigravity") => {
            vec![AuthMechanismKind::BrowserCallback]
        }
        (CredentialOwner::Operator, "openrouter" | "gemini") => vec![AuthMechanismKind::ApiKey],
        (CredentialOwner::Operator, "claude") => vec![
            AuthMechanismKind::BrowserCallback,
            AuthMechanismKind::SetupToken,
        ],
        (CredentialOwner::Operator, _) => vec![AuthMechanismKind::BrowserCallback],
        (CredentialOwner::HostedRunner, _) => vec![
            AuthMechanismKind::DeviceCode,
            AuthMechanismKind::AuthorizeCodePaste,
        ],
    }
}

fn validate_onboarding_mechanism(
    provider_id: &ProviderInstanceId,
    mechanism: AuthMechanismKind,
) -> Result<(), OrderUpError> {
    let supported = supported_mechanisms_for(provider_id);
    if !supported.contains(&mechanism) {
        return Err(OrderUpError::InvalidInput(format!(
            "Provider '{}' does not support onboarding with authentication mechanism '{}'.",
            provider_id.canonical_id(),
            mechanism.as_str()
        )));
    }
    Ok(())
}

fn validate_onboarding_uses(
    provider_id: &ProviderInstanceId,
    uses: &[ConnectionUse],
) -> Result<(), OrderUpError> {
    if uses.is_empty() {
        return Err(OrderUpError::InvalidInput(
            "Onboarding requires at least one connection use.".to_owned(),
        ));
    }
    let supported = supported_uses_for(provider_id);
    for requested in uses {
        if !supported.contains(requested) {
            return Err(OrderUpError::InvalidInput(format!(
                "Provider '{}' does not support onboarding for {:?}.",
                provider_id.canonical_id(),
                requested
            )));
        }
    }
    Ok(())
}

pub(crate) async fn start_onboarding_session(
    db: &OrderUpWriteDb,
    host_mode: ProviderHostMode,
    operator: &str,
    req: StartOnboardingRequest,
) -> Result<PersistedOnboardingSession, OrderUpError> {
    let provider_id = ProviderInstanceId::parse(&req.provider_id).ok_or_else(|| {
        OrderUpError::InvalidInput(format!("Invalid provider_id '{}'.", req.provider_id))
    })?;
    if host_mode == ProviderHostMode::GhostKitchenRemote
        && provider_id.credential_owner() != CredentialOwner::Operator
    {
        return Err(OrderUpError::Conflict(
            "On Ghost Kitchen remote hosts, connect hosted accounts through Ghost Kitchen Setup."
                .to_owned(),
        ));
    }
    validate_onboarding_uses(&provider_id, &req.uses)?;
    validate_onboarding_mechanism(&provider_id, req.mechanism)?;

    let now_unix = db.now().unix_timestamp();
    let ttl = req
        .ttl_secs
        .unwrap_or(DEFAULT_ONBOARDING_TTL_SECS)
        .clamp(60, 3600);
    let session_id = format!("onb_{}", Uuid::new_v4().simple());

    let starting = OnboardingSession::<Starting>::new(
        session_id,
        operator.to_owned(),
        provider_id,
        req.uses,
        req.mechanism,
        now_unix,
        now_unix.saturating_add(ttl),
    )
    .map_err(map_transition_err)?;

    let awaiting = starting.present_challenge(now_unix);
    let persisted: PersistedOnboardingSession = awaiting.into();

    match db
        .create_onboarding_session(persisted.clone(), now_unix)
        .await
        .map_err(|e| OrderUpError::Database(e.to_string()))?
    {
        CreateOnboardingSessionOutcome::Created => Ok(persisted),
        CreateOnboardingSessionOutcome::AlreadyActive {
            existing_session_id,
        } => Err(OrderUpError::Conflict(format!(
            "An onboarding attempt ({existing_session_id}) is already active for this provider."
        ))),
    }
}

pub(crate) async fn get_onboarding_session(
    db: &OrderUpWriteDb,
    operator: &str,
    session_id: &str,
) -> Result<PersistedOnboardingSession, OrderUpError> {
    let now_unix = db.now().unix_timestamp();
    match db
        .read_handle()
        .get_onboarding_session_for_operator(session_id.to_owned(), operator.to_owned(), now_unix)
        .await?
    {
        OnboardingSessionLookup::Found(session) => Ok(*session),
        OnboardingSessionLookup::NotFound => Err(OrderUpError::NotFound(
            "Onboarding session not found.".to_owned(),
        )),
        OnboardingSessionLookup::OperatorMismatch => Err(OrderUpError::Forbidden(
            "Onboarding session belongs to a different operator.".to_owned(),
        )),
    }
}

/// Wrapped payload for [`PromotedReconciliationOutcome::RollbackFailed`],
/// preserving consuming ownership of the unrolled proof alongside its
/// sanitized diagnostic reason.
pub(crate) struct PromotedRollbackFailure {
    pending: PendingPromotedReconciliation,
    sanitized_reason: String,
}

impl PromotedRollbackFailure {
    fn new(pending: PendingPromotedReconciliation, sanitized_reason: String) -> Self {
        Self {
            pending,
            sanitized_reason,
        }
    }

    fn into_parts(self) -> (PendingPromotedReconciliation, String) {
        (self.pending, self.sanitized_reason)
    }
}

/// Result of reconciling an interrupted or retryable [`PromotedStagedCandidate`]
/// against durable SQLite onboarding-session state.
///
/// The linear proof is consumed ONLY once SQLite establishes a definitive
/// durable outcome AND the corresponding broker call succeeds:
/// - Durable `Ready` -> `commit_promotion` -> `Committed`
/// - Durable non-`Ready`, non-`Verifying` -> `rollback_promotion` succeeds -> `RolledBack`
/// - Durable non-`Ready`, non-`Verifying` -> `rollback_promotion` fails -> `RollbackFailed`
///   (preserves recoverable rollback proof ownership and surfaces a sanitized reason)
/// - Unreadable SQLite, unexpected lookup, or durably `Verifying` -> `Pending`
///   (preserves proof ownership until SQLite commits a terminal outcome)
pub(crate) enum PromotedReconciliationOutcome {
    Committed,
    RolledBack,
    Pending(Box<PendingPromotedReconciliation>),
    RollbackFailed(Box<PromotedRollbackFailure>),
}

/// Linear owner of a promoted staged-credential proof awaiting durable SQLite
/// confirmation or broker rollback recovery after cancellation or failure.
pub(crate) struct PendingPromotedReconciliation {
    meta: order_up_core::provider_onboarding::OnboardingSessionMeta,
    interrupted_message: &'static str,
    promoted: PromotedStagedCandidate,
    stager: Arc<dyn CredentialStager>,
}

impl PendingPromotedReconciliation {
    pub(crate) async fn try_reconcile(self, db: &OrderUpWriteDb) -> PromotedReconciliationOutcome {
        // First attempt to close any still-verifying session in SQLite so a late
        // queued activation cannot commit `Ready` after we decide to roll back.
        let _ = finalize_aborted_verifying_meta(
            db,
            self.meta.clone(),
            self.interrupted_message.to_owned(),
        )
        .await;
        // Read the ACTUAL persisted state scoped to `operator` (never a
        // reader-clock synthesized `Expired`) so an expired-but-durably-`Verifying`
        // row during a writer outage retains the proof until SQLite establishes
        // a terminal outcome.
        let lookup = db
            .get_persisted_onboarding_session_for_operator(
                self.meta.session_id.clone(),
                self.meta.operator.clone(),
            )
            .await;
        match lookup {
            Ok(OnboardingSessionLookup::Found(sess)) => match *sess {
                PersistedOnboardingSession::Ready { .. } => {
                    self.stager.commit_promotion(self.promoted).await;
                    PromotedReconciliationOutcome::Committed
                }
                PersistedOnboardingSession::Failed { .. }
                | PersistedOnboardingSession::Expired { .. }
                | PersistedOnboardingSession::Cancelled { .. }
                | PersistedOnboardingSession::CredentialSavedFailedVerify(_)
                | PersistedOnboardingSession::AwaitingUser { .. }
                | PersistedOnboardingSession::Starting { .. } => {
                    match self.stager.rollback_promotion(self.promoted).await {
                        Ok(()) => PromotedReconciliationOutcome::RolledBack,
                        Err(RollbackPromotionError { promoted, error }) => {
                            let sanitized_reason = sanitize_failure_reason(
                                "Staged credential rollback failed during reconciliation; retaining rollback proof for retry",
                                &error,
                            );
                            PromotedReconciliationOutcome::RollbackFailed(Box::new(
                                PromotedRollbackFailure::new(
                                    Self {
                                        meta: self.meta,
                                        interrupted_message: self.interrupted_message,
                                        promoted,
                                        stager: self.stager,
                                    },
                                    sanitized_reason,
                                ),
                            ))
                        }
                    }
                }
                // Still durably `verifying` (e.g. transient writer outage prevented
                // closing an active or past-deadline verifying row): preserve the
                // proof until SQLite commits a terminal state.
                PersistedOnboardingSession::Verifying(_) => {
                    PromotedReconciliationOutcome::Pending(Box::new(self))
                }
            },
            // Read failure or unexpected lookup outcome: durable activation state
            // is NOT established; preserve the proof instead of rolling back a
            // potentially committed `Ready` activation.
            Err(_)
            | Ok(OnboardingSessionLookup::NotFound | OnboardingSessionLookup::OperatorMismatch) => {
                PromotedReconciliationOutcome::Pending(Box::new(self))
            }
        }
    }
}

struct InFlightGuard<'a> {
    counter: &'a AtomicUsize,
}

impl<'a> InFlightGuard<'a> {
    fn enter(counter: &'a AtomicUsize) -> Self {
        counter.fetch_add(1, Ordering::AcqRel);
        Self { counter }
    }
}

impl Drop for InFlightGuard<'_> {
    fn drop(&mut self) {
        self.counter.fetch_sub(1, Ordering::AcqRel);
    }
}

/// Controller-scoped, cancellation-safe queue holding promoted staged-credential
/// proofs whose durable SQLite outcome could not be established immediately or
/// whose broker rollback requires retry.
#[derive(Default)]
pub(crate) struct PendingPromotedStore {
    entries: tokio::sync::Mutex<VecDeque<PendingPromotedReconciliation>>,
    /// Serializes reconciliation passes so concurrent or aborted callers never
    /// race on the same linear proof or double-invoke broker commit/rollback.
    reconcile_lock: tokio::sync::Mutex<()>,
    /// Tracks entries currently popped inside an active detached reconciliation
    /// step so `is_empty()` never falsely reports empty mid-reconciliation.
    in_flight: AtomicUsize,
}

impl PendingPromotedStore {
    pub(crate) async fn push(&self, entry: PendingPromotedReconciliation) {
        self.entries.lock().await.push_back(entry);
    }

    pub(crate) async fn is_empty(&self) -> bool {
        self.entries.lock().await.is_empty() && self.in_flight.load(Ordering::Acquire) == 0
    }

    #[cfg(test)]
    pub(crate) async fn len(&self) -> usize {
        self.entries.lock().await.len()
    }

    #[cfg(test)]
    pub(crate) async fn total_tracked(&self) -> usize {
        self.entries.lock().await.len() + self.in_flight.load(Ordering::Acquire)
    }

    /// Runs one cancellation-safe, serialized reconciliation pass over all
    /// currently queued proofs.
    ///
    /// Executes inside a spawned Tokio task so dropping/aborting a caller's
    /// HTTP snapshot or lifecycle future never drops the in-flight proof, any
    /// unprocessed proofs, or any accumulated retries.
    pub(crate) async fn reconcile_all(self: &Arc<Self>, db: &OrderUpWriteDb) -> usize {
        let store = Arc::clone(self);
        let db = db.clone();
        tokio::spawn(async move { store.reconcile_all_detached(&db).await })
            .await
            .unwrap_or(0)
    }

    async fn reconcile_all_detached(&self, db: &OrderUpWriteDb) -> usize {
        let _serial = self.reconcile_lock.lock().await;
        let initial_count = self.entries.lock().await.len();
        if initial_count == 0 {
            return 0;
        }
        let mut resolved = 0usize;
        for _ in 0..initial_count {
            let entry_opt = {
                let mut guard = self.entries.lock().await;
                if let Some(entry) = guard.pop_front() {
                    // Increment `in_flight` while still holding `entries` lock so
                    // `is_empty()` cannot observe a transient zero count.
                    let in_flight_guard = InFlightGuard::enter(&self.in_flight);
                    Some((entry, in_flight_guard))
                } else {
                    None
                }
            };
            let Some((entry, in_flight_guard)) = entry_opt else {
                break;
            };
            match entry.try_reconcile(db).await {
                PromotedReconciliationOutcome::Committed
                | PromotedReconciliationOutcome::RolledBack => {
                    resolved += 1;
                }
                PromotedReconciliationOutcome::Pending(still_pending) => {
                    tracing::warn!(
                        "provider onboarding reconciliation could not establish durable activation state; preserving promoted credential proof for retry"
                    );
                    self.entries.lock().await.push_back(*still_pending);
                }
                PromotedReconciliationOutcome::RollbackFailed(failure) => {
                    let (still_pending, sanitized_reason) = failure.into_parts();
                    tracing::warn!("{sanitized_reason}");
                    self.entries.lock().await.push_back(still_pending);
                }
            }
            drop(in_flight_guard);
        }
        resolved
    }
}

/// Completes `stager.discard(candidate)` inside a detached Tokio task so
/// cancelling the caller future mid-await never drops an unconsumed verified proof.
async fn discard_cancellation_safe(
    stager: Arc<dyn CredentialStager>,
    candidate: VerifiedStagedCandidate,
) {
    let _ = tokio::spawn(async move {
        stager.discard(candidate).await;
    })
    .await;
}

/// Drop-guarded linear handoff envelope carrying a [`PromotedStagedCandidate`]
/// across the `tokio::sync::oneshot` boundary from [`promote_cancellation_safe`]
/// into [`InterruptedProbeGuard`].
///
/// Preserves recovery ownership across ALL THREE handoff outcomes:
/// 1. Normal claim: caller receives `PromotedHandoffGuard` and synchronously
///    transfers its proof into [`InterruptedProbeGuard::claim_promoted_handoff`],
///    disarming this envelope's `Drop` handler.
/// 2. Receiver dropped BEFORE `tx.send`: `tx.send` returns `Err(Ok(envelope))`,
///    and the spawned task disarms the envelope and reconciles immediately.
/// 3. `tx.send` succeeds WHILE `rx` is alive, then caller aborts/drops `rx`
///    BEFORE polling it: `oneshot::Receiver::drop` drops the unread envelope,
///    and `Drop` spawns reconciliation via `pending_promotions` so the proof
///    is never dropped unreconciled.
struct PromotedHandoffGuard {
    runtime: Option<tokio::runtime::Handle>,
    db: OrderUpWriteDb,
    pending_promotions: Arc<PendingPromotedStore>,
    reconciliation: Option<PendingPromotedReconciliation>,
}

impl PromotedHandoffGuard {
    fn new(
        db: OrderUpWriteDb,
        pending_promotions: Arc<PendingPromotedStore>,
        reconciliation: PendingPromotedReconciliation,
    ) -> Self {
        Self {
            runtime: tokio::runtime::Handle::try_current().ok(),
            db,
            pending_promotions,
            reconciliation: Some(reconciliation),
        }
    }

    fn take_promoted(&mut self) -> Option<PromotedStagedCandidate> {
        self.reconciliation.take().map(|rec| rec.promoted)
    }
}

impl Drop for PromotedHandoffGuard {
    fn drop(&mut self) {
        let Some(handle) = self
            .runtime
            .clone()
            .or_else(|| tokio::runtime::Handle::try_current().ok())
        else {
            return;
        };
        let Some(rec) = self.reconciliation.take() else {
            return;
        };
        let db = self.db.clone();
        let store = Arc::clone(&self.pending_promotions);
        handle.spawn(async move {
            store.push(rec).await;
            let _ = store.reconcile_all(&db).await;
        });
    }
}

/// Completes `stager.promote(candidate)` inside a detached Tokio task and
/// returns a drop-guarded [`PromotedHandoffGuard`] envelope so cancellation
/// before `tx.send` OR after `tx.send` (before `rx` is polled) always preserves
/// recovery ownership in `pending_promotions`.
async fn promote_cancellation_safe(
    db: &OrderUpWriteDb,
    stager: Arc<dyn CredentialStager>,
    candidate: VerifiedStagedCandidate,
    pending_promotions: Arc<PendingPromotedStore>,
    meta: order_up_core::provider_onboarding::OnboardingSessionMeta,
    interrupted_message: &'static str,
) -> Result<PromotedHandoffGuard, OrderUpError> {
    let (tx, rx) = tokio::sync::oneshot::channel();
    let db_owned = db.clone();
    tokio::spawn(async move {
        match stager.promote(candidate).await {
            Ok(promoted) => {
                let handoff = PromotedHandoffGuard::new(
                    db_owned.clone(),
                    Arc::clone(&pending_promotions),
                    PendingPromotedReconciliation {
                        meta,
                        interrupted_message,
                        promoted,
                        stager,
                    },
                );
                if let Err(Ok(mut unclaimed)) = tx.send(Ok(handoff)) {
                    // Receiver was already dropped before send; disarm the drop
                    // guard and reconcile directly on this task.
                    if let Some(rec) = unclaimed.reconciliation.take() {
                        pending_promotions.push(rec).await;
                        let _ = pending_promotions.reconcile_all(&db_owned).await;
                    }
                }
            }
            Err(err) => {
                let _ = tx.send(Err(err));
            }
        }
    });
    match rx.await {
        Ok(res) => res,
        Err(_) => Err(OrderUpError::Config(
            "Staged credential promotion task terminated unexpectedly.".to_owned(),
        )),
    }
}

/// Completes `stager.commit_promotion(promoted)` inside a detached Tokio task
/// so cancelling the caller future after durable DB activation never leaves
/// rollback material unreleased.
async fn commit_promotion_cancellation_safe(
    stager: Arc<dyn CredentialStager>,
    promoted: PromotedStagedCandidate,
) {
    let _ = tokio::spawn(async move {
        stager.commit_promotion(promoted).await;
    })
    .await;
}

/// Completes `stager.rollback_promotion(promoted)` inside a detached Tokio task
/// and preserves recoverable rollback ownership in `pending_promotions` whenever
/// the broker returns [`RollbackPromotionError`], even if the caller cancels
/// mid-rollback.
async fn rollback_promotion_cancellation_safe(
    stager: Arc<dyn CredentialStager>,
    promoted: PromotedStagedCandidate,
    pending_promotions: Arc<PendingPromotedStore>,
    meta: order_up_core::provider_onboarding::OnboardingSessionMeta,
    interrupted_message: &'static str,
) -> Result<(), OrderUpError> {
    let (tx, rx) = tokio::sync::oneshot::channel();
    tokio::spawn(async move {
        match stager.rollback_promotion(promoted).await {
            Ok(()) => {
                let _ = tx.send(Ok(()));
            }
            Err(RollbackPromotionError { promoted, error }) => {
                pending_promotions
                    .push(PendingPromotedReconciliation {
                        meta,
                        interrupted_message,
                        promoted,
                        stager,
                    })
                    .await;
                let _ = tx.send(Err(error));
            }
        }
    });
    match rx.await {
        Ok(res) => res,
        Err(_) => Err(OrderUpError::Config(
            "Staged credential rollback task terminated unexpectedly.".to_owned(),
        )),
    }
}

/// Cancellation-safe RAII cleanup guard for in-flight verification probes and
/// staged credential proofs.
///
/// If an HTTP submit or verify future is dropped mid-probe or while awaiting
/// database finalization (for example due to client disconnect or request
/// cancellation), dropping this guard schedules one sequential cleanup task on
/// the active Tokio runtime so:
/// 1. Any held [`VerifiedStagedCandidate`] proof is discarded via `stager.discard`,
/// 2. Any active `verifying` onboarding session transitions to terminal
///    `Failed` (or `Expired` if its TTL elapsed),
/// 3. Any held [`PromotedStagedCandidate`] proof is reconciled against the final
///    persisted session state (`commit_promotion` if DB activation already
///    committed `Ready`, `rollback_promotion` if SQLite establishes a non-`Ready`
///    terminal state, or preserved in [`PendingPromotedStore`] whenever SQLite
///    state is unreadable or still `verifying`), AND
/// 4. Any committed `VerificationState::Running` connection row transitions to
///    `Failed` ONLY if its monotonic `revision` still matches `running_revision`
///    (never overwriting a concurrent disconnect or credential rotation).
enum PendingStagedProof {
    Verified(VerifiedStagedCandidate),
    Promoted(PromotedStagedCandidate),
}

struct InterruptedProbeGuard {
    runtime: Option<tokio::runtime::Handle>,
    db: OrderUpWriteDb,
    running_connection: Option<(i64, StoredProviderConnection)>,
    verifying_meta: Option<order_up_core::provider_onboarding::OnboardingSessionMeta>,
    stager: Option<Arc<dyn CredentialStager>>,
    pending_promotions: Option<Arc<PendingPromotedStore>>,
    staged_proof: Option<PendingStagedProof>,
    interrupted_message: &'static str,
    disarmed: bool,
}

impl InterruptedProbeGuard {
    fn for_explicit_verify(
        db: OrderUpWriteDb,
        running_revision: i64,
        conn_row: StoredProviderConnection,
    ) -> Self {
        Self {
            runtime: tokio::runtime::Handle::try_current().ok(),
            db,
            running_connection: Some((running_revision, conn_row)),
            verifying_meta: None,
            stager: None,
            pending_promotions: None,
            staged_proof: None,
            interrupted_message:
                "Verification probe was interrupted before completing. Retry verification.",
            disarmed: false,
        }
    }

    fn for_verifying_session(
        db: OrderUpWriteDb,
        verifying_meta: order_up_core::provider_onboarding::OnboardingSessionMeta,
        stager: Arc<dyn CredentialStager>,
        pending_promotions: Arc<PendingPromotedStore>,
    ) -> Self {
        Self {
            runtime: tokio::runtime::Handle::try_current().ok(),
            db,
            running_connection: None,
            verifying_meta: Some(verifying_meta),
            stager: Some(stager),
            pending_promotions: Some(pending_promotions),
            staged_proof: None,
            interrupted_message:
                "Credential saved; verification probe was interrupted before completing. Retry verification.",
            disarmed: false,
        }
    }

    fn track_running_connection(
        &mut self,
        running_revision: i64,
        conn_row: StoredProviderConnection,
    ) {
        self.running_connection = Some((running_revision, conn_row));
    }

    fn hold_verified_candidate(&mut self, candidate: VerifiedStagedCandidate) {
        self.staged_proof = Some(PendingStagedProof::Verified(candidate));
    }

    fn take_verified_candidate(&mut self) -> Option<VerifiedStagedCandidate> {
        match self.staged_proof.take() {
            Some(PendingStagedProof::Verified(candidate)) => Some(candidate),
            other => {
                self.staged_proof = other;
                None
            }
        }
    }

    #[cfg(test)]
    fn hold_promoted_candidate(&mut self, promoted: PromotedStagedCandidate) {
        self.staged_proof = Some(PendingStagedProof::Promoted(promoted));
    }

    fn claim_promoted_handoff(&mut self, mut handoff: PromotedHandoffGuard) {
        if let Some(promoted) = handoff.take_promoted() {
            self.staged_proof = Some(PendingStagedProof::Promoted(promoted));
        }
    }

    fn take_promoted_candidate(&mut self) -> Option<PromotedStagedCandidate> {
        match self.staged_proof.take() {
            Some(PendingStagedProof::Promoted(promoted)) => Some(promoted),
            other => {
                self.staged_proof = other;
                None
            }
        }
    }

    fn disarm(&mut self) {
        self.disarmed = true;
    }
}

impl Drop for InterruptedProbeGuard {
    fn drop(&mut self) {
        if self.disarmed {
            return;
        }
        let Some(handle) = self
            .runtime
            .clone()
            .or_else(|| tokio::runtime::Handle::try_current().ok())
        else {
            return;
        };
        let db = self.db.clone();
        let running_connection = self.running_connection.take();
        let verifying_meta = self.verifying_meta.take();
        let stager = self.stager.take();
        let pending_promotions = self.pending_promotions.take();
        let staged_proof = self.staged_proof.take();
        let interrupted_message = self.interrupted_message;
        handle.spawn(async move {
            match staged_proof {
                Some(PendingStagedProof::Verified(candidate)) => {
                    if let Some(stager) = stager.as_ref() {
                        stager.discard(candidate).await;
                    }
                    if let Some(meta) = verifying_meta {
                        let _ = finalize_aborted_verifying_meta(
                            &db,
                            meta,
                            interrupted_message.to_owned(),
                        )
                        .await;
                    }
                }
                Some(PendingStagedProof::Promoted(promoted)) => {
                    if let (Some(meta), Some(stager), Some(store)) =
                        (verifying_meta, stager, pending_promotions)
                    {
                        store
                            .push(PendingPromotedReconciliation {
                                meta,
                                interrupted_message,
                                promoted,
                                stager,
                            })
                            .await;
                        let _ = store.reconcile_all(&db).await;
                    }
                }
                None => {
                    if let Some(meta) = verifying_meta {
                        let _ = finalize_aborted_verifying_meta(
                            &db,
                            meta,
                            interrupted_message.to_owned(),
                        )
                        .await;
                    }
                    if let Some((running_revision, conn_row)) = running_connection {
                        let finished_at = format_utc_seconds(db.now());
                        let _ = clear_stale_running_verification_if_revision(
                            &db,
                            running_revision,
                            conn_row,
                            finished_at,
                            interrupted_message,
                        )
                        .await;
                    }
                }
            }
        });
    }
}

async fn clear_stale_running_verification_if_revision(
    db: &OrderUpWriteDb,
    running_revision: i64,
    mut conn_row: StoredProviderConnection,
    finished_at: String,
    message: &str,
) -> Result<(), OrderUpError> {
    conn_row.verification = VerificationState::Failed(VerificationFailure {
        failed_at: finished_at.clone(),
        credential_saved: matches!(conn_row.auth, AuthState::Connected { .. }),
        category: VerificationFailureCategory::Other,
        message: message.to_owned(),
    });
    conn_row.updated_at = finished_at;
    // Revision-guarded cleanup: if a concurrent disconnect or rotation already
    // advanced the connection revision, this returns `Ok(None)` without touching
    // the newer state; if the session merely expired or was interrupted mid-probe,
    // this clears `VerificationState::Running` cleanly.
    let _ = db
        .upsert_provider_connection_if_revision(Some(running_revision), conn_row)
        .await
        .map_err(|e| OrderUpError::Database(e.to_string()))?;
    Ok(())
}

async fn finalize_aborted_verifying_meta(
    db: &OrderUpWriteDb,
    mut meta: order_up_core::provider_onboarding::OnboardingSessionMeta,
    failure_reason: String,
) -> Result<(), OrderUpError> {
    let now_unix = db.now().unix_timestamp();
    meta.updated_at = now_unix.max(meta.updated_at);
    // Let the sole-writer's authoritative clock decide between Failed (still
    // unexpired, e.g. concurrent connection revision conflict) and Expired.
    let failed = PersistedOnboardingSession::Failed {
        meta: meta.clone(),
        reason: failure_reason,
    };
    let marked_failed = db
        .update_onboarding_session_if_unexpired("verifying".to_owned(), failed, None)
        .await
        .map_err(|e| OrderUpError::Database(e.to_string()))?;
    if !marked_failed {
        let expired = PersistedOnboardingSession::Expired { meta };
        let _ = db
            .update_onboarding_session("verifying".to_owned(), expired)
            .await
            .map_err(|e| OrderUpError::Database(e.to_string()))?;
    }
    Ok(())
}

#[cfg(test)]
#[allow(clippy::too_many_arguments)]
async fn submit_onboarding_session(
    db: &OrderUpWriteDb,
    runner: &dyn CommandRunner,
    stager: Arc<dyn CredentialStager>,
    host_mode: ProviderHostMode,
    policy: &AgentPolicy,
    operator: &str,
    session_id: &str,
    req: SubmitOnboardingRequest,
) -> Result<PersistedOnboardingSession, OrderUpError> {
    submit_onboarding_session_with_pending_promotions(
        db,
        runner,
        stager,
        Arc::new(PendingPromotedStore::default()),
        host_mode,
        policy,
        operator,
        session_id,
        req,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn submit_onboarding_session_with_pending_promotions(
    db: &OrderUpWriteDb,
    runner: &dyn CommandRunner,
    stager: Arc<dyn CredentialStager>,
    pending_promotions: Arc<PendingPromotedStore>,
    host_mode: ProviderHostMode,
    policy: &AgentPolicy,
    operator: &str,
    session_id: &str,
    req: SubmitOnboardingRequest,
) -> Result<PersistedOnboardingSession, OrderUpError> {
    let current = get_onboarding_session(db, operator, session_id).await?;
    let now = db.now();
    let now_unix = now.unix_timestamp();
    let now_iso = format_utc_seconds(now);
    let previous_state = current.state_name().to_owned();

    // Verification retries MUST reuse the previously saved credential; reject
    // credential-bearing or staged-replacement retry requests BEFORE claiming
    // the session so the retryable session and active connection stay intact.
    if req.retry_verification {
        if req.api_key.is_some() {
            return Err(OrderUpError::InvalidInput(
                "Verification retry cannot include a new credential; start a new onboarding session to replace credentials."
                    .to_owned(),
            ));
        }
        if req.stage_replacement {
            return Err(OrderUpError::InvalidInput(
                "Verification retry cannot be combined with stage_replacement; start a new onboarding session to replace credentials."
                    .to_owned(),
            ));
        }
    }

    // Enforce Ghost Kitchen remote host-mode restriction BEFORE claiming the
    // session so an awaiting non-operator session created locally cannot be
    // submitted or persist Connected/Failed state after restarting in remote mode.
    if host_mode == ProviderHostMode::GhostKitchenRemote
        && current.meta().provider_id.credential_owner() != CredentialOwner::Operator
    {
        return Err(OrderUpError::Conflict(
            "On Ghost Kitchen remote hosts, connect hosted accounts through Ghost Kitchen Setup."
                .to_owned(),
        ));
    }

    // Reject unsupported provider uses and mechanisms BEFORE claiming the session
    // (defending against both new requests and any previously persisted session rows).
    validate_onboarding_uses(&current.meta().provider_id, &current.meta().uses)?;
    validate_onboarding_mechanism(&current.meta().provider_id, current.meta().mechanism)?;

    // Reject coding verification (or verification retry) BEFORE claiming the
    // session whenever the provider/session does not support coding probes
    // (for example, usage-only or operator Maple browser sessions). Otherwise a
    // usage-only submit with `verify_coding=true` would mutate the connection
    // to Connected and persist an unretryable `credential_saved_failed_verify`.
    if (req.verify_coding || req.retry_verification)
        && (current.meta().provider_id.credential_owner() != CredentialOwner::IsolatedCook
            || !current
                .meta()
                .uses
                .contains(&ConnectionUse::AutonomousCoding))
    {
        return Err(OrderUpError::InvalidInput(format!(
            "Provider '{}' session does not support coding verification; omit verify_coding for usage-only or operator onboarding.",
            current.meta().provider_id.canonical_id()
        )));
    }

    // Validate any supplied API key in memory with locale-independent ASCII rules.
    // The secret value is intentionally never persisted or logged.
    let validated_key: Option<order_up_core::provider_onboarding::ValidatedSecretInput> =
        match req.api_key {
            Some(ref raw_key) => {
                let validated = validate_ascii_api_key(raw_key)
                    .map_err(|err| OrderUpError::InvalidInput(err.to_string()))?;
                if validated.is_empty() {
                    return Err(OrderUpError::InvalidInput(
                        "API key is empty; nothing was saved.".to_owned(),
                    ));
                }
                Some(validated)
            }
            None => None,
        };

    // Enforce mechanism-appropriate completion evidence BEFORE claiming the session:
    // - ApiKey / SetupToken initial submits MUST supply a validated candidate secret.
    // - Native flows (BrowserCallback / DeviceCode / AuthorizeCodePaste) MUST NOT
    //   carry raw API keys and MUST supply observed account completion evidence.
    if !req.retry_verification {
        match current.meta().mechanism {
            AuthMechanismKind::ApiKey | AuthMechanismKind::SetupToken => {
                if validated_key.is_none() {
                    return Err(OrderUpError::InvalidInput(
                        "An API key or setup token is required to complete this onboarding session."
                            .to_owned(),
                    ));
                }
            }
            AuthMechanismKind::BrowserCallback
            | AuthMechanismKind::DeviceCode
            | AuthMechanismKind::AuthorizeCodePaste => {
                if validated_key.is_some() {
                    return Err(OrderUpError::InvalidInput(
                        "Native authentication sessions do not accept raw API keys.".to_owned(),
                    ));
                }
                let has_account_evidence = req
                    .account_label
                    .as_deref()
                    .map(str::trim)
                    .is_some_and(|s| !s.is_empty());
                if !has_account_evidence {
                    return Err(OrderUpError::InvalidInput(
                        "Native authentication completion requires observed account evidence (non-empty account_label)."
                            .to_owned(),
                    ));
                }
            }
            AuthMechanismKind::Unsupported => {
                return Err(OrderUpError::InvalidInput(
                    "Unsupported authentication mechanism.".to_owned(),
                ));
            }
        }
    }

    let (verifying, retry_bound_revision) = if req.retry_verification {
        let retryable = current
            .into_retryable_verification(operator)
            .map_err(map_transition_err)?;
        let bound_rev = retryable.saved_connection_revision();
        let next = retryable
            .retry_verification(operator, now_unix)
            .map_err(map_transition_err)?;
        (next, Some(bound_rev))
    } else {
        let awaiting = current
            .into_awaiting_user(operator, now_unix)
            .map_err(map_transition_err)?;
        let next = awaiting
            .begin_verification(operator, now_unix)
            .map_err(map_transition_err)?;
        (next, None)
    };

    let verifying_persisted = verifying.snapshot();
    let claimed = db
        .update_onboarding_session_if_unexpired(previous_state, verifying_persisted, None)
        .await
        .map_err(|e| OrderUpError::Database(e.to_string()))?;
    if !claimed {
        return Err(OrderUpError::Conflict(
            "Onboarding session expired or already transitioned concurrently.".to_owned(),
        ));
    }

    let provider_id = verifying.meta().provider_id.clone();
    let mechanism = verifying.meta().mechanism;
    let verifying_meta = verifying.meta().clone();
    let mut probe_guard = InterruptedProbeGuard::for_verifying_session(
        db.clone(),
        verifying_meta.clone(),
        Arc::clone(&stager),
        Arc::clone(&pending_promotions),
    );
    let should_verify_coding = req.verify_coding
        || req.retry_verification
        || (verifying
            .meta()
            .uses
            .contains(&ConnectionUse::AutonomousCoding)
            && provider_id.credential_owner() == CredentialOwner::IsolatedCook
            && (mechanism == AuthMechanismKind::DeviceCode
                || policy.providers.contains_key(&provider_id.canonical_id())));

    let existing_conn = db
        .read_handle()
        .get_provider_connection(provider_id.clone())
        .await?;

    // Retry verification is strictly bound to the exact saved connection revision
    // produced when this session saved its credential; never reuse a newer
    // connection revision or overwrite a subsequent disconnect/rotation.
    if let Some(bound_rev_opt) = retry_bound_revision {
        let Some(bound_rev) = bound_rev_opt else {
            let reason =
                "Verification retry has no bound connection revision; start a new onboarding session."
                    .to_owned();
            let failed: PersistedOnboardingSession = verifying
                .mark_failed(reason.clone(), db.now().unix_timestamp())
                .into();
            commit_terminal_session_state(db, "verifying", failed).await?;
            probe_guard.disarm();
            return Err(OrderUpError::Conflict(reason));
        };
        let Some(mut conn_row) = existing_conn else {
            let reason =
                "Provider connection was removed since credentials were saved; start a new onboarding session."
                    .to_owned();
            let failed: PersistedOnboardingSession = verifying
                .mark_failed(reason.clone(), db.now().unix_timestamp())
                .into();
            commit_terminal_session_state(db, "verifying", failed).await?;
            probe_guard.disarm();
            return Err(OrderUpError::Conflict(reason));
        };
        if conn_row.revision != bound_rev || !matches!(conn_row.auth, AuthState::Connected { .. }) {
            let reason =
                "Provider connection changed or was disconnected since credentials were saved; start a new onboarding session."
                    .to_owned();
            let failed: PersistedOnboardingSession = verifying
                .mark_failed(reason.clone(), db.now().unix_timestamp())
                .into();
            commit_terminal_session_state(db, "verifying", failed).await?;
            probe_guard.disarm();
            return Err(OrderUpError::Conflict(reason));
        }

        let preserved_label = match &conn_row.auth {
            AuthState::Connected { account_label, .. } => account_label.clone(),
            _ => None,
        };
        let (cmd, model) =
            match prepare_probe(host_mode, policy, &provider_id, req.model.as_deref()) {
                Ok(pair) => pair,
                Err(err) => {
                    let failure = VerificationFailure {
                        failed_at: format_utc_seconds(db.now()),
                        credential_saved: true,
                        category: VerificationFailureCategory::Other,
                        message: sanitize_failure_reason(
                            "Credential saved; verification failed",
                            &err,
                        ),
                    };
                    conn_row.verification = VerificationState::Failed(failure.clone());
                    conn_row.updated_at = format_utc_seconds(db.now());
                    let final_persisted: PersistedOnboardingSession = verifying
                        .mark_verification_failed(
                            failure,
                            Some(bound_rev + 1),
                            db.now().unix_timestamp(),
                        )
                        .into();
                    let finalized = db
                        .finalize_onboarding_activation(
                            "verifying".to_owned(),
                            final_persisted.clone(),
                            Some(bound_rev),
                            conn_row,
                            None,
                        )
                        .await
                        .map_err(|e| OrderUpError::Database(e.to_string()))?;
                    if finalized.is_none() {
                        finalize_aborted_verifying_meta(
                        db,
                        verifying_meta,
                        "Onboarding session expired or provider connection changed during retry."
                            .to_owned(),
                    )
                    .await?;
                        probe_guard.disarm();
                        return Err(OrderUpError::Conflict(
                        "Onboarding session expired or provider connection changed concurrently."
                            .to_owned(),
                    ));
                    }
                    probe_guard.disarm();
                    return Ok(final_persisted);
                }
            };

        let started_at = format_utc_seconds(db.now());
        conn_row.verification = VerificationState::Running {
            started_at: started_at.clone(),
        };
        conn_row.updated_at = started_at;
        let Some(running_revision) = db
            .save_onboarding_connection_if_unexpired(
                session_id.to_owned(),
                operator.to_owned(),
                "verifying".to_owned(),
                Some(bound_rev),
                conn_row.clone(),
                None,
            )
            .await
            .map_err(|e| OrderUpError::Database(e.to_string()))?
        else {
            finalize_aborted_verifying_meta(
                db,
                verifying_meta,
                "Provider connection changed or session expired before verification retry started."
                    .to_owned(),
            )
            .await?;
            probe_guard.disarm();
            return Err(OrderUpError::Conflict(
                "Onboarding session expired or provider connection changed concurrently."
                    .to_owned(),
            ));
        };
        probe_guard.track_running_connection(running_revision, conn_row.clone());

        let (verification, finished_at) = execute_probe_command(db, runner, cmd, model).await;
        conn_row.verification = verification.clone();
        conn_row.updated_at = finished_at.clone();
        let final_persisted: PersistedOnboardingSession = match verification {
            VerificationState::Passed { verified_at, .. } => verifying
                .mark_verified(verified_at, preserved_label, db.now().unix_timestamp())
                .into(),
            VerificationState::Failed(failure) => verifying
                .mark_verification_failed(
                    failure,
                    Some(running_revision + 1),
                    db.now().unix_timestamp(),
                )
                .into(),
            _ => verifying
                .mark_failed(
                    "Verification ended in an unexpected state.".to_owned(),
                    db.now().unix_timestamp(),
                )
                .into(),
        };
        let finalized = db
            .finalize_onboarding_activation(
                "verifying".to_owned(),
                final_persisted.clone(),
                Some(running_revision),
                conn_row.clone(),
                None,
            )
            .await
            .map_err(|e| OrderUpError::Database(e.to_string()))?;
        if finalized.is_none() {
            finalize_aborted_verifying_meta(
                db,
                verifying_meta,
                "Provider connection changed or session expired during verification retry."
                    .to_owned(),
            )
            .await?;
            clear_stale_running_verification_if_revision(
                db,
                running_revision,
                conn_row,
                finished_at,
                "Credential saved; onboarding session expired before verification completed. Retry verification.",
            )
            .await?;
            probe_guard.disarm();
            return Err(OrderUpError::Conflict(
                "Onboarding session expired or provider connection changed concurrently during verification retry."
                    .to_owned(),
            ));
        }
        probe_guard.disarm();
        return Ok(final_persisted);
    }

    let expected_conn_revision = existing_conn.as_ref().map(|c| c.revision);

    // Staged replacement: ONLY allowed when an isolated CredentialStager can
    // probe the candidate secret itself before activation. Never fall back to
    // probing the existing credential.
    if req.stage_replacement {
        match stager.replacement_behavior(&provider_id, mechanism) {
            ReplacementBehavior::InPlaceReplacementRequired(info) => {
                let failed: PersistedOnboardingSession = verifying
                    .mark_failed(info.disclosure.clone(), db.now().unix_timestamp())
                    .into();
                commit_terminal_session_state(db, "verifying", failed).await?;
                probe_guard.disarm();
                return Err(OrderUpError::Conflict(info.disclosure));
            }
            ReplacementBehavior::StagedVerifiedBeforeActivate(_) => {
                let Some(candidate_secret) = validated_key.as_ref().map(|k| k.expose_secret())
                else {
                    let msg =
                        "Staged replacement requires submitting a candidate credential.".to_owned();
                    let failed: PersistedOnboardingSession = verifying
                        .mark_failed(msg.clone(), db.now().unix_timestamp())
                        .into();
                    commit_terminal_session_state(db, "verifying", failed).await?;
                    probe_guard.disarm();
                    return Err(OrderUpError::InvalidInput(msg));
                };
                match stager
                    .stage_and_verify(&provider_id, candidate_secret, req.model.as_deref())
                    .await
                {
                    Ok(StagedCandidateOutcome::Passed(candidate)) => {
                        let verified_at = candidate.verified_at().to_owned();
                        let verified_model = candidate.model().map(ToOwned::to_owned);
                        // Transfer linear proof ownership into `probe_guard` BEFORE awaiting
                        // SQLite so dropping this future mid-await automatically discards the
                        // staged candidate.
                        probe_guard.hold_verified_candidate(candidate);

                        // Phase 1: Confirm session ownership, expiry (against writer
                        // clock), and monotonic connection revision BEFORE promoting.
                        // Never return early through `?` before consuming `candidate`.
                        match db
                            .check_onboarding_ready_for_promotion(
                                session_id.to_owned(),
                                operator.to_owned(),
                                "verifying".to_owned(),
                                provider_id.clone(),
                                expected_conn_revision,
                                None,
                            )
                            .await
                        {
                            Ok(true) => {}
                            Ok(false) => {
                                if let Some(candidate) = probe_guard.take_verified_candidate() {
                                    discard_cancellation_safe(Arc::clone(&stager), candidate).await;
                                }
                                finalize_aborted_verifying_meta(
                                    db,
                                    verifying_meta,
                                    "Provider connection changed or session expired before promotion; staged credential was discarded."
                                        .to_owned(),
                                )
                                .await?;
                                probe_guard.disarm();
                                return Err(OrderUpError::Conflict(
                                    "Onboarding session expired or provider connection changed concurrently; staged credential was discarded.".to_owned(),
                                ));
                            }
                            Err(db_err) => {
                                if let Some(candidate) = probe_guard.take_verified_candidate() {
                                    discard_cancellation_safe(Arc::clone(&stager), candidate).await;
                                }
                                let _ = finalize_aborted_verifying_meta(
                                    db,
                                    verifying_meta,
                                    "State persistence error before promotion; staged credential was discarded."
                                        .to_owned(),
                                )
                                .await;
                                probe_guard.disarm();
                                return Err(OrderUpError::Database(db_err.to_string()));
                            }
                        }

                        // Phase 2: Consume the linear VerifiedStagedCandidate proof to
                        // promote BEFORE marking DB Ready/Connected/Passed, obtaining a
                        // recoverable PromotedStagedCandidate rollback proof. Executed
                        // inside a detached task so caller cancellation mid-promote
                        // hands any produced proof straight to `pending_promotions`.
                        let Some(candidate) = probe_guard.take_verified_candidate() else {
                            return Err(OrderUpError::InvalidData(
                                "Verified staged credential proof was missing before promotion."
                                    .to_owned(),
                            ));
                        };
                        let handoff = match promote_cancellation_safe(
                            db,
                            Arc::clone(&stager),
                            candidate,
                            Arc::clone(&pending_promotions),
                            verifying_meta.clone(),
                            "Credential saved; verification probe was interrupted before completing. Retry verification.",
                        )
                        .await
                        {
                            Ok(handoff) => handoff,
                            Err(err) => {
                                let sanitized_reason = sanitize_failure_reason(
                                    "Staged credential promotion failed; prior working connection was retained",
                                    &err,
                                );
                                let failed: PersistedOnboardingSession = verifying
                                    .mark_failed(sanitized_reason, db.now().unix_timestamp())
                                    .into();
                                commit_terminal_session_state(db, "verifying", failed).await?;
                                probe_guard.disarm();
                                return Err(sanitize_broker_error(
                                    "Staged credential promotion failed; prior working connection was retained",
                                    &err,
                                ));
                            }
                        };
                        // Synchronously transfer promoted proof ownership from the
                        // drop-guarded handoff envelope directly into `probe_guard`
                        // before awaiting SQLite finalization (zero await points in between).
                        probe_guard.claim_promoted_handoff(handoff);

                        // Phase 3: Atomically commit Ready + Connected + Passed guarded
                        // by writer clock expiry and monotonic revision. Never return
                        // early through `?` before committing or rolling back `promoted`.
                        let mut conn_row =
                            existing_conn.unwrap_or_else(|| StoredProviderConnection {
                                provider_id: provider_id.clone(),
                                owner: provider_id.credential_owner(),
                                install: InstallState::Ready {
                                    adapter_version: None,
                                    native_version: None,
                                },
                                auth: AuthState::Missing,
                                verification: VerificationState::NeverChecked,
                                usage: UsageState::Unsupported { reason: None },
                                enrollment: EnrollmentState::Disabled,
                                updated_at: now_iso.clone(),
                                revision: 0,
                            });
                        reset_usage_if_account_changed(&mut conn_row, req.account_label.as_deref());
                        conn_row.auth = AuthState::Connected {
                            account_label: req.account_label.clone(),
                            auth_method: Some(mechanism.as_str().to_owned()),
                        };
                        conn_row.verification = VerificationState::Passed {
                            verified_at: verified_at.clone(),
                            model: verified_model,
                        };
                        let finalize_now = db.now();
                        conn_row.updated_at = format_utc_seconds(finalize_now);
                        let final_persisted: PersistedOnboardingSession = verifying
                            .mark_verified(
                                verified_at,
                                req.account_label,
                                finalize_now.unix_timestamp(),
                            )
                            .into();
                        match db
                            .finalize_onboarding_activation(
                                "verifying".to_owned(),
                                final_persisted.clone(),
                                expected_conn_revision,
                                conn_row,
                                None,
                            )
                            .await
                        {
                            Ok(Some(_)) => {
                                let promoted = probe_guard.take_promoted_candidate();
                                // SQLite durably committed Ready; disarm before the
                                // cancellation-safe detached commit finishes so a caller
                                // abort mid-commit never triggers spurious rollback.
                                probe_guard.disarm();
                                if let Some(promoted) = promoted {
                                    commit_promotion_cancellation_safe(
                                        Arc::clone(&stager),
                                        promoted,
                                    )
                                    .await;
                                }
                                return Ok(final_persisted);
                            }
                            Ok(None) => {
                                let conflict_msg = match probe_guard.take_promoted_candidate() {
                                    Some(promoted) => match rollback_promotion_cancellation_safe(
                                        Arc::clone(&stager),
                                        promoted,
                                        Arc::clone(&pending_promotions),
                                        verifying_meta.clone(),
                                        "Onboarding session expired or provider connection changed concurrently after promotion; retrying rollback.",
                                    )
                                    .await
                                    {
                                        Ok(()) => {
                                            "Onboarding session expired or provider connection changed concurrently; staged credential promotion was rolled back and the prior credential remains active."
                                                .to_owned()
                                        }
                                        Err(rb_err) => sanitize_failure_reason(
                                            "Onboarding session expired or provider connection changed concurrently after promotion and rollback failed; rollback recovery queued; inspect provider status and re-verify",
                                            &rb_err,
                                        ),
                                    },
                                    None => {
                                        "Onboarding session expired or provider connection changed concurrently."
                                            .to_owned()
                                    }
                                };
                                finalize_aborted_verifying_meta(
                                    db,
                                    verifying_meta,
                                    conflict_msg.clone(),
                                )
                                .await?;
                                probe_guard.disarm();
                                return Err(OrderUpError::Conflict(conflict_msg));
                            }
                            Err(_db_err) => {
                                let err_msg = match probe_guard.take_promoted_candidate() {
                                    Some(promoted) => match rollback_promotion_cancellation_safe(
                                        Arc::clone(&stager),
                                        promoted,
                                        Arc::clone(&pending_promotions),
                                        verifying_meta.clone(),
                                        "State persistence error during staged activation; retrying rollback.",
                                    )
                                    .await
                                    {
                                        Ok(()) => {
                                            "State persistence error during staged activation; staged credential promotion was rolled back and the prior credential remains active."
                                                .to_owned()
                                        }
                                        Err(rb_err) => sanitize_failure_reason(
                                            "State persistence error after staged promotion and rollback failed; rollback recovery queued; inspect provider status and re-verify",
                                            &rb_err,
                                        ),
                                    },
                                    None => {
                                        "State persistence error during staged activation."
                                            .to_owned()
                                    }
                                };
                                let _ = finalize_aborted_verifying_meta(
                                    db,
                                    verifying_meta,
                                    err_msg.clone(),
                                )
                                .await;
                                probe_guard.disarm();
                                return Err(OrderUpError::Database(err_msg));
                            }
                        }
                    }
                    Ok(StagedCandidateOutcome::Failed(failure)) => {
                        let summary = sanitize_verification_category_summary(failure.category);
                        let final_persisted: PersistedOnboardingSession = verifying
                            .mark_failed(
                                format!(
                                    "Replacement verification failed ({:?}); prior working connection was retained: {summary}.",
                                    failure.category
                                ),
                                db.now().unix_timestamp(),
                            )
                            .into();
                        let updated = db
                            .update_onboarding_session_if_unexpired(
                                "verifying".to_owned(),
                                final_persisted.clone(),
                                None,
                            )
                            .await
                            .map_err(|e| OrderUpError::Database(e.to_string()))?;
                        if !updated {
                            finalize_aborted_verifying_meta(
                                db,
                                verifying_meta,
                                "Onboarding session expired or changed concurrently.".to_owned(),
                            )
                            .await?;
                            probe_guard.disarm();
                            return Err(OrderUpError::Conflict(
                                "Onboarding session expired or changed concurrently.".to_owned(),
                            ));
                        }
                        probe_guard.disarm();
                        return Ok(final_persisted);
                    }
                    Err(err) => {
                        let sanitized_reason = sanitize_failure_reason(
                            "Replacement verification failed; prior working connection was retained",
                            &err,
                        );
                        let final_persisted: PersistedOnboardingSession = verifying
                            .mark_failed(sanitized_reason, db.now().unix_timestamp())
                            .into();
                        commit_terminal_session_state(db, "verifying", final_persisted).await?;
                        probe_guard.disarm();
                        return Err(sanitize_broker_error(
                            "Replacement verification failed; prior working connection was retained",
                            &err,
                        ));
                    }
                }
            }
        }
    }

    // If an in-band credential was submitted for ordinary (non-staged) onboarding
    // or replacement, install it through the authorized credential writer BEFORE
    // persisting Connected or running any verification probe. Hosts without a
    // credential writer fail closed so an existing credential on disk can never
    // mask an invalid replacement.
    if let Some(ref candidate_key) = validated_key {
        let ready_to_install = db
            .check_onboarding_ready_for_promotion(
                session_id.to_owned(),
                operator.to_owned(),
                "verifying".to_owned(),
                provider_id.clone(),
                expected_conn_revision,
                None,
            )
            .await
            .map_err(|e| OrderUpError::Database(e.to_string()))?;
        if !ready_to_install {
            finalize_aborted_verifying_meta(
                db,
                verifying_meta,
                "Onboarding session expired or provider connection changed concurrently before credential installation."
                    .to_owned(),
            )
            .await?;
            probe_guard.disarm();
            return Err(OrderUpError::Conflict(
                "Onboarding session expired or provider connection changed concurrently."
                    .to_owned(),
            ));
        }
        if let Err(err) = stager
            .install_in_place(&provider_id, candidate_key.expose_secret())
            .await
        {
            let sanitized_reason = sanitize_failure_reason(
                "Credential installation failed; existing connection was not modified",
                &err,
            );
            let failed: PersistedOnboardingSession = verifying
                .mark_failed(sanitized_reason, db.now().unix_timestamp())
                .into();
            commit_terminal_session_state(db, "verifying", failed).await?;
            probe_guard.disarm();
            return Err(sanitize_broker_error(
                "Credential installation failed; existing connection was not modified",
                &err,
            ));
        }
    }

    let mut conn_row = existing_conn.unwrap_or_else(|| StoredProviderConnection {
        provider_id: provider_id.clone(),
        owner: provider_id.credential_owner(),
        install: InstallState::Ready {
            adapter_version: None,
            native_version: None,
        },
        auth: AuthState::Missing,
        verification: VerificationState::NeverChecked,
        usage: UsageState::Unsupported { reason: None },
        enrollment: EnrollmentState::Disabled,
        updated_at: now_iso.clone(),
        revision: 0,
    });
    reset_usage_if_account_changed(&mut conn_row, req.account_label.as_deref());
    conn_row.auth = AuthState::Connected {
        account_label: req.account_label.clone(),
        auth_method: Some(mechanism.as_str().to_owned()),
    };
    conn_row.updated_at = now_iso.clone();

    if !should_verify_coding {
        // Usage-only or interactive onboarding completes atomically without any
        // model turn, guarded by both connection revision and writer clock expiry.
        let finalize_now = db.now();
        let final_persisted: PersistedOnboardingSession = verifying
            .mark_verified(now_iso, req.account_label, finalize_now.unix_timestamp())
            .into();
        let finalized = db
            .finalize_onboarding_activation(
                "verifying".to_owned(),
                final_persisted.clone(),
                expected_conn_revision,
                conn_row,
                None,
            )
            .await
            .map_err(|e| OrderUpError::Database(e.to_string()))?;
        if finalized.is_none() {
            finalize_aborted_verifying_meta(
                db,
                verifying_meta,
                "Onboarding session expired or provider connection changed concurrently."
                    .to_owned(),
            )
            .await?;
            probe_guard.disarm();
            return Err(OrderUpError::Conflict(
                "Onboarding session expired or provider connection changed concurrently."
                    .to_owned(),
            ));
        }
        probe_guard.disarm();
        return Ok(final_persisted);
    }

    // Prepare the probe command first so any configuration error commits
    // `CredentialSavedFailedVerify` cleanly in one atomic writer transaction.
    let (cmd, model) = match prepare_probe(host_mode, policy, &provider_id, req.model.as_deref()) {
        Ok(pair) => pair,
        Err(err) => {
            let failure = VerificationFailure {
                failed_at: format_utc_seconds(db.now()),
                credential_saved: true,
                category: VerificationFailureCategory::Other,
                message: sanitize_failure_reason("Credential saved; verification failed", &err),
            };
            let next_rev = expected_conn_revision.map_or(1, |r| r + 1);
            conn_row.verification = VerificationState::Failed(failure.clone());
            conn_row.updated_at = format_utc_seconds(db.now());
            let final_persisted: PersistedOnboardingSession = verifying
                .mark_verification_failed(failure, Some(next_rev), db.now().unix_timestamp())
                .into();
            let finalized = db
                .finalize_onboarding_activation(
                    "verifying".to_owned(),
                    final_persisted.clone(),
                    expected_conn_revision,
                    conn_row,
                    None,
                )
                .await
                .map_err(|e| OrderUpError::Database(e.to_string()))?;
            if finalized.is_none() {
                finalize_aborted_verifying_meta(
                    db,
                    verifying_meta,
                    "Onboarding session expired or provider connection changed concurrently."
                        .to_owned(),
                )
                .await?;
                probe_guard.disarm();
                return Err(OrderUpError::Conflict(
                    "Onboarding session expired or provider connection changed concurrently."
                        .to_owned(),
                ));
            }
            probe_guard.disarm();
            return Ok(final_persisted);
        }
    };

    // Atomically verify session validity against the writer's clock AND save
    // `Connected + Running` in ONE SQLite writer transaction so an expired
    // session can never persist credentials or launch a probe.
    let started_at = format_utc_seconds(db.now());
    conn_row.verification = VerificationState::Running {
        started_at: started_at.clone(),
    };
    conn_row.updated_at = started_at;
    let Some(running_revision) = db
        .save_onboarding_connection_if_unexpired(
            session_id.to_owned(),
            operator.to_owned(),
            "verifying".to_owned(),
            expected_conn_revision,
            conn_row.clone(),
            None,
        )
        .await
        .map_err(|e| OrderUpError::Database(e.to_string()))?
    else {
        finalize_aborted_verifying_meta(
            db,
            verifying_meta,
            "Onboarding session expired or provider connection changed concurrently before credentials could be saved."
                .to_owned(),
        )
        .await?;
        probe_guard.disarm();
        return Err(OrderUpError::Conflict(
            "Onboarding session expired or provider connection changed concurrently.".to_owned(),
        ));
    };
    probe_guard.track_running_connection(running_revision, conn_row.clone());

    let (verification, finished_at) = execute_probe_command(db, runner, cmd, model).await;
    conn_row.verification = verification.clone();
    conn_row.updated_at = finished_at.clone();
    let final_persisted: PersistedOnboardingSession = match verification {
        VerificationState::Passed { verified_at, .. } => verifying
            .mark_verified(verified_at, req.account_label, db.now().unix_timestamp())
            .into(),
        VerificationState::Failed(failure) => verifying
            .mark_verification_failed(
                failure,
                Some(running_revision + 1),
                db.now().unix_timestamp(),
            )
            .into(),
        _ => verifying
            .mark_failed(
                "Verification ended in an unexpected state.".to_owned(),
                db.now().unix_timestamp(),
            )
            .into(),
    };

    // Atomically commit BOTH the probe outcome and session finalization guarded
    // by `running_revision` and the writer's authoritative clock.
    let finalized = db
        .finalize_onboarding_activation(
            "verifying".to_owned(),
            final_persisted.clone(),
            Some(running_revision),
            conn_row.clone(),
            None,
        )
        .await
        .map_err(|e| OrderUpError::Database(e.to_string()))?;
    if finalized.is_none() {
        finalize_aborted_verifying_meta(
            db,
            verifying_meta,
            "Provider connection changed or session expired during verification; probe result was discarded."
                .to_owned(),
        )
        .await?;
        clear_stale_running_verification_if_revision(
            db,
            running_revision,
            conn_row,
            finished_at,
            "Credential saved; onboarding session expired before verification completed. Retry verification.",
        )
        .await?;
        probe_guard.disarm();
        return Err(OrderUpError::Conflict(
            "Provider connection changed or onboarding session expired during verification; probe result was discarded."
                .to_owned(),
        ));
    }

    probe_guard.disarm();
    Ok(final_persisted)
}

/// Clears cached usage whenever a usage-capable provider is connected or
/// replaced and the new account cannot be proven identical to the previous one
/// (including transitions from or to an unlabeled account, and regardless of
/// whether the stored SQLite placeholder was `Unsupported`).
fn reset_usage_if_account_changed(
    conn_row: &mut StoredProviderConnection,
    next_account_label: Option<&str>,
) {
    let supports_usage =
        supported_uses_for(&conn_row.provider_id).contains(&ConnectionUse::UsageReporting);
    if !supports_usage {
        return;
    }
    let prev_label = match &conn_row.auth {
        AuthState::Connected { account_label, .. } => account_label.as_deref(),
        _ => None,
    };
    let proven_same = match (&conn_row.auth, prev_label, next_account_label) {
        (AuthState::Connected { .. }, Some(prev), Some(next)) => {
            prev.trim().eq_ignore_ascii_case(next.trim())
        }
        _ => false,
    };
    if !proven_same {
        conn_row.usage = UsageState::Unavailable {
            reason: "Account changed; waiting for a fresh usage observation.".to_owned(),
        };
    }
}

fn upstream_revocation_for(provider_id: &ProviderInstanceId) -> UpstreamRevocationMode {
    let slug = provider_id.base_slug().as_str();
    match (provider_id.credential_owner(), slug) {
        (CredentialOwner::IsolatedCook, "maple") => {
            UpstreamRevocationMode::ProviderDashboardRequired(ProviderDashboardRevocation {
                dashboard_hint:
                    "Delete the provider's configured credentialFile under /var/lib/order-up-cook/home on the builder host if you want the API key removed from disk, and revoke the inference API key in the Maple dashboard if needed."
                        .to_owned(),
            })
        }
        (CredentialOwner::IsolatedCook, "openrouter") => {
            UpstreamRevocationMode::ProviderDashboardRequired(ProviderDashboardRevocation {
                dashboard_hint:
                    "Delete the provider's configured credentialFile under /var/lib/order-up-cook/home on the builder host if you want the API key removed from disk, and revoke the API key in the OpenRouter Keys dashboard."
                        .to_owned(),
            })
        }
        (CredentialOwner::IsolatedCook, "claude") => {
            UpstreamRevocationMode::ProviderDashboardRequired(ProviderDashboardRevocation {
                dashboard_hint:
                    "Delete the provider's configured credentialFile under /var/lib/order-up-cook/home (default: claude-setup-token) on the builder host if you want the setup token removed from disk, and revoke it in the Anthropic Console if needed."
                        .to_owned(),
            })
        }
        (CredentialOwner::IsolatedCook, "gemini") => {
            UpstreamRevocationMode::ProviderDashboardRequired(ProviderDashboardRevocation {
                dashboard_hint:
                    "Delete the provider's configured credentialFile under /var/lib/order-up-cook/home on the builder host if you want the API key removed from disk, and revoke the API key in Google AI Studio if needed."
                        .to_owned(),
            })
        }
        (CredentialOwner::IsolatedCook, "antigravity") => {
            UpstreamRevocationMode::ProviderDashboardRequired(ProviderDashboardRevocation {
                dashboard_hint:
                    "Remove only this provider's Antigravity Google sign-in state under /var/lib/order-up-cook/home (without deleting shared cook directories) on the builder host if you want it cleared from disk, and revoke the Google account grant in Google Account security settings if needed."
                        .to_owned(),
            })
        }
        (CredentialOwner::IsolatedCook, "codex") => UpstreamRevocationMode::LocalSessionOnly,
        (CredentialOwner::IsolatedCook, _) => {
            UpstreamRevocationMode::ProviderDashboardRequired(ProviderDashboardRevocation {
                dashboard_hint:
                    "Delete this provider's configured credentialFile or provider-specific sign-in state under /var/lib/order-up-cook/home (without deleting shared cook directories) on the builder host if you want it removed from disk, and revoke any upstream token or API key in the provider dashboard if needed."
                        .to_owned(),
            })
        }
        (CredentialOwner::Operator, "maple") => {
            UpstreamRevocationMode::ProviderDashboardRequired(ProviderDashboardRevocation {
                dashboard_hint:
                    "Revoke connected sessions or API keys in the Maple dashboard if needed."
                        .to_owned(),
            })
        }
        (CredentialOwner::Operator, "openrouter") => {
            UpstreamRevocationMode::ProviderDashboardRequired(ProviderDashboardRevocation {
                dashboard_hint:
                    "Remove the operator API key locally (for example, from your OpenRouter key file or environment) and revoke the API key in the OpenRouter Keys dashboard."
                        .to_owned(),
            })
        }
        (CredentialOwner::Operator, "gemini") => {
            UpstreamRevocationMode::ProviderDashboardRequired(ProviderDashboardRevocation {
                dashboard_hint:
                    "Remove the operator API key locally and revoke the API key in Google AI Studio if needed."
                        .to_owned(),
            })
        }
        (CredentialOwner::Operator, "claude") => {
            UpstreamRevocationMode::ProviderDashboardRequired(ProviderDashboardRevocation {
                dashboard_hint:
                    "Remove any local Claude CLI session or setup token and revoke long-lived tokens in the Anthropic Console if needed."
                        .to_owned(),
            })
        }
        _ => UpstreamRevocationMode::LocalSessionOnly,
    }
}

/// Disconnects a provider connection while coordinating atomically with active
/// executing runs, disabling future autonomous dispatch in `settings('agents')`
/// for isolated cook providers, invoking `maple logout` for local operator Maple
/// sessions, and disclosing exact local vs upstream revocation boundaries.
pub(crate) async fn disconnect_provider(
    db: &OrderUpWriteDb,
    runner: &dyn CommandRunner,
    host_mode: ProviderHostMode,
    provider_id: &ProviderInstanceId,
    req: DisconnectProviderRequest,
) -> Result<ProviderDisconnectOutcome, OrderUpError> {
    let owner = provider_id.credential_owner();
    let canonical = provider_id.canonical_id();
    if host_mode == ProviderHostMode::GhostKitchenRemote && owner != CredentialOwner::Operator {
        return Err(OrderUpError::Conflict(
            "This host runs in Ghost Kitchen remote mode; disconnect hosted accounts in Ghost Kitchen Setup."
                .to_owned(),
        ));
    }

    let supported = supported_uses_for(provider_id);
    if !req.uses.is_empty() {
        let supported_set: BTreeSet<ConnectionUse> = supported.iter().copied().collect();
        let requested_set: BTreeSet<ConnectionUse> = req.uses.into_iter().collect();
        if let Some(unsupported) = requested_set
            .iter()
            .find(|u| !supported_set.contains(u))
            .copied()
        {
            return Err(OrderUpError::InvalidInput(format!(
                "Provider '{canonical}' does not support disconnecting use '{unsupported:?}'; supported uses: {supported:?}."
            )));
        }
        if requested_set != supported_set {
            return Err(OrderUpError::InvalidInput(format!(
                "Partial disconnect is not supported for '{canonical}': disconnecting clears the shared credential covering all supported uses ({supported:?}). Omit `uses` or specify all supported uses."
            )));
        }
    }
    let uses = supported;

    let is_isolated_cook = owner == CredentialOwner::IsolatedCook;
    let now_iso = format_utc_seconds(db.now());
    let existing = db
        .read_handle()
        .get_provider_connection(provider_id.clone())
        .await?;
    let next_usage = match existing.as_ref().map(|r| &r.usage) {
        Some(UsageState::Unsupported { reason }) => UsageState::Unsupported {
            reason: reason.clone(),
        },
        None if is_isolated_cook => UsageState::Unsupported { reason: None },
        _ => UsageState::NeedsAuthorization {
            reason: "Disconnected; reconnect to resume usage reporting.".to_owned(),
        },
    };
    let mut record = existing.unwrap_or_else(|| StoredProviderConnection {
        provider_id: provider_id.clone(),
        owner,
        install: InstallState::Ready {
            adapter_version: None,
            native_version: None,
        },
        auth: AuthState::Missing,
        verification: VerificationState::NeverChecked,
        usage: next_usage.clone(),
        enrollment: EnrollmentState::Disabled,
        updated_at: now_iso.clone(),
        revision: 0,
    });
    record.auth = AuthState::Missing;
    record.verification = VerificationState::NeverChecked;
    record.usage = next_usage.clone();
    record.enrollment = EnrollmentState::Disabled;
    record.updated_at = now_iso.clone();

    // Check active runs, durably disable dispatch in settings('agents') for
    // isolated cook providers, and persist the disconnected connection record
    // in ONE atomic SQLite writer transaction so no new run can start on this
    // provider between the active-run check and disconnect.
    let (active_runs_in_flight, disables_future_jobs) = match db
        .disconnect_provider_atomic(record, is_isolated_cook, req.force, is_isolated_cook)
        .await
        .map_err(|e| OrderUpError::Database(e.to_string()))?
    {
        DisconnectDbOutcome::BlockedByActiveRuns(DisconnectBlocked { executing_count }) => {
            return Err(OrderUpError::Conflict(format!(
                "Cannot disconnect '{canonical}': {executing_count} active run(s) are currently executing. Wait for active runs to finish or retry with force=true to disable future dispatch immediately (in-flight runs are not automatically cancelled)."
            )));
        }
        DisconnectDbOutcome::Disconnected(DisconnectCommitted {
            executing_runs_in_flight,
            dispatch_disabled,
        }) => (executing_runs_in_flight, dispatch_disabled),
    };

    // Actually remove the native local Maple operator session on local builders
    // instead of claiming removal without invoking `maple logout`.
    let mut local_credentials_removed = false;
    if host_mode == ProviderHostMode::LocalBuilder
        && owner == CredentialOwner::Operator
        && provider_id.base_slug().as_str() == "maple"
    {
        let maple_bin = std::env::var("ORDER_UP_MAPLE_BIN")
            .ok()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| DEFAULT_MAPLE_BIN.to_owned());
        if let Ok(out) = runner
            .run(
                CommandSpec::new(maple_bin, vec!["logout".to_owned()])
                    .with_timeout(Duration::from_secs(30)),
            )
            .await
        {
            if out.success() {
                local_credentials_removed = true;
            }
        }
    }

    let isolated_cook_unchanged = !is_isolated_cook;
    let upstream_revocation = upstream_revocation_for(provider_id);
    let in_flight_note = if active_runs_in_flight > 0 {
        format!(
            " {active_runs_in_flight} in-flight executing run(s) were not cancelled and may finish normally."
        )
    } else {
        String::new()
    };
    let disclosure = match (&upstream_revocation, is_isolated_cook) {
        (UpstreamRevocationMode::ProviderDashboardRequired(rev), true) => format!(
            "Disabled future autonomous dispatch for '{canonical}' and cleared Order Up connection state (isolated cook credential files on disk are not deleted by order-up-server).{in_flight_note} {}",
            rev.dashboard_hint
        ),
        (UpstreamRevocationMode::ProviderDashboardRequired(rev), false) => {
            if local_credentials_removed {
                format!(
                    "Removed local operator session and cleared connection state for '{canonical}'; isolated cook credentials were untouched. {}",
                    rev.dashboard_hint
                )
            } else if provider_id.base_slug().as_str() == "maple" {
                format!(
                    "Cleared Order Up operator connection state for '{canonical}' (run the native client logout locally if a session remains on disk); isolated cook credentials were untouched. {}",
                    rev.dashboard_hint
                )
            } else {
                format!(
                    "Cleared Order Up operator connection state for '{canonical}' (local operator credentials or key files on disk are not deleted by order-up-server); isolated cook credentials were untouched. {}",
                    rev.dashboard_hint
                )
            }
        }
        (UpstreamRevocationMode::LocalSessionOnly, true) => {
            if provider_id.base_slug().as_str() == "codex" {
                format!(
                    "Disabled future autonomous dispatch for '{canonical}' and cleared Order Up connection state (isolated cook session state on disk is not deleted by order-up-server; run the isolated codex launcher `logout` command on the builder host if you want to sign out locally).{in_flight_note}"
                )
            } else {
                format!(
                    "Disabled future autonomous dispatch for '{canonical}' and cleared Order Up connection state (isolated cook credential files on disk are not deleted by order-up-server).{in_flight_note}"
                )
            }
        }
        (UpstreamRevocationMode::LocalSessionOnly, false) => format!(
            "Cleared Order Up operator connection state for '{canonical}'; isolated cook credentials were untouched."
        ),
    };

    Ok(ProviderDisconnectOutcome {
        provider_id: provider_id.clone(),
        disconnected_at: now_iso,
        uses,
        auth: AuthState::Missing,
        verification: VerificationState::NeverChecked,
        usage: next_usage,
        effect: DisconnectEffect {
            local_state_cleared: true,
            local_credentials_removed,
            disables_future_jobs,
            isolated_cook_unchanged,
            active_runs_in_flight,
            upstream_revocation,
            disclosure,
        },
    })
}

pub(crate) async fn cancel_onboarding_session(
    db: &OrderUpWriteDb,
    operator: &str,
    session_id: &str,
) -> Result<PersistedOnboardingSession, OrderUpError> {
    let current = get_onboarding_session(db, operator, session_id).await?;
    let previous_state = current.state_name().to_owned();
    let now_unix = db.now().unix_timestamp();
    let cancelled = current
        .cancel(operator, now_unix)
        .map_err(map_transition_err)?;
    let updated = db
        .update_onboarding_session(previous_state, cancelled.clone())
        .await
        .map_err(|e| OrderUpError::Database(e.to_string()))?;
    if !updated {
        return Err(OrderUpError::Conflict(
            "Onboarding session already finished or cancelled.".to_owned(),
        ));
    }
    Ok(cancelled)
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;
    use std::sync::Mutex;

    use async_trait::async_trait;
    use order_up_adapters::command::{CommandOutput, CommandRunner, CommandSpec};
    use order_up_adapters::error::AdapterResult;
    use order_up_core::provider_onboarding::{
        BillingEvidence, BillingScope, NextProviderAction, UsageBalance, UsageTone,
    };
    use tempfile::TempDir;
    use tokio_util::sync::CancellationToken;

    use super::*;
    use crate::config::ProviderSpec;

    struct FakeRunner {
        seen: Mutex<Vec<CommandSpec>>,
        replies: Mutex<VecDeque<AdapterResult<CommandOutput>>>,
    }

    impl FakeRunner {
        fn new(replies: Vec<AdapterResult<CommandOutput>>) -> Self {
            Self {
                seen: Mutex::new(Vec::new()),
                replies: Mutex::new(replies.into()),
            }
        }

        fn calls(&self) -> Vec<CommandSpec> {
            self.seen.lock().unwrap().clone()
        }
    }

    #[async_trait]
    impl CommandRunner for FakeRunner {
        async fn run(&self, spec: CommandSpec) -> AdapterResult<CommandOutput> {
            self.seen.lock().unwrap().push(spec);
            self.replies
                .lock()
                .unwrap()
                .pop_front()
                .expect("unexpected command invocation in test")
        }

        async fn run_tail(
            &self,
            spec: CommandSpec,
            _tail_bytes: usize,
        ) -> AdapterResult<CommandOutput> {
            self.run(spec).await
        }
    }

    async fn open_test_db() -> (TempDir, OrderUpWriteDb, CancellationToken) {
        let tmp = TempDir::new().unwrap();
        let (db, writer) = OrderUpWriteDb::open(&tmp.path().join("test.sqlite3"), 8, None)
            .await
            .unwrap();
        let cancel = CancellationToken::new();
        tokio::spawn({
            let cancel = cancel.clone();
            async move { writer.run(cancel).await }
        });
        (tmp, db, cancel)
    }

    #[derive(Default)]
    struct FakeInPlaceWriter {
        installed: Mutex<Vec<(String, String)>>,
    }

    #[async_trait]
    impl CredentialStager for FakeInPlaceWriter {
        fn replacement_behavior(
            &self,
            provider_id: &ProviderInstanceId,
            mechanism: AuthMechanismKind,
        ) -> ReplacementBehavior {
            default_replacement_behavior_for(provider_id.credential_owner(), mechanism)
        }

        async fn stage_and_verify(
            &self,
            provider_id: &ProviderInstanceId,
            _candidate_secret: &str,
            _model: Option<&str>,
        ) -> Result<StagedCandidateOutcome, OrderUpError> {
            Err(OrderUpError::Conflict(format!(
                "Staged verification is not supported for '{}'.",
                provider_id.canonical_id()
            )))
        }

        async fn promote(
            &self,
            _candidate: VerifiedStagedCandidate,
        ) -> Result<PromotedStagedCandidate, OrderUpError> {
            Err(OrderUpError::Conflict(
                "Staged promotion is not supported.".to_owned(),
            ))
        }

        async fn commit_promotion(&self, _promoted: PromotedStagedCandidate) {}

        async fn rollback_promotion(
            &self,
            _promoted: PromotedStagedCandidate,
        ) -> Result<(), RollbackPromotionError> {
            Ok(())
        }

        async fn discard(&self, _candidate: VerifiedStagedCandidate) {}

        async fn install_in_place(
            &self,
            provider_id: &ProviderInstanceId,
            candidate_secret: &str,
        ) -> Result<(), OrderUpError> {
            self.installed
                .lock()
                .unwrap()
                .push((provider_id.canonical_id(), candidate_secret.to_owned()));
            Ok(())
        }
    }

    fn maple_policy() -> AgentPolicy {
        let mut policy = AgentPolicy::default();
        policy.providers.insert(
            "kitchen-maple".to_owned(),
            ProviderSpec {
                adapter: Some("opencode".to_owned()),
                family: Some("maple".to_owned()),
                models: vec!["maple/kimi-k2-5".to_owned()],
                ..ProviderSpec::default()
            },
        );
        policy
    }

    #[tokio::test]
    async fn targeted_verification_pins_sandbox_env_and_preserves_saved_credentials_on_failure() {
        let (_tmp, db, cancel) = open_test_db().await;
        let policy = maple_policy();
        let provider = ProviderInstanceId::parse("kitchen-maple").unwrap();
        let runner = FakeRunner::new(vec![
            Ok(CommandOutput {
                status_code: Some(1),
                stdout: Vec::new(),
                stderr: b"ECONNREFUSED 127.0.0.1:8080 maple enclave proxy".to_vec(),
            }),
            Ok(CommandOutput {
                status_code: Some(1),
                stdout: Vec::new(),
                stderr: b"HTTP 401 Unauthorized: invalid_api_key".to_vec(),
            }),
            Ok(CommandOutput {
                status_code: Some(0),
                stdout: b"OK\n".to_vec(),
                stderr: Vec::new(),
            }),
        ]);

        // 1. Proxy outage preserves credential and suggests retry_verification (not reconnect).
        let failed_proxy = run_targeted_verification(
            &db,
            &runner,
            ProviderHostMode::LocalBuilder,
            &policy,
            &provider,
            None,
            None,
        )
        .await
        .unwrap();
        let VerificationState::Failed(ref failure) = failed_proxy else {
            panic!("expected failed verification, got {failed_proxy:?}");
        };
        assert!(failure.credential_saved);
        assert_eq!(failure.category, VerificationFailureCategory::ProxyOutage);
        assert!(!failure.category.suggests_reconnect());

        let calls = runner.calls();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].program, "order-up-verifier");
        assert_eq!(
            calls[0].args,
            vec![
                "opencode-probe",
                "maple",
                "opencode",
                "maple/kimi-k2-5",
                PROBE_PROMPT,
            ]
        );
        assert_eq!(calls[0].cwd.as_deref(), Some(std::path::Path::new("/tmp")));
        assert!(calls[0].env.iter().any(|(k, v)| k == "PWD" && v == "/tmp"));
        assert!(calls[0].env_remove.iter().any(|k| k == "PASEO_AGENT_CWD"));

        // 2. Auth failure suggests reconnect while keeping credential_saved true.
        let failed_auth = run_targeted_verification(
            &db,
            &runner,
            ProviderHostMode::LocalBuilder,
            &policy,
            &provider,
            None,
            None,
        )
        .await
        .unwrap();
        let VerificationState::Failed(ref auth_failure) = failed_auth else {
            panic!("expected auth failure, got {failed_auth:?}");
        };
        assert_eq!(
            auth_failure.category,
            VerificationFailureCategory::AuthExpired
        );
        assert!(auth_failure.category.suggests_reconnect());

        // 3. Subsequent retry returns OK -> Passed.
        let passed = run_targeted_verification(
            &db,
            &runner,
            ProviderHostMode::LocalBuilder,
            &policy,
            &provider,
            None,
            None,
        )
        .await
        .unwrap();
        assert!(matches!(passed, VerificationState::Passed { .. }));

        // 4. GhostKitchenRemote refuses local cook verification without invoking runner.
        let remote_err = run_targeted_verification(
            &db,
            &runner,
            ProviderHostMode::GhostKitchenRemote,
            &policy,
            &provider,
            None,
            None,
        )
        .await
        .unwrap_err();
        assert!(matches!(remote_err, OrderUpError::Conflict(_)));
        assert_eq!(runner.calls().len(), 3);

        cancel.cancel();
    }

    #[tokio::test]
    async fn onboarding_lifecycle_preserves_credentials_across_probe_failure_and_supports_usage_only(
    ) {
        let (_tmp, db, cancel) = open_test_db().await;
        let policy = maple_policy();
        let runner = Arc::new(FakeRunner::new(vec![
            Ok(CommandOutput {
                status_code: Some(1),
                stdout: Vec::new(),
                stderr: b"connection refused to loopback proxy".to_vec(),
            }),
            Ok(CommandOutput {
                status_code: Some(0),
                stdout: b"OK\n".to_vec(),
                stderr: Vec::new(),
            }),
        ]));

        // Without an authorized credential writer (`NoopCredentialStager`), submitting
        // an in-band API key MUST fail closed without running a probe or saving auth.
        let unbrokered_sess = start_onboarding_session(
            &db,
            ProviderHostMode::LocalBuilder,
            "alice",
            StartOnboardingRequest {
                provider_id: "kitchen-maple".to_owned(),
                uses: vec![ConnectionUse::AutonomousCoding],
                mechanism: AuthMechanismKind::ApiKey,
                ttl_secs: Some(600),
            },
        )
        .await
        .unwrap();
        let unbrokered_err = submit_onboarding_session(
            &db,
            runner.as_ref(),
            Arc::new(NoopCredentialStager),
            ProviderHostMode::LocalBuilder,
            &policy,
            "alice",
            &unbrokered_sess.meta().session_id,
            SubmitOnboardingRequest {
                api_key: Some("maple_fixture_token_refused_without_writer".to_owned()),
                account_label: Some("Must Not Save".to_owned()),
                verify_coding: true,
                retry_verification: false,
                stage_replacement: false,
                model: None,
            },
        )
        .await
        .unwrap_err();
        assert!(matches!(unbrokered_err, OrderUpError::Conflict(_)));
        assert!(runner.calls().is_empty());
        assert!(db
            .read_handle()
            .get_provider_connection(ProviderInstanceId::parse("kitchen-maple").unwrap())
            .await
            .unwrap()
            .is_none());

        // Coding onboarding: start -> submit with wrapped ASCII key -> install -> proxy failure -> retry without key -> ready.
        let started = start_onboarding_session(
            &db,
            ProviderHostMode::LocalBuilder,
            "alice",
            StartOnboardingRequest {
                provider_id: "kitchen-maple".to_owned(),
                uses: vec![ConnectionUse::AutonomousCoding],
                mechanism: AuthMechanismKind::ApiKey,
                ttl_secs: Some(600),
            },
        )
        .await
        .unwrap();
        let sid = started.meta().session_id.clone();

        // Wrong operator is rejected with Forbidden.
        let err = get_onboarding_session(&db, "bob", &sid).await.unwrap_err();
        assert!(matches!(err, OrderUpError::Forbidden(_)));

        let raw_secret = "  maple_fixture_token_value_999\n";
        let stager = Arc::new(FakeInPlaceWriter::default());
        let failed = submit_onboarding_session(
            &db,
            runner.as_ref(),
            Arc::clone(&stager) as Arc<dyn CredentialStager>,
            ProviderHostMode::LocalBuilder,
            &policy,
            "alice",
            &sid,
            SubmitOnboardingRequest {
                api_key: Some(raw_secret.to_owned()),
                account_label: Some("Personal".to_owned()),
                verify_coding: true,
                retry_verification: false,
                stage_replacement: false,
                model: None,
            },
        )
        .await
        .unwrap();
        assert_eq!(failed.state_name(), "credential_saved_failed_verify");
        assert_eq!(
            *stager.installed.lock().unwrap(),
            vec![(
                "kitchen-maple".to_owned(),
                "maple_fixture_token_value_999".to_owned()
            )]
        );
        let serialized = serde_json::to_string(&failed).unwrap();
        assert!(!serialized.contains("maple_fixture_token"));

        // Retry verification without supplying api_key again.
        let ready = submit_onboarding_session(
            &db,
            runner.as_ref(),
            Arc::clone(&stager) as Arc<dyn CredentialStager>,
            ProviderHostMode::LocalBuilder,
            &policy,
            "alice",
            &sid,
            SubmitOnboardingRequest {
                api_key: None,
                account_label: Some("Personal".to_owned()),
                verify_coding: false,
                retry_verification: true,
                stage_replacement: false,
                model: None,
            },
        )
        .await
        .unwrap();
        assert_eq!(ready.state_name(), "ready");
        assert_eq!(runner.calls().len(), 2);

        // Usage-only Maple onboarding triggers ZERO command/inference invocations.
        let usage_session = start_onboarding_session(
            &db,
            ProviderHostMode::LocalBuilder,
            "alice",
            StartOnboardingRequest {
                provider_id: "maple".to_owned(),
                uses: vec![ConnectionUse::UsageReporting],
                mechanism: AuthMechanismKind::BrowserCallback,
                ttl_secs: Some(600),
            },
        )
        .await
        .unwrap();
        let usage_ready = submit_onboarding_session(
            &db,
            runner.as_ref(),
            Arc::clone(&stager) as Arc<dyn CredentialStager>,
            ProviderHostMode::LocalBuilder,
            &policy,
            "alice",
            &usage_session.meta().session_id,
            SubmitOnboardingRequest {
                api_key: None,
                account_label: Some("Personal".to_owned()),
                verify_coding: false,
                retry_verification: false,
                stage_replacement: false,
                model: None,
            },
        )
        .await
        .unwrap();
        assert_eq!(usage_ready.state_name(), "ready");
        assert_eq!(
            runner.calls().len(),
            2,
            "usage-only onboarding must not run inference"
        );

        cancel.cancel();
    }

    #[test]
    fn build_connections_retains_stale_usage_separates_cook_billing_and_deduplicates_verified_accounts(
    ) {
        let policy = maple_policy();
        let prefs = AgentPreferences::default();
        let report_a = AccountUsageReport {
            report_id: "maple:acct_1".to_owned(),
            source_id: "maple".to_owned(),
            source_label: "Maple".to_owned(),
            provider: Some("maple".to_owned()),
            account_label: Some("Personal".to_owned()),
            plan_label: Some("Max".to_owned()),
            billing_scope: BillingScope::Subscription,
            billing_evidence: BillingEvidence::VerifiedProviderIdentity {
                provider_account_id: "acct_1".to_owned(),
            },
            observed_at: Some("2026-12-29T23:00:00Z".to_owned()),
            fetched_at: None,
            successful_at: None,
            windows: vec![],
            balances: vec![UsageBalance {
                id: "credits".to_owned(),
                label: "Plan credits".to_owned(),
                unit: "credits".to_owned(),
                used: Some(500.0),
                remaining: Some(199_500.0),
                limit: Some(200_000.0),
                resets_at: None,
                tone: UsageTone::Ok,
            }],
            details: vec![],
            is_stale: false,
        };
        let obs = vec![
            PaseoUsageObservation {
                report_id: "maple:acct_1".to_owned(),
                source_id: "maple".to_owned(),
                source_label: "Maple".to_owned(),
                provider_hint: Some("maple".to_owned()),
                fetched_at: report_a.fetched_at.clone(),
                cached_fetched_at: None,
                reading_timestamp_invalid: false,
                state: UsageState::Fresh(Box::new(report_a.clone())),
            },
            PaseoUsageObservation {
                report_id: "maple:acct_1".to_owned(),
                source_id: "maple".to_owned(),
                source_label: "Maple".to_owned(),
                provider_hint: Some("maple".to_owned()),
                fetched_at: report_a.fetched_at.clone(),
                cached_fetched_at: None,
                reading_timestamp_invalid: false,
                state: UsageState::Fresh(Box::new(report_a)),
            },
        ];

        let deduped = deduplicate_usage_reports(&obs, &[], true);
        assert_eq!(deduped.len(), 1);
        assert!(deduped[0].is_stale);

        let live = vec![
            ProviderInfo {
                provider: "kitchen-maple".to_owned(),
                available: true,
                extra: serde_json::Map::from_iter([(
                    "label".to_owned(),
                    serde_json::Value::String("Kitchen Maple".to_owned()),
                )]),
            },
            ProviderInfo {
                provider: "maple".to_owned(),
                available: true,
                extra: serde_json::Map::from_iter([(
                    "label".to_owned(),
                    serde_json::Value::String("Maple".to_owned()),
                )]),
            },
        ];
        let conns = build_provider_connections(
            ProviderHostMode::LocalBuilder,
            &policy,
            &prefs,
            &live,
            true,
            &obs,
            true,
            &[],
            "2026-12-29T23:05:00Z",
        );

        let cook = conns
            .iter()
            .find(|c| c.provider_id.canonical_id() == "kitchen-maple")
            .unwrap();
        let interactive = conns
            .iter()
            .find(|c| c.provider_id.canonical_id() == "maple")
            .unwrap();

        // Operator subscription meter must not mask isolated cook API-key billing.
        assert!(matches!(cook.usage, UsageState::Unsupported { .. }));
        assert_eq!(cook.next_action, NextProviderAction::VerifyCoding);
        // Stale flag downgrades operator Fresh reading to Stale with RefreshUsage action.
        assert!(matches!(interactive.usage, UsageState::Stale { .. }));
        assert_eq!(interactive.next_action, NextProviderAction::RefreshUsage);
    }

    struct FakeCredentialStager {
        accepted_secret: String,
        promoted: Mutex<Vec<String>>,
        committed: Mutex<Vec<String>>,
        rolled_back: Mutex<Vec<String>>,
        discarded: Mutex<Vec<String>>,
        on_verify_disconnect_db: Option<(OrderUpWriteDb, ProviderInstanceId)>,
        on_promote_disconnect_db: Option<(OrderUpWriteDb, ProviderInstanceId)>,
        fail_promote_reason: Option<String>,
        fail_rollback_reason: Option<String>,
    }

    #[async_trait]
    impl CredentialStager for FakeCredentialStager {
        fn replacement_behavior(
            &self,
            _provider_id: &ProviderInstanceId,
            _mechanism: AuthMechanismKind,
        ) -> ReplacementBehavior {
            ReplacementBehavior::StagedVerifiedBeforeActivate(
                order_up_core::provider_onboarding::StagedReplacementCapability {
                    broker_name: "fake-isolated-broker".to_owned(),
                },
            )
        }

        async fn stage_and_verify(
            &self,
            _provider_id: &ProviderInstanceId,
            candidate_secret: &str,
            model: Option<&str>,
        ) -> Result<StagedCandidateOutcome, OrderUpError> {
            if let Some((ref db, ref pid)) = self.on_verify_disconnect_db {
                // Simulate a concurrent disconnect arriving mid-probe.
                db.upsert_provider_connection(StoredProviderConnection {
                    provider_id: pid.clone(),
                    owner: pid.credential_owner(),
                    install: InstallState::Ready {
                        adapter_version: None,
                        native_version: None,
                    },
                    auth: AuthState::Missing,
                    verification: VerificationState::NeverChecked,
                    usage: UsageState::Unsupported { reason: None },
                    enrollment: EnrollmentState::Disabled,
                    updated_at: "2026-12-29T20:05:00Z".to_owned(),
                    revision: 0,
                })
                .await
                .unwrap();
            }
            if candidate_secret == self.accepted_secret {
                Ok(StagedCandidateOutcome::Passed(
                    VerifiedStagedCandidate::new(
                        "stg_good_1".to_owned(),
                        "2026-12-29T20:10:00Z".to_owned(),
                        model.map(ToOwned::to_owned),
                    ),
                ))
            } else {
                Ok(StagedCandidateOutcome::Failed(VerificationFailure {
                    failed_at: "2026-12-29T20:10:00Z".to_owned(),
                    credential_saved: false,
                    category: VerificationFailureCategory::AuthExpired,
                    message: "secret=sk-should-never-persist /var/lib/order-up-cook/bad.key"
                        .to_owned(),
                }))
            }
        }

        async fn promote(
            &self,
            candidate: VerifiedStagedCandidate,
        ) -> Result<PromotedStagedCandidate, OrderUpError> {
            let staged_id = candidate.into_staged_id();
            if let Some(ref reason) = self.fail_promote_reason {
                self.discarded.lock().unwrap().push(staged_id);
                return Err(OrderUpError::Config(reason.clone()));
            }
            self.promoted.lock().unwrap().push(staged_id.clone());
            if let Some((ref db, ref pid)) = self.on_promote_disconnect_db {
                // Simulate a concurrent disconnect arriving AFTER broker promote
                // and BEFORE final DB activation commits.
                db.upsert_provider_connection(StoredProviderConnection {
                    provider_id: pid.clone(),
                    owner: pid.credential_owner(),
                    install: InstallState::Ready {
                        adapter_version: None,
                        native_version: None,
                    },
                    auth: AuthState::Missing,
                    verification: VerificationState::NeverChecked,
                    usage: UsageState::Unsupported { reason: None },
                    enrollment: EnrollmentState::Disabled,
                    updated_at: "2026-12-29T20:12:00Z".to_owned(),
                    revision: 0,
                })
                .await
                .unwrap();
            }
            Ok(PromotedStagedCandidate::new(staged_id))
        }

        async fn commit_promotion(&self, promoted: PromotedStagedCandidate) {
            self.committed
                .lock()
                .unwrap()
                .push(promoted.into_staged_id());
        }

        async fn rollback_promotion(
            &self,
            promoted: PromotedStagedCandidate,
        ) -> Result<(), RollbackPromotionError> {
            self.rolled_back
                .lock()
                .unwrap()
                .push(promoted.staged_id().to_owned());
            if let Some(ref reason) = self.fail_rollback_reason {
                return Err(RollbackPromotionError {
                    promoted,
                    error: OrderUpError::Config(reason.clone()),
                });
            }
            let _ = promoted.into_staged_id();
            Ok(())
        }

        async fn discard(&self, candidate: VerifiedStagedCandidate) {
            self.discarded
                .lock()
                .unwrap()
                .push(candidate.into_staged_id());
        }

        async fn install_in_place(
            &self,
            _provider_id: &ProviderInstanceId,
            _candidate_secret: &str,
        ) -> Result<(), OrderUpError> {
            Ok(())
        }
    }

    #[tokio::test]
    async fn staged_replacement_fails_closed_without_broker_and_verifies_actual_candidate_with_cas()
    {
        let tmp = TempDir::new().unwrap();
        let db_path = tmp.path().join("staged.sqlite3");
        let (db, writer) = OrderUpWriteDb::open(&db_path, 8, None).await.unwrap();
        let cancel = CancellationToken::new();
        tokio::spawn({
            let cancel = cancel.clone();
            async move { writer.run(cancel).await }
        });

        let policy = maple_policy();
        let provider_id = ProviderInstanceId::parse("kitchen-maple").unwrap();

        // Seed an already working verified connection.
        db.upsert_provider_connection(StoredProviderConnection {
            provider_id: provider_id.clone(),
            owner: CredentialOwner::IsolatedCook,
            install: InstallState::Ready {
                adapter_version: None,
                native_version: None,
            },
            auth: AuthState::Connected {
                account_label: Some("Original Key".to_owned()),
                auth_method: Some("api_key".to_owned()),
            },
            verification: VerificationState::Passed {
                verified_at: "2026-12-29T20:00:00Z".to_owned(),
                model: Some("kimi-k2-5".to_owned()),
            },
            usage: UsageState::Unsupported { reason: None },
            enrollment: EnrollmentState::Enabled {
                roles: vec!["coder".to_owned()],
            },
            updated_at: "2026-12-29T20:00:00Z".to_owned(),
            revision: 0,
        })
        .await
        .unwrap();

        // 0. Without a broker (`NoopCredentialStager`), staged replacement MUST fail closed
        //    and never invoke the existing cook runner.
        let sess_unbrokered = start_onboarding_session(
            &db,
            ProviderHostMode::LocalBuilder,
            "alice",
            StartOnboardingRequest {
                provider_id: "kitchen-maple".to_owned(),
                uses: vec![ConnectionUse::AutonomousCoding],
                mechanism: AuthMechanismKind::ApiKey,
                ttl_secs: Some(600),
            },
        )
        .await
        .unwrap();
        let unused_runner = FakeRunner::new(Vec::new());
        let unbrokered_err = submit_onboarding_session(
            &db,
            &unused_runner,
            Arc::new(NoopCredentialStager),
            ProviderHostMode::LocalBuilder,
            &policy,
            "alice",
            &sess_unbrokered.meta().session_id,
            SubmitOnboardingRequest {
                api_key: Some("maple_fixture_token_invalid".to_owned()),
                account_label: Some("Invalid".to_owned()),
                verify_coding: true,
                retry_verification: false,
                stage_replacement: true,
                model: None,
            },
        )
        .await;
        assert!(matches!(unbrokered_err, Err(OrderUpError::Conflict(_))));
        assert!(unused_runner.calls().is_empty());

        // 1. With a broker, invalid candidate fails -> never promoted; prior working auth retained
        //    and untrusted broker diagnostic text is sanitized before persistence.
        let stager = Arc::new(FakeCredentialStager {
            accepted_secret: "maple_fixture_token_good_replacement".to_owned(),
            promoted: Mutex::new(Vec::new()),
            committed: Mutex::new(Vec::new()),
            rolled_back: Mutex::new(Vec::new()),
            discarded: Mutex::new(Vec::new()),
            on_verify_disconnect_db: None,
            on_promote_disconnect_db: None,
            fail_promote_reason: None,
            fail_rollback_reason: None,
        });
        let session = start_onboarding_session(
            &db,
            ProviderHostMode::LocalBuilder,
            "alice",
            StartOnboardingRequest {
                provider_id: "kitchen-maple".to_owned(),
                uses: vec![ConnectionUse::AutonomousCoding],
                mechanism: AuthMechanismKind::ApiKey,
                ttl_secs: Some(600),
            },
        )
        .await
        .unwrap();
        let failed_res = submit_onboarding_session(
            &db,
            &unused_runner,
            Arc::clone(&stager) as Arc<dyn CredentialStager>,
            ProviderHostMode::LocalBuilder,
            &policy,
            "alice",
            &session.meta().session_id,
            SubmitOnboardingRequest {
                api_key: Some("maple_fixture_token_bad_replacement".to_owned()),
                account_label: Some("Bad Replacement".to_owned()),
                verify_coding: true,
                retry_verification: false,
                stage_replacement: true,
                model: None,
            },
        )
        .await
        .unwrap();
        let PersistedOnboardingSession::Failed { ref reason, .. } = failed_res else {
            panic!("expected Failed session, got {failed_res:?}");
        };
        assert!(!reason.contains("sk-should-never-persist"));
        assert!(!reason.contains("/var/lib/order-up-cook"));
        assert!(stager.promoted.lock().unwrap().is_empty());

        let retained = db
            .read_handle()
            .get_provider_connection(provider_id.clone())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            retained.auth,
            AuthState::Connected {
                account_label: Some("Original Key".to_owned()),
                auth_method: Some("api_key".to_owned()),
            }
        );

        // 1b. Broker promotion failure MUST leave DB on prior working credential,
        //     fail the session (never Ready), and redact broker diagnostic secrets/paths.
        let failing_promote_stager = Arc::new(FakeCredentialStager {
            accepted_secret: "maple_fixture_token_good_replacement".to_owned(),
            promoted: Mutex::new(Vec::new()),
            committed: Mutex::new(Vec::new()),
            rolled_back: Mutex::new(Vec::new()),
            discarded: Mutex::new(Vec::new()),
            on_verify_disconnect_db: None,
            on_promote_disconnect_db: None,
            fail_promote_reason: Some(
                "rename failed for /var/lib/order-up-cook/maple.key token=sk-promote-leak-999"
                    .to_owned(),
            ),
            fail_rollback_reason: None,
        });
        let session_pf = start_onboarding_session(
            &db,
            ProviderHostMode::LocalBuilder,
            "alice",
            StartOnboardingRequest {
                provider_id: "kitchen-maple".to_owned(),
                uses: vec![ConnectionUse::AutonomousCoding],
                mechanism: AuthMechanismKind::ApiKey,
                ttl_secs: Some(600),
            },
        )
        .await
        .unwrap();
        let promote_err = submit_onboarding_session(
            &db,
            &unused_runner,
            Arc::clone(&failing_promote_stager) as Arc<dyn CredentialStager>,
            ProviderHostMode::LocalBuilder,
            &policy,
            "alice",
            &session_pf.meta().session_id,
            SubmitOnboardingRequest {
                api_key: Some("maple_fixture_token_good_replacement".to_owned()),
                account_label: Some("Failed Promote Key".to_owned()),
                verify_coding: true,
                retry_verification: false,
                stage_replacement: true,
                model: None,
            },
        )
        .await
        .unwrap_err();
        assert!(!promote_err.to_string().contains("sk-promote-leak-999"));
        assert!(!promote_err.to_string().contains("/var/lib/order-up-cook"));
        assert_eq!(
            *failing_promote_stager.discarded.lock().unwrap(),
            vec!["stg_good_1"]
        );
        let stored_after_pf = db
            .read_handle()
            .get_provider_connection(provider_id.clone())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            stored_after_pf.auth,
            AuthState::Connected {
                account_label: Some("Original Key".to_owned()),
                auth_method: Some("api_key".to_owned()),
            },
            "promotion failure must not advertise new account in DB"
        );
        let sess_after_pf = get_onboarding_session(&db, "alice", &session_pf.meta().session_id)
            .await
            .unwrap();
        let PersistedOnboardingSession::Failed {
            reason: pf_reason, ..
        } = sess_after_pf
        else {
            panic!("expected Failed session after promotion error, got {sess_after_pf:?}");
        };
        assert!(!pf_reason.contains("sk-promote-leak-999"));
        assert!(!pf_reason.contains("/var/lib/order-up-cook"));

        // 2. Valid candidate passes and promotes BEFORE committing Ready + Connected + Passed.
        let session2 = start_onboarding_session(
            &db,
            ProviderHostMode::LocalBuilder,
            "alice",
            StartOnboardingRequest {
                provider_id: "kitchen-maple".to_owned(),
                uses: vec![ConnectionUse::AutonomousCoding],
                mechanism: AuthMechanismKind::ApiKey,
                ttl_secs: Some(600),
            },
        )
        .await
        .unwrap();
        let ok_res = submit_onboarding_session(
            &db,
            &unused_runner,
            Arc::clone(&stager) as Arc<dyn CredentialStager>,
            ProviderHostMode::LocalBuilder,
            &policy,
            "alice",
            &session2.meta().session_id,
            SubmitOnboardingRequest {
                api_key: Some("maple_fixture_token_good_replacement".to_owned()),
                account_label: Some("Rotated Key".to_owned()),
                verify_coding: true,
                retry_verification: false,
                stage_replacement: true,
                model: None,
            },
        )
        .await
        .unwrap();
        assert!(matches!(ok_res, PersistedOnboardingSession::Ready { .. }));
        assert_eq!(*stager.promoted.lock().unwrap(), vec!["stg_good_1"]);
        assert_eq!(*stager.committed.lock().unwrap(), vec!["stg_good_1"]);

        // 3. Concurrent disconnect during staged probe causes atomic CAS refusal + discard.
        let racing_stager = Arc::new(FakeCredentialStager {
            accepted_secret: "maple_fixture_token_good_replacement".to_owned(),
            promoted: Mutex::new(Vec::new()),
            committed: Mutex::new(Vec::new()),
            rolled_back: Mutex::new(Vec::new()),
            discarded: Mutex::new(Vec::new()),
            on_verify_disconnect_db: Some((db.clone(), provider_id.clone())),
            on_promote_disconnect_db: None,
            fail_promote_reason: None,
            fail_rollback_reason: None,
        });
        let session3 = start_onboarding_session(
            &db,
            ProviderHostMode::LocalBuilder,
            "alice",
            StartOnboardingRequest {
                provider_id: "kitchen-maple".to_owned(),
                uses: vec![ConnectionUse::AutonomousCoding],
                mechanism: AuthMechanismKind::ApiKey,
                ttl_secs: Some(600),
            },
        )
        .await
        .unwrap();
        let race_err = submit_onboarding_session(
            &db,
            &unused_runner,
            Arc::clone(&racing_stager) as Arc<dyn CredentialStager>,
            ProviderHostMode::LocalBuilder,
            &policy,
            "alice",
            &session3.meta().session_id,
            SubmitOnboardingRequest {
                api_key: Some("maple_fixture_token_good_replacement".to_owned()),
                account_label: Some("Should Not Overwrite Disconnect".to_owned()),
                verify_coding: true,
                retry_verification: false,
                stage_replacement: true,
                model: None,
            },
        )
        .await;
        assert!(matches!(race_err, Err(OrderUpError::Conflict(_))));
        assert!(racing_stager.promoted.lock().unwrap().is_empty());
        assert_eq!(*racing_stager.discarded.lock().unwrap(), vec!["stg_good_1"]);
        let after_race = db
            .read_handle()
            .get_provider_connection(provider_id.clone())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(after_race.auth, AuthState::Missing);
        let sess3_after = get_onboarding_session(&db, "alice", &session3.meta().session_id)
            .await
            .unwrap();
        assert_eq!(sess3_after.state_name(), "failed");

        // 4. Concurrent disconnect arriving AFTER broker promote and BEFORE DB finalization
        //    MUST roll back broker promotion, preserve Missing in DB, and finalize the session.
        let post_promote_stager = Arc::new(FakeCredentialStager {
            accepted_secret: "maple_fixture_token_good_replacement".to_owned(),
            promoted: Mutex::new(Vec::new()),
            committed: Mutex::new(Vec::new()),
            rolled_back: Mutex::new(Vec::new()),
            discarded: Mutex::new(Vec::new()),
            on_verify_disconnect_db: None,
            on_promote_disconnect_db: Some((db.clone(), provider_id.clone())),
            fail_promote_reason: None,
            fail_rollback_reason: None,
        });
        let session4 = start_onboarding_session(
            &db,
            ProviderHostMode::LocalBuilder,
            "alice",
            StartOnboardingRequest {
                provider_id: "kitchen-maple".to_owned(),
                uses: vec![ConnectionUse::AutonomousCoding],
                mechanism: AuthMechanismKind::ApiKey,
                ttl_secs: Some(600),
            },
        )
        .await
        .unwrap();
        let post_promote_err = submit_onboarding_session(
            &db,
            &unused_runner,
            Arc::clone(&post_promote_stager) as Arc<dyn CredentialStager>,
            ProviderHostMode::LocalBuilder,
            &policy,
            "alice",
            &session4.meta().session_id,
            SubmitOnboardingRequest {
                api_key: Some("maple_fixture_token_good_replacement".to_owned()),
                account_label: Some("Must Roll Back".to_owned()),
                verify_coding: true,
                retry_verification: false,
                stage_replacement: true,
                model: None,
            },
        )
        .await
        .unwrap_err();
        assert!(matches!(post_promote_err, OrderUpError::Conflict(_)));
        assert_eq!(
            *post_promote_stager.rolled_back.lock().unwrap(),
            vec!["stg_good_1"],
            "post-promotion DB CAS loss must roll back broker promotion"
        );
        assert!(post_promote_stager.committed.lock().unwrap().is_empty());
        let sess4_after = get_onboarding_session(&db, "alice", &session4.meta().session_id)
            .await
            .unwrap();
        assert_eq!(
            sess4_after.state_name(),
            "failed",
            "session must not remain stuck in verifying after post-promotion conflict"
        );

        // 5. Rollback failure after post-promotion conflict MUST sanitize error details
        //    and still finalize the session out of verifying.
        let failing_rollback_stager = Arc::new(FakeCredentialStager {
            accepted_secret: "maple_fixture_token_good_replacement".to_owned(),
            promoted: Mutex::new(Vec::new()),
            committed: Mutex::new(Vec::new()),
            rolled_back: Mutex::new(Vec::new()),
            discarded: Mutex::new(Vec::new()),
            on_verify_disconnect_db: None,
            on_promote_disconnect_db: Some((db.clone(), provider_id.clone())),
            fail_promote_reason: None,
            fail_rollback_reason: Some(
                "rollback I/O failed /var/lib/order-up-cook/backup.key secret=sk-rb-leak-42"
                    .to_owned(),
            ),
        });
        let session5 = start_onboarding_session(
            &db,
            ProviderHostMode::LocalBuilder,
            "alice",
            StartOnboardingRequest {
                provider_id: "kitchen-maple".to_owned(),
                uses: vec![ConnectionUse::AutonomousCoding],
                mechanism: AuthMechanismKind::ApiKey,
                ttl_secs: Some(600),
            },
        )
        .await
        .unwrap();
        let rb_err = submit_onboarding_session(
            &db,
            &unused_runner,
            Arc::clone(&failing_rollback_stager) as Arc<dyn CredentialStager>,
            ProviderHostMode::LocalBuilder,
            &policy,
            "alice",
            &session5.meta().session_id,
            SubmitOnboardingRequest {
                api_key: Some("maple_fixture_token_good_replacement".to_owned()),
                account_label: Some("Rollback Fails".to_owned()),
                verify_coding: true,
                retry_verification: false,
                stage_replacement: true,
                model: None,
            },
        )
        .await
        .unwrap_err();
        assert!(matches!(rb_err, OrderUpError::Conflict(_)));
        assert!(!rb_err.to_string().contains("sk-rb-leak-42"));
        assert!(!rb_err.to_string().contains("/var/lib/order-up-cook"));
        let sess5_after = get_onboarding_session(&db, "alice", &session5.meta().session_id)
            .await
            .unwrap();
        assert_eq!(sess5_after.state_name(), "failed");

        cancel.cancel();
    }

    #[tokio::test]
    async fn stale_verification_retry_is_refused_after_disconnect_or_rotation() {
        let (_tmp, db, cancel) = open_test_db().await;
        let policy = maple_policy();
        let provider_id = ProviderInstanceId::parse("kitchen-maple").unwrap();

        // 1. Save credential -> probe fails -> session records bound saved_connection_revision.
        let fail_runner = FakeRunner::new(vec![Ok(CommandOutput {
            status_code: Some(1),
            stdout: Vec::new(),
            stderr: b"connection refused to loopback proxy".to_vec(),
        })]);
        let s1 = start_onboarding_session(
            &db,
            ProviderHostMode::LocalBuilder,
            "alice",
            StartOnboardingRequest {
                provider_id: "kitchen-maple".to_owned(),
                uses: vec![ConnectionUse::AutonomousCoding],
                mechanism: AuthMechanismKind::ApiKey,
                ttl_secs: Some(600),
            },
        )
        .await
        .unwrap();
        let writer = Arc::new(FakeInPlaceWriter::default());
        let s1_failed = submit_onboarding_session(
            &db,
            &fail_runner,
            Arc::clone(&writer) as Arc<dyn CredentialStager>,
            ProviderHostMode::LocalBuilder,
            &policy,
            "alice",
            &s1.meta().session_id,
            SubmitOnboardingRequest {
                api_key: Some("maple_fixture_token_acct_a".to_owned()),
                account_label: Some("Account A".to_owned()),
                verify_coding: true,
                retry_verification: false,
                stage_replacement: false,
                model: None,
            },
        )
        .await
        .unwrap();
        assert_eq!(s1_failed.state_name(), "credential_saved_failed_verify");

        // 2. Disconnect provider -> retrying the stale pre-disconnect session MUST fail
        //    without running a probe or overwriting AuthState::Missing.
        let noop_runner = FakeRunner::new(Vec::new());
        disconnect_provider(
            &db,
            &noop_runner,
            ProviderHostMode::LocalBuilder,
            &provider_id,
            DisconnectProviderRequest {
                uses: vec![ConnectionUse::AutonomousCoding],
                force: true,
            },
        )
        .await
        .unwrap();

        let retry_after_disc = submit_onboarding_session(
            &db,
            &noop_runner,
            Arc::clone(&writer) as Arc<dyn CredentialStager>,
            ProviderHostMode::LocalBuilder,
            &policy,
            "alice",
            &s1.meta().session_id,
            SubmitOnboardingRequest {
                api_key: None,
                account_label: Some("Account A".to_owned()),
                verify_coding: false,
                retry_verification: true,
                stage_replacement: false,
                model: None,
            },
        )
        .await
        .unwrap_err();
        assert!(matches!(retry_after_disc, OrderUpError::Conflict(_)));
        assert!(noop_runner.calls().is_empty());
        assert_eq!(
            db.read_handle()
                .get_provider_connection(provider_id.clone())
                .await
                .unwrap()
                .unwrap()
                .auth,
            AuthState::Missing
        );

        // 3. Reconnect Account A (probe fails), then rotate to Account B (succeeds).
        //    Retrying Account A's stale session MUST fail without overwriting Account B.
        let runners = FakeRunner::new(vec![
            Ok(CommandOutput {
                status_code: Some(1),
                stdout: Vec::new(),
                stderr: b"connection refused to loopback proxy".to_vec(),
            }),
            Ok(CommandOutput {
                status_code: Some(0),
                stdout: b"OK\n".to_vec(),
                stderr: Vec::new(),
            }),
        ]);
        let s2 = start_onboarding_session(
            &db,
            ProviderHostMode::LocalBuilder,
            "alice",
            StartOnboardingRequest {
                provider_id: "kitchen-maple".to_owned(),
                uses: vec![ConnectionUse::AutonomousCoding],
                mechanism: AuthMechanismKind::ApiKey,
                ttl_secs: Some(600),
            },
        )
        .await
        .unwrap();
        let s2_failed = submit_onboarding_session(
            &db,
            &runners,
            Arc::clone(&writer) as Arc<dyn CredentialStager>,
            ProviderHostMode::LocalBuilder,
            &policy,
            "alice",
            &s2.meta().session_id,
            SubmitOnboardingRequest {
                api_key: Some("maple_fixture_token_acct_a2".to_owned()),
                account_label: Some("Account A".to_owned()),
                verify_coding: true,
                retry_verification: false,
                stage_replacement: false,
                model: None,
            },
        )
        .await
        .unwrap();
        assert_eq!(s2_failed.state_name(), "credential_saved_failed_verify");

        let s3 = start_onboarding_session(
            &db,
            ProviderHostMode::LocalBuilder,
            "alice",
            StartOnboardingRequest {
                provider_id: "kitchen-maple".to_owned(),
                uses: vec![ConnectionUse::AutonomousCoding],
                mechanism: AuthMechanismKind::ApiKey,
                ttl_secs: Some(600),
            },
        )
        .await
        .unwrap();
        let s3_ok = submit_onboarding_session(
            &db,
            &runners,
            Arc::clone(&writer) as Arc<dyn CredentialStager>,
            ProviderHostMode::LocalBuilder,
            &policy,
            "alice",
            &s3.meta().session_id,
            SubmitOnboardingRequest {
                api_key: Some("maple_fixture_token_acct_b".to_owned()),
                account_label: Some("Account B".to_owned()),
                verify_coding: true,
                retry_verification: false,
                stage_replacement: false,
                model: None,
            },
        )
        .await
        .unwrap();
        assert_eq!(s3_ok.state_name(), "ready");

        let retry_after_rot = submit_onboarding_session(
            &db,
            &noop_runner,
            Arc::new(NoopCredentialStager),
            ProviderHostMode::LocalBuilder,
            &policy,
            "alice",
            &s2.meta().session_id,
            SubmitOnboardingRequest {
                api_key: None,
                account_label: Some("Account A".to_owned()),
                verify_coding: false,
                retry_verification: true,
                stage_replacement: false,
                model: None,
            },
        )
        .await
        .unwrap_err();
        assert!(matches!(retry_after_rot, OrderUpError::Conflict(_)));
        assert_eq!(
            db.read_handle()
                .get_provider_connection(provider_id)
                .await
                .unwrap()
                .unwrap()
                .auth,
            AuthState::Connected {
                account_label: Some("Account B".to_owned()),
                auth_method: Some("api_key".to_owned()),
            }
        );

        cancel.cancel();
    }

    #[tokio::test]
    async fn operator_maple_switch_from_default_placeholder_suppresses_old_paseo_usage() {
        let (_tmp, db, cancel) = open_test_db().await;
        let noop_runner = FakeRunner::new(Vec::new());
        let maple_op = ProviderInstanceId::parse("maple").unwrap();

        // 1. Initial ordinary Maple onboarding (stored row starts from default placeholder,
        //    NOT a manually seeded UsageState::Fresh).
        let s1 = start_onboarding_session(
            &db,
            ProviderHostMode::LocalBuilder,
            "alice",
            StartOnboardingRequest {
                provider_id: "maple".to_owned(),
                uses: vec![ConnectionUse::UsageReporting],
                mechanism: AuthMechanismKind::BrowserCallback,
                ttl_secs: Some(600),
            },
        )
        .await
        .unwrap();
        submit_onboarding_session(
            &db,
            &noop_runner,
            Arc::new(NoopCredentialStager),
            ProviderHostMode::LocalBuilder,
            &AgentPolicy::default(),
            "alice",
            &s1.meta().session_id,
            SubmitOnboardingRequest {
                api_key: None,
                account_label: Some("Account A".to_owned()),
                verify_coding: false,
                retry_verification: false,
                stage_replacement: false,
                model: None,
            },
        )
        .await
        .unwrap();

        // 2. Switch to Account B through normal onboarding.
        let s2 = start_onboarding_session(
            &db,
            ProviderHostMode::LocalBuilder,
            "alice",
            StartOnboardingRequest {
                provider_id: "maple".to_owned(),
                uses: vec![ConnectionUse::UsageReporting],
                mechanism: AuthMechanismKind::BrowserCallback,
                ttl_secs: Some(600),
            },
        )
        .await
        .unwrap();
        submit_onboarding_session(
            &db,
            &noop_runner,
            Arc::new(NoopCredentialStager),
            ProviderHostMode::LocalBuilder,
            &AgentPolicy::default(),
            "alice",
            &s2.meta().session_id,
            SubmitOnboardingRequest {
                api_key: None,
                account_label: Some("Account B".to_owned()),
                verify_coding: false,
                retry_verification: false,
                stage_replacement: false,
                model: None,
            },
        )
        .await
        .unwrap();

        let stored = db.read_handle().list_provider_connections().await.unwrap();
        let maple_row = stored
            .iter()
            .find(|c| c.provider_id == maple_op)
            .expect("maple row persisted");
        assert!(
            matches!(
                &maple_row.usage,
                UsageState::Unavailable { reason } if reason.starts_with("Account changed")
            ),
            "usage-capable operator account switch must record Account changed marker regardless of placeholder, got {:?}",
            maple_row.usage
        );

        let old_report = AccountUsageReport {
            report_id: "maple:acct_a".to_owned(),
            source_id: "maple".to_owned(),
            source_label: "Maple".to_owned(),
            provider: Some("maple".to_owned()),
            account_label: Some("Account A".to_owned()),
            plan_label: Some("Max".to_owned()),
            billing_scope: BillingScope::Subscription,
            billing_evidence: BillingEvidence::VerifiedProviderIdentity {
                provider_account_id: "acct_a".to_owned(),
            },
            observed_at: Some("2026-12-29T20:00:00Z".to_owned()),
            fetched_at: Some("2026-12-29T20:00:00Z".to_owned()),
            successful_at: None,
            windows: Vec::new(),
            balances: Vec::new(),
            details: Vec::new(),
            is_stale: false,
        };
        let old_obs = vec![PaseoUsageObservation {
            report_id: "maple:acct_a".to_owned(),
            source_id: "maple".to_owned(),
            source_label: "Maple".to_owned(),
            provider_hint: Some("maple".to_owned()),
            fetched_at: old_report.fetched_at.clone(),
            cached_fetched_at: None,
            reading_timestamp_invalid: false,
            state: UsageState::Fresh(Box::new(old_report.clone())),
        }];

        // Pre-switch cached Paseo observation MUST be suppressed in BOTH aggregate
        // usage_reports and the individual Maple connection snapshot.
        assert!(deduplicate_usage_reports(&old_obs, &stored, false).is_empty());
        let projected_before = build_provider_connections(
            ProviderHostMode::LocalBuilder,
            &AgentPolicy::default(),
            &AgentPreferences::default(),
            &[],
            true,
            &old_obs,
            false,
            &stored,
            "2026-12-29T20:05:00Z",
        );
        assert!(matches!(
            projected_before
                .iter()
                .find(|c| c.provider_id == maple_op)
                .unwrap()
                .usage,
            UsageState::Unavailable { .. }
        ));

        // Same-second sub-second observation (e.g. `updated_at` second + `.200Z`) MUST ALSO
        // stay suppressed in BOTH views because stored `updated_at` is second-precision.
        let same_second_ms = format!("{}.200Z", maple_row.updated_at.trim_end_matches('Z'));
        let mut same_sec_report = old_report.clone();
        same_sec_report.observed_at = Some(same_second_ms.clone());
        same_sec_report.fetched_at = Some(same_second_ms);
        let same_sec_obs = vec![PaseoUsageObservation {
            report_id: "maple:acct_a".to_owned(),
            source_id: "maple".to_owned(),
            source_label: "Maple".to_owned(),
            provider_hint: Some("maple".to_owned()),
            fetched_at: same_sec_report.fetched_at.clone(),
            cached_fetched_at: None,
            reading_timestamp_invalid: false,
            state: UsageState::Fresh(Box::new(same_sec_report)),
        }];
        assert!(
            deduplicate_usage_reports(&same_sec_obs, &stored, false).is_empty(),
            "sub-second observation within the marker second must stay suppressed in aggregate usage"
        );
        let projected_same_sec = build_provider_connections(
            ProviderHostMode::LocalBuilder,
            &AgentPolicy::default(),
            &AgentPreferences::default(),
            &[],
            true,
            &same_sec_obs,
            false,
            &stored,
            "2026-12-29T20:05:00Z",
        );
        assert!(
            matches!(
                projected_same_sec
                    .iter()
                    .find(|c| c.provider_id == maple_op)
                    .unwrap()
                    .usage,
                UsageState::Unavailable { .. }
            ),
            "sub-second observation within the marker second must stay suppressed on the connection"
        );

        // Fresh post-switch Paseo observation (strictly after the marker second) MUST resume in BOTH views.
        let mut new_report = old_report;
        new_report.report_id = "maple:acct_b".to_owned();
        new_report.account_label = Some("Account B".to_owned());
        new_report.billing_evidence = BillingEvidence::VerifiedProviderIdentity {
            provider_account_id: "acct_b".to_owned(),
        };
        new_report.observed_at = Some("2099-01-01T00:00:00Z".to_owned());
        new_report.fetched_at = Some("2099-01-01T00:00:00Z".to_owned());
        let new_obs = vec![PaseoUsageObservation {
            report_id: "maple:acct_b".to_owned(),
            source_id: "maple".to_owned(),
            source_label: "Maple".to_owned(),
            provider_hint: Some("maple".to_owned()),
            fetched_at: new_report.fetched_at.clone(),
            cached_fetched_at: None,
            reading_timestamp_invalid: false,
            state: UsageState::Fresh(Box::new(new_report)),
        }];
        let agg_after = deduplicate_usage_reports(&new_obs, &stored, false);
        assert_eq!(agg_after.len(), 1);
        assert_eq!(agg_after[0].report_id, "maple:acct_b");
        let projected_after = build_provider_connections(
            ProviderHostMode::LocalBuilder,
            &AgentPolicy::default(),
            &AgentPreferences::default(),
            &[],
            true,
            &new_obs,
            false,
            &stored,
            "2099-01-01T00:00:05Z",
        );
        assert!(matches!(
            projected_after
                .iter()
                .find(|c| c.provider_id == maple_op)
                .unwrap()
                .usage,
            UsageState::Fresh(_)
        ));

        cancel.cancel();
    }

    #[tokio::test]
    async fn ordinary_coding_probe_rejects_stale_write_after_concurrent_disconnect() {
        struct DisconnectingProbeRunner {
            db: OrderUpWriteDb,
            provider_id: ProviderInstanceId,
        }

        #[async_trait]
        impl CommandRunner for DisconnectingProbeRunner {
            async fn run(&self, _spec: CommandSpec) -> AdapterResult<CommandOutput> {
                // Simulate a disconnect committing while the ordinary probe is running.
                let noop = FakeRunner::new(Vec::new());
                disconnect_provider(
                    &self.db,
                    &noop,
                    ProviderHostMode::LocalBuilder,
                    &self.provider_id,
                    DisconnectProviderRequest {
                        uses: vec![ConnectionUse::AutonomousCoding],
                        force: true,
                    },
                )
                .await
                .unwrap();
                Ok(CommandOutput {
                    status_code: Some(0),
                    stdout: b"OK\n".to_vec(),
                    stderr: Vec::new(),
                })
            }

            async fn run_tail(
                &self,
                spec: CommandSpec,
                _tail_bytes: usize,
            ) -> AdapterResult<CommandOutput> {
                self.run(spec).await
            }
        }

        let (_tmp, db, cancel) = open_test_db().await;
        let policy = maple_policy();
        let provider_id = ProviderInstanceId::parse("kitchen-maple").unwrap();
        let session = start_onboarding_session(
            &db,
            ProviderHostMode::LocalBuilder,
            "alice",
            StartOnboardingRequest {
                provider_id: "kitchen-maple".to_owned(),
                uses: vec![ConnectionUse::AutonomousCoding],
                mechanism: AuthMechanismKind::ApiKey,
                ttl_secs: Some(600),
            },
        )
        .await
        .unwrap();

        let runner = DisconnectingProbeRunner {
            db: db.clone(),
            provider_id: provider_id.clone(),
        };
        let writer = Arc::new(FakeInPlaceWriter::default());
        let err = submit_onboarding_session(
            &db,
            &runner,
            Arc::clone(&writer) as Arc<dyn CredentialStager>,
            ProviderHostMode::LocalBuilder,
            &policy,
            "alice",
            &session.meta().session_id,
            SubmitOnboardingRequest {
                api_key: Some("maple_fixture_token_valid_key".to_owned()),
                account_label: Some("Concurrent Probe".to_owned()),
                verify_coding: true,
                retry_verification: false,
                stage_replacement: false,
                model: None,
            },
        )
        .await
        .unwrap_err();
        assert!(matches!(err, OrderUpError::Conflict(_)));

        let stored = db
            .read_handle()
            .get_provider_connection(provider_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            stored.auth,
            AuthState::Missing,
            "stale ordinary probe must never overwrite a concurrent disconnect"
        );
        let final_sess = get_onboarding_session(&db, "alice", &session.meta().session_id)
            .await
            .unwrap();
        // Concurrent disconnect atomically cancels in-flight onboarding sessions for
        // that provider so neither the stale probe nor any retry can undo disconnect.
        assert_eq!(final_sess.state_name(), "cancelled");

        cancel.cancel();
    }

    #[tokio::test]
    async fn account_change_resets_cached_usage_and_disconnect_disables_dispatch_atomically() {
        let tmp = TempDir::new().unwrap();
        let db_path = tmp.path().join("disconnect.sqlite3");
        let (db, writer) = OrderUpWriteDb::open(&db_path, 8, None).await.unwrap();
        let cancel = CancellationToken::new();
        tokio::spawn({
            let cancel = cancel.clone();
            async move { writer.run(cancel).await }
        });

        let maple_op = ProviderInstanceId::parse("maple").unwrap();
        let maple_cook = ProviderInstanceId::parse("kitchen-maple").unwrap();

        // Seed operator Maple as an UNLABELED connected account with Fresh usage.
        let usage_report = AccountUsageReport {
            report_id: "maple:acct_a".to_owned(),
            source_id: "maple".to_owned(),
            source_label: "Maple".to_owned(),
            provider: Some("maple".to_owned()),
            account_label: None,
            plan_label: Some("Max".to_owned()),
            billing_scope: BillingScope::Subscription,
            billing_evidence: BillingEvidence::VerifiedProviderIdentity {
                provider_account_id: "acct_a".to_owned(),
            },
            observed_at: Some("2026-12-29T20:00:00Z".to_owned()),
            fetched_at: None,
            successful_at: None,
            windows: Vec::new(),
            balances: vec![UsageBalance {
                id: "plan_credits".to_owned(),
                label: "Plan credits".to_owned(),
                unit: "credits".to_owned(),
                used: Some(500.0),
                remaining: Some(199_500.0),
                limit: Some(200_000.0),
                resets_at: None,
                tone: UsageTone::Default,
            }],
            details: Vec::new(),
            is_stale: false,
        };
        db.upsert_provider_connection(StoredProviderConnection {
            provider_id: maple_op.clone(),
            owner: CredentialOwner::Operator,
            install: InstallState::Ready {
                adapter_version: None,
                native_version: None,
            },
            auth: AuthState::Connected {
                account_label: None,
                auth_method: Some("browser_callback".to_owned()),
            },
            verification: VerificationState::NeverChecked,
            usage: UsageState::Fresh(Box::new(usage_report.clone())),
            enrollment: EnrollmentState::Disabled,
            updated_at: "2026-12-29T20:00:00Z".to_owned(),
            revision: 0,
        })
        .await
        .unwrap();

        // Reconnect from unlabeled account to Account B -> cached usage MUST clear!
        let sess = start_onboarding_session(
            &db,
            ProviderHostMode::LocalBuilder,
            "alice",
            StartOnboardingRequest {
                provider_id: "maple".to_owned(),
                uses: vec![ConnectionUse::UsageReporting],
                mechanism: AuthMechanismKind::BrowserCallback,
                ttl_secs: Some(600),
            },
        )
        .await
        .unwrap();
        let noop_runner = FakeRunner::new(Vec::new());
        submit_onboarding_session(
            &db,
            &noop_runner,
            Arc::new(NoopCredentialStager),
            ProviderHostMode::LocalBuilder,
            &AgentPolicy::default(),
            "alice",
            &sess.meta().session_id,
            SubmitOnboardingRequest {
                api_key: None,
                account_label: Some("Account B".to_owned()),
                verify_coding: false,
                retry_verification: false,
                stage_replacement: false,
                model: None,
            },
        )
        .await
        .unwrap();
        let switched = db
            .read_handle()
            .get_provider_connection(maple_op.clone())
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(switched.usage, UsageState::Unavailable { .. }));

        // Pre-change observation (20:00:00Z <= switched.updated_at) MUST stay suppressed
        // in BOTH individual connections and aggregate usage_reports, while a fresh
        // post-change observation (2099-01-01T00:00:00Z > switched.updated_at) MUST resume!
        let stored_switched = vec![switched];
        let pre_change_obs = vec![PaseoUsageObservation {
            report_id: "maple:acct_a".to_owned(),
            source_id: "maple".to_owned(),
            source_label: "Maple".to_owned(),
            provider_hint: Some("maple".to_owned()),
            fetched_at: usage_report.fetched_at.clone(),
            cached_fetched_at: None,
            reading_timestamp_invalid: false,
            state: UsageState::Fresh(Box::new(usage_report.clone())),
        }];
        assert!(
            deduplicate_usage_reports(&pre_change_obs, &stored_switched, false).is_empty(),
            "pre-change usage observation must remain suppressed after account switch"
        );
        let mut post_change_report = usage_report.clone();
        post_change_report.report_id = "maple:acct_b".to_owned();
        post_change_report.account_label = Some("Account B".to_owned());
        post_change_report.billing_evidence = BillingEvidence::VerifiedProviderIdentity {
            provider_account_id: "acct_b".to_owned(),
        };
        post_change_report.observed_at = Some("2099-01-01T00:00:00Z".to_owned());
        post_change_report.fetched_at = Some("2099-01-01T00:00:00Z".to_owned());
        let post_change_obs = vec![PaseoUsageObservation {
            report_id: "maple:acct_b".to_owned(),
            source_id: "maple".to_owned(),
            source_label: "Maple".to_owned(),
            provider_hint: Some("maple".to_owned()),
            fetched_at: post_change_report.fetched_at.clone(),
            cached_fetched_at: None,
            reading_timestamp_invalid: false,
            state: UsageState::Fresh(Box::new(post_change_report.clone())),
        }];
        let pre_change_stale_obs = vec![PaseoUsageObservation {
            report_id: "maple:acct_a".to_owned(),
            source_id: "maple".to_owned(),
            source_label: "Maple".to_owned(),
            provider_hint: Some("maple".to_owned()),
            fetched_at: usage_report.fetched_at.clone(),
            cached_fetched_at: None,
            reading_timestamp_invalid: false,
            state: UsageState::Stale {
                report: Box::new(usage_report.clone()),
                reason: "temporary outage".to_owned(),
            },
        }];
        assert!(
            deduplicate_usage_reports(&pre_change_stale_obs, &stored_switched, true).is_empty(),
            "pre-change stale observation must remain suppressed after account switch"
        );
        let pre_change_rl_obs = vec![PaseoUsageObservation {
            report_id: "maple:acct_a".to_owned(),
            source_id: "maple".to_owned(),
            source_label: "Maple".to_owned(),
            provider_hint: Some("maple".to_owned()),
            fetched_at: usage_report.fetched_at.clone(),
            cached_fetched_at: None,
            reading_timestamp_invalid: false,
            state: UsageState::RateLimited {
                retry_at: Some("2026-12-29T20:05:00Z".to_owned()),
                cached: Some(Box::new(usage_report.clone())),
            },
        }];
        assert!(
            deduplicate_usage_reports(&pre_change_rl_obs, &stored_switched, false).is_empty(),
            "pre-change rate-limited cached report must remain suppressed after account switch"
        );

        let resumed_agg = deduplicate_usage_reports(&post_change_obs, &stored_switched, false);
        assert_eq!(
            resumed_agg.len(),
            1,
            "fresh post-change observation must resume aggregate usage_reports"
        );
        assert_eq!(resumed_agg[0].report_id, "maple:acct_b");
        assert!(!resumed_agg[0].is_stale);

        // Once a post-change reading was fetched, a subsequent temporary Paseo
        // outage (usage_stale = true) or rate-limited cached post-change reading
        // MUST retain the new account's last known balance instead of regressing
        // back to `Account changed`.
        let post_outage_agg = deduplicate_usage_reports(&post_change_obs, &stored_switched, true);
        assert_eq!(
            post_outage_agg.len(),
            1,
            "post-change report must remain visible in aggregate usage during temporary outage"
        );
        assert_eq!(post_outage_agg[0].report_id, "maple:acct_b");
        assert!(post_outage_agg[0].is_stale);

        let post_outage_conns = build_provider_connections(
            ProviderHostMode::LocalBuilder,
            &AgentPolicy::default(),
            &AgentPreferences::default(),
            &[],
            true,
            &post_change_obs,
            true,
            &stored_switched,
            "2099-01-01T00:05:00Z",
        );
        assert!(
            matches!(
                post_outage_conns
                    .iter()
                    .find(|c| c.provider_id == maple_op)
                    .unwrap()
                    .usage,
                UsageState::Stale { ref report, .. } if report.report_id == "maple:acct_b"
            ),
            "post-change observation during temporary outage must surface Stale with the new account balance"
        );

        let post_change_rl_obs = vec![PaseoUsageObservation {
            report_id: "maple:acct_b".to_owned(),
            source_id: "maple".to_owned(),
            source_label: "Maple".to_owned(),
            provider_hint: Some("maple".to_owned()),
            fetched_at: post_change_report.fetched_at.clone(),
            cached_fetched_at: None,
            reading_timestamp_invalid: false,
            state: UsageState::RateLimited {
                retry_at: Some("2099-01-01T00:10:00Z".to_owned()),
                cached: Some(Box::new(post_change_report)),
            },
        }];
        let post_rl_agg = deduplicate_usage_reports(&post_change_rl_obs, &stored_switched, false);
        assert_eq!(post_rl_agg.len(), 1);
        assert_eq!(post_rl_agg[0].report_id, "maple:acct_b");
        let post_rl_conns = build_provider_connections(
            ProviderHostMode::LocalBuilder,
            &AgentPolicy::default(),
            &AgentPreferences::default(),
            &[],
            true,
            &post_change_rl_obs,
            false,
            &stored_switched,
            "2099-01-01T00:06:00Z",
        );
        assert!(matches!(
            post_rl_conns
                .iter()
                .find(|c| c.provider_id == maple_op)
                .unwrap()
                .usage,
            UsageState::RateLimited {
                cached: Some(ref report),
                ..
            } if report.report_id == "maple:acct_b"
        ));

        let resumed_conns = build_provider_connections(
            ProviderHostMode::LocalBuilder,
            &AgentPolicy::default(),
            &AgentPreferences::default(),
            &[],
            true,
            &post_change_obs,
            false,
            &stored_switched,
            "2099-01-01T00:00:05Z",
        );
        assert!(matches!(
            resumed_conns
                .iter()
                .find(|c| c.provider_id == maple_op)
                .unwrap()
                .usage,
            UsageState::Fresh(_)
        ));

        // Insert an active executing coding run and pin `kitchen-maple` as coder.
        db.set_setting(
            "agents".to_owned(),
            serde_json::json!({ "coder": "kitchen-maple", "disabled": [], "revision": 1 }),
        )
        .await
        .unwrap();
        db.insert_run(order_up_db::InsertRunRequest {
            run_id: Some("run-active-1".to_owned()),
            issue_id: 1,
            identifier: "DEMO-1".to_owned(),
            title: "Active coding job".to_owned(),
            instructions: "Complete demo change".to_owned(),
            fingerprint: "fp-demo-1".to_owned(),
            target_id: "demo".to_owned(),
            profile_hash: "hash-1".to_owned(),
            stage_id: String::new(),
            stage_hash: None,
            stage_spec: None,
            task_spec: None,
            feedback_parent: None,
            attach_kind: None,
            initial_stage: "coding".to_owned(),
            initial_summary: "Executing coding run".to_owned(),
        })
        .await
        .unwrap();

        // Unsupported disconnect uses (e.g. --use usage on isolated cook kitchen-maple) and
        // misleading partial disconnects (e.g. --use usage on shared operator maple session)
        // MUST be rejected BEFORE any DB mutation, policy change, or `maple logout`.
        let unsupported_disc = disconnect_provider(
            &db,
            &noop_runner,
            ProviderHostMode::LocalBuilder,
            &maple_cook,
            DisconnectProviderRequest {
                uses: vec![ConnectionUse::UsageReporting],
                force: true,
            },
        )
        .await
        .unwrap_err();
        assert!(matches!(unsupported_disc, OrderUpError::InvalidInput(_)));
        let agents_untouched = db.setting_value("agents").await.unwrap().unwrap();
        assert_eq!(agents_untouched["coder"], "kitchen-maple");

        let partial_op_disc = disconnect_provider(
            &db,
            &noop_runner,
            ProviderHostMode::LocalBuilder,
            &maple_op,
            DisconnectProviderRequest {
                uses: vec![ConnectionUse::UsageReporting],
                force: false,
            },
        )
        .await
        .unwrap_err();
        assert!(matches!(partial_op_disc, OrderUpError::InvalidInput(_)));
        assert!(noop_runner.calls().is_empty());

        // Operator Maple full disconnect (empty uses -> all supported uses) invokes `maple logout`,
        // sets local_credentials_removed, leaves isolated cook untouched, and suppresses stale usage.
        let logout_runner = FakeRunner::new(vec![Ok(CommandOutput {
            status_code: Some(0),
            stdout: Vec::new(),
            stderr: Vec::new(),
        })]);
        let op_disc = disconnect_provider(
            &db,
            &logout_runner,
            ProviderHostMode::LocalBuilder,
            &maple_op,
            DisconnectProviderRequest {
                uses: Vec::new(),
                force: false,
            },
        )
        .await
        .unwrap();
        assert_eq!(
            op_disc.uses,
            vec![
                ConnectionUse::InteractiveSessions,
                ConnectionUse::UsageReporting
            ]
        );
        assert!(op_disc.effect.isolated_cook_unchanged);
        assert!(op_disc.effect.local_credentials_removed);
        assert!(!op_disc.effect.disables_future_jobs);
        assert_eq!(op_disc.effect.active_runs_in_flight, 0);
        assert_eq!(logout_runner.calls().len(), 1);
        assert_eq!(logout_runner.calls()[0].args, vec!["logout"]);

        // Disconnected provider stays AuthState::Missing and suppresses stale Paseo usage.
        let stored_all = db.read_handle().list_provider_connections().await.unwrap();
        let stale_obs = vec![PaseoUsageObservation {
            report_id: "maple:acct_a".to_owned(),
            source_id: "maple".to_owned(),
            source_label: "Maple".to_owned(),
            provider_hint: Some("maple".to_owned()),
            fetched_at: usage_report.fetched_at.clone(),
            cached_fetched_at: None,
            reading_timestamp_invalid: false,
            state: UsageState::Fresh(Box::new(usage_report)),
        }];
        let agg = deduplicate_usage_reports(&stale_obs, &stored_all, false);
        assert!(
            agg.is_empty(),
            "disconnected provider must not leak stale usage in aggregate reports"
        );
        let live_maple = vec![ProviderInfo {
            provider: "maple".to_owned(),
            available: true,
            extra: serde_json::Map::new(),
        }];
        let projected = build_provider_connections(
            ProviderHostMode::LocalBuilder,
            &AgentPolicy::default(),
            &AgentPreferences::default(),
            &live_maple,
            true,
            &stale_obs,
            false,
            &stored_all,
            "2026-12-29T20:15:00Z",
        );
        let op_row = projected
            .iter()
            .find(|c| c.provider_id.canonical_id() == "maple")
            .unwrap();
        assert_eq!(op_row.auth, AuthState::Missing);
        assert!(matches!(
            op_row.usage,
            UsageState::NeedsAuthorization { .. }
        ));

        // Isolated cook disconnect is refused while executing run is active unless force=true.
        let refused = disconnect_provider(
            &db,
            &noop_runner,
            ProviderHostMode::LocalBuilder,
            &maple_cook,
            DisconnectProviderRequest {
                uses: vec![ConnectionUse::AutonomousCoding],
                force: false,
            },
        )
        .await;
        assert!(matches!(refused, Err(OrderUpError::Conflict(_))));

        // Ghost Kitchen remote mode refuses local cook disconnect even with force=true.
        let remote_refused = disconnect_provider(
            &db,
            &noop_runner,
            ProviderHostMode::GhostKitchenRemote,
            &maple_cook,
            DisconnectProviderRequest {
                uses: vec![ConnectionUse::AutonomousCoding],
                force: true,
            },
        )
        .await;
        assert!(matches!(remote_refused, Err(OrderUpError::Conflict(_))));

        // Explicit force=true atomically disables future dispatch in settings.agents,
        // clears coder pin, and reports in-flight runs without claiming cancellation.
        let forced = disconnect_provider(
            &db,
            &noop_runner,
            ProviderHostMode::LocalBuilder,
            &maple_cook,
            DisconnectProviderRequest {
                uses: vec![ConnectionUse::AutonomousCoding],
                force: true,
            },
        )
        .await
        .unwrap();
        assert!(forced.effect.disables_future_jobs);
        assert!(!forced.effect.local_credentials_removed);
        assert!(!forced.effect.isolated_cook_unchanged);
        assert_eq!(forced.effect.active_runs_in_flight, 1);
        assert!(matches!(
            forced.effect.upstream_revocation,
            UpstreamRevocationMode::ProviderDashboardRequired(_)
        ));
        let agents_after = db.setting_value("agents").await.unwrap().unwrap();
        assert!(agents_after["disabled"]
            .as_array()
            .unwrap()
            .iter()
            .any(|v| v.as_str() == Some("kitchen-maple")));
        assert!(agents_after["coder"].is_null());

        cancel.cancel();
    }

    #[tokio::test]
    async fn staged_writer_errors_dispose_verified_and_rollback_promoted_candidates() {
        struct WriterCancellingStager {
            cancel_on_verify: Option<CancellationToken>,
            cancel_on_promote: Option<CancellationToken>,
            discarded: Mutex<Vec<String>>,
            rolled_back: Mutex<Vec<String>>,
            committed: Mutex<Vec<String>>,
        }

        #[async_trait]
        impl CredentialStager for WriterCancellingStager {
            fn replacement_behavior(
                &self,
                _provider_id: &ProviderInstanceId,
                _mechanism: AuthMechanismKind,
            ) -> ReplacementBehavior {
                ReplacementBehavior::StagedVerifiedBeforeActivate(
                    order_up_core::provider_onboarding::StagedReplacementCapability {
                        broker_name: "writer-error-broker".to_owned(),
                    },
                )
            }

            async fn stage_and_verify(
                &self,
                _provider_id: &ProviderInstanceId,
                _candidate_secret: &str,
                model: Option<&str>,
            ) -> Result<StagedCandidateOutcome, OrderUpError> {
                if let Some(ref cancel) = self.cancel_on_verify {
                    cancel.cancel();
                    tokio::task::yield_now().await;
                }
                Ok(StagedCandidateOutcome::Passed(
                    VerifiedStagedCandidate::new(
                        "stg_writer_err_1".to_owned(),
                        "2026-12-29T20:10:00Z".to_owned(),
                        model.map(ToOwned::to_owned),
                    ),
                ))
            }

            async fn promote(
                &self,
                candidate: VerifiedStagedCandidate,
            ) -> Result<PromotedStagedCandidate, OrderUpError> {
                let staged_id = candidate.into_staged_id();
                if let Some(ref cancel) = self.cancel_on_promote {
                    cancel.cancel();
                    tokio::task::yield_now().await;
                }
                Ok(PromotedStagedCandidate::new(staged_id))
            }

            async fn commit_promotion(&self, promoted: PromotedStagedCandidate) {
                self.committed
                    .lock()
                    .unwrap()
                    .push(promoted.into_staged_id());
            }

            async fn rollback_promotion(
                &self,
                promoted: PromotedStagedCandidate,
            ) -> Result<(), RollbackPromotionError> {
                self.rolled_back
                    .lock()
                    .unwrap()
                    .push(promoted.into_staged_id());
                Ok(())
            }

            async fn discard(&self, candidate: VerifiedStagedCandidate) {
                self.discarded
                    .lock()
                    .unwrap()
                    .push(candidate.into_staged_id());
            }

            async fn install_in_place(
                &self,
                _provider_id: &ProviderInstanceId,
                _candidate_secret: &str,
            ) -> Result<(), OrderUpError> {
                Ok(())
            }
        }

        let policy = maple_policy();
        let unused_runner = FakeRunner::new(Vec::new());

        // 1. Writer error on Phase 1 pre-check MUST still dispose VerifiedStagedCandidate.
        let (_tmp1, db1, cancel1) = open_test_db().await;
        let s1 = start_onboarding_session(
            &db1,
            ProviderHostMode::LocalBuilder,
            "alice",
            StartOnboardingRequest {
                provider_id: "kitchen-maple".to_owned(),
                uses: vec![ConnectionUse::AutonomousCoding],
                mechanism: AuthMechanismKind::ApiKey,
                ttl_secs: Some(600),
            },
        )
        .await
        .unwrap();
        let stager1 = Arc::new(WriterCancellingStager {
            cancel_on_verify: Some(cancel1.clone()),
            cancel_on_promote: None,
            discarded: Mutex::new(Vec::new()),
            rolled_back: Mutex::new(Vec::new()),
            committed: Mutex::new(Vec::new()),
        });
        let err1 = submit_onboarding_session(
            &db1,
            &unused_runner,
            Arc::clone(&stager1) as Arc<dyn CredentialStager>,
            ProviderHostMode::LocalBuilder,
            &policy,
            "alice",
            &s1.meta().session_id,
            SubmitOnboardingRequest {
                api_key: Some("maple_fixture_token_valid".to_owned()),
                account_label: Some("Phase 1 Err".to_owned()),
                verify_coding: true,
                retry_verification: false,
                stage_replacement: true,
                model: None,
            },
        )
        .await
        .unwrap_err();
        assert!(matches!(err1, OrderUpError::Database(_)));
        assert_eq!(
            *stager1.discarded.lock().unwrap(),
            vec!["stg_writer_err_1"],
            "Phase 1 writer error must discard VerifiedStagedCandidate"
        );

        // 2. Writer error on Phase 3 finalization MUST roll back PromotedStagedCandidate.
        let (_tmp2, db2, cancel2) = open_test_db().await;
        let s2 = start_onboarding_session(
            &db2,
            ProviderHostMode::LocalBuilder,
            "alice",
            StartOnboardingRequest {
                provider_id: "kitchen-maple".to_owned(),
                uses: vec![ConnectionUse::AutonomousCoding],
                mechanism: AuthMechanismKind::ApiKey,
                ttl_secs: Some(600),
            },
        )
        .await
        .unwrap();
        let stager2 = Arc::new(WriterCancellingStager {
            cancel_on_verify: None,
            cancel_on_promote: Some(cancel2.clone()),
            discarded: Mutex::new(Vec::new()),
            rolled_back: Mutex::new(Vec::new()),
            committed: Mutex::new(Vec::new()),
        });
        let err2 = submit_onboarding_session(
            &db2,
            &unused_runner,
            Arc::clone(&stager2) as Arc<dyn CredentialStager>,
            ProviderHostMode::LocalBuilder,
            &policy,
            "alice",
            &s2.meta().session_id,
            SubmitOnboardingRequest {
                api_key: Some("maple_fixture_token_valid".to_owned()),
                account_label: Some("Phase 3 Err".to_owned()),
                verify_coding: true,
                retry_verification: false,
                stage_replacement: true,
                model: None,
            },
        )
        .await
        .unwrap_err();
        assert!(matches!(err2, OrderUpError::Database(_)));
        assert_eq!(
            *stager2.rolled_back.lock().unwrap(),
            vec!["stg_writer_err_1"],
            "Phase 3 writer error must roll back PromotedStagedCandidate"
        );
        assert!(stager2.committed.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn mid_probe_session_expiry_clears_running_verification_for_ordinary_and_retry_flows() {
        struct ExpiringProbeRunner {
            db: OrderUpWriteDb,
            session_id: String,
        }

        #[async_trait]
        impl CommandRunner for ExpiringProbeRunner {
            async fn run(&self, _spec: CommandSpec) -> AdapterResult<CommandOutput> {
                self.db
                    .expire_onboarding_session_for_test(self.session_id.clone())
                    .await
                    .unwrap();
                Ok(CommandOutput {
                    status_code: Some(0),
                    stdout: b"OK\n".to_vec(),
                    stderr: Vec::new(),
                })
            }

            async fn run_tail(
                &self,
                spec: CommandSpec,
                _tail_bytes: usize,
            ) -> AdapterResult<CommandOutput> {
                self.run(spec).await
            }
        }

        let (_tmp, db, cancel) = open_test_db().await;
        let policy = maple_policy();
        let provider_id = ProviderInstanceId::parse("kitchen-maple").unwrap();

        // 1. Ordinary coding probe finishes after session expiry: session -> Expired,
        //    AND provider_connections.verification MUST NOT stay stuck in Running.
        let s1 = start_onboarding_session(
            &db,
            ProviderHostMode::LocalBuilder,
            "alice",
            StartOnboardingRequest {
                provider_id: "kitchen-maple".to_owned(),
                uses: vec![ConnectionUse::AutonomousCoding],
                mechanism: AuthMechanismKind::ApiKey,
                ttl_secs: Some(600),
            },
        )
        .await
        .unwrap();
        let expiring_runner1 = ExpiringProbeRunner {
            db: db.clone(),
            session_id: s1.meta().session_id.clone(),
        };
        let writer = Arc::new(FakeInPlaceWriter::default());
        let err1 = submit_onboarding_session(
            &db,
            &expiring_runner1,
            Arc::clone(&writer) as Arc<dyn CredentialStager>,
            ProviderHostMode::LocalBuilder,
            &policy,
            "alice",
            &s1.meta().session_id,
            SubmitOnboardingRequest {
                api_key: Some("maple_fixture_token_valid".to_owned()),
                account_label: Some("Expiring Ordinary".to_owned()),
                verify_coding: true,
                retry_verification: false,
                stage_replacement: false,
                model: None,
            },
        )
        .await
        .unwrap_err();
        assert!(matches!(err1, OrderUpError::Conflict(_)));
        let conn_after_1 = db
            .read_handle()
            .get_provider_connection(provider_id.clone())
            .await
            .unwrap()
            .unwrap();
        assert!(
            !matches!(conn_after_1.verification, VerificationState::Running { .. }),
            "ordinary mid-probe expiry must clear Running verification, got {:?}",
            conn_after_1.verification
        );
        assert!(matches!(
            conn_after_1.verification,
            VerificationState::Failed(VerificationFailure {
                credential_saved: true,
                ..
            })
        ));
        let sess1_after = get_onboarding_session(&db, "alice", &s1.meta().session_id)
            .await
            .unwrap();
        assert_eq!(sess1_after.state_name(), "expired");

        // 2. Retry verification probe finishes after session expiry: session -> Expired,
        //    AND provider_connections.verification MUST NOT stay stuck in Running.
        let s2 = start_onboarding_session(
            &db,
            ProviderHostMode::LocalBuilder,
            "alice",
            StartOnboardingRequest {
                provider_id: "kitchen-maple".to_owned(),
                uses: vec![ConnectionUse::AutonomousCoding],
                mechanism: AuthMechanismKind::ApiKey,
                ttl_secs: Some(600),
            },
        )
        .await
        .unwrap();
        let initial_fail_runner = FakeRunner::new(vec![Ok(CommandOutput {
            status_code: Some(1),
            stdout: Vec::new(),
            stderr: b"connection refused to loopback proxy".to_vec(),
        })]);
        let failed_save = submit_onboarding_session(
            &db,
            &initial_fail_runner,
            Arc::clone(&writer) as Arc<dyn CredentialStager>,
            ProviderHostMode::LocalBuilder,
            &policy,
            "alice",
            &s2.meta().session_id,
            SubmitOnboardingRequest {
                api_key: Some("maple_fixture_token_valid_2".to_owned()),
                account_label: Some("Expiring Retry".to_owned()),
                verify_coding: true,
                retry_verification: false,
                stage_replacement: false,
                model: None,
            },
        )
        .await
        .unwrap();
        assert_eq!(failed_save.state_name(), "credential_saved_failed_verify");

        let expiring_runner2 = ExpiringProbeRunner {
            db: db.clone(),
            session_id: s2.meta().session_id.clone(),
        };
        let err2 = submit_onboarding_session(
            &db,
            &expiring_runner2,
            Arc::new(NoopCredentialStager),
            ProviderHostMode::LocalBuilder,
            &policy,
            "alice",
            &s2.meta().session_id,
            SubmitOnboardingRequest {
                api_key: None,
                account_label: None,
                verify_coding: false,
                retry_verification: true,
                stage_replacement: false,
                model: None,
            },
        )
        .await
        .unwrap_err();
        assert!(matches!(err2, OrderUpError::Conflict(_)));
        let conn_after_2 = db
            .read_handle()
            .get_provider_connection(provider_id)
            .await
            .unwrap()
            .unwrap();
        assert!(
            !matches!(conn_after_2.verification, VerificationState::Running { .. }),
            "retry mid-probe expiry must clear Running verification, got {:?}",
            conn_after_2.verification
        );
        let sess2_after = get_onboarding_session(&db, "alice", &s2.meta().session_id)
            .await
            .unwrap();
        assert_eq!(sess2_after.state_name(), "expired");

        cancel.cancel();
    }

    #[tokio::test]
    async fn rollback_46_to_45_to_46_rejects_pre_rollback_retry_on_rotated_connection_and_preserves_history(
    ) {
        let tmp = TempDir::new().unwrap();
        let db_path = tmp.path().join("rollback46.sqlite3");
        let (db, writer) = OrderUpWriteDb::open(&db_path, 8, None).await.unwrap();
        let cancel = CancellationToken::new();
        let writer_handle = tokio::spawn({
            let cancel = cancel.clone();
            async move { writer.run(cancel).await }
        });

        let provider_id = ProviderInstanceId::parse("kitchen-maple").unwrap();
        let mut policy_no_model = AgentPolicy::default();
        policy_no_model.providers.insert(
            "kitchen-maple".to_owned(),
            ProviderSpec {
                adapter: Some("opencode".to_owned()),
                family: Some("maple".to_owned()),
                models: Vec::new(), // triggers prepare_probe failure -> binds saved_connection_revision = 1
                ..ProviderSpec::default()
            },
        );
        let policy_with_model = maple_policy();
        let noop_runner = FakeRunner::new(Vec::new());

        // 0. Seed unrelated historical onboarding record (operator Maple Ready) to verify
        //    rollback/re-upgrade preserves unrelated history untouched.
        let s_unrelated = start_onboarding_session(
            &db,
            ProviderHostMode::LocalBuilder,
            "alice",
            StartOnboardingRequest {
                provider_id: "maple".to_owned(),
                uses: vec![ConnectionUse::UsageReporting],
                mechanism: AuthMechanismKind::BrowserCallback,
                ttl_secs: Some(600),
            },
        )
        .await
        .unwrap();
        let unrelated_ready = submit_onboarding_session(
            &db,
            &noop_runner,
            Arc::new(NoopCredentialStager),
            ProviderHostMode::LocalBuilder,
            &policy_with_model,
            "alice",
            &s_unrelated.meta().session_id,
            SubmitOnboardingRequest {
                api_key: None,
                account_label: Some("Unrelated History".to_owned()),
                verify_coding: false,
                retry_verification: false,
                stage_replacement: false,
                model: None,
            },
        )
        .await
        .unwrap();
        assert_eq!(unrelated_ready.state_name(), "ready");

        // 1. Initial coding onboarding fails probe preparation -> binds retry to revision 1.
        let in_place_writer = Arc::new(FakeInPlaceWriter::default());
        let s_old = start_onboarding_session(
            &db,
            ProviderHostMode::LocalBuilder,
            "alice",
            StartOnboardingRequest {
                provider_id: "kitchen-maple".to_owned(),
                uses: vec![ConnectionUse::AutonomousCoding],
                mechanism: AuthMechanismKind::ApiKey,
                ttl_secs: Some(600),
            },
        )
        .await
        .unwrap();
        let old_failed = submit_onboarding_session(
            &db,
            &noop_runner,
            Arc::clone(&in_place_writer) as Arc<dyn CredentialStager>,
            ProviderHostMode::LocalBuilder,
            &policy_no_model,
            "alice",
            &s_old.meta().session_id,
            SubmitOnboardingRequest {
                api_key: Some("maple_fixture_token_old_rev1".to_owned()),
                account_label: Some("Old Account A".to_owned()),
                verify_coding: true,
                retry_verification: false,
                stage_replacement: false,
                model: None,
            },
        )
        .await
        .unwrap();
        let PersistedOnboardingSession::CredentialSavedFailedVerify(
            order_up_core::provider_onboarding::PersistedCredentialSavedFailedVerifySession {
                saved_connection_revision,
                ..
            },
        ) = old_failed
        else {
            panic!("expected CredentialSavedFailedVerify, got {old_failed:?}");
        };
        assert_eq!(saved_connection_revision, Some(1));

        // 1b. Also seed an in-flight `verifying` session AND its associated `running`
        //     verification state on `kitchen-openrouter` at version 46 so we prove
        //     `0046.down.sql` expires BOTH `verifying` and `credential_saved_failed_verify`
        //     AND clears orphaned `running` states independently.
        let now_unix = db.now().unix_timestamp();
        let openrouter_cook_id = ProviderInstanceId::parse("kitchen-openrouter").unwrap();
        db.upsert_provider_connection(StoredProviderConnection {
            provider_id: openrouter_cook_id.clone(),
            owner: CredentialOwner::IsolatedCook,
            install: InstallState::Ready {
                adapter_version: None,
                native_version: None,
            },
            auth: AuthState::Connected {
                account_label: Some("OpenRouter Cook".to_owned()),
                auth_method: Some("api_key".to_owned()),
            },
            verification: VerificationState::Running {
                started_at: "2026-12-29T20:00:00Z".to_owned(),
            },
            usage: UsageState::Unsupported { reason: None },
            enrollment: EnrollmentState::Disabled,
            updated_at: "2026-12-29T20:00:00Z".to_owned(),
            revision: 0,
        })
        .await
        .unwrap();
        let s_old_verifying: PersistedOnboardingSession = OnboardingSession::<Starting>::new(
            "onb_v46_verifying".to_owned(),
            "alice".to_owned(),
            openrouter_cook_id.clone(),
            vec![ConnectionUse::AutonomousCoding],
            AuthMechanismKind::ApiKey,
            now_unix,
            now_unix + 600,
        )
        .unwrap()
        .present_challenge(now_unix)
        .begin_verification("alice", now_unix)
        .unwrap()
        .into();
        assert_eq!(
            db.create_onboarding_session(s_old_verifying.clone(), now_unix)
                .await
                .unwrap(),
            CreateOnboardingSessionOutcome::Created
        );

        // 2. Rotate kitchen-maple to Account B (new credentials, verified Ready, revision > 1).
        let rot_runner = FakeRunner::new(vec![Ok(CommandOutput {
            status_code: Some(0),
            stdout: b"OK\n".to_vec(),
            stderr: Vec::new(),
        })]);
        let s_rot = start_onboarding_session(
            &db,
            ProviderHostMode::LocalBuilder,
            "alice",
            StartOnboardingRequest {
                provider_id: "kitchen-maple".to_owned(),
                uses: vec![ConnectionUse::AutonomousCoding],
                mechanism: AuthMechanismKind::ApiKey,
                ttl_secs: Some(600),
            },
        )
        .await
        .unwrap();
        let rot_ready = submit_onboarding_session(
            &db,
            &rot_runner,
            Arc::clone(&in_place_writer) as Arc<dyn CredentialStager>,
            ProviderHostMode::LocalBuilder,
            &policy_with_model,
            "alice",
            &s_rot.meta().session_id,
            SubmitOnboardingRequest {
                api_key: Some("maple_fixture_token_rotated_b".to_owned()),
                account_label: Some("Rotated Account B".to_owned()),
                verify_coding: true,
                retry_verification: false,
                stage_replacement: false,
                model: None,
            },
        )
        .await
        .unwrap();
        assert_eq!(rot_ready.state_name(), "ready");
        let before_rollback = db
            .read_handle()
            .get_provider_connection(provider_id.clone())
            .await
            .unwrap()
            .unwrap();
        assert!(before_rollback.revision > 1);

        // 3a. Shut down writer and downgrade 46 -> 45 ONLY, then assert intermediate
        //     version-45 state to prove `0046.down.sql` works independently.
        drop(db);
        cancel.cancel();
        let _ = writer_handle.await;

        order_up_db::migrations::migrate_down_to_45_for_test(&db_path)
            .await
            .unwrap();

        let (old_state_v45, old_json_v45) =
            order_up_db::migrations::read_onboarding_session_raw_for_test(
                &db_path,
                &s_old.meta().session_id,
            )
            .await
            .unwrap()
            .expect("s_old row present at v45");
        assert_eq!(
            old_state_v45, "expired",
            "0046.down.sql must expire credential_saved_failed_verify independently"
        );
        let decoded_old_v45: PersistedOnboardingSession =
            serde_json::from_str(&old_json_v45).unwrap();
        assert_eq!(decoded_old_v45.state_name(), "expired");
        assert!(!old_json_v45.contains("saved_connection_revision"));

        let (ver_state_v45, ver_json_v45) =
            order_up_db::migrations::read_onboarding_session_raw_for_test(
                &db_path,
                "onb_v46_verifying",
            )
            .await
            .unwrap()
            .expect("s_old_verifying row present at v45");
        assert_eq!(
            ver_state_v45, "expired",
            "0046.down.sql must expire verifying sessions independently"
        );
        let decoded_ver_v45: PersistedOnboardingSession =
            serde_json::from_str(&ver_json_v45).unwrap();
        assert_eq!(decoded_ver_v45.state_name(), "expired");

        let or_verif_v45_raw =
            order_up_db::migrations::read_provider_connection_verification_raw_for_test(
                &db_path,
                "kitchen-openrouter",
            )
            .await
            .unwrap()
            .expect("kitchen-openrouter row present at v45");
        let or_verif_v45: VerificationState = serde_json::from_str(&or_verif_v45_raw).unwrap();
        assert_eq!(
            or_verif_v45,
            VerificationState::NeverChecked,
            "0046.down.sql must clear orphaned running verification for expired verifying sessions"
        );
        let maple_verif_v45_raw =
            order_up_db::migrations::read_provider_connection_verification_raw_for_test(
                &db_path,
                "kitchen-maple",
            )
            .await
            .unwrap()
            .expect("kitchen-maple row present at v45");
        let maple_verif_v45: VerificationState =
            serde_json::from_str(&maple_verif_v45_raw).unwrap();
        assert!(
            matches!(maple_verif_v45, VerificationState::Passed { .. }),
            "0046.down.sql must preserve non-running verification state on unrelated rows"
        );

        let (unrel_state_v45, _) = order_up_db::migrations::read_onboarding_session_raw_for_test(
            &db_path,
            &s_unrelated.meta().session_id,
        )
        .await
        .unwrap()
        .expect("unrelated ready session preserved at v45");
        assert_eq!(unrel_state_v45, "ready");

        // 3b. While STILL at version 45, seed fresh v45 `credential_saved_failed_verify`,
        //     `verifying`, AND matching `running` connection row for `kitchen-codex`, then
        //     upgrade 45 -> 46 to prove `0046.up.sql` works independently for all three.
        let codex_cook_id = ProviderInstanceId::parse("kitchen-codex").unwrap();
        let v45_codex_conn = StoredProviderConnection {
            provider_id: codex_cook_id.clone(),
            owner: CredentialOwner::IsolatedCook,
            install: InstallState::Ready {
                adapter_version: None,
                native_version: None,
            },
            auth: AuthState::Connected {
                account_label: Some("Codex Cook".to_owned()),
                auth_method: Some("device_code".to_owned()),
            },
            verification: VerificationState::Running {
                started_at: "2026-12-29T20:05:00Z".to_owned(),
            },
            usage: UsageState::Unsupported { reason: None },
            enrollment: EnrollmentState::Disabled,
            updated_at: "2026-12-29T20:05:00Z".to_owned(),
            revision: 0,
        };
        order_up_db::migrations::insert_provider_connection_v45_raw_for_test(
            &db_path,
            &v45_codex_conn,
        )
        .await
        .unwrap();
        let v45_retry: PersistedOnboardingSession = OnboardingSession::<Starting>::new(
            "onb_v45_retry".to_owned(),
            "alice".to_owned(),
            provider_id.clone(),
            vec![ConnectionUse::AutonomousCoding],
            AuthMechanismKind::ApiKey,
            now_unix,
            now_unix + 600,
        )
        .unwrap()
        .present_challenge(now_unix)
        .begin_verification("alice", now_unix)
        .unwrap()
        .mark_verification_failed(
            VerificationFailure {
                failed_at: "2026-12-29T20:00:00Z".to_owned(),
                credential_saved: true,
                category: VerificationFailureCategory::ProxyOutage,
                message: "proxy unreachable".to_owned(),
            },
            Some(1),
            now_unix,
        )
        .into();
        let v45_verifying: PersistedOnboardingSession = OnboardingSession::<Starting>::new(
            "onb_v45_verifying".to_owned(),
            "alice".to_owned(),
            codex_cook_id.clone(),
            vec![ConnectionUse::AutonomousCoding],
            AuthMechanismKind::DeviceCode,
            now_unix,
            now_unix + 600,
        )
        .unwrap()
        .present_challenge(now_unix)
        .begin_verification("alice", now_unix)
        .unwrap()
        .into();
        order_up_db::migrations::insert_onboarding_session_raw_for_test(&db_path, &v45_retry)
            .await
            .unwrap();
        order_up_db::migrations::insert_onboarding_session_raw_for_test(&db_path, &v45_verifying)
            .await
            .unwrap();

        order_up_db::migrations::migrate_up_latest_for_test(&db_path)
            .await
            .unwrap();

        let (db2, writer2) = OrderUpWriteDb::open(&db_path, 8, None).await.unwrap();
        let cancel2 = CancellationToken::new();
        let writer_handle2 = tokio::spawn({
            let cancel2 = cancel2.clone();
            async move { writer2.run(cancel2).await }
        });

        // Unrelated history and rotated Account B connection are preserved intact.
        let unrelated_after = get_onboarding_session(&db2, "alice", &s_unrelated.meta().session_id)
            .await
            .unwrap();
        assert_eq!(unrelated_after.state_name(), "ready");
        let rot_after = get_onboarding_session(&db2, "alice", &s_rot.meta().session_id)
            .await
            .unwrap();
        assert_eq!(rot_after.state_name(), "ready");

        // Both v45-seeded sessions were independently expired by `0046.up.sql`, and
        // kitchen-codex's orphaned `running` verification was cleared to `NeverChecked`
        // so `derive_next_action` offers `VerifyCoding` instead of stalling at `None`.
        assert_eq!(
            get_onboarding_session(&db2, "alice", "onb_v45_retry")
                .await
                .unwrap()
                .state_name(),
            "expired"
        );
        assert_eq!(
            get_onboarding_session(&db2, "alice", "onb_v45_verifying")
                .await
                .unwrap()
                .state_name(),
            "expired"
        );
        let codex_after_up = db2
            .read_handle()
            .get_provider_connection(codex_cook_id)
            .await
            .unwrap()
            .expect("kitchen-codex row present after 45 -> 46");
        assert_eq!(
            codex_after_up.verification,
            VerificationState::NeverChecked,
            "0046.up.sql must clear orphaned running verification for expired verifying sessions"
        );
        assert_eq!(
            order_up_core::provider_onboarding::derive_next_action(
                ProviderHostMode::LocalBuilder,
                codex_after_up.owner,
                &codex_after_up.install,
                &codex_after_up.auth,
                &codex_after_up.verification,
                &codex_after_up.usage,
                &codex_after_up.enrollment,
            ),
            NextProviderAction::VerifyCoding
        );

        let conn_after_rt = db2
            .read_handle()
            .get_provider_connection(provider_id.clone())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(conn_after_rt.revision, 1);
        assert_eq!(
            conn_after_rt.auth,
            AuthState::Connected {
                account_label: Some("Rotated Account B".to_owned()),
                auth_method: Some("api_key".to_owned()),
            }
        );

        // Both pre-rollback (`s_old`) and v45-era (`onb_v45_retry`) retry sessions MUST be
        // rejected before expiry with ZERO probe invocations and ZERO connection writes.
        let probe_must_not_run = FakeRunner::new(Vec::new());
        for stale_sid in [s_old.meta().session_id.as_str(), "onb_v45_retry"] {
            let retry_err = submit_onboarding_session(
                &db2,
                &probe_must_not_run,
                Arc::clone(&in_place_writer) as Arc<dyn CredentialStager>,
                ProviderHostMode::LocalBuilder,
                &policy_with_model,
                "alice",
                stale_sid,
                SubmitOnboardingRequest {
                    api_key: None,
                    account_label: Some("Old Account A".to_owned()),
                    verify_coding: false,
                    retry_verification: true,
                    stage_replacement: false,
                    model: None,
                },
            )
            .await
            .unwrap_err();
            assert!(matches!(retry_err, OrderUpError::Conflict(_)));
        }
        assert!(
            probe_must_not_run.calls().is_empty(),
            "rejected pre-rollback retries must never invoke a verification probe"
        );
        let conn_unchanged = db2
            .read_handle()
            .get_provider_connection(provider_id.clone())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            conn_unchanged, conn_after_rt,
            "rejected pre-rollback retries must never modify rotated provider_connections row"
        );

        // 4. Fresh-session control after 46 -> 45 -> 46: fails verification once, then
        //    retries verification against its new post-upgrade revision and succeeds Ready.
        let fresh_runner = FakeRunner::new(vec![
            Ok(CommandOutput {
                status_code: Some(1),
                stdout: Vec::new(),
                stderr: b"connection refused to loopback proxy".to_vec(),
            }),
            Ok(CommandOutput {
                status_code: Some(0),
                stdout: b"OK\n".to_vec(),
                stderr: Vec::new(),
            }),
        ]);
        let s_fresh = start_onboarding_session(
            &db2,
            ProviderHostMode::LocalBuilder,
            "alice",
            StartOnboardingRequest {
                provider_id: "kitchen-maple".to_owned(),
                uses: vec![ConnectionUse::AutonomousCoding],
                mechanism: AuthMechanismKind::ApiKey,
                ttl_secs: Some(600),
            },
        )
        .await
        .unwrap();
        let fresh_failed = submit_onboarding_session(
            &db2,
            &fresh_runner,
            Arc::clone(&in_place_writer) as Arc<dyn CredentialStager>,
            ProviderHostMode::LocalBuilder,
            &policy_with_model,
            "alice",
            &s_fresh.meta().session_id,
            SubmitOnboardingRequest {
                api_key: Some("maple_fixture_token_fresh_c".to_owned()),
                account_label: Some("Fresh Account C".to_owned()),
                verify_coding: true,
                retry_verification: false,
                stage_replacement: false,
                model: None,
            },
        )
        .await
        .unwrap();
        assert_eq!(fresh_failed.state_name(), "credential_saved_failed_verify");

        let fresh_ready = submit_onboarding_session(
            &db2,
            &fresh_runner,
            Arc::clone(&in_place_writer) as Arc<dyn CredentialStager>,
            ProviderHostMode::LocalBuilder,
            &policy_with_model,
            "alice",
            &s_fresh.meta().session_id,
            SubmitOnboardingRequest {
                api_key: None,
                account_label: None,
                verify_coding: false,
                retry_verification: true,
                stage_replacement: false,
                model: None,
            },
        )
        .await
        .unwrap();
        assert_eq!(fresh_ready.state_name(), "ready");
        assert_eq!(fresh_runner.calls().len(), 2);

        drop(db2);
        cancel2.cancel();
        let _ = writer_handle2.await;
    }

    #[tokio::test]
    async fn credential_bearing_and_staged_retries_are_rejected_before_claiming_session() {
        let (_tmp, db, cancel) = open_test_db().await;
        let policy = maple_policy();
        let provider_id = ProviderInstanceId::parse("kitchen-maple").unwrap();
        let runner = FakeRunner::new(vec![
            Ok(CommandOutput {
                status_code: Some(1),
                stdout: Vec::new(),
                stderr: b"connection refused to loopback proxy".to_vec(),
            }),
            Ok(CommandOutput {
                status_code: Some(0),
                stdout: b"OK\n".to_vec(),
                stderr: Vec::new(),
            }),
        ]);
        let stager = Arc::new(FakeInPlaceWriter::default());

        // 1. Save credentials and fail initial probe -> session enters credential_saved_failed_verify.
        let started = start_onboarding_session(
            &db,
            ProviderHostMode::LocalBuilder,
            "alice",
            StartOnboardingRequest {
                provider_id: "kitchen-maple".to_owned(),
                uses: vec![ConnectionUse::AutonomousCoding],
                mechanism: AuthMechanismKind::ApiKey,
                ttl_secs: Some(600),
            },
        )
        .await
        .unwrap();
        let sid = started.meta().session_id.clone();

        let failed = submit_onboarding_session(
            &db,
            &runner,
            Arc::clone(&stager) as Arc<dyn CredentialStager>,
            ProviderHostMode::LocalBuilder,
            &policy,
            "alice",
            &sid,
            SubmitOnboardingRequest {
                api_key: Some("maple_fixture_token_initial".to_owned()),
                account_label: Some("Saved Key".to_owned()),
                verify_coding: true,
                retry_verification: false,
                stage_replacement: false,
                model: None,
            },
        )
        .await
        .unwrap();
        assert_eq!(failed.state_name(), "credential_saved_failed_verify");
        assert_eq!(runner.calls().len(), 1);
        assert_eq!(stager.installed.lock().unwrap().len(), 1);
        let conn_before = db
            .read_handle()
            .get_provider_connection(provider_id.clone())
            .await
            .unwrap()
            .expect("saved connection persisted");

        // 2. Credential-bearing retry MUST be rejected with InvalidInput BEFORE claiming
        //    the session, installing any secret, or running any probe.
        let err_with_key = submit_onboarding_session(
            &db,
            &runner,
            Arc::clone(&stager) as Arc<dyn CredentialStager>,
            ProviderHostMode::LocalBuilder,
            &policy,
            "alice",
            &sid,
            SubmitOnboardingRequest {
                api_key: Some("maple_fixture_token_forbidden_on_retry".to_owned()),
                account_label: Some("Should Not Overwrite".to_owned()),
                verify_coding: true,
                retry_verification: true,
                stage_replacement: false,
                model: None,
            },
        )
        .await
        .unwrap_err();
        assert!(matches!(err_with_key, OrderUpError::InvalidInput(_)));
        assert_eq!(
            runner.calls().len(),
            1,
            "credential-bearing retry must invoke zero probes"
        );
        assert_eq!(
            stager.installed.lock().unwrap().len(),
            1,
            "credential-bearing retry must not install new secret"
        );
        assert_eq!(
            db.read_handle()
                .get_provider_connection(provider_id.clone())
                .await
                .unwrap()
                .unwrap(),
            conn_before
        );
        assert_eq!(
            get_onboarding_session(&db, "alice", &sid)
                .await
                .unwrap()
                .state_name(),
            "credential_saved_failed_verify"
        );

        // 3. Staged-replacement flag combined with retry_verification MUST also be rejected
        //    before claiming the session or running a probe.
        let err_with_staged = submit_onboarding_session(
            &db,
            &runner,
            Arc::clone(&stager) as Arc<dyn CredentialStager>,
            ProviderHostMode::LocalBuilder,
            &policy,
            "alice",
            &sid,
            SubmitOnboardingRequest {
                api_key: None,
                account_label: None,
                verify_coding: true,
                retry_verification: true,
                stage_replacement: true,
                model: None,
            },
        )
        .await
        .unwrap_err();
        assert!(matches!(err_with_staged, OrderUpError::InvalidInput(_)));
        assert_eq!(runner.calls().len(), 1);
        assert_eq!(
            db.read_handle()
                .get_provider_connection(provider_id.clone())
                .await
                .unwrap()
                .unwrap(),
            conn_before
        );
        assert_eq!(
            get_onboarding_session(&db, "alice", &sid)
                .await
                .unwrap()
                .state_name(),
            "credential_saved_failed_verify"
        );

        // 4. Clean retry without new credentials or stage_replacement still succeeds.
        let ready = submit_onboarding_session(
            &db,
            &runner,
            Arc::clone(&stager) as Arc<dyn CredentialStager>,
            ProviderHostMode::LocalBuilder,
            &policy,
            "alice",
            &sid,
            SubmitOnboardingRequest {
                api_key: None,
                account_label: None,
                verify_coding: false,
                retry_verification: true,
                stage_replacement: false,
                model: None,
            },
        )
        .await
        .unwrap();
        assert_eq!(ready.state_name(), "ready");
        assert_eq!(runner.calls().len(), 2);

        cancel.cancel();
    }

    #[tokio::test]
    async fn unbrokered_ordinary_replacement_refuses_api_key_and_setup_token_without_probe_or_mutation(
    ) {
        let (_tmp, db, cancel) = open_test_db().await;
        let mut policy = maple_policy();
        policy.providers.insert(
            "kitchen-claude".to_owned(),
            ProviderSpec {
                adapter: Some("claude".to_owned()),
                family: Some("claude".to_owned()),
                models: vec!["claude-sonnet-4-6".to_owned()],
                ..ProviderSpec::default()
            },
        );

        let maple_id = ProviderInstanceId::parse("kitchen-maple").unwrap();
        let claude_id = ProviderInstanceId::parse("kitchen-claude").unwrap();

        for (pid, label, auth_method, model) in [
            (&maple_id, "Existing Maple Key", "api_key", "kimi-k2-5"),
            (
                &claude_id,
                "Existing Claude Token",
                "setup_token",
                "claude-sonnet-4-6",
            ),
        ] {
            db.upsert_provider_connection(StoredProviderConnection {
                provider_id: pid.clone(),
                owner: CredentialOwner::IsolatedCook,
                install: InstallState::Ready {
                    adapter_version: None,
                    native_version: None,
                },
                auth: AuthState::Connected {
                    account_label: Some(label.to_owned()),
                    auth_method: Some(auth_method.to_owned()),
                },
                verification: VerificationState::Passed {
                    verified_at: "2026-12-29T20:00:00Z".to_owned(),
                    model: Some(model.to_owned()),
                },
                usage: UsageState::Unsupported { reason: None },
                enrollment: EnrollmentState::Enabled {
                    roles: vec!["coder".to_owned()],
                },
                updated_at: "2026-12-29T20:00:00Z".to_owned(),
                revision: 0,
            })
            .await
            .unwrap();
        }

        let maple_before = db
            .read_handle()
            .get_provider_connection(maple_id.clone())
            .await
            .unwrap()
            .expect("maple seeded");
        let claude_before = db
            .read_handle()
            .get_provider_connection(claude_id.clone())
            .await
            .unwrap()
            .expect("claude seeded");
        let runner = FakeRunner::new(Vec::new());

        for (pid, mechanism, candidate_secret, before) in [
            (
                &maple_id,
                AuthMechanismKind::ApiKey,
                "maple_fixture_replacement_refused_001",
                &maple_before,
            ),
            (
                &claude_id,
                AuthMechanismKind::SetupToken,
                "claude_setup_token_replacement_refused_002",
                &claude_before,
            ),
        ] {
            let sess = start_onboarding_session(
                &db,
                ProviderHostMode::LocalBuilder,
                "alice",
                StartOnboardingRequest {
                    provider_id: pid.canonical_id(),
                    uses: vec![ConnectionUse::AutonomousCoding],
                    mechanism,
                    ttl_secs: Some(600),
                },
            )
            .await
            .unwrap();
            let err = submit_onboarding_session(
                &db,
                &runner,
                Arc::new(NoopCredentialStager),
                ProviderHostMode::LocalBuilder,
                &policy,
                "alice",
                &sess.meta().session_id,
                SubmitOnboardingRequest {
                    api_key: Some(candidate_secret.to_owned()),
                    account_label: Some("Replacement Must Not Apply".to_owned()),
                    verify_coding: true,
                    retry_verification: false,
                    stage_replacement: false,
                    model: None,
                },
            )
            .await
            .unwrap_err();
            assert!(
                matches!(err, OrderUpError::Conflict(_)),
                "ordinary unbrokered replacement for {} must fail closed with Conflict, got {err:?}",
                pid.canonical_id()
            );
            assert!(
                !err.to_string().contains(candidate_secret),
                "error message must never leak submitted secret"
            );
            assert_eq!(
                db.read_handle()
                    .get_provider_connection(pid.clone())
                    .await
                    .unwrap()
                    .unwrap(),
                *before,
                "unbrokered ordinary replacement must leave existing connection and revision untouched"
            );
        }

        assert!(
            runner.calls().is_empty(),
            "unbrokered ordinary replacement must invoke zero probes"
        );
        cancel.cancel();
    }

    #[tokio::test]
    async fn explicit_verify_after_disconnect_restores_connected_auth_without_reenabling_dispatch()
    {
        let (_tmp, db, cancel) = open_test_db().await;
        let policy = maple_policy();
        let provider_id = ProviderInstanceId::parse("kitchen-maple").unwrap();

        // 1. Seed a connected, verified, enrolled cook provider.
        db.upsert_provider_connection(StoredProviderConnection {
            provider_id: provider_id.clone(),
            owner: CredentialOwner::IsolatedCook,
            install: InstallState::Ready {
                adapter_version: None,
                native_version: None,
            },
            auth: AuthState::Connected {
                account_label: Some("Initial Key".to_owned()),
                auth_method: Some("api_key".to_owned()),
            },
            verification: VerificationState::Passed {
                verified_at: "2026-12-29T20:00:00Z".to_owned(),
                model: Some("kimi-k2-5".to_owned()),
            },
            usage: UsageState::Unsupported { reason: None },
            enrollment: EnrollmentState::Enabled {
                roles: vec!["coder".to_owned()],
            },
            updated_at: "2026-12-29T20:00:00Z".to_owned(),
            revision: 0,
        })
        .await
        .unwrap();
        db.set_setting(
            "agents".to_owned(),
            serde_json::json!({
                "coder": "kitchen-maple",
                "disabled": [],
                "revision": 1
            }),
        )
        .await
        .unwrap();

        // 2. Disconnect sets AuthState::Missing and disables dispatch in settings.agents.
        let noop_runner = FakeRunner::new(Vec::new());
        let outcome = disconnect_provider(
            &db,
            &noop_runner,
            ProviderHostMode::LocalBuilder,
            &provider_id,
            DisconnectProviderRequest {
                uses: vec![ConnectionUse::AutonomousCoding],
                force: true,
            },
        )
        .await
        .unwrap();
        assert_eq!(outcome.auth, AuthState::Missing);
        assert!(outcome.effect.disables_future_jobs);

        // 3. Operator reinstalls credential via host helper and runs explicit verification.
        let verify_runner = FakeRunner::new(vec![Ok(CommandOutput {
            status_code: Some(0),
            stdout: b"OK\n".to_vec(),
            stderr: Vec::new(),
        })]);
        let verification = run_targeted_verification(
            &db,
            &verify_runner,
            ProviderHostMode::LocalBuilder,
            &policy,
            &provider_id,
            None,
            None,
        )
        .await
        .unwrap();
        assert!(matches!(verification, VerificationState::Passed { .. }));

        // 4. Persisted auth is restored to Connected, while settings.agents STILL
        //    keeps kitchen-maple disabled (dispatch is never silently re-enabled).
        let stored_after = db
            .read_handle()
            .get_provider_connection(provider_id.clone())
            .await
            .unwrap()
            .expect("connection present");
        assert!(
            matches!(stored_after.auth, AuthState::Connected { .. }),
            "explicit verify pass must restore Connected auth, got {:?}",
            stored_after.auth
        );
        let agents_after = db
            .read_handle()
            .setting_json("agents")
            .await
            .unwrap()
            .expect("settings.agents present");
        let prefs: AgentPreferences = serde_json::from_value(agents_after.clone()).unwrap();
        assert!(
            agents_after["disabled"]
                .as_array()
                .unwrap()
                .iter()
                .any(|v| v.as_str() == Some("kitchen-maple")),
            "verify must not silently re-enable disabled dispatch: {agents_after}"
        );
        assert!(prefs.coder.is_none());

        // 5. Projected connection status reports Connected + Passed + Disabled
        //    and directs operator to EnableForJobs (never Connect).
        let conns = build_provider_connections(
            ProviderHostMode::LocalBuilder,
            &policy,
            &prefs,
            &[],
            false,
            &[],
            false,
            &[stored_after],
            "2026-12-29T23:30:00Z",
        );
        let snap = conns
            .iter()
            .find(|c| c.provider_id == provider_id)
            .expect("kitchen-maple snapshot");
        assert!(matches!(snap.auth, AuthState::Connected { .. }));
        assert!(matches!(
            snap.verification,
            VerificationState::Passed { .. }
        ));
        assert_eq!(snap.enrollment, EnrollmentState::Disabled);
        assert_ne!(snap.next_action, NextProviderAction::Connect);
        assert_eq!(snap.next_action, NextProviderAction::EnableForJobs);

        cancel.cancel();
    }

    #[tokio::test]
    async fn disconnect_atomically_invalidates_awaiting_sessions_so_stale_submit_cannot_undo_disconnect(
    ) {
        let (_tmp, db, cancel) = open_test_db().await;
        let policy = maple_policy();
        let maple_id = ProviderInstanceId::parse("maple").unwrap();
        let runner = FakeRunner::new(vec![Ok(CommandOutput {
            status_code: Some(0),
            stdout: Vec::new(),
            stderr: Vec::new(),
        })]);

        // 1. Seed a connected Maple connection, an awaiting Maple onboarding session,
        //    an unrelated terminal Ready session for Maple, and an awaiting session
        //    for kitchen-maple.
        let initial_sess = start_onboarding_session(
            &db,
            ProviderHostMode::LocalBuilder,
            "alice",
            StartOnboardingRequest {
                provider_id: "maple".to_owned(),
                uses: vec![ConnectionUse::UsageReporting],
                mechanism: AuthMechanismKind::BrowserCallback,
                ttl_secs: Some(600),
            },
        )
        .await
        .unwrap();
        let ready_sess = submit_onboarding_session(
            &db,
            &FakeRunner::new(Vec::new()),
            Arc::new(NoopCredentialStager),
            ProviderHostMode::LocalBuilder,
            &policy,
            "alice",
            &initial_sess.meta().session_id,
            SubmitOnboardingRequest {
                api_key: None,
                account_label: Some("Original Maple".to_owned()),
                verify_coding: false,
                retry_verification: false,
                stage_replacement: false,
                model: None,
            },
        )
        .await
        .unwrap();
        assert_eq!(ready_sess.state_name(), "ready");

        let awaiting_maple = start_onboarding_session(
            &db,
            ProviderHostMode::LocalBuilder,
            "alice",
            StartOnboardingRequest {
                provider_id: "maple".to_owned(),
                uses: vec![ConnectionUse::UsageReporting],
                mechanism: AuthMechanismKind::BrowserCallback,
                ttl_secs: Some(600),
            },
        )
        .await
        .unwrap();
        assert_eq!(awaiting_maple.state_name(), "awaiting_user");

        let awaiting_cook = start_onboarding_session(
            &db,
            ProviderHostMode::LocalBuilder,
            "alice",
            StartOnboardingRequest {
                provider_id: "kitchen-maple".to_owned(),
                uses: vec![ConnectionUse::AutonomousCoding],
                mechanism: AuthMechanismKind::ApiKey,
                ttl_secs: Some(600),
            },
        )
        .await
        .unwrap();
        assert_eq!(awaiting_cook.state_name(), "awaiting_user");

        // 2. Disconnect Maple -> must atomically invalidate awaiting Maple session
        //    while preserving terminal history and other providers' sessions.
        let outcome = disconnect_provider(
            &db,
            &runner,
            ProviderHostMode::LocalBuilder,
            &maple_id,
            DisconnectProviderRequest {
                uses: Vec::new(),
                force: false,
            },
        )
        .await
        .unwrap();
        assert_eq!(outcome.auth, AuthState::Missing);

        assert_eq!(
            get_onboarding_session(&db, "alice", &awaiting_maple.meta().session_id)
                .await
                .unwrap()
                .state_name(),
            "cancelled",
            "disconnect must atomically cancel awaiting onboarding sessions for that provider"
        );
        assert_eq!(
            get_onboarding_session(&db, "alice", &ready_sess.meta().session_id)
                .await
                .unwrap()
                .state_name(),
            "ready",
            "disconnect must preserve unrelated terminal history"
        );
        assert_eq!(
            get_onboarding_session(&db, "alice", &awaiting_cook.meta().session_id)
                .await
                .unwrap()
                .state_name(),
            "awaiting_user",
            "disconnecting operator maple must not invalidate isolated kitchen-maple sessions"
        );

        // 3. Submitting the pre-disconnect Maple session MUST be rejected with Conflict
        //    and leave Maple disconnected (`AuthState::Missing`).
        let stale_err = submit_onboarding_session(
            &db,
            &FakeRunner::new(Vec::new()),
            Arc::new(NoopCredentialStager),
            ProviderHostMode::LocalBuilder,
            &policy,
            "alice",
            &awaiting_maple.meta().session_id,
            SubmitOnboardingRequest {
                api_key: None,
                account_label: Some("Stale Undo".to_owned()),
                verify_coding: false,
                retry_verification: false,
                stage_replacement: false,
                model: None,
            },
        )
        .await
        .unwrap_err();
        assert!(matches!(stale_err, OrderUpError::Conflict(_)));

        let maple_after = db
            .read_handle()
            .get_provider_connection(maple_id)
            .await
            .unwrap()
            .expect("maple row present");
        assert_eq!(
            maple_after.auth,
            AuthState::Missing,
            "stale pre-disconnect session submit must not restore Connected state"
        );

        cancel.cancel();
    }

    #[tokio::test]
    async fn api_key_and_setup_token_onboarding_reject_missing_secret_and_unsupported_uses_before_claim(
    ) {
        let (_tmp, db, cancel) = open_test_db().await;
        let mut policy = maple_policy();
        policy.providers.insert(
            "kitchen-claude".to_owned(),
            ProviderSpec {
                adapter: Some("claude".to_owned()),
                family: Some("claude".to_owned()),
                models: vec!["claude-sonnet-4-6".to_owned()],
                ..ProviderSpec::default()
            },
        );
        let runner = FakeRunner::new(Vec::new());

        // 1. Unsupported provider use on `start_onboarding_session` MUST be rejected
        //    before creating any session (e.g. `kitchen-maple` with `UsageReporting`).
        let bad_start = start_onboarding_session(
            &db,
            ProviderHostMode::LocalBuilder,
            "alice",
            StartOnboardingRequest {
                provider_id: "kitchen-maple".to_owned(),
                uses: vec![ConnectionUse::UsageReporting],
                mechanism: AuthMechanismKind::ApiKey,
                ttl_secs: Some(600),
            },
        )
        .await
        .unwrap_err();
        assert!(matches!(bad_start, OrderUpError::InvalidInput(_)));

        // 2. Submitting `{}` (`api_key: None`, `retry_verification: false`) on initial
        //    ApiKey or SetupToken sessions MUST be rejected with InvalidInput BEFORE
        //    claiming the session, invoking the writer/probe, or persisting Connected.
        for (pid_str, mechanism) in [
            ("kitchen-maple", AuthMechanismKind::ApiKey),
            ("kitchen-claude", AuthMechanismKind::SetupToken),
        ] {
            let pid = ProviderInstanceId::parse(pid_str).unwrap();
            let sess = start_onboarding_session(
                &db,
                ProviderHostMode::LocalBuilder,
                "alice",
                StartOnboardingRequest {
                    provider_id: pid_str.to_owned(),
                    uses: vec![ConnectionUse::AutonomousCoding],
                    mechanism,
                    ttl_secs: Some(600),
                },
            )
            .await
            .unwrap();
            let sid = sess.meta().session_id.clone();

            let err = submit_onboarding_session(
                &db,
                &runner,
                Arc::new(NoopCredentialStager),
                ProviderHostMode::LocalBuilder,
                &policy,
                "alice",
                &sid,
                SubmitOnboardingRequest {
                    api_key: None,
                    account_label: Some("Bypass Attempt".to_owned()),
                    verify_coding: false,
                    retry_verification: false,
                    stage_replacement: false,
                    model: None,
                },
            )
            .await
            .unwrap_err();
            assert!(
                matches!(err, OrderUpError::InvalidInput(_)),
                "missing secret for {pid_str} ({mechanism:?}) must return InvalidInput, got {err:?}"
            );
            assert_eq!(
                get_onboarding_session(&db, "alice", &sid)
                    .await
                    .unwrap()
                    .state_name(),
                "awaiting_user",
                "rejected submission must not claim the awaiting session"
            );
            assert!(
                db.read_handle()
                    .get_provider_connection(pid)
                    .await
                    .unwrap()
                    .is_none(),
                "rejected submission must not persist a Connected provider row"
            );
        }
        assert!(
            runner.calls().is_empty(),
            "rejected missing-secret submissions must invoke zero probes"
        );

        cancel.cancel();
    }

    #[test]
    fn cached_usage_boundary_fails_closed_without_successful_age_and_skips_earlier_pre_change_entries(
    ) {
        let maple_op = ProviderInstanceId::parse("maple").unwrap();
        let switched_at = "2026-12-29T23:00:00Z".to_owned();
        let stored_switched = vec![StoredProviderConnection {
            provider_id: maple_op.clone(),
            owner: CredentialOwner::Operator,
            install: InstallState::Ready {
                adapter_version: None,
                native_version: None,
            },
            auth: AuthState::Connected {
                account_label: Some("Account B".to_owned()),
                auth_method: Some("browser_callback".to_owned()),
            },
            verification: VerificationState::NeverChecked,
            usage: UsageState::Unavailable {
                reason: "Account changed; waiting for a fresh usage observation.".to_owned(),
            },
            enrollment: EnrollmentState::Disabled,
            updated_at: switched_at,
            revision: 2,
        }];

        let make_report =
            |id: &str,
             observed_at: Option<&str>,
             fetched_at: Option<&str>,
             successful_at: Option<&str>| AccountUsageReport {
                report_id: id.to_owned(),
                source_id: "maple".to_owned(),
                source_label: "Maple".to_owned(),
                provider: Some("maple".to_owned()),
                account_label: Some(id.to_owned()),
                plan_label: Some("Max".to_owned()),
                billing_scope: BillingScope::Subscription,
                billing_evidence: BillingEvidence::VerifiedProviderIdentity {
                    provider_account_id: id.to_owned(),
                },
                observed_at: observed_at.map(ToOwned::to_owned),
                fetched_at: fetched_at.map(ToOwned::to_owned),
                successful_at: successful_at.map(ToOwned::to_owned),
                windows: Vec::new(),
                balances: Vec::new(),
                details: Vec::new(),
                is_stale: true,
            };

        // 1. Pre-switch cached Stale report with a post-switch outer `fetched_at` MUST be
        //    suppressed because `observed_at` predates the account change.
        let stale_old_with_new_fetch = vec![PaseoUsageObservation {
            report_id: "maple:old_obs".to_owned(),
            source_id: "maple".to_owned(),
            source_label: "Maple".to_owned(),
            provider_hint: Some("maple".to_owned()),
            fetched_at: Some("2026-12-29T23:05:00Z".to_owned()),
            cached_fetched_at: None,
            reading_timestamp_invalid: false,
            state: UsageState::Stale {
                report: Box::new(make_report(
                    "maple:old_obs",
                    Some("2026-12-29T22:00:00Z"),
                    Some("2026-12-29T23:05:00Z"),
                    None,
                )),
                reason: "outage".to_owned(),
            },
        }];
        assert!(
            deduplicate_usage_reports(&stale_old_with_new_fetch, &stored_switched, false)
                .is_empty(),
            "stale pre-switch report must not bypass boundary via outer fetched_at"
        );
        let conns_stale_old = build_provider_connections(
            ProviderHostMode::LocalBuilder,
            &AgentPolicy::default(),
            &AgentPreferences::default(),
            &[],
            true,
            &stale_old_with_new_fetch,
            false,
            &stored_switched,
            "2026-12-29T23:05:00Z",
        );
        assert!(matches!(
            conns_stale_old
                .iter()
                .find(|c| c.provider_id == maple_op)
                .unwrap()
                .usage,
            UsageState::Unavailable { ref reason } if reason.starts_with("Account changed")
        ));

        // 2. Cached RateLimited report with NO `observed_at` and NO `successful_at`
        //    (only post-switch `fetched_at`) MUST fail closed in both views.
        let rl_unknown_age = vec![PaseoUsageObservation {
            report_id: "maple:unknown_age".to_owned(),
            source_id: "maple".to_owned(),
            source_label: "Maple".to_owned(),
            provider_hint: Some("maple".to_owned()),
            fetched_at: Some("2026-12-29T23:05:00Z".to_owned()),
            cached_fetched_at: None,
            reading_timestamp_invalid: false,
            state: UsageState::RateLimited {
                retry_at: Some("2026-12-29T23:10:00Z".to_owned()),
                cached: Some(Box::new(make_report(
                    "maple:unknown_age",
                    None,
                    Some("2026-12-29T23:05:00Z"),
                    None,
                ))),
            },
        }];
        assert!(
            deduplicate_usage_reports(&rl_unknown_age, &stored_switched, false).is_empty(),
            "cached rate-limited report with unknown reading age must fail closed"
        );
        let conns_rl_unknown = build_provider_connections(
            ProviderHostMode::LocalBuilder,
            &AgentPolicy::default(),
            &AgentPreferences::default(),
            &[],
            true,
            &rl_unknown_age,
            false,
            &stored_switched,
            "2026-12-29T23:05:00Z",
        );
        assert!(matches!(
            conns_rl_unknown
                .iter()
                .find(|c| c.provider_id == maple_op)
                .unwrap()
                .usage,
            UsageState::Unavailable { ref reason } if reason.starts_with("Account changed")
        ));

        // 3. When an earlier pre-switch observation precedes a valid post-switch
        //    observation for the same provider, BOTH per-provider and aggregate
        //    views MUST skip the pre-switch entry and select the post-switch entry.
        let mixed_obs = vec![
            stale_old_with_new_fetch[0].clone(),
            PaseoUsageObservation {
                report_id: "maple:acct_b".to_owned(),
                source_id: "maple".to_owned(),
                source_label: "Maple".to_owned(),
                provider_hint: Some("maple".to_owned()),
                fetched_at: Some("2026-12-29T23:05:00Z".to_owned()),
                cached_fetched_at: None,
                reading_timestamp_invalid: false,
                state: UsageState::Fresh(Box::new(make_report(
                    "maple:acct_b",
                    Some("2026-12-29T23:05:00Z"),
                    Some("2026-12-29T23:05:00Z"),
                    Some("2026-12-29T23:05:00Z"),
                ))),
            },
        ];
        let agg = deduplicate_usage_reports(&mixed_obs, &stored_switched, false);
        assert_eq!(agg.len(), 1);
        assert_eq!(agg[0].report_id, "maple:acct_b");
        let conns_mixed = build_provider_connections(
            ProviderHostMode::LocalBuilder,
            &AgentPolicy::default(),
            &AgentPreferences::default(),
            &[],
            true,
            &mixed_obs,
            false,
            &stored_switched,
            "2026-12-29T23:05:05Z",
        );
        assert!(
            matches!(
                conns_mixed
                    .iter()
                    .find(|c| c.provider_id == maple_op)
                    .unwrap()
                    .usage,
                UsageState::Fresh(ref report) if report.report_id == "maple:acct_b"
            ),
            "per-provider view must skip earlier pre-switch observation and pick post-switch report"
        );
    }

    #[tokio::test]
    async fn provider_mechanism_validation_and_native_completion_evidence_enforced_at_start_and_submit(
    ) {
        let (_tmp, db, cancel) = open_test_db().await;
        let policy = maple_policy();
        let runner = FakeRunner::new(Vec::new());
        let cook_maple = ProviderInstanceId::parse("kitchen-maple").unwrap();
        let op_maple = ProviderInstanceId::parse("maple").unwrap();

        // 1. Disallowed mechanism for isolated cook (`kitchen-maple` + `BrowserCallback`)
        //    is rejected at start.
        let bad_start = start_onboarding_session(
            &db,
            ProviderHostMode::LocalBuilder,
            "alice",
            StartOnboardingRequest {
                provider_id: "kitchen-maple".to_owned(),
                uses: vec![ConnectionUse::AutonomousCoding],
                mechanism: AuthMechanismKind::BrowserCallback,
                ttl_secs: Some(600),
            },
        )
        .await
        .unwrap_err();
        assert!(matches!(bad_start, OrderUpError::InvalidInput(_)));

        // 2. Even if a legacy/malformed session row with disallowed mechanism exists,
        //    submit rejects it BEFORE claiming, probing, or persisting Connected.
        let now_unix = db.now().unix_timestamp();
        let legacy_bad: PersistedOnboardingSession = OnboardingSession::<Starting>::new(
            "onb_legacy_bad_mech".to_owned(),
            "alice".to_owned(),
            cook_maple.clone(),
            vec![ConnectionUse::AutonomousCoding],
            AuthMechanismKind::BrowserCallback,
            now_unix,
            now_unix + 600,
        )
        .unwrap()
        .present_challenge(now_unix)
        .into();
        assert_eq!(
            db.create_onboarding_session(legacy_bad, now_unix)
                .await
                .unwrap(),
            CreateOnboardingSessionOutcome::Created
        );
        let legacy_err = submit_onboarding_session(
            &db,
            &runner,
            Arc::new(NoopCredentialStager),
            ProviderHostMode::LocalBuilder,
            &policy,
            "alice",
            "onb_legacy_bad_mech",
            SubmitOnboardingRequest {
                api_key: None,
                account_label: Some("Spoofed".to_owned()),
                verify_coding: false,
                retry_verification: false,
                stage_replacement: false,
                model: None,
            },
        )
        .await
        .unwrap_err();
        assert!(matches!(legacy_err, OrderUpError::InvalidInput(_)));
        assert!(db
            .read_handle()
            .get_provider_connection(cook_maple)
            .await
            .unwrap()
            .is_none());

        // 3. Native BrowserCallback onboarding requires observed completion evidence
        //    (non-empty trimmed account_label) and rejects raw API keys.
        let native_sess = start_onboarding_session(
            &db,
            ProviderHostMode::LocalBuilder,
            "alice",
            StartOnboardingRequest {
                provider_id: "maple".to_owned(),
                uses: vec![ConnectionUse::UsageReporting],
                mechanism: AuthMechanismKind::BrowserCallback,
                ttl_secs: Some(600),
            },
        )
        .await
        .unwrap();
        let native_sid = native_sess.meta().session_id.clone();

        for bad_req in [
            SubmitOnboardingRequest {
                api_key: None,
                account_label: None,
                ..SubmitOnboardingRequest::default()
            },
            SubmitOnboardingRequest {
                api_key: None,
                account_label: Some("   ".to_owned()),
                ..SubmitOnboardingRequest::default()
            },
            SubmitOnboardingRequest {
                api_key: Some("maple_raw_key_not_allowed_on_browser".to_owned()),
                account_label: Some("Personal".to_owned()),
                ..SubmitOnboardingRequest::default()
            },
        ] {
            let err = submit_onboarding_session(
                &db,
                &runner,
                Arc::new(NoopCredentialStager),
                ProviderHostMode::LocalBuilder,
                &policy,
                "alice",
                &native_sid,
                bad_req,
            )
            .await
            .unwrap_err();
            assert!(matches!(err, OrderUpError::InvalidInput(_)));
            assert_eq!(
                get_onboarding_session(&db, "alice", &native_sid)
                    .await
                    .unwrap()
                    .state_name(),
                "awaiting_user"
            );
            assert!(db
                .read_handle()
                .get_provider_connection(op_maple.clone())
                .await
                .unwrap()
                .is_none());
        }
        assert!(runner.calls().is_empty());

        // 4. An awaiting isolated cook session created in LocalBuilder mode MUST
        //    be rejected BEFORE claiming or writing Connected when submitted in
        //    GhostKitchenRemote mode.
        let cook_codex = ProviderInstanceId::parse("kitchen-codex").unwrap();
        let local_codex_sess = start_onboarding_session(
            &db,
            ProviderHostMode::LocalBuilder,
            "alice",
            StartOnboardingRequest {
                provider_id: "kitchen-codex".to_owned(),
                uses: vec![ConnectionUse::AutonomousCoding],
                mechanism: AuthMechanismKind::DeviceCode,
                ttl_secs: Some(600),
            },
        )
        .await
        .unwrap();
        let remote_err = submit_onboarding_session(
            &db,
            &runner,
            Arc::new(NoopCredentialStager),
            ProviderHostMode::GhostKitchenRemote,
            &policy,
            "alice",
            &local_codex_sess.meta().session_id,
            SubmitOnboardingRequest {
                api_key: None,
                account_label: Some("Remote Spoof".to_owned()),
                verify_coding: false,
                retry_verification: false,
                stage_replacement: false,
                model: None,
            },
        )
        .await
        .unwrap_err();
        assert!(matches!(remote_err, OrderUpError::Conflict(_)));
        assert_eq!(
            get_onboarding_session(&db, "alice", &local_codex_sess.meta().session_id)
                .await
                .unwrap()
                .state_name(),
            "awaiting_user",
            "remote host-mode rejection must occur before claiming the session"
        );
        assert!(
            db.read_handle()
                .get_provider_connection(cook_codex)
                .await
                .unwrap()
                .is_none(),
            "remote host-mode rejection must never persist Connected or failed verification state"
        );
        assert!(runner.calls().is_empty());

        cancel.cancel();
    }

    #[tokio::test]
    async fn usage_only_maple_session_rejects_verify_coding_before_claiming_or_mutating_connection()
    {
        let (_dir, db, cancel) = open_test_db().await;
        let runner = FakeRunner::new(vec![]);
        let policy = AgentPolicy::default();
        let op_maple = ProviderInstanceId::parse("maple").unwrap();

        for uses in [
            vec![ConnectionUse::UsageReporting],
            vec![ConnectionUse::InteractiveSessions],
        ] {
            let sess = start_onboarding_session(
                &db,
                ProviderHostMode::LocalBuilder,
                "alice",
                StartOnboardingRequest {
                    provider_id: "maple".to_owned(),
                    uses,
                    mechanism: AuthMechanismKind::BrowserCallback,
                    ttl_secs: Some(600),
                },
            )
            .await
            .unwrap();
            let sid = sess.meta().session_id.clone();

            let err = submit_onboarding_session(
                &db,
                &runner,
                Arc::new(NoopCredentialStager),
                ProviderHostMode::LocalBuilder,
                &policy,
                "alice",
                &sid,
                SubmitOnboardingRequest {
                    api_key: None,
                    account_label: Some("alice@maple".to_owned()),
                    verify_coding: true,
                    retry_verification: false,
                    stage_replacement: false,
                    model: None,
                },
            )
            .await
            .unwrap_err();
            assert!(
                matches!(err, OrderUpError::InvalidInput(_)),
                "usage-only/interactive Maple session must reject verify_coding=true with InvalidInput, got {err:?}"
            );
            assert_eq!(
                get_onboarding_session(&db, "alice", &sid)
                    .await
                    .unwrap()
                    .state_name(),
                "awaiting_user",
                "rejected verify_coding=true must not claim or transition the session"
            );
            assert!(
                db.read_handle()
                    .get_provider_connection(op_maple.clone())
                    .await
                    .unwrap()
                    .is_none(),
                "rejected verify_coding=true must not create or mutate provider_connections"
            );
            assert!(runner.calls().is_empty());

            // The same untouched session can still be cancelled or completed normally.
            let cancelled = cancel_onboarding_session(&db, "alice", &sid).await.unwrap();
            assert_eq!(cancelled.state_name(), "cancelled");
        }

        // Start one more usage-only session, verify rejection, then complete with verify_coding=false.
        let sess = start_onboarding_session(
            &db,
            ProviderHostMode::LocalBuilder,
            "alice",
            StartOnboardingRequest {
                provider_id: "maple".to_owned(),
                uses: vec![ConnectionUse::UsageReporting],
                mechanism: AuthMechanismKind::BrowserCallback,
                ttl_secs: Some(600),
            },
        )
        .await
        .unwrap();
        let sid = sess.meta().session_id.clone();
        assert!(matches!(
            submit_onboarding_session(
                &db,
                &runner,
                Arc::new(NoopCredentialStager),
                ProviderHostMode::LocalBuilder,
                &policy,
                "alice",
                &sid,
                SubmitOnboardingRequest {
                    api_key: None,
                    account_label: Some("alice@maple".to_owned()),
                    verify_coding: true,
                    retry_verification: false,
                    stage_replacement: false,
                    model: None,
                },
            )
            .await,
            Err(OrderUpError::InvalidInput(_))
        ));
        let ready = submit_onboarding_session(
            &db,
            &runner,
            Arc::new(NoopCredentialStager),
            ProviderHostMode::LocalBuilder,
            &policy,
            "alice",
            &sid,
            SubmitOnboardingRequest {
                api_key: None,
                account_label: Some("alice@maple".to_owned()),
                verify_coding: false,
                retry_verification: false,
                stage_replacement: false,
                model: None,
            },
        )
        .await
        .unwrap();
        assert_eq!(ready.state_name(), "ready");
        let saved = db
            .read_handle()
            .get_provider_connection(op_maple)
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(saved.auth, AuthState::Connected { .. }));
        assert!(matches!(
            saved.verification,
            VerificationState::NeverChecked
        ));
        assert!(runner.calls().is_empty());

        cancel.cancel();
    }

    #[tokio::test]
    async fn interrupted_verification_probes_recover_cleanly_without_clobbering_newer_revision() {
        use tokio::sync::Notify;

        struct BlockingProbeRunner {
            started: Arc<Notify>,
            release: Arc<Notify>,
        }

        #[async_trait]
        impl CommandRunner for BlockingProbeRunner {
            async fn run(&self, _spec: CommandSpec) -> AdapterResult<CommandOutput> {
                self.started.notify_one();
                self.release.notified().await;
                Ok(CommandOutput {
                    status_code: Some(0),
                    stdout: b"OK\n".to_vec(),
                    stderr: Vec::new(),
                })
            }

            async fn run_tail(
                &self,
                spec: CommandSpec,
                _tail_bytes: usize,
            ) -> AdapterResult<CommandOutput> {
                self.run(spec).await
            }
        }

        async fn wait_for_not_running(
            db: &OrderUpWriteDb,
            provider_id: &ProviderInstanceId,
        ) -> StoredProviderConnection {
            for _ in 0..100 {
                if let Some(row) = db
                    .read_handle()
                    .get_provider_connection(provider_id.clone())
                    .await
                    .unwrap()
                {
                    if !matches!(row.verification, VerificationState::Running { .. }) {
                        return row;
                    }
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            panic!("provider {provider_id} remained stuck in VerificationState::Running");
        }

        let (_dir, db, cancel) = open_test_db().await;
        let policy: AgentPolicy = toml::from_str(
            r#"
default_order = ["kitchen-codex"]

[providers.kitchen-codex]
adapter = "codex"
family = "openai"
models = ["gpt-6.3-astra"]
"#,
        )
        .unwrap();
        let cook_codex = ProviderInstanceId::parse("kitchen-codex").unwrap();

        // 1. Ordinary onboarding submit dropped mid-probe MUST transition both
        //    the `verifying` session and the `Running` connection so next_action != None.
        let s1 = start_onboarding_session(
            &db,
            ProviderHostMode::LocalBuilder,
            "alice",
            StartOnboardingRequest {
                provider_id: "kitchen-codex".to_owned(),
                uses: vec![ConnectionUse::AutonomousCoding],
                mechanism: AuthMechanismKind::DeviceCode,
                ttl_secs: Some(600),
            },
        )
        .await
        .unwrap();
        let s1_id = s1.meta().session_id.clone();
        let started1 = Arc::new(Notify::new());
        let release1 = Arc::new(Notify::new());
        let blocking1 = Arc::new(BlockingProbeRunner {
            started: Arc::clone(&started1),
            release: Arc::clone(&release1),
        });
        {
            let fut = submit_onboarding_session(
                &db,
                blocking1.as_ref(),
                Arc::new(NoopCredentialStager),
                ProviderHostMode::LocalBuilder,
                &policy,
                "alice",
                &s1_id,
                SubmitOnboardingRequest {
                    api_key: None,
                    account_label: Some("Cook Codex".to_owned()),
                    verify_coding: true,
                    retry_verification: false,
                    stage_replacement: false,
                    model: None,
                },
            );
            tokio::pin!(fut);
            tokio::select! {
                _ = &mut fut => panic!("ordinary submit should remain blocked until cancelled"),
                _ = started1.notified() => {}
            }
            // Dropping `fut` here simulates an HTTP client disconnect mid-probe.
        }
        let after_ord = wait_for_not_running(&db, &cook_codex).await;
        assert!(matches!(
            after_ord.verification,
            VerificationState::Failed(ref f) if f.credential_saved
        ));
        assert_eq!(
            order_up_core::provider_onboarding::derive_next_action(
                ProviderHostMode::LocalBuilder,
                CredentialOwner::IsolatedCook,
                &after_ord.install,
                &after_ord.auth,
                &after_ord.verification,
                &after_ord.usage,
                &after_ord.enrollment,
            ),
            NextProviderAction::RetryVerification
        );
        let s1_after = get_onboarding_session(&db, "alice", &s1_id).await.unwrap();
        assert_eq!(s1_after.state_name(), "failed");

        // 2. Retry verification submit dropped mid-probe MUST also recover cleanly.
        let s2 = start_onboarding_session(
            &db,
            ProviderHostMode::LocalBuilder,
            "alice",
            StartOnboardingRequest {
                provider_id: "kitchen-codex".to_owned(),
                uses: vec![ConnectionUse::AutonomousCoding],
                mechanism: AuthMechanismKind::DeviceCode,
                ttl_secs: Some(600),
            },
        )
        .await
        .unwrap();
        let s2_id = s2.meta().session_id.clone();
        let failing_runner = FakeRunner::new(vec![Ok(CommandOutput {
            status_code: Some(1),
            stdout: Vec::new(),
            stderr: b"temporary proxy error".to_vec(),
        })]);
        let saved_failed = submit_onboarding_session(
            &db,
            &failing_runner,
            Arc::new(NoopCredentialStager),
            ProviderHostMode::LocalBuilder,
            &policy,
            "alice",
            &s2_id,
            SubmitOnboardingRequest {
                api_key: None,
                account_label: Some("Cook Codex".to_owned()),
                verify_coding: true,
                retry_verification: false,
                stage_replacement: false,
                model: None,
            },
        )
        .await
        .unwrap();
        assert_eq!(saved_failed.state_name(), "credential_saved_failed_verify");

        let started2 = Arc::new(Notify::new());
        let release2 = Arc::new(Notify::new());
        let blocking2 = Arc::new(BlockingProbeRunner {
            started: Arc::clone(&started2),
            release: Arc::clone(&release2),
        });
        {
            let fut = submit_onboarding_session(
                &db,
                blocking2.as_ref(),
                Arc::new(NoopCredentialStager),
                ProviderHostMode::LocalBuilder,
                &policy,
                "alice",
                &s2_id,
                SubmitOnboardingRequest {
                    api_key: None,
                    account_label: None,
                    verify_coding: false,
                    retry_verification: true,
                    stage_replacement: false,
                    model: None,
                },
            );
            tokio::pin!(fut);
            tokio::select! {
                _ = &mut fut => panic!("retry submit should remain blocked until cancelled"),
                _ = started2.notified() => {}
            }
        }
        let after_retry = wait_for_not_running(&db, &cook_codex).await;
        assert!(matches!(
            after_retry.verification,
            VerificationState::Failed(ref f) if f.credential_saved
        ));
        assert_eq!(
            get_onboarding_session(&db, "alice", &s2_id)
                .await
                .unwrap()
                .state_name(),
            "failed"
        );

        // 3. Explicit targeted verification dropped mid-probe MUST also recover cleanly.
        let started3 = Arc::new(Notify::new());
        let release3 = Arc::new(Notify::new());
        let blocking3 = Arc::new(BlockingProbeRunner {
            started: Arc::clone(&started3),
            release: Arc::clone(&release3),
        });
        {
            let fut = run_targeted_verification(
                &db,
                blocking3.as_ref(),
                ProviderHostMode::LocalBuilder,
                &policy,
                &cook_codex,
                None,
                None,
            );
            tokio::pin!(fut);
            tokio::select! {
                _ = &mut fut => panic!("explicit verify should remain blocked until cancelled"),
                _ = started3.notified() => {}
            }
        }
        let after_explicit = wait_for_not_running(&db, &cook_codex).await;
        assert!(matches!(
            after_explicit.verification,
            VerificationState::Failed(ref f) if f.credential_saved
        ));
        assert_eq!(
            order_up_core::provider_onboarding::derive_next_action(
                ProviderHostMode::LocalBuilder,
                CredentialOwner::IsolatedCook,
                &after_explicit.install,
                &after_explicit.auth,
                &after_explicit.verification,
                &after_explicit.usage,
                &after_explicit.enrollment,
            ),
            NextProviderAction::RetryVerification
        );

        // 4. Late cleanup targeting an old `running_revision` MUST NOT overwrite a
        //    concurrent newer disconnect revision.
        let old_running_rev = after_explicit.revision;
        let _ = disconnect_provider(
            &db,
            &FakeRunner::new(vec![]),
            ProviderHostMode::LocalBuilder,
            &cook_codex,
            DisconnectProviderRequest {
                uses: vec![ConnectionUse::AutonomousCoding],
                force: true,
            },
        )
        .await
        .unwrap();
        let after_disconnect = db
            .read_handle()
            .get_provider_connection(cook_codex.clone())
            .await
            .unwrap()
            .unwrap();
        assert!(after_disconnect.revision > old_running_rev);
        assert!(matches!(after_disconnect.auth, AuthState::Missing));

        clear_stale_running_verification_if_revision(
            &db,
            old_running_rev,
            after_explicit,
            format_utc_seconds(db.now()),
            "Verification probe was interrupted before completing. Retry verification.",
        )
        .await
        .unwrap();
        let still_disconnected = db
            .read_handle()
            .get_provider_connection(cook_codex)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(still_disconnected.revision, after_disconnect.revision);
        assert!(matches!(still_disconnected.auth, AuthState::Missing));
        assert!(matches!(
            still_disconnected.verification,
            VerificationState::NeverChecked
        ));

        cancel.cancel();
    }

    #[test]
    fn post_change_error_usage_observations_surface_recovery_guidance_while_isolating_balances() {
        use order_up_adapters::paseo_usage::parse_paseo_usage_json;

        let maple_op = ProviderInstanceId::parse("maple").unwrap();
        let switched_at = "2026-12-29T23:00:00Z".to_owned();
        let stored_switched = vec![StoredProviderConnection {
            provider_id: maple_op.clone(),
            owner: CredentialOwner::Operator,
            install: InstallState::Ready {
                adapter_version: None,
                native_version: None,
            },
            auth: AuthState::Connected {
                account_label: Some("Account B".to_owned()),
                auth_method: Some("browser_callback".to_owned()),
            },
            verification: VerificationState::NeverChecked,
            usage: UsageState::Unavailable {
                reason: "Account changed; waiting for a fresh usage observation.".to_owned(),
            },
            enrollment: EnrollmentState::Disabled,
            updated_at: switched_at,
            revision: 2,
        }];

        // 1. Fresh post-change NeedsAuthorization, InsufficientScope, and uncached
        //    RateLimited observations MUST surface recovery guidance while keeping
        //    aggregate balance reports empty.
        let post_auth_obs = parse_paseo_usage_json(serde_json::json!([{
            "id": "maple:acct_b",
            "sourceId": "maple",
            "sourceLabel": "Maple",
            "fetchedAt": "2026-12-29T23:05:00Z",
            "report": {
                "status": "unavailable",
                "problem": {
                    "kind": "rejected",
                    "detail": "Account B token expired"
                }
            }
        }]));
        assert!(deduplicate_usage_reports(&post_auth_obs, &stored_switched, false).is_empty());
        let conns_auth = build_provider_connections(
            ProviderHostMode::LocalBuilder,
            &AgentPolicy::default(),
            &AgentPreferences::default(),
            &[],
            true,
            &post_auth_obs,
            false,
            &stored_switched,
            "2026-12-29T23:05:05Z",
        );
        assert!(matches!(
            conns_auth
                .iter()
                .find(|c| c.provider_id == maple_op)
                .unwrap()
                .usage,
            UsageState::NeedsAuthorization { ref reason } if reason.contains("Account B token expired")
        ));

        let post_scope_obs = parse_paseo_usage_json(serde_json::json!([{
            "id": "maple:acct_b",
            "sourceId": "maple",
            "sourceLabel": "Maple",
            "fetchedAt": "2026-12-29T23:05:00Z",
            "report": {
                "status": "unavailable",
                "problem": {
                    "kind": "no_quota",
                    "detail": "403 missing billing scope"
                }
            }
        }]));
        assert!(deduplicate_usage_reports(&post_scope_obs, &stored_switched, false).is_empty());
        let conns_scope = build_provider_connections(
            ProviderHostMode::LocalBuilder,
            &AgentPolicy::default(),
            &AgentPreferences::default(),
            &[],
            true,
            &post_scope_obs,
            false,
            &stored_switched,
            "2026-12-29T23:05:05Z",
        );
        assert!(matches!(
            conns_scope
                .iter()
                .find(|c| c.provider_id == maple_op)
                .unwrap()
                .usage,
            UsageState::InsufficientScope { ref detail } if detail.contains("403 missing billing scope")
        ));

        let post_uncached_rl_obs = parse_paseo_usage_json(serde_json::json!([{
            "id": "maple:acct_b",
            "sourceId": "maple",
            "sourceLabel": "Maple",
            "fetchedAt": "2026-12-29T23:05:00Z",
            "report": {
                "status": "error",
                "error": "429 rate limited",
                "retryAt": "2026-12-29T23:10:00Z"
            }
        }]));
        assert!(
            deduplicate_usage_reports(&post_uncached_rl_obs, &stored_switched, false).is_empty()
        );
        let conns_rl = build_provider_connections(
            ProviderHostMode::LocalBuilder,
            &AgentPolicy::default(),
            &AgentPreferences::default(),
            &[],
            true,
            &post_uncached_rl_obs,
            false,
            &stored_switched,
            "2026-12-29T23:05:05Z",
        );
        assert!(matches!(
            conns_rl
                .iter()
                .find(|c| c.provider_id == maple_op)
                .unwrap()
                .usage,
            UsageState::RateLimited {
                retry_at: Some(ref ts),
                cached: None
            } if ts == "2026-12-29T23:10:00Z"
        ));

        // 2. Pre-switch, same-second, and missing-fetchedAt error observations MUST
        //    stay suppressed behind the account-change marker.
        for bad_fetched_at in [
            Some("2026-12-29T22:59:59Z"),
            Some("2026-12-29T23:00:00.500Z"),
            None,
        ] {
            let mut entry = serde_json::json!({
                "id": "maple:old_err",
                "sourceId": "maple",
                "sourceLabel": "Maple",
                "report": {
                    "status": "unavailable",
                    "problem": {
                        "kind": "rejected",
                        "detail": "Old account error"
                    }
                }
            });
            if let Some(ts) = bad_fetched_at {
                entry["fetchedAt"] = serde_json::json!(ts);
            }
            let obs = parse_paseo_usage_json(serde_json::json!([entry]));
            let conns = build_provider_connections(
                ProviderHostMode::LocalBuilder,
                &AgentPolicy::default(),
                &AgentPreferences::default(),
                &[],
                true,
                &obs,
                false,
                &stored_switched,
                "2026-12-29T23:05:05Z",
            );
            assert!(
                matches!(
                    conns
                        .iter()
                        .find(|c| c.provider_id == maple_op)
                        .unwrap()
                        .usage,
                    UsageState::Unavailable { ref reason } if reason.starts_with("Account changed")
                ),
                "error observation with fetchedAt={bad_fetched_at:?} must stay suppressed"
            );
        }

        // 3. Cached RateLimited with a post-change outer `fetchedAt` and a pre-switch
        //    `lastSuccessful` balance MUST still fail closed (balance isolation preserved).
        let cached_rl_old = parse_paseo_usage_json(serde_json::json!([{
            "id": "maple:acct_a",
            "sourceId": "maple",
            "sourceLabel": "Maple",
            "fetchedAt": "2026-12-29T23:05:00Z",
            "lastSuccessful": {
                "report": {
                    "status": "available",
                    "observedAt": "2026-12-29T22:00:00Z",
                    "windows": [],
                    "balances": [{ "id": "credits", "label": "Credits", "unit": "credits", "remaining": 999 }]
                }
            },
            "report": {
                "status": "error",
                "error": "429 rate limited",
                "retryAt": "2026-12-29T23:10:00Z"
            }
        }]));
        assert!(deduplicate_usage_reports(&cached_rl_old, &stored_switched, false).is_empty());
        let conns_cached_rl = build_provider_connections(
            ProviderHostMode::LocalBuilder,
            &AgentPolicy::default(),
            &AgentPreferences::default(),
            &[],
            true,
            &cached_rl_old,
            false,
            &stored_switched,
            "2026-12-29T23:05:05Z",
        );
        assert!(matches!(
            conns_cached_rl
                .iter()
                .find(|c| c.provider_id == maple_op)
                .unwrap()
                .usage,
            UsageState::Unavailable { ref reason } if reason.starts_with("Account changed")
        ));

        // 4. Conflicting cached reading-age evidence (`successfulAt` vs
        //    `lastSuccessful.fetchedAt` when `observedAt` is missing) MUST fail
        //    closed in BOTH per-provider and aggregate views for both Stale and
        //    cached RateLimited reports, while consistent post-change timestamps
        //    admit cleanly.
        for (label, succ_at, ls_fetched_at, err_msg) in [
            (
                "stale pre-change successfulAt with post-change lastSuccessful.fetchedAt",
                Some("2026-12-29T22:55:00Z"),
                Some("2026-12-29T23:05:00Z"),
                "upstream timeout",
            ),
            (
                "rate-limited pre-change successfulAt with post-change lastSuccessful.fetchedAt",
                Some("2026-12-29T22:55:00Z"),
                Some("2026-12-29T23:05:00Z"),
                "429 rate limited",
            ),
            (
                "stale post-change successfulAt with pre-change lastSuccessful.fetchedAt",
                Some("2026-12-29T23:05:00Z"),
                Some("2026-12-29T22:55:00Z"),
                "upstream timeout",
            ),
        ] {
            let conflicting = parse_paseo_usage_json(serde_json::json!([{
                "id": "maple:acct_conflict",
                "sourceId": "maple",
                "sourceLabel": "Maple",
                "fetchedAt": "2026-12-29T23:06:00Z",
                "successfulAt": succ_at,
                "lastSuccessful": {
                    "fetchedAt": ls_fetched_at,
                    "report": {
                        "status": "available",
                        "observedAt": null,
                        "windows": [],
                        "balances": [{ "id": "credits", "label": "Credits", "unit": "credits", "remaining": 777 }]
                    }
                },
                "report": {
                    "status": "error",
                    "error": err_msg
                }
            }]));
            assert!(
                deduplicate_usage_reports(&conflicting, &stored_switched, false).is_empty(),
                "{label} must be suppressed in aggregate view"
            );
            let conns_conflict = build_provider_connections(
                ProviderHostMode::LocalBuilder,
                &AgentPolicy::default(),
                &AgentPreferences::default(),
                &[],
                true,
                &conflicting,
                false,
                &stored_switched,
                "2026-12-29T23:06:05Z",
            );
            assert!(
                matches!(
                    conns_conflict
                        .iter()
                        .find(|c| c.provider_id == maple_op)
                        .unwrap()
                        .usage,
                    UsageState::Unavailable { ref reason } if reason.starts_with("Account changed")
                ),
                "{label} must remain isolated in per-provider view"
            );
        }

        // Consistent post-change cached evidence (both absent successfulAt + post-change
        // lastSuccessful.fetchedAt, and both post-change) surfaces cleanly in both views.
        for (label, succ_at) in [
            (
                "absent successfulAt with post-change lastSuccessful.fetchedAt",
                None,
            ),
            (
                "post-change successfulAt and post-change lastSuccessful.fetchedAt",
                Some("2026-12-29T23:05:00Z"),
            ),
        ] {
            let consistent = parse_paseo_usage_json(serde_json::json!([{
                "id": "maple:acct_b_cached",
                "sourceId": "maple",
                "sourceLabel": "Maple",
                "fetchedAt": "2026-12-29T23:06:00Z",
                "successfulAt": succ_at,
                "lastSuccessful": {
                    "fetchedAt": "2026-12-29T23:05:00Z",
                    "report": {
                        "status": "available",
                        "observedAt": null,
                        "windows": [],
                        "balances": [{ "id": "credits", "label": "Credits", "unit": "credits", "remaining": 123 }]
                    }
                },
                "report": {
                    "status": "error",
                    "error": "upstream timeout"
                }
            }]));
            let agg_consistent = deduplicate_usage_reports(&consistent, &stored_switched, false);
            assert_eq!(
                agg_consistent.len(),
                1,
                "{label} should surface in aggregate view"
            );
            assert_eq!(agg_consistent[0].balances[0].remaining, Some(123.0));
            let conns_consistent = build_provider_connections(
                ProviderHostMode::LocalBuilder,
                &AgentPolicy::default(),
                &AgentPreferences::default(),
                &[],
                true,
                &consistent,
                false,
                &stored_switched,
                "2026-12-29T23:06:05Z",
            );
            assert!(
                matches!(
                    conns_consistent
                        .iter()
                        .find(|c| c.provider_id == maple_op)
                        .unwrap()
                        .usage,
                    UsageState::Stale { .. }
                ),
                "{label} should surface as Stale in per-provider view"
            );
        }
    }

    #[tokio::test]
    async fn staged_replacement_cancellation_disposes_verified_and_promoted_proofs() {
        #[derive(Default)]
        struct TrackingStager {
            discarded: Mutex<Vec<String>>,
            committed: Mutex<Vec<String>>,
            rolled_back: Mutex<Vec<String>>,
        }

        #[async_trait]
        impl CredentialStager for TrackingStager {
            fn replacement_behavior(
                &self,
                _provider_id: &ProviderInstanceId,
                _mechanism: AuthMechanismKind,
            ) -> ReplacementBehavior {
                ReplacementBehavior::StagedVerifiedBeforeActivate(
                    order_up_core::provider_onboarding::StagedReplacementCapability {
                        broker_name: "test-broker".to_owned(),
                    },
                )
            }

            async fn stage_and_verify(
                &self,
                _provider_id: &ProviderInstanceId,
                _candidate_secret: &str,
                _model: Option<&str>,
            ) -> Result<StagedCandidateOutcome, OrderUpError> {
                Ok(StagedCandidateOutcome::Passed(
                    VerifiedStagedCandidate::new(
                        "stg_cancel_1".to_owned(),
                        "2026-12-30T00:00:00Z".to_owned(),
                        None,
                    ),
                ))
            }

            async fn promote(
                &self,
                candidate: VerifiedStagedCandidate,
            ) -> Result<PromotedStagedCandidate, OrderUpError> {
                Ok(PromotedStagedCandidate::new(candidate.into_staged_id()))
            }

            async fn commit_promotion(&self, promoted: PromotedStagedCandidate) {
                self.committed
                    .lock()
                    .unwrap()
                    .push(promoted.into_staged_id());
            }

            async fn rollback_promotion(
                &self,
                promoted: PromotedStagedCandidate,
            ) -> Result<(), RollbackPromotionError> {
                self.rolled_back
                    .lock()
                    .unwrap()
                    .push(promoted.into_staged_id());
                Ok(())
            }

            async fn discard(&self, candidate: VerifiedStagedCandidate) {
                self.discarded
                    .lock()
                    .unwrap()
                    .push(candidate.into_staged_id());
            }

            async fn install_in_place(
                &self,
                _provider_id: &ProviderInstanceId,
                _candidate_secret: &str,
            ) -> Result<(), OrderUpError> {
                Ok(())
            }
        }

        async fn wait_for_len(list: &Mutex<Vec<String>>, expected: usize) {
            for _ in 0..100 {
                if list.lock().unwrap().len() >= expected {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            panic!("timed out waiting for stager cleanup list to reach {expected}");
        }

        let (_dir, db, cancel) = open_test_db().await;
        let stager = Arc::new(TrackingStager::default());
        let pending_store = Arc::new(PendingPromotedStore::default());

        // 1. Dropping the guard while holding an unpromoted VerifiedStagedCandidate
        //    (cancellation while awaiting Phase 1 readiness) MUST discard the candidate
        //    and transition the verifying session to terminal `failed`.
        let s1 = start_onboarding_session(
            &db,
            ProviderHostMode::LocalBuilder,
            "alice",
            StartOnboardingRequest {
                provider_id: "kitchen-maple".to_owned(),
                uses: vec![ConnectionUse::AutonomousCoding],
                mechanism: AuthMechanismKind::ApiKey,
                ttl_secs: Some(600),
            },
        )
        .await
        .unwrap();
        let s1_id = s1.meta().session_id.clone();
        let v1 = s1
            .into_awaiting_user("alice", db.now().unix_timestamp())
            .unwrap()
            .begin_verification("alice", db.now().unix_timestamp())
            .unwrap();
        assert!(db
            .update_onboarding_session_if_unexpired("awaiting_user".to_owned(), v1.snapshot(), None)
            .await
            .unwrap());
        {
            let mut guard = InterruptedProbeGuard::for_verifying_session(
                db.clone(),
                v1.meta().clone(),
                Arc::clone(&stager) as Arc<dyn CredentialStager>,
                Arc::clone(&pending_store),
            );
            guard.hold_verified_candidate(VerifiedStagedCandidate::new(
                "stg_verified_drop".to_owned(),
                "2026-12-30T00:00:00Z".to_owned(),
                None,
            ));
        }
        wait_for_len(&stager.discarded, 1).await;
        assert_eq!(*stager.discarded.lock().unwrap(), vec!["stg_verified_drop"]);
        for _ in 0..100 {
            if get_onboarding_session(&db, "alice", &s1_id)
                .await
                .unwrap()
                .state_name()
                == "failed"
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(
            get_onboarding_session(&db, "alice", &s1_id)
                .await
                .unwrap()
                .state_name(),
            "failed"
        );

        // 2. Dropping the guard while holding PromotedStagedCandidate BEFORE DB
        //    activation commits `Ready` MUST close the session and roll back promotion.
        let s2 = start_onboarding_session(
            &db,
            ProviderHostMode::LocalBuilder,
            "alice",
            StartOnboardingRequest {
                provider_id: "kitchen-maple".to_owned(),
                uses: vec![ConnectionUse::AutonomousCoding],
                mechanism: AuthMechanismKind::ApiKey,
                ttl_secs: Some(600),
            },
        )
        .await
        .unwrap();
        let s2_id = s2.meta().session_id.clone();
        let v2 = s2
            .into_awaiting_user("alice", db.now().unix_timestamp())
            .unwrap()
            .begin_verification("alice", db.now().unix_timestamp())
            .unwrap();
        assert!(db
            .update_onboarding_session_if_unexpired("awaiting_user".to_owned(), v2.snapshot(), None)
            .await
            .unwrap());
        {
            let mut guard = InterruptedProbeGuard::for_verifying_session(
                db.clone(),
                v2.meta().clone(),
                Arc::clone(&stager) as Arc<dyn CredentialStager>,
                Arc::clone(&pending_store),
            );
            guard.hold_promoted_candidate(PromotedStagedCandidate::new(
                "stg_promoted_drop_uncommitted".to_owned(),
            ));
        }
        wait_for_len(&stager.rolled_back, 1).await;
        assert_eq!(
            *stager.rolled_back.lock().unwrap(),
            vec!["stg_promoted_drop_uncommitted"]
        );
        assert!(stager.committed.lock().unwrap().is_empty());
        assert_eq!(pending_store.len().await, 0);
        assert_eq!(
            get_onboarding_session(&db, "alice", &s2_id)
                .await
                .unwrap()
                .state_name(),
            "failed"
        );

        // 3. Dropping the guard while holding PromotedStagedCandidate AFTER DB
        //    activation already committed `Ready` MUST commit promotion (never roll back
        //    a committed DB activation).
        let s3 = start_onboarding_session(
            &db,
            ProviderHostMode::LocalBuilder,
            "alice",
            StartOnboardingRequest {
                provider_id: "kitchen-maple".to_owned(),
                uses: vec![ConnectionUse::AutonomousCoding],
                mechanism: AuthMechanismKind::ApiKey,
                ttl_secs: Some(600),
            },
        )
        .await
        .unwrap();
        let v3 = s3
            .into_awaiting_user("alice", db.now().unix_timestamp())
            .unwrap()
            .begin_verification("alice", db.now().unix_timestamp())
            .unwrap();
        let v3_meta = v3.meta().clone();
        assert!(db
            .update_onboarding_session_if_unexpired("awaiting_user".to_owned(), v3.snapshot(), None)
            .await
            .unwrap());
        let ready3: PersistedOnboardingSession = v3
            .mark_verified(
                "2026-12-30T00:00:00Z".to_owned(),
                Some("Committed Key".to_owned()),
                db.now().unix_timestamp(),
            )
            .into();
        assert!(db
            .update_onboarding_session_if_unexpired("verifying".to_owned(), ready3, None)
            .await
            .unwrap());
        {
            let mut guard = InterruptedProbeGuard::for_verifying_session(
                db.clone(),
                v3_meta,
                Arc::clone(&stager) as Arc<dyn CredentialStager>,
                Arc::clone(&pending_store),
            );
            guard.hold_promoted_candidate(PromotedStagedCandidate::new(
                "stg_promoted_drop_committed".to_owned(),
            ));
        }
        wait_for_len(&stager.committed, 1).await;
        assert_eq!(
            *stager.committed.lock().unwrap(),
            vec!["stg_promoted_drop_committed"]
        );
        assert_eq!(
            *stager.rolled_back.lock().unwrap(),
            vec!["stg_promoted_drop_uncommitted"]
        );
        assert_eq!(pending_store.len().await, 0);

        // 4. Ambiguous SQLite lookup failure AFTER durable Ready + Connected/Passed
        //    commit MUST preserve PromotedStagedCandidate (never roll back on read
        //    error!) and then commit promotion once SQLite is readable again.
        let s4 = start_onboarding_session(
            &db,
            ProviderHostMode::LocalBuilder,
            "alice",
            StartOnboardingRequest {
                provider_id: "kitchen-maple".to_owned(),
                uses: vec![ConnectionUse::AutonomousCoding],
                mechanism: AuthMechanismKind::ApiKey,
                ttl_secs: Some(600),
            },
        )
        .await
        .unwrap();
        let v4 = s4
            .into_awaiting_user("alice", db.now().unix_timestamp())
            .unwrap()
            .begin_verification("alice", db.now().unix_timestamp())
            .unwrap();
        let v4_meta = v4.meta().clone();
        assert!(db
            .update_onboarding_session_if_unexpired("awaiting_user".to_owned(), v4.snapshot(), None)
            .await
            .unwrap());
        let ready4: PersistedOnboardingSession = v4
            .mark_verified(
                "2026-12-30T00:05:00Z".to_owned(),
                Some("Durable Key".to_owned()),
                db.now().unix_timestamp(),
            )
            .into();
        let maple_cook = ProviderInstanceId::parse("kitchen-maple").unwrap();
        let committed_conn = StoredProviderConnection {
            provider_id: maple_cook.clone(),
            owner: CredentialOwner::IsolatedCook,
            install: InstallState::Ready {
                adapter_version: None,
                native_version: None,
            },
            auth: AuthState::Connected {
                account_label: Some("Durable Key".to_owned()),
                auth_method: Some("api_key".to_owned()),
            },
            verification: VerificationState::Passed {
                verified_at: "2026-12-30T00:05:00Z".to_owned(),
                model: None,
            },
            usage: UsageState::Unsupported { reason: None },
            enrollment: EnrollmentState::Disabled,
            updated_at: "2026-12-30T00:05:00Z".to_owned(),
            revision: 0,
        };
        assert!(db
            .finalize_onboarding_activation(
                "verifying".to_owned(),
                ready4,
                None,
                committed_conn,
                None
            )
            .await
            .unwrap()
            .is_some());

        // Simulate a transient SQLite lookup failure while cancelling.
        db.set_onboarding_sessions_table_offline_for_test(true)
            .await
            .unwrap();
        {
            let mut guard = InterruptedProbeGuard::for_verifying_session(
                db.clone(),
                v4_meta,
                Arc::clone(&stager) as Arc<dyn CredentialStager>,
                Arc::clone(&pending_store),
            );
            guard.hold_promoted_candidate(PromotedStagedCandidate::new(
                "stg_ambiguous_ready".to_owned(),
            ));
        }
        for _ in 0..100 {
            if pending_store.len().await == 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(
            pending_store.len().await,
            1,
            "failed session lookup must preserve PromotedStagedCandidate for retry"
        );
        assert_eq!(
            *stager.rolled_back.lock().unwrap(),
            vec!["stg_promoted_drop_uncommitted"],
            "ambiguous read failure must NEVER roll back a durably committed Ready activation"
        );
        assert_eq!(
            *stager.committed.lock().unwrap(),
            vec!["stg_promoted_drop_committed"],
            "ambiguous read failure must not prematurely commit before establishing Ready"
        );

        // Once SQLite becomes readable again, reconciliation establishes Ready and commits.
        db.set_onboarding_sessions_table_offline_for_test(false)
            .await
            .unwrap();
        assert_eq!(pending_store.reconcile_all(&db).await, 1);
        assert_eq!(pending_store.len().await, 0);
        assert_eq!(
            *stager.committed.lock().unwrap(),
            vec!["stg_promoted_drop_committed", "stg_ambiguous_ready"]
        );
        assert_eq!(
            *stager.rolled_back.lock().unwrap(),
            vec!["stg_promoted_drop_uncommitted"]
        );
        let durable_conn = db
            .read_handle()
            .get_provider_connection(maple_cook)
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(durable_conn.auth, AuthState::Connected { .. }));
        assert!(matches!(
            durable_conn.verification,
            VerificationState::Passed { .. }
        ));

        // 5. Transient writer outage leaving the session still `verifying` MUST ALSO
        //    preserve PromotedStagedCandidate (activation outcome not yet terminal),
        //    then close to `failed` and roll back once a live writer recovers.
        let tmp5 = TempDir::new().unwrap();
        let db5_path = tmp5.path().join("reconcile-verifying.sqlite3");
        let (db5, writer5) = OrderUpWriteDb::open(&db5_path, 8, None).await.unwrap();
        let cancel5 = CancellationToken::new();
        let writer5_handle = tokio::spawn({
            let cancel5 = cancel5.clone();
            async move { writer5.run(cancel5).await }
        });
        let stager5 = Arc::new(TrackingStager::default());
        let pending_store5 = Arc::new(PendingPromotedStore::default());
        let s5 = start_onboarding_session(
            &db5,
            ProviderHostMode::LocalBuilder,
            "alice",
            StartOnboardingRequest {
                provider_id: "kitchen-maple".to_owned(),
                uses: vec![ConnectionUse::AutonomousCoding],
                mechanism: AuthMechanismKind::ApiKey,
                ttl_secs: Some(600),
            },
        )
        .await
        .unwrap();
        let s5_id = s5.meta().session_id.clone();
        let v5 = s5
            .into_awaiting_user("alice", db5.now().unix_timestamp())
            .unwrap()
            .begin_verification("alice", db5.now().unix_timestamp())
            .unwrap();
        let v5_meta = v5.meta().clone();
        assert!(db5
            .update_onboarding_session_if_unexpired("awaiting_user".to_owned(), v5.snapshot(), None)
            .await
            .unwrap());
        // Stop writer before dropping guard so abort write fails and session stays `verifying`.
        cancel5.cancel();
        let _ = writer5_handle.await;
        {
            let mut guard = InterruptedProbeGuard::for_verifying_session(
                db5.clone(),
                v5_meta,
                Arc::clone(&stager5) as Arc<dyn CredentialStager>,
                Arc::clone(&pending_store5),
            );
            guard.hold_promoted_candidate(PromotedStagedCandidate::new(
                "stg_indeterminate_verifying".to_owned(),
            ));
        }
        for _ in 0..100 {
            if pending_store5.len().await == 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(pending_store5.len().await, 1);
        assert!(stager5.committed.lock().unwrap().is_empty());
        assert!(stager5.rolled_back.lock().unwrap().is_empty());
        drop(db5);

        // Reopen with a live writer; reconciliation transitions `verifying -> failed`
        // and rolls back the uncommitted promotion cleanly.
        let (db5_live, writer5_live) = OrderUpWriteDb::open(&db5_path, 8, None).await.unwrap();
        let cancel5_live = CancellationToken::new();
        let writer5_live_handle = tokio::spawn({
            let cancel5_live = cancel5_live.clone();
            async move { writer5_live.run(cancel5_live).await }
        });
        assert_eq!(pending_store5.reconcile_all(&db5_live).await, 1);
        assert_eq!(pending_store5.len().await, 0);
        assert_eq!(
            *stager5.rolled_back.lock().unwrap(),
            vec!["stg_indeterminate_verifying"]
        );
        assert!(stager5.committed.lock().unwrap().is_empty());
        assert_eq!(
            get_onboarding_session(&db5_live, "alice", &s5_id)
                .await
                .unwrap()
                .state_name(),
            "failed"
        );
        cancel5_live.cancel();
        let _ = writer5_live_handle.await;

        cancel.cancel();
    }

    #[tokio::test]
    async fn pending_promotion_reconciliation_survives_caller_abort_expired_verifying_outage_and_rollback_failures(
    ) {
        use std::sync::atomic::AtomicBool;

        struct ScriptedBrokerStager {
            commit_entered: Option<Arc<tokio::sync::Notify>>,
            commit_release: Option<Arc<tokio::sync::Notify>>,
            rollback_entered: Option<Arc<tokio::sync::Notify>>,
            rollback_release: Option<Arc<tokio::sync::Notify>>,
            fail_rollback: AtomicBool,
            on_promote_disconnect_db: Option<(OrderUpWriteDb, ProviderInstanceId)>,
            committed: Mutex<Vec<String>>,
            rolled_back_ok: Mutex<Vec<String>>,
            rollback_attempts: Mutex<Vec<String>>,
        }

        #[async_trait]
        impl CredentialStager for ScriptedBrokerStager {
            fn replacement_behavior(
                &self,
                _provider_id: &ProviderInstanceId,
                _mechanism: AuthMechanismKind,
            ) -> ReplacementBehavior {
                ReplacementBehavior::StagedVerifiedBeforeActivate(
                    order_up_core::provider_onboarding::StagedReplacementCapability {
                        broker_name: "scripted-broker".to_owned(),
                    },
                )
            }

            async fn stage_and_verify(
                &self,
                _provider_id: &ProviderInstanceId,
                _candidate_secret: &str,
                _model: Option<&str>,
            ) -> Result<StagedCandidateOutcome, OrderUpError> {
                Ok(StagedCandidateOutcome::Passed(
                    VerifiedStagedCandidate::new(
                        "stg_direct_1".to_owned(),
                        "2026-12-30T00:10:00Z".to_owned(),
                        None,
                    ),
                ))
            }

            async fn promote(
                &self,
                candidate: VerifiedStagedCandidate,
            ) -> Result<PromotedStagedCandidate, OrderUpError> {
                let staged_id = candidate.into_staged_id();
                if let Some((ref db, ref provider_id)) = self.on_promote_disconnect_db {
                    let disconnected = StoredProviderConnection {
                        provider_id: provider_id.clone(),
                        owner: provider_id.credential_owner(),
                        install: InstallState::Ready {
                            adapter_version: None,
                            native_version: None,
                        },
                        auth: AuthState::Missing,
                        verification: VerificationState::NeverChecked,
                        usage: UsageState::Unsupported { reason: None },
                        enrollment: EnrollmentState::Disabled,
                        updated_at: "2026-12-30T00:10:01Z".to_owned(),
                        revision: 0,
                    };
                    let _ = db
                        .disconnect_provider_atomic(disconnected, false, true, true)
                        .await
                        .unwrap();
                }
                Ok(PromotedStagedCandidate::new(staged_id))
            }

            async fn commit_promotion(&self, promoted: PromotedStagedCandidate) {
                if let Some(ref entered) = self.commit_entered {
                    entered.notify_one();
                }
                if let Some(ref release) = self.commit_release {
                    release.notified().await;
                }
                self.committed
                    .lock()
                    .unwrap()
                    .push(promoted.into_staged_id());
            }

            async fn rollback_promotion(
                &self,
                promoted: PromotedStagedCandidate,
            ) -> Result<(), RollbackPromotionError> {
                self.rollback_attempts
                    .lock()
                    .unwrap()
                    .push(promoted.staged_id().to_owned());
                if let Some(ref entered) = self.rollback_entered {
                    entered.notify_one();
                }
                if let Some(ref release) = self.rollback_release {
                    release.notified().await;
                }
                if self.fail_rollback.load(Ordering::SeqCst) {
                    return Err(RollbackPromotionError {
                        promoted,
                        error: OrderUpError::Config(
                            "broker transient rollback failure secret=sk-rb-fail-999".to_owned(),
                        ),
                    });
                }
                self.rolled_back_ok
                    .lock()
                    .unwrap()
                    .push(promoted.into_staged_id());
                Ok(())
            }

            async fn discard(&self, _candidate: VerifiedStagedCandidate) {}

            async fn install_in_place(
                &self,
                _provider_id: &ProviderInstanceId,
                _candidate_secret: &str,
            ) -> Result<(), OrderUpError> {
                Ok(())
            }
        }

        // -----------------------------------------------------------------
        // 1. Aborted multi-proof reconciliation while SQLite is unavailable
        //    + transient broker rollback failure: ZERO proofs dropped,
        //    rollback failure NOT counted resolved, and subsequent retry
        //    consumes every proof EXACTLY ONCE.
        // -----------------------------------------------------------------
        {
            let (_dir, db, cancel) = open_test_db().await;
            let store = Arc::new(PendingPromotedStore::default());
            let rb_entered = Arc::new(tokio::sync::Notify::new());
            let rb_release = Arc::new(tokio::sync::Notify::new());
            let stager_blocking = Arc::new(ScriptedBrokerStager {
                commit_entered: None,
                commit_release: None,
                rollback_entered: Some(Arc::clone(&rb_entered)),
                rollback_release: Some(Arc::clone(&rb_release)),
                fail_rollback: AtomicBool::new(true),
                on_promote_disconnect_db: None,
                committed: Mutex::new(Vec::new()),
                rolled_back_ok: Mutex::new(Vec::new()),
                rollback_attempts: Mutex::new(Vec::new()),
            });
            let stager_plain = Arc::new(ScriptedBrokerStager {
                commit_entered: None,
                commit_release: None,
                rollback_entered: None,
                rollback_release: None,
                fail_rollback: AtomicBool::new(false),
                on_promote_disconnect_db: None,
                committed: Mutex::new(Vec::new()),
                rolled_back_ok: Mutex::new(Vec::new()),
                rollback_attempts: Mutex::new(Vec::new()),
            });

            // Proof 1: durably Failed (will pause in rollback_promotion and fail first attempt).
            let s1 = start_onboarding_session(
                &db,
                ProviderHostMode::LocalBuilder,
                "alice",
                StartOnboardingRequest {
                    provider_id: "kitchen-maple".to_owned(),
                    uses: vec![ConnectionUse::AutonomousCoding],
                    mechanism: AuthMechanismKind::ApiKey,
                    ttl_secs: Some(600),
                },
            )
            .await
            .unwrap();
            let v1 = s1
                .into_awaiting_user("alice", db.now().unix_timestamp())
                .unwrap()
                .begin_verification("alice", db.now().unix_timestamp())
                .unwrap();
            let m1 = v1.meta().clone();
            assert!(db
                .update_onboarding_session_if_unexpired(
                    "awaiting_user".to_owned(),
                    v1.snapshot(),
                    None,
                )
                .await
                .unwrap());
            let f1: PersistedOnboardingSession = v1
                .mark_failed("prior failure".to_owned(), db.now().unix_timestamp())
                .into();
            assert!(db
                .update_onboarding_session("verifying".to_owned(), f1)
                .await
                .unwrap());

            // Proof 2: durably Ready.
            let s2 = start_onboarding_session(
                &db,
                ProviderHostMode::LocalBuilder,
                "alice",
                StartOnboardingRequest {
                    provider_id: "kitchen-maple".to_owned(),
                    uses: vec![ConnectionUse::AutonomousCoding],
                    mechanism: AuthMechanismKind::ApiKey,
                    ttl_secs: Some(600),
                },
            )
            .await
            .unwrap();
            let v2 = s2
                .into_awaiting_user("alice", db.now().unix_timestamp())
                .unwrap()
                .begin_verification("alice", db.now().unix_timestamp())
                .unwrap();
            let m2 = v2.meta().clone();
            assert!(db
                .update_onboarding_session_if_unexpired(
                    "awaiting_user".to_owned(),
                    v2.snapshot(),
                    None,
                )
                .await
                .unwrap());
            let r2: PersistedOnboardingSession = v2
                .mark_verified(
                    "2026-12-30T00:10:00Z".to_owned(),
                    Some("Ready Key".to_owned()),
                    db.now().unix_timestamp(),
                )
                .into();
            assert!(db
                .update_onboarding_session("verifying".to_owned(), r2)
                .await
                .unwrap());

            // Proof 3: durably Failed.
            let s3 = start_onboarding_session(
                &db,
                ProviderHostMode::LocalBuilder,
                "alice",
                StartOnboardingRequest {
                    provider_id: "kitchen-maple".to_owned(),
                    uses: vec![ConnectionUse::AutonomousCoding],
                    mechanism: AuthMechanismKind::ApiKey,
                    ttl_secs: Some(600),
                },
            )
            .await
            .unwrap();
            let v3 = s3
                .into_awaiting_user("alice", db.now().unix_timestamp())
                .unwrap()
                .begin_verification("alice", db.now().unix_timestamp())
                .unwrap();
            let m3 = v3.meta().clone();
            assert!(db
                .update_onboarding_session_if_unexpired(
                    "awaiting_user".to_owned(),
                    v3.snapshot(),
                    None,
                )
                .await
                .unwrap());
            let f3: PersistedOnboardingSession = v3
                .mark_failed("prior failure 3".to_owned(), db.now().unix_timestamp())
                .into();
            assert!(db
                .update_onboarding_session("verifying".to_owned(), f3)
                .await
                .unwrap());

            store
                .push(PendingPromotedReconciliation {
                    meta: m1,
                    interrupted_message: "interrupted",
                    promoted: PromotedStagedCandidate::new("stg_abort_rb_fail".to_owned()),
                    stager: Arc::clone(&stager_blocking) as Arc<dyn CredentialStager>,
                })
                .await;
            store
                .push(PendingPromotedReconciliation {
                    meta: m2,
                    interrupted_message: "interrupted",
                    promoted: PromotedStagedCandidate::new("stg_abort_ready".to_owned()),
                    stager: Arc::clone(&stager_plain) as Arc<dyn CredentialStager>,
                })
                .await;
            store
                .push(PendingPromotedReconciliation {
                    meta: m3,
                    interrupted_message: "interrupted",
                    promoted: PromotedStagedCandidate::new("stg_abort_failed".to_owned()),
                    stager: Arc::clone(&stager_plain) as Arc<dyn CredentialStager>,
                })
                .await;

            // Start reconciliation in a caller task and abort it mid-flight!
            let caller = tokio::spawn({
                let store = Arc::clone(&store);
                let db = db.clone();
                async move { store.reconcile_all(&db).await }
            });
            rb_entered.notified().await;
            // While proof 1 is actively in flight, store MUST NOT report empty.
            assert!(!store.is_empty().await);
            assert_eq!(store.total_tracked().await, 3);

            // Abort caller request mid-reconciliation!
            caller.abort();
            let _ = caller.await;

            // Make SQLite unavailable before releasing proof 1 so proofs 2 & 3
            // hit DB read failures inside the detached pass too.
            db.set_onboarding_sessions_table_offline_for_test(true)
                .await
                .unwrap();
            rb_release.notify_one();

            // Wait for the detached pass to return all 3 unresolved proofs to the store.
            for _ in 0..100 {
                if store.len().await == 3 && store.total_tracked().await == 3 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            assert_eq!(
                store.len().await,
                3,
                "aborted reconciliation must preserve all 3 proofs (failed rollback + 2 DB-offline)"
            );
            assert!(stager_blocking.rolled_back_ok.lock().unwrap().is_empty());
            assert!(stager_plain.committed.lock().unwrap().is_empty());
            assert!(stager_plain.rolled_back_ok.lock().unwrap().is_empty());

            // Recover SQLite + broker, then run a fresh reconciliation pass:
            // every single proof MUST be consumed exactly once.
            db.set_onboarding_sessions_table_offline_for_test(false)
                .await
                .unwrap();
            stager_blocking.fail_rollback.store(false, Ordering::SeqCst);
            let retry_task = tokio::spawn({
                let store = Arc::clone(&store);
                let db = db.clone();
                async move { store.reconcile_all(&db).await }
            });
            rb_entered.notified().await;
            rb_release.notify_one();
            let resolved = retry_task.await.unwrap();
            assert_eq!(resolved, 3);
            assert!(store.is_empty().await);
            assert_eq!(
                *stager_blocking.rolled_back_ok.lock().unwrap(),
                vec!["stg_abort_rb_fail"]
            );
            assert_eq!(
                *stager_plain.committed.lock().unwrap(),
                vec!["stg_abort_ready"]
            );
            assert_eq!(
                *stager_plain.rolled_back_ok.lock().unwrap(),
                vec!["stg_abort_failed"]
            );
            // A further pass is a strict no-op (zero duplicate consumption).
            assert_eq!(store.reconcile_all(&db).await, 0);
            assert_eq!(stager_blocking.rolled_back_ok.lock().unwrap().len(), 1);
            assert_eq!(stager_plain.committed.lock().unwrap().len(), 1);
            assert_eq!(stager_plain.rolled_back_ok.lock().unwrap().len(), 1);

            cancel.cancel();
        }

        // -----------------------------------------------------------------
        // 2. Expired-but-durably-`Verifying` session during writer outage:
        //    reader-clock synthetic `Expired` MUST NOT trigger premature
        //    rollback while SQLite row is still durably `verifying`.
        // -----------------------------------------------------------------
        {
            let tmp = TempDir::new().unwrap();
            let db_path = tmp.path().join("expired-verifying-outage.sqlite3");
            let (db, writer) = OrderUpWriteDb::open(&db_path, 8, None).await.unwrap();
            let cancel = CancellationToken::new();
            let writer_handle = tokio::spawn({
                let cancel = cancel.clone();
                async move { writer.run(cancel).await }
            });
            let stager = Arc::new(ScriptedBrokerStager {
                commit_entered: None,
                commit_release: None,
                rollback_entered: None,
                rollback_release: None,
                fail_rollback: AtomicBool::new(false),
                on_promote_disconnect_db: None,
                committed: Mutex::new(Vec::new()),
                rolled_back_ok: Mutex::new(Vec::new()),
                rollback_attempts: Mutex::new(Vec::new()),
            });
            let store = Arc::new(PendingPromotedStore::default());

            let s = start_onboarding_session(
                &db,
                ProviderHostMode::LocalBuilder,
                "alice",
                StartOnboardingRequest {
                    provider_id: "kitchen-maple".to_owned(),
                    uses: vec![ConnectionUse::AutonomousCoding],
                    mechanism: AuthMechanismKind::ApiKey,
                    ttl_secs: Some(600),
                },
            )
            .await
            .unwrap();
            let sid = s.meta().session_id.clone();
            let v = s
                .into_awaiting_user("alice", db.now().unix_timestamp())
                .unwrap()
                .begin_verification("alice", db.now().unix_timestamp())
                .unwrap();
            let v_meta = v.meta().clone();
            assert!(db
                .update_onboarding_session_if_unexpired(
                    "awaiting_user".to_owned(),
                    v.snapshot(),
                    None,
                )
                .await
                .unwrap());
            // Expire `expires_at` in SQLite WITHOUT changing durable `state = 'verifying'`.
            db.expire_onboarding_session_for_test(sid.clone())
                .await
                .unwrap();

            // Confirm read-time view projects synthetic `expired`, while persisted
            // view still reports actual durable `verifying`.
            assert_eq!(
                get_onboarding_session(&db, "alice", &sid)
                    .await
                    .unwrap()
                    .state_name(),
                "expired"
            );
            let persisted = db
                .get_persisted_onboarding_session_for_operator(sid.clone(), "alice".to_owned())
                .await
                .unwrap();
            assert!(matches!(
                persisted,
                OnboardingSessionLookup::Found(ref sess) if sess.state_name() == "verifying"
            ));

            // Stop writer before guard drops so `finalize_aborted_verifying_meta` fails.
            cancel.cancel();
            let _ = writer_handle.await;
            {
                let mut guard = InterruptedProbeGuard::for_verifying_session(
                    db.clone(),
                    v_meta,
                    Arc::clone(&stager) as Arc<dyn CredentialStager>,
                    Arc::clone(&store),
                );
                guard.hold_promoted_candidate(PromotedStagedCandidate::new(
                    "stg_expired_but_verifying".to_owned(),
                ));
            }
            for _ in 0..100 {
                if store.len().await == 1 && store.total_tracked().await == 1 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            assert_eq!(store.len().await, 1);
            assert!(
                stager.rolled_back_ok.lock().unwrap().is_empty(),
                "synthetic reader-clock Expired must NOT roll back a durably Verifying row during writer outage"
            );
            assert!(stager.committed.lock().unwrap().is_empty());
            drop(db);

            // Reopen with live writer: reconciliation persists `expired` and then
            // rolls back the proof cleanly.
            let (db_live, writer_live) = OrderUpWriteDb::open(&db_path, 8, None).await.unwrap();
            let cancel_live = CancellationToken::new();
            let writer_live_handle = tokio::spawn({
                let cancel_live = cancel_live.clone();
                async move { writer_live.run(cancel_live).await }
            });
            assert_eq!(store.reconcile_all(&db_live).await, 1);
            assert!(store.is_empty().await);
            assert_eq!(
                *stager.rolled_back_ok.lock().unwrap(),
                vec!["stg_expired_but_verifying"]
            );
            let persisted_after = db_live
                .get_persisted_onboarding_session_for_operator(sid, "alice".to_owned())
                .await
                .unwrap();
            assert!(matches!(
                persisted_after,
                OnboardingSessionLookup::Found(ref sess) if sess.state_name() == "expired"
            ));
            cancel_live.cancel();
            let _ = writer_live_handle.await;
        }

        // -----------------------------------------------------------------
        // 3. Cancellation during direct Phase 3 `commit_promotion` and
        //    `rollback_promotion` awaits in `submit_onboarding_session`:
        //    both complete safely without dropping linear proofs, and a
        //    failing direct rollback preserves retryable ownership in the store.
        // -----------------------------------------------------------------
        {
            let (_dir, db, cancel) = open_test_db().await;
            let policy = maple_policy();
            let unused_runner = FakeRunner::new(Vec::new());
            let store = Arc::new(PendingPromotedStore::default());

            // 3a. Abort caller during direct Phase 3 `commit_promotion`.
            let commit_entered = Arc::new(tokio::sync::Notify::new());
            let commit_release = Arc::new(tokio::sync::Notify::new());
            let commit_stager = Arc::new(ScriptedBrokerStager {
                commit_entered: Some(Arc::clone(&commit_entered)),
                commit_release: Some(Arc::clone(&commit_release)),
                rollback_entered: None,
                rollback_release: None,
                fail_rollback: AtomicBool::new(false),
                on_promote_disconnect_db: None,
                committed: Mutex::new(Vec::new()),
                rolled_back_ok: Mutex::new(Vec::new()),
                rollback_attempts: Mutex::new(Vec::new()),
            });
            let s_commit = start_onboarding_session(
                &db,
                ProviderHostMode::LocalBuilder,
                "alice",
                StartOnboardingRequest {
                    provider_id: "kitchen-maple".to_owned(),
                    uses: vec![ConnectionUse::AutonomousCoding],
                    mechanism: AuthMechanismKind::ApiKey,
                    ttl_secs: Some(600),
                },
            )
            .await
            .unwrap();
            let commit_task = tokio::spawn({
                let db = db.clone();
                let stager = Arc::clone(&commit_stager) as Arc<dyn CredentialStager>;
                let store = Arc::clone(&store);
                let policy = policy.clone();
                let sid = s_commit.meta().session_id.clone();
                async move {
                    let runner = FakeRunner::new(Vec::new());
                    submit_onboarding_session_with_pending_promotions(
                        &db,
                        &runner,
                        stager,
                        store,
                        ProviderHostMode::LocalBuilder,
                        &policy,
                        "alice",
                        &sid,
                        SubmitOnboardingRequest {
                            api_key: Some("maple_fixture_token_valid".to_owned()),
                            account_label: Some("Direct Commit Cancel".to_owned()),
                            verify_coding: true,
                            retry_verification: false,
                            stage_replacement: true,
                            model: None,
                        },
                    )
                    .await
                }
            });
            commit_entered.notified().await;
            commit_task.abort();
            let _ = commit_task.await;
            commit_release.notify_one();
            for _ in 0..100 {
                if commit_stager.committed.lock().unwrap().len() == 1 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            assert_eq!(
                *commit_stager.committed.lock().unwrap(),
                vec!["stg_direct_1"],
                "aborted caller during direct Phase 3 commit must still complete commit_promotion"
            );
            assert!(commit_stager.rolled_back_ok.lock().unwrap().is_empty());

            // 3b. Abort caller during direct Phase 3 `rollback_promotion` when
            //     broker rollback also fails transiently -> proof preserved in
            //     `store` and retried cleanly once broker recovers.
            let rb_entered = Arc::new(tokio::sync::Notify::new());
            let rb_release = Arc::new(tokio::sync::Notify::new());
            let maple_cook = ProviderInstanceId::parse("kitchen-maple").unwrap();
            let rb_stager = Arc::new(ScriptedBrokerStager {
                commit_entered: None,
                commit_release: None,
                rollback_entered: Some(Arc::clone(&rb_entered)),
                rollback_release: Some(Arc::clone(&rb_release)),
                fail_rollback: AtomicBool::new(true),
                on_promote_disconnect_db: Some((db.clone(), maple_cook)),
                committed: Mutex::new(Vec::new()),
                rolled_back_ok: Mutex::new(Vec::new()),
                rollback_attempts: Mutex::new(Vec::new()),
            });
            let s_rb = start_onboarding_session(
                &db,
                ProviderHostMode::LocalBuilder,
                "alice",
                StartOnboardingRequest {
                    provider_id: "kitchen-maple".to_owned(),
                    uses: vec![ConnectionUse::AutonomousCoding],
                    mechanism: AuthMechanismKind::ApiKey,
                    ttl_secs: Some(600),
                },
            )
            .await
            .unwrap();
            let rb_task = tokio::spawn({
                let db = db.clone();
                let stager = Arc::clone(&rb_stager) as Arc<dyn CredentialStager>;
                let store = Arc::clone(&store);
                let policy = policy.clone();
                let sid = s_rb.meta().session_id.clone();
                async move {
                    let runner = FakeRunner::new(Vec::new());
                    submit_onboarding_session_with_pending_promotions(
                        &db,
                        &runner,
                        stager,
                        store,
                        ProviderHostMode::LocalBuilder,
                        &policy,
                        "alice",
                        &sid,
                        SubmitOnboardingRequest {
                            api_key: Some("maple_fixture_token_valid".to_owned()),
                            account_label: Some("Direct Rollback Cancel".to_owned()),
                            verify_coding: true,
                            retry_verification: false,
                            stage_replacement: true,
                            model: None,
                        },
                    )
                    .await
                }
            });
            rb_entered.notified().await;
            rb_task.abort();
            let _ = rb_task.await;
            rb_release.notify_one();
            for _ in 0..100 {
                if store.len().await == 1 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            assert_eq!(
                store.len().await,
                1,
                "failed direct rollback after caller abort must preserve proof in PendingPromotedStore"
            );
            assert!(rb_stager.rolled_back_ok.lock().unwrap().is_empty());

            // Recover broker and reconcile -> rolls back cleanly exactly once.
            rb_stager.fail_rollback.store(false, Ordering::SeqCst);
            let rec_task = tokio::spawn({
                let store = Arc::clone(&store);
                let db = db.clone();
                async move { store.reconcile_all(&db).await }
            });
            rb_entered.notified().await;
            rb_release.notify_one();
            assert_eq!(rec_task.await.unwrap(), 1);
            assert!(store.is_empty().await);
            assert_eq!(
                *rb_stager.rolled_back_ok.lock().unwrap(),
                vec!["stg_direct_1"]
            );
            let _ = unused_runner;
            cancel.cancel();
        }
    }

    #[tokio::test]
    async fn promote_handoff_preserves_proof_on_unpolled_receiver_drop_receiver_gone_and_normal_claim(
    ) {
        struct BlockingPromoteStager {
            promote_entered: Option<Arc<tokio::sync::Notify>>,
            promote_release: Option<Arc<tokio::sync::Notify>>,
            committed: Mutex<Vec<String>>,
            rolled_back: Mutex<Vec<String>>,
        }

        #[async_trait]
        impl CredentialStager for BlockingPromoteStager {
            fn replacement_behavior(
                &self,
                _provider_id: &ProviderInstanceId,
                _mechanism: AuthMechanismKind,
            ) -> ReplacementBehavior {
                ReplacementBehavior::StagedVerifiedBeforeActivate(
                    order_up_core::provider_onboarding::StagedReplacementCapability {
                        broker_name: "handoff-broker".to_owned(),
                    },
                )
            }

            async fn stage_and_verify(
                &self,
                _provider_id: &ProviderInstanceId,
                _candidate_secret: &str,
                _model: Option<&str>,
            ) -> Result<StagedCandidateOutcome, OrderUpError> {
                Ok(StagedCandidateOutcome::Passed(
                    VerifiedStagedCandidate::new(
                        "stg_unused".to_owned(),
                        "2026-12-30T00:20:00Z".to_owned(),
                        None,
                    ),
                ))
            }

            async fn promote(
                &self,
                candidate: VerifiedStagedCandidate,
            ) -> Result<PromotedStagedCandidate, OrderUpError> {
                if let Some(ref entered) = self.promote_entered {
                    entered.notify_one();
                }
                if let Some(ref release) = self.promote_release {
                    release.notified().await;
                }
                Ok(PromotedStagedCandidate::new(candidate.into_staged_id()))
            }

            async fn commit_promotion(&self, promoted: PromotedStagedCandidate) {
                self.committed
                    .lock()
                    .unwrap()
                    .push(promoted.into_staged_id());
            }

            async fn rollback_promotion(
                &self,
                promoted: PromotedStagedCandidate,
            ) -> Result<(), RollbackPromotionError> {
                self.rolled_back
                    .lock()
                    .unwrap()
                    .push(promoted.into_staged_id());
                Ok(())
            }

            async fn discard(&self, _candidate: VerifiedStagedCandidate) {}

            async fn install_in_place(
                &self,
                _provider_id: &ProviderInstanceId,
                _candidate_secret: &str,
            ) -> Result<(), OrderUpError> {
                Ok(())
            }
        }

        async fn start_verifying_session(
            db: &OrderUpWriteDb,
        ) -> order_up_core::provider_onboarding::OnboardingSessionMeta {
            let s = start_onboarding_session(
                db,
                ProviderHostMode::LocalBuilder,
                "alice",
                StartOnboardingRequest {
                    provider_id: "kitchen-maple".to_owned(),
                    uses: vec![ConnectionUse::AutonomousCoding],
                    mechanism: AuthMechanismKind::ApiKey,
                    ttl_secs: Some(600),
                },
            )
            .await
            .unwrap();
            let v = s
                .into_awaiting_user("alice", db.now().unix_timestamp())
                .unwrap()
                .begin_verification("alice", db.now().unix_timestamp())
                .unwrap();
            let meta = v.meta().clone();
            assert!(db
                .update_onboarding_session_if_unexpired(
                    "awaiting_user".to_owned(),
                    v.snapshot(),
                    None,
                )
                .await
                .unwrap());
            meta
        }

        let (_dir, db, cancel) = open_test_db().await;
        let store = Arc::new(PendingPromotedStore::default());
        let stager = Arc::new(BlockingPromoteStager {
            promote_entered: None,
            promote_release: None,
            committed: Mutex::new(Vec::new()),
            rolled_back: Mutex::new(Vec::new()),
        });

        // 1. Send succeeds while `rx` is still alive, then `rx` is dropped
        //    WITHOUT ever being polled while SQLite is unavailable:
        //    `PromotedHandoffGuard::drop` MUST preserve the proof in `store`
        //    and a subsequent retry after SQLite recovers MUST roll back
        //    EXACTLY ONCE.
        let m1 = start_verifying_session(&db).await;
        db.set_onboarding_sessions_table_offline_for_test(true)
            .await
            .unwrap();
        {
            let (tx, rx) =
                tokio::sync::oneshot::channel::<Result<PromotedHandoffGuard, OrderUpError>>();
            let envelope = PromotedHandoffGuard::new(
                db.clone(),
                Arc::clone(&store),
                PendingPromotedReconciliation {
                    meta: m1.clone(),
                    interrupted_message: "interrupted during handoff",
                    promoted: PromotedStagedCandidate::new("stg_unpolled_rx_offline".to_owned()),
                    stager: Arc::clone(&stager) as Arc<dyn CredentialStager>,
                },
            );
            assert!(
                tx.send(Ok(envelope)).is_ok(),
                "send must deterministically succeed while rx is still alive"
            );
            drop(rx);
        }
        for _ in 0..100 {
            if store.len().await == 1 && store.total_tracked().await == 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(store.len().await, 1);
        assert!(stager.rolled_back.lock().unwrap().is_empty());
        assert!(stager.committed.lock().unwrap().is_empty());

        db.set_onboarding_sessions_table_offline_for_test(false)
            .await
            .unwrap();
        assert_eq!(store.reconcile_all(&db).await, 1);
        assert!(store.is_empty().await);
        assert_eq!(
            *stager.rolled_back.lock().unwrap(),
            vec!["stg_unpolled_rx_offline"]
        );
        assert_eq!(
            get_onboarding_session(&db, "alice", &m1.session_id)
                .await
                .unwrap()
                .state_name(),
            "failed"
        );
        assert_eq!(store.reconcile_all(&db).await, 0);
        assert_eq!(stager.rolled_back.lock().unwrap().len(), 1);

        // 2. Same unpolled-receiver drop with healthy SQLite immediately closes
        //    the session and rolls back EXACTLY ONCE.
        let m2 = start_verifying_session(&db).await;
        {
            let (tx, rx) =
                tokio::sync::oneshot::channel::<Result<PromotedHandoffGuard, OrderUpError>>();
            let envelope = PromotedHandoffGuard::new(
                db.clone(),
                Arc::clone(&store),
                PendingPromotedReconciliation {
                    meta: m2.clone(),
                    interrupted_message: "interrupted during handoff",
                    promoted: PromotedStagedCandidate::new("stg_unpolled_rx_healthy".to_owned()),
                    stager: Arc::clone(&stager) as Arc<dyn CredentialStager>,
                },
            );
            assert!(tx.send(Ok(envelope)).is_ok());
            drop(rx);
        }
        for _ in 0..100 {
            if stager.rolled_back.lock().unwrap().len() == 2 && store.is_empty().await {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(store.is_empty().await);
        assert_eq!(
            *stager.rolled_back.lock().unwrap(),
            vec!["stg_unpolled_rx_offline", "stg_unpolled_rx_healthy"]
        );
        assert_eq!(
            get_onboarding_session(&db, "alice", &m2.session_id)
                .await
                .unwrap()
                .state_name(),
            "failed"
        );

        // 3. Control: receiver dropped BEFORE `tx.send` completes inside
        //    `promote_cancellation_safe` triggers send-error fallback and
        //    rolls back EXACTLY ONCE.
        let m3 = start_verifying_session(&db).await;
        let promote_entered = Arc::new(tokio::sync::Notify::new());
        let promote_release = Arc::new(tokio::sync::Notify::new());
        let blocking_stager = Arc::new(BlockingPromoteStager {
            promote_entered: Some(Arc::clone(&promote_entered)),
            promote_release: Some(Arc::clone(&promote_release)),
            committed: Mutex::new(Vec::new()),
            rolled_back: Mutex::new(Vec::new()),
        });
        let promote_task = tokio::spawn({
            let db = db.clone();
            let stager = Arc::clone(&blocking_stager) as Arc<dyn CredentialStager>;
            let store = Arc::clone(&store);
            let m3 = m3.clone();
            async move {
                promote_cancellation_safe(
                    &db,
                    stager,
                    VerifiedStagedCandidate::new(
                        "stg_rx_gone_before_send".to_owned(),
                        "2026-12-30T00:20:00Z".to_owned(),
                        None,
                    ),
                    store,
                    m3,
                    "interrupted before send",
                )
                .await
            }
        });
        promote_entered.notified().await;
        promote_task.abort();
        let _ = promote_task.await;
        promote_release.notify_one();
        for _ in 0..100 {
            if blocking_stager.rolled_back.lock().unwrap().len() == 1 && store.is_empty().await {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(store.is_empty().await);
        assert_eq!(
            *blocking_stager.rolled_back.lock().unwrap(),
            vec!["stg_rx_gone_before_send"]
        );
        assert_eq!(
            get_onboarding_session(&db, "alice", &m3.session_id)
                .await
                .unwrap()
                .state_name(),
            "failed"
        );

        // 4. Control: normal claim transfers proof synchronously from
        //    `PromotedHandoffGuard` into `InterruptedProbeGuard` without firing
        //    any fallback rollback.
        let m4 = start_verifying_session(&db).await;
        let handoff = promote_cancellation_safe(
            &db,
            Arc::clone(&stager) as Arc<dyn CredentialStager>,
            VerifiedStagedCandidate::new(
                "stg_normal_claim".to_owned(),
                "2026-12-30T00:20:00Z".to_owned(),
                None,
            ),
            Arc::clone(&store),
            m4.clone(),
            "interrupted",
        )
        .await
        .unwrap();
        let mut probe_guard = InterruptedProbeGuard::for_verifying_session(
            db.clone(),
            m4.clone(),
            Arc::clone(&stager) as Arc<dyn CredentialStager>,
            Arc::clone(&store),
        );
        probe_guard.claim_promoted_handoff(handoff);
        let ready4 = PersistedOnboardingSession::Ready {
            meta: m4,
            verified_at: "2026-12-30T00:20:01Z".to_owned(),
            account_label: Some("Claimed Key".to_owned()),
        };
        assert!(db
            .update_onboarding_session("verifying".to_owned(), ready4)
            .await
            .unwrap());
        let claimed = probe_guard
            .take_promoted_candidate()
            .expect("probe_guard must own claimed proof");
        probe_guard.disarm();
        commit_promotion_cancellation_safe(
            Arc::clone(&stager) as Arc<dyn CredentialStager>,
            claimed,
        )
        .await;
        assert!(store.is_empty().await);
        assert_eq!(*stager.committed.lock().unwrap(), vec!["stg_normal_claim"]);
        assert_eq!(
            *stager.rolled_back.lock().unwrap(),
            vec!["stg_unpolled_rx_offline", "stg_unpolled_rx_healthy"]
        );

        // 5. Dropping an unpolled receiver on a separate ordinary OS thread
        //    (outside any entered Tokio runtime) while the originating runtime
        //    stays alive MUST still spawn reconciliation via the captured
        //    runtime handle (including offline SQLite -> retry exactly once).
        let m5 = start_verifying_session(&db).await;
        db.set_onboarding_sessions_table_offline_for_test(true)
            .await
            .unwrap();
        {
            let (tx, rx) =
                tokio::sync::oneshot::channel::<Result<PromotedHandoffGuard, OrderUpError>>();
            let envelope = PromotedHandoffGuard::new(
                db.clone(),
                Arc::clone(&store),
                PendingPromotedReconciliation {
                    meta: m5.clone(),
                    interrupted_message: "dropped on ordinary os thread",
                    promoted: PromotedStagedCandidate::new("stg_unpolled_os_thread".to_owned()),
                    stager: Arc::clone(&stager) as Arc<dyn CredentialStager>,
                },
            );
            assert!(tx.send(Ok(envelope)).is_ok());
            std::thread::spawn(move || {
                assert!(
                    tokio::runtime::Handle::try_current().is_err(),
                    "test thread must not have an entered Tokio runtime"
                );
                drop(rx);
            })
            .join()
            .unwrap();
        }
        for _ in 0..100 {
            if store.len().await == 1 && store.total_tracked().await == 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(store.len().await, 1);
        db.set_onboarding_sessions_table_offline_for_test(false)
            .await
            .unwrap();
        assert_eq!(store.reconcile_all(&db).await, 1);
        assert!(store.is_empty().await);
        assert_eq!(
            *stager.rolled_back.lock().unwrap(),
            vec![
                "stg_unpolled_rx_offline",
                "stg_unpolled_rx_healthy",
                "stg_unpolled_os_thread"
            ]
        );
        assert_eq!(
            get_onboarding_session(&db, "alice", &m5.session_id)
                .await
                .unwrap()
                .state_name(),
            "failed"
        );

        // 6. Dropping `InterruptedProbeGuard` on a separate ordinary OS thread
        //    (outside any entered Tokio runtime) while the originating runtime
        //    stays alive MUST also reconcile via its captured runtime handle.
        let m6 = start_verifying_session(&db).await;
        {
            let mut probe_guard = InterruptedProbeGuard::for_verifying_session(
                db.clone(),
                m6.clone(),
                Arc::clone(&stager) as Arc<dyn CredentialStager>,
                Arc::clone(&store),
            );
            probe_guard.hold_promoted_candidate(PromotedStagedCandidate::new(
                "stg_probe_guard_os_thread".to_owned(),
            ));
            std::thread::spawn(move || {
                assert!(
                    tokio::runtime::Handle::try_current().is_err(),
                    "test thread must not have an entered Tokio runtime"
                );
                drop(probe_guard);
            })
            .join()
            .unwrap();
        }
        for _ in 0..100 {
            if stager.rolled_back.lock().unwrap().len() == 4 && store.is_empty().await {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(store.is_empty().await);
        assert_eq!(
            *stager.rolled_back.lock().unwrap(),
            vec![
                "stg_unpolled_rx_offline",
                "stg_unpolled_rx_healthy",
                "stg_unpolled_os_thread",
                "stg_probe_guard_os_thread"
            ]
        );
        assert_eq!(
            get_onboarding_session(&db, "alice", &m6.session_id)
                .await
                .unwrap()
                .state_name(),
            "failed"
        );

        cancel.cancel();
    }

    #[tokio::test]
    async fn operator_api_key_providers_report_dashboard_revocation_on_disconnect() {
        let (_dir, db, cancel) = open_test_db().await;
        let noop_runner = FakeRunner::new(vec![]);

        for (slug, expected_dashboard_needle) in [
            ("openrouter", "OpenRouter Keys dashboard"),
            ("gemini", "Google AI Studio"),
            ("claude", "Anthropic Console"),
        ] {
            let pid = ProviderInstanceId::parse(slug).unwrap();
            let outcome = disconnect_provider(
                &db,
                &noop_runner,
                ProviderHostMode::LocalBuilder,
                &pid,
                DisconnectProviderRequest {
                    uses: vec![],
                    force: false,
                },
            )
            .await
            .unwrap();
            assert!(!outcome.effect.local_credentials_removed);
            assert!(outcome.effect.isolated_cook_unchanged);
            assert!(!outcome.effect.disables_future_jobs);
            match &outcome.effect.upstream_revocation {
                UpstreamRevocationMode::ProviderDashboardRequired(rev) => {
                    assert!(
                        rev.dashboard_hint.contains(expected_dashboard_needle),
                        "expected {slug} dashboard_hint to mention {expected_dashboard_needle}, got: {}",
                        rev.dashboard_hint
                    );
                }
                other => {
                    panic!("expected ProviderDashboardRequired for operator {slug}, got {other:?}")
                }
            }
            assert!(
                outcome
                    .effect
                    .disclosure
                    .contains(expected_dashboard_needle),
                "expected {slug} disclosure to include dashboard hint: {}",
                outcome.effect.disclosure
            );
            assert!(
                outcome
                    .effect
                    .disclosure
                    .contains("local operator credentials or key files on disk are not deleted"),
                "expected {slug} disclosure to note local key files remain on disk: {}",
                outcome.effect.disclosure
            );
        }

        // Control: operator Codex uses a local device-code OAuth session (no static API key).
        let codex = ProviderInstanceId::parse("codex").unwrap();
        let codex_outcome = disconnect_provider(
            &db,
            &noop_runner,
            ProviderHostMode::LocalBuilder,
            &codex,
            DisconnectProviderRequest {
                uses: vec![],
                force: false,
            },
        )
        .await
        .unwrap();
        assert_eq!(
            codex_outcome.effect.upstream_revocation,
            UpstreamRevocationMode::LocalSessionOnly
        );

        // Isolated cook disconnect guidance must match actual host-helper capabilities:
        // `order-up-cook-login` installs/replaces only (never deletes), Antigravity uses
        // native Google sign-in rather than an API key, and Codex uses launcher `logout`.
        for (cook_id, expected_local_needle, expected_upstream_needle, forbid_api_key) in [
            (
                "kitchen-maple",
                "configured credentialFile under /var/lib/order-up-cook/home",
                "Maple dashboard",
                false,
            ),
            (
                "kitchen-openrouter",
                "configured credentialFile under /var/lib/order-up-cook/home",
                "OpenRouter Keys dashboard",
                false,
            ),
            (
                "kitchen-claude",
                "configured credentialFile under /var/lib/order-up-cook/home (default: claude-setup-token)",
                "Anthropic Console",
                true,
            ),
            (
                "kitchen-gemini",
                "configured credentialFile under /var/lib/order-up-cook/home",
                "Google AI Studio",
                false,
            ),
            (
                "kitchen-antigravity",
                "only this provider's Antigravity Google sign-in state under /var/lib/order-up-cook/home (without deleting shared cook directories)",
                "Google Account security settings",
                true,
            ),
            (
                "kitchen-custom",
                "configured credentialFile or provider-specific sign-in state under /var/lib/order-up-cook/home (without deleting shared cook directories)",
                "provider dashboard",
                false,
            ),
        ] {
            let pid = ProviderInstanceId::parse(cook_id).unwrap();
            let outcome = disconnect_provider(
                &db,
                &noop_runner,
                ProviderHostMode::LocalBuilder,
                &pid,
                DisconnectProviderRequest {
                    uses: vec![],
                    force: false,
                },
            )
            .await
            .unwrap();
            assert!(!outcome.effect.local_credentials_removed);
            assert!(!outcome.effect.isolated_cook_unchanged);
            assert!(outcome.effect.disables_future_jobs);
            match &outcome.effect.upstream_revocation {
                UpstreamRevocationMode::ProviderDashboardRequired(rev) => {
                    assert!(
                        rev.dashboard_hint.contains(expected_local_needle),
                        "{cook_id} dashboard_hint missing local action {expected_local_needle}: {}",
                        rev.dashboard_hint
                    );
                    assert!(
                        rev.dashboard_hint.contains(expected_upstream_needle),
                        "{cook_id} dashboard_hint missing upstream action {expected_upstream_needle}: {}",
                        rev.dashboard_hint
                    );
                    assert!(
                        !rev.dashboard_hint.contains("host login helper")
                            && !rev.dashboard_hint.contains("order-up-cook-login"),
                        "{cook_id} must not claim removal via order-up-cook-login: {}",
                        rev.dashboard_hint
                    );
                    if forbid_api_key {
                        assert!(
                            !rev.dashboard_hint.to_ascii_lowercase().contains("api key"),
                            "{cook_id} must not describe its credential as an API key: {}",
                            rev.dashboard_hint
                        );
                    }
                }
                other => panic!("expected ProviderDashboardRequired for {cook_id}, got {other:?}"),
            }
        }

        let kitchen_codex = ProviderInstanceId::parse("kitchen-codex").unwrap();
        let kitchen_codex_outcome = disconnect_provider(
            &db,
            &noop_runner,
            ProviderHostMode::LocalBuilder,
            &kitchen_codex,
            DisconnectProviderRequest {
                uses: vec![],
                force: false,
            },
        )
        .await
        .unwrap();
        assert_eq!(
            kitchen_codex_outcome.effect.upstream_revocation,
            UpstreamRevocationMode::LocalSessionOnly
        );
        assert!(
            kitchen_codex_outcome
                .effect
                .disclosure
                .contains("isolated codex launcher `logout` command"),
            "unexpected kitchen-codex disclosure: {}",
            kitchen_codex_outcome.effect.disclosure
        );
        assert!(noop_runner.calls().is_empty());

        cancel.cancel();
    }

    #[tokio::test]
    async fn operator_openrouter_and_gemini_reconnect_after_disconnect_and_invalidate_old_usage() {
        use order_up_core::provider_onboarding::{
            AccountUsageReport, BillingEvidence, BillingScope, UsageBalance, UsageTone,
        };

        let (_dir, db, cancel) = open_test_db().await;
        let noop_runner = FakeRunner::new(vec![]);
        let openrouter = ProviderInstanceId::parse("openrouter").unwrap();
        let gemini = ProviderInstanceId::parse("gemini").unwrap();

        // 1. Disconnect operator OpenRouter -> persists AuthState::Missing and suppresses usage.
        let disc_or = disconnect_provider(
            &db,
            &noop_runner,
            ProviderHostMode::LocalBuilder,
            &openrouter,
            DisconnectProviderRequest {
                uses: vec![],
                force: false,
            },
        )
        .await
        .unwrap();
        assert_eq!(disc_or.auth, AuthState::Missing);
        let disconnected_ts = OffsetDateTime::parse(&disc_or.disconnected_at, &Rfc3339).unwrap();
        let before_disconnect_iso =
            format_utc_seconds(disconnected_ts - time::Duration::seconds(30));
        let after_disconnect_iso = format_utc_seconds(disconnected_ts + time::Duration::seconds(5));

        // Model override must be refused on operator reconnection (zero coding inference).
        let model_err = reconnect_operator_provider_from_paseo(
            &db,
            &openrouter,
            Some("openai/gpt-5"),
            true,
            &[],
            &[],
            false,
            None,
        )
        .await
        .unwrap_err();
        assert!(matches!(model_err, OrderUpError::InvalidInput(_)));

        let make_or_obs =
            |account_id: &str, label: &str, ts_iso: &str, remaining: f64| PaseoUsageObservation {
                report_id: format!("openrouter-key:{account_id}"),
                source_id: "openrouter-key".to_owned(),
                source_label: "OpenRouter".to_owned(),
                provider_hint: Some("openrouter".to_owned()),
                fetched_at: Some(ts_iso.to_owned()),
                cached_fetched_at: None,
                reading_timestamp_invalid: false,
                state: UsageState::Fresh(Box::new(AccountUsageReport {
                    report_id: format!("openrouter-key:{account_id}"),
                    source_id: "openrouter-key".to_owned(),
                    source_label: "OpenRouter".to_owned(),
                    provider: Some("openrouter".to_owned()),
                    account_label: Some(label.to_owned()),
                    plan_label: None,
                    billing_scope: BillingScope::ApiKeyLimit,
                    billing_evidence: BillingEvidence::VerifiedProviderIdentity {
                        provider_account_id: account_id.to_owned(),
                    },
                    observed_at: Some(ts_iso.to_owned()),
                    fetched_at: Some(ts_iso.to_owned()),
                    successful_at: Some(ts_iso.to_owned()),
                    windows: vec![],
                    balances: vec![UsageBalance {
                        id: "credits".to_owned(),
                        label: "Remaining".to_owned(),
                        unit: "usd".to_owned(),
                        used: Some(100.0 - remaining),
                        remaining: Some(remaining),
                        limit: Some(100.0),
                        resets_at: None,
                        tone: UsageTone::Ok,
                    }],
                    details: vec![],
                    is_stale: false,
                })),
            };

        // Pre-disconnect, exact same-second, and fractional same-second OpenRouter
        // readings (e.g. `12:00:00.200Z` / `12:00:00.900Z` during disconnect second
        // `12:00:00Z`) must all be rejected while preserving AuthState::Missing and
        // the exact persisted connection revision.
        let disconnected_row = db
            .read_handle()
            .get_provider_connection(openrouter.clone())
            .await
            .unwrap()
            .unwrap();
        let disconnected_revision = disconnected_row.revision;
        let same_second_iso = disc_or.disconnected_at.clone();
        let same_second_early_frac = same_second_iso.replace('Z', ".200Z");
        let same_second_late_frac = same_second_iso.replace('Z', ".900Z");

        let pre_disconnect_obs = make_or_obs("acct_old", "Old Key", &before_disconnect_iso, 99.0);
        for stale_ts in [
            before_disconnect_iso.as_str(),
            same_second_iso.as_str(),
            same_second_early_frac.as_str(),
            same_second_late_frac.as_str(),
        ] {
            let stale_obs = make_or_obs("acct_old", "Old Key", stale_ts, 99.0);
            let stale_err = reconnect_operator_provider_from_paseo(
                &db,
                &openrouter,
                None,
                true,
                &[],
                std::slice::from_ref(&stale_obs),
                false,
                None,
            )
            .await
            .unwrap_err();
            assert!(
                matches!(stale_err, OrderUpError::Conflict(_)),
                "expected Conflict for stale/same-second reading at {stale_ts}, got {stale_err:?}"
            );
            let still_disconnected = db
                .read_handle()
                .get_provider_connection(openrouter.clone())
                .await
                .unwrap()
                .unwrap();
            assert_eq!(still_disconnected.auth, AuthState::Missing);
            assert_eq!(
                still_disconnected.revision, disconnected_revision,
                "rejected reconnect at {stale_ts} must not bump revision"
            );
        }

        // Malformed raw timestamps (non-string, blank, whitespace-padded observedAt,
        // non-string successfulAt, or non-T/t date-time separator `X`) paired with a
        // post-disconnect outer `fetchedAt` MUST fail closed during reconnect and
        // preserve AuthState::Missing + revision.
        let bad_sep_after_iso = after_disconnect_iso.replacen('T', "X", 1);
        for (label, raw_entry) in [
            (
                "non-string observedAt",
                serde_json::json!([{
                    "id": "openrouter-key:bad-int",
                    "sourceId": "openrouter-key",
                    "sourceLabel": "OpenRouter",
                    "fetchedAt": after_disconnect_iso,
                    "report": { "status": "available", "observedAt": 1735560005 }
                }]),
            ),
            (
                "blank observedAt",
                serde_json::json!([{
                    "id": "openrouter-key:blank",
                    "sourceId": "openrouter-key",
                    "sourceLabel": "OpenRouter",
                    "fetchedAt": after_disconnect_iso,
                    "report": { "status": "available", "observedAt": "   " }
                }]),
            ),
            (
                "whitespace-padded observedAt",
                serde_json::json!([{
                    "id": "openrouter-key:padded",
                    "sourceId": "openrouter-key",
                    "sourceLabel": "OpenRouter",
                    "fetchedAt": after_disconnect_iso,
                    "report": { "status": "available", "observedAt": format!(" {after_disconnect_iso} ") }
                }]),
            ),
            (
                "non-string successfulAt",
                serde_json::json!([{
                    "id": "openrouter-key:bad-succ",
                    "sourceId": "openrouter-key",
                    "sourceLabel": "OpenRouter",
                    "fetchedAt": after_disconnect_iso,
                    "successfulAt": { "ts": after_disconnect_iso },
                    "report": { "status": "available", "observedAt": after_disconnect_iso }
                }]),
            ),
            (
                "non-T/t separator X in observedAt",
                serde_json::json!([{
                    "id": "openrouter-key:bad-sep-obs",
                    "sourceId": "openrouter-key",
                    "sourceLabel": "OpenRouter",
                    "fetchedAt": after_disconnect_iso,
                    "report": { "status": "available", "observedAt": bad_sep_after_iso }
                }]),
            ),
            (
                "non-T/t separator X in fetchedAt",
                serde_json::json!([{
                    "id": "openrouter-key:bad-sep-fetched",
                    "sourceId": "openrouter-key",
                    "sourceLabel": "OpenRouter",
                    "fetchedAt": bad_sep_after_iso,
                    "report": { "status": "available", "observedAt": null }
                }]),
            ),
            (
                "refreshDeferred missing retryAt",
                serde_json::json!([{
                    "id": "openrouter-key:deferred-empty",
                    "sourceId": "openrouter-key",
                    "sourceLabel": "OpenRouter",
                    "fetchedAt": after_disconnect_iso,
                    "refreshDeferred": {},
                    "report": { "status": "available", "observedAt": after_disconnect_iso }
                }]),
            ),
            (
                "refreshDeferred blank retryAt",
                serde_json::json!([{
                    "id": "openrouter-key:deferred-blank",
                    "sourceId": "openrouter-key",
                    "sourceLabel": "OpenRouter",
                    "fetchedAt": after_disconnect_iso,
                    "refreshDeferred": { "retryAt": "   " },
                    "report": { "status": "available", "observedAt": after_disconnect_iso }
                }]),
            ),
            (
                "refreshDeferred non-string retryAt",
                serde_json::json!([{
                    "id": "openrouter-key:deferred-num",
                    "sourceId": "openrouter-key",
                    "sourceLabel": "OpenRouter",
                    "fetchedAt": after_disconnect_iso,
                    "refreshDeferred": { "retryAt": 1735560005 },
                    "report": { "status": "available", "observedAt": after_disconnect_iso }
                }]),
            ),
        ] {
            let parsed_bad = order_up_adapters::paseo_usage::parse_paseo_usage_json(raw_entry);
            assert_eq!(parsed_bad.len(), 1);
            assert!(
                parsed_bad[0].reading_timestamp_invalid,
                "expected reading_timestamp_invalid for {label}"
            );
            let bad_err = reconnect_operator_provider_from_paseo(
                &db,
                &openrouter,
                None,
                true,
                &[],
                &parsed_bad,
                false,
                None,
            )
            .await
            .unwrap_err();
            assert!(
                matches!(bad_err, OrderUpError::Conflict(_)),
                "malformed timestamp ({label}) must be rejected by reconnect: {bad_err:?}"
            );
            let still_missing = db
                .read_handle()
                .get_provider_connection(openrouter.clone())
                .await
                .unwrap()
                .unwrap();
            assert_eq!(still_missing.auth, AuthState::Missing);
            assert_eq!(still_missing.revision, disconnected_revision);
        }

        // Defense in depth: even a directly constructed observation carrying a non-T/t
        // separator (`X`) must be rejected by `parse_strictly_after` during reconnect.
        let direct_bad_sep = make_or_obs("acct_bad_sep", "Bad Sep", &bad_sep_after_iso, 99.0);
        let direct_bad_err = reconnect_operator_provider_from_paseo(
            &db,
            &openrouter,
            None,
            true,
            &[],
            std::slice::from_ref(&direct_bad_sep),
            false,
            None,
        )
        .await
        .unwrap_err();
        assert!(matches!(direct_bad_err, OrderUpError::Conflict(_)));
        let still_missing_direct = db
            .read_handle()
            .get_provider_connection(openrouter.clone())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(still_missing_direct.auth, AuthState::Missing);
        assert_eq!(still_missing_direct.revision, disconnected_revision);

        // Legitimately absent/null `observedAt` with a valid post-disconnect `fetchedAt`
        // IS accepted cleanly when no malformed timestamp field is present.
        let legit_missing_observed =
            order_up_adapters::paseo_usage::parse_paseo_usage_json(serde_json::json!([{
                "id": "openrouter-key:acct_new",
                "sourceId": "openrouter-key",
                "sourceLabel": "OpenRouter",
                "fetchedAt": after_disconnect_iso,
                "report": { "status": "available", "observedAt": null }
            }]));
        assert_eq!(legit_missing_observed.len(), 1);
        assert!(!legit_missing_observed[0].reading_timestamp_invalid);

        // Restoring the local OpenRouter key yields a fresh reading strictly later
        // than the disconnect second; explicit reconnection transitions auth to
        // Connected, bumps revision, and invalidates old account usage.
        reconnect_operator_provider_from_paseo(
            &db,
            &openrouter,
            None,
            true,
            &[],
            &legit_missing_observed,
            false,
            None,
        )
        .await
        .unwrap();

        let reconnected_or = db
            .read_handle()
            .get_provider_connection(openrouter.clone())
            .await
            .unwrap()
            .unwrap();
        assert!(
            reconnected_or.revision > disconnected_revision,
            "successful reconnect must advance revision"
        );
        assert!(matches!(
            reconnected_or.auth,
            AuthState::Connected {
                account_label: None,
                auth_method: Some(ref m),
            } if m == "api_key"
        ));
        assert!(matches!(
            reconnected_or.usage,
            UsageState::Unavailable { ref reason } if reason.starts_with("Account changed")
        ));

        // Pre-reconnect Account A usage must stay suppressed in BOTH per-provider and
        // aggregate views, while a strictly post-reconnect Account B reading surfaces in both.
        let policy = AgentPolicy::default();
        let prefs = AgentPreferences::default();
        let stored_all = db.read_handle().list_provider_connections().await.unwrap();
        let conns_with_old = build_provider_connections(
            ProviderHostMode::LocalBuilder,
            &policy,
            &prefs,
            &[],
            true,
            std::slice::from_ref(&pre_disconnect_obs),
            false,
            &stored_all,
            &after_disconnect_iso,
        );
        let or_snap_old = conns_with_old
            .iter()
            .find(|c| c.provider_id == openrouter)
            .unwrap();
        assert!(matches!(or_snap_old.auth, AuthState::Connected { .. }));
        assert!(matches!(or_snap_old.usage, UsageState::Unavailable { .. }));
        assert!(
            deduplicate_usage_reports(
                std::slice::from_ref(&pre_disconnect_obs),
                &stored_all,
                false,
            )
            .is_empty(),
            "old account usage must stay suppressed after operator reconnection"
        );

        let reconnected_ts = OffsetDateTime::parse(&reconnected_or.updated_at, &Rfc3339).unwrap();
        let strictly_after_iso = format_utc_seconds(reconnected_ts + time::Duration::seconds(5));
        let fresh_after_obs = make_or_obs("acct_new", "New Key", &strictly_after_iso, 42.0);
        let conns_with_new = build_provider_connections(
            ProviderHostMode::LocalBuilder,
            &policy,
            &prefs,
            &[],
            true,
            std::slice::from_ref(&fresh_after_obs),
            false,
            &stored_all,
            &strictly_after_iso,
        );
        let or_snap_new = conns_with_new
            .iter()
            .find(|c| c.provider_id == openrouter)
            .unwrap();
        assert!(matches!(or_snap_new.usage, UsageState::Fresh(_)));
        let dedup_new =
            deduplicate_usage_reports(std::slice::from_ref(&fresh_after_obs), &stored_all, false);
        assert_eq!(dedup_new.len(), 1);
        assert_eq!(dedup_new[0].balances[0].remaining, Some(42.0));

        // Valid lowercase `t` at byte 10 MUST also succeed through disconnect -> reconnect
        // (contrasting with the rejected `X` separator above).
        disconnect_provider(
            &db,
            &noop_runner,
            ProviderHostMode::LocalBuilder,
            &openrouter,
            DisconnectProviderRequest {
                uses: vec![],
                force: false,
            },
        )
        .await
        .unwrap();
        let or_disc2 = db
            .read_handle()
            .get_provider_connection(openrouter.clone())
            .await
            .unwrap()
            .unwrap();
        let or_disc2_ts = OffsetDateTime::parse(&or_disc2.updated_at, &Rfc3339).unwrap();
        let lower_t_after_iso =
            format_utc_seconds(or_disc2_ts + time::Duration::seconds(5)).replacen('T', "t", 1);
        let parsed_lower_t =
            order_up_adapters::paseo_usage::parse_paseo_usage_json(serde_json::json!([{
                "id": "openrouter-key:acct_lower_t",
                "sourceId": "openrouter-key",
                "sourceLabel": "OpenRouter",
                "fetchedAt": lower_t_after_iso,
                "report": { "status": "available", "observedAt": lower_t_after_iso }
            }]));
        assert_eq!(parsed_lower_t.len(), 1);
        assert!(!parsed_lower_t[0].reading_timestamp_invalid);
        reconnect_operator_provider_from_paseo(
            &db,
            &openrouter,
            None,
            true,
            &[],
            &parsed_lower_t,
            false,
            None,
        )
        .await
        .unwrap();
        let reconnected_lower_t = db
            .read_handle()
            .get_provider_connection(openrouter.clone())
            .await
            .unwrap()
            .unwrap();
        assert!(reconnected_lower_t.revision > or_disc2.revision);
        assert!(matches!(
            reconnected_lower_t.auth,
            AuthState::Connected { .. }
        ));

        // 2. Disconnect operator Gemini -> unavailable Paseo refuses reconnect; once local
        //    credential is restored and Paseo reports Gemini available, verify reconnects it.
        disconnect_provider(
            &db,
            &noop_runner,
            ProviderHostMode::LocalBuilder,
            &gemini,
            DisconnectProviderRequest {
                uses: vec![],
                force: false,
            },
        )
        .await
        .unwrap();
        let unavailable_gemini = ProviderInfo {
            provider: "gemini".to_owned(),
            available: false,
            extra: serde_json::Map::from_iter([
                (
                    "label".to_owned(),
                    serde_json::Value::String("Gemini".to_owned()),
                ),
                (
                    "error".to_owned(),
                    serde_json::Value::String("GEMINI_API_KEY not configured".to_owned()),
                ),
            ]),
        };
        let gemini_disc_rev = db
            .read_handle()
            .get_provider_connection(gemini.clone())
            .await
            .unwrap()
            .unwrap()
            .revision;
        let offline_err = reconnect_operator_provider_from_paseo(
            &db,
            &gemini,
            None,
            true,
            std::slice::from_ref(&unavailable_gemini),
            &[],
            false,
            None,
        )
        .await
        .unwrap_err();
        assert!(matches!(offline_err, OrderUpError::Conflict(_)));
        let gemini_still_missing = db
            .read_handle()
            .get_provider_connection(gemini.clone())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(gemini_still_missing.auth, AuthState::Missing);
        assert_eq!(gemini_still_missing.revision, gemini_disc_rev);

        let available_gemini = ProviderInfo {
            provider: "gemini".to_owned(),
            available: true,
            extra: serde_json::Map::from_iter([(
                "label".to_owned(),
                serde_json::Value::String("Gemini".to_owned()),
            )]),
        };

        // Conflicting availability entries for the same provider (e.g. one unavailable
        // and one available in either order, malformed enabled/status, or contradictory
        // available=true with status=unavailable/error) MUST fail closed BEFORE evaluating
        // usage fallback — even when a strictly post-disconnect fresh usage observation
        // IS present.
        let gemini_disc_row = db
            .read_handle()
            .get_provider_connection(gemini.clone())
            .await
            .unwrap()
            .unwrap();
        let gemini_disc_ts = OffsetDateTime::parse(&gemini_disc_row.updated_at, &Rfc3339).unwrap();
        let gemini_after_iso = format_utc_seconds(gemini_disc_ts + time::Duration::seconds(10));
        let fresh_gemini_usage = PaseoUsageObservation {
            report_id: "gemini-usage:acct_fresh".to_owned(),
            source_id: "gemini-usage".to_owned(),
            source_label: "Gemini".to_owned(),
            provider_hint: Some("gemini".to_owned()),
            fetched_at: Some(gemini_after_iso.clone()),
            cached_fetched_at: None,
            reading_timestamp_invalid: false,
            state: UsageState::Fresh(Box::new(AccountUsageReport {
                report_id: "gemini-usage:acct_fresh".to_owned(),
                source_id: "gemini-usage".to_owned(),
                source_label: "Gemini".to_owned(),
                provider: Some("gemini".to_owned()),
                account_label: Some("Gemini Acct".to_owned()),
                plan_label: None,
                billing_scope: BillingScope::ApiKeyLimit,
                billing_evidence: BillingEvidence::VerifiedProviderIdentity {
                    provider_account_id: "gemini_acct_fresh".to_owned(),
                },
                observed_at: Some(gemini_after_iso.clone()),
                fetched_at: Some(gemini_after_iso.clone()),
                successful_at: Some(gemini_after_iso),
                windows: vec![],
                balances: vec![UsageBalance {
                    id: "credits".to_owned(),
                    label: "Remaining".to_owned(),
                    unit: "usd".to_owned(),
                    used: Some(1.0),
                    remaining: Some(99.0),
                    limit: Some(100.0),
                    resets_at: None,
                    tone: UsageTone::Ok,
                }],
                details: vec![],
                is_stale: false,
            })),
        };
        let conflicting_enabled_gemini = ProviderInfo {
            provider: "gemini".to_owned(),
            available: true,
            extra: serde_json::Map::from_iter([(
                "enabled".to_owned(),
                serde_json::Value::String("false".to_owned()),
            )]),
        };
        let conflicting_inverse_gemini = ProviderInfo {
            provider: "gemini".to_owned(),
            available: true,
            extra: serde_json::Map::from_iter([(
                "status".to_owned(),
                serde_json::Value::String("unavailable".to_owned()),
            )]),
        };
        for conflicting_slice in [
            vec![unavailable_gemini.clone(), available_gemini.clone()],
            vec![available_gemini.clone(), unavailable_gemini.clone()],
            vec![conflicting_enabled_gemini],
            vec![conflicting_inverse_gemini],
        ] {
            let conflict_err = reconnect_operator_provider_from_paseo(
                &db,
                &gemini,
                None,
                true,
                &conflicting_slice,
                std::slice::from_ref(&fresh_gemini_usage),
                false,
                None,
            )
            .await
            .unwrap_err();
            assert!(matches!(conflict_err, OrderUpError::Conflict(_)));
            let gemini_unchanged = db
                .read_handle()
                .get_provider_connection(gemini.clone())
                .await
                .unwrap()
                .unwrap();
            assert_eq!(gemini_unchanged.auth, AuthState::Missing);
            assert_eq!(gemini_unchanged.revision, gemini_disc_rev);
        }

        // Duplicate JSON keys or contradictory `available` vs `status` in EITHER direction
        // from raw `paseo provider ls --json` are rejected strictly at the adapter boundary.
        for raw_bad_providers in [
            r#"[{"provider":"gemini","available":false,"available":true}]"#,
            r#"[{"provider":"gemini","status":"unavailable","status":"available","enabled":"Enabled"}]"#,
            r#"[{"provider":"gemini","available":false,"status":"available","enabled":"Enabled"}]"#,
            r#"[{"provider":"gemini","available":true,"status":"unavailable","enabled":"Enabled"}]"#,
            r#"[{"provider":"gemini","available":true,"status":"error","enabled":"Enabled"}]"#,
        ] {
            let bad_paseo = order_up_adapters::paseo::PaseoCliClient::new(
                std::sync::Arc::new(FakeRunner::new(vec![Ok(CommandOutput {
                    status_code: Some(0),
                    stdout: raw_bad_providers.as_bytes().to_vec(),
                    stderr: Vec::new(),
                })])),
                order_up_adapters::paseo::PaseoConfig::new("/tmp/paseo"),
            );
            let decode_err = order_up_adapters::paseo::Paseo::providers(&bad_paseo)
                .await
                .unwrap_err();
            assert!(
                matches!(
                    decode_err,
                    order_up_adapters::AdapterError::Malformed { .. }
                ),
                "expected strict Malformed error for {raw_bad_providers}, got {decode_err:?}"
            );
        }

        reconnect_operator_provider_from_paseo(
            &db,
            &gemini,
            None,
            true,
            std::slice::from_ref(&available_gemini),
            &[],
            false,
            None,
        )
        .await
        .unwrap();
        let reconnected_gemini = db
            .read_handle()
            .get_provider_connection(gemini.clone())
            .await
            .unwrap()
            .unwrap();
        assert!(reconnected_gemini.revision > gemini_disc_rev);
        assert!(matches!(
            reconnected_gemini.auth,
            AuthState::Connected {
                account_label: None,
                auth_method: Some(ref m),
            } if m == "api_key"
        ));
        assert!(
            matches!(
                reconnected_gemini.usage,
                UsageState::Unavailable { ref reason } if reason.starts_with("Account changed")
            ),
            "Gemini live-availability reconnect must persist account-change usage marker: {:?}",
            reconnected_gemini.usage
        );

        // Old pre-disconnect Gemini balance MUST be suppressed in BOTH per-provider
        // and aggregate views after live-availability reconnection, while a strictly
        // post-reconnect Gemini balance surfaces in both.
        let gemini_reconnected_ts =
            OffsetDateTime::parse(&reconnected_gemini.updated_at, &Rfc3339).unwrap();
        let gemini_after_iso =
            format_utc_seconds(gemini_reconnected_ts + time::Duration::seconds(5));
        let make_gemini_obs = |account_id: &str, ts_iso: &str, remaining: f64| {
            order_up_adapters::paseo_usage::parse_paseo_usage_json(serde_json::json!([{
                "id": format!("gemini:{account_id}"),
                "sourceId": "gemini",
                "sourceLabel": "Gemini",
                "fetchedAt": ts_iso,
                "report": {
                    "status": "available",
                    "observedAt": ts_iso,
                    "balances": [{
                        "id": "credits",
                        "label": "Remaining",
                        "unit": "usd",
                        "remaining": remaining,
                        "limit": 100.0
                    }]
                }
            }]))
        };
        let old_gemini_obs = make_gemini_obs("acct_old", &before_disconnect_iso, 88.0);
        let stored_with_gemini = db.read_handle().list_provider_connections().await.unwrap();
        let gemini_conns_old = build_provider_connections(
            ProviderHostMode::LocalBuilder,
            &policy,
            &prefs,
            std::slice::from_ref(&available_gemini),
            true,
            &old_gemini_obs,
            false,
            &stored_with_gemini,
            &gemini_after_iso,
        );
        let gemini_snap_old = gemini_conns_old
            .iter()
            .find(|c| c.provider_id == gemini)
            .unwrap();
        assert!(matches!(gemini_snap_old.auth, AuthState::Connected { .. }));
        assert!(matches!(
            gemini_snap_old.usage,
            UsageState::Unavailable { ref reason } if reason.starts_with("Account changed")
        ));
        assert!(
            deduplicate_usage_reports(&old_gemini_obs, &stored_with_gemini, false).is_empty(),
            "old Gemini balance must stay suppressed in aggregate view after reconnect"
        );

        let new_gemini_obs = make_gemini_obs("acct_new", &gemini_after_iso, 64.0);
        let gemini_conns_new = build_provider_connections(
            ProviderHostMode::LocalBuilder,
            &policy,
            &prefs,
            std::slice::from_ref(&available_gemini),
            true,
            &new_gemini_obs,
            false,
            &stored_with_gemini,
            &gemini_after_iso,
        );
        let gemini_snap_new = gemini_conns_new
            .iter()
            .find(|c| c.provider_id == gemini)
            .unwrap();
        assert!(matches!(gemini_snap_new.usage, UsageState::Fresh(_)));
        let gemini_dedup_new =
            deduplicate_usage_reports(&new_gemini_obs, &stored_with_gemini, false);
        assert_eq!(gemini_dedup_new.len(), 1);
        assert_eq!(gemini_dedup_new[0].balances[0].remaining, Some(64.0));

        cancel.cancel();
    }

    #[tokio::test]
    async fn expired_saved_credential_retry_is_rejected_by_get_and_retry_submit_after_deadline() {
        let (_dir, db, cancel) = open_test_db().await;
        let provider_id = ProviderInstanceId::parse("kitchen-maple").unwrap();
        let now_unix = db.now().unix_timestamp();

        // Persist a `CredentialSavedFailedVerify` session whose deadline has already elapsed.
        let retry_sess: PersistedOnboardingSession = OnboardingSession::<Starting>::new(
            "onb_expired_retry_ctrl".to_owned(),
            "alice".to_owned(),
            provider_id.clone(),
            vec![ConnectionUse::AutonomousCoding],
            AuthMechanismKind::ApiKey,
            now_unix - 600,
            now_unix - 1,
        )
        .unwrap()
        .present_challenge(now_unix - 600)
        .begin_verification("alice", now_unix - 590)
        .unwrap()
        .mark_verification_failed(
            VerificationFailure {
                failed_at: format_utc_seconds(db.now() - time::Duration::seconds(580)),
                credential_saved: true,
                category: VerificationFailureCategory::ProxyOutage,
                message: "proxy unreachable".to_owned(),
            },
            Some(1),
            now_unix - 580,
        )
        .into();
        assert_eq!(
            db.create_onboarding_session(retry_sess, now_unix - 600)
                .await
                .unwrap(),
            order_up_db::provider_onboarding::CreateOnboardingSessionOutcome::Created
        );

        // 1. Operator GET must project `Expired` once past the deadline (never restoring Retry).
        let fetched = get_onboarding_session(&db, "alice", "onb_expired_retry_ctrl")
            .await
            .unwrap();
        assert!(
            matches!(fetched, PersistedOnboardingSession::Expired { .. }),
            "GET must project Expired after deadline, got {fetched:?}"
        );

        // 2. Retrying verification after the deadline must fail with Conflict ("expired")
        //    and invoke zero probes.
        let runner = FakeRunner::new(vec![]);
        let policy = AgentPolicy::default();
        let retry_err = submit_onboarding_session(
            &db,
            &runner,
            Arc::new(NoopCredentialStager),
            ProviderHostMode::LocalBuilder,
            &policy,
            "alice",
            "onb_expired_retry_ctrl",
            SubmitOnboardingRequest {
                api_key: None,
                account_label: None,
                verify_coding: false,
                retry_verification: true,
                stage_replacement: false,
                model: None,
            },
        )
        .await
        .unwrap_err();
        assert!(
            matches!(retry_err, OrderUpError::Conflict(ref m) if m.to_ascii_lowercase().contains("expired")),
            "expected expired Conflict on past-deadline retry, got {retry_err:?}"
        );
        assert!(runner.calls().is_empty());

        cancel.cancel();
    }
}
