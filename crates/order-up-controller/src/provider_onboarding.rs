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

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use order_up_adapters::command::{CommandRunner, CommandSpec};
use order_up_adapters::paseo::ProviderInfo;
use order_up_adapters::paseo_usage::PaseoUsageObservation;
use order_up_core::format_utc_seconds;
use order_up_core::provider_onboarding::{
    derive_next_action, validate_ascii_api_key, AccountUsageReport, AuthMechanismKind, AuthState,
    ConnectionUse, CredentialOwner, EnrollmentState, InstallState, OnboardingSession,
    OnboardingTransitionError, PersistedOnboardingSession, ProviderConnectionSnapshot,
    ProviderHostMode, ProviderInstanceId, Starting, UsageState, VerificationFailure,
    VerificationFailureCategory, VerificationState, DEFAULT_ONBOARDING_TTL_SECS,
};
use order_up_core::OrderUpError;
use order_up_db::{
    CreateOnboardingSessionOutcome, OnboardingSessionLookup, OrderUpWriteDb,
    StoredProviderConnection,
};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::config::{AgentPolicy, AgentPreferences, AgentRole};

const PROBE_PROMPT: &str = "Reply with exactly the word OK and nothing else.";
const SANDBOX_PROBE_DIR: &str = "/tmp";
const PROBE_TIMEOUT: Duration = Duration::from_secs(180);

/// Request body for `POST /api/v1/providers/{id}/verify`.
#[derive(Debug, Clone, Default, Deserialize)]
pub struct VerifyProviderRequest {
    #[serde(default)]
    pub model: Option<String>,
}

/// Request body for `POST /api/v1/providers/onboarding/start`.
#[derive(Debug, Clone, Deserialize)]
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
    pub connections: Vec<ProviderConnectionSnapshot>,
    pub usage_reports: Vec<AccountUsageReport>,
}

/// Deduplicates host usage reports only when verified provider identity proves
/// two reports refer to the same billing account.
pub(crate) fn deduplicate_usage_reports(
    observations: &[PaseoUsageObservation],
    stale: bool,
) -> Vec<AccountUsageReport> {
    let mut reports: Vec<AccountUsageReport> = Vec::new();
    for obs in observations {
        let report_opt = match &obs.state {
            UsageState::Fresh(r) => Some((**r).clone()),
            UsageState::Stale { report, .. } => Some((**report).clone()),
            UsageState::RateLimited {
                cached: Some(report),
                ..
            } => Some((**report).clone()),
            _ => None,
        };
        let Some(mut report) = report_opt else {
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
    stored_usage: Option<&UsageState>,
) -> UsageState {
    let base = provider_id.base_slug().as_str();
    let canonical = provider_id.canonical_id();

    // First prefer an exact canonical provider match (e.g. a dedicated cook or
    // hosted work-account meter), then match operator interactive meters only
    // for operator-owned connections so an interactive subscription never masks
    // an isolated cook API key's separate billing relationship.
    let matched = observations
        .iter()
        .find(|obs| obs.provider_hint.as_deref() == Some(canonical.as_str()))
        .or_else(|| {
            if provider_id.credential_owner() == CredentialOwner::Operator {
                observations
                    .iter()
                    .find(|obs| obs.provider_hint.as_deref() == Some(base))
            } else {
                None
            }
        });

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
        CredentialOwner::Operator => match base {
            "maple" | "openrouter" | "codex" | "antigravity" | "claude" | "copilot" | "grok" => {
                UsageState::NeedsAuthorization {
                    reason: "Sign in to connect usage reporting for this provider.".to_owned(),
                }
            }
            _ => UsageState::Unsupported { reason: None },
        },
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
    if let Some(AuthState::AwaitingUser { .. }) = stored {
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
        let usage = match_usage_for_provider(
            &provider_id,
            usage_observations,
            usage_stale,
            stored.map(|s| &s.usage),
        );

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
        let usage = match_usage_for_provider(
            &provider_id,
            usage_observations,
            usage_stale,
            stored.map(|s| &s.usage),
        );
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
            Some(&stored.usage),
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
        "grok" => CommandSpec::new(
            launcher,
            vec![
                "-p".into(),
                PROBE_PROMPT.into(),
                "--output-format".into(),
                "plain".into(),
            ],
        ),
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

/// Runs an explicit, targeted coding verification probe through `runner` and
/// persists the resulting [`VerificationState`] without erasing saved credentials.
pub(crate) async fn run_targeted_verification(
    db: &OrderUpWriteDb,
    runner: &dyn CommandRunner,
    host_mode: ProviderHostMode,
    policy: &AgentPolicy,
    provider_id: &ProviderInstanceId,
    model_override: Option<&str>,
) -> Result<VerificationState, OrderUpError> {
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
    let started_at = format_utc_seconds(db.now());

    let existing = db
        .read_handle()
        .get_provider_connection(provider_id.clone())
        .await?;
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
    });
    record.verification = VerificationState::Running {
        started_at: started_at.clone(),
    };
    record.updated_at = started_at;
    db.upsert_provider_connection(record.clone())
        .await
        .map_err(|e| OrderUpError::Database(e.to_string()))?;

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

    record.verification = verification.clone();
    record.updated_at = finished_at;
    db.upsert_provider_connection(record)
        .await
        .map_err(|e| OrderUpError::Database(e.to_string()))?;

    Ok(verification)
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

pub(crate) async fn submit_onboarding_session(
    db: &OrderUpWriteDb,
    runner: &dyn CommandRunner,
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

    // Validate any supplied API key in memory with locale-independent ASCII rules.
    // The secret value is intentionally never persisted or logged.
    if let Some(ref raw_key) = req.api_key {
        let validated = validate_ascii_api_key(raw_key)
            .map_err(|err| OrderUpError::InvalidInput(err.to_string()))?;
        if validated.is_empty() {
            return Err(OrderUpError::InvalidInput(
                "API key is empty; nothing was saved.".to_owned(),
            ));
        }
    }

    let verifying = if req.retry_verification {
        let retryable = current
            .into_retryable_verification(operator)
            .map_err(map_transition_err)?;
        retryable
            .retry_verification(operator, now_unix)
            .map_err(map_transition_err)?
    } else {
        let awaiting = current
            .into_awaiting_user(operator, now_unix)
            .map_err(map_transition_err)?;
        awaiting
            .begin_verification(operator, now_unix)
            .map_err(map_transition_err)?
    };

    let verifying_persisted = verifying.snapshot();
    let claimed = db
        .update_onboarding_session(previous_state, verifying_persisted)
        .await
        .map_err(|e| OrderUpError::Database(e.to_string()))?;
    if !claimed {
        return Err(OrderUpError::Conflict(
            "Onboarding session already transitioned concurrently.".to_owned(),
        ));
    }

    let provider_id = verifying.meta().provider_id.clone();
    let mechanism = verifying.meta().mechanism;
    let should_verify_coding = req.verify_coding
        || req.retry_verification
        || (verifying
            .meta()
            .uses
            .contains(&ConnectionUse::AutonomousCoding)
            && provider_id.credential_owner() == CredentialOwner::IsolatedCook
            && policy.providers.contains_key(&provider_id.canonical_id()));

    // Persist connected auth state BEFORE optional live verification so a failed
    // probe preserves saved credentials (`Credential saved; verification failed`).
    let existing_conn = db
        .read_handle()
        .get_provider_connection(provider_id.clone())
        .await?;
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
    });
    conn_row.auth = AuthState::Connected {
        account_label: req.account_label.clone(),
        auth_method: Some(mechanism.as_str().to_owned()),
    };
    conn_row.updated_at = now_iso.clone();
    db.upsert_provider_connection(conn_row)
        .await
        .map_err(|e| OrderUpError::Database(e.to_string()))?;

    let final_persisted: PersistedOnboardingSession = if should_verify_coding {
        match run_targeted_verification(
            db,
            runner,
            host_mode,
            policy,
            &provider_id,
            req.model.as_deref(),
        )
        .await
        {
            Ok(VerificationState::Passed { verified_at, .. }) => verifying
                .mark_verified(verified_at, req.account_label, db.now().unix_timestamp())
                .into(),
            Ok(VerificationState::Failed(failure)) => verifying
                .mark_verification_failed(failure, db.now().unix_timestamp())
                .into(),
            Ok(_) => verifying
                .mark_failed(
                    "Verification ended in an unexpected state.".to_owned(),
                    db.now().unix_timestamp(),
                )
                .into(),
            Err(err) => verifying
                .mark_verification_failed(
                    VerificationFailure {
                        failed_at: format_utc_seconds(db.now()),
                        credential_saved: true,
                        category: VerificationFailureCategory::Other,
                        message: err.to_string(),
                    },
                    db.now().unix_timestamp(),
                )
                .into(),
        }
    } else {
        // Usage-only or interactive onboarding completes without any model turn.
        verifying
            .mark_verified(now_iso, req.account_label, db.now().unix_timestamp())
            .into()
    };

    db.update_onboarding_session("verifying".to_owned(), final_persisted.clone())
        .await
        .map_err(|e| OrderUpError::Database(e.to_string()))?;

    Ok(final_persisted)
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
    use std::sync::{Arc, Mutex};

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

        // Coding onboarding: start -> submit with wrapped ASCII key -> proxy failure -> retry without key -> ready.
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
        let failed = submit_onboarding_session(
            &db,
            runner.as_ref(),
            ProviderHostMode::LocalBuilder,
            &policy,
            "alice",
            &sid,
            SubmitOnboardingRequest {
                api_key: Some(raw_secret.to_owned()),
                account_label: Some("Personal".to_owned()),
                verify_coding: true,
                retry_verification: false,
                model: None,
            },
        )
        .await
        .unwrap();
        assert_eq!(failed.state_name(), "credential_saved_failed_verify");
        let serialized = serde_json::to_string(&failed).unwrap();
        assert!(!serialized.contains("maple_fixture_token"));

        // Retry verification without supplying api_key again.
        let ready = submit_onboarding_session(
            &db,
            runner.as_ref(),
            ProviderHostMode::LocalBuilder,
            &policy,
            "alice",
            &sid,
            SubmitOnboardingRequest {
                api_key: None,
                account_label: Some("Personal".to_owned()),
                verify_coding: false,
                retry_verification: true,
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
            ProviderHostMode::LocalBuilder,
            &policy,
            "alice",
            &usage_session.meta().session_id,
            SubmitOnboardingRequest {
                api_key: None,
                account_label: Some("Personal".to_owned()),
                verify_coding: false,
                retry_verification: false,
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

        let deduped = deduplicate_usage_reports(&obs, true);
        assert_eq!(deduped.len(), 1);
        assert!(deduped[0].is_stale);

        let live = vec![
            ProviderInfo {
                provider: "kitchen-maple".to_owned(),
                available: Some(true),
                extra: serde_json::Map::from_iter([(
                    "label".to_owned(),
                    serde_json::Value::String("Kitchen Maple".to_owned()),
                )]),
            },
            ProviderInfo {
                provider: "maple".to_owned(),
                available: Some(true),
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

    #[test]
    fn infer_auth_preserves_locked_and_expired_without_spurious_auth_loss_on_generic_error() {
        const SENTINEL: &str = "opaque-secret-sentinel-91c2";
        let connected = AuthState::Connected {
            account_label: Some("acct@example.com".to_owned()),
            auth_method: Some("oauth".to_owned()),
        };

        for (label, raw) in [
            (
                "connection reset",
                serde_json::json!({
                    "provider": "gemini",
                    "status": "unavailable",
                    "enabled": "Enabled",
                    "error": format!("connection reset {SENTINEL}")
                }),
            ),
            (
                "request blocked by proxy",
                serde_json::json!({
                    "provider": "gemini",
                    "status": "unavailable",
                    "enabled": "Enabled",
                    "problem": { "kind": "unavailable", "detail": format!("request blocked by proxy ({SENTINEL})") }
                }),
            ),
            (
                "certificate signed by unknown authority",
                serde_json::json!({
                    "provider": "gemini",
                    "status": "error",
                    "enabled": "Enabled",
                    "problem": { "kind": "unavailable", "detail": format!("certificate signed by unknown authority ({SENTINEL})") }
                }),
            ),
            (
                "TLS certificate expired",
                serde_json::json!({
                    "provider": "gemini",
                    "status": "error",
                    "enabled": "Enabled",
                    "error": format!("x509: TLS certificate expired ({SENTINEL})")
                }),
            ),
            (
                "sqlite database locked",
                serde_json::json!({
                    "provider": "gemini",
                    "status": "error",
                    "enabled": "Enabled",
                    "error": format!("sqlite database is locked ({SENTINEL})")
                }),
            ),
            (
                "credential store available with unrelated database locked",
                serde_json::json!({
                    "provider": "gemini",
                    "status": "error",
                    "enabled": "Enabled",
                    "error": format!("Credential store available. Database locked. ({SENTINEL})")
                }),
            ),
            (
                "proxy 407 authentication required",
                serde_json::json!({
                    "provider": "gemini",
                    "status": "error",
                    "enabled": "Enabled",
                    "error": format!("HTTP 407 Proxy Authentication Required ({SENTINEL})")
                }),
            ),
            (
                "proxy 407 authentication failed",
                serde_json::json!({
                    "provider": "gemini",
                    "status": "error",
                    "enabled": "Enabled",
                    "error": format!("HTTP 407 Proxy Authentication Failed ({SENTINEL})")
                }),
            ),
            (
                "socks5 authentication failed",
                serde_json::json!({
                    "provider": "gemini",
                    "status": "error",
                    "enabled": "Enabled",
                    "error": format!("SOCKS5 authentication failed ({SENTINEL})")
                }),
            ),
            (
                "ssh auth failed invalid credentials",
                serde_json::json!({
                    "provider": "gemini",
                    "status": "error",
                    "enabled": "Enabled",
                    "error": format!("SSH auth failed: invalid credentials ({SENTINEL})")
                }),
            ),
            (
                "tls client authentication failed invalid credentials",
                serde_json::json!({
                    "provider": "gemini",
                    "status": "error",
                    "enabled": "Enabled",
                    "error": format!("TLS client authentication failed: invalid credentials ({SENTINEL})")
                }),
            ),
            (
                "mtls client auth expired",
                serde_json::json!({
                    "provider": "gemini",
                    "status": "error",
                    "enabled": "Enabled",
                    "error": format!("mTLS client auth expired ({SENTINEL})")
                }),
            ),
            (
                "explicit null problem kind preserves connected",
                serde_json::json!({
                    "provider": "gemini",
                    "status": "unavailable",
                    "enabled": "Enabled",
                    "problem": { "kind": null, "detail": format!("keyring locked ({SENTINEL})") }
                }),
            ),
            (
                "negated expired credentials preserves connected",
                serde_json::json!({
                    "provider": "gemini",
                    "status": "unavailable",
                    "enabled": "Enabled",
                    "error": format!("No expired credentials detected. Connection reset. ({SENTINEL})")
                }),
            ),
            (
                "negated keychain locked preserves connected",
                serde_json::json!({
                    "provider": "gemini",
                    "status": "error",
                    "enabled": "Enabled",
                    "error": format!("No keychain locked error; connection reset ({SENTINEL})")
                }),
            ),
            (
                "no need to unlock the keychain preserves connected",
                serde_json::json!({
                    "provider": "gemini",
                    "status": "unavailable",
                    "enabled": "Enabled",
                    "error": format!("No need to unlock the keychain. Connection reset. ({SENTINEL})")
                }),
            ),
            (
                "no need to sign in again preserves connected",
                serde_json::json!({
                    "provider": "gemini",
                    "status": "unavailable",
                    "enabled": "Enabled",
                    "error": format!("No need to sign in again. Connection reset. ({SENTINEL})")
                }),
            ),
        ] {
            let info: ProviderInfo = serde_json::from_value(raw).expect(label);
            assert!(!format!("{info:?}").contains(SENTINEL));
            assert!(!serde_json::to_string(&info).unwrap().contains(SENTINEL));
            let from_missing = infer_auth_from_paseo(Some(&info), true, None);
            assert_eq!(
                from_missing,
                AuthState::Missing,
                "generic failure {label} should preserve Missing"
            );
            let from_connected = infer_auth_from_paseo(Some(&info), true, Some(&connected));
            assert_eq!(
                from_connected, connected,
                "generic failure {label} must preserve stored Connected"
            );
            assert!(!format!("{from_connected:?}").contains(SENTINEL));
        }

        let locked: ProviderInfo = serde_json::from_value(serde_json::json!({
            "provider": "gemini",
            "status": "error",
            "enabled": "Enabled",
            "error": format!("keyring locked {SENTINEL}")
        }))
        .unwrap();
        let locked_from_connected = infer_auth_from_paseo(Some(&locked), true, Some(&connected));
        assert!(matches!(locked_from_connected, AuthState::Locked { .. }));
        assert!(!format!("{locked_from_connected:?}").contains(SENTINEL));

        for (label, raw) in [
            (
                "problem rejected",
                serde_json::json!({
                    "provider": "gemini",
                    "status": "unavailable",
                    "enabled": "Enabled",
                    "problem": { "kind": "rejected", "detail": format!("401 {SENTINEL}") }
                }),
            ),
            (
                "structured expired beats conflicting keyring locked detail",
                serde_json::json!({
                    "provider": "gemini",
                    "status": "unavailable",
                    "enabled": "Enabled",
                    "problem": { "kind": "expired", "detail": format!("keyring locked ({SENTINEL})") }
                }),
            ),
            (
                "oauth token expired",
                serde_json::json!({
                    "provider": "gemini",
                    "status": "error",
                    "enabled": "Enabled",
                    "error": format!("OAuth token expired ({SENTINEL})")
                }),
            ),
            (
                "separate tls sentence before oauth token expired",
                serde_json::json!({
                    "provider": "gemini",
                    "status": "error",
                    "enabled": "Enabled",
                    "error": format!("TLS connection established. OAuth token expired. ({SENTINEL})")
                }),
            ),
        ] {
            let expired: ProviderInfo = serde_json::from_value(raw).expect(label);
            let expired_from_connected =
                infer_auth_from_paseo(Some(&expired), true, Some(&connected));
            assert!(
                matches!(expired_from_connected, AuthState::Expired { .. }),
                "expected Expired for {label}, got {expired_from_connected:?}"
            );
            assert!(!format!("{expired_from_connected:?}").contains(SENTINEL));
        }
    }

    #[test]
    fn grok_probe_command_and_operator_usage_state() {
        let cook_id = ProviderInstanceId::parse("kitchen-grok").unwrap();
        let spec = build_probe_command(&cook_id, "grok", Some("grok-4.6")).unwrap();
        assert_eq!(spec.program, "order-up-cook-grok");
        assert_eq!(
            spec.args,
            vec!["-p", PROBE_PROMPT, "--output-format", "plain"]
        );

        let operator_id = ProviderInstanceId::parse("grok").unwrap();
        let usage = match_usage_for_provider(&operator_id, &[], false, None);
        assert!(
            matches!(usage, UsageState::NeedsAuthorization { .. }),
            "expected operator grok to report NeedsAuthorization when usage is missing, got {usage:?}"
        );
    }
}
