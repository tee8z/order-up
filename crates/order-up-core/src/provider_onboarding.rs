//! Typed provider onboarding, independent connection dimensions, normalized
//! account usage reports, and linear consuming onboarding-session typestates.
//!
//! This module owns the shared domain vocabulary consumed by `order-up-adapters`,
//! `order-up-db`, `order-up-controller`, `order-up-server`, and the Paseo plugin.
//!
//! Design invariants:
//! - Never collapse readiness into a single `available` boolean: installation,
//!   authentication, verification, usage reporting, and job enrollment are
//!   independent typed dimensions.
//! - Status and usage refreshes never invoke inference; coding verification is
//!   explicit and preserves saved credentials on failure.
//! - Shared contracts never hardcode a closed vendor set (`claude|codex|gemini`),
//!   so local builders and Ghost Kitchen remote hosts can evolve incrementally.
//! - Secrets (API keys, tokens, raw authorization URLs) never appear in `Debug`,
//!   `Display`, errors, or persisted snapshots.

use std::collections::BTreeSet;
use std::fmt;
use std::marker::PhantomData;

use serde::{Deserialize, Serialize};
use thiserror::Error;

/// Canonical prefix for isolated `order-up-cook` providers on a local builder.
pub const ISOLATED_PROVIDER_PREFIX: &str = "kitchen-";

/// Canonical prefix for Ghost Kitchen / remote hosted provider accounts.
pub const HOSTED_ACCOUNT_PREFIX: &str = "hosted:";

/// Default expiry window for an interactive onboarding attempt (15 minutes).
pub const DEFAULT_ONBOARDING_TTL_SECS: i64 = 15 * 60;

/// Maximum accepted UTF-8 byte length for a pasted API key before validation.
pub const MAX_API_KEY_BYTES: usize = 4096;

/// Minimum accepted printable ASCII byte length for an API key.
pub const MIN_API_KEY_BYTES: usize = 8;

/// Deployment topology governing how provider onboarding and credentials work.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProviderHostMode {
    /// Local Order Up builder with local Paseo daemon and isolated `order-up-cook`.
    LocalBuilder,
    /// Remote / Ghost Kitchen deployment where hosted accounts and inline
    /// `setup.provider.connect` live in Ghost Kitchen.
    GhostKitchenRemote,
}

impl ProviderHostMode {
    pub fn from_runtime(mode: crate::config::RuntimeMode) -> Self {
        match mode {
            crate::config::RuntimeMode::Local => Self::LocalBuilder,
            crate::config::RuntimeMode::Remote => Self::GhostKitchenRemote,
        }
    }
}

/// Validated lowercase provider slug (`[a-z][a-z0-9-]{0,31}`), matching
/// `nix/providers-lib.nix`.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct ProviderSlug(String);

impl ProviderSlug {
    pub fn parse(raw: &str) -> Option<Self> {
        let trimmed = raw.trim();
        let bytes = trimmed.as_bytes();
        if bytes.is_empty() || bytes.len() > 32 {
            return None;
        }
        if !bytes[0].is_ascii_lowercase() {
            return None;
        }
        if !bytes
            .iter()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || *b == b'-')
        {
            return None;
        }
        Some(Self(trimmed.to_owned()))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl TryFrom<String> for ProviderSlug {
    type Error = &'static str;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        Self::parse(&value).ok_or("invalid provider slug")
    }
}

impl From<ProviderSlug> for String {
    fn from(slug: ProviderSlug) -> Self {
        slug.0
    }
}

impl fmt::Display for ProviderSlug {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// Opaque, validated remote/hosted account identifier (for example Ghost Kitchen's
/// `wa_<ulid>`), free of framing delimiters, whitespace, and control bytes.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct HostedAccountRef(String);

impl HostedAccountRef {
    pub fn parse(raw: &str) -> Option<Self> {
        if raw.is_empty() || raw.len() > 64 {
            return None;
        }
        if !raw
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.'))
        {
            return None;
        }
        Some(Self(raw.to_owned()))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl TryFrom<String> for HostedAccountRef {
    type Error = &'static str;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        Self::parse(&value).ok_or("invalid hosted account identifier")
    }
}

impl From<HostedAccountRef> for String {
    fn from(value: HostedAccountRef) -> Self {
        value.0
    }
}

/// Isolated `order-up-cook` provider identity (`kitchen-<slug>`).
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct IsolatedProviderId {
    slug: ProviderSlug,
}

impl IsolatedProviderId {
    pub fn new(slug: ProviderSlug) -> Option<Self> {
        if slug.as_str().starts_with(ISOLATED_PROVIDER_PREFIX) {
            return None;
        }
        Some(Self { slug })
    }

    pub fn slug(&self) -> &ProviderSlug {
        &self.slug
    }

    pub fn canonical_id(&self) -> String {
        format!("{ISOLATED_PROVIDER_PREFIX}{}", self.slug.as_str())
    }
}

/// Interactive operator provider identity on a Paseo host (`<slug>`).
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct InteractiveProviderId {
    slug: ProviderSlug,
}

impl InteractiveProviderId {
    pub fn new(slug: ProviderSlug) -> Option<Self> {
        if slug.as_str().starts_with(ISOLATED_PROVIDER_PREFIX) {
            return None;
        }
        Some(Self { slug })
    }

    pub fn slug(&self) -> &ProviderSlug {
        &self.slug
    }

    pub fn canonical_id(&self) -> String {
        self.slug.as_str().to_owned()
    }
}

/// Remote / Ghost Kitchen hosted account identity (`hosted:<provider>:<account_id>`).
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct HostedProviderAccountId {
    provider: ProviderSlug,
    account_id: HostedAccountRef,
}

impl HostedProviderAccountId {
    pub fn new(provider: ProviderSlug, account_id: HostedAccountRef) -> Option<Self> {
        if provider.as_str().starts_with(ISOLATED_PROVIDER_PREFIX) {
            return None;
        }
        Some(Self {
            provider,
            account_id,
        })
    }

    pub fn provider(&self) -> &ProviderSlug {
        &self.provider
    }

    pub fn account_id(&self) -> &HostedAccountRef {
        &self.account_id
    }

    pub fn canonical_id(&self) -> String {
        format!(
            "{HOSTED_ACCOUNT_PREFIX}{}:{}",
            self.provider.as_str(),
            self.account_id.as_str()
        )
    }
}

/// Typed provider instance identity with lossless canonical string round-trips.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub enum ProviderInstanceId {
    Isolated(IsolatedProviderId),
    Interactive(InteractiveProviderId),
    HostedAccount(HostedProviderAccountId),
}

impl ProviderInstanceId {
    /// Parses a canonical wire identifier into its exclusive variant.
    pub fn parse(raw: &str) -> Option<Self> {
        if raw.is_empty()
            || raw
                .chars()
                .any(|ch| ch.is_ascii_control() || ch.is_whitespace())
        {
            return None;
        }
        if let Some(rest) = raw.strip_prefix(HOSTED_ACCOUNT_PREFIX) {
            let (provider_raw, account_raw) = rest.split_once(':')?;
            if account_raw.contains(':') {
                return None;
            }
            let provider = ProviderSlug::parse(provider_raw)?;
            let account = HostedAccountRef::parse(account_raw)?;
            return HostedProviderAccountId::new(provider, account).map(Self::HostedAccount);
        }
        if let Some(rest) = raw.strip_prefix(ISOLATED_PROVIDER_PREFIX) {
            let slug = ProviderSlug::parse(rest)?;
            return IsolatedProviderId::new(slug).map(Self::Isolated);
        }
        let slug = ProviderSlug::parse(raw)?;
        InteractiveProviderId::new(slug).map(Self::Interactive)
    }

    pub fn canonical_id(&self) -> String {
        match self {
            Self::Isolated(inner) => inner.canonical_id(),
            Self::Interactive(inner) => inner.canonical_id(),
            Self::HostedAccount(inner) => inner.canonical_id(),
        }
    }

    pub fn base_slug(&self) -> &ProviderSlug {
        match self {
            Self::Isolated(inner) => inner.slug(),
            Self::Interactive(inner) => inner.slug(),
            Self::HostedAccount(inner) => inner.provider(),
        }
    }

    pub fn credential_owner(&self) -> CredentialOwner {
        match self {
            Self::Isolated(_) => CredentialOwner::IsolatedCook,
            Self::Interactive(_) => CredentialOwner::Operator,
            Self::HostedAccount(_) => CredentialOwner::HostedRunner,
        }
    }
}

impl TryFrom<String> for ProviderInstanceId {
    type Error = &'static str;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        Self::parse(&value).ok_or("invalid provider instance identifier")
    }
}

impl From<ProviderInstanceId> for String {
    fn from(id: ProviderInstanceId) -> Self {
        id.canonical_id()
    }
}

impl fmt::Display for ProviderInstanceId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.canonical_id())
    }
}

/// Separate credential custody boundary. Interactive credentials must never be
/// copied into the isolated cook home merely because both use the same vendor.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CredentialOwner {
    Operator,
    IsolatedCook,
    HostedRunner,
}

impl CredentialOwner {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Operator => "operator",
            Self::IsolatedCook => "isolated_cook",
            Self::HostedRunner => "hosted_runner",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim() {
            "operator" => Some(Self::Operator),
            "isolated_cook" => Some(Self::IsolatedCook),
            "hosted_runner" => Some(Self::HostedRunner),
            _ => None,
        }
    }
}

/// Independent capability purpose requested during onboarding.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ConnectionUse {
    AutonomousCoding,
    InteractiveSessions,
    UsageReporting,
}

/// Authentication mechanism kind advertised by an adapter or bound to a session.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AuthMechanismKind {
    DeviceCode,
    BrowserCallback,
    AuthorizeCodePaste,
    ApiKey,
    SetupToken,
    Unsupported,
}

impl AuthMechanismKind {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::DeviceCode => "device_code",
            Self::BrowserCallback => "browser_callback",
            Self::AuthorizeCodePaste => "authorize_code_paste",
            Self::ApiKey => "api_key",
            Self::SetupToken => "setup_token",
            Self::Unsupported => "unsupported",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim() {
            "device_code" => Some(Self::DeviceCode),
            "browser_callback" => Some(Self::BrowserCallback),
            "authorize_code_paste" => Some(Self::AuthorizeCodePaste),
            "api_key" => Some(Self::ApiKey),
            "setup_token" => Some(Self::SetupToken),
            "unsupported" => Some(Self::Unsupported),
            _ => None,
        }
    }
}

/// Secret-free validation error returned by [`validate_ascii_api_key`].
/// Never embeds any fragment of the caller's input.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum KeyValidationError {
    #[error("API key is empty; nothing was saved.")]
    Empty,
    #[error("API key is shorter than 8 printable ASCII characters; nothing was saved.")]
    TooShort,
    #[error("API key exceeds maximum allowed length; nothing was saved.")]
    TooLong,
    #[error("API key contains unsupported non-ASCII or control characters; nothing was saved.")]
    InvalidCharacters,
}

/// Locale-independent validated API-key wrapper that redacts itself in `Debug`.
#[derive(Clone, PartialEq, Eq)]
pub struct ValidatedSecretInput(String);

impl ValidatedSecretInput {
    pub fn len(&self) -> usize {
        self.0.len()
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// Exposes the validated secret strictly for passing into an isolated
    /// credential broker; callers must never log or persist this value.
    pub fn expose_secret(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for ValidatedSecretInput {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("ValidatedSecretInput([REDACTED])")
    }
}

/// Validates an API key independently of OS locale collation.
///
/// Strips ASCII whitespace (`' '`, `'\t'`, `'\r'`, `'\n'`) so pasted wrapped keys
/// survive cleanly, then requires 8..=4096 printable ASCII bytes (`0x21..=0x7E`).
pub fn validate_ascii_api_key(raw: &str) -> Result<ValidatedSecretInput, KeyValidationError> {
    let cleaned: String = raw
        .chars()
        .filter(|ch| !matches!(ch, ' ' | '\t' | '\r' | '\n'))
        .collect();
    if cleaned.is_empty() {
        return Err(KeyValidationError::Empty);
    }
    if cleaned.len() > MAX_API_KEY_BYTES {
        return Err(KeyValidationError::TooLong);
    }
    if !cleaned.bytes().all(|b| (0x21..=0x7e).contains(&b)) {
        return Err(KeyValidationError::InvalidCharacters);
    }
    if cleaned.len() < MIN_API_KEY_BYTES {
        return Err(KeyValidationError::TooShort);
    }
    Ok(ValidatedSecretInput(cleaned))
}

/// Installation and compatibility state for a provider binary/adapter.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum InstallState {
    Missing {
        hint: String,
    },
    Ready {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        adapter_version: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        native_version: Option<String>,
    },
    IncompatibleVersion {
        detected: String,
        required: String,
        action: String,
    },
}

/// Authentication dimension, independent of live model verification and usage.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum AuthState {
    Missing,
    AwaitingUser {
        session_id: String,
        mechanism: AuthMechanismKind,
    },
    Connected {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        account_label: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        auth_method: Option<String>,
    },
    Locked {
        unlock_hint: String,
    },
    Expired {
        reason: String,
    },
}

/// Categorized probe failure so UI and CLI offer the right recovery action.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum VerificationFailureCategory {
    AuthExpired,
    QuotaExhausted,
    ModelUnavailable,
    ProxyOutage,
    IncompatibleClient,
    SandboxConfigError,
    ProbeTimeout,
    Other,
}

impl VerificationFailureCategory {
    /// Only authentication failures should suggest reconnecting or replacing a key.
    pub fn suggests_reconnect(&self) -> bool {
        matches!(self, Self::AuthExpired)
    }
}

/// Sanitized details for a failed explicit coding verification probe.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct VerificationFailure {
    pub failed_at: String,
    /// When `true`, the credential remains persisted so the user can retry
    /// verification without re-entering credentials.
    pub credential_saved: bool,
    pub category: VerificationFailureCategory,
    pub message: String,
}

/// Explicit model-verification state (never populated by cheap status refreshes).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum VerificationState {
    NeverChecked,
    Running {
        started_at: String,
    },
    Passed {
        verified_at: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        model: Option<String>,
    },
    Failed(VerificationFailure),
}

/// Billing scope classification for an [`AccountUsageReport`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BillingScope {
    Subscription,
    ApiKeyLimit,
    PrepaidCredits,
    RateLimit,
    EstimatedSpend,
    Unknown,
}

/// Evidence establishing whether two connections share one billing account.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum BillingEvidence {
    VerifiedProviderIdentity { provider_account_id: String },
    KeyScoped,
    EstimatedLocal,
    Unknown,
}

/// Severity tone matching Paseo's usage-source UI scale.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum UsageTone {
    #[default]
    Default,
    Ok,
    Warning,
    Danger,
}

/// Normalized quota window (percentages may be `None` when omitted by a vendor).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct UsageWindow {
    pub id: String,
    pub label: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub short_label: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub used_pct: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub remaining_pct: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resets_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub duration_seconds: Option<u64>,
    #[serde(default)]
    pub summary: bool,
    #[serde(default)]
    pub tone: UsageTone,
}

/// Normalized credit or spend balance preserving vendor units and precision.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct UsageBalance {
    pub id: String,
    pub label: String,
    pub unit: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub used: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub remaining: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resets_at: Option<String>,
    #[serde(default)]
    pub tone: UsageTone,
}

/// Supplementary key-value metadata reported by a usage source.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UsageDetail {
    pub id: String,
    pub label: String,
    pub value: String,
}

/// Normalized account-level usage report consumed from Paseo usage sources and
/// surfaced identically on Order Up provider cards.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AccountUsageReport {
    pub report_id: String,
    pub source_id: String,
    pub source_label: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub account_label: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub plan_label: Option<String>,
    pub billing_scope: BillingScope,
    pub billing_evidence: BillingEvidence,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub observed_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fetched_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub successful_at: Option<String>,
    #[serde(default)]
    pub windows: Vec<UsageWindow>,
    #[serde(default)]
    pub balances: Vec<UsageBalance>,
    #[serde(default)]
    pub details: Vec<UsageDetail>,
    #[serde(default)]
    pub is_stale: bool,
}

impl AccountUsageReport {
    /// Returns `true` only when both reports carry verified provider identity
    /// evidence establishing they refer to the same billing account.
    pub fn shares_billing_account_with(&self, other: &Self) -> bool {
        match (&self.billing_evidence, &other.billing_evidence) {
            (
                BillingEvidence::VerifiedProviderIdentity {
                    provider_account_id: a,
                },
                BillingEvidence::VerifiedProviderIdentity {
                    provider_account_id: b,
                },
            ) => self.source_id == other.source_id && !a.is_empty() && a == b,
            _ => false,
        }
    }
}

/// Usage-reporting dimension, preserving stale readings and distinguishing
/// missing authorization, insufficient scope, rate limits, and unsupported APIs.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum UsageState {
    Unsupported {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reason: Option<String>,
    },
    NeedsAuthorization {
        reason: String,
    },
    InsufficientScope {
        detail: String,
    },
    RateLimited {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        retry_at: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cached: Option<Box<AccountUsageReport>>,
    },
    Fresh(Box<AccountUsageReport>),
    Stale {
        report: Box<AccountUsageReport>,
        reason: String,
    },
    Unavailable {
        reason: String,
    },
}

/// Autonomous-job enrollment dimension (separate from authentication).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum EnrollmentState {
    Disabled,
    AwaitingDeployment {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pending_change: Option<String>,
    },
    Enabled {
        roles: Vec<String>,
    },
}

/// Recommended next operator action derived deterministically from the five
/// independent state dimensions and host mode.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NextProviderAction {
    None,
    Connect,
    ConnectUsage,
    VerifyCoding,
    RetryVerification,
    Reconnect,
    Unlock,
    RefreshUsage,
    EnableForJobs,
    ManageInGhostKitchen,
    UpgradeClient,
}

/// Complete, secret-free connection state for one provider instance.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ProviderConnectionSnapshot {
    pub provider_id: ProviderInstanceId,
    pub display_name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub adapter: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub family: Option<String>,
    pub owner: CredentialOwner,
    pub host_mode: ProviderHostMode,
    pub supported_uses: Vec<ConnectionUse>,
    pub install: InstallState,
    pub auth: AuthState,
    pub verification: VerificationState,
    pub usage: UsageState,
    pub enrollment: EnrollmentState,
    pub last_observed_at: String,
    pub next_action: NextProviderAction,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub replacement_behavior: Option<ReplacementBehavior>,
}

/// Deterministically derives the primary next action from the five dimensions.
pub fn derive_next_action(
    host_mode: ProviderHostMode,
    owner: CredentialOwner,
    install: &InstallState,
    auth: &AuthState,
    verification: &VerificationState,
    usage: &UsageState,
    enrollment: &EnrollmentState,
) -> NextProviderAction {
    if host_mode == ProviderHostMode::GhostKitchenRemote && owner == CredentialOwner::HostedRunner {
        return NextProviderAction::ManageInGhostKitchen;
    }
    match install {
        InstallState::IncompatibleVersion { .. } => return NextProviderAction::UpgradeClient,
        InstallState::Missing { .. } => return NextProviderAction::None,
        InstallState::Ready { .. } => {}
    }
    match auth {
        AuthState::Missing => return NextProviderAction::Connect,
        AuthState::Locked { .. } => return NextProviderAction::Unlock,
        AuthState::Expired { .. } => return NextProviderAction::Reconnect,
        AuthState::AwaitingUser { .. } => return NextProviderAction::None,
        AuthState::Connected { .. } => {}
    }
    match verification {
        VerificationState::Failed(failure) => {
            return if failure.category.suggests_reconnect() {
                NextProviderAction::Reconnect
            } else if failure.credential_saved {
                NextProviderAction::RetryVerification
            } else {
                NextProviderAction::Connect
            };
        }
        VerificationState::NeverChecked if owner == CredentialOwner::IsolatedCook => {
            return NextProviderAction::VerifyCoding;
        }
        VerificationState::Running { .. } => return NextProviderAction::None,
        VerificationState::NeverChecked | VerificationState::Passed { .. } => {}
    }
    match usage {
        UsageState::NeedsAuthorization { .. } | UsageState::InsufficientScope { .. } => {
            return NextProviderAction::ConnectUsage;
        }
        UsageState::Stale { .. } | UsageState::Unavailable { .. } => {
            return NextProviderAction::RefreshUsage;
        }
        UsageState::RateLimited { .. } | UsageState::Fresh(_) | UsageState::Unsupported { .. } => {}
    }
    if owner == CredentialOwner::IsolatedCook
        && matches!(verification, VerificationState::Passed { .. })
        && matches!(enrollment, EnrollmentState::Disabled)
    {
        return NextProviderAction::EnableForJobs;
    }
    NextProviderAction::None
}

/// Errors produced by onboarding session creation or state transitions.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum OnboardingTransitionError {
    #[error("operator identity must be non-empty and free of control characters")]
    InvalidOperator,
    #[error("onboarding session requires at least one requested use")]
    EmptyUses,
    #[error("onboarding expiry must be later than creation time")]
    InvalidExpiry,
    #[error("onboarding session belongs to a different operator")]
    OperatorMismatch,
    #[error("onboarding session expired before completion")]
    Expired,
    #[error("onboarding session is not in a state that permits this transition")]
    InvalidState,
}

/// Non-secret metadata shared across every onboarding session state.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OnboardingSessionMeta {
    pub session_id: String,
    pub operator: String,
    pub provider_id: ProviderInstanceId,
    pub owner: CredentialOwner,
    pub uses: Vec<ConnectionUse>,
    pub mechanism: AuthMechanismKind,
    pub created_at: i64,
    pub expires_at: i64,
    pub updated_at: i64,
}

/// Marker types for linear consuming [`OnboardingSession`] typestates.
#[derive(Debug, PartialEq, Eq)]
pub struct Starting;
#[derive(Debug, PartialEq, Eq)]
pub struct AwaitingUser;
#[derive(Debug, PartialEq, Eq)]
pub struct Verifying;
#[derive(Debug, PartialEq, Eq)]
pub struct Ready {
    pub verified_at: String,
    pub account_label: Option<String>,
}
#[derive(Debug, PartialEq, Eq)]
pub struct CredentialSavedFailedVerify {
    pub failure: VerificationFailure,
    pub saved_connection_revision: Option<i64>,
}
#[derive(Debug, PartialEq, Eq)]
pub struct Expired;
#[derive(Debug, PartialEq, Eq)]
pub struct Cancelled;
#[derive(Debug, PartialEq, Eq)]
pub struct Failed {
    pub reason: String,
}

/// Linear consuming typestate for a single operator-bound onboarding attempt.
///
/// ```compile_fail
/// use order_up_core::provider_onboarding::*;
/// let provider = ProviderInstanceId::parse("maple").unwrap();
/// let session = OnboardingSession::<Starting>::new(
///     "sess-1".into(),
///     "alice".into(),
///     provider,
///     vec![ConnectionUse::UsageReporting],
///     AuthMechanismKind::BrowserCallback,
///     1000,
///     1900,
/// ).unwrap();
/// // Illegal: cannot mark verified directly from Starting without presenting challenge & verifying.
/// let _ = session.mark_verified("2026-12-29T00:00:00Z".into(), None, 1005);
/// ```
///
/// ```compile_fail
/// use order_up_core::provider_onboarding::*;
/// let provider = ProviderInstanceId::parse("maple").unwrap();
/// let session = OnboardingSession::<Starting>::new(
///     "sess-1".into(),
///     "alice".into(),
///     provider,
///     vec![ConnectionUse::UsageReporting],
///     AuthMechanismKind::BrowserCallback,
///     1000,
///     1900,
/// ).unwrap();
/// let awaiting = session.present_challenge(1005);
/// let cancelled = awaiting.cancel("alice", 1010).unwrap();
/// // Illegal: a cancelled session can never transition to verification.
/// let _ = cancelled.begin_verification("alice", 1015);
/// ```
///
/// ```compile_fail
/// use order_up_core::provider_onboarding::*;
/// let provider = ProviderInstanceId::parse("maple").unwrap();
/// let session = OnboardingSession::<Starting>::new(
///     "sess-1".into(),
///     "alice".into(),
///     provider,
///     vec![ConnectionUse::UsageReporting],
///     AuthMechanismKind::BrowserCallback,
///     1000,
///     1900,
/// ).unwrap();
/// let awaiting = session.present_challenge(1005);
/// let _verifying = awaiting.begin_verification("alice", 1010).unwrap();
/// // Illegal: consumed `awaiting` cannot be reused for a duplicate completion.
/// let _duplicate = awaiting.begin_verification("alice", 1011);
/// ```
#[derive(Debug, PartialEq, Eq)]
pub struct OnboardingSession<S> {
    meta: OnboardingSessionMeta,
    state_data: S,
    _marker: PhantomData<S>,
}

impl<S> OnboardingSession<S> {
    pub fn meta(&self) -> &OnboardingSessionMeta {
        &self.meta
    }
}

impl OnboardingSession<Starting> {
    pub fn new(
        session_id: String,
        operator: String,
        provider_id: ProviderInstanceId,
        uses: Vec<ConnectionUse>,
        mechanism: AuthMechanismKind,
        created_at: i64,
        expires_at: i64,
    ) -> Result<Self, OnboardingTransitionError> {
        let operator_clean = operator.trim();
        if operator_clean.is_empty()
            || operator_clean
                .chars()
                .any(|ch| ch.is_ascii_control() || ch.is_whitespace())
        {
            return Err(OnboardingTransitionError::InvalidOperator);
        }
        if uses.is_empty() {
            return Err(OnboardingTransitionError::EmptyUses);
        }
        if expires_at <= created_at {
            return Err(OnboardingTransitionError::InvalidExpiry);
        }
        let deduped_uses: Vec<ConnectionUse> = uses
            .into_iter()
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        let owner = provider_id.credential_owner();
        Ok(Self {
            meta: OnboardingSessionMeta {
                session_id,
                operator: operator_clean.to_owned(),
                provider_id,
                owner,
                uses: deduped_uses,
                mechanism,
                created_at,
                expires_at,
                updated_at: created_at,
            },
            state_data: Starting,
            _marker: PhantomData,
        })
    }

    pub fn present_challenge(mut self, now_unix: i64) -> OnboardingSession<AwaitingUser> {
        self.meta.updated_at = now_unix.max(self.meta.updated_at);
        OnboardingSession {
            meta: self.meta,
            state_data: AwaitingUser,
            _marker: PhantomData,
        }
    }

    pub fn cancel(
        mut self,
        operator: &str,
        now_unix: i64,
    ) -> Result<OnboardingSession<Cancelled>, OnboardingTransitionError> {
        if self.meta.operator != operator {
            return Err(OnboardingTransitionError::OperatorMismatch);
        }
        self.meta.updated_at = now_unix.max(self.meta.updated_at);
        Ok(OnboardingSession {
            meta: self.meta,
            state_data: Cancelled,
            _marker: PhantomData,
        })
    }
}

impl OnboardingSession<AwaitingUser> {
    pub fn begin_verification(
        mut self,
        operator: &str,
        now_unix: i64,
    ) -> Result<OnboardingSession<Verifying>, OnboardingTransitionError> {
        if self.meta.operator != operator {
            return Err(OnboardingTransitionError::OperatorMismatch);
        }
        if now_unix >= self.meta.expires_at {
            return Err(OnboardingTransitionError::Expired);
        }
        self.meta.updated_at = now_unix.max(self.meta.updated_at);
        Ok(OnboardingSession {
            meta: self.meta,
            state_data: Verifying,
            _marker: PhantomData,
        })
    }

    pub fn cancel(
        mut self,
        operator: &str,
        now_unix: i64,
    ) -> Result<OnboardingSession<Cancelled>, OnboardingTransitionError> {
        if self.meta.operator != operator {
            return Err(OnboardingTransitionError::OperatorMismatch);
        }
        self.meta.updated_at = now_unix.max(self.meta.updated_at);
        Ok(OnboardingSession {
            meta: self.meta,
            state_data: Cancelled,
            _marker: PhantomData,
        })
    }

    pub fn expire(mut self, now_unix: i64) -> OnboardingSession<Expired> {
        self.meta.updated_at = now_unix.max(self.meta.updated_at);
        OnboardingSession {
            meta: self.meta,
            state_data: Expired,
            _marker: PhantomData,
        }
    }
}

impl OnboardingSession<Verifying> {
    /// Captures the persisted `verifying` snapshot before running an async probe
    /// while retaining sole linear ownership of the `Verifying` handle.
    pub fn snapshot(&self) -> PersistedOnboardingSession {
        PersistedOnboardingSession::Verifying(PersistedVerifyingSession {
            meta: self.meta.clone(),
            running_connection_revision: None,
        })
    }

    pub fn mark_verified(
        mut self,
        verified_at: String,
        account_label: Option<String>,
        now_unix: i64,
    ) -> OnboardingSession<Ready> {
        self.meta.updated_at = now_unix.max(self.meta.updated_at);
        OnboardingSession {
            meta: self.meta,
            state_data: Ready {
                verified_at,
                account_label,
            },
            _marker: PhantomData,
        }
    }

    pub fn mark_verification_failed(
        mut self,
        mut failure: VerificationFailure,
        saved_connection_revision: Option<i64>,
        now_unix: i64,
    ) -> OnboardingSession<CredentialSavedFailedVerify> {
        failure.credential_saved = true;
        self.meta.updated_at = now_unix.max(self.meta.updated_at);
        OnboardingSession {
            meta: self.meta,
            state_data: CredentialSavedFailedVerify {
                failure,
                saved_connection_revision,
            },
            _marker: PhantomData,
        }
    }

    pub fn mark_failed(mut self, reason: String, now_unix: i64) -> OnboardingSession<Failed> {
        self.meta.updated_at = now_unix.max(self.meta.updated_at);
        OnboardingSession {
            meta: self.meta,
            state_data: Failed { reason },
            _marker: PhantomData,
        }
    }

    pub fn expire(mut self, now_unix: i64) -> OnboardingSession<Expired> {
        self.meta.updated_at = now_unix.max(self.meta.updated_at);
        OnboardingSession {
            meta: self.meta,
            state_data: Expired,
            _marker: PhantomData,
        }
    }
}

impl OnboardingSession<CredentialSavedFailedVerify> {
    pub fn saved_connection_revision(&self) -> Option<i64> {
        self.state_data.saved_connection_revision
    }

    pub fn retry_verification(
        mut self,
        operator: &str,
        now_unix: i64,
    ) -> Result<OnboardingSession<Verifying>, OnboardingTransitionError> {
        if self.meta.operator != operator {
            return Err(OnboardingTransitionError::OperatorMismatch);
        }
        if now_unix >= self.meta.expires_at {
            return Err(OnboardingTransitionError::Expired);
        }
        self.meta.updated_at = now_unix.max(self.meta.updated_at);
        Ok(OnboardingSession {
            meta: self.meta,
            state_data: Verifying,
            _marker: PhantomData,
        })
    }
}

/// Wrapped payload for [`PersistedOnboardingSession::Verifying`], binding the
/// in-flight verification attempt to its owning `provider_connections` revision
/// while preserving the flat tagged JSON wire representation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PersistedVerifyingSession {
    #[serde(flatten)]
    pub meta: OnboardingSessionMeta,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub running_connection_revision: Option<i64>,
}

/// Wrapped payload for [`PersistedOnboardingSession::CredentialSavedFailedVerify`],
/// preserving the failure category/message and saved-credential revision binding
/// across secret-free retries while keeping the flat tagged JSON wire format.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PersistedCredentialSavedFailedVerifySession {
    #[serde(flatten)]
    pub meta: OnboardingSessionMeta,
    pub failure: VerificationFailure,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub saved_connection_revision: Option<i64>,
}

/// Persisted, secret-free representation of an onboarding session across
/// restarts and HTTP/RPC boundaries.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum PersistedOnboardingSession {
    Starting {
        #[serde(flatten)]
        meta: OnboardingSessionMeta,
    },
    AwaitingUser {
        #[serde(flatten)]
        meta: OnboardingSessionMeta,
    },
    Verifying(PersistedVerifyingSession),
    Ready {
        #[serde(flatten)]
        meta: OnboardingSessionMeta,
        verified_at: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        account_label: Option<String>,
    },
    CredentialSavedFailedVerify(PersistedCredentialSavedFailedVerifySession),
    Expired {
        #[serde(flatten)]
        meta: OnboardingSessionMeta,
    },
    Cancelled {
        #[serde(flatten)]
        meta: OnboardingSessionMeta,
    },
    Failed {
        #[serde(flatten)]
        meta: OnboardingSessionMeta,
        reason: String,
    },
}

impl PersistedOnboardingSession {
    pub fn meta(&self) -> &OnboardingSessionMeta {
        match self {
            Self::Starting { meta }
            | Self::AwaitingUser { meta }
            | Self::Ready { meta, .. }
            | Self::Expired { meta }
            | Self::Cancelled { meta }
            | Self::Failed { meta, .. } => meta,
            Self::Verifying(s) => &s.meta,
            Self::CredentialSavedFailedVerify(s) => &s.meta,
        }
    }

    pub fn state_name(&self) -> &'static str {
        match self {
            Self::Starting { .. } => "starting",
            Self::AwaitingUser { .. } => "awaiting_user",
            Self::Verifying(_) => "verifying",
            Self::Ready { .. } => "ready",
            Self::CredentialSavedFailedVerify(_) => "credential_saved_failed_verify",
            Self::Expired { .. } => "expired",
            Self::Cancelled { .. } => "cancelled",
            Self::Failed { .. } => "failed",
        }
    }

    pub fn is_active(&self) -> bool {
        matches!(
            self,
            Self::Starting { .. } | Self::AwaitingUser { .. } | Self::Verifying(_)
        )
    }

    /// Returns `true` when this session enforces `expires_at` on reads and
    /// transitions (both active in-flight attempts and retryable
    /// `credential_saved_failed_verify` sessions).
    pub fn is_expirable(&self) -> bool {
        self.is_active() || matches!(self, Self::CredentialSavedFailedVerify(_))
    }

    /// Reconstructs the linear [`OnboardingSession<AwaitingUser>`] handle for
    /// single-use completion, enforcing operator binding and expiry.
    pub fn into_awaiting_user(
        self,
        operator: &str,
        now_unix: i64,
    ) -> Result<OnboardingSession<AwaitingUser>, OnboardingTransitionError> {
        let meta = match self {
            Self::AwaitingUser { meta } => meta,
            Self::Expired { .. } => return Err(OnboardingTransitionError::Expired),
            _ => return Err(OnboardingTransitionError::InvalidState),
        };
        if meta.operator != operator {
            return Err(OnboardingTransitionError::OperatorMismatch);
        }
        if now_unix >= meta.expires_at {
            return Err(OnboardingTransitionError::Expired);
        }
        Ok(OnboardingSession {
            meta,
            state_data: AwaitingUser,
            _marker: PhantomData,
        })
    }

    /// Reconstructs an active cancellable session for the owning operator.
    pub fn cancel(self, operator: &str, now_unix: i64) -> Result<Self, OnboardingTransitionError> {
        match self {
            Self::Starting { meta } => {
                let s = OnboardingSession {
                    meta,
                    state_data: Starting,
                    _marker: PhantomData,
                };
                Ok(s.cancel(operator, now_unix)?.into())
            }
            Self::AwaitingUser { meta } => {
                let s = OnboardingSession {
                    meta,
                    state_data: AwaitingUser,
                    _marker: PhantomData,
                };
                Ok(s.cancel(operator, now_unix)?.into())
            }
            _ => Err(OnboardingTransitionError::InvalidState),
        }
    }

    /// Reconstructs a saved-credential failure to retry verification without
    /// re-entering credentials.
    pub fn into_retryable_verification(
        self,
        operator: &str,
    ) -> Result<OnboardingSession<CredentialSavedFailedVerify>, OnboardingTransitionError> {
        match self {
            Self::CredentialSavedFailedVerify(PersistedCredentialSavedFailedVerifySession {
                meta,
                failure,
                saved_connection_revision,
            }) => {
                if meta.operator != operator {
                    return Err(OnboardingTransitionError::OperatorMismatch);
                }
                Ok(OnboardingSession {
                    meta,
                    state_data: CredentialSavedFailedVerify {
                        failure,
                        saved_connection_revision,
                    },
                    _marker: PhantomData,
                })
            }
            Self::Expired { .. } => Err(OnboardingTransitionError::Expired),
            _ => Err(OnboardingTransitionError::InvalidState),
        }
    }
}

impl From<OnboardingSession<Starting>> for PersistedOnboardingSession {
    fn from(s: OnboardingSession<Starting>) -> Self {
        Self::Starting { meta: s.meta }
    }
}

impl From<OnboardingSession<AwaitingUser>> for PersistedOnboardingSession {
    fn from(s: OnboardingSession<AwaitingUser>) -> Self {
        Self::AwaitingUser { meta: s.meta }
    }
}

impl From<OnboardingSession<Verifying>> for PersistedOnboardingSession {
    fn from(s: OnboardingSession<Verifying>) -> Self {
        Self::Verifying(PersistedVerifyingSession {
            meta: s.meta,
            running_connection_revision: None,
        })
    }
}

impl From<OnboardingSession<Ready>> for PersistedOnboardingSession {
    fn from(s: OnboardingSession<Ready>) -> Self {
        Self::Ready {
            meta: s.meta,
            verified_at: s.state_data.verified_at,
            account_label: s.state_data.account_label,
        }
    }
}

impl From<OnboardingSession<CredentialSavedFailedVerify>> for PersistedOnboardingSession {
    fn from(s: OnboardingSession<CredentialSavedFailedVerify>) -> Self {
        Self::CredentialSavedFailedVerify(PersistedCredentialSavedFailedVerifySession {
            meta: s.meta,
            failure: s.state_data.failure,
            saved_connection_revision: s.state_data.saved_connection_revision,
        })
    }
}

impl From<OnboardingSession<Expired>> for PersistedOnboardingSession {
    fn from(s: OnboardingSession<Expired>) -> Self {
        Self::Expired { meta: s.meta }
    }
}

impl From<OnboardingSession<Cancelled>> for PersistedOnboardingSession {
    fn from(s: OnboardingSession<Cancelled>) -> Self {
        Self::Cancelled { meta: s.meta }
    }
}

impl From<OnboardingSession<Failed>> for PersistedOnboardingSession {
    fn from(s: OnboardingSession<Failed>) -> Self {
        Self::Failed {
            meta: s.meta,
            reason: s.state_data.reason,
        }
    }
}

/// Details for upstream revocation that requires an explicit provider dashboard action.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProviderDashboardRevocation {
    pub dashboard_hint: String,
}

/// How upstream credential revocation behaves after local disconnect.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "mode", rename_all = "snake_case")]
pub enum UpstreamRevocationMode {
    /// Local state was cleared, but revoking the credential upstream requires
    /// an explicit action in the provider's web dashboard.
    ProviderDashboardRequired(ProviderDashboardRevocation),
    /// Only local session state existed; no separate upstream API token remains.
    LocalSessionOnly,
}

/// Disclosed operational effects of disconnecting a provider connection.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DisconnectEffect {
    pub local_state_cleared: bool,
    pub local_credentials_removed: bool,
    pub disables_future_jobs: bool,
    pub isolated_cook_unchanged: bool,
    pub active_runs_in_flight: usize,
    pub upstream_revocation: UpstreamRevocationMode,
    pub disclosure: String,
}

/// Typed response returned by `POST /api/v1/providers/{id}/disconnect`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ProviderDisconnectOutcome {
    pub provider_id: ProviderInstanceId,
    pub disconnected_at: String,
    pub uses: Vec<ConnectionUse>,
    pub auth: AuthState,
    pub verification: VerificationState,
    pub usage: UsageState,
    pub effect: DisconnectEffect,
}

/// Capability descriptor for providers backed by an isolated pre-activation staging broker.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StagedReplacementCapability {
    pub broker_name: String,
}

/// Disclosure shown before starting an in-place credential replacement.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct InPlaceReplacementDisclosure {
    pub disclosure: String,
}

/// Whether replacing an existing credential can be verified in isolation before
/// activation or must replace local/native credentials in place.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "mode", rename_all = "snake_case")]
pub enum ReplacementBehavior {
    /// Replacement credential can be verified in an isolated credential context
    /// before activating over an existing working connection.
    StagedVerifiedBeforeActivate(StagedReplacementCapability),
    /// No isolated pre-activation staging broker is available; replacement
    /// overwrites credentials in place and callers must disclose this first.
    InPlaceReplacementRequired(InPlaceReplacementDisclosure),
}

/// Classifies credential replacement safety when no isolated staging broker is
/// configured on the host.
pub fn default_replacement_behavior_for(
    owner: CredentialOwner,
    mechanism: AuthMechanismKind,
) -> ReplacementBehavior {
    match (owner, mechanism) {
        (CredentialOwner::HostedRunner, _) => {
            ReplacementBehavior::InPlaceReplacementRequired(InPlaceReplacementDisclosure {
                disclosure:
                    "Hosted accounts are rotated in Ghost Kitchen Setup; local staging is not used."
                        .to_owned(),
            })
        }
        (
            _,
            AuthMechanismKind::BrowserCallback
            | AuthMechanismKind::DeviceCode
            | AuthMechanismKind::AuthorizeCodePaste,
        ) => ReplacementBehavior::InPlaceReplacementRequired(InPlaceReplacementDisclosure {
            disclosure: "Native sign-in replaces the client's local session in place; existing sessions cannot be staged side-by-side."
                .to_owned(),
        }),
        (_, AuthMechanismKind::ApiKey | AuthMechanismKind::SetupToken) => {
            ReplacementBehavior::InPlaceReplacementRequired(InPlaceReplacementDisclosure {
                disclosure: "Isolated pre-activation credential staging is not configured on this host; replacing this credential updates the active store in place."
                    .to_owned(),
            })
        }
        (_, AuthMechanismKind::Unsupported) => {
            ReplacementBehavior::InPlaceReplacementRequired(InPlaceReplacementDisclosure {
                disclosure: "This provider mechanism does not support automated rotation."
                    .to_owned(),
            })
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn provider_instance_id_round_trips_and_enforces_variant_exclusivity() {
        for (raw, expected_owner, expected_slug) in [
            ("kitchen-maple", CredentialOwner::IsolatedCook, "maple"),
            ("maple", CredentialOwner::Operator, "maple"),
            (
                "hosted:codex:wa_01j9abc234def567ghi890jklm",
                CredentialOwner::HostedRunner,
                "codex",
            ),
            (
                "hosted:maple:wa_01j9abc234def567ghi890jklm",
                CredentialOwner::HostedRunner,
                "maple",
            ),
        ] {
            let parsed = ProviderInstanceId::parse(raw).expect("valid id");
            assert_eq!(parsed.canonical_id(), raw);
            assert_eq!(parsed.credential_owner(), expected_owner);
            assert_eq!(parsed.base_slug().as_str(), expected_slug);
            assert_eq!(
                ProviderInstanceId::parse(&parsed.canonical_id()),
                Some(parsed)
            );
        }

        // Reject double-prefix, uppercase, whitespace, control bytes, URL delimiters.
        for bad in [
            "",
            "kitchen-",
            "kitchen-kitchen-codex",
            "Kitchen-Codex",
            "codex\n",
            "codex?foo=1",
            "hosted:codex:",
            "hosted:codex:a:b",
            "hosted:kitchen-codex:wa_123",
            "hosted:codex:bad/id",
        ] {
            assert!(
                ProviderInstanceId::parse(bad).is_none(),
                "expected reject: {bad:?}"
            );
        }

        // Inner constructors enforce variant exclusivity directly.
        let prefixed = ProviderSlug::parse("kitchen-codex").unwrap();
        assert!(InteractiveProviderId::new(prefixed.clone()).is_none());
        assert!(IsolatedProviderId::new(prefixed.clone()).is_none());
        assert!(
            HostedProviderAccountId::new(prefixed, HostedAccountRef::parse("wa_123").unwrap())
                .is_none()
        );
    }

    #[test]
    fn ascii_api_key_validation_is_locale_independent_and_redacted() {
        let valid = validate_ascii_api_key("  maple_AbC123!@#xyz\n\t").expect("valid key");
        assert_eq!(valid.len(), 18);
        assert_eq!(format!("{valid:?}"), "ValidatedSecretInput([REDACTED])");

        assert_eq!(
            validate_ascii_api_key("   \n\t "),
            Err(KeyValidationError::Empty)
        );
        assert_eq!(
            validate_ascii_api_key("short7!"),
            Err(KeyValidationError::TooShort)
        );
        assert_eq!(
            validate_ascii_api_key(&"a".repeat(MAX_API_KEY_BYTES + 1)),
            Err(KeyValidationError::TooLong)
        );
        assert_eq!(
            validate_ascii_api_key("key-non-ascii-é-123456"),
            Err(KeyValidationError::InvalidCharacters)
        );
        assert_eq!(
            validate_ascii_api_key("key-control-\u{0000}-123456"),
            Err(KeyValidationError::InvalidCharacters)
        );
    }

    #[test]
    fn onboarding_typestate_enforces_operator_expiry_and_credential_preservation() {
        let make_awaiting = || {
            let provider = ProviderInstanceId::parse("kitchen-maple").unwrap();
            OnboardingSession::<Starting>::new(
                "sess-1".into(),
                "alice".into(),
                provider,
                vec![ConnectionUse::AutonomousCoding],
                AuthMechanismKind::ApiKey,
                1_000,
                1_900,
            )
            .unwrap()
            .present_challenge(1_005)
        };

        // Wrong operator cannot complete or cancel.
        assert_eq!(
            make_awaiting()
                .begin_verification("bob", 1_010)
                .unwrap_err(),
            OnboardingTransitionError::OperatorMismatch
        );
        assert_eq!(
            make_awaiting().cancel("bob", 1_010).unwrap_err(),
            OnboardingTransitionError::OperatorMismatch
        );
        // Past expiry cannot verify.
        assert_eq!(
            make_awaiting()
                .begin_verification("alice", 1_900)
                .unwrap_err(),
            OnboardingTransitionError::Expired
        );

        let verifying = make_awaiting().begin_verification("alice", 1_020).unwrap();
        let failed = verifying.mark_verification_failed(
            VerificationFailure {
                failed_at: "2026-12-29T23:00:00Z".into(),
                credential_saved: false, // constructor forces true
                category: VerificationFailureCategory::ProxyOutage,
                message: "loopback proxy unreachable".into(),
            },
            Some(3),
            1_025,
        );
        let persisted: PersistedOnboardingSession = failed.into();
        let flat_json = serde_json::to_value(&persisted).unwrap();
        assert_eq!(flat_json["state"], "credential_saved_failed_verify");
        assert_eq!(flat_json["session_id"], "sess-1");
        assert_eq!(flat_json["saved_connection_revision"], 3);
        let roundtrip: PersistedOnboardingSession = serde_json::from_value(flat_json).unwrap();
        assert_eq!(roundtrip, persisted);
        let PersistedOnboardingSession::CredentialSavedFailedVerify(
            PersistedCredentialSavedFailedVerifySession {
                ref failure,
                saved_connection_revision,
                ..
            },
        ) = persisted
        else {
            panic!("expected CredentialSavedFailedVerify");
        };
        assert!(failure.credential_saved);
        assert!(!failure.category.suggests_reconnect());
        assert_eq!(saved_connection_revision, Some(3));

        // Past expiry cannot retry verification.
        assert_eq!(
            persisted
                .clone()
                .into_retryable_verification("alice")
                .unwrap()
                .retry_verification("alice", 1_900)
                .unwrap_err(),
            OnboardingTransitionError::Expired
        );

        // Retry verification without re-entering credentials.
        let retryable = persisted.into_retryable_verification("alice").unwrap();
        assert_eq!(retryable.saved_connection_revision(), Some(3));
        let retry = retryable.retry_verification("alice", 1_030).unwrap();
        let ready = retry.mark_verified(
            "2026-12-29T23:01:00Z".into(),
            Some("Personal".into()),
            1_035,
        );
        let ready_persisted: PersistedOnboardingSession = ready.into();
        assert_eq!(ready_persisted.state_name(), "ready");
        assert!(!ready_persisted.is_active());
    }

    #[test]
    fn derive_next_action_separates_auth_verification_usage_enrollment_and_host_mode() {
        assert_eq!(
            derive_next_action(
                ProviderHostMode::GhostKitchenRemote,
                CredentialOwner::HostedRunner,
                &InstallState::Ready {
                    adapter_version: None,
                    native_version: None
                },
                &AuthState::Missing,
                &VerificationState::NeverChecked,
                &UsageState::Unsupported { reason: None },
                &EnrollmentState::Disabled,
            ),
            NextProviderAction::ManageInGhostKitchen
        );

        // Saved credential + non-auth verification failure suggests RetryVerification, not Reconnect.
        let proxy_fail = VerificationState::Failed(VerificationFailure {
            failed_at: "2026-12-29T23:00:00Z".into(),
            credential_saved: true,
            category: VerificationFailureCategory::ProxyOutage,
            message: "proxy down".into(),
        });
        assert_eq!(
            derive_next_action(
                ProviderHostMode::LocalBuilder,
                CredentialOwner::IsolatedCook,
                &InstallState::Ready {
                    adapter_version: None,
                    native_version: None
                },
                &AuthState::Connected {
                    account_label: None,
                    auth_method: Some("api_key".into())
                },
                &proxy_fail,
                &UsageState::Unsupported { reason: None },
                &EnrollmentState::Disabled,
            ),
            NextProviderAction::RetryVerification
        );

        // Auth-expired verification failure suggests Reconnect.
        let auth_fail = VerificationState::Failed(VerificationFailure {
            failed_at: "2026-12-29T23:00:00Z".into(),
            credential_saved: true,
            category: VerificationFailureCategory::AuthExpired,
            message: "401 unauthorized".into(),
        });
        assert_eq!(
            derive_next_action(
                ProviderHostMode::LocalBuilder,
                CredentialOwner::IsolatedCook,
                &InstallState::Ready {
                    adapter_version: None,
                    native_version: None
                },
                &AuthState::Connected {
                    account_label: None,
                    auth_method: Some("api_key".into())
                },
                &auth_fail,
                &UsageState::Unsupported { reason: None },
                &EnrollmentState::Disabled,
            ),
            NextProviderAction::Reconnect
        );

        // Connected interactive provider with missing usage auth suggests ConnectUsage.
        assert_eq!(
            derive_next_action(
                ProviderHostMode::LocalBuilder,
                CredentialOwner::Operator,
                &InstallState::Ready {
                    adapter_version: None,
                    native_version: None
                },
                &AuthState::Connected {
                    account_label: Some("Personal".into()),
                    auth_method: Some("google".into())
                },
                &VerificationState::NeverChecked,
                &UsageState::NeedsAuthorization {
                    reason: "sign in for usage".into()
                },
                &EnrollmentState::Disabled,
            ),
            NextProviderAction::ConnectUsage
        );
    }

    #[test]
    fn shared_billing_dedup_requires_verified_provider_identity() {
        let base = |id: &str, evidence: BillingEvidence| AccountUsageReport {
            report_id: id.into(),
            source_id: "maple".into(),
            source_label: "Maple".into(),
            provider: Some("maple".into()),
            account_label: None,
            plan_label: Some("Max".into()),
            billing_scope: BillingScope::Subscription,
            billing_evidence: evidence,
            observed_at: None,
            fetched_at: None,
            successful_at: None,
            windows: Vec::new(),
            balances: Vec::new(),
            details: Vec::new(),
            is_stale: false,
        };
        let a = base(
            "r1",
            BillingEvidence::VerifiedProviderIdentity {
                provider_account_id: "acct-1".into(),
            },
        );
        let b = base(
            "r2",
            BillingEvidence::VerifiedProviderIdentity {
                provider_account_id: "acct-1".into(),
            },
        );
        let unknown = base("r3", BillingEvidence::Unknown);
        assert!(a.shares_billing_account_with(&b));
        assert!(!a.shares_billing_account_with(&unknown));
        assert!(!unknown.shares_billing_account_with(&unknown));
    }

    #[test]
    fn default_replacement_behavior_honestly_discloses_in_place_without_staging_broker() {
        assert!(matches!(
            default_replacement_behavior_for(
                CredentialOwner::IsolatedCook,
                AuthMechanismKind::ApiKey
            ),
            ReplacementBehavior::InPlaceReplacementRequired(_)
        ));
        assert!(matches!(
            default_replacement_behavior_for(
                CredentialOwner::Operator,
                AuthMechanismKind::BrowserCallback
            ),
            ReplacementBehavior::InPlaceReplacementRequired(_)
        ));
        let staged =
            ReplacementBehavior::StagedVerifiedBeforeActivate(StagedReplacementCapability {
                broker_name: "test-broker".to_owned(),
            });
        let wire = serde_json::to_value(&staged).unwrap();
        assert_eq!(wire["mode"], "staged_verified_before_activate");
        assert_eq!(wire["broker_name"], "test-broker");
    }
}
