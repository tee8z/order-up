//! order up runtime configuration, scheduling limits, and `projects.toml` target registry.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

pub use crate::dreams::TargetDreamsConfig;
use crate::forge::{Forge, GitHubForge};
pub use crate::git_queue::{
    AutoMergeBounds, LandStrategy, MergeMode, MergePolicy, DEFAULT_AUTO_MERGE_EXCLUDE_PATHS,
};
pub use crate::nightly::TargetNightlyConfig;
pub use crate::pr_advance::TargetPrAdvanceConfig;
pub use crate::scorers::TargetScorersConfig;
pub use crate::workflow_proposals::TargetWorkflowProposalsConfig;
use crate::{OrderUpError, Result};

/// Runtime execution substrate for `order-up-server` and `order-up-controller`.
///
/// - `Local` (default): single-box Linux host using local `lab-gate`, systemd user units,
///   and `sudo -u order-up-expo` (`builder`).
/// - `Remote`: rootless container / hosted Paseo daemon sidecar (`NoNewPrivileges=true`),
///   using remote agents/CI verification and PVC-local state without systemd or `sudo`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum RuntimeMode {
    #[default]
    Local,
    Remote,
}

impl RuntimeMode {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Local => "local",
            Self::Remote => "remote",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "local" => Some(Self::Local),
            "remote" | "cloud" => Some(Self::Remote),
            _ => None,
        }
    }
}

/// Scheduling limits from `config.json`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Limits {
    #[serde(default = "default_max_coding_sessions")]
    pub max_coding_sessions: u64,
    #[serde(default = "unlimited")]
    pub max_daily_starts: u64,
    #[serde(default = "unlimited")]
    pub max_open_prs: u64,
    #[serde(default = "default_max_attempts")]
    pub max_attempts: u64,
    #[serde(default = "default_max_setup_failures")]
    pub max_setup_failures: u32,
    /// Raw attempt bound of the active coder runtime. The controller and
    /// server derive it at startup; it never comes from `config.json`.
    #[serde(skip)]
    pub attempt_ceiling: crate::model::AttemptCeiling,
}

// Hardware (pod/host memory and cluster autoscaling) bounds concurrent coders;
// an explicit smaller `max_coding_sessions` still opts into a software cap.
const fn default_max_coding_sessions() -> u64 {
    Limits::UNLIMITED
}
// Preserve the numeric configuration and Flow API. An explicit smaller cap
// opts in, while older installations can select the same value during rollout.
const fn unlimited() -> u64 {
    Limits::UNLIMITED
}
const fn default_max_setup_failures() -> u32 {
    3
}
const fn default_max_attempts() -> u64 {
    3
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            max_coding_sessions: default_max_coding_sessions(),
            max_daily_starts: unlimited(),
            max_open_prs: unlimited(),
            max_attempts: default_max_attempts(),
            max_setup_failures: default_max_setup_failures(),
            attempt_ceiling: crate::model::AttemptCeiling::Unbounded,
        }
    }
}

impl Limits {
    /// Largest safe JavaScript integer, also accepted by the Paseo Flow schema.
    pub const UNLIMITED: u64 = (1 << 53) - 1;

    /// Explicit concurrent coding-session cap, or `None` when unlimited (the default).
    pub fn coding_session_cap(&self) -> Option<u64> {
        (self.max_coding_sessions < Self::UNLIMITED).then_some(self.max_coding_sessions)
    }

    pub fn daily_start_cap(&self) -> Option<u64> {
        (self.max_daily_starts < Self::UNLIMITED).then_some(self.max_daily_starts)
    }

    pub fn open_pr_cap(&self) -> Option<u64> {
        (self.max_open_prs < Self::UNLIMITED).then_some(self.max_open_prs)
    }

    pub fn validate(&self) -> Result<()> {
        if self.max_coding_sessions < 1
            || self.max_daily_starts < 1
            || self.max_open_prs < 1
            || self.max_attempts < 1
            || self.max_setup_failures < 1
        {
            return Err(OrderUpError::Config(
                "Invalid order up scheduling limits".to_owned(),
            ));
        }
        Ok(())
    }
}

/// Maximum length of a short host display alias (e.g., `"lab"`, `"work"`).
pub const MAX_HOST_ALIAS_LEN: usize = 32;

/// Normalizes a short host display alias for Paseo sidebars and web headers.
///
/// Trims surrounding whitespace, collapses runs of internal whitespace to single spaces,
/// rejects control characters, and caps length at [`MAX_HOST_ALIAS_LEN`] characters.
pub fn normalize_host_alias(raw: &str) -> Option<String> {
    if raw.chars().any(char::is_control) {
        return None;
    }
    let collapsed = raw.split_whitespace().collect::<Vec<_>>().join(" ");
    if collapsed.is_empty() {
        return None;
    }
    let clipped: String = collapsed.chars().take(MAX_HOST_ALIAS_LEN).collect();
    let trimmed = clipped.trim();
    if trimmed.is_empty() {
        None
    } else {
        Some(trimmed.to_owned())
    }
}

/// Subset of `~/.config/paseo-lific-kitchen/config.json` needed by read services.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct OrderUpConfig {
    pub state: PathBuf,
    #[serde(default)]
    pub owner: Option<String>,
    #[serde(default)]
    pub lific_url: Option<String>,
    #[serde(default)]
    pub host_alias: Option<String>,
    #[serde(default)]
    pub public_url: Option<String>,
    #[serde(default)]
    pub limits: Limits,
    #[serde(default)]
    pub live_environments: Vec<String>,
    #[serde(default)]
    pub report_project: Option<String>,
    #[serde(default)]
    pub report_project_label: Option<String>,
}

impl OrderUpConfig {
    pub fn from_json_str(raw: &str) -> Result<Self> {
        let cfg: Self = serde_json::from_str(raw)
            .map_err(|e| OrderUpError::Config(format!("invalid order up config JSON: {e}")))?;
        cfg.limits.validate()?;
        Ok(cfg)
    }

    pub fn from_file(path: &Path) -> Result<Self> {
        let raw = std::fs::read_to_string(path).map_err(|e| {
            OrderUpError::Config(format!("cannot read config {}: {e}", path.display()))
        })?;
        Self::from_json_str(&raw)
    }
}

/// GitHub pull request merge strategy used by the Land Queue.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum MergeMethod {
    Squash,
    Merge,
    Rebase,
}

impl MergeMethod {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Squash => "squash",
            Self::Merge => "merge",
            Self::Rebase => "rebase",
        }
    }

    pub const fn as_gh_flag(self) -> &'static str {
        match self {
            Self::Squash => "--squash",
            Self::Merge => "--merge",
            Self::Rebase => "--rebase",
        }
    }
}

/// The complete diff allowed for a pinned policy review.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum PolicyReviewScope {
    #[default]
    Policy,
    DoctestCi,
    /// In-place edits to the cook provider registry or launcher Nix, with an
    /// optional edit to `tests/order-up-provider-registry-vm.nix`.
    CookNix,
    /// Regular `100644` changes to `nix/**/*.nix` and in-place edits to
    /// `flake.nix` or `flake.lock`, optionally paired with regular `100644`
    /// changes to unprotected files.
    NixModules,
}

impl PolicyReviewScope {
    fn is_default(&self) -> bool {
        *self == Self::default()
    }
}

/// One operator-reviewed CI policy update, scoped to a single enrolled target.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PolicyReview {
    pub pr: u64,
    pub base: String,
    pub head: String,
    #[serde(default, skip_serializing_if = "PolicyReviewScope::is_default")]
    pub scope: PolicyReviewScope,
}

impl PolicyReview {
    pub fn validate(&self) -> Result<()> {
        let full_sha = |s: &str| {
            s.len() == 40
                && s.bytes()
                    .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
        };
        if self.pr == 0 || self.base == self.head || !full_sha(&self.base) || !full_sha(&self.head)
        {
            return Err(OrderUpError::Config(
                "policy_review requires a positive PR number and distinct full lowercase base and head SHAs".into()
            ));
        }
        Ok(())
    }

    pub fn matches(&self, pr: u64, base: &str, head: &str) -> bool {
        self.validate().is_ok() && self.pr == pr && self.base == base && self.head == head
    }
}

/// Longest accepted GitHub Actions check (job) name.
const MAX_ACTIONS_CHECK_NAME_LEN: usize = 256;

fn is_valid_actions_check_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= MAX_ACTIONS_CHECK_NAME_LEN
        && name.trim() == name
        && !name.chars().any(char::is_control)
}

/// GitHub Actions checks that must pass on the exact candidate revision.
///
/// `skipped` never satisfies a check unless that check is listed in `allow_skipped`
/// (for workflow jobs that are conditional by design), and even then only when no
/// other check on the same revision failed. Accepts either a plain list of check
/// names or a `{ checks = [...], allow_skipped = [...] }` table.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "RawRequiredActionsChecks")]
pub struct RequiredActionsChecks {
    pub checks: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub allow_skipped: Vec<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawActionsChecksTable {
    checks: Vec<String>,
    #[serde(default)]
    allow_skipped: Vec<String>,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum RawRequiredActionsChecks {
    Names(Vec<String>),
    Table(RawActionsChecksTable),
}

impl TryFrom<RawRequiredActionsChecks> for RequiredActionsChecks {
    type Error = OrderUpError;

    fn try_from(raw: RawRequiredActionsChecks) -> Result<Self> {
        let checks = match raw {
            RawRequiredActionsChecks::Names(checks) => Self {
                checks,
                allow_skipped: Vec::new(),
            },
            RawRequiredActionsChecks::Table(table) => Self {
                checks: table.checks,
                allow_skipped: table.allow_skipped,
            },
        };
        checks.validate()?;
        Ok(checks)
    }
}

impl RequiredActionsChecks {
    /// Require at least one exact, distinct check name; skipped allowances must name required checks.
    pub fn validate(&self) -> Result<()> {
        let invalid =
            |detail: &str| OrderUpError::Config(format!("required Actions checks {detail}"));
        if self.checks.is_empty() {
            return Err(invalid("must list at least one check name"));
        }
        let mut seen = std::collections::BTreeSet::new();
        for name in &self.checks {
            if !is_valid_actions_check_name(name) {
                return Err(invalid("require exact, nonempty check names"));
            }
            if !seen.insert(name.as_str()) {
                return Err(invalid(&format!("list {name:?} more than once")));
            }
        }
        let mut allowed = std::collections::BTreeSet::new();
        for name in &self.allow_skipped {
            if !seen.contains(name.as_str()) || !allowed.insert(name.as_str()) {
                return Err(invalid(&format!(
                    "may allow skipped {name:?} only once and only for a listed check"
                )));
            }
        }
        Ok(())
    }

    /// Whether `skipped` is an accepted conclusion for this conditional check.
    pub fn allows_skipped(&self, name: &str) -> bool {
        self.allow_skipped.iter().any(|allowed| allowed == name)
    }
}

/// Controller-wide `remote_ci_required_actions_check`: one legacy check name required
/// for every repository, or required checks keyed by `owner/repository`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum ActionsCheckGate {
    Every(String),
    PerRepository(BTreeMap<String, RequiredActionsChecks>),
}

impl From<&str> for ActionsCheckGate {
    fn from(name: &str) -> Self {
        Self::Every(name.to_owned())
    }
}

impl ActionsCheckGate {
    pub fn validate(&self) -> Result<()> {
        match self {
            Self::Every(name) if is_valid_actions_check_name(name) => Ok(()),
            Self::Every(_) => Err(OrderUpError::Config(
                "remote_ci_required_actions_check requires an exact, nonempty job name".into(),
            )),
            Self::PerRepository(repos) => {
                if repos.is_empty() {
                    return Err(OrderUpError::Config(
                        "remote_ci_required_actions_check must name at least one repository".into(),
                    ));
                }
                let mut seen = std::collections::BTreeSet::new();
                for (repository, checks) in repos {
                    if !is_valid_repository(repository)
                        || !seen.insert(repository.to_ascii_lowercase())
                    {
                        return Err(OrderUpError::Config(format!(
                            "remote_ci_required_actions_check has an invalid or duplicate repository: {repository}"
                        )));
                    }
                    checks.validate()?;
                }
                Ok(())
            }
        }
    }

    /// Checks this gate requires for `repository` (GitHub names compare case-insensitively).
    pub fn for_repository(&self, repository: &str) -> Option<RequiredActionsChecks> {
        match self {
            Self::Every(name) => Some(RequiredActionsChecks {
                checks: vec![name.clone()],
                allow_skipped: Vec::new(),
            }),
            Self::PerRepository(repos) => repos
                .iter()
                .find(|(key, _)| key.eq_ignore_ascii_case(repository))
                .map(|(_, checks)| checks.clone()),
        }
    }
}

/// Ordered repository data sensitivity tier used to correlate target repos
/// with provider subscription terms (`public < private < confidential`).
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize, Default,
)]
#[serde(rename_all = "lowercase")]
pub enum DataTier {
    /// Public / open-source repositories where broad consumer model terms are acceptable.
    Public,
    /// Private repositories (default fail-closed tier when omitted from `projects.toml`).
    #[default]
    Private,
    /// Customer/partner confidential or regulated repositories requiring TEE or verified Enterprise/ZDR terms.
    Confidential,
}

impl DataTier {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Public => "public",
            Self::Private => "private",
            Self::Confidential => "confidential",
        }
    }

    /// Returns `true` when a provider cleared up to `self` may handle a target
    /// classified at `required`.
    pub const fn allows(self, required: Self) -> bool {
        (self as u8) >= (required as u8)
    }
}

impl std::fmt::Display for DataTier {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

const fn default_auto_open_pr() -> bool {
    true
}

/// One enrolled repository entry in `projects.toml`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TargetProfile {
    pub name: String,
    pub project: String,
    pub repository: String,
    pub branch: String,
    #[serde(default)]
    pub status_context: Option<String>,
    pub deployment: String,
    /// Optional out-of-tree stage manifest path relative to the reviewed data dir
    /// (e.g. `manifests/example.toml`), used only when the repository base commit
    /// contains no in-tree `.order-up.toml` / `.orderup.toml` / `.kitchen.toml`.
    #[serde(default)]
    pub manifest: Option<String>,
    /// Append DCO `Signed-off-by:` trailers on controller commits and Land Queue rebases.
    #[serde(default)]
    pub signoff: bool,
    /// Optional merge strategy override for Land Queue merges (defaults to `squash`).
    #[serde(default)]
    pub merge_method: Option<MergeMethod>,
    #[serde(default)]
    pub merge: MergePolicy,
    /// Allow edits to the existing regular root AGENTS.md in reviewed pull requests.
    #[serde(default)]
    pub allow_root_agents_md_edits: bool,
    /// Post the passing independent agent review summary as a GitHub PR comment on publication.
    #[serde(default)]
    pub post_review_comment: bool,
    /// Automatically promote verified + independently reviewed runs straight to an Open
    /// (ready for review) PR, skipping the legacy manual `stage = "ready"` pause.
    /// Set `false` to preserve the manual `ready` pause and draft-only publication.
    #[serde(default = "default_auto_open_pr")]
    pub auto_open_pr: bool,
    /// Set only in the trusted registry after reviewing both policies.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub policy_review: Option<PolicyReview>,
    /// GitHub Actions checks this target requires on the exact candidate revision,
    /// overriding the controller's `remote_ci_required_actions_check` for its repository.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub required_actions_checks: Option<RequiredActionsChecks>,
    /// Advisory lesson areas, keyed by name in deterministic match order.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub areas: LessonAreas,
    /// Scheduled automatic skill consolidation ("dreams") policy for this target.
    /// Enabled by default (24h cadence, min 3 unconsolidated lessons, limit 100).
    #[serde(default)]
    pub dreams: TargetDreamsConfig,
    /// Nightly sweep policy for this target (opt-in `auto_regression_fix`, default off).
    #[serde(default)]
    pub nightly: TargetNightlyConfig,
    /// Open-PR advancement policy for this target (bounded owner-review `auto_revise_on_owner_changes`, default on).
    #[serde(default)]
    pub pr_advance: TargetPrAdvanceConfig,
    /// Optional non-blocking sampled post-run quality scorer policy (`LAB-114`).
    /// Disabled by default so targets opt in explicitly for shadow scoring.
    #[serde(default)]
    pub scorers: TargetScorersConfig,
    /// Opt-in owner-authorized workflow proposal policy (strictly disabled by default).
    #[serde(default)]
    pub workflow_proposals: TargetWorkflowProposalsConfig,
    /// Opt-in post-staging-deploy failure -> draft revert PR policy.
    /// Disabled by default; never auto-merges or triggers production rollbacks.
    #[serde(default)]
    pub post_staging_revert: PostStagingRevertConfig,
    /// Data sensitivity tier for correlating targets with provider subscription
    /// terms (`public` < `private` < `confidential`; defaults fail-closed to `private`).
    #[serde(default)]
    pub data_tier: DataTier,
}

const fn default_post_staging_revert_max_age_hours() -> u32 {
    24
}

const fn default_post_staging_revert_cooldown_hours() -> u32 {
    4
}

/// Opt-in per-target policy allowing Order Up to open a clean **draft** revert PR
/// when a configured `post-staging-deploy` verification fails on a newly landed change.
///
/// Hard boundary: draft PRs only — never auto-merges and never triggers production
/// rollbacks or release workflows.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PostStagingRevertConfig {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default = "default_post_staging_revert_max_age_hours")]
    pub max_age_hours: u32,
    #[serde(default = "default_post_staging_revert_cooldown_hours")]
    pub cooldown_hours: u32,
}

impl Default for PostStagingRevertConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            max_age_hours: default_post_staging_revert_max_age_hours(),
            cooldown_hours: default_post_staging_revert_cooldown_hours(),
        }
    }
}

impl PostStagingRevertConfig {
    pub fn validate(&self) -> Result<()> {
        if !(1..=168).contains(&self.max_age_hours) {
            return Err(OrderUpError::Config(
                "post_staging_revert.max_age_hours must be between 1 and 168".to_owned(),
            ));
        }
        if !(1..=168).contains(&self.cooldown_hours) {
            return Err(OrderUpError::Config(
                "post_staging_revert.cooldown_hours must be between 1 and 168".to_owned(),
            ));
        }
        Ok(())
    }
}

impl TargetProfile {
    /// An explicit Git remote selects the branch-only workflow without a PR.
    pub fn uses_git_queue(&self) -> bool {
        self.merge.land == LandStrategy::FastForward && self.merge.remote.is_some()
    }

    pub fn git_remote(&self) -> String {
        self.merge
            .remote
            .clone()
            .unwrap_or_else(|| format!("https://github.com/{}.git", self.repository))
    }

    /// Trusted forge this target publishes pull requests to.
    ///
    /// Defaults to hosted GitHub when `merge.remote` is unset (matching `git_remote()`),
    /// classifies the configured forge host when `merge.remote` names an HTTP(S)/SSH forge,
    /// and resolves to [`Forge::Local`] when no trusted forge authority can be established
    /// (e.g. local filesystem remotes), forcing callers to require durable run provenance.
    pub fn forge(&self) -> Forge {
        match self
            .merge
            .remote
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            Some(remote) => Forge::from_git_remote(remote),
            None => Forge::GitHub(GitHubForge::dotcom()),
        }
    }

    /// Trusted lowercase forge authority (`host[:port]`) for PR/MR URL provenance, or
    /// `None` for [`Forge::Local`] targets. Prefer [`TargetProfile::forge`].
    pub fn trusted_forge_authority(&self) -> Option<String> {
        self.forge().authority().map(ToString::to_string)
    }

    pub fn effective_status_context(&self) -> Option<&str> {
        self.status_context.as_deref().filter(|s| !s.is_empty())
    }

    pub fn effective_merge_method(&self) -> MergeMethod {
        self.merge_method.unwrap_or(MergeMethod::Squash)
    }

    /// Canonical JSON SHA-256 digest matching `order_up_verifier::projects::digest`.
    /// Optional fields at their defaults are omitted so existing target digests stay unchanged.
    pub fn digest(&self) -> String {
        let mut map: BTreeMap<&str, serde_json::Value> = BTreeMap::new();
        map.insert("branch", serde_json::Value::String(self.branch.clone()));
        map.insert(
            "deployment",
            serde_json::Value::String(self.deployment.clone()),
        );
        map.insert("name", serde_json::Value::String(self.name.clone()));
        map.insert("project", serde_json::Value::String(self.project.clone()));
        map.insert(
            "repository",
            serde_json::Value::String(self.repository.clone()),
        );
        if let Some(ctx) = self.effective_status_context() {
            map.insert("status_context", serde_json::Value::String(ctx.to_owned()));
        }
        if let Some(manifest) = self.manifest.as_deref().filter(|s| !s.is_empty()) {
            map.insert("manifest", serde_json::Value::String(manifest.to_owned()));
        }
        if self.merge != MergePolicy::default() {
            map.insert("merge", serde_json::json!(&self.merge));
        }
        if let Some(method) = self.merge_method {
            map.insert(
                "merge_method",
                serde_json::Value::String(method.as_str().to_owned()),
            );
        }
        if self.signoff {
            map.insert("signoff", serde_json::Value::Bool(true));
        }
        if let Some(review) = &self.policy_review {
            map.insert("policy_review", serde_json::json!(review));
        }
        if self.allow_root_agents_md_edits {
            map.insert("allow_root_agents_md_edits", serde_json::Value::Bool(true));
        }
        if self.post_review_comment {
            map.insert("post_review_comment", serde_json::Value::Bool(true));
        }
        if !self.auto_open_pr {
            map.insert("auto_open_pr", serde_json::Value::Bool(false));
        }
        if let Some(checks) = &self.required_actions_checks {
            map.insert("required_actions_checks", serde_json::json!(checks));
        }
        if self.workflow_proposals != TargetWorkflowProposalsConfig::default() {
            map.insert(
                "workflow_proposals",
                serde_json::json!(&self.workflow_proposals),
            );
        }
        let mut canonical = String::new();
        write_canonical_json_object(&mut canonical, &map);
        hex::encode(Sha256::digest(canonical.as_bytes()))
    }

    pub fn validate(&self, key: &str) -> Result<()> {
        self.merge.validate()?;
        if self.allow_root_agents_md_edits && self.merge.land != LandStrategy::Forge {
            return Err(OrderUpError::Config(
                "allow_root_agents_md_edits requires forge pull requests".into(),
            ));
        }
        if let Some(review) = &self.policy_review {
            review.validate()?;
        }
        if let Some(checks) = &self.required_actions_checks {
            checks.validate()?;
        }
        validate_lesson_areas(&self.areas)?;
        self.dreams.validate()?;
        self.nightly.validate()?;
        self.pr_advance.validate()?;
        self.scorers.validate()?;
        self.workflow_proposals
            .validate()
            .map_err(|err| OrderUpError::Config(err.to_string()))?;
        self.post_staging_revert.validate()?;
        if !is_valid_target_id(key) {
            return Err(OrderUpError::Config(format!(
                "Invalid project target ID: {key}"
            )));
        }
        if !is_valid_project_id(&self.project) {
            return Err(OrderUpError::Config(
                "Lific project identifiers allow at most five letters or digits".to_owned(),
            ));
        }
        if !is_valid_repository(&self.repository) {
            return Err(OrderUpError::Config(format!(
                "Invalid repository: {}",
                self.repository
            )));
        }
        for (field, value) in [
            ("name", &self.name),
            ("branch", &self.branch),
            ("deployment", &self.deployment),
        ] {
            if value.is_empty() {
                return Err(OrderUpError::Config(format!(
                    "Target {key} field {field} must be non-empty"
                )));
            }
        }
        if let Some(ctx) = &self.status_context {
            if ctx.is_empty() {
                return Err(OrderUpError::Config(format!(
                    "Target {key} field status_context must be non-empty when set"
                )));
            }
        }
        if let Some(manifest) = &self.manifest {
            if !is_valid_manifest_rel_path(manifest) {
                return Err(OrderUpError::Config(format!(
                    "Target {key} field manifest must be a safe relative .toml path: {manifest}"
                )));
            }
        }
        Ok(())
    }
}

/// Validated `projects.toml` version 2 registry.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct ProjectRegistry {
    pub targets: BTreeMap<String, TargetProfile>,
}

#[derive(Deserialize)]
struct RawProjectsFile {
    version: u64,
    targets: BTreeMap<String, toml::Table>,
}

impl ProjectRegistry {
    pub fn from_toml_str(raw: &str) -> Result<Self> {
        let parsed: RawProjectsFile = toml::from_str(raw)
            .map_err(|e| OrderUpError::Config(format!("invalid projects.toml: {e}")))?;
        if parsed.version != 2 {
            return Err(OrderUpError::Config(
                "Unsupported order up project registry".to_owned(),
            ));
        }
        let mut targets = BTreeMap::new();
        for (key, mut fields) in parsed.targets {
            let merge = MergePolicy::take_from_target(&mut fields)?;
            let mut profile: TargetProfile = toml::Value::Table(fields)
                .try_into()
                .map_err(|e| OrderUpError::Config(format!("Invalid target {key}: {e}")))?;
            profile.merge = merge;
            profile.validate(&key)?;
            targets.insert(key, profile);
        }
        Ok(Self { targets })
    }

    pub fn from_file(path: &Path) -> Result<Self> {
        let raw = std::fs::read_to_string(path).map_err(|e| {
            OrderUpError::Config(format!("cannot read projects.toml {}: {e}", path.display()))
        })?;
        Self::from_toml_str(&raw)
    }
}

/// Repository-relative globs for each named lesson area.
pub type LessonAreas = BTreeMap<String, Vec<String>>;

/// Shared by the controller and verifier registry readers.
pub fn validate_lesson_areas(areas: &LessonAreas) -> Result<()> {
    for (name, patterns) in areas {
        if !is_valid_target_id(name) || patterns.is_empty() {
            return Err(OrderUpError::Config(format!("Invalid lesson area `{name}`: expected a target-style name and at least one path glob")));
        }
        for pattern in patterns {
            if pattern.trim() != pattern
                || pattern.contains(['\\', ':'])
                || pattern
                    .split('/')
                    .any(|part| matches!(part, "" | "." | ".."))
            {
                return Err(OrderUpError::Config(format!(
                    "Invalid repository-relative glob `{pattern}` for area `{name}`"
                )));
            }
        }
    }
    Ok(())
}

/// `[a-z][a-z0-9-]{0,47}`
fn is_valid_target_id(key: &str) -> bool {
    let bytes = key.as_bytes();
    if bytes.is_empty() || bytes.len() > 48 {
        return false;
    }
    bytes[0].is_ascii_lowercase()
        && bytes[1..]
            .iter()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || *b == b'-')
}

/// `[A-Z][A-Z0-9]{0,4}`
fn is_valid_project_id(project: &str) -> bool {
    let bytes = project.as_bytes();
    if bytes.is_empty() || bytes.len() > 5 {
        return false;
    }
    bytes[0].is_ascii_uppercase()
        && bytes[1..]
            .iter()
            .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit())
}

/// `[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+`
fn is_valid_repository(repo: &str) -> bool {
    let Some((owner, name)) = repo.split_once('/') else {
        return false;
    };
    if owner.is_empty() || name.is_empty() || name.contains('/') {
        return false;
    }
    let valid_part = |s: &str| {
        s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.' | b'-'))
    };
    valid_part(owner) && valid_part(name)
}

/// Safe relative `.toml` manifest path under the reviewed kitchen data dir.
pub fn is_valid_manifest_rel_path(path: &str) -> bool {
    if path.is_empty()
        || path.len() > 128
        || path.starts_with('/')
        || path.ends_with('/')
        || !path.ends_with(".toml")
    {
        return false;
    }
    if !path
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.' | b'-' | b'/'))
    {
        return false;
    }
    path.split('/')
        .all(|seg| !seg.is_empty() && seg != "." && seg != "..")
}

/// Canonical JSON serializer matching Python `json.dumps(..., ensure_ascii=True, separators=(",", ":"), sort_keys=True)`
/// and `order_up_verifier::projects::digest` so non-ASCII target names (e.g. `·`) hash identically.
fn write_canonical_json_object(out: &mut String, map: &BTreeMap<&str, serde_json::Value>) {
    out.push('{');
    for (idx, (k, v)) in map.iter().enumerate() {
        if idx > 0 {
            out.push(',');
        }
        write_python_ascii_json_string(out, k);
        out.push(':');
        write_canonical_json_value(out, v);
    }
    out.push('}');
}

fn write_canonical_json_value(out: &mut String, value: &serde_json::Value) {
    match value {
        serde_json::Value::Null => out.push_str("null"),
        serde_json::Value::Bool(b) => out.push_str(if *b { "true" } else { "false" }),
        serde_json::Value::Number(n) => out.push_str(&n.to_string()),
        serde_json::Value::String(s) => write_python_ascii_json_string(out, s),
        serde_json::Value::Array(items) => {
            out.push('[');
            for (idx, item) in items.iter().enumerate() {
                if idx > 0 {
                    out.push(',');
                }
                write_canonical_json_value(out, item);
            }
            out.push(']');
        }
        serde_json::Value::Object(map) => {
            let sorted: BTreeMap<&str, &serde_json::Value> =
                map.iter().map(|(k, v)| (k.as_str(), v)).collect();
            out.push('{');
            for (idx, (k, v)) in sorted.into_iter().enumerate() {
                if idx > 0 {
                    out.push(',');
                }
                write_python_ascii_json_string(out, k);
                out.push(':');
                write_canonical_json_value(out, v);
            }
            out.push('}');
        }
    }
}

fn write_python_ascii_json_string(out: &mut String, s: &str) {
    out.push('"');
    for ch in s.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\x08' => out.push_str("\\b"),
            '\x0c' => out.push_str("\\f"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => {
                out.push_str(&format!("\\u{:04x}", c as u32));
            }
            c if c.is_ascii() => out.push(c),
            c => {
                let mut buf = [0u16; 2];
                for unit in c.encode_utf16(&mut buf) {
                    out.push_str(&format!("\\u{unit:04x}"));
                }
            }
        }
    }
    out.push('"');
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_projects_toml_and_matches_digest() {
        let raw = r#"
version = 2

[targets.demo]
name = "Demo"
project = "DEMO"
repository = "example/demo"
branch = "main"
status_context = "local-gate"
deployment = "Staging"
"#;
        let reg = ProjectRegistry::from_toml_str(raw).unwrap();
        assert_eq!(reg.targets.len(), 1);
        let demo = &reg.targets["demo"];
        assert_eq!(demo.project, "DEMO");
        assert_eq!(demo.effective_status_context(), Some("local-gate"));
        assert_eq!(demo.effective_merge_method(), MergeMethod::Squash);
        assert_eq!(demo.digest().len(), 64);
    }

    #[test]
    fn landing_defaults_and_explicit_policy_are_bound_to_the_profile() {
        let read = |settings: &str| {
            ProjectRegistry::from_toml_str(&format!(
                r#"
version = 2
[targets.demo]
name = "Demo"
project = "DEMO"
repository = "example/demo"
branch = "main"
deployment = "Manual"
{settings}
"#
            ))
            .map(|mut registry| registry.targets.remove("demo").unwrap())
        };
        let default = read("").unwrap();
        assert_eq!(default.merge.mode, MergeMode::Manual);
        assert_eq!(default.merge.land, LandStrategy::Forge);
        assert_eq!(
            default.digest(),
            read("land='forge'\nmerge='manual'").unwrap().digest()
        );
        let review = read("merge='review'").unwrap();
        assert_ne!(default.digest(), review.digest());
        assert!(!review.uses_git_queue());
        let branch = read("land='fast-forward'\nremote='/srv/demo'").unwrap();
        assert!(branch.uses_git_queue());
        assert_ne!(default.digest(), branch.digest());
        for bad in [
            "merge='off'",
            "land='squash'",
            "merge='approval'",
            "approvers=['person:a']",
            "merge='approval'\napprovers=['owner']",
            "land='fast-forward'\nworker='relative'",
            "land='fast-forward'\nremote='https://key@github.com/example/demo'",
            "remote='/srv/demo'",
        ] {
            assert!(read(bad).is_err(), "unexpectedly accepted {bad}");
        }
    }

    #[test]
    fn parses_optional_external_repo_target_fields_and_rejects_bad_manifest_paths() {
        let raw = r#"
version = 2

[targets.ext]
name = "External Repo"
project = "EXT"
repository = "acme/widget"
branch = "main"
deployment = "Manual rollout."
manifest = "manifests/widget.toml"
signoff = true
merge_method = "rebase"
post_review_comment = true
"#;
        let reg = ProjectRegistry::from_toml_str(raw).unwrap();
        let ext = &reg.targets["ext"];
        assert_eq!(ext.effective_status_context(), None);
        assert_eq!(ext.manifest.as_deref(), Some("manifests/widget.toml"));
        assert!(ext.signoff);
        assert_eq!(ext.effective_merge_method(), MergeMethod::Rebase);
        assert!(ext.post_review_comment);
        assert!(ext.auto_open_pr);

        let manual =
            ProjectRegistry::from_toml_str(&format!("{raw}auto_open_pr = false\n")).unwrap();
        assert!(!manual.targets["ext"].auto_open_pr);
        assert_ne!(manual.targets["ext"].digest(), ext.digest());
        let explicit_true =
            ProjectRegistry::from_toml_str(&format!("{raw}auto_open_pr = true\n")).unwrap();
        assert!(explicit_true.targets["ext"].auto_open_pr);
        assert_eq!(explicit_true.targets["ext"].digest(), ext.digest());

        // Path traversal and non-toml manifest paths are rejected.
        assert!(!is_valid_manifest_rel_path("../secret.toml"));
        assert!(!is_valid_manifest_rel_path("/etc/manifest.toml"));
        assert!(!is_valid_manifest_rel_path("manifests/bad.json"));
        assert!(is_valid_manifest_rel_path("manifests/widget.toml"));
    }

    #[test]
    fn required_actions_checks_keep_legacy_digests_and_reject_ambiguous_policies() {
        let read = |settings: &str| {
            ProjectRegistry::from_toml_str(&format!(
                r#"
version = 2
[targets.demo]
name = "Demo"
project = "DEMO"
repository = "example/demo"
branch = "main"
deployment = "Manual"
{settings}
"#
            ))
            .map(|mut registry| registry.targets.remove("demo").unwrap())
        };
        let legacy = read("").unwrap();
        assert_eq!(legacy.required_actions_checks, None);
        let canonical = r#"{"branch":"main","deployment":"Manual","name":"Demo","project":"DEMO","repository":"example/demo"}"#;
        assert_eq!(
            legacy.digest(),
            hex::encode(Sha256::digest(canonical.as_bytes()))
        );

        let list =
            read(r#"required_actions_checks = ["test", "build (admin)", "build (web)"]"#).unwrap();
        let checks = list.required_actions_checks.clone().unwrap();
        assert_eq!(checks.checks, ["test", "build (admin)", "build (web)"]);
        assert!(!checks.allows_skipped("test"));
        assert_ne!(list.digest(), legacy.digest());
        let table = read(
            r#"required_actions_checks = { checks = ["test", "build (admin)", "build (web)"] }"#,
        )
        .unwrap();
        assert_eq!(table.digest(), list.digest());
        let conditional = read(
            r#"required_actions_checks = { checks = ["test", "e2e"], allow_skipped = ["e2e"] }"#,
        )
        .unwrap();
        assert!(conditional
            .required_actions_checks
            .as_ref()
            .unwrap()
            .allows_skipped("e2e"));
        assert_ne!(conditional.digest(), list.digest());

        for bad in [
            "required_actions_checks = []",
            r#"required_actions_checks = [""]"#,
            r#"required_actions_checks = [" test"]"#,
            r#"required_actions_checks = ["test", "test"]"#,
            r#"required_actions_checks = { checks = ["test"], allow_skipped = ["other"] }"#,
            r#"required_actions_checks = { checks = ["test"], reject_skipped = false }"#,
            r#"required_actions_checks = "test""#,
        ] {
            assert!(read(bad).is_err(), "unexpectedly accepted {bad}");
        }
    }

    #[test]
    fn actions_check_gate_accepts_legacy_name_or_per_repository_checks() {
        let legacy: ActionsCheckGate = serde_json::from_str(r#""CI Result""#).unwrap();
        legacy.validate().unwrap();
        assert_eq!(legacy, ActionsCheckGate::from("CI Result"));
        assert_eq!(
            legacy.for_repository("any/repo").unwrap().checks,
            ["CI Result"]
        );

        let per_repo: ActionsCheckGate = serde_json::from_value(serde_json::json!({
            "voltagecloud/buzz": ["CI Result"],
            "voltagecloud/backend": ["test"],
            "voltagecloud/auth-service": ["checks"],
            "voltagecloud/frontend-turbo": ["test", "build (admin)", "build (web)"],
        }))
        .unwrap();
        per_repo.validate().unwrap();
        assert_eq!(
            per_repo
                .for_repository("VoltageCloud/Frontend-Turbo")
                .unwrap()
                .checks,
            ["test", "build (admin)", "build (web)"]
        );
        assert_eq!(per_repo.for_repository("voltagecloud/other"), None);

        for bad in [
            serde_json::json!(""),
            serde_json::json!(" CI Result"),
            serde_json::json!({}),
            serde_json::json!({"not-a-repo": ["test"]}),
            serde_json::json!({"a/b": ["x"], "A/B": ["y"]}),
        ] {
            let parsed = serde_json::from_value::<ActionsCheckGate>(bad.clone());
            assert!(
                parsed.map_or(true, |gate| gate.validate().is_err()),
                "unexpectedly accepted {bad}"
            );
        }
        for bad in [
            serde_json::json!({"a/b": []}),
            serde_json::json!({"a/b": ["dup", "dup"]}),
        ] {
            assert!(serde_json::from_value::<ActionsCheckGate>(bad).is_err());
        }
    }

    #[test]
    fn throughput_caps_are_opt_in_even_with_partial_configuration() {
        for raw in [
            r#"{"state":"/tmp/x"}"#,
            r#"{"state":"/tmp/x","limits":{"max_coding_sessions":2}}"#,
            r#"{"state":"/tmp/x","limits":{"max_daily_starts":18446744073709551615,"max_open_prs":18446744073709551615}}"#,
            r#"{"state":"/tmp/x","limits":{"max_daily_starts":9007199254740991,"max_open_prs":9007199254740991}}"#,
        ] {
            let limits = OrderUpConfig::from_json_str(raw).unwrap().limits;
            assert_eq!(limits.daily_start_cap(), None);
            assert_eq!(limits.open_pr_cap(), None);
            assert_eq!(limits.max_attempts, 3);
        }
        let raw = r#"{"state":"/tmp/x","limits":{"max_daily_starts":6,"max_open_prs":3}}"#;
        let limits = OrderUpConfig::from_json_str(raw).unwrap().limits;
        assert_eq!(limits.daily_start_cap(), Some(6));
        assert_eq!(limits.open_pr_cap(), Some(3));
    }

    #[test]
    fn coding_sessions_are_unlimited_unless_explicitly_capped() {
        assert_eq!(Limits::default().max_coding_sessions, Limits::UNLIMITED);
        assert_eq!(Limits::default().coding_session_cap(), None);
        let omitted = OrderUpConfig::from_json_str(r#"{"state":"/tmp/x","limits":{}}"#)
            .unwrap()
            .limits;
        assert_eq!(omitted.coding_session_cap(), None);
        let explicit = OrderUpConfig::from_json_str(
            r#"{"state":"/tmp/x","limits":{"max_coding_sessions":2}}"#,
        )
        .unwrap()
        .limits;
        assert_eq!(explicit.coding_session_cap(), Some(2));
    }

    #[test]
    fn rejects_invalid_limits() {
        let raw = r#"{"state": "/tmp/x", "limits": {"max_attempts": 0}}"#;
        assert!(OrderUpConfig::from_json_str(raw).is_err());
    }

    #[test]
    fn normalizes_host_alias_and_parses_optional_host_fields() {
        assert_eq!(
            normalize_host_alias("  work  cloud  ").as_deref(),
            Some("work cloud")
        );
        assert_eq!(normalize_host_alias("   "), None);
        assert_eq!(normalize_host_alias("bad\nalias"), None);
        assert_eq!(
            normalize_host_alias(&"a".repeat(50)).as_deref(),
            Some("a".repeat(MAX_HOST_ALIAS_LEN).as_str())
        );

        let raw = r#"{"state": "/tmp/x", "host_alias": "work", "public_url": "https://order-up.work.example/"}"#;
        let cfg = OrderUpConfig::from_json_str(raw).unwrap();
        assert_eq!(cfg.host_alias.as_deref(), Some("work"));
        assert_eq!(
            cfg.public_url.as_deref(),
            Some("https://order-up.work.example/")
        );
    }

    #[test]
    fn parses_per_repo_merge_auto_bounds_and_validates() {
        let raw = r#"
version = 2

[targets.order-up]
name = "Order Up"
project = "OU"
repository = "tee8z/order-up"
branch = "main"
deployment = "Manual."
merge = "review"

[targets.backend]
name = "Backend"
project = "BACK"
repository = "acme/backend"
branch = "main"
deployment = "Manual."

[targets.backend.merge]
land = "forge"
mode = "review"

[targets.backend.merge.auto_bounds]
enabled = true

[targets.disabled]
name = "Disabled Bounds"
project = "DIS"
repository = "acme/disabled"
branch = "main"
deployment = "Manual."

[targets.disabled.merge]
mode = "review"

[targets.disabled.merge.auto_bounds]
enabled = false
max_files_changed = 5
"#;
        let reg = ProjectRegistry::from_toml_str(raw).unwrap();

        let ou = &reg.targets["order-up"];
        assert_eq!(ou.merge.mode, MergeMode::Review);
        assert!(ou.merge.auto_bounds.is_none());
        assert!(ou.merge.active_auto_bounds().is_none());

        let backend = &reg.targets["backend"];
        assert_eq!(backend.merge.mode, MergeMode::Review);
        assert_eq!(backend.merge.land, LandStrategy::Forge);
        let bounds = backend.merge.active_auto_bounds().expect("enabled bounds");
        assert_eq!(bounds.max_files_changed, 0);
        assert_eq!(bounds.max_loc_changed, 0);
        assert_eq!(bounds.files_changed_cap(), None);
        assert_eq!(bounds.loc_changed_cap(), None);
        assert!(bounds.require_cross_family_review);
        assert!(!bounds.allow_carried_review);
        assert!(bounds.require_signed_commits);
        assert!(bounds.require_zero_unresolved_threads);
        assert!(bounds.require_zero_human_calls);
        assert_eq!(bounds.max_merges_per_hour, 0);
        assert_eq!(bounds.merges_per_hour_cap(), None);
        assert!(bounds.pause_on_main_red);
        assert!(bounds.block_irreversible_assumptions);
        assert_eq!(
            bounds.exclude_paths.len(),
            DEFAULT_AUTO_MERGE_EXCLUDE_PATHS.len()
        );

        // Digest stability: default-true `block_irreversible_assumptions` is omitted from
        // serialized JSON so omitted, disabled, and enabled-default profiles preserve legacy digests,
        // while explicit `block_irreversible_assumptions = false` produces a distinct digest.
        let disabled_json = serde_json::to_value(&reg.targets["disabled"].merge).unwrap();
        assert!(
            disabled_json["auto_bounds"]
                .get("block_irreversible_assumptions")
                .is_none(),
            "disabled default auto_bounds must not serialize default-true block_irreversible_assumptions"
        );
        let opt_out = ProjectRegistry::from_toml_str(
            r#"
version = 2
[targets.backend]
name = "Backend"
project = "BACK"
repository = "acme/backend"
branch = "main"
deployment = "Manual."
[targets.backend.merge]
land = "forge"
mode = "review"
[targets.backend.merge.auto_bounds]
enabled = true
block_irreversible_assumptions = false
"#,
        )
        .unwrap();
        assert!(
            !opt_out.targets["backend"]
                .merge
                .active_auto_bounds()
                .unwrap()
                .block_irreversible_assumptions
        );
        assert_ne!(
            backend.digest(),
            opt_out.targets["backend"].digest(),
            "explicit opt-out must change canonical target digest"
        );

        let disabled = &reg.targets["disabled"];
        assert!(disabled.merge.auto_bounds.is_some());
        assert!(disabled.merge.active_auto_bounds().is_none());
        assert_eq!(
            disabled
                .merge
                .auto_bounds
                .as_ref()
                .unwrap()
                .files_changed_cap(),
            Some(5)
        );

        // `0` is accepted and means unlimited for throughput/size caps.
        for unlimited in [
            "max_files_changed = 0",
            "max_loc_changed = 0",
            "max_merges_per_hour = 0",
        ] {
            let toml = format!(
                r#"
version = 2
[targets.ok]
name = "Ok"
project = "OK"
repository = "acme/ok"
branch = "main"
deployment = "Manual."
[targets.ok.merge]
mode = "review"
[targets.ok.merge.auto_bounds]
enabled = true
require_signed_commits = true
{unlimited}
"#
            );
            let reg = ProjectRegistry::from_toml_str(&toml)
                .unwrap_or_else(|e| panic!("rejected {unlimited}: {e}"));
            let bounds = reg.targets["ok"].merge.active_auto_bounds().unwrap();
            assert!(bounds.require_signed_commits);
        }

        // Invalid bounds are rejected.
        for bad in [
            r#"exclude_paths = ["../secret"]"#,
            r#"exclude_paths = ["/etc/passwd"]"#,
            "unknown_field = true",
        ] {
            let toml = format!(
                r#"
version = 2
[targets.bad]
name = "Bad"
project = "BAD"
repository = "acme/bad"
branch = "main"
deployment = "Manual."
[targets.bad.merge]
mode = "review"
[targets.bad.merge.auto_bounds]
enabled = true
{bad}
"#
            );
            assert!(
                ProjectRegistry::from_toml_str(&toml).is_err(),
                "unexpectedly accepted {bad}"
            );
        }
    }

    #[test]
    fn parses_per_target_nightly_config_default_off_with_cap_validation() {
        let base = r#"
version = 2

[targets.plain]
name = "Plain"
project = "PLN"
repository = "acme/plain"
branch = "main"
deployment = "Manual."

[targets.on]
name = "On"
project = "ON"
repository = "acme/on"
branch = "main"
deployment = "Manual."

[targets.on.nightly]
auto_regression_fix = true
auto_regression_fix_max_per_sweep = 5
"#;
        let reg = ProjectRegistry::from_toml_str(base).unwrap();
        assert!(!reg.targets["plain"].nightly.auto_regression_fix);
        assert_eq!(
            reg.targets["plain"]
                .nightly
                .auto_regression_fix_max_per_sweep,
            2
        );
        assert!(reg.targets["on"].nightly.auto_regression_fix);
        assert_eq!(
            reg.targets["on"].nightly.auto_regression_fix_max_per_sweep,
            5
        );
        assert_eq!(reg.targets["plain"].digest(), {
            let mut p = reg.targets["plain"].clone();
            p.nightly.auto_regression_fix = true;
            p.digest()
        });
        for bad in ["0", "11"] {
            let toml = base.replace("= 5", &format!("= {bad}"));
            assert!(ProjectRegistry::from_toml_str(&toml).is_err(), "{bad}");
        }
    }

    #[test]
    fn parses_per_target_dreams_config_with_default_on_and_validation() {
        let raw = r#"
version = 2

[targets.default-on]
name = "Default On"
project = "DEF"
repository = "acme/default-on"
branch = "main"
deployment = "Manual."

[targets.custom]
name = "Custom Dreams"
project = "CUS"
repository = "acme/custom"
branch = "main"
deployment = "Manual."

[targets.custom.dreams]
interval_secs = 43200
min_unconsolidated_lessons = 5
limit = 200

[targets.opt-out]
name = "Opt Out"
project = "OPT"
repository = "acme/opt-out"
branch = "main"
deployment = "Manual."

[targets.opt-out.dreams]
enabled = false
interval_secs = 60
"#;
        let reg = ProjectRegistry::from_toml_str(raw).unwrap();

        let def = &reg.targets["default-on"];
        assert!(def.dreams.enabled);
        assert_eq!(
            def.dreams.interval_secs,
            crate::dreams::DEFAULT_DREAMS_INTERVAL_SECS
        );
        assert_eq!(
            def.dreams.min_unconsolidated_lessons,
            crate::dreams::DEFAULT_DREAMS_MIN_LESSONS
        );
        assert_eq!(def.dreams.limit, crate::dreams::DEFAULT_DREAMS_LESSON_LIMIT);

        let custom = &reg.targets["custom"];
        assert!(custom.dreams.enabled);
        assert_eq!(custom.dreams.interval_secs, 43_200);
        assert_eq!(custom.dreams.min_unconsolidated_lessons, 5);
        assert_eq!(custom.dreams.limit, 200);

        let opt_out = &reg.targets["opt-out"];
        assert!(!opt_out.dreams.enabled);
        assert_eq!(opt_out.dreams.interval_secs, 60);

        // Changing dreams config does not alter the target verification digest.
        let mut altered = def.clone();
        altered.dreams.enabled = false;
        assert_eq!(def.digest(), altered.digest());

        for bad in [
            "interval_secs = 299",
            "min_unconsolidated_lessons = 0",
            "limit = 0",
            "limit = 501",
            "unknown_field = true",
        ] {
            let toml = format!(
                r#"
version = 2
[targets.bad]
name = "Bad"
project = "BAD"
repository = "acme/bad"
branch = "main"
deployment = "Manual."
[targets.bad.dreams]
{bad}
"#
            );
            assert!(
                ProjectRegistry::from_toml_str(&toml).is_err(),
                "unexpectedly accepted {bad}"
            );
        }
    }

    #[test]
    fn parses_per_target_scorers_config_and_preserves_verification_digest() {
        let toml = r#"
version = 2

[targets.default]
name = "Default"
project = "DEF"
repository = "acme/default"
branch = "main"
deployment = "Manual."

[targets.opted-in]
name = "Opted In"
project = "OPT"
repository = "acme/opted-in"
branch = "main"
deployment = "Manual."

[targets.opted-in.scorers]
enabled = true
sampling_rate = 35
judge_provider = "codex"
judge_model = "gpt-5.4-mini"
judge_mode = "read-only"
max_spend_usd_per_day = 1.5
max_runs_per_day = 15
timeout_secs = 45
"#;
        let reg = ProjectRegistry::from_toml_str(toml).expect("parse registry");
        let def = &reg.targets["default"];
        assert!(!def.scorers.enabled);
        let opt = &reg.targets["opted-in"];
        assert!(opt.scorers.enabled);
        assert_eq!(opt.scorers.sampling_rate, 35);
        assert_eq!(opt.scorers.judge_provider.as_deref(), Some("codex"));
        assert_eq!(opt.scorers.judge_model.as_deref(), Some("gpt-5.4-mini"));
        assert_eq!(opt.scorers.max_runs_per_day, 15);

        // Changing scorers config never alters TargetProfile::digest().
        let mut altered = def.clone();
        altered.scorers.enabled = true;
        altered.scorers.sampling_rate = 100;
        assert_eq!(def.digest(), altered.digest());

        for bad in [
            "sampling_rate = 101",
            "judge_mode = \"bypassPermissions\"",
            "max_spend_usd_per_day = -1.0",
            "allow_uncapped_spend = true\nmax_spend_usd_per_day = 1.0",
            "max_runs_per_day = 0",
            "timeout_secs = 1",
            "unknown_field = true",
        ] {
            let bad_toml = format!(
                r#"
version = 2
[targets.bad]
name = "Bad"
project = "BAD"
repository = "acme/bad"
branch = "main"
deployment = "Manual."
[targets.bad.scorers]
{bad}
"#
            );
            assert!(
                ProjectRegistry::from_toml_str(&bad_toml).is_err(),
                "unexpectedly accepted {bad}"
            );
        }
    }

    #[test]
    fn target_profile_forge_and_trusted_forge_authority_align() {
        let toml = r#"
version = 2

[targets.default]
name = "Default"
project = "DEF"
repository = "acme/default"
branch = "main"
deployment = "Manual."

[targets.gitlab]
name = "GitLab"
project = "GLB"
repository = "acme/gitlab"
branch = "main"
deployment = "Manual."
land = "fast-forward"
remote = "https://GitLab.Example.com:8443/acme/gitlab.git"

[targets.local]
name = "Local"
project = "LOC"
repository = "acme/local"
branch = "main"
deployment = "Manual."
land = "fast-forward"
remote = "/srv/git/acme-local.git"
"#;
        let reg = ProjectRegistry::from_toml_str(toml).expect("parse registry");

        let def = &reg.targets["default"];
        assert_eq!(def.forge(), Forge::GitHub(GitHubForge::dotcom()));
        let def_auth = def.trusted_forge_authority();
        assert_eq!(def_auth.as_deref(), Some("github.com"));

        let glb = &reg.targets["gitlab"];
        assert!(matches!(glb.forge(), Forge::Generic(_)));
        assert_eq!(
            glb.trusted_forge_authority().as_deref(),
            Some("gitlab.example.com:8443")
        );

        let loc = &reg.targets["local"];
        assert_eq!(loc.forge(), Forge::Local);
        assert_eq!(loc.trusted_forge_authority(), None);
    }
}
