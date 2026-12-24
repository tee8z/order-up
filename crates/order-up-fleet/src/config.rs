//! Configuration and optional developer dimension sidecar for `order-up-fleet`.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{ensure, Context, Result};
use serde::{Deserialize, Serialize};

/// Optional per-developer sidecar dimension (`dev_id -> team / role`) so analytics
/// can slice by team or role without mutating developer SQLite databases.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeveloperDimension {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub team: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub role: Option<String>,
}

/// Collection of optional developer team/role metadata keyed by `dev_id`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeveloperDirectory {
    #[serde(default)]
    pub developers: BTreeMap<String, DeveloperDimension>,
}

impl DeveloperDirectory {
    pub fn from_file(path: &Path) -> Result<Self> {
        let raw = std::fs::read_to_string(path)
            .with_context(|| format!("cannot read developers file {}", path.display()))?;
        if path.extension().and_then(|s| s.to_str()) == Some("json") {
            serde_json::from_str(&raw)
                .with_context(|| format!("invalid JSON in {}", path.display()))
        } else {
            toml::from_str(&raw).with_context(|| format!("invalid TOML in {}", path.display()))
        }
    }

    pub fn lookup(&self, dev_id: &str) -> Option<&DeveloperDimension> {
        self.developers.get(dev_id)
    }
}

/// Operator-controlled binding. No part of this map comes from replicated settings.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SourceBinding {
    pub prefix: String,
    pub kitchen_id: String,
    pub dev_id: String,
    pub target_repositories: BTreeMap<String, String>,
}

impl SourceBinding {
    pub(crate) fn allows(&self, repo: &str) -> bool {
        self.target_repositories
            .values()
            .any(|r| r.eq_ignore_ascii_case(repo))
    }
}

pub(crate) fn is_valid_repo(repo: &str) -> bool {
    let valid = |s: &str| {
        !s.is_empty()
            && s != "."
            && s != ".."
            && s.bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
    };
    repo.split_once('/')
        .is_some_and(|(owner, name)| valid(owner) && valid(name))
}

/// Each developer owns exactly one prefix and one kitchen in this Fleet.
#[derive(Debug, Clone, Default)]
pub struct SourceRegistry(BTreeMap<String, SourceBinding>);

impl SourceRegistry {
    pub fn new(sources: &[SourceBinding]) -> Result<Self> {
        let mut registry = Self::default();
        let mut kitchens = BTreeSet::new();
        let mut developers = BTreeSet::new();
        for source in sources {
            ensure!(
                crate::storage::is_valid_dev_id(&source.prefix)
                    && crate::storage::is_valid_dev_id(&source.dev_id),
                "invalid source prefix or developer"
            );
            let kitchen = uuid::Uuid::parse_str(&source.kitchen_id)?;
            ensure!(
                kitchen.get_version_num() == 4
                    && kitchen.get_variant() == uuid::Variant::RFC4122
                    && kitchen.to_string() == source.kitchen_id,
                "expected canonical kitchen UUIDv4"
            );
            ensure!(
                kitchens.insert(kitchen)
                    && developers.insert(source.dev_id.to_ascii_lowercase())
                    && registry
                        .0
                        .insert(source.prefix.clone(), source.clone())
                        .is_none(),
                "duplicate prefix, kitchen or developer"
            );
            ensure!(
                !source.target_repositories.is_empty(),
                "missing target bindings"
            );
            for (target, repo) in &source.target_repositories {
                ensure!(
                    !target.trim().is_empty() && target.trim() == target && is_valid_repo(repo),
                    "invalid target or repository"
                );
            }
        }
        Ok(registry)
    }

    pub(crate) fn bindings(&self) -> impl Iterator<Item = &SourceBinding> {
        self.0.values()
    }

    pub(crate) fn get(&self, prefix: &str) -> Option<&SourceBinding> {
        self.0.get(prefix)
    }
}

/// Static bearer token entry granting strictly enumerated repositories.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StaticTokenPolicy {
    pub subject: String,
    pub token: String,
    #[serde(default)]
    pub allowed_repos: BTreeSet<String>,
    #[serde(default)]
    pub allowed_developers: BTreeSet<String>,
    /// Explicit privileged grant for fleet-wide Prometheus telemetry.
    #[serde(default)]
    pub metrics: bool,
}

/// HS256 JWT verification settings (or Buzz/K8s identity -> allowed_repos mapping).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct JwtAuthConfig {
    /// Shared HMAC-SHA256 secret (UTF-8 string or base64 with `base64:` prefix).
    pub hs256_secret: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub issuer: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub audience: Option<String>,
    /// Claim name containing an array of allowed `owner/repo` strings (default: `allowed_repos`).
    #[serde(default = "default_repos_claim")]
    pub repos_claim: String,
    /// Server-side subject (`sub`) -> `allowed_repos` policy mapping.
    /// When the JWT lacks a repos claim, the verifier looks up `sub` here (fail-closed if absent).
    #[serde(default)]
    pub subject_repos: BTreeMap<String, BTreeSet<String>>,
    #[serde(default)]
    pub subject_developers: BTreeMap<String, BTreeSet<String>>,
    /// Clock skew allowance in seconds (default: 60).
    #[serde(default = "default_clock_skew_secs")]
    pub clock_skew_secs: u64,
}

fn default_repos_claim() -> String {
    "allowed_repos".to_owned()
}

fn default_clock_skew_secs() -> u64 {
    60
}

pub use order_up_core::fleet_learning::LearningCohort;

/// Opt-in for both contribution and receipt in one private learning group.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LearningDelivery {
    pub subject: String,
    pub channel: uuid::Uuid,
}

/// Trusted operator input, separate from reader ACLs and replicated data.
/// A grant covers one verified source and one repository in its organization.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LearningGrant {
    pub subject: String,
    pub organization: String,
    pub developer: String,
    pub kitchen_id: String,
    pub repository: String,
    pub expires_at_unix: i64,
    pub withdrawn_runs: BTreeSet<String>,
    /// Empty by default. A read grant alone never starts periodic learning.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub cohorts: BTreeSet<LearningCohort>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delivery: Option<LearningDelivery>,
}

/// Complete authentication and fail-closed repository ACL policy file.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct AuthPolicyConfig {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub learning_grants: Vec<LearningGrant>,
    /// Never registered as general Fleet readers, even after grant removal.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub delivery_tokens: Vec<StaticTokenPolicy>,
    #[serde(default)]
    pub sources: Vec<SourceBinding>,
    #[serde(default)]
    pub tokens: Vec<StaticTokenPolicy>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub jwt: Option<JwtAuthConfig>,
}

impl AuthPolicyConfig {
    pub fn from_file(path: &Path) -> Result<Self> {
        let raw = std::fs::read_to_string(path)
            .with_context(|| format!("cannot read auth policy {}", path.display()))?;
        Self::parse_str(path, &raw)
    }

    pub fn parse_str(path: &Path, raw: &str) -> Result<Self> {
        if path.extension().and_then(|s| s.to_str()) == Some("json") {
            serde_json::from_str(raw).with_context(|| format!("invalid JSON in {}", path.display()))
        } else {
            toml::from_str(raw).with_context(|| format!("invalid TOML in {}", path.display()))
        }
    }
}

/// Object-store backend configuration for Litestream LTX prefixes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StoreConfig {
    Local {
        root: PathBuf,
    },
    S3 {
        endpoint: String,
        bucket: String,
        prefix: String,
        region: String,
        access_key_id: String,
        secret_access_key: String,
        session_token: Option<String>,
        force_path_style: bool,
    },
}

/// Runtime tuning for [`crate::engine::FleetEngine`].
#[derive(Debug, Clone)]
pub struct EngineConfig {
    pub sources: SourceRegistry,
    pub work_dir: PathBuf,
    pub poll_interval: Duration,
    pub parquet_debounce: Duration,
    pub replica_lag_warn_secs: u64,
    pub replica_stale_secs: u64,
    pub default_digest_hours: u32,
    pub test_health_window_days: u32,
    pub developers: DeveloperDirectory,
}

impl EngineConfig {
    pub fn new(work_dir: PathBuf) -> Self {
        Self {
            sources: SourceRegistry::default(),
            work_dir,
            poll_interval: Duration::from_secs(2),
            parquet_debounce: Duration::from_secs(5),
            replica_lag_warn_secs: 30,
            replica_stale_secs: 300,
            default_digest_hours: 24,
            test_health_window_days: 14,
            developers: DeveloperDirectory::default(),
        }
    }
}
