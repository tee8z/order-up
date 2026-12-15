//! Configuration and optional developer dimension sidecar for `order-up-fleet`.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{Context, Result};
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

/// Static bearer token entry granting strictly enumerated repositories.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StaticTokenPolicy {
    pub subject: String,
    pub token: String,
    #[serde(default)]
    pub allowed_repos: BTreeSet<String>,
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
    /// Optional server-side subject (`sub`) -> `allowed_repos` policy mapping.
    /// When the JWT lacks a repos claim, the verifier looks up `sub` here (fail-closed if absent).
    #[serde(default)]
    pub subject_repos: BTreeMap<String, BTreeSet<String>>,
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

/// Complete authentication and fail-closed repository ACL policy file.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct AuthPolicyConfig {
    #[serde(default)]
    pub tokens: Vec<StaticTokenPolicy>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub jwt: Option<JwtAuthConfig>,
}

impl AuthPolicyConfig {
    pub fn from_file(path: &Path) -> Result<Self> {
        let raw = std::fs::read_to_string(path)
            .with_context(|| format!("cannot read auth policy {}", path.display()))?;
        if path.extension().and_then(|s| s.to_str()) == Some("json") {
            serde_json::from_str(&raw)
                .with_context(|| format!("invalid JSON in {}", path.display()))
        } else {
            toml::from_str(&raw).with_context(|| format!("invalid TOML in {}", path.display()))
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
