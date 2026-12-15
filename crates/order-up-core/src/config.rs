//! order up runtime configuration, scheduling limits, and `projects.toml` target registry.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

pub use crate::git_queue::{LandStrategy, MergeMode, MergePolicy};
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
    #[serde(default = "default_max_daily_starts")]
    pub max_daily_starts: u64,
    #[serde(default = "default_max_open_prs")]
    pub max_open_prs: u64,
    #[serde(default = "default_max_attempts")]
    pub max_attempts: u64,
}

const fn default_max_coding_sessions() -> u64 {
    2
}
const fn default_max_daily_starts() -> u64 {
    6
}
const fn default_max_open_prs() -> u64 {
    3
}
const fn default_max_attempts() -> u64 {
    3
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            max_coding_sessions: default_max_coding_sessions(),
            max_daily_starts: default_max_daily_starts(),
            max_open_prs: default_max_open_prs(),
            max_attempts: default_max_attempts(),
        }
    }
}

impl Limits {
    pub fn validate(&self) -> Result<()> {
        if self.max_coding_sessions < 1
            || self.max_daily_starts < 1
            || self.max_open_prs < 1
            || self.max_attempts < 1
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

/// One operator-reviewed CI policy update, scoped to a single enrolled target.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PolicyReview {
    pub pr: u64,
    pub base: String,
    pub head: String,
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

/// One enrolled repository entry in `projects.toml`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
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
    /// Post the passing independent agent review summary as a GitHub PR comment on publication.
    #[serde(default)]
    pub post_review_comment: bool,
    /// Set only in the trusted registry after reviewing both policies.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub policy_review: Option<PolicyReview>,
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
        if self.post_review_comment {
            map.insert("post_review_comment", serde_json::Value::Bool(true));
        }
        let mut canonical = String::new();
        write_canonical_json_object(&mut canonical, &map);
        hex::encode(Sha256::digest(canonical.as_bytes()))
    }

    pub fn validate(&self, key: &str) -> Result<()> {
        self.merge.validate()?;
        if let Some(review) = &self.policy_review {
            review.validate()?;
        }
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
#[derive(Debug, Clone, Default, PartialEq, Eq)]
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

        // Path traversal and non-toml manifest paths are rejected.
        assert!(!is_valid_manifest_rel_path("../secret.toml"));
        assert!(!is_valid_manifest_rel_path("/etc/manifest.toml"));
        assert!(!is_valid_manifest_rel_path("manifests/bad.json"));
        assert!(is_valid_manifest_rel_path("manifests/widget.toml"));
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
}
