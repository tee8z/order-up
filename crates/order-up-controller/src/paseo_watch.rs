//! Automated Paseo SDK release watcher for the `order up` Paseo plugin.
//!
//! Periodically checks npm `@getpaseo/plugin` (`latest` and `beta` dist-tags)
//! against the installed plugin's `paseo-plugin.json` compatibility range
//! (`requirements.paseo`, e.g. `>=0.17.3 <0.22.0`). When a newer Paseo minor
//! line appears (including pre-release `beta` builds, before mobile/desktop
//! clients auto-update to stable), files a deduplicated `kitchen-proposed`
//! issue in the tracker so backward-compatible support is verified and landed
//! before users are locked out.

use std::cmp::Ordering;
use std::fmt;
use std::fs::OpenOptions;
use std::io::Read;
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Component, Path};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{anyhow, bail, ensure, Context, Result};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use order_up_adapters::tracker::{CreateIssueRequest, Tracker};
use order_up_core::config::ProjectRegistry;
use order_up_db::OrderUpWriteDb;

pub const DEFAULT_PASEO_NPM_URL: &str = "https://registry.npmjs.org/@getpaseo/plugin";
pub const DEFAULT_TARGET_REPOSITORY: &str = "example/order-up";
pub const PASEO_WATCH_SETTING_KEY: &str = "paseo_watch_state";
pub const PASEO_WATCH_INTERVAL_SECS: i64 = 6 * 3600;
pub const PASEO_WATCH_INTERVAL: Duration = Duration::from_secs(PASEO_WATCH_INTERVAL_SECS as u64);
/// Bounded retry backoff schedule on errors: 5m -> 15m -> 30m -> 1h -> 6h.
pub const PASEO_WATCH_BACKOFF_SECS: [i64; 5] = [300, 900, 1800, 3600, PASEO_WATCH_INTERVAL_SECS];
pub const MAX_SEMVER_LEN: usize = 64;
pub const MAX_MANIFEST_BYTES: usize = 64 * 1024;
pub const MAX_NPM_RESPONSE_BYTES: usize = 1024 * 1024;
const NPM_CONNECT_TIMEOUT: Duration = Duration::from_secs(3);
const NPM_REQUEST_TIMEOUT: Duration = Duration::from_secs(6);

/// Persisted scheduler/backoff state stored under `settings["paseo_watch_state"]`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PaseoWatchState {
    #[serde(default)]
    pub next_run_unix: i64,
    #[serde(default)]
    pub fail_count: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_ok_unix: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_error: Option<String>,
}

impl PaseoWatchState {
    pub fn from_setting(val: Option<Value>) -> Self {
        val.and_then(|v| serde_json::from_value(v).ok())
            .unwrap_or_default()
    }

    pub fn is_due(&self, now_unix: i64) -> bool {
        now_unix >= self.next_run_unix
            || self.next_run_unix > now_unix.saturating_add(PASEO_WATCH_INTERVAL_SECS)
    }

    pub fn record_success(&mut self, now_unix: i64) {
        self.fail_count = 0;
        self.last_ok_unix = Some(now_unix);
        self.last_error = None;
        self.next_run_unix = now_unix.saturating_add(PASEO_WATCH_INTERVAL_SECS);
    }

    pub fn record_failure(&mut self, now_unix: i64, err: &str) {
        let idx = (self.fail_count as usize).min(PASEO_WATCH_BACKOFF_SECS.len() - 1);
        let delay = PASEO_WATCH_BACKOFF_SECS[idx];
        self.fail_count = self.fail_count.saturating_add(1);
        self.last_error = Some(err.chars().take(512).collect());
        self.next_run_unix = now_unix.saturating_add(delay);
    }
}

pub async fn load_paseo_watch_state(db: &OrderUpWriteDb) -> PaseoWatchState {
    let stored = db
        .setting_value(PASEO_WATCH_SETTING_KEY)
        .await
        .ok()
        .flatten();
    PaseoWatchState::from_setting(stored)
}

pub async fn persist_paseo_watch_outcome(
    db: &OrderUpWriteDb,
    now_unix: i64,
    error: Option<String>,
) -> Result<PaseoWatchState> {
    let err_arc = Arc::new(error);
    let updated = crate::retry_idempotent_write(|| {
        let err_inner = Arc::clone(&err_arc);
        db.update_setting_atomic(PASEO_WATCH_SETTING_KEY.to_owned(), move |prev| {
            let mut state = PaseoWatchState::from_setting(prev);
            match err_inner.as_deref() {
                Some(msg) => state.record_failure(now_unix, msg),
                None => state.record_success(now_unix),
            }
            let val = serde_json::to_value(&state)
                .map_err(|e| order_up_core::OrderUpError::InvalidData(e.to_string()))?;
            Ok((val, state))
        })
    })
    .await?;
    Ok(updated)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Semver {
    pub major: u64,
    pub minor: u64,
    pub patch: u64,
    pub prerelease: Option<String>,
    pub raw: String,
}

impl fmt::Display for Semver {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.prerelease {
            Some(pre) => write!(f, "{}.{}.{}-{pre}", self.major, self.minor, self.patch),
            None => write!(f, "{}.{}.{}", self.major, self.minor, self.patch),
        }
    }
}

fn cmp_numeric_ident(a: &str, b: &str) -> Ordering {
    let a_trim = a.trim_start_matches('0');
    let b_trim = b.trim_start_matches('0');
    a_trim
        .len()
        .cmp(&b_trim.len())
        .then_with(|| a_trim.cmp(b_trim))
}

fn cmp_prerelease(a: &str, b: &str) -> Ordering {
    let mut a_iter = a.split('.');
    let mut b_iter = b.split('.');
    loop {
        match (a_iter.next(), b_iter.next()) {
            (None, None) => return Ordering::Equal,
            (Some(_), None) => return Ordering::Greater,
            (None, Some(_)) => return Ordering::Less,
            (Some(ia), Some(ib)) => {
                let a_num = !ia.is_empty() && ia.bytes().all(|c| c.is_ascii_digit());
                let b_num = !ib.is_empty() && ib.bytes().all(|c| c.is_ascii_digit());
                let ord = match (a_num, b_num) {
                    (true, true) => cmp_numeric_ident(ia, ib),
                    (true, false) => Ordering::Less,
                    (false, true) => Ordering::Greater,
                    (false, false) => ia.cmp(ib),
                };
                if ord != Ordering::Equal {
                    return ord;
                }
            }
        }
    }
}

impl Semver {
    pub fn core_tuple(&self) -> (u64, u64, u64) {
        (self.major, self.minor, self.patch)
    }

    pub fn line(&self) -> String {
        format!("{}.{}", self.major, self.minor)
    }

    /// SemVer 2.0.0 §11 precedence comparison.
    pub fn cmp_semver(&self, other: &Self) -> Ordering {
        self.core_tuple().cmp(&other.core_tuple()).then_with(|| {
            match (&self.prerelease, &other.prerelease) {
                (None, None) => Ordering::Equal,
                (None, Some(_)) => Ordering::Greater,
                (Some(_), None) => Ordering::Less,
                (Some(a), Some(b)) => cmp_prerelease(a, b),
            }
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SelectedRelease {
    pub tag: String,
    pub version: Semver,
    pub latest: Option<Semver>,
    pub beta: Option<Semver>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PaseoWatchOutcome {
    Skipped(&'static str),
    UpToDate {
        current_range: String,
        latest_seen: String,
    },
    AlreadyFiled {
        line: String,
        version: String,
    },
    Filed {
        identifier: String,
        line: String,
        version: String,
        tag: String,
        current_range: String,
        suggested_range: String,
    },
}

fn parse_core_u64(part: &str) -> Option<u64> {
    if part.is_empty() || !part.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    if part.len() > 1 && part.starts_with('0') {
        return None;
    }
    part.parse::<u64>().ok()
}

fn is_valid_prerelease(pre: &str) -> bool {
    if pre.is_empty() {
        return false;
    }
    for ident in pre.split('.') {
        if ident.is_empty() {
            return false;
        }
        if !ident
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-')
        {
            return false;
        }
        if ident.bytes().all(|b| b.is_ascii_digit()) && ident.len() > 1 && ident.starts_with('0') {
            return false;
        }
    }
    true
}

/// Strictly parse a SemVer 2.0.0 version string without build metadata (`+`).
///
/// Rejects strings longer than [`MAX_SEMVER_LEN`], leading zeros on numeric
/// parts, `+` signs / build metadata, whitespace, or invalid prerelease
/// identifiers so parsed versions can be safely interpolated into reports.
pub fn parse_semver(raw: &str) -> Option<Semver> {
    if raw.is_empty() || raw.len() > MAX_SEMVER_LEN {
        return None;
    }
    if raw.contains('+') {
        return None;
    }
    let (core, prerelease) = match raw.split_once('-') {
        Some((c, pre)) => {
            if !is_valid_prerelease(pre) {
                return None;
            }
            (c, Some(pre.to_owned()))
        }
        None => (raw, None),
    };
    let mut parts = core.split('.');
    let major = parse_core_u64(parts.next()?)?;
    let minor = parse_core_u64(parts.next()?)?;
    let patch = parse_core_u64(parts.next()?)?;
    if parts.next().is_some() {
        return None;
    }
    let canonical = match &prerelease {
        Some(pre) => format!("{major}.{minor}.{patch}-{pre}"),
        None => format!("{major}.{minor}.{patch}"),
    };
    Some(Semver {
        major,
        minor,
        patch,
        prerelease,
        raw: canonical,
    })
}

pub fn parse_range(range: &str) -> Option<(Semver, Semver)> {
    let mut parts = range.split_whitespace();
    let lower_tok = parts.next()?.strip_prefix(">=")?;
    let upper_tok = parts.next()?.strip_prefix('<')?;
    if parts.next().is_some() {
        return None;
    }
    let lower = parse_semver(lower_tok)?;
    let upper = parse_semver(upper_tok)?;
    if lower.prerelease.is_some() || upper.prerelease.is_some() {
        return None;
    }
    if lower.core_tuple() >= upper.core_tuple() {
        return None;
    }
    Some((lower, upper))
}

/// Returns true when `candidate`'s `(major, minor, patch)` meets or exceeds the
/// range's exclusive upper bound (including pre-release `beta` tags targeting
/// `upper`, so upcoming releases are caught before mobile/desktop auto-update).
pub fn needs_range_bump(upper: &Semver, candidate: &Semver) -> bool {
    candidate.core_tuple() >= upper.core_tuple()
}

pub fn next_minor_ceiling(candidate: &Semver) -> Option<String> {
    candidate
        .minor
        .checked_add(1)
        .map(|next_minor| format!("{}.{next_minor}.0", candidate.major))
}

/// Pick the highest version across npm `latest` and `beta` dist-tags (ignoring `canary`).
pub fn select_target_version(
    dist_tags: &serde_json::Map<String, Value>,
) -> Option<SelectedRelease> {
    let latest = dist_tags
        .get("latest")
        .and_then(Value::as_str)
        .and_then(parse_semver);
    let beta = dist_tags
        .get("beta")
        .and_then(Value::as_str)
        .and_then(parse_semver);

    let mut candidates: Vec<(String, Semver)> = Vec::new();
    if let Some(ref parsed) = latest {
        candidates.push(("latest".to_owned(), parsed.clone()));
    }
    if let Some(ref parsed) = beta {
        candidates.push(("beta".to_owned(), parsed.clone()));
    }
    if candidates.is_empty() {
        return None;
    }
    candidates.sort_by(|(tag_a, a), (tag_b, b)| {
        b.cmp_semver(a).then_with(|| {
            let a_rank = if tag_a == "latest" { 0u8 } else { 1u8 };
            let b_rank = if tag_b == "latest" { 0u8 } else { 1u8 };
            a_rank.cmp(&b_rank)
        })
    });
    let (tag, version) = candidates.remove(0);
    Some(SelectedRelease {
        tag,
        version,
        latest,
        beta,
    })
}

/// Validate a configured `plugin_dir` path, rejecting `..` traversal components.
pub fn validate_plugin_dir(plugin_dir: &Path) -> Result<()> {
    if plugin_dir
        .components()
        .any(|c| matches!(c, Component::ParentDir))
    {
        bail!("plugin_dir must not contain parent directory (`..`) components");
    }
    Ok(())
}

/// Validate the npm registry URL: reject embedded credentials and require
/// `https://` (or loopback `http://` for local test fixtures).
pub fn validate_npm_url(raw: &str) -> Result<reqwest::Url> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        bail!("paseo_npm_url must not be empty");
    }
    let parsed = reqwest::Url::parse(trimmed).context("invalid paseo_npm_url")?;
    if !parsed.username().is_empty() || parsed.password().is_some() {
        bail!("refusing paseo_npm_url with embedded credentials");
    }
    let host = parsed.host_str().unwrap_or_default();
    let is_loopback = matches!(host, "127.0.0.1" | "::1" | "[::1]" | "localhost");
    match parsed.scheme() {
        "https" if !host.is_empty() => Ok(parsed),
        "http" if is_loopback => Ok(parsed),
        _ => bail!("paseo_npm_url must use https:// (or loopback http:// for test fixtures)"),
    }
}

fn read_manifest_range(plugin_dir: &Path) -> Result<Option<String>> {
    validate_plugin_dir(plugin_dir)?;
    let manifest_path = plugin_dir.join("paseo-plugin.json");
    let file = match OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(&manifest_path)
    {
        Ok(file) => file,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(err) => {
            return Err(err).with_context(|| format!("open {}", manifest_path.display()));
        }
    };
    let meta = file
        .metadata()
        .with_context(|| format!("stat {}", manifest_path.display()))?;
    ensure!(
        meta.is_file(),
        "paseo-plugin.json must be a regular file: {}",
        manifest_path.display()
    );
    let mut buf = Vec::new();
    file.take((MAX_MANIFEST_BYTES + 1) as u64)
        .read_to_end(&mut buf)
        .with_context(|| format!("read {}", manifest_path.display()))?;
    ensure!(
        buf.len() <= MAX_MANIFEST_BYTES,
        "paseo-plugin.json exceeds {} byte limit: {}",
        MAX_MANIFEST_BYTES,
        manifest_path.display()
    );
    let val: Value = serde_json::from_slice(&buf)
        .with_context(|| format!("parse {}", manifest_path.display()))?;
    let range = val
        .pointer("/requirements/paseo")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned);
    Ok(range)
}

fn resolve_target_project<'a>(
    registry: &'a ProjectRegistry,
    fallback: &'a str,
) -> (&'a str, &'a str) {
    if let Some(spec) = registry.targets.get("order-up") {
        let project = spec.project.trim();
        if !project.is_empty() {
            let repo = spec.repository.trim();
            let repo = if repo.is_empty() {
                DEFAULT_TARGET_REPOSITORY
            } else {
                repo
            };
            return (project, repo);
        }
    }
    for spec in registry.targets.values() {
        let repo = spec.repository.trim();
        let project = spec.project.trim();
        if repo.ends_with("/order-up") && !project.is_empty() {
            return (project, repo);
        }
    }
    (fallback, DEFAULT_TARGET_REPOSITORY)
}

/// Check the installed Paseo plugin manifest against npm `@getpaseo/plugin`
/// `latest`/`beta` dist-tags and file a deduplicated tracker issue if a newer
/// minor line is published.
pub async fn watch_paseo_releases(
    tracker: &dyn Tracker,
    registry: &ProjectRegistry,
    report_project: &str,
    plugin_dir: &Path,
    npm_url: &str,
) -> Result<PaseoWatchOutcome> {
    validate_plugin_dir(plugin_dir)?;
    let plugin_dir_owned = plugin_dir.to_path_buf();
    let Some(raw_range) =
        tokio::task::spawn_blocking(move || read_manifest_range(&plugin_dir_owned))
            .await
            .context("paseo manifest reader task panicked")??
    else {
        return Ok(PaseoWatchOutcome::Skipped("manifest not found"));
    };
    let Some((lower, upper)) = parse_range(&raw_range) else {
        return Ok(PaseoWatchOutcome::Skipped("unsupported range format"));
    };

    // Check tracker availability before making any outbound npm request so
    // trackerless / NoopTracker installations do not fetch npm or warn.
    let (project_key, target_repo) = resolve_target_project(registry, report_project);
    let projects = tracker.projects().await?;
    if projects.is_empty() {
        return Ok(PaseoWatchOutcome::Skipped("no tracker projects available"));
    }
    let project = projects
        .iter()
        .find(|p| p.identifier.eq_ignore_ascii_case(project_key))
        .ok_or_else(|| anyhow!("Tracker project {project_key} is unavailable"))?;

    let parsed_url = validate_npm_url(npm_url)?;
    let client = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .connect_timeout(NPM_CONNECT_TIMEOUT)
        .timeout(NPM_REQUEST_TIMEOUT)
        .build()
        .context("build reqwest client for paseo release watch")?;
    let mut resp = client
        .get(parsed_url.clone())
        .header("Accept", "application/vnd.npm.install-v1+json")
        .send()
        .await
        .with_context(|| format!("fetch {}", parsed_url.as_str()))?;
    if !resp.status().is_success() {
        return Err(anyhow!("npm registry returned HTTP {}", resp.status()));
    }
    if let Some(len) = resp.content_length() {
        if len > MAX_NPM_RESPONSE_BYTES as u64 {
            return Err(anyhow!(
                "npm registry response exceeded {MAX_NPM_RESPONSE_BYTES} byte limit"
            ));
        }
    }
    let mut raw_body = Vec::new();
    while let Some(chunk) = resp
        .chunk()
        .await
        .context("read npm @getpaseo/plugin metadata")?
    {
        if raw_body.len().saturating_add(chunk.len()) > MAX_NPM_RESPONSE_BYTES {
            return Err(anyhow!(
                "npm registry response exceeded {MAX_NPM_RESPONSE_BYTES} byte limit"
            ));
        }
        raw_body.extend_from_slice(&chunk);
    }
    let body: Value =
        serde_json::from_slice(&raw_body).context("decode npm @getpaseo/plugin metadata")?;
    let dist_tags = body
        .get("dist-tags")
        .and_then(Value::as_object)
        .ok_or_else(|| anyhow!("npm metadata missing dist-tags"))?;
    let Some(selected) = select_target_version(dist_tags) else {
        return Ok(PaseoWatchOutcome::Skipped("no parseable dist-tags"));
    };

    let canonical_range = format!(">={lower} <{upper}");
    let version_str = selected.version.to_string();
    if !needs_range_bump(&upper, &selected.version) {
        return Ok(PaseoWatchOutcome::UpToDate {
            current_range: canonical_range,
            latest_seen: version_str,
        });
    }

    let ceiling = next_minor_ceiling(&selected.version)
        .ok_or_else(|| anyhow!("version minor overflow for {version_str}"))?;
    let line = selected.version.line();
    let floor_str = format!("{}.{}.{}", lower.major, lower.minor, lower.patch);
    let suggested_range = format!(">={floor_str} <{ceiling}");
    let source = format!("order-up:paseo-compat:{line}");
    let title = format!("Admit Paseo {line}.x in the order up plugin");
    let marker = format!("paseo-compat-line:{line}");

    // `created_with` scans all open and closed issues in `project.id`, matching
    // `(title || marker)` AND `full.source == Some(source)`.
    let existing = tracker
        .created_with(project.id, &source, &title, &marker)
        .await?;
    if !existing.is_empty() {
        return Ok(PaseoWatchOutcome::AlreadyFiled {
            line,
            version: version_str,
        });
    }

    let latest_disp = selected
        .latest
        .as_ref()
        .map(ToString::to_string)
        .unwrap_or_else(|| "none".to_owned());
    let beta_disp = selected
        .beta
        .as_ref()
        .map(ToString::to_string)
        .unwrap_or_else(|| "none".to_owned());
    let tag = selected.tag;
    let description = format!(
        "A newer Paseo SDK minor line was published on npm (`@getpaseo/plugin`) that exceeds the order up plugin's declared `requirements.paseo` upper bound.\n\n\
         - Detected version: `{version_str}` (dist-tag `{tag}`)\n\
         - npm dist-tags: `latest={latest_disp}`, `beta={beta_disp}`\n\
         - Current manifest range: `{canonical_range}`\n\
         - Suggested range: `{suggested_range}` (preserve `>={floor_str}` backward compatibility — do not drop older Paseo versions)\n\
         - Tracking marker: `{marker}`\n\n\
         ### Verification & update steps\n\
         1. Run `node plugin/scripts/check-paseo-compat.mjs --version {version_str} --bump` in `{target_repo}` to typecheck and run the full plugin test suite against both the floor SDK (`{floor_str}`) and `{version_str}`.\n\
         2. If the new SDK introduced breaking API changes, adapt `plugin/` while keeping `{floor_str}` compatibility intact.\n\
         3. Run `nix build --no-link --no-update-lock-file .#checks.x86_64-linux.plugin`, open a PR to `{target_repo}`, and land it so `order-up-autodeploy` rolls it out to the builder host.\n",
    );

    let created = tracker
        .create_issue(&CreateIssueRequest {
            project_id: project.id,
            title,
            description,
            source,
            labels: vec!["kitchen-proposed".to_owned()],
        })
        .await?;

    Ok(PaseoWatchOutcome::Filed {
        identifier: created.identifier,
        line,
        version: version_str,
        tag,
        current_range: canonical_range,
        suggested_range,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use async_trait::async_trait;
    use order_up_adapters::error::{AdapterError, AdapterResult};
    use order_up_adapters::tracker::{Issue, NoopTracker, Project};
    use order_up_core::config::TargetProfile;
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrdering};
    use std::sync::Mutex;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    struct FakeTracker {
        projects: Vec<Project>,
        issues: Mutex<Vec<Issue>>,
        created: Mutex<Vec<CreateIssueRequest>>,
    }

    impl FakeTracker {
        fn new() -> Self {
            Self::with_projects(vec![Project {
                id: 7,
                identifier: "LAB".to_owned(),
                name: Some("Lab".to_owned()),
            }])
        }

        fn with_projects(projects: Vec<Project>) -> Self {
            Self {
                projects,
                issues: Mutex::new(Vec::new()),
                created: Mutex::new(Vec::new()),
            }
        }
    }

    #[async_trait]
    impl Tracker for FakeTracker {
        async fn projects(&self) -> AdapterResult<Vec<Project>> {
            Ok(self.projects.clone())
        }
        async fn issues(&self) -> AdapterResult<Vec<Issue>> {
            Ok(self
                .issues
                .lock()
                .unwrap()
                .iter()
                .filter(|i| !matches!(i.status.as_str(), "done" | "cancelled"))
                .cloned()
                .collect())
        }
        async fn issue(&self, _id: i64, _allowed: Option<&[Project]>) -> AdapterResult<Issue> {
            Err(AdapterError::unavailable("unused"))
        }
        async fn comment(&self, _id: i64, _text: &str) -> AdapterResult<Value> {
            Ok(Value::Null)
        }
        async fn update_status(&self, _id: i64, _seq: i64, _status: &str) -> AdapterResult<Issue> {
            Err(AdapterError::unavailable("unused"))
        }
        async fn create_issue(&self, req: &CreateIssueRequest) -> AdapterResult<Issue> {
            let n = {
                let mut created = self.created.lock().unwrap();
                created.push(req.clone());
                created.len() as i64
            };
            let prefix = self
                .projects
                .iter()
                .find(|p| p.id == req.project_id)
                .map(|p| p.identifier.as_str())
                .unwrap_or("LAB");
            let issue = Issue {
                id: 500 + n,
                identifier: format!("{prefix}-{}", 500 + n),
                project_id: req.project_id,
                title: req.title.clone(),
                description: Some(req.description.clone()),
                status: "backlog".to_owned(),
                seq: Some(1),
                source: Some(req.source.clone()),
                labels: req.labels.clone(),
                waits: Vec::new(),
                extra: serde_json::Map::new(),
            };
            self.issues.lock().unwrap().push(issue.clone());
            Ok(issue)
        }
        async fn resolve(&self, _identifier: &str) -> AdapterResult<Value> {
            Ok(Value::Null)
        }
        async fn link(&self, _identifier: &str, _other: &str) -> AdapterResult<Value> {
            Ok(Value::Null)
        }
        /// Matches `LificClient::created_with` semantics: scans open & closed
        /// issues in `project_id`, requiring `(title || marker)` AND `source`.
        async fn created_with(
            &self,
            project_id: i64,
            source: &str,
            title: &str,
            marker: &str,
        ) -> AdapterResult<Vec<Issue>> {
            let all = self.issues.lock().unwrap();
            Ok(all
                .iter()
                .filter(|i| {
                    let desc = i.description.as_deref().unwrap_or("");
                    let candidate =
                        i.title == title || (!marker.is_empty() && desc.contains(marker));
                    i.project_id == project_id && candidate && i.source.as_deref() == Some(source)
                })
                .cloned()
                .collect())
        }
    }

    struct StubServer {
        url: String,
        hits: Arc<AtomicUsize>,
        handle: tokio::task::JoinHandle<()>,
    }

    impl Drop for StubServer {
        fn drop(&mut self) {
            self.handle.abort();
        }
    }

    async fn spawn_raw_http_stub(response_bytes: Vec<u8>) -> StubServer {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let hits = Arc::new(AtomicUsize::new(0));
        let hits_clone = Arc::clone(&hits);
        let handle = tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                hits_clone.fetch_add(1, AtomicOrdering::SeqCst);
                let mut buf = [0u8; 1024];
                let _ = sock.read(&mut buf).await;
                let _ = sock.write_all(&response_bytes).await;
                let _ = sock.shutdown().await;
            }
        });
        StubServer {
            url: format!("http://{addr}/@getpaseo/plugin"),
            hits,
            handle,
        }
    }

    async fn spawn_npm_stub(body_json: &str) -> StubServer {
        let resp = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            body_json.len(),
            body_json
        );
        spawn_raw_http_stub(resp.into_bytes()).await
    }

    fn write_manifest(dir: &Path, range: &str) {
        std::fs::write(
            dir.join("paseo-plugin.json"),
            serde_json::json!({
                "id": "lific-inbox",
                "requirements": { "paseo": range }
            })
            .to_string(),
        )
        .unwrap();
    }

    fn sample_target(name: &str, project: &str, repository: &str) -> TargetProfile {
        TargetProfile {
            name: name.to_owned(),
            project: project.to_owned(),
            repository: repository.to_owned(),
            branch: "main".to_owned(),
            status_context: None,
            deployment: "Manual".to_owned(),
            manifest: None,
            signoff: false,
            merge_method: None,
            merge: Default::default(),
            post_review_comment: false,
            allow_root_agents_md_edits: false,
            auto_open_pr: true,
            policy_review: None,
            required_actions_checks: None,
            dreams: Default::default(),
            areas: Default::default(),
            nightly: Default::default(),
            pr_advance: Default::default(),
            scorers: Default::default(),
            workflow_proposals: Default::default(),
            post_staging_revert: Default::default(),
            data_tier: Default::default(),
        }
    }

    #[test]
    fn parse_semver_rejects_malicious_and_invalid_inputs() {
        // Valid canonical versions.
        let v = parse_semver("0.22.0-beta.1").unwrap();
        assert_eq!(v.core_tuple(), (0, 22, 0));
        assert_eq!(v.prerelease.as_deref(), Some("beta.1"));
        assert_eq!(v.raw, "0.22.0-beta.1");
        assert_eq!(v.to_string(), "0.22.0-beta.1");
        assert!(parse_semver("0.0.0").is_some());
        assert!(parse_semver("0.22.0-0").is_some());
        assert!(parse_semver("0.22.0-01a.rc-2").is_some());

        // Exact length boundary (64 allowed, 65 rejected).
        let len_64 = format!("1.2.3-{}", "a".repeat(58));
        assert_eq!(len_64.len(), MAX_SEMVER_LEN);
        assert!(parse_semver(&len_64).is_some());
        let len_65 = format!("1.2.3-{}", "a".repeat(59));
        assert_eq!(len_65.len(), MAX_SEMVER_LEN + 1);
        assert!(parse_semver(&len_65).is_none());

        // Leading zeros on numeric parts.
        for bad in [
            "01.2.3",
            "1.02.3",
            "1.2.03",
            "00.0.0",
            "0.22.0-beta.01",
            "0.22.0-00",
        ] {
            assert!(parse_semver(bad).is_none(), "expected rejection for {bad}");
        }

        // Plus signs & build metadata (potential command/markdown injection).
        for bad in [
            "+0.22.0",
            "0.+22.0",
            "0.22.+0",
            "0.22.0+build.1",
            "0.22.0+$(rm -rf /)",
            "0.22.0-beta.1+meta",
        ] {
            assert!(parse_semver(bad).is_none(), "expected rejection for {bad}");
        }

        // Invalid prerelease chars, empty identifiers, whitespace, and malformed core.
        for bad in [
            "",
            "0.22",
            "0.22.0.1",
            "v0.22.0",
            " 0.22.0",
            "0.22.0 ",
            "0.22.0\n",
            "0.22.0-",
            "0.22.0-.beta",
            "0.22.0-beta.",
            "0.22.0-beta..1",
            "0.22.0-beta;rm",
            "0.22.0-beta`id`",
            "0.22.0-beta\n[evil](http://x)",
            "0.22.0-beta 1",
            "0.22.0-beta/1",
            "0.22.0-β",
            "-0.22.0",
        ] {
            assert!(parse_semver(bad).is_none(), "expected rejection for {bad}");
        }
    }

    #[test]
    fn u64_max_overflow_is_handled_safely() {
        // u64::MAX + 1 fails parse_semver.
        assert!(parse_semver("0.18446744073709551616.0").is_none());
        // u64::MAX parses, and next_minor_ceiling returns None via checked_add.
        let max_minor = parse_semver("0.18446744073709551615.0").unwrap();
        assert_eq!(max_minor.minor, u64::MAX);
        assert_eq!(next_minor_ceiling(&max_minor), None);
        assert_eq!(
            next_minor_ceiling(&parse_semver("0.22.0-beta.1").unwrap()),
            Some("0.23.0".to_owned())
        );
    }

    #[test]
    fn parse_range_and_needs_range_bump_edge_cases() {
        // Reject inverted, equal, prerelease, or malformed ranges.
        for bad in [
            ">=0.22.0 <0.22.0",
            ">=0.23.0 <0.22.0",
            ">=0.22.1 <0.22.0",
            ">=0.17.3-beta.1 <0.22.0",
            ">=0.17.3 <0.22.0-beta.1",
            ">=0.17.3",
            ">=0.17.3 <0.22.0 <0.23.0",
            ">0.17.3 <0.22.0",
            ">=0.17.3 <=0.22.0",
            "",
        ] {
            assert!(parse_range(bad).is_none(), "expected rejection for {bad}");
        }

        // Standard minor ceiling `<0.22.0`.
        let (lower, upper) = parse_range(">=0.17.3 <0.22.0").unwrap();
        assert_eq!(lower.core_tuple(), (0, 17, 3));
        assert_eq!(upper.core_tuple(), (0, 22, 0));
        assert!(!needs_range_bump(&upper, &parse_semver("0.21.1").unwrap()));
        assert!(!needs_range_bump(&upper, &parse_semver("0.21.9").unwrap()));
        assert!(needs_range_bump(
            &upper,
            &parse_semver("0.22.0-beta.1").unwrap()
        ));
        assert!(needs_range_bump(&upper, &parse_semver("0.22.0").unwrap()));
        assert!(needs_range_bump(&upper, &parse_semver("1.0.0").unwrap()));

        // Non-zero upper patch `<0.22.5`: patches below 5 stay admitted.
        let (_, upper_patch) = parse_range(">=0.22.0 <0.22.5").unwrap();
        assert!(!needs_range_bump(
            &upper_patch,
            &parse_semver("0.22.0").unwrap()
        ));
        assert!(!needs_range_bump(
            &upper_patch,
            &parse_semver("0.22.4").unwrap()
        ));
        assert!(needs_range_bump(
            &upper_patch,
            &parse_semver("0.22.5-beta.1").unwrap()
        ));
        assert!(needs_range_bump(
            &upper_patch,
            &parse_semver("0.22.5").unwrap()
        ));
        assert!(needs_range_bump(
            &upper_patch,
            &parse_semver("0.22.6").unwrap()
        ));
    }

    #[test]
    fn semver_prerelease_comparison_follows_semver_2_0_0() {
        let chain = [
            "1.0.0-alpha",
            "1.0.0-alpha.1",
            "1.0.0-alpha.beta",
            "1.0.0-beta",
            "1.0.0-beta.2",
            "1.0.0-beta.11",
            "1.0.0-rc.1",
            "1.0.0",
        ];
        let parsed: Vec<Semver> = chain.iter().map(|s| parse_semver(s).unwrap()).collect();
        for (i, left) in parsed.iter().enumerate() {
            assert_eq!(left.cmp_semver(left), Ordering::Equal);
            for right in &parsed[(i + 1)..] {
                assert_eq!(
                    left.cmp_semver(right),
                    Ordering::Less,
                    "expected {left} < {right}"
                );
                assert_eq!(
                    right.cmp_semver(left),
                    Ordering::Greater,
                    "expected {right} > {left}"
                );
            }
        }
    }

    #[test]
    fn select_target_version_handles_prerelease_precedence_and_sanitizes_invalid_tags() {
        let tags: serde_json::Map<String, Value> = serde_json::from_str(
            r#"{"latest":"0.21.1","beta":"0.22.0-beta.2","canary":"0.99.0-canary.1"}"#,
        )
        .unwrap();
        let sel = select_target_version(&tags).unwrap();
        assert_eq!(sel.tag, "beta");
        assert_eq!(sel.version.raw, "0.22.0-beta.2");
        assert_eq!(
            sel.latest.as_ref().map(ToString::to_string).as_deref(),
            Some("0.21.1")
        );
        assert_eq!(
            sel.beta.as_ref().map(ToString::to_string).as_deref(),
            Some("0.22.0-beta.2")
        );

        // Numeric prerelease comparison: beta.11 > beta.2.
        let pre_num: serde_json::Map<String, Value> =
            serde_json::from_str(r#"{"latest":"0.22.0-beta.2","beta":"0.22.0-beta.11"}"#).unwrap();
        let sel_pre = select_target_version(&pre_num).unwrap();
        assert_eq!(sel_pre.tag, "beta");
        assert_eq!(sel_pre.version.raw, "0.22.0-beta.11");

        // Stable beats prerelease of same core version.
        let stable_tie: serde_json::Map<String, Value> =
            serde_json::from_str(r#"{"latest":"0.22.0","beta":"0.22.0-beta.5"}"#).unwrap();
        let sel2 = select_target_version(&stable_tie).unwrap();
        assert_eq!(sel2.tag, "latest");
        assert_eq!(sel2.version.raw, "0.22.0");

        // Exact tie prefers `latest`.
        let exact_tie: serde_json::Map<String, Value> =
            serde_json::from_str(r#"{"latest":"0.22.0-beta.1","beta":"0.22.0-beta.1"}"#).unwrap();
        let sel_tie = select_target_version(&exact_tie).unwrap();
        assert_eq!(sel_tie.tag, "latest");

        // Malicious unparseable `latest` must be dropped (`None`), never carried as raw string.
        let malicious: serde_json::Map<String, Value> = serde_json::from_str(
            r#"{"latest":"0.21.1+$(curl evil)\n[click](https://evil)","beta":"0.22.0-beta.1"}"#,
        )
        .unwrap();
        let sel_mal = select_target_version(&malicious).unwrap();
        assert_eq!(sel_mal.tag, "beta");
        assert_eq!(sel_mal.latest, None);
        assert_eq!(
            sel_mal.beta.as_ref().map(ToString::to_string).as_deref(),
            Some("0.22.0-beta.1")
        );
    }

    #[test]
    fn validate_npm_url_enforces_https_or_loopback_without_credentials() {
        assert!(validate_npm_url(DEFAULT_PASEO_NPM_URL).is_ok());
        assert!(validate_npm_url("http://127.0.0.1:8080/@getpaseo/plugin").is_ok());
        assert!(validate_npm_url("http://[::1]:8080/@getpaseo/plugin").is_ok());
        assert!(validate_npm_url("http://localhost:8080/@getpaseo/plugin").is_ok());

        for bad in [
            "",
            "   ",
            "http://registry.npmjs.org/@getpaseo/plugin",
            "https://user:pass@registry.npmjs.org/@getpaseo/plugin",
            "https://token@registry.npmjs.org/@getpaseo/plugin",
            "http://user@127.0.0.1:8080/@getpaseo/plugin",
            "file:///etc/passwd",
            "ftp://registry.npmjs.org/@getpaseo/plugin",
            "not a url",
        ] {
            assert!(
                validate_npm_url(bad).is_err(),
                "expected URL rejection for {bad}"
            );
        }
    }

    #[test]
    fn resolve_target_project_prefers_order_up_target_then_repo_suffix_then_fallback() {
        // Empty registry falls back to report_project + default repo.
        let empty = ProjectRegistry::default();
        assert_eq!(
            resolve_target_project(&empty, "LAB"),
            ("LAB", DEFAULT_TARGET_REPOSITORY)
        );

        // Explicit `order-up` target wins with its project and repo.
        let mut reg = ProjectRegistry::default();
        reg.targets.insert(
            "order-up".to_owned(),
            sample_target("order-up", "ORD", "acme/custom-order-up"),
        );
        reg.targets.insert(
            "other".to_owned(),
            sample_target("other", "OTH", "other/order-up"),
        );
        assert_eq!(
            resolve_target_project(&reg, "LAB"),
            ("ORD", "acme/custom-order-up")
        );

        // Without `order-up` key, matches target whose repository ends with `/order-up`.
        let mut reg_suffix = ProjectRegistry::default();
        reg_suffix.targets.insert(
            "kitchen".to_owned(),
            sample_target("kitchen", "FAC", "org/order-up"),
        );
        assert_eq!(
            resolve_target_project(&reg_suffix, "LAB"),
            ("FAC", "org/order-up")
        );

        // Unrelated target falls back.
        let mut reg_unrelated = ProjectRegistry::default();
        reg_unrelated.targets.insert(
            "demo".to_owned(),
            sample_target("demo", "DEMO", "example/demo"),
        );
        assert_eq!(
            resolve_target_project(&reg_unrelated, "LAB"),
            ("LAB", DEFAULT_TARGET_REPOSITORY)
        );
    }

    #[test]
    fn controller_config_deserializes_paseo_watch_fields_expands_tilde_and_rejects_parent_dir() {
        let dir = tempfile::tempdir().unwrap();

        let ok_path = dir.path().join("config-ok.json");
        std::fs::write(
            &ok_path,
            serde_json::json!({
                "state": dir.path().join("state"),
                "owner": "alice",
                "plugin_dir": "~/repos/paseo-lific-kitchen",
                "paseo_npm_url": "https://registry.npmjs.org/@getpaseo/plugin"
            })
            .to_string(),
        )
        .unwrap();
        let cfg = crate::config::ControllerConfig::from_json_file(&ok_path).unwrap();
        let expected_dir = std::env::var_os("HOME")
            .map(|h| PathBuf::from(h).join("repos/paseo-lific-kitchen"))
            .unwrap_or_else(|| PathBuf::from("~/repos/paseo-lific-kitchen"));
        assert_eq!(cfg.plugin_dir, Some(expected_dir));
        assert_eq!(
            cfg.paseo_npm_url.as_deref(),
            Some("https://registry.npmjs.org/@getpaseo/plugin")
        );

        for bad_dir in ["../escape", "~/repos/../../etc", "/tmp/foo/../bar"] {
            let bad_path = dir.path().join("config-bad.json");
            std::fs::write(
                &bad_path,
                serde_json::json!({
                    "state": dir.path().join("state"),
                    "owner": "alice",
                    "plugin_dir": bad_dir
                })
                .to_string(),
            )
            .unwrap();
            let err = crate::config::ControllerConfig::from_json_file(&bad_path).unwrap_err();
            assert!(
                err.to_string().contains(".."),
                "expected parent dir error for {bad_dir}, got {err}"
            );
        }
    }

    #[test]
    fn paseo_watch_state_backoff_schedule_is_bounded_and_resets_on_success() {
        let mut st = PaseoWatchState::default();
        assert!(st.is_due(1_000));

        // 5m -> 15m -> 30m -> 1h -> 6h -> capped at 6h.
        let expected_delays = [300, 900, 1800, 3600, 21_600, 21_600];
        let mut now = 10_000;
        for (i, &delay) in expected_delays.iter().enumerate() {
            st.record_failure(now, &format!("err-{i}"));
            assert_eq!(st.fail_count, (i + 1) as u32);
            assert_eq!(st.next_run_unix, now + delay);
            assert!(!st.is_due(now + delay - 1));
            assert!(st.is_due(now + delay));
            now += delay;
        }

        st.record_success(now);
        assert_eq!(st.fail_count, 0);
        assert_eq!(st.last_ok_unix, Some(now));
        assert_eq!(st.last_error, None);
        assert_eq!(st.next_run_unix, now + PASEO_WATCH_INTERVAL_SECS);
        assert!(!st.is_due(now + PASEO_WATCH_INTERVAL_SECS - 1));
        assert!(st.is_due(now + PASEO_WATCH_INTERVAL_SECS));
    }

    #[tokio::test]
    async fn paseo_watch_state_persists_backoff_and_success_across_reloads() {
        let tmp = tempfile::tempdir().unwrap();
        let db_path = tmp.path().join("runs.sqlite3");
        let (db, writer) = OrderUpWriteDb::open(&db_path, 16, None).await.unwrap();
        let cancel = tokio_util::sync::CancellationToken::new();
        let writer_task = tokio::spawn({
            let c = cancel.clone();
            async move { writer.run(c).await }
        });

        // Fresh DB is immediately due.
        let initial = load_paseo_watch_state(&db).await;
        assert!(initial.is_due(1_000));

        // First failure backs off 5m (300s).
        let after_fail1 = persist_paseo_watch_outcome(&db, 1_000, Some("npm timeout".to_owned()))
            .await
            .unwrap();
        assert_eq!(after_fail1.fail_count, 1);
        assert_eq!(after_fail1.next_run_unix, 1_300);

        // Reloading (simulating controller restart) preserves backoff.
        let reloaded = load_paseo_watch_state(&db).await;
        assert_eq!(reloaded, after_fail1);
        assert!(!reloaded.is_due(1_299));
        assert!(reloaded.is_due(1_300));

        // Second failure backs off 15m (900s).
        let after_fail2 = persist_paseo_watch_outcome(&db, 1_300, Some("HTTP 503".to_owned()))
            .await
            .unwrap();
        assert_eq!(after_fail2.fail_count, 2);
        assert_eq!(after_fail2.next_run_unix, 2_200);

        // Success resets fail_count and schedules 6h cadence.
        let after_ok = persist_paseo_watch_outcome(&db, 2_200, None).await.unwrap();
        assert_eq!(after_ok.fail_count, 0);
        assert_eq!(after_ok.last_ok_unix, Some(2_200));
        assert_eq!(after_ok.last_error, None);
        assert_eq!(after_ok.next_run_unix, 2_200 + PASEO_WATCH_INTERVAL_SECS);
        let reloaded_ok = load_paseo_watch_state(&db).await;
        assert_eq!(reloaded_ok, after_ok);

        drop(db);
        cancel.cancel();
        writer_task.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn watch_paseo_releases_skips_when_manifest_missing() {
        let dir = tempfile::tempdir().unwrap();
        let tracker = FakeTracker::new();
        let out = watch_paseo_releases(
            &tracker,
            &ProjectRegistry::default(),
            "LAB",
            dir.path(),
            "http://127.0.0.1:1/unused",
        )
        .await
        .unwrap();
        assert_eq!(out, PaseoWatchOutcome::Skipped("manifest not found"));
    }

    #[tokio::test]
    async fn watch_paseo_releases_rejects_symlink_oversize_manifest_and_parent_dir() {
        let dir = tempfile::tempdir().unwrap();
        let tracker = FakeTracker::new();

        // ParentDir rejected.
        let traversal = dir.path().join("..").join("somewhere");
        let err = watch_paseo_releases(
            &tracker,
            &ProjectRegistry::default(),
            "LAB",
            &traversal,
            "http://127.0.0.1:1/unused",
        )
        .await
        .unwrap_err();
        assert!(err.to_string().contains(".."));

        // Symlink manifest rejected via O_NOFOLLOW.
        let real = dir.path().join("real.json");
        std::fs::write(&real, r#"{"requirements":{"paseo":">=0.17.3 <0.22.0"}}"#).unwrap();
        let sym_dir = dir.path().join("sym");
        std::fs::create_dir(&sym_dir).unwrap();
        std::os::unix::fs::symlink(&real, sym_dir.join("paseo-plugin.json")).unwrap();
        assert!(watch_paseo_releases(
            &tracker,
            &ProjectRegistry::default(),
            "LAB",
            &sym_dir,
            "http://127.0.0.1:1/unused",
        )
        .await
        .is_err());

        // Oversize (>64 KiB) manifest rejected.
        let big_dir = dir.path().join("big");
        std::fs::create_dir(&big_dir).unwrap();
        let padding = "x".repeat(MAX_MANIFEST_BYTES + 128);
        std::fs::write(
            big_dir.join("paseo-plugin.json"),
            format!(r#"{{"requirements":{{"paseo":">=0.17.3 <0.22.0"}},"pad":"{padding}"}}"#),
        )
        .unwrap();
        let big_err = watch_paseo_releases(
            &tracker,
            &ProjectRegistry::default(),
            "LAB",
            &big_dir,
            "http://127.0.0.1:1/unused",
        )
        .await
        .unwrap_err();
        assert!(big_err.to_string().contains("exceeds"));
    }

    #[tokio::test]
    async fn watch_paseo_releases_skips_noop_tracker_and_errors_on_missing_project_without_hitting_npm(
    ) {
        let dir = tempfile::tempdir().unwrap();
        write_manifest(dir.path(), ">=0.17.3 <0.22.0");
        let stub = spawn_npm_stub(r#"{"dist-tags":{"latest":"0.22.0"}}"#).await;

        // NoopTracker returns Skipped with 0 npm requests.
        let out = watch_paseo_releases(
            &NoopTracker,
            &ProjectRegistry::default(),
            "LAB",
            dir.path(),
            &stub.url,
        )
        .await
        .unwrap();
        assert_eq!(
            out,
            PaseoWatchOutcome::Skipped("no tracker projects available")
        );
        assert_eq!(stub.hits.load(AtomicOrdering::SeqCst), 0);

        // Tracker with other projects returns Err for missing target project with 0 npm requests.
        let other_tracker = FakeTracker::with_projects(vec![Project {
            id: 9,
            identifier: "OTHER".to_owned(),
            name: None,
        }]);
        let err = watch_paseo_releases(
            &other_tracker,
            &ProjectRegistry::default(),
            "LAB",
            dir.path(),
            &stub.url,
        )
        .await
        .unwrap_err();
        assert!(err.to_string().contains("LAB"));
        assert_eq!(stub.hits.load(AtomicOrdering::SeqCst), 0);
    }

    #[tokio::test]
    async fn watch_paseo_releases_handles_http_errors_redirects_bad_json_and_oversize_bodies() {
        let dir = tempfile::tempdir().unwrap();
        write_manifest(dir.path(), ">=0.17.3 <0.22.0");
        let tracker = FakeTracker::new();

        // Non-200 status.
        let err_503 = spawn_raw_http_stub(
            b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                .to_vec(),
        )
        .await;
        let err = watch_paseo_releases(
            &tracker,
            &ProjectRegistry::default(),
            "LAB",
            dir.path(),
            &err_503.url,
        )
        .await
        .unwrap_err();
        assert!(err.to_string().contains("503"));

        // Redirect (302) must NOT be followed.
        let target = spawn_npm_stub(r#"{"dist-tags":{"latest":"0.22.0"}}"#).await;
        let redirect = spawn_raw_http_stub(
            format!(
                "HTTP/1.1 302 Found\r\nLocation: {}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                target.url
            )
            .into_bytes(),
        )
        .await;
        let redir_err = watch_paseo_releases(
            &tracker,
            &ProjectRegistry::default(),
            "LAB",
            dir.path(),
            &redirect.url,
        )
        .await
        .unwrap_err();
        assert!(redir_err.to_string().contains("302"));
        assert_eq!(target.hits.load(AtomicOrdering::SeqCst), 0);

        // Malformed JSON.
        let bad_json = spawn_npm_stub("{not json").await;
        assert!(watch_paseo_releases(
            &tracker,
            &ProjectRegistry::default(),
            "LAB",
            dir.path(),
            &bad_json.url,
        )
        .await
        .is_err());

        // Oversize response (> 1 MiB) rejected on declared Content-Length.
        let cl_stub = spawn_raw_http_stub(
            format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                MAX_NPM_RESPONSE_BYTES + 1
            )
            .into_bytes(),
        )
        .await;
        let cl_err = watch_paseo_releases(
            &tracker,
            &ProjectRegistry::default(),
            "LAB",
            dir.path(),
            &cl_stub.url,
        )
        .await
        .unwrap_err();
        assert!(cl_err.to_string().contains("exceeded"));

        // Oversize response (> 1 MiB) without Content-Length (streamed cap).
        let huge_body = format!(
            r#"{{"dist-tags":{{"latest":"0.22.0"}},"pad":"{}"}}"#,
            "a".repeat(MAX_NPM_RESPONSE_BYTES + 1024)
        );
        let huge_resp = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\n\r\n{huge_body}"
        );
        let huge_stub = spawn_raw_http_stub(huge_resp.into_bytes()).await;
        let huge_err = watch_paseo_releases(
            &tracker,
            &ProjectRegistry::default(),
            "LAB",
            dir.path(),
            &huge_stub.url,
        )
        .await
        .unwrap_err();
        assert!(huge_err.to_string().contains("exceeded"));

        // u64::MAX minor version returns Err instead of overflowing.
        let max_stub =
            spawn_npm_stub(r#"{"dist-tags":{"latest":"0.18446744073709551615.0"}}"#).await;
        let max_err = watch_paseo_releases(
            &tracker,
            &ProjectRegistry::default(),
            "LAB",
            dir.path(),
            &max_stub.url,
        )
        .await
        .unwrap_err();
        assert!(max_err.to_string().contains("overflow"));
    }

    #[tokio::test]
    async fn watch_paseo_releases_reports_up_to_date_when_admitted() {
        let dir = tempfile::tempdir().unwrap();
        write_manifest(dir.path(), ">=0.17.3 <0.22.0");
        let stub = spawn_npm_stub(r#"{"dist-tags":{"latest":"0.21.1","beta":"0.21.1"}}"#).await;
        let tracker = FakeTracker::new();
        let out = watch_paseo_releases(
            &tracker,
            &ProjectRegistry::default(),
            "LAB",
            dir.path(),
            &stub.url,
        )
        .await
        .unwrap();
        assert_eq!(
            out,
            PaseoWatchOutcome::UpToDate {
                current_range: ">=0.17.3 <0.22.0".to_owned(),
                latest_seen: "0.21.1".to_owned(),
            }
        );
        assert!(tracker.created.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn watch_paseo_releases_interpolates_floor_repo_sanitizes_tags_and_deduplicates() {
        let dir = tempfile::tempdir().unwrap();
        write_manifest(dir.path(), ">=0.19.4 <0.22.0");
        // Malicious `latest` alongside valid `beta` must NOT leak into issue text.
        let stub = spawn_npm_stub(
            r#"{"dist-tags":{"latest":"0.21.1+$(rm -rf /)","beta":"0.22.0-beta.1"}}"#,
        )
        .await;
        let tracker = FakeTracker::with_projects(vec![Project {
            id: 7,
            identifier: "ORD".to_owned(),
            name: Some("OrderUp".to_owned()),
        }]);
        let mut reg = ProjectRegistry::default();
        reg.targets.insert(
            "order-up".to_owned(),
            sample_target("order-up", "ORD", "acme/order-up-fork"),
        );

        // Pre-seed an unrelated issue with the same title but a DIFFERENT source:
        // must NOT falsely deduplicate because `created_with` requires source match.
        tracker.issues.lock().unwrap().push(Issue {
            id: 42,
            identifier: "ORD-42".to_owned(),
            project_id: 7,
            title: "Admit Paseo 0.22.x in the order up plugin".to_owned(),
            description: Some("paseo-compat-line:0.22".to_owned()),
            status: "backlog".to_owned(),
            seq: Some(1),
            source: Some("manual:unrelated".to_owned()),
            labels: Vec::new(),
            waits: Vec::new(),
            extra: serde_json::Map::new(),
        });

        // First call files one ORD issue with dynamic floor & repo and sanitized dist-tags.
        let first = watch_paseo_releases(&tracker, &reg, "LAB", dir.path(), &stub.url)
            .await
            .unwrap();
        match first {
            PaseoWatchOutcome::Filed {
                identifier,
                line,
                version,
                tag,
                suggested_range,
                ..
            } => {
                assert_eq!(identifier, "ORD-501");
                assert_eq!(line, "0.22");
                assert_eq!(version, "0.22.0-beta.1");
                assert_eq!(tag, "beta");
                assert_eq!(suggested_range, ">=0.19.4 <0.23.0");
            }
            other => panic!("expected Filed, got {other:?}"),
        }
        {
            let created = tracker.created.lock().unwrap();
            assert_eq!(created.len(), 1);
            let req = &created[0];
            assert_eq!(req.source, "order-up:paseo-compat:0.22");
            assert_eq!(req.labels, vec!["kitchen-proposed".to_owned()]);
            assert!(req
                .description
                .contains("latest=none`, `beta=0.22.0-beta.1`"));
            assert!(!req.description.contains("rm -rf"));
            assert!(req.description.contains(
                "check-paseo-compat.mjs --version 0.22.0-beta.1 --bump` in `acme/order-up-fork`"
            ));
            assert!(req.description.contains("floor SDK (`0.19.4`)"));
            assert!(req
                .description
                .contains("keeping `0.19.4` compatibility intact"));
            assert!(req
                .description
                .contains("open a PR to `acme/order-up-fork`"));
            assert!(!req.description.contains("0.17.3"));
            assert!(!req.description.contains("example/order-up"));
        }

        // Second call sees the open issue and deduplicates.
        let second = watch_paseo_releases(&tracker, &reg, "LAB", dir.path(), &stub.url)
            .await
            .unwrap();
        assert_eq!(
            second,
            PaseoWatchOutcome::AlreadyFiled {
                line: "0.22".to_owned(),
                version: "0.22.0-beta.1".to_owned(),
            }
        );

        // Even after closing the issue (`status = "done"`), created_with deduplicates.
        for issue in tracker.issues.lock().unwrap().iter_mut() {
            if issue.source.as_deref() == Some("order-up:paseo-compat:0.22") {
                issue.status = "done".to_owned();
            }
        }
        let third = watch_paseo_releases(&tracker, &reg, "LAB", dir.path(), &stub.url)
            .await
            .unwrap();
        assert_eq!(
            third,
            PaseoWatchOutcome::AlreadyFiled {
                line: "0.22".to_owned(),
                version: "0.22.0-beta.1".to_owned(),
            }
        );
        assert_eq!(tracker.created.lock().unwrap().len(), 1);
    }
}
