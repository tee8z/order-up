//! Exact-revision deployment receipt collector (`factory/rollout_receipts.py`).
//!
//! Reads Prometheus textfile snapshots written by `lab-autodeploy` (verifying
//! regular file + `O_NOFOLLOW` + owner/permissions + `<= 1 MiB`), records them
//! via [`OrderUpWriteDb::record_delivery_rollout`], and resolves observed
//! commits to merged GitHub PRs.

use std::collections::{BTreeMap, BTreeSet};
use std::fs::OpenOptions;
use std::io::Read;
use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::sync::OnceLock;

use anyhow::{anyhow, ensure, Result};
use regex::Regex;
use serde::Deserialize;
use serde_json::Value;

use order_up_adapters::command::{run_checked, CommandRunner, CommandSpec};
use order_up_core::config::ProjectRegistry;
use order_up_db::{OrderUpWriteDb, RecordDeliveryRolloutRequest};

pub const MAX_TEXTFILE_BYTES: usize = 1024 * 1024;

#[derive(Debug, Clone)]
pub struct AppBinding {
    pub target: String,
    pub repository: String,
    pub branch: String,
    pub environment: String,
    pub profile_hash: String,
}

#[derive(Debug, Clone)]
pub struct RolloutSource {
    pub name: String,
    pub path: PathBuf,
    pub apps: BTreeMap<String, AppBinding>,
}

#[derive(Debug, Deserialize)]
struct SourcesToml {
    version: i64,
    #[serde(default)]
    sources: BTreeMap<String, SourceEntryToml>,
    #[serde(default)]
    bindings: BTreeMap<String, BindingEntryToml>,
}

#[derive(Debug, Deserialize)]
struct SourceEntryToml {
    path: PathBuf,
}

#[derive(Debug, Deserialize)]
struct BindingEntryToml {
    source: String,
    target: String,
    repository: String,
    environment: String,
    apps: Vec<String>,
}

fn name_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"^[a-z][a-z0-9-]{0,63}$").unwrap())
}

/// Load and validate `deployment-sources.toml` against enrolled projects.
pub fn load_sources(
    path: &Path,
    registry: &ProjectRegistry,
) -> Result<BTreeMap<String, RolloutSource>> {
    let raw = std::fs::read_to_string(path)?;
    let parsed: SourcesToml = toml::from_str(&raw)?;
    ensure!(
        parsed.version == 1,
        "Unsupported deployment receipt configuration"
    );

    let mut sources = BTreeMap::new();
    for (key, item) in parsed.sources {
        if !name_re().is_match(&key) || !item.path.is_absolute() {
            continue;
        }
        sources.insert(
            key.clone(),
            RolloutSource {
                name: key,
                path: item.path,
                apps: BTreeMap::new(),
            },
        );
    }

    let mut invalid = BTreeSet::new();
    for binding in parsed.bindings.values() {
        let Some(src) = sources.get_mut(&binding.source) else {
            continue;
        };
        let Some(profile) = registry.targets.get(&binding.target) else {
            invalid.insert(binding.source.clone());
            continue;
        };
        if !profile.repository.eq_ignore_ascii_case(&binding.repository)
            || !name_re().is_match(&binding.environment)
            || binding.apps.is_empty()
        {
            invalid.insert(binding.source.clone());
            continue;
        }
        let profile_hash = profile.digest();
        for app in &binding.apps {
            if !name_re().is_match(app) || src.apps.contains_key(app) {
                invalid.insert(binding.source.clone());
                break;
            }
            src.apps.insert(
                app.clone(),
                AppBinding {
                    target: binding.target.clone(),
                    repository: profile.repository.to_ascii_lowercase(),
                    branch: profile.branch.clone(),
                    environment: binding.environment.clone(),
                    profile_hash: profile_hash.clone(),
                },
            );
        }
    }
    sources.retain(|k, _| !invalid.contains(k));
    Ok(sources)
}

/// Safely read a Prometheus rollout textfile verifying `O_NOFOLLOW`, regular
/// file, optional expected owner UID, non-group/world-writable mode, and `<= 1 MiB`.
pub fn read_snapshot_text(path: &Path, expected_owner_uid: Option<u32>) -> Result<String> {
    let file = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(path)?;
    let meta = file.metadata()?;
    ensure!(
        meta.is_file(),
        "The deployment metrics must be a regular file"
    );
    if let Some(uid) = expected_owner_uid {
        ensure!(
            meta.uid() == uid && (meta.mode() & 0o022) == 0,
            "The deployment metrics must be published by the configured system owner"
        );
    }
    let mut buf = Vec::new();
    file.take((MAX_TEXTFILE_BYTES + 1) as u64)
        .read_to_end(&mut buf)?;
    ensure!(
        buf.len() <= MAX_TEXTFILE_BYTES,
        "Deployment metrics exceed one MiB"
    );
    Ok(String::from_utf8(buf)?)
}

/// Parse autodeploy Prometheus metrics into validated rollout records.
pub fn parse_readings(
    text: &str,
    source_name: &str,
    apps: &BTreeMap<String, AppBinding>,
    observed_unix: f64,
) -> Result<Vec<RecordDeliveryRolloutRequest>> {
    static LINE_RE: OnceLock<Regex> = OnceLock::new();
    let re = LINE_RE.get_or_init(|| {
        Regex::new(
            r#"^lab_autodeploy_(deployed_info|rollout_started_timestamp_seconds|rollout_completed_timestamp_seconds|rollout_duration_seconds)\{app="([a-z][a-z0-9-]*)",revision="([a-f0-9]{40})"\} ([^ ]+)$"#,
        )
        .unwrap()
    });

    // app -> revision -> metric_kind -> Option<f64> (None means duplicate or invalid)
    let mut grouped: BTreeMap<String, BTreeMap<String, BTreeMap<String, Option<f64>>>> =
        BTreeMap::new();

    for line in text.lines() {
        if let Some(caps) = re.captures(line) {
            let kind = &caps[1];
            let app = &caps[2];
            let rev = &caps[3];
            if !apps.contains_key(app) {
                continue;
            }
            let val = caps[4]
                .parse::<f64>()
                .ok()
                .filter(|v| v.is_finite() && *v >= 0.0);
            let fields = grouped
                .entry(app.to_owned())
                .or_default()
                .entry(rev.to_owned())
                .or_default();
            if fields.contains_key(kind) {
                fields.insert(kind.to_owned(), None);
            } else {
                fields.insert(kind.to_owned(), val);
            }
        } else if line.starts_with("lab_autodeploy_deployed_info{")
            || line.starts_with("lab_autodeploy_rollout_")
        {
            return Err(anyhow!("Malformed deployment metric"));
        }
    }

    let mut out = Vec::new();
    for (app, versions) in grouped {
        if versions.len() != 1 {
            continue;
        }
        let (revision, fields) = versions.into_iter().next().expect("one revision");
        if fields.get("deployed_info").copied().flatten() != Some(1.0) {
            continue;
        }
        let binding = &apps[&app];
        let mut started = fields
            .get("rollout_started_timestamp_seconds")
            .copied()
            .flatten();
        let mut finished = fields
            .get("rollout_completed_timestamp_seconds")
            .copied()
            .flatten();
        let mut duration = fields.get("rollout_duration_seconds").copied().flatten();

        let timing_valid = matches!(
            (started, finished, duration),
            (Some(s), Some(f), Some(_)) if s > 0.0 && s <= f && f <= observed_unix + 5.0
        );
        if !timing_valid {
            started = None;
            finished = None;
            duration = None;
        }

        out.push(RecordDeliveryRolloutRequest {
            source: source_name.to_owned(),
            app,
            target: binding.target.clone(),
            repository: binding.repository.clone(),
            branch: binding.branch.clone(),
            environment: binding.environment.clone(),
            profile_hash: binding.profile_hash.clone(),
            revision,
            started,
            finished,
            duration,
            observed: observed_unix,
        });
    }
    Ok(out)
}

/// Collect rollout snapshots from all configured sources into `OrderUpWriteDb`.
pub async fn collect_rollouts(
    db: &OrderUpWriteDb,
    sources: &BTreeMap<String, RolloutSource>,
    observed_unix: f64,
    expected_owner_uid: Option<u32>,
) -> usize {
    let mut recorded = 0usize;
    for (name, spec) in sources {
        let Ok(text) = read_snapshot_text(&spec.path, expected_owner_uid) else {
            continue;
        };
        let Ok(records) = parse_readings(&text, name, &spec.apps, observed_unix) else {
            continue;
        };
        for rec in records {
            if let Ok(true) = db.record_delivery_rollout(rec).await {
                recorded += 1;
            }
        }
    }
    recorded
}

/// Resolve due rollout commits to merged GitHub PR URLs (`rollout_receipts.py::resolve`).
pub async fn resolve_rollout_commits(
    db: &OrderUpWriteDb,
    runner: &dyn CommandRunner,
    sources: &BTreeMap<String, RolloutSource>,
    now_unix: f64,
) -> Result<usize> {
    let rows = db.due_rollout_commits(now_unix, 3).await?;
    if rows.is_empty() {
        return Ok(0);
    }
    let allowed: BTreeSet<(String, String)> = sources
        .values()
        .flat_map(|s| s.apps.values())
        .map(|b| (b.repository.clone(), b.branch.clone()))
        .collect();

    let mut resolved_count = 0usize;
    for (repo, revision, branch, first_seen) in rows {
        if !allowed.contains(&(repo.clone(), branch.clone())) {
            db.record_rollout_pr_links(repo, revision, branch, Vec::new(), now_unix + 86400.0)
                .await?;
            continue;
        }
        let endpoint = format!("repos/{repo}/commits/{revision}/pulls?per_page=100");
        let projection =
            ".[] | {number,html_url,merged_at,merge_commit_sha,repo:.base.repo.full_name,branch:.base.ref} | @json";
        let spec = CommandSpec::new(
            "gh",
            vec![
                "api".into(),
                "--paginate".into(),
                endpoint,
                "--jq".into(),
                projection.into(),
            ],
        )
        .with_timeout(std::time::Duration::from_secs(20));

        let (links, retry) = match run_checked(runner, spec)
            .await
            .and_then(|o| o.stdout_utf8())
        {
            Ok(out) => {
                let mut urls = BTreeSet::new();
                for line in out.lines().filter(|l| !l.trim().is_empty()) {
                    if let Ok(p) = serde_json::from_str::<Value>(line) {
                        let merged = p.get("merged_at").and_then(Value::as_str).is_some();
                        let merge_sha = p.get("merge_commit_sha").and_then(Value::as_str);
                        let base_repo = p
                            .get("repo")
                            .and_then(Value::as_str)
                            .map(str::to_ascii_lowercase);
                        let base_branch = p.get("branch").and_then(Value::as_str);
                        let number = p.get("number").and_then(Value::as_u64).unwrap_or(0);
                        let html_url = p
                            .get("html_url")
                            .and_then(Value::as_str)
                            .map(str::to_ascii_lowercase);
                        let expected_url = format!("https://github.com/{repo}/pull/{number}");
                        if merged
                            && merge_sha == Some(revision.as_str())
                            && base_repo.as_deref() == Some(repo.as_str())
                            && base_branch == Some(branch.as_str())
                            && number > 0
                            && html_url.as_deref() == Some(expected_url.as_str())
                        {
                            urls.insert(expected_url);
                        }
                    }
                }
                let link_vec: Vec<String> = urls.into_iter().collect();
                let next = if !link_vec.is_empty() || (now_unix - first_seen) >= 30.0 * 86400.0 {
                    -1.0
                } else {
                    now_unix + 86400.0
                };
                if !link_vec.is_empty() {
                    resolved_count += link_vec.len();
                }
                (link_vec, next)
            }
            Err(_) => (Vec::new(), now_unix + 900.0),
        };

        db.record_rollout_pr_links(repo, revision, branch, links, retry)
            .await?;
    }
    Ok(resolved_count)
}
