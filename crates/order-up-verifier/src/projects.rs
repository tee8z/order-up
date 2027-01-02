//! Project policy registry, canonical JSON digest (matching Python `projects.digest`),
//! build-env allow-list, warm commands, and staging deployment Prometheus receipt verification.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::OnceLock;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{anyhow, bail, ensure, Context, Result};
use order_up_policy::stages::{StagePlan, MAX_ENV_MATRIX_CASES, MAX_ENV_VALUE_LEN, TUNABLE_ENV};
use regex::Regex;
use serde_json::{Map, Value};
use sha2::{Digest, Sha256};

const REQUIRED_ENROLLMENT_FIELDS: &[&str] =
    &["name", "project", "repository", "branch", "deployment"];

const OPTIONAL_ENROLLMENT_FIELDS: &[&str] = &[
    "status_context",
    "manifest",
    "signoff",
    "merge_method",
    "merge",
    "land",
    "remote",
    "approvers",
    "max_rebuilds",
    "worker",
    "allow_root_agents_md_edits",
    "post_review_comment",
    "auto_open_pr",
    "policy_review",
    "required_actions_checks",
    "areas",
    "dreams",
    "nightly",
    "pr_advance",
    "scorers",
    "data_tier",
];

fn project_id_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"^[A-Z][A-Z0-9]{0,4}$").expect("valid regex"))
}

fn target_id_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"^[a-z][a-z0-9-]{0,47}$").expect("valid regex"))
}

fn repo_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"^[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+$").expect("valid regex"))
}

fn hex40_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"^[a-f0-9]{40}$").expect("valid regex"))
}

/// Canonical JSON matching Python's `json.dumps(obj, sort_keys=True, separators=(',', ':'))`
/// (with ASCII escaping for non-ASCII codepoints) and SHA-256 hex digest.
pub fn canonical_json_bytes(value: &Value) -> Vec<u8> {
    let mut out = String::new();
    write_canonical_json(&mut out, value);
    out.into_bytes()
}

fn write_canonical_json(out: &mut String, value: &Value) {
    match value {
        Value::Null => out.push_str("null"),
        Value::Bool(b) => out.push_str(if *b { "true" } else { "false" }),
        Value::Number(n) => out.push_str(&n.to_string()),
        Value::String(s) => write_python_ascii_json_string(out, s),
        Value::Array(items) => {
            out.push('[');
            for (idx, item) in items.iter().enumerate() {
                if idx > 0 {
                    out.push(',');
                }
                write_canonical_json(out, item);
            }
            out.push(']');
        }
        Value::Object(map) => {
            let sorted: BTreeMap<&String, &Value> = map.iter().collect();
            out.push('{');
            for (idx, (k, v)) in sorted.into_iter().enumerate() {
                if idx > 0 {
                    out.push(',');
                }
                write_python_ascii_json_string(out, k);
                out.push(':');
                write_canonical_json(out, v);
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

/// SHA-256 digest matching Python `projects.digest(profile)`.
pub fn digest(value: &Value) -> String {
    hex::encode(Sha256::digest(canonical_json_bytes(value)))
}

/// Loads and validates `projects.toml` (version 2).
pub fn load_registry(path: &Path) -> Result<BTreeMap<String, Value>> {
    let raw = std::fs::read_to_string(path)
        .with_context(|| format!("read project registry {}", path.display()))?;
    let parsed: toml::Value = toml::from_str(&raw)?;
    let root = parsed
        .as_table()
        .ok_or_else(|| anyhow!("Unsupported order up project registry"))?;
    ensure!(
        root.get("version").and_then(toml::Value::as_integer) == Some(2),
        "Unsupported order up project registry"
    );
    let targets = root
        .get("targets")
        .and_then(toml::Value::as_table)
        .ok_or_else(|| anyhow!("Unsupported order up project registry"))?;

    let required_keys: BTreeSet<&str> = REQUIRED_ENROLLMENT_FIELDS.iter().copied().collect();
    let allowed_keys: BTreeSet<&str> = REQUIRED_ENROLLMENT_FIELDS
        .iter()
        .chain(OPTIONAL_ENROLLMENT_FIELDS.iter())
        .copied()
        .collect();
    let mut out = BTreeMap::new();
    for (key, profile_toml) in targets {
        let profile = profile_toml
            .as_table()
            .ok_or_else(|| anyhow!("Invalid profile table for {key}"))?;
        if profile.contains_key("checks") || profile.contains_key("stages") {
            bail!("Declare checks and stages in the repository’s stage manifest, not in projects.toml: {key}");
        }
        let present_keys: BTreeSet<&str> = profile.keys().map(String::as_str).collect();
        if !required_keys.is_subset(&present_keys) || !present_keys.is_subset(&allowed_keys) {
            bail!(
                "Target {key} requires ({}) and allows optional ({})",
                REQUIRED_ENROLLMENT_FIELDS.join(", "),
                OPTIONAL_ENROLLMENT_FIELDS.join(", ")
            );
        }
        let mut obj = Map::new();
        for field in REQUIRED_ENROLLMENT_FIELDS {
            let val = profile
                .get(*field)
                .and_then(toml::Value::as_str)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| anyhow!("Target {key} field {field} must be a non-empty string"))?;
            obj.insert((*field).to_owned(), Value::String(val.to_owned()));
        }
        if let Some(raw_ctx) = profile.get("status_context") {
            let val = raw_ctx.as_str().filter(|s| !s.is_empty()).ok_or_else(|| {
                anyhow!("Target {key} field status_context must be a non-empty string")
            })?;
            obj.insert("status_context".to_owned(), Value::String(val.to_owned()));
        }
        if let Some(raw_manifest) = profile.get("manifest") {
            let val = raw_manifest
                .as_str()
                .filter(|s| order_up_core::config::is_valid_manifest_rel_path(s))
                .ok_or_else(|| {
                    anyhow!("Target {key} field manifest must be a safe relative .toml path")
                })?;
            obj.insert("manifest".to_owned(), Value::String(val.to_owned()));
        }
        if let Some(raw) = profile.get("policy_review") {
            let review: order_up_core::config::PolicyReview = raw.clone().try_into()?;
            review.validate()?;
            obj.insert("policy_review".to_owned(), serde_json::to_value(review)?);
        }
        if let Some(raw) = profile.get("required_actions_checks") {
            let checks: order_up_core::config::RequiredActionsChecks = raw
                .clone()
                .try_into()
                .map_err(|e| anyhow!("Target {key} field required_actions_checks: {e}"))?;
            obj.insert(
                "required_actions_checks".to_owned(),
                serde_json::to_value(checks)?,
            );
        }
        if let Some(raw) = profile.get("areas") {
            let areas: order_up_core::config::LessonAreas = raw
                .clone()
                .try_into()
                .map_err(|e| anyhow!("Target {key} field areas: {e}"))?;
            order_up_core::config::validate_lesson_areas(&areas)
                .map_err(|e| anyhow!("Target {key} field areas: {e}"))?;
        }
        if let Some(raw_dreams) = profile.get("dreams") {
            let dreams: order_up_core::dreams::TargetDreamsConfig =
                raw_dreams
                    .clone()
                    .try_into()
                    .map_err(|e| anyhow!("Target {key} field dreams: {e}"))?;
            dreams
                .validate()
                .map_err(|e| anyhow!("Target {key} field dreams: {e}"))?;
        }
        if let Some(raw_nightly) = profile.get("nightly") {
            let nightly: order_up_core::nightly::TargetNightlyConfig = raw_nightly
                .clone()
                .try_into()
                .map_err(|e| anyhow!("Target {key} field nightly: {e}"))?;
            nightly
                .validate()
                .map_err(|e| anyhow!("Target {key} field nightly: {e}"))?;
        }
        if let Some(raw_tier) = profile.get("data_tier") {
            let _: order_up_core::config::DataTier = raw_tier
                .clone()
                .try_into()
                .map_err(|e| anyhow!("Target {key} field data_tier: {e}"))?;
        }
        if let Some(raw_pr_advance) = profile.get("pr_advance") {
            let pr_advance: order_up_core::pr_advance::TargetPrAdvanceConfig = raw_pr_advance
                .clone()
                .try_into()
                .map_err(|e| anyhow!("Target {key} field pr_advance: {e}"))?;
            pr_advance
                .validate()
                .map_err(|e| anyhow!("Target {key} field pr_advance: {e}"))?;
        }
        if let Some(raw_scorers) = profile.get("scorers") {
            let scorers: order_up_core::scorers::TargetScorersConfig = raw_scorers
                .clone()
                .try_into()
                .map_err(|e| anyhow!("Target {key} field scorers: {e}"))?;
            scorers
                .validate()
                .map_err(|e| anyhow!("Target {key} field scorers: {e}"))?;
        }
        let policy = order_up_core::git_queue::MergePolicy::take_from_target(&mut profile.clone())?;
        if policy != Default::default() {
            obj.insert("merge".to_owned(), serde_json::to_value(&policy)?);
        }
        if let Some(raw_method) = profile.get("merge_method") {
            let val = raw_method
                .as_str()
                .filter(|s| matches!(*s, "squash" | "merge" | "rebase"))
                .ok_or_else(|| {
                    anyhow!("Target {key} field merge_method must be squash, merge, or rebase")
                })?;
            obj.insert("merge_method".to_owned(), Value::String(val.to_owned()));
        }
        if let Some(raw_signoff) = profile.get("signoff") {
            let val = raw_signoff
                .as_bool()
                .ok_or_else(|| anyhow!("Target {key} field signoff must be a boolean"))?;
            if val {
                obj.insert("signoff".to_owned(), Value::Bool(true));
            }
        }
        for field in ["post_review_comment", "allow_root_agents_md_edits"] {
            if let Some(raw) = profile.get(field) {
                let value = raw
                    .as_bool()
                    .ok_or_else(|| anyhow!("Target {key} field {field} must be a boolean"))?;
                if value {
                    if field == "allow_root_agents_md_edits"
                        && policy.land != order_up_core::git_queue::LandStrategy::Forge
                    {
                        bail!("Target {key} requires forge pull requests for {field}");
                    }
                    obj.insert(field.to_owned(), Value::Bool(true));
                }
            }
        }
        if let Some(raw_auto_open) = profile.get("auto_open_pr") {
            let val = raw_auto_open
                .as_bool()
                .ok_or_else(|| anyhow!("Target {key} field auto_open_pr must be a boolean"))?;
            if !val {
                obj.insert("auto_open_pr".to_owned(), Value::Bool(false));
            }
        }
        let project = obj["project"].as_str().unwrap();
        let repository = obj["repository"].as_str().unwrap();
        ensure!(
            project_id_re().is_match(project),
            "Lific project identifiers allow at most five letters or digits"
        );
        ensure!(target_id_re().is_match(key), "Invalid project target ID");
        ensure!(repo_re().is_match(repository), "Invalid repository");
        out.insert(key.clone(), Value::Object(obj));
    }
    Ok(out)
}

/// Resolve a target profile's optional out-of-tree stage manifest inside `data_dir`.
pub fn resolve_fallback_manifest(
    profile: &Value,
    data_dir: &Path,
) -> Result<Option<(String, PathBuf)>> {
    let Some(rel) = profile.get("manifest").and_then(Value::as_str) else {
        return Ok(None);
    };
    ensure!(
        order_up_core::config::is_valid_manifest_rel_path(rel),
        "Invalid out-of-tree manifest path `{rel}`"
    );
    Ok(Some((rel.to_owned(), data_dir.join(rel))))
}

pub fn target(key: &str, projects_path: &Path) -> Result<Value> {
    let profiles = load_registry(projects_path)?;
    profiles.get(key).cloned().ok_or_else(|| {
        anyhow!("Configure this repository’s verification profile before queuing work")
    })
}

/// Validates a stage's env overrides against the strict cross-language allow-list (`TUNABLE_ENV`).
pub fn build_env(requested: Option<&Value>) -> Result<BTreeMap<String, String>> {
    let Some(val) = requested else {
        return Ok(BTreeMap::new());
    };
    let map = val
        .as_object()
        .ok_or_else(|| anyhow!("Stage env must be a mapping"))?;
    let mut unknown = Vec::new();
    let mut out = BTreeMap::new();
    for (k, v) in map {
        if !TUNABLE_ENV.contains(&k.as_str()) {
            unknown.push(k.as_str());
        } else {
            let s = v
                .as_str()
                .ok_or_else(|| anyhow!("Stage env value for {k} must be a string"))?;
            ensure!(
                s.len() <= MAX_ENV_VALUE_LEN && !s.contains(['\0', '\n', '\r']),
                "Stage env value for {k} must be at most {MAX_ENV_VALUE_LEN} bytes without NUL or newline characters"
            );
            out.insert(k.clone(), s.to_owned());
        }
    }
    if !unknown.is_empty() {
        unknown.sort_unstable();
        bail!(
            "Stage env may only set build variables the verifier allows; refused: {}",
            unknown.join(", ")
        );
    }
    Ok(out)
}

/// Validates a stage's bounded `env_matrix` (1..=16 non-empty env override tables).
pub fn build_env_matrix(requested: Option<&Value>) -> Result<Vec<BTreeMap<String, String>>> {
    let Some(val) = requested else {
        return Ok(Vec::new());
    };
    let arr = val
        .as_array()
        .filter(|a| !a.is_empty() && a.len() <= MAX_ENV_MATRIX_CASES)
        .ok_or_else(|| {
            anyhow!("Stage env_matrix must list between 1 and {MAX_ENV_MATRIX_CASES} env tables")
        })?;
    let mut out = Vec::with_capacity(arr.len());
    for (idx, item) in arr.iter().enumerate() {
        let env = build_env(Some(item))?;
        ensure!(
            !env.is_empty(),
            "Stage env_matrix[{idx}] must be a non-empty mapping"
        );
        out.push(env);
    }
    Ok(out)
}

/// Computes fixed warm-up commands in verification stage directories (`environment_warm.py::commands`).
pub fn warm_commands(repo: &Path, policy: &StagePlan) -> Result<Vec<Value>> {
    let root = std::fs::canonicalize(repo)?;
    let mut result = Vec::new();
    let mut shells: BTreeSet<PathBuf> = BTreeSet::new();
    let mut workspaces: BTreeSet<PathBuf> = BTreeSet::new();

    for (_key, stage) in policy.runnable("verification") {
        let cwd_rel = stage.get("cwd").and_then(Value::as_str).unwrap_or(".");
        let joined = root.join(cwd_rel);
        if !joined.is_dir() {
            continue;
        }
        let cwd = std::fs::canonicalize(&joined)?;
        ensure!(cwd.starts_with(&root), "Stage cwd escapes repository");

        let mut dir_opt = None;
        let mut cursor: Option<&Path> = Some(cwd.as_path());
        while let Some(path) = cursor {
            if !path.starts_with(&root) {
                break;
            }
            if path.join("flake.nix").is_file() && path.join("flake.lock").is_file() {
                dir_opt = Some(path.to_path_buf());
                break;
            }
            cursor = path.parent();
        }
        let Some(directory) = dir_opt else {
            continue;
        };
        ensure!(
            std::fs::canonicalize(directory.join("flake.nix"))?.starts_with(&root)
                && std::fs::canonicalize(directory.join("flake.lock"))?.starts_with(&root),
            "Flake files escape repository"
        );
        let dir_rel = directory
            .strip_prefix(&root)
            .map(|p| {
                let s = p.to_string_lossy();
                if s.is_empty() {
                    ".".to_owned()
                } else {
                    s.into_owned()
                }
            })
            .unwrap_or_else(|_| ".".to_owned());
        let shell = vec![
            "nix".to_owned(),
            "develop".to_owned(),
            "--no-update-lock-file".to_owned(),
            "--no-write-lock-file".to_owned(),
            "--builders".to_owned(),
            String::new(),
            "--max-jobs".to_owned(),
            "1".to_owned(),
            directory.to_string_lossy().into_owned(),
            "--command".to_owned(),
        ];
        if shells.insert(directory.clone()) {
            let mut argv = shell.clone();
            argv.push("true".to_owned());
            result.push(serde_json::json!({
                "name": "Warm development shell",
                "cwd": dir_rel,
                "argv": argv,
            }));
        }
        if !workspaces.contains(&cwd)
            && cwd.join("Cargo.lock").is_file()
            && cwd.join("Cargo.toml").is_file()
        {
            ensure!(
                std::fs::canonicalize(cwd.join("Cargo.toml"))?.starts_with(&root)
                    && std::fs::canonicalize(cwd.join("Cargo.lock"))?.starts_with(&root),
                "Cargo files escape repository"
            );
            workspaces.insert(cwd.clone());
            let cwd_str = cwd
                .strip_prefix(&root)
                .map(|p| {
                    let s = p.to_string_lossy();
                    if s.is_empty() {
                        ".".to_owned()
                    } else {
                        s.into_owned()
                    }
                })
                .unwrap_or_else(|_| ".".to_owned());
            let mut argv = shell;
            argv.extend([
                "cargo".to_owned(),
                "fetch".to_owned(),
                "--locked".to_owned(),
            ]);
            result.push(serde_json::json!({
                "name": "Fetch locked Rust dependencies",
                "cwd": cwd_str,
                "argv": argv,
            }));
        }
    }
    Ok(result)
}

/// Requires fresh Prometheus staging deployment evidence.
pub async fn deployment_receipt(
    target_id: &str,
    head: &str,
    monitoring_toml: &Path,
) -> Result<Value> {
    ensure!(
        target_id_re().is_match(target_id) && hex40_re().is_match(head),
        "Invalid deployment identity"
    );
    let raw = std::fs::read_to_string(monitoring_toml)
        .with_context(|| format!("read monitoring config {}", monitoring_toml.display()))?;
    let parsed: toml::Value = toml::from_str(&raw)?;
    let prom_base = parsed
        .get("sources")
        .and_then(|s| s.get("prometheus"))
        .and_then(toml::Value::as_str)
        .ok_or_else(|| anyhow!("Prometheus source missing in monitoring.toml"))?;

    let metric = format!(r#"lab_autodeploy_deployed_info{{app="{target_id}"}}"#);
    let expr = format!("timestamp({metric}) * ({metric} == bool 1)");

    let mut url =
        url::Url::parse(prom_base.trim_end_matches('/')).context("invalid prometheus URL")?;
    url.set_path(&format!(
        "{}/api/v1/query",
        url.path().trim_end_matches('/')
    ));
    url.query_pairs_mut().append_pair("query", &expr);

    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .redirect(reqwest::redirect::Policy::none())
        .build()?;
    let resp = client.get(url).send().await?.error_for_status()?;
    let bytes = resp.bytes().await?;
    ensure!(bytes.len() <= 512 * 1024, "Oversized Prometheus response");
    let body: Value = serde_json::from_slice(&bytes)?;
    ensure!(
        body.get("status").and_then(Value::as_str) == Some("success")
            && body
                .get("data")
                .and_then(|d| d.get("resultType"))
                .and_then(Value::as_str)
                == Some("vector"),
        "Staging deployment evidence is missing or invalid"
    );
    let rows = body
        .get("data")
        .and_then(|d| d.get("result"))
        .and_then(Value::as_array)
        .ok_or_else(|| anyhow!("Staging deployment evidence is missing or ambiguous"))?;
    ensure!(
        rows.len() == 1,
        "Staging deployment evidence is missing or ambiguous"
    );
    let row = &rows[0];
    let labels = row
        .get("metric")
        .and_then(Value::as_object)
        .ok_or_else(|| anyhow!("Invalid staging deployment sample"))?;
    let pair = row
        .get("value")
        .and_then(Value::as_array)
        .filter(|a| a.len() == 2)
        .ok_or_else(|| anyhow!("Invalid staging deployment sample"))?;
    let evaluated = parse_prom_number(&pair[0])?;
    let observed = parse_prom_number(&pair[1])?;
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs_f64();
    let age = now - observed;
    if labels.get("app").and_then(Value::as_str) != Some(target_id)
        || labels.get("revision").and_then(Value::as_str) != Some(head)
        || observed <= 0.0
        || !(0.0..=120.0).contains(&(evaluated - observed))
        || !(-5.0..=120.0).contains(&age)
    {
        bail!("Staging has not reported this exact revision with fresh evidence");
    }
    Ok(serde_json::json!({
        "revision": head,
        "target": target_id,
        "observed_at": observed,
        "source": "lab-autodeploy journal through Prometheus",
    }))
}

fn parse_prom_number(v: &Value) -> Result<f64> {
    let n = match v {
        Value::Number(num) => num
            .as_f64()
            .ok_or_else(|| anyhow!("Invalid staging deployment sample"))?,
        Value::String(s) => s
            .parse::<f64>()
            .map_err(|_| anyhow!("Invalid staging deployment sample"))?,
        _ => bail!("Invalid staging deployment sample"),
    };
    ensure!(n.is_finite(), "Invalid staging deployment sample");
    Ok(n)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn canonical_digest_escapes_unicode_like_python() {
        let obj = json!({ "b": "Demo Suite · Coordinator", "a": 1 });
        let bytes = canonical_json_bytes(&obj);
        assert_eq!(
            String::from_utf8(bytes).unwrap(),
            r#"{"a":1,"b":"Demo Suite \u00b7 Coordinator"}"#
        );
    }

    #[test]
    fn build_env_enforces_allow_list() {
        let ok = build_env(Some(
            &json!({ "RUSTC_WRAPPER": "", "CARGO_INCREMENTAL": "1" }),
        ))
        .unwrap();
        assert_eq!(ok.get("RUSTC_WRAPPER").map(String::as_str), Some(""));
        assert!(build_env(Some(&json!({ "PATH": "/evil" }))).is_err());
    }

    #[test]
    fn repository_projects_registry_validates_when_present() {
        let path = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../kitchen/projects.toml");
        if !path.is_file() {
            return;
        }
        let reg = load_registry(&path).expect("load kitchen/projects.toml");
        let core_reg = order_up_core::config::ProjectRegistry::from_file(&path)
            .expect("load core kitchen/projects.toml");
        let order_up = reg.get("order-up").expect("order-up target enrolled");
        assert_eq!(order_up["repository"].as_str(), Some("example/order-up"));
        assert_eq!(order_up["branch"].as_str(), Some("main"));
        for (key, ver_profile) in &reg {
            let core_profile = core_reg
                .targets
                .get(key)
                .unwrap_or_else(|| panic!("missing target `{key}` in core registry"));
            assert_eq!(
                core_profile.digest(),
                digest(ver_profile),
                "core and verifier digests must match for enrolled target `{key}`"
            );
        }
    }

    #[test]
    fn verifier_and_core_digests_match_for_legacy_and_extended_targets() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("projects.toml");
        let raw = r#"
version = 2

[targets.legacy]
name = "Legacy · Unicode"
project = "OPS"
repository = "example/legacy"
branch = "main"
status_context = "kitchen/verification"
deployment = "Manual."

[targets.guidance]
name = "Guidance"
project = "DOCS"
repository = "example/guidance"
branch = "main"
deployment = "Forge."
allow_root_agents_md_edits = true

[targets.external]
name = "External"
project = "EXT"
repository = "acme/widget"
branch = "main"
deployment = "Manual."
manifest = "manifests/widget.toml"
signoff = true
merge_method = "squash"
post_review_comment = true
merge = "approval"
land = "fast-forward"
approvers = ["person:test"]
remote = "ssh://git@host/project"
worker = "/usr/local/bin/worker"
policy_review = { pr = 42, base = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", head = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb" }
"#;
        std::fs::write(&path, raw).unwrap();
        let core_reg = order_up_core::config::ProjectRegistry::from_file(&path).unwrap();
        let ver_reg = load_registry(&path).unwrap();

        for key in ["legacy", "external", "guidance"] {
            assert_eq!(
                core_reg.targets[key].digest(),
                digest(&ver_reg[key]),
                "core and verifier digests must match for target `{key}`"
            );
        }
        let mut strict = core_reg.targets["guidance"].clone();
        assert!(strict.allow_root_agents_md_edits);
        strict.allow_root_agents_md_edits = false;
        assert_ne!(strict.digest(), digest(&ver_reg["guidance"]));
        let mut without_review = core_reg.targets["external"].clone();
        assert!(without_review.policy_review.take().is_some());
        assert_ne!(without_review.digest(), digest(&ver_reg["external"]));
        assert!(ver_reg["external"]["policy_review"].get("scope").is_none());
        for scope in ["doctest-ci", "cook-nix", "nix-modules"] {
            let scoped = raw.replace("pr = 42,", &format!("pr = 42, scope = \"{scope}\","));
            std::fs::write(&path, scoped).unwrap();
            let controller = order_up_core::config::ProjectRegistry::from_file(&path).unwrap();
            let verifier = load_registry(&path).unwrap();
            assert_eq!(
                controller.targets["external"].digest(),
                digest(&verifier["external"]),
                "{scope}"
            );
            assert_ne!(
                controller.targets["external"].digest(),
                digest(&ver_reg["external"]),
                "{scope}"
            );
        }
        let resolved = resolve_fallback_manifest(&ver_reg["external"], dir.path()).unwrap();
        assert_eq!(
            resolved,
            Some((
                "manifests/widget.toml".to_owned(),
                dir.path().join("manifests/widget.toml")
            ))
        );
    }

    #[test]
    fn required_actions_checks_hash_identically_in_core_and_verifier() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("projects.toml");
        let target = |key: &str, extra: &str| {
            format!(
                "[targets.{key}]\nname = \"{key}\"\nproject = \"OPS\"\nrepository = \"voltagecloud/{key}\"\nbranch = \"main\"\ndeployment = \"Manual.\"\n{extra}\n"
            )
        };
        let raw = [
            "version = 2\n".to_owned(),
            target("legacy", ""),
            target("buzz", r#"required_actions_checks = ["CI Result"]"#),
            target(
                "frontend-turbo",
                r#"required_actions_checks = ["test", "build (admin)", "build (web)"]"#,
            ),
            target(
                "backend",
                r#"required_actions_checks = { checks = ["test", "e2e"], allow_skipped = ["e2e"] }"#,
            ),
        ]
        .concat();
        std::fs::write(&path, raw).unwrap();
        let core_reg = order_up_core::config::ProjectRegistry::from_file(&path).unwrap();
        let ver_reg = load_registry(&path).unwrap();
        for key in ["legacy", "buzz", "frontend-turbo", "backend"] {
            assert_eq!(
                core_reg.targets[key].digest(),
                digest(&ver_reg[key]),
                "core and verifier digests must match for target `{key}`"
            );
        }
        // The omitted default hashes exactly like a profile written before the field existed.
        assert!(ver_reg["legacy"].get("required_actions_checks").is_none());
        let mut stripped = core_reg.targets["buzz"].clone();
        stripped.required_actions_checks = None;
        assert_ne!(stripped.digest(), digest(&ver_reg["buzz"]));
        assert_eq!(
            ver_reg["backend"]["required_actions_checks"],
            json!({"checks": ["test", "e2e"], "allow_skipped": ["e2e"]})
        );

        for bad in [
            r#"required_actions_checks = []"#,
            r#"required_actions_checks = ["test", "test"]"#,
            r#"required_actions_checks = { checks = ["test"], allow_skipped = ["e2e"] }"#,
            r#"required_actions_checks = { checks = ["test"], unknown = true }"#,
        ] {
            std::fs::write(&path, format!("version = 2\n{}", target("bad", bad))).unwrap();
            assert!(load_registry(&path).is_err(), "verifier accepted {bad}");
            assert!(
                order_up_core::config::ProjectRegistry::from_file(&path).is_err(),
                "core accepted {bad}"
            );
        }
    }

    #[test]
    fn lesson_areas_validate_in_both_readers_without_changing_verification_identity() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("projects.toml");
        let base = r#"version = 2
[targets.demo]
name = "Demo"
project = "DEMO"
repository = "acme/demo"
branch = "main"
deployment = "Manual."
"#;
        let plain = order_up_core::config::ProjectRegistry::from_toml_str(base).unwrap();
        let with_areas = format!("{base}[targets.demo.areas]\n");
        std::fs::write(
            &path,
            format!(r#"{with_areas}billing = ["src/pay/**", "tests/invoice*.rs"]"#),
        )
        .unwrap();
        let core = order_up_core::config::ProjectRegistry::from_file(&path).unwrap();
        let verifier = load_registry(&path).unwrap();
        assert_eq!(core.targets["demo"].areas["billing"].len(), 2);
        assert_eq!(
            plain.targets["demo"].digest(),
            core.targets["demo"].digest()
        );
        assert_eq!(core.targets["demo"].digest(), digest(&verifier["demo"]));
        for bad in [
            r#""bad name" = ["src/**"]"#,
            "billing = []",
            r#"billing = [""]"#,
            r#"billing = ["src/../foo"]"#,
            r#"billing = ["/etc/**"]"#,
        ] {
            std::fs::write(&path, format!("{with_areas}{bad}")).unwrap();
            assert!(
                order_up_core::config::ProjectRegistry::from_file(&path).is_err(),
                "{bad}"
            );
            assert!(load_registry(&path).is_err(), "{bad}");
        }
    }

    #[test]
    fn nightly_config_validates_and_preserves_digest_parity_in_core_and_verifier() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("projects.toml");
        let head = r#"
version = 2

[targets.demo]
name = "Demo"
project = "DEMO"
repository = "acme/demo"
branch = "main"
deployment = "Manual."

[targets.demo.nightly]
"#;
        std::fs::write(
            &path,
            format!("{head}auto_regression_fix = true\nauto_regression_fix_max_per_sweep = 3\n"),
        )
        .unwrap();
        let core_reg = order_up_core::config::ProjectRegistry::from_file(&path).unwrap();
        let ver_reg = load_registry(&path).unwrap();
        assert_eq!(core_reg.targets["demo"].digest(), digest(&ver_reg["demo"]));

        std::fs::write(
            &path,
            format!("{head}auto_regression_fix_max_per_sweep = 0\n"),
        )
        .unwrap();
        assert!(load_registry(&path).is_err());
        assert!(order_up_core::config::ProjectRegistry::from_file(&path).is_err());
    }

    #[test]
    fn dreams_config_validates_and_preserves_digest_parity_in_core_and_verifier() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("projects.toml");
        let raw = r#"
version = 2

[targets.demo]
name = "Demo"
project = "DEMO"
repository = "acme/demo"
branch = "main"
deployment = "Manual."

[targets.demo.dreams]
enabled = false
interval_secs = 60
min_unconsolidated_lessons = 5
limit = 250
"#;
        std::fs::write(&path, raw).unwrap();
        let core_reg = order_up_core::config::ProjectRegistry::from_file(&path).unwrap();
        let ver_reg = load_registry(&path).unwrap();
        assert_eq!(core_reg.targets["demo"].digest(), digest(&ver_reg["demo"]));

        std::fs::write(
            &path,
            r#"
version = 2

[targets.bad]
name = "Bad"
project = "BAD"
repository = "acme/bad"
branch = "main"
deployment = "Manual."

[targets.bad.dreams]
enabled = true
interval_secs = 60
"#,
        )
        .unwrap();
        assert!(load_registry(&path).is_err());
        assert!(order_up_core::config::ProjectRegistry::from_file(&path).is_err());
    }

    #[test]
    fn scorers_config_validates_and_preserves_digest_parity_in_core_and_verifier() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("projects.toml");
        let raw = r#"
version = 2

[targets.demo]
name = "Demo"
project = "DEMO"
repository = "acme/demo"
branch = "main"
deployment = "Manual."

[targets.demo.scorers]
enabled = true
sampling_rate = 50
judge_provider = "codex"
judge_model = "gpt-6.3-astra"
allow_uncapped_spend = true
max_runs_per_day = 20
"#;
        std::fs::write(&path, raw).unwrap();
        let core_reg = order_up_core::config::ProjectRegistry::from_file(&path).unwrap();
        let ver_reg = load_registry(&path).unwrap();
        assert_eq!(core_reg.targets["demo"].digest(), digest(&ver_reg["demo"]));

        std::fs::write(
            &path,
            r#"
version = 2

[targets.bad]
name = "Bad"
project = "BAD"
repository = "acme/bad"
branch = "main"
deployment = "Manual."

[targets.bad.scorers]
enabled = true
sampling_rate = 101
"#,
        )
        .unwrap();
        assert!(load_registry(&path).is_err());
        assert!(order_up_core::config::ProjectRegistry::from_file(&path).is_err());
    }

    #[test]
    fn pr_advance_config_validates_and_preserves_digest_parity_in_core_and_verifier() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("projects.toml");
        let raw = r#"
version = 2

[targets.demo]
name = "Demo"
project = "DEMO"
repository = "acme/demo"
branch = "main"
deployment = "Manual."

[targets.demo.pr_advance]
auto_revise_on_owner_changes = true
max_auto_revisions_per_pr = 3
auto_revise_cooldown_secs = 600
"#;
        std::fs::write(&path, raw).unwrap();
        let core_reg = order_up_core::config::ProjectRegistry::from_file(&path).unwrap();
        let ver_reg = load_registry(&path).unwrap();
        assert_eq!(core_reg.targets["demo"].digest(), digest(&ver_reg["demo"]));

        std::fs::write(
            &path,
            r#"
version = 2

[targets.bad]
name = "Bad"
project = "BAD"
repository = "acme/bad"
branch = "main"
deployment = "Manual."

[targets.bad.pr_advance]
auto_revise_on_owner_changes = true
max_auto_revisions_per_pr = 0
"#,
        )
        .unwrap();
        assert!(load_registry(&path).is_err());
        assert!(order_up_core::config::ProjectRegistry::from_file(&path).is_err());
    }

    #[test]
    fn data_tier_defaults_to_private_and_validates_in_both_parsers() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("projects.toml");
        let raw = r#"
version = 2

[targets.oss]
name = "OSS"
project = "OSS"
repository = "acme/oss"
branch = "main"
deployment = "Manual."
data_tier = "public"

[targets.default-private]
name = "Default Private"
project = "PRV"
repository = "acme/private"
branch = "main"
deployment = "Manual."

[targets.strict]
name = "Strict"
project = "STR"
repository = "acme/strict"
branch = "main"
deployment = "Manual."
data_tier = "confidential"
"#;
        std::fs::write(&path, raw).unwrap();
        let core_reg = order_up_core::config::ProjectRegistry::from_file(&path).unwrap();
        let ver_reg = load_registry(&path).unwrap();
        assert_eq!(
            core_reg.targets["oss"].data_tier,
            order_up_core::config::DataTier::Public
        );
        assert_eq!(
            core_reg.targets["default-private"].data_tier,
            order_up_core::config::DataTier::Private
        );
        assert_eq!(
            core_reg.targets["strict"].data_tier,
            order_up_core::config::DataTier::Confidential
        );
        assert_eq!(core_reg.targets["oss"].digest(), digest(&ver_reg["oss"]));
        assert_eq!(
            core_reg.targets["strict"].digest(),
            digest(&ver_reg["strict"])
        );

        std::fs::write(
            &path,
            r#"
version = 2

[targets.bad]
name = "Bad"
project = "BAD"
repository = "acme/bad"
branch = "main"
deployment = "Manual."
data_tier = "secret"
"#,
        )
        .unwrap();
        assert!(load_registry(&path).is_err());
        assert!(order_up_core::config::ProjectRegistry::from_file(&path).is_err());
    }
}
