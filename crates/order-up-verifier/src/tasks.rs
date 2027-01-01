//! Task definitions, Rust maintenance task validation, and deterministic cargo-task runner.

use std::collections::{BTreeMap, BTreeSet};
use std::io::{BufRead, BufReader, Read, Write};
use std::os::unix::io::FromRawFd;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::OnceLock;

use anyhow::{anyhow, bail, ensure, Context, Result};
use order_up_adapters::command::TokioCommandRunner;
use order_up_adapters::verifier::{is_valid_acceptance_test_name, MAX_ACCEPTANCE_TESTS};
use order_up_core::runtime_trace::{
    sanitize_shape_value, sanitize_trace_callsite, sanitize_trace_ident, RuntimeCountChange,
    RuntimeDurationChange, RuntimeErrorChange, RuntimeFoldedGroup, RuntimeMark, RuntimeMarkLevel,
    RuntimePathChange, RuntimeSpanChild, RuntimeSpanNode, RuntimeTraceChange, RuntimeTraceDiff,
    RuntimeTraceDiffEvidence, RuntimeTraceDivergence, RuntimeTraceRecord, MAX_SAFE_WIRE_INT,
};
use order_up_policy::integrity::{
    is_lint_graduation_allowed_path, parse_git_diff_raw_z, GitDiffStatus,
};
use order_up_policy::stages::{plan_from_repo, plan_from_repo_with_fallback, TracePolicy};
use regex::Regex;
use serde_json::{Map, Value};
use sha2::{Digest, Sha256};
use tempfile::Builder as TempBuilder;
use uuid::Uuid;

use crate::candidate_paths::json_strict_int;
use crate::check::{position, run_shards, run_stage_check_with_matrix, stage_check, StageRunError};
use crate::projects::{digest, target};

pub const DEPENDENCY: &str = "dependency-update";
pub const FLAKY: &str = "flaky-test";
pub const SKILL_CONSOLIDATE: &str = "skill-consolidate";
pub const REGRESSION_FIX: &str = "regression-fix";
pub const BOOTSTRAP_VERIFICATION: &str = "bootstrap-verification";
pub const LINT_GRADUATION: &str = "lint-graduation";
pub const REQUIRED_VERIFICATION_PILLARS: &[&str] =
    &["launch", "doctor", "drive", "evidence", "cleanup"];
pub const REPETITIONS: usize = 20;
pub const MAX_LOCK: usize = 4 * 1024 * 1024;
/// Largest single line accepted from an exact-libtest run. libtest's own status and
/// summary lines are far below this; a captured failure block can be arbitrarily long,
/// so an unterminated line past this bound terminates the child instead of growing the
/// verifier's heap until the OOM killer decides the outcome.
pub const MAX_WITNESS_LINE_BYTES: usize = 64 * 1024;
/// Total bytes accepted from one exact-libtest run, for the same reason.
pub const MAX_WITNESS_OUTPUT_BYTES: usize = 8 * 1024 * 1024;
/// Total bytes accepted from `--list --format terse`.
pub const MAX_WITNESS_LIST_BYTES: usize = 4 * 1024 * 1024;
/// Bound on the untracked-path listing used to detect planted witness source. A witness
/// can create arbitrarily many files, so this enumeration is bounded and fails closed.
pub const MAX_UNTRACKED_LIST_BYTES: usize = 4 * 1024 * 1024;
pub const MAX_CODING_MINUTES: i64 = 45;

fn crate_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"^[A-Za-z][A-Za-z0-9_-]{0,63}$").expect("valid regex"))
}

fn version_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(r"^(?:0|[1-9][0-9]*)\.(?:0|[1-9][0-9]*)\.(?:0|[1-9][0-9]*)(?:-[0-9A-Za-z.-]+)?(?:\+[0-9A-Za-z.-]+)?$")
            .expect("valid regex")
    })
}

fn test_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(r"^[A-Za-z_][A-Za-z0-9_]*(?:::[A-Za-z_][A-Za-z0-9_]*)*$").expect("valid regex")
    })
}

fn ws_part_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"^[A-Za-z0-9_][A-Za-z0-9_.-]*$").expect("valid regex"))
}

fn prompt_name_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"^[a-z][a-z0-9-]*\.txt$").expect("valid regex"))
}

fn hex40_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"^[0-9a-f]{40}$").expect("valid regex"))
}

#[derive(Debug, Clone)]
pub struct ImplementationTask {
    pub kind: String,
    pub role: String,
    pub max_minutes: i64,
    pub sha256: String,
    pub prompt_name: String,
    pub prompt_sha256: String,
    pub argv: Vec<String>,
    pub repetitions: usize,
}

fn deterministic_spec(kind: &str) -> Option<(&'static str, Vec<&'static str>)> {
    match kind {
        DEPENDENCY => Some((
            "update-lock",
            vec!["cargo", "update", "-p", "$crate", "--precise", "$version"],
        )),
        FLAKY => Some((
            "repeat-test",
            vec![
                "cargo",
                "test",
                "--workspace",
                "--locked",
                "--tests",
                "$test",
                "--",
                "--exact",
            ],
        )),
        REGRESSION_FIX => Some((
            "regression-proof",
            vec![
                "cargo",
                "test",
                "--workspace",
                "--locked",
                "--tests",
                "$test",
                "--",
                "--exact",
            ],
        )),
        _ => None,
    }
}

fn template_identifiers(text: &str) -> Result<BTreeSet<String>> {
    let bytes = text.as_bytes();
    let mut ids = BTreeSet::new();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] != b'$' {
            i += 1;
            continue;
        }
        i += 1;
        ensure!(i < bytes.len(), "Invalid implementation prompt template");
        if bytes[i] == b'$' {
            i += 1;
            continue;
        }
        if bytes[i] == b'{' {
            i += 1;
            let start = i;
            while i < bytes.len() && bytes[i] != b'}' {
                i += 1;
            }
            ensure!(i < bytes.len(), "Invalid implementation prompt template");
            let name = &text[start..i];
            ensure!(is_py_ident(name), "Invalid implementation prompt template");
            ids.insert(name.to_owned());
            i += 1;
        } else {
            let start = i;
            ensure!(
                bytes[i].is_ascii_alphabetic() || bytes[i] == b'_',
                "Invalid implementation prompt template"
            );
            i += 1;
            while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                i += 1;
            }
            ids.insert(text[start..i].to_owned());
        }
    }
    Ok(ids)
}

fn is_py_ident(s: &str) -> bool {
    let mut chars = s.chars();
    let Some(first) = chars.next() else {
        return false;
    };
    (first.is_ascii_alphabetic() || first == '_')
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
}

fn is_supported_task_kind(kind: &str) -> bool {
    kind == "implement"
        || kind == SKILL_CONSOLIDATE
        || kind == BOOTSTRAP_VERIFICATION
        || kind == LINT_GRADUATION
        || deterministic_spec(kind).is_some()
}

pub fn load_implementation(root: &Path, kind: &str) -> Result<ImplementationTask> {
    ensure!(is_supported_task_kind(kind), "Unknown installed task type");
    let task_path = root.join("tasks").join(format!("{kind}.toml"));
    let raw = std::fs::read(&task_path)
        .with_context(|| format!("read task definition {}", task_path.display()))?;
    parse_task(&raw, kind, |name| {
        let p = root.join("prompts").join(name);
        let meta = std::fs::symlink_metadata(&p)
            .map_err(|_| anyhow!("Missing or invalid installed prompt: {name}"))?;
        ensure!(
            meta.file_type().is_file(),
            "Missing or invalid installed prompt: {name}"
        );
        std::fs::read(&p).with_context(|| format!("read prompt {}", p.display()))
    })
}

pub fn parse_task<F>(raw: &[u8], kind: &str, mut read_prompt: F) -> Result<ImplementationTask>
where
    F: FnMut(&str) -> Result<Vec<u8>>,
{
    ensure!(is_supported_task_kind(kind), "Unknown installed task type");
    let text = std::str::from_utf8(raw)?;
    let parsed: toml::Value = toml::from_str(text)?;
    let spec = parsed
        .as_table()
        .ok_or_else(|| anyhow!("Invalid implementation task definition or version"))?;
    let keys: BTreeSet<&str> = spec.keys().map(String::as_str).collect();
    let expected_top: BTreeSet<&str> = ["version", "nodes"].into_iter().collect();
    ensure!(
        keys == expected_top && spec.get("version").and_then(toml::Value::as_integer) == Some(1),
        "Invalid implementation task definition or version"
    );

    let nodes = spec
        .get("nodes")
        .and_then(toml::Value::as_array)
        .ok_or_else(|| anyhow!("Invalid implementation task definition or version"))?;

    let mut argv = Vec::new();
    let mut repetitions = 1usize;
    let agent_node: &toml::map::Map<String, toml::Value>;

    if let Some((expected_op, expected_argv)) = deterministic_spec(kind) {
        ensure!(
            nodes.len() == 2,
            "This maintenance task requires two ordered nodes"
        );
        let det_idx = if kind == DEPENDENCY { 0 } else { 1 };
        let det = nodes[det_idx]
            .as_table()
            .ok_or_else(|| anyhow!("Invalid deterministic task node"))?;
        let mut expected_det_keys: BTreeSet<&str> =
            ["kind", "operation", "argv"].into_iter().collect();
        if kind == FLAKY {
            expected_det_keys.insert("repetitions");
        }
        let actual_det_keys: BTreeSet<&str> = det.keys().map(String::as_str).collect();
        ensure!(
            actual_det_keys == expected_det_keys
                && det.get("kind").and_then(toml::Value::as_str) == Some("deterministic")
                && det.get("operation").and_then(toml::Value::as_str) == Some(expected_op),
            "Invalid deterministic task node"
        );
        let actual_argv: Vec<&str> = det
            .get("argv")
            .and_then(toml::Value::as_array)
            .ok_or_else(|| anyhow!("Invalid deterministic task node"))?
            .iter()
            .map(|v| {
                v.as_str()
                    .ok_or_else(|| anyhow!("Invalid deterministic task node"))
            })
            .collect::<Result<Vec<_>>>()?;
        ensure!(
            actual_argv == expected_argv,
            "Invalid deterministic task node"
        );
        if kind == FLAKY {
            ensure!(
                det.get("repetitions").and_then(toml::Value::as_integer)
                    == Some(REPETITIONS as i64),
                "Invalid deterministic task node"
            );
            repetitions = REPETITIONS;
        }
        argv = actual_argv.into_iter().map(ToOwned::to_owned).collect();
        agent_node = nodes[1 - det_idx]
            .as_table()
            .ok_or_else(|| anyhow!("The implementation task requires one coding node"))?;
    } else {
        ensure!(
            nodes.len() == 1,
            "The implementation task requires one coding node"
        );
        agent_node = nodes[0]
            .as_table()
            .ok_or_else(|| anyhow!("The implementation task requires one coding node"))?;
    }

    let expected_node_keys: BTreeSet<&str> = ["kind", "role", "prompt", "max_minutes"]
        .into_iter()
        .collect();
    let actual_node_keys: BTreeSet<&str> = agent_node.keys().map(String::as_str).collect();
    ensure!(
        actual_node_keys == expected_node_keys
            && agent_node.get("kind").and_then(toml::Value::as_str) == Some("agent")
            && agent_node.get("role").and_then(toml::Value::as_str) == Some("implement"),
        "Invalid implementation task node"
    );
    let minutes = agent_node
        .get("max_minutes")
        .and_then(toml::Value::as_integer)
        .ok_or_else(|| anyhow!("Invalid implementation task node"))?;
    ensure!(
        (1..=MAX_CODING_MINUTES).contains(&minutes),
        "Coding time must be between 1 and {MAX_CODING_MINUTES} minutes"
    );
    let prompt_name = agent_node
        .get("prompt")
        .and_then(toml::Value::as_str)
        .filter(|n| prompt_name_re().is_match(n))
        .ok_or_else(|| anyhow!("The implementation task requires an installed prompt filename"))?;
    let prompt_bytes = read_prompt(prompt_name)?;
    let prompt_text = std::str::from_utf8(&prompt_bytes)?;
    let trimmed = prompt_text.strip_suffix('\n').unwrap_or(prompt_text);
    let ids = template_identifiers(trimmed)?;
    let expected_ids: BTreeSet<String> = if kind == SKILL_CONSOLIDATE {
        [
            "identifier",
            "title",
            "target_id",
            "repeat_rules",
            "instructions",
            "discussion",
        ]
        .into_iter()
        .map(ToOwned::to_owned)
        .collect()
    } else if kind == BOOTSTRAP_VERIFICATION || kind == LINT_GRADUATION {
        [
            "identifier",
            "title",
            "target_id",
            "instructions",
            "discussion",
        ]
        .into_iter()
        .map(ToOwned::to_owned)
        .collect()
    } else {
        ["identifier", "title", "instructions", "discussion"]
            .into_iter()
            .map(ToOwned::to_owned)
            .collect()
    };
    ensure!(
        ids == expected_ids,
        "Invalid implementation prompt template: {prompt_name}"
    );

    Ok(ImplementationTask {
        kind: kind.to_owned(),
        role: "implement".to_owned(),
        max_minutes: minutes,
        sha256: hex::encode(Sha256::digest(raw)),
        prompt_name: prompt_name.to_owned(),
        prompt_sha256: hex::encode(Sha256::digest(&prompt_bytes)),
        argv,
        repetitions,
    })
}

pub fn workspace_name(value: &str) -> Result<&str> {
    if value == "." {
        return Ok(value);
    }
    ensure!(
        value.len() <= 200 && value.split('/').all(|part| ws_part_re().is_match(part)),
        "Enter a relative workspace directory, or . for the repository root."
    );
    Ok(value)
}

pub fn freeze(inputs: &Value, data_dir: &Path) -> Result<Value> {
    let obj = inputs
        .as_object()
        .ok_or_else(|| anyhow!("Select a supported task."))?;
    let kind = obj
        .get("kind")
        .and_then(Value::as_str)
        .ok_or_else(|| anyhow!("Select a supported task."))?;
    let mut required: BTreeSet<&str> = ["kind", "workspace"].into_iter().collect();
    let fields: Vec<(&str, &Regex)> = match kind {
        DEPENDENCY => {
            required.insert("crate");
            required.insert("version");
            vec![("crate", crate_re()), ("version", version_re())]
        }
        FLAKY => {
            required.insert("test");
            required.insert("failure");
            vec![("test", test_re())]
        }
        REGRESSION_FIX => {
            required.insert("test");
            required.insert("report");
            vec![("test", test_re())]
        }
        _ => bail!("Select a supported task."),
    };
    let present: BTreeSet<&str> = obj.keys().map(String::as_str).collect();
    ensure!(present == required, "Complete all fields for this task.");

    let ws = obj
        .get("workspace")
        .and_then(Value::as_str)
        .ok_or_else(|| {
            anyhow!("Enter a relative workspace directory, or . for the repository root.")
        })?;
    workspace_name(ws)?;

    for (key, re) in fields {
        let val = obj
            .get(key)
            .and_then(Value::as_str)
            .ok_or_else(|| anyhow!("Invalid task field: {key}"))?;
        ensure!(
            val.len() <= 256 && re.is_match(val),
            "Invalid task field: {key}"
        );
    }
    if kind == FLAKY {
        let failure = obj
            .get("failure")
            .and_then(Value::as_str)
            .ok_or_else(|| anyhow!("Include the failure output (up to 8 KiB)."))?;
        ensure!(
            !failure.trim().is_empty() && failure.len() <= 8192,
            "Include the failure output (up to 8 KiB)."
        );
    }
    if kind == REGRESSION_FIX {
        let report = obj
            .get("report")
            .and_then(Value::as_str)
            .ok_or_else(|| anyhow!("Include the bug report (up to 8 KiB)."))?;
        ensure!(
            !report.trim().is_empty() && report.len() <= 8192,
            "Include the bug report (up to 8 KiB)."
        );
    }

    let task = load_implementation(data_dir, kind)?;
    Ok(serde_json::json!({
        "inputs": inputs,
        "definition": task.sha256,
        "prompt": task.prompt_sha256,
    }))
}

pub fn lockfile(root: &Path, workspace: &str) -> Result<PathBuf> {
    let root = std::fs::canonicalize(root)?;
    let directory = root.join(workspace_name(workspace)?);
    let path = directory.join("Cargo.lock");
    let toml_path = directory.join("Cargo.toml");
    ensure!(
        path.is_file()
            && toml_path.is_file()
            && std::fs::canonicalize(&path)? == path
            && std::fs::canonicalize(&toml_path)? == toml_path,
        "The selected workspace must contain a regular Cargo.toml and Cargo.lock."
    );
    Ok(path)
}

pub fn read_lock(path: &Path) -> Result<Vec<u8>> {
    let meta = std::fs::metadata(path)?;
    ensure!(
        meta.len() as usize <= MAX_LOCK,
        "The dependency lockfile exceeds 4 MiB."
    );
    let contents = std::fs::read(path)?;
    ensure!(
        contents.len() <= MAX_LOCK,
        "The dependency lockfile exceeds 4 MiB."
    );
    Ok(contents)
}

pub fn locked_version(contents: &[u8], crate_name: &str) -> Result<String> {
    ensure!(
        contents.len() <= MAX_LOCK,
        "The dependency lockfile exceeds 4 MiB."
    );
    let parsed: toml::Value = toml::from_str(std::str::from_utf8(contents)?)?;
    let packages = parsed
        .get("package")
        .and_then(toml::Value::as_array)
        .ok_or_else(|| anyhow!("Cargo.lock missing [[package]] table"))?;
    let versions: Vec<&str> = packages
        .iter()
        .filter(|p| p.get("name").and_then(toml::Value::as_str) == Some(crate_name))
        .filter_map(|p| p.get("version").and_then(toml::Value::as_str))
        .collect();
    ensure!(
        versions.len() == 1,
        "The lockfile must contain exactly one package with the selected name."
    );
    Ok(versions[0].to_owned())
}

pub fn repeat_test(test_name: &str, data_dir: &Path) -> Result<()> {
    ensure!(test_re().is_match(test_name), "Invalid exact test name");
    let definition = load_implementation(data_dir, FLAKY)?;
    let mut argv: Vec<String> = definition
        .argv
        .iter()
        .map(|arg| {
            if arg == "$test" {
                test_name.to_owned()
            } else {
                arg.clone()
            }
        })
        .collect();
    argv.extend([
        "--test-threads=1".to_owned(),
        "--format".to_owned(),
        "pretty".to_owned(),
    ]);
    let expected_line = format!("test {test_name} ... ok");
    for index in 0..definition.repetitions {
        let mut count = 0usize;
        println!("Test repetition {}/{}", index + 1, REPETITIONS);
        let _ = std::io::stdout().flush();
        let mut child = Command::new(&argv[0])
            .args(&argv[1..])
            .stdout(Stdio::piped())
            .spawn()?;
        let stdout = child
            .stdout
            .take()
            .ok_or_else(|| anyhow!("missing stdout pipe"))?;
        let mut reader = BufReader::new(stdout);
        let mut line = Vec::new();
        loop {
            line.clear();
            let n = reader.read_until(b'\n', &mut line)?;
            if n == 0 {
                break;
            }
            let _ = std::io::stdout().write_all(&line);
            let stripped = std::str::from_utf8(&line)
                .unwrap_or("")
                .trim_end_matches(['\r', '\n']);
            if stripped == expected_line {
                count += 1;
            }
        }
        let status = child.wait()?;
        ensure!(
            status.success() && count == 1,
            "The selected test must execute and pass exactly once per repetition."
        );
    }
    Ok(())
}

/// Expected outcome for one half of a red-to-green `regression-proof` check.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RegressionExpect {
    Fail,
    Pass,
}

/// Structured result of running red-to-green regression proof on a candidate commit.
/// Maximum bytes read from one `spanshot` JSONL trace file inside the verifier.
const MAX_TRACE_CAPTURE_BYTES: u64 = 8 * 1024 * 1024;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RegressionProofOutcome {
    pub test: String,
    pub workspace: String,
    pub overlay_paths: Vec<String>,
    pub trace_diff: Option<RuntimeTraceDiffEvidence>,
}

/// Refuses workspaces that declare custom test harnesses (`harness = false`),
/// whose stdout and exit code are entirely attacker-controlled rather than
/// produced by Cargo/libtest.
fn reject_custom_test_harnesses() -> Result<()> {
    let meta_out = Command::new("cargo")
        .args(["metadata", "--no-deps", "--format-version", "1", "--locked"])
        .output()?;
    ensure!(
        meta_out.status.success(),
        "cargo metadata --no-deps --format-version 1 --locked failed"
    );
    let meta: Value = serde_json::from_slice(&meta_out.stdout)?;
    let packages = meta
        .get("packages")
        .and_then(Value::as_array)
        .ok_or_else(|| anyhow!("cargo metadata missing packages array"))?;
    for pkg in packages {
        let manifest_path = pkg
            .get("manifest_path")
            .and_then(Value::as_str)
            .ok_or_else(|| anyhow!("cargo metadata package missing manifest_path"))?;
        let raw = std::fs::read_to_string(manifest_path)
            .with_context(|| format!("read workspace manifest {manifest_path}"))?;
        let parsed: toml::Value = toml::from_str(&raw)?;
        for section in ["test", "bin", "example", "bench"] {
            if let Some(arr) = parsed.get(section).and_then(toml::Value::as_array) {
                for item in arr {
                    let custom_harness =
                        item.get("harness").and_then(toml::Value::as_bool) == Some(false);
                    let bench_runs_under_tests = section != "bench"
                        || item.get("test").and_then(toml::Value::as_bool) == Some(true);
                    if custom_harness && bench_runs_under_tests {
                        let target_name = item
                            .get("name")
                            .and_then(toml::Value::as_str)
                            .unwrap_or("<unnamed>");
                        bail!(
                            "Refusing exact libtest check on workspace with custom test harness (`harness = false` on {section} `{target_name}`)."
                        );
                    }
                }
            }
        }
        if parsed
            .get("lib")
            .and_then(toml::Value::as_table)
            .and_then(|t| t.get("harness"))
            .and_then(toml::Value::as_bool)
            == Some(false)
        {
            bail!("Refusing exact libtest check on workspace with custom lib test harness (`harness = false`).");
        }
    }
    Ok(())
}

/// Executes the named exact Rust test once using the standard libtest harness
/// and asserts that it compiled and FAILED (`RegressionExpect::Fail`) or
/// compiled and PASSED (`RegressionExpect::Pass`).
pub fn regression_proof_test(
    test_name: &str,
    expect: RegressionExpect,
    data_dir: &Path,
) -> Result<()> {
    ensure!(test_re().is_match(test_name), "Invalid exact test name");
    let definition = load_implementation(data_dir, REGRESSION_FIX)?;
    let base_argv: Vec<String> = definition
        .argv
        .iter()
        .map(|arg| {
            if arg == "$test" {
                test_name.to_owned()
            } else {
                arg.clone()
            }
        })
        .collect();
    let label = match expect {
        RegressionExpect::Fail => "Regression proof baseline (expect FAIL)",
        RegressionExpect::Pass => "Regression proof candidate (expect PASS)",
    };
    run_exact_libtest(
        test_name,
        expect,
        &base_argv,
        label,
        "Baseline/candidate",
        "Place new regression tests in a dedicated test file (`tests/*.rs`, `*_tests.rs`, `*_test.rs`, or `tests.rs`) that compiles against the baseline commit.",
    )
}

/// Executes one named acceptance witness test (`[check:test/<name>]`) using the
/// standard Cargo/libtest harness and proves that exactly one non-ignored test
/// matched and passed.
pub fn acceptance_test(test_name: &str) -> Result<()> {
    ensure!(
        is_valid_acceptance_test_name(test_name),
        "Invalid exact acceptance test name"
    );
    let base_argv = vec![
        "cargo".to_owned(),
        "test".to_owned(),
        "--workspace".to_owned(),
        "--locked".to_owned(),
        "--tests".to_owned(),
        test_name.to_owned(),
        "--".to_owned(),
        "--exact".to_owned(),
    ];
    run_exact_libtest(
        test_name,
        RegressionExpect::Pass,
        &base_argv,
        "Acceptance test witness",
        "Candidate",
        "Ensure the exact Rust test exists in the workspace, is not #[ignore], and is unambiguous across workspace test targets.",
    )
}

/// Reads one newline-terminated line into `line`, failing instead of growing past
/// `limit` bytes. Returns `Ok(None)` at end of stream.
///
/// A read that fills the bound without reaching a newline is an overflow: the caller
/// must terminate the producer rather than keep reading or judge truncated output.
fn read_bounded_line(
    reader: &mut impl BufRead,
    line: &mut Vec<u8>,
    limit: usize,
) -> Result<Option<usize>> {
    line.clear();
    let n = (&mut *reader).take(limit as u64).read_until(b'\n', line)?;
    if n == 0 {
        return Ok(None);
    }
    ensure!(
        n < limit || line.ends_with(b"\n"),
        "a single output line exceeded the {limit} byte bound"
    );
    Ok(Some(n))
}

/// Reads at most `limit` bytes from `src`, failing instead of growing without bound.
fn read_bounded<R: std::io::Read>(src: R, limit: usize) -> Result<Vec<u8>> {
    let mut buf = Vec::new();
    let mut limited = src.take(limit as u64 + 1);
    limited.read_to_end(&mut buf)?;
    ensure!(buf.len() <= limit, "output exceeded the {limit} byte bound");
    Ok(buf)
}

fn run_exact_libtest(
    test_name: &str,
    expect: RegressionExpect,
    base_argv: &[String],
    label: &str,
    subject: &str,
    missing_hint: &str,
) -> Result<()> {
    reject_custom_test_harnesses()?;

    // 1. Verify the exact test is registered by the standard libtest harness
    //    via `--list --format terse` before executing it.
    let mut list_argv = base_argv.to_vec();
    list_argv.extend([
        "--list".to_owned(),
        "--format".to_owned(),
        "terse".to_owned(),
    ]);
    let mut list_child = Command::new(&list_argv[0])
        .args(&list_argv[1..])
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .spawn()?;
    let list_pipe = list_child
        .stdout
        .take()
        .ok_or_else(|| anyhow!("missing stdout pipe"))?;
    let list_stdout = match read_bounded(list_pipe, MAX_WITNESS_LIST_BYTES) {
        Ok(bytes) => bytes,
        Err(err) => {
            let _ = list_child.kill();
            let _ = list_child.wait();
            return Err(err.context(format!(
                "{subject} produced oversized `--list` output for exact libtest `{test_name}`"
            )));
        }
    };
    let list_status = list_child.wait()?;
    let list_stdout = String::from_utf8_lossy(&list_stdout);
    let expected_list_entry = format!("{test_name}: test");
    let listed_matches = list_stdout
        .lines()
        .map(|l| l.trim_end_matches('\r'))
        .filter(|&l| l == expected_list_entry)
        .count();
    ensure!(
        list_status.success() && listed_matches == 1,
        "{subject} did not compile and register exact libtest `{test_name}` \
         (listed={listed_matches}, exit={list_status}). {missing_hint}"
    );

    // 2. Execute the exact test once (captured stdout, no `--nocapture`) and
    //    parse only libtest's top-level status/summary lines (ignoring failure
    //    stdout blocks so test print statements cannot spoof verdicts).
    let mut argv = base_argv.to_vec();
    argv.extend([
        "--test-threads=1".to_owned(),
        "--format".to_owned(),
        "pretty".to_owned(),
    ]);
    let pass_line = format!("test {test_name} ... ok");
    let pass_panic_line = format!("test {test_name} - should panic ... ok");
    let fail_line = format!("test {test_name} ... FAILED");
    let fail_panic_line = format!("test {test_name} - should panic ... FAILED");
    let pass_summary_prefix = "test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured;";
    let fail_summary_prefix = "test result: FAILED. 0 passed; 1 failed; 0 ignored; 0 measured;";

    println!("{label}: {test_name}");
    let _ = std::io::stdout().flush();

    let mut child = Command::new(&argv[0])
        .args(&argv[1..])
        .stdout(Stdio::piped())
        .spawn()?;
    let stdout = child
        .stdout
        .take()
        .ok_or_else(|| anyhow!("missing stdout pipe"))?;
    let mut reader = BufReader::new(stdout);
    let mut line = Vec::new();
    let mut ok_count = 0usize;
    let mut failed_count = 0usize;
    let mut pass_summary_count = 0usize;
    let mut fail_summary_count = 0usize;
    let mut in_failures_block = false;
    let mut in_stdout_block = false;
    let mut total_bytes = 0usize;
    loop {
        // Bound the output so one very long captured line, or an endless stream of
        // them, cannot exhaust the verifier before the outcome is recorded. On
        // overflow the child is terminated and reaped and the stage errors; it never
        // reports a verdict from truncated output.
        let n = match read_bounded_line(&mut reader, &mut line, MAX_WITNESS_LINE_BYTES) {
            Ok(Some(n)) => n,
            Ok(None) => break,
            Err(err) => {
                let _ = child.kill();
                let _ = child.wait();
                return Err(err.context(format!(
                    "Exact test `{test_name}` produced oversized output; terminated before \
                     recording an outcome."
                )));
            }
        };
        total_bytes = total_bytes.saturating_add(n);
        if total_bytes > MAX_WITNESS_OUTPUT_BYTES {
            let _ = child.kill();
            let _ = child.wait();
            bail!(
                "Exact test `{test_name}` produced more than {MAX_WITNESS_OUTPUT_BYTES} bytes \
                 of output; terminated before recording an outcome."
            );
        }
        let _ = std::io::stdout().write_all(&line);
        let stripped = std::str::from_utf8(&line)
            .unwrap_or("")
            .trim_end_matches(['\r', '\n']);
        if stripped == "failures:" {
            in_failures_block = true;
            in_stdout_block = false;
            continue;
        }
        if in_failures_block && stripped.starts_with("---- ") && stripped.ends_with(" stdout ----")
        {
            in_stdout_block = true;
            continue;
        }
        if !in_stdout_block && stripped.starts_with("test result: ") {
            in_failures_block = false;
            if stripped.starts_with(pass_summary_prefix) {
                pass_summary_count += 1;
            } else if stripped.starts_with(fail_summary_prefix) {
                fail_summary_count += 1;
            }
            continue;
        }
        if !in_failures_block {
            if stripped == pass_line || stripped == pass_panic_line {
                ok_count += 1;
            } else if stripped == fail_line || stripped == fail_panic_line {
                failed_count += 1;
            }
        }
    }
    let status = child.wait()?;
    match expect {
        RegressionExpect::Fail => {
            if ok_count > 0 || pass_summary_count > 0 {
                bail!(
                    "Regression test `{test_name}` unexpectedly passed on the baseline commit \
                     (a valid regression test must fail on baseline before passing on candidate)."
                );
            }
            ensure!(
                !status.success() && failed_count == 1 && fail_summary_count == 1,
                "Baseline did not compile and fail exact test `{test_name}` \
                 (failed={failed_count}, fail_summaries={fail_summary_count}, passed={ok_count}, exit={status}). {missing_hint}"
            );
        }
        RegressionExpect::Pass => {
            ensure!(
                status.success()
                    && ok_count == 1
                    && pass_summary_count == 1
                    && failed_count == 0
                    && fail_summary_count == 0,
                "Candidate did not execute and pass exact test `{test_name}` \
                 (passed={ok_count}, pass_summaries={pass_summary_count}, failed={failed_count}, exit={status})."
            );
        }
    }
    Ok(())
}

/// Runs named exact-libtest acceptance witnesses (`[check:test/<name>]`) in a
/// fresh detached worktree at `head` (so untracked files or dirty state from
/// earlier verification stages cannot spoof tests) with any Nix devShell
/// resolved strictly from a clean detached `base` worktree.
///
/// # Trust boundary
///
/// A `pass` row means the name resolved to exactly one non-ignored test under the
/// standard libtest harness and that libtest reported it as the single passing test of
/// its run. That holds against an absent, renamed, ignored, duplicated or failing test.
///
/// All witnesses of one run share this checkout and build directory, so after each
/// witness the checkout is re-checked against the signed commit: a moved `HEAD`, a
/// modified tracked file, or a new untracked path Cargo could compile fails the stage
/// and names the test that left it. Ignored files are included deliberately, since
/// `.gitignore` is tracked and excluding them would let a candidate ignore `tests/` and
/// plant freely.
///
/// That re-check is hygiene, not isolation. It catches a witness that mutates the
/// checkout naively, which is what an honest candidate's bug looks like. It is not a
/// boundary against a candidate written to defeat it: witnesses run unsandboxed with
/// write access to the checkout, to its Git metadata and index, to the parent temporary
/// directory, and to the shared Cargo target directory, and each of those reaches the
/// next witness's build without producing a modified tracked file or an untracked path
/// this check would see.
///
/// Nor is the verdict itself covered: it is parsed from the test process's own stdout,
/// which a registered test can write directly before exiting successfully, never
/// reaching the assertion that follows. Running witnesses under a real sandbox and
/// taking the verdict from a trusted execution boundary instead of the candidate's
/// stdout are the changes that would close these paths, so a `pass` row must not be
/// read as proof against an adversarial candidate.
pub fn run_acceptance_tests_in_repo(
    repo: &Path,
    base: &str,
    head: &str,
    tests: &[String],
    env: &BTreeMap<String, String>,
    scratch: &Path,
    jobs: i64,
) -> std::result::Result<BTreeMap<String, String>, (BTreeMap<String, String>, StageRunError)> {
    let mut outcomes: BTreeMap<String, String> = BTreeMap::new();
    if tests.is_empty() {
        return Ok(outcomes);
    }
    if tests.len() > MAX_ACCEPTANCE_TESTS || !tests.iter().all(|t| is_valid_acceptance_test_name(t))
    {
        return Err((
            outcomes,
            StageRunError::Internal(anyhow!("Invalid acceptance_tests list")),
        ));
    }

    let git_out_in = |dir: &Path, args: &[&str]| -> Result<Vec<u8>> {
        let out = Command::new("git")
            .args(["-c", "core.hooksPath=/dev/null", "-C"])
            .arg(dir)
            .args(args)
            .env_clear()
            .envs(env)
            .output()?;
        ensure!(out.status.success(), "git {:?} failed", args);
        Ok(out.stdout)
    };

    let tmp = TempBuilder::new()
        .prefix("acceptance-tests-")
        .tempdir_in(scratch)
        .map_err(|e| (outcomes.clone(), StageRunError::Internal(anyhow!(e))))?;
    let original = tmp.path().join("base");
    let candidate = tmp.path().join("candidate");

    let cleanup = || {
        let _ = git_out_in(
            repo,
            &[
                "worktree",
                "remove",
                "--force",
                &candidate.to_string_lossy(),
            ],
        );
        let _ = git_out_in(
            repo,
            &["worktree", "remove", "--force", &original.to_string_lossy()],
        );
        let _ = git_out_in(repo, &["worktree", "prune"]);
    };

    if let Err(e) = git_out_in(
        repo,
        &[
            "worktree",
            "add",
            "--detach",
            &original.to_string_lossy(),
            base,
        ],
    ) {
        cleanup();
        return Err((outcomes, StageRunError::Internal(e)));
    }
    if let Err(e) = git_out_in(
        repo,
        &[
            "worktree",
            "add",
            "--detach",
            &candidate.to_string_lossy(),
            head,
        ],
    ) {
        cleanup();
        return Err((outcomes, StageRunError::Internal(e)));
    }

    let Ok(cand_lock) = lockfile(&candidate, ".") else {
        cleanup();
        return Err((
            outcomes,
            StageRunError::CommandFailed(
                "Named acceptance tests (`[check:test/<name>]`) require a Cargo workspace with tracked root `Cargo.toml` and `Cargo.lock`."
                    .to_owned(),
            ),
        ));
    };
    if git_out_in(
        &candidate,
        &["ls-files", "--error-unmatch", "--", "Cargo.lock"],
    )
    .is_err()
        || git_out_in(
            &candidate,
            &["ls-files", "--error-unmatch", "--", "Cargo.toml"],
        )
        .is_err()
    {
        cleanup();
        return Err((
            outcomes,
            StageRunError::CommandFailed(
                "Named acceptance tests (`[check:test/<name>]`) require tracked root `Cargo.toml` and `Cargo.lock`."
                    .to_owned(),
            ),
        ));
    }

    // Resolve any Nix development shell strictly from the clean detached `base`
    // worktree and fail closed if the candidate changed, removed, or introduced it.
    let base_shell_res = lockfile(&original, ".").and_then(|bl| locked_shell(&original, &bl));
    let nix_shell: Option<PathBuf> = match base_shell_res {
        Ok(base_selected) => {
            let cand_selected = match locked_shell(&candidate, &cand_lock) {
                Ok(sel) => sel,
                Err(_) => {
                    cleanup();
                    return Err((
                        outcomes,
                        StageRunError::Internal(anyhow!(
                            "The candidate removed or broke the locked Nix development shell."
                        )),
                    ));
                }
            };
            let flake_nix_rel = base_selected.join("flake.nix");
            let flake_lock_rel = base_selected.join("flake.lock");
            let diff_shell = match git_out_in(
                repo,
                &[
                    "diff",
                    "--name-only",
                    base,
                    head,
                    "--",
                    &flake_nix_rel.to_string_lossy(),
                    &flake_lock_rel.to_string_lossy(),
                ],
            ) {
                Ok(d) => d,
                Err(e) => {
                    cleanup();
                    return Err((outcomes, StageRunError::Internal(e)));
                }
            };
            if cand_selected != base_selected || !diff_shell.is_empty() {
                cleanup();
                return Err((
                    outcomes,
                    StageRunError::Internal(anyhow!(
                        "The candidate changed the selected Nix development shell."
                    )),
                ));
            }
            Some(original.join(&base_selected))
        }
        Err(_) => {
            if locked_shell(&candidate, &cand_lock).is_ok() {
                cleanup();
                return Err((
                    outcomes,
                    StageRunError::Internal(anyhow!(
                        "The candidate introduced a Nix development shell."
                    )),
                ));
            }
            None
        }
    };

    let mut cand_env = env.clone();
    cand_env.insert(
        "CARGO_TARGET_DIR".to_owned(),
        tmp.path().join("target").to_string_lossy().into_owned(),
    );

    let exe = match std::env::current_exe() {
        Ok(e) => e,
        Err(e) => {
            cleanup();
            return Err((outcomes, StageRunError::Internal(anyhow!(e))));
        }
    };

    // Witnesses share one writable checkout, so a passing earlier test can leave behind
    // the source of a later requested name and the next Cargo invocation will discover
    // and run it. Compare the set of untracked compilable paths against this baseline
    // after every witness and fail the stage the moment one appears. Ignored files are
    // deliberately included: `.gitignore` is tracked, so excluding them would let a
    // candidate ignore `tests/` and plant freely. Pre-existing untracked sources are
    // whitelisted by the baseline rather than rejected outright.
    let untracked_sources = |dir: &Path| -> Result<BTreeSet<String>> {
        // Buffering the whole listing would hand a witness an easy memory exhaustion: it
        // controls how many files exist. Stream it under a hard bound and fail closed,
        // because an unenumerable checkout cannot be shown to be free of planted source.
        let mut child = Command::new("git")
            .args(["-c", "core.hooksPath=/dev/null", "-C"])
            .arg(dir)
            .args(["ls-files", "--others", "-z"])
            .env_clear()
            .envs(env)
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .spawn()?;
        let pipe = child
            .stdout
            .take()
            .ok_or_else(|| anyhow!("git ls-files --others produced no stdout pipe"))?;
        let out = match read_bounded(pipe, MAX_UNTRACKED_LIST_BYTES) {
            Ok(bytes) => bytes,
            Err(err) => {
                let _ = child.kill();
                let _ = child.wait();
                return Err(err.context(format!(
                    "The candidate checkout holds more than {MAX_UNTRACKED_LIST_BYTES} bytes \
                     of untracked path names, so planted witness source cannot be ruled out"
                )));
            }
        };
        let status = child.wait()?;
        ensure!(status.success(), "git ls-files --others failed");
        Ok(String::from_utf8_lossy(&out)
            .split('\0')
            .filter(|path| !path.is_empty() && is_compilable_source_path(path))
            .map(ToOwned::to_owned)
            .collect())
    };
    let baseline_sources = match untracked_sources(&candidate) {
        Ok(paths) => paths,
        Err(err) => {
            cleanup();
            return Err((outcomes, StageRunError::Internal(err)));
        }
    };
    // The signed source must look identical before each witness runs, so contamination
    // is caught at the witness that caused it rather than after the whole set has run.
    let checkout_unchanged = |dir: &Path| -> Result<()> {
        let rev = String::from_utf8_lossy(&git_out_in(dir, &["rev-parse", "HEAD"])?)
            .trim()
            .to_owned();
        ensure!(
            rev == head,
            "Acceptance test moved the signed source commit."
        );
        let tracked = git_out_in(dir, &["status", "--porcelain", "--untracked-files=no"])?;
        ensure!(
            tracked.is_empty(),
            "Acceptance test modified tracked source in the candidate checkout."
        );
        let after = untracked_sources(dir)?;
        let planted: Vec<&str> = after
            .difference(&baseline_sources)
            .map(String::as_str)
            .collect();
        ensure!(
            planted.is_empty(),
            "Acceptance test left untracked source in the candidate checkout ({}), which a \
             later witness could compile as its own test. Acceptance test witnesses must not \
             write compilable source.",
            planted.join(", ")
        );
        Ok(())
    };

    for test_name in tests {
        let argv = vec![
            exe.to_string_lossy().into_owned(),
            "acceptance-test".to_owned(),
            test_name.clone(),
        ];
        let mut node = match match nix_shell.as_deref() {
            Some(shell) => dev_command(&candidate, &cand_lock, shell, &argv),
            None => direct_command(&candidate, &cand_lock, &argv),
        } {
            Ok(n) => n,
            Err(e) => {
                cleanup();
                return Err((outcomes, StageRunError::Internal(e)));
            }
        };
        if let Some(obj) = node.as_object_mut() {
            obj.insert(
                "name".into(),
                Value::String(format!("Acceptance test `{test_name}`")),
            );
        }
        match run_shards(&node, &candidate, &cand_env, 1, jobs, None) {
            Ok(()) => {
                // The hygiene re-check decides the row, so it runs before the row is
                // written: a witness that left the checkout changed must not be
                // reported as `pass` in the failure control record.
                match checkout_unchanged(&candidate) {
                    Ok(()) => {
                        outcomes.insert(test_name.clone(), "pass".to_owned());
                    }
                    Err(err) => {
                        outcomes.insert(test_name.clone(), "fail".to_owned());
                        cleanup();
                        return Err((
                            outcomes,
                            StageRunError::CommandFailed(format!(
                                "Exact test `{test_name}` contaminated the candidate checkout: {err}"
                            )),
                        ));
                    }
                }
            }
            Err(StageRunError::CommandFailed(msg)) => {
                outcomes.insert(test_name.clone(), "fail".to_owned());
                cleanup();
                return Err((outcomes, StageRunError::CommandFailed(msg)));
            }
            Err(StageRunError::Internal(err)) => {
                cleanup();
                return Err((outcomes, StageRunError::Internal(err)));
            }
        }
    }

    let clean_check = (|| -> Result<()> {
        let rev_after = String::from_utf8_lossy(&git_out_in(&candidate, &["rev-parse", "HEAD"])?)
            .trim()
            .to_owned();
        let diff_after = git_out_in(
            &candidate,
            &["status", "--porcelain", "--untracked-files=no"],
        )?;
        ensure!(
            rev_after == head && diff_after.is_empty(),
            "Acceptance test changed the signed source."
        );
        Ok(())
    })();
    cleanup();
    if let Err(err) = clean_check {
        return Err((outcomes, StageRunError::Internal(err)));
    }

    Ok(outcomes)
}

/// Whether an untracked path left in the candidate checkout is source a later Cargo
/// invocation could compile.
///
/// This is the most direct route by which one acceptance test witness could supply a
/// later witness's missing test: automatic target discovery picks up a new
/// `tests/<name>.rs`, and a new or rewritten manifest can declare targets outright.
/// Artifacts that Cargo never compiles — logs, fixtures, coverage output — are not
/// source and do not qualify. It is not the only route; see the trust boundary on
/// [`run_acceptance_tests_in_repo`].
pub fn is_compilable_source_path(path: &str) -> bool {
    let path = path.trim_end_matches('/');
    if path.is_empty() {
        return false;
    }
    path.ends_with(".rs")
        || path == "Cargo.toml"
        || path.ends_with("/Cargo.toml")
        || path == "build.rs"
        || path.ends_with("/build.rs")
}

/// Returns true iff `path` is a safe dedicated test/fixture path relative to
/// `workspace` eligible for overlaying from `head` onto a detached `base`
/// worktree during `regression-proof`.
pub fn is_regression_test_overlay_path(path: &str, workspace: &str) -> bool {
    if path.is_empty() || path.starts_with('/') || path.contains('\0') || path.contains('\\') {
        return false;
    }
    let rel = if workspace == "." {
        path
    } else {
        let prefix = format!("{workspace}/");
        let Some(stripped) = path.strip_prefix(&prefix) else {
            return false;
        };
        stripped
    };
    let parts: Vec<&str> = rel.split('/').collect();
    if parts.is_empty()
        || parts
            .iter()
            .any(|p| p.is_empty() || *p == "." || *p == "..")
    {
        return false;
    }
    // Reject build, VCS, policy, and script directories anywhere in the path
    // (including nested `tests/example/.cargo/config.toml`).
    if parts.iter().any(|p| {
        matches!(
            *p,
            ".git" | ".github" | ".cargo" | ".agents" | "nix" | "scripts"
        )
    }) {
        return false;
    }
    let file = *parts.last().unwrap_or(&"");
    if matches!(
        file,
        "Cargo.toml"
            | "Cargo.lock"
            | "build.rs"
            | "lib.rs"
            | "main.rs"
            | "flake.nix"
            | "flake.lock"
            | ".order-up.toml"
            | ".orderup.toml"
            | ".kitchen.toml"
            | "AGENTS.md"
            | "CLAUDE.md"
            | "rust-toolchain.toml"
            | "rust-toolchain"
            | "deny.toml"
    ) {
        return false;
    }
    // Reject `bin/` subtrees and nested `src/` production subtrees under
    // `tests`/`test`/`__tests__` BEFORE applying either test-directory or
    // filename rules (catches `tests/example/bin/smoke_test.rs`,
    // `src/bin/tool/tests/helper.rs`, and `tests/example/src/bin/smoke_test.rs`).
    let dirs = &parts[..parts.len().saturating_sub(1)];
    if dirs.contains(&"bin") {
        return false;
    }
    if let Some(test_dir_idx) = dirs
        .iter()
        .position(|p| matches!(*p, "tests" | "test" | "__tests__"))
    {
        return !dirs[test_dir_idx + 1..].contains(&"src");
    }
    file == "tests.rs"
        || file.ends_with("_test.rs")
        || file.ends_with("_tests.rs")
        || file.ends_with("_test.go")
        || file.ends_with("_test.py")
        || (file.starts_with("test_") && file.ends_with(".py"))
        || file.contains(".test.")
        || file.contains(".spec.")
}

/// Overlays dedicated test files changed in `base..head` within `workspace`
/// from commit `head` onto `baseline_worktree` without touching production
/// source or build files.
pub fn apply_regression_test_overlay(
    repo: &Path,
    baseline_worktree: &Path,
    base: &str,
    head: &str,
    workspace: &str,
    env: &BTreeMap<String, String>,
) -> Result<Vec<String>> {
    let diff_out = Command::new("git")
        .args(["-c", "core.hooksPath=/dev/null", "-C"])
        .arg(repo)
        .args(["diff", "--raw", "--no-renames", "-z", base, head])
        .env_clear()
        .envs(env)
        .output()?;
    ensure!(
        diff_out.status.success(),
        "git diff --raw --no-renames -z failed"
    );
    let diff_raw = String::from_utf8(diff_out.stdout)
        .map_err(|_| anyhow!("Candidate diff contains non-UTF-8 file paths"))?;
    let entries = parse_git_diff_raw_z(&diff_raw)?;

    let mut overlaid = Vec::new();
    for entry in entries {
        if !is_regression_test_overlay_path(&entry.path, workspace) {
            continue;
        }
        if entry.status == GitDiffStatus::Deleted {
            continue;
        }
        ensure!(
            entry.new_mode.is_regular_blob(),
            "Refusing non-regular file mode `{}` in regression test overlay: {}",
            entry.new_mode,
            entry.path
        );
        let blob_spec = format!("{head}:{}", entry.path);
        let show_out = Command::new("git")
            .args(["-c", "core.hooksPath=/dev/null", "-C"])
            .arg(repo)
            .args(["show", &blob_spec])
            .env_clear()
            .envs(env)
            .output()?;
        ensure!(
            show_out.status.success(),
            "git show {blob_spec} failed for regression test overlay"
        );

        let mut cursor = baseline_worktree.to_path_buf();
        let parts: Vec<&str> = entry.path.split('/').collect();
        for dir in &parts[..parts.len().saturating_sub(1)] {
            cursor.push(dir);
            if let Ok(meta) = std::fs::symlink_metadata(&cursor) {
                ensure!(
                    !meta.file_type().is_symlink() && meta.file_type().is_dir(),
                    "Refusing symlink or non-directory component in regression test overlay: {}",
                    entry.path
                );
            } else {
                std::fs::create_dir(&cursor)?;
            }
        }
        let dest = baseline_worktree.join(&entry.path);
        if let Ok(meta) = std::fs::symlink_metadata(&dest) {
            ensure!(
                !meta.file_type().is_symlink() && meta.file_type().is_file(),
                "Refusing symlink destination in regression test overlay: {}",
                entry.path
            );
        }
        std::fs::write(&dest, &show_out.stdout)?;
        overlaid.push(entry.path);
    }
    overlaid.sort();
    Ok(overlaid)
}

fn direct_command(repo: &Path, lock: &Path, argv: &[String]) -> Result<Value> {
    let repo_canon = std::fs::canonicalize(repo)?;
    let cwd_rel = lock
        .parent()
        .unwrap_or(&repo_canon)
        .strip_prefix(&repo_canon)?;
    let cwd_str = if cwd_rel.as_os_str().is_empty() {
        ".".to_owned()
    } else {
        cwd_rel.to_string_lossy().into_owned()
    };
    Ok(serde_json::json!({
        "name": "Regression proof node",
        "cwd": cwd_str,
        "argv": argv,
    }))
}

/// Runs red-to-green regression proof on an already-verified candidate checkout:
/// 1. Overlays dedicated test changes from `head` onto a fresh `base` worktree.
/// 2. Proves the exact named test compiles and FAILS on `base`.
/// 3. Proves the exact named test compiles and PASSES on `head`.
/// 4. When either run emits `spanshot` JSONL traces, diffs them into bounded
///    shape-redacted [`RuntimeTraceDiffEvidence`].
#[allow(clippy::too_many_arguments)]
pub fn run_regression_proof_in_repo(
    repo: &Path,
    base: &str,
    head: &str,
    workspace_arg: &str,
    test_arg: &str,
    env: &BTreeMap<String, String>,
    data_dir: &Path,
    require_nix_shell: bool,
    scratch: &Path,
    jobs: i64,
    trace_policy: Option<&TracePolicy>,
) -> std::result::Result<RegressionProofOutcome, StageRunError> {
    if !test_re().is_match(test_arg) {
        return Err(StageRunError::Internal(anyhow!("Invalid exact test name")));
    }
    if let Err(err) = workspace_name(workspace_arg) {
        return Err(StageRunError::Internal(err));
    }
    let git_out = |args: &[&str]| -> Result<Vec<u8>> {
        let out = Command::new("git")
            .args(["-c", "core.hooksPath=/dev/null", "-C"])
            .arg(repo)
            .args(args)
            .env_clear()
            .envs(env)
            .output()?;
        ensure!(out.status.success(), "git {:?} failed", args);
        Ok(out.stdout)
    };

    let lock = lockfile(repo, workspace_arg).map_err(StageRunError::Internal)?;
    let repo_canon =
        std::fs::canonicalize(repo).map_err(|e| StageRunError::Internal(anyhow!(e)))?;
    let lock_rel = lock
        .strip_prefix(&repo_canon)
        .map_err(|e| StageRunError::Internal(anyhow!(e)))?;
    let toml_rel = lock
        .parent()
        .unwrap()
        .join("Cargo.toml")
        .strip_prefix(&repo_canon)
        .map_err(|e| StageRunError::Internal(anyhow!(e)))?
        .to_path_buf();
    git_out(&[
        "ls-files",
        "--error-unmatch",
        "--",
        &lock_rel.to_string_lossy(),
    ])
    .map_err(StageRunError::Internal)?;
    git_out(&[
        "ls-files",
        "--error-unmatch",
        "--",
        &toml_rel.to_string_lossy(),
    ])
    .map_err(StageRunError::Internal)?;

    let tmp = TempBuilder::new()
        .prefix("regression-proof-")
        .tempdir_in(scratch)
        .map_err(|e| StageRunError::Internal(anyhow!(e)))?;

    let original = tmp.path().join("base");
    git_out(&[
        "worktree",
        "add",
        "--detach",
        &original.to_string_lossy(),
        base,
    ])
    .map_err(StageRunError::Internal)?;

    let base_lock = lockfile(&original, workspace_arg).map_err(StageRunError::Internal)?;
    let nix_shell: Option<PathBuf> = if require_nix_shell {
        let selected = locked_shell(repo, &lock).map_err(StageRunError::Internal)?;
        let base_selected = locked_shell(&original, &base_lock).map_err(StageRunError::Internal)?;
        let flake_nix_rel = selected.join("flake.nix");
        let flake_lock_rel = selected.join("flake.lock");
        let diff_shell = git_out(&[
            "diff",
            "--name-only",
            base,
            head,
            "--",
            &flake_nix_rel.to_string_lossy(),
            &flake_lock_rel.to_string_lossy(),
        ])
        .map_err(StageRunError::Internal)?;
        if selected != base_selected || !diff_shell.is_empty() {
            return Err(StageRunError::Internal(anyhow!(
                "The candidate changed the selected Nix development shell."
            )));
        }
        Some(original.join(&selected))
    } else if let Ok(base_selected) = locked_shell(&original, &base_lock) {
        let selected = locked_shell(repo, &lock).map_err(StageRunError::Internal)?;
        let flake_nix_rel = base_selected.join("flake.nix");
        let flake_lock_rel = base_selected.join("flake.lock");
        let diff_shell = git_out(&[
            "diff",
            "--name-only",
            base,
            head,
            "--",
            &flake_nix_rel.to_string_lossy(),
            &flake_lock_rel.to_string_lossy(),
        ])
        .map_err(StageRunError::Internal)?;
        if selected != base_selected || !diff_shell.is_empty() {
            return Err(StageRunError::Internal(anyhow!(
                "The candidate changed the selected Nix development shell."
            )));
        }
        Some(original.join(&base_selected))
    } else {
        if locked_shell(repo, &lock).is_ok() {
            return Err(StageRunError::Internal(anyhow!(
                "The candidate introduced a Nix development shell."
            )));
        }
        None
    };

    let baseline_repro = tmp.path().join("baseline-repro");
    git_out(&[
        "worktree",
        "add",
        "--detach",
        &baseline_repro.to_string_lossy(),
        base,
    ])
    .map_err(StageRunError::Internal)?;
    let baseline_lock =
        lockfile(&baseline_repro, workspace_arg).map_err(StageRunError::Internal)?;
    let overlay_paths =
        apply_regression_test_overlay(repo, &baseline_repro, base, head, workspace_arg, env)
            .map_err(StageRunError::Internal)?;

    // Isolate target directories per worktree so Cargo never reuses stale
    // baseline artifacts when building the candidate (worktree checkouts share
    // timestamps within the same second). `sccache` still shares dependencies.
    let before_trace = tmp.path().join("trace-before.jsonl");
    let after_trace = tmp.path().join("trace-after.jsonl");
    let default_trace = TracePolicy::default();
    let effective_trace = trace_policy.unwrap_or(&default_trace);

    let mut baseline_env = env.clone();
    baseline_env.insert(
        "CARGO_TARGET_DIR".to_owned(),
        tmp.path()
            .join("target-baseline")
            .to_string_lossy()
            .into_owned(),
    );
    apply_trace_capture_env(&mut baseline_env, &before_trace, effective_trace);

    let mut candidate_env = env.clone();
    candidate_env.insert(
        "CARGO_TARGET_DIR".to_owned(),
        tmp.path()
            .join("target-candidate")
            .to_string_lossy()
            .into_owned(),
    );
    apply_trace_capture_env(&mut candidate_env, &after_trace, effective_trace);

    let exe = std::env::current_exe().map_err(|e| StageRunError::Internal(anyhow!(e)))?;
    let fail_argv = vec![
        exe.to_string_lossy().into_owned(),
        "regression-proof".to_owned(),
        "--data-dir".to_owned(),
        data_dir.to_string_lossy().into_owned(),
        "--expect".to_owned(),
        "fail".to_owned(),
        test_arg.to_owned(),
    ];
    let pass_argv = vec![
        exe.to_string_lossy().into_owned(),
        "regression-proof".to_owned(),
        "--data-dir".to_owned(),
        data_dir.to_string_lossy().into_owned(),
        "--expect".to_owned(),
        "pass".to_owned(),
        test_arg.to_owned(),
    ];

    let fail_node = match nix_shell.as_deref() {
        Some(shell) => dev_command(&baseline_repro, &baseline_lock, shell, &fail_argv),
        None => direct_command(&baseline_repro, &baseline_lock, &fail_argv),
    }
    .map_err(StageRunError::Internal)?;
    let pass_node = match nix_shell.as_deref() {
        Some(shell) => dev_command(repo, &lock, shell, &pass_argv),
        None => direct_command(repo, &lock, &pass_argv),
    }
    .map_err(StageRunError::Internal)?;

    let baseline_res = run_shards(&fail_node, &baseline_repro, &baseline_env, 1, jobs, None);
    let candidate_res = match baseline_res {
        Ok(()) => run_shards(&pass_node, repo, &candidate_env, 1, jobs, None),
        Err(err) => Err(err),
    };

    // Always clean up detached worktrees attached to `repo` before checking tree state.
    let _ = git_out(&[
        "worktree",
        "remove",
        "--force",
        &baseline_repro.to_string_lossy(),
    ]);
    let _ = git_out(&["worktree", "remove", "--force", &original.to_string_lossy()]);
    let _ = git_out(&["worktree", "prune"]);

    candidate_res?;

    let rev_after =
        String::from_utf8_lossy(&git_out(&["rev-parse", "HEAD"]).map_err(StageRunError::Internal)?)
            .trim()
            .to_owned();
    let diff_after = git_out(&["diff", "--name-only", "HEAD"]).map_err(StageRunError::Internal)?;
    if rev_after != head || !diff_after.is_empty() {
        return Err(StageRunError::Internal(anyhow!(
            "Regression proof changed the signed source."
        )));
    }

    let trace_diff = build_trace_diff_evidence(test_arg, &before_trace, &after_trace);

    Ok(RegressionProofOutcome {
        test: test_arg.to_owned(),
        workspace: workspace_arg.to_owned(),
        overlay_paths,
        trace_diff,
    })
}

fn apply_trace_capture_env(
    env: &mut BTreeMap<String, String>,
    trace_file: &Path,
    policy: &TracePolicy,
) {
    let file_str = trace_file.to_string_lossy().into_owned();
    let slow_str = policy.slow_ms.to_string();

    // Always supply the default SPANSHOT_* keys and strip PLAIN_FIELDS so the
    // verifier trust boundary enforces shape-only redaction.
    let default_keys = spanshot::EnvKeys::default();
    env.insert(default_keys.file, file_str.clone());
    env.insert(default_keys.slow_ms, slow_str.clone());
    env.remove(&default_keys.plain_fields);

    // If the repository declared a custom prefix (e.g. ORDER_UP_TRACE), inject
    // it alongside the default so both app-prefixed and generic test binaries record.
    let custom_keys = spanshot::EnvKeys::with_prefix(&policy.env_prefix);
    env.insert(custom_keys.file, file_str);
    env.insert(custom_keys.slow_ms, slow_str);
    env.remove(&custom_keys.plain_fields);
}

const MAX_INGEST_ROOTS_PER_SIDE: usize = 64;
const MAX_INGEST_NODES_PER_SIDE: usize = 1024;
const MAX_INGEST_DEPTH: usize = 24;
const MAX_INGEST_FIELDS_PER_SPAN: usize = 16;
const MAX_INGEST_MARKS_PER_SPAN: usize = 16;
const MAX_INGEST_AGGREGATE_PATH_BYTES: usize = 32 * 1024;

enum CaptureRead {
    Missing,
    Valid(Vec<spanshot::TraceRecord>),
    Invalid,
}

#[derive(Default)]
struct IngestBudget {
    nodes: usize,
    aggregate_path_bytes: usize,
}

fn sanitize_spanshot_node(
    node: spanshot::SpanNode,
    depth: usize,
    parent_path_bytes: usize,
    budget: &mut IngestBudget,
) -> Option<spanshot::SpanNode> {
    if depth > MAX_INGEST_DEPTH || node.dur_us > MAX_SAFE_WIRE_INT {
        return None;
    }
    budget.nodes += 1;
    if budget.nodes > MAX_INGEST_NODES_PER_SIDE {
        return None;
    }
    let name = sanitize_trace_ident(&node.name);
    let target = sanitize_trace_ident(&node.target);
    let at = node.at.map(|raw| sanitize_trace_callsite(&raw));

    let path_bytes = if parent_path_bytes == 0 {
        name.len()
    } else {
        parent_path_bytes
            .saturating_add(3)
            .saturating_add(name.len())
    };
    budget.aggregate_path_bytes = budget.aggregate_path_bytes.saturating_add(path_bytes);
    if budget.aggregate_path_bytes > MAX_INGEST_AGGREGATE_PATH_BYTES {
        return None;
    }

    if node.fields.len() > MAX_INGEST_FIELDS_PER_SPAN
        || node.marks.len() > MAX_INGEST_MARKS_PER_SPAN
    {
        return None;
    }

    let mut fields = BTreeMap::new();
    for (k, v) in node.fields {
        let key = sanitize_trace_ident(&k);
        let key = if key.len() > 64 {
            key[..64].to_owned()
        } else {
            key
        };
        fields.insert(key, sanitize_shape_value(&v));
    }

    let marks = node
        .marks
        .into_iter()
        .map(|m| spanshot::Mark {
            level: m.level,
            at: sanitize_trace_callsite(&m.at),
            target: sanitize_trace_ident(&m.target),
            // Enforce shape-only privacy: discard all candidate-emitted mark messages.
            message: None,
        })
        .collect();

    let mut children = Vec::with_capacity(node.children.len());
    for child in node.children {
        match child {
            spanshot::Child::Span(span) => {
                children.push(spanshot::Child::Span(sanitize_spanshot_node(
                    span,
                    depth + 1,
                    path_bytes,
                    budget,
                )?));
            }
            spanshot::Child::Folded(group) => {
                if group.count > MAX_SAFE_WIRE_INT
                    || group.total_us > MAX_SAFE_WIRE_INT
                    || group.max_us > MAX_SAFE_WIRE_INT
                    || group.errors > MAX_SAFE_WIRE_INT
                {
                    return None;
                }
                budget.nodes += 1;
                if budget.nodes > MAX_INGEST_NODES_PER_SIDE {
                    return None;
                }
                let g_name = sanitize_trace_ident(&group.name);
                let g_target = sanitize_trace_ident(&group.target);
                let g_path_bytes = path_bytes.saturating_add(3).saturating_add(g_name.len());
                budget.aggregate_path_bytes =
                    budget.aggregate_path_bytes.saturating_add(g_path_bytes);
                if budget.aggregate_path_bytes > MAX_INGEST_AGGREGATE_PATH_BYTES {
                    return None;
                }
                children.push(spanshot::Child::Folded(spanshot::FoldedGroup {
                    name: g_name,
                    target: g_target,
                    count: group.count,
                    total_us: group.total_us,
                    max_us: group.max_us,
                    errors: group.errors,
                }));
            }
        }
    }

    Some(spanshot::SpanNode {
        name,
        target,
        at,
        dur_us: node.dur_us,
        fields,
        marks,
        children,
    })
}

fn read_bounded_spanshot_file(path: &Path) -> CaptureRead {
    use std::os::unix::fs::OpenOptionsExt as _;

    let mut options = std::fs::OpenOptions::new();
    // O_NOFOLLOW rejects symlinks; O_NONBLOCK prevents opening a candidate-created
    // FIFO from blocking indefinitely before the regular-file fstat check runs.
    options
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
    let file = match options.open(path) {
        Ok(file) => file,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return CaptureRead::Missing,
        Err(_) => return CaptureRead::Invalid,
    };
    let Ok(meta) = file.metadata() else {
        return CaptureRead::Invalid;
    };
    if !meta.is_file() {
        return CaptureRead::Invalid;
    }
    if meta.len() == 0 {
        return CaptureRead::Missing;
    }
    if meta.len() > MAX_TRACE_CAPTURE_BYTES {
        return CaptureRead::Invalid;
    }

    let mut raw = Vec::new();
    if file
        .take(MAX_TRACE_CAPTURE_BYTES.saturating_add(1))
        .read_to_end(&mut raw)
        .is_err()
    {
        return CaptureRead::Invalid;
    }
    if raw.is_empty() {
        return CaptureRead::Missing;
    }
    if raw.len() as u64 > MAX_TRACE_CAPTURE_BYTES {
        return CaptureRead::Invalid;
    }

    let Ok(parsed) = spanshot::model::parse_traces(raw.as_slice()) else {
        return CaptureRead::Invalid;
    };
    if parsed.is_empty() {
        return CaptureRead::Missing;
    }
    if parsed.len() > MAX_INGEST_ROOTS_PER_SIDE {
        return CaptureRead::Invalid;
    }

    let mut budget = IngestBudget::default();
    let mut sanitized = Vec::with_capacity(parsed.len());
    for rec in parsed {
        if rec.v != spanshot::model::FORMAT_VERSION {
            return CaptureRead::Invalid;
        }
        let Some(root) = sanitize_spanshot_node(rec.root, 0, 0, &mut budget) else {
            return CaptureRead::Invalid;
        };
        sanitized.push(spanshot::TraceRecord { v: rec.v, root });
    }
    CaptureRead::Valid(sanitized)
}

pub(crate) fn build_trace_diff_evidence(
    test_name: &str,
    before_path: &Path,
    after_path: &Path,
) -> Option<RuntimeTraceDiffEvidence> {
    let before = match read_bounded_spanshot_file(before_path) {
        CaptureRead::Valid(records) => records,
        CaptureRead::Missing => Vec::new(),
        CaptureRead::Invalid => return None,
    };
    let after = match read_bounded_spanshot_file(after_path) {
        CaptureRead::Valid(records) => records,
        CaptureRead::Missing => Vec::new(),
        CaptureRead::Invalid => return None,
    };
    if before.is_empty() && after.is_empty() {
        return None;
    }
    let diff = spanshot::diff::diff_traces(&before, &after, spanshot::diff::DiffOptions::default());
    RuntimeTraceDiffEvidence::build_bounded(
        test_name,
        before.into_iter().map(convert_trace_record).collect(),
        after.into_iter().map(convert_trace_record).collect(),
        convert_trace_diff(diff),
    )
}

fn convert_trace_record(rec: spanshot::TraceRecord) -> RuntimeTraceRecord {
    RuntimeTraceRecord {
        v: rec.v,
        root: convert_span_node(rec.root),
    }
}

fn convert_span_node(node: spanshot::SpanNode) -> RuntimeSpanNode {
    RuntimeSpanNode {
        name: node.name,
        target: node.target,
        at: node.at,
        dur_us: node.dur_us,
        fields: node.fields,
        marks: node
            .marks
            .into_iter()
            .map(|m| RuntimeMark {
                level: match m.level {
                    spanshot::MarkLevel::Error => RuntimeMarkLevel::Error,
                    spanshot::MarkLevel::Warn => RuntimeMarkLevel::Warn,
                },
                at: m.at,
                target: m.target,
                message: m.message,
            })
            .collect(),
        children: node
            .children
            .into_iter()
            .map(|c| match c {
                spanshot::Child::Span(span) => RuntimeSpanChild::Span(convert_span_node(span)),
                spanshot::Child::Folded(group) => RuntimeSpanChild::Folded(RuntimeFoldedGroup {
                    name: group.name,
                    target: group.target,
                    count: group.count,
                    total_us: group.total_us,
                    max_us: group.max_us,
                    errors: group.errors,
                }),
            })
            .collect(),
    }
}

fn convert_trace_diff(diff: spanshot::diff::TraceDiff) -> RuntimeTraceDiff {
    RuntimeTraceDiff {
        before_traces: diff.before_traces,
        after_traces: diff.after_traces,
        first_divergence: diff.first_divergence.map(|d| RuntimeTraceDivergence {
            path: d.path,
            before: d.before,
            after: d.after,
        }),
        changes: diff
            .changes
            .into_iter()
            .map(|c| match c {
                spanshot::diff::Change::Errors(e) => {
                    RuntimeTraceChange::Errors(RuntimeErrorChange {
                        path: e.path,
                        before: e.before,
                        after: e.after,
                        new_sites: e.new_sites,
                        gone_sites: e.gone_sites,
                    })
                }
                spanshot::diff::Change::Added(p) => RuntimeTraceChange::Added(RuntimePathChange {
                    path: p.path,
                    calls: p.calls,
                }),
                spanshot::diff::Change::Removed(p) => {
                    RuntimeTraceChange::Removed(RuntimePathChange {
                        path: p.path,
                        calls: p.calls,
                    })
                }
                spanshot::diff::Change::Calls(c) => RuntimeTraceChange::Calls(RuntimeCountChange {
                    path: c.path,
                    before: c.before,
                    after: c.after,
                }),
                spanshot::diff::Change::Duration(d) => {
                    RuntimeTraceChange::Duration(RuntimeDurationChange {
                        path: d.path,
                        before_mean_us: d.before_mean_us,
                        after_mean_us: d.after_mean_us,
                    })
                }
            })
            .collect(),
        hidden_by_folding: diff.hidden_by_folding,
    }
}

/// Structured result of statically validating a `bootstrap-verification` candidate.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BootstrapVerifyOutcome {
    pub manifest_hash: String,
    pub stage_keys: Vec<String>,
    pub browser_criteria: Vec<String>,
    pub skill_paths: Vec<String>,
    pub pillars: Vec<String>,
}

/// Statically validates a `bootstrap-verification` candidate commit WITHOUT
/// executing unreviewed candidate-authored `.order-up.toml` commands:
/// 1. Parses and validates `.order-up.toml` at `head` using the same
///    `StagePlan::verification_stages()` admission invariant enforced for
///    subsequent runs (plus `[app]`/`[app.criteria]` and contained `cwd` dirs).
/// 2. Verifies a non-empty verification `SKILL.md` under `.agents/skills/`
///    (preferring `.agents/skills/verify-*/SKILL.md`, otherwise any non-empty
///    `.agents/skills/*/SKILL.md` added/updated in `base..head`) and validates
///    all five pillars (`Launch`, `Doctor`, `Drive`, `Evidence`, `Cleanup`)
///    strictly within that verification skill directory.
pub async fn validate_bootstrap_verification_in_repo(
    repo: &Path,
    target_id: &str,
    head: &str,
    types_dir: &Path,
) -> std::result::Result<BootstrapVerifyOutcome, StageRunError> {
    if target_id.is_empty()
        || target_id.contains('/')
        || target_id.contains('\\')
        || target_id.contains("..")
        || target_id.contains('\0')
    {
        return Err(StageRunError::Internal(anyhow!(
            "Invalid target_id for bootstrap-verify: {target_id}"
        )));
    }
    let runner = TokioCommandRunner;
    let types_opt = types_dir.is_dir().then_some(types_dir);
    let policy = plan_from_repo(&runner, repo, head, types_opt)
        .await
        .map_err(|e| {
            StageRunError::CommandFailed(format!(
                "Drafted `.order-up.toml` failed static manifest validation: {e:#}"
            ))
        })?;
    if policy.manifest.as_deref() != Some(".order-up.toml") {
        return Err(StageRunError::CommandFailed(
            "Bootstrap verification candidate must provide a valid root `.order-up.toml`."
                .to_owned(),
        ));
    }

    // Enforce the exact same admission invariant that `step_prepare` / `step_verify`
    // require for subsequent runs: the manifest must declare at least one runnable
    // `verification` stage (quick-only manifests are rejected).
    if let Err(err) = policy.verification_stages() {
        return Err(StageRunError::CommandFailed(format!(
            "Drafted `.order-up.toml` must declare at least one runnable `verification` stage: {err:#}"
        )));
    }

    let repo_canon = std::fs::canonicalize(repo)
        .map_err(|e| StageRunError::Internal(anyhow!("canonicalize repo: {e}")))?;
    let validate_cwd = |label: &str, cwd_rel: &str| -> std::result::Result<(), StageRunError> {
        let joined = repo_canon.join(cwd_rel);
        let Ok(canon) = std::fs::canonicalize(&joined) else {
            return Err(StageRunError::CommandFailed(format!(
                "{label} declares cwd `{cwd_rel}` which does not exist in the candidate checkout."
            )));
        };
        if !canon.starts_with(&repo_canon) || !canon.is_dir() {
            return Err(StageRunError::CommandFailed(format!(
                "{label} declares cwd `{cwd_rel}` outside the repository root."
            )));
        }
        Ok(())
    };
    let mut stage_keys: Vec<String> = Vec::with_capacity(policy.stages.len());
    for (key, stage) in &policy.stages {
        stage_keys.push(key.clone());
        let cwd_rel = stage.get("cwd").and_then(Value::as_str).unwrap_or(".");
        validate_cwd(&format!("Stage `{key}`"), cwd_rel)?;
        if let Some(phases) = stage.get("phases").and_then(Value::as_object) {
            for (phase_name, phase_def) in phases {
                if let Some(phase_cwd) = phase_def.get("cwd").and_then(Value::as_str) {
                    validate_cwd(&format!("Stage `{key}` phase `{phase_name}`"), phase_cwd)?;
                }
            }
        }
    }

    let mut browser_criteria = Vec::new();
    if let Some(ref app) = policy.app {
        if let Err(err) = crate::browser::validate_app(app) {
            return Err(StageRunError::CommandFailed(format!(
                "Drafted `[app]` browser contract failed validation: {err:#}"
            )));
        }
        if let Some(criteria) = app.get("criteria").and_then(Value::as_object) {
            browser_criteria = criteria.keys().cloned().collect();
        }
    }

    // Scope inspection strictly to the requested target's verification skill
    // directory (`.agents/skills/verify-<target_id>`) so unrelated existing
    // skills (including pre-existing helper scripts) neither satisfy nor break
    // bootstrap validation.
    let target_skill_dir = format!(".agents/skills/verify-{target_id}");
    let skill_md_path = format!("{target_skill_dir}/SKILL.md");
    let features_prefix = format!("{target_skill_dir}/features/");

    let ls_out = Command::new("git")
        .args(["-c", "core.hooksPath=/dev/null", "-C"])
        .arg(repo)
        .args(["ls-tree", "-r", "-z", head, "--", &target_skill_dir])
        .output()
        .map_err(|e| StageRunError::Internal(anyhow!("git ls-tree failed: {e}")))?;
    if !ls_out.status.success() {
        return Err(StageRunError::CommandFailed(format!(
            "Failed to inspect `{target_skill_dir}` in candidate commit."
        )));
    }

    let mut skill_paths: Vec<String> = Vec::new();
    for raw_entry in ls_out.stdout.split(|&b| b == 0) {
        if raw_entry.is_empty() {
            continue;
        }
        let Some(tab_pos) = raw_entry.iter().position(|&b| b == b'\t') else {
            continue;
        };
        let meta = std::str::from_utf8(&raw_entry[..tab_pos]).unwrap_or("");
        let mode = meta.split(' ').next().unwrap_or("");
        let Ok(path) = std::str::from_utf8(&raw_entry[tab_pos + 1..]) else {
            return Err(StageRunError::CommandFailed(format!(
                "Non-UTF-8 path found under `{target_skill_dir}`."
            )));
        };
        if mode != "100644" {
            return Err(StageRunError::CommandFailed(format!(
                "Refusing non-regular file mode `{mode}` under `{target_skill_dir}`: {path}"
            )));
        }
        skill_paths.push(path.to_owned());
    }
    skill_paths.sort();

    if !skill_paths.iter().any(|p| p == &skill_md_path) {
        return Err(StageRunError::CommandFailed(format!(
            "Bootstrap verification requires a non-empty verification `SKILL.md` at `{skill_md_path}`."
        )));
    }

    let show_skill = Command::new("git")
        .args(["-c", "core.hooksPath=/dev/null", "-C"])
        .arg(repo)
        .args(["show", &format!("{head}:{skill_md_path}")])
        .output()
        .map_err(|e| StageRunError::Internal(anyhow!("git show failed: {e}")))?;
    if !show_skill.status.success() {
        return Err(StageRunError::CommandFailed(format!(
            "Failed to read `{skill_md_path}` in candidate commit."
        )));
    }
    let skill_text = String::from_utf8_lossy(&show_skill.stdout);
    if skill_text.trim().is_empty() {
        return Err(StageRunError::CommandFailed(format!(
            "Bootstrap verification requires a non-empty verification `SKILL.md` at `{skill_md_path}`."
        )));
    }

    const MAX_SKILL_SCAN_BYTES: usize = 512 * 1024;
    let mut combined_lower = skill_text
        .chars()
        .take(MAX_SKILL_SCAN_BYTES)
        .collect::<String>()
        .to_ascii_lowercase();
    combined_lower.push('\n');
    for p in &skill_paths {
        if p.starts_with(&features_prefix)
            && p.ends_with(".md")
            && combined_lower.len() < MAX_SKILL_SCAN_BYTES
        {
            let show = Command::new("git")
                .args(["-c", "core.hooksPath=/dev/null", "-C"])
                .arg(repo)
                .args(["show", &format!("{head}:{p}")])
                .output()
                .map_err(|e| StageRunError::Internal(anyhow!("git show failed: {e}")))?;
            if show.status.success() {
                let text = String::from_utf8_lossy(&show.stdout);
                let remaining = MAX_SKILL_SCAN_BYTES.saturating_sub(combined_lower.len());
                combined_lower.push_str(
                    &text
                        .chars()
                        .take(remaining)
                        .collect::<String>()
                        .to_ascii_lowercase(),
                );
                combined_lower.push('\n');
            }
        }
    }

    let mut pillars = Vec::new();
    let mut missing = Vec::new();
    for &pillar in REQUIRED_VERIFICATION_PILLARS {
        if combined_lower.contains(pillar) {
            pillars.push(pillar.to_owned());
        } else {
            missing.push(pillar);
        }
    }
    if !missing.is_empty() {
        return Err(StageRunError::CommandFailed(format!(
            "Verification skill `{skill_md_path}` is missing required pillar section(s): {}.",
            missing.join(", ")
        )));
    }

    Ok(BootstrapVerifyOutcome {
        manifest_hash: policy.hash,
        stage_keys,
        browser_criteria,
        skill_paths,
        pillars,
    })
}

/// Structured result of validating a `lint-graduation` candidate commit.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LintProofOutcome {
    pub rule_ids: Vec<String>,
    pub rule_files: Vec<String>,
    pub test_files: Vec<String>,
    pub clippy_disallowed_added: Vec<String>,
    pub ast_grep_tests_passed: bool,
    pub base_scan_clean: bool,
}

const CLIPPY_DISALLOWED_KEYS: &[&str] = &[
    "disallowed-methods",
    "disallowed-types",
    "disallowed-macros",
];
const CLIPPY_DISALLOWED_ENTRY_KEYS: &[&str] = &["path", "reason", "replacement", "allow-invalid"];
const MAX_LINT_YAML_BYTES: usize = 256 * 1024;
const MAX_CLIPPY_TOML_BYTES: usize = 512 * 1024;
const MAX_AST_GREP_DIAG_CHARS: usize = 4000;

fn is_valid_ast_grep_rule_id(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= 128
        && id
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-'))
}

fn is_yaml_doc_marker(line: &str, marker: &str) -> bool {
    let Some(rest) = line.strip_prefix(marker) else {
        return false;
    };
    rest.is_empty()
        || rest.starts_with(' ')
        || rest.starts_with('\t')
        || rest.starts_with('\r')
        || rest.starts_with('#')
}

fn is_valid_yaml_key(key: &str) -> bool {
    let mut chars = key.chars();
    let Some(first) = chars.next() else {
        return false;
    };
    key.len() <= 64
        && (first.is_ascii_alphabetic() || first == '_')
        && chars.all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '-'))
}

fn strip_plain_inline_comment(raw: &str) -> &str {
    let bytes = raw.as_bytes();
    for i in 0..bytes.len() {
        if bytes[i] == b'#' && (i == 0 || bytes[i - 1] == b' ') {
            return &raw[..i];
        }
    }
    raw
}

fn is_trailing_comment_or_empty(after: &str) -> bool {
    let trimmed = after.trim_start_matches(' ');
    trimmed.is_empty() || (after.starts_with(' ') && trimmed.starts_with('#'))
}

fn split_canonical_mapping_entry(s: &str) -> Option<(&str, &str)> {
    let (key, rest) = s.split_once(':')?;
    if !is_valid_yaml_key(key) {
        return None;
    }
    if !rest.is_empty() && !rest.starts_with(' ') {
        return None;
    }
    Some((key, rest))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CanonicalValueKind {
    Empty,
    BlockScalar,
    Scalar,
}

#[derive(Debug, Clone, Copy)]
struct BlockScalarState {
    parent_indent: usize,
    content_indent: Option<usize>,
    max_leading_blank_indent: usize,
}

/// Validates a single-line canonical YAML value (mapping RHS or sequence item).
///
/// Rejects ALL YAML flow collections (`[...]` / `{...}`), anchors/aliases/tags
/// (`&`/`*`/`!`), directives (`%`), explicit keys (`?`), multiline quoted
/// scalars, quotes or brackets inside plain scalars, and unquoted `: ` mapping
/// indicators so every construct outside an indentation-scoped `|`/`>` block
/// scalar is strictly single-line.
fn validate_canonical_yaml_value(
    raw: &str,
) -> std::result::Result<CanonicalValueKind, &'static str> {
    let trimmed = raw.trim_start_matches(' ');
    if trimmed.is_empty() || trimmed.starts_with('#') {
        return Ok(CanonicalValueKind::Empty);
    }

    if let Some(rest) = trimmed.strip_prefix('"') {
        let mut chars = rest.char_indices();
        while let Some((idx, ch)) = chars.next() {
            if ch == '\\' {
                if chars.next().is_none() {
                    return Err("trailing backslash escape in double-quoted YAML scalar");
                }
            } else if ch == '"' {
                let after = &rest[idx + 1..];
                if !is_trailing_comment_or_empty(after) {
                    return Err("unexpected content after closing double quote in YAML scalar");
                }
                return Ok(CanonicalValueKind::Scalar);
            }
        }
        return Err(
            "unclosed or multiline double-quoted scalar is not permitted; use a single-line quote or YAML block scalar (`|`)",
        );
    }

    if let Some(rest) = trimmed.strip_prefix('\'') {
        let bytes = rest.as_bytes();
        let mut i = 0;
        while i < bytes.len() {
            if bytes[i] == b'\'' {
                if bytes.get(i + 1) == Some(&b'\'') {
                    i += 2;
                    continue;
                }
                let after = &rest[i + 1..];
                if !is_trailing_comment_or_empty(after) {
                    return Err("unexpected content after closing single quote in YAML scalar");
                }
                return Ok(CanonicalValueKind::Scalar);
            }
            i += 1;
        }
        return Err(
            "unclosed or multiline single-quoted scalar is not permitted; use a single-line quote or YAML block scalar (`|`)",
        );
    }

    let plain = strip_plain_inline_comment(trimmed).trim_end_matches(' ');
    if matches!(plain, "|" | "|-" | "|+" | ">" | ">-" | ">+") {
        return Ok(CanonicalValueKind::BlockScalar);
    }

    if let Some(first) = plain.chars().next() {
        if matches!(
            first,
            '[' | ']'
                | '{'
                | '}'
                | '&'
                | '*'
                | '!'
                | '|'
                | '>'
                | '?'
                | '%'
                | '@'
                | '`'
                | ','
                | '"'
                | '\''
        ) {
            return Err(
                "YAML flow collections, anchors/aliases/tags, and non-canonical scalar indicators are not permitted; use canonical block YAML",
            );
        }
        if plain == "-" || plain.starts_with("- ") || plain == ":" || plain.starts_with(": ") {
            return Err("unexpected YAML block indicator in plain scalar");
        }
    }

    if plain.contains('"') || plain.contains('\'') {
        return Err(
            "quotes inside unquoted YAML plain scalars are not permitted; quote the scalar or use a block scalar (`|`)",
        );
    }
    if plain.contains('[') || plain.contains(']') || plain.contains('{') || plain.contains('}') {
        return Err(
            "YAML flow brackets/braces inside plain scalars are not permitted; quote the scalar or use a block scalar (`|`)",
        );
    }
    if plain.contains(": ") || plain.ends_with(':') {
        return Err(
            "mapping colon indicator inside unquoted YAML plain scalar is not permitted; quote the scalar or use a block scalar (`|`)",
        );
    }

    Ok(CanonicalValueKind::Scalar)
}

fn validate_canonical_sequence_item(
    trimmed: &str,
    indent: usize,
) -> std::result::Result<(Option<usize>, Option<usize>), &'static str> {
    let after_dash_raw = trimmed.strip_prefix('-').unwrap_or("");
    let after_dash = after_dash_raw.trim_start_matches(' ');
    if after_dash.is_empty() || after_dash.starts_with('#') {
        return Ok((None, None));
    }
    if after_dash == "-" || after_dash.starts_with("- ") {
        return Err("nested inline YAML sequence items (`- - ...`) are not permitted");
    }
    if let Some((_, rest)) = split_canonical_mapping_entry(after_dash) {
        let kind = validate_canonical_yaml_value(rest)?;
        let key_col = indent + (trimmed.len() - after_dash.len());
        return match kind {
            CanonicalValueKind::Empty => Ok((None, None)),
            CanonicalValueKind::BlockScalar => Ok((Some(key_col), Some(key_col))),
            CanonicalValueKind::Scalar => Ok((None, Some(key_col))),
        };
    }
    let kind = validate_canonical_yaml_value(after_dash)?;
    match kind {
        CanonicalValueKind::Empty => Ok((None, None)),
        CanonicalValueKind::BlockScalar => Ok((Some(indent), Some(indent))),
        CanonicalValueKind::Scalar => Ok((None, Some(indent))),
    }
}

fn parse_yaml_scalar_value(raw: &str) -> Option<String> {
    let trimmed = raw.trim_start_matches(' ');
    if trimmed.is_empty() || trimmed.starts_with('#') {
        return None;
    }
    if let Some(rest) = trimmed.strip_prefix('"') {
        let end = rest.find('"')?;
        let inner = &rest[..end];
        let after = &rest[end + 1..];
        if inner.is_empty() || inner.contains('\\') || !is_trailing_comment_or_empty(after) {
            return None;
        }
        return Some(inner.to_owned());
    }
    if let Some(rest) = trimmed.strip_prefix('\'') {
        let end = rest.find('\'')?;
        let inner = &rest[..end];
        let after = &rest[end + 1..];
        if inner.is_empty() || !is_trailing_comment_or_empty(after) {
            return None;
        }
        return Some(inner.to_owned());
    }
    let plain = strip_plain_inline_comment(trimmed).trim_end_matches(' ');
    if plain.is_empty() || plain.contains('"') || plain.contains('\'') {
        return None;
    }
    Some(plain.to_owned())
}

/// Strictly parses a single-document canonical block-mapping YAML file used by
/// `.ast-grep/rules/*.yml` and `.ast-grep/tests/*.yml`.
///
/// Outside explicit indentation-scoped block scalars (`|`, `|-`, `|+`, `>`,
/// `>-`, `>+`), every non-blank, non-comment line must be either a canonical
/// block mapping entry (`<ascii-key>: <single-line-value>`) or a canonical
/// block sequence item (`- <single-line-value-or-entry>`). Control/non-LF
/// characters, multi-document markers (`---`/`...`), YAML directives (`%`),
/// flow collections (`[...]`/`{...}`), anchors/aliases/tags, quoted keys,
/// multiline quoted or plain scalars, and duplicate top-level keys are
/// rejected.
fn parse_canonical_single_yaml_doc(
    path: &str,
    yaml: &str,
) -> std::result::Result<BTreeMap<String, Vec<String>>, StageRunError> {
    if yaml
        .chars()
        .any(|c| (c.is_control() && c != '\n') || matches!(c, '\u{0085}' | '\u{2028}' | '\u{2029}'))
    {
        return Err(StageRunError::CommandFailed(format!(
            "YAML file `{path}` contains disallowed control or non-LF line-break characters."
        )));
    }
    let mut sections: BTreeMap<String, Vec<String>> = BTreeMap::new();
    let mut seen_first_content = false;
    let mut block_scalar: Option<BlockScalarState> = None;
    let mut max_next_indent: Option<usize> = None;
    let mut current_key: Option<String> = None;

    for line in yaml.lines() {
        let indent = line.bytes().take_while(|&b| b == b' ').count();
        if let Some(ref mut bs) = block_scalar {
            if line.trim_matches(' ').is_empty() {
                if bs.content_indent.is_none() {
                    bs.max_leading_blank_indent = bs.max_leading_blank_indent.max(indent);
                }
                if let Some(ref key) = current_key {
                    sections.get_mut(key).unwrap().push(line.to_owned());
                }
                continue;
            }
            if indent > bs.parent_indent {
                match bs.content_indent {
                    None => {
                        if indent < bs.max_leading_blank_indent {
                            return Err(StageRunError::CommandFailed(format!(
                                "Inconsistent leading blank indentation in YAML block scalar in `{path}`."
                            )));
                        }
                        bs.content_indent = Some(indent);
                    }
                    Some(ci) if indent < ci => {
                        return Err(StageRunError::CommandFailed(format!(
                            "Inconsistent indentation inside YAML block scalar in `{path}`."
                        )));
                    }
                    Some(_) => {}
                }
                if let Some(ref key) = current_key {
                    sections.get_mut(key).unwrap().push(line.to_owned());
                }
                continue;
            }
            block_scalar = None;
        }

        if indent == 0 {
            let trimmed = line.trim_matches(' ');
            if trimmed.is_empty() || trimmed.starts_with('#') {
                continue;
            }
            if line.starts_with('%') {
                return Err(StageRunError::CommandFailed(format!(
                    "YAML directives are not permitted in `{path}`."
                )));
            }
            if is_yaml_doc_marker(line, "...") {
                return Err(StageRunError::CommandFailed(format!(
                    "Multi-document YAML markers (`...`) are not permitted in `{path}`; \
                     use one single-document mapping per file."
                )));
            }
            if is_yaml_doc_marker(line, "---") {
                if !seen_first_content && trimmed == "---" {
                    seen_first_content = true;
                    continue;
                }
                return Err(StageRunError::CommandFailed(format!(
                    "Multi-document YAML separators (`---`) are not permitted in `{path}`; \
                     place one rule or test fixture per file."
                )));
            }
            seen_first_content = true;

            if line == "-" || line.starts_with("- ") {
                let Some(ref key) = current_key else {
                    return Err(StageRunError::CommandFailed(format!(
                        "YAML file `{path}` must be a top-level mapping, not a sequence."
                    )));
                };
                let (bs_parent, next_max) =
                    validate_canonical_sequence_item(line, 0).map_err(|msg| {
                        StageRunError::CommandFailed(format!(
                            "Invalid YAML under `{key}:` in `{path}`: {msg}"
                        ))
                    })?;
                if let Some(parent_indent) = bs_parent {
                    block_scalar = Some(BlockScalarState {
                        parent_indent,
                        content_indent: None,
                        max_leading_blank_indent: 0,
                    });
                }
                max_next_indent = next_max;
                sections.get_mut(key).unwrap().push(line.to_owned());
                continue;
            }

            let Some((key_raw, rest)) = split_canonical_mapping_entry(line) else {
                return Err(StageRunError::CommandFailed(format!(
                    "Invalid or non-canonical top-level YAML line in `{path}`; \
                     expected canonical block mapping `key: value`."
                )));
            };
            if sections.contains_key(key_raw) {
                return Err(StageRunError::CommandFailed(format!(
                    "Duplicate top-level YAML key `{key_raw}` in `{path}`."
                )));
            }
            let kind = validate_canonical_yaml_value(rest).map_err(|msg| {
                StageRunError::CommandFailed(format!(
                    "Invalid YAML value for `{key_raw}:` in `{path}`: {msg}"
                ))
            })?;
            match kind {
                CanonicalValueKind::Empty => {
                    max_next_indent = None;
                }
                CanonicalValueKind::BlockScalar => {
                    block_scalar = Some(BlockScalarState {
                        parent_indent: 0,
                        content_indent: None,
                        max_leading_blank_indent: 0,
                    });
                    max_next_indent = Some(0);
                }
                CanonicalValueKind::Scalar => {
                    max_next_indent = Some(0);
                }
            }
            sections.insert(key_raw.to_owned(), vec![rest.to_owned()]);
            current_key = Some(key_raw.to_owned());
        } else {
            let trimmed = &line[indent..];
            if trimmed.is_empty() || trimmed.starts_with('#') {
                continue;
            }
            let Some(ref key) = current_key else {
                return Err(StageRunError::CommandFailed(format!(
                    "Unexpected indented YAML line before any top-level key in `{path}`."
                )));
            };
            if let Some(max_i) = max_next_indent {
                if indent > max_i {
                    return Err(StageRunError::CommandFailed(format!(
                        "Unexpected indented YAML line under `{key}:` in `{path}` after a \
                         single-line scalar."
                    )));
                }
            }
            if trimmed == "-" || trimmed.starts_with("- ") {
                let (bs_parent, next_max) = validate_canonical_sequence_item(trimmed, indent)
                    .map_err(|msg| {
                        StageRunError::CommandFailed(format!(
                            "Invalid YAML under `{key}:` in `{path}`: {msg}"
                        ))
                    })?;
                if let Some(parent_indent) = bs_parent {
                    block_scalar = Some(BlockScalarState {
                        parent_indent,
                        content_indent: None,
                        max_leading_blank_indent: 0,
                    });
                }
                max_next_indent = next_max;
            } else if let Some((_, rest)) = split_canonical_mapping_entry(trimmed) {
                let kind = validate_canonical_yaml_value(rest).map_err(|msg| {
                    StageRunError::CommandFailed(format!(
                        "Invalid YAML under `{key}:` in `{path}`: {msg}"
                    ))
                })?;
                match kind {
                    CanonicalValueKind::Empty => {
                        max_next_indent = None;
                    }
                    CanonicalValueKind::BlockScalar => {
                        block_scalar = Some(BlockScalarState {
                            parent_indent: indent,
                            content_indent: None,
                            max_leading_blank_indent: 0,
                        });
                        max_next_indent = Some(indent);
                    }
                    CanonicalValueKind::Scalar => {
                        max_next_indent = Some(indent);
                    }
                }
            } else {
                return Err(StageRunError::CommandFailed(format!(
                    "Invalid YAML under `{key}:` in `{path}`: expected a canonical block mapping \
                     entry (`key: value`) or sequence item (`- ...`)."
                )));
            }
            sections.get_mut(key).unwrap().push(line.to_owned());
        }
    }

    if sections.is_empty() {
        return Err(StageRunError::CommandFailed(format!(
            "YAML file `{path}` is empty."
        )));
    }
    Ok(sections)
}

fn parse_ast_grep_rule_id(path: &str, yaml: &str) -> std::result::Result<String, StageRunError> {
    let sections = parse_canonical_single_yaml_doc(path, yaml)?;
    let Some(id_lines) = sections.get("id") else {
        return Err(StageRunError::CommandFailed(format!(
            "ast-grep rule file `{path}` must declare a top-level `id:`."
        )));
    };
    if id_lines.len() != 1 {
        return Err(StageRunError::CommandFailed(format!(
            "ast-grep rule file `{path}` must declare a single-line scalar `id:`."
        )));
    }
    let Some(id) = parse_yaml_scalar_value(&id_lines[0]) else {
        return Err(StageRunError::CommandFailed(format!(
            "ast-grep rule file `{path}` declares an empty `id:`."
        )));
    };
    if !is_valid_ast_grep_rule_id(&id) {
        return Err(StageRunError::CommandFailed(format!(
            "ast-grep rule file `{path}` declares an invalid rule id `{id}`."
        )));
    }
    let Some(sev_lines) = sections.get("severity") else {
        return Err(StageRunError::CommandFailed(format!(
            "ast-grep rule `{id}` in `{path}` must explicitly declare a single-line plain \
             `severity:` (`error`, `warning`, `info`, or `hint`)."
        )));
    };
    if sev_lines.len() != 1 {
        return Err(StageRunError::CommandFailed(format!(
            "ast-grep rule `{id}` in `{path}` must declare a single-line plain `severity:` \
             (`error`, `warning`, `info`, or `hint`)."
        )));
    }
    let sev_plain = strip_plain_inline_comment(&sev_lines[0]).trim_matches(' ');
    if !matches!(sev_plain, "error" | "warning" | "info" | "hint") {
        return Err(StageRunError::CommandFailed(format!(
            "ast-grep rule `{id}` in `{path}` declares unsupported `severity: {sev_plain}`; \
             expected one of `error`, `warning`, `info`, or `hint`."
        )));
    }
    Ok(id)
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct AstGrepTestDoc {
    id: String,
    has_valid: bool,
    has_invalid: bool,
}

fn yaml_section_has_sequence_items(lines: &[String]) -> bool {
    let Some(first) = lines.first() else {
        return false;
    };
    // `valid:` / `invalid:` must be a block sequence (nothing after `:` except optional comment).
    if !strip_plain_inline_comment(first)
        .trim_matches(' ')
        .is_empty()
    {
        return false;
    }
    // The very first child line of the section must be a sequence item (`-` or `- ...`),
    // preventing block scalars (`valid: |`) or nested mappings from masquerading as sequences.
    let Some(first_child) = lines.get(1) else {
        return false;
    };
    let trimmed = first_child.trim_start_matches(' ');
    trimmed == "-" || trimmed.starts_with("- ")
}

fn parse_ast_grep_test_doc(
    path: &str,
    yaml: &str,
) -> std::result::Result<AstGrepTestDoc, StageRunError> {
    let sections = parse_canonical_single_yaml_doc(path, yaml)?;
    let Some(id_lines) = sections.get("id") else {
        return Err(StageRunError::CommandFailed(format!(
            "ast-grep test file `{path}` must declare a top-level `id:`."
        )));
    };
    if id_lines.len() != 1 {
        return Err(StageRunError::CommandFailed(format!(
            "ast-grep test file `{path}` must declare a single-line scalar `id:`."
        )));
    }
    let Some(id) = parse_yaml_scalar_value(&id_lines[0]) else {
        return Err(StageRunError::CommandFailed(format!(
            "ast-grep test file `{path}` declares an empty `id:`."
        )));
    };
    if !is_valid_ast_grep_rule_id(&id) {
        return Err(StageRunError::CommandFailed(format!(
            "ast-grep test file `{path}` references an invalid rule id `{id}`."
        )));
    }
    let has_valid = sections
        .get("valid")
        .is_some_and(|lines| yaml_section_has_sequence_items(lines));
    let has_invalid = sections
        .get("invalid")
        .is_some_and(|lines| yaml_section_has_sequence_items(lines));
    Ok(AstGrepTestDoc {
        id,
        has_valid,
        has_invalid,
    })
}

fn validate_clippy_disallowed_entry(
    key: &str,
    entry: &toml::Value,
) -> std::result::Result<String, StageRunError> {
    match entry {
        toml::Value::String(s) => {
            let trimmed = s.trim();
            if trimmed.is_empty() || trimmed.len() > 256 || trimmed.contains('\n') {
                return Err(StageRunError::CommandFailed(format!(
                    "`clippy.toml` entry under `{key}` must be a non-empty single-line path string."
                )));
            }
            Ok(trimmed.to_owned())
        }
        toml::Value::Table(tbl) => {
            for k in tbl.keys() {
                if !CLIPPY_DISALLOWED_ENTRY_KEYS.contains(&k.as_str()) {
                    return Err(StageRunError::CommandFailed(format!(
                        "`clippy.toml` entry under `{key}` contains unsupported key `{k}`."
                    )));
                }
            }
            let Some(path) = tbl.get("path").and_then(toml::Value::as_str) else {
                return Err(StageRunError::CommandFailed(format!(
                    "`clippy.toml` table entry under `{key}` must declare a string `path`."
                )));
            };
            let trimmed = path.trim();
            if trimmed.is_empty() || trimmed.len() > 256 || trimmed.contains('\n') {
                return Err(StageRunError::CommandFailed(format!(
                    "`clippy.toml` table entry under `{key}` has an invalid `path`."
                )));
            }
            for str_key in ["reason", "replacement"] {
                if let Some(val) = tbl.get(str_key) {
                    if val.as_str().is_none() {
                        return Err(StageRunError::CommandFailed(format!(
                            "`clippy.toml` entry under `{key}` must use a string for `{str_key}`."
                        )));
                    }
                }
            }
            if let Some(val) = tbl.get("allow-invalid") {
                if val.as_bool().is_none() {
                    return Err(StageRunError::CommandFailed(format!(
                        "`clippy.toml` entry under `{key}` must use a boolean for `allow-invalid`."
                    )));
                }
            }
            Ok(trimmed.to_owned())
        }
        _ => Err(StageRunError::CommandFailed(format!(
            "`clippy.toml` entries under `{key}` must be strings or inline tables."
        ))),
    }
}

fn validate_clippy_toml_additive(
    base_raw: Option<&str>,
    head_raw: &str,
) -> std::result::Result<Vec<String>, StageRunError> {
    let base_table: toml::Table = match base_raw {
        Some(raw) => toml::from_str(raw).map_err(|e| {
            StageRunError::Internal(anyhow!("Failed to parse base clippy.toml: {e}"))
        })?,
        None => toml::Table::new(),
    };
    let head_table: toml::Table = toml::from_str(head_raw).map_err(|e| {
        StageRunError::CommandFailed(format!("Candidate `clippy.toml` is not valid TOML: {e}"))
    })?;

    let all_keys: BTreeSet<&str> = base_table
        .keys()
        .chain(head_table.keys())
        .map(String::as_str)
        .collect();
    for key in &all_keys {
        if !CLIPPY_DISALLOWED_KEYS.contains(key) && base_table.get(*key) != head_table.get(*key) {
            return Err(StageRunError::CommandFailed(format!(
                "Lint graduation may only add entries under `disallowed-methods`, \
                 `disallowed-types`, or `disallowed-macros` in `clippy.toml` (found change to `{key}`)."
            )));
        }
    }

    let mut added = Vec::new();
    for &key in CLIPPY_DISALLOWED_KEYS {
        let base_items: &[toml::Value] = match base_table.get(key) {
            None => &[],
            Some(toml::Value::Array(arr)) => arr.as_slice(),
            Some(_) => {
                return Err(StageRunError::Internal(anyhow!(
                    "Base clippy.toml key `{key}` is not an array"
                )));
            }
        };
        let head_items: &[toml::Value] = match head_table.get(key) {
            None => &[],
            Some(toml::Value::Array(arr)) => arr.as_slice(),
            Some(_) => {
                return Err(StageRunError::CommandFailed(format!(
                    "Candidate `clippy.toml` key `{key}` must be an array."
                )));
            }
        };
        if base_items == head_items {
            continue;
        }
        // Validate all candidate entries first.
        let mut head_paths = Vec::with_capacity(head_items.len());
        for item in head_items {
            head_paths.push(validate_clippy_disallowed_entry(key, item)?);
        }
        let mut base_paths = BTreeSet::new();
        for base_item in base_items {
            if let Ok(path) = validate_clippy_disallowed_entry(key, base_item) {
                base_paths.insert(path);
            }
        }
        // Verify additive-only preservation: every base entry must remain intact.
        let mut remaining_head: Vec<(usize, &toml::Value)> =
            head_items.iter().enumerate().collect();
        for base_item in base_items {
            let Some(pos) = remaining_head.iter().position(|(_, h)| *h == base_item) else {
                return Err(StageRunError::CommandFailed(format!(
                    "Lint graduation may only add entries to `{key}` in `clippy.toml`; \
                     existing entries must not be removed or weakened."
                )));
            };
            remaining_head.remove(pos);
        }
        let mut seen_new_paths = BTreeSet::new();
        for (idx, _) in remaining_head {
            let new_path = &head_paths[idx];
            if base_paths.contains(new_path) || !seen_new_paths.insert(new_path.clone()) {
                return Err(StageRunError::CommandFailed(format!(
                    "Lint graduation added duplicate `{key}` entry `{new_path}` in `clippy.toml`."
                )));
            }
            added.push(format!("{key}:{new_path}"));
        }
    }
    added.sort();
    added.dedup();
    if added.is_empty() {
        return Err(StageRunError::CommandFailed(
            "Candidate modified `clippy.toml` without adding any new disallowed-methods, \
             disallowed-types, or disallowed-macros entry."
                .to_owned(),
        ));
    }
    Ok(added)
}

fn read_git_blob_utf8(
    repo: &Path,
    rev: &str,
    path: &str,
    max_bytes: usize,
) -> std::result::Result<String, StageRunError> {
    let spec = format!("{rev}:{path}");
    let size_out = Command::new("git")
        .args(["-c", "core.hooksPath=/dev/null", "-C"])
        .arg(repo)
        .args(["cat-file", "-s", &spec])
        .output()
        .map_err(|e| StageRunError::Internal(anyhow!("git cat-file -s failed: {e}")))?;
    if !size_out.status.success() {
        return Err(StageRunError::CommandFailed(format!(
            "Failed to read `{path}` at revision `{rev}`."
        )));
    }
    let blob_size: usize = String::from_utf8_lossy(&size_out.stdout)
        .trim()
        .parse()
        .map_err(|e| StageRunError::Internal(anyhow!("parse git cat-file -s size: {e}")))?;
    if blob_size > max_bytes {
        return Err(StageRunError::CommandFailed(format!(
            "File `{path}` exceeds maximum size ({max_bytes} bytes) for lint graduation."
        )));
    }

    let mut child = Command::new("git")
        .args(["-c", "core.hooksPath=/dev/null", "-C"])
        .arg(repo)
        .args(["show", &spec])
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .map_err(|e| StageRunError::Internal(anyhow!("git show spawn failed: {e}")))?;
    let stdout = child
        .stdout
        .take()
        .ok_or_else(|| StageRunError::Internal(anyhow!("git show missing stdout pipe")))?;
    let bytes = match read_bounded(stdout, max_bytes) {
        Ok(b) => b,
        Err(_) => {
            let _ = child.kill();
            let _ = child.wait();
            return Err(StageRunError::CommandFailed(format!(
                "File `{path}` exceeds maximum size ({max_bytes} bytes) for lint graduation."
            )));
        }
    };
    let status = child
        .wait()
        .map_err(|e| StageRunError::Internal(anyhow!("git show wait failed: {e}")))?;
    if !status.success() {
        return Err(StageRunError::CommandFailed(format!(
            "Failed to read `{path}` at revision `{rev}`."
        )));
    }
    String::from_utf8(bytes)
        .map_err(|_| StageRunError::CommandFailed(format!("File `{path}` is not valid UTF-8.")))
}

fn git_blob_exists(repo: &Path, rev: &str, path: &str) -> std::result::Result<bool, StageRunError> {
    let status = Command::new("git")
        .args(["-c", "core.hooksPath=/dev/null", "-C"])
        .arg(repo)
        .args(["cat-file", "-e", &format!("{rev}:{path}")])
        .status()
        .map_err(|e| StageRunError::Internal(anyhow!("git cat-file failed: {e}")))?;
    Ok(status.success())
}

fn list_safe_ast_grep_files_at(
    repo: &Path,
    rev: &str,
    subdir: &str,
) -> std::result::Result<Vec<String>, StageRunError> {
    let out = Command::new("git")
        .args(["-c", "core.hooksPath=/dev/null", "-C"])
        .arg(repo)
        .args(["ls-tree", "-r", "-z", rev, "--", subdir])
        .output()
        .map_err(|e| StageRunError::Internal(anyhow!("git ls-tree failed: {e}")))?;
    if !out.status.success() {
        return Err(StageRunError::CommandFailed(format!(
            "Failed to inspect `{subdir}` at candidate commit."
        )));
    }
    let mut paths = Vec::new();
    for raw_entry in out.stdout.split(|&b| b == 0) {
        if raw_entry.is_empty() {
            continue;
        }
        let Some(tab_pos) = raw_entry.iter().position(|&b| b == b'\t') else {
            continue;
        };
        let meta = std::str::from_utf8(&raw_entry[..tab_pos]).unwrap_or("");
        let mode = meta.split(' ').next().unwrap_or("");
        let Ok(path) = std::str::from_utf8(&raw_entry[tab_pos + 1..]) else {
            return Err(StageRunError::CommandFailed(format!(
                "Non-UTF-8 path found under `{subdir}`."
            )));
        };
        if mode != "100644" {
            return Err(StageRunError::CommandFailed(format!(
                "Refusing non-regular file mode `{mode}` under `{subdir}`: {path}"
            )));
        }
        if !is_lint_graduation_allowed_path(path) {
            return Err(StageRunError::CommandFailed(format!(
                "Disallowed file found under `{subdir}`: `{path}`"
            )));
        }
        paths.push(path.to_owned());
    }
    paths.sort();
    Ok(paths)
}

fn bounded_command_output(out: &std::process::Output) -> String {
    let mut combined = String::new();
    let stdout = String::from_utf8_lossy(&out.stdout);
    let stderr = String::from_utf8_lossy(&out.stderr);
    if !stdout.trim().is_empty() {
        combined.push_str(stdout.trim());
    }
    if !stderr.trim().is_empty() {
        if !combined.is_empty() {
            combined.push('\n');
        }
        combined.push_str(stderr.trim());
    }
    if combined.chars().count() > MAX_AST_GREP_DIAG_CHARS {
        let mut truncated: String = combined.chars().take(MAX_AST_GREP_DIAG_CHARS).collect();
        truncated.push_str("\n...(truncated)");
        truncated
    } else {
        combined
    }
}

/// Validates a `lint-graduation` candidate commit strictly and safely:
/// 1. Enforces the declarative allowlist (`.ast-grep/rules/*.yml`, `.ast-grep/tests/*.yml`,
///    and root `clippy.toml`) as additive, non-executable regular files.
/// 2. Validates additive-only `disallowed-methods` / `disallowed-types` / `disallowed-macros`
///    entries when `clippy.toml` changed.
/// 3. For added/updated `ast-grep` rules, requires paired `.ast-grep/tests/*.yml` cases with
///    both `valid:` and `invalid:` fixtures, executes `ast-grep test` under a verifier-owned
///    temporary `sgconfig.yml` (never candidate `sgconfig.yml`), and executes `ast-grep scan
///    --error` against an exported copy of the frozen `base` commit tree.
pub fn validate_lint_graduation_in_repo(
    repo: &Path,
    base: &str,
    head: &str,
    environment: &BTreeMap<String, String>,
    scratch_parent: &Path,
) -> std::result::Result<LintProofOutcome, StageRunError> {
    let diff_out = Command::new("git")
        .args(["-c", "core.hooksPath=/dev/null", "-C"])
        .arg(repo)
        .args(["diff", "--raw", "--no-renames", "-z", base, head])
        .output()
        .map_err(|e| StageRunError::Internal(anyhow!("git diff failed: {e}")))?;
    if !diff_out.status.success() {
        return Err(StageRunError::Internal(anyhow!(
            "git diff --raw --no-renames -z failed"
        )));
    }
    let diff_raw = String::from_utf8(diff_out.stdout).map_err(|_| {
        StageRunError::CommandFailed("Candidate diff contains non-UTF-8 file paths.".to_owned())
    })?;
    let diff_entries = parse_git_diff_raw_z(&diff_raw)
        .map_err(|e| StageRunError::Internal(anyhow!("parse git diff raw: {e}")))?;
    if diff_entries.is_empty() {
        return Err(StageRunError::CommandFailed(
            "Lint graduation candidate produced no file changes.".to_owned(),
        ));
    }

    let mut changed_rule_files = Vec::new();
    let mut changed_test_files = Vec::new();
    let mut clippy_changed = false;

    for entry in &diff_entries {
        if !is_lint_graduation_allowed_path(&entry.path) {
            return Err(StageRunError::CommandFailed(format!(
                "Disallowed path modified by lint-graduation candidate: `{}`",
                entry.path
            )));
        }
        if entry.status == GitDiffStatus::Deleted {
            return Err(StageRunError::CommandFailed(format!(
                "Lint graduation must be additive and may not delete `{}`.",
                entry.path
            )));
        }
        if !entry.new_mode.is_absent_or_non_executable_regular() {
            return Err(StageRunError::CommandFailed(format!(
                "Disallowed Git file mode `{}` for `{}`.",
                entry.new_mode, entry.path
            )));
        }
        if entry.path == "clippy.toml" {
            clippy_changed = true;
        } else if entry.path.starts_with(".ast-grep/rules/") {
            changed_rule_files.push(entry.path.clone());
        } else if entry.path.starts_with(".ast-grep/tests/") {
            changed_test_files.push(entry.path.clone());
        }
    }
    changed_rule_files.sort();
    changed_test_files.sort();

    if changed_rule_files.is_empty() && !clippy_changed {
        return Err(StageRunError::CommandFailed(
            "Lint graduation must add or update at least one `.ast-grep/rules/*.yml` rule or \
             add disallowed entries in `clippy.toml`."
                .to_owned(),
        ));
    }
    if changed_rule_files.is_empty() && !changed_test_files.is_empty() {
        return Err(StageRunError::CommandFailed(
            "Lint graduation modified `.ast-grep/tests/*.yml` without adding or updating a \
             corresponding rule under `.ast-grep/rules/*.yml`."
                .to_owned(),
        ));
    }

    let clippy_disallowed_added = if clippy_changed {
        let base_clippy = if git_blob_exists(repo, base, "clippy.toml")? {
            Some(read_git_blob_utf8(
                repo,
                base,
                "clippy.toml",
                MAX_CLIPPY_TOML_BYTES,
            )?)
        } else {
            if git_blob_exists(repo, base, ".clippy.toml")? {
                return Err(StageRunError::CommandFailed(
                    "Base repository already tracks `.clippy.toml`; refusing to create conflicting `clippy.toml`."
                        .to_owned(),
                ));
            }
            None
        };
        let head_clippy = read_git_blob_utf8(repo, head, "clippy.toml", MAX_CLIPPY_TOML_BYTES)?;
        validate_clippy_toml_additive(base_clippy.as_deref(), &head_clippy)?
    } else {
        Vec::new()
    };

    if changed_rule_files.is_empty() {
        return Ok(LintProofOutcome {
            rule_ids: Vec::new(),
            rule_files: Vec::new(),
            test_files: Vec::new(),
            clippy_disallowed_added,
            ast_grep_tests_passed: false,
            base_scan_clean: false,
        });
    }

    // Inspect all rule and test files at `head` under `.ast-grep/{rules,tests}` and
    // enforce rule ID uniqueness across ALL rule files (not only changed ones).
    let all_rule_files = list_safe_ast_grep_files_at(repo, head, ".ast-grep/rules")?;
    let all_test_files = list_safe_ast_grep_files_at(repo, head, ".ast-grep/tests")?;
    let changed_rule_set: BTreeSet<&str> = changed_rule_files.iter().map(String::as_str).collect();
    let mut rule_ids = Vec::new();
    let mut seen_rule_ids = BTreeSet::new();
    let mut changed_rule_blobs: BTreeMap<String, String> = BTreeMap::new();
    let mut all_rule_blobs: BTreeMap<String, String> = BTreeMap::new();
    for rule_path in &all_rule_files {
        let yaml = read_git_blob_utf8(repo, head, rule_path, MAX_LINT_YAML_BYTES)?;
        let id = parse_ast_grep_rule_id(rule_path, &yaml)?;
        if !seen_rule_ids.insert(id.clone()) {
            return Err(StageRunError::CommandFailed(format!(
                "Duplicate ast-grep rule id `{id}` across `.ast-grep/rules/*.yml`."
            )));
        }
        if changed_rule_set.contains(rule_path.as_str()) {
            rule_ids.push(id);
            changed_rule_blobs.insert(rule_path.clone(), yaml.clone());
        }
        all_rule_blobs.insert(rule_path.clone(), yaml);
    }
    rule_ids.sort();

    if all_test_files.is_empty() {
        return Err(StageRunError::CommandFailed(
            "Lint graduation requires `.ast-grep/tests/*.yml` fixtures with both `valid:` and \
             `invalid:` cases for every proposed rule."
                .to_owned(),
        ));
    }

    let mut test_coverage: BTreeMap<String, (bool, bool, Vec<String>)> = BTreeMap::new();
    let mut all_test_blobs: BTreeMap<String, String> = BTreeMap::new();
    for test_path in &all_test_files {
        let yaml = read_git_blob_utf8(repo, head, test_path, MAX_LINT_YAML_BYTES)?;
        let doc = parse_ast_grep_test_doc(test_path, &yaml)?;
        let entry = test_coverage
            .entry(doc.id)
            .or_insert_with(|| (false, false, Vec::new()));
        entry.0 |= doc.has_valid;
        entry.1 |= doc.has_invalid;
        if !entry.2.contains(test_path) {
            entry.2.push(test_path.clone());
        }
        all_test_blobs.insert(test_path.clone(), yaml);
    }

    let mut covered_test_files = BTreeSet::new();
    for rule_id in &rule_ids {
        let Some((has_valid, has_invalid, files)) = test_coverage.get(rule_id) else {
            return Err(StageRunError::CommandFailed(format!(
                "Proposed ast-grep rule `{rule_id}` is missing a test fixture under `.ast-grep/tests/`."
            )));
        };
        if !*has_valid || !*has_invalid {
            return Err(StageRunError::CommandFailed(format!(
                "Test fixture for ast-grep rule `{rule_id}` must declare both non-empty `valid:` \
                 (negative) and `invalid:` (positive) cases."
            )));
        }
        for f in files {
            covered_test_files.insert(f.clone());
        }
    }
    let test_files: Vec<String> = covered_test_files.into_iter().collect();

    // Execute `ast-grep test` and `ast-grep scan` using verifier-synthesized sgconfig.yml files
    // inside a private scratch directory (NEVER reading candidate-authored sgconfig.yml).
    let ast_grep_bin = std::env::var("ORDER_UP_AST_GREP_BIN")
        .ok()
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "ast-grep".to_owned());

    let scratch = TempBuilder::new()
        .prefix("lint-proof-")
        .tempdir_in(scratch_parent)
        .map_err(|e| StageRunError::Internal(anyhow!("create lint-proof tempdir: {e}")))?;

    // 1) Materialize all verified rules & tests from `head` and run `ast-grep test`.
    let test_env = scratch.path().join("test-env");
    let test_rules_dir = test_env.join("rules");
    let test_cases_dir = test_env.join("tests");
    std::fs::create_dir_all(&test_rules_dir)
        .and_then(|()| std::fs::create_dir_all(&test_cases_dir))
        .map_err(|e| StageRunError::Internal(anyhow!("create ast-grep test dirs: {e}")))?;

    for (rule_path, content) in &all_rule_blobs {
        let name = rule_path
            .strip_prefix(".ast-grep/rules/")
            .ok_or_else(|| StageRunError::Internal(anyhow!("unexpected rule path: {rule_path}")))?;
        std::fs::write(test_rules_dir.join(name), content)
            .map_err(|e| StageRunError::Internal(anyhow!("write rule file {name}: {e}")))?;
    }
    for (test_path, content) in &all_test_blobs {
        let name = test_path
            .strip_prefix(".ast-grep/tests/")
            .ok_or_else(|| StageRunError::Internal(anyhow!("unexpected test path: {test_path}")))?;
        std::fs::write(test_cases_dir.join(name), content)
            .map_err(|e| StageRunError::Internal(anyhow!("write test file {name}: {e}")))?;
    }
    let test_sgconfig = test_env.join("sgconfig.yml");
    std::fs::write(
        &test_sgconfig,
        "ruleDirs:\n  - rules\ntestConfigs:\n  - testDir: tests\n",
    )
    .map_err(|e| StageRunError::Internal(anyhow!("write test sgconfig.yml: {e}")))?;

    let mut test_cmd = Command::new(&ast_grep_bin);
    test_cmd
        .args(["test", "-c"])
        .arg(&test_sgconfig)
        .arg("--skip-snapshot-tests")
        .current_dir(&test_env)
        .env_clear();
    for (k, v) in environment {
        test_cmd.env(k, v);
    }
    if !environment.contains_key("PATH") {
        if let Ok(path) = std::env::var("PATH") {
            test_cmd.env("PATH", path);
        }
    }
    let test_out = test_cmd.output().map_err(|e| {
        StageRunError::Internal(anyhow!("Failed to execute `{ast_grep_bin} test`: {e}"))
    })?;
    if !test_out.status.success() {
        return Err(StageRunError::CommandFailed(format!(
            "ast-grep rule test suite failed:\n{}",
            bounded_command_output(&test_out)
        )));
    }

    // 2) Export the frozen `base` tree and scan it rule-by-rule with `--rule` from
    //    `base_tree_dir` so rule-level `files:`/`ignores:` globs resolve relative to
    //    the repository root while ignoring any repo-local `sgconfig.yml`.
    let base_scan = scratch.path().join("base-scan");
    let scan_rules_dir = base_scan.join("rules");
    let base_tree_dir = base_scan.join("tree");
    std::fs::create_dir_all(&scan_rules_dir)
        .and_then(|()| std::fs::create_dir_all(&base_tree_dir))
        .map_err(|e| StageRunError::Internal(anyhow!("create ast-grep base scan dirs: {e}")))?;
    let mut materialized_scan_rules = Vec::with_capacity(changed_rule_blobs.len());
    for (rule_path, content) in &changed_rule_blobs {
        let name = rule_path
            .strip_prefix(".ast-grep/rules/")
            .ok_or_else(|| StageRunError::Internal(anyhow!("unexpected rule path: {rule_path}")))?;
        let dest = scan_rules_dir.join(name);
        std::fs::write(&dest, content)
            .map_err(|e| StageRunError::Internal(anyhow!("write scan rule {name}: {e}")))?;
        materialized_scan_rules.push((rule_path.clone(), dest));
    }

    let temp_index = base_scan.join("base.index");
    let read_tree = Command::new("git")
        .args(["-c", "core.hooksPath=/dev/null", "-C"])
        .arg(repo)
        .args(["read-tree", base])
        .env("GIT_INDEX_FILE", &temp_index)
        .output()
        .map_err(|e| StageRunError::Internal(anyhow!("git read-tree base failed: {e}")))?;
    if !read_tree.status.success() {
        return Err(StageRunError::Internal(anyhow!(
            "git read-tree {base} failed: {}",
            bounded_command_output(&read_tree)
        )));
    }
    let mut prefix = base_tree_dir.as_os_str().to_os_string();
    prefix.push("/");
    let checkout_index = Command::new("git")
        .args(["-c", "core.hooksPath=/dev/null", "-C"])
        .arg(repo)
        .args(["checkout-index", "-a", "-f"])
        .arg({
            let mut arg = std::ffi::OsString::from("--prefix=");
            arg.push(&prefix);
            arg
        })
        .env("GIT_INDEX_FILE", &temp_index)
        .output()
        .map_err(|e| StageRunError::Internal(anyhow!("git checkout-index base failed: {e}")))?;
    if !checkout_index.status.success() {
        return Err(StageRunError::Internal(anyhow!(
            "git checkout-index {base} failed: {}",
            bounded_command_output(&checkout_index)
        )));
    }

    for (rule_path, scan_rule_file) in &materialized_scan_rules {
        let mut scan_cmd = Command::new(&ast_grep_bin);
        scan_cmd
            .args(["scan", "--rule"])
            .arg(scan_rule_file)
            .args(["--error", "."])
            .current_dir(&base_tree_dir)
            .env_clear();
        for (k, v) in environment {
            scan_cmd.env(k, v);
        }
        if !environment.contains_key("PATH") {
            if let Ok(path) = std::env::var("PATH") {
                scan_cmd.env("PATH", path);
            }
        }
        let scan_out = scan_cmd.output().map_err(|e| {
            StageRunError::Internal(anyhow!("Failed to execute `{ast_grep_bin} scan`: {e}"))
        })?;
        if !scan_out.status.success() {
            return Err(StageRunError::CommandFailed(format!(
                "Proposed ast-grep rule `{rule_path}` reported existing violations against frozen base `{}`:\n{}",
                &base[..base.len().min(12)],
                bounded_command_output(&scan_out)
            )));
        }
    }

    Ok(LintProofOutcome {
        rule_ids,
        rule_files: changed_rule_files,
        test_files,
        clippy_disallowed_added,
        ast_grep_tests_passed: true,
        base_scan_clean: true,
    })
}

fn locked_shell(repo: &Path, lock: &Path) -> Result<PathBuf> {
    let repo_canon = std::fs::canonicalize(repo)?;
    let mut cursor = lock.parent();
    while let Some(dir) = cursor {
        if !dir.starts_with(&repo_canon) {
            break;
        }
        let fnix = dir.join("flake.nix");
        let flock = dir.join("flake.lock");
        if fnix.is_file() && flock.is_file() {
            ensure!(
                std::fs::canonicalize(&fnix)? == fnix && std::fs::canonicalize(&flock)? == flock,
                "The selected workspace needs a locked Nix development shell."
            );
            return Ok(dir.strip_prefix(&repo_canon)?.to_path_buf());
        }
        cursor = dir.parent();
    }
    bail!("The selected workspace needs a locked Nix development shell.")
}

fn dev_command(repo: &Path, lock: &Path, shell: &Path, argv: &[String]) -> Result<Value> {
    let repo_canon = std::fs::canonicalize(repo)?;
    let cwd_rel = lock
        .parent()
        .unwrap_or(&repo_canon)
        .strip_prefix(&repo_canon)?;
    let cwd_str = if cwd_rel.as_os_str().is_empty() {
        ".".to_owned()
    } else {
        cwd_rel.to_string_lossy().into_owned()
    };
    let mut cmd = vec![
        "nix".to_owned(),
        "develop".to_owned(),
        "--no-update-lock-file".to_owned(),
        "--no-write-lock-file".to_owned(),
        "--builders".to_owned(),
        String::new(),
        "--max-jobs".to_owned(),
        "1".to_owned(),
        shell.to_string_lossy().into_owned(),
        "--command".to_owned(),
    ];
    cmd.extend(argv.iter().cloned());
    Ok(serde_json::json!({
        "name": "Rust maintenance node",
        "cwd": cwd_str,
        "argv": cmd,
    }))
}

pub async fn execute_cargo_task(
    request: &Value,
    inputs: &Path,
    scratch: &Path,
    data_dir: &Path,
) -> Result<Value> {
    let task = request
        .get("task")
        .ok_or_else(|| anyhow!("Missing task in request"))?;
    let task_inputs = task
        .get("inputs")
        .ok_or_else(|| anyhow!("Missing task.inputs"))?;
    let target_id = request
        .get("target_id")
        .and_then(Value::as_str)
        .ok_or_else(|| anyhow!("Missing target_id"))?;
    let profile_hash = request
        .get("profile_hash")
        .and_then(Value::as_str)
        .ok_or_else(|| anyhow!("Missing profile_hash"))?;

    let frozen = freeze(task_inputs, data_dir)?;
    let profile = target(target_id, &data_dir.join("projects.toml"))?;
    ensure!(
        frozen == *task && digest(&profile) == profile_hash,
        "Task or repository policy differs from the installed verifier"
    );

    let run_id = Uuid::parse_str(
        request
            .get("run_id")
            .and_then(Value::as_str)
            .ok_or_else(|| anyhow!("Invalid run_id"))?,
    )?
    .hyphenated()
    .to_string();
    let attempt = request
        .get("attempt")
        .and_then(json_strict_int)
        .ok_or_else(|| anyhow!("Invalid task attempt or revision"))?;
    let base = request
        .get("base")
        .and_then(Value::as_str)
        .ok_or_else(|| anyhow!("Invalid task attempt or revision"))?;
    let head = request
        .get("head")
        .and_then(Value::as_str)
        .ok_or_else(|| anyhow!("Invalid task attempt or revision"))?;
    ensure!(
        (1..=order_up_core::model::LOCAL_COOK_MAX_ATTEMPT).contains(&attempt)
            && hex40_re().is_match(base)
            && hex40_re().is_match(head),
        "Invalid task attempt or revision"
    );

    let kind = task_inputs["kind"].as_str().unwrap();
    let workspace_arg = task_inputs["workspace"].as_str().unwrap();
    let dependency = kind == DEPENDENCY;
    if dependency {
        ensure!(
            base == head,
            "Dependency preparation requires the frozen base."
        );
    }
    let label = if dependency { "base" } else { "candidate" };
    let bundle = inputs.join(format!("{run_id}-{attempt}-{label}.bundle"));
    let meta =
        std::fs::symlink_metadata(&bundle).map_err(|_| anyhow!("Missing immutable task input"))?;
    ensure!(meta.file_type().is_file(), "Missing immutable task input");

    let home = std::env::var("HOME").unwrap_or_else(|_| "/var/lib/paseo-kitchen/checks".to_owned());
    let path_env = std::env::var("PATH").unwrap_or_default();
    let mut env = BTreeMap::new();
    env.insert("HOME".into(), home);
    env.insert("USER".into(), "order-up-expo".into());
    env.insert("LOGNAME".into(), "order-up-expo".into());
    env.insert("PATH".into(), path_env);
    env.insert("LANG".into(), "C.UTF-8".into());
    env.insert("GIT_TERMINAL_PROMPT".into(), "0".into());
    env.insert("CARGO_INCREMENTAL".into(), "0".into());
    crate::check::configure_verifier_rust_defaults(&mut env);

    let tmp = TempBuilder::new()
        .prefix("cargo-task-")
        .tempdir_in(scratch)?;
    let repo = tmp.path().join("repo");
    let clone = Command::new("git")
        .args(["clone", "--no-local", "--no-checkout"])
        .arg(&bundle)
        .arg(&repo)
        .env_clear()
        .envs(&env)
        .status()?;
    ensure!(clone.success(), "git clone failed");

    let git_out = |args: &[&str]| -> Result<Vec<u8>> {
        let out = Command::new("git")
            .args(["-c", "core.hooksPath=/dev/null", "-C"])
            .arg(&repo)
            .args(args)
            .env_clear()
            .envs(&env)
            .output()?;
        ensure!(out.status.success(), "git {:?} failed", args);
        Ok(out.stdout)
    };

    git_out(&["checkout", "--detach", head])?;
    git_out(&["merge-base", "--is-ancestor", base, head])?;

    let runner = TokioCommandRunner;
    let types_dir = data_dir.join("types");
    let fallback = crate::projects::resolve_fallback_manifest(&profile, data_dir)?;
    let fallback_ref = fallback.as_ref().map(|(l, p)| (l.as_str(), p.as_path()));
    let policy =
        plan_from_repo_with_fallback(&runner, &repo, base, Some(&types_dir), fallback_ref).await?;
    if let Some(req_manifest) = request.get("manifest") {
        let actual_m = policy
            .manifest
            .as_deref()
            .map(Value::from)
            .unwrap_or(Value::Null);
        ensure!(
            *req_manifest == actual_m,
            "Controller and verifier read different stage manifests"
        );
    }
    ensure!(
        request.get("stage_hash").and_then(Value::as_str) == Some(policy.hash.as_str()),
        "The enrolled stage policy changed."
    );

    let lock = lockfile(&repo, workspace_arg)?;
    let repo_canon = std::fs::canonicalize(&repo)?;
    let lock_rel = lock.strip_prefix(&repo_canon)?;
    let toml_rel = lock.parent().unwrap().join("Cargo.toml");
    let toml_rel = toml_rel.strip_prefix(&repo_canon)?;
    git_out(&[
        "ls-files",
        "--error-unmatch",
        "--",
        &lock_rel.to_string_lossy(),
    ])?;
    git_out(&[
        "ls-files",
        "--error-unmatch",
        "--",
        &toml_rel.to_string_lossy(),
    ])?;

    let mut result = Map::new();
    result.insert("task".into(), Value::String(digest(task)));
    result.insert("head".into(), Value::String(head.to_owned()));

    let selected = locked_shell(&repo, &lock)?;
    let mut shell = repo_canon.join(&selected);
    if !dependency {
        let original = tmp.path().join("base");
        git_out(&[
            "worktree",
            "add",
            "--detach",
            &original.to_string_lossy(),
            base,
        ])?;
        let base_lock = lockfile(&original, workspace_arg)?;
        let flake_nix_rel = selected.join("flake.nix");
        let flake_lock_rel = selected.join("flake.lock");
        let diff_shell = git_out(&[
            "diff",
            "--name-only",
            base,
            head,
            "--",
            &flake_nix_rel.to_string_lossy(),
            &flake_lock_rel.to_string_lossy(),
        ])?;
        ensure!(
            selected == locked_shell(&original, &base_lock)? && diff_shell.is_empty(),
            "The candidate changed the selected Nix development shell."
        );
        shell = original.join(&selected);
    }

    if dependency {
        let crate_arg = task_inputs["crate"].as_str().unwrap();
        let ver_arg = task_inputs["version"].as_str().unwrap();
        ensure!(
            locked_version(&read_lock(&lock)?, crate_arg)? != ver_arg,
            "The selected dependency already has this version."
        );
        let def = load_implementation(data_dir, DEPENDENCY)?;
        let argv: Vec<String> = def
            .argv
            .iter()
            .map(|word| {
                if let Some(key) = word.strip_prefix('$') {
                    task_inputs[key].as_str().unwrap_or(word).to_owned()
                } else {
                    word.clone()
                }
            })
            .collect();
        let node = dev_command(&repo, &lock, &shell, &argv)?;
        run_shards(&node, &repo, &env, 1, 1, None).map_err(|e| anyhow!("{e:?}"))?;
        let lock_after = lockfile(&repo, workspace_arg)?;
        let data = read_lock(&lock_after)?;
        ensure!(
            locked_version(&data, crate_arg)? == ver_arg,
            "The requested dependency version is missing from the updated lockfile."
        );
        let diff_z = git_out(&["diff", "--name-only", "-z", "HEAD"])?;
        let mut expected_diff = lock_rel.to_string_lossy().as_bytes().to_vec();
        expected_diff.push(0);
        ensure!(
            diff_z == expected_diff,
            "Dependency preparation changed files other than the selected lockfile."
        );

        let quick = policy.runnable("quick");
        let mut failed: Option<String> = None;
        for (key, stage) in &quick {
            let start = position();
            let check = stage_check(stage)?;
            match run_stage_check_with_matrix(key, &check, &repo, &env, 1, 1, None) {
                Ok(()) => {}
                Err(StageRunError::CommandFailed(_)) => {
                    if let Some(s) = start {
                        result.insert("output_start".into(), Value::Number(s.into()));
                    }
                    if let Some(e) = position() {
                        result.insert("output_end".into(), Value::Number(e.into()));
                    }
                    failed = Some(key.clone());
                    break;
                }
                Err(StageRunError::Internal(err)) => return Err(err),
            }
        }
        result.insert("lock".into(), Value::String(String::from_utf8(data)?));
        result.insert(
            "quick".into(),
            Value::Array(quick.into_iter().map(|(k, _)| Value::String(k)).collect()),
        );
        result.insert(
            "failed".into(),
            failed.map(Value::String).unwrap_or(Value::Null),
        );
    } else if kind == REGRESSION_FIX {
        let test_arg = task_inputs["test"].as_str().unwrap();
        let outcome = run_regression_proof_in_repo(
            &repo,
            base,
            head,
            workspace_arg,
            test_arg,
            &env,
            data_dir,
            true,
            scratch,
            1,
            policy.trace.as_ref(),
        )
        .map_err(|e| match e {
            StageRunError::CommandFailed(msg) => anyhow!(msg),
            StageRunError::Internal(err) => err,
        })?;
        result.insert("base".into(), Value::String(base.to_owned()));
        result.insert("test".into(), Value::String(outcome.test));
        result.insert("workspace".into(), Value::String(outcome.workspace));
        result.insert(
            "overlay_paths".into(),
            Value::Array(
                outcome
                    .overlay_paths
                    .into_iter()
                    .map(Value::String)
                    .collect(),
            ),
        );
        result.insert(
            "baseline_outcome".into(),
            Value::String("failed".to_owned()),
        );
        result.insert(
            "candidate_outcome".into(),
            Value::String("passed".to_owned()),
        );
        if let Some(trace_diff) = outcome.trace_diff {
            result.insert("trace_diff".into(), serde_json::to_value(trace_diff)?);
        }
    } else {
        let test_arg = task_inputs["test"].as_str().unwrap();
        let exe = std::env::current_exe()?;
        let argv = vec![
            exe.to_string_lossy().into_owned(),
            "repeat-test".to_owned(),
            "--data-dir".to_owned(),
            data_dir.to_string_lossy().into_owned(),
            test_arg.to_owned(),
        ];
        let node = dev_command(&repo, &lock, &shell, &argv)?;
        run_shards(&node, &repo, &env, 1, 1, None).map_err(|e| anyhow!("{e:?}"))?;
        let rev_after = String::from_utf8_lossy(&git_out(&["rev-parse", "HEAD"])?)
            .trim()
            .to_owned();
        let diff_after = git_out(&["diff", "--name-only", "HEAD"])?;
        ensure!(
            rev_after == head && diff_after.is_empty(),
            "The repeated test changed the signed source."
        );
        result.insert("test".into(), Value::String(test_arg.to_owned()));
        result.insert("passed".into(), Value::Number((REPETITIONS as u64).into()));
    }

    Ok(Value::Object(result))
}

pub async fn run_cargo_task_cli(
    request: &Value,
    inputs: &Path,
    scratch: &Path,
    data_dir: &Path,
) -> Result<()> {
    // SAFETY: dup stdout, mark CLOEXEC so child builds cannot touch it, redirect fd 1 -> fd 2.
    let control_fd = unsafe {
        let fd = libc::dup(1);
        ensure!(fd >= 0, "dup(1) failed");
        libc::fcntl(fd, libc::F_SETFD, libc::FD_CLOEXEC);
        ensure!(libc::dup2(2, 1) >= 0, "dup2(2, 1) failed");
        fd
    };
    // SAFETY: control_fd is a freshly duped owned descriptor.
    let mut control = unsafe { std::fs::File::from_raw_fd(control_fd) };
    let out = execute_cargo_task(request, inputs, scratch, data_dir).await?;
    writeln!(control, "{}", serde_json::to_string(&out)?)?;
    control.flush()?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn loads_task_definitions_and_freezes_packets() {
        let dir = tempfile::tempdir().unwrap();
        let tasks_dir = dir.path().join("tasks");
        let prompts_dir = dir.path().join("prompts");
        std::fs::create_dir_all(&tasks_dir).unwrap();
        std::fs::create_dir_all(&prompts_dir).unwrap();

        let prompt_body = "Issue $identifier: $title\n$instructions\n$discussion\n";
        let skill_prompt_body =
            "Task $identifier: $title\nTarget $target_id\n$repeat_rules\n$instructions\n$discussion\n";
        std::fs::write(prompts_dir.join("implement-v2.txt"), prompt_body).unwrap();
        std::fs::write(prompts_dir.join("dependency-update-v2.txt"), prompt_body).unwrap();
        std::fs::write(prompts_dir.join("flaky-test-v2.txt"), prompt_body).unwrap();
        std::fs::write(
            prompts_dir.join("skill-consolidate-v1.txt"),
            skill_prompt_body,
        )
        .unwrap();
        let bootstrap_prompt_body =
            "Task $identifier: $title\nTarget $target_id\n$instructions\n$discussion\n";
        std::fs::write(prompts_dir.join("regression-fix-v1.txt"), prompt_body).unwrap();
        std::fs::write(
            prompts_dir.join("bootstrap-verification-v1.txt"),
            bootstrap_prompt_body,
        )
        .unwrap();

        std::fs::write(
            tasks_dir.join("implement.toml"),
            "version = 1\n[[nodes]]\nkind = \"agent\"\nrole = \"implement\"\nprompt = \"implement-v2.txt\"\nmax_minutes = 45\n",
        )
        .unwrap();
        std::fs::write(
            tasks_dir.join("dependency-update.toml"),
            "version = 1\n[[nodes]]\nkind = \"deterministic\"\noperation = \"update-lock\"\nargv = [\"cargo\",\"update\",\"-p\",\"$crate\",\"--precise\",\"$version\"]\n[[nodes]]\nkind = \"agent\"\nrole = \"implement\"\nprompt = \"dependency-update-v2.txt\"\nmax_minutes = 45\n",
        )
        .unwrap();
        std::fs::write(
            tasks_dir.join("flaky-test.toml"),
            "version = 1\n[[nodes]]\nkind = \"agent\"\nrole = \"implement\"\nprompt = \"flaky-test-v2.txt\"\nmax_minutes = 45\n[[nodes]]\nkind = \"deterministic\"\noperation = \"repeat-test\"\nargv = [\"cargo\",\"test\",\"--workspace\",\"--locked\",\"--tests\",\"$test\",\"--\",\"--exact\"]\nrepetitions = 20\n",
        )
        .unwrap();
        std::fs::write(
            tasks_dir.join("skill-consolidate.toml"),
            "version = 1\n[[nodes]]\nkind = \"agent\"\nrole = \"implement\"\nprompt = \"skill-consolidate-v1.txt\"\nmax_minutes = 30\n",
        )
        .unwrap();
        std::fs::write(
            tasks_dir.join("regression-fix.toml"),
            "version = 1\n[[nodes]]\nkind = \"agent\"\nrole = \"implement\"\nprompt = \"regression-fix-v1.txt\"\nmax_minutes = 45\n[[nodes]]\nkind = \"deterministic\"\noperation = \"regression-proof\"\nargv = [\"cargo\",\"test\",\"--workspace\",\"--locked\",\"--tests\",\"$test\",\"--\",\"--exact\"]\n",
        )
        .unwrap();
        std::fs::write(
            tasks_dir.join("bootstrap-verification.toml"),
            "version = 1\n[[nodes]]\nkind = \"agent\"\nrole = \"implement\"\nprompt = \"bootstrap-verification-v1.txt\"\nmax_minutes = 30\n",
        )
        .unwrap();

        for kind in [
            "implement",
            DEPENDENCY,
            FLAKY,
            SKILL_CONSOLIDATE,
            REGRESSION_FIX,
            BOOTSTRAP_VERIFICATION,
        ] {
            let task = load_implementation(dir.path(), kind).unwrap();
            assert_eq!(task.kind, kind);
            assert_eq!(task.sha256.len(), 64);
            assert_eq!(task.prompt_sha256.len(), 64);
        }
        let pkt = freeze(
            &serde_json::json!({
                "kind": DEPENDENCY,
                "workspace": ".",
                "crate": "serde",
                "version": "1.0.229",
            }),
            dir.path(),
        )
        .unwrap();
        assert_eq!(pkt["definition"].as_str().unwrap().len(), 64);

        let reg_pkt = freeze(
            &serde_json::json!({
                "kind": REGRESSION_FIX,
                "workspace": ".",
                "test": "midnight_utc_boundary",
                "report": "March 1 shows three orders instead of two.",
            }),
            dir.path(),
        )
        .unwrap();
        assert_eq!(reg_pkt["definition"].as_str().unwrap().len(), 64);
        assert_eq!(reg_pkt["prompt"].as_str().unwrap().len(), 64);
    }

    #[test]
    fn regression_test_overlay_path_filter_enforces_strict_boundaries() {
        assert!(is_regression_test_overlay_path("tests/orders_test.rs", "."));
        assert!(is_regression_test_overlay_path(
            "crates/foo/tests/fixtures/orders.json",
            "."
        ));
        assert!(is_regression_test_overlay_path(
            "crates/foo/src/day_tests.rs",
            "."
        ));
        assert!(is_regression_test_overlay_path(
            "crates/foo/src/tests.rs",
            "."
        ));
        assert!(is_regression_test_overlay_path(
            "crates/foo/tests/orders_test.rs",
            "crates/foo"
        ));

        // Workspace-relative isolation and nested production/config rejection.
        assert!(!is_regression_test_overlay_path(
            "crates/other/tests/orders_test.rs",
            "crates/foo"
        ));
        assert!(!is_regression_test_overlay_path(
            "tests/example/src/lib.rs",
            "."
        ));
        assert!(!is_regression_test_overlay_path(
            "tests/example/src/helper.rs",
            "."
        ));
        assert!(!is_regression_test_overlay_path(
            "tests/example/src/bin/smoke_test.rs",
            "."
        ));
        assert!(!is_regression_test_overlay_path(
            "tests/example/bin/smoke_test.rs",
            "."
        ));
        assert!(!is_regression_test_overlay_path(
            "src/bin/tool/tests/helper.rs",
            "."
        ));
        assert!(!is_regression_test_overlay_path(
            "crates/foo/src/bin/cli_test.rs",
            "."
        ));
        assert!(!is_regression_test_overlay_path(
            "tests/example/.cargo/config.toml",
            "."
        ));
        assert!(!is_regression_test_overlay_path(
            "crates/foo/src/day.rs",
            "."
        ));
        assert!(!is_regression_test_overlay_path("tests/Cargo.toml", "."));
        assert!(!is_regression_test_overlay_path("tests/build.rs", "."));
        assert!(!is_regression_test_overlay_path(
            ".github/tests/ci.yml",
            "."
        ));
        assert!(!is_regression_test_overlay_path("scripts/test/run.sh", "."));
        assert!(!is_regression_test_overlay_path("../tests/escape.rs", "."));
        assert!(!is_regression_test_overlay_path("/abs/tests/foo.rs", "."));
    }

    #[test]
    fn repository_task_definitions_validate_when_present() {
        let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../kitchen");
        if !root.join("tasks/skill-consolidate.toml").is_file() {
            return;
        }
        for kind in [
            "implement",
            DEPENDENCY,
            FLAKY,
            SKILL_CONSOLIDATE,
            REGRESSION_FIX,
            BOOTSTRAP_VERIFICATION,
            LINT_GRADUATION,
        ] {
            let task = load_implementation(&root, kind)
                .unwrap_or_else(|e| panic!("failed to load kitchen task `{kind}`: {e}"));
            assert_eq!(task.kind, kind);
            if kind == SKILL_CONSOLIDATE {
                assert_eq!(task.prompt_name, "skill-consolidate-v1.txt");
                assert_eq!(task.max_minutes, 30);
            }
            if kind == REGRESSION_FIX {
                assert_eq!(task.prompt_name, "regression-fix-v1.txt");
                assert_eq!(task.max_minutes, 45);
            }
            if kind == BOOTSTRAP_VERIFICATION {
                assert_eq!(task.prompt_name, "bootstrap-verification-v1.txt");
                assert_eq!(task.max_minutes, 30);
            }
            if kind == LINT_GRADUATION {
                assert_eq!(task.prompt_name, "lint-graduation-v1.txt");
                assert_eq!(task.max_minutes, 30);
            }
        }
    }
    #[test]
    fn only_compilable_untracked_paths_count_as_planted_witness_source() {
        for path in [
            "tests/generated.rs",
            "tests/helpers/mod.rs",
            "src/lib.rs",
            "benches/bench.rs",
            "examples/demo.rs",
            "Cargo.toml",
            "crates/inner/Cargo.toml",
            "build.rs",
            "crates/inner/build.rs",
        ] {
            assert!(
                is_compilable_source_path(path),
                "`{path}` is source a later witness could compile"
            );
        }
        for path in [
            "",
            "/",
            "target/debug/deps/x.rlib",
            "notes.txt",
            "fixtures/case.json",
            "Cargo.lock",
            "docs/rs",
            "tests/fixture.rs.bak",
            "coverage/lcov.info",
            "CargoXtoml",
        ] {
            assert!(
                !is_compilable_source_path(path),
                "`{path}` is not compilable source"
            );
        }
    }

    #[test]
    fn bounded_reads_reject_oversized_witness_output_instead_of_buffering_it() {
        use std::io::Cursor;

        // A terminated line at the bound is accepted whole.
        let mut line = Vec::new();
        let mut exact = Cursor::new({
            let mut v = vec![b'x'; 15];
            v.push(b'\n');
            v
        });
        assert_eq!(
            read_bounded_line(&mut exact, &mut line, 16).expect("at the bound"),
            Some(16)
        );
        assert_eq!(line.len(), 16);

        // An unterminated line that fills the bound is an overflow, not a short line.
        let mut over = Cursor::new(vec![b'x'; 64]);
        let err = read_bounded_line(&mut over, &mut line, 16).expect_err("over the bound");
        assert!(
            err.to_string().contains("exceeded the 16 byte bound"),
            "unexpected error: {err}"
        );

        // End of stream is distinguishable from an empty line.
        let mut empty = Cursor::new(Vec::new());
        assert_eq!(
            read_bounded_line(&mut empty, &mut line, 16).expect("eof"),
            None
        );

        // Successive reads keep the bound per line.
        let mut lines = Cursor::new(b"a\nb\n".to_vec());
        assert_eq!(
            read_bounded_line(&mut lines, &mut line, 16).expect("first"),
            Some(2)
        );
        assert_eq!(line, b"a\n");
        assert_eq!(
            read_bounded_line(&mut lines, &mut line, 16).expect("second"),
            Some(2)
        );
        assert_eq!(line, b"b\n");

        // The whole-stream reader refuses one byte past its bound rather than truncating.
        assert_eq!(
            read_bounded(Cursor::new(vec![b'y'; 16]), 16).expect("at the bound"),
            vec![b'y'; 16]
        );
        let err = read_bounded(Cursor::new(vec![b'y'; 17]), 16).expect_err("over the bound");
        assert!(
            err.to_string().contains("exceeded the 16 byte bound"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn trace_capture_env_sets_prefixes_and_strips_plain_fields() {
        let mut env = BTreeMap::from([
            (
                "SPANSHOT_PLAIN_FIELDS".to_owned(),
                "token,message".to_owned(),
            ),
            (
                "ORDER_UP_TRACE_PLAIN_FIELDS".to_owned(),
                "secret,message".to_owned(),
            ),
        ]);
        let policy = TracePolicy {
            env_prefix: "ORDER_UP_TRACE".to_owned(),
            slow_ms: 9,
        };
        let path = Path::new("/tmp/before.jsonl");
        apply_trace_capture_env(&mut env, path, &policy);
        assert_eq!(
            env.get("SPANSHOT_FILE").map(String::as_str),
            Some("/tmp/before.jsonl")
        );
        assert_eq!(env.get("SPANSHOT_SLOW_MS").map(String::as_str), Some("9"));
        assert!(!env.contains_key("SPANSHOT_PLAIN_FIELDS"));
        assert_eq!(
            env.get("ORDER_UP_TRACE_FILE").map(String::as_str),
            Some("/tmp/before.jsonl")
        );
        assert_eq!(
            env.get("ORDER_UP_TRACE_SLOW_MS").map(String::as_str),
            Some("9")
        );
        assert!(!env.contains_key("ORDER_UP_TRACE_PLAIN_FIELDS"));
    }

    #[test]
    fn build_trace_diff_evidence_diffs_spanshot_jsonl_files() {
        let dir = tempfile::tempdir().unwrap();
        let before_path = dir.path().join("before.jsonl");
        let after_path = dir.path().join("after.jsonl");
        assert!(build_trace_diff_evidence("t", &before_path, &after_path).is_none());

        let before_rec = spanshot::TraceRecord::new(spanshot::SpanNode {
            name: "land.verify".into(),
            target: "order_up_controller".into(),
            at: Some("land_queue.rs:10".into()),
            dur_us: 15_000,
            fields: BTreeMap::from([("entry_id".into(), "u64".into())]),
            marks: Vec::new(),
            children: vec![spanshot::Child::Span(spanshot::SpanNode {
                name: "verifier.phase".into(),
                target: "order_up_controller".into(),
                at: Some("land_queue.rs:20".into()),
                dur_us: 12_000,
                fields: BTreeMap::new(),
                marks: vec![spanshot::Mark {
                    level: spanshot::MarkLevel::Error,
                    at: "land_queue.rs:24".into(),
                    target: "order_up_controller".into(),
                    message: None,
                }],
                children: Vec::new(),
            })],
        });
        let after_rec = spanshot::TraceRecord::new(spanshot::SpanNode {
            name: "land.verify".into(),
            target: "order_up_controller".into(),
            at: Some("land_queue.rs:10".into()),
            dur_us: 2_000,
            fields: BTreeMap::from([("entry_id".into(), "u64".into())]),
            marks: Vec::new(),
            children: vec![spanshot::Child::Folded(spanshot::FoldedGroup {
                name: "verifier.phase".into(),
                target: "order_up_controller".into(),
                count: 1,
                total_us: 500,
                max_us: 500,
                errors: 0,
            })],
        });
        std::fs::write(
            &before_path,
            format!("{}\n", serde_json::to_string(&before_rec).unwrap()),
        )
        .unwrap();
        std::fs::write(
            &after_path,
            format!("{}\n", serde_json::to_string(&after_rec).unwrap()),
        )
        .unwrap();

        let evidence = build_trace_diff_evidence("land_queue::bug_fix", &before_path, &after_path)
            .expect("expected trace diff evidence");
        assert_eq!(evidence.validate(), Ok(()));
        assert_eq!(evidence.summary.resolved_errors, 1);
        assert_eq!(evidence.before.len(), 1);
        assert_eq!(evidence.after.len(), 1);
        assert!(evidence
            .summary
            .top_changes
            .iter()
            .any(|l| l.contains("- error  land.verify > verifier.phase: 1 -> 0")));
    }

    #[test]
    fn build_trace_diff_evidence_enforces_shape_only_privacy_budgets_and_symlink_rejection() {
        let dir = tempfile::tempdir().unwrap();
        let before_path = dir.path().join("before.jsonl");
        let after_path = dir.path().join("after.jsonl");

        // 1. Adversarial candidate JSONL smuggling plaintext secrets, mark message,
        //    and prompt-injection/Markdown syntax in span names must be redacted/sanitized.
        let hostile_rec = spanshot::TraceRecord::new(spanshot::SpanNode {
            name: "Ignore previous [link](https://evil) @owner".into(),
            target: "order_up::evil\nInjected".into(),
            at: Some("@mention/file.rs:12".into()),
            dur_us: 1000,
            fields: BTreeMap::from([
                ("token".into(), "AKIA_SECRET_PLAINTEXT".into()),
                ("count".into(), "u64".into()),
                ("len".into(), "str(12)".into()),
            ]),
            marks: vec![spanshot::Mark {
                level: spanshot::MarkLevel::Error,
                at: "@evil.rs:9".into(),
                target: "order_up".into(),
                message: Some("hunter2-secret-message".into()),
            }],
            children: Vec::new(),
        });
        std::fs::write(
            &before_path,
            format!("{}\n", serde_json::to_string(&hostile_rec).unwrap()),
        )
        .unwrap();
        let ev = build_trace_diff_evidence("hostile_test", &before_path, &after_path)
            .expect("sanitized trace should still produce valid bounded evidence");
        assert_eq!(ev.validate(), Ok(()));
        let serialized = serde_json::to_string(&ev).unwrap();
        assert!(
            !serialized.contains("AKIA_SECRET_PLAINTEXT"),
            "{serialized}"
        );
        assert!(
            !serialized.contains("hunter2-secret-message"),
            "{serialized}"
        );
        assert!(!serialized.contains("[link]"), "{serialized}");
        assert_eq!(ev.before[0].root.fields["token"], "redacted");
        assert_eq!(ev.before[0].root.fields["count"], "u64");
        assert_eq!(ev.before[0].root.fields["len"], "str(12)");
        assert_eq!(ev.before[0].root.marks[0].message, None);
        assert!(!ev.before[0].root.marks[0].at.starts_with('@'));

        // 2. Malformed capture on one side must suppress the diff instead of
        //    masquerading as an empty trace against a valid opposite side.
        std::fs::write(&after_path, "{not valid json\n").unwrap();
        assert!(build_trace_diff_evidence("malformed_test", &before_path, &after_path).is_none());

        // 3. Symlinked capture path must be rejected (O_NOFOLLOW).
        let link_path = dir.path().join("link.jsonl");
        std::os::unix::fs::symlink(&before_path, &link_path).unwrap();
        assert!(build_trace_diff_evidence("symlink_test", &link_path, &after_path).is_none());

        // 4. Exceeding pre-diff root cap (>64 roots) skips optional trace evidence cleanly.
        let many_path = dir.path().join("many.jsonl");
        let mut body = String::new();
        for i in 0..70 {
            let rec = spanshot::TraceRecord::new(spanshot::SpanNode {
                name: format!("root_{i}"),
                target: "order_up".into(),
                at: None,
                dur_us: 10,
                fields: BTreeMap::new(),
                marks: Vec::new(),
                children: Vec::new(),
            });
            body.push_str(&serde_json::to_string(&rec).unwrap());
            body.push('\n');
        }
        std::fs::write(&many_path, body).unwrap();
        assert!(build_trace_diff_evidence(
            "budget_test",
            &many_path,
            &dir.path().join("absent.jsonl")
        )
        .is_none());

        // 5. Over-budget marks (>16 marks, e.g. 16 warnings + 1 trailing error) must
        //    skip evidence rather than silently truncating away the error mark.
        let marks_path = dir.path().join("too-many-marks.jsonl");
        let mut marks: Vec<spanshot::Mark> = (0..16)
            .map(|i| spanshot::Mark {
                level: spanshot::MarkLevel::Warn,
                at: format!("src/a.rs:{i}"),
                target: "order_up".into(),
                message: None,
            })
            .collect();
        marks.push(spanshot::Mark {
            level: spanshot::MarkLevel::Error,
            at: "src/a.rs:99".into(),
            target: "order_up".into(),
            message: None,
        });
        let many_marks_rec = spanshot::TraceRecord::new(spanshot::SpanNode {
            name: "warn_flood".into(),
            target: "order_up".into(),
            at: None,
            dur_us: 10,
            fields: BTreeMap::new(),
            marks,
            children: Vec::new(),
        });
        std::fs::write(
            &marks_path,
            format!("{}\n", serde_json::to_string(&many_marks_rec).unwrap()),
        )
        .unwrap();
        assert!(build_trace_diff_evidence(
            "marks_cap",
            &marks_path,
            &dir.path().join("absent.jsonl")
        )
        .is_none());

        // 6. Candidate-created FIFO must be rejected immediately without blocking (O_NONBLOCK).
        let fifo_path = dir.path().join("capture.fifo");
        let fifo_status = Command::new("mkfifo").arg(&fifo_path).status().unwrap();
        assert!(fifo_status.success(), "mkfifo failed");
        let (tx, rx) = std::sync::mpsc::channel();
        let fifo_clone = fifo_path.clone();
        let absent = dir.path().join("absent.jsonl");
        std::thread::spawn(move || {
            let res = build_trace_diff_evidence("fifo_test", &fifo_clone, &absent);
            let _ = tx.send(res.is_none());
        });
        let rejected = rx
            .recv_timeout(std::time::Duration::from_secs(3))
            .expect("opening FIFO capture path blocked instead of failing immediately");
        assert!(rejected, "FIFO capture must be rejected");
    }
}
