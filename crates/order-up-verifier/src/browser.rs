//! Browser acceptance criteria validation, sandboxed evaluation, interactive review target
//! (`order-up-review-browser`), and interactive review command validation.

use std::collections::{BTreeMap, BTreeSet};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::{Command, ExitStatus, Stdio};
use std::sync::OnceLock;
use std::time::{Duration, Instant};

use anyhow::{anyhow, bail, ensure, Result};
use order_up_adapters::command::TokioCommandRunner;
use order_up_policy::stages::plan_from_repo_with_fallback;
use regex::Regex;
use serde_json::Value;
use uuid::Uuid;

use crate::candidate_paths::json_strict_int;
use crate::projects::{digest, target};

pub const STAGE: &str = "order-up-ui-acceptance";
const OPERATIONS: &[&str] = &["open", "click", "fill", "expect_text", "expect_visible"];

fn label_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"^[a-z][a-z0-9-]{0,31}$").expect("valid regex"))
}

fn checkout_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(r"^([123])(?:-([1-9][0-9]{0,9}))?(?:-verification-([1-9][0-9]{0,9}))?$")
            .expect("valid regex")
    })
}

fn ready_url_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(r"^http://127\.0\.0\.1:[1-9][0-9]{0,4}/[^?#\s\\]*$").expect("valid regex")
    })
}

fn hex40_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"^[a-f0-9]{40}$").expect("valid regex"))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UnavailableKind {
    Timeout,
    Startup,
    Driver,
}

impl UnavailableKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Timeout => "timeout",
            Self::Startup => "startup",
            Self::Driver => "driver",
        }
    }

    pub fn message(self) -> &'static str {
        match self {
            Self::Timeout => "The browser exceeded its 240-second budget",
            Self::Startup => "The application did not reach readiness",
            Self::Driver => "The browser could not complete the exercise",
        }
    }
}

#[derive(Debug)]
pub struct BrowserUnavailable {
    pub kind: UnavailableKind,
}

impl std::fmt::Display for BrowserUnavailable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.kind.message())
    }
}

impl std::error::Error for BrowserUnavailable {}

/// Decodes relative names of retained full-verification checkouts.
pub fn checkout_identity(name: &str) -> Result<(i64, Option<i64>, Option<i64>)> {
    let caps = checkout_re()
        .captures(name)
        .ok_or_else(|| anyhow!("Invalid browser checkout name"))?;
    let attempt: i64 = caps[1].parse()?;
    let number: Option<i64> = caps.get(2).map(|m| m.as_str().parse()).transpose()?;
    let generation: Option<i64> = caps.get(3).map(|m| m.as_str().parse()).transpose()?;
    if let Some(n) = number {
        ensure!(
            n <= 2_147_483_647,
            "Invalid browser checkout round or replay"
        );
    }
    if let Some(g) = generation {
        ensure!(
            (2..=2_147_483_647).contains(&g),
            "Invalid browser checkout round or replay"
        );
    }
    Ok((attempt, number, generation))
}

pub fn valid_step(step: &Value) -> bool {
    let Some(obj) = step.as_object() else {
        return false;
    };
    let ops: Vec<&str> = OPERATIONS
        .iter()
        .copied()
        .filter(|op| obj.contains_key(*op))
        .collect();
    if ops.len() != 1 {
        return false;
    }
    let op = ops[0];
    let expected_len = if matches!(op, "fill" | "expect_text") {
        2
    } else {
        1
    };
    if obj.len() != expected_len {
        return false;
    }
    if expected_len == 2 && !obj.contains_key("value") {
        return false;
    }
    for (k, v) in obj {
        let Some(s) = v.as_str() else {
            return false;
        };
        if s.is_empty() || s.chars().count() > 500 || (k != "value" && s.trim().is_empty()) {
            return false;
        }
    }
    if op != "open" {
        return true;
    }
    let path = obj[op].as_str().unwrap_or("");
    path.starts_with('/')
        && !path.starts_with("//")
        && !path
            .chars()
            .any(|c| matches!(c, '\\' | '\n' | '\t' | '\r' | '#'))
}

pub fn validate_app(app: &Value) -> Result<()> {
    let obj = app
        .as_object()
        .ok_or_else(|| anyhow!("An app needs start, ready_url, and criteria"))?;
    let keys: BTreeSet<&str> = obj.keys().map(String::as_str).collect();
    let expected: BTreeSet<&str> = ["start", "ready_url", "criteria"].into_iter().collect();
    ensure!(
        keys == expected,
        "An app needs start, ready_url, and criteria"
    );

    let argv = obj["start"]
        .as_array()
        .filter(|a| !a.is_empty() && a.len() <= 32)
        .ok_or_else(|| anyhow!("App start must be a bounded command argument list"))?;
    for arg in argv {
        let s = arg
            .as_str()
            .filter(|s| !s.is_empty() && s.chars().count() <= 500 && !s.contains('\0'))
            .ok_or_else(|| anyhow!("App start must be a bounded command argument list"))?;
        let _ = s;
    }

    let url = obj["ready_url"]
        .as_str()
        .filter(|u| ready_url_re().is_match(u))
        .ok_or_else(|| anyhow!("App readiness must use HTTP on the private loopback port"))?;
    let parsed = url::Url::parse(url)
        .map_err(|_| anyhow!("App readiness must use HTTP on the private loopback port"))?;
    let port = parsed
        .port()
        .ok_or_else(|| anyhow!("App readiness requires an unprivileged port"))?;
    ensure!(port >= 1024, "App readiness requires an unprivileged port");

    let criteria = obj["criteria"]
        .as_object()
        .filter(|c| !c.is_empty() && c.len() <= 12)
        .ok_or_else(|| anyhow!("Declare between one and twelve browser criteria"))?;
    for (key, steps_val) in criteria {
        let steps = steps_val
            .as_array()
            .filter(|s| (2..=16).contains(&s.len()))
            .ok_or_else(|| {
                anyhow!("A browser criterion must open a local page and finish with an assertion: {key}")
            })?;
        ensure!(
            label_re().is_match(key)
                && steps.iter().all(valid_step)
                && steps[0].as_object().is_some_and(|m| m.contains_key("open"))
                && steps[steps.len() - 1].as_object().is_some_and(|m| {
                    m.contains_key("expect_text") || m.contains_key("expect_visible")
                }),
            "A browser criterion must open a local page and finish with an assertion: {key}"
        );
    }
    Ok(())
}

/// Validates an interactive browser review command (`browser_review.py::command`).
pub fn validate_review_command(payload: &Value, expected: &BTreeSet<String>) -> Result<()> {
    let obj = payload
        .as_object()
        .ok_or_else(|| anyhow!("Expected a browser command"))?;
    if obj.len() == 2
        && obj.get("op").and_then(Value::as_str) == Some("check")
        && obj
            .get("criterion")
            .and_then(Value::as_str)
            .is_some_and(|c| expected.contains(c))
    {
        return Ok(());
    }
    let allowed: BTreeSet<&str> = ["op", "steps", "inspect"].into_iter().collect();
    if obj.get("op").and_then(Value::as_str) != Some("try")
        || !obj.keys().all(|k| allowed.contains(k.as_str()))
    {
        bail!(
            "Expected a declared criterion or up to twelve browser steps starting at a local page"
        );
    }
    let steps = obj
        .get("steps")
        .and_then(Value::as_array)
        .filter(|s| (1..=12).contains(&s.len()))
        .ok_or_else(|| {
            anyhow!("Expected a declared criterion or up to twelve browser steps starting at a local page")
        })?;
    if !steps.iter().all(valid_step)
        || !steps[0].as_object().is_some_and(|m| m.contains_key("open"))
    {
        bail!(
            "Expected a declared criterion or up to twelve browser steps starting at a local page"
        );
    }
    if let Some(inspect) = obj.get("inspect") {
        let s = inspect.as_str().ok_or_else(|| {
            anyhow!("Expected a declared criterion or up to twelve browser steps starting at a local page")
        })?;
        ensure!(
            !s.trim().is_empty() && s.chars().count() <= 300,
            "Expected a declared criterion or up to twelve browser steps starting at a local page"
        );
    }
    Ok(())
}

/// Structured browser evaluation result: criterion pass/fail steps plus
/// optional bounded visual QA screenshots captured by `browser-driver capture`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BrowserEvaluation {
    pub observations: BTreeMap<String, i64>,
    pub visual_artifacts: Vec<order_up_core::visual_qa::BrowserVisualArtifactPayload>,
}

const MAX_BROWSER_DRIVER_STDOUT_BYTES: u64 = 8 * 1024 * 1024;

/// Runs `ORDER_UP_BROWSER_DRIVER` against `work` with `app` JSON on stdin and a 240s budget.
pub fn evaluate(
    work: &Path,
    app: &Value,
) -> std::result::Result<BTreeMap<String, i64>, BrowserUnavailable> {
    evaluate_with_visual(work, app).map(|eval| eval.observations)
}

/// Runs `ORDER_UP_BROWSER_DRIVER` with visual capture enabled (`capture` mode,
/// falling back cleanly when a driver returns legacy criterion-only JSON).
pub fn evaluate_with_visual(
    work: &Path,
    app: &Value,
) -> std::result::Result<BrowserEvaluation, BrowserUnavailable> {
    let driver = std::env::var("ORDER_UP_BROWSER_DRIVER").map_err(|_| BrowserUnavailable {
        kind: UnavailableKind::Driver,
    })?;
    let input = serde_json::to_vec(app).map_err(|_| BrowserUnavailable {
        kind: UnavailableKind::Driver,
    })?;
    let capture_enabled = std::env::var("ORDER_UP_BROWSER_VISUAL").as_deref() != Ok("0");

    let mut cmd = Command::new(&driver);
    cmd.arg(work);
    if capture_enabled {
        cmd.arg("capture");
    }
    let mut child = cmd
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .spawn()
        .map_err(|_| BrowserUnavailable {
            kind: UnavailableKind::Driver,
        })?;

    if let Some(mut stdin) = child.stdin.take() {
        let _ = stdin.write_all(&input);
    }

    let mut stdout_pipe = child.stdout.take().ok_or(BrowserUnavailable {
        kind: UnavailableKind::Driver,
    })?;
    let reader = std::thread::spawn(move || {
        let mut buf = Vec::new();
        let _ = std::io::Read::read_to_end(
            &mut std::io::Read::take(&mut stdout_pipe, MAX_BROWSER_DRIVER_STDOUT_BYTES + 1),
            &mut buf,
        );
        buf
    });

    let deadline = Instant::now() + Duration::from_secs(240);
    let status = loop {
        match child.try_wait() {
            Ok(Some(st)) => break st,
            Ok(None) => {
                if Instant::now() >= deadline {
                    let _ = child.kill();
                    let _ = child.wait();
                    let _ = reader.join();
                    return Err(BrowserUnavailable {
                        kind: UnavailableKind::Timeout,
                    });
                }
                order_up_gate::wait_for_child_exit(
                    [child.id()],
                    deadline.saturating_duration_since(Instant::now()),
                );
            }
            Err(_) => {
                let _ = child.kill();
                let _ = child.wait();
                let _ = reader.join();
                return Err(BrowserUnavailable {
                    kind: UnavailableKind::Driver,
                });
            }
        }
    };
    let stdout = reader.join().unwrap_or_default();
    if stdout.len() as u64 > MAX_BROWSER_DRIVER_STDOUT_BYTES {
        return Err(BrowserUnavailable {
            kind: UnavailableKind::Driver,
        });
    }
    if !status.success() {
        return Err(BrowserUnavailable {
            kind: if status.code() == Some(2) {
                UnavailableKind::Startup
            } else {
                UnavailableKind::Driver
            },
        });
    }

    let parsed: Value = serde_json::from_slice(&stdout).map_err(|_| BrowserUnavailable {
        kind: UnavailableKind::Driver,
    })?;
    let root_obj = parsed.as_object().ok_or(BrowserUnavailable {
        kind: UnavailableKind::Driver,
    })?;
    let criteria = app
        .get("criteria")
        .and_then(Value::as_object)
        .ok_or(BrowserUnavailable {
            kind: UnavailableKind::Driver,
        })?;

    // Support both structured `{ "observations": {...}, "visual_artifacts": [...] }`
    // and legacy `{ "<criterion>": step_code }` driver responses.
    let (obs_obj, raw_visual) = if let Some(inner_obs) = root_obj
        .get("observations")
        .and_then(Value::as_object)
        .filter(|_| !criteria.contains_key("observations"))
    {
        (inner_obs, root_obj.get("visual_artifacts"))
    } else {
        (root_obj, None)
    };

    if obs_obj.len() != criteria.len() || !obs_obj.keys().all(|k| criteria.contains_key(k)) {
        return Err(BrowserUnavailable {
            kind: UnavailableKind::Driver,
        });
    }
    let mut out = BTreeMap::new();
    let mut max_steps_by_criterion = BTreeMap::new();
    for (name, val) in obs_obj {
        let step = json_strict_int(val).ok_or(BrowserUnavailable {
            kind: UnavailableKind::Driver,
        })?;
        let max_steps = criteria[name].as_array().map_or(0, Vec::len) as i64;
        if !(0..=max_steps).contains(&step) {
            return Err(BrowserUnavailable {
                kind: UnavailableKind::Driver,
            });
        }
        let label = if step == 0 {
            "passed".to_owned()
        } else {
            format!("failed at step {step}")
        };
        println!("BROWSER {name}: {label}");
        let _ = std::io::stdout().flush();
        out.insert(name.clone(), step);
        max_steps_by_criterion.insert(name.clone(), max_steps);
    }

    let visual_artifacts = raw_visual
        .and_then(|v| {
            serde_json::from_value::<Vec<order_up_core::visual_qa::BrowserVisualArtifactPayload>>(
                v.clone(),
            )
            .ok()
        })
        .filter(|items| {
            order_up_core::visual_qa::validate_visual_payloads(items, &max_steps_by_criterion)
                .is_ok()
                && items.iter().all(|item| {
                    let expected = if out.get(&item.criterion).copied() == Some(0) {
                        order_up_core::visual_qa::VisualArtifactOutcome::Pass
                    } else {
                        order_up_core::visual_qa::VisualArtifactOutcome::Fail
                    };
                    item.outcome == expected
                })
        })
        .unwrap_or_default();

    Ok(BrowserEvaluation {
        observations: out,
        visual_artifacts,
    })
}

/// Validates a retained verified checkout for interactive browser review (`browser_target.py::workspace`).
pub async fn browser_target_workspace(
    request: &Value,
    inputs: &Path,
    root: &Path,
    data_dir: &Path,
) -> Result<(PathBuf, Value)> {
    let raw_rid = request
        .get("run_id")
        .and_then(Value::as_str)
        .ok_or_else(|| anyhow!("Invalid verification workspace identity"))?;
    let rid = Uuid::parse_str(raw_rid)
        .map_err(|_| anyhow!("Invalid verification workspace identity"))?
        .hyphenated()
        .to_string();
    let attempt = request
        .get("attempt")
        .and_then(json_strict_int)
        .ok_or_else(|| anyhow!("Invalid verification workspace identity"))?;
    let checkout = request
        .get("checkout")
        .and_then(Value::as_str)
        .ok_or_else(|| anyhow!("Invalid verification workspace identity"))?;
    let (co_attempt, co_round, _) = checkout_identity(checkout)?;
    ensure!(
        rid == raw_rid && co_attempt == attempt,
        "Invalid verification workspace identity"
    );

    for field in ["base", "head", "tree"] {
        let s = request
            .get(field)
            .and_then(Value::as_str)
            .ok_or_else(|| anyhow!("Invalid verification commit or tree"))?;
        ensure!(
            hex40_re().is_match(s),
            "Invalid verification commit or tree"
        );
    }
    let base = request["base"].as_str().unwrap();
    let head = request["head"].as_str().unwrap();
    let tree = request["tree"].as_str().unwrap();
    let target_id = request
        .get("target_id")
        .and_then(Value::as_str)
        .ok_or_else(|| anyhow!("Missing target_id"))?;
    let profile_hash = request
        .get("profile_hash")
        .and_then(Value::as_str)
        .ok_or_else(|| anyhow!("Missing profile_hash"))?;
    let stage_hash = request
        .get("stage_hash")
        .and_then(Value::as_str)
        .ok_or_else(|| anyhow!("Missing stage_hash"))?;

    let profile = target(target_id, &data_dir.join("projects.toml"))?;
    ensure!(
        digest(&profile) == profile_hash,
        "The installed enrollment differs from the verified candidate"
    );

    let work = root.join(&rid).join(checkout);
    ensure!(
        work.is_dir() && std::fs::canonicalize(&work)? == work,
        "The retained verification workspace is unavailable"
    );

    let round_tag = match co_round {
        Some(n) => format!("-r{n}"),
        None => String::new(),
    };
    let bundle = inputs.join(format!("{rid}-{attempt}{round_tag}-candidate.bundle"));
    let bundle_meta = std::fs::symlink_metadata(&bundle)
        .map_err(|_| anyhow!("The verified candidate bundle is unavailable"))?;
    ensure!(
        !bundle_meta.file_type().is_symlink() && bundle_meta.file_type().is_file(),
        "The verified candidate bundle is unavailable"
    );

    // Validate every tracked file on disk directly against the controller-owned
    // candidate bundle without trusting stage-writable `<work>/.git/*` metadata.
    let trusted = crate::check::TrustedBundleRepo::from_bundle(&bundle, head, Some(tree))?;
    ensure!(
        trusted
            .git_output(&["merge-base", "--is-ancestor", base, head])?
            .status
            .success(),
        "The retained verification checkout changed"
    );

    let runner = TokioCommandRunner;
    let types_dir = data_dir.join("types");
    let fallback = crate::projects::resolve_fallback_manifest(&profile, data_dir)?;
    let fallback_ref = fallback.as_ref().map(|(l, p)| (l.as_str(), p.as_path()));
    let policy = plan_from_repo_with_fallback(
        &runner,
        trusted.bare_dir(),
        base,
        Some(&types_dir),
        fallback_ref,
    )
    .await?;
    let snapshot = trusted.into_snapshot(head)?;
    snapshot.verify_worktree(&work, "The retained verification checkout changed")?;
    let app = policy
        .app
        .filter(|_| policy.hash == stage_hash)
        .ok_or_else(|| anyhow!("The verified browser contract changed"))?;
    validate_app(&app)?;
    Ok((work, app))
}

/// Entrypoint for `order-up-review-browser`.
/// Reads the initialization line 1 byte at a time directly from FD 0 so subsequent
/// browser command lines remain untouched on stdin for the driver.
pub async fn run_browser_target(inputs: &Path, root: &Path, data_dir: &Path) -> Result<ExitStatus> {
    let mut line = Vec::with_capacity(512);
    loop {
        let mut byte = [0u8; 1];
        // SAFETY: reading one byte at a time from stdin (fd 0) without buffering overshoot.
        let n = unsafe { libc::read(0, byte.as_mut_ptr().cast(), 1) };
        if n < 0 {
            let err = std::io::Error::last_os_error();
            if err.kind() == std::io::ErrorKind::Interrupted {
                continue;
            }
            return Err(err.into());
        }
        if n == 0 {
            break;
        }
        line.push(byte[0]);
        if byte[0] == b'\n' || line.len() > 8192 {
            break;
        }
    }
    ensure!(
        line.len() <= 8192 && line.ends_with(b"\n"),
        "Invalid browser review initialization"
    );
    let request: Value = serde_json::from_slice(&line)?;
    let (work, app) = browser_target_workspace(&request, inputs, root, data_dir).await?;
    let executable = std::env::var("ORDER_UP_BROWSER_DRIVER")
        .map_err(|_| anyhow!("ORDER_UP_BROWSER_DRIVER not set"))?;
    let app_json = serde_json::to_string(&app)?;
    // Keep the workspace lock in the verifier until the driver exits.
    // The sandbox can close inherited descriptors during startup.
    Command::new(&executable)
        .arg(&work)
        .arg("review")
        .arg(&app_json)
        .status()
        .map_err(|err| anyhow!("launch {executable} failed: {err}"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn checkout_identity_parses_all_valid_shapes() {
        assert_eq!(checkout_identity("1").unwrap(), (1, None, None));
        assert_eq!(checkout_identity("2-5").unwrap(), (2, Some(5), None));
        assert_eq!(
            checkout_identity("1-verification-3").unwrap(),
            (1, None, Some(3))
        );
        assert_eq!(
            checkout_identity("3-2-verification-4").unwrap(),
            (3, Some(2), Some(4))
        );
        assert!(checkout_identity("1-verification-1").is_err());
        assert!(checkout_identity("../1").is_err());
        assert!(checkout_identity("4").is_err());
    }

    #[test]
    fn validates_app_and_review_commands() {
        let app = json!({
            "start": ["./server"],
            "ready_url": "http://127.0.0.1:9301/ready",
            "criteria": {
                "page": [{"open": "/"}, {"expect_visible": "#name"}],
                "save": [{"open": "/"}, {"fill": "#name", "value": "order up"}, {"click": "button"}, {"expect_text": "#out", "value": "Saved"}]
            }
        });
        validate_app(&app).unwrap();

        let expected: BTreeSet<String> = ["page".into(), "save".into()].into_iter().collect();
        validate_review_command(&json!({"op": "check", "criterion": "page"}), &expected).unwrap();
        validate_review_command(
            &json!({"op": "try", "steps": [{"open": "/"}], "inspect": "#out"}),
            &expected,
        )
        .unwrap();
        assert!(
            validate_review_command(&json!({"op": "check", "criterion": "other"}), &expected)
                .is_err()
        );
        assert!(validate_review_command(
            &json!({"op": "try", "steps": [{"click": "a"}]}),
            &expected
        )
        .is_err());

        // Playwright locators (role=, text=, xpath=, chained >>, pseudo-classes) remain valid.
        let playwright_app = json!({
            "start": ["./server"],
            "ready_url": "http://127.0.0.1:9301/ready",
            "criteria": {
                "locators": [
                    {"open": "/"},
                    {"fill": "//input[@id='name']", "value": "order up"},
                    {"click": "form >> role=button[name=\"Save\"]"},
                    {"expect_text": "p:has-text(\"Saved\")", "value": "Saved"}
                ]
            }
        });
        validate_app(&playwright_app).unwrap();
        validate_review_command(
            &json!({
                "op": "try",
                "steps": [{"open": "/"}, {"click": "text=Save"}],
                "inspect": "data-testid=result"
            }),
            &expected,
        )
        .unwrap();
    }
}
