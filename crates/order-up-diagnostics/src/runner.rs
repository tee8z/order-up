//! Staged polyglot diagnostics runner with injectable `CommandRunner` (`Live R -> Test R`),
//! process-group containment on Unix, and bounded, deadlock-free subprocess streaming (`LAB-379`).

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::{Duration, Instant};

use anyhow::{bail, Context, Result};
use async_trait::async_trait;
use tokio::io::AsyncReadExt;
use tokio::process::Command;

use crate::model::{
    finalize_report, normalize_diag_path, CheckReport, CodeDiagnostic, Ecosystem, Severity, Stage,
    StageSummary, StageTarget, TestFailure, DEFAULT_MAX_ITEMS, DEFAULT_MAX_PARSE_RETAINED_BYTES,
    DEFAULT_MAX_REPORT_BYTES, DEFAULT_MAX_SUBPROCESS_BYTES, DEFAULT_TIMEOUT_SECS,
};
use crate::parsers::{go, python, rust, typescript, ParsedBucket};

/// Concrete process invocation planned for one verification stage.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommandSpec {
    pub program: String,
    pub args: Vec<String>,
    pub cwd: PathBuf,
    pub timeout: Duration,
    pub max_output_bytes: usize,
}

impl CommandSpec {
    pub fn display_argv(&self) -> Vec<String> {
        let mut argv = Vec::with_capacity(self.args.len() + 1);
        argv.push(self.program.clone());
        argv.extend(self.args.iter().cloned());
        argv
    }
}

/// Bounded output captured from one executed command.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommandOutput {
    pub exit_code: Option<i32>,
    pub timed_out: bool,
    pub stdout: String,
    pub stderr: String,
    pub truncated: bool,
    pub duration_ms: u64,
}

/// Injectable command execution boundary (`LiveCommandRunner` in production,
/// deterministic mock runner in `Test R` unit tests).
#[async_trait]
pub trait CommandRunner: Send + Sync {
    async fn run(&self, spec: &CommandSpec) -> Result<CommandOutput>;
}

/// Production `Live R` command runner: executes argv directly (no shell interpolation),
/// places each child in its own Unix process group (`process_group(0)`), enforces
/// per-stage wall-clock timeouts, terminates the ENTIRE process group on timeout so
/// leaked descendants holding pipes open cannot survive, and drains pipes concurrently
/// under a strict retained-byte cap.
#[derive(Debug, Default, Clone, Copy)]
pub struct LiveCommandRunner;

#[async_trait]
impl CommandRunner for LiveCommandRunner {
    async fn run(&self, spec: &CommandSpec) -> Result<CommandOutput> {
        let start = Instant::now();
        let mut cmd = Command::new(&spec.program);
        cmd.args(&spec.args)
            .current_dir(&spec.cwd)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);

        #[cfg(unix)]
        {
            cmd.process_group(0);
        }

        let mut child = cmd
            .spawn()
            .with_context(|| format!("spawn '{}' in {}", spec.program, spec.cwd.display()))?;
        let child_pid = child.id();
        let mut pg_guard = ProcessGroupGuard::new(child_pid);

        let stdout_pipe = child.stdout.take().context("capture child stdout")?;
        let stderr_pipe = child.stderr.take().context("capture child stderr")?;
        let max_bytes = spec.max_output_bytes;

        let io_fut = async {
            let (out_res, err_res, status_res) = tokio::join!(
                read_stream_bounded(stdout_pipe, max_bytes),
                read_stream_bounded(stderr_pipe, max_bytes),
                child.wait()
            );
            let (out_bytes, out_trunc) = out_res?;
            let (err_bytes, err_trunc) = err_res?;
            let status = status_res?;
            Ok::<_, anyhow::Error>((out_bytes, out_trunc, err_bytes, err_trunc, status))
        };

        match tokio::time::timeout(spec.timeout, io_fut).await {
            Ok(Ok((out_bytes, out_trunc, err_bytes, err_trunc, status))) => {
                pg_guard.disarm();
                let (stdout, out_utf8_trunc) =
                    decode_utf8_bounded(&out_bytes, max_bytes, out_trunc);
                let (stderr, err_utf8_trunc) =
                    decode_utf8_bounded(&err_bytes, max_bytes, err_trunc);
                Ok(CommandOutput {
                    exit_code: status.code(),
                    timed_out: false,
                    stdout,
                    stderr,
                    truncated: out_utf8_trunc || err_utf8_trunc,
                    duration_ms: u64::try_from(start.elapsed().as_millis()).unwrap_or(u64::MAX),
                })
            }
            Ok(Err(err)) => {
                finish_child_cleanup(
                    &mut pg_guard,
                    || {
                        let _ = child.start_kill();
                        child.wait()
                    },
                    Duration::from_secs(2),
                )
                .await;
                Err(err)
            }
            Err(_) => {
                finish_child_cleanup(
                    &mut pg_guard,
                    || {
                        let _ = child.start_kill();
                        child.wait()
                    },
                    Duration::from_secs(2),
                )
                .await;
                let raw_msg = format!(
                    "command '{}' timed out after {}ms",
                    spec.program,
                    spec.timeout.as_millis()
                );
                let (stderr, truncated) = decode_utf8_bounded(raw_msg.as_bytes(), max_bytes, false);
                Ok(CommandOutput {
                    exit_code: None,
                    timed_out: true,
                    stdout: String::new(),
                    stderr,
                    truncated,
                    duration_ms: u64::try_from(start.elapsed().as_millis()).unwrap_or(u64::MAX),
                })
            }
        }
    }
}

/// Terminate the owned process group, issue a non-blocking `start_kill` on the direct child,
/// and bound the reap `wait` under a single cleanup deadline so a stuck reap cannot stall return.
async fn finish_child_cleanup<F>(
    pg_guard: &mut ProcessGroupGuard,
    start_kill_and_wait: impl FnOnce() -> F,
    cleanup_deadline: Duration,
) where
    F: std::future::Future<Output = std::io::Result<std::process::ExitStatus>>,
{
    pg_guard.terminate_now();
    let wait_fut = start_kill_and_wait();
    let _ = tokio::time::timeout(cleanup_deadline, wait_fut).await;
}

struct ProcessGroupGuard {
    pid: Option<u32>,
}

impl ProcessGroupGuard {
    fn new(pid: Option<u32>) -> Self {
        Self { pid }
    }

    fn disarm(&mut self) {
        self.pid = None;
    }

    fn terminate_now(&mut self) {
        if let Some(pid) = self.pid.take() {
            terminate_process_group(Some(pid));
        }
    }
}

impl Drop for ProcessGroupGuard {
    fn drop(&mut self) {
        self.terminate_now();
    }
}

#[cfg(unix)]
fn terminate_process_group(pid_opt: Option<u32>) {
    use rustix::process::{kill_process_group, Pid, Signal};

    if let Some(raw_pid) = pid_opt {
        if let Ok(signed) = i32::try_from(raw_pid) {
            if let Some(pid) = Pid::from_raw(signed) {
                let _ = kill_process_group(pid, Signal::KILL);
            }
        }
    }
}

#[cfg(not(unix))]
fn terminate_process_group(_pid_opt: Option<u32>) {}

/// Decode captured stream bytes lossily while strictly enforcing `decoded.len() <= max_bytes`
/// on UTF-8 character boundaries (preventing 3-byte `U+FFFD` replacement expansion from
/// exceeding a small caller-supplied byte cap) and marking omitted bytes as truncated.
fn decode_utf8_bounded(raw: &[u8], max_bytes: usize, already_truncated: bool) -> (String, bool) {
    let mut decoded = String::from_utf8_lossy(raw).into_owned();
    if decoded.len() <= max_bytes {
        return (decoded, already_truncated);
    }
    let mut end = max_bytes;
    while end > 0 && !decoded.is_char_boundary(end) {
        end -= 1;
    }
    decoded.truncate(end);
    (decoded, true)
}

/// Read up to `max_bytes` from an async stream, then drain & discard remaining bytes
/// until EOF so the child process never deadlocks on a full pipe buffer.
async fn read_stream_bounded<R: AsyncReadExt + Unpin>(
    mut reader: R,
    max_bytes: usize,
) -> std::io::Result<(Vec<u8>, bool)> {
    let mut kept = Vec::new();
    let mut buf = [0u8; 16 * 1024];
    let mut truncated = false;
    loop {
        let n = reader.read(&mut buf).await?;
        if n == 0 {
            break;
        }
        if kept.len() < max_bytes {
            let room = max_bytes - kept.len();
            let take = n.min(room);
            kept.extend_from_slice(&buf[..take]);
            if take < n {
                truncated = true;
            }
        } else {
            truncated = true;
        }
    }
    Ok((kept, truncated))
}

/// Configuration for one `order-up check run` invocation.
#[derive(Debug, Clone)]
pub struct CheckRunConfig {
    pub repo_root: PathBuf,
    pub ecosystem: Option<Ecosystem>,
    pub target: StageTarget,
    pub edited_files: Vec<String>,
    pub package: Option<String>,
    pub test_filter: Option<String>,
    pub continue_on_error: bool,
    pub timeout_secs: u64,
    pub max_items: usize,
    pub max_bytes: usize,
    pub max_subprocess_bytes: usize,
    pub max_parse_retained_bytes: usize,
}

impl CheckRunConfig {
    pub fn for_repo(repo_root: impl Into<PathBuf>) -> Self {
        Self {
            repo_root: repo_root.into(),
            ecosystem: None,
            target: StageTarget::All,
            edited_files: Vec::new(),
            package: None,
            test_filter: None,
            continue_on_error: false,
            timeout_secs: DEFAULT_TIMEOUT_SECS,
            max_items: DEFAULT_MAX_ITEMS,
            max_bytes: DEFAULT_MAX_REPORT_BYTES,
            max_subprocess_bytes: DEFAULT_MAX_SUBPROCESS_BYTES,
            max_parse_retained_bytes: DEFAULT_MAX_PARSE_RETAINED_BYTES,
        }
    }
}

/// Detect present project ecosystems at `repo_root` in deterministic priority order.
pub fn detect_ecosystems(repo_root: &Path) -> Vec<Ecosystem> {
    let mut found = Vec::new();
    if repo_root.join("Cargo.toml").is_file() {
        found.push(Ecosystem::Rust);
    }
    if repo_root.join("tsconfig.json").is_file() || repo_root.join("package.json").is_file() {
        found.push(Ecosystem::TypeScript);
    }
    if repo_root.join("pyproject.toml").is_file()
        || repo_root.join("pyrightconfig.json").is_file()
        || repo_root.join("pytest.ini").is_file()
    {
        found.push(Ecosystem::Python);
    }
    if repo_root.join("go.mod").is_file() {
        found.push(Ecosystem::Go);
    }
    found
}

/// Plan the concrete command for `(ecosystem, stage)` without executing it.
/// Returns `None` when the Check stage has no applicable edited files (e.g. Python
/// `--edited-file` contains only non-`.py`/`.pyi` files so Check should not silently
/// escalate to a whole-project Pyright run).
pub fn plan_stage_command(
    ecosystem: Ecosystem,
    stage: Stage,
    config: &CheckRunConfig,
) -> Option<CommandSpec> {
    let timeout = Duration::from_secs(config.timeout_secs.max(1));
    let (program, args) = match (ecosystem, stage) {
        (Ecosystem::Rust, Stage::Check) => {
            let mut a = vec![
                "check".to_owned(),
                "--message-format=json".to_owned(),
                "--quiet".to_owned(),
            ];
            if let Some(pkg) = &config.package {
                a.push("-p".to_owned());
                a.push(pkg.clone());
            }
            ("cargo".to_owned(), a)
        }
        (Ecosystem::Rust, Stage::Compile) => {
            let mut a = vec![
                "check".to_owned(),
                "--tests".to_owned(),
                "--message-format=json".to_owned(),
                "--quiet".to_owned(),
            ];
            if let Some(pkg) = &config.package {
                a.push("-p".to_owned());
                a.push(pkg.clone());
            } else {
                a.push("--workspace".to_owned());
            }
            ("cargo".to_owned(), a)
        }
        (Ecosystem::Rust, Stage::Test) => {
            let mut a = vec!["test".to_owned(), "--quiet".to_owned()];
            if let Some(pkg) = &config.package {
                a.push("-p".to_owned());
                a.push(pkg.clone());
            }
            if let Some(filter) = &config.test_filter {
                a.push(filter.clone());
            }
            ("cargo".to_owned(), a)
        }
        (Ecosystem::TypeScript, Stage::Check | Stage::Compile) => (
            "npx".to_owned(),
            vec![
                "--no-install".to_owned(),
                "tsc".to_owned(),
                "--noEmit".to_owned(),
                "--pretty".to_owned(),
                "false".to_owned(),
            ],
        ),
        (Ecosystem::TypeScript, Stage::Test) => {
            let mut a = vec![
                "--no-install".to_owned(),
                "vitest".to_owned(),
                "run".to_owned(),
                "--reporter=json".to_owned(),
            ];
            if let Some(filter) = &config.test_filter {
                a.push(filter.clone());
            }
            ("npx".to_owned(), a)
        }
        (Ecosystem::Python, Stage::Check) => {
            let mut a = vec!["--outputjson".to_owned()];
            if !config.edited_files.is_empty() {
                let mut matched = 0usize;
                for f in &config.edited_files {
                    if f.ends_with(".py") || f.ends_with(".pyi") {
                        matched += 1;
                        if f.starts_with('-') {
                            a.push(format!("./{f}"));
                        } else {
                            a.push(f.clone());
                        }
                    }
                }
                if matched == 0 {
                    // None of the supplied edited files are Python sources/stubs; skip Check
                    // cleanly so full-project checking happens in Compile as designed.
                    return None;
                }
            }
            ("pyright".to_owned(), a)
        }
        (Ecosystem::Python, Stage::Compile) => {
            ("pyright".to_owned(), vec!["--outputjson".to_owned()])
        }
        (Ecosystem::Python, Stage::Test) => {
            let mut a = vec!["-q".to_owned(), "--tb=short".to_owned()];
            if let Some(filter) = &config.test_filter {
                // Bind expression into one argv element so pytest cannot expand `@file` response files.
                a.push(format!("-k={filter}"));
            }
            ("pytest".to_owned(), a)
        }
        (Ecosystem::Go, Stage::Check) => {
            let target = config.package.clone().unwrap_or_else(|| "./...".to_owned());
            (
                "go".to_owned(),
                vec!["vet".to_owned(), "-json".to_owned(), target],
            )
        }
        (Ecosystem::Go, Stage::Compile) => {
            let target = config.package.clone().unwrap_or_else(|| "./...".to_owned());
            ("go".to_owned(), vec!["build".to_owned(), target])
        }
        (Ecosystem::Go, Stage::Test) => {
            let mut a = vec!["test".to_owned(), "-json".to_owned()];
            if let Some(filter) = &config.test_filter {
                a.push("-run".to_owned());
                a.push(filter.clone());
            }
            a.push(config.package.clone().unwrap_or_else(|| "./...".to_owned()));
            ("go".to_owned(), a)
        }
    };

    Some(CommandSpec {
        program,
        args,
        cwd: config.repo_root.clone(),
        timeout,
        max_output_bytes: config.max_subprocess_bytes,
    })
}

/// Execute the staged check/compile/test workflow using the injected [`CommandRunner`].
pub async fn run_staged_check(
    config: &CheckRunConfig,
    runner: &dyn CommandRunner,
) -> Result<CheckReport> {
    let ecosystem = match config.ecosystem {
        Some(eco) => eco,
        None => {
            let detected = detect_ecosystems(&config.repo_root);
            match detected.as_slice() {
                [only] => *only,
                [] => bail!(
                    "could not detect ecosystem in {}; pass --ecosystem rust|ts|python|go",
                    config.repo_root.display()
                ),
                many => {
                    let names: Vec<&str> = many.iter().map(|e| e.as_str()).collect();
                    bail!(
                        "multiple ecosystems detected in {} ({}); pass --ecosystem explicitly",
                        config.repo_root.display(),
                        names.join(", ")
                    );
                }
            }
        }
    };

    let edited_set: BTreeSet<String> = config
        .edited_files
        .iter()
        .map(|f| normalize_diag_path(f, Some(&config.repo_root)))
        .collect();

    if let Some(pkg) = &config.package {
        if pkg.trim().is_empty() || pkg.starts_with('-') || pkg.starts_with('@') {
            bail!("--package must be a non-empty name not starting with '-' or '@'");
        }
    }
    if let Some(filter) = &config.test_filter {
        if filter.trim().is_empty() || filter.starts_with('-') || filter.starts_with('@') {
            bail!("--test-filter must be a non-empty pattern not starting with '-' or '@'");
        }
    }

    let mut stage_summaries = Vec::new();
    let mut all_diagnostics: Vec<CodeDiagnostic> = Vec::new();
    let mut all_failures: Vec<TestFailure> = Vec::new();
    let mut total_dropped_diags = 0usize;
    let mut total_dropped_fails = 0usize;
    let mut failed_stage: Option<Stage> = None;
    let mut any_raw_truncated = false;

    for &stage in config.target.stages() {
        let Some(spec) = plan_stage_command(ecosystem, stage, config) else {
            stage_summaries.push(StageSummary {
                stage,
                passed: true,
                exit_code: Some(0),
                timed_out: false,
                command: Vec::new(),
                duration_ms: 0,
                diagnostics_total: 0,
                test_failures_total: 0,
            });
            continue;
        };

        let output = runner.run(&spec).await?;
        any_raw_truncated |= output.truncated;

        let mut bucket = ParsedBucket::with_budget_and_edited_files(
            config.max_parse_retained_bytes,
            edited_set.clone(),
        );
        parse_stage_output_into(
            ecosystem,
            stage,
            &output,
            Some(&config.repo_root),
            &mut bucket,
        );

        // Partitioning rule for Stage::Check: when edited files are supplied, if the edited
        // files themselves have errors, focus Check strictly on those edited-file diagnostics
        // so downstream cascade errors wait for Stage::Compile after the edited file compiles.
        if stage == Stage::Check && !edited_set.is_empty() {
            bucket.retain_edited_diagnostics_if_errors();
        }

        let has_error_diag = bucket.has_error_diagnostics();
        let has_failures = bucket.dropped_test_failures > 0 || !bucket.test_failures.is_empty();
        let non_zero_exit = output.timed_out || output.exit_code != Some(0);

        if non_zero_exit && !has_error_diag && !has_failures {
            let fallback_msg = first_nonempty_excerpt(&output.stderr, &output.stdout)
                .unwrap_or_else(|| {
                    if output.timed_out {
                        format!("stage '{}' timed out", stage.as_str())
                    } else {
                        format!(
                            "stage '{}' exited with code {:?}",
                            stage.as_str(),
                            output.exit_code
                        )
                    }
                });
            if stage == Stage::Test {
                bucket.push_failure(TestFailure {
                    suite: ecosystem.as_str().to_owned(),
                    test: "<runner>".to_owned(),
                    file: None,
                    line: None,
                    message: fallback_msg,
                });
            } else {
                bucket.push_diagnostic(CodeDiagnostic {
                    file: "<runner>".to_owned(),
                    line: None,
                    col: None,
                    end_line: None,
                    end_col: None,
                    severity: Severity::Error,
                    code: output.timed_out.then(|| "TIMEOUT".to_owned()),
                    message: fallback_msg,
                    suggested_fix: None,
                    in_edited_files: false,
                    stage,
                });
            }
        }

        let stage_diags_total = bucket
            .diagnostics_len()
            .saturating_add(bucket.dropped_diagnostics);
        let stage_fails_total = bucket
            .test_failures
            .len()
            .saturating_add(bucket.dropped_test_failures);
        let stage_passed = !non_zero_exit && !has_error_diag && !has_failures;

        stage_summaries.push(StageSummary {
            stage,
            passed: stage_passed,
            exit_code: output.exit_code,
            timed_out: output.timed_out,
            command: spec.display_argv(),
            duration_ms: output.duration_ms,
            diagnostics_total: stage_diags_total,
            test_failures_total: stage_fails_total,
        });

        total_dropped_diags = total_dropped_diags.saturating_add(bucket.dropped_diagnostics);
        total_dropped_fails = total_dropped_fails.saturating_add(bucket.dropped_test_failures);
        all_diagnostics.extend(bucket.take_diagnostics());
        all_failures.extend(bucket.test_failures);

        if !stage_passed {
            if failed_stage.is_none() {
                failed_stage = Some(stage);
            }
            if !config.continue_on_error {
                break;
            }
        }
    }

    let overall_passed = failed_stage.is_none();
    Ok(finalize_report(
        ecosystem,
        overall_passed,
        failed_stage,
        stage_summaries,
        all_diagnostics,
        all_failures,
        total_dropped_diags,
        total_dropped_fails,
        &edited_set,
        any_raw_truncated,
        config.max_items,
        config.max_bytes,
    ))
}

fn parse_stage_output_into(
    ecosystem: Ecosystem,
    stage: Stage,
    output: &CommandOutput,
    repo_root: Option<&Path>,
    bucket: &mut ParsedBucket,
) {
    match (ecosystem, stage) {
        (Ecosystem::Rust, Stage::Check | Stage::Compile) => {
            rust::parse_cargo_json_into(&output.stdout, repo_root, stage, bucket);
        }
        (Ecosystem::Rust, Stage::Test) => {
            rust::parse_rust_test_output_into(&output.stdout, &output.stderr, repo_root, bucket);
        }
        (Ecosystem::TypeScript, Stage::Check | Stage::Compile) => {
            typescript::parse_tsc_output_into(
                &output.stdout,
                &output.stderr,
                repo_root,
                stage,
                bucket,
            );
        }
        (Ecosystem::TypeScript, Stage::Test) => {
            typescript::parse_js_test_json_into(&output.stdout, repo_root, bucket);
        }
        (Ecosystem::Python, Stage::Check | Stage::Compile) => {
            python::parse_pyright_json_into(&output.stdout, repo_root, stage, bucket);
        }
        (Ecosystem::Python, Stage::Test) => {
            python::parse_pytest_output_into(&output.stdout, &output.stderr, repo_root, bucket);
        }
        (Ecosystem::Go, Stage::Check | Stage::Compile) => {
            go::parse_go_vet_or_build_into(
                &output.stdout,
                &output.stderr,
                repo_root,
                stage,
                bucket,
            );
        }
        (Ecosystem::Go, Stage::Test) => {
            go::parse_go_test_json_into(&output.stdout, repo_root, bucket);
            if bucket.test_failures.is_empty()
                && bucket.dropped_test_failures == 0
                && output.exit_code != Some(0)
            {
                go::parse_go_vet_or_build_into(
                    &output.stdout,
                    &output.stderr,
                    repo_root,
                    stage,
                    bucket,
                );
            }
        }
    }
}

fn first_nonempty_excerpt(stderr: &str, stdout: &str) -> Option<String> {
    let lines: Vec<&str> = stderr
        .lines()
        .chain(stdout.lines())
        .map(str::trim)
        .filter(|l| !l.is_empty())
        .take(3)
        .collect();
    (!lines.is_empty()).then(|| lines.join(" | "))
}

#[cfg(all(test, target_os = "linux"))]
#[path = "../../test-support/process_state.rs"]
mod process_state;

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::sync::Mutex;

    struct ScriptedRunner {
        responses: Mutex<Vec<CommandOutput>>,
        seen_commands: Mutex<Vec<Vec<String>>>,
    }

    impl ScriptedRunner {
        fn new(mut responses: Vec<CommandOutput>) -> Self {
            responses.reverse();
            Self {
                responses: Mutex::new(responses),
                seen_commands: Mutex::new(Vec::new()),
            }
        }
    }

    #[async_trait]
    impl CommandRunner for ScriptedRunner {
        async fn run(&self, spec: &CommandSpec) -> Result<CommandOutput> {
            self.seen_commands.lock().unwrap().push(spec.display_argv());
            self.responses
                .lock()
                .unwrap()
                .pop()
                .ok_or_else(|| anyhow::anyhow!("unexpected extra stage invocation"))
        }
    }

    #[tokio::test]
    async fn staged_runner_focuses_check_on_edited_files_and_stops_early() {
        let cargo_json = [
            json!({
                "reason": "compiler-message",
                "message": {
                    "level": "error",
                    "message": "expected u32, found String",
                    "code": { "code": "E0308" },
                    "spans": [{ "file_name": "src/edited.rs", "line_start": 10, "column_start": 5, "is_primary": true }]
                }
            })
            .to_string(),
            json!({
                "reason": "compiler-message",
                "message": {
                    "level": "error",
                    "message": "downstream cascade error",
                    "code": { "code": "E0599" },
                    "spans": [{ "file_name": "src/downstream.rs", "line_start": 42, "column_start": 9, "is_primary": true }]
                }
            })
            .to_string(),
        ]
        .join("\n");

        let runner = ScriptedRunner::new(vec![CommandOutput {
            exit_code: Some(101),
            timed_out: false,
            stdout: cargo_json,
            stderr: String::new(),
            truncated: false,
            duration_ms: 15,
        }]);

        let mut cfg = CheckRunConfig::for_repo("/repo");
        cfg.ecosystem = Some(Ecosystem::Rust);
        cfg.edited_files = vec!["src/edited.rs".to_owned()];

        let report = run_staged_check(&cfg, &runner).await.unwrap();
        assert!(!report.passed);
        assert_eq!(report.failed_stage, Some(Stage::Check));
        assert_eq!(report.stages.len(), 1);
        assert_eq!(runner.seen_commands.lock().unwrap().len(), 1);
        assert_eq!(report.diagnostics.len(), 1);
        assert_eq!(report.diagnostics[0].file, "src/edited.rs");
        assert!(report.diagnostics[0].in_edited_files);
    }

    #[tokio::test]
    async fn python_edited_pyi_stub_passes_check_and_surfaces_downstream_error_in_compile() {
        let clean_pyright = json!({ "generalDiagnostics": [] }).to_string();
        let downstream_pyright = json!({
            "generalDiagnostics": [{
                "file": "/repo/app/consumer.py",
                "severity": "error",
                "rule": "reportArgumentType",
                "message": "downstream callsite mismatch",
                "range": { "start": { "line": 4, "character": 0 }, "end": { "line": 4, "character": 5 } }
            }]
        })
        .to_string();

        let runner = ScriptedRunner::new(vec![
            CommandOutput {
                exit_code: Some(0),
                timed_out: false,
                stdout: clean_pyright,
                stderr: String::new(),
                truncated: false,
                duration_ms: 5,
            },
            CommandOutput {
                exit_code: Some(1),
                timed_out: false,
                stdout: downstream_pyright,
                stderr: String::new(),
                truncated: false,
                duration_ms: 10,
            },
        ]);

        let mut cfg = CheckRunConfig::for_repo("/repo");
        cfg.ecosystem = Some(Ecosystem::Python);
        cfg.edited_files = vec!["app/types.pyi".to_owned()];

        let report = run_staged_check(&cfg, &runner).await.unwrap();
        let seen = runner.seen_commands.lock().unwrap();
        assert_eq!(seen.len(), 2);
        // Check ran scoped to `app/types.pyi` (not whole-project!).
        assert_eq!(seen[0], vec!["pyright", "--outputjson", "app/types.pyi"]);
        // Compile ran whole-project and caught the downstream consumer error.
        assert_eq!(seen[1], vec!["pyright", "--outputjson"]);
        assert_eq!(report.failed_stage, Some(Stage::Compile));
        assert_eq!(report.diagnostics[0].file, "app/consumer.py");
    }

    #[tokio::test]
    async fn python_non_py_edited_file_skips_check_without_running_whole_project_pyright() {
        let runner = ScriptedRunner::new(vec![CommandOutput {
            exit_code: Some(0),
            timed_out: false,
            stdout: json!({ "generalDiagnostics": [] }).to_string(),
            stderr: String::new(),
            truncated: false,
            duration_ms: 5,
        }]);
        let mut cfg = CheckRunConfig::for_repo("/repo");
        cfg.ecosystem = Some(Ecosystem::Python);
        cfg.target = StageTarget::Compile;
        cfg.edited_files = vec!["README.md".to_owned()];

        let report = run_staged_check(&cfg, &runner).await.unwrap();
        assert!(report.passed);
        let seen = runner.seen_commands.lock().unwrap();
        assert_eq!(seen.len(), 1);
        assert_eq!(seen[0], vec!["pyright", "--outputjson"]);
    }

    #[tokio::test]
    async fn staged_runner_progresses_check_compile_test_and_enforces_byte_budget() {
        let mut many_diags = Vec::new();
        for idx in 1..=30 {
            many_diags.push(
                json!({
                    "reason": "compiler-message",
                    "message": {
                        "level": "warning",
                        "message": format!("unused variable number {idx} in long diagnostic description"),
                        "code": { "code": "unused_variables" },
                        "spans": [{ "file_name": format!("src/mod_{idx}.rs"), "line_start": idx, "column_start": 1, "is_primary": true }]
                    }
                })
                .to_string(),
            );
        }

        let runner = ScriptedRunner::new(vec![
            CommandOutput {
                exit_code: Some(0),
                timed_out: false,
                stdout: many_diags.join("\n"),
                stderr: String::new(),
                truncated: false,
                duration_ms: 10,
            },
            CommandOutput {
                exit_code: Some(0),
                timed_out: false,
                stdout: String::new(),
                stderr: String::new(),
                truncated: false,
                duration_ms: 20,
            },
            CommandOutput {
                exit_code: Some(101),
                timed_out: false,
                stdout: "---- tests::boom stdout ----\nthread 'tests::boom' panicked at src/lib.rs:9:5:\nboom!\n"
                    .to_owned(),
                stderr: String::new(),
                truncated: false,
                duration_ms: 30,
            },
        ]);

        let mut cfg = CheckRunConfig::for_repo("/repo");
        cfg.ecosystem = Some(Ecosystem::Rust);
        cfg.max_bytes = 1800;

        let report = run_staged_check(&cfg, &runner).await.unwrap();
        assert!(!report.passed);
        assert_eq!(report.failed_stage, Some(Stage::Test));
        assert_eq!(report.stages.len(), 3);
        let wire_len = report.to_json_line().unwrap().len();
        assert!(
            wire_len <= 1800,
            "serialized JSON wire line {wire_len} exceeded budget 1800"
        );
        assert!(report.truncated_diagnostics > 0);
    }

    #[tokio::test]
    async fn rejects_flag_like_and_response_file_filters_and_binds_pytest_k_in_one_arg() {
        let runner = ScriptedRunner::new(vec![]);
        let mut cfg = CheckRunConfig::for_repo("/repo");
        cfg.ecosystem = Some(Ecosystem::Python);

        cfg.package = Some("--manifest-path".to_owned());
        assert!(run_staged_check(&cfg, &runner).await.is_err());

        cfg.package = None;
        cfg.test_filter = Some("--nocapture".to_owned());
        assert!(run_staged_check(&cfg, &runner).await.is_err());

        // Pytest response-file `@args.txt` expansion must be rejected!
        cfg.test_filter = Some("@evil_args.txt".to_owned());
        assert!(run_staged_check(&cfg, &runner).await.is_err());

        // Safe filter binds `-k=<expr>` into a single argv element.
        cfg.test_filter = Some("test_nodes".to_owned());
        let spec = plan_stage_command(Ecosystem::Python, Stage::Test, &cfg).unwrap();
        assert_eq!(spec.args, vec!["-q", "--tb=short", "-k=test_nodes"]);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn live_runner_timeout_kills_process_group_when_parent_exits_and_descendant_holds_pipe() {
        use rustix::process::{test_kill_process, Pid};

        let dir = tempfile::tempdir().unwrap();
        let pid_file = dir.path().join("desc.pid");
        // Parent spawns `sleep 30` inheriting stdout, records descendant PID, then exits immediately.
        let script = format!("sleep 30 &\necho $! > '{}'\nexit 0\n", pid_file.display());
        let spec = CommandSpec {
            program: "sh".to_owned(),
            args: vec!["-c".to_owned(), script],
            cwd: dir.path().to_path_buf(),
            timeout: Duration::from_millis(500),
            max_output_bytes: 4096,
        };

        let start = Instant::now();
        let out = LiveCommandRunner.run(&spec).await.unwrap();
        let elapsed = start.elapsed();

        assert!(out.timed_out, "expected timeout while descendant held pipe");
        assert!(
            elapsed < Duration::from_secs(4),
            "runner did not return promptly after timeout: {elapsed:?}"
        );

        let desc_pid_num: i32 = std::fs::read_to_string(&pid_file)
            .expect("descendant pid file written")
            .trim()
            .parse()
            .expect("valid pid");
        let desc_pid = Pid::from_raw(desc_pid_num).unwrap();
        // Allow time for the descendant to exit after SIGKILL.
        let mut dead = false;
        for _ in 0..20 {
            if test_kill_process(desc_pid) == Err(rustix::io::Errno::SRCH) {
                dead = true;
                break;
            }
            #[cfg(target_os = "linux")]
            if process_state::is_zombie(desc_pid_num as u32) {
                dead = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        assert!(
            dead,
            "descendant process {desc_pid_num} survived process-group kill on timeout"
        );
    }

    #[tokio::test]
    async fn read_stream_bounded_drains_and_marks_truncation_without_overflow() {
        let big = vec![b'a'; 50_000];
        let (kept, truncated) = read_stream_bounded(&big[..], 1024).await.unwrap();
        assert_eq!(kept.len(), 1024);
        assert!(truncated);
    }

    #[tokio::test]
    async fn cleanup_bounds_delayed_reap_after_nonblocking_start_kill() {
        let mut pg_guard = ProcessGroupGuard::new(None);
        let mut killed = false;
        let start = Instant::now();
        finish_child_cleanup(
            &mut pg_guard,
            || {
                killed = true;
                async {
                    tokio::time::sleep(Duration::from_secs(30)).await;
                    Err(std::io::Error::other("never reached"))
                }
            },
            Duration::from_millis(80),
        )
        .await;
        let elapsed = start.elapsed();
        assert!(killed, "non-blocking start_kill must run before wait");
        assert!(
            elapsed < Duration::from_secs(1),
            "cleanup exceeded bounded deadline on delayed reap: {elapsed:?}"
        );
    }

    #[tokio::test]
    async fn check_prioritizes_edited_file_error_under_tight_parse_budget_in_both_orders() {
        let downstream = serde_json::json!({
            "reason": "compiler-message",
            "message": {
                "level": "error",
                "message": "downstream cascade error",
                "code": { "code": "E0308" },
                "spans": [{
                    "file_name": "crates/app/src/downstream.rs",
                    "line_start": 40,
                    "column_start": 5,
                    "is_primary": true
                }]
            }
        })
        .to_string();
        let edited = serde_json::json!({
            "reason": "compiler-message",
            "message": {
                "level": "error",
                "message": "root syntax error in edited file",
                "code": { "code": "E0425" },
                "spans": [{
                    "file_name": "crates/app/src/edited.rs",
                    "line_start": 7,
                    "column_start": 3,
                    "is_primary": true
                }]
            }
        })
        .to_string();

        // Determine the exact single-diagnostic cost so the budget holds only ONE diagnostic.
        let mut probe = ParsedBucket::default();
        crate::parsers::rust::parse_cargo_json_into(&edited, None, Stage::Check, &mut probe);
        let single_cost = probe.retained_bytes();
        let tight_budget = single_cost + 16;

        for (label, stdout) in [
            (
                "downstream_then_edited",
                format!("{downstream}\n{edited}\n"),
            ),
            (
                "edited_then_downstream",
                format!("{edited}\n{downstream}\n"),
            ),
        ] {
            let runner = ScriptedRunner::new(vec![CommandOutput {
                exit_code: Some(101),
                timed_out: false,
                stdout,
                stderr: String::new(),
                truncated: false,
                duration_ms: 10,
            }]);
            let mut cfg = CheckRunConfig::for_repo("/repo");
            cfg.ecosystem = Some(Ecosystem::Rust);
            cfg.edited_files = vec!["crates/app/src/edited.rs".to_owned()];
            cfg.max_parse_retained_bytes = tight_budget;

            let report = run_staged_check(&cfg, &runner).await.unwrap();
            assert!(!report.passed, "{label}: expected failure");
            assert_eq!(report.failed_stage, Some(Stage::Check), "{label}");
            assert_eq!(report.diagnostics.len(), 1, "{label}");
            assert_eq!(
                report.diagnostics[0].file, "crates/app/src/edited.rs",
                "{label}: edited-file error must win admission over downstream error"
            );
            assert!(report.diagnostics[0].in_edited_files, "{label}");
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn live_runner_honors_zero_and_one_byte_output_caps_and_marks_truncation() {
        let dir = tempfile::tempdir().unwrap();
        for (cap, expected_stdout) in [(0usize, ""), (1usize, "h")] {
            let spec = CommandSpec {
                program: "sh".to_owned(),
                args: vec!["-c".to_owned(), "printf 'hello world'".to_owned()],
                cwd: dir.path().to_path_buf(),
                timeout: Duration::from_secs(5),
                max_output_bytes: cap,
            };
            let out = LiveCommandRunner.run(&spec).await.unwrap();
            assert_eq!(out.exit_code, Some(0), "cap={cap}");
            assert!(!out.timed_out, "cap={cap}");
            assert_eq!(out.stdout, expected_stdout, "cap={cap}");
            assert!(out.truncated, "cap={cap} must set truncated=true");
        }

        // Invalid UTF-8 byte (0xFF -> 3-byte U+FFFD) and split 2-byte UTF-8 (`é` = 0xC3 0xA9)
        // must never expand decoded stdout or stderr past `max_output_bytes = 1`.
        for (label, script) in [
            ("stdout_invalid_utf8", "printf '\\377'"),
            ("stderr_invalid_utf8", "printf '\\377' >&2"),
            ("stdout_split_multibyte", "printf '\\303\\251'"),
            ("stderr_split_multibyte", "printf '\\303\\251' >&2"),
        ] {
            let spec = CommandSpec {
                program: "sh".to_owned(),
                args: vec!["-c".to_owned(), script.to_owned()],
                cwd: dir.path().to_path_buf(),
                timeout: Duration::from_secs(5),
                max_output_bytes: 1,
            };
            let out = LiveCommandRunner.run(&spec).await.unwrap();
            assert_eq!(out.exit_code, Some(0), "{label}");
            assert!(
                out.stdout.len() <= 1,
                "{label}: stdout len {} exceeded cap 1: {:?}",
                out.stdout.len(),
                out.stdout
            );
            assert!(
                out.stderr.len() <= 1,
                "{label}: stderr len {} exceeded cap 1: {:?}",
                out.stderr.len(),
                out.stderr
            );
            assert!(
                out.truncated,
                "{label}: omitted replacement/split UTF-8 must mark truncated=true"
            );
        }

        // Timeout stderr must also strictly honor 0- and 1-byte output caps.
        for cap in [0usize, 1usize] {
            let spec = CommandSpec {
                program: "sh".to_owned(),
                args: vec!["-c".to_owned(), "sleep 5".to_owned()],
                cwd: dir.path().to_path_buf(),
                timeout: Duration::from_millis(80),
                max_output_bytes: cap,
            };
            let out = LiveCommandRunner.run(&spec).await.unwrap();
            assert!(out.timed_out, "timeout cap={cap}");
            assert!(
                out.stderr.len() <= cap,
                "timeout cap={cap}: stderr len {} exceeded cap: {:?}",
                out.stderr.len(),
                out.stderr
            );
            assert!(out.truncated, "timeout cap={cap} must set truncated=true");
        }
    }
}
