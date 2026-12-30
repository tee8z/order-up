//! CLI integration tests for budgeted in-loop `order-up eval` (`LAB-381`).

use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use order_up_controller::benchmark::spec::LoadedSuite;
use serde_json::{json, Value};
use tempfile::TempDir;

fn workspace_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("crates/")
        .parent()
        .expect("workspace root")
        .to_path_buf()
}

fn order_up_bin() -> &'static str {
    env!("CARGO_BIN_EXE_order-up")
}

fn fixture_git(repo: &Path, args: &[&str]) -> String {
    let output = Command::new("git")
        .current_dir(repo)
        .env_clear()
        .env("PATH", std::env::var_os("PATH").unwrap_or_default())
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .args([
            "-c",
            "core.hooksPath=/dev/null",
            "-c",
            "commit.gpgsign=false",
            "-c",
            "user.name=Eval Fixture",
            "-c",
            "user.email=eval-fixture@example.invalid",
        ])
        .args(args)
        .output()
        .expect("run git in eval fixture");
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout).expect("UTF-8 git output")
}

fn code_intel_suite_inputs(root: &Path, temp: &TempDir, use_history: bool) -> (PathBuf, PathBuf) {
    let shipped = root.join("benchmarks/code-intel-ab");
    let suite = LoadedSuite::load(&shipped, None).expect("load code-intel-ab suite");
    assert_eq!(suite.tasks.len(), 3);
    assert_eq!(suite.spec.profiles.len(), 4);
    assert!(
        suite.spec.profiles.iter().any(|p| p.code_intel_mcp)
            && suite.spec.profiles.iter().any(|p| !p.code_intel_mcp),
        "code-intel-ab suite must pair code_intel_mcp false and true profiles"
    );
    // Stall tests need a small checkout so fetching history cannot consume their wall budget.
    if use_history && root.join(".git").exists() {
        let is_shallow = Command::new("git")
            .current_dir(root)
            .args(["rev-parse", "--is-shallow-repository"])
            .output()
            .ok()
            .is_some_and(|o| String::from_utf8_lossy(&o.stdout).trim() == "true");
        let all_pins_present = suite
            .tasks
            .iter()
            .flat_map(|t| t.starting_refs.values())
            .all(|sha| {
                Command::new("git")
                    .current_dir(root)
                    .args(["cat-file", "-e", &format!("{sha}^{{commit}}")])
                    .output()
                    .expect("check git commit")
                    .status
                    .success()
            });
        if !is_shallow {
            assert!(
                all_pins_present,
                "shipped benchmarks/code-intel-ab pins must resolve directly in a non-shallow checkout"
            );
            return (shipped, root.to_path_buf());
        }
        if all_pins_present {
            return (shipped, root.to_path_buf());
        }
    }

    let repo = temp.path().join("repo");
    fs::create_dir(&repo).unwrap();
    fixture_git(&repo, &["init", "--quiet"]);
    fs::copy(root.join(".order-up.toml"), repo.join(".order-up.toml")).unwrap();
    fixture_git(&repo, &["add", ".order-up.toml"]);
    fixture_git(&repo, &["commit", "--quiet", "-m", "Add stage manifest"]);
    let head = fixture_git(&repo, &["rev-parse", "HEAD"]);

    let suite_dir = temp.path().join(&suite.spec.slug);
    fs::create_dir_all(suite_dir.join("tasks")).unwrap();
    fs::copy(&suite.suite_path, suite_dir.join("suite.yaml")).unwrap();
    for task in suite.tasks {
        let rel = format!("tasks/{}.yaml", task.slug);
        let mut content = fs::read_to_string(shipped.join(&rel)).unwrap();
        for sha in task.starting_refs.values() {
            content = content.replace(sha, head.trim());
        }
        fs::write(suite_dir.join(rel), content).unwrap();
    }
    (suite_dir, repo)
}

#[test]
fn eval_cli_dry_run_and_paired_ab_from_report_respect_wire_budget() {
    let root = workspace_root();
    let temp = TempDir::new().unwrap();
    let (suite_dir, repo) = code_intel_suite_inputs(&root, &temp, true);
    let agents_cfg = root.join("kitchen/agents.toml");
    let prompts_dir = root.join("kitchen/prompts");
    let types_dir = root.join("kitchen/types");

    // 1. Dry-run `order-up eval run` on code-intel-ab suite with tight trial cap.
    let dry_run = Command::new(order_up_bin())
        .args([
            "eval",
            "run",
            "--suite",
            suite_dir.to_str().unwrap(),
            "--repo",
            repo.to_str().unwrap(),
            "--agents-config",
            agents_cfg.to_str().unwrap(),
            "--prompts-dir",
            prompts_dir.to_str().unwrap(),
            "--types-dir",
            types_dir.to_str().unwrap(),
            "--profile",
            "claude-code-intel",
            "--max-trials",
            "2",
            "--max-tokens",
            "50000",
            "--max-cost-usd",
            "1.50",
            "--max-wall-secs",
            "300",
            "--dry-run",
            "--json",
        ])
        .output()
        .expect("run order-up eval run --dry-run");
    assert!(
        dry_run.status.success(),
        "stderr={}",
        String::from_utf8_lossy(&dry_run.stderr)
    );
    let dry_json: Value = serde_json::from_slice(&dry_run.stdout).expect("valid dry-run JSON");
    assert_eq!(dry_json["suite_slug"], "code-intel-ab");
    assert_eq!(dry_json["verdict"], "inconclusive");
    assert_eq!(dry_json["trials_planned"], 2);

    // 2. Dry-run `order-up eval ab` pairing baseline vs code-intel.
    let ab_dry = Command::new(order_up_bin())
        .args([
            "eval",
            "ab",
            "--suite",
            suite_dir.to_str().unwrap(),
            "--repo",
            repo.to_str().unwrap(),
            "--agents-config",
            agents_cfg.to_str().unwrap(),
            "--prompts-dir",
            prompts_dir.to_str().unwrap(),
            "--types-dir",
            types_dir.to_str().unwrap(),
            "--baseline",
            "claude-baseline",
            "--challenger",
            "claude-code-intel",
            "--dry-run",
            "--json",
        ])
        .output()
        .expect("run order-up eval ab --dry-run");
    assert!(
        ab_dry.status.success(),
        "stderr={}",
        String::from_utf8_lossy(&ab_dry.stderr)
    );
    let ab_dry_json: Value = serde_json::from_slice(&ab_dry.stdout).expect("valid ab dry-run JSON");
    assert_eq!(ab_dry_json["suite_slug"], "code-intel-ab");
    assert_eq!(ab_dry_json["trials_planned"], 6);

    // 3. Offline `order-up eval ab --from-report` with exact `--max-bytes` enforcement.
    let report_path = temp.path().join("ab-report.json");
    let base_sha = "a".repeat(40);
    let zero_tok = json!({
        "input_tokens": 0, "output_tokens": 0, "cache_read_tokens": 0,
        "cache_write_tokens": 0, "total_tokens": 0, "cost_usd": 0.0
    });
    let baseline_summary = json!({
        "profile_id": "claude-baseline",
        "topology": "solo",
        "review_mode": "none",
        "code_intel_mcp": false,
        "coder": { "provider": "claude", "model": "claude-sonnet-5" },
        "prompt_version": "implement-v2",
        "trials_total": 1,
        "overall_passes": 0,
        "verified_passes": 0,
        "review_passes": 0,
        "pass_rate": 0.0,
        "verification_pass_rate": 0.0,
        "needs_owner_count": 0,
        "no_changes_count": 0,
        "integrity_violations_count": 0,
        "errors_count": 0,
        "total_attempts": 2,
        "mean_attempts": 2.0,
        "mean_coding_ms": 20000,
        "mean_verification_ms": 5000,
        "p50_verification_ms": 5000,
        "mean_review_ms": 0,
        "mean_total_ms": 25000,
        "coder_tokens": { "input_tokens": 15000, "output_tokens": 5000, "cache_read_tokens": 0, "cache_write_tokens": 0, "total_tokens": 20000, "cost_usd": 0.25 },
        "recon_calls": 0,
        "recon_elapsed_ms": 0,
        "recon_tokens": zero_tok,
        "advisor_calls": 0,
        "advisor_elapsed_ms": 0,
        "advisor_tokens": zero_tok,
        "advisor_retry_interventions": 0,
        "advisor_unstuck_retries": 0,
        "review_verdicts": {},
        "review_findings_total": 0,
        "review_repeat_violations": 0,
        "review_deterministic_candidates": 0,
        "review_tokens": zero_tok
    });
    let challenger_summary = json!({
        "profile_id": "claude-code-intel",
        "topology": "solo",
        "review_mode": "none",
        "code_intel_mcp": true,
        "coder": { "provider": "claude", "model": "claude-sonnet-5" },
        "prompt_version": "implement-v2",
        "trials_total": 1,
        "overall_passes": 1,
        "verified_passes": 1,
        "review_passes": 0,
        "pass_rate": 1.0,
        "verification_pass_rate": 1.0,
        "needs_owner_count": 0,
        "no_changes_count": 0,
        "integrity_violations_count": 0,
        "errors_count": 0,
        "total_attempts": 1,
        "mean_attempts": 1.0,
        "mean_coding_ms": 10000,
        "mean_verification_ms": 5000,
        "p50_verification_ms": 5000,
        "mean_review_ms": 0,
        "mean_total_ms": 15000,
        "coder_tokens": { "input_tokens": 8000, "output_tokens": 2000, "cache_read_tokens": 0, "cache_write_tokens": 0, "total_tokens": 10000, "cost_usd": 0.12 },
        "recon_calls": 0,
        "recon_elapsed_ms": 0,
        "recon_tokens": zero_tok,
        "advisor_calls": 0,
        "advisor_elapsed_ms": 0,
        "advisor_tokens": zero_tok,
        "advisor_retry_interventions": 0,
        "advisor_unstuck_retries": 0,
        "review_verdicts": {},
        "review_findings_total": 0,
        "review_repeat_violations": 0,
        "review_deterministic_candidates": 0,
        "review_tokens": zero_tok
    });
    let trials = json!([
        {
            "task": "gate-nix-wrapper-detection",
            "profile": "claude-baseline",
            "topology": "solo",
            "repeat": 1,
            "base_sha": base_sha,
            "status": "failed_verification",
            "attempts": [{
                "attempt": 1,
                "coding_elapsed_ms": 20000,
                "coder_tokens": { "input_tokens": 15000, "output_tokens": 5000, "cache_read_tokens": 0, "cache_write_tokens": 0, "total_tokens": 20000, "cost_usd": 0.25 },
                "verification_elapsed_ms": 5000,
                "outcome": "verification_failed",
                "failed_stage": "test",
                "detail": "test_wrapper failed",
                "advisor_intervened_before": false
            }],
            "advisor_unstuck_retry": false,
            "total_elapsed_ms": 25000
        },
        {
            "task": "gate-nix-wrapper-detection",
            "profile": "claude-code-intel",
            "topology": "solo",
            "repeat": 1,
            "base_sha": base_sha,
            "status": "passed",
            "attempts": [{
                "attempt": 1,
                "coding_elapsed_ms": 10000,
                "coder_tokens": { "input_tokens": 8000, "output_tokens": 2000, "cache_read_tokens": 0, "cache_write_tokens": 0, "total_tokens": 10000, "cost_usd": 0.12 },
                "verification_elapsed_ms": 5000,
                "outcome": "verified",
                "advisor_intervened_before": false
            }],
            "advisor_unstuck_retry": false,
            "total_elapsed_ms": 15000
        }
    ]);
    let fake_report = json!({
        "report_version": 1,
        "suite_slug": "code-intel-ab",
        "suite_name": "Code Intel MCP Paired A/B Suite",
        "verifier_phase": "verification",
        "run_review": false,
        "max_attempts": 2,
        "repeats": 1,
        "summaries": [baseline_summary, challenger_summary],
        "trials": trials
    });
    fs::write(&report_path, serde_json::to_vec(&fake_report).unwrap()).unwrap();

    let ab_out = Command::new(order_up_bin())
        .args([
            "eval",
            "ab",
            "--from-report",
            report_path.to_str().unwrap(),
            "--baseline",
            "claude-baseline",
            "--challenger",
            "claude-code-intel",
            "--max-bytes",
            "4096",
            "--json",
        ])
        .output()
        .expect("run order-up eval ab --from-report");
    assert!(
        ab_out.status.success(),
        "stderr={}",
        String::from_utf8_lossy(&ab_out.stderr)
    );
    assert!(
        ab_out.stdout.len() <= 4096,
        "stdout {} exceeded 4096 bytes",
        ab_out.stdout.len()
    );
    let ab_json: Value = serde_json::from_slice(&ab_out.stdout).expect("valid ab JSON");
    assert_eq!(ab_json["verdict"], "pass");
    assert_eq!(ab_json["ab_comparison"]["recommendation"], "adopt");
    assert_eq!(ab_json["ab_comparison"]["wins"], 1);
    assert_eq!(ab_json["ab_comparison"]["challenger_code_intel_mcp"], true);
    assert_eq!(ab_json["ab_comparison"]["baseline_code_intel_mcp"], false);

    // 4. Tight 512-byte cap still produces valid bounded JSON on stdout.
    let tight_out = Command::new(order_up_bin())
        .args([
            "eval",
            "ab",
            "--from-report",
            report_path.to_str().unwrap(),
            "--baseline",
            "claude-baseline",
            "--challenger",
            "claude-code-intel",
            "--max-bytes",
            "512",
            "--json",
        ])
        .output()
        .expect("run tight cap");
    assert!(tight_out.status.success());
    assert!(
        tight_out.stdout.len() <= 512,
        "stdout {} exceeded 512 bytes",
        tight_out.stdout.len()
    );
    let _: Value = serde_json::from_slice(&tight_out.stdout).expect("valid tight JSON");
}

#[cfg(unix)]
#[test]
fn eval_cli_ab_from_report_rejects_fifo_and_dir_promptly() {
    let dir = TempDir::new().unwrap();
    let fifo = dir.path().join("no_writer.pipe");
    let status = Command::new("mkfifo").arg(&fifo).status().unwrap();
    assert!(status.success());

    for target in [fifo.as_path(), dir.path(), Path::new("/dev/null")] {
        let mut child = Command::new(order_up_bin())
            .args([
                "eval",
                "ab",
                "--from-report",
                target.to_str().unwrap(),
                "--baseline",
                "a",
                "--challenger",
                "b",
            ])
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn eval ab");
        let start = Instant::now();
        let exit = loop {
            if let Some(st) = child.try_wait().unwrap() {
                break st;
            }
            if start.elapsed() > Duration::from_secs(3) {
                let _ = child.kill();
                let _ = child.wait();
                panic!("order-up eval ab blocked on {}", target.display());
            }
            std::thread::sleep(Duration::from_millis(20));
        };
        assert!(
            !exit.success(),
            "expected failure on special file {}",
            target.display()
        );
    }
}

#[cfg(unix)]
#[test]
fn eval_cli_run_exits_promptly_when_git_preflight_stalls_under_max_wall() {
    use std::os::unix::fs::PermissionsExt;

    let tmp = TempDir::new().unwrap();
    let fake_bin = tmp.path().join("bin");
    fs::create_dir_all(&fake_bin).unwrap();
    let fake_git = fake_bin.join("git");
    fs::write(&fake_git, "#!/bin/sh\nexec sleep 30\n").unwrap();
    fs::set_permissions(&fake_git, fs::Permissions::from_mode(0o755)).unwrap();

    let root = workspace_root();
    let (suite, repo) = code_intel_suite_inputs(&root, &tmp, false);
    let prompts = root.join("kitchen/prompts");
    let orig_path = std::env::var("PATH").unwrap_or_default();
    let test_path = format!("{}:{orig_path}", fake_bin.display());

    let mut child = Command::new(order_up_bin())
        .env("PATH", test_path)
        .args([
            "eval",
            "run",
            "--suite",
            suite.to_str().unwrap(),
            "--repo",
            repo.to_str().unwrap(),
            "--prompts-dir",
            prompts.to_str().unwrap(),
            "--paseo-bin",
            "/bin/true",
            "--verifier-bin",
            "/bin/true",
            "--max-wall-secs",
            "1",
            "--json",
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn order-up eval run with stalled git");

    let start = Instant::now();
    let status = loop {
        if let Some(st) = child.try_wait().unwrap() {
            break st;
        }
        if start.elapsed() > Duration::from_secs(6) {
            let _ = child.kill();
            let _ = child.wait();
            panic!("order-up eval run hung after max-wall preflight timeout");
        }
        std::thread::sleep(Duration::from_millis(50));
    };
    let out = child.wait_with_output().unwrap();
    assert!(
        status.success(),
        "eval run should exit cleanly with structured wall_time report, stderr={}",
        String::from_utf8_lossy(&out.stderr)
    );
    let parsed: Value = serde_json::from_slice(&out.stdout).unwrap_or_else(|e| {
        panic!(
            "expected valid JSON on stdout ({e}), stdout={} stderr={}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        )
    });
    assert_eq!(
        parsed["verdict"], "budget_exceeded",
        "{}",
        parsed["reasons"]
    );
    assert_eq!(parsed["budget_stop_reason"], "wall_time");
}

#[cfg(unix)]
#[test]
fn eval_cli_run_exits_promptly_when_checkout_git_fetch_stalls_under_max_wall() {
    use std::os::unix::fs::PermissionsExt;

    let real_git_out = Command::new("which")
        .arg("git")
        .output()
        .expect("locate real git");
    assert!(real_git_out.status.success());
    let real_git = String::from_utf8_lossy(&real_git_out.stdout)
        .trim()
        .to_owned();

    let tmp = TempDir::new().unwrap();
    let fake_bin = tmp.path().join("bin");
    fs::create_dir_all(&fake_bin).unwrap();
    let fake_git = fake_bin.join("git");
    // Forward `rev-parse` (and `init`) to real git so preflight pin verification SUCCEEDS,
    // then stall the subsequent session checkout `git fetch` to prove cancellable async
    // checkout kills the hung child and exits the CLI promptly under `--max-wall-secs 1`.
    let script = format!(
        r#"#!/bin/sh
for arg in "$@"; do
  if [ "$arg" = fetch ]; then
    : > "${{0%/*}}/../fetch-started"
    exec sleep 30
  fi
done
exec "{real_git}" "$@"
"#
    );
    fs::write(&fake_git, script).unwrap();
    fs::set_permissions(&fake_git, fs::Permissions::from_mode(0o755)).unwrap();

    let root = workspace_root();
    let (suite, repo) = code_intel_suite_inputs(&root, &tmp, false);
    let prompts = root.join("kitchen/prompts");
    let types = root.join("kitchen/types");
    let orig_path = std::env::var("PATH").unwrap_or_default();
    let test_path = format!("{}:{orig_path}", fake_bin.display());

    let mut child = Command::new(order_up_bin())
        .env("PATH", test_path)
        .args([
            "eval",
            "run",
            "--suite",
            suite.to_str().unwrap(),
            "--repo",
            repo.to_str().unwrap(),
            "--prompts-dir",
            prompts.to_str().unwrap(),
            "--types-dir",
            types.to_str().unwrap(),
            "--task",
            "verifier-backup-tempdir-isolation",
            "--profile",
            "claude-baseline",
            "--paseo-bin",
            "/bin/true",
            "--verifier-bin",
            "/bin/true",
            "--max-wall-secs",
            "1",
            "--json",
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn order-up eval run with stalled checkout fetch");

    let start = Instant::now();
    let status = loop {
        if let Some(st) = child.try_wait().unwrap() {
            break st;
        }
        if start.elapsed() > Duration::from_secs(7) {
            let _ = child.kill();
            let _ = child.wait();
            panic!("order-up eval run hung when session checkout git fetch stalled");
        }
        std::thread::sleep(Duration::from_millis(50));
    };
    let out = child.wait_with_output().unwrap();
    assert!(
        status.success(),
        "eval run should exit cleanly with structured wall_time report, stderr={}",
        String::from_utf8_lossy(&out.stderr)
    );
    let parsed: Value = serde_json::from_slice(&out.stdout).unwrap_or_else(|e| {
        panic!(
            "expected valid JSON on stdout ({e}), stdout={} stderr={}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        )
    });
    assert_eq!(
        parsed["verdict"], "budget_exceeded",
        "{}",
        parsed["reasons"]
    );
    assert_eq!(parsed["budget_stop_reason"], "wall_time");
    assert!(
        tmp.path().join("fetch-started").exists(),
        "timed out before git fetch: {}",
        parsed["reasons"]
    );
}

#[cfg(unix)]
#[test]
fn eval_cli_run_exits_and_archives_agent_when_candidate_git_add_stalls_under_max_wall() {
    use std::os::unix::fs::PermissionsExt;

    let real_git_out = Command::new("which")
        .arg("git")
        .output()
        .expect("locate real git");
    assert!(real_git_out.status.success());
    let real_git = String::from_utf8_lossy(&real_git_out.stdout)
        .trim()
        .to_owned();

    let tmp = TempDir::new().unwrap();
    let fake_bin = tmp.path().join("bin");
    fs::create_dir_all(&fake_bin).unwrap();
    let archive_log = tmp.path().join("archived.log");
    let add_marker = tmp.path().join("add-started");
    let agent_uuid = "11111111-1111-1111-1111-111111111111";

    // This test targets candidate staging, not Git checkout latency. Prepare
    // a clean, detached fixture before the CLI starts its one-second clock.
    // The runner still verifies the copied HEAD with real Git.
    let root = workspace_root();
    let (suite, repo) = code_intel_suite_inputs(&root, &tmp, false);
    fixture_git(&repo, &["checkout", "--quiet", "--detach", "HEAD"]);
    let fake_git = fake_bin.join("git");
    let git_script = format!(
        r#"#!/bin/sh
set -eu
intercept() {{
  while [ "$1" = -c ]; do shift 2; done
  case "$1" in
    init|checkout|update-ref|clean)
      # The one-commit fixture already has a clean checkout and no FETCH_HEAD.
      exit 0
      ;;
    fetch)
      while [ "$1" != -- ]; do shift; done
      [ "$#" -eq 3 ] || exit 1
      exec cp -R "$2/." .
      ;;
    add)
      [ "$2" = --all ] || exit 1
      : > "${{0%/*}}/../add-started"
      exec sleep 30
      ;;
  esac
}}
intercept "$@"
exec "{real_git}" "$@"
"#
    );
    fs::write(&fake_git, git_script).unwrap();
    fs::set_permissions(&fake_git, fs::Permissions::from_mode(0o755)).unwrap();

    // Fake `paseo` launches a mock coder that returns `agent_uuid`, reports `idle`, returns
    // logs, and records `archive <id>` calls into `archive_log`.
    let fake_paseo = fake_bin.join("paseo");
    let paseo_script = format!(
        r#"#!/bin/sh
cmd="$1"
sub="$2"
case "$cmd" in
  run)
    printf '{{"agentId":"{agent_uuid}"}}\n'
    ;;
  agent)
    case "$sub" in
      inspect)
        printf '{{"Id":"{agent_uuid}","Status":"idle","Provider":"claude","Model":"claude-sonnet-5","Cwd":"/tmp","Archived":false,"PendingPermissions":[]}}\n'
        ;;
      logs)
        printf '{{"agentId":"{agent_uuid}","items":[{{"type":"assistant_message","text":"Done","usage":{{"input_tokens":100,"output_tokens":50,"total_tokens":150,"cost_usd":0.01}}}}]}}\n'
        ;;
      stop)
        printf '{{}}\n'
        ;;
      *)
        printf '[]\n'
        ;;
    esac
    ;;
  archive)
    printf '%s\n' "$2" >> "{archive_log}"
    printf '{{}}\n'
    ;;
  workspace)
    case "$sub" in
      create)
        shift 2
        ws_path=""
        ws_title=""
        ws_bg="false"
        while [ "$#" -gt 0 ]; do
          case "$1" in
            --path) ws_path="$2"; shift 2 ;;
            --title) ws_title="$2"; shift 2 ;;
            --background) ws_bg="true"; shift ;;
            *) shift ;;
          esac
        done
        printf '{{"workspaceId":"wks_eval_bg","cwd":"%s","name":"%s","background":%s}}\n' "$ws_path" "$ws_title" "$ws_bg"
        ;;
      archive)
        printf '{{}}\n'
        ;;
      *)
        printf '[]\n'
        ;;
    esac
    ;;
  ls)
    printf '[]\n'
    ;;
  *)
    printf '[]\n'
    ;;
esac
"#,
        archive_log = archive_log.display(),
    );
    fs::write(&fake_paseo, paseo_script).unwrap();
    fs::set_permissions(&fake_paseo, fs::Permissions::from_mode(0o755)).unwrap();

    let prompts = root.join("kitchen/prompts");
    let types = root.join("kitchen/types");
    let orig_path = std::env::var("PATH").unwrap_or_default();
    let test_path = format!("{}:{orig_path}", fake_bin.display());
    let fake_home = tmp.path().join("home");
    fs::create_dir_all(&fake_home).unwrap();

    let mut child = Command::new(order_up_bin())
        .env("PATH", test_path)
        .env("HOME", &fake_home)
        .env_remove("CODEX_HOME")
        .env_remove("CLAUDE_CONFIG_DIR")
        .args([
            "eval",
            "run",
            "--suite",
            suite.to_str().unwrap(),
            "--repo",
            repo.to_str().unwrap(),
            "--prompts-dir",
            prompts.to_str().unwrap(),
            "--types-dir",
            types.to_str().unwrap(),
            "--task",
            "verifier-backup-tempdir-isolation",
            "--profile",
            "claude-baseline",
            "--paseo-bin",
            fake_paseo.to_str().unwrap(),
            "--verifier-bin",
            "/bin/true",
            "--max-wall-secs",
            "1",
            "--json",
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn order-up eval run with stalled git add");

    let start = Instant::now();
    let status = loop {
        if let Some(st) = child.try_wait().unwrap() {
            break st;
        }
        if start.elapsed() > Duration::from_secs(7) {
            let _ = child.kill();
            let _ = child.wait();
            panic!("order-up eval run hung when candidate collection git add stalled");
        }
        std::thread::sleep(Duration::from_millis(50));
    };
    let out = child.wait_with_output().unwrap();
    assert!(
        status.success(),
        "eval run should exit cleanly with structured wall_time report, stderr={}",
        String::from_utf8_lossy(&out.stderr)
    );
    let parsed: Value = serde_json::from_slice(&out.stdout).unwrap_or_else(|e| {
        panic!(
            "expected valid JSON on stdout ({e}), stdout={} stderr={}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        )
    });
    assert_eq!(
        parsed["verdict"], "budget_exceeded",
        "{}",
        parsed["reasons"]
    );
    assert_eq!(parsed["budget_stop_reason"], "wall_time");
    assert!(
        add_marker.exists(),
        "timed out before git add: {}",
        parsed["reasons"]
    );
    let archived = fs::read_to_string(&archive_log).unwrap_or_default();
    assert!(
        archived.contains(agent_uuid),
        "launched coder agent {agent_uuid} must be archived after stalled git add cancels; archive_log={archived:?}"
    );
}

#[test]
fn eval_code_intel_db_validation_matches_production_code_intel_server() {
    let tmp = TempDir::new().unwrap();
    let scip_path = tmp.path().join("empty.scip");
    // Empty protobuf message is a valid empty SCIP Index; `order-up code-intel build`
    // writes a real production SQLite index with `meta(key, value)` + `schema_version = 1`.
    fs::write(&scip_path, b"").unwrap();
    let real_db = tmp.path().join("code-intel.sqlite");

    let build = Command::new(order_up_bin())
        .args([
            "code-intel",
            "build",
            "--scip",
            scip_path.to_str().unwrap(),
            "--output",
            real_db.to_str().unwrap(),
        ])
        .output()
        .expect("run order-up code-intel build");
    assert!(
        build.status.success(),
        "code-intel build failed: {}",
        String::from_utf8_lossy(&build.stderr)
    );

    // Production server status command opens the exact same DB cleanly.
    let status = Command::new(order_up_bin())
        .args(["code-intel", "status", "--db", real_db.to_str().unwrap()])
        .output()
        .expect("run order-up code-intel status");
    assert!(
        status.status.success(),
        "code-intel status failed: {}",
        String::from_utf8_lossy(&status.stderr)
    );

    // And `order_up_db::verify_code_intel_sqlite_db` accepts the production DB while
    // rejecting a wrong-column `meta(k, v)` DB (which `code-intel status` also rejects).
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        order_up_db::verify_code_intel_sqlite_db(&real_db)
            .await
            .expect("preflight must accept real code-intel DB");
    });

    // Also verify `code-intel status` rejects a stub non-SQLite file just like preflight does.
    let bad_db = tmp.path().join("bad.sqlite");
    fs::write(&bad_db, b"not-a-sqlite-db").unwrap();
    let bad_status = Command::new(order_up_bin())
        .args(["code-intel", "status", "--db", bad_db.to_str().unwrap()])
        .output()
        .expect("run code-intel status on bad db");
    assert!(!bad_status.status.success());
    rt.block_on(async {
        assert!(order_up_db::verify_code_intel_sqlite_db(&bad_db)
            .await
            .is_err());
    });
}
