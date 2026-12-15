//! CLI integration tests for `order-up benchmark` and regression coverage for `order-up migrate`.

use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

use order_up_controller::benchmark::spec::LoadedSuite;
use serde_json::Value;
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
            "user.name=Benchmark Fixture",
            "-c",
            "user.email=benchmark-fixture@example.invalid",
        ])
        .args(args)
        .output()
        .expect("run Git in benchmark fixture");
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout).expect("Git output is UTF-8")
}

fn benchmark_inputs(root: &Path, temp: &TempDir) -> (PathBuf, PathBuf) {
    let shipped_suite = root.join("benchmarks/order-up-core");
    let suite = LoadedSuite::load(&shipped_suite, None).expect("load shipped benchmark suite");
    // Archives and fresh distributions can lack the entire historical suite.
    // Keep validating all original pins if even one is available.
    if root.join(".git").exists()
        && suite
            .tasks
            .iter()
            .flat_map(|task| task.starting_refs.values())
            .any(|sha| {
                Command::new("git")
                    .current_dir(root)
                    .args(["cat-file", "-e", &format!("{sha}^{{commit}}")])
                    .output()
                    .expect("inspect benchmark commit")
                    .status
                    .success()
            })
    {
        return (shipped_suite, root.to_path_buf());
    }

    let repo = temp.path().join("repo");
    fs::create_dir(&repo).expect("create fixture repo");
    fixture_git(&repo, &["init", "--quiet"]);
    fs::copy(root.join(".order-up.toml"), repo.join(".order-up.toml"))
        .expect("copy stage manifest");
    fixture_git(&repo, &["add", ".order-up.toml"]);
    fixture_git(&repo, &["commit", "--quiet", "-m", "Add stage manifest"]);
    let head = fixture_git(&repo, &["rev-parse", "HEAD"]);

    let suite_dir = temp.path().join(&suite.spec.slug);
    fs::create_dir_all(suite_dir.join("tasks")).expect("create fixture suite");
    fs::copy(&suite.suite_path, suite_dir.join("suite.yaml")).expect("copy suite manifest");
    for task in suite.tasks {
        let path = format!("tasks/{}.yaml", task.slug);
        let mut manifest =
            fs::read_to_string(shipped_suite.join(&path)).expect("read benchmark task");
        for sha in task.starting_refs.values() {
            manifest = manifest.replace(sha, head.trim());
        }
        fs::write(suite_dir.join(path), manifest).expect("write fixture task");
    }
    (suite_dir, repo)
}

#[test]
fn benchmark_list_and_validate_shipped_suite_against_repo() {
    let root = workspace_root();
    let temp = TempDir::new().unwrap();
    let (suite_dir, repo) = benchmark_inputs(&root, &temp);
    let agents_cfg = root.join("kitchen/agents.toml");
    let prompts_dir = root.join("kitchen/prompts");

    let list_out = Command::new(order_up_bin())
        .args([
            "benchmark",
            "list",
            "--suite",
            suite_dir.to_str().unwrap(),
            "--agents-config",
            agents_cfg.to_str().unwrap(),
            "--json",
        ])
        .output()
        .expect("run order-up benchmark list");
    assert!(
        list_out.status.success(),
        "list failed: {}",
        String::from_utf8_lossy(&list_out.stderr)
    );
    let parsed: Value = serde_json::from_slice(&list_out.stdout).expect("valid JSON list");
    assert_eq!(parsed["suite"], "order-up-core");
    assert_eq!(parsed["tasks"].as_array().unwrap().len(), 3);
    assert_eq!(parsed["profiles"].as_array().unwrap().len(), 4);

    let types_dir = root.join("kitchen/types");
    let projects_file = root.join("kitchen/projects.toml");

    let validate_out = Command::new(order_up_bin())
        .args([
            "benchmark",
            "validate",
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
            "--projects-file",
            projects_file.to_str().unwrap(),
        ])
        .output()
        .expect("run order-up benchmark validate");
    assert!(
        validate_out.status.success(),
        "validate failed: {}",
        String::from_utf8_lossy(&validate_out.stderr)
    );
    let stdout = String::from_utf8_lossy(&validate_out.stdout);
    assert!(
        stdout.contains("OK: suite `order-up-core` (3 tasks, 4 profiles)"),
        "unexpected stdout: {stdout}"
    );
}

#[test]
fn benchmark_run_dry_run_emits_topology_plan_and_writes_out_file() {
    let root = workspace_root();
    let tmp = TempDir::new().unwrap();
    let (suite_dir, repo) = benchmark_inputs(&root, &tmp);
    let agents_cfg = root.join("kitchen/agents.toml");
    let prompts_dir = root.join("kitchen/prompts");
    let types_dir = root.join("kitchen/types");
    let projects_file = root.join("kitchen/projects.toml");
    let plan_file = tmp.path().join("plan.json");

    let out = Command::new(order_up_bin())
        .args([
            "benchmark",
            "run",
            suite_dir.to_str().unwrap(),
            "--repo",
            repo.to_str().unwrap(),
            "--agents-config",
            agents_cfg.to_str().unwrap(),
            "--prompts-dir",
            prompts_dir.to_str().unwrap(),
            "--types-dir",
            types_dir.to_str().unwrap(),
            "--projects-file",
            projects_file.to_str().unwrap(),
            "--profile",
            "claude-sonnet-codex-advisor",
            "--task",
            "autodeploy-test-git-isolation",
            "--repeats",
            "2",
            "--dry-run",
            "--json",
            "--out",
            plan_file.to_str().unwrap(),
        ])
        .output()
        .expect("run order-up benchmark run --dry-run");
    assert!(
        out.status.success(),
        "dry-run failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );

    let parsed: Value = serde_json::from_slice(&out.stdout).expect("valid JSON plan");
    assert_eq!(parsed["suite_slug"], "order-up-core");
    let entries = parsed["entries"].as_array().unwrap();
    assert_eq!(entries.len(), 2);
    assert_eq!(entries[0]["profile"], "claude-sonnet-codex-advisor");
    assert_eq!(entries[0]["topology"], "coder+advisor");
    assert_eq!(entries[0]["advisor"], "codex/gpt-6.2-astra");
    assert_eq!(entries[0]["repeat"], 1);
    assert_eq!(entries[1]["repeat"], 2);

    let written: Value =
        serde_json::from_str(&std::fs::read_to_string(&plan_file).unwrap()).unwrap();
    assert_eq!(written, parsed);
}

#[test]
fn migrate_subcommand_remains_intact() {
    let out = Command::new(order_up_bin())
        .args(["migrate", "--help"])
        .output()
        .expect("run order-up migrate --help");
    assert!(
        out.status.success(),
        "migrate --help failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
}

#[test]
fn reviewer_fault_pairs_are_opt_in_and_listed_without_a_provider() {
    let list = |args: &[&str]| {
        let output = Command::new(order_up_bin())
            .arg("review-eval")
            .args(args)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        String::from_utf8(output.stdout).unwrap()
    };
    let standard = list(&["--list"]);
    assert_eq!(standard.lines().count(), 12);
    assert!(!standard.contains("lost-retry-constraint"));
    assert_eq!(
        list(&["--list", "--faults"]).lines().collect::<Vec<_>>(),
        [
            "plan-omission",
            "contradicted-limit",
            "weakened-assertion",
            "lost-retry-constraint",
            "skipped-verification"
        ]
    );
    assert_eq!(
        list(&["--list", "--faults"]),
        list(&["--list", "--faults=v1"])
    );
    assert_eq!(
        list(&["--list", "--faults=v2"]).lines().collect::<Vec<_>>(),
        [
            "cleared-override",
            "cursor-successor",
            "retry-verdict",
            "minute-window",
            "duplicate-counts"
        ]
    );
}

#[test]
fn reviewer_fault_selection_fails_before_provider_lookup() {
    let reject = |flags: &[&str], expected: &str| {
        let output = Command::new(order_up_bin())
            .env("PATH", "")
            .args(["review-eval", "codex", "base", "codex", "other"])
            .args(flags)
            .output()
            .unwrap();
        assert!(!output.status.success());
        let error = String::from_utf8_lossy(&output.stderr);
        assert!(error.contains(expected), "{error}");
    };
    reject(&["--faults=v3"], "Unknown fault suite");
    reject(&["--faults", "--faults=v2"], "Select only one fault suite");
    reject(&["--faults", "--case", "retry-verdict"], "No matching case");
    reject(
        &["--faults=v2", "--case", "plan-omission"],
        "No matching case",
    );
}
