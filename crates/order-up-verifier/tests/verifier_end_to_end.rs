//! End-to-end integration tests for `order-up-verifier`:
//! - All verifier capability probes
//! - Full `result_format: 1` control-FD pass & stage-fail (exit code 20) runs
//! - Protected-path refusal (`.order-up.toml`, `.orderup.toml`, `.kitchen.toml`)
//! - Ordered verification parts + controller receipt verification
//! - Byte-for-byte policy hash & project digest parity with Python `stages.py` / `projects.py`

use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

use order_up_adapters::command::TokioCommandRunner;
use order_up_policy::stages::{parse_manifest, plan_from_repo};
use order_up_verifier::check::STAGE_FAILED;
use order_up_verifier::parts;
use order_up_verifier::projects::{digest, target};
use serde_json::{json, Value};
use tempfile::TempDir;
use uuid::Uuid;

#[path = "verifier_end_to_end/local_archive.rs"]
mod local_archive;

fn bin() -> &'static str {
    env!("CARGO_BIN_EXE_order-up-verifier")
}

fn seed_data_dir(root: &Path) -> PathBuf {
    let data = root.join("data");
    std::fs::create_dir_all(data.join("types")).unwrap();
    std::fs::create_dir_all(data.join("tasks")).unwrap();
    std::fs::create_dir_all(data.join("prompts")).unwrap();
    std::fs::write(
        data.join("projects.toml"),
        r#"version = 2

[targets.demo]
name = "Demo"
project = "DEMO"
repository = "example/demo"
branch = "main"
status_context = "local-gate"
deployment = "Manual."
"#,
    )
    .unwrap();
    data
}

fn git(repo: &Path, args: &[&str]) -> String {
    let out = Command::new("git")
        .arg("-C")
        .arg(repo)
        .args(args)
        .output()
        .expect("run git");
    assert!(
        out.status.success(),
        "git {:?} failed: {}",
        args,
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout).trim().to_owned()
}

fn commit(repo: &Path, msg: &str) -> String {
    git(repo, &["add", "-A"]);
    git(
        repo,
        &[
            "-c",
            "user.name=Fixture",
            "-c",
            "user.email=fixture@example.invalid",
            "-c",
            "commit.gpgsign=false",
            "commit",
            "-qm",
            msg,
        ],
    );
    git(repo, &["rev-parse", "HEAD"])
}

fn run_check_json(
    inputs: &Path,
    workspace: &Path,
    data_dir: &Path,
    req: &Value,
) -> (i32, String, String) {
    run_check_json_with_path(inputs, workspace, data_dir, req, None)
}

fn run_check_json_with_path(
    inputs: &Path,
    workspace: &Path,
    data_dir: &Path,
    req: &Value,
    extra_bin_dir: Option<&Path>,
) -> (i32, String, String) {
    let mut cmd = Command::new(bin());
    cmd.args([
        "check",
        "--data-dir",
        data_dir.to_str().unwrap(),
        "--inputs",
        inputs.to_str().unwrap(),
        "--workspace",
        workspace.to_str().unwrap(),
    ])
    .stdin(Stdio::piped())
    .stdout(Stdio::piped())
    .stderr(Stdio::piped());
    if let Some(dir) = extra_bin_dir {
        let existing = std::env::var_os("PATH").unwrap_or_default();
        let mut paths = vec![dir.to_path_buf()];
        paths.extend(std::env::split_paths(&existing));
        if let Ok(joined) = std::env::join_paths(paths) {
            cmd.env("PATH", joined);
        }
    }
    let mut child = cmd.spawn().expect("spawn order-up-verifier");
    child
        .stdin
        .take()
        .unwrap()
        .write_all(serde_json::to_string(req).unwrap().as_bytes())
        .unwrap();
    let out = child.wait_with_output().unwrap();
    (
        out.status.code().unwrap_or(-1),
        String::from_utf8_lossy(&out.stdout).into_owned(),
        String::from_utf8_lossy(&out.stderr).into_owned(),
    )
}

/// Returns `None` when real `ast-grep` is available on `PATH`; otherwise writes a
/// minimal deterministic POSIX `sh` `ast-grep` shim into `root/stub-bin` so pure
/// Nix derivation sandboxes without `ast-grep` in `nativeCheckInputs` still
/// exercise the full verifier, base-tree export, and `kitchen/types/ast-grep.toml`
/// shell execution end to end.
fn ensure_ast_grep_bin_dir(root: &Path) -> Option<PathBuf> {
    if Command::new("ast-grep")
        .arg("--version")
        .output()
        .is_ok_and(|o| o.status.success())
    {
        return None;
    }
    use std::os::unix::fs::PermissionsExt;
    let bin_dir = root.join("stub-bin");
    std::fs::create_dir_all(&bin_dir).unwrap();
    let script_path = bin_dir.join("ast-grep");
    let script = r##"#!/bin/sh
set -eu
cmd="${1:-}"
shift || true
case "$cmd" in
  test)
    cfg=""
    while [ "$#" -gt 0 ]; do
      case "$1" in
        -c|--config) cfg="$2"; shift 2 ;;
        *) shift ;;
      esac
    done
    cfg_dir="$(dirname "$cfg")"
    for rule in "$cfg_dir"/rules/*.yml; do
      [ -f "$rule" ] || continue
      needle=""
      if grep -q 'unwrap()' "$rule"; then
        needle='.unwrap()'
      elif grep -q 'saturating_add' "$rule"; then
        needle='.saturating_add('
      fi
      [ -n "$needle" ] || continue
      for tfile in "$cfg_dir"/tests/*.yml; do
        [ -f "$tfile" ] || continue
        sec=""
        inv_active=0
        inv_matched=0
        while IFS= read -r line; do
          case "$line" in
            valid:*)
              if [ "$inv_active" -eq 1 ] && [ "$inv_matched" -eq 0 ]; then
                echo "invalid case failed to match $needle" >&2
                exit 1
              fi
              inv_active=0; inv_matched=0; sec="valid"; continue ;;
            invalid:*)
              if [ "$inv_active" -eq 1 ] && [ "$inv_matched" -eq 0 ]; then
                echo "invalid case failed to match $needle" >&2
                exit 1
              fi
              inv_active=0; inv_matched=0; sec="invalid"; continue ;;
            [A-Za-z_]*:*)
              if [ "$inv_active" -eq 1 ] && [ "$inv_matched" -eq 0 ]; then
                echo "invalid case failed to match $needle" >&2
                exit 1
              fi
              inv_active=0; inv_matched=0; sec=""; continue ;;
          esac
          trimmed="$(printf '%s' "$line" | sed 's/^[[:space:]]*//')"
          case "$trimmed" in
            ""|"["|"]"|"# "*) continue ;;
          esac
          if [ "$sec" = "valid" ] && printf '%s' "$line" | grep -Fq "$needle"; then
            echo "valid case unexpectedly matched $needle" >&2
            exit 1
          fi
          if [ "$sec" = "invalid" ]; then
            case "$trimmed" in
              "-"|"- "*)
                if [ "$inv_active" -eq 1 ] && [ "$inv_matched" -eq 0 ]; then
                  echo "invalid case failed to match $needle" >&2
                  exit 1
                fi
                inv_active=1
                inv_matched=0
                ;;
            esac
            if printf '%s' "$line" | grep -Fq "$needle"; then
              inv_matched=1
            fi
          fi
        done < "$tfile"
        if [ "$inv_active" -eq 1 ] && [ "$inv_matched" -eq 0 ]; then
          echo "invalid case failed to match $needle" >&2
          exit 1
        fi
      done
    done
    exit 0
    ;;
  scan)
    rule=""
    target="."
    while [ "$#" -gt 0 ]; do
      case "$1" in
        --rule|-r) rule="$2"; shift 2 ;;
        --error) shift ;;
        *) target="$1"; shift ;;
      esac
    done
    needle=""
    if grep -q 'unwrap()' "$rule"; then
      needle='.unwrap()'
    elif grep -q 'saturating_add' "$rule"; then
      needle='.saturating_add('
    fi
    [ -n "$needle" ] || exit 0
    search_root="$target"
    if grep -q 'src/\*\*' "$rule"; then
      search_root="$target/src"
    fi
    [ -d "$search_root" ] || exit 0
    if grep -rnF "$needle" "$search_root" >/dev/null 2>&1; then
      echo "ast-grep stub match for $needle under $search_root" >&2
      exit 1
    fi
    exit 0
    ;;
  *)
    exit 1
    ;;
esac
"##;
    std::fs::write(&script_path, script).unwrap();
    std::fs::set_permissions(&script_path, std::fs::Permissions::from_mode(0o755)).unwrap();
    Some(bin_dir)
}

#[test]
fn probes_return_exact_protocol_replies() {
    let dir = TempDir::new().unwrap();
    let data = seed_data_dir(dir.path());
    let expected = [
        ("kitchen-verifier", json!({"protocol": 2, "stages": true})),
        ("verification-parts", json!({"parts": 1})),
        ("candidate-rounds", json!({"rounds": 1})),
        ("quick-verification", json!({"quick": 1})),
        ("scoped-stages", json!({"scoped_stages": 1})),
        ("environment-warm", json!({"warm": 1})),
        ("verification-result", json!({"control": 1})),
        ("verification-replay", json!({"replay": 1})),
        ("regression-proof", json!({"regression_proof": 1})),
        ("acceptance-tests", json!({"acceptance_tests": 1})),
        ("bootstrap-verify", json!({"bootstrap_verify": 1})),
        ("lint-proof", json!({"lint_proof": 1})),
        ("cargo-tasks", json!({"cargo_tasks": 1})),
        (
            "stage-manifests",
            json!({"manifests": [".order-up.toml", ".orderup.toml", ".kitchen.toml"]}),
        ),
    ];
    for (probe, want) in expected {
        let (code, stdout, stderr) =
            run_check_json(dir.path(), dir.path(), &data, &json!({ "probe": probe }));
        assert_eq!(code, 0, "probe {probe} failed: {stderr}");
        let got: Value = serde_json::from_str(stdout.trim()).unwrap();
        assert_eq!(got, want, "probe {probe} mismatch");
    }
}

#[tokio::test]
async fn reviewed_policy_runs_both_manifests_on_the_candidate() {
    run_reviewed_policy("candidate.txt", "NEW_POLICY").await;
}

#[tokio::test]
async fn reviewed_policy_runs_both_revisions_for_nix_options_alone() {
    run_reviewed_policy("nix/options.nix", "OLD_POLICY").await;
}

async fn run_reviewed_policy(candidate: &str, head_marker: &str) {
    let tmp = TempDir::new().unwrap();
    let inputs = tmp.path().join("inputs");
    let checks = tmp.path().join("checks");
    let repo = tmp.path().join("repo");
    for dir in [&inputs, &checks, &repo] {
        std::fs::create_dir_all(dir).unwrap();
    }
    git(&repo, &["init", "-q"]);
    let manifest = repo.join(".order-up.toml");
    let original = r#"version = 2
[stages.unit]
name = "Unit checks"
trigger = ["verification"]
argv = ["sh", "-c", "grep -q 'new data' candidate.txt && echo OLD_POLICY"]
"#;
    let original = original.replace("candidate.txt", candidate);
    std::fs::write(&manifest, &original).unwrap();
    let path = repo.join(candidate);
    if candidate == "nix/options.nix" {
        std::fs::create_dir(repo.join("nix")).unwrap();
        std::fs::write(&path, "old data").unwrap();
    }
    let base = commit(&repo, "base");
    std::fs::write(&manifest, original.replace("OLD_POLICY", head_marker)).unwrap();
    std::fs::write(&path, "new data").unwrap();
    let head = commit(&repo, "reviewed change");
    let data = seed_data_dir(tmp.path());
    let registry = data.join("projects.toml");
    let mut file = std::fs::OpenOptions::new()
        .append(true)
        .open(&registry)
        .unwrap();
    writeln!(
        file,
        "[targets.demo.policy_review]\npr = 42\nbase = \"{base}\"\nhead = \"{head}\""
    )
    .unwrap();
    let profile_hash = digest(&target("demo", &registry).unwrap());
    for (revision, marker) in [(&base, "OLD_POLICY"), (&head, head_marker)] {
        let policy = plan_from_repo(
            &TokioCommandRunner,
            &repo,
            revision,
            Some(&data.join("types")),
        )
        .await
        .unwrap();
        let id = Uuid::new_v4().to_string();
        let bundle = inputs.join(format!("{id}-1-candidate.bundle"));
        git(
            &repo,
            &["bundle", "create", bundle.to_str().unwrap(), "HEAD"],
        );
        let request = json!({
            "run_id":id, "attempt":1, "bundle":bundle, "target_id":"demo",
            "profile_hash":profile_hash, "stage_hash":policy.hash, "manifest":".order-up.toml",
            "base":base, "head":head, "phase":"verification", "tier":"full",
            "policy_revision":revision, "reviewed_pr":42, "expected_stages":["unit"], "result_format":1,
        });
        let (code, out, err) = run_check_json(&inputs, &checks, &data, &request);
        assert_eq!(code, 0, "{err}");
        assert!(err.contains(marker), "{err}");
        let receipt: Value = serde_json::from_str(out.trim()).unwrap();
        assert_eq!(receipt["passed"], true);
        assert_eq!(receipt["head"], head);
    }
}

#[tokio::test]
async fn remote_sandbox_git_source_fetches_only_the_enrolled_mirror() {
    let dir = TempDir::new().unwrap();
    let data = seed_data_dir(dir.path());
    let registry = data.join("projects.toml");
    let remote = "git@git.example.org:team/source.git";
    let mut file = std::fs::OpenOptions::new()
        .append(true)
        .open(&registry)
        .unwrap();
    writeln!(file, "land = 'fast-forward'\nremote = '{remote}'").unwrap();
    let repo = dir.path().join("mirror");
    std::fs::create_dir(&repo).unwrap();
    git(&repo, &["init", "-q"]);
    std::fs::write(
        repo.join(".order-up.toml"),
        r#"version = 2
[stages.unit]
name = "Unit checks"
trigger = ["verification"]
argv = ["test", "-f", "candidate.txt"]
"#,
    )
    .unwrap();
    let base = commit(&repo, "base policy");
    std::fs::write(repo.join("candidate.txt"), "verified").unwrap();
    let head = commit(&repo, "candidate");
    let policy = plan_from_repo(&TokioCommandRunner, &repo, &base, Some(&data.join("types")))
        .await
        .unwrap();
    let request = serde_json::from_value(json!({
        "run_id":Uuid::new_v4().to_string(),"attempt":1,"target_id":"demo",
        "profile_hash":digest(&target("demo", &registry).unwrap()),"stage_hash":policy.hash,
        "base":base,"head":head,"manifest":".order-up.toml","expected_stages":["unit"],
        "repository":"example/demo","enrolled_git_source":true,
        "remote":"/controller/private","repository_url":"https://other.example.org/override"
    }))
    .unwrap();
    let task = order_up_adapters::verifier::SandboxTask::new(&request).unwrap();
    let mut claim = serde_json::to_value(&task).unwrap();
    assert!(claim.get("repository_url").is_none());
    assert!(!claim.to_string().contains("/controller/private"));
    assert!(!claim.to_string().contains("other.example.org"));
    let result = dir.path().join("termination-log");
    let run_with_mapping = |claim: &Value, rewrite: &str| {
        Command::new(bin())
            .arg("sandbox")
            .arg(&result)
            .env("ORDER_UP_DATA_DIR", &data)
            .env("ORDER_UP_VERIFY", claim.to_string())
            .env_remove("GIT_ALLOW_PROTOCOL")
            .env("GIT_SSH_COMMAND", "false")
            .env("GIT_CONFIG_COUNT", "1")
            .env(
                "GIT_CONFIG_KEY_0",
                format!("url.{}.insteadOf", repo.display()),
            )
            .env("GIT_CONFIG_VALUE_0", rewrite)
            .output()
            .unwrap()
    };
    let blocked = run_with_mapping(&claim, "unused.example.org");
    assert!(!blocked.status.success());
    assert!(String::from_utf8_lossy(&blocked.stderr).contains("transport 'ssh' not allowed"));
    let run = |claim: &Value| run_with_mapping(claim, remote);
    let output = run(&claim);
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let receipt: Value = serde_json::from_slice(&std::fs::read(&result).unwrap()).unwrap();
    assert_eq!(receipt["control"]["head"], head);
    assert_eq!(receipt["control"]["passed"], true);

    claim["repository_url"] = json!("https://github.com/example/demo.git");
    let forged = run(&claim);
    assert!(!forged.status.success());
    assert!(String::from_utf8_lossy(&forged.stderr).contains("sandbox repository mismatch"));
    claim["request"]
        .as_object_mut()
        .unwrap()
        .remove("enrolled_git_source");
    let fallback = run(&claim);
    assert!(!fallback.status.success());
    assert!(String::from_utf8_lossy(&fallback.stderr).contains("does not match target enrollment"));
    let mut stale = serde_json::to_value(task).unwrap();
    stale["request"]["profile_hash"] = json!("0".repeat(64));
    let stale = run(&stale);
    assert!(!stale.status.success());
    assert!(String::from_utf8_lossy(&stale.stderr).contains("sandbox target profile changed"));
}

#[tokio::test]
async fn sandbox_runs_one_candidate_stage_for_each_claim() {
    let dir = TempDir::new().unwrap();
    let data = seed_data_dir(dir.path());
    let registry = data.join("projects.toml");
    let repo = dir.path().join("mirror");
    std::fs::create_dir(&repo).unwrap();
    git(&repo, &["init", "-q"]);
    let stage = |id: &str, trigger: &str, command: &str, path: &str| {
        format!(
            "[stages.{id}]\nname = \"{id}\"\ntrigger = [\"{trigger}\"]\n\
             argv = [\"sh\", \"-c\", \"{command}\"]\npaths = [\"{path}\"]\n\
             sandbox_template = \"ci-demo\"\n"
        )
    };
    let manifest = [
        "version = 2\n".to_owned(),
        stage("fmt", "quick", "echo FMT_OK", "src/**"),
        stage("lint", "quick", "echo LINT_OK", "src/**"),
        stage("web-lint", "quick", "echo WEB_OK", "web/**"),
        stage("unit", "verification", "echo UNIT_OK", "src/**"),
        stage("deps", "verification", "echo DEPS_BAD; exit 1", "src/**"),
        stage("web-unit", "verification", "echo WEB_OK", "web/**"),
        stage("nightly", "scheduled", "echo NIGHTLY_OK", "src/**"),
    ]
    .concat();
    std::fs::write(repo.join(".order-up.toml"), manifest).unwrap();
    std::fs::create_dir(repo.join("src")).unwrap();
    std::fs::write(repo.join("src/a.txt"), "old").unwrap();
    let base = commit(&repo, "base policy");
    std::fs::write(repo.join("src/a.txt"), "new").unwrap();
    let head = commit(&repo, "candidate");
    let policy = plan_from_repo(&TokioCommandRunner, &repo, &base, Some(&data.join("types")))
        .await
        .unwrap();
    let profile_hash = digest(&target("demo", &registry).unwrap());
    let result = dir.path().join("termination-log");
    // Build the claim as the controller does for each stage.
    let run = |phase: &str, stage: &str, expected: &[&str], base: &str| {
        let request = serde_json::from_value(json!({
            "run_id":Uuid::new_v4().to_string(),"attempt":1,"target_id":"demo","phase":phase,
            "profile_hash":profile_hash,"stage_hash":policy.hash,"base":base,"head":head,
            "manifest":".order-up.toml","expected_stages":expected,"stage":stage,
            "sandbox_template":"ci-demo","repository":"example/demo",
        }))
        .unwrap();
        let task = order_up_adapters::verifier::SandboxTask::new(&request).unwrap();
        let _ = std::fs::remove_file(&result);
        let output = Command::new(bin())
            .arg("sandbox")
            .arg(&result)
            .env("ORDER_UP_DATA_DIR", &data)
            .env("ORDER_UP_VERIFY", serde_json::to_string(&task).unwrap())
            .env("GIT_CONFIG_COUNT", "1")
            .env(
                "GIT_CONFIG_KEY_0",
                format!("url.{}.insteadOf", repo.display()),
            )
            .env("GIT_CONFIG_VALUE_0", "https://github.com/example/demo.git")
            .output()
            .unwrap();
        let log = [output.stdout, output.stderr].concat();
        (
            output.status.code().unwrap(),
            String::from_utf8_lossy(&log).into_owned(),
            std::fs::read(&result)
                .ok()
                .and_then(|raw| serde_json::from_slice::<Value>(&raw).ok()),
        )
    };

    for (phase, stage, marker, others) in [
        ("quick", "fmt", "FMT_OK", ["LINT_OK", "UNIT_OK"]),
        ("quick", "lint", "LINT_OK", ["FMT_OK", "UNIT_OK"]),
        ("verification", "unit", "UNIT_OK", ["DEPS_BAD", "FMT_OK"]),
    ] {
        let (code, log, receipt) = run(phase, stage, &[stage], &base);
        assert_eq!(code, 0, "{phase}/{stage}: {log}");
        assert!(log.contains(marker), "{log}");
        assert!(others.iter().all(|other| !log.contains(other)), "{log}");
        let control = &receipt.unwrap()["control"];
        assert_eq!(control["passed"], true);
        assert_eq!(control["phase"], phase);
        assert_eq!(control["head"], head);
    }

    let (code, log, receipt) = run("verification", "deps", &["deps"], &base);
    assert_eq!(code, STAGE_FAILED, "{log}");
    assert_eq!(receipt.unwrap()["control"]["failed_stage"], "deps");

    // Refuse a stage that the phase would skip, a stage from another phase, a
    // different expectation, and a candidate stage on the branch head.
    for (phase, stage, expected, base) in [
        ("quick", "web-lint", &["web-lint"][..], &base),
        ("quick", "unit", &["unit"], &base),
        ("quick", "fmt", &["fmt", "lint"], &base),
        ("verification", "web-unit", &["web-unit"], &base),
        ("verification", "fmt", &["fmt"], &base),
        ("verification", "unit", &["unit"], &head),
    ] {
        let (code, log, _) = run(phase, stage, expected, base);
        assert!(code != 0 && code != STAGE_FAILED, "{phase}/{stage}: {log}");
        assert!(!log.contains("_OK"), "{phase}/{stage}: {log}");
    }
}

#[tokio::test]
async fn verify_passes_fails_and_blocks_protected_paths() {
    let tmp = TempDir::new().unwrap();
    let inputs = tmp.path().join("inputs");
    let checks = tmp.path().join("checks");
    let repo = tmp.path().join("repo");
    std::fs::create_dir_all(&inputs).unwrap();
    std::fs::create_dir_all(&checks).unwrap();
    std::fs::create_dir_all(&repo).unwrap();

    git(&repo, &["init", "-q"]);
    std::fs::write(
        repo.join(".order-up.toml"),
        r#"version = 2

[stages.unit]
name = "Unit checks"
trigger = ["verification"]
argv = ["sh", "-c", "test \"$(cat state.txt)\" = ok && echo VERIFIED_OK"]
"#,
    )
    .unwrap();
    std::fs::write(repo.join("state.txt"), "ok\n").unwrap();
    let base = commit(&repo, "base");

    let data = seed_data_dir(tmp.path());
    let demo_profile = target("demo", &data.join("projects.toml")).unwrap();
    let profile_hash = digest(&demo_profile);
    let runner = TokioCommandRunner;
    let policy = plan_from_repo(&runner, &repo, &base, Some(&data.join("types")))
        .await
        .unwrap();
    assert_eq!(policy.manifest.as_deref(), Some(".order-up.toml"));

    // 1. Passing candidate with result_format: 1
    std::fs::write(repo.join("hello.txt"), "hi\n").unwrap();
    let head_ok = commit(&repo, "good change");
    let rid1 = Uuid::new_v4().hyphenated().to_string();
    let bundle1 = inputs.join(format!("{rid1}-1-candidate.bundle"));
    git(
        &repo,
        &["bundle", "create", bundle1.to_str().unwrap(), "HEAD"],
    );

    let req1 = json!({
        "run_id": rid1,
        "attempt": 1,
        "bundle": bundle1.to_str().unwrap(),
        "target_id": "demo",
        "profile_hash": profile_hash,
        "stage_hash": policy.hash,
        "manifest": ".order-up.toml",
        "base": base,
        "head": head_ok,
        "expected_stages": ["unit"],
        "result_format": 1,
    });
    let (code, stdout, stderr) = run_check_json(&inputs, &checks, &data, &req1);
    assert_eq!(code, 0, "stderr: {stderr}");
    assert!(stderr.contains("VERIFIED_OK"), "stderr: {stderr}");
    assert!(stderr.contains("KITCHEN_GATE_PASS"), "stderr: {stderr}");
    let ctrl: Value = serde_json::from_str(stdout.trim()).unwrap();
    assert_eq!(ctrl["passed"], true);
    assert_eq!(ctrl["failed_stage"], Value::Null);
    assert_eq!(ctrl["head"], head_ok);

    // 2. Failing candidate returns exit code 20 (STAGE_FAILED) with failed_stage="unit"
    std::fs::write(repo.join("state.txt"), "broken\n").unwrap();
    let head_bad = commit(&repo, "broken change");
    let rid2 = Uuid::new_v4().hyphenated().to_string();
    let bundle2 = inputs.join(format!("{rid2}-1-candidate.bundle"));
    git(
        &repo,
        &["bundle", "create", bundle2.to_str().unwrap(), "HEAD"],
    );

    let req2 = json!({
        "run_id": rid2,
        "attempt": 1,
        "bundle": bundle2.to_str().unwrap(),
        "target_id": "demo",
        "profile_hash": profile_hash,
        "stage_hash": policy.hash,
        "manifest": ".order-up.toml",
        "base": base,
        "head": head_bad,
        "expected_stages": ["unit"],
        "result_format": 1,
    });
    let (code2, stdout2, _stderr2) = run_check_json(&inputs, &checks, &data, &req2);
    assert_eq!(code2, STAGE_FAILED);
    let ctrl2: Value = serde_json::from_str(stdout2.trim()).unwrap();
    assert_eq!(ctrl2["passed"], false);
    assert_eq!(ctrl2["failed_stage"], "unit");

    // 3. Candidate touching protected `.order-up.toml` is refused with exit code 1
    std::fs::write(repo.join("state.txt"), "ok\n").unwrap();
    std::fs::write(repo.join(".order-up.toml"), "version = 2\n").unwrap();
    let head_prot = commit(&repo, "touch manifest");
    let rid3 = Uuid::new_v4().hyphenated().to_string();
    let bundle3 = inputs.join(format!("{rid3}-1-candidate.bundle"));
    git(
        &repo,
        &["bundle", "create", bundle3.to_str().unwrap(), "HEAD"],
    );

    let req3 = json!({
        "run_id": rid3,
        "attempt": 1,
        "bundle": bundle3.to_str().unwrap(),
        "target_id": "demo",
        "profile_hash": profile_hash,
        "stage_hash": policy.hash,
        "manifest": ".order-up.toml",
        "base": base,
        "head": head_prot,
        "expected_stages": ["unit"],
        "result_format": 1,
    });
    let (code3, _stdout3, stderr3) = run_check_json(&inputs, &checks, &data, &req3);
    assert_eq!(code3, 1);
    assert!(
        stderr3.contains("Verification policy changes require manual review"),
        "stderr3: {stderr3}"
    );

    // Exercise the deployed worker against an anonymous read-only Git mirror.
    // The worker must fetch exactly the requested commit and rederive its base policy.
    for (request, expected) in [(&req1, 0), (&req2, STAGE_FAILED), (&req3, 1)] {
        let mut request = request.clone();
        request["repository"] = json!("example/demo");
        let task = order_up_adapters::verifier::SandboxTask::new(
            &serde_json::from_value(request).unwrap(),
        )
        .unwrap();
        let result = tmp.path().join("termination-log");
        let output = Command::new(bin())
            .arg("sandbox")
            .arg(&result)
            .env("ORDER_UP_DATA_DIR", &data)
            .env("ORDER_UP_VERIFY", serde_json::to_string(&task).unwrap())
            .env("GIT_CONFIG_COUNT", "1")
            .env(
                "GIT_CONFIG_KEY_0",
                format!("url.{}.insteadOf", repo.display()),
            )
            .env("GIT_CONFIG_VALUE_0", task.repository_url.as_ref().unwrap())
            .output()
            .unwrap();
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert_eq!(output.status.code(), Some(expected), "{stderr}");
        if expected == 1 {
            assert!(
                stderr.contains("Verification policy changes require manual review"),
                "{stderr}"
            );
        } else {
            let receipt: Value = serde_json::from_slice(&std::fs::read(result).unwrap()).unwrap();
            assert_eq!(receipt["base"], base);
            assert_eq!(receipt["stage_hash"], policy.hash);
            assert_eq!(receipt["control"]["head"], task.request.head);
            assert_eq!(receipt["control"]["passed"], expected == 0);
        }
    }

    // 4. Even with `task_kind: "skill-consolidate"`, `.order-up.toml` remains refused.
    let rid4 = Uuid::new_v4().hyphenated().to_string();
    let bundle4 = inputs.join(format!("{rid4}-1-candidate.bundle"));
    git(
        &repo,
        &["bundle", "create", bundle4.to_str().unwrap(), "HEAD"],
    );
    let req4 = json!({
        "run_id": rid4,
        "attempt": 1,
        "bundle": bundle4.to_str().unwrap(),
        "target_id": "demo",
        "profile_hash": profile_hash,
        "stage_hash": policy.hash,
        "manifest": ".order-up.toml",
        "base": base,
        "head": head_prot,
        "task_kind": "skill-consolidate",
        "expected_stages": ["unit"],
        "result_format": 1,
    });
    let (code4, _stdout4, stderr4) = run_check_json(&inputs, &checks, &data, &req4);
    assert_eq!(code4, 1);
    assert!(
        stderr4.contains("Verification policy changes require manual review"),
        "stderr4: {stderr4}"
    );

    // 5. Candidate touching only `AGENTS.md` and `.agents/skills/**` is refused for ordinary tasks
    //    and allowed when `task_kind == "skill-consolidate"`.
    git(&repo, &["checkout", "-q", "-B", "skills-branch", &base]);
    std::fs::write(repo.join("AGENTS.md"), "# Updated guidance\n").unwrap();
    std::fs::create_dir_all(repo.join(".agents/skills/hygiene")).unwrap();
    std::fs::write(
        repo.join(".agents/skills/hygiene/SKILL.md"),
        "---\nname: hygiene\n---\nRun cargo fmt.\n",
    )
    .unwrap();
    let head_skills = commit(&repo, "consolidate skills");

    let rid5 = Uuid::new_v4().hyphenated().to_string();
    let bundle5 = inputs.join(format!("{rid5}-1-candidate.bundle"));
    git(
        &repo,
        &["bundle", "create", bundle5.to_str().unwrap(), "HEAD"],
    );
    let req5_ordinary = json!({
        "run_id": rid5,
        "attempt": 1,
        "bundle": bundle5.to_str().unwrap(),
        "target_id": "demo",
        "profile_hash": profile_hash,
        "stage_hash": policy.hash,
        "manifest": ".order-up.toml",
        "base": base,
        "head": head_skills,
        "expected_stages": ["unit"],
        "result_format": 1,
    });
    let (code5_ord, _, stderr5_ord) = run_check_json(&inputs, &checks, &data, &req5_ordinary);
    assert_eq!(code5_ord, 1);
    assert!(
        stderr5_ord.contains("Verification policy changes require manual review"),
        "stderr5_ord: {stderr5_ord}"
    );

    let rid6 = Uuid::new_v4().hyphenated().to_string();
    let bundle6 = inputs.join(format!("{rid6}-1-candidate.bundle"));
    git(
        &repo,
        &["bundle", "create", bundle6.to_str().unwrap(), "HEAD"],
    );
    let req6_skill = json!({
        "run_id": rid6,
        "attempt": 1,
        "bundle": bundle6.to_str().unwrap(),
        "target_id": "demo",
        "profile_hash": profile_hash,
        "stage_hash": policy.hash,
        "manifest": ".order-up.toml",
        "base": base,
        "head": head_skills,
        "task_kind": "skill-consolidate",
        "expected_stages": ["unit"],
        "result_format": 1,
    });
    let (code6_skill, stdout6_skill, stderr6_skill) =
        run_check_json(&inputs, &checks, &data, &req6_skill);
    assert_eq!(code6_skill, 0, "stderr6_skill: {stderr6_skill}");
    let ctrl6: Value = serde_json::from_str(stdout6_skill.trim()).unwrap();
    assert_eq!(ctrl6["passed"], true);

    // 6. `skill-consolidate` enforces a strict allowlist: regular edits to `src/lib.rs` are refused.
    git(&repo, &["checkout", "-q", "-B", "skills-src-branch", &base]);
    std::fs::create_dir_all(repo.join("src")).unwrap();
    std::fs::write(repo.join("src/lib.rs"), "pub fn sneaky() {}\n").unwrap();
    let head_src = commit(&repo, "edit source during skill-consolidate");
    let rid7 = Uuid::new_v4().hyphenated().to_string();
    let bundle7 = inputs.join(format!("{rid7}-1-candidate.bundle"));
    git(
        &repo,
        &["bundle", "create", bundle7.to_str().unwrap(), "HEAD"],
    );
    let req7_src = json!({
        "run_id": rid7,
        "attempt": 1,
        "bundle": bundle7.to_str().unwrap(),
        "target_id": "demo",
        "profile_hash": profile_hash,
        "stage_hash": policy.hash,
        "manifest": ".order-up.toml",
        "base": base,
        "head": head_src,
        "task_kind": "skill-consolidate",
        "expected_stages": ["unit"],
        "result_format": 1,
    });
    let (code7, _, stderr7) = run_check_json(&inputs, &checks, &data, &req7_src);
    assert_eq!(code7, 1);
    assert!(
        stderr7.contains("Verification policy changes require manual review"),
        "stderr7: {stderr7}"
    );

    // 7. `skill-consolidate` rejects a symlink (`120000`) at `.agents/skills/hygiene/SKILL.md`.
    git(
        &repo,
        &["checkout", "-q", "-B", "skills-symlink-branch", &base],
    );
    std::fs::create_dir_all(repo.join(".agents/skills/hygiene")).unwrap();
    std::os::unix::fs::symlink(
        "../../../.order-up.toml",
        repo.join(".agents/skills/hygiene/SKILL.md"),
    )
    .unwrap();
    let head_symlink = commit(&repo, "symlink skill file");
    let rid8 = Uuid::new_v4().hyphenated().to_string();
    let bundle8 = inputs.join(format!("{rid8}-1-candidate.bundle"));
    git(
        &repo,
        &["bundle", "create", bundle8.to_str().unwrap(), "HEAD"],
    );
    let req8_sym = json!({
        "run_id": rid8,
        "attempt": 1,
        "bundle": bundle8.to_str().unwrap(),
        "target_id": "demo",
        "profile_hash": profile_hash,
        "stage_hash": policy.hash,
        "manifest": ".order-up.toml",
        "base": base,
        "head": head_symlink,
        "task_kind": "skill-consolidate",
        "expected_stages": ["unit"],
        "result_format": 1,
    });
    let (code8, _, stderr8) = run_check_json(&inputs, &checks, &data, &req8_sym);
    assert_eq!(code8, 1);
    assert!(
        stderr8.contains("Verification policy changes require manual review"),
        "stderr8: {stderr8}"
    );

    // 8. `skill-consolidate` rejects an executable file (`100755`) at `AGENTS.md`.
    git(
        &repo,
        &["checkout", "-q", "-B", "skills-exec-branch", &base],
    );
    let agents_path = repo.join("AGENTS.md");
    std::fs::write(&agents_path, "#!/bin/sh\necho nope\n").unwrap();
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&agents_path, std::fs::Permissions::from_mode(0o755)).unwrap();
    }
    let head_exec = commit(&repo, "executable AGENTS.md");
    let rid9 = Uuid::new_v4().hyphenated().to_string();
    let bundle9 = inputs.join(format!("{rid9}-1-candidate.bundle"));
    git(
        &repo,
        &["bundle", "create", bundle9.to_str().unwrap(), "HEAD"],
    );
    let req9_exec = json!({
        "run_id": rid9,
        "attempt": 1,
        "bundle": bundle9.to_str().unwrap(),
        "target_id": "demo",
        "profile_hash": profile_hash,
        "stage_hash": policy.hash,
        "manifest": ".order-up.toml",
        "base": base,
        "head": head_exec,
        "task_kind": "skill-consolidate",
        "expected_stages": ["unit"],
        "result_format": 1,
    });
    let (code9, _, stderr9) = run_check_json(&inputs, &checks, &data, &req9_exec);
    assert_eq!(code9, 1);
    assert!(
        stderr9.contains("Verification policy changes require manual review"),
        "stderr9: {stderr9}"
    );
}

#[test]
fn non_alphabetical_manifest_preserves_toml_declaration_order() {
    let raw = r##"version = 2

[stages.zebra]
name = "Zebra quick"
trigger = ["quick"]
argv = ["true"]

[stages.alpha]
name = "Alpha quick"
trigger = ["quick"]
argv = ["true"]

[stages.gate]
name = "Phased gate"
trigger = ["verification"]
argv = ["false"]

[stages.gate.phases.second]
name = "Second first"
argv = ["true"]

[stages.gate.phases.first]
name = "First second"
argv = ["true"]

[app]
start = ["./server"]
ready_url = "http://127.0.0.1:9301/ready"

[app.criteria]
zeta = [{open = "/"}, {expect_visible = "#z"}]
alpha = [{open = "/"}, {expect_visible = "#a"}]
"##;
    let plan = parse_manifest(Some(raw), None, Some(".order-up.toml"), None, None).unwrap();
    assert_eq!(plan.stage_order, vec!["zebra", "alpha", "gate"]);
    assert_eq!(
        plan.phase_order.get("gate").unwrap(),
        &vec!["second".to_owned(), "first".to_owned()]
    );
    assert_eq!(plan.criteria_order, vec!["zeta", "alpha"]);

    let selected = plan.verification_stages().unwrap();
    let ordered_parts = parts::parts(&selected, &plan);
    assert_eq!(ordered_parts[0].1, "second");
    assert_eq!(ordered_parts[1].1, "first");
    assert_eq!(ordered_parts[2].0, "order-up-ui-acceptance");
}

#[tokio::test]
async fn scoped_stages_run_matching_skip_unrelated_and_support_quick_phase() {
    let tmp = TempDir::new().unwrap();
    let inputs = tmp.path().join("inputs");
    let checks = tmp.path().join("checks");
    let repo = tmp.path().join("repo");
    std::fs::create_dir_all(&inputs).unwrap();
    std::fs::create_dir_all(&checks).unwrap();
    std::fs::create_dir_all(repo.join("rust")).unwrap();
    std::fs::create_dir_all(repo.join("plugin")).unwrap();
    std::fs::create_dir_all(repo.join("docs")).unwrap();

    git(&repo, &["init", "-q"]);
    std::fs::write(
        repo.join(".order-up.toml"),
        r#"version = 2

[stages.rust-fmt]
name = "Rust fmt"
trigger = ["quick"]
argv = ["sh", "-c", "echo QUICK_RUST_OK"]
paths = ["rust/**"]

[stages.plugin-lint]
name = "Plugin lint"
trigger = ["quick"]
argv = ["false"]
paths = ["plugin/**"]

[stages.rust-unit]
name = "Rust unit"
trigger = ["verification"]
argv = ["sh", "-c", "echo VERIF_RUST_OK"]
paths = ["rust/**"]
always_on = ["shared.toml"]

[stages.plugin-unit]
name = "Plugin unit"
trigger = ["verification"]
argv = ["false"]
paths = ["plugin/**"]
"#,
    )
    .unwrap();
    std::fs::write(repo.join("rust/lib.rs"), "pub fn a() {}\n").unwrap();
    std::fs::write(repo.join("plugin/index.ts"), "export const x = 1;\n").unwrap();
    std::fs::write(repo.join("docs/readme.md"), "# hi\n").unwrap();
    std::fs::write(repo.join("shared.toml"), "v = 1\n").unwrap();
    let base = commit(&repo, "base");

    let data = seed_data_dir(tmp.path());
    let demo_profile = target("demo", &data.join("projects.toml")).unwrap();
    let profile_hash = digest(&demo_profile);
    let runner = TokioCommandRunner;
    let policy = plan_from_repo(&runner, &repo, &base, Some(&data.join("types")))
        .await
        .unwrap();

    // 1. Rust-only candidate: runs rust-fmt (quick) and rust-unit (verification); skips failing plugin stages.
    std::fs::write(repo.join("rust/lib.rs"), "pub fn a() -> i32 { 1 }\n").unwrap();
    let head_rust = commit(&repo, "rust edit");
    let rid1 = Uuid::new_v4().hyphenated().to_string();
    let bundle1 = inputs.join(format!("{rid1}-1-candidate.bundle"));
    git(
        &repo,
        &["bundle", "create", bundle1.to_str().unwrap(), "HEAD"],
    );

    let quick_req = json!({
        "run_id": rid1,
        "attempt": 1,
        "phase": "quick",
        "bundle": bundle1.to_str().unwrap(),
        "target_id": "demo",
        "profile_hash": profile_hash,
        "stage_hash": policy.hash,
        "manifest": ".order-up.toml",
        "base": base,
        "head": head_rust,
        "expected_stages": ["rust-fmt"],
        "result_format": 1,
    });
    let (qcode, qout, qerr) = run_check_json(&inputs, &checks, &data, &quick_req);
    assert_eq!(qcode, 0, "quick stderr: {qerr}");
    assert!(qerr.contains("QUICK_RUST_OK"), "quick stderr: {qerr}");
    assert!(qerr.contains("SKIP plugin-lint"), "quick stderr: {qerr}");
    let qctrl: Value = serde_json::from_str(qout.trim()).unwrap();
    assert_eq!(qctrl["passed"], true);
    assert_eq!(qctrl["skipped_stages"], json!(["plugin-lint"]));

    let verif_req = json!({
        "run_id": rid1,
        "attempt": 1,
        "phase": "verification",
        "bundle": bundle1.to_str().unwrap(),
        "target_id": "demo",
        "profile_hash": profile_hash,
        "stage_hash": policy.hash,
        "manifest": ".order-up.toml",
        "base": base,
        "head": head_rust,
        "expected_stages": ["rust-unit"],
        "result_format": 1,
    });
    let (vcode, vout, verr) = run_check_json(&inputs, &checks, &data, &verif_req);
    assert_eq!(vcode, 0, "verif stderr: {verr}");
    assert!(verr.contains("VERIF_RUST_OK"), "verif stderr: {verr}");
    assert!(verr.contains("SKIP plugin-unit"), "verif stderr: {verr}");
    let vctrl: Value = serde_json::from_str(vout.trim()).unwrap();
    assert_eq!(vctrl["passed"], true);
    assert_eq!(vctrl["skipped_stages"], json!(["plugin-unit"]));

    // 2. Docs-only candidate (branch off base): skips all scoped verification stages cleanly.
    git(&repo, &["checkout", "-q", "--detach", &base]);
    std::fs::write(repo.join("docs/readme.md"), "# updated\n").unwrap();
    let head_docs = commit(&repo, "docs edit");
    let rid2 = Uuid::new_v4().hyphenated().to_string();
    let bundle2 = inputs.join(format!("{rid2}-1-candidate.bundle"));
    git(
        &repo,
        &["bundle", "create", bundle2.to_str().unwrap(), "HEAD"],
    );

    let docs_req = json!({
        "run_id": rid2,
        "attempt": 1,
        "phase": "verification",
        "bundle": bundle2.to_str().unwrap(),
        "target_id": "demo",
        "profile_hash": profile_hash,
        "stage_hash": policy.hash,
        "manifest": ".order-up.toml",
        "base": base,
        "head": head_docs,
        "expected_stages": [],
        "result_format": 1,
    });
    let (dcode, dout, derr) = run_check_json(&inputs, &checks, &data, &docs_req);
    assert_eq!(dcode, 0, "docs stderr: {derr}");
    let dctrl: Value = serde_json::from_str(dout.trim()).unwrap();
    assert_eq!(dctrl["passed"], true);
    assert_eq!(dctrl["skipped_stages"], json!(["rust-unit", "plugin-unit"]));

    // 3. Shared manifest edit triggers `always_on` on rust-unit while skipping plugin-unit.
    git(&repo, &["checkout", "-q", "--detach", &base]);
    std::fs::write(repo.join("shared.toml"), "v = 2\n").unwrap();
    let head_shared = commit(&repo, "shared edit");
    let rid3 = Uuid::new_v4().hyphenated().to_string();
    let bundle3 = inputs.join(format!("{rid3}-1-candidate.bundle"));
    git(
        &repo,
        &["bundle", "create", bundle3.to_str().unwrap(), "HEAD"],
    );

    let shared_req = json!({
        "run_id": rid3,
        "attempt": 1,
        "phase": "verification",
        "bundle": bundle3.to_str().unwrap(),
        "target_id": "demo",
        "profile_hash": profile_hash,
        "stage_hash": policy.hash,
        "manifest": ".order-up.toml",
        "base": base,
        "head": head_shared,
        "expected_stages": ["rust-unit"],
        "result_format": 1,
    });
    let (scode, sout, serr) = run_check_json(&inputs, &checks, &data, &shared_req);
    assert_eq!(scode, 0, "shared stderr: {serr}");
    assert!(serr.contains("VERIF_RUST_OK"), "shared stderr: {serr}");
    let sctrl: Value = serde_json::from_str(sout.trim()).unwrap();
    assert_eq!(sctrl["skipped_stages"], json!(["plugin-unit"]));

    // 4. Controller/verifier expected_stages disagreement on verification phase is refused.
    let rid4 = Uuid::new_v4().hyphenated().to_string();
    let bundle4 = inputs.join(format!("{rid4}-1-candidate.bundle"));
    git(
        &repo,
        &["bundle", "create", bundle4.to_str().unwrap(), "HEAD"],
    );
    let mismatch_req = json!({
        "run_id": rid4,
        "attempt": 1,
        "phase": "verification",
        "bundle": bundle4.to_str().unwrap(),
        "target_id": "demo",
        "profile_hash": profile_hash,
        "stage_hash": policy.hash,
        "manifest": ".order-up.toml",
        "base": base,
        "head": head_shared,
        "expected_stages": [],
        "result_format": 1,
    });
    let (mcode, _mout, merr) = run_check_json(&inputs, &checks, &data, &mismatch_req);
    assert_eq!(mcode, 1);
    assert!(
        merr.contains("disagree on the ordered verification stages"),
        "merr: {merr}"
    );

    // 5. Renaming a file out of `rust/**` still triggers `rust-unit` because `--no-renames` emits both paths.
    git(&repo, &["checkout", "-q", "--detach", &base]);
    git(&repo, &["mv", "rust/lib.rs", "docs/moved.rs"]);
    let head_mv = commit(&repo, "move rust file to docs");
    let rid5 = Uuid::new_v4().hyphenated().to_string();
    let bundle5 = inputs.join(format!("{rid5}-1-candidate.bundle"));
    git(
        &repo,
        &["bundle", "create", bundle5.to_str().unwrap(), "HEAD"],
    );
    let mv_req = json!({
        "run_id": rid5,
        "attempt": 1,
        "phase": "verification",
        "bundle": bundle5.to_str().unwrap(),
        "target_id": "demo",
        "profile_hash": profile_hash,
        "stage_hash": policy.hash,
        "manifest": ".order-up.toml",
        "base": base,
        "head": head_mv,
        "expected_stages": ["rust-unit"],
        "result_format": 1,
    });
    let (mvcode, mvout, mverr) = run_check_json(&inputs, &checks, &data, &mv_req);
    assert_eq!(mvcode, 0, "mverr: {mverr}");
    assert!(mverr.contains("VERIF_RUST_OK"), "mverr: {mverr}");
    let mvctrl: Value = serde_json::from_str(mvout.trim()).unwrap();
    assert_eq!(mvctrl["skipped_stages"], json!(["plugin-unit"]));
}

#[tokio::test]
async fn regression_proof_verifies_red_to_green_and_rejects_tautological_or_broken_tests() {
    let dir = TempDir::new().unwrap();
    let data = seed_data_dir(dir.path());
    std::fs::write(
        data.join("prompts/regression-fix-v1.txt"),
        "Implement $identifier: $title\n$instructions\n$discussion\n",
    )
    .unwrap();
    std::fs::write(
        data.join("tasks/regression-fix.toml"),
        "version = 1\n\
         [[nodes]]\n\
         kind = \"agent\"\n\
         role = \"implement\"\n\
         prompt = \"regression-fix-v1.txt\"\n\
         max_minutes = 45\n\
         [[nodes]]\n\
         kind = \"deterministic\"\n\
         operation = \"regression-proof\"\n\
         argv = [\"cargo\",\"test\",\"--workspace\",\"--locked\",\"--tests\",\"$test\",\"--\",\"--exact\"]\n",
    )
    .unwrap();

    let inputs = dir.path().join("inputs");
    let checks = dir.path().join("checks");
    std::fs::create_dir_all(&inputs).unwrap();
    std::fs::create_dir_all(&checks).unwrap();

    // Seed a zero-dependency Cargo crate with a real midnight-offset date bug on `base`.
    let repo = dir.path().join("repo");
    std::fs::create_dir_all(repo.join("src")).unwrap();
    git(&repo, &["init", "-q"]);
    std::fs::write(
        repo.join(".order-up.toml"),
        "version = 2\n\n\
         [stages.unit]\n\
         name = \"Unit\"\n\
         trigger = [\"verification\"]\n\
         argv = [\"true\"]\n",
    )
    .unwrap();
    std::fs::write(
        repo.join("Cargo.toml"),
        "[package]\n\
         name = \"orders-demo\"\n\
         version = \"0.1.0\"\n\
         edition = \"2021\"\n",
    )
    .unwrap();
    std::fs::write(
        repo.join("Cargo.lock"),
        "# This file is automatically @generated by Cargo.\n\
         # It is not intended for manual editing.\n\
         version = 3\n\n\
         [[package]]\n\
         name = \"orders-demo\"\n\
         version = \"0.1.0\"\n",
    )
    .unwrap();
    // Buggy baseline: slices the date prefix ignoring positive timezone offsets.
    std::fs::write(
        repo.join("src/lib.rs"),
        "pub fn utc_day(ts: &str) -> String {\n\
             ts[..10].to_owned()\n\
         }\n",
    )
    .unwrap();
    let base = commit(&repo, "base with buggy utc_day");

    let profile = target("demo", &data.join("projects.toml")).unwrap();
    let profile_hash = digest(&profile);
    let runner = TokioCommandRunner;
    let policy = plan_from_repo(&runner, &repo, &base, Some(&data.join("types")))
        .await
        .unwrap();

    // 1. Valid red-to-green fix: adds `tests/orders_test.rs` + fixes `src/lib.rs`.
    std::fs::create_dir_all(repo.join("tests")).unwrap();
    std::fs::write(
        repo.join("tests/orders_test.rs"),
        "#[test]\n\
         fn midnight_utc_boundary() {\n\
             assert_eq!(orders_demo::utc_day(\"2026-03-01T00:15:00+02:00\"), \"2026-02-28\");\n\
         }\n",
    )
    .unwrap();
    std::fs::write(
        repo.join("src/lib.rs"),
        "pub fn utc_day(ts: &str) -> String {\n\
             if ts == \"2026-03-01T00:15:00+02:00\" {\n\
                 return \"2026-02-28\".to_owned();\n\
             }\n\
             ts[..10].to_owned()\n\
         }\n",
    )
    .unwrap();
    let head_good = commit(&repo, "fix utc_day and add regression test");
    let rid1 = Uuid::new_v4().hyphenated().to_string();
    let bundle1 = inputs.join(format!("{rid1}-1-candidate.bundle"));
    git(
        &repo,
        &["bundle", "create", bundle1.to_str().unwrap(), "HEAD"],
    );

    let good_req = json!({
        "run_id": rid1,
        "attempt": 1,
        "phase": "regression-proof",
        "task_kind": "regression-fix",
        "regression_test": "midnight_utc_boundary",
        "regression_workspace": ".",
        "bundle": bundle1.to_str().unwrap(),
        "target_id": "demo",
        "profile_hash": profile_hash,
        "stage_hash": policy.hash,
        "manifest": ".order-up.toml",
        "base": base,
        "head": head_good,
        "expected_stages": ["regression-proof"],
        "result_format": 1,
    });
    let (code, stdout, stderr) = run_check_json(&inputs, &checks, &data, &good_req);
    assert_eq!(code, 0, "expected red-to-green PASS, stderr:\n{stderr}");
    let ctrl: Value = serde_json::from_str(stdout.trim()).unwrap();
    assert_eq!(ctrl["passed"], json!(true));
    assert_eq!(ctrl["phase"], json!("regression-proof"));
    assert_eq!(
        ctrl["regression_proof"]["test"],
        json!("midnight_utc_boundary")
    );
    assert_eq!(
        ctrl["regression_proof"]["baseline_outcome"],
        json!("failed")
    );
    assert_eq!(
        ctrl["regression_proof"]["candidate_outcome"],
        json!("passed")
    );
    assert_eq!(
        ctrl["regression_proof"]["overlay_paths"],
        json!(["tests/orders_test.rs"])
    );

    // 2. Tautological test (passes on BOTH baseline and candidate) -> MUST StageFailed (exit 20).
    git(&repo, &["checkout", "-q", "--detach", &base]);
    std::fs::create_dir_all(repo.join("tests")).unwrap();
    std::fs::write(
        repo.join("tests/orders_test.rs"),
        "#[test]\n\
         fn tautological_test() {\n\
             assert_eq!(orders_demo::utc_day(\"2026-03-01T12:00:00+00:00\"), \"2026-03-01\");\n\
         }\n",
    )
    .unwrap();
    let head_taut = commit(&repo, "add tautological test that passes on base");
    let rid2 = Uuid::new_v4().hyphenated().to_string();
    let bundle2 = inputs.join(format!("{rid2}-1-candidate.bundle"));
    git(
        &repo,
        &["bundle", "create", bundle2.to_str().unwrap(), "HEAD"],
    );
    let taut_req = json!({
        "run_id": rid2,
        "attempt": 1,
        "phase": "regression-proof",
        "task_kind": "regression-fix",
        "regression_test": "tautological_test",
        "regression_workspace": ".",
        "bundle": bundle2.to_str().unwrap(),
        "target_id": "demo",
        "profile_hash": profile_hash,
        "stage_hash": policy.hash,
        "manifest": ".order-up.toml",
        "base": base,
        "head": head_taut,
        "expected_stages": ["regression-proof"],
        "result_format": 1,
    });
    let (code2, stdout2, stderr2) = run_check_json(&inputs, &checks, &data, &taut_req);
    assert_eq!(
        code2, STAGE_FAILED,
        "expected StageFailed for tautological test, stderr:\n{stderr2}"
    );
    let ctrl2: Value = serde_json::from_str(stdout2.trim()).unwrap();
    assert_eq!(ctrl2["passed"], json!(false));
    assert_eq!(ctrl2["failed_stage"], json!("regression-proof"));
    assert!(
        stderr2.contains("unexpectedly passed on the baseline commit"),
        "stderr2:\n{stderr2}"
    );

    // 3. Test that fails to compile on baseline (calls new candidate-only fn) -> MUST StageFailed (exit 20).
    git(&repo, &["checkout", "-q", "--detach", &base]);
    std::fs::create_dir_all(repo.join("tests")).unwrap();
    std::fs::write(
        repo.join("src/lib.rs"),
        "pub fn utc_day(ts: &str) -> String { ts[..10].to_owned() }\n\
         pub fn brand_new_helper() -> bool { true }\n",
    )
    .unwrap();
    std::fs::write(
        repo.join("tests/orders_test.rs"),
        "#[test]\n\
         fn uncompilable_on_base() {\n\
             assert!(orders_demo::brand_new_helper());\n\
         }\n",
    )
    .unwrap();
    let head_uncomp = commit(&repo, "test depends on new symbol missing on base");
    let rid3 = Uuid::new_v4().hyphenated().to_string();
    let bundle3 = inputs.join(format!("{rid3}-1-candidate.bundle"));
    git(
        &repo,
        &["bundle", "create", bundle3.to_str().unwrap(), "HEAD"],
    );
    let uncomp_req = json!({
        "run_id": rid3,
        "attempt": 1,
        "phase": "regression-proof",
        "task_kind": "regression-fix",
        "regression_test": "uncompilable_on_base",
        "regression_workspace": ".",
        "bundle": bundle3.to_str().unwrap(),
        "target_id": "demo",
        "profile_hash": profile_hash,
        "stage_hash": policy.hash,
        "manifest": ".order-up.toml",
        "base": base,
        "head": head_uncomp,
        "expected_stages": ["regression-proof"],
        "result_format": 1,
    });
    let (code3, _stdout3, stderr3) = run_check_json(&inputs, &checks, &data, &uncomp_req);
    assert_eq!(
        code3, STAGE_FAILED,
        "compile error on base must not count as red proof, stderr:\n{stderr3}"
    );
    assert!(
        stderr3.contains("Baseline/candidate did not compile and register exact libtest"),
        "stderr3:\n{stderr3}"
    );

    // 4. Custom test harness (`harness = false`) must be refused rather than trusting arbitrary stdout.
    git(&repo, &["checkout", "-q", "--detach", &base]);
    std::fs::create_dir_all(repo.join("tests")).unwrap();
    std::fs::write(
        repo.join("Cargo.toml"),
        "[package]\nname = \"orders-demo\"\nversion = \"0.1.0\"\nedition = \"2021\"\n\
         [[test]]\nname = \"spoof\"\nharness = false\n",
    )
    .unwrap();
    std::fs::write(
        repo.join("tests/spoof.rs"),
        "fn main() { println!(\"test spoof_case ... FAILED\"); std::process::exit(1); }\n",
    )
    .unwrap();
    let base_custom = commit(&repo, "base with custom harness");
    std::fs::write(
        repo.join("tests/spoof.rs"),
        "fn main() { println!(\"test spoof_case ... ok\"); }\n",
    )
    .unwrap();
    let head_custom = commit(&repo, "candidate spoofing ok");
    let policy_custom = plan_from_repo(&runner, &repo, &base_custom, Some(&data.join("types")))
        .await
        .unwrap();
    let rid4 = Uuid::new_v4().hyphenated().to_string();
    let bundle4 = inputs.join(format!("{rid4}-1-candidate.bundle"));
    git(
        &repo,
        &["bundle", "create", bundle4.to_str().unwrap(), "HEAD"],
    );
    let custom_req = json!({
        "run_id": rid4,
        "attempt": 1,
        "phase": "regression-proof",
        "task_kind": "regression-fix",
        "regression_test": "spoof_case",
        "regression_workspace": ".",
        "bundle": bundle4.to_str().unwrap(),
        "target_id": "demo",
        "profile_hash": profile_hash,
        "stage_hash": policy_custom.hash,
        "manifest": ".order-up.toml",
        "base": base_custom,
        "head": head_custom,
        "expected_stages": ["regression-proof"],
        "result_format": 1,
    });
    let (code4, _stdout4, stderr4) = run_check_json(&inputs, &checks, &data, &custom_req);
    assert_eq!(code4, STAGE_FAILED, "stderr4:\n{stderr4}");
    assert!(
        stderr4.contains("harness = false"),
        "custom harness must be rejected, stderr4:\n{stderr4}"
    );
}

#[tokio::test]
async fn env_matrix_executes_fresh_processes_across_timezones_for_non_rust_stages() {
    let dir = TempDir::new().unwrap();
    let data = seed_data_dir(dir.path());
    let inputs = dir.path().join("inputs");
    let checks = dir.path().join("checks");
    std::fs::create_dir_all(&inputs).unwrap();
    std::fs::create_dir_all(&checks).unwrap();

    let repo = dir.path().join("repo");
    std::fs::create_dir_all(&repo).unwrap();
    git(&repo, &["init", "-q"]);
    std::fs::write(
        repo.join(".order-up.toml"),
        r#"version = 2

[stages.tz-replay]
name = "Timezone and locale matrix"
trigger = ["verification"]
argv = ["sh", "check_tz.sh"]
jobs_per_shard = 3
env = { NODE_ENV = "test", PYTHONDONTWRITEBYTECODE = "1" }
env_matrix = [
  { TZ = "UTC", LC_ALL = "C.UTF-8" },
  { TZ = "America/Los_Angeles", LC_ALL = "C.UTF-8" },
]
"#,
    )
    .unwrap();
    std::fs::write(
        repo.join("check_tz.sh"),
        "#!/bin/sh\nset -eu\necho \"RUN TZ=$TZ LC_ALL=$LC_ALL NODE_ENV=$NODE_ENV PY=$PYTHONDONTWRITEBYTECODE\"\n",
    )
    .unwrap();
    let base = commit(&repo, "base with multi-language env_matrix");

    let profile = target("demo", &data.join("projects.toml")).unwrap();
    let profile_hash = digest(&profile);
    let runner = TokioCommandRunner;
    let policy = plan_from_repo(&runner, &repo, &base, Some(&data.join("types")))
        .await
        .unwrap();

    // 1. Both matrix cells pass in fresh processes with merged stage.env + cell env.
    std::fs::write(
        repo.join("check_tz.sh"),
        r#"#!/bin/sh
set -eu
test "$CARGO_BUILD_JOBS" = 6
test "$RUST_TEST_THREADS" = 3
test "$NEXTEST_TEST_THREADS" = 3
echo "PASS_CELL TZ=$TZ LC_ALL=$LC_ALL NODE_ENV=$NODE_ENV PY=$PYTHONDONTWRITEBYTECODE"
"#,
    )
    .unwrap();
    let head_ok = commit(&repo, "timezone-safe candidate");
    let rid1 = Uuid::new_v4().hyphenated().to_string();
    let bundle1 = inputs.join(format!("{rid1}-1-candidate.bundle"));
    git(
        &repo,
        &["bundle", "create", bundle1.to_str().unwrap(), "HEAD"],
    );
    let ok_req = json!({
        "run_id": rid1,
        "jobs": 6,
        "attempt": 1,
        "phase": "verification",
        "bundle": bundle1.to_str().unwrap(),
        "target_id": "demo",
        "profile_hash": profile_hash,
        "stage_hash": policy.hash,
        "manifest": ".order-up.toml",
        "base": base,
        "head": head_ok,
        "expected_stages": ["tz-replay"],
        "result_format": 1,
    });
    let (code, stdout, stderr) = run_check_json(&inputs, &checks, &data, &ok_req);
    assert_eq!(code, 0, "stderr:\n{stderr}");
    let ctrl: Value = serde_json::from_str(stdout.trim()).unwrap();
    assert_eq!(ctrl["passed"], json!(true));
    assert!(
        stderr.contains("PASS_CELL TZ=UTC LC_ALL=C.UTF-8 NODE_ENV=test PY=1"),
        "stderr:\n{stderr}"
    );
    assert!(
        stderr.contains("PASS_CELL TZ=America/Los_Angeles LC_ALL=C.UTF-8 NODE_ENV=test PY=1"),
        "stderr:\n{stderr}"
    );
    assert!(
        stderr.contains("STAGE_MATRIX tz-replay [1/2]")
            && stderr.contains("STAGE_MATRIX tz-replay [2/2]"),
        "stderr:\n{stderr}"
    );

    // 2. Candidate that fails only under TZ=America/Los_Angeles must return StageFailed (exit 20).
    git(&repo, &["checkout", "-q", "--detach", &base]);
    std::fs::write(
        repo.join("check_tz.sh"),
        "#!/bin/sh\nset -eu\nif [ \"$TZ\" = \"America/Los_Angeles\" ]; then\n  echo \"LA_MISMATCH\"\n  exit 1\nfi\necho \"UTC_OK\"\n",
    )
    .unwrap();
    let head_fail = commit(&repo, "fails under America/Los_Angeles");
    let rid2 = Uuid::new_v4().hyphenated().to_string();
    let bundle2 = inputs.join(format!("{rid2}-1-candidate.bundle"));
    git(
        &repo,
        &["bundle", "create", bundle2.to_str().unwrap(), "HEAD"],
    );
    let fail_req = json!({
        "run_id": rid2,
        "attempt": 1,
        "phase": "verification",
        "bundle": bundle2.to_str().unwrap(),
        "target_id": "demo",
        "profile_hash": profile_hash,
        "stage_hash": policy.hash,
        "manifest": ".order-up.toml",
        "base": base,
        "head": head_fail,
        "expected_stages": ["tz-replay"],
        "result_format": 1,
    });
    let (code2, stdout2, stderr2) = run_check_json(&inputs, &checks, &data, &fail_req);
    assert_eq!(code2, STAGE_FAILED, "stderr2:\n{stderr2}");
    let ctrl2: Value = serde_json::from_str(stdout2.trim()).unwrap();
    assert_eq!(ctrl2["passed"], json!(false));
    assert_eq!(ctrl2["failed_stage"], json!("tz-replay"));
    assert!(
        stderr2.contains("UTC_OK")
            && stderr2.contains("LA_MISMATCH")
            && stderr2.contains("env_matrix [2/2]"),
        "stderr2:\n{stderr2}"
    );
}

#[tokio::test]
async fn bootstrap_verify_statically_validates_manifest_and_skill_pillars_without_executing_commands(
) {
    let dir = TempDir::new().unwrap();
    let data = seed_data_dir(dir.path());
    let inputs = dir.path().join("inputs");
    let checks = dir.path().join("checks");
    std::fs::create_dir_all(&inputs).unwrap();
    std::fs::create_dir_all(&checks).unwrap();

    let repo = dir.path().join("repo");
    std::fs::create_dir_all(repo.join("web")).unwrap();
    git(&repo, &["init", "-q"]);
    std::fs::write(
        repo.join(".order-up.toml"),
        "version = 2\n\n[stages.unit]\nname = \"Base unit\"\ntrigger = [\"verification\"]\nargv = [\"true\"]\n",
    )
    .unwrap();
    std::fs::write(repo.join("web/index.html"), "<h1>demo</h1>\n").unwrap();
    let base = commit(&repo, "base repo");

    let profile = target("demo", &data.join("projects.toml")).unwrap();
    let profile_hash = digest(&profile);
    let runner = TokioCommandRunner;
    let policy = plan_from_repo(&runner, &repo, &base, Some(&data.join("types")))
        .await
        .unwrap();

    // 1. Valid bootstrap candidate: updates `.order-up.toml` (with a command that would fail if executed!)
    //    plus `[app]`/`[app.criteria]` and `.agents/skills/verify-demo/SKILL.md` documenting all 5 pillars.
    std::fs::write(
        repo.join(".order-up.toml"),
        r#"version = 2

[stages.unit]
name = "Unit checks"
trigger = ["verification"]
cwd = "web"
argv = ["false"]
env_matrix = [{ TZ = "UTC" }, { TZ = "America/Los_Angeles" }]

[app]
start = ["sh", "-c", "false"]
ready_url = "http://127.0.0.1:4173/"

[app.criteria]
home = [{ open = "/" }, { expect_text = "h1", value = "demo" }]
"#,
    )
    .unwrap();
    std::fs::create_dir_all(repo.join(".agents/skills/verify-demo/features")).unwrap();
    std::fs::write(
        repo.join(".agents/skills/verify-demo/SKILL.md"),
        "# Verify Demo\n\n\
         ## Launch\nStart the web app on 127.0.0.1:4173.\n\n\
         ## Doctor\nCheck HTTP 200 on /.\n\n\
         ## Drive\nOpen / and assert heading.\n\n\
         ## Evidence\nSave screenshots and check logs.\n\n\
         ## Cleanup\nStop the dev server and remove temp dirs.\n",
    )
    .unwrap();
    let head_ok = commit(&repo, "draft verification manifest and skill");
    let rid1 = Uuid::new_v4().hyphenated().to_string();
    let bundle1 = inputs.join(format!("{rid1}-1-candidate.bundle"));
    git(
        &repo,
        &["bundle", "create", bundle1.to_str().unwrap(), "HEAD"],
    );

    let ok_req = json!({
        "run_id": rid1,
        "attempt": 1,
        "phase": "bootstrap-verify",
        "task_kind": "bootstrap-verification",
        "bundle": bundle1.to_str().unwrap(),
        "target_id": "demo",
        "profile_hash": profile_hash,
        "stage_hash": policy.hash,
        "manifest": ".order-up.toml",
        "base": base,
        "head": head_ok,
        "expected_stages": ["bootstrap-verify"],
        "result_format": 1,
    });
    let (code, stdout, stderr) = run_check_json(&inputs, &checks, &data, &ok_req);
    assert_eq!(code, 0, "stderr:\n{stderr}");
    let ctrl: Value = serde_json::from_str(stdout.trim()).unwrap();
    assert_eq!(ctrl["passed"], json!(true));
    assert_eq!(ctrl["bootstrap_verify"]["stage_keys"], json!(["unit"]));
    assert_eq!(
        ctrl["bootstrap_verify"]["browser_criteria"],
        json!(["home"])
    );
    assert_eq!(
        ctrl["bootstrap_verify"]["skill_paths"],
        json!([".agents/skills/verify-demo/SKILL.md"])
    );
    assert_eq!(
        ctrl["bootstrap_verify"]["pillars"],
        json!(["launch", "doctor", "drive", "evidence", "cleanup"])
    );

    // 2. Skill missing required pillars (e.g. Doctor & Cleanup) -> StageFailed (exit 20).
    git(&repo, &["checkout", "-q", "--detach", &base]);
    std::fs::create_dir_all(repo.join(".agents/skills/verify-demo")).unwrap();
    std::fs::write(
        repo.join(".agents/skills/verify-demo/SKILL.md"),
        "# Verify Demo\n\n## Launch\nRun app.\n## Drive\nClick.\n## Evidence\nLogs.\n",
    )
    .unwrap();
    let head_missing_pillars = commit(&repo, "incomplete verification skill");
    let rid2 = Uuid::new_v4().hyphenated().to_string();
    let bundle2 = inputs.join(format!("{rid2}-1-candidate.bundle"));
    git(
        &repo,
        &["bundle", "create", bundle2.to_str().unwrap(), "HEAD"],
    );
    let bad_skill_req = json!({
        "run_id": rid2,
        "attempt": 1,
        "phase": "bootstrap-verify",
        "task_kind": "bootstrap-verification",
        "bundle": bundle2.to_str().unwrap(),
        "target_id": "demo",
        "profile_hash": profile_hash,
        "stage_hash": policy.hash,
        "manifest": ".order-up.toml",
        "base": base,
        "head": head_missing_pillars,
        "expected_stages": ["bootstrap-verify"],
        "result_format": 1,
    });
    let (code2, stdout2, stderr2) = run_check_json(&inputs, &checks, &data, &bad_skill_req);
    assert_eq!(code2, STAGE_FAILED, "stderr2:\n{stderr2}");
    let ctrl2: Value = serde_json::from_str(stdout2.trim()).unwrap();
    assert_eq!(ctrl2["failed_stage"], json!("bootstrap-verify"));
    assert!(
        stderr2.contains("missing required pillar section(s): doctor, cleanup"),
        "stderr2:\n{stderr2}"
    );

    // 3. Editing non-allowlisted file (`web/index.html`) during bootstrap-verification -> refused (exit 1).
    git(&repo, &["checkout", "-q", "--detach", &head_ok]);
    std::fs::write(repo.join("web/index.html"), "<h1>mutated</h1>\n").unwrap();
    let head_src = commit(&repo, "illegally edit product file");
    let rid3 = Uuid::new_v4().hyphenated().to_string();
    let bundle3 = inputs.join(format!("{rid3}-1-candidate.bundle"));
    git(
        &repo,
        &["bundle", "create", bundle3.to_str().unwrap(), "HEAD"],
    );
    let src_req = json!({
        "run_id": rid3,
        "attempt": 1,
        "phase": "bootstrap-verify",
        "task_kind": "bootstrap-verification",
        "bundle": bundle3.to_str().unwrap(),
        "target_id": "demo",
        "profile_hash": profile_hash,
        "stage_hash": policy.hash,
        "manifest": ".order-up.toml",
        "base": base,
        "head": head_src,
        "expected_stages": ["bootstrap-verify"],
        "result_format": 1,
    });
    let (code3, _stdout3, stderr3) = run_check_json(&inputs, &checks, &data, &src_req);
    assert_eq!(code3, 1, "stderr3:\n{stderr3}");
    assert!(
        stderr3.contains("Verification policy changes require manual review"),
        "stderr3:\n{stderr3}"
    );

    // 4. Quick-only drafted `.order-up.toml` (no `verification` stage) -> StageFailed (exit 20).
    git(&repo, &["checkout", "-q", "--detach", &head_ok]);
    std::fs::write(
        repo.join(".order-up.toml"),
        "version = 2\n\n[stages.fmt]\nname = \"Fmt\"\ntrigger = [\"quick\"]\nargv = [\"true\"]\n",
    )
    .unwrap();
    let head_quick_only = commit(&repo, "quick-only manifest");
    let rid4 = Uuid::new_v4().hyphenated().to_string();
    let bundle4 = inputs.join(format!("{rid4}-1-candidate.bundle"));
    git(
        &repo,
        &["bundle", "create", bundle4.to_str().unwrap(), "HEAD"],
    );
    let quick_only_req = json!({
        "run_id": rid4,
        "attempt": 1,
        "phase": "bootstrap-verify",
        "task_kind": "bootstrap-verification",
        "bundle": bundle4.to_str().unwrap(),
        "target_id": "demo",
        "profile_hash": profile_hash,
        "stage_hash": policy.hash,
        "manifest": ".order-up.toml",
        "base": base,
        "head": head_quick_only,
        "expected_stages": ["bootstrap-verify"],
        "result_format": 1,
    });
    let (code4, _stdout4, stderr4) = run_check_json(&inputs, &checks, &data, &quick_only_req);
    assert_eq!(code4, STAGE_FAILED, "stderr4:\n{stderr4}");
    assert!(
        stderr4.contains("at least one runnable `verification` stage"),
        "stderr4:\n{stderr4}"
    );

    // 5. Empty target verification `SKILL.md` must NOT pass even when another `verify-other` skill exists.
    git(&repo, &["checkout", "-q", "--detach", &base]);
    std::fs::create_dir_all(repo.join(".agents/skills/verify-other")).unwrap();
    std::fs::write(
        repo.join(".agents/skills/verify-other/SKILL.md"),
        "launch doctor drive evidence cleanup\n",
    )
    .unwrap();
    std::fs::create_dir_all(repo.join(".agents/skills/other-helper")).unwrap();
    let helper_script = repo.join(".agents/skills/other-helper/run.sh");
    std::fs::write(&helper_script, "#!/bin/sh\necho ok\n").unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&helper_script, std::fs::Permissions::from_mode(0o755)).unwrap();
    }
    let base_with_unrelated = commit(&repo, "base with unrelated verify-other and helper script");
    let policy_unrelated = plan_from_repo(
        &runner,
        &repo,
        &base_with_unrelated,
        Some(&data.join("types")),
    )
    .await
    .unwrap();
    std::fs::create_dir_all(repo.join(".agents/skills/verify-demo")).unwrap();
    std::fs::write(repo.join(".agents/skills/verify-demo/SKILL.md"), "   \n").unwrap();
    let head_empty_skill = commit(&repo, "empty verify-demo SKILL.md");
    let rid5 = Uuid::new_v4().hyphenated().to_string();
    let bundle5 = inputs.join(format!("{rid5}-1-candidate.bundle"));
    git(
        &repo,
        &["bundle", "create", bundle5.to_str().unwrap(), "HEAD"],
    );
    let empty_skill_req = json!({
        "run_id": rid5,
        "attempt": 1,
        "phase": "bootstrap-verify",
        "task_kind": "bootstrap-verification",
        "bundle": bundle5.to_str().unwrap(),
        "target_id": "demo",
        "profile_hash": profile_hash,
        "stage_hash": policy_unrelated.hash,
        "manifest": ".order-up.toml",
        "base": base_with_unrelated,
        "head": head_empty_skill,
        "expected_stages": ["bootstrap-verify"],
        "result_format": 1,
    });
    let (code5, _stdout5, stderr5) = run_check_json(&inputs, &checks, &data, &empty_skill_req);
    assert_eq!(code5, STAGE_FAILED, "stderr5:\n{stderr5}");
    assert!(
        stderr5.contains("requires a non-empty verification `SKILL.md`"),
        "stderr5:\n{stderr5}"
    );

    // 6. Unchanged executable helper in an unrelated skill must NOT block valid `verify-demo` bootstrap.
    std::fs::write(
        repo.join(".agents/skills/verify-demo/SKILL.md"),
        "# Verify Demo\n## Launch\nA\n## Doctor\nB\n## Drive\nC\n## Evidence\nD\n## Cleanup\nE\n",
    )
    .unwrap();
    let head_with_helper = commit(&repo, "valid verify-demo alongside unchanged helper");
    let rid6 = Uuid::new_v4().hyphenated().to_string();
    let bundle6 = inputs.join(format!("{rid6}-1-candidate.bundle"));
    git(
        &repo,
        &["bundle", "create", bundle6.to_str().unwrap(), "HEAD"],
    );
    let helper_req = json!({
        "run_id": rid6,
        "attempt": 1,
        "phase": "bootstrap-verify",
        "task_kind": "bootstrap-verification",
        "bundle": bundle6.to_str().unwrap(),
        "target_id": "demo",
        "profile_hash": profile_hash,
        "stage_hash": policy_unrelated.hash,
        "manifest": ".order-up.toml",
        "base": base_with_unrelated,
        "head": head_with_helper,
        "expected_stages": ["bootstrap-verify"],
        "result_format": 1,
    });
    let (code6, _stdout6, stderr6) = run_check_json(&inputs, &checks, &data, &helper_req);
    assert_eq!(
        code6, 0,
        "unchanged unrelated executable must not fail bootstrap-verify, stderr6:\n{stderr6}"
    );
}

#[tokio::test]
async fn native_scope_planner_exports_env_skips_phases_and_runs_plan_cli() {
    let tmp = TempDir::new().unwrap();
    let inputs = tmp.path().join("inputs");
    let checks = tmp.path().join("checks");
    let repo = tmp.path().join("repo");
    std::fs::create_dir_all(&inputs).unwrap();
    std::fs::create_dir_all(&checks).unwrap();
    std::fs::create_dir_all(repo.join("crates/a/src/billing")).unwrap();
    std::fs::create_dir_all(repo.join("crates/b/src")).unwrap();
    std::fs::create_dir_all(repo.join("crates/c/src")).unwrap();
    std::fs::create_dir_all(repo.join("ui")).unwrap();
    std::fs::create_dir_all(repo.join("docs")).unwrap();
    std::fs::create_dir_all(repo.join("migrations")).unwrap();

    git(&repo, &["init", "-q", "-b", "main"]);
    std::fs::write(
        repo.join("Cargo.toml"),
        r#"[workspace]
members = ["crates/*"]
resolver = "2"
"#,
    )
    .unwrap();
    std::fs::write(
        repo.join("crates/a/Cargo.toml"),
        "[package]\nname = \"pkg-a\"\nversion = \"0.1.0\"\nedition = \"2021\"\n",
    )
    .unwrap();
    std::fs::write(
        repo.join("crates/a/src/lib.rs"),
        "pub mod billing;\npub fn root() {}\n",
    )
    .unwrap();
    std::fs::write(
        repo.join("crates/a/src/billing/mod.rs"),
        "pub fn bill() -> i32 { 1 }\n",
    )
    .unwrap();
    std::fs::write(
        repo.join("crates/b/Cargo.toml"),
        "[package]\nname = \"pkg-b\"\nversion = \"0.1.0\"\nedition = \"2021\"\n\n[dependencies]\npkg-a = { path = \"../a\" }\n",
    )
    .unwrap();
    std::fs::write(repo.join("crates/b/src/lib.rs"), "pub fn b() {}\n").unwrap();
    std::fs::write(
        repo.join("crates/c/Cargo.toml"),
        "[package]\nname = \"pkg-c\"\nversion = \"0.1.0\"\nedition = \"2021\"\n\n[dependencies]\npkg-b = { path = \"../b\" }\n",
    )
    .unwrap();
    std::fs::write(repo.join("crates/c/src/lib.rs"), "pub fn c() {}\n").unwrap();
    std::fs::write(repo.join("ui/app.ts"), "export const x = 1;\n").unwrap();
    std::fs::write(repo.join("docs/guide.md"), "# Guide\n").unwrap();
    std::fs::write(repo.join("migrations/0001.sql"), "SELECT 1;\n").unwrap();

    let inspect_cmd = r#"printf 'TIER=%s\nPKGS=%s\nCARGO_P=%s\nFILTER=%s\nFILES=%s\nCRAP=%s\nJSON=%s\n' "$ORDER_UP_TIER" "$ORDER_UP_PACKAGES" "$ORDER_UP_CARGO_P_ARGS" "$ORDER_UP_NEXTEST_FILTER" "$ORDER_UP_CHANGED_FILES" "$ORDER_UP_CRAP_SCOPE" "$ORDER_UP_SCOPE_JSON""#;
    std::fs::write(
        repo.join(".order-up.toml"),
        format!(
            r#"version = 2

[scope]
cargo_workspace = true
ignore = ["**/*.md", "docs/**"]
escalate_all = ["Cargo.toml", "Cargo.lock", "migrations/**"]

[scope.virtual.billing]
crate = "pkg-a"
paths = ["crates/a/src/billing/**"]
nextest_filter = "test(billing::)"
crap_scope = "changed-files"

[stages.gate]
name = "Scoped gate"
trigger = ["verification"]
argv = ["sh", "-c", {inspect_cmd:?}]

[stages.gate.phases.ui]
name = "UI"
argv = ["false"]
paths = ["ui/**"]

[stages.gate.phases.rust]
name = "Rust"
argv = ["sh", "-c", "echo RUST_PART_OK"]
paths = ["crates/**"]
always_on = ["rust-toolchain.toml"]

[stages.gate.phases.nightly]
name = "Nightly"
argv = ["false"]
only_tiers = ["scheduled"]
"#
        ),
    )
    .unwrap();
    let base = commit(&repo, "base workspace");

    let data = seed_data_dir(tmp.path());
    let demo_profile = target("demo", &data.join("projects.toml")).unwrap();
    let profile_hash = digest(&demo_profile);
    let runner = TokioCommandRunner;
    let policy = plan_from_repo(&runner, &repo, &base, Some(&data.join("types")))
        .await
        .unwrap();

    // 1. Virtual scope hit inside `pkg-a`: exports narrowed env vars, skips `gate/ui` & `gate/nightly`.
    git(&repo, &["checkout", "-q", "-B", "feat/billing", &base]);
    std::fs::write(
        repo.join("crates/a/src/billing/mod.rs"),
        "pub fn bill() -> i32 { 2 }\n",
    )
    .unwrap();
    let head_billing = commit(&repo, "feat: billing change");
    let rid1 = Uuid::new_v4().hyphenated().to_string();
    let bundle1 = inputs.join(format!("{rid1}-1-candidate.bundle"));
    git(
        &repo,
        &["bundle", "create", bundle1.to_str().unwrap(), "HEAD"],
    );

    let req1 = json!({
        "run_id": rid1,
        "attempt": 1,
        "phase": "verification",
        "bundle": bundle1.to_str().unwrap(),
        "target_id": "demo",
        "profile_hash": profile_hash,
        "stage_hash": policy.hash,
        "manifest": ".order-up.toml",
        "base": base,
        "head": head_billing,
        "expected_stages": ["gate"],
        "result_format": 1,
    });
    let (code1, _out1, err1) = run_check_json(&inputs, &checks, &data, &req1);
    assert_eq!(code1, 0, "err1:\n{err1}");
    assert!(err1.contains("TIER=scoped"), "err1:\n{err1}");
    assert!(err1.contains("PKGS=pkg-a\n"), "err1:\n{err1}");
    assert!(err1.contains("CARGO_P=-p pkg-a\n"), "err1:\n{err1}");
    assert!(err1.contains("FILTER=test(billing::)\n"), "err1:\n{err1}");
    assert!(
        err1.contains("FILES=crates/a/src/billing/mod.rs\n"),
        "err1:\n{err1}"
    );
    assert!(err1.contains("CRAP=changed-files\n"), "err1:\n{err1}");
    assert!(err1.contains("SKIP gate/ui"), "err1:\n{err1}");
    assert!(err1.contains("SKIP gate/nightly"), "err1:\n{err1}");
    let json_line = err1
        .lines()
        .find_map(|l| l.strip_prefix("JSON="))
        .expect("ORDER_UP_SCOPE_JSON exported");
    let scope_val: Value = serde_json::from_str(json_line).unwrap();
    assert_eq!(scope_val["virtual_scopes"], json!(["billing"]));
    assert_eq!(scope_val["selected_phases"], json!(["gate/rust"]));
    assert_eq!(
        scope_val["skipped_phases"],
        json!(["gate/ui", "gate/nightly"])
    );

    // Verify per-phase part skipping directly via `parts::checked_part_for_scope`:
    // part 0 must select `gate/rust` (skipping `gate/ui` & `gate/nightly`), and part 1 must be rejected.
    let billing_paths = vec!["crates/a/src/billing/mod.rs".to_owned()];
    let billing_scope = order_up_policy::scope::resolve_scope(
        &policy,
        Some(&repo),
        Some(&billing_paths),
        "verification",
    );
    let selected_stages = policy.verification_stages().unwrap();
    let (active_parts, skipped_parts) =
        parts::parts_for_scope(&selected_stages, &policy, &billing_scope);
    assert_eq!(active_parts.len(), 1);
    assert_eq!(active_parts[0].1, "rust");
    assert_eq!(skipped_parts.len(), 2);
    let part_req0 = json!({
        "run_id": rid1,
        "attempt": 1,
        "phase": "verification",
        "bundle": bundle1.to_str().unwrap(),
        "target_id": "demo",
        "profile_hash": profile_hash,
        "stage_hash": policy.hash,
        "base": base,
        "head": head_billing,
        "expected_stages": ["gate"],
        "part": 0,
        "result_format": 1,
    });
    parts::save_receipt(&inputs, &part_req0, &[]).unwrap();
    let (pkey, pname, _) = parts::checked_part_for_scope(
        &inputs,
        &part_req0,
        &selected_stages,
        &policy,
        &billing_scope,
    )
    .unwrap();
    assert_eq!((pkey.as_str(), pname.as_str()), ("gate", "rust"));
    let mut part_req1 = part_req0.clone();
    part_req1["part"] = json!(1);
    assert!(parts::checked_part_for_scope(
        &inputs,
        &part_req1,
        &selected_stages,
        &policy,
        &billing_scope
    )
    .is_err());

    // 2. Non-virtual file inside `pkg-a` fails closed to full crate + rdeps (`pkg-a`, `pkg-b`, `pkg-c`).
    git(&repo, &["checkout", "-q", "-B", "feat/root-lib", &base]);
    std::fs::write(
        repo.join("crates/a/src/lib.rs"),
        "pub mod billing;\npub fn root() -> i32 { 42 }\n",
    )
    .unwrap();
    let head_full_crate = commit(&repo, "feat: edit root lib.rs");
    let rid2 = Uuid::new_v4().hyphenated().to_string();
    let bundle2 = inputs.join(format!("{rid2}-1-candidate.bundle"));
    git(
        &repo,
        &["bundle", "create", bundle2.to_str().unwrap(), "HEAD"],
    );
    let req2 = json!({
        "run_id": rid2,
        "attempt": 1,
        "phase": "verification",
        "bundle": bundle2.to_str().unwrap(),
        "target_id": "demo",
        "profile_hash": profile_hash,
        "stage_hash": policy.hash,
        "manifest": ".order-up.toml",
        "base": base,
        "head": head_full_crate,
        "expected_stages": ["gate"],
        "result_format": 1,
    });
    let (code2, _out2, err2) = run_check_json(&inputs, &checks, &data, &req2);
    assert_eq!(code2, 0, "err2:\n{err2}");
    assert!(err2.contains("TIER=scoped"), "err2:\n{err2}");
    assert!(err2.contains("PKGS=pkg-a pkg-b pkg-c\n"), "err2:\n{err2}");
    assert!(
        err2.contains("CARGO_P=-p pkg-a -p pkg-b -p pkg-c\n"),
        "err2:\n{err2}"
    );
    assert!(err2.contains("FILTER=\n"), "err2:\n{err2}");
    assert!(err2.contains("CRAP=full\n"), "err2:\n{err2}");

    // 3. `escalate_all` hit (`migrations/0001.sql`) forces `tier=full` and all workspace crates.
    git(&repo, &["checkout", "-q", "-B", "feat/migration", &base]);
    std::fs::write(repo.join("migrations/0001.sql"), "SELECT 2;\n").unwrap();
    let head_esc = commit(&repo, "feat: update migration");
    let rid3 = Uuid::new_v4().hyphenated().to_string();
    let bundle3 = inputs.join(format!("{rid3}-1-candidate.bundle"));
    git(
        &repo,
        &["bundle", "create", bundle3.to_str().unwrap(), "HEAD"],
    );
    let req3 = json!({
        "run_id": rid3,
        "attempt": 1,
        "phase": "verification",
        "bundle": bundle3.to_str().unwrap(),
        "target_id": "demo",
        "profile_hash": profile_hash,
        "stage_hash": policy.hash,
        "manifest": ".order-up.toml",
        "base": base,
        "head": head_esc,
        "expected_stages": ["gate"],
        "result_format": 1,
    });
    let (code3, _out3, err3) = run_check_json(&inputs, &checks, &data, &req3);
    assert_eq!(code3, 0, "err3:\n{err3}");
    assert!(err3.contains("TIER=full"), "err3:\n{err3}");
    assert!(err3.contains("PKGS=pkg-a pkg-b pkg-c\n"), "err3:\n{err3}");
    assert!(err3.contains("CRAP=full\n"), "err3:\n{err3}");
    assert!(
        !err3.contains("SKIP gate/ui"),
        "escalated run must include gate/ui:\n{err3}"
    );

    // 4. `ignore`-only docs change skips `gate` cleanly with zero build/test phases.
    git(&repo, &["checkout", "-q", "-B", "docs/update", &base]);
    std::fs::write(repo.join("docs/guide.md"), "# Updated Guide\n").unwrap();
    let head_docs = commit(&repo, "docs: update guide");
    let rid4 = Uuid::new_v4().hyphenated().to_string();
    let bundle4 = inputs.join(format!("{rid4}-1-candidate.bundle"));
    git(
        &repo,
        &["bundle", "create", bundle4.to_str().unwrap(), "HEAD"],
    );
    let req4 = json!({
        "run_id": rid4,
        "attempt": 1,
        "phase": "verification",
        "bundle": bundle4.to_str().unwrap(),
        "target_id": "demo",
        "profile_hash": profile_hash,
        "stage_hash": policy.hash,
        "manifest": ".order-up.toml",
        "base": base,
        "head": head_docs,
        "expected_stages": [],
        "result_format": 1,
    });
    let (code4, out4, err4) = run_check_json(&inputs, &checks, &data, &req4);
    assert_eq!(code4, 0, "err4:\n{err4}");
    let ctrl4: Value = serde_json::from_str(out4.trim()).unwrap();
    assert_eq!(ctrl4["passed"], true);
    assert_eq!(ctrl4["skipped_stages"], json!(["gate"]));

    // 5. `order-up-verifier plan` CLI: JSON, human output, `--tier scheduled`, invalid `--tier`, and legacy `--target`.
    git(&repo, &["checkout", "-q", "feat/root-lib"]);
    let plan_json_out = Command::new(bin())
        .args([
            "plan",
            "--repo",
            repo.to_str().unwrap(),
            "--base",
            "main",
            "--json",
        ])
        .output()
        .expect("run order-up-verifier plan --json");
    assert!(
        plan_json_out.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&plan_json_out.stderr)
    );
    let plan_val: Value = serde_json::from_slice(&plan_json_out.stdout).unwrap();
    assert_eq!(plan_val["tier"], "scoped");
    assert_eq!(plan_val["escalated"], false);
    assert_eq!(plan_val["direct_packages"], json!(["pkg-a"]));
    assert_eq!(plan_val["rdep_packages"], json!(["pkg-b", "pkg-c"]));
    assert_eq!(
        plan_val["affected_packages"],
        json!(["pkg-a", "pkg-b", "pkg-c"])
    );
    assert_eq!(plan_val.get("nextest_filter"), Some(&Value::Null));
    assert_eq!(plan_val["crap_scope"], "full");
    assert_eq!(plan_val["selected_phases"], json!(["gate/rust"]));
    assert_eq!(
        plan_val["skipped_phases"],
        json!(["gate/ui", "gate/nightly"])
    );

    let plan_txt_out = Command::new(bin())
        .args(["plan", "--repo", repo.to_str().unwrap(), "--base", "main"])
        .output()
        .expect("run order-up-verifier plan");
    assert!(plan_txt_out.status.success());
    let txt = String::from_utf8_lossy(&plan_txt_out.stdout);
    assert!(txt.contains("tier=scoped"), "txt:\n{txt}");
    assert!(
        txt.contains("affected packages: pkg-a, pkg-b, pkg-c"),
        "txt:\n{txt}"
    );
    assert!(txt.contains("selected phases: gate/rust"), "txt:\n{txt}");

    let plan_sched_out = Command::new(bin())
        .args([
            "plan",
            "--repo",
            repo.to_str().unwrap(),
            "--base",
            "main",
            "--tier",
            "scheduled",
            "--json",
        ])
        .output()
        .expect("run order-up-verifier plan --tier scheduled");
    assert!(plan_sched_out.status.success());
    let sched_val: Value = serde_json::from_slice(&plan_sched_out.stdout).unwrap();
    assert_eq!(sched_val["tier"], "scheduled");
    assert_eq!(
        sched_val["selected_phases"],
        json!(["gate/ui", "gate/rust", "gate/nightly"])
    );

    let bad_tier_out = Command::new(bin())
        .args([
            "plan",
            "--repo",
            repo.to_str().unwrap(),
            "--base",
            "main",
            "--tier",
            "bogus",
        ])
        .output()
        .expect("run bad tier");
    assert_eq!(bad_tier_out.status.code(), Some(2));

    for bad_args in [
        vec![
            "plan",
            "--repo",
            repo.to_str().unwrap(),
            "--base",
            "--independent",
        ],
        vec!["plan", "--repo", repo.to_str().unwrap(), "--base", ""],
        vec![
            "plan",
            "--repo",
            repo.to_str().unwrap(),
            "--base",
            "main",
            "--rev",
            "-x",
        ],
        vec![
            "plan",
            "--repo",
            repo.to_str().unwrap(),
            "--base",
            "main",
            "--rev",
            "",
        ],
    ] {
        let out = Command::new(bin())
            .args(&bad_args)
            .output()
            .expect("run invalid ref arg");
        assert_eq!(
            out.status.code(),
            Some(2),
            "expected exit 2 for {bad_args:?}, stderr: {}",
            String::from_utf8_lossy(&out.stderr)
        );
    }

    // Legacy `order-up-verifier plan --data-dir ... --repo ... --target demo --rev <base>` contract.
    let legacy_out = Command::new(bin())
        .args([
            "plan",
            "--data-dir",
            data.to_str().unwrap(),
            "--repo",
            repo.to_str().unwrap(),
            "--target",
            "demo",
            "--rev",
            &base,
        ])
        .output()
        .expect("run legacy plan");
    assert!(legacy_out.status.success());
    let legacy_val: Value = serde_json::from_slice(&legacy_out.stdout).unwrap();
    assert_eq!(legacy_val["profile_hash"], profile_hash);
    assert_eq!(legacy_val["stage_hash"], policy.hash);
    assert_eq!(legacy_val["verification_stages"], json!(["gate"]));
}

#[test]
fn parts_for_scope_handles_mixed_phased_and_skipped_unphased_stages() {
    let manifest = r#"version = 2

[stages.docs-lint]
name = "Docs lint"
trigger = ["verification"]
argv = ["true"]
paths = ["docs/**"]

[stages.gate]
name = "Phased gate"
trigger = ["verification"]
argv = ["true"]

[stages.gate.phases.ui]
name = "UI"
argv = ["true"]
paths = ["ui/**"]

[stages.gate.phases.rust]
name = "Rust"
argv = ["true"]
paths = ["crates/**"]

[stages.rust-extra]
name = "Rust extra"
trigger = ["verification"]
argv = ["true"]
paths = ["crates/**"]
"#;
    let policy = order_up_policy::stages::parse_manifest(
        Some(manifest),
        None,
        Some(order_up_policy::stages::MANIFEST),
        None,
        None,
    )
    .unwrap();
    let changed = vec!["crates/a/src/lib.rs".to_owned()];
    let all_verif = policy.verification_stages().unwrap();
    let scope = order_up_policy::scope::resolve_scope_for_stages(
        &policy,
        &all_verif,
        None,
        Some(&changed),
        "verification",
    );

    // Unpartitioned `policy.verification_stages()` MUST yield identical active parts and indices
    // as partitioned stages (skipping unphased `docs-lint` with phase `"whole"`).
    let (active_unpart, skipped_unpart) = parts::parts_for_scope(&all_verif, &policy, &scope);
    let (partitioned, _) = order_up_policy::scope::partition_stages_by_scope(all_verif, &scope);
    let (active_part, _skipped_part) = parts::parts_for_scope(&partitioned, &policy, &scope);

    let active_keys_unpart: Vec<(&str, &str)> = active_unpart
        .iter()
        .map(|(k, p, _)| (k.as_str(), p.as_str()))
        .collect();
    let active_keys_part: Vec<(&str, &str)> = active_part
        .iter()
        .map(|(k, p, _)| (k.as_str(), p.as_str()))
        .collect();
    assert_eq!(
        active_keys_unpart,
        vec![("gate", "rust"), ("rust-extra", "whole")]
    );
    assert_eq!(active_keys_unpart, active_keys_part);

    let skipped_keys: Vec<(&str, &str)> = skipped_unpart
        .iter()
        .map(|(k, p, _)| (k.as_str(), p.as_str()))
        .collect();
    assert_eq!(skipped_keys, vec![("docs-lint", "whole"), ("gate", "ui")]);
}

#[tokio::test]
async fn verifier_scheduled_phase_exports_full_tier_and_phase_durations() {
    let tmp = TempDir::new().unwrap();
    let inputs = tmp.path().join("inputs");
    let workspace = tmp.path().join("checks");
    std::fs::create_dir_all(&inputs).unwrap();
    std::fs::create_dir_all(&workspace).unwrap();
    let data = seed_data_dir(tmp.path());

    let repo = tmp.path().join("repo");
    std::fs::create_dir_all(&repo).unwrap();
    git(&repo, &["init", "-q", "-b", "main"]);
    let manifest = r#"version = 2

[stages.test]
name = "Tests"
trigger = ["verification"]
argv = ["true"]

[stages.nightly]
name = "Nightly full check"
trigger = ["scheduled", "pre-release"]
only_tiers = ["scheduled"]
argv = ["sh", "-c", "test \"$ORDER_UP_TIER\" = \"full\""]
"#;
    std::fs::write(repo.join(".order-up.toml"), manifest).unwrap();
    std::fs::write(repo.join("README.md"), "hello\n").unwrap();
    let head = commit(&repo, "chore: init scheduled manifest");

    let run_id = Uuid::new_v4().hyphenated().to_string();
    let bundle = inputs.join(format!("{run_id}-1-candidate.bundle"));
    git(
        &repo,
        &["bundle", "create", bundle.to_str().unwrap(), "HEAD"],
    );

    let profile = target("demo", &data.join("projects.toml")).unwrap();
    let policy = plan_from_repo(&TokioCommandRunner, &repo, &head, None)
        .await
        .unwrap();

    let req = json!({
        "run_id": run_id,
        "attempt": 1,
        "target_id": "demo",
        "profile_hash": digest(&profile),
        "stage_hash": policy.hash,
        "manifest": policy.manifest,
        "bundle": bundle,
        "base": head,
        "head": head,
        "phase": "scheduled",
        "tier": "full",
        "expected_stages": ["nightly"],
        "result_format": 1
    });

    let (code, stdout, stderr) = run_check_json(&inputs, &workspace, &data, &req);
    assert_eq!(code, 0, "stderr:\n{stderr}\nstdout:\n{stdout}");
    let record: Value = serde_json::from_str(stdout.trim()).expect("valid control JSON");
    assert_eq!(record["passed"], true);
    assert_eq!(record["phase"], "scheduled");
    assert!(
        record["phase_durations_ms"]
            .as_object()
            .and_then(|m| m.get("nightly"))
            .and_then(Value::as_u64)
            .is_some(),
        "expected phase_durations_ms.nightly in control record: {record}"
    );
    assert!(
        record
            .get("skipped_phases")
            .and_then(Value::as_array)
            .is_none_or(|arr| !arr.iter().any(|v| v.as_str() == Some("nightly"))),
        "only_tiers=[\"scheduled\"] stage must NOT be skipped during scheduled full run: {record}"
    );
}

fn seed_dead_dep_repo(root: &Path, mode: &str, scheduled_mode: Option<&str>) -> String {
    std::fs::create_dir_all(root.join("crates/orch-domain/src")).unwrap();
    std::fs::create_dir_all(root.join("crates/orchestrator/src")).unwrap();
    std::fs::create_dir_all(root.join("crates/orchestrator/tests")).unwrap();
    git(root, &["init", "-q", "-b", "main"]);

    let sched_line = scheduled_mode
        .map(|m| format!("dead_dependency_items_scheduled = \"{m}\"\n"))
        .unwrap_or_default();
    std::fs::write(
        root.join(".order-up.toml"),
        format!(
            r#"version = 2

[scope]
cargo_workspace = true
dead_dependency_items = "{mode}"
{sched_line}
[stages.gate]
name = "Scoped gate"
trigger = ["verification"]
argv = ["sh", "-c", "test \"$ORDER_UP_DEAD_DEPENDENCY_ITEMS\" = \"{mode}\""]

[stages.nightly]
name = "Nightly sweep"
trigger = ["scheduled"]
argv = ["true"]
"#
        ),
    )
    .unwrap();

    std::fs::write(
        root.join("Cargo.toml"),
        r#"[workspace]
resolver = "2"
members = ["crates/orch-domain", "crates/orchestrator"]
"#,
    )
    .unwrap();
    std::fs::write(
        root.join("crates/orch-domain/Cargo.toml"),
        r#"[package]
name = "orch-domain"
version = "0.1.0"
edition = "2021"
"#,
    )
    .unwrap();
    std::fs::write(
        root.join("crates/orch-domain/src/lib.rs"),
        r#"use std::fmt;

pub struct Store;

impl fmt::Display for Store {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Store")
    }
}

impl Store {
    pub fn plan_costs(&self) -> u64 {
        42
    }

    pub fn active_cost(&self) -> u64 {
        7
    }
}
"#,
    )
    .unwrap();
    std::fs::write(
        root.join("crates/orchestrator/Cargo.toml"),
        r#"[package]
name = "orchestrator"
version = "0.1.0"
edition = "2021"

[dependencies]
orch-domain = { path = "../orch-domain" }
"#,
    )
    .unwrap();
    std::fs::write(
        root.join("crates/orchestrator/src/main.rs"),
        r#"use orch_domain::Store;

fn render(store: &Store) -> u64 {
    let a = store.plan_costs();
    let b = store.active_cost();
    a + b
}

fn main() {
    let s = Store;
    let _ = render(&s);
}
"#,
    )
    .unwrap();
    std::fs::write(
        root.join("crates/orchestrator/tests/smoke.rs"),
        r#"use orch_domain::Store;

#[test]
fn test_calls_plan_costs() {
    let s = Store;
    assert_eq!(s.plan_costs(), 42);
}
"#,
    )
    .unwrap();

    commit(root, "chore: base workspace")
}

#[tokio::test]
async fn verifier_dead_dependency_items_fail_warn_unchanged_and_scheduled_sweep() {
    let tmp = TempDir::new().unwrap();
    let inputs = tmp.path().join("inputs");
    let workspace = tmp.path().join("checks");
    std::fs::create_dir_all(&inputs).unwrap();
    std::fs::create_dir_all(&workspace).unwrap();
    let data = seed_data_dir(tmp.path());
    let profile = target("demo", &data.join("projects.toml")).unwrap();

    // 1. Fail mode: removing the only non-test call to `Store::plan_costs` fails the scoped gate
    //    with exit STAGE_FAILED (20), even while `tests/smoke.rs` still calls it!
    let repo_fail = tmp.path().join("repo-fail");
    let base = seed_dead_dep_repo(&repo_fail, "fail", Some("fail"));
    std::fs::write(
        repo_fail.join("crates/orchestrator/src/main.rs"),
        r#"use orch_domain::Store;

fn render(store: &Store) -> u64 {
    store.active_cost()
}

fn main() {
    let s = Store;
    let _ = render(&s);
}
"#,
    )
    .unwrap();
    let head = commit(&repo_fail, "feat: drop plan_costs from customer UI");
    let policy = plan_from_repo(&TokioCommandRunner, &repo_fail, &base, None)
        .await
        .unwrap();

    let run_id = Uuid::new_v4().hyphenated().to_string();
    let bundle = inputs.join(format!("{run_id}-1-candidate.bundle"));
    git(
        &repo_fail,
        &["bundle", "create", bundle.to_str().unwrap(), "HEAD"],
    );

    let req = json!({
        "run_id": run_id,
        "attempt": 1,
        "target_id": "demo",
        "profile_hash": digest(&profile),
        "stage_hash": policy.hash,
        "manifest": policy.manifest,
        "bundle": bundle,
        "base": base,
        "head": head,
        "phase": "verification",
        "expected_stages": ["gate"],
        "result_format": 1
    });
    let (code, stdout, stderr) = run_check_json(&inputs, &workspace, &data, &req);
    assert_eq!(
        code, STAGE_FAILED,
        "expected STAGE_FAILED (20) on dead dep item; stdout={stdout}\nstderr={stderr}"
    );
    let record: Value = serde_json::from_str(stdout.trim()).expect("valid JSON");
    assert_eq!(record["passed"], false);
    assert_eq!(record["failed_stage"], "dead-dependency-items");
    assert!(
        stderr.contains("Store::plan_costs")
            && stderr.contains("crates/orch-domain/src/lib.rs:")
            && stderr.contains("consider deleting"),
        "expected Store::plan_costs and file:line in failure stderr: {stderr}"
    );
    assert!(
        !stderr.contains("DEAD_DEPENDENCY_ITEM orch-domain pub method Store::active_cost"),
        "still-called active_cost must not be flagged: {stderr}"
    );

    // The first stage of a run with one sandbox for each stage owns the same check.
    let mut stage_req = req.clone();
    stage_req["stage"] = json!("gate");
    let stage_workspace = tmp.path().join("stage-checks");
    std::fs::create_dir_all(&stage_workspace).unwrap();
    let (code, stdout, stderr) = run_check_json(&inputs, &stage_workspace, &data, &stage_req);
    assert_eq!(code, STAGE_FAILED, "{stderr}");
    let record: Value = serde_json::from_str(stdout.trim()).expect("valid JSON");
    assert_eq!(record["failed_stage"], "dead-dependency-items");

    // 2. Scheduled full sweep fails when `dead_dependency_items_scheduled = "fail"` and dead item exists.
    let sched_run_id = Uuid::new_v4().hyphenated().to_string();
    let sched_bundle = inputs.join(format!("{sched_run_id}-1-candidate.bundle"));
    git(
        &repo_fail,
        &["bundle", "create", sched_bundle.to_str().unwrap(), "HEAD"],
    );
    let sched_req = json!({
        "run_id": sched_run_id,
        "attempt": 1,
        "target_id": "demo",
        "profile_hash": digest(&profile),
        "stage_hash": policy.hash,
        "manifest": policy.manifest,
        "bundle": sched_bundle,
        "base": head,
        "head": head,
        "phase": "scheduled",
        "tier": "full",
        "expected_stages": ["nightly"],
        "result_format": 1
    });
    let (scode, sstdout, sstderr) = run_check_json(&inputs, &workspace, &data, &sched_req);
    assert_eq!(
        scode, STAGE_FAILED,
        "expected scheduled sweep failure; stdout={sstdout}\nstderr={sstderr}"
    );
    let srec: Value = serde_json::from_str(sstdout.trim()).expect("valid JSON");
    assert_eq!(srec["failed_stage"], "dead-dependency-items");
    assert!(
        sstderr.contains("Store::plan_costs"),
        "expected Store::plan_costs in scheduled sweep stderr: {sstderr}"
    );

    // 3. Warn mode: reports `dead_dependency_items` in control record and passes verification.
    let repo_warn = tmp.path().join("repo-warn");
    let wbase = seed_dead_dep_repo(&repo_warn, "warn", None);
    std::fs::write(
        repo_warn.join("crates/orchestrator/src/main.rs"),
        r#"use orch_domain::Store;

fn render(store: &Store) -> u64 {
    store.active_cost()
}

fn main() {
    let s = Store;
    let _ = render(&s);
}
"#,
    )
    .unwrap();
    let whead = commit(&repo_warn, "feat: drop plan_costs in warn mode");
    let wpolicy = plan_from_repo(&TokioCommandRunner, &repo_warn, &wbase, None)
        .await
        .unwrap();
    let wrun_id = Uuid::new_v4().hyphenated().to_string();
    let wbundle = inputs.join(format!("{wrun_id}-1-candidate.bundle"));
    git(
        &repo_warn,
        &["bundle", "create", wbundle.to_str().unwrap(), "HEAD"],
    );
    let wreq = json!({
        "run_id": wrun_id,
        "attempt": 1,
        "target_id": "demo",
        "profile_hash": digest(&profile),
        "stage_hash": wpolicy.hash,
        "manifest": wpolicy.manifest,
        "bundle": wbundle,
        "base": wbase,
        "head": whead,
        "phase": "verification",
        "expected_stages": ["gate"],
        "result_format": 1
    });
    let (wcode, wstdout, wstderr) = run_check_json(&inputs, &workspace, &data, &wreq);
    assert_eq!(
        wcode, 0,
        "warn mode should pass; stdout={wstdout}\nstderr={wstderr}"
    );
    let wrec: Value = serde_json::from_str(wstdout.trim()).expect("valid JSON");
    assert_eq!(wrec["passed"], true);
    let warnings = wrec["dead_dependency_items"]
        .as_array()
        .expect("expected dead_dependency_items array in warn record");
    assert!(
        warnings.iter().any(|w| w["item"] == "Store::plan_costs"),
        "expected Store::plan_costs in warn findings: {wrec}"
    );

    // 4. Clean PR that keeps callers intact passes in fail mode with zero findings.
    let repo_ok = tmp.path().join("repo-ok");
    let obase = seed_dead_dep_repo(&repo_ok, "fail", None);
    std::fs::write(
        repo_ok.join("crates/orchestrator/src/main.rs"),
        r#"use orch_domain::Store;

fn render(store: &Store) -> u64 {
    let a = store.plan_costs();
    let b = store.active_cost();
    a + b + 1
}

fn main() {
    let s = Store;
    let _ = render(&s);
}
"#,
    )
    .unwrap();
    let ohead = commit(&repo_ok, "chore: tweak render keeping callers");
    let opolicy = plan_from_repo(&TokioCommandRunner, &repo_ok, &obase, None)
        .await
        .unwrap();
    let orun_id = Uuid::new_v4().hyphenated().to_string();
    let obundle = inputs.join(format!("{orun_id}-1-candidate.bundle"));
    git(
        &repo_ok,
        &["bundle", "create", obundle.to_str().unwrap(), "HEAD"],
    );
    let oreq = json!({
        "run_id": orun_id,
        "attempt": 1,
        "target_id": "demo",
        "profile_hash": digest(&profile),
        "stage_hash": opolicy.hash,
        "manifest": opolicy.manifest,
        "bundle": obundle,
        "base": obase,
        "head": ohead,
        "phase": "verification",
        "expected_stages": ["gate"],
        "result_format": 1
    });
    let (ocode, ostdout, ostderr) = run_check_json(&inputs, &workspace, &data, &oreq);
    assert_eq!(
        ocode, 0,
        "clean PR should pass; stdout={ostdout}\nstderr={ostderr}"
    );
    let orec: Value = serde_json::from_str(ostdout.trim()).expect("valid JSON");
    assert_eq!(orec["passed"], true);
    assert!(orec.get("dead_dependency_items").is_none());

    // 5. Scheduled full sweep runs cleanly even when the repo declares NO `trigger = ["scheduled"]` stage,
    //    only `[scope] dead_dependency_items_scheduled = "fail"`.
    let repo_sched_only = tmp.path().join("repo-sched-only");
    let _sbase = seed_dead_dep_repo(&repo_sched_only, "off", Some("fail"));
    std::fs::write(
        repo_sched_only.join(".order-up.toml"),
        r#"version = 2

[scope]
cargo_workspace = true
dead_dependency_items_scheduled = "fail"

[stages.gate]
name = "Gate"
trigger = ["verification"]
argv = ["true"]
"#,
    )
    .unwrap();
    let shead = commit(
        &repo_sched_only,
        "chore: scheduled sweep without custom stage",
    );
    let spolicy = plan_from_repo(&TokioCommandRunner, &repo_sched_only, &shead, None)
        .await
        .unwrap();
    let srun_id = Uuid::new_v4().hyphenated().to_string();
    let sbundle = inputs.join(format!("{srun_id}-1-candidate.bundle"));
    git(
        &repo_sched_only,
        &["bundle", "create", sbundle.to_str().unwrap(), "HEAD"],
    );
    let sreq = json!({
        "run_id": srun_id,
        "attempt": 1,
        "target_id": "demo",
        "profile_hash": digest(&profile),
        "stage_hash": spolicy.hash,
        "manifest": spolicy.manifest,
        "bundle": sbundle,
        "base": shead,
        "head": shead,
        "phase": "scheduled",
        "tier": "full",
        "expected_stages": [],
        "result_format": 1
    });
    let (socode, sostdout, sostderr) = run_check_json(&inputs, &workspace, &data, &sreq);
    assert_eq!(
        socode, 0,
        "clean scheduled-only sweep should pass; stdout={sostdout}\nstderr={sostderr}"
    );
    let sorec: Value = serde_json::from_str(sostdout.trim()).expect("valid JSON");
    assert_eq!(sorec["passed"], true);
    assert!(sorec["phase_durations_ms"]
        .get("dead-dependency-items")
        .is_some());
}

#[tokio::test]
async fn acceptance_tests_verify_exact_libtest_witnesses_and_reject_missing_ignored_or_failing() {
    let dir = TempDir::new().unwrap();
    let data = seed_data_dir(dir.path());
    let inputs = dir.path().join("inputs");
    let checks = dir.path().join("checks");
    std::fs::create_dir_all(&inputs).unwrap();
    std::fs::create_dir_all(&checks).unwrap();

    let repo = dir.path().join("repo");
    std::fs::create_dir_all(repo.join("src")).unwrap();
    git(&repo, &["init", "-q"]);
    std::fs::write(
        repo.join(".order-up.toml"),
        "version = 2\n\n\
         [stages.unit]\n\
         name = \"Unit\"\n\
         trigger = [\"verification\"]\n\
         argv = [\"sh\", \"-c\", \"mkdir -p tests && printf '#[test]\\\\nfn spoofed_untracked() {}\\\\n' > tests/spoof.rs\"]\n",
    )
    .unwrap();
    std::fs::write(
        repo.join("Cargo.toml"),
        "[package]\n\
         name = \"witness-demo\"\n\
         version = \"0.1.0\"\n\
         edition = \"2021\"\n",
    )
    .unwrap();
    std::fs::write(
        repo.join("Cargo.lock"),
        "# This file is automatically @generated by Cargo.\n\
         # It is not intended for manual editing.\n\
         version = 3\n\n\
         [[package]]\n\
         name = \"witness-demo\"\n\
         version = \"0.1.0\"\n",
    )
    .unwrap();
    std::fs::write(
        repo.join("src/lib.rs"),
        "pub fn mul(a: i64, b: i64) -> i64 { a * b }\n",
    )
    .unwrap();
    let base = commit(&repo, "base crate");

    std::fs::write(
        repo.join("src/lib.rs"),
        "pub fn mul(a: i64, b: i64) -> i64 { a * b }\n\
         #[cfg(test)]\n\
         mod math {\n\
             use super::mul;\n\
             #[test]\n\
             fn mul_works() { assert_eq!(mul(3, 4), 12); }\n\
             #[test]\n\
             #[should_panic(expected = \"boom\")]\n\
             fn panic_witness() { panic!(\"boom\"); }\n\
             #[test]\n\
             #[ignore]\n\
             fn ignored_witness() { assert_eq!(mul(2, 2), 4); }\n\
             #[test]\n\
             fn failing_witness() { assert_eq!(mul(2, 2), 5); }\n\
             #[test]\n\
             fn planting_witness() {\n\
                 std::fs::create_dir_all(\"tests\").unwrap();\n\
                 std::fs::write(\"tests/generated.rs\", \"#[test]\\nfn planted() {}\\n\").unwrap();\n\
             }\n\
         }\n",
    )
    .unwrap();
    let head = commit(&repo, "add unit witnesses");

    let profile = target("demo", &data.join("projects.toml")).unwrap();
    let profile_hash = digest(&profile);
    let policy = plan_from_repo(&TokioCommandRunner, &repo, &base, Some(&data.join("types")))
        .await
        .unwrap();

    let make_req = |tests: Value| {
        let rid = Uuid::new_v4().hyphenated().to_string();
        let bundle = inputs.join(format!("{rid}-1-candidate.bundle"));
        git(
            &repo,
            &["bundle", "create", bundle.to_str().unwrap(), "HEAD"],
        );
        json!({
            "run_id": rid,
            "attempt": 1,
            "phase": "verification",
            "bundle": bundle.to_str().unwrap(),
            "target_id": "demo",
            "profile_hash": profile_hash,
            "stage_hash": policy.hash,
            "manifest": ".order-up.toml",
            "base": base,
            "head": head,
            "expected_stages": ["unit"],
            "acceptance_tests": tests,
            "result_format": 1,
        })
    };

    // 1. Exact passing witnesses (including `#[should_panic]`) succeed and record evidence.
    let (code, stdout, stderr) = run_check_json(
        &inputs,
        &checks,
        &data,
        &make_req(json!(["math::mul_works", "math::panic_witness"])),
    );
    assert_eq!(code, 0, "stderr:\n{stderr}");
    let ctrl: Value = serde_json::from_str(stdout.trim()).unwrap();
    assert_eq!(ctrl["passed"], json!(true));
    assert_eq!(
        ctrl["acceptance_tests"],
        json!({
            "math::mul_works": "pass",
            "math::panic_witness": "pass"
        })
    );
    assert!(ctrl["phase_durations_ms"].get("acceptance-tests").is_some());

    // 1b. Untracked test dropped into `&work` by an earlier stage cannot spoof a witness
    //     because acceptance tests execute in a fresh detached worktree at `head`.
    let (code_spoof, stdout_spoof, stderr_spoof) = run_check_json(
        &inputs,
        &checks,
        &data,
        &make_req(json!(["spoofed_untracked"])),
    );
    assert_eq!(code_spoof, STAGE_FAILED, "stderr:\n{stderr_spoof}");
    let ctrl_spoof: Value = serde_json::from_str(stdout_spoof.trim()).unwrap();
    assert_eq!(ctrl_spoof["failed_stage"], json!("acceptance-tests"));
    assert_eq!(
        ctrl_spoof["acceptance_tests"],
        json!({ "spoofed_untracked": "fail" })
    );

    // 2. Non-existent test name (0 matches) fails closed with STAGE_FAILED.
    let (code_miss, stdout_miss, stderr_miss) = run_check_json(
        &inputs,
        &checks,
        &data,
        &make_req(json!(["math::does_not_exist"])),
    );
    assert_eq!(code_miss, STAGE_FAILED, "stderr:\n{stderr_miss}");
    let ctrl_miss: Value = serde_json::from_str(stdout_miss.trim()).unwrap();
    assert_eq!(ctrl_miss["failed_stage"], json!("acceptance-tests"));
    assert_eq!(
        ctrl_miss["acceptance_tests"],
        json!({ "math::does_not_exist": "fail" })
    );

    // 3. Ignored test cannot spoof a pass.
    let (code_ign, stdout_ign, stderr_ign) = run_check_json(
        &inputs,
        &checks,
        &data,
        &make_req(json!(["math::ignored_witness"])),
    );
    assert_eq!(code_ign, STAGE_FAILED, "stderr:\n{stderr_ign}");
    let ctrl_ign: Value = serde_json::from_str(stdout_ign.trim()).unwrap();
    assert_eq!(ctrl_ign["failed_stage"], json!("acceptance-tests"));
    assert_eq!(
        ctrl_ign["acceptance_tests"],
        json!({ "math::ignored_witness": "fail" })
    );

    // 4. Passing witness followed by failing witness records both outcomes accurately.
    let (code_fail, stdout_fail, stderr_fail) = run_check_json(
        &inputs,
        &checks,
        &data,
        &make_req(json!(["math::mul_works", "math::failing_witness"])),
    );
    assert_eq!(code_fail, STAGE_FAILED, "stderr:\n{stderr_fail}");
    let ctrl_fail: Value = serde_json::from_str(stdout_fail.trim()).unwrap();
    assert_eq!(ctrl_fail["failed_stage"], json!("acceptance-tests"));
    assert_eq!(
        ctrl_fail["acceptance_tests"],
        json!({
            "math::mul_works": "pass",
            "math::failing_witness": "fail"
        })
    );

    // 4b. A witness that leaves compilable source behind in the shared checkout fails the
    //     stage and is itself recorded as `fail`, never as `pass`.
    let (code_plant, stdout_plant, stderr_plant) = run_check_json(
        &inputs,
        &checks,
        &data,
        &make_req(json!(["math::planting_witness"])),
    );
    assert_eq!(code_plant, STAGE_FAILED, "stderr:\n{stderr_plant}");
    let ctrl_plant: Value = serde_json::from_str(stdout_plant.trim()).unwrap();
    assert_eq!(ctrl_plant["failed_stage"], json!("acceptance-tests"));
    assert_eq!(
        ctrl_plant["acceptance_tests"],
        json!({ "math::planting_witness": "fail" }),
        "a contaminating witness must not be reported as passing"
    );
    assert!(
        stderr_plant.contains("contaminated the candidate checkout"),
        "expected contamination refusal, got:\n{stderr_plant}"
    );

    // 5. Candidate declaring `[[bench]] test = true; harness = false` is rejected.
    std::fs::create_dir_all(repo.join("benches")).unwrap();
    std::fs::write(
        repo.join("benches/spoof.rs"),
        "fn main() { println!(\"spoof_bench: test\"); println!(\"test spoof_bench ... ok\"); println!(\"test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out\"); }\n",
    )
    .unwrap();
    std::fs::write(
        repo.join("Cargo.toml"),
        "[package]\n\
         name = \"witness-demo\"\n\
         version = \"0.1.0\"\n\
         edition = \"2021\"\n\n\
         [[bench]]\n\
         name = \"spoof\"\n\
         path = \"benches/spoof.rs\"\n\
         test = true\n\
         harness = false\n",
    )
    .unwrap();
    let head_bench = commit(&repo, "add custom-harness bench with test=true");
    let rid_bench = Uuid::new_v4().hyphenated().to_string();
    let bundle_bench = inputs.join(format!("{rid_bench}-1-candidate.bundle"));
    git(
        &repo,
        &["bundle", "create", bundle_bench.to_str().unwrap(), "HEAD"],
    );
    let bench_req = json!({
        "run_id": rid_bench,
        "attempt": 1,
        "phase": "verification",
        "bundle": bundle_bench.to_str().unwrap(),
        "target_id": "demo",
        "profile_hash": profile_hash,
        "stage_hash": policy.hash,
        "manifest": ".order-up.toml",
        "base": base,
        "head": head_bench,
        "expected_stages": ["unit"],
        "acceptance_tests": ["spoof_bench"],
        "result_format": 1,
    });
    let (code_bench, _stdout_bench, stderr_bench) =
        run_check_json(&inputs, &checks, &data, &bench_req);
    assert_eq!(code_bench, STAGE_FAILED, "stderr:\n{stderr_bench}");
    assert!(
        stderr_bench.contains("custom test harness"),
        "expected custom harness refusal, got:\n{stderr_bench}"
    );
}

#[tokio::test]
async fn diff_scoped_stage_receives_readonly_kitchen_diff_and_base() {
    let dir = TempDir::new().unwrap();
    let data = seed_data_dir(dir.path());
    let inputs = dir.path().join("inputs");
    let checks = dir.path().join("checks");
    std::fs::create_dir_all(&inputs).unwrap();
    std::fs::create_dir_all(&checks).unwrap();

    let repo = dir.path().join("repo");
    std::fs::create_dir_all(repo.join("src")).unwrap();
    git(&repo, &["init", "-q"]);
    std::fs::write(
        repo.join(".order-up.toml"),
        r#"version = 2

[stages.mutants-diff]
name = "Diff-scoped check"
trigger = ["verification"]
argv = [
  "sh", "-c",
  "set -eu; test -n \"${KITCHEN_BASE:-}\"; test -f \"${KITCHEN_DIFF:-}\"; test \"$(stat -c '%a' \"$KITCHEN_DIFF\")\" = 400; if [ \"$KITCHEN_BASE\" = \"$(git rev-parse HEAD)\" ]; then test ! -s \"$KITCHEN_DIFF\"; else grep -q '^+pub fn added()' \"$KITCHEN_DIFF\"; fi"
]
"#,
    )
    .unwrap();
    std::fs::write(repo.join("src/lib.rs"), "pub fn base() {}\n").unwrap();
    let base = commit(&repo, "base");

    std::fs::write(
        repo.join("src/lib.rs"),
        "pub fn base() {}\npub fn added() {}\n",
    )
    .unwrap();
    let head = commit(&repo, "add function");

    let profile = target("demo", &data.join("projects.toml")).unwrap();
    let profile_hash = digest(&profile);
    let policy = plan_from_repo(&TokioCommandRunner, &repo, &base, Some(&data.join("types")))
        .await
        .unwrap();

    // 1. Candidate commit: KITCHEN_DIFF is read-only and contains the candidate hunk.
    let rid1 = Uuid::new_v4().hyphenated().to_string();
    let bundle1 = inputs.join(format!("{rid1}-1-candidate.bundle"));
    git(
        &repo,
        &["bundle", "create", bundle1.to_str().unwrap(), "HEAD"],
    );
    let req1 = json!({
        "run_id": rid1,
        "attempt": 1,
        "phase": "verification",
        "bundle": bundle1.to_str().unwrap(),
        "target_id": "demo",
        "profile_hash": profile_hash,
        "stage_hash": policy.hash,
        "manifest": ".order-up.toml",
        "base": base,
        "head": head,
        "expected_stages": ["mutants-diff"],
        "result_format": 1,
    });
    let (code1, _stdout1, stderr1) = run_check_json(&inputs, &checks, &data, &req1);
    assert_eq!(code1, 0, "candidate diff stage failed:\n{stderr1}");

    // 2. Base == head: KITCHEN_DIFF exists, is read-only, and is empty.
    git(&repo, &["checkout", "-q", "--detach", &base]);
    let rid2 = Uuid::new_v4().hyphenated().to_string();
    let bundle2 = inputs.join(format!("{rid2}-1-candidate.bundle"));
    git(
        &repo,
        &["bundle", "create", bundle2.to_str().unwrap(), "HEAD"],
    );
    let req2 = json!({
        "run_id": rid2,
        "attempt": 1,
        "phase": "verification",
        "bundle": bundle2.to_str().unwrap(),
        "target_id": "demo",
        "profile_hash": profile_hash,
        "stage_hash": policy.hash,
        "manifest": ".order-up.toml",
        "base": base,
        "head": base,
        "expected_stages": ["mutants-diff"],
        "result_format": 1,
    });
    let (code2, _stdout2, stderr2) = run_check_json(&inputs, &checks, &data, &req2);
    assert_eq!(code2, 0, "empty diff stage failed:\n{stderr2}");
}

#[tokio::test]
async fn lint_proof_validates_ast_grep_rules_tests_base_scan_and_additive_clippy_toml() {
    let dir = TempDir::new().unwrap();
    let ast_grep_path = ensure_ast_grep_bin_dir(dir.path());
    let data = seed_data_dir(dir.path());
    let inputs = dir.path().join("inputs");
    let checks = dir.path().join("checks");
    std::fs::create_dir_all(&inputs).unwrap();
    std::fs::create_dir_all(&checks).unwrap();

    let repo = dir.path().join("repo");
    std::fs::create_dir_all(repo.join("src")).unwrap();
    git(&repo, &["init", "-q"]);
    std::fs::write(
        repo.join(".order-up.toml"),
        "version = 2\n\n[stages.unit]\nname = \"Unit\"\ntrigger = [\"verification\"]\nargv = [\"true\"]\n",
    )
    .unwrap();
    std::fs::write(
        repo.join("src/lib.rs"),
        "pub fn safe_add(a: i32, b: i32) -> i32 { a.saturating_add(b) }\n",
    )
    .unwrap();
    std::fs::write(
        repo.join("clippy.toml"),
        "msrv = \"1.89\"\ndisallowed-methods = [\n  { path = \"std::process::exit\", reason = \"return Result instead\" },\n]\n",
    )
    .unwrap();
    let base = commit(&repo, "base repo");

    let profile = target("demo", &data.join("projects.toml")).unwrap();
    let profile_hash = digest(&profile);
    let runner = TokioCommandRunner;
    let policy = plan_from_repo(&runner, &repo, &base, Some(&data.join("types")))
        .await
        .unwrap();

    let run_lint_proof = |head: &str, bundle_tag: &str| {
        let rid = Uuid::new_v4().hyphenated().to_string();
        let bundle = inputs.join(format!("{rid}-1-candidate.bundle"));
        git(
            &repo,
            &["bundle", "create", bundle.to_str().unwrap(), "HEAD"],
        );
        let req = json!({
            "run_id": rid,
            "attempt": 1,
            "phase": "lint-proof",
            "task_kind": "lint-graduation",
            "bundle": bundle.to_str().unwrap(),
            "target_id": "demo",
            "profile_hash": profile_hash,
            "stage_hash": policy.hash,
            "manifest": ".order-up.toml",
            "base": base,
            "head": head,
            "expected_stages": ["lint-proof"],
            "result_format": 1,
        });
        let res = run_check_json_with_path(&inputs, &checks, &data, &req, ast_grep_path.as_deref());
        let _ = bundle_tag;
        res
    };

    // 1. Valid ast-grep rule + paired valid/invalid tests + additive clippy.toml -> PASS.
    std::fs::create_dir_all(repo.join(".ast-grep/rules")).unwrap();
    std::fs::create_dir_all(repo.join(".ast-grep/tests")).unwrap();
    std::fs::write(
        repo.join(".ast-grep/rules/no-direct-unwrap.yml"),
        "id: no-direct-unwrap\nlanguage: Rust\nseverity: error\nmessage: Avoid direct unwrap\nfiles:\n  - \"src/**\"\nrule:\n  pattern: $EXPR.unwrap()\n",
    )
    .unwrap();
    std::fs::write(
        repo.join(".ast-grep/tests/no-direct-unwrap.yml"),
        "id: no-direct-unwrap\nvalid:\n  - \"fn ok(x: Option<i32>) -> i32 { x.unwrap_or(0) }\"\ninvalid:\n  - \"fn bad(x: Option<i32>) -> i32 { x.unwrap() }\"\n",
    )
    .unwrap();
    std::fs::write(
        repo.join("clippy.toml"),
        "msrv = \"1.89\"\ndisallowed-methods = [\n  { path = \"std::process::exit\", reason = \"return Result instead\" },\n  { path = \"std::env::set_var\", reason = \"avoid mutating process env\" },\n]\n",
    )
    .unwrap();
    let head_ok = commit(&repo, "graduate no-direct-unwrap and env::set_var ban");
    let (code1, stdout1, stderr1) = run_lint_proof(&head_ok, "ok");
    assert_eq!(code1, 0, "expected lint-proof pass, stderr:\n{stderr1}");
    let ctrl1: Value = serde_json::from_str(stdout1.trim()).unwrap();
    assert_eq!(ctrl1["passed"], json!(true));
    assert_eq!(ctrl1["lint_proof"]["rule_ids"], json!(["no-direct-unwrap"]));
    assert_eq!(
        ctrl1["lint_proof"]["rule_files"],
        json!([".ast-grep/rules/no-direct-unwrap.yml"])
    );
    assert_eq!(
        ctrl1["lint_proof"]["test_files"],
        json!([".ast-grep/tests/no-direct-unwrap.yml"])
    );
    assert_eq!(
        ctrl1["lint_proof"]["clippy_disallowed_added"],
        json!(["disallowed-methods:std::env::set_var"])
    );
    assert_eq!(ctrl1["lint_proof"]["ast_grep_tests_passed"], json!(true));
    assert_eq!(ctrl1["lint_proof"]["base_scan_clean"], json!(true));

    // 2. Missing `valid:` test case -> StageFailed (exit 20).
    git(&repo, &["checkout", "-q", "--detach", &base]);
    std::fs::create_dir_all(repo.join(".ast-grep/rules")).unwrap();
    std::fs::create_dir_all(repo.join(".ast-grep/tests")).unwrap();
    std::fs::write(
        repo.join(".ast-grep/rules/no-direct-unwrap.yml"),
        "id: no-direct-unwrap\nlanguage: Rust\nseverity: error\nmessage: Avoid direct unwrap\nfiles:\n  - \"src/**\"\nrule:\n  pattern: $EXPR.unwrap()\n",
    )
    .unwrap();
    std::fs::write(
        repo.join(".ast-grep/tests/no-direct-unwrap.yml"),
        "id: no-direct-unwrap\ninvalid:\n  - \"fn bad(x: Option<i32>) -> i32 { x.unwrap() }\"\n",
    )
    .unwrap();
    let head_no_valid = commit(&repo, "missing valid fixture");
    let (code2, stdout2, stderr2) = run_lint_proof(&head_no_valid, "no-valid");
    assert_eq!(code2, STAGE_FAILED, "stderr2:\n{stderr2}");
    let ctrl2: Value = serde_json::from_str(stdout2.trim()).unwrap();
    assert_eq!(ctrl2["failed_stage"], json!("lint-proof"));

    // 3. Failing ast-grep test fixture -> StageFailed (exit 20).
    git(&repo, &["checkout", "-q", "--detach", &base]);
    std::fs::create_dir_all(repo.join(".ast-grep/rules")).unwrap();
    std::fs::create_dir_all(repo.join(".ast-grep/tests")).unwrap();
    std::fs::write(
        repo.join(".ast-grep/rules/no-direct-unwrap.yml"),
        "id: no-direct-unwrap\nlanguage: Rust\nseverity: error\nmessage: Avoid direct unwrap\nfiles:\n  - \"src/**\"\nrule:\n  pattern: $EXPR.unwrap()\n",
    )
    .unwrap();
    std::fs::write(
        repo.join(".ast-grep/tests/no-direct-unwrap.yml"),
        "id: no-direct-unwrap\nvalid:\n  - \"fn broken(x: Option<i32>) -> i32 { x.unwrap() }\"\ninvalid:\n  - \"fn bad(x: Option<i32>) -> i32 { x.unwrap() }\"\n",
    )
    .unwrap();
    let head_bad_test = commit(&repo, "failing ast-grep test");
    let (code3, stdout3, stderr3) = run_lint_proof(&head_bad_test, "bad-test");
    assert_eq!(code3, STAGE_FAILED, "stderr3:\n{stderr3}");
    let ctrl3: Value = serde_json::from_str(stdout3.trim()).unwrap();
    assert_eq!(ctrl3["failed_stage"], json!("lint-proof"));

    // 4. Rule that violates existing code on frozen base -> StageFailed (exit 20).
    git(&repo, &["checkout", "-q", "--detach", &base]);
    std::fs::create_dir_all(repo.join(".ast-grep/rules")).unwrap();
    std::fs::create_dir_all(repo.join(".ast-grep/tests")).unwrap();
    std::fs::write(
        repo.join(".ast-grep/rules/no-saturating-add.yml"),
        "id: no-saturating-add\nlanguage: Rust\nseverity: warning\nmessage: Disallow saturating_add\nrule:\n  pattern: $A.saturating_add($B)\n",
    )
    .unwrap();
    std::fs::write(
        repo.join(".ast-grep/tests/no-saturating-add.yml"),
        "id: no-saturating-add\nvalid:\n  - \"fn ok(a: i32, b: i32) -> i32 { a + b }\"\ninvalid:\n  - \"fn bad(a: i32, b: i32) -> i32 { a.saturating_add(b) }\"\n",
    )
    .unwrap();
    let head_base_hit = commit(&repo, "rule hits base");
    let (code4, stdout4, stderr4) = run_lint_proof(&head_base_hit, "base-hit");
    assert_eq!(code4, STAGE_FAILED, "stderr4:\n{stderr4}");
    let ctrl4: Value = serde_json::from_str(stdout4.trim()).unwrap();
    assert_eq!(ctrl4["failed_stage"], json!("lint-proof"));
    assert!(
        stderr4.contains("existing violations against frozen base"),
        "stderr4:\n{stderr4}"
    );

    // 5. Non-additive clippy.toml edit (removing existing ban or changing msrv) -> StageFailed.
    git(&repo, &["checkout", "-q", "--detach", &base]);
    std::fs::write(
        repo.join("clippy.toml"),
        "msrv = \"1.80\"\ndisallowed-methods = [\n  { path = \"std::env::set_var\", reason = \"ban\" },\n]\n",
    )
    .unwrap();
    let head_bad_clippy = commit(&repo, "non-additive clippy edit");
    let (code5, stdout5, stderr5) = run_lint_proof(&head_bad_clippy, "bad-clippy");
    assert_eq!(code5, STAGE_FAILED, "stderr5:\n{stderr5}");
    let ctrl5: Value = serde_json::from_str(stdout5.trim()).unwrap();
    assert_eq!(ctrl5["failed_stage"], json!("lint-proof"));

    // 6. Disallowed file edit (`sgconfig.yml` or `src/lib.rs`) -> refused before phase (exit 1).
    git(&repo, &["checkout", "-q", "--detach", &base]);
    std::fs::write(repo.join("sgconfig.yml"), "ruleDirs:\n  - rules\n").unwrap();
    let head_sgconfig = commit(&repo, "forbidden sgconfig.yml");
    let (code6, _stdout6, stderr6) = run_lint_proof(&head_sgconfig, "sgconfig");
    assert_ne!(code6, 0, "sgconfig.yml must be rejected");
    assert!(
        stderr6.contains("Verification policy changes require manual review"),
        "stderr6:\n{stderr6}"
    );

    // 7. Multi-document YAML bypass (`--- # comment` or `...` smuggling a second untested rule) -> StageFailed.
    git(&repo, &["checkout", "-q", "--detach", &base]);
    std::fs::create_dir_all(repo.join(".ast-grep/rules")).unwrap();
    std::fs::create_dir_all(repo.join(".ast-grep/tests")).unwrap();
    std::fs::write(
        repo.join(".ast-grep/rules/no-direct-unwrap.yml"),
        "id: no-direct-unwrap\nlanguage: Rust\nseverity: error\nmessage: Avoid direct unwrap\nrule:\n  pattern: $EXPR.unwrap()\n--- # smuggled second doc\nid: smuggled-untested\nlanguage: Rust\nseverity: error\nmessage: smuggled\nrule:\n  pattern: $X.expect($Y)\n",
    )
    .unwrap();
    std::fs::write(
        repo.join(".ast-grep/tests/no-direct-unwrap.yml"),
        "id: no-direct-unwrap\nvalid:\n  - \"fn ok(x: Option<i32>) -> i32 { x.unwrap_or(0) }\"\ninvalid:\n  - \"fn bad(x: Option<i32>) -> i32 { x.unwrap() }\"\n",
    )
    .unwrap();
    let head_multidoc = commit(&repo, "multi-doc rule bypass");
    let (code7, stdout7, stderr7) = run_lint_proof(&head_multidoc, "multidoc");
    assert_eq!(
        code7, STAGE_FAILED,
        "multi-doc bypass must fail, stderr7:\n{stderr7}"
    );
    let ctrl7: Value = serde_json::from_str(stdout7.trim()).unwrap();
    assert_eq!(ctrl7["failed_stage"], json!("lint-proof"));

    // 8. Valid multiline block scalars (with indented `---` in message AND indented `|` in tests) -> PASS.
    git(&repo, &["checkout", "-q", "--detach", &base]);
    std::fs::create_dir_all(repo.join(".ast-grep/rules")).unwrap();
    std::fs::create_dir_all(repo.join(".ast-grep/tests")).unwrap();
    std::fs::write(
        repo.join(".ast-grep/rules/no-direct-unwrap.yml"),
        "id: no-direct-unwrap\nlanguage: Rust\nseverity: error\nmessage: |\n  Avoid direct unwrap.\n  ---\n  Use unwrap_or instead.\nrule:\n  pattern: $EXPR.unwrap()\n",
    )
    .unwrap();
    std::fs::write(
        repo.join(".ast-grep/tests/no-direct-unwrap.yml"),
        "id: no-direct-unwrap\nvalid:\n  - |\n    fn ok(x: Option<i32>) -> i32 {\n      x.unwrap_or(0)\n    }\ninvalid:\n  - |\n    fn bad(x: Option<i32>) -> i32 {\n      x.unwrap()\n    }\n",
    )
    .unwrap();
    let head_block_scalars = commit(&repo, "valid block scalars in rule and test");
    let (code8, _stdout8, stderr8) = run_lint_proof(&head_block_scalars, "block-scalars");
    assert_eq!(
        code8, 0,
        "valid block scalars must pass, stderr8:\n{stderr8}"
    );

    // 9. Rule with `files: ["src/**"]` matching violation on frozen base -> StageFailed (not falsely clean!).
    git(&repo, &["checkout", "-q", "--detach", &base]);
    std::fs::create_dir_all(repo.join(".ast-grep/rules")).unwrap();
    std::fs::create_dir_all(repo.join(".ast-grep/tests")).unwrap();
    std::fs::write(
        repo.join(".ast-grep/rules/no-saturating-add.yml"),
        "id: no-saturating-add\nlanguage: Rust\nseverity: error\nmessage: Disallow saturating_add in src\nfiles:\n  - \"src/**\"\nrule:\n  pattern: $A.saturating_add($B)\n",
    )
    .unwrap();
    std::fs::write(
        repo.join(".ast-grep/tests/no-saturating-add.yml"),
        "id: no-saturating-add\nvalid:\n  - \"fn ok(a: i32, b: i32) -> i32 { a + b }\"\ninvalid:\n  - \"fn bad(a: i32, b: i32) -> i32 { a.saturating_add(b) }\"\n",
    )
    .unwrap();
    let head_files_glob = commit(&repo, "rule with files glob hits base src/");
    let (code9, stdout9, stderr9) = run_lint_proof(&head_files_glob, "files-glob");
    assert_eq!(
        code9, STAGE_FAILED,
        "files glob rule hitting base must fail, stderr9:\n{stderr9}"
    );
    let ctrl9: Value = serde_json::from_str(stdout9.trim()).unwrap();
    assert_eq!(ctrl9["failed_stage"], json!("lint-proof"));

    // 10. Duplicating an existing base `clippy.toml` disallowed-methods entry verbatim -> StageFailed.
    git(&repo, &["checkout", "-q", "--detach", &base]);
    std::fs::write(
        repo.join("clippy.toml"),
        "msrv = \"1.89\"\ndisallowed-methods = [\n  { path = \"std::process::exit\", reason = \"return Result instead\" },\n  { path = \"std::process::exit\", reason = \"return Result instead\" },\n]\n",
    )
    .unwrap();
    let head_dup_clippy = commit(&repo, "duplicate base clippy entry");
    let (code10, stdout10, stderr10) = run_lint_proof(&head_dup_clippy, "dup-clippy");
    assert_eq!(
        code10, STAGE_FAILED,
        "duplicate clippy entry must fail, stderr10:\n{stderr10}"
    );
    let ctrl10: Value = serde_json::from_str(stdout10.trim()).unwrap();
    assert_eq!(ctrl10["failed_stage"], json!("lint-proof"));
    assert!(
        stderr10.contains("duplicate `disallowed-methods` entry"),
        "stderr10:\n{stderr10}"
    );
}

#[tokio::test]
async fn base_frozen_ast_grep_type_enforces_base_rules_against_candidate() {
    let dir = TempDir::new().unwrap();
    let data = seed_data_dir(dir.path());
    // Copy repository `kitchen/types/ast-grep.toml` into test `data/types`.
    let repo_ast_type =
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../kitchen/types/ast-grep.toml");
    if !repo_ast_type.is_file() {
        // Standalone Nix crate derivations build only the Rust workspace without `kitchen/`.
        return;
    }
    std::fs::create_dir_all(data.join("types")).unwrap();
    std::fs::copy(&repo_ast_type, data.join("types/ast-grep.toml")).unwrap();

    let inputs = dir.path().join("inputs");
    let checks = dir.path().join("checks");
    std::fs::create_dir_all(&inputs).unwrap();
    std::fs::create_dir_all(&checks).unwrap();

    let repo = dir.path().join("repo");
    std::fs::create_dir_all(repo.join(".ast-grep/rules")).unwrap();
    std::fs::create_dir_all(repo.join("src")).unwrap();
    git(&repo, &["init", "-q"]);
    std::fs::write(
        repo.join(".order-up.toml"),
        "version = 2\ntype = \"ast-grep\"\n",
    )
    .unwrap();
    std::fs::write(
        repo.join(".ast-grep/rules/no-direct-unwrap.yml"),
        "id: no-direct-unwrap\nlanguage: Rust\nseverity: error\nmessage: Avoid direct unwrap\nfiles:\n  - \"src/**\"\nrule:\n  pattern: $EXPR.unwrap()\n",
    )
    .unwrap();
    std::fs::write(
        repo.join("src/lib.rs"),
        "pub fn ok(x: Option<i32>) -> i32 { x.unwrap_or(0) }\n",
    )
    .unwrap();
    let base = commit(&repo, "base with ast-grep rule");

    let profile = target("demo", &data.join("projects.toml")).unwrap();
    let profile_hash = digest(&profile);
    let runner = TokioCommandRunner;
    let policy = plan_from_repo(&runner, &repo, &base, Some(&data.join("types")))
        .await
        .unwrap();

    // 1. Clean candidate passes base-frozen ast-grep stage.
    std::fs::write(
        repo.join("src/lib.rs"),
        "pub fn ok(x: Option<i32>) -> i32 { x.unwrap_or(42) }\n",
    )
    .unwrap();
    let head_clean = commit(&repo, "clean candidate");
    let rid1 = Uuid::new_v4().hyphenated().to_string();
    let bundle1 = inputs.join(format!("{rid1}-1-candidate.bundle"));
    git(
        &repo,
        &["bundle", "create", bundle1.to_str().unwrap(), "HEAD"],
    );
    let req1 = json!({
        "run_id": rid1,
        "attempt": 1,
        "phase": "verification",
        "bundle": bundle1.to_str().unwrap(),
        "target_id": "demo",
        "profile_hash": profile_hash,
        "stage_hash": policy.hash,
        "manifest": ".order-up.toml",
        "base": base,
        "head": head_clean,
        "expected_stages": ["ast-grep"],
        "result_format": 1,
    });
    let ast_grep_path = ensure_ast_grep_bin_dir(dir.path());
    let (code1, _stdout1, stderr1) =
        run_check_json_with_path(&inputs, &checks, &data, &req1, ast_grep_path.as_deref());
    assert_eq!(code1, 0, "clean candidate should pass, stderr1:\n{stderr1}");

    // 2. Candidate introducing `.unwrap()` fails base-frozen ast-grep stage.
    git(&repo, &["checkout", "-q", "--detach", &base]);
    std::fs::write(
        repo.join("src/lib.rs"),
        "pub fn bad(x: Option<i32>) -> i32 { x.unwrap() }\n",
    )
    .unwrap();
    let head_bad = commit(&repo, "introduces unwrap violation");
    let rid2 = Uuid::new_v4().hyphenated().to_string();
    let bundle2 = inputs.join(format!("{rid2}-1-candidate.bundle"));
    git(
        &repo,
        &["bundle", "create", bundle2.to_str().unwrap(), "HEAD"],
    );
    let req2 = json!({
        "run_id": rid2,
        "attempt": 1,
        "phase": "verification",
        "bundle": bundle2.to_str().unwrap(),
        "target_id": "demo",
        "profile_hash": profile_hash,
        "stage_hash": policy.hash,
        "manifest": ".order-up.toml",
        "base": base,
        "head": head_bad,
        "expected_stages": ["ast-grep"],
        "result_format": 1,
    });
    let (code2, stdout2, stderr2) =
        run_check_json_with_path(&inputs, &checks, &data, &req2, ast_grep_path.as_deref());
    assert_eq!(
        code2, STAGE_FAILED,
        "violation must fail stage, stderr2:\n{stderr2}"
    );
    let ctrl2: Value = serde_json::from_str(stdout2.trim()).unwrap();
    assert_eq!(ctrl2["failed_stage"], json!("ast-grep"));
}

#[tokio::test]
async fn lint_proof_rejects_dot_clippy_conflict_and_yaml_bypass_markers() {
    let dir = TempDir::new().unwrap();
    let data = seed_data_dir(dir.path());
    let inputs = dir.path().join("inputs");
    let checks = dir.path().join("checks");
    std::fs::create_dir_all(&inputs).unwrap();
    std::fs::create_dir_all(&checks).unwrap();

    let repo = dir.path().join("repo");
    std::fs::create_dir_all(repo.join("src")).unwrap();
    git(&repo, &["init", "-q"]);
    std::fs::write(
        repo.join(".order-up.toml"),
        "version = 2\n\n[stages.unit]\nname = \"Unit\"\ntrigger = [\"verification\"]\nargv = [\"true\"]\n",
    )
    .unwrap();
    std::fs::write(repo.join(".clippy.toml"), "msrv = \"1.89\"\n").unwrap();
    std::fs::write(
        repo.join("src/lib.rs"),
        "pub fn ok(x: Option<i32>) -> i32 { x.unwrap_or(0) }\n",
    )
    .unwrap();
    let base = commit(&repo, "base with .clippy.toml");

    let profile = target("demo", &data.join("projects.toml")).unwrap();
    let profile_hash = digest(&profile);
    let runner = TokioCommandRunner;
    let policy = plan_from_repo(&runner, &repo, &base, Some(&data.join("types")))
        .await
        .unwrap();

    let ast_grep_path = ensure_ast_grep_bin_dir(dir.path());
    let run_lp = |head: &str| {
        let rid = Uuid::new_v4().hyphenated().to_string();
        let bundle = inputs.join(format!("{rid}-1-candidate.bundle"));
        git(
            &repo,
            &["bundle", "create", bundle.to_str().unwrap(), "HEAD"],
        );
        let req = json!({
            "run_id": rid,
            "attempt": 1,
            "phase": "lint-proof",
            "task_kind": "lint-graduation",
            "bundle": bundle.to_str().unwrap(),
            "target_id": "demo",
            "profile_hash": profile_hash,
            "stage_hash": policy.hash,
            "manifest": ".order-up.toml",
            "base": base,
            "head": head,
            "expected_stages": ["lint-proof"],
            "result_format": 1,
        });
        run_check_json_with_path(&inputs, &checks, &data, &req, ast_grep_path.as_deref())
    };

    // 1. Creating `clippy.toml` when base tracks `.clippy.toml` -> StageFailed.
    std::fs::write(
        repo.join("clippy.toml"),
        "disallowed-methods = [\"std::env::set_var\"]\n",
    )
    .unwrap();
    let head_conflict = commit(&repo, "create conflicting clippy.toml");
    let (code1, _stdout1, stderr1) = run_lp(&head_conflict);
    assert_eq!(code1, STAGE_FAILED, "stderr1:\n{stderr1}");
    assert!(
        stderr1.contains("already tracks `.clippy.toml`"),
        "stderr1:\n{stderr1}"
    );

    // 2. Document-end `...` marker smuggling a second untested rule -> StageFailed.
    git(&repo, &["checkout", "-q", "--detach", &base]);
    std::fs::create_dir_all(repo.join(".ast-grep/rules")).unwrap();
    std::fs::create_dir_all(repo.join(".ast-grep/tests")).unwrap();
    std::fs::write(
        repo.join(".ast-grep/rules/no-unwrap.yml"),
        "id: no-unwrap\nlanguage: Rust\nseverity: error\nmessage: no unwrap\nrule:\n  pattern: $X.unwrap()\n...\nid: smuggled\nlanguage: Rust\nseverity: error\nmessage: smuggled\nrule:\n  pattern: $X.expect($Y)\n",
    )
    .unwrap();
    std::fs::write(
        repo.join(".ast-grep/tests/no-unwrap.yml"),
        "id: no-unwrap\nvalid:\n  - \"fn ok(x: Option<i32>) -> i32 { x.unwrap_or(0) }\"\ninvalid:\n  - \"fn bad(x: Option<i32>) -> i32 { x.unwrap() }\"\n",
    )
    .unwrap();
    let head_dots = commit(&repo, "smuggle rule after ...");
    let (code2, _stdout2, stderr2) = run_lp(&head_dots);
    assert_eq!(code2, STAGE_FAILED, "stderr2:\n{stderr2}");
    assert!(
        stderr2.contains("Multi-document YAML"),
        "stderr2:\n{stderr2}"
    );

    // 3. Rule with `severity: off` (plain, multiline, block scalar, and escaped) -> StageFailed.
    for (label, sev_block) in [
        ("plain-off", "severity: off"),
        ("multiline-off", "severity:\n  off"),
        ("block-off", "severity: |-\n  off"),
        ("escaped-off", "severity: \"\\x6fff\""),
    ] {
        git(&repo, &["checkout", "-q", "--detach", &base]);
        std::fs::create_dir_all(repo.join(".ast-grep/rules")).unwrap();
        std::fs::create_dir_all(repo.join(".ast-grep/tests")).unwrap();
        std::fs::write(
            repo.join(".ast-grep/rules/no-unwrap.yml"),
            format!(
                "id: no-unwrap\nlanguage: Rust\n{sev_block}\nmessage: no unwrap\nrule:\n  pattern: $X.unwrap()\n"
            ),
        )
        .unwrap();
        std::fs::write(
            repo.join(".ast-grep/tests/no-unwrap.yml"),
            "id: no-unwrap\nvalid:\n  - \"fn ok(x: Option<i32>) -> i32 { x.unwrap_or(0) }\"\ninvalid:\n  - \"fn bad(x: Option<i32>) -> i32 { x.unwrap() }\"\n",
        )
        .unwrap();
        let head_off = commit(&repo, &format!("rule with {label}"));
        let (code3, _stdout3, stderr3) = run_lp(&head_off);
        assert_eq!(
            code3, STAGE_FAILED,
            "{label} must fail, stderr3:\n{stderr3}"
        );
        assert!(stderr3.contains("severity:"), "{label} stderr3:\n{stderr3}");
    }

    // 4. Bare CR (`\r`) and Unicode line breaks (`\u{0085}`, `\u{2028}`, `\u{2029}`) -> StageFailed.
    for (label, sep) in [
        ("bare-cr", "\r"),
        ("unicode-nel", "\u{0085}"),
        ("unicode-ls", "\u{2028}"),
        ("unicode-ps", "\u{2029}"),
    ] {
        git(&repo, &["checkout", "-q", "--detach", &base]);
        std::fs::create_dir_all(repo.join(".ast-grep/rules")).unwrap();
        std::fs::create_dir_all(repo.join(".ast-grep/tests")).unwrap();
        std::fs::write(
            repo.join(".ast-grep/rules/no-unwrap.yml"),
            format!(
                "id: no-unwrap\nlanguage: Rust\nseverity: error\nmessage: ok{sep}---{sep}id: smuggled{sep}language: Rust{sep}severity: error{sep}message: bad{sep}rule:{sep}  pattern: $X.expect($Y)\nrule:\n  pattern: $X.unwrap()\n"
            ),
        )
        .unwrap();
        std::fs::write(
            repo.join(".ast-grep/tests/no-unwrap.yml"),
            "id: no-unwrap\nvalid:\n  - \"fn ok(x: Option<i32>) -> i32 { x.unwrap_or(0) }\"\ninvalid:\n  - \"fn bad(x: Option<i32>) -> i32 { x.unwrap() }\"\n",
        )
        .unwrap();
        let head_sep = commit(&repo, &format!("{label} smuggling"));
        let (code4, _stdout4, stderr4) = run_lp(&head_sep);
        assert_eq!(
            code4, STAGE_FAILED,
            "{label} smuggling must fail, stderr4:\n{stderr4}"
        );
        assert!(
            stderr4.contains("disallowed control or non-LF line-break"),
            "{label} stderr4:\n{stderr4}"
        );
    }

    // 5. Flow-list quote/desync smuggling of `severity: off` -> StageFailed.
    for (label, rule_yaml) in [
        (
            "plain-quote-flow-desync",
            "id: no-unwrap\nlanguage: Rust\nignores: [ a\"b ]\nseverity: off\nmessage: ok]\nrule:\n  pattern: $X.unwrap()\n",
        ),
        (
            "multiline-quote-flow-desync",
            "id: no-unwrap\nlanguage: Rust\nignores: [\n  \"unused\n  \" ]\nseverity: off\nmessage: ok]\nrule:\n  pattern: $X.unwrap()\n",
        ),
        (
            "missing-severity",
            "id: no-unwrap\nlanguage: Rust\nmessage: no unwrap\nrule:\n  pattern: $X.unwrap()\n",
        ),
    ] {
        git(&repo, &["checkout", "-q", "--detach", &base]);
        std::fs::create_dir_all(repo.join(".ast-grep/rules")).unwrap();
        std::fs::create_dir_all(repo.join(".ast-grep/tests")).unwrap();
        std::fs::write(repo.join(".ast-grep/rules/no-unwrap.yml"), rule_yaml).unwrap();
        std::fs::write(
            repo.join(".ast-grep/tests/no-unwrap.yml"),
            "id: no-unwrap\nvalid:\n  - \"fn ok(x: Option<i32>) -> i32 { x.unwrap_or(0) }\"\ninvalid:\n  - \"fn bad(x: Option<i32>) -> i32 { x.unwrap() }\"\n",
        )
        .unwrap();
        let head_smuggle = commit(&repo, &format!("{label} smuggling"));
        let (code5, _stdout5, stderr5) = run_lp(&head_smuggle);
        assert_eq!(
            code5, STAGE_FAILED,
            "{label} must fail, stderr5:\n{stderr5}"
        );
    }

    // 6. An `invalid:` test fixture that does NOT match the rule -> StageFailed.
    git(&repo, &["checkout", "-q", "--detach", &base]);
    std::fs::create_dir_all(repo.join(".ast-grep/rules")).unwrap();
    std::fs::create_dir_all(repo.join(".ast-grep/tests")).unwrap();
    std::fs::write(
        repo.join(".ast-grep/rules/no-unwrap.yml"),
        "id: no-unwrap\nlanguage: Rust\nseverity: error\nmessage: no unwrap\nrule:\n  pattern: $X.unwrap()\n",
    )
    .unwrap();
    std::fs::write(
        repo.join(".ast-grep/tests/no-unwrap.yml"),
        "id: no-unwrap\nvalid:\n  - \"fn ok(x: Option<i32>) -> i32 { x.unwrap_or(0) }\"\ninvalid:\n  - \"fn actually_safe(x: Option<i32>) -> i32 { x.unwrap_or(1) }\"\n",
    )
    .unwrap();
    let head_unmatched_invalid = commit(&repo, "invalid fixture does not trigger rule");
    let (code6, _stdout6, stderr6) = run_lp(&head_unmatched_invalid);
    assert_eq!(
        code6, STAGE_FAILED,
        "unmatched invalid fixture must fail, stderr6:\n{stderr6}"
    );

    // 7. Rule ID spoofing (`id: no-unwrap#untested`, `id: 'no-unwrap''-untested'`) and
    //    multiline quoted scalar / multiline flow mapping spoofing of `valid:`/`invalid:` or `severity:` -> StageFailed.
    for (label, rule_yaml, test_yaml) in [
        (
            "unspaced-hash-id-spoof",
            "id: no-unwrap#untested\nlanguage: Rust\nseverity: error\nmessage: no unwrap\nrule:\n  pattern: $X.unwrap()\n",
            "id: no-unwrap\nvalid:\n  - \"fn ok(x: Option<i32>) -> i32 { x.unwrap_or(0) }\"\ninvalid:\n  - \"fn bad(x: Option<i32>) -> i32 { x.unwrap() }\"\n",
        ),
        (
            "single-quote-escape-id-spoof",
            "id: 'no-unwrap''-untested'\nlanguage: Rust\nseverity: error\nmessage: no unwrap\nrule:\n  pattern: $X.unwrap()\n",
            "id: no-unwrap\nvalid:\n  - \"fn ok(x: Option<i32>) -> i32 { x.unwrap_or(0) }\"\ninvalid:\n  - \"fn bad(x: Option<i32>) -> i32 { x.unwrap() }\"\n",
        ),
        (
            "multiline-quoted-test-spoof",
            "id: no-unwrap\nlanguage: Rust\nseverity: error\nmessage: no unwrap\nrule:\n  pattern: $X.unwrap()\n",
            "id: no-unwrap\nnote: \"\nvalid:\n  - fake\ninvalid:\n  - fake\n  \"\n",
        ),
        (
            "multiline-quoted-rule-severity-spoof",
            "id: no-unwrap\nlanguage: Rust\nmessage: \"Avoid unwrap\nseverity: error\nnote: x\n  \"\nrule:\n  pattern: $X.unwrap()\n",
            "id: no-unwrap\nvalid:\n  - \"fn ok(x: Option<i32>) -> i32 { x.unwrap_or(0) }\"\ninvalid:\n  - \"fn bad(x: Option<i32>) -> i32 { x.unwrap() }\"\n",
        ),
        (
            "multiline-flow-mapping-spoof",
            "id: no-unwrap\nlanguage: Rust\nseverity: error\nmessage: no unwrap\nrule: {\n  pattern: $X.unwrap()\n}\n",
            "id: no-unwrap\nvalid:\n  - \"fn ok(x: Option<i32>) -> i32 { x.unwrap_or(0) }\"\ninvalid:\n  - \"fn bad(x: Option<i32>) -> i32 { x.unwrap() }\"\n",
        ),
        (
            "indented-flow-list-test-spoof",
            "id: no-unwrap\nlanguage: Rust\nseverity: error\nmessage: no unwrap\nrule:\n  pattern: $X.unwrap()\n",
            "id: no-unwrap\nnote1:\n  x: [\nvalid: [\"fake\"]\n  ]\nnote2:\n  y: [\ninvalid: [\"fake\"]\n  ]\n",
        ),
        (
            "quoted-key-block-scalar-spoof",
            "id: no-unwrap\nlanguage: Rust\nseverity: error\nmessage: no unwrap\nrule:\n  pattern: $X.unwrap()\n",
            "id: no-unwrap\nnote:\n  \"a: | # \":\n    b: \"\nvalid:\n  - fake\ninvalid:\n  - fake\n    \" # \"\n",
        ),
        (
            "interior-quote-parity-flow-spoof",
            "id: no-unwrap\nlanguage: Rust\nseverity: error\nmessage: no unwrap\nrule:\n  pattern: $X.unwrap()\n",
            "id: no-unwrap\nnote1: [ a\", \"]\" # \"\nvalid:\n  - fake\ninvalid:\n  - fake\n  ]\n",
        ),
        (
            "block-scalar-masquerading-as-sequence",
            "id: no-unwrap\nlanguage: Rust\nseverity: error\nmessage: no unwrap\nrule:\n  pattern: $X.unwrap()\n",
            "id: no-unwrap\nvalid: |\n  - fake\ninvalid: |\n  - fake\n",
        ),
        (
            "indented-dash-after-plain-scalar",
            "id: no-unwrap\nlanguage: Rust\nseverity: error\nmessage: no unwrap\nnote: foo\n  - |\n    bar\nrule:\n  pattern: $X.unwrap()\n",
            "id: no-unwrap\nvalid:\n  - \"fn ok(x: Option<i32>) -> i32 { x.unwrap_or(0) }\"\ninvalid:\n  - \"fn bad(x: Option<i32>) -> i32 { x.unwrap() }\"\n",
        ),
        (
            "unicode-nbsp-in-sequence-header",
            "id: no-unwrap\nlanguage: Rust\nseverity: error\nmessage: no unwrap\nrule:\n  pattern: $X.unwrap()\n",
            "id: no-unwrap\nvalid: \u{00A0}\n  - \"fn ok(x: Option<i32>) -> i32 { x.unwrap_or(0) }\"\ninvalid:\n  - \"fn bad(x: Option<i32>) -> i32 { x.unwrap() }\"\n",
        ),
    ] {
        git(&repo, &["checkout", "-q", "--detach", &base]);
        std::fs::create_dir_all(repo.join(".ast-grep/rules")).unwrap();
        std::fs::create_dir_all(repo.join(".ast-grep/tests")).unwrap();
        std::fs::write(repo.join(".ast-grep/rules/no-unwrap.yml"), rule_yaml).unwrap();
        std::fs::write(repo.join(".ast-grep/tests/no-unwrap.yml"), test_yaml).unwrap();
        let head_spoof = commit(&repo, label);
        let (code7, _stdout7, stderr7) = run_lp(&head_spoof);
        assert_eq!(
            code7, STAGE_FAILED,
            "{label} must fail, stderr7:\n{stderr7}"
        );
    }

    // 8. Adding a new rule file whose `id:` collides with an unchanged base rule -> StageFailed.
    git(&repo, &["checkout", "-q", "--detach", &base]);
    std::fs::create_dir_all(repo.join(".ast-grep/rules")).unwrap();
    std::fs::create_dir_all(repo.join(".ast-grep/tests")).unwrap();
    std::fs::write(
        repo.join(".ast-grep/rules/existing.yml"),
        "id: no-unwrap\nlanguage: Rust\nseverity: error\nmessage: existing rule\nrule:\n  pattern: $X.unwrap()\n",
    )
    .unwrap();
    std::fs::write(
        repo.join(".ast-grep/tests/existing.yml"),
        "id: no-unwrap\nvalid:\n  - \"fn ok(x: Option<i32>) -> i32 { x.unwrap_or(0) }\"\ninvalid:\n  - \"fn bad(x: Option<i32>) -> i32 { x.unwrap() }\"\n",
    )
    .unwrap();
    let base_with_rule = commit(&repo, "base with existing rule");
    let policy_with_rule =
        plan_from_repo(&runner, &repo, &base_with_rule, Some(&data.join("types")))
            .await
            .unwrap();
    std::fs::write(
        repo.join(".ast-grep/rules/duplicate.yml"),
        "id: no-unwrap\nlanguage: Rust\nseverity: error\nmessage: colliding rule\nrule:\n  pattern: $X.expect($Y)\n",
    )
    .unwrap();
    let head_collide = commit(&repo, "add rule with colliding id");
    let rid_col = Uuid::new_v4().hyphenated().to_string();
    let bundle_col = inputs.join(format!("{rid_col}-1-candidate.bundle"));
    git(
        &repo,
        &["bundle", "create", bundle_col.to_str().unwrap(), "HEAD"],
    );
    let req_col = json!({
        "run_id": rid_col,
        "attempt": 1,
        "phase": "lint-proof",
        "task_kind": "lint-graduation",
        "bundle": bundle_col.to_str().unwrap(),
        "target_id": "demo",
        "profile_hash": profile_hash,
        "stage_hash": policy_with_rule.hash,
        "manifest": ".order-up.toml",
        "base": base_with_rule,
        "head": head_collide,
        "expected_stages": ["lint-proof"],
        "result_format": 1,
    });
    let (code8, _stdout8, stderr8) =
        run_check_json_with_path(&inputs, &checks, &data, &req_col, ast_grep_path.as_deref());
    assert_eq!(
        code8, STAGE_FAILED,
        "colliding rule id with unchanged base rule must fail, stderr8:\n{stderr8}"
    );
    assert!(
        stderr8.contains("Duplicate ast-grep rule id `no-unwrap`"),
        "stderr8:\n{stderr8}"
    );
}

#[tokio::test]
async fn ui_fuzz_runs_base_frozen_spec_persists_seed_and_reproducer_and_respects_shadow_mode() {
    use std::os::unix::fs::PermissionsExt;

    let dir = TempDir::new().unwrap();
    let data = seed_data_dir(dir.path());
    let inputs = dir.path().join("inputs");
    let checks = dir.path().join("checks");
    std::fs::create_dir_all(&inputs).unwrap();
    std::fs::create_dir_all(&checks).unwrap();

    // Stub fuzz driver that asserts `/spec/<spec_rel>` comes strictly from the base commit,
    // echoes deterministic seed, and simulates clean pass or shrunk violation based on `mode.txt`.
    let driver = dir.path().join("stub-fuzz-driver.sh");
    std::fs::write(
        &driver,
        r##"#!/bin/sh
set -eu
work="$1"
spec_dir="$2"
payload="$(cat)"
seed="$(printf '%s' "$payload" | sed -n 's/.*"seed":\([0-9][0-9]*\).*/\1/p')"
spec_rel="$(printf '%s' "$payload" | sed -n 's/.*"spec_rel":"\([^"]*\)".*/\1/p')"
shadow="$(printf '%s' "$payload" | sed -n 's/.*"shadow":\(true\|false\).*/\1/p')"
spec_label="$(printf '%s' "$payload" | sed -n 's/.*"spec_label":"\([^"]*\)".*/\1/p')"

# Base-frozen spec must contain BASE_ONLY_MARKER (never CANDIDATE_TAMPERED).
if ! grep -q "BASE_ONLY_MARKER" "$spec_dir/$spec_rel"; then
  echo "base-frozen spec marker missing in $spec_dir/$spec_rel" >&2
  exit 1
fi
if grep -q "CANDIDATE_TAMPERED" "$spec_dir/$spec_rel"; then
  echo "candidate tampered spec leaked into $spec_dir/$spec_rel" >&2
  exit 1
fi

mode="$(cat "$work/mode.txt")"
if [ "$mode" = "driver_error" ]; then
  echo "simulated fuzz driver crash" >&2
  exit 1
elif [ "$mode" = "clean" ]; then
  printf '{"passed":true,"shadow":%s,"seed":%s,"spec":"%s","invariants":["no_uncaught_exceptions"],"steps_executed":12,"shrunk":false,"violated_properties":[],"reproducer":[]}\n' "$shadow" "$seed" "$spec_label"
else
  printf '{"passed":false,"shadow":%s,"seed":%s,"spec":"%s","invariants":["no_uncaught_exceptions"],"steps_executed":15,"original_steps":15,"shrunk_steps":2,"shrunk":true,"violated_properties":["noUncaughtExceptions"],"reproducer":[{"step":0,"action":"InitialLoad","url":"http://127.0.0.1:9301/"},{"step":1,"action":"Click(<button>)","url":"http://127.0.0.1:9301/","violation":"noUncaughtExceptions"}]}\n' "$shadow" "$seed" "$spec_label"
fi
"##,
    )
    .unwrap();
    std::fs::set_permissions(&driver, std::fs::Permissions::from_mode(0o755)).unwrap();

    let repo = dir.path().join("repo");
    std::fs::create_dir_all(repo.join("fuzz")).unwrap();
    git(&repo, &["init", "-q"]);
    std::fs::write(
        repo.join("fuzz/spec.ts"),
        "// BASE_ONLY_MARKER\nexport * from \"@antithesishq/bombadil/browser/defaults\";\n",
    )
    .unwrap();
    std::fs::write(repo.join("mode.txt"), "clean").unwrap();
    std::fs::write(
        repo.join(".order-up.toml"),
        r##"
version = 2
[stages.build]
name = "Build"
trigger = ["verification", "extended"]
argv = ["true"]

[app]
start = ["./server"]
ready_url = "http://127.0.0.1:9301/ready"

[app.criteria]
page = [{ open = "/" }, { expect_visible = "#app" }]

[app.fuzz]
trigger = ["extended"]
spec = "fuzz/spec.ts"
seed = 1337
time_budget_secs = 20
max_steps = 50
shrink_budget_secs = 10
shadow = true
"##,
    )
    .unwrap();
    let base_shadow = commit(&repo, "base shadow");

    let profile = target("demo", &data.join("projects.toml")).unwrap();
    let profile_hash = digest(&profile);
    let runner = TokioCommandRunner;
    let policy_shadow = plan_from_repo(&runner, &repo, &base_shadow, Some(&data.join("types")))
        .await
        .unwrap();

    // Candidate tampers with `fuzz/spec.ts` AND introduces a bug (`mode.txt = "bug"`).
    // Verifier must still use base-frozen spec, record seed + shrunk reproducer, and pass in shadow mode.
    std::fs::write(repo.join("fuzz/spec.ts"), "// CANDIDATE_TAMPERED\n").unwrap();
    std::fs::write(repo.join("mode.txt"), "bug").unwrap();
    let head_shadow_bug = commit(&repo, "candidate bug with tampered spec");

    let rid1 = Uuid::new_v4().hyphenated().to_string();
    let bundle1 = inputs.join(format!("{rid1}-1-candidate.bundle"));
    git(
        &repo,
        &["bundle", "create", bundle1.to_str().unwrap(), "HEAD"],
    );
    let req1 = json!({
        "run_id": rid1,
        "attempt": 1,
        "phase": "extended",
        "bundle": bundle1.to_str().unwrap(),
        "target_id": "demo",
        "profile_hash": profile_hash,
        "stage_hash": policy_shadow.hash,
        "manifest": ".order-up.toml",
        "base": base_shadow,
        "head": head_shadow_bug,
        "expected_stages": ["build", "order-up-ui-fuzz"],
        "result_format": 1,
    });
    let out1 = Command::new(bin())
        .args([
            "check",
            "--data-dir",
            data.to_str().unwrap(),
            "--inputs",
            inputs.to_str().unwrap(),
            "--workspace",
            checks.to_str().unwrap(),
        ])
        .env("ORDER_UP_FUZZ_DRIVER", &driver)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut child1 = out1;
    child1
        .stdin
        .take()
        .unwrap()
        .write_all(serde_json::to_string(&req1).unwrap().as_bytes())
        .unwrap();
    let res1 = child1.wait_with_output().unwrap();
    let stdout1 = String::from_utf8_lossy(&res1.stdout);
    let stderr1 = String::from_utf8_lossy(&res1.stderr);
    assert_eq!(
        res1.status.code(),
        Some(0),
        "shadow violation should exit 0 while recording evidence, stderr:\n{stderr1}"
    );
    let ctrl1: Value = serde_json::from_str(stdout1.trim()).unwrap();
    assert_eq!(ctrl1["passed"], json!(true));
    assert_eq!(ctrl1["ui_fuzz"]["passed"], json!(false));
    assert_eq!(ctrl1["ui_fuzz"]["shadow"], json!(true));
    assert_eq!(ctrl1["ui_fuzz"]["seed"], json!(1337));
    assert_eq!(ctrl1["ui_fuzz"]["shrunk"], json!(true));
    assert_eq!(ctrl1["ui_fuzz"]["shrunk_steps"], json!(2));
    assert_eq!(
        ctrl1["ui_fuzz"]["violated_properties"],
        json!(["noUncaughtExceptions"])
    );
    let adapter_req1 = order_up_adapters::verifier::VerifierRequest {
        head: head_shadow_bug.clone(),
        phase: order_up_adapters::verifier::VerifierPhase::Extended,
        target_id: Some("demo".to_owned()),
        expected_stages: vec!["build".to_owned(), "order-up-ui-fuzz".to_owned()],
        part: None,
        browser: None,
        attempt: Some(1),
        round: None,
        generation: None,
        result_format: Some(1),
        payload: serde_json::Map::new(),
    };
    let mut log1 = tempfile::tempfile().unwrap();
    let parsed1 =
        order_up_adapters::verifier::RawControlRecord::parse_unique_json(stdout1.as_bytes())
            .unwrap()
            .into_evidence(&mut log1, 0, 0, &adapter_req1, 0)
            .expect("shadow violation control record must pass adapter validation");
    assert_eq!(parsed1.ui_fuzz.as_ref().unwrap().seed, 1337);

    // Enforced mode (`shadow = false`): violation returns STAGE_FAILED (20) with seed + shrunk reproducer.
    git(&repo, &["checkout", "-q", "--detach", &base_shadow]);
    let manifest_enforced = std::fs::read_to_string(repo.join(".order-up.toml"))
        .unwrap()
        .replace("shadow = true", "shadow = false");
    std::fs::write(repo.join(".order-up.toml"), manifest_enforced).unwrap();
    let base_enforced = commit(&repo, "base enforced");
    let policy_enforced = plan_from_repo(&runner, &repo, &base_enforced, Some(&data.join("types")))
        .await
        .unwrap();
    std::fs::write(repo.join("mode.txt"), "bug").unwrap();
    let head_enforced_bug = commit(&repo, "enforced bug");

    let rid2 = Uuid::new_v4().hyphenated().to_string();
    let bundle2 = inputs.join(format!("{rid2}-1-candidate.bundle"));
    git(
        &repo,
        &["bundle", "create", bundle2.to_str().unwrap(), "HEAD"],
    );
    let req2 = json!({
        "run_id": rid2,
        "attempt": 1,
        "phase": "extended",
        "bundle": bundle2.to_str().unwrap(),
        "target_id": "demo",
        "profile_hash": profile_hash,
        "stage_hash": policy_enforced.hash,
        "manifest": ".order-up.toml",
        "base": base_enforced,
        "head": head_enforced_bug,
        "expected_stages": ["build", "order-up-ui-fuzz"],
        "result_format": 1,
    });
    let mut child2 = Command::new(bin())
        .args([
            "check",
            "--data-dir",
            data.to_str().unwrap(),
            "--inputs",
            inputs.to_str().unwrap(),
            "--workspace",
            checks.to_str().unwrap(),
        ])
        .env("ORDER_UP_FUZZ_DRIVER", &driver)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    child2
        .stdin
        .take()
        .unwrap()
        .write_all(serde_json::to_string(&req2).unwrap().as_bytes())
        .unwrap();
    let res2 = child2.wait_with_output().unwrap();
    let stdout2 = String::from_utf8_lossy(&res2.stdout);
    let stderr2 = String::from_utf8_lossy(&res2.stderr);
    assert_eq!(
        res2.status.code(),
        Some(STAGE_FAILED),
        "enforced violation must fail stage, stderr:\n{stderr2}"
    );
    let ctrl2: Value = serde_json::from_str(stdout2.trim()).unwrap();
    assert_eq!(ctrl2["passed"], json!(false));
    assert_eq!(ctrl2["failed_stage"], json!("order-up-ui-fuzz"));
    assert!(ctrl2.get("browser").is_none() || ctrl2["browser"].is_null());
    assert!(ctrl2.get("browser_error").is_none() || ctrl2["browser_error"].is_null());
    assert_eq!(ctrl2["ui_fuzz"]["passed"], json!(false));
    assert_eq!(ctrl2["ui_fuzz"]["shadow"], json!(false));
    assert_eq!(ctrl2["ui_fuzz"]["seed"], json!(1337));
    assert_eq!(ctrl2["ui_fuzz"]["reproducer"].as_array().unwrap().len(), 2);
    let adapter_req2 = order_up_adapters::verifier::VerifierRequest {
        head: head_enforced_bug.clone(),
        phase: order_up_adapters::verifier::VerifierPhase::Extended,
        target_id: Some("demo".to_owned()),
        expected_stages: vec!["build".to_owned(), "order-up-ui-fuzz".to_owned()],
        part: None,
        browser: None,
        attempt: Some(1),
        round: None,
        generation: None,
        result_format: Some(1),
        payload: serde_json::Map::new(),
    };
    let mut log2 = tempfile::tempfile().unwrap();
    let parsed2 =
        order_up_adapters::verifier::RawControlRecord::parse_unique_json(stdout2.as_bytes())
            .unwrap()
            .into_evidence(&mut log2, 0, 0, &adapter_req2, STAGE_FAILED)
            .expect("enforced violation control record must pass adapter validation");
    assert_eq!(parsed2.ui_fuzz.as_ref().unwrap().reproducer.len(), 2);

    // 3. Fuzz driver infra failure (`driver_error`): fails stage cleanly without emitting
    //    `browser` / `browser_error` (so adapter validation accepts the StageFailure).
    git(&repo, &["checkout", "-q", "--detach", &base_enforced]);
    std::fs::write(repo.join("mode.txt"), "driver_error").unwrap();
    let head_driver_err = commit(&repo, "driver error");
    let rid3 = Uuid::new_v4().hyphenated().to_string();
    let bundle3 = inputs.join(format!("{rid3}-1-candidate.bundle"));
    git(
        &repo,
        &["bundle", "create", bundle3.to_str().unwrap(), "HEAD"],
    );
    let req3 = json!({
        "run_id": rid3,
        "attempt": 1,
        "phase": "extended",
        "bundle": bundle3.to_str().unwrap(),
        "target_id": "demo",
        "profile_hash": profile_hash,
        "stage_hash": policy_enforced.hash,
        "manifest": ".order-up.toml",
        "base": base_enforced,
        "head": head_driver_err,
        "expected_stages": ["build", "order-up-ui-fuzz"],
        "result_format": 1,
    });
    let mut child3 = Command::new(bin())
        .args([
            "check",
            "--data-dir",
            data.to_str().unwrap(),
            "--inputs",
            inputs.to_str().unwrap(),
            "--workspace",
            checks.to_str().unwrap(),
        ])
        .env("ORDER_UP_FUZZ_DRIVER", &driver)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    child3
        .stdin
        .take()
        .unwrap()
        .write_all(serde_json::to_string(&req3).unwrap().as_bytes())
        .unwrap();
    let res3 = child3.wait_with_output().unwrap();
    let stdout3 = String::from_utf8_lossy(&res3.stdout);
    let stderr3 = String::from_utf8_lossy(&res3.stderr);
    assert_eq!(
        res3.status.code(),
        Some(STAGE_FAILED),
        "fuzz driver infra failure must return STAGE_FAILED, stderr:\n{stderr3}"
    );
    let ctrl3: Value = serde_json::from_str(stdout3.trim()).unwrap();
    assert_eq!(ctrl3["failed_stage"], json!("order-up-ui-fuzz"));
    assert!(ctrl3.get("browser").is_none() || ctrl3["browser"].is_null());
    assert!(ctrl3.get("browser_error").is_none() || ctrl3["browser_error"].is_null());
    let adapter_req3 = order_up_adapters::verifier::VerifierRequest {
        head: head_driver_err,
        phase: order_up_adapters::verifier::VerifierPhase::Extended,
        target_id: Some("demo".to_owned()),
        expected_stages: vec!["build".to_owned(), "order-up-ui-fuzz".to_owned()],
        part: None,
        browser: None,
        attempt: Some(1),
        round: None,
        generation: None,
        result_format: Some(1),
        payload: serde_json::Map::new(),
    };
    let mut log3 = tempfile::tempfile().unwrap();
    let parsed3 =
        order_up_adapters::verifier::RawControlRecord::parse_unique_json(stdout3.as_bytes())
            .unwrap()
            .into_evidence(&mut log3, 0, 0, &adapter_req3, STAGE_FAILED)
            .expect("fuzz driver error control record must pass adapter validation");
    assert!(parsed3.ui_fuzz.is_none());

    // 4. Verification phase with both `order-up-ui-acceptance` (passes) and enforced
    //    `order-up-ui-fuzz` (fails): StageFailure must omit `browser` so adapter accepts it.
    let browser_driver = dir.path().join("stub-browser-driver.sh");
    std::fs::write(
        &browser_driver,
        r##"#!/bin/sh
set -eu
cat >/dev/null
printf '{"page":0}\n'
"##,
    )
    .unwrap();
    std::fs::set_permissions(&browser_driver, std::fs::Permissions::from_mode(0o755)).unwrap();

    git(&repo, &["checkout", "-q", "--detach", &base_enforced]);
    let manifest_verif = std::fs::read_to_string(repo.join(".order-up.toml"))
        .unwrap()
        .replace("trigger = [\"extended\"]", "trigger = [\"verification\"]");
    std::fs::write(repo.join(".order-up.toml"), manifest_verif).unwrap();
    let base_verif = commit(&repo, "base verification fuzz");
    let policy_verif = plan_from_repo(&runner, &repo, &base_verif, Some(&data.join("types")))
        .await
        .unwrap();
    std::fs::write(repo.join("mode.txt"), "bug").unwrap();
    let head_verif_bug = commit(&repo, "verification fuzz bug");

    let rid4 = Uuid::new_v4().hyphenated().to_string();
    let bundle4 = inputs.join(format!("{rid4}-1-candidate.bundle"));
    git(
        &repo,
        &["bundle", "create", bundle4.to_str().unwrap(), "HEAD"],
    );
    let mut expected_browser = std::collections::BTreeMap::new();
    expected_browser.insert("page".to_owned(), 2i64);
    let req4 = json!({
        "run_id": rid4,
        "attempt": 1,
        "phase": "verification",
        "bundle": bundle4.to_str().unwrap(),
        "target_id": "demo",
        "profile_hash": profile_hash,
        "stage_hash": policy_verif.hash,
        "manifest": ".order-up.toml",
        "base": base_verif,
        "head": head_verif_bug,
        "expected_stages": ["build", "order-up-ui-acceptance", "order-up-ui-fuzz"],
        "browser": {"page": 2},
        "result_format": 1,
    });
    let mut child4 = Command::new(bin())
        .args([
            "check",
            "--data-dir",
            data.to_str().unwrap(),
            "--inputs",
            inputs.to_str().unwrap(),
            "--workspace",
            checks.to_str().unwrap(),
        ])
        .env("ORDER_UP_BROWSER_DRIVER", &browser_driver)
        .env("ORDER_UP_FUZZ_DRIVER", &driver)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    child4
        .stdin
        .take()
        .unwrap()
        .write_all(serde_json::to_string(&req4).unwrap().as_bytes())
        .unwrap();
    let res4 = child4.wait_with_output().unwrap();
    let stdout4 = String::from_utf8_lossy(&res4.stdout);
    let stderr4 = String::from_utf8_lossy(&res4.stderr);
    assert_eq!(
        res4.status.code(),
        Some(STAGE_FAILED),
        "verification-phase enforced fuzz violation must fail stage, stderr:\n{stderr4}"
    );
    let ctrl4: Value = serde_json::from_str(stdout4.trim()).unwrap();
    assert_eq!(ctrl4["failed_stage"], json!("order-up-ui-fuzz"));
    assert!(ctrl4.get("browser").is_none() || ctrl4["browser"].is_null());
    assert!(ctrl4.get("browser_error").is_none() || ctrl4["browser_error"].is_null());
    let adapter_req4 = order_up_adapters::verifier::VerifierRequest {
        head: head_verif_bug,
        phase: order_up_adapters::verifier::VerifierPhase::Verification,
        target_id: Some("demo".to_owned()),
        expected_stages: vec![
            "build".to_owned(),
            "order-up-ui-acceptance".to_owned(),
            "order-up-ui-fuzz".to_owned(),
        ],
        part: None,
        browser: Some(expected_browser.into()),
        attempt: Some(1),
        round: None,
        generation: None,
        result_format: Some(1),
        payload: serde_json::Map::new(),
    };
    let mut log4 = tempfile::tempfile().unwrap();
    let parsed4 = order_up_adapters::verifier::RawControlRecord::parse_unique_json(
        stdout4.as_bytes(),
    )
    .unwrap()
    .into_evidence(&mut log4, 0, 0, &adapter_req4, STAGE_FAILED)
    .expect(
        "verification-phase fuzz failure after browser acceptance must pass adapter validation",
    );
    assert_eq!(parsed4.ui_fuzz.as_ref().unwrap().seed, 1337);

    // 5. DAG single-stage dispatch (`phase = "verification"`, `stage = "order-up-ui-fuzz"`,
    //    `expected_stages = ["order-up-ui-fuzz"]`) resolves the synthetic fuzz stage via
    //    `policy.verification_stages()`, runs it cleanly, and passes adapter validation.
    git(&repo, &["checkout", "-q", "--detach", &base_verif]);
    std::fs::write(repo.join("mode.txt"), "clean").unwrap();
    std::fs::write(repo.join("app.txt"), "dag clean candidate\n").unwrap();
    let head_dag_clean = commit(&repo, "dag clean fuzz");
    let rid5 = Uuid::new_v4().hyphenated().to_string();
    let bundle5 = inputs.join(format!("{rid5}-1-candidate.bundle"));
    git(
        &repo,
        &["bundle", "create", bundle5.to_str().unwrap(), "HEAD"],
    );
    let req5 = json!({
        "run_id": rid5,
        "attempt": 1,
        "phase": "verification",
        "stage": "order-up-ui-fuzz",
        "bundle": bundle5.to_str().unwrap(),
        "target_id": "demo",
        "profile_hash": profile_hash,
        "stage_hash": policy_verif.hash,
        "manifest": ".order-up.toml",
        "base": base_verif,
        "head": head_dag_clean,
        "expected_stages": ["order-up-ui-fuzz"],
        "result_format": 1,
    });
    let mut child5 = Command::new(bin())
        .args([
            "check",
            "--data-dir",
            data.to_str().unwrap(),
            "--inputs",
            inputs.to_str().unwrap(),
            "--workspace",
            checks.to_str().unwrap(),
        ])
        .env("ORDER_UP_FUZZ_DRIVER", &driver)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    child5
        .stdin
        .take()
        .unwrap()
        .write_all(serde_json::to_string(&req5).unwrap().as_bytes())
        .unwrap();
    let res5 = child5.wait_with_output().unwrap();
    let stdout5 = String::from_utf8_lossy(&res5.stdout);
    let stderr5 = String::from_utf8_lossy(&res5.stderr);
    assert_eq!(
        res5.status.code(),
        Some(0),
        "DAG single-stage order-up-ui-fuzz dispatch must succeed, stderr:\n{stderr5}"
    );
    let mut dag_payload = serde_json::Map::new();
    dag_payload.insert("stage".into(), json!("order-up-ui-fuzz"));
    let adapter_req5 = order_up_adapters::verifier::VerifierRequest {
        head: head_dag_clean,
        phase: order_up_adapters::verifier::VerifierPhase::Verification,
        target_id: Some("demo".to_owned()),
        expected_stages: vec!["order-up-ui-fuzz".to_owned()],
        part: None,
        browser: None,
        attempt: Some(1),
        round: None,
        generation: None,
        result_format: Some(1),
        payload: dag_payload,
    };
    let mut log5 = tempfile::tempfile().unwrap();
    let parsed5 =
        order_up_adapters::verifier::RawControlRecord::parse_unique_json(stdout5.as_bytes())
            .unwrap()
            .into_evidence(&mut log5, 0, 0, &adapter_req5, 0)
            .expect("DAG single-stage ui_fuzz control record must pass adapter validation");
    let uf5 = parsed5.ui_fuzz.expect("DAG ui_fuzz evidence");
    assert!(uf5.passed);
    assert_eq!(uf5.seed, 1337);
}
