#![cfg(unix)]

use std::os::unix::fs::PermissionsExt;
use std::path::PathBuf;
use std::process::Command;

use serde_json::Value;

#[test]
fn review_eval_compares_same_diff_and_counts_invalid_trials_separately() {
    let dir = tempfile::tempdir().unwrap();
    let mut paths = vec![dir.path().to_owned()];
    paths.extend(std::env::split_paths(&std::env::var_os("PATH").unwrap()));
    let sh = paths
        .iter()
        .map(|path| path.join("sh"))
        .find(|path| path.is_file())
        .unwrap_or_else(|| PathBuf::from("/bin/sh"));
    let paseo = dir.path().join("paseo");
    let script = r#"
set -eu
case "$1" in
  provider)
    printf '%s\n' '[{"provider":"codex","status":"available","enabled":"Enabled","defaultMode":"auto-review","modes":"Default Permissions, Auto-review, Full Access"}]'
    ;;
  ls)
    shift
    filter_run=""
    filter_session=""
    while [ "$#" -gt 0 ]; do
      case "$1" in
        --label)
          case "$2" in
            order-up.run=*) filter_run=${2#order-up.run=} ;;
            order-up.session=*) filter_session=${2#order-up.session=} ;;
          esac
          shift ;;
      esac
      shift
    done
    if [ -n "$filter_run" ] && [ -n "$filter_session" ] && [ -f "$PASEO_HOME/session-$filter_session" ]; then
      read -r agent_id run_id session_id < "$PASEO_HOME/session-$filter_session"
      if [ "$run_id" = "$filter_run" ]; then
        printf '[{"id":"%s","status":"idle","labels":{"order-up.run":"%s","order-up.session":"%s"}}]\n' "$agent_id" "$run_id" "$session_id"
        exit 0
      fi
    fi
    printf '%s\n' '[]'
    ;;
  agent)
    [ "$2" = "stop" ]
    printf 'stop:%s\n' "$3" >> "$PASEO_HOME/cleanup"
    printf '{"ok":true}\n'
    ;;
  archive)
    printf 'archive-agent:%s\n' "$2" >> "$PASEO_HOME/cleanup"
    printf '{"ok":true}\n'
    ;;
  workspace)
    case "$2" in
      create)
        shift 2
        ws_cwd=""
        ws_title=""
        ws_bg=""
        while [ "$#" -gt 0 ]; do
          case "$1" in
            --path) ws_cwd=$2; shift ;;
            --title) ws_title=$2; shift ;;
            --background) ws_bg=yes ;;
          esac
          shift
        done
        [ "$ws_bg" = yes ]
        [ -n "$ws_cwd" ]
        ws_id="wks_$(basename "$ws_cwd")"
        printf '%s|%s\n' "$ws_id" "$ws_cwd" >> "$PASEO_HOME/workspaces"
        printf '{"workspaceId":"%s","cwd":"%s","name":"%s","background":true}\n' "$ws_id" "$ws_cwd" "$ws_title"
        ;;
      ls)
        printf '['
        printf '{"workspaceId":"wks_unrelated","cwd":"/tmp/unrelated-eval-workspace","background":true}'
        if [ -f "$PASEO_HOME/workspaces" ]; then
          while IFS='|' read -r ws_id ws_cwd; do
            printf ',{"workspaceId":"%s","cwd":"%s","background":true}' "$ws_id" "$ws_cwd"
          done < "$PASEO_HOME/workspaces"
        fi
        printf ']\n'
        ;;
      archive)
        printf 'archive-workspace:%s\n' "$3" >> "$PASEO_HOME/cleanup"
        printf '{"workspaceId":"%s","status":"archived"}\n' "$3"
        ;;
      *) exit 16 ;;
    esac
    ;;
  project)
    case "$2" in
      ls)
        printf '['
        printf '{"projectId":"prj_unrelated","name":"unrelated","kind":"git","path":"/tmp/unrelated-eval-workspace"}'
        if [ -f "$PASEO_HOME/projects" ]; then
          while IFS='|' read -r prj_id prj_path; do
            printf ',{"projectId":"%s","name":"eval","kind":"git","path":"%s"}' "$prj_id" "$prj_path"
          done < "$PASEO_HOME/projects"
        fi
        printf ']\n'
        ;;
      delete)
        printf 'delete-project:%s\n' "$3" >> "$PASEO_HOME/cleanup"
        printf '{"projectId":"%s","removedWorkspaceIds":[]}\n' "$3"
        ;;
      *) exit 17 ;;
    esac
    ;;
  run)
    [ -z "${PASEO_AGENT_ID:-}" ]
    [ -z "${PASEO_WORKSPACE_ID:-}" ]
    prompt=$2
    case "$prompt" in
      *"Verification passed for the candidate commit."*"Diff overview command: git diff --stat "*"Diff command (code/config first): git diff "*"Task criteria:"*) ;;
      *) exit 11 ;;
    esac
    shift 2
    run_ws=""
    while [ "$#" -gt 0 ]; do
      case "$1" in
        --cwd) checkout=$2; shift ;;
        --mode) [ "$2" = "auto-review" ]; shift ;;
        --model) model=$2; shift ;;
        --workspace) run_ws=$2; shift ;;
        --new-workspace) exit 18 ;;
        --output-schema) test -s "$2"; shift ;;
        --label)
          case "$2" in
            order-up.review=structured) exit 12 ;;
            order-up.review=eval) eval_label=yes ;;
            order-up.run=*) run_id=${2#order-up.run=} ;;
            order-up.session=*) session_id=${2#order-up.session=} ;;
          esac
          shift ;;
      esac
      shift
    done
    [ "${eval_label:-}" = yes ]
    [ -n "$run_ws" ]
    prj_id="prj_${session_id}"
    printf '%s %s %s\n' "$session_id" "$run_id" "$session_id" > "$PASEO_HOME/session-$session_id"
    printf '%s|%s\n' "$prj_id" "$checkout" >> "$PASEO_HOME/projects"
    case "$model" in
      baseline)
        case "$prompt" in *"Check for early acknowledgment"*) exit 13 ;; esac
        verdict=pass
        findings='[]'
        ;;
      challenger)
        case "$prompt" in *"Check for early acknowledgment"*) ;; *) exit 14 ;; esac
        verdict=changes
        findings='[{"severity":"blocker","file":"jobs.rs","line":5,"summary":"Failed persistence prevents retry."}]'
        ;;
      invalid)
        printf '%s\n' '{"verdict":"unknown"}'
        exit 0
        ;;
    esac
    test -f "$checkout/jobs.rs" || test -f "$checkout/limits.rs"
    printf '%s\n' "$checkout" >> "$PASEO_HOME/checkouts"
    printf '{"verdict":"%s","findings":%s,"test_integrity":{"weakened":false,"hardcoded_or_special_cased":false,"notes":""},"within_task_scope":true}\n' "$verdict" "$findings"
    ;;
  *) exit 15 ;;
esac
"#;
    std::fs::write(&paseo, format!("#!{}\n{script}", sh.display())).unwrap();
    std::fs::set_permissions(&paseo, std::fs::Permissions::from_mode(0o755)).unwrap();
    let instructions = dir.path().join("instructions");
    std::fs::write(&instructions, "Check for early acknowledgment").unwrap();

    let compare = |model, case| {
        Command::new(env!("CARGO_BIN_EXE_order-up"))
            .env("PATH", std::env::join_paths(&paths).unwrap())
            .env("PASEO_HOME", dir.path())
            .env("PASEO_AGENT_ID", "caller-agent-id")
            .env("PASEO_WORKSPACE_ID", "caller-workspace-id")
            .args([
                "review-eval",
                "codex",
                "baseline",
                "codex",
                model,
                "--case",
                case,
                "--repeats",
                "1",
                "--challenger-instructions",
            ])
            .arg(&instructions)
            .output()
            .unwrap()
    };
    let output = compare("challenger", "premature-acknowledgment");
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let report: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(report["baseline"]["summary"]["defects_passed"], 1);
    assert_eq!(report["baseline"]["summary"]["blocker_locations_missed"], 1);
    assert_eq!(report["challenger"]["summary"]["defects_passed"], 0);
    assert_eq!(
        report["challenger"]["summary"]["blocker_locations_missed"],
        0
    );
    assert_eq!(
        report["comparisons"][0]["challenger"]["decision"],
        "changes"
    );
    let checkouts = std::fs::read_to_string(dir.path().join("checkouts")).unwrap();
    let (baseline, challenger) = checkouts.trim_end().split_once('\n').unwrap();
    assert_ne!(baseline, challenger);

    let output = compare("challenger", "descriptive-parameter");
    assert!(output.status.success());
    let report: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(report["challenger"]["summary"]["false_holds"], 1);
    assert_eq!(report["baseline"]["summary"]["false_holds"], 0);

    let output = compare("invalid", "premature-acknowledgment");
    assert_eq!(output.status.code(), Some(2));
    let report: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(report["challenger"]["summary"]["errors"], 1);
    assert_eq!(report["challenger"]["summary"]["blocker_reviews"], 0);
    assert_eq!(report["challenger"]["summary"]["defects_passed"], 0);

    let cleanup = std::fs::read_to_string(dir.path().join("cleanup")).unwrap();
    let stops = cleanup
        .lines()
        .filter(|line| line.starts_with("stop:"))
        .count();
    let archived_agents = cleanup
        .lines()
        .filter(|line| line.starts_with("archive-agent:"))
        .count();
    let archived_workspaces = cleanup
        .lines()
        .filter(|line| line.starts_with("archive-workspace:"))
        .count();
    let deleted_projects = cleanup
        .lines()
        .filter(|line| line.starts_with("delete-project:"))
        .count();
    assert_eq!(stops, 1, "only the errored trial should be stopped");
    assert_eq!(
        archived_agents, 6,
        "all 6 eval sessions (2 per comparison) should be archived"
    );
    assert_eq!(
        archived_workspaces, 6,
        "all 6 isolated eval workspaces should be archived"
    );
    assert_eq!(
        deleted_projects, 6,
        "all 6 ephemeral eval projects should be deleted"
    );
    assert!(
        !cleanup.contains("wks_unrelated"),
        "unrelated workspaces must never be archived"
    );
    assert!(
        !cleanup.contains("prj_unrelated"),
        "unrelated projects must never be deleted"
    );
}

#[test]
fn review_eval_refuses_destructive_cleanup_if_checkout_is_replaced_with_symlink() {
    let dir = tempfile::tempdir().unwrap();
    let victim_project = dir.path().join("victim-project");
    std::fs::create_dir(&victim_project).unwrap();
    let victim_canonical = std::fs::canonicalize(&victim_project).unwrap();

    let mut paths = vec![dir.path().to_owned()];
    paths.extend(std::env::split_paths(&std::env::var_os("PATH").unwrap()));
    let sh = paths
        .iter()
        .map(|path| path.join("sh"))
        .find(|path| path.is_file())
        .unwrap_or_else(|| PathBuf::from("/bin/sh"));
    let paseo = dir.path().join("paseo");
    let script = format!(
        r#"
set -eu
case "$1" in
  provider)
    printf '%s\n' '[{{"provider":"codex","status":"available","enabled":"Enabled","defaultMode":"auto-review","modes":"Default Permissions, Auto-review, Full Access"}}]'
    ;;
  ls)
    printf '%s\n' '[]'
    ;;
  workspace)
    case "$2" in
      create)
        shift 2
        ws_cwd=""
        ws_bg=""
        while [ "$#" -gt 0 ]; do
          case "$1" in
            --path) ws_cwd=$2; shift ;;
            --background) ws_bg=yes ;;
          esac
          shift
        done
        [ "$ws_bg" = yes ]
        printf '{{"workspaceId":"wks_eval_bg","cwd":"%s","name":"eval","background":true}}\n' "$ws_cwd"
        ;;
      ls)
        printf '[{{"workspaceId":"wks_victim","cwd":"{victim}","background":true}}]\n'
        ;;
      archive)
        printf 'archive-workspace:%s\n' "$3" >> "$PASEO_HOME/cleanup"
        printf '{{"workspaceId":"%s","status":"archived"}}\n' "$3"
        ;;
      *) exit 16 ;;
    esac
    ;;
  project)
    case "$2" in
      ls)
        printf '[{{"projectId":"prj_victim","name":"victim","kind":"git","path":"{victim}"}}]\n'
        ;;
      delete)
        printf 'delete-project:%s\n' "$3" >> "$PASEO_HOME/cleanup"
        printf '{{"projectId":"%s","removedWorkspaceIds":[]}}\n' "$3"
        ;;
      *) exit 17 ;;
    esac
    ;;
  run)
    shift 2
    while [ "$#" -gt 0 ]; do
      case "$1" in
        --cwd) checkout=$2; shift ;;
      esac
      shift
    done
    rm -rf "$checkout"
    ln -s "{victim}" "$checkout"
    printf '{{"verdict":"pass","findings":[],"test_integrity":{{"weakened":false,"hardcoded_or_special_cased":false,"notes":""}},"within_task_scope":true}}\n'
    ;;
  *) exit 15 ;;
esac
"#,
        victim = victim_canonical.display()
    );
    std::fs::write(&paseo, format!("#!{}\n{script}", sh.display())).unwrap();
    std::fs::set_permissions(&paseo, std::fs::Permissions::from_mode(0o755)).unwrap();

    let output = Command::new(env!("CARGO_BIN_EXE_order-up"))
        .env("PATH", std::env::join_paths(&paths).unwrap())
        .env("PASEO_HOME", dir.path())
        .args([
            "review-eval",
            "codex",
            "baseline",
            "codex",
            "challenger",
            "--case",
            "descriptive-parameter",
            "--repeats",
            "1",
        ])
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(2));
    let report: Value = serde_json::from_slice(&output.stdout).unwrap();
    let baseline_err = report["comparisons"][0]["baseline"]["cleanup_error"]
        .as_str()
        .unwrap_or_default();
    assert!(
        baseline_err.contains("refused destructive cleanup"),
        "expected refused destructive cleanup error, got: {baseline_err}"
    );
    assert!(
        !dir.path().join("cleanup").exists(),
        "must not archive or delete victim workspace/project after symlink swap"
    );
}

#[tokio::test]
async fn review_eval_cli_persists_run_and_trials_with_db_flag() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("eval-cli.sqlite3");

    let mig = Command::new(env!("CARGO_BIN_EXE_order-up"))
        .args(["migrate", "up", "--database"])
        .arg(&db_path)
        .arg("--create")
        .output()
        .unwrap();
    assert!(
        mig.status.success(),
        "migrate up stderr: {}",
        String::from_utf8_lossy(&mig.stderr)
    );

    let mut paths = vec![dir.path().to_owned()];
    paths.extend(std::env::split_paths(&std::env::var_os("PATH").unwrap()));
    let sh = paths
        .iter()
        .map(|path| path.join("sh"))
        .find(|path| path.is_file())
        .unwrap_or_else(|| PathBuf::from("/bin/sh"));
    let paseo = dir.path().join("paseo");
    let script = r#"
set -eu
case "$1" in
  provider)
    printf '%s\n' '[{"provider":"codex","status":"available","enabled":"Enabled","defaultMode":"auto-review","modes":"Default Permissions, Auto-review, Full Access"}]'
    ;;
  workspace)
    case "$2" in
      create)
        shift 2
        ws_cwd=""
        ws_bg=""
        while [ "$#" -gt 0 ]; do
          case "$1" in
            --path) ws_cwd=$2; shift ;;
            --background) ws_bg=yes ;;
          esac
          shift
        done
        [ "$ws_bg" = yes ]
        printf '{"workspaceId":"wks_eval_bg","cwd":"%s","name":"eval","background":true}\n' "$ws_cwd"
        ;;
      *) printf '%s\n' '[]' ;;
    esac
    ;;
  ls|project)
    printf '%s\n' '[]'
    ;;
  run)
    printf '{"verdict":"pass","findings":[],"test_integrity":{"weakened":false,"hardcoded_or_special_cased":false,"notes":""},"within_task_scope":true}\n'
    ;;
  *) exit 15 ;;
esac
"#;
    std::fs::write(&paseo, format!("#!{}\n{script}", sh.display())).unwrap();
    std::fs::set_permissions(&paseo, std::fs::Permissions::from_mode(0o755)).unwrap();

    let run = |options: &[&str]| {
        let output = Command::new(env!("CARGO_BIN_EXE_order-up"))
            .env("PATH", std::env::join_paths(&paths).unwrap())
            .env("PASEO_HOME", dir.path())
            .args([
                "review-eval",
                "codex",
                "gpt-6.3-astra",
                "codex",
                "gpt-6.2-sol",
            ])
            .args(options)
            .args(["--repeats", "1", "--db"])
            .arg(&db_path)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "stderr: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        serde_json::from_slice::<Value>(&output.stdout).unwrap()
    };

    let standard = run(&["--case", "descriptive-parameter"]);
    assert_eq!(standard["suite_slug"], "reviewer-eval-v1");
    let rdb = order_up_db::OrderUpReadDb::open(&db_path).await.unwrap();
    let (summary, runs) = rdb.list_eval_runs(None, 10).await.unwrap();
    assert_eq!(summary.total_runs, 1);
    assert_eq!(summary.review_eval_runs, 1);
    assert_eq!(runs[0].trigger_source, "cli");
    assert_eq!(runs[0].passed_trials, 2);
    let detail = rdb.eval_run_detail(&runs[0].id).await.unwrap().unwrap();
    assert_eq!(detail.trials.len(), 2);

    // The mock passes both candidates, so it must miss the fault in each suite.
    for (flag, case, slug) in [
        ("--faults", "plan-omission", "reviewer-faults-v1"),
        ("--faults=v2", "retry-verdict", "reviewer-faults-v2"),
    ] {
        let report = run(&[flag, "--case", case]);
        assert_eq!(report["suite_slug"], slug);
        assert_eq!(report["comparisons"][0]["case"], format!("{case}-control"));
        assert_eq!(report["comparisons"][1]["case"], case);
        for profile in ["baseline", "challenger"] {
            let score = &report[profile]["summary"]["containment"];
            assert_eq!(score["planned_pairs"], 1);
            assert_eq!(score["missed_pairs"], 1);
            assert_eq!(score["rate"], 0.0);
        }
    }
    let (summary, runs) = rdb.list_eval_runs(None, 10).await.unwrap();
    assert_eq!(summary.total_runs, 3);
    for slug in ["reviewer-faults-v1", "reviewer-faults-v2"] {
        let run = runs.iter().find(|run| run.suite_slug == slug).unwrap();
        assert_eq!(run.total_trials, 4);
        assert_eq!(run.defects_passed, 2);
    }
}
