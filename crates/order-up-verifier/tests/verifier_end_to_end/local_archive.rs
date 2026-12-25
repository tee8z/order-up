//! Exercise local archive handoff through the verifier binary without Cargo or a database.

use std::fmt::Write;
use std::fs;
use std::path::PathBuf;

use order_up_adapters::command::TokioCommandRunner;
use order_up_policy::stages::plan_from_repo;
use order_up_verifier::candidate_paths;
use order_up_verifier::check::STAGE_FAILED;
use order_up_verifier::projects::{digest, target};
use serde_json::{json, Value};
use tempfile::TempDir;
use uuid::Uuid;

use super::{commit, git, run_check_json, seed_data_dir};

const CONSUMERS: [&str; 4] = ["unit", "postgres-buzz-db", "postgres-other", "integration"];

fn manifest() -> String {
    let mut manifest = String::from(
        r#"version = 2
[stages.build]
name = "Package tests"
trigger = ["verification"]
argv = ["sh", "stage.sh", "build"]
produces_artifact = "nextest-ci"

[stages.unrelated]
name = "Unselected archive consumer"
trigger = ["verification"]
paths = ["unrelated/**"]
argv = ["false"]
depends_on = ["build"]
consumes_artifact = "nextest-ci"
"#,
    );
    for stage in CONSUMERS {
        writeln!(
            manifest,
            r#"
[stages.{stage}]
name = "{stage}"
trigger = ["verification"]
argv = ["sh", "stage.sh", "{stage}"]
depends_on = ["build"]
consumes_artifact = "nextest-ci""#
        )
        .unwrap();
    }
    manifest
}

// Use the same fallback as the real scripts. A verifier without local artifact
// binding will pass unit, then lose the archive before the first database lane.
const STAGE: &str = r#"
set -eu
fallback=target/ci/nextest-ci.tar.zst
if [ "$1" = build ]; then
    test -z "${ORDER_UP_ARTIFACT_IN:-}"
    mkdir -p managed/ci
    ln -s managed target
    archive=${ORDER_UP_ARTIFACT_OUT:-$fallback}
    cp payload "$archive"
    printf '%s\n' "$archive" > packaged.path
    exit 0
fi

test -z "${ORDER_UP_ARTIFACT_OUT:-}"
archive=${ORDER_UP_ARTIFACT_IN:-$fallback}
if [ "$1" != unit ]; then
    test -L target && test ! -e target/ci || exit 1
    # Service-backed stages re-enter with the explicit path.
    if [ "$#" = 1 ]; then
        unset ORDER_UP_ARTIFACT_IN
        exec sh "$0" "$1" --archive-file "$archive"
    fi
    test "$2" = --archive-file
    archive=$3
fi
test "$archive" = "$(cat packaged.path)"
cmp payload "$archive"
echo "$1" >> consumed
if [ "$1" = unit ]; then
    mv managed retired
fi
if [ "$1" = "$(cat fail-at)" ]; then
    exit 42
fi
"#;

#[tokio::test]
async fn archive_survives_target_loss_and_is_cleaned_after_the_last_consumer() {
    run_pass(None).await;
}

#[tokio::test]
async fn archive_is_cleaned_when_a_consumer_fails() {
    run_pass(Some("postgres-other")).await;
}

async fn run_pass(fail_at: Option<&str>) {
    let root = TempDir::new().unwrap();
    let data = seed_data_dir(root.path());
    let inputs = root.path().join("inputs");
    let checks = root.path().join("checks");
    let repo = root.path().join("repo");
    for dir in [&inputs, &checks, &repo] {
        fs::create_dir(dir).unwrap();
    }
    git(&repo, &["init", "-q"]);
    fs::write(repo.join(".order-up.toml"), manifest()).unwrap();
    fs::write(repo.join("stage.sh"), STAGE).unwrap();
    fs::write(repo.join("payload"), b"opaque\0archive\xff").unwrap();
    let base = commit(&repo, "archive stages");
    fs::write(repo.join("fail-at"), fail_at.unwrap_or_default()).unwrap();
    let head = commit(&repo, "exercise archive handoff");
    let policy = plan_from_repo(&TokioCommandRunner, &repo, &base, Some(&data.join("types")))
        .await
        .unwrap();
    let id = Uuid::new_v4().to_string();
    let bundle = inputs.join(format!("{id}-1-candidate.bundle"));
    git(
        &repo,
        &["bundle", "create", bundle.to_str().unwrap(), "HEAD"],
    );
    let request = json!({
        "run_id": id, "attempt": 1, "bundle": bundle, "target_id": "demo",
        "profile_hash": digest(&target("demo", &data.join("projects.toml")).unwrap()),
        "stage_hash": policy.hash, "manifest": ".order-up.toml",
        "base": base, "head": head, "phase": "verification", "result_format": 1,
    });
    let work = candidate_paths::workspace(&checks, &request, "verification", None).unwrap();
    let (code, out, err) = run_check_json(&inputs, &checks, &data, &request);
    let receipt: Value =
        serde_json::from_str(&out).unwrap_or_else(|e| panic!("invalid receipt: {e}\n{out}\n{err}"));
    let expected = match fail_at {
        Some(stage) => {
            assert_eq!(code, STAGE_FAILED, "{err}");
            assert_eq!(receipt["failed_stage"], stage, "{err}");
            &CONSUMERS[..=CONSUMERS.iter().position(|s| *s == stage).unwrap()]
        }
        None => {
            assert_eq!(code, 0, "{err}");
            assert_eq!(receipt["passed"], true);
            assert_eq!(receipt["skipped_stages"], json!(["unrelated"]));
            &CONSUMERS[..]
        }
    };
    let consumed = fs::read_to_string(work.join("consumed")).unwrap();
    assert_eq!(consumed.lines().collect::<Vec<_>>(), expected, "{err}");

    let path = fs::read_to_string(work.join("packaged.path")).unwrap();
    let archive = PathBuf::from(path.trim_end());
    assert!(archive.is_absolute() && path.trim_end().ends_with(".tar.zst"));
    let scratch = archive.parent().unwrap();
    assert_eq!(scratch.parent().unwrap(), work.canonicalize().unwrap());
    assert_eq!(
        scratch.symlink_metadata().unwrap_err().kind(),
        std::io::ErrorKind::NotFound,
        "expected the verifier to remove {}",
        scratch.display()
    );
}
