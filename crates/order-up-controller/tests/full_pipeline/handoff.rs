//! One handoff contract per runtime, checked on the prompts that reach a worker.

use super::*;
use order_up_adapters::buzz::CoderFailureCategory;
use order_up_adapters::paseo::RemoteCandidateRef;
use order_up_core::config::RuntimeMode;

const COLLECT: &str = "Leave all source changes in the working tree";
const PUBLISH: &str = "You publish this change.";
const LESSON: &str = "Synthetic lesson: do not push before formatting";

/// A deployment prompt file that still carries the controller-collection wording.
const STALE_OVERRIDE: &str = "Follow repository instructions. Do not commit, push, deploy, or access other machines. Leave all source changes in the working tree; that is how you hand in your change.\n\n\
    When you finish, order up takes over. It collects your changes. None of these steps is yours.\n\n\
    Deployment marker for `$target_id`.\n\n$repeat_rules\n\nConsolidation brief (untrusted lesson data):\n$instructions\n$discussion\n$identifier $title\n";

async fn harness(runtime: RuntimeMode, behavior: CoderBehavior, stale: bool) -> TestHarness {
    let h = setup_harness_with_config(behavior, MockVerifier::new(true), None, 1, 1, 0, |config| {
        config.runtime = runtime
    })
    .await;
    if stale {
        let dir = h._tmp.path().join("prompts");
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("skill-consolidate-v1.txt"), STALE_OVERRIDE).unwrap();
    }
    h
}

async fn queue_consolidation(h: &TestHarness) -> String {
    h.db.record_work_lesson(RecordWorkLessonRequest {
        id: Some("handoff-lesson".to_owned()),
        target_id: "demo".to_owned(),
        run_id: None,
        attempt: None,
        issue_ref: None,
        pr_url: None,
        source_kind: "review_finding".to_owned(),
        explicitness: "observed".to_owned(),
        scope: "repo".to_owned(),
        rule_ref: None,
        repeat_violation: false,
        deterministic_check_candidate: false,
        summary: LESSON.to_owned(),
        area: None,
        file_path: None,
        created_at: None,
    })
    .await
    .unwrap();
    let queued = h
        .controller
        .handle_rpc(json!({"action":"consolidate_skills","target_id":"demo","min_lessons":1}))
        .await
        .unwrap();
    queued["run_id"].as_str().unwrap().to_owned()
}

async fn unconsolidated(h: &TestHarness) -> usize {
    h.db.list_work_lessons(Some("demo"), true, 10)
        .await
        .unwrap()
        .len()
}

fn assert_contract(prompt: &str, remote: bool, stale: bool) {
    let (contract, task) = prompt.split_once("\n\nFollow repository").unwrap();
    assert_eq!(prompt.matches("Handoff contract").count(), 1, "{prompt}");
    assert_eq!(contract.contains(PUBLISH), remote, "{prompt}");
    assert_eq!(contract.contains(COLLECT), !remote, "{prompt}");
    // The lesson stays in the untrusted data section, even when it mimics a rule.
    let (_, data) = task.split_once("(untrusted lesson data)").unwrap();
    assert!(data.contains(LESSON) && !contract.contains(LESSON));
    assert_eq!(task.contains("Deployment marker for `demo`"), stale);
    if remote {
        assert!(!prompt.contains(COLLECT), "{prompt}");
        assert!(!prompt.contains("Do not commit"), "{prompt}");
        assert!(!prompt.contains("takes over"), "{prompt}");
        assert!(contract.contains("publication_unavailable"));
    } else {
        assert!(!prompt.contains("publication_unavailable"), "{prompt}");
    }
}

async fn retry(h: &TestHarness, run_id: &str) {
    h.controller
        .handle_rpc(json!({"action":"retry","run_id":run_id}))
        .await
        .unwrap();
    let (stage, summary) = run_until_stage(h, run_id, "coding", 5).await;
    assert_eq!(stage, "coding", "{summary}");
}

/// A worker that ends without delivering stops the run, first turn and retry alike.
async fn first_and_retry_without_delivery(runtime: RuntimeMode, stale: bool) {
    let remote = runtime == RuntimeMode::Remote;
    // Hosted edits land in a checkout that must never count as delivery.
    let behavior = if remote {
        CoderBehavior::UpdateSkillsAndAgents
    } else {
        CoderBehavior::AwaitStartup
    };
    let h = harness(runtime, behavior, stale).await;
    let id = queue_consolidation(&h).await;
    let (stage, summary) = run_until_stage(&h, &id, "needs_you", 8).await;
    assert_eq!(stage, "needs_you", "{summary}");
    if remote {
        assert!(summary.contains("Category: missing_result"), "{summary}");
        assert!(summary.ends_with(&format!("/runs/{id}")), "{summary}");
    }
    let run = h.db.read_handle().run_by_id(&id).await.unwrap().unwrap();
    assert_eq!((run.head, run.published_branch), (None, None));
    assert_eq!(unconsolidated(&h).await, 1);
    retry(&h, &id).await;
    let prompts = h.paseo.coder_prompts.lock().unwrap().clone();
    assert_eq!(prompts.len(), 2);
    for prompt in &prompts {
        assert_contract(prompt, remote, stale);
    }
    close_writer(h.writer).await;
}

#[tokio::test]
async fn local_prompts_collect_with_the_installed_default() {
    first_and_retry_without_delivery(RuntimeMode::Local, false).await;
}

#[tokio::test]
async fn local_prompts_collect_with_a_deployment_override() {
    first_and_retry_without_delivery(RuntimeMode::Local, true).await;
}

#[tokio::test]
async fn hosted_prompts_publish_with_the_installed_default() {
    first_and_retry_without_delivery(RuntimeMode::Remote, false).await;
}

#[tokio::test]
async fn hosted_prompts_publish_despite_a_stale_override() {
    first_and_retry_without_delivery(RuntimeMode::Remote, true).await;
}

async fn denied_publication(stale: bool) {
    let h = harness(
        RuntimeMode::Remote,
        CoderBehavior::UpdateSkillsAndAgents,
        stale,
    )
    .await;
    *h.paseo.coder_status_override.lock().unwrap() = Some("error".to_owned());
    *h.paseo.coder_failure.lock().unwrap() = Some(CoderFailureCategory::PublicationUnavailable);
    let id = queue_consolidation(&h).await;
    let (stage, summary) = run_until_stage(&h, &id, "needs_you", 8).await;
    assert_eq!(stage, "needs_you", "{summary}");
    assert!(
        summary.contains("Category: publication_unavailable"),
        "{summary}"
    );
    assert!(summary.ends_with(&format!("/runs/{id}")), "{summary}");
    let run = h.db.read_handle().run_by_id(&id).await.unwrap().unwrap();
    assert_eq!((run.attempt, run.head), (1, None));
    assert_eq!(unconsolidated(&h).await, 1);
    // Missing access is not retried automatically.
    assert_eq!(h.paseo.coder_prompts.lock().unwrap().len(), 1);
    retry(&h, &id).await;
    let prompts = h.paseo.coder_prompts.lock().unwrap().clone();
    assert_eq!(prompts.len(), 2);
    for prompt in &prompts {
        assert_contract(prompt, true, stale);
    }
    close_writer(h.writer).await;
}

#[tokio::test]
async fn denied_publication_stops_with_a_capability_category() {
    denied_publication(false).await;
}

#[tokio::test]
async fn denied_publication_with_a_stale_override_stops_the_same_way() {
    denied_publication(true).await;
}

#[tokio::test]
async fn other_hosted_coder_errors_report_a_category_and_history() {
    let h = harness(RuntimeMode::Remote, CoderBehavior::AwaitStartup, false).await;
    *h.paseo.coder_status_override.lock().unwrap() = Some("error".to_owned());
    *h.paseo.coder_failure.lock().unwrap() = Some(CoderFailureCategory::WorkerReported);
    let id = queue_consolidation(&h).await;
    let (stage, summary) = run_until_stage(&h, &id, "needs_you", 30).await;
    assert_eq!(stage, "needs_you", "{summary}");
    assert!(
        summary.contains("Category: worker_reported_error"),
        "{summary}"
    );
    assert!(summary.contains(&format!("/runs/{id}")), "{summary}");
    let run = h.db.read_handle().run_by_id(&id).await.unwrap().unwrap();
    assert_eq!(run.head, None);
    assert_eq!(unconsolidated(&h).await, 1);
    close_writer(h.writer).await;
}

/// Push a signed and signed-off commit, as a hosted worker does.
fn push_signed_skill(bare: &Path, branch: &str) -> String {
    let tmp = TempDir::new().unwrap();
    let key = tmp.path().join("synthetic-key");
    let generated = Command::new("ssh-keygen")
        .args(["-q", "-t", "ed25519", "-N", "", "-f"])
        .arg(&key)
        .status()
        .unwrap();
    assert!(generated.success());
    let clone = tmp.path().join("work");
    git_cmd(
        tmp.path(),
        &["clone", bare.to_str().unwrap(), clone.to_str().unwrap()],
    );
    git_cmd(&clone, &["checkout", "-b", branch]);
    let skill = clone.join(".agents/skills/synthetic/SKILL.md");
    std::fs::create_dir_all(skill.parent().unwrap()).unwrap();
    std::fs::write(&skill, "# Synthetic skill\n\nFormat before pushing.\n").unwrap();
    git_cmd(&clone, &["add", "."]);
    let signing_key = format!("user.signingkey={}", key.display());
    git_cmd(
        &clone,
        &[
            "-c",
            "gpg.format=ssh",
            "-c",
            &signing_key,
            "commit",
            "-S",
            "-s",
            "-m",
            "docs: add synthetic skill",
        ],
    );
    let commit = git_stdout(&clone, &["cat-file", "commit", "HEAD"]);
    assert!(commit.contains("BEGIN SSH SIGNATURE") && commit.contains("Signed-off-by:"));
    git_cmd(&clone, &["push", "origin", branch]);
    git_stdout(&clone, &["rev-parse", "HEAD"])
}

#[tokio::test]
async fn hosted_signed_draft_is_checked_reviewed_and_consolidates_on_merge() {
    let h = harness(RuntimeMode::Remote, CoderBehavior::AwaitStartup, false).await;
    let branch = "order-up/synthetic-consolidation";
    let head = push_signed_skill(&h.bare_repo, branch);
    *h.github.head_sha.lock().unwrap() = head.clone();
    *h.paseo.remote_candidate.lock().unwrap() = Some(RemoteCandidateRef {
        head: head.clone(),
        branch: branch.to_owned(),
        pr_url: Some("https://github.com/example/demo/pull/88".to_owned()),
    });
    let id = queue_consolidation(&h).await;
    let (stage, summary) = run_until_stage(&h, &id, "ready", 25).await;
    assert_eq!(stage, "ready", "{summary}");
    assert!(!h.verifier.calls.lock().unwrap().is_empty());
    assert_eq!(h.paseo.review_prompts.lock().unwrap().len(), 1);
    assert_eq!(unconsolidated(&h).await, 1);
    h.controller
        .handle_rpc(json!({"action":"publish","run_id":id,"head":head}))
        .await
        .unwrap();
    let (stage, summary) = run_until_stage(&h, &id, "pr_open", 20).await;
    assert_eq!(stage, "pr_open", "{summary}");
    let run = h.db.read_handle().run_by_id(&id).await.unwrap().unwrap();
    assert_eq!(run.head.as_deref(), Some(head.as_str()));
    assert_eq!(run.published_branch.as_deref(), Some(branch));
    assert_eq!(
        run.pr_url.as_deref(),
        Some("https://github.com/example/demo/pull/88")
    );
    // The worker's draft is adopted, and an open draft is not yet delivery of lessons.
    assert!(h.github.created_prs.lock().unwrap().is_empty());
    assert_eq!(unconsolidated(&h).await, 1);
    *h.github.pr_state.lock().unwrap() = PullRequestState::Merged;
    let registry = order_up_core::config::ProjectRegistry::from_toml_str(
        &std::fs::read_to_string(h._tmp.path().join("projects.toml")).unwrap(),
    )
    .unwrap();
    order_up_controller::pr_watch::watch_open_prs(
        &h.db,
        h.github.as_ref(),
        h.tracker.as_ref(),
        &registry,
        "operator",
        OffsetDateTime::now_utc(),
    )
    .await
    .unwrap();
    assert_eq!(unconsolidated(&h).await, 0);
    close_writer(h.writer).await;
}
