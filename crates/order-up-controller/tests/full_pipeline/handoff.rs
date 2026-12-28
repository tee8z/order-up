//! One handoff contract per runtime, checked on the prompts that reach a worker.

use super::*;
use order_up_adapters::paseo::RemoteCandidateRef;
use order_up_core::config::RuntimeMode;

const COLLECT: &str = "Leave all source changes in the working tree";
const PUBLISH: &str = "You publish this change.";
const LESSON: &str = "Synthetic lesson: do not push before formatting";

/// A deployment prompt file that still carries the controller-collection wording.
const STALE_OVERRIDE: &str = "Follow repository instructions. Do not commit, push, deploy, or access other machines. Leave all source changes in the working tree; that is how you hand in your change.\n\n\
    When you finish, Orderup takes over. It collects your changes, signs a candidate commit, runs the repository's verification, has a separate reviewer check the change, and opens a draft pull request, where the owner reviews and merges it. None of these steps is yours, and none of them is a decision to raise. Leave builds and tests to Orderup's verification.\n\n\
    Do not commit credentials. Never push to the release branch.\n\n\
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
    assert_eq!(
        task.contains("Do not commit credentials. Never push to the release branch."),
        stale
    );
    if remote {
        assert!(!prompt.contains(COLLECT), "{prompt}");
        assert!(!prompt.contains("Do not commit, push"), "{prompt}");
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

/// Script an errored session whose transcript ends with this result block.
fn script_worker_error(h: &TestHarness, category: &str) {
    *h.paseo.coder_status_override.lock().unwrap() = Some("error".to_owned());
    *h.paseo.agent_log_items.lock().unwrap() = vec![json!({
        "type": "assistant_message",
        "text": format!(
            "Push was refused.\n```order-up-result\n{{\"status\":\"error\",\"category\":\"{category}\",\"reason\":\"SYNTHETIC_PRIVATE\"}}\n```"
        ),
    })];
}

async fn denied_publication(stale: bool) {
    let h = harness(
        RuntimeMode::Remote,
        CoderBehavior::UpdateSkillsAndAgents,
        stale,
    )
    .await;
    script_worker_error(&h, "publication_unavailable");
    let id = queue_consolidation(&h).await;
    let (stage, summary) = run_until_stage(&h, &id, "needs_you", 8).await;
    assert_eq!(stage, "needs_you", "{summary}");
    assert!(
        summary.contains("Category: publication_unavailable"),
        "{summary}"
    );
    assert!(summary.ends_with(&format!("/runs/{id}")), "{summary}");
    assert!(!summary.contains("SYNTHETIC_PRIVATE"), "{summary}");
    let run = h.db.read_handle().run_by_id(&id).await.unwrap().unwrap();
    assert_eq!((run.attempt, run.head), (1, None));
    assert_eq!(unconsolidated(&h).await, 1);
    h.db.update_run_fields(order_up_db::UpdateRunFieldsRequest {
        run_id: id.clone(),
        summary: Some("Edited summary".into()),
        ..Default::default()
    })
    .await
    .unwrap();
    let snapshot =
        h.db.read_handle()
            .schedule_snapshot_fast(OffsetDateTime::now_utc())
            .await
            .unwrap();
    assert!(snapshot
        .skill_consolidate
        .batches
        .iter()
        .any(|batch| batch.run_id == id
            && batch.blocks_target
            && batch.reason == "publication_unavailable"));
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
async fn a_cancel_during_a_denial_wins_over_the_owner_stop() {
    let h = harness(RuntimeMode::Remote, CoderBehavior::AwaitStartup, false).await;
    let id = queue_consolidation(&h).await;
    let (stage, summary) = run_until_stage(&h, &id, "coding", 3).await;
    assert_eq!(stage, "coding", "{summary}");
    script_worker_error(&h, "publication_unavailable");
    // Cancel after the observation, while the controller is still collecting evidence.
    *h.paseo.cancel_on_agent_logs.lock().unwrap() = Some((h.db.clone(), id.clone()));
    let row = h.db.read_handle().run_by_id(&id).await.unwrap().unwrap();
    h.controller
        .pipeline_context()
        .step_run(&row, CancellationToken::new())
        .await
        .unwrap();
    assert!(h.paseo.cancel_on_agent_logs.lock().unwrap().is_none());
    let run = h.db.read_handle().run_by_id(&id).await.unwrap().unwrap();
    assert!(run.is_cancelled());
    assert_ne!(run.stage, "needs_you", "{}", run.summary);
    let (stage, summary) = run_until_stage(&h, &id, "cancelled", 5).await;
    assert_eq!(stage, "cancelled", "{summary}");
    assert_eq!(h.paseo.coder_prompts.lock().unwrap().len(), 1);
    close_writer(h.writer).await;
}

/// A `buzz` controller is remote even when its runtime is local.
#[tokio::test]
async fn buzz_with_local_runtime_publishes_and_never_collects_its_checkout() {
    let h = setup_harness_with_config(
        CoderBehavior::UpdateSkillsAndAgents,
        MockVerifier::new(true),
        None,
        1,
        1,
        0,
        |config| {
            config.buzz = Some(
                serde_json::from_value(json!({
                    "relay_url": "http://127.0.0.1:1",
                    "channel_id": "00000000-0000-4000-8000-000000000000",
                    "agents": {}
                }))
                .unwrap(),
            );
        },
    )
    .await;
    let id = queue_consolidation(&h).await;
    let (stage, summary) = run_until_stage(&h, &id, "needs_you", 8).await;
    assert_eq!(stage, "needs_you", "{summary}");
    assert!(summary.contains("Category: missing_result"), "{summary}");
    let run = h.db.read_handle().run_by_id(&id).await.unwrap().unwrap();
    assert_eq!(run.head, None);
    assert_eq!(unconsolidated(&h).await, 1);
    assert_contract(&h.paseo.coder_prompts.lock().unwrap()[0], true, false);
    close_writer(h.writer).await;
}

#[tokio::test]
async fn other_hosted_coder_errors_report_a_category_and_history() {
    let h = harness(RuntimeMode::Remote, CoderBehavior::AwaitStartup, false).await;
    script_worker_error(&h, "other");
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
async fn a_reported_head_that_is_not_the_branch_tip_is_rejected_without_delivery() {
    let h = harness(RuntimeMode::Remote, CoderBehavior::AwaitStartup, false).await;
    let branch = "order-up/synthetic-consolidation";
    push_signed_skill(&h.bare_repo, branch);
    *h.paseo.remote_candidate.lock().unwrap() = Some(RemoteCandidateRef {
        head: "c".repeat(40),
        branch: branch.to_owned(),
        pr_url: None,
    });
    let id = queue_consolidation(&h).await;
    let (stage, summary) = run_until_stage(&h, &id, "needs_you", 25).await;
    assert_eq!(stage, "needs_you", "{summary}");
    assert!(summary.contains("Category: rejected_handoff"), "{summary}");
    assert!(summary.ends_with(&format!("/runs/{id}")), "{summary}");
    let run = h.db.read_handle().run_by_id(&id).await.unwrap().unwrap();
    assert_eq!((run.head, run.pr_url), (None, None));
    assert!(h.verifier.calls.lock().unwrap().is_empty());
    assert_eq!(unconsolidated(&h).await, 1);
    close_writer(h.writer).await;
}

async fn tick(h: &TestHarness) {
    h.controller
        .run_tick(CancellationToken::new(), true)
        .await
        .unwrap();
}

/// A hosted run whose worker is launched and not yet observed.
async fn launched_consolidation(h: &TestHarness) -> String {
    let id = queue_consolidation(h).await;
    let (stage, summary) = run_until_stage(h, &id, "coding", 5).await;
    assert_eq!(stage, "coding", "{summary}");
    id
}

/// Put the run back where restart recovery leaves an interrupted launch.
async fn interrupt_launch(h: &TestHarness, id: &str) {
    h.db.record_run_event(RecordRunEventRequest {
        run_id: id.to_owned(),
        stage: "queued".to_owned(),
        summary: "Synthetic restart.".to_owned(),
        stamp: None,
        notice: None,
        emit_outbox: false,
    })
    .await
    .unwrap();
}

async fn stage_of(h: &TestHarness, id: &str) -> (String, String) {
    let run = h.db.read_handle().run_by_id(id).await.unwrap().unwrap();
    (run.stage, run.summary)
}

fn launches(h: &TestHarness) -> usize {
    h.paseo.coder_prompts.lock().unwrap().len()
}

#[tokio::test]
async fn a_restart_with_an_unread_reply_adopts_the_worker_without_relaunching() {
    let h = harness(RuntimeMode::Remote, CoderBehavior::AwaitStartup, false).await;
    script_worker_error(&h, "publication_unavailable");
    let id = launched_consolidation(&h).await;
    interrupt_launch(&h, &id).await;
    h.paseo.unread_replies.store(1, Ordering::SeqCst);
    let (stage, summary) = run_until_stage(&h, &id, "needs_you", 5).await;
    assert_eq!(stage, "needs_you", "{summary}");
    assert!(summary.contains("publication_unavailable"), "{summary}");
    assert_eq!(h.paseo.unread_replies.load(Ordering::SeqCst), 0);
    assert_eq!(launches(&h), 1);
    close_writer(h.writer).await;
}

#[tokio::test]
async fn a_restart_that_cannot_look_up_the_worker_never_launches_another() {
    for failures in [1, 100] {
        let h = harness(RuntimeMode::Remote, CoderBehavior::AwaitStartup, false).await;
        let id = launched_consolidation(&h).await;
        interrupt_launch(&h, &id).await;
        h.paseo.failed_lookups.store(failures, Ordering::SeqCst);
        for _ in 0..12 {
            tick(&h).await;
        }
        let (stage, summary) = stage_of(&h, &id).await;
        assert_eq!(launches(&h), 1, "{summary}");
        if failures == 1 {
            assert_ne!(stage, "queued", "{summary}");
        } else {
            assert_eq!(stage, "needs_you", "{summary}");
            assert!(
                summary.contains("Category: worker_lookup_failed"),
                "{summary}"
            );
            assert!(summary.ends_with(&format!("/runs/{id}")), "{summary}");
        }
        close_writer(h.writer).await;
    }
}

#[tokio::test]
async fn transient_unread_replies_keep_the_worker_until_its_denial_arrives() {
    let h = harness(RuntimeMode::Remote, CoderBehavior::AwaitStartup, false).await;
    script_worker_error(&h, "publication_unavailable");
    let id = launched_consolidation(&h).await;
    h.paseo.unread_replies.store(9, Ordering::SeqCst);
    for _ in 0..9 {
        tick(&h).await;
        let (stage, summary) = stage_of(&h, &id).await;
        assert_eq!(stage, "coding", "{summary}");
    }
    tick(&h).await;
    let (stage, summary) = stage_of(&h, &id).await;
    assert_eq!(stage, "needs_you", "{summary}");
    assert!(
        summary.contains("Category: publication_unavailable"),
        "{summary}"
    );
    assert_eq!(launches(&h), 1);
    close_writer(h.writer).await;
}

#[tokio::test]
async fn a_persistently_unread_reply_stops_with_a_category_and_history() {
    let h = harness(RuntimeMode::Remote, CoderBehavior::AwaitStartup, false).await;
    let id = launched_consolidation(&h).await;
    h.paseo.unread_replies.store(100, Ordering::SeqCst);
    for _ in 0..9 {
        tick(&h).await;
    }
    assert_eq!(stage_of(&h, &id).await.0, "coding");
    tick(&h).await;
    let (stage, summary) = stage_of(&h, &id).await;
    assert_eq!(stage, "needs_you", "{summary}");
    assert!(summary.contains("Category: reply_unreadable"), "{summary}");
    assert!(summary.ends_with(&format!("/runs/{id}")), "{summary}");
    assert_eq!(launches(&h), 1);
    assert_eq!(unconsolidated(&h).await, 1);
    close_writer(h.writer).await;
}

/// Which head GitHub reports for the merged PR.
enum Merged {
    VerifiedCandidate,
    ReplacedHead,
    LandQueueRebase,
}

#[tokio::test]
async fn hosted_signed_draft_is_checked_reviewed_and_consolidates_on_merge() {
    hosted_signed_draft(Merged::VerifiedCandidate).await;
}

#[tokio::test]
async fn a_head_replaced_before_merge_does_not_consolidate_lessons() {
    hosted_signed_draft(Merged::ReplacedHead).await;
}

#[tokio::test]
async fn a_head_the_land_queue_verified_consolidates_lessons() {
    hosted_signed_draft(Merged::LandQueueRebase).await;
}

async fn hosted_signed_draft(merged: Merged) {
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
    let other = "b".repeat(40);
    let expected_left = match merged {
        Merged::VerifiedCandidate => 0,
        Merged::ReplacedHead => {
            *h.github.head_sha.lock().unwrap() = other;
            1
        }
        Merged::LandQueueRebase => {
            // A moved base makes the Land Queue rebase, verify and merge a new head.
            push_file_commit(
                &h.bare_repo,
                "main",
                None,
                "NOTES.md",
                "main moved ahead\n",
                "docs: move main",
            );
            register_open_pr(&h.github, 88, branch, &head);
            assert_eq!(queue_pr(&h, 88).await["status"], "queued");
            let report = h
                .controller
                .run_tick(CancellationToken::new(), true)
                .await
                .unwrap();
            assert_eq!(report.land_merged, 1);
            let landed = h.github.merged_prs.lock().unwrap()[0].1.clone();
            assert_ne!(landed, head);
            *h.github.head_sha.lock().unwrap() = landed;
            0
        }
    };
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
    let run = h.db.read_handle().run_by_id(&id).await.unwrap().unwrap();
    assert_eq!(run.stage, "merged", "{}", run.summary);
    assert_eq!(unconsolidated(&h).await, expected_left);
    if expected_left > 0 {
        let queued = h
            .controller
            .handle_rpc(json!({"action":"consolidate_skills","target_id":"demo","min_lessons":1}))
            .await
            .unwrap();
        assert_eq!(queued["queued"], true, "{queued}");
        let next =
            h.db.read_handle()
                .run_by_id(queued["run_id"].as_str().unwrap())
                .await
                .unwrap()
                .unwrap();
        assert!(next.summary.contains(&id));
    }
    close_writer(h.writer).await;
}
