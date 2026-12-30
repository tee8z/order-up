//! Synthetic host and CLI evidence, real controller, grants path and SQLite.
//! No relay, signed messages, Fleet, agents, or external review service.
use super::*;
use order_up_controller::pipeline::PipelineContext;
use planning::{BuildAction, BuildBrief, PlanningControls, VerifiedControl};
use review::{ReviewAuthority, ReviewBinding, ReviewDecision, Reviewer, VerifiedReview};

#[derive(Clone)]
struct Click {
    id: Uuid,
    actor: String,
    scope: Scope,
    brief: BuildBrief,
    action: BuildAction,
    expires: OffsetDateTime,
}

#[async_trait]
impl PlanningControls for Click {
    async fn current(&self, id: Uuid) -> Option<VerifiedControl> {
        (self.id == id).then(|| VerifiedControl {
            action_id: id,
            actor: self.actor.clone(),
            scope: self.scope.clone(),
            brief: self.brief.clone(),
            action: self.action.clone(),
            expires: self.expires,
        })
    }
}

impl Click {
    fn offer(f: &Fixture) -> Self {
        Self {
            id: Uuid::new_v4(),
            actor: f.scope.owner_key.clone(),
            scope: f.scope.clone(),
            brief: BuildBrief {
                revision: 1,
                initiator: f.scope.owner_key.clone(),
                builder: None,
                reviewer: None,
                title: "Synthetic task".into(),
                instructions: "Preserve export order.".into(),
                acceptance_checks: "Break timestamp ties by row ID.".into(),
            },
            action: BuildAction::Offer,
            expires: OffsetDateTime::now_utc() + time::Duration::minutes(1),
        }
    }

    fn decision(&self, action: BuildAction) -> Self {
        Self {
            id: Uuid::new_v4(),
            action,
            actor: self.scope.owner_key.clone(),
            ..self.clone()
        }
    }

    fn accept(&self, id: &str) -> Self {
        self.decision(BuildAction::Accept {
            handoff_id: id.into(),
        })
    }

    async fn record(&self, intake: &BuzzIntake<'_>, f: &Fixture) -> anyhow::Result<()> {
        intake.record_build_control(&f.host(), self, self.id).await
    }

    // Simulate the CLI's already verified event row. This fixture has no signing key.
    fn set_task(&self, f: &mut Fixture, index: usize) {
        Self::set_instructions(f, index, self.brief.task_instructions().unwrap());
    }

    fn set_instructions(f: &mut Fixture, index: usize, instructions: String) {
        let mut body: Value =
            serde_json::from_str(f.rows[index]["content"].as_str().unwrap()).unwrap();
        body["instructions"] = json!(instructions);
        f.rows[index]["content"] = json!(body.to_string());
    }
}

#[tokio::test]
async fn only_current_selected_builder_can_accept_and_read_back_one_run() {
    let h = setup_harness(CoderBehavior::AddFeatureAndTest, true).await;
    let intake = h.controller.buzz_intake();
    let mut f = Fixture::new(Fault::None);
    let first = Click::offer(&f);
    first.set_task(&mut f, 0);
    first.record(&intake, &f).await.unwrap();
    first.record(&intake, &f).await.unwrap();
    // Even a valid private dispatch cannot bypass an open planning decision.
    assert!(intake
        .hosted(Some(&f.host()), Delivery::Original, f.id(0))
        .await
        .is_none());
    let declined = first.decision(BuildAction::Decline);
    declined.record(&intake, &f).await.unwrap();
    assert!(first.accept(f.id(0)).record(&intake, &f).await.is_err());
    let mut second = Click::offer(&f);
    second.brief.revision = 2;
    second.set_task(&mut f, 1);
    second.record(&intake, &f).await.unwrap();
    assert!(second.accept(f.id(0)).record(&intake, &f).await.is_err());
    let accept = second.accept(f.id(1));
    // Discussion and agent replies never stand in for the signed human task.
    for text in ["/build", "Ready to build", "Accept build", "> Accept build"] {
        f.rows[3]["content"] = json!(text);
        assert!(second.accept(f.id(3)).record(&intake, &f).await.is_err());
    }
    f.rows[1]["agent"] = json!(true);
    assert!(accept.record(&intake, &f).await.is_err());
    f.rows[1]["agent"] = json!(false);
    let mut changed = accept.clone();
    changed.brief.acceptance_checks = "Skip checks".into();
    assert!(changed.record(&intake, &f).await.is_err());
    f.fault = Fault::Channel;
    assert!(accept.record(&intake, &f).await.is_err());
    f.fault = Fault::None;
    h.db.mutations().fail_commit_after(0).await;
    assert!(accept.record(&intake, &f).await.is_err());
    assert!(intake
        .hosted(Some(&f.host()), Delivery::Original, f.id(1))
        .await
        .is_none());
    accept.record(&intake, &f).await.unwrap();
    assert!(intake
        .hosted(Some(&f.host()), Delivery::Original, f.id(0))
        .await
        .is_none());
    f.fault = Fault::NoDispatch;
    assert!(intake
        .hosted(Some(&f.host()), Delivery::Original, f.id(1))
        .await
        .is_none());
    assert_eq!(count(&h.db).await, 0);
    f.fault = Fault::NoRead;
    assert!(intake
        .hosted(Some(&f.host()), Delivery::Original, f.id(1))
        .await
        .is_none());
    assert_eq!(count(&h.db).await, 1);
    let config = h.controller.config().clone();
    close_writer(h.writer).await;
    drop(h.controller);
    drop(h.db);
    let (db, writer) = OrderUpWriteDb::open(&h.db_path, 16, None).await.unwrap();
    let intake = BuzzIntake::new(&config, &db);
    f.fault = Fault::None;
    accept.record(&intake, &f).await.unwrap();
    assert!(second
        .decision(BuildAction::Decline)
        .record(&intake, &f)
        .await
        .is_err());
    let run = intake
        .hosted(Some(&f.host()), Delivery::ReplyLost, f.id(1))
        .await
        .unwrap();
    assert_eq!(
        intake
            .hosted(Some(&f.host()), Delivery::Reconnect, f.id(1))
            .await,
        Some(run.clone())
    );
    assert_eq!(
        events(&db, std::slice::from_ref(&run)).await,
        vec![(1, run, 1, "queued".into())]
    );
    assert_eq!(count(&db).await, 1);
    close_writer(writer).await;
}

#[tokio::test]
async fn planning_refuses_stale_permissions_conflicting_offers_and_unavailable_review() {
    let h = setup_harness(CoderBehavior::AddFeatureAndTest, true).await;
    let intake = h.controller.buzz_intake();
    let mut f = Fixture::new(Fault::None);
    let mut offer = Click::offer(&f);
    offer.actor = "b".repeat(64);
    offer.brief.initiator = offer.actor.clone();
    offer.brief.builder = Some(f.scope.owner_key.clone());
    let mut wrong = offer.clone();
    wrong.brief.reviewer = wrong.brief.builder.clone();
    assert!(wrong.record(&intake, &f).await.is_err());
    wrong = offer.clone();
    wrong.expires = OffsetDateTime::UNIX_EPOCH;
    assert!(wrong.record(&intake, &f).await.is_err());
    wrong = offer.clone();
    wrong.scope.destination = Uuid::new_v4();
    assert!(wrong.record(&intake, &f).await.is_err());
    offer.brief.reviewer = Some("c".repeat(64));
    assert!(offer.record(&intake, &f).await.is_err());
    assert!(offer.accept(f.id(0)).record(&intake, &f).await.is_err());
    offer.brief.reviewer = None;
    let mut other = offer.clone();
    other.id = Uuid::new_v4();
    other.brief.acceptance_checks = "Verify same-second ties.".into();
    let (a, b) = tokio::join!(offer.record(&intake, &f), other.record(&intake, &f));
    assert_ne!(a.is_ok(), b.is_ok());
    let (winner, loser) = if a.is_ok() {
        (offer, other)
    } else {
        (other, offer)
    };
    assert!(loser
        .decision(BuildAction::Decline)
        .record(&intake, &f)
        .await
        .is_err());
    let mut refusal = winner.decision(BuildAction::Decline);
    refusal.actor = winner.actor.clone();
    assert!(refusal.record(&intake, &f).await.is_err());
    winner.set_task(&mut f, 0);
    let mut wrong_builder = winner.accept(f.id(0));
    wrong_builder.actor = winner.actor.clone();
    assert!(wrong_builder.record(&intake, &f).await.is_err());
    assert!(intake
        .hosted(Some(&f.host()), Delivery::Original, f.id(0))
        .await
        .is_none());
    winner
        .decision(BuildAction::Decline)
        .record(&intake, &f)
        .await
        .unwrap();
    assert_eq!(count(&h.db).await, 0);
    close_writer(h.writer).await;
}

struct ReviewHost {
    scope: Scope,
    reviewer: Reviewer,
    evidence: Mutex<Option<VerifiedReview>>,
}

#[async_trait]
impl ReviewAuthority for ReviewHost {
    async fn reviewer_kitchen(&self, scope: &Scope, key: &str) -> Option<Uuid> {
        (scope == &self.scope && key == self.reviewer.key).then_some(self.reviewer.kitchen)
    }

    async fn current(&self, _: &ReviewBinding, _: Option<Uuid>) -> Option<VerifiedReview> {
        // Return even mismatched evidence to exercise the controller's own checks.
        self.evidence.lock().unwrap().clone()
    }
}

impl ReviewHost {
    fn new(f: &Fixture) -> Self {
        Self {
            scope: f.scope.clone(),
            reviewer: Reviewer {
                key: "c".repeat(64),
                kitchen: Uuid::new_v4(),
            },
            evidence: Mutex::new(None),
        }
    }

    fn present(&self, evidence: &VerifiedReview) {
        *self.evidence.lock().unwrap() = Some(evidence.clone());
    }

    async fn dispatch(&self, intake: &BuzzIntake<'_>, f: &mut Fixture) -> String {
        let mut offer = Click::offer(f);
        offer.brief.reviewer = Some(self.reviewer.key.clone());
        offer.record(intake, f).await.unwrap();
        let accept = offer.accept(f.id(0));
        let instructions = offer
            .brief
            .reviewed_task_instructions(self.reviewer.kitchen)
            .unwrap();
        Click::set_instructions(f, 0, instructions);
        accept.record(intake, f).await.unwrap();
        intake
            .hosted(Some(&f.host()), Delivery::Original, f.id(0))
            .await
            .unwrap()
    }
}

// Stand in for coding and verification. The ready transition, named review,
// retry and publication requests go through their real writer paths.
async fn start_candidate(h: &TestHarness, run: &str, head: &str) {
    h.db.update_run_fields(order_up_db::UpdateRunFieldsRequest {
        run_id: run.into(),
        stage: Some("reviewing".into()),
        head: Some(head.into()),
        tree: Some("c".repeat(40)),
        ..Default::default()
    })
    .await
    .unwrap();
}

async fn finish_candidate(h: &TestHarness, run: &str) -> String {
    h.db.record_run_event(RecordRunEventRequest {
        run_id: run.into(),
        stage: "ready".into(),
        summary: "Synthetic verification and independent review passed.".into(),
        stamp: None,
        notice: None,
        emit_outbox: false,
    })
    .await
    .unwrap()
    .stage
}

async fn candidate(h: &TestHarness, run: &str, head: &str, approved: bool) -> VerifiedReview {
    let binding = h.db.buzz_review(run).await.unwrap().unwrap();
    assert_eq!(binding.head.as_deref(), Some(head));
    VerifiedReview {
        actor: binding.reviewer.key.clone(),
        decision: ReviewDecision {
            binding,
            action_id: Uuid::new_v4(),
            event_id: Uuid::new_v4().simple().to_string().repeat(2),
            approved,
            valid_until: OffsetDateTime::now_utc() + time::Duration::minutes(1),
        },
    }
}

#[tokio::test]
async fn named_review_pins_the_selected_kitchen_in_the_offer_and_signed_task() {
    let h = setup_harness(CoderBehavior::AddFeatureAndTest, true).await;
    let mut f = Fixture::new(Fault::None);
    let mut host = ReviewHost::new(&f);
    let intake = h.controller.buzz_intake().with_review_authority(&host);
    let mut offer = Click::offer(&f);
    offer.brief.reviewer = Some("d".repeat(64));
    assert!(offer.record(&intake, &f).await.is_err());
    offer.brief.reviewer = Some(host.reviewer.key.clone());
    let mut config = h.controller.config().clone();
    config.runtime = order_up_core::config::RuntimeMode::Remote;
    let remote = BuzzIntake::new(&config, &h.db).with_review_authority(&host);
    assert!(offer.record(&remote, &f).await.is_err());
    let mut same = ReviewHost::new(&f);
    same.reviewer.kitchen = f.scope.destination;
    let shared = h.controller.buzz_intake().with_review_authority(&same);
    assert!(offer.record(&shared, &f).await.is_err());
    offer.record(&intake, &f).await.unwrap();
    let accept = offer.accept(f.id(0));
    offer.set_task(&mut f, 0);
    assert!(accept.record(&intake, &f).await.is_err());

    let replacement = Uuid::new_v4();
    let instructions = offer.brief.reviewed_task_instructions(replacement).unwrap();
    Click::set_instructions(&mut f, 0, instructions);
    assert!(accept.record(&intake, &f).await.is_err());
    host.reviewer.kitchen = replacement;
    let intake = h.controller.buzz_intake().with_review_authority(&host);
    assert!(accept.record(&intake, &f).await.is_err());
    assert!(intake
        .hosted(Some(&f.host()), Delivery::Original, f.id(0))
        .await
        .is_none());
    assert_eq!(count(&h.db).await, 0);
    close_writer(h.writer).await;
}

#[tokio::test]
async fn builder_can_decline_the_original_offer_after_the_reviewer_leaves() {
    let h = setup_harness(CoderBehavior::AddFeatureAndTest, true).await;
    let mut f = Fixture::new(Fault::None);
    let mut host = ReviewHost::new(&f);
    let intake = h.controller.buzz_intake().with_review_authority(&host);
    let mut offer = Click::offer(&f);
    offer.brief.reviewer = Some(host.reviewer.key.clone());
    offer.record(&intake, &f).await.unwrap();
    let signed = offer
        .brief
        .reviewed_task_instructions(host.reviewer.kitchen)
        .unwrap();
    Click::set_instructions(&mut f, 0, signed);

    host.reviewer.key = "d".repeat(64);
    let intake = h.controller.buzz_intake().with_review_authority(&host);
    assert!(offer.accept(f.id(0)).record(&intake, &f).await.is_err());
    let decline = offer.decision(BuildAction::Decline);
    let mut wrong = decline.clone();
    wrong.actor = f.scope.gateway.clone();
    assert!(wrong.record(&intake, &f).await.is_err());
    let mut changed = decline.clone();
    changed.brief.reviewer = Some(host.reviewer.key.clone());
    assert!(changed.record(&intake, &f).await.is_err());
    decline.record(&intake, &f).await.unwrap();
    decline.record(&intake, &f).await.unwrap();
    let mut next = Click::offer(&f);
    next.brief.revision = 2;
    next.record(&intake, &f).await.unwrap();
    assert_eq!(count(&h.db).await, 0);
    close_writer(h.writer).await;
}

#[tokio::test]
async fn approval_requires_exact_evidence_and_current_authorization_at_publication() {
    let h = setup_harness(CoderBehavior::AddFeatureAndTest, true).await;
    let mut f = Fixture::new(Fault::None);
    let host = Arc::new(ReviewHost::new(&f));
    let controller = h.controller.clone().with_review_authority(host.clone());
    let intake = controller.buzz_intake();
    let run = host.dispatch(&intake, &mut f).await;
    let head = "a".repeat(40);
    start_candidate(&h, &run, &head).await;
    let approval = candidate(&h, &run, &head, true).await;
    let action = approval.decision.action_id;
    assert_eq!(approval.decision.binding.reviewer, host.reviewer);
    assert_eq!(approval.decision.binding.handoff_id, f.id(0));
    assert_eq!(approval.decision.binding.repository, f.scope.repository);
    let unsupported = h.controller.buzz_intake();
    assert!(unsupported.record_review(&run, action).await.is_err());
    host.present(&approval);
    assert!(intake.record_review(&run, action).await.is_err());
    assert_eq!(finish_candidate(&h, &run).await, "ready");
    let publish = json!({"action":"publish","run_id":run,"head":head});
    assert!(controller.handle_rpc(publish.clone()).await.is_err());
    assert!(intake.require_review(&run, &head).await.is_err());
    assert!(intake.record_review(&run, Uuid::new_v4()).await.is_err());
    let substitutions: &[fn(&mut VerifiedReview)] = &[
        |r| r.actor = "d".repeat(64),
        |r| r.decision.valid_until = OffsetDateTime::UNIX_EPOCH,
        |r| r.decision.event_id = "f".repeat(63),
        |r| r.decision.binding.run_id = Uuid::new_v4().to_string(),
        |r| r.decision.binding.attempt += 1,
        |r| r.decision.binding.head = Some("b".repeat(40)),
        |r| r.decision.binding.handoff_id = "d".repeat(64),
        |r| r.decision.binding.scope_hash = "d".repeat(64),
        |r| r.decision.binding.brief_hash = "d".repeat(64),
        |r| {
            r.actor = "d".repeat(64);
            r.decision.binding.reviewer.key = r.actor.clone();
        },
        |r| r.decision.binding.reviewer.kitchen = Uuid::new_v4(),
        |r| r.decision.binding.repository = "example/other".into(),
    ];
    for (index, substitute) in substitutions.iter().enumerate() {
        let mut other = approval.clone();
        substitute(&mut other);
        host.present(&other);
        assert!(
            intake.record_review(&run, action).await.is_err(),
            "accepted substitution {index}"
        );
    }
    host.present(&approval);
    intake.record_review(&run, action).await.unwrap();
    intake.record_review(&run, action).await.unwrap();
    intake.require_review(&run, &head).await.unwrap();
    assert!(unsupported.require_review(&run, &head).await.is_err());
    assert!(intake.require_review(&run, &"b".repeat(40)).await.is_err());
    let mut swapped = approval.clone();
    swapped.decision.event_id = "f".repeat(64);
    host.present(&swapped);
    assert!(intake.require_review(&run, &head).await.is_err());
    *host.evidence.lock().unwrap() = None;
    assert!(intake.record_review(&run, action).await.is_err());
    assert!(intake.require_review(&run, &head).await.is_err());
    assert!(controller.handle_rpc(publish.clone()).await.is_err());
    host.present(&approval);
    assert!(h.controller.handle_rpc(publish.clone()).await.is_err());
    controller.handle_rpc(publish).await.unwrap();
    let queued = h.db.read_handle().run_by_id(&run).await.unwrap().unwrap();
    assert_eq!(queued.stage, "publish_queued");
    // Queuing does not retain permission for the worker.
    *host.evidence.lock().unwrap() = None;
    assert!(intake.require_review(&run, &head).await.is_err());
    close_writer(h.writer).await;
}

#[tokio::test]
async fn named_draft_recovers_only_after_the_reviewed_branch_is_restored() {
    // The relay reads process enrollment from the environment. Isolate it from
    // concurrent tests without changing the parent process's environment.
    if std::env::var_os("TEST_NAMED_DRAFT_CHILD").is_none() {
        let mut scope = serde_json::to_value(Fixture::new(Fault::None).scope).unwrap();
        scope.as_object_mut().unwrap().remove("root");
        let child = Command::new(std::env::current_exe().unwrap())
            .arg("named_draft_recovers_only_after_the_reviewed_branch_is_restored")
            .env("TEST_NAMED_DRAFT_CHILD", "1")
            .env("ORDER_UP_DISPATCH_SCOPE", scope.to_string())
            .env_remove("BUZZ_PASEO_OWNER")
            .output()
            .unwrap();
        assert!(
            child.status.success() && String::from_utf8_lossy(&child.stdout).contains("1 passed"),
            "{child:?}"
        );
        return;
    }
    for during_create in [false, true] {
        exercise_draft_race(during_create).await;
    }
}

async fn exercise_draft_race(during_create: bool) {
    let h = setup_harness_with_config(
        CoderBehavior::AddFeatureAndTest,
        MockVerifier::new(true),
        None,
        1,
        1,
        0,
        |config| {
            let file = config.projects_file.as_ref().unwrap();
            let projects = std::fs::read_to_string(file).unwrap();
            std::fs::write(file, format!("{projects}\npost_review_comment = true\n")).unwrap();
        },
    )
    .await;
    let mut f = Fixture::new(Fault::None);
    let host = Arc::new(ReviewHost::new(&f));
    let controller = h.controller.clone().with_review_authority(host.clone());
    let intake = controller.buzz_intake();
    let run = host.dispatch(&intake, &mut f).await;
    let mut ctx = controller.pipeline_context();
    ctx.runner = Arc::new(f);
    let work = ctx.run_work_dir(&run, 1);
    git_cmd(
        &h.state_dir,
        &[
            "clone",
            h.bare_repo.to_str().unwrap(),
            work.to_str().unwrap(),
        ],
    );
    git_cmd(
        &work,
        &["commit", "--allow-empty", "-m", "reviewed candidate"],
    );
    let head = git_stdout(&work, &["rev-parse", "HEAD"]);
    h.db.update_run_fields(order_up_db::UpdateRunFieldsRequest {
        run_id: run.clone(),
        stage: Some("reviewing".into()),
        head: Some(head.clone()),
        tree: Some(git_stdout(&work, &["rev-parse", "HEAD^{tree}"])),
        ..Default::default()
    })
    .await
    .unwrap();
    assert_eq!(finish_candidate(&h, &run).await, "ready");
    let approval = candidate(&h, &run, &head, true).await;
    host.present(&approval);
    intake
        .record_review(&run, approval.decision.action_id)
        .await
        .unwrap();
    let publish = json!({"action":"publish","run_id":run,"head":head});
    controller.handle_rpc(publish.clone()).await.unwrap();
    let queued = h.db.read_handle().run_by_id(&run).await.unwrap().unwrap();
    let branch = PipelineContext::run_branch_name(&queued);
    *h.github.draft_race.lock().unwrap() = Some(if during_create {
        DraftRace::DuringCreate
    } else {
        DraftRace::AfterStatus(branch.clone())
    });
    ctx.step_run(&queued, CancellationToken::new())
        .await
        .unwrap();
    let paused = h.db.read_handle().run_by_id(&run).await.unwrap().unwrap();
    assert_eq!(paused.stage, "publication_attention", "{}", paused.summary);
    assert!(paused.pr_url.is_none());
    assert_eq!(
        h.db.publication_claim(&run).await.unwrap().unwrap().head,
        head
    );
    assert_eq!(
        h.github.created_prs.lock().unwrap().len(),
        usize::from(during_create)
    );
    assert!(h.github.comments.lock().unwrap().is_empty());
    let reference = format!("refs/heads/{branch}");
    assert_ne!(git_stdout(&h.bare_repo, &["rev-parse", &reference]), head);

    // The first race needs a new owner request. In the second, reconcile the
    // existing draft without creating another one after its branch is fixed.
    git_cmd(&h.bare_repo, &["update-ref", &reference, &head, "main"]);
    *h.github.draft_race.lock().unwrap() = Some(DraftRace::Restored);
    if !during_create {
        controller.handle_rpc(publish).await.unwrap();
    }
    let retry = h.db.read_handle().run_by_id(&run).await.unwrap().unwrap();
    ctx.step_run(&retry, CancellationToken::new())
        .await
        .unwrap();
    let done = h.db.read_handle().run_by_id(&run).await.unwrap().unwrap();
    assert_eq!(done.stage, "pr_open", "{}", done.summary);
    assert_eq!(
        done.pr_url.as_deref(),
        Some("https://github.com/example/demo/pull/42")
    );
    assert_eq!(h.github.created_prs.lock().unwrap().len(), 1);
    assert!(h.db.publication_claim(&run).await.unwrap().is_none());
    close_writer(h.writer).await;
}

#[tokio::test]
async fn changes_requested_block_the_candidate_and_replay_cannot_approve_a_new_head() {
    let h = setup_harness(CoderBehavior::AddFeatureAndTest, true).await;
    let mut f = Fixture::new(Fault::None);
    let host = Arc::new(ReviewHost::new(&f));
    let controller = h.controller.clone().with_review_authority(host.clone());
    let intake = controller.buzz_intake();
    let run = host.dispatch(&intake, &mut f).await;
    let first = "a".repeat(40);
    start_candidate(&h, &run, &first).await;
    assert_eq!(finish_candidate(&h, &run).await, "ready");
    let changes = candidate(&h, &run, &first, false).await;
    let action = changes.decision.action_id;
    host.present(&changes);
    intake.record_review(&run, action).await.unwrap();
    intake.record_review(&run, action).await.unwrap();
    let rejected = h.db.read_handle().run_by_id(&run).await.unwrap().unwrap();
    assert_eq!(rejected.stage, "needs_you");
    assert!(rejected.summary.contains("requested changes"));
    assert!(intake.require_review(&run, &first).await.is_err());
    let competing = candidate(&h, &run, &first, true).await;
    host.present(&competing);
    assert!(intake
        .record_review(&run, competing.decision.action_id)
        .await
        .is_err());
    assert!(intake.require_review(&run, &first).await.is_err());

    let retry = json!({"action":"retry","run_id":run});
    controller.handle_rpc(retry.clone()).await.unwrap();
    let queued = h.db.read_handle().run_by_id(&run).await.unwrap().unwrap();
    assert_eq!(queued.stage, "queued");
    assert_eq!(queued.attempt, 2);
    assert!(queued.head.is_none());
    start_candidate(&h, &run, &first).await;
    assert_eq!(finish_candidate(&h, &run).await, "needs_you");
    let unchanged = candidate(&h, &run, &first, true).await;
    host.present(&unchanged);
    assert!(intake
        .record_review(&run, unchanged.decision.action_id)
        .await
        .is_err());
    assert!(intake.require_review(&run, &first).await.is_err());

    controller.handle_rpc(retry).await.unwrap();
    let next = "b".repeat(40);
    start_candidate(&h, &run, &next).await;
    assert_eq!(finish_candidate(&h, &run).await, "ready");
    let approval = candidate(&h, &run, &next, true).await;
    assert_eq!(approval.decision.binding.attempt, 3);
    let fresh = approval.decision.action_id;
    host.present(&changes);
    assert!(intake.record_review(&run, action).await.is_err());
    let mut replay = approval.clone();
    replay.decision.action_id = action;
    host.present(&replay);
    assert!(intake.record_review(&run, action).await.is_err());
    replay.decision.action_id = fresh;
    replay.decision.event_id = changes.decision.event_id;
    host.present(&replay);
    assert!(intake.record_review(&run, fresh).await.is_err());
    host.present(&approval);
    intake.record_review(&run, fresh).await.unwrap();
    intake.require_review(&run, &next).await.unwrap();
    controller
        .handle_rpc(json!({"action":"publish","run_id":run,"head":next}))
        .await
        .unwrap();
    assert_eq!(count(&h.db).await, 1);
    close_writer(h.writer).await;
}

#[tokio::test]
async fn paseo_pr_actions_on_approval_target_respect_named_review_draft_exclusion() {
    let h =
        auto_open_landing_harness("merge='approval'\napprovers=['person:operator']", false).await;
    let mut f = Fixture::new(Fault::None);
    let host = ReviewHost::new(&f);
    let intake = h.controller.buzz_intake().with_review_authority(&host);
    let mut offer = Click::offer(&f);
    offer.brief.reviewer = Some(host.reviewer.key.clone());
    offer.record(&intake, &f).await.unwrap();
    let signed = offer
        .brief
        .reviewed_task_instructions(host.reviewer.kitchen)
        .unwrap();
    Click::set_instructions(&mut f, 0, signed);
    offer.accept(f.id(0)).record(&intake, &f).await.unwrap();
    let run = intake
        .hosted(Some(&f.host()), Delivery::Original, f.id(0))
        .await
        .unwrap();
    let head = "a".repeat(40);
    let branch = "order-up/named-review";
    let pr_url = "https://github.com/example/demo/pull/42";
    start_candidate(&h, &run, &head).await;
    h.db.update_run_fields(order_up_db::UpdateRunFieldsRequest {
        run_id: run.clone(),
        pr_url: Some(pr_url.into()),
        published_head: Some(head.clone()),
        published_branch: Some(branch.into()),
        ..Default::default()
    })
    .await
    .unwrap();
    h.db.record_run_event(RecordRunEventRequest {
        run_id: run.clone(),
        stage: "pr_open".into(),
        summary: "Draft PR open for named review.".into(),
        stamp: None,
        notice: None,
        emit_outbox: false,
    })
    .await
    .unwrap();
    let mut draft = register_open_pr(&h.github, 42, branch, &head);
    draft.is_draft = true;
    h.github.landing_prs.lock().unwrap().insert(42, draft);

    let pub_err = h
        .controller
        .handle_rpc(json!({"action":"publish_pr","run_id":run,"head":head}))
        .await
        .unwrap_err();
    assert!(
        pub_err.to_string().contains("named review"),
        "named review must block publish_pr on approval target, got: {pub_err}"
    );
    let merge_err = h
        .controller
        .handle_rpc(json!({"action":"merge_pr","run_id":run,"head":head}))
        .await
        .unwrap_err();
    assert!(
        merge_err.to_string().contains("named review")
            && !merge_err.to_string().contains("Approve head"),
        "named review must block merge_pr on approval target, got: {merge_err}"
    );
    assert!(h.github.ready_prs.lock().unwrap().is_empty());
    assert!(h.db.active_land_queue().await.unwrap().is_empty());
    close_writer(h.writer).await;
}
