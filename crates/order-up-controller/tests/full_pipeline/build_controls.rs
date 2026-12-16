//! Synthetic host and CLI evidence, real controller, grants path and SQLite.
//! No relay, signed messages, Fleet, agents, or external review service.
use super::*;
use planning::{BuildAction, BuildBrief, PlanningControls, VerifiedControl};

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
        let mut body: Value =
            serde_json::from_str(f.rows[index]["content"].as_str().unwrap()).unwrap();
        body["instructions"] = json!(self.brief.task_instructions().unwrap());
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
