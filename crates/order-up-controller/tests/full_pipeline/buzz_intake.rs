use super::*;
use order_up_controller::controller::buzz_intake::{
    Access, BuzzIntake, IntentAuthority, VerifiedTask,
};
use order_up_db::OrderUpReadStore;

// Synthetic already-verified event store. Viewer/session identity never enters the key.
#[derive(Clone)]
struct Authority {
    task: VerifiedTask,
    can_admit: bool,
    can_read: bool,
    lose_reply: bool,
}

#[async_trait]
impl IntentAuthority for Authority {
    async fn resolve(&self, _id: &str, access: Access) -> anyhow::Result<VerifiedTask> {
        anyhow::ensure!(access == Access::Lookup || self.can_admit, "denied");
        Ok(self.task.clone())
    }

    async fn authorize_run(&self, _id: &str, _run: &str) -> anyhow::Result<()> {
        anyhow::ensure!(self.can_read, "denied");
        anyhow::ensure!(!self.lose_reply, "synthetic reply lost after commit");
        Ok(())
    }
}

fn authority() -> Authority {
    Authority {
        task: VerifiedTask {
            delivery: None,
            valid_until: None,
            handoff_id: "a".repeat(64),
            channel: Uuid::new_v4(),
            root: "b".repeat(64),
            author: "c".repeat(64),
            owner: "operator".into(),
            repository: "example/demo".into(),
            target_id: "demo".into(),
            title: "Synthetic task".into(),
            instructions: "Test one synthetic admission without dispatch.".into(),
        },
        can_admit: true,
        can_read: true,
        lose_reply: false,
    }
}

async fn count(db: &OrderUpWriteDb) -> usize {
    let mut conn = db.readers().acquire().await.unwrap();
    OrderUpReadStore.all_runs(&mut conn).await.unwrap().len()
}

type Event = (i64, String, i64, String);
async fn events(db: &OrderUpWriteDb, ids: &[String]) -> Vec<Event> {
    let mut conn = db.readers().acquire().await.unwrap();
    OrderUpReadStore
        .delivery_events_for_runs(&mut conn, ids)
        .await
        .unwrap()
        .into_iter()
        .map(|r| (r.id, r.run_id, r.attempt, r.stage))
        .collect()
}

#[tokio::test]
async fn admission_rollback_lost_reply_and_restart() {
    let h = setup_harness(CoderBehavior::AddFeatureAndTest, true).await;
    let auth = authority();
    let id = &auth.task.handoff_id;
    let intake = h.controller.buzz_intake();
    assert_eq!(intake.lookup(&auth, id).await.unwrap(), None);
    let uncertain = "9".repeat(64);
    let scope = || order_up_db::buzz_builds::BuildScope {
        claim_reviewer: None,
        channel: auth.task.channel,
        root: auth.task.root.clone(),
        scope_hash: "d".repeat(64),
    };
    assert!(h
        .db
        .begin_buzz_claim(scope(), uncertain.clone())
        .await
        .unwrap());
    assert!(!h
        .db
        .begin_buzz_claim(scope(), uncertain.clone())
        .await
        .unwrap());
    h.db.mutations().fail_commit_after(0).await;
    assert!(intake.admit(&auth, id).await.is_err());
    assert_eq!(count(&h.db).await, 0);
    assert_eq!(intake.lookup(&auth, id).await.unwrap(), None);
    let lost = Authority {
        lose_reply: true,
        ..auth.clone()
    };
    assert!(intake
        .admit(&lost, id)
        .await
        .unwrap_err()
        .to_string()
        .contains("reply lost"));
    assert_eq!(count(&h.db).await, 1);
    let viewer = Authority {
        can_admit: false,
        ..auth.clone()
    };
    let run = intake.lookup(&viewer, id).await.unwrap().unwrap();
    assert!(intake.admit(&viewer, id).await.is_err());
    let denied = Authority {
        can_read: false,
        ..viewer.clone()
    };
    assert!(intake.lookup(&denied, id).await.is_err());
    let path = h.db_path;
    let config = h.controller.config().clone();
    close_writer(h.writer).await;
    drop(h.controller);
    drop(h.db);

    let (db, writer) = OrderUpWriteDb::open(&path, 16, None).await.unwrap();
    assert!(!db.begin_buzz_claim(scope(), uncertain).await.unwrap());
    let fresh = BuzzIntake::new(&config, &db);
    assert_eq!(fresh.lookup(&viewer, id).await.unwrap(), Some(run.clone()));
    assert_eq!(fresh.admit(&auth, id).await.unwrap(), run);
    assert_eq!(count(&db).await, 1);
    assert_eq!(
        events(&db, std::slice::from_ref(&run)).await,
        vec![(1, run, 1, "queued".into())]
    );
    close_writer(writer).await;
}

#[tokio::test]
async fn concurrent_delivery_conflicts_and_retry() {
    let h = setup_harness(CoderBehavior::AddFeatureAndTest, true).await;
    let auth = authority();
    let id = &auth.task.handoff_id;
    let intake = h.controller.buzz_intake();
    assert!(intake.admit(&auth, &id.to_uppercase()).await.is_err());
    assert!(intake.admit(&auth, &auth.task.root).await.is_err());
    assert!(h
        .controller
        .handle_rpc(json!({"action":"enqueue_run","handoffId":id,
        "title":auth.task.title,"instructions":auth.task.instructions,"target_id":"demo"}))
        .await
        .is_err());
    let (held, release) = h.db.mutations().hold();
    held.await.unwrap();
    let mut jobs = tokio::task::JoinSet::new();
    let barrier = Arc::new(tokio::sync::Barrier::new(9));
    for _ in 0..8 {
        let c = h.controller.clone();
        let a = auth.clone();
        let b = barrier.clone();
        jobs.spawn(async move {
            b.wait().await;
            c.buzz_intake().admit(&a, &a.task.handoff_id).await.unwrap()
        });
    }
    barrier.wait().await;
    assert!(intake.lookup(&auth, id).await.unwrap().is_none());
    release.send(()).unwrap();
    let mut ids = BTreeSet::new();
    while let Some(job) = jobs.join_next().await {
        ids.insert(job.unwrap());
    }
    assert_eq!(ids.len(), 1);
    assert_eq!(count(&h.db).await, 1);
    let run = ids.pop_first().unwrap();
    for field in 0..6 {
        let mut other = auth.clone();
        match field {
            0 => other.task.channel = Uuid::new_v4(),
            1 => other.task.root = "f".repeat(64),
            2 => other.task.author = "d".repeat(64),
            3 => other.task.instructions.push('!'),
            4 => other.task.owner = "other".into(),
            _ => other.task.repository = "different/repo".into(),
        }
        assert!(intake.admit(&other, id).await.is_err());
        assert!(intake.lookup(&other, id).await.is_err());
    }
    let mut second = auth.clone();
    second.task.handoff_id = "e".repeat(64);
    let other = intake
        .admit(&second, &second.task.handoff_id)
        .await
        .unwrap();
    assert_ne!(other, run);
    assert_eq!(count(&h.db).await, 2);
    h.db.record_run_event(RecordRunEventRequest {
        run_id: run.clone(),
        stage: "failed".into(),
        summary: "synthetic".into(),
        stamp: None,
        notice: None,
        emit_outbox: false,
    })
    .await
    .unwrap();
    assert_eq!(intake.admit(&auth, id).await.unwrap(), run);
    let retry = json!({"action":"retry","run_id":run});
    h.controller.handle_rpc(retry.clone()).await.unwrap();
    assert!(h.controller.handle_rpc(retry).await.is_err());
    assert_eq!(intake.lookup(&auth, id).await.unwrap(), Some(run.clone()));
    assert_eq!(intake.admit(&auth, id).await.unwrap(), run);
    let expected = vec![
        (1, run.clone(), 1, "queued".into()),
        (3, run.clone(), 1, "failed".into()),
        (4, run.clone(), 2, "queued".into()),
    ];
    let rows = events(&h.db, &[run]).await;
    assert_eq!(rows, expected);
    assert_eq!(count(&h.db).await, 2);
    close_writer(h.writer).await;
}

#[path = "hosted.rs"]
mod hosted;
