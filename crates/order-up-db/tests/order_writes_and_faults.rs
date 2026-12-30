use std::time::Duration;

use order_up_core::actor::Actor;
use order_up_core::amendments::RecordEntry;
use order_up_core::kinds::{KindDefinition, StationDef};
use order_up_core::OrderUpError;
use order_up_db::{
    AmendRouteRequest, AmendmentAction, BeginSplitRequest, CreateOrderRequest, DecideOfferRequest,
    DurableSplitCommand, FinishSplitRequest, KeepKindVersionRequest, OfferDecision, OrderLookup,
    OrderUpWriteDb, OrderWriteError, RecordSplitIssueRequest, RecordStationRequest,
    ORDER_SPLITS_QUEUE,
};
use serde_json::json;
use sole_writer::durable::{journal_path, State as DurableState, SubmitError};
use sole_writer::{WriteError, Writer};
use tempfile::TempDir;
use time::macros::datetime;
use tokio_util::sync::CancellationToken;

async fn close_writer(writer: Writer) {
    let shutdown = CancellationToken::new();
    shutdown.cancel();
    writer.run(shutdown).await.unwrap();
}

fn sample_refit_v1() -> KindDefinition {
    KindDefinition {
        kind: "refit".to_owned(),
        version: 1,
        name: "Refit".to_owned(),
        description: "Standard code refit.".to_owned(),
        suggest_for: vec![],
        inputs: vec!["issue".to_owned()],
        stations: vec![
            StationDef {
                id: "intake".to_owned(),
                name: "Intake brief".to_owned(),
                kind: "record".to_owned(),
                needs: vec!["issue".to_owned()],
                expects: vec![],
                produces: vec!["brief".to_owned()],
                decider: "agent".to_owned(),
                task: None,
                segment: None,
                segment_version: None,
                fanout: None,
            },
            StationDef {
                id: "approve".to_owned(),
                name: "Owner sign-off".to_owned(),
                kind: "decision".to_owned(),
                needs: vec!["brief".to_owned()],
                expects: vec![],
                produces: vec!["approval".to_owned()],
                decider: "owner".to_owned(),
                task: None,
                segment: None,
                segment_version: None,
                fanout: None,
            },
            StationDef {
                id: "ship".to_owned(),
                name: "Final review".to_owned(),
                kind: "record".to_owned(),
                needs: vec!["approval".to_owned()],
                expects: vec![],
                produces: vec!["shipped".to_owned()],
                decider: "person:alice".to_owned(),
                task: None,
                segment: None,
                segment_version: None,
                fanout: None,
            },
        ],
    }
}

fn sample_refit_v2() -> KindDefinition {
    let mut def = sample_refit_v1();
    def.version = 2;
    def.stations.push(StationDef {
        id: "postcheck".to_owned(),
        name: "Post-ship check".to_owned(),
        kind: "record".to_owned(),
        needs: vec!["shipped".to_owned()],
        expects: vec![],
        produces: vec!["verified".to_owned()],
        decider: "owner".to_owned(),
        task: None,
        segment: None,
        segment_version: None,
        fanout: None,
    });
    def
}

fn sample_repair_v1() -> KindDefinition {
    KindDefinition {
        kind: "repair".to_owned(),
        version: 1,
        name: "Repair".to_owned(),
        description: "Incident repair.".to_owned(),
        suggest_for: vec!["incident".to_owned()],
        inputs: vec!["issue".to_owned()],
        stations: vec![StationDef {
            id: "repro".to_owned(),
            name: "Reproduce".to_owned(),
            kind: "record".to_owned(),
            needs: vec!["issue".to_owned()],
            expects: vec![],
            produces: vec!["repro".to_owned()],
            decider: "agent".to_owned(),
            task: None,
            segment: None,
            segment_version: None,
            fanout: None,
        }],
    }
}

fn sample_upkeep_v1() -> KindDefinition {
    KindDefinition {
        kind: "upkeep".to_owned(),
        version: 1,
        name: "Upkeep".to_owned(),
        description: "Maintenance.".to_owned(),
        suggest_for: vec![],
        inputs: vec!["issue".to_owned()],
        stations: vec![StationDef {
            id: "check".to_owned(),
            name: "Check".to_owned(),
            kind: "record".to_owned(),
            needs: vec!["issue".to_owned()],
            expects: vec![],
            produces: vec!["done".to_owned()],
            decider: "owner".to_owned(),
            task: None,
            segment: None,
            segment_version: None,
            fanout: None,
        }],
    }
}

#[tokio::test]
async fn order_desk_writes_actor_permissions_route_moved_offers_and_backfill() {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("runs.sqlite3");
    let (db, writer) = OrderUpWriteDb::open(&db_path, 16, None).await.unwrap();

    // Pin writer clock for deterministic timestamps.
    db.mutations()
        .clock()
        .pin(Some(datetime!(2030-01-07 09:00:00 UTC)));

    // Record kinds.
    assert!(db
        .keep_kind_version(KeepKindVersionRequest {
            definition: sample_refit_v1(),
            sha256: "sha-refit-1".to_owned(),
        })
        .await
        .unwrap());
    assert!(db
        .keep_kind_version(KeepKindVersionRequest {
            definition: sample_refit_v2(),
            sha256: "sha-refit-2".to_owned(),
        })
        .await
        .unwrap());
    assert!(db
        .keep_kind_version(KeepKindVersionRequest {
            definition: sample_repair_v1(),
            sha256: "sha-repair-1".to_owned(),
        })
        .await
        .unwrap());
    assert!(db
        .keep_kind_version(KeepKindVersionRequest {
            definition: sample_upkeep_v1(),
            sha256: "sha-upkeep-1".to_owned(),
        })
        .await
        .unwrap());

    // Create order.
    let created = db
        .create_order(CreateOrderRequest {
            kind: "refit".to_owned(),
            version: 1,
            issue_id: 90,
            identifier: "LAB-90".to_owned(),
            target_id: "order-up".to_owned(),
            title: "Port Order Desk writes".to_owned(),
            split_from: None,
            order_id: None,
        })
        .await
        .unwrap();
    assert_eq!(created.route_rev, 1);

    let detail = db
        .read_handle()
        .order_detail(OrderLookup::OrderId(created.order_id.clone()), &[])
        .await
        .unwrap();
    assert_eq!(detail.order.created, "2030-01-07T09:00:00+00:00");

    // Actor permission check: person:bob cannot record an `agent`-decided station as `produced`.
    let forbidden = db
        .record_station(RecordStationRequest {
            order_id: created.order_id.clone(),
            station_key: "intake".to_owned(),
            entry: RecordEntry::Produced,
            actor: Actor::Person("bob".to_owned()),
            reason: "trying without permission".to_owned(),
            payload: json!({}),
            expected_rev: Some(1),
            live_environments: vec![],
        })
        .await
        .unwrap_err();
    assert!(matches!(
        forbidden,
        OrderWriteError::Domain(OrderUpError::Forbidden(_))
    ));

    // Notes ARE allowed by any valid actor even when not the decider.
    let noted = db
        .record_station(RecordStationRequest {
            order_id: created.order_id.clone(),
            station_key: "intake".to_owned(),
            entry: RecordEntry::Note,
            actor: Actor::Person("bob".to_owned()),
            reason: "helpful observation".to_owned(),
            payload: json!({"note": "looks good"}),
            expected_rev: Some(1),
            live_environments: vec![],
        })
        .await
        .unwrap();
    assert!(noted.message.contains("Note recorded"));

    // agent:codex IS permitted for decider="agent".
    let recorded = db
        .record_station(RecordStationRequest {
            order_id: created.order_id.clone(),
            station_key: "intake".to_owned(),
            entry: RecordEntry::Produced,
            actor: Actor::Agent(Some("codex".to_owned())),
            reason: "brief prepared".to_owned(),
            payload: json!({"brief": "ready"}),
            expected_rev: Some(1),
            live_environments: vec![],
        })
        .await
        .unwrap();
    assert!(recorded.message.contains("Evidence recorded"));

    // Decision station requires options + choice in options, and refuses agent actor.
    let agent_on_owner = db
        .record_station(RecordStationRequest {
            order_id: created.order_id.clone(),
            station_key: "approve".to_owned(),
            entry: RecordEntry::Produced,
            actor: Actor::Agent(Some("codex".to_owned())),
            reason: "trying to self-approve".to_owned(),
            payload: json!({"options": ["ship", "hold"], "choice": "ship"}),
            expected_rev: Some(1),
            live_environments: vec![],
        })
        .await
        .unwrap_err();
    assert!(matches!(
        agent_on_owner,
        OrderWriteError::Domain(OrderUpError::Forbidden(_))
    ));

    let bad_decision = db
        .record_station(RecordStationRequest {
            order_id: created.order_id.clone(),
            station_key: "approve".to_owned(),
            entry: RecordEntry::Produced,
            actor: Actor::Owner,
            reason: "missing choice".to_owned(),
            payload: json!({"options": ["ship", "hold"], "choice": "unknown"}),
            expected_rev: Some(1),
            live_environments: vec![],
        })
        .await
        .unwrap_err();
    assert!(matches!(
        bad_decision,
        OrderWriteError::Domain(OrderUpError::InvalidInput(_))
    ));

    // Skip check_flow guard: cannot skip `approve` while `ship` still needs `approval`.
    let broken_flow = db
        .amend_route(AmendRouteRequest {
            order_id: created.order_id.clone(),
            actor: Actor::Owner,
            reason: "try to skip needed input".to_owned(),
            expected_rev: 1,
            action: AmendmentAction::Skip {
                stations: vec!["approve".to_owned()],
            },
            live_environments: vec![],
        })
        .await
        .unwrap_err();
    assert!(matches!(
        broken_flow,
        OrderWriteError::Domain(OrderUpError::InvalidInput(ref m)) if m.contains("approval")
    ));

    // Add a new station after `approve`, bumping route_rev 1 -> 2.
    let added = db
        .amend_route(AmendRouteRequest {
            order_id: created.order_id.clone(),
            actor: Actor::Owner,
            reason: "add extra sign-off".to_owned(),
            expected_rev: 1,
            action: AmendmentAction::Add {
                after: "approve".to_owned(),
                station: Box::new(StationDef {
                    id: "qa".to_owned(),
                    name: "QA note".to_owned(),
                    kind: "record".to_owned(),
                    needs: vec!["approval".to_owned()],
                    expects: vec![],
                    produces: vec!["qa".to_owned()],
                    decider: "owner".to_owned(),
                    task: None,
                    segment: None,
                    segment_version: None,
                    fanout: None,
                }),
            },
            live_environments: vec![],
        })
        .await
        .unwrap();
    assert_eq!(added.from_rev, 1);
    assert_eq!(added.to_rev, Some(2));

    // Optimistic concurrency: reusing stale expected_rev=1 returns RouteMoved.
    let moved = db
        .amend_route(AmendRouteRequest {
            order_id: created.order_id.clone(),
            actor: Actor::Owner,
            reason: "stale revision".to_owned(),
            expected_rev: 1,
            action: AmendmentAction::Skip {
                stations: vec!["qa".to_owned()],
            },
            live_environments: vec![],
        })
        .await
        .unwrap_err();
    assert!(matches!(
        moved,
        OrderWriteError::Domain(OrderUpError::RouteMoved(_))
    ));

    // Offer refit v2 and accept it via DecideOffer (rev 2 -> 3).
    assert!(db.create_offer(created.order_id.clone(), 2).await.unwrap());
    let accepted = db
        .decide_offer(DecideOfferRequest {
            order_id: created.order_id.clone(),
            version: 2,
            decision: OfferDecision::Accept,
            actor: Actor::Owner,
            reason: "adopt v2 postcheck".to_owned(),
            expected_rev: 2,
            live_environments: vec![],
        })
        .await
        .unwrap();
    assert_eq!(accepted.to_rev, Some(3));
    assert_eq!(accepted.order.order.kind_version, 2);

    // Owner records `approve`, skips `qa`, `ship`, and `postcheck` -> order auto-completes!
    db.record_station(RecordStationRequest {
        order_id: created.order_id.clone(),
        station_key: "approve".to_owned(),
        entry: RecordEntry::Produced,
        actor: Actor::Owner,
        reason: "approved".to_owned(),
        payload: json!({"options": ["ship", "hold"], "choice": "ship"}),
        expected_rev: Some(3),
        live_environments: vec![],
    })
    .await
    .unwrap();

    let finished = db
        .amend_route(AmendRouteRequest {
            order_id: created.order_id.clone(),
            actor: Actor::Owner,
            reason: "skip remaining stations".to_owned(),
            expected_rev: 3,
            action: AmendmentAction::Skip {
                stations: vec!["qa".to_owned(), "ship".to_owned(), "postcheck".to_owned()],
            },
            live_environments: vec![],
        })
        .await
        .unwrap();
    assert_eq!(
        finished.order.order.state,
        order_up_core::model::OrderState::Done
    );

    // Backfill runs test: seed two unlinked runs (1 normal + 1 feedback child + 1 maintenance).
    db.mutations()
        .execute(
            vec![
                "INSERT INTO runs (id, issue_id, identifier, title, instructions, fingerprint, stage, attempt, created, updated, target_id)
                 VALUES ('legacy-1', 501, 'LAB-501', 'Legacy feature', 'do', 'fp1', 'merged', 1, '2026-12-01T00:00:00+00:00', '2026-12-01T01:00:00+00:00', 'order-up')",
                "INSERT INTO runs (id, issue_id, identifier, title, instructions, fingerprint, stage, attempt, created, updated, target_id, feedback_parent)
                 VALUES ('legacy-1-fb', 501, 'LAB-501', 'Followup', 'fix', 'fp2', 'merged', 1, '2026-12-01T02:00:00+00:00', '2026-12-01T03:00:00+00:00', 'order-up', 'legacy-1')",
                "INSERT INTO runs (id, issue_id, identifier, title, instructions, fingerprint, stage, attempt, created, updated, target_id, task_spec)
                 VALUES ('legacy-maint', 502, 'LAB-502', 'Bump deps', 'bump', 'fp3', 'merged', 1, '2026-12-02T00:00:00+00:00', '2026-12-02T01:00:00+00:00', 'order-up', '{\"inputs\":{\"kind\":\"dependency-update\"}}')",
            ],
            None,
        )
        .await
        .unwrap();

    let bf = db.backfill_runs(false).await.unwrap();
    assert!(bf.ran);
    assert_eq!(bf.orders_created, 2);
    assert_eq!(bf.runs_linked, 3);

    // Second backfill without force is a no-op.
    let bf2 = db.backfill_runs(false).await.unwrap();
    assert!(!bf2.ran);

    close_writer(writer).await;
}

#[tokio::test]
async fn fault_injection_full_queue_and_commit_failure_rollback() {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("faults.sqlite3");
    let (db, writer) = OrderUpWriteDb::open(&db_path, 4, None).await.unwrap();

    db.keep_kind_version(KeepKindVersionRequest {
        definition: sample_refit_v1(),
        sha256: "sha-refit-1".to_owned(),
    })
    .await
    .unwrap();
    db.keep_kind_version(KeepKindVersionRequest {
        definition: sample_repair_v1(),
        sha256: "sha-repair-1".to_owned(),
    })
    .await
    .unwrap();
    let created = db
        .create_order(CreateOrderRequest {
            kind: "refit".to_owned(),
            version: 1,
            issue_id: 91,
            identifier: "LAB-91".to_owned(),
            target_id: "order-up".to_owned(),
            title: "Fault injection test".to_owned(),
            split_from: None,
            order_id: None,
        })
        .await
        .unwrap();

    // 1. Full queue backpressure -> Unavailable / Full (HTTP 429).
    let full = db.mutations().fill_queue().await;
    let err = db
        .record_station(RecordStationRequest {
            order_id: created.order_id.clone(),
            station_key: "intake".to_owned(),
            entry: RecordEntry::Note,
            actor: Actor::Owner,
            reason: "should reject cleanly".to_owned(),
            payload: json!({}),
            expected_rev: Some(1),
            live_environments: vec![],
        })
        .await
        .unwrap_err();
    assert!(matches!(
        err,
        OrderWriteError::Write(WriteError::Unavailable)
    ));
    assert!(err.is_unavailable());

    let durable_err = db
        .submit_durable_split(DurableSplitCommand::BeginSplit(BeginSplitRequest {
            order_id: created.order_id.clone(),
            expected_rev: 1,
            kind: "repair".to_owned(),
            title: "Split while full".to_owned(),
            description: None,
            project_id: 1,
            parent_identifier: "LAB-91".to_owned(),
            reason: "backpressure check".to_owned(),
            actor: Actor::Owner,
        }))
        .await
        .unwrap_err();
    assert!(matches!(
        durable_err,
        OrderWriteError::Durable(SubmitError::Full)
    ));
    assert!(durable_err.is_unavailable());
    drop(full);

    // 2. Commit failure rollback: arm fail_commit_after(0) and verify ZERO state change.
    db.mutations().fail_commit_after(0).await;
    let commit_err = db
        .amend_route(AmendRouteRequest {
            order_id: created.order_id.clone(),
            actor: Actor::Owner,
            reason: "commit fails".to_owned(),
            expected_rev: 1,
            action: AmendmentAction::Add {
                after: "intake".to_owned(),
                station: Box::new(StationDef {
                    id: "extra".to_owned(),
                    name: "Extra".to_owned(),
                    kind: "record".to_owned(),
                    needs: vec![],
                    expects: vec![],
                    produces: vec![],
                    decider: "owner".to_owned(),
                    task: None,
                    segment: None,
                    segment_version: None,
                    fanout: None,
                }),
            },
            live_environments: vec![],
        })
        .await
        .unwrap_err();
    assert!(
        matches!(commit_err, OrderWriteError::Write(_)),
        "expected write error from commit failure, got: {commit_err:?}"
    );

    // Route must still be at rev 1 with zero amendments!
    let after = db
        .read_handle()
        .order_detail(OrderLookup::OrderId(created.order_id.clone()), &[])
        .await
        .unwrap();
    assert_eq!(after.order.route_rev, 1);
    assert!(after.amendments.is_empty());

    close_writer(writer).await;
}

#[tokio::test]
async fn durable_splits_crash_recovery_replay_and_deduplication() {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("splits.sqlite3");

    let order_id;
    let begin_req;
    let begin_op_id;
    {
        let (db, writer) = OrderUpWriteDb::open(&db_path, 16, None).await.unwrap();
        db.keep_kind_version(KeepKindVersionRequest {
            definition: sample_refit_v1(),
            sha256: "sha-refit-1".to_owned(),
        })
        .await
        .unwrap();
        db.keep_kind_version(KeepKindVersionRequest {
            definition: sample_repair_v1(),
            sha256: "sha-repair-1".to_owned(),
        })
        .await
        .unwrap();

        order_id = db
            .create_order(CreateOrderRequest {
                kind: "refit".to_owned(),
                version: 1,
                issue_id: 92,
                identifier: "LAB-92".to_owned(),
                target_id: "order-up".to_owned(),
                title: "Durable split crash test".to_owned(),
                split_from: None,
                order_id: None,
            })
            .await
            .unwrap()
            .order_id;

        begin_req = BeginSplitRequest {
            order_id: order_id.clone(),
            expected_rev: 1,
            kind: "repair".to_owned(),
            title: "Follow-up repair".to_owned(),
            description: Some("Reproduce the flake separately.".to_owned()),
            project_id: 7,
            parent_identifier: "LAB-92".to_owned(),
            reason: "keep refit focused".to_owned(),
            actor: Actor::Owner,
        };
        let cmd = DurableSplitCommand::BeginSplit(begin_req.clone());
        begin_op_id = cmd.operation_id();

        // Hold the writer so the command is journaled to order-splits.wal but NOT yet applied.
        let (reached, _release) = db.mutations().hold();
        reached.await.unwrap();

        let receipt = db.submit_durable_split(cmd).await.unwrap();
        assert_eq!(receipt.operation_id, begin_op_id);
        assert_eq!(receipt.state, DurableState::Queued);

        // Journal file must hold the persisted command while order_splits is still empty!
        let wal = journal_path(&db_path, ORDER_SPLITS_QUEUE).unwrap();
        assert!(std::fs::metadata(&wal).unwrap().len() > 0);
        let before_crash = db
            .read_handle()
            .order_detail(OrderLookup::OrderId(order_id.clone()), &[])
            .await
            .unwrap();
        assert!(before_crash.splits.is_empty());

        // Simulate abrupt process crash before the writer applies the queued split!
        writer.abort_for_test().await;
    }

    // Re-open the database: sole-writer MUST replay order-splits.wal automatically on startup!
    let (db, writer) = OrderUpWriteDb::open(&db_path, 16, None).await.unwrap();

    // Poll until startup replay finishes committing the receipt.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        if let Some(status) = db.durable_split_status(begin_op_id).await.unwrap() {
            if status.state == DurableState::Succeeded {
                break;
            }
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "durable BeginSplit did not replay after restart"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    let after_replay = db
        .read_handle()
        .order_detail(OrderLookup::OrderId(order_id.clone()), &[])
        .await
        .unwrap();
    assert_eq!(after_replay.splits.len(), 1);
    assert_eq!(after_replay.splits[0].status, "creating");
    assert!(after_replay.held.is_some());

    // Re-submitting the identical BeginSplit deduplicates cleanly via write_operation_receipts.
    let dedup = db.begin_split(begin_req.clone()).await.unwrap();
    assert_eq!(dedup.operation_id, begin_op_id);
    assert_eq!(dedup.state, DurableState::Succeeded);

    // Re-submitting the same (order_id, expected_rev) with DIFFERENT payload returns Conflict!
    let mut conflicting = begin_req.clone();
    conflicting.title = "Different title on same rev".to_owned();
    let conflict = db
        .submit_durable_split(DurableSplitCommand::BeginSplit(conflicting))
        .await
        .unwrap_err();
    assert!(matches!(
        conflict,
        OrderWriteError::Durable(SubmitError::Conflict)
    ));

    // Record tracker issue and finish split durably; replaying FinishSplit never creates a second child order!
    db.record_split_issue(RecordSplitIssueRequest {
        order_id: order_id.clone(),
        expected_rev: 1,
        issue_id: 999,
        identifier: "LAB-999".to_owned(),
        linked: true,
    })
    .await
    .unwrap();

    let finish_req = FinishSplitRequest {
        order_id: order_id.clone(),
        expected_rev: 1,
        issue_id: 999,
        identifier: "LAB-999".to_owned(),
        actor: Actor::Owner,
        reason: "linked tracker issue".to_owned(),
        live_environments: vec![],
    };
    let fin1 = db.finish_split(finish_req.clone()).await.unwrap();
    assert_eq!(fin1.state, DurableState::Succeeded);
    let fin2 = db.finish_split(finish_req).await.unwrap();
    assert_eq!(fin2.operation_id, fin1.operation_id);
    assert_eq!(fin2.state, DurableState::Succeeded);

    let parent = db
        .read_handle()
        .order_detail(OrderLookup::OrderId(order_id.clone()), &[])
        .await
        .unwrap();
    assert_eq!(parent.order.route_rev, 2);
    assert_eq!(parent.splits.len(), 1);
    assert_eq!(parent.splits[0].status, "done");
    let child_id = parent.splits[0].child.clone().unwrap();

    // Exactly 2 orders total (parent + 1 child, zero duplicates).
    let all_orders = db.read_handle().list_orders(None).await.unwrap();
    assert_eq!(all_orders.len(), 2);
    let child = db
        .read_handle()
        .order_detail(OrderLookup::OrderId(child_id), &[])
        .await
        .unwrap();
    assert_eq!(child.order.split_from.as_deref(), Some(order_id.as_str()));
    assert_eq!(child.order.kind, "repair");

    close_writer(writer).await;
}

#[derive(Default)]
struct CountingObserver {
    active: std::sync::atomic::AtomicI64,
    admitted: std::sync::atomic::AtomicU64,
    committed: std::sync::atomic::AtomicU64,
    rolled_back: std::sync::atomic::AtomicU64,
    failed: std::sync::atomic::AtomicU64,
    rejected: std::sync::atomic::AtomicU64,
    reply_lost: std::sync::atomic::AtomicU64,
    durations: std::sync::atomic::AtomicU64,
}

impl sole_writer::WriterObserver for CountingObserver {
    fn on_admitted(&self) {
        self.active
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        self.admitted
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }

    fn on_active_done(&self) {
        self.active
            .fetch_sub(1, std::sync::atomic::Ordering::Relaxed);
    }

    fn on_outcome(&self, outcome: sole_writer::WriteOutcome) {
        let counter = match outcome {
            sole_writer::WriteOutcome::Committed => &self.committed,
            sole_writer::WriteOutcome::RolledBack => &self.rolled_back,
            sole_writer::WriteOutcome::Failed => &self.failed,
            sole_writer::WriteOutcome::Rejected => &self.rejected,
            sole_writer::WriteOutcome::ReplyLost => &self.reply_lost,
        };
        counter.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }

    fn on_duration(&self, _elapsed: Duration) {
        self.durations
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }
}

#[tokio::test]
async fn writer_observer_wal_checkpoint_readiness_and_cancelled_snapshot_safety() {
    use std::sync::atomic::Ordering;
    use std::sync::Arc;

    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("observer.sqlite3");
    let obs = Arc::new(CountingObserver::default());
    let (db, writer) = OrderUpWriteDb::open(&db_path, 4, Some(obs.clone()))
        .await
        .unwrap();

    // 1. Committed write increments admitted, committed, durations, and returns active to 0.
    db.keep_kind_version(KeepKindVersionRequest {
        definition: sample_refit_v1(),
        sha256: "sha-obs-1".to_owned(),
    })
    .await
    .unwrap();
    assert_eq!(obs.active.load(Ordering::Relaxed), 0);
    assert_eq!(obs.committed.load(Ordering::Relaxed), 1);
    assert_eq!(obs.durations.load(Ordering::Relaxed), 1);

    // 2. Domain error rolls back cleanly and increments rolled_back.
    let err = db
        .create_order(CreateOrderRequest {
            kind: "missing-kind".to_owned(),
            version: 1,
            issue_id: 1,
            identifier: "OBS-1".to_owned(),
            target_id: "order-up".to_owned(),
            title: "Should fail".to_owned(),
            split_from: None,
            order_id: None,
        })
        .await
        .unwrap_err();
    assert!(matches!(
        err,
        OrderWriteError::Domain(OrderUpError::NotFound(_))
    ));
    assert_eq!(obs.rolled_back.load(Ordering::Relaxed), 1);

    // 3. Full queue rejects before admission and increments rejected.
    let full = db.mutations().fill_queue().await;
    let full_err = db.set_setting("k".to_owned(), json!(1)).await.unwrap_err();
    assert!(full_err.is_unavailable());
    assert_eq!(obs.rejected.load(Ordering::Relaxed), 1);
    drop(full);

    // 4. Snapshot reads (including metrics_snapshot_data) work cleanly and remain strictly read-only.
    let read = db.read_handle();
    let snap = read.metrics_snapshot_data().await.unwrap();
    assert!(snap.runs.is_empty());
    let write_on_ro = sqlx::query("INSERT INTO settings(key, value) VALUES('bad', '1')")
        .execute(read.readers())
        .await;
    assert!(write_on_ro.is_err());

    // 5. stop_readiness flips BOTH writable and shared read handles to unready immediately.
    assert!(db.is_ready().await);
    assert!(read.is_ready().await);
    db.stop_readiness();
    assert!(!db.is_ready().await);
    assert!(!read.is_ready().await);

    // 6. Graceful shutdown drains writes and closes readers before the writer so WAL checkpoints
    //    cleanly and the `-wal` sidecar is removed (Litestream-safe shutdown).
    close_writer(writer).await;
    let wal_path = std::path::PathBuf::from(format!("{}-wal", db_path.display()));
    assert!(
        !wal_path.exists() || std::fs::metadata(&wal_path).map(|m| m.len()).unwrap_or(0) == 0,
        "expected SQLite WAL to checkpoint cleanly on Writer::run shutdown"
    );
    assert_eq!(obs.active.load(Ordering::Relaxed), 0);
}

#[tokio::test]
async fn atomic_setting_cas_and_multi_step_writes_prevent_races_and_partial_commits() {
    use order_up_db::{
        InsertRunRequest, RecordCodingSessionRequest, RecordRoundRequest, RecordTerminalPrRequest,
        UpsertDeliveryPrRequest,
    };

    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("atomic.sqlite3");
    let (db, writer) = OrderUpWriteDb::open(&db_path, 16, None).await.unwrap();

    // 1. Concurrent CAS on settings['agents'] behind a writer hold: exactly one succeeds,
    //    the second observes rev=1 != expected 0 and returns Conflict.
    let (reached, release) = db.mutations().hold();
    reached.await.unwrap();

    let db_a = db.clone();
    let t_a = tokio::spawn(async move {
        db_a.update_setting_atomic("agents".to_owned(), |prev| {
            let rev = prev
                .as_ref()
                .and_then(|v| v.get("revision"))
                .and_then(|v| v.as_u64())
                .unwrap_or(0);
            if rev != 0 {
                return Err(OrderUpError::Conflict("stale".to_owned()));
            }
            Ok((json!({"revision": 1, "coder": "codex"}), 1u64))
        })
        .await
    });
    let db_b = db.clone();
    let t_b = tokio::spawn(async move {
        db_b.update_setting_atomic("agents".to_owned(), |prev| {
            let rev = prev
                .as_ref()
                .and_then(|v| v.get("revision"))
                .and_then(|v| v.as_u64())
                .unwrap_or(0);
            if rev != 0 {
                return Err(OrderUpError::Conflict("stale".to_owned()));
            }
            Ok((json!({"revision": 1, "coder": "claude"}), 1u64))
        })
        .await
    });

    // Give both tasks time to queue behind the hold, then release.
    tokio::time::sleep(Duration::from_millis(20)).await;
    let _ = release.send(());

    let (res_a, res_b) = tokio::join!(t_a, t_b);
    let outcomes = [res_a.unwrap(), res_b.unwrap()];
    let ok_count = outcomes.iter().filter(|r| r.is_ok()).count();
    let conflict_count = outcomes
        .iter()
        .filter(|r| matches!(r, Err(OrderWriteError::Domain(OrderUpError::Conflict(_)))))
        .count();
    assert_eq!(ok_count, 1);
    assert_eq!(conflict_count, 1);

    // 2. Multi-step `begin_coding_assignment` rolls back completely on injected commit failure.
    let run = db
        .insert_run(InsertRunRequest {
            run_id: None,
            issue_id: 77,
            identifier: "ATM-77".to_owned(),
            title: "Atomic pipeline write".to_owned(),
            instructions: "Verify rollback".to_owned(),
            fingerprint: "fp-77".to_owned(),
            target_id: "order-up".to_owned(),
            profile_hash: "ph-77".to_owned(),
            stage_id: String::new(),
            stage_hash: None,
            stage_spec: None,
            task_spec: None,
            feedback_parent: None,
            attach_kind: None,
            initial_stage: "preparing".to_owned(),
            initial_summary: String::new(),
        })
        .await
        .unwrap();

    db.mutations().fail_commit_after(0).await;
    let fail = db
        .begin_coding_assignment(
            ("codex".to_owned(), "gpt-5.4".to_owned()),
            RecordCodingSessionRequest {
                run_id: run.run_id.clone(),
                attempt: 1,
                session: "sess-atomic".to_owned(),
                base: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".to_owned(),
                bundle: "/tmp/b".to_owned(),
                provider: "codex".to_owned(),
                model: "gpt-5.4".to_owned(),
                preferences_json: "{}".to_owned(),
                deadline_unix: 2_000_000_000.0,
                agent_id: None,
                coder_family: Some("openai".to_owned()),
            },
            RecordRoundRequest {
                run_id: run.run_id.clone(),
                attempt: 1,
                round: 1,
                kind: "coder_assignment".to_owned(),
                head: None,
                started: String::new(),
                finished: None,
                outcome: Some("assigned".to_owned()),
                detail: None,
                reviewer_provider: None,
            },
            None,
        )
        .await;
    assert!(fail.is_err());
    assert!(db.coding_session(&run.run_id, 1).await.unwrap().is_none());
    let snap = db.read_handle().metrics_snapshot_data().await.unwrap();
    assert!(snap.assignment_models.is_empty());
    assert!(snap.rounds.is_empty());

    // 3. Multi-step `settle_terminal_pr` rolls back BOTH `runs` stage and `order_up_delivery_prs`
    //    when commit fails, and commits BOTH atomically when healthy.
    let pr_url = "https://github.com/example/order-up/pull/77".to_owned();
    db.update_run_fields(order_up_db::UpdateRunFieldsRequest {
        run_id: run.run_id.clone(),
        stage: Some("pr_open".to_owned()),
        pr_url: Some(pr_url.clone()),
        ..Default::default()
    })
    .await
    .unwrap();

    let term = RecordTerminalPrRequest {
        run_id: run.run_id.clone(),
        attempt: 1,
        expected_stage: "pr_open".to_owned(),
        expected_pr_url: Some(pr_url.clone()),
        merged_head: None,
        terminal_stage: "merged".to_owned(),
        pr_url: pr_url.clone(),
        opened_at: "2026-12-09T10:00:00Z".to_owned(),
        finished_at: "2026-12-09T11:00:00Z".to_owned(),
    };
    let deliv = UpsertDeliveryPrRequest {
        issue_ref: "ATM-77".to_owned(),
        repository: "example/order-up".to_owned(),
        number: 77,
        opened_at: "2026-12-09T10:00:00Z".to_owned(),
        merged_at: Some("2026-12-09T11:00:00Z".to_owned()),
        closed_at: None,
        url: pr_url.clone(),
        observed_at: "2026-12-09T11:05:00Z".to_owned(),
    };

    db.mutations().fail_commit_after(0).await;
    assert!(db
        .settle_terminal_pr(term.clone(), Some(deliv.clone()))
        .await
        .is_err());
    assert_eq!(
        db.read_handle()
            .run_by_id(&run.run_id)
            .await
            .unwrap()
            .unwrap()
            .stage,
        "pr_open"
    );
    let ledger_before = db
        .read_handle()
        .delivery_ledger(&["ATM-77".to_owned()], &[])
        .await
        .unwrap();
    assert!(ledger_before.imports.is_empty());

    assert!(db.settle_terminal_pr(term, Some(deliv)).await.unwrap());
    assert_eq!(
        db.read_handle()
            .run_by_id(&run.run_id)
            .await
            .unwrap()
            .unwrap()
            .stage,
        "merged"
    );
    let ledger_after = db
        .read_handle()
        .delivery_ledger(&["ATM-77".to_owned()], &[])
        .await
        .unwrap();
    assert_eq!(ledger_after.imports.len(), 1);

    close_writer(writer).await;
}

#[test]
fn durable_receipts_migration_matches_sole_writer_receipts_table_sql() {
    let migration = include_str!("../migrations/0002_write_operation_receipts.up.sql");
    for required in [
        "operation_id TEXT PRIMARY KEY",
        "queue TEXT NOT NULL",
        "payload_hash BLOB NOT NULL CHECK (length(payload_hash) = 32)",
        "state TEXT NOT NULL CHECK (state IN ('succeeded', 'rejected'))",
        "error_code TEXT",
        "completed_at TEXT NOT NULL",
        ") STRICT;",
    ] {
        assert!(
            sole_writer::durable::RECEIPTS_TABLE_SQL.contains(required),
            "sole-writer RECEIPTS_TABLE_SQL changed? missing: {required}"
        );
        assert!(
            migration.contains(required),
            "0002_write_operation_receipts.up.sql missing: {required}"
        );
    }
}

#[tokio::test]
async fn durable_rejection_rolls_back_partial_writes_preflight_prevents_poisoning_and_station_tick_dedups(
) {
    use order_up_db::{
        AbandonPublicationRequest, ClaimPublicationRequest, InsertRunRequest,
        RecordRunEventRequest, UpdateRunFieldsRequest,
    };

    let tmp = TempDir::new().unwrap();
    let db_path = tmp.path().join("runs.sqlite3");
    let (db, writer) = OrderUpWriteDb::open(&db_path, 32, None).await.unwrap();

    // Seed kinds including one with an optional/missing-expected station so `soft_rows()` emits rows.
    db.keep_kind_version(KeepKindVersionRequest {
        definition: sample_refit_v1(),
        sha256: "sha-hygiene-refit".to_owned(),
    })
    .await
    .unwrap();
    db.keep_kind_version(KeepKindVersionRequest {
        definition: KindDefinition {
            kind: "repair".to_owned(),
            version: 1,
            name: "Repair".to_owned(),
            description: "Follow-up repair.".to_owned(),
            suggest_for: vec![],
            inputs: vec!["issue".to_owned()],
            stations: vec![StationDef {
                id: "intake".to_owned(),
                name: "Intake".to_owned(),
                kind: "record".to_owned(),
                needs: vec!["issue".to_owned()],
                expects: vec![],
                produces: vec![],
                decider: "agent".to_owned(),
                task: None,
                segment: None,
                segment_version: None,
                fanout: None,
            }],
        },
        sha256: "sha-hygiene-repair".to_owned(),
    })
    .await
    .unwrap();

    // 1. Pre-flight rejects invalid `begin_split` inputs WITHOUT poisoning `write_operation_receipts`.
    let created = db
        .create_order(CreateOrderRequest {
            kind: "refit".to_owned(),
            version: 1,
            issue_id: 501,
            identifier: "LAB-501".to_owned(),
            target_id: "order-up".to_owned(),
            title: "Durable hygiene parent".to_owned(),
            split_from: None,
            order_id: None,
        })
        .await
        .unwrap();
    let order_id = created.order_id.clone();

    let bad_kind = db
        .begin_split(BeginSplitRequest {
            order_id: order_id.clone(),
            expected_rev: 1,
            kind: "INVALID KIND".to_owned(),
            title: "Child".to_owned(),
            description: None,
            project_id: 1,
            parent_identifier: "LAB-501".to_owned(),
            reason: "splitting".to_owned(),
            actor: Actor::Owner,
        })
        .await
        .unwrap_err();
    assert!(matches!(
        bad_kind,
        OrderWriteError::Domain(OrderUpError::InvalidInput(_))
    ));
    let overlong_desc = db
        .begin_split(BeginSplitRequest {
            order_id: order_id.clone(),
            expected_rev: 1,
            kind: "repair".to_owned(),
            title: "Child".to_owned(),
            description: Some("x".repeat(4_001)),
            project_id: 1,
            parent_identifier: "LAB-501".to_owned(),
            reason: "splitting".to_owned(),
            actor: Actor::Owner,
        })
        .await
        .unwrap_err();
    assert!(matches!(
        overlong_desc,
        OrderWriteError::Domain(OrderUpError::InvalidInput(_))
    ));
    // Valid `begin_split` on the exact same (order_id, expected_rev=1) succeeds!
    let good_begin = db
        .begin_split(BeginSplitRequest {
            order_id: order_id.clone(),
            expected_rev: 1,
            kind: "repair".to_owned(),
            title: "Child repair".to_owned(),
            description: Some("Original split description".to_owned()),
            project_id: 1,
            parent_identifier: "LAB-501".to_owned(),
            reason: "splitting cleanly".to_owned(),
            actor: Actor::Owner,
        })
        .await
        .unwrap();
    assert_eq!(good_begin.state, DurableState::Succeeded);

    // 2. Durable `Outcome::Rejected` rolls back its SQLite SAVEPOINT: submit a FinishSplit
    //    directly via `submit_durable_split` against a non-existent/stale rev after moving the route
    //    (we move route_rev directly via a second order where the receipt exists at rev=1 but route moved to rev=2).
    let order2 = db
        .create_order(CreateOrderRequest {
            kind: "refit".to_owned(),
            version: 1,
            issue_id: 502,
            identifier: "LAB-502".to_owned(),
            target_id: "order-up".to_owned(),
            title: "Savepoint rollback parent".to_owned(),
            split_from: None,
            order_id: None,
        })
        .await
        .unwrap()
        .order_id;
    db.begin_split(BeginSplitRequest {
        order_id: order2.clone(),
        expected_rev: 1,
        kind: "repair".to_owned(),
        title: "Stale child".to_owned(),
        description: None,
        project_id: 1,
        parent_identifier: "LAB-502".to_owned(),
        reason: "start split".to_owned(),
        actor: Actor::Owner,
    })
    .await
    .unwrap();
    // Advance order2's route_rev by amending after abandoning? Instead, directly submit a
    // FinishSplit with a mismatched identifier via `submit_durable_split` after recording issue 600,
    // which triggers Conflict inside `record_split_issue` / `finish_split` AND test `RouteMoved`
    // by closing order2 (`cancel_order`? Or setting state='done' via SQLite? We can use `amend_route`
    // on a non-split? Let's complete order2 via recording stations!).
    // Record issue 600 first (status = 'created').
    db.record_split_issue(RecordSplitIssueRequest {
        order_id: order2.clone(),
        expected_rev: 1,
        issue_id: 600,
        identifier: "LAB-600".to_owned(),
        linked: false,
    })
    .await
    .unwrap();
    // Now finish with a DIFFERENT identifier directly through `submit_durable_split`:
    // `DurableOperation::apply` runs inside `SAVEPOINT durable_op`, rejects with "conflict",
    // rolls back the savepoint, and leaves `order_splits` untouched ('created', LAB-600) and zero child orders!
    let bad_fin = DurableSplitCommand::FinishSplit(FinishSplitRequest {
        order_id: order2.clone(),
        expected_rev: 1,
        issue_id: 601,
        identifier: "LAB-601".to_owned(),
        actor: Actor::Owner,
        reason: "wrong issue".to_owned(),
        live_environments: vec![],
    });
    let fin_op_id = bad_fin.operation_id();
    db.submit_durable_split(bad_fin).await.unwrap();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        if let Some(st) = db.durable_operation_status(fin_op_id).await.unwrap() {
            if st.state == DurableState::Rejected {
                assert_eq!(st.error_code.as_deref(), Some("conflict"));
                break;
            }
        }
        assert!(tokio::time::Instant::now() < deadline);
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let splits_after = db.read_handle().order_splits(&order2).await.unwrap();
    assert_eq!(splits_after.len(), 1);
    assert_eq!(splits_after[0].status, "created");
    assert_eq!(splits_after[0].identifier.as_deref(), Some("LAB-600"));
    assert!(splits_after[0].child_id.is_none());

    // 3. `claim_publication_durable` -> `publication_attention` -> `publication_retry` -> cached
    //    `claim_publication_durable` + `resume_publishing` restores `publishing` stage, AND short
    //    reason on `abandon_publication_durable` does NOT poison `pub-abandon:{run_id}/{head}`!
    let head = "1111111111111111111111111111111111111111".to_owned();
    let run = db
        .insert_run(InsertRunRequest {
            run_id: None,
            issue_id: 503,
            identifier: "LAB-503".to_owned(),
            title: "Pub retry & abandon hygiene".to_owned(),
            instructions: "Test".to_owned(),
            fingerprint: "fp-503".to_owned(),
            target_id: "order-up".to_owned(),
            profile_hash: "ph-503".to_owned(),
            stage_id: String::new(),
            stage_hash: None,
            stage_spec: None,
            task_spec: None,
            feedback_parent: None,
            attach_kind: None,
            initial_stage: "publish_queued".to_owned(),
            initial_summary: String::new(),
        })
        .await
        .unwrap();
    db.update_run_fields(UpdateRunFieldsRequest {
        run_id: run.run_id.clone(),
        head: Some(head.clone()),
        ..Default::default()
    })
    .await
    .unwrap();
    let claim_req = ClaimPublicationRequest {
        run_id: run.run_id.clone(),
        repository: "example/order-up".to_owned(),
        base_ref: "main".to_owned(),
        branch: "order-up/lab-503".to_owned(),
        head: head.clone(),
    };
    db.claim_publication_durable(claim_req.clone())
        .await
        .unwrap();
    assert_eq!(
        db.read_handle()
            .run_by_id(&run.run_id)
            .await
            .unwrap()
            .unwrap()
            .stage,
        "publishing"
    );
    // Simulate push failure -> publication_attention -> owner retry -> publication_retry.
    db.record_run_event(RecordRunEventRequest {
        run_id: run.run_id.clone(),
        stage: "publication_attention".to_owned(),
        summary: "push failed".to_owned(),
        stamp: None,
        notice: None,
        emit_outbox: false,
    })
    .await
    .unwrap();
    db.record_run_event(RecordRunEventRequest {
        run_id: run.run_id.clone(),
        stage: "publication_retry".to_owned(),
        summary: "owner retried".to_owned(),
        stamp: None,
        notice: None,
        emit_outbox: false,
    })
    .await
    .unwrap();
    // Re-calling `claim_publication_durable` hits cached Succeeded receipt; `resume_publishing`
    // transitions `publication_retry` -> `publishing` cleanly!
    db.claim_publication_durable(claim_req).await.unwrap();
    db.resume_publishing(run.run_id.clone(), head.clone())
        .await
        .unwrap();
    assert_eq!(
        db.read_handle()
            .run_by_id(&run.run_id)
            .await
            .unwrap()
            .unwrap()
            .stage,
        "publishing"
    );

    // Move back to publication_attention and test short reason rejection does NOT poison abandon!
    db.record_run_event(RecordRunEventRequest {
        run_id: run.run_id.clone(),
        stage: "publication_attention".to_owned(),
        summary: "stuck again".to_owned(),
        stamp: None,
        notice: None,
        emit_outbox: false,
    })
    .await
    .unwrap();
    let short_err = db
        .abandon_publication_durable(AbandonPublicationRequest {
            run_id: run.run_id.clone(),
            head: head.clone(),
            reason: "short".to_owned(),
        })
        .await
        .unwrap_err();
    assert!(matches!(
        short_err,
        OrderWriteError::Domain(OrderUpError::InvalidInput(_))
    ));
    let valid_abandon = AbandonPublicationRequest {
        run_id: run.run_id.clone(),
        head: head.clone(),
        reason: "Owner confirmed no remote branch or PR exists".to_owned(),
    };
    let ab1 = db
        .abandon_publication_durable(valid_abandon.clone())
        .await
        .unwrap();
    assert_eq!(ab1.state, DurableState::Succeeded);
    // Retrying the identical valid abandon after commit deduplicates cleanly!
    let ab2 = db.abandon_publication_durable(valid_abandon).await.unwrap();
    assert_eq!(ab2.operation_id, ab1.operation_id);
    assert_eq!(ab2.state, DurableState::Succeeded);

    // 4. `settle_existing_terminal_pr` saves `runs.pr_url` alongside terminal stage + deletes claim.
    let run2 = db
        .insert_run(InsertRunRequest {
            run_id: None,
            issue_id: 504,
            identifier: "LAB-504".to_owned(),
            title: "Existing terminal PR url".to_owned(),
            instructions: "Test".to_owned(),
            fingerprint: "fp-504".to_owned(),
            target_id: "order-up".to_owned(),
            profile_hash: "ph-504".to_owned(),
            stage_id: String::new(),
            stage_hash: None,
            stage_spec: None,
            task_spec: None,
            feedback_parent: None,
            attach_kind: None,
            initial_stage: "publish_queued".to_owned(),
            initial_summary: String::new(),
        })
        .await
        .unwrap();
    db.claim_publication_durable(ClaimPublicationRequest {
        run_id: run2.run_id.clone(),
        repository: "example/order-up".to_owned(),
        base_ref: "main".to_owned(),
        branch: "order-up/lab-504".to_owned(),
        head: "2222222222222222222222222222222222222222".to_owned(),
    })
    .await
    .unwrap();
    let pr_url = "https://github.com/example/order-up/pull/504".to_owned();
    let settled = db
        .settle_existing_terminal_pr(
            pr_url.clone(),
            String::new(),
            RecordRunEventRequest {
                run_id: run2.run_id.clone(),
                stage: "merged".to_owned(),
                summary: format!("Pull request already MERGED: {pr_url}"),
                stamp: None,
                notice: None,
                emit_outbox: false,
            },
        )
        .await
        .unwrap();
    assert_eq!(settled.stage, "merged");
    assert_eq!(settled.pr_url.as_deref(), Some(pr_url.as_str()));
    assert!(db.publication_claim(&run2.run_id).await.unwrap().is_none());

    // 5. `run_station_tick` uses deterministic UUIDv5 + `INSERT OR IGNORE` (zero duplicate soft rows).
    db.keep_kind_version(KeepKindVersionRequest {
        definition: KindDefinition {
            kind: "softkind".to_owned(),
            version: 1,
            name: "Soft kind".to_owned(),
            description: "Produces derived skip + missing-expected soft rows.".to_owned(),
            suggest_for: vec![],
            inputs: vec!["issue".to_owned()],
            stations: vec![
                StationDef {
                    id: "first".to_owned(),
                    name: "First".to_owned(),
                    kind: "record".to_owned(),
                    needs: vec!["issue".to_owned()],
                    expects: vec![],
                    produces: vec![],
                    decider: "agent".to_owned(),
                    task: None,
                    segment: None,
                    segment_version: None,
                    fanout: None,
                },
                StationDef {
                    id: "second".to_owned(),
                    name: "Second".to_owned(),
                    kind: "record".to_owned(),
                    needs: vec!["issue".to_owned()],
                    expects: vec!["spec".to_owned()],
                    produces: vec![],
                    decider: "agent".to_owned(),
                    task: None,
                    segment: None,
                    segment_version: None,
                    fanout: None,
                },
                StationDef {
                    id: "third".to_owned(),
                    name: "Third".to_owned(),
                    kind: "record".to_owned(),
                    needs: vec!["issue".to_owned()],
                    expects: vec![],
                    produces: vec![],
                    decider: "agent".to_owned(),
                    task: None,
                    segment: None,
                    segment_version: None,
                    fanout: None,
                },
            ],
        },
        sha256: "sha-hygiene-softkind".to_owned(),
    })
    .await
    .unwrap();
    let soft_order = db
        .create_order(CreateOrderRequest {
            kind: "softkind".to_owned(),
            version: 1,
            issue_id: 505,
            identifier: "LAB-505".to_owned(),
            target_id: "order-up".to_owned(),
            title: "Soft evidence dedup".to_owned(),
            split_from: None,
            order_id: None,
        })
        .await
        .unwrap()
        .order_id;
    // Reaching `second` skips `first` and lacks expected `spec`, keeping the order open (`third` pending).
    db.record_station(RecordStationRequest {
        order_id: soft_order.clone(),
        station_key: "second".to_owned(),
        entry: RecordEntry::Produced,
        payload: json!({}),
        actor: Actor::Owner,
        reason: "completed second directly".to_owned(),
        expected_rev: Some(1),
        live_environments: vec![],
    })
    .await
    .unwrap();
    let count_before: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM station_evidence WHERE order_id = ?")
            .bind(&soft_order)
            .fetch_one(db.read_handle().readers())
            .await
            .unwrap();
    assert!(count_before >= 3, "expected done + derived soft rows");
    let tick1 = db
        .run_station_tick(String::new(), 50, vec![])
        .await
        .unwrap();
    assert_eq!(
        tick1.soft_rows_written, 0,
        "station tick must deduplicate against existing deterministic soft rows"
    );
    let tick2 = db
        .run_station_tick(String::new(), 50, vec![])
        .await
        .unwrap();
    assert_eq!(
        tick2.soft_rows_written, 0,
        "second tick must not duplicate soft rows"
    );
    let count_after: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM station_evidence WHERE order_id = ?")
            .bind(&soft_order)
            .fetch_one(db.read_handle().readers())
            .await
            .unwrap();
    assert_eq!(count_before, count_after);

    close_writer(writer).await;
}

#[tokio::test]
async fn buzz_build_claim_requires_the_accepted_scope_and_event_before_take() {
    use order_up_db::buzz_builds::{BuildAction, BuildDecision, BuildScope};
    use time::OffsetDateTime;
    use uuid::Uuid;

    let dir = TempDir::new().unwrap();
    let path = dir.path().join("planning.sqlite3");
    let (db, writer) = OrderUpWriteDb::open(&path, 16, None).await.unwrap();
    let scope = || BuildScope {
        claim_reviewer: None,
        channel: Uuid::from_u128(1),
        root: "b".repeat(64),
        scope_hash: "c".repeat(64),
    };
    let action = |action_id, action| BuildDecision {
        reviewer: None,
        scope: scope(),
        revision: 1,
        brief_hash: "d".repeat(64),
        action_id,
        action,
        valid_until: OffsetDateTime::now_utc() + time::Duration::minutes(1),
    };
    let id = Uuid::new_v4();
    let handoff = "e".repeat(64);
    let ambiguous = "9".repeat(64);
    assert!(db
        .begin_buzz_claim(scope(), ambiguous.clone())
        .await
        .unwrap());
    db.record_buzz_build(action(id, BuildAction::Offer))
        .await
        .unwrap();
    assert!(db
        .record_buzz_build(action(
            Uuid::new_v4(),
            BuildAction::Accept {
                handoff_id: ambiguous
            }
        ))
        .await
        .is_err());
    assert!(!db.begin_buzz_claim(scope(), handoff.clone()).await.unwrap());
    let accept = BuildAction::Accept {
        handoff_id: handoff.clone(),
    };
    assert!(db
        .record_buzz_build(action(id, accept.clone()))
        .await
        .is_err());
    db.record_buzz_build(action(Uuid::new_v4(), accept))
        .await
        .unwrap();
    close_writer(writer).await;
    drop(db);
    let (db, writer) = OrderUpWriteDb::open(&path, 16, None).await.unwrap();
    let mut other = scope();
    other.scope_hash = "f".repeat(64);
    assert!(!db.begin_buzz_claim(other, handoff.clone()).await.unwrap());
    assert!(!db.begin_buzz_claim(scope(), "a".repeat(64)).await.unwrap());
    assert!(db.begin_buzz_claim(scope(), handoff.clone()).await.unwrap());
    assert!(!db.begin_buzz_claim(scope(), handoff).await.unwrap());
    close_writer(writer).await;
}
