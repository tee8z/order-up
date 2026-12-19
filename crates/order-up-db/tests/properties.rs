use proptest::prelude::*;
use tokio_util::sync::CancellationToken;

use order_up_core::kinds::{KindDefinition, StationDef};
use order_up_db::{
    durable_operation_id, split_operation_id, CreateOrderRequest, KeepKindVersionRequest,
    OrderUpWriteDb, DEFAULT_WRITE_CAPACITY,
};

proptest! {
    #[test]
    fn batch_authorization_is_atomic(
        count in 1usize..=32,
        mismatch in proptest::option::of(0usize..32),
    ) {
        use order_up_db::controller_events::{decode_batch, EventError, ObserverScope};

        let wrong = mismatch.map(|index| index % count);
        let rows: Vec<_> = (0..count).map(|index| serde_json::json!({
            "schema_version": 1, "observer": "gate", "kind": "point",
            "source_event_id": index.to_string(), "kitchen_id": "k", "repo": "org/app",
            "run_id": "run", "attempt": if wrong == Some(index) { 2 } else { 1 },
            "source_time_ns": 1
        })).collect();
        let batch = decode_batch(&serde_json::to_vec(&rows).unwrap()).unwrap();
        let mut scope = ObserverScope::owner("k".into());
        scope.attempt = Some(1);
        let result = batch.authorize(scope);
        if wrong.is_some() {
            prop_assert!(matches!(result, Err(EventError::Forbidden(_))));
        } else {
            prop_assert!(result.is_ok());
        }
    }

    #[test]
    fn durable_operation_ids_are_deterministic_and_distinct(
        scope in "[a-z0-9_-]{1,16}",
        a in "[a-zA-Z0-9:/_-]{1,32}",
        b in "[a-zA-Z0-9:/_-]{1,32}",
    ) {
        let id_a1 = durable_operation_id(&scope, &a);
        let id_a2 = durable_operation_id(&scope, &a);
        prop_assert_eq!(id_a1, id_a2);
        prop_assert_eq!(id_a1.get_version_num(), 5);
        if a != b {
            prop_assert_ne!(id_a1, durable_operation_id(&scope, &b));
        }
    }

    #[test]
    fn split_operation_id_distinguishes_order_rev_and_step(
        order_id in "[a-f0-9-]{8,36}",
        rev_a in 0i64..=1000,
        rev_b in 0i64..=1000,
        step_a in "[a-z0-9-]{1,24}",
        step_b in "[a-z0-9-]{1,24}",
    ) {
        let op_a = split_operation_id(&order_id, rev_a, &step_a);
        prop_assert_eq!(op_a, split_operation_id(&order_id, rev_a, &step_a));
        if (rev_a, &step_a) != (rev_b, &step_b) {
            prop_assert_ne!(op_a, split_operation_id(&order_id, rev_b, &step_b));
        }
    }
}

fn minimal_kind(name: &str, version: i64) -> KeepKindVersionRequest {
    KeepKindVersionRequest {
        definition: KindDefinition {
            kind: name.to_string(),
            version,
            name: "Property test kind".to_string(),
            description: "Minimal property test route".to_string(),
            suggest_for: Vec::new(),
            inputs: Vec::new(),
            stations: vec![StationDef {
                id: "intake".to_string(),
                name: "Intake".to_string(),
                kind: "record".to_string(),
                needs: Vec::new(),
                expects: Vec::new(),
                produces: Vec::new(),
                decider: "owner".to_string(),
                task: None,
                segment: None,
                segment_version: None,
                fanout: None,
            }],
        },
        sha256: "0".repeat(64),
    }
}

// Each generated case migrates a fresh database and commits several writes.
// Keep WAL and locking semantics, but avoid competing with builds for disk I/O.
fn property_db_dir() -> tempfile::TempDir {
    #[cfg(target_os = "linux")]
    {
        use std::os::unix::fs::PermissionsExt;
        if let Ok(dir) = tempfile::Builder::new()
            .permissions(std::fs::Permissions::from_mode(0o700))
            .tempdir_in("/dev/shm")
        {
            return dir;
        }
    }
    tempfile::tempdir().expect("create temporary database directory")
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(16))]

    #[test]
    fn concurrent_sole_writer_order_creation_never_loses_writes_or_corrupts_reads(
        titles in prop::collection::vec("[A-Za-z0-9][A-Za-z0-9 _-]{2,31}", 2..=12),
    ) {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async move {
            let tmp = property_db_dir();
            let db_path = tmp.path().join("runs.sqlite3");
            let (db, writer) = OrderUpWriteDb::open(&db_path, DEFAULT_WRITE_CAPACITY, None)
                .await
                .unwrap();
            let token = CancellationToken::new();
            let writer_task = tokio::spawn(writer.run(token.clone()));

            let recorded = db.keep_kind_version(minimal_kind("propkind", 1)).await.unwrap();
            assert!(recorded);
            // Re-recording the exact same kind version must be idempotent.
            let recorded_again = db.keep_kind_version(minimal_kind("propkind", 1)).await.unwrap();
            assert!(!recorded_again);

            let mut handles = Vec::new();
            for (idx, title) in titles.iter().enumerate() {
                let db_clone = db.clone();
                let title_clone = title.clone();
                handles.push(tokio::spawn(async move {
                    db_clone
                        .create_order(CreateOrderRequest {
                            kind: "propkind".to_string(),
                            version: 1,
                            issue_id: (idx as i64) + 100,
                            identifier: format!("PROP-{}", idx + 1),
                            target_id: "demo".to_string(),
                            title: title_clone,
                            split_from: None,
                            order_id: None,
                        })
                        .await
                        .unwrap()
                }));
            }

            let mut created_ids = std::collections::HashSet::new();
            for handle in handles {
                let out = handle.await.unwrap();
                assert!(created_ids.insert(out.order_id));
                assert_eq!(out.route_rev, 1);
            }

            let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM orders")
                .fetch_one(db.readers())
                .await
                .unwrap();
            assert_eq!(count as usize, titles.len());
            assert!(db.is_ready().await);

            token.cancel();
            writer_task.await.unwrap().unwrap();
        });
    }
}
