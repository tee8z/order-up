use super::*;
use std::sync::atomic::Ordering;

const TIMELINE: &str = "/api/v1/fleet/timeline?from_ms=0&to_ms=10000";
const DIGEST: &str = "/api/v1/fleet/digest";

// Each transaction adds one interval. This distinguishes a complete replay
// from a cursor change with an unchanged or partially published snapshot.
pub(super) async fn segments(root: &Path, dev: &str, count: u64) -> Vec<Vec<u8>> {
    let path = root.join(format!("{dev}.db"));
    let mut conn = SqliteConnectOptions::new()
        .filename(&path)
        .create_if_missing(true)
        .journal_mode(SqliteJournalMode::Delete)
        .connect()
        .await
        .unwrap();
    identify(&mut conn, dev).await;
    sqlx::query(
        "CREATE TABLE execution_intervals (
             interval_id TEXT PRIMARY KEY, kitchen_id TEXT, repo TEXT, kind TEXT, runtime TEXT,
             started_at_ns INTEGER, finished_at_ns INTEGER, last_observed_at_ns INTEGER
         )",
    )
    .execute(&mut conn)
    .await
    .unwrap();
    let mut files = Vec::new();
    let mut prev = Vec::new();
    for txid in 1..=count {
        let ms = i64::try_from(txid).unwrap() * 1000;
        sqlx::query(
            "INSERT INTO execution_intervals
             SELECT ?1, kitchen_id, 'org/alpha', 'run', 'remote', ?2, ?2, ?2 FROM kitchen_identity",
        )
        .bind(txid.to_string())
        .bind(ms * 1_000_000)
        .execute(&mut conn)
        .await
        .unwrap();
        let db = fs::read(&path).unwrap();
        files.push(if txid == 1 {
            encode_sqlite_snapshot_as_ltx(&db, ms).unwrap()
        } else {
            encode_sqlite_delta_as_ltx(&prev, &db, txid, ms).unwrap()
        });
        prev = db;
    }
    files
}

async fn fixture(root: &Path) -> (Arc<FleetEngine>, axum::Router, Vec<Vec<u8>>, Vec<Vec<u8>>) {
    let mut alice = source("alice");
    alice.prefix = "east".into();
    alice
        .target_repositories
        .insert("secret".into(), "org/secret".into());
    let mut bob = source("bob");
    bob.prefix = "west".into();
    let mut policy = policy(vec![alice, bob]);
    policy.tokens.extend([
        reader("limited", &["alice"], &["org/alpha"]),
        reader("full", &["alice", "bob"], &["org/alpha", "org/secret"]),
    ]);
    let mut config = EngineConfig::new(root.join("work"));
    config.sources = SourceRegistry::new(&policy.sources).unwrap();
    let store = root.join("store");
    let east = segments(root, "alice", 4).await;
    let west = segments(root, "bob", 2).await;
    write_ltx_file(&store, "east", 1, &east[0]);
    write_ltx_file(&store, "west", 1, &west[0]);
    let engine = FleetEngine::with_fixed_now(
        Arc::new(LocalLtxStore::new(store)),
        config,
        datetime!(1970-01-01 00:00:10 UTC),
    );
    let app = router(FleetAppState::new(
        engine.clone(),
        FleetAuthenticator::from_policy(&policy).unwrap(),
    ));
    assert_eq!(engine.sync_once().await.unwrap(), 2);
    assert_views(&app, (1, "healthy"), (1, "healthy")).await;
    (engine, app, east, west)
}

async fn assert_views(app: &axum::Router, alice: (u64, &str), bob: (u64, &str)) {
    let digest = get_json(app, DIGEST, "full").await;
    let page = get_json(app, TIMELINE, "full").await;
    let spans = page["spans"].as_array().unwrap();
    for (index, dev, (txid, status)) in [(0, "alice", alice), (1, "bob", bob)] {
        let replica = &digest["replicas"][index];
        assert_eq!(replica["dev_id"], dev);
        assert_eq!(replica["last_txid"], txid);
        assert_eq!(replica["health"], status);
        assert_eq!(replica["last_error"].is_string(), status == "error");
        assert_eq!(
            page["sources"][index],
            json!({"name":dev, "status":status, "lag_ms":0})
        );
        let starts: Vec<_> = spans
            .iter()
            .filter(|s| s["developer"] == dev)
            .map(|s| s["start_ms"].as_u64().unwrap())
            .collect();
        assert_eq!(starts, (1..=txid).map(|t| t * 1000).collect::<Vec<_>>());
    }
    let limited = get_json(app, TIMELINE, "limited").await;
    assert_eq!(limited["sources"], json!([]));
    assert_eq!(
        limited["spans"],
        json!(spans
            .iter()
            .filter(|s| s["developer"] == "alice")
            .collect::<Vec<_>>())
    );
    assert_eq!(
        get_json(app, DIGEST, "limited").await["replicas"],
        json!([])
    );
}

#[tokio::test]
async fn discovery_outage_marks_all_replicas_and_recovery_needs_no_new_transactions() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    let (engine, app, _, _) = fixture(root).await;
    let store = root.join("store");
    let before = get_json(&app, TIMELINE, "limited").await;
    // A file in place of the root makes directory discovery fail even as root.
    fs::rename(&store, root.join("saved")).unwrap();
    fs::write(&store, b"unavailable").unwrap();
    assert!(engine.sync_once().await.is_err());
    assert_views(&app, (1, "error"), (1, "error")).await;
    assert_eq!(get_json(&app, TIMELINE, "limited").await, before);
    fs::remove_file(&store).unwrap();
    fs::rename(root.join("saved"), &store).unwrap();
    assert_eq!(engine.sync_once().await.unwrap(), 0);
    assert_views(&app, (1, "healthy"), (1, "healthy")).await;
    assert_eq!(engine.metrics.ltx_applied_total.load(Ordering::Relaxed), 2);
}

#[tokio::test]
async fn missing_prefix_and_empty_listing_keep_last_good_history_while_another_kitchen_advances() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    let (engine, app, _, west) = fixture(root).await;
    let store = root.join("store");
    let east = store.join("east");
    fs::rename(&east, root.join("offline")).unwrap();
    write_ltx_file(&store, "west", 2, &west[1]);
    assert_eq!(engine.sync_once().await.unwrap(), 1);
    assert_views(&app, (1, "error"), (2, "healthy")).await;
    fs::create_dir(&east).unwrap();
    assert_eq!(engine.sync_once().await.unwrap(), 0);
    assert_views(&app, (1, "error"), (2, "healthy")).await;
    fs::rename(root.join("offline/ltx"), east.join("ltx")).unwrap();
    assert_eq!(engine.sync_once().await.unwrap(), 0);
    assert_views(&app, (1, "healthy"), (2, "healthy")).await;
    assert_eq!(engine.metrics.ltx_applied_total.load(Ordering::Relaxed), 3);
}

#[tokio::test]
async fn replaced_prefix_rejects_a_different_kitchen_on_recovery_or_during_incremental_sync() {
    for (tip, outage) in [(1, true), (1, false), (2, true), (2, false)] {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path();
        let (engine, app, _, west) = fixture(root).await;
        let store = root.join("store");
        fs::rename(store.join("east"), root.join("offline")).unwrap();
        if outage {
            assert_eq!(engine.sync_once().await.unwrap(), 0);
            assert_views(&app, (1, "error"), (1, "healthy")).await;
        }

        // Bob's delta omits his unchanged kitchen_identity page. Applying it
        // over Alice's cached database would leave Alice's identity in place.
        write_ltx_file(&store, "east", 1, &west[0]);
        if tip == 2 {
            write_ltx_file(&store, "east", 2, &west[1]);
        }
        assert_eq!(engine.sync_once().await.unwrap(), 0);
        assert_only_bob_visible(&app).await;
    }
}

#[tokio::test]
async fn identical_last_delta_does_not_hide_a_replaced_snapshot() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    let (engine, app, east, west) = fixture(root).await;
    let store = root.join("store");
    let snapshot = |dev| {
        fs::read(
            root.join("work/warm")
                .join(format!("{}.db", source(dev).kitchen_id)),
        )
        .unwrap()
    };
    let alice = snapshot("alice");
    let bob = snapshot("bob");
    let alice_noop = encode_sqlite_delta_as_ltx(&alice, &alice, 2, 2000).unwrap();
    let bob_noop = encode_sqlite_delta_as_ltx(&bob, &bob, 2, 2000).unwrap();
    assert!(east[0] != west[0]);
    assert_eq!(alice_noop, bob_noop);
    write_ltx_file(&store, "east", 2, &alice_noop);
    assert_eq!(engine.sync_once().await.unwrap(), 1);
    assert_eq!(
        get_json(&app, DIGEST, "full").await["replicas"][0]["last_txid"],
        2
    );

    // Transaction 2 is left in place, including its file metadata.
    let changed = fs::read(root.join("bob.db")).unwrap();
    let delta = encode_sqlite_delta_as_ltx(&bob, &changed, 3, 3000).unwrap();
    write_ltx_file(&store, "east", 1, &west[0]);
    write_ltx_file(&store, "east", 3, &delta);
    assert_eq!(engine.sync_once().await.unwrap(), 0);
    assert_only_bob_visible(&app).await;
}

#[tokio::test]
async fn a_replay_at_the_same_tip_must_reproduce_the_published_database() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    let (engine, app, east, _) = fixture(root).await;
    let store = root.join("store");
    // Same kitchen ID, but the replacement claims four intervals at tx1.
    let changed = fs::read(root.join("alice.db")).unwrap();
    let divergent = encode_sqlite_snapshot_as_ltx(&changed, 1000).unwrap();
    write_ltx_file(&store, "east", 1, &divergent);
    assert_eq!(engine.sync_once().await.unwrap(), 0);
    assert_views(&app, (1, "error"), (1, "healthy")).await;
    write_ltx_file(&store, "east", 1, &east[0]);
    assert_eq!(engine.sync_once().await.unwrap(), 0);
    assert_views(&app, (1, "healthy"), (1, "healthy")).await;
    assert_eq!(engine.metrics.ltx_applied_total.load(Ordering::Relaxed), 2);
}

async fn assert_only_bob_visible(app: &axum::Router) {
    let digest = get_json(app, DIGEST, "full").await;
    assert_eq!(digest["replicas"].as_array().unwrap().len(), 1);
    assert_eq!(digest["replicas"][0]["dev_id"], "bob");
    let page = get_json(app, TIMELINE, "full").await;
    assert_eq!(
        page["sources"],
        json!([
            {"name":"alice", "status":"missing"},
            {"name":"bob", "status":"healthy", "lag_ms":0}
        ])
    );
    assert_eq!(page["spans"].as_array().unwrap().len(), 1);
    assert_eq!(page["spans"][0]["developer"], "bob");
    assert_eq!(get_json(app, TIMELINE, "limited").await["spans"], json!([]));
}

#[tokio::test]
async fn neither_a_gap_nor_a_corrupt_segment_publishes_the_valid_prefix_of_a_batch() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    let (engine, app, east, west) = fixture(root).await;
    let store = root.join("store");
    let published = root
        .join("work/warm")
        .join(format!("{}.db", source("alice").kitchen_id));
    let before = fs::read(&published).unwrap();
    write_ltx_file(&store, "east", 2, &east[1]);
    write_ltx_file(&store, "east", 4, &east[3]);
    write_ltx_file(&store, "west", 2, &west[1]);
    assert_eq!(engine.sync_once().await.unwrap(), 1);
    assert_views(&app, (1, "error"), (2, "healthy")).await;
    assert_eq!(engine.metrics.ltx_applied_total.load(Ordering::Relaxed), 3);
    assert!(fs::read(&published).unwrap() == before);

    // A stale listing that hides the observed tip cannot certify recovery.
    let prefix = store.join("east");
    let saved = root.join("saved");
    fs::rename(&prefix, &saved).unwrap();
    write_ltx_file(&store, "east", 1, &east[0]);
    assert_eq!(engine.sync_once().await.unwrap(), 0);
    assert_views(&app, (1, "error"), (2, "healthy")).await;
    fs::rename(&prefix, root.join("stale")).unwrap();
    fs::rename(&saved, &prefix).unwrap();

    let mut corrupt = east[2].clone();
    *corrupt.last_mut().unwrap() ^= 1;
    write_ltx_file(&store, "east", 3, &corrupt);
    assert_eq!(engine.sync_once().await.unwrap(), 0);
    assert_views(&app, (1, "error"), (2, "healthy")).await;
    assert_eq!(engine.metrics.ltx_applied_total.load(Ordering::Relaxed), 3);
    assert!(fs::read(&published).unwrap() == before);

    write_ltx_file(&store, "east", 3, &east[2]);
    assert_eq!(engine.sync_once().await.unwrap(), 1);
    assert_views(&app, (4, "healthy"), (2, "healthy")).await;
    assert!(fs::read(&published).unwrap() == fs::read(root.join("alice.db")).unwrap());
    assert_eq!(engine.sync_once().await.unwrap(), 0);
    assert_eq!(engine.metrics.ltx_applied_total.load(Ordering::Relaxed), 6);
}
