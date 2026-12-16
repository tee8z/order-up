use super::*;

const PATH: &str = "/api/v1/fleet/timeline";

fn window(age: i64) -> String {
    let now_ms = datetime!(2026-12-12 12:00:00 UTC).unix_timestamp() * 1000;
    format!("{PATH}?from_ms={}&to_ms={now_ms}", now_ms - age)
}

async fn fixture(root: &Path) -> (axum::Router, Arc<FleetEngine>, AuthPolicyConfig) {
    let now = datetime!(2026-12-12 12:00:00 UTC);
    let store = root.join("store");
    let path = root.join("timeline.db");
    create_modern_alice_db(&path).await;
    let mut conn = SqliteConnectOptions::new()
        .filename(&path)
        .connect()
        .await
        .unwrap();
    sqlx::raw_sql(
        "CREATE TABLE execution_intervals (
             interval_id TEXT PRIMARY KEY, parent_interval_id TEXT, kitchen_id TEXT, repo TEXT,
             run_id TEXT, kind TEXT, runtime TEXT, started_at_ns INTEGER,
             finished_at_ns INTEGER, last_observed_at_ns INTEGER,
             worker TEXT, agent TEXT, model TEXT, feature TEXT, node_name TEXT,
             end_reason TEXT, failure_category TEXT
         );",
    )
    .execute(&mut conn)
    .await
    .unwrap();
    // The exact same IDs and times exist in both kitchens. Each has 98
    // completed intervals and two open intervals, one stale and one fresh.
    sqlx::query(
        "WITH RECURSIVE ids(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM ids WHERE i<100)
         INSERT INTO execution_intervals
         SELECT 'private-' || i, CASE i WHEN 2 THEN 'private-1' WHEN 3 THEN 'hidden' END,
                'local', 'org/alpha', 'a-run-1', 'coding', 'remote', ?1 - 600000000000,
                CASE WHEN i<=98 THEN ?1 - 310000000000 END,
                CASE i WHEN 99 THEN ?1 - 300001000000 WHEN 100 THEN ?1 - 300000000000
                     ELSE ?1 - 310000000000 END,
                'private-worker', 'private-agent', 'private-model', 'private-feature', 'private-node',
                CASE i WHEN 1 THEN 'passed' ELSE 'private-reason' END, 'private-category' FROM ids",
    )
    .bind(now.unix_timestamp_nanos() as i64)
    .execute(&mut conn)
    .await
    .unwrap();
    sqlx::query(
        "WITH extra(id, kitchen, repo, run) AS (VALUES
             ('hidden','local','org/secret','a-secret-1'),
             ('mislabel','local','org/alpha','a-secret-1'),
             ('unknown','local','org/alpha','unknown'),
             ('alien','forged','org/alpha','a-run-1'),
             ('unbound','local','org/unbound',NULL))
         INSERT INTO execution_intervals
              (interval_id, kitchen_id, repo, run_id, kind, runtime, started_at_ns, last_observed_at_ns)
         SELECT id, kitchen, repo, run, 'verify', 'remote', ?1, ?1 FROM extra",
    )
    .bind(now.unix_timestamp_nanos() as i64)
    .execute(&mut conn)
    .await
    .unwrap();
    let mut alice = source("alice");
    alice
        .target_repositories
        .insert("secret".into(), "org/secret".into());
    let mut policy = policy(vec![alice, source("bob")]);
    policy.tokens.extend([
        reader("limited", &["alice"], &["org/alpha"]),
        reader("no-source", &[], &["org/alpha"]),
        reader(
            "full",
            &["alice", "bob"],
            &["org/alpha", "org/secret", "org/unbound"],
        ),
    ]);
    fs::write(root.join("auth.json"), serde_json::to_vec(&policy).unwrap()).unwrap();
    let mut cfg = EngineConfig::new(root.join("work"));
    cfg.sources = SourceRegistry::new(&policy.sources).unwrap();
    for dev in ["alice", "bob"] {
        for update in [
            "UPDATE kitchen_identity SET kitchen_id = ?",
            "UPDATE execution_intervals SET kitchen_id = ? WHERE kitchen_id != 'forged'",
        ] {
            sqlx::query(update)
                .bind(source(dev).kitchen_id)
                .execute(&mut conn)
                .await
                .unwrap();
        }
        let ltx =
            encode_sqlite_snapshot_as_ltx(&fs::read(&path).unwrap(), now.unix_timestamp() * 1000)
                .unwrap();
        write_ltx_file(&store, dev, 1, &ltx);
    }
    let engine = FleetEngine::with_fixed_now(Arc::new(LocalLtxStore::new(store)), cfg, now);
    assert_eq!(engine.sync_once().await.unwrap(), 2);
    let state = FleetAppState::new(
        engine.clone(),
        FleetAuthenticator::from_policy(&policy).unwrap(),
    )
    .with_policy_file(root.join("auth.json"), policy.sources.clone());
    (router(state), engine, policy)
}

#[tokio::test]
async fn timeline_filters_before_paging_and_hides_source_health_on_partial_access() {
    let tmp = tempfile::tempdir().unwrap();
    let (app, engine, mut policy) = fixture(tmp.path()).await;
    let path = window(600_000);
    let limited = get_json(&app, &path, "limited").await;
    assert_eq!(limited["fleet"], true);
    assert_eq!(limited["sources"], json!([]));
    assert!(limited["next_offset"].is_null());
    let spans = limited["spans"].as_array().unwrap();
    assert_eq!(spans.len(), 100);
    assert!(spans
        .iter()
        .all(|s| s["developer"] == "alice" && s["repo"] == "org/alpha"));
    assert_eq!(spans.iter().filter(|s| s["stale"] == true).count(), 1);
    let parent = spans.iter().find(|s| s["end_reason"] == "passed").unwrap();
    let parents: Vec<_> = spans
        .iter()
        .filter_map(|s| s["parent_id"].as_str())
        .collect();
    assert_eq!(parents, vec![parent["id"].as_str().unwrap()]);
    let body = limited.to_string();
    for hidden in [
        "org/secret",
        "private-",
        "a-run-1",
        "bob",
        "run_url",
        "node_name",
        "kitchen_id",
        "claim_uid",
        "lag_ms",
        "last_error",
    ] {
        assert!(!body.contains(hidden), "{hidden}");
    }
    for token in ["tok-empty", "no-source"] {
        let empty = get_json(&app, &path, token).await;
        assert_eq!(empty["sources"], json!([]));
        assert_eq!(empty["spans"], json!([]));
        assert!(empty["next_offset"].is_null());
    }
    let forbidden = get(&app, &format!("{path}&repo=org/secret"), "limited").await;
    assert_eq!(forbidden.status(), StatusCode::FORBIDDEN);
    assert_eq!(forbidden.headers()[header::CACHE_CONTROL], "no-store");
    let secret = get_json(&app, &format!("{path}&repo=org/secret"), "full").await;
    assert_eq!(secret["spans"].as_array().unwrap().len(), 1);
    assert_eq!(
        secret["sources"],
        json!([{"name":"alice", "status":"healthy", "lag_ms":0}])
    );
    let unbound = get_json(&app, &format!("{path}&repo=org/unbound"), "full").await;
    assert_eq!(unbound["spans"], json!([]));
    assert_eq!(unbound["sources"], json!([]));

    write_ltx_file(&tmp.path().join("store"), "alice", 2, b"invalid LTX");
    assert_eq!(engine.sync_once().await.unwrap(), 0);
    assert_eq!(
        get_json(&app, &path, "full").await["sources"][0]["status"],
        "error"
    );
    assert_eq!(get_json(&app, &path, "limited").await, limited);
    policy.tokens.retain(|t| t.token != "limited");
    fs::write(
        tmp.path().join("auth.json"),
        serde_json::to_vec(&policy).unwrap(),
    )
    .unwrap();
    assert_eq!(
        get(&app, &path, "limited").await.status(),
        StatusCode::UNAUTHORIZED
    );
}

#[tokio::test]
async fn timeline_scopes_colliding_ids_and_stops_at_the_last_full_page() {
    let tmp = tempfile::tempdir().unwrap();
    let (app, _, _) = fixture(tmp.path()).await;
    let path = format!("{}&repo=org/alpha", window(600_000));
    let first = get_json(&app, &path, "tok-alpha").await;
    assert_eq!(
        first["sources"],
        json!([{"name":"bob", "status":"healthy", "lag_ms":0}])
    );
    let last = get_json(&app, &format!("{path}&offset=100"), "tok-alpha").await;
    assert_eq!(first["next_offset"], 100);
    assert!(last["next_offset"].is_null());
    let a = first["spans"].as_array().unwrap();
    let b = last["spans"].as_array().unwrap();
    assert_eq!((a.len(), b.len()), (100, 100));
    let ids: BTreeSet<_> = a
        .iter()
        .chain(b)
        .map(|s| s["id"].as_str().unwrap())
        .collect();
    assert_eq!(ids.len(), 200);
    for field in ["id", "run_id", "agent", "feature", "worker", "model"] {
        assert!(a[0][field].as_str().unwrap().starts_with("alice:"));
        assert!(b[0][field].as_str().unwrap().starts_with("bob:"));
    }
    // The five-minute boundary is still fresh. Older open work stops at the last heartbeat.
    let recent = get_json(&app, &window(1_000), "tok-alpha").await;
    let open = recent["spans"].as_array().unwrap();
    assert_eq!(open.len(), 2);
    assert!(open
        .iter()
        .all(|s| s["end_ms"].is_null() && s["stale"] == false));
    assert_eq!(
        open[0]["observed_ms"].as_i64().unwrap() + 300_000,
        recent["now_ms"].as_i64().unwrap()
    );
}

#[tokio::test]
async fn timeline_distinguishes_missing_and_unsupported_sources_only_for_full_grants() {
    let tmp = tempfile::tempdir().unwrap();
    let store = tmp.path().join("store");
    let now = datetime!(2026-12-12 12:00:00 UTC);
    let old = create_modern_alice_db(&tmp.path().join("old.db")).await;
    let ltx = encode_sqlite_snapshot_as_ltx(&old, now.unix_timestamp() * 1000).unwrap();
    write_ltx_file(&store, "alice", 1, &ltx);
    let mut sources = [source("alice"), source("bob")];
    for binding in &mut sources {
        binding
            .target_repositories
            .insert("secret".into(), "org/secret".into());
    }
    let mut policy = policy(sources.into());
    policy.tokens.extend([
        reader("full", &["alice", "bob"], &["org/alpha", "org/secret"]),
        reader("one", &["alice"], &["org/alpha", "org/secret"]),
    ]);
    let mut cfg = EngineConfig::new(tmp.path().join("work"));
    cfg.sources = SourceRegistry::new(&policy.sources).unwrap();
    let engine = FleetEngine::with_fixed_now(Arc::new(LocalLtxStore::new(store)), cfg, now);
    assert_eq!(engine.sync_once().await.unwrap(), 1);
    let app = router(FleetAppState::new(
        engine,
        FleetAuthenticator::from_policy(&policy).unwrap(),
    ));
    let path = format!("{}&repo=org/alpha", window(600_000));
    let full = get_json(&app, &path, "full").await;
    assert_eq!(full["spans"], json!([]));
    assert_eq!(
        full["sources"],
        json!([
            {"name":"alice", "status":"unavailable", "lag_ms":0},
            {"name":"bob", "status":"missing"}
        ])
    );
    assert_eq!(
        get_json(&app, &path, "one").await["sources"],
        json!([{"name":"alice", "status":"unavailable", "lag_ms":0}])
    );
    assert_eq!(
        get_json(&app, &path, "tok-alpha").await["sources"],
        json!([])
    );
}

#[tokio::test]
async fn timeline_rejects_invalid_ranges_and_authenticates_before_validating_filters() {
    let tmp = tempfile::tempdir().unwrap();
    let (app, _, _) = fixture(tmp.path()).await;
    assert_eq!(
        get(&app, PATH, "bad-token").await.status(),
        StatusCode::UNAUTHORIZED
    );
    for params in [
        "",
        "from_ms=-1&to_ms=1",
        "from_ms=0&to_ms=2678400001",
        "from_ms=1&to_ms=0",
        "from_ms=0&to_ms=1&offset=-1",
        "from_ms=0&to_ms=1&dev=alice",
        "from_ms=9223372036854775807&to_ms=9223372036854775807",
    ] {
        assert_eq!(
            get(&app, &format!("{PATH}?{params}"), "limited")
                .await
                .status(),
            StatusCode::BAD_REQUEST
        );
    }
}
