use super::*;

const DAY: &str = "/api/v1/fleet/delivery?from=2026-12-12T00:00:00Z&until=2026-12-13T00:00:00Z";

async fn delivery_fixture(root: &Path) -> (axum::Router, Arc<FleetEngine>) {
    let now = datetime!(2026-12-12 12:00:00 UTC);
    let store = root.join("store");
    let db = root.join("source.db");
    create_modern_alice_db(&db).await;
    let mut conn = SqliteConnectOptions::new()
        .filename(&db)
        .connect()
        .await
        .unwrap();
    // Two kitchens witnessed the same PR and rollout. Run IDs are only unique
    // within a kitchen, even when both the IDs and transition timestamps match.
    sqlx::raw_sql(
        "UPDATE runs SET stage = 'done' WHERE id = 'a-run-1';
         UPDATE runs SET stage = 'failed' WHERE id != 'a-run-1';
         UPDATE land_queue SET state = 'merged', pr_number = 101, run_id = 'a-run-1',
             pr_url = 'https://github.com/org/alpha/pull/101',
             queued_at = '2026-12-12T10:20:00Z', updated_at = '2026-12-12T10:25:00Z'
             WHERE id = 1;
         INSERT INTO run_transitions VALUES
             ('a-run-1', 1, 'done', '2026-12-12T11:00:00Z'),
             ('a-run-1', 2, 'done', '2026-12-12T11:01:00Z'),
             ('a-secret-1', 1, 'done', '2026-12-12T11:30:00Z');
         -- Yesterday has 51 completions and one done run without transition evidence.
         WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<52)
         INSERT INTO runs (id, issue_id, identifier, title, instructions, fingerprint, stage,
                           created, updated, target_id)
             SELECT 'old-' || i, i+10, 'OLD-' || i, 'Archive', '', 'fp-' || i, 'done',
                    '2026-12-11T10:00:00Z', '2026-12-11T11:00:00Z', 'alpha' FROM n;
         INSERT INTO run_transitions SELECT id, 1, 'done', updated FROM runs
             WHERE id LIKE 'old-%' AND id != 'old-52';
         -- This event and its URL-less twin must never credit the current PR.
         UPDATE runs SET pr_url = 'https://github.com/org/alpha/pull/88' WHERE id = 'old-52';
         INSERT INTO delivery_events(run_id, attempt, stage, stamp, pr_url)
             VALUES ('old-52', 1, 'merged', '2026-12-11T10:16:00Z', 'https://github.com/org/secret/pull/88');
         INSERT INTO run_transitions VALUES ('old-52', 1, 'merged', '2026-12-11T10:16:00Z');
         CREATE TABLE order_up_delivery_prs(
             issue_ref TEXT, repository TEXT, number INTEGER, url TEXT, merged_at TEXT
         );
         INSERT INTO order_up_delivery_prs VALUES
             ('PRIVATE', 'org/alpha', 101, 'https://github.com/org/alpha/pull/101', '2026-12-12T10:25:00Z'),
             ('PRIVATE', 'Org/Alpha', 99, 'https://github.com/ORG/Alpha/pull/99', '2026-10-01T09:10:11Z'),
             ('PRIVATE', 'org/alpha', 99, 'https://github.com/org/alpha/pull/99', '2026-12-12T08:00:00Z'),
             ('PRIVATE', 'org/alpha', 98, 'https://github.com/org/secret/pull/98', '2026-10-01T09:10:11Z'),
             ('PRIVATE', 'org/alpha', 97, 'https://github.com/org/alpha/pull/96', '2026-10-01T09:10:11Z'),
             -- 2^64 + 95 would match PR 95 if the number wrapped.
             ('PRIVATE', 'org/alpha', 95, 'https://github.com/org/alpha/pull/18446744073709551711', '2026-10-01T09:10:11Z'),
             ('PRIVATE', 'org/alpha', 94, 'https://github.com/org/alpha/pull/94/', '2026-10-01T09:10:11Z');
         UPDATE delivery_rollouts SET revision = '0123456789abcdef0123456789abcdef01234567';
         INSERT INTO delivery_rollouts VALUES
             ('autodeploy', 'alpha-api', 'alpha', 'org/alpha', 'main', 'staging',
              '123456789abcdef0123456789abcdef012345678', 2.0, 1797070000, NULL, NULL, 1797076000);",
    )
    .execute(&mut conn)
    .await
    .unwrap();

    let mut alice = source("alice");
    alice
        .target_repositories
        .insert("secret".into(), "org/secret".into());
    let mut policy = policy(vec![alice, source("bob")]);
    policy.tokens.extend([
        reader("alice-alpha", &["alice"], &["org/alpha"]),
        reader("bob-alpha", &["bob"], &["org/alpha"]),
        reader("all", &["alice", "bob"], &["org/alpha", "org/secret"]),
    ]);
    let mut cfg = EngineConfig::new(root.join("work"));
    cfg.sources = SourceRegistry::new(&policy.sources).unwrap();
    for (dev, team) in [("alice", "platform"), ("bob", "infra")] {
        cfg.developers.developers.insert(
            dev.into(),
            DeveloperDimension {
                team: Some(team.into()),
                role: None,
            },
        );
        sqlx::query("UPDATE kitchen_identity SET kitchen_id = ?")
            .bind(source(dev).kitchen_id)
            .execute(&mut conn)
            .await
            .unwrap();
        let ltx =
            encode_sqlite_snapshot_as_ltx(&fs::read(&db).unwrap(), now.unix_timestamp() * 1000)
                .unwrap();
        write_ltx_file(&store, dev, 1, &ltx);
    }
    let engine = FleetEngine::with_fixed_now(Arc::new(LocalLtxStore::new(store)), cfg, now);
    assert_eq!(engine.sync_once().await.unwrap(), 2);
    let app = router(FleetAppState::new(
        engine.clone(),
        FleetAuthenticator::from_policy(&policy).unwrap(),
    ));
    (app, engine)
}

#[tokio::test]
async fn delivery_applies_grants_before_counts_filters_and_replica_health() {
    let tmp = tempfile::tempdir().unwrap();
    let (app, engine) = delivery_fixture(tmp.path()).await;
    let limited = get_json(&app, DAY, "alice-alpha").await;
    assert_eq!(limited["repositories"], json!(["org/alpha"]));
    assert_eq!(limited["projects"], json!(["alpha"]));
    assert_eq!(limited["teams"], json!(["platform"]));
    assert_eq!(limited["partial"], true);
    assert_eq!(limited["total"], 3);
    assert_eq!(
        limited["counts"],
        json!({"merged": 1, "deployed": 1, "completed": 1, "attention": 1})
    );
    let body = limited.to_string();
    for forbidden in ["secret", "PRIVATE", "SUPER_SECRET", "bob", "infra"] {
        assert!(!body.contains(forbidden), "{forbidden}");
    }
    let empty = get_json(&app, DAY, "tok-empty").await;
    for field in ["repositories", "projects", "teams", "items"] {
        assert_eq!(empty[field], json!([]), "{field}");
    }
    assert_eq!(
        empty["counts"],
        json!({"merged": 0, "deployed": 0, "completed": 0, "attention": 0})
    );
    assert_eq!(
        get(&app, &format!("{DAY}&repo=org/secret"), "alice-alpha")
            .await
            .status(),
        StatusCode::FORBIDDEN
    );

    let filtered = get_json(&app, &format!("{DAY}&project=secret"), "all").await;
    assert_eq!(filtered["partial"], false);
    assert_eq!(filtered["projects"], json!(["alpha", "secret"]));
    assert_eq!(filtered["repositories"], json!(["org/alpha", "org/secret"]));
    assert_eq!(filtered["teams"], json!(["infra", "platform"]));
    assert_eq!(
        filtered["counts"],
        json!({"merged": 0, "deployed": 1, "completed": 1, "attention": 1})
    );
    write_ltx_file(&tmp.path().join("store"), "alice", 2, b"invalid LTX");
    assert_eq!(engine.sync_once().await.unwrap(), 0);
    assert_eq!(get_json(&app, DAY, "all").await["partial"], true);
    assert_eq!(get_json(&app, DAY, "bob-alpha").await["partial"], false);
}

#[tokio::test]
async fn delivery_deduplicates_evidence_and_pages_distinct_runs_with_tied_timestamps() {
    let tmp = tempfile::tempdir().unwrap();
    let (app, _) = delivery_fixture(tmp.path()).await;
    let report = get_json(&app, DAY, "tok-alpha").await;
    let counts = json!({"merged": 1, "deployed": 1, "completed": 2, "attention": 2});
    assert_eq!(report["counts"], counts);
    assert_eq!(report["total"], 4);
    let items = report["items"].as_array().unwrap();
    assert_eq!(items.len(), 4);
    let merged = items.iter().find(|item| item["kind"] == "merged").unwrap();
    assert_eq!(merged["pr_url"], "https://github.com/org/alpha/pull/101");
    let deployed = items
        .iter()
        .find(|item| item["kind"] == "deployed")
        .unwrap();
    assert_eq!(deployed["environment"], "production");
    assert_eq!(
        deployed["revision"],
        "0123456789abcdef0123456789abcdef01234567"
    );

    let mut sources = BTreeSet::new();
    for offset in 0..2 {
        let path = format!("{DAY}&kind=completed&limit=1&offset={offset}");
        let page = get_json(&app, &path, "tok-alpha").await;
        assert_eq!(page["total"], 2);
        assert_eq!(page["counts"], counts);
        assert_eq!(page["items"].as_array().unwrap().len(), 1);
        let item = &page["items"][0];
        assert_eq!(item["kind"], "completed");
        assert_eq!(item["run_id"], "a-run-1");
        sources.insert(item["source"].as_str().unwrap().to_owned());
    }
    assert_eq!(
        sources,
        BTreeSet::from(["alice".to_owned(), "bob".to_owned()])
    );
    let yesterday = "/api/v1/fleet/delivery?from=2026-12-11T00:00:00Z&until=2026-12-12T00:00:00Z";
    let first = get_json(&app, yesterday, "alice-alpha").await;
    assert_eq!(first["total"], 51);
    assert_eq!(first["items"].as_array().unwrap().len(), 50);
    let last = get_json(&app, &format!("{yesterday}&offset=50"), "alice-alpha").await;
    assert_eq!(last["total"], 51);
    assert_eq!(last["items"].as_array().unwrap().len(), 1);
    for team in ["platform", "infra"] {
        let path = format!("{DAY}&team={team}&repo=org/alpha");
        let selected = get_json(&app, &path, "all").await;
        assert_eq!(
            selected["counts"],
            json!({"merged": 1, "deployed": 1, "completed": 1, "attention": 1})
        );
        for item in selected["items"].as_array().unwrap() {
            assert_eq!(item["team"], team);
        }
    }
}

#[tokio::test]
async fn delivery_uses_half_open_windows_but_attention_is_current() {
    let tmp = tempfile::tempdir().unwrap();
    let (app, _) = delivery_fixture(tmp.path()).await;
    // The rollout finished at 10:08:40 and was observed later. The merge was at 10:25.
    let path = "/api/v1/fleet/delivery?from=2026-12-12T10:08:40Z&until=2026-12-12T10:25:00Z";
    let history = get_json(&app, path, "alice-alpha").await;
    assert_eq!(history["total"], 1);
    assert_eq!(history["items"][0]["kind"], "deployed");
    let attention = get_json(&app, &format!("{path}&kind=attention"), "alice-alpha").await;
    assert_eq!(attention["counts"], history["counts"]);
    assert_eq!(attention["total"], 1);
    let item = &attention["items"][0];
    assert_eq!(item["kind"], "attention");
    assert_eq!(item["run_id"], "a-run-2");
    assert_eq!(item["reason"], "failed");
}

#[tokio::test]
async fn delivery_rejects_invalid_bounds_and_unauthenticated_requests() {
    let tmp = tempfile::tempdir().unwrap();
    let (app, _) = delivery_fixture(tmp.path()).await;
    assert_eq!(
        get(&app, DAY, "unknown").await.status(),
        StatusCode::UNAUTHORIZED
    );
    for suffix in [
        "limit=0",
        "limit=101",
        "offset=-1",
        "offset=4294967296",
        "kind=unknown",
    ] {
        let response = get(&app, &format!("{DAY}&{suffix}"), "tok-alpha").await;
        assert_eq!(response.status(), StatusCode::BAD_REQUEST, "{suffix}");
    }
    for query in [
        "until=2026-12-12T00:00:00Z",
        "from=2026-12-12T00:00:00Z",
        "from=invalid&until=2026-12-12T00:00:00Z",
        "from=2026-12-12T00:00:00Z&until=2026-12-12T00:00:00Z",
        "from=2026-12-12T00:00:00Z&until=2026-12-11T00:00:00Z",
        "from=2025-12-11T00:00:00Z&until=2026-12-12T01:00:01Z",
    ] {
        let path = format!("/api/v1/fleet/delivery?{query}");
        assert_eq!(
            get(&app, &path, "tok-alpha").await.status(),
            StatusCode::BAD_REQUEST,
            "{query}"
        );
    }
    let max = "/api/v1/fleet/delivery?from=2025-12-11T00:00:00Z&until=2026-12-12T01:00:00Z&offset=4294967295&limit=100";
    assert_eq!(get_json(&app, max, "tok-alpha").await["items"], json!([]));
}

#[tokio::test]
async fn rejected_pr_evidence_cannot_be_restored_from_a_url_less_transition() {
    let tmp = tempfile::tempdir().unwrap();
    let (app, _) = delivery_fixture(tmp.path()).await;
    let path =
        "/api/v1/fleet/delivery?from=2026-12-11T00:00:00Z&until=2026-12-12T00:00:00Z&kind=merged";
    for token in ["alice-alpha", "all"] {
        let report = get_json(&app, path, token).await;
        assert_eq!(report["counts"]["merged"], 0);
        assert_eq!(report["items"], json!([]));
    }
}

#[tokio::test]
async fn historical_prs_keep_their_first_date_and_exclude_inconsistent_links() {
    let tmp = tempfile::tempdir().unwrap();
    let (app, _) = delivery_fixture(tmp.path()).await;
    let path = "/api/v1/fleet/delivery?from=2026-10-01T00:00:00Z&until=2026-11-01T00:00:00Z";
    let report = get_json(&app, path, "tok-alpha").await;
    assert_eq!(report["total"], 1);
    assert_eq!(report["counts"]["merged"], 1);
    assert_eq!(
        report["items"][0]["pr_url"],
        "https://github.com/org/alpha/pull/99"
    );
    assert_eq!(report["items"][0]["at"], "2026-10-01T09:10:11Z");
    assert!(!report.to_string().contains("PRIVATE"));
}
