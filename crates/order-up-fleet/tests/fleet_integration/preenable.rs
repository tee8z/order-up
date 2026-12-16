//! LAB-232 pre-enablement checks. Each test asserts a property that no other
//! Fleet test pins down: denial happens before the warehouse or a stream slot
//! is touched, and a cold engine restores both kitchens byte for byte.
use super::*;
use order_up_fleet::auth::{AuthError, CallerIdentity, TokenVerifier};
use std::sync::atomic::Ordering;
use std::sync::Mutex;
use time::OffsetDateTime;

const TIMELINE: &str = "/api/v1/fleet/timeline?from_ms=0&to_ms=10000";
const DIGEST: &str = "/api/v1/fleet/digest";
const ANALYTICS: &str = "/api/v1/fleet/analytics";
const EVALS: &str = "/api/v1/fleet/evals";
const DELIVERY: &str =
    "/api/v1/fleet/delivery?from=2026-12-12T00:00:00Z&until=2026-12-13T00:00:00Z";

fn grants() -> AuthPolicyConfig {
    let mut alice = source("alice");
    alice.prefix = "east".into();
    // Alice also reports to a repository the limited reader may not see.
    alice
        .target_repositories
        .insert("secret".into(), "org/secret".into());
    let mut bob = source("bob");
    bob.prefix = "west".into();
    let mut policy = policy(vec![alice, bob]);
    policy.tokens.extend([
        reader("limited", &["alice"], &["org/alpha"]),
        reader("full", &["alice", "bob"], &["org/alpha", "org/secret"]),
        reader("nobody", &[], &[]),
    ]);
    policy
}

struct Fixture {
    engine: Arc<FleetEngine>,
    state: FleetAppState,
    app: axum::Router,
    store: std::path::PathBuf,
    work: std::path::PathBuf,
}

/// Both kitchens publish identical interval IDs ("1", "2"); Alice goes on to
/// "4". Everything is written to the object store before the first sync.
async fn fixture(root: &Path, work: &str, verifier: Option<Arc<dyn TokenVerifier>>) -> Fixture {
    let policy = grants();
    let store = root.join("store");
    if !store.exists() {
        let east = super::replica_gaps::segments(root, "alice", 4).await;
        let west = super::replica_gaps::segments(root, "bob", 2).await;
        for (index, file) in east.iter().enumerate() {
            write_ltx_file(&store, "east", index as u64 + 1, file);
        }
        for (index, file) in west.iter().enumerate() {
            write_ltx_file(&store, "west", index as u64 + 1, file);
        }
    }
    let mut config = EngineConfig::new(root.join(work));
    config.sources = SourceRegistry::new(&policy.sources).unwrap();
    config.parquet_debounce = Duration::ZERO;
    let engine = FleetEngine::with_fixed_now(
        Arc::new(LocalLtxStore::new(store.clone())),
        config,
        datetime!(1970-01-01 00:00:10 UTC),
    );
    let mut auth = FleetAuthenticator::from_policy(&policy).unwrap();
    if let Some(verifier) = verifier {
        auth = auth.with_verifier(verifier);
    }
    let state = FleetAppState::new(engine.clone(), auth);
    let app = router(state.clone());
    assert_eq!(engine.sync_once().await.unwrap(), 2);
    Fixture {
        engine,
        state,
        app,
        store,
        work: root.join(work),
    }
}

async fn status(app: &axum::Router, path: &str, token: Option<&str>) -> (StatusCode, String) {
    let mut request = Request::builder().uri(path);
    if let Some(token) = token {
        request = request.header(header::AUTHORIZATION, format!("Bearer {token}"));
    }
    let response = app
        .clone()
        .oneshot(request.body(Body::empty()).unwrap())
        .await
        .unwrap();
    let code = response.status();
    let body = response.into_body().collect().await.unwrap().to_bytes();
    (code, String::from_utf8(body.to_vec()).unwrap())
}

async fn mcp(
    app: &axum::Router,
    token: Option<&str>,
    tool: &str,
    args: Value,
) -> (StatusCode, Value) {
    let mut request = Request::builder()
        .method("POST")
        .uri("/mcp")
        .header(header::CONTENT_TYPE, "application/json");
    if let Some(token) = token {
        request = request.header(header::AUTHORIZATION, format!("Bearer {token}"));
    }
    let body = json!({"jsonrpc":"2.0","id":1,"method":"tools/call",
        "params":{"name":tool,"arguments":args}});
    let response = app
        .clone()
        .oneshot(request.body(Body::from(body.to_string())).unwrap())
        .await
        .unwrap();
    let code = response.status();
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    (code, serde_json::from_slice(&bytes).unwrap_or(Value::Null))
}

fn warehouse_calls(engine: &FleetEngine) -> u64 {
    engine.metrics.duckdb_queries_total.load(Ordering::Relaxed)
}

#[tokio::test]
async fn unauthenticated_callers_reach_neither_the_warehouse_nor_a_stream_slot() {
    let tmp = tempfile::tempdir().unwrap();
    let fx = fixture(tmp.path(), "work", None).await;
    let queries = warehouse_calls(&fx.engine);
    let slots = fx.state.sse_permits.available_permits();
    let rejected = fx
        .engine
        .metrics
        .auth_rejected_total
        .load(Ordering::Relaxed);
    let mut attempts = 0;
    for path in [
        DIGEST,
        TIMELINE,
        DELIVERY,
        ANALYTICS,
        EVALS,
        "/api/v1/fleet/stream",
        "/api/v1/fleet/stream?hours=1",
    ] {
        for token in [None, Some("wrong"), Some("")] {
            let (code, body) = status(&fx.app, path, token).await;
            attempts += 1;
            assert_eq!(code, StatusCode::UNAUTHORIZED, "{path} {token:?}");
            for leaked in ["alice", "bob", "org/", "interval"] {
                assert!(!body.contains(leaked), "{path} leaked {leaked}");
            }
        }
    }
    for token in [None, Some("wrong")] {
        let (code, _) = mcp(&fx.app, token, "company_usage", json!({})).await;
        attempts += 1;
        assert_eq!(code, StatusCode::UNAUTHORIZED);
    }
    assert_eq!(warehouse_calls(&fx.engine), queries);
    assert_eq!(fx.state.sse_permits.available_permits(), slots);
    assert_eq!(
        fx.engine
            .metrics
            .sse_clients_connected
            .load(Ordering::Relaxed),
        0
    );
    assert_eq!(
        fx.engine
            .metrics
            .auth_rejected_total
            .load(Ordering::Relaxed),
        rejected + attempts
    );
}

#[tokio::test]
async fn partially_granted_reader_is_refused_other_developers_and_repositories_first() {
    let tmp = tempfile::tempdir().unwrap();
    let fx = fixture(tmp.path(), "work", None).await;

    // Control: a granted developer runs exactly one warehouse query, and the
    // partially visible kitchen leaks neither its hidden repository nor Bob.
    let before = warehouse_calls(&fx.engine);
    let (code, body) = status(&fx.app, &format!("{ANALYTICS}?dev=alice"), Some("limited")).await;
    assert_eq!(code, StatusCode::OK);
    assert_eq!(warehouse_calls(&fx.engine), before + 1);
    for leaked in ["org/secret", "bob"] {
        assert!(!body.contains(leaked), "analytics leaked {leaked}");
    }

    // An ungranted developer and a developer that does not exist are
    // indistinguishable, and neither reaches the warehouse.
    let before = warehouse_calls(&fx.engine);
    let mut bodies = Vec::new();
    for dev in ["bob", "mallory"] {
        for path in [ANALYTICS, EVALS] {
            let (code, body) = status(&fx.app, &format!("{path}?dev={dev}"), Some("limited")).await;
            assert_eq!(code, StatusCode::FORBIDDEN, "{path} {dev}");
            bodies.push(body);
        }
        let (code, reply) = mcp(
            &fx.app,
            Some("limited"),
            "company_usage",
            json!({"developer": dev}),
        )
        .await;
        assert_eq!(
            (code, &reply["error"]["code"]),
            (StatusCode::OK, &json!(-32003))
        );
        assert!(reply.get("result").is_none());
    }
    assert!(bodies.windows(2).all(|pair| pair[0] == pair[1]));
    assert_eq!(warehouse_calls(&fx.engine), before);

    // A repository outside the grant is refused on every read path, including
    // the one that names an allowed developer.
    for path in [
        format!("{ANALYTICS}?repo=org/secret"),
        format!("{ANALYTICS}?repo=org/secret&dev=alice"),
        format!("{EVALS}?repo=org/secret"),
        format!("{DELIVERY}&repo=org/secret"),
        format!("{TIMELINE}&repo=org/secret"),
    ] {
        let (code, body) = status(&fx.app, &path, Some("limited")).await;
        assert_eq!(code, StatusCode::FORBIDDEN, "{path}");
        assert!(!body.contains("alice") && !body.contains("bob"), "{path}");
    }
    let (_, reply) = mcp(
        &fx.app,
        Some("limited"),
        "company_usage",
        json!({"repository": "org/secret"}),
    )
    .await;
    assert_eq!(reply["error"]["code"], -32003);

    // A reader with no grants sees nothing, rather than everything.
    let digest = get_json(&fx.app, DIGEST, "nobody").await;
    assert_eq!(digest["replicas"], json!([]));
    assert_eq!(
        get_json(&fx.app, TIMELINE, "nobody").await["spans"],
        json!([])
    );
}

fn first_event(chunk: &[u8]) -> Value {
    let text = std::str::from_utf8(chunk).unwrap();
    assert!(text.contains("event: fleet"), "{text}");
    let data = text
        .lines()
        .find_map(|line| line.strip_prefix("data: "))
        .unwrap();
    serde_json::from_str(data).unwrap()
}

async fn open_stream(app: &axum::Router, token: &str) -> Body {
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/v1/fleet/stream")
                .header(header::AUTHORIZATION, format!("Bearer {token}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    response.into_body()
}

async fn next_chunk(body: &mut Body) -> Option<Vec<u8>> {
    let frame = tokio::time::timeout(Duration::from_secs(4), body.frame())
        .await
        .expect("stream produced a frame or ended");
    frame.map(|frame| frame.unwrap().into_data().unwrap().to_vec())
}

/// Verifier whose identity can be replaced or withdrawn while a stream is open.
struct Rotating(Mutex<Option<CallerIdentity>>);

impl TokenVerifier for Rotating {
    fn verify(&self, token: &str, _: OffsetDateTime) -> Result<CallerIdentity, AuthError> {
        match (token, &*self.0.lock().unwrap()) {
            ("rotating", Some(identity)) => Ok(identity.clone()),
            _ => Err(AuthError::InvalidToken),
        }
    }
}

fn identity(devs: &[&str], repos: &[&str]) -> CallerIdentity {
    CallerIdentity {
        subject: "rotating-reader".into(),
        allowed_repos: repos.iter().map(|r| r.to_string()).collect(),
        allowed_developers: devs.iter().map(|d| d.to_string()).collect(),
        metrics: false,
    }
}

#[tokio::test]
async fn streams_carry_only_granted_sources_and_end_when_the_grant_changes() {
    let tmp = tempfile::tempdir().unwrap();
    let rotating = Arc::new(Rotating(Mutex::new(Some(identity(
        &["alice", "bob"],
        &["org/alpha", "org/secret"],
    )))));
    let fx = fixture(tmp.path(), "work", Some(rotating.clone())).await;
    let before = warehouse_calls(&fx.engine);

    // A partially granted reader gets no source rows at all, hence no health,
    // lag, repository or developer name from either kitchen.
    for token in ["limited", "nobody"] {
        let mut body = open_stream(&fx.app, token).await;
        let event = first_event(&next_chunk(&mut body).await.unwrap());
        assert_eq!(event["replicas"], json!([]), "{token}");
        let text = event.to_string();
        for leaked in ["bob", "org/secret", "east", "west"] {
            assert!(!text.contains(leaked), "{token} stream leaked {leaked}");
        }
    }
    let mut full = open_stream(&fx.app, "full").await;
    let event = first_event(&next_chunk(&mut full).await.unwrap());
    let devs: Vec<_> = event["replicas"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| r["dev_id"].clone())
        .collect();
    assert_eq!(devs, [json!("alice"), json!("bob")]);
    drop(full);
    assert_eq!(
        warehouse_calls(&fx.engine),
        before,
        "streams never use DuckDB"
    );

    // Narrowing the grant ends the stream rather than continuing at the old scope.
    let mut body = open_stream(&fx.app, "rotating").await;
    assert_eq!(
        first_event(&next_chunk(&mut body).await.unwrap())["replicas"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
    assert_eq!(
        fx.engine
            .metrics
            .sse_clients_connected
            .load(Ordering::Relaxed),
        1
    );
    *rotating.0.lock().unwrap() = Some(identity(&["alice"], &["org/alpha"]));
    assert!(
        next_chunk(&mut body).await.is_none(),
        "narrowed grant must end the stream"
    );
    drop(body);

    // So does withdrawing it, and the stream slot is released both times.
    *rotating.0.lock().unwrap() = Some(identity(&["alice", "bob"], &["org/alpha", "org/secret"]));
    let mut body = open_stream(&fx.app, "rotating").await;
    assert!(next_chunk(&mut body).await.is_some());
    *rotating.0.lock().unwrap() = None;
    assert!(
        next_chunk(&mut body).await.is_none(),
        "revoked token must end the stream"
    );
    drop(body);
    for _ in 0..50 {
        if fx
            .engine
            .metrics
            .sse_clients_connected
            .load(Ordering::Relaxed)
            == 0
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(
        fx.engine
            .metrics
            .sse_clients_connected
            .load(Ordering::Relaxed),
        0
    );
    let (code, _) = status(&fx.app, "/api/v1/fleet/stream", Some("rotating")).await;
    assert_eq!(code, StatusCode::UNAUTHORIZED);
}

async fn views(app: &axum::Router) -> Value {
    let mut out = Vec::new();
    for token in ["full", "limited", "nobody"] {
        out.push(json!({
            "digest": get_json(app, DIGEST, token).await,
            "timeline": get_json(app, TIMELINE, token).await,
            "delivery": get_json(app, DELIVERY, token).await,
            "analytics": get_json(app, ANALYTICS, token).await,
        }));
    }
    Value::Array(out)
}

#[tokio::test]
async fn a_cold_engine_restores_both_colliding_kitchens_and_matches_the_originals() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    let original = fixture(root, "work-original", None).await;
    let before = views(&original.app).await;

    // Both kitchens used interval IDs "1" and "2"; neither overwrote the other.
    let page = get_json(&original.app, TIMELINE, "full").await;
    let spans = page["spans"].as_array().unwrap();
    assert_eq!(spans.len(), 6);
    for (dev, expected) in [("alice", 4), ("bob", 2)] {
        let starts: Vec<_> = spans
            .iter()
            .filter(|s| s["developer"] == dev)
            .map(|s| s["start_ms"].as_u64().unwrap())
            .collect();
        assert_eq!(
            starts,
            (1..=expected).map(|t| t * 1000).collect::<Vec<_>>(),
            "{dev}"
        );
    }
    let limited = get_json(&original.app, TIMELINE, "limited").await;
    assert_eq!(limited["spans"].as_array().unwrap().len(), 4);

    // Restore from nothing but the object store.
    let restored = fixture(root, "work-restored", None).await;
    assert_eq!(restored.store, original.store);
    for (work, label) in [(&original.work, "original"), (&restored.work, "restored")] {
        for dev in ["alice", "bob"] {
            let published = work
                .join("warm")
                .join(format!("{}.db", source(dev).kitchen_id));
            assert!(
                fs::read(&published).unwrap() == fs::read(root.join(format!("{dev}.db"))).unwrap(),
                "{label} {dev} database differs from its source"
            );
        }
    }
    assert_eq!(views(&restored.app).await, before);

    // Restoring again over the same store is idempotent for both histories.
    assert_eq!(restored.engine.sync_once().await.unwrap(), 0);
    assert_eq!(views(&restored.app).await, before);
    assert_eq!(
        restored
            .engine
            .metrics
            .ltx_applied_total
            .load(Ordering::Relaxed),
        6
    );
}
