//! End-to-end HTTP, Prometheus `/metrics`, and SSR integration tests for
//! Fleet-Adapted Verified Autonomy in `order-up-server`.

use std::collections::HashMap;
use std::sync::Arc;

use axum::body::Body;
use axum::http::{header, Method, Request, StatusCode};
use http_body_util::BodyExt;
use order_up_board::source::Host;
use order_up_board::units::Units;
use order_up_board::web::Config as BuilderConfig;
use order_up_core::autonomy::VerifiedAutonomyReport;
use order_up_core::config::{Limits, ProjectRegistry};
use order_up_core::format_utc_seconds;
use order_up_db::{OrderUpReadDb, MIGRATOR};
use order_up_server::router::router;
use order_up_server::state::{AppState, AppStateInner, ServerMetrics};
use sqlx::sqlite::SqliteConnectOptions;
use sqlx::ConnectOptions;
use tempfile::TempDir;
use time::macros::datetime;
use tower::ServiceExt;

async fn setup_server() -> (TempDir, AppState) {
    let tmp = TempDir::new().unwrap();
    let now = datetime!(2026-12-17 15:00:00 UTC);
    let now_unix = now.unix_timestamp() as f64;
    let stamp = format_utc_seconds(now - time::Duration::hours(3));

    let db_path = tmp.path().join("runs.sqlite3");
    let mut conn = SqliteConnectOptions::new()
        .filename(&db_path)
        .create_if_missing(true)
        .connect()
        .await
        .unwrap();
    MIGRATOR.run(&mut conn).await.unwrap();

    // Verified first-pass unassisted cross-model run
    sqlx::query(
        "INSERT INTO runs (id, issue_id, identifier, title, instructions, fingerprint, stage, attempt, created, updated, target_id, pr_url)
         VALUES ('run-a', 101, 'LAB-101', 'Autonomy win', '', 'fpa', 'merged', 1, ?, ?, 'order-up', 'https://github.com/tee8z/order-up/pull/42')",
    )
    .bind(&stamp)
    .bind(&stamp)
    .execute(&mut conn)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO coding_sessions (run_id, attempt, session, base, bundle, provider, model, preferences, deadline, coder_family)
         VALUES ('run-a', 1, 'sa', 'base1', '', 'kitchen-claude', 'claude-opus-5-5', '{}', 0, 'anthropic')",
    )
    .execute(&mut conn)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO rounds (run_id, attempt, round, kind, outcome, reviewer_provider, detail)
         VALUES ('run-a', 1, 1, 'full', 'pass', NULL, NULL),
                ('run-a', 1, 1, 'review', 'pass', 'kitchen-codex', '{\"reviewer\":{\"provider\":\"kitchen-codex\",\"model\":\"gpt-5.3-codex\"}}')",
    )
    .execute(&mut conn)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO session_usage (id, target_id, run_id, attempt, role, provider, model, total_tokens, cost_usd, duration_secs, files_changed, insertions, deletions, created_at)
         VALUES ('su-a1', 'order-up', 'run-a', 1, 'implement', 'kitchen-claude', 'claude-opus-5-5', 25000, 0.25, 180.0, 2, 75, 25, ?),
                ('su-a2', 'order-up', 'run-a', 1, 'review', 'kitchen-codex', 'gpt-5.3-codex', 5000, 0.05, 60.0, 0, 0, 0, ?)",
    )
    .bind(&stamp)
    .bind(&stamp)
    .execute(&mut conn)
    .await
    .unwrap();
    drop(conn);

    let projects_path = tmp.path().join("projects.toml");
    std::fs::write(
        &projects_path,
        r#"version = 2

[targets.order-up]
name = "order up"
project = "LAB"
repository = "tee8z/order-up"
branch = "main"
status_context = "kitchen/verification"
deployment = "Manual rollout."
"#,
    )
    .unwrap();

    let builder = Arc::new(BuilderConfig {
        home: tmp.path().to_path_buf(),
        policy: tmp.path().join("missing-policy.toml"),
        units: Units::Fixed {
            states: HashMap::new(),
            memory: HashMap::new(),
        },
        host: Some(Host {
            cores: 8,
            mem_total_gb: 16,
        }),
        now: Some(now_unix),
        allowed_hosts: vec!["order-up.lab.example".to_owned()],
        paseo_url: None,
        paseo_cgroup: None,
    });

    let db = OrderUpReadDb::open(&db_path).await.unwrap();
    let fallback_registry =
        ProjectRegistry::from_toml_str(&std::fs::read_to_string(&projects_path).unwrap()).unwrap();

    let state = AppState::new(AppStateInner {
        db,
        writer: None,
        controller: None,
        api_write_token: None,
        forecasts: None,
        builder,
        logs_dir: None,
        bundled_benchmarks: None,
        projects_file: Some(projects_path),
        fallback_registry,
        limits: Limits::default(),
        live_environments: vec![],
        allowed_hosts: vec!["order-up.lab.example".to_owned()],
        paseo_url: None,
        host_alias: None,
        public_url: None,
        fleet: None,
        fixed_now: Some(now),
        metrics: Arc::new(ServerMetrics::default()),
    });
    (tmp, state)
}

async fn get(state: &AppState, uri: &str) -> (StatusCode, String) {
    let req = Request::builder()
        .method(Method::GET)
        .uri(uri)
        .header(header::HOST, "order-up.lab.example")
        .body(Body::empty())
        .unwrap();
    let resp = router(state.clone()).oneshot(req).await.unwrap();
    let status = resp.status();
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    (status, String::from_utf8(bytes.to_vec()).unwrap())
}

#[tokio::test]
async fn autonomy_api_prometheus_and_ssr_views_render_verified_autonomy() {
    let (_tmp, state) = setup_server().await;

    // 1. JSON API
    let (status, body) = get(&state, "/api/v1/autonomy?window_days=30").await;
    assert_eq!(status, StatusCode::OK, "autonomy body: {body}");
    let report: VerifiedAutonomyReport = serde_json::from_str(&body).unwrap();
    assert_eq!(report.overall.verified_merged_runs, 1);
    assert_eq!(report.overall.merged_prs, 1);
    assert_eq!(report.overall.reported_cost_per_merged_pr_usd, Some(0.30));
    assert_eq!(report.overall.verified_loc, 100);
    assert_eq!(report.overall.verified_autonomy_score, Some(1.0));
    assert_eq!(report.by_repository[0].repository, "tee8z/order-up");
    assert_eq!(report.by_pairing.len(), 1);
    assert!(report.by_pairing[0].cross_model);

    // 2. Prometheus /metrics
    let (status, prom) = get(&state, "/metrics").await;
    assert_eq!(status, StatusCode::OK);
    assert!(prom.contains("order_up_autonomy_score 1.0000"));
    assert!(prom.contains("order_up_autonomy_merged_prs 1"));
    assert!(prom.contains("order_up_autonomy_runs_with_reported_cost 1"));
    assert!(prom.contains("order_up_autonomy_reported_cost_per_merged_pr_usd 0.3000"));
    assert!(prom.contains("order_up_autonomy_first_pass_yield 1.0000"));
    assert!(prom.contains("order_up_autonomy_unassisted_rate 1.0000"));
    assert!(prom.contains("order_up_autonomy_verified_loc_total 100"));
    assert!(prom.contains("order_up_autonomy_target_score{target=\"order-up\"} 1.0000"));

    // 3. SSR views (Orders, Flow, Evals)
    let (status, orders_html) = get(&state, "/").await;
    assert_eq!(status, StatusCode::OK);
    assert!(orders_html.contains("Verified autonomy (30d)"));
    assert!(orders_html.contains("$0.3000 per merged PR"));

    let (status, flow_html) = get(&state, "/flow").await;
    assert_eq!(status, StatusCode::OK);
    assert!(flow_html.contains("Verified autonomy (30d)"));

    let (status, evals_html) = get(&state, "/evals?days=30").await;
    assert_eq!(status, StatusCode::OK);
    assert!(evals_html.contains("Fleet Verified Autonomy"));
    assert!(evals_html.contains("Reported cost per merged PR: $0.3000"));
    assert!(evals_html.contains("Line Cook × Sous Chef pairing matrix"));
    assert!(evals_html.contains("cross-model"));
}

#[tokio::test]
async fn quality_scores_surface_in_autonomy_digest_and_dedicated_api_with_fail_closed_repo_acl() {
    let tmp = TempDir::new().unwrap();
    let now = datetime!(2026-12-17 15:00:00 UTC);
    let now_unix = now.unix_timestamp() as f64;
    let stamp = format_utc_seconds(now - time::Duration::hours(1));

    let db_path = tmp.path().join("runs.sqlite3");
    let mut conn = SqliteConnectOptions::new()
        .filename(&db_path)
        .create_if_missing(true)
        .connect()
        .await
        .unwrap();
    MIGRATOR.run(&mut conn).await.unwrap();

    // Seed two synthetic repositories (`acme/alpha` and `acme/beta`) with runs + quality scores.
    sqlx::query(
        "INSERT INTO runs (id, issue_id, identifier, title, instructions, fingerprint, stage, attempt, created, updated, target_id, pr_url)
         VALUES ('run-alpha', 1, 'ALP-1', 'Alpha win', '', 'fpa', 'merged', 1, ?, ?, 'alpha', 'https://github.com/acme/alpha/pull/10'),
                ('run-beta', 2, 'BET-1', 'Beta win', '', 'fpb', 'merged', 1, ?, ?, 'beta', 'https://github.com/acme/beta/pull/20')",
    )
    .bind(&stamp).bind(&stamp).bind(&stamp).bind(&stamp)
    .execute(&mut conn)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO rounds (run_id, attempt, round, kind, outcome)
         VALUES ('run-alpha', 1, 1, 'full', 'pass'),
                ('run-beta', 1, 1, 'full', 'pass')",
    )
    .execute(&mut conn)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO post_run_quality_scores (
            id, target_id, repository, forge_authority, run_id, attempt, role, source_event,
            scorer_id, scorer_version, status, label, score, passing_score, passed,
            reason, evidence_state, evidence_refs_json, run_stage,
            judge_total_tokens, judge_cost_usd, dispatched, dispatch_utc_day, created_at
         ) VALUES
            ('qs-1', 'alpha', 'acme/alpha', 'github.com', 'run-alpha', 1, 'implement', 'terminal:merged',
             'efficiency', 'v1', 'scored', 'excellent', 1.0, 0.7, 1,
             'Minimal diff', 'complete', '[]', 'merged', 300, 0.01, 1, '2026-12-17', ?),
            ('qs-2', 'alpha', 'acme/alpha', 'github.com', 'run-alpha', 1, 'implement', 'terminal:merged',
             'test_quality', 'v1', 'unavailable', NULL, NULL, 0.7, NULL,
             'judge_timeout', 'partial', '[]', 'merged', NULL, NULL, 1, '2026-12-17', ?),
            ('qs-3', 'beta', 'acme/beta', 'github.com', 'run-beta', 1, 'implement', 'terminal:merged',
             'efficiency', 'v1', 'scored', 'failing', 0.0, 0.7, 0,
             'Hidden repo', 'complete', '[]', 'merged', 500, 0.09, 1, '2026-12-17', ?)",
    )
    .bind(&stamp)
    .bind(&stamp)
    .bind(&stamp)
    .execute(&mut conn)
    .await
    .unwrap();
    drop(conn);

    let projects_path = tmp.path().join("projects.toml");
    std::fs::write(
        &projects_path,
        r#"version = 2

[targets.alpha]
name = "Alpha"
project = "ALP"
repository = "acme/alpha"
branch = "main"
deployment = "Manual."

[targets.beta]
name = "Beta"
project = "BET"
repository = "acme/beta"
branch = "main"
deployment = "Manual."
"#,
    )
    .unwrap();
    let builder = Arc::new(BuilderConfig {
        home: tmp.path().to_path_buf(),
        policy: tmp.path().join("missing-policy.toml"),
        units: Units::Fixed {
            states: HashMap::new(),
            memory: HashMap::new(),
        },
        host: Some(Host {
            cores: 8,
            mem_total_gb: 16,
        }),
        now: Some(now_unix),
        allowed_hosts: vec!["order-up.lab.example".to_owned()],
        paseo_url: None,
        paseo_cgroup: None,
    });
    let read_db = OrderUpReadDb::open(&db_path).await.unwrap();
    let fallback_registry =
        ProjectRegistry::from_toml_str(&std::fs::read_to_string(&projects_path).unwrap()).unwrap();
    let state = AppState::new(AppStateInner {
        db: read_db,
        writer: None,
        controller: None,
        api_write_token: None,
        forecasts: None,
        builder,
        logs_dir: None,
        bundled_benchmarks: None,
        projects_file: Some(projects_path),
        fallback_registry,
        limits: Limits::default(),
        live_environments: vec![],
        allowed_hosts: vec!["order-up.lab.example".to_owned()],
        paseo_url: None,
        host_alias: Some("test-host".to_owned()),
        public_url: None,
        fleet: None,
        fixed_now: Some(now),
        metrics: Arc::new(ServerMetrics::default()),
    });

    // 1. /api/v1/autonomy?repos=acme/alpha restricts BOTH autonomy totals/breakdowns AND quality_scores.
    let (status, body) = get(&state, "/api/v1/autonomy?window_days=30&repos=acme/alpha").await;
    assert_eq!(status, StatusCode::OK, "autonomy body: {body}");
    let report: VerifiedAutonomyReport = serde_json::from_str(&body).unwrap();
    assert_eq!(report.overall.terminal_runs, 1);
    assert_eq!(report.overall.verified_merged_runs, 1);
    assert_eq!(report.by_repository.len(), 1);
    assert_eq!(report.by_repository[0].repository, "acme/alpha");
    assert!(
        !body.contains("acme/beta"),
        "denied repo leaked in autonomy body: {body}"
    );
    let qs = report.quality_scores.expect("quality_scores populated");
    assert_eq!(qs.scored_count, 1);
    assert_eq!(qs.passed_count, 1);
    assert_eq!(qs.failed_count, 0);
    assert_eq!(qs.unavailable_count, 1);
    assert_eq!(qs.pass_rate, Some(1.0));

    // 2. /api/v1/autonomy?repos= (empty allowlist) fails closed across totals, breakdowns, and quality_scores.
    let (status, body) = get(&state, "/api/v1/autonomy?window_days=30&repos=").await;
    assert_eq!(status, StatusCode::OK, "empty repos body: {body}");
    let empty_report: VerifiedAutonomyReport = serde_json::from_str(&body).unwrap();
    assert_eq!(empty_report.overall.terminal_runs, 0);
    assert!(empty_report.by_repository.is_empty());
    assert!(empty_report.quality_scores.is_none());
    assert!(!body.contains("acme/alpha") && !body.contains("acme/beta"));

    // 3. /api/v1/autonomy?repos=acme/alpha&target=beta intersects grant with target -> empty, no beta repo name leaked.
    let (status, body) = get(
        &state,
        "/api/v1/autonomy?window_days=30&repos=acme/alpha&target=beta",
    )
    .await;
    assert_eq!(status, StatusCode::OK, "denied target body: {body}");
    let denied_report: VerifiedAutonomyReport = serde_json::from_str(&body).unwrap();
    assert_eq!(denied_report.overall.terminal_runs, 0);
    assert!(denied_report.repository_filter.is_none());
    assert!(denied_report.by_repository.is_empty());
    assert!(denied_report.quality_scores.is_none());
    assert!(
        !body.contains("acme/beta"),
        "denied target repo leaked: {body}"
    );

    // 4. /api/v1/digest enforces fail-closed repos filter on quality_scores too.
    let (status, body) = get(&state, "/api/v1/digest?hours=24&repos=acme/alpha").await;
    assert_eq!(status, StatusCode::OK, "digest body: {body}");
    let digest: order_up_core::digest::ActivityDigest = serde_json::from_str(&body).unwrap();
    let dqs = digest.quality_scores.expect("digest quality_scores");
    assert_eq!(dqs.scored_count, 1);
    assert_eq!(dqs.unavailable_count, 1);
    assert_eq!(dqs.by_target.len(), 1);
    assert_eq!(dqs.by_target[0].repository, "acme/alpha");

    // 5. /api/v1/quality-scores enforces repos ACL and keeps summary & list strictly aligned under filters.
    let (status, body) = get(
        &state,
        "/api/v1/quality-scores?days=30&repos=acme/alpha&scorer_id=efficiency&status=scored",
    )
    .await;
    assert_eq!(status, StatusCode::OK, "quality-scores body: {body}");
    let parsed: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(parsed["scores"].as_array().unwrap().len(), 1);
    assert_eq!(parsed["summary"]["total_evaluated"], 1);
    assert_eq!(parsed["summary"]["scored_count"], 1);
    assert_eq!(parsed["summary"]["unavailable_count"], 0);

    let (bad_status, _) = get(&state, "/api/v1/quality-scores?status=bogus").await;
    assert_eq!(bad_status, StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn autonomy_preserves_authorized_scores_for_pr_open_only_target_and_blocks_denied_repo() {
    let tmp = TempDir::new().unwrap();
    let db_path = tmp.path().join("runs.sqlite3");
    let now = datetime!(2026-12-17 15:00:00 UTC);
    let now_unix = now.unix_timestamp() as f64;
    let stamp = format_utc_seconds(now - time::Duration::hours(2));

    let mut conn = SqliteConnectOptions::new()
        .filename(&db_path)
        .create_if_missing(true)
        .connect()
        .await
        .unwrap();
    MIGRATOR.run(&mut conn).await.unwrap();

    // Target `gamma` has ONLY a `pr_open` run (excluded from autonomy terminal runs)
    // plus one authorized Scored post-run quality score for that `pr_open` run.
    sqlx::query(
        "INSERT INTO runs (id, issue_id, identifier, title, instructions, fingerprint, stage, attempt, created, updated, target_id)
         VALUES ('run-gamma-pr', 301, 'GAM-1', 'Open PR work', '', 'fp-gamma', 'pr_open', 1, ?, ?, 'gamma')",
    )
    .bind(&stamp)
    .bind(&stamp)
    .execute(&mut conn)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO post_run_quality_scores (
            id, target_id, repository, forge_authority, run_id, attempt, role, source_event,
            scorer_id, scorer_version, status, label, score, passing_score, passed,
            reason, evidence_state, evidence_refs_json, run_stage,
            judge_provider, judge_model, created_at
         ) VALUES (
            'qs-gamma-1', 'gamma', 'acme/gamma', 'github.com', 'run-gamma-pr', 1, 'implement', 'terminal:pr_open',
            'efficiency', 'v1', 'scored', 'excellent', 1.0, 0.7, 1,
            'Focused PR diff', 'complete', '[]', 'pr_open',
            'codex', 'gpt-5.4-mini', ?
         )",
    )
    .bind(&stamp)
    .execute(&mut conn)
    .await
    .unwrap();
    drop(conn);

    let projects_path = tmp.path().join("projects.toml");
    std::fs::write(
        &projects_path,
        r#"version = 2

[targets.gamma]
name = "Gamma"
project = "GAM"
repository = "acme/gamma"
branch = "main"
deployment = "Manual."

[targets.delta]
name = "Delta"
project = "DEL"
repository = "acme/delta"
branch = "main"
deployment = "Manual."
"#,
    )
    .unwrap();
    let builder = Arc::new(BuilderConfig {
        home: tmp.path().to_path_buf(),
        policy: tmp.path().join("missing-policy.toml"),
        units: Units::Fixed {
            states: HashMap::new(),
            memory: HashMap::new(),
        },
        host: Some(Host {
            cores: 8,
            mem_total_gb: 16,
        }),
        now: Some(now_unix),
        allowed_hosts: vec!["order-up.lab.example".to_owned()],
        paseo_url: None,
        paseo_cgroup: None,
    });
    let read_db = OrderUpReadDb::open(&db_path).await.unwrap();
    let fallback_registry =
        ProjectRegistry::from_toml_str(&std::fs::read_to_string(&projects_path).unwrap()).unwrap();
    let state = AppState::new(AppStateInner {
        db: read_db,
        writer: None,
        controller: None,
        api_write_token: None,
        forecasts: None,
        builder,
        logs_dir: None,
        bundled_benchmarks: None,
        projects_file: Some(projects_path),
        fallback_registry,
        limits: Limits::default(),
        live_environments: vec![],
        allowed_hosts: vec!["order-up.lab.example".to_owned()],
        paseo_url: None,
        host_alias: Some("test-host".to_owned()),
        public_url: None,
        fleet: None,
        fixed_now: Some(now),
        metrics: Arc::new(ServerMetrics::default()),
    });

    // Allowed repo sees 0 qualifying autonomy runs AND 1 scored quality score.
    let (status, body) = get(&state, "/api/v1/autonomy?window_days=30&repos=acme/gamma").await;
    assert_eq!(status, StatusCode::OK, "allowed body: {body}");
    let allowed_report: VerifiedAutonomyReport = serde_json::from_str(&body).unwrap();
    assert_eq!(allowed_report.overall.terminal_runs, 0);
    let qs = allowed_report
        .quality_scores
        .expect("quality_scores must populate even when qualifying autonomy runs == 0");
    assert_eq!(qs.scored_count, 1);
    assert_eq!(qs.passed_count, 1);
    assert_eq!(qs.by_target.len(), 1);
    assert_eq!(qs.by_target[0].repository, "acme/gamma");

    // Denied repo sees 0 autonomy runs AND no quality_scores.
    let (status, body) = get(&state, "/api/v1/autonomy?window_days=30&repos=acme/delta").await;
    assert_eq!(status, StatusCode::OK, "denied body: {body}");
    let denied_report: VerifiedAutonomyReport = serde_json::from_str(&body).unwrap();
    assert_eq!(denied_report.overall.terminal_runs, 0);
    assert!(denied_report.quality_scores.is_none());
    assert!(!body.contains("acme/gamma"));
}

#[tokio::test]
async fn same_slug_forge_reassignment_isolates_persisted_scores_across_quality_scores_digest_and_autonomy(
) {
    let tmp = TempDir::new().unwrap();
    let now = datetime!(2026-12-17 15:00:00 UTC);
    let now_unix = now.unix_timestamp() as f64;
    let stamp_gh = format_utc_seconds(now - time::Duration::hours(2));
    let stamp_gl = format_utc_seconds(now - time::Duration::hours(1));

    let db_path = tmp.path().join("runs.sqlite3");
    let mut conn = SqliteConnectOptions::new()
        .filename(&db_path)
        .create_if_missing(true)
        .connect()
        .await
        .unwrap();
    MIGRATOR.run(&mut conn).await.unwrap();

    // 1. Seed a historical GitHub run + an unprovenanced legacy run + a GitLab run on
    //    the same target `beta` (`acme/beta`), plus persisted GitHub & GitLab scores.
    sqlx::query(
        "INSERT INTO runs (id, issue_id, identifier, title, instructions, fingerprint, stage, attempt, created, updated, target_id, pr_url)
         VALUES ('run-beta-gh', 10, 'BET-10', 'GitHub run', '', 'fp-gh', 'merged', 1, ?, ?, 'beta', 'https://github.com/acme/beta/pull/10'),
                ('run-beta-unprov', 12, 'BET-12', 'Unprovenanced run', '', 'fp-unprov', 'failed', 1, ?, ?, 'beta', NULL),
                ('run-beta-gl', 11, 'BET-11', 'GitLab run', '', 'fp-gl', 'merged', 1, ?, ?, 'beta', 'https://gitlab.example.com/acme/beta/-/merge_requests/11')",
    )
    .bind(&stamp_gh)
    .bind(&stamp_gh)
    .bind(&stamp_gh)
    .bind(&stamp_gh)
    .bind(&stamp_gl)
    .bind(&stamp_gl)
    .execute(&mut conn)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO run_provenance (run_id, target_id, repository, forge_authority, created_at)
         VALUES ('run-beta-gh', 'beta', 'acme/beta', 'github.com', ?),
                ('run-beta-gl', 'beta', 'acme/beta', 'gitlab.example.com', ?)",
    )
    .bind(&stamp_gh)
    .bind(&stamp_gl)
    .execute(&mut conn)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO rounds (run_id, attempt, round, kind, outcome)
         VALUES ('run-beta-gh', 1, 1, 'full', 'pass'),
                ('run-beta-gl', 1, 1, 'full', 'pass')",
    )
    .execute(&mut conn)
    .await
    .unwrap();
    // Attach a distinct same-slug GitHub PR URL as secondary merge evidence on the GitLab
    // run via `delivery_events` and `land_queue`: only the GitLab MR may contribute to
    // `merged_prs`, never the cross-forge GitHub PR URL.
    sqlx::query(
        "INSERT INTO delivery_events (run_id, attempt, stage, stamp, pr_url)
         VALUES ('run-beta-gl', 1, 'merged', ?, 'https://github.com/acme/beta/pull/999')",
    )
    .bind(&stamp_gl)
    .execute(&mut conn)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO land_queue (
            repository, target_id, pr_number, pr_url, branch, base_branch, queued_head,
            run_id, state, queued_at, updated_at
         ) VALUES (
            'acme/beta', 'beta', 998, 'https://github.com/acme/beta/pull/998', 'b', 'main',
            'deadbeef', 'run-beta-gl', 'merged', ?, ?
         )",
    )
    .bind(&stamp_gl)
    .bind(&stamp_gl)
    .execute(&mut conn)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO post_run_quality_scores (
            id, target_id, repository, forge_authority, run_id, attempt, role, source_event,
            scorer_id, scorer_version, status, label, score, passing_score, passed,
            reason, evidence_state, evidence_refs_json, run_stage,
            judge_total_tokens, judge_cost_usd, dispatched, dispatch_utc_day, created_at
         ) VALUES
            ('qs-beta-gh', 'beta', 'acme/beta', 'github.com', 'run-beta-gh', 1, 'implement', 'terminal:merged',
             'efficiency', 'v1', 'scored', 'poor', 0.2, 0.7, 0,
             'github-only-secret-reason', 'complete',
             '[{\"kind\":\"pr\",\"ref_id\":\"https://github.com/acme/beta/pull/10\"}]',
             'merged', 400, 0.04, 1, '2026-12-17', ?),
            ('qs-beta-gl', 'beta', 'acme/beta', 'gitlab.example.com', 'run-beta-gl', 1, 'implement', 'terminal:merged',
             'efficiency', 'v1', 'scored', 'excellent', 1.0, 0.7, 1,
             'gitlab-only-verified-reason', 'complete',
             '[{\"kind\":\"pr\",\"ref_id\":\"https://gitlab.example.com/acme/beta/-/merge_requests/11\"}]',
             'merged', 250, 0.02, 1, '2026-12-17', ?)",
    )
    .bind(&stamp_gh)
    .bind(&stamp_gl)
    .execute(&mut conn)
    .await
    .unwrap();
    drop(conn);

    // 2. Remap target `beta` in `projects.toml` to GitLab under the SAME slug `acme/beta`.
    let projects_path = tmp.path().join("projects.toml");
    std::fs::write(
        &projects_path,
        r#"version = 2

[targets.beta]
name = "Beta"
project = "BET"
repository = "acme/beta"
branch = "main"
deployment = "Manual."
land = "fast-forward"
remote = "https://gitlab.example.com/acme/beta.git"
"#,
    )
    .unwrap();

    let make_state = |projects_file: std::path::PathBuf| {
        let builder = Arc::new(BuilderConfig {
            home: tmp.path().to_path_buf(),
            policy: tmp.path().join("missing-policy.toml"),
            units: Units::Fixed {
                states: HashMap::new(),
                memory: HashMap::new(),
            },
            host: Some(Host {
                cores: 8,
                mem_total_gb: 16,
            }),
            now: Some(now_unix),
            allowed_hosts: vec!["order-up.lab.example".to_owned()],
            paseo_url: None,
            paseo_cgroup: None,
        });
        let fallback_registry =
            ProjectRegistry::from_toml_str(&std::fs::read_to_string(&projects_file).unwrap())
                .unwrap();
        (builder, fallback_registry)
    };
    let read_db = OrderUpReadDb::open(&db_path).await.unwrap();
    let (builder, fallback_registry) = make_state(projects_path.clone());
    let state = AppState::new(AppStateInner {
        db: read_db,
        writer: None,
        controller: None,
        api_write_token: None,
        forecasts: None,
        builder,
        logs_dir: None,
        bundled_benchmarks: None,
        projects_file: Some(projects_path.clone()),
        fallback_registry,
        limits: Limits::default(),
        live_environments: vec![],
        allowed_hosts: vec!["order-up.lab.example".to_owned()],
        paseo_url: None,
        host_alias: Some("test-host".to_owned()),
        public_url: None,
        fleet: None,
        fixed_now: Some(now),
        metrics: Arc::new(ServerMetrics::default()),
    });

    // 3. Both bare `?repos=acme/beta` (resolved to GitLab via remapped registry) AND
    //    explicit `?repos=gitlab.example.com/acme/beta` must return ONLY the GitLab row
    //    and its contribution across `/quality-scores`, `/digest`, and `/autonomy`.
    for repo_param in ["acme/beta", "gitlab.example.com/acme/beta"] {
        let (status, body) = get(
            &state,
            &format!("/api/v1/quality-scores?days=30&repos={repo_param}"),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "quality-scores body: {body}");
        assert!(
            !body.contains("github-only-secret-reason")
                && !body.contains("github.com/acme/beta/pull/10"),
            "GitHub score leaked into GitLab-scoped /quality-scores ({repo_param}): {body}"
        );
        let parsed: serde_json::Value = serde_json::from_str(&body).unwrap();
        let scores = parsed["scores"].as_array().unwrap();
        assert_eq!(scores.len(), 1);
        assert_eq!(scores[0]["id"], "qs-beta-gl");
        assert_eq!(scores[0]["forge_authority"], "gitlab.example.com");
        assert_eq!(parsed["summary"]["scored_count"], 1);
        assert_eq!(parsed["summary"]["passed_count"], 1);
        assert_eq!(parsed["summary"]["failed_count"], 0);
        assert_eq!(parsed["summary"]["pass_rate"], 1.0);
        assert_eq!(parsed["summary"]["judge_total_tokens"], 250);

        let (status, digest_body) = get(
            &state,
            &format!("/api/v1/digest?hours=24&repos={repo_param}"),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "digest body: {digest_body}");
        assert!(
            !digest_body.contains("run-beta-gh")
                && !digest_body.contains("GitHub run")
                && !digest_body.contains("github.com/acme/beta/pull/10")
                && !digest_body.contains("run-beta-unprov"),
            "GitHub or unprovenanced run leaked into GitLab-scoped /digest ({repo_param}): {digest_body}"
        );
        let digest_json: serde_json::Value = serde_json::from_str(&digest_body).unwrap();
        let digest_items = digest_json["items"].as_array().unwrap();
        assert_eq!(digest_items.len(), 1);
        assert_eq!(digest_items[0]["run_id"], "run-beta-gl");
        assert_eq!(digest_json["stage_counts"]["merged"], 1);
        assert!(digest_json["stage_counts"].get("failed").is_none());
        assert_eq!(digest_json["window_summary"]["merged"], 1);
        assert_eq!(digest_json["window_summary"]["failed"], 0);
        assert_eq!(digest_json["quality_scores"]["scored_count"], 1);
        assert_eq!(digest_json["quality_scores"]["passed_count"], 1);
        assert_eq!(digest_json["quality_scores"]["failed_count"], 0);
        assert_eq!(digest_json["quality_scores"]["pass_rate"], 1.0);
        assert_eq!(digest_json["quality_scores"]["judge_total_tokens"], 250);

        let (status, auto_body) = get(
            &state,
            &format!("/api/v1/autonomy?window_days=30&repos={repo_param}"),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "autonomy body: {auto_body}");
        let auto_report: VerifiedAutonomyReport = serde_json::from_str(&auto_body).unwrap();
        assert_eq!(
            auto_report.overall.terminal_runs, 1,
            "GitLab-scoped /autonomy must count ONLY the post-remap GitLab run ({repo_param})"
        );
        assert_eq!(auto_report.overall.verified_merged_runs, 1);
        assert_eq!(
            auto_report.overall.merged_prs, 1,
            "only the GitLab MR must contribute to merged_prs, ignoring secondary cross-forge GitHub PRs ({repo_param})"
        );
        assert_eq!(auto_report.by_repository.len(), 1);
        assert_eq!(auto_report.by_repository[0].repository, "acme/beta");
        assert_eq!(auto_report.by_repository[0].metrics.terminal_runs, 1);
        assert_eq!(auto_report.by_repository[0].metrics.verified_merged_runs, 1);
        assert_eq!(auto_report.by_repository[0].metrics.merged_prs, 1);
        let auto_qs = auto_report
            .quality_scores
            .expect("GitLab quality_scores must be present on /autonomy");
        assert_eq!(auto_qs.scored_count, 1);
        assert_eq!(auto_qs.passed_count, 1);
        assert_eq!(auto_qs.failed_count, 0);
        assert_eq!(auto_qs.pass_rate, Some(1.0));
        assert_eq!(auto_qs.judge_total_tokens, 250);
    }

    // 3b. Combining an explicit historical GitHub grant with `target=beta` AFTER `beta`
    //     moved to GitLab must STILL return the old GitHub run and score while excluding
    //     the new GitLab run and score.
    let (status, gh_target_body) = get(
        &state,
        "/api/v1/autonomy?window_days=30&repos=github.com/acme/beta&target=beta",
    )
    .await;
    assert_eq!(
        status,
        StatusCode::OK,
        "github+target body: {gh_target_body}"
    );
    let gh_report: VerifiedAutonomyReport = serde_json::from_str(&gh_target_body).unwrap();
    assert_eq!(
        gh_report.overall.terminal_runs, 1,
        "explicit GitHub grant + target=beta must still return the historical GitHub run"
    );
    assert_eq!(gh_report.overall.verified_merged_runs, 1);
    assert_eq!(gh_report.overall.merged_prs, 1);
    let gh_qs = gh_report.quality_scores.expect(
        "historical GitHub score must remain visible under repos=github.com/acme/beta&target=beta",
    );
    assert_eq!(gh_qs.scored_count, 1);
    assert_eq!(gh_qs.passed_count, 0);
    assert_eq!(gh_qs.failed_count, 1);
    assert_eq!(gh_qs.judge_total_tokens, 400);

    // 4. Ambiguous bare slug: when two active targets share `acme/beta` across GitHub
    //    and GitLab, a bare `?repos=acme/beta` grant must FAIL CLOSED across all three
    //    endpoints, while an explicit `?repos=gitlab.example.com/acme/beta` succeeds.
    let ambiguous_toml = r#"version = 2

[targets.beta]
name = "Beta GitLab"
project = "BET"
repository = "acme/beta"
branch = "main"
deployment = "Manual."
land = "fast-forward"
remote = "https://gitlab.example.com/acme/beta.git"

[targets.beta-gh]
name = "Beta GitHub"
project = "BGH"
repository = "acme/beta"
branch = "main"
deployment = "Manual."
"#;
    assert!(
        ProjectRegistry::from_toml_str(ambiguous_toml).is_ok(),
        "ambiguous multi-forge projects.toml fixture must parse cleanly"
    );
    std::fs::write(&projects_path, ambiguous_toml).unwrap();

    let (status, body) = get(&state, "/api/v1/quality-scores?days=30&repos=acme/beta").await;
    assert_eq!(status, StatusCode::OK);
    let parsed: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert!(parsed["scores"].as_array().unwrap().is_empty());
    assert!(parsed.get("summary").is_none() || parsed["summary"].is_null());

    let (status, digest_body) = get(&state, "/api/v1/digest?hours=24&repos=acme/beta").await;
    assert_eq!(status, StatusCode::OK);
    let digest_json: serde_json::Value = serde_json::from_str(&digest_body).unwrap();
    assert!(digest_json["items"].as_array().unwrap().is_empty());
    assert!(digest_json.get("quality_scores").is_none() || digest_json["quality_scores"].is_null());

    let (status, auto_body) = get(&state, "/api/v1/autonomy?window_days=30&repos=acme/beta").await;
    assert_eq!(status, StatusCode::OK);
    let auto_report: VerifiedAutonomyReport = serde_json::from_str(&auto_body).unwrap();
    assert_eq!(auto_report.overall.terminal_runs, 0);
    assert!(auto_report.quality_scores.is_none());

    // Explicit forge-qualified grant still resolves unambiguously to GitLab only across
    // `/quality-scores`, `/digest` (items & counts), and `/autonomy` (totals & scores).
    let (status, body) = get(
        &state,
        "/api/v1/quality-scores?days=30&repos=gitlab.example.com/acme/beta",
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let parsed: serde_json::Value = serde_json::from_str(&body).unwrap();
    let scores = parsed["scores"].as_array().unwrap();
    assert_eq!(scores.len(), 1);
    assert_eq!(scores[0]["id"], "qs-beta-gl");

    let (status, digest_body) = get(
        &state,
        "/api/v1/digest?hours=24&repos=gitlab.example.com/acme/beta",
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert!(
        !digest_body.contains("run-beta-gh")
            && !digest_body.contains("GitHub run")
            && !digest_body.contains("github.com/acme/beta/pull/10"),
        "GitHub activity leaked into explicit GitLab-scoped /digest with dual targets: {digest_body}"
    );
    let digest_json: serde_json::Value = serde_json::from_str(&digest_body).unwrap();
    let digest_items = digest_json["items"].as_array().unwrap();
    assert_eq!(digest_items.len(), 1);
    assert_eq!(digest_items[0]["run_id"], "run-beta-gl");
    assert_eq!(digest_json["stage_counts"]["merged"], 1);
    assert_eq!(digest_json["window_summary"]["merged"], 1);

    let (status, auto_body) = get(
        &state,
        "/api/v1/autonomy?window_days=30&repos=gitlab.example.com/acme/beta",
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let auto_report: VerifiedAutonomyReport = serde_json::from_str(&auto_body).unwrap();
    assert_eq!(auto_report.overall.terminal_runs, 1);
    assert_eq!(auto_report.overall.verified_merged_runs, 1);
    assert_eq!(auto_report.overall.merged_prs, 1);
    assert_eq!(auto_report.quality_scores.unwrap().scored_count, 1);
}

#[tokio::test]
async fn narrow_scoped_autonomy_reads_only_candidate_provenance_and_unscoped_digest_skips_provenance(
) {
    let tmp = TempDir::new().unwrap();
    let now = datetime!(2026-12-17 15:00:00 UTC);
    let now_unix = now.unix_timestamp() as f64;
    let old_stamp = format_utc_seconds(now - time::Duration::days(60));
    let recent_stamp = format_utc_seconds(now - time::Duration::hours(1));

    let db_path = tmp.path().join("runs.sqlite3");
    let mut conn = SqliteConnectOptions::new()
        .filename(&db_path)
        .create_if_missing(true)
        .connect()
        .await
        .unwrap();
    MIGRATOR.run(&mut conn).await.unwrap();

    // 1. Seed 200 out-of-window historical runs (60 days old) whose `run_provenance.forge_authority`
    //    contains invalid UTF-8 BLOB `X'FF'`: any full-table scan of `run_provenance` into
    //    Rust `String` will immediately fail.
    for idx in 1..=200 {
        let run_id = format!("run-old-{idx:03}");
        sqlx::query(
            "INSERT INTO runs (id, issue_id, identifier, title, instructions, fingerprint, stage, attempt, created, updated, target_id)
             VALUES (?, ?, ?, 'Old run', '', ?, 'merged', 1, ?, ?, 'beta')",
        )
        .bind(&run_id)
        .bind(5000 + idx)
        .bind(format!("OLD-{idx}"))
        .bind(format!("fp-old-{idx}"))
        .bind(&old_stamp)
        .bind(&old_stamp)
        .execute(&mut conn)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO run_provenance (run_id, target_id, repository, forge_authority, created_at)
             VALUES (?, 'beta', 'acme/beta', X'FF', ?)",
        )
        .bind(&run_id)
        .bind(&old_stamp)
        .execute(&mut conn)
        .await
        .unwrap();
    }

    // 2. Seed 1 recent in-window GitLab run with valid UTF-8 provenance.
    sqlx::query(
        "INSERT INTO runs (id, issue_id, identifier, title, instructions, fingerprint, stage, attempt, created, updated, target_id, pr_url)
         VALUES ('run-recent-gl', 6001, 'NEW-1', 'Recent GitLab run', '', 'fp-recent-gl', 'merged', 1, ?, ?, 'beta', 'https://gitlab.example.com/acme/beta/-/merge_requests/1')",
    )
    .bind(&recent_stamp)
    .bind(&recent_stamp)
    .execute(&mut conn)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO run_provenance (run_id, target_id, repository, forge_authority, created_at)
         VALUES ('run-recent-gl', 'beta', 'acme/beta', 'gitlab.example.com', ?)",
    )
    .bind(&recent_stamp)
    .execute(&mut conn)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO rounds (run_id, attempt, round, kind, outcome)
         VALUES ('run-recent-gl', 1, 1, 'full', 'pass')",
    )
    .execute(&mut conn)
    .await
    .unwrap();

    // Verify SQLite uses the `run_provenance` primary-key index (per-candidate SEARCH, not SCAN).
    let plan_rows: Vec<(i64, i64, i64, String)> = sqlx::query_as(
        "EXPLAIN QUERY PLAN
         SELECT r.id, rp.repository, rp.forge_authority
         FROM runs r
         LEFT JOIN run_provenance rp ON rp.run_id = r.id
         WHERE r.updated >= ?
           AND r.stage IN ('merged', 'done', 'closed', 'failed', 'interrupted', 'cancelled')
           AND (? IS NULL OR r.target_id = ?)",
    )
    .bind(&recent_stamp)
    .bind(Some("beta"))
    .bind(Some("beta"))
    .fetch_all(&mut conn)
    .await
    .unwrap();
    let plan_text = plan_rows
        .iter()
        .map(|(_, _, _, detail)| detail.as_str())
        .collect::<Vec<_>>()
        .join("\n");
    assert!(
        plan_text.contains("SEARCH rp USING INDEX") && !plan_text.contains("SCAN rp"),
        "expected per-candidate PK lookup on run_provenance, got:\n{plan_text}"
    );
    drop(conn);

    let projects_path = tmp.path().join("projects.toml");
    std::fs::write(
        &projects_path,
        r#"version = 2

[targets.beta]
name = "Beta"
project = "BET"
repository = "acme/beta"
branch = "main"
deployment = "Manual."
land = "fast-forward"
remote = "https://gitlab.example.com/acme/beta.git"
"#,
    )
    .unwrap();
    let builder = Arc::new(BuilderConfig {
        home: tmp.path().to_path_buf(),
        policy: tmp.path().join("missing-policy.toml"),
        units: Units::Fixed {
            states: HashMap::new(),
            memory: HashMap::new(),
        },
        host: Some(Host {
            cores: 8,
            mem_total_gb: 16,
        }),
        now: Some(now_unix),
        allowed_hosts: vec!["order-up.lab.example".to_owned()],
        paseo_url: None,
        paseo_cgroup: None,
    });
    let read_db = OrderUpReadDb::open(&db_path).await.unwrap();
    let fallback_registry =
        ProjectRegistry::from_toml_str(&std::fs::read_to_string(&projects_path).unwrap()).unwrap();
    let state = AppState::new(AppStateInner {
        db: read_db,
        writer: None,
        controller: None,
        api_write_token: None,
        forecasts: None,
        builder,
        logs_dir: None,
        bundled_benchmarks: None,
        projects_file: Some(projects_path),
        fallback_registry,
        limits: Limits::default(),
        live_environments: vec![],
        allowed_hosts: vec!["order-up.lab.example".to_owned()],
        paseo_url: None,
        host_alias: Some("test-host".to_owned()),
        public_url: None,
        fleet: None,
        fixed_now: Some(now),
        metrics: Arc::new(ServerMetrics::default()),
    });

    // Narrow 1-day scoped autonomy succeeds without touching any of the 200 poisoned
    // out-of-window `run_provenance` rows.
    let (status, body) = get(
        &state,
        "/api/v1/autonomy?window_days=1&target=beta&repos=gitlab.example.com/acme/beta",
    )
    .await;
    assert_eq!(
        status,
        StatusCode::OK,
        "narrow scoped autonomy failed: {body}"
    );
    let report: VerifiedAutonomyReport = serde_json::from_str(&body).unwrap();
    assert_eq!(report.overall.terminal_runs, 1);
    assert_eq!(report.overall.verified_merged_runs, 1);
    assert_eq!(report.overall.merged_prs, 1);

    // Narrow 24h scoped digest ALSO succeeds without touching any of the 200 poisoned
    // out-of-window `run_provenance` rows.
    let (status, scoped_digest) = get(
        &state,
        "/api/v1/digest?hours=24&repos=gitlab.example.com/acme/beta",
    )
    .await;
    assert_eq!(
        status,
        StatusCode::OK,
        "narrow scoped digest failed: {scoped_digest}"
    );
    let scoped_json: serde_json::Value = serde_json::from_str(&scoped_digest).unwrap();
    assert_eq!(scoped_json["items"].as_array().unwrap().len(), 1);
    assert_eq!(scoped_json["items"][0]["run_id"], "run-recent-gl");

    // Replace `run_provenance` with a broken schema lacking expected columns: an unscoped
    // `/api/v1/digest` MUST still succeed (proving it issues zero `run_provenance` query).
    let mut conn2 = SqliteConnectOptions::new()
        .filename(&db_path)
        .connect()
        .await
        .unwrap();
    sqlx::query("DROP TABLE run_provenance")
        .execute(&mut conn2)
        .await
        .unwrap();
    sqlx::query("CREATE TABLE run_provenance (broken INT)")
        .execute(&mut conn2)
        .await
        .unwrap();
    drop(conn2);

    let (status, unscoped_digest) = get(&state, "/api/v1/digest?hours=24").await;
    assert_eq!(
        status,
        StatusCode::OK,
        "unscoped /api/v1/digest must not query run_provenance: {unscoped_digest}"
    );
    let unscoped_json: serde_json::Value = serde_json::from_str(&unscoped_digest).unwrap();
    assert_eq!(unscoped_json["items"].as_array().unwrap().len(), 1);
}

#[tokio::test]
async fn scoped_digest_preserves_old_interrupted_provenance_and_autonomy_validates_secondary_merge_and_scheme_dedup(
) {
    let tmp = TempDir::new().unwrap();
    let now = datetime!(2026-12-17 15:00:00 UTC);
    let now_unix = now.unix_timestamp() as f64;
    let old_stamp = format_utc_seconds(now - time::Duration::days(60));
    let recent_stamp = format_utc_seconds(now - time::Duration::hours(1));

    let db_path = tmp.path().join("runs.sqlite3");
    let mut conn = SqliteConnectOptions::new()
        .filename(&db_path)
        .create_if_missing(true)
        .connect()
        .await
        .unwrap();
    MIGRATOR.run(&mut conn).await.unwrap();

    // 1. Two old (60d) `interrupted` runs with GitHub provenance:
    //    - `run-old-int-gh-noprl`: no PR URL -> must stay visible to GitHub scoped digest.
    //    - `run-old-int-gh-conflict`: conflicting GitLab PR URL -> must stay hidden from GitLab.
    sqlx::query(
        "INSERT INTO runs (id, issue_id, identifier, title, instructions, fingerprint, stage, attempt, created, updated, target_id, pr_url)
         VALUES ('run-old-int-gh-noprl', 7001, 'INT-1', 'Old GitHub interrupted', '', 'fp-int-1', 'interrupted', 1, ?, ?, 'beta', NULL)",
    )
    .bind(&old_stamp)
    .bind(&old_stamp)
    .execute(&mut conn)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO run_provenance (run_id, target_id, repository, forge_authority, created_at)
         VALUES ('run-old-int-gh-noprl', 'beta', 'acme/beta', 'github.com', ?)",
    )
    .bind(&old_stamp)
    .execute(&mut conn)
    .await
    .unwrap();

    sqlx::query(
        "INSERT INTO runs (id, issue_id, identifier, title, instructions, fingerprint, stage, attempt, created, updated, target_id, pr_url)
         VALUES ('run-old-int-gh-conflict', 7002, 'INT-2', 'Old GitHub interrupted conflict', '', 'fp-int-2', 'interrupted', 1, ?, ?, 'beta', 'https://gitlab.example.com/acme/beta/-/merge_requests/999')",
    )
    .bind(&old_stamp)
    .bind(&old_stamp)
    .execute(&mut conn)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO run_provenance (run_id, target_id, repository, forge_authority, created_at)
         VALUES ('run-old-int-gh-conflict', 'beta', 'acme/beta', 'github.com', ?)",
    )
    .bind(&old_stamp)
    .execute(&mut conn)
    .await
    .unwrap();

    // 2. Two non-merged terminal (`closed`) GitLab runs that passed verification, each receiving
    //    ONLY cross-forge GitHub merge evidence (one via `delivery_events`, one via `land_queue`).
    for (idx, run_id) in [(7003_i64, "run-gl-cross-de"), (7004_i64, "run-gl-cross-lq")] {
        sqlx::query(
            "INSERT INTO runs (id, issue_id, identifier, title, instructions, fingerprint, stage, attempt, created, updated, target_id, pr_url)
             VALUES (?, ?, ?, 'Closed verified GitLab run', '', ?, 'closed', 1, ?, ?, 'beta', NULL)",
        )
        .bind(run_id)
        .bind(idx)
        .bind(format!("GL-{idx}"))
        .bind(format!("fp-{run_id}"))
        .bind(&recent_stamp)
        .bind(&recent_stamp)
        .execute(&mut conn)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO run_provenance (run_id, target_id, repository, forge_authority, created_at)
             VALUES (?, 'beta', 'acme/beta', 'gitlab.example.com', ?)",
        )
        .bind(run_id)
        .bind(&recent_stamp)
        .execute(&mut conn)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO rounds (run_id, attempt, round, kind, outcome)
             VALUES (?, 1, 1, 'full', 'pass'), (?, 1, 2, 'review', 'pass')",
        )
        .bind(run_id)
        .bind(run_id)
        .execute(&mut conn)
        .await
        .unwrap();
    }
    sqlx::query(
        "INSERT INTO delivery_events (run_id, attempt, stage, stamp, pr_url)
         VALUES ('run-gl-cross-de', 1, 'merged', ?, 'https://github.com/acme/beta/pull/701')",
    )
    .bind(&recent_stamp)
    .execute(&mut conn)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO land_queue (
            repository, target_id, pr_number, pr_url, branch, base_branch, queued_head,
            run_id, state, queued_at, updated_at
         ) VALUES (
            'acme/beta', 'beta', 702, 'https://github.com/acme/beta/pull/702', 'feat/cross', 'main',
            'deadbeef', 'run-gl-cross-lq', 'merged', ?, ?
         )",
    )
    .bind(&recent_stamp)
    .bind(&recent_stamp)
    .execute(&mut conn)
    .await
    .unwrap();

    let projects_path = tmp.path().join("projects.toml");
    std::fs::write(
        &projects_path,
        r#"version = 2

[targets.beta]
name = "Beta"
project = "BET"
repository = "acme/beta"
branch = "main"
deployment = "Manual."
land = "fast-forward"
remote = "https://gitlab.example.com/acme/beta.git"
"#,
    )
    .unwrap();
    let builder = Arc::new(BuilderConfig {
        home: tmp.path().to_path_buf(),
        policy: tmp.path().join("missing-policy.toml"),
        units: Units::Fixed {
            states: HashMap::new(),
            memory: HashMap::new(),
        },
        host: Some(Host {
            cores: 8,
            mem_total_gb: 16,
        }),
        now: Some(now_unix),
        allowed_hosts: vec!["order-up.lab.example".to_owned()],
        paseo_url: None,
        paseo_cgroup: None,
    });
    let read_db = OrderUpReadDb::open(&db_path).await.unwrap();
    let fallback_registry =
        ProjectRegistry::from_toml_str(&std::fs::read_to_string(&projects_path).unwrap()).unwrap();
    let state = AppState::new(AppStateInner {
        db: read_db,
        writer: None,
        controller: None,
        api_write_token: None,
        forecasts: None,
        builder,
        logs_dir: None,
        bundled_benchmarks: None,
        projects_file: Some(projects_path),
        fallback_registry,
        limits: Limits::default(),
        live_environments: vec![],
        allowed_hosts: vec!["order-up.lab.example".to_owned()],
        paseo_url: None,
        host_alias: Some("test-host".to_owned()),
        public_url: None,
        fleet: None,
        fixed_now: Some(now),
        metrics: Arc::new(ServerMetrics::default()),
    });

    // Check (1): old GitHub `interrupted` run without PR URL remains visible to GitHub,
    // while the conflicting-URL one stays hidden from GitLab (and GitHub).
    let (status, gh_digest) =
        get(&state, "/api/v1/digest?hours=24&repos=github.com/acme/beta").await;
    assert_eq!(status, StatusCode::OK, "gh digest: {gh_digest}");
    let gh_json: serde_json::Value = serde_json::from_str(&gh_digest).unwrap();
    let gh_items = gh_json["items"].as_array().unwrap();
    assert_eq!(
        gh_items.len(),
        1,
        "old interrupted GitHub run must remain visible to GitHub digest: {gh_digest}"
    );
    assert_eq!(gh_items[0]["run_id"], "run-old-int-gh-noprl");

    let (status, gl_digest) = get(
        &state,
        "/api/v1/digest?hours=24&repos=gitlab.example.com/acme/beta",
    )
    .await;
    assert_eq!(status, StatusCode::OK, "gl digest: {gl_digest}");
    assert!(
        !gl_digest.contains("run-old-int-gh-conflict")
            && !gl_digest.contains("run-old-int-gh-noprl"),
        "GitHub interrupted runs must never appear in GitLab digest: {gl_digest}"
    );

    // Check (2a): cross-forge GitHub merge evidence on verified GitLab runs must NOT
    // increase either `verified_merged_runs` or `merged_prs`, whether scoped or unscoped.
    let (status, auto_before) = get(
        &state,
        "/api/v1/autonomy?window_days=30&repos=gitlab.example.com/acme/beta",
    )
    .await;
    assert_eq!(status, StatusCode::OK, "autonomy before: {auto_before}");
    let rep_before: VerifiedAutonomyReport = serde_json::from_str(&auto_before).unwrap();
    assert_eq!(rep_before.overall.terminal_runs, 2);
    assert_eq!(
        rep_before.overall.verified_merged_runs, 0,
        "rejected cross-forge merge evidence must not mark runs as merged"
    );
    assert_eq!(rep_before.overall.merged_prs, 0);

    let (status, unscoped_before) = get(&state, "/api/v1/autonomy?window_days=30").await;
    assert_eq!(
        status,
        StatusCode::OK,
        "unscoped autonomy before: {unscoped_before}"
    );
    let unscoped_rep_before: VerifiedAutonomyReport =
        serde_json::from_str(&unscoped_before).unwrap();
    assert_eq!(
        unscoped_rep_before.overall.terminal_runs,
        rep_before.overall.terminal_runs
    );
    assert_eq!(
        unscoped_rep_before.overall.verified_merged_runs, rep_before.overall.verified_merged_runs,
        "unscoped autonomy must reject cross-forge merge evidence identically to scoped"
    );
    assert_eq!(
        unscoped_rep_before.overall.merged_prs,
        rep_before.overall.merged_prs
    );

    // Check (2b) + (3): add matching GitLab MR evidence (`http://` on `delivery_events` and
    // `https://` on `land_queue`, plus a merged run with `http://` on `runs.pr_url` and
    // `https://` on `delivery_events`). Matching evidence increases both metrics, and HTTP
    // vs HTTPS spelling of the same MR deduplicates to 1 distinct merged PR.
    sqlx::query(
        "INSERT INTO delivery_events (run_id, attempt, stage, stamp, pr_url)
         VALUES ('run-gl-cross-de', 1, 'merged', ?, 'http://gitlab.example.com/acme/beta/-/merge_requests/77')",
    )
    .bind(&recent_stamp)
    .execute(&mut conn)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO land_queue (
            repository, target_id, pr_number, pr_url, branch, base_branch, queued_head,
            run_id, state, queued_at, updated_at
         ) VALUES (
            'acme/beta', 'beta', 77, 'https://gitlab.example.com/acme/beta/-/merge_requests/77', 'feat/match', 'main',
            'cafebabe', 'run-gl-cross-de', 'merged', ?, ?
         )",
    )
    .bind(&recent_stamp)
    .bind(&recent_stamp)
    .execute(&mut conn)
    .await
    .unwrap();

    sqlx::query(
        "INSERT INTO runs (id, issue_id, identifier, title, instructions, fingerprint, stage, attempt, created, updated, target_id, pr_url)
         VALUES ('run-gl-scheme-dedup', 7005, 'GL-7005', 'Scheme dedup MR', '', 'fp-scheme-dedup', 'merged', 1, ?, ?, 'beta', 'http://gitlab.example.com/acme/beta/-/merge_requests/88')",
    )
    .bind(&recent_stamp)
    .bind(&recent_stamp)
    .execute(&mut conn)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO run_provenance (run_id, target_id, repository, forge_authority, created_at)
         VALUES ('run-gl-scheme-dedup', 'beta', 'acme/beta', 'gitlab.example.com', ?)",
    )
    .bind(&recent_stamp)
    .execute(&mut conn)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO rounds (run_id, attempt, round, kind, outcome)
         VALUES ('run-gl-scheme-dedup', 1, 1, 'full', 'pass'), ('run-gl-scheme-dedup', 1, 2, 'review', 'pass')",
    )
    .execute(&mut conn)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO delivery_events (run_id, attempt, stage, stamp, pr_url)
         VALUES ('run-gl-scheme-dedup', 1, 'merged', ?, 'https://gitlab.example.com/acme/beta/-/merge_requests/88')",
    )
    .bind(&recent_stamp)
    .execute(&mut conn)
    .await
    .unwrap();

    let (status, auto_after) = get(
        &state,
        "/api/v1/autonomy?window_days=30&repos=gitlab.example.com/acme/beta",
    )
    .await;
    assert_eq!(status, StatusCode::OK, "autonomy after: {auto_after}");
    let rep_after: VerifiedAutonomyReport = serde_json::from_str(&auto_after).unwrap();
    assert_eq!(rep_after.overall.terminal_runs, 3);
    assert_eq!(
        rep_after.overall.verified_merged_runs, 2,
        "matching GitLab MR must mark run-gl-cross-de merged alongside run-gl-scheme-dedup"
    );
    assert_eq!(
        rep_after.overall.merged_prs, 2,
        "HTTP and HTTPS observations of MR #77 and MR #88 must each count once (total 2)"
    );

    let (status, unscoped_after) = get(&state, "/api/v1/autonomy?window_days=30").await;
    assert_eq!(
        status,
        StatusCode::OK,
        "unscoped autonomy after: {unscoped_after}"
    );
    let unscoped_rep_after: VerifiedAutonomyReport = serde_json::from_str(&unscoped_after).unwrap();
    assert_eq!(
        unscoped_rep_after.overall.terminal_runs,
        rep_after.overall.terminal_runs
    );
    assert_eq!(
        unscoped_rep_after.overall.verified_merged_runs, rep_after.overall.verified_merged_runs,
        "unscoped and scoped autonomy must agree on verified_merged_runs"
    );
    assert_eq!(
        unscoped_rep_after.overall.merged_prs, rep_after.overall.merged_prs,
        "unscoped and scoped autonomy must agree on distinct merged_prs for GitLab MRs"
    );
}
