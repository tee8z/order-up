//! The read-only HTTP surface: the page, its polled fragment, JSON for the Paseo row, and
//! two embedded assets. There is no route that changes anything.

use crate::board::{build, Board, Live};
use crate::health::{self, HealthReport};
use crate::render;
use crate::source::{
    default_priority, read_cgroup_memory, read_events, read_events_days, read_ledger,
    read_paseo_agents, read_paseo_server_id, Host, Ledger,
};
use crate::units::Units;
use axum::extract::{Query, Request, State};
use axum::http::{header, HeaderValue, StatusCode};
use axum::middleware::{self, Next};
use axum::response::sse::{Event as SseEvent, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::{Json, Router};
use order_up_core::capacity::{CapacityBackend, CapacityScope, CapacityView};
use std::collections::HashMap;
use std::convert::Infallible;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::{mpsc, Semaphore};
use tokio_stream::wrappers::ReceiverStream;

/// htmx 4.0.0, the file Demo vendors (`assets/htmx/README.md` gives its source and hash).
pub const HTMX: &[u8] = include_bytes!("../assets/htmx/htmx-4.0.0.min.js");
pub const LIVE_SSE_JS: &[u8] = include_bytes!("../assets/live-sse.js");
pub const CSS: &[u8] = include_bytes!("../assets/board.css");
const MAX_SSE_CLIENTS: usize = 32;
const GIB: f64 = 1024.0 * 1024.0 * 1024.0;
/// Same-origin script, style and requests only; no inline code, no HTTP(S) frames (only `paseo:` launch), no forms.
pub const CSP: &str =
    "default-src 'none'; script-src 'self'; style-src 'self'; connect-src 'self'; \
    img-src 'self'; frame-src paseo:; base-uri 'none'; form-action 'none'; frame-ancestors 'none'";

pub struct Config {
    pub home: PathBuf,
    pub policy: PathBuf,
    pub units: Units,
    /// A fixed host shape, for tests. Otherwise read from `/proc` on each request.
    pub host: Option<Host>,
    /// A fixed time, for tests.
    pub now: Option<f64>,
    /// Host names the board answers to besides loopback, such as its tunnel name.
    pub allowed_hosts: Vec<String>,
    /// Optional Paseo web base URL (e.g. `https://paseo.example.test`) for direct thread links.
    pub paseo_url: Option<String>,
    /// Optional cgroup v2 directory for `paseo.service` memory readings.
    pub paseo_cgroup: Option<PathBuf>,
}

#[derive(Clone)]
struct WebState {
    config: Arc<Config>,
    sse_permits: Arc<Semaphore>,
}

pub fn router(config: Arc<Config>) -> Router {
    let state = WebState {
        config: config.clone(),
        sse_permits: Arc::new(Semaphore::new(MAX_SSE_CLIENTS)),
    };
    Router::new()
        .route("/", get(page))
        .route("/board", get(fragment))
        .route("/events", get(events))
        .route("/api/board.json", get(json))
        .route("/api/health.json", get(health_json))
        .route("/api/events", get(api_events))
        .route("/assets/board.css", get(css))
        .route("/assets/htmx-4.0.0.min.js", get(htmx))
        .route("/assets/live-sse.js", get(live_sse))
        .route("/favicon.ico", get(|| async { StatusCode::NO_CONTENT }))
        .layer(middleware::from_fn_with_state(config, known_host))
        .with_state(state)
}

/// Refuse a request for any other host name. A page that DNS rebinding points at the board
/// sends its own host name, so a browser on this machine cannot read the board for it.
async fn known_host(State(config): State<Arc<Config>>, request: Request, next: Next) -> Response {
    let known = request
        .headers()
        .get(header::HOST)
        .and_then(|value| value.to_str().ok())
        .map(host_name)
        .is_some_and(|name| {
            loopback_name(name)
                || config
                    .allowed_hosts
                    .iter()
                    .any(|allowed| allowed.eq_ignore_ascii_case(name))
        });
    if known {
        next.run(request).await
    } else {
        (StatusCode::MISDIRECTED_REQUEST, "unknown host name\n").into_response()
    }
}

/// The name part of a `Host` header: `[::1]:8740` gives `[::1]`, `localhost:8740` gives `localhost`.
pub fn host_name(value: &str) -> &str {
    let value = value.trim();
    if value.starts_with('[') {
        return value.split_inclusive(']').next().unwrap_or(value);
    }
    match value.rsplit_once(':') {
        Some((name, port)) if !port.is_empty() && port.bytes().all(|b| b.is_ascii_digit()) => name,
        _ => value,
    }
}

fn loopback_name(name: &str) -> bool {
    name.eq_ignore_ascii_case("localhost")
        || name
            .trim_start_matches('[')
            .trim_end_matches(']')
            .parse::<std::net::IpAddr>()
            .is_ok_and(|address| address.is_loopback())
}

/// Read the ledger, the history, Paseo agents and live units, and arrange them.
pub async fn snapshot(config: &Config) -> Board {
    snapshot_with_capacity(config, None).await
}

/// Like [`snapshot`], but accepts an optional remote [`CapacityView`].
///
/// When a remote `CapacityView` is supplied (or `config.units` is [`Units::Remote`]),
/// `/proc` host probing (`Host::read`) is skipped so the board reflects only the
/// shared capacity view instead of the controller pod's local CPU/RAM.
pub async fn snapshot_with_capacity(config: &Config, capacity: Option<CapacityView>) -> Board {
    let now = config.now.unwrap_or_else(unix_now);
    let is_remote = capacity.is_some() || matches!(config.units, Units::Remote);
    let (home, policy, paseo_cgroup, agents_cgroup) = (
        config.home.clone(),
        config.policy.clone(),
        config.paseo_cgroup.clone(),
        config.units.agents_cgroup(),
    );
    let (ledger, events, priority, agents, paseo_server_id, paseo_memory, agents_memory) =
        tokio::task::spawn_blocking(move || {
            let priority = std::fs::read_to_string(&policy)
                .map(|text| default_priority(&text))
                .unwrap_or(0);
            let agents = read_paseo_agents(&home);
            let server_id = read_paseo_server_id(&home);
            let paseo_memory = paseo_cgroup.as_deref().and_then(read_cgroup_memory);
            let agents_memory = agents_cgroup.as_deref().and_then(read_cgroup_memory);
            (
                read_ledger(&home),
                read_events(&home, now),
                priority,
                agents,
                server_id,
                paseo_memory,
                agents_memory,
            )
        })
        .await
        .unwrap_or_else(|_| {
            (
                Ledger::default(),
                Vec::new(),
                0,
                Vec::new(),
                None,
                None,
                None,
            )
        });
    let owners: Vec<String> = ledger
        .claims
        .iter()
        .chain(&ledger.tickets)
        .filter_map(|entry| entry.record.owner.clone())
        .collect();
    let states = config.units.states(&owners).await;
    let mut memory_gb = HashMap::new();
    for owner in ledger
        .claims
        .iter()
        .filter_map(|entry| entry.record.owner.as_ref())
    {
        // Without systemd's answer the bound command unit is unknown, and the owner unit
        // alone (64 MiB at most) would show a busy gate as nearly idle. Show nothing then.
        let Some(state) = states.get(owner) else {
            continue;
        };
        let readings: Vec<u64> = std::iter::once(owner)
            .chain(&state.bound_by)
            .filter_map(|unit| config.units.memory_bytes(unit))
            .collect();
        if !readings.is_empty() {
            let bytes = readings
                .iter()
                .fold(0, |total: u64, reading| total.saturating_add(*reading));
            memory_gb.insert(owner.clone(), bytes as f64 / GIB);
        }
    }
    let host = if is_remote {
        config.host.unwrap_or(Host {
            cores: 0,
            mem_total_gb: 0,
        })
    } else {
        config.host.unwrap_or_else(Host::read)
    };
    let effective_capacity = if is_remote {
        Some(capacity.unwrap_or_else(|| {
            CapacityView::unknown(
                CapacityBackend::KubernetesClaims,
                "remote",
                CapacityScope::Verification,
                now as i64,
                "no cluster capacity view supplied",
            )
        }))
    } else {
        None
    };
    build(
        &ledger,
        &events,
        &Live {
            states,
            memory_gb,
            agents,
            paseo_url: config.paseo_url.clone(),
            paseo_server_id,
            paseo_memory,
            agents_memory,
            capacity: effective_capacity,
        },
        host,
        priority,
        now,
    )
}

fn unix_now() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|elapsed| elapsed.as_secs_f64())
        .unwrap_or(0.0)
}

async fn page(State(state): State<WebState>) -> Response {
    guarded(render::page(&snapshot(&state.config).await).into_response())
}

async fn fragment(State(state): State<WebState>) -> Response {
    guarded(render::fragment(&snapshot(&state.config).await).into_response())
}

#[derive(Debug, Default, serde::Deserialize)]
pub struct HealthQuery {
    pub hours: Option<u32>,
}

/// Read multi-day gate history, active pool ledger, and Paseo agents for kitchen health diagnostics.
pub async fn health_snapshot(config: &Config, hours: Option<u32>) -> HealthReport {
    let window_hours = health::normalize_window_hours(hours);
    let days = health::history_days_for_window(window_hours);
    let now = config.now.unwrap_or_else(unix_now);
    let home = config.home.clone();
    let (ledger, events, agents, server_id) = tokio::task::spawn_blocking(move || {
        (
            read_ledger(&home),
            read_events_days(&home, now, days),
            read_paseo_agents(&home),
            read_paseo_server_id(&home),
        )
    })
    .await
    .unwrap_or_else(|_| (Ledger::default(), Vec::new(), Vec::new(), None));
    health::build(
        &events,
        &ledger,
        &agents,
        now,
        window_hours,
        config.paseo_url.as_deref(),
        server_id.as_deref(),
    )
}

async fn json(State(state): State<WebState>) -> Response {
    guarded(Json(snapshot(&state.config).await).into_response())
}

async fn health_json(State(state): State<WebState>, Query(query): Query<HealthQuery>) -> Response {
    guarded(Json(health_snapshot(&state.config, query.hours).await).into_response())
}

fn quantize_minutes(value: &mut Option<f64>) {
    if let Some(v) = value {
        *v = v.floor();
    }
}

fn quantize_gb(value: &mut Option<f64>) {
    if let Some(v) = value {
        *v = (*v * 10.0).round() / 10.0;
    }
}

fn normalize_phase(phase: &mut crate::board::Phase) {
    quantize_minutes(&mut phase.queued_minutes);
    quantize_minutes(&mut phase.ran_minutes);
}

fn normalize_item(item: &mut crate::board::Item) {
    match &mut item.state {
        crate::board::GateItemState::Running(run) => {
            quantize_minutes(&mut run.minutes);
            quantize_minutes(&mut run.queued_minutes);
            quantize_gb(&mut run.memory_gb);
        }
        crate::board::GateItemState::Waiting(wait) => {
            quantize_minutes(&mut wait.minutes);
        }
    }
    for phase in &mut item.phases {
        normalize_phase(phase);
    }
}

fn normalize_unit(unit: &mut crate::board::WorkUnit) {
    quantize_minutes(&mut unit.minutes);
    for agent in &mut unit.agents {
        quantize_minutes(&mut agent.activity_minutes);
    }
    for phase in &mut unit.phases {
        normalize_phase(phase);
    }
}

/// Stable semantic fingerprint of a `Board` snapshot for SSE diff-gating.
/// Strips wall-clock `now` and quantizes sub-minute ages / sub-0.1 GiB memory jitter
/// so idle streams stay quiet while real state changes fire immediately.
pub fn board_fingerprint(board: &Board) -> String {
    let mut normalized = board.clone();
    normalized.now = 0.0;
    quantize_minutes(&mut normalized.queue_oldest_minutes);
    quantize_minutes(&mut normalized.recent_median_wait_minutes);
    quantize_minutes(&mut normalized.recent_median_run_minutes);
    quantize_gb(&mut normalized.paseo_memory_gb);
    quantize_gb(&mut normalized.agents_memory_gb);
    for unit in &mut normalized.coding {
        normalize_unit(unit);
    }
    for unit in &mut normalized.work_units {
        normalize_unit(unit);
    }
    match &mut normalized.layout {
        crate::board::Layout::Exclusive { items } => {
            for item in items {
                normalize_item(item);
            }
        }
        crate::board::Layout::Shared { slots, .. } => {
            for item in slots.iter_mut().flatten() {
                normalize_item(item);
            }
        }
    }
    for item in &mut normalized.waiting {
        normalize_item(item);
    }
    for item in &mut normalized.stale {
        normalize_item(item);
    }
    for fin in &mut normalized.recent {
        quantize_minutes(&mut fin.queued_minutes);
        quantize_minutes(&mut fin.ran_minutes);
        fin.ago_minutes = fin.ago_minutes.floor();
    }
    for alert in &mut normalized.witness_alerts {
        quantize_minutes(&mut alert.minutes);
    }
    serde_json::to_string(&normalized).unwrap_or_default()
}

fn sse_response(rx: mpsc::Receiver<Result<SseEvent, Infallible>>) -> Response {
    let mut response = Sse::new(ReceiverStream::new(rx))
        .keep_alive(KeepAlive::new().interval(Duration::from_secs(15)))
        .into_response();
    let headers = response.headers_mut();
    headers.insert(
        header::CACHE_CONTROL,
        HeaderValue::from_static("no-cache, no-store, must-revalidate"),
    );
    headers.insert(
        header::HeaderName::from_static("x-accel-buffering"),
        HeaderValue::from_static("no"),
    );
    headers.insert(
        header::X_CONTENT_TYPE_OPTIONS,
        HeaderValue::from_static("nosniff"),
    );
    response
}

/// Real-time Server-Sent Events stream for the builder board HTML (`/events`).
/// Checks board state every 1s and pushes HTML fragments only when semantic state changes
/// (plus a 15s clock refresh and keep-alive comments).
async fn events(State(state): State<WebState>) -> Response {
    let Ok(permit) = state.sse_permits.clone().try_acquire_owned() else {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            "too many active live event streams\n",
        )
            .into_response();
    };
    let (tx, rx) = mpsc::channel::<Result<SseEvent, Infallible>>(4);
    let config = state.config.clone();
    tokio::spawn(async move {
        let _permit = permit;
        let mut last_fp: Option<String> = None;
        let mut ticks_since_send: u32 = 0;
        let mut interval = tokio::time::interval(Duration::from_secs(1));
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            interval.tick().await;
            if tx.is_closed() {
                break;
            }
            let board = snapshot(&config).await;
            let fp = board_fingerprint(&board);
            let changed = last_fp.as_deref() != Some(fp.as_str());
            ticks_since_send = ticks_since_send.saturating_add(1);
            if !changed && ticks_since_send < 15 {
                continue;
            }
            let html = render::fragment(&board).into_string();
            let payload = serde_json::json!({ "html": html }).to_string();
            let event = SseEvent::default().event("fragment").data(payload);
            if tx.send(Ok(event)).await.is_err() {
                break;
            }
            last_fp = Some(fp);
            ticks_since_send = 0;
        }
    });
    sse_response(rx)
}

/// Real-time structured JSON Server-Sent Events stream for API/plugin consumers (`/api/events`).
/// Pushes `event: board` with the full `Board` JSON immediately on connect and whenever
/// semantic board state changes (with 15s SSE keep-alive comments when idle).
async fn api_events(State(state): State<WebState>) -> Response {
    let Ok(permit) = state.sse_permits.clone().try_acquire_owned() else {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            "too many active live event streams\n",
        )
            .into_response();
    };
    let (tx, rx) = mpsc::channel::<Result<SseEvent, Infallible>>(4);
    let config = state.config.clone();
    tokio::spawn(async move {
        let _permit = permit;
        let mut last_fp: Option<String> = None;
        let mut interval = tokio::time::interval(Duration::from_secs(1));
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            interval.tick().await;
            if tx.is_closed() {
                break;
            }
            let board = snapshot(&config).await;
            let fp = board_fingerprint(&board);
            if last_fp.as_deref() == Some(fp.as_str()) {
                continue;
            }
            let Ok(payload) = serde_json::to_string(&board) else {
                continue;
            };
            let event = SseEvent::default().event("board").data(payload);
            if tx.send(Ok(event)).await.is_err() {
                break;
            }
            last_fp = Some(fp);
        }
    });
    sse_response(rx)
}

fn guarded(mut response: Response) -> Response {
    let headers = response.headers_mut();
    headers.insert(
        header::CONTENT_SECURITY_POLICY,
        HeaderValue::from_static(CSP),
    );
    headers.insert(
        header::X_CONTENT_TYPE_OPTIONS,
        HeaderValue::from_static("nosniff"),
    );
    headers.insert(
        header::REFERRER_POLICY,
        HeaderValue::from_static("no-referrer"),
    );
    headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    response
}

async fn css() -> Response {
    asset("text/css; charset=utf-8", CSS)
}

async fn htmx() -> Response {
    asset("text/javascript; charset=utf-8", HTMX)
}

async fn live_sse() -> Response {
    asset("text/javascript; charset=utf-8", LIVE_SSE_JS)
}

fn asset(content_type: &'static str, bytes: &'static [u8]) -> Response {
    (
        [
            (header::CONTENT_TYPE, content_type),
            (header::CACHE_CONTROL, "public, max-age=300"),
            (header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
        ],
        bytes,
    )
        .into_response()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::source::POOL_DIR;
    use crate::units::UnitInfo;
    use axum::body::Body;
    use axum::http::{Method, Request, StatusCode};
    use http_body_util::BodyExt;
    use sha2::{Digest, Sha256};
    use tower::ServiceExt;

    const NOW: f64 = 1_796_745_600.0;

    fn fixture() -> (tempfile::TempDir, Arc<Config>) {
        let home = tempfile::tempdir().unwrap();
        let pool = home.path().join(POOL_DIR);
        std::fs::create_dir_all(&pool).unwrap();
        std::fs::write(
            pool.join("claim-1-a.json"),
            format!(
                r#"{{"lane":"exclusive","mem_gb":27,"jobs":24,"project":"example/demo","owner":"lab-gate-a.service","label":"tests","admitted_at":{}}}"#,
                NOW - 600.0
            ),
        )
        .unwrap();
        std::fs::write(
            pool.join("wait-00000000000000000002-b.json"),
            r#"{"lane":"ordinary","mem_gb":4,"jobs":2,"project":"example/order-up","owner":"lab-gate-b.service","order":2}"#,
        )
        .unwrap();
        let units = Units::Fixed {
            states: HashMap::from([(
                "lab-gate-a.service".to_string(),
                UnitInfo {
                    active: true,
                    bound_by: vec!["lab-gate-cmd.service".into()],
                },
            )]),
            memory: HashMap::from([
                ("lab-gate-a.service".to_string(), 64 * 1024 * 1024),
                ("lab-gate-cmd.service".to_string(), 21 * 1024 * 1024 * 1024),
            ]),
        };
        let config = Config {
            home: home.path().to_path_buf(),
            policy: home.path().join("missing-policy.toml"),
            units,
            host: Some(Host {
                cores: 24,
                mem_total_gb: 31,
            }),
            now: Some(NOW),
            allowed_hosts: vec!["order-up.lab.example".to_string()],
            paseo_url: None,
            paseo_cgroup: None,
        };
        (home, Arc::new(config))
    }

    async fn get(config: &Arc<Config>, uri: &str) -> (StatusCode, axum::http::HeaderMap, Vec<u8>) {
        get_as(config, uri, Some("127.0.0.1:8740")).await
    }

    async fn get_as(
        config: &Arc<Config>,
        uri: &str,
        host: Option<&str>,
    ) -> (StatusCode, axum::http::HeaderMap, Vec<u8>) {
        let mut request = Request::builder().method(Method::GET).uri(uri);
        if let Some(host) = host {
            request = request.header(header::HOST, host);
        }
        let request = request.body(Body::empty()).unwrap();
        let response = router(config.clone()).oneshot(request).await.unwrap();
        let (parts, body) = response.into_parts();
        (
            parts.status,
            parts.headers,
            body.collect().await.unwrap().to_bytes().to_vec(),
        )
    }

    #[tokio::test]
    async fn the_page_carries_the_board_and_strict_headers() {
        let (_home, config) = fixture();
        let (status, headers, body) = get(&config, "/").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(headers[header::CONTENT_SECURITY_POLICY], CSP);
        assert_eq!(headers[header::CACHE_CONTROL], "no-store");
        assert_eq!(headers[header::X_CONTENT_TYPE_OPTIONS], "nosniff");
        let html = String::from_utf8(body).unwrap();
        assert!(
            html.contains("Whole builder") && html.contains("example/order-up"),
            "{html}"
        );
        assert!(
            html.contains("21.1 of 27 GiB"),
            "owner and bound unit memory add up: {html}"
        );
    }

    #[tokio::test]
    async fn json_counts_feed_the_paseo_row() {
        let (_home, config) = fixture();
        let (status, _, body) = get(&config, "/api/board.json").await;
        assert_eq!(status, StatusCode::OK);
        let value: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(value["running_count"], 1);
        assert_eq!(value["waiting_count"], 1);
        assert_eq!(value["layout"]["mode"], "exclusive");
        assert_eq!(value["waiting"][0]["lane"], "ordinary");
    }

    #[tokio::test]
    async fn the_fragment_is_the_polled_section_only() {
        let (_home, config) = fixture();
        let (_, _, body) = get(&config, "/board").await;
        let html = String::from_utf8(body).unwrap();
        assert!(html.starts_with(r#"<section id="board""#), "{html}");
        assert!(!html.contains("<html"));
    }

    #[tokio::test]
    async fn the_served_htmx_is_the_pinned_release() {
        let (_home, config) = fixture();
        let (status, headers, body) = get(&config, "/assets/htmx-4.0.0.min.js").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            headers[header::CONTENT_TYPE],
            "text/javascript; charset=utf-8"
        );
        let digest: String = Sha256::digest(&body)
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect();
        assert_eq!(
            digest,
            "e484d9171a9db30a39c8f16e3d709d4137f3211c659f8e6125816635033d593f"
        );
    }

    #[tokio::test]
    async fn nothing_can_be_changed_through_the_board() {
        let (home, config) = fixture();
        let before: Vec<_> = std::fs::read_dir(home.path().join(POOL_DIR))
            .unwrap()
            .map(|e| e.unwrap().file_name())
            .collect();
        for uri in ["/", "/board", "/api/board.json"] {
            for method in [Method::POST, Method::PUT, Method::DELETE] {
                let request = Request::builder()
                    .method(method.clone())
                    .uri(uri)
                    .header(header::HOST, "127.0.0.1:8740")
                    .body(Body::empty())
                    .unwrap();
                let status = router(config.clone())
                    .oneshot(request)
                    .await
                    .unwrap()
                    .status();
                assert_eq!(status, StatusCode::METHOD_NOT_ALLOWED, "{method} {uri}");
            }
        }
        let after: Vec<_> = std::fs::read_dir(home.path().join(POOL_DIR))
            .unwrap()
            .map(|e| e.unwrap().file_name())
            .collect();
        assert_eq!(before, after);
    }

    #[tokio::test]
    async fn only_loopback_and_configured_host_names_are_served() {
        let (_home, config) = fixture();
        for host in [
            "127.0.0.1:8740",
            "localhost:8740",
            "[::1]:8740",
            "order-up.lab.example",
            "ORDER-UP.lab.example:443",
        ] {
            assert_eq!(
                get_as(&config, "/api/board.json", Some(host)).await.0,
                StatusCode::OK,
                "{host}"
            );
        }
        for host in [
            Some("attacker.example:8740"),
            Some("127.0.0.1.attacker.example"),
            Some(""),
            None,
        ] {
            assert_eq!(
                get_as(&config, "/", host).await.0,
                StatusCode::MISDIRECTED_REQUEST,
                "{host:?}"
            );
        }
    }

    #[test]
    fn host_names_drop_only_a_numeric_port() {
        assert_eq!(host_name("[::1]:8740"), "[::1]");
        assert_eq!(host_name("localhost:8740"), "localhost");
        assert_eq!(host_name("example"), "example");
        assert_eq!(host_name("a:b"), "a:b");
    }

    #[tokio::test]
    async fn without_systemds_answer_no_memory_is_shown() {
        let (home, _) = fixture();
        let config = Arc::new(Config {
            home: home.path().to_path_buf(),
            policy: home.path().join("missing-policy.toml"),
            units: Units::Fixed {
                states: HashMap::new(),
                memory: HashMap::from([("lab-gate-a.service".to_string(), 64 * 1024 * 1024)]),
            },
            host: Some(Host {
                cores: 24,
                mem_total_gb: 31,
            }),
            now: Some(NOW),
            allowed_hosts: Vec::new(),
            paseo_url: None,
            paseo_cgroup: None,
        });
        let (_, _, body) = get(&config, "/api/board.json").await;
        let value: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(
            value["layout"]["items"][0]["memory_gb"],
            serde_json::Value::Null
        );
        assert_eq!(value["running_count"], 1);
    }

    #[tokio::test]
    async fn active_paseo_agents_and_service_memory_appear_with_thread_links() {
        let (home, _) = fixture();
        let agents_dir = home.path().join(".paseo/agents/ws");
        std::fs::create_dir_all(&agents_dir).unwrap();
        std::fs::write(home.path().join(".paseo/server-id"), "srv_test123\n").unwrap();
        std::fs::write(
            agents_dir.join("agent-1.json"),
            r#"{
                "id": "agent-1",
                "title": "Add work units to builder board",
                "provider": "antigravity",
                "runtimeInfo": { "model": "gemini-4-neon" },
                "cwd": "/home/operator/repos/investigation",
                "lastStatus": "running",
                "lastActivityAt": "2026-12-08T16:00:00Z",
                "requiresAttention": false,
                "internal": false
            }"#,
        )
        .unwrap();
        let paseo_cgroup = home.path().join("paseo-cg");
        std::fs::create_dir_all(&paseo_cgroup).unwrap();
        std::fs::write(paseo_cgroup.join("memory.current"), "5368709120\n").unwrap();
        std::fs::write(paseo_cgroup.join("memory.max"), "10737418240\n").unwrap();
        let config = Arc::new(Config {
            home: home.path().to_path_buf(),
            policy: home.path().join("missing-policy.toml"),
            units: Units::Fixed {
                states: HashMap::new(),
                memory: HashMap::new(),
            },
            host: Some(Host {
                cores: 24,
                mem_total_gb: 31,
            }),
            now: Some(NOW),
            allowed_hosts: Vec::new(),
            paseo_url: Some("https://paseo.lab.example".to_string()),
            paseo_cgroup: Some(paseo_cgroup),
        });
        let (status, _, body) = get(&config, "/api/board.json").await;
        assert_eq!(status, StatusCode::OK);
        let value: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(value["coding_count"], 1);
        assert_eq!(value["paseo_memory_gb"], 5.0);
        assert_eq!(value["paseo_memory_max_gb"], 10.0);
        assert_eq!(
            value["coding"][0]["paseo_url"],
            "https://paseo.lab.example/h/srv_test123/agent/agent-1"
        );
        assert_eq!(
            value["coding"][0]["paseo_app_url"],
            "paseo://h/srv_test123/agent/agent-1"
        );
        let (_, _, html_bytes) = get(&config, "/").await;
        let html = String::from_utf8(html_bytes).unwrap();
        assert!(html.contains("Add work units to builder board"));
        assert!(html.contains("paseo://h/srv_test123/agent/agent-1"));
        assert!(html.contains("https://paseo.lab.example/h/srv_test123/agent/agent-1"));
        assert!(html.contains("Paseo ↗"));
    }

    #[tokio::test]
    async fn api_events_streams_board_json_immediately_and_fingerprint_ignores_subminute_jitter() {
        let (home, _) = fixture();
        let config = Arc::new(Config {
            home: home.path().to_path_buf(),
            policy: home.path().join("missing-policy.toml"),
            units: Units::Fixed {
                states: HashMap::new(),
                memory: HashMap::new(),
            },
            host: Some(Host {
                cores: 24,
                mem_total_gb: 31,
            }),
            now: Some(NOW),
            allowed_hosts: Vec::new(),
            paseo_url: None,
            paseo_cgroup: None,
        });

        let mut b1 = snapshot(&config).await;
        let mut b2 = b1.clone();
        b2.now += 1.0;
        b1.paseo_memory_gb = Some(1.24);
        b2.paseo_memory_gb = Some(1.21);
        assert_eq!(board_fingerprint(&b1), board_fingerprint(&b2));
        // Sub-minute phase/median/queued timing jitter stays silent until a full minute crosses.
        b1.recent_median_wait_minutes = Some(2.1);
        b2.recent_median_wait_minutes = Some(2.9);
        b1.recent_median_run_minutes = Some(3.2);
        b2.recent_median_run_minutes = Some(3.8);
        assert_eq!(board_fingerprint(&b1), board_fingerprint(&b2));
        b2.recent_median_wait_minutes = Some(3.0);
        assert_ne!(board_fingerprint(&b1), board_fingerprint(&b2));
        b2.recent_median_wait_minutes = Some(2.9);
        b2.paseo_memory_gb = Some(1.4);
        assert_ne!(board_fingerprint(&b1), board_fingerprint(&b2));

        let app = router(config);
        let response = app
            .oneshot(
                Request::builder()
                    .uri("/api/events")
                    .header(header::HOST, "127.0.0.1:8740")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert!(response
            .headers()
            .get(header::CONTENT_TYPE)
            .unwrap()
            .to_str()
            .unwrap()
            .starts_with("text/event-stream"));
        assert_eq!(response.headers().get("x-accel-buffering").unwrap(), "no");

        let mut body = response.into_body();
        let frame = tokio::time::timeout(Duration::from_secs(2), body.frame())
            .await
            .expect("first SSE JSON event should arrive immediately")
            .unwrap()
            .unwrap();
        let chunk = String::from_utf8(frame.into_data().unwrap().to_vec()).unwrap();
        assert!(chunk.contains("event: board"), "chunk: {chunk}");
        let data_line = chunk
            .lines()
            .find_map(|l| l.strip_prefix("data:"))
            .expect("data line present")
            .trim();
        let parsed: serde_json::Value = serde_json::from_str(data_line).unwrap();
        assert_eq!(parsed["running_count"], 1);
    }

    #[tokio::test]
    async fn remote_snapshot_with_capacity_never_uses_proc_host_sizing() {
        use order_up_core::capacity::{CapacityLimits, CapacityUsage, CapacityVerdict};

        let home = tempfile::tempdir().unwrap();
        let config = Config {
            home: home.path().to_path_buf(),
            policy: home.path().join("missing-policy.toml"),
            units: Units::Remote,
            host: None,
            now: Some(NOW),
            allowed_hosts: Vec::new(),
            paseo_url: None,
            paseo_cgroup: None,
        };

        // Without a CapacityView in remote mode, fail closed (Unknown) with zeroed host fields
        // rather than reading /proc from the controller pod.
        let unknown_board = snapshot(&config).await;
        assert_eq!(unknown_board.cores, 0);
        assert_eq!(unknown_board.mem_total_gb, 0);
        assert!(unknown_board.gate_full);
        assert!(matches!(
            unknown_board.capacity.as_ref().map(|c| &c.verdict),
            Some(CapacityVerdict::Unknown { .. })
        ));

        // With an explicit CapacityView, the board renders its limits, usage, pending, verdict,
        // and observation timestamp.
        let view = CapacityView {
            backend: CapacityBackend::KubernetesClaims,
            source: "buzz-agent-staging".into(),
            scope: CapacityScope::Verification,
            observed_at: NOW as i64 - 5,
            limits: CapacityLimits {
                concurrent: Some(5),
                cpu_millis: Some(12_000),
                mem_mib: Some(48 * 1024),
                pods: Some(10),
            },
            usage: CapacityUsage {
                running: 3,
                pending: 2,
                reserved: 0,
                cpu_millis: 6_000,
                mem_mib: 24 * 1024,
                pods: 5,
            },
            verdict: CapacityVerdict::Available,
            fresh_after_secs: 120,
        };
        let board = snapshot_with_capacity(&config, Some(view)).await;
        assert_eq!(board.cores, 12);
        assert_eq!(board.mem_total_gb, 48);
        assert_eq!(board.pool_gb, 48);
        assert_eq!(board.pool_jobs, 5);
        assert_eq!(board.running_count, 3);
        assert_eq!(board.waiting_count, 2);
        assert!(!board.gate_full);
        assert_eq!(board.capacity.as_ref().unwrap().observed_at, NOW as i64 - 5);
    }
}
