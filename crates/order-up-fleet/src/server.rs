//! HTTP, SSE, and read-only MCP Axum server for `order-up-fleet`.

use std::convert::Infallible;
use std::path::PathBuf;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;

use axum::extract::{Query, State};
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use order_up_core::digest::{clamp_window_hours, FleetAnalyticsWindow};
use serde::Deserialize;
use serde_json::json;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio_stream::{wrappers::IntervalStream, StreamExt};

use crate::auth::{AuthError, CallerIdentity, FleetAuthenticator};
use crate::config::{AuthPolicyConfig, SourceBinding};
use crate::engine::FleetEngine;
use crate::mcp::{handle_mcp_request, JsonRpcRequest};
use crate::warehouse::AnalyticsError;

const MAX_SSE_CLIENTS: usize = 64;

#[derive(Clone)]
pub struct FleetAppState {
    pub engine: Arc<FleetEngine>,
    pub auth: FleetAuthenticator,
    policy_file: Option<Arc<(PathBuf, Vec<SourceBinding>)>>,
    pub sse_permits: Arc<Semaphore>,
}

impl FleetAppState {
    pub fn new(engine: Arc<FleetEngine>, auth: FleetAuthenticator) -> Self {
        Self {
            engine,
            auth,
            policy_file: None,
            sse_permits: Arc::new(Semaphore::new(MAX_SSE_CLIENTS)),
        }
    }

    /// Reload viewer grants before every request or streamed frame. Source changes
    /// require a restart to rebuild projections against the new trust boundary.
    pub fn with_policy_file(mut self, path: PathBuf, sources: Vec<SourceBinding>) -> Self {
        self.policy_file = Some(Arc::new((path, sources)));
        self
    }

    async fn current_auth(&self) -> Result<FleetAuthenticator, AuthError> {
        let Some(file) = self.policy_file.clone() else {
            return Ok(self.auth.clone());
        };
        tokio::task::spawn_blocking(move || {
            let policy =
                AuthPolicyConfig::from_file(&file.0).map_err(|_| AuthError::InvalidToken)?;
            if policy.sources != file.1 {
                return Err(AuthError::InvalidToken);
            }
            FleetAuthenticator::from_policy(&policy).map_err(|_| AuthError::InvalidToken)
        })
        .await
        .map_err(|_| AuthError::InvalidToken)?
    }

    async fn authenticate(&self, headers: &HeaderMap) -> Result<CallerIdentity, Response> {
        let auth_header = headers
            .get(header::AUTHORIZATION)
            .and_then(|v| v.to_str().ok());
        match self
            .current_auth()
            .await
            .and_then(|auth| auth.authenticate_header(auth_header, self.engine.now()))
        {
            Ok(identity) => Ok(identity),
            Err(err) => {
                self.engine
                    .metrics
                    .auth_rejected_total
                    .fetch_add(1, Ordering::Relaxed);
                let msg = match err {
                    AuthError::MissingToken => "missing bearer token",
                    AuthError::InvalidToken => "invalid or expired bearer token",
                };
                Err((
                    StatusCode::UNAUTHORIZED,
                    [
                        (header::WWW_AUTHENTICATE, "Bearer realm=\"order-up-fleet\""),
                        (header::CACHE_CONTROL, "no-store"),
                    ],
                    Json(json!({ "error": msg })),
                )
                    .into_response())
            }
        }
    }
}

pub fn router(state: FleetAppState) -> Router {
    Router::new()
        .route("/ready", get(ready))
        .route("/metrics", get(metrics))
        .route("/api/v1/fleet/digest", get(fleet_digest))
        .route("/api/v1/fleet/delivery", get(fleet_delivery))
        .route("/api/v1/fleet/timeline", get(fleet_timeline))
        .route("/api/v1/fleet/analytics", get(fleet_analytics))
        .route("/api/v1/fleet/evals", get(fleet_analytics))
        .route("/api/v1/fleet/stream", get(fleet_stream))
        .route("/mcp", post(mcp_endpoint))
        .with_state(state)
}

async fn ready() -> impl IntoResponse {
    (
        StatusCode::OK,
        [(header::CACHE_CONTROL, "no-store")],
        "ok\n",
    )
}

async fn metrics(State(state): State<FleetAppState>, headers: HeaderMap) -> Response {
    match state.authenticate(&headers).await {
        Ok(caller) if caller.metrics => {}
        Ok(_) => {
            return (StatusCode::FORBIDDEN, [(header::CACHE_CONTROL, "no-store")]).into_response()
        }
        Err(resp) => return resp,
    }
    let body = state.engine.render_metrics().await;
    (
        StatusCode::OK,
        [
            (
                header::CONTENT_TYPE,
                "text/plain; version=0.0.4; charset=utf-8",
            ),
            (header::CACHE_CONTROL, "no-store"),
        ],
        body,
    )
        .into_response()
}

#[derive(Debug, Deserialize, Default)]
struct DigestParams {
    hours: Option<u32>,
}

async fn fleet_digest(
    State(state): State<FleetAppState>,
    headers: HeaderMap,
    Query(params): Query<DigestParams>,
) -> Response {
    let caller = match state.authenticate(&headers).await {
        Ok(c) => c,
        Err(resp) => return resp,
    };
    let hours = clamp_window_hours(params.hours);
    let snapshot = state.engine.snapshot_for(&caller, hours).await;
    (
        StatusCode::OK,
        [
            (header::CACHE_CONTROL, "no-store"),
            (header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
        ],
        Json(snapshot),
    )
        .into_response()
}

async fn fleet_timeline(
    State(state): State<FleetAppState>,
    headers: HeaderMap,
    params: Result<Query<crate::timeline::Query>, axum::extract::rejection::QueryRejection>,
) -> Response {
    let caller = match state.authenticate(&headers).await {
        Ok(caller) => caller,
        Err(response) => return response,
    };
    let headers = [
        (header::CACHE_CONTROL, "no-store"),
        (header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
    ];
    let query = match params {
        Ok(Query(query)) if query.valid() => query,
        _ => {
            return (
                StatusCode::BAD_REQUEST,
                headers,
                Json(json!({"error": "invalid timeline query"})),
            )
                .into_response()
        }
    };
    if query
        .repo
        .as_deref()
        .is_some_and(|repo| !caller.allows_repo(repo))
    {
        return (StatusCode::FORBIDDEN, headers).into_response();
    }
    let now = state.engine.now();
    let data = state.engine.timeline_sources(&caller, &query, now).await;
    let now_ms = (now.unix_timestamp_nanos() / 1_000_000) as i64;
    match tokio::task::spawn_blocking(move || query.report(caller, data, now_ms)).await {
        Ok(report) => (headers, Json(report)).into_response(),
        Err(_) => (StatusCode::INTERNAL_SERVER_ERROR, headers).into_response(),
    }
}

async fn fleet_delivery(
    State(state): State<FleetAppState>,
    headers: HeaderMap,
    params: Result<Query<crate::delivery::Query>, axum::extract::rejection::QueryRejection>,
) -> Response {
    let caller = match state.authenticate(&headers).await {
        Ok(c) => c,
        Err(resp) => return resp,
    };
    let headers = [
        (header::CACHE_CONTROL, "no-store"),
        (header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
    ];
    let invalid = || {
        (
            StatusCode::BAD_REQUEST,
            headers.clone(),
            Json(json!({"error": "invalid delivery query"})),
        )
            .into_response()
    };
    let Ok(Query(query)) = params else {
        return invalid();
    };
    if query
        .repo
        .as_deref()
        .is_some_and(|repo| !caller.allows_repo(repo))
    {
        return (StatusCode::FORBIDDEN, headers).into_response();
    }
    let Some(selection) = query.selection() else {
        return invalid();
    };
    let now = state.engine.now();
    let (sources, partial) = state.engine.delivery_sources(&caller, now).await;
    match tokio::task::spawn_blocking(move || selection.report(caller, sources, now, partial)).await
    {
        Ok(report) => (headers, Json(report)).into_response(),
        Err(_) => (StatusCode::INTERNAL_SERVER_ERROR, headers).into_response(),
    }
}

#[derive(Debug, Deserialize, Default)]
struct AnalyticsParams {
    window: Option<String>,
    repo: Option<String>,
    dev: Option<String>,
    provider: Option<String>,
    model: Option<String>,
}

async fn fleet_analytics(
    State(state): State<FleetAppState>,
    headers: HeaderMap,
    Query(params): Query<AnalyticsParams>,
) -> Response {
    let caller = match state.authenticate(&headers).await {
        Ok(c) => c,
        Err(resp) => return resp,
    };
    let Some(window) = FleetAnalyticsWindow::parse(params.window.as_deref()) else {
        return (
            StatusCode::BAD_REQUEST,
            [(header::CACHE_CONTROL, "no-store")],
            Json(json!({ "error": "invalid window (expected 24h, 7d, 30d, or 90d)" })),
        )
            .into_response();
    };
    match state
        .engine
        .analytics_for(&caller, window, params.repo, params.dev)
        .await
    {
        Ok(mut report) => {
            report.filter_agent_metrics(params.provider.as_deref(), params.model.as_deref());
            (
                StatusCode::OK,
                [
                    (header::CACHE_CONTROL, "no-store"),
                    (header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
                ],
                Json(report),
            )
                .into_response()
        }
        Err(AnalyticsError::ForbiddenRepo(repo)) => (
            StatusCode::FORBIDDEN,
            [(header::CACHE_CONTROL, "no-store")],
            Json(json!({ "error": format!("repository `{repo}` is not authorized") })),
        )
            .into_response(),
        Err(AnalyticsError::ForbiddenDeveloper) => (
            StatusCode::FORBIDDEN,
            [(header::CACHE_CONTROL, "no-store")],
            Json(json!({ "error": "developer is not authorized" })),
        )
            .into_response(),
        Err(AnalyticsError::Internal(_)) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            [(header::CACHE_CONTROL, "no-store")],
            Json(json!({ "error": "analytics unavailable" })),
        )
            .into_response(),
    }
}

struct SseClientGuard {
    _permit: OwnedSemaphorePermit,
    metrics: Arc<crate::engine::FleetMetrics>,
}

impl Drop for SseClientGuard {
    fn drop(&mut self) {
        self.metrics
            .sse_clients_connected
            .fetch_sub(1, Ordering::Relaxed);
    }
}

async fn fleet_stream(
    State(state): State<FleetAppState>,
    headers: HeaderMap,
    Query(params): Query<DigestParams>,
) -> Response {
    let caller = match state.authenticate(&headers).await {
        Ok(c) => c,
        Err(resp) => return resp,
    };
    let Ok(permit) = state.sse_permits.clone().try_acquire_owned() else {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            [(header::CACHE_CONTROL, "no-store")],
            Json(json!({ "error": "too many concurrent fleet SSE clients" })),
        )
            .into_response();
    };
    state
        .engine
        .metrics
        .sse_clients_connected
        .fetch_add(1, Ordering::Relaxed);
    let guard = SseClientGuard {
        _permit: permit,
        metrics: state.engine.metrics.clone(),
    };

    let hours = clamp_window_hours(params.hours);
    // Fixed sampling avoids leaking hidden database writes through the timing
    // of global wakeups. Pull directly from the response stream so revocation
    // cannot leave a queue of sensitive events waiting behind a slow client.
    let mut ticks = tokio::time::interval(Duration::from_secs(1));
    ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let stream = IntervalStream::new(ticks)
        .then(move |_| {
            let _permit = &guard;
            let state = state.clone();
            let caller = caller.clone();
            let headers = headers.clone();
            async move {
                let current = state.authenticate(&headers).await.ok()?;
                if current != caller {
                    return None;
                }
                Some(state.engine.snapshot_for(&current, hours).await)
            }
        })
        .map_while(|snapshot| snapshot);
    let mut previous = None;
    let stream = stream.filter_map(move |mut snapshot| {
        let observed_at = std::mem::take(&mut snapshot.observed_at);
        snapshot.digest.observed_at.clear();
        if previous.as_ref() == Some(&snapshot) {
            return None;
        }
        previous = Some(snapshot.clone());
        snapshot.digest.observed_at = observed_at.clone();
        snapshot.observed_at = observed_at;
        let payload = serde_json::to_string(&snapshot).ok()?;
        Some(Ok::<_, Infallible>(
            Event::default().event("fleet").data(payload),
        ))
    });
    let sse = Sse::new(stream).keep_alive(
        KeepAlive::new()
            .interval(Duration::from_secs(15))
            .text("keepalive"),
    );
    let mut resp = sse.into_response();
    resp.headers_mut().insert(
        header::CACHE_CONTROL,
        axum::http::HeaderValue::from_static("no-store"),
    );
    resp.headers_mut().insert(
        header::HeaderName::from_static("x-accel-buffering"),
        axum::http::HeaderValue::from_static("no"),
    );
    resp
}

async fn mcp_endpoint(
    State(state): State<FleetAppState>,
    headers: HeaderMap,
    Json(req): Json<JsonRpcRequest>,
) -> Response {
    let caller = match state.authenticate(&headers).await {
        Ok(c) => c,
        Err(resp) => return resp,
    };
    let reply = handle_mcp_request(&state.engine, &caller, req).await;
    (
        StatusCode::OK,
        [
            (header::CACHE_CONTROL, "no-store"),
            (header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
        ],
        Json(reply),
    )
        .into_response()
}
