//! HTTP, SSE, and read-only MCP Axum server for `order-up-fleet`.

use std::convert::Infallible;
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
use tokio_stream::wrappers::ReceiverStream;

use crate::auth::{AuthError, CallerIdentity, FleetAuthenticator};
use crate::engine::FleetEngine;
use crate::mcp::{handle_mcp_request, JsonRpcRequest};
use crate::warehouse::AnalyticsError;

const MAX_SSE_CLIENTS: usize = 64;

#[derive(Clone)]
pub struct FleetAppState {
    pub engine: Arc<FleetEngine>,
    pub auth: FleetAuthenticator,
    pub sse_permits: Arc<Semaphore>,
}

impl FleetAppState {
    pub fn new(engine: Arc<FleetEngine>, auth: FleetAuthenticator) -> Self {
        Self {
            engine,
            auth,
            sse_permits: Arc::new(Semaphore::new(MAX_SSE_CLIENTS)),
        }
    }

    fn authenticate(&self, headers: &HeaderMap) -> Result<CallerIdentity, Response> {
        let auth_header = headers
            .get(header::AUTHORIZATION)
            .and_then(|v| v.to_str().ok());
        match self
            .auth
            .authenticate_header(auth_header, self.engine.now())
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

async fn metrics(State(state): State<FleetAppState>) -> impl IntoResponse {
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
    let caller = match state.authenticate(&headers) {
        Ok(c) => c,
        Err(resp) => return resp,
    };
    let hours = clamp_window_hours(params.hours);
    let snapshot = state
        .engine
        .snapshot_for(&caller.allowed_repos, hours)
        .await;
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
    let caller = match state.authenticate(&headers) {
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
        .analytics_for(&caller.allowed_repos, window, params.repo, params.dev)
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
        Err(AnalyticsError::Internal(err)) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            [(header::CACHE_CONTROL, "no-store")],
            Json(json!({ "error": err.to_string() })),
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
    let caller = match state.authenticate(&headers) {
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
    let engine = state.engine.clone();
    let allowed = caller.allowed_repos.clone();
    let mut rx = engine.subscribe_live();
    let (tx, stream_rx) = tokio::sync::mpsc::channel::<Result<Event, Infallible>>(16);

    tokio::spawn(async move {
        let _guard = guard;
        let initial = engine.snapshot_for(&allowed, hours).await;
        if let Ok(payload) = serde_json::to_string(&initial) {
            if tx
                .send(Ok(Event::default().event("fleet").data(payload)))
                .await
                .is_err()
            {
                return;
            }
        }
        while let Ok(()) | Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) =
            rx.recv().await
        {
            let next = engine.snapshot_for(&allowed, hours).await;
            if let Ok(payload) = serde_json::to_string(&next) {
                if tx
                    .send(Ok(Event::default().event("fleet").data(payload)))
                    .await
                    .is_err()
                {
                    break;
                }
            }
        }
    });

    let sse = Sse::new(ReceiverStream::new(stream_rx)).keep_alive(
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
    let caller = match state.authenticate(&headers) {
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
