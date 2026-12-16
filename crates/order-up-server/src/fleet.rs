//! Optional read-only HTTP + SSE proxy from loopback `order-up-server` to a
//! shared `order-up-fleet` centralizer (`/api/v1/fleet/*`).
//!
//! Keeps the Paseo plugin strictly loopback-only (`plugin/server/order-up-http.ts`):
//! `order-up-server` handles cluster-internal Fleet connectivity, bearer token /
//! projected Kubernetes ServiceAccount JWT rotation, bounded response caps, and
//! bounded SSE streaming buffers.

use std::path::PathBuf;
use std::time::Duration;

use axum::body::Body;
use axum::extract::{RawQuery, State};
use axum::http::{header, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Json;
use serde_json::json;
use tokio_stream::wrappers::ReceiverStream;

use crate::actor::Actor;
use crate::state::AppState;

const FLEET_CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
const FLEET_JSON_TIMEOUT: Duration = Duration::from_secs(15);
const FLEET_MAX_JSON_BYTES: usize = 4 * 1024 * 1024;

/// Configuration for proxying `/api/v1/fleet/*` to an upstream `order-up-fleet` service.
#[derive(Clone)]
pub struct FleetProxyConfig {
    /// Credential-free `http://` or `https://` base URL (without trailing slash).
    pub base_url: String,
    /// Optional static bearer token.
    pub token: Option<String>,
    /// Optional bearer token file (e.g. projected Kubernetes ServiceAccount JWT),
    /// re-read on each upstream request so rotated tokens take effect immediately.
    pub token_file: Option<PathBuf>,
    json_client: reqwest::Client,
    stream_client: reqwest::Client,
}

impl FleetProxyConfig {
    pub fn new(
        base_url: String,
        token: Option<String>,
        token_file: Option<PathBuf>,
    ) -> Result<Self, String> {
        let trimmed = base_url.trim().trim_end_matches('/').to_owned();
        if trimmed.is_empty() {
            return Err("fleet URL cannot be empty".to_owned());
        }
        let json_client = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(FLEET_CONNECT_TIMEOUT)
            .timeout(FLEET_JSON_TIMEOUT)
            .build()
            .map_err(|e| format!("cannot initialize fleet HTTP client: {e}"))?;
        let stream_client = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(FLEET_CONNECT_TIMEOUT)
            .build()
            .map_err(|e| format!("cannot initialize fleet SSE client: {e}"))?;
        Ok(Self {
            base_url: trimmed,
            token,
            token_file,
            json_client,
            stream_client,
        })
    }

    fn resolve_bearer_token(&self) -> Result<Option<String>, String> {
        if let Some(ref path) = self.token_file {
            let raw = std::fs::read_to_string(path)
                .map_err(|e| format!("cannot read fleet token file {}: {e}", path.display()))?;
            let trimmed = raw.trim();
            if trimmed.is_empty() {
                return Err(format!("fleet token file {} is empty", path.display()));
            }
            return Ok(Some(trimmed.to_owned()));
        }
        Ok(self.token.clone())
    }

    fn upstream_url(&self, path: &str, raw_query: Option<&str>) -> String {
        match raw_query.filter(|q| !q.is_empty()) {
            Some(q) => format!("{}{path}?{q}", self.base_url),
            None => format!("{}{path}", self.base_url),
        }
    }
}

fn not_configured() -> Response {
    (
        StatusCode::NOT_FOUND,
        [
            (header::CACHE_CONTROL, "no-store"),
            (header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
        ],
        Json(json!({ "error": "fleet is not configured on this order-up host" })),
    )
        .into_response()
}

fn upstream_error(status: StatusCode, msg: impl Into<String>) -> Response {
    (
        status,
        [
            (header::CACHE_CONTROL, "no-store"),
            (header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
        ],
        Json(json!({ "error": msg.into() })),
    )
        .into_response()
}

async fn proxy_json_get(
    state: &AppState,
    upstream_path: &str,
    raw_query: Option<String>,
) -> Response {
    let Some(ref fleet) = state.fleet else {
        return not_configured();
    };
    let bearer = match fleet.resolve_bearer_token() {
        Ok(t) => t,
        Err(msg) => {
            state.metrics.inc_errors();
            return upstream_error(StatusCode::BAD_GATEWAY, msg);
        }
    };

    let url = fleet.upstream_url(upstream_path, raw_query.as_deref());
    let mut req = fleet
        .json_client
        .get(&url)
        .header(header::ACCEPT, "application/json");
    if let Some(tok) = bearer {
        req = req.bearer_auth(tok);
    }

    let mut resp = match req.send().await {
        Ok(r) => r,
        Err(err) => {
            state.metrics.inc_errors();
            let status = if err.is_timeout() {
                StatusCode::GATEWAY_TIMEOUT
            } else {
                StatusCode::BAD_GATEWAY
            };
            return upstream_error(status, format!("fleet upstream unavailable: {err}"));
        }
    };

    if let Some(len) = resp.content_length() {
        if len > FLEET_MAX_JSON_BYTES as u64 {
            return upstream_error(
                StatusCode::BAD_GATEWAY,
                "fleet upstream response exceeded 4 MiB limit",
            );
        }
    }

    let status = StatusCode::from_u16(resp.status().as_u16()).unwrap_or(StatusCode::BAD_GATEWAY);
    let content_type = resp
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("application/json")
        .to_owned();

    let mut body = Vec::new();
    while let Some(chunk) = match resp.chunk().await {
        Ok(c) => c,
        Err(err) => {
            state.metrics.inc_errors();
            return upstream_error(StatusCode::BAD_GATEWAY, format!("fleet read failed: {err}"));
        }
    } {
        if body.len().saturating_add(chunk.len()) > FLEET_MAX_JSON_BYTES {
            return upstream_error(
                StatusCode::BAD_GATEWAY,
                "fleet upstream response exceeded 4 MiB limit",
            );
        }
        body.extend_from_slice(&chunk);
    }

    let mut out = (status, body).into_response();
    if let Ok(val) = content_type.parse() {
        out.headers_mut().insert(header::CONTENT_TYPE, val);
    }
    out.headers_mut()
        .insert(header::CACHE_CONTROL, "no-store".parse().unwrap());
    out.headers_mut()
        .insert(header::X_CONTENT_TYPE_OPTIONS, "nosniff".parse().unwrap());
    out
}

/// `GET /api/v1/fleet/digest` — proxies live Fleet snapshot JSON from `order-up-fleet`.
pub async fn digest(
    _actor: Actor,
    State(state): State<AppState>,
    RawQuery(query): RawQuery,
) -> Response {
    proxy_json_get(&state, "/api/v1/fleet/digest", query).await
}

/// The upstream enforces developer and repository grants on each page.
pub async fn timeline(
    _actor: Actor,
    State(state): State<AppState>,
    RawQuery(query): RawQuery,
) -> Response {
    proxy_json_get(&state, "/api/v1/fleet/timeline", query).await
}

/// `GET /api/v1/fleet/delivery` — proxies a filtered page of delivery evidence.
pub async fn delivery(
    _actor: Actor,
    State(state): State<AppState>,
    RawQuery(query): RawQuery,
) -> Response {
    proxy_json_get(&state, "/api/v1/fleet/delivery", query).await
}

/// `GET /api/v1/fleet/analytics` — proxies DuckDB company analytics JSON from `order-up-fleet`.
pub async fn analytics(
    _actor: Actor,
    State(state): State<AppState>,
    RawQuery(query): RawQuery,
) -> Response {
    proxy_json_get(&state, "/api/v1/fleet/analytics", query).await
}

/// `GET /api/v1/fleet/evals` — proxies cross-host Fleet eval & self-correction analytics alias.
pub async fn evals(
    _actor: Actor,
    State(state): State<AppState>,
    RawQuery(query): RawQuery,
) -> Response {
    proxy_json_get(&state, "/api/v1/fleet/evals", query).await
}

/// `GET /api/v1/fleet/stream` — streams SSE updates from `order-up-fleet` with
/// bounded connection permits and bounded chunk buffering.
pub async fn stream(
    _actor: Actor,
    State(state): State<AppState>,
    RawQuery(query): RawQuery,
) -> Response {
    let Some(ref fleet) = state.fleet else {
        return not_configured();
    };
    let Some(permit) = state.try_acquire_sse_permit() else {
        return upstream_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "too many active SSE streams on this host",
        );
    };
    let bearer = match fleet.resolve_bearer_token() {
        Ok(t) => t,
        Err(msg) => {
            state.metrics.inc_errors();
            return upstream_error(StatusCode::BAD_GATEWAY, msg);
        }
    };

    let url = fleet.upstream_url("/api/v1/fleet/stream", query.as_deref());
    let mut req = fleet
        .stream_client
        .get(&url)
        .header(header::ACCEPT, "text/event-stream");
    if let Some(tok) = bearer {
        req = req.bearer_auth(tok);
    }

    let mut resp = match req.send().await {
        Ok(r) => r,
        Err(err) => {
            state.metrics.inc_errors();
            return upstream_error(
                StatusCode::BAD_GATEWAY,
                format!("fleet SSE upstream unavailable: {err}"),
            );
        }
    };

    let status = StatusCode::from_u16(resp.status().as_u16()).unwrap_or(StatusCode::BAD_GATEWAY);
    if !status.is_success() {
        let err_bytes = resp.bytes().await.unwrap_or_default();
        let snippet = String::from_utf8_lossy(&err_bytes[..err_bytes.len().min(512)]).to_string();
        return upstream_error(
            status,
            if snippet.is_empty() {
                format!("fleet SSE upstream returned HTTP {}", status.as_u16())
            } else {
                snippet
            },
        );
    }

    let (tx, rx) = tokio::sync::mpsc::channel::<Result<axum::body::Bytes, std::io::Error>>(16);
    tokio::spawn(async move {
        let _permit = permit;
        loop {
            match resp.chunk().await {
                Ok(Some(chunk)) => {
                    if tx.send(Ok(chunk)).await.is_err() {
                        break;
                    }
                }
                Ok(None) => break,
                Err(err) => {
                    let _ = tx.send(Err(std::io::Error::other(err))).await;
                    break;
                }
            }
        }
    });

    let mut out = Response::new(Body::from_stream(ReceiverStream::new(rx)));
    *out.status_mut() = StatusCode::OK;
    out.headers_mut().insert(
        header::CONTENT_TYPE,
        axum::http::HeaderValue::from_static("text/event-stream; charset=utf-8"),
    );
    out.headers_mut().insert(
        header::CACHE_CONTROL,
        axum::http::HeaderValue::from_static("no-store"),
    );
    out.headers_mut().insert(
        header::HeaderName::from_static("x-accel-buffering"),
        axum::http::HeaderValue::from_static("no"),
    );
    out.headers_mut().insert(
        header::X_CONTENT_TYPE_OPTIONS,
        axum::http::HeaderValue::from_static("nosniff"),
    );
    out
}
