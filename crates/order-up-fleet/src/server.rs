//! HTTP, SSE, and read-only MCP Axum server for `order-up-fleet`.

use std::convert::Infallible;
use std::path::PathBuf;
#[cfg(test)]
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use axum::extract::{Query, State};
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use order_up_core::digest::{clamp_window_hours, FleetAnalyticsWindow};
use serde::Deserialize;
use serde_json::json;
use tokio::sync::{watch, OwnedSemaphorePermit, Semaphore};
use tokio_stream::{wrappers::IntervalStream, StreamExt};

use crate::auth::{AuthError, CallerIdentity, FleetAuthenticator};
use crate::config::{AuthPolicyConfig, SourceBinding};
use crate::engine::FleetEngine;
use crate::mcp::{handle_mcp_request, JsonRpcRequest};
use crate::warehouse::AnalyticsError;

const MAX_SSE_CLIENTS: usize = 64;
/// Margin strictly exceeding 1-second POSIX filesystem timestamp granularity so
/// a same-length in-place rewrite within the same timestamp tick can never
/// leave `mtime`/`ctime` unchanged once an entry is marked settled.
const POLICY_SETTLE_WINDOW: Duration = Duration::from_secs(2);

#[derive(Debug, Clone, PartialEq, Eq)]
struct FileStamp {
    len: u64,
    modified: Option<SystemTime>,
    #[cfg(unix)]
    dev: u64,
    #[cfg(unix)]
    ino: u64,
    #[cfg(unix)]
    mtime_sec: i64,
    #[cfg(unix)]
    mtime_nsec: i64,
    #[cfg(unix)]
    ctime_sec: i64,
    #[cfg(unix)]
    ctime_nsec: i64,
}

impl FileStamp {
    fn from_metadata(meta: &std::fs::Metadata) -> Self {
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            Self {
                len: meta.len(),
                modified: meta.modified().ok(),
                dev: meta.dev(),
                ino: meta.ino(),
                mtime_sec: meta.mtime(),
                mtime_nsec: meta.mtime_nsec(),
                ctime_sec: meta.ctime(),
                ctime_nsec: meta.ctime_nsec(),
            }
        }
        #[cfg(not(unix))]
        {
            Self {
                len: meta.len(),
                modified: meta.modified().ok(),
            }
        }
    }

    /// Returns true once the file's latest metadata change is strictly older
    /// than `settle_window`, guaranteeing any subsequent write will advance the
    /// stamp even on 1-second-resolution filesystems.
    fn is_settled(&self, now: SystemTime, settle_window: Duration) -> bool {
        let modified_settled = self
            .modified
            .and_then(|ts| now.duration_since(ts).ok())
            .is_some_and(|age| age >= settle_window);
        #[cfg(unix)]
        {
            let ctime = if self.ctime_sec >= 0 && self.ctime_nsec >= 0 {
                std::time::UNIX_EPOCH
                    .checked_add(Duration::new(self.ctime_sec as u64, self.ctime_nsec as u32))
            } else {
                None
            };
            let ctime_settled = ctime
                .and_then(|ts| now.duration_since(ts).ok())
                .is_some_and(|age| age >= settle_window);
            modified_settled && ctime_settled
        }
        #[cfg(not(unix))]
        {
            modified_settled
        }
    }
}

struct CachedPolicy {
    stamp: Option<FileStamp>,
    settled: bool,
    auth: Result<FleetAuthenticator, AuthError>,
}

fn load_policy_snapshot<F>(
    path: &std::path::Path,
    expected_sources: &[SourceBinding],
    settle_window: Duration,
    mut before_revalidate: F,
) -> CachedPolicy
where
    F: FnMut(usize),
{
    use std::io::Read as _;

    // Bind parsed bytes to the exact opened file descriptor, decide whether its
    // stamp was already settled BEFORE reading, and revalidate the path AFTER
    // reading. If the file changes on every retry, fail closed (`InvalidToken`)
    // instead of returning potentially revoked grants from a superseded file.
    const MAX_ATTEMPTS: usize = 3;
    for attempt in 0..MAX_ATTEMPTS {
        let Ok(mut file) = std::fs::File::open(path) else {
            return CachedPolicy {
                stamp: None,
                settled: false,
                auth: Err(AuthError::InvalidToken),
            };
        };
        let Ok(open_meta) = file.metadata() else {
            return CachedPolicy {
                stamp: None,
                settled: false,
                auth: Err(AuthError::InvalidToken),
            };
        };
        let open_stamp = FileStamp::from_metadata(&open_meta);
        let settled_before_read = open_stamp.is_settled(SystemTime::now(), settle_window);

        let mut raw = String::new();
        if file.read_to_string(&mut raw).is_err() {
            return CachedPolicy {
                stamp: None,
                settled: false,
                auth: Err(AuthError::InvalidToken),
            };
        }

        let auth = AuthPolicyConfig::parse_str(path, &raw)
            .map_err(|_| AuthError::InvalidToken)
            .and_then(|policy| {
                if policy.sources != expected_sources {
                    return Err(AuthError::InvalidToken);
                }
                FleetAuthenticator::from_policy(&policy).map_err(|_| AuthError::InvalidToken)
            });

        before_revalidate(attempt);

        let Ok(after_meta) = std::fs::metadata(path) else {
            return CachedPolicy {
                stamp: None,
                settled: false,
                auth: Err(AuthError::InvalidToken),
            };
        };
        let after_stamp = FileStamp::from_metadata(&after_meta);
        if after_stamp == open_stamp {
            return CachedPolicy {
                stamp: Some(open_stamp),
                settled: settled_before_read,
                auth,
            };
        }
    }
    CachedPolicy {
        stamp: None,
        settled: false,
        auth: Err(AuthError::InvalidToken),
    }
}

struct PolicyFileCache {
    path: PathBuf,
    sources: Vec<SourceBinding>,
    settle_window: Duration,
    state: watch::Sender<Arc<CachedPolicy>>,
    reload_lock: tokio::sync::Mutex<()>,
    #[cfg(test)]
    reloads: AtomicUsize,
}

impl PolicyFileCache {
    /// Initialize the cache empty so the first request performs a verified,
    /// handle-bound load from disk rather than pairing an earlier in-memory
    /// authenticator with a later file metadata stamp.
    fn new(path: PathBuf, sources: Vec<SourceBinding>) -> Self {
        Self::with_settle_window(path, sources, POLICY_SETTLE_WINDOW)
    }

    fn with_settle_window(
        path: PathBuf,
        sources: Vec<SourceBinding>,
        settle_window: Duration,
    ) -> Self {
        let (state, _) = watch::channel(Arc::new(CachedPolicy {
            stamp: None,
            settled: false,
            auth: Err(AuthError::InvalidToken),
        }));
        Self {
            path,
            sources,
            settle_window,
            state,
            reload_lock: tokio::sync::Mutex::new(()),
            #[cfg(test)]
            reloads: AtomicUsize::new(0),
        }
    }

    fn cached_if_settled(
        &self,
        stamp: &FileStamp,
    ) -> Option<Result<FleetAuthenticator, AuthError>> {
        let cached = self.state.borrow();
        if cached.settled && cached.stamp.as_ref() == Some(stamp) {
            Some(cached.auth.clone())
        } else {
            None
        }
    }

    async fn current(&self) -> Result<FleetAuthenticator, AuthError> {
        // Lock-free fast path when the file stamp is already settled and cached.
        if let Ok(meta) = tokio::fs::metadata(&self.path).await {
            let stamp = FileStamp::from_metadata(&meta);
            if let Some(auth) = self.cached_if_settled(&stamp) {
                return auth;
            }
        }

        // Serialize reloads so a delayed read can never overwrite a newer reload.
        let _reload_guard = self.reload_lock.lock().await;
        if let Ok(meta) = tokio::fs::metadata(&self.path).await {
            let stamp = FileStamp::from_metadata(&meta);
            if let Some(auth) = self.cached_if_settled(&stamp) {
                return auth;
            }
        }

        let path = self.path.clone();
        let expected_sources = self.sources.clone();
        let settle_window = self.settle_window;
        let loaded = tokio::task::spawn_blocking(move || {
            load_policy_snapshot(&path, &expected_sources, settle_window, |_| {})
        })
        .await
        .unwrap_or(CachedPolicy {
            stamp: None,
            settled: false,
            auth: Err(AuthError::InvalidToken),
        });

        #[cfg(test)]
        self.reloads.fetch_add(1, Ordering::Relaxed);

        let result = loaded.auth.clone();
        self.state.send_replace(Arc::new(loaded));
        result
    }
}

#[derive(Clone)]
pub struct FleetAppState {
    pub engine: Arc<FleetEngine>,
    pub auth: FleetAuthenticator,
    policy_file: Option<Arc<PolicyFileCache>>,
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

    /// Cache viewer grants in lock-free watch state and reload immediately
    /// whenever the policy file's metadata stamp changes (or fail closed if
    /// unreadable or source bindings drifted). Source changes still require a
    /// restart to rebuild projections against the new trust boundary.
    pub fn with_policy_file(mut self, path: PathBuf, sources: Vec<SourceBinding>) -> Self {
        self.policy_file = Some(Arc::new(PolicyFileCache::new(path, sources)));
        self
    }

    async fn current_auth(&self) -> Result<FleetAuthenticator, AuthError> {
        let Some(cache) = self.policy_file.as_ref() else {
            return Ok(self.auth.clone());
        };
        cache.current().await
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{SourceBinding, StaticTokenPolicy};
    use std::collections::{BTreeMap, BTreeSet};
    use time::OffsetDateTime;

    fn sample_policy(tokens: Vec<&str>) -> AuthPolicyConfig {
        let mut target_repositories = BTreeMap::new();
        target_repositories.insert("main".to_owned(), "org/repo".to_owned());
        AuthPolicyConfig {
            sources: vec![SourceBinding {
                prefix: "alice".to_owned(),
                kitchen_id: uuid::Uuid::new_v4().to_string(),
                dev_id: "alice".to_owned(),
                target_repositories,
            }],
            tokens: tokens
                .into_iter()
                .map(|tok| StaticTokenPolicy {
                    subject: tok.to_owned(),
                    token: tok.to_owned(),
                    allowed_repos: BTreeSet::from(["org/repo".to_owned()]),
                    allowed_developers: BTreeSet::from(["alice".to_owned()]),
                    metrics: false,
                })
                .collect(),
            jwt: None,
        }
    }

    #[tokio::test]
    async fn policy_file_cache_avoids_rereads_once_settled_and_observes_immediate_revocation() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("auth.json");
        let mut policy = sample_policy(vec!["tok-a", "tok-b"]);
        std::fs::write(&path, serde_json::to_vec(&policy).unwrap()).unwrap();
        let test_window = Duration::from_millis(60);
        let cache =
            PolicyFileCache::with_settle_window(path.clone(), policy.sources.clone(), test_window);

        // First call on an unsettled file loads from disk and does NOT pin the
        // unsettled stamp, so a second immediate check re-verifies revocation.
        let now = OffsetDateTime::now_utc();
        let auth0 = cache.current().await.unwrap();
        assert!(auth0.authenticate_header(Some("Bearer tok-b"), now).is_ok());
        assert_eq!(cache.reloads.load(Ordering::Relaxed), 1);

        // Wait past the test settle window.
        tokio::time::sleep(test_window + Duration::from_millis(20)).await;

        let auth1 = cache.current().await.unwrap();
        assert!(auth1.authenticate_header(Some("Bearer tok-b"), now).is_ok());
        let reloads_after_settle = cache.reloads.load(Ordering::Relaxed);
        assert_eq!(reloads_after_settle, 2);

        // Subsequent checks on the unchanged settled file must hit the cache with zero reloads.
        for _ in 0..5 {
            let auth = cache.current().await.unwrap();
            assert!(auth.authenticate_header(Some("Bearer tok-b"), now).is_ok());
        }
        assert_eq!(cache.reloads.load(Ordering::Relaxed), reloads_after_settle);

        // Immediate same-millisecond token revocation must be observed on the next check.
        policy.tokens.retain(|t| t.token != "tok-b");
        std::fs::write(&path, serde_json::to_vec(&policy).unwrap()).unwrap();
        let auth2 = cache.current().await.unwrap();
        assert!(auth2
            .authenticate_header(Some("Bearer tok-b"), now)
            .is_err());
        assert!(auth2.authenticate_header(Some("Bearer tok-a"), now).is_ok());
        assert!(cache.reloads.load(Ordering::Relaxed) > reloads_after_settle);

        // Removing the policy file fails closed immediately.
        std::fs::remove_file(&path).unwrap();
        assert!(cache.current().await.is_err());
    }

    #[test]
    fn policy_settle_window_exceeds_one_second_fs_granularity() {
        assert!(POLICY_SETTLE_WINDOW >= Duration::from_secs(2));
        let base = std::time::UNIX_EPOCH + Duration::from_secs(1_700_000_000);
        let stamp = FileStamp {
            len: 128,
            modified: Some(base),
            #[cfg(unix)]
            dev: 1,
            #[cfg(unix)]
            ino: 2,
            #[cfg(unix)]
            mtime_sec: 1_700_000_000,
            #[cfg(unix)]
            mtime_nsec: 0,
            #[cfg(unix)]
            ctime_sec: 1_700_000_000,
            #[cfg(unix)]
            ctime_nsec: 0,
        };
        assert!(!stamp.is_settled(base + Duration::from_millis(500), POLICY_SETTLE_WINDOW));
        assert!(!stamp.is_settled(base + Duration::from_secs(1), POLICY_SETTLE_WINDOW));
        assert!(stamp.is_settled(base + Duration::from_secs(2), POLICY_SETTLE_WINDOW));
    }

    #[test]
    fn policy_reload_fails_closed_when_stamp_mismatches_every_retry() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("auth.json");
        let policy = sample_policy(vec!["tok-a", "tok-b"]);
        std::fs::write(&path, serde_json::to_vec(&policy).unwrap()).unwrap();

        let mut revoked = policy.clone();
        revoked.tokens.retain(|t| t.token != "tok-b");
        let loaded =
            load_policy_snapshot(&path, &policy.sources, POLICY_SETTLE_WINDOW, |attempt| {
                // Mutate the policy file (changing its inode via atomic rename) right
                // before revalidation on every attempt while keeping `sources` identical
                // and valid so every read parses to `Ok(FleetAuthenticator)`; failing
                // closed on retry exhaustion must still deny the caller.
                let tmp = dir.path().join(format!("auth.tmp.{attempt}"));
                let mut next = revoked.clone();
                next.tokens.push(StaticTokenPolicy {
                    subject: format!("extra-{attempt}"),
                    token: format!("extra-tok-{attempt}"),
                    allowed_repos: BTreeSet::from(["org/repo".to_owned()]),
                    allowed_developers: BTreeSet::from(["alice".to_owned()]),
                    metrics: false,
                });
                std::fs::write(&tmp, serde_json::to_vec(&next).unwrap()).unwrap();
                std::fs::rename(&tmp, &path).unwrap();
            });

        assert!(loaded.stamp.is_none());
        assert!(!loaded.settled);
        assert!(matches!(loaded.auth, Err(AuthError::InvalidToken)));
        // Sanity check: the final file on disk IS valid (same `sources`) when stable.
        let stable = load_policy_snapshot(&path, &policy.sources, POLICY_SETTLE_WINDOW, |_| {});
        assert!(stable.auth.is_ok());
    }
}
