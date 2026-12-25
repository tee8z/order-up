//! HTTP, SSE, and read-only MCP Axum server for `order-up-fleet`.

use std::convert::Infallible;
use std::future::Future;
use std::path::PathBuf;
use std::pin::Pin;
#[cfg(test)]
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::task::{Context, Poll};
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
use sha2::{Digest, Sha256};
use tokio::sync::watch;
use tokio_stream::Stream;

use crate::auth::{AuthError, CallerIdentity, FleetAuthenticator};
use crate::config::{AuthPolicyConfig, LearningCohort, LearningGrant, SourceBinding};
use crate::engine::learning::Learning;
use crate::engine::verification::{
    evaluation::ShadowEvaluation, VerificationCohort, VerificationCounts,
};
use crate::engine::FleetEngine;
use crate::mcp::{handle_mcp_request, JsonRpcRequest};
use crate::warehouse::AnalyticsError;

const MAX_SSE_CLIENTS: usize = 64;
const MAX_POLICY_FILE_BYTES: u64 = 4 * 1024 * 1024;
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
        if open_meta.len() > MAX_POLICY_FILE_BYTES {
            return CachedPolicy {
                stamp: None,
                settled: false,
                auth: Err(AuthError::InvalidToken),
            };
        }

        let mut buf = Vec::with_capacity(open_meta.len().min(MAX_POLICY_FILE_BYTES) as usize);
        if (&mut file)
            .take(MAX_POLICY_FILE_BYTES + 1)
            .read_to_end(&mut buf)
            .is_err()
            || buf.len() as u64 > MAX_POLICY_FILE_BYTES
        {
            return CachedPolicy {
                stamp: None,
                settled: false,
                auth: Err(AuthError::InvalidToken),
            };
        }
        let Ok(raw) = String::from_utf8(buf) else {
            return CachedPolicy {
                stamp: None,
                settled: false,
                auth: Err(AuthError::InvalidToken),
            };
        };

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
            if let Some(hit) = self.cached_if_settled(&stamp) {
                return hit;
            }
        }

        // Serialize reloads so a delayed read can never overwrite a newer reload.
        let _reload_guard = self.reload_lock.lock().await;
        if let Ok(meta) = tokio::fs::metadata(&self.path).await {
            let stamp = FileStamp::from_metadata(&meta);
            if let Some(hit) = self.cached_if_settled(&stamp) {
                return hit;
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

struct FleetAppStateInner {
    engine: Arc<FleetEngine>,
    auth: FleetAuthenticator,
    policy_file: Option<PolicyFileCache>,
    refreshed: watch::Sender<()>,
    subscribers: tokio::sync::Semaphore,
}

#[derive(Clone)]
pub struct FleetAppState(Arc<FleetAppStateInner>);

impl FleetAppState {
    pub fn new(engine: Arc<FleetEngine>, auth: FleetAuthenticator) -> Self {
        Self(Arc::new(FleetAppStateInner {
            engine,
            auth,
            policy_file: None,
            refreshed: watch::channel(()).0,
            subscribers: tokio::sync::Semaphore::new(MAX_SSE_CLIENTS),
        }))
    }

    /// Cache viewer grants in lock-free watch state and reload immediately
    /// whenever the policy file's metadata stamp changes (or fail closed if
    /// unreadable or source bindings drifted). Source changes still require a
    /// restart to rebuild projections against the new trust boundary.
    pub fn with_policy_file(self, path: PathBuf, sources: Vec<SourceBinding>) -> Self {
        Self(Arc::new(FleetAppStateInner {
            engine: self.0.engine.clone(),
            auth: self.0.auth.clone(),
            policy_file: Some(PolicyFileCache::new(path, sources)),
            refreshed: watch::channel(()).0,
            subscribers: tokio::sync::Semaphore::new(MAX_SSE_CLIENTS),
        }))
    }

    /// Remaining concurrent SSE stream slots derived atomically from `sse_clients_connected`.
    pub fn available_sse_slots(&self) -> usize {
        let active = self
            .0
            .engine
            .metrics
            .sse_clients_connected
            .load(Ordering::Acquire)
            .max(0) as usize;
        MAX_SSE_CLIENTS.saturating_sub(active)
    }

    /// Long polls consume a permit only after the initial authorization and
    /// version check. These permits are independent of dashboard SSE streams.
    pub fn available_learning_slots(&self) -> usize {
        self.0.subscribers.available_permits()
    }

    async fn current_auth(&self) -> Result<FleetAuthenticator, AuthError> {
        let Some(cache) = self.0.policy_file.as_ref() else {
            return Ok(self.0.auth.clone());
        };
        cache.current().await
    }

    /// Share the existing replica poll, including quiet and failed polls.
    pub async fn run_watcher(&self, shutdown: tokio_util::sync::CancellationToken) {
        self.0
            .engine
            .run_watcher_with(shutdown, || async {
                if self.reconcile_learning().await.is_err() {
                    eprintln!("order-up-fleet: learning refresh unavailable");
                }
            })
            .await;
    }

    /// Replace private contributions. No credentials are retained by the trainer.
    pub async fn reconcile_learning(&self) -> anyhow::Result<()> {
        let result = self.refresh_learning().await;
        self.0.refreshed.send_replace(());
        result
    }

    async fn refresh_learning(&self) -> anyhow::Result<()> {
        let mut learning = self.0.engine.learning.clone().lock_owned().await;
        let Ok(auth) = self.current_auth().await else {
            learning.clear();
            return Ok(());
        };
        let update = Learning::refresh(learning, &self.0.engine, &auth).await?;
        if self
            .current_auth()
            .await
            .is_ok_and(|a| a.learning_sources().eq(auth.learning_sources()))
        {
            update.publish();
        }
        Ok(())
    }

    /// Internal pre-publication counts. Recheck live permissions and replica
    /// freshness at consumption, even if no poll has run since a policy change.
    pub async fn organization_counts_for(
        &self,
        token: &str,
        recipient: &str,
        repository: &str,
        cohort: &LearningCohort,
    ) -> Option<VerificationCounts> {
        let learning = self.0.engine.learning.lock().await;
        let auth = self.current_auth().await.ok()?;
        let caller = auth.authenticate_token(token, self.0.engine.now()).ok()?;
        learning.organization_counts(
            &self.0.engine,
            &auth,
            &caller,
            recipient,
            repository,
            cohort,
        )
    }

    /// Internal trainer read only. Refresh authentication and the independent
    /// learning grant at both boundaries, including on a quiet replica.
    pub async fn verification_counts_for(
        &self,
        token: &str,
        kitchen: &str,
        repo: &str,
        cohort: &VerificationCohort<'_>,
    ) -> anyhow::Result<Option<VerificationCounts>> {
        self.with_learning_grant(token, kitchen, repo, async |caller, grant| {
            self.0
                .engine
                .verification_counts_for(caller, grant, cohort)
                .await
        })
        .await
    }

    /// In-process only. Small groups must never be exposed through Fleet
    /// delivery, HTTP, MCP, telemetry, or warehouse projections.
    pub async fn shadow_evaluation_for(
        &self,
        token: &str,
        kitchen: &str,
        repo: &str,
        cohort: &LearningCohort,
    ) -> anyhow::Result<Option<ShadowEvaluation>> {
        self.with_learning_grant(token, kitchen, repo, async |caller, grant| {
            if !grant.cohorts.contains(cohort) {
                return Ok(None);
            }
            self.0
                .engine
                .shadow_evaluation(caller, grant, &cohort.into())
                .await
        })
        .await
    }

    async fn with_learning_grant<T>(
        &self,
        token: &str,
        kitchen: &str,
        repo: &str,
        read: impl std::ops::AsyncFnOnce(&CallerIdentity, &LearningGrant) -> anyhow::Result<Option<T>>,
    ) -> anyhow::Result<Option<T>> {
        let authorize = || async {
            let auth = self.current_auth().await.ok()?;
            let caller = auth.authenticate_token(token, self.0.engine.now()).ok()?;
            let grant = auth.learning_grant(&caller.subject, kitchen, repo)?;
            (grant.expires_at_unix > self.0.engine.now().unix_timestamp())
                .then(|| (caller, grant.clone()))
        };
        let Some((caller, grant)) = authorize().await else {
            return Ok(None);
        };
        let output = read(&caller, &grant).await?;
        if authorize().await != Some((caller, grant)) {
            return Ok(None);
        }
        Ok(output)
    }

    async fn authenticate_header_value(
        &self,
        auth_header: Option<&str>,
    ) -> Result<CallerIdentity, Response> {
        let auth_res = self.current_auth().await;
        match auth_res.and_then(|auth| auth.authenticate_header(auth_header, self.0.engine.now())) {
            Ok(identity) => Ok(identity),
            Err(err) => {
                self.0
                    .engine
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

    async fn authenticate(&self, headers: &HeaderMap) -> Result<CallerIdentity, Response> {
        let auth_header = headers
            .get(header::AUTHORIZATION)
            .and_then(|v| v.to_str().ok());
        self.authenticate_header_value(auth_header).await
    }
}

pub fn router(state: FleetAppState) -> Router {
    Router::new()
        .route("/ready", get(ready))
        .route("/metrics", get(metrics))
        .route("/api/v1/fleet/digest", get(fleet_digest))
        .route("/api/v1/fleet/delivery", get(fleet_delivery))
        .route("/api/v1/fleet/learning", get(fleet_learning))
        .route("/api/v1/fleet/timeline", get(fleet_timeline))
        .route("/api/v1/fleet/analytics", get(fleet_analytics))
        .route("/api/v1/fleet/evals", get(fleet_analytics))
        .route("/api/v1/fleet/stream", get(fleet_stream))
        .route("/mcp", post(mcp_endpoint))
        .with_state(state)
}

// Private long poll. Watch messages contain no data. Every response,
// including a timeout, must pass a fresh policy and replica check.
async fn fleet_learning(State(state): State<FleetAppState>, headers: HeaderMap) -> Response {
    let result = tokio::time::timeout(Duration::from_secs(25), learning_response(&state, &headers))
        .await
        .unwrap_or(Err(StatusCode::SERVICE_UNAVAILABLE))
        .unwrap_or_else(IntoResponse::into_response);
    ([(header::CACHE_CONTROL, "private, no-store")], result).into_response()
}

async fn learning_response(
    state: &FleetAppState,
    headers: &HeaderMap,
) -> Result<Response, StatusCode> {
    use tokio::time::{timeout_at, Instant};
    let one = |key: &str| {
        let mut values = headers.get_all(key).iter();
        let first = values
            .next()
            .map(|v| v.to_str())
            .transpose()
            .map_err(|_| StatusCode::BAD_REQUEST)?;
        if values.next().is_some() {
            return Err(StatusCode::BAD_REQUEST);
        }
        Ok(first)
    };
    let token = one("authorization")?
        .and_then(|s| s.strip_prefix("Bearer "))
        .filter(|s| !s.is_empty())
        .ok_or(StatusCode::UNAUTHORIZED)?;
    let after = one("x-fleet-after")?
        .map(str::parse::<u64>)
        .transpose()
        .map_err(|_| StatusCode::BAD_REQUEST)?;
    let mut updates = state.0.refreshed.subscribe();
    let deadline = Instant::now() + Duration::from_secs(20);
    let mut slot = None;
    loop {
        let auth = state
            .current_auth()
            .await
            .map_err(|_| StatusCode::FORBIDDEN)?;
        auth.delivery_caller(token)
            .ok_or(StatusCode::UNAUTHORIZED)?;
        let snapshot = {
            let learning = state.0.engine.learning.lock().await;
            let current = state
                .current_auth()
                .await
                .map_err(|_| StatusCode::FORBIDDEN)?;
            learning
                .snapshot(&state.0.engine, &current, token)
                .ok_or(StatusCode::FORBIDDEN)?
        };
        if after.is_none_or(|v| v < snapshot.version) {
            return Ok(Json(snapshot).into_response());
        }
        if after != Some(snapshot.version) {
            return Err(StatusCode::CONFLICT);
        }
        if Instant::now() >= deadline {
            return Ok(StatusCode::NO_CONTENT.into_response());
        }
        if slot.is_none() {
            slot = Some(
                state
                    .0
                    .subscribers
                    .try_acquire()
                    .map_err(|_| StatusCode::TOO_MANY_REQUESTS)?,
            );
        }
        let _ = timeout_at(deadline, updates.changed()).await;
    }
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
    let body = state.0.engine.render_metrics().await;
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
    let snapshot = state.0.engine.snapshot_for(&caller, hours).await;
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
    let now = state.0.engine.now();
    let data = state.0.engine.timeline_sources(&caller, &query, now).await;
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
    let now = state.0.engine.now();
    let (sources, partial) = state.0.engine.delivery_sources(&caller, now).await;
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
        .0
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
    metrics: Arc<crate::engine::FleetMetrics>,
}

impl SseClientGuard {
    fn try_acquire(metrics: Arc<crate::engine::FleetMetrics>) -> Option<Self> {
        let limit = MAX_SSE_CLIENTS as i64;
        let mut current = metrics.sse_clients_connected.load(Ordering::Acquire);
        loop {
            if current >= limit {
                return None;
            }
            match metrics.sse_clients_connected.compare_exchange_weak(
                current,
                current + 1,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return Some(Self { metrics }),
                Err(observed) => current = observed,
            }
        }
    }
}

impl Drop for SseClientGuard {
    fn drop(&mut self) {
        self.metrics
            .sse_clients_connected
            .fetch_sub(1, Ordering::AcqRel);
    }
}

struct Sha256Writer(Sha256);

impl std::io::Write for Sha256Writer {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.update(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

enum TickOutcome {
    Revoked,
    Unchanged,
    Event(Event),
}

struct FleetSseState {
    state: FleetAppState,
    caller: CallerIdentity,
    auth_header: Option<String>,
    hours: u32,
    _guard: SseClientGuard,
    last_digest: Option<[u8; 32]>,
}

impl FleetSseState {
    async fn evaluate_tick(mut self) -> (Self, TickOutcome) {
        let Ok(current) = self
            .state
            .authenticate_header_value(self.auth_header.as_deref())
            .await
        else {
            return (self, TickOutcome::Revoked);
        };
        if current != self.caller {
            return (self, TickOutcome::Revoked);
        }

        let mut snapshot = self.state.0.engine.snapshot_for(&current, self.hours).await;
        let observed_at = std::mem::take(&mut snapshot.observed_at);
        snapshot.digest.observed_at.clear();
        let mut digest_writer = Sha256Writer(Sha256::new());
        if serde_json::to_writer(&mut digest_writer, &snapshot).is_err() {
            return (self, TickOutcome::Unchanged);
        }
        let digest: [u8; 32] = digest_writer.0.finalize().into();
        if self.last_digest == Some(digest) {
            return (self, TickOutcome::Unchanged);
        }
        self.last_digest = Some(digest);
        snapshot.digest.observed_at = observed_at.clone();
        snapshot.observed_at = observed_at;
        let Ok(payload) = serde_json::to_string(&snapshot) else {
            return (self, TickOutcome::Unchanged);
        };
        (
            self,
            TickOutcome::Event(Event::default().event("fleet").data(payload)),
        )
    }
}

type TickFuture = Pin<Box<dyn Future<Output = (FleetSseState, TickOutcome)> + Send>>;

enum FleetSsePhase {
    WaitingTick(FleetSseState),
    Evaluating(TickFuture),
    Done,
}

struct FleetSseStream {
    ticks: tokio::time::Interval,
    phase: FleetSsePhase,
}

impl Stream for FleetSseStream {
    type Item = Result<Event, Infallible>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        loop {
            match std::mem::replace(&mut self.phase, FleetSsePhase::Done) {
                FleetSsePhase::Done => return Poll::Ready(None),
                FleetSsePhase::WaitingTick(sse_state) => match self.ticks.poll_tick(cx) {
                    Poll::Pending => {
                        self.phase = FleetSsePhase::WaitingTick(sse_state);
                        return Poll::Pending;
                    }
                    Poll::Ready(_) => {
                        self.phase = FleetSsePhase::Evaluating(Box::pin(sse_state.evaluate_tick()));
                    }
                },
                FleetSsePhase::Evaluating(mut fut) => match fut.as_mut().poll(cx) {
                    Poll::Pending => {
                        self.phase = FleetSsePhase::Evaluating(fut);
                        return Poll::Pending;
                    }
                    Poll::Ready((sse_state, outcome)) => match outcome {
                        TickOutcome::Revoked => {
                            self.phase = FleetSsePhase::Done;
                            return Poll::Ready(None);
                        }
                        TickOutcome::Unchanged => {
                            self.phase = FleetSsePhase::WaitingTick(sse_state);
                        }
                        TickOutcome::Event(event) => {
                            self.phase = FleetSsePhase::WaitingTick(sse_state);
                            return Poll::Ready(Some(Ok(event)));
                        }
                    },
                },
            }
        }
    }
}

async fn fleet_stream(
    State(state): State<FleetAppState>,
    headers: HeaderMap,
    Query(params): Query<DigestParams>,
) -> Response {
    let auth_header = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .map(str::to_owned);
    let caller = match state
        .authenticate_header_value(auth_header.as_deref())
        .await
    {
        Ok(c) => c,
        Err(resp) => return resp,
    };
    let Some(guard) = SseClientGuard::try_acquire(state.0.engine.metrics.clone()) else {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            [(header::CACHE_CONTROL, "no-store")],
            Json(json!({ "error": "too many concurrent fleet SSE clients" })),
        )
            .into_response();
    };

    let hours = clamp_window_hours(params.hours);
    // Fixed sampling avoids leaking hidden database writes through the timing
    // of global wakeups. Pull directly from the response stream so revocation
    // cannot leave a queue of sensitive events waiting behind a slow client.
    let mut ticks = tokio::time::interval(Duration::from_secs(1));
    ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let stream = FleetSseStream {
        ticks,
        phase: FleetSsePhase::WaitingTick(FleetSseState {
            state,
            caller,
            auth_header,
            hours,
            _guard: guard,
            last_digest: None,
        }),
    };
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
    let reply = handle_mcp_request(&state.0.engine, &caller, req).await;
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
            learning_grants: vec![],
            delivery_tokens: vec![],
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

    #[test]
    fn sse_client_guard_enforces_atomic_cap_and_releases_on_drop() {
        let metrics = Arc::new(crate::engine::FleetMetrics::default());
        let mut guards = Vec::new();
        for _ in 0..MAX_SSE_CLIENTS {
            guards.push(
                SseClientGuard::try_acquire(metrics.clone()).expect("slot below cap succeeds"),
            );
        }
        assert_eq!(
            metrics.sse_clients_connected.load(Ordering::Acquire),
            MAX_SSE_CLIENTS as i64
        );
        assert!(
            SseClientGuard::try_acquire(metrics.clone()).is_none(),
            "cap must reject over-limit streams atomically"
        );
        guards.pop();
        assert_eq!(
            metrics.sse_clients_connected.load(Ordering::Acquire),
            (MAX_SSE_CLIENTS - 1) as i64
        );
        let reopened = SseClientGuard::try_acquire(metrics.clone());
        assert!(reopened.is_some());
        drop(reopened);
        drop(guards);
        assert_eq!(metrics.sse_clients_connected.load(Ordering::Acquire), 0);
    }

    #[test]
    fn load_policy_snapshot_rejects_oversized_files() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("huge.json");
        let file = std::fs::File::create(&path).unwrap();
        file.set_len(MAX_POLICY_FILE_BYTES + 1).unwrap();
        let loaded = load_policy_snapshot(&path, &[], POLICY_SETTLE_WINDOW, |_| {});
        assert!(loaded.stamp.is_none());
        assert!(matches!(loaded.auth, Err(AuthError::InvalidToken)));
    }

    #[tokio::test]
    async fn sse_tick_deduplicates_unchanged_snapshots_and_emits_on_clock_drift() {
        let dir = tempfile::tempdir().unwrap();
        let store_dir = dir.path().join("store");
        std::fs::create_dir_all(&store_dir).unwrap();
        let policy = sample_policy(vec!["tok-a"]);
        let mut config = crate::config::EngineConfig::new(dir.path().join("work"));
        config.sources = crate::config::SourceRegistry::new(&policy.sources).unwrap();
        let base_now = time::macros::datetime!(2026-12-20 12:00:00 UTC);
        let engine = FleetEngine::with_fixed_now(
            Arc::new(crate::storage::LocalLtxStore::new(store_dir)),
            config,
            base_now,
        );
        // Seed a stale replica whose health bucket stays Stale while lag_secs increases.
        engine.seed_test_replica_synced_at(
            "alice",
            "org/repo",
            base_now - time::Duration::hours(2),
        );
        let auth = FleetAuthenticator::from_policy(&policy).unwrap();
        let state = FleetAppState::new(engine.clone(), auth);
        let caller = state
            .authenticate_header_value(Some("Bearer tok-a"))
            .await
            .unwrap();
        let guard = SseClientGuard::try_acquire(engine.metrics.clone()).unwrap();
        let sse = FleetSseState {
            state,
            caller,
            auth_header: Some("Bearer tok-a".to_owned()),
            hours: 24,
            _guard: guard,
            last_digest: None,
        };
        let (sse, first) = sse.evaluate_tick().await;
        assert!(matches!(first, TickOutcome::Event(_)));
        assert!(sse.last_digest.is_some());
        let (sse, second) = sse.evaluate_tick().await;
        assert!(matches!(second, TickOutcome::Unchanged));

        // Advancing the clock changes lag_secs even though the replica is already stale
        // and no new LTX transaction arrived; SSE must emit the updated snapshot.
        engine.advance_test_clock(60);
        let (mut sse, third) = sse.evaluate_tick().await;
        assert!(matches!(third, TickOutcome::Event(_)));

        sse.auth_header = Some("Bearer revoked".to_owned());
        let (_sse, fourth) = sse.evaluate_tick().await;
        assert!(matches!(fourth, TickOutcome::Revoked));
    }
}
