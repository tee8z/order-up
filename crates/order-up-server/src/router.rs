//! Unified Axum router with strict Host (`421`), read-only (`405`), browser CSRF (`403`),
//! and loopback local-API write guards (`403`).

use axum::extract::{Request, State};
use axum::http::{header, HeaderMap, HeaderValue, Method, StatusCode};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::Router;
use order_up_board::web::host_name;

use crate::actor::{VerifiedHost, VerifiedObserverScope};
use crate::state::AppState;
use crate::{api, fleet, metrics, pages, sse};

/// Non-simple custom header required on all local loopback `/api/v1/*` write calls so
/// HTML forms and simple CORS requests can never trigger local API mutations.
pub const LOCAL_API_HEADER: &str = "x-order-up-local";
/// Legacy alias accepted during the orderup -> order-up transition.
pub const LEGACY_ORDERUP_LOCAL_API_HEADER: &str = "x-orderup-local";
/// Optional local runtime token header verified in constant time when an API token is configured.
pub const LOCAL_API_TOKEN_HEADER: &str = "x-order-up-token";
/// Legacy token header alias accepted during the orderup -> order-up transition.
pub const LEGACY_ORDERUP_LOCAL_API_TOKEN_HEADER: &str = "x-orderup-token";

/// Builds the complete router for `order-up-server` (strictly read-only when
/// `state.is_read_only()`, or guarded read-write when `--read-write` is enabled).
pub fn router(state: AppState) -> Router {
    Router::new()
        // Health & observability
        .route("/ready", get(metrics::ready))
        .route("/metrics", get(metrics::metrics))
        // HTML views & htmx fragments
        .route("/", get(pages::orders::page))
        .route("/fragments/orders", get(pages::orders::fragment))
        .route("/git-queue/approve", post(pages::git_queue::approve))
        .route("/calls", get(pages::calls::page))
        .route("/fragments/calls", get(pages::calls::fragment))
        .route("/flow", get(pages::flow::page))
        .route("/flow/{kind}", get(pages::flow::page_by_kind))
        .route("/fragments/flow", get(pages::flow::fragment))
        .route("/orders/{id}", get(pages::order::order_page))
        .route(
            "/orders/{id}/record",
            post(pages::order::record_station_form),
        )
        .route("/orders/{id}/amend", post(pages::order::amend_order_form))
        .route(
            "/orders/{id}/offers/decide",
            post(pages::order::decide_offer_form),
        )
        .route("/runs/{id}", get(pages::order::run_page))
        .route("/workstreams", get(pages::workstreams::page))
        .route("/fragments/workstreams", get(pages::workstreams::fragment))
        .route(
            "/workstreams/{issue_ref}",
            get(pages::workstreams::history_page),
        )
        .route("/signals", get(pages::signals::page))
        .route("/fragments/signals", get(pages::signals::fragment))
        .route("/evals", get(pages::evals::page))
        .route("/evals/run", post(pages::evals::launch_form))
        .route("/health", get(pages::health::page))
        .route(
            "/health/promote-rule",
            post(pages::health::promote_rule_form),
        )
        .route("/health/consolidate", post(pages::health::consolidate_form))
        .route("/providers", get(pages::providers::page))
        // Real-time Server-Sent Events streams
        .route("/events/orders", get(sse::orders_events))
        .route("/events/flow", get(sse::flow_events))
        .route("/events/signals", get(sse::signals_events))
        .route("/events/workstreams", get(sse::workstreams_events))
        .route("/events/calls", get(sse::calls_events))
        // Composed builder-board (LAB-84 preserved cleanly with zero duplication)
        .route("/builder", get(pages::builder::redirect_slash))
        .route("/builder/", get(pages::builder::page))
        .route("/builder/board", get(pages::builder::fragment))
        .route("/builder/events", get(sse::builder_events))
        .route("/builder/api/board.json", get(pages::builder::json))
        .route("/builder/api/health.json", get(pages::health::json))
        .route("/builder/api/events", get(sse::builder_api_events))
        // Static embedded assets
        .route("/assets/order-up.css", get(pages::order_up_css))
        .route("/assets/orderup.css", get(pages::order_up_css))
        .route("/assets/board.css", get(pages::board_css))
        .route("/assets/htmx-4.0.0.min.js", get(pages::htmx_js))
        .route("/assets/live-sse.js", get(pages::live_sse_js))
        .route("/favicon.ico", get(|| async { StatusCode::NO_CONTENT }))
        // Loopback JSON API (/api/v1/*)
        .route("/api/v1/summary", get(api::summary))
        .route("/api/v1/digest", get(api::digest))
        .route("/api/v1/overview", get(api::overview))
        .route("/api/v1/flow", get(api::flow))
        .route(
            "/api/v1/orders",
            get(api::list_orders).post(api::create_order),
        )
        .route("/api/v1/orders/{id}", get(api::order_detail))
        .route(
            "/api/v1/orders/by-run/{run_id}",
            get(api::order_detail_by_run),
        )
        .route("/api/v1/desk", post(api::order_desk))
        .route("/api/v1/orders/{id}/record", post(api::record_station))
        .route("/api/v1/orders/{id}/amend", post(api::amend_route))
        .route("/api/v1/orders/{id}/offers/decide", post(api::decide_offer))
        .route("/api/v1/orders/{id}/splits/begin", post(api::begin_split))
        .route("/api/v1/orders/{id}/splits/finish", post(api::finish_split))
        .route("/api/v1/backfill", post(api::backfill_runs))
        .route("/api/v1/rpc", post(api::controller_rpc))
        .route("/api/v1/mcp/advisor", post(api::advisor_mcp))
        .route("/api/v1/runs", get(api::list_runs).post(api::enqueue_run))
        .route("/api/v1/runs/attach", post(api::attach_run_session))
        .route("/api/v1/cluster", get(api::cluster_status))
        .route(
            "/api/v1/cluster/sandboxes/{name}/stop",
            post(api::stop_cluster_sandbox),
        )
        .route(
            "/api/v1/cluster/workers/spawn",
            post(api::spawn_cluster_worker),
        )
        .route(
            "/api/v1/cluster/workers/{name}/cancel",
            post(api::cancel_cluster_worker),
        )
        .route("/api/v1/board", get(api::board_snapshot))
        .route("/api/v1/intake", post(api::promote_intake))
        .route("/api/v1/titles", post(api::refresh_titles))
        .route(
            "/api/v1/delivery",
            post(crate::delivery_api::delivery_times),
        )
        .route(
            "/api/v1/phase/activity",
            post(api::record_phase_activity).delete(api::clear_phase_activity),
        )
        .route(
            "/api/v1/phase/deployment",
            post(api::record_phase_deployment),
        )
        .route(
            "/api/v1/browser-review/reply",
            post(api::record_browser_review_reply),
        )
        .route(
            "/api/v1/browser-review/check",
            post(api::record_browser_review_check),
        )
        .route("/api/v1/runs/{id}", get(api::run_detail))
        .route("/api/v1/runs/{id}/pr-status", get(api::run_pr_status))
        .route("/api/v1/runs/{id}/coder-shadow", get(api::coder_shadow))
        .route("/api/v1/runs/{id}/trace", get(api::execution_trace))
        .route(
            "/api/v1/runs/{id}/runtime-trace",
            get(api::run_runtime_trace),
        )
        .route(
            "/api/v1/runs/{id}/visual-artifacts",
            get(api::run_visual_artifacts),
        )
        .route(
            "/api/v1/runs/{id}/visual-artifacts/{artifact_id}",
            get(api::run_visual_artifact_bytes),
        )
        .route("/api/v1/runs/{id}/checkpoints", get(api::run_checkpoints))
        .route("/api/v1/runs/{id}/shares", post(api::post_run_share))
        .route(
            "/api/v1/runs/{id}/shares/{item_id}",
            get(api::get_run_share),
        )
        .route("/api/v1/runs/{id}/reply", post(api::reply_run_question))
        .route("/api/v1/paseo/threads/runs", get(api::paseo_thread_runs))
        .route(
            "/api/v1/paseo/threads/runs/{id}",
            get(api::paseo_thread_run_detail),
        )
        .route(
            "/api/v1/paseo/threads/runs/{id}/attempts/{agent_id}/transcript",
            get(api::paseo_thread_attempt_transcript),
        )
        .route(
            "/api/v1/paseo/threads/runs/{id}/runtime-trace",
            get(api::paseo_thread_run_runtime_trace),
        )
        .route(
            "/api/v1/paseo/threads/runs/{id}/visual-artifacts",
            get(api::paseo_thread_run_visual_artifacts),
        )
        .route(
            "/api/v1/paseo/threads/runs/{id}/visual-artifacts/{artifact_id}",
            get(api::paseo_thread_run_visual_artifact_bytes),
        )
        .route(
            "/api/v1/paseo/threads/runs/{id}/ack",
            post(api::paseo_thread_ack),
        )
        .route(
            "/api/v1/paseo/threads/events",
            get(sse::paseo_thread_events),
        )
        .route("/api/v1/workstreams", get(api::workstreams))
        .route(
            "/api/v1/workstreams/{issue_ref}",
            get(api::workstream_history),
        )
        .route("/api/v1/signals", get(api::signals))
        .route("/api/v1/builder", get(api::builder))
        .route("/assets/repository-timeline.js", get(pages::timeline_js))
        .route("/assets/repository-timeline.css", get(pages::timeline_css))
        .route("/api/v1/timeline", get(crate::timeline::page))
        .route("/api/v1/fleet/timeline", get(fleet::timeline))
        .route("/api/v1/health", get(api::health_json))
        .route("/api/v1/kitchen", get(api::kitchen_identity))
        .route(
            "/api/v1/replication",
            get(crate::replication::replication_status),
        )
        .route("/api/v1/events", post(api::ingest_controller_events))
        .route("/api/v1/events/tokens", post(api::mint_observer_token))
        .route("/api/v1/job-events", post(api::ingest_job_events))
        .route("/api/v1/job-events/bind-thread", post(api::bind_job_thread))
        .route("/api/v1/intervals", get(api::query_intervals))
        .route("/api/v1/tests", get(api::tests_health))
        .route("/api/v1/land-queue", get(api::land_queue))
        .route(
            "/api/v1/verification-receipts",
            get(api::verification_receipts),
        )
        .route("/api/lessons", get(api::lessons))
        .route("/api/v1/lessons", get(api::lessons))
        .route("/api/review-checks", get(api::review_checks))
        .route("/api/v1/review-checks", get(api::review_checks))
        .route("/api/friction", get(api::coder_friction))
        .route("/api/v1/friction", get(api::coder_friction))
        .route("/api/usage", get(api::usage))
        .route("/api/v1/usage", get(api::usage))
        .route(
            "/api/lessons/consolidation-brief",
            get(api::consolidation_brief),
        )
        .route(
            "/api/v1/lessons/consolidation-brief",
            get(api::consolidation_brief),
        )
        .route("/api/v1/fleet/digest", get(fleet::digest))
        .route("/api/v1/fleet/delivery", get(fleet::delivery))
        .route("/api/v1/fleet/analytics", get(fleet::analytics))
        .route("/api/v1/fleet/evals", get(fleet::evals))
        .route("/api/v1/fleet/stream", get(fleet::stream))
        .route("/api/v1/evals/preflight", get(api::evals_preflight))
        .route("/api/v1/evals/catalog", get(api::evals_catalog))
        .route("/api/v1/evals/runs", get(api::evals_runs))
        .route("/api/v1/evals/runs/{id}", get(api::eval_run_detail))
        .route("/api/v1/evals/run", post(api::launch_eval_run))
        .route("/api/v1/autonomy", get(api::autonomy))
        .route("/api/v1/quality-scores", get(api::quality_scores))
        .route("/api/v1/models/performance", get(api::models_performance))
        .route("/api/v1/schedule", get(api::schedule_snapshot))
        .route("/api/v1/providers", get(api::providers))
        .route(
            "/api/v1/providers/connections",
            get(api::provider_connections),
        )
        .route("/api/v1/providers/{id}/verify", post(api::verify_provider))
        .route(
            "/api/v1/providers/onboarding/start",
            post(api::start_provider_onboarding),
        )
        .route(
            "/api/v1/providers/onboarding/{session_id}",
            get(api::get_provider_onboarding),
        )
        .route(
            "/api/v1/providers/onboarding/{session_id}/submit",
            post(api::submit_provider_onboarding),
        )
        .route(
            "/api/v1/providers/onboarding/{session_id}/cancel",
            post(api::cancel_provider_onboarding),
        )
        .route("/api/v1/operations/{id}", get(api::operation_status))
        .route(
            "/api/v1/workflow-proposals/scopes",
            post(api::authorize_workflow_proposal_scope),
        )
        .route(
            "/api/v1/workflow-proposals",
            post(api::submit_workflow_proposal),
        )
        .route(
            "/api/v1/workflow-proposals/runs/{run_id}/continue",
            post(api::continue_workflow_proposal_after_scope),
        )
        .route(
            "/api/v1/workflow-proposals/runs/{run_id}/ingest",
            post(api::ingest_pending_workflow_proposal),
        )
        .route(
            "/api/v1/workflow-proposals/{id}",
            get(api::get_workflow_proposal),
        )
        .route(
            "/api/v1/workflow-proposals/{id}/review",
            get(api::get_workflow_proposal_review),
        )
        .route(
            "/api/v1/workflow-proposals/{id}/approve",
            post(api::approve_workflow_proposal),
        )
        .route(
            "/api/v1/workflow-proposals/{id}/handoff",
            post(api::handoff_workflow_proposal),
        )
        .route(
            "/api/v1/workflow-proposals/{id}/reconcile",
            post(api::reconcile_workflow_proposal),
        )
        // Outer middleware order: count -> Host allow-list (421) -> write/CSRF guard (405/403)
        .layer(middleware::from_fn_with_state(
            state.clone(),
            write_security_guard,
        ))
        .layer(middleware::from_fn_with_state(state.clone(), known_host))
        .layer(middleware::from_fn_with_state(
            state.clone(),
            count_requests,
        ))
        .with_state(state)
}

/// The cluster listener exposes only authenticated job observations. The full
/// controller API, including token issuance, stays on the loopback router.
pub fn job_events_router(state: AppState) -> Router {
    Router::new()
        .route("/api/v1/job-events", post(api::ingest_job_events))
        .layer(middleware::from_fn_with_state(
            state.clone(),
            write_security_guard,
        ))
        .layer(middleware::from_fn_with_state(state.clone(), known_host))
        .layer(middleware::from_fn_with_state(
            state.clone(),
            count_requests,
        ))
        .with_state(state)
}

/// Strictly read-only Prometheus and readiness router for an optional
/// `--metrics-listen` address (for example `0.0.0.0:8743` in Kubernetes).
///
/// Serves only `GET`/`HEAD` on `/metrics` and `/ready` so cluster scrapers can
/// reach metrics by Pod IP without exposing `/api/v1/*` or HTML pages off
/// loopback.
pub fn metrics_router(state: AppState) -> Router {
    Router::new()
        .route("/ready", get(metrics::ready))
        .route("/metrics", get(metrics::metrics))
        .layer(middleware::from_fn_with_state(
            state.clone(),
            metrics_listener_guard,
        ))
        .layer(middleware::from_fn_with_state(
            state.clone(),
            count_requests,
        ))
        .with_state(state)
}

async fn metrics_listener_guard(
    State(state): State<AppState>,
    mut request: Request,
    next: Next,
) -> Response {
    if !matches!(*request.method(), Method::GET | Method::HEAD) {
        state.metrics.inc_rejected_method();
        let mut resp = (
            StatusCode::METHOD_NOT_ALLOWED,
            "metrics listener serves GET and HEAD only\n",
        )
            .into_response();
        resp.headers_mut()
            .insert(header::ALLOW, HeaderValue::from_static("GET, HEAD"));
        return resp;
    }
    let host = request
        .headers()
        .get(header::HOST)
        .and_then(|value| value.to_str().ok())
        .map(|raw| host_name(raw).trim().to_owned())
        .filter(|name| !name.is_empty() && !name.chars().any(char::is_control));
    let Some(name) = host else {
        state.metrics.inc_rejected_host();
        return (StatusCode::MISDIRECTED_REQUEST, "missing or invalid host\n").into_response();
    };
    request.extensions_mut().insert(VerifiedHost(name));
    next.run(request).await
}

async fn count_requests(State(state): State<AppState>, request: Request, next: Next) -> Response {
    state.metrics.inc_requests();
    next.run(request).await
}

/// DNS rebinding defense: only loopback names and configured `--allow-host` tunnel names pass.
async fn known_host(State(state): State<AppState>, mut request: Request, next: Next) -> Response {
    let host = request
        .headers()
        .get(header::HOST)
        .and_then(|value| value.to_str().ok())
        .map(|raw| host_name(raw).to_owned());
    let allowed = host.as_deref().is_some_and(|name| {
        loopback_name(name)
            || state
                .allowed_hosts
                .iter()
                .any(|allowed| allowed.eq_ignore_ascii_case(name))
    });
    if let (true, Some(name)) = (allowed, host) {
        request.extensions_mut().insert(VerifiedHost(name));
        next.run(request).await
    } else {
        state.metrics.inc_rejected_host();
        (StatusCode::MISDIRECTED_REQUEST, "unknown host name\n").into_response()
    }
}

fn is_workflow_proposal_private_review_path(path: &str) -> bool {
    path.strip_prefix("/api/v1/workflow-proposals/")
        .and_then(|rest| rest.strip_suffix("/review"))
        .is_some_and(|id| !id.is_empty() && !id.contains('/'))
}

/// Enforces the read-only boundary (`405`) in Phase 1 mode and mandatory CSRF / loopback
/// local-API guards (`403`) on every non-safe method once `--read-write` is active,
/// plus strong owner authentication for private workflow-proposal diff review (`GET`/`HEAD`).
async fn write_security_guard(
    State(state): State<AppState>,
    mut request: Request,
    next: Next,
) -> Response {
    if matches!(*request.method(), Method::GET | Method::HEAD) {
        if is_workflow_proposal_private_review_path(request.uri().path()) {
            let Some(VerifiedHost(host)) = request.extensions().get::<VerifiedHost>().cloned()
            else {
                state.metrics.inc_rejected_host();
                return (StatusCode::MISDIRECTED_REQUEST, "unverified host\n").into_response();
            };
            let Some(expected_token) = state.api_write_token.as_deref() else {
                state.metrics.inc_rejected_csrf();
                return (
                    StatusCode::FORBIDDEN,
                    "private workflow proposal review requires configured owner API token\n",
                )
                    .into_response();
            };
            if let Err(reason) =
                verify_local_api_write(&host, request.headers(), Some(expected_token))
            {
                state.metrics.inc_rejected_csrf();
                return (StatusCode::FORBIDDEN, format!("{reason}\n")).into_response();
            }
        }
        return next.run(request).await;
    }

    if state.is_read_only() {
        state.metrics.inc_rejected_method();
        let mut resp = (
            StatusCode::METHOD_NOT_ALLOWED,
            "order-up-server is strictly read-only during Phase 1\n",
        )
            .into_response();
        resp.headers_mut()
            .insert(header::ALLOW, HeaderValue::from_static("GET, HEAD"));
        return resp;
    }

    let Some(VerifiedHost(host)) = request.extensions().get::<VerifiedHost>().cloned() else {
        state.metrics.inc_rejected_host();
        return (StatusCode::MISDIRECTED_REQUEST, "unverified host\n").into_response();
    };

    let path = request.uri().path();
    let headers = request.headers();

    if path == "/api/v1/events"
        && *request.method() == Method::POST
        && headers.contains_key(header::AUTHORIZATION)
    {
        let Some(token) = extract_bearer_token(headers) else {
            state.metrics.inc_rejected_csrf();
            return (
                StatusCode::FORBIDDEN,
                "invalid Authorization bearer header for controller events\n",
            )
                .into_response();
        };
        match order_up_db::controller_events::resolve_observer_token(
            state.db.readers(),
            token,
            state.now(),
        )
        .await
        {
            Ok(Some(scope)) if scope.allows_controller_events() => {
                request
                    .extensions_mut()
                    .insert(VerifiedObserverScope(scope));
                return next.run(request).await;
            }
            Ok(Some(_)) | Ok(None) => {
                state.metrics.inc_rejected_csrf();
                return (
                    StatusCode::FORBIDDEN,
                    "unknown, revoked, expired, or unauthorized observer token\n",
                )
                    .into_response();
            }
            Err(_) => {
                state.metrics.inc_errors();
                return (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "failed to verify observer token\n",
                )
                    .into_response();
            }
        }
    }

    if path == "/api/v1/job-events" && *request.method() == Method::POST {
        let Some(token) = extract_bearer_token(headers) else {
            state.metrics.inc_rejected_csrf();
            return (
                StatusCode::UNAUTHORIZED,
                "missing or invalid Authorization bearer header for job events\n",
            )
                .into_response();
        };
        match order_up_db::controller_events::resolve_observer_token(
            state.db.readers(),
            token,
            state.now(),
        )
        .await
        {
            Ok(Some(scope)) => {
                request
                    .extensions_mut()
                    .insert(VerifiedObserverScope(scope));
                return next.run(request).await;
            }
            Ok(None) => {
                state.metrics.inc_rejected_csrf();
                return (
                    StatusCode::UNAUTHORIZED,
                    "unknown, revoked, or expired observer token\n",
                )
                    .into_response();
            }
            Err(_) => {
                state.metrics.inc_errors();
                return (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "failed to verify observer token\n",
                )
                    .into_response();
            }
        }
    }

    if path == "/api/v1/job-events/bind-thread" && *request.method() == Method::POST {
        // Loopback + non-simple header guard; authentication is the single-use
        // 128-bit controller-minted launch nonce rather than ORDER_UP_API_TOKEN
        // (which is blanked from the buzz acp-bridge subprocess environment).
        if let Err(reason) = verify_local_api_write(&host, headers, None) {
            state.metrics.inc_rejected_csrf();
            return (StatusCode::FORBIDDEN, format!("{reason}\n")).into_response();
        }
        return next.run(request).await;
    }

    if path.starts_with("/api/v1/") {
        if let Err(reason) =
            verify_local_api_write(&host, headers, state.api_write_token.as_deref())
        {
            state.metrics.inc_rejected_csrf();
            return (StatusCode::FORBIDDEN, format!("{reason}\n")).into_response();
        }
    } else {
        if let Err(reason) = verify_browser_csrf(&host, &state.allowed_hosts, headers) {
            state.metrics.inc_rejected_csrf();
            return (StatusCode::FORBIDDEN, format!("{reason}\n")).into_response();
        }
        if let Some(expected) = state.api_write_token.as_deref() {
            if let Err(reason) = verify_api_write_token(headers, expected) {
                state.metrics.inc_rejected_csrf();
                return (StatusCode::FORBIDDEN, format!("{reason}\n")).into_response();
            }
        }
    }

    next.run(request).await
}

fn extract_bearer_token(headers: &HeaderMap) -> Option<&str> {
    headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|raw| {
            let (scheme, rest) = raw.split_once(' ')?;
            scheme
                .eq_ignore_ascii_case("bearer")
                .then(|| rest.trim())
                .filter(|t| !t.is_empty())
        })
}

/// Loopback-only + non-simple header (+ optional runtime token) guard for `/api/v1/*` writes.
pub(crate) fn verify_local_api_write(
    verified_host: &str,
    headers: &HeaderMap,
    expected_token: Option<&str>,
) -> Result<(), &'static str> {
    if !loopback_name(verified_host) {
        return Err("local API writes are permitted on loopback hosts only");
    }
    if let Some(sfs) = headers.get("sec-fetch-site") {
        let val = sfs.to_str().unwrap_or("");
        if !val.eq_ignore_ascii_case("same-origin") {
            return Err("cross-site local API write rejected");
        }
    }
    if let Some(origin) = headers.get(header::ORIGIN) {
        let raw = origin.to_str().unwrap_or("");
        if !origin_matches_loopback(raw, verified_host) {
            return Err("mismatched Origin on local API write");
        }
    }
    let marker = headers
        .get(LOCAL_API_HEADER)
        .or_else(|| headers.get(LEGACY_ORDERUP_LOCAL_API_HEADER))
        .and_then(|v| v.to_str().ok())
        .map(str::trim);
    if marker != Some("1") {
        return Err("missing required X-Order-Up-Local: 1 header on local API write");
    }
    if let Some(expected) = expected_token {
        verify_api_write_token(headers, expected)?;
    }
    Ok(())
}

fn verify_api_write_token(headers: &HeaderMap, expected: &str) -> Result<(), &'static str> {
    let supplied = headers
        .get(LOCAL_API_TOKEN_HEADER)
        .or_else(|| headers.get(LEGACY_ORDERUP_LOCAL_API_TOKEN_HEADER))
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    if !constant_time_eq(supplied.as_bytes(), expected.as_bytes()) {
        return Err("missing or invalid X-Order-Up-Token on local API write");
    }
    Ok(())
}

/// Mandatory CSRF check on all non-safe browser requests:
/// - Rejects any `Sec-Fetch-Site` value other than `same-origin` (`cross-site`, `same-site`, `none`).
/// - Rejects any `Origin` that does not match `https://<allowed-host>` (or loopback `http(s)://<host>`).
/// - Requires at least one of a valid `Origin` OR `Sec-Fetch-Site: same-origin` (rejects missing).
fn verify_browser_csrf(
    verified_host: &str,
    allowed_hosts: &[String],
    headers: &HeaderMap,
) -> Result<(), &'static str> {
    let mut has_same_origin_sfs = false;
    if let Some(sfs) = headers.get("sec-fetch-site") {
        let val = sfs.to_str().unwrap_or("").trim();
        if val.eq_ignore_ascii_case("same-origin") {
            has_same_origin_sfs = true;
        } else {
            return Err("CSRF check rejected non-same-origin Sec-Fetch-Site");
        }
    }

    let mut has_valid_origin = false;
    if let Some(origin) = headers.get(header::ORIGIN) {
        let raw = origin.to_str().unwrap_or("").trim();
        if origin_matches_host(raw, verified_host, allowed_hosts) {
            has_valid_origin = true;
        } else {
            return Err("CSRF check rejected mismatched Origin");
        }
    }

    if !has_valid_origin && !has_same_origin_sfs {
        return Err("CSRF check requires same-origin Origin or Sec-Fetch-Site: same-origin");
    }
    Ok(())
}

fn origin_matches_host(origin: &str, verified_host: &str, allowed_hosts: &[String]) -> bool {
    if origin.is_empty() || origin.eq_ignore_ascii_case("null") {
        return false;
    }
    if loopback_name(verified_host) {
        return origin_matches_loopback(origin, verified_host);
    }
    let Some(rest) = origin.strip_prefix("https://") else {
        return false;
    };
    if rest.contains('/') || rest.contains('@') || rest.contains('?') || rest.contains('#') {
        return false;
    }
    let origin_host = host_name(rest);
    origin_host.eq_ignore_ascii_case(verified_host)
        && allowed_hosts
            .iter()
            .any(|h| h.eq_ignore_ascii_case(origin_host))
}

fn origin_matches_loopback(origin: &str, verified_host: &str) -> bool {
    let rest = origin
        .strip_prefix("http://")
        .or_else(|| origin.strip_prefix("https://"));
    let Some(rest) = rest else {
        return false;
    };
    if rest.contains('/') || rest.contains('@') || rest.contains('?') || rest.contains('#') {
        return false;
    }
    let origin_host = host_name(rest);
    loopback_name(origin_host) && origin_host.eq_ignore_ascii_case(verified_host)
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (&x, &y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

pub(crate) fn loopback_name(name: &str) -> bool {
    name.eq_ignore_ascii_case("localhost")
        || name
            .trim_start_matches('[')
            .trim_end_matches(']')
            .parse::<std::net::IpAddr>()
            .is_ok_and(|address| address.is_loopback())
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::HeaderValue;

    #[test]
    fn constant_time_eq_rejects_same_length_mismatch_and_different_lengths() {
        assert!(constant_time_eq(b"secret-token-1", b"secret-token-1"));
        assert!(!constant_time_eq(b"secret-token-1", b"secret-token-2"));
        assert!(!constant_time_eq(b"aaaaaaaa", b"baaaaaaa"));
        assert!(!constant_time_eq(b"short", b"longer"));
        assert!(constant_time_eq(b"", b""));
    }

    #[test]
    fn verify_local_api_write_enforces_sfs_origin_marker_and_equal_length_token() {
        let mut h = HeaderMap::new();
        h.insert(LOCAL_API_HEADER, HeaderValue::from_static("1"));
        h.insert(LOCAL_API_TOKEN_HEADER, HeaderValue::from_static("tok-good"));
        h.insert("sec-fetch-site", HeaderValue::from_static("same-origin"));
        h.insert(
            header::ORIGIN,
            HeaderValue::from_static("http://127.0.0.1:8741"),
        );
        assert!(verify_local_api_write("127.0.0.1", &h, Some("tok-good")).is_ok());

        // Equal-length wrong token must be rejected (kills constant_time_eq |= -> &= mutant).
        let mut bad_tok = h.clone();
        bad_tok.insert(LOCAL_API_TOKEN_HEADER, HeaderValue::from_static("tok-evil"));
        assert!(verify_local_api_write("127.0.0.1", &bad_tok, Some("tok-good")).is_err());

        // Cross-site Sec-Fetch-Site must be rejected even on loopback with valid header.
        let mut bad_sfs = h.clone();
        bad_sfs.insert("sec-fetch-site", HeaderValue::from_static("cross-site"));
        assert!(verify_local_api_write("127.0.0.1", &bad_sfs, Some("tok-good")).is_err());

        // Mismatched Origin on loopback must be rejected.
        let mut bad_origin = h.clone();
        bad_origin.insert(
            header::ORIGIN,
            HeaderValue::from_static("https://evil.example"),
        );
        assert!(verify_local_api_write("127.0.0.1", &bad_origin, Some("tok-good")).is_err());

        // Non-loopback host must be rejected.
        assert!(verify_local_api_write("order-up.example", &h, Some("tok-good")).is_err());
    }

    #[test]
    fn origin_matches_host_checks_null_empty_delimiters_and_allowlist() {
        let allowed = vec!["order-up.lab.example".to_owned()];

        assert!(origin_matches_host(
            "https://order-up.lab.example",
            "order-up.lab.example",
            &allowed
        ));
        assert!(origin_matches_host(
            "https://ORDER-UP.LAB.EXAMPLE:443",
            "order-up.lab.example",
            &allowed
        ));

        // Empty and literal "null" rejected.
        assert!(!origin_matches_host("", "order-up.lab.example", &allowed));
        assert!(!origin_matches_host(
            "null",
            "order-up.lab.example",
            &allowed
        ));
        assert!(!origin_matches_host(
            "NULL",
            "order-up.lab.example",
            &allowed
        ));

        // Non-https and embedded path/userinfo/query/fragment delimiters rejected
        // (including after a port so host_name() stripping cannot mask them).
        assert!(!origin_matches_host(
            "http://order-up.lab.example",
            "order-up.lab.example",
            &allowed
        ));
        assert!(!origin_matches_host(
            "https://order-up.lab.example:443/path",
            "order-up.lab.example",
            &allowed
        ));
        assert!(!origin_matches_host(
            "https://order-up.lab.example:443@evil.example",
            "order-up.lab.example",
            &allowed
        ));
        assert!(!origin_matches_host(
            "https://order-up.lab.example:443?x=1",
            "order-up.lab.example",
            &allowed
        ));
        assert!(!origin_matches_host(
            "https://order-up.lab.example:443#frag",
            "order-up.lab.example",
            &allowed
        ));

        // Host must match BOTH verified_host AND allowed_hosts.
        assert!(!origin_matches_host(
            "https://order-up.lab.example",
            "other.lab.example",
            &allowed
        ));
        assert!(!origin_matches_host(
            "https://other.lab.example",
            "other.lab.example",
            &allowed
        ));

        // Loopback verified host delegates to origin_matches_loopback.
        assert!(origin_matches_host(
            "http://127.0.0.1:8741",
            "127.0.0.1",
            &allowed
        ));
        assert!(!origin_matches_host(
            "https://evil.example",
            "127.0.0.1",
            &allowed
        ));
    }

    #[test]
    fn origin_matches_loopback_enforces_scheme_delimiters_and_matching_loopback_host() {
        assert!(origin_matches_loopback(
            "http://127.0.0.1:8741",
            "127.0.0.1"
        ));
        assert!(origin_matches_loopback(
            "https://localhost:8741",
            "localhost"
        ));
        assert!(origin_matches_loopback("http://[::1]:8741", "[::1]"));

        // Non-http(s) scheme rejected.
        assert!(!origin_matches_loopback(
            "ftp://127.0.0.1:8741",
            "127.0.0.1"
        ));

        // Path, userinfo, query, and fragment delimiters rejected (including after a port).
        assert!(!origin_matches_loopback(
            "http://127.0.0.1:8741/path",
            "127.0.0.1"
        ));
        assert!(!origin_matches_loopback(
            "http://127.0.0.1:8741@evil",
            "127.0.0.1"
        ));
        assert!(!origin_matches_loopback(
            "http://127.0.0.1:8741?q=1",
            "127.0.0.1"
        ));
        assert!(!origin_matches_loopback(
            "http://127.0.0.1:8741#frag",
            "127.0.0.1"
        ));

        // Non-loopback origin or mismatched loopback host rejected.
        assert!(!origin_matches_loopback(
            "http://evil.example",
            "evil.example"
        ));
        assert!(!origin_matches_loopback(
            "http://localhost:8741",
            "127.0.0.1"
        ));
        assert!(!origin_matches_loopback(
            "http://127.0.0.1:8741",
            "localhost"
        ));
    }
}
