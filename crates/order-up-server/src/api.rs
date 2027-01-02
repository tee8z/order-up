//! Loopback read-only JSON API (`/api/v1/*`) for Paseo sidebar counts and read views.

use axum::extract::{Path, Query, State};
use axum::http::{header, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Json;
use order_up_core::delivery::OrderRunsOverview;
use order_up_core::evals::{
    EvalCatalogResponse, EvalKind, EvalRunRecord, EvalRunSummary, ModelPerformanceReport,
    ModelPerformanceRow,
};
use order_up_core::expediter::{ExpediterMode, ExpediterSummary};
use order_up_core::format_utc_seconds;
use order_up_core::model::{OrderState, OrderSummary};
use order_up_core::settings::ExecutionHoldState;
use order_up_core::OrderUpError;
use order_up_db::OrderLookup;
use serde::{Deserialize, Serialize};

use crate::actor::{Actor, EventCaller, VerifiedObserverScope};
use crate::signals::collect_signals;
use crate::state::AppState;

fn json_ok<T: Serialize>(value: T) -> Response {
    (
        StatusCode::OK,
        [
            (header::CACHE_CONTROL, "no-store"),
            (header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
        ],
        Json(value),
    )
        .into_response()
}

fn api_error(state: &AppState, err: OrderUpError) -> Response {
    let status = match &err {
        OrderUpError::NotFound(_) => StatusCode::NOT_FOUND,
        OrderUpError::InvalidInput(_) => StatusCode::BAD_REQUEST,
        OrderUpError::Conflict(_) => StatusCode::CONFLICT,
        OrderUpError::Forbidden(_) => StatusCode::FORBIDDEN,
        _ => {
            state.metrics.inc_errors();
            StatusCode::INTERNAL_SERVER_ERROR
        }
    };
    (
        status,
        [
            (header::CACHE_CONTROL, "no-store"),
            (header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
        ],
        Json(serde_json::json!({ "error": err.to_string() })),
    )
        .into_response()
}

#[derive(Debug, Serialize)]
pub struct SummaryResponse {
    #[serde(rename = "needsYouCount")]
    pub needs_you_count: usize,
    #[serde(rename = "attentionCounts")]
    pub attention_counts: Option<order_up_core::workstreams::AttentionCounts>,
    #[serde(rename = "activeRuns")]
    pub active_runs: usize,
    #[serde(rename = "openOrders")]
    pub open_orders: usize,
    #[serde(rename = "signalsCount")]
    pub signals_count: usize,
    #[serde(rename = "nightlyFailures")]
    pub nightly_failures: usize,
    #[serde(rename = "builderCoding")]
    pub builder_coding: usize,
    #[serde(rename = "builderRunning")]
    pub builder_running: usize,
    #[serde(rename = "builderWaiting")]
    pub builder_waiting: usize,
    pub hold: Option<String>,
    pub observed: String,
    #[serde(rename = "hostAlias", skip_serializing_if = "Option::is_none")]
    pub host_alias: Option<String>,
    #[serde(rename = "publicUrl", skip_serializing_if = "Option::is_none")]
    pub public_url: Option<String>,
    #[serde(rename = "fleetEnabled")]
    pub fleet_enabled: bool,
    #[serde(flatten)]
    expediter: Option<VerifiedExpediter>,
}

/// Keep the strict aggregate schema unchanged. A sibling field distinguishes
/// verified status from older responses where a failed flow read also gave null.
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct VerifiedExpediter {
    expediter: ExpediterSummary,
    expediter_hold: ExpediterHold,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "lowercase")]
enum ExpediterHold {
    Clear,
    Held,
}

#[derive(Debug, Deserialize)]
pub struct DigestQuery {
    pub hours: Option<u32>,
    /// Optional comma-separated repository allowlist (`owner/repo,owner/repo2`).
    /// When present, filtering is fail-closed: only runs mapped to listed repos are returned.
    pub repos: Option<String>,
}

/// `GET /api/v1/digest` — read-only, non-sensitive rolling activity digest for
/// this OrderUp instance, suitable for multi-instance / Litestream centralizer aggregation.
pub async fn digest(
    _actor: Actor,
    State(state): State<AppState>,
    Query(query): Query<DigestQuery>,
) -> Response {
    let now = state.now();
    let window_hours = order_up_core::digest::clamp_window_hours(query.hours);
    let allowed_repos: Option<std::collections::BTreeSet<String>> = query.repos.map(|raw| {
        raw.split(',')
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToOwned::to_owned)
            .collect()
    });
    let registry = state.load_registry();
    let allowed_repo_identities = order_up_core::scorers::resolve_scoped_repository_identities(
        &registry,
        allowed_repos.as_ref(),
    );
    let effective_allowed_repos: Option<std::collections::BTreeSet<String>> =
        allowed_repo_identities
            .as_ref()
            .map(|ids| ids.iter().map(|(repo, _)| repo.clone()).collect());
    let cutoff =
        order_up_core::format_utc_seconds(now - time::Duration::hours(i64::from(window_hours)));
    let mut payload = if let Some(ref granted) = allowed_repo_identities {
        let (runs, run_provenance) = if granted.is_empty() {
            (Vec::new(), std::collections::BTreeMap::new())
        } else {
            match state.db.all_runs_with_provenance_since(&cutoff).await {
                Ok(pair) => pair,
                Err(e) => return api_error(&state, e),
            }
        };
        order_up_core::digest::build_activity_digest_scoped(
            &runs,
            &registry,
            &run_provenance,
            state.host_alias.as_deref(),
            state.public_url.as_deref(),
            now,
            window_hours,
            Some(granted),
        )
    } else {
        // Unscoped owner digest issues zero `run_provenance` queries.
        let runs = match state.db.all_runs().await {
            Ok(r) => r,
            Err(e) => return api_error(&state, e),
        };
        order_up_core::digest::build_activity_digest(
            &runs,
            &registry,
            state.host_alias.as_deref(),
            state.public_url.as_deref(),
            now,
            window_hours,
            None,
        )
    };
    if let Ok(summary) = state
        .db
        .quality_score_summary_scoped(
            Some(&cutoff),
            None,
            effective_allowed_repos.as_ref(),
            allowed_repo_identities.as_ref(),
        )
        .await
    {
        payload.quality_scores = summary;
    }
    json_ok(payload)
}

/// `GET /api/v1/summary` — compact counts for Paseo sidebar badges.
pub async fn summary(_actor: Actor, State(state): State<AppState>) -> Response {
    let now = state.now();
    let now_unix = now.unix_timestamp() as f64;
    let registry = state.load_registry();
    let (overview_res, open_orders_res, stored_res, flow_res, board, nightly_res, expediter_res) = tokio::join!(
        state.db.runs_overview(now_unix),
        state.db.list_orders(Some(OrderState::Open)),
        state.db.focused_workstreams(now),
        state
            .db
            .flow_map(&registry, &state.limits, now, 7, &state.live_environments),
        state.order_up_board(),
        state.db.nightly_sweep_state(),
        state.db.expediter_summary_with_hold(now.unix_timestamp()),
    );
    let overview = match overview_res {
        Ok(o) => o,
        Err(e) => return api_error(&state, e),
    };
    let open_orders = match open_orders_res {
        Ok(o) => o.len(),
        Err(e) => return api_error(&state, e),
    };
    let stored = stored_res.ok().filter(|(b, _)| !b.pending);
    let stored_needs = stored.as_ref().map_or(0, |(b, _)| b.needs_you_count);
    // The flow map and the ledger are independent snapshots. Never interpret
    // missing, malformed or disagreeing hold evidence as permission to show Active.
    let expediter = expediter_res.ok().and_then(|(strict, summary)| {
        let flow_hold = flow_res.as_ref().ok()?.shared.hold.as_deref();
        let expediter_hold = match (strict, flow_hold) {
            (ExecutionHoldState::Clear, None) => ExpediterHold::Clear,
            (ExecutionHoldState::Active, Some(_)) => ExpediterHold::Held,
            _ => return None,
        };
        let expediter = if state
            .controller
            .as_ref()
            .is_some_and(|c| c.expediter_mode() == ExpediterMode::Off)
        {
            ExpediterSummary::off()
        } else {
            summary?
        };
        Some(VerifiedExpediter {
            expediter,
            expediter_hold,
        })
    });
    let (hold, open_offers, observed) = match flow_res {
        Ok(f) => {
            let offers = f
                .targets
                .iter()
                .flat_map(|t| &t.stations)
                .flat_map(|s| &s.tickets)
                .filter(|t| t.offer.is_some())
                .count();
            (f.shared.hold, offers, f.observed)
        }
        Err(_) => (None, 0, order_up_core::format_utc_seconds(now)),
    };
    let nightly_failures = nightly_res.ok().map_or(0, |n| n.failing_targets().len());
    let needs_you_count = (overview.needs_call_count + open_offers).max(stored_needs);
    let signals_count = overview.needs_call_count
        + open_offers
        + board.error_count
        + board.attention_count
        + board.stale.len()
        + nightly_failures
        + usize::from(hold.is_some());
    json_ok(SummaryResponse {
        needs_you_count,
        attention_counts: stored.map(|(_, counts)| counts),
        active_runs: overview.active_count,
        open_orders,
        signals_count,
        nightly_failures,
        builder_coding: board.coding_count,
        builder_running: board.running_count,
        builder_waiting: board.waiting_count,
        hold,
        observed,
        host_alias: state.host_alias.clone(),
        public_url: state.public_url.clone(),
        fleet_enabled: state.fleet.is_some(),
        expediter,
    })
}

#[derive(Debug, Serialize)]
pub struct OverviewApiResponse {
    pub runs: OrderRunsOverview,
    #[serde(rename = "openOrders")]
    pub open_orders: Vec<OrderSummary>,
    pub observed: String,
}

/// `GET /api/v1/overview` — latest runs per issue plus open work orders.
pub async fn overview(_actor: Actor, State(state): State<AppState>) -> Response {
    let now = state.now();
    let now_unix = now.unix_timestamp() as f64;
    let (runs_res, orders_res) = tokio::join!(
        state.db.runs_overview(now_unix),
        state.db.list_orders(Some(OrderState::Open)),
    );
    let runs = match runs_res {
        Ok(r) => r,
        Err(e) => return api_error(&state, e),
    };
    let open_orders = match orders_res {
        Ok(o) => o,
        Err(e) => return api_error(&state, e),
    };
    json_ok(OverviewApiResponse {
        runs,
        open_orders,
        observed: order_up_core::format_utc_seconds(now),
    })
}

#[derive(Debug, Deserialize, Default)]
pub struct FlowQuery {
    pub target: Option<String>,
    pub kind: Option<String>,
}

/// `GET /api/v1/flow` — value-stream flow map matching `flow_map.py::flow`.
pub async fn flow(
    _actor: Actor,
    State(state): State<AppState>,
    Query(query): Query<FlowQuery>,
) -> Response {
    let now = state.now();
    let registry = state.load_registry();
    let mut map = match state
        .db
        .flow_map(&registry, &state.limits, now, 7, &state.live_environments)
        .await
    {
        Ok(m) => m,
        Err(e) => return api_error(&state, e),
    };
    if let Some(target_filter) = query.target.as_deref().filter(|s| !s.is_empty()) {
        map.targets
            .retain(|t| t.id == target_filter || t.name == target_filter);
    }
    if let Some(kind_filter) = query.kind.as_deref().filter(|s| !s.is_empty()) {
        for target in &mut map.targets {
            target
                .routes
                .retain(|r| r.kind.as_deref() == Some(kind_filter));
            for st in &mut target.stations {
                st.tickets
                    .retain(|t| t.kind.as_deref() == Some(kind_filter));
            }
        }
    }
    json_ok(map)
}

#[derive(Debug, Deserialize, Default)]
pub struct OrdersQuery {
    pub state: Option<String>,
}

/// `GET /api/v1/orders` — lists work orders, optionally filtered by `?state=open|done|cancelled`.
pub async fn list_orders(
    _actor: Actor,
    State(state): State<AppState>,
    Query(query): Query<OrdersQuery>,
) -> Response {
    let filter = match query.state.as_deref().filter(|s| !s.is_empty()) {
        None => None,
        Some("open") => Some(OrderState::Open),
        Some("done") => Some(OrderState::Done),
        Some("cancelled") => Some(OrderState::Cancelled),
        Some(other) => {
            return api_error(
                &state,
                OrderUpError::InvalidInput(format!("unknown order state: {other}")),
            )
        }
    };
    match state.db.list_orders(filter).await {
        Ok(orders) => json_ok(orders),
        Err(e) => api_error(&state, e),
    }
}

/// `GET /api/v1/orders/{id}` — complete work-order detail matching `order_desk.py::detail`.
pub async fn order_detail(
    _actor: Actor,
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Response {
    match state
        .db
        .order_detail(OrderLookup::OrderId(id), &state.live_environments)
        .await
    {
        Ok(detail) => json_ok(detail),
        Err(e) => api_error(&state, e),
    }
}

/// `GET /api/v1/orders/by-run/{run_id}` — complete work-order detail looked up by run ID.
pub async fn order_detail_by_run(
    _actor: Actor,
    State(state): State<AppState>,
    Path(run_id): Path<String>,
) -> Response {
    match state
        .db
        .order_detail(OrderLookup::RunId(run_id), &state.live_environments)
        .await
    {
        Ok(detail) => json_ok(detail),
        Err(e) => api_error(&state, e),
    }
}

/// `GET /api/v1/runs/{id}/pr-status` — authoritative PR metadata, repository policy,
/// permitted actions, and actionable policy denial reasons for a run.
pub async fn run_pr_status(
    _actor: Actor,
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Response {
    if let Some(controller) = state.controller.as_ref() {
        let req = order_up_controller::rpc::ControllerRpcRequest::PrStatus(
            order_up_controller::rpc::RunIdRpcRequest { run_id: id.clone() },
        );
        match controller
            .handle_rpc_with_origin(req, order_up_controller::rpc::TrustedRpcOrigin::default())
            .await
        {
            Ok(result) => return json_ok(result),
            Err(err) => {
                let msg = err.to_string();
                let status = if msg.contains("Run not found") {
                    StatusCode::NOT_FOUND
                } else {
                    StatusCode::BAD_REQUEST
                };
                return (
                    status,
                    [(header::CACHE_CONTROL, "no-store")],
                    Json(serde_json::json!({ "error": msg })),
                )
                    .into_response();
            }
        }
    }
    match state.db.run_by_id(&id).await {
        Ok(Some(run)) => json_ok(serde_json::json!({
            "id": run.id,
            "identifier": run.identifier,
            "attempt": run.attempt,
            "stage": run.stage,
            "head": run.head,
            "pr_url": run.pr_url,
            "target_id": run.target_id,
            "published_branch": run.published_branch,
            "source": "db_only",
            "github_status": "unavailable",
        })),
        Ok(None) => api_error(&state, OrderUpError::NotFound(format!("run {id}"))),
        Err(e) => api_error(&state, e),
    }
}

/// `GET /api/v1/runs/{id}` — complete run detail (logbook, events, verdict, linked order).
pub async fn run_detail(
    _actor: Actor,
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Response {
    match state.db.run_detail(&id, &state.live_environments).await {
        Ok(Some(detail)) => json_ok(detail),
        Ok(None) => api_error(&state, OrderUpError::NotFound(format!("run {id}"))),
        Err(e) => api_error(&state, e),
    }
}

/// Local owner diagnostic. GET bypasses the write middleware, so check both
/// the verified loopback host and the configured owner credential here.
pub async fn coder_shadow(
    Actor::Owner { host }: Actor,
    State(state): State<AppState>,
    Path(id): Path<String>,
    headers: axum::http::HeaderMap,
) -> Response {
    let token = state.api_write_token.as_deref().filter(|t| !t.is_empty());
    let response = if token.is_none()
        || headers.contains_key(header::AUTHORIZATION)
        || crate::router::verify_local_api_write(&host, &headers, token).is_err()
    {
        StatusCode::FORBIDDEN.into_response()
    } else {
        match order_up_db::coder_shadow::first_assignment(state.db.readers(), &id).await {
            Ok(Some(check)) => json_ok(check),
            Ok(None) => StatusCode::NOT_FOUND.into_response(),
            Err(_) => StatusCode::INTERNAL_SERVER_ERROR.into_response(),
        }
    };
    ([(header::CACHE_CONTROL, "private, no-store")], response).into_response()
}

/// `GET /api/v1/runs/{id}/checkpoints` — durable harness checkpoints and recent
/// structured `attempt_events` for a run (`LAB-173`).
pub async fn run_checkpoints(
    _actor: Actor,
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Response {
    match state.db.run_by_id(&id).await {
        Ok(None) => return api_error(&state, OrderUpError::NotFound(format!("run {id}"))),
        Err(e) => return api_error(&state, e),
        Ok(Some(_)) => {}
    }
    let checkpoints = match state.db.list_run_checkpoints(&id, 25).await {
        Ok(v) => v,
        Err(e) => return api_error(&state, e),
    };
    let events = match state.db.list_attempt_events(&id, None, 100).await {
        Ok(v) => v,
        Err(e) => return api_error(&state, e),
    };
    let recon_rounds = state
        .db
        .rounds_for_run_kind(&id, "recon")
        .await
        .unwrap_or_default();
    let replan_rounds = state
        .db
        .rounds_for_run_kind(&id, "replan")
        .await
        .unwrap_or_default();
    let step_plan = order_up_controller::advisor::extract_latest_step_plan(&recon_rounds);
    let replan = order_up_controller::checkpoints::extract_latest_replan(&replan_rounds);
    json_ok(serde_json::json!({
        "run_id": id,
        "checkpoints": checkpoints,
        "events": events,
        "step_plan": step_plan,
        "replan": replan,
    }))
}

/// `GET /api/v1/workstreams` — stored workstreams board (`settings['order_up_board']`).
pub async fn workstreams(_actor: Actor, State(state): State<AppState>) -> Response {
    match state.db.focused_workstreams(state.now()).await {
        Ok((board, _)) => json_ok(board),
        Err(e) => api_error(&state, e),
    }
}

/// `GET /api/v1/workstreams/{issue_ref}` — store-only attempt & transition history for one issue.
pub async fn workstream_history(
    _actor: Actor,
    State(state): State<AppState>,
    Path(issue_ref): Path<String>,
) -> Response {
    let now = state.now();
    match state.db.workstream_history(&issue_ref, now).await {
        Ok(Some(history)) => json_ok(history),
        Ok(None) => api_error(
            &state,
            OrderUpError::NotFound(format!("workstream {issue_ref}")),
        ),
        Err(e) => api_error(&state, e),
    }
}

/// `GET /api/v1/signals` — unified operational signals snapshot.
pub async fn signals(_actor: Actor, State(state): State<AppState>) -> Response {
    match collect_signals(&state).await {
        Ok(snap) => json_ok(snap),
        Err(e) => api_error(&state, e),
    }
}

/// `GET /api/v1/builder` — live `builder-board` JSON snapshot.
pub async fn builder(
    actor: Actor,
    state: State<AppState>,
    page: Query<crate::pages::builder::BuilderPage>,
) -> Response {
    crate::pages::builder::json(actor, state, page).await
}

/// `GET /api/v1/operations/{id}` — inspect a `sole-writer` durable operation receipt
/// (`queued`, `succeeded`, or `rejected`) across retries or restarts.
pub async fn operation_status(
    _actor: Actor,
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Response {
    let op_id = match uuid::Uuid::parse_str(&id) {
        Ok(u) if !u.is_nil() => u,
        _ => {
            return api_error(
                &state,
                OrderUpError::InvalidInput(format!("invalid durable operation ID: {id}")),
            )
        }
    };
    let receipt_res = if let Some(writer) = state.writer.as_ref() {
        writer
            .durable_operation_status(op_id)
            .await
            .map_err(|e| OrderUpError::Database(e.to_string()))
    } else {
        state.db.durable_operation_receipt(op_id).await
    };
    match receipt_res {
        Ok(Some(receipt)) => json_ok(receipt),
        Ok(None) => api_error(&state, OrderUpError::NotFound(format!("operation {op_id}"))),
        Err(err) => api_error(&state, err),
    }
}

// ---------------------------------------------------------------------------
// Loopback JSON write endpoints (gated by --read-write + loopback + X-Order-Up-Local)
// ---------------------------------------------------------------------------

fn api_write_error(state: &AppState, err: &order_up_db::OrderWriteError) -> Response {
    use order_up_db::OrderWriteError;
    use sole_writer::durable::SubmitError;
    use sole_writer::WriteError;

    if err.is_unavailable() {
        return (
            StatusCode::TOO_MANY_REQUESTS,
            [
                (header::CACHE_CONTROL, "no-store"),
                (header::RETRY_AFTER, "1"),
            ],
            Json(serde_json::json!({
                "error": "write queue temporarily full; retry shortly",
                "retryable": true,
            })),
        )
            .into_response();
    }

    let (status, moved) = match err {
        OrderWriteError::Domain(OrderUpError::RouteMoved(_)) => (StatusCode::CONFLICT, true),
        OrderWriteError::Domain(OrderUpError::Forbidden(_)) => (StatusCode::FORBIDDEN, false),
        OrderWriteError::Domain(OrderUpError::Conflict(_))
        | OrderWriteError::Durable(SubmitError::Conflict) => (StatusCode::CONFLICT, false),
        OrderWriteError::Domain(OrderUpError::NotFound(_)) => (StatusCode::NOT_FOUND, false),
        OrderWriteError::Domain(OrderUpError::InvalidInput(_))
        | OrderWriteError::Durable(SubmitError::Invalid) => (StatusCode::BAD_REQUEST, false),
        OrderWriteError::Write(WriteError::OutcomeUnknown)
        | OrderWriteError::Durable(SubmitError::Storage) => {
            (StatusCode::SERVICE_UNAVAILABLE, false)
        }
        _ => {
            state.metrics.inc_errors();
            (StatusCode::INTERNAL_SERVER_ERROR, false)
        }
    };

    (
        status,
        [(header::CACHE_CONTROL, "no-store")],
        Json(serde_json::json!({
            "error": err.to_string(),
            "moved": moved,
        })),
    )
        .into_response()
}

fn read_only_api_response() -> Response {
    (
        StatusCode::METHOD_NOT_ALLOWED,
        [
            (header::ALLOW, "GET, HEAD"),
            (header::CACHE_CONTROL, "no-store"),
        ],
        Json(serde_json::json!({ "error": "order-up-server is running in --read-only mode" })),
    )
        .into_response()
}

fn parse_request_actor(
    explicit: Option<&str>,
    fallback: &Actor,
) -> Result<order_up_core::Actor, Response> {
    let raw = explicit.unwrap_or_else(|| fallback.label());
    order_up_core::Actor::parse(raw).map_err(|err| {
        (
            StatusCode::BAD_REQUEST,
            [(header::CACHE_CONTROL, "no-store")],
            Json(serde_json::json!({ "error": err.to_string() })),
        )
            .into_response()
    })
}

#[derive(Debug, Deserialize)]
pub struct CreateOrderBody {
    pub kind: String,
    #[serde(default = "default_one")]
    pub version: i64,
    pub issue_id: i64,
    pub identifier: String,
    #[serde(default)]
    pub target_id: String,
    pub title: String,
    #[serde(default)]
    pub split_from: Option<String>,
}

fn default_one() -> i64 {
    1
}

/// `POST /api/v1/orders` — create a new work order from a recorded kind version.
pub async fn create_order(
    _actor: Actor,
    State(state): State<AppState>,
    Json(body): Json<CreateOrderBody>,
) -> Response {
    let Some(writer) = state.writer.as_ref() else {
        return read_only_api_response();
    };
    state.metrics.inc_writes();
    match writer
        .create_order(order_up_db::CreateOrderRequest {
            kind: body.kind,
            version: body.version,
            issue_id: body.issue_id,
            identifier: body.identifier,
            target_id: body.target_id,
            title: body.title,
            split_from: body.split_from,
            order_id: None,
        })
        .await
    {
        Ok(outcome) => (
            StatusCode::CREATED,
            [(header::CACHE_CONTROL, "no-store")],
            Json(outcome),
        )
            .into_response(),
        Err(err) => api_write_error(&state, &err),
    }
}

#[derive(Debug, Deserialize)]
pub struct RecordStationBody {
    pub station: String,
    #[serde(default = "default_record_entry")]
    pub entry: order_up_core::amendments::RecordEntry,
    #[serde(default)]
    pub actor: Option<String>,
    pub reason: String,
    #[serde(default = "default_empty_obj")]
    pub payload: serde_json::Value,
    #[serde(default)]
    pub expected_rev: Option<i64>,
}

fn default_record_entry() -> order_up_core::amendments::RecordEntry {
    order_up_core::amendments::RecordEntry::Produced
}

fn default_empty_obj() -> serde_json::Value {
    serde_json::json!({})
}

/// `POST /api/v1/orders/{id}/record` — record station evidence or a decision (`Actor::permits` enforced).
pub async fn record_station(
    actor: Actor,
    State(state): State<AppState>,
    Path(id): Path<String>,
    Json(body): Json<RecordStationBody>,
) -> Response {
    let Some(writer) = state.writer.as_ref() else {
        return read_only_api_response();
    };
    let domain_actor = match parse_request_actor(body.actor.as_deref(), &actor) {
        Ok(a) => a,
        Err(resp) => return resp,
    };
    state.metrics.inc_writes();
    match writer
        .record_station(order_up_db::RecordStationRequest {
            order_id: id,
            station_key: body.station,
            entry: body.entry,
            actor: domain_actor,
            reason: body.reason,
            payload: body.payload,
            expected_rev: body.expected_rev,
            live_environments: state.live_environments.clone(),
        })
        .await
    {
        Ok(outcome) => json_ok(outcome),
        Err(err) => api_write_error(&state, &err),
    }
}

#[derive(Debug, Deserialize)]
pub struct AmendRouteBody {
    #[serde(default)]
    pub actor: Option<String>,
    pub reason: String,
    pub expected_rev: i64,
    #[serde(flatten)]
    pub action: order_up_db::AmendmentAction,
}

/// `POST /api/v1/orders/{id}/amend` — amend an order's route atomically at `expected_rev`.
pub async fn amend_route(
    actor: Actor,
    State(state): State<AppState>,
    Path(id): Path<String>,
    Json(body): Json<AmendRouteBody>,
) -> Response {
    let Some(writer) = state.writer.as_ref() else {
        return read_only_api_response();
    };
    let domain_actor = match parse_request_actor(body.actor.as_deref(), &actor) {
        Ok(a) => a,
        Err(resp) => return resp,
    };
    state.metrics.inc_writes();
    match writer
        .amend_route(order_up_db::AmendRouteRequest {
            order_id: id,
            actor: domain_actor,
            reason: body.reason,
            expected_rev: body.expected_rev,
            action: body.action,
            live_environments: state.live_environments.clone(),
        })
        .await
    {
        Ok(outcome) => json_ok(outcome),
        Err(err) => api_write_error(&state, &err),
    }
}

#[derive(Debug, Deserialize)]
pub struct DecideOfferBody {
    pub version: i64,
    pub decision: order_up_db::OfferDecision,
    #[serde(default)]
    pub actor: Option<String>,
    pub reason: String,
    pub expected_rev: i64,
}

/// `POST /api/v1/orders/{id}/offers/decide` — accept or decline an open version offer.
pub async fn decide_offer(
    actor: Actor,
    State(state): State<AppState>,
    Path(id): Path<String>,
    Json(body): Json<DecideOfferBody>,
) -> Response {
    let Some(writer) = state.writer.as_ref() else {
        return read_only_api_response();
    };
    let domain_actor = match parse_request_actor(body.actor.as_deref(), &actor) {
        Ok(a) => a,
        Err(resp) => return resp,
    };
    state.metrics.inc_writes();
    match writer
        .decide_offer(order_up_db::DecideOfferRequest {
            order_id: id,
            version: body.version,
            decision: body.decision,
            actor: domain_actor,
            reason: body.reason,
            expected_rev: body.expected_rev,
            live_environments: state.live_environments.clone(),
        })
        .await
    {
        Ok(outcome) => json_ok(outcome),
        Err(err) => api_write_error(&state, &err),
    }
}

#[derive(Debug, Deserialize)]
pub struct BeginSplitBody {
    pub expected_rev: i64,
    pub kind: String,
    pub title: String,
    #[serde(default)]
    pub description: Option<String>,
    pub project_id: i64,
    pub parent_identifier: String,
    pub reason: String,
    #[serde(default)]
    pub actor: Option<String>,
}

/// `POST /api/v1/orders/{id}/splits/begin` — durably journal and claim a split receipt.
pub async fn begin_split(
    actor: Actor,
    State(state): State<AppState>,
    Path(id): Path<String>,
    Json(body): Json<BeginSplitBody>,
) -> Response {
    let Some(writer) = state.writer.as_ref() else {
        return read_only_api_response();
    };
    let domain_actor = match parse_request_actor(body.actor.as_deref(), &actor) {
        Ok(a) => a,
        Err(resp) => return resp,
    };
    state.metrics.inc_writes();
    match writer
        .begin_split(order_up_db::BeginSplitRequest {
            order_id: id,
            expected_rev: body.expected_rev,
            kind: body.kind,
            title: body.title,
            description: body.description,
            project_id: body.project_id,
            parent_identifier: body.parent_identifier,
            reason: body.reason,
            actor: domain_actor,
        })
        .await
    {
        Ok(receipt) => json_ok(receipt),
        Err(err) => api_write_error(&state, &err),
    }
}

#[derive(Debug, Deserialize)]
pub struct FinishSplitBody {
    pub expected_rev: i64,
    pub issue_id: i64,
    pub identifier: String,
    pub reason: String,
    #[serde(default)]
    pub actor: Option<String>,
}

/// `POST /api/v1/orders/{id}/splits/finish` — durably complete a split and create its child order.
pub async fn finish_split(
    actor: Actor,
    State(state): State<AppState>,
    Path(id): Path<String>,
    Json(body): Json<FinishSplitBody>,
) -> Response {
    let Some(writer) = state.writer.as_ref() else {
        return read_only_api_response();
    };
    let domain_actor = match parse_request_actor(body.actor.as_deref(), &actor) {
        Ok(a) => a,
        Err(resp) => return resp,
    };
    state.metrics.inc_writes();
    match writer
        .finish_split(order_up_db::FinishSplitRequest {
            order_id: id,
            expected_rev: body.expected_rev,
            issue_id: body.issue_id,
            identifier: body.identifier,
            actor: domain_actor,
            reason: body.reason,
            live_environments: state.live_environments.clone(),
        })
        .await
    {
        Ok(receipt) => json_ok(receipt),
        Err(err) => api_write_error(&state, &err),
    }
}

#[derive(Debug, Deserialize, Default)]
pub struct BackfillBody {
    #[serde(default)]
    pub force: bool,
}

/// `POST /api/v1/backfill` — run one-time work-order backfill for pre-order runs.
pub async fn backfill_runs(
    _actor: Actor,
    State(state): State<AppState>,
    Json(body): Json<BackfillBody>,
) -> Response {
    let Some(writer) = state.writer.as_ref() else {
        return read_only_api_response();
    };
    state.metrics.inc_writes();
    match writer.backfill_runs(body.force).await {
        Ok(outcome) => json_ok(outcome),
        Err(err) => api_write_error(&state, &err),
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BoundRunIntakeAction {
    PostRunShare,
    EnqueueRun,
    AttachSession,
    ResumePr,
    VerifyPr,
    RetryPrReview,
    UpdateBranch,
    ClosePr,
    ReconcilePrClose,
    DraftDescription,
    EditDraftDescription,
    LinkReplacement,
}

impl BoundRunIntakeAction {
    fn from_rpc_action(action: &str) -> Option<Self> {
        match action {
            "post_run_share" => Some(Self::PostRunShare),
            "resume_pr" => Some(Self::ResumePr),
            "verify_pr" => Some(Self::VerifyPr),
            "retry_pr_review" => Some(Self::RetryPrReview),
            "update_branch" => Some(Self::UpdateBranch),
            "close_pr" => Some(Self::ClosePr),
            "reconcile_pr_close" => Some(Self::ReconcilePrClose),
            "draft_description" => Some(Self::DraftDescription),
            "edit_draft_description" => Some(Self::EditDraftDescription),
            "link_replacement" => Some(Self::LinkReplacement),
            _ => None,
        }
    }

    fn decode_request(
        self,
        payload: serde_json::Value,
    ) -> Result<order_up_controller::rpc::ControllerRpcRequest, String> {
        use order_up_controller::rpc::{
            AttachSessionRpcRequest, ControllerRpcRequest, EnqueueRunRpcRequest,
        };
        match self {
            Self::EnqueueRun => {
                if payload.get("handoffId").is_some() || payload.get("handoff_id").is_some() {
                    return Err("Buzz handoffs require verified intake".to_owned());
                }
                serde_json::from_value::<EnqueueRunRpcRequest>(payload)
                    .map(|req| ControllerRpcRequest::EnqueueRun(Box::new(req)))
                    .map_err(|err| format!("Invalid enqueue_run request: {err}"))
            }
            Self::AttachSession => serde_json::from_value::<AttachSessionRpcRequest>(payload)
                .map(|req| ControllerRpcRequest::AttachSession(Box::new(req)))
                .map_err(|err| format!("Invalid attach_session request: {err}")),
            Self::PostRunShare
            | Self::ResumePr
            | Self::VerifyPr
            | Self::RetryPrReview
            | Self::UpdateBranch
            | Self::ClosePr
            | Self::ReconcilePrClose
            | Self::DraftDescription
            | Self::EditDraftDescription
            | Self::LinkReplacement => {
                ControllerRpcRequest::from_value(payload).map_err(|err| err.to_string())
            }
        }
    }
}

/// `POST /api/v1/rpc` — loopback RPC dispatcher.
pub async fn controller_rpc(
    _actor: Actor,
    State(state): State<AppState>,
    headers: axum::http::HeaderMap,
    Json(payload): Json<serde_json::Value>,
) -> Response {
    if let Some(bound_action) = payload["action"]
        .as_str()
        .and_then(BoundRunIntakeAction::from_rpc_action)
    {
        return dispatch_bound_run_intake(state, headers, payload, bound_action).await;
    }
    let Some(controller) = state.controller.as_ref() else {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            [(header::CACHE_CONTROL, "no-store")],
            Json(serde_json::json!({
                "error": "order up controller RPC is not enabled on this server instance."
            })),
        )
            .into_response();
    };
    // Middleware authenticates this token on loopback POSTs. Refuse a
    // hosted result if the operator has left token enforcement disabled.
    if payload["action"] == "lific_status"
        && state
            .api_write_token
            .as_deref()
            .is_none_or(|v| v.len() < 32)
    {
        return StatusCode::FORBIDDEN.into_response();
    }
    state.metrics.inc_writes();
    let rpc_req = match order_up_controller::rpc::ControllerRpcRequest::from_value(payload) {
        Ok(req) => req,
        Err(err) => {
            return (
                StatusCode::BAD_REQUEST,
                [(header::CACHE_CONTROL, "no-store")],
                Json(serde_json::json!({ "error": err.to_string() })),
            )
                .into_response();
        }
    };
    use order_up_controller::rpc::ControllerRpcRequest;
    let mut rpc_req = rpc_req;
    if let ControllerRpcRequest::ShareDigest { server, .. }
    | ControllerRpcRequest::MarkShare { server, .. } = &mut rpc_req
    {
        let Some(host) = state.paseo_server_id() else {
            return StatusCode::FORBIDDEN.into_response();
        };
        *server = host;
    }
    let mut origin = order_up_controller::rpc::TrustedRpcOrigin::default();
    if let order_up_controller::rpc::ControllerRpcRequest::ResolveDecisionChat(ref req) = rpc_req {
        let server_id = state.paseo_server_id();
        let agent = req.agent_id.to_string();
        origin.paseo_thread = order_up_board::board::paseo_thread_url(
            state.paseo_url.as_deref(),
            server_id.as_deref(),
            &agent,
        )
        .or_else(|| order_up_board::board::paseo_app_deep_link(server_id.as_deref(), &agent));
    }
    match controller.handle_rpc_with_origin(rpc_req, origin).await {
        Ok(result) => json_ok(result),
        Err(err) => {
            if let Some(write_err) = err.downcast_ref::<order_up_db::OrderWriteError>() {
                return api_write_error(&state, write_err);
            }
            (
                StatusCode::BAD_REQUEST,
                [(header::CACHE_CONTROL, "no-store")],
                Json(serde_json::json!({ "error": err.to_string() })),
            )
                .into_response()
        }
    }
}

fn origin_error_response(err: order_up_controller::paseo_origin::OriginError) -> Response {
    let status = match &err {
        order_up_controller::paseo_origin::OriginError::BadRequest(_) => StatusCode::BAD_REQUEST,
        order_up_controller::paseo_origin::OriginError::Forbidden(_) => StatusCode::FORBIDDEN,
    };
    (
        status,
        [(header::CACHE_CONTROL, "no-store")],
        Json(serde_json::json!({ "error": err.to_string() })),
    )
        .into_response()
}

async fn dispatch_bound_run_intake(
    state: AppState,
    headers: axum::http::HeaderMap,
    payload: serde_json::Value,
    action: BoundRunIntakeAction,
) -> Response {
    let Some(controller) = state.controller.as_ref() else {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            [(header::CACHE_CONTROL, "no-store")],
            Json(serde_json::json!({
                "error": "order up controller RPC is not enabled on this server instance."
            })),
        )
            .into_response();
    };
    if !payload.is_object() {
        return (
            StatusCode::BAD_REQUEST,
            [(header::CACHE_CONTROL, "no-store")],
            Json(serde_json::json!({ "error": "Expected a JSON object payload." })),
        )
            .into_response();
    }
    if let Err(err) = order_up_controller::paseo_origin::reject_untrusted_origin_fields(&payload) {
        return origin_error_response(err);
    }

    let hdr = |name: &str| {
        headers
            .get(name)
            .and_then(|v| v.to_str().ok())
            .map(str::trim)
            .filter(|s| !s.is_empty())
    };
    let secret = state.paseo_origin_secret();
    let expected_server = state.paseo_server_id();
    let verified = match order_up_controller::paseo_origin::verify_origin_headers(
        hdr(order_up_controller::paseo_origin::HEADER_ORIGIN_CONTEXT),
        hdr(order_up_controller::paseo_origin::HEADER_ORIGIN_PROOF),
        hdr(order_up_controller::paseo_origin::HEADER_SUBMISSION_ID),
        secret.as_deref(),
        controller.owner(),
        expected_server.as_deref(),
    ) {
        Ok(Some(origin)) => match controller.verify_live_paseo_origin(origin).await {
            Ok(live) => Some(live),
            Err(err) => return origin_error_response(err),
        },
        Ok(None) => None,
        Err(err) => return origin_error_response(err),
    };

    let rpc_req = match action.decode_request(payload) {
        Ok(req) => req,
        Err(err) => {
            return (
                StatusCode::BAD_REQUEST,
                [(header::CACHE_CONTROL, "no-store")],
                Json(serde_json::json!({ "error": err })),
            )
                .into_response();
        }
    };
    let origin = order_up_controller::rpc::TrustedRpcOrigin {
        verified_paseo_origin: verified,
        paseo_thread: None,
    };
    state.metrics.inc_writes();
    match controller.handle_rpc_with_origin(rpc_req, origin).await {
        Ok(result) => json_ok(result),
        Err(err) => {
            if let Some(write_err) = err.downcast_ref::<order_up_db::OrderWriteError>() {
                return api_write_error(&state, write_err);
            }
            (
                StatusCode::BAD_REQUEST,
                [(header::CACHE_CONTROL, "no-store")],
                Json(serde_json::json!({ "error": err.to_string() })),
            )
                .into_response()
        }
    }
}

/// `POST /api/v1/runs` — trackerless PA / orchestrator run intake (`enqueue_run`).
pub async fn enqueue_run(
    _actor: Actor,
    State(state): State<AppState>,
    headers: axum::http::HeaderMap,
    Json(payload): Json<serde_json::Value>,
) -> Response {
    dispatch_bound_run_intake(state, headers, payload, BoundRunIntakeAction::EnqueueRun).await
}

/// `POST /api/v1/runs/attach` — adopt an existing Paseo / Buzz sub-agent session (`attach_session`).
pub async fn attach_run_session(
    _actor: Actor,
    State(state): State<AppState>,
    headers: axum::http::HeaderMap,
    Json(payload): Json<serde_json::Value>,
) -> Response {
    dispatch_bound_run_intake(state, headers, payload, BoundRunIntakeAction::AttachSession).await
}

pub async fn post_run_share(
    actor: Actor,
    State(state): State<AppState>,
    Path(id): Path<String>,
    headers: axum::http::HeaderMap,
    Json(mut payload): Json<serde_json::Value>,
) -> Response {
    let Some(obj) = payload.as_object_mut() else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    obj.insert("action".into(), serde_json::json!("post_run_share"));
    obj.insert("run_id".into(), serde_json::json!(id));
    controller_rpc(actor, State(state), headers, Json(payload)).await
}

pub async fn get_run_share(
    _actor: Actor,
    State(state): State<AppState>,
    Path((id, item)): Path<(String, String)>,
) -> Response {
    match state.db.run_thread_snapshot(&id, i64::MAX).await {
        Ok(snapshot) => {
            match snapshot.and_then(|s| s.shares.into_iter().find(|s| s.post.item_id == item)) {
                Some(share) => json_ok(share),
                None => api_error(&state, OrderUpError::NotFound("Share not found.".into())),
            }
        }
        Err(err) => api_error(&state, err),
    }
}

/// `POST /api/v1/runs/{id}/reply` — submit an owner's answer to a pending worker question.
pub async fn reply_run_question(
    actor: Actor,
    State(state): State<AppState>,
    Path(id): Path<String>,
    Json(mut payload): Json<serde_json::Value>,
) -> Response {
    let Some(obj) = payload.as_object_mut() else {
        return (
            StatusCode::BAD_REQUEST,
            [(header::CACHE_CONTROL, "no-store")],
            Json(serde_json::json!({ "error": "Expected a JSON object payload." })),
        )
            .into_response();
    };
    let action = if obj.contains_key("item_id") {
        "reply_run_share"
    } else {
        "reply_run_question"
    };
    obj.insert("action".to_owned(), serde_json::json!(action));
    obj.insert("run_id".to_owned(), serde_json::json!(id));
    controller_rpc(
        actor,
        State(state),
        axum::http::HeaderMap::new(),
        Json(payload),
    )
    .await
}

#[derive(Debug, Default, Deserialize)]
pub struct PaseoThreadRunsQuery {
    #[serde(default)]
    pub delivery: bool,
    #[serde(default)]
    pub server_id: Option<String>,
    #[serde(default)]
    pub conversation_agent_id: Option<String>,
    #[serde(default)]
    pub limit: Option<i64>,
}

/// `GET /api/v1/paseo/threads/runs` — list Paseo-bound run snapshots for reconciliation.
pub async fn paseo_thread_runs(
    _actor: Actor,
    State(state): State<AppState>,
    Query(query): Query<PaseoThreadRunsQuery>,
) -> Response {
    let server_id = query
        .server_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToOwned::to_owned)
        .or_else(|| state.paseo_server_id());
    let conv = query
        .conversation_agent_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let limit = query.limit.unwrap_or(100);
    let result = if query.delivery {
        state
            .db
            .run_thread_delivery_for_server(server_id.as_deref(), conv, limit)
            .await
    } else {
        state
            .db
            .run_thread_snapshots_for_server(server_id.as_deref(), conv, limit)
            .await
    };
    match result {
        Ok(runs) => json_ok(serde_json::json!({
            "server_id": server_id,
            "runs": runs,
        })),
        Err(err) => api_error(&state, err),
    }
}

#[derive(Debug, Default, Deserialize)]
pub struct PaseoThreadDetailQuery {
    #[serde(default)]
    pub after_seq: Option<i64>,
}

/// `GET /api/v1/paseo/threads/runs/{id}` — single bound run card snapshot and events.
pub async fn paseo_thread_run_detail(
    _actor: Actor,
    State(state): State<AppState>,
    Path(id): Path<String>,
    Query(query): Query<PaseoThreadDetailQuery>,
) -> Response {
    let after_seq = query.after_seq.unwrap_or(0).max(0);
    match state.db.run_thread_snapshot(&id, after_seq).await {
        Ok(Some(snapshot)) => json_ok(snapshot),
        Ok(None) => api_error(&state, OrderUpError::NotFound(format!("bound run {id}"))),
        Err(err) => api_error(&state, err),
    }
}

/// `GET /api/v1/runs/{id}/runtime-trace` — bounded `spanshot` before/after runtime
/// trace diff captured during regression proof for run `id`.
pub async fn run_runtime_trace(
    _actor: Actor,
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Response {
    match state.db.run_runtime_trace(&id).await {
        Ok(Some(record)) => json_ok(record),
        Ok(None) => api_error(
            &state,
            OrderUpError::NotFound(format!("runtime trace diff for run {id}")),
        ),
        Err(err) => api_error(&state, err),
    }
}

/// `GET /api/v1/paseo/threads/runs/{id}/runtime-trace` — read-only runtime trace
/// diff drill-down for a Paseo-bound run card.
pub async fn paseo_thread_run_runtime_trace(
    _actor: Actor,
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Response {
    match state.db.run_thread_snapshot(&id, i64::MAX).await {
        Ok(Some(_)) => {}
        Ok(None) => return api_error(&state, OrderUpError::NotFound(format!("bound run {id}"))),
        Err(err) => return api_error(&state, err),
    }
    match state.db.run_runtime_trace(&id).await {
        Ok(Some(record)) => json_ok(record),
        Ok(None) => api_error(
            &state,
            OrderUpError::NotFound(format!("runtime trace diff for run {id}")),
        ),
        Err(err) => api_error(&state, err),
    }
}

fn visual_artifact_image_response(
    artifact: order_up_db::visual_artifacts::StoredVisualArtifact,
) -> Response {
    (
        StatusCode::OK,
        [
            (header::CONTENT_TYPE, artifact.meta.mime.as_str()),
            (header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
            (header::CONTENT_SECURITY_POLICY, "default-src 'none'"),
            (header::CACHE_CONTROL, "private, max-age=3600"),
        ],
        artifact.bytes,
    )
        .into_response()
}

/// `GET /api/v1/runs/{id}/visual-artifacts` — sanitized visual browser QA
/// metadata list for run `id`'s active attempt and head.
pub async fn run_visual_artifacts(
    _actor: Actor,
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Response {
    match state.db.run_visual_artifacts(&id).await {
        Ok(artifacts) => {
            let summary = order_up_core::visual_qa::summarize_visual_artifacts(artifacts.clone());
            json_ok(serde_json::json!({
                "run_id": id,
                "summary": summary,
                "artifacts": artifacts,
            }))
        }
        Err(err) => api_error(&state, err),
    }
}

/// `GET /api/v1/runs/{id}/visual-artifacts/{artifact_id}` — serves a single
/// validated raster screenshot (`image/jpeg` or `image/png`) with strict headers.
pub async fn run_visual_artifact_bytes(
    _actor: Actor,
    State(state): State<AppState>,
    Path((id, artifact_id)): Path<(String, String)>,
) -> Response {
    match state.db.run_visual_artifact(&id, &artifact_id).await {
        Ok(Some(artifact)) => visual_artifact_image_response(artifact),
        Ok(None) => api_error(
            &state,
            OrderUpError::NotFound(format!("visual artifact {artifact_id} for run {id}")),
        ),
        Err(err) => api_error(&state, err),
    }
}

/// `GET /api/v1/paseo/threads/runs/{id}/visual-artifacts` — read-only Paseo run
/// card drill-down returning sanitized metadata and bounded raster `data_url` previews.
pub async fn paseo_thread_run_visual_artifacts(
    _actor: Actor,
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Response {
    match state.db.run_thread_snapshot(&id, i64::MAX).await {
        Ok(Some(_)) => {}
        Ok(None) => return api_error(&state, OrderUpError::NotFound(format!("bound run {id}"))),
        Err(err) => return api_error(&state, err),
    }
    match state.db.run_visual_artifacts_with_bytes(&id).await {
        Ok(items) => {
            let refs: Vec<_> = items.iter().map(|i| i.meta.clone()).collect();
            let summary = order_up_core::visual_qa::summarize_visual_artifacts(refs);
            let previews: Vec<serde_json::Value> = items
                .into_iter()
                .map(|item| {
                    let b64 = order_up_core::visual_qa::encode_base64(&item.bytes);
                    let data_url = format!("data:{};base64,{b64}", item.meta.mime.as_str());
                    serde_json::json!({
                        "artifact_id": item.meta.artifact_id,
                        "criterion": item.meta.criterion,
                        "step": item.meta.step,
                        "kind": item.meta.kind,
                        "outcome": item.meta.outcome,
                        "mime": item.meta.mime,
                        "sha256": item.meta.sha256,
                        "byte_len": item.meta.byte_len,
                        "width": item.meta.width,
                        "height": item.meta.height,
                        "data_url": data_url,
                    })
                })
                .collect();
            json_ok(serde_json::json!({
                "run_id": id,
                "summary": summary,
                "artifacts": previews,
            }))
        }
        Err(err) => api_error(&state, err),
    }
}

/// `GET /api/v1/paseo/threads/runs/{id}/visual-artifacts/{artifact_id}` — serves
/// a single raster screenshot for a Paseo-bound run.
pub async fn paseo_thread_run_visual_artifact_bytes(
    _actor: Actor,
    State(state): State<AppState>,
    Path((id, artifact_id)): Path<(String, String)>,
) -> Response {
    match state.db.run_thread_snapshot(&id, i64::MAX).await {
        Ok(Some(_)) => {}
        Ok(None) => return api_error(&state, OrderUpError::NotFound(format!("bound run {id}"))),
        Err(err) => return api_error(&state, err),
    }
    match state.db.run_visual_artifact(&id, &artifact_id).await {
        Ok(Some(artifact)) => visual_artifact_image_response(artifact),
        Ok(None) => api_error(
            &state,
            OrderUpError::NotFound(format!("visual artifact {artifact_id} for run {id}")),
        ),
        Err(err) => api_error(&state, err),
    }
}

#[derive(Debug, Default, Deserialize)]
pub struct AttemptTranscriptQuery {
    #[serde(default)]
    pub tail: Option<usize>,
}

/// `GET /api/v1/paseo/threads/runs/{id}/attempts/{agent_id}/transcript` — strictly
/// read-only transcript read for one worker session belonging to `id`.
pub async fn paseo_thread_attempt_transcript(
    _actor: Actor,
    State(state): State<AppState>,
    Path((id, agent_id)): Path<(String, String)>,
    Query(query): Query<AttemptTranscriptQuery>,
) -> Response {
    let Some(controller) = state.controller.as_ref() else {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            [(header::CACHE_CONTROL, "no-store")],
            Json(serde_json::json!({
                "error": "order up controller is not enabled on this server instance."
            })),
        )
            .into_response();
    };
    let tail = query.tail.unwrap_or(120).clamp(1, 200);
    match controller
        .read_attempt_transcript(&id, &agent_id, tail)
        .await
    {
        Ok(transcript) => json_ok(transcript),
        Err(err) => (
            StatusCode::NOT_FOUND,
            [(header::CACHE_CONTROL, "no-store")],
            Json(serde_json::json!({ "error": err.to_string() })),
        )
            .into_response(),
    }
}

#[derive(Debug, Deserialize)]
pub struct PaseoThreadAckBody {
    #[serde(default)]
    pub card_message_id: Option<String>,
    #[serde(default)]
    pub delivered_event_ids: Vec<String>,
    #[serde(default)]
    pub parent_unavailable: Option<bool>,
    #[serde(default)]
    pub reason: Option<String>,
}

/// `POST /api/v1/paseo/threads/runs/{id}/ack` — record card placement, delivered
/// history notice IDs, or parent conversation unavailability.
pub async fn paseo_thread_ack(
    _actor: Actor,
    State(state): State<AppState>,
    Path(id): Path<String>,
    Json(body): Json<PaseoThreadAckBody>,
) -> Response {
    let Some(writer) = state.writer.as_ref() else {
        return read_only_api_response();
    };
    state.metrics.inc_writes();
    if let Some(card_id) = body
        .card_message_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty() && s.len() <= 200)
    {
        if let Err(err) = writer
            .mark_thread_card_placed(id.clone(), card_id.to_owned())
            .await
        {
            return api_write_error(&state, &err);
        }
    }
    let delivered_count = if !body.delivered_event_ids.is_empty() {
        let bounded: Vec<String> = body
            .delivered_event_ids
            .into_iter()
            .take(100)
            .filter(|s| !s.trim().is_empty() && s.len() <= 200)
            .collect();
        match writer
            .mark_thread_events_delivered(id.clone(), bounded)
            .await
        {
            Ok(n) => n,
            Err(err) => return api_write_error(&state, &err),
        }
    } else {
        0
    };
    if body.parent_unavailable == Some(true) {
        let reason = body
            .reason
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("Originating conversation is archived, deleted, or inaccessible.");
        if let Err(err) = writer
            .mark_thread_parent_unavailable(id.clone(), reason.to_owned())
            .await
        {
            return api_write_error(&state, &err);
        }
    }
    json_ok(serde_json::json!({
        "run_id": id,
        "delivered_count": delivered_count,
    }))
}

/// `GET /api/v1/cluster` — live Kubernetes Sandbox, worker claim, quota, and gate snapshot.
pub async fn cluster_status(_actor: Actor, State(state): State<AppState>) -> Response {
    let Some(controller) = state.controller.as_ref() else {
        return json_ok(serde_json::json!({ "configured": false }));
    };
    match controller.cluster_snapshot().await {
        Ok(Some(snapshot)) => json_ok(serde_json::json!({
            "configured": true,
            "snapshot": snapshot,
        })),
        Ok(None) => json_ok(serde_json::json!({ "configured": false })),
        Err(err) => (
            StatusCode::BAD_GATEWAY,
            [(header::CACHE_CONTROL, "no-store")],
            Json(serde_json::json!({ "error": err.to_string() })),
        )
            .into_response(),
    }
}

fn cluster_controller_unavailable() -> Response {
    (
        StatusCode::SERVICE_UNAVAILABLE,
        [(header::CACHE_CONTROL, "no-store")],
        Json(serde_json::json!({
            "error": "order up controller is not enabled on this server instance."
        })),
    )
        .into_response()
}

/// `POST /api/v1/cluster/sandboxes/{name}/stop` — stop/delete a Sandbox in the dev's namespace.
pub async fn stop_cluster_sandbox(
    _actor: Actor,
    State(state): State<AppState>,
    Path(name): Path<String>,
) -> Response {
    let Some(controller) = state.controller.as_ref() else {
        return cluster_controller_unavailable();
    };
    state.metrics.inc_writes();
    match controller.stop_cluster_sandbox(&name).await {
        Ok(()) => json_ok(serde_json::json!({ "ok": true, "sandbox": name })),
        Err(err) => (
            StatusCode::BAD_REQUEST,
            [(header::CACHE_CONTROL, "no-store")],
            Json(serde_json::json!({ "error": err.to_string() })),
        )
            .into_response(),
    }
}

/// `POST /api/v1/cluster/workers/spawn` — dispatch a headless K8s `agent-worker` SandboxClaim.
pub async fn spawn_cluster_worker(
    _actor: Actor,
    State(state): State<AppState>,
    Json(req): Json<order_up_controller::cluster::WorkerTaskRequest>,
) -> Response {
    let Some(controller) = state.controller.as_ref() else {
        return cluster_controller_unavailable();
    };
    state.metrics.inc_writes();
    match controller.spawn_cluster_worker(&req).await {
        Ok(handle) => json_ok(handle),
        Err(err) => (
            StatusCode::BAD_REQUEST,
            [(header::CACHE_CONTROL, "no-store")],
            Json(serde_json::json!({ "error": err.to_string() })),
        )
            .into_response(),
    }
}

/// `POST /api/v1/cluster/workers/{name}/cancel` — cancel a headless K8s worker SandboxClaim.
pub async fn cancel_cluster_worker(
    _actor: Actor,
    State(state): State<AppState>,
    Path(name): Path<String>,
) -> Response {
    let Some(controller) = state.controller.as_ref() else {
        return cluster_controller_unavailable();
    };
    state.metrics.inc_writes();
    match controller.cancel_cluster_worker(&name).await {
        Ok(()) => json_ok(serde_json::json!({ "ok": true, "claim": name })),
        Err(err) => (
            StatusCode::BAD_REQUEST,
            [(header::CACHE_CONTROL, "no-store")],
            Json(serde_json::json!({ "error": err.to_string() })),
        )
            .into_response(),
    }
}

/// `POST /api/v1/phase/activity` — record active post-staging-deploy phase process.
pub async fn record_phase_activity(
    _actor: Actor,
    State(state): State<AppState>,
    Json(req): Json<order_up_db::PhaseActivityRequest>,
) -> Response {
    let Some(writer) = state.writer.as_ref() else {
        return read_only_api_response();
    };
    state.metrics.inc_writes();
    match writer.record_phase_activity(req).await {
        Ok(()) => json_ok(serde_json::json!({ "ok": true })),
        Err(err) => api_write_error(&state, &err),
    }
}

/// `DELETE /api/v1/phase/activity` — clear finished post-staging-deploy phase process.
pub async fn clear_phase_activity(
    _actor: Actor,
    State(state): State<AppState>,
    Json(req): Json<order_up_db::PhaseActivityRequest>,
) -> Response {
    let Some(writer) = state.writer.as_ref() else {
        return read_only_api_response();
    };
    state.metrics.inc_writes();
    match writer.clear_phase_activity(req).await {
        Ok(()) => json_ok(serde_json::json!({ "ok": true })),
        Err(err) => api_write_error(&state, &err),
    }
}

/// `POST /api/v1/phase/deployment` — record verified post-staging deployment observation.
pub async fn record_phase_deployment(
    _actor: Actor,
    State(state): State<AppState>,
    Json(req): Json<order_up_db::RecordDeploymentRequest>,
) -> Response {
    let Some(writer) = state.writer.as_ref() else {
        return read_only_api_response();
    };
    state.metrics.inc_writes();
    match writer.record_delivery_deployment(req).await {
        Ok(()) => json_ok(serde_json::json!({ "ok": true })),
        Err(err) => api_write_error(&state, &err),
    }
}

/// `POST /api/v1/browser-review/reply` — persist idempotent browser review command/reply.
pub async fn record_browser_review_reply(
    _actor: Actor,
    State(state): State<AppState>,
    Json(req): Json<order_up_db::BrowserReviewReplyRequest>,
) -> Response {
    let Some(writer) = state.writer.as_ref() else {
        return read_only_api_response();
    };
    state.metrics.inc_writes();
    match writer.record_browser_review_reply(req).await {
        Ok(()) => json_ok(serde_json::json!({ "ok": true })),
        Err(err) => api_write_error(&state, &err),
    }
}

/// `POST /api/v1/mcp/advisor` — harness-agnostic MCP JSON-RPC 2.0 endpoint exposing
/// `consult_advisor` and `advisor_budget` to coding CLIs (loopback + CSRF/token guarded).
pub async fn advisor_mcp(
    _actor: Actor,
    State(state): State<AppState>,
    Json(req): Json<order_up_controller::advisor_mcp::JsonRpcRequest>,
) -> Response {
    let Some(controller) = state.controller.as_ref() else {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            [(header::CACHE_CONTROL, "no-store")],
            Json(order_up_controller::advisor_mcp::JsonRpcResponse::err(
                req.id.unwrap_or(serde_json::Value::Null),
                -32000,
                "order up controller is not enabled on this server instance.",
            )),
        )
            .into_response();
    };
    let is_write_call = req.method == "tools/call"
        && matches!(
            req.params.get("name").and_then(serde_json::Value::as_str),
            Some("consult_advisor" | "save_checkpoint")
        );
    if is_write_call {
        state.metrics.inc_writes();
    }
    match order_up_controller::advisor_mcp::handle_rpc(controller.as_ref(), req).await {
        Some(resp) => (
            StatusCode::OK,
            [(header::CACHE_CONTROL, "no-store")],
            Json(resp),
        )
            .into_response(),
        None => (
            StatusCode::NO_CONTENT,
            [(header::CACHE_CONTROL, "no-store")],
        )
            .into_response(),
    }
}

/// `POST /api/v1/browser-review/check` — record reviewer browser criterion check outcome.
pub async fn record_browser_review_check(
    _actor: Actor,
    State(state): State<AppState>,
    Json(req): Json<order_up_db::BrowserReviewCheckRequest>,
) -> Response {
    let Some(writer) = state.writer.as_ref() else {
        return read_only_api_response();
    };
    state.metrics.inc_writes();
    match writer.record_browser_review_check(req).await {
        Ok(()) => json_ok(serde_json::json!({ "ok": true })),
        Err(err) => api_write_error(&state, &err),
    }
}

fn desk_refused(message: impl Into<String>, moved: bool) -> Response {
    json_ok(serde_json::json!({
        "refused": {
            "message": message.into(),
            "moved": moved,
        }
    }))
}

fn desk_error_to_answer(state: &AppState, err: order_up_db::OrderWriteError) -> Response {
    use order_up_db::OrderWriteError;
    use sole_writer::durable::SubmitError;
    use sole_writer::WriteError;

    if err.is_unavailable()
        || matches!(
            err,
            OrderWriteError::Write(WriteError::OutcomeUnknown)
                | OrderWriteError::Durable(SubmitError::Storage)
        )
    {
        return api_write_error(state, &err);
    }
    let moved = matches!(err, OrderWriteError::Domain(OrderUpError::RouteMoved(_)));
    desk_refused(err.to_string(), moved)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrderDeskDetailRequest {
    pub lookup: OrderLookup,
}

#[derive(Debug, Clone, PartialEq)]
pub struct OrderDeskRecordRequest {
    pub order_id: String,
    pub actor: Option<String>,
    pub reason: String,
    pub expected_rev: Option<i64>,
    pub station: String,
    pub entry: order_up_core::amendments::RecordEntry,
    pub payload: serde_json::Value,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrderDeskRetrySplitRequest {
    pub order_id: String,
    pub actor: Option<String>,
    pub reason: String,
    pub expected_rev: i64,
}

#[derive(Debug, Clone)]
pub enum OrderDeskAmendment {
    Split(order_up_controller::SplitExecutionMode),
    Route(order_up_db::AmendmentAction),
}

#[derive(Debug, Clone)]
pub struct OrderDeskAmendRequest {
    pub order_id: String,
    pub actor: Option<String>,
    pub reason: String,
    pub expected_rev: i64,
    pub amendment: OrderDeskAmendment,
}

/// Strongly-typed `POST /api/v1/desk` request envelope.
#[derive(Debug, Clone)]
pub enum OrderDeskRequest {
    Detail(OrderDeskDetailRequest),
    Record(Box<OrderDeskRecordRequest>),
    RetrySplit(OrderDeskRetrySplitRequest),
    Amend(Box<OrderDeskAmendRequest>),
}

#[derive(Deserialize)]
struct OrderDeskDetailWire {
    #[serde(default)]
    order_id: Option<String>,
    #[serde(default)]
    run_id: Option<String>,
}

fn deserialize_present_json_value<'de, D>(
    deserializer: D,
) -> std::result::Result<Option<serde_json::Value>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    serde_json::Value::deserialize(deserializer).map(Some)
}

#[derive(Deserialize)]
struct OrderDeskRecordWire {
    #[serde(default)]
    order_id: Option<String>,
    #[serde(default)]
    actor: Option<String>,
    #[serde(default)]
    reason: Option<String>,
    #[serde(default)]
    expected_rev: Option<i64>,
    #[serde(default)]
    station: Option<String>,
    #[serde(default)]
    entry: Option<serde_json::Value>,
    #[serde(default, deserialize_with = "deserialize_present_json_value")]
    payload: Option<serde_json::Value>,
}

#[derive(Deserialize)]
struct OrderDeskRetrySplitWire {
    #[serde(default)]
    order_id: Option<String>,
    #[serde(default)]
    actor: Option<String>,
    #[serde(default)]
    reason: Option<String>,
    #[serde(default)]
    expected_rev: Option<i64>,
}

#[derive(Deserialize)]
struct OrderDeskAmendMetaWire {
    #[serde(default)]
    order_id: Option<String>,
    #[serde(default)]
    actor: Option<String>,
    #[serde(default)]
    reason: Option<String>,
    #[serde(default)]
    expected_rev: Option<i64>,
    #[serde(default)]
    amendment: Option<String>,
    #[serde(default)]
    kind: Option<String>,
    #[serde(default)]
    title: Option<String>,
    #[serde(default)]
    description: Option<String>,
}

impl OrderDeskRequest {
    pub fn from_value(req: serde_json::Value) -> Result<Self, String> {
        let Some(action) = req.get("action").and_then(serde_json::Value::as_str) else {
            return Err("Missing order desk action".to_owned());
        };
        match action {
            "detail" => {
                let wire: OrderDeskDetailWire = serde_json::from_value(req)
                    .map_err(|err| format!("Invalid detail payload: {err}"))?;
                let lookup = if let Some(oid) = wire.order_id {
                    OrderLookup::OrderId(oid)
                } else if let Some(rid) = wire.run_id {
                    OrderLookup::RunId(rid)
                } else {
                    return Err("Missing order_id or run_id".to_owned());
                };
                Ok(Self::Detail(OrderDeskDetailRequest { lookup }))
            }
            "record" => {
                let wire: OrderDeskRecordWire = serde_json::from_value(req)
                    .map_err(|err| format!("Invalid record payload: {err}"))?;
                let order_id = wire.order_id.ok_or_else(|| "Missing order_id".to_owned())?;
                let station = wire
                    .station
                    .ok_or_else(|| "Missing station key".to_owned())?;
                let entry = wire
                    .entry
                    .and_then(|v| serde_json::from_value(v).ok())
                    .unwrap_or(order_up_core::amendments::RecordEntry::Produced);
                Ok(Self::Record(Box::new(OrderDeskRecordRequest {
                    order_id,
                    actor: wire.actor,
                    reason: wire.reason.unwrap_or_default(),
                    expected_rev: wire.expected_rev,
                    station,
                    entry,
                    payload: wire.payload.unwrap_or_else(|| serde_json::json!({})),
                })))
            }
            "retry_split" => {
                let wire: OrderDeskRetrySplitWire = serde_json::from_value(req)
                    .map_err(|err| format!("Invalid retry_split payload: {err}"))?;
                let order_id = wire.order_id.ok_or_else(|| "Missing order_id".to_owned())?;
                let expected_rev = wire
                    .expected_rev
                    .ok_or_else(|| "Missing expected_rev".to_owned())?;
                Ok(Self::RetrySplit(OrderDeskRetrySplitRequest {
                    order_id,
                    actor: wire.actor,
                    reason: wire.reason.unwrap_or_default(),
                    expected_rev,
                }))
            }
            "amend" => {
                let wire: OrderDeskAmendMetaWire = serde_json::from_value(req.clone())
                    .map_err(|err| format!("Invalid amendment payload: {err}"))?;
                let order_id = wire.order_id.ok_or_else(|| "Missing order_id".to_owned())?;
                let expected_rev = wire
                    .expected_rev
                    .ok_or_else(|| "Missing expected_rev".to_owned())?;
                let amendment = if wire.amendment.as_deref() == Some("split") {
                    let mode = match (wire.kind, wire.title) {
                        (Some(kind), Some(title)) => {
                            order_up_controller::SplitExecutionMode::Start(
                                order_up_controller::StartSplit {
                                    kind,
                                    title,
                                    description: wire.description,
                                },
                            )
                        }
                        _ => order_up_controller::SplitExecutionMode::Retry,
                    };
                    OrderDeskAmendment::Split(mode)
                } else {
                    let parsed_action: order_up_db::AmendmentAction =
                        serde_json::from_value(req)
                            .map_err(|err| format!("Invalid amendment payload: {err}"))?;
                    OrderDeskAmendment::Route(parsed_action)
                };
                Ok(Self::Amend(Box::new(OrderDeskAmendRequest {
                    order_id,
                    actor: wire.actor,
                    reason: wire.reason.unwrap_or_default(),
                    expected_rev,
                    amendment,
                })))
            }
            other => Err(format!("Unknown order desk action: {other}")),
        }
    }
}

/// `POST /api/v1/desk` — loopback order-desk dispatcher for
/// (`detail`, `record`, `amend`, `retry_split`) returning `{detail}`, `{done}`, or `{refused}`.
pub async fn order_desk(
    actor: Actor,
    State(state): State<AppState>,
    Json(raw): Json<serde_json::Value>,
) -> Response {
    let Some(action) = raw.get("action").and_then(serde_json::Value::as_str) else {
        return desk_refused("Missing order desk action", false);
    };

    if action == "detail" {
        let OrderDeskRequest::Detail(detail_req) = (match OrderDeskRequest::from_value(raw) {
            Ok(req) => req,
            Err(msg) => return desk_refused(msg, false),
        }) else {
            unreachable!();
        };
        return match state
            .db
            .order_detail(detail_req.lookup, &state.live_environments)
            .await
        {
            Ok(detail) => json_ok(serde_json::json!({ "detail": detail })),
            Err(err) => desk_refused(err.to_string(), false),
        };
    }

    let Some(writer) = state.writer.as_ref() else {
        return read_only_api_response();
    };
    let domain_actor =
        match parse_request_actor(raw.get("actor").and_then(serde_json::Value::as_str), &actor) {
            Ok(a) => a,
            Err(resp) => return resp,
        };

    let request = match OrderDeskRequest::from_value(raw) {
        Ok(req) => req,
        Err(msg) => return desk_refused(msg, false),
    };

    state.metrics.inc_writes();
    match request {
        OrderDeskRequest::Detail(_) => unreachable!(),
        OrderDeskRequest::Record(rec) => {
            match writer
                .record_station(order_up_db::RecordStationRequest {
                    order_id: rec.order_id,
                    station_key: rec.station,
                    entry: rec.entry,
                    actor: domain_actor,
                    reason: rec.reason,
                    payload: rec.payload,
                    expected_rev: rec.expected_rev,
                    live_environments: state.live_environments.clone(),
                })
                .await
            {
                Ok(out) => json_ok(serde_json::json!({ "done": { "message": out.message } })),
                Err(err) => desk_error_to_answer(&state, err),
            }
        }
        OrderDeskRequest::RetrySplit(retry) => {
            let Some(controller) = state.controller.as_ref() else {
                return desk_refused(
                    "Split retries require the order up controller to be active.",
                    false,
                );
            };
            match controller
                .execute_split(order_up_controller::ExecuteSplitRequest {
                    order_id: retry.order_id,
                    expected_rev: retry.expected_rev,
                    actor: domain_actor,
                    reason: retry.reason,
                    mode: order_up_controller::SplitExecutionMode::Retry,
                })
                .await
            {
                Ok(message) => json_ok(serde_json::json!({ "done": { "message": message } })),
                Err(err) => match err.downcast::<order_up_db::OrderWriteError>() {
                    Ok(write_err) => desk_error_to_answer(&state, write_err),
                    Err(other) => desk_refused(other.to_string(), false),
                },
            }
        }
        OrderDeskRequest::Amend(amend) => match amend.amendment {
            OrderDeskAmendment::Split(mode) => {
                let Some(controller) = state.controller.as_ref() else {
                    return desk_refused(
                        "Order splits require the order up controller to be active.",
                        false,
                    );
                };
                match controller
                    .execute_split(order_up_controller::ExecuteSplitRequest {
                        order_id: amend.order_id,
                        expected_rev: amend.expected_rev,
                        actor: domain_actor,
                        reason: amend.reason,
                        mode,
                    })
                    .await
                {
                    Ok(message) => json_ok(serde_json::json!({ "done": { "message": message } })),
                    Err(err) => match err.downcast::<order_up_db::OrderWriteError>() {
                        Ok(write_err) => desk_error_to_answer(&state, write_err),
                        Err(other) => desk_refused(other.to_string(), false),
                    },
                }
            }
            OrderDeskAmendment::Route(parsed_action) => {
                match writer
                    .amend_route(order_up_db::AmendRouteRequest {
                        order_id: amend.order_id,
                        actor: domain_actor,
                        reason: amend.reason,
                        expected_rev: amend.expected_rev,
                        action: parsed_action,
                        live_environments: state.live_environments.clone(),
                    })
                    .await
                {
                    Ok(out) => json_ok(serde_json::json!({ "done": { "message": out.message } })),
                    Err(err) => desk_error_to_answer(&state, err),
                }
            }
        },
    }
}

/// `GET /api/v1/board` — order up decision board snapshot.
pub async fn board_snapshot(_actor: Actor, State(state): State<AppState>) -> Response {
    if let Some(controller) = state.controller.as_ref() {
        return match controller.board_snapshot().await {
            Ok(doc) => json_ok(doc),
            Err(err) => (
                StatusCode::BAD_GATEWAY,
                [(header::CACHE_CONTROL, "no-store")],
                Json(serde_json::json!({ "error": err.to_string() })),
            )
                .into_response(),
        };
    }
    // Read-only fallback when controller is not attached: construct store-only board.
    let now = state.now();
    let now_unix = now.unix_timestamp() as f64;
    let overview = match state.db.runs_overview(now_unix).await {
        Ok(o) => o,
        Err(e) => return api_error(&state, e),
    };
    let nodes: Vec<serde_json::Value> = overview
        .runs
        .iter()
        .map(|r| {
            serde_json::json!({
                "key": r.identifier,
                "label": r.identifier,
                "title": r.title,
                "status": r.status,
                "issueRef": r.identifier,
                "issueId": r.issue_id,
                "detail": r.summary,
                "run": r.id,
                "prUrl": r.pr_url,
                "worker": r.worker,
                "requires": [],
                "children": [],
            })
        })
        .collect();
    let keys: Vec<String> = overview.runs.iter().map(|r| r.identifier.clone()).collect();
    let active_keys: Vec<String> = overview
        .runs
        .iter()
        .filter(|r| r.status == "active")
        .map(|r| r.identifier.clone())
        .collect();
    let call_keys: Vec<String> = overview
        .runs
        .iter()
        .filter(|r| r.status == "needs_call")
        .map(|r| r.identifier.clone())
        .collect();
    json_ok(serde_json::json!({
        "plan": "LAB-PLAN-1",
        "observed": order_up_core::format_utc_seconds(now),
        "done": overview.closed_count,
        "total": nodes.len(),
        "streams": [{
            "key": "order-up",
            "title": "order up workstreams",
            "status": if !call_keys.is_empty() { "needs_call" } else if !active_keys.is_empty() { "active" } else { "planned" },
            "keys": keys,
            "activeKeys": active_keys,
            "callKeys": call_keys,
        }],
        "nodes": nodes,
    }))
}

/// `POST /api/v1/intake` — promote a watch finding into Lific.
pub async fn promote_intake(
    _actor: Actor,
    State(state): State<AppState>,
    Json(payload): Json<serde_json::Value>,
) -> Response {
    let Some(controller) = state.controller.as_ref() else {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            [(header::CACHE_CONTROL, "no-store")],
            Json(serde_json::json!({
                "error": "order up intake requires the Rust controller to be enabled."
            })),
        )
            .into_response();
    };
    state.metrics.inc_writes();
    match controller.promote_intake(payload).await {
        Ok(res) => json_ok(res),
        Err(err) => (
            StatusCode::BAD_REQUEST,
            [(header::CACHE_CONTROL, "no-store")],
            Json(serde_json::json!({ "error": err.to_string() })),
        )
            .into_response(),
    }
}

/// `POST /api/v1/titles` — best-effort workspace title refresh hook.
pub async fn refresh_titles(
    _actor: Actor,
    State(state): State<AppState>,
    Json(_payload): Json<serde_json::Value>,
) -> Response {
    if state.is_read_only() {
        return read_only_api_response();
    }
    json_ok(serde_json::json!({ "ok": true }))
}

#[derive(Debug, Deserialize)]
pub struct TestsHealthQuery {
    pub test: Option<String>,
    pub repo: Option<String>,
    pub status: Option<String>,
    pub days: Option<u32>,
    pub limit: Option<usize>,
}

/// `GET /api/v1/tests` — agent-queryable test health & flake classification
/// merging `runs.sqlite3` (`test_outcomes` + `pr_flake_proposals`) with recent
/// `lab-gate` history JSONL failure/hang records.
pub async fn tests_health(
    _actor: Actor,
    State(state): State<AppState>,
    Query(query): Query<TestsHealthQuery>,
) -> Response {
    if query.test.as_deref().is_some_and(|t| t.len() > 256) {
        return api_error(
            &state,
            OrderUpError::InvalidInput("test query exceeds 256 bytes".to_owned()),
        );
    }
    let status_filter = match query
        .status
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        None => None,
        Some(raw) => match order_up_core::test_health::TestHealthStatus::parse(raw) {
            Some(st) => Some(st),
            None => {
                return api_error(
                    &state,
                    OrderUpError::InvalidInput(format!(
                        "invalid status `{raw}`; expected healthy, flaky, broken, or unknown"
                    )),
                );
            }
        },
    };
    let window_days = query.days.unwrap_or(14).clamp(1, 90);
    let limit = query.limit.unwrap_or(100).clamp(1, 500);
    let now = state.now();
    let now_unix = now.unix_timestamp() as f64;
    let since_iso =
        order_up_core::format_utc_seconds(now - time::Duration::days(window_days as i64));

    let (mut observations, open_proposals) = match state
        .db
        .test_health_inputs(query.repo.as_deref(), &since_iso, 2000)
        .await
    {
        Ok(res) => res,
        Err(err) => return api_error(&state, err),
    };

    // Merge local `lab-gate` history records (failed_tests / hung_tests) from the last 8 days.
    let history_home = state.builder.home.clone();
    let history_days = (window_days as usize).clamp(1, 8);
    let local_events = tokio::task::spawn_blocking(move || {
        order_up_board::source::read_events_days(&history_home, now_unix, history_days)
    })
    .await
    .unwrap_or_default();

    // Index `admitted` events by owner so `finished` events inherit project/branch when omitted.
    let mut owner_meta: std::collections::HashMap<String, (Option<String>, Option<String>)> =
        std::collections::HashMap::new();
    for ev in &local_events {
        if let Some(ref owner) = ev.owner {
            if ev.project.is_some() || ev.branch.is_some() {
                let entry = owner_meta.entry(owner.clone()).or_insert((None, None));
                if ev.project.is_some() {
                    entry.0 = ev.project.clone();
                }
                if ev.branch.is_some() {
                    entry.1 = ev.branch.clone();
                }
            }
        }
    }

    let cutoff_unix = now_unix - (window_days as f64) * 86_400.0;
    for ev in local_events {
        if ev.event != "finished" || ev.at < cutoff_unix {
            continue;
        }
        if ev.failed_tests.is_empty() && ev.hung_tests.is_empty() {
            continue;
        }
        let meta = ev.owner.as_deref().and_then(|o| owner_meta.get(o));
        let Some(repo) = ev
            .project
            .clone()
            .or_else(|| meta.and_then(|(p, _)| p.clone()))
        else {
            continue;
        };
        let branch = ev
            .branch
            .clone()
            .or_else(|| meta.and_then(|(_, b)| b.clone()));
        let observed_at = order_up_core::format_epoch_seconds(ev.at).unwrap_or_default();
        for name in ev.hung_tests {
            observations.push(order_up_core::test_health::TestOutcomeObservation {
                repository: repo.clone(),
                test_name: name,
                source: "lab_gate_hung".to_owned(),
                outcome: order_up_core::test_health::TestOutcome::Hung,
                head: None,
                branch: branch.clone(),
                run_id: ev.order_up_run.clone(),
                detail_url: None,
                observed_at: observed_at.clone(),
            });
        }
        if ev.exit != Some(0) {
            for name in ev.failed_tests {
                observations.push(order_up_core::test_health::TestOutcomeObservation {
                    repository: repo.clone(),
                    test_name: name,
                    source: "lab_gate_fail".to_owned(),
                    outcome: order_up_core::test_health::TestOutcome::Fail,
                    head: None,
                    branch: branch.clone(),
                    run_id: ev.order_up_run.clone(),
                    detail_url: None,
                    observed_at: observed_at.clone(),
                });
            }
        }
    }

    let report = order_up_core::test_health::summarize_test_health(
        &observations,
        &open_proposals,
        query.repo.as_deref(),
        query.test.as_deref(),
        status_filter,
        window_days,
        limit,
    );
    json_ok(report)
}

#[derive(Debug, Deserialize)]
pub struct LandQueueQuery {
    pub repo: Option<String>,
    pub pr: Option<u64>,
    pub branch: Option<String>,
    pub active_only: Option<bool>,
    pub limit: Option<i64>,
}

#[derive(Debug, Deserialize)]
pub struct VerificationReceiptsQuery {
    pub repo: Option<String>,
    pub tree: Option<String>,
    pub pr: Option<u64>,
    pub limit: Option<i64>,
}

/// `GET /api/v1/verification-receipts` — read-only inspection of trusted verification receipts
/// and active `order-up-pr verify` background runs (`LAB-165`).
pub async fn verification_receipts(
    _actor: Actor,
    State(state): State<AppState>,
    Query(query): Query<VerificationReceiptsQuery>,
) -> Response {
    let repo = query
        .repo
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let tree = query
        .tree
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let limit = query.limit.unwrap_or(50).clamp(1, 200);
    let receipts = match state
        .db
        .list_verification_receipts(repo, tree, query.pr, limit)
        .await
    {
        Ok(r) => r,
        Err(err) => return api_error(&state, err),
    };
    let in_flight = match state.controller.as_ref() {
        Some(ctrl) => ctrl.active_pr_verify_jobs(repo).await,
        None => Vec::new(),
    };
    json_ok(serde_json::json!({
        "count": receipts.len(),
        "receipts": receipts,
        "in_flight": in_flight,
    }))
}

/// `GET /api/v1/land-queue` — read-only inspection of the per-repository Land Queue
/// (used by `order-up-pr queue show|list`, `pre-push` queued-branch guard, and UI views).
pub async fn land_queue(
    _actor: Actor,
    State(state): State<AppState>,
    Query(query): Query<LandQueueQuery>,
) -> Response {
    let repo = query
        .repo
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let branch = query
        .branch
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let active_only = query.active_only.unwrap_or(false);
    let limit = query.limit.unwrap_or(50).clamp(1, 200);
    match state
        .db
        .list_land_queue(repo, query.pr, branch, active_only, limit)
        .await
    {
        Ok(entries) => {
            use order_up_core::land_queue::LandQueueState;
            let speculative_lanes = match state
                .db
                .list_speculative_lanes(repo, None, active_only, 20)
                .await
            {
                Ok(lanes) => lanes,
                Err(err) => return api_error(&state, err),
            };
            let active_speculative_lanes = speculative_lanes
                .iter()
                .filter(|l| l.state.is_active())
                .count();
            let mut queued = 0usize;
            let mut rebasing = 0usize;
            let mut verifying = 0usize;
            let mut waiting_checks = 0usize;
            let mut merging = 0usize;
            let mut blocked = 0usize;
            let mut merged = 0usize;
            let mut dequeued = 0usize;
            let mut cancelled = 0usize;
            for e in &entries {
                match e.state {
                    LandQueueState::Queued => queued += 1,
                    LandQueueState::Rebasing => rebasing += 1,
                    LandQueueState::Verifying => verifying += 1,
                    LandQueueState::WaitingChecks => waiting_checks += 1,
                    LandQueueState::Merging => merging += 1,
                    LandQueueState::Blocked => blocked += 1,
                    LandQueueState::Merged => merged += 1,
                    LandQueueState::Dequeued => dequeued += 1,
                    LandQueueState::Cancelled => cancelled += 1,
                }
            }
            let active_count = queued + rebasing + verifying + waiting_checks + merging + blocked;
            json_ok(serde_json::json!({
                "active_count": active_count,
                "active_speculative_lanes": active_speculative_lanes,
                "counts": {
                    "queued": queued,
                    "rebasing": rebasing,
                    "verifying": verifying,
                    "waiting_checks": waiting_checks,
                    "merging": merging,
                    "blocked": blocked,
                    "merged": merged,
                    "dequeued": dequeued,
                    "cancelled": cancelled,
                },
                "entries": entries,
                "speculative_lanes": speculative_lanes,
            }))
        }
        Err(err) => api_error(&state, err),
    }
}

#[derive(Debug, Deserialize)]
pub struct LessonsQuery {
    pub target: Option<String>,
    pub unconsolidated: Option<bool>,
    pub limit: Option<i64>,
}

#[derive(Debug, Serialize)]
pub struct LessonsResponse {
    pub summary: order_up_db::WorkLessonSummary,
    pub lessons: Vec<order_up_db::WorkLesson>,
}

/// `GET /api/lessons` (and `/api/v1/lessons`) — read-only inspection of Orderup
/// work lessons, repeat-violation rates, top repeated rules, and deterministic-check
/// candidates.
pub async fn lessons(
    _actor: Actor,
    State(state): State<AppState>,
    Query(query): Query<LessonsQuery>,
) -> Response {
    let target = query
        .target
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());
    if target.is_some_and(|t| t.len() > 128) {
        return api_error(
            &state,
            OrderUpError::InvalidInput("target query exceeds 128 bytes".to_owned()),
        );
    }
    let unconsolidated = query.unconsolidated.unwrap_or(false);
    let limit = query.limit.unwrap_or(100).clamp(1, 500);

    match state.db.lessons_report(target, unconsolidated, limit).await {
        Ok((summary, lessons)) => json_ok(LessonsResponse { summary, lessons }),
        Err(err) => api_error(&state, err),
    }
}

#[derive(Debug, Deserialize)]
pub struct ReviewChecksQuery {
    pub target: Option<String>,
    pub quiet_days: Option<i64>,
    pub quiet_only: Option<bool>,
    pub limit: Option<i64>,
}

#[derive(Debug, Serialize)]
struct ReviewChecksResponse {
    quiet_days: i64,
    total_checks: usize,
    quiet_count: usize,
    checks: Vec<order_up_db::QuietReviewCheck>,
}

/// `GET /api/review-checks` (and `/api/v1/review-checks`) — read-only inspection of
/// configured base-branch `[[review_checks]]` trigger/failure counts and quiet-pruning
/// status (flagging never-fired checks, unparseable timestamps, and rules quiet for
/// >= `quiet_days`, default 60).
pub async fn review_checks(
    _actor: Actor,
    State(state): State<AppState>,
    Query(query): Query<ReviewChecksQuery>,
) -> Response {
    let target = query
        .target
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());
    if target.is_some_and(|t| t.len() > 128) {
        return api_error(
            &state,
            OrderUpError::InvalidInput("target query exceeds 128 bytes".to_owned()),
        );
    }
    let quiet_days = query
        .quiet_days
        .unwrap_or(order_up_db::DEFAULT_QUIET_REVIEW_CHECK_DAYS)
        .clamp(1, 3650);
    let quiet_only = query.quiet_only.unwrap_or(false);
    let limit = query.limit.unwrap_or(100).clamp(1, 500);
    match state.db.list_review_check_hits(target, limit).await {
        Ok(hits) => {
            let now = time::OffsetDateTime::now_utc();
            let mut checks = order_up_db::evaluate_quiet_checks(&hits, now, quiet_days);
            let total_checks = checks.len();
            let quiet_count = checks.iter().filter(|c| c.quiet).count();
            if quiet_only {
                checks.retain(|c| c.quiet);
            }
            json_ok(ReviewChecksResponse {
                quiet_days,
                total_checks,
                quiet_count,
                checks,
            })
        }
        Err(err) => api_error(&state, err),
    }
}

#[derive(Debug, Deserialize)]
pub struct CoderFrictionQuery {
    pub target: Option<String>,
    pub unconsolidated: Option<bool>,
    pub limit: Option<i64>,
}

#[derive(Debug, Serialize)]
struct CoderFrictionResponse {
    clusters: Vec<order_up_db::FrictionClusterSummary>,
    complaints: Vec<order_up_db::CoderFrictionRow>,
}

/// `GET /api/friction` (and `/api/v1/friction`) — read-only inspection of bounded
/// `order-up-friction` complaints and corroborated clusters across runs.
pub async fn coder_friction(
    _actor: Actor,
    State(state): State<AppState>,
    Query(query): Query<CoderFrictionQuery>,
) -> Response {
    let target = query
        .target
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());
    if target.is_some_and(|t| t.len() > 128) {
        return api_error(
            &state,
            OrderUpError::InvalidInput("target query exceeds 128 bytes".to_owned()),
        );
    }
    let unconsolidated = query.unconsolidated.unwrap_or(false);
    let limit = query.limit.unwrap_or(100).clamp(1, 500);
    match state
        .db
        .coder_friction_report(target, unconsolidated, limit)
        .await
    {
        Ok((clusters, complaints)) => json_ok(CoderFrictionResponse {
            clusters,
            complaints,
        }),
        Err(err) => api_error(&state, err),
    }
}

#[derive(Debug, Deserialize)]
pub struct ConsolidationBriefQuery {
    pub area: Option<String>,
    pub target: Option<String>,
    pub limit: Option<i64>,
}

/// `GET /api/lessons/consolidation-brief` (and `/api/v1/lessons/consolidation-brief`) —
/// read-only preview of the bounded Orderup skill-consolidation brief for
/// unconsolidated work lessons.
pub async fn consolidation_brief(
    _actor: Actor,
    State(state): State<AppState>,
    Query(query): Query<ConsolidationBriefQuery>,
) -> Response {
    let target = query
        .target
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());
    if target.is_some_and(|t| t.len() > 128) {
        return api_error(
            &state,
            OrderUpError::InvalidInput("target query exceeds 128 bytes".to_owned()),
        );
    }
    let limit = query.limit.unwrap_or(100).clamp(1, 500);

    match state
        .db
        .area_consolidation_brief_at(
            target,
            query.area.as_deref().map(str::trim),
            limit,
            state.now(),
        )
        .await
    {
        Ok(brief) => json_ok(brief),
        Err(err) => api_error(&state, err),
    }
}

#[derive(Clone, Serialize)]
#[serde(rename_all = "snake_case")]
enum EvalLaunchBlocker {
    ReadOnly,
    WriteAccessRequired,
    ControllerDisabled,
    NoValidSuites,
    NoConfiguredTarget,
    #[serde(untagged)]
    Controller(order_up_controller::controller::EvalBlocker),
}

#[derive(Serialize)]
struct EvalPreflight {
    actor: &'static str,
    reviewer_suite: String,
    reviewer_cases: usize,
    review_eval_blocker: Option<EvalLaunchBlocker>,
    benchmark_suites: usize,
    benchmark_verifier: Option<&'static str>,
    benchmark_blocker: Option<EvalLaunchBlocker>,
}

/// `GET /api/v1/evals/preflight` checks admission with the caller's current headers.
/// It never reserves a slot, launches a provider, or creates an eval row.
pub async fn evals_preflight(
    actor: Actor,
    State(state): State<AppState>,
    headers: axum::http::HeaderMap,
) -> Response {
    use order_up_controller::config::RemoteVerifier;
    use order_up_core::config::RuntimeMode;
    use EvalLaunchBlocker as Blocker;

    let Actor::Owner { ref host } = actor;
    let controller = state.controller.as_deref();
    let common = if state.is_read_only() {
        Some(Blocker::ReadOnly)
    } else if crate::router::verify_local_api_write(
        host,
        &headers,
        state.api_write_token.as_deref(),
    )
    .is_err()
    {
        Some(Blocker::WriteAccessRequired)
    } else if let Some(controller) = controller {
        match controller.eval_blocker().await {
            Ok(blocker) => blocker.map(Blocker::Controller),
            Err(err) => return api_error(&state, err),
        }
    } else {
        Some(Blocker::ControllerDisabled)
    };
    let reviewer = order_up_controller::reviewer_eval::catalog();
    let policy = controller.map(|c| c.config().load_agent_policy());
    let suites = order_up_controller::benchmark::discover_catalog(
        &state.benchmark_search_dirs(),
        policy.as_ref(),
    );
    let verifier = controller.map(|c| match (c.config().runtime, c.config().remote_verifier) {
        (RuntimeMode::Local, _) => "local",
        (_, RemoteVerifier::ForgeCi) => "forge-ci",
        (_, RemoteVerifier::Sandbox) => "sandbox",
    });
    let benchmark_blocker = match (&common, controller) {
        (None, Some(_)) if suites.is_empty() => Some(Blocker::NoValidSuites),
        (None, Some(c)) if !c.config().has_benchmark_target() => Some(Blocker::NoConfiguredTarget),
        (None, Some(c)) => c
            .benchmark_verifier_blocker()
            .await
            .map(Blocker::Controller),
        _ => common.clone(),
    };
    json_ok(EvalPreflight {
        actor: actor.label(),
        reviewer_suite: reviewer.suite_slug,
        reviewer_cases: reviewer.cases.len(),
        review_eval_blocker: common,
        benchmark_suites: suites.len(),
        benchmark_verifier: verifier,
        benchmark_blocker,
    })
}

/// `GET /api/v1/evals/catalog` — self-explaining catalog of all embedded
/// `review-eval` synthetic diff cases and discovered pinned-SHA `benchmark` suites.
pub async fn evals_catalog(_actor: Actor, State(state): State<AppState>) -> Response {
    let reviewer_eval = order_up_controller::reviewer_eval::catalog();
    let search_dirs = state.benchmark_search_dirs();
    let benchmark_suites = order_up_controller::benchmark::discover_catalog(&search_dirs, None);
    json_ok(EvalCatalogResponse {
        reviewer_eval,
        benchmark_suites,
    })
}

#[derive(Debug, Deserialize)]
pub struct EvalRunsQuery {
    pub kind: Option<String>,
    pub limit: Option<i64>,
}

#[derive(Debug, Serialize)]
pub struct EvalRunsResponse {
    pub summary: EvalRunSummary,
    pub runs: Vec<EvalRunRecord>,
}

/// `GET /api/v1/evals/runs` — paginated persisted eval & benchmark run history.
pub async fn evals_runs(
    _actor: Actor,
    State(state): State<AppState>,
    Query(query): Query<EvalRunsQuery>,
) -> Response {
    let kind = match query
        .kind
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        Some(raw) => match EvalKind::parse(raw) {
            Some(parsed) => Some(parsed),
            None => {
                return api_error(
                    &state,
                    OrderUpError::InvalidInput(format!(
                        "invalid eval kind `{raw}` (expected `review_eval` or `benchmark`)"
                    )),
                );
            }
        },
        None => None,
    };
    let limit = query.limit.unwrap_or(50).clamp(1, 200);
    match state.db.list_eval_runs(kind, limit).await {
        Ok((summary, runs)) => json_ok(EvalRunsResponse { summary, runs }),
        Err(err) => api_error(&state, err),
    }
}

/// `GET /api/v1/evals/runs/{id}` — single persisted eval/benchmark run plus all trial rows.
pub async fn eval_run_detail(
    _actor: Actor,
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Response {
    let trimmed = id.trim();
    if trimmed.is_empty() || trimmed.len() > 128 {
        return api_error(
            &state,
            OrderUpError::InvalidInput("invalid eval run id".to_owned()),
        );
    }
    match state.db.eval_run_detail(trimmed).await {
        Ok(Some(detail)) => json_ok(detail),
        Ok(None) => api_error(
            &state,
            OrderUpError::NotFound(format!("eval run `{trimmed}` not found")),
        ),
        Err(err) => api_error(&state, err),
    }
}

/// `POST /api/v1/evals/run` — write-guarded on-demand launcher for `review_eval`
/// or `benchmark` runs (returns `202 Accepted` with the created `running` row).
pub async fn launch_eval_run(
    _actor: Actor,
    State(state): State<AppState>,
    Json(req): Json<order_up_controller::LaunchEvalRequest>,
) -> Response {
    let Some(ref controller) = state.controller else {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            [
                (header::CACHE_CONTROL, "no-store"),
                (header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
            ],
            Json(serde_json::json!({
                "error": "Controller is not enabled on this order-up-server instance"
            })),
        )
            .into_response();
    };
    state.metrics.inc_writes();
    let search_dirs = state.benchmark_search_dirs();
    match controller.launch_eval_run(req, &search_dirs).await {
        Ok(record) => (
            StatusCode::ACCEPTED,
            [
                (header::CACHE_CONTROL, "no-store"),
                (header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
            ],
            Json(record),
        )
            .into_response(),
        Err(err) => api_error(&state, err),
    }
}

#[derive(Debug, Deserialize)]
pub struct ModelsPerformanceQuery {
    pub days: Option<i64>,
    pub hours: Option<u32>,
}

/// Finds or creates the scorecard row for a `(provider, model)` seen outside SQLite runs.
///
/// Prefers an exact match; otherwise links a bare provider (`claude`) to its isolated
/// kitchen counterpart (`kitchen-claude`) when present. Blank models are skipped.
fn model_row<'a>(
    models: &'a mut std::collections::BTreeMap<(String, String), ModelPerformanceRow>,
    provider: Option<&str>,
    model: &str,
) -> Option<&'a mut ModelPerformanceRow> {
    let model_name = model.trim().to_owned();
    if model_name.is_empty() {
        return None;
    }
    let provider_raw = provider
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("unknown");
    let exact = (provider_raw.to_owned(), model_name.clone());
    let isolated = (format!("kitchen-{provider_raw}"), model_name);
    let key = if !models.contains_key(&exact) && models.contains_key(&isolated) {
        isolated
    } else {
        exact
    };
    Some(
        models
            .entry(key.clone())
            .or_insert_with(|| ModelPerformanceRow {
                provider: key.0,
                model: key.1,
                ..Default::default()
            }),
    )
}

/// Shared computation for `GET /api/v1/models/performance` and SSR `/evals` & `/providers` views.
pub(crate) async fn compute_model_performance_report(
    state: &AppState,
    window_days: i64,
    gate_hours: u32,
) -> Result<ModelPerformanceReport, OrderUpError> {
    let window_days = window_days.clamp(1, 365);
    let gate_hours = gate_hours.clamp(1, 168);
    let now = state.now();

    let live_window = order_up_board::health::normalize_window_hours(Some(gate_hours));
    let (db_res, health_report, live_res) = tokio::join!(
        state.db.model_performance_from_db(window_days, now),
        state.order_up_health(Some(gate_hours)),
        order_up_db::health::live_models(
            state.db.readers(),
            now.unix_timestamp_nanos() as i64,
            live_window
        ),
    );
    let mut perf = db_res?;

    for gm in health_report.models {
        let Some(entry) = model_row(&mut perf.models, gm.provider.as_deref(), &gm.model) else {
            continue;
        };
        entry.gate_agents += gm.agents as i64;
        entry.gates += gm.gates as i64;
        entry.hung_gates += gm.hung as i64;
        entry.gate_run_minutes += gm.total_run_minutes;
        entry.gate_wait_minutes += gm.total_wait_minutes;
        if let Some(pct) = gm.pass_rate_pct {
            entry.gate_pass_rate_pct = Some((pct * 10.0).round() / 10.0);
        }
        entry.avg_fails_per_agent = Some((gm.avg_fails_per_agent * 100.0).round() / 100.0);
    }

    // Live attempt outcomes from persisted intervals; infra loss never counts.
    match live_res {
        Ok(live) => {
            for q in live {
                let Some(entry) = model_row(&mut perf.models, q.provider.as_deref(), &q.model)
                else {
                    continue;
                };
                entry.live_attempts += q.attempts as i64;
                entry.live_passed += q.passed as i64;
                entry.live_failed += q.failed as i64;
                entry.live_infra_excluded += q.infra_excluded as i64;
                let decided = entry.live_passed + entry.live_failed;
                entry.live_pass_rate_pct = (decided > 0)
                    .then(|| (entry.live_passed as f64 / decided as f64 * 1000.0).round() / 10.0);
            }
        }
        Err(error) => tracing::warn!(%error, "live model quality unavailable"),
    }

    let mut rows: Vec<ModelPerformanceRow> = perf.models.into_values().collect();
    rows.sort_by(|a, b| {
        let score_a = a.coding_runs
            + a.review_rounds
            + a.advisor_rounds
            + a.gates
            + a.live_attempts
            + i64::from(a.latest_review_eval.is_some()) * 5
            + i64::from(a.latest_benchmark.is_some()) * 5;
        let score_b = b.coding_runs
            + b.review_rounds
            + b.advisor_rounds
            + b.gates
            + b.live_attempts
            + i64::from(b.latest_review_eval.is_some()) * 5
            + i64::from(b.latest_benchmark.is_some()) * 5;
        score_b
            .cmp(&score_a)
            .then_with(|| a.provider.cmp(&b.provider))
            .then_with(|| a.model.cmp(&b.model))
    });

    Ok(ModelPerformanceReport {
        window_days,
        gate_window_hours: live_window,
        observed_at: format_utc_seconds(now),
        eval_summary: perf.eval_summary,
        advisor_summary: perf.advisor_summary,
        models: rows,
    })
}

/// Query parameters for `GET /api/v1/autonomy`.
#[derive(Debug, Deserialize, Default)]
pub struct AutonomyQuery {
    pub window_days: Option<i64>,
    pub days: Option<i64>,
    pub target: Option<String>,
    /// Optional comma-separated repository allowlist (`owner/repo,owner/repo2`).
    /// When present, filtering is fail-closed across autonomy totals, breakdowns, and quality scores.
    pub repos: Option<String>,
}

/// Builds the `target_id -> repository` map from the live `ProjectRegistry`.
pub(crate) fn target_repository_map(
    state: &AppState,
) -> std::collections::BTreeMap<String, String> {
    state
        .load_registry()
        .targets
        .iter()
        .map(|(id, profile)| (id.clone(), profile.repository.clone()))
        .collect()
}

/// Computes the Verified Autonomy report for `order-up-server` handlers and SSR pages.
pub(crate) async fn compute_verified_autonomy_report(
    state: &AppState,
    window_days: i64,
    target_filter: Option<&str>,
) -> order_up_core::Result<order_up_core::autonomy::VerifiedAutonomyReport> {
    compute_verified_autonomy_report_filtered(state, window_days, target_filter, None).await
}

async fn compute_verified_autonomy_report_filtered(
    state: &AppState,
    window_days: i64,
    target_filter: Option<&str>,
    allowed_repos: Option<&std::collections::BTreeSet<String>>,
) -> order_up_core::Result<order_up_core::autonomy::VerifiedAutonomyReport> {
    let registry = state.load_registry();
    let allowed_repo_identities =
        order_up_core::scorers::resolve_scoped_repository_identities(&registry, allowed_repos);
    let effective_allowed_repos: Option<std::collections::BTreeSet<String>> =
        allowed_repo_identities
            .as_ref()
            .map(|ids| ids.iter().map(|(repo, _)| repo.clone()).collect());
    // When scoped to forge-qualified repository identities, map only targets whose
    // configured `(repository, trusted_forge_authority)` belongs to the granted set.
    let target_repos: std::collections::BTreeMap<String, String> =
        if let Some(ref granted) = allowed_repo_identities {
            registry
                .targets
                .iter()
                .filter_map(|(id, profile)| {
                    let repo = profile.repository.trim();
                    if repo.is_empty() {
                        return None;
                    }
                    let auth = profile
                        .trusted_forge_authority()
                        .unwrap_or_default()
                        .trim()
                        .to_ascii_lowercase();
                    if granted.contains(&(repo.to_ascii_lowercase(), auth)) {
                        Some((id.clone(), repo.to_owned()))
                    } else {
                        None
                    }
                })
                .collect()
        } else {
            target_repository_map(state)
        };
    state
        .db
        .verified_autonomy_scoped(
            &target_repos,
            window_days,
            target_filter,
            effective_allowed_repos.as_ref(),
            allowed_repo_identities.as_ref(),
            state.now(),
        )
        .await
}

/// `GET /api/v1/autonomy` — Fleet-adapted Verified Autonomy eval scorecard
/// broken down by repository, Line Cook model family, and Line Cook × Sous Chef pairing.
pub async fn autonomy(
    _actor: Actor,
    State(state): State<AppState>,
    Query(query): Query<AutonomyQuery>,
) -> Response {
    let window_days = query.window_days.or(query.days).unwrap_or(30).clamp(1, 365);
    let allowed_repos: Option<std::collections::BTreeSet<String>> = query.repos.map(|raw| {
        raw.split(',')
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToOwned::to_owned)
            .collect()
    });
    match compute_verified_autonomy_report_filtered(
        &state,
        window_days,
        query.target.as_deref(),
        allowed_repos.as_ref(),
    )
    .await
    {
        Ok(report) => json_ok(report),
        Err(err) => api_error(&state, err),
    }
}

#[derive(Debug, Default, Deserialize)]
pub struct QualityScoresQuery {
    pub days: Option<u32>,
    pub target: Option<String>,
    pub run_id: Option<String>,
    pub scorer_id: Option<String>,
    pub status: Option<String>,
    pub repos: Option<String>,
    pub limit: Option<i64>,
}

#[derive(Debug, Serialize)]
pub struct QualityScoresResponse {
    pub schema_version: u32,
    pub observed_at: String,
    pub window_days: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub summary: Option<order_up_core::scorers::QualityScoreSummary>,
    pub scores: Vec<LinkedQualityScore>,
}

#[derive(Debug, Serialize)]
pub struct LinkedQualityScore {
    #[serde(flatten)]
    score: order_up_core::scorers::QualityScoreRecord,
    #[serde(skip_serializing_if = "Option::is_none")]
    trace_url: Option<String>,
}

impl From<order_up_core::scorers::QualityScoreRecord> for LinkedQualityScore {
    fn from(score: order_up_core::scorers::QualityScoreRecord) -> Self {
        use crate::pages::encode_segment;
        let trace_url =
            (score.status == order_up_core::scorers::QualityScoreStatus::Scored).then(|| {
                let repo = if score.forge_authority.is_empty() {
                    score.repository.clone()
                } else {
                    format!("{}/{}", score.forge_authority, score.repository)
                };
                format!(
                    "/api/v1/runs/{}/trace?target={}&repos={}&score_id={}",
                    encode_segment(&score.run_id),
                    encode_segment(&score.target_id),
                    encode_segment(&repo),
                    encode_segment(&score.id)
                )
            });
        Self { score, trace_url }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TraceQuery {
    target: String,
    repos: String,
    score_id: String,
}

/// Owner-only drill-down. A link identifies a grade but grants no access.
pub async fn execution_trace(
    _actor: Actor,
    State(state): State<AppState>,
    Path(id): Path<String>,
    Query(query): Query<TraceQuery>,
) -> Response {
    let missing = || api_error(&state, OrderUpError::NotFound("execution trace".to_owned()));
    let registry = state.load_registry();
    let Some(profile) = registry.targets.get(&query.target) else {
        return missing();
    };
    // Non-web targets have no forge authority. Only an unambiguous bare
    // slug can resolve to that identity, and the DB requires durable provenance.
    let forge = profile.trusted_forge_authority().unwrap_or_default();
    let identity = (
        profile.repository.trim().to_ascii_lowercase(),
        forge.to_ascii_lowercase(),
    );
    let repos = query
        .repos
        .split(',')
        .map(str::trim)
        .map(str::to_owned)
        .collect();
    if !order_up_core::scorers::resolve_scoped_repository_identities(&registry, Some(&repos))
        .is_some_and(|allowed| allowed.contains(&identity))
    {
        return missing();
    }
    let scope = order_up_db::trace::TraceScope {
        target_id: &query.target,
        // Keep the launch spelling for the receiver's exact assignment check.
        repository: &profile.repository,
        forge_authority: &identity.1,
        run_id: &id,
        score_id: &query.score_id,
    };
    match state.db.execution_trace(&scope).await {
        Ok(Some(trace)) => json_ok(trace),
        Ok(None) => missing(),
        Err(_) => api_error(
            &state,
            OrderUpError::Database("trace unavailable".to_owned()),
        ),
    }
}

/// `GET /api/v1/quality-scores` — read-only inspection of sampled post-run quality
/// scorer grades and trends (`LAB-114`), with fail-closed `repos` filtering.
pub async fn quality_scores(
    _actor: Actor,
    State(state): State<AppState>,
    Query(query): Query<QualityScoresQuery>,
) -> Response {
    let now = state.now();
    let window_days = query
        .days
        .unwrap_or(order_up_core::scorers::DEFAULT_QUALITY_SCORE_WINDOW_DAYS)
        .clamp(1, 365);
    let since_iso =
        order_up_core::format_utc_seconds(now - time::Duration::days(i64::from(window_days)));
    let status = match query
        .status
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        Some(raw) => match order_up_core::scorers::QualityScoreStatus::parse(raw) {
            Some(parsed) => Some(parsed),
            None => {
                return api_error(
                    &state,
                    OrderUpError::InvalidInput(format!("Unknown quality score status `{raw}`")),
                );
            }
        },
        None => None,
    };
    let allowed_repos: Option<std::collections::BTreeSet<String>> = query.repos.map(|raw| {
        raw.split(',')
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToOwned::to_owned)
            .collect()
    });
    let registry = state.load_registry();
    let allowed_repo_identities = order_up_core::scorers::resolve_scoped_repository_identities(
        &registry,
        allowed_repos.as_ref(),
    );
    let target = query
        .target
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToOwned::to_owned);
    let filter = order_up_db::ListQualityScoresFilter {
        since_iso: Some(since_iso.clone()),
        target_id: target.clone(),
        run_id: query
            .run_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToOwned::to_owned),
        scorer_id: query
            .scorer_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToOwned::to_owned),
        status,
        allowed_repos: None,
        allowed_repo_identities,
        limit: query.limit.unwrap_or(100).clamp(1, 500),
    };
    let (scores, summary) = match state.db.list_quality_scores_with_summary(&filter).await {
        Ok(pair) => pair,
        Err(e) => return api_error(&state, e),
    };
    json_ok(QualityScoresResponse {
        schema_version: order_up_core::scorers::QUALITY_SCORE_SCHEMA_VERSION,
        observed_at: order_up_core::format_utc_seconds(now),
        window_days,
        summary,
        scores: scores.into_iter().map(LinkedQualityScore::from).collect(),
    })
}

/// `GET /api/v1/models/performance` — unified per-model & per-topology scorecard
/// combining live coding/review/advisor/recon SQLite telemetry, builder gate stats,
/// and latest persisted eval/benchmark scores.
pub async fn models_performance(
    _actor: Actor,
    State(state): State<AppState>,
    Query(query): Query<ModelsPerformanceQuery>,
) -> Response {
    let window_days = query.days.unwrap_or(14).clamp(1, 365);
    let gate_hours = query.hours.unwrap_or(48).clamp(1, 168);
    match compute_model_performance_report(&state, window_days, gate_hours).await {
        Ok(report) => json_ok(report),
        Err(err) => api_error(&state, err),
    }
}

/// `GET /api/v1/schedule` — fast SQLite-only weekday triage, builder watcher,
/// and `skill-consolidate` snapshot (zero Lific or Paseo calls).
pub async fn schedule_snapshot(_actor: Actor, State(state): State<AppState>) -> Response {
    match state.db.schedule_snapshot_fast(state.now()).await {
        Ok(mut snap) => {
            snap.read_only = state.is_read_only() || state.controller.is_none();
            if let Some(ref controller) = state.controller {
                let health = controller.health().await;
                snap.controller_live = health.controller_live;
                snap.worker_ready = Some(health.worker_ready);
                snap.health_message = health.message;
            }
            let dreams_scheduler_active = state.controller.as_ref().map_or_else(
                order_up_controller::Controller::direct_queue_allowed,
                |controller| controller.dreams_scheduler_active(),
            );
            if dreams_scheduler_active {
                if let Some(registry) = state.loaded_registry() {
                    snap.skill_consolidate.scheduled_targets = registry
                        .targets
                        .iter()
                        .filter(|(_, profile)| profile.dreams.enabled)
                        .map(|(target_id, _)| target_id.clone())
                        .collect();
                }
            } else {
                snap.skill_consolidate.scheduled_targets.clear();
            }
            json_ok(snap)
        }
        Err(err) => api_error(&state, err),
    }
}

#[derive(Debug, Deserialize)]
pub struct ListRunsQuery {
    pub limit: Option<i64>,
    pub stage: Option<String>,
}

/// `GET /api/v1/runs` — fast bounded SQLite-only list of active + recent runs
/// with coder/reviewer/advisor/recon attribution and lesson counts.
pub async fn list_runs(
    _actor: Actor,
    State(state): State<AppState>,
    Query(query): Query<ListRunsQuery>,
) -> Response {
    let limit = query.limit.unwrap_or(50).clamp(1, 200);
    let stage = query
        .stage
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());
    if stage.is_some_and(|s| s.len() > 64) {
        return api_error(
            &state,
            OrderUpError::InvalidInput("stage filter exceeds 64 bytes".to_owned()),
        );
    }
    match state
        .db
        .recent_runs_with_limits(limit, stage, state.now(), state.limits)
        .await
    {
        Ok(resp) => json_ok(resp),
        Err(err) => api_error(&state, err),
    }
}

#[derive(Debug, Deserialize)]
pub struct ProvidersQuery {
    pub refresh: Option<bool>,
}

/// `GET /api/v1/providers` — fast cached provider, model-catalog, and active routing
/// assignments (Coding, Review, Advisor, Recon) without blocking on Lific.
pub async fn providers(
    _actor: Actor,
    State(state): State<AppState>,
    Query(query): Query<ProvidersQuery>,
) -> Response {
    let refresh = query.refresh.unwrap_or(false);
    if let Some(ref controller) = state.controller {
        let mut payload = controller.providers_snapshot(refresh).await;
        if let Some(obj) = payload.as_object_mut() {
            obj.insert(
                "read_only".to_owned(),
                serde_json::json!(state.is_read_only()),
            );
        }
        return json_ok(payload);
    }
    // Read-only fallback without controller: serve stored `agents` preferences and
    // persisted connection rows from SQLite without invoking inference.
    let stored = match state.db.setting_json("agents").await {
        Ok(v) => v,
        Err(err) => return api_error(&state, err),
    };
    let observed_at = format_utc_seconds(state.now());
    let connections = readonly_stored_connections(&state, &observed_at).await;
    json_ok(serde_json::json!({
        "observed_at": observed_at,
        "read_only": true,
        "host_mode": order_up_core::provider_onboarding::ProviderHostMode::LocalBuilder,
        "usage_stale": false,
        "health": {
            "worker_ready": false,
            "controller_live": false,
            "message": "Read-only server mode (controller not attached).",
        },
        "agents": stored.unwrap_or_else(|| serde_json::json!({})),
        "connections": connections,
        "usage_reports": [],
    }))
}

async fn readonly_stored_connections(
    state: &AppState,
    observed_at: &str,
) -> Vec<order_up_core::provider_onboarding::ProviderConnectionSnapshot> {
    let stored = state
        .db
        .list_provider_connections()
        .await
        .unwrap_or_default();
    let host_mode = order_up_core::provider_onboarding::ProviderHostMode::LocalBuilder;
    stored
        .into_iter()
        .map(|row| {
            let next_action = order_up_core::provider_onboarding::derive_next_action(
                host_mode,
                row.owner,
                &row.install,
                &row.auth,
                &row.verification,
                &row.usage,
                &row.enrollment,
            );
            let supported_uses = match row.owner {
                order_up_core::provider_onboarding::CredentialOwner::IsolatedCook => {
                    vec![order_up_core::provider_onboarding::ConnectionUse::AutonomousCoding]
                }
                order_up_core::provider_onboarding::CredentialOwner::Operator => vec![
                    order_up_core::provider_onboarding::ConnectionUse::InteractiveSessions,
                    order_up_core::provider_onboarding::ConnectionUse::UsageReporting,
                ],
                order_up_core::provider_onboarding::CredentialOwner::HostedRunner => vec![
                    order_up_core::provider_onboarding::ConnectionUse::AutonomousCoding,
                    order_up_core::provider_onboarding::ConnectionUse::InteractiveSessions,
                    order_up_core::provider_onboarding::ConnectionUse::UsageReporting,
                ],
            };
            let display_name = row.provider_id.base_slug().as_str().to_owned();
            order_up_core::provider_onboarding::ProviderConnectionSnapshot {
                provider_id: row.provider_id,
                display_name,
                adapter: None,
                family: None,
                owner: row.owner,
                host_mode,
                supported_uses,
                install: row.install,
                auth: row.auth,
                verification: row.verification,
                usage: row.usage,
                enrollment: row.enrollment,
                last_observed_at: observed_at.to_owned(),
                next_action,
            }
        })
        .collect()
}

fn controller_unavailable_response() -> Response {
    (
        StatusCode::SERVICE_UNAVAILABLE,
        [
            (header::CACHE_CONTROL, "no-store"),
            (header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
        ],
        Json(serde_json::json!({
            "error": "Controller is not attached on this server."
        })),
    )
        .into_response()
}

/// `GET /api/v1/providers/connections` — typed five-dimension provider connection
/// status and normalized Paseo usage reports. Never invokes model inference.
pub async fn provider_connections(
    _actor: Actor,
    State(state): State<AppState>,
    Query(query): Query<ProvidersQuery>,
) -> Response {
    let refresh = query.refresh.unwrap_or(false);
    if let Some(ref controller) = state.controller {
        return json_ok(controller.provider_connections_snapshot(refresh).await);
    }
    let observed_at = format_utc_seconds(state.now());
    let connections = readonly_stored_connections(&state, &observed_at).await;
    json_ok(order_up_controller::ProviderConnectionsSnapshot {
        observed_at,
        host_mode: order_up_core::provider_onboarding::ProviderHostMode::LocalBuilder,
        usage_stale: false,
        connections,
        usage_reports: Vec::new(),
    })
}

/// `POST /api/v1/providers/{id}/verify` — explicit, targeted coding verification probe.
pub async fn verify_provider(
    _actor: Actor,
    State(state): State<AppState>,
    Path(provider_id): Path<String>,
    body: Option<Json<order_up_controller::VerifyProviderRequest>>,
) -> Response {
    let Some(ref controller) = state.controller else {
        return controller_unavailable_response();
    };
    let model = body.and_then(|Json(req)| req.model);
    match controller.verify_provider(&provider_id, model).await {
        Ok(snapshot) => json_ok(snapshot),
        Err(err) => api_error(&state, err),
    }
}

/// `POST /api/v1/providers/onboarding/start` — starts a bounded, operator-scoped
/// provider onboarding session.
pub async fn start_provider_onboarding(
    _actor: Actor,
    State(state): State<AppState>,
    Json(body): Json<order_up_controller::StartOnboardingRequest>,
) -> Response {
    let Some(ref controller) = state.controller else {
        return controller_unavailable_response();
    };
    match controller
        .start_provider_onboarding(controller.owner(), body)
        .await
    {
        Ok(session) => json_ok(session),
        Err(err) => api_error(&state, err),
    }
}

fn workflow_proposal_error_response(
    err: order_up_controller::workflow_proposals::WorkflowProposalCoordinatorError,
) -> Response {
    use order_up_controller::workflow_proposals::WorkflowProposalCoordinatorError;
    let (status, code, proposal_id, pushed_head) = match &err {
        WorkflowProposalCoordinatorError::Policy { proposal_id, .. } => (
            StatusCode::UNPROCESSABLE_ENTITY,
            "policy_rejected",
            proposal_id.clone(),
            None,
        ),
        WorkflowProposalCoordinatorError::Permission { proposal_id, .. } => (
            StatusCode::FORBIDDEN,
            "permission_denied",
            proposal_id.clone(),
            None,
        ),
        WorkflowProposalCoordinatorError::Sign { proposal_id, .. } => (
            StatusCode::BAD_GATEWAY,
            "sign_failed",
            Some(proposal_id.clone()),
            None,
        ),
        WorkflowProposalCoordinatorError::Push { proposal_id, .. } => (
            StatusCode::BAD_GATEWAY,
            "push_failed",
            Some(proposal_id.clone()),
            None,
        ),
        WorkflowProposalCoordinatorError::PullRequest {
            proposal_id,
            pushed_head,
            ..
        } => (
            StatusCode::BAD_GATEWAY,
            "pr_failed",
            Some(proposal_id.clone()),
            pushed_head.clone(),
        ),
        WorkflowProposalCoordinatorError::Ambiguous {
            proposal_id,
            pushed_head,
            ..
        } => (
            StatusCode::GATEWAY_TIMEOUT,
            "publish_uncertain",
            Some(proposal_id.clone()),
            pushed_head.clone(),
        ),
        WorkflowProposalCoordinatorError::Storage(_) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            "storage_error",
            None,
            None,
        ),
    };
    (
        status,
        Json(serde_json::json!({
            "error": err.to_string(),
            "code": code,
            "proposal_id": proposal_id,
            "pushed_head": pushed_head,
        })),
    )
        .into_response()
}

fn workflow_now_unix(state: &AppState) -> u64 {
    state
        .fixed_now
        .unwrap_or_else(time::OffsetDateTime::now_utc)
        .unix_timestamp()
        .max(0) as u64
}

/// `POST /api/v1/workflow-proposals/scopes` — authorizes an explicit owner-scoped
/// workflow proposal task for a specific `(run_id, attempt)` before dispatch.
/// Never inferred from task text or worker input.
pub async fn authorize_workflow_proposal_scope(
    _actor: Actor,
    State(state): State<AppState>,
    Json(body): Json<
        order_up_controller::workflow_proposals::AuthorizeWorkflowProposalScopeRequest,
    >,
) -> Response {
    let Some(ref controller) = state.controller else {
        return controller_unavailable_response();
    };
    match controller
        .authorize_workflow_proposal_scope(body, workflow_now_unix(&state))
        .await
    {
        Ok(scope) => (StatusCode::CREATED, Json(scope)).into_response(),
        Err(err) => workflow_proposal_error_response(err),
    }
}

/// `POST /api/v1/workflow-proposals` — submits and verifies an isolated workflow
/// proposal against authoritative controller run/target/base/branch state.
pub async fn submit_workflow_proposal(
    _actor: Actor,
    State(state): State<AppState>,
    Json(body): Json<order_up_controller::workflow_proposals::SubmitWorkflowProposalRequest>,
) -> Response {
    let Some(ref controller) = state.controller else {
        return controller_unavailable_response();
    };
    match controller
        .submit_workflow_proposal(body, workflow_now_unix(&state))
        .await
    {
        Ok(meta) => (StatusCode::CREATED, Json(meta)).into_response(),
        Err(err) => workflow_proposal_error_response(err),
    }
}

/// `GET /api/v1/workflow-proposals/{id}` — returns sanitized observer metadata
/// and audit entries ONLY (never raw patch bytes).
pub async fn get_workflow_proposal(
    _actor: Actor,
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Response {
    let Some(ref controller) = state.controller else {
        return controller_unavailable_response();
    };
    match controller.get_workflow_proposal_detail(&id).await {
        Ok(Some(detail)) => json_ok(detail),
        Ok(None) => (
            StatusCode::NOT_FOUND,
            Json(serde_json::json!({"error": "workflow proposal not found"})),
        )
            .into_response(),
        Err(err) => workflow_proposal_error_response(err),
    }
}

/// `GET`/`HEAD /api/v1/workflow-proposals/{id}/review` — strongly owner-authenticated
/// restricted review read path surfacing exact candidate digests and a bounded diff
/// preview prior to signing `kind: 24212` (never grants publication permission).
pub async fn get_workflow_proposal_review(
    _actor: Actor,
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Response {
    let Some(ref controller) = state.controller else {
        return controller_unavailable_response();
    };
    let mut resp = match controller.get_workflow_proposal_owner_review(&id).await {
        Ok(Some(review)) => json_ok(review),
        Ok(None) => (
            StatusCode::NOT_FOUND,
            Json(serde_json::json!({"error": "workflow proposal not found"})),
        )
            .into_response(),
        Err(err) => workflow_proposal_error_response(err),
    };
    resp.headers_mut().insert(
        axum::http::header::CACHE_CONTROL,
        axum::http::HeaderValue::from_static("no-store"),
    );
    resp.headers_mut().insert(
        axum::http::header::PRAGMA,
        axum::http::HeaderValue::from_static("no-cache"),
    );
    resp
}

/// `POST /api/v1/workflow-proposals/runs/{run_id}/continue` — continues a
/// `workflow-proposal` run waiting solely for scope authorization on the exact
/// same attempt and pinned base, at most once.
pub async fn continue_workflow_proposal_after_scope(
    _actor: Actor,
    State(state): State<AppState>,
    Path(run_id): Path<String>,
) -> Response {
    let Some(ref controller) = state.controller else {
        return controller_unavailable_response();
    };
    match controller
        .continue_workflow_proposal_after_scope(&run_id, workflow_now_unix(&state))
        .await
    {
        Ok(run) => json_ok(run),
        Err(err) => workflow_proposal_error_response(err),
    }
}

/// `POST /api/v1/workflow-proposals/runs/{run_id}/ingest` — recovers a pending
/// workflow proposal delivery once private `ProposalStore` files arrive later,
/// without re-running the coder or automatically handing off.
pub async fn ingest_pending_workflow_proposal(
    _actor: Actor,
    State(state): State<AppState>,
    Path(run_id): Path<String>,
) -> Response {
    let Some(ref controller) = state.controller else {
        return controller_unavailable_response();
    };
    match controller
        .ingest_pending_workflow_proposal(&run_id, workflow_now_unix(&state))
        .await
    {
        Ok(meta) => (StatusCode::CREATED, Json(meta)).into_response(),
        Err(err) => workflow_proposal_error_response(err),
    }
}

/// `POST /api/v1/workflow-proposals/{id}/approve` — verifies and durably consumes
/// an authentic owner-signed `kind: 24212` v2 approval event once.
pub async fn approve_workflow_proposal(
    _actor: Actor,
    State(state): State<AppState>,
    Path(id): Path<String>,
    Json(body): Json<order_up_controller::workflow_proposals::ApproveWorkflowProposalRequest>,
) -> Response {
    let Some(ref controller) = state.controller else {
        return controller_unavailable_response();
    };
    match controller
        .approve_workflow_proposal(&id, body, workflow_now_unix(&state))
        .await
    {
        Ok(meta) => json_ok(meta),
        Err(err) => workflow_proposal_error_response(err),
    }
}

/// `POST /api/v1/workflow-proposals/{id}/handoff` — rechecks complete binding
/// and hands off an approved workflow proposal to the separate authenticated
/// trusted publisher peer (never falls back to worker launchers).
pub async fn handoff_workflow_proposal(
    _actor: Actor,
    State(state): State<AppState>,
    Path(id): Path<String>,
    Json(body): Json<order_up_controller::workflow_proposals::HandoffWorkflowProposalRequest>,
) -> Response {
    let Some(ref controller) = state.controller else {
        return controller_unavailable_response();
    };
    match controller
        .handoff_workflow_proposal(&id, body, workflow_now_unix(&state))
        .await
    {
        Ok(published) => json_ok(published),
        Err(err) => workflow_proposal_error_response(err),
    }
}

/// `POST /api/v1/workflow-proposals/{id}/reconcile` — reconciles an ambiguous
/// publish outcome without re-pushing or replaying approval consumption.
pub async fn reconcile_workflow_proposal(
    _actor: Actor,
    State(state): State<AppState>,
    Path(id): Path<String>,
    Json(body): Json<order_up_controller::workflow_proposals::ReconcileWorkflowProposalRequest>,
) -> Response {
    let Some(ref controller) = state.controller else {
        return controller_unavailable_response();
    };
    match controller
        .reconcile_workflow_proposal(&id, body, workflow_now_unix(&state))
        .await
    {
        Ok(meta) => json_ok(meta),
        Err(err) => workflow_proposal_error_response(err),
    }
}

/// `GET /api/v1/providers/onboarding/{session_id}` — inspects an onboarding session
/// strictly bound to the authenticated operator.
pub async fn get_provider_onboarding(
    _actor: Actor,
    State(state): State<AppState>,
    Path(session_id): Path<String>,
) -> Response {
    let Some(ref controller) = state.controller else {
        return controller_unavailable_response();
    };
    match controller
        .get_provider_onboarding(controller.owner(), &session_id)
        .await
    {
        Ok(session) => json_ok(session),
        Err(err) => api_error(&state, err),
    }
}

/// `POST /api/v1/providers/onboarding/{session_id}/submit` — validates input,
/// persists connected auth state, and optionally runs targeted coding verification.
pub async fn submit_provider_onboarding(
    _actor: Actor,
    State(state): State<AppState>,
    Path(session_id): Path<String>,
    Json(body): Json<order_up_controller::SubmitOnboardingRequest>,
) -> Response {
    let Some(ref controller) = state.controller else {
        return controller_unavailable_response();
    };
    match controller
        .submit_provider_onboarding(controller.owner(), &session_id, body)
        .await
    {
        Ok(session) => json_ok(session),
        Err(err) => api_error(&state, err),
    }
}

/// `POST /api/v1/providers/onboarding/{session_id}/cancel` — cancels an active
/// onboarding session owned by the authenticated operator.
pub async fn cancel_provider_onboarding(
    _actor: Actor,
    State(state): State<AppState>,
    Path(session_id): Path<String>,
) -> Response {
    let Some(ref controller) = state.controller else {
        return controller_unavailable_response();
    };
    match controller
        .cancel_provider_onboarding(controller.owner(), &session_id)
        .await
    {
        Ok(session) => json_ok(session),
        Err(err) => api_error(&state, err),
    }
}

#[derive(Debug, Deserialize)]
pub struct UsageQuery {
    pub target: Option<String>,
    pub limit: Option<i64>,
}

#[derive(Debug, Serialize)]
pub struct UsageResponse {
    pub summary: order_up_db::SessionUsageSummary,
    pub sessions: Vec<order_up_db::SessionUsageRecord>,
}

/// `GET /api/usage` (and `/api/v1/usage`) — read-only inspection of per-session
/// token usage, USD cost, execution churn, and advisory reviewer efficiency ratings.
pub async fn usage(
    _actor: Actor,
    State(state): State<AppState>,
    Query(query): Query<UsageQuery>,
) -> Response {
    let target = query
        .target
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());
    if target.is_some_and(|t| t.len() > 128) {
        return api_error(
            &state,
            OrderUpError::InvalidInput("target query exceeds 128 bytes".to_owned()),
        );
    }
    let limit = query.limit.unwrap_or(100).clamp(1, 500);

    match state.db.usage_report(target, limit).await {
        Ok((summary, sessions)) => json_ok(UsageResponse { summary, sessions }),
        Err(err) => api_error(&state, err),
    }
}

#[derive(Debug, Deserialize)]
pub struct HealthApiQuery {
    pub hours: Option<u32>,
}

#[derive(Serialize)]
struct HealthJsonResponse<'a> {
    #[serde(flatten)]
    report: &'a crate::health_view::HealthView,
    #[serde(skip_serializing_if = "Option::is_none")]
    kitchen_id: Option<&'a str>,
}

/// `GET /api/v1/health` — builder/controller health JSON with additive `kitchen_id`,
/// `mode`, `sources` and the persisted SQLite report.
pub async fn health_json(
    _actor: Actor,
    State(state): State<AppState>,
    Query(query): Query<HealthApiQuery>,
) -> Response {
    let report = state.health_view(query.hours).await;
    let kitchen = order_up_db::controller_events::kitchen_id(state.db.readers())
        .await
        .ok()
        .flatten();
    json_ok(HealthJsonResponse {
        report: &report,
        kitchen_id: kitchen.as_deref(),
    })
}

/// `GET /api/v1/kitchen` — returns this kitchen's immutable UUIDv4 identity.
pub async fn kitchen_identity(_actor: Actor, State(state): State<AppState>) -> Response {
    match order_up_db::controller_events::kitchen_id(state.db.readers()).await {
        Ok(Some(kitchen_id)) => json_ok(serde_json::json!({
            "kitchen_id": kitchen_id,
            "schema_version": order_up_db::controller_events::SCHEMA_VERSION,
            "owner": state.controller.as_ref().map(|c| c.owner()),
            "paseo_server_id": state.paseo_server_id(),
        })),
        Ok(None) => api_error(
            &state,
            OrderUpError::NotFound("kitchen identity not initialized".to_owned()),
        ),
        Err(err) => api_error(&state, OrderUpError::Database(err.to_string())),
    }
}

fn event_error_response(err: order_up_db::controller_events::EventError) -> Response {
    use order_up_db::controller_events::EventError;
    let status = match &err {
        EventError::Malformed(_) => StatusCode::BAD_REQUEST,
        EventError::UnsupportedSchema(_) | EventError::Invalid(_) => {
            StatusCode::UNPROCESSABLE_ENTITY
        }
        EventError::TooLarge(_) => StatusCode::PAYLOAD_TOO_LARGE,
        EventError::Forbidden(_) => StatusCode::FORBIDDEN,
    };
    (
        status,
        [
            (header::CACHE_CONTROL, "no-store"),
            (header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
        ],
        Json(serde_json::json!({ "error": err.to_string() })),
    )
        .into_response()
}

/// `POST /api/v1/events` — batched, scoped, allowlisted and redacted event ingestion.
pub async fn ingest_controller_events(
    caller: EventCaller,
    State(state): State<AppState>,
    body: axum::body::Bytes,
) -> Response {
    let Some(writer) = state.writer.as_ref() else {
        return read_only_api_response();
    };
    let events = match order_up_db::controller_events::decode_batch(&body) {
        Ok(events) => events,
        Err(err) => return event_error_response(err),
    };
    let scope = match caller {
        EventCaller::Observer(scope) => scope,
        EventCaller::Owner { .. } => {
            match order_up_db::controller_events::kitchen_id(state.db.readers()).await {
                Ok(Some(kid)) => order_up_db::controller_events::ObserverScope::owner(kid),
                Ok(None) => {
                    return api_error(
                        &state,
                        OrderUpError::NotFound("kitchen identity not initialized".to_owned()),
                    )
                }
                Err(err) => return api_error(&state, OrderUpError::Database(err.to_string())),
            }
        }
    };
    let batch = match events.authorize(scope) {
        Ok(batch) => batch,
        Err(err) => return event_error_response(err),
    };
    state.metrics.inc_writes();
    match writer.ingest_controller_events(batch).await {
        Ok(ack) => json_ok(ack),
        Err(err) => api_write_error(&state, &err),
    }
}

#[derive(Debug, Deserialize)]
pub struct MintObserverTokenRequest {
    pub observer: order_up_db::controller_events::Observer,
    pub repo: String,
    #[serde(default)]
    pub run_id: Option<String>,
    #[serde(default)]
    pub attempt: Option<i64>,
    #[serde(default)]
    pub capability: order_up_db::controller_events::TokenCapability,
    #[serde(default)]
    pub ttl_seconds: Option<i64>,
}

/// `POST /api/v1/events/tokens` — owner-only minting of scoped observer bearer tokens.
pub async fn mint_observer_token(
    _actor: Actor,
    State(state): State<AppState>,
    Json(req): Json<MintObserverTokenRequest>,
) -> Response {
    let Some(writer) = state.writer.as_ref() else {
        return read_only_api_response();
    };
    state.metrics.inc_writes();
    match writer
        .mint_observer_token(
            req.observer,
            req.repo,
            req.run_id,
            req.attempt,
            req.capability,
            req.ttl_seconds,
        )
        .await
    {
        Ok(minted) => json_ok(minted),
        Err(err) => api_write_error(&state, &err),
    }
}

const MAX_DIRECT_JOB_EVENTS_BATCH: usize = 256;
const MAX_DIRECT_SCOPE_FIELD_CHARS: usize = 256;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct DirectJobEventsBatch {
    events: Vec<DirectJobEventItem>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct DirectJobEventItem {
    scope: DirectJobEventScope,
    seq: u64,
    #[serde(default)]
    kind: Option<String>,
    payload: serde_json::Value,
    #[serde(default)]
    observed_at: Option<DirectObservedAt>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct DirectJobEventScope {
    kitchen: String,
    run: String,
    session: String,
    attempt: DirectAttemptId,
    #[serde(default)]
    repository: Option<String>,
    project: String,
}

#[derive(Debug, Deserialize)]
#[serde(untagged)]
enum DirectAttemptId {
    Number(i64),
    Text(String),
}

impl DirectAttemptId {
    fn parse(&self) -> Result<(String, Option<i64>), order_up_db::controller_events::EventError> {
        use order_up_db::controller_events::EventError;
        match self {
            Self::Number(n) => {
                if *n < 0 {
                    return Err(EventError::Invalid("scope.attempt must be >= 0".to_owned()));
                }
                Ok((n.to_string(), Some(*n)))
            }
            Self::Text(raw) => {
                let trimmed = raw.trim();
                if trimmed.is_empty()
                    || trimmed.chars().count() > MAX_DIRECT_SCOPE_FIELD_CHARS
                    || trimmed.chars().any(char::is_control)
                {
                    return Err(EventError::Invalid(
                        "scope.attempt must be a non-empty printable string".to_owned(),
                    ));
                }
                let numeric = match trimmed.parse::<i64>() {
                    Ok(n) if n < 0 => {
                        return Err(EventError::Invalid("scope.attempt must be >= 0".to_owned()));
                    }
                    Ok(n) => Some(n),
                    Err(_) => None,
                };
                Ok((trimmed.to_owned(), numeric))
            }
        }
    }
}

#[derive(Debug, Deserialize)]
#[serde(untagged)]
enum DirectObservedAt {
    EpochSeconds(i64),
    Rfc3339(String),
}

impl DirectObservedAt {
    fn to_unix_ns(&self) -> Result<i64, order_up_db::controller_events::EventError> {
        use order_up_db::controller_events::EventError;
        match self {
            Self::EpochSeconds(secs) => {
                if *secs <= 0 {
                    return Err(EventError::Invalid(
                        "observed_at epoch seconds must be positive".to_owned(),
                    ));
                }
                secs.checked_mul(1_000_000_000)
                    .ok_or_else(|| EventError::Invalid("observed_at timestamp overflow".to_owned()))
            }
            Self::Rfc3339(raw) => {
                let parsed = time::OffsetDateTime::parse(
                    raw.trim(),
                    &time::format_description::well_known::Rfc3339,
                )
                .map_err(|err| {
                    EventError::Invalid(format!("invalid observed_at RFC3339 timestamp: {err}"))
                })?;
                let nanos = parsed.unix_timestamp_nanos();
                if nanos <= 0 || nanos > i64::MAX as i128 {
                    return Err(EventError::Invalid(
                        "observed_at timestamp out of range".to_owned(),
                    ));
                }
                Ok(nanos as i64)
            }
        }
    }
}

#[derive(Debug, Serialize)]
struct DirectJobEventsAck {
    ok: bool,
    accepted: usize,
    deduplicated: usize,
    #[serde(skip_serializing_if = "is_zero_usize")]
    conflicts: usize,
    acked_seqs: Vec<u64>,
}

fn is_zero_usize(value: &usize) -> bool {
    *value == 0
}

fn validate_direct_scope_str(
    raw: &str,
    field: &str,
) -> Result<String, order_up_db::controller_events::EventError> {
    let trimmed = raw.trim();
    if trimmed.is_empty()
        || trimmed.chars().count() > MAX_DIRECT_SCOPE_FIELD_CHARS
        || trimmed.chars().any(char::is_control)
    {
        return Err(order_up_db::controller_events::EventError::Invalid(
            format!("{field} must be a non-empty printable string"),
        ));
    }
    Ok(trimmed.to_owned())
}

/// `POST /api/v1/job-events` — direct scoped HTTP ingestion of `job_observation`
/// batches from in-cluster `buzz-acp` sandboxes (eliminates the `buzz-job-receiver`
/// relay sidecar).
pub async fn ingest_job_events(
    VerifiedObserverScope(scope): VerifiedObserverScope,
    State(state): State<AppState>,
    body: axum::body::Bytes,
) -> Response {
    use order_up_db::controller_events::{AckStatus, EventError, SCHEMA_VERSION};

    let Some(writer) = state.writer.as_ref() else {
        return read_only_api_response();
    };
    let batch: DirectJobEventsBatch = match serde_json::from_slice(&body) {
        Ok(batch) => batch,
        Err(err) => return event_error_response(EventError::Malformed(err.to_string())),
    };
    if batch.events.is_empty() {
        return event_error_response(EventError::Invalid("the batch has no events".to_owned()));
    }
    if batch.events.len() > MAX_DIRECT_JOB_EVENTS_BATCH {
        return event_error_response(EventError::TooLarge(format!(
            "{} events exceed the {MAX_DIRECT_JOB_EVENTS_BATCH}-event cap",
            batch.events.len()
        )));
    }

    let fallback_now_ns = state
        .now()
        .unix_timestamp_nanos()
        .clamp(1, i64::MAX as i128) as i64;
    let mut envelopes = Vec::with_capacity(batch.events.len());
    let mut seqs = Vec::with_capacity(batch.events.len());
    let mut scopes = Vec::with_capacity(batch.events.len());

    for item in batch.events {
        let kitchen = match validate_direct_scope_str(&item.scope.kitchen, "scope.kitchen") {
            Ok(v) => v,
            Err(err) => return event_error_response(err),
        };
        let run_id = match validate_direct_scope_str(&item.scope.run, "scope.run") {
            Ok(v) => v,
            Err(err) => return event_error_response(err),
        };
        if let Err(err) = validate_direct_scope_str(&item.scope.session, "scope.session") {
            return event_error_response(err);
        }
        if let Err(err) = validate_direct_scope_str(&item.scope.project, "scope.project") {
            return event_error_response(err);
        }
        let (attempt_key, attempt_num) = match item.scope.attempt.parse() {
            Ok(v) => v,
            Err(err) => return event_error_response(err),
        };
        let repo = match item
            .scope
            .repository
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            Some(explicit) => explicit.to_owned(),
            None => match scope
                .repo
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                Some(scoped_repo) => scoped_repo.to_owned(),
                None => {
                    return event_error_response(EventError::Invalid(
                        "scope.repository is required".to_owned(),
                    ));
                }
            },
        };
        let source_time_ns = match &item.observed_at {
            Some(ts) => match ts.to_unix_ns() {
                Ok(ns) => ns,
                Err(err) => return event_error_response(err),
            },
            None => fallback_now_ns,
        };
        let mut obs_map = match item.payload {
            serde_json::Value::Object(map) => map,
            _ => {
                return event_error_response(EventError::Invalid(
                    "job event payload must be a JSON object".to_owned(),
                ));
            }
        };
        if let Some(kind) = item
            .kind
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            match obs_map.get("kind").and_then(serde_json::Value::as_str) {
                Some(existing) if existing != kind => {
                    return event_error_response(EventError::Invalid(format!(
                        "job event kind `{kind}` disagrees with payload.kind `{existing}`"
                    )));
                }
                Some(_) => {}
                None => {
                    obs_map.insert(
                        "kind".to_owned(),
                        serde_json::Value::String(kind.to_owned()),
                    );
                }
            }
        }
        if obs_map
            .get("kind")
            .and_then(serde_json::Value::as_str)
            .is_none_or(str::is_empty)
        {
            return event_error_response(EventError::Invalid(
                "job event kind is required".to_owned(),
            ));
        }

        // A sequence identifies one immutable observation, regardless of kind.
        let source_event_id = format!("job-event:{run_id}:{attempt_key}:{}", item.seq);
        if matches!(
            obs_map.get("kind").and_then(serde_json::Value::as_str),
            Some("turn_usage" | "reported_agent")
        ) {
            if obs_map.contains_key("session") || obs_map.contains_key("project") {
                return event_error_response(EventError::Invalid(
                    "observation scope belongs in scope only".to_owned(),
                ));
            }
            obs_map.insert("session".to_owned(), serde_json::json!(item.scope.session));
            obs_map.insert("project".to_owned(), serde_json::json!(item.scope.project));
        }
        let mut envelope = serde_json::Map::new();
        envelope.insert(
            "schema_version".to_owned(),
            serde_json::json!(SCHEMA_VERSION),
        );
        envelope.insert("observer".to_owned(), serde_json::json!("gate"));
        envelope.insert("kind".to_owned(), serde_json::json!("point"));
        envelope.insert(
            "source_event_id".to_owned(),
            serde_json::Value::String(source_event_id),
        );
        envelope.insert("kitchen_id".to_owned(), serde_json::Value::String(kitchen));
        envelope.insert("repo".to_owned(), serde_json::Value::String(repo));
        envelope.insert("run_id".to_owned(), serde_json::Value::String(run_id));
        if let Some(attempt) = attempt_num {
            envelope.insert("attempt".to_owned(), serde_json::json!(attempt));
        }
        envelope.insert(
            "source_time_ns".to_owned(),
            serde_json::json!(source_time_ns),
        );
        envelope.insert(
            "payload".to_owned(),
            serde_json::json!({
                "job_observation": serde_json::Value::Object(obs_map),
            }),
        );
        envelopes.push(serde_json::Value::Object(envelope));
        seqs.push(item.seq);
        scopes.push(order_up_db::controller_events::DirectJobScope {
            session: item.scope.session,
            project: item.scope.project,
        });
    }

    let encoded = match serde_json::to_vec(&envelopes) {
        Ok(bytes) => bytes,
        Err(err) => return event_error_response(EventError::Malformed(err.to_string())),
    };
    let events = match order_up_db::controller_events::decode_batch(&encoded) {
        Ok(events) => events,
        Err(err) => return event_error_response(err),
    };
    let batch = match events
        .authorize(scope)
        .and_then(|batch| batch.with_direct_scopes(scopes))
    {
        Ok(batch) => batch,
        Err(err) => return event_error_response(err),
    };
    state.metrics.inc_writes();
    match writer.ingest_controller_events(batch).await {
        Ok(ack) => {
            let mut acked_seqs = Vec::with_capacity(ack.events.len());
            for (seq, event_ack) in seqs.into_iter().zip(ack.events.iter()) {
                if matches!(event_ack.status, AckStatus::Accepted | AckStatus::Duplicate)
                    && event_ack.job_observation_stored
                    && !acked_seqs.contains(&seq)
                {
                    acked_seqs.push(seq);
                }
            }
            json_ok(DirectJobEventsAck {
                ok: true,
                accepted: ack.accepted,
                deduplicated: ack.duplicates,
                conflicts: ack.conflicts,
                acked_seqs,
            })
        }
        Err(err) => api_write_error(&state, &err),
    }
}

#[derive(Debug, Deserialize)]
pub struct IntervalsApiQuery {
    pub from_ns: i64,
    pub to_ns: i64,
    pub repo: Option<String>,
    pub run_id: Option<String>,
    pub limit: Option<i64>,
    pub stale_after_ns: Option<i64>,
}

const DEFAULT_STALE_AFTER_NS: i64 = 5 * 60 * 1_000_000_000;

/// `GET /api/v1/intervals` — bounded time-range interval query returning unclamped
/// intervals crossing either window boundary, plus wall-clock union and leaf cumulative
/// durations.
pub async fn query_intervals(
    _actor: Actor,
    State(state): State<AppState>,
    Query(query): Query<IntervalsApiQuery>,
) -> Response {
    let now_ns = state
        .now()
        .unix_timestamp_nanos()
        .clamp(0, i64::MAX as i128) as i64;
    let q = order_up_db::controller_events::IntervalQuery {
        from_ns: query.from_ns,
        to_ns: query.to_ns,
        repo: query.repo,
        run_id: query.run_id,
        limit: query.limit,
        now_ns,
        stale_after_ns: query
            .stale_after_ns
            .unwrap_or(DEFAULT_STALE_AFTER_NS)
            .max(1),
    };
    match order_up_db::controller_events::query_intervals(state.db.readers(), &q).await {
        Ok(page) => json_ok(page),
        Err(err) => api_error(&state, err),
    }
}

/// `POST /api/v1/job-events/bind-thread` — loopback callback invoked by hosted
/// `buzz acp-bridge` before publishing a signed mention event. Consumes a
/// single-use 128-bit controller-minted launch nonce and runs
/// `buzz-job-receiver bind` using the controller's own trusted scope metadata.
pub async fn bind_job_thread(
    State(state): State<AppState>,
    Json(req): Json<order_up_controller::BindThreadRequest>,
) -> Response {
    let Some(controller) = state.controller.as_ref() else {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(serde_json::json!({
                "ok": false,
                "error": "controller is not enabled on this server",
            })),
        )
            .into_response();
    };
    match controller.bind_job_thread(req).await {
        Ok(()) => json_ok(serde_json::json!({ "ok": true })),
        Err(order_up_controller::JobBindError::NotConfigured) => (
            StatusCode::NOT_FOUND,
            Json(serde_json::json!({
                "ok": false,
                "error": "job_events is not configured on this controller",
            })),
        )
            .into_response(),
        Err(order_up_controller::JobBindError::Unauthorized(reason)) => (
            StatusCode::FORBIDDEN,
            Json(serde_json::json!({
                "ok": false,
                "error": reason,
            })),
        )
            .into_response(),
        Err(order_up_controller::JobBindError::CapacityExhausted) => (
            StatusCode::TOO_MANY_REQUESTS,
            Json(serde_json::json!({
                "ok": false,
                "error": "job binding capacity exhausted",
            })),
        )
            .into_response(),
        Err(order_up_controller::JobBindError::Failed(msg)) => {
            state.metrics.inc_errors();
            (
                StatusCode::BAD_GATEWAY,
                Json(serde_json::json!({
                    "ok": false,
                    "error": msg,
                })),
            )
                .into_response()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn order_desk_request_decodes_all_variants_and_rejects_invalid_payloads() {
        let detail = OrderDeskRequest::from_value(json!({
            "action": "detail",
            "order_id": "ord-123"
        }))
        .unwrap();
        match detail {
            OrderDeskRequest::Detail(d) => {
                assert_eq!(d.lookup, OrderLookup::OrderId("ord-123".to_owned()));
            }
            other => panic!("expected Detail, got {other:?}"),
        }

        let detail_by_run = OrderDeskRequest::from_value(json!({
            "action": "detail",
            "run_id": "run-456"
        }))
        .unwrap();
        match detail_by_run {
            OrderDeskRequest::Detail(d) => {
                assert_eq!(d.lookup, OrderLookup::RunId("run-456".to_owned()));
            }
            other => panic!("expected Detail, got {other:?}"),
        }

        let record = OrderDeskRequest::from_value(json!({
            "action": "record",
            "order_id": "ord-123",
            "station": "verify",
            "expected_rev": 2,
            "reason": "ci passed"
        }))
        .unwrap();
        match record {
            OrderDeskRequest::Record(rec) => {
                assert_eq!(rec.order_id, "ord-123");
                assert_eq!(rec.station, "verify");
                assert_eq!(rec.expected_rev, Some(2));
                assert_eq!(rec.entry, order_up_core::amendments::RecordEntry::Produced);
                assert_eq!(rec.payload, json!({}));
            }
            other => panic!("expected Record, got {other:?}"),
        }

        let record_null_payload = OrderDeskRequest::from_value(json!({
            "action": "record",
            "order_id": "ord-123",
            "station": "verify",
            "payload": null
        }))
        .unwrap();
        match record_null_payload {
            OrderDeskRequest::Record(rec) => {
                assert_eq!(rec.payload, serde_json::Value::Null);
            }
            other => panic!("expected Record, got {other:?}"),
        }

        let amend_split = OrderDeskRequest::from_value(json!({
            "action": "amend",
            "amendment": "split",
            "order_id": "ord-123",
            "expected_rev": 3,
            "kind": "followup",
            "title": "Split child"
        }))
        .unwrap();
        match amend_split {
            OrderDeskRequest::Amend(amend) => {
                assert_eq!(amend.expected_rev, 3);
                assert!(matches!(
                    amend.amendment,
                    OrderDeskAmendment::Split(order_up_controller::SplitExecutionMode::Start(_))
                ));
            }
            other => panic!("expected Amend(Split), got {other:?}"),
        }

        let amend_route = OrderDeskRequest::from_value(json!({
            "action": "amend",
            "amendment": "skip",
            "order_id": "ord-123",
            "expected_rev": 4,
            "stations": ["approve"],
            "reason": "not needed"
        }))
        .unwrap();
        assert!(matches!(
            amend_route,
            OrderDeskRequest::Amend(ref a) if matches!(a.amendment, OrderDeskAmendment::Route(_))
        ));

        assert_eq!(
            OrderDeskRequest::from_value(json!({})).unwrap_err(),
            "Missing order desk action"
        );
        assert_eq!(
            OrderDeskRequest::from_value(json!({ "action": "bogus" })).unwrap_err(),
            "Unknown order desk action: bogus"
        );
        assert_eq!(
            OrderDeskRequest::from_value(json!({ "action": "detail" })).unwrap_err(),
            "Missing order_id or run_id"
        );
    }

    #[test]
    fn bound_run_intake_action_decodes_runs_without_action_and_rejects_spoofed_origin() {
        let enqueue = BoundRunIntakeAction::EnqueueRun
            .decode_request(json!({
                "target_id": "order-up",
                "title": "Add tests",
                "instructions": "Add thorough unit tests for the new RPC layer."
            }))
            .unwrap();
        assert!(matches!(
            enqueue,
            order_up_controller::rpc::ControllerRpcRequest::EnqueueRun(_)
        ));

        // Bound RPC actions with deny_unknown_fields reject spoofed internal origin keys.
        let spoofed = BoundRunIntakeAction::DraftDescription.decode_request(json!({
            "action": "draft_description",
            "run_id": "run-1",
            "head": "a".repeat(40),
            "_verified_paseo_origin": { "owner": "attacker" }
        }));
        assert!(spoofed.is_err());
    }
}
