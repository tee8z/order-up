//! Order detail (`/orders/{id}`), Run detail (`/runs/{id}`), and structured
//! Maud + htmx decision controls (disabled while running in `--read-only` mode).

use std::borrow::Cow;

use axum::extract::{Form, Path, State};
use axum::http::{header, HeaderMap, HeaderValue, StatusCode};
use axum::response::Response;
use maud::{html, Markup};
use order_up_core::actor::Actor as DomainActor;
use order_up_core::amendments::RecordEntry;
use order_up_core::assumptions::{Confidence, Reversibility, RunAssumptions};
use order_up_core::delivery::{ForecastAssessmentRow, RunDetail};
use order_up_core::model::RunRow;
use order_up_core::offers::DescribedOffer;
use order_up_core::order_desk::{DeskStation, OrderDetail};
use order_up_core::stations::StationStatus;
use order_up_core::OrderUpError;
use order_up_db::{
    AmendRouteRequest, AmendmentAction, DecideOfferRequest, OfferDecision, OrderLookup,
    OrderWriteError, RecordStationRequest,
};
use order_up_webkit::components::{
    breadcrumbs, format_short_utc, human_stage_label, paseo_agent_link, pr_link, ref_badge,
    relative_age, short_id, signal_chip, stage_badge, Tone,
};
use order_up_webkit::NavItem;
use serde::Deserialize;
use serde_json::json;
use time::OffsetDateTime;

use crate::actor::Actor;
use crate::pages::{
    encode_segment, guarded_html_mode, render_error, render_forecast_scores,
    render_fragment_with_topbar, render_view,
};
use crate::state::AppState;

/// `GET /orders/{id}` — complete work order detail (planned vs actual, evidence, amendments, offers, splits).
pub async fn order_page(
    _actor: Actor,
    State(state): State<AppState>,
    Path(id): Path<String>,
    headers: HeaderMap,
) -> Response {
    let now = state.now();
    let detail = match state
        .db
        .order_detail(OrderLookup::OrderId(id.clone()), &state.live_environments)
        .await
    {
        Ok(d) => d,
        Err(OrderUpError::NotFound(msg)) => {
            return render_error(
                &state,
                &headers,
                StatusCode::NOT_FOUND,
                "Order not found",
                &msg,
            )
            .await;
        }
        Err(err) => {
            state.metrics.inc_errors();
            return render_error(
                &state,
                &headers,
                StatusCode::INTERNAL_SERVER_ERROR,
                "Order detail failed",
                &err.to_string(),
            )
            .await;
        }
    };
    let assessments = match &state.forecasts {
        Some(fdb) => fdb.assessments().await.unwrap_or_default(),
        None => Vec::new(),
    };
    let linked_run = match &detail.run {
        Some(run) => state
            .db
            .run_detail(&run.id, &state.live_environments)
            .await
            .ok()
            .flatten()
            .map(|rd| rd.run),
        None => None,
    };
    let server_id = state.paseo_server_id();
    let title = format!("Order {}", short_id(&detail.order.id, 14));
    let markup = render_order_detail(
        &detail,
        linked_run.as_ref(),
        &assessments,
        state.is_read_only(),
        None,
        state.paseo_url.as_deref(),
        server_id.as_deref(),
        now,
    );
    render_view(&state, &headers, &title, Some(NavItem::Orders), &[], markup).await
}

#[derive(Debug, Deserialize)]
pub struct RecordStationForm {
    pub station: String,
    pub expected_rev: i64,
    #[serde(default = "default_entry")]
    pub entry: String,
    pub reason: String,
    #[serde(default)]
    pub choice: Option<String>,
    #[serde(default)]
    pub options: Option<String>,
}

fn default_entry() -> String {
    "produced".to_owned()
}

/// `POST /orders/{id}/record` — browser htmx/form handler for recording station evidence or a decision.
pub async fn record_station_form(
    actor: Actor,
    State(state): State<AppState>,
    Path(id): Path<String>,
    headers: HeaderMap,
    Form(form): Form<RecordStationForm>,
) -> Response {
    let Some(writer) = state.writer.as_ref() else {
        return render_write_alert_html(
            &state,
            &headers,
            StatusCode::METHOD_NOT_ALLOWED,
            "Read-only mode",
            "order-up-server is running in --read-only mode.",
        )
        .await;
    };
    let entry = match form.entry.as_str() {
        "produced" => RecordEntry::Produced,
        "note" => RecordEntry::Note,
        _ => {
            return render_write_alert_html(
                &state,
                &headers,
                StatusCode::BAD_REQUEST,
                "Invalid entry",
                "Entry must be 'produced' or 'note'.",
            )
            .await;
        }
    };
    let payload = if let Some(choice) = form
        .choice
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        let opts: Vec<String> = form
            .options
            .as_deref()
            .unwrap_or(choice)
            .split(',')
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
            .collect();
        json!({ "choice": choice, "options": opts })
    } else {
        json!({})
    };
    let domain_actor = match DomainActor::parse(actor.label()) {
        Ok(a) => a,
        Err(err) => {
            return render_write_alert_html(
                &state,
                &headers,
                StatusCode::FORBIDDEN,
                "Invalid actor",
                &err.to_string(),
            )
            .await;
        }
    };

    state.metrics.inc_writes();
    let result = writer
        .record_station(RecordStationRequest {
            order_id: id.clone(),
            station_key: form.station,
            entry,
            actor: domain_actor,
            reason: form.reason,
            payload,
            expected_rev: Some(form.expected_rev),
            live_environments: state.live_environments.clone(),
        })
        .await;

    match result {
        Ok(outcome) => render_post_order_response(&state, &headers, &id, &outcome.message).await,
        Err(err) => render_write_error_html(&state, &headers, err).await,
    }
}

#[derive(Debug, Deserialize)]
pub struct AmendOrderForm {
    pub amendment: String,
    pub expected_rev: i64,
    pub reason: String,
    #[serde(default)]
    pub station: Option<String>,
}

/// `POST /orders/{id}/amend` — browser htmx/form handler for skipping a station or abandoning a split.
pub async fn amend_order_form(
    actor: Actor,
    State(state): State<AppState>,
    Path(id): Path<String>,
    headers: HeaderMap,
    Form(form): Form<AmendOrderForm>,
) -> Response {
    let Some(writer) = state.writer.as_ref() else {
        return render_write_alert_html(
            &state,
            &headers,
            StatusCode::METHOD_NOT_ALLOWED,
            "Read-only mode",
            "order-up-server is running in --read-only mode.",
        )
        .await;
    };
    let action = match form.amendment.as_str() {
        "skip" => {
            let Some(station) = form.station.filter(|s| !s.trim().is_empty()) else {
                return render_write_alert_html(
                    &state,
                    &headers,
                    StatusCode::BAD_REQUEST,
                    "Missing station",
                    "Name the station to skip.",
                )
                .await;
            };
            AmendmentAction::Skip {
                stations: vec![station],
            }
        }
        "abandon_split" => AmendmentAction::AbandonSplit,
        other => {
            return render_write_alert_html(
                &state,
                &headers,
                StatusCode::BAD_REQUEST,
                "Unsupported form amendment",
                &format!("Form amendment '{other}' is not supported here."),
            )
            .await;
        }
    };
    let domain_actor = match DomainActor::parse(actor.label()) {
        Ok(a) => a,
        Err(err) => {
            return render_write_alert_html(
                &state,
                &headers,
                StatusCode::FORBIDDEN,
                "Invalid actor",
                &err.to_string(),
            )
            .await;
        }
    };

    state.metrics.inc_writes();
    let result = writer
        .amend_route(AmendRouteRequest {
            order_id: id.clone(),
            actor: domain_actor,
            reason: form.reason,
            expected_rev: form.expected_rev,
            action,
            live_environments: state.live_environments.clone(),
        })
        .await;

    match result {
        Ok(outcome) => render_post_order_response(&state, &headers, &id, &outcome.message).await,
        Err(err) => render_write_error_html(&state, &headers, err).await,
    }
}

#[derive(Debug, Deserialize)]
pub struct DecideOfferForm {
    pub decision: String,
    pub version: i64,
    pub expected_rev: i64,
    pub reason: String,
}

/// `POST /orders/{id}/offers/decide` — browser htmx/form handler for accepting or declining a kind version offer.
pub async fn decide_offer_form(
    actor: Actor,
    State(state): State<AppState>,
    Path(id): Path<String>,
    headers: HeaderMap,
    Form(form): Form<DecideOfferForm>,
) -> Response {
    let Some(writer) = state.writer.as_ref() else {
        return render_write_alert_html(
            &state,
            &headers,
            StatusCode::METHOD_NOT_ALLOWED,
            "Read-only mode",
            "order-up-server is running in --read-only mode.",
        )
        .await;
    };
    let decision = match form.decision.as_str() {
        "accept" => OfferDecision::Accept,
        "decline" => OfferDecision::Decline,
        _ => {
            return render_write_alert_html(
                &state,
                &headers,
                StatusCode::BAD_REQUEST,
                "Invalid offer decision",
                "Choose accept or decline.",
            )
            .await;
        }
    };
    let domain_actor = match DomainActor::parse(actor.label()) {
        Ok(a) => a,
        Err(err) => {
            return render_write_alert_html(
                &state,
                &headers,
                StatusCode::FORBIDDEN,
                "Invalid actor",
                &err.to_string(),
            )
            .await;
        }
    };

    state.metrics.inc_writes();
    let result = writer
        .decide_offer(DecideOfferRequest {
            order_id: id.clone(),
            version: form.version,
            decision,
            actor: domain_actor,
            reason: form.reason,
            expected_rev: form.expected_rev,
            live_environments: state.live_environments.clone(),
        })
        .await;

    match result {
        Ok(outcome) => render_post_order_response(&state, &headers, &id, &outcome.message).await,
        Err(err) => render_write_error_html(&state, &headers, err).await,
    }
}

async fn render_post_order_response(
    state: &AppState,
    headers: &HeaderMap,
    order_id: &str,
    notice: &str,
) -> Response {
    let now = state.now();
    let detail = match state
        .db
        .order_detail(
            OrderLookup::OrderId(order_id.to_owned()),
            &state.live_environments,
        )
        .await
    {
        Ok(d) => d,
        Err(err) => {
            state.metrics.inc_errors();
            return render_error(
                state,
                headers,
                StatusCode::INTERNAL_SERVER_ERROR,
                "Order refresh failed",
                &err.to_string(),
            )
            .await;
        }
    };
    let assessments = match &state.forecasts {
        Some(fdb) => fdb.assessments().await.unwrap_or_default(),
        None => Vec::new(),
    };
    let linked_run = match &detail.run {
        Some(run) => state
            .db
            .run_detail(&run.id, &state.live_environments)
            .await
            .ok()
            .flatten()
            .map(|rd| rd.run),
        None => None,
    };
    let server_id = state.paseo_server_id();
    let title = format!("Order {}", short_id(&detail.order.id, 14));
    let is_calls_origin = headers
        .get("hx-target")
        .and_then(|v| v.to_str().ok())
        .is_some_and(|t| t == "calls-board")
        || headers
            .get("hx-current-url")
            .and_then(|v| v.to_str().ok())
            .is_some_and(|u| u.ends_with("/calls") || u.contains("/calls?"));
    if order_up_webkit::is_hx_request(headers) && is_calls_origin {
        return match crate::pages::calls::build_calls_markup_with_notice(state, now, Some(notice))
            .await
        {
            Ok(markup) => render_fragment_with_topbar(state, NavItem::Calls, markup).await,
            Err(err) => {
                state.metrics.inc_errors();
                render_error(
                    state,
                    headers,
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "Calls refresh failed",
                    &err,
                )
                .await
            }
        };
    }
    let markup = render_order_detail(
        &detail,
        linked_run.as_ref(),
        &assessments,
        state.is_read_only(),
        Some(notice),
        state.paseo_url.as_deref(),
        server_id.as_deref(),
        now,
    );
    if order_up_webkit::is_hx_request(headers) {
        return render_fragment_with_topbar(state, NavItem::Orders, markup).await;
    }
    render_view(state, headers, &title, Some(NavItem::Orders), &[], markup).await
}

async fn render_write_error_html(
    state: &AppState,
    headers: &HeaderMap,
    err: OrderWriteError,
) -> Response {
    let (status, heading) = match &err {
        OrderWriteError::Domain(OrderUpError::RouteMoved(_)) => {
            (StatusCode::CONFLICT, "Route moved — refresh and retry")
        }
        OrderWriteError::Domain(OrderUpError::Forbidden(_)) => {
            (StatusCode::FORBIDDEN, "Action not permitted")
        }
        OrderWriteError::Domain(OrderUpError::Conflict(_))
        | OrderWriteError::Durable(sole_writer::durable::SubmitError::Conflict) => {
            (StatusCode::CONFLICT, "Order conflict")
        }
        OrderWriteError::Domain(OrderUpError::NotFound(_)) => (StatusCode::NOT_FOUND, "Not found"),
        OrderWriteError::Domain(OrderUpError::InvalidInput(_))
        | OrderWriteError::Durable(sole_writer::durable::SubmitError::Invalid) => {
            (StatusCode::BAD_REQUEST, "Invalid request")
        }
        err if err.is_unavailable() => {
            let mut resp = render_error(
                state,
                headers,
                StatusCode::TOO_MANY_REQUESTS,
                "Write queue busy",
                "The database write queue is temporarily full; retry shortly.",
            )
            .await;
            resp.headers_mut()
                .insert(header::RETRY_AFTER, HeaderValue::from_static("1"));
            return resp;
        }
        OrderWriteError::Write(sole_writer::WriteError::OutcomeUnknown) => (
            StatusCode::SERVICE_UNAVAILABLE,
            "Write outcome unknown — refresh to check",
        ),
        OrderWriteError::Durable(sole_writer::durable::SubmitError::Storage) => (
            StatusCode::SERVICE_UNAVAILABLE,
            "Durable write storage unavailable — retry shortly",
        ),
        _ => {
            state.metrics.inc_errors();
            (StatusCode::INTERNAL_SERVER_ERROR, "Write failed")
        }
    };
    render_write_alert_html(state, headers, status, heading, &err.to_string()).await
}

async fn render_write_alert_html(
    state: &AppState,
    headers: &HeaderMap,
    status: StatusCode,
    heading: &str,
    detail: &str,
) -> Response {
    if order_up_webkit::is_hx_request(headers) {
        let mut resp = guarded_html_mode(
            status,
            order_up_webkit::components::error_panel(status.as_u16(), heading, detail),
            state.is_read_only(),
        );
        resp.headers_mut().insert(
            header::HeaderName::from_static("hx-retarget"),
            HeaderValue::from_static("#write-feedback"),
        );
        resp.headers_mut().insert(
            header::HeaderName::from_static("hx-reswap"),
            HeaderValue::from_static("innerHTML"),
        );
        return resp;
    }
    render_error(state, headers, status, heading, detail).await
}

/// `GET /runs/{id}` — run logbook (transitions, delivery events, verifier verdict, linked order).
pub async fn run_page(
    _actor: Actor,
    State(state): State<AppState>,
    Path(id): Path<String>,
    headers: HeaderMap,
) -> Response {
    let now = state.now();
    let detail = match state.db.run_detail(&id, &state.live_environments).await {
        Ok(Some(d)) => d,
        Ok(None) => {
            return render_error(
                &state,
                &headers,
                StatusCode::NOT_FOUND,
                "Run not found",
                &format!("No run found with id '{id}'."),
            )
            .await;
        }
        Err(err) => {
            state.metrics.inc_errors();
            return render_error(
                &state,
                &headers,
                StatusCode::INTERNAL_SERVER_ERROR,
                "Run detail failed",
                &err.to_string(),
            )
            .await;
        }
    };
    let assessments = match &state.forecasts {
        Some(fdb) => fdb.assessments().await.unwrap_or_default(),
        None => Vec::new(),
    };
    let label = if detail.run.identifier.is_empty() {
        short_id(&detail.run.id, 14)
    } else {
        Cow::Borrowed(detail.run.identifier.as_str())
    };
    let title = format!("Run {label}");
    let log_tail_short = state.read_run_log_tail(&detail.run.id, 22);
    let log_tail_full = state
        .read_run_log_tail(&detail.run.id, 100)
        .filter(|full| log_tail_short.as_deref() != Some(full.as_str()));
    let checkpoints = state
        .db
        .list_run_checkpoints(&detail.run.id, 10)
        .await
        .unwrap_or_default();
    let attempt_events = state
        .db
        .list_attempt_events(&detail.run.id, None, 20)
        .await
        .unwrap_or_default();
    let recon_rounds = state
        .db
        .rounds_for_run_kind(&detail.run.id, "recon")
        .await
        .unwrap_or_default();
    let replan_rounds = state
        .db
        .rounds_for_run_kind(&detail.run.id, "replan")
        .await
        .unwrap_or_default();
    let step_plan = order_up_controller::advisor::extract_latest_step_plan(&recon_rounds);
    let replan = order_up_controller::checkpoints::extract_latest_replan(&replan_rounds);
    let runtime_trace = state
        .db
        .run_runtime_trace(&detail.run.id)
        .await
        .ok()
        .flatten();
    let server_id = state.paseo_server_id();
    let markup = render_run_detail(
        &detail,
        &assessments,
        &checkpoints,
        &attempt_events,
        step_plan.as_ref(),
        replan.as_ref(),
        runtime_trace.as_ref(),
        log_tail_short.as_deref(),
        log_tail_full.as_deref(),
        state.paseo_url.as_deref(),
        server_id.as_deref(),
        now,
    );
    render_view(&state, &headers, &title, Some(NavItem::Orders), &[], markup).await
}

fn render_runtime_trace_panel(run_id: &str, record: &order_up_db::RunRuntimeTraceRecord) -> Markup {
    let summary = &record.trace_diff.summary;
    let json_href = format!("/api/v1/runs/{}/runtime-trace", encode_segment(run_id));
    html! {
        div class="panel" {
            div class="meta-row" {
                strong { "Runtime trace diff (spanshot)" }
                span class="mono muted small" { (&summary.test) }
                @if summary.resolved_errors > 0 {
                    span class="badge ok" { "-" (summary.resolved_errors) " error" }
                }
                @if summary.new_errors > 0 {
                    span class="badge bad" { "+" (summary.new_errors) " error" }
                }
                span class="mono muted small" {
                    (summary.before_traces) " -> " (summary.after_traces) " root(s)"
                }
                a class="small" href=(json_href) { "JSON →" }
            }
            p class="wrap" { (&summary.headline) }
            @if let Some(div) = &summary.first_divergence {
                @let at = if div.path.is_empty() { "(roots)" } else { div.path.as_str() };
                p class="mono small" {
                    strong { "First divergence: " }
                    "under " (at) " · before "
                    (div.before.as_deref().unwrap_or("(nothing)"))
                    " -> after "
                    (div.after.as_deref().unwrap_or("(nothing)"))
                }
            }
            @if !summary.top_changes.is_empty() {
                details class="station-disclosure" {
                    summary { "Show trace diff (" (summary.change_count) " change(s))" }
                    pre class="log-tail" {
                        @for line in &summary.top_changes {
                            (line) "\n"
                        }
                    }
                }
            }
        }
    }
}

struct TimelineRow<'a> {
    attempt: Option<i64>,
    stage: &'a str,
    head: Option<&'a str>,
    pr_url: Option<&'a str>,
    stamp: Option<&'a str>,
}

fn unified_timeline(detail: &RunDetail) -> Vec<TimelineRow<'_>> {
    let mut rows: Vec<TimelineRow<'_>> = Vec::new();
    let mut matched_events = vec![false; detail.delivery_events.len()];
    for tr in &detail.transitions {
        let mut head = None;
        let mut pr_url = None;
        let mut stamp = tr.stamp.as_deref();
        let exact_idx = detail
            .delivery_events
            .iter()
            .enumerate()
            .position(|(idx, ev)| {
                !matched_events[idx] && ev.attempt == tr.attempt && ev.stage == tr.stage
            })
            .or_else(|| {
                detail
                    .delivery_events
                    .iter()
                    .enumerate()
                    .position(|(idx, ev)| !matched_events[idx] && ev.stage == tr.stage)
            });
        if let Some(idx) = exact_idx {
            let ev = &detail.delivery_events[idx];
            matched_events[idx] = true;
            head = ev.head.as_deref();
            pr_url = ev.pr_url.as_deref();
            if stamp.is_none() && !ev.stamp.is_empty() {
                stamp = Some(ev.stamp.as_str());
            }
        }
        rows.push(TimelineRow {
            attempt: Some(tr.attempt),
            stage: &tr.stage,
            head,
            pr_url,
            stamp,
        });
    }
    for (idx, ev) in detail.delivery_events.iter().enumerate() {
        if !matched_events[idx] {
            rows.push(TimelineRow {
                attempt: Some(ev.attempt),
                stage: &ev.stage,
                head: ev.head.as_deref(),
                pr_url: ev.pr_url.as_deref(),
                stamp: (!ev.stamp.is_empty()).then_some(ev.stamp.as_str()),
            });
        }
    }
    rows
}

fn render_assumptions(record: &RunAssumptions) -> Markup {
    let review = &record.review;
    html! {
        section class="panel" {
            h2 { "Assumptions" }
            p class="muted small" {
                "Agents inferred these choices. They do not change owner decisions."
                @if review.reviewed_head != review.head {
                    " Carried forward from " code { (short_id(&review.reviewed_head, 12)) } "."
                }
            }
            @for (source, choices) in [
                ("Independent reviewer", &review.assumptions),
                ("Coder disclosures", &record.coder_disclosures),
            ] {
                @if !choices.is_empty() {
                    h3 { (source) }
                    @for choice in choices {
                        @let confidence = match choice.confidence {
                            Confidence::Low => "Low confidence",
                            Confidence::Medium => "Medium confidence",
                            Confidence::High => "High confidence",
                        };
                        @let reversal = match choice.reversibility {
                            Reversibility::Easy => "Easy to reverse",
                            Reversibility::Costly => "Costly to reverse",
                            Reversibility::Irreversible => "Irreversible",
                        };
                        details class="station-disclosure" {
                            summary class="wrap" {
                                (choice.decision) " · " code { (choice.file) ":" (choice.line) }
                            }
                            p class="wrap" { strong { "Reason " } (choice.basis) }
                            p class="wrap" { strong { "Impact " } (choice.impact) }
                            p class="muted small" { (confidence) " · " (reversal) }
                        }
                    }
                }
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn render_run_detail(
    detail: &RunDetail,
    assessments: &[ForecastAssessmentRow],
    checkpoints: &[order_up_db::RunCheckpointRow],
    attempt_events: &[order_up_db::AttemptEventRow],
    step_plan: Option<&order_up_controller::StepPlan>,
    replan: Option<&order_up_controller::ReplanSummary>,
    runtime_trace: Option<&order_up_db::RunRuntimeTraceRecord>,
    log_tail: Option<&str>,
    log_tail_expanded: Option<&str>,
    paseo_url: Option<&str>,
    server_id: Option<&str>,
    now: OffsetDateTime,
) -> Markup {
    let run = &detail.run;
    let run_label = format!("Run #{}", run.effective_attempt());
    let order_href = detail
        .order
        .as_ref()
        .map(|o| format!("/orders/{}", encode_segment(&o.order.id)));
    let timeline = unified_timeline(detail);

    html! {
        @if let (Some(order), Some(href)) = (&detail.order, &order_href) {
            @let order_crumb = order
                .order
                .issues
                .first()
                .map(|i| i.identifier.as_str())
                .unwrap_or(&order.order.id);
            (breadcrumbs(&[
                ("Orders", Some("/")),
                (order_crumb, Some(href.as_str())),
                (&run_label, None),
            ]))
        } @else {
            (breadcrumbs(&[("Orders", Some("/")), (&run_label, None)]))
        }

        div class="page-head" {
            div {
                div class="meta-row" {
                    @if !run.identifier.is_empty() {
                        a href=(format!("/workstreams/{}", encode_segment(&run.identifier))) {
                            (ref_badge(&run.identifier))
                        }
                    }
                    (stage_badge(&run.stage))
                    @if let Some(latest_cp) = checkpoints.first() {
                        @let badge_cls = match latest_cp.verification_status.as_str() {
                            "valid" => "badge ok",
                            "quarantined" | "invalidated" => "badge warn",
                            _ => "badge muted",
                        };
                        span class=(badge_cls) title=(latest_cp.invalidation_reason.as_deref().unwrap_or(&latest_cp.id)) {
                            "cp: " (latest_cp.storage_kind) " (" (latest_cp.verification_status) ")"
                        }
                    }
                    span class="mono muted small" title=(run.id) {
                        "attempt " (run.effective_attempt()) " · " (short_id(&run.id, 12))
                    }
                }
                h1 { (run.title) }
            }
            div class="meta-row" {
                @if let Some(agent_id) = run.agent_id.as_deref().filter(|s| !s.is_empty()) {
                    @if let Some(link) = paseo_agent_link(paseo_url, server_id, agent_id, "Open in Paseo") {
                        (link)
                    }
                }
                @if let Some(url) = &run.pr_url {
                    (pr_link(url))
                }
                @if let Some(href) = &order_href {
                    a href=(href) { "Work order →" }
                }
            }
        }

        div class="panel" {
            div class="meta-row" {
                span class="tabular" { strong { "Created: " } (relative_age(&run.created, now)) }
                span class="muted" { "·" }
                span class="tabular" { strong { "Updated: " } (relative_age(&run.updated, now)) }
                @if let Some(head) = &run.head {
                    span class="muted" { "·" }
                    span class="mono" { strong { "Head: " } (short_id(head, 12)) }
                }
                @if !run.target_id.is_empty() {
                    span class="muted" { "·" }
                    span class="mono" { strong { "Target: " } (run.target_id) }
                }
                @if !detail.shipped_environments.is_empty() {
                    @for env in &detail.shipped_environments {
                        (signal_chip(Tone::Done, &format!("live: {env}")))
                    }
                }
            }
            @if !run.summary.is_empty() {
                p class="wrap" { (run.summary) }
            }
        }

        @if let Some(verdict) = &detail.verdict {
            div class=(if verdict.passed { "banner info" } else { "banner bad" }) {
                strong {
                    @if verdict.passed { "Verification passed" } @else { "Verification failed" }
                }
                " · phase " span class="mono" { (verdict.phase) }
                @if let Some(stage) = &verdict.failed_stage {
                    " · failed stage " (ref_badge(stage))
                }
            }
        }

        @if let Some(record) = &detail.assumptions {
            (render_assumptions(record))
        }

        @if let Some(trace_rec) = runtime_trace {
            (render_runtime_trace_panel(&run.id, trace_rec))
        }

        @if let Some(tail) = log_tail {
            div class="log-panel" {
                div class="log-panel-head" {
                    strong { "Run log tail" }
                    span class="mono" { (run.id) ".log (final 22 lines)" }
                }
                pre class="log-tail log-tail-inline" { (tail) }
            }
            @if let Some(expanded) = log_tail_expanded {
                details class="station-disclosure" {
                    summary { "Show earlier log lines (last 100)" }
                    div class="log-panel" {
                        pre class="log-tail" { (expanded) }
                    }
                }
            }
        }

        h2 class="section-title" { "Logbook transitions (" (timeline.len()) ")" }
        @if timeline.is_empty() {
            div class="quiet-empty" { "No recorded stage transitions or delivery events." }
        } @else {
            div class="table-wrap" {
                table class="data" {
                    thead {
                        tr {
                            th { "Stage" }
                            th class="col-secondary" { "Attempt" }
                            th { "Head / PR" }
                            th class="col-secondary" { "UTC" }
                            th { "Age" }
                        }
                    }
                    tbody {
                        @for row in &timeline {
                            tr {
                                td class="nowrap" { (stage_badge(row.stage)) }
                                td class="mono small col-secondary tabular" {
                                    @if let Some(att) = row.attempt { "#" (att) } @else { "—" }
                                }
                                td class="small" {
                                    @if let Some(url) = row.pr_url {
                                        (pr_link(url))
                                    } @else if let Some(head) = row.head {
                                        span class="mono muted" { (short_id(head, 12)) }
                                    } @else {
                                        span class="muted" { "—" }
                                    }
                                }
                                td class="mono muted small col-secondary tabular" {
                                    @if let Some(st) = row.stamp {
                                        (format_short_utc(st))
                                    } @else { "—" }
                                }
                                td class="muted small nowrap tabular" {
                                    @if let Some(st) = row.stamp {
                                        (relative_age(st, now))
                                    } @else { "—" }
                                }
                            }
                        }
                    }
                }
            }
        }

        @if let Some(order) = &detail.order {
            @let total_stations = order.stations.len();
            @let done_stations = order
                .stations
                .iter()
                .filter(|s| s.derived.status == StationStatus::Done)
                .count();
            @let current_station = order
                .current
                .as_deref()
                .and_then(|key| order.stations.iter().find(|s| s.derived.key == key));
            h2 class="section-title" { "Linked work order" }
            div class="panel" {
                div class="row-between" {
                    div class="meta-row" {
                        @for issue in &order.order.issues {
                            (ref_badge(&issue.identifier))
                        }
                        a href=(format!("/orders/{}", encode_segment(&order.order.id))) {
                            strong { (order.order.title) }
                        }
                        span class="chip waiting" { (order.order.kind_name) " v" (order.order.kind_version) }
                        span class="muted small tabular" {
                            (done_stations) "/" (total_stations) " stations done"
                            @if let Some(cur) = current_station {
                                " · at " (cur.derived.name)
                            }
                        }
                    }
                    a class="small" href=(format!("/orders/{}", encode_segment(&order.order.id))) {
                        "Open work order →"
                    }
                }
            }
        }

        @if step_plan.is_some() || replan.is_some() {
            div class="panel" {
                h2 { "Step plan & replan" }
                @if let Some(plan) = step_plan {
                    @if !plan.summary.is_empty() {
                        p class="small" { (plan.summary) }
                    }
                    @if plan.split_recommended {
                        p class="small muted" { "Split recommended by recon (broad blast radius)." }
                    }
                    @if !plan.steps.is_empty() {
                        ol class="small" {
                            @for step in &plan.steps {
                                @let is_done = replan.is_some_and(|r| r.completed_step_ids.iter().any(|id| id == &step.id));
                                li {
                                    span class="mono" {
                                        @if is_done { "[done] " } @else { "[todo] " }
                                        "[" (step.id) "] "
                                    }
                                    (step.title)
                                    @if !step.target_files.is_empty() {
                                        span class="muted mono" { " (" (step.target_files.join(", ")) ")" }
                                    }
                                }
                            }
                        }
                    }
                }
                @if let Some(rp) = replan {
                    p class="small mono" {
                        "Replan attempt " (rp.attempt) ": "
                        (rp.completed_step_ids.len()) "/" (rp.completed_step_ids.len() + rp.remaining_step_ids.len()) " steps completed"
                        @if !rp.fence_breach_files.is_empty() {
                            " · FENCE BREACH (" (rp.fence_breach_files.len()) " file(s): " (rp.fence_breach_files.join(", ")) ")"
                        } @else if rp.scope_drift_detected {
                            " · SCOPE DRIFT (" (rp.unplanned_files.len()) " unplanned file(s): " (rp.unplanned_files.join(", ")) ")"
                        }
                    }
                    @if !rp.fence_paths.is_empty() {
                        p class="small mono muted" {
                            "Retry fence: " (rp.fence_paths.join(", "))
                        }
                    }
                    @if !rp.dead_ends.is_empty() {
                        details {
                            summary class="small muted" { "Dead ends (" (rp.dead_ends.len()) ")" }
                            ul class="small mono" {
                                @for dead in &rp.dead_ends {
                                    li { (dead) }
                                }
                            }
                        }
                    }
                }
            }
        }

        @if !checkpoints.is_empty() || !attempt_events.is_empty() {
            div class="panel" {
                h2 { "Checkpoints & recovery ledger" }
                @if !checkpoints.is_empty() {
                    div class="table-wrap" {
                        table class="data" {
                            thead {
                                tr {
                                    th { "Attempt" }
                                    th { "Trigger" }
                                    th { "Backend" }
                                    th { "Verification" }
                                    th { "Files" }
                                    th { "Detail" }
                                }
                            }
                            tbody {
                                @for cp in checkpoints {
                                    tr {
                                        td class="mono small tabular" { "att " (cp.attempt) " #" (cp.seq) }
                                        td class="mono small" { (cp.trigger) }
                                        td class="mono small" { (cp.storage_kind) }
                                        td class="mono small" { (cp.verification_status) }
                                        td class="mono small tabular" { (cp.changed_paths.len()) }
                                        td class="small muted" {
                                            @if let Some(ref reason) = cp.invalidation_reason {
                                                (reason)
                                            } @else if let Some(ref br) = cp.remote_branch {
                                                "branch: " (br)
                                            } @else if let Some(ref src) = cp.buzz_checkpoint_src {
                                                "buzz S3 (" (src) ")"
                                            } @else {
                                                (short_id(&cp.id, 12))
                                            }
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
                @if !attempt_events.is_empty() {
                    details {
                        summary class="small muted" { "Recent attempt events (" (attempt_events.len()) ")" }
                        ul class="small mono" {
                            @for ev in attempt_events.iter().rev().take(15) {
                                li {
                                    "[att " (ev.attempt) " #" (ev.seq) " " (ev.source) "/" (ev.kind) "] "
                                    (ev.summary)
                                }
                            }
                        }
                    }
                }
            }
        }

        @if !assessments.is_empty() {
            h2 class="section-title" { "Delivery forecast assessments" }
            div class="table-wrap" {
                table class="data" {
                    thead {
                        tr {
                            th { "Endpoint" }
                            th { "Cohort" }
                            th { "Scores" }
                        }
                    }
                    tbody {
                        @for row in assessments {
                            tr {
                                td class="mono small" { (row.endpoint) }
                                td class="mono small" { (row.cohort) }
                                td { (render_forecast_scores(&row.scores)) }
                            }
                        }
                    }
                }
            }
        }
    }
}

/// Renders the inline record/decision form for an open core station (`record` or `decision`).
pub fn render_station_record_form(
    order_id: &str,
    route_rev: i64,
    st: &DeskStation,
    read_only: bool,
    hx_target: &str,
) -> Markup {
    let action = format!("/orders/{}/record", encode_segment(order_id));
    let is_decision = st.derived.kind == "decision";
    html! {
        form class="action-form"
             method="post"
             action=(action)
             hx-post=(action)
             hx-target=(hx_target)
             hx-swap="outerHTML"
        {
            input type="hidden" name="station" value=(st.derived.key);
            input type="hidden" name="expected_rev" value=(route_rev);
            input type="hidden" name="entry" value="produced";
            @if is_decision {
                label class="field-group" {
                    span class="field-label" { "Choice" }
                    input type="text"
                          name="choice"
                          placeholder="e.g. approve"
                          required
                          disabled[read_only];
                }
                label class="field-group" {
                    span class="field-label" { "Options" }
                    input type="text"
                          name="options"
                          value="approve,hold,reject"
                          placeholder="Comma-separated options"
                          required
                          disabled[read_only];
                }
            }
            label class="field-group" {
                span class="field-label" { (if is_decision { "Decision reason" } else { "Evidence summary" }) }
                input type="text"
                      name="reason"
                      placeholder=(if is_decision { "Why this choice?" } else { "Summarize verified evidence" })
                      required
                      disabled[read_only];
            }
            button type="submit" class="btn primary" disabled[read_only] aria-disabled=(if read_only { "true" } else { "false" }) {
                @if is_decision { "Record decision" } @else { "Record evidence" }
            }
            @if read_only {
                span class="readonly-hint" { "Disabled in --read-only mode" }
            }
        }
    }
}

/// Renders an inline skip form for an open skippable station.
pub fn render_station_skip_form(
    order_id: &str,
    route_rev: i64,
    st: &DeskStation,
    read_only: bool,
    hx_target: &str,
) -> Markup {
    let action = format!("/orders/{}/amend", encode_segment(order_id));
    html! {
        form class="action-form"
             method="post"
             action=(action)
             hx-post=(action)
             hx-target=(hx_target)
             hx-swap="outerHTML"
        {
            input type="hidden" name="amendment" value="skip";
            input type="hidden" name="station" value=(st.derived.key);
            input type="hidden" name="expected_rev" value=(route_rev);
            label class="field-group" {
                span class="field-label" { "Skip reason" }
                input type="text"
                      name="reason"
                      placeholder="Reason to skip station"
                      required
                      disabled[read_only];
            }
            button type="submit" class="btn warn" disabled[read_only] aria-disabled=(if read_only { "true" } else { "false" }) {
                "Skip station"
            }
            @if read_only {
                span class="readonly-hint" { "Disabled in --read-only mode" }
            }
        }
    }
}

/// Renders inline Accept / Decline controls for an open kind version offer.
pub fn render_offer_controls(
    order_id: &str,
    route_rev: i64,
    offer: &DescribedOffer,
    read_only: bool,
    hx_target: &str,
) -> Markup {
    let action = format!("/orders/{}/offers/decide", encode_segment(order_id));
    let accept_disabled = read_only || offer.blocked.is_some();
    html! {
        div class="banner info" {
            strong {
                "Newer route version offered: " (offer.kind) " v" (offer.from_version) " → v" (offer.to_version)
            }
            @if let Some(summary) = &offer.summary {
                @if !summary.is_empty() {
                    p class="small muted" { (summary) }
                }
            }
            @if let Some(blocked) = &offer.blocked {
                p class="small warn" { "Blocked: " (blocked) }
            }
            form class="action-form"
                 method="post"
                 action=(action)
                 hx-post=(action)
                 hx-target=(hx_target)
                 hx-swap="outerHTML"
            {
                input type="hidden" name="version" value=(offer.to_version);
                input type="hidden" name="expected_rev" value=(route_rev);
                label class="field-group" {
                    span class="field-label" { "Offer decision reason" }
                    input type="text"
                          name="reason"
                          placeholder="Reason for accepting or declining offer"
                          required
                          disabled[read_only];
                }
                button type="submit"
                       name="decision"
                       value="accept"
                       class="btn primary"
                       disabled[accept_disabled]
                       aria-disabled=(if accept_disabled { "true" } else { "false" })
                {
                    "Accept v" (offer.to_version)
                }
                button type="submit"
                       name="decision"
                       value="decline"
                       class="btn warn"
                       disabled[read_only]
                       aria-disabled=(if read_only { "true" } else { "false" })
                {
                    "Decline"
                }
                @if read_only {
                    span class="readonly-hint" { "Disabled in --read-only mode" }
                }
            }
        }
    }
}

/// Renders an Abandon Split control for a waiting or refused split receipt.
pub fn render_split_abandon_control(
    order_id: &str,
    route_rev: i64,
    read_only: bool,
    hx_target: &str,
) -> Markup {
    let action = format!("/orders/{}/amend", encode_segment(order_id));
    html! {
        form class="action-form"
             method="post"
             action=(action)
             hx-post=(action)
             hx-target=(hx_target)
             hx-swap="outerHTML"
        {
            input type="hidden" name="amendment" value="abandon_split";
            input type="hidden" name="expected_rev" value=(route_rev);
            label class="field-group" {
                span class="field-label" { "Abandon reason" }
                input type="text"
                      name="reason"
                      placeholder="Reason to abandon split"
                      required
                      disabled[read_only];
            }
            button type="submit" class="btn bad" disabled[read_only] aria-disabled=(if read_only { "true" } else { "false" }) {
                "Abandon split"
            }
            @if read_only {
                span class="readonly-hint" { "Disabled in --read-only mode" }
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn render_order_detail(
    detail: &OrderDetail,
    linked_run: Option<&RunRow>,
    assessments: &[ForecastAssessmentRow],
    read_only: bool,
    notice: Option<&str>,
    paseo_url: Option<&str>,
    server_id: Option<&str>,
    now: OffsetDateTime,
) -> Markup {
    let order = &detail.order;
    let primary_issue = order.issues.first().map(|i| i.identifier.as_str());
    let crumb_label = primary_issue.unwrap_or(&order.id);
    html! {
        div id="order-detail-body" {
            (breadcrumbs(&[("Orders", Some("/")), (crumb_label, None)]))
            div id="write-feedback" role="status" aria-live="polite" {}
            @if read_only {
                div class="banner" {
                    strong { "Read-only mode: " }
                    "order controls are preview-only and disabled until order up runs with --read-write."
                }
            }
            @if let Some(msg) = notice {
                div class="banner info" {
                    strong { "Recorded: " } (msg)
                }
            }
            div class="panel" {
                div class="row-between" {
                    div {
                        div class="meta-row" {
                            @for issue in &order.issues {
                                a href=(format!("/workstreams/{}", encode_segment(&issue.identifier))) {
                                    (ref_badge(&issue.identifier))
                                }
                            }
                            (stage_badge(order.state.as_str()))
                            span class="chip waiting" { (order.kind_name) " v" (order.kind_version) }
                            span class="mono muted small" { (order.target) " · rev " (order.route_rev) }
                            span class="mono muted small" title=(order.id) { "order " (short_id(&order.id, 14)) }
                        }
                        h1 class="order-title" { (order.title) }
                        div class="meta-row small" {
                            span class="tabular" { "Created " (relative_age(&order.created, now)) }
                            span class="muted" { "·" }
                            span class="tabular" { "Updated " (relative_age(&order.updated, now)) }
                        }
                    }
                    div class="meta-row" {
                        @if let Some(run) = &detail.run {
                            a href=(format!("/runs/{}", encode_segment(&run.id))) {
                                "Latest run (" (human_stage_label(&run.stage))
                                @if let Some(rr) = linked_run {
                                    " · " (relative_age(&rr.updated, now))
                                }
                                ") →"
                            }
                        }
                        @if let Some(agent_id) = linked_run.and_then(|r| r.agent_id.as_deref()).filter(|s| !s.is_empty()) {
                            @if let Some(link) = paseo_agent_link(paseo_url, server_id, agent_id, "Open in Paseo") {
                                (link)
                            }
                        }
                    }
                }
                @if let Some(held) = &detail.held {
                    div class="banner" {
                        strong { "Held: " } (held)
                    }
                }
                @if let Some(offer) = &detail.offer {
                    (render_offer_controls(&order.id, order.route_rev, offer, read_only, "#order-detail-body"))
                }
            }

            h2 class="section-title" { "Stations (" (detail.stations.len()) ")" }
            div class="station-list" {
                @for st in &detail.stations {
                    @let cls = match st.derived.status {
                        StationStatus::Done => "done",
                        StationStatus::Active => "active",
                        StationStatus::Stopped => "stopped",
                        StationStatus::Skipped => "skipped",
                        StationStatus::Pending => "pending",
                    };
                    @let is_current = detail.current.as_deref() == Some(st.derived.key.as_str());
                    @let show_skip = st.skip.as_ref().is_some_and(|s| s.allowed)
                        && detail.held.is_none()
                        && (is_current
                            || matches!(
                                st.derived.status,
                                StationStatus::Active | StationStatus::Stopped
                            ));
                    div class=(format!("station-row {cls}")) {
                        div class="row-between" {
                            div class="meta-row" {
                                strong title=(format!("{} ({})", st.derived.key, st.derived.kind)) { (st.derived.name) }
                                (signal_chip(Tone::from_state(cls), cls))
                                @if is_current {
                                    span class="chip moving" { "current" }
                                }
                                @if !st.planned {
                                    span class="chip waiting" { "added" }
                                }
                            }
                            span class="muted small" { "decider: " (st.derived.decider) }
                        }
                        @if st.derived.status == StationStatus::Stopped {
                            div class="meta-row small" {
                                @if let Some(rr) = linked_run {
                                    @if !rr.summary.is_empty() {
                                        span class="wrap" { (rr.summary) }
                                    } @else if let Some(reason) = &st.derived.reason {
                                        span class="muted wrap" { (reason) }
                                    }
                                    span class="muted tabular" { "stopped " (relative_age(&rr.updated, now)) }
                                } @else if let Some(reason) = &st.derived.reason {
                                    @if !reason.is_empty() {
                                        span class="muted wrap" { (reason) }
                                    }
                                }
                                @if let Some(run) = &detail.run {
                                    a href=(format!("/runs/{}", encode_segment(&run.id))) {
                                        "Inspect failed run & log →"
                                    }
                                }
                            }
                        } @else if let Some(reason) = &st.derived.reason {
                            @if !reason.is_empty() {
                                div class="meta-row small" {
                                    span class="muted wrap" { (reason) }
                                }
                            }
                        }
                        @if !st.derived.evidence.is_empty() {
                            div class="meta-row small" {
                                @for ev in &st.derived.evidence {
                                    span class="ref-badge" {
                                        (ev.entry) " by " (ev.actor) " (" (relative_age(&ev.at, now)) ")"
                                    }
                                }
                            }
                        }
                        @if st.record.as_ref().is_some_and(|r| r.allowed) {
                            (render_station_record_form(&order.id, order.route_rev, st, read_only, "#order-detail-body"))
                        }
                        @if show_skip {
                            details class="station-disclosure" {
                                summary { "Skip station" }
                                (render_station_skip_form(&order.id, order.route_rev, st, read_only, "#order-detail-body"))
                            }
                        }
                    }
                }
            }

            @if detail.amendments.is_empty() && detail.soft_rules.is_empty() {
                p class="muted small" {
                    "Route matches initial kind definition · 0 amendments · 0 controller records."
                }
            } @else {
                div class="two-col" {
                    @if !detail.amendments.is_empty() {
                        div {
                            h2 class="section-title" { "Amendments (" (detail.amendments.len()) ")" }
                            div class="table-wrap" {
                                table class="data" {
                                    thead {
                                        tr {
                                            th { "Rev" }
                                            th { "Change" }
                                            th { "Actor" }
                                            th { "When" }
                                        }
                                    }
                                    tbody {
                                        @for a in &detail.amendments {
                                            tr {
                                                td class="mono small tabular" {
                                                    "r" (a.from_rev)
                                                    @if let Some(to) = a.to_rev { "→r" (to) }
                                                }
                                                td class="small" {
                                                    strong { (a.summary) }
                                                    @if !a.reason.is_empty() {
                                                        div class="muted" { (a.reason) }
                                                    }
                                                }
                                                td class="mono small" { (a.actor) }
                                                td class="muted small tabular" { (relative_age(&a.at, now)) }
                                            }
                                        }
                                    }
                                }
                            }
                        }
                    }

                    @if !detail.soft_rules.is_empty() {
                        div {
                            h2 class="section-title" { "Head Chef records (" (detail.soft_rules.len()) ")" }
                            div class="table-wrap" {
                                table class="data" {
                                    thead {
                                        tr {
                                            th { "Station" }
                                            th { "Entry" }
                                            th { "Reason" }
                                        }
                                    }
                                    tbody {
                                        @for sr in &detail.soft_rules {
                                            tr {
                                                td class="small" { strong { (sr.name) } }
                                                td { (stage_badge(&sr.entry)) }
                                                td class="small muted wrap" { (sr.reason) }
                                            }
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            }

        @if !detail.splits.is_empty() {
            h2 class="section-title" { "Linked splits (" (detail.splits.len()) ")" }
            div class="table-wrap" {
                table class="data" {
                    thead {
                        tr {
                            th { "Status" }
                            th { "Title" }
                            th { "Ticket / Child" }
                            th { "Updated" }
                        }
                    }
                    tbody {
                        @for sp in &detail.splits {
                            tr {
                                td { (stage_badge(&sp.status)) }
                                td class="small" { (sp.title.as_deref().unwrap_or("—")) }
                                td class="mono small" {
                                    @if let Some(child) = &sp.child {
                                        a href=(format!("/orders/{}", encode_segment(child))) { (short_id(child, 14)) }
                                    } @else if let Some(issue) = &sp.issue {
                                        (issue)
                                    } @else { "waiting" }
                                }
                                td class="muted small" {
                                    (relative_age(&sp.updated, now))
                                    @if sp.abandon {
                                        (render_split_abandon_control(&order.id, order.route_rev, read_only, "#order-detail-body"))
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }

        @if !assessments.is_empty() {
            h2 class="section-title" { "Delivery forecast assessments" }
            div class="table-wrap" {
                table class="data" {
                    thead {
                        tr {
                            th { "Endpoint" }
                            th { "Cohort" }
                            th { "Scores" }
                        }
                    }
                    tbody {
                        @for row in assessments {
                            tr {
                                td class="mono small" { (row.endpoint) }
                                td class="mono small" { (row.cohort) }
                                td { (render_forecast_scores(&row.scores)) }
                            }
                        }
                    }
                }
            }
        }
        }
    }
}
