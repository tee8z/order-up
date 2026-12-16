//! Maud + htmx HTML pages, order decision controls, and embedded static assets.

pub mod builder;
pub mod calls;
pub mod evals;
pub mod flow;
pub mod git_queue;
pub mod health;
pub mod order;
pub mod orders;
pub mod providers;
pub mod signals;
pub mod workstreams;

use axum::http::{header, HeaderMap, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use maud::{html, Markup};
use order_up_webkit::components::error_panel;
use order_up_webkit::{
    is_hx_request, page_shell, topbar_oob, NavItem, ShellOptions, CSP, CSP_READ_WRITE, HTMX_JS,
    LIVE_SSE_JS, ORDER_UP_CSS,
};
use percent_encoding::{utf8_percent_encode, NON_ALPHANUMERIC};
use serde_json::Value;

use crate::state::AppState;

/// Attaches strict security and caching headers to every HTML response.
pub fn guarded_html(status: StatusCode, markup: Markup) -> Response {
    guarded_html_mode(status, markup, true)
}

/// Attaches strict security and caching headers matching the server's read-only/read-write mode.
pub fn guarded_html_mode(status: StatusCode, markup: Markup, read_only: bool) -> Response {
    let mut response = (status, markup).into_response();
    let headers = response.headers_mut();
    headers.insert(
        header::CONTENT_SECURITY_POLICY,
        HeaderValue::from_static(if read_only { CSP } else { CSP_READ_WRITE }),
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

/// Renders either the bare fragment (when `HX-Request: true`) or the full page shell.
pub async fn render_view(
    state: &AppState,
    headers: &HeaderMap,
    title: &str,
    active: Option<NavItem>,
    extra_stylesheets: &[&str],
    fragment: Markup,
) -> Response {
    let read_only = state.is_read_only();
    if is_hx_request(headers) {
        return guarded_html_mode(StatusCode::OK, fragment, read_only);
    }
    let counts = state.nav_counts().await;
    let page = page_shell(
        &ShellOptions {
            title,
            active,
            counts: &counts,
            paseo_url: state.paseo_url.as_deref(),
            extra_stylesheets,
            read_only,
        },
        fragment,
    );
    guarded_html_mode(StatusCode::OK, page, read_only)
}

/// Renders an error response cleanly inside the order up page shell (or fragment for htmx).
pub async fn render_error(
    state: &AppState,
    headers: &HeaderMap,
    status: StatusCode,
    heading: &str,
    detail: &str,
) -> Response {
    let read_only = state.is_read_only();
    let body = error_panel(status.as_u16(), heading, detail);
    if is_hx_request(headers) {
        return guarded_html_mode(status, body, read_only);
    }
    let counts = state.nav_counts().await;
    let page = page_shell(
        &ShellOptions {
            title: heading,
            active: None,
            counts: &counts,
            paseo_url: state.paseo_url.as_deref(),
            extra_stylesheets: &[],
            read_only,
        },
        body,
    );
    guarded_html_mode(status, page, read_only)
}

/// Renders an htmx fragment together with out-of-band topbar count/status updates.
pub async fn render_fragment_with_topbar(
    state: &AppState,
    active: NavItem,
    fragment: Markup,
) -> Response {
    let read_only = state.is_read_only();
    let counts = state.nav_counts().await;
    let body = html! {
        (fragment)
        (topbar_oob(Some(active), &counts))
    };
    guarded_html_mode(StatusCode::OK, body, read_only)
}

/// Renders structured forecast score key/values with collapsible raw JSON instead of raw dumps.
pub fn render_forecast_scores(scores: &Value) -> Markup {
    let Some(map) = scores.as_object() else {
        return html! { span class="mono small wrap" { (scores.to_string()) } };
    };
    if map.is_empty() {
        return html! { span class="muted small" { "—" } };
    }
    let mut pairs: Vec<(&String, String)> = map
        .iter()
        .filter_map(|(k, v)| match v {
            Value::Null => None,
            Value::Bool(b) => Some((k, b.to_string())),
            Value::Number(n) => Some((
                k,
                n.as_f64()
                    .map(|f| {
                        if (f - f.round()).abs() < 0.005 {
                            format!("{:.0}", f.round())
                        } else {
                            format!("{f:.2}")
                        }
                    })
                    .unwrap_or_else(|| n.to_string()),
            )),
            Value::String(s) => Some((k, s.clone())),
            _ => None,
        })
        .collect();
    pairs.sort_by(|a, b| a.0.cmp(b.0));
    html! {
        div class="meta-row small" {
            @for (k, v) in pairs.iter().take(6) {
                span class="ref-badge mono" { (k) ": " (v) }
            }
            @if pairs.len() > 6 || pairs.len() < map.len() {
                details class="small" {
                    summary class="muted" { "Raw JSON" }
                    pre class="log-tail" { (scores.to_string()) }
                }
            }
        }
    }
}

/// Percent-encodes one URL path or query component safely.
pub fn encode_segment(raw: &str) -> String {
    utf8_percent_encode(raw, NON_ALPHANUMERIC).to_string()
}

pub async fn order_up_css() -> Response {
    asset("text/css; charset=utf-8", ORDER_UP_CSS)
}

pub async fn board_css() -> Response {
    asset("text/css; charset=utf-8", order_up_board::web::CSS)
}

pub async fn htmx_js() -> Response {
    asset("text/javascript; charset=utf-8", HTMX_JS)
}

pub async fn timeline_js() -> Response {
    asset(
        "text/javascript; charset=utf-8",
        order_up_webkit::TIMELINE_JS,
    )
}

pub async fn timeline_css() -> Response {
    asset("text/css; charset=utf-8", order_up_webkit::TIMELINE_CSS)
}

pub async fn live_sse_js() -> Response {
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
