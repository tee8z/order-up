//! Composed `builder-board` routes at `/builder/` — zero duplication of `crates/builder-board`.

use axum::extract::{Query, State};
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::{IntoResponse, Redirect, Response};
use maud::{html, Markup};
use order_up_board::board::Board;
use order_up_core::evals::FastRunsResponse;
use order_up_core::land_queue::LandQueueEntry;
use order_up_webkit::components::{
    pr_link, ref_badge, relative_age, signal_chip, stage_badge, Tone,
};
use order_up_webkit::{NavItem, BOARD_CSS_URL};
use time::OffsetDateTime;
use uuid::Uuid;

use crate::actor::Actor;
use crate::pages::{encode_segment, render_fragment_with_topbar, render_view};
use crate::state::AppState;

/// `GET /builder` -> permanent-ish redirect to `/builder/` so relative `hx-get="board"` resolves to `/builder/board`.
pub async fn redirect_slash(_actor: Actor) -> Redirect {
    Redirect::temporary("/builder/")
}

fn render_builder_ops_footer(
    land_entries: &[LandQueueEntry],
    runs: Option<&FastRunsResponse>,
    now: OffsetDateTime,
) -> Markup {
    let visible_land: Vec<&LandQueueEntry> = land_entries
        .iter()
        .filter(|e| {
            e.state.is_active() || e.state == order_up_core::land_queue::LandQueueState::Dequeued
        })
        .take(10)
        .collect();
    html! {
        @if !visible_land.is_empty() {
            section class="panel section" {
                h2 { "The Pass (" (visible_land.len()) ")" }
                div class="grid-cards single" {
                    @for entry in &visible_land {
                        article class=(if entry.state.is_active() { "item-card moving" } else { "item-card stopped" }) {
                            div class="row-between" {
                                div class="meta-row" {
                                    (signal_chip(
                                        if entry.state.is_active() { Tone::Moving } else { Tone::Stopped },
                                        entry.state.as_str()
                                    ))
                                    @if entry.pr_url.starts_with("https://github.com/") {
                                        (pr_link(&entry.pr_url))
                                    } @else {
                                        span class="mono" { (entry.repository) "#" (entry.pr_number) }
                                    }
                                    span class="mono muted small" { (entry.branch) " → " (entry.base_branch) }
                                    @if let Some(parent) = entry.depends_on_pr {
                                        (ref_badge(&format!("after #{parent}")))
                                    }
                                }
                                span class="muted small" { (relative_age(&entry.updated_at, now)) }
                            }
                            @if !entry.reason.is_empty() {
                                p class="muted small" { (entry.reason) }
                            }
                            @if let Some(card) = &entry.failure_card {
                                div class="small mono" {
                                    @for line in card.render_lines() {
                                        div { (line) }
                                    }
                                    @if !card.tail.is_empty() {
                                        details {
                                            summary { "Failure log tail" }
                                            pre class="log-tail" { (card.tail) }
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }

        @if let Some(fast) = runs {
            @if !fast.runs.is_empty() {
                section class="panel section" {
                    div class="row-between" {
                        h2 { "Managed runs (" (fast.active_runs) " active · " (fast.total_runs) " total)" }
                        a href="/workstreams" { "All workstreams →" }
                    }
                    div class="table-wrap" {
                        table class="data" {
                            thead {
                                tr {
                                    th { "Stage" }
                                    th { "Ticket · Run" }
                                    th { "Models" }
                                    th { "Telemetry" }
                                    th { "Updated" }
                                }
                            }
                            tbody {
                                @for run in fast.runs.iter().take(15) {
                                    tr {
                                        td { (stage_badge(&run.stage)) }
                                        td {
                                            a href=(format!("/runs/{}", encode_segment(&run.id))) {
                                                (ref_badge(&run.identifier)) " " strong { (run.title) }
                                            }
                                            br;
                                            span class="muted small" {
                                                (run.target_id) " · "
                                                @if run.fix_round > 0 { (run.attempt_label) }
                                                @else if run.attempt_label.is_empty() { "attempt " (run.attempt) } @else { "attempt " (run.attempt_label) }
                                                @if let Some(pr) = &run.pr_url { " · " (pr_link(pr)) }
                                            }
                                        }
                                        td class="mono small" {
                                            @if let Some(cp) = &run.coder_provider {
                                                "Line Cook: " (cp)
                                                @if let Some(cm) = &run.coder_model { " · " (cm) }
                                            }
                                            @if let Some(rp) = &run.reviewer_provider {
                                                br;
                                                "Sous Chef: " (rp)
                                                @if let Some(rm) = &run.reviewer_model { " · " (rm) }
                                            }
                                        }
                                        td class="small" {
                                            @if run.advisor_rounds > 0 {
                                                (ref_badge(&format!("Advisor ×{}", run.advisor_rounds))) " "
                                            }
                                            @if run.recon_rounds > 0 {
                                                (ref_badge(&format!("Recon ×{}", run.recon_rounds))) " "
                                            }
                                            @if run.lessons_count > 0 {
                                                (ref_badge(&format!("{} lesson(s)", run.lessons_count)))
                                            }
                                            @if run.advisor_rounds == 0 && run.recon_rounds == 0 && run.lessons_count == 0 {
                                                span class="muted" { "—" }
                                            }
                                        }
                                        td class="nowrap muted small" { (relative_age(&run.updated, now)) }
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
    }
}

/// `GET /builder/` — embeds `order_up_board::render::fragment_embedded` inside the unified order up navigation shell.
pub async fn page(_actor: Actor, State(state): State<AppState>, headers: HeaderMap) -> Response {
    let now = state.now();
    let (board, land_res, runs_res) = tokio::join!(
        state.order_up_board(),
        state.db.list_land_queue(None, None, None, false, 20),
        state.db.recent_runs_fast(15, None, now),
    );
    let land_entries = land_res.unwrap_or_default();
    let runs = runs_res.ok();
    let body = html! {
        div class="builder-embed" {
            (order_up_board::render::fragment_embedded(&board))
        }
        (crate::timeline::panel(state.fleet.is_some()))
        (render_builder_ops_footer(&land_entries, runs.as_ref(), now))
    };
    render_view(
        &state,
        &headers,
        "Builder board",
        Some(NavItem::Builder),
        &[BOARD_CSS_URL],
        body,
    )
    .await
}

/// `GET /builder/board` — htmx polled fragment served directly from `order_up_board::render::fragment_embedded`
/// with out-of-band topbar count updates so navigation badges stay fresh.
pub async fn fragment(_actor: Actor, State(state): State<AppState>) -> Response {
    let board = state.order_up_board().await;
    render_fragment_with_topbar(
        &state,
        NavItem::Builder,
        order_up_board::render::fragment_embedded(&board),
    )
    .await
}

#[derive(Default, serde::Deserialize)]
pub struct BuilderPage {
    #[serde(default)]
    pub offset: u32,
}

// Reserve space for the UUID, event name, field separators and final blank line.
// Keep headroom for the plugin's normalized defaults and subscription envelope.
const MAX_PAYLOAD: usize = 256 * 1024 - 4096;

pub(crate) fn encode(mut board: Board) -> (Uuid, String) {
    let fp = order_up_board::web::board_fingerprint(&board);
    let cursor = Uuid::new_v5(&Uuid::NAMESPACE_URL, &fp);
    loop {
        let body = serde_json::to_string(&board).expect("serializable Builder snapshot");
        if body.len() <= MAX_PAYLOAD {
            return (cursor, body);
        }
        if let Some(remote) = &mut board.remote {
            if remote.workers.pop().is_some() {
                remote.omitted += 1;
                continue;
            }
        }
        // A pathological local ledger or old unbounded metadata must not break
        // transport limits. Retain the global counts and mark missing detail.
        let mut counts = serde_json::json!({
            "running_count": board.running_count,
            "waiting_count": board.waiting_count,
            "coding_count": board.coding_count,
            "details_omitted": true,
        });
        if let Some(mut remote) = board.remote {
            remote.capacity.scope = None;
            counts["remote"] = serde_json::json!(remote);
        }
        return (cursor, counts.to_string());
    }
}

/// `GET /builder/api/board.json`. The live stream always follows the first page.
pub async fn json(
    _actor: Actor,
    State(state): State<AppState>,
    Query(page): Query<BuilderPage>,
) -> Response {
    let (_, payload) = encode(state.builder_page(page.offset).await);
    (
        StatusCode::OK,
        [
            (header::CACHE_CONTROL, "no-store"),
            (header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
            (header::CONTENT_TYPE, "application/json"),
        ],
        payload,
    )
        .into_response()
}

#[cfg(test)]
mod tests {
    use super::*;
    use order_up_board::{board, source::Host};
    use order_up_core::builder::RemoteBuilder;

    #[test]
    fn oversized_metadata_preserves_coverage_and_global_counts() {
        let mut board = board::build(
            &Default::default(),
            &[],
            &Default::default(),
            Host {
                cores: 0,
                mem_total_gb: 0,
            },
            0,
            0.0,
        );
        board.running_count = 4000;
        board.next_wait_summary = Some("猫".repeat(90_000));
        board.remote = Some(RemoteBuilder {
            total: 4000,
            running: 4000,
            omitted: 4000,
            ..Default::default()
        });
        let (_, body) = encode(board);
        assert!(body.len() <= MAX_PAYLOAD);
        let value: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!(value["running_count"], 4000);
        assert_eq!(value["details_omitted"], true);
        assert_eq!(value["remote"]["coverage"], "missing");
        assert_eq!(value["remote"]["omitted"], 4000);
    }
}
