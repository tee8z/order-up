//! Bounded, owner-only history shared by Builder and Health. The Fleet
//! component uses a separate endpoint and never receives the local ledger.
use crate::{actor::Actor, pages::encode_segment, state::AppState};
use axum::{
    extract::{Query, State},
    http::{header, StatusCode},
    response::{IntoResponse, Response},
    Json,
};
use maud::{html, Markup};
use order_up_board::{health::gate_history, source, units::Units};
use order_up_db::timeline::{self, Span};
use serde::{Deserialize, Serialize};
use std::path::Path;

const DAY: i64 = 86_400_000;
const LIMIT: usize = 100;
// Cursors below this value address SQLite. The remaining cursors select
// standalone slot history, so remote pages never scan the filesystem.
const SLOT_CURSOR: u32 = 1_000_000;

pub(crate) fn panel(fleet: bool) -> Markup {
    html! {
        section data-repository-timeline="/api/v1/timeline" aria-label="Repository timeline" {}
        @if fleet {
            details class="panel section" {
                summary { "Fleet timeline" }
                section data-repository-timeline="/api/v1/fleet/timeline" aria-label="Fleet timeline" {}
            }
        }
    }
}

#[derive(Deserialize)]
pub(crate) struct Window {
    from_ms: i64,
    to_ms: i64,
    repo: Option<String>,
    #[serde(default)]
    offset: u32,
}

impl Window {
    fn valid(&self) -> bool {
        self.from_ms >= 0
            && self.to_ms > self.from_ms
            && self.to_ms - self.from_ms <= 31 * DAY
            && self.to_ms <= i64::MAX / 1_000_000
            && self.offset < 2 * SLOT_CURSOR
            && self
                .repo
                .as_deref()
                .is_none_or(|s| !s.trim().is_empty() && s.len() <= 512)
    }
}

#[derive(Serialize)]
struct Row {
    #[serde(flatten)]
    span: Span,
    slot_evidence: bool,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    failed_tests: Vec<String>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    hung_tests: Vec<String>,
}

impl Row {
    fn new(mut span: Span) -> Self {
        if let Some(id) = span
            .run_id
            .as_deref()
            .filter(|id| !id.is_empty() && *id != "." && *id != "..")
        {
            span.run_url = Some(format!("/runs/{}", encode_segment(id)));
        }
        Self {
            span,
            slot_evidence: false,
            failed_tests: Vec::new(),
            hung_tests: Vec::new(),
        }
    }
}

#[derive(Serialize)]
struct Source {
    name: &'static str,
    status: &'static str,
}

#[derive(Serialize)]
struct Page {
    now_ms: i64,
    spans: Vec<Row>,
    next_offset: Option<u32>,
    sources: Vec<Source>,
    fleet: bool,
}

fn ms(seconds: f64) -> i64 {
    (seconds * 1000.0).round() as i64
}

fn bounded(s: &str) -> String {
    s.chars().take(256).collect()
}

fn slots(home: &Path, window: &Window, now: i64, offset: usize) -> (Vec<Row>, Source) {
    // Read an extra UTC day for gates crossing the left boundary. Respect
    // the board's eight-file cap and disclose unavailable older coverage.
    let needed = now.div_euclid(DAY) - window.from_ms.div_euclid(DAY) + 2;
    let days = needed.clamp(1, 8) as usize;
    let events = source::read_events_days(home, now as f64 / 1000.0, days);
    let ledger = source::read_ledger(home);
    let status = if events.is_empty() {
        "missing"
    } else if needed > 8 {
        "partial"
    } else {
        "ok"
    };
    let mut rows = Vec::new();
    let mut skip = offset;
    for (index, obs) in gate_history(
        &events,
        &ledger,
        window.from_ms as f64 / 1000.0,
        now as f64 / 1000.0,
    )
    .into_iter()
    .enumerate()
    {
        let queued = obs.queued;
        let repo = queued.project.as_deref().unwrap_or("unknown project");
        if window.repo.as_deref().is_some_and(|r| r != repo) {
            continue;
        }
        let admitted = obs.admitted_at.map(ms);
        let end = obs.end.map(|e| ms(e.at));
        for (kind, start_ms, end_ms) in [
            ("queue", Some(ms(queued.at)), admitted.or(end)),
            ("verify", admitted, end),
        ] {
            let Some(start_ms) = start_ms else { continue };
            if start_ms > window.to_ms.min(now)
                || end_ms.is_some_and(|t| t < window.from_ms || t < start_ms)
            {
                continue;
            }
            if skip > 0 {
                skip -= 1;
                continue;
            }
            let slot = if obs.lane == "exclusive" {
                "Exclusive".to_string()
            } else {
                format!("Shared {}", obs.slot + 1)
            };
            let mut row = Row::new(Span {
                id: format!("gate-{}-{index}-{kind}", ms(queued.at)),
                repo: bounded(repo),
                kind: kind.into(),
                runtime: "local".into(),
                start_ms,
                end_ms,
                observed_ms: end_ms.unwrap_or(now),
                slot: Some(slot),
                agent: queued.paseo_agent.as_deref().map(bounded),
                run_id: queued.order_up_run.as_deref().map(bounded),
                gate: queued.label.as_deref().map(bounded),
                queue_reason: obs.wait_reason.map(bounded),
                end_reason: end_ms.map(|_| {
                    if kind == "queue" && admitted.is_some() {
                        "admitted"
                    } else {
                        obs.outcome
                    }
                    .to_owned()
                }),
                ..Default::default()
            });
            row.slot_evidence = true;
            if let (Some(event), "verify") = (obs.end, kind) {
                row.failed_tests = event
                    .failed_tests
                    .iter()
                    .take(8)
                    .map(|t| bounded(t))
                    .collect();
                row.hung_tests = event
                    .hung_tests
                    .iter()
                    .take(8)
                    .map(|t| bounded(t))
                    .collect();
            }
            rows.push(row);
            if rows.len() > LIMIT {
                break;
            }
        }
        if rows.len() > LIMIT {
            break;
        }
    }
    (
        rows,
        Source {
            name: "Local slots",
            status,
        },
    )
}

pub(crate) async fn page(
    _actor: Actor,
    State(state): State<AppState>,
    Query(window): Query<Window>,
) -> Response {
    let local = !matches!(state.builder.units, Units::Remote);
    if !window.valid() || (!local && window.offset >= SLOT_CURSOR) {
        return (StatusCode::BAD_REQUEST, "Invalid timeline window or offset").into_response();
    }
    let now_ms = (state.now().unix_timestamp_nanos() / 1_000_000) as i64;
    let offset = window.offset;
    let mut page = Page {
        now_ms,
        spans: Vec::new(),
        next_offset: None,
        sources: Vec::new(),
        fleet: false,
    };
    if offset < SLOT_CURSOR {
        match timeline::page(
            state.db.readers(),
            window.from_ms,
            window.to_ms,
            now_ms,
            window.repo.as_deref(),
            offset,
        )
        .await
        {
            Ok(rows) => {
                let status = if rows.is_empty() { "empty" } else { "ok" };
                page.sources.push(Source {
                    name: "Execution history",
                    status,
                });
                page.spans = rows.into_iter().map(Row::new).collect();
            }
            Err(_) => page.sources.push(Source {
                name: "Execution history",
                status: "unavailable",
            }),
        }
    }
    if page.spans.len() > LIMIT {
        page.next_offset = Some(offset + LIMIT as u32);
    } else if local {
        let home = state.builder.home.clone();
        let skip = offset.saturating_sub(SLOT_CURSOR);
        match tokio::task::spawn_blocking(move || slots(&home, &window, now_ms, skip as usize))
            .await
        {
            Ok((rows, source)) => {
                page.sources.push(source);
                let available = LIMIT - page.spans.len();
                if rows.len() > available {
                    page.next_offset = Some(SLOT_CURSOR + skip + available as u32);
                }
                page.spans.extend(rows);
            }
            Err(_) => page.sources.push(Source {
                name: "Local slots",
                status: "unavailable",
            }),
        }
    }
    page.spans.truncate(LIMIT);
    ([(header::CACHE_CONTROL, "no-store")], Json(page)).into_response()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn local_gate_starting_before_midnight_survives_a_window_on_the_next_day() {
        let root = tempfile::tempdir().unwrap();
        let history = root.path().join(source::HISTORY_DIR);
        std::fs::create_dir_all(&history).unwrap();
        std::fs::write(
            history.join("1970-01-01.jsonl"),
            r#"{"event":"queued","owner":"a","project":"org/app","at":86340}
{"event":"admitted","owner":"a","at":86370}"#,
        )
        .unwrap();
        std::fs::write(
            history.join("1970-01-02.jsonl"),
            r#"{"event":"finished","owner":"a","at":87000,"exit":0}"#,
        )
        .unwrap();
        let mut window = Window {
            from_ms: DAY + 300_000,
            to_ms: DAY + 480_000,
            repo: None,
            offset: 0,
        };
        let (rows, status) = slots(root.path(), &window, 2 * DAY + 60_000, 0);
        assert_eq!(status.status, "ok");
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].span.start_ms, DAY - 30_000);
        assert_eq!(rows[0].span.end_ms, Some(DAY + 600_000));
        window.from_ms = DAY;
        assert_eq!(slots(root.path(), &window, 8 * DAY, 0).1.status, "partial");
    }
}
