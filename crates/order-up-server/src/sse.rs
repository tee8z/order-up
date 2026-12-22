//! Real-time Server-Sent Events (`/builder/events` and `/events/*`) for live order up screens.
//!
//! Each stream is bounded by `AppState::try_acquire_sse_permit()`, reacts instantaneously to
//! committed SQLite writes via `AppState::subscribe_live()` plus periodic snapshot polling,
//! diff-gates unchanged snapshots to avoid DOM churn, and emits `X-Accel-Buffering: no`.

use std::convert::Infallible;
use std::future::Future;
use std::time::Duration;

use axum::extract::{Query, State};
use axum::http::{header, HeaderValue, StatusCode};
use axum::response::sse::{Event as SseEvent, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use order_up_board::board::Board;
use order_up_webkit::{
    combine_fragment_digest, hash_clock_masked_fragment, sha256_bytes, topbar_oob, NavItem,
};
use serde::Serialize;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;

use crate::actor::Actor;
use crate::pages::flow::FlowPageQuery;
use crate::pages::workstreams::WorkstreamsQuery;
use crate::state::AppState;

enum FragmentFingerprint {
    ClockMaskedHtml,
    Prehashed([u8; 32]),
}

struct RenderedFragment {
    html: String,
    fp: FragmentFingerprint,
    board: Option<Board>,
}

impl RenderedFragment {
    fn clock_masked(html: String) -> Self {
        Self {
            html,
            fp: FragmentFingerprint::ClockMaskedHtml,
            board: None,
        }
    }
}

#[derive(Serialize)]
struct FragmentPayload<'a> {
    html: &'a str,
    oob: &'a str,
}

#[derive(Serialize)]
struct ThreadRunsPayload<'a, T> {
    runs: &'a [T],
}

/// `GET /builder/events` — real-time SSE stream for the embedded Builder floor + live topbar.
pub async fn builder_events(_actor: Actor, State(state): State<AppState>) -> Response {
    stream_fragments(
        state,
        NavItem::Builder,
        Duration::from_secs(1),
        |st| async move {
            let board = st.order_up_board().await;
            let html = order_up_board::render::fragment_embedded(&board).into_string();
            let fp = order_up_board::web::board_fingerprint(&board);
            Ok(RenderedFragment {
                html,
                fp: FragmentFingerprint::Prehashed(fp),
                board: Some(board),
            })
        },
    )
}

/// `GET /builder/api/events` — real-time structured JSON SSE stream for API/plugin consumers.
pub async fn builder_api_events(
    _actor: Actor,
    State(state): State<AppState>,
    headers: axum::http::HeaderMap,
) -> Response {
    let Some(permit) = state.try_acquire_sse_permit() else {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            "too many active live event streams\n",
        )
            .into_response();
    };
    // Each event replaces the whole page. Only the current snapshot cursor
    // can resume without a refresh. Subscribe before reading to cover writes
    // racing the initial snapshot.
    let mut live_rx = state.subscribe_live();
    let (cursor, body) = crate::pages::builder::encode(state.order_up_board().await);
    let resumed = if let Some(header) = headers.get("last-event-id") {
        if header.as_bytes() != cursor.to_string().as_bytes() {
            return (
                StatusCode::GONE,
                "Builder cursor expired. Reload board.json.\n",
            )
                .into_response();
        }
        true
    } else {
        false
    };
    let (tx, rx) = mpsc::channel::<Result<SseEvent, Infallible>>(2);
    tokio::spawn(async move {
        let _permit = permit;
        let mut last = cursor;
        let event = |id: uuid::Uuid, data: String| {
            Ok(SseEvent::default()
                .event("board")
                .id(id.to_string())
                .data(data))
        };
        if !resumed && tx.send(event(cursor, body)).await.is_err() {
            return;
        }
        let mut interval = tokio::time::interval(Duration::from_secs(1));
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        interval.tick().await;
        loop {
            tokio::select! {
                _ = interval.tick() => {}
                msg = live_rx.recv() => {
                    if !matches!(msg, Ok(()) | Err(tokio::sync::broadcast::error::RecvError::Lagged(_))) {
                        break;
                    }
                }
                _ = tx.closed() => break,
            }
            let (next, payload) = crate::pages::builder::encode(state.order_up_board().await);
            if next != last {
                if tx.send(event(next, payload)).await.is_err() {
                    break;
                }
                last = next;
            }
        }
    });
    let mut response = Sse::new(ReceiverStream::new(rx))
        .keep_alive(KeepAlive::new().interval(Duration::from_secs(15)))
        .into_response();
    let headers = response.headers_mut();
    headers.insert(
        header::CACHE_CONTROL,
        HeaderValue::from_static("no-cache, no-store, must-revalidate"),
    );
    headers.insert(
        header::HeaderName::from_static("x-accel-buffering"),
        HeaderValue::from_static("no"),
    );
    headers.insert(
        header::X_CONTENT_TYPE_OPTIONS,
        HeaderValue::from_static("nosniff"),
    );
    response
}

/// `GET /api/v1/paseo/threads/events` — live JSON SSE stream of Paseo-bound run
/// snapshots for card updates, history notice delivery, and reconnect reconciliation.
#[derive(Debug, Default, serde::Deserialize)]
pub struct PaseoThreadEventsQuery {
    #[serde(default)]
    pub delivery: bool,
    #[serde(default)]
    pub run_id: Option<String>,
    #[serde(default)]
    pub conversation_agent_id: Option<String>,
    #[serde(default)]
    pub server_id: Option<String>,
}

pub async fn paseo_thread_events(
    _actor: Actor,
    State(state): State<AppState>,
    Query(query): Query<PaseoThreadEventsQuery>,
) -> Response {
    let Some(permit) = state.try_acquire_sse_permit() else {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            "too many active live event streams\n",
        )
            .into_response();
    };
    let mut live_rx = state.subscribe_live();
    let (tx, rx) = mpsc::channel::<Result<SseEvent, Infallible>>(4);
    let server_filter = query
        .server_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToOwned::to_owned)
        .or_else(|| state.paseo_server_id());
    let run_filter = query
        .run_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToOwned::to_owned);
    let conv_filter = query
        .conversation_agent_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToOwned::to_owned);

    tokio::spawn(async move {
        let _permit = permit;
        let initial = load_thread_runs_json(
            &state,
            server_filter.as_deref(),
            run_filter.as_deref(),
            conv_filter.as_deref(),
            query.delivery,
        )
        .await;
        let mut failed = initial.is_none();
        let initial_payload = initial.unwrap_or_else(|| r#"{"runs":[]}"#.to_string());
        let mut last_hash = sha256_bytes(initial_payload.as_bytes());
        let mut seq: u64 = 1;
        if tx
            .send(Ok(SseEvent::default()
                .event("thread_runs")
                .id(seq.to_string())
                .data(initial_payload)))
            .await
            .is_err()
        {
            return;
        }
        // Read-only replicas have no local commit source. A writer-backed
        // stream needs a timer only to recover from a failed snapshot read.
        loop {
            tokio::select! {
                _ = tokio::time::sleep(Duration::from_secs(2)), if state.writer.is_none() || failed => {}
                msg = live_rx.recv() => {
                    if !matches!(msg, Ok(()) | Err(tokio::sync::broadcast::error::RecvError::Lagged(_))) {
                        break;
                    }
                }
                _ = tx.closed() => break,
            }
            let Some(next) = load_thread_runs_json(
                &state,
                server_filter.as_deref(),
                run_filter.as_deref(),
                conv_filter.as_deref(),
                query.delivery,
            )
            .await
            else {
                failed = true;
                continue;
            };
            failed = false;
            let next_hash = sha256_bytes(next.as_bytes());
            if next_hash != last_hash {
                seq += 1;
                if tx
                    .send(Ok(SseEvent::default()
                        .event("thread_runs")
                        .id(seq.to_string())
                        .data(next)))
                    .await
                    .is_err()
                {
                    break;
                }
                last_hash = next_hash;
            }
        }
    });
    let mut response = Sse::new(ReceiverStream::new(rx))
        .keep_alive(KeepAlive::new().interval(Duration::from_secs(15)))
        .into_response();
    let headers = response.headers_mut();
    headers.insert(
        header::CACHE_CONTROL,
        HeaderValue::from_static("no-cache, no-store, must-revalidate"),
    );
    headers.insert(
        header::HeaderName::from_static("x-accel-buffering"),
        HeaderValue::from_static("no"),
    );
    headers.insert(
        header::X_CONTENT_TYPE_OPTIONS,
        HeaderValue::from_static("nosniff"),
    );
    response
}

async fn load_thread_runs_json(
    st: &AppState,
    srv: Option<&str>,
    rid: Option<&str>,
    conv: Option<&str>,
    delivery: bool,
) -> Option<String> {
    let runs = if let Some(id) = rid {
        match st.db.run_thread_snapshot(id, 0).await.ok()? {
            Some(snap) => vec![snap],
            None => Vec::new(),
        }
    } else if delivery {
        st.db
            .run_thread_delivery_for_server(srv, conv, 100)
            .await
            .ok()?
    } else {
        st.db
            .run_thread_snapshots_for_server(srv, conv, 100)
            .await
            .ok()?
    };
    serde_json::to_string(&ThreadRunsPayload { runs: &runs }).ok()
}

/// `GET /events/orders` — real-time SSE stream for `/` (Orders home board) + live topbar.
pub async fn orders_events(_actor: Actor, State(state): State<AppState>) -> Response {
    stream_fragments(
        state,
        NavItem::Orders,
        Duration::from_secs(2),
        |st| async move {
            let html = crate::pages::orders::build_fragment(&st)
                .await
                .map_err(|e| e.to_string())?
                .into_string();
            Ok(RenderedFragment::clock_masked(html))
        },
    )
}

/// `GET /events/flow` — real-time SSE stream for `/flow` + live topbar.
pub async fn flow_events(
    _actor: Actor,
    State(state): State<AppState>,
    Query(query): Query<FlowPageQuery>,
) -> Response {
    let target = query.target;
    let kind = query.kind;
    stream_fragments(state, NavItem::Flow, Duration::from_secs(2), move |st| {
        let target = target.clone();
        let kind = kind.clone();
        async move {
            let html =
                crate::pages::flow::build_flow_markup(&st, target.as_deref(), kind.as_deref())
                    .await
                    .map_err(|e| e.to_string())?
                    .into_string();
            Ok(RenderedFragment::clock_masked(html))
        }
    })
}

/// `GET /events/signals` — real-time SSE stream for `/signals` + live topbar.
pub async fn signals_events(_actor: Actor, State(state): State<AppState>) -> Response {
    stream_fragments(
        state,
        NavItem::Signals,
        Duration::from_secs(2),
        |st| async move {
            let html = crate::pages::signals::build_signals_markup(&st)
                .await
                .map_err(|e| e.to_string())?
                .into_string();
            Ok(RenderedFragment::clock_masked(html))
        },
    )
}

/// `GET /events/workstreams` — real-time SSE stream for `/workstreams` + live topbar.
pub async fn workstreams_events(
    _actor: Actor,
    State(state): State<AppState>,
    Query(query): Query<WorkstreamsQuery>,
) -> Response {
    let view = match query.view.as_deref() {
        Some("all") => "all",
        Some("closed") => "closed",
        _ => "active",
    };
    stream_fragments(
        state,
        NavItem::Workstreams,
        Duration::from_secs(2),
        move |st| async move {
            let html = crate::pages::workstreams::build_workstreams_markup(&st, view)
                .await?
                .into_string();
            Ok(RenderedFragment::clock_masked(html))
        },
    )
}

/// `GET /events/calls` — real-time SSE stream for `/calls` + live topbar.
pub async fn calls_events(_actor: Actor, State(state): State<AppState>) -> Response {
    stream_fragments(
        state,
        NavItem::Calls,
        Duration::from_secs(2),
        |st| async move {
            let now = st.now();
            let html = crate::pages::calls::build_calls_markup_with_notice(&st, now, None)
                .await?
                .into_string();
            Ok(RenderedFragment::clock_masked(html))
        },
    )
}

fn stream_fragments<F, Fut>(
    state: AppState,
    active: NavItem,
    poll_every: Duration,
    render_fn: F,
) -> Response
where
    F: Fn(AppState) -> Fut + Send + 'static,
    Fut: Future<Output = Result<RenderedFragment, String>> + Send + 'static,
{
    let live_rx = state.subscribe_live();
    stream_fragments_with_rx(state, active, poll_every, live_rx, render_fn)
}

fn stream_fragments_with_rx<F, Fut>(
    state: AppState,
    active: NavItem,
    poll_every: Duration,
    mut live_rx: tokio::sync::broadcast::Receiver<()>,
    render_fn: F,
) -> Response
where
    F: Fn(AppState) -> Fut + Send + 'static,
    Fut: Future<Output = Result<RenderedFragment, String>> + Send + 'static,
{
    let Some(permit) = state.try_acquire_sse_permit() else {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            "too many active live event streams\n",
        )
            .into_response();
    };
    let (tx, rx) = mpsc::channel::<Result<SseEvent, Infallible>>(4);
    tokio::spawn(async move {
        let _permit = permit;
        let mut last_fp: Option<[u8; 32]> = None;
        let mut ticks_since_send: u32 = 0;
        let clock_refresh_ticks = (15 / poll_every.as_secs().max(1)).max(1) as u32;
        let mut interval = tokio::time::interval(poll_every);
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

        // First iteration fires immediately on connect; subsequent iterations wake on tick OR committed write.
        let mut first = true;
        loop {
            let forced_write = if first {
                first = false;
                interval.tick().await;
                true
            } else {
                tokio::select! {
                    _ = interval.tick() => false,
                    msg = live_rx.recv() => {
                        match msg {
                            Ok(()) | Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => true,
                            Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
                        }
                    }
                    _ = tx.closed() => break,
                }
            };
            if tx.is_closed() {
                break;
            }
            let Ok(rendered) = render_fn(state.clone()).await else {
                continue;
            };
            let counts = match rendered.board.as_ref() {
                Some(board) => state.nav_counts_with_board(board).await,
                None => state.nav_counts().await,
            };
            let oob = topbar_oob(Some(active), &counts).into_string();
            let combined_fp = match rendered.fp {
                FragmentFingerprint::ClockMaskedHtml => {
                    hash_clock_masked_fragment(&rendered.html, &oob)
                }
                FragmentFingerprint::Prehashed(board_fp) => {
                    combine_fragment_digest(&board_fp, &oob)
                }
            };
            let changed = last_fp != Some(combined_fp);
            ticks_since_send = ticks_since_send.saturating_add(1);
            if !changed && !forced_write && ticks_since_send < clock_refresh_ticks {
                continue;
            }
            let Ok(payload) = serde_json::to_string(&FragmentPayload {
                html: &rendered.html,
                oob: &oob,
            }) else {
                continue;
            };
            let event = SseEvent::default().event("fragment").data(payload);
            if tx.send(Ok(event)).await.is_err() {
                break;
            }
            last_fp = Some(combined_fp);
            ticks_since_send = 0;
        }
    });

    let mut response = Sse::new(ReceiverStream::new(rx))
        .keep_alive(KeepAlive::new().interval(Duration::from_secs(15)))
        .into_response();
    let headers = response.headers_mut();
    headers.insert(
        header::CACHE_CONTROL,
        HeaderValue::from_static("no-cache, no-store, must-revalidate"),
    );
    headers.insert(
        header::HeaderName::from_static("x-accel-buffering"),
        HeaderValue::from_static("no"),
    );
    headers.insert(
        header::X_CONTENT_TYPE_OPTIONS,
        HeaderValue::from_static("nosniff"),
    );
    response
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::collections::HashMap;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    use http_body_util::BodyExt;
    use order_up_board::source::Host;
    use order_up_board::units::Units;
    use order_up_board::web::Config as BuilderConfig;
    use order_up_core::config::{Limits, ProjectRegistry};
    use order_up_db::OrderUpWriteDb;
    use tokio::sync::broadcast;

    use crate::state::{AppStateInner, ServerMetrics};

    #[tokio::test]
    async fn stream_fragments_exits_when_live_channel_closes() {
        let tmp = tempfile::tempdir().unwrap();
        let db_path = tmp.path().join("runs.sqlite3");
        let (writer, writer_task) =
            OrderUpWriteDb::open(&db_path, order_up_db::DEFAULT_WRITE_CAPACITY, None)
                .await
                .unwrap();
        let db = writer.read_handle();
        drop(writer);
        drop(writer_task);

        let state = AppState::new(AppStateInner {
            db,
            writer: None,
            controller: None,
            api_write_token: None,
            forecasts: None,
            builder: Arc::new(BuilderConfig {
                home: tmp.path().to_path_buf(),
                policy: tmp.path().join("missing-policy.toml"),
                units: Units::Fixed {
                    states: HashMap::new(),
                    memory: HashMap::new(),
                },
                host: Some(Host {
                    cores: 4,
                    mem_total_gb: 16,
                }),
                now: Some(1_700_000_000.0),
                allowed_hosts: vec![],
                paseo_url: None,
                paseo_cgroup: None,
            }),
            logs_dir: None,
            bundled_benchmarks: None,
            projects_file: None,
            fallback_registry: ProjectRegistry::default(),
            limits: Limits::default(),
            live_environments: vec![],
            allowed_hosts: vec![],
            paseo_url: None,
            host_alias: None,
            public_url: None,
            fleet: None,
            fixed_now: None,
            metrics: Arc::new(ServerMetrics::default()),
        });

        let (live_tx, live_rx) = broadcast::channel::<()>(1);
        let render_calls = Arc::new(AtomicUsize::new(0));
        let calls = Arc::clone(&render_calls);
        let response = stream_fragments_with_rx(
            state,
            NavItem::Orders,
            Duration::from_secs(60),
            live_rx,
            move |_| {
                let calls = Arc::clone(&calls);
                async move {
                    calls.fetch_add(1, Ordering::SeqCst);
                    Ok(RenderedFragment::clock_masked(
                        "<div>ok 12:34:56 UTC</div>".to_owned(),
                    ))
                }
            },
        );
        let mut body = response.into_body();

        let first = tokio::time::timeout(Duration::from_secs(2), body.frame())
            .await
            .expect("initial fragment arrives promptly");
        assert!(first.is_some());

        // Closing the broadcast sender must terminate the SSE task rather than busy-looping.
        drop(live_tx);
        let next = tokio::time::timeout(Duration::from_secs(2), body.frame())
            .await
            .expect("stream closes promptly after live_tx drop");
        assert!(next.is_none());
        assert_eq!(render_calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn stream_fragments_suppresses_clock_only_churn_and_emits_real_changes() {
        let tmp = tempfile::tempdir().unwrap();
        let db_path = tmp.path().join("runs.sqlite3");
        let (writer, writer_task) =
            OrderUpWriteDb::open(&db_path, order_up_db::DEFAULT_WRITE_CAPACITY, None)
                .await
                .unwrap();
        let db = writer.read_handle();
        drop(writer);
        drop(writer_task);

        let state = AppState::new(AppStateInner {
            db,
            writer: None,
            controller: None,
            api_write_token: None,
            forecasts: None,
            builder: Arc::new(BuilderConfig {
                home: tmp.path().to_path_buf(),
                policy: tmp.path().join("missing-policy.toml"),
                units: Units::Fixed {
                    states: HashMap::new(),
                    memory: HashMap::new(),
                },
                host: Some(Host {
                    cores: 4,
                    mem_total_gb: 16,
                }),
                now: Some(1_700_000_000.0),
                allowed_hosts: vec![],
                paseo_url: None,
                paseo_cgroup: None,
            }),
            logs_dir: None,
            bundled_benchmarks: None,
            projects_file: None,
            fallback_registry: ProjectRegistry::default(),
            limits: Limits::default(),
            live_environments: vec![],
            allowed_hosts: vec![],
            paseo_url: None,
            host_alias: None,
            public_url: None,
            fleet: None,
            fixed_now: None,
            metrics: Arc::new(ServerMetrics::default()),
        });

        let (_live_tx, live_rx) = broadcast::channel::<()>(1);
        let step = Arc::new(AtomicUsize::new(0));
        let step_ref = Arc::clone(&step);
        let response = stream_fragments_with_rx(
            state,
            NavItem::Orders,
            Duration::from_millis(25),
            live_rx,
            move |_| {
                let n = step_ref.fetch_add(1, Ordering::SeqCst);
                async move {
                    let html = match n {
                        0 => "<div>Updated 01:02:03 UTC · count=1</div>".to_owned(),
                        1 => "<div>Updated 01:02:04 UTC · count=1</div>".to_owned(),
                        _ => "<div>Updated 01:02:05 UTC · count=2</div>".to_owned(),
                    };
                    Ok(RenderedFragment::clock_masked(html))
                }
            },
        );
        let mut body = response.into_body();
        let first_bytes = tokio::time::timeout(Duration::from_secs(2), body.frame())
            .await
            .expect("initial fragment")
            .unwrap()
            .unwrap()
            .into_data()
            .unwrap();
        let first_text = String::from_utf8(first_bytes.to_vec()).unwrap();
        assert!(first_text.contains("count=1"), "{first_text}");

        // Second render only changes clock digits and is skipped; next emitted frame is count=2.
        let second_bytes = tokio::time::timeout(Duration::from_secs(2), body.frame())
            .await
            .expect("changed fragment")
            .unwrap()
            .unwrap()
            .into_data()
            .unwrap();
        let second_text = String::from_utf8(second_bytes.to_vec()).unwrap();
        assert!(second_text.contains("count=2"), "{second_text}");
    }
}
