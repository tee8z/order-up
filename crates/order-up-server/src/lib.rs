//! Unified read-only order up web server (`axum` + `maud` + `htmx`) composing `builder-board`.
//!
//! Phase 1 is strictly read-only:
//! - SQLite connections open via `sole_writer::ReadOnlyDatabase` (`read_only(true)` + `PRAGMA query_only = ON`).
//! - Every non-`GET`/`HEAD` request is rejected with `405 Method Not Allowed`.
//! - Every request must carry a loopback or `--allow-host` `Host` header (`421 Misdirected Request` otherwise).

pub mod actor;
pub mod api;
pub mod delivery_api;
pub mod fleet;
pub mod gemini_guard;
mod health_view;
pub mod http;
pub mod metrics;
pub mod pages;
pub mod replication;
pub mod router;
pub mod signals;
pub mod sse;
pub mod state;
mod timeline;

#[cfg(test)]
#[ctor::ctor(unsafe)]
fn init_spanshot_for_server_tests() {
    use std::cell::Cell;
    use tracing::span::Id;
    use tracing::Subscriber;
    use tracing_subscriber::layer::{Context, Layer, SubscriberExt as _};
    use tracing_subscriber::registry::LookupSpan;

    thread_local! {
        static THREAD_PANIC_EPOCH: Cell<u64> = const { Cell::new(0) };
        static MARKED_PANIC_EPOCH: Cell<u64> = const { Cell::new(0) };
    }

    struct PanicMarkLayer;
    impl<S> Layer<S> for PanicMarkLayer
    where
        S: Subscriber + for<'a> LookupSpan<'a>,
    {
        fn on_exit(&self, id: &Id, _ctx: Context<'_, S>) {
            if !std::thread::panicking() {
                return;
            }
            let epoch = THREAD_PANIC_EPOCH.with(Cell::get);
            if epoch == 0 {
                return;
            }
            let already_marked = MARKED_PANIC_EPOCH.with(|marked| {
                if marked.get() == epoch {
                    true
                } else {
                    marked.set(epoch);
                    false
                }
            });
            if !already_marked {
                let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    tracing::error!(parent: id.clone(), panic = true);
                }));
            }
        }
    }

    let cfg = match spanshot::TraceConfig::from_env_prefix("ORDER_UP_TRACE") {
        Ok(Some(found)) => Some(found),
        Ok(None) => spanshot::TraceConfig::from_env_prefix(spanshot::DEFAULT_ENV_PREFIX)
            .ok()
            .flatten(),
        Err(err) => {
            eprintln!("order-up-server test trace disabled: {err}");
            None
        }
    };
    let Some((path, mut config)) = cfg else {
        return;
    };
    config.plain_fields.clear();
    let layer = match spanshot::CompactTreeLayer::append_to(&path, config) {
        Ok(layer) => layer,
        Err(err) => {
            eprintln!("order-up-server test trace disabled: {err}");
            return;
        }
    };
    let subscriber = tracing_subscriber::registry()
        .with(layer)
        .with(PanicMarkLayer);
    if tracing::subscriber::set_global_default(subscriber).is_ok() {
        let previous = std::panic::take_hook();
        std::panic::set_hook(Box::new(move |info| {
            THREAD_PANIC_EPOCH.with(|epoch| {
                let next = epoch.get().wrapping_add(1);
                epoch.set(if next == 0 { 1 } else { next });
            });
            previous(info);
        }));
    }
}
