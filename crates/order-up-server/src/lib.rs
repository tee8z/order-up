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
