//! Optional read-only OrderUp Fleet aggregator (`crates/order-up-fleet`).
//!
//! Streams developers' Litestream-backed `runs.sqlite3` LTX deltas into warm
//! per-developer SQLite caches, broadcasts live SSE snapshots via
//! [`sole_writer::ReadOnlyDatabase`] + [`order_up_core::digest`], projects
//! sanitized non-sensitive rows into Hive-partitioned Parquet for DuckDB
//! analytics, and enforces fail-closed `allowed_repos` ACLs on HTTP, SSE, and
//! read-only MCP endpoints.

pub mod auth;
pub mod config;
mod delivery;
pub mod engine;
pub mod ltx;
pub mod mcp;
pub mod replica;
pub mod server;
pub mod storage;
mod timeline;
pub mod warehouse;
