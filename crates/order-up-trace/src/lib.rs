//! Compact runtime span trees and trace diffs for coding agents (`LAB-425`).
//!
//! [`CompactTreeLayer`] is an opt-in `tracing-subscriber` layer. When a root
//! span closes, it writes one JSON line holding the whole span tree. Each
//! child is folded into its parent as it closes, so memory stays bounded:
//!
//! - A child span stays in full when it is slow, carries an `ERROR`/`WARN`
//!   event, or has a child that stayed in full.
//! - Other children fold into a counted group (`db.query ×14`).
//! - Field values are reduced to their shape (`str(12)`, `u64`) unless the
//!   field name is on the plain-text allowlist, so traces do not hold secrets
//!   by default.
//!
//! [`diff::diff_traces`] compares a trace captured before a fix with one
//! captured after it, and reports the first divergence, error changes, new or
//! removed call paths, call counts, and per-call duration changes.
//!
//! The `order-up trace show|diff` CLI lives in [`cli`].

#![forbid(unsafe_code)]

pub mod cli;
pub mod diff;
pub mod fold;
pub mod layer;
pub mod model;
pub mod render;

pub use layer::{try_init_from_env, CompactTreeLayer, TraceConfig};
pub use model::{read_traces, Child, FoldedGroup, Mark, MarkLevel, SpanNode, TraceRecord};
