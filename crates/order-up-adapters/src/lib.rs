//! External system adapters for order up.
//!
//! Every external dependency sits behind an explicit async trait with typed
//! transport/protocol errors, bounded timeouts, bounded output collection, and
//! deterministic testability:
//!
//! - [`tracker`]: Lific HTTP tracker client (`Tracker` / `LificClient`).
//! - [`notify`]: Push notification channels (`NotifyChannel` / `NtfyClient`).
//! - [`github`]: GitHub PR, CI rollup, owner review, and flake adapters (`GitHub` / `GhCliClient`).
//! - [`paseo`]: Paseo agent daemon adapter and failure classifier (`Paseo` / `PaseoCliClient`).
//! - [`verifier`]: `order-up-expo` privileged verifier boundary and control-record parser (`Verifier` / `KitchenCheckRunner`).
//! - [`git`]: Hardened git mirror cache, checkout preparation, and atomic bundle staging (`GitOps`).
//! - [`command`]: Bounded subprocess execution (`CommandRunner` / `TokioCommandRunner`).

pub mod buzz;
pub mod cluster;
pub mod command;
pub mod error;
pub mod git;
pub mod github;
pub mod github_http;
pub mod linear;
pub mod maple_oauth;
pub mod notify;
pub mod paseo;
pub mod paseo_usage;
pub mod staging_image_build;
pub mod tracker;
pub mod verifier;

pub use error::{AdapterError, AdapterResult};
