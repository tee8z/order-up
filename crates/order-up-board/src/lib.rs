//! The builder board: a read-only view of builder's gate admission queue.
//!
//! `lab-gate` and the order up controller own the ledger and the history. This crate only
//! reads them, asks user systemd about the gate units, and serves the result.

pub mod board;
pub mod health;
pub mod render;
pub mod source;
pub mod units;
pub mod web;
