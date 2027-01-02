//! order up builder admission gate, privileged cgroup cleanup helper, builder
//! reservation probe, and Paseo/systemd agent job utilities.

pub mod builder_slot;
pub mod cleanup;
mod events;
pub use events::wait_for_child_exit;
mod forecast;
pub mod gate;
pub mod history;
pub mod job_tools;
pub mod nix_telemetry;
pub mod rollout;
pub mod runtime;
pub mod slots;
pub mod watchdog;
pub mod worktree;
