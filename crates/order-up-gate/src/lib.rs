//! order up builder admission gate, privileged cgroup cleanup helper, builder
//! reservation probe, and Paseo/systemd agent job utilities.
//!
//! Replaces the legacy Python builder-gate and agent-tool scripts:
//! - `factory/builder_slot.py` + `factory/paths.py` -> [`builder_slot`]
//! - `factory/gate_cleanup.py` -> [`cleanup`]
//! - `factory/slots.py` -> [`slots`]
//! - `factory/gate_history.py` -> [`history`]
//! - `factory/gate_runtime.py` -> [`runtime`]
//! - `factory/lab_gate.py` + `factory/gate_entrypoint.py` -> [`gate`]
//! - `nix/lab-job-run.py` + `nix/lab-job-wait.py` + `nix/paseo-handoff.py` -> [`job_tools`]

pub mod builder_slot;
pub mod cleanup;
pub mod gate;
pub mod history;
pub mod job_tools;
pub mod runtime;
pub mod slots;
pub mod watchdog;
pub mod worktree;
