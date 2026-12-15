//! Multi-call CLI for order up's builder admission gate, privileged cgroup cleanup,
//! builder reservation probe, policy validator, and agent job utilities.

use std::path::Path;

use order_up_gate::{builder_slot, cleanup, gate, job_tools, worktree};

fn print_usage() {
    eprintln!(
        "Usage: order-up-gate <subcommand> [ARGS...]\n\
         \n\
         Subcommands:\n\
           gate             Admit and run a bounded command in the shared builder pool (lab-gate)\n\
           gate-cleanup     Drain one operator-owned gate cgroup (lab-gate-cleanup)\n\
           builder-slot     Check the durable builder reservation (exit 0=released, 75=reserved)\n\
           validate-policy  Validate a gate-policy.toml strictly ($ORDER_UP_GATE_POLICY or PATH)\n\
           job-run          Run a lab-job command, persist status, and notify Paseo (lab-job-run)\n\
           job-wait         Wait for a lab-job unit and return its exit code (lab-job-wait)\n\
           paseo-handoff    Build a compact handoff brief from a Paseo agent's logs\n\
           worktree         Inspect, prune (with 24h trash), restore, and manage git worktrees"
    );
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    let prog = args
        .first()
        .and_then(|s| Path::new(s).file_name())
        .and_then(|n| n.to_str())
        .unwrap_or("order-up-gate");

    let code = match prog {
        "lab-gate" => gate::run_cli(&args[1..]),
        "lab-gate-cleanup" => cleanup::run_cli(&args[1..]),
        "builder-slot" => builder_slot::run_cli(&args[1..]),
        "lab-job-run" => job_tools::run_job_run(&args[1..]),
        "lab-job-wait" => job_tools::run_job_wait(&args[1..]),
        "paseo-handoff" => job_tools::run_paseo_handoff(&args[1..]),
        "order-up-worktree" => worktree::run_cli(&args[1..]),
        _ => match args.get(1).map(String::as_str) {
            Some("gate") => gate::run_cli(&args[2..]),
            Some("gate-cleanup") => cleanup::run_cli(&args[2..]),
            Some("builder-slot") => builder_slot::run_cli(&args[2..]),
            Some("validate-policy") => gate::run_validate_policy_cli(&args[2..]),
            Some("job-run") => job_tools::run_job_run(&args[2..]),
            Some("job-wait") => job_tools::run_job_wait(&args[2..]),
            Some("paseo-handoff") => job_tools::run_paseo_handoff(&args[2..]),
            Some("worktree") => worktree::run_cli(&args[2..]),
            Some("-h" | "--help" | "help") => {
                print_usage();
                0
            }
            _ => {
                print_usage();
                2
            }
        },
    };
    std::process::exit(code);
}
