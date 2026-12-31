//! Administration CLI for order up (`order-up migrate ...`, `order-up benchmark ...`, `order-up eval ...`, `order-up review-eval ...`, `order-up advisor-mcp ...`, `order-up code-intel ...`, `order-up check ...`, `order-up trace ...`).
//!
//! Runs schema status, live `runs.sqlite3` baseline adoption, forward/rollback
//! migrations, pinned-SHA benchmark suites, budgeted in-loop evaluations,
//! on-demand reviewer evals, the stdio MCP advisor bridge, local static
//! code-intelligence indexing/serving, structured check/compile/test
//! diagnostics, and compact runtime trace inspection and diffs without
//! starting the HTTP server.
use std::ffi::OsString;
use std::process::ExitCode;

#[tokio::main]
async fn main() -> ExitCode {
    // Opt-in compact span recording: a no-op unless `ORDER_UP_TRACE_FILE` is set.
    // A bad trace setting must never keep the CLI from running.
    if let Err(error) = spanshot::try_init_from_env("ORDER_UP_TRACE") {
        eprintln!("order-up: trace recording disabled: {error}");
    }
    let mut args = std::env::args_os().skip(1).peekable();
    let result = if args.peek().is_some_and(|arg| arg == "benchmark") {
        args.next();
        order_up_controller::benchmark::run_cli(args.collect()).await
    } else if args.peek().is_some_and(|arg| arg == "eval") {
        args.next();
        order_up_controller::benchmark::run_eval_cli(args.collect()).await
    } else if args.peek().is_some_and(|arg| arg == "review-eval") {
        args.next();
        order_up_controller::reviewer_eval::run_cli(args.collect()).await
    } else if args.peek().is_some_and(|arg| arg == "advisor-mcp") {
        args.next();
        order_up_controller::advisor_mcp::run_stdio_bridge_cli(args.collect()).await
    } else if args.peek().is_some_and(|arg| arg == "provider") {
        args.next();
        order_up_controller::provider_cli::run_cli(args.collect()).await
    } else if args.peek().is_some_and(|arg| arg == "code-intel") {
        args.next();
        order_up_code_intel::cli::run_cli(args.collect()).await
    } else if args.peek().is_some_and(|arg| arg == "check") {
        args.next();
        order_up_diagnostics::cli::run_cli(args.collect()).await
    } else if args.peek().is_some_and(|arg| arg == "gemini-guard") {
        args.next();
        match order_up_server::gemini_guard::run_cli(args.collect()).await {
            Ok(code) => return code,
            Err(err) => Err(err),
        }
    } else if args.peek().is_some_and(|arg| arg == "trace") {
        args.next();
        let args: Vec<_> = args.map(|arg| arg.to_string_lossy().into_owned()).collect();
        spanshot::cli::run_as("order-up trace", &args, &mut std::io::stdout().lock())
    } else {
        order_up_db::migrations::run_cli(args.collect::<Vec<OsString>>()).await
    };
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("order-up: {error:#}");
            ExitCode::from(2)
        }
    }
}
