use order_up_board::source::{paseo_base_url, PASEO_CGROUP_DEFAULT};
use order_up_board::units::Units;
use order_up_board::web::{router, Config};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;

const USAGE: &str = "usage: order-up-board [--listen 127.0.0.1:PORT] [--allow-host NAME]... [--paseo-url URL] [--paseo-cgroup DIR] [--home DIR] [--policy FILE] [--cgroup-root DIR]";
const DEFAULT_LISTEN: &str = "127.0.0.1:8740";

#[tokio::main]
async fn main() -> ExitCode {
    match run().await {
        Ok(()) => ExitCode::SUCCESS,
        Err(message) => {
            eprintln!("order-up-board: {message}");
            ExitCode::from(2)
        }
    }
}

async fn run() -> Result<(), String> {
    let mut listen = DEFAULT_LISTEN.to_string();
    let mut home = std::env::var_os("HOME").map(PathBuf::from);
    let mut policy = std::env::var_os("ORDER_UP_GATE_POLICY")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("/etc/order-up/gate-policy.toml"));
    let mut cgroup_root = None;
    let mut allowed_hosts = Vec::new();
    let mut paseo_url = None;
    let mut paseo_cgroup = PathBuf::from(PASEO_CGROUP_DEFAULT);
    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--listen" => listen = value(&mut args, &arg)?,
            "--home" => home = Some(PathBuf::from(value(&mut args, &arg)?)),
            "--policy" => policy = PathBuf::from(value(&mut args, &arg)?),
            "--cgroup-root" => cgroup_root = Some(PathBuf::from(value(&mut args, &arg)?)),
            "--allow-host" => allowed_hosts.push(value(&mut args, &arg)?),
            "--paseo-url" => {
                let raw = value(&mut args, &arg)?;
                let validated = paseo_base_url(&raw).ok_or_else(|| {
                    format!("--paseo-url {raw}: expected http(s) URL without credentials")
                })?;
                paseo_url = Some(validated);
            }
            "--paseo-cgroup" => paseo_cgroup = PathBuf::from(value(&mut args, &arg)?),
            "-h" | "--help" => {
                println!("{USAGE}");
                return Ok(());
            }
            other => return Err(format!("unknown argument {other}\n{USAGE}")),
        }
    }
    let listen: SocketAddr = listen
        .parse()
        .map_err(|error| format!("--listen {listen}: {error}"))?;
    // The board shows paths, branches and commands. A tunnel publishes it; it never listens publicly.
    if !listen.ip().is_loopback() {
        return Err(format!(
            "--listen {listen}: use a loopback address and put the tunnel in front"
        ));
    }
    let home = home.ok_or("HOME is not set; pass --home")?;
    let cgroup_root = match cgroup_root {
        Some(root) => root,
        None => user_app_slice()?,
    };
    let config = Config {
        home,
        policy,
        units: Units::Systemd { cgroup_root },
        host: None,
        now: None,
        allowed_hosts,
        paseo_url,
        paseo_cgroup: Some(paseo_cgroup),
    };
    let listener = tokio::net::TcpListener::bind(listen)
        .await
        .map_err(|error| format!("cannot listen on {listen}: {error}"))?;
    eprintln!("order-up-board: serving http://{listen}/");
    axum::serve(listener, router(Arc::new(config)))
        .with_graceful_shutdown(stopped())
        .await
        .map_err(|error| error.to_string())
}

fn value(args: &mut impl Iterator<Item = String>, flag: &str) -> Result<String, String> {
    args.next()
        .ok_or_else(|| format!("{flag} needs a value\n{USAGE}"))
}

/// lab-gate starts its units in the user manager's app slice.
fn user_app_slice() -> Result<PathBuf, String> {
    let status = std::fs::read_to_string("/proc/self/status").map_err(|error| error.to_string())?;
    let uid = status
        .lines()
        .find_map(|line| line.strip_prefix("Uid:"))
        .and_then(|rest| rest.split_whitespace().next())
        .ok_or("no Uid line in /proc/self/status; pass --cgroup-root")?;
    Ok(PathBuf::from(format!(
        "/sys/fs/cgroup/user.slice/user-{uid}.slice/user@{uid}.service/app.slice"
    )))
}

async fn stopped() {
    use tokio::signal::unix::{signal, SignalKind};
    match signal(SignalKind::terminate()) {
        Ok(mut terminate) => {
            tokio::select! {
                _ = tokio::signal::ctrl_c() => {}
                _ = terminate.recv() => {}
            }
        }
        Err(_) => {
            let _ = tokio::signal::ctrl_c().await;
        }
    }
}
