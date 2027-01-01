use std::net::SocketAddr;
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;
use std::time::Duration;

use order_up_board::source::{paseo_base_url, PASEO_CGROUP_DEFAULT};
use order_up_board::units::Units;
use order_up_board::web::Config as BuilderConfig;
use order_up_controller::{Controller, ControllerConfig, ControllerDeps, ControllerLock};
use order_up_core::config::{normalize_host_alias, ProjectRegistry, RuntimeMode};
use order_up_db::{ForecastReadDb, OrderUpReadDb, OrderUpWriteDb, DEFAULT_WRITE_CAPACITY};
use order_up_server::http::{serve, DEFAULT_HEADER_READ_TIMEOUT};
use order_up_server::router::{job_events_router, metrics_router, router};
use order_up_server::state::{AppState, AppStateInner, ServerMetrics};
use sole_writer::{
    OpenOptions as SoleWriterOpenOptions, WriterObserver, DEFAULT_LOCK_WAIT, DEFAULT_QUEUE_WAIT,
    DEFAULT_READER_MAX_CONNECTIONS,
};
use tokio_util::sync::CancellationToken;

mod project_watch;
mod repair_intake;
mod restore;

const USAGE: &str = "usage:
  order-up-server [--listen 127.0.0.1:PORT] [--metrics-listen ADDR:PORT] [--job-events-listen ADDR:PORT] [--repair-events FILE] [--db PATH] [--read-only | --read-write] [--controller --config FILE [--restore-from REPLICA_URL]] [--litestream-socket PATH --litestream-replica REPLICA_URL [--replication-stale-secs SECS]] [--shutdown-grace-secs SECS] [--runtime local|remote] [--api-token TOKEN | --api-token-file PATH] [--forecasts-db PATH] [--projects FILE] [--policy FILE] [--home DIR] [--cgroup-root DIR] [--allow-host NAME]... [--paseo-url URL] [--host-alias NAME] [--public-url URL] [--fleet-url URL] [--fleet-token TOKEN] [--fleet-token-file PATH] [--paseo-cgroup DIR] [--live-env NAME]... [--header-timeout-secs SECS] [--write-capacity N] [--reader-connections N] [--queue-wait-ms MS] [--lock-wait-ms MS]
  order-up-server restore --config FILE --from REPLICA_URL
  order-up-server reconcile-buzz CONFIG ROOT HANDOFF_ID
  order-up-server migrate <status|adopt-baseline|up|down> --database PATH [options]";
const DEFAULT_LISTEN: &str = "127.0.0.1:8741";
/// How long the controller may take to drain after `SIGTERM` before its
/// in-flight work is abandoned. Kubernetes `terminationGracePeriodSeconds`
/// must cover HTTP drain, this grace, writer and runtime drain, and the Litestream
/// sidecar's shutdown sync (see `docs/kubernetes-litestream.md`).
const DEFAULT_SHUTDOWN_GRACE: Duration = Duration::from_secs(30);
/// The sole writer always gets at least this long to drain admitted writes and
/// close connections, even when the controller used its whole grace period.
const WRITER_DRAIN_FLOOR: Duration = Duration::from_secs(10);
/// Replication counts as lagging once no flushed position has been covered by
/// the replica for this long.
const DEFAULT_REPLICATION_STALE: Duration = Duration::from_secs(900);

/// Tokio cannot abort work already running on a blocking thread. Reserve
/// the rest of the pod grace for the native sidecar's final upload.
const RUNTIME_DRAIN: Duration = Duration::from_secs(5);

fn main() -> ExitCode {
    // Opt-in compact span recording: a no-op unless `ORDER_UP_TRACE_FILE` is set.
    // A bad trace setting must never keep the controller from starting.
    if let Err(error) = spanshot::try_init_from_env("ORDER_UP_TRACE") {
        eprintln!("order-up-server: trace recording disabled: {error}");
    }
    let runtime = match tokio::runtime::Runtime::new() {
        Ok(runtime) => runtime,
        Err(error) => {
            eprintln!("order-up-server: cannot start runtime: {error}");
            return ExitCode::from(2);
        }
    };
    let mut process_lock = None;
    let code = runtime.block_on(entrypoint(&mut process_lock));
    shutdown_runtime(runtime, process_lock, RUNTIME_DRAIN);
    code
}

fn shutdown_runtime(
    runtime: tokio::runtime::Runtime,
    process_lock: Option<Arc<ControllerLock>>,
    timeout: Duration,
) {
    runtime.shutdown_timeout(timeout);
    drop(process_lock);
}

async fn entrypoint(process_lock: &mut Option<Arc<ControllerLock>>) -> ExitCode {
    let raw_args: Vec<std::ffi::OsString> = std::env::args_os().skip(1).collect();
    if raw_args.first().and_then(|a| a.to_str()) == Some("reconcile-buzz") {
        let [_, path, root, id] = raw_args.as_slice() else {
            eprintln!("{USAGE}");
            return ExitCode::from(2);
        };
        let result = async {
            let config = ControllerConfig::from_json_file(std::path::Path::new(path))?;
            order_up_controller::controller::buzz_intake::hosted::reconcile(
                &config,
                &root.to_string_lossy(),
                &id.to_string_lossy(),
            )
            .await
        }
        .await;
        let decision = match result {
            Ok(Some(run)) => serde_json::json!({"status":"admitted","run_id":run}),
            Ok(None) => serde_json::json!({"status":"pending"}),
            Err(_) => {
                eprintln!("Buzz reconciliation unavailable");
                return ExitCode::from(2);
            }
        };
        println!("{decision}");
        return ExitCode::SUCCESS;
    }
    if raw_args.first().and_then(|a| a.to_str()) == Some("migrate") {
        return match order_up_db::migrations::run_cli(raw_args).await {
            Ok(()) => ExitCode::SUCCESS,
            Err(error) => {
                eprintln!("order-up-server: {error:#}");
                ExitCode::from(2)
            }
        };
    }

    let result = if raw_args.first().and_then(|a| a.to_str()) == Some("restore") {
        restore::run_cli(&raw_args[1..], std::path::Path::new("litestream")).await
    } else {
        run(process_lock).await
    };
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(message) => {
            eprintln!("order-up-server: {message}");
            ExitCode::from(2)
        }
    }
}

/// Include the pinned suite in single-binary installs. Use the same on-disk
/// loader, validation and task lookup as operator-provided suites.
fn bundled_benchmarks() -> std::io::Result<tempfile::TempDir> {
    let root = tempfile::Builder::new()
        .prefix("order-up-benchmarks-")
        .tempdir()?;
    let suite = root.path().join("order-up-core");
    std::fs::create_dir_all(suite.join("tasks"))?;
    macro_rules! install {
        ($file:literal) => {
            std::fs::write(
                suite.join($file),
                include_bytes!(concat!("../../../benchmarks/order-up-core/", $file)),
            )?
        };
    }
    install!("suite.yaml");
    install!("tasks/autodeploy-test-git-isolation.yaml");
    install!("tasks/gate-nix-wrapper-detection.yaml");
    install!("tasks/gate-zram-swap-cushion.yaml");
    Ok(root)
}

async fn run(process_lock: &mut Option<Arc<ControllerLock>>) -> Result<(), String> {
    let mut listen = DEFAULT_LISTEN.to_string();
    let mut repair_events = None;
    let mut job_events_listen: Option<SocketAddr> = None;
    let mut metrics_listen: Option<String> = None;
    let mut db_path: Option<PathBuf> = None;
    let mut restore_from = None;
    let mut forecasts_db_path: Option<PathBuf> = None;
    let mut projects_file: Option<PathBuf> = None;
    let mut home = std::env::var_os("HOME").map(PathBuf::from);
    let mut policy = std::env::var_os("ORDER_UP_GATE_POLICY")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("/etc/order-up/gate-policy.toml"));
    let mut cgroup_root = None;
    let mut allowed_hosts = Vec::new();
    let mut paseo_url = None;
    let mut host_alias: Option<String> = None;
    let mut public_url: Option<String> = None;
    let mut fleet_url: Option<String> = None;
    let mut fleet_token: Option<String> = None;
    let mut fleet_token_file: Option<PathBuf> = None;
    let mut paseo_cgroup = PathBuf::from(PASEO_CGROUP_DEFAULT);
    let mut live_environments = Vec::new();
    let mut header_timeout = DEFAULT_HEADER_READ_TIMEOUT;
    let mut write_capacity = DEFAULT_WRITE_CAPACITY;
    let mut reader_connections = std::thread::available_parallelism()
        .map(|width| width.get().min(64) as u32)
        .unwrap_or(DEFAULT_READER_MAX_CONNECTIONS);
    let mut queue_wait = DEFAULT_QUEUE_WAIT;
    let mut lock_wait = DEFAULT_LOCK_WAIT;
    let mut read_write = false;
    let mut controller_enabled = false;
    let mut config_file: Option<PathBuf> = None;
    let mut runtime_override: Option<RuntimeMode> = None;
    let mut api_write_token: Option<String> = None;
    let mut shutdown_grace = DEFAULT_SHUTDOWN_GRACE;
    let mut litestream_socket: Option<PathBuf> = None;
    let mut litestream_replica: Option<String> = None;
    let mut replication_stale = DEFAULT_REPLICATION_STALE;

    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--listen" => listen = value(&mut args, &arg)?,
            "--repair-events" => repair_events = Some(PathBuf::from(value(&mut args, &arg)?)),
            "--job-events-listen" => {
                job_events_listen = Some(
                    value(&mut args, &arg)?
                        .parse()
                        .map_err(|e| format!("--job-events-listen: {e}"))?,
                );
            }
            "--metrics-listen" => metrics_listen = Some(value(&mut args, &arg)?),
            "--db" => db_path = Some(PathBuf::from(value(&mut args, &arg)?)),
            "--restore-from" => restore_from = Some(value(&mut args, &arg)?),
            "--litestream-socket" => {
                litestream_socket = Some(PathBuf::from(value(&mut args, &arg)?));
            }
            "--litestream-replica" => litestream_replica = Some(value(&mut args, &arg)?),
            "--replication-stale-secs" => {
                let raw = value(&mut args, &arg)?;
                let secs: u64 = raw
                    .parse()
                    .map_err(|e| format!("--replication-stale-secs {raw}: {e}"))?;
                if !(60..=order_up_server::replication::MAX_STALE_SECS).contains(&secs) {
                    return Err("--replication-stale-secs must be between 60 and 604800".to_owned());
                }
                replication_stale = Duration::from_secs(secs);
            }
            "--shutdown-grace-secs" => {
                let raw = value(&mut args, &arg)?;
                let secs: u64 = raw
                    .parse()
                    .map_err(|e| format!("--shutdown-grace-secs {raw}: {e}"))?;
                if !(1..=600).contains(&secs) {
                    return Err("--shutdown-grace-secs must be between 1 and 600".to_owned());
                }
                shutdown_grace = Duration::from_secs(secs);
            }
            "--read-only" => read_write = false,
            "--read-write" => read_write = true,
            "--controller" => controller_enabled = true,
            "--config" => config_file = Some(PathBuf::from(value(&mut args, &arg)?)),
            "--runtime" => {
                let raw = value(&mut args, &arg)?;
                let parsed = RuntimeMode::parse(&raw)
                    .ok_or_else(|| format!("--runtime {raw}: expected 'local' or 'remote'"))?;
                runtime_override = Some(parsed);
            }
            "--api-token" | "--api-token-file" if api_write_token.is_some() => {
                return Err("specify only one API token source".to_owned());
            }
            "--api-token-file" => {
                let path = value(&mut args, &arg)?;
                api_write_token =
                    Some(read_api_token(&path).ok_or("invalid or unreadable --api-token-file")?);
            }
            "--api-token" => {
                let raw = value(&mut args, &arg)?;
                if raw.trim().is_empty() {
                    return Err("--api-token cannot be empty".to_owned());
                }
                api_write_token = Some(raw);
            }
            "--forecasts-db" => forecasts_db_path = Some(PathBuf::from(value(&mut args, &arg)?)),
            "--projects" => projects_file = Some(PathBuf::from(value(&mut args, &arg)?)),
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
            "--host-alias" => {
                let raw = value(&mut args, &arg)?;
                let normalized = normalize_host_alias(&raw).ok_or_else(|| {
                    format!("--host-alias {raw}: expected a short non-empty alias without control characters")
                })?;
                host_alias = Some(normalized);
            }
            "--public-url" => {
                let raw = value(&mut args, &arg)?;
                let validated = paseo_base_url(&raw).ok_or_else(|| {
                    format!("--public-url {raw}: expected http(s) URL without credentials")
                })?;
                public_url = Some(validated);
            }
            "--fleet-url" => {
                let raw = value(&mut args, &arg)?;
                let validated = paseo_base_url(&raw).ok_or_else(|| {
                    format!("--fleet-url {raw}: expected http(s) URL without credentials")
                })?;
                fleet_url = Some(validated);
            }
            "--fleet-token" => {
                let raw = value(&mut args, &arg)?;
                if raw.trim().is_empty() {
                    return Err("--fleet-token cannot be empty".to_owned());
                }
                fleet_token = Some(raw);
            }
            "--fleet-token-file" => {
                fleet_token_file = Some(PathBuf::from(value(&mut args, &arg)?));
            }
            "--paseo-cgroup" => paseo_cgroup = PathBuf::from(value(&mut args, &arg)?),
            "--live-env" => live_environments.push(value(&mut args, &arg)?),
            "--header-timeout-secs" => {
                let raw = value(&mut args, &arg)?;
                let secs: u64 = raw
                    .parse()
                    .map_err(|e| format!("--header-timeout-secs {raw}: {e}"))?;
                if secs == 0 || secs > 120 {
                    return Err("--header-timeout-secs must be between 1 and 120".to_owned());
                }
                header_timeout = Duration::from_secs(secs);
            }
            "--write-capacity" => {
                let raw = value(&mut args, &arg)?;
                let cap: usize = raw
                    .parse()
                    .map_err(|e| format!("--write-capacity {raw}: {e}"))?;
                if cap == 0 || cap > 4096 {
                    return Err("--write-capacity must be between 1 and 4096".to_owned());
                }
                write_capacity = cap;
            }
            "--reader-connections" => {
                let raw = value(&mut args, &arg)?;
                let conns: u32 = raw
                    .parse()
                    .map_err(|e| format!("--reader-connections {raw}: {e}"))?;
                if conns == 0 || conns > 64 {
                    return Err("--reader-connections must be between 1 and 64".to_owned());
                }
                reader_connections = conns;
            }
            "--queue-wait-ms" => {
                let raw = value(&mut args, &arg)?;
                let ms: u64 = raw
                    .parse()
                    .map_err(|e| format!("--queue-wait-ms {raw}: {e}"))?;
                if !(50..=60_000).contains(&ms) {
                    return Err("--queue-wait-ms must be between 50 and 60000".to_owned());
                }
                queue_wait = Duration::from_millis(ms);
            }
            "--lock-wait-ms" => {
                let raw = value(&mut args, &arg)?;
                let ms: u64 = raw
                    .parse()
                    .map_err(|e| format!("--lock-wait-ms {raw}: {e}"))?;
                if !(100..=60_000).contains(&ms) {
                    return Err("--lock-wait-ms must be between 100 and 60000".to_owned());
                }
                lock_wait = Duration::from_millis(ms);
            }
            "-h" | "--help" => {
                println!("{USAGE}");
                return Ok(());
            }
            other => return Err(format!("unknown argument {other}\n{USAGE}")),
        }
    }

    if restore_from.is_some() && !controller_enabled {
        return Err("--restore-from requires --controller".to_owned());
    }
    if litestream_socket.is_some() != litestream_replica.is_some() {
        return Err(
            "--litestream-socket and --litestream-replica must be given together".to_owned(),
        );
    }
    if controller_enabled && !read_write {
        return Err("--controller requires --read-write".to_owned());
    }
    let mut controller_config = if controller_enabled {
        let cfg_path = config_file
            .as_ref()
            .ok_or_else(|| "--controller requires --config FILE".to_owned())?;
        let cfg = ControllerConfig::from_json_file(cfg_path).map_err(|e| {
            format!(
                "cannot load controller config {}: {e:#}",
                cfg_path.display()
            )
        })?;
        Some(cfg)
    } else {
        None
    };

    let runtime_mode = runtime_override
        .or_else(|| {
            std::env::var("ORDER_UP_RUNTIME")
                .ok()
                .and_then(|raw| RuntimeMode::parse(&raw))
        })
        .or_else(|| controller_config.as_ref().map(|cfg| cfg.runtime))
        .unwrap_or(RuntimeMode::Local);
    if let Some(ref mut cfg) = controller_config {
        cfg.runtime = runtime_mode;
    }

    let listen: SocketAddr = listen
        .parse()
        .map_err(|error| format!("--listen {listen}: {error}"))?;
    if !listen.ip().is_loopback() {
        return Err(format!(
            "--listen {listen}: use a loopback address and put the tunnel in front"
        ));
    }
    let repair_listener = match repair_events {
        Some(path) if controller_config.is_some() && read_write => {
            Some(repair_intake::bind(&path).await?)
        }
        Some(_) => return Err("--repair-events requires a writable controller".into()),
        None => None,
    };
    let job_events_listener = match job_events_listen {
        Some(addr) if read_write => Some(
            tokio::net::TcpListener::bind(addr)
                .await
                .map_err(|e| format!("cannot listen for job events on {addr}: {e}"))?,
        ),
        Some(_) => return Err("--job-events-listen requires --read-write".to_owned()),
        None => None,
    };
    let metrics_listen = metrics_listen
        .or_else(|| {
            std::env::var("ORDER_UP_METRICS_LISTEN")
                .ok()
                .map(|raw| raw.trim().to_owned())
                .filter(|raw| !raw.is_empty())
        })
        .map(|raw| {
            raw.parse::<SocketAddr>()
                .map_err(|error| format!("--metrics-listen {raw}: {error}"))
        })
        .transpose()?;
    if let Some(m_addr) = metrics_listen {
        let same_port = m_addr.port() != 0 && m_addr.port() == listen.port();
        if m_addr == listen || (same_port && m_addr.ip().is_unspecified()) {
            return Err(format!(
                "--metrics-listen {m_addr}: must use a distinct address/port from --listen"
            ));
        }
    }

    let home = home.ok_or("HOME is not set; pass --home")?;

    // Acquire the exclusive controller lock BEFORE opening runs.sqlite3 read-write
    // so a second controller process never touches SQLite concurrently. A held
    // lock also refuses a restore: during a rollout only one pod may own the
    // volume (Kubernetes `Recreate`), and a second writer is never tolerated.
    *process_lock = match controller_config.as_ref() {
        Some(cfg) => Some(ControllerLock::acquire(&cfg.state).map_err(|e| {
            format!(
                "cannot acquire controller lock in {}: {e:#}; refusing to restore or open \
                 the database while another controller holds it (roll out with Recreate so \
                 the old pod stops before the new one starts)",
                cfg.state.display()
            )
        })?),
        None => None,
    }
    .map(Arc::new);

    let db_path = db_path.unwrap_or_else(|| {
        controller_config
            .as_ref()
            .map(|cfg| cfg.state.join("runs.sqlite3"))
            .unwrap_or_else(|| home.join(".local/state/paseo-lific-kitchen/runs.sqlite3"))
    });
    // Ordinary local controllers support --db overrides. For replicated
    // controllers the init command and the server must agree on the file
    // protected by controller.lock, including after an init-only restore.
    if let Some(cfg) = &controller_config {
        let default_path = cfg.state.join("runs.sqlite3");
        if db_path != default_path
            && (restore_from.is_some()
                || litestream_socket.is_some()
                || restore::expected_kitchen_id(&default_path)?.is_some()
                || restore::expected_kitchen_id(&db_path)?.is_some())
        {
            return Err("a restored or replicated controller requires runs.sqlite3 in its configured state directory; omit --db".into());
        }
    }
    let restored = match (restore_from, process_lock.as_deref()) {
        (Some(replica), Some(lock)) => {
            restore::restore_if_missing(
                &db_path,
                &replica,
                std::path::Path::new("litestream"),
                lock,
            )
            .await?
        }
        _ => None,
    };
    if let Some(ref restored) = restored {
        restored.report();
    }
    let expected_kitchen = if read_write {
        restore::expected_kitchen_id(&db_path)?
    } else {
        None
    };
    let replication = match (litestream_socket, litestream_replica) {
        (Some(socket), Some(replica)) => {
            Some(order_up_server::replication::ReplicationConfig::new(
                socket,
                db_path.clone(),
                replica,
                replication_stale,
            )?)
        }
        _ => None,
    };
    let forecasts_db_path = forecasts_db_path.or_else(|| {
        let candidate = db_path
            .parent()
            .map(|dir| dir.join("delivery-forecasts.sqlite3"))
            .unwrap_or_else(|| {
                home.join(".local/state/paseo-lific-kitchen/delivery-forecasts.sqlite3")
            });
        candidate.is_file().then_some(candidate)
    });
    projects_file = projects_file.map(|p| order_up_controller::config::expand_tilde(&p));
    if let Some(ref mut cfg) = controller_config {
        if let Some(ref p) = projects_file {
            cfg.apply_projects_file(p.clone());
        } else if let Some(p) = cfg.projects_file.clone() {
            cfg.apply_projects_file(p.clone());
            projects_file = cfg.projects_file.clone();
        }
    }
    if live_environments.is_empty() {
        live_environments = controller_config
            .as_ref()
            .map(|cfg| cfg.live_environments.clone())
            .filter(|envs| !envs.is_empty())
            .unwrap_or_else(|| vec!["staging".to_owned(), "production".to_owned()]);
    }
    // Match the controller's retry eligibility: the controller's local runtime
    // launches cook sessions, which accept a bounded raw attempt.
    let limits = controller_config
        .as_ref()
        .map(|cfg| order_up_core::config::Limits {
            attempt_ceiling: order_up_core::model::AttemptCeiling::for_local_cook(
                !cfg.is_remote_runtime(),
            ),
            ..cfg.limits
        })
        .unwrap_or_default();
    let instance_owner = controller_config
        .as_ref()
        .map(|cfg| cfg.owner.trim().to_owned())
        .filter(|s| !s.is_empty())
        .or_else(|| {
            std::env::var("ORDER_UP_OWNER")
                .ok()
                .map(|s| s.trim().to_owned())
                .filter(|s| !s.is_empty())
        });
    let host_alias = host_alias
        .or_else(|| {
            controller_config
                .as_ref()
                .and_then(|cfg| cfg.host_alias.as_deref())
                .and_then(normalize_host_alias)
        })
        .or_else(|| {
            std::env::var("ORDER_UP_HOST_ALIAS")
                .ok()
                .or_else(|| std::env::var("ORDERUP_HOST_ALIAS").ok())
                .and_then(|raw| normalize_host_alias(&raw))
        });
    let public_url = public_url
        .or_else(|| {
            controller_config
                .as_ref()
                .and_then(|cfg| cfg.public_url.as_deref())
                .and_then(paseo_base_url)
        })
        .or_else(|| {
            std::env::var("ORDER_UP_URL")
                .ok()
                .or_else(|| std::env::var("ORDERUP_URL").ok())
                .and_then(|raw| paseo_base_url(&raw))
        });

    let metrics = Arc::new(ServerMetrics::default());

    let (db, writer_db, writer_task) = if read_write {
        let open_options = SoleWriterOpenOptions::new(&db_path, write_capacity)
            .reader_max_connections(reader_connections)
            .queue_wait(queue_wait)
            .lock_wait(lock_wait);
        let observer: Arc<dyn WriterObserver> = metrics.clone();
        let (wdb, writer) = OrderUpWriteDb::open_with_options(open_options, Some(observer))
            .await
            .map_err(|e| format!("cannot open {} read-write: {e:#}", db_path.display()))?;
        let rdb = wdb
            .read_handle()
            .with_attempt_ceiling(limits.attempt_ceiling);
        (rdb, Some(wdb), Some(writer))
    } else {
        let ro = sole_writer::ReadOnlyDatabase::open(&db_path, reader_connections)
            .await
            .map_err(|e| format!("cannot open {} read-only: {e}", db_path.display()))?;
        let rdb = OrderUpReadDb::new(ro, order_up_db::OrderUpReadStore)
            .with_attempt_ceiling(limits.attempt_ceiling);
        (rdb, None, None)
    };

    // Spawn the sole-writer event loop BEFORE startup recovery or HTTP serving so
    // all writes are pumped immediately and drained cleanly only after HTTP and
    // controller workers finish shutting down.
    let writer_shutdown = CancellationToken::new();
    // The process retains its own lock across controller, writer and
    // runtime shutdown, even if a task is aborted or fails to join.
    let writer_handle = writer_task.map(|writer| {
        let token = writer_shutdown.clone();
        tokio::spawn(async move { writer.run(token).await })
    });

    // Migrations ran on open. A restored kitchen must keep the identity its
    // replica carried; a fresh identity would split its history in Fleet.
    if let Some(expected) = expected_kitchen.as_deref() {
        let actual = order_up_db::controller_events::kitchen_id(db.readers()).await;
        if !matches!(actual.as_ref(), Ok(Some(id)) if id == expected) {
            shutdown_writer(writer_shutdown, writer_handle, &db).await;
            return Err(
                "restored kitchen identity did not survive startup, refusing to start".to_owned(),
            );
        }
    }

    let controller = match (controller_config, writer_db.as_ref()) {
        (Some(cfg), Some(wdb)) => {
            let deps = match ControllerDeps::production(cfg, Arc::new(wdb.clone())) {
                Ok(d) => d,
                Err(e) => {
                    shutdown_writer(writer_shutdown, writer_handle, &db).await;
                    return Err(format!("cannot initialize controller dependencies: {e:#}"));
                }
            };
            let ctrl = Controller::new(deps);
            let ctrl = Arc::new(match runtime_mode {
                RuntimeMode::Local => ctrl.with_rollout_home(&home),
                RuntimeMode::Remote => ctrl,
            });
            if let Err(e) = ctrl.startup_recover().await {
                shutdown_writer(writer_shutdown, writer_handle, &db).await;
                return Err(format!("controller startup recovery failed: {e:#}"));
            }
            Some(ctrl)
        }
        _ => None,
    };

    let forecasts = match forecasts_db_path {
        Some(ref path) if path.is_file() => match ForecastReadDb::open(path).await {
            Ok(fdb) => Some(fdb),
            Err(e) => {
                eprintln!(
                    "order-up-server: warning: cannot open forecasts db {}: {e}",
                    path.display()
                );
                None
            }
        },
        _ => None,
    };

    let (units, paseo_cgroup_opt) = match runtime_mode {
        RuntimeMode::Remote => (Units::Remote, None),
        RuntimeMode::Local => {
            let cgroup_root = match cgroup_root {
                Some(root) => root,
                None => match user_app_slice() {
                    Ok(root) => root,
                    Err(err) => {
                        if let Some(fdb) = forecasts {
                            let _ = tokio::time::timeout(WRITER_DRAIN_FLOOR, fdb.close()).await;
                        }
                        shutdown_writer(writer_shutdown, writer_handle, &db).await;
                        return Err(err);
                    }
                },
            };
            (Units::Systemd { cgroup_root }, Some(paseo_cgroup))
        }
    };
    let builder = Arc::new(BuilderConfig {
        home,
        policy,
        units,
        host: None,
        now: None,
        allowed_hosts: allowed_hosts.clone(),
        paseo_url: paseo_url.clone(),
        paseo_cgroup: paseo_cgroup_opt,
    });

    let initial_projects = projects_file
        .as_ref()
        .and_then(|path| std::fs::read_to_string(path).ok());
    let initial_parsed = initial_projects
        .as_deref()
        .and_then(|raw| ProjectRegistry::from_toml_str(raw).ok());
    let initial_published_projects = initial_parsed
        .is_some()
        .then(|| initial_projects.clone())
        .flatten();
    let fallback_registry = initial_parsed.clone().unwrap_or_default();
    let (registry_tx, registry_rx) = tokio::sync::watch::channel(initial_parsed.map(Arc::new));

    let mut initial_synced_projects = initial_projects.clone();
    if let Some(ref wdb) = writer_db {
        let initial_meta = order_up_core::digest::FleetInstanceMeta::from_registry(
            &fallback_registry,
            instance_owner.as_deref(),
            host_alias.as_deref(),
            public_url.as_deref(),
            wdb.now(),
        );
        if let Err(err) = wdb.sync_fleet_meta(initial_meta).await {
            initial_synced_projects = None;
            eprintln!("order-up-server: warning: cannot persist fleet metadata: {err}");
        }
    }

    let fleet_url = fleet_url.or_else(|| {
        std::env::var("ORDER_UP_FLEET_URL")
            .ok()
            .and_then(|raw| paseo_base_url(&raw))
    });
    let fleet_token = fleet_token.or_else(|| {
        std::env::var("ORDER_UP_FLEET_TOKEN")
            .ok()
            .map(|s| s.trim().to_owned())
            .filter(|s| !s.is_empty())
    });
    let fleet_token_file = fleet_token_file.or_else(|| {
        std::env::var_os("ORDER_UP_FLEET_TOKEN_FILE")
            .filter(|v| !v.is_empty())
            .map(PathBuf::from)
    });
    let fleet = match fleet_url {
        Some(url) => Some(order_up_server::fleet::FleetProxyConfig::new(
            url,
            fleet_token,
            fleet_token_file,
        )?),
        None => None,
    };

    let logs_dir = db_path.parent().map(|dir| dir.join("logs"));
    // An explicit mount can intentionally leave the catalog empty. A read-only
    // host without scratch space can still serve the independent reviewer API.
    let bundled_benchmarks =
        if std::env::var_os("ORDER_UP_BENCHMARKS_DIR").is_some_and(|v| !v.is_empty()) {
            None
        } else {
            match bundled_benchmarks() {
                Ok(dir) => Some(Arc::new(dir)),
                Err(err) => {
                    eprintln!("order-up-server: bundled benchmark suite unavailable: {err}");
                    None
                }
            }
        };
    let state = AppState::with_registry_watch(
        AppStateInner {
            bundled_benchmarks,
            db: db.clone(),
            writer: writer_db.clone(),
            controller: controller.clone(),
            api_write_token,
            forecasts: forecasts.clone(),
            builder,
            logs_dir,
            projects_file: projects_file.clone(),
            fallback_registry,
            limits,
            live_environments,
            allowed_hosts,
            paseo_url,
            host_alias: host_alias.clone(),
            public_url: public_url.clone(),
            fleet,
            fixed_now: None,
            metrics: metrics.clone(),
        },
        registry_rx,
    );

    let listener = match tokio::net::TcpListener::bind(listen).await {
        Ok(l) => l,
        Err(error) => {
            if let Some(fdb) = forecasts {
                let _ = tokio::time::timeout(WRITER_DRAIN_FLOOR, fdb.close()).await;
            }
            shutdown_writer(writer_shutdown, writer_handle, &db).await;
            return Err(format!("cannot listen on {listen}: {error}"));
        }
    };
    let metrics_listener = match metrics_listen {
        Some(m_addr) => match tokio::net::TcpListener::bind(m_addr).await {
            Ok(l) => Some(l),
            Err(error) => {
                if let Some(fdb) = forecasts {
                    let _ = tokio::time::timeout(WRITER_DRAIN_FLOOR, fdb.close()).await;
                }
                shutdown_writer(writer_shutdown, writer_handle, &db).await;
                return Err(format!("cannot listen for metrics on {m_addr}: {error}"));
            }
        },
        None => None,
    };
    let mode = if controller.is_some() {
        let _ = state.paseo_origin_secret();
        "controller+read-write"
    } else if read_write {
        "read-write"
    } else {
        "read-only"
    };
    // Report the actual bound port when launched with --listen 127.0.0.1:0.
    let listen = listener.local_addr().unwrap_or(listen);
    eprintln!(
        "order-up-server: serving {mode} http://{listen}/ (db={})",
        db_path.display()
    );
    if let Some(ref ml) = metrics_listener {
        if let Ok(addr) = ml.local_addr() {
            eprintln!("order-up-server: serving read-only metrics http://{addr}/metrics");
        }
    }

    let app_shutdown = CancellationToken::new();
    let mut bg_tasks = tokio::task::JoinSet::new();
    if let Some(config) = replication {
        // Optional and advisory: a replication failure is reported, never fatal.
        metrics.replication.configure(config.stale_after());
        let token = app_shutdown.clone();
        let metrics = metrics.clone();
        bg_tasks.spawn(async move {
            order_up_server::replication::monitor(config, &metrics.replication, token).await;
        });
    }
    if let Some(path) = projects_file.clone() {
        let token = app_shutdown.clone();
        let wdb = writer_db.clone();
        let owner = instance_owner.clone();
        let alias = host_alias.clone();
        let pub_url = public_url.clone();
        bg_tasks.spawn(async move {
            let mut published = initial_published_projects;
            let mut synced = initial_synced_projects;
            loop {
                // Subscribe before reading, including on startup. Atomic renames
                // can preserve mtimes, so compare the actual registry bytes.
                let changes = project_watch::arm(&path);
                if let Ok(raw) = tokio::fs::read_to_string(&path).await {
                    let need_publish = published.as_ref() != Some(&raw);
                    let need_sync = wdb.is_some() && synced.as_ref() != Some(&raw);
                    if need_publish || need_sync {
                        if let Ok(reg) = ProjectRegistry::from_toml_str(&raw) {
                            let reg = Arc::new(reg);
                            if need_publish {
                                registry_tx.send_replace(Some(Arc::clone(&reg)));
                                published = Some(raw.clone());
                            }
                            if let Some(ref wdb) = wdb {
                                if need_sync {
                                    let meta =
                                        order_up_core::digest::FleetInstanceMeta::from_registry(
                                            &reg,
                                            owner.as_deref(),
                                            alias.as_deref(),
                                            pub_url.as_deref(),
                                            wdb.now(),
                                        );
                                    match wdb.sync_fleet_meta(meta).await {
                                        Ok(_) => synced = Some(raw),
                                        Err(err) => eprintln!(
                                            "order-up-server: failed to sync fleet metadata: {err}"
                                        ),
                                    }
                                }
                            }
                        }
                    }
                }
                tokio::select! {
                    () = token.cancelled() => break,
                    () = changes => {}
                    // Reconcile after missed events, failed writes or absent mounts.
                    () = tokio::time::sleep(Duration::from_secs(30)) => {}
                }
            }
        });
    }
    let signal_token = app_shutdown.clone();
    let signal_db = db.clone();
    let signal_forecasts = forecasts.clone();
    let signal_handle = tokio::spawn(async move {
        wait_for_signal().await;
        // Mark `/ready` unready immediately so proxies stop sending traffic while draining.
        signal_db.stop_readiness();
        if let Some(ref fdb) = signal_forecasts {
            fdb.stop_readiness();
        }
        signal_token.cancel();
    });

    let repair_handle =
        repair_listener
            .zip(controller.clone())
            .map(|((listener, intake), ctrl)| {
                tokio::spawn(serve(
                    listener,
                    repair_intake::router(intake, ctrl),
                    header_timeout,
                    app_shutdown.clone(),
                ))
            });
    let controller_handle = match (controller, process_lock.as_ref().cloned()) {
        (Some(ctrl), Some(lock)) => {
            let token = app_shutdown.clone();
            Some(tokio::spawn(async move {
                ctrl.serve_with_lock(lock, token).await
            }))
        }
        _ => None,
    };

    let mut exit_err: Option<String> = None;
    let mut writer_handle = writer_handle;
    let mut controller_handle = controller_handle;
    let job_events_handle = job_events_listener.map(|listener| {
        let app = job_events_router(state.clone());
        let stop = app_shutdown.clone();
        tokio::spawn(serve(listener, app, header_timeout, stop))
    });
    let metrics_serve_handle = metrics_listener.map(|ml| {
        let m_state = state.clone();
        let m_shutdown = app_shutdown.clone();
        tokio::spawn(async move {
            serve(ml, metrics_router(m_state), header_timeout, m_shutdown).await;
        })
    });
    let serve_fut = serve(
        listener,
        router(state),
        header_timeout,
        app_shutdown.clone(),
    );
    tokio::pin!(serve_fut);

    loop {
        tokio::select! {
            () = &mut serve_fut => break,
            res = async { writer_handle.as_mut().expect("checked").await }, if writer_handle.is_some() => {
                writer_handle = None;
                db.stop_readiness();
                if let Some(ref fdb) = forecasts {
                    fdb.stop_readiness();
                }
                let msg = match res {
                    Ok(Ok(())) => "database writer task stopped unexpectedly".to_owned(),
                    Ok(Err(e)) => format!("database writer stopped unexpectedly: {e:#}"),
                    Err(e) => format!("database writer task panicked: {e}"),
                };
                eprintln!("order-up-server: {msg}; shutting down");
                if exit_err.is_none() {
                    exit_err = Some(msg);
                }
                app_shutdown.cancel();
            }
            res = async { controller_handle.as_mut().expect("checked").await }, if controller_handle.is_some() => {
                controller_handle = None;
                let unexpected_ok = !app_shutdown.is_cancelled();
                let err_msg = match res {
                    Ok(Ok(())) if unexpected_ok => {
                        Some("controller loop stopped unexpectedly".to_owned())
                    }
                    Ok(Ok(())) => None,
                    Ok(Err(e)) => Some(format!("controller loop failed: {e:#}")),
                    Err(e) => Some(format!("controller task panicked: {e}")),
                };
                if let Some(msg) = err_msg {
                    db.stop_readiness();
                    if let Some(ref fdb) = forecasts {
                        fdb.stop_readiness();
                    }
                    eprintln!("order-up-server: {msg}; shutting down");
                    if exit_err.is_none() {
                        exit_err = Some(msg);
                    }
                    app_shutdown.cancel();
                }
            }
        }
    }

    db.stop_readiness();
    if let Some(ref fdb) = forecasts {
        fdb.stop_readiness();
    }
    app_shutdown.cancel();
    signal_handle.abort();

    // Bounded drain: the pod's grace period also has to cover the Litestream
    // sidecar's shutdown sync, which starts only after this process exits.
    let drain_deadline = tokio::time::Instant::now() + shutdown_grace;
    while !bg_tasks.is_empty() {
        match tokio::time::timeout_at(drain_deadline, bg_tasks.join_next()).await {
            Ok(Some(Ok(()))) => {}
            Ok(Some(Err(err))) => {
                eprintln!("order-up-server: background task panicked during shutdown: {err}");
            }
            Ok(None) => break,
            Err(_) => {
                bg_tasks.abort_all();
                break;
            }
        }
    }
    if let Some(handle) = repair_handle {
        let _ = join_by(handle, drain_deadline).await;
    }
    if let Some(handle) = job_events_handle {
        let _ = join_by(handle, drain_deadline).await;
    }
    if let Some(handle) = metrics_serve_handle {
        let _ = join_by(handle, drain_deadline).await;
    }
    if let Some(handle) = controller_handle {
        match join_by(handle, drain_deadline).await {
            Some(Ok(Ok(()))) => {}
            Some(Ok(Err(e))) => {
                if exit_err.is_none() {
                    exit_err = Some(format!("controller loop failed: {e:#}"));
                }
            }
            Some(Err(e)) => {
                if exit_err.is_none() {
                    exit_err = Some(format!("controller task panicked: {e}"));
                }
            }
            None => {
                eprintln!(
                    "order-up-server: controller did not drain within {}s; abandoning its in-flight work",
                    shutdown_grace.as_secs()
                );
                if exit_err.is_none() {
                    exit_err =
                        Some("controller did not drain within the shutdown grace".to_owned());
                }
            }
        }
    }

    if let Some(fdb) = forecasts {
        if tokio::time::timeout_at(drain_deadline, fdb.close())
            .await
            .is_err()
        {
            exit_err.get_or_insert_with(|| {
                "forecast readers did not drain before the deadline".to_owned()
            });
        }
    }

    let writer_deadline = drain_deadline.max(tokio::time::Instant::now() + WRITER_DRAIN_FLOOR);
    if let Some(handle) = writer_handle {
        writer_shutdown.cancel();
        match join_by(handle, writer_deadline).await {
            Some(Ok(Ok(()))) => {}
            Some(Ok(Err(e))) => {
                if exit_err.is_none() {
                    exit_err = Some(format!("database writer shutdown failed: {e:#}"));
                }
            }
            Some(Err(e)) => {
                if exit_err.is_none() {
                    exit_err = Some(format!("database writer task panicked: {e}"));
                }
            }
            None => {
                if exit_err.is_none() {
                    exit_err = Some("database writer did not drain before the deadline".to_owned());
                }
            }
        }
    } else if tokio::time::timeout_at(writer_deadline, db.close())
        .await
        .is_err()
    {
        exit_err
            .get_or_insert_with(|| "database readers did not drain before the deadline".to_owned());
    }

    match exit_err {
        Some(msg) => Err(msg),
        None => Ok(()),
    }
}

/// Awaits a shutdown task until `deadline`. An overrunning task is aborted and
/// `None` returned. Runtime shutdown separately bounds blocking tasks.
async fn join_by<T>(
    mut handle: tokio::task::JoinHandle<T>,
    deadline: tokio::time::Instant,
) -> Option<Result<T, tokio::task::JoinError>> {
    match tokio::time::timeout_at(deadline, &mut handle).await {
        Ok(result) => Some(result),
        Err(_) => {
            handle.abort();
            None
        }
    }
}

async fn shutdown_writer<E>(
    writer_shutdown: CancellationToken,
    writer_handle: Option<tokio::task::JoinHandle<Result<(), E>>>,
    db: &OrderUpReadDb,
) {
    if let Some(handle) = writer_handle {
        writer_shutdown.cancel();
        let _ = join_by(handle, tokio::time::Instant::now() + WRITER_DRAIN_FLOOR).await;
    } else {
        let _ = tokio::time::timeout(WRITER_DRAIN_FLOOR, db.close()).await;
    }
}

fn value(args: &mut impl Iterator<Item = String>, flag: &str) -> Result<String, String> {
    args.next()
        .ok_or_else(|| format!("{flag} needs a value\n{USAGE}"))
}

// Kubernetes projects Secrets through symlinks. Check the opened file and
// bound the read, allowing one trailing line ending from a provisioner.
fn read_api_token(path: &str) -> Option<String> {
    use std::io::Read;
    use std::os::unix::fs::OpenOptionsExt;

    let file = std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NONBLOCK)
        .open(path)
        .ok()?;
    if !file.metadata().ok()?.is_file() {
        return None;
    }
    let mut raw = String::new();
    file.take(4096 + 3).read_to_string(&mut raw).ok()?;
    let token = raw
        .strip_suffix("\r\n")
        .or_else(|| raw.strip_suffix('\n'))
        .unwrap_or(&raw);
    ((32..=4096).contains(&token.len()) && token.bytes().all(|b| b.is_ascii_graphic()))
        .then(|| token.to_owned())
}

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

async fn wait_for_signal() {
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

#[cfg(test)]
mod shutdown_tests {
    use super::*;

    #[tokio::test]
    async fn join_by_returns_a_task_that_finishes_in_time() {
        let handle = tokio::spawn(async { 7 });
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        assert_eq!(join_by(handle, deadline).await.unwrap().unwrap(), 7);
    }

    #[tokio::test]
    async fn join_by_aborts_a_task_that_overruns_the_grace() {
        let (alive, dropped) = tokio::sync::oneshot::channel::<()>();
        let handle = tokio::spawn(async move {
            let _alive = alive;
            tokio::time::sleep(Duration::from_secs(3600)).await;
        });
        let deadline = tokio::time::Instant::now() + Duration::from_millis(50);
        assert!(join_by(handle, deadline).await.is_none());
        // Aborting drops the task, and with it the sender it owned.
        tokio::time::timeout(Duration::from_secs(5), dropped)
            .await
            .expect("aborted task must be dropped")
            .unwrap_err();
    }

    #[test]
    fn runtime_drain_returns_with_blocking_work_still_running() {
        // Run in a subprocess so the blocked worker must also let the process exit.
        const CHILD: &str = "ORDER_UP_TEST_BLOCKED_WORKER";
        if std::env::var_os(CHILD).is_none() {
            let status = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "shutdown_tests::runtime_drain_returns_with_blocking_work_still_running",
                ])
                .env(CHILD, "1")
                .status()
                .unwrap();
            assert!(status.success());
            return;
        }

        let state = tempfile::tempdir().unwrap();
        let lock = Arc::new(ControllerLock::acquire(state.path()).unwrap());
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .build()
            .unwrap();
        let (started, ready) = std::sync::mpsc::channel();
        let (finished, done) = std::sync::mpsc::channel();
        runtime.spawn_blocking(move || {
            started.send(()).unwrap();
            // Bound even the failure case if runtime shutdown regresses.
            std::thread::sleep(Duration::from_secs(5));
            let _ = finished.send(());
        });
        ready.recv_timeout(Duration::from_secs(5)).unwrap();
        shutdown_runtime(runtime, Some(lock), Duration::from_millis(50));
        assert_eq!(done.try_recv(), Err(std::sync::mpsc::TryRecvError::Empty));
        assert!(ControllerLock::acquire(state.path()).is_ok());
    }

    #[test]
    fn default_drain_budget_fits_the_documented_grace_period() {
        // docs/kubernetes-litestream.md: 5 s HTTP drain + controller grace +
        // writer floor + runtime drain + 30 s Litestream shutdown sync < 90 s.
        let budget = Duration::from_secs(5)
            + DEFAULT_SHUTDOWN_GRACE
            + WRITER_DRAIN_FLOOR
            + RUNTIME_DRAIN
            + Duration::from_secs(30);
        assert!(budget < Duration::from_secs(90), "{budget:?}");
    }
}
