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
use order_up_server::router::router;
use order_up_server::state::{AppState, ServerMetrics};
use sole_writer::{
    OpenOptions as SoleWriterOpenOptions, WriterObserver, DEFAULT_LOCK_WAIT, DEFAULT_QUEUE_WAIT,
    DEFAULT_READER_MAX_CONNECTIONS,
};
use tokio_util::sync::CancellationToken;

mod restore;

const USAGE: &str = "usage:
  order-up-server [--listen 127.0.0.1:PORT] --db PATH [--read-only | --read-write] [--controller --config FILE [--restore-from REPLICA_URL]] [--runtime local|remote] [--api-token TOKEN] [--forecasts-db PATH] [--projects FILE] [--policy FILE] [--home DIR] [--cgroup-root DIR] [--allow-host NAME]... [--paseo-url URL] [--host-alias NAME] [--public-url URL] [--fleet-url URL] [--fleet-token TOKEN] [--fleet-token-file PATH] [--paseo-cgroup DIR] [--live-env NAME]... [--header-timeout-secs SECS] [--write-capacity N] [--reader-connections N] [--queue-wait-ms MS] [--lock-wait-ms MS]
  order-up-server reconcile-buzz CONFIG ROOT HANDOFF_ID
  order-up-server migrate <status|adopt-baseline|up|down> --database PATH [options]";
const DEFAULT_LISTEN: &str = "127.0.0.1:8741";

#[tokio::main]
async fn main() -> ExitCode {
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

    match run().await {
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

async fn run() -> Result<(), String> {
    let mut listen = DEFAULT_LISTEN.to_string();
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
    let mut reader_connections = DEFAULT_READER_MAX_CONNECTIONS;
    let mut queue_wait = DEFAULT_QUEUE_WAIT;
    let mut lock_wait = DEFAULT_LOCK_WAIT;
    let mut read_write = false;
    let mut controller_enabled = false;
    let mut config_file: Option<PathBuf> = None;
    let mut runtime_override: Option<RuntimeMode> = None;
    let mut api_write_token: Option<String> = None;

    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--listen" => listen = value(&mut args, &arg)?,
            "--db" => db_path = Some(PathBuf::from(value(&mut args, &arg)?)),
            "--restore-from" => restore_from = Some(value(&mut args, &arg)?),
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

    let home = home.ok_or("HOME is not set; pass --home")?;

    // Acquire the exclusive controller lock BEFORE opening runs.sqlite3 read-write
    // so a second controller process never touches SQLite concurrently.
    let controller_lock = match controller_config.as_ref() {
        Some(cfg) => Some(
            ControllerLock::acquire(&cfg.state)
                .map_err(|e| format!("cannot acquire controller lock: {e:#}"))?,
        ),
        None => None,
    };

    let db_path = db_path.unwrap_or_else(|| {
        controller_config
            .as_ref()
            .map(|cfg| cfg.state.join("runs.sqlite3"))
            .unwrap_or_else(|| home.join(".local/state/paseo-lific-kitchen/runs.sqlite3"))
    });
    if let Some(replica) = restore_from {
        restore::restore_if_missing(&db_path, &replica, std::path::Path::new("litestream")).await?;
    }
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
    let limits = controller_config
        .as_ref()
        .map(|cfg| cfg.limits)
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
        let rdb = wdb.read_handle();
        (rdb, Some(wdb), Some(writer))
    } else {
        let ro = sole_writer::ReadOnlyDatabase::open(&db_path, reader_connections)
            .await
            .map_err(|e| format!("cannot open {} read-only: {e}", db_path.display()))?;
        let rdb = OrderUpReadDb::new(ro, order_up_db::OrderUpReadStore);
        (rdb, None, None)
    };

    // Spawn the sole-writer event loop BEFORE startup recovery or HTTP serving so
    // all writes are pumped immediately and drained cleanly only after HTTP and
    // controller workers finish shutting down.
    let writer_shutdown = CancellationToken::new();
    let writer_handle = writer_task.map(|writer| {
        let token = writer_shutdown.clone();
        tokio::spawn(async move { writer.run(token).await })
    });

    let controller = match (controller_config, writer_db.as_ref()) {
        (Some(cfg), Some(wdb)) => {
            let deps = match ControllerDeps::production(cfg, Arc::new(wdb.clone())) {
                Ok(d) => d,
                Err(e) => {
                    shutdown_writer(writer_shutdown, writer_handle, &db).await;
                    return Err(format!("cannot initialize controller dependencies: {e:#}"));
                }
            };
            let ctrl = Arc::new(Controller::new(deps));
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
                            fdb.close().await;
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

    let fallback_registry = match &projects_file {
        Some(path) => std::fs::read_to_string(path)
            .ok()
            .and_then(|raw| ProjectRegistry::from_toml_str(&raw).ok())
            .unwrap_or_default(),
        None => ProjectRegistry::default(),
    };

    if let Some(ref wdb) = writer_db {
        let initial_meta = order_up_core::digest::FleetInstanceMeta::from_registry(
            &fallback_registry,
            instance_owner.as_deref(),
            host_alias.as_deref(),
            public_url.as_deref(),
            wdb.now(),
        );
        if let Err(err) = wdb.sync_fleet_meta(initial_meta).await {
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
    let state = AppState {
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
        metrics,
    };

    let listener = match tokio::net::TcpListener::bind(listen).await {
        Ok(l) => l,
        Err(error) => {
            if let Some(fdb) = forecasts {
                fdb.close().await;
            }
            shutdown_writer(writer_shutdown, writer_handle, &db).await;
            return Err(format!("cannot listen on {listen}: {error}"));
        }
    };
    let mode = if controller.is_some() {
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

    let app_shutdown = CancellationToken::new();
    if let (Some(wdb), Some(path)) = (writer_db.clone(), projects_file.clone()) {
        let token = app_shutdown.clone();
        let owner = instance_owner.clone();
        let alias = host_alias.clone();
        let pub_url = public_url.clone();
        tokio::spawn(async move {
            let mut last_modified = std::fs::metadata(&path)
                .ok()
                .and_then(|m| m.modified().ok());
            let mut interval = tokio::time::interval(Duration::from_secs(30));
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            interval.tick().await;
            loop {
                tokio::select! {
                    () = token.cancelled() => break,
                    _ = interval.tick() => {
                        let next_modified = std::fs::metadata(&path)
                            .ok()
                            .and_then(|m| m.modified().ok());
                        if next_modified.is_some() && next_modified != last_modified {
                            if let Some(reg) = std::fs::read_to_string(&path)
                                .ok()
                                .and_then(|raw| ProjectRegistry::from_toml_str(&raw).ok())
                            {
                                let meta = order_up_core::digest::FleetInstanceMeta::from_registry(
                                    &reg,
                                    owner.as_deref(),
                                    alias.as_deref(),
                                    pub_url.as_deref(),
                                    wdb.now(),
                                );
                                if wdb.sync_fleet_meta(meta).await.is_ok() {
                                    last_modified = next_modified;
                                }
                            }
                        }
                    }
                }
            }
        });
    }
    let signal_token = app_shutdown.clone();
    let signal_db = db.clone();
    let signal_forecasts = forecasts.clone();
    tokio::spawn(async move {
        wait_for_signal().await;
        // Mark `/ready` unready immediately so proxies stop sending traffic while draining.
        signal_db.stop_readiness();
        if let Some(ref fdb) = signal_forecasts {
            fdb.stop_readiness();
        }
        signal_token.cancel();
    });

    let controller_handle = match (controller, controller_lock) {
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

    if let Some(handle) = controller_handle {
        match handle.await {
            Ok(Ok(())) => {}
            Ok(Err(e)) => {
                if exit_err.is_none() {
                    exit_err = Some(format!("controller loop failed: {e:#}"));
                }
            }
            Err(e) => {
                if exit_err.is_none() {
                    exit_err = Some(format!("controller task panicked: {e}"));
                }
            }
        }
    }

    if let Some(fdb) = forecasts {
        fdb.close().await;
    }

    if let Some(handle) = writer_handle {
        writer_shutdown.cancel();
        match handle.await {
            Ok(Ok(())) => {}
            Ok(Err(e)) => {
                if exit_err.is_none() {
                    exit_err = Some(format!("database writer shutdown failed: {e:#}"));
                }
            }
            Err(e) => {
                if exit_err.is_none() {
                    exit_err = Some(format!("database writer task panicked: {e}"));
                }
            }
        }
    } else {
        db.close().await;
    }

    match exit_err {
        Some(msg) => Err(msg),
        None => Ok(()),
    }
}

async fn shutdown_writer<E>(
    writer_shutdown: CancellationToken,
    writer_handle: Option<tokio::task::JoinHandle<Result<(), E>>>,
    db: &OrderUpReadDb,
) {
    if let Some(handle) = writer_handle {
        writer_shutdown.cancel();
        let _ = handle.await;
    } else {
        db.close().await;
    }
}

fn value(args: &mut impl Iterator<Item = String>, flag: &str) -> Result<String, String> {
    args.next()
        .ok_or_else(|| format!("{flag} needs a value\n{USAGE}"))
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
