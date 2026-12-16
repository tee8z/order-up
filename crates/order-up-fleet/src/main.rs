//! CLI entrypoint for the optional `order-up-fleet` aggregator daemon.

use std::net::SocketAddr;
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{bail, Context, Result};
use order_up_fleet::auth::FleetAuthenticator;
use order_up_fleet::config::{AuthPolicyConfig, DeveloperDirectory, EngineConfig, SourceRegistry};
use order_up_fleet::engine::FleetEngine;
use order_up_fleet::server::{router, FleetAppState};
use order_up_fleet::storage::{LocalLtxStore, LtxObjectStore, S3LtxStore};
use tokio_util::sync::CancellationToken;

const USAGE: &str = "usage:
  order-up-fleet [--listen 127.0.0.1:8742] (--local-store DIR | --s3-endpoint URL --s3-bucket BUCKET [--s3-prefix PREFIX] [--s3-region REGION] [--s3-path-style]) --work-dir DIR --auth-config FILE [--developers FILE] [--poll-secs N] [--parquet-debounce-secs N]";

const DEFAULT_LISTEN: &str = "127.0.0.1:8742";

#[tokio::main]
async fn main() -> ExitCode {
    match run().await {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("order-up-fleet: {err:#}");
            ExitCode::from(2)
        }
    }
}

async fn run() -> Result<()> {
    let mut listen =
        std::env::var("ORDER_UP_FLEET_LISTEN").unwrap_or_else(|_| DEFAULT_LISTEN.to_owned());
    let mut local_store: Option<PathBuf> =
        std::env::var_os("ORDER_UP_FLEET_LOCAL_STORE").map(PathBuf::from);
    let mut s3_endpoint: Option<String> = std::env::var("ORDER_UP_FLEET_S3_ENDPOINT").ok();
    let mut s3_bucket: Option<String> = std::env::var("ORDER_UP_FLEET_S3_BUCKET").ok();
    let mut s3_prefix =
        std::env::var("ORDER_UP_FLEET_S3_PREFIX").unwrap_or_else(|_| "order-up".to_owned());
    let mut s3_region =
        std::env::var("ORDER_UP_FLEET_S3_REGION").unwrap_or_else(|_| "us-east-1".to_owned());
    let mut s3_path_style = std::env::var("ORDER_UP_FLEET_S3_PATH_STYLE")
        .ok()
        .is_some_and(|v| matches!(v.as_str(), "1" | "true" | "TRUE" | "yes"));
    let mut work_dir: Option<PathBuf> =
        std::env::var_os("ORDER_UP_FLEET_WORK_DIR").map(PathBuf::from);
    let mut auth_config_path: Option<PathBuf> =
        std::env::var_os("ORDER_UP_FLEET_AUTH_CONFIG").map(PathBuf::from);
    let mut developers_path: Option<PathBuf> =
        std::env::var_os("ORDER_UP_FLEET_DEVELOPERS").map(PathBuf::from);
    let mut poll_secs: u64 = 2;
    let mut parquet_debounce_secs: u64 = 5;

    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--listen" => listen = next_value(&mut args, &arg)?,
            "--local-store" => local_store = Some(PathBuf::from(next_value(&mut args, &arg)?)),
            "--s3-endpoint" => s3_endpoint = Some(next_value(&mut args, &arg)?),
            "--s3-bucket" => s3_bucket = Some(next_value(&mut args, &arg)?),
            "--s3-prefix" => s3_prefix = next_value(&mut args, &arg)?,
            "--s3-region" => s3_region = next_value(&mut args, &arg)?,
            "--s3-path-style" => s3_path_style = true,
            "--work-dir" => work_dir = Some(PathBuf::from(next_value(&mut args, &arg)?)),
            "--auth-config" => auth_config_path = Some(PathBuf::from(next_value(&mut args, &arg)?)),
            "--developers" => developers_path = Some(PathBuf::from(next_value(&mut args, &arg)?)),
            "--poll-secs" => {
                poll_secs = next_value(&mut args, &arg)?
                    .parse::<u64>()
                    .context("invalid --poll-secs")?
                    .clamp(1, 300);
            }
            "--parquet-debounce-secs" => {
                parquet_debounce_secs = next_value(&mut args, &arg)?
                    .parse::<u64>()
                    .context("invalid --parquet-debounce-secs")?
                    .clamp(1, 300);
            }
            "-h" | "--help" => {
                println!("{USAGE}");
                return Ok(());
            }
            other => bail!("unknown argument {other}\n{USAGE}"),
        }
    }

    let addr: SocketAddr = listen
        .parse()
        .with_context(|| format!("invalid --listen address `{listen}`"))?;
    let work_dir = work_dir.ok_or_else(|| anyhow::anyhow!("--work-dir is required\n{USAGE}"))?;
    let auth_path =
        auth_config_path.ok_or_else(|| anyhow::anyhow!("--auth-config is required\n{USAGE}"))?;
    let auth_policy = AuthPolicyConfig::from_file(&auth_path)?;
    let auth = FleetAuthenticator::from_policy(&auth_policy)?;

    let developers = match developers_path {
        Some(ref path) => DeveloperDirectory::from_file(path)?,
        None => DeveloperDirectory::default(),
    };

    let store: Arc<dyn LtxObjectStore> = if let Some(root) = local_store {
        Arc::new(LocalLtxStore::new(root))
    } else if let (Some(endpoint), Some(bucket)) = (s3_endpoint, s3_bucket) {
        let access_key = std::env::var("AWS_ACCESS_KEY_ID")
            .or_else(|_| std::env::var("ORDER_UP_FLEET_S3_ACCESS_KEY_ID"))
            .context(
                "AWS_ACCESS_KEY_ID (or ORDER_UP_FLEET_S3_ACCESS_KEY_ID) is required for S3 store",
            )?;
        let secret_key = std::env::var("AWS_SECRET_ACCESS_KEY")
            .or_else(|_| std::env::var("ORDER_UP_FLEET_S3_SECRET_ACCESS_KEY"))
            .context("AWS_SECRET_ACCESS_KEY (or ORDER_UP_FLEET_S3_SECRET_ACCESS_KEY) is required for S3 store")?;
        let session_token = std::env::var("AWS_SESSION_TOKEN").ok();
        Arc::new(S3LtxStore::new(
            &endpoint,
            bucket,
            s3_prefix,
            s3_region,
            access_key,
            secret_key,
            session_token,
            s3_path_style,
        )?)
    } else {
        bail!(
            "either --local-store DIR or --s3-endpoint URL --s3-bucket BUCKET is required\n{USAGE}"
        );
    };

    let mut cfg = EngineConfig::new(work_dir);
    if auth_policy.sources.is_empty() {
        bail!("no trusted Fleet sources configured; see docs/fleet.md for upgrade steps");
    }
    cfg.sources = SourceRegistry::new(&auth_policy.sources)?;
    cfg.poll_interval = Duration::from_secs(poll_secs);
    cfg.parquet_debounce = Duration::from_secs(parquet_debounce_secs);
    cfg.developers = developers;

    let engine = FleetEngine::new(store, cfg);
    let _ = engine.sync_once().await;
    engine.flush_due_parquet(true).await;

    let shutdown = CancellationToken::new();
    let watcher_shutdown = shutdown.clone();
    let watcher_engine = engine.clone();
    let watcher_handle = tokio::spawn(async move {
        watcher_engine.run_watcher(watcher_shutdown).await;
    });

    let signal_shutdown = shutdown.clone();
    tokio::spawn(async move {
        let _ = tokio::signal::ctrl_c().await;
        signal_shutdown.cancel();
    });

    let listener = tokio::net::TcpListener::bind(addr)
        .await
        .with_context(|| format!("cannot bind {addr}"))?;
    eprintln!("order-up-fleet: serving http://{addr}/");

    let app =
        router(FleetAppState::new(engine, auth).with_policy_file(auth_path, auth_policy.sources));
    axum::serve(listener, app)
        .with_graceful_shutdown(async move {
            shutdown.cancelled().await;
        })
        .await?;

    let _ = watcher_handle.await;
    Ok(())
}

fn next_value(args: &mut impl Iterator<Item = String>, flag: &str) -> Result<String> {
    args.next()
        .ok_or_else(|| anyhow::anyhow!("{flag} requires a value\n{USAGE}"))
}
