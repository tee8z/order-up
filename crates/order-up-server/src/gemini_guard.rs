//! Loopback HTTPS `modelVersion` guard proxy for Antigravity / Gemini CLI (`agy`).
//!
//! Under parallel request bursts (swarming, fan-out reviews/research), Google's
//! Cloud Code Assist endpoint (`daily-cloudcode-pa.googleapis.com/v1internal:streamGenerateContent?alt=sse`)
//! can silently fall back from a frontier model (e.g. `gemini-4-neon-high`) to a
//! lightweight model (`3.1-flash-lite-05-2026`) while still returning HTTP `200 OK`.
//! Because `agy acp` does not surface silent upstream `modelVersion` downgrades on
//! ACP, this wrapper runs an ephemeral per-process loopback `HTTPS_PROXY` scoped
//! solely to the child process:
//!
//! - **Zero concurrency throttling:** every connection runs concurrently so
//!   swarming and parallel fan-outs remain unthrottled.
//! - **Strict inspection allowlist:** only Google Gemini inference hosts are
//!   TLS-inspected; every other `CONNECT` host (OAuth token refresh, GitHub,
//!   tool traffic, etc.) is blindly TCP-tunneled with zero TLS termination.
//! - **Fail-closed on silent downgrade:** on `:streamGenerateContent` /
//!   `:generateContent`, the proxy buffers only until the first SSE `data:` frame
//!   (or JSON body) exposes `modelVersion`. Matching responses flush immediately
//!   and stream verbatim. Mismatches abort the upstream stream before `200 OK`
//!   reaches `agy`, returning `503 UNAVAILABLE` for transient burst retries (up
//!   to `retry_budget`) and `400 FAILED_PRECONDITION` on persistent downgrades so
//!   `agy` and Order Up fail closed immediately.

use std::collections::HashMap;
use std::ffi::OsString;
use std::net::SocketAddr;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::{anyhow, bail, Context, Result};
use order_up_adapters::paseo::{canonical_model_base, model_version_matches};
use ring::rand::{SecureRandom, SystemRandom};
use ring::signature::{EcdsaKeyPair, KeyPair, ECDSA_P256_SHA256_ASN1_SIGNING};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer, ServerName};
use rustls::{ClientConfig, RootCertStore, ServerConfig};
use serde_json::{json, Value};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio_rustls::{TlsAcceptor, TlsConnector};

/// Google Gemini / Cloud Code Assist inference hosts subject to `modelVersion`
/// inspection. All other `CONNECT` targets are blindly TCP-tunneled.
pub const INSPECTED_GEMINI_HOSTS: &[&str] = &[
    "daily-cloudcode-pa.googleapis.com",
    "cloudcode-pa.googleapis.com",
    "aicode.googleapis.com",
    "businessaicode.googleapis.com",
    "generativelanguage.googleapis.com",
];

/// Default number of transient `503 UNAVAILABLE` retries returned to `agy`
/// before escalating a persistent silent downgrade to `400 FAILED_PRECONDITION`.
pub const DEFAULT_RETRY_BUDGET: u32 = 2;

/// Default sliding window for tracking consecutive silent downgrades per model.
pub const DEFAULT_WINDOW_SECS: u64 = 60;

/// Maximum buffered HTTP header bytes on a single inspected request or response.
const MAX_HEADER_BYTES: usize = 64 * 1024;
/// Maximum buffered request body bytes for a single inspected generation call (16 MiB).
const MAX_REQUEST_BODY_BYTES: usize = 16 * 1024 * 1024;
/// Maximum buffered initial response body bytes while waiting for the first
/// SSE `data:` frame (or JSON body) to expose `modelVersion`.
const MAX_SNIFF_BYTES: usize = 256 * 1024;

#[derive(Debug, Clone)]
pub struct GuardConfig {
    pub retry_budget: u32,
    pub window: Duration,
    pub inspected_hosts: Vec<String>,
    /// Test-only override redirecting inspected host dials to a local upstream.
    pub upstream_override: Option<SocketAddr>,
    /// Optional custom upstream trust roots (used by hermetic tests).
    pub upstream_roots: Option<Arc<RootCertStore>>,
}

impl Default for GuardConfig {
    fn default() -> Self {
        Self {
            retry_budget: DEFAULT_RETRY_BUDGET,
            window: Duration::from_secs(DEFAULT_WINDOW_SECS),
            inspected_hosts: INSPECTED_GEMINI_HOSTS
                .iter()
                .map(|h| (*h).to_owned())
                .collect(),
            upstream_override: None,
            upstream_roots: None,
        }
    }
}

#[derive(Debug, Default)]
struct DowngradeTracker {
    entries: Mutex<HashMap<String, (u32, Instant)>>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DowngradeAction {
    Retry503 { attempt: u32 },
    FailClosed400 { attempt: u32 },
}

impl DowngradeTracker {
    fn record_mismatch(
        &self,
        requested_model: &str,
        retry_budget: u32,
        window: Duration,
    ) -> DowngradeAction {
        let key = canonical_model_base(requested_model);
        let now = Instant::now();
        let mut map = self.entries.lock().unwrap_or_else(|e| e.into_inner());
        let entry = map.entry(key).or_insert((0, now));
        if now.duration_since(entry.1) > window {
            entry.0 = 0;
            entry.1 = now;
        }
        entry.0 = entry.0.saturating_add(1);
        entry.1 = now;
        if entry.0 <= retry_budget {
            DowngradeAction::Retry503 { attempt: entry.0 }
        } else {
            DowngradeAction::FailClosed400 { attempt: entry.0 }
        }
    }

    fn record_match(&self, requested_model: &str) {
        let key = canonical_model_base(requested_model);
        let mut map = self.entries.lock().unwrap_or_else(|e| e.into_inner());
        map.remove(&key);
    }
}

struct GuardState {
    config: GuardConfig,
    acceptor: TlsAcceptor,
    connector: TlsConnector,
    tracker: DowngradeTracker,
}

/// Running loopback guard server handle.
pub struct RunningGuard {
    pub addr: SocketAddr,
    pub ca_bundle_path: PathBuf,
    pub cert_pem: String,
    _tempdir: tempfile::TempDir,
    shutdown_tx: Option<tokio::sync::oneshot::Sender<()>>,
    task: tokio::task::JoinHandle<()>,
}

impl RunningGuard {
    pub fn proxy_url(&self) -> String {
        format!("http://{}", self.addr)
    }

    pub async fn shutdown(mut self) {
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
        let _ = self.task.await;
    }
}

/// Entrypoint for `order-up gemini-guard [--retry-budget N] [--window-secs N] -- <cmd> [args...]`.
pub async fn run_cli(args: Vec<OsString>) -> Result<ExitCode> {
    let mut retry_budget = DEFAULT_RETRY_BUDGET;
    let mut window_secs = DEFAULT_WINDOW_SECS;
    let mut iter = args.into_iter().peekable();
    let mut command: Vec<OsString> = Vec::new();

    while let Some(arg) = iter.next() {
        let s = arg.to_string_lossy();
        match s.as_ref() {
            "--help" | "-h" => {
                println!(
                    "Usage: order-up gemini-guard [--retry-budget N] [--window-secs N] -- <command> [args...]\n\
                     \n\
                     Runs <command> behind a loopback HTTPS modelVersion guard proxy scoped to Google\n\
                     Gemini inference hosts. Non-Gemini hosts are blindly TCP-tunneled."
                );
                return Ok(ExitCode::SUCCESS);
            }
            "--retry-budget" => {
                let val = iter
                    .next()
                    .ok_or_else(|| anyhow!("--retry-budget requires a numeric argument"))?;
                retry_budget = val
                    .to_string_lossy()
                    .parse::<u32>()
                    .context("invalid --retry-budget")?;
            }
            "--window-secs" => {
                let val = iter
                    .next()
                    .ok_or_else(|| anyhow!("--window-secs requires a numeric argument"))?;
                window_secs = val
                    .to_string_lossy()
                    .parse::<u64>()
                    .context("invalid --window-secs")?;
            }
            "--" => {
                command.extend(iter);
                break;
            }
            other if other.starts_with('-') => {
                bail!("unknown flag `{other}` (pass `--` before the wrapped command)");
            }
            _ => {
                command.push(arg);
                command.extend(iter);
                break;
            }
        }
    }

    let Some((program, child_args)) = command.split_first() else {
        bail!("missing command to execute (usage: order-up gemini-guard -- <command> [args...])");
    };

    let guard = start_guard(GuardConfig {
        retry_budget,
        window: Duration::from_secs(window_secs),
        ..GuardConfig::default()
    })
    .await?;

    let proxy_url = guard.proxy_url();
    let mut child = tokio::process::Command::new(program)
        .args(child_args)
        .env("HTTPS_PROXY", &proxy_url)
        .env("https_proxy", &proxy_url)
        .env("SSL_CERT_FILE", &guard.ca_bundle_path)
        .spawn()
        .with_context(|| format!("failed to spawn {}", program.to_string_lossy()))?;

    let status = wait_with_signal_forwarding(&mut child).await?;
    guard.shutdown().await;
    Ok(exit_code_from_status(status))
}

#[cfg(unix)]
async fn wait_with_signal_forwarding(
    child: &mut tokio::process::Child,
) -> Result<std::process::ExitStatus> {
    use tokio::signal::unix::{signal, SignalKind};
    let mut sigterm = signal(SignalKind::terminate())?;
    let mut sigint = signal(SignalKind::interrupt())?;
    loop {
        tokio::select! {
            res = child.wait() => return res.context("failed waiting for wrapped child"),
            _ = sigterm.recv() => {
                if let Some(pid) = child.id() {
                    // SAFETY: `pid` is a valid child PID owned by this process.
                    unsafe { libc::kill(pid as libc::pid_t, libc::SIGTERM); }
                }
            }
            _ = sigint.recv() => {
                if let Some(pid) = child.id() {
                    // SAFETY: `pid` is a valid child PID owned by this process.
                    unsafe { libc::kill(pid as libc::pid_t, libc::SIGINT); }
                }
            }
        }
    }
}

#[cfg(not(unix))]
async fn wait_with_signal_forwarding(
    child: &mut tokio::process::Child,
) -> Result<std::process::ExitStatus> {
    child
        .wait()
        .await
        .context("failed waiting for wrapped child")
}

fn exit_code_from_status(status: std::process::ExitStatus) -> ExitCode {
    if let Some(code) = status.code() {
        return ExitCode::from((code & 0xff) as u8);
    }
    #[cfg(unix)]
    {
        use std::os::unix::process::ExitStatusExt;
        if let Some(sig) = status.signal() {
            return ExitCode::from(((128 + sig) & 0xff) as u8);
        }
    }
    ExitCode::FAILURE
}

/// Start the loopback guard server on `127.0.0.1:0` with a freshly generated
/// ephemeral ECDSA P-256 CA and signed leaf certificate covering
/// `config.inspected_hosts`.
pub async fn start_guard(config: GuardConfig) -> Result<RunningGuard> {
    #[allow(deprecated)]
    let _ = rustls::crypto::ring::default_provider().install_default();

    let bundle = generate_ephemeral_ca_and_leaf(&config.inspected_hosts)?;
    let server_cfg = ServerConfig::builder()
        .with_no_client_auth()
        .with_single_cert(
            vec![bundle.leaf_cert_der, bundle.ca_cert_der],
            PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(bundle.leaf_pkcs8_der)),
        )
        .context("failed to build guard TLS ServerConfig")?;

    let roots = match &config.upstream_roots {
        Some(custom) => Arc::clone(custom),
        None => Arc::new(load_system_root_store()?),
    };
    let client_cfg = ClientConfig::builder()
        .with_root_certificates(roots)
        .with_no_client_auth();

    let tempdir = tempfile::Builder::new()
        .prefix("order-up-gemini-guard-")
        .tempdir()
        .context("failed to create guard tempdir")?;
    std::fs::set_permissions(tempdir.path(), std::fs::Permissions::from_mode(0o700))?;
    let ca_bundle_path = tempdir.path().join("ca-bundle.pem");
    write_combined_ca_bundle(&ca_bundle_path, &bundle.ca_cert_pem)?;

    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .context("failed to bind loopback guard listener")?;
    let addr = listener.local_addr()?;

    let state = Arc::new(GuardState {
        config,
        acceptor: TlsAcceptor::from(Arc::new(server_cfg)),
        connector: TlsConnector::from(Arc::new(client_cfg)),
        tracker: DowngradeTracker::default(),
    });

    let (shutdown_tx, mut shutdown_rx) = tokio::sync::oneshot::channel();
    let task = tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = &mut shutdown_rx => break,
                accepted = listener.accept() => {
                    let Ok((stream, _peer)) = accepted else {
                        break;
                    };
                    let st = Arc::clone(&state);
                    tokio::spawn(async move {
                        if let Err(err) = handle_client(stream, st).await {
                            tracing::debug!(error = %err, "gemini-guard connection closed");
                        }
                    });
                }
            }
        }
    });

    Ok(RunningGuard {
        addr,
        ca_bundle_path,
        cert_pem: bundle.ca_cert_pem,
        _tempdir: tempdir,
        shutdown_tx: Some(shutdown_tx),
        task,
    })
}

fn load_system_root_store() -> Result<RootCertStore> {
    let mut store = RootCertStore::empty();
    let native = rustls_native_certs::load_native_certs();
    let mut added = 0usize;
    for cert in native.certs {
        if store.add(cert).is_ok() {
            added += 1;
        }
    }
    if added == 0 {
        bail!("no system root certificates loaded for gemini-guard upstream TLS");
    }
    Ok(store)
}

fn write_combined_ca_bundle(dest: &Path, ephemeral_pem: &str) -> Result<()> {
    let mut combined = Vec::new();
    let mut candidates: Vec<PathBuf> = Vec::new();
    if let Some(existing) = std::env::var_os("SSL_CERT_FILE") {
        if !existing.is_empty() {
            candidates.push(PathBuf::from(existing));
        }
    }
    for path in [
        "/etc/ssl/certs/ca-certificates.crt",
        "/etc/ssl/certs/ca-bundle.crt",
        "/etc/pki/tls/certs/ca-bundle.crt",
        "/etc/ssl/ca-bundle.pem",
    ] {
        candidates.push(PathBuf::from(path));
    }
    for path in candidates {
        if let Ok(bytes) = std::fs::read(&path) {
            if !bytes.is_empty() {
                combined.extend_from_slice(&bytes);
                if !combined.ends_with(b"\n") {
                    combined.push(b'\n');
                }
                break;
            }
        }
    }
    combined.extend_from_slice(ephemeral_pem.as_bytes());
    std::fs::write(dest, &combined).context("failed to write combined CA bundle")?;
    std::fs::set_permissions(dest, std::fs::Permissions::from_mode(0o600))?;
    Ok(())
}

async fn handle_client(mut stream: TcpStream, state: Arc<GuardState>) -> Result<()> {
    let header_bytes = read_until_double_crlf(&mut stream, MAX_HEADER_BYTES).await?;
    let header_str =
        std::str::from_utf8(&header_bytes).map_err(|_| anyhow!("non-UTF8 proxy request header"))?;
    let first_line = header_str.lines().next().unwrap_or_default();
    let mut parts = first_line.split_whitespace();
    let method = parts.next().unwrap_or_default();
    let target = parts.next().unwrap_or_default();
    if method != "CONNECT" || target.is_empty() {
        let _ = stream
            .write_all(b"HTTP/1.1 405 Method Not Allowed\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
            .await;
        return Ok(());
    }

    let (host, port) = parse_host_port(target)?;
    let should_inspect = state
        .config
        .inspected_hosts
        .iter()
        .any(|h| h.eq_ignore_ascii_case(&host));

    if !should_inspect {
        let mut upstream = TcpStream::connect((host.as_str(), port))
            .await
            .with_context(|| format!("failed to connect passthrough target {host}:{port}"))?;
        stream
            .write_all(b"HTTP/1.1 200 Connection Established\r\n\r\n")
            .await?;
        let _ = tokio::io::copy_bidirectional(&mut stream, &mut upstream).await;
        return Ok(());
    }

    stream
        .write_all(b"HTTP/1.1 200 Connection Established\r\n\r\n")
        .await?;
    let mut client_tls = state
        .acceptor
        .accept(stream)
        .await
        .context("client TLS handshake with gemini-guard failed")?;

    handle_inspected_http(&mut client_tls, &host, port, &state).await
}

fn parse_host_port(target: &str) -> Result<(String, u16)> {
    let (host, port_str) = target
        .rsplit_once(':')
        .ok_or_else(|| anyhow!("invalid CONNECT target `{target}`"))?;
    let host = host.trim_matches(|c| c == '[' || c == ']');
    let port: u16 = port_str
        .parse()
        .with_context(|| format!("invalid CONNECT port in `{target}`"))?;
    if host.is_empty() {
        bail!("empty CONNECT host");
    }
    Ok((host.to_owned(), port))
}

async fn handle_inspected_http<S>(
    client: &mut S,
    host: &str,
    port: u16,
    state: &GuardState,
) -> Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let Some(req) = read_http_request(client).await? else {
        return Ok(());
    };
    let is_generation = req.method.eq_ignore_ascii_case("POST")
        && (req.path.contains(":streamGenerateContent") || req.path.contains(":generateContent"));
    let requested_model = if is_generation {
        extract_requested_model(&req.path, &req.body)
    } else {
        None
    };

    let upstream_tcp = match state.config.upstream_override {
        Some(override_addr) => TcpStream::connect(override_addr).await?,
        None => TcpStream::connect((host, port)).await?,
    };
    let server_name = ServerName::try_from(host.to_owned())
        .map_err(|_| anyhow!("invalid upstream SNI host `{host}`"))?;
    let mut upstream = state
        .connector
        .connect(server_name, upstream_tcp)
        .await
        .with_context(|| format!("upstream TLS handshake failed for {host}"))?;

    let forward_bytes = build_forward_request(&req, is_generation);
    upstream.write_all(&forward_bytes).await?;

    if !is_generation || requested_model.is_none() {
        let _ = tokio::io::copy(&mut upstream, client).await;
        let _ = client.shutdown().await;
        return Ok(());
    }

    let requested_model = requested_model.unwrap();
    // Read upstream response status + headers before forwarding anything to `agy`.
    let (resp_headers_raw, initial_body, status_code, is_chunked) =
        read_response_headers(&mut upstream).await?;

    if !(200..300).contains(&status_code) {
        client.write_all(&resp_headers_raw).await?;
        if !initial_body.is_empty() {
            client.write_all(&initial_body).await?;
        }
        let _ = tokio::io::copy(&mut upstream, client).await;
        let _ = client.shutdown().await;
        return Ok(());
    }

    let mut body_buf = initial_body;
    let mut served_model = extract_served_model(&body_buf, is_chunked);
    let mut chunk_buf = [0u8; 8192];

    while served_model.is_none() && body_buf.len() < MAX_SNIFF_BYTES {
        let n = upstream.read(&mut chunk_buf).await?;
        if n == 0 {
            break;
        }
        body_buf.extend_from_slice(&chunk_buf[..n]);
        served_model = extract_served_model(&body_buf, is_chunked);
    }

    if let Some(served) = served_model {
        if !model_version_matches(&requested_model, &served) {
            // Abort upstream immediately before flushing any 200 OK bytes to `agy`.
            drop(upstream);
            let action = state.tracker.record_mismatch(
                &requested_model,
                state.config.retry_budget,
                state.config.window,
            );
            let (http_status, reason_phrase, rpc_status, msg) = match action {
                DowngradeAction::Retry503 { attempt } => (
                    503u16,
                    "Service Unavailable",
                    "UNAVAILABLE",
                    format!(
                        "Transient silent model downgrade rejected (attempt {attempt}): requested {requested_model}, upstream served {served}"
                    ),
                ),
                DowngradeAction::FailClosed400 { .. } => (
                    400u16,
                    "Bad Request",
                    "FAILED_PRECONDITION",
                    format!(
                        "Silent model downgrade rejected: requested {requested_model}, upstream served {served}"
                    ),
                ),
            };
            eprintln!(
                "order-up gemini-guard: silent model downgrade rejected: requested={requested_model} served={served} status={http_status}"
            );
            let body = json!({
                "error": {
                    "code": http_status,
                    "message": msg,
                    "status": rpc_status,
                }
            })
            .to_string();
            let resp = format!(
                "HTTP/1.1 {http_status} {reason_phrase}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            client.write_all(resp.as_bytes()).await?;
            client.flush().await?;
            let _ = client.shutdown().await;
            return Ok(());
        }
        state.tracker.record_match(&requested_model);
    }

    // Verified match (or non-JSON/no modelVersion within sniff cap): flush
    // buffered bytes and stream the rest of the response transparently.
    client.write_all(&resp_headers_raw).await?;
    if !body_buf.is_empty() {
        client.write_all(&body_buf).await?;
    }
    let _ = tokio::io::copy(&mut upstream, client).await;
    let _ = client.shutdown().await;
    Ok(())
}

struct ParsedHttpRequest {
    method: String,
    path: String,
    version: String,
    headers: Vec<(String, String)>,
    body: Vec<u8>,
}

async fn read_until_double_crlf<R: AsyncRead + Unpin>(
    reader: &mut R,
    max_bytes: usize,
) -> Result<Vec<u8>> {
    let mut buf = Vec::with_capacity(1024);
    let mut byte = [0u8; 1];
    while buf.len() < max_bytes {
        let n = reader.read(&mut byte).await?;
        if n == 0 {
            if buf.is_empty() {
                bail!("unexpected EOF reading HTTP headers");
            }
            break;
        }
        buf.push(byte[0]);
        if buf.ends_with(b"\r\n\r\n") {
            return Ok(buf);
        }
    }
    bail!("HTTP headers exceeded {max_bytes} bytes");
}

async fn read_http_request<R: AsyncRead + Unpin>(
    reader: &mut R,
) -> Result<Option<ParsedHttpRequest>> {
    let mut buf = Vec::with_capacity(4096);
    let mut tmp = [0u8; 4096];
    let header_end = loop {
        if let Some(pos) = find_double_crlf(&buf) {
            break pos;
        }
        if buf.len() >= MAX_HEADER_BYTES {
            bail!("HTTP request headers exceeded limit");
        }
        let n = reader.read(&mut tmp).await?;
        if n == 0 {
            if buf.is_empty() {
                return Ok(None);
            }
            bail!("unexpected EOF while reading HTTP request headers");
        }
        buf.extend_from_slice(&tmp[..n]);
    };

    let head = std::str::from_utf8(&buf[..header_end])
        .map_err(|_| anyhow!("non-UTF8 HTTP request headers"))?;
    let mut lines = head.split("\r\n");
    let req_line = lines.next().unwrap_or_default();
    let mut req_parts = req_line.split_whitespace();
    let method = req_parts
        .next()
        .ok_or_else(|| anyhow!("missing HTTP method"))?
        .to_owned();
    let path = req_parts
        .next()
        .ok_or_else(|| anyhow!("missing HTTP path"))?
        .to_owned();
    let version = req_parts.next().unwrap_or("HTTP/1.1").to_owned();

    let mut headers = Vec::new();
    let mut content_length: usize = 0;
    let mut is_chunked = false;
    for line in lines {
        if let Some((k, v)) = line.split_once(':') {
            let k_trim = k.trim();
            let v_trim = v.trim();
            if k_trim.eq_ignore_ascii_case("content-length") {
                content_length = v_trim.parse::<usize>().unwrap_or(0);
            } else if k_trim.eq_ignore_ascii_case("transfer-encoding")
                && v_trim.to_ascii_lowercase().contains("chunked")
            {
                is_chunked = true;
            }
            headers.push((k_trim.to_owned(), v_trim.to_owned()));
        }
    }

    let mut rest = buf.split_off(header_end + 4);
    let body = if is_chunked {
        read_chunked_body(reader, rest, MAX_REQUEST_BODY_BYTES).await?
    } else {
        if content_length > MAX_REQUEST_BODY_BYTES {
            bail!("HTTP request body exceeds limit");
        }
        while rest.len() < content_length {
            let need = (content_length - rest.len()).min(tmp.len());
            let n = reader.read(&mut tmp[..need]).await?;
            if n == 0 {
                break;
            }
            rest.extend_from_slice(&tmp[..n]);
        }
        rest.truncate(content_length);
        rest
    };

    Ok(Some(ParsedHttpRequest {
        method,
        path,
        version,
        headers,
        body,
    }))
}

async fn read_chunked_body<R: AsyncRead + Unpin>(
    reader: &mut R,
    mut buf: Vec<u8>,
    max_bytes: usize,
) -> Result<Vec<u8>> {
    let mut out = Vec::new();
    let mut tmp = [0u8; 4096];
    loop {
        let crlf = loop {
            if let Some(pos) = find_crlf(&buf) {
                break pos;
            }
            let n = reader.read(&mut tmp).await?;
            if n == 0 {
                return Ok(out);
            }
            buf.extend_from_slice(&tmp[..n]);
        };
        let size_line =
            std::str::from_utf8(&buf[..crlf]).map_err(|_| anyhow!("invalid chunked size line"))?;
        let size_hex = size_line.split(';').next().unwrap_or("").trim();
        let size = usize::from_str_radix(size_hex, 16)
            .map_err(|_| anyhow!("invalid chunk hex size `{size_hex}`"))?;
        buf.drain(..crlf + 2);
        if size == 0 {
            return Ok(out);
        }
        if out.len().saturating_add(size) > max_bytes {
            bail!("chunked request body exceeds limit");
        }
        while buf.len() < size + 2 {
            let n = reader.read(&mut tmp).await?;
            if n == 0 {
                break;
            }
            buf.extend_from_slice(&tmp[..n]);
        }
        let take = size.min(buf.len());
        out.extend_from_slice(&buf[..take]);
        let drain = (size + 2).min(buf.len());
        buf.drain(..drain);
    }
}

fn build_forward_request(req: &ParsedHttpRequest, strip_compression: bool) -> Vec<u8> {
    let mut out = Vec::with_capacity(512 + req.body.len());
    out.extend_from_slice(format!("{} {} {}\r\n", req.method, req.path, req.version).as_bytes());
    for (k, v) in &req.headers {
        if k.eq_ignore_ascii_case("connection")
            || k.eq_ignore_ascii_case("proxy-connection")
            || k.eq_ignore_ascii_case("transfer-encoding")
            || k.eq_ignore_ascii_case("content-length")
            || (strip_compression && k.eq_ignore_ascii_case("accept-encoding"))
        {
            continue;
        }
        out.extend_from_slice(format!("{k}: {v}\r\n").as_bytes());
    }
    if strip_compression {
        out.extend_from_slice(b"Accept-Encoding: identity\r\n");
    }
    out.extend_from_slice(format!("Content-Length: {}\r\n", req.body.len()).as_bytes());
    out.extend_from_slice(b"Connection: close\r\n\r\n");
    out.extend_from_slice(&req.body);
    out
}

async fn read_response_headers<R: AsyncRead + Unpin>(
    reader: &mut R,
) -> Result<(Vec<u8>, Vec<u8>, u16, bool)> {
    let mut buf = Vec::with_capacity(4096);
    let mut tmp = [0u8; 4096];
    let header_end = loop {
        if let Some(pos) = find_double_crlf(&buf) {
            break pos;
        }
        if buf.len() >= MAX_HEADER_BYTES {
            bail!("upstream HTTP response headers exceeded limit");
        }
        let n = reader.read(&mut tmp).await?;
        if n == 0 {
            bail!("unexpected EOF reading upstream HTTP response headers");
        }
        buf.extend_from_slice(&tmp[..n]);
    };

    let rest = buf.split_off(header_end + 4);
    let head = std::str::from_utf8(&buf[..header_end])
        .map_err(|_| anyhow!("non-UTF8 upstream HTTP response headers"))?;
    let mut lines = head.split("\r\n");
    let status_line = lines.next().unwrap_or_default();
    let status_code = status_line
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse::<u16>().ok())
        .unwrap_or(502);
    let is_chunked = lines.any(|line| {
        line.split_once(':').is_some_and(|(k, v)| {
            k.trim().eq_ignore_ascii_case("transfer-encoding")
                && v.to_ascii_lowercase().contains("chunked")
        })
    });
    Ok((buf, rest, status_code, is_chunked))
}

fn find_double_crlf(buf: &[u8]) -> Option<usize> {
    buf.windows(4).position(|w| w == b"\r\n\r\n")
}

fn find_crlf(buf: &[u8]) -> Option<usize> {
    buf.windows(2).position(|w| w == b"\r\n")
}

/// Extract the requested model ID from either the JSON body's top-level `model`
/// field (Cloud Code Assist `/v1internal:streamGenerateContent`) or the URL path
/// (`/v1beta/models/<model>:streamGenerateContent`).
pub fn extract_requested_model(path: &str, body: &[u8]) -> Option<String> {
    if let Ok(Value::Object(map)) = serde_json::from_slice::<Value>(body) {
        if let Some(model) = map
            .get("model")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            return Some(model.to_owned());
        }
    }
    let path_only = path.split('?').next().unwrap_or(path);
    if let Some((_, tail)) = path_only.rsplit_once("/models/") {
        if let Some((model, _action)) = tail.split_once(':') {
            let trimmed = model.trim();
            if !trimmed.is_empty() {
                return Some(trimmed.to_owned());
            }
        }
    }
    None
}

/// Decode complete chunks (plus any partial in-flight chunk payload) from a
/// chunked HTTP response prefix for inspection only.
fn decode_chunked_prefix(raw: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(raw.len());
    let mut pos = 0usize;
    while pos < raw.len() {
        let Some(rel_crlf) = find_crlf(&raw[pos..]) else {
            break;
        };
        let size_line = match std::str::from_utf8(&raw[pos..pos + rel_crlf]) {
            Ok(s) => s,
            Err(_) => break,
        };
        let size_hex = size_line.split(';').next().unwrap_or("").trim();
        let Ok(size) = usize::from_str_radix(size_hex, 16) else {
            break;
        };
        pos += rel_crlf + 2;
        if size == 0 {
            break;
        }
        let avail = (raw.len() - pos).min(size);
        out.extend_from_slice(&raw[pos..pos + avail]);
        if avail < size {
            break;
        }
        pos += size;
        if raw[pos..].starts_with(b"\r\n") {
            pos += 2;
        } else {
            break;
        }
    }
    out
}

/// Extract the upstream served `modelVersion` from either SSE `data:` frames or
/// a plain JSON response body.
pub fn extract_served_model(raw_body: &[u8], is_chunked: bool) -> Option<String> {
    let decoded_storage;
    let payload: &[u8] = if is_chunked {
        decoded_storage = decode_chunked_prefix(raw_body);
        &decoded_storage
    } else {
        raw_body
    };
    let text = std::str::from_utf8(payload).ok()?;

    // SSE format: scan complete `data: {...}` lines.
    for line in text.lines() {
        let trimmed = line.trim();
        if let Some(json_part) = trimmed.strip_prefix("data:") {
            let json_part = json_part.trim();
            if json_part.is_empty() || json_part == "[DONE]" {
                continue;
            }
            if let Ok(val) = serde_json::from_str::<Value>(json_part) {
                if let Some(m) = model_version_from_json(&val) {
                    return Some(m.to_owned());
                }
            }
        }
    }

    // Non-SSE JSON response body.
    if let Ok(val) = serde_json::from_str::<Value>(text.trim()) {
        if let Some(m) = model_version_from_json(&val) {
            return Some(m.to_owned());
        }
    }
    None
}

fn model_version_from_json(val: &Value) -> Option<&str> {
    val.pointer("/response/modelVersion")
        .or_else(|| val.get("modelVersion"))
        .or_else(|| val.pointer("/response/model_version"))
        .or_else(|| val.get("model_version"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
}

// ---------------------------------------------------------------------------
// Minimal pure-Rust X.509 v3 self-signed ECDSA P-256 certificate generator
// (zero external dependencies beyond `ring` already in Cargo.lock).
// ---------------------------------------------------------------------------

struct EphemeralCertBundle {
    ca_cert_der: CertificateDer<'static>,
    ca_cert_pem: String,
    leaf_cert_der: CertificateDer<'static>,
    leaf_pkcs8_der: Vec<u8>,
}

fn generate_ephemeral_ca_and_leaf(dns_names: &[String]) -> Result<EphemeralCertBundle> {
    let rng = SystemRandom::new();
    let ca_pkcs8 = EcdsaKeyPair::generate_pkcs8(&ECDSA_P256_SHA256_ASN1_SIGNING, &rng)
        .map_err(|_| anyhow!("failed to generate ephemeral CA ECDSA P-256 key"))?;
    let ca_key = EcdsaKeyPair::from_pkcs8(&ECDSA_P256_SHA256_ASN1_SIGNING, ca_pkcs8.as_ref(), &rng)
        .map_err(|_| anyhow!("failed to parse generated CA ECDSA key"))?;

    let leaf_pkcs8 = EcdsaKeyPair::generate_pkcs8(&ECDSA_P256_SHA256_ASN1_SIGNING, &rng)
        .map_err(|_| anyhow!("failed to generate ephemeral leaf ECDSA P-256 key"))?;
    let leaf_key =
        EcdsaKeyPair::from_pkcs8(&ECDSA_P256_SHA256_ASN1_SIGNING, leaf_pkcs8.as_ref(), &rng)
            .map_err(|_| anyhow!("failed to parse generated leaf ECDSA key"))?;

    let mut ca_serial = [0u8; 8];
    let mut leaf_serial = [0u8; 8];
    rng.fill(&mut ca_serial)
        .map_err(|_| anyhow!("failed to generate CA cert serial"))?;
    rng.fill(&mut leaf_serial)
        .map_err(|_| anyhow!("failed to generate leaf cert serial"))?;
    ca_serial[0] = (ca_serial[0] & 0x7f) | 0x01;
    leaf_serial[0] = (leaf_serial[0] & 0x7f) | 0x02;

    let now = time::OffsetDateTime::now_utc();
    let not_before = format_utc_time(now - time::Duration::hours(1))?;
    let not_after = format_utc_time(now + time::Duration::hours(24))?;

    // OID 1.2.840.10045.4.3.2 (ecdsa-with-SHA256)
    let sig_alg = der_sequence(&[der_oid(&[0x2a, 0x86, 0x48, 0xce, 0x3d, 0x04, 0x03, 0x02])]);

    let cn_name = |cn: &str| {
        let cn_oid = der_oid(&[0x55, 0x04, 0x03]);
        let cn_val = der_utf8_string(cn);
        der_sequence(&[der_set(&[der_sequence(&[cn_oid, cn_val])])])
    };
    let ca_name = cn_name("order-up-gemini-guard-ca");
    let leaf_name = cn_name("order-up-gemini-guard");

    // SubjectPublicKeyInfo: id-ecPublicKey (1.2.840.10045.2.1) + prime256v1 (1.2.840.10045.3.1.7)
    let ec_pub_alg = der_sequence(&[
        der_oid(&[0x2a, 0x86, 0x48, 0xce, 0x3d, 0x02, 0x01]),
        der_oid(&[0x2a, 0x86, 0x48, 0xce, 0x3d, 0x03, 0x01, 0x07]),
    ]);
    let ca_spki = der_sequence(&[
        ec_pub_alg.clone(),
        der_bit_string(ca_key.public_key().as_ref()),
    ]);
    let leaf_spki = der_sequence(&[ec_pub_alg, der_bit_string(leaf_key.public_key().as_ref())]);

    // Root CA extensions: BasicConstraints(CA:TRUE), KeyUsage(keyCertSign | cRLSign)
    let ca_basic_constraints = der_sequence(&[
        der_oid(&[0x55, 0x1d, 0x13]),
        der_bool(true),
        der_octet_string(&der_sequence(&[der_bool(true)])),
    ]);
    let ca_key_usage = der_sequence(&[
        der_oid(&[0x55, 0x1d, 0x0f]),
        der_bool(true),
        der_octet_string(&[0x03, 0x02, 0x01, 0x06]),
    ]);
    let ca_extensions = der_explicit(3, &der_sequence(&[ca_basic_constraints, ca_key_usage]));

    let ca_tbs = der_sequence(&[
        der_explicit(0, &der_integer(&[0x02])), // v3
        der_integer(&ca_serial),
        sig_alg.clone(),
        ca_name.clone(),
        der_sequence(&[not_before.clone(), not_after.clone()]),
        ca_name.clone(),
        ca_spki,
        ca_extensions,
    ]);
    let ca_sig = ca_key
        .sign(&rng, &ca_tbs)
        .map_err(|_| anyhow!("failed to sign ephemeral CA certificate"))?;
    let ca_cert_bytes = der_sequence(&[ca_tbs, sig_alg.clone(), der_bit_string(ca_sig.as_ref())]);
    let ca_cert_pem = encode_pem("CERTIFICATE", &ca_cert_bytes);

    // Leaf server extensions: BasicConstraints(CA:FALSE), KeyUsage(digitalSignature),
    // ExtKeyUsage(serverAuth), SubjectAltName(dNSName...).
    let leaf_basic_constraints = der_sequence(&[
        der_oid(&[0x55, 0x1d, 0x13]),
        der_bool(true),
        der_octet_string(&der_sequence(&[])),
    ]);
    let leaf_key_usage = der_sequence(&[
        der_oid(&[0x55, 0x1d, 0x0f]),
        der_bool(true),
        der_octet_string(&[0x03, 0x02, 0x07, 0x80]),
    ]);
    let eku = der_sequence(&[
        der_oid(&[0x55, 0x1d, 0x25]),
        der_octet_string(&der_sequence(&[der_oid(&[
            0x2b, 0x06, 0x01, 0x05, 0x05, 0x07, 0x03, 0x01,
        ])])),
    ]);
    let san_entries: Vec<Vec<u8>> = dns_names
        .iter()
        .map(|dns| der_tag(0x82, dns.as_bytes()))
        .collect();
    let san = der_sequence(&[
        der_oid(&[0x55, 0x1d, 0x11]),
        der_octet_string(&der_sequence(&san_entries)),
    ]);
    let leaf_extensions = der_explicit(
        3,
        &der_sequence(&[leaf_basic_constraints, leaf_key_usage, eku, san]),
    );

    let leaf_tbs = der_sequence(&[
        der_explicit(0, &der_integer(&[0x02])), // v3
        der_integer(&leaf_serial),
        sig_alg.clone(),
        ca_name,
        der_sequence(&[not_before, not_after]),
        leaf_name,
        leaf_spki,
        leaf_extensions,
    ]);
    let leaf_sig = ca_key
        .sign(&rng, &leaf_tbs)
        .map_err(|_| anyhow!("failed to sign ephemeral leaf certificate"))?;
    let leaf_cert_bytes = der_sequence(&[leaf_tbs, sig_alg, der_bit_string(leaf_sig.as_ref())]);

    Ok(EphemeralCertBundle {
        ca_cert_der: CertificateDer::from(ca_cert_bytes),
        ca_cert_pem,
        leaf_cert_der: CertificateDer::from(leaf_cert_bytes),
        leaf_pkcs8_der: leaf_pkcs8.as_ref().to_vec(),
    })
}

fn format_utc_time(dt: time::OffsetDateTime) -> Result<Vec<u8>> {
    let year = dt.year();
    let s = format!(
        "{:02}{:02}{:02}{:02}{:02}{:02}Z",
        year % 100,
        u8::from(dt.month()),
        dt.day(),
        dt.hour(),
        dt.minute(),
        dt.second()
    );
    Ok(der_tag(0x17, s.as_bytes()))
}

fn der_tag(tag: u8, content: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(1 + 5 + content.len());
    out.push(tag);
    let len = content.len();
    if len < 0x80 {
        out.push(len as u8);
    } else {
        let mut len_bytes = Vec::new();
        let mut rem = len;
        while rem > 0 {
            len_bytes.push((rem & 0xff) as u8);
            rem >>= 8;
        }
        len_bytes.reverse();
        out.push(0x80 | (len_bytes.len() as u8));
        out.extend_from_slice(&len_bytes);
    }
    out.extend_from_slice(content);
    out
}

fn der_sequence(items: &[Vec<u8>]) -> Vec<u8> {
    let body: Vec<u8> = items.iter().flat_map(|v| v.iter().copied()).collect();
    der_tag(0x30, &body)
}

fn der_set(items: &[Vec<u8>]) -> Vec<u8> {
    let body: Vec<u8> = items.iter().flat_map(|v| v.iter().copied()).collect();
    der_tag(0x31, &body)
}

fn der_explicit(tag_num: u8, inner: &[u8]) -> Vec<u8> {
    der_tag(0xa0 | tag_num, inner)
}

fn der_integer(bytes: &[u8]) -> Vec<u8> {
    let mut trimmed = bytes;
    while trimmed.len() > 1 && trimmed[0] == 0 && (trimmed[1] & 0x80) == 0 {
        trimmed = &trimmed[1..];
    }
    if trimmed.first().is_some_and(|b| (b & 0x80) != 0) {
        let mut prefixed = Vec::with_capacity(trimmed.len() + 1);
        prefixed.push(0x00);
        prefixed.extend_from_slice(trimmed);
        der_tag(0x02, &prefixed)
    } else {
        der_tag(0x02, trimmed)
    }
}

fn der_oid(encoded: &[u8]) -> Vec<u8> {
    der_tag(0x06, encoded)
}

fn der_bool(val: bool) -> Vec<u8> {
    der_tag(0x01, &[if val { 0xff } else { 0x00 }])
}

fn der_octet_string(bytes: &[u8]) -> Vec<u8> {
    der_tag(0x04, bytes)
}

fn der_utf8_string(s: &str) -> Vec<u8> {
    der_tag(0x0c, s.as_bytes())
}

fn der_bit_string(bytes: &[u8]) -> Vec<u8> {
    let mut body = Vec::with_capacity(bytes.len() + 1);
    body.push(0x00);
    body.extend_from_slice(bytes);
    der_tag(0x03, &body)
}

fn encode_pem(label: &str, der: &[u8]) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut b64 = String::with_capacity(der.len().div_ceil(3) * 4);
    for chunk in der.chunks(3) {
        let b0 = chunk[0] as u32;
        let b1 = if chunk.len() > 1 { chunk[1] as u32 } else { 0 };
        let b2 = if chunk.len() > 2 { chunk[2] as u32 } else { 0 };
        let triple = (b0 << 16) | (b1 << 8) | b2;
        b64.push(TABLE[((triple >> 18) & 0x3f) as usize] as char);
        b64.push(TABLE[((triple >> 12) & 0x3f) as usize] as char);
        if chunk.len() > 1 {
            b64.push(TABLE[((triple >> 6) & 0x3f) as usize] as char);
        } else {
            b64.push('=');
        }
        if chunk.len() > 2 {
            b64.push(TABLE[(triple & 0x3f) as usize] as char);
        } else {
            b64.push('=');
        }
    }
    let mut pem = format!("-----BEGIN {label}-----\n");
    for line in b64.as_bytes().chunks(64) {
        pem.push_str(std::str::from_utf8(line).unwrap_or_default());
        pem.push('\n');
    }
    pem.push_str(&format!("-----END {label}-----\n"));
    pem
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[test]
    fn extracts_requested_and_served_models_from_ccpa_and_rest_formats() {
        let ccpa_body = br#"{"model":"gemini-4-neon-high","request":{"contents":[]}}"#;
        assert_eq!(
            extract_requested_model("/v1internal:streamGenerateContent?alt=sse", ccpa_body)
                .as_deref(),
            Some("gemini-4-neon-high")
        );
        assert_eq!(
            extract_requested_model(
                "/v1beta/models/gemini-4-neon-high:streamGenerateContent?alt=sse",
                b"{}"
            )
            .as_deref(),
            Some("gemini-4-neon-high")
        );

        let sse =
            b"data: {\"response\":{\"modelVersion\":\"gemini-4-neon\",\"candidates\":[]}}\r\n\r\n";
        assert_eq!(
            extract_served_model(sse, false).as_deref(),
            Some("gemini-4-neon")
        );

        let chunk_payload =
            b"data: {\"response\":{\"modelVersion\":\"3.1-flash-lite-05-2026\"}}\r\n\r\n";
        let chunked = format!("{:x}\r\n", chunk_payload.len())
            .into_bytes()
            .into_iter()
            .chain(chunk_payload.iter().copied())
            .chain(b"\r\n0\r\n\r\n".iter().copied())
            .collect::<Vec<u8>>();
        assert_eq!(
            extract_served_model(&chunked, true).as_deref(),
            Some("3.1-flash-lite-05-2026")
        );
    }

    async fn spawn_mock_upstream(
        host: &str,
        served_models: Arc<Mutex<Vec<String>>>,
    ) -> (
        SocketAddr,
        CertificateDer<'static>,
        tokio::task::JoinHandle<()>,
    ) {
        #[allow(deprecated)]
        let _ = rustls::crypto::ring::default_provider().install_default();
        let bundle = generate_ephemeral_ca_and_leaf(&[host.to_owned()]).unwrap();
        let server_cfg = ServerConfig::builder()
            .with_no_client_auth()
            .with_single_cert(
                vec![bundle.leaf_cert_der, bundle.ca_cert_der.clone()],
                PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(bundle.leaf_pkcs8_der)),
            )
            .unwrap();
        let cert_der = bundle.ca_cert_der;
        let acceptor = TlsAcceptor::from(Arc::new(server_cfg));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let task = tokio::spawn(async move {
            while let Ok((tcp, _)) = listener.accept().await {
                let acc = acceptor.clone();
                let queue = Arc::clone(&served_models);
                tokio::spawn(async move {
                    let Ok(mut tls) = acc.accept(tcp).await else {
                        return;
                    };
                    let Ok(Some(_req)) = read_http_request(&mut tls).await else {
                        return;
                    };
                    let model = {
                        let mut q = queue.lock().unwrap();
                        if q.len() > 1 {
                            q.remove(0)
                        } else {
                            q.first()
                                .cloned()
                                .unwrap_or_else(|| "gemini-4-neon".to_owned())
                        }
                    };
                    let frame = format!(
                        "data: {{\"response\":{{\"modelVersion\":\"{model}\",\"candidates\":[{{\"content\":{{\"parts\":[{{\"text\":\"OK\"}}]}}}}]}}}}\r\n\r\n"
                    );
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n{:x}\r\n{frame}\r\n0\r\n\r\n",
                        frame.len()
                    );
                    let _ = tls.write_all(resp.as_bytes()).await;
                    let _ = tls.shutdown().await;
                });
            }
        });
        (addr, cert_der, task)
    }

    async fn send_via_proxy(
        proxy_addr: SocketAddr,
        guard_cert: CertificateDer<'static>,
        host: &str,
        requested_model: &str,
    ) -> (u16, String) {
        let mut roots = RootCertStore::empty();
        roots.add(guard_cert).unwrap();
        let client_cfg = ClientConfig::builder()
            .with_root_certificates(roots)
            .with_no_client_auth();
        let connector = TlsConnector::from(Arc::new(client_cfg));

        let mut tcp = TcpStream::connect(proxy_addr).await.unwrap();
        tcp.write_all(
            format!("CONNECT {host}:443 HTTP/1.1\r\nHost: {host}:443\r\n\r\n").as_bytes(),
        )
        .await
        .unwrap();
        let connect_resp = read_until_double_crlf(&mut tcp, 4096).await.unwrap();
        assert!(String::from_utf8_lossy(&connect_resp).starts_with("HTTP/1.1 200"));

        let mut tls = connector
            .connect(ServerName::try_from(host.to_owned()).unwrap(), tcp)
            .await
            .unwrap();
        let body = json!({"model": requested_model, "request": {"contents": []}}).to_string();
        let req = format!(
            "POST /v1internal:streamGenerateContent?alt=sse HTTP/1.1\r\nHost: {host}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        );
        tls.write_all(req.as_bytes()).await.unwrap();
        let mut raw = Vec::new();
        tls.read_to_end(&mut raw).await.unwrap();
        let text = String::from_utf8_lossy(&raw).into_owned();
        let status = text
            .lines()
            .next()
            .and_then(|l| l.split_whitespace().nth(1))
            .and_then(|s| s.parse::<u16>().ok())
            .unwrap_or(0);
        (status, text)
    }

    #[tokio::test]
    async fn guard_passes_matching_neon_and_fails_closed_on_silent_flash_lite_downgrade() {
        let host = "daily-cloudcode-pa.googleapis.com";
        let queue = Arc::new(Mutex::new(vec![
            "gemini-4-neon".to_owned(),
            "3.1-flash-lite-05-2026".to_owned(),
            "3.1-flash-lite-05-2026".to_owned(),
            "3.1-flash-lite-05-2026".to_owned(),
            "gemini-4-neon".to_owned(),
        ]));
        let (upstream_addr, upstream_cert, upstream_task) =
            spawn_mock_upstream(host, Arc::clone(&queue)).await;

        let mut upstream_roots = RootCertStore::empty();
        upstream_roots.add(upstream_cert).unwrap();

        let guard = start_guard(GuardConfig {
            retry_budget: 2,
            window: Duration::from_secs(60),
            inspected_hosts: vec![host.to_owned()],
            upstream_override: Some(upstream_addr),
            upstream_roots: Some(Arc::new(upstream_roots)),
        })
        .await
        .unwrap();

        // Extract guard's ephemeral DER cert from its PEM for test client verification.
        let guard_cert_der = decode_single_pem_cert(&guard.cert_pem);

        // 1. Matching Neon passes through cleanly (200 OK + SSE body).
        let (status, body) = send_via_proxy(
            guard.addr,
            guard_cert_der.clone(),
            host,
            "gemini-4-neon-high",
        )
        .await;
        assert_eq!(status, 200);
        assert!(body.contains("gemini-4-neon"));

        // 2 & 3. First two silent downgrades return 503 UNAVAILABLE (transient retry).
        for _ in 0..2 {
            let (status, body) = send_via_proxy(
                guard.addr,
                guard_cert_der.clone(),
                host,
                "gemini-4-neon-high",
            )
            .await;
            assert_eq!(status, 503);
            assert!(body.contains("UNAVAILABLE"));
            assert!(!body.contains("\"text\":\"OK\""));
        }

        // 4. Third consecutive silent downgrade returns 400 FAILED_PRECONDITION (fail closed).
        let (status, body) = send_via_proxy(
            guard.addr,
            guard_cert_der.clone(),
            host,
            "gemini-4-neon-high",
        )
        .await;
        assert_eq!(status, 400);
        assert!(body.contains("FAILED_PRECONDITION"));
        assert!(body.contains("Silent model downgrade rejected: requested gemini-4-neon-high, upstream served 3.1-flash-lite-05-2026"));

        // 5. Recovery to Neon succeeds cleanly again.
        let (status, body) =
            send_via_proxy(guard.addr, guard_cert_der, host, "gemini-4-neon-high").await;
        assert_eq!(status, 200);
        assert!(body.contains("gemini-4-neon"));

        guard.shutdown().await;
        upstream_task.abort();
    }

    #[tokio::test]
    async fn guard_does_not_throttle_parallel_swarm_requests() {
        let host = "daily-cloudcode-pa.googleapis.com";
        let queue = Arc::new(Mutex::new(vec!["gemini-4-neon".to_owned()]));
        let (upstream_addr, upstream_cert, upstream_task) =
            spawn_mock_upstream(host, Arc::clone(&queue)).await;
        let mut upstream_roots = RootCertStore::empty();
        upstream_roots.add(upstream_cert).unwrap();

        let guard = start_guard(GuardConfig {
            retry_budget: 2,
            window: Duration::from_secs(60),
            inspected_hosts: vec![host.to_owned()],
            upstream_override: Some(upstream_addr),
            upstream_roots: Some(Arc::new(upstream_roots)),
        })
        .await
        .unwrap();
        let guard_cert_der = decode_single_pem_cert(&guard.cert_pem);

        let completed = Arc::new(AtomicUsize::new(0));
        let mut handles = Vec::new();
        for _ in 0..8 {
            let addr = guard.addr;
            let cert = guard_cert_der.clone();
            let done = Arc::clone(&completed);
            handles.push(tokio::spawn(async move {
                let (status, _) = send_via_proxy(addr, cert, host, "gemini-4-neon-high").await;
                assert_eq!(status, 200);
                done.fetch_add(1, Ordering::SeqCst);
            }));
        }
        for h in handles {
            h.await.unwrap();
        }
        assert_eq!(completed.load(Ordering::SeqCst), 8);

        guard.shutdown().await;
        upstream_task.abort();
    }

    #[tokio::test]
    async fn non_allowlisted_hosts_are_blindly_tcp_tunneled() {
        let echo_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let echo_addr = echo_listener.local_addr().unwrap();
        let echo_task = tokio::spawn(async move {
            if let Ok((mut s, _)) = echo_listener.accept().await {
                let mut buf = [0u8; 16];
                if let Ok(n) = s.read(&mut buf).await {
                    let _ = s.write_all(&buf[..n]).await;
                }
            }
        });

        let guard = start_guard(GuardConfig::default()).await.unwrap();
        let mut tcp = TcpStream::connect(guard.addr).await.unwrap();
        tcp.write_all(
            format!(
                "CONNECT 127.0.0.1:{} HTTP/1.1\r\nHost: 127.0.0.1:{}\r\n\r\n",
                echo_addr.port(),
                echo_addr.port()
            )
            .as_bytes(),
        )
        .await
        .unwrap();
        let resp = read_until_double_crlf(&mut tcp, 4096).await.unwrap();
        assert!(String::from_utf8_lossy(&resp).starts_with("HTTP/1.1 200"));
        tcp.write_all(b"opaque-bytes").await.unwrap();
        let mut echoed = [0u8; 12];
        tcp.read_exact(&mut echoed).await.unwrap();
        assert_eq!(&echoed, b"opaque-bytes");

        guard.shutdown().await;
        echo_task.abort();
    }

    fn decode_single_pem_cert(pem: &str) -> CertificateDer<'static> {
        let b64: String = pem.lines().filter(|l| !l.starts_with("-----")).collect();
        let mut out = Vec::new();
        let val = |c: u8| -> u8 {
            match c {
                b'A'..=b'Z' => c - b'A',
                b'a'..=b'z' => c - b'a' + 26,
                b'0'..=b'9' => c - b'0' + 52,
                b'+' => 62,
                b'/' => 63,
                _ => 0,
            }
        };
        for chunk in b64.as_bytes().chunks(4) {
            if chunk.len() < 4 {
                break;
            }
            let a = val(chunk[0]) as u32;
            let b = val(chunk[1]) as u32;
            let c = val(chunk[2]) as u32;
            let d = val(chunk[3]) as u32;
            let triple = (a << 18) | (b << 12) | (c << 6) | d;
            out.push(((triple >> 16) & 0xff) as u8);
            if chunk[2] != b'=' {
                out.push(((triple >> 8) & 0xff) as u8);
            }
            if chunk[3] != b'=' {
                out.push((triple & 0xff) as u8);
            }
        }
        CertificateDer::from(out)
    }
}
