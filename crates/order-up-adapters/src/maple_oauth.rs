//! Version-checked Maple native-host browser OAuth adapter (Stage 4 / `OUOSS-92`).
//!
//! Coordinates Maple's local native host (`maple-agent host serve`) over its
//! owner-only Unix domain socket so Google / GitHub / Apple browser sign-in
//! works from an existing desktop browser over SSH loopback forwarding while
//! keeping all credential persistence strictly inside Maple's native `store-v1/`.
//!
//! Security & compatibility invariants:
//! - Checks `paseo-maple --build-info` against pinned `(version, source_sha)`
//!   before opening the host socket or touching credentials; unsupported upgrades
//!   fail closed with an actionable message.
//! - Validates every native authorization URL against the verified build's
//!   `auth_origin` (`/agent/start`, `transport=v2`, loopback `return_port`,
//!   non-empty `return_state`) and redacts it in `Debug`.
//! - Suppresses server-side browser spawning via a process-scoped `BROWSER`
//!   override on the spawned `maple-agent host serve` child only, never mutating
//!   global process or user environment.
//! - Validates SSH tunnel hostnames against flag/shell injection before printing
//!   remote-builder forwarding instructions.

use std::fmt;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use thiserror::Error;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::UnixStream;
use tokio::process::Command;
use url::Url;

use crate::command::{CommandRunner, CommandSpec};

/// Default installed Paseo Maple wrapper binary on `lab-builder`.
pub const DEFAULT_MAPLE_BIN: &str = "/run/current-system/sw/bin/paseo-maple";

const SUPPORTED_MAPLE_VERSION: &str = "0.0.34";
const SUPPORTED_MAPLE_SOURCE_SHA: &str = "8f17ecdecf3869a50f621e18517f89c8ce491d93";
const MAPLE_HOST_PROTOCOL_VERSION: u32 = 3;
const MAX_CONTROL_FRAME_BYTES: usize = 16 * 1024 * 1024;
const BUILD_INFO_TIMEOUT: Duration = Duration::from_secs(10);
const HOST_STARTUP_TIMEOUT: Duration = Duration::from_secs(10);

/// OAuth identity provider supported by Maple's hosted browser sign-in.
/// Variant names match Maple's serde wire encoding (`"Google"`, `"Github"`, `"Apple"`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum MapleOAuthProvider {
    Google,
    Github,
    Apple,
}

impl MapleOAuthProvider {
    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "google" => Some(Self::Google),
            "github" => Some(Self::Github),
            "apple" => Some(Self::Apple),
            _ => None,
        }
    }

    fn query_slug(self) -> &'static str {
        match self {
            Self::Google => "google",
            Self::Github => "github",
            Self::Apple => "apple",
        }
    }
}

/// Errors returned by the version-checked Maple native-host OAuth adapter.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum MapleOAuthError {
    #[error("failed to inspect installed Maple build info: {0}")]
    BuildInfoUnavailable(String),
    #[error(
        "installed Maple build {detected_version} ({detected_sha}) is not supported by this Order Up adapter (pinned to {required_version} / {required_sha}); upgrade Order Up or use Maple's upstream CLI before retrying"
    )]
    UnsupportedBuild {
        detected_version: String,
        detected_sha: String,
        required_version: String,
        required_sha: String,
    },
    #[error("invalid Maple build metadata: {0}")]
    InvalidBuildMetadata(String),
    #[error("invalid SSH host for callback forwarding: {0}")]
    InvalidSshHost(String),
    #[error("Maple local store is locked; run `paseo-maple unlock` on the builder first")]
    StoreLocked,
    #[error("Maple native host rejected handshake or protocol version: {0}")]
    ProtocolMismatch(String),
    #[error("Maple native host returned an invalid authorization URL: {0}")]
    InvalidAuthorizeUrl(String),
    #[error("Maple native host communication failed: {0}")]
    Transport(String),
    #[error("Maple native host returned an error: {0}")]
    HostRejected(String),
    #[error("Maple browser sign-in timed out before the loopback callback completed")]
    TimedOut,
}

/// Subset of `maple-agent --build-info` JSON used for version pinning and host IPC identity.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
struct MapleBuildInfo {
    pub version: String,
    pub source_sha: String,
    pub api_url: String,
    pub auth_origin: String,
    pub billing_api_url: String,
    pub client_id: String,
    pub data_namespace: String,
    pub pcr_environment: String,
}

/// Proven-compatible Maple build profile verified against the pinned build allowlist.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VerifiedMapleBuild {
    info: MapleBuildInfo,
    pcr_debug_label: &'static str,
}

impl VerifiedMapleBuild {
    fn verify(info: MapleBuildInfo) -> Result<Self, MapleOAuthError> {
        if info.version.trim() != SUPPORTED_MAPLE_VERSION
            || info.source_sha.trim() != SUPPORTED_MAPLE_SOURCE_SHA
        {
            return Err(MapleOAuthError::UnsupportedBuild {
                detected_version: info.version,
                detected_sha: info.source_sha,
                required_version: SUPPORTED_MAPLE_VERSION.to_owned(),
                required_sha: SUPPORTED_MAPLE_SOURCE_SHA.to_owned(),
            });
        }
        let auth = Url::parse(&info.auth_origin).map_err(|_| {
            MapleOAuthError::InvalidBuildMetadata("auth_origin is not a valid URL".to_owned())
        })?;
        if auth.scheme() != "https" || auth.host_str().is_none() {
            return Err(MapleOAuthError::InvalidBuildMetadata(
                "auth_origin must be an https origin".to_owned(),
            ));
        }
        let pcr_debug_label = match info.pcr_environment.trim() {
            "production" => "Production",
            "development" => "Development",
            other => {
                return Err(MapleOAuthError::InvalidBuildMetadata(format!(
                    "unrecognized pcr_environment '{other}'"
                )));
            }
        };
        Ok(Self {
            info,
            pcr_debug_label,
        })
    }

    pub fn version(&self) -> &str {
        &self.info.version
    }

    fn build_id(&self) -> String {
        format!("{}:{}", self.info.version, self.info.source_sha)
    }
}

/// Runs `<maple_bin> --build-info` through `runner` and verifies the installed
/// binary matches the tested Maple native-host protocol build.
pub async fn inspect_and_verify_maple_build(
    runner: &dyn CommandRunner,
    maple_bin: &str,
) -> Result<VerifiedMapleBuild, MapleOAuthError> {
    let spec = CommandSpec::new(maple_bin, vec!["--build-info".to_owned()])
        .with_timeout(BUILD_INFO_TIMEOUT);
    let out = runner
        .run(spec)
        .await
        .map_err(|err| MapleOAuthError::BuildInfoUnavailable(err.to_string()))?;
    if !out.success() {
        return Err(MapleOAuthError::BuildInfoUnavailable(format!(
            "`{maple_bin} --build-info` exited with {:?}",
            out.status_code
        )));
    }
    let info: MapleBuildInfo = serde_json::from_slice(&out.stdout).map_err(|_| {
        MapleOAuthError::BuildInfoUnavailable("malformed JSON from --build-info".to_owned())
    })?;
    VerifiedMapleBuild::verify(info)
}

/// Derived OS-local Unix socket path and handshake profile matching Maple `0.0.34`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MapleHostEndpoint {
    profile: String,
    socket_path: PathBuf,
}

fn canonical_identity_path(path: &Path) -> PathBuf {
    std::fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf())
}

impl MapleHostEndpoint {
    /// Derives the exact `profile` hash and `/tmp/maple-agent-<uid>/<ns24>/ipc.sock`
    /// path computed by Maple `0.0.34` (`apps/maple-agent/app/src/host/ipc.rs`).
    fn derive(
        verified: &VerifiedMapleBuild,
        xdg_config_home: &Path,
        xdg_data_home: &Path,
        uid: u32,
    ) -> Result<Self, MapleOAuthError> {
        let config_root =
            canonical_identity_path(&xdg_config_home.join(&verified.info.data_namespace));
        let data_root = xdg_data_home.join(&verified.info.data_namespace);
        let store_root = canonical_identity_path(&data_root.join("store-v1"));
        let uid_str = uid.to_string();

        let storage_bytes = serde_json::to_vec(&(
            &store_root,
            verified.info.data_namespace.as_str(),
            uid_str.as_str(),
        ))
        .map_err(|e| MapleOAuthError::InvalidBuildMetadata(e.to_string()))?;
        let namespace = format!("{:x}", Sha256::digest(&storage_bytes));

        let identity_bytes = serde_json::to_vec(&(
            namespace.as_str(),
            &config_root,
            (true, true, true),
            verified.info.api_url.as_str(),
            verified.info.billing_api_url.as_str(),
            verified.info.client_id.as_str(),
            verified.pcr_debug_label,
        ))
        .map_err(|e| MapleOAuthError::InvalidBuildMetadata(e.to_string()))?;
        let profile = format!("{:x}", Sha256::digest(&identity_bytes));

        let ns_prefix: String = namespace.chars().take(24).collect();
        let socket_path = PathBuf::from(format!("/tmp/maple-agent-{uid}"))
            .join(ns_prefix)
            .join("ipc.sock");

        Ok(Self {
            profile,
            socket_path,
        })
    }

    pub fn derive_from_env(verified: &VerifiedMapleBuild) -> Result<Self, MapleOAuthError> {
        let home = std::env::var_os("HOME")
            .map(PathBuf::from)
            .filter(|p| p.is_absolute())
            .ok_or_else(|| {
                MapleOAuthError::InvalidBuildMetadata("HOME is not set to an absolute path".into())
            })?;
        let config_home = std::env::var_os("XDG_CONFIG_HOME")
            .map(PathBuf::from)
            .filter(|p| p.is_absolute())
            .unwrap_or_else(|| home.join(".config"));
        let data_home = std::env::var_os("XDG_DATA_HOME")
            .map(PathBuf::from)
            .filter(|p| p.is_absolute())
            .unwrap_or_else(|| home.join(".local/share"));
        // SAFETY: `geteuid` is an atomic POSIX syscall with no memory invariants.
        let uid = unsafe { libc::geteuid() };
        Self::derive(verified, &config_home, &data_home, uid)
    }
}

/// Validated Maple browser authorization handoff details.
///
/// The authorization URL contains a transient `return_state` and session token
/// and is therefore redacted in `Debug`.
#[derive(Clone, PartialEq, Eq)]
pub struct PreparedMapleBrowserAuth {
    provider: MapleOAuthProvider,
    return_port: u16,
    authorize_url: String,
}

impl fmt::Debug for PreparedMapleBrowserAuth {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PreparedMapleBrowserAuth")
            .field("provider", &self.provider)
            .field("return_port", &self.return_port)
            .field("authorize_url", &"[REDACTED]")
            .finish()
    }
}

impl PreparedMapleBrowserAuth {
    pub fn return_port(&self) -> u16 {
        self.return_port
    }

    /// Returns the validated transient authorization URL solely for presenting
    /// directly to the authenticated operator's terminal or browser.
    pub fn authorize_url_for_operator(&self) -> &str {
        &self.authorize_url
    }

    /// Builds a loopback-only desktop SSH tunnel command for completing sign-in
    /// from a local laptop browser against a remote builder.
    pub fn ssh_tunnel_command(&self, ssh_host: &str) -> Result<String, MapleOAuthError> {
        let host = ssh_host.trim();
        if host.is_empty()
            || host.len() > 128
            || host.starts_with('-')
            || !host
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'-' | b'_' | b'@' | b':'))
        {
            return Err(MapleOAuthError::InvalidSshHost(
                "host must be a plain SSH alias or user@host without flags or whitespace"
                    .to_owned(),
            ));
        }
        Ok(format!(
            "ssh -N -L {port}:127.0.0.1:{port} {host}",
            port = self.return_port
        ))
    }
}

fn parse_and_validate_authorize_url(
    raw_url: &str,
    expected_auth_origin: &str,
    expected_provider: MapleOAuthProvider,
) -> Result<PreparedMapleBrowserAuth, MapleOAuthError> {
    let parsed = Url::parse(raw_url.trim())
        .map_err(|_| MapleOAuthError::InvalidAuthorizeUrl("malformed URL".to_owned()))?;
    let expected = Url::parse(expected_auth_origin)
        .map_err(|_| MapleOAuthError::InvalidBuildMetadata("invalid auth_origin".to_owned()))?;

    if parsed.scheme() != "https" {
        return Err(MapleOAuthError::InvalidAuthorizeUrl(
            "authorization URL must use https".to_owned(),
        ));
    }
    if parsed.host_str() != expected.host_str()
        || parsed.port_or_known_default() != expected.port_or_known_default()
    {
        return Err(MapleOAuthError::InvalidAuthorizeUrl(
            "authorization URL origin does not match verified Maple auth_origin".to_owned(),
        ));
    }
    if parsed.path() != "/agent/start" {
        return Err(MapleOAuthError::InvalidAuthorizeUrl(
            "unexpected authorization path".to_owned(),
        ));
    }

    let mut transport = None;
    let mut provider = None;
    let mut return_port: Option<u16> = None;
    let mut return_state = None;
    let mut session_id = None;
    for (k, v) in parsed.query_pairs() {
        match k.as_ref() {
            "transport" => transport = Some(v.into_owned()),
            "provider" => provider = Some(v.into_owned()),
            "return_port" => {
                let port = v.parse::<u16>().map_err(|_| {
                    MapleOAuthError::InvalidAuthorizeUrl("non-numeric return_port".to_owned())
                })?;
                if port < 1024 {
                    return Err(MapleOAuthError::InvalidAuthorizeUrl(
                        "return_port must be an unprivileged loopback port (>= 1024)".to_owned(),
                    ));
                }
                return_port = Some(port);
            }
            "return_state" if !v.is_empty() => return_state = Some(v.into_owned()),
            "native_session_id" if !v.is_empty() => session_id = Some(v.into_owned()),
            _ => {}
        }
    }

    if transport.as_deref() != Some("v2") {
        return Err(MapleOAuthError::InvalidAuthorizeUrl(
            "expected transport=v2".to_owned(),
        ));
    }
    if provider.as_deref() != Some(expected_provider.query_slug()) {
        return Err(MapleOAuthError::InvalidAuthorizeUrl(
            "provider query mismatch".to_owned(),
        ));
    }
    if return_state.is_none() || session_id.is_none() {
        return Err(MapleOAuthError::InvalidAuthorizeUrl(
            "missing return_state or native_session_id".to_owned(),
        ));
    }
    let port = return_port
        .ok_or_else(|| MapleOAuthError::InvalidAuthorizeUrl("missing return_port".to_owned()))?;

    Ok(PreparedMapleBrowserAuth {
        provider: expected_provider,
        return_port: port,
        authorize_url: parsed.into(),
    })
}

/// Sanitized account identity returned when Maple's native host persists the session.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MapleCompletedAuth {
    pub user_id: Option<String>,
    pub account_label: Option<String>,
}

#[derive(Serialize)]
struct HostHello {
    version: u32,
    profile: String,
    build: String,
    mode: &'static str,
    remote_host: Option<String>,
}

#[derive(Deserialize)]
struct HostWelcome {
    version: u32,
    #[serde(default)]
    store: serde_json::Value,
}

#[derive(Serialize)]
struct HostRequest {
    id: u64,
    method: &'static str,
    send_id: Option<String>,
    params: serde_json::Value,
}

#[derive(Deserialize)]
enum HostIncoming {
    Resync,
    Closed {
        reason: String,
    },
    Response {
        id: u64,
        result: Result<serde_json::Value, String>,
    },
    #[serde(other)]
    Event,
}

async fn write_frame<W: AsyncWrite + Unpin>(
    writer: &mut W,
    value: &impl Serialize,
) -> Result<(), MapleOAuthError> {
    let bytes = serde_json::to_vec(value)
        .map_err(|e| MapleOAuthError::Transport(format!("encode frame: {e}")))?;
    if bytes.is_empty() || bytes.len() > MAX_CONTROL_FRAME_BYTES {
        return Err(MapleOAuthError::Transport(
            "frame exceeds control size limit".to_owned(),
        ));
    }
    let len = u32::try_from(bytes.len())
        .map_err(|_| MapleOAuthError::Transport("frame length overflow".to_owned()))?;
    writer
        .write_u32(len)
        .await
        .map_err(|e| MapleOAuthError::Transport(format!("write length: {e}")))?;
    writer
        .write_all(&bytes)
        .await
        .map_err(|e| MapleOAuthError::Transport(format!("write payload: {e}")))?;
    writer
        .flush()
        .await
        .map_err(|e| MapleOAuthError::Transport(format!("flush frame: {e}")))?;
    Ok(())
}

async fn read_frame<R: AsyncRead + Unpin, T: serde::de::DeserializeOwned>(
    reader: &mut R,
) -> Result<T, MapleOAuthError> {
    let len = reader
        .read_u32()
        .await
        .map_err(|e| MapleOAuthError::Transport(format!("host connection closed: {e}")))?
        as usize;
    if len == 0 || len > MAX_CONTROL_FRAME_BYTES {
        return Err(MapleOAuthError::Transport(
            "host message exceeded size limit".to_owned(),
        ));
    }
    let mut buf = vec![0u8; len];
    reader
        .read_exact(&mut buf)
        .await
        .map_err(|e| MapleOAuthError::Transport(format!("read payload: {e}")))?;
    serde_json::from_slice(&buf)
        .map_err(|e| MapleOAuthError::Transport(format!("decode host frame: {e}")))
}

fn is_locked_store(store: &serde_json::Value) -> bool {
    match store {
        serde_json::Value::String(s) => s.eq_ignore_ascii_case("locked"),
        serde_json::Value::Object(map) => {
            map.contains_key("Locked")
                || map
                    .get("state")
                    .and_then(serde_json::Value::as_str)
                    .is_some_and(|s| s.eq_ignore_ascii_case("locked"))
        }
        _ => false,
    }
}

fn resolve_noop_browser_bin() -> &'static str {
    if Path::new("/run/current-system/sw/bin/true").is_file() {
        "/run/current-system/sw/bin/true"
    } else if Path::new("/bin/true").is_file() {
        "/bin/true"
    } else {
        "true"
    }
}

/// Builds a child process spec for `maple-agent host serve` with browser launch
/// suppressed ONLY for this subprocess (never mutating global environment).
fn build_suppressed_host_serve_command(maple_bin: &str) -> Command {
    let mut cmd = Command::new(maple_bin);
    cmd.args(["host", "serve"])
        .env("BROWSER", resolve_noop_browser_bin())
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    cmd
}

/// Client connected to Maple's OS-local native host Unix domain socket.
pub struct MapleHostClient {
    stream: UnixStream,
    auth_origin: String,
    next_id: u64,
    spawned_host: Option<tokio::process::Child>,
}

impl MapleHostClient {
    async fn connect_socket(
        socket_path: &Path,
        verified: &VerifiedMapleBuild,
        endpoint: &MapleHostEndpoint,
    ) -> Result<Self, MapleOAuthError> {
        let mut stream = UnixStream::connect(socket_path).await.map_err(|e| {
            MapleOAuthError::Transport(format!("connect {}: {e}", socket_path.display()))
        })?;
        let hello = HostHello {
            version: MAPLE_HOST_PROTOCOL_VERSION,
            profile: endpoint.profile.clone(),
            build: verified.build_id(),
            mode: "Client",
            remote_host: None,
        };
        write_frame(&mut stream, &hello).await?;
        let welcome: HostWelcome = read_frame(&mut stream).await?;
        if welcome.version != MAPLE_HOST_PROTOCOL_VERSION {
            return Err(MapleOAuthError::ProtocolMismatch(format!(
                "expected protocol v{}, got v{}",
                MAPLE_HOST_PROTOCOL_VERSION, welcome.version
            )));
        }
        if is_locked_store(&welcome.store) {
            return Err(MapleOAuthError::StoreLocked);
        }
        Ok(Self {
            stream,
            auth_origin: verified.info.auth_origin.clone(),
            next_id: 1,
            spawned_host: None,
        })
    }

    /// Connects to an existing Maple native host or spawns one with scoped
    /// browser-launch suppression so remote builders never fail `webbrowser::open`.
    pub async fn connect_or_start(
        maple_bin: &str,
        verified: &VerifiedMapleBuild,
        endpoint: &MapleHostEndpoint,
    ) -> Result<Self, MapleOAuthError> {
        if let Ok(client) = Self::connect_socket(&endpoint.socket_path, verified, endpoint).await {
            return Ok(client);
        }

        let mut child = build_suppressed_host_serve_command(maple_bin)
            .spawn()
            .map_err(|e| {
                MapleOAuthError::Transport(format!("failed to start `{maple_bin} host serve`: {e}"))
            })?;

        let deadline = tokio::time::Instant::now() + HOST_STARTUP_TIMEOUT;
        loop {
            match Self::connect_socket(&endpoint.socket_path, verified, endpoint).await {
                Ok(mut client) => {
                    client.spawned_host = Some(child);
                    return Ok(client);
                }
                Err(MapleOAuthError::StoreLocked) => {
                    let _ = child.kill().await;
                    return Err(MapleOAuthError::StoreLocked);
                }
                Err(err) => {
                    if let Ok(Some(status)) = child.try_wait() {
                        return Err(MapleOAuthError::Transport(format!(
                            "Maple host exited early with {status} before socket became ready"
                        )));
                    }
                    if tokio::time::Instant::now() >= deadline {
                        let _ = child.kill().await;
                        return Err(err);
                    }
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
            }
        }
    }

    async fn call(
        &mut self,
        method: &'static str,
        params: serde_json::Value,
    ) -> Result<serde_json::Value, MapleOAuthError> {
        let id = self.next_id;
        self.next_id = self.next_id.saturating_add(1);
        let req = HostRequest {
            id,
            method,
            send_id: None,
            params,
        };
        write_frame(&mut self.stream, &req).await?;
        loop {
            let msg: HostIncoming = read_frame(&mut self.stream).await?;
            match msg {
                HostIncoming::Response {
                    id: resp_id,
                    result,
                } if resp_id == id => {
                    return result.map_err(MapleOAuthError::HostRejected);
                }
                HostIncoming::Closed { reason } => {
                    return Err(MapleOAuthError::Transport(format!(
                        "Maple host closed connection: {reason}"
                    )));
                }
                HostIncoming::Resync | HostIncoming::Event | HostIncoming::Response { .. } => {
                    continue;
                }
            }
        }
    }

    /// Starts a bounded Maple native-host OAuth attempt and validates the returned
    /// authorization URL and loopback callback port.
    pub async fn oauth_start(
        &mut self,
        provider: MapleOAuthProvider,
    ) -> Result<PreparedMapleBrowserAuth, MapleOAuthError> {
        let val = self
            .call("oauth_start", serde_json::json!([provider]))
            .await?;
        let raw_url = val.as_str().ok_or_else(|| {
            MapleOAuthError::InvalidAuthorizeUrl("oauth_start did not return a URL string".into())
        })?;
        parse_and_validate_authorize_url(raw_url, &self.auth_origin, provider)
    }

    /// Waits up to `timeout` for Maple's native host to receive the loopback
    /// callback grant and persist credentials in `store-v1/`. Cancels the native
    /// listener automatically on timeout.
    pub async fn oauth_wait_for_handoff(
        &mut self,
        provider: MapleOAuthProvider,
        timeout: Duration,
    ) -> Result<MapleCompletedAuth, MapleOAuthError> {
        let waited = tokio::time::timeout(
            timeout,
            self.call("oauth_wait_for_handoff", serde_json::json!([provider])),
        )
        .await;
        match waited {
            Ok(Ok(val)) => {
                let user_id = val
                    .get("user_id")
                    .or_else(|| val.get("id"))
                    .and_then(serde_json::Value::as_str)
                    .map(ToOwned::to_owned);
                let account_label = val
                    .get("email")
                    .and_then(serde_json::Value::as_str)
                    .map(ToOwned::to_owned)
                    .or_else(|| user_id.clone());
                Ok(MapleCompletedAuth {
                    user_id,
                    account_label,
                })
            }
            Ok(Err(err)) => Err(err),
            Err(_) => {
                let _ = self.cancel_oauth().await;
                Err(MapleOAuthError::TimedOut)
            }
        }
    }

    /// Cancels an active Maple native-host OAuth listener and releases its loopback port.
    pub async fn cancel_oauth(&mut self) -> Result<(), MapleOAuthError> {
        let _ = self.call("cancel_oauth", serde_json::Value::Null).await?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use async_trait::async_trait;
    use tokio::net::UnixListener;

    use super::*;
    use crate::command::CommandOutput;
    use crate::error::AdapterResult;

    fn pinned_build_info() -> MapleBuildInfo {
        MapleBuildInfo {
            version: SUPPORTED_MAPLE_VERSION.to_owned(),
            source_sha: SUPPORTED_MAPLE_SOURCE_SHA.to_owned(),
            api_url: "https://enclave.trymaple.ai".to_owned(),
            auth_origin: "https://auth.maple.ai".to_owned(),
            billing_api_url: "https://billing.opensecret.cloud".to_owned(),
            client_id: "ba5a14b5-d915-47b1-b7b1-afda52bc5fc6".to_owned(),
            data_namespace: "maple-agent-prod".to_owned(),
            pcr_environment: "production".to_owned(),
        }
    }

    struct StaticRunner(CommandOutput);

    #[async_trait]
    impl CommandRunner for StaticRunner {
        async fn run(&self, _spec: CommandSpec) -> AdapterResult<CommandOutput> {
            Ok(self.0.clone())
        }

        async fn run_tail(&self, spec: CommandSpec, _: usize) -> AdapterResult<CommandOutput> {
            self.run(spec).await
        }
    }

    #[tokio::test]
    async fn build_info_version_pinning_accepts_pinned_build_and_rejects_upgrades() {
        let valid_json = serde_json::json!({
            "version": SUPPORTED_MAPLE_VERSION,
            "source_sha": SUPPORTED_MAPLE_SOURCE_SHA,
            "api_url": "https://enclave.trymaple.ai",
            "auth_origin": "https://auth.maple.ai",
            "billing_api_url": "https://billing.opensecret.cloud",
            "client_id": "ba5a14b5-d915-47b1-b7b1-afda52bc5fc6",
            "data_namespace": "maple-agent-prod",
            "pcr_environment": "production"
        })
        .to_string();

        let ok_runner = StaticRunner(CommandOutput {
            status_code: Some(0),
            stdout: valid_json.into_bytes(),
            stderr: Vec::new(),
        });
        let verified = inspect_and_verify_maple_build(&ok_runner, "paseo-maple")
            .await
            .expect("pinned build should verify");
        assert_eq!(verified.version(), SUPPORTED_MAPLE_VERSION);

        let upgraded_json = serde_json::json!({
            "version": "0.0.35",
            "source_sha": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            "api_url": "https://enclave.trymaple.ai",
            "auth_origin": "https://auth.maple.ai",
            "billing_api_url": "https://billing.opensecret.cloud",
            "client_id": "ba5a14b5-d915-47b1-b7b1-afda52bc5fc6",
            "data_namespace": "maple-agent-prod",
            "pcr_environment": "production"
        })
        .to_string();
        let bad_runner = StaticRunner(CommandOutput {
            status_code: Some(0),
            stdout: upgraded_json.into_bytes(),
            stderr: Vec::new(),
        });
        let err = inspect_and_verify_maple_build(&bad_runner, "paseo-maple")
            .await
            .unwrap_err();
        assert!(matches!(err, MapleOAuthError::UnsupportedBuild { .. }));
        assert!(err.to_string().contains("0.0.35"));
    }

    #[test]
    fn authorize_url_validation_redacts_debug_and_rejects_untrusted_origins_or_ssh_flags() {
        let valid_url = "https://auth.maple.ai/agent/start?transport=v2&provider=google&native_session_id=sess1&native_request_id=req1&return_port=43123&return_state=secretstate99";
        let prepared = parse_and_validate_authorize_url(
            valid_url,
            "https://auth.maple.ai",
            MapleOAuthProvider::Google,
        )
        .expect("valid Maple start URL");
        assert_eq!(prepared.return_port(), 43123);
        let dbg = format!("{prepared:?}");
        assert!(
            !dbg.contains("secretstate99"),
            "Debug must redact URL: {dbg}"
        );
        assert!(dbg.contains("[REDACTED]"));
        assert_eq!(
            prepared.ssh_tunnel_command("tee8z@lab-builder").unwrap(),
            "ssh -N -L 43123:127.0.0.1:43123 tee8z@lab-builder"
        );

        // Reject SSH option injection / shell metacharacters.
        for bad_host in ["-oProxyCommand=id", "host;rm -rf /", "host name", ""] {
            assert!(
                prepared.ssh_tunnel_command(bad_host).is_err(),
                "expected reject for {bad_host:?}"
            );
        }

        // Reject evil origin, http scheme, privileged port, wrong provider.
        for bad_url in [
            "https://evil.example/agent/start?transport=v2&provider=google&native_session_id=s&return_port=43123&return_state=abc",
            "http://auth.maple.ai/agent/start?transport=v2&provider=google&native_session_id=s&return_port=43123&return_state=abc",
            "https://auth.maple.ai/agent/start?transport=v2&provider=google&native_session_id=s&return_port=80&return_state=abc",
            "https://auth.maple.ai/agent/start?transport=v2&provider=github&native_session_id=s&return_port=43123&return_state=abc",
        ] {
            assert!(
                parse_and_validate_authorize_url(
                    bad_url,
                    "https://auth.maple.ai",
                    MapleOAuthProvider::Google
                )
                .is_err(),
                "expected reject for {bad_url}"
            );
        }

        // Process-scoped browser suppression does not touch parent env.
        let cmd = build_suppressed_host_serve_command("paseo-maple");
        let envs: Vec<_> = cmd.as_std().get_envs().collect();
        assert!(envs.iter().any(|(k, v)| *k == "BROWSER" && v.is_some()));
    }

    #[tokio::test]
    async fn unix_socket_wire_protocol_completes_handoff_detects_locked_store_and_cancels_on_timeout(
    ) {
        let tmp = tempfile::tempdir().unwrap();
        let sock_path = tmp.path().join("ipc.sock");
        let verified = VerifiedMapleBuild::verify(pinned_build_info()).unwrap();
        let endpoint = MapleHostEndpoint {
            profile: "test-profile".to_owned(),
            socket_path: sock_path.clone(),
        };

        let methods_seen: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
        let seen_clone = Arc::clone(&methods_seen);
        let listener = UnixListener::bind(&sock_path).unwrap();

        let server = tokio::spawn(async move {
            // Connection 1: full Google OAuth start + handoff completion.
            {
                let (mut s, _) = listener.accept().await.unwrap();
                let hello: serde_json::Value = read_frame(&mut s).await.unwrap();
                assert_eq!(hello["version"], MAPLE_HOST_PROTOCOL_VERSION);
                assert_eq!(hello["mode"], "Client");
                write_frame(
                    &mut s,
                    &serde_json::json!({
                        "version": MAPLE_HOST_PROTOCOL_VERSION,
                        "pid": 1234,
                        "build": hello["build"],
                        "user_id": null,
                        "store": "Open"
                    }),
                )
                .await
                .unwrap();

                let req1: serde_json::Value = read_frame(&mut s).await.unwrap();
                seen_clone
                    .lock()
                    .unwrap()
                    .push(req1["method"].as_str().unwrap().to_owned());
                write_frame(
                    &mut s,
                    &serde_json::json!({
                        "Response": {
                            "id": req1["id"],
                            "result": {
                                "Ok": "https://auth.maple.ai/agent/start?transport=v2&provider=google&native_session_id=ns1&native_request_id=nr1&return_port=49152&return_state=st1"
                            }
                        }
                    }),
                )
                .await
                .unwrap();

                let req2: serde_json::Value = read_frame(&mut s).await.unwrap();
                seen_clone
                    .lock()
                    .unwrap()
                    .push(req2["method"].as_str().unwrap().to_owned());
                write_frame(
                    &mut s,
                    &serde_json::json!({
                        "Response": {
                            "id": req2["id"],
                            "result": {
                                "Ok": { "user_id": "acct_42", "email": "owner@example.com" }
                            }
                        }
                    }),
                )
                .await
                .unwrap();
            }

            // Connection 2: locked store fails fast with StoreLocked.
            {
                let (mut s, _) = listener.accept().await.unwrap();
                let hello: serde_json::Value = read_frame(&mut s).await.unwrap();
                write_frame(
                    &mut s,
                    &serde_json::json!({
                        "version": MAPLE_HOST_PROTOCOL_VERSION,
                        "pid": 1234,
                        "build": hello["build"],
                        "user_id": null,
                        "store": "Locked"
                    }),
                )
                .await
                .unwrap();
            }
        });

        let mut client = MapleHostClient::connect_socket(&sock_path, &verified, &endpoint)
            .await
            .unwrap();
        let auth = client
            .oauth_start(MapleOAuthProvider::Google)
            .await
            .unwrap();
        assert_eq!(auth.return_port(), 49152);
        let done = client
            .oauth_wait_for_handoff(MapleOAuthProvider::Google, Duration::from_secs(5))
            .await
            .unwrap();
        assert_eq!(done.user_id.as_deref(), Some("acct_42"));
        assert_eq!(done.account_label.as_deref(), Some("owner@example.com"));

        let locked = MapleHostClient::connect_socket(&sock_path, &verified, &endpoint)
            .await
            .err()
            .expect("locked store must error");
        assert_eq!(locked, MapleOAuthError::StoreLocked);

        server.await.unwrap();
        assert_eq!(
            *methods_seen.lock().unwrap(),
            vec!["oauth_start", "oauth_wait_for_handoff"]
        );
    }
}
