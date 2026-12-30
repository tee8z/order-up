//! Unified provider onboarding CLI (`order-up provider <status|verify|connect|disconnect>`).
//!
//! Talks exclusively to loopback `order-up-server` `/api/v1/providers/*` endpoints
//! and coordinates local provider adapters (such as the version-checked Maple
//! native-host browser OAuth handoff) behind the same typed contract used by the
//! Providers UI.
//!
//! Security & operational invariants:
//! - Status reads (`order-up provider status`) NEVER trigger model inference.
//! - API keys and setup tokens are NEVER accepted as CLI arguments (rejected with
//!   explicit guidance so secrets never enter shell history or process listings).
//! - Refuses non-loopback `--server-url` endpoints so local auth tokens never leave
//!   the host.
//! - On Ghost Kitchen remote hosts (`host_mode == ghost_kitchen_remote`), directs
//!   the operator to Ghost Kitchen Setup instead of running local cook helpers.

use std::ffi::OsString;
use std::io::{self, IsTerminal, Read, Write};
use std::time::Duration;

use anyhow::{anyhow, bail, Context, Result};
use order_up_adapters::command::{CommandRunner, CommandSpec, TokioCommandRunner};
use order_up_adapters::maple_oauth::{
    inspect_and_verify_maple_build, MapleHostClient, MapleHostEndpoint, MapleOAuthError,
    MapleOAuthProvider, DEFAULT_MAPLE_BIN,
};
use order_up_core::provider_onboarding::{
    default_replacement_behavior_for, validate_ascii_api_key, AuthMechanismKind, AuthState,
    ConnectionUse, CredentialOwner, EnrollmentState, NextProviderAction,
    PersistedCredentialSavedFailedVerifySession, PersistedOnboardingSession,
    ProviderConnectionSnapshot, ProviderDisconnectOutcome, ProviderHostMode, ProviderInstanceId,
    ReplacementBehavior, UsageState, VerificationState,
};
use serde_json::{json, Value};

use crate::advisor_mcp::DEFAULT_SERVER_URL;
use crate::provider_onboarding::ProviderConnectionsSnapshot;

const USAGE: &str = "usage:
  order-up provider status [--json] [--refresh] [--server-url URL]
  order-up provider verify <provider> [--model MODEL] [--json] [--server-url URL]
  order-up provider connect <provider> --use <coding|interactive|usage> [--oauth-provider google|github|apple] [--ssh-host HOST] [--maple-bin PATH] [--timeout SECS] [--verify] [--stage-replacement] [--json] [--server-url URL]
  order-up provider disconnect <provider> [--use <coding|interactive|usage>] [--force] [--maple-bin PATH] [--json] [--server-url URL]";

#[derive(Debug, Clone, PartialEq, Eq)]
struct StatusCommand {
    json: bool,
    refresh: bool,
    server_url: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct VerifyCommand {
    provider: String,
    model: Option<String>,
    json: bool,
    server_url: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct ConnectCommand {
    provider: String,
    uses: Vec<ConnectionUse>,
    oauth_provider: MapleOAuthProvider,
    ssh_host: Option<String>,
    maple_bin: String,
    timeout_secs: u64,
    verify: bool,
    stage_replacement: bool,
    json: bool,
    server_url: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct DisconnectCommand {
    provider: String,
    uses: Vec<ConnectionUse>,
    force: bool,
    maple_bin: String,
    json: bool,
    server_url: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum ProviderCliCommand {
    Help,
    Status(StatusCommand),
    Verify(VerifyCommand),
    Connect(ConnectCommand),
    Disconnect(DisconnectCommand),
}

fn default_server_url() -> String {
    std::env::var("ORDER_UP_SERVER_API")
        .ok()
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| DEFAULT_SERVER_URL.to_owned())
}

fn load_api_token() -> Option<String> {
    if let Ok(raw) = std::env::var("ORDER_UP_API_TOKEN") {
        let trimmed = raw.trim();
        if !trimmed.is_empty() {
            return Some(trimmed.to_owned());
        }
    }
    if let Ok(path) = std::env::var("ORDER_UP_API_TOKEN_FILE") {
        let trimmed_path = path.trim();
        if !trimmed_path.is_empty() {
            if let Ok(contents) = std::fs::read_to_string(trimmed_path) {
                let tok = contents.trim();
                if !tok.is_empty() {
                    return Some(tok.to_owned());
                }
            }
        }
    }
    None
}

fn validate_loopback_server_url(raw: &str) -> Result<String> {
    let trimmed = raw.trim().trim_end_matches('/');
    let parsed = reqwest::Url::parse(trimmed).context("invalid --server-url")?;
    if !parsed.username().is_empty() || parsed.password().is_some() {
        bail!("refusing --server-url with embedded credentials");
    }
    if !matches!(parsed.scheme(), "http" | "https") {
        bail!("--server-url must use http or https");
    }
    let host = parsed.host_str().unwrap_or_default();
    if !matches!(host, "127.0.0.1" | "localhost" | "::1" | "[::1]") {
        bail!("refusing non-loopback --server-url `{trimmed}`; provider CLI talks only to loopback order-up-server");
    }
    Ok(trimmed.to_owned())
}

fn parse_connection_use(raw: &str) -> Result<ConnectionUse> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "coding" | "autonomous_coding" => Ok(ConnectionUse::AutonomousCoding),
        "interactive" | "interactive_sessions" => Ok(ConnectionUse::InteractiveSessions),
        "usage" | "usage_reporting" => Ok(ConnectionUse::UsageReporting),
        other => bail!("invalid --use `{other}` (expected coding, interactive, or usage)"),
    }
}

fn parse_args(args: Vec<OsString>) -> Result<ProviderCliCommand> {
    let strings: Vec<String> = args
        .into_iter()
        .map(|s| {
            s.into_string()
                .map_err(|_| anyhow!("CLI arguments must be valid UTF-8"))
        })
        .collect::<Result<Vec<_>>>()?;

    let mut iter = strings.into_iter();
    let Some(sub) = iter.next() else {
        return Ok(ProviderCliCommand::Help);
    };
    if matches!(sub.as_str(), "-h" | "--help" | "help") {
        return Ok(ProviderCliCommand::Help);
    }

    let mut server_url = default_server_url();

    match sub.as_str() {
        "status" => {
            let mut json = false;
            let mut refresh = false;
            while let Some(arg) = iter.next() {
                match arg.as_str() {
                    "-h" | "--help" => return Ok(ProviderCliCommand::Help),
                    "--json" => json = true,
                    "--refresh" => refresh = true,
                    "--server-url" => {
                        server_url = iter
                            .next()
                            .ok_or_else(|| anyhow!("--server-url requires a URL"))?;
                    }
                    other => bail!("unexpected argument `{other}`\n\n{USAGE}"),
                }
            }
            Ok(ProviderCliCommand::Status(StatusCommand {
                json,
                refresh,
                server_url: validate_loopback_server_url(&server_url)?,
            }))
        }
        "verify" => {
            let mut provider: Option<String> = None;
            let mut model: Option<String> = None;
            let mut json = false;
            while let Some(arg) = iter.next() {
                match arg.as_str() {
                    "-h" | "--help" => return Ok(ProviderCliCommand::Help),
                    "--json" => json = true,
                    "--model" => {
                        model = Some(
                            iter.next()
                                .ok_or_else(|| anyhow!("--model requires a value"))?,
                        );
                    }
                    "--server-url" => {
                        server_url = iter
                            .next()
                            .ok_or_else(|| anyhow!("--server-url requires a URL"))?;
                    }
                    other if !other.starts_with('-') && provider.is_none() => {
                        provider = Some(other.to_owned());
                    }
                    other => bail!("unexpected argument `{other}`\n\n{USAGE}"),
                }
            }
            let provider = provider
                .ok_or_else(|| anyhow!("`order-up provider verify` requires <provider>"))?;
            Ok(ProviderCliCommand::Verify(VerifyCommand {
                provider,
                model,
                json,
                server_url: validate_loopback_server_url(&server_url)?,
            }))
        }
        "connect" => {
            let mut provider: Option<String> = None;
            let mut uses: Vec<ConnectionUse> = Vec::new();
            let mut oauth_provider = MapleOAuthProvider::Google;
            let mut ssh_host: Option<String> = None;
            let mut maple_bin = std::env::var("ORDER_UP_MAPLE_BIN")
                .ok()
                .filter(|s| !s.trim().is_empty())
                .unwrap_or_else(|| DEFAULT_MAPLE_BIN.to_owned());
            let mut timeout_secs: u64 = 900;
            let mut verify = false;
            let mut stage_replacement = false;
            let mut json = false;
            while let Some(arg) = iter.next() {
                match arg.as_str() {
                    "-h" | "--help" => return Ok(ProviderCliCommand::Help),
                    "--api-key" | "--key" | "--token" | "--setup-token" => {
                        bail!(
                            "API keys and tokens must never be passed as CLI arguments (they leak into shell history and ps). Omit `{arg}` and enter the secret at the hidden prompt or pipe it on stdin."
                        );
                    }
                    "--use" => {
                        let raw = iter.next().ok_or_else(|| {
                            anyhow!("--use requires coding, interactive, or usage")
                        })?;
                        for part in raw.split(',') {
                            uses.push(parse_connection_use(part)?);
                        }
                    }
                    "--oauth-provider" => {
                        let raw = iter.next().ok_or_else(|| {
                            anyhow!("--oauth-provider requires google, github, or apple")
                        })?;
                        oauth_provider = MapleOAuthProvider::parse(&raw).ok_or_else(|| {
                            anyhow!("invalid --oauth-provider `{raw}` (expected google, github, or apple)")
                        })?;
                    }
                    "--ssh-host" => {
                        ssh_host = Some(
                            iter.next()
                                .ok_or_else(|| anyhow!("--ssh-host requires a host"))?,
                        );
                    }
                    "--maple-bin" => {
                        maple_bin = iter
                            .next()
                            .ok_or_else(|| anyhow!("--maple-bin requires a path"))?;
                    }
                    "--timeout" => {
                        let raw = iter
                            .next()
                            .ok_or_else(|| anyhow!("--timeout requires seconds"))?;
                        timeout_secs = raw
                            .parse::<u64>()
                            .context("--timeout must be a positive integer")?
                            .clamp(15, 3600);
                    }
                    "--verify" => verify = true,
                    "--stage-replacement" => stage_replacement = true,
                    "--json" => json = true,
                    "--server-url" => {
                        server_url = iter
                            .next()
                            .ok_or_else(|| anyhow!("--server-url requires a URL"))?;
                    }
                    other if !other.starts_with('-') && provider.is_none() => {
                        provider = Some(other.to_owned());
                    }
                    other => bail!("unexpected argument `{other}`\n\n{USAGE}"),
                }
            }
            let provider = provider
                .ok_or_else(|| anyhow!("`order-up provider connect` requires <provider>"))?;
            if uses.is_empty() {
                bail!("`order-up provider connect` requires at least one `--use <coding|interactive|usage>`");
            }
            Ok(ProviderCliCommand::Connect(ConnectCommand {
                provider,
                uses,
                oauth_provider,
                ssh_host,
                maple_bin,
                timeout_secs,
                verify,
                stage_replacement,
                json,
                server_url: validate_loopback_server_url(&server_url)?,
            }))
        }
        "disconnect" => {
            let mut provider: Option<String> = None;
            let mut uses: Vec<ConnectionUse> = Vec::new();
            let mut force = false;
            let mut maple_bin = std::env::var("ORDER_UP_MAPLE_BIN")
                .ok()
                .filter(|s| !s.trim().is_empty())
                .unwrap_or_else(|| DEFAULT_MAPLE_BIN.to_owned());
            let mut json = false;
            while let Some(arg) = iter.next() {
                match arg.as_str() {
                    "-h" | "--help" => return Ok(ProviderCliCommand::Help),
                    "--use" => {
                        let raw = iter.next().ok_or_else(|| {
                            anyhow!("--use requires coding, interactive, or usage")
                        })?;
                        for part in raw.split(',') {
                            uses.push(parse_connection_use(part)?);
                        }
                    }
                    "--force" => force = true,
                    "--maple-bin" => {
                        maple_bin = iter
                            .next()
                            .ok_or_else(|| anyhow!("--maple-bin requires a path"))?;
                    }
                    "--json" => json = true,
                    "--server-url" => {
                        server_url = iter
                            .next()
                            .ok_or_else(|| anyhow!("--server-url requires a URL"))?;
                    }
                    other if !other.starts_with('-') && provider.is_none() => {
                        provider = Some(other.to_owned());
                    }
                    other => bail!("unexpected argument `{other}`\n\n{USAGE}"),
                }
            }
            let provider = provider
                .ok_or_else(|| anyhow!("`order-up provider disconnect` requires <provider>"))?;
            Ok(ProviderCliCommand::Disconnect(DisconnectCommand {
                provider,
                uses,
                force,
                maple_bin,
                json,
                server_url: validate_loopback_server_url(&server_url)?,
            }))
        }
        other => bail!("unknown provider subcommand `{other}`\n\n{USAGE}"),
    }
}

fn build_http_client() -> Result<reqwest::Client> {
    reqwest::Client::builder()
        .timeout(Duration::from_secs(200))
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .context("building loopback HTTP client")
}

async fn api_get_json<T: serde::de::DeserializeOwned>(
    client: &reqwest::Client,
    base_url: &str,
    path: &str,
) -> Result<T> {
    let url = format!("{base_url}{path}");
    let resp = client
        .get(&url)
        .send()
        .await
        .with_context(|| format!("GET {url} failed"))?;
    let status = resp.status();
    let body = resp.text().await.unwrap_or_default();
    if !status.is_success() {
        bail!("order-up-server returned HTTP {status}: {}", body.trim());
    }
    serde_json::from_str(&body).with_context(|| format!("decoding JSON from {path}"))
}

async fn api_post_json<T: serde::de::DeserializeOwned>(
    client: &reqwest::Client,
    base_url: &str,
    path: &str,
    payload: &Value,
    token: Option<&str>,
) -> Result<T> {
    let url = format!("{base_url}{path}");
    let mut req = client
        .post(&url)
        .header("x-order-up-local", "1")
        .json(payload);
    if let Some(tok) = token {
        req = req.header("x-order-up-token", tok);
    }
    let resp = req
        .send()
        .await
        .with_context(|| format!("POST {url} failed"))?;
    let status = resp.status();
    let body = resp.text().await.unwrap_or_default();
    if !status.is_success() {
        bail!("order-up-server returned HTTP {status}: {}", body.trim());
    }
    serde_json::from_str(&body).with_context(|| format!("decoding JSON from {path}"))
}

fn summarize_auth(auth: &AuthState) -> String {
    match auth {
        AuthState::Missing => "missing".to_owned(),
        AuthState::AwaitingUser { mechanism, .. } => format!("awaiting ({})", mechanism.as_str()),
        AuthState::Connected {
            account_label,
            auth_method,
        } => match (account_label.as_deref(), auth_method.as_deref()) {
            (Some(acct), Some(method)) => format!("connected ({acct} · {method})"),
            (Some(acct), None) => format!("connected ({acct})"),
            (None, Some(method)) => format!("connected ({method})"),
            (None, None) => "connected".to_owned(),
        },
        AuthState::Locked { .. } => "locked".to_owned(),
        AuthState::Expired { .. } => "expired".to_owned(),
    }
}

fn summarize_verification(ver: &VerificationState) -> String {
    match ver {
        VerificationState::NeverChecked => "never checked".to_owned(),
        VerificationState::Running { .. } => "running".to_owned(),
        VerificationState::Passed { model, .. } => match model.as_deref() {
            Some(m) => format!("passed ({m})"),
            None => "passed".to_owned(),
        },
        VerificationState::Failed(f) => {
            if f.credential_saved {
                format!("credential saved; failed ({:?})", f.category)
            } else {
                format!("failed ({:?})", f.category)
            }
        }
    }
}

fn summarize_usage(usage: &UsageState) -> String {
    match usage {
        UsageState::Unsupported { .. } => "unsupported".to_owned(),
        UsageState::NeedsAuthorization { .. } => "connect usage".to_owned(),
        UsageState::InsufficientScope { .. } => "insufficient scope".to_owned(),
        UsageState::RateLimited { retry_at, cached } => {
            let suffix = retry_at
                .as_deref()
                .map(|t| format!(" until {t}"))
                .unwrap_or_default();
            if cached.is_some() {
                format!("rate limited (cached{suffix})")
            } else {
                format!("rate limited{suffix}")
            }
        }
        UsageState::Fresh(report) => report
            .plan_label
            .clone()
            .unwrap_or_else(|| "fresh".to_owned()),
        UsageState::Stale { report, .. } => format!(
            "stale ({})",
            report.plan_label.as_deref().unwrap_or("cached")
        ),
        UsageState::Unavailable { .. } => "unavailable".to_owned(),
    }
}

fn summarize_enrollment(enrollment: &EnrollmentState) -> String {
    match enrollment {
        EnrollmentState::Disabled => "disabled".to_owned(),
        EnrollmentState::AwaitingDeployment { .. } => "awaiting deployment".to_owned(),
        EnrollmentState::Enabled { roles } => {
            if roles.is_empty() {
                "enabled".to_owned()
            } else {
                format!("enabled ({})", roles.join(","))
            }
        }
    }
}

fn summarize_next_action(action: NextProviderAction) -> &'static str {
    match action {
        NextProviderAction::None => "—",
        NextProviderAction::Connect => "connect",
        NextProviderAction::ConnectUsage => "connect usage",
        NextProviderAction::VerifyCoding => "verify coding",
        NextProviderAction::RetryVerification => "retry verify",
        NextProviderAction::Reconnect => "reconnect",
        NextProviderAction::Unlock => "unlock",
        NextProviderAction::RefreshUsage => "refresh usage",
        NextProviderAction::EnableForJobs => "enable for jobs",
        NextProviderAction::ManageInGhostKitchen => "manage in Ghost Kitchen",
        NextProviderAction::UpgradeClient => "upgrade client",
    }
}

fn render_status_table(snap: &ProviderConnectionsSnapshot) -> String {
    let mut out = String::new();
    let mode_label = match snap.host_mode {
        ProviderHostMode::LocalBuilder => "local_builder",
        ProviderHostMode::GhostKitchenRemote => "ghost_kitchen_remote",
    };
    out.push_str(&format!(
        "Host mode: {mode_label} | Observed: {} | Usage stale: {}\n",
        snap.observed_at, snap.usage_stale
    ));
    if snap.connections.is_empty() {
        out.push_str("No providers discovered or configured.\n");
        return out;
    }
    for conn in &snap.connections {
        out.push_str(&format!(
            "- {} ({}) [{}]\n  auth: {} | verify: {} | usage: {} | enrollment: {} | next: {}\n",
            conn.display_name,
            conn.provider_id.canonical_id(),
            conn.owner.as_str(),
            summarize_auth(&conn.auth),
            summarize_verification(&conn.verification),
            summarize_usage(&conn.usage),
            summarize_enrollment(&conn.enrollment),
            summarize_next_action(conn.next_action),
        ));
    }
    out
}

fn resolve_target_provider_id(raw: &str, uses: &[ConnectionUse]) -> Result<ProviderInstanceId> {
    let trimmed = raw.trim();
    if let Some(parsed) = ProviderInstanceId::parse(trimmed) {
        if uses == [ConnectionUse::AutonomousCoding]
            && parsed.credential_owner() == CredentialOwner::Operator
        {
            // Autonomous coding uses isolated `kitchen-<slug>` credentials on local builders.
            let isolated = format!("kitchen-{}", parsed.base_slug().as_str());
            if let Some(iso) = ProviderInstanceId::parse(&isolated) {
                return Ok(iso);
            }
        }
        return Ok(parsed);
    }
    bail!("invalid provider identifier `{trimmed}`")
}

fn read_secret_from_stdin(prompt: &str) -> Result<String> {
    let stdin = io::stdin();
    if stdin.is_terminal() {
        // Disable TTY echo via POSIX termios so secrets never appear on screen.
        let mut stderr = io::stderr();
        write!(stderr, "{prompt}")?;
        stderr.flush()?;
        let fd = libc::STDIN_FILENO;
        let mut old: libc::termios = unsafe { std::mem::zeroed() };
        let has_termios = unsafe { libc::tcgetattr(fd, &mut old) } == 0;
        if has_termios {
            let mut noecho = old;
            noecho.c_lflag &= !libc::ECHO;
            unsafe {
                libc::tcsetattr(fd, libc::TCSANOW, &noecho);
            }
        }
        let mut line = String::new();
        let read_res = stdin.read_line(&mut line);
        if has_termios {
            unsafe {
                libc::tcsetattr(fd, libc::TCSANOW, &old);
            }
            let _ = writeln!(stderr);
        }
        read_res.context("reading hidden credential input")?;
        Ok(line)
    } else {
        let mut buf = String::new();
        stdin
            .take(8192)
            .read_to_string(&mut buf)
            .context("reading credential from stdin")?;
        Ok(buf)
    }
}

struct MapleBrowserConnectArgs<'a> {
    client: &'a reqwest::Client,
    server_url: &'a str,
    token: Option<&'a str>,
    provider_id: &'a ProviderInstanceId,
    uses: &'a [ConnectionUse],
    oauth_provider: MapleOAuthProvider,
    ssh_host: Option<&'a str>,
    maple_bin: &'a str,
    timeout_secs: u64,
    as_json: bool,
}

fn extract_maple_completion_identity(
    completed: &order_up_adapters::maple_oauth::MapleCompletedAuth,
) -> Result<String> {
    completed
        .account_label
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .or_else(|| {
            completed
                .user_id
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
        })
        .map(ToOwned::to_owned)
        .ok_or_else(|| {
            anyhow!(
                "Maple native sign-in did not report an account label or user ID; refusing to record an unidentified connection."
            )
        })
}

async fn run_maple_browser_connect(args: MapleBrowserConnectArgs<'_>) -> Result<()> {
    let MapleBrowserConnectArgs {
        client,
        server_url,
        token,
        provider_id,
        uses,
        oauth_provider,
        ssh_host,
        maple_bin,
        timeout_secs,
        as_json,
    } = args;
    let runner = TokioCommandRunner;
    let verified = inspect_and_verify_maple_build(&runner, maple_bin)
        .await
        .map_err(|e| anyhow!("{e}"))?;
    let endpoint = MapleHostEndpoint::derive_from_env(&verified).map_err(|e| anyhow!("{e}"))?;

    let started: PersistedOnboardingSession = api_post_json(
        client,
        server_url,
        "/api/v1/providers/onboarding/start",
        &json!({
            "provider_id": provider_id.canonical_id(),
            "uses": uses,
            "mechanism": AuthMechanismKind::BrowserCallback,
            "ttl_secs": i64::try_from(timeout_secs).unwrap_or(900).clamp(60, 3600),
        }),
        token,
    )
    .await?;
    let session_id = started.meta().session_id.clone();

    let mut host = match MapleHostClient::connect_or_start(maple_bin, &verified, &endpoint).await {
        Ok(h) => h,
        Err(err) => {
            let _ = api_post_json::<Value>(
                client,
                server_url,
                &format!("/api/v1/providers/onboarding/{session_id}/cancel"),
                &json!({}),
                token,
            )
            .await;
            bail!("{err}");
        }
    };

    let prepared = match host.oauth_start(oauth_provider).await {
        Ok(p) => p,
        Err(err) => {
            let _ = host.cancel_oauth().await;
            let _ = api_post_json::<Value>(
                client,
                server_url,
                &format!("/api/v1/providers/onboarding/{session_id}/cancel"),
                &json!({}),
                token,
            )
            .await;
            bail!("{err}");
        }
    };

    let tunnel_host = ssh_host.unwrap_or("lab-builder");
    let tunnel_cmd = prepared
        .ssh_tunnel_command(tunnel_host)
        .map_err(|e| anyhow!("{e}"))?;

    eprintln!(
        "Maple native host verified (version {}). Callback listening on 127.0.0.1:{}.",
        verified.version(),
        prepared.return_port()
    );
    eprintln!("1. On your laptop, forward the loopback callback over SSH:");
    eprintln!("   {tunnel_cmd}");
    eprintln!("2. Open this sign-in link in your desktop browser:");
    eprintln!("   {}", prepared.authorize_url_for_operator());
    eprintln!("Waiting up to {timeout_secs}s for Maple sign-in to finish (Ctrl-C to cancel)...");

    let auth_outcome = tokio::select! {
        res = host.oauth_wait_for_handoff(oauth_provider, Duration::from_secs(timeout_secs)) => res,
        _ = tokio::signal::ctrl_c() => {
            let _ = host.cancel_oauth().await;
            Err(MapleOAuthError::HostRejected("cancelled by operator".to_owned()))
        }
    };

    let completed = match auth_outcome {
        Ok(done) => done,
        Err(err) => {
            let _ = api_post_json::<Value>(
                client,
                server_url,
                &format!("/api/v1/providers/onboarding/{session_id}/cancel"),
                &json!({}),
                token,
            )
            .await;
            bail!("{err}");
        }
    };

    let identity = match extract_maple_completion_identity(&completed) {
        Ok(id) => id,
        Err(err) => {
            let _ = api_post_json::<Value>(
                client,
                server_url,
                &format!("/api/v1/providers/onboarding/{session_id}/cancel"),
                &json!({}),
                token,
            )
            .await;
            return Err(err);
        }
    };

    let submitted: PersistedOnboardingSession = api_post_json(
        client,
        server_url,
        &format!("/api/v1/providers/onboarding/{session_id}/submit"),
        &json!({
            "account_label": identity,
            "verify_coding": false,
        }),
        token,
    )
    .await?;

    if as_json {
        println!("{}", serde_json::to_string_pretty(&submitted)?);
    } else {
        println!(
            "Maple connected (session {} -> {}). Credentials are stored by Maple's native host.",
            submitted.meta().session_id,
            submitted.state_name()
        );
    }
    Ok(())
}

/// Entry point invoked by `order-up provider ...`.
pub async fn run_cli(args: Vec<OsString>) -> Result<()> {
    let cmd = parse_args(args)?;
    let client = build_http_client()?;
    let token = load_api_token();

    match cmd {
        ProviderCliCommand::Help => {
            println!("{USAGE}");
            Ok(())
        }
        ProviderCliCommand::Status(StatusCommand {
            json,
            refresh,
            server_url,
        }) => {
            let path = if refresh {
                "/api/v1/providers/connections?refresh=true"
            } else {
                "/api/v1/providers/connections"
            };
            let snap: ProviderConnectionsSnapshot =
                api_get_json(&client, &server_url, path).await?;
            if json {
                println!("{}", serde_json::to_string_pretty(&snap)?);
            } else {
                print!("{}", render_status_table(&snap));
            }
            Ok(())
        }
        ProviderCliCommand::Verify(VerifyCommand {
            provider,
            model,
            json,
            server_url,
        }) => {
            // Preserve the explicitly named provider so `kitchen-*` runs isolated-cook
            // coding verification while operator IDs (`openrouter`, `gemini`, etc.)
            // reconnect from live non-inference Paseo status/usage.
            let resolved = ProviderInstanceId::parse(&provider).ok_or_else(|| {
                anyhow!(
                    "invalid provider `{provider}` (expected e.g. `kitchen-maple`, `openrouter`, or `gemini`)"
                )
            })?;
            let path = format!("/api/v1/providers/{}/verify", resolved.canonical_id());
            let payload = match model {
                Some(m) => json!({ "model": m }),
                None => json!({}),
            };
            let conn: ProviderConnectionSnapshot =
                api_post_json(&client, &server_url, &path, &payload, token.as_deref()).await?;
            if json {
                println!("{}", serde_json::to_string_pretty(&conn)?);
            } else {
                println!(
                    "{} ({}): {} | next: {}",
                    conn.display_name,
                    conn.provider_id.canonical_id(),
                    summarize_verification(&conn.verification),
                    summarize_next_action(conn.next_action)
                );
            }
            if matches!(conn.verification, VerificationState::Failed(_)) {
                bail!("provider verification failed; saved credentials were preserved");
            }
            Ok(())
        }
        ProviderCliCommand::Connect(ConnectCommand {
            provider,
            uses,
            oauth_provider,
            ssh_host,
            maple_bin,
            timeout_secs,
            verify,
            stage_replacement,
            json,
            server_url,
        }) => {
            let snap: ProviderConnectionsSnapshot =
                api_get_json(&client, &server_url, "/api/v1/providers/connections").await?;
            let provider_id = resolve_target_provider_id(&provider, &uses)?;
            if snap.host_mode == ProviderHostMode::GhostKitchenRemote
                && provider_id.credential_owner() != CredentialOwner::Operator
            {
                bail!(
                    "This host runs in Ghost Kitchen remote mode; connect hosted accounts from Ghost Kitchen Setup."
                );
            }

            let is_maple_browser = provider_id.base_slug().as_str() == "maple"
                && provider_id.credential_owner() == CredentialOwner::Operator
                && uses.iter().any(|u| {
                    matches!(
                        u,
                        ConnectionUse::UsageReporting | ConnectionUse::InteractiveSessions
                    )
                });

            let mechanism_hint = if is_maple_browser {
                AuthMechanismKind::BrowserCallback
            } else if provider_id.base_slug().as_str() == "claude"
                && provider_id.credential_owner() == CredentialOwner::IsolatedCook
            {
                AuthMechanismKind::SetupToken
            } else {
                AuthMechanismKind::ApiKey
            };
            let existing_conn = snap
                .connections
                .iter()
                .find(|c| c.provider_id == provider_id);
            let effective_behavior = existing_conn
                .and_then(|c| c.replacement_behavior.clone())
                .unwrap_or_else(|| {
                    default_replacement_behavior_for(provider_id.credential_owner(), mechanism_hint)
                });
            // Refuse `--stage-replacement` BEFORE starting native Maple browser
            // OAuth or prompting for an API key when isolated staging is unavailable.
            if stage_replacement {
                if let ReplacementBehavior::InPlaceReplacementRequired(ref info) =
                    effective_behavior
                {
                    bail!(
                        "Refusing `--stage-replacement` for {}: {}",
                        provider_id.canonical_id(),
                        info.disclosure
                    );
                }
            }
            if existing_conn.is_some_and(|c| matches!(c.auth, AuthState::Connected { .. })) {
                if let ReplacementBehavior::InPlaceReplacementRequired(ref info) =
                    effective_behavior
                {
                    // Always emit the pre-rotation disclosure to stderr (including
                    // under `--json` so stdout stays clean machine-readable JSON).
                    eprintln!(
                        "Note before rotating {}: {}",
                        provider_id.canonical_id(),
                        info.disclosure
                    );
                }
            }

            if is_maple_browser {
                return run_maple_browser_connect(MapleBrowserConnectArgs {
                    client: &client,
                    server_url: &server_url,
                    token: token.as_deref(),
                    provider_id: &provider_id,
                    uses: &uses,
                    oauth_provider,
                    ssh_host: ssh_host.as_deref(),
                    maple_bin: &maple_bin,
                    timeout_secs,
                    as_json: json,
                })
                .await;
            }

            if !snap.credential_writer_available {
                let slug = provider_id.base_slug().as_str();
                match provider_id.credential_owner() {
                    CredentialOwner::IsolatedCook => {
                        bail!(
                            "No authorized credential writer is configured on this host; install or rotate isolated cook credentials with `order-up-cook-login {slug}` on the builder host, then run `order-up provider verify {}`.",
                            provider_id.canonical_id()
                        );
                    }
                    CredentialOwner::Operator => {
                        bail!(
                            "No authorized credential writer is configured on this host; update your local operator key file or environment variable directly, then run `order-up provider verify {}`.",
                            provider_id.canonical_id()
                        );
                    }
                    CredentialOwner::HostedRunner => {
                        bail!(
                            "Hosted accounts must be connected or rotated through Ghost Kitchen Setup."
                        );
                    }
                }
            }

            let mechanism = if provider_id.base_slug().as_str() == "claude"
                && provider_id.credential_owner() == CredentialOwner::IsolatedCook
            {
                AuthMechanismKind::SetupToken
            } else {
                AuthMechanismKind::ApiKey
            };

            let started: PersistedOnboardingSession = api_post_json(
                &client,
                &server_url,
                "/api/v1/providers/onboarding/start",
                &json!({
                    "provider_id": provider_id.canonical_id(),
                    "uses": uses,
                    "mechanism": mechanism,
                    "ttl_secs": i64::try_from(timeout_secs).unwrap_or(900).clamp(60, 3600),
                }),
                token.as_deref(),
            )
            .await?;
            let session_id = started.meta().session_id.clone();

            let raw_secret = read_secret_from_stdin(&format!(
                "Enter credential for {} (input hidden): ",
                provider_id.canonical_id()
            ))?;
            if let Err(err) = validate_ascii_api_key(&raw_secret) {
                let _ = api_post_json::<Value>(
                    &client,
                    &server_url,
                    &format!("/api/v1/providers/onboarding/{session_id}/cancel"),
                    &json!({}),
                    token.as_deref(),
                )
                .await;
                bail!("{err}");
            }

            let submitted: PersistedOnboardingSession = api_post_json(
                &client,
                &server_url,
                &format!("/api/v1/providers/onboarding/{session_id}/submit"),
                &json!({
                    "api_key": raw_secret,
                    "verify_coding": verify || stage_replacement,
                    "stage_replacement": stage_replacement,
                }),
                token.as_deref(),
            )
            .await?;

            if json {
                println!("{}", serde_json::to_string_pretty(&submitted)?);
            } else {
                match &submitted {
                    PersistedOnboardingSession::Ready { .. } => {
                        println!(
                            "{} connected ({}).",
                            provider_id.canonical_id(),
                            submitted.state_name()
                        );
                    }
                    PersistedOnboardingSession::CredentialSavedFailedVerify(
                        PersistedCredentialSavedFailedVerifySession { failure, .. },
                    ) => {
                        println!(
                            "Credential saved; verification failed ({:?}): {}",
                            failure.category, failure.message
                        );
                        println!(
                            "Retry without re-entering credentials: order-up provider verify {}",
                            provider_id.canonical_id()
                        );
                    }
                    other => {
                        println!(
                            "{} onboarding ended in state: {}",
                            provider_id.canonical_id(),
                            other.state_name()
                        );
                    }
                }
            }
            Ok(())
        }
        ProviderCliCommand::Disconnect(DisconnectCommand {
            provider,
            uses,
            force,
            maple_bin,
            json,
            server_url,
        }) => {
            // Preserve the explicitly named provider for disconnect so an operator
            // provider with `--use coding` is rejected rather than silently rewritten
            // to an isolated `kitchen-*` cook provider.
            let provider_id = ProviderInstanceId::parse(&provider).ok_or_else(|| {
                anyhow!(
                    "invalid provider `{provider}` (expected e.g. `maple`, `kitchen-maple`, or `hosted:<provider>:<id>`)"
                )
            })?;
            // Coordinate with order-up-server FIRST so Ghost Kitchen remote mode,
            // use validation, and active-run protections refuse before local session logout.
            let mut outcome: ProviderDisconnectOutcome = api_post_json(
                &client,
                &server_url,
                &format!(
                    "/api/v1/providers/{}/disconnect",
                    provider_id.canonical_id()
                ),
                &json!({
                    "uses": uses,
                    "force": force,
                }),
                token.as_deref(),
            )
            .await?;

            if !outcome.effect.local_credentials_removed
                && provider_id.base_slug().as_str() == "maple"
                && provider_id.credential_owner() == CredentialOwner::Operator
            {
                let runner = TokioCommandRunner;
                let out = runner
                    .run(
                        CommandSpec::new(&maple_bin, vec!["logout".to_owned()])
                            .with_timeout(Duration::from_secs(30)),
                    )
                    .await
                    .context("running maple logout")?;
                if !out.success() {
                    bail!("`{maple_bin} logout` exited with {:?}", out.status_code);
                }
                apply_cli_maple_logout_success(&mut outcome);
            }

            if json {
                println!("{}", serde_json::to_string_pretty(&outcome)?);
            } else {
                println!("{}", outcome.effect.disclosure);
            }
            Ok(())
        }
    }
}

fn apply_cli_maple_logout_success(outcome: &mut ProviderDisconnectOutcome) {
    let canonical = outcome.provider_id.canonical_id();
    outcome.effect.local_credentials_removed = true;
    outcome.effect.disclosure = match &outcome.effect.upstream_revocation {
        order_up_core::provider_onboarding::UpstreamRevocationMode::ProviderDashboardRequired(
            rev,
        ) => format!(
            "Removed local operator session via `maple logout` and cleared connection state for '{canonical}'; isolated cook credentials were untouched. {}",
            rev.dashboard_hint
        ),
        order_up_core::provider_onboarding::UpstreamRevocationMode::LocalSessionOnly => format!(
            "Removed local operator session via `maple logout` and cleared connection state for '{canonical}'; isolated cook credentials were untouched."
        ),
    };
}

#[cfg(test)]
mod tests {
    use super::*;

    fn os(items: &[&str]) -> Vec<OsString> {
        items.iter().map(OsString::from).collect()
    }

    #[test]
    fn cli_rejects_secrets_on_argv_and_non_loopback_urls() {
        let err = parse_args(os(&[
            "connect",
            "kitchen-maple",
            "--use",
            "coding",
            "--api-key",
            "secret-should-fail",
        ]))
        .unwrap_err();
        assert!(err.to_string().contains("shell history"));

        let url_err = parse_args(os(&[
            "status",
            "--server-url",
            "http://remote.example:8741",
        ]))
        .unwrap_err();
        assert!(url_err.to_string().contains("non-loopback"));

        let parsed = parse_args(os(&[
            "connect",
            "maple",
            "--use",
            "usage",
            "--oauth-provider",
            "google",
            "--ssh-host",
            "lab-builder",
            "--server-url",
            "http://127.0.0.1:8741",
        ]))
        .unwrap();
        assert!(matches!(
            parsed,
            ProviderCliCommand::Connect(ConnectCommand {
                oauth_provider: MapleOAuthProvider::Google,
                stage_replacement: false,
                ..
            })
        ));

        let staged = parse_args(os(&[
            "connect",
            "kitchen-maple",
            "--use",
            "coding",
            "--stage-replacement",
            "--server-url",
            "http://127.0.0.1:8741",
        ]))
        .unwrap();
        assert!(matches!(
            staged,
            ProviderCliCommand::Connect(ConnectCommand {
                stage_replacement: true,
                ..
            })
        ));

        let forced_disc = parse_args(os(&[
            "disconnect",
            "kitchen-maple",
            "--use",
            "coding",
            "--force",
            "--server-url",
            "http://127.0.0.1:8741",
        ]))
        .unwrap();
        assert!(matches!(
            forced_disc,
            ProviderCliCommand::Disconnect(DisconnectCommand { force: true, .. })
        ));
    }

    #[test]
    fn resolve_target_provider_id_maps_coding_to_isolated_cook_without_mixing_operator() {
        assert_eq!(
            resolve_target_provider_id("maple", &[ConnectionUse::AutonomousCoding])
                .unwrap()
                .canonical_id(),
            "kitchen-maple"
        );
        assert_eq!(
            resolve_target_provider_id("maple", &[ConnectionUse::UsageReporting])
                .unwrap()
                .canonical_id(),
            "maple"
        );
        assert_eq!(
            resolve_target_provider_id("hosted:codex:wa_01abc", &[ConnectionUse::AutonomousCoding])
                .unwrap()
                .canonical_id(),
            "hosted:codex:wa_01abc"
        );
    }

    #[test]
    fn cli_maple_logout_fallback_updates_disconnect_outcome_fields() {
        use order_up_core::provider_onboarding::{
            AuthState, DisconnectEffect, ProviderDashboardRevocation, UpstreamRevocationMode,
            UsageState, VerificationState,
        };
        let mut outcome = ProviderDisconnectOutcome {
            provider_id: ProviderInstanceId::parse("maple").unwrap(),
            disconnected_at: "2026-12-29T23:30:00Z".to_owned(),
            uses: vec![
                ConnectionUse::InteractiveSessions,
                ConnectionUse::UsageReporting,
            ],
            auth: AuthState::Missing,
            verification: VerificationState::NeverChecked,
            usage: UsageState::NeedsAuthorization {
                reason: "Disconnected.".to_owned(),
            },
            effect: DisconnectEffect {
                local_state_cleared: true,
                local_credentials_removed: false,
                disables_future_jobs: false,
                isolated_cook_unchanged: true,
                active_runs_in_flight: 0,
                upstream_revocation: UpstreamRevocationMode::ProviderDashboardRequired(
                    ProviderDashboardRevocation {
                        dashboard_hint:
                            "Revoke upstream sessions in the Maple account dashboard.".to_owned(),
                    },
                ),
                disclosure:
                    "Cleared Order Up operator connection state for 'maple' (run the native client logout locally if a session remains on disk); isolated cook credentials were untouched. Revoke upstream sessions in the Maple account dashboard."
                        .to_owned(),
            },
        };

        apply_cli_maple_logout_success(&mut outcome);
        assert!(outcome.effect.local_credentials_removed);
        assert!(
            outcome
                .effect
                .disclosure
                .contains("Removed local operator session via `maple logout`"),
            "unexpected disclosure: {}",
            outcome.effect.disclosure
        );
        assert!(
            outcome
                .effect
                .disclosure
                .contains("Maple account dashboard"),
            "dashboard hint must be preserved: {}",
            outcome.effect.disclosure
        );
        assert!(
            !outcome
                .effect
                .disclosure
                .contains("run the native client logout locally"),
            "successful fallback must not suggest manual logout: {}",
            outcome.effect.disclosure
        );
    }

    #[test]
    fn maple_completion_identity_requires_observed_account_label_or_user_id() {
        use order_up_adapters::maple_oauth::MapleCompletedAuth;
        let base = MapleCompletedAuth {
            account_label: None,
            user_id: None,
        };
        assert!(extract_maple_completion_identity(&base).is_err());

        let blank = MapleCompletedAuth {
            account_label: Some("   ".to_owned()),
            user_id: Some("\t".to_owned()),
        };
        assert!(extract_maple_completion_identity(&blank).is_err());

        let with_uid = MapleCompletedAuth {
            account_label: None,
            user_id: Some("acct_42".to_owned()),
        };
        assert_eq!(
            extract_maple_completion_identity(&with_uid).unwrap(),
            "acct_42"
        );

        let with_label = MapleCompletedAuth {
            account_label: Some("Personal".to_owned()),
            user_id: Some("acct_42".to_owned()),
        };
        assert_eq!(
            extract_maple_completion_identity(&with_label).unwrap(),
            "Personal"
        );
    }
}
