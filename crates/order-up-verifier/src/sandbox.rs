//! Entry point for the deployment's credential-free verifier template.
use crate::candidate_paths;
use crate::check::{self, SeedConfig, VerifyOptions, VerifyOutcome, STAGE_FAILED};
use crate::projects::{digest, target};
use anyhow::{anyhow, bail, ensure, Context, Result};
use order_up_adapters::verifier::{SandboxTask, MAX_CONTROL_RECORD_BYTES};
use serde::Serialize;
use serde_json::{json, Map, Value};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::io::Write;
use std::path::{Component, Path, PathBuf};
use std::process::Command;
use std::time::{Duration, Instant};
use url::Url;

const MAX_ARTIFACT_BYTES: u64 = 2 * 1024 * 1024 * 1024; // 2 GiB
const ARTIFACT_HTTP_TIMEOUT: Duration = Duration::from_secs(180);

/// Millisecond breakdown emitted in `/dev/termination-log` control JSON.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct SandboxTimingsMs {
    pub git_fetch_ms: u64,
    pub git_checkout_ms: u64,
    pub mtime_normalize_ms: u64,
    pub seed_reflink_ms: u64,
    pub artifact_get_ms: u64,
    pub artifact_put_ms: u64,
}

/// Trusted pod-template environment controls for fast Rust sandbox verification.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SandboxEnvConfig {
    pub canonical_work_dir: Option<PathBuf>,
    pub target_seed_dir: Option<PathBuf>,
    pub cargo_seed_dir: Option<PathBuf>,
    pub require_reflink: bool,
    pub cargo_target_dir: Option<PathBuf>,
    pub cargo_home: Option<PathBuf>,
    pub rustup_home: Option<String>,
    pub cargo_net_offline: Option<String>,
}

/// Allowlisted artifact transfer contract parsed from `VerifierRequest.payload`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ArtifactTransferSpec {
    pub get_url: Option<Url>,
    pub get_sha256: Option<String>,
    pub put_url: Option<Url>,
}

fn elapsed_ms(started: Instant) -> u64 {
    started.elapsed().as_millis().min(u64::MAX as u128) as u64
}

fn validate_abs_path(name: &str, raw: &str, require_parent: bool) -> Result<PathBuf> {
    let trimmed = raw.trim();
    ensure!(!trimmed.is_empty(), "{name} must not be empty");
    let path = PathBuf::from(trimmed);
    ensure!(path.is_absolute(), "{name} must be an absolute path");
    ensure!(
        !path.components().any(|c| matches!(c, Component::ParentDir)),
        "{name} must not contain parent traversal"
    );
    if require_parent {
        ensure!(
            path.parent().is_some_and(|p| p != path),
            "{name} must have a parent directory"
        );
    }
    Ok(path)
}

fn parse_bool_flag(raw: Option<&str>) -> bool {
    raw.map(str::trim)
        .is_some_and(|v| matches!(v, "1" | "true" | "TRUE" | "yes" | "YES"))
}

fn validate_http_url(name: &str, raw: &str) -> Result<Url> {
    let trimmed = raw.trim();
    let parsed = Url::parse(trimmed).with_context(|| format!("invalid {name} URL"))?;
    ensure!(
        matches!(parsed.scheme(), "http" | "https"),
        "{name} must use http or https scheme"
    );
    ensure!(parsed.host_str().is_some(), "{name} must specify a host");
    ensure!(
        parsed.username().is_empty() && parsed.password().is_none(),
        "{name} must not contain embedded credentials"
    );
    for (k, _) in parsed.query_pairs() {
        let lower = k.to_ascii_lowercase();
        ensure!(
            !matches!(
                lower.as_str(),
                "aws_access_key_id"
                    | "aws_secret_access_key"
                    | "aws_session_token"
                    | "x-amz-credential"
                    | "x-amz-security-token"
                    | "password"
                    | "secret"
            ),
            "{name} must not carry raw credentials in query parameters"
        );
    }
    Ok(parsed)
}

fn validate_sha256_hex(name: &str, raw: &str) -> Result<String> {
    let trimmed = raw.trim();
    ensure!(
        trimmed.len() == 64
            && trimmed
                .bytes()
                .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')),
        "{name} must be a 64-character lowercase hex SHA-256 digest"
    );
    Ok(trimmed.to_owned())
}

impl SandboxEnvConfig {
    pub fn from_env() -> Result<Self> {
        let get = |k: &str| {
            std::env::var(k)
                .ok()
                .map(|s| s.trim().to_owned())
                .filter(|s| !s.is_empty())
        };
        Self::from_lookup(get)
    }

    fn from_lookup<F>(mut get: F) -> Result<Self>
    where
        F: FnMut(&str) -> Option<String>,
    {
        let canonical_work_dir = match get("ORDER_UP_CANONICAL_WORK_DIR") {
            Some(raw) => Some(validate_abs_path(
                "ORDER_UP_CANONICAL_WORK_DIR",
                &raw,
                true,
            )?),
            None => None,
        };
        let target_seed_dir = match get("ORDER_UP_TARGET_SEED_DIR") {
            Some(raw) => Some(validate_abs_path("ORDER_UP_TARGET_SEED_DIR", &raw, false)?),
            None => None,
        };
        let cargo_seed_dir = match get("ORDER_UP_CARGO_SEED_DIR") {
            Some(raw) => Some(validate_abs_path("ORDER_UP_CARGO_SEED_DIR", &raw, false)?),
            None => None,
        };
        let require_reflink = parse_bool_flag(get("ORDER_UP_REQUIRE_REFLINK").as_deref());
        let cargo_target_dir = match get("CARGO_TARGET_DIR") {
            Some(raw) => Some(validate_abs_path("CARGO_TARGET_DIR", &raw, false)?),
            None => None,
        };
        let cargo_home = match get("CARGO_HOME") {
            Some(raw) => Some(validate_abs_path("CARGO_HOME", &raw, false)?),
            None => None,
        };
        let rustup_home = get("RUSTUP_HOME");
        let cargo_net_offline = get("CARGO_NET_OFFLINE");
        Ok(Self {
            canonical_work_dir,
            target_seed_dir,
            cargo_seed_dir,
            require_reflink,
            cargo_target_dir,
            cargo_home,
            rustup_home,
            cargo_net_offline,
        })
    }

    pub fn work_parent(&self, fallback_inputs: &Path) -> PathBuf {
        self.canonical_work_dir
            .as_deref()
            .and_then(Path::parent)
            .map(Path::to_path_buf)
            .unwrap_or_else(|| fallback_inputs.to_path_buf())
    }

    pub fn build_seed_config(&self, work_parent: &Path) -> SeedConfig {
        let target_dir = self.cargo_target_dir.clone().or_else(|| {
            if self.canonical_work_dir.is_some() || self.target_seed_dir.is_some() {
                Some(work_parent.join("target"))
            } else {
                None
            }
        });
        let cargo_home = self.cargo_home.clone().or_else(|| {
            if self.cargo_seed_dir.is_some() {
                Some(work_parent.join("cargo"))
            } else {
                None
            }
        });
        SeedConfig {
            target_seed_dir: self.target_seed_dir.clone(),
            cargo_seed_dir: self.cargo_seed_dir.clone(),
            target_dir,
            cargo_home,
            require_reflink: self.require_reflink,
        }
    }
}

impl ArtifactTransferSpec {
    pub fn from_payloads(
        verified_payload: &Map<String, Value>,
        raw_payload: &Map<String, Value>,
    ) -> Result<Self> {
        let field = |key: &str| -> Result<Option<&str>> {
            match verified_payload.get(key).or_else(|| raw_payload.get(key)) {
                None | Some(Value::Null) => Ok(None),
                Some(Value::String(s)) if !s.trim().is_empty() => Ok(Some(s.as_str())),
                Some(_) => bail!("invalid {key} field in sandbox payload"),
            }
        };
        let raw_get_url = field("artifact_get_url")?;
        let raw_get_sha = field("artifact_get_sha256")?;
        let raw_put_url = field("artifact_put_url")?;

        let (get_url, get_sha256) = match (raw_get_url, raw_get_sha) {
            (None, None) => (None, None),
            (Some(u), Some(sha)) => (
                Some(validate_http_url("artifact_get_url", u)?),
                Some(validate_sha256_hex("artifact_get_sha256", sha)?),
            ),
            (Some(_), None) => bail!("artifact_get_url requires artifact_get_sha256"),
            (None, Some(_)) => bail!("artifact_get_sha256 requires artifact_get_url"),
        };
        let put_url = match raw_put_url {
            Some(u) => Some(validate_http_url("artifact_put_url", u)?),
            None => None,
        };
        Ok(Self {
            get_url,
            get_sha256,
            put_url,
        })
    }
}

fn artifact_http_client() -> Result<reqwest::Client> {
    static CLIENT: std::sync::OnceLock<std::result::Result<reqwest::Client, String>> =
        std::sync::OnceLock::new();
    CLIENT
        .get_or_init(|| {
            reqwest::Client::builder()
                .timeout(ARTIFACT_HTTP_TIMEOUT)
                .redirect(reqwest::redirect::Policy::none())
                .build()
                .map_err(|err| format!("failed to build artifact HTTP client: {err}"))
        })
        .clone()
        .map_err(|msg| anyhow!("{msg}"))
}

/// Download an input artifact from `url` into `dest`, enforcing strict SHA-256
/// verification before atomically moving it into place. Fails closed on any
/// HTTP error, size overflow, or digest mismatch.
pub async fn download_verified_artifact(
    url: &Url,
    expected_sha256: &str,
    dest: &Path,
) -> Result<u64> {
    use tokio::io::AsyncWriteExt;

    let expected = validate_sha256_hex("artifact_get_sha256", expected_sha256)?;
    if let Some(parent) = dest.parent() {
        tokio::fs::create_dir_all(parent).await?;
    }
    let part = dest.with_extension("zst.part");
    let _ = tokio::fs::remove_file(&part).await;

    let client = artifact_http_client()?;
    let mut resp = client
        .get(url.clone())
        .send()
        .await
        .context("artifact GET request failed")?;
    ensure!(
        resp.status().is_success(),
        "artifact GET returned HTTP {}",
        resp.status()
    );

    let mut hasher = Sha256::new();
    let mut total: u64 = 0;
    let write_res: Result<()> = async {
        let mut file = tokio::fs::OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(&part)
            .await?;
        while let Some(chunk) = resp.chunk().await.context("artifact GET stream failed")? {
            total = total.saturating_add(chunk.len() as u64);
            ensure!(
                total <= MAX_ARTIFACT_BYTES,
                "artifact exceeds maximum size of {MAX_ARTIFACT_BYTES} bytes"
            );
            hasher.update(&chunk);
            file.write_all(&chunk).await?;
        }
        file.flush().await?;
        Ok(())
    }
    .await;

    if let Err(err) = write_res {
        let _ = tokio::fs::remove_file(&part).await;
        return Err(err);
    }

    let actual = hex::encode(hasher.finalize());
    if actual != expected {
        let _ = tokio::fs::remove_file(&part).await;
        bail!("artifact SHA-256 mismatch: expected {expected}, got {actual}");
    }
    tokio::fs::rename(&part, dest).await?;
    Ok(total)
}

fn read_and_hash_artifact_file(src: &Path, max_bytes: u64) -> Result<(Vec<u8>, String)> {
    use std::io::Read;
    use std::os::unix::fs::OpenOptionsExt;

    let mut file = std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(src)
        .with_context(|| format!("failed to open regular output artifact {}", src.display()))?;
    let meta = file
        .metadata()
        .with_context(|| format!("failed to stat output artifact {}", src.display()))?;
    ensure!(
        meta.file_type().is_file(),
        "output artifact must be a regular file: {}",
        src.display()
    );
    ensure!(
        meta.len() <= max_bytes,
        "output artifact exceeds maximum size of {max_bytes} bytes"
    );

    let mut hasher = Sha256::new();
    let mut bytes = Vec::with_capacity(meta.len().min(64 * 1024 * 1024) as usize);
    let mut buf = [0u8; 64 * 1024];
    let mut total: u64 = 0;
    loop {
        match file.read(&mut buf) {
            Ok(0) => break,
            Ok(n) => {
                total = total.saturating_add(n as u64);
                ensure!(
                    total <= max_bytes,
                    "output artifact exceeds maximum size of {max_bytes} bytes"
                );
                hasher.update(&buf[..n]);
                bytes.extend_from_slice(&buf[..n]);
            }
            Err(err) if err.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(err) => return Err(err.into()),
        }
    }
    Ok((bytes, hex::encode(hasher.finalize())))
}

/// Hash a regular non-symlink output artifact file and upload it via HTTP PUT.
/// Opens the path once with `O_NOFOLLOW | O_NONBLOCK` and validates `fstat` on
/// the descriptor to prevent TOCTOU symlink, FIFO, or size-swap races.
///
/// Note: workspace `reqwest` does not enable the `stream` feature in `Cargo.lock`,
/// so `reqwest::Body::from(tokio::fs::File)` is unavailable without a lockfile
/// update; chunked reading + hashing runs off the Tokio worker thread in
/// `spawn_blocking` and uploads with an explicit `Content-Length`.
pub async fn upload_artifact(url: &Url, src: &Path) -> Result<String> {
    let src_owned = src.to_path_buf();
    let (bytes, sha256) = tokio::task::spawn_blocking(move || {
        read_and_hash_artifact_file(&src_owned, MAX_ARTIFACT_BYTES)
    })
    .await
    .context("artifact read/hash task failed")??;
    let content_len = bytes.len();

    let client = artifact_http_client()?;
    let resp = client
        .put(url.clone())
        .header("content-type", "application/zstd")
        .header(reqwest::header::CONTENT_LENGTH, content_len)
        .header("x-content-sha256", &sha256)
        .body(bytes)
        .send()
        .await
        .context("artifact PUT request failed")?;
    ensure!(
        resp.status().is_success(),
        "artifact PUT returned HTTP {}",
        resp.status()
    );
    Ok(sha256)
}

fn trim_sandbox_receipt_to_limit(receipt: &mut Value) -> Result<Vec<u8>> {
    for field in [
        "dead_dependency_items",
        "skipped_phases",
        "phase_durations_ms",
        "timings_ms",
    ] {
        let bytes = serde_json::to_vec(receipt)?;
        if bytes.len() <= MAX_CONTROL_RECORD_BYTES {
            return Ok(bytes);
        }
        if let Some(obj) = receipt["control"].as_object_mut() {
            obj.remove(field);
        }
    }
    let bytes = serde_json::to_vec(receipt)?;
    if bytes.len() <= MAX_CONTROL_RECORD_BYTES {
        return Ok(bytes);
    }
    if let Some(td) = receipt["control"]
        .as_object_mut()
        .and_then(|c| c.get_mut("regression_proof"))
        .and_then(Value::as_object_mut)
        .and_then(|rp| rp.get_mut("trace_diff"))
        .and_then(Value::as_object_mut)
    {
        td.remove("before");
        td.remove("after");
        td.insert("truncated".into(), Value::Bool(true));
    }
    let bytes = serde_json::to_vec(receipt)?;
    if bytes.len() <= MAX_CONTROL_RECORD_BYTES {
        return Ok(bytes);
    }
    if let Some(rp) = receipt["control"]
        .as_object_mut()
        .and_then(|c| c.get_mut("regression_proof"))
        .and_then(Value::as_object_mut)
    {
        rp.remove("trace_diff");
    }
    let bytes = serde_json::to_vec(receipt)?;
    ensure!(
        bytes.len() <= MAX_CONTROL_RECORD_BYTES,
        "oversized sandbox receipt"
    );
    Ok(bytes)
}

/// Fetch by object ID into a fresh repository and pass a locally generated
/// bundle through the same ancestry, protected-path and base-policy checks
/// as the one-host verifier. No controller filesystem paths cross the boundary.
pub async fn run(data_dir: &Path, result_path: &Path) -> Result<i32> {
    let raw = std::env::var("ORDER_UP_VERIFY").context("missing ORDER_UP_VERIFY")?;
    let task: SandboxTask = serde_json::from_str(&raw)?;
    let verified = SandboxTask::new(&task.request)?;
    ensure!(
        task.repository_url == verified.repository_url,
        "sandbox repository mismatch"
    );
    let env_cfg = SandboxEnvConfig::from_env()?;
    let artifacts =
        ArtifactTransferSpec::from_payloads(&verified.request.payload, &task.request.payload)?;

    let mut verified_req = verified.request.clone();
    verified_req.result_format = Some(1);
    let mut request = serde_json::to_value(&verified_req)?;
    let profile = target(
        verified_req.target_id.as_deref().unwrap_or_default(),
        &data_dir.join("projects.toml"),
    )?;
    ensure!(
        profile["repository"] == request["repository"],
        "sandbox target repository mismatch"
    );
    ensure!(
        request["profile_hash"] == digest(&profile),
        "sandbox target profile changed"
    );
    let repository = match (
        profile["merge"]["remote"].as_str(),
        verified.repository_url.as_deref(),
    ) {
        (Some(enrolled), None) => enrolled,
        (None, Some(forge)) => forge,
        _ => anyhow::bail!("sandbox source does not match target enrollment"),
    };

    let scratch = tempfile::tempdir()?;
    let inputs = scratch.path();
    let work_parent = env_cfg.work_parent(inputs);
    let bundle = inputs.join(candidate_paths::bundle_name(&request, "candidate")?);
    let git = |args: &[&str]| -> Result<()> {
        let status = Command::new("git")
            .current_dir(inputs)
            .env("GIT_TERMINAL_PROMPT", "0")
            .env("GIT_ASKPASS", "")
            // Allow anonymous HTTPS and read-only file mirrors. Git applies
            // trusted insteadOf mappings before enforcing the transport policy.
            .args([
                "-c",
                "credential.helper=",
                "-c",
                "core.hooksPath=/dev/null",
                "-c",
                "protocol.allow=never",
                "-c",
                "protocol.https.allow=always",
                "-c",
                "protocol.file.allow=always",
            ])
            .args(args)
            .status()?;
        ensure!(status.success(), "sandbox git {} failed", args[0]);
        Ok(())
    };
    let mut timings = SandboxTimingsMs::default();
    git(&["init", "--bare", "--quiet"])?;
    let fetch_started = Instant::now();
    git(&[
        "fetch",
        "--no-tags",
        "--no-recurse-submodules",
        "--",
        repository,
        &format!("{}:refs/heads/candidate", task.request.head),
        &format!(
            "{}:refs/heads/base",
            task.request.payload["base"].as_str().unwrap_or_default()
        ),
    ])?;
    timings.git_fetch_ms = elapsed_ms(fetch_started);
    git(&[
        "bundle",
        "create",
        bundle.to_str().context("invalid bundle path")?,
        "refs/heads/candidate",
    ])?;
    request["bundle"] = json!(bundle);

    let mut extra_env = BTreeMap::new();
    if let Some(rustup) = &env_cfg.rustup_home {
        extra_env.insert("RUSTUP_HOME".into(), rustup.clone());
    }
    if let Some(offline) = &env_cfg.cargo_net_offline {
        extra_env.insert("CARGO_NET_OFFLINE".into(), offline.clone());
    }

    let artifacts_dir = work_parent.join("artifacts");
    if let (Some(get_url), Some(get_sha)) = (&artifacts.get_url, &artifacts.get_sha256) {
        let input_path = artifacts_dir.join("input.tar.zst");
        let get_started = Instant::now();
        download_verified_artifact(get_url, get_sha, &input_path).await?;
        timings.artifact_get_ms = elapsed_ms(get_started);
        extra_env.insert(
            "ORDER_UP_ARTIFACT_IN".into(),
            input_path.to_string_lossy().into_owned(),
        );
    }
    let output_artifact_path = artifacts.put_url.as_ref().map(|_| {
        let out_path = artifacts_dir.join("output.tar.zst");
        extra_env.insert(
            "ORDER_UP_ARTIFACT_OUT".into(),
            out_path.to_string_lossy().into_owned(),
        );
        out_path
    });
    if artifacts.put_url.is_some() {
        std::fs::create_dir_all(&artifacts_dir)?;
    }

    let options = VerifyOptions {
        canonical_work_dir: env_cfg.canonical_work_dir.clone(),
        normalize_mtimes: true,
        seed: env_cfg.build_seed_config(&work_parent),
        extra_env,
    };

    // Open before executing untrusted commands. The container exit code and
    // termination message must agree, and stdout is never parsed as evidence.
    let mut result = std::fs::File::create(result_path)?;
    let (outcome, verify_timings) = check::verify_request_with_options(
        &request,
        inputs,
        &inputs.join("work"),
        data_dir,
        &options,
    )
    .await?;
    timings.git_checkout_ms = verify_timings.git_checkout_ms;
    timings.mtime_normalize_ms = verify_timings.mtime_normalize_ms;
    timings.seed_reflink_ms = verify_timings.seed_reflink_ms;

    let (code, mut control) = match outcome {
        VerifyOutcome::Passed(extra) => (0, Value::Object(extra)),
        VerifyOutcome::StageFailed(failure) => {
            eprintln!("{}", failure.message);
            (STAGE_FAILED, json!({"failed_stage": failure.stage}))
        }
    };

    if code == 0 {
        if let (Some(put_url), Some(out_path)) = (&artifacts.put_url, &output_artifact_path) {
            let put_started = Instant::now();
            let sha256 = upload_artifact(put_url, out_path).await?;
            timings.artifact_put_ms = elapsed_ms(put_started);
            control["artifact_sha256"] = json!(sha256);
        }
    }

    control["timings_ms"] = serde_json::to_value(&timings)
        .map_err(|err| anyhow!("failed to serialize sandbox timings: {err}"))?;
    control["head"] = request["head"].clone();
    control["phase"] = request["phase"].clone();
    control["passed"] = json!(code == 0);

    let mut receipt = task.receipt(control);
    let bytes = trim_sandbox_receipt_to_limit(&mut receipt)?;
    result.set_len(0)?;
    result.write_all(&bytes)?;
    Ok(code)
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Bytes;
    use axum::extract::State;
    use axum::http::{HeaderMap, StatusCode};
    use axum::routing::{get, put};
    use axum::Router;
    use std::sync::{Arc, Mutex};

    type StoredArtifact = (Vec<u8>, Option<String>);

    #[derive(Clone, Default)]
    struct MockArtifactState {
        stored: Arc<Mutex<Option<StoredArtifact>>>,
        download_body: Arc<Vec<u8>>,
    }

    async fn serve_download(State(state): State<MockArtifactState>) -> (StatusCode, Bytes) {
        (StatusCode::OK, Bytes::copy_from_slice(&state.download_body))
    }

    async fn serve_upload(
        State(state): State<MockArtifactState>,
        headers: HeaderMap,
        body: Bytes,
    ) -> StatusCode {
        let hdr = headers
            .get("x-content-sha256")
            .and_then(|v| v.to_str().ok())
            .map(str::to_owned);
        *state.stored.lock().unwrap() = Some((body.to_vec(), hdr));
        StatusCode::CREATED
    }

    async fn spawn_mock_artifact_server(download_body: Vec<u8>) -> (String, MockArtifactState) {
        let state = MockArtifactState {
            stored: Arc::new(Mutex::new(None)),
            download_body: Arc::new(download_body),
        };
        let app = Router::new()
            .route("/artifact/in", get(serve_download))
            .route("/artifact/out", put(serve_upload))
            .with_state(state.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        (format!("http://{addr}"), state)
    }

    #[tokio::test]
    async fn artifact_get_verifies_sha256_and_fails_closed_on_mismatch() {
        let payload = b"synthetic-nextest-archive-bytes".to_vec();
        let good_sha = hex::encode(Sha256::digest(&payload));
        let bad_sha = "0".repeat(64);
        let (base_url, _state) = spawn_mock_artifact_server(payload.clone()).await;
        let url = Url::parse(&format!("{base_url}/artifact/in")).unwrap();

        let tmp = tempfile::tempdir().unwrap();
        let bad_dest = tmp.path().join("artifacts/bad.tar.zst");
        let err = download_verified_artifact(&url, &bad_sha, &bad_dest)
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("SHA-256 mismatch"),
            "unexpected error: {err:#}"
        );
        assert!(
            !bad_dest.exists(),
            "mismatched artifact must not be committed"
        );
        assert!(
            !bad_dest.with_extension("zst.part").exists(),
            "partial download must be removed on mismatch"
        );

        let good_dest = tmp.path().join("artifacts/input.tar.zst");
        let size = download_verified_artifact(&url, &good_sha, &good_dest)
            .await
            .unwrap();
        assert_eq!(size, payload.len() as u64);
        assert_eq!(std::fs::read(&good_dest).unwrap(), payload);
    }

    #[tokio::test]
    async fn artifact_put_uploads_regular_file_with_sha256_and_rejects_symlinks() {
        let (base_url, state) = spawn_mock_artifact_server(Vec::new()).await;
        let url = Url::parse(&format!("{base_url}/artifact/out")).unwrap();

        let tmp = tempfile::tempdir().unwrap();
        let real = tmp.path().join("artifacts/output.tar.zst");
        std::fs::create_dir_all(real.parent().unwrap()).unwrap();
        let content = b"compiled-test-archive-payload";
        std::fs::write(&real, content).unwrap();
        let expected_sha = hex::encode(Sha256::digest(content));

        let actual_sha = upload_artifact(&url, &real).await.unwrap();
        assert_eq!(actual_sha, expected_sha);
        let stored = state.stored.lock().unwrap().clone().unwrap();
        assert_eq!(stored.0, content);
        assert_eq!(stored.1.as_deref(), Some(expected_sha.as_str()));

        // Symlink output artifact must be rejected fail-closed.
        let link = tmp.path().join("artifacts/link.tar.zst");
        std::os::unix::fs::symlink(&real, &link).unwrap();
        assert!(upload_artifact(&url, &link).await.is_err());
    }

    #[test]
    fn artifact_transfer_spec_requires_paired_sha256_and_valid_urls() {
        let sha = "a".repeat(64);
        let mut raw = Map::new();
        raw.insert(
            "artifact_get_url".into(),
            json!("http://artifact-proxy.order-up-ci.svc:8080/a?sig=1"),
        );
        // Missing sha256 fails closed.
        assert!(ArtifactTransferSpec::from_payloads(&Map::new(), &raw).is_err());

        // Non-hex or wrong-length sha256 fails closed.
        raw.insert("artifact_get_sha256".into(), json!("not-a-sha"));
        assert!(ArtifactTransferSpec::from_payloads(&Map::new(), &raw).is_err());

        // Valid pair + put URL succeeds even when verified payload stripped the keys.
        raw.insert("artifact_get_sha256".into(), json!(sha.clone()));
        raw.insert(
            "artifact_put_url".into(),
            json!("https://artifact-proxy.order-up-ci.svc:8443/b?sig=2"),
        );
        let spec = ArtifactTransferSpec::from_payloads(&Map::new(), &raw).unwrap();
        assert_eq!(spec.get_sha256.as_deref(), Some(sha.as_str()));
        assert!(spec.get_url.is_some());
        assert!(spec.put_url.is_some());

        // file:// URL fails closed.
        raw.insert("artifact_put_url".into(), json!("file:///etc/passwd"));
        assert!(ArtifactTransferSpec::from_payloads(&Map::new(), &raw).is_err());
    }

    #[test]
    fn sandbox_env_config_validates_canonical_paths_and_derives_defaults() {
        let cfg = SandboxEnvConfig::from_lookup(|k| match k {
            "ORDER_UP_CANONICAL_WORK_DIR" => Some("/work/repo".into()),
            "ORDER_UP_TARGET_SEED_DIR" => Some("/seed/target-seeds".into()),
            "ORDER_UP_CARGO_SEED_DIR" => Some("/seed/cargo-home".into()),
            "ORDER_UP_REQUIRE_REFLINK" => Some("1".into()),
            _ => None,
        })
        .unwrap();
        let parent = cfg.work_parent(Path::new("/tmp/fallback"));
        assert_eq!(parent, PathBuf::from("/work"));
        let seed = cfg.build_seed_config(&parent);
        assert_eq!(seed.target_dir, Some(PathBuf::from("/work/target")));
        assert_eq!(seed.cargo_home, Some(PathBuf::from("/work/cargo")));
        assert!(seed.require_reflink);

        // Relative or parent-traversal paths fail closed.
        assert!(SandboxEnvConfig::from_lookup(|k| match k {
            "ORDER_UP_CANONICAL_WORK_DIR" => Some("relative/repo".into()),
            _ => None,
        })
        .is_err());
        assert!(SandboxEnvConfig::from_lookup(|k| match k {
            "ORDER_UP_TARGET_SEED_DIR" => Some("/seed/../etc".into()),
            _ => None,
        })
        .is_err());
    }

    #[test]
    fn trim_sandbox_receipt_preserves_artifact_sha256_within_limit() {
        let mut big_durations = serde_json::Map::new();
        for i in 0..80 {
            big_durations.insert(format!("stage/{}-{i}", "x".repeat(60)), json!(1234));
        }
        let sha = "f".repeat(64);
        let mut receipt = json!({
            "task_id": "verify-0123456789abcdef-0",
            "base": "a".repeat(40),
            "stage_hash": "b".repeat(64),
            "profile_hash": "c".repeat(64),
            "control": {
                "head": "d".repeat(40),
                "phase": "verification",
                "passed": true,
                "artifact_sha256": sha,
                "timings_ms": {
                    "git_fetch_ms": 10,
                    "git_checkout_ms": 20,
                    "mtime_normalize_ms": 3,
                    "seed_reflink_ms": 5,
                    "artifact_get_ms": 0,
                    "artifact_put_ms": 40
                },
                "phase_durations_ms": big_durations,
                "skipped_phases": ["stage/ui"],
            }
        });
        let bytes = trim_sandbox_receipt_to_limit(&mut receipt).unwrap();
        assert!(bytes.len() <= MAX_CONTROL_RECORD_BYTES);
        assert_eq!(
            receipt["control"]["artifact_sha256"].as_str(),
            Some("f".repeat(64).as_str())
        );
        assert!(receipt["control"].get("phase_durations_ms").is_none());
        assert!(receipt["control"].get("timings_ms").is_some());

        // Regression-proof trace_diff is trimmed/dropped so sandbox termination
        // receipts never fail on Kubernetes's 4 KiB termination-log ceiling.
        let mut rp_receipt = json!({
            "task_id": "task-rp",
            "base": "a".repeat(40),
            "stage_hash": "b".repeat(64),
            "profile_hash": "c".repeat(64),
            "control": {
                "head": "d".repeat(40),
                "phase": "regression-proof",
                "passed": true,
                "regression_proof": {
                    "test": "t::bug",
                    "workspace": ".",
                    "baseline_outcome": "failed",
                    "candidate_outcome": "passed",
                    "trace_diff": {
                        "summary": { "test": "t::bug", "headline": "1 error resolved" },
                        "before": ["y".repeat(6000)],
                        "after": []
                    }
                }
            }
        });
        let rp_bytes = trim_sandbox_receipt_to_limit(&mut rp_receipt).unwrap();
        assert!(rp_bytes.len() <= MAX_CONTROL_RECORD_BYTES);
        assert_eq!(rp_receipt["control"]["regression_proof"]["test"], "t::bug");
    }

    #[test]
    fn read_and_hash_artifact_file_streams_chunks_and_enforces_limit() {
        let tmp = tempfile::tempdir().unwrap();
        let file = tmp.path().join("chunked.tar.zst");
        let payload: Vec<u8> = (0..(150 * 1024)).map(|i| (i % 251) as u8).collect();
        std::fs::write(&file, &payload).unwrap();

        let (bytes, sha) = read_and_hash_artifact_file(&file, 256 * 1024).unwrap();
        assert_eq!(bytes.len(), payload.len());
        assert_eq!(bytes, payload);
        assert_eq!(sha, hex::encode(Sha256::digest(&payload)));

        let err = read_and_hash_artifact_file(&file, 64 * 1024).unwrap_err();
        assert!(
            err.to_string().contains("exceeds maximum size"),
            "unexpected error: {err:#}"
        );
    }
}
