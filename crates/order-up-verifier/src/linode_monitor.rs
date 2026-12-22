//! Fixed, aggregate-only monitoring snapshot collector & private HTTP server.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{anyhow, ensure, Result};
use axum::body::Bytes;
use axum::extract::{Request, State};
use axum::http::{header, StatusCode};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::Router;
use order_up_core::format_utc_seconds;
use serde_json::{Map, Value};
use sha2::{Digest, Sha256};
use time::OffsetDateTime;
use tokio::sync::{watch, Mutex};

const MAX_MONITOR_RESPONSE_BYTES: usize = 512 * 1024;
const MAX_GRAFANA_TOKEN_BYTES: usize = 4096;

const QUERIES: &[(&str, &str, &str)] = &[
    ("readiness", "prometheus", "sample_ready"),
    (
        "readiness_sample_age_seconds",
        "prometheus",
        "time() - timestamp(sample_ready)",
    ),
    ("scrapes", "prometheus", "up"),
    ("uptime_seconds", "prometheus", "sample_uptime_seconds"),
    (
        "server_errors_15m",
        "prometheus",
        r#"sum by(status) (increase(sample_http_requests_total{status=~"5.."}[15m]))"#,
    ),
    ("prometheus_alerts", "prometheus", "ALERTS"),
    (
        "application_log_counts_1h",
        "loki",
        r#"sum by(level) (count_over_time({host="sample",unit="sample.service"}[1h]))"#,
    ),
];

const LABELS: &[&str] = &[
    "__name__",
    "instance",
    "job",
    "level",
    "status",
    "alertname",
    "alertstate",
    "severity",
];

fn sanitize_label(value: &Value) -> String {
    let owned;
    let raw = match value {
        Value::String(s) => s.as_str(),
        other => {
            owned = other.to_string();
            owned.as_str()
        }
    };
    let mut out = String::new();
    let mut chars_written = 0usize;
    for word in raw.split_whitespace() {
        if chars_written >= 120 {
            break;
        }
        if !out.is_empty() {
            out.push(' ');
            chars_written += 1;
            if chars_written >= 120 {
                break;
            }
        }
        for ch in word.chars() {
            if chars_written >= 120 {
                break;
            }
            out.push(ch);
            chars_written += 1;
        }
    }
    out
}

fn filter_labels(obj: &Map<String, Value>) -> Map<String, Value> {
    let mut out = Map::new();
    for (k, v) in obj {
        if LABELS.contains(&k.as_str()) {
            out.insert(k.clone(), Value::String(sanitize_label(v)));
        }
    }
    out
}

async fn read_bounded_response(mut resp: reqwest::Response, max_bytes: usize) -> Result<Vec<u8>> {
    if let Some(len) = resp.content_length() {
        ensure!(len <= max_bytes as u64, "Oversized response");
    }
    let mut bytes = Vec::new();
    while let Some(chunk) = resp.chunk().await? {
        ensure!(
            bytes.len().saturating_add(chunk.len()) <= max_bytes,
            "Oversized response"
        );
        bytes.extend_from_slice(&chunk);
    }
    Ok(bytes)
}

async fn query_vector(client: &reqwest::Client, service: &str, expression: &str) -> Value {
    let endpoint = if service == "prometheus" {
        "http://127.0.0.1:9090/api/v1/query"
    } else {
        "http://127.0.0.1:3100/loki/api/v1/query"
    };
    let Ok(mut url) = url::Url::parse(endpoint) else {
        return serde_json::json!({"error": "Monitoring read failed or exceeded the allowed response shape."});
    };
    url.query_pairs_mut().append_pair("query", expression);

    let res = async {
        let resp = client.get(url).send().await?.error_for_status()?;
        let bytes = read_bounded_response(resp, MAX_MONITOR_RESPONSE_BYTES).await?;
        let parsed: Value = serde_json::from_slice(&bytes)?;
        ensure!(
            parsed.get("status").and_then(Value::as_str) == Some("success")
                && parsed
                    .get("data")
                    .and_then(|d| d.get("resultType"))
                    .and_then(Value::as_str)
                    == Some("vector"),
            "Expected a vector"
        );
        let rows = parsed["data"]["result"]
            .as_array()
            .ok_or_else(|| anyhow!("Expected a vector"))?;
        ensure!(rows.len() <= 64, "Too many series");
        let mut projected = Vec::with_capacity(rows.len());
        for row in rows {
            let pair = row
                .get("value")
                .and_then(Value::as_array)
                .filter(|a| a.len() == 2)
                .ok_or_else(|| anyhow!("Missing value"))?;
            let timestamp = parse_f64(&pair[0])?;
            let value = parse_f64(&pair[1])?;
            let labels = row
                .get("metric")
                .and_then(Value::as_object)
                .map(filter_labels)
                .unwrap_or_default();
            projected.push(serde_json::json!({
                "labels": labels,
                "value": value,
                "timestamp": timestamp,
            }));
        }
        Ok::<Value, anyhow::Error>(serde_json::json!({ "samples": projected }))
    }
    .await;

    res.unwrap_or_else(
        |_| serde_json::json!({"error": "Monitoring read failed or exceeded the allowed response shape."}),
    )
}

fn parse_f64(v: &Value) -> Result<f64> {
    let n = match v {
        Value::Number(num) => num.as_f64().ok_or_else(|| anyhow!("non-finite"))?,
        Value::String(s) => s.parse::<f64>()?,
        _ => anyhow::bail!("invalid sample number"),
    };
    ensure!(n.is_finite(), "Non-finite sample");
    Ok(n)
}

async fn grafana_alerts(client: &reqwest::Client) -> Value {
    use tokio::io::AsyncReadExt;

    let res = async {
        let cred_dir = std::env::var("CREDENTIALS_DIRECTORY")?;
        let file = tokio::fs::File::open(PathBuf::from(cred_dir).join("grafana-token")).await?;
        let mut raw_token = Vec::new();
        file.take((MAX_GRAFANA_TOKEN_BYTES as u64).saturating_add(1))
            .read_to_end(&mut raw_token)
            .await?;
        ensure!(
            raw_token.len() <= MAX_GRAFANA_TOKEN_BYTES,
            "Oversized grafana token"
        );
        let token = String::from_utf8(raw_token)?.trim().to_owned();
        let resp = client
            .get("http://127.0.0.1:3000/api/prometheus/grafana/api/v1/alerts")
            .header(reqwest::header::AUTHORIZATION, format!("Bearer {token}"))
            .send()
            .await?
            .error_for_status()?;
        let bytes = read_bounded_response(resp, MAX_MONITOR_RESPONSE_BYTES).await?;
        let parsed: Value = serde_json::from_slice(&bytes)?;
        ensure!(
            parsed.get("status").and_then(Value::as_str) == Some("success"),
            "Invalid Grafana response"
        );
        let alerts = parsed
            .get("data")
            .and_then(|d| d.get("alerts"))
            .and_then(Value::as_array)
            .ok_or_else(|| anyhow!("Invalid Grafana response"))?;
        ensure!(alerts.len() <= 128, "Too many alerts");
        let projected: Vec<Value> = alerts
            .iter()
            .map(|alert| {
                let labels = alert
                    .get("labels")
                    .and_then(Value::as_object)
                    .map(filter_labels)
                    .unwrap_or_default();
                let state: String = alert
                    .get("state")
                    .and_then(Value::as_str)
                    .unwrap_or("unknown")
                    .chars()
                    .take(40)
                    .collect();
                serde_json::json!({ "labels": labels, "state": state })
            })
            .collect();
        Ok::<Value, anyhow::Error>(serde_json::json!({ "alerts": projected }))
    }
    .await;

    res.unwrap_or_else(|_| serde_json::json!({"error": "Grafana alert states are unavailable."}))
}

fn monitor_http_client() -> Result<reqwest::Client> {
    Ok(reqwest::Client::builder()
        .timeout(Duration::from_secs(5))
        .redirect(reqwest::redirect::Policy::none())
        .build()?)
}

pub async fn collect_snapshot() -> Result<Vec<u8>> {
    let client = monitor_http_client()?;
    collect_snapshot_with_client(&client).await
}

async fn collect_snapshot_with_client(client: &reqwest::Client) -> Result<Vec<u8>> {
    let mut readings = BTreeMap::new();
    for &(name, service, expr) in QUERIES {
        readings.insert(name.to_owned(), query_vector(client, service, expr).await);
    }
    let gf = grafana_alerts(client).await;
    let gf_ok = gf.get("error").is_none();
    readings.insert("grafana_alerts".to_owned(), gf);

    let result = serde_json::json!({
        "schema_version": 1,
        "origin": "sample-monitor",
        "collected_at": format_utc_seconds(OffsetDateTime::now_utc()),
        "readings": readings,
        "coverage": {
            "grafana_managed_alerts": gf_ok,
            "deployed_revision": false,
        }
    });
    let output = serde_json::to_vec(&result)?;
    ensure!(
        output.len() <= 64 * 1024,
        "Snapshot exceeded its output limit."
    );
    Ok(output)
}

#[derive(Default)]
struct CacheEntry {
    body: Bytes,
    expires: Option<Instant>,
}

struct ServeState {
    client: reqwest::Client,
    cache: watch::Sender<Arc<CacheEntry>>,
    refresh_lock: Mutex<()>,
    allowed_hosts: Vec<String>,
    token_sha256: [u8; 32],
}

fn token_digest(token: &str) -> [u8; 32] {
    let digest = Sha256::digest(token.as_bytes());
    let mut out = [0u8; 32];
    out.copy_from_slice(&digest);
    out
}

fn constant_time_eq_32(a: &[u8; 32], b: &[u8; 32]) -> bool {
    let mut diff = 0u8;
    for i in 0..32 {
        diff |= a[i] ^ b[i];
    }
    diff == 0
}

fn parse_host_header(raw: &str) -> Option<&str> {
    if raw.is_empty()
        || raw.chars().any(|c| c.is_control() || c.is_whitespace())
        || raw.contains('/')
        || raw.contains('@')
    {
        return None;
    }
    if let Some(rest) = raw.strip_prefix('[') {
        let (addr, tail) = rest.split_once(']')?;
        if addr.parse::<std::net::Ipv6Addr>().is_err() {
            return None;
        }
        if !tail.is_empty() {
            let port = tail.strip_prefix(':')?;
            if port.parse::<u16>().is_err() {
                return None;
            }
        }
        return Some(addr);
    }
    if let Some((host, port)) = raw.split_once(':') {
        if host.is_empty() || port.parse::<u16>().is_err() {
            return None;
        }
        return Some(host);
    }
    Some(raw)
}

fn is_loopback_host(host: &str) -> bool {
    host.eq_ignore_ascii_case("localhost")
        || host
            .parse::<std::net::IpAddr>()
            .is_ok_and(|ip| ip.is_loopback())
}

fn load_snapshot_token_from(creds_dir: Option<&std::path::Path>) -> Result<[u8; 32]> {
    let dir = creds_dir.ok_or_else(|| {
        anyhow!("CREDENTIALS_DIRECTORY must be set with a non-empty snapshot-token file")
    })?;
    let path = dir.join("snapshot-token");
    let raw = std::fs::read_to_string(&path)
        .map_err(|err| anyhow!("failed to read {}: {err}", path.display()))?;
    let trimmed = raw.trim();
    ensure!(
        !trimmed.is_empty() && !trimmed.chars().any(|c| c.is_control() || c.is_whitespace()),
        "snapshot-token in {} must be a single non-empty token without whitespace",
        path.display()
    );
    Ok(token_digest(trimmed))
}

async fn guard_snapshot_request(
    State(state): State<Arc<ServeState>>,
    request: Request,
    next: Next,
) -> Response {
    let mut host_values = request.headers().get_all(header::HOST).iter();
    let Some(first_host) = host_values.next() else {
        return (StatusCode::MISDIRECTED_REQUEST, "missing host header\n").into_response();
    };
    if host_values.next().is_some() {
        return (StatusCode::MISDIRECTED_REQUEST, "duplicate host header\n").into_response();
    }
    let Some(host_name) = first_host.to_str().ok().and_then(parse_host_header) else {
        return (StatusCode::MISDIRECTED_REQUEST, "invalid host header\n").into_response();
    };
    let host_allowed = is_loopback_host(host_name)
        || state
            .allowed_hosts
            .iter()
            .any(|allowed| allowed.eq_ignore_ascii_case(host_name));
    if !host_allowed {
        return (StatusCode::MISDIRECTED_REQUEST, "unknown host name\n").into_response();
    }

    let mut auth_values = request.headers().get_all(header::AUTHORIZATION).iter();
    let authorized = match (auth_values.next(), auth_values.next()) {
        (Some(val), None) => val
            .to_str()
            .ok()
            .and_then(|s| s.strip_prefix("Bearer "))
            .filter(|t| !t.is_empty() && !t.chars().any(|c| c.is_control() || c.is_whitespace()))
            .is_some_and(|supplied| {
                constant_time_eq_32(&token_digest(supplied), &state.token_sha256)
            }),
        _ => false,
    };
    if !authorized {
        return (
            StatusCode::UNAUTHORIZED,
            [(header::WWW_AUTHENTICATE, "Bearer")],
            "missing or invalid bearer token\n",
        )
            .into_response();
    }

    next.run(request).await
}

fn fresh_cached_body(cache: &watch::Sender<Arc<CacheEntry>>, now: Instant) -> Option<Bytes> {
    let cached = cache.borrow();
    if cached.expires.is_some_and(|exp| now < exp) {
        Some(cached.body.clone())
    } else {
        None
    }
}

async fn handle_snapshot(State(state): State<Arc<ServeState>>) -> Response {
    // Lock-free zero-copy fast path when the cached snapshot is still fresh.
    let body = if let Some(body) = fresh_cached_body(&state.cache, Instant::now()) {
        body
    } else {
        // Serialize refreshes on the expired slow path (matching PolicyFileCache).
        let _refresh_guard = state.refresh_lock.lock().await;
        if let Some(body) = fresh_cached_body(&state.cache, Instant::now()) {
            body
        } else {
            match collect_snapshot_with_client(&state.client).await {
                Ok(bytes) => {
                    let body = Bytes::from(bytes);
                    state.cache.send_replace(Arc::new(CacheEntry {
                        body: body.clone(),
                        expires: Some(Instant::now() + Duration::from_secs(30)),
                    }));
                    body
                }
                Err(err) => {
                    return (
                        StatusCode::INTERNAL_SERVER_ERROR,
                        format!("snapshot failed: {err}\n"),
                    )
                        .into_response();
                }
            }
        }
    };
    (
        [
            (header::CONTENT_TYPE, "application/json"),
            (header::CACHE_CONTROL, "no-store"),
        ],
        body,
    )
        .into_response()
}

fn snapshot_router(state: Arc<ServeState>) -> Router {
    Router::new()
        .route("/snapshot", get(handle_snapshot))
        .layer(middleware::from_fn_with_state(
            Arc::clone(&state),
            guard_snapshot_request,
        ))
        .with_state(state)
}

pub async fn serve_snapshot(listen: SocketAddr, allowed_hosts: Vec<String>) -> Result<()> {
    ensure!(
        listen.ip().is_loopback(),
        "linode-serve must bind a loopback address (got {listen})"
    );
    let creds_dir = std::env::var_os("CREDENTIALS_DIRECTORY").map(PathBuf::from);
    let token_sha256 = load_snapshot_token_from(creds_dir.as_deref())?;
    let client = monitor_http_client()?;
    let (cache, _) = watch::channel(Arc::new(CacheEntry::default()));
    let state = Arc::new(ServeState {
        client,
        cache,
        refresh_lock: Mutex::new(()),
        allowed_hosts,
        token_sha256,
    });
    let app = snapshot_router(state);
    let listener = tokio::net::TcpListener::bind(listen).await?;
    axum::serve(listener, app).await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    async fn send_raw(addr: SocketAddr, raw_req: &str) -> String {
        let mut stream = tokio::net::TcpStream::connect(addr).await.unwrap();
        stream.write_all(raw_req.as_bytes()).await.unwrap();
        let mut buf = Vec::new();
        stream.read_to_end(&mut buf).await.unwrap();
        String::from_utf8_lossy(&buf).into_owned()
    }

    #[tokio::test]
    async fn serve_snapshot_rejects_non_loopback_and_missing_token() {
        let non_loopback: SocketAddr = "0.0.0.0:9914".parse().unwrap();
        let err = serve_snapshot(non_loopback, vec![]).await.unwrap_err();
        assert!(err.to_string().contains("loopback"), "{err}");

        let tmp = tempfile::tempdir().unwrap();
        assert!(load_snapshot_token_from(None).is_err());
        assert!(load_snapshot_token_from(Some(tmp.path())).is_err());
        std::fs::write(tmp.path().join("snapshot-token"), "   \n").unwrap();
        assert!(load_snapshot_token_from(Some(tmp.path())).is_err());
        std::fs::write(tmp.path().join("snapshot-token"), "tok-abc-123\n").unwrap();
        assert_eq!(
            load_snapshot_token_from(Some(tmp.path())).unwrap(),
            token_digest("tok-abc-123")
        );
    }

    #[tokio::test]
    async fn snapshot_router_enforces_host_allowlist_and_bearer_auth() {
        let (cache, _) = watch::channel(Arc::new(CacheEntry {
            body: Bytes::from_static(br#"{"ok":true}"#),
            expires: Some(Instant::now() + Duration::from_secs(60)),
        }));
        let state = Arc::new(ServeState {
            client: monitor_http_client().unwrap(),
            cache,
            refresh_lock: Mutex::new(()),
            allowed_hosts: vec!["monitor.example.test".to_owned()],
            token_sha256: token_digest("secret-snapshot-token"),
        });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            axum::serve(listener, snapshot_router(state)).await.unwrap();
        });

        // Unknown Host -> 421
        let resp = send_raw(
            addr,
            "GET /snapshot HTTP/1.1\r\nHost: attacker.invalid\r\nAuthorization: Bearer secret-snapshot-token\r\nConnection: close\r\n\r\n",
        )
        .await;
        assert!(resp.starts_with("HTTP/1.1 421 "), "{resp}");

        // Duplicate Host -> 421
        let resp = send_raw(
            addr,
            "GET /snapshot HTTP/1.1\r\nHost: 127.0.0.1\r\nHost: attacker.invalid\r\nAuthorization: Bearer secret-snapshot-token\r\nConnection: close\r\n\r\n",
        )
        .await;
        assert!(resp.starts_with("HTTP/1.1 421 "), "{resp}");

        // Valid loopback Host without Bearer -> 401
        let resp = send_raw(
            addr,
            "GET /snapshot HTTP/1.1\r\nHost: 127.0.0.1:9914\r\nConnection: close\r\n\r\n",
        )
        .await;
        assert!(resp.starts_with("HTTP/1.1 401 "), "{resp}");

        // Wrong Bearer -> 401
        let resp = send_raw(
            addr,
            "GET /snapshot HTTP/1.1\r\nHost: 127.0.0.1:9914\r\nAuthorization: Bearer wrong\r\nConnection: close\r\n\r\n",
        )
        .await;
        assert!(resp.starts_with("HTTP/1.1 401 "), "{resp}");

        // Valid loopback Host + valid Bearer -> 200
        let resp = send_raw(
            addr,
            "GET /snapshot HTTP/1.1\r\nHost: 127.0.0.1:9914\r\nAuthorization: Bearer secret-snapshot-token\r\nConnection: close\r\n\r\n",
        )
        .await;
        assert!(resp.starts_with("HTTP/1.1 200 "), "{resp}");
        assert!(resp.ends_with(r#"{"ok":true}"#), "{resp}");

        // Non-IPv6 bracketed Host and out-of-range port -> 421
        let resp = send_raw(
            addr,
            "GET /snapshot HTTP/1.1\r\nHost: [localhost]\r\nAuthorization: Bearer secret-snapshot-token\r\nConnection: close\r\n\r\n",
        )
        .await;
        assert!(resp.starts_with("HTTP/1.1 421 "), "{resp}");

        let resp = send_raw(
            addr,
            "GET /snapshot HTTP/1.1\r\nHost: localhost:99999999\r\nAuthorization: Bearer secret-snapshot-token\r\nConnection: close\r\n\r\n",
        )
        .await;
        assert!(resp.starts_with("HTTP/1.1 421 "), "{resp}");

        // Valid IPv6 loopback Host + valid Bearer -> 200
        let resp = send_raw(
            addr,
            "GET /snapshot HTTP/1.1\r\nHost: [::1]:9914\r\nAuthorization: Bearer secret-snapshot-token\r\nConnection: close\r\n\r\n",
        )
        .await;
        assert!(resp.starts_with("HTTP/1.1 200 "), "{resp}");

        // Configured --allow-host + valid Bearer -> 200
        let resp = send_raw(
            addr,
            "GET /snapshot HTTP/1.1\r\nHost: monitor.example.test:443\r\nAuthorization: Bearer secret-snapshot-token\r\nConnection: close\r\n\r\n",
        )
        .await;
        assert!(resp.starts_with("HTTP/1.1 200 "), "{resp}");

        server.abort();
    }

    #[tokio::test]
    async fn snapshot_cache_hit_is_lock_free_and_stream_limit_enforced() {
        let (cache, _) = watch::channel(Arc::new(CacheEntry {
            body: Bytes::from_static(br#"{"cached":true}"#),
            expires: Some(Instant::now() + Duration::from_secs(60)),
        }));
        let state = Arc::new(ServeState {
            client: monitor_http_client().unwrap(),
            cache,
            refresh_lock: Mutex::new(()),
            allowed_hosts: Vec::new(),
            token_sha256: token_digest("tok"),
        });
        let router_state = Arc::clone(&state);
        // Hold refresh_lock across the entire HTTP cache hit to prove hits do not wait on it.
        let _refresh_guard = state.refresh_lock.lock().await;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            axum::serve(listener, snapshot_router(router_state))
                .await
                .unwrap();
        });

        let resp = tokio::time::timeout(
            Duration::from_secs(2),
            send_raw(
                addr,
                "GET /snapshot HTTP/1.1\r\nHost: 127.0.0.1\r\nAuthorization: Bearer tok\r\nConnection: close\r\n\r\n",
            ),
        )
        .await
        .expect("lock-free cache hit should not wait on refresh_lock");
        assert!(resp.starts_with("HTTP/1.1 200 "), "{resp}");
        assert!(resp.ends_with(r#"{"cached":true}"#), "{resp}");
        server.abort();

        // Verify read_bounded_response rejects oversized bodies while streaming.
        let big_app = Router::new().route("/big", get(|| async { "x".repeat(4096) }));
        let big_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let big_addr = big_listener.local_addr().unwrap();
        let big_server = tokio::spawn(async move {
            axum::serve(big_listener, big_app).await.unwrap();
        });
        let client = monitor_http_client().unwrap();
        let resp = client
            .get(format!("http://{big_addr}/big"))
            .send()
            .await
            .unwrap();
        let err = read_bounded_response(resp, 1024).await.unwrap_err();
        assert!(err.to_string().contains("Oversized response"), "{err}");
        big_server.abort();
    }
}
