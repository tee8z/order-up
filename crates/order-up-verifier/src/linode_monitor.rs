//! Fixed, aggregate-only monitoring snapshot collector & private HTTP server.
//! Ports `factory/linode/snapshot.py` and `factory/linode/serve.py`.

use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{anyhow, ensure, Result};
use axum::extract::State;
use axum::http::{header, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::Router;
use order_up_core::format_utc_seconds;
use serde_json::{Map, Value};
use time::OffsetDateTime;
use tokio::sync::Mutex;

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
    let raw = match value {
        Value::String(s) => s.clone(),
        other => other.to_string(),
    };
    let collapsed = raw.split_whitespace().collect::<Vec<_>>().join(" ");
    collapsed.chars().take(120).collect()
}

fn filter_labels(obj: &Map<String, Value>) -> Map<String, Value> {
    let allowed: BTreeSet<&str> = LABELS.iter().copied().collect();
    let mut out = Map::new();
    for (k, v) in obj {
        if allowed.contains(k.as_str()) {
            out.insert(k.clone(), Value::String(sanitize_label(v)));
        }
    }
    out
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
        let bytes = resp.bytes().await?;
        ensure!(bytes.len() <= 512 * 1024, "Oversized response");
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
    let res = async {
        let cred_dir = std::env::var("CREDENTIALS_DIRECTORY")?;
        let token = std::fs::read_to_string(PathBuf::from(cred_dir).join("grafana-token"))?
            .trim()
            .to_owned();
        let resp = client
            .get("http://127.0.0.1:3000/api/prometheus/grafana/api/v1/alerts")
            .header(reqwest::header::AUTHORIZATION, format!("Bearer {token}"))
            .send()
            .await?
            .error_for_status()?;
        let bytes = resp.bytes().await?;
        ensure!(bytes.len() <= 512 * 1024, "Oversized response");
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

pub async fn collect_snapshot() -> Result<Vec<u8>> {
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(5))
        .redirect(reqwest::redirect::Policy::none())
        .build()?;

    let mut readings = BTreeMap::new();
    for &(name, service, expr) in QUERIES {
        readings.insert(name.to_owned(), query_vector(&client, service, expr).await);
    }
    let gf = grafana_alerts(&client).await;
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
    body: Vec<u8>,
    expires: Option<Instant>,
}

async fn handle_snapshot(State(cache): State<Arc<Mutex<CacheEntry>>>) -> Response {
    let mut guard = cache.lock().await;
    let expired = guard.expires.is_none_or(|exp| Instant::now() >= exp);
    if expired {
        match collect_snapshot().await {
            Ok(bytes) => {
                guard.body = bytes;
                guard.expires = Some(Instant::now() + Duration::from_secs(30));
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
    let body = guard.body.clone();
    drop(guard);
    (
        [
            (header::CONTENT_TYPE, "application/json"),
            (header::CACHE_CONTROL, "no-store"),
        ],
        body,
    )
        .into_response()
}

pub async fn serve_snapshot(listen: SocketAddr) -> Result<()> {
    let state = Arc::new(Mutex::new(CacheEntry::default()));
    let app = Router::new()
        .route("/snapshot", get(handle_snapshot))
        .with_state(state);
    let listener = tokio::net::TcpListener::bind(listen).await?;
    axum::serve(listener, app).await?;
    Ok(())
}
