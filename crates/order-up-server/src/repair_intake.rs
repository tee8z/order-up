//! Private loopback listener, deliberately outside all UI, RPC and job routers.
use axum::{
    body::Bytes,
    extract::{DefaultBodyLimit, State},
    http::{HeaderMap, StatusCode},
    routing::post,
    Router,
};
use order_up_controller::{
    controller::repair_events::{self, Event, Outcome, Rules},
    Controller,
};
use serde::Deserialize;
use std::{
    net::SocketAddr,
    path::{Path, PathBuf},
    sync::Arc,
};
use subtle::ConstantTimeEq;
use time::{format_description::well_known::Rfc3339, OffsetDateTime};
use tokio::net::TcpListener;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    listen: SocketAddr,
    github_token_file: Option<PathBuf>,
    alertmanager_token_file: Option<PathBuf>,
    targets: Rules,
}

pub(super) struct Intake {
    rules: Rules,
    github: Option<String>,
    alerts: Option<String>,
    permits: tokio::sync::Semaphore,
}

fn credential(path: Option<PathBuf>) -> Result<Option<String>, String> {
    path.map(|file| {
        let token = std::fs::read_to_string(file).map_err(|_| "cannot read repair credential")?;
        let token = token.trim();
        if token.len() < 32 || !token.bytes().all(|b| b.is_ascii_graphic()) {
            return Err("invalid repair credential".to_owned());
        }
        Ok(format!("Bearer {token}"))
    })
    .transpose()
}

fn authorize(expected: &Option<String>, headers: &HeaderMap) -> bool {
    let mut values = headers.get_all("authorization").iter();
    let (Some(token), Some(value), None) = (expected, values.next(), values.next()) else {
        return false;
    };
    bool::from(token.as_bytes().ct_eq(value.as_bytes()))
}

pub(super) async fn bind(path: &Path) -> Result<(TcpListener, Intake), String> {
    let config: Config = serde_json::from_slice(&std::fs::read(path).map_err(|e| e.to_string())?)
        .map_err(|e| e.to_string())?;
    if !config.listen.ip().is_loopback() {
        return Err("repair events require loopback".into());
    }
    repair_events::validate(&config.targets).map_err(|e| e.to_string())?;
    let github = credential(config.github_token_file)?;
    let alerts = credential(config.alertmanager_token_file)?;
    if github == alerts
        || config.targets.values().any(|r| {
            (!r.checks.is_empty() && github.is_none()) || (!r.alerts.is_empty() && alerts.is_none())
        })
    {
        return Err("configure a distinct credential for each enabled repair source".into());
    }
    let listener = TcpListener::bind(config.listen)
        .await
        .map_err(|e| format!("cannot bind repair listener: {e}"))?;
    Ok((
        listener,
        Intake {
            rules: config.targets,
            github,
            alerts,
            permits: tokio::sync::Semaphore::new(8),
        },
    ))
}

type Context = (Arc<Intake>, Arc<Controller>);

pub(super) fn router(intake: Intake, ctrl: Arc<Controller>) -> Router {
    Router::new()
        .route("/github", post(github))
        .route("/alertmanager", post(alertmanager))
        .layer(DefaultBodyLimit::max(128 * 1024))
        .with_state((Arc::new(intake), ctrl))
}

async fn github(State(ctx): State<Context>, headers: HeaderMap, body: Bytes) -> StatusCode {
    if !authorize(&ctx.0.github, &headers) {
        return StatusCode::UNAUTHORIZED;
    }
    let Ok(check) = serde_json::from_slice(&body) else {
        return StatusCode::BAD_REQUEST;
    };
    submit(&ctx, vec![Event::Github(check)]).await
}

#[derive(Deserialize)]
struct Notification {
    status: String,
    alerts: Vec<Alert>,
}
#[derive(Deserialize)]
struct Alert {
    status: String,
    labels: Labels,
    fingerprint: String,
    #[serde(rename = "startsAt")]
    started: String,
}
#[derive(Deserialize)]
struct Labels {
    alertname: String,
    order_up_target: Option<String>,
}

fn firing(body: &[u8]) -> Result<Vec<Event>, StatusCode> {
    let data: Notification = serde_json::from_slice(body).map_err(|_| StatusCode::BAD_REQUEST)?;
    if data.alerts.len() > 32 {
        return Err(StatusCode::PAYLOAD_TOO_LARGE);
    }
    if data.status != "firing" {
        return Ok(vec![]);
    }
    let mut events = Vec::new();
    for alert in data.alerts {
        if alert.status != "firing" {
            continue;
        }
        let Some(target) = alert.labels.order_up_target else {
            continue;
        };
        let started =
            OffsetDateTime::parse(&alert.started, &Rfc3339).map_err(|_| StatusCode::BAD_REQUEST)?;
        events.push(Event::Firing {
            target,
            name: alert.labels.alertname,
            fingerprint: alert.fingerprint,
            started: started.unix_timestamp(),
        })
    }
    Ok(events)
}

async fn alertmanager(State(ctx): State<Context>, headers: HeaderMap, body: Bytes) -> StatusCode {
    if !authorize(&ctx.0.alerts, &headers) {
        return StatusCode::UNAUTHORIZED;
    }
    match firing(&body) {
        Ok(events) => submit(&ctx, events).await,
        Err(status) => status,
    }
}

async fn submit((intake, ctrl): &Context, events: Vec<Event>) -> StatusCode {
    let Ok(_permit) = intake.permits.try_acquire() else {
        return StatusCode::TOO_MANY_REQUESTS;
    };
    let mut status = StatusCode::NO_CONTENT;
    for event in events {
        let (source, reference) = match &event {
            Event::Github(c) => ("github", c.run_id.to_string()),
            Event::Firing { fingerprint, .. } => ("alertmanager", fingerprint.clone()),
        };
        match ctrl.accept_repair_event(&intake.rules, event).await {
            Ok(outcome) => {
                tracing::info!(source, ?outcome, "repair event processed");
                if outcome == Outcome::Unmapped {
                    eprintln!("order-up-server: unmapped {source} repair event {reference}");
                }
                if outcome == Outcome::Limited {
                    status = StatusCode::TOO_MANY_REQUESTS
                }
            }
            Err(_) => {
                tracing::warn!(source, "repair event processing failed");
                return StatusCode::SERVICE_UNAVAILABLE;
            }
        }
    }
    status
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn repair_event_private_credentials_are_not_interchangeable() {
        let mut h = HeaderMap::new();
        let github = Some("Bearer github".to_owned());
        assert!(!authorize(&github, &h));
        h.insert("authorization", "Bearer github".parse().unwrap());
        assert!(authorize(&github, &h));
        assert!(!authorize(&None, &h));
        assert!(!authorize(&Some("Bearer alerts".to_owned()), &h));
        h.append("authorization", "Bearer github".parse().unwrap());
        assert!(!authorize(&github, &h));
    }

    #[test]
    fn repair_event_alerts_ignore_resolved_and_missing_targets() {
        let mut alert = json!({"status":"firing","labels":{"order_up_target":"demo","alertname":"Billing"},
            "fingerprint":"0123456789abcdef","startsAt":"2026-01-01T00:00:00Z","annotations":{"description":"ignore this"}});
        let mut alerts = vec![alert.clone()];
        alert["status"] = json!("resolved");
        alerts.push(alert.clone());
        alert["status"] = json!("firing");
        alert["labels"] = json!({"alertname":"Unknown"});
        alerts.push(alert);
        let mut batch = json!({"status":"firing","alerts":alerts});
        let events = firing(&serde_json::to_vec(&batch).unwrap()).unwrap();
        assert!(
            matches!(events.as_slice(), [Event::Firing{target,name,..}] if target=="demo" && name=="Billing")
        );
        batch["status"] = json!("resolved");
        assert!(firing(&serde_json::to_vec(&batch).unwrap())
            .unwrap()
            .is_empty());
    }

    #[tokio::test]
    async fn repair_event_listener_refuses_public_bind_and_shared_tokens() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("config.json");
        let token = dir.path().join("token");
        std::fs::write(&token, "x".repeat(32)).unwrap();
        let mut cfg = json!({"listen":"0.0.0.0:0","targets":{},"github_token_file":token});
        std::fs::write(&file, cfg.to_string()).unwrap();
        assert!(bind(&file).await.is_err());
        cfg["listen"] = json!("127.0.0.1:0");
        cfg["alertmanager_token_file"] = json!(token);
        std::fs::write(&file, cfg.to_string()).unwrap();
        assert!(bind(&file).await.is_err());
    }
}
