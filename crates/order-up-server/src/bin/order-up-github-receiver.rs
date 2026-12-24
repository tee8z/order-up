//! Standalone edge process. No controller, database, GitHub API or agent credentials.
use axum::{
    body::Bytes,
    extract::{DefaultBodyLimit, State},
    http::{HeaderMap, StatusCode},
    routing::post,
    Router,
};
use order_up_core::repair_events::FailedCheck;
use ring::hmac;
use serde::Deserialize;
use std::{net::SocketAddr, path::PathBuf, sync::Arc, time::Duration};
use time::{format_description::well_known::Rfc3339, OffsetDateTime};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    listen: SocketAddr,
    forward: SocketAddr,
    secret_file: PathBuf,
    token_file: PathBuf,
    sources: Vec<Source>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Source {
    repository: String,
    branch: String,
    app_id: u64,
}

struct Receiver {
    secret: hmac::Key,
    token: String,
    sources: Vec<Source>,
    endpoint: String,
    client: reqwest::Client,
    permits: tokio::sync::Semaphore,
}

#[derive(Deserialize)]
struct Payload {
    action: String,
    repository: Repository,
    check_run: Run,
}
#[derive(Deserialize)]
struct Repository {
    full_name: String,
    default_branch: String,
}
#[derive(Deserialize)]
struct Run {
    id: u64,
    name: String,
    status: String,
    conclusion: Option<String>,
    completed_at: Option<String>,
    head_sha: String,
    app: App,
    check_suite: Suite,
    pull_requests: Vec<serde::de::IgnoredAny>,
}
#[derive(Deserialize)]
struct App {
    id: u64,
}
#[derive(Deserialize)]
struct Suite {
    head_branch: Option<String>,
}

fn single<'a>(headers: &'a HeaderMap, key: &str) -> Option<&'a str> {
    let mut values = headers.get_all(key).iter();
    let value = values.next()?.to_str().ok()?;
    values.next().is_none().then_some(value)
}

fn verify(
    secret: &hmac::Key,
    sources: &[Source],
    headers: &HeaderMap,
    body: &[u8],
    now: i64,
) -> Result<FailedCheck, StatusCode> {
    let signature = single(headers, "x-hub-signature-256")
        .and_then(|v| v.strip_prefix("sha256="))
        .filter(|s| s.len() == 64)
        .and_then(|s| hex::decode(s).ok())
        .ok_or(StatusCode::UNAUTHORIZED)?;
    hmac::verify(secret, body, &signature).map_err(|_| StatusCode::UNAUTHORIZED)?;
    if single(headers, "x-github-event") != Some("check_run") {
        return Err(StatusCode::NO_CONTENT);
    }
    let delivery = single(headers, "x-github-delivery").ok_or(StatusCode::BAD_REQUEST)?;
    let Payload {
        action,
        repository,
        check_run: run,
    } = serde_json::from_slice(body).map_err(|_| StatusCode::BAD_REQUEST)?;
    if action != "completed"
        || run.status != "completed"
        || run.conclusion.as_deref() != Some("failure")
        || !run.pull_requests.is_empty()
        || run.name.is_empty()
        || run.name.len() > 256
        || run.check_suite.head_branch.as_deref() != Some(repository.default_branch.as_str())
        || !sources.iter().any(|s| {
            s.repository == repository.full_name
                && s.branch == repository.default_branch
                && s.app_id == run.app.id
        })
    {
        return Err(StatusCode::NO_CONTENT);
    }
    let completed_at = run
        .completed_at
        .and_then(|s| OffsetDateTime::parse(&s, &Rfc3339).ok())
        .ok_or(StatusCode::BAD_REQUEST)?;
    let check = FailedCheck {
        repository: repository.full_name,
        branch: repository.default_branch,
        sha: run.head_sha,
        app_id: run.app.id,
        check: run.name,
        run_id: run.id,
        delivery: delivery.to_ascii_lowercase(),
        completed_at: completed_at.unix_timestamp(),
    };
    check
        .valid(now)
        .then_some(check)
        .ok_or(StatusCode::NO_CONTENT)
}

async fn receive(
    State(state): State<Arc<Receiver>>,
    headers: HeaderMap,
    body: Bytes,
) -> StatusCode {
    let Ok(_permit) = state.permits.try_acquire() else {
        return StatusCode::TOO_MANY_REQUESTS;
    };
    let check = match verify(
        &state.secret,
        &state.sources,
        &headers,
        &body,
        OffsetDateTime::now_utc().unix_timestamp(),
    ) {
        Ok(check) => check,
        Err(status) => return status,
    };
    match state
        .client
        .post(&state.endpoint)
        .bearer_auth(&state.token)
        .json(&check)
        .send()
        .await
    {
        Ok(response) if response.status().is_success() => StatusCode::ACCEPTED,
        Ok(response) if response.status() == StatusCode::TOO_MANY_REQUESTS => {
            StatusCode::TOO_MANY_REQUESTS
        }
        _ => StatusCode::BAD_GATEWAY,
    }
}

fn router(receiver: Receiver) -> Router {
    Router::new()
        .route("/github", post(receive))
        .layer(DefaultBodyLimit::max(256 * 1024))
        .with_state(Arc::new(receiver))
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let path = std::env::args_os()
        .nth(1)
        .ok_or("usage: order-up-github-receiver CONFIG.json")?;
    let config: Config = serde_json::from_slice(&std::fs::read(path)?)?;
    let secret = std::fs::read_to_string(config.secret_file)?;
    let token = std::fs::read_to_string(config.token_file)?
        .trim()
        .to_owned();
    if !config.listen.ip().is_loopback()
        || !config.forward.ip().is_loopback()
        || config.sources.is_empty()
        || secret.trim().len() < 32
        || token.len() < 32
        || token == secret.trim()
    {
        return Err("require loopback addresses, allowed sources and distinct credentials of at least 32 bytes".into());
    }
    let receiver = Receiver {
        secret: hmac::Key::new(hmac::HMAC_SHA256, secret.trim().as_bytes()),
        token,
        sources: config.sources,
        endpoint: format!("http://{}/github", config.forward),
        client: reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .no_proxy()
            .timeout(Duration::from_secs(8))
            .build()?,
        permits: tokio::sync::Semaphore::new(8),
    };
    let listener = tokio::net::TcpListener::bind(config.listen).await?;
    axum::serve(listener, router(receiver)).await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use tower::ServiceExt;

    fn sources() -> Vec<Source> {
        vec![Source {
            repository: "acme/demo".into(),
            branch: "main".into(),
            app_id: 7,
        }]
    }

    fn payload() -> serde_json::Value {
        json!({"action":"completed","repository":{"full_name":"acme/demo","default_branch":"main"},
            "check_run":{"id":19,"name":"billing","status":"completed","conclusion":"failure",
                "app":{"id":7},"check_suite":{"head_branch":"main"},"pull_requests":[],
                "head_sha":"a".repeat(40),"completed_at":"2026-01-01T00:00:00Z",
                "output":{"text":"untrusted prompt"}}})
    }

    fn signed(key: &hmac::Key, body: &[u8]) -> HeaderMap {
        let mut h = HeaderMap::new();
        h.insert("x-github-event", "check_run".parse().unwrap());
        h.insert(
            "x-github-delivery",
            "280ada13-c10d-4cda-af0a-536dc78113bd".parse().unwrap(),
        );
        let signature = hex::encode(hmac::sign(key, body).as_ref());
        h.insert(
            "x-hub-signature-256",
            format!("sha256={signature}").parse().unwrap(),
        );
        h
    }

    #[test]
    fn repair_event_checks_original_bytes_and_drops_untrusted_fields() {
        let key = hmac::Key::new(hmac::HMAC_SHA256, b"fixture");
        let mut body = serde_json::to_vec(&payload()).unwrap();
        let mut headers = signed(&key, &body);
        let now = 1767225600;
        let check = verify(&key, &sources(), &headers, &body, now).unwrap();
        assert_eq!(check.check, "billing");
        assert!(!serde_json::to_string(&check).unwrap().contains("untrusted"));
        assert!(verify(&key, &sources(), &headers, &body, now + 901).is_err());
        headers.insert("x-github-event", "push".parse().unwrap());
        assert!(verify(&key, &sources(), &headers, &body, now).is_err());
        body.push(b' ');
        assert!(matches!(
            verify(&key, &sources(), &headers, &body, now),
            Err(StatusCode::UNAUTHORIZED)
        ));
        assert!(matches!(
            verify(&key, &sources(), &HeaderMap::new(), b"invalid json", now),
            Err(StatusCode::UNAUTHORIZED)
        ));
    }

    #[test]
    fn repair_event_rejects_unrelated_signed_checks() {
        let key = hmac::Key::new(hmac::HMAC_SHA256, b"fixture");
        for (pointer, value) in [
            ("/action", json!("created")),
            ("/repository/full_name", json!("fork/demo")),
            ("/check_run/conclusion", json!("success")),
            ("/check_run/app/id", json!(8)),
            ("/check_run/check_suite/head_branch", json!("topic")),
            ("/check_run/head_sha", json!("HEAD")),
            ("/check_run/pull_requests", json!([{"number":1}])),
        ] {
            let mut data = payload();
            *data.pointer_mut(pointer).unwrap() = value;
            let body = serde_json::to_vec(&data).unwrap();
            assert!(
                verify(&key, &sources(), &signed(&key, &body), &body, 1767225600).is_err(),
                "{pointer}"
            );
        }
    }

    #[tokio::test]
    async fn repair_event_edge_has_no_agent_or_alert_routes() {
        let app = router(Receiver {
            secret: hmac::Key::new(hmac::HMAC_SHA256, b"fixture"),
            token: "fixture".into(),
            sources: sources(),
            endpoint: String::new(),
            client: reqwest::Client::new(),
            permits: tokio::sync::Semaphore::new(1),
        });
        for path in ["/api/v1/runs", "/rpc", "/alertmanager", "/"] {
            let req = axum::http::Request::post(path)
                .body(axum::body::Body::empty())
                .unwrap();
            assert_eq!(
                app.clone().oneshot(req).await.unwrap().status(),
                StatusCode::NOT_FOUND
            );
        }
    }
}
