use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;

use crate::error::{AdapterError, AdapterResult};

/// What a notification channel is capable of delivering.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Capability {
    /// Reaches a person who is not looking at a screen.
    Push,
    /// A person can reply inside the channel.
    Conversation,
    /// Kept with the work for later reading.
    Record,
}

/// Content delivered to a person across push channels.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Notification {
    pub title: Option<String>,
    pub body: String,
}

impl Notification {
    pub fn new(title: impl Into<String>, body: impl Into<String>) -> Self {
        Self {
            title: Some(title.into()),
            body: body.into(),
        }
    }
}

/// Summary returned by [`announce`].
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct AnnounceReport {
    pub sent: usize,
    pub failed: Vec<String>,
}

/// Notification channel contract mirroring `factory/channel.py::Channel`.
#[async_trait]
pub trait NotifyChannel: Send + Sync {
    fn name(&self) -> &'static str;

    fn capabilities(&self) -> &'static [Capability];

    fn can(&self, capability: Capability) -> bool {
        self.capabilities().contains(&capability)
    }

    async fn notify(
        &self,
        person: &str,
        item: &Notification,
        link: Option<&str>,
    ) -> AdapterResult<bool>;
}

/// Configuration for [`NtfyClient`].
#[derive(Debug, Clone)]
pub struct NtfyConfig {
    pub server: String,
    pub topic: String,
    pub token_file: Option<PathBuf>,
    pub timeout: Duration,
}

impl NtfyConfig {
    pub fn new(server: impl Into<String>, topic: impl Into<String>) -> Self {
        Self {
            server: server.into(),
            topic: topic.into(),
            token_file: None,
            timeout: Duration::from_secs(10),
        }
    }

    pub fn with_token_file(mut self, path: impl Into<PathBuf>) -> Self {
        self.token_file = Some(path.into());
        self
    }

    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }
}

/// Push notifications through an ntfy HTTP server.
#[derive(Debug, Clone)]
pub struct NtfyClient {
    server: String,
    topic: String,
    token_file: Option<PathBuf>,
    timeout: Duration,
    http: reqwest::Client,
}

impl NtfyClient {
    pub fn new(config: NtfyConfig) -> AdapterResult<Self> {
        let server = config.server.trim().trim_end_matches('/').to_string();
        let topic = config.topic.trim().to_string();
        if server.is_empty() || topic.is_empty() {
            return Err(AdapterError::refused(
                None,
                "Configure the push server and topic, or leave push unconfigured.",
            ));
        }
        let http = reqwest::Client::builder()
            .connect_timeout(config.timeout)
            .build()
            .map_err(|err| AdapterError::unavailable(format!("HTTP client setup failed: {err}")))?;
        Ok(Self {
            server,
            topic,
            token_file: config.token_file,
            timeout: config.timeout,
            http,
        })
    }
}

#[async_trait]
impl NotifyChannel for NtfyClient {
    fn name(&self) -> &'static str {
        "NtfyChannel"
    }

    fn capabilities(&self) -> &'static [Capability] {
        &[Capability::Push]
    }

    async fn notify(
        &self,
        _person: &str,
        item: &Notification,
        link: Option<&str>,
    ) -> AdapterResult<bool> {
        let title = item
            .title
            .as_deref()
            .filter(|s| !s.is_empty())
            .unwrap_or("order up needs you");
        let url = format!("{}/{}", self.server, self.topic);
        let mut req = self
            .http
            .post(&url)
            .timeout(self.timeout)
            .header(reqwest::header::CONTENT_TYPE, "text/plain; charset=utf-8")
            .header("Title", title)
            .header("Tags", "construction")
            .body(item.body.clone());

        if let Some(click) = link.filter(|s| !s.is_empty()) {
            req = req.header("Click", click);
        }
        if let Some(ref token_file) = self.token_file {
            let token = tokio::fs::read_to_string(token_file)
                .await
                .map_err(|_| AdapterError::unavailable("The push channel is unavailable."))?;
            req = req.bearer_auth(token.trim());
        }

        let resp = req
            .send()
            .await
            .map_err(|_| AdapterError::unavailable("The push channel is unavailable."))?;

        let status = resp.status();
        if status.as_u16() < 300 {
            Ok(true)
        } else {
            Err(AdapterError::unavailable_status(
                status.as_u16(),
                None,
                "The push channel is unavailable.",
            ))
        }
    }
}

/// Broadcast one notification to every push-capable channel, isolating failures.
pub async fn announce(
    channels: &[Arc<dyn NotifyChannel>],
    person: &str,
    item: &Notification,
    link: Option<&str>,
) -> AnnounceReport {
    let mut report = AnnounceReport::default();
    for channel in channels {
        if !channel.can(Capability::Push) {
            continue;
        }
        match channel.notify(person, item, link).await {
            Ok(true) => report.sent += 1,
            Ok(false) => {}
            Err(err) => report.failed.push(format!("{}: {err}", channel.name())),
        }
    }
    report
}
