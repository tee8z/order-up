//! The only network and persistence boundary for Fleet predictions.
use super::{Cache, Live};
use anyhow::{ensure, Result};
use order_up_core::fleet_learning::{LearningCohort, Receiver, Snapshot};
use reqwest::{header, Client, StatusCode, Url};
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
use std::fs::{File, OpenOptions};
use std::io::{ErrorKind, Read};
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Weak};
use std::time::Duration;
use tokio::task::{self, JoinSet};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

const LIMIT: usize = 256 * 1024;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    kitchen_id: Uuid,
    origin: String,
    subscriptions: Vec<Subscription>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Subscription {
    repository: String,
    channel: Uuid,
    token: String,
    cohorts: BTreeSet<LearningCohort>,
}

impl Config {
    fn read(path: &Path, kitchen_id: &str) -> Result<Self> {
        ensure!(path.is_absolute());
        let file = OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
            .open(path)?;
        let meta = file.metadata()?;
        ensure!(meta.is_file() && meta.permissions().mode() & 0o077 == 0);
        let mut bytes = Vec::new();
        file.take((LIMIT + 1) as u64).read_to_end(&mut bytes)?;
        ensure!(bytes.len() <= LIMIT);
        let config: Self = serde_json::from_slice(&bytes)?;
        ensure!(config.kitchen_id.to_string() == kitchen_id);
        ensure!((1..=8).contains(&config.subscriptions.len()));
        let mut channels = BTreeSet::new();
        let mut tokens = BTreeSet::new();
        let mut repos = BTreeSet::new();
        for sub in &config.subscriptions {
            ensure!(
                sub.channel.get_version_num() == 4
                    && sub.channel.get_variant() == uuid::Variant::RFC4122
            );
            ensure!(channels.insert(sub.channel) && tokens.insert(&sub.token));
            ensure!(
                !sub.repository.is_empty() && repos.insert(sub.repository.to_ascii_lowercase())
            );
            ensure!(!sub.token.is_empty() && sub.token.bytes().all(|b| b.is_ascii_graphic()));
            ensure!((1..=128).contains(&sub.cohorts.len()));
            for c in &sub.cohorts {
                ensure!([
                    &c.target,
                    &c.profile_hash,
                    &c.stage_hash,
                    &c.task_kind,
                    &c.adapter,
                    &c.model
                ]
                .iter()
                .all(|s| !s.trim().is_empty() && s.trim() == s.as_str()));
            }
        }
        Ok(config)
    }

    fn endpoint(&self) -> Result<Url> {
        let mut url = Url::parse(&self.origin)?;
        ensure!(url.has_host() && url.username().is_empty() && url.password().is_none());
        ensure!(url.path() == "/" && url.query().is_none() && url.fragment().is_none());
        // Plain HTTP is restricted to numeric loopback tunnel endpoints.
        ensure!(
            url.scheme() == "https"
                || (url.scheme() == "http"
                    && matches!(url.host_str(), Some("127.0.0.1" | "[::1]")))
        );
        url.set_path("/api/v1/fleet/learning");
        Ok(url)
    }
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Floor {
    channel: Uuid,
    kitchen_id: Uuid,
    repository: String,
    version: u64,
    valid_from: i64,
}

struct Store {
    path: PathBuf,
    _lock: File,
    #[cfg(test)]
    before_rename: Option<Box<dyn Fn() + Send + Sync>>,
}

impl Store {
    fn try_open(
        path: PathBuf,
        kitchen_id: Uuid,
        channel: Uuid,
        repository: String,
    ) -> Result<Option<(Arc<Self>, Floor)>> {
        let lock = OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .mode(0o600)
            .custom_flags(libc::O_NOFOLLOW)
            .open(path.with_extension("lock"))?;
        match lock.try_lock() {
            Ok(()) => {}
            Err(std::fs::TryLockError::WouldBlock) => return Ok(None),
            Err(std::fs::TryLockError::Error(error)) => return Err(error.into()),
        }
        let floor: Floor = match File::open(&path) {
            Ok(file) => serde_json::from_reader(file)?,
            Err(e) if e.kind() == ErrorKind::NotFound => Floor {
                channel,
                kitchen_id,
                repository: repository.clone(),
                version: 0,
                valid_from: 0,
            },
            Err(e) => return Err(e.into()),
        };
        ensure!(
            floor.kitchen_id == kitchen_id
                && floor.channel == channel
                && floor.repository == repository
        );
        Ok(Some((
            Arc::new(Self {
                path,
                _lock: lock,
                #[cfg(test)]
                before_rename: None,
            }),
            floor,
        )))
    }

    // A cancelled subscriber cannot release the channel lock while an old
    // blocking write can still rename over a replacement subscriber's state.
    fn save(&self, floor: &Floor) -> Result<()> {
        let parent = self.path.parent().expect("path under controller state");
        let mut temp = tempfile::NamedTempFile::new_in(parent)?;
        serde_json::to_writer(&mut temp, floor)?;
        temp.as_file().sync_all()?;
        #[cfg(test)]
        if let Some(pause) = &self.before_rename {
            pause();
        }
        temp.persist(&self.path)?;
        File::open(parent)?.sync_all()?;
        Ok(())
    }
}

impl Cache {
    pub(crate) fn start(
        &self,
        db: Arc<order_up_db::OrderUpWriteDb>,
        state: PathBuf,
        cancel: CancellationToken,
    ) -> JoinSet<()> {
        let mut tasks = JoinSet::new();
        let Some(path) = std::env::var_os("ORDER_UP_FLEET_LEARNING_FILE") else {
            return tasks;
        };
        if crate::coder_shadow::disabled() {
            return tasks;
        }
        let cache = self.clone();
        tasks.spawn(async move {
            let mut channels = JoinSet::new();
            tokio::select! {
                biased;
                _ = cancel.cancelled() => {}
                result = cache.run(db, state, path.into(), &mut channels) => {
                    if result.is_err() {
                        // Never log config, bearer tokens, server payloads or URLs.
                        tracing::warn!("Fleet learning unavailable, retaining local shadow scoring");
                    }
                }
            }
            channels.shutdown().await;
        });
        tasks
    }

    async fn run(
        self,
        db: Arc<order_up_db::OrderUpWriteDb>,
        root: PathBuf,
        path: PathBuf,
        channels: &mut JoinSet<Result<()>>,
    ) -> Result<()> {
        let id = order_up_db::controller_events::kitchen_id(db.readers())
            .await?
            .ok_or_else(|| anyhow::anyhow!("missing kitchen identity"))?;
        let config = task::spawn_blocking(move || Config::read(&path, &id)).await??;
        let endpoint = config.endpoint()?;
        let client = Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(Duration::from_secs(5))
            .timeout(Duration::from_secs(30))
            .build()?;
        for sub in config.subscriptions {
            let (cache, root, client, endpoint, kitchen_id) = (
                self.clone(),
                root.clone(),
                client.clone(),
                endpoint.clone(),
                config.kitchen_id,
            );
            channels.spawn(async move {
                let mut feed = Feed::open(cache, root, kitchen_id, sub).await?;
                feed.listen(&client, &endpoint).await
            });
        }
        while let Some(result) = channels.join_next().await {
            if !matches!(result, Ok(Ok(()))) {
                tracing::warn!("Fleet subscription stopped, retaining local shadow scoring");
            }
        }
        Ok(())
    }
}

struct Feed {
    cache: Cache,
    // Observe expiry even while another repository holds the map write lock.
    published: Weak<Live>,
    receiver: Receiver,
    floor: Floor,
    store: Arc<Store>,
    authorization: header::HeaderValue,
}

impl Drop for Feed {
    fn drop(&mut self) {
        self.cache.invalidate(&self.floor.repository);
    }
}

enum Update {
    Replace(Snapshot),
    Unchanged,
    Invalidate,
    Offline,
}

impl Feed {
    async fn open(
        cache: Cache,
        root: PathBuf,
        kitchen_id: Uuid,
        sub: Subscription,
    ) -> Result<Self> {
        Self::open_with_retry(cache, root, kitchen_id, sub, tokio::time::sleep).await
    }

    async fn open_with_retry<F: std::future::Future<Output = ()>>(
        cache: Cache,
        root: PathBuf,
        kitchen_id: Uuid,
        sub: Subscription,
        mut delay: impl FnMut(Duration) -> F,
    ) -> Result<Self> {
        // An aborted task may leave a blocking save in progress. Only a
        // contended channel lock is retryable. Read the floor under that lock.
        let channel = sub.channel;
        let path = root.join(format!("fleet-learning-{channel}.json"));
        let mut backoff = Duration::from_millis(50);
        let (store, floor) = loop {
            let path = path.clone();
            let repository = sub.repository.clone();
            let opened = task::spawn_blocking(move || {
                Store::try_open(path, kitchen_id, channel, repository)
            })
            .await??;
            if let Some(opened) = opened {
                break opened;
            }
            delay(backoff).await;
            backoff = (backoff * 2).min(Duration::from_secs(2));
        };
        let receiver = Receiver::resume(channel, sub.cohorts, floor.version);
        let mut authorization = header::HeaderValue::from_str(&format!("Bearer {}", sub.token))?;
        authorization.set_sensitive(true);
        Ok(Self {
            cache,
            published: Weak::new(),
            receiver,
            floor,
            store,
            authorization,
        })
    }

    async fn listen(&mut self, client: &Client, endpoint: &Url) -> Result<()> {
        let mut backoff = 1;
        loop {
            let update = self
                .request(client, endpoint)
                .await
                .unwrap_or(Update::Offline);
            if self
                .apply(update, time::OffsetDateTime::now_utc().unix_timestamp())
                .await?
            {
                backoff = 1;
                // Bound request rate even if a server returns immediate 204s.
                tokio::time::sleep(Duration::from_millis(250)).await;
            } else {
                tokio::time::sleep(Duration::from_secs(backoff)).await;
                backoff = (2 * backoff).min(30);
            }
        }
    }

    async fn request(&self, client: &Client, endpoint: &Url) -> Result<Update> {
        let mut req = client
            .get(endpoint.clone())
            .header(header::AUTHORIZATION, self.authorization.clone());
        if self.floor.version != 0 {
            req = req.header("X-Fleet-After", self.floor.version);
        }
        let mut response = req.send().await?;
        match response.status() {
            StatusCode::OK => {}
            StatusCode::NO_CONTENT => return Ok(Update::Unchanged),
            status if status.is_server_error() || status == StatusCode::TOO_MANY_REQUESTS => {
                return Ok(Update::Offline)
            }
            _ => return Ok(Update::Invalidate),
        }
        let mut body = Vec::new();
        while let Some(chunk) = response.chunk().await? {
            if chunk.len() > LIMIT - body.len() {
                return Ok(Update::Invalidate);
            }
            body.extend_from_slice(&chunk);
        }
        Ok(serde_json::from_slice(&body).map_or(Update::Invalidate, Update::Replace))
    }

    async fn apply(&mut self, update: Update, now: i64) -> Result<bool> {
        let accepted = match update {
            Update::Unchanged | Update::Offline => {
                if let Some(live) = self.published.upgrade() {
                    live.observe_expiry(now);
                }
                return Ok(matches!(update, Update::Unchanged));
            }
            Update::Invalidate => false,
            Update::Replace(next) => {
                next.valid_from >= self.floor.valid_from && self.receiver.accept(next, now)
            }
        };
        if !accepted {
            // Authorization loss, rollback, incompatible data and malformed
            // replacements discard the estimate but never reset the version floor.
            self.receiver.invalidate();
            self.cache.invalidate(&self.floor.repository);
            return Ok(false);
        }

        let received = tokio::time::Instant::now();
        let snapshot = self
            .receiver
            .current(now)
            .expect("accepted at this instant");
        self.floor.version = snapshot.version;
        self.floor.valid_from = snapshot.valid_from;
        let store = self.store.clone();
        let floor = self.floor.clone();
        self.cache.invalidate(&floor.repository);
        task::spawn_blocking(move || store.save(&floor)).await??;
        self.published = self
            .cache
            .replace(&self.floor.repository, snapshot, now, received);
        Ok(true)
    }
}

#[cfg(test)]
mod tests;
