//! Private, replace-only learning state. Rebuild counts from verified replicas
//! on restart. Persist only cursors and release fingerprints.
use std::collections::BTreeMap;
use std::fs::{self, File};
use std::future::Future;
use std::io::{ErrorKind, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Weak};
use std::time::Duration;
use tokio::sync::OwnedMutexGuard;
use tokio::time::{timeout_at, Instant};

use anyhow::Result;
use order_up_core::digest::FleetReplicaHealth;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use super::verification::{VerificationCounts, Window};
use super::{DevReplicaState, FleetEngine, LiveReplicaSlice};
use crate::auth::{CallerIdentity, FleetAuthenticator};
use crate::config::LearningCohort;

mod publication;

const FILE: &str = "learning-cursors-v1.json";
const LOCK: &str = "learning-cursors-v1.lock";

#[derive(Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Cursor {
    tip: u64,
    #[serde(default, skip_serializing_if = "publication::Ledger::empty")]
    releases: publication::Ledger,
    chain: Option<[u8; 32]>,
}

type Cursors = BTreeMap<String, Cursor>;

fn digest(value: &impl Serialize) -> Result<[u8; 32]> {
    Ok(Sha256::digest(serde_json::to_vec(value)?).into())
}

impl super::PublishedChain {
    fn fingerprint(&self) -> Result<[u8; 32]> {
        if let Some(value) = self.fingerprint.get() {
            return Ok(*value);
        }
        let value = digest(&self.objects)?;
        Ok(*self.fingerprint.get_or_init(|| value))
    }
}

impl Cursor {
    fn accepts(&mut self, replica: &DevReplicaState) -> Result<bool> {
        if replica.applied_txid != self.tip {
            return Ok(false);
        }
        let chain = replica.chain.fingerprint()?;
        Ok(*self.chain.get_or_insert(chain) == chain)
    }
}

fn load(dir: &Path) -> Result<Cursors> {
    match fs::read(dir.join(FILE)) {
        Ok(data) => Ok(serde_json::from_slice(&data)?),
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(Cursors::new()),
        Err(e) => Err(e.into()),
    }
}

// Rename replaces the JSON inode. Keep a stable sibling locked for the
// entire lifetime of the in-memory cursor, including any detached writer.
struct CursorStore {
    dir: PathBuf,
    lock: File,
    cursors: Cursors,
}

impl CursorStore {
    fn open(dir: PathBuf) -> Result<Self> {
        fs::create_dir_all(&dir)?;
        let mut options = File::options();
        options.read(true).write(true).create(true).truncate(false);
        #[cfg(unix)]
        std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
        let lock = options.open(dir.join(LOCK))?;
        lock.try_lock().map_err(std::io::Error::from)?;
        let cursors = load(&dir)?;
        Ok(Self { dir, lock, cursors })
    }

    fn persist(&self, cursors: &Cursors) -> Result<()> {
        let dir = &self.dir;
        let path = dir.join(format!(".learning-{}.tmp", uuid::Uuid::new_v4()));
        let mut options = File::options();
        options.write(true).create_new(true);
        #[cfg(unix)]
        std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
        let file = options.open(&path)?;
        let save = || -> Result<()> {
            (&file).write_all(&serde_json::to_vec(cursors)?)?;
            file.sync_all()?;
            fs::rename(&path, dir.join(FILE))?;
            File::open(dir)?.sync_all()?;
            Ok(())
        };
        let result = save();
        if result.is_err() {
            let _ = fs::remove_file(path);
        }
        result
    }
}

impl Drop for CursorStore {
    fn drop(&mut self) {
        let _ = self.lock.unlock();
    }
}

// A cancelled waiter cannot cancel a running blocking operation. Transfer
// the lock to the writer itself so no later refresh can overtake the rename.
// An error (including directory sync after rename) or panic forces a reload.
async fn save_cursors(
    mut guard: OwnedMutexGuard<Learning>,
    cursors: Cursors,
    save: impl FnOnce(&CursorStore, &Cursors) -> Result<()> + Send + 'static,
) -> Result<OwnedMutexGuard<Learning>> {
    tokio::task::spawn_blocking(move || {
        let mut store = guard
            .store
            .take()
            .expect("cursor store acquired before save");
        save(&store, &cursors)?;
        store.cursors = cursors;
        guard.store = Some(store);
        Ok(guard)
    })
    .await?
}

#[derive(Clone)]
struct Contribution {
    chain: [u8; 32],
    live: Weak<LiveReplicaSlice>,
    window: Window,
}

impl Contribution {
    fn current(&self, replica: &DevReplicaState, now: i64) -> bool {
        self.live.ptr_eq(&Arc::downgrade(&replica.live))
            && replica
                .chain
                .fingerprint()
                .is_ok_and(|chain| chain == self.chain)
            && self.window.current(now)
    }
}

type Scope = ([u8; 32], LearningCohort);

// Each poll gives the first scope the entire budget. On timeout, rotate
// past that scope. Any later scope had only the remaining budget and must
// get a full turn next time, even if it was the last entry.
async fn scan_batch<K: Eq, V, T, F: Future<Output = Option<T>>>(
    mut scans: Vec<(K, V)>,
    deferred: &mut Option<K>,
    budget: Duration,
    mut scan: impl FnMut(V, Instant) -> F,
) -> Vec<(K, T)> {
    if let Some(index) = deferred
        .take()
        .and_then(|key| scans.iter().position(|(k, _)| *k == key))
    {
        scans.rotate_left(index);
    }
    let mut complete = Vec::new();
    let mut pending = scans.into_iter().enumerate();
    let deadline = Instant::now() + budget;
    while let Some((index, (key, item))) = pending.next() {
        if Instant::now() >= deadline {
            *deferred = Some(key);
            break;
        }
        let result = timeout_at(deadline, scan(item, deadline)).await;
        // SQLite can observe the deadline before the Tokio timer fires.
        if result.is_err() || Instant::now() >= deadline {
            *deferred = if index == 0 {
                pending.next().map(|(_, (next, _))| next)
            } else {
                Some(key)
            };
            break;
        }
        if let Ok(Some(value)) = result {
            complete.push((key, value));
        }
    }
    complete
}

type Contributions = BTreeMap<Scope, Contribution>;

/// Counts remain private until the caller revalidates current permissions.
/// Dropping the update before publication leaves no cached contributions.
pub(crate) struct PendingUpdate {
    guard: OwnedMutexGuard<Learning>,
    next: Contributions,
}

impl PendingUpdate {
    pub(crate) fn publish(mut self) {
        self.guard.contributions = self.next;
    }
}

#[derive(Default)]
pub(crate) struct Learning {
    deferred: Option<Scope>,
    store: Option<CursorStore>,
    // The digest binds the complete policy grant, including the withdrawal set.
    contributions: Contributions,
}

impl FleetEngine {
    pub(super) fn learning_healthy(&self, state: &DevReplicaState) -> bool {
        state
            .health(
                self.now(),
                self.config.replica_lag_warn_secs,
                self.config.replica_stale_secs,
            )
            .1
            == FleetReplicaHealth::Healthy
    }
}

impl Learning {
    pub(crate) fn clear(&mut self) {
        self.contributions.clear();
        self.deferred = None;
        self.store = None;
    }

    async fn open_store(&mut self, dir: &Path) -> Result<&CursorStore> {
        if self.store.is_none() {
            let dir = dir.to_owned();
            self.store = Some(tokio::task::spawn_blocking(move || CursorStore::open(dir)).await??);
        }
        Ok(self.store.as_ref().expect("opened above"))
    }

    pub(crate) async fn refresh(
        mut guard: OwnedMutexGuard<Self>,
        engine: &FleetEngine,
        auth: &FleetAuthenticator,
    ) -> Result<PendingUpdate> {
        if auth.learning_sources().next().is_none() {
            guard.clear();
            return Ok(PendingUpdate {
                guard,
                next: Contributions::new(),
            });
        }
        let prepared = guard.prepare(engine, auth).await;
        guard.contributions.clear();
        let (cursors, next) = prepared?;
        if guard
            .store
            .as_ref()
            .expect("opened during preparation")
            .cursors
            != cursors
        {
            guard = save_cursors(guard, cursors, CursorStore::persist).await?;
        }
        Ok(PendingUpdate { guard, next })
    }

    async fn prepare(
        &mut self,
        engine: &FleetEngine,
        auth: &FleetAuthenticator,
    ) -> Result<(Cursors, Contributions)> {
        let mut cursors = self
            .open_store(&engine.config.work_dir)
            .await?
            .cursors
            .clone();
        let mut next = BTreeMap::new();
        let tips = engine.observed_tips.lock().await;
        let replicas = engine.replicas_snapshot();
        let observed = tips.clone();
        drop(tips);

        let mut scans = Vec::new();
        for (caller, grant) in auth.learning_sources() {
            let scope = digest(grant)?;
            let mut checked = false;
            for cohort in &grant.cohorts {
                let query = cohort.into();
                let Some(source) = engine.learning_source(caller, grant, &query) else {
                    continue;
                };
                let Some(&tip) = observed.get(&source.dev_id) else {
                    continue;
                };
                let cursor = cursors
                    .entry(hex::encode(Sha256::digest(source.kitchen_id.as_bytes())))
                    .or_default();
                // Remember a gap even if no replica survived validation.
                if tip > cursor.tip {
                    cursor.tip = tip;
                    cursor.chain = None;
                }
                let Some(state) = replicas
                    .get(&source.dev_id)
                    .filter(|s| engine.learning_healthy(s))
                else {
                    continue;
                };
                if !checked && !cursor.accepts(state)? {
                    break;
                }
                checked = true;
                let key = (scope, cohort.clone());
                if let Some(c) = self
                    .contributions
                    .get(&key)
                    .filter(|c| c.current(state, engine.now().unix_timestamp()))
                {
                    next.insert(key, c.clone());
                    continue;
                }
                scans.push((key, (caller, grant, state, query)));
            }
        }
        let budget = engine.config.poll_interval.min(Duration::from_secs(2));
        let completed = scan_batch(
            scans,
            &mut self.deferred,
            budget,
            |(caller, grant, state, query), deadline| async move {
                let window = engine
                    .verification_window(caller, grant, &query, Some(deadline.into_std()))
                    .await
                    .ok()??;
                let live = engine.replicas_snapshot();
                let current = live.get(&grant.developer)?;
                if !Arc::ptr_eq(&current.live, &state.live)
                    || !Arc::ptr_eq(&current.chain, &state.chain)
                {
                    return None;
                }
                Some(Contribution {
                    chain: state.chain.fingerprint().ok()?,
                    live: Arc::downgrade(&state.live),
                    window,
                })
            },
        )
        .await;
        next.extend(completed);
        publication::prepare(engine, auth, &next, &mut cursors)?;
        Ok((cursors, next))
    }

    pub(crate) fn organization_counts(
        &self,
        engine: &FleetEngine,
        auth: &FleetAuthenticator,
        caller: &CallerIdentity,
        recipient: &str,
        repository: &str,
        cohort: &LearningCohort,
    ) -> Option<VerificationCounts> {
        let replicas = engine.replicas_snapshot();
        let now = engine.now().unix_timestamp();
        let mut enrolled = false;
        let mut total = None;
        for (operator, grant) in auth.learning_sources() {
            if caller != operator
                || !grant.repository.eq_ignore_ascii_case(repository)
                || !grant.cohorts.contains(cohort)
            {
                continue;
            }
            let Some(source) = engine.learning_source(caller, grant, &cohort.into()) else {
                continue;
            };
            let Some(state) = replicas
                .get(&source.dev_id)
                .filter(|s| engine.learning_healthy(s))
            else {
                continue;
            };
            if source.kitchen_id == recipient {
                enrolled = true;
                continue;
            }
            let key = (digest(grant).ok()?, cohort.clone());
            let Some(c) = self
                .contributions
                .get(&key)
                .filter(|c| c.current(state, now))
            else {
                continue;
            };
            let counts = total.get_or_insert_with(VerificationCounts::default);
            counts.observations = counts
                .observations
                .checked_add(c.window.counts.observations)?;
            counts.failures = counts.failures.checked_add(c.window.counts.failures)?;
        }
        total.filter(|_| enrolled)
    }
}

#[cfg(test)]
mod tests {
    use super::{
        load, save_cursors, scan_batch, Arc, Cursor, CursorStore, Cursors, Duration, FleetEngine,
        Learning, LOCK,
    };
    use tokio::sync::{oneshot, Mutex};

    fn positions(tip: u64) -> Cursors {
        Cursors::from([(
            "kitchen".into(),
            Cursor {
                tip,
                ..Default::default()
            },
        )])
    }

    async fn cancel_waiter_during_write(
        learning: &Arc<Mutex<Learning>>,
        dir: &std::path::Path,
    ) -> oneshot::Sender<()> {
        let (started, writing) = oneshot::channel();
        let (resume, paused) = oneshot::channel();
        learning.lock().await.open_store(dir).await.unwrap();
        let waiter = tokio::spawn(save_cursors(
            learning.clone().lock_owned().await,
            positions(2),
            move |store, values| {
                started.send(()).unwrap();
                paused.blocking_recv().unwrap();
                store.persist(values)
            },
        ));
        writing.await.unwrap();
        waiter.abort();
        assert!(matches!(waiter.await, Err(err) if err.is_cancelled()));
        resume
    }

    #[tokio::test]
    async fn cancelling_waiter_cannot_let_a_newer_save_overtake_the_writer() {
        let dir = tempfile::tempdir().unwrap();
        let learning = Arc::new(Mutex::new(Learning::default()));
        let resume = cancel_waiter_during_write(&learning, dir.path()).await;

        // Queue the next refresh while the first write is still paused.
        let mut waiting = Box::pin(learning.clone().lock_owned());
        tokio::select! {
            biased;
            _ = &mut waiting => panic!("cancelled waiter released a live writer's lock"),
            _ = std::future::ready(()) => {}
        }
        resume.send(()).unwrap();
        let guard = waiting.await;
        assert!(guard.store.as_ref().unwrap().cursors == positions(2));
        assert!(load(dir.path()).unwrap() == positions(2));

        let guard = save_cursors(guard, positions(3), CursorStore::persist)
            .await
            .unwrap();
        assert!(guard.store.as_ref().unwrap().cursors == positions(3));
        drop(guard);
        assert!(load(dir.path()).unwrap() == positions(3));
    }

    #[tokio::test]
    async fn cancelled_writer_keeps_directory_locked_across_engine_replacement() {
        let dir = tempfile::tempdir().unwrap();
        let make_engine = || {
            FleetEngine::new(
                Arc::new(crate::storage::LocalLtxStore::new(
                    dir.path().join("objects"),
                )),
                crate::config::EngineConfig::new(dir.path().to_owned()),
            )
        };
        let old = make_engine();
        let resume = cancel_waiter_during_write(&old.learning, dir.path()).await;
        drop(old);

        let replacement = make_engine();
        let mut guard = replacement.learning.clone().lock_owned().await;
        let Err(error) = guard.open_store(dir.path()).await else {
            panic!("replacement opened the cursor store while a write was pending");
        };
        assert_eq!(
            error.downcast_ref::<std::io::Error>().unwrap().kind(),
            std::io::ErrorKind::WouldBlock
        );
        assert!(guard.store.is_none());

        // Synchronize with the detached writer dropping its last handle.
        resume.send(()).unwrap();
        let lock = dir.path().join(LOCK);
        tokio::task::spawn_blocking(move || {
            let barrier = std::fs::File::options()
                .read(true)
                .write(true)
                .open(lock)
                .unwrap();
            barrier.lock().unwrap();
            barrier.unlock().unwrap();
        })
        .await
        .unwrap();

        assert!(guard.open_store(dir.path()).await.unwrap().cursors == positions(2));
        let guard = save_cursors(guard, positions(3), CursorStore::persist)
            .await
            .unwrap();
        drop(guard);
        drop(replacement);
        assert!(CursorStore::open(dir.path().to_owned()).unwrap().cursors == positions(3));
    }

    #[tokio::test]
    async fn ambiguous_save_invalidates_the_in_memory_cursor() {
        let dir = tempfile::tempdir().unwrap();
        let learning = Arc::new(Mutex::new(Learning::default()));
        learning.lock().await.open_store(dir.path()).await.unwrap();
        let result = save_cursors(
            learning.clone().lock_owned().await,
            positions(2),
            move |store, values| {
                store.persist(values)?;
                anyhow::bail!("simulated error after rename")
            },
        )
        .await;
        assert!(result.is_err());
        let mut guard = learning.lock().await;
        assert!(guard.store.is_none());
        assert!(guard.open_store(dir.path()).await.unwrap().cursors == positions(2));
    }

    #[tokio::test(start_paused = true)]
    async fn partial_timeout_gets_a_full_turn_even_when_last() {
        let mut deferred = None;
        for expected in ["alice", "bob", "alice", "bob"] {
            let done = scan_batch(
                vec![("alice", ()), ("bob", ())],
                &mut deferred,
                Duration::from_secs(10),
                |_, _| async {
                    tokio::time::sleep(Duration::from_secs(6)).await;
                    Some(())
                },
            )
            .await;
            assert_eq!(done, vec![(expected, ())]);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn full_timeout_rotates_past_a_stalled_source() {
        let mut deferred = None;
        for expected in ["second", "third", "slow"] {
            let done = scan_batch(
                vec![("slow", ()), ("second", ()), ("third", ())],
                &mut deferred,
                Duration::from_secs(10),
                |_, _| std::future::pending::<Option<()>>(),
            )
            .await;
            assert!(done.is_empty());
            assert_eq!(deferred, Some(expected));
        }
        // The deferred scope was revoked before the next poll.
        let done = scan_batch(
            vec![("second", ())],
            &mut deferred,
            Duration::from_secs(10),
            |_, _| async { Some(()) },
        )
        .await;
        assert_eq!(done, vec![("second", ())]);
        assert!(deferred.is_none());
    }
}
