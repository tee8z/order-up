//! Private Fleet estimates. Only the controller's background task can publish
//! snapshots. Assignment reads once, after selection, without waiting for I/O.
mod subscriber;

use crate::config::{AgentActor, AgentPolicy};
use order_up_core::fleet_learning::{LearningCohort, Sample, Snapshot, Support, PERIOD};
use order_up_db::coder_history::CoderOutcomes;
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, RwLock, Weak};
use tokio::time::Instant;

#[derive(Clone, Default)]
pub(crate) struct Cache(Arc<RwLock<BTreeMap<String, Arc<Live>>>>);

struct Live {
    snapshot: Snapshot,
    // A wall clock adjustment must never extend a grant's remaining lifetime.
    deadline: Instant,
    // Shared by all readers of this version, never reset by a clock rollback.
    expired: AtomicBool,
}

impl Live {
    fn observe_expiry(&self, now: i64) {
        if now >= self.snapshot.expires || Instant::now() >= self.deadline {
            self.expired.store(true, Ordering::Release);
        }
    }
}

impl Cache {
    fn replace(
        &self,
        repository: &str,
        snapshot: &Snapshot,
        now: i64,
        received: Instant,
    ) -> Weak<Live> {
        let remaining = snapshot.expires.saturating_sub(now).clamp(0, 2 * PERIOD);
        let live = Arc::new(Live {
            snapshot: snapshot.clone(),
            expired: AtomicBool::new(false),
            deadline: received + std::time::Duration::from_secs(remaining as u64),
        });
        let published = Arc::downgrade(&live);
        if let Ok(mut cache) = self.0.write() {
            cache.insert(repository.to_owned(), live);
        }
        published
    }

    fn invalidate(&self, repository: &str) {
        if let Ok(mut cache) = self.0.write() {
            cache.remove(repository);
        }
    }

    fn current(&self, repository: &str, now: i64) -> Option<Arc<Live>> {
        let live = self.0.try_read().ok()?.get(repository)?.clone();
        live.observe_expiry(now);
        (now >= live.snapshot.valid_from && !live.expired.load(Ordering::Acquire)).then_some(live)
    }

    pub(crate) fn prepare(
        &self,
        scope: Scope<'_>,
        policy: &AgentPolicy,
        candidates: &[AgentActor],
        history: Option<&[CoderOutcomes]>,
    ) -> Option<Comparison> {
        let history = history?;
        if !self.0.try_read().ok()?.contains_key(scope.repository) {
            return None;
        }
        let inputs = candidates
            .iter()
            .map(|candidate| {
                let cohort = LearningCohort {
                    target: scope.target.to_owned(),
                    profile_hash: scope.profile_hash.to_owned(),
                    stage_hash: scope.stage_hash.to_owned(),
                    task_kind: scope.task_kind.to_owned(),
                    adapter: policy.adapter_name(&candidate.provider).to_owned(),
                    model: candidate.model.clone(),
                };
                let local = history
                    .iter()
                    .find(|r| r.provider == candidate.provider && r.model == candidate.model)
                    .map(|row| Sample {
                        observations: row.observations as u64,
                        failures: row.failures as u64,
                    });
                (cohort, local)
            })
            .collect();
        Some(Comparison {
            cache: self.clone(),
            repository: scope.repository.to_owned(),
            inputs,
        })
    }
}

pub(crate) struct Scope<'a> {
    pub repository: &'a str,
    pub target: &'a str,
    pub profile_hash: &'a str,
    pub stage_hash: &'a str,
    pub task_kind: &'a str,
}

pub(crate) struct Comparison {
    cache: Cache,
    repository: String,
    inputs: Vec<(LearningCohort, Option<Sample>)>,
}

impl Comparison {
    // Recheck after any wait for the assignment writer. No estimate is fed
    // back to the code that determines eligibility, order or the chosen coder.
    pub(crate) fn scores(self, now: i64) -> Option<Value> {
        let live = self.cache.current(&self.repository, now)?;
        let snapshot = &live.snapshot;
        let age = now - snapshot.valid_from;
        let scores: Vec<_> = self
            .inputs
            .iter()
            .map(|(key, local)| {
                let i = snapshot
                    .estimates
                    .binary_search_by(|e| e.cohort.cmp(key))
                    .ok()?;
                let Support::Available(peer) = &snapshot.estimates[i].sample else {
                    return None;
                };
                Some(blend(local.as_ref(), peer, age))
            })
            .collect();
        if scores.iter().all(Option::is_none) {
            return None;
        }
        Some(json!({
            "version": 1, "calibration": "unvalidated",
            "fleet_version": snapshot.version, "scored_at": now, "age_seconds": age,
            "window_end": snapshot.window_end, "scores": scores,
        }))
    }
}

// The local 30-day provider/model predictor and the narrower Fleet cohort
// have different populations. Blend probabilities, never pool raw counts.
// Cap peer influence at 20 equivalent observations, discount older updates
// and disagreements, and retain nonzero influence at any local sample size.
fn blend(local: Option<&Sample>, peer: &Sample, age: i64) -> Value {
    let fleet = peer.failure_probability();
    let n = local.map_or(0, |s| s.observations);
    let p = local.filter(|_| n > 0).map(Sample::failure_probability);
    let drift = (p.unwrap_or(fleet) - fleet).abs();
    let freshness = 1.0 / (1.0 + age as f64 / PERIOD as f64);
    let strength = peer.observations.min(20) as f64 * freshness / (1.0 + 4.0 * drift);
    let weight = strength / (strength + n as f64);
    let combined = p.map_or(fleet, |p| p + weight * (fleet - p));
    json!({
        "local_observations": n, "local_probability": p,
        "fleet_observations": peer.observations, "fleet_probability": fleet,
        "fleet_weight": weight, "combined_probability": combined,
    })
}

#[cfg(test)]
mod tests;
