//! Release only whole supported kitchen-days. Never publish two different
//! aggregates for one cell, even across restarts or credential changes.
use super::{digest, Contributions, Cursors, FleetEngine, Learning};
use crate::auth::FleetAuthenticator;
use crate::config::{LearningCohort, LearningGrant};
use crate::engine::verification::Day;
use anyhow::Result;
use order_up_core::fleet_learning::{Estimate, Sample, Snapshot, Support, DAY, PERIOD, WINDOW};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

type Hash = [u8; 32];

#[derive(Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Ledger {
    through: i64,
    // Do not prune with the daily seals. A later correction can move an
    // observation back into the window long after the original day expired.
    #[serde(
        serialize_with = "BTreeSet::serialize",
        deserialize_with = "read_claims"
    )]
    claimed: Arc<BTreeSet<String>>,
    days: BTreeMap<i64, BTreeMap<String, Hash>>,
    versions: BTreeMap<String, (u64, i64, Hash)>,
}

// Refresh clones the cursors on every poll. Copy the potentially long
// claim history only when the next batch contains new observations.
fn read_claims<'de, D: serde::Deserializer<'de>>(
    reader: D,
) -> Result<Arc<BTreeSet<String>>, D::Error> {
    BTreeSet::deserialize(reader).map(Arc::new)
}

impl Ledger {
    pub(super) fn empty(&self) -> bool {
        *self == Self::default()
    }

    fn seal(&mut self, today: i64, key: &str, day: i64, fingerprint: Hash) {
        if today < self.through || !(today - WINDOW..today).contains(&day) {
            return;
        }
        self.through = today;
        self.days.retain(|d, _| *d >= today - WINDOW);
        self.days
            .entry(day)
            .or_default()
            .entry(key.to_owned())
            .or_insert(fingerprint);
    }
}

fn source_key(g: &LearningGrant) -> String {
    hex::encode(Sha256::digest(g.kitchen_id.as_bytes()))
}

fn cell(c: &LearningCohort) -> Result<String> {
    Ok(hex::encode(digest(c)?))
}

fn channel(g: &LearningGrant) -> Option<String> {
    Some(hex::encode(digest(&g.delivery.as_ref()?.channel).ok()?))
}

type GroupKey = (String, String, LearningCohort);

fn group_key(grant: &LearningGrant, cohort: &LearningCohort) -> GroupKey {
    (
        grant.subject.clone(),
        grant.repository.to_ascii_lowercase(),
        cohort.clone(),
    )
}

#[derive(Default)]
struct Group {
    // None marks a currently unavailable source. It cannot contribute to
    // another kitchen, but it can still receive a complete estimate.
    members: BTreeMap<String, Option<Sample>>,
    expires: Option<i64>,
    observations: u64,
    failures: u64,
    missing: usize,
}

impl Group {
    fn add(&mut self, grant: &LearningGrant, sample: Option<Sample>) -> Result<()> {
        if let Some(s) = &sample {
            self.observations = self
                .observations
                .checked_add(s.observations)
                .ok_or_else(|| anyhow::anyhow!("observation count overflow"))?;
            self.failures = self
                .failures
                .checked_add(s.failures)
                .ok_or_else(|| anyhow::anyhow!("failure count overflow"))?;
        } else {
            self.missing += 1;
        }
        self.expires = Some(grant.expires_at_unix.min(self.expires.unwrap_or(i64::MAX)));
        anyhow::ensure!(
            self.members
                .insert(grant.kitchen_id.clone(), sample)
                .is_none(),
            "duplicate learning source"
        );
        Ok(())
    }

    fn excluding(&self, kitchen: &str) -> Option<Support> {
        let own = self.members.get(kitchen)?;
        if self.missing > usize::from(own.is_none()) {
            return None;
        }
        let sample = Sample {
            observations: self
                .observations
                .checked_sub(own.as_ref().map_or(0, |s| s.observations))?,
            failures: self
                .failures
                .checked_sub(own.as_ref().map_or(0, |s| s.failures))?,
        };
        Some(if sample.supported() {
            Support::Available(sample)
        } else {
            Support::Suppressed
        })
    }
}

// Fold each source once. The watcher records new seals, while an HTTP read
// can only consult the durable ones. Never mutate a ledger from a request.
fn groups(
    engine: &FleetEngine,
    auth: &FleetAuthenticator,
    counts: &Contributions,
    cursors: &Cursors,
    now: i64,
    recipient: Option<&LearningGrant>,
    mut seal: impl FnMut(&str, &str, &Day) -> bool,
) -> Result<BTreeMap<GroupKey, Group>> {
    let today = now.div_euclid(DAY) * DAY;
    let replicas = engine.replicas_snapshot();
    let mut groups = BTreeMap::new();
    for (operator, grant) in auth
        .learning_sources()
        .filter(|(_, g)| g.delivery.is_some())
    {
        if recipient.is_some_and(|r| {
            r.subject != grant.subject || !r.repository.eq_ignore_ascii_case(&grant.repository)
        }) || auth.recipient(grant).is_none()
            || grant.expires_at_unix <= now
        {
            continue;
        }
        let source_id = source_key(grant);
        let scope = digest(grant)?;
        for cohort in &grant.cohorts {
            if recipient.is_some_and(|r| !r.cohorts.contains(cohort)) {
                continue;
            }
            let Some(source) = engine.learning_source(operator, grant, &cohort.into()) else {
                continue;
            };
            let group: &mut Group = groups.entry(group_key(grant, cohort)).or_default();
            let Some(cursor) = cursors.get(&source_id) else {
                continue;
            };
            let Some(state) = replicas.get(&source.dev_id) else {
                continue;
            };
            let ledger = &cursor.releases;
            if today < ledger.through
                || !engine.learning_healthy(state)
                || state.applied_txid != cursor.tip
                || cursor.chain != Some(state.chain.fingerprint()?)
            {
                continue;
            }
            let Some(c) = counts
                .get(&(scope, cohort.clone()))
                .filter(|c| c.current(state, now))
            else {
                group.add(grant, None)?;
                continue;
            };
            let key = cell(cohort)?;
            let mut sum = Sample {
                observations: 0,
                failures: 0,
            };
            for day in &c.window.days {
                let sample = Sample {
                    observations: day.counts.observations,
                    failures: day.counts.failures,
                };
                if !(today - WINDOW..today).contains(&day.start) || !sample.supported() {
                    continue;
                }
                match ledger.days.get(&day.start).and_then(|map| map.get(&key)) {
                    Some(previous) if previous != &day.fingerprint => continue,
                    Some(_) => {}
                    None => {
                        // Suppress the entire candidate, never subtract a moved
                        // observation and release the remainder.
                        if day.members.iter().any(|id| ledger.claimed.contains(id))
                            || !seal(&source_id, &key, day)
                        {
                            continue;
                        }
                    }
                }
                // Days partition a single SQLite count, bounded by i64::MAX.
                sum.observations += sample.observations;
                sum.failures += sample.failures;
            }
            group.add(grant, Some(sum))?;
        }
    }
    Ok(groups)
}

// Only the replica watcher can advance a version. Seal before issuing any
// snapshot, in the same atomic commit as the anti-rollback cursors.
pub(super) fn prepare(
    engine: &FleetEngine,
    auth: &FleetAuthenticator,
    counts: &Contributions,
    cursors: &mut Cursors,
) -> Result<()> {
    if !auth.learning_sources().any(|(_, g)| g.delivery.is_some()) {
        return Ok(());
    }
    let now = engine.now().unix_timestamp();
    let today = now.div_euclid(DAY) * DAY;
    let mut pending = Vec::new();
    let mut claims = BTreeMap::<String, BTreeSet<String>>::new();
    let groups = groups(
        engine,
        auth,
        counts,
        cursors,
        now,
        None,
        |source, key, day| {
            let claimed = claims.entry(source.to_owned()).or_default();
            if day.members.iter().any(|id| claimed.contains(id)) {
                return false;
            }
            claimed.extend(day.members.iter().cloned());
            pending.push((
                source.to_owned(),
                key.to_owned(),
                day.start,
                day.fingerprint,
            ));
            true
        },
    )?;
    for (source, claimed) in claims {
        let ledger = &mut cursors.get_mut(&source).expect("validated source").releases;
        Arc::make_mut(&mut ledger.claimed).extend(claimed);
    }
    for (source, key, day, hash) in pending {
        cursors
            .get_mut(&source)
            .expect("validated source")
            .releases
            .seal(today, &key, day, hash);
    }
    for (_, grant) in auth
        .learning_sources()
        .filter(|(_, g)| g.delivery.is_some())
    {
        let Some(key) = channel(grant) else { continue };
        let Some(snapshot) = build(&groups, grant, now, now.div_euclid(PERIOD) * PERIOD) else {
            continue;
        };
        let fingerprint = digest(&snapshot)?;
        let ledger = &mut cursors
            .get_mut(&source_key(grant))
            .expect("validated recipient")
            .releases;
        let (version, issued, last) = ledger.versions.entry(key).or_default();
        if *issued > snapshot.valid_from {
            continue;
        }
        if *version == 0 || *last != fingerprint {
            *version = version
                .checked_add(1)
                .ok_or_else(|| anyhow::anyhow!("version exhausted"))?;
            *issued = snapshot.valid_from;
            *last = fingerprint;
        }
    }
    Ok(())
}

fn build(
    groups: &BTreeMap<GroupKey, Group>,
    recipient: &LearningGrant,
    now: i64,
    valid_from: i64,
) -> Option<Snapshot> {
    let today = now.div_euclid(DAY) * DAY;
    if valid_from > now || valid_from < today || now - valid_from >= 2 * PERIOD {
        return None;
    }
    let mut expires = (valid_from + 2 * PERIOD).min(today + DAY);
    let mut estimates = Vec::new();
    for cohort in &recipient.cohorts {
        let group = groups.get(&group_key(recipient, cohort))?;
        expires = expires.min(group.expires?);
        estimates.push(Estimate {
            cohort: cohort.clone(),
            sample: group.excluding(&recipient.kitchen_id)?,
        });
    }
    Some(Snapshot {
        schema: 1,
        channel: recipient.delivery.as_ref()?.channel,
        version: 0,
        valid_from,
        expires,
        window_start: today - WINDOW,
        window_end: today,
        estimator: "first_full_failure_beta_v1".into(),
        calibration: "unvalidated".into(),
        estimates,
    })
}

impl Learning {
    pub(crate) fn snapshot(
        &self,
        engine: &FleetEngine,
        auth: &FleetAuthenticator,
        token: &str,
    ) -> Option<Snapshot> {
        let caller = auth.delivery_caller(token)?;
        let (_, grant) = auth
            .learning_sources()
            .find(|(_, g)| auth.recipient(g) == Some(caller))?;
        let cursors = &self.store.as_ref()?.cursors;
        let (version, issued, fingerprint) = cursors
            .get(&source_key(grant))?
            .releases
            .versions
            .get(&channel(grant)?)?;
        let now = engine.now().unix_timestamp();
        let groups = groups(
            engine,
            auth,
            &self.contributions,
            cursors,
            now,
            Some(grant),
            |_, _, _| false,
        )
        .ok()?;
        let mut snapshot = build(&groups, grant, now, *issued)?;
        if *version == 0
            || *fingerprint != digest(&snapshot).ok()?
            || engine.now().unix_timestamp() >= snapshot.expires
        {
            return None;
        }
        snapshot.version = *version;
        Some(snapshot)
    }
}
