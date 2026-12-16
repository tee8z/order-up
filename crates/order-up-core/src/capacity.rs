//! Shared runtime capacity vocabulary consumed by both the scheduler (controller
//! admission) and the Builder board (`LAB-219`).
//!
//! Everything here is pure: no I/O, no host probing, and no clock reads. Callers
//! pass the observation time and the current time explicitly, so one effective
//! [`CapacityView`] drives admission and display identically, and a missing or
//! old observation fails closed instead of silently admitting work.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

/// Which system measured a [`CapacityView`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CapacityBackend {
    /// The single-machine `lab-gate` admission pool.
    LocalGate,
    /// Kubernetes ResourceQuotas, Sandboxes and SandboxClaims.
    KubernetesClaims,
    /// A fixed, configured shape with no live observation.
    Fixed,
}

/// Which kind of work a [`CapacityView`] admits.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CapacityScope {
    Coding,
    Verification,
    Provider,
    Landing,
}

impl CapacityScope {
    pub const fn label(self) -> &'static str {
        match self {
            Self::Coding => "coding",
            Self::Verification => "verification",
            Self::Provider => "provider",
            Self::Landing => "landing",
        }
    }
}

/// Resources one unit of work asks for.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CapacityShape {
    pub cpu_millis: u64,
    pub mem_mib: u64,
    pub pods: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ephemeral_mib: Option<u32>,
}

/// Effective limits; `None` means the dimension is not bounded by this backend.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CapacityLimits {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub concurrent: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cpu_millis: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mem_mib: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pods: Option<u32>,
}

/// Observed consumption against [`CapacityLimits`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CapacityUsage {
    pub running: u32,
    pub pending: u32,
    /// Units admitted by the scheduler but not yet visible to the backend.
    pub reserved: u32,
    pub cpu_millis: u64,
    pub mem_mib: u64,
    pub pods: u32,
}

/// Structured admission decision with the reason a unit cannot start.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum CapacityVerdict {
    Available,
    Saturated {
        dim: String,
    },
    QuotaExhausted {
        quota: String,
        dim: String,
    },
    Provisioning {
        oldest_age_secs: u64,
    },
    ProviderLimited {
        provider: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        until: Option<i64>,
    },
    LockHeld {
        key: String,
    },
    DependencyBlocked {
        what: String,
    },
    /// The backend is configured with no capacity at all.
    Zero,
    /// The backend could not be observed.
    Unknown {
        reason: String,
    },
    /// The last observation is too old to trust.
    Stale {
        age_secs: u64,
    },
}

impl CapacityVerdict {
    /// One-line operator diagnostic for waiting summaries and the board.
    pub fn describe(&self) -> String {
        match self {
            Self::Available => "capacity available".to_owned(),
            Self::Saturated { dim } => format!("saturated on {dim}"),
            Self::QuotaExhausted { quota, dim } => {
                format!("quota `{quota}` exhausted on {dim}")
            }
            Self::Provisioning { oldest_age_secs } => {
                format!("waiting on provisioning (oldest pending {oldest_age_secs}s)")
            }
            Self::ProviderLimited { provider, until } => match until {
                Some(until) => format!("provider {provider} limited until {until}"),
                None => format!("provider {provider} limited"),
            },
            Self::LockHeld { key } => format!("lock {key} held"),
            Self::DependencyBlocked { what } => format!("blocked on {what}"),
            Self::Zero => "capacity configured to zero".to_owned(),
            Self::Unknown { reason } => format!("capacity unknown ({reason})"),
            Self::Stale { age_secs } => format!("capacity observation stale ({age_secs}s old)"),
        }
    }
}

/// One effective, timestamped capacity observation for a scope.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CapacityView {
    pub backend: CapacityBackend,
    /// Where it was observed (namespace, host, or endpoint name).
    pub source: String,
    pub scope: CapacityScope,
    /// Unix seconds of the underlying observation.
    pub observed_at: i64,
    pub limits: CapacityLimits,
    pub usage: CapacityUsage,
    pub verdict: CapacityVerdict,
    /// The observation stops being trustworthy this many seconds after `observed_at`.
    pub fresh_after_secs: u64,
}

impl CapacityView {
    /// A fail-closed view for a backend that could not be observed.
    pub fn unknown(
        backend: CapacityBackend,
        source: impl Into<String>,
        scope: CapacityScope,
        now: i64,
        reason: impl Into<String>,
    ) -> Self {
        Self {
            backend,
            source: source.into(),
            scope,
            observed_at: now,
            limits: CapacityLimits::default(),
            usage: CapacityUsage::default(),
            verdict: CapacityVerdict::Unknown {
                reason: reason.into(),
            },
            fresh_after_secs: 0,
        }
    }

    /// The verdict as of `now`: an old (or future-dated) observation is `Stale`.
    pub fn effective_verdict(&self, now: i64) -> CapacityVerdict {
        if matches!(
            self.verdict,
            CapacityVerdict::Unknown { .. } | CapacityVerdict::Zero
        ) {
            return self.verdict.clone();
        }
        let window = i64::try_from(self.fresh_after_secs).unwrap_or(i64::MAX);
        let age = now.saturating_sub(self.observed_at);
        if age > window {
            return CapacityVerdict::Stale {
                age_secs: age.unsigned_abs(),
            };
        }
        if age < -window {
            return CapacityVerdict::Unknown {
                reason: format!("observation is {}s in the future", age.unsigned_abs()),
            };
        }
        self.verdict.clone()
    }

    /// Only a fresh `Available` observation admits work. `Zero`, `Unknown`, and
    /// `Stale` all fail closed.
    pub fn is_admissible(&self, now: i64) -> bool {
        self.effective_verdict(now) == CapacityVerdict::Available
    }
}

/// Ask the [`ReservationLedger`] to hold one unit of capacity.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReserveRequest {
    /// Retrying the same key never holds a second unit.
    pub idem_key: String,
    pub scope: CapacityScope,
    pub shape: CapacityShape,
    pub now: i64,
    /// The reservation lapses after this long unless confirmed first.
    pub ttl_secs: u64,
}

/// A unit held by the scheduler before the backend reports it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Reservation {
    pub idem_key: String,
    pub scope: CapacityScope,
    pub shape: CapacityShape,
    pub reserved_at: i64,
    pub expires_at: i64,
}

/// Result of [`ReservationLedger::reserve`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReserveOutcome {
    Reserved(Reservation),
    /// The idempotency key already holds a live reservation.
    AlreadyHeld(Reservation),
    Denied(CapacityVerdict),
}

impl ReserveOutcome {
    pub fn is_admitted(&self) -> bool {
        matches!(self, Self::Reserved(_) | Self::AlreadyHeld(_))
    }
}

/// A unit the backend now reports, keyed like the reservation that asked for it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ObservedClaim {
    pub idem_key: String,
    pub scope: CapacityScope,
}

/// What [`ReservationLedger::reconcile`] changed.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReconcileReport {
    /// Reservations now visible in the backend's own usage (released to avoid double counting).
    pub confirmed: Vec<String>,
    /// Reservations that lapsed without being observed.
    pub expired: Vec<String>,
    /// Observed claims with no reservation (e.g. admitted before a restart); already in usage.
    pub untracked: usize,
}

/// Pure in-memory reservation ledger: every operation is atomic under `&mut self`,
/// so the caller's lock is the only synchronization needed.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReservationLedger {
    held: BTreeMap<String, Reservation>,
}

#[derive(Debug, Clone, Copy, Default)]
struct Held {
    count: u32,
    cpu_millis: u64,
    mem_mib: u64,
    pods: u32,
}

impl ReservationLedger {
    fn live(&self, scope: CapacityScope, now: i64) -> impl Iterator<Item = &Reservation> {
        self.held
            .values()
            .filter(move |r| r.scope == scope && r.expires_at > now)
    }

    fn held(&self, scope: CapacityScope, now: i64) -> Held {
        self.live(scope, now).fold(Held::default(), |acc, r| Held {
            count: acc.count.saturating_add(1),
            cpu_millis: acc.cpu_millis.saturating_add(r.shape.cpu_millis),
            mem_mib: acc.mem_mib.saturating_add(r.shape.mem_mib),
            pods: acc.pods.saturating_add(r.shape.pods),
        })
    }

    /// Pending demand on namespace-wide resources, excluding expired reservations.
    pub fn reserved_usage(&self, scope: CapacityScope, now: i64) -> CapacityUsage {
        let held = self.held(scope, now);
        CapacityUsage {
            reserved: held.count,
            cpu_millis: held.cpu_millis,
            mem_mib: held.mem_mib,
            pods: held.pods,
            ..Default::default()
        }
    }

    /// Number of live reservations in `scope`.
    pub fn reserved_count(&self, scope: CapacityScope, now: i64) -> u32 {
        self.live(scope, now).count() as u32
    }

    /// Hold one unit if the fresh `view` plus every live reservation still fits its
    /// limits. `view.usage.reserved` is ignored; this ledger is the source of truth.
    pub fn reserve(&mut self, view: &CapacityView, req: ReserveRequest) -> ReserveOutcome {
        if let Some(existing) = self.held.get(&req.idem_key) {
            if existing.expires_at > req.now {
                return ReserveOutcome::AlreadyHeld(existing.clone());
            }
        }
        if view.scope != req.scope {
            return ReserveOutcome::Denied(CapacityVerdict::Unknown {
                reason: format!(
                    "{} view cannot admit {} work",
                    view.scope.label(),
                    req.scope.label()
                ),
            });
        }
        let verdict = view.effective_verdict(req.now);
        if verdict != CapacityVerdict::Available {
            return ReserveOutcome::Denied(verdict);
        }
        let held = self.held(req.scope, req.now);
        let usage = view.usage;
        let limits = view.limits;
        let fits_u32 = |used: u32, held: u32, want: u32, limit: Option<u32>| {
            limit.is_none_or(|limit| {
                u64::from(used) + u64::from(held) + u64::from(want) <= u64::from(limit)
            })
        };
        let fits_u64 = |used: u64, held: u64, want: u64, limit: Option<u64>| {
            limit.is_none_or(|limit| {
                u128::from(used) + u128::from(held) + u128::from(want) <= u128::from(limit)
            })
        };
        let active = usage.running.saturating_add(usage.pending);
        let denied =
            |dim: &str| ReserveOutcome::Denied(CapacityVerdict::Saturated { dim: dim.into() });
        if !fits_u32(active, held.count, 1, limits.concurrent) {
            return denied("concurrent");
        }
        if !fits_u64(
            usage.cpu_millis,
            held.cpu_millis,
            req.shape.cpu_millis,
            limits.cpu_millis,
        ) {
            return denied("cpu");
        }
        if !fits_u64(
            usage.mem_mib,
            held.mem_mib,
            req.shape.mem_mib,
            limits.mem_mib,
        ) {
            return denied("memory");
        }
        if !fits_u32(usage.pods, held.pods, req.shape.pods, limits.pods) {
            return denied("pods");
        }
        let reservation = Reservation {
            idem_key: req.idem_key.clone(),
            scope: req.scope,
            shape: req.shape,
            reserved_at: req.now,
            expires_at: req
                .now
                .saturating_add(i64::try_from(req.ttl_secs).unwrap_or(i64::MAX)),
        };
        self.held.insert(req.idem_key, reservation.clone());
        ReserveOutcome::Reserved(reservation)
    }

    /// Give a unit back. Releasing an unknown or already released key is a no-op.
    pub fn release(&mut self, idem_key: &str) -> Option<Reservation> {
        self.held.remove(idem_key)
    }

    /// Drop reservations the backend now reports (they are in its usage) and those
    /// that lapsed. After a restart the ledger is empty and every observed claim is
    /// simply counted as untracked usage.
    pub fn reconcile(&mut self, observed: &[ObservedClaim], now: i64) -> ReconcileReport {
        let mut report = ReconcileReport::default();
        for claim in observed {
            match self.held.get(&claim.idem_key) {
                Some(r) if r.scope == claim.scope => {
                    if let Some(r) = self.release(&claim.idem_key) {
                        report.confirmed.push(r.idem_key);
                    }
                }
                _ => report.untracked += 1,
            }
        }
        let lapsed: Vec<String> = self
            .held
            .values()
            .filter(|r| r.expires_at <= now)
            .map(|r| r.idem_key.clone())
            .collect();
        for key in lapsed {
            self.held.remove(&key);
            report.expired.push(key);
        }
        report
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    const NOW: i64 = 1_800_000_000;

    fn view(limits: CapacityLimits, usage: CapacityUsage) -> CapacityView {
        CapacityView {
            backend: CapacityBackend::KubernetesClaims,
            source: "ns".into(),
            scope: CapacityScope::Coding,
            observed_at: NOW,
            limits,
            usage,
            verdict: CapacityVerdict::Available,
            fresh_after_secs: 60,
        }
    }

    fn req(key: &str, now: i64) -> ReserveRequest {
        ReserveRequest {
            idem_key: key.into(),
            scope: CapacityScope::Coding,
            shape: CapacityShape {
                cpu_millis: 500,
                mem_mib: 1024,
                pods: 1,
                ephemeral_mib: None,
            },
            now,
            ttl_secs: 120,
        }
    }

    fn concurrent(n: u32) -> CapacityLimits {
        CapacityLimits {
            concurrent: Some(n),
            ..Default::default()
        }
    }

    #[test]
    fn only_one_contender_wins_the_last_unit() {
        let v = view(
            concurrent(3),
            CapacityUsage {
                running: 2,
                ..Default::default()
            },
        );
        let mut ledger = ReservationLedger::default();
        assert!(ledger.reserve(&v, req("a", NOW)).is_admitted());
        assert_eq!(
            ledger.reserve(&v, req("b", NOW)),
            ReserveOutcome::Denied(CapacityVerdict::Saturated {
                dim: "concurrent".into()
            })
        );
        assert_eq!(ledger.reserved_count(CapacityScope::Coding, NOW), 1);
    }

    #[test]
    fn retries_are_idempotent_and_double_release_is_a_noop() {
        let v = view(concurrent(1), CapacityUsage::default());
        let mut ledger = ReservationLedger::default();
        let first = ledger.reserve(&v, req("a", NOW));
        assert!(matches!(first, ReserveOutcome::Reserved(_)));
        assert!(matches!(
            ledger.reserve(&v, req("a", NOW + 1)),
            ReserveOutcome::AlreadyHeld(_)
        ));
        assert_eq!(ledger.reserved_count(CapacityScope::Coding, NOW), 1);
        assert!(ledger.release("a").is_some());
        assert!(ledger.release("a").is_none());
        assert!(ledger.reserve(&v, req("b", NOW)).is_admitted());
    }

    #[test]
    fn cpu_memory_and_pod_limits_each_bound_reservations() {
        for (limits, dim) in [
            (
                CapacityLimits {
                    cpu_millis: Some(700),
                    ..Default::default()
                },
                "cpu",
            ),
            (
                CapacityLimits {
                    mem_mib: Some(1500),
                    ..Default::default()
                },
                "memory",
            ),
            (
                CapacityLimits {
                    pods: Some(1),
                    ..Default::default()
                },
                "pods",
            ),
        ] {
            let mut ledger = ReservationLedger::default();
            let v = view(limits, CapacityUsage::default());
            assert!(ledger.reserve(&v, req("a", NOW)).is_admitted(), "{dim}");
            assert_eq!(
                ledger.reserve(&v, req("b", NOW)),
                ReserveOutcome::Denied(CapacityVerdict::Saturated { dim: dim.into() })
            );
        }
    }

    #[test]
    fn restart_mid_reservation_reconciles_without_double_counting() {
        let v = view(concurrent(2), CapacityUsage::default());
        let mut ledger = ReservationLedger::default();
        assert!(ledger.reserve(&v, req("run-1", NOW)).is_admitted());
        // The claim appears in the backend: the reservation is confirmed and released.
        let observed = [ObservedClaim {
            idem_key: "run-1".into(),
            scope: CapacityScope::Coding,
        }];
        let report = ledger.reconcile(&observed, NOW + 5);
        assert_eq!(report.confirmed, vec!["run-1".to_owned()]);
        assert_eq!(ledger.reserved_count(CapacityScope::Coding, NOW + 5), 0);

        // A restarted controller has an empty ledger; the claim is counted once, as usage.
        let mut restarted = ReservationLedger::default();
        let report = restarted.reconcile(&observed, NOW + 5);
        assert_eq!(report.untracked, 1);
        let after = view(
            concurrent(2),
            CapacityUsage {
                running: 1,
                ..Default::default()
            },
        );
        assert!(restarted
            .reserve(&after, req("run-2", NOW + 5))
            .is_admitted());
        assert!(!restarted
            .reserve(&after, req("run-3", NOW + 5))
            .is_admitted());
    }

    #[test]
    fn unconfirmed_reservations_lapse() {
        let v = view(concurrent(1), CapacityUsage::default());
        let mut ledger = ReservationLedger::default();
        assert!(ledger.reserve(&v, req("a", NOW)).is_admitted());
        let report = ledger.reconcile(&[], NOW + 121);
        assert_eq!(report.expired, vec!["a".to_owned()]);
        let fresh = CapacityView {
            observed_at: NOW + 121,
            ..v
        };
        assert!(ledger.reserve(&fresh, req("b", NOW + 121)).is_admitted());
    }

    #[test]
    fn zero_unknown_and_stale_are_distinct_and_all_fail_closed() {
        let mut v = view(concurrent(0), CapacityUsage::default());
        v.verdict = CapacityVerdict::Zero;
        assert_eq!(v.effective_verdict(NOW + 999), CapacityVerdict::Zero);
        assert!(!v.is_admissible(NOW));

        let unknown = CapacityView::unknown(
            CapacityBackend::KubernetesClaims,
            "ns",
            CapacityScope::Coding,
            NOW,
            "connection refused",
        );
        assert!(matches!(
            unknown.effective_verdict(NOW),
            CapacityVerdict::Unknown { .. }
        ));
        assert!(!unknown.is_admissible(NOW));

        let fresh = view(CapacityLimits::default(), CapacityUsage::default());
        assert!(fresh.is_admissible(NOW + 60));
        assert_eq!(
            fresh.effective_verdict(NOW + 61),
            CapacityVerdict::Stale { age_secs: 61 }
        );
        assert!(!fresh.is_admissible(NOW + 61));
        assert!(!fresh.is_admissible(NOW - 61), "future-dated observation");

        let mut ledger = ReservationLedger::default();
        assert_eq!(
            ledger.reserve(&fresh, req("a", NOW + 61)),
            ReserveOutcome::Denied(CapacityVerdict::Stale { age_secs: 61 })
        );
        let mut wrong_scope = req("b", NOW);
        wrong_scope.scope = CapacityScope::Verification;
        assert!(!ledger.reserve(&fresh, wrong_scope).is_admitted());
        assert!(CapacityVerdict::Zero.describe().contains("zero"));
    }

    proptest! {
        #[test]
        fn reservations_never_exceed_limits(
            limit in 0u32..6,
            running in 0u32..4,
            ops in proptest::collection::vec((0u8..3, 0u8..8), 0..40),
        ) {
            let v = view(
                CapacityLimits { concurrent: Some(limit), pods: Some(limit), ..Default::default() },
                CapacityUsage { running, pods: running, ..Default::default() },
            );
            let mut ledger = ReservationLedger::default();
            for (op, key) in ops {
                let key = format!("k{key}");
                match op {
                    0 | 1 => { ledger.reserve(&v, req(&key, NOW)); }
                    _ => { ledger.release(&key); }
                }
                let held = ledger.reserved_count(CapacityScope::Coding, NOW);
                prop_assert!(held == 0 || running + held <= limit);
            }
        }
    }
}
