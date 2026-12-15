//! Conservative empirical delivery forecaster matching `factory/delivery_forecasts.py`.
//!
//! Computes censored 50th (`typical`) and 80th (`upper`) remaining-duration
//! percentiles over historical peer cohorts without leaking future outcomes.

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

pub const MIN_FINISHES: usize = 10;
pub const PREDICTION_WINDOW_SECS: i64 = 1800;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ObservationPoint {
    pub endpoint: String,
    pub cohort: String,
    pub subject: String,
    pub start: f64,
    pub seen: f64,
    pub state: String,
    pub end: Option<f64>,
    pub revision: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DistributionResult {
    pub sample: usize,
    pub finishes: usize,
    pub other_ends: usize,
    pub unresolved: usize,
    pub typical: Option<f64>,
    pub upper: Option<f64>,
    pub cutoff: f64,
    pub age: f64,
    pub evidence: String,
}

/// Compute conservative empirical remaining-time percentiles for `(subject, start)` at `cutoff`.
///
/// Competing cancellations and unresolved peers occupy the upper tail of the sample,
/// matching `delivery_forecasts.py::distribution` verbatim.
pub fn compute_distribution(
    rows: &[ObservationPoint],
    subject: &str,
    start: f64,
    cutoff: f64,
) -> DistributionResult {
    let age = cutoff - start;
    let mut finished = Vec::new();
    let mut competing = 0usize;
    let mut open_count = 0usize;
    let mut peers: Vec<(String, f64, String, Option<f64>)> = Vec::new();

    for row in rows {
        if row.subject == subject || row.start >= cutoff {
            continue;
        }
        let ended = row.end.is_some_and(|e| e < cutoff);
        let until = if ended {
            row.end.unwrap_or(cutoff)
        } else {
            cutoff.min(row.seen)
        };
        if until - row.start < age {
            continue;
        }
        let peer_state = if ended {
            row.state.clone()
        } else {
            "open".to_owned()
        };
        let peer_end = if ended { row.end } else { None };
        peers.push((row.subject.clone(), row.start, peer_state, peer_end));

        if ended && row.state == "finished" {
            let rem = (row.end.unwrap_or(cutoff) - row.start - age).max(0.0);
            finished.push(rem);
        } else if ended {
            competing += 1;
        } else {
            open_count += 1;
        }
    }

    finished.sort_by(|a, b| a.total_cmp(b));
    peers.sort_by(|a, b| {
        a.0.cmp(&b.0)
            .then_with(|| a.1.total_cmp(&b.1))
            .then_with(|| a.2.cmp(&b.2))
    });

    let n = peers.len();
    let percentile = |q: f64| -> Option<f64> {
        if finished.len() < MIN_FINISHES || n == 0 {
            return None;
        }
        let idx = ((q * (n as f64)).ceil() as isize) - 1;
        if idx >= 0 && (idx as usize) < finished.len() {
            Some(finished[idx as usize])
        } else {
            None
        }
    };

    let evidence_json = serde_json::to_vec(&peers).unwrap_or_default();
    let evidence = hex::encode(Sha256::digest(&evidence_json));

    DistributionResult {
        sample: n,
        finishes: finished.len(),
        other_ends: competing,
        unresolved: open_count,
        typical: percentile(0.5),
        upper: percentile(0.8),
        cutoff,
        age,
        evidence,
    }
}
