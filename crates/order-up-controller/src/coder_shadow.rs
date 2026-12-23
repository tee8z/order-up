//! Advisory only. No prediction feeds back into selection or admission.
use std::time::Duration;

use order_up_db::coder_history::{first_verifications, CoderOutcomes};
use serde_json::{json, Value};

use crate::config::{AgentActor, AgentPolicy};

const MIN_OBSERVATIONS: i64 = 10;
const IO_TIMEOUT: Duration = Duration::from_millis(50);

fn disabled() -> bool {
    std::env::var_os("ORDER_UP_DISABLE_CODER_SHADOW").is_some()
}

// Beta(1,1) prior for binary verification failure. Smooth sparse counts and
// use Wilson bounds as a conservative separation heuristic for shadow picks.
fn estimate(row: &CoderOutcomes) -> (f64, f64, f64) {
    let n = row.observations as f64;
    let failures = row.failures as f64;
    let p = failures / n;
    let z = 1.96;
    let scale = 1.0 + z * z / n;
    let center = (p + z * z / (2.0 * n)) / scale;
    let width = z * ((p * (1.0 - p) + z * z / (4.0 * n)) / n).sqrt() / scale;
    ((failures + 1.0) / (n + 2.0), center - width, center + width)
}

fn classify(pool: &[AgentActor], history: &[CoderOutcomes]) -> Value {
    let mut scores = Vec::new();
    let mut intervals = Vec::new();
    for candidate in pool {
        let row = history
            .iter()
            .find(|r| r.provider == candidate.provider && r.model == candidate.model);
        let n = row.map_or(0, |r| r.observations);
        let probability = row.filter(|_| n >= MIN_OBSERVATIONS).map(|r| {
            let (probability, low, high) = estimate(r);
            intervals.push((low, high));
            probability
        });
        scores.push(json!({"observations": n, "failure_probability": probability}));
    }
    if intervals.len() != pool.len() {
        return json!({"status":"insufficient_history", "scores": scores});
    }
    // Pins constrain the pool to a single actor. Still forecast their risk
    // so these assignments can contribute to prospective calibration.
    if pool.len() == 1 {
        return json!({"status":"score_only", "scores": scores});
    }
    let winner = intervals.iter().enumerate().position(|(i, &(_, high))| {
        intervals
            .iter()
            .enumerate()
            .all(|(j, &(low, _))| i == j || high < low)
    });
    match winner {
        Some(index) => json!({"status":"ranked", "scores": scores, "recommended_index": index}),
        None => json!({"status":"overlap", "scores": scores}),
    }
}

/// A replay can have the same timestamp as an execution. Mark only actual
/// executions, after the corresponding full round commits. This advisory
/// record is separate from the verification identity used for publication.
pub(crate) async fn record_execution(
    db: &order_up_db::OrderUpWriteDb,
    run: &order_up_core::model::RunRow,
    head: &str,
    stage_hash: &str,
    started: String,
    outcome: &str,
) {
    if run.attempt != 1 || disabled() {
        return;
    }
    let write = db.record_round(order_up_db::RecordRoundRequest {
        run_id: run.id.clone(),
        attempt: run.attempt,
        round: 1,
        kind: "coder_verification".into(),
        head: Some(head.into()),
        started,
        finished: Some(order_up_core::format_utc_seconds(db.now())),
        outcome: Some(outcome.into()),
        detail: Some(stage_hash.into()),
        reviewer_provider: None,
    });
    // The writer may finish a queued marker later. Never make verification
    // wait indefinitely for advisory data or retry an ambiguous write.
    let _ = tokio::time::timeout(IO_TIMEOUT, write).await;
}

async fn score_with_deadline<E>(
    candidates: &[AgentActor],
    query: impl std::future::Future<Output = Result<Vec<CoderOutcomes>, E>>,
) -> Value {
    match tokio::time::timeout(IO_TIMEOUT, query).await {
        Ok(Ok(history)) => classify(candidates, &history),
        Ok(Err(_)) => json!({"status":"unavailable"}),
        Err(_) => json!({"status":"timeout"}),
    }
}

pub(crate) async fn predict(
    db: &order_up_db::OrderUpWriteDb,
    run: &order_up_core::model::RunRow,
    stage_hash: &str,
    policy: &AgentPolicy,
    candidates: &[AgentActor],
) -> Value {
    let mut prediction = if disabled() {
        json!({"status":"disabled"})
    } else if run.attempt != 1 || candidates.is_empty() {
        json!({"status":"no_comparison"})
    } else if candidates.iter().any(|c| {
        policy.adapter_name(&c.provider) == "paseo-buzz" || c.model.is_empty() || c.model == "buzz"
    }) {
        json!({"status":"unresolved_model"})
    } else {
        let since = order_up_core::format_utc_seconds(db.now() - time::Duration::days(30));
        let query = first_verifications(db.readers(), &run.id, stage_hash, &since);
        score_with_deadline(candidates, query).await
    };
    prediction["model"] = json!("first_full_failure_beta_v1");
    prediction
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn stalled_history_returns_no_recommendation_at_the_deadline() {
        let start = tokio::time::Instant::now();
        let result = score_with_deadline::<()>(&[], std::future::pending()).await;
        assert_eq!(start.elapsed(), Duration::from_millis(50));
        assert_eq!(result, json!({"status": "timeout"}));
    }

    #[test]
    fn single_candidate_updates_with_evidence_without_a_recommendation() {
        let pool = [AgentActor {
            provider: "a".into(),
            model: "m".into(),
        }];
        let mut history = [CoderOutcomes {
            provider: "a".into(),
            model: "m".into(),
            observations: 10,
            failures: 0,
        }];
        let first = classify(&pool, &history);
        assert_eq!(first["status"], "score_only");
        assert_eq!(first["scores"][0]["failure_probability"], 1.0 / 12.0);
        history[0].observations += 1;
        history[0].failures += 1;
        let next = classify(&pool, &history);
        assert_eq!(next["scores"][0]["failure_probability"], 2.0 / 13.0);
        assert!(next.get("recommended_index").is_none());
    }

    #[test]
    fn shadow_requires_support_and_separation_for_every_candidate() {
        let pool = ["a", "b"].map(|name| AgentActor {
            provider: name.into(),
            model: "m".into(),
        });
        let mut history = ["b", "a"].map(|name| CoderOutcomes {
            provider: name.into(),
            model: "m".into(),
            observations: 20,
            failures: 1,
        });
        assert_eq!(classify(&pool, &history)["status"], "overlap");
        history[1].failures = 19;
        let pick = classify(&pool, &history);
        assert_eq!(pick["recommended_index"], 1);
        assert_eq!(pick["scores"][1]["failure_probability"], 2.0 / 22.0);
        history[0].observations = 9;
        let sparse = classify(&pool, &history);
        assert!(sparse.get("recommended_index").is_none());
        assert!(sparse["scores"][1]["failure_probability"].is_null());
        history[1].model = "updated".into();
        assert_eq!(classify(&pool, &history)["scores"][0]["observations"], 0);
    }
}
