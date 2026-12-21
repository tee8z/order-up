//! Re-export of [`order_up_policy::scope`] plus controller-only phase telemetry
//! DB request builders (`0014_compatible_phase_telemetry`).

use std::collections::BTreeSet;

pub use order_up_policy::scope::*;

/// Context for building per-phase verification telemetry rows (`0014_compatible_phase_telemetry`).
pub struct PhaseTelemetryContext<'a> {
    pub target_id: &'a str,
    pub repository: &'a str,
    pub source: order_up_core::land_queue::PhaseTelemetrySource,
    pub tier: &'a str,
    pub run_id: Option<&'a str>,
    pub pr_number: Option<u64>,
    pub head_sha: Option<&'a str>,
}

/// Builds `RecordPhaseTelemetryRequest` entries capturing both executed phase/stage durations
/// and skipped phases (with skip reasons) after a verifier invocation completes.
pub fn build_phase_telemetry_requests(
    ctx: &PhaseTelemetryContext<'_>,
    scope: Option<&ResolvedScope>,
    executed_stages: &[String],
    evidence: Option<&order_up_adapters::verifier::VerificationEvidence>,
    wall_elapsed_ms: u64,
    passed: bool,
    failed_stage: Option<&str>,
) -> Vec<order_up_db::RecordPhaseTelemetryRequest> {
    use order_up_core::land_queue::PhaseTelemetryOutcome;
    let mut rows = Vec::new();
    let effective_tier = scope.map_or(ctx.tier, |s| s.tier.as_str());

    let durations = evidence
        .map(|ev| &ev.phase_durations_ms)
        .filter(|m| !m.is_empty());

    if let Some(dur_map) = durations {
        for (qualified, &duration_ms) in dur_map {
            let (stage_key, phase_name) = split_stage_phase_key(qualified);
            let outcome = if passed {
                PhaseTelemetryOutcome::Passed
            } else if failed_stage.is_some_and(|fs| fs == stage_key || fs == qualified.as_str()) {
                PhaseTelemetryOutcome::Failed
            } else {
                PhaseTelemetryOutcome::Passed
            };
            rows.push(order_up_db::RecordPhaseTelemetryRequest {
                target_id: ctx.target_id.to_owned(),
                repository: ctx.repository.to_owned(),
                source: ctx.source,
                tier: effective_tier.to_owned(),
                stage_key,
                phase_name,
                outcome,
                duration_ms,
                skip_reason: None,
                run_id: ctx.run_id.map(ToOwned::to_owned),
                pr_number: ctx.pr_number,
                head_sha: ctx.head_sha.map(ToOwned::to_owned),
            });
        }
    } else if !executed_stages.is_empty() {
        let matches_failed = |stage_key: &str, fs: &str| {
            fs == stage_key
                || fs
                    .split_once('/')
                    .is_some_and(|(stage_only, _)| stage_only == stage_key)
        };
        let ran_stages: &[String] = if passed {
            executed_stages
        } else if let Some(fs) = failed_stage {
            match executed_stages
                .iter()
                .position(|s| matches_failed(s.as_str(), fs))
            {
                Some(idx) => &executed_stages[..=idx],
                None => executed_stages,
            }
        } else {
            executed_stages
        };
        let per_stage_ms = wall_elapsed_ms / (ran_stages.len() as u64).max(1);
        for stage_key in ran_stages {
            let is_failed =
                !passed && failed_stage.is_some_and(|fs| matches_failed(stage_key.as_str(), fs));
            let outcome = if is_failed {
                PhaseTelemetryOutcome::Failed
            } else {
                PhaseTelemetryOutcome::Passed
            };
            rows.push(order_up_db::RecordPhaseTelemetryRequest {
                target_id: ctx.target_id.to_owned(),
                repository: ctx.repository.to_owned(),
                source: ctx.source,
                tier: effective_tier.to_owned(),
                stage_key: stage_key.clone(),
                phase_name: stage_key.clone(),
                outcome,
                duration_ms: per_stage_ms,
                skip_reason: None,
                run_id: ctx.run_id.map(ToOwned::to_owned),
                pr_number: ctx.pr_number,
                head_sha: ctx.head_sha.map(ToOwned::to_owned),
            });
            if is_failed {
                break;
            }
        }
    }

    let mut seen_skipped: BTreeSet<String> = BTreeSet::new();
    if let Some(sc) = scope {
        for qualified in &sc.skipped_phases {
            if !seen_skipped.insert(qualified.clone()) {
                continue;
            }
            let (stage_key, phase_name) = split_stage_phase_key(qualified);
            let skip_reason = sc
                .skip_reasons
                .get(qualified)
                .or_else(|| sc.skip_reasons.get(&stage_key))
                .cloned();
            rows.push(order_up_db::RecordPhaseTelemetryRequest {
                target_id: ctx.target_id.to_owned(),
                repository: ctx.repository.to_owned(),
                source: ctx.source,
                tier: effective_tier.to_owned(),
                stage_key,
                phase_name,
                outcome: PhaseTelemetryOutcome::Skipped,
                duration_ms: 0,
                skip_reason,
                run_id: ctx.run_id.map(ToOwned::to_owned),
                pr_number: ctx.pr_number,
                head_sha: ctx.head_sha.map(ToOwned::to_owned),
            });
        }
    } else if let Some(ev) = evidence {
        for qualified in &ev.skipped_phases {
            if !seen_skipped.insert(qualified.clone()) {
                continue;
            }
            let (stage_key, phase_name) = split_stage_phase_key(qualified);
            rows.push(order_up_db::RecordPhaseTelemetryRequest {
                target_id: ctx.target_id.to_owned(),
                repository: ctx.repository.to_owned(),
                source: ctx.source,
                tier: effective_tier.to_owned(),
                stage_key,
                phase_name,
                outcome: PhaseTelemetryOutcome::Skipped,
                duration_ms: 0,
                skip_reason: None,
                run_id: ctx.run_id.map(ToOwned::to_owned),
                pr_number: ctx.pr_number,
                head_sha: ctx.head_sha.map(ToOwned::to_owned),
            });
        }
    }

    rows
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn phase_telemetry_fallback_stops_at_failed_stage_and_divides_by_executed_count() {
        let ctx = PhaseTelemetryContext {
            target_id: "demo",
            repository: "example/demo",
            source: order_up_core::land_queue::PhaseTelemetrySource::LandQueue,
            tier: "scoped",
            run_id: Some("run-99"),
            pr_number: Some(42),
            head_sha: None,
        };
        let stages = vec!["lint".to_owned(), "unit".to_owned(), "e2e".to_owned()];
        let rows =
            build_phase_telemetry_requests(&ctx, None, &stages, None, 1_000, false, Some("unit"));
        assert_eq!(
            rows.len(),
            2,
            "unexecuted trailing stage must not be recorded"
        );
        assert_eq!(rows[0].stage_key, "lint");
        assert_eq!(
            rows[0].outcome,
            order_up_core::land_queue::PhaseTelemetryOutcome::Passed
        );
        assert_eq!(rows[0].duration_ms, 500);
        assert_eq!(rows[1].stage_key, "unit");
        assert_eq!(
            rows[1].outcome,
            order_up_core::land_queue::PhaseTelemetryOutcome::Failed
        );
        assert_eq!(rows[1].duration_ms, 500);
    }
}
