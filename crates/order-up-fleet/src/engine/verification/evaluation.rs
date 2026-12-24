//! Private, on-demand evaluation. No history is fitted or replayed here.
//! Only the selected coder has an observed outcome. Never score alternatives.
use super::{executions, CallerIdentity, FleetEngine, LearningGrant, Result, VerificationCohort};
use order_up_core::fleet_learning::PERIOD;
use std::collections::BTreeMap;
use tokio_stream::StreamExt;

/// Replaces a previous read. Never publish small groups or merge overlapping windows.
#[derive(Debug, Default, PartialEq)]
pub struct ShadowEvaluation {
    pub overall: Comparison,
    /// UTC verification day as Unix seconds. Includes partial boundary days.
    pub by_day: BTreeMap<i64, Comparison>,
}

#[derive(Debug, Default, PartialEq)]
pub struct Comparison {
    pub verified: u64,
    pub local: Coverage,
    pub fleet: Coverage,
    pub combined: Coverage,
    /// None when no verified decision has all three forecasts.
    pub paired: Option<Paired>,
}

#[derive(Debug, Default, PartialEq)]
pub struct Coverage {
    pub scored: u64,
    pub abstained: u64,
}

#[derive(Debug, Default, PartialEq)]
pub struct Paired {
    pub observations: u64,
    pub failures: u64,
    pub local: Accuracy,
    pub fleet: Accuracy,
    pub combined: Accuracy,
}

#[derive(Debug, Default, PartialEq)]
pub struct Accuracy {
    pub mean_probability: f64,
    pub brier: f64,
}

impl Accuracy {
    fn add(&mut self, probability: f64, outcome: f64, n: f64) {
        self.mean_probability += (probability - self.mean_probability) / n;
        self.brier += ((probability - outcome).powi(2) - self.brier) / n;
    }
}

impl Coverage {
    fn observe(&mut self, score: Option<f64>) {
        if score.is_some() {
            self.scored += 1;
        } else {
            self.abstained += 1;
        }
    }
}

impl Comparison {
    fn record(&mut self, failed: bool, forecasts: [Option<f64>; 3]) {
        let [local, fleet, combined] = forecasts;
        self.verified += 1;
        self.local.observe(local);
        self.fleet.observe(fleet);
        self.combined.observe(combined);
        let [Some(local), Some(fleet), Some(combined)] = forecasts else {
            return;
        };
        let paired = self.paired.get_or_insert_default();
        paired.observations += 1;
        paired.failures += u64::from(failed);
        let n = paired.observations as f64;
        let outcome = f64::from(u8::from(failed));
        paired.local.add(local, outcome, n);
        paired.fleet.add(fleet, outcome, n);
        paired.combined.add(combined, outcome, n);
    }
}

impl FleetEngine {
    pub(crate) async fn shadow_evaluation(
        &self,
        caller: &CallerIdentity,
        grant: &LearningGrant,
        cohort: &VerificationCohort<'_>,
    ) -> Result<Option<ShadowEvaluation>> {
        const SQL: &str = concat!(
            include_str!("../verification.sql"),
            include_str!("evaluation.sql")
        );
        type Row = (i64, bool, Option<f64>, Option<f64>, Option<f64>);
        let budget = self
            .config
            .poll_interval
            .min(std::time::Duration::from_secs(2));
        let deadline = std::time::Instant::now() + budget;
        self.read_verified(
            caller,
            grant,
            cohort,
            Some(deadline),
            async |conn, allowed, now| {
                let mut rows = executions::<Row>(SQL, allowed, cohort, now)?
                    .bind(PERIOD)
                    .fetch(conn);
                let mut report = ShadowEvaluation::default();
                while let Some(row) = rows.next().await {
                    let (day, failed, local, fleet, combined) = row?;
                    let forecasts = [local, fleet, combined];
                    report.overall.record(failed, forecasts);
                    report
                        .by_day
                        .entry(day)
                        .or_default()
                        .record(failed, forecasts);
                }
                Ok(report)
            },
        )
        .await
    }
}
