//! Health JSON: the standalone lab-gate report plus the persisted SQLite report.
//!
//! Remote kitchens have no lab-gate files, Paseo home or meaningful host `/proc`,
//! so those sources are reported `not_applicable` instead of as zeros, and the
//! persisted report carries the real numbers.

use order_up_board::health::{normalize_window_hours, HealthReport};
use order_up_board::units::Units;
use order_up_core::builder::Coverage;
use order_up_db::health::PersistedHealth;
use serde::Serialize;

use crate::state::AppState;

/// Local-only sources that a remote kitchen cannot read.
const LOCAL_ONLY: [&str; 4] = ["gate_history", "gate_ledger", "paseo_agents", "host_proc"];

#[derive(Debug, Serialize)]
pub(crate) struct SourceStatus {
    pub(crate) name: &'static str,
    /// `ok`, `empty`, `stale`, `unavailable` or `not_applicable`.
    pub(crate) status: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) rows: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) detail: Option<&'static str>,
}

#[derive(Debug, Serialize)]
pub(crate) struct HealthView {
    #[serde(flatten)]
    pub(crate) report: HealthReport,
    /// `standalone` (lab-gate files are read) or `remote` (persisted events only).
    pub(crate) mode: &'static str,
    pub(crate) sources: Vec<SourceStatus>,
    /// `None` only when the persisted query failed; see `sources`.
    pub(crate) persisted: Option<PersistedHealth>,
}

impl HealthView {
    pub(crate) fn is_remote(&self) -> bool {
        self.mode == "remote"
    }
}

fn coverage_status(coverage: Coverage) -> &'static str {
    match coverage {
        Coverage::Fresh => "ok",
        Coverage::Stale => "stale",
        Coverage::Missing => "empty",
        Coverage::Unavailable => "unavailable",
    }
}

impl AppState {
    /// Reads the gate report (standalone only) and the persisted report together.
    pub(crate) async fn health_view(&self, hours: Option<u32>) -> HealthView {
        let remote = matches!(self.builder.units, Units::Remote);
        let window = normalize_window_hours(hours);
        let now_ns = self.now().unix_timestamp_nanos() as i64;
        let (report, persisted) = tokio::join!(
            self.order_up_health(hours),
            order_up_db::health::report(self.db.readers(), now_ns, window),
        );
        let mut sources = Vec::new();
        if remote {
            sources.extend(LOCAL_ONLY.into_iter().map(|name| SourceStatus {
                name,
                status: "not_applicable",
                rows: None,
                detail: Some("local-only source; remote kitchens report persisted events"),
            }));
        } else {
            sources.push(SourceStatus {
                name: "gate_history",
                status: if report.total_gates > 0 {
                    "ok"
                } else {
                    "empty"
                },
                rows: Some(report.total_gates),
                detail: None,
            });
        }
        let persisted = match persisted {
            Ok(p) => {
                sources.push(SourceStatus {
                    name: "execution_intervals",
                    status: coverage_status(p.coverage),
                    rows: Some(p.intervals),
                    detail: p.truncated.then_some("interval scan truncated"),
                });
                sources.push(SourceStatus {
                    name: "test_case_results",
                    status: if p.tests.cases > 0 { "ok" } else { "empty" },
                    rows: Some(p.tests.cases),
                    detail: p.tests_truncated.then_some("test scan truncated"),
                });
                sources.push(SourceStatus {
                    name: "capacity_samples",
                    status: p
                        .utilization
                        .as_ref()
                        .map_or("empty", |u| coverage_status(u.capacity_coverage)),
                    rows: None,
                    detail: p.utilization_unavailable,
                });
                sources.push(SourceStatus {
                    name: "worker_job_observations",
                    status: if p.worker_job_observations.observations > 0 {
                        "ok"
                    } else {
                        "empty"
                    },
                    rows: Some(p.worker_job_observations.observations),
                    detail: p
                        .worker_job_observations
                        .truncated
                        .then_some("job observation scan truncated"),
                });
                Some(p)
            }
            Err(error) => {
                tracing::warn!(%error, "persisted health unavailable");
                sources.push(SourceStatus {
                    name: "execution_intervals",
                    status: "unavailable",
                    rows: None,
                    detail: Some("persisted health query failed"),
                });
                None
            }
        };
        HealthView {
            report,
            mode: if remote { "remote" } else { "standalone" },
            sources,
            persisted,
        }
    }
}
