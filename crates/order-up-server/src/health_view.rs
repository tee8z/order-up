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

/// Coverage/availability status of a health telemetry source.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum CoverageStatus {
    Ok,
    Empty,
    Stale,
    Unavailable,
    NotApplicable,
}

impl CoverageStatus {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Ok => "ok",
            Self::Empty => "empty",
            Self::Stale => "stale",
            Self::Unavailable => "unavailable",
            Self::NotApplicable => "not_applicable",
        }
    }
}

impl From<Coverage> for CoverageStatus {
    fn from(coverage: Coverage) -> Self {
        match coverage {
            Coverage::Fresh => Self::Ok,
            Coverage::Stale => Self::Stale,
            Coverage::Missing => Self::Empty,
            Coverage::Unavailable => Self::Unavailable,
        }
    }
}

impl std::fmt::Display for CoverageStatus {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Deployment mode of `order-up-server` reported in `/api/v1/health`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum ServerMode {
    Standalone,
    Remote,
}

#[derive(Debug, Serialize)]
pub(crate) struct SourceStatus {
    pub(crate) name: &'static str,
    pub(crate) status: CoverageStatus,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) rows: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) detail: Option<&'static str>,
}

#[derive(Debug, Serialize)]
pub(crate) struct HealthView {
    #[serde(flatten)]
    pub(crate) report: HealthReport,
    pub(crate) mode: ServerMode,
    pub(crate) sources: Vec<SourceStatus>,
    /// `None` only when the persisted query failed; see `sources`.
    pub(crate) persisted: Option<PersistedHealth>,
}

impl HealthView {
    pub(crate) fn is_remote(&self) -> bool {
        self.mode == ServerMode::Remote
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
                status: CoverageStatus::NotApplicable,
                rows: None,
                detail: Some("local-only source; remote kitchens report persisted events"),
            }));
        } else {
            sources.push(SourceStatus {
                name: "gate_history",
                status: if report.total_gates > 0 {
                    CoverageStatus::Ok
                } else {
                    CoverageStatus::Empty
                },
                rows: Some(report.total_gates),
                detail: None,
            });
        }
        let persisted = match persisted {
            Ok(p) => {
                sources.push(SourceStatus {
                    name: "execution_intervals",
                    status: CoverageStatus::from(p.coverage),
                    rows: Some(p.intervals),
                    detail: p.truncated.then_some("interval scan truncated"),
                });
                sources.push(SourceStatus {
                    name: "test_case_results",
                    status: if p.tests.cases > 0 {
                        CoverageStatus::Ok
                    } else {
                        CoverageStatus::Empty
                    },
                    rows: Some(p.tests.cases),
                    detail: p.tests_truncated.then_some("test scan truncated"),
                });
                sources.push(SourceStatus {
                    name: "capacity_samples",
                    status: p.utilization.as_ref().map_or(CoverageStatus::Empty, |u| {
                        CoverageStatus::from(u.capacity_coverage)
                    }),
                    rows: None,
                    detail: p.utilization_unavailable,
                });
                sources.push(SourceStatus {
                    name: "worker_job_observations",
                    status: if p.worker_job_observations.observations > 0 {
                        CoverageStatus::Ok
                    } else {
                        CoverageStatus::Empty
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
                    status: CoverageStatus::Unavailable,
                    rows: None,
                    detail: Some("persisted health query failed"),
                });
                None
            }
        };
        HealthView {
            report,
            mode: if remote {
                ServerMode::Remote
            } else {
                ServerMode::Standalone
            },
            sources,
            persisted,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn coverage_status_and_server_mode_serialize_as_expected_wire_strings() {
        for (status, expected) in [
            (CoverageStatus::Ok, "ok"),
            (CoverageStatus::Empty, "empty"),
            (CoverageStatus::Stale, "stale"),
            (CoverageStatus::Unavailable, "unavailable"),
            (CoverageStatus::NotApplicable, "not_applicable"),
        ] {
            assert_eq!(status.as_str(), expected);
            assert_eq!(status.to_string(), expected);
            assert_eq!(serde_json::to_value(status).unwrap(), expected);
        }
        assert_eq!(CoverageStatus::from(Coverage::Fresh), CoverageStatus::Ok);
        assert_eq!(CoverageStatus::from(Coverage::Stale), CoverageStatus::Stale);
        assert_eq!(
            CoverageStatus::from(Coverage::Missing),
            CoverageStatus::Empty
        );
        assert_eq!(
            CoverageStatus::from(Coverage::Unavailable),
            CoverageStatus::Unavailable
        );

        assert_eq!(
            serde_json::to_value(ServerMode::Standalone).unwrap(),
            "standalone"
        );
        assert_eq!(serde_json::to_value(ServerMode::Remote).unwrap(), "remote");
    }
}
