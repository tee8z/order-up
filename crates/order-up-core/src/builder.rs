//! Persisted remote Builder view. Counts describe the full kitchen, even on later pages.
use serde::Serialize;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Coverage {
    #[default]
    Missing,
    Stale,
    Fresh,
    Unavailable,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
pub struct RemoteBuilder {
    pub coverage: Coverage,
    pub observed_ms: Option<i64>,
    pub capacity: BuilderCapacity,
    pub total: usize,
    pub omitted: usize,
    pub offset: usize,
    pub running: usize,
    pub coding: usize,
    pub provisioning: usize,
    pub queued: usize,
    pub degraded: usize,
    pub workers: Vec<BuilderWorker>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
pub struct BuilderCapacity {
    pub coverage: Coverage,
    pub observed_ms: Option<i64>,
    pub scope: Option<String>,
    pub quota_cpu_millis: Option<i64>,
    pub used_cpu_millis: Option<i64>,
    pub quota_mem_mib: Option<i64>,
    pub used_mem_mib: Option<i64>,
    pub slots_total: Option<i64>,
    pub slots_used: Option<i64>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct BuilderWorker {
    pub id: String,
    pub repo: String,
    pub pod: Option<String>,
    pub node_name: Option<String>,
    pub node_total: usize,
    pub node_degraded: usize,
    pub role: String,
    pub state: String,
    pub reason: Option<String>,
    pub observed_ms: i64,
    pub stale: bool,
}
