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

/// Whether work on the Builder is dispatched by this kitchen or only watched.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Origin {
    /// Work this kitchen dispatched (claims, workers).
    #[default]
    Managed,
    /// CI this kitchen only watches (GitHub Actions jobs).
    Observed,
}

/// What the Builder is doing right now. Managed work wins over observed CI.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Activity {
    #[default]
    Idle,
    Observed,
    Managed,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
pub struct RemoteBuilder {
    pub activity: Activity,
    /// Active observed CI jobs. `total`, `running` and the other counters
    /// describe managed work only.
    pub observed: usize,
    pub coverage: Coverage,
    pub observed_ms: Option<i64>,
    pub capacity: BuilderCapacity,
    pub total: usize,
    pub omitted: usize,
    pub offset: usize,
    pub running: usize,
    pub coding: usize,
    /// Running verification workers, excluding coding, review and landing.
    pub gating: usize,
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
    pub origin: Origin,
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
