//! Data allowed across the isolated check receiver boundary. No prompt or action fields.
use serde::{Deserialize, Serialize};

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FailedCheck {
    pub repository: String,
    pub branch: String,
    pub sha: String,
    pub app_id: u64,
    pub check: String,
    pub run_id: u64,
    pub delivery: String,
    pub completed_at: i64,
}

impl FailedCheck {
    pub fn valid(&self, now: i64) -> bool {
        self.run_id != 0
            && self.app_id != 0
            && self.sha.len() == 40
            && self.sha.bytes().all(|b| b.is_ascii_hexdigit())
            && self.delivery.len() == 36
            && uuid::Uuid::parse_str(&self.delivery).is_ok()
            && (now - 900..=now + 60).contains(&self.completed_at)
    }
}
