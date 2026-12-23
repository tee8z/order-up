use std::collections::BTreeMap;

use order_up_core::format_utc_seconds;
use order_up_core::test_health::{summarize_test_health, TestHealthStatus};
use order_up_db::OrderUpWriteDb;

/// Current health verdict per test for `repository` over the 14-day window.
pub(crate) async fn health_by_test(
    db: &OrderUpWriteDb,
    repository: &str,
) -> anyhow::Result<BTreeMap<String, TestHealthStatus>> {
    let since = format_utc_seconds(db.now() - time::Duration::days(14));
    let (observations, proposals) = db
        .read_handle()
        .test_health_inputs(Some(repository), &since, 2000)
        .await?;
    Ok(summarize_test_health(
        &observations,
        &proposals,
        Some(repository),
        None,
        None,
        14,
        usize::MAX,
    )
    .tests
    .into_iter()
    .map(|t| (t.test_name, t.health_status))
    .collect())
}
