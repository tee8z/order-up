//! The owner database is the only durable handoff for sandbox results.
use async_trait::async_trait;
use order_up_adapters::verifier::SandboxJournal;
use order_up_adapters::{AdapterError, AdapterResult};
use order_up_core::sandbox::{SandboxAttempt, SandboxCompletion, SandboxUpdate};
use order_up_db::OrderUpWriteDb;
use std::sync::Arc;

pub struct OwnerJournal(pub Arc<OrderUpWriteDb>);

#[async_trait]
impl SandboxJournal for OwnerJournal {
    async fn record(&self, attempt: &SandboxAttempt, update: SandboxUpdate) -> AdapterResult<()> {
        crate::retry_idempotent_write(|| {
            self.0
                .record_sandbox_update(attempt.clone(), update.clone())
        })
        .await
        .map_err(|err| AdapterError::unavailable(format!("sandbox receipt commit: {err}")))
    }

    async fn pending(&self, after: &str) -> AdapterResult<Vec<(SandboxAttempt, bool)>> {
        self.0
            .read_handle()
            .pending_sandbox_claims(after)
            .await
            .map_err(|err| AdapterError::unavailable(format!("pending sandbox receipts: {err}")))
    }

    async fn dispatches(
        &self,
        prefix: &str,
    ) -> AdapterResult<Vec<(SandboxAttempt, Option<SandboxCompletion>)>> {
        self.0
            .read_handle()
            .sandbox_dispatches(prefix)
            .await
            .map_err(|err| AdapterError::unavailable(format!("sandbox dispatch receipts: {err}")))
    }
}
