//! Durable command codec and replay handler for order up's crash-safe
//! `order_splits`, `outbox`, and `publication_claims` operations backed by
//! `sole-writer`'s `durable` journal feature.
//!
//! Every durable command is serialized as compact JSON and submitted under a
//! deterministic UUIDv5 operation ID so crashes or lost external replies replay
//! cleanly on restart without creating duplicate child orders, tracker comments,
//! or publication claims.

use anyhow::{ensure, Result};
use serde::{Deserialize, Serialize};
use sole_writer::durable::{MessageCodec, Operation, Outcome, Replayed, MAX_PAYLOAD};
use sole_writer::WriteError;
use sqlx::SqliteConnection;
use time::OffsetDateTime;
use uuid::Uuid;

use order_up_core::OrderUpError;

use crate::controller_store::{
    AbandonPublicationRequest, ClaimPublicationRequest, CompletePublicationRequest,
    ControllerStore, EnqueueOutboxRequest, MarkOutboxSentRequest,
};
use crate::write_store::{
    BeginSplitRequest, FinishSplitRequest, OrderUpWriteStore, RecordSplitIssueRequest,
};

/// Persistent queue name recorded in `write_operation_receipts.queue` and
/// `<db>.queues/order-splits.wal`. Never rename once deployed.
pub const ORDER_SPLITS_QUEUE: &str = "order-splits";

/// UUIDv5 namespace for deterministic durable operation IDs.
const SPLIT_OP_NAMESPACE: Uuid = Uuid::from_u128(0x9a3d1f07_5b2c_4e81_a06d_71c4f9b2e501);

/// Deterministic operation ID for a durable split step so retries after a lost
/// reply deduplicate cleanly against `write_operation_receipts`.
pub fn split_operation_id(order_id: &str, expected_rev: i64, step: &str) -> Uuid {
    let key = format!("{order_id}/{expected_rev}/{step}");
    Uuid::new_v5(&SPLIT_OP_NAMESPACE, key.as_bytes())
}

/// Deterministic operation ID for durable outbox and publication-claim commands.
pub fn durable_operation_id(scope: &str, key: &str) -> Uuid {
    let combined = format!("{scope}:{key}");
    Uuid::new_v5(&SPLIT_OP_NAMESPACE, combined.as_bytes())
}

/// Persisted journal payload for order up's durable WAL queue covering
/// `order_splits`, `outbox`, and `publication_claims`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum DurableSplitCommand {
    BeginSplit(BeginSplitRequest),
    RecordSplitIssue(RecordSplitIssueRequest),
    FinishSplit(FinishSplitRequest),
    EnqueueOutbox(EnqueueOutboxRequest),
    MarkOutboxSent(MarkOutboxSentRequest),
    ClaimPublication(ClaimPublicationRequest),
    CompletePublication(CompletePublicationRequest),
    AbandonPublication(AbandonPublicationRequest),
}

impl DurableSplitCommand {
    pub fn encode(&self) -> Result<Vec<u8>> {
        let bytes = serde_json::to_vec(self)?;
        ensure!(
            bytes.len() <= MAX_PAYLOAD,
            "durable command exceeds {MAX_PAYLOAD} byte journal limit"
        );
        Ok(bytes)
    }

    pub fn operation_id(&self) -> Uuid {
        match self {
            Self::BeginSplit(req) => split_operation_id(&req.order_id, req.expected_rev, "begin"),
            Self::RecordSplitIssue(req) => split_operation_id(
                &req.order_id,
                req.expected_rev,
                if req.linked { "link" } else { "issue" },
            ),
            Self::FinishSplit(req) => split_operation_id(&req.order_id, req.expected_rev, "finish"),
            Self::EnqueueOutbox(req) => durable_operation_id(
                "outbox-enqueue",
                &format!("{}/{}", req.issue_id, req.op_key),
            ),
            Self::MarkOutboxSent(req) => {
                durable_operation_id("outbox-sent", &req.outbox_id.to_string())
            }
            Self::ClaimPublication(req) => {
                durable_operation_id("pub-claim", &format!("{}/{}", req.run_id, req.head))
            }
            Self::CompletePublication(req) => {
                durable_operation_id("pub-complete", &format!("{}/{}", req.run_id, req.pr_url))
            }
            Self::AbandonPublication(req) => {
                durable_operation_id("pub-abandon", &format!("{}/{}", req.run_id, req.head))
            }
        }
    }
}

/// Command decoder registered with [`sole_writer::Database::open_durable`].
#[derive(Debug, Clone, Default)]
pub struct OrderUpDurableCommands {
    store: OrderUpWriteStore,
    controller: ControllerStore,
}

impl OrderUpDurableCommands {
    pub(crate) fn new(store: OrderUpWriteStore, controller: ControllerStore) -> Self {
        Self { store, controller }
    }
}

impl MessageCodec for OrderUpDurableCommands {
    fn queue(&self) -> &'static str {
        ORDER_SPLITS_QUEUE
    }

    fn decode(&self, payload: &[u8]) -> Result<Box<dyn Operation>> {
        ensure!(payload.len() <= MAX_PAYLOAD, "durable payload too large");
        let command: DurableSplitCommand = serde_json::from_slice(payload)?;
        Ok(Box::new(DurableOperation {
            store: self.store.clone(),
            controller: self.controller.clone(),
            command,
        }))
    }
}

struct DurableOperation {
    store: OrderUpWriteStore,
    controller: ControllerStore,
    command: DurableSplitCommand,
}

impl Operation for DurableOperation {
    fn apply<'a>(&'a self, conn: &'a mut SqliteConnection, now: OffsetDateTime) -> Replayed<'a> {
        Box::pin(async move {
            // `sole-writer` commits the outer transaction when `apply` returns
            // `Ok(Outcome::Rejected(_))` so the rejection receipt is recorded.
            // Wrap domain execution in a savepoint so a rejected operation can
            // never leave partial SQL mutations committed alongside its receipt.
            sqlx::query("SAVEPOINT durable_op")
                .execute(&mut *conn)
                .await
                .map_err(WriteError::Database)?;

            let result = match &self.command {
                DurableSplitCommand::BeginSplit(req) => {
                    self.store.begin_split(conn, req, now).await.map(|_| ())
                }
                DurableSplitCommand::RecordSplitIssue(req) => self
                    .store
                    .record_split_issue(conn, req, now)
                    .await
                    .map(|_| ()),
                DurableSplitCommand::FinishSplit(req) => {
                    self.store.finish_split(conn, req, now).await.map(|_| ())
                }
                DurableSplitCommand::EnqueueOutbox(req) => {
                    self.controller.enqueue_outbox(conn, req).await
                }
                DurableSplitCommand::MarkOutboxSent(req) => {
                    self.controller.mark_outbox_sent(conn, req.outbox_id).await
                }
                DurableSplitCommand::ClaimPublication(req) => {
                    self.controller.claim_publication(conn, req, now).await
                }
                DurableSplitCommand::CompletePublication(req) => {
                    self.controller.complete_publication(conn, req, now).await
                }
                DurableSplitCommand::AbandonPublication(req) => {
                    self.controller.abandon_publication(conn, req, now).await
                }
            };
            match result {
                Ok(()) => {
                    sqlx::query("RELEASE SAVEPOINT durable_op")
                        .execute(&mut *conn)
                        .await
                        .map_err(WriteError::Database)?;
                    Ok(Outcome::Succeeded)
                }
                // Database/transient errors roll back the outer transaction so sole-writer retries with backoff.
                Err(OrderUpError::Database(msg)) => {
                    Err(WriteError::Database(sqlx::Error::Protocol(msg)))
                }
                Err(domain_err) => {
                    sqlx::query("ROLLBACK TO SAVEPOINT durable_op")
                        .execute(&mut *conn)
                        .await
                        .map_err(WriteError::Database)?;
                    sqlx::query("RELEASE SAVEPOINT durable_op")
                        .execute(&mut *conn)
                        .await
                        .map_err(WriteError::Database)?;
                    let code = match domain_err {
                        OrderUpError::RouteMoved(_) => "route_moved",
                        OrderUpError::Conflict(_) => "conflict",
                        OrderUpError::NotFound(_) => "not_found",
                        OrderUpError::Forbidden(_) => "forbidden",
                        OrderUpError::InvalidInput(_) | OrderUpError::InvalidData(_) => {
                            "invalid_input"
                        }
                        OrderUpError::Config(_) => "config",
                        OrderUpError::Database(_) => unreachable!(),
                    };
                    Ok(Outcome::Rejected(code))
                }
            }
        })
    }
}
