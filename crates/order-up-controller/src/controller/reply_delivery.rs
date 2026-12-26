//! Delivery of a stored owner answer to the run that asked the question.
//!
//! The answer is already persisted when delivery starts. Delivery decides
//! whether a worker sees it now (live session resumed), on its next attempt
//! (retry queued), or not until something else moves the run (recorded only).
//! The reply response reports exactly which one happened.

use serde_json::{json, Value};
use uuid::Uuid;

use super::Controller;

/// What became of an owner answer after it was stored.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ReplyDelivery {
    ResumedWorker(ResumedWorker),
    RequeuedWithAnswer(RequeuedWithAnswer),
    RecordedOnly(RecordedOnly),
}

/// The waiting worker session accepted the answer and continues in place.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ResumedWorker;

/// The worker session was unavailable, so the run was queued for another
/// attempt. That attempt reads the answer through the owner-decision context.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RequeuedWithAnswer {
    resume_error: Option<String>,
}

/// The answer is stored, but no worker will act on it until the run moves.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RecordedOnly {
    reason: NotDeliveredReason,
}

/// Why a stored answer did not reach a worker.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum NotDeliveredReason {
    /// The run is not parked on an owner question.
    NotWaiting { stage: String },
    /// The live session refused the answer and the retry was refused too.
    RetryRefused {
        resume_error: Option<String>,
        retry_error: String,
    },
}

impl ResumedWorker {
    fn message(&self) -> String {
        "Reply delivered to the waiting worker, which continues with it.".to_owned()
    }
}

impl RequeuedWithAnswer {
    fn message(&self) -> String {
        let cause = match &self.resume_error {
            Some(error) => format!("The worker session could not take the answer ({error})"),
            None => "The run has no live worker session".to_owned(),
        };
        format!("{cause}, so the run was queued for another attempt that will read this answer.")
    }
}

impl RecordedOnly {
    fn message(&self) -> String {
        match &self.reason {
            NotDeliveredReason::NotWaiting { stage } => format!(
                "Answer recorded, but no worker received it: the run is in stage `{stage}`, not waiting on you. A later attempt of this run will read it."
            ),
            NotDeliveredReason::RetryRefused {
                resume_error,
                retry_error,
            } => {
                let resume = resume_error
                    .as_deref()
                    .map(|error| format!("the worker session could not take it ({error}) and "))
                    .unwrap_or_else(|| "the run has no live worker session and ".to_owned());
                format!(
                    "Answer recorded, but no worker received it: {resume}the retry was refused ({retry_error}). Queue a fresh run or retry it by hand."
                )
            }
        }
    }
}

impl ReplyDelivery {
    /// Stable wire value of `delivery_mode`.
    pub(crate) fn mode(&self) -> &'static str {
        match self {
            Self::ResumedWorker(_) => "resumed_worker",
            Self::RequeuedWithAnswer(_) => "requeued_with_answer",
            Self::RecordedOnly(_) => "recorded",
        }
    }

    /// True when a worker sees the answer now or on the queued attempt.
    pub(crate) fn delivered(&self) -> bool {
        !matches!(self, Self::RecordedOnly(_))
    }

    pub(crate) fn message(&self) -> String {
        let detail = match self {
            Self::ResumedWorker(delivery) => delivery.message(),
            Self::RequeuedWithAnswer(delivery) => delivery.message(),
            Self::RecordedOnly(delivery) => delivery.message(),
        };
        format!("{detail} Replies never enqueue a second task or approve merges or releases.")
    }

    /// The `reply_run_question` RPC response body.
    pub(crate) fn to_response(&self, run_id: &str, attempt: i64, question_id: &str) -> Value {
        json!({
            "run_id": run_id,
            "attempt": attempt,
            "question_id": question_id,
            "delivered": self.delivered(),
            "delivery_mode": self.mode(),
            "release_approval": false,
            "message": self.message(),
        })
    }
}

/// The stored answer and the run state it must reach.
pub(crate) struct OwnerAnswer<'a> {
    pub run_id: &'a str,
    pub attempt: i64,
    pub run_stage: &'a str,
    pub worker_agent_id: Option<&'a str>,
    pub worker_prompt: &'a str,
}

impl Controller {
    /// Hand a stored owner answer to the run that is waiting on it: resume the
    /// live worker, else queue a retry that reads the answer, else report that
    /// it was only recorded. Never enqueues a second run.
    pub(crate) async fn deliver_owner_answer(&self, answer: OwnerAnswer<'_>) -> ReplyDelivery {
        if answer.run_stage != "needs_you" {
            return ReplyDelivery::RecordedOnly(RecordedOnly {
                reason: NotDeliveredReason::NotWaiting {
                    stage: answer.run_stage.to_owned(),
                },
            });
        }
        let resume_error = match answer
            .worker_agent_id
            .and_then(|id| Uuid::parse_str(id).ok())
        {
            Some(worker_uuid) => match self.resume_worker(&answer, worker_uuid).await {
                Ok(()) => return ReplyDelivery::ResumedWorker(ResumedWorker),
                Err(error) => Some(error),
            },
            None => None,
        };
        match self.requeue_with_answer(answer.run_id).await {
            Ok(()) => ReplyDelivery::RequeuedWithAnswer(RequeuedWithAnswer { resume_error }),
            Err(retry_error) => {
                tracing::warn!(
                    run_id = answer.run_id,
                    attempt = answer.attempt,
                    resume_error = resume_error.as_deref().unwrap_or("no worker session"),
                    retry_error = %retry_error,
                    "owner answer recorded but not delivered"
                );
                ReplyDelivery::RecordedOnly(RecordedOnly {
                    reason: NotDeliveredReason::RetryRefused {
                        resume_error,
                        retry_error,
                    },
                })
            }
        }
    }

    async fn resume_worker(
        &self,
        answer: &OwnerAnswer<'_>,
        worker_uuid: Uuid,
    ) -> std::result::Result<(), String> {
        self.deps
            .paseo
            .send_agent(worker_uuid, answer.worker_prompt)
            .await
            .map_err(|error| error.to_string())?;
        let _ = self
            .deps
            .db
            .update_worker_session_by_agent(
                answer.run_id.to_owned(),
                answer.attempt,
                "implement".to_owned(),
                worker_uuid.to_string(),
                "running".to_owned(),
                Some("answered".to_owned()),
            )
            .await;
        let _ = self
            .deps
            .db
            .record_run_event(order_up_db::RecordRunEventRequest {
                run_id: answer.run_id.to_owned(),
                stage: "coding".to_owned(),
                summary: "Owner answered question; worker resumed.".to_owned(),
                stamp: None,
                notice: None,
                emit_outbox: false,
            })
            .await;
        Ok(())
    }

    async fn requeue_with_answer(&self, run_id: &str) -> std::result::Result<(), String> {
        let run = self
            .deps
            .db
            .read_handle()
            .run_by_id(run_id)
            .await
            .map_err(|error| error.to_string())?
            .ok_or_else(|| format!("run `{run_id}` not found"))?;
        let registry = self.deps.config.load_registry();
        let profile = registry
            .targets
            .get(&run.target_id)
            .ok_or_else(|| format!("target `{}` is not registered", run.target_id))?;
        self.deps
            .db
            .queue_retry(
                run.id.clone(),
                self.deps.config.limits.max_attempts as i64,
                self.deps.config.limits.max_setup_failures,
                self.attempt_ceiling(),
                profile.digest(),
                run.fingerprint.clone(),
            )
            .await
            .map_err(|error| error.to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn recorded(reason: NotDeliveredReason) -> ReplyDelivery {
        ReplyDelivery::RecordedOnly(RecordedOnly { reason })
    }

    #[test]
    fn resumed_worker_reports_delivery() {
        let body = ReplyDelivery::ResumedWorker(ResumedWorker).to_response("r1", 2, "q1");
        assert_eq!(body["delivered"], json!(true));
        assert_eq!(body["delivery_mode"], json!("resumed_worker"));
        assert_eq!(body["release_approval"], json!(false));
        assert_eq!(body["attempt"], json!(2));
    }

    #[test]
    fn requeue_names_the_resume_failure() {
        let delivery = ReplyDelivery::RequeuedWithAnswer(RequeuedWithAnswer {
            resume_error: Some("agent archived".to_owned()),
        });
        assert!(delivery.delivered());
        assert_eq!(delivery.mode(), "requeued_with_answer");
        assert!(delivery.message().contains("agent archived"));
        assert!(delivery.message().contains("another attempt"));
    }

    #[test]
    fn not_waiting_is_not_reported_as_delivered() {
        let delivery = recorded(NotDeliveredReason::NotWaiting {
            stage: "coding".to_owned(),
        });
        let body = delivery.to_response("r1", 1, "q1");
        assert_eq!(body["delivered"], json!(false));
        assert_eq!(body["delivery_mode"], json!("recorded"));
        let message = body["message"].as_str().unwrap();
        assert!(message.contains("`coding`"), "{message}");
        assert!(!message.contains("delivered to"), "{message}");
    }

    #[test]
    fn refused_retry_reports_both_failures() {
        let delivery = recorded(NotDeliveredReason::RetryRefused {
            resume_error: None,
            retry_error: "Attempts are limited to 1.".to_owned(),
        });
        assert!(!delivery.delivered());
        let message = delivery.message();
        assert!(message.contains("no live worker session"), "{message}");
        assert!(message.contains("Attempts are limited to 1."), "{message}");
    }
}
