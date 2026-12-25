//! Reasons a `needs_you` run can close without owner action.
//!
//! A run waits on the owner until someone acts on it. Work often ships by
//! another path first: a retained candidate lands in a different PR, the
//! tracker issue is closed, or a newer run replaces the attempt. These types
//! describe that evidence so the controller can close the run as history with
//! a reason that differs from an owner cancellation.

use crate::lessons::PR_REVIEW_TASK;
use serde_json::{json, Value};

/// The run's pull request reached a terminal state.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PrResolved {
    pub pr_url: String,
    /// `true` when merged; `false` when closed without merge.
    pub merged: bool,
    /// UTC timestamp of the merge or close, when GitHub reports one.
    pub at: Option<String>,
}

impl PrResolved {
    fn summary(&self) -> String {
        let verb = if self.merged { "merged" } else { "closed" };
        match &self.at {
            Some(at) => format!("Closed automatically: {} was {verb} at {at}.", self.pr_url),
            None => format!("Closed automatically: {} was {verb}.", self.pr_url),
        }
    }

    fn payload(&self) -> Value {
        json!({
            "reason": "pr_resolved",
            "pr_url": self.pr_url,
            "merged": self.merged,
            "at": self.at,
        })
    }
}

/// The tracker issue for the run's identifier is closed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IssueResolved {
    pub identifier: String,
    /// Tracker status, `done` or `cancelled`.
    pub status: String,
}

impl IssueResolved {
    /// Returns evidence only for a closed tracker status.
    pub fn from_status(identifier: &str, status: &str) -> Option<Self> {
        matches!(status, "done" | "cancelled").then(|| Self {
            identifier: identifier.to_owned(),
            status: status.to_owned(),
        })
    }

    fn summary(&self) -> String {
        format!(
            "Closed automatically: {} is {} in the tracker.",
            self.identifier, self.status
        )
    }

    fn payload(&self) -> Value {
        json!({
            "reason": "issue_resolved",
            "identifier": self.identifier,
            "status": self.status,
        })
    }
}

/// A newer run for the same work replaced this one.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Superseded {
    pub replacement_run_id: String,
    pub replacement_identifier: String,
    pub replacement_stage: String,
}

impl Superseded {
    fn summary(&self) -> String {
        format!(
            "Closed automatically: superseded by newer run {} ({}, {}).",
            self.replacement_identifier, self.replacement_run_id, self.replacement_stage
        )
    }

    fn payload(&self) -> Value {
        json!({
            "reason": "superseded",
            "replacement_run_id": self.replacement_run_id,
            "replacement_identifier": self.replacement_identifier,
            "replacement_stage": self.replacement_stage,
        })
    }
}

/// Evidence that a `needs_you` run no longer needs the owner.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum NeedsYouResolution {
    PrResolved(PrResolved),
    IssueResolved(IssueResolved),
    Superseded(Superseded),
}

impl NeedsYouResolution {
    /// Stage written to the run. `closed` is the existing history stage, so
    /// the closure is not counted as an owner cancellation or as delivery.
    pub const STAGE: &'static str = "closed";

    /// Human-readable run summary that names the evidence.
    pub fn summary(&self) -> String {
        match self {
            Self::PrResolved(r) => r.summary(),
            Self::IssueResolved(r) => r.summary(),
            Self::Superseded(r) => r.summary(),
        }
    }

    /// Thread event kind. `superseded` matches replacement retirement and
    /// always carries `replacement_run_id`; other evidence uses `resolved`.
    pub fn event_kind(&self) -> &'static str {
        match self {
            Self::Superseded(_) => "superseded",
            Self::PrResolved(_) | Self::IssueResolved(_) => "resolved",
        }
    }

    /// Short reason code for logs and metrics.
    pub fn reason(&self) -> &'static str {
        match self {
            Self::PrResolved(_) => "pr_resolved",
            Self::IssueResolved(_) => "issue_resolved",
            Self::Superseded(_) => "superseded",
        }
    }

    /// Structured evidence stored on the thread event.
    pub fn payload(&self) -> Value {
        match self {
            Self::PrResolved(r) => r.payload(),
            Self::IssueResolved(r) => r.payload(),
            Self::Superseded(r) => r.payload(),
        }
    }
}

/// Stages of a newer run that make an older `needs_you` run obsolete.
///
/// The newer run must hold a verified candidate, be publishing, or have
/// delivered. A run that is still queued or coding may yet fail, and a newer
/// run that is itself waiting on the owner may hold nothing better, so the
/// older retained candidate may still be the best evidence for the owner.
pub fn replaces_older_run(stage: &str) -> bool {
    matches!(
        stage,
        "ready"
            | "publish_queued"
            | "publishing"
            | "publication_retry"
            | "publication_attention"
            | "pr_open"
            | "merged"
            | "done"
    )
}

/// Whether a run is an ordinary implementation run. Feedback runs and PR
/// review runs share identifiers with other work, so they never replace or
/// get replaced by another run.
pub fn is_implementation_run(feedback_parent: Option<&str>, task_spec: Option<&str>) -> bool {
    feedback_parent.is_none()
        && crate::lessons::run_task_kind(task_spec).as_deref() != Some(PR_REVIEW_TASK)
}

/// Whether the run reviews someone else's PR rather than publishing its own.
pub fn is_pr_review_run(task_spec: Option<&str>) -> bool {
    crate::lessons::run_task_kind(task_spec).as_deref() == Some(PR_REVIEW_TASK)
}

/// Whether `identifier` has the shape of a tracker reference such as `LAB-418`.
///
/// Synthetic identifiers (`PA-1e5d2a3f`, `SKILLS-89c36843`) have a non-numeric
/// suffix and are not looked up in the tracker.
pub fn is_tracker_ref(identifier: &str) -> bool {
    let Some((project, number)) = identifier.split_once('-') else {
        return false;
    };
    !project.is_empty()
        && project
            .chars()
            .next()
            .is_some_and(|c| c.is_ascii_uppercase())
        && project
            .chars()
            .all(|c| c.is_ascii_uppercase() || c.is_ascii_digit())
        && !number.is_empty()
        && number.chars().all(|c| c.is_ascii_digit())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn summaries_name_the_evidence() {
        let pr = NeedsYouResolution::PrResolved(PrResolved {
            pr_url: "https://github.com/o/r/pull/7".into(),
            merged: true,
            at: Some("2026-12-25T19:16:45Z".into()),
        });
        assert_eq!(
            pr.summary(),
            "Closed automatically: https://github.com/o/r/pull/7 was merged at 2026-12-25T19:16:45Z."
        );
        assert_eq!(pr.event_kind(), "resolved");
        assert_eq!(pr.payload()["merged"], true);

        let closed = NeedsYouResolution::PrResolved(PrResolved {
            pr_url: "u".into(),
            merged: false,
            at: None,
        });
        assert_eq!(closed.summary(), "Closed automatically: u was closed.");

        let issue = NeedsYouResolution::IssueResolved(
            IssueResolved::from_status("LAB-418", "done").expect("done closes"),
        );
        assert_eq!(
            issue.summary(),
            "Closed automatically: LAB-418 is done in the tracker."
        );
        assert_eq!(issue.reason(), "issue_resolved");

        let sup = NeedsYouResolution::Superseded(Superseded {
            replacement_run_id: "run-2".into(),
            replacement_identifier: "LAB-435".into(),
            replacement_stage: "pr_open".into(),
        });
        assert_eq!(sup.event_kind(), "superseded");
        assert_eq!(sup.payload()["replacement_run_id"], "run-2");
        assert!(sup.summary().contains("LAB-435 (run-2, pr_open)"));
        assert!(!sup.summary().contains("Cancelled by owner"));
    }

    #[test]
    fn only_closed_tracker_statuses_resolve() {
        assert!(IssueResolved::from_status("LAB-1", "cancelled").is_some());
        for open in ["active", "todo", "backlog", "", "Done"] {
            assert!(
                IssueResolved::from_status("LAB-1", open).is_none(),
                "{open}"
            );
        }
    }

    #[test]
    fn only_newer_runs_with_a_result_replace() {
        for stage in [
            "failed",
            "cancelled",
            "closed",
            "interrupted",
            "queued",
            "coding",
            "checking",
            "needs_you",
        ] {
            assert!(!replaces_older_run(stage), "{stage}");
        }
        for stage in ["ready", "publishing", "pr_open", "merged", "done"] {
            assert!(replaces_older_run(stage), "{stage}");
        }
    }

    #[test]
    fn feedback_and_pr_review_runs_are_not_implementation_runs() {
        assert!(is_implementation_run(None, None));
        assert!(!is_implementation_run(Some("parent"), None));
        let review = json!({"inputs": {"kind": PR_REVIEW_TASK, "pr_url": "u"}}).to_string();
        assert!(!is_implementation_run(None, Some(&review)));
        assert!(is_pr_review_run(Some(&review)));
        assert!(!is_pr_review_run(None));
    }

    #[test]
    fn tracker_refs_need_a_numeric_suffix() {
        for good in ["LAB-418", "FCAST-71", "OUOSS-2", "A1-9"] {
            assert!(is_tracker_ref(good), "{good}");
        }
        for bad in [
            "PA-1e5d2a3f",
            "SKILLS-89c36843",
            "lab-418",
            "LAB-",
            "-418",
            "LAB",
            "1AB-4",
            "LAB-41-8",
        ] {
            assert!(!is_tracker_ref(bad), "{bad}");
        }
    }
}
