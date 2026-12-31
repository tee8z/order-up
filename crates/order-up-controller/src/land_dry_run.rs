//! Hosted Land Queue dry-run: a forge-write guard, not merge authority.
//!
//! [`DryRunGitHub`] wraps the real [`GitHub`] client when `land_dry_run = true`. Reads pass
//! through. Every forge write is suppressed and recorded in a [`DryRunLedger`]. `merge_pr`
//! runs the checks the forge would enforce (open PR, exact head, approval, no conflict,
//! not behind base, one landing at a time), records at most one simulated landing, and then
//! always returns an error so the Land Queue never records a merge that did not happen.
//!
//! Default off: nothing here is constructed unless the operator sets `land_dry_run`.

use std::collections::BTreeSet;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use order_up_adapters::error::{AdapterError, AdapterResult};
use order_up_adapters::github::{
    BranchPrMatch, CheckRunSummary, CiFailureReason, CommitChecksReport, CreateDraftPrRequest,
    FlakyTestMatch, GitHub, LandingPrInfo, OpenOrderUpPr, OwnerReviewSummary,
    PrBranchUpdateAccepted, PrBranchUpdateInfo, PrLifecycleReceipt, PrMergeMethod,
    PullRequestState, PullRequestView, RequiredCiReport,
};
use time::OffsetDateTime;

/// Prefix on the error returned for a successfully simulated landing. The Land Queue dequeues
/// the entry with `MERGE_FAILED: DRY_RUN_SIMULATED ...`; nothing was merged.
pub const DRY_RUN_SIMULATED: &str = "DRY_RUN_SIMULATED";

/// What the guard did with one forge operation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DryRunEvent {
    /// A write other than merge was suppressed.
    SuppressedWrite { op: &'static str, target: String },
    /// A merge passed every preflight; it would have been sent to the forge.
    SimulatedLanding {
        repository: String,
        number: u64,
        head: String,
        response_lost: bool,
    },
    /// A merge was refused before the would-be write.
    Refused {
        repository: String,
        number: u64,
        reason: RefusalReason,
    },
}

/// Why a simulated merge was refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RefusalReason {
    LockHeld,
    BudgetExhausted,
    NotOpen,
    StaleHead,
    StaleBase,
    MissingApproval,
}

/// Injectable fault, used by tests to exercise recovery. Not reachable from config.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum DryRunFault {
    #[default]
    None,
    /// After recording the would-be merge, behave as if the forge response never arrived.
    LostResponse,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DryRunOptions {
    /// Maximum simulated landings for the lifetime of the wrapper (default 1).
    pub max_simulated_landings: usize,
    pub fault: DryRunFault,
}

impl Default for DryRunOptions {
    fn default() -> Self {
        Self {
            max_simulated_landings: 1,
            fault: DryRunFault::None,
        }
    }
}

/// Append-only record of what the guard saw. Readable by tests and operators.
#[derive(Debug, Clone, Default)]
pub struct DryRunLedger {
    events: Arc<Mutex<Vec<DryRunEvent>>>,
    simulated_landings: Arc<AtomicUsize>,
}

impl DryRunLedger {
    fn push(&self, event: DryRunEvent) {
        tracing::info!(?event, "order-up land dry-run");
        let is_simulated_landing = matches!(event, DryRunEvent::SimulatedLanding { .. });
        let mut events = self.events.lock().unwrap_or_else(|e| e.into_inner());
        events.push(event);
        if is_simulated_landing {
            self.simulated_landings.fetch_add(1, Ordering::Release);
        }
    }

    pub fn events(&self) -> Vec<DryRunEvent> {
        self.events
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    pub fn simulated_landings(&self) -> usize {
        self.simulated_landings.load(Ordering::Acquire)
    }

    pub fn refusals(&self) -> Vec<RefusalReason> {
        self.events
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .filter_map(|e| match e {
                DryRunEvent::Refused { reason, .. } => Some(*reason),
                _ => None,
            })
            .collect()
    }
}

/// Per-repository landing lock held while a (simulated) merge is evaluated.
#[derive(Debug)]
pub struct LandingLockGuard {
    held: Arc<Mutex<BTreeSet<String>>>,
    repository: String,
}

impl Drop for LandingLockGuard {
    fn drop(&mut self) {
        self.held
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&self.repository);
    }
}

/// Read-through, write-suppressing GitHub client for hosted Land Queue dry-runs.
pub struct DryRunGitHub {
    inner: Arc<dyn GitHub>,
    options: DryRunOptions,
    ledger: DryRunLedger,
    locks: Arc<Mutex<BTreeSet<String>>>,
}

impl DryRunGitHub {
    pub fn new(inner: Arc<dyn GitHub>, options: DryRunOptions) -> Self {
        Self {
            inner,
            options,
            ledger: DryRunLedger::default(),
            locks: Arc::default(),
        }
    }

    pub fn ledger(&self) -> DryRunLedger {
        self.ledger.clone()
    }

    /// Take the repository landing lock, as a concurrent lander would hold it.
    pub fn try_hold_landing_lock(&self, repository: &str) -> Option<LandingLockGuard> {
        let key = repository.to_ascii_lowercase();
        let mut held = self.locks.lock().unwrap_or_else(|e| e.into_inner());
        held.insert(key.clone()).then(|| LandingLockGuard {
            held: Arc::clone(&self.locks),
            repository: key,
        })
    }

    fn suppress(&self, op: &'static str, target: String) {
        self.ledger
            .push(DryRunEvent::SuppressedWrite { op, target });
    }

    fn refuse(
        &self,
        repository: &str,
        number: u64,
        reason: RefusalReason,
        message: String,
    ) -> AdapterError {
        self.ledger.push(DryRunEvent::Refused {
            repository: repository.to_owned(),
            number,
            reason,
        });
        AdapterError::refused(None, format!("{DRY_RUN_SIMULATED}: refused: {message}"))
    }

    fn preflight(
        &self,
        repository: &str,
        number: u64,
        expected_head_sha: &str,
        info: &LandingPrInfo,
    ) -> Result<(), (RefusalReason, String)> {
        if info.state != PullRequestState::Open || info.is_draft {
            return Err((RefusalReason::NotOpen, "PR is not open and ready".into()));
        }
        if info.head_ref_oid != expected_head_sha {
            return Err((
                RefusalReason::StaleHead,
                format!(
                    "head moved: expected {expected_head_sha}, live {}",
                    info.head_ref_oid
                ),
            ));
        }
        if info.mergeable.eq_ignore_ascii_case("CONFLICTING")
            || info.merge_state_status.eq_ignore_ascii_case("BEHIND")
            || info.merge_state_status.eq_ignore_ascii_case("DIRTY")
        {
            return Err((
                RefusalReason::StaleBase,
                format!(
                    "base moved: mergeable={}, state={}",
                    info.mergeable, info.merge_state_status
                ),
            ));
        }
        if !info.review_decision.is_approved() {
            return Err((
                RefusalReason::MissingApproval,
                format!("review decision is {:?}", info.review_decision),
            ));
        }
        let _ = (repository, number);
        Ok(())
    }
}

#[async_trait]
impl GitHub for DryRunGitHub {
    fn is_read_only_for(&self, repository: &str) -> bool {
        self.inner.is_read_only_for(repository)
    }

    async fn view_pr(&self, url: &str) -> AdapterResult<PullRequestView> {
        self.inner.view_pr(url).await
    }

    async fn fetch_pr_lifecycle(
        &self,
        repository: &str,
        number: u64,
        observed_at: OffsetDateTime,
    ) -> AdapterResult<PrLifecycleReceipt> {
        self.inner
            .fetch_pr_lifecycle(repository, number, observed_at)
            .await
    }

    async fn find_branch_pr(
        &self,
        repository: &str,
        base_ref: &str,
        branch: &str,
        head: &str,
    ) -> AdapterResult<Option<BranchPrMatch>> {
        self.inner
            .find_branch_pr(repository, base_ref, branch, head)
            .await
    }

    async fn list_open_order_up_prs(&self, repository: &str) -> AdapterResult<Vec<OpenOrderUpPr>> {
        self.inner.list_open_order_up_prs(repository).await
    }

    async fn create_draft_pr(&self, req: &CreateDraftPrRequest) -> AdapterResult<String> {
        self.suppress("create_draft_pr", req.repository.clone());
        Err(AdapterError::refused(
            None,
            format!("{DRY_RUN_SIMULATED}: PR creation is not allowed in dry-run"),
        ))
    }

    async fn set_commit_status(
        &self,
        repository: &str,
        head: &str,
        _state: &str,
        _context: &str,
        _description: &str,
    ) -> AdapterResult<()> {
        self.suppress("set_commit_status", format!("{repository}@{head}"));
        Ok(())
    }

    async fn required_ci_checks(
        &self,
        repository: &str,
        number: u64,
        head: &str,
    ) -> AdapterResult<RequiredCiReport> {
        self.inner
            .required_ci_checks(repository, number, head)
            .await
    }

    async fn diagnose_ci_failure(
        &self,
        repository: &str,
        head: &str,
        check: &CheckRunSummary,
    ) -> AdapterResult<Option<CiFailureReason>> {
        self.inner
            .diagnose_ci_failure(repository, head, check)
            .await
    }

    async fn owner_reviews(
        &self,
        repository: &str,
        number: u64,
        head: &str,
        owner: &str,
    ) -> AdapterResult<OwnerReviewSummary> {
        self.inner
            .owner_reviews(repository, number, head, owner)
            .await
    }

    async fn external_pr_feedback(
        &self,
        repository: &str,
        number: u64,
        head: &str,
        trusted_logins: &[String],
    ) -> AdapterResult<order_up_adapters::github::ExternalPrFeedbackSnapshot> {
        self.inner
            .external_pr_feedback(repository, number, head, trusted_logins)
            .await
    }

    async fn investigate_flaky_rerun(
        &self,
        repository: &str,
        head: &str,
        check: &CheckRunSummary,
    ) -> AdapterResult<Vec<FlakyTestMatch>> {
        self.inner
            .investigate_flaky_rerun(repository, head, check)
            .await
    }

    async fn inspect_pr_for_landing(
        &self,
        repository: &str,
        number: u64,
    ) -> AdapterResult<LandingPrInfo> {
        self.inner.inspect_pr_for_landing(repository, number).await
    }

    async fn merge_pr(
        &self,
        repository: &str,
        number: u64,
        expected_head_sha: &str,
        _method: PrMergeMethod,
        _commit_body: Option<&str>,
    ) -> AdapterResult<()> {
        let Some(_lock) = self.try_hold_landing_lock(repository) else {
            return Err(self.refuse(
                repository,
                number,
                RefusalReason::LockHeld,
                "another landing holds the repository lock".into(),
            ));
        };
        if self.ledger.simulated_landings() >= self.options.max_simulated_landings {
            return Err(self.refuse(
                repository,
                number,
                RefusalReason::BudgetExhausted,
                "simulated landing budget is spent".into(),
            ));
        }
        let info = self
            .inner
            .inspect_pr_for_landing(repository, number)
            .await?;
        if let Err((reason, message)) = self.preflight(repository, number, expected_head_sha, &info)
        {
            return Err(self.refuse(repository, number, reason, message));
        }
        let response_lost = self.options.fault == DryRunFault::LostResponse;
        self.ledger.push(DryRunEvent::SimulatedLanding {
            repository: repository.to_owned(),
            number,
            head: expected_head_sha.to_owned(),
            response_lost,
        });
        if response_lost {
            return Err(AdapterError::unavailable(format!(
                "{DRY_RUN_SIMULATED}: simulated lost response after merge request"
            )));
        }
        Err(AdapterError::refused(
            None,
            format!("{DRY_RUN_SIMULATED}: merge of {repository}#{number} at {expected_head_sha} would have been sent; nothing was merged"),
        ))
    }

    async fn open_pr_for_head_branch(
        &self,
        repository: &str,
        branch: &str,
    ) -> AdapterResult<Option<u64>> {
        self.inner.open_pr_for_head_branch(repository, branch).await
    }

    async fn update_pr_base(
        &self,
        repository: &str,
        number: u64,
        _base: &str,
    ) -> AdapterResult<()> {
        self.suppress("update_pr_base", format!("{repository}#{number}"));
        Err(AdapterError::refused(
            None,
            format!("{DRY_RUN_SIMULATED}: retargeting is not allowed in dry-run"),
        ))
    }

    async fn mark_pr_ready(
        &self,
        repository: &str,
        number: u64,
        _expected_head_sha: &str,
    ) -> AdapterResult<()> {
        self.suppress("mark_pr_ready", format!("{repository}#{number}"));
        Err(AdapterError::refused(
            None,
            format!("{DRY_RUN_SIMULATED}: marking PR ready is not allowed in dry-run"),
        ))
    }

    async fn inspect_pr_for_close(
        &self,
        repository: &str,
        number: u64,
    ) -> AdapterResult<PrBranchUpdateInfo> {
        self.inner.inspect_pr_for_close(repository, number).await
    }

    async fn close_pr(&self, repository: &str, number: u64) -> AdapterResult<()> {
        self.suppress("close_pr", format!("{repository}#{number}"));
        Err(AdapterError::refused(
            None,
            format!("{DRY_RUN_SIMULATED}: closing a PR is not allowed in dry-run"),
        ))
    }

    async fn inspect_pr_for_branch_update(
        &self,
        repository: &str,
        number: u64,
    ) -> AdapterResult<PrBranchUpdateInfo> {
        self.inner
            .inspect_pr_for_branch_update(repository, number)
            .await
    }

    async fn update_pr_branch(
        &self,
        repository: &str,
        number: u64,
        expected_head_sha: &str,
    ) -> AdapterResult<PrBranchUpdateAccepted> {
        self.suppress(
            "update_pr_branch",
            format!("{repository}#{number}@{expected_head_sha}"),
        );
        Err(AdapterError::refused(
            None,
            format!("{DRY_RUN_SIMULATED}: updating PR branch is not allowed in dry-run"),
        ))
    }

    async fn update_pr_body(
        &self,
        repository: &str,
        number: u64,
        _body: &str,
    ) -> AdapterResult<()> {
        self.suppress("update_pr_body", format!("{repository}#{number}"));
        Ok(())
    }

    async fn comment_pr(&self, repository: &str, number: u64, _body: &str) -> AdapterResult<()> {
        self.suppress("comment_pr", format!("{repository}#{number}"));
        Ok(())
    }

    async fn commit_checks(
        &self,
        repository: &str,
        head: &str,
    ) -> AdapterResult<CommitChecksReport> {
        self.inner.commit_checks(repository, head).await
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use order_up_adapters::github::{LandingChecksSummary, LandingReviewDecision};

    use super::*;

    const HEAD: &str = "aaaaaaaa";

    /// Counts every write that reaches the real forge; dry-run must keep it at zero.
    #[derive(Default)]
    struct FakeForge {
        pr: Mutex<Option<LandingPrInfo>>,
        writes: AtomicUsize,
    }

    impl FakeForge {
        fn with(pr: LandingPrInfo) -> Arc<Self> {
            Arc::new(Self {
                pr: Mutex::new(Some(pr)),
                writes: AtomicUsize::new(0),
            })
        }
        fn set(&self, f: impl FnOnce(&mut LandingPrInfo)) {
            f(self.pr.lock().unwrap().as_mut().unwrap());
        }
    }

    fn approved_pr() -> LandingPrInfo {
        LandingPrInfo {
            url: "https://github.com/example/demo/pull/7".into(),
            number: 7,
            state: PullRequestState::Open,
            is_draft: false,
            is_cross_repository: Some(false),
            head_ref_name: "feat/x".into(),
            base_ref_name: "main".into(),
            head_ref_oid: HEAD.into(),
            mergeable: "MERGEABLE".into(),
            merge_state_status: "CLEAN".into(),
            review_decision: LandingReviewDecision::Approved,
            checks: LandingChecksSummary::default(),
            changed_files: Some(1),
            additions: Some(10),
            deletions: Some(2),
            files: vec!["src/lib.rs".into()],
            files_truncated: false,
            all_commits_signed: Some(true),
            unresolved_review_threads: Some(0),
            squash_commit_body: None,
        }
    }

    #[async_trait]
    impl GitHub for FakeForge {
        async fn inspect_pr_for_close(
            &self,
            repository: &str,
            number: u64,
        ) -> AdapterResult<PrBranchUpdateInfo> {
            Err(AdapterError::unavailable(format!(
                "inspection of {repository}#{number}"
            )))
        }

        async fn close_pr(&self, _: &str, _: u64) -> AdapterResult<()> {
            self.writes.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }

        async fn view_pr(&self, _: &str) -> AdapterResult<PullRequestView> {
            unimplemented!()
        }
        async fn fetch_pr_lifecycle(
            &self,
            _: &str,
            _: u64,
            _: OffsetDateTime,
        ) -> AdapterResult<PrLifecycleReceipt> {
            unimplemented!()
        }
        async fn find_branch_pr(
            &self,
            _: &str,
            _: &str,
            _: &str,
            _: &str,
        ) -> AdapterResult<Option<BranchPrMatch>> {
            unimplemented!()
        }
        async fn list_open_order_up_prs(&self, _: &str) -> AdapterResult<Vec<OpenOrderUpPr>> {
            unimplemented!()
        }
        async fn create_draft_pr(&self, _: &CreateDraftPrRequest) -> AdapterResult<String> {
            self.writes.fetch_add(1, Ordering::SeqCst);
            Ok(String::new())
        }
        async fn set_commit_status(
            &self,
            _: &str,
            _: &str,
            _: &str,
            _: &str,
            _: &str,
        ) -> AdapterResult<()> {
            self.writes.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
        async fn required_ci_checks(
            &self,
            _: &str,
            _: u64,
            _: &str,
        ) -> AdapterResult<RequiredCiReport> {
            unimplemented!()
        }
        async fn diagnose_ci_failure(
            &self,
            _: &str,
            _: &str,
            _: &CheckRunSummary,
        ) -> AdapterResult<Option<CiFailureReason>> {
            unimplemented!()
        }
        async fn owner_reviews(
            &self,
            _: &str,
            _: u64,
            _: &str,
            _: &str,
        ) -> AdapterResult<OwnerReviewSummary> {
            unimplemented!()
        }
        async fn external_pr_feedback(
            &self,
            repository: &str,
            number: u64,
            head: &str,
            _: &[String],
        ) -> AdapterResult<order_up_adapters::github::ExternalPrFeedbackSnapshot> {
            order_up_adapters::github::ExternalPrFeedbackSnapshot::new(
                repository,
                number,
                head,
                Vec::new(),
                0,
            )
        }
        async fn investigate_flaky_rerun(
            &self,
            _: &str,
            _: &str,
            _: &CheckRunSummary,
        ) -> AdapterResult<Vec<FlakyTestMatch>> {
            unimplemented!()
        }
        async fn inspect_pr_for_landing(&self, _: &str, _: u64) -> AdapterResult<LandingPrInfo> {
            Ok(self.pr.lock().unwrap().clone().unwrap())
        }
        async fn merge_pr(
            &self,
            _: &str,
            _: u64,
            _: &str,
            _: PrMergeMethod,
            _: Option<&str>,
        ) -> AdapterResult<()> {
            self.writes.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
        async fn mark_pr_ready(&self, _: &str, _: u64, _: &str) -> AdapterResult<()> {
            self.writes.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
        async fn update_pr_body(&self, _: &str, _: u64, _: &str) -> AdapterResult<()> {
            self.writes.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
        async fn comment_pr(&self, _: &str, _: u64, _: &str) -> AdapterResult<()> {
            self.writes.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
    }

    fn guard(forge: &Arc<FakeForge>, options: DryRunOptions) -> DryRunGitHub {
        DryRunGitHub::new(forge.clone(), options)
    }

    async fn merge(g: &DryRunGitHub, head: &str) -> AdapterResult<()> {
        g.merge_pr("example/demo", 7, head, PrMergeMethod::Squash, None)
            .await
    }

    fn assert_refused(r: AdapterResult<()>, g: &DryRunGitHub, reason: RefusalReason) {
        let err = r.expect_err("must refuse");
        assert!(err.to_string().contains(DRY_RUN_SIMULATED), "{err}");
        assert_eq!(g.ledger().refusals(), vec![reason]);
        assert_eq!(g.ledger().simulated_landings(), 0);
    }

    #[tokio::test]
    async fn approved_current_pr_simulates_one_landing_and_writes_nothing() {
        let forge = FakeForge::with(approved_pr());
        let g = guard(&forge, DryRunOptions::default());
        let err = merge(&g, HEAD).await.expect_err("dry-run never succeeds");
        assert!(err.to_string().contains("nothing was merged"), "{err}");
        assert_eq!(g.ledger().simulated_landings(), 1);
        assert_eq!(forge.writes.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn at_most_one_landing_is_simulated() {
        let forge = FakeForge::with(approved_pr());
        let g = guard(&forge, DryRunOptions::default());
        let _ = merge(&g, HEAD).await;
        let second = merge(&g, HEAD).await;
        assert!(second.is_err());
        assert_eq!(g.ledger().simulated_landings(), 1);
        assert_eq!(g.ledger().refusals(), vec![RefusalReason::BudgetExhausted]);
        assert_eq!(forge.writes.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn stale_head_is_refused() {
        let forge = FakeForge::with(approved_pr());
        forge.set(|p| p.head_ref_oid = "bbbbbbbb".into());
        let g = guard(&forge, DryRunOptions::default());
        assert_refused(merge(&g, HEAD).await, &g, RefusalReason::StaleHead);
        assert_eq!(forge.writes.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn stale_base_is_refused() {
        for (mergeable, state) in [("CONFLICTING", "DIRTY"), ("MERGEABLE", "BEHIND")] {
            let forge = FakeForge::with(approved_pr());
            forge.set(|p| {
                p.mergeable = mergeable.into();
                p.merge_state_status = state.into();
            });
            let g = guard(&forge, DryRunOptions::default());
            assert_refused(merge(&g, HEAD).await, &g, RefusalReason::StaleBase);
            assert_eq!(forge.writes.load(Ordering::SeqCst), 0);
        }
    }

    #[tokio::test]
    async fn missing_withdrawn_or_invalid_approval_is_refused() {
        for decision in [
            LandingReviewDecision::NoneRequired,
            LandingReviewDecision::ReviewRequired,
            LandingReviewDecision::ChangesRequested,
            LandingReviewDecision::Invalid,
        ] {
            let forge = FakeForge::with(approved_pr());
            forge.set(|p| p.review_decision = decision);
            let g = guard(&forge, DryRunOptions::default());
            assert_refused(merge(&g, HEAD).await, &g, RefusalReason::MissingApproval);
            assert_eq!(forge.writes.load(Ordering::SeqCst), 0);
        }
    }

    #[tokio::test]
    async fn closed_or_draft_pr_is_refused() {
        let forge = FakeForge::with(approved_pr());
        forge.set(|p| p.is_draft = true);
        let g = guard(&forge, DryRunOptions::default());
        assert_refused(merge(&g, HEAD).await, &g, RefusalReason::NotOpen);
    }

    #[tokio::test]
    async fn lock_contention_refuses_then_clears_when_released() {
        let forge = FakeForge::with(approved_pr());
        let g = guard(&forge, DryRunOptions::default());
        let held = g
            .try_hold_landing_lock("Example/Demo")
            .expect("first holder");
        assert!(g.try_hold_landing_lock("example/demo").is_none());
        assert_refused(merge(&g, HEAD).await, &g, RefusalReason::LockHeld);
        // Refusal must not consume the landing budget.
        drop(held);
        let err = merge(&g, HEAD).await.expect_err("dry-run never succeeds");
        assert!(err.to_string().contains("nothing was merged"), "{err}");
        assert_eq!(g.ledger().simulated_landings(), 1);
        assert_eq!(forge.writes.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn lost_response_is_retryable_after_recording_the_would_be_write() {
        let forge = FakeForge::with(approved_pr());
        let g = guard(
            &forge,
            DryRunOptions {
                fault: DryRunFault::LostResponse,
                ..DryRunOptions::default()
            },
        );
        let err = merge(&g, HEAD).await.expect_err("response lost");
        assert!(err.is_retryable(), "{err}");
        assert!(matches!(
            g.ledger().events().as_slice(),
            [DryRunEvent::SimulatedLanding {
                response_lost: true,
                ..
            }]
        ));
        assert_eq!(forge.writes.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn restart_resets_the_in_memory_budget_but_never_writes() {
        let forge = FakeForge::with(approved_pr());
        let before = guard(&forge, DryRunOptions::default());
        let _ = merge(&before, HEAD).await;
        drop(before);
        // A restarted controller builds a fresh guard: one more simulated landing is
        // allowed, the PR on the forge is untouched, and the lock is not left held.
        let after = guard(&forge, DryRunOptions::default());
        assert!(after.try_hold_landing_lock("example/demo").is_some());
        let _ = merge(&after, HEAD).await;
        assert_eq!(after.ledger().simulated_landings(), 1);
        assert_eq!(forge.writes.load(Ordering::SeqCst), 0);
        assert_eq!(
            forge.pr.lock().unwrap().as_ref().unwrap().state,
            PullRequestState::Open
        );
    }

    #[tokio::test]
    async fn dry_run_passes_through_close_inspection_and_records_only_the_suppressed_write() {
        let forge = FakeForge::with(approved_pr());
        let g = guard(&forge, DryRunOptions::default());
        let read = g.inspect_pr_for_close("example/demo", 7).await.unwrap_err();
        assert!(read.to_string().contains("inspection of example/demo#7"));
        let write = g.close_pr("example/demo", 7).await.unwrap_err();
        assert!(write.to_string().contains(DRY_RUN_SIMULATED));
        assert_eq!(
            g.ledger().events(),
            vec![DryRunEvent::SuppressedWrite {
                op: "close_pr",
                target: "example/demo#7".into(),
            }]
        );
        assert_eq!(forge.writes.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn other_writes_are_suppressed_and_recorded() {
        let forge = FakeForge::with(approved_pr());
        let g = guard(&forge, DryRunOptions::default());
        g.set_commit_status("example/demo", HEAD, "success", "ctx", "d")
            .await
            .unwrap();
        g.comment_pr("example/demo", 7, "hi").await.unwrap();
        assert!(g.update_pr_base("example/demo", 7, "main").await.is_err());
        assert!(g.update_pr_branch("example/demo", 7, HEAD).await.is_err());
        let ops: Vec<_> = g
            .ledger()
            .events()
            .into_iter()
            .filter_map(|e| match e {
                DryRunEvent::SuppressedWrite { op, .. } => Some(op),
                _ => None,
            })
            .collect();
        assert_eq!(
            ops,
            [
                "set_commit_status",
                "comment_pr",
                "update_pr_base",
                "update_pr_branch"
            ]
        );
        assert_eq!(forge.writes.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn ledger_recovers_from_poison_and_tracks_atomic_simulated_landings() {
        let forge = FakeForge::with(approved_pr());
        let g = guard(&forge, DryRunOptions::default());
        let ledger = g.ledger();
        let poisoned_events = Arc::clone(&ledger.events);
        let _ = std::thread::spawn(move || {
            let _guard = poisoned_events.lock().unwrap();
            panic!("poison ledger");
        })
        .join();
        let poisoned_locks = Arc::clone(&g.locks);
        let _ = std::thread::spawn(move || {
            let _guard = poisoned_locks.lock().unwrap();
            panic!("poison locks");
        })
        .join();

        ledger.push(DryRunEvent::SimulatedLanding {
            repository: "example/demo".into(),
            number: 7,
            head: HEAD.into(),
            response_lost: false,
        });
        assert_eq!(ledger.simulated_landings(), 1);
        assert_eq!(ledger.events().len(), 1);
        assert!(ledger.refusals().is_empty());

        let hold = g
            .try_hold_landing_lock("example/demo")
            .expect("poisoned lock map must recover");
        assert!(g.try_hold_landing_lock("example/demo").is_none());
        drop(hold);
        assert!(g.try_hold_landing_lock("example/demo").is_some());
    }
}
