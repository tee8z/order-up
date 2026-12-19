//! Domain-agnostic unthrottled parallel fan-out runner with early-promotion
//! sibling cancellation and bounded async teardown.
//!
//! This runner intentionally imposes **no** artificial semaphores, batching, or
//! arbitrary `max_concurrency` caps. All submitted units are spawned onto a
//! [`tokio::task::JoinSet`] immediately; real host and provider capacity is
//! enforced externally by `lab-gate`, Kubernetes `CapacityView`, and provider
//! cooldowns.

use std::future::Future;
use std::time::{Duration, Instant};

use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;

/// Default grace period given to sibling tasks to finish best-effort async
/// teardown (such as stopping remote Paseo agents) after cancellation.
pub const DEFAULT_TEARDOWN_GRACE: Duration = Duration::from_secs(5);

/// Decision returned by the completion callback after each completed unit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FanoutControl {
    /// Keep waiting for remaining in-flight units to finish.
    Continue,
    /// Stop waiting, cancel all remaining siblings, drain their async cleanup
    /// up to `teardown_grace`, and return immediately with the pre-promotion
    /// completions.
    PromoteEarly,
}

/// Outcome returned by a single unit future.
///
/// Returning [`UnitOutcome::Cancelled`] lets a unit perform async teardown
/// when its sibling cancellation token fires without polluting
/// [`FanoutOutcome::completed`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum UnitOutcome<O> {
    Completed(O),
    Cancelled,
}

impl<O> UnitOutcome<O> {
    pub fn is_completed(&self) -> bool {
        matches!(self, Self::Completed(_))
    }

    pub fn is_cancelled(&self) -> bool {
        matches!(self, Self::Cancelled)
    }

    pub fn into_option(self) -> Option<O> {
        match self {
            Self::Completed(output) => Some(output),
            Self::Cancelled => None,
        }
    }
}

/// One independent unit of work submitted to [`run_fanout`] or
/// [`run_fanout_with_control`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FanoutUnit<I> {
    pub index: usize,
    pub key: String,
    pub input: I,
}

impl<I> FanoutUnit<I> {
    pub fn new(index: usize, key: impl Into<String>, input: I) -> Self {
        Self {
            index,
            key: key.into(),
            input,
        }
    }
}

/// Result produced by a single completed fan-out unit.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FanoutResult<O> {
    pub index: usize,
    pub key: String,
    pub elapsed_ms: u128,
    pub output: O,
}

/// Aggregated outcome of a fan-out run.
///
/// - `completed` is always sorted by [`FanoutResult::index`] ascending.
/// - `cancelled_keys` is always sorted by original [`FanoutUnit::index`]
///   ascending and contains the key of every unit that did not produce a
///   [`UnitOutcome::Completed`] result before early promotion or cancellation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FanoutOutcome<O> {
    pub completed: Vec<FanoutResult<O>>,
    pub promoted_early: bool,
    pub cancelled_keys: Vec<String>,
}

/// Spawns all `units` concurrently with no throttling and waits for every unit
/// to finish (or for `cancel` to fire, draining teardown up to
/// [`DEFAULT_TEARDOWN_GRACE`]).
pub async fn run_fanout<I, O, F, Fut>(
    units: Vec<FanoutUnit<I>>,
    cancel: CancellationToken,
    run_unit: F,
) -> FanoutOutcome<O>
where
    O: Send + 'static,
    F: FnMut(FanoutUnit<I>, CancellationToken) -> Fut,
    Fut: Future<Output = UnitOutcome<O>> + Send + 'static,
{
    run_fanout_with_control(units, cancel, DEFAULT_TEARDOWN_GRACE, run_unit, |_| {
        FanoutControl::Continue
    })
    .await
}

/// Spawns all `units` concurrently onto a [`JoinSet`] with a shared child
/// cancellation token and invokes `on_complete` after each completed unit.
///
/// - If `on_complete` returns [`FanoutControl::PromoteEarly`], `promoted_early`
///   is set to `true`, all remaining siblings are signalled via their child
///   [`CancellationToken`], remaining tasks are drained up to `teardown_grace`
///   for async cleanup, and any still-running tasks are aborted.
/// - If the parent `cancel` token fires, siblings are signalled, drained up to
///   `teardown_grace`, and aborted.
/// - Returned `completed` results and `cancelled_keys` are deterministically
///   ordered by original `unit.index` ascending.
pub async fn run_fanout_with_control<I, O, F, Fut, C>(
    units: Vec<FanoutUnit<I>>,
    cancel: CancellationToken,
    teardown_grace: Duration,
    mut run_unit: F,
    mut on_complete: C,
) -> FanoutOutcome<O>
where
    O: Send + 'static,
    F: FnMut(FanoutUnit<I>, CancellationToken) -> Fut,
    Fut: Future<Output = UnitOutcome<O>> + Send + 'static,
    C: FnMut(&[FanoutResult<O>]) -> FanoutControl,
{
    if units.is_empty() {
        return FanoutOutcome {
            completed: Vec::new(),
            promoted_early: false,
            cancelled_keys: Vec::new(),
        };
    }

    let unit_meta: Vec<(usize, String)> = units
        .iter()
        .map(|unit| (unit.index, unit.key.clone()))
        .collect();

    if cancel.is_cancelled() {
        let mut indexed: Vec<(usize, usize, String)> = unit_meta
            .into_iter()
            .enumerate()
            .map(|(slot, (index, key))| (index, slot, key))
            .collect();
        indexed.sort_by_key(|(index, slot, _)| (*index, *slot));
        return FanoutOutcome {
            completed: Vec::new(),
            promoted_early: false,
            cancelled_keys: indexed.into_iter().map(|(_, _, key)| key).collect(),
        };
    }

    let sibling_cancel = cancel.child_token();
    let mut join_set = JoinSet::new();

    for (slot, unit) in units.into_iter().enumerate() {
        let index = unit.index;
        let key = unit.key.clone();
        let unit_cancel = sibling_cancel.child_token();
        let fut = run_unit(unit, unit_cancel);
        join_set.spawn(async move {
            let started = Instant::now();
            let outcome = fut.await;
            let elapsed_ms = started.elapsed().as_millis();
            (slot, index, key, elapsed_ms, outcome)
        });
    }

    let mut completed_slots = vec![false; unit_meta.len()];
    let mut completed: Vec<FanoutResult<O>> = Vec::with_capacity(unit_meta.len());
    let mut promoted_early = false;

    loop {
        tokio::select! {
            biased;
            _ = cancel.cancelled() => {
                sibling_cancel.cancel();
                drain_with_grace(&mut join_set, teardown_grace).await;
                break;
            }
            maybe_res = join_set.join_next() => {
                let Some(join_res) = maybe_res else {
                    break;
                };
                match join_res {
                    Ok((slot, index, key, elapsed_ms, UnitOutcome::Completed(output))) => {
                        completed_slots[slot] = true;
                        completed.push(FanoutResult {
                            index,
                            key,
                            elapsed_ms,
                            output,
                        });
                        if on_complete(&completed) == FanoutControl::PromoteEarly {
                            promoted_early = true;
                            sibling_cancel.cancel();
                            drain_with_grace(&mut join_set, teardown_grace).await;
                            break;
                        }
                    }
                    Ok((_slot, _index, _key, _elapsed_ms, UnitOutcome::Cancelled)) => {}
                    Err(join_err) => {
                        if join_err.is_panic() {
                            tracing::warn!(
                                task_id = %join_err.id(),
                                "fanout unit task panicked: {join_err}"
                            );
                        }
                    }
                }
            }
        }
    }

    completed.sort_by_key(|res| res.index);

    let mut cancelled: Vec<(usize, usize, String)> = unit_meta
        .into_iter()
        .enumerate()
        .filter(|(slot, _)| !completed_slots[*slot])
        .map(|(slot, (index, key))| (index, slot, key))
        .collect();
    cancelled.sort_by_key(|(index, slot, _)| (*index, *slot));

    FanoutOutcome {
        completed,
        promoted_early,
        cancelled_keys: cancelled.into_iter().map(|(_, _, key)| key).collect(),
    }
}

async fn drain_with_grace<T: 'static>(join_set: &mut JoinSet<T>, grace: Duration) {
    if join_set.is_empty() {
        return;
    }

    if !grace.is_zero() {
        let _ = tokio::time::timeout(grace, async {
            while let Some(res) = join_set.join_next().await {
                if let Err(err) = res {
                    if err.is_panic() {
                        tracing::warn!(
                            task_id = %err.id(),
                            "fanout unit task panicked during teardown: {err}"
                        );
                    }
                }
            }
        })
        .await;
    }

    if !join_set.is_empty() {
        join_set.abort_all();
        while join_set.join_next().await.is_some() {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    };
    use tokio::sync::{oneshot, Barrier, Mutex};

    #[tokio::test]
    async fn spawns_all_units_concurrently_without_throttling() {
        const COUNT: usize = 12;
        let barrier = Arc::new(Barrier::new(COUNT));
        let active = Arc::new(AtomicUsize::new(0));
        let peak = Arc::new(AtomicUsize::new(0));

        let units: Vec<FanoutUnit<usize>> = (0..COUNT)
            .map(|i| FanoutUnit::new(i, format!("unit-{i}"), i))
            .collect();

        let outcome = run_fanout(units, CancellationToken::new(), |unit, _cancel| {
            let barrier = Arc::clone(&barrier);
            let active = Arc::clone(&active);
            let peak = Arc::clone(&peak);
            async move {
                let now = active.fetch_add(1, Ordering::SeqCst) + 1;
                peak.fetch_max(now, Ordering::SeqCst);
                // Would deadlock if any artificial concurrency cap < COUNT existed.
                barrier.wait().await;
                active.fetch_sub(1, Ordering::SeqCst);
                UnitOutcome::Completed(unit.input * 10)
            }
        })
        .await;

        assert!(!outcome.promoted_early);
        assert!(outcome.cancelled_keys.is_empty());
        assert_eq!(peak.load(Ordering::SeqCst), COUNT);
        assert_eq!(outcome.completed.len(), COUNT);
        let outputs: Vec<usize> = outcome.completed.iter().map(|r| r.output).collect();
        let expected: Vec<usize> = (0..COUNT).map(|i| i * 10).collect();
        assert_eq!(outputs, expected);
    }

    #[tokio::test]
    async fn sorts_completed_results_deterministically_by_index() {
        let (tx0, rx0) = oneshot::channel::<()>();
        let (tx1, rx1) = oneshot::channel::<()>();
        let (tx2, rx2) = oneshot::channel::<()>();

        let units: Vec<FanoutUnit<oneshot::Receiver<()>>> = [rx0, rx1, rx2]
            .into_iter()
            .enumerate()
            .map(|(i, rx)| FanoutUnit::new(i, format!("role-{i}"), rx))
            .collect();

        // Release unit 2 immediately, then release unit 1 only after unit 2 completes,
        // and unit 0 only after unit 1 completes, guaranteeing reversed completion order.
        let _ = tx2.send(());
        let mut next_triggers: Vec<Option<oneshot::Sender<()>>> = vec![Some(tx0), Some(tx1)];
        let mut observed_order = Vec::new();

        let outcome = run_fanout_with_control(
            units,
            CancellationToken::new(),
            Duration::from_millis(200),
            |unit, _cancel| async move {
                let _ = unit.input.await;
                UnitOutcome::Completed(format!("done-{}", unit.index))
            },
            |completed_so_far| {
                let last_idx = completed_so_far.last().expect("at least one result").index;
                observed_order.push(last_idx);
                if last_idx == 2 {
                    if let Some(tx) = next_triggers[1].take() {
                        let _ = tx.send(());
                    }
                } else if last_idx == 1 {
                    if let Some(tx) = next_triggers[0].take() {
                        let _ = tx.send(());
                    }
                }
                FanoutControl::Continue
            },
        )
        .await;

        assert_eq!(observed_order, vec![2, 1, 0]);
        assert!(!outcome.promoted_early);
        assert!(outcome.cancelled_keys.is_empty());
        let indices: Vec<usize> = outcome.completed.iter().map(|r| r.index).collect();
        assert_eq!(indices, vec![0, 1, 2]);
        let keys: Vec<&str> = outcome.completed.iter().map(|r| r.key.as_str()).collect();
        assert_eq!(keys, vec!["role-0", "role-1", "role-2"]);
        let outputs: Vec<&str> = outcome
            .completed
            .iter()
            .map(|r| r.output.as_str())
            .collect();
        assert_eq!(outputs, vec!["done-0", "done-1", "done-2"]);
    }

    #[tokio::test]
    async fn promote_early_cancels_siblings_and_waits_for_async_teardown() {
        let started_barrier = Arc::new(Barrier::new(3));
        let cleaned_up = Arc::new(Mutex::new(Vec::<String>::new()));

        let units = vec![
            FanoutUnit::new(0, "primary", false),
            FanoutUnit::new(1, "second", true),
            FanoutUnit::new(2, "specialist:security", false),
        ];

        let outcome = run_fanout_with_control(
            units,
            CancellationToken::new(),
            Duration::from_secs(2),
            |unit, sibling_cancel| {
                let started_barrier = Arc::clone(&started_barrier);
                let cleaned_up = Arc::clone(&cleaned_up);
                async move {
                    // Prove all 3 units overlap before unit 1 triggers early promotion.
                    started_barrier.wait().await;
                    if unit.input {
                        return UnitOutcome::Completed("escalate");
                    }

                    sibling_cancel.cancelled().await;
                    // Simulate async Paseo `stop_agent` cleanup inside grace window.
                    tokio::time::sleep(Duration::from_millis(25)).await;
                    cleaned_up.lock().await.push(unit.key);
                    UnitOutcome::Cancelled
                }
            },
            |completed| {
                if completed.iter().any(|r| r.output == "escalate") {
                    FanoutControl::PromoteEarly
                } else {
                    FanoutControl::Continue
                }
            },
        )
        .await;

        assert!(outcome.promoted_early);
        assert_eq!(outcome.completed.len(), 1);
        assert_eq!(outcome.completed[0].index, 1);
        assert_eq!(outcome.completed[0].key, "second");
        assert_eq!(outcome.completed[0].output, "escalate");
        assert_eq!(
            outcome.cancelled_keys,
            vec!["primary".to_owned(), "specialist:security".to_owned()]
        );

        let mut cleaned = cleaned_up.lock().await.clone();
        cleaned.sort();
        assert_eq!(
            cleaned,
            vec!["primary".to_owned(), "specialist:security".to_owned()]
        );
    }

    #[tokio::test]
    async fn parent_cancellation_cancels_all_units_and_runs_cleanup_hooks() {
        let parent_cancel = CancellationToken::new();
        let started_barrier = Arc::new(Barrier::new(4)); // 3 units + test driver
        let cleaned_up = Arc::new(Mutex::new(Vec::<String>::new()));

        let units = vec![
            FanoutUnit::new(0, "shard-0", ()),
            FanoutUnit::new(1, "shard-1", ()),
            FanoutUnit::new(2, "shard-2", ()),
        ];

        let driver_barrier = Arc::clone(&started_barrier);
        let driver_cancel = parent_cancel.clone();
        let cancel_driver = tokio::spawn(async move {
            driver_barrier.wait().await;
            driver_cancel.cancel();
        });

        let outcome = run_fanout_with_control(
            units,
            parent_cancel,
            Duration::from_secs(2),
            |unit, sibling_cancel| {
                let started_barrier = Arc::clone(&started_barrier);
                let cleaned_up = Arc::clone(&cleaned_up);
                async move {
                    started_barrier.wait().await;
                    sibling_cancel.cancelled().await;
                    tokio::time::sleep(Duration::from_millis(20)).await;
                    cleaned_up.lock().await.push(unit.key);
                    UnitOutcome::<()>::Cancelled
                }
            },
            |_| FanoutControl::Continue,
        )
        .await;

        cancel_driver.await.unwrap();

        assert!(!outcome.promoted_early);
        assert!(outcome.completed.is_empty());
        assert_eq!(
            outcome.cancelled_keys,
            vec![
                "shard-0".to_owned(),
                "shard-1".to_owned(),
                "shard-2".to_owned()
            ]
        );

        let mut cleaned = cleaned_up.lock().await.clone();
        cleaned.sort();
        assert_eq!(
            cleaned,
            vec![
                "shard-0".to_owned(),
                "shard-1".to_owned(),
                "shard-2".to_owned()
            ]
        );
    }

    #[tokio::test]
    async fn aborts_unresponsive_siblings_after_teardown_grace() {
        let started = Arc::new(Barrier::new(2));
        let units = vec![
            FanoutUnit::new(0, "fast-escalate", true),
            FanoutUnit::new(1, "stuck-sibling", false),
        ];

        let started_at = Instant::now();
        let outcome = run_fanout_with_control(
            units,
            CancellationToken::new(),
            Duration::from_millis(40),
            |unit, _cancel| {
                let started = Arc::clone(&started);
                async move {
                    started.wait().await;
                    if unit.input {
                        UnitOutcome::Completed("escalate")
                    } else {
                        // Deliberately ignores cancellation token.
                        std::future::pending::<UnitOutcome<&'static str>>().await
                    }
                }
            },
            |_| FanoutControl::PromoteEarly,
        )
        .await;

        assert!(outcome.promoted_early);
        assert_eq!(outcome.completed.len(), 1);
        assert_eq!(outcome.completed[0].key, "fast-escalate");
        assert_eq!(outcome.cancelled_keys, vec!["stuck-sibling".to_owned()]);
        assert!(started_at.elapsed() < Duration::from_secs(2));
    }

    #[tokio::test]
    async fn handles_empty_and_precancelled_inputs() {
        let empty = run_fanout(
            Vec::<FanoutUnit<()>>::new(),
            CancellationToken::new(),
            |_, _| async { UnitOutcome::<()>::Completed(()) },
        )
        .await;
        assert!(empty.completed.is_empty());
        assert!(!empty.promoted_early);
        assert!(empty.cancelled_keys.is_empty());

        let cancel = CancellationToken::new();
        cancel.cancel();
        let spawned = Arc::new(AtomicUsize::new(0));
        let spawned_cb = Arc::clone(&spawned);
        let precancelled = run_fanout(
            vec![FanoutUnit::new(2, "b", ()), FanoutUnit::new(0, "a", ())],
            cancel,
            move |_, _| {
                spawned_cb.fetch_add(1, Ordering::SeqCst);
                async { UnitOutcome::<()>::Completed(()) }
            },
        )
        .await;
        assert_eq!(spawned.load(Ordering::SeqCst), 0);
        assert!(precancelled.completed.is_empty());
        assert!(!precancelled.promoted_early);
        assert_eq!(
            precancelled.cancelled_keys,
            vec!["a".to_owned(), "b".to_owned()]
        );
    }

    #[tokio::test]
    async fn panicking_unit_is_omitted_from_completed_and_recorded_in_cancelled_keys() {
        let barrier = Arc::new(Barrier::new(3));
        let units = vec![
            FanoutUnit::new(0, "primary", false),
            FanoutUnit::new(1, "second-review", true),
            FanoutUnit::new(2, "specialist:security", false),
        ];

        let outcome = run_fanout(units, CancellationToken::new(), |unit, _cancel| {
            let barrier = Arc::clone(&barrier);
            async move {
                barrier.wait().await;
                if unit.input {
                    panic!("simulated panic in {}", unit.key);
                }
                UnitOutcome::Completed(format!("ok:{}", unit.key))
            }
        })
        .await;

        assert!(!outcome.promoted_early);
        let completed_keys: Vec<&str> = outcome.completed.iter().map(|r| r.key.as_str()).collect();
        assert_eq!(completed_keys, vec!["primary", "specialist:security"]);
        let outputs: Vec<&str> = outcome
            .completed
            .iter()
            .map(|r| r.output.as_str())
            .collect();
        assert_eq!(outputs, vec!["ok:primary", "ok:specialist:security"]);
        assert_eq!(outcome.cancelled_keys, vec!["second-review".to_owned()]);
    }
}
