---
name: fleet-learning
description: Invariants for Fleet learning subscribers, cache expiry, engine cursor persistence, SQLite scan budgets, release seals, and long-poll tests.
---

# Fleet Learning

Use this skill when editing Fleet learning subscriber or engine code.

- [fleet_learning.rs](../../../crates/order-up-controller/src/fleet_learning.rs) and [subscriber.rs](../../../crates/order-up-controller/src/fleet_learning/subscriber.rs)
- [controller.rs](../../../crates/order-up-controller/src/controller.rs) (subscriber shutdown)
- [learning.rs](../../../crates/order-up-fleet/src/engine/learning.rs), [publication.rs](../../../crates/order-up-fleet/src/engine/learning/publication.rs), and [verification.rs](../../../crates/order-up-fleet/src/engine/verification.rs)
- [verification.rs (integration tests)](../../../crates/order-up-fleet/tests/fleet_integration/verification.rs)

## Subscriber cache expiry and lock contention

This section clarifies the shadow-mode expiry contract in [docs/fleet.md](../../../docs/fleet.md#subscribe-a-kitchen-in-shadow-mode).

- **Irreversible expiry across clock rollbacks**: Pair each cached `Live` snapshot with a monotonic `Instant` deadline and a shared `AtomicBool` `expired` latch. Once either wall time (`now >= snapshot.expires`) or monotonic time (`Instant::now() >= deadline`) reaches expiry, set `expired` permanently. Rolling the wall clock backward before the monotonic deadline must never re-enable an expired estimate; only a newer authorized version may replace it.
- **Lock-free expiry observation on `Offline` and `Unchanged` polls**: Retain a `Weak<Live>` handle to the channel's published entry when calling `Cache::replace`. On `Update::Offline` or `Update::Unchanged`, upgrade the `Weak<Live>` and call `live.observe_expiry(now)` directly instead of probing the shared cache with `try_read()`. Another repository holding the shared cache write lock must never cause a channel poll to skip recording expiry.
- **Preserving version floor on invalidation**: Authorization loss, rollback, or malformed updates discard cached estimates via `invalidate`, but never reset the persisted version floor.

## Graceful subscriber shutdown

- **Drain nested channel tasks before returning**: Never rely on aborting only an outer supervisor task that owns a nested `JoinSet` of channel tasks. Dropping a `JoinSet` cancels tasks without awaiting completion, which leaves per-channel file locks held when the controller restarts immediately.
- **Pattern**: Cancel via `CancellationToken` in a `tokio::select!` and explicitly call `channels.shutdown().await` before the outer task exits.

## Cancellation-safe cursor persistence

- **Cross-engine directory lock**: Guard cursor files with an OS-level lock file (`CursorStore`) in the work directory, not only an in-process mutex. A replacement engine on the same directory must not race a detached `spawn_blocking` writer from an earlier dropped engine.
- **Transfer lock ownership into `spawn_blocking`**: Move the `OwnedMutexGuard<Learning>` into `spawn_blocking` (`save_cursors`), take ownership of `CursorStore` during persistence, and restore `store` plus updated in-memory `cursors` only after disk persistence succeeds. If the async waiter is cancelled, the detached writer keeps both locks until the rename completes, and any save error or panic forces a clean reload from disk.

## Bounded SQLite scans and fair poll budgets

- **Interrupt executing SQLite scans on deadline**: Dropping a `tokio::time::timeout_at` future does not stop a running SQLite aggregate on a worker thread. Install a SQLite progress handler (`limit_scan`) checked against the scan `Instant` deadline so expired queries abort instead of leaking connections and CPU across retries.
- **Prevent tail-source starvation (`scan_batch`)**: Rotate the deferred cursor by whether the timed-out scope received a full budget:
  - If index `0` times out (it received the full poll budget), advance `deferred` to the next scope.
  - If any later scope (`index > 0`, including the last entry) times out on only the remaining budget, set `deferred` to that timed-out scope so it receives a full budget on the next poll.

## Cache validation and cross-day release seals

- **Validate storage chain on cached contributions**: `Contribution::current` must verify both `Weak::ptr_eq(&replica.live)` and the storage `chain.fingerprint()`. A same-tip replay with identical database bytes but replaced storage objects changes the chain and must invalidate cached counts.
- **Track claimed observations independently of rolling daily seals**: Do not prune `Ledger::claimed` alongside rolling `days` seals. Otherwise, a corrected replica can move already-published observations into another previously unsealed complete UTC day and double-publish them.

## Long-poll revocation tests

- **Synchronize on real registration state before revoking grants**: Never assume one poll of a `biased` `tokio::select!` entered a long poll; `current_auth()` or a learning lock can yield first and cause an immediate denial.
- **Pattern**: Wait until an observable registration signal changes (such as `state.available_learning_slots()` decreasing by one) before mutating policy and revoking the grant.
