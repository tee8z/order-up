# Recover a stalled coding attempt

A coding agent keeps editing the same file and rerunning a command that fails in the same way.
Order Up can stop the attempt, save recoverable work and give the next attempt a diagnosis.

## Detect a loop

The [loop guard](../crates/order-up-controller/src/loop_guard.rs) checks recent attempt events without calling another model.
By default it inspects a window of 24 events.

| Signal | Default threshold |
| --- | --- |
| Tool errors with the same normalized failure signature | 4 |
| Identical tool calls without intervening changes | 6 |
| Edit and failure cycles on the same path | 4 |

The default `loop_guard.mode` is `recover`. Choose `observe` to record detections without stopping the agent, or `off` to disable detection.
To observe first, add this field to the [controller configuration](../README.md#configuring-it).

```json
{
  "loop_guard": { "mode": "observe" }
}
```

## What survives a retry

1. In recovery mode, the controller stops the looping session and attempts to capture a checkpoint.
2. The recovery policy checks the trigger and remaining attempts. By default, it allows one automatic recovery per run.
3. Before restoring a local patch, Order Up checks task identity, policy, protected paths, secrets, applicability and the resulting Git tree.
4. If restoration is unsafe, the next attempt can use a recovery brief without applying the patch.
5. On retry, when a step plan, prior failure, or prior fence exists, the Explicit Replan Brief lists chronologically deduplicated `DEAD ENDS`, narrows a retry file `FENCE` (latest failing/review files, then remaining plan targets, then planned files), and flags incremental fence breaches in the run record.

Remote recovery depends on available sandbox checkpoint information. A recorded checkpoint does not guarantee a restorable checkout.
The [recovery policy](../crates/order-up-controller/src/config.rs) also covers provider cooldowns, lost sandboxes and coder errors by default.
Set `recovery_policy.max_auto_recoveries` to `0` to disable automatic recovery. The overall attempt limit still applies.

## Ask another provider for a diagnosis

With advisor routing enabled for repeated errors, Order Up can ask another provider to diagnose a failed attempt.
The read-only advisor gets a compact packet with relevant changes and failure details. Its diagnosis can guide the next coding attempt.
The [independent reviewer](review.md) still evaluates the resulting change.

## When the run needs you

If the recovery budget runs out, inspect the diagnostic in **Calls** and open the Paseo thread.
Use [event history](observability.md#trace-an-attempt) to compare the failing command with the last change.
Resolve missing access, unavailable dependencies or contradictory instructions before retrying.

If the controller itself is down, follow [local controller recovery](operations.md#recover-a-local-controller).

## Compare recovery with a clean run

Compare a clean task, a checkpoint retry after failed verification, and a lost draft creation response.

```sh
cargo test --locked -p order-up-controller --test full_pipeline lifecycle_fault_containment -- --exact --nocapture
```

Each trial uses temporary Git repositories, SQLite and the controller through simulated merge settlement.
The test requires successful verification, independent review and one draft per trial.
The JSON report separates repair interventions from ordinary publication approvals and sums recorded usage across attempts.
Elapsed time measures the test harness. Costs use synthetic session prices. Provider, verifier, tracker and GitHub responses are simulated.

## Retry budgets

Set `limits.max_setup_failures` in `config.json` to a positive integer.
The default is three failures per run, so the third setup failure leaves the run stopped.
The limit applies across retries, even if coding succeeds between setup failures.

A recorded launch or adoption normally counts as coding. Remote dispatch can
precede startup. An explicit subscription refusal, image pull, container creation,
clone or checkout failure counts as setup before recorded coder activity.
A failed init container or fatal pod failure before the agent starts also counts
as setup. Running state and current or prior container start timestamps identify
a started agent. Tool activity and notes or checkpoints from the assigned coder
preserve the coding charge. Missing executables and refused connections count
as setup.
The controller clears the launch marker but retains the session history. A frozen
head or stage run always counts as work. If a worker mention may have been sent
but the binding or acknowledgement was lost, the controller conservatively
counts that session as work because the worker may already have started.

Attempt IDs increase for every dispatch. Each queued setup retry and review fix
subtracts one from the ID when calculating coding budget usage. Existing stopped
runs without an agent, frozen head or stage use the setup budget even at or above
the coding limit. Only recorded setup retries count toward the setup cap.
A coding retry keeps the latest review findings until a land conflict replaces them.

Independent review can request up to three automatic fixes per run, even when the normal retry budget is exhausted.
If the third fix still needs changes, the run stops in `needs_you`.

## Resuming a coder thread

Order Up saves the resume mention ID and its creation time in Unix seconds.
If the CLI returns only the ID, Order Up uses the controller clock immediately before sending.
When the mention is visible, only replies after it belong to the resumed attempt.
If the mention is delayed or outside the newest 500 replies, Order Up excludes the root and checks each reply timestamp.
It accepts replies dated up to two seconds before dispatch to allow for clock skew between hosts.
A prior reply within that margin can also qualify. Replies without timestamps are ignored in this case.
For older bindings without a send time, a missing mention still requires a full window of 500 replies before any count.
