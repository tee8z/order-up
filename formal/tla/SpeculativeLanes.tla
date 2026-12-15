------------------------ MODULE SpeculativeLanes ------------------------
(***************************************************************************)
(* Model of the Land Queue speculative-lane train (`land_speculative_lanes`*)
(* >= 2).  See docs/operations.md for the operator workflow.                *)
(*                                                                         *)
(*   plan_speculative_train      -> StartTrain                             *)
(*   verify_land_commit (lane)   -> LaneFinish / LaneErr / LaneCancel      *)
(*   resolve_speculative_train   -> Resolve                                *)
(*   process_single_entry +                                                *)
(*   can_promote_speculative_lane-> Promote                                *)
(*                                                                         *)
(* Abstractions (see formal/tla/README.md):                                *)
(*  - A tree is the set of PRs on top of an external-drift counter; two    *)
(*    trees are equal iff both parts are equal (git tree SHA equality).    *)
(*  - A PR is `bad` iff verifying any tree that contains it fails.         *)
(*  - The `.order-up.toml` policy hash is a counter `pol` that evolves     *)
(*    independently of the tree (the controller can resolve a fallback     *)
(*    manifest from config, outside the git tree).                         *)
(*  - Queue order is PR number; entries in a train are the first          *)
(*    min(MaxLanes, |queued|) queued entries.                              *)
(*  - A single queued entry takes the single-entry path (SingleLand).       *)
(*  - Ticks are sequential: a train is fully resolved before promotion.    *)
(*  - GitHub checks / merge API (WaitingChecks) are folded into Merge.     *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS
    N,            \* number of PRs, numbered 1..N (queue order)
    MaxLanes,     \* land_speculative_lanes
    ExtBudget,    \* external pushes to main / policy changes
    ErrBudget,    \* lane / single-entry / promotion Errored outcomes (infra errors)
    WdBudget,     \* PRs withdrawn from the queue (head moved, closed)
    MaxExecRetries, \* land_exec_error_retries: bounded requeues before dequeue
    CheckTree,    \* can_promote_speculative_lane: lane.speculative_tree == actual_tree
    CheckPolicy   \* can_promote_speculative_lane: lane.policy_hash == current policy hash

Pr == 1..N

VARIABLES
    entry,     \* [Pr -> {"queued","verifying","merged","dequeued"}]
    lane,      \* [Pr -> lane record] (latest speculative_lanes row per entry)
    train,     \* sequence of PRs currently verifying (in lane order)
    merged,    \* set of PRs on main
    mlog,      \* sequence of [pr, tree, pol] actually merged, in order
    verified,  \* set of [tree, pol] that a verification run passed
    drift,     \* external commits on main
    pol,       \* current policy hash of main
    bad,       \* PRs whose content fails verification (constant after Init)
    gone,      \* PRs withdrawn externally
    lost,      \* good PRs dequeued only after exhausting MaxExecRetries consecutive exec errors
    execErrs,  \* [Pr -> 0..MaxExecRetries] consecutive transient execution errors on current head
    extB, errB, wdB

vars == <<entry, lane, train, merged, mlog, verified, drift, pol, bad, gone, lost,
          execErrs, extB, errB, wdB>>

NoTree == [prs |-> {}, base |-> 0]
NoLane == [st |-> "none", tree |-> NoTree, pol |-> 0]

TreeOf(prs) == [prs |-> prs, base |-> drift]
Good(t) == t.prs \cap bad = {}

Queued == {p \in Pr : entry[p] = "queued"}
MinQ == CHOOSE p \in Queued : \A q \in Queued : p <= q
Members(k) == [i \in 1..k |-> CHOOSE p \in Queued :
                  Cardinality({q \in Queued : q < p}) = i - 1]
Range(s) == {s[i] : i \in 1..Len(s)}
Terminal == \A p \in Pr : entry[p] \in {"merged", "dequeued"}

Init ==
    /\ entry = [p \in Pr |-> "queued"]
    /\ lane = [p \in Pr |-> NoLane]
    /\ train = <<>>
    /\ merged = {}
    /\ mlog = <<>>
    /\ verified = {}
    /\ drift = 0
    /\ pol = 0
    /\ bad \in SUBSET Pr
    /\ gone = {}
    /\ lost = {}
    /\ execErrs = [p \in Pr |-> 0]
    /\ extB = ExtBudget /\ errB = ErrBudget /\ wdB = WdBudget

\* plan_speculative_train + cumulative stacks + record_speculative_lane.
StartTrain ==
    /\ train = <<>>
    /\ Cardinality(Queued) >= 2        \* train_indices.len() >= 2
    /\ lane[MinQ].st # "passed"       \* step 3 (receipt promotion) wins otherwise
    /\ LET k == IF Cardinality(Queued) < MaxLanes THEN Cardinality(Queued) ELSE MaxLanes
           m == Members(k)
       IN /\ train' = m
          /\ entry' = [p \in Pr |-> IF p \in Range(m) THEN "verifying" ELSE entry[p]]
          /\ lane' = [p \in Pr |->
                IF p \in Range(m)
                THEN LET i == CHOOSE j \in 1..k : m[j] = p
                     IN [st |-> "verifying",
                         tree |-> TreeOf(merged \cup {m[j] : j \in 1..i}),
                         pol |-> pol]
                ELSE lane[p]]
    /\ UNCHANGED <<merged, mlog, verified, drift, pol, bad, gone, lost, execErrs, extB, errB, wdB>>

\* Fewer than two queued entries: the controller falls back to process_single_entry,
\* which verifies the rebased tree and merges; a transient execution error requeues
\* up to MaxExecRetries times on the same head before dequeuing (land_queue.rs).
SingleLand ==
    /\ train = <<>>
    /\ Cardinality(Queued) = 1
    /\ lane[MinQ].st # "passed"
    /\ LET p == MinQ
           actual == TreeOf(merged \cup {p})
       IN \/ /\ Good(actual)
             /\ merged' = merged \cup {p}
             /\ mlog' = Append(mlog, [pr |-> p, tree |-> actual, pol |-> pol])
             /\ entry' = [entry EXCEPT ![p] = "merged"]
             /\ verified' = verified \cup {[tree |-> actual, pol |-> pol]}
             /\ UNCHANGED <<lost, execErrs, errB>>
          \/ /\ ~Good(actual)
             /\ entry' = [entry EXCEPT ![p] = "dequeued"]
             /\ UNCHANGED <<merged, mlog, verified, lost, execErrs, errB>>
          \/ /\ errB > 0 /\ errB' = errB - 1
             /\ IF execErrs[p] < MaxExecRetries
                THEN /\ execErrs' = [execErrs EXCEPT ![p] = @ + 1]
                     /\ UNCHANGED <<entry, merged, mlog, verified, lost>>
                ELSE /\ entry' = [entry EXCEPT ![p] = "dequeued"]
                     /\ lost' = IF Good(actual) THEN lost \cup {p} ELSE lost
                     /\ UNCHANGED <<merged, mlog, verified, execErrs>>
    /\ UNCHANGED <<lane, train, drift, pol, bad, gone, extB, wdB>>

\* A lane finishes verification of its cumulative stack.
LaneFinish(p) ==
    /\ p \in Range(train) /\ lane[p].st = "verifying"
    /\ IF Good(lane[p].tree)
       THEN /\ lane' = [lane EXCEPT ![p].st = "o_pass"]
            /\ verified' = verified \cup {[tree |-> lane[p].tree, pol |-> lane[p].pol]}
       ELSE /\ lane' = [lane EXCEPT ![p].st = "o_fail"]
            /\ UNCHANGED verified
    /\ UNCHANGED <<entry, train, merged, mlog, drift, pol, bad, gone, lost, execErrs, extB, errB, wdB>>

\* Infrastructure error / interruption: no blame, outcome Errored.
LaneErr(p) ==
    /\ errB > 0 /\ errB' = errB - 1
    /\ p \in Range(train) /\ lane[p].st = "verifying"
    /\ lane' = [lane EXCEPT ![p].st = "o_err"]
    /\ UNCHANGED <<entry, train, merged, mlog, verified, drift, pol, bad, gone, lost, execErrs,
                   extB, wdB>>

\* Cascading cancellation: downstream lanes of a failed or errored lane are cancelled.
LaneCancel(p) ==
    /\ p \in Range(train) /\ lane[p].st = "verifying"
    /\ \E i \in 1..Len(train) :
           lane[train[i]].st \in {"o_fail", "o_err"} /\ \E j \in 1..Len(train) : j > i /\ train[j] = p
    /\ lane' = [lane EXCEPT ![p].st = "o_cancel"]
    /\ UNCHANGED <<entry, train, merged, mlog, verified, drift, pol, bad, gone, lost, execErrs,
                   extB, errB, wdB>>

\* resolve_speculative_train over the (fully drained) outcomes.
Resolve ==
    /\ train # <<>>
    /\ \A i \in 1..Len(train) : lane[train[i]].st # "verifying"
    /\ LET L == Len(train)
           Pass(i) == lane[train[i]].st = "o_pass"
           nonpass == {i \in 1..L : ~Pass(i)}
           f == IF nonpass = {} THEN L + 1 ELSE CHOOSE i \in nonpass : \A j \in nonpass : i <= j
           failIdx == IF f <= L /\ lane[train[f]].st = "o_fail" THEN f ELSE 0
           idx(p) == CHOOSE i \in 1..L : train[i] = p
           NewLane(p) ==
               LET i == idx(p) IN
               IF i < f THEN [lane[p] EXCEPT !.st = "passed"]
               ELSE IF i = failIdx THEN [lane[p] EXCEPT !.st = "failed"]
               ELSE [lane[p] EXCEPT !.st = "invalidated"]
           NewEntry(p) == IF idx(p) = failIdx THEN "dequeued" ELSE "queued"
       IN /\ lane' = [p \in Pr |-> IF p \in Range(train) THEN NewLane(p) ELSE lane[p]]
          /\ entry' = [p \in Pr |-> IF p \in Range(train) THEN NewEntry(p) ELSE entry[p]]
    /\ train' = <<>>
    /\ UNCHANGED <<merged, mlog, verified, drift, pol, bad, gone, lost, execErrs, extB, errB, wdB>>

\* process_single_entry on the leading queued entry that has a Passed receipt:
\* rebase onto live main, compare receipt via can_promote_speculative_lane;
\* on mismatch invalidate the receipt and re-verify the actual tree.
Promote ==
    /\ train = <<>>
    /\ Queued # {}
    /\ LET p == MinQ
           actual == TreeOf(merged \cup {p})
           fast == /\ (~CheckTree \/ lane[p].tree = actual)
                   /\ (~CheckPolicy \/ lane[p].pol = pol)
           Merge(l) == /\ merged' = merged \cup {p}
                       /\ mlog' = Append(mlog, [pr |-> p, tree |-> actual, pol |-> pol])
                       /\ entry' = [entry EXCEPT ![p] = "merged"]
                       /\ lane' = [lane EXCEPT ![p].st = l]
       IN /\ lane[p].st = "passed"
          /\ IF fast
             THEN /\ Merge("promoted")
                  /\ UNCHANGED verified
             ELSE IF Good(actual)
                  THEN /\ Merge("invalidated")
                       /\ verified' = verified \cup {[tree |-> actual, pol |-> pol]}
                  ELSE /\ entry' = [entry EXCEPT ![p] = "dequeued"]
                       /\ lane' = [lane EXCEPT ![p].st = "invalidated"]
                       /\ UNCHANGED <<merged, mlog, verified>>
    /\ UNCHANGED <<train, drift, pol, bad, gone, lost, execErrs, extB, errB, wdB>>

\* process_single_entry returns a transient Err during receipt promotion:
\* requeues (preserving the Passed receipt) up to MaxExecRetries consecutive errors
\* on the same head before dequeuing and invalidating the receipt.
PromoteErr ==
    /\ train = <<>> /\ Queued # {}
    /\ lane[MinQ].st = "passed"
    /\ errB > 0 /\ errB' = errB - 1
    /\ LET p == MinQ
       IN IF execErrs[p] < MaxExecRetries
          THEN /\ execErrs' = [execErrs EXCEPT ![p] = @ + 1]
               /\ UNCHANGED <<entry, lane, lost>>
          ELSE /\ entry' = [entry EXCEPT ![p] = "dequeued"]
               /\ lane' = [lane EXCEPT ![p].st = "invalidated"]
               /\ lost' = IF Good(TreeOf(merged \cup {p})) THEN lost \cup {p} ELSE lost
               /\ UNCHANGED execErrs
    /\ UNCHANGED <<train, merged, mlog, verified, drift, pol, bad, gone, extB, wdB>>

\* Environment: someone pushes to main, or the effective policy changes.
Drift ==
    /\ extB > 0 /\ extB' = extB - 1
    /\ \/ drift' = drift + 1 /\ UNCHANGED pol
       \/ pol' = pol + 1 /\ UNCHANGED drift
    /\ UNCHANGED <<entry, lane, train, merged, mlog, verified, bad, gone, lost, execErrs, errB, wdB>>

\* Environment: a queued PR's head moves / PR is closed -> dequeued.
Withdraw(p) ==
    /\ wdB > 0 /\ wdB' = wdB - 1
    /\ train = <<>> /\ entry[p] = "queued"
    /\ entry' = [entry EXCEPT ![p] = "dequeued"]
    /\ gone' = gone \cup {p}
    /\ UNCHANGED <<lane, train, merged, mlog, verified, drift, pol, bad, lost, execErrs, extB, errB>>

Done == Terminal /\ UNCHANGED vars

Next ==
    \/ StartTrain \/ SingleLand \/ PromoteErr \/ Resolve \/ Promote \/ Drift \/ Done
    \/ \E p \in Pr : LaneFinish(p) \/ LaneErr(p) \/ LaneCancel(p) \/ Withdraw(p)

Spec == Init /\ [][Next]_vars /\ WF_vars(Next)

(*********************************** Properties ***********************************)

\* Never merge an unverified (tree, policy).
NoUnverifiedMerge ==
    \A i \in 1..Len(mlog) : [tree |-> mlog[i].tree, pol |-> mlog[i].pol] \in verified

\* A failing PR never merges.
NoBadMerge == merged \cap bad = {}

\* Merges happen in queue order.
MergeOrder == \A i, j \in 1..Len(mlog) : i < j => mlog[i].pr < mlog[j].pr

\* Passed receipts only exist for trees that pass.
PassedLaneGood == \A p \in Pr : lane[p].st = "passed" => Good(lane[p].tree)

\* Every PR ends up merged iff it is good, was not withdrawn, and did not exhaust exec-error retries.
TerminalCorrect == Terminal => merged = Pr \ (bad \cup gone \cup lost)

\* A good PR is never lost on a transient execution error unless it exhausted all
\* MaxExecRetries retries (so a single transient error never loses a good PR when MaxExecRetries >= 1).
NoPrematureLoss ==
    /\ \A p \in lost : execErrs[p] = MaxExecRetries
    /\ (ErrBudget <= MaxExecRetries) => lost = {}

\* Liveness (under WF): the queue drains; passing PRs ahead of/behind a failure land.
Drains == <>Terminal
=========================================================================
