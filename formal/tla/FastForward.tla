-------------------------- MODULE FastForward ---------------------------
EXTENDS Naturals
CONSTANT Budget
VARIABLES base, source, remaining, approved, signed, receipt, landed
vars == <<base, source, remaining, approved, signed, receipt, landed>>
Candidate == <<base, source>>
Init == /\ base = 1 /\ source = 1 /\ remaining = Budget
        /\ approved = 0 /\ signed = <<0, 0>> /\ receipt = <<0, 0>> /\ landed = <<0, 0>>

Approve == /\ approved # source /\ approved' = source
           /\ UNCHANGED <<base, source, remaining, signed, receipt, landed>>
Sign == /\ approved = source /\ signed # Candidate /\ signed' = Candidate
        /\ UNCHANGED <<base, source, remaining, approved, receipt, landed>>
Verify == /\ signed = Candidate /\ receipt # Candidate /\ receipt' = signed
          /\ UNCHANGED <<base, source, remaining, approved, signed, landed>>
Drift == /\ remaining > 0 /\ remaining' = remaining - 1
         /\ \/ /\ base' = base + 1 /\ UNCHANGED source
            \/ /\ source' = source + 1 /\ UNCHANGED base
         /\ UNCHANGED <<approved, signed, receipt, landed>>
\* Assume source writes stop at the last pre-push check. Git checks the target parent.
\* A changed source requires fresh approval before signing again.
Push == /\ receipt = Candidate /\ approved = source
        /\ landed' = receipt
        /\ UNCHANGED <<base, source, remaining, approved, signed, receipt>>
Next == /\ landed = <<0, 0>> /\ (Approve \/ Sign \/ Verify \/ Drift \/ Push)
Spec == Init /\ [][Next]_vars /\ WF_vars(Next)
ExactLanding == landed = <<0, 0>> \/ (landed = Candidate /\ signed = landed /\ receipt = landed /\ approved = source)
Drains == <>(landed # <<0, 0>>)
=========================================================================
