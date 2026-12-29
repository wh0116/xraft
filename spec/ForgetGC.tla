--------------------------- MODULE ForgetGC ---------------------------
(***************************************************************************)
(* Thorough-GC forget safety (§50.16 follow-up, verification-first per      *)
(* §30 decision D). The protocol body (KvOp::ForgetForwarded) is still      *)
(* SUSPENDED; this spec is the asset that must hold BEFORE it is written.   *)
(*                                                                          *)
(* The claim: the target may forget dedup marks for a source up to index B  *)
(* WITHOUT breaking exactly-once, provided two conditions hold at forget    *)
(* time:                                                                    *)
(*                                                                          *)
(*   settled(B)   the forwarder has acked every forward <= B, so no         *)
(*                lost-ack RETRY of a <= B forward can still arrive;        *)
(*   snap >= B    the source has snapshotted past B, so WAL RECOVERY will   *)
(*                not replay a <= B forward.                                *)
(*                                                                          *)
(* Those are the ONLY two replay sources. With both guards, forgetting the  *)
(* dedup <= B cannot let any already-applied write apply again.             *)
(*                                                                          *)
(* Abstraction (stated so the result is not over-read):                     *)
(*  - One source, one target, ONE key, every write an Add(+1). A double     *)
(*    apply is therefore observable as a write applying twice (the Add      *)
(*    counter would double-count). Put/Delete are idempotent, so Add is the *)
(*    worst case and the one that matters.                                  *)
(*  - Forwards of one source arrive in log order; `lastIdx` is the target's *)
(*    per-(source,key) dedup mark (the largest applied index). A forward i  *)
(*    applies iff i > lastIdx; a replay i <= lastIdx is skipped.            *)
(*  - `Apply` is a FIRST delivery (i not yet applied); `Retry`/`Recover`    *)
(*    are the two replay sources re-delivering an already-applied write.    *)
(*    A replay re-applies only if the dedup was forgotten below it          *)
(*    (i > lastIdx); otherwise it is skipped and cannot violate.            *)
(*  - `doubleApply` is a monitor: set when a replay re-applies an already-  *)
(*    applied write, never cleared. ExactlyOnce == ~doubleApply.            *)
(*                                                                          *)
(* Methodology (§30.3 lesson 11): the mutation controls drop ONE guard and  *)
(* MUST produce a double-apply counterexample; the reachability probes must *)
(* be VIOLATED, proving the checked paths are exercised.                    *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets, TLC

CONSTANTS MaxW
ASSUME MaxW \in Nat

W == 1 .. MaxW

VARIABLES snap, settled, lastIdx, applied, doubleApply, forgot

vars == <<snap, settled, lastIdx, applied, doubleApply, forgot>>

Init ==
    /\ snap        = 0
    /\ settled     = {}
    /\ lastIdx     = 0
    /\ applied     = {}
    /\ doubleApply = FALSE
    /\ forgot      = 0

\* First delivery of forward i: applies (dedup i > lastIdx), records the mark.
Apply(i) ==
    /\ i \in W
    /\ i \notin applied
    /\ i > lastIdx
    /\ applied' = applied \cup {i}
    /\ lastIdx' = i
    /\ UNCHANGED <<snap, settled, doubleApply, forgot>>

\* The forwarder acks write i (only after it applied). A settled write is
\* never retried again.
Settle(i) ==
    /\ i \in applied
    /\ settled' = settled \cup {i}
    /\ UNCHANGED <<snap, lastIdx, applied, doubleApply, forgot>>

\* The source snapshots up to k: recovery will not replay writes <= k.
Snapshot(k) ==
    /\ k \in 0 .. MaxW
    /\ k >= snap
    /\ snap' = k
    /\ UNCHANGED <<settled, lastIdx, applied, doubleApply, forgot>>

\* Replay source 1: a lost-ack retry re-delivers an applied-but-UNSETTLED
\* write. It re-applies only if the dedup was forgotten below it.
Retry(i) ==
    /\ i \in applied
    /\ i \notin settled
    /\ i > lastIdx
    /\ doubleApply' = TRUE
    /\ UNCHANGED <<snap, settled, lastIdx, applied, forgot>>

\* Replay source 2: WAL recovery replays an applied-but-UNSNAPSHOTTED write.
\* It re-applies only if the dedup was forgotten below it.
Recover(i) ==
    /\ i \in applied
    /\ i > snap
    /\ i > lastIdx
    /\ doubleApply' = TRUE
    /\ UNCHANGED <<snap, settled, lastIdx, applied, forgot>>

\* Forget dedup marks <= B. GUARDED by the forget-safety lemma: every forward
\* <= B is settled (no retry) AND the source snapshot covers B (no recovery
\* replay). Dropping either guard lets a replay re-apply a forgotten write.
Forget(B) ==
    /\ B \in 0 .. MaxW
    /\ \A i \in W : i <= B => i \in settled
    /\ snap >= B
    /\ lastIdx' = IF lastIdx <= B THEN 0 ELSE lastIdx
    /\ forgot'  = B
    /\ UNCHANGED <<snap, settled, applied, doubleApply>>

Next ==
    \/ \E i \in W :
        \/ Apply(i)
        \/ Settle(i)
        \/ Retry(i)
        \/ Recover(i)
    \/ \E k \in 0 .. MaxW : Snapshot(k)
    \/ \E B \in 0 .. MaxW : Forget(B)

Spec == Init /\ [][Next]_vars

\* Exactly-once: no already-applied write ever applies again.
ExactlyOnce == ~doubleApply

THEOREM Spec => []ExactlyOnce
===========================================================================