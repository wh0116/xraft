-------------------------- MODULE FastOrderA --------------------------
(***************************************************************************)
(* Plan A's ordering layer (EPaxos-style Fast Order/Merge), the verification  *)
(* prerequisite of xraft.md §37.3 / §30 decision D. The protocol body is    *)
(* still SUSPENDED; this spec is the design asset that must hold BEFORE any *)
(* Plan A code is written. It checks the claims the downgrade hinges on:    *)
(*                                                                          *)
(*   F1  fast quorum size q_fast = ceil((N+F+1)/2). Two fast quorums, and a *)
(*       fast quorum with an election quorum, intersect in >= F+1 nodes, so *)
(*       F crashes cannot hide the agreement from recovery.                 *)
(*                          -> FastQuorumIntersection / FastRecoveryInter.  *)
(*                                                                          *)
(*   I1  two conflicting commands cannot both fast-commit: the intersecting *)
(*       node accepted one before the other and reports it as a dependency, *)
(*       forcing the second through the leader merge.                       *)
(*                          -> FastConflictExclusion                        *)
(*                                                                          *)
(*   F4  the merge totally orders the conflicting subset (one log entry per *)
(*       command) and a merged command's dependency set contains every      *)
(*       conflicting fast-committed command, so execution order is fixed.   *)
(*                          -> MergeUnique / DepCompleteness                *)
(*                                                                          *)
(*   F5  acknowledged commands are never lost: a slow-acked one is in the   *)
(*       merge log, a fast-acked one is durably accepted by a fast quorum   *)
(*       (accepts survive crashes). A new leader takes over genuinely       *)
(*       pending proposals (the union an election quorum reports) before it *)
(*       serves. Fast-committed commands stay OUT of the log (Plan A).      *)
(*                          -> AckedSafe                                    *)
(*                                                                          *)
(*   I5  HLC is a tie-break ONLY. No ordering guard below reads a clock;    *)
(*       order is decided by dependencies + the merge log. Monotonic HLC is *)
(*       therefore a structural property, not a state invariant here.       *)
(*                                                                          *)
(*   §37 retry discipline: R2-R5 waits are BOUNDED (wait <= MaxWait), R1    *)
(*       (conflict -> merge) and R6 (fallback) are immediate protocol       *)
(*       transitions with no wait gate; R6 sets a cooldown (hysteresis) so  *)
(*       Fast<->Consensus does not oscillate.                               *)
(*                          -> WaitBounded / CoolBounded                    *)
(*                                                                          *)
(* Abstractions, stated so the result is not over-read:                     *)
(*                                                                          *)
(*  - The Raft log underneath is a single shared sequence. Log agreement    *)
(*    across replicas is RaftSafety.tla's business; re-modeling replication *)
(*    here would add states without adding a way to break the fast layer.   *)
(*  - Election is one atomic step that picks a majority of UP voters and    *)
(*    collects their reported fast records. The vote micro-protocol is      *)
(*    RaftSafety.tla's business; only WHICH quorum reports matters here.    *)
(*  - Accepts are durable the moment recorded (F2: accepted after fsync).   *)
(*    A crashed node keeps its accepts but stops voting/accepting/reporting.*)
(*    Crash is permanent (<= F of them); restart only adds interleavings.   *)
(*  - A command is proposed once; a retry at a higher term re-accepts it    *)
(*    (accepts are term-scoped, §30.3 lesson 9). Non-empty-but-agreeing     *)
(*    dependency sets go to the slow path in this model; real EPaxos may    *)
(*    fast-commit them. The model is CONSERVATIVE: fewer fast commits, more *)
(*    merge interleavings, so a safety result here is not over-read.        *)
(*  - Conflict is the worst case: every pair of distinct commands conflicts.*)
(*                                                                          *)
(* Methodology (§30.3 lesson 11): a passing spec is not necessarily        *)
(* checking anything. Accepts/deps are TOTAL functions (no nested EXCEPT    *)
(* into a missing key, which TLC silently drops). The companion mutation    *)
(* controls must FAIL and the reachability probes must be VIOLATED.         *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets, TLC

CONSTANTS Server, Cmd, MaxTerm, MaxLogLen, F, MaxWait, CoolLen

ASSUME F \in Nat /\ MaxTerm \in Nat /\ MaxLogLen \in Nat
ASSUME MaxWait \in Nat /\ CoolLen \in Nat

N == Cardinality(Server)

\* ceil((N+F+1)/2), the F1 fast quorum size.
QFast == (N + F + 2) \div 2

Nil == 0

Min(a, b) == IF a < b THEN a ELSE b

ServerSymmetry == Permutations(Server)

Quorums     == {Q \in SUBSET Server : Cardinality(Q) * 2 > N}
FastQuorums == {Q \in SUBSET Server : Cardinality(Q) >= QFast}

\* Worst-case conflict relation: every distinct pair conflicts.
conflict(c) == Cmd \ {c}

VARIABLES term, leader, acc, dep, log, fastack, slowack, proposed, pend,
          mdeps, down, wait, cool

vars == <<term, leader, acc, dep, log, fastack, slowack, proposed, pend,
          mdeps, down, wait, cool>>

Up == Server \ down

\* Total accessors: TLC evaluates function application eagerly inside a
\* conjunction, so acc/dep are total functions over Cmd (Init below).
AcceptTerm(f, c) == acc[f][c]
Acceptors(c, t)  == {f \in Up : acc[f][c] = t}

OrderIdx(c) ==
    IF \E i \in 1 .. Len(log) : log[i] = c
    THEN CHOOSE i \in 1 .. Len(log) : log[i] = c
    ELSE 0

Cmds == {log[i] : i \in 1 .. Len(log)}

\* Accepted here but not yet settled: a genuinely pending proposal needing
\* takeover. A fast-committed command is resolved by its durable fast quorum
\* (Plan A keeps it OUT of the log), so it is not "unresolved".
Unresolved(f) == {c \in Cmd : acc[f][c] > 0 /\ c \notin fastack /\ OrderIdx(c) = 0}

Acked == fastack \cup slowack

Init ==
    /\ term     = 1
    /\ leader   = Nil
    /\ acc      = [f \in Server |-> [c \in Cmd |-> 0]]
    /\ dep      = [f \in Server |-> [c \in Cmd |-> {}]]
    /\ log      = <<>>
    /\ fastack  = {}
    /\ slowack  = {}
    /\ proposed = {}
    /\ pend     = {}
    /\ mdeps    = [c \in Cmd |-> {}]
    /\ down     = {}
    /\ wait     = [f \in Server |-> 0]
    /\ cool     = 0

\* ---------------------------------------------------------------------
\* Fast path (leaderless). A proposer introduces a command and accepts it;
\* other replicas accept what they hear about. The dependency set is fixed
\* at accept time: the conflicting commands this acceptor already accepted.

Propose(p, c) ==
    /\ p \in Up
    /\ c \notin proposed
    /\ proposed' = proposed \cup {c}
    /\ dep' = [dep EXCEPT ![p][c] = {d \in Cmd : d # c /\ acc[p][d] > 0}]
    /\ acc' = [acc EXCEPT ![p][c] = term]
    /\ UNCHANGED <<term, leader, log, fastack, slowack, pend, mdeps, down,
                   wait, cool>>

Accept(f, c) ==
    /\ f \in Up
    /\ c \in proposed
    /\ acc[f][c] < term
    /\ dep' = [dep EXCEPT ![f][c] = {d \in Cmd : d # c /\ acc[f][d] > 0}]
    /\ acc' = [acc EXCEPT ![f][c] = term]
    /\ UNCHANGED <<term, leader, log, fastack, slowack, proposed, pend,
                   mdeps, down, wait, cool>>

\* Fast commit: a fast quorum of UP replicas accepted at this term AND none
\* of them saw a conflict. The quorum size is q_fast (F1), not a majority.
FastCommit(c) ==
    /\ c \in proposed
    /\ c \notin Acked
    /\ cool = 0                       \* R6 hysteresis: no fast during cooldown
    /\ LET Q == Acceptors(c, term)
       IN /\ Q \in FastQuorums
          /\ \A f \in Q : dep[f][c] = {}
    /\ fastack' = fastack \cup {c}
    /\ UNCHANGED <<term, leader, acc, dep, log, slowack, proposed, pend,
                   mdeps, down, wait, cool>>

\* ---------------------------------------------------------------------
\* Slow path / merge. R1 (conflict reported) is an immediate transition to
\* the leader: NO wait gate. The leader orders the conflicting subset in the
\* merge log, collecting the union of the quorum's dependency sets (F4).

ConflictSeen(c) == \E f \in Up : acc[f][c] > 0 /\ dep[f][c] # {}

Order(c) ==
    /\ leader # Nil
    /\ leader \in Up
    /\ c \in proposed
    /\ c \notin Acked
    /\ OrderIdx(c) = 0
    /\ Len(log) < MaxLogLen
    /\ c \in pend \/ ConflictSeen(c)
    /\ LET Q == {f \in Up : acc[f][c] > 0}
       IN /\ Q \in Quorums
          /\ mdeps' = [mdeps EXCEPT ![c] =
                          UNION {dep[f][c] : f \in Q}]
          /\ log'  = Append(log, c)
          /\ pend' = pend \ {c}
    /\ UNCHANGED <<term, leader, acc, dep, fastack, slowack, proposed, down,
                   wait, cool>>

SlowAck(c) ==
    /\ c \notin Acked
    /\ OrderIdx(c) > 0
    /\ slowack' = slowack \cup {c}
    /\ UNCHANGED <<term, leader, acc, dep, log, fastack, proposed, pend,
                   mdeps, down, wait, cool>>

\* ---------------------------------------------------------------------
\* Recovery (F5). One atomic election: a majority of UP voters reports its
\* unresolved fast records; the new leader must order that union before it
\* serves. A fast quorum intersects the election quorum in >= F+1 nodes
\* (F1), so F crashes cannot hide an acknowledged command from this union.

LeaderChange ==
    /\ term < MaxTerm
    /\ \E Q \in Quorums, L \in Up :
        /\ Q \subseteq Up
        /\ leader' = L
        /\ term'   = term + 1
        /\ pend'   = {c \in UNION {Unresolved(f) : f \in Q} : OrderIdx(c) = 0}
    /\ UNCHANGED <<acc, dep, log, fastack, slowack, proposed, mdeps, down,
                   wait, cool>>

\* ---------------------------------------------------------------------
\* Faults and the §37 retry discipline.

Crash(f) ==
    /\ f \in Up
    /\ Cardinality(down) < F
    /\ down' = down \cup {f}
    /\ UNCHANGED <<term, leader, acc, dep, log, fastack, slowack, proposed,
                   pend, mdeps, wait, cool>>

\* R2-R5: waiting for external convergence is a BOUNDED wait. The cap is the
\* whole point; an unbounded wait is what breaks liveness.
Backoff(p) ==
    /\ p \in Up
    /\ wait[p] < MaxWait
    /\ wait' = [wait EXCEPT ![p] = @ + 1]
    /\ UNCHANGED <<term, leader, acc, dep, log, fastack, slowack, proposed,
                   pend, mdeps, down, cool>>

\* R6: fallback is immediate (no wait gate) and sets the cooldown window so
\* a just-fallen-back command does not immediately re-try Fast (oscillation).
Fallback ==
    /\ cool = 0
    /\ \E c \in proposed : c \notin Acked /\ ConflictSeen(c)
    /\ cool' = CoolLen
    /\ UNCHANGED <<term, leader, acc, dep, log, fastack, slowack, proposed,
                   pend, mdeps, down, wait>>

CoolTick ==
    /\ cool > 0
    /\ cool' = cool - 1
    /\ UNCHANGED <<term, leader, acc, dep, log, fastack, slowack, proposed,
                   pend, mdeps, down, wait>>

Next ==
    \/ \E p \in Server : \E c \in Cmd :
        \/ Propose(p, c)
        \/ Accept(p, c)
        \/ FastCommit(c)
        \/ Order(c)
        \/ SlowAck(c)
        \/ Backoff(p)
    \/ LeaderChange
    \/ \E f \in Server : Crash(f)
    \/ Fallback
    \/ CoolTick

Spec == Init /\ [][Next]_vars

\* ---------------------------------------------------------------------
\* F1: the quorum arithmetic the downgrade hinges on. State-independent, so
\* a wrong q_fast is caught at the initial state.

FastQuorumIntersection ==
    \A Q1, Q2 \in FastQuorums : Cardinality(Q1 \cap Q2) >= F + 1

FastRecoveryIntersection ==
    \A Q1 \in FastQuorums, Qe \in Quorums : Cardinality(Q1 \cap Qe) >= F + 1

\* I1 core: two conflicting commands never both fast-commit.
FastConflictExclusion ==
    \A c1, c2 \in fastack : c2 \notin conflict(c1)

\* F4: the merge log orders each command at most once.
MergeUnique ==
    \A c \in Cmd : Cardinality({i \in 1 .. Len(log) : log[i] = c}) <= 1

\* F4: a slow-acked command's dependency set contains every conflicting
\* fast-committed command, so all replicas execute the fast one first.
DepCompleteness ==
    \A c \in slowack : \A d \in fastack \cap conflict(c) : d \in mdeps[c]

\* F5 / durability: every acknowledged command is safe -- a slow-acked one is
\* in the merge log, a fast-acked one is durably accepted by a fast quorum
\* (accepts survive crashes). Plan A does NOT put fast-committed commands in
\* the log, so "present in the log" (Plan B's AckedPresent) is the wrong
\* property here; durable-quorum backing is the right one.
AckedSafe ==
    \A c \in Acked :
        OrderIdx(c) > 0 \/ Cardinality({f \in Server : acc[f][c] > 0}) >= QFast

\* §37: waits and cooldown stay bounded.
WaitBounded == \A p \in Server : wait[p] <= MaxWait
CoolBounded == cool <= CoolLen

THEOREM Spec => [](FastQuorumIntersection /\ FastRecoveryIntersection
                   /\ FastConflictExclusion /\ MergeUnique /\ DepCompleteness
                   /\ AckedSafe /\ WaitBounded /\ CoolBounded)
===========================================================================