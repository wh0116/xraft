--------------------------- MODULE FastOrder ---------------------------
(***************************************************************************)
(* Fast Mode's ordering layer, on top of an abstract Raft log.              *)
(*                                                                         *)
(* Three claims of the design document are checked here:                    *)
(*                                                                         *)
(*   I2  a fast quorum is a majority AND contains the current leader's      *)
(*       accept, and that accept is released only after the leader has      *)
(*       written the ordering entry            -> FastAck's guard           *)
(*                                                                         *)
(*   flush-before-process                      -> ReadFloor / Read          *)
(*       a read is anchored at max(commit, last flush), so it cannot be     *)
(*       served before the ordering entries of already-acknowledged fast    *)
(*       commands have been applied            -> ReadCompleteness          *)
(*                                                                         *)
(*   leader recovery                           -> BecomeLeader / Flush      *)
(*       a new leader orders its own unresolved records plus everything     *)
(*       the voters reported with their votes, before it serves anything    *)
(*                                             -> AckedPresent              *)
(*                                                                         *)
(* Abstractions, stated so the result is not over-read:                     *)
(*                                                                         *)
(*  - Replication copies the leader's whole log in one step. Partial        *)
(*    catch-up is RaftSafety's business; here it would only add states      *)
(*    without adding a way to break the fast layer.                         *)
(*  - Applying is instantaneous: `commit` is the applied prefix. The real   *)
(*    applier lags, which only delays a read, never advances it.            *)
(*  - Accepts are durable the moment they are recorded, and messages are    *)
(*    never lost, only delayed. Loss removes accepts, which removes acks,   *)
(*    which removes obligations: it cannot hide a violation of a property   *)
(*    that quantifies over what was acknowledged.                           *)
(*  - A command id may be proposed on several replicas: that is a client     *)
(*    retry, and the id is what makes it idempotent. Accepts carry the term  *)
(*    of the proposal instance and are merged with `@@`: a nested EXCEPT     *)
(*    into a missing key is silently dropped by TLC, which would model a     *)
(*    cluster with Fast Mode switched off.                                  *)
(*  - Recovery flushes one record per step instead of one batch. More       *)
(*    interleavings, not fewer; the leader serves nothing until it is done. *)
(*                                                                         *)
(* `staleRead` is a monitor: a completed read that missed an acknowledged   *)
(* command sets it, and it never clears. A successful read changes nothing, *)
(* so it costs no states.                                                   *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets, TLC

CONSTANTS Server, Cmd, MaxTerm, MaxLogLen

ASSUME MaxTerm \in Nat /\ MaxLogLen \in Nat

Follower  == "Follower"
Candidate == "Candidate"
Leader    == "Leader"

\* Not a server, and not a command.
Nil == 0
Nop == "nop"

Min(a, b) == IF a < b THEN a ELSE b
Max(a, b) == IF a > b THEN a ELSE b

ServerSymmetry == Permutations(Server)

VARIABLES role, term, vote, log, commit, fast, pend, floor, reported, acked,
          staleRead

vars == <<role, term, vote, log, commit, fast, pend, floor, reported, acked,
          staleRead>>

Quorums == {Q \in SUBSET Server : Cardinality(Q) * 2 > Cardinality(Server)}

Entry(t, c) == [t |-> t, c |-> c]

\* Total indexing, as in RaftSafety: TLC evaluates tuple access eagerly inside
\* a conjunction, so a partial function would raise on an out-of-range guard.
TermAt(s, i) ==
    IF i = 0 THEN 0
    ELSE IF i > Len(log[s]) THEN MaxTerm + 1
    ELSE log[s][i].t

LastIndex(s) == Len(log[s])
LastTerm(s)  == TermAt(s, Len(log[s]))

UpToDate(s, cand) ==
    \/ LastTerm(cand) > LastTerm(s)
    \/ /\ LastTerm(cand) = LastTerm(s)
       /\ LastIndex(cand) >= LastIndex(s)

\* Where this replica's log orders command c; 0 when it does not. The protocol
\* orders a command at most once per log (OrderUnique checks that), so the
\* choice is unambiguous.
OrderIdx(s, c) ==
    IF \E i \in 1 .. Len(log[s]) : log[s][i].c = c
    THEN CHOOSE i \in 1 .. Len(log[s]) : log[s][i].c = c
    ELSE 0

\* The commands a read at this prefix would return.
Cmds(s, n) == {log[s][i].c : i \in 1 .. n} \ {Nop}

\* Accepted here, and not yet settled by a committed ordering entry. This is
\* exactly `fast_unresolved`, and exactly what a vote response carries.
Unresolved(s) ==
    {c \in DOMAIN fast[s] : OrderIdx(s, c) = 0 \/ OrderIdx(s, c) > commit[s]}

\* Who accepted c in the proposal instance of term t. Accepts are term-scoped:
\* a replica refuses a proposer behind its own term, so a retry driven at a
\* higher term is a different instance and its accepts do not join the old
\* one. Counting them together lets a command be acknowledged by a quorum no
\* single proposal ever had -- TLC finds that counterexample.
\*
\* Total accessors again: TLC evaluates function application eagerly inside a
\* conjunction, so a partial lookup would raise on an absent command.
AcceptTerm(f, c) == IF c \in DOMAIN fast[f] THEN fast[f][c] ELSE MaxTerm + 1

Acceptors(c, t) == {f \in Server : AcceptTerm(f, c) = t}

\* Absent, or accepted in an older instance than the one now being driven.
NeedsAccept(f, c, t) == IF c \in DOMAIN fast[f] THEN fast[f][c] < t ELSE TRUE

\* Derivable from the votes themselves: a vote counts only while the voter is
\* still in the candidate's term, which is the check the implementation makes
\* when it counts its election quorum.
VotesFor(s) == {f \in Server : vote[f] = s /\ term[f] = term[s]}

Init ==
    /\ role      = [s \in Server |-> Follower]
    /\ term      = [s \in Server |-> 0]
    /\ vote      = [s \in Server |-> Nil]
    /\ log       = [s \in Server |-> <<>>]
    /\ commit    = [s \in Server |-> 0]
    /\ fast      = [s \in Server |-> [c \in {} |-> 0]]
    /\ pend      = [s \in Server |-> {}]
    /\ floor     = [s \in Server |-> 0]
    /\ reported  = [s \in Server |-> {}]
    /\ acked     = {}
    /\ staleRead = FALSE

\* ---------------------------------------------------------------------
\* Elections. Same shape as RaftSafety, plus the vote response's payload.

Timeout(s) ==
    /\ role[s] \in {Follower, Candidate}
    /\ term[s] < MaxTerm
    /\ term'     = [term EXCEPT ![s] = @ + 1]
    /\ role'     = [role EXCEPT ![s] = Candidate]
    /\ vote'     = [vote EXCEPT ![s] = s]
    /\ floor'    = [floor EXCEPT ![s] = 0]
    /\ pend'     = [pend EXCEPT ![s] = {}]
    /\ reported' = [reported EXCEPT ![s] = {}]
    /\ UNCHANGED <<log, commit, fast, acked, staleRead>>

StepDown(s, t) ==
    /\ t > term[s]
    /\ term'  = [term EXCEPT ![s] = t]
    /\ role'  = [role EXCEPT ![s] = Follower]
    /\ vote'  = [vote EXCEPT ![s] = Nil]
    /\ floor' = [floor EXCEPT ![s] = 0]
    /\ pend'  = [pend EXCEPT ![s] = {}]
    /\ UNCHANGED <<log, commit, fast, reported, acked, staleRead>>

GrantVote(s, cand) ==
    /\ cand # s
    /\ term[cand] = term[s]
    /\ role[cand] = Candidate
    /\ vote[s] \in {Nil, cand}
    /\ UpToDate(s, cand)
    /\ vote'     = [vote EXCEPT ![s] = cand]
    /\ reported' = [reported EXCEPT ![cand] = @ \cup Unresolved(s)]
    /\ UNCHANGED <<role, term, log, commit, fast, pend, floor, acked, staleRead>>

\* The no-op goes in first, then everything this leader must recover: its own
\* unresolved records and the union the voters reported. An election quorum
\* intersects every fast quorum, so nothing acknowledged can be missing from
\* that union unless it is already committed -- and a committed entry is in
\* this candidate's log by the election restriction.
BecomeLeader(s) ==
    /\ role[s] = Candidate
    /\ VotesFor(s) \in Quorums
    /\ Len(log[s]) < MaxLogLen
    /\ log'      = [log EXCEPT ![s] = Append(@, Entry(term[s], Nop))]
    /\ role'     = [role EXCEPT ![s] = Leader]
    /\ floor'    = [floor EXCEPT ![s] = Len(log[s]) + 1]
    /\ pend'     = [pend EXCEPT ![s] =
                       {c \in Unresolved(s) \cup reported[s] : OrderIdx(s, c) = 0}]
    /\ reported' = [reported EXCEPT ![s] = {}]
    /\ UNCHANGED <<term, vote, commit, fast, acked, staleRead>>

\* ---------------------------------------------------------------------
\* The Raft log underneath.

Replicate(s, f) ==
    /\ role[s] = Leader
    /\ f # s
    /\ term[f] <= term[s]
    /\ Len(log[s]) > 0
    /\ log[f] # log[s]
    /\ commit[f] <= Len(log[s])
    /\ \A i \in 1 .. commit[f] : log[f][i] = log[s][i]
    /\ log'   = [log EXCEPT ![f] = log[s]]
    /\ term'  = [term EXCEPT ![f] = term[s]]
    /\ role'  = [role EXCEPT ![f] = Follower]
    /\ vote'  = [vote EXCEPT ![f] = IF term[f] < term[s] THEN Nil ELSE @]
    /\ floor' = [floor EXCEPT ![f] = 0]
    /\ pend'  = [pend EXCEPT ![f] = {}]
    /\ UNCHANGED <<commit, fast, reported, acked, staleRead>>

AdvanceCommit(s) ==
    /\ role[s] = Leader
    /\ LET n == Len(log[s])
       IN /\ n > commit[s]
          /\ log[s][n].t = term[s]
          /\ {f \in Server : log[f] = log[s]} \in Quorums
          /\ commit' = [commit EXCEPT ![s] = n]
    /\ UNCHANGED <<role, term, vote, log, fast, pend, floor, reported, acked,
                   staleRead>>

LearnCommit(f, s) ==
    /\ role[s] = Leader
    /\ f # s
    /\ term[f] = term[s]
    /\ LET c == Min(commit[s], Len(log[f]))
       IN /\ c > commit[f]
          /\ \A i \in 1 .. c : log[f][i] = log[s][i]
          /\ commit' = [commit EXCEPT ![f] = c]
    /\ UNCHANGED <<role, term, vote, log, fast, pend, floor, reported, acked,
                   staleRead>>

\* ---------------------------------------------------------------------
\* Fast Mode.

\* A client proposes on any replica, at that replica's current term. Its own
\* accept is durable at once. A retry at a higher term re-drives the command.
FastPropose(p, c) ==
    /\ NeedsAccept(p, c, term[p])
    /\ fast' = [fast EXCEPT ![p] = (c :> term[p]) @@ fast[p]]
    /\ pend' = [pend EXCEPT ![p] =
                   IF role[p] = Leader /\ OrderIdx(p, c) = 0
                   THEN @ \cup {c} ELSE @]
    /\ UNCHANGED <<role, term, vote, log, commit, floor, reported, acked,
                   staleRead>>

\* A replica accepts a record it has heard about. A proposer behind the
\* acceptor's term is refused -- the implementation will not let a proposer
\* count an accept it cannot vouch for later. Without that refusal a replica
\* could accept a record after it had already voted, and the vote it sent
\* would not carry it. A proposer ahead of the acceptor's term makes it step
\* down first, as every message does. On the leader an accept is also a promise
\* to order the command, so it joins the pending flush.
FastAccept(f, p, c) ==
    /\ f # p
    /\ term[p] >= term[f]
    /\ c \in DOMAIN fast[p]
    /\ NeedsAccept(f, c, term[p])
    /\ fast' = [fast EXCEPT ![f] = (c :> term[p]) @@ fast[f]]
    /\ term' = [term EXCEPT ![f] = term[p]]
    /\ role' = [role EXCEPT ![f] = IF term[p] > term[f] THEN Follower ELSE @]
    /\ vote' = [vote EXCEPT ![f] = IF term[p] > term[f] THEN Nil ELSE @]
    /\ floor' = [floor EXCEPT ![f] = IF term[p] > term[f] THEN 0 ELSE @]
    /\ pend' = [pend EXCEPT ![f] =
                   IF term[p] > term[f] THEN {}
                   ELSE IF role[f] = Leader /\ OrderIdx(f, c) = 0
                        THEN @ \cup {c} ELSE @]
    /\ UNCHANGED <<log, commit, reported, acked, staleRead>>

\* One ordering entry per step. The floor rises to the end of the flush: that
\* is the index a read requested from now on must wait for.
Flush(s, c) ==
    /\ role[s] = Leader
    /\ c \in pend[s]
    /\ OrderIdx(s, c) = 0
    /\ Len(log[s]) < MaxLogLen
    /\ log'   = [log EXCEPT ![s] = Append(@, Entry(term[s], c))]
    /\ pend'  = [pend EXCEPT ![s] = @ \ {c}]
    /\ floor' = [floor EXCEPT ![s] = Len(log[s]) + 1]
    /\ UNCHANGED <<role, term, vote, commit, fast, reported, acked, staleRead>>

\* The answer to the client. A majority accepted, and the leader of this term
\* accepted AND has already written the ordering entry: the accept response is
\* released after the flush, never before. "After the flush" is the floor
\* conjunct, not merely "the entry exists" -- a consensus-mode append also
\* puts the command in the log, but it does not raise the floor, and TLC finds
\* the stale read that distinction prevents. Drop either conjunct and it finds
\* one too.
FastAck(p, c) ==
    /\ c \notin acked
    /\ LET t == AcceptTerm(p, c)
       IN /\ t <= MaxTerm
          /\ Acceptors(c, t) \in Quorums
          /\ \E L \in Server :
                /\ role[L] = Leader
                /\ term[L] = t
                /\ AcceptTerm(L, c) = t
                /\ OrderIdx(L, c) > 0
                /\ floor[L] >= OrderIdx(L, c)
    /\ acked' = acked \cup {c}
    /\ UNCHANGED <<role, term, vote, log, commit, fast, pend, floor, reported,
                   staleRead>>

\* Consensus mode on the leader. flush-before-process: the pending ordering
\* entries go in first, so the new entry lands above them.
Propose(s, c) ==
    /\ role[s] = Leader
    /\ pend[s] = {}
    /\ OrderIdx(s, c) = 0
    /\ Len(log[s]) < MaxLogLen
    /\ log' = [log EXCEPT ![s] = Append(@, Entry(term[s], c))]
    /\ UNCHANGED <<role, term, vote, commit, fast, pend, floor, reported, acked,
                   staleRead>>

SlowAck(s, c) ==
    /\ role[s] = Leader
    /\ c \notin acked
    /\ OrderIdx(s, c) > 0
    /\ OrderIdx(s, c) <= commit[s]
    /\ acked' = acked \cup {c}
    /\ UNCHANGED <<role, term, vote, log, commit, fast, pend, floor, reported,
                   staleRead>>

\* ---------------------------------------------------------------------
\* A linearizable read. The quorum of servers still in this term is the
\* ReadIndex heartbeat round; the anchor is max(commit, floor), clamped to the
\* log because a leadership change may have cut the tail an earlier flush
\* wrote. The read is served only once the anchor is applied.

ReadFloor(s) == Max(commit[s], Min(floor[s], Len(log[s])))

\* A leader that could actually serve: recovery done, and a majority still in
\* its term -- the ReadIndex heartbeat round. A deposed leader that has not
\* heard the news yet fails the quorum, because the quorum that elected its
\* successor intersects every quorum.
Serving(s) ==
    /\ role[s] = Leader
    /\ pend[s] = {}
    /\ {f \in Server : term[f] = term[s]} \in Quorums

Read(s) ==
    /\ Serving(s)
    /\ commit[s] >= ReadFloor(s)
    /\ staleRead' = IF acked \subseteq Cmds(s, commit[s]) THEN staleRead ELSE TRUE
    /\ UNCHANGED <<role, term, vote, log, commit, fast, pend, floor, reported,
                   acked>>

Next ==
    \/ \E s \in Server :
        \/ Timeout(s)
        \/ BecomeLeader(s)
        \/ AdvanceCommit(s)
        \/ Read(s)
        \/ \E c \in Cmd : Flush(s, c)
        \/ \E c \in Cmd : Propose(s, c)
        \/ \E c \in Cmd : SlowAck(s, c)
        \/ \E t \in 1 .. MaxTerm : StepDown(s, t)
        \/ \E f \in Server : Replicate(s, f)
        \/ \E f \in Server : LearnCommit(f, s)
    \/ \E p \in Server : \E c \in Cmd :
        \/ FastPropose(p, c)
        \/ FastAck(p, c)
        \/ \E f \in Server : FastAccept(f, p, c)
    \/ \E s, cand \in Server : GrantVote(s, cand)

Spec == Init /\ [][Next]_vars

\* ---------------------------------------------------------------------
\* flush-before-process: no completed read ever missed a command some client
\* was already told was committed.
ReadCompleteness == ~staleRead

\* leader recovery: a leader that has finished recovering and can serve holds
\* an ordering entry for every acknowledged command, fast or consensus.
AckedPresent ==
    \A s \in Server : Serving(s) => \A c \in acked : OrderIdx(s, c) > 0

\* The assumption OrderIdx rests on.
OrderUnique ==
    \A s \in Server : \A c \in Cmd :
        Cardinality({i \in 1 .. Len(log[s]) : log[s][i].c = c}) <= 1

ElectionSafety ==
    \A s1, s2 \in Server :
        role[s1] = Leader /\ role[s2] = Leader /\ term[s1] = term[s2] => s1 = s2

CommitSafety ==
    \A s1, s2 \in Server :
        \A i \in 1 .. Min(commit[s1], commit[s2]) : log[s1][i] = log[s2][i]

CommitBounded == \A s \in Server : commit[s] <= Len(log[s])

THEOREM Spec => [](ReadCompleteness /\ AckedPresent /\ OrderUnique
                   /\ ElectionSafety /\ CommitSafety /\ CommitBounded)
===========================================================================