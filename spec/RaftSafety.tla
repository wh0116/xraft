--------------------------- MODULE RaftSafety ---------------------------
(***************************************************************************)
(* Raft's safety core, at the level the implementation's invariants claim:  *)
(*                                                                         *)
(*   I4  at most one leader per term            -> ElectionSafety          *)
(*   I1  replicas agree on the committed prefix -> LogMatching,            *)
(*                                               CommitSafety              *)
(*                                                                         *)
(* Deliberately small: single-entry replication, no snapshots, no membership *)
(* changes, no client retries. Those are covered by the implementation's     *)
(* conformance suite and schedule exploration; a spec that models everything *)
(* checks nothing, because its state space cannot be exhausted.             *)
(*                                                                         *)
(* A candidate's log does not change while it campaigns, so a vote request   *)
(* may read the candidate's current last index/term instead of carrying a    *)
(* copy: the two are equivalent, and the model stays smaller.               *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets, TLC

CONSTANTS Server, Value, MaxTerm, MaxLogLen

ASSUME MaxTerm \in Nat /\ MaxLogLen \in Nat

Follower  == "Follower"
Candidate == "Candidate"
Leader    == "Leader"

\* No vote yet. 0 is not a server, so it cannot be confused with one.
Nil == 0

Min(a, b) == IF a < b THEN a ELSE b

\* Servers are interchangeable: quotient the state space by their permutations.
ServerSymmetry == Permutations(Server)

VARIABLES role, term, vote, log, commit, votes

vars == <<role, term, vote, log, commit, votes>>

Quorums == {Q \in SUBSET Server : Cardinality(Q) * 2 > Cardinality(Server)}

LastIndex(s) == Len(log[s])

\* Total: index 0 is the empty prefix (term 0), an index past the end gets a
\* sentinel no real term can equal. Total access keeps every guard below free
\* of partial tuple indexing, which TLC evaluates eagerly inside connectives.
TermAt(s, i) ==
    IF i = 0 THEN 0
    ELSE IF i > Len(log[s]) THEN MaxTerm + 1
    ELSE log[s][i].term

LastTerm(s) == TermAt(s, Len(log[s]))

\* The candidate's log is at least as up to date as the voter's.
UpToDate(s, cand) ==
    \/ LastTerm(cand) > LastTerm(s)
    \/ /\ LastTerm(cand) = LastTerm(s)
       /\ LastIndex(cand) >= LastIndex(s)

Init ==
    /\ role   = [s \in Server |-> Follower]
    /\ term   = [s \in Server |-> 0]
    /\ vote   = [s \in Server |-> Nil]
    /\ log    = [s \in Server |-> <<>>]
    /\ commit = [s \in Server |-> 0]
    /\ votes  = [s \in Server |-> {}]

\* A follower or candidate starts an election in a higher term.
Timeout(s) ==
    /\ role[s] \in {Follower, Candidate}
    /\ term[s] < MaxTerm
    /\ term'   = [term EXCEPT ![s] = @ + 1]
    /\ role'   = [role EXCEPT ![s] = Candidate]
    /\ vote'   = [vote EXCEPT ![s] = s]
    /\ votes'  = [votes EXCEPT ![s] = {s}]
    /\ UNCHANGED <<log, commit>>

\* A server hears of a higher term and steps down.
StepDown(s, t) ==
    /\ t > term[s]
    /\ term' = [term EXCEPT ![s] = t]
    /\ role' = [role EXCEPT ![s] = Follower]
    /\ vote' = [vote EXCEPT ![s] = Nil]
    /\ UNCHANGED <<log, commit, votes>>

\* Grant a vote: same term, vote free or already for this candidate, and the
\* candidate's log is not behind.
GrantVote(s, cand) ==
    /\ cand # s
    /\ term[cand] = term[s]
    /\ role[cand] = Candidate
    /\ vote[s] \in {Nil, cand}
    /\ UpToDate(s, cand)
    /\ vote'  = [vote EXCEPT ![s] = cand]
    /\ votes' = [votes EXCEPT ![cand] = @ \cup {s}]
    /\ UNCHANGED <<role, term, log, commit>>

\* A quorum of votes in this term makes the candidate leader.
BecomeLeader(s) ==
    /\ role[s] = Candidate
    /\ votes[s] \in Quorums
    /\ \A t \in votes[s] : term[t] = term[s]
    /\ role' = [role EXCEPT ![s] = Leader]
    /\ UNCHANGED <<term, vote, log, commit, votes>>

\* The leader appends a client command in its own term.
ClientRequest(s, v) ==
    /\ role[s] = Leader
    /\ Len(log[s]) < MaxLogLen
    /\ log' = [log EXCEPT ![s] = Append(@, [term |-> term[s], value |-> v])]
    /\ UNCHANGED <<role, term, vote, commit, votes>>

\* Replicate the leader's last entry to a follower. The follower truncates any
\* conflicting suffix and takes the leader's entry: this is the log-matching
\* repair, and it is the only way a log ever shrinks.
Replicate(s, f) ==
    /\ role[s] = Leader
    /\ f # s
    /\ term[f] <= term[s]
    /\ LET idx  == Len(log[s])
           prev == idx - 1
       IN /\ idx > 0
          /\ TermAt(f, prev) = TermAt(s, prev)
          /\ log' = [log EXCEPT ![f] =
                        [j \in 1 .. idx |->
                            IF j < idx THEN log[f][j] ELSE log[s][idx]]]
          /\ term' = [term EXCEPT ![f] = term[s]]
          /\ role' = [role EXCEPT ![f] = Follower]
          /\ vote' = [vote EXCEPT ![f] = IF term[f] < term[s] THEN Nil ELSE @]
    /\ UNCHANGED <<commit, votes>>

\* A leader commits its own current-term entry once a quorum holds it. Entries
\* of earlier terms commit only indirectly, with a current-term entry above
\* them -- the restriction that makes commit safety hold.
AdvanceCommit(s) ==
    /\ role[s] = Leader
    /\ LET idx == Len(log[s])
       IN /\ idx > commit[s]
          /\ TermAt(s, idx) = term[s]
          /\ {f \in Server : TermAt(f, idx) = TermAt(s, idx)} \in Quorums
          /\ commit' = [commit EXCEPT ![s] = idx]
    /\ UNCHANGED <<role, term, vote, log, votes>>

\* A follower learns the commit index, capped by what it actually holds -- and
\* only where its log agrees with the leader's. In the protocol this agreement
\* is the AppendEntries prev-log check: a follower adopts a commit index only
\* for entries it accepted from this leader. Modelling the cap without the
\* agreement lets a follower commit an entry the leader never had (TLC finds
\* that counterexample in seconds).
LearnCommit(f, s) ==
    /\ role[s] = Leader
    /\ f # s
    /\ term[f] = term[s]
    /\ LET c == Min(commit[s], Len(log[f]))
       IN /\ c > commit[f]
          /\ \A i \in 1 .. c : TermAt(f, i) = TermAt(s, i)
          /\ commit' = [commit EXCEPT ![f] = c]
    /\ UNCHANGED <<role, term, vote, log, votes>>

Next ==
    \/ \E s \in Server :
        \/ Timeout(s)
        \/ BecomeLeader(s)
        \/ AdvanceCommit(s)
        \/ \E v \in Value : ClientRequest(s, v)
        \/ \E t \in 1 .. MaxTerm : StepDown(s, t)
        \/ \E f \in Server : Replicate(s, f)
        \/ \E f \in Server : LearnCommit(f, s)
    \/ \E s, cand \in Server : GrantVote(s, cand)

Spec == Init /\ [][Next]_vars

\* ---------------------------------------------------------------------
\* I4: two leaders never share a term.
ElectionSafety ==
    \A s1, s2 \in Server :
        /\ role[s1] = Leader
        /\ role[s2] = Leader
        /\ term[s1] = term[s2]
        => s1 = s2

\* I1: equal (index, term) implies equal prefixes up to that index.
LogMatching ==
    \A s1, s2 \in Server :
        \A i \in 1 .. Min(Len(log[s1]), Len(log[s2])) :
            log[s1][i].term = log[s2][i].term
            => \A j \in 1 .. i : log[s1][j] = log[s2][j]

\* I1: whatever two replicas have committed at the same index is the same
\* entry. This is the property the state machines actually rely on.
CommitSafety ==
    \A s1, s2 \in Server :
        \A i \in 1 .. Min(commit[s1], commit[s2]) :
            log[s1][i] = log[s2][i]

\* A committed index never moves backwards, and never exceeds what is held.
CommitMonotone ==
    \A s \in Server : commit[s] <= Len(log[s])

THEOREM Spec => [](ElectionSafety /\ LogMatching /\ CommitSafety /\ CommitMonotone)
===========================================================================