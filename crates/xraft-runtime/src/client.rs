//! Client routing and exactly-once retries.
//!
//! A [`Client`] owns one session — a `client` id and a monotonic sequence — and
//! a set of replicas of one group. Every command it submits carries its
//! `(client, seq)`, so a retry after a timeout, a lost answer or a leader change
//! is recognised by the replicas and executed **once**: the retry is answered
//! with [`ProposalOk::duplicate`] instead of running the command again.
//!
//! ```text
//! propose(data) ─▶ take seq ─▶ cached leader ──ok──────────────▶ ProposalOk
//!                              │ NotLeader{hint} ─▶ follow hint ─┐
//!                              │ timeout / dropped ─▶ same seq ──┤ retry
//!                              │ not running / overloaded ───────┘
//!                              └ deadline reached ─▶ last error
//! ```
//!
//! The routing state (leader cache, sequence) is mutable, so a `Client` is a
//! per-thread object: give each thread its own with a distinct `client` id, or
//! share one behind a mutex. Two clients must never share a `client` id.
//!
//! # What the guarantee covers
//!
//! Deduplication is exact within [`xraft_core::SESSION_WINDOW`] sequences of a
//! client's highest one; beyond that the past is forgotten and an ancient retry
//! would run again. A command abandoned at the deadline keeps its sequence: it
//! may still commit afterwards, so the id is never reused for another command.
#![forbid(unsafe_code)]

use std::sync::Arc;
use std::time::{Duration, Instant};

use xraft_core::{Backoff, CommandId, Error, Result, StateMachine};

use crate::{GroupHandle, NodeHandle, Proposal, ProposalOk, Read};

/// The part of a replica a client needs. Implemented by [`NodeHandle`] (one
/// group in a process) and [`GroupHandle`] (one group of a multi-group server),
/// so the routing and retry loop is written once.
pub trait Replica {
    /// This replica's node id.
    fn id(&self) -> u64;
    /// Highest-term leader this replica knows of.
    fn leader_id(&self) -> Option<u64>;
    /// `false` once the replica crashed, halted or was closed: a client moves
    /// on to another one instead of retrying a dead handle.
    fn running(&self) -> bool;

    fn is_leader(&self) -> bool {
        self.leader_id() == Some(self.id())
    }

    /// Submit a command identified by a client session; see
    /// [`NodeHandle::propose_session`].
    fn propose_session(&self, id: CommandId, data: Vec<u8>) -> Result<Proposal>;

    /// Linearizable read against the state machine as `&dyn StateMachine`; a
    /// typed machine is reached through [`StateMachine::as_any`].
    fn read_dyn<T: Send + 'static>(
        &self,
        f: impl FnOnce(&dyn StateMachine) -> T + Send + 'static,
    ) -> Result<Read<T>>;
}

impl<SM: StateMachine + Send + 'static> Replica for NodeHandle<SM> {
    fn id(&self) -> u64 {
        NodeHandle::id(self)
    }

    fn leader_id(&self) -> Option<u64> {
        NodeHandle::leader_id(self)
    }

    fn running(&self) -> bool {
        NodeHandle::running(self)
    }

    fn propose_session(&self, id: CommandId, data: Vec<u8>) -> Result<Proposal> {
        NodeHandle::propose_session(self, id, data)
    }

    fn read_dyn<T: Send + 'static>(
        &self,
        f: impl FnOnce(&dyn StateMachine) -> T + Send + 'static,
    ) -> Result<Read<T>> {
        NodeHandle::read(self, move |sm: &SM| f(sm))
    }
}

impl Replica for GroupHandle {
    fn id(&self) -> u64 {
        GroupHandle::id(self)
    }

    fn leader_id(&self) -> Option<u64> {
        GroupHandle::leader_id(self)
    }

    fn running(&self) -> bool {
        GroupHandle::running(self)
    }

    fn propose_session(&self, id: CommandId, data: Vec<u8>) -> Result<Proposal> {
        GroupHandle::propose_session(self, id, data)
    }

    fn read_dyn<T: Send + 'static>(
        &self,
        f: impl FnOnce(&dyn StateMachine) -> T + Send + 'static,
    ) -> Result<Read<T>> {
        GroupHandle::read(self, f)
    }
}

/// Monotonic `(client, seq)` issuer for one client session. Usable on its own
/// with [`NodeHandle::propose_session`] or [`NodeHandle::propose_fast`]; a
/// [`Client`] keeps one internally.
#[derive(Debug, Clone)]
pub struct SessionSeq {
    client: u64,
    next: u64,
}

impl SessionSeq {
    /// A fresh session. Pick a `client` id no other live client uses — a new
    /// one after a client restart, since the old session's sequences may still
    /// be in flight.
    pub fn new(client: u64) -> Self {
        SessionSeq { client, next: 1 }
    }

    pub fn client(&self) -> u64 {
        self.client
    }

    /// Take the next id. An id handed out is never handed out again, even if
    /// its command was abandoned: the command may still commit, and reusing
    /// its id would make the next one a silent duplicate.
    pub fn next_id(&mut self) -> CommandId {
        let id = CommandId {
            client: self.client,
            seq: self.next,
        };
        self.next += 1;
        id
    }
}

/// Retry budget of a [`Client`].
#[derive(Debug, Clone)]
pub struct ClientOptions {
    /// Total budget for one command, over every attempt and every replica.
    pub deadline: Duration,
    /// How long one attempt waits before trying again — same sequence,
    /// possibly another replica. Bounds a leader that died without telling
    /// anyone: its waiter would otherwise never complete.
    pub attempt: Duration,
    /// Base pause after an attempt that failed immediately (not the leader, not
    /// running, shedding load), so a cluster with no leader is not spun on. The
    /// actual pause grows exponentially from here with equal jitter (§37), up to
    /// [`ClientOptions::backoff_cap`].
    pub backoff: Duration,
    /// Ceiling of the exponential backoff. A persistent failure (no leader for a
    /// whole election) backs off toward this instead of hammering at the base.
    pub backoff_cap: Duration,
}

impl Default for ClientOptions {
    fn default() -> Self {
        ClientOptions {
            deadline: Duration::from_secs(5),
            attempt: Duration::from_millis(500),
            backoff: Duration::from_millis(2),
            backoff_cap: Duration::from_millis(500),
        }
    }
}

/// A client of one Raft group: routes to the leader, retries with the same
/// session id, and reads linearizably through the same routing.
pub struct Client<R> {
    replicas: Vec<R>,
    /// Index of the replica the next attempt goes to first.
    leader: usize,
    seq: SessionSeq,
    opts: ClientOptions,
    /// Exponential + equal-jitter pause between immediate retries (§37), seeded
    /// by the client id so distinct clients de-synchronize yet stay replayable.
    backoff: Backoff,
}

impl<R: Replica> Client<R> {
    pub fn new(client: u64, replicas: Vec<R>) -> Result<Self> {
        Self::with_options(client, replicas, ClientOptions::default())
    }

    pub fn with_options(client: u64, replicas: Vec<R>, opts: ClientOptions) -> Result<Self> {
        if replicas.is_empty() {
            return Err(Error::InvalidConfig(
                "a client needs at least one replica".into(),
            ));
        }
        Ok(Client {
            replicas,
            leader: 0,
            seq: SessionSeq::new(client),
            backoff: Backoff::new(opts.backoff, opts.backoff_cap, client),
            opts,
        })
    }

    /// The replica the next attempt starts with: the last one that answered,
    /// or the best guess after a failure. May be stale — that costs one round.
    pub fn leader(&self) -> u64 {
        self.replicas[self.leader].id()
    }

    /// Commit one command, retrying until it is committed or the deadline
    /// passes. `duplicate` in the answer means an earlier attempt of this same
    /// command had already executed it.
    ///
    /// Giving up does not undo the command: an attempt that reached a quorum
    /// still commits, exactly once.
    pub fn propose(&mut self, data: Vec<u8>) -> Result<ProposalOk> {
        let id = self.seq.next_id();
        self.retry(|r, budget| r.propose_session(id, data.clone())?.wait_timeout(budget))
    }

    /// Linearizable read, routed and retried like a proposal. `f` runs on the
    /// apply thread of whichever replica serves the read, once per attempt.
    pub fn read<T, F>(&mut self, f: F) -> Result<(T, u64)>
    where
        T: Send + 'static,
        F: Fn(&dyn StateMachine) -> T + Send + Sync + 'static,
    {
        let f = Arc::new(f);
        self.retry(|r, budget| {
            let f = f.clone();
            r.read_dyn(move |sm| f(sm))?.wait_timeout(budget)
        })
    }

    /// Run one attempt at a time against the cached replica until it succeeds,
    /// the deadline passes, or the error is one no retry can fix.
    fn retry<T>(&mut self, mut attempt: impl FnMut(&R, Duration) -> Result<T>) -> Result<T> {
        let start = Instant::now();
        // Each command starts its retry budget at the base delay.
        self.backoff.reset();
        loop {
            let left = self.opts.deadline.saturating_sub(start.elapsed());
            if left.is_zero() {
                return Err(Error::ProposalDropped);
            }
            let budget = left.min(self.opts.attempt);
            let err = match attempt(&self.replicas[self.leader], budget) {
                Ok(v) => return Ok(v),
                Err(e) => e,
            };
            // A retry is free of consequences only for the failures below; a
            // halted group or a refused command is the caller's answer.
            let immediate = match &err {
                Error::NotLeader { leader_hint } => {
                    self.route(*leader_hint);
                    true
                }
                Error::NotStarted => {
                    self.route(None);
                    true
                }
                // The leader is shedding load: stay with it and back off,
                // another replica would only answer `NotLeader`.
                Error::Overloaded => true,
                // Timed out, or the entry was overwritten by a new leader.
                // Keep the cache: the next attempt either joins the submission
                // still in flight here, or is told who leads now.
                Error::ProposalDropped => false,
                _ => return Err(err),
            };
            let left = self.opts.deadline.saturating_sub(start.elapsed());
            if left.is_zero() {
                return Err(err);
            }
            if immediate {
                // Exponential + equal jitter, clamped to the remaining deadline so
                // a backoff never eats the command's total budget (§37.2).
                std::thread::sleep(self.backoff.next_wait().min(left));
            }
        }
    }

    /// Pick the replica to try next: the hint if we host it, else a live
    /// replica that claims leadership, else one that knows a leader we host,
    /// else the next one in order so a dead leader is not retried forever.
    fn route(&mut self, hint: Option<u64>) {
        let n = self.replicas.len();
        let at = self.leader;
        if let Some(h) = hint {
            if let Some(i) = self
                .replicas
                .iter()
                .position(|r| r.running() && r.id() == h)
            {
                if i != at {
                    self.leader = i;
                    return;
                }
            }
        }
        for k in 1..=n {
            let i = (at + k) % n;
            if self.replicas[i].running() && self.replicas[i].is_leader() {
                self.leader = i;
                return;
            }
        }
        for k in 1..=n {
            let i = (at + k) % n;
            if !self.replicas[i].running() {
                continue;
            }
            if let Some(l) = self.replicas[i].leader_id() {
                if let Some(j) = self
                    .replicas
                    .iter()
                    .position(|r| r.running() && r.id() == l)
                {
                    self.leader = j;
                    return;
                }
            }
        }
        self.leader = (at + 1) % n;
    }
}
