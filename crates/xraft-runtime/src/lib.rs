//! Threaded driver for XRaft: one [`Node`] (one Raft group) or, through the
//! shared-worker runtime in [`runtime`], many groups in one process.
//!
//! ```text
//! client ──propose/read──▶ ┌──────────────┐ ──Ready──▶ ┌──────────────┐
//!                          │  raft worker │ ◀─ack───── │ apply thread │──▶ StateMachine
//! peers ──inbound────────▶ │ step/tick/   │            └──────────────┘
//!        ◀──outbound────── │ ready        │ ──SyncBatch─▶ ┌───────────────┐
//!                          └──────────────┘ ◀─Durable─── │  sync pool     │──▶ fsync
//!                                                     └───────────────┘
//! ```
//!
//! The raft worker runs [`RaftNode`] and does nothing that can block for more
//! than a few microseconds: no fsync (the sync pool runs the batch produced by
//! `prepare_sync`), no state machine work (the apply thread owns it), no
//! waiting on the network (the transport queues or drops). Proposals and reads
//! are answered through channels; a proposal completes when its entry has been
//! applied and still carries the term it was proposed under.
//!
//! A `Node` is the one-group case of the runtime — one worker, one apply
//! thread, one fsync thread — so everything a process hosts runs on the same
//! code path; see [`ServerConfig`] for the knobs a multi-group host sets.
#![forbid(unsafe_code)]

pub mod admin;
pub mod balance;
pub mod client;
#[cfg(feature = "migration")]
pub mod cluster;
pub mod controller;
pub mod export;
pub mod frontend;
pub mod fsync_probe;
pub mod meta;
pub mod metrics;
#[cfg(feature = "migration")]
pub mod migrate;
mod migration_net;
pub mod runtime;
#[cfg(feature = "migration")]
pub mod scheduler;
mod server;
pub mod shard;

/// TLS primitives shared by the peer transport and the frontend/admin endpoints
/// (`tls` feature). Re-exported so callers have one path to `TlsConfig`.
#[cfg(feature = "tls")]
pub use xraft_transport::tls;

use std::sync::atomic::Ordering;
use std::sync::mpsc::{channel, sync_channel, Receiver, RecvTimeoutError};
use std::sync::Arc;
use std::time::Duration;

pub use meta::{
    MemberEntry, MetaOp, MetaRouter, MetaTable, Migration, MigrationOp, MigrationPhase, Quota,
    Tenant,
};
pub use metrics::{Metrics, MetricsSnapshot};
pub use runtime::{GroupOptions, ServerConfig};
use runtime::{Runtime, Shared};
pub use server::{GroupHandle, Server, ServerMetricsSnapshot};
pub use shard::{ShardOp, ShardRouter, ShardTable};
use xraft_core::message::Message;
use xraft_core::{
    Command, CommandId, ConfChange, Config, Error, LogStore, Membership, Result, StateMachine,
    Transport,
};

/// Everything the driver needs beyond the raft protocol config.
#[derive(Debug, Clone)]
pub struct NodeConfig {
    pub raft: Config,
    /// Wall-clock duration of one raft tick.
    pub tick: Duration,
    /// Take a snapshot once this many applied entries accumulate beyond the
    /// current snapshot. `0` disables this dimension.
    pub snapshot_entries: u64,
    /// Take a snapshot once this many applied *bytes* accumulate beyond the
    /// current snapshot; whichever dimension is reached first triggers it.
    /// Entry counts alone let a large-value workload build a much bigger image
    /// than a small-value one. `0` disables this dimension.
    pub snapshot_bytes: u64,
    /// Refuse new proposals while `commit - applied` exceeds this. Protects the
    /// raft worker from an unbounded apply backlog; clients retry.
    pub max_apply_lag: u64,
    /// Refuse new proposals while the bytes handed to the applier but not yet
    /// applied, plus the incoming batch, exceed this — the backlog bound in
    /// *memory*, which the entry bound cannot give for large values. `0`
    /// disables it.
    pub max_apply_bytes: u64,
    /// A proposal that has not applied within this window fails with
    /// [`Error::ProposalDropped`]. Bounds the pending map when a leader is
    /// deposed and its entries are never committed nor overwritten.
    pub proposal_timeout: Duration,
    /// In-memory log window in entries / bytes served without touching the store.
    pub cache_entries: usize,
    pub cache_bytes: usize,
    /// Messages the raft worker handles per iteration before the tick is serviced.
    pub max_messages_per_loop: usize,
    /// Messages the worker's inbox holds; a client sees [`Error::Overloaded`]
    /// when it is full.
    pub inbox_capacity: usize,
}

impl Default for NodeConfig {
    fn default() -> Self {
        NodeConfig {
            raft: Config::new(1, vec![1]),
            tick: Duration::from_millis(10),
            snapshot_entries: 10_000,
            snapshot_bytes: 16 << 20,
            max_apply_lag: 100_000,
            max_apply_bytes: 64 << 20,
            proposal_timeout: Duration::from_secs(30),
            cache_entries: 65_536,
            cache_bytes: 32 << 20,
            max_messages_per_loop: 1024,
            inbox_capacity: 16_384,
        }
    }
}

/// Where decoded inbound messages from the transport go: `(group, message)`.
pub type Sink = Box<dyn Fn(u64, Message) -> bool + Send + Sync>;

/// Builds the transport once the inbound sink exists.
pub type TransportFactory = Box<dyn FnOnce(Sink) -> std::io::Result<Arc<dyn Transport>> + Send>;

/// A committed proposal: every entry in `[first_index, last_index]` has been
/// applied on this node under `term`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ProposalOk {
    pub first_index: u64,
    pub last_index: u64,
    pub term: u64,
    /// The command carried a session id that this replica had already applied,
    /// so it was **not** executed again. The answer is still success: the
    /// command is committed. The indices describe the entry that carried this
    /// attempt (or the in-flight one it joined), not the original execution.
    pub duplicate: bool,
}

/// A completed membership change: the configuration entry has been applied and
/// the cluster has left any joint configuration it introduced.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConfChangeOk {
    /// Index of the entry the change was proposed as.
    pub index: u64,
    /// The configuration in effect once the change completed.
    pub membership: Membership,
}

/// Completion handle for a membership change.
pub struct ConfChangeProposal {
    rx: Receiver<Result<ConfChangeOk>>,
}

impl ConfChangeProposal {
    pub fn wait(self) -> Result<ConfChangeOk> {
        self.rx.recv().unwrap_or(Err(Error::NotStarted))
    }

    pub fn wait_timeout(self, d: Duration) -> Result<ConfChangeOk> {
        match self.rx.recv_timeout(d) {
            Ok(r) => r,
            Err(RecvTimeoutError::Timeout) => Err(Error::ProposalDropped),
            Err(RecvTimeoutError::Disconnected) => Err(Error::NotStarted),
        }
    }
}

/// Completion handle for a proposal.
pub struct Proposal {
    rx: Receiver<Result<ProposalOk>>,
}

impl Proposal {
    /// Block until the proposal applies or fails.
    pub fn wait(self) -> Result<ProposalOk> {
        self.rx.recv().unwrap_or(Err(Error::NotStarted))
    }

    /// Like [`Proposal::wait`], but give up after `d` with [`Error::ProposalDropped`].
    pub fn wait_timeout(self, d: Duration) -> Result<ProposalOk> {
        match self.rx.recv_timeout(d) {
            Ok(r) => r,
            Err(RecvTimeoutError::Timeout) => Err(Error::ProposalDropped),
            Err(RecvTimeoutError::Disconnected) => Err(Error::NotStarted),
        }
    }

    pub fn try_recv(&self) -> Option<Result<ProposalOk>> {
        self.rx.try_recv().ok()
    }

    /// Wait up to `d` for the completion, without consuming the handle. `None`
    /// means the wait expired. A host multiplexing many proposals blocks on one
    /// of them with this: a sleep-based poll would add the platform's timer
    /// granularity to every answer.
    pub fn recv_timeout(&self, d: Duration) -> Option<Result<ProposalOk>> {
        match self.rx.recv_timeout(d) {
            Ok(r) => Some(r),
            Err(RecvTimeoutError::Timeout) => None,
            Err(RecvTimeoutError::Disconnected) => Some(Err(Error::NotStarted)),
        }
    }
}

/// Completion handle for a linearizable read; carries the read index observed.
pub struct Read<T> {
    rx: Receiver<Result<(T, u64)>>,
}

/// A fast-committed command: a majority including the leader accepted it
/// durably, so it is committed; the Raft log assigns its place (and the state
/// machine executes it) shortly after, without the client waiting for that.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FastOk {
    pub id: CommandId,
}

/// Completion handle for a [`NodeHandle::propose_fast`].
pub struct FastProposal {
    rx: Receiver<Result<FastOk>>,
}

impl FastProposal {
    /// Block until the command is fast-committed or fails.
    pub fn wait(self) -> Result<FastOk> {
        self.rx.recv().unwrap_or(Err(Error::NotStarted))
    }

    /// Like [`FastProposal::wait`], but give up after `d` with
    /// [`Error::ProposalDropped`]. Giving up does not undo the command: if
    /// it was accepted by a quorum it still executes, exactly once.
    pub fn wait_timeout(self, d: Duration) -> Result<FastOk> {
        match self.rx.recv_timeout(d) {
            Ok(r) => r,
            Err(RecvTimeoutError::Timeout) => Err(Error::ProposalDropped),
            Err(RecvTimeoutError::Disconnected) => Err(Error::NotStarted),
        }
    }
}

impl<T> Read<T> {
    pub fn wait(self) -> Result<(T, u64)> {
        self.rx.recv().unwrap_or(Err(Error::NotStarted))
    }

    /// The completion if it has arrived, without blocking. A host serving many
    /// reads on one thread polls with this instead of blocking per read.
    pub fn try_recv(&self) -> Option<Result<(T, u64)>> {
        self.rx.try_recv().ok()
    }

    /// Wait up to `d` without consuming the handle; `None` on expiry. See
    /// [`Proposal::recv_timeout`].
    pub fn recv_timeout(&self, d: Duration) -> Option<Result<(T, u64)>> {
        match self.rx.recv_timeout(d) {
            Ok(r) => Some(r),
            Err(RecvTimeoutError::Timeout) => None,
            Err(RecvTimeoutError::Disconnected) => Some(Err(Error::NotStarted)),
        }
    }

    pub fn wait_timeout(self, d: Duration) -> Result<(T, u64)> {
        match self.rx.recv_timeout(d) {
            Ok(r) => r,
            Err(RecvTimeoutError::Timeout) => Err(Error::ProposalDropped),
            Err(RecvTimeoutError::Disconnected) => Err(Error::NotStarted),
        }
    }
}

/// Completion handle for a [`NodeHandle::read_local`].
pub struct LocalRead<T> {
    rx: Receiver<T>,
}

impl<T> LocalRead<T> {
    pub fn wait(self) -> Option<T> {
        self.rx.recv().ok()
    }

    pub fn wait_timeout(self, d: Duration) -> Option<T> {
        self.rx.recv_timeout(d).ok()
    }
}

/// Cheap, cloneable handle for clients of one Raft group. A [`Node`] hands
/// one out for its group; the multi-group runtime hands one out per group.
pub struct NodeHandle<SM> {
    pub(crate) shared: Arc<Shared<SM>>,
}

impl<SM: StateMachine + Send + 'static> NodeHandle<SM> {
    /// The id of this node (the raft config's `id`).
    pub fn id(&self) -> u64 {
        self.shared.id()
    }

    /// The Raft group this handle drives. A `Node` runs group 0.
    pub fn group(&self) -> u64 {
        self.shared.group()
    }

    /// Propose one command. Fails fast with [`Error::NotLeader`] when routed to
    /// a follower, [`Error::Overloaded`] when the apply backlog or the worker's
    /// inbox is over its bound.
    pub fn propose(&self, data: Vec<u8>) -> Result<Proposal> {
        self.propose_batch(vec![data])
    }

    /// Propose several commands as one log batch: one append, one replication
    /// round. The waiter completes when the last entry has applied.
    pub fn propose_batch(&self, batch: Vec<Vec<u8>>) -> Result<Proposal> {
        self.propose_commands(batch.into_iter().map(Command::plain).collect())
    }

    /// Propose a command identified by a client session: retries of the same
    /// `(client, seq)` execute **once**. A retry is answered with
    /// [`ProposalOk::duplicate`] set — success, without running the command
    /// again. Use a fresh `client` after a client restart and a monotonic `seq`
    /// within it; see [`crate::client::Client`] for the routing and retry loop.
    pub fn propose_session(&self, id: CommandId, data: Vec<u8>) -> Result<Proposal> {
        self.propose_commands(vec![Command::session(id, data)])
    }

    /// Propose a mixed batch: commands with a session id are deduplicated,
    /// plain ones are not. One append, one replication round.
    pub fn propose_commands(&self, batch: Vec<Command>) -> Result<Proposal> {
        if batch.is_empty() {
            return Err(Error::InvalidConfig("empty proposal batch".into()));
        }
        if !self.shared.is_running() {
            return Err(self.shared.failure());
        }
        let (tx, rx) = channel();
        self.shared.post(runtime::Msg::Propose { batch, tx })?;
        self.shared
            .metrics
            .proposals
            .fetch_add(1, Ordering::Relaxed);
        Ok(Proposal { rx })
    }

    /// Propose a command through Fast Mode (requires `Config::fast_mode`).
    /// Works on any member, leader or follower: the command is committed once
    /// a majority including the leader has durably accepted it — typically
    /// one round trip from this node to the cluster — and completes then,
    /// *before* the state machine has executed it. A later linearizable read
    /// on any node still observes it: leaders flush accepted commands into
    /// the log before anchoring a read. The command's `(client, seq)` must
    /// be unique per client session; a retry reuses it and executes at most
    /// once. Fails with [`Error::InvalidConfig`] when Fast Mode is off.
    pub fn propose_fast(&self, client: u64, seq: u64, data: Vec<u8>) -> Result<FastProposal> {
        if !self.shared.is_running() {
            return Err(self.shared.failure());
        }
        let (tx, rx) = channel();
        self.shared.post(runtime::Msg::ProposeFast {
            client,
            seq,
            data,
            tx,
        })?;
        self.shared
            .metrics
            .fast_proposals
            .fetch_add(1, Ordering::Relaxed);
        Ok(FastProposal { rx })
    }

    /// Linearizable read: runs `f` against the state machine on the apply
    /// thread once the read index observed at request time has been applied.
    ///
    /// Works on followers too (Follower ReadIndex): the follower asks the
    /// leader for a read index and serves the read from its own replica once
    /// that index is applied, so read throughput scales with the number of
    /// replicas. A leader answers from its lease without a round trip. Fails
    /// with [`Error::NotLeader`] when no leader is known or leadership changes
    /// before the read is anchored — retry on the new leader.
    pub fn read<T: Send + 'static>(
        &self,
        f: impl FnOnce(&SM) -> T + Send + 'static,
    ) -> Result<Read<T>> {
        self.read_with(f, false)
    }

    /// Bounded-stale read: on a follower that heard from the leader within an
    /// election timeout, served from the follower's own applied state at its
    /// last known commit index — no message to anyone. The value is always a
    /// true prefix of the current leader's history (never a deposed leader's
    /// branch), but may miss writes committed within the last
    /// commit-notification latency. Without a lease the call degrades to the
    /// linearizable [`NodeHandle::read`] path, so it never fails where a
    /// linearizable read would not, and never blocks forever.
    pub fn read_stale<T: Send + 'static>(
        &self,
        f: impl FnOnce(&SM) -> T + Send + 'static,
    ) -> Result<Read<T>> {
        self.read_with(f, true)
    }

    fn read_with<T: Send + 'static>(
        &self,
        f: impl FnOnce(&SM) -> T + Send + 'static,
        stale: bool,
    ) -> Result<Read<T>> {
        if !self.shared.is_running() {
            return Err(self.shared.failure());
        }
        let (tx, rx) = channel();
        let tx_fail = tx.clone();
        let run: runtime::ReadRun<SM> = Box::new(move |sm, read_index| {
            let _ = tx.send(Ok((f(sm), read_index)));
        });
        let fail: runtime::ReadFail = Box::new(move |e| {
            let _ = tx_fail.send(Err(e));
        });
        self.shared.post(runtime::Msg::Read { run, fail, stale })?;
        self.shared.metrics.reads.fetch_add(1, Ordering::Relaxed);
        if stale {
            self.shared
                .metrics
                .reads_stale
                .fetch_add(1, Ordering::Relaxed);
        }
        Ok(Read { rx })
    }

    /// Ask the node to take a snapshot at its applied index (no-op when there
    /// is nothing new to cover or one is already in flight).
    pub fn snapshot(&self) -> Result<()> {
        if !self.shared.is_running() {
            return Err(self.shared.failure());
        }
        self.shared.post(runtime::Msg::Snapshot)
    }

    /// Propose a membership change. Completes once the change is applied on
    /// this node and the cluster has left any joint configuration it needed,
    /// i.e. when the new configuration is committed. Fails fast with
    /// [`Error::NotLeader`] on a follower and [`Error::ConfChangePending`] while
    /// another change is in flight.
    pub fn conf_change(&self, cc: ConfChange) -> Result<ConfChangeProposal> {
        if !self.shared.is_running() {
            return Err(self.shared.failure());
        }
        let (tx, rx) = channel();
        self.shared.post(runtime::Msg::ConfChange { cc, tx })?;
        Ok(ConfChangeProposal { rx })
    }

    /// Hand leadership to `to`; see [`xraft_core::RaftNode::transfer_leader`].
    /// Returns once the raft worker accepted the request — refused with
    /// [`Error::NotLeader`] here or [`Error::InvalidConfig`] for a non-voter —
    /// or refused it. The handover itself completes when [`NodeHandle::leader_id`]
    /// reports `to`; until then every proposal here fails with `to` as the
    /// leader hint, and if `to` never catches up this node simply carries on
    /// after one election timeout.
    pub fn transfer_leader(&self, to: u64) -> Result<()> {
        if !self.shared.is_running() {
            return Err(self.shared.failure());
        }
        let (tx, rx) = sync_channel(0);
        self.shared.post(runtime::Msg::TransferLeader { to, tx })?;
        rx.recv().unwrap_or(Err(Error::NotStarted))
    }

    /// The configuration this node currently uses, as last seen by the raft
    /// worker. `None` before the first turn.
    pub fn membership(&self) -> Option<Membership> {
        self.shared.membership()
    }

    /// Non-linearizable local read: runs `f` against whatever this replica has
    /// applied so far, on the apply thread. For diagnostics, tests and
    /// followers; use [`NodeHandle::read`] for anything that must be correct.
    pub fn read_local<T: Send + 'static>(
        &self,
        f: impl FnOnce(&SM) -> T + Send + 'static,
    ) -> Result<LocalRead<T>> {
        if !self.shared.is_running() {
            return Err(self.shared.failure());
        }
        let (tx, rx) = channel();
        let run: Box<dyn FnOnce(&SM) + Send> = Box::new(move |sm| {
            let _ = tx.send(f(sm));
        });
        self.shared.post(runtime::Msg::ReadLocal(run))?;
        Ok(LocalRead { rx })
    }

    /// Highest-term leader this node knows of, `None` while none is known.
    pub fn leader_id(&self) -> Option<u64> {
        self.shared.leader_id()
    }

    pub fn is_leader(&self) -> bool {
        self.leader_id() == Some(self.shared.id())
    }

    /// Entries each member has not acknowledged, as `(member, lag)`. Empty on a
    /// follower; a member that needs a snapshot shows the whole log. Published
    /// by the raft worker when it changes, so reading it costs one lock.
    pub fn replication_lag(&self) -> Vec<(u64, u64)> {
        self.shared.replication_lag()
    }

    /// Payload bytes handed to the apply thread and not yet applied. This is
    /// the backlog in *memory*: `commit - applied` counts entries, which says
    /// nothing about bytes when values are large. Proposals are refused with
    /// [`Error::Overloaded`] once it plus the incoming batch exceeds
    /// [`NodeConfig::max_apply_bytes`].
    pub fn apply_backlog_bytes(&self) -> u64 {
        self.shared.apply_backlog_bytes()
    }

    /// Exactly-once dedup marks the state machine retains (§50.16 memory
    /// monitoring); 0 for a machine without a dedup table.
    pub fn dedup_entries(&self) -> u64 {
        self.shared.dedup_entries()
    }

    pub fn running(&self) -> bool {
        self.shared.is_running()
    }

    /// The error that stopped the node, if any.
    pub fn error(&self) -> Option<Error> {
        self.shared.error()
    }

    pub fn metrics(&self) -> MetricsSnapshot {
        self.shared.metrics()
    }
}

impl<SM> Clone for NodeHandle<SM> {
    fn clone(&self) -> Self {
        NodeHandle {
            shared: self.shared.clone(),
        }
    }
}

/// A running node: one Raft group on the shared-worker runtime (one raft
/// worker, one apply thread, one fsync thread). Dropping it stops every
/// thread; use [`Node::shutdown`] to wait for them and flush the log.
pub struct Node<SM> {
    handle: NodeHandle<SM>,
    rt: Runtime<SM>,
}

impl<SM: StateMachine + Send + 'static> Node<SM> {
    /// Start the runtime and open group 0 on it. The transport is created by
    /// `transport` once the inbound sink exists, so the worker's inbox is
    /// never exposed.
    pub fn start(
        cfg: NodeConfig,
        sm: SM,
        store: Box<dyn LogStore>,
        transport: TransportFactory,
    ) -> Result<Self> {
        let mut rt = Runtime::start(cfg.runtime_config(), transport)?;
        let opts = GroupOptions::from(&cfg);
        match rt.open_group(0, cfg.raft, sm, store, opts) {
            Ok(shared) => Ok(Node {
                handle: NodeHandle { shared },
                rt,
            }),
            Err(e) => {
                rt.stop();
                rt.join_all();
                Err(e)
            }
        }
    }

    pub fn handle(&self) -> NodeHandle<SM> {
        self.handle.clone()
    }

    /// Stop every thread, flush and fsync the log, close the transport.
    pub fn shutdown(mut self) -> Result<()> {
        self.rt.stop();
        self.rt.join_all();
        Ok(())
    }

    /// Simulate a process crash: threads stop, but nothing buffered is flushed
    /// and sync work already handed to the sync pool is discarded. Whatever
    /// was fsynced before the crash is what a restart will find — the same
    /// model as the simulator's `crash`.
    pub fn crash(mut self) {
        self.rt.crash();
        self.rt.join_all();
    }
}

impl<SM> Drop for Node<SM> {
    fn drop(&mut self) {
        self.rt.stop();
        self.rt.join_all();
    }
}
