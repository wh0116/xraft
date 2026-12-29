//! A process hosting many Raft groups on the shared-worker runtime.
//!
//! ```text
//!            ┌────────────────────────── Server (one process) ─────────────────────────┐
//!  peers ───▶│  transport (one connection per peer, every group multiplexed on it)     │
//!            │      │ inbox per worker                                                │
//!            │  ┌───▼────┐  ┌────────┐  ┌────────┐                                    │
//!            │  │ worker │  │ worker │  │  ...   │   W workers, each with an apply     │
//!            │  │  + SMs │  │  + SMs │  │        │   thread owning its groups' machines│
//!            │  └───┬────┘  └───┬────┘  └───┬────┘                                    │
//!            │      └─────────┴────▶ sync pool (F threads) ──▶ one WAL directory per group│
//!            └──────────────────────────────────────────────────────────────────────────┘
//! ```
//!
//! Thread and socket counts depend on the peer count and [`ServerConfig`],
//! never on the number of groups: a thousand groups cost the same threads as
//! one. Groups are heterogeneous — each brings its own [`StateMachine`] — and
//! independent: a group that halts is unloaded alone, and its peers' groups on
//! the same workers carry on. Every group is a full Raft group with its own
//! log, membership and leader, so a group's leader may sit on any node of the
//! cluster and the write load of many groups spreads over all of them.
//!
//! Opening a group replays its log on the calling thread and returns a
//! [`GroupHandle`] with the [`crate::NodeHandle`] API; re-opening a group on
//! its existing WAL directory after a restart recovers it.
#![forbid(unsafe_code)]

use std::any::TypeId;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use xraft_core::{
    ConfChange, Config, Error, LogStore, Membership, Result, StateMachine, StoreStats,
    StoreStatsSnapshot,
};

use crate::metrics::MetricsSnapshot;
use crate::runtime::{phase_of, Runtime};
use crate::{
    ConfChangeProposal, FastProposal, GroupOptions, LocalRead, NodeHandle, Proposal, Read,
    ServerConfig, TransportFactory,
};

/// A state machine of any kind: a server hosts heterogeneous groups.
pub(crate) type ErasedSm = Box<dyn StateMachine>;

/// Cheap, cloneable handle for clients of one group of a [`Server`]. Mirrors
/// [`crate::NodeHandle`]; reads see the machine as `&dyn StateMachine`, or as
/// its concrete type through `read_as` (checked against the type the group
/// was opened with, so a mismatch is an error, never a panic on the apply
/// thread).
#[derive(Clone)]
pub struct GroupHandle {
    inner: NodeHandle<ErasedSm>,
    sm_type: TypeId,
}

impl std::fmt::Debug for GroupHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GroupHandle")
            .field("id", &self.id())
            .field("group", &self.group())
            .field("running", &self.running())
            .field("error", &self.error())
            .finish()
    }
}

impl GroupHandle {
    /// The id of this node (the group's raft config's `id`).
    pub fn id(&self) -> u64 {
        self.inner.id()
    }

    /// The Raft group this handle drives.
    pub fn group(&self) -> u64 {
        self.inner.group()
    }

    fn check_type(&self, t: TypeId) -> Result<()> {
        if t == self.sm_type {
            Ok(())
        } else {
            Err(Error::InvalidConfig(
                "read_as: state machine type differs from the one the group was opened with".into(),
            ))
        }
    }

    /// Propose one command. Fails fast with [`Error::NotLeader`] when routed to
    /// a follower, [`Error::Overloaded`] when the apply backlog or the worker's
    /// inbox is over its bound.
    pub fn propose(&self, data: Vec<u8>) -> Result<Proposal> {
        self.inner.propose(data)
    }

    /// Propose several commands as one log batch: one append, one replication
    /// round. The waiter completes when the last entry has applied.
    pub fn propose_batch(&self, batch: Vec<Vec<u8>>) -> Result<Proposal> {
        self.inner.propose_batch(batch)
    }

    /// Propose a command identified by a client session; see
    /// [`crate::NodeHandle::propose_session`].
    pub fn propose_session(&self, id: xraft_core::CommandId, data: Vec<u8>) -> Result<Proposal> {
        self.inner.propose_session(id, data)
    }

    /// Propose a mixed batch: commands with a session id are deduplicated,
    /// plain ones are not. One append, one replication round (§46).
    pub fn propose_commands(&self, batch: Vec<xraft_core::Command>) -> Result<Proposal> {
        self.inner.propose_commands(batch)
    }

    /// Propose a command through Fast Mode (requires `Config::fast_mode`); see
    /// [`crate::NodeHandle::propose_fast`].
    pub fn propose_fast(&self, client: u64, seq: u64, data: Vec<u8>) -> Result<FastProposal> {
        self.inner.propose_fast(client, seq, data)
    }

    /// Linearizable read: runs `f` against the group's state machine on the
    /// apply thread once the read index observed at request time has been
    /// applied. See [`crate::NodeHandle::read`].
    pub fn read<T: Send + 'static>(
        &self,
        f: impl FnOnce(&dyn StateMachine) -> T + Send + 'static,
    ) -> Result<Read<T>> {
        self.inner.read(move |sm: &ErasedSm| f(&**sm))
    }

    /// Linearizable read typed as the group's concrete state machine `T` —
    /// the `NodeHandle<SM>::read` a single-group host enjoys. Fails with
    /// [`Error::InvalidConfig`] when `T` is not the type the group was opened
    /// with.
    pub fn read_as<T: 'static, R: Send + 'static>(
        &self,
        f: impl FnOnce(&T) -> R + Send + 'static,
    ) -> Result<Read<R>> {
        self.check_type(TypeId::of::<T>())?;
        self.inner.read(move |sm: &ErasedSm| {
            let t = sm
                .as_any()
                .downcast_ref::<T>()
                .expect("type checked at call time");
            f(t)
        })
    }

    /// Bounded-stale read; see [`crate::NodeHandle::read_stale`].
    pub fn read_stale<T: Send + 'static>(
        &self,
        f: impl FnOnce(&dyn StateMachine) -> T + Send + 'static,
    ) -> Result<Read<T>> {
        self.inner.read_stale(move |sm: &ErasedSm| f(&**sm))
    }

    /// Bounded-stale read typed as the group's concrete state machine.
    pub fn read_stale_as<T: 'static, R: Send + 'static>(
        &self,
        f: impl FnOnce(&T) -> R + Send + 'static,
    ) -> Result<Read<R>> {
        self.check_type(TypeId::of::<T>())?;
        self.inner.read_stale(move |sm: &ErasedSm| {
            let t = sm
                .as_any()
                .downcast_ref::<T>()
                .expect("type checked at call time");
            f(t)
        })
    }

    /// Non-linearizable local read; see [`crate::NodeHandle::read_local`].
    pub fn read_local<T: Send + 'static>(
        &self,
        f: impl FnOnce(&dyn StateMachine) -> T + Send + 'static,
    ) -> Result<LocalRead<T>> {
        self.inner.read_local(move |sm: &ErasedSm| f(&**sm))
    }

    /// Non-linearizable local read typed as the group's concrete state machine.
    pub fn read_local_as<T: 'static, R: Send + 'static>(
        &self,
        f: impl FnOnce(&T) -> R + Send + 'static,
    ) -> Result<LocalRead<R>> {
        self.check_type(TypeId::of::<T>())?;
        self.inner.read_local(move |sm: &ErasedSm| {
            let t = sm
                .as_any()
                .downcast_ref::<T>()
                .expect("type checked at call time");
            f(t)
        })
    }

    /// Take a snapshot at the applied index (no-op when there is nothing new
    /// to cover or one is already in flight).
    pub fn snapshot(&self) -> Result<()> {
        self.inner.snapshot()
    }

    /// Propose a membership change; see [`crate::NodeHandle::conf_change`].
    pub fn conf_change(&self, cc: ConfChange) -> Result<ConfChangeProposal> {
        self.inner.conf_change(cc)
    }

    /// Hand leadership of this group to `to`; see
    /// [`crate::NodeHandle::transfer_leader`].
    pub fn transfer_leader(&self, to: u64) -> Result<()> {
        self.inner.transfer_leader(to)
    }

    /// The configuration this replica of the group currently uses, as last
    /// seen by its raft worker. `None` before the first turn.
    pub fn membership(&self) -> Option<Membership> {
        self.inner.membership()
    }

    /// Highest-term leader this replica knows of, `None` while none is known.
    pub fn leader_id(&self) -> Option<u64> {
        self.inner.leader_id()
    }

    pub fn is_leader(&self) -> bool {
        self.inner.is_leader()
    }

    /// Entries each member has not acknowledged; see
    /// [`crate::NodeHandle::replication_lag`].
    pub fn replication_lag(&self) -> Vec<(u64, u64)> {
        self.inner.replication_lag()
    }

    /// Payload bytes handed to the apply thread and not yet applied; see
    /// [`crate::NodeHandle::apply_backlog_bytes`].
    pub fn apply_backlog_bytes(&self) -> u64 {
        self.inner.apply_backlog_bytes()
    }

    /// Exactly-once dedup marks the state machine retains; see
    /// [`crate::NodeHandle::dedup_entries`].
    pub fn dedup_entries(&self) -> u64 {
        self.inner.dedup_entries()
    }

    /// `false` once the group halted, was closed, or the server stopped.
    pub fn running(&self) -> bool {
        self.inner.running()
    }

    /// The error that halted the group, if any.
    pub fn error(&self) -> Option<Error> {
        self.inner.error()
    }

    pub fn metrics(&self) -> MetricsSnapshot {
        self.inner.metrics()
    }
}

/// A plain copy of a server's lifecycle counters at one instant.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ServerMetricsSnapshot {
    /// Groups opened on this process since it started.
    pub groups_open: u64,
    /// Groups closed through [`Server::close_group`].
    pub groups_closed: u64,
    /// Groups unloaded because they halted (storage or state machine error).
    /// The other groups of the process were not affected.
    pub groups_halted: u64,
    /// Inbound messages for groups this process does not host.
    pub unknown_group_dropped: u64,
    /// Raft worker turns so far (drain + timer pass), and the nanoseconds the
    /// workers spent in them: `worker_busy_ns / (elapsed × workers)` is the
    /// raft workers' share of one CPU — the cost of hosting the groups at
    /// all, visible most clearly with no client load.
    pub worker_turns: u64,
    pub worker_busy_ns: u64,
    /// Sync pool: fsync batches handed over so far, nanoseconds they waited in
    /// a sync thread's queue before running, nanoseconds spent running, and
    /// batches skipped because a newer batch of the same log was queued
    /// behind them (its fsync covers them).
    pub sync_jobs: u64,
    pub sync_wait_ns: u64,
    pub sync_run_ns: u64,
    pub sync_coalesced: u64,
    /// Range-migration forwards (§50): commands proposed to target groups,
    /// and batch attempts retried after a failed verdict.
    pub migration_forwards: u64,
    pub migration_forward_retries: u64,
    /// Aggregated `LogStore` instrumentation of the open groups. Stores of one
    /// shared durability domain count once, not once per member.
    pub store: StoreStatsSnapshot,
    pub running: bool,
}

/// A running multi-group process. Dropping it stops every thread; use
/// [`Server::shutdown`] to wait for them and flush every group's log.
pub struct Server {
    rt: Runtime<ErasedSm>,
    cfg: ServerConfig,
    groups: Arc<Mutex<HashMap<u64, GroupHandle>>>,
}

impl Server {
    /// Build the transport, then start the worker, apply and sync threads.
    /// Nothing runs until a group is opened.
    pub fn start(cfg: ServerConfig, transport: TransportFactory) -> Result<Self> {
        let rt = Runtime::start(cfg.clone(), transport)?;
        // The group table is the same registry the cross-node migration channel
        // routes through (§50.8), so a forward to a locally-hosted group finds
        // its handle without a second copy.
        let groups = rt.migration_registry();
        Ok(Server { rt, cfg, groups })
    }

    /// Record the node leading `group` for cross-node range-migration routing
    /// (§50.8). The scheduler sets this from its placement; a `NotLeader` ack
    /// hint refreshes it automatically. A group hosted and led here needs no
    /// route — the forwarder proposes through the local inbox.
    pub fn set_migration_route(&self, group: u64, node: u64) {
        self.rt.set_migration_route(group, node);
    }

    /// A remote group handle for the cross-node migration executor (§50.9):
    /// propose and read `group` over the migration channel to its leader,
    /// wherever it lives. Pair with [`Self::set_migration_route`] to seed the
    /// route (a `NotLeader` ack hint heals it thereafter).
    #[cfg(feature = "migration")]
    pub fn remote_group(&self, group: u64) -> crate::migrate::RemoteGroup {
        self.rt.remote_group(group)
    }

    pub fn config(&self) -> &ServerConfig {
        &self.cfg
    }

    /// Open (or, after a restart, re-open) one group on this process: build
    /// its `RaftNode` — replaying `store`'s log into `sm` — then hand it to
    /// worker `group % workers`. `opts` overrides the per-group defaults taken
    /// from [`ServerConfig`] (`None` keeps them). Fails with
    /// [`Error::InvalidConfig`] if the group is already open.
    ///
    /// The group id is mixed into the raft config's election `seed`: the
    /// groups a node hosts must not share one timer sequence, or whichever
    /// node draws the shortest timeout first leads every group and the
    /// cluster's write load lands on it alone. The seed is local — it never
    /// has to match on other nodes — so this is invisible to the protocol.
    /// The replay of the log into `sm` runs on the apply thread shortly after
    /// this returns: a linearizable read waits for it, a local read may run
    /// before it.
    pub fn open_group<SM: StateMachine>(
        &self,
        group: u64,
        raft: Config,
        sm: SM,
        store: Box<dyn LogStore>,
        opts: Option<GroupOptions>,
    ) -> Result<GroupHandle> {
        let opts = opts.unwrap_or_else(|| GroupOptions::from(&self.cfg));
        let seed = raft.seed;
        let raft = raft.with_seed(seed ^ phase_of(group.wrapping_add(0x5555_5555_5555_5555)));
        let shared = self.rt.open_group(group, raft, Box::new(sm), store, opts)?;
        let handle = GroupHandle {
            inner: NodeHandle { shared },
            sm_type: TypeId::of::<SM>(),
        };
        self.groups.lock().unwrap().insert(group, handle.clone());
        Ok(handle)
    }

    /// Stop one group cleanly — fail its waiters, flush and fsync its log,
    /// drop its state machine — and wait for its worker to unload it. Other
    /// groups are untouched; the group can be opened again later.
    pub fn close_group(&self, group: u64) -> Result<()> {
        let handle = self
            .groups
            .lock()
            .unwrap()
            .remove(&group)
            .ok_or(Error::NotStarted)?;
        self.rt.close_group(&handle.inner.shared)
    }

    /// The handle of an open group (a halted group stays listed, carrying its
    /// error, until it is closed).
    pub fn group(&self, group: u64) -> Option<GroupHandle> {
        self.groups.lock().unwrap().get(&group).cloned()
    }

    /// Ids of every open group, ascending.
    pub fn groups(&self) -> Vec<u64> {
        let mut ids: Vec<u64> = self.groups.lock().unwrap().keys().copied().collect();
        ids.sort_unstable();
        ids
    }

    pub fn metrics(&self) -> ServerMetricsSnapshot {
        let s = self.rt.stats();
        let mut store = StoreStatsSnapshot::default();
        let mut seen: Vec<Arc<StoreStats>> = Vec::new();
        for st in s.store_stats.lock().unwrap().iter() {
            if seen.iter().any(|x| Arc::ptr_eq(x, st)) {
                continue;
            }
            seen.push(st.clone());
            store.merge(&st.snapshot());
        }
        ServerMetricsSnapshot {
            groups_open: s.opened.load(std::sync::atomic::Ordering::Relaxed),
            groups_closed: s.closed.load(std::sync::atomic::Ordering::Relaxed),
            groups_halted: s.halted.load(std::sync::atomic::Ordering::Relaxed),
            unknown_group_dropped: s.unknown_group.load(std::sync::atomic::Ordering::Relaxed),
            worker_turns: s.worker_turns.load(std::sync::atomic::Ordering::Relaxed),
            worker_busy_ns: s.worker_busy_ns.load(std::sync::atomic::Ordering::Relaxed),
            sync_jobs: s.sync_jobs.load(std::sync::atomic::Ordering::Relaxed),
            sync_wait_ns: s.sync_wait_ns.load(std::sync::atomic::Ordering::Relaxed),
            sync_run_ns: s.sync_run_ns.load(std::sync::atomic::Ordering::Relaxed),
            sync_coalesced: s.sync_coalesced.load(std::sync::atomic::Ordering::Relaxed),
            migration_forwards: s.forwards.load(std::sync::atomic::Ordering::Relaxed),
            migration_forward_retries: s.forward_retries.load(std::sync::atomic::Ordering::Relaxed),
            store,
            running: self.rt.is_running(),
        }
    }

    pub fn running(&self) -> bool {
        self.rt.is_running()
    }

    /// Stop every group, flush and fsync every log, join every thread, close
    /// the transport.
    pub fn shutdown(mut self) -> Result<()> {
        self.rt.stop();
        self.rt.join_all();
        Ok(())
    }

    /// Simulate a process crash: threads stop, but nothing buffered is flushed
    /// and sync work already handed over is discarded.
    pub fn crash(mut self) {
        self.rt.crash();
        self.rt.join_all();
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        self.rt.stop();
        self.rt.join_all();
    }
}
