//! The shared-worker runtime behind [`crate::Node`] and the multi-group
//! server: a fixed set of raft workers and apply threads drives any number of
//! Raft groups, with a pool of fsync threads behind them.
//!
//! ```text
//!            inbox (bounded, per worker)        apply channel (per worker)
//! clients ──▶ ┌──────────────────────┐ ──Ready──▶ ┌──────────────┐
//! peers  ──▶ │  worker w            │ ◀─Done───── │ apply thread │──▶ state machines
//!             │  groups ≡ w (mod W)  │            └──────────────┘
//!             │  one timer heap      │ ──SyncBatch─▶ sync pool (F threads) ──▶ fsync
//!             └──────────────────────┘ ◀─Durable────┘
//! ```
//!
//! A group is pinned to worker `group % W`; every message that touches it —
//! inbound Raft traffic, client requests, apply completions, durability
//! reports — goes through that worker's inbox, so one worker owns the group's
//! [`RaftNode`] and nothing else ever does. Each iteration the worker drains
//! its inbox (bounded), buckets what it got by group, and gives every group
//! with work exactly one turn: step its messages, order its proposals, tick it
//! if due, then run its cycle (ready → apply, outbound, sync, expire,
//! snapshot, publish). A group with neither messages nor a due tick costs
//! nothing: the worker's per-iteration cost is O(active groups), not O(groups).
//!
//! Timers live in one min-heap per worker. A group's first tick is delayed by
//! `hash(group) % tick_spread` tick periods, so the heartbeats of thousands of
//! groups spread over the tick interval instead of bursting together, and the
//! worker sleeps until the earliest deadline.
//!
//! Fault isolation: a group that halts (storage or state machine error) is
//! removed from its worker — its waiters are failed, its log flushed, its
//! state machine dropped — and the other groups on the worker carry on.
#![forbid(unsafe_code)]

use std::cmp::Reverse;
use std::collections::{BTreeMap, BinaryHeap, HashMap};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::{
    channel, sync_channel, Receiver, RecvTimeoutError, Sender, SyncSender, TrySendError,
};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use xraft_core::message::Message;
use xraft_core::{
    ApplyOp, Command, CommandId, ConfChange, Config, Entry, EntryType, Error, LogCache, LogStore,
    Lsn, Membership, RaftNode, Ready, Result, SendStatus, Sessions, SnapshotSink, StateMachine,
    StoreStats, SyncBatch, Transport,
};

use crate::metrics::{Metrics, MetricsSnapshot};
use crate::migration_net::{
    ack_result, migration_recv_loop, InboundMigration, MigrationNet, Route,
};
use crate::{ConfChangeOk, FastOk, ProposalOk, Sink, TransportFactory};

/// Process-wide settings of the runtime: thread counts, inbox bounds and the
/// defaults every group opened on it inherits.
#[derive(Debug, Clone)]
pub struct ServerConfig {
    /// Raft workers, each paired with one apply thread. A group is pinned to
    /// `group % workers`; the thread count never grows with the group count.
    pub workers: usize,
    /// fsync threads. A group's sync batches go to `group % fsync_threads`;
    /// batches of several groups that queue up while one runs share the next
    /// round trip on ext4-style file systems. Batches of one shared durability
    /// domain all go to `domain % fsync_threads`, where they coalesce into a
    /// single fsync covering every member.
    ///
    /// `0` sizes the pool to the host: `available_parallelism` clamped to
    /// `[4, 16]`. Below 4 a many-group host leaves a disk that scales with
    /// concurrent flushes idle; above 16 the flushes stop scaling and start
    /// queueing behind each other.
    pub fsync_threads: usize,
    /// Where the `fsync_threads = 0` storage probe runs (§50.3). `None` uses the
    /// temp dir. Set it to the data directory when the storage differs from the
    /// system temp, so the probe measures the disk the WAL actually flushes to.
    pub fsync_probe_dir: Option<PathBuf>,
    /// Messages a worker's inbox holds. Clients see [`Error::Overloaded`] when
    /// it is full; the transport's readers block on it (back-pressure).
    pub inbox_capacity: usize,
    /// Messages a worker takes per iteration before it services timers.
    pub max_messages_per_loop: usize,
    /// Groups' first ticks are spread over this many tick periods.
    pub tick_spread: u32,
    /// Default wall-clock duration of one raft tick.
    pub tick: Duration,
    /// Default: take a snapshot once this many applied entries accumulate
    /// beyond the current snapshot. `0` disables this dimension.
    pub snapshot_entries: u64,
    /// Default: take a snapshot once this many applied *bytes* accumulate
    /// beyond the current snapshot. Entry counts alone let a 4 KiB-value
    /// workload build a 32× larger image than a 128 B one. `0` disables this
    /// dimension; a snapshot is taken when either dimension is reached.
    pub snapshot_bytes: u64,
    /// Default: refuse new proposals while `commit - applied` exceeds this.
    pub max_apply_lag: u64,
    /// Default: refuse new proposals while the bytes handed to the applier but
    /// not yet applied, plus the incoming batch, exceed this. The entry bound
    /// above says nothing about memory when values are large. `0` disables it.
    pub max_apply_bytes: u64,
    /// Default: a proposal that has not applied within this window fails with
    /// [`Error::ProposalDropped`].
    pub proposal_timeout: Duration,
    /// Default in-memory log window per group, in entries / bytes.
    pub cache_entries: usize,
    pub cache_bytes: usize,
}

impl Default for ServerConfig {
    fn default() -> Self {
        let workers = std::thread::available_parallelism()
            .map_or(4, |n| n.get())
            .clamp(1, 8);
        ServerConfig {
            workers,
            // A group's fsync is its own file: groups cannot share one, so the
            // pool's parallelism is what bounds a many-group host on a disk
            // whose concurrent fsyncs scale (NTFS: 1.7k/s on one thread, 7.8k/s
            // on sixteen). Idle threads cost nothing. A host that puts every
            // group in one shared durability domain needs none of this: its
            // batches coalesce into one fsync on one thread.
            fsync_threads: 4,
            fsync_probe_dir: None,
            inbox_capacity: 16_384,
            max_messages_per_loop: 1024,
            tick_spread: 8,
            tick: Duration::from_millis(10),
            snapshot_entries: 10_000,
            snapshot_bytes: 16 << 20,
            max_apply_lag: 100_000,
            max_apply_bytes: 64 << 20,
            proposal_timeout: Duration::from_secs(30),
            // A process hosts many groups: keep each one's window modest.
            cache_entries: 8192,
            cache_bytes: 4 << 20,
        }
    }
}

impl ServerConfig {
    /// The sync pool size this config actually runs. An explicit
    /// [`ServerConfig::fsync_threads`] wins; `0` probes the storage for the
    /// concurrent-fsync knee (§50.3), falling back to the host's parallelism
    /// clamped to `[4, 16]` when the probe cannot run.
    pub fn effective_fsync_threads(&self) -> usize {
        if self.fsync_threads > 0 {
            return self.fsync_threads;
        }
        let cpu = std::thread::available_parallelism()
            .map_or(4, |n| n.get())
            .clamp(4, 16);
        crate::fsync_probe::resolve(self.fsync_probe_dir.as_deref(), cpu)
    }
}

/// Per-group tuning; [`GroupOptions::default`] mirrors [`ServerConfig::default`].
#[derive(Debug, Clone)]
pub struct GroupOptions {
    /// Wall-clock duration of one raft tick.
    pub tick: Duration,
    /// Take a snapshot once this many applied entries accumulate beyond the
    /// current snapshot. `0` disables this dimension.
    pub snapshot_entries: u64,
    /// Take a snapshot once this many applied bytes accumulate beyond the
    /// current snapshot; whichever dimension is reached first triggers it.
    /// `0` disables this dimension.
    pub snapshot_bytes: u64,
    /// Refuse new proposals while `commit - applied` exceeds this. Protects the
    /// worker from an unbounded apply backlog; clients retry.
    pub max_apply_lag: u64,
    /// Refuse new proposals while the bytes handed to the applier but not yet
    /// applied, plus the incoming batch, exceed this. Bounds the backlog in
    /// *memory*, which the entry bound cannot do for large values. `0` disables.
    pub max_apply_bytes: u64,
    /// A proposal that has not applied within this window fails with
    /// [`Error::ProposalDropped`]. Bounds the pending map when a leader is
    /// deposed and its entries are never committed nor overwritten.
    pub proposal_timeout: Duration,
    /// In-memory log window in entries / bytes served without touching the store.
    pub cache_entries: usize,
    pub cache_bytes: usize,
}

impl Default for GroupOptions {
    fn default() -> Self {
        GroupOptions::from(&ServerConfig::default())
    }
}

impl From<&ServerConfig> for GroupOptions {
    fn from(c: &ServerConfig) -> Self {
        GroupOptions {
            tick: c.tick,
            snapshot_entries: c.snapshot_entries,
            snapshot_bytes: c.snapshot_bytes,
            max_apply_lag: c.max_apply_lag,
            max_apply_bytes: c.max_apply_bytes,
            proposal_timeout: c.proposal_timeout,
            cache_entries: c.cache_entries,
            cache_bytes: c.cache_bytes,
        }
    }
}

impl From<&crate::NodeConfig> for GroupOptions {
    fn from(c: &crate::NodeConfig) -> Self {
        GroupOptions {
            tick: c.tick,
            snapshot_entries: c.snapshot_entries,
            snapshot_bytes: c.snapshot_bytes,
            max_apply_lag: c.max_apply_lag,
            max_apply_bytes: c.max_apply_bytes,
            proposal_timeout: c.proposal_timeout,
            cache_entries: c.cache_entries,
            cache_bytes: c.cache_bytes,
        }
    }
}

impl crate::NodeConfig {
    /// The single-group runtime a [`crate::Node`] runs on: one worker, one
    /// fsync thread, so a `Node` costs the same three threads it always did.
    pub(crate) fn runtime_config(&self) -> ServerConfig {
        ServerConfig {
            workers: 1,
            fsync_threads: 1,
            fsync_probe_dir: None,
            inbox_capacity: self.inbox_capacity,
            max_messages_per_loop: self.max_messages_per_loop,
            tick_spread: 1,
            tick: self.tick,
            snapshot_entries: self.snapshot_entries,
            snapshot_bytes: self.snapshot_bytes,
            max_apply_lag: self.max_apply_lag,
            max_apply_bytes: self.max_apply_bytes,
            proposal_timeout: self.proposal_timeout,
            cache_entries: self.cache_entries,
            cache_bytes: self.cache_bytes,
        }
    }
}

/// Process-wide state shared by every thread of one runtime.
#[derive(Debug)]
pub(crate) struct Flags {
    running: AtomicBool,
    /// Simulated crash: skip the final flush and discard in-flight sync work.
    crash: AtomicBool,
    /// Group lifecycle counters, see `ServerMetricsSnapshot`.
    pub(crate) stats: Stats,
}

#[derive(Debug, Default)]
pub(crate) struct Stats {
    pub(crate) opened: AtomicU64,
    pub(crate) closed: AtomicU64,
    /// Groups unloaded because they halted (storage or state machine error).
    pub(crate) halted: AtomicU64,
    /// Inbound messages for a group this process does not host (or no longer
    /// does): dropped. Nonzero after a membership change unless the group is
    /// opened everywhere first.
    pub(crate) unknown_group: AtomicU64,
    /// Worker turns (one per drain + timer pass) and the time spent in them:
    /// `busy / (elapsed × workers)` is the raft workers' CPU share.
    pub(crate) worker_turns: AtomicU64,
    pub(crate) worker_busy_ns: AtomicU64,
    /// Sync pool: batches handed over, time each waited in a sync thread's
    /// queue before running, time spent running (the fsync itself), and
    /// batches that never ran because a newer batch of the same log was
    /// already queued behind them.
    pub(crate) sync_jobs: AtomicU64,
    pub(crate) sync_wait_ns: AtomicU64,
    pub(crate) sync_run_ns: AtomicU64,
    pub(crate) sync_coalesced: AtomicU64,
    /// Range-migration forwards (§50): commands proposed to target groups,
    /// and batch attempts retried after a failed verdict.
    pub(crate) forwards: AtomicU64,
    pub(crate) forward_retries: AtomicU64,
    /// Instrumentation of every open group's store, registered at open and
    /// removed at unload. Members of one shared domain register the same Arc;
    /// aggregation deduplicates by pointer identity. Read only on scrape.
    pub(crate) store_stats: Mutex<Vec<Arc<StoreStats>>>,
}

impl Flags {
    fn new() -> Self {
        Flags {
            running: AtomicBool::new(true),
            crash: AtomicBool::new(false),
            stats: Stats::default(),
        }
    }

    pub(crate) fn is_running(&self) -> bool {
        self.running.load(Ordering::SeqCst)
    }
}

/// One message on a worker's inbox: the group it belongs to and what it is.
pub(crate) type Inbox<SM> = (u64, Msg<SM>);

pub(crate) enum Msg<SM> {
    Inbound(Message),
    /// Register a group the caller built (`RaftNode::new` replays the log, so
    /// it runs on the caller's thread, not the worker's). Boxed: a raft node
    /// is far larger than any other message on the inbox.
    Open(Box<OpenGroup<SM>>),
    /// Stop one group cleanly: fail its waiters, flush its log, drop its
    /// state machine. The rest of the worker's groups are untouched.
    Close {
        done: SyncSender<Result<()>>,
    },
    Propose {
        batch: Vec<Command>,
        tx: Sender<Result<ProposalOk>>,
    },
    ProposeFast {
        client: u64,
        seq: u64,
        data: Vec<u8>,
        tx: Sender<Result<FastOk>>,
    },
    ConfChange {
        cc: ConfChange,
        tx: Sender<Result<ConfChangeOk>>,
    },
    /// Hand leadership to `to`; answered once the raft worker accepted or
    /// refused the request (the handover itself completes asynchronously).
    TransferLeader {
        to: u64,
        tx: SyncSender<Result<()>>,
    },
    Read {
        run: ReadRun<SM>,
        fail: ReadFail,
        /// Bounded-stale (follower lease) placement; see `NodeHandle::read_stale`.
        stale: bool,
    },
    /// Run against the state machine on the apply thread with no read index:
    /// whatever has been applied so far. Not linearizable.
    ReadLocal(Box<dyn FnOnce(&SM) + Send>),
    Snapshot,
    /// The applier finished a batch: `index` is applied, `bytes` is what it
    /// consumed (the same measure the worker added when handing it over).
    ApplyDone {
        index: u64,
        bytes: u64,
    },
    /// Session commands the applier recognised as already executed, with the
    /// index of the entry that carried the repeat. Sent only when non-empty.
    SessionDuplicates(Vec<(CommandId, u64)>),
    /// The applier's snapshot is staged in the store; the worker commits it.
    SnapshotReady(xraft_core::SnapshotMeta, Box<dyn SnapshotSink + Send>),
    Durable(Lsn),
    Fatal(Error),
}

/// Payload bytes of a batch, measured identically by the worker handing it over
/// and the applier consuming it, so the backlog counter cannot drift. A restore
/// streams from the store and carries no payload here.
fn ready_bytes(ops: &[ApplyOp]) -> u64 {
    ops.iter()
        .map(|op| match op {
            ApplyOp::Entry(e) => e.data.len() as u64,
            ApplyOp::RestoreSnapshot(..) => 0,
        })
        .sum()
}

/// Payload of [`Msg::Open`].
pub(crate) struct OpenGroup<SM> {
    node: RaftNode,
    sm: SM,
    shared: Arc<Shared<SM>>,
    opts: GroupOptions,
    done: SyncSender<Result<()>>,
}

pub(crate) enum ApplyMsg<SM> {
    Open(u64, SM, Arc<Shared<SM>>),
    Close(u64),
    Ready(u64, Ready),
    /// Run once the read index `u64` has been applied.
    Read(u64, ReadRun<SM>, u64),
    ReadLocal(u64, Box<dyn FnOnce(&SM) + Send>),
    /// Serialize the machine into the store's sink; hand it back as `SnapshotReady`.
    Snapshot(u64, xraft_core::SnapshotMeta, Box<dyn SnapshotSink + Send>),
}

/// One fsync round trip handed to the sync pool, tagged with the group whose
/// log it belongs to so the `Durable` report finds the right worker.
pub(crate) struct SyncJob {
    group: u64,
    batch: SyncBatch,
    enqueued: Instant,
}

/// One range-migration forward (§50): a command an apply thread produced via
/// [`StateMachine::migration_forward`], to be proposed to `target`. `source`
/// travels with it so a stalled target can fail the right group.
pub(crate) struct ForwardJob {
    source: u64,
    target: u64,
    payload: Vec<u8>,
}

/// What clients hold for one group: its worker's inbox and the state the raft
/// worker publishes for them.
pub(crate) struct Shared<SM> {
    tx: SyncSender<Inbox<SM>>,
    group: u64,
    id: u64,
    flags: Arc<Flags>,
    leader: AtomicU64,
    running: AtomicBool,
    /// `(membership_index, membership)` last published from the raft worker;
    /// readers take the lock only when the index changed.
    membership: Mutex<(u64, Option<Membership>)>,
    /// `(member, unacknowledged entries)` last published by the leader's worker;
    /// empty on a follower. Written only when it changes.
    replication: Mutex<Vec<(u64, u64)>>,
    /// Payload bytes handed to the applier and not yet applied, published by
    /// the raft worker on every hand-over and acknowledgement.
    apply_backlog_bytes: AtomicU64,
    /// Exactly-once dedup marks the state machine retains (§50.16 memory
    /// monitoring), published by the apply thread after each batch.
    dedup_entries: AtomicU64,
    pub(crate) metrics: Arc<Metrics>,
    fatal: Mutex<Option<Error>>,
}

impl<SM> Shared<SM> {
    pub(crate) fn id(&self) -> u64 {
        self.id
    }

    pub(crate) fn group(&self) -> u64 {
        self.group
    }

    pub(crate) fn leader_id(&self) -> Option<u64> {
        match self.leader.load(Ordering::SeqCst) {
            0 => None,
            id => Some(id),
        }
    }

    pub(crate) fn membership(&self) -> Option<Membership> {
        self.membership.lock().unwrap().1.clone()
    }

    pub(crate) fn replication_lag(&self) -> Vec<(u64, u64)> {
        self.replication.lock().unwrap().clone()
    }

    pub(crate) fn apply_backlog_bytes(&self) -> u64 {
        self.apply_backlog_bytes.load(Ordering::Relaxed)
    }

    pub(crate) fn dedup_entries(&self) -> u64 {
        self.dedup_entries.load(Ordering::Relaxed)
    }

    pub(crate) fn is_running(&self) -> bool {
        self.running.load(Ordering::SeqCst) && self.flags.is_running()
    }

    pub(crate) fn error(&self) -> Option<Error> {
        self.fatal.lock().unwrap().clone()
    }

    pub(crate) fn metrics(&self) -> MetricsSnapshot {
        self.metrics.snapshot()
    }

    fn fail(&self, e: Error) {
        let mut f = self.fatal.lock().unwrap();
        if f.is_none() {
            *f = Some(e);
        }
        self.running.store(false, Ordering::SeqCst);
    }

    pub(crate) fn failure(&self) -> Error {
        self.fatal
            .lock()
            .unwrap()
            .clone()
            .unwrap_or(Error::NotStarted)
    }

    /// Queue a message for this group's worker without blocking: a full inbox
    /// is [`Error::Overloaded`], a gone one is the group's failure.
    pub(crate) fn post(&self, msg: Msg<SM>) -> Result<()> {
        match self.tx.try_send((self.group, msg)) {
            Ok(()) => Ok(()),
            Err(TrySendError::Full(_)) => Err(Error::Overloaded),
            Err(TrySendError::Disconnected(_)) => Err(self.failure()),
        }
    }
}

// ---------------------------------------------------------------------------
// Per-group raft state (owned by one worker)
// ---------------------------------------------------------------------------

struct PendingProposal {
    first_index: u64,
    term: u64,
    tx: Sender<Result<ProposalOk>>,
    enqueued: Instant,
    /// Session ids this submission carried; inserted into the applied mirror
    /// once it completes. Empty (and allocation-free) for plain proposals.
    ids: Vec<CommandId>,
    /// Retries that joined this in-flight submission instead of appending
    /// again. Empty in the common case.
    extra: Vec<Sender<Result<ProposalOk>>>,
}

/// An outstanding membership change: completes when the configuration it
/// produced (or, for a joint transition, the `C_new` that follows it) has been
/// applied and no joint configuration remains.
struct PendingConf {
    term: u64,
    tx: Sender<Result<ConfChangeOk>>,
    enqueued: Instant,
}

/// Log-bound work collected during one turn of the group, in arrival order.
/// Consecutive proposals become one log batch — one append, one broadcast, one
/// commit decision — and a configuration change is a separator: what precedes
/// it is flushed first, so the log order is exactly the order clients
/// submitted in. Linearizable reads are collected too and anchored as one
/// batch at the end of the turn: a follower then pays one `ReadIndex` round
/// trip for all of them.
enum OrderPart {
    Propose(Vec<Command>, Sender<Result<ProposalOk>>, Instant),
    ConfChange(ConfChange, Sender<Result<ConfChangeOk>>),
    Read(u64),
}

/// Outstanding linearizable reads: the callback to run on the apply thread
/// once the read index has been applied, and the callback to fail it with.
pub(crate) type ReadCbs<SM> = BTreeMap<u64, (ReadRun<SM>, ReadFail)>;
pub(crate) type ReadRun<SM> = Box<dyn FnOnce(&SM, u64) + Send>;
pub(crate) type ReadFail = Box<dyn FnOnce(Error) + Send>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Control {
    Continue,
    Stop,
}

pub(crate) struct GroupState<SM> {
    group: u64,
    opts: GroupOptions,
    node: RaftNode,
    pending: BTreeMap<u64, PendingProposal>,
    /// Session ids this node has seen complete: a retry of one is answered
    /// without touching the log. Only ids whose entries applied *here* go in,
    /// so "already applied" is a fact, not a guess. A new leader or a restarted
    /// node has an incomplete mirror and falls back to the applier's table.
    session_applied: Sessions,
    /// Session id → end index of the in-flight submission carrying it. A retry
    /// joins that submission instead of appending a second entry.
    session_pending: HashMap<CommandId, u64>,
    pending_conf: BTreeMap<u64, PendingConf>,
    pending_fast: HashMap<CommandId, (Sender<Result<FastOk>>, Instant)>,
    order: Vec<OrderPart>,
    read_cbs: ReadCbs<SM>,
    next_read_id: u64,
    snapshot_in_flight: bool,
    /// Payload bytes handed to the applier and not yet acknowledged. The entry
    /// lag says nothing about memory when values are large.
    apply_backlog_bytes: u64,
    /// Payload bytes applied since the group opened, and the value of that
    /// counter when the current snapshot was requested: the byte dimension of
    /// the snapshot trigger is the difference, so bytes applied while a
    /// snapshot is in flight count towards the next one.
    applied_bytes: u64,
    snapshot_bytes_mark: u64,
    published_membership: Option<u64>,
    lag_scratch: Vec<(u64, u64)>,
    lag_published: Vec<(u64, u64)>,
    next_tick: Instant,
    shared: Arc<Shared<SM>>,
    metrics: Arc<Metrics>,
}

impl<SM: StateMachine + Send + 'static> GroupState<SM> {
    fn new(
        group: u64,
        opts: GroupOptions,
        node: RaftNode,
        shared: Arc<Shared<SM>>,
        next_tick: Instant,
    ) -> Self {
        let metrics = shared.metrics.clone();
        GroupState {
            group,
            opts,
            node,
            pending: BTreeMap::new(),
            session_applied: Sessions::default(),
            session_pending: HashMap::new(),
            pending_conf: BTreeMap::new(),
            pending_fast: HashMap::new(),
            order: Vec::new(),
            read_cbs: BTreeMap::new(),
            next_read_id: 1,
            snapshot_in_flight: false,
            apply_backlog_bytes: 0,
            applied_bytes: 0,
            snapshot_bytes_mark: 0,
            published_membership: None,
            lag_scratch: Vec::new(),
            lag_published: Vec::new(),
            next_tick,
            shared,
            metrics,
        }
    }

    /// One message of the group's turn, in arrival order. `Stop` means the
    /// group must halt: the worker fails its waiters and unloads it.
    fn handle(&mut self, msg: Msg<SM>, apply_tx: &Sender<ApplyMsg<SM>>) -> Control {
        let group = self.group;
        let node = &mut self.node;
        let metrics = &self.metrics;
        match msg {
            Msg::Inbound(m) => {
                metrics.inbound.fetch_add(1, Ordering::Relaxed);
                if matches!(
                    m,
                    xraft_core::Message::AppendEntriesResp { rejected: true, .. }
                ) {
                    metrics.inbound_rejected.fetch_add(1, Ordering::Relaxed);
                }
                if TRACE.load(Ordering::Relaxed) {
                    if let xraft_core::Message::AppendEntriesResp {
                        from,
                        match_index,
                        rejected,
                        ..
                    } = &m
                    {
                        eprintln!(
                            "[resp] group {} from {from} match {match_index} rejected {rejected} | leader last {} commit {} applied {} match {:?} next {:?}",
                            self.group,
                            node.store().last_index().unwrap_or(0),
                            node.commit_index(),
                            node.applied_index(),
                            node.match_index_debug(*from),
                            node.next_index_debug(*from),
                        );
                    }
                }
                node.step(m);
            }
            // Collected, not appended: the turn's proposals become one batch.
            Msg::Propose { batch, tx } => {
                if !self.session_shortcut(&batch, &tx) {
                    self.order
                        .push(OrderPart::Propose(batch, tx, Instant::now()));
                }
            }
            Msg::SessionDuplicates(dups) => {
                for (id, index) in dups {
                    // Only a submission that is *just* this command can be
                    // settled here; a batch waits for its own completion.
                    let Some(end) = self.session_pending.get(&id).copied() else {
                        continue;
                    };
                    let single = self
                        .pending
                        .get(&end)
                        .is_some_and(|p| p.ids.len() == 1 && p.ids[0] == id);
                    if !single {
                        continue;
                    }
                    let p = self.pending.remove(&end).expect("present");
                    self.session_pending.remove(&id);
                    self.session_applied.apply(id);
                    metrics.proposal_committed.fetch_add(1, Ordering::Relaxed);
                    metrics.propose_latency.record(p.enqueued.elapsed());
                    let ok = ProposalOk {
                        first_index: index,
                        last_index: index,
                        term: p.term,
                        duplicate: true,
                    };
                    let _ = p.tx.send(Ok(ok));
                    for extra in p.extra {
                        let _ = extra.send(Ok(ok));
                    }
                }
            }
            Msg::ProposeFast {
                client,
                seq,
                data,
                tx,
            } => match node.propose_fast(client, seq, data) {
                Ok(id) => {
                    // An already-ordered retry is answered by the node's next
                    // `ready()`; a fresh proposal completes when its quorum forms.
                    self.pending_fast.insert(id, (tx, Instant::now()));
                }
                Err(e) => {
                    let _ = tx.send(Err(e));
                }
            },
            Msg::ConfChange { cc, tx } => {
                self.order.push(OrderPart::ConfChange(cc, tx));
            }
            Msg::TransferLeader { to, tx } => {
                let _ = tx.send(node.transfer_leader(to));
            }
            Msg::Read { run, fail, stale } => {
                let id = self.next_read_id;
                self.next_read_id += 1;
                if stale {
                    match node.read_index_stale(id) {
                        Ok(xraft_core::ReadPath::LocalLease) => {
                            metrics.stale_local.fetch_add(1, Ordering::Relaxed);
                            self.read_cbs.insert(id, (run, fail));
                        }
                        Ok(_) => {
                            self.read_cbs.insert(id, (run, fail));
                        }
                        Err(e) => fail(e),
                    }
                } else {
                    // Collected, not anchored: the turn's reads share one step.
                    self.read_cbs.insert(id, (run, fail));
                    self.order.push(OrderPart::Read(id));
                }
            }
            Msg::ReadLocal(run) => {
                if apply_tx.send(ApplyMsg::ReadLocal(group, run)).is_err() {
                    return Control::Stop;
                }
            }
            Msg::Snapshot => {
                if let Some(c) = self.request_snapshot(apply_tx) {
                    return c;
                }
            }
            Msg::ApplyDone { index, bytes } => {
                self.apply_backlog_bytes = self.apply_backlog_bytes.saturating_sub(bytes);
                self.shared
                    .apply_backlog_bytes
                    .store(self.apply_backlog_bytes, Ordering::Relaxed);
                self.applied_bytes += bytes;
                node.apply_ack(index);
                let done: Vec<u64> = self.pending.range(..=index).map(|(i, _)| *i).collect();
                for i in done {
                    if let Some(p) = self.pending.remove(&i) {
                        // Applied only counts if the slot still holds our entry: a
                        // deposed leader's log position may have been overwritten.
                        let ours = node
                            .store_mut()
                            .term(i)
                            .ok()
                            .flatten()
                            .map(|t| t == p.term)
                            .unwrap_or(false);
                        if ours {
                            metrics.proposal_committed.fetch_add(1, Ordering::Relaxed);
                            metrics.propose_latency.record(p.enqueued.elapsed());
                            let _ = p.tx.send(Ok(ProposalOk {
                                first_index: p.first_index,
                                last_index: i,
                                term: p.term,
                                duplicate: false,
                            }));
                            for extra in p.extra {
                                let _ = extra.send(Ok(ProposalOk {
                                    first_index: p.first_index,
                                    last_index: i,
                                    term: p.term,
                                    duplicate: false,
                                }));
                            }
                            for id in p.ids {
                                self.session_applied.apply(id);
                                self.session_pending.remove(&id);
                            }
                        } else {
                            metrics.proposal_dropped.fetch_add(1, Ordering::Relaxed);
                            let _ = p.tx.send(Err(Error::ProposalDropped));
                            for extra in p.extra {
                                let _ = extra.send(Err(Error::ProposalDropped));
                            }
                            for id in p.ids {
                                self.session_pending.remove(&id);
                            }
                        }
                    }
                }
                // A membership change is complete once its entry is applied *and*
                // the configuration it leads to is committed: for a joint
                // transition that is the `C_new` entry the leader appended after
                // the joint entry applied, so `membership_index` has moved past
                // ours and nothing joint remains.
                let settled =
                    !node.in_joint_conf() && node.applied_index() >= node.membership_index();
                if settled {
                    let done: Vec<u64> = self
                        .pending_conf
                        .range(..=node.membership_index())
                        .map(|(i, _)| *i)
                        .collect();
                    for i in done {
                        if let Some(p) = self.pending_conf.remove(&i) {
                            let ours = node
                                .store_mut()
                                .term(i)
                                .ok()
                                .flatten()
                                .map(|t| t == p.term)
                                .unwrap_or(false);
                            if ours {
                                metrics
                                    .conf_changes_committed
                                    .fetch_add(1, Ordering::Relaxed);
                                let _ = p.tx.send(Ok(ConfChangeOk {
                                    index: i,
                                    membership: node.membership().clone(),
                                }));
                            } else {
                                let _ = p.tx.send(Err(Error::ProposalDropped));
                            }
                        }
                    }
                }
            }
            Msg::SnapshotReady(meta, sink) => {
                self.snapshot_in_flight = false;
                if let Err(e) = node.commit_snapshot_sink(meta, sink) {
                    node.halt(e.clone());
                    self.shared.fail(e);
                    return Control::Stop;
                }
                metrics.snapshots.fetch_add(1, Ordering::Relaxed);
            }
            Msg::Durable(lsn) => {
                metrics.fsyncs.fetch_add(1, Ordering::Relaxed);
                node.store_mut().mark_durable(lsn);
                node.notify_durable(lsn);
            }
            Msg::Fatal(e) => {
                node.halt(e.clone());
                self.shared.fail(e);
                return Control::Stop;
            }
            Msg::Open(_) | Msg::Close { .. } => unreachable!("handled by the worker"),
        }
        Control::Continue
    }

    /// Turn the collected work into log appends: consecutive proposals as one
    /// batch, each configuration change on its own and in its arrival
    /// position, then every read of the turn with a single anchoring step.
    fn flush_order(&mut self) -> Control {
        let mut cmds: Vec<Command> = Vec::new();
        let mut waiters: Vec<(usize, Sender<Result<ProposalOk>>, Instant)> = Vec::new();
        let mut reads: Vec<u64> = Vec::new();
        for part in std::mem::take(&mut self.order) {
            match part {
                OrderPart::Propose(batch, tx, at) => {
                    waiters.push((batch.len(), tx, at));
                    cmds.extend(batch);
                }
                OrderPart::ConfChange(cc, tx) => {
                    // The proposals ahead of it go first so the log keeps the
                    // clients' submission order.
                    self.append_cmds(&mut cmds, std::mem::take(&mut waiters));
                    match self.node.propose_conf_change(cc) {
                        Ok(index) => {
                            self.metrics.conf_changes.fetch_add(1, Ordering::Relaxed);
                            self.pending_conf.insert(
                                index,
                                PendingConf {
                                    term: self.node.term(),
                                    tx,
                                    enqueued: Instant::now(),
                                },
                            );
                        }
                        Err(e) => {
                            let _ = tx.send(Err(e));
                        }
                    }
                }
                OrderPart::Read(id) => reads.push(id),
            }
        }
        self.append_cmds(&mut cmds, waiters);
        if !reads.is_empty() {
            self.metrics.read_batches.fetch_add(1, Ordering::Relaxed);
            if let Err(e) = self.node.read_index_batch(&reads) {
                self.metrics
                    .read_failed
                    .fetch_add(reads.len() as u64, Ordering::Relaxed);
                for id in reads {
                    if let Some((_, fail)) = self.read_cbs.remove(&id) {
                        fail(e.clone());
                    }
                }
            }
        }
        Control::Continue
    }

    /// Retry short-circuits for a single identified command: answered from the
    /// applied mirror, or joined to the submission already carrying it. Returns
    /// `true` when the submission must not reach the log. Batch submissions go
    /// through the normal path — the applier's table is the authority there.
    fn session_shortcut(&mut self, batch: &[Command], tx: &Sender<Result<ProposalOk>>) -> bool {
        if batch.len() != 1 {
            return false;
        }
        let Some(id) = batch[0].id else {
            return false;
        };
        if self.session_applied.contains(id) {
            let at = self.node.applied_index();
            self.metrics
                .session_shortcuts
                .fetch_add(1, Ordering::Relaxed);
            let _ = tx.send(Ok(ProposalOk {
                first_index: at,
                last_index: at,
                term: self.node.term(),
                duplicate: true,
            }));
            return true;
        }
        if let Some(end) = self.session_pending.get(&id).copied() {
            if let Some(p) = self.pending.get_mut(&end) {
                self.metrics
                    .session_shortcuts
                    .fetch_add(1, Ordering::Relaxed);
                p.extra.push(tx.clone());
                return true;
            }
        }
        false
    }

    /// Append every queued command as one batch and register each client's
    /// slice of it. `waiters` are `(command count, reply-to, submitted)` in order.
    fn append_cmds(
        &mut self,
        cmds: &mut Vec<Command>,
        waiters: Vec<(usize, Sender<Result<ProposalOk>>, Instant)>,
    ) {
        if cmds.is_empty() {
            return;
        }
        let metrics = &self.metrics;
        let lag = self
            .node
            .commit_index()
            .saturating_sub(self.node.applied_index());
        // Two bounds: entries protect the worker's bookkeeping, bytes protect
        // the process's memory. Either one shedding load is enough.
        let incoming: u64 = cmds.iter().map(|c| c.data.len() as u64).sum();
        let over_bytes = self.opts.max_apply_bytes > 0
            && self.apply_backlog_bytes + incoming > self.opts.max_apply_bytes;
        if lag > self.opts.max_apply_lag || over_bytes {
            for _ in 0..waiters.len() {
                metrics.proposal_overloaded.fetch_add(1, Ordering::Relaxed);
            }
            for (_, tx, _) in waiters {
                let _ = tx.send(Err(Error::Overloaded));
            }
            cmds.clear();
            return;
        }
        let total = cmds.len() as u64;
        metrics.order_batches.fetch_add(1, Ordering::Relaxed);
        metrics
            .order_parts
            .fetch_add(waiters.len() as u64, Ordering::Relaxed);
        // Each submission's session ids, so a retry can join it in flight and
        // the applied mirror learns them when it completes.
        let mut ids_per: Vec<Vec<CommandId>> = Vec::with_capacity(waiters.len());
        let mut at = 0usize;
        for (n, _, _) in &waiters {
            ids_per.push(cmds[at..at + n].iter().filter_map(|c| c.id).collect());
            at += n;
        }
        match self.node.propose_commands(std::mem::take(cmds)) {
            Ok((last, term)) => {
                let mut first = last + 1 - total;
                for ((n, tx, enqueued), ids) in waiters.into_iter().zip(ids_per) {
                    let last_k = first + n as u64 - 1;
                    for id in &ids {
                        self.session_pending.insert(*id, last_k);
                    }
                    self.pending.insert(
                        last_k,
                        PendingProposal {
                            first_index: first,
                            term,
                            tx,
                            enqueued,
                            ids,
                            extra: Vec::new(),
                        },
                    );
                    first = last_k + 1;
                }
            }
            Err(e) => {
                for _ in 0..waiters.len() {
                    metrics.proposal_dropped.fetch_add(1, Ordering::Relaxed);
                }
                for (_, tx, _) in waiters {
                    let _ = tx.send(Err(e.clone()));
                }
            }
        }
    }

    /// The part of a turn that does not depend on what the inbox brought:
    /// hand committed work to the applier, order fast accepts, send outbound
    /// traffic, hand fsyncs to the sync pool, expire waiters, maybe snapshot,
    /// publish leader and membership. Runs after every tick, so a group pays
    /// it once per tick interval at most (plus once per batch of messages).
    fn cycle(
        &mut self,
        apply_tx: &Sender<ApplyMsg<SM>>,
        sync_txs: &[Sender<SyncJob>],
        transport: &dyn Transport,
    ) -> Control {
        let group = self.group;
        let node = &mut self.node;
        let metrics = self.metrics.clone();

        // 1. Hand committed+durable work to the applier; reads run there too.
        if let Some(ready) = node.ready() {
            let Ready {
                ops,
                last_index,
                read_states,
                failed_reads,
                fast_committed,
            } = ready;
            for id in fast_committed {
                if let Some((tx, _)) = self.pending_fast.remove(&id) {
                    metrics.fast_committed.fetch_add(1, Ordering::Relaxed);
                    let _ = tx.send(Ok(FastOk { id }));
                }
            }
            for rs in read_states {
                if let Some((run, _)) = self.read_cbs.remove(&rs.request_id) {
                    if apply_tx.send(ApplyMsg::Read(group, run, rs.index)).is_err() {
                        return Control::Stop;
                    }
                }
            }
            for id in failed_reads {
                if let Some((_, fail)) = self.read_cbs.remove(&id) {
                    metrics.read_failed.fetch_add(1, Ordering::Relaxed);
                    fail(Error::NotLeader { leader_hint: None });
                }
            }
            if !ops.is_empty() || last_index > node.applied_index() {
                metrics.apply_batches.fetch_add(1, Ordering::Relaxed);
                metrics
                    .apply_ops
                    .fetch_add(ops.len() as u64, Ordering::Relaxed);
                let bytes = ready_bytes(&ops);
                self.apply_backlog_bytes += bytes;
                self.shared
                    .apply_backlog_bytes
                    .store(self.apply_backlog_bytes, Ordering::Relaxed);
                if apply_tx
                    .send(ApplyMsg::Ready(
                        group,
                        Ready {
                            ops,
                            last_index,
                            read_states: Vec::new(),
                            failed_reads: Vec::new(),
                            fast_committed: Vec::new(),
                        },
                    ))
                    .is_err()
                {
                    return Control::Stop;
                }
            }
        }

        // 2. Fast Mode: records accepted during the drain become ordering
        //    entries now, so the accepts that vouch for them leave with the
        //    rest of this turn's traffic.
        if let Err(e) = node.flush_fast_order() {
            node.halt(e.clone());
            self.shared.fail(e);
            return Control::Stop;
        }

        // 3. Outbound: never blocks; loss is covered by the protocol. Every
        //    group shares the peer's connection, tagged with its group id.
        for m in node.take_messages() {
            metrics.outbound.fetch_add(1, Ordering::Relaxed);
            metrics.count_outbound(m.kind());
            if let xraft_core::Message::AppendEntries {
                to,
                prev_log_index,
                entries,
                ..
            } = &m
            {
                metrics
                    .outbound_entries
                    .fetch_add(entries.len() as u64, Ordering::Relaxed);
                if TRACE.load(Ordering::Relaxed) {
                    eprintln!(
                        "[send] group {} to {to} prev {prev_log_index} n {}",
                        self.group,
                        entries.len()
                    );
                }
            }
            if transport.send_group(group, m) == SendStatus::Dropped {
                metrics.outbound_dropped.fetch_add(1, Ordering::Relaxed);
            }
        }

        // 4. Group-commit point: hand the fsyncs to the sync pool. Batches
        //    of other groups queued behind this one share its round trip.
        match node.store_mut().prepare_sync() {
            Ok(Some(batch)) => {
                metrics
                    .fsync_ops
                    .fetch_add(batch.len() as u64, Ordering::Relaxed);
                if sync_txs[sync_slot(&batch, group, sync_txs.len())]
                    .send(SyncJob {
                        group,
                        batch,
                        enqueued: Instant::now(),
                    })
                    .is_err()
                {
                    return Control::Stop;
                }
            }
            Ok(None) => {}
            Err(e) => {
                node.halt(e.clone());
                self.shared.fail(e);
                return Control::Stop;
            }
        }

        // 5. Expire proposals and membership changes the cluster never settled.
        self.expire();

        // 6. Automatic snapshots: once enough *applied* entries or bytes have
        //    accumulated since the last snapshot (not the apply lag, which is
        //    usually small). Bytes are what bound the image size: the same
        //    entry count is a 32× bigger image with 4 KiB values than with 128 B.
        if (self.opts.snapshot_entries > 0 || self.opts.snapshot_bytes > 0)
            && !self.snapshot_in_flight
            && self.shared.is_running()
            && self.node.halted().is_none()
            // A witness keeps the log but no state machine image (§40): it never
            // takes a snapshot, so it cannot serve one and need not build one.
            && !self.node.membership().is_witness(self.node.id())
        {
            let covered = self
                .node
                .store()
                .snapshot_meta()
                .map(|m| m.index)
                .unwrap_or(0);
            let since = self.node.applied_index().saturating_sub(covered);
            let by_entries = self.opts.snapshot_entries > 0 && since >= self.opts.snapshot_entries;
            let by_bytes = self.opts.snapshot_bytes > 0
                && self.applied_bytes - self.snapshot_bytes_mark >= self.opts.snapshot_bytes;
            if by_entries || by_bytes {
                if let Some(c) = self.request_snapshot(apply_tx) {
                    return c;
                }
            }
        }

        // 7. Publish leader and membership; surface a halt as a fatal error.
        self.shared
            .leader
            .store(self.node.leader_id().unwrap_or(0), Ordering::SeqCst);
        let membership_index = self.node.membership_index();
        if self.published_membership != Some(membership_index) {
            *self.shared.membership.lock().unwrap() =
                (membership_index, Some(self.node.membership().clone()));
            self.published_membership = Some(membership_index);
        }
        metrics
            .entropy_divergences
            .store(self.node.entropy_divergences(), Ordering::Relaxed);
        let (elections, gained, lost) = self.node.leadership_counters();
        metrics
            .elections_started
            .store(elections, Ordering::Relaxed);
        metrics.leadership_gained.store(gained, Ordering::Relaxed);
        metrics.leadership_lost.store(lost, Ordering::Relaxed);
        self.publish_replication();
        if let Some(e) = self.node.halted().cloned() {
            self.shared.fail(e);
            return Control::Stop;
        }
        Control::Continue
    }

    /// Replication lag is read by controllers and dashboards, not by the
    /// replication path: compute into a reused buffer and take the lock only
    /// when something moved, so a thousand idle groups cost no allocation and
    /// no contention.
    fn publish_replication(&mut self) {
        self.node.replication_lag_into(&mut self.lag_scratch);
        if self.lag_scratch != self.lag_published {
            let mut slot = self.shared.replication.lock().unwrap();
            slot.clone_from(&self.lag_scratch);
            self.lag_published.clone_from(&self.lag_scratch);
        }
    }

    fn expire(&mut self) {
        let timeout = self.opts.proposal_timeout;
        let node = &mut self.node;
        let metrics = &self.metrics;
        let dropped: Vec<u64> = self
            .pending
            .iter()
            .filter(|(_, p)| p.enqueued.elapsed() >= timeout)
            .map(|(i, _)| *i)
            .collect();
        for i in dropped {
            if let Some(p) = self.pending.remove(&i) {
                metrics.proposal_dropped.fetch_add(1, Ordering::Relaxed);
                let _ = p.tx.send(Err(Error::ProposalDropped));
                for extra in p.extra {
                    let _ = extra.send(Err(Error::ProposalDropped));
                }
                for id in p.ids {
                    self.session_pending.remove(&id);
                }
            }
        }
        let dropped: Vec<CommandId> = self
            .pending_fast
            .iter()
            .filter(|(_, (_, at))| at.elapsed() >= timeout)
            .map(|(id, _)| *id)
            .collect();
        for id in dropped {
            if let Some((tx, _)) = self.pending_fast.remove(&id) {
                metrics.fast_dropped.fetch_add(1, Ordering::Relaxed);
                node.fast_abort(id);
                let _ = tx.send(Err(Error::ProposalDropped));
            }
        }
        let dropped: Vec<u64> = self
            .pending_conf
            .iter()
            .filter(|(_, p)| p.enqueued.elapsed() >= timeout)
            .map(|(i, _)| *i)
            .collect();
        for i in dropped {
            if let Some(p) = self.pending_conf.remove(&i) {
                let _ = p.tx.send(Err(Error::ProposalDropped));
            }
        }
    }

    fn request_snapshot(&mut self, apply_tx: &Sender<ApplyMsg<SM>>) -> Option<Control> {
        if self.snapshot_in_flight {
            return None;
        }
        // A witness never snapshots (§40), even on an explicit request.
        if self.node.membership().is_witness(self.node.id()) {
            return None;
        }
        match self.node.snapshot_request() {
            Ok(Some(meta)) => {
                // The sink is the store's: the applier serializes into it and
                // the bytes never pass through the inbox.
                match self.node.snapshot_sink(&meta) {
                    Ok(sink) => {
                        self.snapshot_in_flight = true;
                        self.snapshot_bytes_mark = self.applied_bytes;
                        if apply_tx
                            .send(ApplyMsg::Snapshot(self.group, meta, sink))
                            .is_err()
                        {
                            return Some(Control::Stop);
                        }
                        None
                    }
                    Err(e) => {
                        self.node.halt(e);
                        Some(Control::Stop)
                    }
                }
            }
            Ok(None) => None,
            Err(e) => {
                self.node.halt(e);
                Some(Control::Stop)
            }
        }
    }

    /// Fail whatever is still outstanding so no client waits forever.
    fn fail_all(&mut self, err: Error) {
        for (_, p) in std::mem::take(&mut self.pending) {
            let _ = p.tx.send(Err(err.clone()));
        }
        for (_, p) in std::mem::take(&mut self.pending_conf) {
            let _ = p.tx.send(Err(err.clone()));
        }
        for (id, (tx, _)) in std::mem::take(&mut self.pending_fast) {
            self.node.fast_abort(id);
            let _ = tx.send(Err(err.clone()));
        }
        for (_, (_, fail)) in std::mem::take(&mut self.read_cbs) {
            fail(err.clone());
        }
        for part in std::mem::take(&mut self.order) {
            match part {
                OrderPart::Propose(_, tx, _) => {
                    let _ = tx.send(Err(err.clone()));
                }
                OrderPart::ConfChange(_, tx) => {
                    let _ = tx.send(Err(err.clone()));
                }
                OrderPart::Read(id) => {
                    if let Some((_, fail)) = self.read_cbs.remove(&id) {
                        fail(err.clone());
                    }
                }
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Worker thread
// ---------------------------------------------------------------------------

/// Fast Mode: once this many accepted records await ordering, the raft worker
/// stops draining and flushes them into the log before taking more input.
/// Large enough that a burst still shares one write, small enough that no
/// proposer waits behind a backlog of other people's commands.
const FAST_FLUSH_BACKLOG: usize = 256;
/// Longest a worker sleeps when no timer is pending (no groups, or all far
/// away): an upper bound on how long shutdown waits for an idle worker.
const MAX_IDLE_WAIT: Duration = Duration::from_millis(100);

/// Diagnostics switch for the raft workers (`XRAFT_TRACE=1`).
static TRACE: AtomicBool = AtomicBool::new(false);
/// Diagnostics switch for shutdown (`XRAFT_SHUTDOWN_TRACE=1`): appends to
/// `XRAFT_TEST_DIR/xraft-shutdown.log`, out of reach of the test harness's
/// output capture, so a hang can be located after the fact.
static SHUTDOWN_TRACE: AtomicBool = AtomicBool::new(false);

fn shutdown_trace(msg: String) {
    use std::io::Write;
    if !SHUTDOWN_TRACE.load(Ordering::Relaxed) {
        return;
    }
    let us = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_micros())
        .unwrap_or(0);
    let dir = std::env::var("XRAFT_TEST_DIR")
        .unwrap_or_else(|_| std::env::temp_dir().to_string_lossy().into_owned());
    if let Ok(mut f) = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(std::path::Path::new(&dir).join("xraft-shutdown.log"))
    {
        let _ = writeln!(f, "{us} {msg}");
    }
}

/// splitmix64: a cheap, fixed hash, so a group's phase is the same on every
/// node that hosts it — heartbeats of one group then line up across the
/// cluster instead of arriving at the leader spread over the whole interval.
pub(crate) fn phase_of(group: u64) -> u64 {
    let mut z = group.wrapping_add(0x9e37_79b9_7f4a_7c15);
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^ (z >> 31)
}

/// Everything one worker thread owns.
struct Worker<SM> {
    cfg: Arc<ServerConfig>,
    flags: Arc<Flags>,
    apply_tx: Sender<ApplyMsg<SM>>,
    sync_txs: Vec<Sender<SyncJob>>,
    transport: Arc<dyn Transport>,
    /// Dense slots; `index` maps group id → slot, `free` lists holes.
    groups: Vec<Option<GroupState<SM>>>,
    index: HashMap<u64, usize>,
    free: Vec<usize>,
    /// `(deadline, slot)`; stale entries (closed group, rescheduled tick) are
    /// recognised and skipped when they surface.
    timers: BinaryHeap<Reverse<(Instant, usize)>>,
    /// This drain's messages per slot; `active` lists the slots that have some.
    buckets: Vec<Vec<Msg<SM>>>,
    active: Vec<usize>,
    in_active: Vec<bool>,
    /// Slots whose tick is due in this turn.
    due: Vec<bool>,
}

impl<SM: StateMachine + Send + 'static> Worker<SM> {
    fn mark_active(&mut self, slot: usize) {
        if !self.in_active[slot] {
            self.in_active[slot] = true;
            self.active.push(slot);
        }
    }

    /// Take one inbox item. Returns `true` for a Fast Mode proposal (the drain
    /// counts them to decide when to stop and flush).
    fn deliver(&mut self, group: u64, msg: Msg<SM>) -> bool {
        match msg {
            Msg::Open(open) => {
                let OpenGroup {
                    node,
                    sm,
                    shared,
                    opts,
                    done,
                } = *open;
                let r = self.open(group, node, sm, shared, opts);
                let _ = done.try_send(r);
            }
            Msg::Close { done } => {
                // Already unloaded (halted): closing is idempotent.
                if let Some(&slot) = self.index.get(&group) {
                    self.remove(slot);
                    self.flags.stats.closed.fetch_add(1, Ordering::Relaxed);
                }
                let _ = done.try_send(Ok(()));
            }
            Msg::ProposeFast { .. } => {
                if let Some(&slot) = self.index.get(&group) {
                    self.mark_active(slot);
                    self.buckets[slot].push(msg);
                    return true;
                }
                self.flags
                    .stats
                    .unknown_group
                    .fetch_add(1, Ordering::Relaxed);
            }
            msg => {
                // Unknown group (never opened here, or already halted): its
                // waiters were failed when it went away; nothing to do.
                if let Some(&slot) = self.index.get(&group) {
                    self.mark_active(slot);
                    self.buckets[slot].push(msg);
                } else {
                    self.flags
                        .stats
                        .unknown_group
                        .fetch_add(1, Ordering::Relaxed);
                }
            }
        }
        false
    }

    fn open(
        &mut self,
        group: u64,
        node: RaftNode,
        sm: SM,
        shared: Arc<Shared<SM>>,
        opts: GroupOptions,
    ) -> Result<()> {
        if self.index.contains_key(&group) {
            return Err(Error::InvalidConfig(format!(
                "group {group} is already open"
            )));
        }
        self.apply_tx
            .send(ApplyMsg::Open(group, sm, shared.clone()))
            .map_err(|_| Error::NotStarted)?;
        let slot = match self.free.pop() {
            Some(s) => s,
            None => {
                let s = self.groups.len();
                self.groups.push(None);
                self.buckets.push(Vec::new());
                self.in_active.push(false);
                self.due.push(false);
                s
            }
        };
        // Phase spread: the first tick waits `hash % spread` tick periods,
        // after which the group keeps its own phase.
        let spread = u64::from(self.cfg.tick_spread.max(1));
        let phase = (phase_of(group) % spread) as u32;
        let next_tick = Instant::now() + opts.tick * phase;
        self.timers.push(Reverse((next_tick, slot)));
        self.index.insert(group, slot);
        self.groups[slot] = Some(GroupState::new(group, opts, node, shared, next_tick));
        self.flags.stats.opened.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    /// Unload one group: fail its waiters with its recorded failure (or
    /// `NotStarted` for a clean close), flush its log unless crashing, drop
    /// its state machine. Only this group is affected.
    fn remove(&mut self, slot: usize) {
        if let Some(mut g) = self.groups[slot].take() {
            self.index.remove(&g.group);
            self.free.push(slot);
            self.buckets[slot].clear();
            self.in_active[slot] = false;
            self.due[slot] = false;
            // Whether it halted or was closed, the handle is dead from here on:
            // clients get the recorded failure, or `NotStarted` for a close.
            g.shared.running.store(false, Ordering::SeqCst);
            let err = g.shared.failure();
            g.fail_all(err);
            if !self.flags.crash.load(Ordering::SeqCst) {
                let _ = g.node.persist();
            }
            if let Some(st) = g.node.store().stats() {
                self.flags
                    .stats
                    .store_stats
                    .lock()
                    .unwrap()
                    .retain(|s| !Arc::ptr_eq(s, &st));
            }
            let _ = self.apply_tx.send(ApplyMsg::Close(g.group));
        }
    }

    /// One turn: fire due ticks, then give every group with work (messages or
    /// a tick) exactly one pass — its messages in order, its proposals as one
    /// log batch, its tick, its cycle. Groups with nothing stay untouched.
    fn turn(&mut self) {
        let now = Instant::now();
        while let Some(Reverse((at, slot))) = self.timers.peek() {
            if *at > now {
                break;
            }
            let (at, slot) = (*at, *slot);
            self.timers.pop();
            let Some(g) = self.groups[slot].as_ref() else {
                continue;
            };
            if g.next_tick != at {
                continue; // stale: the group was closed or rescheduled
            }
            self.due[slot] = true;
            self.mark_active(slot);
        }
        self.active.sort_unstable();
        self.active.dedup();
        let mut halted = Vec::new();
        for i in 0..self.active.len() {
            let slot = self.active[i];
            let mut control = Control::Continue;
            if let Some(g) = self.groups[slot].as_mut() {
                for msg in self.buckets[slot].drain(..) {
                    control = g.handle(msg, &self.apply_tx);
                    if control == Control::Stop {
                        break;
                    }
                }
                self.buckets[slot].clear();
                if control == Control::Continue {
                    control = g.flush_order();
                }
                if control == Control::Continue && self.due[slot] {
                    g.node.tick();
                    g.metrics.ticks.fetch_add(1, Ordering::Relaxed);
                    // Drift-free: the next tick is one period after the one
                    // that just fired, not after `now` — a worker woken late
                    // by the OS would otherwise stretch every group's tick
                    // by its wake-up latency, a few percent at a thousand
                    // groups. Measured against the clock *now*, after this
                    // group's messages were handled, never against the
                    // turn's start: a stale `now` could accept a deadline
                    // already in the past and tick the group every turn.
                    // More than a period late means a real backlog; resync so
                    // the missed ticks do not burst.
                    let resched = Instant::now();
                    let fired = g.next_tick;
                    g.next_tick = if resched > fired + g.opts.tick {
                        resched + g.opts.tick
                    } else {
                        fired + g.opts.tick
                    };
                    self.timers.push(Reverse((g.next_tick, slot)));
                }
                if control == Control::Continue {
                    control = g.cycle(&self.apply_tx, &self.sync_txs, self.transport.as_ref());
                }
                if control == Control::Stop {
                    halted.push(slot);
                }
            }
            self.in_active[slot] = false;
            self.due[slot] = false;
        }
        self.active.clear();
        for slot in halted {
            self.remove(slot);
            self.flags.stats.halted.fetch_add(1, Ordering::Relaxed);
        }
    }

    fn wait_duration(&self) -> Duration {
        let mut wait = MAX_IDLE_WAIT;
        if let Some(Reverse((at, _))) = self.timers.peek() {
            wait = wait.min(at.saturating_duration_since(Instant::now()));
        }
        wait
    }

    /// Runtime stop: fail every group's waiters and hand every log's final
    /// batch to the sync pool, which drains before it exits — bounded fsync
    /// concurrency (F threads) instead of one blocking fsync per group per
    /// worker, which on a disk that collapses under parallel flushes is the
    /// difference between milliseconds and tens of milliseconds per group.
    fn finish(&mut self) {
        let crash = self.flags.crash.load(Ordering::SeqCst);
        for g in self.groups.iter_mut().flatten() {
            let err = g.shared.failure();
            g.fail_all(err);
            if !crash {
                let group = g.group;
                if let Ok(Some(batch)) = g.node.store_mut().prepare_sync() {
                    let slot = sync_slot(&batch, group, self.sync_txs.len());
                    let _ = self.sync_txs[slot].send(SyncJob {
                        group,
                        batch,
                        enqueued: Instant::now(),
                    });
                }
            }
        }
        self.groups.clear();
    }
}

fn worker_loop<SM: StateMachine + Send + 'static>(
    cfg: Arc<ServerConfig>,
    flags: Arc<Flags>,
    rx: Receiver<Inbox<SM>>,
    apply_tx: Sender<ApplyMsg<SM>>,
    sync_txs: Vec<Sender<SyncJob>>,
    transport: Arc<dyn Transport>,
) {
    let mut worker = Worker {
        cfg,
        flags: flags.clone(),
        apply_tx,
        sync_txs,
        transport,
        groups: Vec::new(),
        index: HashMap::new(),
        free: Vec::new(),
        timers: BinaryHeap::new(),
        buckets: Vec::new(),
        active: Vec::new(),
        in_active: Vec::new(),
        due: Vec::new(),
    };
    // The message a timed wait returned; processed first next iteration so
    // nothing is ever put back on the channel.
    let mut carried: Option<Inbox<SM>> = None;

    while flags.is_running() {
        let turn_start = Instant::now();
        // 1. Drain the inbox, bounded so a flood cannot starve the timers, and
        //    bucket it by group. Fast Mode accepts are ordered once the backlog
        //    is large enough: every proposer waits on this leader's ordering
        //    write, so piling up more input first only lengthens their
        //    critical path.
        let mut handled = 0usize;
        let mut fast_backlog = 0usize;
        while handled < worker.cfg.max_messages_per_loop {
            let (group, msg) = match carried.take().or_else(|| rx.try_recv().ok()) {
                Some(x) => x,
                None => break,
            };
            handled += 1;
            if worker.deliver(group, msg) {
                fast_backlog += 1;
            }
            if fast_backlog >= FAST_FLUSH_BACKLOG {
                break;
            }
        }
        // 2. Due ticks, then one turn per group with work.
        worker.turn();
        let stats = &flags.stats;
        stats.worker_turns.fetch_add(1, Ordering::Relaxed);
        stats
            .worker_busy_ns
            .fetch_add(turn_start.elapsed().as_nanos() as u64, Ordering::Relaxed);
        // 3. Wait for the next event or the earliest deadline, whichever is first.
        match rx.recv_timeout(worker.wait_duration()) {
            Ok(x) => carried = Some(x),
            Err(RecvTimeoutError::Timeout) => {}
            // Every sender is gone: the runtime is being dropped. Finish like a
            // stop so logs are flushed.
            Err(RecvTimeoutError::Disconnected) => break,
        }
    }
    worker.finish();
}

// ---------------------------------------------------------------------------
// Apply thread (one per worker; owns every state machine of its groups)
// ---------------------------------------------------------------------------

struct ApplyGroup<SM> {
    sm: SM,
    /// Fast Mode deduplication table; travels inside every snapshot so a
    /// replica restored from one still recognises duplicates ordered before it.
    sessions: Sessions,
    /// The worker's published view of this group: leadership (migration
    /// forwards are leader-only, §50) and metrics.
    shared: Arc<Shared<SM>>,
}

impl<SM> ApplyGroup<SM> {
    /// Migration forwards are leader-only (§50): every replica applies, but
    /// only the leader's forwards are needed — a follower proposing to its
    /// local target replica would fail `NotLeader` and stall. A leader change
    /// can leave entries the new leader applied as a follower unforwarded;
    /// the executor's fence repair (absolute values at the read index, §50.2)
    /// closes that gap before Handover.
    fn is_leader(&self) -> bool {
        self.shared.leader.load(Ordering::Relaxed) == self.shared.id
    }
}

/// Bounded send that stays responsive to shutdown: `SyncSender::send` would
/// block forever once the receiving loop has exited (a joined worker, a
/// stopped forwarder), wedging `join_all`.
fn send_live<T>(tx: &SyncSender<T>, mut value: T, flags: &Flags) -> bool {
    loop {
        if !flags.is_running() {
            return false;
        }
        match tx.try_send(value) {
            Ok(()) => return true,
            Err(TrySendError::Full(v)) => {
                value = v;
                std::thread::sleep(Duration::from_millis(1));
            }
            Err(TrySendError::Disconnected(_)) => return false,
        }
    }
}

/// The migration forwarder (§50): one thread proposes the apply threads'
/// `ForwardJob`s to their target groups. Jobs of one source reach the target
/// in apply order — FIFO channel, and the target's high-water dedup *requires*
/// that order (a later index applied first would swallow an earlier one).
/// Batching jobs of one target amortizes the commit round trip.
///
/// A failed attempt retries the whole batch: the target skips whatever a
/// previous attempt already committed, so a retry stays exactly-once. A
/// target that stays unreachable past `deadline` halts the *source* groups
/// feeding it (fault isolation): their waiters fail, the rest of the process
/// carries on, and the migration executor resumes or aborts from the
/// persisted watermarks. Halting — not retrying forever — is what keeps the
/// meta group able to abort: its apply thread may be the one blocked on the
/// full forward channel.
fn forward_loop<SM>(
    rx: Receiver<ForwardJob>,
    inboxes: Vec<SyncSender<Inbox<SM>>>,
    net: Arc<MigrationNet>,
    flags: Arc<Flags>,
    deadline: Duration,
) {
    // Jobs of another target met while batching or draining; older than
    // anything still in `rx`, so they go first when their turn comes.
    let mut held: std::collections::VecDeque<ForwardJob> = std::collections::VecDeque::new();
    loop {
        let first = match held.pop_front() {
            Some(j) => j,
            None => match rx.recv_timeout(Duration::from_millis(100)) {
                Ok(j) => j,
                Err(RecvTimeoutError::Timeout) => {
                    if !flags.is_running() {
                        return;
                    }
                    continue;
                }
                Err(RecvTimeoutError::Disconnected) => return,
            },
        };
        if !flags.is_running() {
            return;
        }
        let target = first.target;
        let mut bytes = first.payload.len();
        let mut batch = vec![first];
        while batch.len() < 256 && bytes < (1 << 20) {
            let next = match held.front() {
                Some(j) if j.target == target => held.pop_front(),
                Some(_) => break,
                None => rx.try_recv().ok(),
            };
            match next {
                Some(j) if j.target == target => {
                    bytes += j.payload.len();
                    batch.push(j);
                }
                Some(j) => {
                    held.push_back(j);
                    break;
                }
                None => break,
            }
        }
        let started = Instant::now();
        let mut last_err = Error::NotStarted;
        let mut ok = false;
        'attempts: while flags.is_running() && started.elapsed() < deadline {
            match net.resolve(target) {
                Route::Local => {
                    let (tx, ack) = channel::<Result<ProposalOk>>();
                    let cmds = batch
                        .iter()
                        .map(|j| Command::plain(j.payload.clone()))
                        .collect();
                    if !send_live(
                        &inboxes[(target as usize) % inboxes.len()],
                        (target, Msg::Propose { batch: cmds, tx }),
                        &flags,
                    ) {
                        return;
                    }
                    // Wait for this attempt's verdict. A recv timeout is not a
                    // failed proposal — the waiter is still live; only a verdict
                    // (or the overall deadline) ends the attempt.
                    loop {
                        if !flags.is_running() {
                            return;
                        }
                        match ack.recv_timeout(Duration::from_millis(200)) {
                            Ok(Ok(_)) => {
                                ok = true;
                                break 'attempts;
                            }
                            Ok(Err(e)) => {
                                last_err = e;
                                break;
                            }
                            Err(RecvTimeoutError::Disconnected) => {
                                last_err = Error::NotStarted;
                                break;
                            }
                            Err(RecvTimeoutError::Timeout) => {
                                if started.elapsed() >= deadline {
                                    break 'attempts;
                                }
                            }
                        }
                    }
                }
                Route::Remote(node) => {
                    // Cross-node (§50.15): forward the whole batch to the
                    // target's leader in one wire message and await one ack —
                    // one round trip per batch, not per op. Each payload carries
                    // its own source for the target's per-key dedup; a NotLeader
                    // hint re-routes the retry, which the target deduplicates.
                    let payloads: Vec<Vec<u8>> = batch.iter().map(|j| j.payload.clone()).collect();
                    let source = batch[0].source;
                    match net.send_forward(source, target, node, payloads) {
                        Ok(_) => {
                            ok = true;
                            break 'attempts;
                        }
                        Err(Error::NotLeader {
                            leader_hint: Some(h),
                        }) => {
                            net.set_route(target, h);
                            last_err = Error::NotLeader {
                                leader_hint: Some(h),
                            };
                        }
                        Err(e) => last_err = e,
                    }
                }
                Route::Unknown => {
                    last_err = Error::NotStarted;
                }
            }
            flags
                .stats
                .forward_retries
                .fetch_add(batch.len() as u64, Ordering::Relaxed);
            std::thread::sleep(Duration::from_millis(20));
        }
        if ok {
            flags
                .stats
                .forwards
                .fetch_add(batch.len() as u64, Ordering::Relaxed);
            continue;
        }
        if !flags.is_running() {
            return;
        }
        // Stalled target: halt every source feeding it and discard their
        // queued jobs; other targets' jobs stay held, in order.
        let mut sources: Vec<u64> = batch.iter().map(|j| j.source).collect();
        while let Ok(j) = rx.try_recv() {
            if j.target == target {
                sources.push(j.source);
            } else {
                held.push_back(j);
            }
        }
        sources.sort_unstable();
        sources.dedup();
        let err = Error::StateMachine(format!(
            "migration forward to group {target} stalled: {last_err}"
        ));
        for s in sources {
            if !send_live(
                &inboxes[(s as usize) % inboxes.len()],
                (s, Msg::Fatal(err.clone())),
                &flags,
            ) {
                return;
            }
        }
    }
}

/// Messages to groups that are gone (closed or halted) are dropped: a read
/// or local read then drops its reply sender, which the client sees as
/// `NotStarted` — the same answer its worker already gave everything else.
fn apply_loop<SM: StateMachine + Send + 'static>(
    rx: Receiver<ApplyMsg<SM>>,
    inbox: SyncSender<Inbox<SM>>,
    fwd: SyncSender<ForwardJob>,
    flags: Arc<Flags>,
) {
    let mut groups: HashMap<u64, ApplyGroup<SM>> = HashMap::new();
    loop {
        let msg = match rx.recv_timeout(Duration::from_millis(100)) {
            Ok(m) => m,
            Err(RecvTimeoutError::Timeout) => {
                if !flags.is_running() {
                    return;
                }
                continue;
            }
            Err(RecvTimeoutError::Disconnected) => return,
        };
        match msg {
            ApplyMsg::Open(g, sm, shared) => {
                groups.insert(
                    g,
                    ApplyGroup {
                        sm,
                        sessions: Sessions::default(),
                        shared,
                    },
                );
            }
            ApplyMsg::Close(g) => {
                groups.remove(&g);
            }
            ApplyMsg::Ready(g, ready) => {
                let Some(grp) = groups.get_mut(&g) else {
                    continue;
                };
                let mut failed = None;
                let mut duplicates = Vec::new();
                let bytes = ready_bytes(&ready.ops);
                for op in ready.ops {
                    match op {
                        ApplyOp::Entry(e) => {
                            let session = e.entry_type == EntryType::Session;
                            if e.entry_type == EntryType::Fast || session {
                                // An ordering record or a session command: apply
                                // the payload unless this replica already
                                // executed the same id.
                                let parts = if session {
                                    e.session_parts()
                                } else {
                                    e.fast_parts()
                                };
                                let Some((id, payload)) = parts else {
                                    failed = Some(Error::StateMachine(format!(
                                        "malformed identified entry at {}",
                                        e.index
                                    )));
                                    break;
                                };
                                if !grp.sessions.apply(id) {
                                    if session {
                                        grp.shared
                                            .metrics
                                            .session_duplicates
                                            .fetch_add(1, Ordering::Relaxed);
                                        duplicates.push((id, e.index));
                                    } else {
                                        grp.shared
                                            .metrics
                                            .fast_duplicates
                                            .fetch_add(1, Ordering::Relaxed);
                                    }
                                    continue;
                                }
                                let cmd = Entry::normal(e.index, e.term, payload.to_vec());
                                if let Err(err) = grp.sm.apply(e.index, &cmd) {
                                    failed = Some(Error::StateMachine(err.to_string()));
                                    break;
                                }
                                if grp.is_leader() {
                                    for f in grp.sm.migration_forward(g, e.index, &cmd) {
                                        let job = ForwardJob {
                                            source: g,
                                            target: f.target,
                                            payload: f.op,
                                        };
                                        if !send_live(&fwd, job, &flags) {
                                            return;
                                        }
                                    }
                                }
                                continue;
                            }
                            if let Err(err) = grp.sm.apply(e.index, &e) {
                                failed = Some(Error::StateMachine(err.to_string()));
                                break;
                            }
                            // Range migration (§50): enqueue the forward in
                            // apply order; the bounded channel pushes back on
                            // this thread when the forwarder falls behind.
                            if grp.is_leader() {
                                for f in grp.sm.migration_forward(g, e.index, &e) {
                                    let job = ForwardJob {
                                        source: g,
                                        target: f.target,
                                        payload: f.op,
                                    };
                                    if !send_live(&fwd, job, &flags) {
                                        return;
                                    }
                                }
                            }
                        }
                        ApplyOp::RestoreSnapshot(_, reader) => {
                            // Streamed straight out of the store's snapshot
                            // file through the machine; the image is never
                            // assembled in memory.
                            match Sessions::read_snapshot_prefix(reader)
                                .and_then(|(restored, mut rest)| {
                                    grp.sessions = restored;
                                    grp.sm.restore_from(&mut *rest)?;
                                    // A machine may stop at its own record
                                    // count, short of the end. Drain what is
                                    // left so a store that checksums the image
                                    // gets to check it: a corrupt snapshot must
                                    // fail here, not become this replica's state.
                                    let mut tail = [0u8; 8192];
                                    while rest.read(&mut tail)? > 0 {}
                                    Ok(())
                                })
                                .map_err(|e| match e {
                                    Error::ChecksumMismatch => Error::ChecksumMismatch,
                                    other => Error::StateMachine(other.to_string()),
                                }) {
                                Ok(()) => {}
                                Err(e) => failed = Some(e),
                            }
                        }
                    }
                }
                if let Some(e) = failed {
                    // Only this group is lost: the worker unloads it, and the
                    // machines of the other groups on this thread carry on.
                    let _ = inbox.send((g, Msg::Fatal(e)));
                    groups.remove(&g);
                    continue;
                }
                // Duplicates first: a repeat is already applied, so its waiter
                // can be settled now — before `ApplyDone` completes the pending
                // entry as an ordinary proposal and loses the distinction.
                if !duplicates.is_empty()
                    && inbox.send((g, Msg::SessionDuplicates(duplicates))).is_err()
                {
                    return;
                }
                // Publish the dedup-table size for memory monitoring (§50.16):
                // one atomic store per batch, read off the hot path by a scrape.
                grp.shared
                    .dedup_entries
                    .store(grp.sm.dedup_entries(), Ordering::Relaxed);
                if inbox
                    .send((
                        g,
                        Msg::ApplyDone {
                            index: ready.last_index,
                            bytes,
                        },
                    ))
                    .is_err()
                {
                    return;
                }
            }
            ApplyMsg::Read(g, run, read_index) => {
                if let Some(grp) = groups.get(&g) {
                    run(&grp.sm, read_index);
                }
            }
            ApplyMsg::ReadLocal(g, run) => {
                if let Some(grp) = groups.get(&g) {
                    run(&grp.sm);
                }
            }
            ApplyMsg::Snapshot(g, meta, mut sink) => {
                if let Some(grp) = groups.get_mut(&g) {
                    // Envelope first (dedup table), then the machine's bytes
                    // through the same sink, piece by piece.
                    let written = grp
                        .sessions
                        .write_snapshot_to(sink.as_mut(), |w| grp.sm.snapshot_to(w))
                        .map_err(|e| Error::StateMachine(e.to_string()));
                    match written {
                        Ok(()) => {
                            if inbox.send((g, Msg::SnapshotReady(meta, sink))).is_err() {
                                return;
                            }
                        }
                        Err(e) => {
                            let _ = inbox.send((g, Msg::Fatal(e)));
                            groups.remove(&g);
                        }
                    }
                }
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Sync pool (fsync threads shared by every worker's groups)
// ---------------------------------------------------------------------------

/// Which sync thread runs a batch. Every batch of one shared durability domain
/// must queue on the *same* thread: that is the only place they can coalesce
/// into one fsync, and it keeps the domain's runs serial. A batch with no domain
/// is its own log, so those spread by group.
fn sync_slot(batch: &SyncBatch, group: u64, threads: usize) -> usize {
    match batch.domain() {
        Some(d) => (d as usize) % threads,
        None => (group as usize) % threads,
    }
}

/// A kept batch ready to run: its group, Lsn, the batch itself, and the groups
/// whose coalesced batches it covers (reported durable with it).
type PendingSync = (u64, Lsn, SyncBatch, Vec<(u64, Lsn)>);

/// Group commit: take what queued up, run as few fsyncs as it allows, and report
/// each group's durable Lsn the moment the fsync covering it returns (a group
/// never waits behind an unrelated log's fsync). Two levels of coalescing, both
/// from the same rule — durability advances in Lsn order inside one log:
///
/// * **one group**: only its newest batch runs, so a backed-up queue costs one
///   fsync per group per drain, not one per batch;
/// * **one [`SyncBatch::domain`]**: the members share one physical log and one
///   Lsn space, so only the domain's newest batch runs and it covers all the
///   others. Their groups are still told their *own* Lsn is durable: dropping a
///   batch must never drop the report its group is waiting for.
///
/// A batch with no domain is its own log and never coalesces with another's. A
/// failure fails its group — or every member of its domain, since they share the
/// log that just failed.
fn sync_loop<SM: Send>(
    rx: Receiver<SyncJob>,
    inboxes: Vec<SyncSender<Inbox<SM>>>,
    flags: Arc<Flags>,
) {
    loop {
        let first = match rx.recv_timeout(Duration::from_millis(100)) {
            Ok(j) => j,
            // Only every sender going away ends this thread: a worker hands
            // over its groups' final batches on the way out, and those must
            // run. (Checking `running` here could abandon a job that is
            // still in flight.)
            Err(RecvTimeoutError::Timeout) => continue,
            Err(RecvTimeoutError::Disconnected) => return,
        };
        // A crash discards work that was handed over but not yet fsynced.
        if flags.crash.load(Ordering::SeqCst) {
            return;
        }
        let mut jobs = vec![first];
        while let Ok(j) = rx.try_recv() {
            jobs.push(j);
        }
        let stats = &flags.stats;
        let now = Instant::now();
        let mut kept: Vec<Option<SyncJob>> = Vec::new();
        let mut slot_of: HashMap<u64, usize> = HashMap::new();
        for j in jobs {
            stats.sync_wait_ns.fetch_add(
                now.saturating_duration_since(j.enqueued).as_nanos() as u64,
                Ordering::Relaxed,
            );
            stats.sync_jobs.fetch_add(1, Ordering::Relaxed);
            match slot_of.get(&j.group) {
                Some(&i) => {
                    kept[i] = Some(j);
                    stats.sync_coalesced.fetch_add(1, Ordering::Relaxed);
                }
                None => {
                    slot_of.insert(j.group, kept.len());
                    kept.push(Some(j));
                }
            }
        }
        drop(slot_of);
        // Second level: one run per domain. Batches of different groups arrive
        // in whatever order their workers handed them over, so the winner is the
        // largest Lsn, not the last arrival.
        let mut domain_slot: HashMap<u64, usize> = HashMap::new();
        let mut covered: HashMap<u64, Vec<(u64, Lsn)>> = HashMap::new();
        for i in 0..kept.len() {
            let Some(domain) = kept[i].as_ref().and_then(|j| j.batch.domain()) else {
                continue;
            };
            let Some(&k) = domain_slot.get(&domain) else {
                domain_slot.insert(domain, i);
                continue;
            };
            let newer =
                kept[i].as_ref().unwrap().batch.lsn() > kept[k].as_ref().unwrap().batch.lsn();
            let loser = if newer {
                let winner = kept[i].take().unwrap();
                kept[k].replace(winner).unwrap()
            } else {
                kept[i].take().unwrap()
            };
            covered
                .entry(domain)
                .or_default()
                .push((loser.group, loser.batch.lsn()));
            stats.sync_coalesced.fetch_add(1, Ordering::Relaxed);
        }
        drop(domain_slot);
        // Independent logs' fsyncs run in parallel. The kept batches are one per
        // durability domain (or per domain-less group): different files, different
        // io locks. Running them serially let one file's fsync latency spike stall
        // every other log queued on this thread (the §35.4 residual collapse); in
        // parallel each log is reported durable as soon as its own fsync returns.
        let mut runs: Vec<PendingSync> = Vec::new();
        for j in kept.into_iter().flatten() {
            let SyncJob { group, batch, .. } = j;
            let lsn = batch.lsn();
            let cov = batch
                .domain()
                .and_then(|d| covered.remove(&d))
                .unwrap_or_default();
            runs.push((group, lsn, batch, cov));
        }
        if runs.len() <= 1 {
            // The common single-log drain: run inline, no thread spawn.
            for (group, lsn, batch, cov) in runs {
                let run_start = Instant::now();
                let r = batch.run().map(|_| ());
                stats
                    .sync_run_ns
                    .fetch_add(run_start.elapsed().as_nanos() as u64, Ordering::Relaxed);
                let report = |g: u64, l: Lsn| {
                    let msg = match &r {
                        Ok(()) => Msg::Durable(l),
                        Err(e) => Msg::Fatal(e.clone()),
                    };
                    // A closed inbox means the group is gone; its fsync still counted.
                    let _ = inboxes[(g as usize) % inboxes.len()].send((g, msg));
                };
                report(group, lsn);
                for (g, l) in cov {
                    report(g, l);
                }
            }
        } else {
            std::thread::scope(|s| {
                for (group, lsn, batch, cov) in runs {
                    let inboxes = &inboxes;
                    s.spawn(move || {
                        let run_start = Instant::now();
                        let r = batch.run().map(|_| ());
                        stats
                            .sync_run_ns
                            .fetch_add(run_start.elapsed().as_nanos() as u64, Ordering::Relaxed);
                        let report = |g: u64, l: Lsn| {
                            let msg = match &r {
                                Ok(()) => Msg::Durable(l),
                                Err(e) => Msg::Fatal(e.clone()),
                            };
                            let _ = inboxes[(g as usize) % inboxes.len()].send((g, msg));
                        };
                        report(group, lsn);
                        for (g, l) in cov {
                            report(g, l);
                        }
                    });
                }
            });
        }
    }
}

// ---------------------------------------------------------------------------
// Runtime: threads, transport and the group registry handle
// ---------------------------------------------------------------------------

/// A worker's join handles plus the inbox sender clients and `open_group`
/// need; the sender is dropped explicitly on stop so the apply and sync
/// threads see every channel close once the workers are gone.
struct WorkerSlot<SM> {
    worker: Option<JoinHandle<()>>,
    apply: Option<JoinHandle<()>>,
    inbox: Option<SyncSender<Inbox<SM>>>,
}

/// Threads and transport of one process. [`crate::Node`] runs one group on it;
/// the multi-group server opens as many as it likes.
pub(crate) struct Runtime<SM> {
    flags: Arc<Flags>,
    workers: Vec<WorkerSlot<SM>>,
    sync_threads: Vec<JoinHandle<()>>,
    forwarder: Option<JoinHandle<()>>,
    migration_recv: Option<JoinHandle<()>>,
    net: Arc<MigrationNet>,
    transport: Arc<dyn Transport>,
}

impl<SM: StateMachine + Send + 'static> Runtime<SM> {
    /// Build the transport, then start `workers` raft + apply threads and
    /// `fsync_threads` sync threads. Nothing runs until a group is opened.
    pub(crate) fn start(cfg: ServerConfig, transport: TransportFactory) -> Result<Self> {
        if std::env::var("XRAFT_TRACE").is_ok() {
            TRACE.store(true, Ordering::Relaxed);
        }
        if std::env::var("XRAFT_SHUTDOWN_TRACE").is_ok() {
            SHUTDOWN_TRACE.store(true, Ordering::Relaxed);
        }
        let workers = cfg.workers.max(1);
        let fsync_threads = cfg.effective_fsync_threads();
        let flags = Arc::new(Flags::new());
        let capacity = cfg.inbox_capacity.max(1);
        let (inbox_txs, inbox_rxs): (Vec<_>, Vec<_>) = (0..workers)
            .map(|_| sync_channel::<Inbox<SM>>(capacity))
            .unzip();
        let (apply_txs, apply_rxs): (Vec<_>, Vec<_>) =
            (0..workers).map(|_| channel::<ApplyMsg<SM>>()).unzip();
        let (sync_txs, sync_rxs): (Vec<_>, Vec<_>) =
            (0..fsync_threads).map(|_| channel::<SyncJob>()).unzip();

        // Every group's inbound traffic reaches its worker's inbox through
        // one closure shared by every reader thread. A full inbox blocks the
        // reader: that is how a busy worker pushes back on its peers.
        // Cross-node migration forwards/acks (§50.8) are intercepted here and
        // routed to the migration receive loop — they are not consensus traffic.
        let net = Arc::new(MigrationNet::new(capacity));
        let sink: Sink = {
            let inboxes = inbox_txs.clone();
            let net = net.clone();
            Box::new(move |group, m| match m {
                Message::MigrationForward {
                    from,
                    source_group,
                    target_group,
                    request_id,
                    payloads,
                    ..
                } => net.inbound(InboundMigration::Forward {
                    from_node: from,
                    source_group,
                    target_group,
                    request_id,
                    payloads,
                }),
                Message::MigrationForwardAck {
                    request_id,
                    code,
                    last_index,
                    leader_hint,
                    ..
                } => net.inbound(InboundMigration::Ack {
                    request_id,
                    result: ack_result(code, last_index, leader_hint),
                }),
                #[cfg(feature = "migration")]
                Message::MigrationRead {
                    from,
                    target_group,
                    request_id,
                    kind,
                    start,
                    end,
                    arg,
                    ..
                } => net.inbound(InboundMigration::Read {
                    from_node: from,
                    target_group,
                    request_id,
                    kind,
                    start,
                    end,
                    arg,
                }),
                #[cfg(feature = "migration")]
                Message::MigrationReadAck {
                    request_id,
                    code,
                    payload,
                    leader_hint,
                    ..
                } => net.inbound(InboundMigration::ReadAck {
                    request_id,
                    result: crate::migration_net::read_ack_result(code, payload, leader_hint),
                }),
                m => inboxes[(group as usize) % inboxes.len()]
                    .send((group, Msg::Inbound(m)))
                    .is_ok(),
            })
        };
        let transport = transport(sink)?;
        net.set_transport(transport.clone());
        let cfg = Arc::new(cfg);

        let sync_threads = sync_rxs
            .into_iter()
            .enumerate()
            .map(|(f, rx)| {
                let inboxes = inbox_txs.clone();
                let flags = flags.clone();
                spawn_named(format!("xraft-sync-{f}"), move || {
                    sync_loop(rx, inboxes, flags)
                })
            })
            .collect();

        // Range-migration forwards (§50): apply threads enqueue, one forwarder
        // proposes to the target groups. Bounded like an inbox — a stalled
        // target pushes back on the apply thread, not on memory.
        let (fwd_tx, fwd_rx) = sync_channel::<ForwardJob>(capacity);
        let forwarder = spawn_named("xraft-forward".to_string(), {
            let inboxes = inbox_txs.clone();
            let flags = flags.clone();
            let net = net.clone();
            let deadline = cfg.proposal_timeout;
            move || forward_loop(fwd_rx, inboxes, net, flags, deadline)
        });
        let migration_recv = spawn_named("xraft-mig-recv".to_string(), {
            let net = net.clone();
            let flags = flags.clone();
            let deadline = cfg.proposal_timeout;
            move || migration_recv_loop(net, flags, deadline)
        });

        let mut slots = Vec::with_capacity(workers);
        let apply_rxs = apply_rxs.into_iter();
        for (w, (rx, apply_rx)) in inbox_rxs.into_iter().zip(apply_rxs).enumerate() {
            let apply = spawn_named(format!("xraft-apply-{w}"), {
                let inbox = inbox_txs[w].clone();
                let fwd = fwd_tx.clone();
                let flags = flags.clone();
                move || apply_loop(apply_rx, inbox, fwd, flags)
            });
            let worker = spawn_named(format!("xraft-worker-{w}"), {
                let cfg = cfg.clone();
                let flags = flags.clone();
                let apply_tx = apply_txs[w].clone();
                let sync_txs = sync_txs.clone();
                let transport = transport.clone();
                move || worker_loop(cfg, flags, rx, apply_tx, sync_txs, transport)
            });
            slots.push(WorkerSlot {
                worker: Some(worker),
                apply: Some(apply),
                inbox: Some(inbox_txs[w].clone()),
            });
        }
        drop(sync_txs);
        drop(apply_txs);
        drop(fwd_tx);
        Ok(Runtime {
            flags,
            workers: slots,
            sync_threads,
            forwarder: Some(forwarder),
            migration_recv: Some(migration_recv),
            net,
            transport,
        })
    }

    /// Open one group: build its `RaftNode` on the calling thread (opening and
    /// replaying the log is IO), then hand it to worker `group % W`, which
    /// assigns it a slot and a timer phase. The handle is usable the moment
    /// this returns; anything sent earlier would simply queue behind the open.
    pub(crate) fn open_group(
        &self,
        group: u64,
        raft: Config,
        sm: SM,
        store: Box<dyn LogStore>,
        opts: GroupOptions,
    ) -> Result<Arc<Shared<SM>>> {
        if !self.flags.is_running() {
            return Err(Error::NotStarted);
        }
        self.net.set_self_id(raft.id);
        let slot = &self.workers[(group as usize) % self.workers.len()];
        let inbox = slot.inbox.as_ref().ok_or(Error::NotStarted)?;
        let store_stats = store.stats();
        let node = RaftNode::new(
            raft.clone(),
            Box::new(LogCache::new(store, opts.cache_entries, opts.cache_bytes)),
        )?;
        if let Some(st) = store_stats {
            self.flags.stats.store_stats.lock().unwrap().push(st);
        }
        let metrics = Arc::new(Metrics::default());
        let shared = Arc::new(Shared {
            tx: inbox.clone(),
            group,
            id: raft.id,
            flags: self.flags.clone(),
            leader: AtomicU64::new(0),
            running: AtomicBool::new(true),
            membership: Mutex::new((0, None)),
            replication: Mutex::new(Vec::new()),
            apply_backlog_bytes: AtomicU64::new(0),
            dedup_entries: AtomicU64::new(0),
            metrics: metrics.clone(),
            fatal: Mutex::new(None),
        });
        let (done_tx, done_rx) = sync_channel(1);
        inbox
            .send((
                group,
                Msg::Open(Box::new(OpenGroup {
                    node,
                    sm,
                    shared: shared.clone(),
                    opts,
                    done: done_tx,
                })),
            ))
            .map_err(|_| Error::NotStarted)?;
        match done_rx.recv() {
            Ok(Ok(())) => Ok(shared),
            Ok(Err(e)) => Err(e),
            Err(_) => Err(Error::NotStarted),
        }
    }

    /// Stop one group cleanly and wait for its worker to unload it.
    pub(crate) fn close_group(&self, shared: &Shared<SM>) -> Result<()> {
        if !self.flags.is_running() {
            return Err(Error::NotStarted);
        }
        let (done_tx, done_rx) = sync_channel(1);
        shared
            .tx
            .send((shared.group, Msg::Close { done: done_tx }))
            .map_err(|_| Error::NotStarted)?;
        done_rx.recv().unwrap_or(Err(Error::NotStarted))
    }
}

impl<SM> Runtime<SM> {
    pub(crate) fn stats(&self) -> &Stats {
        &self.flags.stats
    }

    pub(crate) fn is_running(&self) -> bool {
        self.flags.is_running()
    }

    /// Stop every group; `join_all` does the waiting.
    pub(crate) fn stop(&self) {
        if SHUTDOWN_TRACE.load(Ordering::Relaxed) {
            shutdown_trace("[shutdown] stop() called".to_string());
        }
        self.flags.running.store(false, Ordering::SeqCst);
    }

    /// Simulate a process crash: nothing buffered is flushed and sync work
    /// already handed over is discarded.
    pub(crate) fn crash(&self) {
        self.flags.crash.store(true, Ordering::SeqCst);
        self.flags.running.store(false, Ordering::SeqCst);
    }

    /// Join in dependency order: workers first (they own the apply and sync
    /// senders that keep the other loops alive), then drop the inbox senders
    /// and join apply and sync threads, then stop the transport.
    pub(crate) fn join_all(&mut self) {
        let on = SHUTDOWN_TRACE.load(Ordering::Relaxed);
        for (i, slot) in self.workers.iter_mut().enumerate() {
            if let Some(h) = slot.worker.take() {
                let _ = h.join();
                if on {
                    shutdown_trace(format!("[shutdown] worker {i} joined"));
                }
            }
        }
        for slot in self.workers.iter_mut() {
            slot.inbox = None;
        }
        for (i, slot) in self.workers.iter_mut().enumerate() {
            if let Some(h) = slot.apply.take() {
                let _ = h.join();
                if on {
                    shutdown_trace(format!("[shutdown] apply thread {i} joined"));
                }
            }
        }
        // Apply threads held the forward senders; with them gone the forwarder
        // drains and exits (it also watches `flags` while waiting on verdicts).
        if let Some(h) = self.forwarder.take() {
            let _ = h.join();
            if on {
                shutdown_trace("[shutdown] forwarder joined".to_string());
            }
        }
        if let Some(h) = self.migration_recv.take() {
            let _ = h.join();
            if on {
                shutdown_trace("[shutdown] migration recv joined".to_string());
            }
        }
        for (i, h) in std::mem::take(&mut self.sync_threads)
            .into_iter()
            .enumerate()
        {
            let _ = h.join();
            if on {
                shutdown_trace(format!("[shutdown] sync thread {i} joined"));
            }
        }
        self.transport.shutdown();
        if on {
            shutdown_trace("[shutdown] transport stopped".to_string());
        }
    }

    /// The local group registry shared with the cross-node migration channel
    /// (§50.8); `Server` uses the same `Arc` as its group table.
    pub(crate) fn migration_registry(
        &self,
    ) -> Arc<Mutex<HashMap<u64, crate::server::GroupHandle>>> {
        self.net.registry.clone()
    }

    /// Record the node leading `group` for cross-node migration routing (§50.8).
    pub(crate) fn set_migration_route(&self, group: u64, node: u64) {
        self.net.set_route(group, node);
    }

    /// A remote group handle for the migration executor (§50.9).
    #[cfg(feature = "migration")]
    pub(crate) fn remote_group(&self, group: u64) -> crate::migrate::RemoteGroup {
        crate::migrate::RemoteGroup::new(self.net.clone(), group)
    }
}

impl<SM> Drop for Runtime<SM> {
    fn drop(&mut self) {
        self.flags.running.store(false, Ordering::SeqCst);
        self.join_all();
    }
}

fn spawn_named(name: String, f: impl FnOnce() + Send + 'static) -> JoinHandle<()> {
    std::thread::Builder::new()
        .name(name)
        .spawn(f)
        .expect("spawn thread")
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicUsize;

    /// One drain of the sync pool over `jobs`, returning what each group was
    /// told. Every job is queued before the thread starts, so they all land in
    /// the same drain — which is the window coalescing is defined over.
    fn drain(jobs: Vec<SyncJob>, workers: usize) -> Vec<(u64, std::result::Result<Lsn, Error>)> {
        let (tx, rx) = channel::<SyncJob>();
        let mut inboxes = Vec::new();
        let mut reports = Vec::new();
        for _ in 0..workers {
            let (itx, irx) = sync_channel::<Inbox<()>>(64);
            inboxes.push(itx);
            reports.push(irx);
        }
        for j in jobs {
            tx.send(j).unwrap();
        }
        let flags = Arc::new(Flags::new());
        let h = std::thread::spawn(move || sync_loop(rx, inboxes, flags));
        drop(tx);
        h.join().unwrap();
        let mut out = Vec::new();
        for irx in reports {
            while let Ok((g, m)) = irx.try_recv() {
                out.push((
                    g,
                    match m {
                        Msg::Durable(l) => Ok(l),
                        Msg::Fatal(e) => Err(e),
                        _ => unreachable!("the sync pool reports durability only"),
                    },
                ));
            }
        }
        out.sort_by_key(|(g, _)| *g);
        out
    }

    fn job(group: u64, lsn: Lsn, domain: Option<u64>, runs: &Arc<AtomicUsize>) -> SyncJob {
        let mut batch = match domain {
            Some(d) => SyncBatch::with_domain(lsn, d),
            None => SyncBatch::new(lsn),
        };
        let runs = runs.clone();
        batch.push(move || {
            runs.fetch_add(1, Ordering::SeqCst);
            Ok(())
        });
        SyncJob {
            group,
            batch,
            enqueued: Instant::now(),
        }
    }

    fn failing_job(group: u64, lsn: Lsn, domain: u64) -> SyncJob {
        let mut batch = SyncBatch::with_domain(lsn, domain);
        batch.push(|| Err(Error::Storage("device gone".into())));
        SyncJob {
            group,
            batch,
            enqueued: Instant::now(),
        }
    }

    /// The whole point of a shared domain: three groups, one fsync — and every
    /// group still learns its own Lsn is durable, including the two whose
    /// batches never ran. Arrival order is deliberately not Lsn order.
    #[test]
    fn one_run_per_domain_reports_every_member() {
        let runs = Arc::new(AtomicUsize::new(0));
        let out = drain(
            vec![
                job(3, 30, Some(7), &runs),
                job(1, 10, Some(7), &runs),
                job(2, 20, Some(7), &runs),
            ],
            2,
        );
        assert_eq!(runs.load(Ordering::SeqCst), 1);
        assert_eq!(out, vec![(1, Ok(10)), (2, Ok(20)), (3, Ok(30))]);
    }

    /// Without a domain nothing changes: a group's older batch is superseded,
    /// another group's batch is not.
    #[test]
    fn private_logs_coalesce_only_within_a_group() {
        let runs = Arc::new(AtomicUsize::new(0));
        let out = drain(
            vec![
                job(1, 10, None, &runs),
                job(1, 20, None, &runs),
                job(2, 5, None, &runs),
            ],
            2,
        );
        assert_eq!(runs.load(Ordering::SeqCst), 2);
        assert_eq!(out, vec![(1, Ok(20)), (2, Ok(5))]);
    }

    /// Two domains are two logs, and a private log is a third: none of them may
    /// cover another's writes, however their Lsns compare.
    #[test]
    fn domains_never_cover_each_other() {
        let runs = Arc::new(AtomicUsize::new(0));
        let out = drain(
            vec![
                job(1, 10, Some(7), &runs),
                job(2, 20, Some(7), &runs),
                job(3, 30, Some(8), &runs),
                job(4, 40, None, &runs),
            ],
            2,
        );
        assert_eq!(runs.load(Ordering::SeqCst), 3);
        assert_eq!(
            out,
            vec![(1, Ok(10)), (2, Ok(20)), (3, Ok(30)), (4, Ok(40))]
        );
    }

    /// §35.4 residual fix: independent logs queued on one sync thread fsync in
    /// parallel, so one file's latency spike does not stall the others. Each
    /// batch's op overlaps the others (peak concurrency > 1); a serial run would
    /// never overlap. Every domain still reports its own Lsn.
    #[test]
    fn independent_domains_fsync_in_parallel() {
        let active = Arc::new(AtomicUsize::new(0));
        let peak = Arc::new(AtomicUsize::new(0));
        let mut jobs = Vec::new();
        for (g, d) in [(1u64, 7u64), (2, 8), (3, 9)] {
            let mut batch = SyncBatch::with_domain(g * 10, d);
            let active = active.clone();
            let peak = peak.clone();
            batch.push(move || {
                let cur = active.fetch_add(1, Ordering::SeqCst) + 1;
                peak.fetch_max(cur, Ordering::SeqCst);
                std::thread::sleep(Duration::from_millis(50));
                active.fetch_sub(1, Ordering::SeqCst);
                Ok(())
            });
            jobs.push(SyncJob {
                group: g,
                batch,
                enqueued: Instant::now(),
            });
        }
        let out = drain(jobs, 2);
        assert_eq!(out, vec![(1, Ok(10)), (2, Ok(20)), (3, Ok(30))]);
        assert!(
            peak.load(Ordering::SeqCst) >= 2,
            "independent fsyncs must overlap, got peak {}",
            peak.load(Ordering::SeqCst)
        );
    }

    /// A shared log that fails takes every member with it: the groups whose
    /// batches were coalesced away must not be left waiting for a durability
    /// report that will never come.
    #[test]
    fn a_failed_domain_fails_every_member() {
        let runs = Arc::new(AtomicUsize::new(0));
        let out = drain(
            vec![
                job(1, 10, Some(7), &runs),
                failing_job(2, 20, 7),
                job(3, 30, Some(8), &runs),
            ],
            2,
        );
        assert_eq!(runs.load(Ordering::SeqCst), 1);
        let err = Error::Storage("device gone".into());
        assert_eq!(out, vec![(1, Err(err.clone())), (2, Err(err)), (3, Ok(30))]);
    }

    /// Every batch of a domain must reach the same sync thread, or they cannot
    /// coalesce; private logs still spread over the pool.
    #[test]
    fn routing_follows_the_domain() {
        let a = SyncBatch::with_domain(1, 7);
        let b = SyncBatch::with_domain(2, 7);
        assert_eq!(sync_slot(&a, 1, 4), sync_slot(&b, 9, 4));
        let private = SyncBatch::new(1);
        assert_eq!(sync_slot(&private, 9, 4), 1);
    }

    /// A forwarder over `workers` inboxes, with `jobs` already queued (so
    /// batching is deterministic); the test plays the target workers through
    /// the returned receivers.
    type ForwarderHarness = (
        SyncSender<ForwardJob>,
        Vec<Receiver<Inbox<()>>>,
        Arc<Flags>,
        JoinHandle<()>,
    );

    fn forwarder(jobs: Vec<ForwardJob>, workers: usize, deadline: Duration) -> ForwarderHarness {
        let (fwd_tx, fwd_rx) = sync_channel::<ForwardJob>(64);
        // These tests play the target workers through local inboxes: route every
        // target locally (self_id 0) so the forwarder takes the inbox path.
        let net = Arc::new(MigrationNet::new(64));
        for j in &jobs {
            net.set_route(j.target, 0);
        }
        for j in jobs {
            fwd_tx.send(j).unwrap();
        }
        let (txs, rxs): (Vec<_>, Vec<_>) =
            (0..workers).map(|_| sync_channel::<Inbox<()>>(64)).unzip();
        let flags = Arc::new(Flags::new());
        let h = {
            let flags = flags.clone();
            let net = net.clone();
            std::thread::spawn(move || forward_loop(fwd_rx, txs, net, flags, deadline))
        };
        (fwd_tx, rxs, flags, h)
    }

    fn fjob(source: u64, target: u64, payload: &[u8]) -> ForwardJob {
        ForwardJob {
            source,
            target,
            payload: payload.to_vec(),
        }
    }

    fn ok_proposal() -> ProposalOk {
        ProposalOk {
            first_index: 1,
            last_index: 1,
            term: 1,
            duplicate: false,
        }
    }

    /// Forwards of one source reach the target in apply order, batched into
    /// one proposal when they queue up.
    #[test]
    fn forwards_keep_order_and_batch() {
        let jobs: Vec<ForwardJob> = (0..5u8).map(|i| fjob(1, 2, &[i])).collect();
        let (fwd, rxs, flags, h) = forwarder(jobs, 2, Duration::from_secs(5));
        // Target 2 lives on worker 0: one batch, payloads in apply order.
        let (g, msg) = rxs[0].recv_timeout(Duration::from_secs(5)).unwrap();
        assert_eq!(g, 2);
        match msg {
            Msg::Propose { batch, tx } => {
                let data: Vec<Vec<u8>> = batch.into_iter().map(|c| c.data).collect();
                assert_eq!(data, vec![vec![0], vec![1], vec![2], vec![3], vec![4]]);
                tx.send(Ok(ok_proposal())).unwrap();
            }
            _ => panic!("expected a proposal"),
        }
        assert!(rxs[1].try_recv().is_err());
        drop(fwd);
        h.join().unwrap();
        assert_eq!(flags.stats.forwards.load(Ordering::Relaxed), 5);
    }

    /// A failed verdict retries the whole batch, in order: the target's dedup
    /// makes the retry exactly-once.
    #[test]
    fn a_failed_verdict_retries_the_whole_batch() {
        let (fwd, rxs, flags, h) = forwarder(
            vec![fjob(1, 2, b"a"), fjob(1, 2, b"b")],
            2,
            Duration::from_secs(5),
        );
        let (_, msg) = rxs[0].recv_timeout(Duration::from_secs(5)).unwrap();
        match msg {
            Msg::Propose { batch, tx } => {
                assert_eq!(batch.len(), 2);
                tx.send(Err(Error::NotLeader { leader_hint: None }))
                    .unwrap();
            }
            _ => panic!("expected a proposal"),
        }
        let (_, msg) = rxs[0].recv_timeout(Duration::from_secs(5)).unwrap();
        match msg {
            Msg::Propose { batch, tx } => {
                assert_eq!(batch[0].data, b"a");
                assert_eq!(batch[1].data, b"b");
                tx.send(Ok(ok_proposal())).unwrap();
            }
            _ => panic!("expected a retry"),
        }
        drop(fwd);
        h.join().unwrap();
        assert_eq!(flags.stats.forwards.load(Ordering::Relaxed), 2);
        assert_eq!(flags.stats.forward_retries.load(Ordering::Relaxed), 2);
    }

    /// A target that stays unreachable past the deadline halts the sources
    /// feeding it — and only them: another target's queued forwards survive.
    #[test]
    fn a_stalled_target_halts_its_sources_not_others() {
        let (fwd, rxs, flags, h) = forwarder(
            vec![fjob(1, 2, b"x"), fjob(3, 4, b"y")],
            2,
            Duration::from_millis(300),
        );
        // Worker 0 serves both targets: 2 keeps refusing, 4 must still run.
        loop {
            let (g, msg) = rxs[0].recv_timeout(Duration::from_secs(5)).unwrap();
            match msg {
                Msg::Propose { tx, .. } if g == 2 => {
                    let _ = tx.send(Err(Error::Overloaded));
                }
                Msg::Propose { batch, tx } => {
                    assert_eq!(g, 4);
                    assert_eq!(batch[0].data, b"y");
                    tx.send(Ok(ok_proposal())).unwrap();
                    break;
                }
                _ => panic!("expected proposals"),
            }
        }
        // Source 1 halted on its own worker (1 % 2 = 1).
        let (g, msg) = rxs[1].recv_timeout(Duration::from_secs(5)).unwrap();
        assert_eq!(g, 1);
        assert!(matches!(msg, Msg::Fatal(_)));
        drop(fwd);
        h.join().unwrap();
        assert_eq!(flags.stats.forwards.load(Ordering::Relaxed), 1);
    }
}
