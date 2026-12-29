//! Deterministic simulation for XRaft.
//!
//! The simulator owns time, message delivery and process lifetime. Nodes are
//! plain [`RaftNode`]s whose durable state lives in shared in-memory stores, so
//! a crash is "drop the node, keep the store" and a restart is "rebuild the
//! node on the same store" — exactly the real crash/recovery cycle.
//!
//! Everything is driven by a seeded [`Rng`], so a failing scenario can be
//! replayed by re-running with the same seed.
#![forbid(unsafe_code)]

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::sync::{Arc, Mutex};

use xraft_core::{
    ApplyOp, CommandId, ConfChange, Config, Entry, Error, HardState, LogStore, Lsn, MemLogStore,
    Membership, Message, RaftNode, Result, Rng, Role, Sessions, SnapshotMeta, SnapshotReader,
    SnapshotSink, StateMachine,
};

/// Result of invariant / linearizability checks: `Err` carries a human-readable violation.
pub type CheckResult = std::result::Result<(), String>;

pub mod conformance;
pub mod explore;

use xraft_kv::KvStateMachine;

/// Shared handle to a node's durable log, survives crashes in the simulator.
#[derive(Clone)]
pub struct SharedMemStore(pub Arc<Mutex<MemLogStore>>);

impl SharedMemStore {
    /// Lose everything that has not been fsynced: the in-memory crash model.
    pub fn crash_rollback(&self) {
        self.0.lock().unwrap().crash_rollback();
    }

    /// Read-only view of what a crash right now would leave on disk.
    pub fn durable_view(&self) -> MemLogStore {
        self.0.lock().unwrap().durable_view()
    }

    pub fn pending_writes(&self) -> usize {
        self.0.lock().unwrap().pending_writes()
    }
}

impl LogStore for SharedMemStore {
    fn first_index(&self) -> u64 {
        self.0.lock().unwrap().first_index()
    }
    fn last_index(&self) -> Result<u64> {
        self.0.lock().unwrap().last_index()
    }
    fn term(&mut self, index: u64) -> Result<Option<u64>> {
        self.0.lock().unwrap().term(index)
    }
    fn entries(&mut self, lo: u64, hi: u64, max: usize) -> Result<Vec<Entry>> {
        self.0.lock().unwrap().entries(lo, hi, max)
    }
    fn append(&mut self, entries: Vec<Entry>) -> Result<Lsn> {
        self.0.lock().unwrap().append(entries)
    }
    fn truncate_and_append(&mut self, from: u64, entries: Vec<Entry>) -> Result<Lsn> {
        self.0.lock().unwrap().truncate_and_append(from, entries)
    }
    fn hard_state(&self) -> HardState {
        self.0.lock().unwrap().hard_state()
    }
    fn set_hard_state(&mut self, hs: HardState) -> Result<Lsn> {
        self.0.lock().unwrap().set_hard_state(hs)
    }
    fn install_snapshot(&mut self, meta: SnapshotMeta, data: &[u8]) -> Result<Lsn> {
        self.0.lock().unwrap().install_snapshot(meta, data)
    }
    fn prepare_sync(&mut self) -> Result<Option<xraft_core::SyncBatch>> {
        self.0.lock().unwrap().prepare_sync()
    }
    fn mark_durable(&mut self, lsn: Lsn) {
        self.0.lock().unwrap().mark_durable(lsn)
    }
    fn durable_lsn(&self) -> Lsn {
        self.0.lock().unwrap().durable_lsn()
    }
    fn snapshot_meta(&self) -> Option<SnapshotMeta> {
        self.0.lock().unwrap().snapshot_meta()
    }
    fn snapshot_data(&self) -> Result<Arc<[u8]>> {
        self.0.lock().unwrap().snapshot_data()
    }
    fn snapshot_sink(&mut self, meta: &SnapshotMeta) -> Result<Box<dyn SnapshotSink + Send>> {
        self.0.lock().unwrap().snapshot_sink(meta)
    }
    fn commit_snapshot_sink(
        &mut self,
        meta: SnapshotMeta,
        sink: Box<dyn SnapshotSink + Send>,
    ) -> Result<Lsn> {
        self.0.lock().unwrap().commit_snapshot_sink(meta, sink)
    }
    fn snapshot_reader(&self) -> Result<Box<dyn SnapshotReader + Send>> {
        self.0.lock().unwrap().snapshot_reader()
    }
    fn snapshot_len(&self) -> Result<u64> {
        self.0.lock().unwrap().snapshot_len()
    }
    fn snapshot_range(&self, offset: u64, buf: &mut [u8]) -> Result<usize> {
        self.0.lock().unwrap().snapshot_range(offset, buf)
    }
    fn fast_append(&mut self, rec: &xraft_core::FastRecord) -> Result<Lsn> {
        self.0.lock().unwrap().fast_append(rec)
    }
    fn fast_unresolved(&self) -> Vec<xraft_core::FastRecord> {
        self.0.lock().unwrap().fast_unresolved()
    }
    fn fast_resolve(&mut self, ids: &[xraft_core::CommandId]) -> Result<Lsn> {
        self.0.lock().unwrap().fast_resolve(ids)
    }
}

/// Shared handle to a node's state machine so tests can read it while the node owns it.
struct SimNode {
    raft: Option<RaftNode>,
    store: SharedMemStore,
    kv: Arc<Mutex<KvStateMachine>>,
    /// Surfaced reads: request id → `(read index, value observed at that index)`,
    /// or `None` when the read failed because leadership changed under it.
    read_results: HashMap<u64, Option<(u64, Option<String>)>>,
    /// Registered reads not yet surfaced: request id → key.
    read_keys: HashMap<u64, String>,
    /// Fast Mode deduplication table of this node's applier; wrapped into its
    /// snapshots exactly like the runtime does.
    sessions: Sessions,
    /// Commands that reached their fast quorum on this node, as surfaced by
    /// `ready()`; `propose_fast` waits for these.
    fast_committed: HashSet<CommandId>,
    /// Ordering entries the applier skipped because the command had already
    /// executed here (a leader re-ordered a record a lagging replica kept
    /// reporting). Informational: correctness is the skip itself.
    fast_dupes: u64,
    /// Configuration the node was booted with; reused verbatim on restart.
    bootstrap: Config,
}

impl SimNode {
    fn committed_through(&self) -> u64 {
        self.raft
            .as_ref()
            .map(|r| r.commit_index())
            .unwrap_or_else(|| self.store.0.lock().unwrap().hard_state().commit)
    }

    /// First index that must agree between replicas: committed entries below a
    /// snapshot are represented by the snapshot itself, which is already
    /// committed by construction.
    fn comparable_from(&self) -> u64 {
        self.raft
            .as_ref()
            .map(|r| r.store().first_index())
            .unwrap_or_else(|| self.store.0.lock().unwrap().first_index())
    }
}

#[derive(Debug, Clone)]
pub struct SimConfig {
    pub ids: Vec<u64>,
    pub election_tick: usize,
    pub heartbeat_tick: usize,
    pub seed: u64,
    /// Run a pre-election before campaigning (default on, like the core).
    pub pre_vote: bool,
    /// Leaders verify that a quorum is still reachable (default on).
    pub check_quorum: bool,
    /// Leaders answer reads under a lease instead of a quorum round trip.
    pub lease_read: bool,
    /// Leaders audit followers' committed prefixes (anti-entropy).
    pub entropy_audit: bool,
    /// Followers serve bounded-stale reads locally under a lease.
    pub follower_lease_read: bool,
    /// Snapshot bytes per `SnapshotChunk`.
    pub snapshot_chunk_bytes: usize,
    /// Unacknowledged snapshot chunks per follower (1 = stop-and-wait).
    pub snapshot_window: usize,
    /// Fast Mode (fast commit on any member + Raft ordering).
    pub fast_mode: bool,
}

/// An explicit schedule for one [`Sim::tick_scheduled`]: whose timers fire in
/// which order, which in-flight messages are delivered (indices into
/// [`Sim::in_flight`], in delivery order), and whether this tick is an fsync
/// point. An empty `order` means "every node, in id order".
#[derive(Debug, Clone, Default)]
pub struct TickSched {
    pub order: Vec<u64>,
    pub deliver: Vec<usize>,
    pub sync: bool,
}

/// One client-visible operation with its real-time window, for linearizability checking.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OpRecord {
    Write {
        key: String,
        value: String,
        /// Index of the committed entry; its linearization point.
        index: u64,
        start: u64,
        end: u64,
    },
    Read {
        key: String,
        value: Option<String>,
        /// Read index whose state the read observed; its linearization point.
        read_index: u64,
        start: u64,
        end: u64,
    },
    /// A bounded-stale read (`Sim::read_stale`). Checked only against the model
    /// at its read index — real-time order is explicitly not guaranteed.
    StaleRead {
        key: String,
        value: Option<String>,
        read_index: u64,
        start: u64,
        end: u64,
    },
}

impl OpRecord {
    pub fn start(&self) -> u64 {
        match self {
            OpRecord::Write { start, .. }
            | OpRecord::Read { start, .. }
            | OpRecord::StaleRead { start, .. } => *start,
        }
    }

    pub fn end(&self) -> u64 {
        match self {
            OpRecord::Write { end, .. }
            | OpRecord::Read { end, .. }
            | OpRecord::StaleRead { end, .. } => *end,
        }
    }
}

/// A proposal abandoned while its entry's fate was still open.
struct Unsettled {
    index: u64,
    term: u64,
    key: String,
    value: String,
    start: u64,
}

pub struct Sim {
    cfg: SimConfig,
    nodes: BTreeMap<u64, SimNode>,
    in_flight: VecDeque<Message>,
    /// When non-empty, only messages within the same group are delivered.
    partitions: Vec<Vec<u64>>,
    /// One-way link failures `(from, to)`, on top of any partition.
    links_down: HashSet<(u64, u64)>,
    drop_rate: f64,
    /// Ticks between fsync points. 1 = the host syncs after every tick
    /// (fast disk, tiny group-commit window); larger values widen the window in
    /// which a crash loses buffered writes.
    fsync_interval: u64,
    /// Print every delivered message (debugging aid).
    trace: bool,
    /// Messages handed to a node since the simulator was created.
    delivered: u64,
    rng: Rng,
    tick: u64,
    req_id: u64,
    history: Vec<OpRecord>,
    /// Proposals whose entry neither committed nor was overwritten before the
    /// client gave up; resolved by [`Sim::settle_unsettled`].
    unsettled: Vec<Unsettled>,
    /// Fast proposals the proposing node could not confirm; same settlement.
    fast_unsettled: Vec<(CommandId, String, String, u64)>,
    /// Writes issued by [`Sim::propose_now`], awaiting their fate.
    open_writes: Vec<OpenWrite>,
    /// Reads issued by [`Sim::read_now`], awaiting their read index.
    open_reads: Vec<OpenRead>,
    /// Fast proposals issued by [`Sim::propose_fast_now`], awaiting their
    /// ordering entry.
    open_fast: Vec<OpenFast>,
}

/// A non-blocking proposal: the caller drives the clock and calls [`Sim::harvest`].
struct OpenWrite {
    index: u64,
    term: u64,
    key: String,
    value: String,
    start: u64,
}

/// A non-blocking read, likewise.
struct OpenRead {
    node: u64,
    request_id: u64,
    key: String,
    start: u64,
}

/// A non-blocking fast proposal. `acked` is the tick its fast quorum was seen,
/// which is when the client was answered — the ordering entry commits later and
/// is only the linearization point, not the end of the client's window.
struct OpenFast {
    node: u64,
    id: CommandId,
    key: String,
    value: String,
    start: u64,
    acked: Option<u64>,
}

impl Sim {
    pub fn new(cfg: SimConfig) -> Self {
        assert!(!cfg.ids.is_empty(), "sim needs at least one node");
        let rng = Rng::new(cfg.seed ^ 0xA5A5_A5A5_A5A5_A5A5);
        let mut nodes = BTreeMap::new();
        for &id in &cfg.ids {
            let store = Arc::new(Mutex::new(MemLogStore::new()));
            let kv = Arc::new(Mutex::new(KvStateMachine::new()));
            let bootstrap = node_config(&cfg, id);
            let raft = RaftNode::new(bootstrap.clone(), Box::new(SharedMemStore(store.clone())))
                .expect("valid config");
            nodes.insert(
                id,
                SimNode {
                    raft: Some(raft),
                    store: SharedMemStore(store),
                    kv,
                    read_results: HashMap::new(),
                    read_keys: HashMap::new(),
                    sessions: Sessions::default(),
                    fast_committed: HashSet::new(),
                    fast_dupes: 0,
                    bootstrap,
                },
            );
        }
        Sim {
            cfg,
            nodes,
            in_flight: VecDeque::new(),
            partitions: Vec::new(),
            links_down: HashSet::new(),
            drop_rate: 0.0,
            fsync_interval: 1,
            trace: false,
            delivered: 0,
            rng,
            tick: 0,
            req_id: 0,
            history: Vec::new(),
            unsettled: Vec::new(),
            fast_unsettled: Vec::new(),
            open_writes: Vec::new(),
            open_reads: Vec::new(),
            open_fast: Vec::new(),
        }
    }

    // ------------------------------------------------------------------
    // Observation
    // ------------------------------------------------------------------

    pub fn tick(&self) -> u64 {
        self.tick
    }

    pub fn history(&self) -> &[OpRecord] {
        &self.history
    }

    pub fn role(&self, id: u64) -> Option<Role> {
        self.nodes
            .get(&id)
            .and_then(|n| n.raft.as_ref())
            .map(|r| r.role())
    }

    pub fn term(&self, id: u64) -> Option<u64> {
        self.nodes
            .get(&id)
            .and_then(|n| n.raft.as_ref())
            .map(|r| r.term())
    }

    pub fn applied(&self, id: u64) -> u64 {
        self.nodes
            .get(&id)
            .and_then(|n| n.raft.as_ref())
            .map(|r| r.applied_index())
            .unwrap_or(0)
    }

    pub fn commit_index(&self, id: u64) -> u64 {
        self.nodes
            .get(&id)
            .and_then(|n| n.raft.as_ref())
            .map(|r| r.commit_index())
            .unwrap_or(0)
    }

    /// Leader with the highest term. During a partition heal there may briefly be
    /// leaders from different terms; the highest term is the one clients should use.
    pub fn leader(&self) -> Option<u64> {
        self.nodes
            .values()
            .filter_map(|n| n.raft.as_ref())
            .filter(|r| r.role() == Role::Leader)
            .max_by_key(|r| r.term())
            .map(|r| r.id())
    }

    pub fn leaders(&self) -> Vec<u64> {
        self.nodes
            .values()
            .filter_map(|n| n.raft.as_ref())
            .filter(|r| r.role() == Role::Leader)
            .map(|r| r.id())
            .collect()
    }

    /// Snapshot copy of a node's state machine.
    pub fn kv(&self, id: u64) -> KvStateMachine {
        self.nodes[&id].kv.lock().unwrap().clone()
    }

    pub fn all_applied_at_least(&self, index: u64) -> bool {
        self.nodes.values().all(|n| {
            n.raft
                .as_ref()
                .map(|r| r.applied_index() >= index)
                .unwrap_or(true)
        })
    }

    pub fn halted_nodes(&self) -> Vec<u64> {
        self.nodes
            .iter()
            .filter_map(|(id, n)| {
                n.raft
                    .as_ref()
                    .filter(|r| r.halted().is_some())
                    .map(|_| *id)
            })
            .collect()
    }

    // ------------------------------------------------------------------
    // Time and fault control
    // ------------------------------------------------------------------

    pub fn run_ticks(&mut self, n: u64) {
        for _ in 0..n {
            self.tick_once();
        }
    }

    /// Drive until `pred` holds or `max_ticks` elapse. Returns whether it held.
    pub fn run_until<F: FnMut(&Sim) -> bool>(&mut self, mut pred: F, max_ticks: u64) -> bool {
        for _ in 0..max_ticks {
            if pred(self) {
                return true;
            }
            self.tick_once();
        }
        pred(self)
    }

    pub fn wait_for_leader(&mut self, max_ticks: u64) -> Option<u64> {
        self.run_until(|s| s.leader().is_some(), max_ticks);
        self.leader()
    }

    pub fn set_drop_rate(&mut self, rate: f64) {
        self.drop_rate = rate.clamp(0.0, 1.0);
    }

    /// Ticks between fsync points (group-commit window). Panics on zero.
    pub fn set_fsync_interval(&mut self, ticks: u64) {
        assert!(ticks > 0);
        self.fsync_interval = ticks;
    }

    /// Log every delivered message to stdout while debugging a scenario.
    pub fn set_trace(&mut self, on: bool) {
        self.trace = on;
    }

    /// Messages delivered to nodes so far. A replication storm shows up here
    /// long before it shows up as a test timeout.
    pub fn messages_delivered(&self) -> u64 {
        self.delivered
    }

    /// Buffered-but-unsynced writes on a node (0 right after an fsync point).
    pub fn pending_writes(&self, id: u64) -> usize {
        self.nodes[&id].store.pending_writes()
    }

    /// Take a state machine snapshot on `id` at its applied index and compact
    /// the log. Plays the applier's part: serializes the state machine and hands
    /// the bytes back to the node.
    pub fn snapshot(&mut self, id: u64) -> Result<SnapshotMeta> {
        self.apply_ready(id);
        let meta = {
            let n = self.node_mut(id)?;
            let r = n.raft.as_mut().ok_or(Error::NotStarted)?;
            r.snapshot_request()?
                .ok_or(Error::OutOfRange { index: 0 })?
        };
        // Plays the applier's part the way the runtime does: the envelope and
        // the machine's bytes go into the store's sink, never a Vec.
        let n = self.node_mut(id)?;
        let r = n.raft.as_mut().ok_or(Error::NotStarted)?;
        let mut sink = r.snapshot_sink(&meta)?;
        n.sessions
            .write_snapshot_to(sink.as_mut(), |w| n.kv.lock().unwrap().snapshot_to(w))?;
        r.commit_snapshot_sink(meta.clone(), sink)?;
        self.apply_ready(id);
        Ok(meta)
    }

    /// First log index still retained on `id` (moves forward after a snapshot).
    pub fn first_index(&self, id: u64) -> u64 {
        self.nodes[&id].store.first_index()
    }

    /// Durable view of `id`'s log: what a crash right now would leave behind.
    pub fn durable_view(&self, id: u64) -> MemLogStore {
        self.nodes[&id].store.durable_view()
    }

    /// Split the cluster: only messages whose endpoints share a group are delivered.
    pub fn partition(&mut self, groups: Vec<Vec<u64>>) {
        self.partitions = groups;
    }

    pub fn heal(&mut self) {
        self.partitions.clear();
    }

    pub fn is_partitioned(&self) -> bool {
        !self.partitions.is_empty()
    }

    /// Drop every message from `from` to `to` until [`Sim::heal_links`]: an
    /// asymmetric link failure, which partitions cannot express (a follower
    /// that still hears the leader but cannot answer is the classic case).
    pub fn cut_link(&mut self, from: u64, to: u64) {
        self.links_down.insert((from, to));
    }

    /// Restore every cut link.
    pub fn heal_links(&mut self) {
        self.links_down.clear();
    }

    /// Whether `from → to` currently delivers.
    pub fn link_ok(&self, from: u64, to: u64) -> bool {
        if self.links_down.contains(&(from, to)) {
            return false;
        }
        if self.partitions.is_empty() {
            return true;
        }
        self.partitions
            .iter()
            .any(|g| g.contains(&from) && g.contains(&to))
    }

    /// Crash `id`: the process dies and loses every write that was not yet
    /// fsynced. The durable log survives for `restart`.
    pub fn crash(&mut self, id: u64) {
        if let Some(n) = self.nodes.get_mut(&id) {
            n.raft = None;
            n.store.crash_rollback();
        }
    }

    pub fn is_alive(&self, id: u64) -> bool {
        self.nodes
            .get(&id)
            .map(|n| n.raft.is_some())
            .unwrap_or(false)
    }

    /// Rebuild the node on its persisted store; committed entries are re-applied.
    pub fn restart(&mut self, id: u64) -> Result<()> {
        let n = self.nodes.get_mut(&id).ok_or(Error::NotStarted)?;
        if n.raft.is_some() {
            return Ok(());
        }
        let cfg = n.bootstrap.clone();
        // A fresh state machine: `apply_ready` restores it from the persisted
        // snapshot and replays committed entries, exactly like a real restart.
        let kv = Arc::new(Mutex::new(KvStateMachine::new()));
        let raft = RaftNode::new(cfg, Box::new(SharedMemStore(n.store.0.clone())))?;
        n.raft = Some(raft);
        n.kv = kv;
        n.sessions = Sessions::default();
        // Reads in flight at crash time are lost with the process, exactly
        // like in a real restart; their callers time out.
        n.read_keys.clear();
        n.read_results.clear();
        n.fast_committed.clear();
        n.fast_dupes = 0;
        self.apply_ready(id);
        Ok(())
    }

    // ------------------------------------------------------------------
    // Membership changes
    // ------------------------------------------------------------------

    /// Boot a brand-new server `id` into the cluster as a **learner**: it is
    /// told the current voters so it can be contacted, but it is not part of the
    /// configuration until the leader commits a change that adds it. Its log is
    /// empty, so it catches up through normal replication.
    pub fn add_node(&mut self, id: u64) -> Result<()> {
        if self.nodes.contains_key(&id) {
            return Err(Error::InvalidConfig(format!("node {id} already exists")));
        }
        let voters: Vec<u64> = self
            .nodes
            .values()
            .find_map(|n| {
                n.raft
                    .as_ref()
                    .map(|r| r.membership().to_single().voters.clone())
            })
            .unwrap_or_else(|| self.cfg.ids.clone());
        let store = Arc::new(Mutex::new(MemLogStore::new()));
        let kv = Arc::new(Mutex::new(KvStateMachine::new()));
        let bootstrap = Config::new(id, voters)
            .with_learners(vec![id])
            .with_election_tick(self.cfg.election_tick)
            .with_heartbeat_tick(self.cfg.heartbeat_tick)
            .with_snapshot_chunk_bytes(self.cfg.snapshot_chunk_bytes)
            .with_snapshot_window(self.cfg.snapshot_window)
            .with_seed(self.cfg.seed)
            .with_pre_vote(self.cfg.pre_vote)
            .with_check_quorum(self.cfg.check_quorum)
            .with_lease_read(self.cfg.lease_read)
            .with_follower_lease_read(self.cfg.follower_lease_read)
            .with_entropy_audit(self.cfg.entropy_audit)
            .with_fast_mode(self.cfg.fast_mode);
        let raft = RaftNode::new(bootstrap.clone(), Box::new(SharedMemStore(store.clone())))?;
        self.nodes.insert(
            id,
            SimNode {
                raft: Some(raft),
                store: SharedMemStore(store),
                kv,
                read_results: HashMap::new(),
                read_keys: HashMap::new(),
                sessions: Sessions::default(),
                fast_committed: HashSet::new(),
                fast_dupes: 0,
                bootstrap,
            },
        );
        Ok(())
    }

    /// Remove `id` from the simulator entirely: the process is gone and its
    /// store is dropped. Use after the leader has committed its removal.
    pub fn forget(&mut self, id: u64) {
        self.nodes.remove(&id);
    }

    /// The configuration `id` currently uses.
    pub fn membership(&self, id: u64) -> Option<Membership> {
        self.nodes
            .get(&id)
            .and_then(|n| n.raft.as_ref())
            .map(|r| r.membership().clone())
    }

    /// True while `id` is inside a joint configuration.
    pub fn in_joint_conf(&self, id: u64) -> bool {
        self.nodes
            .get(&id)
            .and_then(|n| n.raft.as_ref())
            .map(|r| r.in_joint_conf())
            .unwrap_or(false)
    }

    /// Index of the entry `id`'s current configuration came from. Once
    /// `applied(id)` reaches it, the configuration is committed on that node.
    pub fn membership_index(&self, id: u64) -> Option<u64> {
        self.nodes
            .get(&id)
            .and_then(|n| n.raft.as_ref())
            .map(|r| r.membership_index())
    }

    /// Committed-prefix divergences `id` has found as leader (anti-entropy).
    pub fn entropy_divergences(&self, id: u64) -> Option<u64> {
        self.nodes
            .get(&id)
            .and_then(|n| n.raft.as_ref())
            .map(|r| r.entropy_divergences())
    }

    /// Snapshot chunks `id` has sent / received since it started.
    pub fn snapshot_chunks(&self, id: u64) -> Option<(u64, u64)> {
        self.nodes
            .get(&id)
            .and_then(|n| n.raft.as_ref())
            .map(|r| r.snapshot_chunks())
    }

    /// The leader `id` currently believes in, if any.
    pub fn leader_id_of(&self, id: u64) -> Option<u64> {
        self.nodes
            .get(&id)
            .and_then(|n| n.raft.as_ref())
            .and_then(|r| r.leader_id())
    }

    /// A copy of the entry at `index` in `id`'s store, as the node sees it.
    pub fn durable_entry(&self, id: u64, index: u64) -> Result<Entry> {
        let n = self.nodes.get(&id).ok_or(Error::NotStarted)?;
        let mut store = n.store.0.lock().unwrap();
        store
            .entries(index, index + 1, 1)?
            .into_iter()
            .next()
            .ok_or(Error::OutOfRange { index })
    }

    /// Fault injection: replace the entry at `index` in `id`'s store with
    /// `replacement` (same index), leaving everything after it in place. A
    /// same-term, different-content change is exactly what `AppendEntries`
    /// cannot see — only the anti-entropy audit can.
    pub fn corrupt_entry(&mut self, id: u64, index: u64, replacement: Entry) -> Result<()> {
        let n = self.node_mut(id)?;
        let mut store = n.store.0.lock().unwrap();
        let last = store.last_index()?;
        let tail = store.entries(index, last + 1, usize::MAX)?;
        let mut fixed = tail;
        assert!(!fixed.is_empty() && fixed[0].index == index);
        fixed[0] = replacement;
        store.truncate_and_append(index, fixed)?;
        Ok(())
    }

    /// Fast Mode: `put(key, value)` proposed on `node` — any member — under
    /// `(client, seq)`. Returns once the command is fast-committed (a majority
    /// including the leader accepted it) and its ordering entry is in the log,
    /// with that entry's index as the write's linearization point. The write
    /// is recorded with `end` at the fast commit, before it is applied: reads
    /// issued afterwards must still see it, which is what the checker verifies.
    pub fn propose_fast(
        &mut self,
        node: u64,
        client: u64,
        seq: u64,
        key: &str,
        value: &str,
    ) -> Result<u64> {
        let start = self.tick;
        let id = self.propose_fast_now(node, client, seq, key, value)?;
        self.settle_fast(node, id, key, value, start)
    }

    /// Propose without waiting; see [`Sim::propose_fast`] for the contract.
    pub fn propose_fast_now(
        &mut self,
        node: u64,
        client: u64,
        seq: u64,
        key: &str,
        value: &str,
    ) -> Result<CommandId> {
        let data = xraft_kv::KvOp::put(key, value);
        let n = self.node_mut(node)?;
        let r = n.raft.as_mut().ok_or(Error::NotStarted)?;
        r.propose_fast(client, seq, data)
    }

    /// Track a fast proposal issued by [`Sim::propose_fast_now`] so that
    /// [`Sim::harvest`] records it once its ordering entry has committed. The
    /// client's window ends at the fast quorum, not at the ordering commit.
    pub fn track_fast(&mut self, node: u64, id: CommandId, key: &str, value: &str) {
        self.open_fast.push(OpenFast {
            node,
            id,
            key: key.to_owned(),
            value: value.to_owned(),
            start: self.tick,
            acked: None,
        });
    }

    /// Wait for a fast proposal's fast commit and then for its ordering entry
    /// to commit on `node`; records the write with `start` and the fast commit
    /// as its real-time window, and the committed ordering index as its
    /// linearization point. Returns the index.
    pub fn settle_fast(
        &mut self,
        node: u64,
        id: CommandId,
        key: &str,
        value: &str,
        start: u64,
    ) -> Result<u64> {
        if !self.run_until(|s| s.fast_is_committed(node, id), 400) {
            return self.settle_fast_elsewhere(id, key, value, start);
        }
        let end = self.tick;
        // The linearization point is the ordering entry once it has
        // *committed*. Until then a new leader may still cut it out of the
        // log and order the command elsewhere, so the index is taken only
        // once this node has committed an entry carrying the id.
        let committed = self.run_until(
            |s| {
                s.fast_index(node, id)
                    .is_some_and(|idx| s.commit_index(node) >= idx)
            },
            800,
        );
        if !committed {
            return self.settle_fast_elsewhere(id, key, value, start);
        }
        let index = self.fast_index(node, id).ok_or(Error::ProposalDropped)?;
        self.record_fast(key, value, index, start, end);
        Ok(index)
    }

    fn record_fast(&mut self, key: &str, value: &str, index: u64, start: u64, end: u64) {
        self.history.push(OpRecord::Write {
            key: key.to_owned(),
            value: value.to_owned(),
            index,
            start,
            end,
        });
    }

    /// The proposing node could not confirm the command (it crashed, or its
    /// copy of the ordering entry was cut). The command's fate is decided by
    /// the cluster: if any live node has committed an ordering entry for the
    /// id, that is its history record; otherwise it stays unsettled until
    /// [`Sim::settle_unsettled`] finds out, exactly like a Raft proposal.
    fn settle_fast_elsewhere(
        &mut self,
        id: CommandId,
        key: &str,
        value: &str,
        start: u64,
    ) -> Result<u64> {
        if let Some(idx) = self.committed_fast_index_anywhere(id) {
            let end = self.tick;
            self.record_fast(key, value, idx, start, end);
            return Ok(idx);
        }
        self.fast_unsettled
            .push((id, key.to_owned(), value.to_owned(), start));
        Err(Error::ProposalDropped)
    }

    fn committed_fast_index_anywhere(&self, id: CommandId) -> Option<u64> {
        self.nodes
            .keys()
            .copied()
            .filter_map(|node| {
                let idx = self.fast_index(node, id)?;
                (self.commit_index(node) >= idx).then_some(idx)
            })
            .min()
    }

    /// Whether `node` has surfaced the fast commit of `id`.
    pub fn fast_is_committed(&self, node: u64, id: CommandId) -> bool {
        self.nodes
            .get(&node)
            .map(|n| n.fast_committed.contains(&id))
            .unwrap_or(false)
    }

    /// Index of the **first** ordering entry of `id` in `node`'s log, found by
    /// scanning the recent log (it may already have committed and left the
    /// node's uncommitted-tail bookkeeping).
    ///
    /// First, not last: a leader re-orders a record a lagging replica keeps
    /// reporting, and the applier skips every repeat through its session table.
    /// The command therefore executed at its first ordering entry, and that is
    /// its linearization point. Taking the last one makes the model place the
    /// write after a read that already observed it — schedule exploration found
    /// exactly that inversion.
    pub fn fast_index(&self, node: u64, id: CommandId) -> Option<u64> {
        let n = self.nodes.get(&node)?;
        let mut store = n.store.0.lock().unwrap();
        let last = store.last_index().ok()?;
        let first = store.first_index();
        let floor = first.max((last + 1).saturating_sub(8192));
        let mut lo = floor;
        while lo <= last {
            let batch = store.entries(lo, last + 1, 512).ok()?;
            let Some(back) = batch.last() else {
                break;
            };
            for e in &batch {
                if e.entry_type == xraft_core::EntryType::Fast
                    && e.fast_parts().map(|(cid, _)| cid) == Some(id)
                {
                    return Some(e.index);
                }
            }
            lo = back.index + 1;
        }
        None
    }

    /// Fast records `node` holds that are not yet resolved there.
    pub fn fast_unresolved(&self, node: u64) -> usize {
        self.nodes
            .get(&node)
            .and_then(|n| n.raft.as_ref())
            .map(|r| r.fast_unresolved_count())
            .unwrap_or(0)
    }

    /// Ordering entries `node`'s applier skipped as already executed.
    pub fn fast_duplicates(&self, node: u64) -> u64 {
        self.nodes.get(&node).map(|n| n.fast_dupes).unwrap_or(0)
    }

    /// Append `n` commands in one log batch and wait until the leader has
    /// applied them. Returns the last index. For growing a log quickly.
    pub fn write_batch(&mut self, node: u64, prefix: &str, n: u64) -> Result<u64> {
        let batch: Vec<Vec<u8>> = (0..n)
            .map(|i| xraft_kv::KvOp::put(format!("{prefix}{i}"), "v"))
            .collect();
        let (last, _) = {
            let n = self.node_mut(node)?;
            let r = n.raft.as_mut().ok_or(Error::NotStarted)?;
            r.propose_batch(batch)?
        };
        if !self.run_until(|s| s.applied(node) >= last, 400) {
            return Err(Error::ProposalDropped);
        }
        Ok(last)
    }

    /// Propose `cc` on `node` and wait until the configuration entry has been
    /// applied there. Returns the index of the entry. A joint transition is not
    /// finished when this returns: wait for `!in_joint_conf(node)` as well.
    pub fn conf_change(&mut self, node: u64, cc: ConfChange) -> Result<u64> {
        let index = self.propose_conf_change_now(node, cc)?;
        if !self.run_until(|s| s.applied(node) >= index, 400) {
            return Err(Error::ProposalDropped);
        }
        Ok(index)
    }

    /// Propose `cc` on `node` without waiting for it to apply. For scenarios
    /// that deliberately keep the change from committing (e.g. a partition).
    pub fn propose_conf_change_now(&mut self, node: u64, cc: ConfChange) -> Result<u64> {
        let n = self.node_mut(node)?;
        let r = n.raft.as_mut().ok_or(Error::NotStarted)?;
        r.propose_conf_change(cc)
    }

    /// Add `id` as a learner, creating the server if it does not exist yet, and
    /// wait for the change to be applied on `node`.
    pub fn add_learner(&mut self, node: u64, id: u64) -> Result<u64> {
        if !self.nodes.contains_key(&id) {
            self.add_node(id)?;
        }
        self.conf_change(node, ConfChange::add_learner(id))
    }

    // ------------------------------------------------------------------
    // Client operations (block by driving the clock)
    // ------------------------------------------------------------------

    /// `put(key, value)` on `node`; returns the committed index. Fails if the
    /// entry does not commit within the window (e.g. node is in a minority).
    ///
    /// "Applied index reached" is not enough: if the leader was deposed, the
    /// slot may have been overwritten by a different leader's entry. The
    /// entry's term must still match the term it was proposed under.
    ///
    /// A proposal whose local wait fails has an *open* fate (at-least-once):
    /// the entry may already be replicated and commit later under the next
    /// leader. Before reporting a drop the simulator settles that fate, and a
    /// write that did commit is recorded like any other — so the history the
    /// linearizability checker sees never misses a committed entry.
    /// Propose a raw command under a client session id and run until it
    /// applies. No history recording: the exactly-once tests inspect the state
    /// machine, where a repeated execution is visible.
    pub fn propose_session(
        &mut self,
        node: u64,
        id: xraft_core::CommandId,
        data: Vec<u8>,
    ) -> Result<u64> {
        let index = {
            let n = self.node_mut(node)?;
            let r = n.raft.as_mut().ok_or(Error::NotStarted)?;
            r.propose_commands(vec![xraft_core::Command::session(id, data)])?
                .0
        };
        self.run_until(|s| s.applied(node) >= index, 400);
        Ok(index)
    }

    pub fn propose(&mut self, node: u64, key: &str, value: &str) -> Result<u64> {
        let start = self.tick;
        let data = xraft_kv::KvOp::put(key, value);
        let (index, term) = {
            let n = self.node_mut(node)?;
            let r = n.raft.as_mut().ok_or(Error::NotStarted)?;
            r.propose(data)?
        };
        let committed = self.run_until(|s| s.applied(node) >= index, 400);
        // Verify against the *durable* log: the slot must still hold our entry
        // after any fsync that followed, otherwise a deposed leader's overwrite
        // would masquerade as a committed write.
        let still_ours = committed && {
            let mut durable = self.nodes[&node].store.durable_view();
            durable
                .term(index)
                .map(|t| t == Some(term))
                .unwrap_or(false)
        };
        if !still_ours {
            let mut fate = self.slot_fate(index, term);
            let mut waited = 0;
            while fate.is_none() && waited < 800 {
                self.tick_once();
                waited += 1;
                fate = self.slot_fate(index, term);
            }
            match fate {
                Some(true) => {}
                Some(false) => return Err(Error::ProposalDropped),
                // Still in limbo (e.g. a joint configuration that cannot form
                // both majorities). The client gives up, but the entry may yet
                // commit; keep it so `settle_unsettled` can complete the history.
                None => {
                    self.unsettled.push(Unsettled {
                        index,
                        term,
                        key: key.to_owned(),
                        value: value.to_owned(),
                        start,
                    });
                    return Err(Error::ProposalDropped);
                }
            }
        }
        self.history.push(OpRecord::Write {
            key: key.to_owned(),
            value: value.to_owned(),
            index,
            start,
            end: self.tick,
        });
        Ok(index)
    }

    /// Resolve every proposal that was abandoned while its entry was still in
    /// limbo: run the clock until each one has either committed — in which case
    /// it becomes part of the history, as the state machine did execute it — or
    /// been overwritten. Call before checking linearizability on a chaotic run.
    pub fn settle_unsettled(&mut self, max_ticks: u64) -> usize {
        let mut recorded = 0;
        let mut waited = 0;
        while !self.unsettled.is_empty() && waited < max_ticks {
            let pending = std::mem::take(&mut self.unsettled);
            for u in pending {
                match self.slot_fate(u.index, u.term) {
                    Some(true) => {
                        self.history.push(OpRecord::Write {
                            key: u.key,
                            value: u.value,
                            index: u.index,
                            start: u.start,
                            end: self.tick,
                        });
                        recorded += 1;
                    }
                    Some(false) => {}
                    None => self.unsettled.push(u),
                }
            }
            if !self.unsettled.is_empty() {
                self.tick_once();
                waited += 1;
            }
        }
        self.unsettled.clear();
        // Same for fast proposals the proposer could not confirm: whatever
        // node committed an ordering entry for the id decides the record.
        waited = 0;
        while !self.fast_unsettled.is_empty() && waited < max_ticks {
            let pending = std::mem::take(&mut self.fast_unsettled);
            for (id, key, value, start) in pending {
                match self.committed_fast_index_anywhere(id) {
                    Some(idx) => {
                        let end = self.tick;
                        self.record_fast(&key, &value, idx, start, end);
                        recorded += 1;
                    }
                    None => self.fast_unsettled.push((id, key, value, start)),
                }
            }
            if !self.fast_unsettled.is_empty() {
                self.tick_once();
                waited += 1;
            }
        }
        self.fast_unsettled.clear();
        recorded
    }

    /// Fate of the entry proposed at `index` under `term`: `Some(true)` once it
    /// has been applied on some replica, `Some(false)` once no replica's log
    /// still holds it, `None` while it is still in limbo.
    fn slot_fate(&self, index: u64, term: u64) -> Option<bool> {
        let mut holds_ours = false;
        for n in self.nodes.values() {
            let applied = n.raft.as_ref().map(|r| r.applied_index()).unwrap_or(0);
            let mut store = n.store.durable_view();
            let t = store.term(index).ok().flatten();
            if t == Some(term) {
                if applied >= index {
                    return Some(true);
                }
                holds_ours = true;
            }
        }
        if holds_ours {
            None
        } else {
            Some(false)
        }
    }

    /// Linearizable `get(key)` on `node` through ReadIndex. The value is the
    /// state machine's at exactly the read index, captured when the read is
    /// surfaced and before anything committed later is applied.
    pub fn read(&mut self, node: u64, key: &str) -> Result<Option<String>> {
        self.read_impl(node, key, false)
    }

    /// Bounded-stale `get(key)` on `node` under the follower lease; see
    /// [`xraft_core::RaftNode::read_index_stale`]. Recorded as
    /// [`OpRecord::StaleRead`], which the checker only verifies against the
    /// model at the read index.
    pub fn read_stale(&mut self, node: u64, key: &str) -> Result<Option<String>> {
        self.read_impl(node, key, true)
    }

    fn read_impl(&mut self, node: u64, key: &str, stale: bool) -> Result<Option<String>> {
        let start = self.tick;
        self.req_id += 1;
        let request_id = self.req_id;
        {
            let n = self.node_mut(node)?;
            n.read_keys.insert(request_id, key.to_owned());
            let r = n.raft.as_mut().ok_or(Error::NotStarted)?;
            if stale {
                r.read_index_stale(request_id)?;
            } else {
                r.read_index(request_id)?;
            }
        }
        let mut result = None;
        for _ in 0..400 {
            if let Some(r) = self.nodes[&node].read_results.get(&request_id) {
                result = Some(r.clone());
                break;
            }
            self.tick_once();
        }
        if let Some(n) = self.nodes.get_mut(&node) {
            n.read_results.remove(&request_id);
            n.read_keys.remove(&request_id);
        }
        let (read_index, value) = match result.flatten() {
            Some(ok) => ok,
            None => return Err(Error::NotLeader { leader_hint: None }),
        };
        self.history.push(if stale {
            OpRecord::StaleRead {
                key: key.to_owned(),
                value: value.clone(),
                read_index,
                start,
                end: self.tick,
            }
        } else {
            OpRecord::Read {
                key: key.to_owned(),
                value: value.clone(),
                read_index,
                start,
                end: self.tick,
            }
        });
        Ok(value)
    }

    // ------------------------------------------------------------------
    // Non-blocking operations, for schedule exploration
    // ------------------------------------------------------------------

    /// The network as the explorer sees it: one entry per in-flight message, in
    /// queue order. Indices are valid until the next tick.
    pub fn in_flight(&self) -> &[Message] {
        self.in_flight.as_slices().0
    }

    /// Append a command without waiting for it. The caller drives the clock and
    /// calls [`Sim::harvest`] to record the outcome once its fate is decided.
    pub fn propose_now(&mut self, node: u64, key: &str, value: &str) -> Result<u64> {
        let start = self.tick;
        let data = xraft_kv::KvOp::put(key, value);
        let (index, term) = {
            let n = self.node_mut(node)?;
            let r = n.raft.as_mut().ok_or(Error::NotStarted)?;
            r.propose(data)?
        };
        self.open_writes.push(OpenWrite {
            index,
            term,
            key: key.to_owned(),
            value: value.to_owned(),
            start,
        });
        Ok(index)
    }

    /// Register a linearizable read without waiting for it.
    pub fn read_now(&mut self, node: u64, key: &str) -> Result<u64> {
        let start = self.tick;
        self.req_id += 1;
        let request_id = self.req_id;
        let n = self.node_mut(node)?;
        n.read_keys.insert(request_id, key.to_owned());
        let r = n.raft.as_mut().ok_or(Error::NotStarted)?;
        if let Err(e) = r.read_index(request_id) {
            let n = self.node_mut(node)?;
            n.read_keys.remove(&request_id);
            return Err(e);
        }
        self.open_reads.push(OpenRead {
            node,
            request_id,
            key: key.to_owned(),
            start,
        });
        Ok(request_id)
    }

    /// Record every non-blocking operation whose outcome is now decided. A
    /// write is recorded once it is committed and its durable slot still holds
    /// it — the same point at which the blocking path answers the client — and
    /// dropped once a replica has committed something else over it; until then
    /// the client has no answer and nothing is recorded.
    pub fn harvest(&mut self) {
        let open = std::mem::take(&mut self.open_writes);
        for w in open {
            let committed_ours = self.nodes.values().any(|n| {
                n.committed_through() >= w.index
                    && n.store.durable_view().term(w.index).ok().flatten() == Some(w.term)
            });
            if committed_ours {
                self.history.push(OpRecord::Write {
                    key: w.key,
                    value: w.value,
                    index: w.index,
                    start: w.start,
                    end: self.tick,
                });
                continue;
            }
            let overwritten = self.nodes.values().any(|n| {
                n.committed_through() >= w.index
                    && n.store
                        .durable_view()
                        .term(w.index)
                        .ok()
                        .flatten()
                        .is_some_and(|t| t != w.term)
            });
            if !overwritten {
                self.open_writes.push(w);
            }
        }

        // Fast writes before reads: a read may observe a command whose ordering
        // entry has committed on the leader while the proposer is still behind,
        // and the write must enter the history no later than that read.
        let open = std::mem::take(&mut self.open_fast);
        for mut f in open {
            if f.acked.is_none() && self.fast_is_committed(f.node, f.id) {
                f.acked = Some(self.tick);
            }
            if let Some(index) = self.committed_fast_index_anywhere(f.id) {
                let end = f.acked.unwrap_or(self.tick);
                self.record_fast(&f.key, &f.value, index, f.start, end);
                continue;
            }
            self.open_fast.push(f);
        }

        let open = std::mem::take(&mut self.open_reads);
        for r in open {
            let got = self
                .nodes
                .get(&r.node)
                .and_then(|n| n.read_results.get(&r.request_id))
                .cloned();
            match got {
                Some(Some((read_index, value))) => {
                    if let Some(n) = self.nodes.get_mut(&r.node) {
                        n.read_results.remove(&r.request_id);
                        n.read_keys.remove(&r.request_id);
                    }
                    self.history.push(OpRecord::Read {
                        key: r.key,
                        value,
                        read_index,
                        start: r.start,
                        end: self.tick,
                    });
                }
                Some(None) => {
                    // The read failed: leadership moved under it. No answer, so
                    // no history entry — exactly what the blocking path does.
                    if let Some(n) = self.nodes.get_mut(&r.node) {
                        n.read_results.remove(&r.request_id);
                        n.read_keys.remove(&r.request_id);
                    }
                }
                None => self.open_reads.push(r),
            }
        }
    }

    /// A fingerprint of everything a safety property can depend on: each node's
    /// term/role/commit/applied and full log, its durable hard state and fsync
    /// backlog, the in-flight message multiset, and the client history. Two
    /// states with the same fingerprint are interchangeable for the checker, so
    /// the explorer visits one of them.
    ///
    /// Two independent hashes: a single 64-bit fingerprint would collide often
    /// enough at a few million states to hide a reachable violation.
    pub fn fingerprint(&self) -> (u64, u64) {
        let mut a = Fnv {
            h: 0xcbf2_9ce4_8422_2325,
            salt: 0,
        };
        let mut b = Fnv {
            h: 0x9e37_79b9_7f4a_7c15,
            salt: 0x517c_c1b7_2722_0a95,
        };
        for h in [&mut a, &mut b] {
            for (id, n) in &self.nodes {
                h.u64(*id);
                h.u64(n.raft.is_some() as u64);
                if let Some(r) = &n.raft {
                    h.u64(r.term());
                    h.u64(match r.role() {
                        Role::Follower => 0,
                        Role::PreCandidate => 1,
                        Role::Candidate => 2,
                        Role::Leader => 3,
                    });
                    h.u64(r.commit_index());
                    h.u64(r.applied_index());
                    h.u64(r.leader_id().unwrap_or(0));
                }
                let mut st = n.store.0.lock().unwrap();
                let first = st.first_index();
                let last = st.last_index().unwrap_or(0);
                h.u64(first);
                h.u64(last);
                let hs = st.hard_state();
                h.u64(hs.term);
                h.u64(hs.vote.unwrap_or(0));
                h.u64(hs.commit);
                h.u64(st.durable_lsn());
                h.u64(st.pending_writes() as u64);
                if last >= first {
                    if let Ok(entries) = st.entries(first, last + 1, (last - first + 1) as usize) {
                        for e in entries {
                            h.u64(e.index);
                            h.u64(e.term);
                            h.u64(e.entry_type as u64);
                            h.bytes(&e.data);
                        }
                    }
                }
                if let Some(s) = st.snapshot_meta() {
                    h.u64(s.index);
                    h.u64(s.term);
                }
            }
            let mut flows: Vec<(u64, u64, &str)> = self
                .in_flight
                .iter()
                .map(|m| (m.from(), m.to(), m.kind()))
                .collect();
            flows.sort_unstable();
            for (from, to, kind) in flows {
                h.u64(from);
                h.u64(to);
                h.bytes(kind.as_bytes());
            }
            h.u64(self.history.len() as u64);
            for op in &self.history {
                match op {
                    OpRecord::Write {
                        key, value, index, ..
                    } => {
                        h.u64(1);
                        h.bytes(key.as_bytes());
                        h.bytes(value.as_bytes());
                        h.u64(*index);
                    }
                    OpRecord::Read {
                        key,
                        value,
                        read_index,
                        ..
                    } => {
                        h.u64(2);
                        h.bytes(key.as_bytes());
                        h.bytes(value.as_deref().unwrap_or("").as_bytes());
                        h.u64(*read_index);
                    }
                    OpRecord::StaleRead {
                        key,
                        value,
                        read_index,
                        ..
                    } => {
                        h.u64(3);
                        h.bytes(key.as_bytes());
                        h.bytes(value.as_deref().unwrap_or("").as_bytes());
                        h.u64(*read_index);
                    }
                }
            }
            h.u64(self.open_writes.len() as u64);
            h.u64(self.open_reads.len() as u64);
            h.u64(self.open_fast.len() as u64);
            let mut cuts: Vec<(u64, u64)> = self.links_down.iter().copied().collect();
            cuts.sort_unstable();
            h.u64(cuts.len() as u64);
            for (from, to) in cuts {
                h.u64(from);
                h.u64(to);
            }
        }
        (a.h, b.h)
    }

    // ------------------------------------------------------------------
    // Invariants
    // ------------------------------------------------------------------

    /// Safety invariants checked over both live and crashed nodes (via their stores):
    /// 1. committed prefixes agree on every replica (Raft Log Matching),
    /// 2. at most one leader per term.
    pub fn check_invariants(&self) -> CheckResult {
        let ids: Vec<u64> = self.nodes.keys().copied().collect();
        for i in 0..ids.len() {
            for j in (i + 1)..ids.len() {
                let a = &self.nodes[&ids[i]];
                let b = &self.nodes[&ids[j]];
                let n = a.committed_through().min(b.committed_through());
                // Entries below a snapshot are represented by the snapshot, which
                // is committed state by construction; compare from there on.
                let start = a.comparable_from().max(b.comparable_from()).max(1);
                for idx in start..=n {
                    let ta = a
                        .store
                        .0
                        .lock()
                        .unwrap()
                        .term(idx)
                        .map_err(|e| e.to_string())?;
                    let tb = b
                        .store
                        .0
                        .lock()
                        .unwrap()
                        .term(idx)
                        .map_err(|e| e.to_string())?;
                    if ta != tb {
                        return Err(format!(
                            "log mismatch at index {idx}: node {} term {ta:?}, node {} term {tb:?}",
                            ids[i], ids[j]
                        ));
                    }
                }
                for n in [a, b] {
                    let snap = n.store.0.lock().unwrap().snapshot_meta();
                    if let Some(s) = snap {
                        if s.index > n.committed_through() {
                            return Err(format!(
                                "snapshot at {} exceeds committed {} on a replica",
                                s.index,
                                n.committed_through()
                            ));
                        }
                    }
                }
            }
        }
        let mut leaders: HashMap<u64, u64> = HashMap::new();
        for (id, n) in &self.nodes {
            if let Some(r) = &n.raft {
                if r.role() == Role::Leader {
                    if let Some(prev) = leaders.insert(r.term(), *id) {
                        return Err(format!("two leaders in term {}: {prev} and {id}", r.term()));
                    }
                }
                if r.halted().is_some() {
                    return Err(format!("node {id} halted: {:?}", r.halted()));
                }
            }
        }
        Ok(())
    }

    // ------------------------------------------------------------------
    // Internals
    // ------------------------------------------------------------------

    fn node_mut(&mut self, id: u64) -> Result<&mut SimNode> {
        self.nodes.get_mut(&id).ok_or(Error::NotStarted)
    }

    /// The simulator's applier: process every ready batch on the node's state
    /// machine, acknowledge, and run surfaced reads. Reads run *before* the
    /// ops of the batch they were surfaced with, exactly like the runtime
    /// dispatches read callbacks ahead of that batch, so a read observes the
    /// state at its read index and nothing committed after it. Fast ordering
    /// entries are deduplicated through the node's session table, which is
    /// wrapped into its snapshots like the runtime does.
    fn apply_ready(&mut self, id: u64) {
        let Some(n) = self.nodes.get_mut(&id) else {
            return;
        };
        let kv = n.kv.clone();
        let mut read_keys = std::mem::take(&mut n.read_keys);
        let mut read_results = std::mem::take(&mut n.read_results);
        let mut fast_committed = std::mem::take(&mut n.fast_committed);
        let mut fast_dupes = std::mem::take(&mut n.fast_dupes);
        let mut sessions = std::mem::take(&mut n.sessions);
        if let Some(r) = n.raft.as_mut() {
            while let Some(ready) = r.ready() {
                fast_committed.extend(ready.fast_committed.iter().copied());
                for rs in &ready.read_states {
                    if let Some(key) = read_keys.remove(&rs.request_id) {
                        let value = kv.lock().unwrap().get(&key);
                        read_results.insert(rs.request_id, Some((rs.index, value)));
                    }
                }
                for id in &ready.failed_reads {
                    if read_keys.remove(id).is_some() {
                        read_results.insert(*id, None);
                    }
                }
                {
                    let mut kv = kv.lock().unwrap();
                    for op in ready.ops {
                        match op {
                            ApplyOp::Entry(e) => {
                                let session = e.entry_type == xraft_core::EntryType::Session;
                                if e.entry_type == xraft_core::EntryType::Fast || session {
                                    let parts = if session {
                                        e.session_parts()
                                    } else {
                                        e.fast_parts()
                                    };
                                    let Some((cid, payload)) = parts else {
                                        r.halt(Error::StateMachine(format!(
                                            "malformed identified entry at {}",
                                            e.index
                                        )));
                                        continue;
                                    };
                                    if !sessions.apply(cid) {
                                        if !session {
                                            fast_dupes += 1;
                                        }
                                        continue;
                                    }
                                    let cmd = Entry::normal(e.index, e.term, payload.to_vec());
                                    if let Err(e) = kv.apply(e.index, &cmd) {
                                        r.halt(Error::StateMachine(e.to_string()));
                                    }
                                    continue;
                                }
                                if let Err(e) = kv.apply(e.index, &e) {
                                    r.halt(Error::StateMachine(e.to_string()));
                                }
                            }
                            ApplyOp::RestoreSnapshot(_, reader) => {
                                let restored = Sessions::read_snapshot_prefix(reader)
                                    .and_then(|(s, mut rest)| {
                                        kv.restore_from(&mut *rest)?;
                                        // Drain to the end so a checksumming
                                        // store gets to verify the image.
                                        let mut tail = [0u8; 8192];
                                        while rest.read(&mut tail)? > 0 {}
                                        Ok(s)
                                    })
                                    .map_err(|e| match e {
                                        Error::ChecksumMismatch => Error::ChecksumMismatch,
                                        other => Error::StateMachine(other.to_string()),
                                    });
                                match restored {
                                    Ok(s) => sessions = s,
                                    Err(e) => r.halt(e),
                                }
                            }
                        }
                    }
                }
                r.apply_ack(ready.last_index);
            }
        }
        let Some(n) = self.nodes.get_mut(&id) else {
            return;
        };
        n.read_keys = read_keys;
        n.read_results = read_results;
        n.fast_committed = fast_committed;
        n.fast_dupes = fast_dupes;
        n.sessions = sessions;
    }

    /// Move every node's released messages into the network. Messages gated on
    /// durability stay in the node until the next fsync point.
    fn collect_messages(&mut self) {
        for id in self.nodes.keys().copied().collect::<Vec<_>>() {
            if let Some(n) = self.nodes.get_mut(&id) {
                if let Some(r) = n.raft.as_mut() {
                    let msgs = r.take_messages();
                    self.in_flight.extend(msgs);
                }
            }
        }
    }

    /// One logical tick:
    ///
    /// 1. timers fire;
    /// 2. in-flight messages are delivered (seeded random order, subject to
    ///    partitions and drops);
    /// 3. every `fsync_interval` ticks the host syncs all live nodes — the
    ///    group-commit point that releases votes and follower responses;
    /// 4. committed, durable entries are applied and completed reads surface.
    pub fn tick_once(&mut self) {
        self.tick += 1;

        // 1. Timers.
        let mut order: Vec<u64> = self.nodes.keys().copied().collect();
        self.rng.shuffle(&mut order);
        self.timers(&order);

        // 2. Deliver everything that was in flight at the start of this tick.
        //    Responses produced here are delivered on the next tick.
        let mut pending: Vec<Message> = self.in_flight.drain(..).collect();
        self.rng.shuffle(&mut pending);
        let mut kept = Vec::with_capacity(pending.len());
        for m in pending {
            let (from, to) = (m.from(), m.to());
            if !self.link_ok(from, to) {
                continue;
            }
            if self.drop_rate > 0.0 && self.rng.next_f64() < self.drop_rate {
                continue;
            }
            kept.push(m);
        }
        self.deliver(kept);

        // 3. fsync point.
        if self.tick % self.fsync_interval == 0 {
            self.sync_point();
        }

        // 4. Apply committed entries and surface reads.
        self.apply_all();
    }

    /// One logical tick under an explicit schedule instead of the seeded RNG.
    /// Messages not selected stay in flight, which is how the explorer delays a
    /// flow without dropping it. Partitions and one-way cuts still apply.
    pub fn tick_scheduled(&mut self, sched: &TickSched) {
        self.tick += 1;
        let order: Vec<u64> = if sched.order.is_empty() {
            // Rotate by tick rather than always ticking in id order: a fixed
            // order makes the nodes step in lockstep, and a cluster whose
            // members campaign in the same tick can pre-vote each other down
            // forever. Rotation is deterministic and still varies.
            let ids: Vec<u64> = self.nodes.keys().copied().collect();
            let k = (self.tick as usize) % ids.len().max(1);
            ids[k..].iter().chain(&ids[..k]).copied().collect()
        } else {
            sched.order.clone()
        };
        self.timers(&order);

        let pending: Vec<Message> = self.in_flight.drain(..).collect();
        let want: HashSet<usize> = sched.deliver.iter().copied().collect();
        let mut picked: HashMap<usize, Message> = HashMap::new();
        for (i, m) in pending.into_iter().enumerate() {
            if want.contains(&i) {
                picked.insert(i, m);
            } else {
                self.in_flight.push_back(m);
            }
        }
        let msgs: Vec<Message> = sched
            .deliver
            .iter()
            .filter_map(|i| picked.remove(i))
            .collect();
        self.deliver(msgs);

        if sched.sync {
            self.sync_point();
        }
        self.apply_all();
    }

    fn timers(&mut self, order: &[u64]) {
        for id in order {
            if let Some(n) = self.nodes.get_mut(id) {
                if let Some(r) = n.raft.as_mut() {
                    r.tick();
                }
            }
        }
        self.collect_messages();
    }

    fn deliver(&mut self, msgs: Vec<Message>) {
        for m in msgs {
            let (from, to) = (m.from(), m.to());
            if !self.link_ok(from, to) {
                continue;
            }
            if self.trace {
                println!("[tick {}] {} -> {}: {}", self.tick, from, to, m);
            }
            self.delivered += 1;
            if let Some(n) = self.nodes.get_mut(&to) {
                if let Some(r) = n.raft.as_mut() {
                    r.step(m);
                }
            }
        }
        self.collect_messages();
    }

    fn sync_point(&mut self) {
        let ids: Vec<u64> = self.nodes.keys().copied().collect();
        for id in ids {
            if let Some(n) = self.nodes.get_mut(&id) {
                if let Some(r) = n.raft.as_mut() {
                    let _ = r.persist();
                }
            }
        }
        self.collect_messages();
    }

    fn apply_all(&mut self) {
        for id in self.nodes.keys().copied().collect::<Vec<_>>() {
            self.apply_ready(id);
        }
    }
}

/// FNV-1a with a per-stream salt, used only for state fingerprints. Two salts
/// give two streams that diverge on the first byte, so a pair of them is a
/// 128-bit fingerprint rather than one hash counted twice.
struct Fnv {
    h: u64,
    salt: u64,
}

impl Fnv {
    fn byte(&mut self, b: u8) {
        self.h = (self.h ^ (b as u64).wrapping_add(self.salt)).wrapping_mul(0x100_0000_01b3);
    }
    fn bytes(&mut self, s: &[u8]) {
        self.u64(s.len() as u64);
        for &b in s {
            self.byte(b);
        }
    }
    fn u64(&mut self, v: u64) {
        for b in v.to_le_bytes() {
            self.byte(b);
        }
    }
}

fn node_config(cfg: &SimConfig, id: u64) -> Config {
    Config::new(id, cfg.ids.clone())
        .with_election_tick(cfg.election_tick)
        .with_heartbeat_tick(cfg.heartbeat_tick)
        .with_snapshot_chunk_bytes(cfg.snapshot_chunk_bytes)
        .with_snapshot_window(cfg.snapshot_window)
        .with_seed(cfg.seed)
        .with_pre_vote(cfg.pre_vote)
        .with_check_quorum(cfg.check_quorum)
        .with_lease_read(cfg.lease_read)
        .with_follower_lease_read(cfg.follower_lease_read)
        .with_entropy_audit(cfg.entropy_audit)
        .with_fast_mode(cfg.fast_mode)
}

/// Exact linearizability check for the KV history produced by [`Sim`].
///
/// Every write's linearization point is its committed index; every read's is
/// its read index. The history is linearizable iff (a) each read observed the
/// model state at its read index, and (b) real-time order is respected between
/// every pair of operations. Stale reads take part in (a) only: their whole
/// point is that (b) does not hold for them.
pub fn check_linearizable(history: &[OpRecord]) -> CheckResult {
    let mut writes: Vec<(u64, &str, &str)> = Vec::new();
    for op in history {
        if let OpRecord::Write {
            index, key, value, ..
        } = op
        {
            writes.push((*index, key.as_str(), value.as_str()));
        }
    }
    writes.sort_by_key(|w| w.0);

    for op in history {
        let (key, value, read_index) = match op {
            OpRecord::Read {
                key,
                value,
                read_index,
                ..
            }
            | OpRecord::StaleRead {
                key,
                value,
                read_index,
                ..
            } => (key, value, read_index),
            OpRecord::Write { .. } => continue,
        };
        let expected: Option<&str> = writes
            .iter()
            .rfind(|(i, k, _)| *i <= *read_index && *k == key.as_str())
            .map(|(_, _, v)| *v);
        if expected != value.as_deref() {
            return Err(format!(
                "read {key:?} at read_index {read_index} returned {value:?}, model expects {expected:?}"
            ));
        }
    }

    for a in history {
        for b in history {
            if std::ptr::eq(a, b) || a.end() >= b.start() {
                continue;
            }
            // `a` completed before `b` started: `a` must be ordered before `b`.
            // Stale reads opt out of real-time order on purpose.
            if matches!(a, OpRecord::StaleRead { .. }) || matches!(b, OpRecord::StaleRead { .. }) {
                continue;
            }
            let violation = match (a, b) {
                (OpRecord::Write { index: ia, .. }, OpRecord::Write { index: ib, .. }) => ia >= ib,
                (OpRecord::Write { index: ia, .. }, OpRecord::Read { read_index: rb, .. }) => {
                    ia > rb
                }
                (OpRecord::Read { read_index: ra, .. }, OpRecord::Write { index: ib, .. }) => {
                    ra >= ib
                }
                _ => false,
            };
            if violation {
                return Err(format!(
                    "real-time order violated: {a:?} must precede {b:?}"
                ));
            }
        }
    }
    Ok(())
}
