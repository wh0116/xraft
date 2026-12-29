use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};

use crate::config::Config;
use crate::error::{Error, Result};
use crate::fast::{CommandId, FastRecord};
use crate::membership::{contains, ConfChange, Membership};
use crate::message::{Command, Entry, EntryType, Message, ReadState};
use crate::rng::Rng;
use crate::storage::{HardState, LogStore, Lsn, SnapshotMeta, SnapshotReader, SnapshotSink};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Role {
    Follower,
    Candidate,
    /// Pre-election in progress: asking the cluster whether it would vote for
    /// this node *before* disturbing the current term.
    PreCandidate,
    Leader,
}

/// Ticks between lazy flushes of a dirty commit index when nothing else is
/// writing (an idle leader, or a follower that only receives heartbeats).
const COMMIT_FLUSH_TICKS: usize = 100;

/// Width of the window a leader scans for live voters when checking quorum.
/// Two election timeouts: one timeout is the protocol minimum, the second
/// absorbs a slow tick on a loaded machine without letting a partitioned leader
/// serve reads for long.
const QUIROM_WINDOW: usize = 2;

/// Entries per anti-entropy hash chunk. 1024 entries ≈ 150 KB of a typical
/// log: small enough that a probe hashes in well under a millisecond, large
/// enough that a 64-chunk window covers 64 Ki entries per round trip.
pub const HASH_CHUNK: u64 = 1024;
/// Chunks per probe message when locating the start of a long divergence: a
/// one-off, on-demand exchange, so a wide window pays for itself.
pub const HASH_PROBE_CHUNKS: u64 = 64;
/// Chunks the periodic audit hashes per election timeout. Kept small so the
/// hash never stalls the raft thread: 8 chunks ≈ 8 Ki entries ≈ a millisecond.
/// A million-entry log is still re-verified about once a minute.
pub const AUDIT_CHUNKS: u64 = 8;
/// Cap on one divergence-probe window: 1024 chunks ≈ 1M entries ≈ 150 MB of
/// hashing per round. A deep fork costs O(log) rounds (§49) without ever
/// reading an unbounded span on the raft thread.
pub const PROBE_MAX_CHUNKS: u64 = 1024;

/// Upper bound on a snapshot's declared size while it is being reassembled.
/// Chunks let a snapshot exceed any single frame, but a corrupt `total` must
/// still not turn into an unbounded allocation.
pub const SNAPSHOT_MAX_BYTES: usize = 64 << 30;

/// Snapshot transfers a follower retries after a checksum mismatch before it
/// stops. The transport CRCs every frame, so a mismatch points at the leader's
/// stored image; a couple of retries cover a torn read, not a bad file.
pub const SNAPSHOT_BAD_IMAGE_LIMIT: u32 = 3;

/// How long (in log entries) a committed fast ordering entry stays remembered
/// as "already ordered". A replica that has not yet applied the entry keeps
/// reporting its record; without this memory the leader would re-order it,
/// which the apply layer would deduplicate — correct, but wasteful churn.
pub const FAST_DEDUP_WINDOW: u64 = 4096;

/// Ticks a fast record must have stayed unresolved on a replica before it is
/// reported to the leader on AppendEntriesResp. Two ticks is longer than
/// ordering and replication take on a healthy cluster, so the report is
/// empty in steady state and carries only what the leader actually missed.
pub const FAST_REPORT_DELAY_TICKS: u64 = 2;

/// Resolved fast records are written to the store in batches of this many
/// ids, or sooner when any other write is about to be synced or
/// [`FAST_RESOLVE_TICKS`] have passed. Resolution is a garbage-collection
/// mark, not a durability requirement of the command itself: a crash before
/// the mark leaves the record "unresolved" on disk, which recovery settles
/// from the committed ordering entry, so deferring it costs nothing but lets
/// it ride along with the next write instead of forcing an fsync of its own.
pub const FAST_RESOLVE_WRITE_BATCH: usize = 64;
pub const FAST_RESOLVE_TICKS: usize = 50;

/// Work for the applier, in log order. The applier must process every op of a
/// [`Ready`] and then report [`RaftNode::apply_ack`] with `ready.last_index`.
pub enum ApplyOp {
    /// A `Normal` entry. `Noop` and `Config` entries are handled by the node
    /// itself and never reach the applier.
    Entry(Entry),
    /// Replace the state machine with this snapshot (startup restore or
    /// `InstallSnapshot` from the leader). Everything `<= meta.index` is now
    /// represented by the snapshot. The reader streams the bytes from the
    /// store: feed it to [`crate::StateMachine::restore_from`].
    RestoreSnapshot(SnapshotMeta, Box<dyn SnapshotReader + Send>),
}

impl std::fmt::Debug for ApplyOp {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ApplyOp::Entry(e) => f.debug_tuple("Entry").field(e).finish(),
            ApplyOp::RestoreSnapshot(meta, _) => {
                f.debug_tuple("RestoreSnapshot").field(meta).finish()
            }
        }
    }
}

/// Output of [`RaftNode::ready`].
#[derive(Debug, Default)]
pub struct Ready {
    pub ops: Vec<ApplyOp>,
    /// Index the node considers applied once the applier acknowledges this batch.
    pub last_index: u64,
    /// Reads whose read index has been applied and may now be served.
    pub read_states: Vec<ReadState>,
    /// Reads that cannot be served: the node lost leadership (or the leader it
    /// asked for a read index went away) before the read was anchored.
    pub failed_reads: Vec<u64>,
    /// Fast Mode: commands proposed on this node that became committed since
    /// the last `ready()` — a majority including the leader accepted them.
    /// Their clients may be answered now; the Raft log orders them later.
    pub fast_committed: Vec<CommandId>,
}

/// How a [`RaftNode::read_index_stale`] request was placed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReadPath {
    /// Asked on the leader: the ordinary linearizable path (lease or quorum).
    Leader,
    /// Served from this follower's own state under its lease.
    LocalLease,
    /// No lease: forwarded to the leader like a linearizable read.
    Forwarded,
}

/// Leader side of a snapshot transfer. The bytes stay in the store: each
/// chunk is read from it on demand, so a group never holds its snapshot in
/// memory to serve it.
struct SnapTransfer {
    meta: SnapshotMeta,
    /// Bytes the follower has acknowledged: the highest offset it has reported.
    /// Acknowledgements can overtake each other, so a lower one is stale, not a
    /// rewind.
    acked: u64,
    /// End of the last chunk handed to the transport. `sent - acked` is what
    /// is in flight, bounded by `snapshot_window` chunks.
    sent: u64,
    /// Tick of the last acknowledged progress; a heartbeat that finds it two
    /// intervals old restarts the transfer.
    progress_tick: u64,
    /// The offset of the most recent acknowledgement, stale or not. A follower
    /// that restarted reports the same low offset over and over: that is what
    /// tells a stalled transfer to rewind to it.
    last_ack: u64,
    /// When the chunk the follower is waiting for went out, while nothing has
    /// acknowledged past it. The acknowledgement that finally does is a round
    /// trip sample.
    probe_tick: Option<u64>,
    /// Ticks without progress before the transfer is declared stalled. A fixed
    /// fuse re-sends chunks that are merely delayed on a loaded host or a slow
    /// link, so it grows with the round trips actually observed and backs off
    /// every time it fires.
    rto: u64,
    /// Offset already re-sent on a duplicate acknowledgement since the last
    /// progress. One retransmission per offset per epoch: re-sending on every
    /// duplicate would turn a slow receiver into a storm.
    rexmit: Option<u64>,
    /// Consecutive acknowledgements below `acked`. One is just an ack that was
    /// overtaken on the wire; a follower that restarted repeats it, and that is
    /// what lets a stalled transfer rewind past its own confirmed prefix.
    low_streak: u32,
}

/// Follower side: the snapshot being received. Chunks are appended to the
/// store's sink as they arrive, so only the reorder buffer is ever in memory;
/// the sink is committed as a unit when the last chunk lands.
struct RecvSnapshot {
    from: u64,
    meta: SnapshotMeta,
    total: u64,
    /// Bytes written so far, i.e. the offset the next chunk must continue at.
    have: u64,
    sink: Box<dyn SnapshotSink + Send>,
    /// Chunks that arrived ahead of the contiguous prefix, by offset. A window
    /// only pays off if the receiver can use a chunk that overtakes another:
    /// the transport may reorder (a reconnect, a different path) and the leader
    /// keeps several chunks in flight. Bounded by this node's own window, so a
    /// leader with a wider one is throttled by acknowledgements instead of
    /// costing us memory.
    ahead: BTreeMap<u64, std::sync::Arc<[u8]>>,
    ahead_bytes: u64,
}

/// A command this node proposed through Fast Mode, waiting for its quorum.
struct FastProposal {
    rec: FastRecord,
    acks: HashSet<u64>,
    /// The leader (as this node currently believes) has accepted durably.
    leader_acked: bool,
    /// Lsn of our own accept. It counts towards the quorum only once durable,
    /// like every other accept: a fast quorum must be a majority of durable
    /// copies, exactly as a Raft quorum is, or a committed command could be
    /// lost by a crash of the proposer together with one acceptor.
    own_lsn: Lsn,
    /// Queued in `fast_await_own` already.
    awaiting_own: bool,
}

/// An accepted fast record and the tick it was accepted at.
struct Unresolved {
    rec: FastRecord,
    since: u64,
}

/// A leadership transfer in progress on a leader (see [`RaftNode::transfer_leader`]).
struct Transfer {
    to: u64,
    /// Tick at which the leader gives up: the window closes and commands are
    /// appended again. One election timeout — long enough for a follower that
    /// is merely behind to catch up, short enough that a dead target costs
    /// little availability.
    deadline: u64,
    /// Phase 2 sent: the target acknowledged the whole log and was told to
    /// campaign. From here on the leader only waits to be deposed.
    announced: bool,
}

/// One in-flight multi-round divergence probe (§49): the conflict that
/// triggered it, the first chunk of the window last sent, and its stride.
/// Leader-only; cleared on leadership change, membership change, and once the
/// follower acknowledges past the conflict.
#[derive(Debug, Clone, Copy)]
struct ProbeState {
    conflict: u64,
    first: u64,
    stride: u64,
}

/// A single Raft replica.
///
/// # Driving loop
///
/// ```text
/// loop {
///     for msg in inbound { node.step(msg); }
///     node.tick();                                   // once per tick
///     if let Some(ready) = node.ready() {           // durable, committed work
///         for op in ready.ops { apply to the state machine }
///         node.apply_ack(ready.last_index);         // on the applier's thread
///     }
///     for msg in node.take_messages() { send }       // only durability-cleared msgs
///     if node.pending_sync().is_some() {             // group-commit point
///         node.persist()?;                           // fsync, then release gated msgs
///         for msg in node.take_messages() { send }
///     }
/// }
/// ```
///
/// The node owns no state machine and performs no IO except inside
/// [`RaftNode::persist`], so it can run on a dedicated logic thread: the
/// applier runs elsewhere and reports progress through `apply_ack`. Nothing the
/// node emits violates Raft's persistence rules: a vote or a follower response is
/// held back until the write it depends on is durable, while a leader's
/// replication traffic is released immediately (pipelined) because it only
/// carries buffered log data.
///
/// # Membership
///
/// The effective configuration is the latest `Config` entry in the log, or the
/// snapshot's configuration when the log holds nothing newer. A configuration
/// takes effect on a node **as soon as its entry is appended**, committed or
/// not (Raft §6): the leader starts replicating to a new member immediately, and
/// a follower that later truncates an uncommitted configuration entry recomputes
/// its configuration from what remains in the log. A joint configuration is left
/// by committing the plain `C_new` entry that the leader appends once the joint
/// entry has been applied. Learners receive replication but never vote and never
/// count towards a quorum.
pub struct RaftNode {
    id: u64,
    config: Config,
    store: Box<dyn LogStore>,
    rng: Rng,

    // Mirrors the persisted hard state.
    term: u64,
    voted_for: Option<u64>,

    // Volatile.
    role: Role,
    leader_id: Option<u64>,
    commit_index: u64,
    last_applied: u64,
    /// Highest index handed to the applier. A batch must never be handed out
    /// twice before it is acknowledged: the runtime calls `ready()` on every
    /// loop iteration and the applier answers asynchronously, so without this
    /// a second iteration would re-emit the unacknowledged batch and the state
    /// machine would execute it twice.
    emitted_to: u64,
    /// `commit_index` changed since the hard state was last written.
    commit_dirty: bool,
    commit_flush_elapsed: usize,
    /// Snapshot the applier must restore before anything else is applied.
    /// Set at startup (persisted snapshot) and by `InstallSnapshot`.
    pending_restore: Option<(SnapshotMeta, Box<dyn SnapshotReader + Send>)>,
    election_elapsed: usize,
    heartbeat_elapsed: usize,
    randomized_election_timeout: usize,
    halted: Option<Error>,

    /// Effective configuration (see the type-level docs).
    membership: Membership,
    /// Index of the entry `membership` came from.
    membership_index: u64,
    /// `membership.members()`, cached so the replication hot path never
    /// re-derives (and never allocates) it.
    members: Vec<u64>,
    /// `membership.all_voters().len()`, cached for the single-voter fast path.
    voter_count: usize,

    // Leader volatile state.
    next_index: HashMap<u64, u64>,
    match_index: HashMap<u64, u64>,
    /// Highest index already sent to each member and not known to be stale.
    /// Lets a propose broadcast send only the entries appended since the last
    /// send instead of the whole unacknowledged window (which, under many
    /// concurrent clients, is most of the log). Heartbeats reset it so a lost
    /// message is retransmitted in full within one heartbeat interval.
    sent_index: HashMap<u64, u64>,
    /// Snapshot transfers in progress, one per follower: a chunk is sent,
    /// then nothing more until it is acknowledged.
    snap_tx: HashMap<u64, SnapTransfer>,
    /// Snapshot being received from the leader, streamed into the store.
    recv_snap: Option<RecvSnapshot>,
    /// Scratch for reading one chunk out of the store; sized to
    /// `snapshot_chunk_bytes` on first use and reused.
    snap_scratch: Vec<u8>,
    snap_chunks_sent: u64,
    snap_chunks_recv: u64,
    /// Consecutive snapshot transfers refused for a checksum mismatch. The
    /// wire is CRC-protected per frame, so a mismatch means the leader's own
    /// image is bad: retrying a few times covers a torn read, then the node
    /// stops rather than installing garbage.
    snap_bad_images: u32,
    /// Tick at which the leader last heard from each member (self included).
    last_contact: HashMap<u64, u64>,
    /// Ticks since the leader last verified that a quorum is still reachable.
    quorum_check_elapsed: usize,
    /// Anti-entropy audit: the next chunk to verify on each member, and whose
    /// turn it is. One member is probed per election timeout.
    audit_next: HashMap<u64, u64>,
    audit_turn: usize,
    /// In-flight multi-round divergence probes, one per member (§49).
    divergence_probe: HashMap<u64, ProbeState>,
    /// Committed-prefix divergences found by the audit (a replica's log
    /// disagrees with the leader's below what it acknowledged). Should stay 0.
    entropy_divergences: u64,
    /// Election rounds this node started: a pre-vote, or a campaign when there
    /// is no pre-vote (or a transfer authorized it). A granted pre-vote and the
    /// campaign it leads to are one round.
    elections_started: u64,
    leadership_gained: u64,
    leadership_lost: u64,
    /// Index of the last configuration entry this leader appended; a new change
    /// is refused until it has been applied (i.e. committed).
    pending_conf: Option<u64>,
    /// Leadership transfer in flight: until the target is announced or the
    /// window expires, no new client command is appended here (the log the
    /// target must catch up on stays finite, and nothing of this leader's is
    /// left for the next one to resolve). Proposals fail with the target as
    /// the leader hint instead.
    transfer: Option<Transfer>,
    /// Follower: `(leader, target, deadline)` of the transfer the current
    /// leader announced. Inside the window the target's pre-vote is granted
    /// although the leader is heard from; see `handle_pre_vote`.
    transfer_window: Option<(u64, u64, u64)>,
    // Candidate / pre-candidate volatile state.
    votes: HashSet<u64>,

    // ReadIndex bookkeeping.
    read_states: VecDeque<ReadState>,
    /// Local reads waiting for a quorum of this term to acknowledge the leader,
    /// each with the index it must be anchored at least at.
    read_pending: VecDeque<(u64, u64)>,
    /// Reads forwarded by followers, waiting for the same acknowledgement.
    read_pending_remote: VecDeque<(u64, u64, u64)>,
    /// Reads that lost their race (leadership changed) and must fail.
    failed_reads: VecDeque<u64>,
    /// Members that have acknowledged the leader since the lease was last
    /// renewed; a quorum of them renews it.
    read_acks: HashSet<u64>,
    /// Tick until which the leader may serve reads without asking anyone:
    /// a quorum last acknowledged it less than one election timeout ago, and
    /// no follower times out before that, so no other leader can exist.
    lease_until: u64,
    /// Index of the no-op appended when this node became leader; `None` when
    /// not leading. Reads anchor here until it has committed.
    leader_noop_index: Option<u64>,
    /// Follower side of the lease: tick until which the leader we last heard
    /// from cannot have been replaced (every follower reset its timer at about
    /// the same time, so nobody campaigns before then). Only ever *bounds
    /// staleness* for `read_index_stale`; linearizable reads never use it,
    /// because the commit index a heartbeat carries is already out of date by
    /// one delivery latency when it arrives, and a write acknowledged in that
    /// window would be invisible to a local read.
    f_lease_until: u64,
    /// Reads forwarded to the leader, by the request id of the message that
    /// carried them: a batch of reads shares one `ReadIndex` round trip, so the
    /// leader pays one message per drain cycle rather than one per read.
    forwarded: HashMap<u64, Vec<u64>>,

    // Fast Mode.
    /// Mirror of the store's unresolved fast records: accepted here, ordering
    /// entry not yet committed here, with the tick they were accepted at —
    /// a record is only *reported* to the leader once it has lingered, so a
    /// healthy cluster never pays for the report.
    fast_unresolved: HashMap<CommandId, Unresolved>,
    /// Fast ordering entries in the uncommitted tail of our log: id → index.
    /// Kept only while uncommitted; a committed one is resolved, and a report
    /// of it from a lagging replica means that replica lacks the entry, so
    /// re-ordering it (deduplicated at apply) is the way to resolve it there.
    fast_ordered: HashMap<CommandId, u64>,
    /// Leader: accepted or reported records waiting to be written as ordering
    /// entries, and the accept responses that must follow that write (they
    /// vouch for durability of the leader's own ordering decision).
    fast_pending_order: VecDeque<FastRecord>,
    fast_queued: HashSet<CommandId>,
    /// Leader: per `FastAccept` received, the ids to vouch for once the
    /// ordering write is durable — one response per peer per flush, however
    /// many proposals it carried.
    fast_accept_resps: VecDeque<(u64, Vec<CommandId>)>,
    /// Proposer: records accepted since the last `take_messages`, broadcast
    /// together so a drain cycle costs one message per peer, not per command.
    fast_accept_out: Vec<FastRecord>,
    /// Proposer: commands in flight, with the accepts collected so far.
    fast_proposing: HashMap<CommandId, FastProposal>,
    /// Proposer, strong ordering (`fast_order_before_ack`): commands whose fast
    /// quorum is complete and whose clients are answered when their ordering
    /// entry commits here (`resolve_fast`).
    fast_wait_order: HashSet<CommandId>,
    /// Proposals whose quorum is complete but whose own accept is not durable
    /// yet; settled from `notify_durable`.
    fast_await_own: VecDeque<CommandId>,
    /// Leader we last told about our in-flight proposals; a new one is told
    /// again so its accept can count towards the fast quorum.
    fast_leader_seen: Option<u64>,
    /// Candidate: unresolved records reported by the voters of this term.
    fast_vote_records: Vec<FastRecord>,
    /// Proposers whose command became committed; `fast_committed` for the next
    /// `ready()`.
    fast_committed_out: Vec<CommandId>,
    fast_accepts_made: u64,
    fast_duplicates: u64,
    /// Records resolved in memory whose store mark is still to be written
    /// (see [`FAST_RESOLVE_WRITE_BATCH`]), and ticks since the first of them.
    fast_resolve_pending: Vec<CommandId>,
    fast_resolve_elapsed: usize,
    /// Last index reached by a fast-ordering flush; a read requested after it
    /// must be anchored at or past it to see those commands.
    fast_floor: u64,

    // Durability gating.
    /// Lsn of the most recent store write.
    last_write_lsn: Lsn,
    /// Highest Lsn the host has reported durable via `notify_durable`.
    durable_lsn: Lsn,
    /// Log index corresponding to `durable_lsn` (apply watermark).
    durable_index: u64,
    /// (lsn, last_index after that write) for writes not yet known durable.
    lsn_marks: VecDeque<(Lsn, u64)>,
    /// Outbound messages tagged with the Lsn they must wait for (0 = release now).
    outbox: VecDeque<(Lsn, Message)>,
    /// Scratch for quorum computation, reused so committing never allocates.
    quorum_scratch: Vec<u64>,
    /// Monotonic tick counter.
    tick: u64,
}

/// I1's predicate: the run handed to the applier starts at `from` and increases
/// by one. Kept separate so it can be tested against a crafted gap — a store
/// that returns one is exactly the failure this guards.
fn contiguous_run(from: u64, entries: &[Entry]) -> bool {
    entries.first().is_some_and(|e| e.index == from)
        && entries.windows(2).all(|w| w[1].index == w[0].index + 1)
}

impl RaftNode {
    pub fn new(config: Config, mut store: Box<dyn LogStore>) -> Result<Self> {
        config.validate()?;
        let hs = store.hard_state();
        // The snapshot to restore into the state machine is streamed from the
        // store by the applier; nothing is read into memory here.
        let pending_restore = match store.snapshot_meta() {
            Some(meta) => Some((meta, store.snapshot_reader()?)),
            None => None,
        };
        let snapshot_meta = store.snapshot_meta();
        let snapshot_index = snapshot_meta.as_ref().map(|m| m.index).unwrap_or(0);
        let last_index = store.last_index()?;
        let durable_lsn = store.durable_lsn();
        let mut rng = Rng::new(config.seed ^ config.id.wrapping_mul(0x9E37_79B9_7F4A_7C15));
        let randomized_election_timeout =
            rng.gen_range(config.election_tick, 2 * config.election_tick);
        let commit_index = hs.commit.min(last_index).max(snapshot_index);

        // The effective configuration: the latest config entry in the log, else
        // the snapshot's, else the bootstrap configuration. Uncommitted config
        // entries count too — they take effect on append, and a later truncation
        // recomputes this.
        let mut membership = snapshot_meta
            .as_ref()
            .map(|m| m.membership.clone())
            .unwrap_or_else(|| Membership::new(config.peers.clone(), config.learners.clone()));
        let mut membership_index = snapshot_index;
        // Every fast ordering entry in the retained log, id → index. Those
        // above the commit index are "ordered, not yet resolved"; the rest
        // are committed and resolve any record the store still lists.
        let mut fast_in_log: HashMap<CommandId, u64> = HashMap::new();
        let mut lo = store.first_index().max(snapshot_index + 1);
        while lo <= last_index {
            let batch = store.entries(lo, last_index + 1, 4096)?;
            let Some(last) = batch.last() else {
                break;
            };
            for e in &batch {
                if e.entry_type == EntryType::Config {
                    membership = Membership::decode(&e.data)?;
                    membership_index = e.index;
                } else if e.entry_type == EntryType::Fast {
                    if let Some((id, _)) = e.fast_parts() {
                        fast_in_log.insert(id, e.index);
                    }
                }
            }
            lo = last.index + 1;
        }
        let fast_ordered: HashMap<CommandId, u64> = fast_in_log
            .iter()
            .filter(|(_, i)| **i + FAST_DEDUP_WINDOW > commit_index)
            .map(|(id, i)| (*id, *i))
            .collect();
        // Recovered records count as lingered from the start: whatever the
        // previous process accepted, the leader may never have ordered.
        let mut fast_unresolved: HashMap<CommandId, Unresolved> = store
            .fast_unresolved()
            .into_iter()
            .map(|r| {
                let id = r.id;
                (id, Unresolved { rec: r, since: 0 })
            })
            .collect();
        // A record whose ordering entry has already committed here was
        // resolved before a crash that lost the resolution write; settle it
        // now so it is not reported to the leader forever. Records with no
        // entry in the retained log (never ordered, or ordered below a
        // snapshot) stay: the leader re-orders them on report, and the apply
        // layer deduplicates.
        let settled: Vec<CommandId> = fast_unresolved
            .values()
            .filter(|u| {
                fast_in_log
                    .get(&u.rec.id)
                    .is_some_and(|i| *i <= commit_index)
            })
            .map(|u| u.rec.id)
            .collect();
        for id in &settled {
            fast_unresolved.remove(id);
        }
        if !settled.is_empty() {
            let lsn = store.fast_resolve(&settled)?;
            debug_assert!(lsn > 0);
        }
        let members = membership.members();
        let voter_count = membership.all_voters().len();
        Ok(RaftNode {
            id: config.id,
            config,
            store,
            rng,
            term: hs.term,
            voted_for: hs.vote,
            role: Role::Follower,
            leader_id: None,
            commit_index,
            // Nothing is applied until the applier has restored the snapshot.
            last_applied: 0,
            emitted_to: 0,
            commit_dirty: false,
            commit_flush_elapsed: 0,
            pending_restore,
            election_elapsed: 0,
            heartbeat_elapsed: 0,
            randomized_election_timeout,
            halted: None,
            membership,
            membership_index,
            members,
            voter_count,
            next_index: HashMap::new(),
            match_index: HashMap::new(),
            sent_index: HashMap::new(),
            snap_tx: HashMap::new(),
            recv_snap: None,
            snap_scratch: Vec::new(),
            snap_chunks_sent: 0,
            snap_chunks_recv: 0,
            snap_bad_images: 0,
            last_contact: HashMap::new(),
            quorum_check_elapsed: 0,
            audit_next: HashMap::new(),
            audit_turn: 0,
            divergence_probe: HashMap::new(),
            entropy_divergences: 0,
            elections_started: 0,
            leadership_gained: 0,
            leadership_lost: 0,
            pending_conf: None,
            transfer: None,
            transfer_window: None,
            votes: HashSet::new(),
            read_states: VecDeque::new(),
            read_pending: VecDeque::new(),
            read_pending_remote: VecDeque::new(),
            failed_reads: VecDeque::new(),
            read_acks: HashSet::new(),
            lease_until: 0,
            leader_noop_index: None,
            f_lease_until: 0,
            forwarded: HashMap::new(),
            fast_unresolved,
            fast_ordered,
            fast_pending_order: VecDeque::new(),
            fast_queued: HashSet::new(),
            fast_accept_resps: VecDeque::new(),
            fast_accept_out: Vec::new(),
            fast_proposing: HashMap::new(),
            fast_wait_order: HashSet::new(),
            fast_await_own: VecDeque::new(),
            fast_leader_seen: None,
            fast_vote_records: Vec::new(),
            fast_committed_out: Vec::new(),
            fast_accepts_made: 0,
            fast_duplicates: 0,
            fast_resolve_pending: Vec::new(),
            fast_resolve_elapsed: 0,
            fast_floor: 0,
            last_write_lsn: durable_lsn,
            durable_lsn,
            durable_index: last_index,
            lsn_marks: VecDeque::new(),
            outbox: VecDeque::new(),
            quorum_scratch: Vec::new(),
            tick: 0,
        })
    }

    // ------------------------------------------------------------------
    // Introspection
    // ------------------------------------------------------------------

    pub fn id(&self) -> u64 {
        self.id
    }

    pub fn role(&self) -> Role {
        self.role
    }

    pub fn term(&self) -> u64 {
        self.term
    }

    pub fn leader_id(&self) -> Option<u64> {
        self.leader_id
    }

    pub fn is_leader(&self) -> bool {
        self.role == Role::Leader
    }

    pub fn commit_index(&self) -> u64 {
        self.commit_index
    }

    pub fn applied_index(&self) -> u64 {
        self.last_applied
    }

    /// Highest log index whose entry is known to be durable locally.
    pub fn durable_index(&self) -> u64 {
        self.durable_index
    }

    /// The configuration this node currently uses for quorum and replication.
    pub fn membership(&self) -> &Membership {
        &self.membership
    }

    /// Index of the entry the current configuration came from.
    pub fn membership_index(&self) -> u64 {
        self.membership_index
    }

    /// True while inside a joint configuration (`C_old,new`).
    pub fn in_joint_conf(&self) -> bool {
        self.membership.is_joint()
    }

    /// Committed-prefix divergences the anti-entropy audit has found on this
    /// node as leader. Zero is the only healthy value.
    pub fn entropy_divergences(&self) -> u64 {
        self.entropy_divergences
    }

    /// `(elections_started, leadership_gained, leadership_lost)` since this
    /// node was built. A restart resets them; they count events, not state.
    pub fn leadership_counters(&self) -> (u64, u64, u64) {
        (
            self.elections_started,
            self.leadership_gained,
            self.leadership_lost,
        )
    }

    /// Snapshot chunks this node has sent as leader / received as follower.
    pub fn snapshot_chunks(&self) -> (u64, u64) {
        (self.snap_chunks_sent, self.snap_chunks_recv)
    }

    /// Bytes of the snapshot a follower has acknowledged so far, for
    /// diagnostics while a transfer is in progress.
    pub fn snapshot_transfer_progress(&self, peer: u64) -> Option<(u64, u64)> {
        let len = self.store.snapshot_len().unwrap_or(0);
        self.snap_tx.get(&peer).map(|t| (t.acked, len))
    }

    /// Whether a membership change may be proposed right now: only the leader,
    /// never while a joint transition is in progress, and only after the previous
    /// change has been applied.
    pub fn conf_change_allowed(&self) -> bool {
        self.role == Role::Leader
            && !self.membership.is_joint()
            && self.pending_conf.map_or(true, |i| i <= self.last_applied)
    }

    /// Target of the leadership transfer this leader is running, if any.
    pub fn transfer_target(&self) -> Option<u64> {
        self.transfer.as_ref().map(|t| t.to)
    }

    /// Hand leadership to `to`, a voter of the current configuration. The target
    /// is told to campaign as soon as it has acknowledged the whole log; until
    /// then — or until one election timeout passes — every new command proposed
    /// here fails with [`Error::NotLeader`] naming `to` as the leader, so
    /// clients move before the handover instead of waiting on a deposed leader.
    /// Nothing is lost when the target never catches up: the window closes and
    /// this leader carries on. Followers grant the target's pre-vote inside
    /// the window because the *leader* told them to, never because the target
    /// asked; a target acting alone cannot depose a healthy leader.
    pub fn transfer_leader(&mut self, to: u64) -> Result<()> {
        if self.halted.is_some() {
            return Err(Error::NotStarted);
        }
        if self.role != Role::Leader {
            return Err(Error::NotLeader {
                leader_hint: self.leader_id,
            });
        }
        if to == self.id {
            return Ok(());
        }
        if !self.membership.is_voter(to) {
            return Err(Error::InvalidConfig(format!(
                "leader transfer target {to} is not a voter of the current configuration"
            )));
        }
        self.transfer = Some(Transfer {
            to,
            deadline: self.tick + self.config.election_tick as u64,
            announced: false,
        });
        // Phase 1 first, so every bystander holds the window before the target
        // can ask it for a vote.
        self.broadcast_transfer(to, false);
        self.advance_transfer()
    }

    /// Phase 2 once the target has acknowledged the whole log; until then keep
    /// its replication moving so it gets there within the window.
    fn advance_transfer(&mut self) -> Result<()> {
        let Some(to) = self.transfer_target() else {
            return Ok(());
        };
        if self.transfer.as_ref().map_or(true, |t| t.announced) {
            return Ok(());
        }
        if self.match_index.get(&to).copied().unwrap_or(0) >= self.store.last_index()? {
            if let Some(t) = self.transfer.as_mut() {
                t.announced = true;
            }
            self.broadcast_transfer(to, true);
        } else {
            self.send_append(to)?;
        }
        Ok(())
    }

    /// `TransferLeader` to every voter; phase 1 leaves the target out, since
    /// the target campaigns on receipt and must not do so before it is caught
    /// up.
    fn broadcast_transfer(&mut self, target: u64, include_target: bool) {
        let mut i = 0;
        while i < self.members.len() {
            let peer = self.members[i];
            i += 1;
            if peer == self.id || !self.membership.is_voter(peer) {
                continue;
            }
            if peer == target && !include_target {
                continue;
            }
            self.send(Message::TransferLeader {
                term: self.term,
                from: self.id,
                to: peer,
                target,
            });
        }
    }

    /// Diagnostics: the leader's view of a follower's match / next index.
    pub fn match_index_debug(&self, peer: u64) -> Option<u64> {
        self.match_index.get(&peer).copied()
    }

    pub fn next_index_debug(&self, peer: u64) -> Option<u64> {
        self.next_index.get(&peer).copied()
    }

    /// Diagnostics: an in-flight multi-round divergence probe's
    /// `(conflict, window_first, stride)`, if any (§49).
    pub fn divergence_probe_debug(&self, peer: u64) -> Option<(u64, u64, u64)> {
        self.divergence_probe
            .get(&peer)
            .map(|st| (st.conflict, st.first, st.stride))
    }

    /// Entries each member has not acknowledged yet, as `(member, lag)` in
    /// configuration order. Empty on a follower. A member that needs a snapshot
    /// has acknowledged nothing, so its lag is the whole log.
    pub fn replication_lag(&self) -> Vec<(u64, u64)> {
        let mut out = Vec::new();
        self.replication_lag_into(&mut out);
        out
    }

    /// Same, into a buffer the caller reuses: the runtime publishes this every
    /// turn, and a thousand idle groups must not allocate to find out that
    /// nothing moved.
    pub fn replication_lag_into(&self, out: &mut Vec<(u64, u64)>) {
        out.clear();
        if self.role != Role::Leader {
            return;
        }
        let last = self.store.last_index().unwrap_or(0);
        out.extend(self.members.iter().filter(|m| **m != self.id).map(|m| {
            (
                *m,
                last.saturating_sub(self.match_index.get(m).copied().unwrap_or(0)),
            )
        }));
    }

    /// Set when the log store or the state machine failed; a halted node
    /// silently ignores all further input until restarted by its host.
    pub fn halted(&self) -> Option<&Error> {
        self.halted.as_ref()
    }

    pub fn config(&self) -> &Config {
        &self.config
    }

    pub fn store(&self) -> &dyn LogStore {
        self.store.as_ref()
    }

    /// Mutable handle for hosts that drive `sync` on their own IO schedule.
    pub fn store_mut(&mut self) -> &mut dyn LogStore {
        self.store.as_mut()
    }

    /// A cluster whose voter set is exactly this node: commits without replication.
    fn is_singleton(&self) -> bool {
        self.voter_count == 1 && self.membership.is_voter(self.id)
    }

    // ------------------------------------------------------------------
    // Driver entry points
    // ------------------------------------------------------------------

    /// Advance logical time by one tick. Emits messages through `take_messages`.
    pub fn tick(&mut self) {
        if self.halted.is_some() {
            return;
        }
        if let Err(e) = self.tick_inner() {
            self.halted = Some(e);
        }
    }

    /// Feed one inbound message. Emits messages through `take_messages`.
    pub fn step(&mut self, msg: Message) {
        if self.halted.is_some() {
            return;
        }
        if let Err(e) = self.step_inner(msg) {
            self.halted = Some(e);
        }
    }

    /// Append a command to the leader log. Returns `(index, term)` so the caller
    /// can wait for `applied_index() >= index` and re-check `store().term(index)`
    /// to learn whether *its* entry committed (the slot may be overwritten by a
    /// later leader if this one is deposed).
    pub fn propose(&mut self, data: Vec<u8>) -> Result<(u64, u64)> {
        if self.halted.is_some() {
            return Err(Error::NotStarted);
        }
        if self.role != Role::Leader {
            return Err(Error::NotLeader {
                leader_hint: self.leader_id,
            });
        }
        if let Some(to) = self.transfer_target() {
            return Err(Error::NotLeader {
                leader_hint: Some(to),
            });
        }
        // Everything fast-committed so far precedes this entry in the log.
        self.flush_fast_order()?;
        let index = self.store.last_index()? + 1;
        let entry = Entry::normal(index, self.term, data);
        let lsn = self.store.truncate_and_append(index, vec![entry])?;
        self.wrote(lsn)?;
        self.match_index.insert(self.id, index);
        if self.is_singleton() {
            self.maybe_commit()?;
        }
        self.broadcast_append(false)?;
        Ok((index, self.term))
    }

    /// Append several commands as one contiguous log batch: one store write, one
    /// Lsn, one replication round. Returns `(last_index, term)`. This is the
    /// leader's main throughput lever above group commit — the cost per batch is
    /// a broadcast, not per command.
    pub fn propose_batch(&mut self, batch: Vec<Vec<u8>>) -> Result<(u64, u64)> {
        self.propose_commands(batch.into_iter().map(Command::plain).collect())
    }

    /// Append a batch of commands, each optionally carrying a client session
    /// id. An identified command is applied once per `(client, seq)`: a retry
    /// that reaches the log again is answered as a duplicate instead of
    /// executing twice. Identified and plain commands share one batch.
    pub fn propose_commands(&mut self, batch: Vec<Command>) -> Result<(u64, u64)> {
        if self.halted.is_some() {
            return Err(Error::NotStarted);
        }
        if self.role != Role::Leader {
            return Err(Error::NotLeader {
                leader_hint: self.leader_id,
            });
        }
        if let Some(to) = self.transfer_target() {
            return Err(Error::NotLeader {
                leader_hint: Some(to),
            });
        }
        if batch.is_empty() {
            let index = self.store.last_index()?;
            return Ok((index, self.term));
        }
        self.flush_fast_order()?;
        let from = self.store.last_index()? + 1;
        let entries: Vec<Entry> = batch
            .into_iter()
            .enumerate()
            .map(|(i, c)| {
                let index = from + i as u64;
                match c.id {
                    Some(id) => Entry::session(index, self.term, id, c.data),
                    None => Entry::normal(index, self.term, c.data),
                }
            })
            .collect();
        let last = from + entries.len() as u64 - 1;
        let lsn = self.store.truncate_and_append(from, entries)?;
        self.wrote(lsn)?;
        self.match_index.insert(self.id, last);
        if self.is_singleton() {
            self.maybe_commit()?;
        }
        self.broadcast_append(false)?;
        Ok((last, self.term))
    }

    /// Propose a membership change on the leader. Returns the index of the
    /// configuration entry.
    ///
    /// A change that alters the voter set is written as a **joint**
    /// configuration (`C_old,new`); once that entry has been applied the leader
    /// appends the plain `C_new` entry, whose commitment completes the change.
    /// A learner-only change needs no joint phase and is written as a single
    /// configuration. Only one change may be in flight at a time.
    pub fn propose_conf_change(&mut self, cc: ConfChange) -> Result<u64> {
        if self.halted.is_some() {
            return Err(Error::NotStarted);
        }
        if self.role != Role::Leader {
            return Err(Error::NotLeader {
                leader_hint: self.leader_id,
            });
        }
        if let Some(to) = self.transfer_target() {
            return Err(Error::NotLeader {
                leader_hint: Some(to),
            });
        }
        if !self.conf_change_allowed() {
            return Err(Error::ConfChangePending);
        }
        self.flush_fast_order()?;
        let next = self.membership.apply(&cc)?;
        if next == self.membership {
            return Err(Error::InvalidConfig(
                "membership change does not alter the configuration".into(),
            ));
        }
        let voters_changed = next.voters != self.membership.voters;
        let entry_membership = if voters_changed {
            self.membership.enter_joint(next)
        } else {
            next
        };
        let index = self.store.last_index()? + 1;
        let entry = Entry::config(index, self.term, &entry_membership);
        let lsn = self.store.truncate_and_append(index, vec![entry])?;
        self.wrote(lsn)?;
        self.match_index.insert(self.id, index);
        // Takes effect on the leader as soon as it is appended: replication to
        // an added member (or the cutoff of a removed one) must not wait for the
        // entry to commit.
        self.apply_membership(entry_membership, index)?;
        self.pending_conf = Some(index);
        if self.is_singleton() {
            self.maybe_commit()?;
        }
        self.broadcast_append(false)?;
        Ok(index)
    }

    /// Register a linearizable read. On a follower the request is forwarded to
    /// the leader (Follower ReadIndex); on the leader it is served at once
    /// under the lease, or anchored once a quorum has acknowledged this term.
    /// Either way it surfaces through `ready()` once `applied_index >= index`,
    /// or in `failed_reads` if leadership changed underneath it.
    pub fn read_index(&mut self, request_id: u64) -> Result<()> {
        self.read_index_batch(&[request_id])
    }

    /// Register several linearizable reads with one anchoring step: a follower
    /// sends one `ReadIndex` for the whole batch (the leader's cost per read
    /// becomes one message per batch, not per read), and a leader anchors them
    /// all at the same index. Every id surfaces or fails individually.
    pub fn read_index_batch(&mut self, request_ids: &[u64]) -> Result<()> {
        if self.halted.is_some() || request_ids.is_empty() {
            return if self.halted.is_some() {
                Err(Error::NotStarted)
            } else {
                Ok(())
            };
        }
        if self.role != Role::Leader {
            let Some(leader) = self.leader_id else {
                return Err(Error::NotLeader { leader_hint: None });
            };
            let first = request_ids[0];
            self.send(Message::ReadIndex {
                term: self.term,
                from: self.id,
                to: leader,
                request_id: first,
            });
            self.forwarded.insert(first, request_ids.to_vec());
            return Ok(());
        }
        // Flush first: every command the leader knows to be fast-committed gets
        // its ordering entry now, and the read anchors at or past it.
        self.flush_fast_order()?;
        let floor = self.read_floor();
        if self.lease_valid() {
            let anchor = self.read_anchor().max(floor);
            for &request_id in request_ids {
                self.read_states.push_back(ReadState {
                    index: anchor,
                    request_id,
                });
            }
            return Ok(());
        }
        // Without a lease the read needs a quorum that acknowledges the leader
        // *now*: forget earlier acknowledgements so the next quorum is fresh.
        if !self.config.lease_read {
            self.read_acks.clear();
            self.read_acks.insert(self.id);
        }
        for &request_id in request_ids {
            self.read_pending.push_back((request_id, floor));
        }
        self.broadcast_append(false)
    }

    /// Register a *bounded-stale* read: served from this replica's own state
    /// at its `commit_index` while a follower lease says the leader we last
    /// heard from is still the leader — so the state is a true prefix of the
    /// current history, never a deposed leader's branch — but behind the
    /// leader by whatever commits it has not pushed yet. Falls back to the
    /// linearizable path the moment the lease is gone.
    pub fn read_index_stale(&mut self, request_id: u64) -> Result<ReadPath> {
        if self.halted.is_some() {
            return Err(Error::NotStarted);
        }
        if self.role == Role::Leader {
            self.read_index_batch(&[request_id])?;
            return Ok(ReadPath::Leader);
        }
        if self.f_lease_valid() {
            self.read_states.push_back(ReadState {
                index: self.commit_index,
                request_id,
            });
            return Ok(ReadPath::LocalLease);
        }
        self.read_index_batch(&[request_id])?;
        Ok(ReadPath::Forwarded)
    }

    /// Whether the leader we last heard from cannot have been replaced yet.
    /// Cleared on every role or leader change, so it never outlives the
    /// leader it was granted for.
    fn f_lease_valid(&self) -> bool {
        self.config.follower_lease_read
            && self.role == Role::Follower
            && self.leader_id.is_some()
            && self.tick < self.f_lease_until
    }

    /// Whether the leader may answer reads from its own state. The lease runs
    /// for one election timeout (minus a tick of slack for clock drift) from
    /// the moment a quorum last acknowledged: every follower in that quorum
    /// has had its timer reset, so none grants a vote before it expires, and
    /// any newer leader would need one of them.
    fn lease_valid(&self) -> bool {
        self.config.lease_read && (self.is_singleton() || self.tick < self.lease_until)
    }

    /// Index a linearizable read may be anchored at. Until the current term's
    /// no-op has committed, `commit_index` is only what this node recovered or
    /// advanced so far — a restarted leader may have been elected on a log
    /// that contains entries the *previous* leader committed past its own
    /// persisted commit index. Anchoring at the no-op is safe: applying the
    /// no-op means every entry before it is committed.
    fn read_anchor(&self) -> u64 {
        match self.leader_noop_index {
            Some(noop) if self.commit_index < noop => noop,
            _ => self.commit_index,
        }
    }

    /// Lowest index a read requested *now* may be anchored at. For plain Raft
    /// the ordinary anchor suffices: every write acknowledged before the
    /// request is committed, hence at or below `commit_index`. Fast Mode
    /// puts ordering entries ahead of `commit_index` that the read must still
    /// see; `fast_floor` remembers where the last flush ended.
    fn read_floor(&self) -> u64 {
        // The floor never points past the log: a leadership change may have
        // cut away what an earlier flush had appended.
        let last = self.store.last_index().unwrap_or(0);
        self.read_anchor().max(self.fast_floor.min(last))
    }

    /// Describe the snapshot the applier should take: it covers everything up to
    /// `applied_index`, which the applier has already applied. The applier
    /// serializes its state and hands the bytes back through
    /// [`RaftNode::commit_snapshot`]. `None` when there is nothing new to cover.
    pub fn snapshot_request(&mut self) -> Result<Option<SnapshotMeta>> {
        if self.halted.is_some() {
            return Err(Error::NotStarted);
        }
        let index = self.last_applied;
        let covered = self
            .store
            .snapshot_meta()
            .as_ref()
            .map(|m| m.index)
            .unwrap_or(0);
        if index == 0 || index <= covered {
            return Ok(None);
        }
        let Some(term) = self.store.term(index)? else {
            return Err(Error::OutOfRange { index });
        };
        // The snapshot must carry the configuration in effect at `index`, not the
        // node's current one: `index` may be behind a config entry that was
        // appended later, and installing this snapshot on a lagging follower must
        // not hand it a configuration it has no log entries for.
        Ok(Some(SnapshotMeta {
            index,
            term,
            membership: self.membership_at(index)?,
            // Stamped by the store when the bytes are committed.
            crc32c: 0,
        }))
    }

    /// The configuration in effect at `index`: the latest config entry at or
    /// before it, else the snapshot's, else the bootstrap configuration.
    fn membership_at(&mut self, index: u64) -> Result<Membership> {
        if self.membership_index <= index {
            return Ok(self.membership.clone());
        }
        let snapshot_index = self
            .store
            .snapshot_meta()
            .as_ref()
            .map(|m| m.index)
            .unwrap_or(0);
        let mut membership = self
            .store
            .snapshot_meta()
            .as_ref()
            .map(|m| m.membership.clone())
            .unwrap_or_else(|| {
                Membership::new(self.config.peers.clone(), self.config.learners.clone())
            });
        let mut lo = self.store.first_index().max(snapshot_index + 1);
        while lo <= index {
            let batch = self.store.entries(lo, index + 1, 4096)?;
            let Some(last) = batch.last() else {
                break;
            };
            for e in &batch {
                if e.entry_type == EntryType::Config {
                    membership = Membership::decode(&e.data)?;
                }
            }
            lo = last.index + 1;
        }
        Ok(membership)
    }

    /// Install a snapshot produced by the applier for `meta` and compact the log
    /// up to it. The snapshot becomes durable at the next `persist`. Whole-buffer
    /// form of [`RaftNode::commit_snapshot_sink`], for hosts that serialize into
    /// memory anyway.
    pub fn commit_snapshot(&mut self, meta: SnapshotMeta, data: &[u8]) -> Result<()> {
        let mut sink = self.snapshot_sink(&meta)?;
        sink.write_all(data)?;
        self.commit_snapshot_sink(meta, sink)
    }

    /// A sink the applier serializes the snapshot `meta` into; hand it back
    /// with [`RaftNode::commit_snapshot_sink`] once every byte is written.
    pub fn snapshot_sink(&mut self, meta: &SnapshotMeta) -> Result<Box<dyn SnapshotSink + Send>> {
        if self.halted.is_some() {
            return Err(Error::NotStarted);
        }
        self.store.snapshot_sink(meta)
    }

    /// Install a snapshot the applier wrote into `sink` and compact the log up
    /// to it. Same contract as [`RaftNode::commit_snapshot`]; the bytes are
    /// moved, not copied, when the store keeps snapshots on disk.
    pub fn commit_snapshot_sink(
        &mut self,
        meta: SnapshotMeta,
        sink: Box<dyn SnapshotSink + Send>,
    ) -> Result<()> {
        if self.halted.is_some() {
            return Err(Error::NotStarted);
        }
        if meta.index > self.last_applied || meta.index > self.store.last_index()? {
            return Err(Error::OutOfRange { index: meta.index });
        }
        let lsn = self.store.commit_snapshot_sink(meta, sink)?;
        self.wrote(lsn)
    }

    /// Hand committed, durable work to the applier and surface completed reads.
    /// Call after every `tick`/`step`/`apply_ack`/`notify_durable` round until `None`.
    ///
    /// Entries are emitted only up to `durable_index`: applying a buffered entry,
    /// crashing before its fsync, and re-applying it after recovery would execute
    /// a command twice. The node does not touch the state machine itself; the
    /// applier must report progress with [`RaftNode::apply_ack`], which is what
    /// makes reads and later batches eligible. Until that acknowledgement a
    /// batch is never handed out a second time, however often this is called.
    pub fn ready(&mut self) -> Option<Ready> {
        if self.halted.is_some() {
            return None;
        }
        let mut ready = Ready::default();

        if let Some((meta, reader)) = self.pending_restore.take() {
            ready.last_index = meta.index;
            self.emitted_to = meta.index;
            ready.ops.push(ApplyOp::RestoreSnapshot(meta, reader));
            self.surface_reads(&mut ready);
            ready.failed_reads.extend(self.failed_reads.drain(..));
            ready.fast_committed.append(&mut self.fast_committed_out);
            return Some(ready);
        }

        let limit = self.commit_index.min(self.durable_index);
        let before = self.last_applied;
        if self.last_applied < limit {
            let mut end = (self.last_applied + 256).min(limit);
            // Stop the batch at the earliest pending read so that the read is
            // surfaced with `last_applied == read_index` and observes exactly
            // the state at its index — never an entry committed after the
            // request. The read itself surfaces on the next call, before the
            // batch that continues past it.
            if let Some(rs) = self.read_states.front() {
                if rs.index > self.last_applied && rs.index < end {
                    end = rs.index;
                }
            }
            let from = (self.last_applied + 1)
                .max(self.emitted_to + 1)
                .max(self.store.first_index());
            if from <= end {
                match self.store.entries(from, end + 1, 256) {
                    Ok(entries) if !entries.is_empty() => {
                        // I1: the applier must see a contiguous, increasing run
                        // starting where it left off. A store that loses or
                        // reorders a record would otherwise make every replica
                        // apply a different history at the same index.
                        if !contiguous_run(from, &entries) {
                            self.halted = Some(Error::Invariant(format!(
                                "I1: store returned a non-contiguous run from {from}: {:?}",
                                entries.iter().map(|e| e.index).collect::<Vec<_>>()
                            )));
                            return None;
                        }
                        ready.last_index =
                            entries.last().map(|e| e.index).unwrap_or(self.last_applied);
                        self.emitted_to = ready.last_index;
                        // Fast ordering entries and session commands reach the
                        // applier as they are: it deduplicates by command id and
                        // applies the payload. Everything else non-Normal is
                        // internal.
                        ready.ops.extend(
                            entries
                                .into_iter()
                                .filter(|e| {
                                    matches!(
                                        e.entry_type,
                                        EntryType::Normal | EntryType::Fast | EntryType::Session
                                    )
                                })
                                .map(ApplyOp::Entry),
                        );
                    }
                    Ok(_) => {}
                    Err(e) => {
                        self.halted = Some(e);
                        return None;
                    }
                }
            }
        }

        self.surface_reads(&mut ready);
        ready.failed_reads.extend(self.failed_reads.drain(..));
        ready.fast_committed.append(&mut self.fast_committed_out);
        // A batch of only no-ops still has to be acknowledged, so an advanced
        // `last_index` counts as work even with no ops.
        if ready.last_index <= before
            && ready.ops.is_empty()
            && ready.read_states.is_empty()
            && ready.failed_reads.is_empty()
            && ready.fast_committed.is_empty()
        {
            None
        } else {
            Some(ready)
        }
    }

    /// The applier has processed every op of the batch ending at `index`.
    /// Reads whose read index is now applied surface from the next `ready()`.
    ///
    /// This is also where a leader reacts to applied configuration entries: it
    /// completes a joint transition whose `C_old,new` entry has been applied, and
    /// steps down once an applied configuration no longer lists it as a voter.
    pub fn apply_ack(&mut self, index: u64) {
        if self.halted.is_some() || index <= self.last_applied {
            return;
        }
        // I3: nothing may be applied that is not committed. The applier is
        // trusted with the index it reports, so this is the one place that
        // catches a host handing back an index beyond the commit point.
        if index > self.commit_index {
            self.halted = Some(Error::Invariant(format!(
                "I3: applied {index} beyond committed {}",
                self.commit_index
            )));
            return;
        }
        self.last_applied = index;
        if index >= self.emitted_to {
            self.emitted_to = index;
        }
        if let Err(e) = self.after_applied() {
            self.halted = Some(e);
        }
    }

    /// Appliers report a state machine failure here: a committed entry that the
    /// state machine rejected means the replica cannot make progress safely, so
    /// the node halts and the host decides (restart from snapshot, alert, …).
    pub fn halt(&mut self, err: Error) {
        if self.halted.is_none() {
            self.halted = Some(err);
        }
    }

    fn surface_reads(&mut self, ready: &mut Ready) {
        while let Some(rs) = self.read_states.front() {
            if rs.index <= self.last_applied {
                ready.read_states.push(*rs);
                self.read_states.pop_front();
            } else {
                break;
            }
        }
    }

    // ------------------------------------------------------------------
    // Durability
    // ------------------------------------------------------------------

    /// Outbound messages whose durability dependency is satisfied. Messages are
    /// returned in emission order; gated ones stay queued until `notify_durable`.
    pub fn take_messages(&mut self) -> Vec<Message> {
        self.flush_fast_accepts();
        let mut out = Vec::new();
        let mut i = 0;
        while i < self.outbox.len() {
            if self.outbox[i].0 <= self.durable_lsn {
                out.push(self.outbox.remove(i).unwrap().1);
            } else {
                i += 1;
            }
        }
        out
    }

    /// Host reports that every write with `lsn <= durable` is on stable storage.
    /// Releases gated messages and advances the apply watermark.
    pub fn notify_durable(&mut self, durable: Lsn) {
        if durable > self.durable_lsn {
            self.durable_lsn = durable;
        }
        while let Some((lsn, index)) = self.lsn_marks.front() {
            if *lsn > self.durable_lsn {
                break;
            }
            // Assign, not max: a truncation write lowers the durable last index.
            self.durable_index = *index;
            self.lsn_marks.pop_front();
        }
        // Fast proposals that had their quorum and only lacked our own durable
        // accept are complete now. One notification need not cover them all
        // (an older batch may have finished first): whatever still waits is
        // queued again, in order.
        if !self.fast_await_own.is_empty() {
            let ids: Vec<CommandId> = self.fast_await_own.drain(..).collect();
            for id in ids {
                if let Some(p) = self.fast_proposing.get_mut(&id) {
                    p.awaiting_own = false;
                }
                self.settle_fast_proposal(&id);
            }
        }
    }

    /// Lsn the host must `sync` to, or `None` when everything written is durable.
    pub fn pending_sync(&self) -> Option<Lsn> {
        (self.last_write_lsn > self.durable_lsn).then_some(self.last_write_lsn)
    }

    /// Group-commit point: fsync the store up to the latest write and release
    /// everything gated on it. Hosts that drive IO on another thread call
    /// `store().sync`/`notify_durable` themselves instead.
    pub fn persist(&mut self) -> Result<Option<Lsn>> {
        let Some(target) = self.pending_sync() else {
            return Ok(None);
        };
        self.store.sync(target)?;
        self.notify_durable(target);
        Ok(Some(target))
    }

    /// Number of messages waiting for durability (diagnostics / back-pressure).
    pub fn gated_messages(&self) -> usize {
        self.outbox
            .iter()
            .filter(|(lsn, _)| *lsn > self.durable_lsn)
            .count()
    }

    // ------------------------------------------------------------------
    // Internals
    // ------------------------------------------------------------------

    fn wrote(&mut self, lsn: Lsn) -> Result<()> {
        self.last_write_lsn = lsn;
        let last_index = self.store.last_index()?;
        self.lsn_marks.push_back((lsn, last_index));
        // Anything else about to be synced carries the pending resolve marks
        // with it, so they never cost an fsync of their own.
        self.flush_fast_resolve()?;
        Ok(())
    }

    fn send(&mut self, msg: Message) {
        let gate = if msg.requires_durability() {
            self.last_write_lsn
        } else {
            0
        };
        self.outbox.push_back((gate, msg));
    }

    fn reset_election_timeout(&mut self) {
        self.election_elapsed = 0;
        self.randomized_election_timeout = self
            .rng
            .gen_range(self.config.election_tick, 2 * self.config.election_tick);
    }

    fn persist_hard_state(&mut self) -> Result<()> {
        self.commit_dirty = false;
        self.commit_flush_elapsed = 0;
        let lsn = self.store.set_hard_state(HardState {
            term: self.term,
            vote: self.voted_for,
            commit: self.commit_index,
        })?;
        self.wrote(lsn)
    }

    /// `commit_index` is not needed for safety (a restart recomputes it from
    /// the log), so it is *not* worth an fsync of its own. Mark it dirty; the
    /// next real write — an append, a term/vote change — carries it in the
    /// same record stream and therefore the same fsync, and a slow periodic
    /// flush covers an idle leader.
    fn persist_commit(&mut self) -> Result<()> {
        self.commit_dirty = true;
        Ok(())
    }

    /// Piggyback a dirty commit index onto a write that is happening anyway.
    fn flush_commit_with_write(&mut self) -> Result<()> {
        if self.commit_dirty {
            self.persist_hard_state()?;
        }
        Ok(())
    }

    fn last_log_info(&mut self) -> Result<(u64, u64)> {
        let idx = self.store.last_index()?;
        let term = if idx == 0 {
            0
        } else {
            self.store.term(idx)?.unwrap_or(0)
        };
        Ok((idx, term))
    }

    /// Switch to `m` and refresh the cached replication targets.
    fn apply_membership(&mut self, m: Membership, index: u64) -> Result<()> {
        self.membership = m;
        self.membership_index = index;
        self.members = self.membership.members();
        self.voter_count = self.membership.all_voters().len();
        if self.role == Role::Leader {
            let next = self.store.last_index()? + 1;
            for i in 0..self.members.len() {
                let id = self.members[i];
                self.next_index.entry(id).or_insert(next);
                self.match_index.entry(id).or_insert(0);
                self.last_contact.entry(id).or_insert(0);
            }
            // A node that left the configuration is no longer replicated to.
            let members: HashSet<u64> = self.members.iter().copied().collect();
            self.next_index.retain(|k, _| members.contains(k));
            self.match_index.retain(|k, _| members.contains(k));
            self.sent_index.retain(|k, _| members.contains(k));
            self.snap_tx.retain(|k, _| members.contains(k));
            self.last_contact.retain(|k, _| members.contains(k));
            self.audit_next.retain(|k, _| members.contains(k));
            self.divergence_probe.retain(|k, _| members.contains(k));
        }
        Ok(())
    }

    /// Recompute the effective configuration from the store. Called when a
    /// truncation cuts into the configuration the node was using: an
    /// uncommitted config entry may have just been removed, and the node must
    /// fall back to the newest configuration still in its log. The uncommitted
    /// fast ordering entries are recomputed the same way.
    fn rescan_membership(&mut self) -> Result<()> {
        let snapshot_meta = self.store.snapshot_meta();
        let snapshot_index = snapshot_meta.as_ref().map(|m| m.index).unwrap_or(0);
        let mut membership = snapshot_meta
            .as_ref()
            .map(|m| m.membership.clone())
            .unwrap_or_else(|| {
                Membership::new(self.config.peers.clone(), self.config.learners.clone())
            });
        let mut membership_index = snapshot_index;
        let mut fast_ordered = HashMap::new();
        let last = self.store.last_index()?;
        let mut lo = self.store.first_index().max(snapshot_index + 1);
        while lo <= last {
            let batch = self.store.entries(lo, last + 1, 4096)?;
            let Some(tail) = batch.last() else {
                break;
            };
            for e in &batch {
                match e.entry_type {
                    EntryType::Config => {
                        membership = Membership::decode(&e.data)?;
                        membership_index = e.index;
                    }
                    EntryType::Fast if e.index + FAST_DEDUP_WINDOW > self.commit_index => {
                        if let Some((id, _)) = e.fast_parts() {
                            fast_ordered.insert(id, e.index);
                        }
                    }
                    _ => {}
                }
            }
            lo = tail.index + 1;
        }
        self.fast_ordered = fast_ordered;
        self.apply_membership(membership, membership_index)
    }

    /// A leader inside a joint configuration whose `C_old,new` entry has been
    /// applied — hence committed — completes the transition by appending the
    /// plain `C_new` entry. Also runs when a node becomes leader, because a
    /// restarted leader inherits the joint state without proposing it itself.
    fn maybe_complete_joint(&mut self) -> Result<()> {
        if self.role != Role::Leader
            || !self.membership.is_joint()
            || self.membership_index > self.last_applied
        {
            return Ok(());
        }
        let target = self.membership.to_single();
        let index = self.store.last_index()? + 1;
        let entry = Entry::config(index, self.term, &target);
        let lsn = self.store.truncate_and_append(index, vec![entry])?;
        self.wrote(lsn)?;
        self.match_index.insert(self.id, index);
        self.apply_membership(target, index)?;
        self.pending_conf = Some(index);
        if self.is_singleton() {
            self.maybe_commit()?;
        }
        self.broadcast_append(false)
    }

    /// Leader bookkeeping that keys on the applied index.
    fn after_applied(&mut self) -> Result<()> {
        if self.pending_conf.is_some() && self.pending_conf.unwrap() <= self.last_applied {
            self.pending_conf = None;
        }
        if self.role != Role::Leader {
            return Ok(());
        }
        self.maybe_complete_joint()?;
        // A leader that an applied configuration removes steps down; until then
        // it keeps serving, which is what makes removing a leader safe.
        if self.membership_index <= self.last_applied && !self.membership.is_voter(self.id) {
            return self.become_follower(self.term);
        }
        Ok(())
    }

    fn tick_inner(&mut self) -> Result<()> {
        self.tick += 1;
        // A commit index that nothing has carried yet is flushed lazily: a
        // restart that misses it only re-applies a few entries from the log.
        if self.commit_dirty {
            self.commit_flush_elapsed += 1;
            if self.commit_flush_elapsed >= COMMIT_FLUSH_TICKS {
                self.persist_hard_state()?;
            }
        }
        if !self.fast_resolve_pending.is_empty() {
            self.fast_resolve_elapsed += 1;
            if self.fast_resolve_elapsed >= FAST_RESOLVE_TICKS {
                self.flush_fast_resolve()?;
            }
        }
        match self.role {
            Role::Leader => {
                self.heartbeat_elapsed += 1;
                if self.heartbeat_elapsed >= self.config.heartbeat_tick {
                    self.heartbeat_elapsed = 0;
                    // A heartbeat is also the retransmission path: anything
                    // the transport dropped is sent again in full here. Fast
                    // records accepted since the last flush ride along as
                    // ordering entries, so they never wait for a client.
                    self.flush_fast_order()?;
                    self.broadcast_append(true)?;
                }
                self.last_contact.insert(self.id, self.tick);
                // Leadership transfer: give up when the window closed, tell the
                // target to campaign once it has caught up.
                if self
                    .transfer
                    .as_ref()
                    .is_some_and(|t| self.tick >= t.deadline)
                {
                    self.transfer = None;
                } else {
                    self.advance_transfer()?;
                }
                self.quorum_check_elapsed += 1;
                if self.config.check_quorum
                    && self.quorum_check_elapsed >= self.config.election_tick
                {
                    self.quorum_check_elapsed = 0;
                    self.check_quorum()?;
                }
                // Anti-entropy: once per election timeout, hash one window of
                // one follower's acknowledged prefix and compare.
                if self.config.entropy_audit && self.tick % self.config.election_tick as u64 == 0 {
                    self.entropy_audit()?;
                }
            }
            Role::Follower | Role::Candidate | Role::PreCandidate => {
                self.election_elapsed += 1;
                if self.election_elapsed >= self.randomized_election_timeout {
                    self.campaign()?;
                }
            }
        }
        Ok(())
    }

    /// A leader that has not heard from a quorum within the liveness window
    /// steps down: it may have been partitioned away, and continuing to answer
    /// reads would serve stale state from a minority.
    fn check_quorum(&mut self) -> Result<()> {
        let now = self.tick;
        let window = (self.config.election_tick * QUIROM_WINDOW) as u64;
        let live = self
            .membership
            .quorum_of(|id| self.last_contact_contains_live(id, now, window));
        if !live {
            return self.become_follower(self.term);
        }
        Ok(())
    }

    /// Chunk holding `index` (entries start at 1, so chunk 0 is `1..=1024`).
    fn chunk_of(index: u64) -> u64 {
        index.saturating_sub(1) / HASH_CHUNK
    }

    /// First index of chunk `c`.
    fn chunk_start(c: u64) -> u64 {
        c * HASH_CHUNK + 1
    }

    /// Hash `count` chunks of this node's log from `first_chunk`, stopping at
    /// the log's bounds (a chunk the snapshot partly covers cannot be compared
    /// and ends the window). Two CRC32C passes offset by one byte make a 64-bit
    /// digest that is stable across binaries — unlike `DefaultHasher`.
    fn chunk_hashes(&mut self, first_chunk: u64, count: u64) -> Result<Vec<u64>> {
        let last = self.store.last_index()?;
        let first = self.store.first_index();
        let mut out = Vec::with_capacity(count as usize);
        let mut buf: Vec<u8> = Vec::with_capacity(256 << 10);
        for c in first_chunk..first_chunk + count {
            let lo = Self::chunk_start(c);
            let hi = Self::chunk_start(c + 1);
            // Only whole chunks are comparable: a peer may hold more of a
            // chunk that our log ends inside, and the snapshot may cover the
            // start of the first one.
            if lo < first || hi - 1 > last {
                break;
            }
            buf.clear();
            let mut at = lo;
            while at < hi {
                let batch = self.store.entries(at, hi, HASH_CHUNK as usize)?;
                if batch.is_empty() {
                    break;
                }
                for e in &batch {
                    buf.extend_from_slice(&e.index.to_le_bytes());
                    buf.extend_from_slice(&e.term.to_le_bytes());
                    buf.push(match e.entry_type {
                        EntryType::Normal => 0,
                        EntryType::Noop => 1,
                        EntryType::Config => 2,
                        EntryType::Fast => 3,
                        EntryType::Session => 4,
                    });
                    buf.extend_from_slice(&(e.data.len() as u32).to_le_bytes());
                    buf.extend_from_slice(&e.data);
                }
                at = batch.last().map(|e| e.index + 1).unwrap_or(at);
            }
            let lo_crc = crate::crc32c::crc32c(&buf) as u64;
            let hi_crc = if buf.len() > 1 {
                crate::crc32c::crc32c(&buf[1..]) as u64
            } else {
                lo_crc
            };
            out.push(lo_crc | (hi_crc << 32));
        }
        Ok(out)
    }

    /// Audit one member per election timeout, round robin: hash the next
    /// window of chunks that lies entirely below what the member has
    /// acknowledged and ask the member for its own hashes of that range.
    fn entropy_audit(&mut self) -> Result<()> {
        let peers: Vec<u64> = self
            .members
            .iter()
            .copied()
            .filter(|m| *m != self.id)
            .collect();
        if peers.is_empty() {
            return Ok(());
        }
        let peer = peers[self.audit_turn % peers.len()];
        self.audit_turn = self.audit_turn.wrapping_add(1);
        let Some(match_idx) = self.match_index.get(&peer).copied() else {
            return Ok(());
        };
        // Chunks fully covered by the member's acknowledgement.
        let limit = Self::chunk_of(match_idx);
        let first_chunk = Self::chunk_of(self.store.first_index());
        let first = self.audit_next.get(&peer).copied().unwrap_or(first_chunk);
        if first >= limit {
            // Caught up: wrap around so the prefix is re-verified continuously.
            self.audit_next.insert(peer, first_chunk);
            return Ok(());
        }
        let count = AUDIT_CHUNKS.min(limit - first);
        let hashes = self.chunk_hashes(first, count)?;
        if hashes.is_empty() {
            self.audit_next.insert(peer, first_chunk);
            return Ok(());
        }
        self.audit_next.insert(peer, first + hashes.len() as u64);
        self.send(Message::HashProbe {
            term: self.term,
            from: self.id,
            to: peer,
            first_chunk: first,
            hashes,
        });
        Ok(())
    }

    /// A follower rejected an `AppendEntries` far behind where we thought its
    /// log was: rather than back one term per round trip, hash a window of
    /// chunks below the conflict and let the probe jump to the divergence.
    ///
    /// Multi-round (§49): a window that fully matches while the *same* conflict
    /// keeps rejecting means the divergence is below the window, so the next
    /// round shifts backward and doubles the stride (capped at
    /// [`PROBE_MAX_CHUNKS`]). A deep fork costs O(log) rounds instead of one per
    /// term. When the window reaches the start of the log, the follower's
    /// history diverges below what we still hold: rebuild it from the snapshot
    /// (or replay the whole log when nothing is compacted).
    fn probe_divergence(&mut self, to: u64, conflict_index: u64) -> Result<()> {
        let log_first = Self::chunk_of(self.store.first_index());
        let end_chunk = Self::chunk_of(conflict_index);
        let (first, end, stride) = match self.divergence_probe.get(&to).copied() {
            // Same conflict again: the window below it matched, so look further
            // down, twice as wide.
            Some(st) if st.conflict == conflict_index => {
                let stride = (st.stride * 2).min(PROBE_MAX_CHUNKS);
                let end = st.first;
                let first = end.saturating_sub(stride).max(log_first);
                (first, end, stride)
            }
            _ => {
                let stride = HASH_PROBE_CHUNKS;
                let first = end_chunk.saturating_sub(stride).max(log_first);
                (first, end_chunk, stride)
            }
        };
        if first >= end {
            // Nothing left to probe below the conflict. Drop to the snapshot (or
            // the whole log): `next < first_index` is what send_append reads as
            // "needs a snapshot".
            self.divergence_probe.remove(&to);
            let next = self.store.first_index().saturating_sub(1).max(1);
            self.next_index.insert(to, next);
            self.sent_index.insert(to, next - 1);
            return self.send_append(to);
        }
        let hashes = self.chunk_hashes(first, end - first)?;
        if hashes.is_empty() {
            self.divergence_probe.remove(&to);
            return self.send_append(to);
        }
        self.divergence_probe.insert(
            to,
            ProbeState {
                conflict: conflict_index,
                first,
                stride,
            },
        );
        self.send(Message::HashProbe {
            term: self.term,
            from: self.id,
            to,
            first_chunk: first,
            hashes,
        });
        Ok(())
    }

    /// Leader side: compare a follower's hashes with ours and act on the first
    /// chunk that differs. Below the follower's acknowledgement a difference is
    /// a committed-prefix divergence — the follower is rebuilt from snapshot
    /// (or halted by its own cut-below-commit check); above it, the next
    /// `AppendEntries` simply starts at the divergent chunk.
    fn handle_hash_probe(&mut self, msg: Message) -> Result<()> {
        match msg {
            Message::HashProbe {
                term,
                from,
                first_chunk,
                hashes,
                ..
            } => {
                if term < self.term {
                    return Ok(());
                }
                let mine = self.chunk_hashes(first_chunk, hashes.len() as u64)?;
                self.send(Message::HashProbeResp {
                    term: self.term,
                    from: self.id,
                    to: from,
                    first_chunk,
                    hashes: mine,
                });
                Ok(())
            }
            Message::HashProbeResp {
                term,
                from,
                first_chunk,
                hashes,
                ..
            } => {
                if term != self.term || self.role != Role::Leader {
                    return Ok(());
                }
                // A divergence probe's window is at least HASH_PROBE_CHUNKS wide;
                // the periodic audit's is at most AUDIT_CHUNKS. The length tells
                // the two apart when their first chunk coincides.
                let probe_ctx = self
                    .divergence_probe
                    .get(&from)
                    .copied()
                    .filter(|st| st.first == first_chunk && hashes.len() as u64 > AUDIT_CHUNKS);
                let mine = self.chunk_hashes(first_chunk, hashes.len() as u64)?;
                let Some(pos) = (0..mine.len().min(hashes.len())).find(|&i| mine[i] != hashes[i])
                else {
                    // Everything the follower has in this range agrees. If it
                    // is still behind, resume ordinary replication from where
                    // its log ends.
                    if (hashes.len() as u64) < mine.len() as u64 {
                        self.divergence_probe.remove(&from);
                        let resume = Self::chunk_start(first_chunk + hashes.len() as u64);
                        let next = self.next_index.get(&from).copied().unwrap_or(1);
                        if resume < next {
                            self.sent_index.insert(from, resume - 1);
                            self.next_index.insert(from, resume);
                            return self.send_append(from);
                        }
                    }
                    if probe_ctx.is_some() {
                        // The window below the conflict fully matches: try the
                        // append at the conflict now instead of waiting for a
                        // heartbeat. If it rejects with the same conflict again,
                        // the next probe expands backward (§49).
                        return self.send_append(from);
                    }
                    return Ok(());
                };
                self.divergence_probe.remove(&from);
                let divergent = Self::chunk_start(first_chunk + pos as u64);
                let committed_through = self
                    .match_index
                    .get(&from)
                    .copied()
                    .unwrap_or(0)
                    .min(self.commit_index);
                if divergent + HASH_CHUNK - 1 <= committed_through {
                    // Same-term divergence below what the follower acked: not
                    // repairable through the log. Stop the replica before it
                    // can ever lead with that history, and stop counting it.
                    self.entropy_divergences += 1;
                    self.send(Message::Halt {
                        term: self.term,
                        from: self.id,
                        to: from,
                        chunk: first_chunk + pos as u64,
                    });
                    self.next_index.insert(from, 0);
                    self.match_index.insert(from, 0);
                    return Ok(());
                }
                let next = divergent.max(self.store.first_index()).max(1);
                self.sent_index.insert(from, next - 1);
                self.next_index.insert(from, next);
                self.send_append(from)
            }
            _ => Ok(()),
        }
    }

    /// A quarantined member (`next_index == 0`) is sent nothing until an
    /// operator restores it; see `handle_hash_probe`.
    fn quarantined(&self, peer: u64) -> bool {
        self.next_index.get(&peer) == Some(&0)
    }

    fn last_contact_contains_live(&self, id: &u64, now: u64, window: u64) -> bool {
        self.last_contact
            .get(id)
            .is_some_and(|t| now.saturating_sub(*t) <= window)
    }

    fn step_inner(&mut self, msg: Message) -> Result<()> {
        match &msg {
            // A pre-vote probe carries a future term, and a granted pre-vote
            // echoes it. Honoring either would let a partitioned server disrupt
            // a healthy leader — exactly what pre-vote exists to prevent — so
            // neither ever advances our term.
            Message::PreVote { .. } => {}
            // A *rejected* pre-vote carries the responder's own term: if that is
            // ahead, the cluster has moved on and we follow it.
            Message::PreVoteResp {
                rejected: true,
                term,
                ..
            } if *term > self.term => self.become_follower(*term)?,
            Message::PreVoteResp { .. } => {}
            m if m.term() > self.term => self.become_follower(m.term())?,
            _ => {}
        }
        match msg {
            Message::RequestVote {
                term,
                from,
                last_log_index,
                last_log_term,
                ..
            } => {
                if term < self.term {
                    self.send(Message::RequestVoteResp {
                        term: self.term,
                        from: self.id,
                        to: from,
                        rejected: true,
                        pending_fast: Vec::new(),
                    });
                    return Ok(());
                }
                self.handle_request_vote(from, last_log_index, last_log_term)
            }
            Message::RequestVoteResp {
                term,
                from,
                rejected,
                pending_fast,
                ..
            } => {
                if term != self.term || self.role != Role::Candidate {
                    return Ok(());
                }
                if !rejected {
                    self.votes.insert(from);
                    // The voter's unresolved records travel with its vote: a
                    // winning candidate holds every fast-committed command a
                    // majority could have accepted before it serves anything.
                    self.fast_vote_records.extend(pending_fast);
                    if self.has_election_quorum() {
                        self.become_leader()?;
                    }
                }
                Ok(())
            }
            Message::PreVote {
                term,
                from,
                last_log_index,
                last_log_term,
                ..
            } => self.handle_pre_vote(from, term, last_log_index, last_log_term),
            Message::PreVoteResp {
                term,
                from,
                rejected,
                ..
            } => {
                if self.role != Role::PreCandidate || term != self.term + 1 {
                    return Ok(());
                }
                if !rejected {
                    self.votes.insert(from);
                    if self.has_election_quorum() {
                        self.start_campaign()?;
                    }
                }
                Ok(())
            }
            Message::AppendEntries {
                term,
                from,
                prev_log_index,
                prev_log_term,
                entries,
                commit,
                ..
            } => {
                if term < self.term {
                    self.send(Message::AppendEntriesResp {
                        term: self.term,
                        from: self.id,
                        to: from,
                        rejected: true,
                        match_index: 0,
                        conflict_index: 0,
                        pending_fast: Vec::new(),
                    });
                    return Ok(());
                }
                self.handle_append_entries(from, prev_log_index, prev_log_term, entries, commit)
            }
            Message::AppendEntriesResp {
                term,
                from,
                rejected,
                match_index,
                conflict_index,
                pending_fast,
                ..
            } => {
                if term != self.term || self.role != Role::Leader {
                    return Ok(());
                }
                // Records the follower holds that we never accepted: order them
                // so its reads stop waiting on them. Already-ordered ones are
                // skipped inside; committed ones are re-ordered on purpose.
                if !pending_fast.is_empty() {
                    let queued = self.queue_fast_records(pending_fast);
                    if queued {
                        self.flush_fast_order()?;
                    }
                }
                self.handle_append_entries_resp(from, rejected, match_index, conflict_index)
            }
            Message::SnapshotChunk {
                term,
                from,
                meta,
                offset,
                total,
                data,
                ..
            } => {
                if term < self.term {
                    self.send(Message::InstallSnapshotResp {
                        term: self.term,
                        from: self.id,
                        to: from,
                        last_index: self.commit_index,
                    });
                    return Ok(());
                }
                self.handle_snapshot_chunk(from, meta, offset, total, data)
            }
            Message::SnapshotChunkAck {
                term, from, offset, ..
            } => {
                if term != self.term || self.role != Role::Leader {
                    return Ok(());
                }
                self.last_contact.insert(from, self.tick);
                self.record_read_ack(from);
                if let Some(t) = self.snap_tx.get(&from) {
                    let (acked, sent) = (t.acked, t.sent);
                    let len = self.store.snapshot_len()?;
                    if offset > len {
                        // Impossible acknowledgement: ignore it.
                        return Ok(());
                    }
                    if offset < acked {
                        // Stale: this acknowledgement was overtaken by one we
                        // already acted on. A follower that really did restart
                        // keeps reporting it, which the stall timer notices.
                        let t = self.snap_tx.get_mut(&from).expect("present");
                        t.last_ack = offset;
                        t.low_streak += 1;
                    } else if offset > acked {
                        let t = self.snap_tx.get_mut(&from).expect("present");
                        if let Some(probe) = t.probe_tick.take() {
                            // A clean round trip through this follower: four of
                            // them is the fuse, and it replaces any backoff.
                            let sample = self.tick.saturating_sub(probe).max(1);
                            t.rto = (4 * sample).max(2 * self.config.heartbeat_tick as u64);
                        }
                        t.acked = offset;
                        t.last_ack = offset;
                        t.progress_tick = self.tick;
                        t.rexmit = None;
                        t.low_streak = 0;
                    } else if acked < len
                        && sent - acked <= self.config.snapshot_chunk_bytes as u64
                        && self.snap_tx.get(&from).expect("present").rexmit != Some(acked)
                    {
                        // No progress, and the chunk it is waiting for is the
                        // only thing outstanding: it (or its acknowledgement)
                        // was lost, so send it again — once. With more of the
                        // window still in flight the prefix may yet advance
                        // (chunks can overtake each other), and re-sending on
                        // every duplicate ack would turn a slow receiver into a
                        // storm; the stall timer covers the rest.
                        self.send_chunk_at(from, acked, len)?;
                        let t = self.snap_tx.get_mut(&from).expect("present");
                        t.rexmit = Some(acked);
                        // Karn: a retransmitted chunk's acknowledgement says
                        // nothing about the round trip, so it must not feed the
                        // fuse — otherwise every loss inflates the next one.
                        t.probe_tick = None;
                    }
                    if self.snap_tx.get(&from).expect("present").acked < len {
                        return self.pump_snapshot(from);
                    }
                    // Complete: the follower is installing; its
                    // `InstallSnapshotResp` advances its match index.
                }
                Ok(())
            }
            Message::InstallSnapshotResp {
                term,
                from,
                last_index,
                ..
            } => {
                if term != self.term || self.role != Role::Leader {
                    return Ok(());
                }
                self.snap_tx.remove(&from);
                self.last_contact.insert(from, self.tick);
                self.record_read_ack(from);
                let prev = self.match_index.get(&from).copied().unwrap_or(0);
                if last_index > prev {
                    self.match_index.insert(from, last_index);
                    self.next_index.insert(from, last_index + 1);
                    self.maybe_commit()?;
                }
                if self.next_index.get(&from).copied().unwrap_or(1) <= self.store.last_index()? {
                    self.send_append(from)?;
                }
                Ok(())
            }
            Message::ReadIndex {
                term,
                from,
                request_id,
                ..
            } => {
                // A follower wants a read index. Only a leader whose term is
                // current may answer; anything else fails the read so the
                // client retries on the real leader.
                if term != self.term || self.role != Role::Leader {
                    self.send(Message::ReadIndexResp {
                        term: self.term,
                        from: self.id,
                        to: from,
                        request_id,
                        index: 0,
                    });
                    return Ok(());
                }
                self.flush_fast_order()?;
                let floor = self.read_floor();
                if self.lease_valid() {
                    self.send(Message::ReadIndexResp {
                        term: self.term,
                        from: self.id,
                        to: from,
                        request_id,
                        index: self.read_anchor().max(floor),
                    });
                } else {
                    if !self.config.lease_read {
                        self.read_acks.clear();
                        self.read_acks.insert(self.id);
                    }
                    self.read_pending_remote
                        .push_back((from, request_id, floor));
                    self.broadcast_append(false)?;
                }
                Ok(())
            }
            Message::ReadIndexResp {
                request_id, index, ..
            } => {
                // The request that carried this answer may have stood for a
                // whole batch of reads; they all share its anchor.
                let ids = self.forwarded.remove(&request_id);
                match ids {
                    Some(ids) if index == 0 => self.failed_reads.extend(ids),
                    Some(ids) => {
                        for id in ids {
                            self.read_states.push_back(ReadState {
                                index,
                                request_id: id,
                            });
                        }
                    }
                    None => {
                        if index == 0 {
                            self.failed_reads.push_back(request_id);
                        } else {
                            self.read_states.push_back(ReadState { index, request_id });
                        }
                    }
                }
                Ok(())
            }
            Message::HashProbe { .. } | Message::HashProbeResp { .. } => {
                self.handle_hash_probe(msg)
            }
            Message::Halt { term, chunk, .. } => {
                // The leader found this replica's acknowledged history
                // disagreeing with its own. Nothing can repair that in place.
                if term >= self.term {
                    self.halted = Some(Error::Storage(format!(
                        "leader reports log divergence at chunk {chunk} below the acknowledged index; restore this replica"
                    )));
                }
                Ok(())
            }
            Message::TransferLeader {
                term, from, target, ..
            } => {
                // Only the leader we know of our own term speaks for this
                // leadership: a stale leader's transfer is void (a newer term
                // already made us a follower above), and a same-term message
                // from anyone else — everyone holds the current term — proves
                // nothing. A follower that has not heard from the leader yet
                // needs no window: its timer alone lets the target's pre-vote
                // through.
                if self.role == Role::Leader || term != self.term || self.leader_id != Some(from) {
                    return Ok(());
                }
                self.reset_election_timeout();
                self.transfer_window =
                    Some((from, target, self.tick + self.config.election_tick as u64));
                if target == self.id && self.is_current_voter(self.id) {
                    // Phase 2: the leader saw us acknowledge its whole log.
                    return self.pre_vote();
                }
                Ok(())
            }
            Message::FastAccept {
                term, from, recs, ..
            } => {
                if term < self.term || !self.config.fast_mode {
                    // Behind the times, or Fast Mode off cluster-wide: refuse
                    // rather than let the proposer count an accept we cannot
                    // vouch for later.
                    self.send(Message::FastAcceptResp {
                        term: self.term,
                        from: self.id,
                        to: from,
                        ids: recs.iter().map(|r| r.id).collect(),
                        accepted: false,
                    });
                    return Ok(());
                }
                if self.role == Role::Leader {
                    // The leader's accept is also its promise to order the
                    // commands; the response waits for that write so the
                    // proposer's fast quorum rests on a durable ordering.
                    let ids = recs.iter().map(|r| r.id).collect();
                    for rec in &recs {
                        self.accept_fast(rec)?;
                    }
                    self.queue_fast_records(recs);
                    self.fast_accept_resps.push_back((from, ids));
                } else {
                    let mut ids = Vec::with_capacity(recs.len());
                    for rec in &recs {
                        self.accept_fast(rec)?;
                        ids.push(rec.id);
                    }
                    self.send(Message::FastAcceptResp {
                        term: self.term,
                        from: self.id,
                        to: from,
                        ids,
                        accepted: true,
                    });
                }
                Ok(())
            }
            Message::FastAcceptResp {
                from,
                ids,
                accepted,
                ..
            } => {
                if !accepted {
                    return Ok(());
                }
                for id in ids {
                    if let Some(p) = self.fast_proposing.get_mut(&id) {
                        p.acks.insert(from);
                        if self.leader_id == Some(from) {
                            p.leader_acked = true;
                        }
                    }
                    self.settle_fast_proposal(&id);
                }
                Ok(())
            }
            // Cross-node migration forwards (§50.8) are intercepted by the
            // runtime before `step`; the Raft node never orders them. Ignore
            // any that reach here rather than treat them as consensus traffic.
            Message::MigrationForward { .. }
            | Message::MigrationForwardAck { .. }
            | Message::MigrationRead { .. }
            | Message::MigrationReadAck { .. } => Ok(()),
        }
    }

    /// Count a response towards the quorum that renews the lease and makes
    /// this term's reads valid.
    fn record_read_ack(&mut self, from: u64) {
        self.read_acks.insert(from);
        if !self.membership.has_quorum(&self.read_acks) {
            return;
        }
        self.lease_until = self.tick + self.lease_ticks();
        // Count the next quorum from scratch: the lease is only re-extended
        // when a quorum has acknowledged since the *previous* extension.
        self.read_acks.clear();
        self.read_acks.insert(self.id);
        let anchor = self.read_anchor();
        while let Some((request_id, floor)) = self.read_pending.pop_front() {
            self.read_states.push_back(ReadState {
                index: anchor.max(floor),
                request_id,
            });
        }
        while let Some((to, request_id, floor)) = self.read_pending_remote.pop_front() {
            self.send(Message::ReadIndexResp {
                term: self.term,
                from: self.id,
                to,
                request_id,
                index: anchor.max(floor),
            });
        }
    }

    /// Lease length in ticks: the followers' minimum election timeout, less
    /// one tick of slack for clock drift between nodes.
    fn lease_ticks(&self) -> u64 {
        self.config.election_tick.saturating_sub(1) as u64
    }

    /// A message from the leader proves it is alive and that this node's
    /// election timer just restarted; for `lease_ticks()` from now no
    /// majority can form without us, so the leader cannot have been replaced.
    fn renew_follower_lease(&mut self) {
        self.f_lease_until = self.tick + self.lease_ticks();
    }

    /// A follower's log is about to be cut below what it already committed:
    /// two leaders disagree on committed history, which Raft forbids. Stop
    /// rather than silently apply a second version of the same index.
    fn fail_if_cut_below_commit(&mut self, from: u64) -> Result<()> {
        if from <= self.commit_index && self.commit_index > 0 {
            return Err(Error::Storage(format!(
                "leader would truncate committed prefix: cut at {from}, committed through {}",
                self.commit_index
            )));
        }
        Ok(())
    }

    fn become_follower(&mut self, term: u64) -> Result<()> {
        if self.role == Role::Leader {
            self.leadership_lost += 1;
        }
        if term > self.term {
            self.term = term;
            self.voted_for = None;
            self.persist_hard_state()?;
        }
        self.role = Role::Follower;
        self.leader_id = None;
        self.leader_noop_index = None;
        self.pending_conf = None;
        self.transfer = None;
        self.votes.clear();
        self.snap_tx.clear();
        self.divergence_probe.clear();
        // Fast accepts we promised but never ordered: the records are durable
        // here and will reach the next leader with our vote, so answer the
        // proposers; the ordering itself is no longer ours to do.
        self.release_fast_accept_resps();
        self.fast_pending_order.clear();
        self.fast_queued.clear();
        // The read floor belonged to the leadership that set it.
        self.fast_floor = 0;
        self.lease_until = 0;
        self.read_acks.clear();
        self.drop_leader_context();
        // Reads that were waiting for this leadership fail fast so the client
        // can retry elsewhere instead of waiting out its timeout.
        self.failed_reads
            .extend(self.read_pending.drain(..).map(|(id, _)| id));
        self.read_pending_remote.clear();
        self.reset_election_timeout();
        Ok(())
    }

    /// Everything tied to "the leader I know" is void: the follower lease,
    /// reads we asked that leader to anchor, and any snapshot of his still in
    /// pieces. His answer will either never come or describe a leadership that
    /// no longer exists.
    fn drop_leader_context(&mut self) {
        self.f_lease_until = 0;
        self.recv_snap = None;
        self.transfer_window = None;
        for (_, ids) in self.forwarded.drain() {
            self.failed_reads.extend(ids);
        }
    }

    fn campaign(&mut self) -> Result<()> {
        // Only a voter of the *current* configuration may campaign. Inside a
        // joint configuration a `C_old`-only member is on its way out: it must
        // still vote (C_old's quorum needs it) but it never needs to win, and
        // letting it campaign would let a removed server that never saw `C_new`
        // keep disrupting the cluster with pre-votes it cannot win.
        if !self.is_current_voter(self.id) {
            self.reset_election_timeout();
            return Ok(());
        }
        if self.config.pre_vote {
            self.pre_vote()
        } else {
            self.start_campaign()
        }
    }

    /// Voter in the configuration the cluster is moving to (`C_new`).
    fn is_current_voter(&self, id: u64) -> bool {
        contains(&self.membership.voters, id)
    }

    /// Pre-election: ask the cluster whether it would elect this node, without
    /// changing term or vote. Only a granted majority leads to a real campaign,
    /// so a server that has been partitioned off never inflates its term.
    fn pre_vote(&mut self) -> Result<()> {
        if self.is_singleton() {
            return self.start_campaign();
        }
        self.elections_started += 1;
        self.role = Role::PreCandidate;
        self.leader_id = None;
        self.pending_conf = None;
        self.votes.clear();
        self.votes.insert(self.id);
        // Timed out: the leader we knew is gone as far as we can tell. A
        // pre-vote changes no term and no leader, though, so a snapshot still
        // arriving from him is worth keeping — throwing it away would restart
        // a multi-megabyte transfer every time a chunk goes missing. A real
        // campaign (or a chunk from another leader) drops it.
        let partial = self.recv_snap.take();
        self.drop_leader_context();
        self.recv_snap = partial;
        self.reset_election_timeout();
        let (last_log_index, last_log_term) = self.last_log_info()?;
        let mut i = 0;
        while i < self.members.len() {
            let peer = self.members[i];
            i += 1;
            if peer == self.id || !self.membership.is_voter(peer) {
                continue;
            }
            self.send(Message::PreVote {
                term: self.term + 1,
                from: self.id,
                to: peer,
                last_log_index,
                last_log_term,
            });
        }
        Ok(())
    }

    fn start_campaign(&mut self) -> Result<()> {
        if self.role != Role::PreCandidate {
            // A granted pre-vote already counted this round.
            self.elections_started += 1;
        }
        self.term += 1;
        self.role = Role::Candidate;
        self.voted_for = Some(self.id);
        self.leader_id = None;
        self.pending_conf = None;
        self.votes.clear();
        self.votes.insert(self.id);
        self.fast_vote_records.clear();
        self.drop_leader_context();
        self.reset_election_timeout();
        self.persist_hard_state()?;

        if self.is_singleton() {
            return self.become_leader();
        }

        let (last_log_index, last_log_term) = self.last_log_info()?;
        let mut i = 0;
        while i < self.members.len() {
            let peer = self.members[i];
            i += 1;
            if peer == self.id || !self.membership.is_voter(peer) {
                continue;
            }
            self.send(Message::RequestVote {
                term: self.term,
                from: self.id,
                to: peer,
                last_log_index,
                last_log_term,
            });
        }
        Ok(())
    }

    fn has_election_quorum(&self) -> bool {
        self.membership.has_quorum(&self.votes)
    }

    fn become_leader(&mut self) -> Result<()> {
        // I4: a leader must hold its own vote in this term, and must not be
        // installed twice. Cheap, always on: the election path is the one place
        // where a mistake here would put two leaders in one term.
        if self.role == Role::Leader {
            return Err(Error::Invariant(format!(
                "I4: already leader in term {}",
                self.term
            )));
        }
        if self.voted_for != Some(self.id) {
            return Err(Error::Invariant(format!(
                "I4: becoming leader in term {} with vote {:?}",
                self.term, self.voted_for
            )));
        }
        if !self.membership.is_voter(self.id) {
            return Err(Error::Invariant(format!(
                "I4: node {} is not a voter of its own configuration",
                self.id
            )));
        }
        self.role = Role::Leader;
        self.leadership_gained += 1;
        self.leader_id = Some(self.id);
        self.f_lease_until = 0;
        self.recv_snap = None;
        self.snap_tx.clear();
        self.transfer = None;
        self.transfer_window = None;
        self.heartbeat_elapsed = 0;
        self.quorum_check_elapsed = 0;
        self.last_contact.clear();
        self.last_contact.insert(self.id, self.tick);

        let next = self.store.last_index()? + 1;
        self.next_index.clear();
        self.match_index.clear();
        self.sent_index.clear();
        self.audit_next.clear();
        self.audit_turn = 0;
        self.divergence_probe.clear();
        for i in 0..self.members.len() {
            let peer = self.members[i];
            self.next_index.insert(peer, next);
            self.match_index.insert(peer, 0);
            self.last_contact.entry(peer).or_insert(0);
        }
        self.match_index.insert(self.id, next);

        // No-op entry: lets this leader commit entries from earlier terms and
        // gives ReadIndex a current-term commit point to anchor on.
        let noop = Entry::noop(next, self.term);
        let lsn = self.store.truncate_and_append(next, vec![noop])?;
        self.wrote(lsn)?;
        self.leader_noop_index = Some(next);

        self.lease_until = 0;
        self.read_acks.clear();
        self.read_acks.insert(self.id);
        self.read_pending_remote.clear();
        // Fast Mode recovery: everything this node still holds unresolved plus
        // everything the voters reported with their votes — a majority, which
        // intersects every fast quorum — becomes ordering entries right after
        // the no-op, before this leader serves a single request. Records whose
        // ordering entry is already in our uncommitted tail are skipped.
        self.fast_leader_seen = None;
        let mut recovered: Vec<FastRecord> = self
            .fast_unresolved
            .values()
            .map(|u| u.rec.clone())
            .collect();
        recovered.append(&mut self.fast_vote_records);
        // One order for the whole recovery, not HashMap iteration order: the
        // order these become ordering entries is the order every replica
        // applies them in, so it has to be reproducible from the same inputs.
        recovered.sort_by_key(|r| (r.id.client, r.id.seq));
        self.queue_fast_records(recovered);
        self.flush_fast_order()?;
        if self.is_singleton() {
            self.commit_index = next;
            self.flush_commit_with_write()?;
            self.resolve_fast()?;
        }
        self.broadcast_append(false)?;
        // A restarted leader may inherit a joint configuration whose entry is
        // already applied; finish the transition it never proposed.
        self.maybe_complete_joint()
    }

    fn handle_request_vote(
        &mut self,
        from: u64,
        last_log_index: u64,
        last_log_term: u64,
    ) -> Result<()> {
        let (my_last_index, my_last_term) = self.last_log_info()?;
        let log_ok = last_log_term > my_last_term
            || (last_log_term == my_last_term && last_log_index >= my_last_index);
        let can_vote = self.voted_for.is_none() || self.voted_for == Some(from);
        // Only voters vote, and only for voters: a learner or a removed server
        // must not influence an election.
        let member_ok = self.membership.is_voter(self.id) && self.membership.is_voter(from);
        let granted = log_ok && can_vote && member_ok;
        if granted {
            self.voted_for = Some(from);
            self.persist_hard_state()?;
            self.reset_election_timeout();
        }
        // Unresolved fast records go with a granted vote (the candidate that
        // wins will order them); a rejected vote carries nothing.
        let pending_fast = if granted {
            // A vote must be complete: the candidate gets one chance to
            // collect what this replica holds.
            let mut recs: Vec<FastRecord> = self
                .fast_unresolved
                .values()
                .map(|u| u.rec.clone())
                .collect();
            recs.sort_by_key(|r| (r.id.client, r.id.seq));
            recs
        } else {
            Vec::new()
        };
        self.send(Message::RequestVoteResp {
            term: self.term,
            from: self.id,
            to: from,
            rejected: !granted,
            pending_fast,
        });
        Ok(())
    }

    /// Grant a pre-vote only when the candidate could actually win a real
    /// election *and* an election is warranted: its log is up to date, both
    /// parties are voters, and we have not heard from a leader — or voted —
    /// within an election timeout. Nothing durable changes on either side.
    ///
    /// The timer, not `leader_id`, is the warrant. A follower that just voted
    /// has `leader_id == None` until the winner's first `AppendEntries`
    /// arrives; granting on that gap lets a stale pre-vote (whose log check
    /// predates the new leader's entries) depose a healthy leader and then
    /// fail its own election, leaving the cluster leaderless for a full cycle.
    ///
    /// The one exception is a leadership transfer the leader itself announced:
    /// a follower grants the named target inside the window although it hears
    /// from the leader, and the leader consents once it has announced the
    /// target (a two-node cluster needs that consent for a quorum). The log
    /// check still applies to everyone.
    fn handle_pre_vote(
        &mut self,
        from: u64,
        term: u64,
        last_log_index: u64,
        last_log_term: u64,
    ) -> Result<()> {
        let (my_last_index, my_last_term) = self.last_log_info()?;
        let log_ok = last_log_term > my_last_term
            || (last_log_term == my_last_term && last_log_index >= my_last_index);
        if self
            .transfer_window
            .is_some_and(|(_, _, deadline)| self.tick >= deadline)
        {
            self.transfer_window = None;
        }
        let no_leader_recently =
            self.role != Role::Leader && self.election_elapsed >= self.config.election_tick;
        let window_grants = match self.transfer_window {
            Some((leader, target, deadline)) => {
                self.role == Role::Follower
                    && self.leader_id == Some(leader)
                    && from == target
                    && self.tick < deadline
            }
            None => false,
        };
        let leader_consents = self.role == Role::Leader
            && self
                .transfer
                .as_ref()
                .is_some_and(|t| t.announced && t.to == from);
        let member_ok = self.membership.is_voter(self.id) && self.membership.is_voter(from);
        let granted =
            log_ok && member_ok && (no_leader_recently || window_grants || leader_consents);
        self.send(Message::PreVoteResp {
            term: if granted { term } else { self.term },
            from: self.id,
            to: from,
            rejected: !granted,
        });
        Ok(())
    }

    fn handle_append_entries(
        &mut self,
        from: u64,
        prev_log_index: u64,
        prev_log_term: u64,
        entries: Vec<Entry>,
        commit: u64,
    ) -> Result<()> {
        // Caller guarantees msg.term >= self.term, so `from` is the leader.
        if self.role != Role::Follower {
            self.role = Role::Follower;
            self.votes.clear();
            self.pending_conf = None;
        }
        self.leader_id = Some(from);
        self.reset_election_timeout();
        self.renew_follower_lease();
        // A new leader has not seen our in-flight fast proposals unless it was
        // among their acceptors; tell it, so its accept can complete our quorum.
        if self.fast_leader_seen != Some(from) {
            self.fast_leader_seen = Some(from);
            let recs: Vec<FastRecord> = self
                .fast_proposing
                .values()
                .map(|p| p.rec.clone())
                .collect();
            if !recs.is_empty() {
                self.send(Message::FastAccept {
                    term: self.term,
                    from: self.id,
                    to: from,
                    recs,
                });
            }
        }

        let last = self.store.last_index()?;
        let n_entries = entries.len() as u64;

        // Log consistency check.
        if prev_log_index > last {
            self.send(Message::AppendEntriesResp {
                term: self.term,
                from: self.id,
                to: from,
                rejected: true,
                match_index: 0,
                conflict_index: last + 1,
                pending_fast: Vec::new(),
            });
            return Ok(());
        }
        if prev_log_index > 0 {
            let my_term = self.store.term(prev_log_index)?;
            if my_term != Some(prev_log_term) {
                let my_term = my_term.unwrap_or(0);
                let conflict_index = self.first_index_of_term(prev_log_index, my_term)?;
                self.send(Message::AppendEntriesResp {
                    term: self.term,
                    from: self.id,
                    to: from,
                    rejected: true,
                    match_index: 0,
                    conflict_index,
                    pending_fast: Vec::new(),
                });
                return Ok(());
            }
        }

        // Append: skip entries that already match, truncate from the first conflict.
        let mut conflict_from: Option<u64> = None;
        if !entries.is_empty() {
            for e in &entries {
                if e.index <= last && self.store.term(e.index)? == Some(e.term) {
                    continue;
                }
                conflict_from = Some(e.index);
                break;
            }
        }
        if let Some(from_idx) = conflict_from {
            self.fail_if_cut_below_commit(from_idx)?;
            let skip = (from_idx - entries[0].index) as usize;
            let fresh: Vec<Entry> = entries.into_iter().skip(skip).collect();
            // Config entries that are about to be appended take effect with them.
            let mut configs: Vec<(u64, Membership)> = Vec::new();
            let mut fasts: Vec<(CommandId, u64)> = Vec::new();
            for e in &fresh {
                if e.entry_type == EntryType::Config {
                    configs.push((e.index, Membership::decode(&e.data)?));
                } else if e.entry_type == EntryType::Fast {
                    if let Some((id, _)) = e.fast_parts() {
                        fasts.push((id, e.index));
                    }
                }
            }
            let lsn = self.store.truncate_and_append(from_idx, fresh)?;
            self.wrote(lsn)?;
            // Ordering entries that were cut away are no longer in our log;
            // their records go back to "accepted, not ordered".
            self.fast_ordered.retain(|_, i| *i < from_idx);
            // The cut may have removed the config entry we were relying on.
            if from_idx <= self.membership_index {
                self.rescan_membership()?;
            }
            for (index, m) in configs {
                self.apply_membership(m, index)?;
            }
            for (id, index) in fasts {
                self.fast_ordered.insert(id, index);
            }
        }

        // Commit up to what this node actually holds (paper: min(leaderCommit, last new entry);
        // for heartbeats there is no new entry, so use the local last index).
        let last_after = self.store.last_index()?;
        let new_commit = commit.min(last_after);
        if new_commit > self.commit_index {
            self.commit_index = new_commit;
            // Ride along with an append that is already in the buffer (same
            // fsync); a bare heartbeat leaves the commit index dirty for the
            // periodic flush rather than paying an fsync per heartbeat.
            if conflict_from.is_some() {
                self.flush_commit_with_write()?;
            } else {
                self.persist_commit()?;
            }
            self.resolve_fast()?;
        }

        let match_index = if n_entries == 0 {
            prev_log_index
        } else {
            prev_log_index + n_entries
        };
        // Only records that have lingered ride on a response: under load a
        // replica holds hundreds of unresolved records whose ordering entries
        // are still in flight, and attaching all of them to every response
        // would cost the leader more than ordering them did. A record the
        // leader never saw (lost `FastAccept`) is reported once it is
        // `FAST_REPORT_DELAY_TICKS` old — liveness for this replica's reads,
        // at no steady-state cost.
        let mut pending_fast: Vec<FastRecord> = self
            .fast_unresolved
            .values()
            .filter(|u| self.tick.saturating_sub(u.since) >= FAST_REPORT_DELAY_TICKS)
            .map(|u| u.rec.clone())
            .collect();
        pending_fast.sort_by_key(|r| (r.id.client, r.id.seq));
        self.send(Message::AppendEntriesResp {
            term: self.term,
            from: self.id,
            to: from,
            rejected: false,
            match_index,
            conflict_index: 0,
            pending_fast,
        });
        Ok(())
    }

    fn first_index_of_term(&mut self, index: u64, term: u64) -> Result<u64> {
        let first = self.store.first_index();
        let mut i = index;
        while i > first {
            if self.store.term(i - 1)? != Some(term) {
                break;
            }
            i -= 1;
        }
        Ok(i)
    }

    fn handle_append_entries_resp(
        &mut self,
        from: u64,
        rejected: bool,
        match_index: u64,
        conflict_index: u64,
    ) -> Result<()> {
        // Any response with our term proves the responder is alive, which is
        // what both ReadIndex and CheckQuorum need.
        self.last_contact.insert(from, self.tick);
        self.record_read_ack(from);

        if rejected {
            let before = self.next_index.get(&from).copied().unwrap_or(1);
            let fallback = before.saturating_sub(1).max(1);
            let next = if conflict_index > 0 {
                conflict_index
            } else {
                fallback
            };
            self.next_index.insert(from, next);
            // What we thought was in flight is not there: resend from `next`.
            self.sent_index.insert(from, next - 1);
            // A gap of many chunks means many terms of backtracking one round
            // trip each; one hash probe finds the divergence directly. A repeat
            // of the same conflict after a matching window probes too: that is
            // the multi-round backward expansion (§49).
            let repeat = self
                .divergence_probe
                .get(&from)
                .is_some_and(|st| st.conflict == conflict_index);
            if self.config.entropy_audit
                && conflict_index > 0
                && (repeat || before.saturating_sub(conflict_index) > 4 * HASH_CHUNK)
            {
                return self.probe_divergence(from, conflict_index);
            }
            return self.send_append(from);
        }

        let prev_match = self.match_index.get(&from).copied().unwrap_or(0);
        if match_index > prev_match {
            self.match_index.insert(from, match_index);
            self.next_index.insert(from, match_index + 1);
            // The conflict a probe was chasing is acknowledged past: done.
            if self
                .divergence_probe
                .get(&from)
                .is_some_and(|st| match_index >= st.conflict)
            {
                self.divergence_probe.remove(&from);
            }
            self.maybe_commit()?;
            // Keep pipelining only on an *advancing* acknowledgment. A response
            // to a duplicate AppendEntries (the follower appended nothing) is
            // released without waiting for its fsync, so it reaches us before
            // the ack that advanced match; re-sending on it would amplify into
            // a storm — each re-send yields another immediate response.
            if self.next_index.get(&from).copied().unwrap_or(1) <= self.store.last_index()? {
                self.send_append(from)?;
            }
        }
        Ok(())
    }

    /// One slice of the leader's snapshot. Slices arrive in order on a healthy
    /// link (the leader keeps a window of them in flight), so reassembly is an
    /// append; anything out of order — a duplicate after a lost ack, a gap
    /// after a lost chunk, a slice of a snapshot we already committed — is
    /// answered with where we actually are, which lets the leader resend from
    /// the right offset or give up on a stale transfer.
    fn handle_snapshot_chunk(
        &mut self,
        from: u64,
        meta: SnapshotMeta,
        offset: u64,
        total: u64,
        data: std::sync::Arc<[u8]>,
    ) -> Result<()> {
        if self.role != Role::Follower {
            self.role = Role::Follower;
            self.votes.clear();
            self.pending_conf = None;
        }
        self.leader_id = Some(from);
        self.reset_election_timeout();
        self.renew_follower_lease();
        self.snap_chunks_recv += 1;
        if offset
            .checked_add(data.len() as u64)
            .map_or(true, |end| end > total)
        {
            return Err(Error::Protocol(format!(
                "snapshot chunk {offset}+{} exceeds its total {total}",
                data.len()
            )));
        }

        if meta.index <= self.commit_index {
            // Stale snapshot: everything it covers is already committed here.
            self.recv_snap = None;
            self.send(Message::InstallSnapshotResp {
                term: self.term,
                from: self.id,
                to: from,
                last_index: self.commit_index,
            });
            return Ok(());
        }

        let fresh = !matches!(
            self.recv_snap.as_ref(),
            Some(r) if r.from == from && r.meta.index == meta.index && r.total == total
        );
        if fresh {
            // A new transfer (first chunk, or the leader restarted with a
            // newer snapshot): whatever was half-received is discarded. The
            // bytes go straight into the store's sink, so a corrupt `total`
            // costs nothing here; the limit is a sanity bound on disk, not
            // the memory reservation it used to be.
            if total as usize > SNAPSHOT_MAX_BYTES {
                return Err(Error::Protocol(format!(
                    "snapshot of {total} bytes exceeds the {SNAPSHOT_MAX_BYTES} byte limit"
                )));
            }
            let sink = self.store.snapshot_sink(&meta)?;
            self.recv_snap = Some(RecvSnapshot {
                from,
                meta: meta.clone(),
                total,
                have: 0,
                sink,
                ahead: BTreeMap::new(),
                ahead_bytes: 0,
            });
        }
        let window_bytes = (self.config.snapshot_chunk_bytes as u64)
            .saturating_mul(self.config.snapshot_window as u64);
        // With W chunks in flight at most W-1 can overtake the prefix; W = 1
        // is stop-and-wait and buffers nothing.
        let max_ahead = self.config.snapshot_window.saturating_sub(1);
        let recv = self.recv_snap.as_mut().expect("just ensured");
        if offset == recv.have {
            recv.sink.write_all(&data)?;
            recv.have += data.len() as u64;
            // Whatever overtook this chunk now continues the prefix.
            while let Some(next) = recv.ahead.remove(&recv.have) {
                recv.sink.write_all(&next)?;
                recv.have += next.len() as u64;
                recv.ahead_bytes -= next.len() as u64;
            }
        } else if offset > recv.have
            && offset - recv.have < window_bytes
            && recv.ahead.len() < max_ahead
            && recv.ahead_bytes + data.len() as u64 <= window_bytes
        {
            let len = data.len() as u64;
            if recv.ahead.insert(offset, data).is_none() {
                recv.ahead_bytes += len;
            }
        }
        // Otherwise: a duplicate of what we already hold, or a chunk beyond
        // what we are willing to buffer. Either way the answer is the prefix
        // we actually have, which is what the leader retransmits from.
        let have = recv.have;
        if have == recv.total {
            // Persist first; the response is gated on this Lsn. The applier
            // restores the snapshot from `ready()` before anything else — if
            // the node crashes before the sync, recovery starts from the
            // previous durable snapshot and replays, so the restore is either
            // repeated consistently or never observed. `last_applied` only
            // moves when the applier acknowledges the restore, so no read can
            // observe pre-restore state.
            let done = self.recv_snap.take().expect("present");
            match self.install_snapshot(from, done.meta, done.sink) {
                Err(Error::ChecksumMismatch) => {
                    // The image does not match the checksum the leader sent
                    // with it. Nothing was installed; ask for the whole thing
                    // again, and stop if it keeps arriving damaged.
                    self.snap_bad_images += 1;
                    if self.snap_bad_images >= SNAPSHOT_BAD_IMAGE_LIMIT {
                        return Err(Error::ChecksumMismatch);
                    }
                    self.send(Message::SnapshotChunkAck {
                        term: self.term,
                        from: self.id,
                        to: from,
                        offset: 0,
                    });
                    return Ok(());
                }
                other => {
                    self.snap_bad_images = 0;
                    return other;
                }
            }
        }
        self.send(Message::SnapshotChunkAck {
            term: self.term,
            from: self.id,
            to: from,
            offset: have,
        });
        Ok(())
    }

    fn install_snapshot(
        &mut self,
        from: u64,
        meta: SnapshotMeta,
        sink: Box<dyn SnapshotSink + Send>,
    ) -> Result<()> {
        let lsn = self.store.commit_snapshot_sink(meta.clone(), sink)?;
        self.wrote(lsn)?;
        self.commit_index = meta.index;
        // The applier streams the snapshot back out of the store.
        let reader = self.store.snapshot_reader()?;
        self.pending_restore = Some((meta.clone(), reader));
        self.flush_commit_with_write()?;
        // Ordering entries the snapshot covers are committed by construction:
        // their records are resolved before the rescan forgets the entries.
        self.resolve_fast()?;
        // The snapshot carries the configuration as of its index; entries the
        // node still holds beyond it may carry newer ones, which stay in effect.
        self.rescan_membership()?;
        self.send(Message::InstallSnapshotResp {
            term: self.term,
            from: self.id,
            to: from,
            last_index: meta.index,
        });
        Ok(())
    }

    // ------------------------------------------------------------------
    // Fast Mode
    // ------------------------------------------------------------------

    /// Propose a command through Fast Mode on this node, leader or follower.
    /// Returns as soon as the command is in this node's durable fast log and
    /// on its way to every member; it surfaces in [`Ready::fast_committed`]
    /// once a majority including the leader has accepted it. A retry of an id
    /// already in flight re-sends the accepts; a retry of an ordered command
    /// is answered at once.
    pub fn propose_fast(&mut self, client: u64, seq: u64, data: Vec<u8>) -> Result<CommandId> {
        if self.halted.is_some() {
            return Err(Error::NotStarted);
        }
        if !self.config.fast_mode {
            return Err(Error::InvalidConfig("fast_mode is disabled".into()));
        }
        if self.role == Role::Leader {
            if let Some(to) = self.transfer_target() {
                return Err(Error::NotLeader {
                    leader_hint: Some(to),
                });
            }
        }
        let id = CommandId { client, seq };
        if let Some(&index) = self.fast_ordered.get(&id) {
            // Retried while its ordering entry is in our log: a leader has
            // ordered it, so by default the client is answered at once. With
            // strong ordering the answer waits for that entry to commit, like
            // every other fast answer.
            if self.config.fast_order_before_ack && index > self.commit_index {
                self.fast_wait_order.insert(id);
            } else {
                self.fast_committed_out.push(id);
            }
            return Ok(id);
        }
        if let Some(p) = self.fast_proposing.get(&id) {
            let rec = p.rec.clone();
            self.send_fast_accepts(&rec);
            return Ok(id);
        }
        let rec = FastRecord {
            id,
            term: self.term,
            data,
        };
        let own_lsn = self.accept_fast(&rec)?;
        let mut proposal = FastProposal {
            rec: rec.clone(),
            acks: HashSet::new(),
            leader_acked: false,
            own_lsn,
            awaiting_own: false,
        };
        proposal.acks.insert(self.id);
        if self.role == Role::Leader {
            proposal.leader_acked = true;
            self.queue_fast_records(vec![rec.clone()]);
        }
        self.fast_proposing.insert(id, proposal);
        self.send_fast_accepts(&rec);
        if self.is_singleton() {
            self.settle_fast_proposal(&id);
        }
        Ok(id)
    }

    /// Proposer: queue an accept for broadcast; `take_messages` sends one
    /// `FastAccept` per peer carrying everything queued since.
    fn send_fast_accepts(&mut self, rec: &FastRecord) {
        self.fast_accept_out.push(rec.clone());
    }

    fn flush_fast_accepts(&mut self) {
        if self.fast_accept_out.is_empty() {
            return;
        }
        let recs = std::mem::take(&mut self.fast_accept_out);
        let mut i = 0;
        while i < self.members.len() {
            let peer = self.members[i];
            i += 1;
            if peer == self.id {
                continue;
            }
            self.send(Message::FastAccept {
                term: self.term,
                from: self.id,
                to: peer,
                recs: recs.clone(),
            });
        }
    }

    /// Record an accepted command durably. Idempotent: a record we already
    /// hold, or whose ordering entry is already in our log, needs no write.
    /// Returns the lsn written, or 0 when there was nothing to write.
    fn accept_fast(&mut self, rec: &FastRecord) -> Result<Lsn> {
        if self.fast_unresolved.contains_key(&rec.id) || self.fast_ordered.contains_key(&rec.id) {
            return Ok(0);
        }
        let lsn = self.store.fast_append(rec)?;
        self.wrote(lsn)?;
        self.fast_unresolved.insert(
            rec.id,
            Unresolved {
                rec: rec.clone(),
                since: self.tick,
            },
        );
        self.fast_accepts_made += 1;
        Ok(lsn)
    }

    /// Leader: queue records for the next ordering flush, skipping ids whose
    /// ordering entry is already in the uncommitted tail of our log. Returns
    /// whether anything new was queued.
    fn queue_fast_records(&mut self, records: Vec<FastRecord>) -> bool {
        let mut queued = false;
        for rec in records {
            if self.fast_ordered.contains_key(&rec.id) || self.fast_queued.contains(&rec.id) {
                continue;
            }
            self.fast_queued.insert(rec.id);
            self.fast_pending_order.push_back(rec);
            queued = true;
        }
        queued
    }

    /// Leader: write every queued record into the Raft log as ordering
    /// entries — one write, in arrival order — and release the accepts that
    /// were waiting for exactly that write. Called before the leader appends
    /// a client proposal, anchors a read, or sends a heartbeat, so nothing it
    /// does can be observed ahead of a command already acknowledged somewhere.
    pub fn flush_fast_order(&mut self) -> Result<()> {
        if self.role != Role::Leader || self.fast_pending_order.is_empty() {
            self.release_fast_accept_resps();
            return Ok(());
        }
        let records: Vec<FastRecord> = self.fast_pending_order.drain(..).collect();
        self.fast_queued.clear();
        let from = self.store.last_index()? + 1;
        let entries: Vec<Entry> = records
            .iter()
            .enumerate()
            .map(|(i, r)| Entry::fast(from + i as u64, self.term, r))
            .collect();
        let last = from + entries.len() as u64 - 1;
        let lsn = self.store.truncate_and_append(from, entries)?;
        self.wrote(lsn)?;
        for (i, r) in records.iter().enumerate() {
            self.fast_ordered.insert(r.id, from + i as u64);
        }
        self.match_index.insert(self.id, last);
        self.fast_floor = self.fast_floor.max(last);
        self.release_fast_accept_resps();
        if self.is_singleton() {
            self.maybe_commit()?;
        }
        self.broadcast_append(false)
    }

    fn release_fast_accept_resps(&mut self) {
        if self.fast_accept_resps.is_empty() {
            return;
        }
        let resps: Vec<(u64, Vec<CommandId>)> = self.fast_accept_resps.drain(..).collect();
        // One response per peer for the whole flush, peers in id order so a
        // run is reproducible (the simulator delivers in emission order).
        let mut by_peer: BTreeMap<u64, Vec<CommandId>> = BTreeMap::new();
        for (to, ids) in resps {
            by_peer.entry(to).or_default().extend(ids);
        }
        for (to, ids) in by_peer {
            self.send(Message::FastAcceptResp {
                term: self.term,
                from: self.id,
                to,
                ids,
                accepted: true,
            });
        }
    }

    /// Proposer: the command is committed once a majority of the configuration
    /// accepted it *and* the leader did — the leader's accept is what
    /// guarantees it is known to whoever orders the log before any client is
    /// told the command committed.
    fn settle_fast_proposal(&mut self, id: &CommandId) {
        let committed = self
            .fast_proposing
            .get(id)
            .is_some_and(|p| p.leader_acked && self.membership.has_quorum(&p.acks));
        if committed {
            self.finish_fast_proposal(id);
        }
    }

    /// Proposer: the command is committed (fast quorum, or its ordering entry
    /// committed here). The client is answered once our own accept is durable
    /// too, so that every copy that made up the quorum survives a restart.
    ///
    /// With `fast_order_before_ack` the quorum alone is not enough: the command
    /// moves to `fast_wait_order` and is answered by [`RaftNode::resolve_fast`]
    /// when its ordering entry has committed here — the entry is then on a
    /// majority durably, and every replica will apply it at the same position.
    fn finish_fast_proposal(&mut self, id: &CommandId) {
        let Some(p) = self.fast_proposing.get(id) else {
            return;
        };
        if self.durable_lsn < p.own_lsn {
            if !p.awaiting_own {
                self.fast_proposing.get_mut(id).unwrap().awaiting_own = true;
                self.fast_await_own.push_back(*id);
            }
            return;
        }
        if self.config.fast_order_before_ack && !self.fast_order_committed(id) {
            self.fast_proposing.remove(id);
            self.fast_wait_order.insert(*id);
            return;
        }
        // I2 / F2: an answer needs a justification. Either a fast quorum that
        // includes the current term's leader, or the command's ordering entry
        // committed here — a Raft commit, which is stronger. The second case is
        // not limited to `fast_order_before_ack`: a new leader also orders and
        // commits proposals it took over from a deposed proposer.
        let quorum = p.leader_acked && self.membership.has_quorum(&p.acks);
        let ordered = self
            .fast_ordered
            .get(id)
            .is_some_and(|i| *i <= self.commit_index);
        let acks = p.acks.clone();
        self.fast_proposing.remove(id);
        if !quorum && !ordered {
            self.halted = Some(Error::Invariant(format!(
                "I2: fast answer for {id:?} with neither a leader-backed quorum (acks {acks:?}) nor a committed ordering entry"
            )));
            return;
        }
        self.fast_committed_out.push(*id);
    }

    /// Strong ordering: has the ordering entry of `id` committed here? A
    /// record we hold unresolved commits with its entry; a record we do not
    /// hold unresolved was either never accepted here or has already resolved
    /// — in both cases its entry, if any, is not ahead of the commit index.
    fn fast_order_committed(&self, id: &CommandId) -> bool {
        match self.fast_ordered.get(id) {
            Some(i) => *i <= self.commit_index,
            None => !self.fast_unresolved.contains_key(id),
        }
    }

    /// Every fast ordering entry at or below `commit_index` is now resolved:
    /// drop its record from the unresolved mirror (durably, so a restart does
    /// not resurrect it), and complete any proposal of ours it settles. The
    /// entry itself stays remembered for [`FAST_DEDUP_WINDOW`] entries so a
    /// replica still reporting the record is recognised, not re-ordered.
    fn resolve_fast(&mut self) -> Result<()> {
        if self.fast_ordered.is_empty() {
            return Ok(());
        }
        let ids: Vec<CommandId> = self
            .fast_ordered
            .iter()
            .filter(|(_, i)| **i <= self.commit_index)
            .map(|(id, _)| *id)
            .collect();
        if ids.is_empty() {
            return Ok(());
        }
        for id in ids {
            if self.fast_unresolved.remove(&id).is_some() {
                self.fast_resolve_pending.push(id);
            }
            if self.fast_proposing.contains_key(&id) {
                self.finish_fast_proposal(&id);
            }
            if self.fast_wait_order.remove(&id) {
                self.fast_committed_out.push(id);
            }
        }
        if self.fast_resolve_pending.len() >= FAST_RESOLVE_WRITE_BATCH {
            self.flush_fast_resolve()?;
        }
        self.fast_ordered
            .retain(|_, i| *i + FAST_DEDUP_WINDOW > self.commit_index);
        Ok(())
    }

    /// Write the pending resolve marks to the store. Joined to whatever other
    /// write is going on (see [`RaftNode::wrote`]); on its own it means the
    /// batch threshold or the tick deadline was reached.
    fn flush_fast_resolve(&mut self) -> Result<()> {
        if self.fast_resolve_pending.is_empty() {
            return Ok(());
        }
        let ids = std::mem::take(&mut self.fast_resolve_pending);
        self.fast_resolve_elapsed = 0;
        let lsn = self.store.fast_resolve(&ids)?;
        if lsn > 0 {
            // `wrote` re-enters this function, which is now a no-op: the
            // pending list was taken above.
            self.wrote(lsn)?;
        }
        Ok(())
    }

    /// The host gives up waiting on a fast proposal (client timeout). The
    /// record stays accepted everywhere it reached; if it was committed it
    /// will be ordered and applied regardless, which is the at-least-once
    /// contract.
    pub fn fast_abort(&mut self, id: CommandId) {
        self.fast_proposing.remove(&id);
        self.fast_wait_order.remove(&id);
    }

    /// Index of the ordering entry of `id` in our log while it is uncommitted.
    pub fn fast_index_of(&self, id: CommandId) -> Option<u64> {
        self.fast_ordered
            .get(&id)
            .copied()
            .filter(|i| *i > self.commit_index)
    }

    /// In flight as a fast proposal of this node's client, including one whose
    /// quorum is complete and whose answer waits for its ordering entry to
    /// commit (`fast_order_before_ack`).
    pub fn fast_is_pending(&self, id: CommandId) -> bool {
        self.fast_proposing.contains_key(&id) || self.fast_wait_order.contains(&id)
    }

    /// Fast records accepted here whose ordering entry has not committed here.
    pub fn fast_unresolved_count(&self) -> usize {
        self.fast_unresolved.len()
    }

    /// Leader: records accepted or reported and waiting to be written as
    /// ordering entries. A host drains inbound work before flushing, so this
    /// is how it knows when the backlog is worth ordering ahead of more input.
    pub fn fast_pending_order_len(&self) -> usize {
        self.fast_pending_order.len()
    }

    /// `(accepts written to the fast log, apply-layer duplicates skipped)`.
    pub fn fast_stats(&self) -> (u64, u64) {
        (self.fast_accepts_made, self.fast_duplicates)
    }

    /// Record that the applier skipped a duplicate fast command. The runtime's
    /// applier owns the session table; this keeps the node's diagnostics honest.
    pub fn note_fast_duplicate(&mut self) {
        self.fast_duplicates += 1;
    }

    fn maybe_commit(&mut self) -> Result<bool> {
        let quorum_match = self
            .membership
            .quorum_index(&self.match_index, &mut self.quorum_scratch);
        // Only entries from the current term are committed by counting; earlier
        // terms are committed indirectly (Raft §5.4.2).
        if quorum_match > self.commit_index && self.store.term(quorum_match)? == Some(self.term) {
            self.commit_index = quorum_match;
            self.persist_commit()?;
            self.resolve_fast()?;
            // Tell everyone the commit index moved. Entries deliberately stay
            // out: a follower whose previous batch is still in flight would
            // otherwise receive that batch again. Entry flow continues on the
            // advancing-ack path in `handle_append_entries_resp`.
            self.broadcast_commit()?;
            return Ok(true);
        }
        Ok(false)
    }

    /// Send to every member. `full` retransmits each member's whole
    /// unacknowledged window (heartbeat); otherwise only what is new since
    /// the last send (proposal broadcast).
    fn broadcast_append(&mut self, full: bool) -> Result<()> {
        let mut i = 0;
        while i < self.members.len() {
            let peer = self.members[i];
            i += 1;
            if peer == self.id {
                continue;
            }
            if full {
                self.sent_index.insert(peer, 0);
            }
            self.send_append(peer)?;
        }
        Ok(())
    }

    /// Commit-index notification only; still a valid consistency probe for a
    /// follower whose `next_index` fell below the leader's log.
    fn broadcast_commit(&mut self) -> Result<()> {
        let mut i = 0;
        while i < self.members.len() {
            let peer = self.members[i];
            i += 1;
            if peer == self.id {
                continue;
            }
            if self.quarantined(peer) {
                continue;
            }
            let next = self
                .next_index
                .get(&peer)
                .copied()
                .unwrap_or(1)
                .clamp(1, self.store.last_index()? + 1);
            if next < self.store.first_index() {
                self.send_snapshot(peer)?;
                continue;
            }
            let prev_log_index = next - 1;
            let prev_log_term = if prev_log_index == 0 {
                0
            } else {
                self.store.term(prev_log_index)?.unwrap_or(0)
            };
            // Never tell a follower to commit past what it has acknowledged.
            let commit = self
                .commit_index
                .min(self.match_index.get(&peer).copied().unwrap_or(0));
            self.send(Message::AppendEntries {
                term: self.term,
                from: self.id,
                to: peer,
                prev_log_index,
                prev_log_term,
                entries: Vec::new(),
                commit,
            });
        }
        Ok(())
    }

    fn send_append(&mut self, to: u64) -> Result<()> {
        if self.quarantined(to) {
            return Ok(());
        }
        let last = self.store.last_index()?;
        let next = self
            .next_index
            .get(&to)
            .copied()
            .unwrap_or(1)
            .clamp(1, last + 1);
        if next < self.store.first_index() {
            // The follower needs entries the leader has already compacted.
            return self.send_snapshot(to);
        }
        // Continue after what this peer already has in flight — but never
        // before `next`. The consistency check on `prev` makes this safe: if
        // the earlier message was lost, the follower rejects and we back off
        // to a full send from `next`.
        let sent = self.sent_index.get(&to).copied().unwrap_or(0);
        let (prev_log_index, lo) = if sent >= next && sent <= last {
            (sent, sent + 1)
        } else {
            (next - 1, next)
        };
        let prev_log_term = if prev_log_index == 0 {
            0
        } else {
            self.store.term(prev_log_index)?.unwrap_or(0)
        };
        let entries = if lo <= last {
            self.store
                .entries(lo, last + 1, self.config.max_entries_per_msg)?
        } else {
            Vec::new()
        };
        self.sent_index
            .insert(to, prev_log_index + entries.len() as u64);
        // Without entries the follower applies `min(commit, its own last index)`
        // — correct only for a log it has *confirmed* matches ours. Clamp to its
        // acknowledged match so a divergent, unacknowledged suffix is never
        // committed by a bare notification. With entries, the follower's own
        // `min(commit, last new entry)` rule bounds it.
        let commit = if entries.is_empty() {
            self.commit_index
                .min(self.match_index.get(&to).copied().unwrap_or(0))
        } else {
            self.commit_index
        };
        self.send(Message::AppendEntries {
            term: self.term,
            from: self.id,
            to,
            prev_log_index,
            prev_log_term,
            entries,
            commit,
        });
        Ok(())
    }

    /// Follower needs entries we no longer have: start (or resume) a chunked
    /// snapshot transfer. Re-entered on every heartbeat and proposal broadcast
    /// while a transfer is in flight; the same snapshot keeps its window and a
    /// newer one restarts. A window that has not been acknowledged for its
    /// retransmission timeout has stalled: the chunk at the confirmed offset
    /// goes again on its own, because the follower buffers what overtakes it
    /// and its next acknowledgement refills the window by itself.
    fn send_snapshot(&mut self, to: u64) -> Result<()> {
        let Some(meta) = self.store.snapshot_meta() else {
            return Err(Error::Storage(
                "follower needs a snapshot but the leader has none".into(),
            ));
        };
        let resume = matches!(self.snap_tx.get(&to), Some(t) if t.meta.index == meta.index);
        if !resume {
            // Only the meta is kept; every chunk is read from the store when
            // it is sent, so a group serving its snapshot costs no memory.
            self.snap_tx.insert(
                to,
                SnapTransfer {
                    meta,
                    acked: 0,
                    sent: 0,
                    progress_tick: self.tick,
                    last_ack: 0,
                    probe_tick: None,
                    rto: 2 * self.config.heartbeat_tick as u64,
                    rexmit: None,
                    low_streak: 0,
                },
            );
        } else {
            let stalled = self
                .snap_tx
                .get(&to)
                .is_some_and(|t| self.tick.saturating_sub(t.progress_tick) >= t.rto);
            if stalled {
                let len = self.store.snapshot_len()?;
                // Resend from the confirmed prefix. Only a follower that keeps
                // reporting less than that has really lost ground (it
                // restarted); a single low acknowledgement was merely overtaken
                // on the wire and must not undo progress.
                let t = self.snap_tx.get(&to).expect("present");
                let start = if t.low_streak >= 2 {
                    t.last_ack.min(t.acked)
                } else {
                    t.acked
                }
                .min(len);
                if start < len {
                    let t = self.snap_tx.get_mut(&to).expect("present");
                    t.acked = start;
                    t.sent = start;
                    t.progress_tick = self.tick;
                    t.rexmit = None;
                    // `low_streak` survives the stall: a follower that really
                    // restarted answers every resend with the same low offset,
                    // and it is the repetition that justifies rewinding.
                    // Nothing came back for a whole fuse: the peer is slower
                    // than we thought (or gone). Double the fuse, so a slow
                    // receiver is not pelted with the same chunk every
                    // heartbeat; a clean round trip brings it back down. The
                    // ceiling is one election timeout: past that the follower
                    // stops believing in this leader anyway.
                    t.rto = (t.rto * 2).min(self.config.election_tick as u64);
                    let n = self.send_chunk_at(to, start, len)?;
                    let t = self.snap_tx.get_mut(&to).expect("present");
                    t.sent = start + n as u64;
                    t.probe_tick = None;
                    return Ok(());
                }
            }
        }
        self.pump_snapshot(to)
    }

    /// Keep `snapshot_window` chunks in flight: send from `sent` until the
    /// unacknowledged bytes fill the window or the image is exhausted.
    fn pump_snapshot(&mut self, to: u64) -> Result<()> {
        let len = self.store.snapshot_len()?;
        let chunk = self.config.snapshot_chunk_bytes as u64;
        let window = chunk.saturating_mul(self.config.snapshot_window as u64);
        loop {
            let start = {
                let Some(t) = self.snap_tx.get_mut(&to) else {
                    return Ok(());
                };
                t.sent = t.sent.max(t.acked);
                if t.sent - t.acked >= window || (t.sent == len && len > 0) {
                    return Ok(());
                }
                t.sent
            };
            let n = self.send_chunk_at(to, start, len)?;
            if let Some(t) = self.snap_tx.get_mut(&to) {
                t.sent = start + n as u64;
            }
            if n == 0 {
                // The empty image: its one empty chunk is the whole transfer.
                return Ok(());
            }
        }
    }

    /// Read the slice at `start` out of the store and send it. One copy per
    /// chunk (into the message); returns the slice's length, 0 at the end of a
    /// zero-byte snapshot.
    fn send_chunk_at(&mut self, to: u64, start: u64, len: u64) -> Result<usize> {
        let Some(t) = self.snap_tx.get_mut(&to) else {
            return Ok(0);
        };
        let meta = t.meta.clone();
        if t.probe_tick.is_none() {
            t.probe_tick = Some(self.tick);
        }
        let chunk = self.config.snapshot_chunk_bytes as u64;
        let want = chunk.min(len - start) as usize;
        if self.snap_scratch.len() < want {
            self.snap_scratch.resize(want, 0);
        }
        let n = if want == 0 {
            0
        } else {
            self.store
                .snapshot_range(start, &mut self.snap_scratch[..want])?
        };
        let data: std::sync::Arc<[u8]> = std::sync::Arc::from(&self.snap_scratch[..n]);
        self.snap_chunks_sent += 1;
        self.send(Message::SnapshotChunk {
            term: self.term,
            from: self.id,
            to,
            meta,
            offset: start,
            total: len,
            data,
        });
        Ok(n)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::MemLogStore;

    /// Play the applier's part: take every ready batch, "apply" it, acknowledge.
    fn drive(node: &mut RaftNode, applied: &mut Vec<u64>) -> usize {
        let mut ops = 0;
        while let Some(ready) = node.ready() {
            ops += ready.ops.len();
            for op in &ready.ops {
                if let ApplyOp::Entry(e) = op {
                    applied.push(e.index);
                }
            }
            node.apply_ack(ready.last_index);
        }
        ops
    }

    fn single() -> RaftNode {
        RaftNode::new(Config::new(1, vec![1]), Box::new(MemLogStore::new())).unwrap()
    }

    /// Elect the single node and drain the no-op so `propose` starts clean.
    fn single_leader() -> RaftNode {
        let mut node = single();
        for _ in 0..25 {
            node.tick();
        }
        node.take_messages();
        node.persist().unwrap();
        let mut applied = Vec::new();
        drive(&mut node, &mut applied);
        node
    }

    #[test]
    fn single_node_commits_after_persist() {
        let mut node = single();
        let mut applied = Vec::new();
        assert_eq!(node.role(), Role::Follower);

        for _ in 0..25 {
            node.tick();
        }
        assert!(node.is_leader());
        // Before the host syncs, the no-op is committed but nothing is applied.
        assert_eq!(node.commit_index(), 1);
        assert_eq!(node.applied_index(), 0);
        assert_eq!(drive(&mut node, &mut applied), 0);
        node.take_messages();
        node.persist().unwrap();
        // The no-op is filtered from ops but still advances the applied index.
        assert_eq!(drive(&mut node, &mut applied), 0);
        assert_eq!(node.applied_index(), 1);

        let (idx, term) = node.propose(b"k".to_vec()).unwrap();
        assert_eq!((idx, term), (2, 1));
        assert_eq!(node.applied_index(), 1, "apply waits for durability");
        node.persist().unwrap();
        assert_eq!(drive(&mut node, &mut applied), 1);
        assert_eq!(node.applied_index(), 2);
        assert_eq!(applied, vec![2]);
    }

    #[test]
    fn batch_propose_is_one_write() {
        let mut node = single_leader();
        let mut applied = Vec::new();
        let (last, _) = node
            .propose_batch(vec![b"a".to_vec(), b"b".to_vec(), b"c".to_vec()])
            .unwrap();
        assert_eq!(last, 4);
        node.persist().unwrap();
        assert_eq!(drive(&mut node, &mut applied), 3);
        assert_eq!(applied, vec![2, 3, 4]);
    }

    /// The runtime calls `ready()` on every loop iteration and the applier
    /// answers asynchronously; an unacknowledged batch must be handed out
    /// exactly once or a non-idempotent state machine executes it twice.
    #[test]
    fn ready_never_hands_out_an_unacknowledged_batch_twice() {
        let mut node = single_leader();
        node.propose_batch(vec![b"a".to_vec(), b"b".to_vec()])
            .unwrap();
        node.persist().unwrap();
        let first = node.ready().expect("first batch");
        assert_eq!(first.last_index, 3);
        assert_eq!(first.ops.len(), 2);
        for _ in 0..5 {
            assert!(
                node.ready().is_none(),
                "the same batch must not be emitted again before the ack"
            );
        }
        // More entries commit while the first batch is still with the applier.
        // They may be handed out ahead of the acknowledgement — the applier
        // consumes batches in order — but nothing already emitted may repeat.
        node.propose(b"c".to_vec()).unwrap();
        node.persist().unwrap();
        let next = node.ready();
        if let Some(r) = &next {
            assert!(
                r.ops.iter().all(|op| match op {
                    ApplyOp::Entry(e) => e.index > 3,
                    _ => false,
                }),
                "an unacknowledged batch must never be emitted twice: {next:?}"
            );
        }
        // The ack releases the rest — from where the first batch ended.
        node.apply_ack(3);
        let mut seen = Vec::new();
        if let Some(r) = next {
            for op in r.ops {
                if let ApplyOp::Entry(e) = op {
                    seen.push(e.index);
                }
            }
            node.apply_ack(r.last_index);
        }
        while let Some(r) = node.ready() {
            for op in r.ops {
                if let ApplyOp::Entry(e) = op {
                    seen.push(e.index);
                }
            }
            node.apply_ack(r.last_index);
        }
        assert_eq!(seen, vec![4]);
        assert!(node.ready().is_none());
    }

    #[test]
    fn startup_restore_is_emitted_before_entries() {
        // Build a store that already holds a snapshot, then start a node on it.
        let mut store = MemLogStore::new();
        store
            .install_snapshot(
                SnapshotMeta {
                    index: 5,
                    term: 2,
                    membership: Membership::new(vec![1], vec![]),
                    crc32c: 0,
                },
                b"snap",
            )
            .unwrap();
        use crate::storage::LogStore;
        store.sync(store.durable_lsn() + 1).unwrap();
        let mut node = RaftNode::new(Config::new(1, vec![1]), Box::new(store)).unwrap();
        assert_eq!(
            node.applied_index(),
            0,
            "nothing is applied before the restore is acknowledged"
        );
        let ready = node.ready().unwrap();
        let mut ops = ready.ops;
        assert_eq!(ops.len(), 1);
        let ApplyOp::RestoreSnapshot(meta, mut reader) = ops.pop().unwrap() else {
            unreachable!()
        };
        assert_eq!(meta.index, 5);
        let mut bytes = Vec::new();
        let mut buf = [0u8; 2];
        loop {
            let n = reader.read(&mut buf).unwrap();
            if n == 0 {
                break;
            }
            bytes.extend_from_slice(&buf[..n]);
        }
        assert_eq!(bytes, b"snap");
        assert_eq!(ready.last_index, 5);
        assert!(node.ready().is_none(), "no second batch before the ack");
        node.apply_ack(5);
        assert_eq!(node.applied_index(), 5);
    }

    #[test]
    fn votes_are_gated_until_durable() {
        let mut node =
            RaftNode::new(Config::new(1, vec![1, 2, 3]), Box::new(MemLogStore::new())).unwrap();
        for _ in 0..25 {
            node.tick();
        }
        // With pre-vote on, the node first asks the cluster; nothing durable
        // changed, so the probes leave immediately and the term is untouched.
        assert_eq!(node.role(), Role::PreCandidate);
        let msgs = node.take_messages();
        assert_eq!(msgs.len(), 2);
        assert!(msgs.iter().all(|m| matches!(m, Message::PreVote { .. })));
        assert_eq!(node.term(), 0);
        assert!(node.pending_sync().is_none(), "pre-vote writes nothing");

        // One grant plus our own vote is a majority of three: the pre-election
        // is won, so the real campaign starts. It persists its vote for itself
        // and is therefore gated on that write.
        node.step(Message::PreVoteResp {
            term: 1,
            from: 2,
            to: 1,
            rejected: false,
        });
        assert_eq!(node.role(), Role::Candidate);
        assert_eq!(node.term(), 1);
        assert!(
            node.take_messages().is_empty(),
            "RequestVote must wait for fsync"
        );
        assert!(node.pending_sync().is_some());
        assert!(node.persist().unwrap().is_some());
        let msgs = node.take_messages();
        assert_eq!(msgs.len(), 2);
        assert!(msgs
            .iter()
            .all(|m| matches!(m, Message::RequestVote { .. })));
    }

    #[test]
    fn pre_vote_rejection_with_higher_term_steps_down() {
        let mut node =
            RaftNode::new(Config::new(1, vec![1, 2, 3]), Box::new(MemLogStore::new())).unwrap();
        for _ in 0..25 {
            node.tick();
        }
        assert_eq!(node.role(), Role::PreCandidate);
        node.step(Message::PreVoteResp {
            term: 9,
            from: 2,
            to: 1,
            rejected: true,
        });
        assert_eq!(node.role(), Role::Follower);
        assert_eq!(node.term(), 9, "follows the cluster's term");
        assert!(node.pending_sync().is_some(), "the new term is persisted");
    }

    #[test]
    fn propose_requires_leader() {
        let mut node =
            RaftNode::new(Config::new(1, vec![1, 2, 3]), Box::new(MemLogStore::new())).unwrap();
        assert!(matches!(
            node.propose(b"x".to_vec()),
            Err(Error::NotLeader { .. })
        ));
        assert!(matches!(
            node.propose_batch(vec![b"x".to_vec()]),
            Err(Error::NotLeader { .. })
        ));
        assert!(matches!(
            node.propose_conf_change(ConfChange::add_learner(4)),
            Err(Error::NotLeader { .. })
        ));
    }

    #[test]
    fn learner_only_change_is_one_entry_and_takes_effect_at_append() {
        let mut node = single_leader();
        // Adding a learner does not touch the voter set: no joint phase needed.
        let index = node
            .propose_conf_change(ConfChange::add_learner(4))
            .unwrap();
        assert_eq!(index, 2);
        assert_eq!(node.membership().learners, vec![4]);
        assert!(!node.in_joint_conf());
        assert!(
            !node.conf_change_allowed(),
            "the next change waits until this entry has been applied"
        );
        node.persist().unwrap();
        let mut applied = Vec::new();
        assert_eq!(
            drive(&mut node, &mut applied),
            0,
            "config entries are not applied to the SM"
        );
        assert_eq!(node.applied_index(), 2);
        assert_eq!(node.membership().learners, vec![4]);
        assert!(node.conf_change_allowed());
    }

    #[test]
    fn voter_change_goes_through_joint_and_completes() {
        let mut node = single_leader();
        let joint_index = node.propose_conf_change(ConfChange::add_voter(2)).unwrap();
        assert_eq!(joint_index, 2);
        // In effect immediately: a joint configuration that needs both majorities.
        assert!(node.in_joint_conf());
        assert_eq!(node.membership().voters, vec![1, 2]);
        assert_eq!(node.membership().old_voters.as_deref(), Some(&[1][..]));
        assert!(!node.conf_change_allowed(), "one change at a time");
        assert!(matches!(
            node.propose_conf_change(ConfChange::remove(1)),
            Err(Error::ConfChangePending)
        ));

        // A single-voter C_old cannot commit a joint entry that needs C_new's
        // majority too, so nothing is applied yet.
        node.persist().unwrap();
        let mut applied = Vec::new();
        drive(&mut node, &mut applied);
        assert_eq!(node.applied_index(), 1);
        assert!(node.in_joint_conf());

        // Let the other voter catch up: 2 now holds the joint entry, so both
        // majorities (C_old = {1}, C_new = {1, 2}) are satisfied.
        node.step(Message::AppendEntriesResp {
            term: 1,
            from: 2,
            to: 1,
            rejected: false,
            match_index: 2,
            conflict_index: 0,
            pending_fast: Vec::new(),
        });
        node.persist().unwrap();
        drive(&mut node, &mut applied);
        // The joint entry is applied, so the leader appended C_new and the
        // transition is complete.
        assert!(
            !node.in_joint_conf(),
            "C_new appended after the joint entry applied"
        );
        assert_eq!(node.membership().voters, vec![1, 2]);
        // C_new itself is still unapplied, so the next change must wait for it.
        assert!(!node.conf_change_allowed());
        node.step(Message::AppendEntriesResp {
            term: 1,
            from: 2,
            to: 1,
            rejected: false,
            match_index: 3,
            conflict_index: 0,
            pending_fast: Vec::new(),
        });
        node.persist().unwrap();
        drive(&mut node, &mut applied);
        assert_eq!(node.applied_index(), 3);
        assert!(node.conf_change_allowed());
    }

    #[test]
    fn removed_leader_steps_down_when_the_change_applies() {
        let mut node = single_leader();
        // {1} -> {1,2} -> {2}: remove ourselves once the cluster has another voter.
        node.propose_conf_change(ConfChange::add_voter(2)).unwrap();
        // Commit the joint entry by acking from 2.
        node.step(Message::AppendEntriesResp {
            term: 1,
            from: 2,
            to: 1,
            rejected: false,
            match_index: 2,
            conflict_index: 0,
            pending_fast: Vec::new(),
        });
        node.persist().unwrap();
        let mut applied = Vec::new();
        drive(&mut node, &mut applied);
        assert!(!node.in_joint_conf());
        // C_new = {1,2} is at index 3; it needs both majorities as well.
        node.step(Message::AppendEntriesResp {
            term: 1,
            from: 2,
            to: 1,
            rejected: false,
            match_index: 3,
            conflict_index: 0,
            pending_fast: Vec::new(),
        });
        node.persist().unwrap();
        drive(&mut node, &mut applied);
        assert_eq!(node.membership().voters, vec![1, 2]);

        // Now remove node 1. The joint entry commits (2 acks), C_new = {2} is
        // appended, and once it applies the leader is no longer a voter.
        let joint_index = node.propose_conf_change(ConfChange::remove(1)).unwrap();
        node.step(Message::AppendEntriesResp {
            term: 1,
            from: 2,
            to: 1,
            rejected: false,
            match_index: joint_index,
            conflict_index: 0,
            pending_fast: Vec::new(),
        });
        node.persist().unwrap();
        drive(&mut node, &mut applied);
        assert!(!node.in_joint_conf());
        let c_new = node.membership_index();
        node.step(Message::AppendEntriesResp {
            term: 1,
            from: 2,
            to: 1,
            rejected: false,
            match_index: c_new,
            conflict_index: 0,
            pending_fast: Vec::new(),
        });
        node.persist().unwrap();
        drive(&mut node, &mut applied);
        assert_eq!(node.role(), Role::Follower, "a removed leader steps down");
        assert_eq!(node.membership().voters, vec![2]);
    }

    /// A three-voter leader elected by feeding it the vote responses directly,
    /// so proposals stay uncommitted until the test acknowledges them.
    fn three_node_leader() -> RaftNode {
        let mut node =
            RaftNode::new(Config::new(1, vec![1, 2, 3]), Box::new(MemLogStore::new())).unwrap();
        for _ in 0..25 {
            node.tick();
        }
        for from in [2u64, 3] {
            node.step(Message::PreVoteResp {
                term: 1,
                from,
                to: 1,
                rejected: false,
            });
        }
        node.persist().unwrap();
        node.take_messages();
        for from in [2u64, 3] {
            node.step(Message::RequestVoteResp {
                term: 1,
                from,
                to: 1,
                rejected: false,
                pending_fast: Vec::new(),
            });
        }
        node.persist().unwrap();
        node.take_messages();
        assert!(node.is_leader());
        node
    }

    #[test]
    fn truncating_an_uncommitted_config_entry_recomputes_membership() {
        let mut node = three_node_leader();
        // Uncommitted: no follower has acknowledged anything yet.
        node.propose_conf_change(ConfChange::add_learner(4))
            .unwrap();
        assert_eq!(node.membership().learners, vec![4]);
        assert_eq!(node.commit_index(), 0);

        // A new leader overwrites indexes 1 and 2 with its own entries: the
        // config entry is gone, so the learner must go with it.
        node.step(Message::AppendEntries {
            term: 2,
            from: 2,
            to: 1,
            prev_log_index: 0,
            prev_log_term: 0,
            entries: vec![Entry::noop(1, 2), Entry::normal(2, 2, b"x".to_vec())],
            commit: 0,
        });
        assert_eq!(node.term(), 2);
        assert_eq!(node.role(), Role::Follower);
        assert!(node.membership().learners.is_empty());
        assert_eq!(node.membership().voters, vec![1, 2, 3]);
    }

    /// Raft's Log Matching invariant as a runtime assertion: a leader that
    /// would cut into what this node already committed means two leaders
    /// disagree on committed history. The node stops instead of applying a
    /// second version of the same index.
    #[test]
    fn cutting_below_the_commit_index_halts_the_node() {
        let mut node = single_leader();
        node.propose(b"a".to_vec()).unwrap();
        node.persist().unwrap();
        let mut applied = Vec::new();
        drive(&mut node, &mut applied);
        assert_eq!(node.commit_index(), 2);
        node.step(Message::AppendEntries {
            term: 2,
            from: 2,
            to: 1,
            prev_log_index: 1,
            prev_log_term: 1,
            entries: vec![Entry::normal(2, 2, b"other".to_vec())],
            commit: 0,
        });
        let err = node.halted().expect("must halt").to_string();
        assert!(err.contains("committed prefix"), "{err}");
    }

    // ------------------------------------------------------------------
    // Lease reads / Follower ReadIndex
    // ------------------------------------------------------------------

    #[test]
    fn session_commands_reach_the_applier_with_their_identity() {
        let mut node = three_node_leader();
        let id = CommandId { client: 9, seq: 4 };
        let (last, term) = node
            .propose_commands(vec![
                Command::plain(b"plain".to_vec()),
                Command::session(id, b"counted".to_vec()),
            ])
            .unwrap();
        assert_eq!(last, 3, "no-op plus two commands");
        assert_eq!(
            node.store_mut().term(3).unwrap(),
            Some(term),
            "both share one batch"
        );
        let entries = node.store_mut().entries(2, 4, 10).unwrap();
        assert_eq!(entries[0].entry_type, EntryType::Normal);
        assert_eq!(entries[0].data, b"plain");
        assert_eq!(entries[1].entry_type, EntryType::Session);
        assert_eq!(entries[1].session_parts(), Some((id, &b"counted"[..])));
        assert_eq!(entries[1].fast_parts(), None, "not a fast record");
        // The applier sees both, in order: deduplication is its job.
        for from in [2u64, 3] {
            node.step(append_resp(from, term, last));
        }
        node.persist().unwrap();
        let ready = node.ready().expect("committed work");
        let kinds: Vec<EntryType> = ready
            .ops
            .iter()
            .filter_map(|op| match op {
                ApplyOp::Entry(e) => Some(e.entry_type),
                _ => None,
            })
            .collect();
        assert!(kinds.contains(&EntryType::Session), "{kinds:?}");
        assert!(kinds.contains(&EntryType::Normal), "{kinds:?}");
        // The session table is what makes the second attempt a no-op.
        let mut sessions = crate::Sessions::default();
        assert!(sessions.apply(id));
        assert!(!sessions.apply(id));
        assert!(sessions.contains(id));
        assert!(!sessions.contains(CommandId { client: 9, seq: 5 }));
    }

    fn append_resp(from: u64, term: u64, match_index: u64) -> Message {
        Message::AppendEntriesResp {
            term,
            from,
            to: 1,
            rejected: false,
            match_index,
            conflict_index: 0,
            pending_fast: Vec::new(),
        }
    }

    #[test]
    fn leadership_counters_count_rounds_gains_and_losses() {
        let mut node = three_node_leader();
        // One pre-vote and the campaign it authorized are one round.
        assert_eq!(node.leadership_counters(), (1, 1, 0));
        node.step(Message::AppendEntries {
            term: 5,
            from: 2,
            to: 1,
            prev_log_index: 0,
            prev_log_term: 0,
            entries: Vec::new(),
            commit: 0,
        });
        assert_eq!(node.leadership_counters(), (1, 1, 1));
        assert!(node.replication_lag().is_empty(), "a follower has no lag");
    }

    #[test]
    fn replication_lag_is_what_the_leader_has_not_heard_back() {
        let mut node = three_node_leader();
        // Nobody has acknowledged the no-op yet.
        assert_eq!(node.replication_lag(), vec![(2, 1), (3, 1)]);
        node.step(append_resp(2, 1, 1));
        node.step(append_resp(3, 1, 1));
        assert_eq!(node.replication_lag(), vec![(2, 0), (3, 0)]);
        node.propose_batch(vec![b"a".to_vec(), b"b".to_vec(), b"c".to_vec()])
            .unwrap();
        assert_eq!(node.replication_lag(), vec![(2, 3), (3, 3)]);
        node.step(append_resp(2, 1, 4));
        assert_eq!(node.replication_lag(), vec![(2, 0), (3, 3)]);
    }

    /// A quorum of followers acknowledges the leader (index 1 = the no-op),
    /// leaving whatever the acknowledgements produced in the outbox.
    fn ack_quorum_msgs(node: &mut RaftNode) -> Vec<Message> {
        for from in [2u64, 3] {
            node.step(append_resp(from, 1, 1));
        }
        node.take_messages()
    }

    fn ack_quorum(node: &mut RaftNode) {
        let _ = ack_quorum_msgs(node);
    }

    /// Make everything committed durable, apply it, and return the request ids
    /// of the reads that surfaced.
    fn settle(node: &mut RaftNode) -> Vec<u64> {
        let _ = node.persist();
        let mut ids = Vec::new();
        while let Some(r) = node.ready() {
            ids.extend(r.read_states.iter().map(|rs| rs.request_id));
            node.apply_ack(r.last_index);
        }
        ids
    }

    #[test]
    fn lease_read_is_served_without_a_round_trip_until_it_expires() {
        let mut node = three_node_leader();
        // No acknowledgement yet: no lease, so the read must ask the cluster.
        node.read_index(1).unwrap();
        assert!(node
            .take_messages()
            .iter()
            .any(|m| matches!(m, Message::AppendEntries { .. })));
        ack_quorum(&mut node);
        assert_eq!(
            settle(&mut node),
            vec![1],
            "the quorum anchors the pending read"
        );

        // Under the lease a read costs nothing on the network.
        node.read_index(2).unwrap();
        assert!(
            node.take_messages().is_empty(),
            "lease read must not broadcast"
        );
        assert_eq!(settle(&mut node), vec![2]);

        // Outlive the lease (one election timeout less a tick) with nobody
        // answering: reads fall back to asking for a fresh quorum.
        for _ in 0..10 {
            node.take_messages();
            node.tick();
        }
        assert!(node.is_leader(), "CheckQuorum tolerates two timeouts");
        node.take_messages();
        node.read_index(3).unwrap();
        assert!(node
            .take_messages()
            .iter()
            .any(|m| matches!(m, Message::AppendEntries { .. })));
        ack_quorum(&mut node);
        assert_eq!(settle(&mut node), vec![3]);
    }

    #[test]
    fn without_lease_every_read_waits_for_a_fresh_quorum() {
        let mut node = RaftNode::new(
            Config::new(1, vec![1, 2, 3]).with_lease_read(false),
            Box::new(MemLogStore::new()),
        )
        .unwrap();
        for _ in 0..25 {
            node.tick();
        }
        for from in [2u64, 3] {
            node.step(Message::PreVoteResp {
                term: 1,
                from,
                to: 1,
                rejected: false,
            });
        }
        node.persist().unwrap();
        node.take_messages();
        for from in [2u64, 3] {
            node.step(Message::RequestVoteResp {
                term: 1,
                from,
                to: 1,
                rejected: false,
                pending_fast: Vec::new(),
            });
        }
        node.persist().unwrap();
        node.take_messages();
        ack_quorum(&mut node);
        settle(&mut node);
        node.read_index(1).unwrap();
        assert!(
            node.take_messages()
                .iter()
                .any(|m| matches!(m, Message::AppendEntries { .. })),
            "a previous quorum does not count: the read broadcasts again"
        );
        // Nothing is released until a quorum has answered since the request
        // (self plus one follower is a majority of three).
        node.step(append_resp(2, 1, 1));
        assert_eq!(settle(&mut node), vec![1]);
    }

    #[test]
    fn follower_forwards_reads_to_the_leader() {
        let mut f =
            RaftNode::new(Config::new(3, vec![1, 2, 3]), Box::new(MemLogStore::new())).unwrap();
        // No leader known yet: the read fails fast instead of waiting.
        assert!(matches!(
            f.read_index(1),
            Err(Error::NotLeader { leader_hint: None })
        ));
        f.step(Message::AppendEntries {
            term: 1,
            from: 1,
            to: 3,
            prev_log_index: 0,
            prev_log_term: 0,
            entries: vec![Entry::noop(1, 1), Entry::normal(2, 1, b"k".to_vec())],
            commit: 2,
        });
        f.take_messages();
        assert_eq!(settle(&mut f), vec![], "nothing to read yet");
        // The follower's own AppendEntries response was durability-gated and
        // is released by the sync above; clear it before looking at reads.
        f.take_messages();
        f.read_index(7).unwrap();
        let msgs = f.take_messages();
        assert!(matches!(
            &msgs[..],
            [Message::ReadIndex {
                to: 1,
                request_id: 7,
                ..
            }]
        ));
        // The leader's answer anchors the read; it surfaces once applied.
        f.step(Message::ReadIndexResp {
            term: 1,
            from: 1,
            to: 3,
            request_id: 7,
            index: 2,
        });
        assert_eq!(settle(&mut f), vec![7]);
        // A leader that went away answers 0: the read fails, no hang.
        f.read_index(8).unwrap();
        f.step(Message::ReadIndexResp {
            term: 1,
            from: 1,
            to: 3,
            request_id: 8,
            index: 0,
        });
        let ready = node_ready(&mut f);
        assert_eq!(ready.failed_reads, vec![8]);
        assert!(ready.read_states.is_empty());
    }

    /// Take one `Ready` from a node, acknowledging it.
    fn node_ready(node: &mut RaftNode) -> Ready {
        let r = node.ready().expect("a ready");
        node.apply_ack(r.last_index);
        r
    }

    #[test]
    fn leader_answers_follower_reads_under_lease_or_after_a_quorum() {
        let mut node = three_node_leader();
        // No lease: the request waits for a quorum like a local read.
        node.step(Message::ReadIndex {
            term: 1,
            from: 2,
            to: 1,
            request_id: 4,
        });
        assert!(!node
            .take_messages()
            .iter()
            .any(|m| matches!(m, Message::ReadIndexResp { .. })));
        let msgs = ack_quorum_msgs(&mut node);
        // The answer goes out as soon as the quorum forms, before the commit
        // notifications the same acknowledgements trigger.
        assert!(matches!(
            &msgs[..],
            [
                Message::ReadIndexResp {
                    to: 2,
                    request_id: 4,
                    index: 1,
                    ..
                },
                ..
            ]
        ));
        settle(&mut node);
        // Under the lease the answer is immediate and costs one message.
        node.step(Message::ReadIndex {
            term: 1,
            from: 3,
            to: 1,
            request_id: 9,
        });
        let msgs = node.take_messages();
        assert!(matches!(
            &msgs[..],
            [Message::ReadIndexResp {
                to: 3,
                request_id: 9,
                index: 1,
                ..
            }]
        ));
        // A stale request from an older term is refused so the client retries.
        node.step(Message::ReadIndex {
            term: 0,
            from: 3,
            to: 1,
            request_id: 10,
        });
        assert!(matches!(
            &node.take_messages()[..],
            [Message::ReadIndexResp {
                request_id: 10,
                index: 0,
                ..
            }]
        ));
    }

    #[test]
    fn deposed_leader_fails_its_pending_reads() {
        let mut node = three_node_leader();
        node.read_index(1).unwrap();
        node.step(Message::AppendEntries {
            term: 2,
            from: 2,
            to: 1,
            prev_log_index: 1,
            prev_log_term: 1,
            entries: vec![],
            commit: 1,
        });
        assert_eq!(node.role(), Role::Follower);
        let ready = node_ready(&mut node);
        assert_eq!(ready.failed_reads, vec![1]);
    }

    /// A follower that heard from the leader less than an election timeout ago
    /// serves stale reads from its own state and sends nothing; once the lease
    /// is gone the same call falls back to a linearizable round trip.
    #[test]
    fn follower_lease_read_is_local_under_lease_and_forwards_after_expiry() {
        let mut f = RaftNode::new(
            Config::new(3, vec![1, 2, 3]).with_follower_lease_read(true),
            Box::new(MemLogStore::new()),
        )
        .unwrap();
        assert!(matches!(
            f.read_index_stale(1),
            Err(Error::NotLeader { leader_hint: None })
        ));
        f.step(Message::AppendEntries {
            term: 1,
            from: 1,
            to: 3,
            prev_log_index: 0,
            prev_log_term: 0,
            entries: vec![Entry::noop(1, 1), Entry::normal(2, 1, b"k".to_vec())],
            commit: 2,
        });
        f.take_messages();
        assert_eq!(settle(&mut f), vec![]);
        f.take_messages();

        // Inside the lease (election_tick - 1 = 9 ticks): local, no message.
        assert_eq!(f.read_index_stale(2).unwrap(), ReadPath::LocalLease);
        assert!(
            f.take_messages().is_empty(),
            "a lease read must not forward"
        );
        assert_eq!(settle(&mut f), vec![2]);
        for _ in 0..8 {
            f.tick();
        }
        f.take_messages();
        assert_eq!(
            f.read_index_stale(3).unwrap(),
            ReadPath::LocalLease,
            "last tick"
        );
        assert_eq!(settle(&mut f), vec![3]);
        f.tick();
        assert_eq!(f.role(), Role::Follower, "not yet an election timeout");
        assert_eq!(f.read_index_stale(4).unwrap(), ReadPath::Forwarded);
        assert!(matches!(
            &f.take_messages()[..],
            [Message::ReadIndex {
                to: 1,
                request_id: 4,
                ..
            }]
        ));
        f.step(Message::ReadIndexResp {
            term: 1,
            from: 1,
            to: 3,
            request_id: 4,
            index: 2,
        });
        assert_eq!(settle(&mut f), vec![4]);

        // A term change voids the lease at once, even if the timer had not
        // expired: a higher-term message with no leader behind it leaves
        // nothing to serve from and nobody to forward to.
        f.step(Message::RequestVote {
            term: 2,
            from: 2,
            to: 3,
            last_log_index: 2,
            last_log_term: 1,
        });
        f.take_messages();
        assert!(matches!(
            f.read_index_stale(5),
            Err(Error::NotLeader { leader_hint: None })
        ));
        // The new leader's first message grants a fresh lease.
        f.step(Message::AppendEntries {
            term: 2,
            from: 2,
            to: 3,
            prev_log_index: 2,
            prev_log_term: 1,
            entries: vec![],
            commit: 2,
        });
        f.take_messages();
        assert_eq!(f.read_index_stale(6).unwrap(), ReadPath::LocalLease);
    }

    #[test]
    fn follower_lease_read_is_off_by_default() {
        let mut f =
            RaftNode::new(Config::new(3, vec![1, 2, 3]), Box::new(MemLogStore::new())).unwrap();
        f.step(Message::AppendEntries {
            term: 1,
            from: 1,
            to: 3,
            prev_log_index: 0,
            prev_log_term: 0,
            entries: vec![Entry::noop(1, 1)],
            commit: 1,
        });
        f.take_messages();
        assert_eq!(f.read_index_stale(1).unwrap(), ReadPath::Forwarded);
    }

    // ------------------------------------------------------------------
    // Fast Mode
    // ------------------------------------------------------------------

    /// Three Fast Mode nodes with node 1 elected leader and its no-op
    /// replicated: followers know the leader, the leader holds a lease.
    fn fast_cluster() -> Vec<RaftNode> {
        fast_cluster_cfg(|c| c)
    }

    /// `fast_cluster` with every node's config passed through `tune`.
    fn fast_cluster_cfg(tune: impl Fn(Config) -> Config) -> Vec<RaftNode> {
        let mut nodes: Vec<RaftNode> = (1..=3u64)
            .map(|id| {
                RaftNode::new(
                    tune(
                        Config::new(id, vec![1, 2, 3])
                            .with_fast_mode(true)
                            .with_seed(id * 7919),
                    ),
                    Box::new(MemLogStore::new()),
                )
                .unwrap()
            })
            .collect();
        for _ in 0..25 {
            nodes[0].tick();
        }
        for from in [2u64, 3] {
            nodes[0].step(Message::PreVoteResp {
                term: 1,
                from,
                to: 1,
                rejected: false,
            });
        }
        nodes[0].persist().unwrap();
        nodes[0].take_messages();
        for from in [2u64, 3] {
            nodes[0].step(Message::RequestVoteResp {
                term: 1,
                from,
                to: 1,
                rejected: false,
                pending_fast: Vec::new(),
            });
        }
        assert!(nodes[0].is_leader());
        pump(&mut nodes, 4);
        assert_eq!(nodes[0].commit_index(), 1, "no-op committed on the leader");
        assert_eq!(
            nodes[1].applied_index() + nodes[2].applied_index(),
            0,
            "not applied yet"
        );
        // A follower whose acknowledgement arrived after the commit learned
        // commit=0; the next heartbeat tells it. The leader holds a lease now.
        nodes[0].tick();
        nodes[0].tick();
        pump(&mut nodes, 3);
        apply_all(&mut nodes);
        assert!(nodes.iter().all(|n| n.applied_index() == 1));
        nodes
    }

    /// Deliver every released message to its target, syncing as the host would,
    /// until nothing is in flight.
    fn pump(nodes: &mut [RaftNode], rounds: usize) {
        for _ in 0..rounds {
            let mut any = false;
            for i in 0..nodes.len() {
                let msgs = nodes[i].take_messages();
                any |= !msgs.is_empty();
                for m in msgs {
                    let to = (m.to() - 1) as usize;
                    nodes[to].step(m);
                }
                let _ = nodes[i].persist();
            }
            if !any {
                return;
            }
        }
    }

    /// Play the applier on every node: apply, acknowledge, return what applied.
    fn apply_all(nodes: &mut [RaftNode]) -> Vec<Vec<ApplyOp>> {
        let mut out = Vec::new();
        for n in nodes.iter_mut() {
            let mut ops = Vec::new();
            while let Some(r) = n.ready() {
                ops.extend(r.ops);
                n.apply_ack(r.last_index);
            }
            out.push(ops);
        }
        out
    }

    fn collect_committed(nodes: &mut [RaftNode]) -> Vec<CommandId> {
        let mut ids = Vec::new();
        for n in nodes.iter_mut() {
            while let Some(r) = n.ready() {
                ids.extend(r.fast_committed);
                n.apply_ack(r.last_index);
            }
        }
        ids
    }

    #[test]
    fn fast_proposal_on_a_follower_commits_with_the_leaders_accept() {
        let mut nodes = fast_cluster();
        let id = CommandId { client: 7, seq: 1 };
        // Follower 2 proposes; the leader's accept defers its response until
        // the ordering entry is written.
        nodes[1].propose_fast(7, 1, b"k=v".to_vec()).unwrap();
        assert_eq!(
            nodes[1].fast_unresolved_count(),
            1,
            "accepted locally first"
        );
        assert!(nodes[1].fast_is_pending(id));
        pump(&mut nodes, 1);
        // Followers 2 and 3 accepted (a majority), but the leader's accept is
        // still behind its flush, so nothing is committed yet.
        assert_eq!(
            nodes[1].fast_unresolved_count() + nodes[2].fast_unresolved_count(),
            2
        );
        assert_eq!(
            nodes[0].fast_unresolved_count(),
            1,
            "leader accepted durably"
        );
        assert!(
            collect_committed(&mut nodes).is_empty(),
            "no leader accept yet"
        );
        assert_eq!(
            nodes[0].fast_index_of(id),
            None,
            "not ordered before the flush"
        );

        // The leader's heartbeat flushes the ordering entry; only then does
        // its accept go out (it vouches for the write).
        nodes[0].tick();
        nodes[0].tick();
        assert_eq!(
            nodes[0].fast_index_of(id),
            Some(2),
            "ordered right after the no-op"
        );
        pump(&mut nodes, 3);
        // A follower whose acknowledgement arrived after the commit learns the
        // new commit index on the next heartbeat.
        nodes[0].tick();
        nodes[0].tick();
        pump(&mut nodes, 3);
        // Drain every node once: the commit notification, the applied ops and
        // the fast-commit completion all surface through `ready()`.
        let mut committed = Vec::new();
        let mut fast_ops: Vec<Vec<Entry>> = vec![Vec::new(); 3];
        let mut guard = 0;
        loop {
            guard += 1;
            assert!(guard < 10);
            let mut progressed = false;
            for (i, n) in nodes.iter_mut().enumerate() {
                while let Some(r) = n.ready() {
                    progressed = true;
                    committed.extend(r.fast_committed);
                    fast_ops[i].extend(r.ops.into_iter().filter_map(|op| match op {
                        ApplyOp::Entry(e) if e.entry_type == EntryType::Fast => Some(e),
                        _ => None,
                    }));
                    n.apply_ack(r.last_index);
                }
            }
            if !progressed {
                break;
            }
        }
        assert_eq!(
            committed,
            vec![id],
            "fast-committed on the proposer once the leader accepted"
        );
        assert!(!nodes[1].fast_is_pending(id));
        // Every replica applied the command exactly once, as an ordering entry.
        assert_eq!(nodes[0].commit_index(), 2);
        for (i, ops) in fast_ops.iter().enumerate() {
            assert_eq!(ops.len(), 1, "node {}", i + 1);
            assert_eq!(ops[0].fast_parts().unwrap().0, id);
            assert_eq!(ops[0].fast_parts().unwrap().1, b"k=v");
        }
        pump(&mut nodes, 3);
        for n in &nodes {
            assert_eq!(n.fast_unresolved_count(), 0, "resolved everywhere");
            // Resolution is a lazy mark: nothing else was written, so the
            // store still lists the record until the tick deadline.
            assert_eq!(n.store().fast_unresolved().len(), 1, "mark deferred");
        }
        for _ in 0..FAST_RESOLVE_TICKS {
            for n in nodes.iter_mut() {
                n.tick();
            }
            pump(&mut nodes, 2);
        }
        for n in &nodes {
            assert_eq!(n.store().fast_unresolved().len(), 0, "and durably");
        }
        assert_eq!(
            nodes[0].fast_index_of(id),
            None,
            "committed: no longer in the tail"
        );
        let (accepts, _) = nodes[0].fast_stats();
        assert_eq!(accepts, 1);
    }

    #[test]
    fn fast_commit_waits_for_the_proposers_own_durable_accept() {
        let mut nodes = fast_cluster();
        let id = CommandId { client: 8, seq: 1 };
        // Follower 2 proposes; its own accept is written but not yet synced.
        nodes[1].propose_fast(8, 1, b"k=v".to_vec()).unwrap();
        let own_lsn = nodes[1]
            .pending_sync()
            .expect("own accept awaits its fsync");
        for m in nodes[1].take_messages() {
            nodes[(m.to() - 1) as usize].step(m);
        }
        // The leader accepts, orders and syncs; its accept reaches the
        // proposer, as does follower 3's. The quorum is complete, yet the
        // proposer's own copy is still buffered: nothing is committed.
        nodes[0].flush_fast_order().unwrap();
        nodes[0].persist().unwrap();
        nodes[2].persist().unwrap();
        for from in [0usize, 2usize] {
            for m in nodes[from].take_messages() {
                nodes[(m.to() - 1) as usize].step(m);
            }
        }
        assert!(nodes[1].fast_is_pending(id), "own accept not durable");
        assert!(collect_committed(&mut nodes).is_empty());
        // An older batch finishing neither helps nor loses the proposal: the
        // notification that covers our write completes it.
        nodes[1].notify_durable(own_lsn - 1);
        assert!(nodes[1].fast_is_pending(id), "still queued for its lsn");
        nodes[1].persist().unwrap();
        assert_eq!(collect_committed(&mut nodes), vec![id]);
        assert!(!nodes[1].fast_is_pending(id));
    }

    #[test]
    fn read_after_a_fast_commit_waits_for_its_ordering_entry() {
        let mut nodes = fast_cluster();
        let id = CommandId { client: 7, seq: 1 };
        nodes[1].propose_fast(7, 1, b"k=v".to_vec()).unwrap();
        pump(&mut nodes, 1);
        // A read on the leader right now: the command is known (accepted) but
        // not ordered. The read must flush it and anchor past it, so it cannot
        // surface before the command is applied.
        nodes[0].read_index(1).unwrap();
        assert_eq!(
            nodes[0].fast_index_of(id),
            Some(2),
            "read flushed the record"
        );
        pump(&mut nodes, 2);
        let mut committed = Vec::new();
        let mut surfaced = Vec::new();
        let mut guard = 0;
        loop {
            guard += 1;
            assert!(guard < 10);
            let mut progressed = false;
            for n in nodes.iter_mut() {
                while let Some(r) = n.ready() {
                    progressed = true;
                    committed.extend(r.fast_committed);
                    surfaced.extend(r.read_states.iter().map(|rs| (rs.request_id, rs.index)));
                    n.apply_ack(r.last_index);
                }
            }
            if !progressed {
                break;
            }
        }
        assert!(
            committed.contains(&id),
            "fast-committed once the leader accepted"
        );
        // The read anchored at the ordering entry (not at commit=1) and
        // surfaced only once that entry was applied.
        assert_eq!(surfaced, vec![(1, 2)]);
        assert_eq!(nodes[0].applied_index(), 2);
    }

    #[test]
    fn new_leader_orders_records_reported_with_the_votes() {
        let mut nodes = fast_cluster();
        let id = CommandId { client: 7, seq: 1 };
        // Follower 2 proposes; the leader accepts but is then cut off before
        // it flushes. Followers 2 and 3 hold the record unresolved.
        nodes[1].propose_fast(7, 1, b"k=v".to_vec()).unwrap();
        // Deliver only the accepts to 2 and 3, never to the leader.
        let msgs = nodes[1].take_messages();
        for m in msgs {
            if m.to() == 3 {
                nodes[2].step(m);
            }
        }
        let _ = nodes[1].persist();
        let _ = nodes[2].persist();
        assert_eq!(nodes[1].fast_unresolved_count(), 1);
        assert_eq!(nodes[2].fast_unresolved_count(), 1);
        assert!(
            collect_committed(&mut nodes).is_empty(),
            "never committed: no leader accept"
        );

        // Both followers lose the leader and elect one of their own. The
        // voters' unresolved records travel with the votes.
        let mut elected = None;
        for _ in 0..80 {
            for i in [1usize, 2] {
                nodes[i].tick();
                let msgs = nodes[i].take_messages();
                for m in msgs {
                    let to = (m.to() - 1) as usize;
                    if to != 0 {
                        nodes[to].step(m);
                    }
                }
                let _ = nodes[i].persist();
            }
            if let Some(i) = [1usize, 2].into_iter().find(|&i| nodes[i].is_leader()) {
                elected = Some(i);
                break;
            }
        }
        let leader = elected.expect("a follower is elected");
        // Both followers held index 1 (the old leader's no-op): the new
        // leader's no-op takes 2 and the recovered record 3.
        assert_eq!(
            nodes[leader].fast_index_of(id),
            Some(3),
            "ordered right after the new no-op"
        );
        // Its first AppendEntries carries the ordering entry; the other
        // follower appends it, and once committed both resolve.
        for _ in 0..6 {
            for i in [leader, 3 - leader] {
                let msgs = nodes[i].take_messages();
                for m in msgs {
                    let to = (m.to() - 1) as usize;
                    if to != 0 {
                        nodes[to].step(m);
                    }
                }
                let _ = nodes[i].persist();
            }
        }
        assert_eq!(nodes[leader].commit_index(), 3);
        assert_eq!(
            nodes[3 - leader].fast_index_of(id),
            None,
            "committed and resolved there"
        );
        apply_all(&mut nodes);
        let kv_applied: Vec<u64> = nodes.iter().map(|n| n.applied_index()).collect();
        assert_eq!(kv_applied, vec![1, 3, 3]);
        assert_eq!(nodes[leader].fast_unresolved_count(), 0);
        assert_eq!(nodes[3 - leader].fast_unresolved_count(), 0);
    }

    #[test]
    fn reported_records_the_leader_never_accepted_are_ordered_and_committed_duplicates_skipped() {
        let mut nodes = fast_cluster();
        let id = CommandId { client: 9, seq: 4 };
        // Follower 3 accepted a record whose FastAccept to the leader was lost.
        nodes[2].step(Message::FastAccept {
            term: 1,
            from: 2,
            to: 3,
            recs: vec![FastRecord {
                id,
                term: 1,
                data: b"orphan".to_vec(),
            }],
        });
        nodes[2].take_messages();
        nodes[2].persist().unwrap();
        assert_eq!(nodes[2].fast_unresolved_count(), 1);
        // Leader heartbeats; follower 3 answers. Whatever else 3 has queued
        // (the FastAcceptResp the leader must never see) is dropped with it.
        let heartbeat = |nodes: &mut [RaftNode]| -> Message {
            for _ in 0..2 {
                nodes[0].tick();
            }
            for m in nodes[0].take_messages() {
                if m.to() == 3 {
                    nodes[2].step(m);
                }
            }
            nodes[2].persist().unwrap();
            nodes[2]
                .take_messages()
                .into_iter()
                .find(|m| matches!(m, Message::AppendEntriesResp { .. }))
                .expect("heartbeat answered")
        };
        // A record this fresh is not reported yet: ordering and replication
        // normally resolve it within a couple of ticks, so a report now would
        // be pure overhead in steady state.
        let resp = heartbeat(&mut nodes);
        let Message::AppendEntriesResp { pending_fast, .. } = &resp else {
            unreachable!()
        };
        assert!(pending_fast.is_empty(), "fresh record not reported");
        nodes[0].step(resp);
        assert_eq!(nodes[0].fast_index_of(id), None);
        // Once it has lingered for `FAST_REPORT_DELAY_TICKS` the next response
        // carries it, and the leader orders it at once.
        for _ in 0..FAST_REPORT_DELAY_TICKS {
            nodes[2].tick();
        }
        let resp = heartbeat(&mut nodes);
        let Message::AppendEntriesResp { pending_fast, .. } = &resp else {
            unreachable!()
        };
        assert_eq!(pending_fast.len(), 1);
        nodes[0].step(resp);
        assert_eq!(nodes[0].fast_index_of(id), Some(2), "ordered on report");
        // A second report of the same still-uncommitted record is skipped, not
        // ordered twice.
        nodes[0].step(Message::AppendEntriesResp {
            term: 1,
            from: 3,
            to: 1,
            rejected: false,
            match_index: 1,
            conflict_index: 0,
            pending_fast: vec![FastRecord {
                id,
                term: 1,
                data: b"orphan".to_vec(),
            }],
        });
        assert_eq!(
            nodes[0].store().last_index().unwrap(),
            2,
            "no duplicate entry"
        );
        pump(&mut nodes, 4);
        nodes[0].tick();
        nodes[0].tick();
        pump(&mut nodes, 3);
        apply_all(&mut nodes);
        for n in &nodes {
            assert_eq!(n.applied_index(), 2);
            assert_eq!(n.fast_unresolved_count(), 0);
        }
        assert_eq!(
            nodes[0].store().last_index().unwrap(),
            2,
            "still no duplicate"
        );
    }

    #[test]
    fn fast_mode_off_refuses_everything_fast() {
        let mut node = single_leader();
        assert!(matches!(
            node.propose_fast(1, 1, b"x".to_vec()),
            Err(Error::InvalidConfig(_))
        ));
        node.step(Message::FastAccept {
            term: 1,
            from: 2,
            to: 1,
            recs: vec![FastRecord {
                id: CommandId { client: 5, seq: 5 },
                term: 1,
                data: b"x".to_vec(),
            }],
        });
        assert!(matches!(
            &node.take_messages()[..],
            [Message::FastAcceptResp {
                accepted: false,
                ..
            }]
        ));
        assert_eq!(node.store().fast_unresolved().len(), 0);
    }

    /// Reads forwarded during one drain cycle share a single round trip; the
    /// answer for the first anchors all of them, and losing the leader fails
    /// whatever is still in flight instead of leaving it to hang.
    #[test]
    fn forwarded_reads_share_one_round_trip_and_fail_when_the_leader_is_lost() {
        let mut f =
            RaftNode::new(Config::new(3, vec![1, 2, 3]), Box::new(MemLogStore::new())).unwrap();
        f.step(Message::AppendEntries {
            term: 1,
            from: 1,
            to: 3,
            prev_log_index: 0,
            prev_log_term: 0,
            entries: vec![Entry::noop(1, 1), Entry::normal(2, 1, b"k".to_vec())],
            commit: 2,
        });
        f.take_messages();
        assert_eq!(settle(&mut f), vec![]);
        f.take_messages();

        f.read_index_batch(&[10, 11, 12]).unwrap();
        assert!(matches!(
            &f.take_messages()[..],
            [Message::ReadIndex {
                to: 1,
                request_id: 10,
                ..
            }]
        ));
        f.step(Message::ReadIndexResp {
            term: 1,
            from: 1,
            to: 3,
            request_id: 10,
            index: 2,
        });
        assert_eq!(settle(&mut f), vec![10, 11, 12]);

        // A refusal fails the whole batch.
        f.read_index_batch(&[13, 14]).unwrap();
        f.take_messages();
        f.step(Message::ReadIndexResp {
            term: 1,
            from: 1,
            to: 3,
            request_id: 13,
            index: 0,
        });
        let ready = node_ready(&mut f);
        assert_eq!(ready.failed_reads, vec![13, 14]);
        assert!(ready.read_states.is_empty());

        // Losing the leader (any term change) fails what we asked of it.
        f.read_index_batch(&[15]).unwrap();
        f.take_messages();
        f.step(Message::AppendEntries {
            term: 2,
            from: 2,
            to: 3,
            prev_log_index: 2,
            prev_log_term: 1,
            entries: vec![],
            commit: 2,
        });
        let ready = node_ready(&mut f);
        assert_eq!(ready.failed_reads, vec![15]);
        // And so does timing out without hearing from anyone.
        f.step(Message::AppendEntries {
            term: 2,
            from: 2,
            to: 3,
            prev_log_index: 2,
            prev_log_term: 1,
            entries: vec![],
            commit: 2,
        });
        f.take_messages();
        f.read_index_batch(&[16]).unwrap();
        f.take_messages();
        let mut campaigned = false;
        for _ in 0..25 {
            f.tick();
            if f.role() != Role::Follower {
                campaigned = true;
                break;
            }
        }
        assert!(campaigned);
        let ready = node_ready(&mut f);
        assert_eq!(ready.failed_reads, vec![16]);
    }

    #[test]
    fn leader_anchors_a_batch_of_reads_with_one_broadcast() {
        let mut node = three_node_leader();
        node.read_index_batch(&[1, 2, 3]).unwrap();
        let msgs = node.take_messages();
        assert_eq!(
            msgs.iter()
                .filter(|m| matches!(m, Message::AppendEntries { .. }))
                .count(),
            2,
            "one broadcast for the whole batch, not one per read"
        );
        ack_quorum(&mut node);
        assert_eq!(settle(&mut node), vec![1, 2, 3]);
        // Under the lease the batch is free.
        node.read_index_batch(&[4, 5]).unwrap();
        assert!(node.take_messages().is_empty());
        assert_eq!(settle(&mut node), vec![4, 5]);
    }

    // ------------------------------------------------------------------
    // Chunked snapshots
    // ------------------------------------------------------------------

    const CHUNK: usize = 100;

    /// Stop-and-wait: the transfer semantics the tests below pin down, one
    /// chunk per acknowledgement.
    fn chunked(id: u64) -> RaftNode {
        chunked_window(id, 1)
    }

    fn chunked_window(id: u64, window: usize) -> RaftNode {
        RaftNode::new(
            Config::new(id, vec![1, 2, 3])
                .with_snapshot_chunk_bytes(CHUNK)
                .with_snapshot_window(window),
            Box::new(MemLogStore::new()),
        )
        .unwrap()
    }

    /// Leader of three with a 450-byte snapshot at index 5 and nothing else in
    /// its log, so a follower at index 0 needs the snapshot, not entries.
    fn leader_with_snapshot() -> (RaftNode, SnapshotMeta, Vec<u8>) {
        leader_with_snapshot_on(chunked(1))
    }

    fn leader_with_snapshot_on(mut node: RaftNode) -> (RaftNode, SnapshotMeta, Vec<u8>) {
        for _ in 0..25 {
            node.tick();
        }
        for from in [2u64, 3] {
            node.step(Message::PreVoteResp {
                term: 1,
                from,
                to: 1,
                rejected: false,
            });
        }
        node.persist().unwrap();
        node.take_messages();
        for from in [2u64, 3] {
            node.step(Message::RequestVoteResp {
                term: 1,
                from,
                to: 1,
                rejected: false,
                pending_fast: Vec::new(),
            });
        }
        node.persist().unwrap();
        node.take_messages();
        assert!(node.is_leader());
        // Compact everything into a snapshot the followers do not have.
        let data: Vec<u8> = (0..450u32).map(|i| (i % 251) as u8).collect();
        let meta = SnapshotMeta {
            index: 5,
            term: 1,
            membership: Membership::new(vec![1, 2, 3], vec![]),
            crc32c: 0,
        };
        let lsn = node
            .store_mut()
            .install_snapshot(meta.clone(), &data)
            .unwrap();
        node.store_mut().sync(lsn).unwrap();
        node.notify_durable(lsn);
        (node, meta, data)
    }

    fn next_chunk(msgs: &[Message]) -> (u64, std::sync::Arc<[u8]>, u64) {
        let mut found = None;
        for m in msgs {
            if let Message::SnapshotChunk {
                offset,
                total,
                data,
                ..
            } = m
            {
                found = Some((*offset, data.clone(), *total));
            }
        }
        found.expect("a snapshot chunk")
    }

    #[test]
    fn snapshot_travels_in_acknowledged_chunks_and_installs_as_a_unit() {
        let (mut leader, _meta, data) = leader_with_snapshot();
        let mut follower = chunked(2);
        // A heartbeat finds both followers behind the compacted prefix.
        leader.broadcast_append(true).unwrap();
        assert_eq!(leader.snapshot_transfer_progress(2), Some((0, 450)));
        assert_eq!(leader.snapshot_transfer_progress(3), Some((0, 450)));
        let mut pending: Vec<Message> = leader.take_messages();
        let mut received: Vec<u8> = Vec::new();
        let mut rounds = 0;
        let mut installed_resp = None;
        loop {
            rounds += 1;
            assert!(rounds <= 6, "transfer does not converge");
            // Deliver only what is aimed at the follower under test.
            let mut ack = None;
            for m in pending.iter().filter(|m| m.to() == 2) {
                if let Message::SnapshotChunk { offset, data, .. } = m {
                    assert_eq!(*offset, received.len() as u64, "slices arrive in order");
                    received.extend_from_slice(data);
                }
                follower.step(m.clone());
            }
            follower.persist().unwrap();
            for m in follower.take_messages() {
                match m {
                    Message::SnapshotChunkAck { offset, .. } => ack = Some(offset),
                    Message::InstallSnapshotResp { .. } => installed_resp = Some(m),
                    _ => {}
                }
            }
            if installed_resp.is_some() {
                break;
            }
            // Stop-and-wait: one acknowledgement releases exactly one slice.
            let ack = ack.expect("chunk acknowledged");
            assert_eq!(ack, received.len() as u64);
            leader.step(Message::SnapshotChunkAck {
                term: 1,
                from: 2,
                to: 1,
                offset: ack,
            });
            assert_eq!(leader.snapshot_transfer_progress(2).unwrap().0, ack);
            pending = leader.take_messages();
            assert_eq!(
                pending
                    .iter()
                    .filter(|m| matches!(m, Message::SnapshotChunk { .. }))
                    .count(),
                1,
                "one chunk per acknowledgement"
            );
        }
        assert_eq!(received, data);
        assert_eq!(rounds, 5, "450 bytes in 100-byte chunks");
        // The follower installed the whole snapshot; its response completes
        // the transfer on the leader and replication resumes after it.
        assert_eq!(&*follower.store().snapshot_data().unwrap(), &data[..]);
        assert_eq!(follower.snapshot_chunks(), (0, 5));
        assert_eq!(follower.commit_index(), 5);
        leader.step(installed_resp.unwrap());
        assert_eq!(leader.match_index_debug(2), Some(5));
        assert_eq!(leader.snapshot_transfer_progress(2), None, "transfer done");
        assert_eq!(
            leader.snapshot_chunks().0,
            6,
            "five chunks to the follower plus the first chunk to the other"
        );
        // Caught up: the snapshot is the whole log, so nothing follows it.
        assert!(!leader.take_messages().iter().any(|m| m.to() == 2));
        assert_eq!(
            leader.snapshot_transfer_progress(3),
            Some((0, 450)),
            "the other transfer is untouched"
        );
        // A stale chunk for a snapshot we already committed is refused without
        // starting a reassembly.
        let before = follower.snapshot_chunks().1;
        follower.step(Message::SnapshotChunk {
            term: 1,
            from: 1,
            to: 2,
            meta: SnapshotMeta {
                index: 5,
                term: 1,
                membership: Membership::new(vec![1, 2, 3], vec![]),
                crc32c: 0,
            },
            offset: 0,
            total: 450,
            data: std::sync::Arc::from(&data[..CHUNK]),
        });
        assert_eq!(follower.snapshot_chunks().1, before + 1);
        assert!(matches!(
            &follower.take_messages()[..],
            [Message::InstallSnapshotResp { last_index: 5, .. }]
        ));
    }

    #[test]
    fn duplicate_chunk_acks_resend_the_unacknowledged_slice() {
        let (mut leader, _, data) = leader_with_snapshot();
        leader.broadcast_append(true).unwrap();
        let _ = leader.take_messages();
        // An ack that claims nothing new leaves the transfer where it was and
        // resends from the same offset.
        leader.step(Message::SnapshotChunkAck {
            term: 1,
            from: 2,
            to: 1,
            offset: 0,
        });
        let (off, chunk, _) = next_chunk(&leader.take_messages());
        assert_eq!((off, chunk.len()), (0, CHUNK));
        assert_eq!(&chunk[..], &data[..CHUNK]);
        // An impossible ack (past the end) is ignored.
        leader.step(Message::SnapshotChunkAck {
            term: 1,
            from: 2,
            to: 1,
            offset: 10_000,
        });
        assert_eq!(leader.snapshot_transfer_progress(2), Some((0, 450)));
        // Progress, then an ack from a restarted follower that holds nothing:
        // the transfer rewinds to what it actually has.
        leader.step(Message::SnapshotChunkAck {
            term: 1,
            from: 2,
            to: 1,
            offset: 300,
        });
        assert_eq!(leader.snapshot_transfer_progress(2), Some((300, 450)));
        let _ = leader.take_messages();
        // An acknowledgement that was overtaken by a higher one is stale, not a
        // rewind: chunks (and their acks) can pass each other on the wire.
        leader.step(Message::SnapshotChunkAck {
            term: 1,
            from: 2,
            to: 1,
            offset: 0,
        });
        assert_eq!(leader.snapshot_transfer_progress(2), Some((300, 450)));
        assert!(leader.take_messages().is_empty());
        // A follower that restarted keeps reporting nothing, and that is what
        // the stall timer rewinds the transfer to.
        for _ in 0..2 {
            leader.step(Message::SnapshotChunkAck {
                term: 1,
                from: 2,
                to: 1,
                offset: 0,
            });
            assert!(leader.take_messages().is_empty());
        }
        let mut restarted = Vec::new();
        for _ in 0..8 {
            leader.tick();
            restarted = chunk_offsets(&leader.take_messages(), 2);
            if !restarted.is_empty() {
                break;
            }
        }
        assert_eq!(
            restarted,
            vec![0],
            "restarts from scratch for a restarted follower"
        );
        // A newer snapshot on the leader restarts the transfer.
        let bigger: Vec<u8> = vec![9u8; 450 + CHUNK];
        let meta = SnapshotMeta {
            index: 6,
            term: 1,
            membership: Membership::new(vec![1, 2, 3], vec![]),
            crc32c: 0,
        };
        let lsn = leader.store_mut().install_snapshot(meta, &bigger).unwrap();
        leader.store_mut().sync(lsn).unwrap();
        leader.notify_durable(lsn);
        leader.broadcast_append(true).unwrap();
        let (off, _, total) = next_chunk(&leader.take_messages());
        assert_eq!((off, total), (0, 550));
    }

    fn chunk_offsets(msgs: &[Message], to: u64) -> Vec<u64> {
        msgs.iter()
            .filter_map(|m| match m {
                Message::SnapshotChunk { offset, to: t, .. } if *t == to => Some(*offset),
                _ => None,
            })
            .collect()
    }

    fn ack_chunk(leader: &mut RaftNode, offset: u64) -> Vec<u64> {
        leader.step(Message::SnapshotChunkAck {
            term: 1,
            from: 2,
            to: 1,
            offset,
        });
        chunk_offsets(&leader.take_messages(), 2)
    }

    #[test]
    fn a_window_of_chunks_stays_in_flight_and_is_refilled_by_acknowledgements() {
        let (mut leader, _, _) = leader_with_snapshot_on(chunked_window(1, 3));
        leader.broadcast_append(true).unwrap();
        // Three chunks leave at once: the transfer is not paying a round trip
        // per chunk, and nothing is acknowledged yet.
        assert_eq!(chunk_offsets(&leader.take_messages(), 2), vec![0, 100, 200]);
        assert_eq!(leader.snapshot_transfer_progress(2), Some((0, 450)));
        // Each acknowledgement releases exactly one more chunk, until the
        // image is exhausted; the last one is the 50-byte tail.
        assert_eq!(ack_chunk(&mut leader, 100), vec![300]);
        assert_eq!(leader.snapshot_transfer_progress(2), Some((100, 450)));
        assert_eq!(ack_chunk(&mut leader, 200), vec![400]);
        assert_eq!(ack_chunk(&mut leader, 300), Vec::<u64>::new());
        assert_eq!(ack_chunk(&mut leader, 400), Vec::<u64>::new());
        assert_eq!(ack_chunk(&mut leader, 450), Vec::<u64>::new());
        assert_eq!(
            leader.snapshot_chunks().0,
            5 + 3,
            "five chunks to the follower, one window to the other"
        );
        // The follower installs and the transfer is over.
        leader.step(Message::InstallSnapshotResp {
            term: 1,
            from: 2,
            to: 1,
            last_index: 5,
        });
        assert_eq!(leader.snapshot_transfer_progress(2), None);
    }

    #[test]
    fn a_follower_waiting_on_the_only_chunk_in_flight_gets_it_again_at_once() {
        let (mut leader, _, _) = leader_with_snapshot_on(chunked_window(1, 3));
        leader.broadcast_append(true).unwrap();
        let _ = leader.take_messages();
        // The first chunk was dropped and the two behind it are buffered by
        // the follower, which reports the prefix it really holds. More of the
        // window is still in flight, so nothing is re-sent on this ack: the
        // heartbeat covers a window that truly stalled.
        assert_eq!(ack_chunk(&mut leader, 0), Vec::<u64>::new());
        assert_eq!(leader.snapshot_transfer_progress(2), Some((0, 450)));
        // Once it advances, the window slides.
        assert_eq!(ack_chunk(&mut leader, 100), vec![300]);
        // Down to the last chunk: it is the only thing outstanding, so a
        // duplicate acknowledgement re-sends it immediately.
        assert_eq!(ack_chunk(&mut leader, 200), vec![400]);
        assert_eq!(ack_chunk(&mut leader, 300), Vec::<u64>::new());
        assert_eq!(ack_chunk(&mut leader, 400), Vec::<u64>::new());
        assert_eq!(ack_chunk(&mut leader, 400), vec![400]);
    }

    #[test]
    fn a_window_that_stops_being_acknowledged_is_restarted_by_a_heartbeat() {
        let (mut leader, _, _) = leader_with_snapshot_on(chunked_window(1, 3));
        leader.broadcast_append(true).unwrap();
        let _ = leader.take_messages();
        // Every chunk of the window was lost, so no acknowledgement comes back
        // at all: the heartbeat is the only thing that can restart it, and it
        // restarts it with the one chunk the follower is waiting for.
        let mut resent = Vec::new();
        for _ in 0..8 {
            leader.tick();
            let offs = chunk_offsets(&leader.take_messages(), 2);
            if !offs.is_empty() {
                resent = offs;
                break;
            }
        }
        assert_eq!(resent, vec![0], "the missing chunk goes again on its own");
        // Its acknowledgement refills the window without another heartbeat.
        assert_eq!(ack_chunk(&mut leader, 100), vec![100, 200, 300]);
    }

    #[test]
    fn out_of_order_chunks_are_answered_with_the_real_offset() {
        let mut follower = chunked(2);
        let data: Vec<u8> = vec![7u8; 450];
        let meta = SnapshotMeta {
            index: 5,
            term: 1,
            membership: Membership::new(vec![1, 2, 3], vec![]),
            crc32c: 0,
        };
        let mk = |offset: usize, n: usize| Message::SnapshotChunk {
            term: 1,
            from: 1,
            to: 2,
            meta: meta.clone(),
            offset: offset as u64,
            total: 450,
            data: std::sync::Arc::from(&data[offset..offset + n]),
        };
        // A gap: nothing before it, so the slice is not appended.
        follower.step(mk(CHUNK, CHUNK));
        assert!(matches!(
            &follower.take_messages()[..],
            [Message::SnapshotChunkAck { offset: 0, .. }]
        ));
        follower.step(mk(0, CHUNK));
        assert!(matches!(
            &follower.take_messages()[..],
            [Message::SnapshotChunkAck { offset: 100, .. }]
        ));
        // A duplicate of what we already hold: acknowledged, not appended.
        follower.step(mk(0, CHUNK));
        assert!(matches!(
            &follower.take_messages()[..],
            [Message::SnapshotChunkAck { offset: 100, .. }]
        ));
        follower.step(mk(CHUNK, 350));
        follower.persist().unwrap();
        let out = follower.take_messages();
        assert!(out
            .iter()
            .any(|m| matches!(m, Message::InstallSnapshotResp { last_index: 5, .. })));
        assert_eq!(&*follower.store().snapshot_data().unwrap(), &data[..]);
        // A chunk claiming more than the transfer's total is corruption.
        let mut g = chunked(3);
        let bad = Message::SnapshotChunk {
            term: 1,
            from: 1,
            to: 3,
            meta: SnapshotMeta {
                index: 9,
                term: 1,
                membership: Membership::new(vec![1, 2, 3], vec![]),
                crc32c: 0,
            },
            offset: 10,
            total: 12,
            data: std::sync::Arc::from(b"abc".to_vec()),
        };
        g.step(bad);
        assert!(g.halted().is_some(), "oversized slice halts the node");
    }

    #[test]
    fn chunks_that_overtake_each_other_are_buffered_until_the_prefix_arrives() {
        let data: Vec<u8> = (0..450u32).map(|i| (i % 251) as u8).collect();
        let meta = SnapshotMeta {
            index: 5,
            term: 1,
            membership: Membership::new(vec![1, 2, 3], vec![]),
            crc32c: crate::crc32c::crc32c(&data),
        };
        let mk = |to: u64, offset: usize, n: usize| Message::SnapshotChunk {
            term: 1,
            from: 1,
            to,
            meta: meta.clone(),
            offset: offset as u64,
            total: 450,
            data: std::sync::Arc::from(&data[offset..offset + n]),
        };
        let mut follower = chunked_window(2, 3);
        // The third slice overtakes the first two: it is kept, and the answer
        // stays the prefix we can actually use.
        follower.step(mk(2, 2 * CHUNK, CHUNK));
        assert!(matches!(
            &follower.take_messages()[..],
            [Message::SnapshotChunkAck { offset: 0, .. }]
        ));
        follower.step(mk(2, 0, CHUNK));
        assert!(matches!(
            &follower.take_messages()[..],
            [Message::SnapshotChunkAck { offset: 100, .. }]
        ));
        // The missing middle arrives and the buffered slice joins it: 300 bytes
        // are contiguous, not 200.
        follower.step(mk(2, CHUNK, CHUNK));
        assert!(matches!(
            &follower.take_messages()[..],
            [Message::SnapshotChunkAck { offset: 300, .. }]
        ));
        follower.step(mk(2, 4 * CHUNK, 50));
        follower.step(mk(2, 3 * CHUNK, CHUNK));
        follower.persist().unwrap();
        assert!(follower
            .take_messages()
            .iter()
            .any(|m| matches!(m, Message::InstallSnapshotResp { last_index: 5, .. })));
        assert_eq!(&*follower.store().snapshot_data().unwrap(), &data[..]);
        // A chunk beyond the receiver's own window is not buffered: a leader
        // with a wider window is throttled by acknowledgements, not by our
        // memory.
        let mut narrow = chunked_window(3, 1);
        narrow.step(mk(3, 2 * CHUNK, CHUNK));
        assert!(matches!(
            &narrow.take_messages()[..],
            [Message::SnapshotChunkAck { offset: 0, .. }]
        ));
        assert!(narrow.store().snapshot_meta().is_none());
    }

    /// Hand follower 2 a whole image in `CHUNK`-sized slices, declaring `crc`
    /// as its checksum. Returns everything the follower emitted.
    fn deliver_image(follower: &mut RaftNode, bytes: &[u8], crc: u32) -> Vec<Message> {
        let meta = SnapshotMeta {
            index: 5,
            term: 1,
            membership: Membership::new(vec![1, 2, 3], vec![]),
            crc32c: crc,
        };
        let mut out = Vec::new();
        for (i, part) in bytes.chunks(CHUNK).enumerate() {
            follower.step(Message::SnapshotChunk {
                term: 1,
                from: 1,
                to: 2,
                meta: meta.clone(),
                offset: (i * CHUNK) as u64,
                total: bytes.len() as u64,
                data: std::sync::Arc::from(part),
            });
            follower.persist().unwrap();
            out.extend(follower.take_messages());
        }
        out
    }

    #[test]
    fn a_corrupt_image_installs_nothing_and_asks_for_the_whole_transfer_again() {
        let mut follower = chunked(2);
        let data: Vec<u8> = (0..450u32).map(|i| (i % 251) as u8).collect();
        let crc = crate::crc32c::crc32c(&data);
        let mut torn = data.clone();
        torn[222] ^= 0x01;
        let out = deliver_image(&mut follower, &torn, crc);
        // Every slice was acknowledged as it arrived; the last word is a
        // request to start over, not an installation.
        assert!(matches!(
            out.last(),
            Some(Message::SnapshotChunkAck { offset: 0, .. })
        ));
        assert!(!out
            .iter()
            .any(|m| matches!(m, Message::InstallSnapshotResp { .. })));
        assert!(follower.store().snapshot_meta().is_none());
        assert_eq!(follower.commit_index(), 0);
        assert!(follower.halted().is_none(), "one bad image is retryable");
        // The same transfer with intact bytes installs, which also clears the
        // bad-image count.
        let out = deliver_image(&mut follower, &data, crc);
        assert!(out
            .iter()
            .any(|m| matches!(m, Message::InstallSnapshotResp { last_index: 5, .. })));
        assert_eq!(&*follower.store().snapshot_data().unwrap(), &data[..]);
        assert_eq!(follower.commit_index(), 5);
    }

    #[test]
    fn an_image_that_keeps_arriving_corrupt_halts_the_follower() {
        let mut follower = chunked(2);
        let data: Vec<u8> = (0..450u32).map(|i| (i % 251) as u8).collect();
        let crc = crate::crc32c::crc32c(&data);
        let mut torn = data.clone();
        torn[222] ^= 0x01;
        for _ in 0..SNAPSHOT_BAD_IMAGE_LIMIT {
            deliver_image(&mut follower, &torn, crc);
            assert!(follower.store().snapshot_meta().is_none());
        }
        assert!(
            matches!(follower.halted(), Some(Error::ChecksumMismatch)),
            "the leader's stored image is damaged; serving it would diverge"
        );
        assert_eq!(follower.commit_index(), 0);
    }

    // ------------------------------------------------------------------
    // Anti-entropy
    // ------------------------------------------------------------------

    /// A leader with `n` committed entries (after the no-op) and both
    /// followers caught up, so audits and probes have real chunks to compare.
    fn leader_with(n: u64) -> RaftNode {
        let mut node = three_node_leader();
        let batch: Vec<Vec<u8>> = (0..n).map(|i| format!("v{i}").into_bytes()).collect();
        node.propose_batch(batch).unwrap();
        for from in [2u64, 3] {
            node.step(append_resp(from, 1, n + 1));
        }
        node.take_messages();
        let _ = node.persist();
        let mut applied = Vec::new();
        drive(&mut node, &mut applied);
        assert_eq!(node.commit_index(), n + 1);
        node
    }

    #[test]
    fn chunk_hashes_agree_on_identical_logs_and_pin_a_divergence() {
        let mut a = leader_with(2500);
        let mut b = leader_with(2500);
        assert_eq!(a.chunk_hashes(0, 3).unwrap(), b.chunk_hashes(0, 3).unwrap());
        assert_eq!(
            a.chunk_hashes(0, 3).unwrap().len(),
            2,
            "chunks 0 and 1 are full; chunk 2 is partial and not comparable"
        );
        assert_eq!(a.chunk_hashes(2, 2).unwrap().len(), 0);

        // Same index, same term, different content: invisible to AppendEntries.
        let store = b.store_mut();
        let tail = store.entries(1500, 2502, 2000).unwrap();
        let mut replaced = tail.clone();
        replaced[0].data = b"corrupt".to_vec();
        store.truncate_and_append(1500, replaced).unwrap();
        let ha = a.chunk_hashes(0, 3).unwrap();
        let hb = b.chunk_hashes(0, 3).unwrap();
        assert_eq!(ha[0], hb[0], "chunk 0 untouched");
        assert_ne!(ha[1], hb[1], "chunk 1 holds index 1500");
    }

    #[test]
    fn audit_halt_s_a_follower_whose_committed_prefix_diverges() {
        let mut node = leader_with(2500);
        // The audit fires on every election-tick boundary; one is due within
        // ten ticks. Heartbeats in between are discarded here.
        let mut probe = None;
        for _ in 0..10 {
            node.tick();
            let msgs = node.take_messages();
            if let Some(p) = msgs.iter().find(|m| matches!(m, Message::HashProbe { .. })) {
                probe = Some(p.clone());
                break;
            }
        }
        let probe = probe.expect("audit probes a follower at the election tick");
        let mine = node.chunk_hashes(0, 3).unwrap();
        let Message::HashProbe {
            to, first_chunk, ..
        } = &probe
        else {
            unreachable!()
        };
        assert_eq!(*first_chunk, 0);

        // Agreeing hashes: nothing happens.
        let ok = mine.clone();
        node.step(Message::HashProbeResp {
            term: 1,
            from: *to,
            to: 1,
            first_chunk: 0,
            hashes: ok,
        });
        assert_eq!(node.entropy_divergences(), 0);
        assert!(node.next_index_debug(*to).unwrap() > 0);

        // One differing chunk below the follower's acknowledgement: fail-stop.
        let mut bad = mine.clone();
        bad[1] ^= 0xffff;
        node.step(Message::HashProbeResp {
            term: 1,
            from: *to,
            to: 1,
            first_chunk: 0,
            hashes: bad,
        });
        assert_eq!(node.entropy_divergences(), 1);
        assert!(matches!(
            &node.take_messages()[..],
            [Message::Halt {
                to,
                chunk: 1,
                ..
            }] if *to == *to
        ));
        assert_eq!(node.next_index_debug(*to), Some(0), "quarantined");
        assert_eq!(node.match_index_debug(*to), Some(0), "no longer counts");
        // Nothing further is sent to it, not even on a heartbeat.
        node.tick();
        node.tick();
        assert!(!node.take_messages().iter().any(|m| m.to() == *to));
    }

    #[test]
    fn follower_stops_when_the_leader_reports_divergence() {
        let mut f =
            RaftNode::new(Config::new(2, vec![1, 2, 3]), Box::new(MemLogStore::new())).unwrap();
        f.step(Message::Halt {
            term: 1,
            from: 1,
            to: 2,
            chunk: 3,
        });
        let err = f.halted().expect("halted").to_string();
        assert!(err.contains("divergence at chunk 3"), "{err}");
        // An old term cannot stop us.
        let mut g =
            RaftNode::new(Config::new(2, vec![1, 2, 3]), Box::new(MemLogStore::new())).unwrap();
        g.become_follower(5).unwrap();
        g.step(Message::Halt {
            term: 4,
            from: 1,
            to: 2,
            chunk: 3,
        });
        assert!(g.halted().is_none());
    }

    #[test]
    fn far_rejection_is_resolved_with_one_hash_probe() {
        let mut node = leader_with(20_000);
        // Follower 3 never acknowledged anything: its divergence is entirely
        // in uncommitted territory, so it is repaired rather than halted.
        node.match_index.insert(3, 0);
        let next = node.next_index_debug(3).unwrap();
        node.step(Message::AppendEntriesResp {
            term: 1,
            from: 3,
            to: 1,
            rejected: true,
            match_index: 0,
            conflict_index: 5000,
            pending_fast: Vec::new(),
        });
        let msgs = node.take_messages();
        let probe = msgs
            .iter()
            .find(|m| matches!(m, Message::HashProbe { .. }))
            .expect("a gap of many chunks is probed, not walked term by term");
        let Message::HashProbe {
            first_chunk,
            hashes,
            ..
        } = probe
        else {
            unreachable!()
        };
        assert_eq!(*first_chunk, 0);
        assert_eq!(hashes.len(), 4, "chunks below the conflict");

        // The follower agrees up to chunk 1 and differs from chunk 2 on:
        // replication resumes exactly there, one round trip.
        let mut theirs = hashes.clone();
        theirs[2] ^= 0xffff;
        theirs[3] ^= 0xffff;
        node.step(Message::HashProbeResp {
            term: 1,
            from: 3,
            to: 1,
            first_chunk: 0,
            hashes: theirs,
        });
        assert_eq!(node.next_index_debug(3), Some(RaftNode::chunk_start(2)));
        assert!(node.take_messages().iter().any(
            |m| matches!(m, Message::AppendEntries { prev_log_index, .. } if *prev_log_index == RaftNode::chunk_start(2) - 1)
        ));
        assert_eq!(
            node.entropy_divergences(),
            0,
            "uncommitted: repaired, not flagged"
        );
        let _ = next;
    }

    fn far_rejection(conflict_index: u64) -> Message {
        Message::AppendEntriesResp {
            term: 1,
            from: 3,
            to: 1,
            rejected: true,
            match_index: 0,
            conflict_index,
            pending_fast: Vec::new(),
        }
    }

    /// §49: a divergence far below the first 64-chunk window is located by
    /// expanding the probe backward (doubling the stride), in O(log) rounds —
    /// not one round trip per term of backtracking.
    #[test]
    fn deep_divergence_is_located_in_log_rounds() {
        let mut node = leader_with(110_000);
        node.match_index.insert(3, 0);
        let conflict = RaftNode::chunk_start(100);
        node.step(far_rejection(conflict));
        let mut rounds = 0;
        let mut found = false;
        loop {
            let msgs = node.take_messages();
            let p = msgs
                .iter()
                .find(|m| matches!(m, Message::HashProbe { .. }))
                .unwrap_or_else(|| panic!("expected a probe, got {msgs:?}"));
            rounds += 1;
            assert!(rounds <= 6, "O(log) rounds, got {rounds}");
            let Message::HashProbe {
                first_chunk,
                hashes,
                ..
            } = p
            else {
                unreachable!()
            };
            let fc = *first_chunk;
            let mut theirs = hashes.clone();
            if fc <= 2 && 2 < fc + hashes.len() as u64 {
                // This window covers chunk 2: report the divergence there.
                theirs[(2 - fc) as usize] ^= 0xffff;
                found = true;
            }
            node.step(Message::HashProbeResp {
                term: 1,
                from: 3,
                to: 1,
                first_chunk: fc,
                hashes: theirs,
            });
            if found {
                break;
            }
            // All matched: the leader retries at the conflict, the follower
            // rejects with the same conflict, and the window expands backward.
            node.step(far_rejection(conflict));
        }
        assert_eq!(node.next_index_debug(3), Some(RaftNode::chunk_start(2)));
        assert!(node.divergence_probe_debug(3).is_none(), "probe finished");
        assert_eq!(node.entropy_divergences(), 0, "uncommitted: repaired");
        eprintln!("deep divergence located in {rounds} probe rounds");
    }

    /// §49: when the backward window reaches the start of the log and the
    /// conflict still rejects, the follower's history diverges below what we
    /// hold: rebuild from the snapshot (or the whole log when nothing is
    /// compacted) rather than probe forever.
    #[test]
    fn exhausted_probe_rebuilds_from_the_log_start() {
        let mut node = leader_with(20_000);
        node.match_index.insert(3, 0);
        let conflict = RaftNode::chunk_start(4);
        node.step(far_rejection(conflict));
        let msgs = node.take_messages();
        let p = msgs
            .iter()
            .find(|m| matches!(m, Message::HashProbe { .. }))
            .unwrap();
        let Message::HashProbe {
            first_chunk,
            hashes,
            ..
        } = p
        else {
            unreachable!()
        };
        assert_eq!(*first_chunk, 0);
        node.step(Message::HashProbeResp {
            term: 1,
            from: 3,
            to: 1,
            first_chunk: 0,
            hashes: hashes.clone(),
        });
        // Same conflict again, window already at the log start: exhaustion.
        node.step(far_rejection(conflict));
        assert_eq!(node.next_index_debug(3), Some(1), "rebuild from the log");
        assert!(node.divergence_probe_debug(3).is_none());
        assert!(node.take_messages().iter().any(
            |m| matches!(m, Message::AppendEntries { prev_log_index, .. } if *prev_log_index == 0)
        ));
    }

    #[test]
    fn probe_state_is_void_when_leadership_ends() {
        let mut node = leader_with(110_000);
        node.match_index.insert(3, 0);
        node.step(far_rejection(RaftNode::chunk_start(100)));
        assert!(node.divergence_probe_debug(3).is_some());
        node.become_follower(2).unwrap();
        assert!(node.divergence_probe_debug(3).is_none());
    }

    #[test]
    fn an_ack_past_the_conflict_clears_the_probe() {
        let mut node = leader_with(110_000);
        node.match_index.insert(3, 0);
        let conflict = RaftNode::chunk_start(100);
        node.step(far_rejection(conflict));
        assert!(node.divergence_probe_debug(3).is_some());
        node.step(append_resp(3, 1, conflict + 10));
        assert!(node.divergence_probe_debug(3).is_none());
    }

    #[test]
    fn check_quorum_deposes_an_isolated_leader() {
        let mut node =
            RaftNode::new(Config::new(1, vec![1, 2, 3]), Box::new(MemLogStore::new())).unwrap();
        // Win the pre-election and the election without any peer traffic.
        for _ in 0..25 {
            node.tick();
        }
        node.step(Message::PreVoteResp {
            term: 1,
            from: 2,
            to: 1,
            rejected: false,
        });
        node.step(Message::PreVoteResp {
            term: 1,
            from: 3,
            to: 1,
            rejected: false,
        });
        node.persist().unwrap();
        node.take_messages();
        node.step(Message::RequestVoteResp {
            term: 1,
            from: 2,
            to: 1,
            rejected: false,
            pending_fast: Vec::new(),
        });
        node.step(Message::RequestVoteResp {
            term: 1,
            from: 3,
            to: 1,
            rejected: false,
            pending_fast: Vec::new(),
        });
        assert!(node.is_leader());
        // No peer ever answers: after the liveness window the leader steps down.
        let mut deposed = false;
        for _ in 0..40 {
            node.tick();
            if node.role() != Role::Leader {
                deposed = true;
                break;
            }
        }
        assert!(deposed, "an isolated leader must step down");
    }

    #[test]
    fn membership_is_recovered_from_the_log_on_restart() {
        let mut store = MemLogStore::new();
        store
            .append(vec![
                Entry::noop(1, 1),
                Entry::config(2, 1, &Membership::new(vec![1, 2, 3], vec![4, 5])),
            ])
            .unwrap();
        let lsn = store.durable_lsn();
        store.sync(lsn + 1).unwrap();
        let cfg = Config::new(4, vec![1, 2, 3]).with_learners(vec![4]);
        let node = RaftNode::new(cfg, Box::new(store)).unwrap();
        assert_eq!(node.membership().voters, vec![1, 2, 3]);
        assert_eq!(node.membership().learners, vec![4, 5]);
        assert!(node.membership().is_learner(4));
        assert!(!node.membership().is_voter(4));
        assert!(!node.conf_change_allowed());
    }

    // ------------------------------------------------------------------
    // Fast Mode, strong ordering (`fast_order_before_ack`)
    // ------------------------------------------------------------------

    fn strong_cluster() -> Vec<RaftNode> {
        fast_cluster_cfg(|c| c.with_fast_order_before_ack(true))
    }

    /// Deliver only messages of one kind from `node`'s outbox, syncing first
    /// so gated messages are released; returns the rest for later.
    fn deliver_kind(
        nodes: &mut [RaftNode],
        node: usize,
        keep: fn(&Message) -> bool,
    ) -> Vec<Message> {
        let _ = nodes[node].persist();
        let mut rest = Vec::new();
        for m in nodes[node].take_messages() {
            if keep(&m) {
                nodes[(m.to() - 1) as usize].step(m);
            } else {
                rest.push(m);
            }
        }
        rest
    }

    fn deliver(nodes: &mut [RaftNode], msgs: Vec<Message>) {
        for m in msgs {
            nodes[(m.to() - 1) as usize].step(m);
        }
    }

    #[test]
    fn strong_ordering_answers_a_follower_proposal_only_once_its_entry_committed() {
        let mut nodes = strong_cluster();
        let id = CommandId { client: 7, seq: 1 };
        nodes[1].propose_fast(7, 1, b"k=v".to_vec()).unwrap();
        pump_net(&mut nodes, None, 6);
        assert!(collect_committed(&mut nodes).is_empty(), "no quorum yet");
        // The leader orders the command and its accept completes the
        // proposer's fast quorum — which by itself answers nothing now.
        nodes[0].tick();
        nodes[0].tick();
        assert_eq!(nodes[0].fast_index_of(id), Some(2));
        let rest = deliver_kind(&mut nodes, 0, |m| {
            matches!(m, Message::FastAcceptResp { .. })
        });
        assert!(
            collect_committed(&mut nodes).is_empty(),
            "the quorum is not enough"
        );
        assert!(nodes[1].fast_is_pending(id), "waiting for the entry");
        assert_eq!(nodes[0].commit_index(), 1, "entry written, not replicated");
        // Replicated, acknowledged durably, committed: the proposer learns the
        // commit and answers.
        deliver(&mut nodes, rest);
        pump_net(&mut nodes, None, 8);
        assert_eq!(collect_committed(&mut nodes), vec![id]);
        assert!(!nodes[1].fast_is_pending(id));
        assert!(nodes[1].commit_index() >= 2);
        assert_eq!(nodes[0].commit_index(), 2);
    }

    #[test]
    fn strong_ordering_answers_a_leader_proposal_and_its_retries_at_commit() {
        let mut nodes = strong_cluster();
        let id = CommandId { client: 9, seq: 1 };
        nodes[0].propose_fast(9, 1, b"k=v".to_vec()).unwrap();
        pump_net(&mut nodes, None, 6);
        assert!(
            collect_committed(&mut nodes).is_empty(),
            "accepts from a majority are not enough on the leader either"
        );
        assert!(nodes[0].fast_is_pending(id));
        nodes[0].tick();
        nodes[0].tick();
        assert_eq!(nodes[0].fast_index_of(id), Some(2));
        // A retry while the entry is uncommitted waits like the original.
        nodes[0].propose_fast(9, 1, b"k=v".to_vec()).unwrap();
        assert!(collect_committed(&mut nodes).is_empty());
        assert!(nodes[0].fast_is_pending(id));
        pump_net(&mut nodes, None, 8);
        assert_eq!(collect_committed(&mut nodes), vec![id], "answered once");
        assert!(!nodes[0].fast_is_pending(id));
        // A retry after the commit is answered at once, like any resolved id.
        nodes[0].propose_fast(9, 1, b"k=v".to_vec()).unwrap();
        assert_eq!(collect_committed(&mut nodes), vec![id]);
        // By default the same retry was answered before the entry committed:
        // the fast quorum alone is the answer.
        let mut nodes = fast_cluster();
        nodes[0].propose_fast(9, 1, b"k=v".to_vec()).unwrap();
        pump_net(&mut nodes, None, 6);
        assert_eq!(
            collect_committed(&mut nodes),
            vec![id],
            "default: the quorum is the answer"
        );
        assert_eq!(nodes[0].commit_index(), 1, "nothing was even ordered yet");
    }

    #[test]
    fn strong_ordering_requires_fast_mode() {
        let err = Config::new(1, vec![1]).with_fast_order_before_ack(true);
        assert!(err.validate().is_err());
        assert!(err.with_fast_mode(true).validate().is_ok());
    }

    // ------------------------------------------------------------------
    // Leader transfer
    // ------------------------------------------------------------------

    /// Deliver everything until nothing is in flight, syncing first so that
    /// durability-gated messages (votes, follower responses) are released
    /// before each outbox is read — `pump` takes before it syncs and so can
    /// stop one round too early for an election's vote traffic. Traffic
    /// touching `skip` is dropped.
    fn pump_net(nodes: &mut [RaftNode], skip: Option<u64>, rounds: usize) {
        for _ in 0..rounds {
            let mut any = false;
            for i in 0..nodes.len() {
                let _ = nodes[i].persist();
                let msgs = nodes[i].take_messages();
                any |= !msgs.is_empty();
                for m in msgs {
                    if skip.is_some_and(|s| m.to() == s || m.from() == s) {
                        continue;
                    }
                    nodes[(m.to() - 1) as usize].step(m);
                }
            }
            if !any {
                return;
            }
        }
    }

    fn pump_skipping(nodes: &mut [RaftNode], skip: u64, rounds: usize) {
        pump_net(nodes, Some(skip), rounds);
    }

    fn transfers_to(msgs: &[Message], to: u64) -> usize {
        msgs.iter()
            .filter(|m| matches!(m, Message::TransferLeader { .. }) && m.to() == to)
            .count()
    }

    fn pre_vote(from: u64, to: u64, term: u64, last_log_index: u64, last_log_term: u64) -> Message {
        Message::PreVote {
            term,
            from,
            to,
            last_log_index,
            last_log_term,
        }
    }

    fn pre_vote_verdict(node: &mut RaftNode, msg: Message) -> (bool, u64) {
        node.step(msg);
        let out = node.take_messages();
        let Some(Message::PreVoteResp { rejected, term, .. }) = out.first() else {
            panic!("no pre-vote answer: {out:?}");
        };
        (!*rejected, *term)
    }

    #[test]
    fn leader_transfer_hands_over_to_an_up_to_date_follower() {
        let mut nodes = fast_cluster();
        assert!(nodes[0].is_leader());
        nodes[0].transfer_leader(3).unwrap();
        assert_eq!(nodes[0].transfer_target(), Some(3));
        // Every new command is refused with the target as the place to go;
        // reads are not commands and stay served.
        for err in [
            nodes[0].propose(b"x".to_vec()).unwrap_err(),
            nodes[0].propose_batch(vec![b"x".to_vec()]).unwrap_err(),
            nodes[0]
                .propose_conf_change(ConfChange::add_learner(4))
                .unwrap_err(),
            nodes[0].propose_fast(1, 1, b"x".to_vec()).unwrap_err(),
        ] {
            assert_eq!(
                err,
                Error::NotLeader {
                    leader_hint: Some(3)
                }
            );
        }
        assert!(nodes[0].read_index(7).is_ok());
        // Phase 1 goes to the bystander before the target can ask it for a
        // vote; the target, already caught up, is told at once (phase 2).
        let msgs = nodes[0].take_messages();
        assert_eq!(transfers_to(&msgs, 2), 2, "phase 1 and phase 2");
        assert_eq!(transfers_to(&msgs, 3), 1, "phase 2 only");
        for m in msgs {
            nodes[(m.to() - 1) as usize].step(m);
        }
        let target_out = nodes[2].take_messages();
        assert_eq!(nodes[2].role(), Role::PreCandidate);
        assert_eq!(
            target_out
                .iter()
                .filter(|m| matches!(m, Message::PreVote { .. }))
                .count(),
            2
        );
        assert!(target_out
            .iter()
            .filter(|m| matches!(m, Message::PreVote { .. }))
            .all(|m| m.term() == 2));
        for m in target_out {
            nodes[(m.to() - 1) as usize].step(m);
        }
        pump_net(&mut nodes, None, 10);
        assert!(nodes[2].is_leader(), "the target now leads");
        assert_eq!(nodes[2].term(), 2);
        assert_eq!(nodes[0].role(), Role::Follower);
        assert_eq!(nodes[0].leader_id(), Some(3));
        assert_eq!(nodes[1].leader_id(), Some(3));
        assert_eq!(nodes[0].transfer_target(), None);
        // The handover cost no availability for what was already committed.
        assert_eq!(nodes[2].commit_index(), 2, "new leader's no-op committed");
        nodes[2].propose(b"after".to_vec()).unwrap();
        pump_net(&mut nodes, None, 8);
        // Commit reaches a follower whose ack was still in flight when the
        // quorum formed with the next heartbeat, as always.
        nodes[2].tick();
        nodes[2].tick();
        pump_net(&mut nodes, None, 8);
        apply_all(&mut nodes);
        assert!(nodes.iter().all(|n| n.commit_index() == 3));
    }

    #[test]
    fn leader_transfer_waits_for_a_lagging_target_and_gives_up_in_time() {
        let mut nodes = fast_cluster();
        // Node 3 misses two commands; its acknowledgement is held back.
        nodes[0].propose(b"a".to_vec()).unwrap();
        nodes[0].propose(b"b".to_vec()).unwrap();
        pump_skipping(&mut nodes, 3, 4);
        assert_eq!(nodes[0].commit_index(), 3);
        assert_eq!(nodes[0].match_index_debug(3), Some(1));
        nodes[0].transfer_leader(3).unwrap();
        let msgs = nodes[0].take_messages();
        assert_eq!(transfers_to(&msgs, 2), 1, "phase 1 to the bystander");
        assert_eq!(transfers_to(&msgs, 3), 0, "nothing to the target yet");
        assert!(msgs
            .iter()
            .any(|m| matches!(m, Message::AppendEntries { .. }) && m.to() == 3));
        assert_eq!(
            nodes[0].propose(b"x".to_vec()).unwrap_err(),
            Error::NotLeader {
                leader_hint: Some(3)
            }
        );
        // The target stays unreachable for a whole window: the leader gives
        // up and appends again. Nothing was announced to the target.
        let window = nodes[0].config().election_tick;
        for _ in 0..window {
            nodes[0].tick();
            pump_skipping(&mut nodes, 3, 3);
        }
        assert!(nodes[0].is_leader());
        assert_eq!(nodes[0].transfer_target(), None);
        assert!(nodes[0].propose(b"c".to_vec()).is_ok(), "window closed");
        assert_eq!(nodes[0].transfer_target(), None);
        // Reconnected: a fresh transfer replicates the log to it first, and
        // the announcement only follows its acknowledgement.
        nodes[0].transfer_leader(3).unwrap();
        let msgs = nodes[0].take_messages();
        assert_eq!(transfers_to(&msgs, 3), 0);
        for m in msgs {
            nodes[(m.to() - 1) as usize].step(m);
        }
        pump_net(&mut nodes, None, 6);
        assert_eq!(nodes[0].match_index_debug(3), Some(4));
        assert_eq!(nodes[0].transfer_target(), Some(3), "not announced yet");
        assert!(!nodes[2].is_leader());
        nodes[0].tick();
        let msgs = nodes[0].take_messages();
        assert_eq!(transfers_to(&msgs, 3), 1, "phase 2 after the catch-up");
        for m in msgs {
            nodes[(m.to() - 1) as usize].step(m);
        }
        pump_net(&mut nodes, None, 10);
        assert!(nodes[2].is_leader());
        assert_eq!(nodes[0].leader_id(), Some(3));
        assert_eq!(nodes[0].transfer_target(), None);
    }

    #[test]
    fn followers_grant_the_transfer_targets_pre_vote_only_inside_the_window() {
        let mut nodes = fast_cluster();
        // No transfer: a peer's pre-vote is refused while the leader is heard from.
        assert_eq!(
            pre_vote_verdict(&mut nodes[1], pre_vote(3, 2, 2, 1, 1)),
            (false, 1)
        );
        // The leader announces a transfer to 3.
        nodes[1].step(Message::TransferLeader {
            term: 1,
            from: 1,
            to: 2,
            target: 3,
        });
        assert_eq!(nodes[1].transfer_window, Some((1, 3, nodes[1].tick + 10)));
        assert_eq!(nodes[1].leader_id(), Some(1));
        // The target is granted — with the probed term echoed — the instant it asks.
        assert_eq!(
            pre_vote_verdict(&mut nodes[1], pre_vote(3, 2, 2, 1, 1)),
            (true, 2)
        );
        // Nobody else is: the window names one target.
        assert_eq!(
            pre_vote_verdict(&mut nodes[1], pre_vote(1, 2, 2, 1, 1)),
            (false, 1)
        );
        // And the log check still applies to the target itself.
        assert_eq!(
            pre_vote_verdict(&mut nodes[1], pre_vote(3, 2, 2, 0, 0)),
            (false, 1)
        );
        // A transfer from anyone but the leader of our term is not a window.
        nodes[1].step(Message::TransferLeader {
            term: 1,
            from: 3,
            to: 2,
            target: 3,
        });
        assert_eq!(nodes[1].transfer_window, Some((1, 3, nodes[1].tick + 10)));
        // Past the deadline the window is void: the same pre-vote is refused.
        nodes[1].transfer_window = Some((1, 3, nodes[1].tick));
        assert_eq!(
            pre_vote_verdict(&mut nodes[1], pre_vote(3, 2, 2, 1, 1)),
            (false, 1)
        );
        assert_eq!(nodes[1].transfer_window, None);
    }

    #[test]
    fn leader_consents_to_the_announced_targets_pre_vote_and_nobody_else() {
        let mut nodes = fast_cluster();
        assert_eq!(
            pre_vote_verdict(&mut nodes[0], pre_vote(3, 1, 2, 1, 1)),
            (false, 1)
        );
        nodes[0].transfer_leader(2).unwrap();
        let _ = nodes[0].take_messages();
        // Not the target.
        assert_eq!(
            pre_vote_verdict(&mut nodes[0], pre_vote(3, 1, 2, 1, 1)),
            (false, 1)
        );
        // The target, with an up-to-date log: the leader's own consent, which
        // is what makes a two-node cluster able to hand over at all.
        assert_eq!(
            pre_vote_verdict(&mut nodes[0], pre_vote(2, 1, 2, 1, 1)),
            (true, 2)
        );
        // Still subject to the log check.
        assert_eq!(
            pre_vote_verdict(&mut nodes[0], pre_vote(2, 1, 2, 0, 0)),
            (false, 1)
        );
        assert!(nodes[0].is_leader(), "a pre-vote never deposes anyone");
        // The consent ends with the window.
        for _ in 0..nodes[0].config().election_tick {
            nodes[0].tick();
            let _ = nodes[0].take_messages();
        }
        assert_eq!(nodes[0].transfer_target(), None);
        assert_eq!(
            pre_vote_verdict(&mut nodes[0], pre_vote(2, 1, 2, 1, 1)),
            (false, 1)
        );
        // The real vote request does depose: term 2 makes this node a voter.
        nodes[0].step(Message::RequestVote {
            term: 2,
            from: 2,
            to: 1,
            last_log_index: 1,
            last_log_term: 1,
        });
        assert_eq!(nodes[0].role(), Role::Follower);
        // A vote is released only once durable.
        nodes[0].persist().unwrap();
        let out = nodes[0].take_messages();
        assert!(matches!(
            out.first(),
            Some(Message::RequestVoteResp {
                rejected: false,
                term: 2,
                ..
            })
        ));
    }

    #[test]
    fn transfer_refuses_non_voters_and_followers_but_not_the_leader_itself() {
        let mut nodes = fast_cluster();
        assert!(matches!(
            nodes[0].transfer_leader(4).unwrap_err(),
            Error::InvalidConfig(_)
        ));
        assert_eq!(nodes[0].transfer_target(), None);
        assert!(nodes[0].transfer_leader(1).is_ok());
        assert_eq!(nodes[0].transfer_target(), None);
        assert_eq!(
            nodes[1].transfer_leader(3).unwrap_err(),
            Error::NotLeader {
                leader_hint: Some(1)
            }
        );
    }

    // ------------------------------------------------------------------
    // Invariant assertions: each one is shown to catch the violation it
    // names. An assertion that cannot fail is decoration.
    // ------------------------------------------------------------------

    /// I3: the applier may not report an index beyond the commit point.
    #[test]
    fn applying_beyond_the_commit_index_halts() {
        let mut node = single_leader();
        let commit = node.commit_index();
        assert_eq!(node.applied_index(), commit);
        node.apply_ack(commit + 1);
        match node.halted() {
            Some(Error::Invariant(s)) => assert!(s.contains("I3"), "{s}"),
            other => panic!("expected an I3 violation, got {other:?}"),
        }
        assert_eq!(
            node.applied_index(),
            commit,
            "the bogus index was not taken"
        );
    }

    /// I1: a run that skips an index, or starts past where the applier left
    /// off, is not a history every replica can agree on.
    #[test]
    fn a_non_contiguous_run_is_refused() {
        let e = |i: u64| Entry::normal(i, 1, vec![]);
        assert!(contiguous_run(5, &[e(5), e(6), e(7)]));
        assert!(contiguous_run(5, &[e(5)]));
        assert!(
            !contiguous_run(5, &[]),
            "an empty run is handled by the caller, not ordered here"
        );
        assert!(!contiguous_run(5, &[e(5), e(7)]), "a gap");
        assert!(!contiguous_run(5, &[e(6), e(7)]), "starts past `from`");
        assert!(!contiguous_run(5, &[e(5), e(5)]), "a repeat");
        assert!(!contiguous_run(5, &[e(6), e(5)]), "out of order");
    }

    /// I4: leadership requires this node's own vote in this term.
    #[test]
    fn becoming_leader_without_our_own_vote_is_refused() {
        // Pre-vote off: with no peers to answer, a pre-vote candidate never
        // reaches the real election, and this test needs the Candidate state.
        let mut node = RaftNode::new(
            Config::new(1, vec![1, 2, 3])
                .with_pre_vote(false)
                .with_lease_read(false),
            Box::new(MemLogStore::new()),
        )
        .unwrap();
        for _ in 0..60 {
            node.tick();
            if node.role() == Role::Candidate {
                break;
            }
        }
        assert_eq!(node.role(), Role::Candidate);
        node.voted_for = None;
        match node.become_leader() {
            Err(Error::Invariant(s)) => assert!(s.contains("I4"), "{s}"),
            other => panic!("expected an I4 violation, got {other:?}"),
        }
        assert_ne!(node.role(), Role::Leader);
    }

    /// I4: a node already leading is not installed a second time.
    #[test]
    fn a_second_leadership_in_the_same_term_is_refused() {
        let mut node = single_leader();
        assert!(node.is_leader());
        match node.become_leader() {
            Err(Error::Invariant(s)) => assert!(s.contains("I4"), "{s}"),
            other => panic!("expected an I4 violation, got {other:?}"),
        }
    }

    /// I2: a fast answer needs a leader-backed quorum or a committed ordering
    /// entry. Neither is present here, so the answer must not go out.
    #[test]
    fn a_fast_answer_without_a_quorum_or_an_ordering_commit_halts() {
        let mut node = single_leader();
        let id = CommandId { client: 7, seq: 1 };
        node.fast_proposing.insert(
            id,
            FastProposal {
                rec: FastRecord {
                    id,
                    term: node.term(),
                    data: b"x".to_vec(),
                },
                acks: HashSet::new(),
                leader_acked: false,
                own_lsn: 0,
                awaiting_own: false,
            },
        );
        node.finish_fast_proposal(&id);
        match node.halted() {
            Some(Error::Invariant(s)) => assert!(s.contains("I2"), "{s}"),
            other => panic!("expected an I2 violation, got {other:?}"),
        }
        assert!(
            node.fast_committed_out.is_empty(),
            "the client was not answered"
        );
    }
}
