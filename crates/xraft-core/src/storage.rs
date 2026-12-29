use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use crate::error::{Error, Result};
use crate::membership::Membership;
use crate::message::Entry;

/// Log sequence number. Assigned by the store to every write; durability is
/// tracked in Lsn order, so `sync(n)` makes every write with `lsn <= n` durable.
pub type Lsn = u64;

/// State that must be durable before the node responds to any RPC.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct HardState {
    pub term: u64,
    pub vote: Option<u64>,
    /// Latest known commit index. Persisting it avoids re-applying entries after
    /// a restart; safety does not depend on it.
    pub commit: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SnapshotMeta {
    /// Index of the last entry covered by the snapshot (all entries `<= index` are
    /// represented by the snapshot data and no longer in the log).
    pub index: u64,
    pub term: u64,
    /// Membership as of `index`: the latest configuration entry at or before it.
    pub membership: Membership,
    /// CRC-32C (Castagnoli) over the snapshot bytes, stamped by the store that
    /// wrote them. `0` means unverified (an older snapshot). A follower
    /// refuses to install bytes that do not match; a node whose own snapshot
    /// fails the check on restore halts instead of applying it.
    pub crc32c: u32,
}

/// One instrumented operation: cumulative calls and wall nanoseconds.
#[derive(Debug, Default)]
pub struct Counter {
    pub calls: AtomicU64,
    pub ns: AtomicU64,
}

impl Counter {
    /// Start timing one call: the returned guard records the wall time and the
    /// call when dropped, so a method body needs only `let _t = c.start();` at
    /// its top — every early return is counted too. Relaxed ordering: these are
    /// diagnostics, never a synchronization edge.
    pub fn start(&self) -> CallGuard<'_> {
        CallGuard {
            counter: self,
            start: Instant::now(),
        }
    }

    /// Add a measured span without counting a call (breakdowns of a method
    /// that is already counted as a whole).
    pub fn add_ns(&self, ns: u64) {
        self.ns.fetch_add(ns, Ordering::Relaxed);
    }
}

/// Records one call into its [`Counter`] on drop. See [`Counter::start`].
pub struct CallGuard<'a> {
    counter: &'a Counter,
    start: Instant,
}

impl Drop for CallGuard<'_> {
    fn drop(&mut self) {
        self.counter
            .ns
            .fetch_add(self.start.elapsed().as_nanos() as u64, Ordering::Relaxed);
        self.counter.calls.fetch_add(1, Ordering::Relaxed);
    }
}

/// Operation names of [`StoreStats`], in snapshot order.
pub const STORE_OPS: [&str; 9] = [
    "append",
    "hard_state",
    "entries",
    "term",
    "prepare",
    "mark_durable",
    "meta",
    "fast",
    "snapshot",
];

/// Breakdown names of [`StoreStats`], in snapshot order. Nanoseconds only.
pub const STORE_PARTS: [&str; 7] = [
    "append_lock",
    "append_encode",
    "entries_lock",
    "entries_io",
    "prepare_lock",
    "prepare_flush",
    "prepare_hand",
];

/// Per-store instrumentation: cumulative calls and nanoseconds per `LogStore`
/// operation, plus lock / encode / flush breakdowns of the hot paths.
///
/// A store hands its `Arc<StoreStats>` to the runtime through [`LogStore::stats`];
/// the runtime aggregates registered stores only when metrics are scraped, so
/// the hot path pays nothing beyond the counters themselves. A per-group store
/// keeps one per group; a shared durability domain keeps one **per domain** —
/// every member's view returns the same Arc, which is exactly the aggregation
/// an attribution needs: several workers, one lock.
///
/// `append` counts `truncate_and_append` (the plain `append` is a two-line
/// delegate into it). `meta` lumps the trivial pure reads (`durable_lsn`,
/// `first_index`, `last_index`, `hard_state`, `snapshot_meta`); `fast` and
/// `snapshot` lump the low-frequency paths. A store with no domain lock leaves
/// the `*_lock` breakdowns at zero — that zero is itself the control group.
#[derive(Debug, Default)]
pub struct StoreStats {
    pub append: Counter,
    pub hard_state: Counter,
    pub entries: Counter,
    pub term: Counter,
    pub prepare: Counter,
    pub mark_durable: Counter,
    pub meta: Counter,
    pub fast: Counter,
    pub snapshot: Counter,
    /// Waiting for the write lock inside `truncate_and_append`.
    pub append_lock_ns: AtomicU64,
    /// Encoding the batch before taking that lock.
    pub append_encode_ns: AtomicU64,
    /// Waiting for the read lock inside `entries`.
    pub entries_lock_ns: AtomicU64,
    /// Positional reads plus decode inside `entries`.
    pub entries_io_ns: AtomicU64,
    /// Waiting for the write lock inside `prepare_sync`.
    pub prepare_lock_ns: AtomicU64,
    /// The `write` syscalls of the buffer flush, under the write lock.
    pub prepare_flush_ns: AtomicU64,
    /// Handing work to the IO side: queue lock plus batch construction.
    pub prepare_hand_ns: AtomicU64,
}

impl StoreStats {
    pub fn snapshot(&self) -> StoreStatsSnapshot {
        let r = |c: &Counter| {
            (
                c.calls.load(Ordering::Relaxed),
                c.ns.load(Ordering::Relaxed),
            )
        };
        let n = |a: &AtomicU64| a.load(Ordering::Relaxed);
        StoreStatsSnapshot {
            ops: [
                r(&self.append),
                r(&self.hard_state),
                r(&self.entries),
                r(&self.term),
                r(&self.prepare),
                r(&self.mark_durable),
                r(&self.meta),
                r(&self.fast),
                r(&self.snapshot),
            ],
            parts: [
                n(&self.append_lock_ns),
                n(&self.append_encode_ns),
                n(&self.entries_lock_ns),
                n(&self.entries_io_ns),
                n(&self.prepare_lock_ns),
                n(&self.prepare_flush_ns),
                n(&self.prepare_hand_ns),
            ],
        }
    }
}

/// A plain copy of one store's counters at one instant.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct StoreStatsSnapshot {
    /// `(calls, ns)` per operation, in [`STORE_OPS`] order.
    pub ops: [(u64, u64); 9],
    /// Nanoseconds per breakdown, in [`STORE_PARTS`] order.
    pub parts: [u64; 7],
}

impl StoreStatsSnapshot {
    /// Field-wise sum, for aggregating several stores of one process.
    pub fn merge(&mut self, o: &StoreStatsSnapshot) {
        for (a, b) in self.ops.iter_mut().zip(&o.ops) {
            a.0 += b.0;
            a.1 += b.1;
        }
        for (a, b) in self.parts.iter_mut().zip(&o.parts) {
            *a += b;
        }
    }
}

/// Log + hard state + snapshot abstraction.
///
/// # Durability contract
///
/// Writes are *buffered*: they update the visible state immediately and return
/// the Lsn they were assigned. Nothing is guaranteed to survive a crash until
/// the write's Lsn has been made durable — either through the blocking
/// [`LogStore::sync`], or by handing the work to an IO thread with
/// [`LogStore::prepare_sync`] / [`LogStore::mark_durable`]. Durability advances
/// in Lsn order; one fsync may cover many writes (group commit).
///
/// # Indexing
///
/// Entries start at 1; `first_index()` moves forward after a snapshot.
pub trait LogStore: Send + 'static {
    /// Append entries that must start at `last_index() + 1`.
    fn append(&mut self, entries: Vec<Entry>) -> Result<Lsn>;
    /// Delete everything from `from` onwards, then append `entries`, which must
    /// start at `from` and be contiguous. `entries` may be empty (pure truncation).
    fn truncate_and_append(&mut self, from: u64, entries: Vec<Entry>) -> Result<Lsn>;
    fn set_hard_state(&mut self, hs: HardState) -> Result<Lsn>;
    /// Persist a snapshot covering `meta.index`, drop log entries `<= meta.index`,
    /// and keep entries after it. Returns the Lsn of the snapshot write.
    ///
    /// `meta.index` may lie past `last_index()` — a lagging follower whose log is
    /// a prefix of the leader's image — in which case the log becomes empty and
    /// ends at the snapshot, exactly as after a reopen. An index below the current
    /// snapshot's is refused with [`Error::OutOfRange`]; the same index again is
    /// an idempotent replace. Hard state and unresolved fast records survive
    /// every install.
    fn install_snapshot(&mut self, meta: SnapshotMeta, data: &[u8]) -> Result<Lsn>;
    /// Hand the pending durability work to an IO thread.
    ///
    /// Flushes what can be flushed on the caller's side (buffered bytes to the
    /// OS) and returns the operations that make every write up to the returned
    /// Lsn durable — typically `fsync`s. `None` when nothing is pending. The
    /// caller runs the batch elsewhere and reports completion with
    /// [`LogStore::mark_durable`]. Until then [`LogStore::durable_lsn`] must
    /// not advance.
    ///
    /// **A newer batch supersedes an older one of the same store**: a driver
    /// that queues several may run only the newest, because one fsync covers
    /// everything written before it. Running the newest batch must therefore
    /// make *every* write up to its Lsn durable, including those an older,
    /// discarded batch was handed.
    fn prepare_sync(&mut self) -> Result<Option<SyncBatch>>;
    /// Every write with `lsn <= lsn` is durable.
    fn mark_durable(&mut self, lsn: Lsn);
    /// Block until every write with `lsn <= target` is durable. Idempotent.
    fn sync(&mut self, target: Lsn) -> Result<()> {
        while self.durable_lsn() < target {
            match self.prepare_sync()? {
                Some(batch) => {
                    let lsn = batch.run()?;
                    self.mark_durable(lsn);
                }
                None => break,
            }
        }
        Ok(())
    }
    /// Highest Lsn known to be durable.
    fn durable_lsn(&self) -> Lsn;

    // Reads reflect the buffered (current) state.
    fn first_index(&self) -> u64;
    fn last_index(&self) -> Result<u64>;
    /// Term of `index`, or `None` if the index is not retained.
    /// Takes `&mut self` because file-backed stores seek and may flush buffered
    /// bytes before reading.
    fn term(&mut self, index: u64) -> Result<Option<u64>>;
    /// Entries in `[lo, hi)`, at most `max` of them. `lo < first_index()` is an error.
    fn entries(&mut self, lo: u64, hi: u64, max: usize) -> Result<Vec<Entry>>;
    fn hard_state(&self) -> HardState;
    fn snapshot_meta(&self) -> Option<SnapshotMeta>;
    /// The whole current snapshot. Whole-buffer stores serve it from memory;
    /// file-backed stores read the file. Prefer the streaming methods below on
    /// any path that runs per group or per chunk.
    fn snapshot_data(&self) -> Result<Arc<[u8]>>;

    // Streaming snapshots (Step 7). Every default is written in terms of the
    // whole-buffer methods, so a store that only implements `install_snapshot`
    // and `snapshot_data` is already correct; file-backed stores override them
    // to keep snapshot bytes on disk.
    /// A sink to write a new snapshot `meta` into in pieces: the applier
    /// serializes into it, a follower pours the leader's chunks into it.
    fn snapshot_sink(&mut self, _meta: &SnapshotMeta) -> Result<Box<dyn SnapshotSink + Send>> {
        Ok(Box::new(VecSink::default()))
    }
    /// Make a fully written sink the current snapshot, same contract as
    /// [`LogStore::install_snapshot`]: logical state now, durability with the
    /// next `prepare_sync` batch. Bytes that do not match `meta.crc32c` (when
    /// it is not `0`) are refused with [`Error::ChecksumMismatch`]; otherwise
    /// the sink's own checksum is stamped into the meta.
    fn commit_snapshot_sink(
        &mut self,
        meta: SnapshotMeta,
        sink: Box<dyn SnapshotSink + Send>,
    ) -> Result<Lsn> {
        let crc = sink.checksum();
        if meta.crc32c != 0 && meta.crc32c != crc {
            return Err(Error::ChecksumMismatch);
        }
        let data = VecSink::finish(sink)?;
        let meta = SnapshotMeta {
            crc32c: crc,
            ..meta
        };
        self.install_snapshot(meta, &data)
    }
    /// Sequential reader over the current snapshot, for the applier's restore.
    /// Only called when [`LogStore::snapshot_meta`] is `Some`.
    fn snapshot_reader(&self) -> Result<Box<dyn SnapshotReader + Send>> {
        Ok(Box::new(SliceReader::new(self.snapshot_data()?)))
    }
    /// Size of the current snapshot in bytes.
    fn snapshot_len(&self) -> Result<u64> {
        Ok(self.snapshot_data()?.len() as u64)
    }
    /// Read up to `buf.len()` bytes of the current snapshot starting at
    /// `offset` into `buf`; returns the number read (short only at the end).
    fn snapshot_range(&self, offset: u64, buf: &mut [u8]) -> Result<usize> {
        let data = self.snapshot_data()?;
        let start = (offset as usize).min(data.len());
        let n = buf.len().min(data.len() - start);
        buf[..n].copy_from_slice(&data[start..start + n]);
        Ok(n)
    }

    // Fast Mode (see `fast.rs`): a durable, unordered log of accepted commands.
    /// Record an accepted command; buffered like every other write, durable at
    /// the returned Lsn. Accepting the same id twice is idempotent.
    fn fast_append(&mut self, rec: &crate::FastRecord) -> Result<Lsn>;
    /// Fast records not yet resolved, in the buffered (current) state.
    fn fast_unresolved(&self) -> Vec<crate::FastRecord>;
    /// Mark records resolved: their ordering entry has committed, so the
    /// store may drop them at its next compaction. Returns the Lsn of whatever
    /// write this caused, or `0` when resolution is kept in memory only.
    fn fast_resolve(&mut self, ids: &[crate::CommandId]) -> Result<Lsn>;
    /// This store's instrumentation, if any. The runtime registers the Arc when
    /// the group opens and reads it only when metrics are scraped — never on the
    /// hot path. Stores sharing one durability domain return the same Arc; the
    /// aggregator deduplicates by pointer identity.
    fn stats(&self) -> Option<Arc<StoreStats>> {
        None
    }
}

/// Durable work for an IO thread, produced by [`LogStore::prepare_sync`].
///
/// Running the batch's operations in order makes every store write up to
/// [`SyncBatch::lsn`] durable. The operations only touch file handles and paths
/// captured by value, so they can move to another thread while the store itself
/// stays owned by its single writer.
pub struct SyncBatch {
    lsn: Lsn,
    /// Durability domain this batch belongs to, when several stores share one.
    /// `None` means the batch makes only its own store durable, so a driver may
    /// coalesce batches of one store but never across stores. `Some(id)` means
    /// every store of domain `id` shares one LSN space and one physical log:
    /// running the domain's newest batch makes every member's writes up to that
    /// Lsn durable, so a driver may drop all but that one — and must still tell
    /// the members whose batches it dropped that their writes are durable.
    domain: Option<u64>,
    ops: Vec<Box<dyn FnOnce() -> Result<()> + Send>>,
}

impl SyncBatch {
    pub fn new(lsn: Lsn) -> Self {
        SyncBatch {
            lsn,
            domain: None,
            ops: Vec::new(),
        }
    }

    /// A batch of a shared durability domain. See [`SyncBatch::domain`].
    pub fn with_domain(lsn: Lsn, domain: u64) -> Self {
        SyncBatch {
            lsn,
            domain: Some(domain),
            ops: Vec::new(),
        }
    }

    pub fn domain(&self) -> Option<u64> {
        self.domain
    }

    pub fn lsn(&self) -> Lsn {
        self.lsn
    }

    pub fn push(&mut self, op: impl FnOnce() -> Result<()> + Send + 'static) {
        self.ops.push(Box::new(op));
    }

    /// Number of operations, for diagnostics.
    pub fn len(&self) -> usize {
        self.ops.len()
    }

    pub fn is_empty(&self) -> bool {
        self.ops.is_empty()
    }

    /// Run every operation in order. A failure aborts the rest and surfaces the
    /// IO error; the store must then be treated as failed.
    pub fn run(self) -> Result<Lsn> {
        for op in self.ops {
            op()?;
        }
        Ok(self.lsn)
    }
}

impl std::fmt::Debug for SyncBatch {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SyncBatch")
            .field("lsn", &self.lsn)
            .field("ops", &self.ops.len())
            .finish()
    }
}

/// Lets a boxed store — typically `Box<dyn LogStore>` chosen at runtime — be
/// wrapped by [`crate::LogCache`] or handed to a node unchanged. Trait-object
/// method calls go through the vtable directly; `dyn LogStore` itself does not
/// implement `LogStore`.
impl LogStore for Box<dyn LogStore> {
    fn append(&mut self, entries: Vec<Entry>) -> Result<Lsn> {
        (**self).append(entries)
    }
    fn truncate_and_append(&mut self, from: u64, entries: Vec<Entry>) -> Result<Lsn> {
        (**self).truncate_and_append(from, entries)
    }
    fn set_hard_state(&mut self, hs: HardState) -> Result<Lsn> {
        (**self).set_hard_state(hs)
    }
    fn install_snapshot(&mut self, meta: SnapshotMeta, data: &[u8]) -> Result<Lsn> {
        (**self).install_snapshot(meta, data)
    }
    fn prepare_sync(&mut self) -> Result<Option<SyncBatch>> {
        (**self).prepare_sync()
    }
    fn mark_durable(&mut self, lsn: Lsn) {
        (**self).mark_durable(lsn)
    }
    fn durable_lsn(&self) -> Lsn {
        (**self).durable_lsn()
    }
    fn first_index(&self) -> u64 {
        (**self).first_index()
    }
    fn last_index(&self) -> Result<u64> {
        (**self).last_index()
    }
    fn term(&mut self, index: u64) -> Result<Option<u64>> {
        (**self).term(index)
    }
    fn entries(&mut self, lo: u64, hi: u64, max: usize) -> Result<Vec<Entry>> {
        (**self).entries(lo, hi, max)
    }
    fn hard_state(&self) -> HardState {
        (**self).hard_state()
    }
    fn snapshot_meta(&self) -> Option<SnapshotMeta> {
        (**self).snapshot_meta()
    }
    fn snapshot_data(&self) -> Result<Arc<[u8]>> {
        (**self).snapshot_data()
    }
    fn snapshot_sink(&mut self, meta: &SnapshotMeta) -> Result<Box<dyn SnapshotSink + Send>> {
        (**self).snapshot_sink(meta)
    }
    fn commit_snapshot_sink(
        &mut self,
        meta: SnapshotMeta,
        sink: Box<dyn SnapshotSink + Send>,
    ) -> Result<Lsn> {
        (**self).commit_snapshot_sink(meta, sink)
    }
    fn snapshot_reader(&self) -> Result<Box<dyn SnapshotReader + Send>> {
        (**self).snapshot_reader()
    }
    fn snapshot_len(&self) -> Result<u64> {
        (**self).snapshot_len()
    }
    fn snapshot_range(&self, offset: u64, buf: &mut [u8]) -> Result<usize> {
        (**self).snapshot_range(offset, buf)
    }
    fn fast_append(&mut self, rec: &crate::FastRecord) -> Result<Lsn> {
        (**self).fast_append(rec)
    }
    fn fast_unresolved(&self) -> Vec<crate::FastRecord> {
        (**self).fast_unresolved()
    }
    fn fast_resolve(&mut self, ids: &[crate::CommandId]) -> Result<Lsn> {
        (**self).fast_resolve(ids)
    }
    fn stats(&self) -> Option<Arc<StoreStats>> {
        (**self).stats()
    }
}

// ---------------------------------------------------------------------------
// Streaming snapshot plumbing
// ---------------------------------------------------------------------------

/// Where a snapshot is written in pieces: the applier serializes the state
/// machine into one, a follower pours the leader's chunks into one. A store
/// hands out its own sink from [`LogStore::snapshot_sink`] and recognises it
/// again in [`LogStore::commit_snapshot_sink`]; the in-memory default is
/// [`VecSink`].
pub trait SnapshotSink: Send {
    fn write_all(&mut self, data: &[u8]) -> Result<()>;
    /// Bytes written so far.
    fn written(&self) -> u64;
    /// CRC-32C over everything written so far; `0` from sinks that do not
    /// compute it (the store then leaves `SnapshotMeta::crc32c` at `0`).
    fn checksum(&self) -> u32 {
        0
    }
    fn as_any_mut(&mut self) -> &mut dyn std::any::Any;
}

/// Sequential reader over a stored snapshot, handed to
/// [`crate::StateMachine::restore_from`] one piece at a time.
pub trait SnapshotReader: Send {
    /// Pull up to `buf.len()` bytes into `buf`; `Ok(0)` only once the end is
    /// reached. A reader from a store that records checksums fails with
    /// [`Error::ChecksumMismatch`] at the end instead of `Ok(0)` when the
    /// bytes do not match.
    fn read(&mut self, buf: &mut [u8]) -> Result<usize>;

    /// Fill `buf` completely or fail with [`Error::Protocol`].
    fn read_exact(&mut self, mut buf: &mut [u8]) -> Result<()> {
        while !buf.is_empty() {
            let n = self.read(buf)?;
            if n == 0 {
                return Err(Error::Protocol("unexpected end of snapshot".into()));
            }
            buf = &mut buf[n..];
        }
        Ok(())
    }
}

/// The in-memory sink: what a store gets by default, and exactly today's
/// whole-buffer behaviour once committed.
#[derive(Default)]
pub struct VecSink {
    data: Vec<u8>,
    crc: crate::crc32c::Crc32c,
}

impl SnapshotSink for VecSink {
    fn write_all(&mut self, data: &[u8]) -> Result<()> {
        self.crc.update(data);
        self.data.extend_from_slice(data);
        Ok(())
    }

    fn written(&self) -> u64 {
        self.data.len() as u64
    }

    fn checksum(&self) -> u32 {
        self.crc.finish()
    }

    fn as_any_mut(&mut self) -> &mut dyn std::any::Any {
        self
    }
}

impl VecSink {
    /// Take the bytes out of a sink that is known to be a `VecSink`.
    pub fn finish(sink: Box<dyn SnapshotSink + Send>) -> Result<Vec<u8>> {
        let mut sink = sink;
        let v = sink
            .as_any_mut()
            .downcast_mut::<VecSink>()
            .ok_or_else(|| Error::Storage("snapshot sink belongs to another store".into()))?;
        Ok(std::mem::take(&mut v.data))
    }
}

/// Reader over an in-memory snapshot: the default for stores that hold whole
/// snapshots.
pub struct SliceReader {
    data: Arc<[u8]>,
    at: usize,
}

impl SliceReader {
    pub fn new(data: Arc<[u8]>) -> Self {
        SliceReader { data, at: 0 }
    }
}

impl SnapshotReader for SliceReader {
    fn read(&mut self, buf: &mut [u8]) -> Result<usize> {
        if self.at >= self.data.len() {
            return Ok(0);
        }
        let n = buf.len().min(self.data.len() - self.at);
        buf[..n].copy_from_slice(&self.data[self.at..self.at + n]);
        self.at += n;
        Ok(n)
    }
}

impl std::fmt::Debug for SliceReader {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SliceReader")
            .field("len", &self.data.len())
            .field("at", &self.at)
            .finish()
    }
}

// ---------------------------------------------------------------------------
// In-memory implementation
// ---------------------------------------------------------------------------

#[derive(Debug, Default, Clone)]
struct MemState {
    hs: HardState,
    entries: VecDeque<Entry>,
    snapshot: Option<SnapshotMeta>,
    snapshot_data: Arc<[u8]>,
    /// Unresolved fast records; durable through the same pending-list model
    /// as everything else, so a crash before the sync loses the accept — and
    /// with it the gated `FastAcceptResp` that would have vouched for it.
    fast: HashMap<crate::CommandId, crate::FastRecord>,
}

impl MemState {
    fn first_index(&self) -> u64 {
        self.snapshot.as_ref().map(|s| s.index + 1).unwrap_or(1)
    }

    fn last_index(&self) -> u64 {
        self.entries
            .back()
            .map(|e| e.index)
            .unwrap_or_else(|| self.snapshot.as_ref().map(|s| s.index).unwrap_or(0))
    }

    fn term(&self, index: u64) -> Option<u64> {
        if index == 0 {
            return None;
        }
        if let Some(s) = &self.snapshot {
            if index == s.index {
                return Some(s.term);
            }
            if index < s.index {
                return None;
            }
        }
        let first = self.first_index();
        if index < first || index > self.last_index() {
            return None;
        }
        self.entries.get((index - first) as usize).map(|e| e.term)
    }

    fn entries(&self, lo: u64, hi: u64, max: usize) -> Result<Vec<Entry>> {
        let first = self.first_index();
        if lo < first {
            return Err(Error::OutOfRange { index: lo });
        }
        let hi = hi.min(self.last_index() + 1);
        if lo >= hi {
            return Ok(Vec::new());
        }
        let start = (lo - first) as usize;
        let end = (hi - first) as usize;
        let mut out: Vec<Entry> = self
            .entries
            .iter()
            .skip(start)
            .take(end - start)
            .cloned()
            .collect();
        out.truncate(max);
        Ok(out)
    }

    fn truncate_and_append(&mut self, from: u64, entries: Vec<Entry>) -> Result<()> {
        let last = self.last_index();
        if from > last + 1 || from < self.first_index() {
            return Err(Error::OutOfRange { index: from });
        }
        if from <= last {
            let keep = (from - self.first_index()) as usize;
            self.entries.truncate(keep);
        }
        for (offset, e) in entries.into_iter().enumerate() {
            let expected = from + offset as u64;
            if e.index != expected {
                return Err(Error::Storage(format!(
                    "non-contiguous entry: expected index {expected}, got {}",
                    e.index
                )));
            }
            self.entries.push_back(e);
        }
        Ok(())
    }

    fn install_snapshot(&mut self, meta: SnapshotMeta, data: Arc<[u8]>) {
        while let Some(e) = self.entries.front() {
            if e.index <= meta.index {
                self.entries.pop_front();
            } else {
                break;
            }
        }
        self.snapshot = Some(meta);
        self.snapshot_data = data;
    }
}

/// A write that has been buffered but not necessarily durable.
#[derive(Debug)]
enum MemOp {
    TruncateAppend { from: u64, entries: Vec<Entry> },
    HardState(HardState),
    Snapshot { meta: SnapshotMeta, data: Arc<[u8]> },
    FastAppend(crate::FastRecord),
    FastResolved(Vec<crate::CommandId>),
}

/// In-memory [`LogStore`] with real durability semantics: writes land in a
/// pending list, a sync applies them to the durable state, and
/// [`MemLogStore::crash_rollback`] discards everything not yet durable — the
/// in-memory equivalent of losing the OS write-back cache on a crash.
///
/// The durable state is shared with the sync batch so the batch can run on an
/// IO thread exactly like a file store's fsync would.
#[derive(Debug, Default)]
pub struct MemLogStore {
    current: MemState,
    durable: Arc<Mutex<MemState>>,
    pending: Vec<MemOp>,
    /// Handed to a sync batch, not yet applied. Shared by every batch of this
    /// store rather than captured per batch: the runtime drops an earlier
    /// batch when a newer one of the same log is queued behind it, and the
    /// newer batch drains this queue, so it covers the dropped one's writes.
    handed: Arc<Mutex<Vec<MemOp>>>,
    lsn: Lsn,
    durable_lsn: Lsn,
}

impl MemLogStore {
    pub fn new() -> Self {
        Self::default()
    }

    /// Discard every write that has not been synced. Used by the simulator to
    /// model a crash between `append` and `fsync`.
    pub fn crash_rollback(&mut self) {
        self.current = self.durable.lock().unwrap().clone();
        self.pending.clear();
        self.handed.lock().unwrap().clear();
        self.lsn = self.durable_lsn;
    }

    /// A read-only view of the durable state, for assertions about what a crash
    /// would leave behind.
    pub fn durable_view(&self) -> MemLogStore {
        let durable = self.durable.lock().unwrap().clone();
        MemLogStore {
            current: durable.clone(),
            durable: Arc::new(Mutex::new(durable)),
            pending: Vec::new(),
            handed: Arc::new(Mutex::new(Vec::new())),
            lsn: self.durable_lsn,
            durable_lsn: self.durable_lsn,
        }
    }

    pub fn pending_writes(&self) -> usize {
        self.pending.len() + self.handed.lock().unwrap().len()
    }

    fn apply(state: &mut MemState, op: MemOp) -> Result<()> {
        match op {
            MemOp::TruncateAppend { from, entries } => state.truncate_and_append(from, entries),
            MemOp::HardState(hs) => {
                state.hs = hs;
                Ok(())
            }
            MemOp::Snapshot { meta, data } => {
                state.install_snapshot(meta, data);
                Ok(())
            }
            MemOp::FastAppend(rec) => {
                state.fast.insert(rec.id, rec);
                Ok(())
            }
            MemOp::FastResolved(ids) => {
                for id in ids {
                    state.fast.remove(&id);
                }
                Ok(())
            }
        }
    }
}

impl LogStore for MemLogStore {
    fn append(&mut self, entries: Vec<Entry>) -> Result<Lsn> {
        let from = self.current.last_index() + 1;
        self.truncate_and_append(from, entries)
    }

    fn truncate_and_append(&mut self, from: u64, entries: Vec<Entry>) -> Result<Lsn> {
        self.current.truncate_and_append(from, entries.clone())?;
        self.pending.push(MemOp::TruncateAppend { from, entries });
        self.lsn += 1;
        Ok(self.lsn)
    }

    fn set_hard_state(&mut self, hs: HardState) -> Result<Lsn> {
        self.current.hs = hs;
        self.pending.push(MemOp::HardState(hs));
        self.lsn += 1;
        Ok(self.lsn)
    }

    fn install_snapshot(&mut self, meta: SnapshotMeta, data: &[u8]) -> Result<Lsn> {
        if let Some(current) = &self.current.snapshot {
            if meta.index < current.index {
                return Err(Error::OutOfRange { index: meta.index });
            }
        }
        let crc = crate::crc32c::crc32c(data);
        if meta.crc32c != 0 && meta.crc32c != crc {
            return Err(Error::ChecksumMismatch);
        }
        let meta = SnapshotMeta {
            crc32c: crc,
            ..meta
        };
        let data: Arc<[u8]> = Arc::from(data);
        self.current.install_snapshot(meta.clone(), data.clone());
        self.pending.push(MemOp::Snapshot { meta, data });
        self.lsn += 1;
        Ok(self.lsn)
    }

    fn prepare_sync(&mut self) -> Result<Option<SyncBatch>> {
        if self.pending.is_empty() || self.durable_lsn >= self.lsn {
            return Ok(None);
        }
        let mut batch = SyncBatch::new(self.lsn);
        self.handed.lock().unwrap().append(&mut self.pending);
        let handed = self.handed.clone();
        let durable = self.durable.clone();
        batch.push(move || {
            let ops = std::mem::take(&mut *handed.lock().unwrap());
            let mut state = durable.lock().unwrap();
            for op in ops {
                Self::apply(&mut state, op)?;
            }
            Ok(())
        });
        Ok(Some(batch))
    }

    fn mark_durable(&mut self, lsn: Lsn) {
        if lsn > self.durable_lsn {
            self.durable_lsn = lsn;
        }
    }

    fn durable_lsn(&self) -> Lsn {
        self.durable_lsn
    }

    fn first_index(&self) -> u64 {
        self.current.first_index()
    }

    fn last_index(&self) -> Result<u64> {
        Ok(self.current.last_index())
    }

    fn term(&mut self, index: u64) -> Result<Option<u64>> {
        Ok(self.current.term(index))
    }

    fn entries(&mut self, lo: u64, hi: u64, max: usize) -> Result<Vec<Entry>> {
        self.current.entries(lo, hi, max)
    }

    fn hard_state(&self) -> HardState {
        self.current.hs
    }

    fn snapshot_meta(&self) -> Option<SnapshotMeta> {
        self.current.snapshot.clone()
    }

    fn snapshot_data(&self) -> Result<Arc<[u8]>> {
        Ok(self.current.snapshot_data.clone())
    }

    fn fast_append(&mut self, rec: &crate::FastRecord) -> Result<Lsn> {
        if self.current.fast.contains_key(&rec.id) {
            return Ok(self.lsn);
        }
        self.current.fast.insert(rec.id, rec.clone());
        self.pending.push(MemOp::FastAppend(rec.clone()));
        self.lsn += 1;
        Ok(self.lsn)
    }

    fn fast_unresolved(&self) -> Vec<crate::FastRecord> {
        let mut out: Vec<crate::FastRecord> = self.current.fast.values().cloned().collect();
        out.sort_by_key(|r| (r.id.client, r.id.seq));
        out
    }

    fn fast_resolve(&mut self, ids: &[crate::CommandId]) -> Result<Lsn> {
        let removed: Vec<crate::CommandId> = ids
            .iter()
            .copied()
            .filter(|id| self.current.fast.remove(id).is_some())
            .collect();
        if removed.is_empty() {
            return Ok(0);
        }
        self.pending.push(MemOp::FastResolved(removed));
        self.lsn += 1;
        Ok(self.lsn)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::message::EntryType;

    fn e(i: u64, t: u64) -> Entry {
        Entry::normal(i, t, vec![])
    }

    #[test]
    fn append_truncate_and_compact() {
        let mut s = MemLogStore::new();
        s.append(vec![e(1, 1), e(2, 1), e(3, 2)]).unwrap();
        s.sync(s.durable_lsn + 1).unwrap();
        assert_eq!(s.last_index().unwrap(), 3);
        assert_eq!(s.term(3).unwrap(), Some(2));

        s.truncate_and_append(3, vec![e(3, 3), e(4, 3)]).unwrap();
        assert_eq!(s.term(3).unwrap(), Some(3));
        assert_eq!(s.entries(1, 5, 10).unwrap().len(), 4);
        assert!(s.truncate_and_append(6, vec![e(6, 3)]).is_err());
        assert!(s.truncate_and_append(5, vec![e(7, 3)]).is_err());

        let meta = SnapshotMeta {
            index: 2,
            term: 1,
            membership: Membership::new(vec![1], vec![]),
            crc32c: 0,
        };
        s.install_snapshot(meta, b"kv").unwrap();
        s.sync(s.durable_lsn + 1).unwrap();
        assert_eq!(s.first_index(), 3);
        assert_eq!(s.term(2).unwrap(), Some(1));
        assert_eq!(s.term(1).unwrap(), None);
        assert_eq!(s.entries(3, 5, 10).unwrap().len(), 2);
        assert_eq!(&*s.snapshot_data().unwrap(), b"kv");
        assert!(s.entries(2, 5, 10).is_err());
    }

    /// A driver may run only the newest of several queued batches. The writes
    /// the discarded batch was handed must still become durable.
    #[test]
    fn a_newer_batch_covers_a_discarded_ones_writes() {
        let mut s = MemLogStore::new();
        s.append(vec![e(1, 1), e(2, 1)]).unwrap();
        let discarded = s.prepare_sync().unwrap().expect("pending");
        s.append(vec![e(3, 1)]).unwrap();
        let newest = s.prepare_sync().unwrap().expect("pending");
        drop(discarded);
        let lsn = newest.run().unwrap();
        s.mark_durable(lsn);
        assert_eq!(s.durable_view().last_index().unwrap(), 3);
        assert_eq!(s.pending_writes(), 0);
    }

    #[test]
    fn crash_rolls_back_unsynced_writes() {
        let mut s = MemLogStore::new();
        s.append(vec![e(1, 1)]).unwrap();
        s.sync(s.durable_lsn + 1).unwrap();
        s.append(vec![e(2, 1), e(3, 1)]).unwrap();
        s.set_hard_state(HardState {
            term: 7,
            vote: Some(2),
            commit: 3,
        })
        .unwrap();
        assert_eq!(s.last_index().unwrap(), 3);
        assert_eq!(s.hard_state().term, 7);
        assert_eq!(s.pending_writes(), 2);

        s.crash_rollback();
        assert_eq!(s.last_index().unwrap(), 1);
        assert_eq!(s.hard_state().term, 0);

        let durable = s.durable_view();
        assert_eq!(durable.last_index().unwrap(), 1);
    }

    #[test]
    fn entry_type_roundtrip_is_preserved() {
        let mut s = MemLogStore::new();
        s.append(vec![Entry::noop(1, 1), Entry::normal(2, 1, b"x".to_vec())])
            .unwrap();
        let es = s.entries(1, 3, 10).unwrap();
        assert_eq!(es[0].entry_type, EntryType::Noop);
        assert_eq!(es[1].data, b"x");
    }

    #[test]
    fn fast_records_follow_the_durability_model() {
        use crate::{CommandId, FastRecord};
        let rec = |seq: u64| FastRecord {
            id: CommandId { client: 7, seq },
            term: 1,
            data: format!("c{seq}").into_bytes(),
        };
        let mut s = MemLogStore::new();
        let lsn = s.fast_append(&rec(1)).unwrap();
        assert!(lsn > 0, "an accept is a write: its Lsn gates the response");
        assert_eq!(
            s.fast_append(&rec(1)).unwrap(),
            lsn,
            "idempotent, no new write"
        );
        s.fast_append(&rec(2)).unwrap();
        s.crash_rollback();
        assert!(
            s.fast_unresolved().is_empty(),
            "an unsynced accept is lost with the process"
        );
        s.fast_append(&rec(1)).unwrap();
        s.fast_append(&rec(2)).unwrap();
        s.sync(s.durable_lsn() + 1).unwrap();
        s.fast_append(&rec(3)).unwrap();
        assert_eq!(s.fast_unresolved().len(), 3);
        let resolve = s
            .fast_resolve(&[
                CommandId { client: 7, seq: 1 },
                CommandId { client: 9, seq: 1 },
            ])
            .unwrap();
        assert!(resolve > 0);
        assert_eq!(s.fast_unresolved().len(), 2);
        s.crash_rollback();
        let back = s.fast_unresolved();
        assert_eq!(
            back.len(),
            2,
            "record 3 was never synced and is gone with the process"
        );
        assert!(
            back.iter().any(|r| r.id.seq == 1),
            "the unsynced resolution is gone too, so record 1 is back"
        );
        s.sync(s.durable_lsn() + 1).unwrap();
        s.fast_resolve(&[CommandId { client: 7, seq: 1 }]).unwrap();
        s.sync(s.durable_lsn() + 1).unwrap();
        assert_eq!(s.fast_unresolved().len(), 1);
        assert_eq!(
            s.fast_resolve(&[CommandId { client: 7, seq: 1 }]).unwrap(),
            0,
            "nothing to resolve: no write"
        );
    }
}
