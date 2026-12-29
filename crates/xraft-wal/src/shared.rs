//! Shared durability domain: many Raft groups, one log, one fsync.
//!
//! A per-group [`crate::Wal`] gives each group its own file, so a host running
//! G groups pays G fsyncs per drain round no matter how few entries each group
//! accumulated. Throughput then equals `fsync_rate × entries_per_group_batch`,
//! and the second factor collapses as G grows. This store puts every group's
//! writes in one log so one fsync covers them all.
//!
//! # Why the contract does not change
//!
//! [`LogStore::prepare_sync`] already promises that a newer batch supersedes an
//! older one *of the same store*, because one fsync covers everything written
//! before it. Here the LSN space is **global to the domain**, so that promise
//! extends across groups for free: running the domain's newest batch makes every
//! member's writes up to that Lsn durable. The batch carries
//! [`SyncBatch::domain`] so a driver can act on it.
//!
//! # Layout
//!
//! ```text
//! record  := [u32 payload_len][u32 crc32c(payload)][payload]
//! payload := [u64 group][u8 tag][body]
//!   tag 1 EntryBatch : [u64 first_index][u32 n][n × entry]
//!   tag 2 HardState  : as format::encode_hard_state
//!   tag 3 FastAppend : as format::encode_fast_append
//!   tag 4 FastResolved: as format::encode_fast_resolved
//! ```
//!
//! One record per **append**, not per entry: a group's index is then per batch,
//! which is what keeps the in-memory bookkeeping small when batches are large.
//!
//! # Recovery is replay
//!
//! Records are folded into per-group state in file order. An `EntryBatch` whose
//! `first_index` is at or below the group's last index *is* a truncating append —
//! Raft's own rule — so truncation needs no record of its own. Dead records stay
//! physically present until their segment is reclaimed; replay ignores them
//! because a later record superseded them.
//!
//! A snapshot's authority is its per-group `.meta` file, written by the commit
//! batch, exactly as in [`crate::Wal`]: a crash before that batch ran must leave
//! no snapshot and the whole old log. Snapshot bytes never enter the shared log.
#![forbid(unsafe_code)]

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::Instant;

use xraft_core::crc32c::crc32c;
use xraft_core::{
    CommandId, Entry, Error, FastRecord, HardState, LogStore, Lsn, Result, SnapshotMeta,
    SnapshotReader, SnapshotSink, StoreStats, SyncBatch,
};

use crate::format::{
    decode_entry, decode_fast_append, decode_fast_resolved, decode_hard_state, encode_entry_body,
    encode_fast_resolved_body, encode_hard_state_body, end_frame, parse_header, put_u32, put_u64,
    HEADER, MAX_RECORD, TAG_ENTRY, TAG_FAST_APPEND, TAG_FAST_RESOLVED, TAG_HARD_STATE,
};
use crate::wal::{
    decode_snapshot_meta, fsync_dir, meta_file, snap_file, write_atomic, ws_staging_path,
    SnapshotFile, WalSink, WalSnapshotReader,
};

/// Every domain gets a distinct id so a driver never coalesces batches of two
/// unrelated logs that happen to share a process.
static NEXT_DOMAIN: AtomicU64 = AtomicU64::new(1);

#[derive(Debug, Clone)]
pub struct SharedOptions {
    /// Roll to a new segment once the active one holds this many bytes.
    pub segment_size: u64,
    /// Pre-allocate segments to avoid per-extension metadata updates.
    pub preallocate: bool,
}

impl Default for SharedOptions {
    fn default() -> Self {
        SharedOptions {
            segment_size: 32 << 20,
            preallocate: true,
        }
    }
}

fn seg_name(seq: u64) -> String {
    format!("{seq:020}.shared")
}

fn seq_from_name(path: &Path) -> Option<u64> {
    if path.extension()?.to_str()? != "shared" {
        return None;
    }
    path.file_stem()?.to_str()?.parse::<u64>().ok()
}

/// One append-only file of the domain.
///
/// Bytes live in three contiguous regions, in offset order:
/// `[0, written)` is in the OS page cache (maybe durable), `[written,
/// written + pending_bytes)` is handed to the IO side but not yet written, and
/// the tail is still in `buf`. A record may straddle any boundary; `read_at`
/// stitches the regions so a reader never sees a hole while a write is in
/// flight. The write itself runs on the IO thread, *before* that round's fsync
/// and outside the domain lock, so a worker's append never queues behind a
/// `write` syscall that the cache manager serialises against a concurrent
/// `FlushFileBuffers` of the same file.
struct Seg {
    path: PathBuf,
    seq: u64,
    file: File,
    /// Bytes handed to the OS. Not necessarily durable.
    written: u64,
    /// Spans handed to the IO side, in write order. Each is the `buf` of one
    /// hand, kept readable until its write advances `written` past it.
    pending: VecDeque<Arc<Vec<u8>>>,
    pending_bytes: usize,
    buf: Vec<u8>,
    /// Records a replay would still need. Zero means the file can go.
    live: usize,
    preallocated: bool,
}

impl Drop for Seg {
    fn drop(&mut self) {
        // Same reason as `Wal`: closing a preallocated file zero-fills its tail
        // on NTFS, tens of milliseconds per segment on whatever thread drops it.
        if self.preallocated {
            let _ = self.file.set_len(self.written);
        }
    }
}

impl Seg {
    fn create(dir: &Path, seq: u64, preallocate: u64) -> Result<Self> {
        let path = dir.join(seg_name(seq));
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(true)
            .open(&path)?;
        if preallocate > 0 {
            file.set_len(preallocate)?;
        }
        Ok(Seg {
            path,
            seq,
            file,
            written: 0,
            pending: VecDeque::new(),
            pending_bytes: 0,
            buf: Vec::with_capacity(64 << 10),
            live: 0,
            preallocated: preallocate > 0,
        })
    }

    fn open(path: &Path, seq: u64) -> Result<Self> {
        let file = OpenOptions::new().read(true).write(true).open(path)?;
        let len = file.metadata()?.len();
        Ok(Seg {
            path: path.to_path_buf(),
            seq,
            file,
            written: len,
            pending: VecDeque::new(),
            pending_bytes: 0,
            buf: Vec::new(),
            live: 0,
            preallocated: false,
        })
    }

    fn buffered(&self) -> usize {
        self.pending_bytes + self.buf.len()
    }

    fn size(&self) -> u64 {
        self.written + self.pending_bytes as u64 + self.buf.len() as u64
    }

    /// Append one framed record, returning its offset and total frame length.
    /// The body is copied **once**, straight into the segment buffer, and the
    /// header is patched in place: this runs under the domain's write lock,
    /// which every group on the host shares, so an intermediate payload vector
    /// and frame vector would be two more copies of every batch under it.
    fn append(&mut self, group: u64, tag: u8, body: &[u8]) -> (u64, u64) {
        let at = self.size();
        let start = self.buf.len();
        self.buf.extend_from_slice(&[0u8; HEADER]);
        self.buf.extend_from_slice(&group.to_le_bytes());
        self.buf.push(tag);
        self.buf.extend_from_slice(body);
        end_frame(&mut self.buf, start);
        (at, (self.buf.len() - start) as u64)
    }

    /// Hand the buffered bytes to the IO side: move them to the pending queue
    /// (still readable) and return the span plus a write handle. **No syscall.**
    /// The actual `write` runs later on the IO thread, before that round's
    /// fsync, so it never blocks a worker nor queues behind a concurrent flush
    /// of the same file.
    fn hand(&mut self) -> Result<Option<(Arc<Vec<u8>>, File)>> {
        if self.buf.is_empty() {
            return Ok(None);
        }
        let span = Arc::new(std::mem::take(&mut self.buf));
        self.buf = Vec::with_capacity(64 << 10);
        self.pending_bytes += span.len();
        self.pending.push_back(span.clone());
        let file = self.sync_handle()?;
        Ok(Some((span, file)))
    }

    fn sync_handle(&self) -> Result<File> {
        Ok(self.file.try_clone()?)
    }

    /// Read `len` bytes at `off` **without exclusive access**, stitching the
    /// three regions: file `[0, written)`, pending `[written, written +
    /// pending_bytes)`, buffer tail. A span being written by the IO thread is
    /// still in `pending` until its write completes, so a concurrent reader
    /// reads it from memory and never sees a half-written file region. That is
    /// what lets `entries` run under a shared lock.
    fn read_at(&self, off: u64, len: u64) -> Result<Vec<u8>> {
        let mut out = vec![0u8; len as usize];
        let end = off + len;
        let pend_end = self.written + self.pending_bytes as u64;
        let mut pos = off;
        let mut o = 0usize;
        // Region 1: bytes already in the OS.
        if pos < self.written {
            let n = (self.written - pos).min(end - pos) as usize;
            read_exact_at(&self.file, pos, &mut out[o..o + n])?;
            o += n;
            pos += n as u64;
        }
        // Region 2: handed spans, in order.
        if o < out.len() && pos < pend_end {
            let mut skip = (pos - self.written) as usize;
            for span in &self.pending {
                if o >= out.len() {
                    break;
                }
                if skip >= span.len() {
                    skip -= span.len();
                    continue;
                }
                let take = (span.len() - skip).min(out.len() - o);
                out[o..o + take].copy_from_slice(&span[skip..skip + take]);
                o += take;
                pos += take as u64;
                skip = 0;
            }
        }
        // Region 3: the buffer tail.
        if o < out.len() {
            let from = (pos - pend_end) as usize;
            let to = from + (out.len() - o);
            if to > self.buf.len() {
                return Err(Error::Storage("read past the buffered tail".into()));
            }
            out[o..].copy_from_slice(&self.buf[from..to]);
        }
        Ok(out)
    }
}

/// Positional read that leaves the file cursor alone, so readers under a shared
/// lock neither disturb the writer's append position nor each other. A cloned
/// handle would not do: on Windows duplicates share one cursor, so two
/// concurrent seek-then-read pairs interleave.
#[cfg(unix)]
fn read_exact_at(file: &File, off: u64, buf: &mut [u8]) -> Result<()> {
    use std::os::unix::fs::FileExt;
    file.read_exact_at(buf, off)?;
    Ok(())
}

#[cfg(not(unix))]
fn read_exact_at(file: &File, off: u64, buf: &mut [u8]) -> Result<()> {
    use std::os::windows::fs::FileExt;
    let mut done = 0;
    while done < buf.len() {
        let n = file.seek_read(&mut buf[done..], off + done as u64)?;
        if n == 0 {
            return Err(Error::Storage("short read in shared segment".into()));
        }
        done += n;
    }
    Ok(())
}

/// Positional write for the IO thread. Like `read_exact_at` it leaves the
/// cursor alone, so the write of one span never disturbs a concurrent
/// positional read on a duplicate handle (Windows duplicates share a cursor).
#[cfg(unix)]
fn write_all_at(file: &File, off: u64, buf: &[u8]) -> Result<()> {
    use std::os::unix::fs::FileExt;
    file.write_all_at(buf, off)?;
    Ok(())
}

#[cfg(not(unix))]
fn write_all_at(file: &File, off: u64, buf: &[u8]) -> Result<()> {
    use std::os::windows::fs::FileExt;
    let mut done = 0;
    while done < buf.len() {
        let n = file.seek_write(&buf[done..], off + done as u64)?;
        if n == 0 {
            return Err(Error::Storage("short write in shared segment".into()));
        }
        done += n;
    }
    Ok(())
}

/// Where one live record sits.
#[derive(Debug, Clone, Copy)]
struct At {
    seq: u64,
    off: u64,
    len: u64,
}

/// One append of one group: a contiguous run of indices in one record.
#[derive(Debug, Clone, Copy)]
struct Batch {
    first: u64,
    last: u64,
    at: At,
}

struct Group {
    batches: Vec<Batch>,
    /// Term of each held entry, starting at `held_first`. O(1) `term()` without
    /// touching the disk — the hot path a leader's commit check runs on.
    terms: Vec<u64>,
    held_first: u64,
    last_index: u64,
    /// Domain Lsn of this group's latest write, and the latest Lsn a durability
    /// report has told it about. While `written > reported` the group's raft node
    /// still has messages gated on durability, so `prepare_sync` owes it a batch
    /// — even when another group's batch already made its bytes durable.
    /// Atomic so reporting durability needs only shared access to the domain.
    written: AtomicU64,
    reported: AtomicU64,
    hard: HardState,
    hard_at: Option<At>,
    fast: HashMap<CommandId, FastRecord>,
    fast_at: HashMap<CommandId, At>,
    snapshot: Option<SnapshotMeta>,
    snap_file: Option<SnapshotFile>,
}

impl Group {
    fn new() -> Self {
        Group {
            batches: Vec::new(),
            terms: Vec::new(),
            held_first: 1,
            last_index: 0,
            written: AtomicU64::new(0),
            reported: AtomicU64::new(0),
            hard: HardState::default(),
            hard_at: None,
            fast: HashMap::new(),
            fast_at: HashMap::new(),
            snapshot: None,
            snap_file: None,
        }
    }

    fn first_index(&self) -> u64 {
        self.snapshot.as_ref().map(|m| m.index + 1).unwrap_or(1)
    }
}

/// One buffered span owed a `write` on the IO side. Plain data, not a closure:
/// the domain lock is held when it is produced (a roll or a `prepare_sync`),
/// but the closure that runs it needs the domain `Arc`, which only the
/// `SharedWal` view holds. `prepare_sync` wraps each job into that closure.
struct WriteJob {
    seq: u64,
    span: Arc<Vec<u8>>,
    file: File,
    len: u64,
}

/// Run one handed buffer write on the IO thread. Read the offset under the
/// domain lock, write the span **without** the lock (it stays in `pending`, so
/// a concurrent reader sees it from memory, never a half-written file region),
/// then advance `written` and pop the span under the lock again. The io lock
/// makes runs sequential, so the front of `pending` is always this span and no
/// fsync of the file is in flight while it is written.
fn run_write(inner: &Arc<RwLock<Domain>>, job: WriteJob) -> Result<()> {
    let WriteJob {
        seq,
        span,
        file,
        len,
    } = job;
    let off = {
        let d = inner.write().unwrap();
        match d.seg_pos(seq) {
            Some(p) => d.segs[p].written,
            // Reclaimed before the write ran: a dead segment queued for unlink.
            None => return Ok(()),
        }
    };
    write_all_at(&file, off, &span)?;
    let mut d = inner.write().unwrap();
    if let Some(p) = d.seg_pos(seq) {
        let s = &mut d.segs[p];
        s.written += len;
        s.pending.pop_front();
        s.pending_bytes -= len as usize;
    }
    Ok(())
}

/// Work handed to the IO side, shared by every batch of the domain. A batch
/// drains it **when it runs**, not when it is created: a driver may drop an older
/// batch, and neither its fsyncs nor its one-shot file work may be lost with it.
#[derive(Default)]
struct Handed {
    /// Buffer writes, in hand order. Run **before** the fsyncs below: a write
    /// and an fsync of the same file must never overlap, or the cache manager
    /// serialises the write behind the flush.
    writes: Vec<Box<dyn FnOnce() -> Result<()> + Send + Sync>>,
    dirty: BTreeMap<u64, File>,
    deferred: Vec<Box<dyn FnOnce() -> Result<()> + Send + Sync>>,
    /// A failed fsync condemns the whole log: every later run of the domain
    /// fails too, so a group that was not in the failing drain cannot be told
    /// its writes are durable afterwards.
    failed: Option<Error>,
}

struct Domain {
    id: u64,
    dir: PathBuf,
    snap_dir: PathBuf,
    opts: SharedOptions,
    segs: Vec<Seg>,
    next_seq: u64,
    lsn: Lsn,
    durable: AtomicU64,
    /// Segments owed an fsync, by sequence number so a reclaim cannot misdirect
    /// it. Keyed dedup: one handle per segment per batch.
    dirty: BTreeMap<u64, File>,
    /// Buffered spans owed a write, in hand order. Drained into `handed.writes`
    /// by `prepare_sync`, which wraps each in a closure over the domain `Arc`.
    writes: Vec<WriteJob>,
    /// One-shot file work (publish a snapshot, unlink a reclaimed segment), run
    /// in order by whichever batch drains the queue. `Sync` as well as `Send`
    /// because the domain sits behind an `RwLock`, whose shared readers require
    /// it; every closure here captures only files, paths and bytes.
    deferred: Vec<Box<dyn FnOnce() -> Result<()> + Send + Sync>>,
    handed: Arc<Mutex<Handed>>,
    /// Held for the whole of one IO run, so runs of one domain never overlap.
    /// Separate from the queue lock: a writer preparing the next batch must be
    /// able to hand its work over *while* this one is on the disk.
    io: Arc<Mutex<()>>,
    groups: HashMap<u64, Group>,
}

impl Domain {
    fn seg_pos(&self, seq: u64) -> Option<usize> {
        self.segs.iter().position(|s| s.seq == seq)
    }

    fn active(&mut self) -> &mut Seg {
        self.segs.last_mut().expect("at least one segment")
    }

    fn roll_if_needed(&mut self, incoming: usize) -> Result<()> {
        let size = self.active().size();
        if size > 0 && size + incoming as u64 > self.opts.segment_size {
            // Hand the outgoing segment's buffer to the IO side rather than
            // writing it here: this runs under the domain lock every group
            // shares, and a `write` syscall here is exactly the wall Step 17
            // measured. The span stays readable in `pending` until written.
            let (seq, handed) = {
                let a = self.active();
                (a.seq, a.hand()?)
            };
            if let Some((span, file)) = handed {
                let len = span.len() as u64;
                self.writes.push(WriteJob {
                    seq,
                    span,
                    file,
                    len,
                });
            }
            let seq = self.next_seq;
            self.next_seq += 1;
            let pre = if self.opts.preallocate {
                self.opts.segment_size
            } else {
                0
            };
            self.segs.push(Seg::create(&self.dir, seq, pre)?);
            // The new segment's *name* must survive a crash too: fsyncing the
            // file makes its bytes durable, not the directory entry pointing at
            // it. Queued behind this batch's fsync like every other file work.
            let dir = self.dir.clone();
            self.deferred.push(Box::new(move || fsync_dir(&dir)));
        }
        Ok(())
    }

    /// Append one record for `group`, mark its segment dirty, bump the LSN.
    fn put(&mut self, group: u64, tag: u8, body: &[u8]) -> Result<At> {
        let plen = 9 + body.len();
        if plen > MAX_RECORD as usize {
            return Err(Error::Storage("record exceeds cap".into()));
        }
        self.roll_if_needed(HEADER + plen)?;
        let seq = self.active().seq;
        let (off, len) = self.active().append(group, tag, body);
        self.active().live += 1;
        // One handle per segment per batch: duplicating one on every record is
        // a kernel call under the domain lock, which every group shares.
        if !self.dirty.contains_key(&seq) {
            let handle = self.active().sync_handle()?;
            self.dirty.insert(seq, handle);
        }
        self.lsn += 1;
        self.note_write(group);
        Ok(At { seq, off, len })
    }

    /// Remember that `group`'s node may now be waiting for a durability report
    /// up to the current Lsn. Every path that returns an Lsn to the node calls
    /// this, including the ones that wrote nothing: the node gates on the value
    /// it was handed, not on whether a record was produced.
    fn note_write(&mut self, group: u64) {
        let lsn = self.lsn;
        self.groups
            .get(&group)
            .expect("group")
            .written
            .store(lsn, Ordering::Relaxed);
    }

    /// A record a replay no longer needs.
    fn kill(&mut self, at: At) {
        if let Some(p) = self.seg_pos(at.seq) {
            self.segs[p].live = self.segs[p].live.saturating_sub(1);
        }
    }

    /// Hand every non-empty segment buffer to the IO side. Only the active
    /// segment accumulates a buffer (a roll hands the outgoing one), but walk
    /// all of them so the invariant does not depend on that. No syscall here.
    fn hand_all_bufs(&mut self) -> Result<()> {
        for i in 0..self.segs.len() {
            let seq = self.segs[i].seq;
            if let Some((span, file)) = self.segs[i].hand()? {
                let len = span.len() as u64;
                self.writes.push(WriteJob {
                    seq,
                    span,
                    file,
                    len,
                });
            }
        }
        Ok(())
    }

    /// Non-active segments a replay no longer needs, detached from the log. The
    /// caller decides when they may be unlinked: never before the fsync that
    /// makes the write superseding them durable, and for a snapshot never
    /// before the snapshot itself is published — until then they are the only
    /// copy of the log prefix it covers.
    fn take_dead_segments(&mut self) -> Vec<Seg> {
        let mut last = self.segs.len().saturating_sub(1);
        let mut out = Vec::new();
        let mut i = 0;
        while i < last {
            if self.segs[i].live == 0 {
                let seg = self.segs.remove(i);
                self.dirty.remove(&seg.seq);
                out.push(seg);
                // `last` shrinks with the list; the active segment stays put.
                last -= 1;
            } else {
                i += 1;
            }
        }
        out
    }

    /// Move every reclaimable non-active segment to the IO thread. Handles are
    /// dropped before the unlink, and only after the batch's fsyncs have run.
    fn reclaim(&mut self) {
        for seg in self.take_dead_segments() {
            self.deferred.push(Box::new(move || {
                let path = seg.path.clone();
                drop(seg);
                let _ = fs::remove_file(&path);
                Ok(())
            }));
        }
    }

    /// Read one record's payload, verifying its frame.
    fn record(&self, at: At) -> Result<Vec<u8>> {
        let p = self
            .seg_pos(at.seq)
            .ok_or(Error::Storage("record in a reclaimed segment".into()))?;
        let raw = self.segs[p].read_at(at.off, at.len)?;
        let (len, crc) = parse_header(&raw[..HEADER].try_into().unwrap());
        if len as u64 + HEADER as u64 != at.len {
            return Err(Error::Storage("record length mismatch".into()));
        }
        let body = &raw[HEADER..];
        if crc32c(body) != crc {
            return Err(Error::Storage("record crc mismatch".into()));
        }
        Ok(body.to_vec())
    }

    /// Decode a batch record's entries.
    fn batch_entries(&self, at: At) -> Result<(u64, Vec<Entry>)> {
        let payload = self.record(at)?;
        let mut p = &payload[8..];
        let tag = p[0];
        p = &p[1..];
        if tag != TAG_ENTRY {
            return Err(Error::Storage("expected an entry batch".into()));
        }
        let first = u64::from_le_bytes(p[..8].try_into().unwrap());
        p = &p[8..];
        let n = u32::from_le_bytes(p[..4].try_into().unwrap()) as usize;
        p = &p[4..];
        let mut out = Vec::with_capacity(n);
        for _ in 0..n {
            out.push(decode_entry(&mut p)?);
        }
        Ok((first, out))
    }

    fn encode_batch(first: u64, entries: &[Entry]) -> Vec<u8> {
        let mut body = Vec::new();
        put_u64(&mut body, first);
        put_u32(&mut body, entries.len() as u32);
        for e in entries {
            encode_entry_body(&mut body, e);
        }
        body
    }

    /// Re-emit a group's hard state and unresolved fast records into the active
    /// segment, killing the copies they supersede. Without this a truncation or
    /// a compaction could never reclaim the segments those copies live in.
    fn reemit(&mut self, group: u64) -> Result<()> {
        let (hard, hard_at, recs, fast_at) = {
            let g = self.groups.get(&group).expect("group");
            let mut recs: Vec<FastRecord> = g.fast.values().cloned().collect();
            recs.sort_by_key(|r| (r.id.client, r.id.seq));
            (g.hard, g.hard_at, recs, g.fast_at.clone())
        };
        let mut body = Vec::new();
        encode_hard_state_body(&mut body, &hard);
        let at = self.put(group, TAG_HARD_STATE, &body)?;
        if let Some(old) = hard_at {
            self.kill(old);
        }
        self.groups.get_mut(&group).unwrap().hard_at = Some(at);
        for rec in &recs {
            let mut body = Vec::new();
            rec.encode(&mut body);
            let at = self.put(group, TAG_FAST_APPEND, &body)?;
            if let Some(old) = fast_at.get(&rec.id) {
                self.kill(*old);
            }
            self.groups
                .get_mut(&group)
                .unwrap()
                .fast_at
                .insert(rec.id, at);
        }
        Ok(())
    }

    /// Logical truncation during **replay**: drop what the cut removes, write
    /// nothing. The live path ([`Domain::truncate_to`]) rewrites a straddling
    /// batch and re-emits hard state and fast records; those writes are already
    /// in the log being replayed, so doing them again would duplicate them.
    /// A straddling batch is dropped whole here — its kept prefix comes back as
    /// the rewritten record the live path appended right after the cut.
    fn replay_truncate(&mut self, group: u64, from: u64) {
        let batches = self.groups[&group].batches.clone();
        let keep: Vec<Batch> = batches.iter().copied().filter(|b| b.last < from).collect();
        for b in &batches {
            if b.last >= from {
                self.kill(b.at);
            }
        }
        let g = self.groups.get_mut(&group).unwrap();
        g.batches = keep;
        let n = (from.saturating_sub(g.held_first) as usize).min(g.terms.len());
        g.terms.truncate(n);
        g.last_index = from - 1;
        if g.terms.is_empty() {
            g.held_first = from;
        }
    }

    /// Drop entries `from..` of one group, rewriting the batch that straddles
    /// the cut so its kept prefix survives.
    fn truncate_to(&mut self, group: u64, from: u64) -> Result<()> {
        let batches = self.groups.get(&group).expect("group").batches.clone();
        let mut kept_terms_upto = None;
        for b in batches.iter().rev() {
            if b.last < from {
                break;
            }
            if b.first >= from {
                self.kill(b.at);
                self.groups.get_mut(&group).unwrap().batches.pop();
                continue;
            }
            // Straddles the cut: keep the prefix below `from`.
            let (_, entries) = self.batch_entries(b.at)?;
            let keep: Vec<Entry> = entries.into_iter().filter(|e| e.index < from).collect();
            self.kill(b.at);
            self.groups.get_mut(&group).unwrap().batches.pop();
            if !keep.is_empty() {
                let last = keep.last().unwrap().index;
                let body = Self::encode_batch(from_of(&keep), &keep);
                let at = self.put(group, TAG_ENTRY, &body)?;
                self.groups.get_mut(&group).unwrap().batches.push(Batch {
                    first: from_of(&keep),
                    last,
                    at,
                });
            }
            kept_terms_upto = Some(from);
            break;
        }
        let g = self.groups.get_mut(&group).expect("group");
        let cut = kept_terms_upto.unwrap_or(from);
        let n = cut.saturating_sub(g.held_first) as usize;
        g.terms.truncate(n.min(g.terms.len()));
        g.last_index = from - 1;
        if g.terms.is_empty() {
            g.held_first = from;
        }
        self.reemit(group)?;
        self.reclaim();
        Ok(())
    }

    /// Drop entries `<= index` of one group, rewriting a straddling batch so its
    /// suffix above the cut survives. Returns the segments this made
    /// reclaimable: the caller publishes the snapshot before unlinking them.
    fn compact_to(&mut self, group: u64, index: u64) -> Result<Vec<Seg>> {
        let batches = self.groups.get(&group).expect("group").batches.clone();
        let mut drop_n = 0usize;
        let mut rewrite: Option<Vec<Entry>> = None;
        for b in &batches {
            if b.last <= index {
                self.kill(b.at);
                drop_n += 1;
                continue;
            }
            if b.first <= index {
                let (_, entries) = self.batch_entries(b.at)?;
                self.kill(b.at);
                drop_n += 1;
                rewrite = Some(entries.into_iter().filter(|e| e.index > index).collect());
            }
            break;
        }
        {
            let g = self.groups.get_mut(&group).expect("group");
            g.batches.drain(..drop_n);
            let skip = (index + 1).saturating_sub(g.held_first) as usize;
            let skip = skip.min(g.terms.len());
            g.terms.drain(..skip);
            g.held_first = index + 1;
        }
        if let Some(keep) = rewrite {
            if !keep.is_empty() {
                let first = keep[0].index;
                let last = keep.last().unwrap().index;
                let body = Self::encode_batch(first, &keep);
                let at = self.put(group, TAG_ENTRY, &body)?;
                self.groups
                    .get_mut(&group)
                    .unwrap()
                    .batches
                    .insert(0, Batch { first, last, at });
            }
        }
        self.reemit(group)?;
        Ok(self.take_dead_segments())
    }

    /// Fold one recovered record into per-group state. `live` accounting is
    /// rebuilt here so a reclaim after a restart is as precise as before it.
    fn replay(&mut self, seq: u64, off: u64, len: u64, payload: &[u8]) -> Result<()> {
        if payload.len() < 9 {
            return Err(Error::Storage("truncated shared record".into()));
        }
        let group = u64::from_le_bytes(payload[..8].try_into().unwrap());
        let tag = payload[8];
        let mut body = &payload[9..];
        let at = At { seq, off, len };
        self.groups.entry(group).or_insert_with(Group::new);
        match tag {
            TAG_ENTRY => {
                let first = u64::from_le_bytes(body[..8].try_into().unwrap());
                body = &body[8..];
                let n = u32::from_le_bytes(body[..4].try_into().unwrap()) as usize;
                body = &body[4..];
                let mut entries = Vec::with_capacity(n);
                for _ in 0..n {
                    entries.push(decode_entry(&mut body)?);
                }
                if entries.is_empty() {
                    return Ok(());
                }
                let last = entries.last().unwrap().index;
                // A batch at or below the last index is a truncating append.
                let truncate = first <= self.groups[&group].last_index;
                if truncate {
                    self.replay_truncate(group, first);
                }
                let g = self.groups.get_mut(&group).unwrap();
                if g.terms.is_empty() {
                    g.held_first = first;
                }
                for e in &entries {
                    g.terms.push(e.term);
                }
                g.batches.push(Batch { first, last, at });
                g.last_index = last;
                let p = self.seg_pos(seq).unwrap();
                self.segs[p].live += 1;
            }
            TAG_HARD_STATE => {
                let hs = decode_hard_state(&mut body)?;
                let old = self.groups[&group].hard_at;
                let g = self.groups.get_mut(&group).unwrap();
                g.hard = hs;
                g.hard_at = Some(at);
                if let Some(old) = old {
                    self.kill(old);
                }
                let p = self.seg_pos(seq).unwrap();
                self.segs[p].live += 1;
            }
            TAG_FAST_APPEND => {
                let rec = decode_fast_append(&mut body)?;
                let id = rec.id;
                let old = self.groups[&group].fast_at.get(&id).copied();
                let g = self.groups.get_mut(&group).unwrap();
                g.fast.insert(id, rec);
                g.fast_at.insert(id, at);
                if let Some(old) = old {
                    self.kill(old);
                }
                let p = self.seg_pos(seq).unwrap();
                self.segs[p].live += 1;
            }
            TAG_FAST_RESOLVED => {
                let ids = decode_fast_resolved(&mut body)?;
                let mut dead = Vec::new();
                {
                    let g = self.groups.get_mut(&group).unwrap();
                    for id in ids {
                        g.fast.remove(&id);
                        if let Some(old) = g.fast_at.remove(&id) {
                            dead.push(old);
                        }
                    }
                }
                for at in dead {
                    self.kill(at);
                }
                // A resolution is a tombstone: replay needs it, GC does not.
            }
            other => {
                return Err(Error::Storage(format!("unknown shared record tag {other}")));
            }
        }
        Ok(())
    }
}

fn from_of(entries: &[Entry]) -> u64 {
    entries.first().map(|e| e.index).unwrap_or(0)
}

/// One shared log. Open a directory **once** per process and hand each group a
/// view with [`SharedDomain::group`].
pub struct SharedDomain {
    inner: Arc<RwLock<Domain>>,
    /// One instrumentation per domain, shared by every member's view: the
    /// attribution question is what several workers pay against one lock.
    /// Outside the RwLock so reading it never takes the domain lock.
    stats: Arc<StoreStats>,
}

impl SharedDomain {
    pub fn open(dir: impl AsRef<Path>) -> Result<Self> {
        Self::open_with(dir, SharedOptions::default())
    }

    pub fn open_with(dir: impl AsRef<Path>, opts: SharedOptions) -> Result<Self> {
        let dir = dir.as_ref().to_path_buf();
        fs::create_dir_all(&dir)?;
        let snap_dir = dir.join("snap");
        fs::create_dir_all(&snap_dir)?;
        let mut d = Domain {
            id: NEXT_DOMAIN.fetch_add(1, Ordering::Relaxed),
            dir: dir.clone(),
            snap_dir,
            opts,
            segs: Vec::new(),
            next_seq: 0,
            lsn: 0,
            durable: AtomicU64::new(0),
            dirty: BTreeMap::new(),
            writes: Vec::new(),
            deferred: Vec::new(),
            handed: Arc::new(Mutex::new(Handed::default())),
            io: Arc::new(Mutex::new(())),
            groups: HashMap::new(),
        };
        d.recover()?;
        Ok(SharedDomain {
            inner: Arc::new(RwLock::new(d)),
            stats: Arc::new(StoreStats::default()),
        })
    }

    /// A `LogStore` view of one group. Views are independent writers over one
    /// log; the domain serialises them.
    pub fn group(&self, group: u64) -> SharedWal {
        self.inner
            .write()
            .unwrap()
            .groups
            .entry(group)
            .or_insert_with(Group::new);
        SharedWal {
            inner: self.inner.clone(),
            group,
            stats: self.stats.clone(),
        }
    }

    /// Bytes encoded but not yet handed to the OS, for diagnostics.
    pub fn buffered_bytes(&self) -> usize {
        self.inner
            .read()
            .unwrap()
            .segs
            .iter()
            .map(|s| s.buffered())
            .sum()
    }

    /// Segments currently held, for diagnostics.
    pub fn segments(&self) -> usize {
        self.inner.read().unwrap().segs.len()
    }
}

impl Domain {
    fn recover(&mut self) -> Result<()> {
        let mut files: Vec<(u64, PathBuf)> = fs::read_dir(&self.dir)?
            .filter_map(|e| e.ok())
            .filter_map(|e| {
                let p = e.path();
                seq_from_name(&p).map(|s| (s, p))
            })
            .collect();
        files.sort();
        for (seq, path) in files {
            let mut seg = Seg::open(&path, seq)?;
            let file_len = seg.written;
            let mut off = 0u64;
            let mut valid = 0u64;
            let mut records: Vec<(u64, u64, Vec<u8>)> = Vec::new();
            while off + HEADER as u64 <= file_len {
                let mut hdr = [0u8; HEADER];
                read_exact_at(&seg.file, off, &mut hdr)?;
                let (len, crc) = parse_header(&hdr);
                if len == 0 || len > MAX_RECORD {
                    break; // preallocated zero tail
                }
                if off + HEADER as u64 + len as u64 > file_len {
                    break; // torn tail
                }
                let mut body = vec![0u8; len as usize];
                read_exact_at(&seg.file, off + HEADER as u64, &mut body)?;
                if crc32c(&body) != crc {
                    break;
                }
                records.push((off, HEADER as u64 + len as u64, body));
                off += HEADER as u64 + len as u64;
                valid = off;
            }
            // A torn or preallocated tail is cut back so the next append lands
            // where recovery stopped.
            if valid < file_len {
                seg.file.set_len(valid)?;
            }
            seg.written = valid;
            self.next_seq = self.next_seq.max(seq + 1);
            self.segs.push(seg);
            for (off, len, body) in records {
                self.replay(seq, off, len, &body)?;
            }
        }
        if self.segs.is_empty() {
            let pre = if self.opts.preallocate {
                self.opts.segment_size
            } else {
                0
            };
            self.segs.push(Seg::create(&self.dir, 0, pre)?);
            self.next_seq = 1;
        }
        // Everything recovered was already handed to the OS; whether it is
        // durable is what the snapshots and the caller's own sync decide.
        self.lsn = 0;
        self.durable.store(0, Ordering::Relaxed);
        for g in self.groups.values_mut() {
            g.snapshot = None;
            g.snap_file = None;
        }
        self.load_snapshots()?;
        // Segments whose every record was superseded during replay can go; the
        // unlink rides the first sync batch, never recovery itself.
        self.reclaim();
        Ok(())
    }

    /// Each group's newest `.meta` wins. A `.snap` without its `.meta` is a
    /// commit that never ran and is ignored.
    fn load_snapshots(&mut self) -> Result<()> {
        let mut best: HashMap<u64, (u64, SnapshotMeta, PathBuf)> = HashMap::new();
        for entry in fs::read_dir(&self.snap_dir)? {
            let path = entry?.path();
            if path.extension().and_then(|e| e.to_str()) != Some("meta") {
                continue;
            }
            let Some(stem) = path.file_stem().and_then(|s| s.to_str()) else {
                continue;
            };
            // `<group>-<index>.meta`
            let Some((g, idx)) = stem.split_once('-') else {
                continue;
            };
            let (Ok(group), Ok(index)) = (g.parse::<u64>(), idx.parse::<u64>()) else {
                continue;
            };
            let raw = fs::read(&path)?;
            let meta = decode_snapshot_meta(&raw)?;
            if meta.index != index {
                continue;
            }
            let snap = self.snap_dir.join(format!("{group}-{}", snap_file(index)));
            if !snap.exists() {
                continue;
            }
            let better = best.get(&group).map(|(i, _, _)| *i).unwrap_or(0);
            if index >= better {
                best.insert(group, (index, meta, snap));
            }
        }
        for (group, (index, meta, snap)) in best {
            let len = fs::metadata(&snap)?.len();
            let read = File::open(&snap)?;
            let g = self.groups.entry(group).or_insert_with(Group::new);
            // The log prefix the snapshot covers is logically gone.
            let skip = (index + 1).saturating_sub(g.held_first) as usize;
            let skip = skip.min(g.terms.len());
            g.terms.drain(..skip);
            g.held_first = index + 1;
            let keep = g.batches.iter().filter(|b| b.last > index).count();
            let drop_n = g.batches.len() - keep;
            // Replay counted these batches live; dropping them from the logical
            // index must also release their segment live counts, or a segment
            // the snapshot covers stays pinned forever after a restart (§49).
            let dropped: Vec<At> = g.batches[..drop_n].iter().map(|b| b.at).collect();
            g.batches.drain(..drop_n);
            g.last_index = g.last_index.max(index);
            g.snapshot = Some(meta);
            g.snap_file = Some(SnapshotFile {
                path: snap.clone(),
                staging: snap,
                len,
                read: Mutex::new(read),
            });
            for at in dropped {
                self.kill(at);
            }
        }
        Ok(())
    }
}

/// A [`LogStore`] view of one group inside a [`SharedDomain`].
pub struct SharedWal {
    inner: Arc<RwLock<Domain>>,
    group: u64,
    stats: Arc<StoreStats>,
}

impl SharedWal {
    /// Read access. Every group's `term`/`last_index`/`first_index` is a pure
    /// memory read, and those are raft's hottest calls: taking an exclusive lock
    /// for them serialised every worker on the host against every other group's
    /// writes — including the write syscall inside `prepare_sync`. Readers run
    /// concurrently; only a writer excludes them.
    fn d(&self) -> std::sync::RwLockReadGuard<'_, Domain> {
        self.inner.read().unwrap()
    }

    /// Exclusive access: anything that allocates in the log, changes a group's
    /// logical state, or hands work to the IO side.
    fn dm(&self) -> std::sync::RwLockWriteGuard<'_, Domain> {
        self.inner.write().unwrap()
    }
}

impl LogStore for SharedWal {
    fn append(&mut self, entries: Vec<Entry>) -> Result<Lsn> {
        let from = self.d().groups[&self.group].last_index + 1;
        self.truncate_and_append(from, entries)
    }

    fn truncate_and_append(&mut self, from: u64, entries: Vec<Entry>) -> Result<Lsn> {
        let st = self.stats.clone();
        let _t = st.append.start();
        // Validate and encode *before* taking the domain's write lock. Encoding
        // a batch is pure work proportional to its bytes, and the lock is shared
        // by every group on the host: holding it across the encode serialised
        // all of them behind one group's memcpy. A failed validation wastes an
        // encode, which is the error path.
        for (i, e) in entries.iter().enumerate() {
            let expected = from + i as u64;
            if e.index != expected {
                return Err(Error::Storage(format!(
                    "non-contiguous entry: expected {expected}, got {}",
                    e.index
                )));
            }
        }
        let t = Instant::now();
        let body = if entries.is_empty() {
            Vec::new()
        } else {
            Domain::encode_batch(from, &entries)
        };
        st.append_encode_ns
            .fetch_add(t.elapsed().as_nanos() as u64, Ordering::Relaxed);
        let t = Instant::now();
        let mut d = self.dm();
        st.append_lock_ns
            .fetch_add(t.elapsed().as_nanos() as u64, Ordering::Relaxed);
        let (first, last, lsn) = {
            let g = &d.groups[&self.group];
            (g.first_index(), g.last_index, d.lsn)
        };
        if from < first || from > last + 1 {
            return Err(Error::OutOfRange { index: from });
        }
        if entries.is_empty() && from > last {
            d.note_write(self.group);
            return Ok(lsn);
        }
        if from <= last {
            d.truncate_to(self.group, from)?;
        }
        if !entries.is_empty() {
            let last = entries.last().unwrap().index;
            let at = d.put(self.group, TAG_ENTRY, &body)?;
            let g = d.groups.get_mut(&self.group).unwrap();
            if g.terms.is_empty() {
                g.held_first = from;
            }
            g.terms.extend(entries.iter().map(|e| e.term));
            g.batches.push(Batch {
                first: from,
                last,
                at,
            });
            g.last_index = last;
        }
        Ok(d.lsn)
    }

    fn set_hard_state(&mut self, hs: HardState) -> Result<Lsn> {
        let st = self.stats.clone();
        let _t = st.hard_state.start();
        let mut body = Vec::new();
        encode_hard_state_body(&mut body, &hs);
        let mut d = self.dm();
        let at = d.put(self.group, TAG_HARD_STATE, &body)?;
        let old = d.groups[&self.group].hard_at;
        let g = d.groups.get_mut(&self.group).unwrap();
        g.hard = hs;
        g.hard_at = Some(at);
        if let Some(old) = old {
            d.kill(old);
        }
        d.reclaim();
        Ok(d.lsn)
    }

    fn install_snapshot(&mut self, meta: SnapshotMeta, data: &[u8]) -> Result<Lsn> {
        let mut sink = self.snapshot_sink(&meta)?;
        sink.write_all(data)?;
        self.commit_snapshot_sink(meta, sink)
    }

    fn snapshot_sink(&mut self, meta: &SnapshotMeta) -> Result<Box<dyn SnapshotSink + Send>> {
        let st = self.stats.clone();
        let _t = st.snapshot.start();
        let d = self.d();
        let path = ws_staging_path(&d.snap_dir, meta).with_file_name(format!(
            "{}-{}",
            self.group,
            snap_file(meta.index)
        ));
        let path = path.with_extension("snap.tmp");
        Ok(Box::new(WalSink::create(&path)?))
    }

    fn commit_snapshot_sink(
        &mut self,
        meta: SnapshotMeta,
        sink: Box<dyn SnapshotSink + Send>,
    ) -> Result<Lsn> {
        let st = self.stats.clone();
        let _t = st.snapshot.start();
        let mut sink = sink;
        let ws = sink
            .as_any_mut()
            .downcast_mut::<WalSink>()
            .ok_or_else(|| Error::Storage("foreign snapshot sink".into()))?;
        let len = ws.written();
        let crc = ws.checksum();
        // A follower pours the leader's bytes in here: the leader's checksum
        // travels with every chunk, so a corrupt image is refused before it
        // becomes this replica's state.
        if meta.crc32c != 0 && meta.crc32c != crc {
            return Err(Error::ChecksumMismatch);
        }
        let staging = ws.take_file()?;
        let mut meta = meta;
        meta.crc32c = crc;

        let mut d = self.dm();
        if let Some(cur) = &d.groups[&self.group].snapshot {
            if meta.index < cur.index {
                return Err(Error::OutOfRange { index: meta.index });
            }
        }
        let staging_path = ws_staging_path(&d.snap_dir, &meta).with_file_name(format!(
            "{}-{}",
            self.group,
            snap_file(meta.index)
        ));
        let staging_path = staging_path.with_extension("snap.tmp");
        let snap_path = d
            .snap_dir
            .join(format!("{}-{}", self.group, snap_file(meta.index)));
        let meta_path = d
            .snap_dir
            .join(format!("{}-{}", self.group, meta_file(meta.index)));
        let mut enc = Vec::new();
        put_u64(&mut enc, meta.index);
        put_u64(&mut enc, meta.term);
        meta.membership.encode(&mut enc);
        enc.extend_from_slice(&meta.crc32c.to_le_bytes());
        if enc.len() > MAX_RECORD as usize {
            return Err(Error::Storage("snapshot meta exceeds record cap".into()));
        }
        {
            let g = d.groups.get_mut(&self.group).unwrap();
            g.last_index = g.last_index.max(meta.index);
        }
        let covered = d.compact_to(self.group, meta.index)?;
        let snap_dir = d.snap_dir.clone();
        let group = self.group;
        let older_than = meta.index;
        let final_path = snap_dir.join(format!("{group}-{}", snap_file(meta.index)));
        let staging_for_read = staging_path.clone();
        d.deferred.push(Box::new(move || {
            staging.sync_all()?;
            fs::rename(&staging_path, &snap_path)?;
            write_atomic(&meta_path, &enc)?;
            fsync_dir(&snap_dir)?;
            for entry in fs::read_dir(&snap_dir)? {
                let path = entry?.path();
                let Some(stem) = path.file_stem().and_then(|s| s.to_str()) else {
                    continue;
                };
                let Some((g, idx)) = stem.split_once('-') else {
                    continue;
                };
                if g.parse::<u64>() != Ok(group) {
                    continue;
                }
                if let Ok(idx) = idx.parse::<u64>() {
                    if idx < older_than {
                        let _ = fs::remove_file(&path);
                    }
                }
            }
            // Only now the log prefix the snapshot covers. Unlinking it before
            // the meta is durable would leave a crash with neither the snapshot
            // nor the entries it replaced.
            for seg in covered {
                let path = seg.path.clone();
                drop(seg);
                let _ = fs::remove_file(&path);
            }
            Ok(())
        }));
        let read = File::open(&staging_for_read)?;
        let g = d.groups.get_mut(&self.group).unwrap();
        g.snapshot = Some(meta);
        g.snap_file = Some(SnapshotFile {
            path: final_path,
            staging: staging_for_read,
            len,
            read: Mutex::new(read),
        });
        d.lsn += 1;
        d.note_write(self.group);
        Ok(d.lsn)
    }

    fn prepare_sync(&mut self) -> Result<Option<SyncBatch>> {
        let st = self.stats.clone();
        let _t = st.prepare.start();
        // Fast path under a READ lock: most calls owe no durability report, and
        // discovering that must not take the write lock — doing so excluded every
        // appender on the host for a check that returns `None`. At low domain
        // counts this empty-write-lock traffic was a real contention source
        // (§38: prepare_lock ≈ 1.3 cores at domains=1). Readers run concurrently
        // and never block the appenders' write lock.
        {
            let d = self.d();
            let g = &d.groups[&self.group];
            if g.written.load(Ordering::Relaxed) <= g.reported.load(Ordering::Relaxed) {
                return Ok(None);
            }
        }
        let t = Instant::now();
        let mut d = self.dm();
        st.prepare_lock_ns
            .fetch_add(t.elapsed().as_nanos() as u64, Ordering::Relaxed);
        // The only question is whether *this* group is owed a durability report.
        // Its raft node gates outbound messages on durability, so a group whose
        // writes another group's batch swept up still needs telling — and only
        // its own `reported` watermark is evidence of that. Re-check under the
        // write lock: another group's batch may have swept this group's writes
        // since the read-lock fast path.
        //
        // Nothing else is a reason to build a batch. In particular a non-empty
        // domain queue is not: that work belongs to whichever group is owed it,
        // and that group will hand it over. Building a batch per group per turn
        // just because *someone* is writing produced 11.6 batches per physical
        // fsync (against 2.2 for per-group logs) — every one of them a domain
        // lock, a flush, an allocation, a channel send and a durability report
        // for a worker to process, all to be coalesced away again.
        let g = &d.groups[&self.group];
        if g.written.load(Ordering::Relaxed) <= g.reported.load(Ordering::Relaxed) {
            return Ok(None);
        }
        let t = Instant::now();
        d.hand_all_bufs()?;
        st.prepare_flush_ns
            .fetch_add(t.elapsed().as_nanos() as u64, Ordering::Relaxed);
        let t = Instant::now();
        let writes = std::mem::take(&mut d.writes);
        let dirty = std::mem::take(&mut d.dirty);
        let deferred = std::mem::take(&mut d.deferred);
        let inner = self.inner.clone();
        {
            let mut h = d.handed.lock().unwrap();
            for job in writes {
                let inner = inner.clone();
                h.writes.push(Box::new(move || run_write(&inner, job)));
            }
            for (seq, file) in dirty {
                h.dirty.entry(seq).or_insert(file);
            }
            h.deferred.extend(deferred);
        }
        let handed = d.handed.clone();
        let io = d.io.clone();
        let mut batch = SyncBatch::with_domain(d.lsn, d.id);
        batch.push(move || {
            // One run at a time: a batch that finds the queue empty must still
            // wait for the run that took its work, or it would report durable
            // writes that are still in flight.
            let _io = io.lock().unwrap();
            let (writes, dirty, deferred, prior) = {
                let mut h = handed.lock().unwrap();
                (
                    std::mem::take(&mut h.writes),
                    std::mem::take(&mut h.dirty),
                    std::mem::take(&mut h.deferred),
                    h.failed.clone(),
                )
            };
            if let Some(e) = prior {
                return Err(e);
            }
            // The queue lock is *released* before the disk round trip. Holding
            // it here would make every group's `prepare_sync` — which runs under
            // the domain lock — queue behind this fsync, serialising the whole
            // host on one disk round trip.
            //
            // Writes first, then fsyncs, then one-shot file work. A write and an
            // fsync of the same file must never overlap: the cache manager
            // serialises a concurrent write behind `FlushFileBuffers`, the wall
            // Step 17 measured. The io lock makes runs sequential, so every
            // write of this round lands before any of its fsyncs starts.
            for w in writes {
                if let Err(e) = w() {
                    handed.lock().unwrap().failed = Some(e.clone());
                    return Err(e);
                }
            }
            // Durability next: a deferred unlink must never precede the fsync
            // that makes the write superseding it durable.
            for (_, file) in dirty {
                // Data, not metadata: the segment's name was made durable by
                // the directory sync queued when it was created, and an
                // extending write's size is what `sync_data` must cover anyway.
                if let Err(e) = file.sync_data() {
                    let e = Error::from(e);
                    handed.lock().unwrap().failed = Some(e.clone());
                    return Err(e);
                }
            }
            for op in deferred {
                if let Err(e) = op() {
                    handed.lock().unwrap().failed = Some(e.clone());
                    return Err(e);
                }
            }
            Ok(())
        });
        st.prepare_hand_ns
            .fetch_add(t.elapsed().as_nanos() as u64, Ordering::Relaxed);
        Ok(Some(batch))
    }

    fn mark_durable(&mut self, lsn: Lsn) {
        let st = self.stats.clone();
        let _t = st.mark_durable.start();
        // Shared access only: both watermarks are monotone atomics, so reporting
        // durability never excludes another group's reads. This runs on every
        // durability report, which under a shared domain is every group's.
        let d = self.d();
        d.durable.fetch_max(lsn, Ordering::Relaxed);
        d.groups
            .get(&self.group)
            .expect("group")
            .reported
            .fetch_max(lsn, Ordering::Relaxed);
    }

    fn durable_lsn(&self) -> Lsn {
        let st = self.stats.clone();
        let _t = st.meta.start();
        self.d().durable.load(Ordering::Relaxed)
    }

    fn first_index(&self) -> u64 {
        let st = self.stats.clone();
        let _t = st.meta.start();
        self.d().groups[&self.group].first_index()
    }

    fn last_index(&self) -> Result<u64> {
        let st = self.stats.clone();
        let _t = st.meta.start();
        Ok(self.d().groups[&self.group].last_index)
    }

    fn term(&mut self, index: u64) -> Result<Option<u64>> {
        let st = self.stats.clone();
        let _t = st.term.start();
        let d = self.d();
        let g = &d.groups[&self.group];
        if let Some(m) = &g.snapshot {
            if index == m.index {
                return Ok(Some(m.term));
            }
        }
        if index < g.held_first || g.terms.is_empty() {
            return Ok(None);
        }
        let off = (index - g.held_first) as usize;
        Ok(g.terms.get(off).copied())
    }

    fn entries(&mut self, lo: u64, hi: u64, max: usize) -> Result<Vec<Entry>> {
        let st = self.stats.clone();
        let _t = st.entries.start();
        // Shared access: reads are positional and the buffer is consulted in
        // place, so serving a replication read never excludes another group's
        // append. This was the dominant cost of sharing a domain — a pread under
        // the exclusive lock, once per replication round per group.
        let t = Instant::now();
        let d = self.d();
        st.entries_lock_ns
            .fetch_add(t.elapsed().as_nanos() as u64, Ordering::Relaxed);
        let (first, batches) = {
            let g = &d.groups[&self.group];
            (g.first_index(), g.batches.clone())
        };
        if lo < first {
            return Err(Error::OutOfRange { index: lo });
        }
        let mut out = Vec::new();
        if hi <= lo || max == 0 {
            return Ok(out);
        }
        for b in batches {
            if b.last < lo || b.first >= hi {
                continue;
            }
            let t = Instant::now();
            let (_, entries) = d.batch_entries(b.at)?;
            st.entries_io_ns
                .fetch_add(t.elapsed().as_nanos() as u64, Ordering::Relaxed);
            for e in entries {
                if e.index >= lo && e.index < hi {
                    out.push(e);
                    if out.len() >= max {
                        return Ok(out);
                    }
                }
            }
        }
        Ok(out)
    }

    fn hard_state(&self) -> HardState {
        let st = self.stats.clone();
        let _t = st.meta.start();
        self.d().groups[&self.group].hard
    }

    fn snapshot_meta(&self) -> Option<SnapshotMeta> {
        let st = self.stats.clone();
        let _t = st.meta.start();
        self.d().groups[&self.group].snapshot.clone()
    }

    fn snapshot_data(&self) -> Result<Arc<[u8]>> {
        let st = self.stats.clone();
        let _t = st.snapshot.start();
        let d = self.d();
        let Some(f) = &d.groups[&self.group].snap_file else {
            return Ok(Arc::from([]));
        };
        let mut file = f.read.lock().unwrap();
        file.seek(SeekFrom::Start(0))?;
        let mut out = vec![0u8; f.len as usize];
        file.read_exact(&mut out)?;
        let expect = d.groups[&self.group]
            .snapshot
            .as_ref()
            .map(|m| m.crc32c)
            .unwrap_or(0);
        if expect != 0 && expect != crc32c(&out) {
            return Err(Error::ChecksumMismatch);
        }
        Ok(Arc::from(out))
    }

    fn snapshot_reader(&self) -> Result<Box<dyn SnapshotReader + Send>> {
        let st = self.stats.clone();
        let _t = st.snapshot.start();
        let d = self.d();
        let g = &d.groups[&self.group];
        let Some(f) = &g.snap_file else {
            return Ok(Box::new(xraft_core::SliceReader::new(Arc::from([]))));
        };
        let file = match File::open(&f.path) {
            Ok(file) => file,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => File::open(&f.staging)?,
            Err(e) => return Err(e.into()),
        };
        Ok(Box::new(WalSnapshotReader::open(
            file,
            g.snapshot.as_ref().map(|m| m.crc32c).unwrap_or(0),
        )))
    }

    fn snapshot_len(&self) -> Result<u64> {
        let st = self.stats.clone();
        let _t = st.snapshot.start();
        Ok(self.d().groups[&self.group]
            .snap_file
            .as_ref()
            .map(|f| f.len)
            .unwrap_or(0))
    }

    fn snapshot_range(&self, offset: u64, buf: &mut [u8]) -> Result<usize> {
        let st = self.stats.clone();
        let _t = st.snapshot.start();
        let d = self.d();
        let Some(f) = &d.groups[&self.group].snap_file else {
            return Ok(0);
        };
        if offset >= f.len {
            return Ok(0);
        }
        let n = buf.len().min((f.len - offset) as usize);
        let mut file = f.read.lock().unwrap();
        file.seek(SeekFrom::Start(offset))?;
        file.read_exact(&mut buf[..n])?;
        Ok(n)
    }

    fn fast_append(&mut self, rec: &FastRecord) -> Result<Lsn> {
        let st = self.stats.clone();
        let _t = st.fast.start();
        let mut d = self.dm();
        let mut body = Vec::new();
        rec.encode(&mut body);
        let at = d.put(self.group, TAG_FAST_APPEND, &body)?;
        let old = d.groups[&self.group].fast_at.get(&rec.id).copied();
        let g = d.groups.get_mut(&self.group).unwrap();
        g.fast.insert(rec.id, rec.clone());
        g.fast_at.insert(rec.id, at);
        if let Some(old) = old {
            d.kill(old);
        }
        d.reclaim();
        Ok(d.lsn)
    }

    fn fast_unresolved(&self) -> Vec<FastRecord> {
        let st = self.stats.clone();
        let _t = st.fast.start();
        let d = self.d();
        let mut out: Vec<FastRecord> = d.groups[&self.group].fast.values().cloned().collect();
        out.sort_by_key(|r| (r.id.client, r.id.seq));
        out
    }

    fn fast_resolve(&mut self, ids: &[CommandId]) -> Result<Lsn> {
        let st = self.stats.clone();
        let _t = st.fast.start();
        let mut d = self.dm();
        let removed: Vec<CommandId> = ids
            .iter()
            .copied()
            .filter(|id| d.groups[&self.group].fast.contains_key(id))
            .collect();
        if removed.is_empty() {
            d.note_write(self.group);
            return Ok(d.lsn);
        }
        let mut body = Vec::new();
        encode_fast_resolved_body(&mut body, &removed);
        d.put(self.group, TAG_FAST_RESOLVED, &body)?;
        let mut dead = Vec::new();
        {
            let g = d.groups.get_mut(&self.group).unwrap();
            for id in &removed {
                g.fast.remove(id);
                if let Some(at) = g.fast_at.remove(id) {
                    dead.push(at);
                }
            }
        }
        for at in dead {
            d.kill(at);
        }
        d.reclaim();
        Ok(d.lsn)
    }
    fn stats(&self) -> Option<Arc<StoreStats>> {
        Some(self.stats.clone())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use xraft_core::Membership;

    fn dir(tag: &str) -> PathBuf {
        let base = std::env::var("XRAFT_TEST_DIR")
            .map(PathBuf::from)
            .unwrap_or_else(|_| std::env::temp_dir());
        let p = base.join(format!("xraft-shared-{tag}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&p);
        p
    }

    fn es(from: u64, n: u64, term: u64) -> Vec<Entry> {
        (from..from + n)
            .map(|i| Entry::normal(i, term, vec![i as u8; 64]))
            .collect()
    }

    fn meta(index: u64) -> SnapshotMeta {
        SnapshotMeta {
            index,
            term: 1,
            membership: Membership::new(vec![1, 2, 3], vec![]),
            crc32c: 0,
        }
    }

    fn settle(s: &mut SharedWal) {
        if let Some(b) = s.prepare_sync().unwrap() {
            let lsn = b.run().unwrap();
            s.mark_durable(lsn);
        }
    }

    fn opts(segment_size: u64) -> SharedOptions {
        SharedOptions {
            segment_size,
            preallocate: false,
        }
    }

    /// Cross-group coalescing: the driver drops group 1's batch because group
    /// 2's is newer in the same domain. Group 2's writes rolled the log, so the
    /// two batches were handed *different files* — dropping group 1's must not
    /// leave its segment unsynced while its Lsn is reported durable.
    #[test]
    fn a_discarded_batch_of_another_group_is_still_covered() {
        let p = dir("cross-coalesce");
        let dom = SharedDomain::open_with(&p, opts(512)).unwrap();
        let mut a = dom.group(1);
        let mut b = dom.group(2);
        a.append(es(1, 10, 1)).unwrap();
        let older = a.prepare_sync().unwrap().expect("pending");
        b.append(es(1, 10, 1)).unwrap();
        let newer = b.prepare_sync().unwrap().expect("pending");
        assert!(older.domain().is_some());
        assert_eq!(older.domain(), newer.domain());
        assert!(newer.lsn() > older.lsn());
        let older_lsn = older.lsn();
        {
            let d = dom.inner.read().unwrap();
            assert!(d.segs.len() > 1, "the log rolled");
            let h = d.handed.lock().unwrap();
            assert!(h.dirty.len() >= 2, "both segments are owed an fsync");
        }
        drop(older);
        let lsn = newer.run().unwrap();
        a.mark_durable(older_lsn);
        b.mark_durable(lsn);
        assert_eq!(a.durable_lsn(), lsn, "one Lsn space for the domain");
        {
            let d = dom.inner.read().unwrap();
            let h = d.handed.lock().unwrap();
            assert!(h.dirty.is_empty(), "every segment was fsynced");
            assert!(h.deferred.is_empty());
        }
        drop(a);
        drop(b);
        drop(dom);
        let dom = SharedDomain::open(&p).unwrap();
        let mut a = dom.group(1);
        let mut b = dom.group(2);
        assert_eq!(a.last_index().unwrap(), 10);
        assert_eq!(b.last_index().unwrap(), 10);
        assert_eq!(a.entries(1, 11, 1 << 20).unwrap(), es(1, 10, 1));
        assert_eq!(b.entries(1, 11, 1 << 20).unwrap(), es(1, 10, 1));
        drop(a);
        drop(b);
        drop(dom);
        let _ = fs::remove_dir_all(&p);
    }

    /// A snapshot publish is one-shot work: it was handed to group 1's batch,
    /// and that batch is the one the driver drops. The publish must still run.
    #[test]
    fn a_discarded_batchs_snapshot_publish_still_runs() {
        let p = dir("cross-snapshot");
        let dom = SharedDomain::open_with(&p, opts(4096)).unwrap();
        let mut a = dom.group(1);
        let mut b = dom.group(2);
        a.append(es(1, 20, 1)).unwrap();
        settle(&mut a);
        a.install_snapshot(meta(10), b"image").unwrap();
        let older = a.prepare_sync().unwrap().expect("a publish is pending");
        b.append(es(1, 5, 1)).unwrap();
        let newer = b.prepare_sync().unwrap().expect("later writes");
        drop(older);
        let lsn = newer.run().unwrap();
        b.mark_durable(lsn);
        assert_eq!(a.snapshot_meta().map(|m| m.index), Some(10));
        drop(a);
        drop(b);
        drop(dom);
        let dom = SharedDomain::open(&p).unwrap();
        let a = dom.group(1);
        let b = dom.group(2);
        assert_eq!(a.snapshot_meta().map(|m| m.index), Some(10));
        assert_eq!(a.snapshot_data().unwrap().as_ref(), b"image");
        assert_eq!(a.first_index(), 11);
        assert_eq!(a.last_index().unwrap(), 20);
        assert!(b.snapshot_meta().is_none(), "group 2 has no snapshot");
        assert_eq!(b.first_index(), 1);
        assert_eq!(b.last_index().unwrap(), 5);
        drop(a);
        drop(b);
        drop(dom);
        let _ = fs::remove_dir_all(&p);
    }

    /// A snapshot publish that fails must not have already deleted the log it
    /// replaces: the unlink belongs *after* the meta is durable, never before.
    #[test]
    fn a_failed_snapshot_publish_keeps_the_log_it_covers() {
        let p = dir("publish-fails");
        let dom = SharedDomain::open_with(&p, opts(512)).unwrap();
        let mut a = dom.group(1);
        a.append(es(1, 10, 1)).unwrap();
        a.append(es(11, 10, 1)).unwrap();
        a.append(es(21, 10, 1)).unwrap();
        settle(&mut a);
        assert!(dom.inner.read().unwrap().segs.len() >= 3, "the log rolled");
        // Occupy the snapshot's final name with a directory: the rename fails,
        // so the publish cannot complete.
        let blocked = p.join("snap").join(format!("1-{}", snap_file(20)));
        fs::create_dir_all(&blocked).unwrap();
        a.install_snapshot(meta(20), b"image").unwrap();
        let batch = a.prepare_sync().unwrap().expect("a publish is pending");
        assert!(batch.run().is_err(), "the rename cannot succeed");
        drop(a);
        drop(dom);
        let dom = SharedDomain::open(&p).unwrap();
        let mut a = dom.group(1);
        assert!(a.snapshot_meta().is_none(), "nothing was published");
        assert_eq!(a.first_index(), 1, "the covered prefix is still there");
        assert_eq!(a.last_index().unwrap(), 30);
        assert_eq!(a.entries(1, 31, 1 << 20).unwrap(), es(1, 30, 1));
        drop(a);
        drop(dom);
        let _ = fs::remove_dir_all(&p);
    }

    /// A group whose writes were swept into *another* group's batch still needs
    /// a report of its own. Its raft node gates outbound messages on durability:
    /// without one it never answers the leader, and replication stalls forever
    /// even though the bytes are on the disk.
    #[test]
    fn a_group_covered_by_anothers_batch_still_gets_a_report() {
        let p = dir("owed-report");
        let dom = SharedDomain::open_with(&p, opts(4096)).unwrap();
        let mut a = dom.group(1);
        let mut b = dom.group(2);
        b.append(es(1, 5, 1)).unwrap();
        a.append(es(1, 5, 1)).unwrap();
        // Group 1's batch takes the whole domain queue, group 2's writes with it.
        let batch = a.prepare_sync().unwrap().expect("pending");
        let lsn = batch.run().unwrap();
        a.mark_durable(lsn);
        assert!(b.durable_lsn() >= lsn, "the bytes are durable");
        let owed = b.prepare_sync().unwrap();
        assert!(
            owed.is_some(),
            "group 2 was never told, so it still owes a report"
        );
        let lsn2 = owed.unwrap().run().unwrap();
        b.mark_durable(lsn2);
        assert!(
            b.prepare_sync().unwrap().is_none(),
            "told once, nothing more is owed"
        );
        drop(a);
        drop(b);
        drop(dom);
        let _ = fs::remove_dir_all(&p);
    }

    /// Two views of one log are still two logs to Raft: a truncation or a
    /// snapshot in one group must be invisible to the other, before and after a
    /// restart.
    #[test]
    fn groups_of_one_domain_are_isolated() {
        let p = dir("isolation");
        let mut dom = SharedDomain::open_with(&p, opts(4096)).unwrap();
        let mut a = dom.group(1);
        let mut b = dom.group(2);
        a.append(es(1, 30, 1)).unwrap();
        b.append(es(1, 30, 1)).unwrap();
        settle(&mut a);
        settle(&mut b);
        a.truncate_and_append(20, es(20, 5, 2)).unwrap();
        b.install_snapshot(meta(15), b"b-image").unwrap();
        settle(&mut a);
        settle(&mut b);
        for _ in 0..2 {
            assert_eq!(a.last_index().unwrap(), 24);
            assert_eq!(a.first_index(), 1);
            assert_eq!(a.term(20).unwrap(), Some(2));
            assert!(a.snapshot_meta().is_none());
            assert_eq!(b.last_index().unwrap(), 30);
            assert_eq!(b.first_index(), 16);
            assert_eq!(b.term(20).unwrap(), Some(1));
            assert_eq!(b.snapshot_meta().map(|m| m.index), Some(15));
            assert_eq!(b.snapshot_data().unwrap().as_ref(), b"b-image");
            drop(a);
            drop(b);
            drop(dom);
            dom = SharedDomain::open(&p).unwrap();
            a = dom.group(1);
            b = dom.group(2);
        }
        drop(a);
        drop(b);
        drop(dom);
        let _ = fs::remove_dir_all(&p);
    }

    /// §49 ①: snapshot-heavy GC on a shared log. Four groups interleave into
    /// every segment; three compact far ahead, one (the slow group) only a
    /// little. Dead segments whose records *all* groups superseded are
    /// reclaimed; segments the slow group still needs are pinned, and the dead
    /// records of the fast groups inside them are the space amplification. The
    /// numbers are printed as the measurement; once the slow group compacts too,
    /// everything reclaimable goes. Replay rebuilds the same live accounting.
    #[test]
    fn snapshot_heavy_gc_reclaims_dead_segments_and_pins_the_slow_group() {
        let p = dir("snapshot-gc");
        let dom = SharedDomain::open_with(&p, opts(2048)).unwrap();
        let mut g: Vec<SharedWal> = (1..=4).map(|i| dom.group(i)).collect();
        // Round-robin appends: every segment mixes all four groups.
        for round in 0..40u64 {
            for s in g.iter_mut() {
                s.append(es(round * 10 + 1, 10, 1)).unwrap();
                settle(s);
            }
        }
        let before = dom.segments();
        assert!(before > 8, "the log rolled into many segments: {before}");

        // Fast groups compact almost everything; the slow group only its prefix.
        for s in g.iter_mut().take(3) {
            s.install_snapshot(meta(390), b"img").unwrap();
            settle(s);
        }
        g[3].install_snapshot(meta(100), b"slow").unwrap();
        settle(&mut g[3]);

        let after = dom.segments();
        assert!(
            after < before,
            "segments every group superseded were reclaimed: {before} -> {after}"
        );
        // The slow group's surviving prefix is intact; the fast groups start
        // above their snapshots.
        assert_eq!(g[3].first_index(), 101);
        assert_eq!(g[3].last_index().unwrap(), 400);
        assert_eq!(g[3].entries(101, 401, 1 << 20).unwrap(), es(101, 300, 1));
        for s in g.iter_mut().take(3) {
            assert_eq!(s.first_index(), 391);
            assert_eq!(s.snapshot_meta().map(|m| m.index), Some(390));
            assert_eq!(s.entries(391, 401, 1 << 20).unwrap(), es(391, 10, 1));
        }

        // Space amplification: bytes held on disk vs records a replay still
        // needs. The slow group pins segments full of the fast groups' dead
        // records, so held bytes far exceed the live set.
        let (held, live) = {
            let d = dom.inner.read().unwrap();
            (
                d.segs.iter().map(|s| s.size()).sum::<u64>(),
                d.segs.iter().map(|s| s.live).sum::<usize>(),
            )
        };
        eprintln!(
            "snapshot-heavy GC: segments {before}->{after}, held {held} B, live records {live} \
             (slow group pins the rest; amplification is the dead records inside pinned segments)"
        );
        assert!(held > live as u64 * 64, "pinned segments carry dead weight");

        // Restart: replay rebuilds live accounting, so reclaim stays precise.
        for s in g.drain(..) {
            drop(s);
        }
        drop(dom);
        let dom = SharedDomain::open(&p).unwrap();
        let mut g: Vec<SharedWal> = (1..=4).map(|i| dom.group(i)).collect();
        assert_eq!(dom.segments(), after, "replay rebuilds the same segments");
        assert_eq!(g[3].entries(101, 401, 1 << 20).unwrap(), es(101, 300, 1));
        for s in g.iter_mut().take(3) {
            assert_eq!(s.first_index(), 391);
        }

        // Every group compacts to the end: now every pinned segment can go.
        for s in g.iter_mut() {
            s.install_snapshot(meta(400), b"done").unwrap();
            settle(s);
        }
        let final_segs = dom.segments();
        assert!(
            final_segs <= 2,
            "once every group compacts, only the active tail remains: {final_segs}"
        );
        eprintln!("snapshot-heavy GC: after every group compacts, {final_segs} segments remain");
        for s in g.drain(..) {
            drop(s);
        }
        drop(dom);
        let _ = fs::remove_dir_all(&p);
    }
}
