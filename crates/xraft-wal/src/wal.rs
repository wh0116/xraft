//! Segmented write-ahead log implementing [`LogStore`].
//!
//! Layout:
//! ```text
//! <dir>/WAL/00000000000000000001.log   segment named by its first entry index
//! <dir>/WAL/00000000000000000129.log
//! <dir>/SNAP/00000000000000000080.snap  snapshot data (atomic tmp+rename)
//! <dir>/SNAP/00000000000000000080.meta  index / term / membership
//! ```
//!
//! # Write path
//!
//! Every write encodes straight into the active segment's buffer and returns an
//! Lsn — no syscall. [`LogStore::sync`] flushes the buffer with one `write` and
//! one `fdatasync`, covering every write since the previous sync (group commit).
//! The hard state travels in the same stream as entries, so a term/vote change
//! and the entries it relates to share one fsync.
//!
//! # Crash behaviour
//!
//! Recovery scans segments in order and stops at the first incomplete or
//! CRC-invalid record; a torn tail in the last segment is trimmed. Corruption
//! in an earlier segment is reported, never silently dropped.
#![forbid(unsafe_code)]

use std::collections::{BTreeMap, HashMap};
use std::fs::{self, File, OpenOptions};
use std::io::{BufReader, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use std::time::Instant;

use xraft_core::storage::{SnapshotReader, SnapshotSink};
use xraft_core::{
    CommandId, Entry, Error, FastRecord, HardState, LogStore, Lsn, Membership, Result,
    SnapshotMeta, StoreStats, SyncBatch,
};

use crate::format::{put_u64, MAX_RECORD};
use crate::segment::{first_index_from_name, write_all_at, FastOp, Segment, WriteState};

#[derive(Debug, Clone)]
pub struct WalOptions {
    /// Roll to a new segment once the active one holds this many bytes.
    pub segment_size: u64,
    /// Pre-allocate segments to avoid per-extension metadata updates.
    pub preallocate: bool,
    /// One sparse index point every N entries.
    pub index_interval: u64,
}

impl Default for WalOptions {
    fn default() -> Self {
        WalOptions {
            segment_size: 64 * 1024 * 1024,
            preallocate: true,
            index_interval: 64,
        }
    }
}

impl WalOptions {
    pub fn with_segment_size(mut self, bytes: u64) -> Self {
        self.segment_size = bytes;
        self
    }

    pub fn with_preallocate(mut self, on: bool) -> Self {
        self.preallocate = on;
        self
    }
}

pub struct Wal {
    wal_dir: PathBuf,
    snap_dir: PathBuf,
    opts: WalOptions,
    /// Ascending by first entry index; the last one is active.
    segments: Vec<Segment>,
    hs: HardState,
    snapshot: Option<SnapshotMeta>,
    /// The current snapshot as a file: its length and a shared read handle.
    /// The bytes live on disk (Step 7); a group holding a large snapshot
    /// costs no memory for it.
    snapshot_file: Option<SnapshotFile>,
    last_index: u64,
    lsn: Lsn,
    durable_lsn: Lsn,
    /// Ring of `(index, term)` for the most recent entries. The leader looks
    /// up `term(next_index - 1)` for every follower on every `AppendEntries`;
    /// without this cache each lookup is a scan of up to `index_interval`
    /// records. Validity is checked by comparing the stored index, so stale
    /// slots after a truncation can never be mistaken for a hit.
    term_cache: Vec<(u64, u64)>,
    /// Handles of segments written since the last `prepare_sync`, deduplicated
    /// by position. Handed to the IO thread as fsync closures.
    dirty: Vec<(usize, File)>,
    /// Buffered spans owed a `write` on the IO side, in hand order. Drained into
    /// `handed.writes` by `prepare_sync`. The write runs before that round's
    /// fsync so a worker never issues a `write` the cache manager serialises
    /// behind a concurrent flush of the same file (Step 17).
    writes: Vec<WriteJob>,
    /// File work that must run on the IO thread in Lsn order, after the fsyncs
    /// of the batch it is attached to: directory syncs after a roll, snapshot
    /// files, deletion of compacted segments.
    deferred: Vec<Box<dyn FnOnce() -> Result<()> + Send>>,
    /// Both of the above once handed to a batch, shared by every batch of this
    /// WAL. A driver may run only the newest of several queued batches (one
    /// fsync covers the writes before it), so a batch drains this queue rather
    /// than carrying its own slice: a discarded batch's work is still done.
    handed: Arc<Mutex<Handed>>,
    /// Held for the whole of one IO run, so runs of this WAL never overlap: a
    /// write of the next round must not race the fsync of this one.
    io: Arc<Mutex<()>>,
    /// Fast Mode: accepted commands whose ordering entry has not committed.
    /// Lives in the same record stream as the log (`FastAppend` /
    /// `FastResolved` records), so one fsync covers everything; when a
    /// truncation or compaction would drop the records holding them, they are
    /// re-emitted into the active segment.
    fast: HashMap<CommandId, FastRecord>,
    /// Per-group instrumentation, registered with the runtime at open time.
    stats: Arc<StoreStats>,
}

/// Term cache capacity (entries). 64 Ki × 16 B = 1 MiB.
const TERM_CACHE: usize = 1 << 16;

/// One buffered span owed a `write` on the IO side. Captures the segment's
/// shared write-state directly (the WAL is single-writer, so no segment lookup
/// is needed): the IO thread writes the span and advances `written` past it.
struct WriteJob {
    ws: Arc<Mutex<WriteState>>,
    span: Arc<Vec<u8>>,
    file: File,
    len: u64,
}

/// Run one handed buffer write on the IO thread. Read the offset under the
/// write-state lock, write the span **without** the lock (it stays in `pending`,
/// so a concurrent reader sees it from memory), then advance `written` and pop
/// the span under the lock again. The io lock makes runs sequential, so the
/// front of `pending` is always this span and no fsync is in flight.
fn run_write(job: WriteJob) -> Result<()> {
    let WriteJob {
        ws,
        span,
        file,
        len,
    } = job;
    let off = ws.lock().unwrap().written;
    write_all_at(&file, off, &span)?;
    let mut w = ws.lock().unwrap();
    w.written += len;
    w.pending.pop_front();
    w.pending_bytes -= len as usize;
    Ok(())
}

/// Durability work handed to a sync batch, not yet run.
#[derive(Default)]
struct Handed {
    /// Buffer writes, in hand order. Run **before** the fsyncs below: a write
    /// and an fsync of the same file must never overlap.
    writes: Vec<Box<dyn FnOnce() -> Result<()> + Send>>,
    /// Newest fsync handle per segment position. One fsync of a file makes
    /// every write to it durable, so handles of discarded batches fold into
    /// the newest one instead of costing an fsync each.
    dirty: BTreeMap<usize, File>,
    /// One-shot file work in Lsn order. Unlike an fsync it is not cumulative:
    /// a publish or an unlink that is dropped never happens.
    deferred: Vec<Box<dyn FnOnce() -> Result<()> + Send>>,
}

impl Wal {
    pub fn open(dir: impl AsRef<Path>) -> Result<Self> {
        Self::open_with(dir, WalOptions::default())
    }

    pub fn open_with(dir: impl AsRef<Path>, opts: WalOptions) -> Result<Self> {
        let dir = dir.as_ref();
        let wal_dir = dir.join("WAL");
        let snap_dir = dir.join("SNAP");
        fs::create_dir_all(&wal_dir)?;
        fs::create_dir_all(&snap_dir)?;

        let mut wal = Wal {
            wal_dir,
            snap_dir,
            opts,
            segments: Vec::new(),
            hs: HardState::default(),
            snapshot: None,
            snapshot_file: None,
            last_index: 0,
            lsn: 0,
            durable_lsn: 0,
            term_cache: vec![(0, 0); TERM_CACHE],
            dirty: Vec::new(),
            writes: Vec::new(),
            deferred: Vec::new(),
            handed: Arc::new(Mutex::new(Handed::default())),
            io: Arc::new(Mutex::new(())),
            fast: HashMap::new(),
            stats: Arc::new(StoreStats::default()),
        };
        wal.load_snapshot()?;
        wal.discard_stale_staging()?;
        wal.recover_segments()?;
        wal.validate_prefix()?;
        Ok(wal)
    }

    #[inline]
    fn cache_get(&self, index: u64) -> Option<u64> {
        let (i, term) = self.term_cache[(index as usize) & (TERM_CACHE - 1)];
        (i == index).then_some(term)
    }

    #[inline]
    fn cache_put(&mut self, index: u64, term: u64) {
        self.term_cache[(index as usize) & (TERM_CACHE - 1)] = (index, term);
    }

    pub fn options(&self) -> &WalOptions {
        &self.opts
    }

    /// Number of segment files currently held open.
    pub fn segment_count(&self) -> usize {
        self.segments.len()
    }

    /// Bytes encoded but not yet handed to the OS (active segment buffer).
    pub fn buffered_bytes(&self) -> u64 {
        self.segments
            .last()
            .map(|s| s.buffered_bytes() as u64)
            .unwrap_or(0)
    }
}

impl Wal {
    fn active(&mut self) -> &mut Segment {
        self.segments.last_mut().expect("at least one segment")
    }

    fn prealloc(&self) -> u64 {
        if self.opts.preallocate {
            self.opts.segment_size
        } else {
            0
        }
    }

    fn load_snapshot(&mut self) -> Result<()> {
        let mut best: Option<(u64, PathBuf)> = None;
        for entry in fs::read_dir(&self.snap_dir)? {
            let path = entry?.path();
            if path.extension().and_then(|e| e.to_str()) != Some("meta") {
                continue;
            }
            if let Some(idx) = first_index_from_name(&path) {
                if best.as_ref().map(|(b, _)| idx > *b).unwrap_or(true) {
                    best = Some((idx, path));
                }
            }
        }
        let Some((index, meta_path)) = best else {
            return Ok(());
        };
        let raw = fs::read(&meta_path)?;
        let meta = decode_snapshot_meta(&raw)?;
        if meta.index != index {
            return Err(Error::Storage(format!(
                "snapshot meta index {} does not match file name {index}",
                meta.index
            )));
        }
        let data_path = self.snap_dir.join(snap_file(index));
        let len = fs::metadata(&data_path)
            .map_err(|e| Error::Storage(format!("snapshot data {}: {e}", data_path.display())))?
            .len();
        let read = File::open(&data_path)
            .map_err(|e| Error::Storage(format!("snapshot data {}: {e}", data_path.display())))?;
        self.snapshot = Some(meta);
        self.snapshot_file = Some(SnapshotFile {
            staging: data_path.clone(),
            path: data_path,
            len,
            read: Mutex::new(read),
        });
        self.last_index = index;
        Ok(())
    }

    /// A snapshot that was being written when the process died is not a
    /// snapshot: only `.snap` + `.meta` pairs committed by rename count. Drop
    /// the staging files so they neither accumulate nor confuse an operator.
    fn discard_stale_staging(&self) -> Result<()> {
        for entry in fs::read_dir(&self.snap_dir)? {
            let path = entry?.path();
            if path.extension().and_then(|e| e.to_str()) == Some("tmp") {
                let _ = fs::remove_file(&path);
            }
        }
        Ok(())
    }

    fn recover_segments(&mut self) -> Result<()> {
        let mut names: Vec<(u64, PathBuf)> = Vec::new();
        for entry in fs::read_dir(&self.wal_dir)? {
            let path = entry?.path();
            if path.extension().and_then(|e| e.to_str()) != Some("log") {
                continue;
            }
            if let Some(idx) = first_index_from_name(&path) {
                names.push((idx, path));
            }
        }
        names.sort_by_key(|(i, _)| *i);

        let total = names.len();
        let skip_up_to = self.snapshot.as_ref().map(|s| s.index).unwrap_or(0);
        for (pos, (hint, path)) in names.iter().enumerate() {
            let mut r = Segment::recover(path, self.opts.index_interval, skip_up_to)?;
            if let Some(hs) = r.hard_state {
                self.hs = hs;
            }
            // Segments are recovered in order, so resolutions follow the
            // appends they undo; a duplicate append is idempotent.
            for op in r.fast {
                match op {
                    FastOp::Append(rec) => {
                        self.fast.insert(rec.id, rec);
                    }
                    FastOp::Resolved(ids) => {
                        for id in ids {
                            self.fast.remove(&id);
                        }
                    }
                }
            }
            // A segment the snapshot covers end to end can still be on disk:
            // unlinking it is the last step of the commit, so a crash in that
            // window leaves a file with nothing left to recover. It holds no
            // entries, so it is not a log boundary either — skip it rather
            // than let its file name look like the start of the log.
            if *hint <= skip_up_to && r.segment.next_index == r.segment.first_index {
                continue;
            }
            if let Some(prev) = self.segments.last() {
                if r.segment.next_index > r.segment.first_index
                    && r.segment.first_index != prev.next_index
                {
                    return Err(Error::Storage(format!(
                        "gap between segments: {} ends at {}, {} starts at {}",
                        prev.path.display(),
                        prev.next_index,
                        path.display(),
                        r.segment.first_index
                    )));
                }
            }
            if r.segment.next_index > r.segment.first_index {
                self.last_index = self.last_index.max(r.segment.next_index - 1);
            }
            let is_last = pos + 1 == total;
            if r.valid_len != r.file_len {
                if !is_last {
                    return Err(Error::Storage(format!(
                        "corruption in non-final segment {} ({}/{} bytes valid)",
                        path.display(),
                        r.valid_len,
                        r.file_len
                    )));
                }
                // Torn tail: drop it so the next append overwrites cleanly.
                r.segment.trim_to_valid()?;
            }
            self.segments.push(r.segment);
        }

        if self.segments.is_empty() {
            let first = self.first_index_of().max(self.last_index + 1);
            let seg = Segment::create(
                &self.wal_dir,
                first,
                self.prealloc(),
                self.opts.index_interval,
            )?;
            fsync_dir(&self.wal_dir)?;
            self.segments.push(seg);
        }
        Ok(())
    }

    fn validate_prefix(&self) -> Result<()> {
        let first = self.first_index_of();
        if self.last_index + 1 < first {
            return Err(Error::Storage(format!(
                "log ends at {} but a snapshot requires entries from {first}",
                self.last_index
            )));
        }
        if let Some(seg) = self.segments.first() {
            if seg.next_index > seg.first_index && seg.first_index != first {
                return Err(Error::Storage(format!(
                    "log starts at {} but {} is required (prefix lost)",
                    seg.first_index, first
                )));
            }
        }
        Ok(())
    }

    fn maybe_roll(&mut self) -> Result<()> {
        let segment_size = self.opts.segment_size;
        let need = {
            let a = self.active();
            a.size_estimate() >= segment_size && a.next_index > a.first_index
        };
        if need {
            // Write the outgoing segment's buffer through synchronously. A roll
            // freezes this segment, and recovery is segment-structure-sensitive:
            // its bytes must be in the OS even if no batch ever runs (a crash
            // right after a roll). Rolls are rare, so this worker write — under
            // the io lock, clear of any concurrent fsync — costs nothing on the
            // hot path, which hands its writes to the IO thread instead.
            self.drain_writes()?;
            let first = self.last_index + 1;
            let seg = Segment::create(
                &self.wal_dir,
                first,
                self.prealloc(),
                self.opts.index_interval,
            )?;
            self.defer_dir_sync();
            self.segments.push(seg);
        }
        Ok(())
    }

    /// Remember that the active segment received bytes that are not yet durable.
    fn mark_active_dirty(&mut self) -> Result<()> {
        let idx = self.segments.len() - 1;
        if self.dirty.last().map(|(i, _)| *i).unwrap_or(usize::MAX) != idx {
            let handle = self.active().sync_handle()?;
            self.dirty.push((idx, handle));
        }
        Ok(())
    }

    fn defer_dir_sync(&mut self) {
        let dir = self.wal_dir.clone();
        self.deferred.push(Box::new(move || fsync_dir(&dir)));
    }

    /// Queue the deletion of compacted segments for the IO thread. Handles are
    /// closed here (Windows refuses to delete open files); only the unlink is
    /// deferred, and only after the batch's fsyncs have run.
    fn defer_remove(&mut self, seg: Segment) {
        let path = seg.path.clone();
        drop(seg);
        self.deferred.push(Box::new(move || {
            let _ = fs::remove_file(&path);
            Ok(())
        }));
    }

    /// Delete entries `from..` and append `entries` starting at `from`.
    fn truncate_to(&mut self, from: u64) -> Result<()> {
        // A physical cut must not race an in-flight IO write to the same file:
        // drain every pending write first. Rare path (a conflicting append).
        self.drain_writes()?;
        let pos = self
            .segments
            .iter()
            .rposition(|s| s.first_index <= from)
            .ok_or(Error::OutOfRange { index: from })?;
        let offset = self.segments[pos].offset_of(from)?;
        // Handles beyond the cut are closed now; their files are unlinked by
        // the IO thread once this write is durable.
        let stale: Vec<Segment> = self.segments.drain(pos + 1..).collect();
        self.dirty.retain(|(i, _)| *i <= pos);
        for seg in stale {
            self.defer_remove(seg);
        }
        let hs = self.hs;
        {
            let seg = self.active();
            seg.truncate(offset, from)?;
            // Re-emit the hard state so a crash right here cannot lose term/vote.
            seg.append_hard_state(&hs);
        }
        self.last_index = from - 1;
        // Records that lived in the cut-off tail are re-emitted here; replay
        // folds duplicates by id.
        self.reemit_fast();
        self.mark_active_dirty()?;
        // The physical cut happened now; write the re-emitted records through
        // synchronously so a crash before the next batch recovers them rather
        // than a torn tail. Rare path; the io lock keeps it clear of fsync.
        self.drain_writes()
    }

    /// Write every unresolved fast record into the active segment again. The
    /// records already in the stream stay where they are; a replay sees both
    /// copies and keeps one.
    fn reemit_fast(&mut self) {
        if self.fast.is_empty() {
            return;
        }
        let mut recs: Vec<FastRecord> = self.fast.values().cloned().collect();
        recs.sort_by_key(|r| (r.id.client, r.id.seq));
        for rec in &recs {
            self.active().append_fast(rec);
        }
    }

    /// Logical half of snapshot compaction: drop covered segments from the
    /// in-memory list and move `first_index` past the cut. Returns the
    /// segments that became covered; their files are unlinked only once the
    /// snapshot is committed (see [`Wal::defer_snapshot_commit`]). Until then
    /// they are a harmless superset of the log.
    fn compact_for_snapshot(&mut self, meta: &SnapshotMeta) -> Result<Vec<Segment>> {
        let keep = self
            .segments
            .iter()
            .position(|s| s.next_index >= meta.index + 2);
        let removed = match keep {
            None => {
                let removed: Vec<Segment> = self.segments.drain(..).collect();
                self.dirty.clear();
                let first = meta.index + 1;
                let seg = Segment::create(
                    &self.wal_dir,
                    first,
                    self.prealloc(),
                    self.opts.index_interval,
                )?;
                self.defer_dir_sync();
                self.segments.push(seg);
                removed
            }
            Some(k) => {
                let removed: Vec<Segment> = self.segments.drain(..k).collect();
                self.dirty.retain(|(i, _)| *i >= k);
                // Positions shifted by `k`.
                for (i, _) in self.dirty.iter_mut() {
                    *i -= k;
                }
                // The cut point lives in the earliest surviving segment, which
                // is usually not the active one. A file cannot be cut from the
                // front, so the covered prefix stays on disk (bounded by one
                // segment) and is ignored logically here and on recovery.
                if self.segments[0].first_index <= meta.index {
                    self.segments[0].first_index = meta.index + 1;
                }
                removed
            }
        };
        // Term, vote and commit index live in the record stream like everything
        // else, and the segment holding their latest copy may be one of the
        // covered ones. Write them into the active segment again: a restart
        // must never forget a vote (at most one leader per term rests on it).
        // The record is durable with the batch that unlinks the old segments,
        // which run after that batch's fsyncs.
        let hs = self.hs;
        self.active().append_hard_state(&hs);
        // Unresolved fast records may have lived in a dropped segment: they
        // are not covered by the snapshot (their ordering entry never
        // committed), so they move into the active segment.
        self.reemit_fast();
        self.mark_active_dirty()?;
        // The segment list changed now (a new active file, or a moved boundary),
        // but the re-emitted records only reach the OS when a batch runs. A crash
        // before that batch — or a driver dropping it — must still recover a
        // consistent structure, so write them through synchronously here. Rare
        // path; the io lock keeps these writes clear of any concurrent fsync.
        self.drain_writes()?;
        Ok(removed)
    }

    /// Snapshot commit and superseded-file cleanup, queued for the IO thread
    /// as one closure, in one order: data, then meta, then directory, then
    /// the segments the snapshot covered. Recovery ignores a `.snap` whose
    /// `.meta` is missing, so a crash halfway is harmless — and until the
    /// rename the old segments are still there, so a crash before it reopens
    /// the pre-snapshot log instead of nothing.
    /// Meta layout: `[u64 index][u64 term][membership]`. The membership is
    /// capped by `MAX_RECORD` like any other record so a corrupt length cannot
    /// make recovery allocate without bound. The data file is already written
    /// (staging); the IO thread makes it durable and gives it its final name.
    fn defer_snapshot_commit(
        &mut self,
        meta: &SnapshotMeta,
        staging: File,
        staging_path: PathBuf,
        covered: Vec<Segment>,
    ) -> Result<()> {
        let snap_path = self.snap_dir.join(snap_file(meta.index));
        let meta_path = self.snap_dir.join(meta_file(meta.index));
        let mut enc = Vec::with_capacity(20 + meta.membership.encoded_len());
        put_u64(&mut enc, meta.index);
        put_u64(&mut enc, meta.term);
        meta.membership.encode(&mut enc);
        enc.extend_from_slice(&meta.crc32c.to_le_bytes());
        if enc.len() > MAX_RECORD as usize {
            return Err(Error::Storage("snapshot meta exceeds record cap".into()));
        }
        let snap_dir = self.snap_dir.clone();
        let older_than = meta.index;
        // The covered segments travel to the IO thread: closing a preallocated
        // segment is a metadata operation, and the raft thread has better use
        // for the microseconds.
        self.deferred.push(Box::new(move || {
            staging.sync_all()?;
            fs::rename(&staging_path, &snap_path)?;
            write_atomic(&meta_path, &enc)?;
            fsync_dir(&snap_dir)?;
            // Superseded snapshot files.
            for entry in fs::read_dir(&snap_dir)? {
                let path = entry?.path();
                if let Some(idx) = first_index_from_name(&path) {
                    if idx < older_than {
                        let _ = fs::remove_file(&path);
                    }
                }
            }
            // Only now the log prefix the snapshot covers.
            for seg in covered {
                let path = seg.path.clone();
                drop(seg);
                let _ = fs::remove_file(&path);
            }
            Ok(())
        }));
        Ok(())
    }

    /// Logical half of installing snapshot `meta` whose data is in `staging`
    /// (a fully written temp file): compact the log, record the meta, hand the
    /// file work to the IO thread. If we crash before that runs, neither the
    /// rename nor the deletions happened, and the old segments remain a valid
    /// superset of the log.
    fn install_staged(
        &mut self,
        meta: SnapshotMeta,
        staging: File,
        staging_path: PathBuf,
        len: u64,
    ) -> Result<Lsn> {
        if let Some(current) = &self.snapshot {
            if meta.index < current.index {
                // Older than what we already hold: the node refuses such a
                // transfer before it reaches the store; a store that accepted
                // it would keep a log starting after the new snapshot.
                return Err(Error::OutOfRange { index: meta.index });
            }
        }
        if meta.index > self.last_index {
            // An installed snapshot the local log does not reach: a lagging
            // follower whose log is a prefix of the leader's image. The log
            // now ends at the snapshot, exactly as after a reopen.
            self.last_index = meta.index;
        }
        let covered = self.compact_for_snapshot(&meta)?;
        self.defer_snapshot_commit(&meta, staging, staging_path.clone(), covered)?;
        self.cache_put(meta.index, meta.term);
        // A read handle opened on the staging path follows the file through
        // the rename, so the leader can serve this snapshot right away; new
        // readers try the final name first and the staging name while the IO
        // thread has not caught up yet.
        let read = File::open(&staging_path)?;
        let final_path = self.snap_dir.join(snap_file(meta.index));
        self.snapshot = Some(meta);
        self.snapshot_file = Some(SnapshotFile {
            path: final_path,
            staging: staging_path,
            len,
            read: Mutex::new(read),
        });
        self.lsn += 1;
        Ok(self.lsn)
    }

    /// Hand the active segment's buffer to the IO side (no syscall). The write
    /// runs on the IO thread before that round's fsync; the span stays readable
    /// in `pending` until then.
    fn hand_active(&mut self) -> Result<()> {
        if let Some((span, file, ws)) = self.active().hand()? {
            let len = span.len() as u64;
            self.writes.push(WriteJob {
                ws,
                span,
                file,
                len,
            });
        }
        Ok(())
    }

    /// Drain every in-flight and queued buffer write synchronously before a
    /// physical truncation. Holds the io lock so no IO run — and thus no fsync —
    /// overlaps these writes, cancels the queued write jobs, then flushes each
    /// segment's pending+buffer to the OS. Afterwards `pending` is empty and no
    /// job can advance `written` past the cut.
    fn drain_writes(&mut self) -> Result<()> {
        let _io = self.io.lock().unwrap();
        self.writes.clear();
        self.handed.lock().unwrap().writes.clear();
        for seg in &mut self.segments {
            seg.flush()?;
        }
        Ok(())
    }
}

impl LogStore for Wal {
    fn append(&mut self, entries: Vec<Entry>) -> Result<Lsn> {
        let from = self.last_index + 1;
        self.truncate_and_append(from, entries)
    }

    fn truncate_and_append(&mut self, from: u64, entries: Vec<Entry>) -> Result<Lsn> {
        let st = self.stats.clone();
        let _t = st.append.start();
        let first = self.first_index_of();
        if from < first || from > self.last_index + 1 {
            return Err(Error::OutOfRange { index: from });
        }
        if entries.is_empty() && from > self.last_index {
            return Ok(self.lsn);
        }
        if from <= self.last_index {
            self.truncate_to(from)?;
        }
        if !entries.is_empty() {
            for (offset, e) in entries.iter().enumerate() {
                let expected = from + offset as u64;
                if e.index != expected {
                    return Err(Error::Storage(format!(
                        "non-contiguous entry: expected {expected}, got {}",
                        e.index
                    )));
                }
                // Checked per entry so a single large append still rolls.
                self.maybe_roll()?;
                self.active().append_entry(e);
                self.last_index = e.index;
                self.cache_put(e.index, e.term);
            }
            self.mark_active_dirty()?;
        }
        self.lsn += 1;
        Ok(self.lsn)
    }

    fn set_hard_state(&mut self, hs: HardState) -> Result<Lsn> {
        let st = self.stats.clone();
        let _t = st.hard_state.start();
        self.hs = hs;
        self.maybe_roll()?;
        self.active().append_hard_state(&hs);
        self.mark_active_dirty()?;
        self.lsn += 1;
        Ok(self.lsn)
    }

    fn install_snapshot(&mut self, meta: SnapshotMeta, data: &[u8]) -> Result<Lsn> {
        // Whole-buffer hosts: stage the bytes to the page cache here (one
        // write, no fsync) and take the streaming path from there, so the
        // snapshot is readable the moment this returns, like any other.
        let mut sink = self.snapshot_sink(&meta)?;
        sink.write_all(data)?;
        self.commit_snapshot_sink(meta, sink)
    }

    fn snapshot_sink(&mut self, meta: &SnapshotMeta) -> Result<Box<dyn SnapshotSink + Send>> {
        let st = self.stats.clone();
        let _t = st.snapshot.start();
        let path = ws_staging_path(&self.snap_dir, meta);
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(true)
            .open(&path)?;
        Ok(Box::new(WalSink {
            file: Some(file),
            buf: Vec::with_capacity(256 << 10),
            len: 0,
            crc: xraft_core::crc32c::Crc32c::default(),
        }))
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
            .ok_or_else(|| Error::Storage("snapshot sink belongs to another store".into()))?;
        let len = ws.written();
        let crc = ws.checksum();
        // A follower pours the leader's bytes in here: the leader's checksum
        // travels with every chunk, so a corrupt image is refused before it
        // becomes this replica's state.
        if meta.crc32c != 0 && meta.crc32c != crc {
            return Err(Error::ChecksumMismatch);
        }
        let staging = ws.take_file()?; // flushes the buffer into the file (OS, not disk)
        drop(sink);
        let staging_path = ws_staging_path(&self.snap_dir, &meta);
        let meta = SnapshotMeta {
            crc32c: crc,
            ..meta
        };
        self.install_staged(meta, staging, staging_path, len)
    }

    fn prepare_sync(&mut self) -> Result<Option<SyncBatch>> {
        let st = self.stats.clone();
        let _t = st.prepare.start();
        // `durable_lsn < lsn` with nothing dirty means a batch holding those
        // writes is already running on the IO thread; producing an empty batch
        // here would ping-pong between the two threads until it reports back.
        if self.dirty.is_empty() && self.deferred.is_empty() && self.writes.is_empty() {
            return Ok(None);
        }
        // Hand the buffered bytes to the IO side (no syscall here): the write
        // runs on the IO thread before this round's fsync, so a worker never
        // issues a `write` the cache manager serialises behind a concurrent
        // flush of the same file (Step 17). Reads see the span in `pending`.
        let t = Instant::now();
        self.hand_active()?;
        st.prepare_flush_ns
            .fetch_add(t.elapsed().as_nanos() as u64, Ordering::Relaxed);
        let t = Instant::now();
        {
            let mut handed = self.handed.lock().unwrap();
            for job in std::mem::take(&mut self.writes) {
                handed.writes.push(Box::new(move || run_write(job)));
            }
            for (pos, handle) in std::mem::take(&mut self.dirty) {
                handed.dirty.insert(pos, handle);
            }
            handed.deferred.append(&mut self.deferred);
        }
        let mut batch = SyncBatch::new(self.lsn);
        let handed = self.handed.clone();
        let io = self.io.clone();
        batch.push(move || {
            // One run at a time: a write of the next round must not race the
            // fsync of this one, and a batch that finds the queue empty must
            // still wait for the run that took its work.
            let _io = io.lock().unwrap();
            // Drain everything handed so far, not just this batch's share: the
            // driver may have discarded older batches of this WAL.
            let (writes, dirty, deferred) = {
                let mut handed = handed.lock().unwrap();
                (
                    std::mem::take(&mut handed.writes),
                    std::mem::take(&mut handed.dirty),
                    std::mem::take(&mut handed.deferred),
                )
            };
            // Writes first, then fsyncs: a write and an fsync of the same file
            // must never overlap. The io lock makes runs sequential, so every
            // write of this round lands before any of its fsyncs starts.
            for w in writes {
                w()?;
            }
            for (_, handle) in dirty {
                handle.sync_data()?;
            }
            // Every handle is closed by now: Windows refuses to unlink a file
            // that is still open, and the deferred work unlinks segments.
            for op in deferred {
                op()?;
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
        if lsn > self.durable_lsn {
            self.durable_lsn = lsn;
        }
    }

    fn durable_lsn(&self) -> Lsn {
        let st = self.stats.clone();
        let _t = st.meta.start();
        self.durable_lsn
    }

    fn first_index(&self) -> u64 {
        let st = self.stats.clone();
        let _t = st.meta.start();
        self.first_index_of()
    }

    fn last_index(&self) -> Result<u64> {
        let st = self.stats.clone();
        let _t = st.meta.start();
        Ok(self.last_index)
    }

    fn term(&mut self, index: u64) -> Result<Option<u64>> {
        let st = self.stats.clone();
        let _t = st.term.start();
        if index == 0 {
            return Ok(None);
        }
        if let Some(s) = &self.snapshot {
            if index == s.index {
                return Ok(Some(s.term));
            }
            if index < s.index {
                return Ok(None);
            }
        }
        if index < self.first_index_of() || index > self.last_index {
            return Ok(None);
        }
        if let Some(term) = self.cache_get(index) {
            return Ok(Some(term));
        }
        let mut out = Vec::new();
        self.read_into(index, index + 1, 1, &mut out)?;
        Ok(out.first().map(|e| e.term))
    }

    fn entries(&mut self, lo: u64, hi: u64, max: usize) -> Result<Vec<Entry>> {
        let st = self.stats.clone();
        let _t = st.entries.start();
        if lo < self.first_index_of() {
            return Err(Error::OutOfRange { index: lo });
        }
        let hi = hi.min(self.last_index + 1);
        let mut out = Vec::new();
        if lo >= hi || max == 0 {
            return Ok(out);
        }
        let t = Instant::now();
        self.read_into(lo, hi, max, &mut out)?;
        st.entries_io_ns
            .fetch_add(t.elapsed().as_nanos() as u64, Ordering::Relaxed);
        Ok(out)
    }

    fn hard_state(&self) -> HardState {
        let st = self.stats.clone();
        let _t = st.meta.start();
        self.hs
    }

    fn snapshot_meta(&self) -> Option<SnapshotMeta> {
        let st = self.stats.clone();
        let _t = st.meta.start();
        self.snapshot.clone()
    }

    fn snapshot_data(&self) -> Result<Arc<[u8]>> {
        let st = self.stats.clone();
        let _t = st.snapshot.start();
        let Some(f) = &self.snapshot_file else {
            return Ok(Arc::from(&[][..]));
        };
        let mut read = f.read.lock().unwrap();
        read.seek(SeekFrom::Start(0))?;
        let mut data = Vec::with_capacity(f.len as usize);
        read.read_to_end(&mut data)?;
        let expect = self.snapshot.as_ref().map(|m| m.crc32c).unwrap_or(0);
        if expect != 0 && expect != xraft_core::crc32c::crc32c(&data) {
            return Err(Error::ChecksumMismatch);
        }
        Ok(Arc::from(data))
    }

    fn snapshot_reader(&self) -> Result<Box<dyn SnapshotReader + Send>> {
        let st = self.stats.clone();
        let _t = st.snapshot.start();
        let f = self
            .snapshot_file
            .as_ref()
            .ok_or_else(|| Error::Storage("no snapshot to read".into()))?;
        let file = match File::open(&f.path) {
            Ok(file) => file,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => File::open(&f.staging)?,
            Err(e) => return Err(e.into()),
        };
        Ok(Box::new(WalSnapshotReader {
            file: BufReader::with_capacity(256 << 10, file),
            expect: self.snapshot.as_ref().map(|m| m.crc32c).unwrap_or(0),
            crc: xraft_core::crc32c::Crc32c::default(),
        }))
    }

    fn snapshot_len(&self) -> Result<u64> {
        let st = self.stats.clone();
        let _t = st.snapshot.start();
        Ok(self.snapshot_file.as_ref().map(|f| f.len).unwrap_or(0))
    }

    fn snapshot_range(&self, offset: u64, buf: &mut [u8]) -> Result<usize> {
        let st = self.stats.clone();
        let _t = st.snapshot.start();
        let Some(f) = &self.snapshot_file else {
            return Ok(0);
        };
        let mut read = f.read.lock().unwrap();
        read.seek(SeekFrom::Start(offset.min(f.len)))?;
        let mut filled = 0usize;
        while filled < buf.len() {
            let n = read.read(&mut buf[filled..])?;
            if n == 0 {
                break;
            }
            filled += n;
        }
        Ok(filled)
    }

    fn fast_append(&mut self, rec: &FastRecord) -> Result<Lsn> {
        let st = self.stats.clone();
        let _t = st.fast.start();
        if self.fast.contains_key(&rec.id) {
            return Ok(self.lsn);
        }
        self.maybe_roll()?;
        self.active().append_fast(rec);
        self.mark_active_dirty()?;
        self.fast.insert(rec.id, rec.clone());
        self.lsn += 1;
        Ok(self.lsn)
    }

    fn fast_unresolved(&self) -> Vec<FastRecord> {
        let st = self.stats.clone();
        let _t = st.fast.start();
        let mut out: Vec<FastRecord> = self.fast.values().cloned().collect();
        out.sort_by_key(|r| (r.id.client, r.id.seq));
        out
    }

    fn fast_resolve(&mut self, ids: &[CommandId]) -> Result<Lsn> {
        let st = self.stats.clone();
        let _t = st.fast.start();
        let removed: Vec<CommandId> = ids
            .iter()
            .copied()
            .filter(|id| self.fast.remove(id).is_some())
            .collect();
        if removed.is_empty() {
            return Ok(0);
        }
        self.maybe_roll()?;
        self.active().append_fast_resolved(&removed);
        self.mark_active_dirty()?;
        self.lsn += 1;
        Ok(self.lsn)
    }
    fn stats(&self) -> Option<Arc<StoreStats>> {
        Some(self.stats.clone())
    }
}

impl Wal {
    /// Uninstrumented body of `first_index`. Internal callers use this so the
    /// `meta` counter counts only external reads: the shared store's internals
    /// do not go through its trait method either, and the A/B must count the
    /// same things.
    fn first_index_of(&self) -> u64 {
        self.snapshot.as_ref().map(|s| s.index + 1).unwrap_or(1)
    }

    /// Read path shared by `entries` and `term`. Reads through the segments'
    /// three regions (file, pending, buffer), so it observes the current
    /// buffered state without flushing — a read must not issue a `write` that
    /// the cache manager would serialise behind a concurrent fsync.
    fn read_into(&mut self, lo: u64, hi: u64, max: usize, out: &mut Vec<Entry>) -> Result<()> {
        let before = out.len();
        let mut pos = self
            .segments
            .iter()
            .rposition(|s| s.first_index <= lo)
            .ok_or(Error::OutOfRange { index: lo })?;
        let mut offset: Option<u64> = None;
        while out.len() < max && pos < self.segments.len() {
            let (s_first, s_next) = (
                self.segments[pos].first_index,
                self.segments[pos].next_index,
            );
            let seg_lo = lo.max(s_first);
            let seg_hi = hi.min(s_next);
            if seg_lo < seg_hi {
                let seg = &mut self.segments[pos];
                let start = match offset {
                    Some(o) => o,
                    None => seg.offset_of(seg_lo)?,
                };
                seg.read_entry_range_from(start, seg_lo, seg_hi, max, out)?;
                offset = None;
            }
            if hi <= s_next {
                break;
            }
            pos += 1;
        }
        // Every decoded entry also warms the term cache.
        for e in &out[before..] {
            self.cache_put(e.index, e.term);
        }
        Ok(())
    }
}

pub(crate) fn snap_file(index: u64) -> String {
    format!("{index:020}.snap")
}

pub(crate) fn meta_file(index: u64) -> String {
    format!("{index:020}.meta")
}

pub(crate) fn decode_snapshot_meta(raw: &[u8]) -> Result<SnapshotMeta> {
    fn take<'a>(p: &mut &'a [u8], n: usize) -> Result<&'a [u8]> {
        if p.len() < n {
            return Err(Error::Storage("truncated snapshot meta".into()));
        }
        let (a, b) = p.split_at(n);
        *p = b;
        Ok(a)
    }
    let mut p = raw;
    let index = u64::from_le_bytes(take(&mut p, 8)?.try_into().unwrap());
    let term = u64::from_le_bytes(take(&mut p, 8)?.try_into().unwrap());
    let (membership, rest) = Membership::decode_prefix(p).map_err(|e| {
        Error::Storage(format!(
            "snapshot meta at index {index} has an invalid membership: {e}"
        ))
    })?;
    // Written since Step 8; a meta file from before it has no checksum, and
    // its snapshot stays unverified rather than unreadable.
    let crc32c = if rest.len() >= 4 {
        u32::from_le_bytes(rest[..4].try_into().unwrap())
    } else {
        0
    };
    Ok(SnapshotMeta {
        index,
        term,
        membership,
        crc32c,
    })
}

pub(crate) fn write_atomic(path: &Path, data: &[u8]) -> Result<()> {
    let tmp = path.with_extension("tmp");
    {
        let mut f = File::create(&tmp)?;
        f.write_all(data)?;
        f.sync_all()?;
    }
    fs::rename(&tmp, path)?;
    Ok(())
}

/// The current snapshot as the store sees it: where its bytes are (the final
/// name once the IO thread has renamed it, the staging name until then) and a
/// shared read handle for serving chunks.
pub(crate) struct SnapshotFile {
    pub(crate) path: PathBuf,
    pub(crate) staging: PathBuf,
    pub(crate) len: u64,
    pub(crate) read: Mutex<File>,
}

/// Staging name of the snapshot `meta` is being written to.
pub(crate) fn ws_staging_path(snap_dir: &Path, meta: &SnapshotMeta) -> PathBuf {
    snap_dir
        .join(snap_file(meta.index))
        .with_extension("snap.tmp")
}

/// Snapshot writer over a staging file. Small writes (a state machine
/// emitting record by record) accumulate in a 256 KiB buffer; the file sees
/// `write`s of at most that size. Nothing is fsynced here — that is the IO
/// thread's part of the commit, after the last byte is in.
pub(crate) struct WalSink {
    file: Option<File>,
    buf: Vec<u8>,
    len: u64,
    crc: xraft_core::crc32c::Crc32c,
}

impl WalSink {
    /// A sink over a fresh staging file at `path`.
    pub(crate) fn create(path: &Path) -> Result<Self> {
        let file = OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .open(path)?;
        Ok(WalSink {
            file: Some(file),
            buf: Vec::with_capacity(256 << 10),
            len: 0,
            crc: xraft_core::crc32c::Crc32c::default(),
        })
    }
}

impl SnapshotSink for WalSink {
    fn write_all(&mut self, data: &[u8]) -> Result<()> {
        self.len += data.len() as u64;
        self.crc.update(data);
        // Large pieces go straight through; small ones share one write.
        if data.len() >= self.buf.capacity() {
            self.flush_buf()?;
            self.file.as_mut().expect("open").write_all(data)?;
            return Ok(());
        }
        if self.buf.len() + data.len() > self.buf.capacity() {
            self.flush_buf()?;
        }
        self.buf.extend_from_slice(data);
        Ok(())
    }

    fn written(&self) -> u64 {
        self.len
    }

    fn checksum(&self) -> u32 {
        self.crc.finish()
    }

    fn as_any_mut(&mut self) -> &mut dyn std::any::Any {
        self
    }
}

impl WalSink {
    fn flush_buf(&mut self) -> Result<()> {
        if !self.buf.is_empty() {
            let file = self.file.as_mut().expect("open");
            file.write_all(&self.buf)?;
            self.buf.clear();
        }
        Ok(())
    }

    /// Hand the staging file over once every byte is written.
    pub(crate) fn take_file(&mut self) -> Result<File> {
        self.flush_buf()?;
        self.file
            .take()
            .ok_or_else(|| Error::Storage("snapshot sink already committed".into()))
    }
}

/// Sequential reader over a snapshot file, for the applier's restore.
pub(crate) struct WalSnapshotReader {
    file: BufReader<File>,
    /// Checksum recorded with the snapshot; `0` = unverified.
    expect: u32,
    crc: xraft_core::crc32c::Crc32c,
}

impl WalSnapshotReader {
    pub(crate) fn open(file: File, expect: u32) -> Self {
        WalSnapshotReader {
            file: BufReader::with_capacity(256 << 10, file),
            expect,
            crc: xraft_core::crc32c::Crc32c::default(),
        }
    }
}

impl SnapshotReader for WalSnapshotReader {
    fn read(&mut self, buf: &mut [u8]) -> Result<usize> {
        let n = self.file.read(buf)?;
        if n == 0 {
            // The whole image has been handed out: this is the last chance to
            // notice a corrupt file, and it comes before the applier's restore
            // is acknowledged, so no read can observe the damaged state.
            if self.expect != 0 && self.expect != self.crc.finish() {
                return Err(Error::ChecksumMismatch);
            }
            return Ok(0);
        }
        self.crc.update(&buf[..n]);
        Ok(n)
    }
}

/// Best-effort directory fsync (POSIX needs it for renames/creates to be
/// durable; Windows has no direct equivalent and the call is a no-op there).
pub(crate) fn fsync_dir(dir: &Path) -> Result<()> {
    #[cfg(unix)]
    {
        if let Ok(f) = File::open(dir) {
            let _ = f.sync_all();
        }
    }
    #[cfg(not(unix))]
    let _ = dir;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A discarded batch's fsync must still happen. Once the log rolls, the
    /// newest batch's own segment is a *different file* from the one the older
    /// batch was handed — dropping the older batch would leave that file's
    /// writes unsynced while `mark_durable` claims they are durable.
    #[test]
    fn a_discarded_batchs_segment_is_still_owed_an_fsync() {
        let dir = std::env::temp_dir().join(format!("xraft-wal-handed-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let mut w = Wal::open_with(
            &dir,
            WalOptions::default()
                .with_segment_size(512)
                .with_preallocate(false),
        )
        .unwrap();
        let es = |from: u64, n: u64| -> Vec<Entry> {
            (from..from + n)
                .map(|i| Entry::normal(i, 1, vec![i as u8; 64]))
                .collect()
        };
        w.append(es(1, 10)).unwrap();
        let older = w.prepare_sync().unwrap().expect("pending");
        // Enough to roll: the active segment is now a new file.
        w.append(es(11, 20)).unwrap();
        assert!(w.segments.len() > 1, "the log rolled");
        let newer = w.prepare_sync().unwrap().expect("pending");
        assert!(
            w.handed.lock().unwrap().dirty.len() >= 2,
            "both segments are owed an fsync"
        );
        drop(older);
        let lsn = newer.run().unwrap();
        w.mark_durable(lsn);
        let handed = w.handed.lock().unwrap();
        assert!(handed.dirty.is_empty(), "every segment was fsynced");
        assert!(handed.deferred.is_empty(), "the roll's dir sync ran");
        drop(handed);
        drop(w);
        let _ = fs::remove_dir_all(&dir);
    }
}
