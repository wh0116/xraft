//! Segment files: one ordered run of records. The active (last) segment is
//! appended to; earlier segments are read-only unless a truncation re-activates
//! the one that contains the cut point.
//!
//! Entries are located through a sparse index (one offset every
//! `index_interval` entries); reads seek to the nearest point and scan forward
//! at most `index_interval` records. This keeps per-entry memory at a fraction
//! of a byte instead of 8 bytes for a dense offset table.
#![forbid(unsafe_code)]

use std::collections::VecDeque;
use std::fs::{File, OpenOptions};
use std::io::{BufReader, ErrorKind, Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use xraft_core::{CommandId, Entry, FastRecord, HardState, Result};

use crate::format::{
    begin_frame, decode, encode_entry, encode_fast_append, encode_fast_resolved, encode_hard_state,
    end_frame, parse_header, Record, HEADER, MAX_RECORD, TAG_ENTRY,
};

/// One Fast Mode record as recovered from a segment.
#[derive(Debug, PartialEq, Eq)]
pub enum FastOp {
    Append(FastRecord),
    Resolved(Vec<CommandId>),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IndexPoint {
    pub index: u64,
    pub offset: u64,
}

/// The write-side state of a segment, shared with the IO thread. Bytes live in
/// three contiguous regions: `[0, written)` is in the OS page cache, `[written,
/// written + pending_bytes)` is handed to the IO side but not yet written
/// (`pending`, still readable), and the tail is the worker's `buf`. The IO
/// thread writes a handed span and advances `written` past it under this mutex;
/// the worker appends to `buf` and reads through the regions. The `write` runs
/// on the IO thread before that round's fsync, so a worker never queues behind
/// a `write` the cache manager serialises against a concurrent flush.
pub(crate) struct WriteState {
    pub written: u64,
    pub pending: VecDeque<Arc<Vec<u8>>>,
    pub pending_bytes: usize,
}

/// A buffer handed to the IO side: the readable span, a write handle, and the
/// segment's shared write-state the IO thread advances after writing.
pub(crate) type Hand = (Arc<Vec<u8>>, File, Arc<Mutex<WriteState>>);

pub struct Segment {
    pub path: PathBuf,
    /// Index of the first entry actually stored in this segment (after any
    /// truncation this may be larger than the number in the file name).
    pub first_index: u64,
    /// Index the next appended entry will get.
    pub next_index: u64,
    pub points: Vec<IndexPoint>,
    file: File,
    /// Write-side state shared with the IO thread (see [`WriteState`]).
    pub(crate) ws: Arc<Mutex<WriteState>>,
    /// Bytes not yet handed to the IO side.
    buf: Vec<u8>,
    index_interval: u64,
    /// The file was extended to a fixed size up front; the unused tail is
    /// cut back on close (see `Drop`).
    preallocated: bool,
}

/// Closing a preallocated segment releases its tail first. NTFS zero-fills
/// the gap between a file's valid data and its end when the last handle
/// closes — tens of milliseconds per 32 MiB segment, paid on whatever thread
/// drops the segment, and a process that hosts hundreds of logs drops them
/// all at shutdown. Truncating to what was written turns that into a cheap
/// metadata update. Nothing durable is lost: bytes still in `buf` were never
/// handed to the OS.
impl Drop for Segment {
    fn drop(&mut self) {
        if self.preallocated {
            let written = self.ws.lock().unwrap().written;
            let _ = self.file.set_len(written);
        }
    }
}

pub fn file_name(first_index: u64) -> String {
    format!("{first_index:020}.log")
}

pub fn first_index_from_name(path: &Path) -> Option<u64> {
    path.file_stem()?.to_str()?.parse::<u64>().ok()
}

pub struct Recovered {
    pub segment: Segment,
    pub hard_state: Option<HardState>,
    /// Fast Mode records in this segment, in log order: appends and the
    /// resolutions that followed them. Folded into the fast log by the caller.
    pub fast: Vec<FastOp>,
    /// Bytes that form complete, CRC-valid records.
    pub valid_len: u64,
    pub file_len: u64,
}

impl Segment {
    pub fn create(
        dir: &Path,
        first_index: u64,
        preallocate: u64,
        index_interval: u64,
    ) -> Result<Self> {
        let path = dir.join(file_name(first_index));
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(true)
            .open(&path)?;
        if preallocate > 0 {
            // Avoid file-system metadata updates on every extension. The
            // zero-filled tail is recognised on recovery by a zero length field.
            file.set_len(preallocate)?;
        }
        Ok(Segment {
            path,
            first_index,
            next_index: first_index,
            points: Vec::new(),
            file,
            ws: Arc::new(Mutex::new(WriteState {
                written: 0,
                pending: VecDeque::new(),
                pending_bytes: 0,
            })),
            buf: Vec::with_capacity(64 * 1024),
            index_interval,
            preallocated: preallocate > 0,
        })
    }

    /// Sequential scan of a segment, rebuilding the sparse index and collecting
    /// the latest hard state. Stops at the first incomplete or corrupt record;
    /// the caller decides whether that is acceptable (only at the tail of the
    /// last segment). Entries with `index <= skip_up_to` are physically present
    /// but logically gone (covered by a snapshot) and are ignored.
    pub fn recover(path: &Path, index_interval: u64, skip_up_to: u64) -> Result<Recovered> {
        let file = OpenOptions::new().read(true).write(true).open(path)?;
        let file_len = file.metadata()?.len();
        let hint = first_index_from_name(path).ok_or_else(|| {
            xraft_core::Error::Storage(format!("bad segment name {}", path.display()))
        })?;
        let mut seg = Segment {
            path: path.to_path_buf(),
            first_index: hint,
            next_index: hint,
            points: Vec::new(),
            file,
            ws: Arc::new(Mutex::new(WriteState {
                written: 0,
                pending: VecDeque::new(),
                pending_bytes: 0,
            })),
            buf: Vec::new(),
            index_interval,
            // A preallocated tail is trimmed on recovery (see `trim_to_valid`),
            // so from here on the file grows append by append.
            preallocated: false,
        };
        let mut hard_state = None;
        let mut fast = Vec::new();
        let mut offset = 0u64;
        let mut valid = 0u64;
        let mut count = 0u64;
        let mut reader = seg.reader_at(0, RECOVER_BUF)?;
        while offset + HEADER as u64 <= file_len {
            let Ok(Some((record, next))) = read_next(&mut reader, offset) else {
                break;
            };
            match record {
                Record::Entry(e) if e.index <= skip_up_to => {}
                Record::Entry(e) => {
                    if count == 0 {
                        seg.first_index = e.index;
                        seg.next_index = e.index;
                    }
                    if e.index != seg.next_index {
                        return Err(xraft_core::Error::Storage(format!(
                            "non-contiguous log at {} (expected {})",
                            e.index, seg.next_index
                        )));
                    }
                    if (e.index - seg.first_index) % index_interval == 0 {
                        seg.points.push(IndexPoint {
                            index: e.index,
                            offset,
                        });
                    }
                    seg.next_index += 1;
                    count += 1;
                }
                Record::HardState(hs) => hard_state = Some(hs),
                // Fast records are never covered by a snapshot: an unresolved
                // one is re-emitted into the active segment when the segment
                // holding it is compacted away.
                Record::FastAppend(rec) => fast.push(FastOp::Append(rec)),
                Record::FastResolved(ids) => fast.push(FastOp::Resolved(ids)),
            }
            valid = next;
            offset = next;
        }
        seg.ws.lock().unwrap().written = valid;
        seg.file.seek(SeekFrom::Start(valid))?;
        Ok(Recovered {
            segment: seg,
            hard_state,
            fast,
            valid_len: valid,
            file_len,
        })
    }

    /// Discard a torn/corrupt tail so the next append starts at `written`.
    pub fn trim_to_valid(&mut self) -> Result<()> {
        let written = self.ws.lock().unwrap().written;
        self.file.set_len(written)?;
        self.file.seek(SeekFrom::Start(written))?;
        Ok(())
    }

    pub fn size_estimate(&self) -> u64 {
        let ws = self.ws.lock().unwrap();
        ws.written + ws.pending_bytes as u64 + self.buf.len() as u64
    }

    pub fn buffered_bytes(&self) -> usize {
        self.ws.lock().unwrap().pending_bytes + self.buf.len()
    }

    pub fn append_entry(&mut self, e: &Entry) {
        let index = e.index;
        self.append_record(Some(index), |buf| encode_entry(buf, e));
    }

    pub fn append_hard_state(&mut self, hs: &HardState) {
        self.append_record(None, |buf| encode_hard_state(buf, hs));
    }

    pub fn append_fast(&mut self, rec: &FastRecord) {
        self.append_record(None, |buf| encode_fast_append(buf, rec));
    }

    pub fn append_fast_resolved(&mut self, ids: &[CommandId]) {
        self.append_record(None, |buf| encode_fast_resolved(buf, ids));
    }

    fn append_record(&mut self, index: Option<u64>, encode: impl FnOnce(&mut Vec<u8>)) {
        let start = {
            let ws = self.ws.lock().unwrap();
            ws.written + ws.pending_bytes as u64 + self.buf.len() as u64
        };
        if let Some(i) = index {
            if (i - self.first_index) % self.index_interval == 0 {
                self.points.push(IndexPoint {
                    index: i,
                    offset: start,
                });
            }
            self.next_index = i + 1;
        }
        let at = begin_frame(&mut self.buf);
        encode(&mut self.buf);
        end_frame(&mut self.buf, at);
    }

    /// Hand the buffered bytes to the IO side: move them to `pending` (still
    /// readable) and return the span, a write handle and the shared write-state.
    /// **No syscall.** The `write` runs later on the IO thread, before that
    /// round's fsync, so it never blocks the worker nor queues behind a
    /// concurrent flush of the same file.
    pub(crate) fn hand(&mut self) -> Result<Option<Hand>> {
        if self.buf.is_empty() {
            return Ok(None);
        }
        let span = Arc::new(std::mem::take(&mut self.buf));
        self.buf = Vec::with_capacity(64 * 1024);
        {
            let mut ws = self.ws.lock().unwrap();
            ws.pending_bytes += span.len();
            ws.pending.push_back(span.clone());
        }
        let file = self.sync_handle()?;
        Ok(Some((span, file, self.ws.clone())))
    }

    /// Synchronously write everything handed-but-unwritten and buffered to the
    /// OS. No fsync. Only the synchronous path uses this (tests / `sync_data`);
    /// the hot path hands spans to the IO thread instead.
    pub fn flush(&mut self) -> Result<()> {
        let mut ws = self.ws.lock().unwrap();
        while let Some(span) = ws.pending.front() {
            let off = ws.written;
            let len = span.len() as u64;
            write_all_at(&self.file, off, span)?;
            ws.written += len;
            ws.pending_bytes -= len as usize;
            ws.pending.pop_front();
        }
        if !self.buf.is_empty() {
            write_all_at(&self.file, ws.written, &self.buf)?;
            ws.written += self.buf.len() as u64;
            self.buf.clear();
        }
        Ok(())
    }

    pub fn sync_data(&mut self) -> Result<()> {
        self.flush()?;
        self.file.sync_data()?;
        Ok(())
    }

    /// Duplicate of the file handle for another thread to `sync_data` on. The
    /// duplicate refers to the same file, so the flush covers the same bytes.
    pub fn sync_handle(&self) -> Result<File> {
        Ok(self.file.try_clone()?)
    }

    /// Byte offset of the entry with `index`, scanning from the nearest index point.
    /// The scan reads frame headers and the embedded index only; payloads are
    /// CRC-checked but never decoded. Reads through the three regions (file,
    /// pending, buffer) so it never flushes — a read must not issue a `write`
    /// that the cache manager would serialise behind a concurrent fsync.
    pub fn offset_of(&mut self, index: u64) -> Result<u64> {
        let k = self.points.partition_point(|p| p.index <= index);
        let mut offset = if k == 0 { 0 } else { self.points[k - 1].offset };
        let mut reader = SegReader::new(self, offset);
        let mut payload = Vec::new();
        loop {
            let Some(next) = read_frame(&mut reader, offset, &mut payload)? else {
                return Err(xraft_core::Error::OutOfRange { index });
            };
            match entry_index(&payload) {
                Some(i) if i == index => return Ok(offset),
                Some(i) if i > index => return Err(xraft_core::Error::OutOfRange { index }),
                _ => {}
            }
            offset = next;
        }
    }

    /// Cut the file at `offset`; the segment now ends at `new_next_index`
    /// (entry `new_next_index` and everything after it is gone). It still
    /// *starts* where it did: a later cut at a lower index has to find the
    /// entries in front of this one. The caller must have drained in-flight IO
    /// writes first (see `Wal::truncate_to`), so `pending` is empty here.
    pub fn truncate(&mut self, offset: u64, new_next_index: u64) -> Result<()> {
        self.buf.clear();
        {
            let mut ws = self.ws.lock().unwrap();
            ws.pending.clear();
            ws.pending_bytes = 0;
            ws.written = offset;
        }
        self.file.set_len(offset)?;
        self.file.seek(SeekFrom::Start(offset))?;
        self.points.retain(|p| p.offset < offset);
        self.next_index = new_next_index;
        Ok(())
    }

    /// Append entries in `[lo, hi)` to `out` (at most until `out.len() == max`).
    pub fn read_entry_range(
        &mut self,
        lo: u64,
        hi: u64,
        max: usize,
        out: &mut Vec<Entry>,
    ) -> Result<()> {
        if lo >= hi || out.len() >= max {
            return Ok(());
        }
        let offset = self.offset_of(lo)?;
        self.read_entry_range_from(offset, lo, hi, max, out)
    }

    /// Same as [`Segment::read_entry_range`] when the offset of `lo` is already
    /// known, so callers that locate and then read do not scan twice.
    pub fn read_entry_range_from(
        &mut self,
        offset: u64,
        lo: u64,
        hi: u64,
        max: usize,
        out: &mut Vec<Entry>,
    ) -> Result<()> {
        let mut offset = offset;
        let mut reader = SegReader::new(self, offset);
        while out.len() < max {
            match read_next(&mut reader, offset)? {
                None => break,
                Some((Record::Entry(e), next)) => {
                    if e.index >= hi {
                        break;
                    }
                    if e.index >= lo {
                        out.push(e);
                    }
                    offset = next;
                }
                Some((_, next)) => offset = next,
            }
        }
        Ok(())
    }

    /// A buffered sequential reader positioned at `offset`.
    ///
    /// The duplicated handle shares the kernel file cursor with `file`. Every
    /// write path seeks explicitly before writing, so the cursor moved by this
    /// reader is harmless; it costs one syscall per `capacity` bytes instead of
    /// per record.
    fn reader_at(&self, offset: u64, capacity: usize) -> Result<BufReader<File>> {
        let mut f = self.file.try_clone()?;
        f.seek(SeekFrom::Start(offset))?;
        Ok(BufReader::with_capacity(capacity, f))
    }
}

/// Buffer for whole-segment scans (recovery).
const RECOVER_BUF: usize = 1 << 20;
/// Buffer for point lookups and follower catch-up reads.
const SCAN_BUF: usize = 64 << 10;

/// A buffered sequential reader over the three regions of a segment: file
/// `[0, written)`, handed `pending` spans, then the worker's `buf`. It snapshots
/// the write-state once (cloning the `pending` `Arc`s is cheap) so the scan
/// never holds the write-state lock against the IO thread, and never flushes.
/// A span being written by the IO thread is still in `pending`, so the reader
/// takes it from memory and never sees a half-written file region.
struct SegReader<'a> {
    file: &'a File,
    buf: &'a [u8],
    written: u64,
    pending: Vec<Arc<Vec<u8>>>,
    pend_end: u64,
    size: u64,
    pos: u64,
    chunk: Vec<u8>,
    idx: usize,
}

impl<'a> SegReader<'a> {
    fn new(seg: &'a Segment, offset: u64) -> Self {
        let ws = seg.ws.lock().unwrap();
        let pending: Vec<Arc<Vec<u8>>> = ws.pending.iter().cloned().collect();
        let pend_end = ws.written + ws.pending_bytes as u64;
        let size = pend_end + seg.buf.len() as u64;
        SegReader {
            file: &seg.file,
            buf: &seg.buf,
            written: ws.written,
            pending,
            pend_end,
            size,
            pos: offset,
            chunk: Vec::new(),
            idx: 0,
        }
    }

    /// Refill `chunk` with up to `SCAN_BUF` bytes from whichever region `pos` is
    /// in, staying within one region so a chunk never straddles a boundary.
    fn refill(&mut self) -> std::io::Result<()> {
        self.chunk.clear();
        self.idx = 0;
        if self.pos >= self.size {
            return Ok(());
        }
        if self.pos < self.written {
            let n = (self.written - self.pos).min(SCAN_BUF as u64) as usize;
            self.chunk.resize(n, 0);
            read_at(self.file, self.pos, &mut self.chunk)?;
        } else if self.pos < self.pend_end {
            let mut skip = (self.pos - self.written) as usize;
            for span in &self.pending {
                if self.chunk.len() >= SCAN_BUF {
                    break;
                }
                if skip >= span.len() {
                    skip -= span.len();
                    continue;
                }
                let take = (span.len() - skip).min(SCAN_BUF - self.chunk.len());
                self.chunk.extend_from_slice(&span[skip..skip + take]);
                skip = 0;
            }
        } else {
            let from = (self.pos - self.pend_end) as usize;
            let to = (from + SCAN_BUF).min(self.buf.len());
            self.chunk.extend_from_slice(&self.buf[from..to]);
        }
        Ok(())
    }
}

impl Read for SegReader<'_> {
    fn read(&mut self, out: &mut [u8]) -> std::io::Result<usize> {
        if self.idx >= self.chunk.len() {
            self.refill()?;
            if self.chunk.is_empty() {
                return Ok(0);
            }
        }
        let n = (self.chunk.len() - self.idx).min(out.len());
        out[..n].copy_from_slice(&self.chunk[self.idx..self.idx + n]);
        self.idx += n;
        self.pos += n as u64;
        Ok(n)
    }
}

/// Positional read that fills `buf` exactly, leaving the file cursor alone.
#[cfg(unix)]
fn read_at(file: &File, off: u64, buf: &mut [u8]) -> std::io::Result<()> {
    use std::os::unix::fs::FileExt;
    file.read_exact_at(buf, off)
}

#[cfg(not(unix))]
fn read_at(file: &File, off: u64, buf: &mut [u8]) -> std::io::Result<()> {
    use std::os::windows::fs::FileExt;
    let mut done = 0;
    while done < buf.len() {
        let n = file.seek_read(&mut buf[done..], off + done as u64)?;
        if n == 0 {
            return Err(std::io::Error::new(
                ErrorKind::UnexpectedEof,
                "short read in segment",
            ));
        }
        done += n;
    }
    Ok(())
}

/// Positional write for the synchronous flush path. Leaves the cursor alone so
/// it never disturbs a concurrent positional read on a duplicate handle.
#[cfg(unix)]
pub(crate) fn write_all_at(file: &File, off: u64, buf: &[u8]) -> Result<()> {
    use std::os::unix::fs::FileExt;
    file.write_all_at(buf, off)?;
    Ok(())
}

#[cfg(not(unix))]
pub(crate) fn write_all_at(file: &File, off: u64, buf: &[u8]) -> Result<()> {
    use std::os::windows::fs::FileExt;
    let mut done = 0;
    while done < buf.len() {
        let n = file.seek_write(&buf[done..], off + done as u64)?;
        if n == 0 {
            return Err(xraft_core::Error::Storage("short write in segment".into()));
        }
        done += n;
    }
    Ok(())
}

/// Read one frame into `payload` (reused across calls). `Ok(None)` means
/// end-of-valid-data (EOF, partial tail, or the zero-filled preallocated
/// region). A CRC mismatch is an error. Returns the offset of the next frame.
fn read_frame(reader: &mut impl Read, offset: u64, payload: &mut Vec<u8>) -> Result<Option<u64>> {
    let mut hdr = [0u8; HEADER];
    match reader.read_exact(&mut hdr) {
        Ok(()) => {}
        Err(e) if e.kind() == ErrorKind::UnexpectedEof => return Ok(None),
        Err(e) => return Err(xraft_core::Error::Storage(e.to_string())),
    }
    let (len, crc) = parse_header(&hdr);
    if len == 0 {
        return Ok(None);
    }
    if len > MAX_RECORD {
        return Err(xraft_core::Error::Storage(format!(
            "corrupt header at offset {offset}: length {len}"
        )));
    }
    payload.resize(len as usize, 0);
    match reader.read_exact(payload) {
        Ok(()) => {}
        Err(e) if e.kind() == ErrorKind::UnexpectedEof => return Ok(None),
        Err(e) => return Err(xraft_core::Error::Storage(e.to_string())),
    }
    if crate::crc32c::crc32c(payload) != crc {
        return Err(xraft_core::Error::Storage(format!(
            "crc mismatch at offset {offset}"
        )));
    }
    Ok(Some(offset + HEADER as u64 + len as u64))
}

/// Read and decode one framed record. Returns the record and the offset of the
/// next record.
fn read_next(reader: &mut impl Read, offset: u64) -> Result<Option<(Record, u64)>> {
    let mut payload = Vec::new();
    match read_frame(reader, offset, &mut payload)? {
        None => Ok(None),
        Some(next) => Ok(Some((decode(&payload)?, next))),
    }
}

/// Index embedded in an entry payload without decoding the rest of the record.
fn entry_index(payload: &[u8]) -> Option<u64> {
    if payload.first() != Some(&TAG_ENTRY) || payload.len() < 9 {
        return None;
    }
    Some(u64::from_le_bytes(payload[1..9].try_into().unwrap()))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tmp(tag: &str) -> PathBuf {
        let p = std::env::temp_dir().join(format!("xraft-seg-{tag}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&p);
        std::fs::create_dir_all(&p).unwrap();
        p
    }

    #[test]
    fn sparse_index_locates_entries_after_reopen() {
        let dir = tmp("sparse");
        let mut seg = Segment::create(&dir, 1, 0, 4).unwrap();
        for i in 1..=50u64 {
            seg.append_entry(&Entry::normal(i, 1, vec![0; 10]));
        }
        seg.sync_data().unwrap();
        drop(seg);

        let r = Segment::recover(&dir.join(file_name(1)), 4, 0).unwrap();
        let mut seg = r.segment;
        assert_eq!(seg.first_index, 1);
        assert_eq!(seg.next_index, 51);
        assert_eq!(r.valid_len, r.file_len);
        assert_eq!(seg.points.len(), 13);

        for i in [1u64, 2, 4, 5, 33, 50] {
            let off = seg.offset_of(i).unwrap();
            let mut out = Vec::new();
            seg.read_entry_range(i, i + 1, 1, &mut out).unwrap();
            assert_eq!(out[0].index, i);
            assert!(off > 0 || i == 1);
        }
        let mut out = Vec::new();
        seg.read_entry_range(30, 35, 10, &mut out).unwrap();
        assert_eq!(
            out.iter().map(|e| e.index).collect::<Vec<_>>(),
            vec![30, 31, 32, 33, 34]
        );
        assert!(seg.offset_of(51).is_err());
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A preallocated segment releases its unused tail when it is closed:
    /// NTFS zero-fills that gap on the last close, which a process hosting
    /// hundreds of logs otherwise pays in full at shutdown.
    #[test]
    fn preallocated_segment_is_trimmed_on_drop() {
        let dir = tmp("prealloc-trim");
        let prealloc = 8 * 1024 * 1024;
        let path = {
            let mut seg = Segment::create(&dir, 1, prealloc, 4).unwrap();
            for i in 1..=20u64 {
                seg.append_entry(&Entry::normal(i, 1, vec![0; 10]));
            }
            seg.sync_data().unwrap();
            let p = seg.path.clone();
            let written = seg.ws.lock().unwrap().written;
            assert!(
                std::fs::metadata(&p).unwrap().len() >= prealloc,
                "preallocated up front"
            );
            drop(seg);
            assert_eq!(p, dir.join(file_name(1)));
            assert_eq!(std::fs::metadata(&p).unwrap().len(), written);
            written
        };
        // And what was written is still all there.
        let r = Segment::recover(&dir.join(file_name(1)), 4, 0).unwrap();
        assert_eq!(r.valid_len, path);
        assert_eq!(r.segment.next_index, 21);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn recovery_skips_entries_covered_by_snapshot() {
        let dir = tmp("skip");
        let mut seg = Segment::create(&dir, 1, 0, 4).unwrap();
        for i in 1..=30u64 {
            seg.append_entry(&Entry::normal(i, 1, vec![]));
        }
        seg.sync_data().unwrap();
        drop(seg);
        let r = Segment::recover(&dir.join(file_name(1)), 4, 20).unwrap();
        let mut seg = r.segment;
        assert_eq!(seg.first_index, 21);
        assert_eq!(seg.next_index, 31);
        // Physical lookup of a covered entry still works; the log layer never
        // asks for it because `first_index()` already excludes it.
        assert!(seg.offset_of(21).is_ok());
        let mut out = Vec::new();
        seg.read_entry_range(21, 31, 100, &mut out).unwrap();
        assert_eq!(out.len(), 10);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn truncate_then_append_keeps_prefix() {
        let dir = tmp("trunc");
        let mut seg = Segment::create(&dir, 1, 0, 4).unwrap();
        for i in 1..=20u64 {
            seg.append_entry(&Entry::normal(i, 1, vec![]));
        }
        seg.flush().unwrap();
        let off = seg.offset_of(15).unwrap();
        seg.truncate(off, 15).unwrap();
        for i in 15..=16u64 {
            seg.append_entry(&Entry::normal(i, 2, vec![]));
        }
        seg.sync_data().unwrap();
        drop(seg);

        let r = Segment::recover(&dir.join(file_name(1)), 4, 0).unwrap();
        assert_eq!(r.segment.first_index, 1);
        assert_eq!(r.segment.next_index, 17);
        let mut seg = r.segment;
        let mut out = Vec::new();
        seg.read_entry_range(1, 17, 100, &mut out).unwrap();
        assert_eq!(out.len(), 16);
        assert_eq!(out[14].term, 2);
        assert_eq!(out[13].term, 1);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
