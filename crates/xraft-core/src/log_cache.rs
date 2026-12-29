//! Write-through cache of the most recent log entries.
//!
//! The raft logic thread reads the log constantly — `term(next - 1)` for every
//! follower on every `AppendEntries`, entry batches for replication, entries to
//! apply. Against a file store each of those is a syscall even when the page is
//! hot. [`LogCache`] keeps a bounded window of the tail in memory so the hot
//! path never touches the store; anything older falls through.
//!
//! It is deliberately simple: a contiguous `VecDeque` of the newest entries.
//! Truncation trims the back, snapshots trim the front, capacity evicts the
//! front. A gap can never form because every write goes through
//! `truncate_and_append`, which either extends the tail or resets the window.
#![forbid(unsafe_code)]

use std::collections::VecDeque;
use std::sync::Arc;

use crate::error::Result;
use crate::message::Entry;
use crate::storage::{
    HardState, LogStore, Lsn, SnapshotMeta, SnapshotReader, SnapshotSink, SyncBatch,
};

pub struct LogCache<S: LogStore> {
    inner: S,
    entries: VecDeque<Entry>,
    /// Index of `entries.front()`, when non-empty.
    first: u64,
    max_entries: usize,
    max_bytes: usize,
    bytes: usize,
}

impl<S: LogStore> LogCache<S> {
    /// Entries <= `index` are gone; the window keeps only what survives.
    fn drop_through(&mut self, index: u64) {
        while let Some(e) = self.entries.front() {
            if e.index <= index {
                self.bytes -= e.data.len() + 32;
                self.entries.pop_front();
                self.first = index + 1;
            } else {
                break;
            }
        }
        if self.entries.is_empty() {
            self.first = index + 1;
        }
    }

    pub fn new(inner: S, max_entries: usize, max_bytes: usize) -> Self {
        LogCache {
            inner,
            entries: VecDeque::new(),
            first: 0,
            max_entries: max_entries.max(1),
            max_bytes: max_bytes.max(1024),
            bytes: 0,
        }
    }

    pub fn inner(&self) -> &S {
        &self.inner
    }

    fn last_cached(&self) -> Option<u64> {
        self.entries.back().map(|e| e.index)
    }

    fn evict_front(&mut self) {
        while self.entries.len() > self.max_entries || self.bytes > self.max_bytes {
            if let Some(e) = self.entries.pop_front() {
                self.bytes -= e.data.len() + 32;
                self.first += 1;
            } else {
                break;
            }
        }
    }

    fn push(&mut self, e: Entry) {
        self.bytes += e.data.len() + 32;
        if self.entries.is_empty() {
            self.first = e.index;
        }
        self.entries.push_back(e);
        self.evict_front();
    }

    /// Mirror a `truncate_and_append(from, ..)` on the cached window.
    fn mirror_truncate_append(&mut self, from: u64, entries: &[Entry]) {
        match self.last_cached() {
            Some(last) if from <= last + 1 => {
                // Trim everything >= from, then extend.
                while self.last_cached().map(|l| l >= from).unwrap_or(false) {
                    if let Some(e) = self.entries.pop_back() {
                        self.bytes -= e.data.len() + 32;
                    }
                }
                if self.entries.is_empty() {
                    self.first = from;
                }
            }
            _ => {
                // Gap: the window cannot represent it. Restart the window from
                // what is being written.
                self.entries.clear();
                self.bytes = 0;
                self.first = from;
            }
        }
        for e in entries {
            self.push(e.clone());
        }
    }

    /// Serve `[lo, hi)` entirely from the cache if it is covered.
    fn get_cached(&self, lo: u64, hi: u64, max: usize) -> Option<Vec<Entry>> {
        let last = self.last_cached()?;
        if lo < self.first || hi - 1 > last || lo >= hi {
            return None;
        }
        let start = (lo - self.first) as usize;
        let end = (hi - self.first) as usize;
        Some(
            self.entries
                .iter()
                .skip(start)
                .take(end - start)
                .take(max)
                .cloned()
                .collect(),
        )
    }

    fn term_cached(&self, index: u64) -> Option<u64> {
        if self.entries.is_empty() || index < self.first {
            return None;
        }
        self.entries
            .get((index - self.first) as usize)
            .filter(|e| e.index == index)
            .map(|e| e.term)
    }
}

impl<S: LogStore> LogStore for LogCache<S> {
    fn append(&mut self, entries: Vec<Entry>) -> Result<Lsn> {
        self.truncate_and_append(self.inner.last_index()? + 1, entries)
    }

    fn truncate_and_append(&mut self, from: u64, entries: Vec<Entry>) -> Result<Lsn> {
        let lsn = self.inner.truncate_and_append(from, entries.clone())?;
        self.mirror_truncate_append(from, &entries);
        Ok(lsn)
    }

    fn set_hard_state(&mut self, hs: HardState) -> Result<Lsn> {
        self.inner.set_hard_state(hs)
    }

    fn install_snapshot(&mut self, meta: SnapshotMeta, data: &[u8]) -> Result<Lsn> {
        let lsn = self.inner.install_snapshot(meta.clone(), data)?;
        self.drop_through(meta.index);
        Ok(lsn)
    }

    fn snapshot_sink(&mut self, meta: &SnapshotMeta) -> Result<Box<dyn SnapshotSink + Send>> {
        self.inner.snapshot_sink(meta)
    }

    fn commit_snapshot_sink(
        &mut self,
        meta: SnapshotMeta,
        sink: Box<dyn SnapshotSink + Send>,
    ) -> Result<Lsn> {
        let lsn = self.inner.commit_snapshot_sink(meta.clone(), sink)?;
        self.drop_through(meta.index);
        Ok(lsn)
    }

    fn snapshot_reader(&self) -> Result<Box<dyn SnapshotReader + Send>> {
        self.inner.snapshot_reader()
    }

    fn snapshot_len(&self) -> Result<u64> {
        self.inner.snapshot_len()
    }

    fn snapshot_range(&self, offset: u64, buf: &mut [u8]) -> Result<usize> {
        self.inner.snapshot_range(offset, buf)
    }

    fn prepare_sync(&mut self) -> Result<Option<SyncBatch>> {
        self.inner.prepare_sync()
    }

    fn mark_durable(&mut self, lsn: Lsn) {
        self.inner.mark_durable(lsn)
    }

    fn durable_lsn(&self) -> Lsn {
        self.inner.durable_lsn()
    }

    fn first_index(&self) -> u64 {
        self.inner.first_index()
    }

    fn last_index(&self) -> Result<u64> {
        // The cache is never ahead of the store: writes go to the store first.
        self.inner.last_index()
    }

    fn term(&mut self, index: u64) -> Result<Option<u64>> {
        if let Some(t) = self.term_cached(index) {
            return Ok(Some(t));
        }
        self.inner.term(index)
    }

    fn entries(&mut self, lo: u64, hi: u64, max: usize) -> Result<Vec<Entry>> {
        if let Some(v) = self.get_cached(lo, hi, max) {
            return Ok(v);
        }
        self.inner.entries(lo, hi, max)
    }

    fn hard_state(&self) -> HardState {
        self.inner.hard_state()
    }

    fn snapshot_meta(&self) -> Option<SnapshotMeta> {
        self.inner.snapshot_meta()
    }

    fn snapshot_data(&self) -> Result<Arc<[u8]>> {
        self.inner.snapshot_data()
    }

    fn fast_append(&mut self, rec: &crate::FastRecord) -> Result<Lsn> {
        self.inner.fast_append(rec)
    }

    fn fast_unresolved(&self) -> Vec<crate::FastRecord> {
        self.inner.fast_unresolved()
    }

    fn fast_resolve(&mut self, ids: &[crate::CommandId]) -> Result<Lsn> {
        self.inner.fast_resolve(ids)
    }
    fn stats(&self) -> Option<Arc<crate::storage::StoreStats>> {
        self.inner.stats()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::message::EntryType;
    use crate::storage::MemLogStore;

    fn e(i: u64, term: u64, size: usize) -> Entry {
        Entry::normal(i, term, vec![0; size])
    }

    fn cached(max_entries: usize) -> LogCache<MemLogStore> {
        LogCache::new(MemLogStore::new(), max_entries, 1 << 20)
    }

    #[test]
    fn serves_tail_from_memory_and_falls_through_beyond_it() {
        let mut c = cached(4);
        for i in 1..=10u64 {
            c.append(vec![e(i, 1, 8)]).unwrap();
        }
        assert_eq!(c.term(10).unwrap(), Some(1));
        assert_eq!(c.term(7).unwrap(), Some(1));
        // Beyond the window the store answers.
        assert_eq!(c.term(6).unwrap(), Some(1));
        assert_eq!(c.term(0).unwrap(), None);
        let all = c.entries(1, 11, 100).unwrap();
        assert_eq!(all.len(), 10, "partial coverage falls through to the store");
    }

    #[test]
    fn truncation_trims_the_back_and_replacement_is_visible() {
        let mut c = cached(16);
        for i in 1..=8u64 {
            c.append(vec![e(i, 1, 8)]).unwrap();
        }
        c.truncate_and_append(6, vec![e(6, 2, 8), e(7, 2, 8)])
            .unwrap();
        assert_eq!(c.term(5).unwrap(), Some(1));
        assert_eq!(c.term(6).unwrap(), Some(2));
        assert_eq!(c.term(7).unwrap(), Some(2));
        assert_eq!(c.term(8).unwrap(), None, "truncated entry is gone");
        let v = c.entries(6, 8, 10).unwrap();
        assert_eq!(v.iter().map(|e| e.term).collect::<Vec<_>>(), vec![2, 2]);
    }

    #[test]
    fn snapshot_trims_the_front() {
        let mut c = cached(16);
        for i in 1..=8u64 {
            c.append(vec![e(i, 1, 8)]).unwrap();
        }
        c.install_snapshot(
            SnapshotMeta {
                index: 5,
                term: 1,
                membership: crate::Membership::new(vec![1], vec![]),
                crc32c: 0,
            },
            b"s",
        )
        .unwrap();
        assert_eq!(c.first_index(), 6);
        assert_eq!(
            c.term(5).unwrap(),
            Some(1),
            "snapshot boundary term comes from the store"
        );
        assert_eq!(c.term(6).unwrap(), Some(1));
        let v = c.entries(6, 9, 10).unwrap();
        assert_eq!(v.len(), 3);
    }

    #[test]
    fn byte_budget_evicts_even_few_large_entries() {
        let mut c = LogCache::new(MemLogStore::new(), 1000, 1024);
        for i in 1..=10u64 {
            c.append(vec![e(i, 1, 300)]).unwrap();
        }
        assert!(c.entries.len() <= 3);
        assert_eq!(c.term(10).unwrap(), Some(1));
    }

    #[test]
    fn noop_entries_are_cached_like_any_other() {
        let mut c = cached(4);
        c.append(vec![Entry::noop(1, 1)]).unwrap();
        assert_eq!(c.entries(1, 2, 1).unwrap()[0].entry_type, EntryType::Noop);
    }
}
