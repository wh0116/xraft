//! Implementation-independent conformance tests for [`LogStore`].
//!
//! A store is admitted by running [`run`] with two closures: `make(dir)` opens
//! `dir` — fresh, or after a crash — and `crash(dir, store)` returns what a
//! process crash right now would leave behind. For a file store the hook drops
//! the handle and reopens the directory; for [`MemLogStore`] it is
//! `durable_view`. Every case ends by crashing the store and comparing the
//! reopened state with the state before the crash — the defining property of a
//! durable log — so the same suite catches lost votes, snapshots that only
//! exist in memory, and compaction that forgets a record.
//!
//! Each case is its own function so an implementing crate binds each to its own
//! `#[test]`; [`run`] runs them all for a quick pass.
#![forbid(unsafe_code)]

use std::path::{Path, PathBuf};

use xraft_core::{
    CommandId, Entry, Error, FastRecord, HardState, LogStore, Membership, SnapshotMeta,
};

/// Run every case against a store built by `make`.
pub fn run<S: LogStore>(mut make: impl FnMut(&Path) -> S, mut crash: impl FnMut(&Path, S) -> S) {
    indices_and_truncation(&mut make);
    hard_state(&mut make, &mut crash);
    install_positions(&mut make, &mut crash);
    streaming_roundtrip(&mut make, &mut crash);
    fast_records(&mut make, &mut crash);
    snapshot_checksums(&mut make, &mut crash);
    crash_semantics(&mut make, &mut crash);
    coalesced_batches(&mut make, &mut crash);
}

// ---------------------------------------------------------------------
// Harness
// ---------------------------------------------------------------------

struct Dir(PathBuf);

impl Dir {
    fn new(case: &str) -> Self {
        let base = std::env::var("XRAFT_TEST_DIR")
            .map(PathBuf::from)
            .unwrap_or_else(|_| std::env::temp_dir());
        let p = base.join(format!(
            "xraft-conformance-{case}-{}-{:?}",
            std::process::id(),
            std::thread::current().id()
        ));
        let _ = std::fs::remove_dir_all(&p);
        std::fs::create_dir_all(&p).unwrap();
        Dir(p)
    }
    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn entries(from: u64, n: u64, term: u64) -> Vec<Entry> {
    (from..from + n)
        .map(|i| Entry::normal(i, term, vec![i as u8; 16]))
        .collect()
}

fn meta(index: u64, term: u64) -> SnapshotMeta {
    SnapshotMeta {
        index,
        term,
        membership: Membership::new(vec![1, 2, 3], vec![]),
        crc32c: 0,
    }
}

fn rec(seq: u64) -> FastRecord {
    FastRecord {
        id: CommandId { client: 4, seq },
        term: 1,
        data: format!("cmd{seq}").into_bytes(),
    }
}

/// Everything a store exposes, for before/after-crash comparison: first/last
/// index, hard state, snapshot (index, term, membership, checksum), the
/// retained entries, unresolved fast record ids, and the snapshot bytes.
type Fingerprint = (
    u64,
    u64,
    HardState,
    Option<(u64, u64, Membership, u32)>,
    Vec<Entry>,
    Vec<u64>,
    Vec<u8>,
);

fn fingerprint<S: LogStore>(s: &mut S) -> Fingerprint {
    let last = s.last_index().unwrap();
    let entries = if last >= s.first_index() {
        s.entries(s.first_index(), last + 1, 100_000).unwrap()
    } else {
        Vec::new()
    };
    let mut fast: Vec<u64> = s.fast_unresolved().iter().map(|r| r.id.seq).collect();
    fast.sort_unstable();
    (
        s.first_index(),
        last,
        s.hard_state(),
        s.snapshot_meta()
            .map(|m| (m.index, m.term, m.membership, m.crc32c)),
        entries,
        fast,
        s.snapshot_data().map(|d| d.to_vec()).unwrap_or_default(),
    )
}

/// Crash `s`, reopen, and require the same state. Returns the reopened store.
fn survives_crash<S: LogStore>(
    case: &str,
    dir: &Path,
    crash: &mut impl FnMut(&Path, S) -> S,
    mut s: S,
) -> S {
    let before = fingerprint(&mut s);
    let mut reopened = crash(dir, s);
    let after = fingerprint(&mut reopened);
    assert_eq!(before, after, "{case}: state must survive a crash");
    reopened
}

/// Make everything done so far durable.
fn settle<S: LogStore>(s: &mut S) {
    // `u64::MAX` is "every write"; the store's `sync` stops by itself once
    // nothing is pending.
    s.sync(u64::MAX).unwrap();
}

// ---------------------------------------------------------------------
// Cases
// ---------------------------------------------------------------------

/// Indexing, contiguity, truncation and the `entries` window.
pub fn indices_and_truncation<S: LogStore>(make: &mut impl FnMut(&Path) -> S) {
    let dir = Dir::new("indices");
    let mut s = make(dir.path());
    assert_eq!(s.first_index(), 1);
    assert_eq!(s.last_index().unwrap(), 0);
    s.append(entries(1, 100, 1)).unwrap();
    assert_eq!(s.last_index().unwrap(), 100);
    assert_eq!(s.term(0).unwrap(), None);
    assert_eq!(s.term(50).unwrap(), Some(1));
    assert_eq!(s.term(101).unwrap(), None);
    let got = s.entries(45, 55, 100).unwrap();
    assert_eq!((got[0].index, got.len()), (45, 10));
    assert_eq!(
        s.entries(45, 55, 3).unwrap().len(),
        3,
        "`max` caps the batch"
    );
    assert!(s.entries(101, 200, 10).unwrap().is_empty());
    assert!(matches!(
        s.entries(0, 10, 10),
        Err(Error::OutOfRange { .. })
    ));

    // Overwrite from an index: everything from there on is gone first.
    s.truncate_and_append(80, entries(80, 5, 2)).unwrap();
    assert_eq!(s.last_index().unwrap(), 84);
    assert_eq!(s.term(79).unwrap(), Some(1));
    assert_eq!(s.term(80).unwrap(), Some(2));
    assert!(s.entries(85, 90, 10).unwrap().is_empty());
    // Pure truncation keeps the hard state.
    let hs = HardState {
        term: 9,
        vote: Some(2),
        commit: 10,
    };
    s.set_hard_state(hs).unwrap();
    s.truncate_and_append(50, vec![]).unwrap();
    assert_eq!(s.last_index().unwrap(), 49);
    assert_eq!(s.hard_state(), hs);
    // Writes must be contiguous with the log.
    assert!(s.append(entries(60, 1, 1)).is_err());
    s.append(entries(50, 1, 3)).unwrap();
    assert_eq!(s.last_index().unwrap(), 50);
    assert!(s.truncate_and_append(60, entries(60, 1, 1)).is_err());
    // Below the first index is refused too.
    assert!(s.truncate_and_append(0, entries(0, 1, 1)).is_err());
}

/// Term, vote and commit index are durable state: synced changes survive a
/// crash, unsynced ones do not.
pub fn hard_state<S: LogStore>(
    make: &mut impl FnMut(&Path) -> S,
    crash: &mut impl FnMut(&Path, S) -> S,
) {
    let dir = Dir::new("hard-state");
    let mut s = make(dir.path());
    let hs = HardState {
        term: 7,
        vote: Some(3),
        commit: 99,
    };
    let lsn = s.set_hard_state(hs).unwrap();
    s.sync(lsn).unwrap();
    s.sync(lsn).unwrap();
    let mut s = survives_crash("hard state synced", dir.path(), crash, s);
    assert_eq!(s.hard_state(), hs);
    let hs2 = HardState {
        term: 8,
        vote: Some(1),
        commit: 120,
    };
    s.set_hard_state(hs2).unwrap();
    let s = crash_now(dir.path(), crash, s);
    assert_eq!(
        s.hard_state(),
        hs,
        "an unsynced hard state is lost with the process"
    );
}

/// Installing a snapshot at every position it can have relative to the log,
/// and what the store must look like afterwards — before and after a crash.
pub fn install_positions<S: LogStore>(
    make: &mut impl FnMut(&Path) -> S,
    crash: &mut impl FnMut(&Path, S) -> S,
) {
    let hs = HardState {
        term: 5,
        vote: Some(1),
        commit: 40,
    };
    // Covers everything: the log becomes empty and ends at the snapshot.
    {
        let dir = Dir::new("install-eq");
        let mut s = make(dir.path());
        s.append(entries(1, 100, 1)).unwrap();
        s.set_hard_state(hs).unwrap();
        s.fast_append(&rec(1)).unwrap();
        settle(&mut s);
        s.install_snapshot(meta(100, 1), b"full").unwrap();
        settle(&mut s);
        assert_eq!(s.first_index(), 101);
        assert_eq!(s.last_index().unwrap(), 100);
        assert_eq!(s.term(100).unwrap(), Some(1));
        assert_eq!(s.term(99).unwrap(), None);
        assert!(s.entries(101, 300, 10).unwrap().is_empty());
        assert_eq!(s.hard_state(), hs);
        assert_eq!(s.fast_unresolved(), vec![rec(1)]);
        assert_eq!(s.snapshot_meta().map(|m| m.index), Some(100));
        let mut s = survives_crash("install at last index", dir.path(), crash, s);
        s.append(entries(101, 3, 2)).unwrap();
        settle(&mut s);
        let mut s = survives_crash("append after full install", dir.path(), crash, s);
        assert_eq!(s.last_index().unwrap(), 103);
        assert_eq!(s.term(101).unwrap(), Some(2));
        // Below the new first index is refused.
        assert!(matches!(
            s.entries(100, 110, 10),
            Err(Error::OutOfRange { .. })
        ));
        assert!(s.truncate_and_append(100, entries(100, 1, 3)).is_err());
    }
    // Covers the front: the tail stays and is still readable.
    {
        let dir = Dir::new("install-mid");
        let mut s = make(dir.path());
        s.append(entries(1, 100, 1)).unwrap();
        s.set_hard_state(hs).unwrap();
        settle(&mut s);
        s.install_snapshot(meta(60, 1), b"front").unwrap();
        settle(&mut s);
        assert_eq!(s.first_index(), 61);
        assert_eq!(s.last_index().unwrap(), 100);
        let tail = s.entries(61, 101, 1000).unwrap();
        assert_eq!((tail[0].index, tail.len()), (61, 40));
        assert_eq!(s.term(60).unwrap(), Some(1));
        assert_eq!(s.term(59).unwrap(), None);
        assert_eq!(s.hard_state(), hs);
        let mut s = survives_crash("install in the middle", dir.path(), crash, s);
        assert_eq!(s.first_index(), 61);
        assert_eq!(s.entries(61, 101, 1000).unwrap().len(), 40);
    }
    // Ahead of the log: a lagging follower. The log ends at the snapshot.
    {
        let dir = Dir::new("install-ahead");
        let mut s = make(dir.path());
        s.append(entries(1, 20, 1)).unwrap();
        s.set_hard_state(hs).unwrap();
        s.fast_append(&rec(2)).unwrap();
        settle(&mut s);
        s.install_snapshot(meta(500, 9), b"ahead").unwrap();
        settle(&mut s);
        assert_eq!(s.first_index(), 501);
        assert_eq!(s.last_index().unwrap(), 500);
        assert_eq!(s.term(500).unwrap(), Some(9));
        assert_eq!(s.term(499).unwrap(), None);
        assert_eq!(s.term(20).unwrap(), None);
        assert!(s.entries(501, 600, 10).unwrap().is_empty());
        assert_eq!(s.hard_state(), hs);
        assert_eq!(s.fast_unresolved(), vec![rec(2)]);
        let mut s = survives_crash("install ahead of the log", dir.path(), crash, s);
        s.append(entries(501, 2, 9)).unwrap();
        settle(&mut s);
        let s = survives_crash("append after an ahead install", dir.path(), crash, s);
        assert_eq!(s.last_index().unwrap(), 502);
    }
    // The same snapshot again replaces the bytes; a newer one supersedes it.
    {
        let dir = Dir::new("install-twice");
        let mut s = make(dir.path());
        s.append(entries(1, 100, 1)).unwrap();
        settle(&mut s);
        s.install_snapshot(meta(60, 1), b"first").unwrap();
        settle(&mut s);
        s.install_snapshot(meta(60, 1), b"second").unwrap();
        settle(&mut s);
        assert_eq!(s.first_index(), 61);
        assert_eq!(s.snapshot_data().unwrap().as_ref(), b"second");
        let mut s = survives_crash("same snapshot installed twice", dir.path(), crash, s);
        s.install_snapshot(meta(80, 1), b"third").unwrap();
        settle(&mut s);
        assert_eq!(s.first_index(), 81);
        assert_eq!(s.term(60).unwrap(), None);
        assert_eq!(s.term(80).unwrap(), Some(1));
        assert_eq!(s.last_index().unwrap(), 100);
        let mut s = survives_crash("newer snapshot supersedes", dir.path(), crash, s);
        assert_eq!(s.first_index(), 81);
        assert_eq!(s.entries(81, 101, 1000).unwrap().len(), 20);
    }
    // Older than the current snapshot: refused, nothing changes.
    {
        let dir = Dir::new("install-stale");
        let mut s = make(dir.path());
        s.append(entries(1, 20, 1)).unwrap();
        settle(&mut s);
        s.install_snapshot(meta(500, 9), b"ahead").unwrap();
        settle(&mut s);
        let mut s = survives_crash("before a stale install", dir.path(), crash, s);
        let before = fingerprint(&mut s);
        assert!(matches!(
            s.install_snapshot(meta(300, 5), b"stale"),
            Err(Error::OutOfRange { .. })
        ));
        assert_eq!(
            fingerprint(&mut s),
            before,
            "a refused install changes nothing"
        );
    }
}

/// The streaming face agrees with the whole-buffer face, before and after a
/// crash.
pub fn streaming_roundtrip<S: LogStore>(
    make: &mut impl FnMut(&Path) -> S,
    crash: &mut impl FnMut(&Path, S) -> S,
) {
    let dir = Dir::new("streaming");
    let mut s = make(dir.path());
    s.append(entries(1, 50, 1)).unwrap();
    settle(&mut s);
    // 1.5 MiB of non-repeating bytes, written through the sink in 100 KiB pieces.
    let mut bytes = Vec::with_capacity(1536 << 10);
    let mut x = 0x9e37_79b9_7f4a_7c15u64;
    while bytes.len() < 1536 << 10 {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        bytes.extend_from_slice(&x.to_le_bytes());
    }
    let m = meta(50, 1);
    let mut sink = s.snapshot_sink(&m).unwrap();
    for piece in bytes.chunks(100 << 10) {
        sink.write_all(piece).unwrap();
    }
    assert_eq!(sink.written(), bytes.len() as u64);
    s.commit_snapshot_sink(m, sink).unwrap();
    settle(&mut s);
    assert_eq!(s.snapshot_len().unwrap(), bytes.len() as u64);
    assert_eq!(s.snapshot_data().unwrap().as_ref(), bytes);
    let mut read_back = Vec::new();
    let mut r = s.snapshot_reader().unwrap();
    let mut buf = vec![0u8; 7777];
    loop {
        let n = r.read(&mut buf).unwrap();
        if n == 0 {
            break;
        }
        read_back.extend_from_slice(&buf[..n]);
    }
    assert_eq!(read_back, bytes);
    let mut piece = vec![0u8; 256 << 10];
    let n = s.snapshot_range(1 << 20, &mut piece).unwrap();
    assert_eq!(&piece[..n], &bytes[1 << 20..(1 << 20) + n]);
    assert_eq!(n, piece.len());
    assert_eq!(s.snapshot_range(bytes.len() as u64, &mut piece).unwrap(), 0);
    let n = s
        .snapshot_range(bytes.len() as u64 - 10, &mut piece)
        .unwrap();
    assert_eq!((n, &piece[..n]), (10, &bytes[bytes.len() - 10..]));
    assert_eq!(s.first_index(), 51);
    let s = survives_crash("streamed snapshot", dir.path(), crash, s);
    let mut read_back = Vec::new();
    let mut r = s.snapshot_reader().unwrap();
    loop {
        let n = r.read(&mut buf).unwrap();
        if n == 0 {
            break;
        }
        read_back.extend_from_slice(&buf[..n]);
    }
    assert_eq!(
        read_back, bytes,
        "the reopened reader serves the same bytes"
    );
}

/// Unresolved fast records outlive the segments they were written to.
pub fn fast_records<S: LogStore>(
    make: &mut impl FnMut(&Path) -> S,
    crash: &mut impl FnMut(&Path, S) -> S,
) {
    let dir = Dir::new("fast");
    let mut s = make(dir.path());
    s.append(entries(1, 100, 1)).unwrap();
    for seq in 1..=3 {
        s.fast_append(&rec(seq)).unwrap();
    }
    assert_eq!(s.fast_unresolved().len(), 3);
    s.fast_append(&rec(2)).unwrap();
    assert_eq!(
        s.fast_unresolved().len(),
        3,
        "accepting twice is idempotent"
    );
    let lsn = s.fast_resolve(&[CommandId { client: 4, seq: 1 }]).unwrap();
    if lsn > 0 {
        s.sync(lsn).unwrap();
    }
    assert_eq!(s.fast_unresolved().len(), 2);
    settle(&mut s);
    let mut s = survives_crash("fast records", dir.path(), crash, s);
    assert_eq!(s.fast_unresolved().len(), 2);
    // A snapshot does not cover them: their ordering entries never committed.
    s.install_snapshot(meta(100, 1), b"snapshot").unwrap();
    settle(&mut s);
    assert_eq!(s.fast_unresolved().len(), 2);
    let mut s = survives_crash("fast records across a compaction", dir.path(), crash, s);
    assert_eq!(s.fast_unresolved().len(), 2);
    let lsn = s
        .fast_resolve(&[
            CommandId { client: 4, seq: 2 },
            CommandId { client: 4, seq: 3 },
        ])
        .unwrap();
    if lsn > 0 {
        s.sync(lsn).unwrap();
    }
    assert!(s.fast_unresolved().is_empty());
    let s = survives_crash("fast records resolved", dir.path(), crash, s);
    assert!(s.fast_unresolved().is_empty());
}

/// A store stamps the checksum of the bytes it is given, refuses bytes that do
/// not match the checksum it is told, and keeps the stamp across a crash.
pub fn snapshot_checksums<S: LogStore>(
    make: &mut impl FnMut(&Path) -> S,
    crash: &mut impl FnMut(&Path, S) -> S,
) {
    let dir = Dir::new("checksum");
    let mut s = make(dir.path());
    s.append(entries(1, 20, 1)).unwrap();
    settle(&mut s);
    let good = xraft_core::crc32c::crc32c(b"image");
    // Unstamped: the store computes it.
    s.install_snapshot(meta(20, 1), b"image").unwrap();
    settle(&mut s);
    assert_eq!(
        s.snapshot_meta().map(|m| m.crc32c),
        Some(good),
        "the store stamps what it wrote"
    );
    let mut s = survives_crash("stamped snapshot", dir.path(), crash, s);
    assert_eq!(s.snapshot_meta().map(|m| m.crc32c), Some(good));
    // Told the right checksum: accepted.
    let m = SnapshotMeta {
        crc32c: good,
        ..meta(20, 1)
    };
    s.install_snapshot(m.clone(), b"image").unwrap();
    settle(&mut s);
    // Told a wrong one: refused, nothing changes.
    let before = fingerprint(&mut s);
    let bad = SnapshotMeta {
        crc32c: good ^ 1,
        ..meta(20, 1)
    };
    assert!(matches!(
        s.install_snapshot(bad.clone(), b"other bytes"),
        Err(Error::ChecksumMismatch)
    ));
    assert_eq!(
        fingerprint(&mut s),
        before,
        "a refused install changes nothing"
    );
    // Same through the streaming face.
    let mut sink = s.snapshot_sink(&bad).unwrap();
    sink.write_all(b"other bytes").unwrap();
    assert!(matches!(
        s.commit_snapshot_sink(bad, sink),
        Err(Error::ChecksumMismatch)
    ));
    assert_eq!(fingerprint(&mut s), before);
    let mut sink = s.snapshot_sink(&m).unwrap();
    sink.write_all(b"image").unwrap();
    assert_eq!(sink.checksum(), good, "the sink checksums as it writes");
    s.commit_snapshot_sink(m, sink).unwrap();
    settle(&mut s);
    assert_eq!(s.snapshot_meta().map(|m| m.crc32c), Some(good));
}

/// What a crash costs. Synced writes survive; unsynced ones may or may not (a
/// file store that already handed bytes to the OS keeps them) — but whatever
/// survives is a contiguous prefix, never a hole or a half record. A snapshot
/// whose commit batch never ran does not exist afterwards.
pub fn crash_semantics<S: LogStore>(
    make: &mut impl FnMut(&Path) -> S,
    crash: &mut impl FnMut(&Path, S) -> S,
) {
    let dir = Dir::new("crash");
    let mut s = make(dir.path());
    let lsn = s.append(entries(1, 50, 1)).unwrap();
    s.sync(lsn).unwrap();
    s.append(entries(51, 50, 1)).unwrap();
    let mut s = crash_now(dir.path(), crash, s);
    let n = s.last_index().unwrap();
    assert!(
        (50..=100).contains(&n),
        "synced writes survive, unsynced ones may: last index {n}"
    );
    assert_prefix(&mut s, n, 1);
    // A snapshot whose commit batch never ran does not exist afterwards, and
    // the old log is still there in full.
    s.install_snapshot(meta(50, 1), b"halfway").unwrap();
    let batch = s
        .prepare_sync()
        .unwrap()
        .expect("a pending snapshot yields a batch");
    drop(batch);
    let mut s = crash_now(dir.path(), crash, s);
    assert_eq!(s.snapshot_meta(), None, "no `.meta` was written");
    let m = s.last_index().unwrap();
    assert!(m >= n && m <= 100, "the old log is intact: {m}");
    assert_prefix(&mut s, m, 1);
    // Ran: the snapshot exists, the entries it covers are gone, the tail stays.
    s.install_snapshot(meta(50, 1), b"committed").unwrap();
    let batch = s
        .prepare_sync()
        .unwrap()
        .expect("a pending snapshot yields a batch");
    let lsn = batch.run().unwrap();
    s.mark_durable(lsn);
    let mut s = survives_crash("snapshot commit ran", dir.path(), crash, s);
    assert_eq!(s.snapshot_meta().map(|m| m.index), Some(50));
    assert_eq!(s.first_index(), 51);
    let last = m.max(50);
    assert_eq!(s.last_index().unwrap(), last);
    assert_eq!(s.snapshot_data().unwrap().as_ref(), b"committed");
    assert_prefix(&mut s, last, 51);
    // Afterwards the store is plainly usable.
    s.append(entries(last + 1, 5, 2)).unwrap();
    settle(&mut s);
    let mut s = survives_crash("append after the commit", dir.path(), crash, s);
    assert_eq!(s.last_index().unwrap(), last + 5);
    assert_eq!(s.term(last + 1).unwrap(), Some(2));
}

/// A driver queues several batches of one log and may run only the newest: one
/// fsync covers the writes before it. Discarding the older batches must
/// therefore lose **nothing** — neither the writes they were handed nor their
/// one-shot work (publishing a snapshot, unlinking a truncated segment). This
/// is the contract `LogStore::prepare_sync` states; a store that carries state
/// mutations inside a batch has to make them survive the discard.
pub fn coalesced_batches<S: LogStore>(
    make: &mut impl FnMut(&Path) -> S,
    crash: &mut impl FnMut(&Path, S) -> S,
) {
    // Writes handed to a batch that is then dropped.
    {
        let dir = Dir::new("coalesce-writes");
        let mut s = make(dir.path());
        s.append(entries(1, 50, 1)).unwrap();
        let older = s.prepare_sync().unwrap().expect("writes are pending");
        s.append(entries(51, 50, 1)).unwrap();
        let newer = s.prepare_sync().unwrap().expect("more writes are pending");
        drop(older);
        let lsn = newer.run().unwrap();
        s.mark_durable(lsn);
        let mut s = survives_crash("coalesced writes", dir.path(), crash, s);
        assert_eq!(s.last_index().unwrap(), 100);
        assert_prefix(&mut s, 100, 1);
    }
    // A snapshot publish handed to a batch that is then dropped, while the
    // newest batch carries only later writes.
    {
        let dir = Dir::new("coalesce-snapshot");
        let mut s = make(dir.path());
        s.append(entries(1, 100, 1)).unwrap();
        settle(&mut s);
        s.install_snapshot(meta(60, 1), b"image").unwrap();
        let older = s.prepare_sync().unwrap().expect("a snapshot is pending");
        s.append(entries(101, 10, 1)).unwrap();
        let newer = s.prepare_sync().unwrap().expect("later writes");
        drop(older);
        let lsn = newer.run().unwrap();
        s.mark_durable(lsn);
        let s = survives_crash("coalesced snapshot publish", dir.path(), crash, s);
        assert_eq!(
            s.snapshot_meta().map(|m| m.index),
            Some(60),
            "the publish was handed over, not cancelled"
        );
        assert_eq!(s.first_index(), 61);
        assert_eq!(s.last_index().unwrap(), 110);
        assert_eq!(s.snapshot_data().unwrap().as_ref(), b"image");
    }
    // A truncation's segment unlinks handed to a dropped batch: the stale
    // suffix must not come back when the log is reopened.
    {
        let dir = Dir::new("coalesce-truncate");
        let mut s = make(dir.path());
        s.append(entries(1, 300, 1)).unwrap();
        settle(&mut s);
        s.truncate_and_append(50, entries(50, 5, 2)).unwrap();
        let older = s.prepare_sync().unwrap().expect("a truncation is pending");
        s.append(entries(55, 5, 2)).unwrap();
        let newer = s.prepare_sync().unwrap().expect("later writes");
        drop(older);
        let lsn = newer.run().unwrap();
        s.mark_durable(lsn);
        let mut s = survives_crash("coalesced truncation", dir.path(), crash, s);
        assert_eq!(s.last_index().unwrap(), 59);
        assert_eq!(s.term(50).unwrap(), Some(2));
        assert_eq!(s.term(59).unwrap(), Some(2));
        assert_eq!(s.term(60).unwrap(), None);
    }
}

/// Entries `[from, last]` are all present, contiguous and in term order.
fn assert_prefix<S: LogStore>(s: &mut S, last: u64, from: u64) {
    if last < from {
        return;
    }
    let got = s.entries(from, last + 1, 100_000).unwrap();
    assert_eq!(got.len() as u64, last - from + 1, "entries {from}..={last}");
    for (i, e) in got.iter().enumerate() {
        assert_eq!(e.index, from + i as u64);
        assert_eq!(e.term, 1);
    }
    assert_eq!(s.term(last + 1).unwrap(), None);
}

/// Crash `s` and reopen; the caller asserts what the durable state must be.
fn crash_now<S: LogStore>(dir: &Path, crash: &mut impl FnMut(&Path, S) -> S, s: S) -> S {
    crash(dir, s)
}
