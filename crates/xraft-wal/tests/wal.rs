//! Durability semantics of the file WAL: everything here is about what
//! survives a crash (simulated by dropping the handle without `sync`) and what
//! recovery is allowed to repair on its own.
use std::fs;
use std::path::PathBuf;
use std::sync::Arc;

use xraft_core::{Entry, HardState, LogStore, Membership, SnapshotMeta};
use xraft_wal::{Wal, WalOptions};

struct TempDir(PathBuf);

impl TempDir {
    fn new(tag: &str) -> Self {
        let p = std::env::temp_dir().join(format!("xraft-wal-{tag}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&p);
        fs::create_dir_all(&p).unwrap();
        Self(p)
    }
    fn path(&self) -> &std::path::Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn entries(from: u64, n: u64, term: u64, size: usize) -> Vec<Entry> {
    (from..from + n)
        .map(|i| Entry::normal(i, term, vec![i as u8; size]))
        .collect()
}

fn latest(wal: &mut Wal) -> u64 {
    wal.last_index().unwrap()
}

/// Fast records share the log's durability model and outlive the segments they
/// were first written to: an unsynced accept is lost with the process, a
/// synced one survives a reopen, and a truncation or a snapshot compaction
/// re-emits whatever is still unresolved into the active segment.
#[test]
fn fast_records_survive_reopen_truncation_and_compaction() {
    use xraft_core::{CommandId, FastRecord};
    let rec = |seq: u64| FastRecord {
        id: CommandId { client: 1, seq },
        term: 1,
        data: format!("cmd{seq}").into_bytes(),
    };
    let dir = TempDir::new("fast");
    let ids = |seqs: &[u64]| -> Vec<CommandId> {
        seqs.iter()
            .map(|s| CommandId { client: 1, seq: *s })
            .collect()
    };
    let unresolved = |wal: &mut Wal| -> Vec<u64> {
        let mut v: Vec<u64> = wal.fast_unresolved().iter().map(|r| r.id.seq).collect();
        v.sort_unstable();
        v
    };
    // Write a few records, sync, reopen.
    {
        let mut wal =
            Wal::open_with(dir.path(), WalOptions::default().with_segment_size(4096)).unwrap();
        let lsn = wal.append(entries(1, 20, 1, 64)).unwrap();
        wal.sync(lsn).unwrap();
        let lsn = wal.fast_append(&rec(1)).unwrap();
        wal.fast_append(&rec(2)).unwrap();
        assert!(
            wal.durable_lsn() < lsn,
            "accepts are writes awaiting a sync"
        );
        wal.sync(lsn + 1).unwrap();
        // Unsynced: lost on crash.
        wal.fast_append(&rec(3)).unwrap();
        assert_eq!(unresolved(&mut wal), vec![1, 2, 3]);
    }
    let mut wal = Wal::open_with(
        dir.path(),
        WalOptions::default().with_segment_size(xraft_core::DEFAULT_CAPACITY as u64),
    )
    .unwrap();
    assert_eq!(
        unresolved(&mut wal),
        vec![1, 2],
        "record 3 never reached the disk"
    );
    // Resolve one, sync, reopen: the resolution is a record too.
    let lsn = wal.fast_resolve(&ids(&[1])).unwrap();
    assert!(lsn > 0);
    wal.sync(lsn).unwrap();
    assert_eq!(
        wal.fast_resolve(&ids(&[1])).unwrap(),
        0,
        "nothing left to resolve"
    );
    drop(wal);
    let mut wal =
        Wal::open_with(dir.path(), WalOptions::default().with_segment_size(4096)).unwrap();
    assert_eq!(unresolved(&mut wal), vec![2]);

    // A truncation that cuts away the segment holding record 2 re-emits it.
    wal.append(entries(21, 30, 1, 64)).unwrap();
    let lsn = wal.truncate_and_append(5, entries(5, 1, 2, 64)).unwrap();
    wal.sync(lsn).unwrap();
    drop(wal);
    let mut wal =
        Wal::open_with(dir.path(), WalOptions::default().with_segment_size(4096)).unwrap();
    assert_eq!(unresolved(&mut wal), vec![2], "survives the truncation");

    // A snapshot compaction drops every segment below it; the unresolved
    // record moves into the fresh active segment.
    wal.append(entries(6, 40, 2, 64)).unwrap();
    let meta = SnapshotMeta {
        index: 30,
        term: 2,
        membership: Membership::new(vec![1], vec![]),
        crc32c: 0,
    };
    let lsn = wal.install_snapshot(meta, b"snap").unwrap();
    wal.sync(lsn).unwrap();
    assert_eq!(wal.first_index(), 31);
    drop(wal);
    let mut wal =
        Wal::open_with(dir.path(), WalOptions::default().with_segment_size(4096)).unwrap();
    assert_eq!(wal.first_index(), 31);
    assert_eq!(unresolved(&mut wal), vec![2], "survives the compaction");
    let lsn = wal.fast_resolve(&ids(&[2])).unwrap();
    wal.sync(lsn).unwrap();
    drop(wal);
    let mut wal =
        Wal::open_with(dir.path(), WalOptions::default().with_segment_size(4096)).unwrap();
    assert!(unresolved(&mut wal).is_empty());
}

#[test]
fn synced_writes_survive_reopen() {
    let dir = TempDir::new("reopen");
    let hs = HardState {
        term: 5,
        vote: Some(3),
        commit: 42,
    };
    {
        let mut wal = Wal::open(dir.path()).unwrap();
        let lsn = wal.append(entries(1, 100, 1, 32)).unwrap();
        let lsn = wal.set_hard_state(hs).unwrap().max(lsn);
        wal.sync(lsn).unwrap();
        assert_eq!(latest(&mut wal), 100);
    }
    let mut wal = Wal::open(dir.path()).unwrap();
    assert_eq!(latest(&mut wal), 100);
    assert_eq!(wal.hard_state(), hs);
    let es = wal.entries(95, 101, 10).unwrap();
    assert_eq!(es.len(), 6);
    assert_eq!(es[0].index, 95);
    assert_eq!(es[5].data.len(), 32);
    assert_eq!(wal.term(1).unwrap(), Some(1));
    assert_eq!(wal.term(101).unwrap(), None);
    assert_eq!(
        wal.durable_lsn(),
        0,
        "fresh process, everything on disk is durable"
    );
}

#[test]
fn unsynced_tail_is_lost_on_crash() {
    let dir = TempDir::new("tail");
    {
        let mut wal = Wal::open(dir.path()).unwrap();
        let lsn = wal.append(entries(1, 50, 1, 16)).unwrap();
        wal.sync(lsn).unwrap();
        // Buffered only: a crash here must lose these.
        wal.append(entries(51, 50, 1, 16)).unwrap();
        wal.set_hard_state(HardState {
            term: 9,
            vote: None,
            commit: 100,
        })
        .unwrap();
        assert!(wal.buffered_bytes() > 0);
    }
    let mut wal = Wal::open(dir.path()).unwrap();
    assert_eq!(latest(&mut wal), 50);
    assert_eq!(wal.hard_state().term, 0, "unsynced hard state is gone too");
}

#[test]
fn torn_tail_is_trimmed_and_overwritten() {
    let dir = TempDir::new("torn");
    {
        let mut wal = Wal::open(dir.path()).unwrap();
        let lsn = wal.append(entries(1, 20, 1, 8)).unwrap();
        wal.sync(lsn).unwrap();
    }
    // Simulate a partial write: append garbage to the active segment.
    let seg = fs::read_dir(dir.path().join("WAL"))
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path();
    {
        use std::io::Write;
        let mut f = fs::OpenOptions::new().append(true).open(&seg).unwrap();
        f.write_all(&[0x10, 0x00, 0x00, 0x00, 0xde, 0xad, 0xbe, 0xef, 0x01, 0x02])
            .unwrap();
    }
    let mut wal = Wal::open(dir.path()).unwrap();
    assert_eq!(latest(&mut wal), 20, "torn record dropped");
    // Writing continues from the trimmed end without a gap.
    let lsn = wal.append(entries(21, 5, 2, 8)).unwrap();
    wal.sync(lsn).unwrap();
    drop(wal);
    let mut wal = Wal::open(dir.path()).unwrap();
    assert_eq!(latest(&mut wal), 25);
    assert_eq!(wal.term(21).unwrap(), Some(2));
}

#[test]
fn corruption_in_a_closed_segment_is_an_error() {
    let dir = TempDir::new("midcorrupt");
    let opts = WalOptions::default()
        .with_segment_size(2 * 1024)
        .with_preallocate(false);
    {
        let mut wal = Wal::open_with(dir.path(), opts.clone()).unwrap();
        let lsn = wal.append(entries(1, 200, 1, 16)).unwrap();
        wal.sync(lsn).unwrap();
        assert!(wal.segment_count() >= 2);
    }
    // Flip a byte inside the first (closed) segment.
    let first = fs::read_dir(dir.path().join("WAL"))
        .unwrap()
        .filter_map(|e| e.ok())
        .map(|e| e.path())
        .min()
        .unwrap();
    let mut bytes = fs::read(&first).unwrap();
    bytes[9] ^= 0xff;
    fs::write(&first, &bytes).unwrap();
    let err = Wal::open_with(dir.path(), opts).err().unwrap();
    let msg = err.to_string();
    assert!(msg.contains("corruption") || msg.contains("crc"), "{msg}");
}

#[test]
fn truncation_across_segments_restores_contiguity() {
    let dir = TempDir::new("xseg");
    let opts = WalOptions::default()
        .with_segment_size(4 * 1024)
        .with_preallocate(false);
    let mut wal = Wal::open_with(dir.path(), opts.clone()).unwrap();
    let lsn = wal.append(entries(1, 500, 1, 64)).unwrap();
    wal.sync(lsn).unwrap();
    assert!(wal.segment_count() >= 4, "small segments force rolling");
    let before = wal.segment_count();

    // Follower receives a conflicting entry at 200 from a newer term.
    let lsn = wal
        .truncate_and_append(200, entries(200, 10, 3, 64))
        .unwrap();
    wal.sync(lsn).unwrap();
    assert!(
        wal.segment_count() < before,
        "segments after the cut are deleted"
    );
    assert_eq!(latest(&mut wal), 209);
    drop(wal);

    let mut wal = Wal::open_with(dir.path(), opts).unwrap();
    assert_eq!(latest(&mut wal), 209);
    assert_eq!(wal.term(199).unwrap(), Some(1));
    assert_eq!(wal.term(200).unwrap(), Some(3));
    assert_eq!(wal.term(209).unwrap(), Some(3));
    let all = wal.entries(1, 210, 1000).unwrap();
    assert_eq!(all.len(), 209);
    assert!(all.iter().enumerate().all(|(i, e)| e.index == i as u64 + 1));
}

/// A follower that truncated at one index may have to truncate again at a
/// lower one later (a new leader with a shorter log). The first cut must not
/// make the entries in front of it vanish from the live process — they used
/// to, because the cut also moved the segment's `first_index`, so the second
/// cut could not find its entry and the node halted.
#[test]
fn truncating_twice_to_a_lower_index_keeps_the_prefix_visible() {
    let dir = TempDir::new("twice");
    let mut wal =
        Wal::open_with(dir.path(), WalOptions::default().with_segment_size(4096)).unwrap();
    let lsn = wal.append(entries(1, 100, 1, 16)).unwrap();
    wal.sync(lsn).unwrap();
    assert_eq!(wal.segment_count(), 2);
    wal.truncate_and_append(80, entries(80, 5, 2, 16)).unwrap();
    assert_eq!(wal.first_index(), 1);
    assert_eq!(wal.term(79).unwrap(), Some(1), "the prefix is still there");
    assert_eq!(wal.entries(1, 51, 1000).unwrap().len(), 50);
    let lsn = wal.truncate_and_append(50, vec![]).unwrap();
    wal.sync(lsn).unwrap();
    assert_eq!(latest(&mut wal), 49);
    assert_eq!(wal.term(49).unwrap(), Some(1));
    assert_eq!(wal.term(50).unwrap(), None);
    assert_eq!(wal.entries(1, 50, 1000).unwrap().len(), 49);
    let lsn = wal.append(entries(50, 3, 3, 16)).unwrap();
    wal.sync(lsn).unwrap();
    drop(wal);
    let mut wal =
        Wal::open_with(dir.path(), WalOptions::default().with_segment_size(4096)).unwrap();
    assert_eq!(latest(&mut wal), 52);
    assert_eq!(wal.term(49).unwrap(), Some(1));
    assert_eq!(wal.term(50).unwrap(), Some(3));
    assert_eq!(wal.entries(1, 53, 1000).unwrap().len(), 52);
}

#[test]
fn pure_truncation_keeps_hard_state() {
    let dir = TempDir::new("puretrunc");
    let mut wal = Wal::open(dir.path()).unwrap();
    let lsn = wal.append(entries(1, 30, 1, 8)).unwrap();
    let lsn = wal
        .set_hard_state(HardState {
            term: 3,
            vote: Some(1),
            commit: 10,
        })
        .unwrap()
        .max(lsn);
    wal.sync(lsn).unwrap();
    // Truncate back to 5 with nothing to append (leader told us to drop the tail).
    let lsn = wal.truncate_and_append(5, vec![]).unwrap();
    wal.sync(lsn).unwrap();
    drop(wal);
    let mut wal = Wal::open(dir.path()).unwrap();
    assert_eq!(latest(&mut wal), 4);
    assert_eq!(
        wal.hard_state().term,
        3,
        "hard state re-emitted after the cut"
    );
    assert_eq!(wal.hard_state().vote, Some(1));
}

#[test]
fn snapshot_compacts_segments_and_keeps_tail() {
    let dir = TempDir::new("snapshot");
    let opts = WalOptions::default()
        .with_segment_size(4 * 1024)
        .with_preallocate(false);
    let mut wal = Wal::open_with(dir.path(), opts.clone()).unwrap();
    let lsn = wal.append(entries(1, 300, 1, 64)).unwrap();
    wal.sync(lsn).unwrap();

    // A joint configuration in the snapshot meta exercises the full encoding.
    let meta = SnapshotMeta {
        index: 250,
        term: 1,
        membership: Membership::new(vec![1, 2, 3], vec![4])
            .enter_joint(Membership::new(vec![1, 2, 3, 4, 5], vec![6])),
        crc32c: 0,
    };
    let payload = b"state-machine-image".to_vec();
    let lsn = wal.install_snapshot(meta.clone(), &payload).unwrap();
    wal.sync(lsn).unwrap();
    assert_eq!(wal.first_index(), 251);
    assert_eq!(latest(&mut wal), 300);
    assert!(wal.entries(250, 300, 10).is_err());
    drop(wal);

    let mut wal = Wal::open_with(dir.path(), opts).unwrap();
    assert_eq!(
        wal.snapshot_meta().as_ref(),
        Some(&SnapshotMeta {
            crc32c: xraft_core::crc32c::crc32c(&payload),
            ..meta.clone()
        })
    );
    assert_eq!(&*wal.snapshot_data().unwrap(), &payload[..]);
    assert_eq!(wal.first_index(), 251);
    assert_eq!(
        wal.term(250).unwrap(),
        Some(1),
        "snapshot term answers the boundary index"
    );
    assert_eq!(wal.term(249).unwrap(), None);
    assert_eq!(latest(&mut wal), 300);
    let tail = wal.entries(251, 301, 100).unwrap();
    assert_eq!(tail.len(), 50);
    assert_eq!(tail[0].index, 251);
    // Only the newest snapshot files remain.
    let snaps = fs::read_dir(dir.path().join("SNAP"))
        .unwrap()
        .filter_map(|e| e.ok())
        .count();
    assert_eq!(snaps, 2, "one .snap and one .meta");
}

/// Unlinking the covered segments is the *last* step of a snapshot commit, so a
/// crash in that window leaves files the snapshot already covers end to end.
/// They hold nothing to recover, and their file names are not log boundaries:
/// recovery must skip them, not read the log as starting at 1 with a hole after
/// it.
#[test]
fn covered_segments_left_behind_by_a_crash_are_skipped_on_recovery() {
    let dir = TempDir::new("snapleft");
    let opts = WalOptions::default()
        .with_segment_size(4 * 1024)
        .with_preallocate(false);
    let mut wal = Wal::open_with(dir.path(), opts.clone()).unwrap();
    let lsn = wal.append(entries(1, 300, 1, 64)).unwrap();
    wal.sync(lsn).unwrap();
    let wal_dir = dir.path().join("WAL");
    let before: Vec<(PathBuf, Vec<u8>)> = fs::read_dir(&wal_dir)
        .unwrap()
        .filter_map(|e| e.ok().map(|e| e.path()))
        .filter(|p| p.extension().and_then(|x| x.to_str()) == Some("log"))
        .map(|p| (p.clone(), fs::read(&p).unwrap()))
        .collect();
    let meta = SnapshotMeta {
        index: 250,
        term: 1,
        membership: Membership::new(vec![1, 2, 3], vec![]),
        crc32c: 0,
    };
    let lsn = wal.install_snapshot(meta, b"image").unwrap();
    wal.sync(lsn).unwrap();
    drop(wal);
    // Put back every file the commit unlinked: this is the disk a crash between
    // the meta write and the unlink leaves behind.
    let mut restored = 0;
    for (path, bytes) in before {
        if !path.exists() {
            fs::write(&path, bytes).unwrap();
            restored += 1;
        }
    }
    assert!(restored > 0, "the commit did unlink covered segments");
    let mut wal = Wal::open_with(dir.path(), opts).unwrap();
    assert_eq!(wal.first_index(), 251);
    assert_eq!(latest(&mut wal), 300);
    let tail = wal.entries(251, 301, 100).unwrap();
    assert_eq!(tail.len(), 50);
    assert_eq!(tail[0].index, 251);
}

/// A session command is an ordinary log entry with an identity in front of the
/// payload: it must survive a reopen byte for byte, or a restarted replica
/// would execute a retry twice.
#[test]
fn a_session_entry_survives_reopen_with_its_identity() {
    use xraft_core::{CommandId, EntryType};
    let dir = TempDir::new("session");
    let opts = WalOptions::default().with_segment_size(4096);
    let id = CommandId { client: 5, seq: 9 };
    {
        let mut wal = Wal::open_with(dir.path(), opts.clone()).unwrap();
        let lsn = wal
            .append(vec![
                Entry::normal(1, 1, b"plain".to_vec()),
                Entry::session(2, 1, id, b"counted".to_vec()),
            ])
            .unwrap();
        wal.sync(lsn).unwrap();
    }
    let mut wal = Wal::open_with(dir.path(), opts).unwrap();
    let es = wal.entries(1, 3, 10).unwrap();
    assert_eq!(es[1].entry_type, EntryType::Session);
    assert_eq!(es[1].session_parts(), Some((id, &b"counted"[..])));
    assert_eq!(es[1].fast_parts(), None);
}

#[test]
fn snapshot_covering_everything_starts_a_fresh_segment() {
    let dir = TempDir::new("snapfull");
    let mut wal = Wal::open(dir.path()).unwrap();
    let lsn = wal.append(entries(1, 40, 2, 8)).unwrap();
    wal.sync(lsn).unwrap();
    let meta = SnapshotMeta {
        index: 40,
        term: 2,
        membership: Membership::new(vec![1], vec![]),
        crc32c: 0,
    };
    let lsn = wal.install_snapshot(meta, b"x").unwrap();
    let lsn = wal.append(entries(41, 3, 3, 8)).unwrap().max(lsn);
    wal.sync(lsn).unwrap();
    drop(wal);
    let mut wal = Wal::open(dir.path()).unwrap();
    assert_eq!(wal.first_index(), 41);
    assert_eq!(latest(&mut wal), 43);
    assert_eq!(wal.term(41).unwrap(), Some(3));
}

/// A lagging follower receives a snapshot past the end of its log: the leader
/// compacted entries this replica never had. `install_snapshot` used to
/// refuse that as out of range, although it is the one case InstallSnapshot
/// exists for. Installed and reopened, the state must equal that of a local
/// snapshot at the same index: an empty log that resumes after the snapshot,
/// hard state kept, unresolved fast records carried into the fresh segment.
#[test]
fn snapshot_ahead_of_the_log_installs_and_reopens_like_a_laggard() {
    use xraft_core::{CommandId, FastRecord};
    let dir = TempDir::new("snapahead");
    let hs = HardState {
        term: 3,
        vote: Some(2),
        commit: 118,
    };
    let meta = SnapshotMeta {
        index: 500,
        term: 3,
        membership: Membership::new(vec![1, 2, 3], vec![]),
        crc32c: 0,
    };
    let rec = FastRecord {
        id: CommandId { client: 7, seq: 1 },
        term: 3,
        data: b"cmd".to_vec(),
    };
    {
        let mut wal = Wal::open(dir.path()).unwrap();
        let lsn = wal.append(entries(1, 120, 1, 16)).unwrap();
        let lsn = wal.set_hard_state(hs).unwrap().max(lsn);
        let lsn = wal.fast_append(&rec).unwrap().max(lsn);
        wal.sync(lsn).unwrap();
        assert_eq!(latest(&mut wal), 120, "far behind the snapshot");
        let lsn = wal.install_snapshot(meta.clone(), b"image").unwrap();
        wal.sync(lsn).unwrap();
        assert_eq!(wal.first_index(), 501);
        assert_eq!(latest(&mut wal), 500, "the log now ends at the snapshot");
        assert_eq!(wal.term(500).unwrap(), Some(3));
        assert_eq!(wal.term(499).unwrap(), None);
        assert_eq!(wal.term(120).unwrap(), None, "the prefix is gone");
        assert!(wal.entries(501, 600, 10).unwrap().is_empty());
        assert_eq!(wal.hard_state(), hs);
        assert_eq!(wal.fast_unresolved(), vec![rec.clone()]);
        // Replication resumes right after the snapshot.
        let lsn = wal.append(entries(501, 3, 3, 16)).unwrap();
        wal.sync(lsn).unwrap();
    }
    let mut wal = Wal::open(dir.path()).unwrap();
    assert_eq!(
        wal.snapshot_meta(),
        Some(SnapshotMeta {
            crc32c: xraft_core::crc32c::crc32c(b"image"),
            ..meta
        })
    );
    assert_eq!(wal.first_index(), 501);
    assert_eq!(latest(&mut wal), 503);
    assert_eq!(wal.term(501).unwrap(), Some(3));
    assert_eq!(wal.term(500).unwrap(), Some(3));
    assert_eq!(wal.hard_state(), hs);
    assert_eq!(
        wal.fast_unresolved(),
        vec![rec],
        "carried across the compaction"
    );
}

/// Term, vote and commit index are records in the stream, and compaction may
/// drop the very segment that holds their latest copy — here the first one,
/// written long before the snapshot point, while the active segment survives.
/// The record must be written again, or a restart forgets a vote and Raft's
/// one-leader-per-term is gone. The covered segments must also stay on disk
/// until the snapshot commit's IO has run: a crash in between reopens the old
/// log rather than nothing.
#[test]
fn compaction_keeps_the_hard_state_whose_segment_it_drops() {
    let dir = TempDir::new("snap-hs");
    let hs = HardState {
        term: 7,
        vote: Some(3),
        commit: 99,
    };
    let meta = SnapshotMeta {
        index: 150,
        term: 7,
        membership: Membership::new(vec![1, 2, 3], vec![]),
        crc32c: 0,
    };
    let stamped = SnapshotMeta {
        crc32c: xraft_core::crc32c::crc32c(b"img"),
        ..meta.clone()
    };
    let logs = |dir: &std::path::Path| -> usize {
        fs::read_dir(dir.join("WAL"))
            .unwrap()
            .filter(|e| {
                e.as_ref()
                    .unwrap()
                    .path()
                    .extension()
                    .map(|x| x == "log")
                    .unwrap_or(false)
            })
            .count()
    };
    let snaps = |dir: &std::path::Path| -> usize {
        fs::read_dir(dir.join("SNAP"))
            .unwrap()
            .filter(|e| {
                e.as_ref()
                    .unwrap()
                    .path()
                    .extension()
                    .map(|x| x == "snap")
                    .unwrap_or(false)
            })
            .count()
    };
    {
        let mut wal =
            Wal::open_with(dir.path(), WalOptions::default().with_segment_size(4096)).unwrap();
        // The vote goes into the first segment while it is active ...
        let lsn = wal.append(entries(1, 5, 1, 64)).unwrap();
        let lsn = wal.set_hard_state(hs).unwrap().max(lsn);
        wal.sync(lsn).unwrap();
        // ... then the log grows across many segments and a snapshot covers
        // the first few of them, active segment untouched.
        let lsn = wal.append(entries(6, 400, 7, 64)).unwrap();
        wal.sync(lsn).unwrap();
        let before = logs(dir.path());
        assert!(before >= 5, "{before} segments");
        let lsn = wal.install_snapshot(meta.clone(), b"img").unwrap();
        let batch = wal.prepare_sync().unwrap().unwrap();
        assert_eq!(
            logs(dir.path()),
            before,
            "nothing unlinked before the IO ran"
        );
        assert_eq!(snaps(dir.path()), 0, "and no snapshot committed yet");
        batch.run().unwrap();
        wal.mark_durable(lsn);
        assert!(
            logs(dir.path()) < before,
            "covered segments unlinked only now"
        );
        assert_eq!(snaps(dir.path()), 1);
        assert_eq!(wal.snapshot_meta(), Some(stamped.clone()));
        assert_eq!(wal.hard_state(), hs);
        assert_eq!(wal.first_index(), 151);
        assert_eq!(latest(&mut wal), 405);
    }
    let mut wal = Wal::open(dir.path()).unwrap();
    assert_eq!(wal.hard_state(), hs, "a restart must not forget the vote");
    assert_eq!(wal.snapshot_meta(), Some(stamped));
    assert_eq!(wal.first_index(), 151);
    assert_eq!(latest(&mut wal), 405);
    assert_eq!(wal.term(150).unwrap(), Some(7));
    assert_eq!(wal.term(151).unwrap(), Some(7));
}

#[test]
fn preallocated_zero_tail_terminates_recovery() {
    let dir = TempDir::new("prealloc");
    let mut wal = Wal::open_with(
        dir.path(),
        WalOptions {
            segment_size: 1024 * 1024,
            preallocate: true,
            index_interval: 4,
        },
    )
    .unwrap();
    let lsn = wal.append(entries(1, 10, 1, 8)).unwrap();
    wal.sync(lsn).unwrap();
    drop(wal);
    let mut wal = Wal::open_with(
        dir.path(),
        WalOptions {
            segment_size: 1024 * 1024,
            preallocate: true,
            index_interval: 4,
        },
    )
    .unwrap();
    assert_eq!(latest(&mut wal), 10);
    let lsn = wal.append(entries(11, 5, 1, 8)).unwrap();
    wal.sync(lsn).unwrap();
    drop(wal);
    let mut wal = Wal::open_with(
        dir.path(),
        WalOptions {
            segment_size: 1024 * 1024,
            preallocate: true,
            index_interval: 4,
        },
    )
    .unwrap();
    assert_eq!(latest(&mut wal), 15);
}

#[test]
fn group_commit_one_sync_covers_many_writes() {
    let dir = TempDir::new("group");
    let mut wal = Wal::open(dir.path()).unwrap();
    let mut last = 0;
    for i in 1..=100u64 {
        last = wal.append(entries(i, 1, 1, 16)).unwrap();
    }
    assert_eq!(last, 100, "each write advances the lsn");
    assert!(wal.buffered_bytes() > 0);
    wal.sync(last).unwrap();
    assert_eq!(wal.durable_lsn(), last);
    assert_eq!(wal.buffered_bytes(), 0);
    // A second sync with nothing new is a no-op.
    wal.sync(last).unwrap();
    assert_eq!(latest(&mut wal), 100);
    drop(wal);
    let mut wal = Wal::open(dir.path()).unwrap();
    assert_eq!(latest(&mut wal), 100);
    assert_eq!(wal.entries(1, 101, 1000).unwrap().len(), 100);
}

#[test]
fn large_entries_are_supported() {
    let dir = TempDir::new("large");
    let mut wal = Wal::open(dir.path()).unwrap();
    let blob = vec![7u8; 3 * 1024 * 1024];
    let lsn = wal
        .append(vec![
            Entry::normal(1, 1, blob.clone()),
            Entry::normal(2, 1, blob.clone()),
        ])
        .unwrap();
    wal.sync(lsn).unwrap();
    drop(wal);
    let mut wal = Wal::open(dir.path()).unwrap();
    assert_eq!(wal.entries(1, 3, 10).unwrap()[1].data.len(), blob.len());
    let _ = Arc::new(());
}

/// A snapshot written through the sink in many small pieces is readable the
/// moment it is committed (before its fsync), is served chunk by chunk from the
/// file, survives the IO thread's fsync+rename and a reopen, and leaves no
/// staging file behind. Nothing about it is ever held in memory by the store.
#[test]
fn snapshot_streams_through_a_staging_file() {
    use xraft_core::SnapshotSink;
    let dir = TempDir::new("stream");
    let opts = WalOptions::default().with_preallocate(false);
    let mut wal = Wal::open_with(dir.path(), opts.clone()).unwrap();
    let lsn = wal.append(entries(1, 100, 1, 16)).unwrap();
    wal.sync(lsn).unwrap();
    let meta = SnapshotMeta {
        index: 50,
        term: 1,
        membership: Membership::new(vec![1], vec![]),
        crc32c: 0,
    };
    // 3 MiB in 7-byte pieces: the sink's buffer, not the caller, does the
    // coalescing; a machine emitting record by record is the real client.
    let total = 3 << 20;
    let mut expected = Vec::with_capacity(total);
    let mut sink = wal.snapshot_sink(&meta).unwrap();
    let mut x = 0x1234_5678_9abc_def0u64;
    while expected.len() < total {
        x ^= x.rotate_left(13);
        x ^= x.rotate_right(7);
        x ^= x.rotate_left(17);
        let piece = [
            (x & 0xff) as u8,
            ((x >> 8) & 0xff) as u8,
            7,
            13,
            29,
            101,
            255,
        ];
        let n = piece.len().min(total - expected.len());
        sink.write_all(&piece[..n]).unwrap();
        expected.extend_from_slice(&piece[..n]);
    }
    assert_eq!(sink.written(), total as u64);
    let lsn = wal.commit_snapshot_sink(meta.clone(), sink).unwrap();
    let stored = wal.snapshot_meta().unwrap();
    assert_eq!((stored.index, stored.term), (meta.index, meta.term));
    assert_eq!(stored.membership, meta.membership);
    assert_eq!(
        stored.crc32c,
        xraft_core::crc32c::crc32c(&expected),
        "the store stamps the checksum of what it wrote"
    );
    assert_eq!(wal.snapshot_len().unwrap(), total as u64);
    assert_eq!(wal.first_index(), 51, "log compacted logically at once");
    // Readable before the sync: the staging file is the snapshot already.
    let mut buf = vec![0u8; 777];
    for offset in [
        0u64,
        1,
        777,
        total as u64 / 2,
        total as u64 - 778,
        total as u64 - 1,
    ] {
        let n = wal.snapshot_range(offset, &mut buf).unwrap();
        assert_eq!(&buf[..n], &expected[offset as usize..offset as usize + n]);
    }
    assert_eq!(wal.snapshot_range(total as u64, &mut buf).unwrap(), 0);
    assert_eq!(wal.snapshot_range(total as u64 + 10, &mut buf).unwrap(), 0);
    // Past EOF in the middle of a read: short read only at the end.
    let n = wal.snapshot_range(total as u64 - 10, &mut buf).unwrap();
    assert_eq!(n, 10);
    let mut reader = wal.snapshot_reader().unwrap();
    let mut got = Vec::new();
    let mut chunk = vec![0u8; 4096];
    loop {
        let n = reader.read(&mut chunk).unwrap();
        if n == 0 {
            break;
        }
        got.extend_from_slice(&chunk[..n]);
    }
    assert_eq!(got, expected);
    // Durability: the IO thread fsyncs the staging file, renames it, writes
    // the meta. Dropping before that loses the snapshot (old segments are a
    // superset of the log) — that is the existing contract, checked elsewhere.
    wal.sync(lsn).unwrap();
    let snap_dir = dir.path().join("SNAP");
    assert!(snap_dir.join(format!("{:020}.snap", 50)).exists());
    assert!(snap_dir.join(format!("{:020}.meta", 50)).exists());
    assert!(
        !snap_dir.join(format!("{:020}.snap.tmp", 50)).exists(),
        "staging file renamed away"
    );
    assert_eq!(&*wal.snapshot_data().unwrap(), &expected[..]);
    drop(wal);
    // And it is all still there after a reopen, read back from the file.
    let mut wal = Wal::open_with(dir.path(), opts).unwrap();
    assert_eq!(wal.snapshot_len().unwrap(), total as u64);
    let mut reader = wal.snapshot_reader().unwrap();
    let mut got = Vec::new();
    let mut chunk = vec![0u8; 64 << 10];
    loop {
        let n = reader.read(&mut chunk).unwrap();
        if n == 0 {
            break;
        }
        got.extend_from_slice(&chunk[..n]);
    }
    assert_eq!(got, expected);
    let n = wal.snapshot_range(1 << 20, &mut buf).unwrap();
    assert_eq!(&buf[..n], &expected[1 << 20..(1 << 20) + n]);
    // A sink from another store is refused rather than silently written.
    let foreign: Box<dyn SnapshotSink + Send> = Box::new(xraft_core::VecSink::default());
    assert!(wal.commit_snapshot_sink(meta.clone(), foreign).is_err());
    assert!(
        wal.snapshot_len().unwrap() == total as u64,
        "refused commit changed nothing"
    );
}

/// A snapshot file damaged at rest is caught before the state machine sees it:
/// the restore reader fails at the end of the image, and the whole-buffer read
/// fails outright. The node halts on either, instead of applying garbage.
#[test]
fn a_corrupt_snapshot_file_is_detected_on_read() {
    use xraft_core::Error;
    let dir = TempDir::new("snap-corrupt");
    let opts = WalOptions::default().with_preallocate(false);
    let payload: Vec<u8> = (0..(1 << 20)).map(|i| (i % 251) as u8).collect();
    let meta = SnapshotMeta {
        index: 50,
        term: 1,
        membership: Membership::new(vec![1], vec![]),
        crc32c: 0,
    };
    {
        let mut wal = Wal::open_with(dir.path(), opts.clone()).unwrap();
        let lsn = wal.append(entries(1, 100, 1, 16)).unwrap();
        wal.sync(lsn).unwrap();
        let lsn = wal.install_snapshot(meta, &payload).unwrap();
        wal.sync(lsn).unwrap();
    }
    // Flip one bit in the middle of the committed image, as a bad sector would.
    let snap = dir.path().join("SNAP").join(format!("{:020}.snap", 50));
    let mut bytes = fs::read(&snap).unwrap();
    let mid = bytes.len() / 2;
    bytes[mid] ^= 0x01;
    fs::write(&snap, &bytes).unwrap();

    let mut wal = Wal::open_with(dir.path(), opts).unwrap();
    assert_eq!(wal.snapshot_len().unwrap(), payload.len() as u64);
    assert!(
        matches!(wal.snapshot_data(), Err(Error::ChecksumMismatch)),
        "the whole-buffer read refuses a damaged image"
    );
    // The streaming restore hands out bytes and only fails at the end — which
    // is still before the applier acknowledges the restore.
    let mut reader = wal.snapshot_reader().unwrap();
    let mut chunk = vec![0u8; 64 << 10];
    let mut outcome = Ok(());
    loop {
        match reader.read(&mut chunk) {
            Ok(0) => break,
            Ok(_) => {}
            Err(e) => {
                outcome = Err(e);
                break;
            }
        }
    }
    assert!(
        matches!(outcome, Err(Error::ChecksumMismatch)),
        "the restore reader refuses a damaged image: {outcome:?}"
    );
    // The log itself is untouched: only the snapshot is bad.
    assert_eq!(wal.first_index(), 51);
    assert_eq!(latest(&mut wal), 100);
}

/// A staging file left by a crash is not a snapshot: reopening discards it,
/// and nothing is restored from it.
#[test]
fn staging_left_by_a_crash_is_discarded() {
    let dir = TempDir::new("staging");
    let mut wal = Wal::open(dir.path()).unwrap();
    let lsn = wal.append(entries(1, 10, 1, 8)).unwrap();
    wal.sync(lsn).unwrap();
    drop(wal);
    let snap_dir = dir.path().join("SNAP");
    fs::write(
        snap_dir.join(format!("{:020}.snap.tmp", 5)),
        b"half a snapshot",
    )
    .unwrap();
    fs::write(snap_dir.join(format!("{:020}.tmp", 5)), b"half a meta").unwrap();
    let mut wal = Wal::open(dir.path()).unwrap();
    assert!(wal.snapshot_meta().is_none());
    assert_eq!(wal.snapshot_len().unwrap(), 0);
    assert!(wal.snapshot_reader().is_err());
    assert!(!snap_dir.join(format!("{:020}.snap.tmp", 5)).exists());
    assert!(!snap_dir.join(format!("{:020}.tmp", 5)).exists());
    assert_eq!(latest(&mut wal), 10);
}
