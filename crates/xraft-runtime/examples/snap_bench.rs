//! Snapshot benchmark (Step 7): what streaming a state machine image
//! through the store buys over the whole-buffer path, on a file-backed
//! `Wal`, for an image of a few hundred MiB.
//!
//! ```text
//! cargo run --release -p xraft-runtime --example snap_bench -- [image_mib] [chunk_kib]
//! ```
//!
//! Reports, for the same image:
//! 1. write — `snapshot()` + `install_snapshot(data)` (whole buffer, fsync'd)
//!    vs `snapshot_to(sink)` + `commit_snapshot_sink` (streamed, fsync'd),
//! 2. restore — `snapshot_data()` + `restore(bytes)` vs
//!    `snapshot_reader()` + `restore_from(reader)`,
//! 3. the leader's serving path: `snapshot_range` in `chunk_kib` pieces,
//! 4. the largest single buffer the streaming encoder ever hands to a sink
//!    (the whole-buffer path hands the entire image, twice).
#![forbid(unsafe_code)]

use std::fs;
use std::path::PathBuf;
use std::time::{Duration, Instant};

use xraft_core::fast::CommandId;
use xraft_core::{Entry, LogStore, Membership, Sessions, SnapshotMeta, SnapshotSink, StateMachine};
use xraft_kv::{KvOp, KvStateMachine};
use xraft_wal::{Wal, WalOptions};

struct TempDir(PathBuf);

impl TempDir {
    fn new(tag: &str) -> Self {
        let base = std::env::var("XRAFT_TEST_DIR")
            .map(PathBuf::from)
            .unwrap_or_else(|_| std::env::temp_dir());
        let p = base.join(format!("xraft-snapbench-{tag}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&p);
        fs::create_dir_all(&p).unwrap();
        TempDir(p)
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

fn arg(n: usize, default: u64) -> u64 {
    std::env::args()
        .nth(n)
        .and_then(|s| s.parse().ok())
        .unwrap_or(default)
}

fn mib(bytes: u64, d: Duration) -> f64 {
    bytes as f64 / d.as_secs_f64() / (1024.0 * 1024.0)
}

/// Reports throughput since `t`.
fn line(label: &str, bytes: u64, t: Instant, note: &str) {
    let d = t.elapsed();
    println!(
        "{:<40} {:>9.1} MB/s  {:>8.1} ms  {note}",
        label,
        mib(bytes, d),
        d.as_secs_f64() * 1e3
    );
}

/// Discards bytes, remembers the largest buffer it was handed.
struct MaxChunkSink {
    total: u64,
    max: usize,
}

impl SnapshotSink for MaxChunkSink {
    fn write_all(&mut self, buf: &[u8]) -> xraft_core::Result<()> {
        self.total += buf.len() as u64;
        self.max = self.max.max(buf.len());
        Ok(())
    }
    fn written(&self) -> u64 {
        self.total
    }
    fn as_any_mut(&mut self) -> &mut dyn std::any::Any {
        self
    }
}

fn build(keys: u64, value: &str) -> (KvStateMachine, Sessions) {
    let mut sm = KvStateMachine::new();
    for i in 1..=keys {
        let op = KvOp::put(format!("k{i}"), value);
        sm.apply(i, &Entry::normal(i, 1, op)).unwrap();
    }
    let mut sessions = Sessions::default();
    for c in 1..=1000u64 {
        for s in 1..=50u64 {
            sessions.apply(CommandId { client: c, seq: s });
        }
    }
    (sm, sessions)
}

fn open(dir: &TempDir) -> Wal {
    Wal::open_with(dir.path(), WalOptions::default()).unwrap()
}

fn main() {
    let image_mib = arg(1, 256);
    let chunk_kib = arg(2, 64);
    let value = "v".repeat(4096);
    let keys = image_mib * 256; // 4 KiB values
    let image = keys * 4096;

    println!("--- build {image_mib} MiB KV image ({keys} keys × 4 KiB) ---");
    let t = Instant::now();
    let (sm, sessions) = build(keys, &value);
    println!("built in {:.2} s", t.elapsed().as_secs_f64());

    let meta = SnapshotMeta {
        index: keys,
        term: 1,
        membership: Membership::new(vec![1, 2, 3], vec![]),
        crc32c: 0,
    };

    println!("\n--- encode only (no IO): largest buffer handed to the sink ---");
    let mut sink = MaxChunkSink { total: 0, max: 0 };
    let t = Instant::now();
    sessions
        .write_snapshot_to(&mut sink, |w| sm.snapshot_to(w))
        .unwrap();
    line("streaming encode (snapshot_to)", sink.total, t, "");
    println!(
        "{:<40} {:.1} KiB",
        "largest buffer handed to the sink",
        sink.max as f64 / 1024.0
    );
    let t = Instant::now();
    let raw = sm.snapshot();
    let whole = sessions.wrap_snapshot(&raw);
    line("whole-buffer encode (snapshot)", whole.len() as u64, t, "");
    println!(
        "{:<40} 2 × {:.1} MiB (snapshot + wrapped copy)",
        "image bytes resident at the peak",
        raw.len() as f64 / (1024.0 * 1024.0)
    );
    assert_eq!(sink.total, whole.len() as u64, "same bytes either way");
    drop((raw, whole));

    println!("\n--- write to a file-backed store, fsync'd ---");
    {
        let dir = TempDir::new("whole");
        let mut wal = open(&dir);
        let t = Instant::now();
        let data = sessions.wrap_snapshot(&sm.snapshot());
        let lsn = wal.install_snapshot(meta.clone(), &data).unwrap();
        wal.sync(lsn).unwrap();
        line("whole-buffer install + fsync", data.len() as u64, t, "");
    }

    let dir = TempDir::new("stream");
    let on_disk;
    {
        let mut wal = open(&dir);
        let t = Instant::now();
        let mut sink = wal.snapshot_sink(&meta).unwrap();
        sessions
            .write_snapshot_to(sink.as_mut(), |w| sm.snapshot_to(w))
            .unwrap();
        let lsn = wal.commit_snapshot_sink(meta, sink).unwrap();
        wal.sync(lsn).unwrap();
        line("streaming commit + fsync", image, t, "");
        on_disk = wal.snapshot_len().unwrap();
    }
    println!(
        "{:<40} {:.1} MiB",
        "snapshot on disk",
        on_disk as f64 / (1024.0 * 1024.0)
    );
    // The restores below build the image again from the file; the source
    // machine would only compete with them for memory.
    let n_sessions = sessions.len();
    drop((sm, sessions));

    println!("\n--- restore from the file-backed store ---");
    let wal = open(&dir);
    let t = Instant::now();
    let data = wal.snapshot_data().unwrap();
    let (s, bytes) = Sessions::unwrap_snapshot(&data);
    let mut sm1 = KvStateMachine::new();
    sm1.restore(bytes);
    line(
        "whole-buffer snapshot_data + restore",
        data.len() as u64,
        t,
        "",
    );
    assert_eq!(sm1.len(), keys as usize);
    assert_eq!(s.len(), n_sessions);
    drop((data, sm1));

    let t = Instant::now();
    let (s, mut r) = Sessions::read_snapshot_prefix(wal.snapshot_reader().unwrap()).unwrap();
    let mut sm2 = KvStateMachine::new();
    sm2.restore_from(r.as_mut()).unwrap();
    line("streaming snapshot_reader + restore_from", image, t, "");
    assert_eq!(sm2.len(), keys as usize);
    assert_eq!(s.len(), n_sessions);
    assert_eq!(sm2.get("k1").as_deref(), Some(value.as_str()));
    drop(sm2);

    println!("\n--- leader serving path: snapshot_range in {chunk_kib} KiB pieces ---");
    let mut buf = vec![0u8; (chunk_kib as usize) << 10];
    let mut off = 0u64;
    let mut chunks = 0u64;
    let t = Instant::now();
    while off < on_disk {
        let n = wal.snapshot_range(off, &mut buf).unwrap();
        assert!(n > 0);
        off += n as u64;
        chunks += 1;
    }
    line(
        "snapshot_range, sequential chunks",
        on_disk,
        t,
        &format!("({chunks} chunks)"),
    );
    let t = Instant::now();
    let mut hits = 0u64;
    for i in 0..chunks {
        let _ = wal.snapshot_range((i * buf.len() as u64) % on_disk, &mut buf[..256]);
        hits += 1;
    }
    line(
        "snapshot_range, random 256 B probes",
        hits * 256,
        t,
        &format!("({hits} probes)"),
    );
}
