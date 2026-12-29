//! WAL micro-benchmark. Run with:
//!
//! ```text
//! cargo run --release -p xraft-wal --example wal_bench
//! ```
//!
//! Measures, on the local disk of whoever runs it:
//! 1. CRC32C throughput (the per-byte cost floor of the write path),
//! 2. append-only encode cost (no syscalls),
//! 3. fsync-per-write vs group commit at several batch sizes,
//! 4. recovery time for a multi-segment log,
//! 5. random `term(index)` lookups through the sparse index.

use std::fs;
use std::path::PathBuf;
use std::time::{Duration, Instant};

use xraft_core::{Entry, LogStore};
use xraft_wal::{Wal, WalOptions};

struct TempDir(PathBuf);

impl TempDir {
    fn new(tag: &str) -> Self {
        let p = std::env::temp_dir().join(format!("xraft-bench-{tag}-{}", std::process::id()));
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

fn entry(i: u64, size: usize) -> Entry {
    Entry::normal(i, 1, vec![i as u8; size])
}

fn rate(n: u64, d: Duration) -> f64 {
    n as f64 / d.as_secs_f64()
}

fn report(label: &str, n: u64, bytes: u64, d: Duration) {
    println!(
        "{:<44} {:>9.0} ops/s  {:>8.1} MB/s  {:>8.2} µs/op  (n={n}, {:.2} s)",
        label,
        rate(n, d),
        bytes as f64 / d.as_secs_f64() / 1e6,
        d.as_secs_f64() * 1e6 / n as f64,
        d.as_secs_f64()
    );
}

fn open(dir: &TempDir, segment_size: u64) -> Wal {
    Wal::open_with(
        dir.path(),
        WalOptions::default()
            .with_segment_size(segment_size)
            .with_preallocate(true),
    )
    .unwrap()
}

fn main() {
    let entry_size = 256usize;
    let total = 20_000u64;
    let bytes = total * (entry_size + 40) as u64;

    println!("--- CRC32C ---");
    let blob = vec![0x5a; 64 * 1024 * 1024];
    let mut sink = 0u32;
    let t = Instant::now();
    let rounds = 8;
    for _ in 0..rounds {
        sink ^= xraft_wal::crc32c::crc32c(&blob);
    }
    let d = t.elapsed();
    println!(
        "{:<44} {:>8.1} MB/s  (checksum {sink:#x})",
        "crc32c, 64 MiB buffer",
        blob.len() as f64 * rounds as f64 / d.as_secs_f64() / 1e6
    );

    println!("\n--- encode only (buffered, no syscall) ---");
    let dir = TempDir::new("encode");
    let mut wal = open(&dir, 64 * 1024 * 1024);
    let t = Instant::now();
    for i in 1..=total {
        wal.append(vec![entry(i, entry_size)]).unwrap();
    }
    let d = t.elapsed();
    report("append 256 B entries, no sync", total, bytes, d);
    drop(wal);

    println!("\n--- durability: fsync-per-write vs group commit ---");
    let n_sync = 2_000u64;
    let dir = TempDir::new("sync1");
    let mut wal = open(&dir, 64 * 1024 * 1024);
    let t = Instant::now();
    for i in 1..=n_sync {
        let lsn = wal.append(vec![entry(i, entry_size)]).unwrap();
        wal.sync(lsn).unwrap();
    }
    let d = t.elapsed();
    report("fsync per write (1 entry / fsync)", n_sync, n_sync * 296, d);
    drop(wal);

    for batch in [10u64, 100, 1000] {
        let dir = TempDir::new(&format!("sync{batch}"));
        let mut wal = open(&dir, 64 * 1024 * 1024);
        let mut i = 1u64;
        let t = Instant::now();
        while i <= total {
            let end = (i + batch).min(total + 1);
            let entries: Vec<Entry> = (i..end).map(|k| entry(k, entry_size)).collect();
            let lsn = wal.append(entries).unwrap();
            wal.sync(lsn).unwrap();
            i = end;
        }
        let d = t.elapsed();
        report(
            &format!("group commit, {batch} entries / fsync"),
            total,
            bytes,
            d,
        );
        drop(wal);
    }

    println!("\n--- recovery ---");
    let dir = TempDir::new("recover");
    {
        let mut wal = open(&dir, 4 * 1024 * 1024);
        for i in 1..=200_000u64 {
            let lsn = wal.append(vec![entry(i, 128)]).unwrap();
            if i % 500 == 0 {
                wal.sync(lsn).unwrap();
            }
        }
        println!("segments on disk: {}", wal.segment_count());
    }
    let t = Instant::now();
    let mut wal = open(&dir, 4 * 1024 * 1024);
    let d = t.elapsed();
    let last = wal.last_index().unwrap();
    println!(
        "{:<44} {:>8.0} ms  ({:.1} M entries/s, last index {last})",
        "recover 200k entries, 128 B each",
        d.as_secs_f64() * 1e3,
        last as f64 / d.as_secs_f64() / 1e6
    );

    println!("\n--- random reads via sparse index ---");
    let mut rng = xraft_core::Rng::new(7);
    let lookups = 20_000u64;
    let mut sink = 0u64;
    let t = Instant::now();
    for _ in 0..lookups {
        let idx = rng.gen_range(1, last as usize + 1) as u64;
        sink += wal.term(idx).unwrap().unwrap_or(0);
    }
    let d = t.elapsed();
    report("term(index), random over 200k", lookups, 0, d);
    let _ = sink;

    let t = Instant::now();
    let mut n = 0usize;
    for start in (1..=last).step_by(1000) {
        n += wal
            .entries(start, (start + 1000).min(last + 1), 1000)
            .unwrap()
            .len();
    }
    let d = t.elapsed();
    report("entries(), sequential 1000-chunks", n as u64, bytes, d);
}
