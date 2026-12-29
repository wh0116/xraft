//! Storage-aware sizing of the fsync pool.
//!
//! `ServerConfig::fsync_threads = 0` means "size to the host". CPU count alone
//! is the wrong signal: the right `F` depends on how the *storage* scales with
//! concurrent flushes (§24.3 measured NTFS scaling from 1.7k/s on one thread to
//! 7.8k/s on sixteen, while ext4-style journal merging saturates at one or two).
//! A short startup probe measures that scaling on the actual data directory and
//! picks the knee — the smallest thread count whose aggregate fsync rate is
//! within 90% of the best observed. Bounded: a handful of fsyncs per thread,
//! milliseconds total. The result is cached process-wide (the storage is a
//! host property, not a per-`Server` one).
#![forbid(unsafe_code)]

use std::fs::OpenOptions;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::OnceLock;
use std::time::Instant;

/// fsyncs per thread per candidate. Enough to average out a single slow flush,
/// few enough that the whole probe stays in the millisecond range.
const PER_THREAD: usize = 12;
/// Thread counts tried, ascending. The knee is read off this curve.
const CANDIDATES: [usize; 4] = [1, 2, 4, 8];
/// A candidate within this fraction of the best rate is "as good"; the smallest
/// such candidate wins, so we never pay for threads that do not help.
const KNEE: f64 = 0.90;

/// Measure concurrent-fsync scaling on `dir`'s storage and return the knee
/// thread count, clamped to `[1, 16]`. `None` if the directory is not writable
/// (the caller falls back to CPU-based sizing).
pub fn probe(dir: &Path) -> Option<usize> {
    let mut best = 0f64;
    let mut curve = Vec::new();
    for &t in &CANDIDATES {
        let rate = measure(dir, t)?;
        curve.push((t, rate));
        if rate > best {
            best = rate;
        }
    }
    for (t, rate) in curve {
        if rate >= KNEE * best {
            return Some(t.clamp(1, 16));
        }
    }
    Some(1)
}

/// Aggregate fsync rate (fsyncs/s) of `threads` threads, each flushing its own
/// file `PER_THREAD` times. Per-thread files measure the device's concurrent
/// flush scaling, not contention on one inode.
fn measure(dir: &Path, threads: usize) -> Option<f64> {
    let start = Instant::now();
    let mut handles = Vec::with_capacity(threads);
    for i in 0..threads {
        let path = dir.join(format!(".xraft-fsync-probe-{}-{i}", std::process::id()));
        handles.push(std::thread::spawn(move || -> std::io::Result<()> {
            let mut f = OpenOptions::new()
                .create(true)
                .write(true)
                .truncate(true)
                .open(&path)?;
            let buf = [0u8; 4096];
            for _ in 0..PER_THREAD {
                f.write_all(&buf)?;
                f.sync_all()?;
            }
            drop(f);
            let _ = std::fs::remove_file(&path);
            Ok(())
        }));
    }
    let mut ok = true;
    for h in handles {
        match h.join() {
            Ok(Ok(())) => {}
            _ => ok = false,
        }
    }
    if !ok {
        return None;
    }
    let elapsed = start.elapsed().as_secs_f64();
    if elapsed <= 0.0 {
        return None;
    }
    Some((threads * PER_THREAD) as f64 / elapsed)
}

static PROBED: OnceLock<usize> = OnceLock::new();

/// Resolve `fsync_threads = 0` once per process: probe `dir` (or the temp dir),
/// falling back to `cpu_fallback` when the probe cannot run. The first call
/// wins; later calls reuse the cached answer.
pub fn resolve(dir: Option<&Path>, cpu_fallback: usize) -> usize {
    *PROBED.get_or_init(|| {
        let d = dir.map(PathBuf::from).unwrap_or_else(std::env::temp_dir);
        probe(&d).unwrap_or(cpu_fallback)
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The probe returns a sane, bounded thread count on a writable directory.
    #[test]
    fn probe_picks_a_bounded_knee() {
        let dir = std::env::temp_dir();
        let n = probe(&dir).expect("temp dir is writable");
        assert!((1..=16).contains(&n), "knee out of range: {n}");
        // The curve is monotone-ish in aggregate rate; the knee never exceeds
        // the largest candidate.
        assert!(n <= 8, "knee beyond candidates: {n}");
    }

    /// An unwritable directory yields `None`, so the caller falls back.
    #[test]
    fn an_unwritable_dir_falls_back() {
        // A path under a file cannot be a directory: create a file, then ask to
        // probe a child of it.
        let base = std::env::temp_dir().join(format!(".xraft-probe-block-{}", std::process::id()));
        std::fs::write(&base, b"x").unwrap();
        let bad = base.join("child");
        assert!(probe(&bad).is_none());
        let _ = std::fs::remove_file(&base);
    }

    /// `resolve` caches: a second call with a different fallback still returns
    /// the first answer (the storage is a host property).
    #[test]
    fn resolve_is_cached_process_wide() {
        let a = resolve(Some(&std::env::temp_dir()), 3);
        let b = resolve(None, 11);
        assert_eq!(a, b, "the first probe wins");
        assert!((1..=16).contains(&a));
    }
}
