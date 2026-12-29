//! The file WAL, bare and behind `LogCache`, against the shared `LogStore`
//! conformance suite (see `xraft_testkit::conformance`). Small segments so a
//! hundred entries already span several and compaction really drops some.
use std::path::Path;

use xraft_core::LogCache;
use xraft_testkit::conformance;
use xraft_wal::{SharedDomain, SharedOptions, SharedWal, Wal, WalOptions};

fn wal(dir: &Path) -> Wal {
    Wal::open_with(dir, WalOptions::default().with_segment_size(4096)).unwrap()
}

#[test]
fn wal_conforms() {
    conformance::run(wal, |dir, s| {
        drop(s);
        wal(dir)
    });
}

#[test]
fn log_cache_over_wal_conforms() {
    conformance::run(
        |dir: &Path| LogCache::new(wal(dir), 256, 1 << 20),
        |dir, s| {
            drop(s);
            LogCache::new(wal(dir), 256, 1 << 20)
        },
    );
}

fn shared(dir: &Path) -> SharedWal {
    SharedDomain::open_with(
        dir,
        SharedOptions {
            segment_size: 4096,
            preallocate: true,
        },
    )
    .unwrap()
    .group(1)
}

/// The shared durability domain against the *same* suite, with no relaxed
/// expectations: it is a `LogStore`, so every clause the per-group WAL satisfies
/// it must satisfy too.
#[test]
fn shared_wal_conforms() {
    conformance::run(shared, |dir, s| {
        drop(s);
        shared(dir)
    });
}

#[test]
fn log_cache_over_shared_wal_conforms() {
    conformance::run(
        |dir: &Path| LogCache::new(shared(dir), 256, 1 << 20),
        |dir, s| {
            drop(s);
            LogCache::new(shared(dir), 256, 1 << 20)
        },
    );
}
