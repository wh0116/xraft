//! `MemLogStore`, bare and behind `LogCache`, against the shared `LogStore`
//! conformance suite (see `xraft_testkit::conformance`).
use std::path::Path;

use xraft_core::{LogCache, MemLogStore};
use xraft_testkit::conformance;

#[test]
fn mem_log_store_conforms() {
    conformance::run(|_: &Path| MemLogStore::new(), |_, s| s.durable_view());
}

#[test]
fn log_cache_over_mem_log_store_conforms() {
    conformance::run(
        |_: &Path| LogCache::new(MemLogStore::new(), 256, 1 << 20),
        |_, s| LogCache::new(s.inner().durable_view(), 256, 1 << 20),
    );
}
