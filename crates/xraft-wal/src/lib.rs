//! File-backed [`LogStore`] for XRaft: segmented WAL with CRC32C framing,
//! group commit, cross-segment truncation and snapshot compaction.
#![forbid(unsafe_code)]

pub mod format;
pub mod segment;
mod shared;
mod wal;

pub use shared::{SharedDomain, SharedOptions, SharedWal};
pub use wal::{Wal, WalOptions};
/// CRC32C lives in core so the wire codec and the WAL share one implementation.
pub use xraft_core::crc32c;
pub use xraft_core::{Entry, HardState, LogStore, Lsn, SnapshotMeta};

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn crc_self_check() {
        assert_eq!(crc32c::crc32c(b"123456789"), 0xE306_9283);
    }
}
