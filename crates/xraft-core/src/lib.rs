//! XRaft core: a deterministic Raft state machine.
//!
//! Design rules:
//! - All decisions are pure functions of (state, input). Time only advances via
//!   [`RaftNode::tick`], so the whole cluster is reproducible under a seeded simulator.
//! - Hard state (term / vote) and log entries are persisted through [`LogStore`]
//!   *before* any message that depends on them leaves the node.
//! - Committed entries are applied to the embedded [`StateMachine`] inside
//!   [`RaftNode::ready`]; the caller only observes what was applied.
#![forbid(unsafe_code)]

pub mod backoff;
pub mod config;
pub mod crc32c;
pub mod error;
pub mod fast;
pub mod log_cache;
pub mod membership;
pub mod message;
pub mod node;
pub mod rng;
pub mod state_machine;
pub mod storage;
pub mod transport;
pub mod wire;

pub use backoff::Backoff;
pub use config::Config;
pub use error::{Error, Result};
pub use fast::{CommandId, FastRecord, Sessions};
pub use log_cache::LogCache;
pub use membership::{ConfChange, MemberRole, Membership};
pub use message::{Command, Entry, EntryType, Message, ReadState};
pub use node::{ApplyOp, RaftNode, ReadPath, Ready, Role};
pub use rng::Rng;
pub use state_machine::{MigrationForward, StateMachine};
pub use storage::{
    HardState, LogStore, Lsn, MemLogStore, SliceReader, SnapshotMeta, SnapshotReader, SnapshotSink,
    StoreStats, StoreStatsSnapshot, SyncBatch, VecSink, STORE_OPS, STORE_PARTS,
};
pub use transport::{NullTransport, SendStatus, Transport};
pub use wire::{FrameDecoder, Wire};

/// Generic default capacity (4096): the pre-allocation bound for decoded
/// lists and the transport's outbox size. Not a protocol bound — wire-format
/// limits are derived from [`crate::wire`]'s frame cap — just the size at
/// which "reasonably large" stops growing.
pub const DEFAULT_CAPACITY: usize = 4096;
