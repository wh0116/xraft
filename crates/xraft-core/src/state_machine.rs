use std::any::Any;

use crate::error::Result;
use crate::message::Entry;
use crate::storage::{SnapshotReader, SnapshotSink};

/// A range-migration forward (§50): after applying an entry whose key belongs
/// to a range being migrated to `target`, the runtime forwards `op` to the
/// target group. The source group id and the apply index travel with it so the
/// target can deduplicate (exactly once, even for non-idempotent ops).
#[derive(Debug, Clone)]
pub struct MigrationForward {
    pub target: u64,
    pub op: Vec<u8>,
}

/// Replicated state machine. XRaft owns ordering and exactly-once application
/// per index per process lifetime; the implementation owns the semantics.
///
/// `apply` must be deterministic: given the same sequence of entries, every
/// replica must produce the same state, otherwise replicas diverge silently.
pub trait StateMachine: Send + 'static {
    /// Apply a committed entry. `Noop` entries are filtered out by the core and
    /// never reach this method.
    fn apply(&mut self, index: u64, entry: &Entry) -> Result<()>;
    /// Serialize the current state for a snapshot.
    fn snapshot(&self) -> Vec<u8>;
    /// Replace the state with a snapshot produced by `snapshot`.
    fn restore(&mut self, snapshot: &[u8]);
    /// This machine as [`Any`], so a host that holds many heterogeneous groups
    /// as `dyn StateMachine` can still read one as its concrete type
    /// (`self` is the whole implementation).
    fn as_any(&self) -> &dyn Any;

    /// Serialize the state into `w` piece by piece (Step 7): the applier hands
    /// the sink over while the state machine is serializing, so a large state
    /// never exists twice in memory. The default writes the whole
    /// [`StateMachine::snapshot`] buffer at once, which is exactly the
    /// pre-streaming behaviour for machines that have not adopted it.
    fn snapshot_to(&self, w: &mut dyn SnapshotSink) -> Result<()> {
        w.write_all(&self.snapshot())
    }

    /// Restore from `r` piece by piece. The default reads the whole snapshot
    /// into memory and calls [`StateMachine::restore`].
    fn restore_from(&mut self, r: &mut dyn SnapshotReader) -> Result<()> {
        let mut data = Vec::new();
        let mut buf = [0u8; 64 << 10];
        loop {
            let n = r.read(&mut buf)?;
            if n == 0 {
                break;
            }
            data.extend_from_slice(&buf[..n]);
        }
        self.restore(&data);
        Ok(())
    }

    /// Range-migration hook (§50). After `apply`, if this entry produces
    /// range-migration forwards, return them in order: the target group and
    /// the **full command payload** to propose there. `source` is this group's
    /// id and `index` the apply index; the machine tags each forward with them
    /// so the target can deduplicate (exactly once). One entry may fan out to
    /// several forwards (a fence-repair record re-emits a whole range); they
    /// travel the source's log order, which is what makes a repair and ordinary
    /// forwards converge. The runtime proposes each `op` to `target` without
    /// interpreting it. Default: no migration.
    fn migration_forward(&self, source: u64, index: u64, entry: &Entry) -> Vec<MigrationForward> {
        let _ = (source, index, entry);
        Vec::new()
    }

    /// Number of exactly-once dedup marks this machine retains (§50.16 memory
    /// monitoring). A machine that deduplicates forwarded commands reports its
    /// dedup-table size so a host can watch it grow and decide when thorough GC
    /// is warranted; the default is 0 (no dedup table). Read off the hot path.
    fn dedup_entries(&self) -> u64 {
        0
    }
}

/// A boxed machine is a machine: a host that hosts heterogeneous groups owns
/// them as `Box<dyn StateMachine>`. `as_any` reaches through the box, so a
/// downcast sees the implementation, not the box; the streaming methods are
/// forwarded for the same reason — the defaults would buffer the whole state.
impl<T: StateMachine + ?Sized> StateMachine for Box<T> {
    fn apply(&mut self, index: u64, entry: &Entry) -> Result<()> {
        (**self).apply(index, entry)
    }

    fn snapshot(&self) -> Vec<u8> {
        (**self).snapshot()
    }

    fn restore(&mut self, snapshot: &[u8]) {
        (**self).restore(snapshot)
    }

    fn as_any(&self) -> &dyn Any {
        (**self).as_any()
    }

    fn snapshot_to(&self, w: &mut dyn SnapshotSink) -> Result<()> {
        (**self).snapshot_to(w)
    }

    fn restore_from(&mut self, r: &mut dyn SnapshotReader) -> Result<()> {
        (**self).restore_from(r)
    }

    fn migration_forward(&self, source: u64, index: u64, entry: &Entry) -> Vec<MigrationForward> {
        (**self).migration_forward(source, index, entry)
    }

    fn dedup_entries(&self) -> u64 {
        (**self).dedup_entries()
    }
}
