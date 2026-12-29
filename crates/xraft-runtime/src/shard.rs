//! Shard mapping as an ordinary Raft group: a [`ShardTable`] — "key range →
//! group" with a monotonic version — is the state machine of a *metadata*
//! group, replicated like any other data group, and every client routes
//! through a [`ShardRouter`], a local copy of the table refreshed with a
//! linearizable read of that group.
//!
//! ```text
//!            ┌──────────────────────── Server ────────────────────────┐
//!            │  group 0 (metadata)  group 1   group 2   group 3  ...  │
//!  key ──▶   │  ShardTable          data      data      data         │
//!  router    │  []→1  "m"→2  "z"→3                                 │
//!            └────────────────────────────────────────────────────────┘
//! ```
//!
//! Reusing consensus, follower reads, snapshots and recovery means the
//! mapping needs no protocol of its own; what it does not do is split or
//! merge ranges on its own or move them to balance load — a controller
//! proposes [`ShardOp`]s to the metadata group for that, exactly like a
//! client proposes to a data group.
#![forbid(unsafe_code)]

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant};

use xraft_core::{Entry, EntryType, Error, Result, StateMachine};

use crate::server::GroupHandle;

/// A change to the shard table, proposed to the metadata group as a command.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ShardOp {
    /// The range starting at `start` belongs to `group`. A `start` that is
    /// not yet a boundary splits the range containing it: the part from
    /// `start` onwards moves to `group`. An existing boundary keeps its
    /// extent and changes hands.
    Assign { start: Vec<u8>, group: u64 },
    /// The range starting at `start` joins its predecessor and takes on the
    /// predecessor's group. A `start` that is not a boundary (already merged)
    /// is a no-op; the root range `[]` cannot be merged.
    Merge { start: Vec<u8> },
}

impl ShardOp {
    pub fn encode(&self) -> Vec<u8> {
        let mut buf = Vec::new();
        match self {
            ShardOp::Assign { start, group } => {
                buf.push(1);
                put_bytes(&mut buf, start);
                buf.extend_from_slice(&group.to_le_bytes());
            }
            ShardOp::Merge { start } => {
                buf.push(2);
                put_bytes(&mut buf, start);
            }
        }
        buf
    }

    pub fn decode(buf: &[u8]) -> Option<ShardOp> {
        let tag = *buf.first()?;
        let mut p = 1usize;
        match tag {
            1 => {
                let start = read_bytes(buf, &mut p)?;
                let group = u64::from_le_bytes(buf.get(p..p + 8)?.try_into().ok()?);
                if p + 8 != buf.len() {
                    return None;
                }
                Some(ShardOp::Assign { start, group })
            }
            2 => {
                let start = read_bytes(buf, &mut p)?;
                if p != buf.len() {
                    return None;
                }
                Some(ShardOp::Merge { start })
            }
            _ => None,
        }
    }
}

fn put_bytes(out: &mut Vec<u8>, b: &[u8]) {
    out.extend_from_slice(&(b.len() as u32).to_le_bytes());
    out.extend_from_slice(b);
}

fn read_bytes(buf: &[u8], p: &mut usize) -> Option<Vec<u8>> {
    let n = u32::from_le_bytes(buf.get(*p..*p + 4)?.try_into().ok()?) as usize;
    *p += 4;
    let b = buf.get(*p..*p + n)?.to_vec();
    *p += n;
    Some(b)
}

/// "Which group owns a key" — the state machine of the metadata group.
///
/// Boundaries are sorted start keys; a boundary owns every key from its start
/// up to (not including) the next boundary. The root boundary `[]` always
/// exists and owns everything not covered by a later boundary. Every applied
/// change bumps `version`, so a client can tell whether two views of the
/// table are the same.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ShardTable {
    boundaries: BTreeMap<Vec<u8>, u64>,
    version: u64,
}

impl ShardTable {
    /// A table with one range, the whole key space, on `group`.
    pub fn new(group: u64) -> Self {
        ShardTable {
            boundaries: BTreeMap::from([(Vec::new(), group)]),
            version: 0,
        }
    }

    pub fn version(&self) -> u64 {
        self.version
    }

    /// The group that owns `key`.
    pub fn group_of(&self, key: &[u8]) -> u64 {
        use std::ops::Bound;
        self.boundaries
            .range::<[u8], _>((Bound::Unbounded, Bound::Included(key)))
            .next_back()
            .map(|(_, g)| *g)
            .unwrap_or(0)
    }

    /// Boundaries as `(start, group)` in key order.
    pub fn ranges(&self) -> Vec<(Vec<u8>, u64)> {
        self.boundaries
            .iter()
            .map(|(k, g)| (k.clone(), *g))
            .collect()
    }

    /// The distinct groups that own at least one range, ascending.
    pub fn groups(&self) -> Vec<u64> {
        let mut gs: Vec<u64> = self.boundaries.values().copied().collect();
        gs.sort_unstable();
        gs.dedup();
        gs
    }

    /// Whether `op` can be applied to this table — the check a controller
    /// runs against its view before proposing, so a doomed command never
    /// reaches the log (an invalid command, once committed, halts the group).
    pub fn validate(&self, op: &ShardOp) -> Result<()> {
        match op {
            ShardOp::Assign { .. } => Ok(()),
            ShardOp::Merge { start } => {
                if start.is_empty() {
                    Err(Error::InvalidConfig(
                        "cannot merge the root range (start key is empty)".into(),
                    ))
                } else {
                    Ok(())
                }
            }
        }
    }

    fn apply_op(&mut self, op: ShardOp) -> Result<()> {
        match op {
            ShardOp::Assign { start, group } => {
                self.boundaries.insert(start, group);
            }
            ShardOp::Merge { start } => {
                if start.is_empty() {
                    return Err(Error::StateMachine(
                        "merge of the root range refused".into(),
                    ));
                }
                self.boundaries.remove(&start);
            }
        }
        self.version += 1;
        Ok(())
    }

    /// Apply a shard change directly, for a composing state machine (the
    /// multi-tenant [`crate::meta::MetaTable`]) that owns this table per tenant.
    pub fn apply_shard_op(&mut self, op: ShardOp) -> Result<()> {
        self.apply_op(op)
    }
}

impl StateMachine for ShardTable {
    fn apply(&mut self, index: u64, entry: &Entry) -> Result<()> {
        if entry.entry_type != EntryType::Normal {
            return Ok(());
        }
        let op = ShardOp::decode(&entry.data)
            .ok_or_else(|| Error::StateMachine(format!("undecodable shard op at index {index}")))?;
        self.apply_op(op)
    }

    fn snapshot(&self) -> Vec<u8> {
        let mut buf = Vec::new();
        buf.extend_from_slice(&self.version.to_le_bytes());
        buf.extend_from_slice(&(self.boundaries.len() as u32).to_le_bytes());
        for (start, group) in &self.boundaries {
            put_bytes(&mut buf, start);
            buf.extend_from_slice(&group.to_le_bytes());
        }
        buf
    }

    fn restore(&mut self, snapshot: &[u8]) {
        let mut p = 0usize;
        let mut table = ShardTable::default();
        let Some(version) = snapshot.get(p..p + 8) else {
            *self = table;
            return;
        };
        table.version = u64::from_le_bytes(version.try_into().unwrap_or([0; 8]));
        p += 8;
        let Some(n) = snapshot.get(p..p + 4) else {
            *self = table;
            return;
        };
        let n = u32::from_le_bytes(n.try_into().unwrap_or([0; 4])) as usize;
        p += 4;
        for _ in 0..n {
            let Some(start) = read_bytes(snapshot, &mut p) else {
                break;
            };
            let Some(group) = snapshot.get(p..p + 8) else {
                break;
            };
            p += 8;
            table.boundaries.insert(
                start,
                u64::from_le_bytes(group.try_into().unwrap_or([0; 8])),
            );
        }
        if table.boundaries.is_empty() {
            // A snapshot without a root boundary covers no key; make it whole.
            table.boundaries.insert(Vec::new(), 0);
        }
        *self = table;
    }

    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}

/// A client's view of the shard table: a local copy served by [`ShardRouter::route`]
/// without IO, replaced by [`ShardRouter::refresh`] with a linearizable read of
/// the metadata group.
///
/// The metadata group is read like any other: on a follower it costs one
/// `ReadIndex` round trip, on the leader a lease check; either way the table
/// returned is at least as new as everything committed before the call.
pub struct ShardRouter {
    meta: GroupHandle,
    table: RwLock<Arc<ShardTable>>,
    refreshed: Mutex<Instant>,
}

impl ShardRouter {
    /// Build the router and fetch the table once, so `route` never answers
    /// from an empty cache.
    pub fn new(meta: GroupHandle) -> Result<Self> {
        let router = ShardRouter {
            meta,
            table: RwLock::new(Arc::new(ShardTable::new(0))),
            refreshed: Mutex::new(Instant::now()),
        };
        router.refresh()?;
        Ok(router)
    }

    /// Linearizable read of the metadata group; replaces the local table and
    /// returns its version.
    pub fn refresh(&self) -> Result<u64> {
        let (table, _) = self.meta.read_as(|sm: &ShardTable| sm.clone())?.wait()?;
        let version = table.version;
        *self.table.write().unwrap() = Arc::new(table);
        *self.refreshed.lock().unwrap() = Instant::now();
        Ok(version)
    }

    /// Refresh only if the local table is older than `max_age`: the periodic
    /// freshness check of a long-lived client, cheap when nothing changed.
    pub fn refresh_if_older_than(&self, max_age: Duration) -> Result<u64> {
        if self.refreshed.lock().unwrap().elapsed() >= max_age {
            self.refresh()
        } else {
            Ok(self.version())
        }
    }

    /// The version of the local table.
    pub fn version(&self) -> u64 {
        self.table.read().unwrap().version
    }

    /// The group that owns `key` according to the local table. No IO.
    pub fn route(&self, key: &[u8]) -> u64 {
        self.table.read().unwrap().group_of(key)
    }

    /// A snapshot of the local table (ranges and version), for diagnostics or
    /// for validating a change before proposing it.
    pub fn table(&self) -> Arc<ShardTable> {
        self.table.read().unwrap().clone()
    }

    /// The metadata group's handle, to propose [`ShardOp`]s to.
    pub fn metadata_group(&self) -> &GroupHandle {
        &self.meta
    }

    /// Propose a change to the metadata group, validated against the local
    /// table first, and return once it has applied. The local table is not
    /// refreshed: call `refresh` (or let `route` miss and retry) to see it.
    pub fn propose(&self, op: ShardOp) -> Result<crate::Proposal> {
        self.table().validate(&op)?;
        self.meta.propose(op.encode())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Server, ServerConfig};
    use std::sync::Arc;
    use xraft_core::{Config, MemLogStore, NullTransport, Transport};

    fn entry(index: u64, op: &ShardOp) -> Entry {
        Entry::normal(index, 1, op.encode())
    }

    #[test]
    fn assign_splits_and_merge_rejoins_ranges() {
        let mut t = ShardTable::new(1);
        assert_eq!(t.group_of(b"anything"), 1);
        assert_eq!(t.version(), 0);
        t.apply(
            1,
            &entry(
                1,
                &ShardOp::Assign {
                    start: b"m".to_vec(),
                    group: 2,
                },
            ),
        )
        .unwrap();
        assert_eq!(t.version(), 1);
        assert_eq!(t.group_of(b"a"), 1);
        assert_eq!(t.group_of(b"m"), 2);
        assert_eq!(t.group_of(b"zz"), 2);
        t.apply(
            2,
            &entry(
                2,
                &ShardOp::Assign {
                    start: b"z".to_vec(),
                    group: 3,
                },
            ),
        )
        .unwrap();
        assert_eq!(t.group_of(b"y"), 2);
        assert_eq!(t.group_of(b"z"), 3);
        assert_eq!(t.ranges().len(), 3);
        assert_eq!(t.groups(), vec![1, 2, 3]);
        // Re-assigning an existing boundary keeps its extent.
        t.apply(
            3,
            &entry(
                3,
                &ShardOp::Assign {
                    start: b"m".to_vec(),
                    group: 7,
                },
            ),
        )
        .unwrap();
        assert_eq!(t.group_of(b"n"), 7);
        assert_eq!(t.group_of(b"z"), 3);
        // Merging hands the range to its predecessor.
        t.apply(
            4,
            &entry(
                4,
                &ShardOp::Merge {
                    start: b"m".to_vec(),
                },
            ),
        )
        .unwrap();
        assert_eq!(t.group_of(b"n"), 1);
        assert_eq!(t.group_of(b"z"), 3);
        assert_eq!(t.version(), 4);
        // Merging a boundary that is gone is idempotent; merging the root is
        // refused — by `validate` before proposing, and by `apply` if forced.
        t.apply(
            5,
            &entry(
                5,
                &ShardOp::Merge {
                    start: b"m".to_vec(),
                },
            ),
        )
        .unwrap();
        assert_eq!(t.version(), 5);
        assert!(t.validate(&ShardOp::Merge { start: Vec::new() }).is_err());
        assert!(t
            .apply(6, &entry(6, &ShardOp::Merge { start: Vec::new() }))
            .is_err());
        // Undecodable commands and non-normal entries.
        assert!(t.apply(7, &Entry::normal(7, 1, vec![9])).is_err());
        t.apply(8, &Entry::noop(8, 1)).unwrap();
        assert_eq!(t.version(), 5);
    }

    #[test]
    fn op_and_snapshot_roundtrip() {
        for op in [
            ShardOp::Assign {
                start: b"k".to_vec(),
                group: u64::MAX,
            },
            ShardOp::Merge { start: Vec::new() },
            ShardOp::Assign {
                start: vec![0xff; 1000],
                group: 0,
            },
        ] {
            assert_eq!(ShardOp::decode(&op.encode()), Some(op));
        }
        assert_eq!(ShardOp::decode(&[]), None);
        assert_eq!(ShardOp::decode(&[1, 0, 0]), None);

        let mut t = ShardTable::new(0);
        for (i, (k, g)) in [(b"a".to_vec(), 1), (b"m".to_vec(), 2), (b"z".to_vec(), 3)]
            .into_iter()
            .enumerate()
        {
            t.apply(
                i as u64 + 1,
                &entry(i as u64 + 1, &ShardOp::Assign { start: k, group: g }),
            )
            .unwrap();
        }
        let mut restored = ShardTable::new(9);
        restored.restore(&t.snapshot());
        assert_eq!(restored, t);
        // A truncated snapshot leaves a whole (if empty) table behind.
        let mut broken = ShardTable::new(9);
        broken.restore(&[1, 2, 3]);
        assert_eq!(broken.group_of(b"x"), 0);
        assert_eq!(broken.version(), 0);
    }

    /// The router over a real (single-node) metadata group: `refresh` is a
    /// linearizable read, `route` a local lookup, and a proposed change shows
    /// up after the next refresh.
    #[test]
    fn router_routes_from_a_refreshed_copy_of_the_metadata_group() {
        let factory: crate::TransportFactory =
            Box::new(|_| Ok(Arc::new(NullTransport) as Arc<dyn Transport>));
        let server = Server::start(
            ServerConfig {
                workers: 1,
                fsync_threads: 1,
                ..Default::default()
            },
            factory,
        )
        .unwrap();
        let meta = server
            .open_group(
                0,
                Config::new(1, vec![1]),
                ShardTable::new(1),
                Box::new(MemLogStore::new()),
                None,
            )
            .unwrap();
        // A single voter elects itself after one election timeout.
        let t = Instant::now();
        while !meta.is_leader() {
            assert!(t.elapsed() < Duration::from_secs(10), "no leader");
            std::thread::sleep(Duration::from_millis(10));
        }
        let router = ShardRouter::new(meta.clone()).unwrap();
        assert_eq!(router.version(), 0);
        assert_eq!(router.route(b"x"), 1);
        // A change proposed through the router applies on the group; the
        // local copy only moves on refresh.
        router
            .propose(ShardOp::Assign {
                start: b"m".to_vec(),
                group: 2,
            })
            .unwrap()
            .wait_timeout(Duration::from_secs(10))
            .unwrap();
        assert_eq!(router.route(b"z"), 1, "stale until refreshed");
        assert_eq!(router.refresh().unwrap(), 1);
        assert_eq!(router.route(b"a"), 1);
        assert_eq!(router.route(b"z"), 2);
        assert_eq!(router.table().groups(), vec![1, 2]);
        // Age-gated refresh: not yet old enough, then old enough.
        assert_eq!(
            router
                .refresh_if_older_than(Duration::from_secs(3600))
                .unwrap(),
            1
        );
        *router.refreshed.lock().unwrap() -= Duration::from_secs(10);
        assert_eq!(
            router
                .refresh_if_older_than(Duration::from_secs(5))
                .unwrap(),
            1
        );
        // Validation happens before anything reaches the log.
        assert!(router
            .propose(ShardOp::Merge { start: Vec::new() })
            .is_err());
        assert!(meta.error().is_none());
    }
}
