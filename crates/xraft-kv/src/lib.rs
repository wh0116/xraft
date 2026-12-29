//! Example replicated key-value state machine. Serves as the reference
//! implementation of [`StateMachine`] and as the workload for the test kit.
#![forbid(unsafe_code)]

use std::collections::BTreeMap;

use xraft_core::{Entry, EntryType, Error, Result, SnapshotReader, SnapshotSink, StateMachine};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum KvOp {
    Put {
        key: String,
        value: String,
    },
    Delete {
        key: String,
    },
    /// Add `delta` to the number stored at `key` (missing = 0). Unlike `Put`,
    /// this is **not** idempotent by value: applying it twice is visible, which
    /// is what makes it the probe for exactly-once execution.
    Add {
        key: String,
        delta: i64,
    },
    /// Remove every key in `[start, end)` (`end` empty = to the end). Used by
    /// the source cleanup after a range migration (§50).
    DeleteRange {
        start: String,
        end: String,
    },
    /// Mark `[start, end)` as migrating to `target` (§50). `local = true`
    /// (Forwarding/Handover): apply locally **and** forward to the target —
    /// the source stays complete so a fence reads every op ≤ its index.
    /// `local = false` (frozen, after Cutover): forward only, do not apply
    /// locally. `reads = true` redirects reads to the target. The runtime
    /// forwards via the `migration_forward` hook.
    HandoverRange {
        start: String,
        end: String,
        target: u64,
        local: bool,
        reads: bool,
    },
    /// A write forwarded from `source` at its apply index `src_index` (§50).
    /// Data ops dedup per (source, key); a [`KvOp::ReplaceRange`] replaces the
    /// range wholesale, newest per key wins, and records a fence so late
    /// forwards at or below it are skipped. A replay after a crash applies
    /// each forwarded op exactly once — even `Add`.
    Forwarded {
        source: u64,
        src_index: u64,
        op: Box<KvOp>,
    },
    /// Drop the migration state for the range starting at `start` (Done phase).
    ClearMigration {
        start: String,
    },
    /// Mark `[start, end)` on a migration **target** (§50): misrouted writes
    /// and reads of the range go back to `target` (the pre-Cutover source,
    /// the authority). Unlike [`KvOp::HandoverRange`] on the source, incoming
    /// `Forwarded` ops apply here and are never re-forwarded — that asymmetry
    /// is what keeps a redirected write from bouncing forever.
    RedirectRange {
        start: String,
        end: String,
        target: u64,
    },
    /// A fence record (§50): no local effect; the hook reads this group's
    /// **current** `[start, end)` pairs at the record's apply index and offers
    /// one [`KvOp::ReplaceRange`] forward to `target`. Reading at apply time
    /// (not at propose time) is what makes the snapshot consistent with its
    /// index: every op ≤ index is in it, every op > index forwards after it.
    EmitRange {
        start: String,
        end: String,
        target: u64,
    },
    /// Wholesale range replacement carried inside a `Forwarded` (§50): the
    /// target's `[start, end)` becomes exactly `pairs`, as of `src_index`.
    /// Keys outside the pairs are stale and removed. Guarded by the per-source
    /// high-water mark so a newer forward is never clobbered by an older fence.
    ReplaceRange {
        start: String,
        end: String,
        pairs: Vec<(String, String)>,
    },
    /// Maintenance (§50.16): reset the transient per-key load counters and
    /// compact dedup marks a fence already covers. Safe for exactly-once — a
    /// pruned per-key mark is at or below a covering fence, which intercepts any
    /// replay at or below it; the load counters are re-baselined by the
    /// scheduler's sampling window. No data effect; replicated so every replica
    /// compacts identically.
    Gc,
}

impl KvOp {
    pub fn put(key: impl Into<String>, value: impl Into<String>) -> Vec<u8> {
        KvOp::Put {
            key: key.into(),
            value: value.into(),
        }
        .encode()
    }

    pub fn add(key: impl Into<String>, delta: i64) -> Vec<u8> {
        KvOp::Add {
            key: key.into(),
            delta,
        }
        .encode()
    }

    pub fn encode(&self) -> Vec<u8> {
        let mut buf = Vec::new();
        match self {
            KvOp::Put { key, value } => {
                buf.push(1);
                put_str(&mut buf, key);
                put_str(&mut buf, value);
            }
            KvOp::Delete { key } => {
                buf.push(2);
                put_str(&mut buf, key);
            }
            KvOp::Add { key, delta } => {
                buf.push(3);
                put_str(&mut buf, key);
                buf.extend_from_slice(&delta.to_be_bytes());
            }
            KvOp::DeleteRange { start, end } => {
                buf.push(4);
                put_str(&mut buf, start);
                put_str(&mut buf, end);
            }
            KvOp::HandoverRange {
                start,
                end,
                target,
                local,
                reads,
            } => {
                buf.push(5);
                put_str(&mut buf, start);
                put_str(&mut buf, end);
                buf.extend_from_slice(&target.to_be_bytes());
                buf.push(*local as u8);
                buf.push(*reads as u8);
            }
            KvOp::Forwarded {
                source,
                src_index,
                op,
            } => {
                buf.push(6);
                buf.extend_from_slice(&source.to_be_bytes());
                buf.extend_from_slice(&src_index.to_be_bytes());
                let inner = op.encode();
                buf.extend_from_slice(&(inner.len() as u32).to_be_bytes());
                buf.extend_from_slice(&inner);
            }
            KvOp::ClearMigration { start } => {
                buf.push(7);
                put_str(&mut buf, start);
            }
            // Tag 8 (the old per-op Emit fence) is retired; §50 fences are
            // EmitRange/ReplaceRange (tags 11/10).
            KvOp::RedirectRange { start, end, target } => {
                buf.push(9);
                put_str(&mut buf, start);
                put_str(&mut buf, end);
                buf.extend_from_slice(&target.to_be_bytes());
            }
            KvOp::ReplaceRange { start, end, pairs } => {
                buf.push(10);
                put_str(&mut buf, start);
                put_str(&mut buf, end);
                buf.extend_from_slice(&(pairs.len() as u32).to_be_bytes());
                for (k, v) in pairs {
                    put_str(&mut buf, k);
                    put_str(&mut buf, v);
                }
            }
            KvOp::EmitRange { start, end, target } => {
                buf.push(11);
                put_str(&mut buf, start);
                put_str(&mut buf, end);
                buf.extend_from_slice(&target.to_be_bytes());
            }
            KvOp::Gc => {
                buf.push(12);
            }
        }
        buf
    }

    pub fn decode(buf: &[u8]) -> Option<KvOp> {
        fn read_str<'a>(buf: &'a [u8], p: &mut usize) -> Option<&'a str> {
            if *p + 4 > buf.len() {
                return None;
            }
            let n = u32::from_be_bytes(buf[*p..*p + 4].try_into().ok()?) as usize;
            *p += 4;
            if *p + n > buf.len() {
                return None;
            }
            let s = std::str::from_utf8(&buf[*p..*p + n]).ok()?;
            *p += n;
            Some(s)
        }
        let tag = *buf.first()?;
        let mut p = 1;
        match tag {
            1 => {
                let key = read_str(buf, &mut p)?.to_owned();
                let value = read_str(buf, &mut p)?.to_owned();
                Some(KvOp::Put { key, value })
            }
            2 => Some(KvOp::Delete {
                key: read_str(buf, &mut p)?.to_owned(),
            }),
            3 => {
                let key = read_str(buf, &mut p)?.to_owned();
                if p + 8 > buf.len() {
                    return None;
                }
                let delta = i64::from_be_bytes(buf[p..p + 8].try_into().ok()?);
                Some(KvOp::Add { key, delta })
            }
            4 => {
                let start = read_str(buf, &mut p)?.to_owned();
                let end = read_str(buf, &mut p)?.to_owned();
                Some(KvOp::DeleteRange { start, end })
            }
            5 => {
                let start = read_str(buf, &mut p)?.to_owned();
                let end = read_str(buf, &mut p)?.to_owned();
                if p + 10 > buf.len() {
                    return None;
                }
                let target = u64::from_be_bytes(buf[p..p + 8].try_into().ok()?);
                let local = buf[p + 8] != 0;
                let reads = buf[p + 9] != 0;
                Some(KvOp::HandoverRange {
                    start,
                    end,
                    target,
                    local,
                    reads,
                })
            }
            6 => {
                if p + 16 > buf.len() {
                    return None;
                }
                let source = u64::from_be_bytes(buf[p..p + 8].try_into().ok()?);
                let src_index = u64::from_be_bytes(buf[p + 8..p + 16].try_into().ok()?);
                p += 16;
                if p + 4 > buf.len() {
                    return None;
                }
                let n = u32::from_be_bytes(buf[p..p + 4].try_into().ok()?) as usize;
                p += 4;
                if p + n > buf.len() {
                    return None;
                }
                let op = KvOp::decode(&buf[p..p + n])?;
                Some(KvOp::Forwarded {
                    source,
                    src_index,
                    op: Box::new(op),
                })
            }
            7 => {
                let start = read_str(buf, &mut p)?.to_owned();
                Some(KvOp::ClearMigration { start })
            }
            9 => {
                let start = read_str(buf, &mut p)?.to_owned();
                let end = read_str(buf, &mut p)?.to_owned();
                if p + 8 > buf.len() {
                    return None;
                }
                let target = u64::from_be_bytes(buf[p..p + 8].try_into().ok()?);
                Some(KvOp::RedirectRange { start, end, target })
            }
            10 => {
                let start = read_str(buf, &mut p)?.to_owned();
                let end = read_str(buf, &mut p)?.to_owned();
                if p + 4 > buf.len() {
                    return None;
                }
                let n = u32::from_be_bytes(buf[p..p + 4].try_into().ok()?) as usize;
                p += 4;
                let mut pairs = Vec::with_capacity(n);
                for _ in 0..n {
                    let k = read_str(buf, &mut p)?.to_owned();
                    let v = read_str(buf, &mut p)?.to_owned();
                    pairs.push((k, v));
                }
                Some(KvOp::ReplaceRange { start, end, pairs })
            }
            11 => {
                let start = read_str(buf, &mut p)?.to_owned();
                let end = read_str(buf, &mut p)?.to_owned();
                if p + 8 > buf.len() {
                    return None;
                }
                let target = u64::from_be_bytes(buf[p..p + 8].try_into().ok()?);
                Some(KvOp::EmitRange { start, end, target })
            }
            12 => Some(KvOp::Gc),
            _ => None,
        }
    }
}

/// Whether a fence from `source` in `fences` covers `key` at or above
/// `src_index` (the largest fence start ≤ key whose end is past key).
fn fence_covers_in(
    fences: &BTreeMap<(u64, String), (String, u64)>,
    source: u64,
    key: &str,
    src_index: u64,
) -> bool {
    use std::ops::Bound;
    fences
        .range::<(u64, String), _>((
            Bound::Included((source, String::new())),
            Bound::Included((source, key.to_string())),
        ))
        .rev()
        .any(|(_, (end, at))| src_index <= *at && (end.is_empty() || key < end.as_str()))
}

fn put_str(buf: &mut Vec<u8>, s: &str) {
    buf.extend_from_slice(&(s.len() as u32).to_be_bytes());
    buf.extend_from_slice(s.as_bytes());
}

/// One migrating range (§50): `[start, end)` heading to `target`. `local`
/// distinguishes Forwarding/Handover (apply here **and** forward) from the
/// post-Cutover freeze (forward only). `reads` redirects reads to the target.
/// `redirect` marks the migration *target*'s entry: misrouted writes go back
/// to the source, and incoming `Forwarded` ops apply without re-forwarding
/// (the source's entry does re-forward them).
#[derive(Debug, Clone, PartialEq, Eq)]
struct Migration {
    end: String,
    target: u64,
    local: bool,
    reads: bool,
    redirect: bool,
}

#[derive(Debug, Default, Clone)]
pub struct KvStateMachine {
    map: BTreeMap<String, String>,
    /// Migrating ranges keyed by start key (§50).
    migrations: BTreeMap<String, Migration>,
    /// Per-source high-water mark of forwarded apply indices (§50):
    /// diagnostics and catch-up checks; dedup is per key and per fence.
    forwarded_high: BTreeMap<u64, u64>,
    /// Per-(source, key) last forwarded apply index (§50): a `Forwarded` data
    /// op at or below it is a replay and is skipped. Per key — not per source —
    /// so forwards of different keys are independent, and a wholesale fence
    /// ([`KvOp::ReplaceRange`]) keeps any key a newer forward already touched:
    /// the largest index wins. This is what makes backfill and crash-recovery
    /// repair safe under concurrent writes, and `Add` exactly once. Scoped per
    /// source: log indices of different groups are not comparable. Lives as
    /// long as the source may forward (even after Done, for stale clients);
    /// bounded by the keys ever migrated into this group.
    forwarded_keys: BTreeMap<(u64, String), u64>,
    /// Last wholesale fence per (source, range start) (§50): `(end, index)`.
    /// A data-op forward at or below the fence covering its key is skipped —
    /// the fence already contains every op ≤ its index, so a late forward
    /// (leader-change duplicate, retry) must not resurrect a deleted key.
    forwarded_fences: BTreeMap<(u64, String), (String, u64)>,
    /// Transient (§50): the (source, key, index) of the forward this entry
    /// applied past dedup, if any. The hook re-forwards a returned write only
    /// when it matches — a replay the dedup skipped must not re-forward, or a
    /// recovery replay would bounce it again at a fresh index and double-count.
    /// Not snapshotted: meaningful only within one apply + hook pair.
    last_forward: Option<(u64, String, u64)>,
    /// Cumulative count of data ops (Put/Delete/Add, local or forwarded) applied
    /// per key (§50.11): the scheduler attributes a group's write load to ranges
    /// precisely by summing the per-key delta over its sampling window, instead
    /// of spreading the group's load evenly. Transient — not snapshotted (a
    /// restored replica re-baselines from zero); bounded by the distinct keys
    /// ever written, like the dedup tables.
    op_counts: BTreeMap<String, u64>,
}

impl KvStateMachine {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn get(&self, key: &str) -> Option<String> {
        self.map.get(key).cloned()
    }

    pub fn len(&self) -> usize {
        self.map.len()
    }

    pub fn is_empty(&self) -> bool {
        self.map.is_empty()
    }

    /// The migration covering `key`, if any (largest start ≤ key whose end is
    /// past key).
    fn migration_of(&self, key: &str) -> Option<(&String, &Migration)> {
        use std::ops::Bound;
        self.migrations
            .range::<str, _>((Bound::Unbounded, Bound::Included(key)))
            .next_back()
            .filter(|(_, m)| m.end.is_empty() || key < m.end.as_str())
    }

    /// Whether `key`'s range is frozen (forward-only, after Cutover): a
    /// direct write must not apply locally — the runtime forwards it.
    fn handed_over(&self, key: &str) -> bool {
        self.migration_of(key).is_some_and(|(_, m)| !m.local)
    }

    /// Read redirect (§50): `Some(target)` when `key`'s range redirects reads
    /// (Handover onward), so a linearizable read goes to the target.
    pub fn read_redirect(&self, key: &str) -> Option<u64> {
        self.migration_of(key)
            .filter(|(_, m)| m.reads)
            .map(|(_, m)| m.target)
    }

    /// The largest forwarded apply index received from `source` (§50): the
    /// executor's catch-up check compares it with the source's applied index.
    pub fn forwarded_high(&self, source: u64) -> u64 {
        self.forwarded_high.get(&source).copied().unwrap_or(0)
    }

    /// Whether a fence from `source` covers `key` at or above `src_index`.
    fn fence_covers(&self, source: u64, key: &str, src_index: u64) -> bool {
        fence_covers_in(&self.forwarded_fences, source, key, src_index)
    }

    /// Every pair in `[start, end)` (`end` empty = to the end), in key order.
    pub fn range_pairs(&self, start: &str, end: &str) -> Vec<(String, String)> {
        self.map
            .range(start.to_string()..)
            .filter(|(k, _)| end.is_empty() || k.as_str() < end)
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect()
    }

    /// Cumulative data-op count per key in `[start, end)` (§50.11), in key
    /// order. Includes keys since deleted (their writes still happened); a key
    /// restored from a snapshot counts 0 until written again. The scheduler
    /// sums the delta of these over its sampling window to attribute load to
    /// the range precisely.
    pub fn range_op_counts(&self, start: &str, end: &str) -> Vec<(String, u64)> {
        self.op_counts
            .range(start.to_string()..)
            .filter(|(k, _)| end.is_empty() || k.as_str() < end)
            .map(|(k, c)| (k.clone(), *c))
            .collect()
    }

    fn apply_data(&mut self, key: String, value: Option<String>, delta: Option<i64>) {
        *self.op_counts.entry(key.clone()).or_insert(0) += 1;
        match (value, delta) {
            (Some(v), _) => {
                self.map.insert(key, v);
            }
            (None, Some(d)) => {
                let at = self
                    .map
                    .get(&key)
                    .and_then(|v| v.parse::<i64>().ok())
                    .unwrap_or(0);
                self.map.insert(key, (at + d).to_string());
            }
            (None, None) => {
                self.map.remove(&key);
            }
        }
    }

    fn apply_op(&mut self, op: KvOp) -> Result<()> {
        self.last_forward = None;
        match op {
            KvOp::Put { key, value } => {
                if !self.handed_over(&key) {
                    self.apply_data(key, Some(value), None);
                }
            }
            KvOp::Delete { key } => {
                if !self.handed_over(&key) {
                    self.apply_data(key, None, None);
                }
            }
            KvOp::Add { key, delta } => {
                if !self.handed_over(&key) {
                    self.apply_data(key, None, Some(delta));
                }
            }
            KvOp::DeleteRange { start, end } => {
                self.map.retain(|k, _| {
                    !(k.as_str() >= start.as_str() && (end.is_empty() || k.as_str() < end.as_str()))
                });
            }
            KvOp::HandoverRange {
                start,
                end,
                target,
                local,
                reads,
            } => {
                self.migrations.insert(
                    start,
                    Migration {
                        end,
                        target,
                        local,
                        reads,
                        redirect: false,
                    },
                );
            }
            KvOp::RedirectRange { start, end, target } => {
                self.migrations.insert(
                    start,
                    Migration {
                        end,
                        target,
                        local: false,
                        reads: true,
                        redirect: true,
                    },
                );
            }
            KvOp::ClearMigration { start } => {
                self.migrations.remove(&start);
            }
            KvOp::Forwarded {
                source,
                src_index,
                op,
            } => match *op {
                KvOp::ReplaceRange { start, end, pairs } => {
                    // Wholesale fence (§50): the range becomes exactly `pairs`
                    // as of `src_index`. A key a newer forward already touched
                    // keeps its value; stale keys outside the pairs go away.
                    // Their dedup entries stay as tombstones so a late forward
                    // at or below the fence cannot resurrect them.
                    let stale: Vec<String> = self
                        .map
                        .range(start.clone()..)
                        .take_while(|(k, _)| end.is_empty() || k.as_str() < end.as_str())
                        .map(|(k, _)| k.clone())
                        .collect();
                    for k in stale {
                        let newer = self
                            .forwarded_keys
                            .get(&(source, k.clone()))
                            .is_some_and(|last| *last > src_index);
                        if !newer {
                            self.map.remove(&k);
                            self.forwarded_keys.insert((source, k), src_index);
                        }
                    }
                    for (k, v) in pairs {
                        let newer = self
                            .forwarded_keys
                            .get(&(source, k.clone()))
                            .is_some_and(|last| *last > src_index);
                        if !newer {
                            self.map.insert(k.clone(), v);
                            self.forwarded_keys.insert((source, k), src_index);
                        }
                    }
                    let f = self
                        .forwarded_fences
                        .entry((source, start))
                        .or_insert_with(|| (end.clone(), 0));
                    if src_index > f.1 {
                        *f = (end, src_index);
                    }
                    let high = self.forwarded_high.entry(source).or_insert(0);
                    *high = (*high).max(src_index);
                }
                KvOp::Put { .. } | KvOp::Delete { .. } | KvOp::Add { .. } => {
                    let (key, value, delta) = match &*op {
                        KvOp::Put { key, value } => (key.clone(), Some(value.clone()), None),
                        KvOp::Delete { key } => (key.clone(), None, None),
                        KvOp::Add { key, delta } => (key.clone(), None, Some(*delta)),
                        _ => unreachable!("matched above"),
                    };
                    if self.fence_covers(source, &key, src_index)
                        || self
                            .forwarded_keys
                            .get(&(source, key.clone()))
                            .is_some_and(|last| src_index <= *last)
                    {
                        return Ok(()); // replay, or already inside a fence
                    }
                    self.last_forward = Some((source, key.clone(), src_index));
                    self.forwarded_keys.insert((source, key.clone()), src_index);
                    let high = self.forwarded_high.entry(source).or_insert(0);
                    *high = (*high).max(src_index);
                    // The frozen source (after Cutover) does not apply writes
                    // returned from its target (those re-forward via the hook).
                    // The target's Redirect entry always applies.
                    let freeze = self
                        .migration_of(&key)
                        .is_some_and(|(_, m)| !m.redirect && !m.local && source == m.target);
                    if !freeze {
                        self.apply_data(key, value, delta);
                    }
                }
                _ => {
                    return Err(Error::StateMachine(
                        "forwarded op must be a data op or ReplaceRange".into(),
                    ));
                }
            },
            KvOp::EmitRange { .. } => {
                // No local effect: the hook reads the range at this record's
                // apply index and offers the ReplaceRange forward (§50).
            }
            KvOp::ReplaceRange { .. } => {
                // Only meaningful inside a Forwarded (dedup + fence); a bare
                // proposal would bypass both.
                return Err(Error::StateMachine(
                    "ReplaceRange must arrive inside Forwarded".into(),
                ));
            }
            KvOp::Gc => {
                // Reset the transient load counters (the scheduler re-baselines
                // over its sampling window) and drop per-key dedup marks a fence
                // already covers: such a mark is ≤ the fence index, and any
                // replay ≤ it is intercepted by `fence_covers`, so the mark is
                // redundant. Exactly-once is preserved (§50.16).
                self.op_counts.clear();
                let fences = self.forwarded_fences.clone();
                self.forwarded_keys
                    .retain(|(source, key), idx| !fence_covers_in(&fences, *source, key, *idx));
            }
        }
        Ok(())
    }

    fn encode_migrations(&self, buf: &mut Vec<u8>) {
        buf.extend_from_slice(&(self.migrations.len() as u32).to_be_bytes());
        for (start, m) in &self.migrations {
            put_str(buf, start);
            put_str(buf, &m.end);
            buf.extend_from_slice(&m.target.to_be_bytes());
            buf.push(m.local as u8);
            buf.push(m.reads as u8);
            buf.push(m.redirect as u8);
        }
        buf.extend_from_slice(&(self.forwarded_high.len() as u32).to_be_bytes());
        for (s, h) in &self.forwarded_high {
            buf.extend_from_slice(&s.to_be_bytes());
            buf.extend_from_slice(&h.to_be_bytes());
        }
        buf.extend_from_slice(&(self.forwarded_keys.len() as u32).to_be_bytes());
        for ((s, k), i) in &self.forwarded_keys {
            buf.extend_from_slice(&s.to_be_bytes());
            put_str(buf, k);
            buf.extend_from_slice(&i.to_be_bytes());
        }
        buf.extend_from_slice(&(self.forwarded_fences.len() as u32).to_be_bytes());
        for ((s, start), (end, i)) in &self.forwarded_fences {
            buf.extend_from_slice(&s.to_be_bytes());
            put_str(buf, start);
            put_str(buf, end);
            buf.extend_from_slice(&i.to_be_bytes());
        }
    }

    /// Lenient: a snapshot without the migration section (older image) leaves
    /// the tables empty.
    fn decode_migrations(&mut self, buf: &[u8], p: &mut usize) {
        self.migrations.clear();
        self.forwarded_high.clear();
        self.forwarded_keys.clear();
        self.forwarded_fences.clear();
        let Some(n) = read_snapshot_u32(buf, p) else {
            return;
        };
        for _ in 0..n {
            let Some(start) = read_snapshot_str(buf, p) else {
                return;
            };
            let Some(end) = read_snapshot_str(buf, p) else {
                return;
            };
            if *p + 11 > buf.len() {
                return;
            }
            let target = u64::from_be_bytes(buf[*p..*p + 8].try_into().unwrap());
            let local = buf[*p + 8] != 0;
            let reads = buf[*p + 9] != 0;
            let redirect = buf[*p + 10] != 0;
            *p += 11;
            self.migrations.insert(
                start,
                Migration {
                    end,
                    target,
                    local,
                    reads,
                    redirect,
                },
            );
        }
        let Some(n) = read_snapshot_u32(buf, p) else {
            return;
        };
        for _ in 0..n {
            if *p + 16 > buf.len() {
                return;
            }
            let s = u64::from_be_bytes(buf[*p..*p + 8].try_into().unwrap());
            let h = u64::from_be_bytes(buf[*p + 8..*p + 16].try_into().unwrap());
            *p += 16;
            self.forwarded_high.insert(s, h);
        }
        let Some(n) = read_snapshot_u32(buf, p) else {
            return;
        };
        for _ in 0..n {
            if *p + 8 > buf.len() {
                return;
            }
            let s = u64::from_be_bytes(buf[*p..*p + 8].try_into().unwrap());
            *p += 8;
            let Some(k) = read_snapshot_str(buf, p) else {
                return;
            };
            if *p + 8 > buf.len() {
                return;
            }
            let i = u64::from_be_bytes(buf[*p..*p + 8].try_into().unwrap());
            *p += 8;
            self.forwarded_keys.insert((s, k), i);
        }
        let Some(n) = read_snapshot_u32(buf, p) else {
            return;
        };
        for _ in 0..n {
            if *p + 8 > buf.len() {
                return;
            }
            let s = u64::from_be_bytes(buf[*p..*p + 8].try_into().unwrap());
            *p += 8;
            let Some(start) = read_snapshot_str(buf, p) else {
                return;
            };
            let Some(end) = read_snapshot_str(buf, p) else {
                return;
            };
            if *p + 8 > buf.len() {
                return;
            }
            let i = u64::from_be_bytes(buf[*p..*p + 8].try_into().unwrap());
            *p += 8;
            self.forwarded_fences.insert((s, start), (end, i));
        }
    }
}

impl StateMachine for KvStateMachine {
    fn apply(&mut self, index: u64, entry: &Entry) -> Result<()> {
        if entry.entry_type != EntryType::Normal {
            return Ok(());
        }
        match KvOp::decode(&entry.data) {
            Some(op) => self.apply_op(op),
            None => Err(Error::StateMachine(format!(
                "undecodable entry at index {index}"
            ))),
        }
    }

    fn snapshot(&self) -> Vec<u8> {
        let mut buf = Vec::new();
        buf.extend_from_slice(&(self.map.len() as u32).to_be_bytes());
        for (k, v) in &self.map {
            put_str(&mut buf, k);
            put_str(&mut buf, v);
        }
        self.encode_migrations(&mut buf);
        buf
    }

    fn restore(&mut self, snapshot: &[u8]) {
        self.map.clear();
        self.op_counts.clear();
        if snapshot.len() < 4 {
            self.migrations.clear();
            self.forwarded_high.clear();
            self.forwarded_keys.clear();
            self.forwarded_fences.clear();
            return;
        }
        let n = u32::from_be_bytes(snapshot[0..4].try_into().unwrap_or([0; 4])) as usize;
        let mut p = 4;
        for _ in 0..n {
            let Some(k) = read_snapshot_str(snapshot, &mut p) else {
                break;
            };
            let Some(v) = read_snapshot_str(snapshot, &mut p) else {
                break;
            };
            self.map.insert(k, v);
        }
        self.decode_migrations(snapshot, &mut p);
    }

    /// Stream the table out pair by pair in the same layout `snapshot`
    /// produces, so the image never exists as one buffer: a 4 GiB table is
    /// written through a 64 KiB staging buffer.
    fn snapshot_to(&self, w: &mut dyn SnapshotSink) -> Result<()> {
        w.write_all(&(self.map.len() as u32).to_be_bytes())?;
        let mut buf = Vec::with_capacity(64 << 10);
        for (k, v) in &self.map {
            put_str(&mut buf, k);
            put_str(&mut buf, v);
            if buf.len() >= 64 << 10 {
                w.write_all(&buf)?;
                buf.clear();
            }
        }
        self.encode_migrations(&mut buf);
        w.write_all(&buf)
    }

    /// Stream the table back in with the same lenience as `restore`: a
    /// truncated image keeps every pair that did arrive.
    fn restore_from(&mut self, r: &mut dyn SnapshotReader) -> Result<()> {
        self.map.clear();
        self.op_counts.clear();
        self.migrations.clear();
        self.forwarded_high.clear();
        self.forwarded_keys.clear();
        self.forwarded_fences.clear();
        let Some(n) = read_len(r)? else {
            return Ok(());
        };
        let mut scratch = vec![0u8; 64 << 10];
        for _ in 0..n {
            let Some(k) = read_stream_str(r, &mut scratch)? else {
                return Ok(());
            };
            let Some(v) = read_stream_str(r, &mut scratch)? else {
                return Ok(());
            };
            self.map.insert(k, v);
        }
        // Migration section (lenient: an older image stops here).
        let Some(nm) = read_len(r)? else {
            return Ok(());
        };
        for _ in 0..nm {
            let Some(start) = read_stream_str(r, &mut scratch)? else {
                return Ok(());
            };
            let Some(end) = read_stream_str(r, &mut scratch)? else {
                return Ok(());
            };
            let Some(tb) = read_stream_bytes(r, 11, &mut scratch)? else {
                return Ok(());
            };
            let target = u64::from_be_bytes(tb[0..8].try_into().unwrap());
            let local = tb[8] != 0;
            let reads = tb[9] != 0;
            let redirect = tb[10] != 0;
            self.migrations.insert(
                start,
                Migration {
                    end,
                    target,
                    local,
                    reads,
                    redirect,
                },
            );
        }
        let Some(nh) = read_len(r)? else {
            return Ok(());
        };
        for _ in 0..nh {
            let Some(hb) = read_stream_bytes(r, 16, &mut scratch)? else {
                return Ok(());
            };
            let s = u64::from_be_bytes(hb[0..8].try_into().unwrap());
            let h = u64::from_be_bytes(hb[8..16].try_into().unwrap());
            self.forwarded_high.insert(s, h);
        }
        let Some(nk) = read_len(r)? else {
            return Ok(());
        };
        for _ in 0..nk {
            let Some(sb) = read_stream_bytes(r, 8, &mut scratch)? else {
                return Ok(());
            };
            let s = u64::from_be_bytes(sb[0..8].try_into().unwrap());
            let Some(k) = read_stream_str(r, &mut scratch)? else {
                return Ok(());
            };
            let Some(ib) = read_stream_bytes(r, 8, &mut scratch)? else {
                return Ok(());
            };
            let i = u64::from_be_bytes(ib[0..8].try_into().unwrap());
            self.forwarded_keys.insert((s, k), i);
        }
        let Some(nf) = read_len(r)? else {
            return Ok(());
        };
        for _ in 0..nf {
            let Some(sb) = read_stream_bytes(r, 8, &mut scratch)? else {
                return Ok(());
            };
            let s = u64::from_be_bytes(sb[0..8].try_into().unwrap());
            let Some(start) = read_stream_str(r, &mut scratch)? else {
                return Ok(());
            };
            let Some(end) = read_stream_str(r, &mut scratch)? else {
                return Ok(());
            };
            let Some(ib) = read_stream_bytes(r, 8, &mut scratch)? else {
                return Ok(());
            };
            let i = u64::from_be_bytes(ib[0..8].try_into().unwrap());
            self.forwarded_fences.insert((s, start), (end, i));
        }
        Ok(())
    }

    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    fn migration_forward(
        &self,
        source: u64,
        index: u64,
        entry: &Entry,
    ) -> Vec<xraft_core::MigrationForward> {
        // No migrating range: skip the decode entirely (the hot path).
        if self.migrations.is_empty() || entry.entry_type != EntryType::Normal {
            return Vec::new();
        }
        let Some(op) = KvOp::decode(&entry.data) else {
            return Vec::new();
        };
        let forward = |target: u64, op: KvOp| xraft_core::MigrationForward {
            target,
            op: KvOp::Forwarded {
                source,
                src_index: index,
                op: Box::new(op),
            }
            .encode(),
        };
        match op {
            // A fence record (§50): read the range **now**, at this entry's
            // apply index, and offer one wholesale ReplaceRange. Reading at
            // apply time (not propose time) is what makes the fence consistent
            // with its index: every op ≤ index is in it, every op > index
            // forwards after it through the same log order.
            KvOp::EmitRange { start, end, target } => {
                let pairs = self.range_pairs(&start, &end);
                vec![forward(target, KvOp::ReplaceRange { start, end, pairs })]
            }
            // The post-Cutover freeze fences the range at its own index: the
            // state here is still complete (the freeze only stops *future*
            // local applies), so everything ≤ this index is fenced and
            // everything after it forwards — no gap at the freeze (§50).
            KvOp::HandoverRange {
                start,
                end,
                target,
                local: false,
                ..
            } => {
                let pairs = self.range_pairs(&start, &end);
                vec![forward(target, KvOp::ReplaceRange { start, end, pairs })]
            }
            KvOp::Put { .. } | KvOp::Delete { .. } | KvOp::Add { .. } => {
                let key = match &op {
                    KvOp::Put { key, .. } | KvOp::Delete { key } | KvOp::Add { key, .. } => key,
                    _ => unreachable!(),
                };
                match self.migration_of(key) {
                    Some((_, m)) => vec![forward(m.target, op)],
                    None => Vec::new(),
                }
            }
            KvOp::Forwarded {
                source: src,
                src_index,
                op: inner,
            } => {
                let key = match &*inner {
                    KvOp::Put { key, .. } | KvOp::Delete { key } | KvOp::Add { key, .. } => key,
                    _ => return Vec::new(),
                };
                // Only re-forward a write this entry applied past dedup. A
                // replay (e.g. WAL recovery re-forwarding a skipped op) must
                // not bounce again at a fresh index — that would double-count.
                if self.last_forward.as_ref() != Some(&(src, key.clone(), src_index)) {
                    return Vec::new();
                }
                match self.migration_of(key) {
                    // Only the migration source re-forwards a write returned
                    // from its target (a misrouted write the target redirected
                    // back). The target's Redirect entry applies it and stops,
                    // so a redirected write never bounces forever.
                    Some((_, m)) if !m.redirect && src == m.target => {
                        vec![forward(m.target, *inner)]
                    }
                    _ => Vec::new(),
                }
            }
            _ => Vec::new(),
        }
    }

    fn dedup_entries(&self) -> u64 {
        // The per-(source,key) forwarded dedup table is the unbounded one under
        // stale-client forwards (§50.16); expose its size for memory monitoring.
        self.forwarded_keys.len() as u64
    }
}

fn read_snapshot_u32(buf: &[u8], p: &mut usize) -> Option<usize> {
    let v = u32::from_be_bytes(buf.get(*p..*p + 4)?.try_into().ok()?) as usize;
    *p += 4;
    Some(v)
}

/// Read exactly `n` bytes from a snapshot stream into a fresh vec; `None` at
/// end-of-image (a truncated migration section is tolerated like the map).
fn read_stream_bytes(
    r: &mut dyn SnapshotReader,
    n: usize,
    scratch: &mut [u8],
) -> Result<Option<Vec<u8>>> {
    let mut out = Vec::with_capacity(n);
    while out.len() < n {
        let want = scratch.len().min(n - out.len());
        let got = r.read(&mut scratch[..want])?;
        if got == 0 {
            return Ok(None);
        }
        out.extend_from_slice(&scratch[..got]);
    }
    Ok(Some(out))
}

/// A length-prefixed string from a stream; `None` at the end of the image —
/// before the string, or inside it (`restore` keeps every pair that arrived
/// from a truncated image, and so does this). A length beyond any sane key is
/// corruption, not a 4 GiB allocation waiting to happen.
fn read_stream_str(r: &mut dyn SnapshotReader, scratch: &mut [u8]) -> Result<Option<String>> {
    let Some(len) = read_len(r)? else {
        return Ok(None);
    };
    const MAX_STR: usize = 64 << 20;
    if len > MAX_STR {
        return Err(Error::StateMachine(format!(
            "snapshot string of {len} bytes exceeds {MAX_STR}"
        )));
    }
    let mut bytes = Vec::with_capacity(len.min(scratch.len()));
    while bytes.len() < len {
        let want = scratch.len().min(len - bytes.len());
        let n = r.read(&mut scratch[..want])?;
        if n == 0 {
            return Ok(None);
        }
        bytes.extend_from_slice(&scratch[..n]);
    }
    let s = String::from_utf8(bytes)
        .map_err(|_| Error::StateMachine("snapshot string not utf8".into()))?;
    Ok(Some(s))
}

/// A `u32` big-endian length from a stream; `None` at the end of the image.
fn read_len(r: &mut dyn SnapshotReader) -> Result<Option<usize>> {
    let mut buf = [0u8; 4];
    let mut got = 0usize;
    while got < 4 {
        let n = r.read(&mut buf[got..])?;
        if n == 0 {
            return Ok(None);
        }
        got += n;
    }
    Ok(Some(u32::from_be_bytes(buf) as usize))
}

fn read_snapshot_str(buf: &[u8], p: &mut usize) -> Option<String> {
    if *p + 4 > buf.len() {
        return None;
    }
    let n = u32::from_be_bytes(buf[*p..*p + 4].try_into().ok()?) as usize;
    *p += 4;
    if *p + n > buf.len() {
        return None;
    }
    let s = std::str::from_utf8(&buf[*p..*p + n]).ok()?.to_owned();
    *p += n;
    Some(s)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn op_roundtrip() {
        let put = KvOp::Put {
            key: "k".into(),
            value: "v".into(),
        };
        assert_eq!(KvOp::decode(&put.encode()), Some(put));
        let del = KvOp::Delete { key: "k".into() };
        assert_eq!(KvOp::decode(&del.encode()), Some(del));
        assert_eq!(KvOp::decode(&[]), None);
        assert_eq!(KvOp::decode(&[9]), None);
    }

    /// §50: a forwarded `Add` applies exactly once — a replay at or below the
    /// per-(source, key) last index is skipped, so the value is not double-counted.
    #[test]
    fn forwarded_add_is_exactly_once_on_replay() {
        let mut t = KvStateMachine::new();
        let add = KvOp::Add {
            key: "n".into(),
            delta: 5,
        };
        let fwd = KvOp::Forwarded {
            source: 7,
            src_index: 10,
            op: Box::new(add),
        };
        t.apply(1, &Entry::normal(1, 1, fwd.encode())).unwrap();
        assert_eq!(t.get("n").as_deref(), Some("5"));
        // Replay of the same index, and an older one: both skipped.
        let replay = KvOp::Forwarded {
            source: 7,
            src_index: 10,
            op: Box::new(KvOp::Add {
                key: "n".into(),
                delta: 5,
            }),
        };
        t.apply(2, &Entry::normal(2, 1, replay.encode())).unwrap();
        let older = KvOp::Forwarded {
            source: 7,
            src_index: 9,
            op: Box::new(KvOp::Add {
                key: "n".into(),
                delta: 5,
            }),
        };
        t.apply(3, &Entry::normal(3, 1, older.encode())).unwrap();
        assert_eq!(t.get("n").as_deref(), Some("5"), "exactly once");
        // A newer index applies.
        let newer = KvOp::Forwarded {
            source: 7,
            src_index: 11,
            op: Box::new(KvOp::Add {
                key: "n".into(),
                delta: 2,
            }),
        };
        t.apply(4, &Entry::normal(4, 1, newer.encode())).unwrap();
        assert_eq!(t.get("n").as_deref(), Some("7"));
        // A different source has its own watermark.
        let other = KvOp::Forwarded {
            source: 8,
            src_index: 1,
            op: Box::new(KvOp::Add {
                key: "n".into(),
                delta: 1,
            }),
        };
        t.apply(5, &Entry::normal(5, 1, other.encode())).unwrap();
        assert_eq!(t.get("n").as_deref(), Some("8"));
    }

    /// §50: dedup is per key, so forwards of different keys are independent
    /// even out of order, and a fence repair (absolute Put at index P) wins
    /// over every op ≤ P regardless of arrival order — while a newer forward
    /// still wins over the fence.
    #[test]
    fn forwarded_dedup_is_per_key_and_fence_safe() {
        let mut t = KvStateMachine::new();
        let fwd = |i: u64, op: KvOp| {
            Entry::normal(
                i,
                1,
                KvOp::Forwarded {
                    source: 7,
                    src_index: i,
                    op: Box::new(op),
                }
                .encode(),
            )
        };
        let add = |k: &str, d: i64| KvOp::Add {
            key: k.into(),
            delta: d,
        };
        let put = |k: &str, v: &str| KvOp::Put {
            key: k.into(),
            value: v.into(),
        };
        // Key b at index 3 arrives before key a at index 9: both apply.
        t.apply(1, &fwd(3, add("b", 1))).unwrap();
        t.apply(2, &fwd(9, add("a", 1))).unwrap();
        assert_eq!(t.get("b").as_deref(), Some("1"));
        assert_eq!(t.get("a").as_deref(), Some("1"));
        // An absolute Put at P=10 (containing the Add at 9) wins per key.
        t.apply(3, &fwd(10, put("a", "5"))).unwrap();
        assert_eq!(t.get("a").as_deref(), Some("5"));
        // A replay of the Add at 9 is superseded.
        t.apply(4, &fwd(9, add("a", 1))).unwrap();
        assert_eq!(t.get("a").as_deref(), Some("5"));
        // A newer forward wins over the absolute Put.
        t.apply(5, &fwd(11, add("a", 2))).unwrap();
        assert_eq!(t.get("a").as_deref(), Some("7"));
        // The Put of a did not touch b's watermark.
        t.apply(6, &fwd(4, add("b", 1))).unwrap();
        assert_eq!(t.get("b").as_deref(), Some("2"));
        assert_eq!(t.forwarded_high(7), 11);
        // Snapshot roundtrip keeps the per-key table.
        let mut r = KvStateMachine::new();
        r.restore(&t.snapshot());
        assert_eq!(r.get("a"), t.get("a"));
        r.apply(7, &fwd(11, add("a", 2))).unwrap();
        assert_eq!(r.get("a").as_deref(), Some("7"), "replay after restore");
    }

    /// §50: Forwarding applies locally and offers the forward; Handover keeps
    /// applying locally (the source stays complete for fences) but redirects
    /// reads; the post-Cutover freeze skips local apply and still forwards.
    #[test]
    fn forwarding_handover_and_freeze() {
        let mut sm = KvStateMachine::new();
        sm.apply(
            1,
            &Entry::normal(
                1,
                1,
                KvOp::HandoverRange {
                    start: "m".into(),
                    end: "z".into(),
                    target: 2,
                    local: true,
                    reads: false,
                }
                .encode(),
            ),
        )
        .unwrap();
        let put = Entry::normal(2, 1, KvOp::put("n", "v"));
        sm.apply(2, &put).unwrap();
        assert_eq!(sm.get("n").as_deref(), Some("v"), "forwarding applies here");
        let fs = sm.migration_forward(1, 2, &put);
        assert_eq!(fs.len(), 1, "forward offered");
        let f = &fs[0];
        assert_eq!(f.target, 2);
        // The payload is a Forwarded op tagged with source 1 / index 2.
        assert_eq!(
            KvOp::decode(&f.op),
            Some(KvOp::Forwarded {
                source: 1,
                src_index: 2,
                op: Box::new(KvOp::Put {
                    key: "n".into(),
                    value: "v".into()
                }),
            })
        );
        assert_eq!(sm.read_redirect("n"), None, "forwarding reads locally");
        // Out-of-range keys are untouched by the migration.
        let outside = Entry::normal(3, 1, KvOp::put("a", "1"));
        assert!(sm.migration_forward(1, 3, &outside).is_empty());

        // Handover: still applies locally (a fence must read every op ≤ its
        // index), but reads redirect to the target.
        sm.apply(
            4,
            &Entry::normal(
                4,
                1,
                KvOp::HandoverRange {
                    start: "m".into(),
                    end: "z".into(),
                    target: 2,
                    local: true,
                    reads: true,
                }
                .encode(),
            ),
        )
        .unwrap();
        let put2 = Entry::normal(5, 1, KvOp::put("n", "v2"));
        sm.apply(5, &put2).unwrap();
        assert_eq!(
            sm.get("n").as_deref(),
            Some("v2"),
            "handover keeps the source complete"
        );
        assert_eq!(sm.read_redirect("n"), Some(2));
        assert!(
            !sm.migration_forward(1, 5, &put2).is_empty(),
            "still forwards"
        );

        // Post-Cutover freeze: forward-only, reads still redirect. The freeze
        // record itself fences the range at its index (the state is still
        // complete here).
        let freeze = Entry::normal(
            6,
            1,
            KvOp::HandoverRange {
                start: "m".into(),
                end: "z".into(),
                target: 2,
                local: false,
                reads: true,
            }
            .encode(),
        );
        sm.apply(6, &freeze).unwrap();
        let fs = sm.migration_forward(1, 6, &freeze);
        assert_eq!(fs.len(), 1, "freeze fences the range");
        assert_eq!(
            KvOp::decode(&fs[0].op),
            Some(KvOp::Forwarded {
                source: 1,
                src_index: 6,
                op: Box::new(KvOp::ReplaceRange {
                    start: "m".into(),
                    end: "z".into(),
                    pairs: vec![("n".into(), "v2".into())],
                }),
            })
        );
        let put3 = Entry::normal(7, 1, KvOp::put("n", "v3"));
        sm.apply(7, &put3).unwrap();
        assert_eq!(
            sm.get("n").as_deref(),
            Some("v2"),
            "freeze skips local apply"
        );
        assert_eq!(sm.read_redirect("n"), Some(2));
        assert!(
            !sm.migration_forward(1, 7, &put3).is_empty(),
            "still forwards"
        );
        // ClearMigration restores local service.
        sm.apply(
            8,
            &Entry::normal(8, 1, KvOp::ClearMigration { start: "m".into() }.encode()),
        )
        .unwrap();
        assert_eq!(sm.read_redirect("n"), None);
    }

    /// §50: an EmitRange record has no local effect; the hook reads the
    /// **current** range at the record's apply index and offers one wholesale
    /// ReplaceRange. On the target the fence removes stale keys, a newer
    /// per-key forward survives it, and late forwards at or below it are
    /// skipped — even for a key the fence deleted (no resurrection).
    #[test]
    fn emit_range_fence_replaces_wholesale() {
        let mut sm = KvStateMachine::new();
        sm.apply(
            1,
            &Entry::normal(
                1,
                1,
                KvOp::HandoverRange {
                    start: "m".into(),
                    end: "z".into(),
                    target: 2,
                    local: true,
                    reads: false,
                }
                .encode(),
            ),
        )
        .unwrap();
        sm.apply(2, &Entry::normal(2, 1, KvOp::put("n", "1")))
            .unwrap();
        sm.apply(3, &Entry::normal(3, 1, KvOp::put("o", "2")))
            .unwrap();
        let emit = KvOp::EmitRange {
            start: "m".into(),
            end: "z".into(),
            target: 2,
        };
        assert_eq!(KvOp::decode(&emit.encode()), Some(emit.clone()));
        let e = Entry::normal(7, 1, emit.encode());
        sm.apply(7, &e).unwrap();
        assert_eq!(
            sm.get("n").as_deref(),
            Some("1"),
            "EmitRange has no local effect"
        );
        // A write applied after the record is in the fence: the hook reads at
        // apply time, so the snapshot is consistent with its index.
        sm.apply(8, &Entry::normal(8, 1, KvOp::put("n", "9")))
            .unwrap();
        let fs = sm.migration_forward(1, 7, &e);
        assert_eq!(fs.len(), 1);
        assert_eq!(fs[0].target, 2);
        assert_eq!(
            KvOp::decode(&fs[0].op),
            Some(KvOp::Forwarded {
                source: 1,
                src_index: 7,
                op: Box::new(KvOp::ReplaceRange {
                    start: "m".into(),
                    end: "z".into(),
                    pairs: vec![("n".into(), "9".into()), ("o".into(), "2".into())],
                }),
            })
        );

        let fwd = |i: u64, op: KvOp| {
            Entry::normal(
                i,
                1,
                KvOp::Forwarded {
                    source: 1,
                    src_index: i,
                    op: Box::new(op),
                }
                .encode(),
            )
        };
        let mut t = KvStateMachine::new();
        // A stale local key the fence must remove; a newer forward of "n"
        // (index 9 > 7) the fence must keep.
        t.apply(1, &Entry::normal(1, 1, KvOp::put("stale", "x")))
            .unwrap();
        t.apply(
            2,
            &fwd(
                9,
                KvOp::Add {
                    key: "n".into(),
                    delta: 5,
                },
            ),
        )
        .unwrap();
        t.apply(3, &Entry::normal(3, 1, fs[0].op.clone())).unwrap();
        assert_eq!(t.get("n").as_deref(), Some("5"), "newer forward wins");
        assert_eq!(t.get("stale"), None, "stale key removed");
        assert_eq!(t.get("o").as_deref(), Some("2"));
        // Late forwards at or below the fence are skipped — even for the
        // deleted key, which has no per-key entry of its own.
        t.apply(
            4,
            &fwd(
                6,
                KvOp::Add {
                    key: "stale".into(),
                    delta: 1,
                },
            ),
        )
        .unwrap();
        assert_eq!(t.get("stale"), None, "no resurrection");
        t.apply(
            5,
            &fwd(
                5,
                KvOp::Add {
                    key: "o".into(),
                    delta: 1,
                },
            ),
        )
        .unwrap();
        assert_eq!(t.get("o").as_deref(), Some("2"), "inside the fence");
        // A newer forward still applies, and a fence replay is idempotent.
        t.apply(
            6,
            &fwd(
                10,
                KvOp::Add {
                    key: "o".into(),
                    delta: 1,
                },
            ),
        )
        .unwrap();
        t.apply(7, &Entry::normal(7, 1, fs[0].op.clone())).unwrap();
        assert_eq!(t.get("o").as_deref(), Some("3"));
        assert_eq!(t.get("n").as_deref(), Some("5"));
        // The fence survives a snapshot roundtrip.
        let mut r = KvStateMachine::new();
        r.restore(&t.snapshot());
        r.apply(
            8,
            &fwd(
                6,
                KvOp::Add {
                    key: "stale".into(),
                    delta: 1,
                },
            ),
        )
        .unwrap();
        assert_eq!(r.get("stale"), None, "fence survives restore");
        assert_eq!(r.get("o").as_deref(), Some("3"));
    }

    #[test]
    fn range_pairs_and_delete_range() {
        let mut sm = KvStateMachine::new();
        for k in ["a", "m", "n", "z", "zz"] {
            sm.apply(1, &Entry::normal(1, 1, KvOp::put(k, k))).unwrap();
        }
        let pairs = sm.range_pairs("m", "z");
        assert_eq!(
            pairs,
            vec![
                ("m".to_string(), "m".to_string()),
                ("n".to_string(), "n".to_string())
            ]
        );
        assert_eq!(sm.range_pairs("m", "").len(), 4, "empty end = to the end");
        sm.apply(
            2,
            &Entry::normal(
                2,
                1,
                KvOp::DeleteRange {
                    start: "m".into(),
                    end: "z".into(),
                }
                .encode(),
            ),
        )
        .unwrap();
        assert_eq!(sm.len(), 3);
        assert_eq!(sm.get("n"), None);
        assert_eq!(sm.get("z").as_deref(), Some("z"));
    }

    /// §50.11: per-key data-op counts attribute load precisely; deleted keys
    /// still count their writes; a restore re-baselines the counts to zero.
    #[test]
    fn op_counts_attribute_load_per_key() {
        let mut sm = KvStateMachine::new();
        sm.apply(1, &Entry::normal(1, 1, KvOp::put("a", "1")))
            .unwrap();
        sm.apply(2, &Entry::normal(2, 1, KvOp::add("a", 1)))
            .unwrap();
        sm.apply(3, &Entry::normal(3, 1, KvOp::put("b", "1")))
            .unwrap();
        sm.apply(
            4,
            &Entry::normal(4, 1, KvOp::Delete { key: "b".into() }.encode()),
        )
        .unwrap();
        // a: put + add = 2; b: put + delete = 2 (deleted, but its writes count).
        assert_eq!(
            sm.range_op_counts("", ""),
            vec![("a".to_string(), 2), ("b".to_string(), 2)]
        );
        assert_eq!(sm.range_op_counts("a", "b"), vec![("a".to_string(), 2)]);
        // A forwarded write counts too.
        sm.apply(
            5,
            &Entry::normal(
                5,
                1,
                KvOp::Forwarded {
                    source: 7,
                    src_index: 1,
                    op: Box::new(KvOp::Add {
                        key: "a".into(),
                        delta: 1,
                    }),
                }
                .encode(),
            ),
        )
        .unwrap();
        assert_eq!(sm.range_op_counts("a", "b"), vec![("a".to_string(), 3)]);
        // Restore keeps the data but re-baselines the transient counts.
        let mut r = KvStateMachine::new();
        r.restore(&sm.snapshot());
        assert_eq!(r.get("a").as_deref(), Some("3"));
        assert!(r.range_op_counts("", "").is_empty(), "counts reset");
        r.apply(6, &Entry::normal(6, 1, KvOp::put("a", "9")))
            .unwrap();
        assert_eq!(r.range_op_counts("a", "b"), vec![("a".to_string(), 1)]);
    }

    /// §50.16: Gc resets the transient load counters and compacts dedup marks a
    /// fence covers, without breaking exactly-once — a replay at or below the
    /// fence is still skipped, a newer forward still applies.
    #[test]
    fn gc_compacts_dedup_and_preserves_exactly_once() {
        let mut sm = KvStateMachine::new();
        sm.apply(1, &Entry::normal(1, 1, KvOp::put("a", "1")))
            .unwrap();
        let fwd = |i: u64, op: KvOp| {
            Entry::normal(
                i,
                1,
                KvOp::Forwarded {
                    source: 7,
                    src_index: i,
                    op: Box::new(op),
                }
                .encode(),
            )
        };
        // A data forward of "o" at 8, then a fence at 10 covering [m,z).
        sm.apply(
            2,
            &fwd(
                8,
                KvOp::Add {
                    key: "o".into(),
                    delta: 1,
                },
            ),
        )
        .unwrap();
        sm.apply(
            3,
            &fwd(
                10,
                KvOp::ReplaceRange {
                    start: "m".into(),
                    end: "z".into(),
                    pairs: vec![("n".into(), "5".into())],
                },
            ),
        )
        .unwrap();
        assert_eq!(sm.get("o"), None, "fence removed the stale key");
        assert_eq!(sm.get("n").as_deref(), Some("5"));
        // Gc: counters reset, redundant per-key marks (≤ fence) compacted.
        sm.apply(4, &Entry::normal(4, 1, KvOp::Gc.encode()))
            .unwrap();
        assert!(sm.range_op_counts("", "").is_empty(), "counters reset");
        // Replays at or below the fence are still skipped (no resurrection).
        sm.apply(
            5,
            &fwd(
                8,
                KvOp::Add {
                    key: "o".into(),
                    delta: 1,
                },
            ),
        )
        .unwrap();
        assert_eq!(sm.get("o"), None, "replay below fence skipped");
        sm.apply(
            6,
            &fwd(
                10,
                KvOp::Add {
                    key: "n".into(),
                    delta: 1,
                },
            ),
        )
        .unwrap();
        assert_eq!(sm.get("n").as_deref(), Some("5"), "fence replay skipped");
        // A newer forward still applies and re-baselines the counters.
        sm.apply(
            7,
            &fwd(
                11,
                KvOp::Add {
                    key: "o".into(),
                    delta: 1,
                },
            ),
        )
        .unwrap();
        assert_eq!(sm.get("o").as_deref(), Some("1"), "newer forward applies");
        assert_eq!(sm.range_op_counts("o", "p"), vec![("o".to_string(), 1)]);
        // Gc roundtrips through encode/decode.
        assert_eq!(KvOp::decode(&KvOp::Gc.encode()), Some(KvOp::Gc));
    }

    /// §50.16 memory monitoring: the `dedup_entries` gauge tracks the forwarded
    /// dedup table and shrinks when Gc compacts fence-covered marks.
    #[test]
    fn dedup_entries_gauge_tracks_forwarded_table() {
        let mut sm = KvStateMachine::new();
        let fwd = |i: u64, op: KvOp| {
            Entry::normal(
                i,
                1,
                KvOp::Forwarded {
                    source: 7,
                    src_index: i,
                    op: Box::new(op),
                }
                .encode(),
            )
        };
        assert_eq!(sm.dedup_entries(), 0);
        sm.apply(
            1,
            &fwd(
                1,
                KvOp::Put {
                    key: "a".into(),
                    value: "1".into(),
                },
            ),
        )
        .unwrap();
        sm.apply(
            2,
            &fwd(
                2,
                KvOp::Put {
                    key: "b".into(),
                    value: "2".into(),
                },
            ),
        )
        .unwrap();
        assert_eq!(sm.dedup_entries(), 2, "two forwarded keys, two marks");
        // A fence covering both keys lets Gc compact their marks.
        sm.apply(
            3,
            &fwd(
                3,
                KvOp::ReplaceRange {
                    start: "a".into(),
                    end: "z".into(),
                    pairs: vec![("a".into(), "1".into()), ("b".into(), "2".into())],
                },
            ),
        )
        .unwrap();
        sm.apply(4, &Entry::normal(4, 1, KvOp::Gc.encode()))
            .unwrap();
        assert_eq!(sm.dedup_entries(), 0, "fence-covered marks compacted");
    }

    /// Migration state survives a snapshot roundtrip (crash recovery, §50).
    #[test]
    fn migration_state_survives_snapshot() {
        let mut sm = KvStateMachine::new();
        sm.apply(1, &Entry::normal(1, 1, KvOp::put("n", "5")))
            .unwrap();
        sm.apply(
            2,
            &Entry::normal(
                2,
                1,
                KvOp::HandoverRange {
                    start: "m".into(),
                    end: "z".into(),
                    target: 2,
                    local: false,
                    reads: true,
                }
                .encode(),
            ),
        )
        .unwrap();
        sm.apply(
            3,
            &Entry::normal(
                3,
                1,
                KvOp::Forwarded {
                    source: 7,
                    src_index: 4,
                    op: Box::new(KvOp::Put {
                        key: "q".into(),
                        value: "1".into(),
                    }),
                }
                .encode(),
            ),
        )
        .unwrap();
        let snap = sm.snapshot();
        let mut restored = KvStateMachine::new();
        restored.restore(&snap);
        assert_eq!(restored.read_redirect("n"), Some(2));
        assert_eq!(restored.get("q").as_deref(), Some("1"));
        // The watermark survived: a replay of src_index 4 is skipped.
        restored
            .apply(
                4,
                &Entry::normal(
                    4,
                    1,
                    KvOp::Forwarded {
                        source: 7,
                        src_index: 4,
                        op: Box::new(KvOp::Put {
                            key: "q".into(),
                            value: "2".into(),
                        }),
                    }
                    .encode(),
                ),
            )
            .unwrap();
        assert_eq!(restored.get("q").as_deref(), Some("1"));
    }

    #[test]
    fn snapshot_roundtrip() {
        let mut sm = KvStateMachine::new();
        sm.apply(1, &Entry::normal(1, 1, KvOp::put("a", "1")))
            .unwrap();
        sm.apply(2, &Entry::normal(2, 1, KvOp::put("b", "2")))
            .unwrap();
        let snap = sm.snapshot();
        let mut restored = KvStateMachine::new();
        restored.restore(&snap);
        assert_eq!(restored.get("a").as_deref(), Some("1"));
        assert_eq!(restored.get("b").as_deref(), Some("2"));
    }

    /// The streaming writer produces exactly `snapshot`'s bytes, the
    /// streaming reader rebuilds the same table from them through a reader
    /// that hands out one byte at a time, and a truncated image keeps every
    /// pair that arrived — the same lenience as `restore`.
    #[test]
    fn streaming_snapshot_matches_whole_buffer() {
        use std::sync::Arc;
        use xraft_core::{SliceReader, SnapshotReader, VecSink};
        let mut sm = KvStateMachine::new();
        let big = "x".repeat(200_000);
        for i in 0..500u64 {
            let key = format!("k{:04}", i * 7 % 500);
            let val = if i % 50 == 0 {
                big.clone()
            } else {
                format!("v{i}")
            };
            sm.apply(i + 1, &Entry::normal(i + 1, 1, KvOp::put(key, val)))
                .unwrap();
        }
        let whole = sm.snapshot();
        let mut sink = VecSink::default();
        sm.snapshot_to(&mut sink).unwrap();
        assert_eq!(VecSink::finish(Box::new(sink)).unwrap(), whole);

        struct OneByte {
            inner: SliceReader,
        }
        impl SnapshotReader for OneByte {
            fn read(&mut self, buf: &mut [u8]) -> Result<usize> {
                let n = buf.len().min(1);
                self.inner.read(&mut buf[..n])
            }
        }
        let mut restored = KvStateMachine::new();
        let mut r = OneByte {
            inner: SliceReader::new(Arc::from(whole.clone())),
        };
        restored.restore_from(&mut r).unwrap();
        assert_eq!(restored.len(), sm.len());
        assert_eq!(restored.get("k0000").as_deref(), Some(big.as_str()));
        assert_eq!(restored.get("k0301"), sm.get("k0301"));

        // Cut mid-image: pairs that arrived are kept, nothing panics.
        let cut = &whole[..whole.len() * 2 / 3];
        let mut partial = KvStateMachine::new();
        partial
            .restore_from(&mut SliceReader::new(Arc::from(cut.to_vec())))
            .unwrap();
        assert!(partial.len() < sm.len() && !partial.is_empty());
        // Garbage length is refused, not allocated: one pair whose key claims
        // 4 GiB.
        let mut bad = KvStateMachine::new();
        let garbage = [0u8, 0, 0, 1, 0xff, 0xff, 0xff, 0xff, 1, 2, 3];
        assert!(bad
            .restore_from(&mut SliceReader::new(Arc::from(garbage.to_vec())))
            .is_err());
        // Empty and short images clear the table.
        let mut emptied = restored;
        emptied
            .restore_from(&mut SliceReader::new(Arc::from(vec![0u8; 2])))
            .unwrap();
        assert!(emptied.is_empty());
    }
}
