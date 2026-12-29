//! Automatic split/merge scheduler (§50.10): ties the pure shard planner
//! ([`crate::balance::plan_shards`]) to the migration executor.
//!
//! [`ShardScheduler::run_once`] samples the load and key count of a tenant's
//! ranges, plans split/merge moves, and executes them through
//! [`crate::migrate::split_range`] / [`crate::migrate::merge_range`] — online,
//! exactly once, with no downtime. Hysteresis is the planner's deadband
//! (`split_* > merge_*`); a per-range cooldown bounds churn; a range with a
//! migration in flight sits out the round.
//!
//! # Scope
//!
//! In-process: the scheduler runs on the process that leads every source group
//! of the tenant (the executor requires the source leader locally). Split
//! targets may be remote ([`MigGroup::Remote`], routed via `routes`); merges
//! target the predecessor, which is local here. A round aborts rather than
//! plan on a partial picture — the same safety rule as the leader controller.
//! Cluster-wide scheduling across remote source leaders (controller per-range
//! views + a remote executor trigger) is future work.
#![forbid(unsafe_code)]

use std::collections::HashMap;
use std::time::{Duration, Instant};

use xraft_core::Result;
use xraft_kv::{KvOp, KvStateMachine};

use crate::balance::{plan_shards, RangeView, ShardMove, ShardPlanOptions};
use crate::migrate::{
    merge_range, split_key, split_range, MigGroup, MigrateOptions, MigrationReport,
};
use crate::server::{GroupHandle, Server};

/// Knobs of the shard scheduler.
#[derive(Debug, Clone)]
pub struct ShardSchedulerOptions {
    /// Split/merge thresholds and bounds (the planner's deadband).
    pub plan: ShardPlanOptions,
    /// Window over which proposal counts are sampled to weigh the ranges.
    pub sample: Duration,
    /// Do not move a range again within this window after a move.
    pub cooldown: Duration,
    /// Executor knobs (step timeout, fence batch size).
    pub migrate: MigrateOptions,
    /// Moves executed at once. A parallel batch only holds moves with pairwise
    /// disjoint key intervals (the fine-grained range lock, §50.13), so two
    /// migrations never touch a shared key — even on the same source/target
    /// group. The meta group serializes boundary commits via raft.
    pub concurrent: usize,
    /// Propose a [`KvOp::Gc`] to each source group at the START of a round and
    /// wait for it to apply, before sampling (§50.16): reset transient load
    /// counters and compact fence-covered dedup marks, bounding memory. Doing it
    /// before (not after) the sample keeps a reset out of the sampling window, so
    /// the per-key load delta cannot be blinded (§50.11). Best-effort.
    pub gc: bool,
}

impl Default for ShardSchedulerOptions {
    fn default() -> Self {
        ShardSchedulerOptions {
            plan: ShardPlanOptions::default(),
            sample: Duration::from_millis(200),
            cooldown: Duration::from_secs(30),
            migrate: MigrateOptions::default(),
            concurrent: 2,
            gc: true,
        }
    }
}

/// What one scheduling round did.
#[derive(Debug, Clone, Default)]
pub struct ShardRound {
    /// Moves the planner decided.
    pub planned: Vec<ShardMove>,
    /// Moves that executed to Done.
    pub executed: Vec<ShardMove>,
    /// Moves the executor refused (a doomed step; the next round replans).
    pub refused: usize,
    /// Moves held back by cooldown or an in-flight migration.
    pub deferred: usize,
    /// Why the round decided nothing, if it aborted early.
    pub skipped: Option<&'static str>,
}

/// A stateful split/merge scheduler. Apart from the cooldown table it is
/// stateless, so it can be restarted at any time; running two at once over the
/// same tenant needs an external lock (like the leader controller).
pub struct ShardScheduler {
    opts: ShardSchedulerOptions,
    /// `(tenant, start) → when this scheduler last moved it`.
    moved: HashMap<(u64, Vec<u8>), Instant>,
}

impl ShardScheduler {
    pub fn new(opts: ShardSchedulerOptions) -> Self {
        ShardScheduler {
            opts,
            moved: HashMap::new(),
        }
    }

    /// One round: sample, plan, execute. `meta` is the meta group (local or
    /// remote); `idle` lists the groups a split may target, least loaded first;
    /// `routes` maps a remote group to the node leading it (seeds the migration
    /// channel; a `NotLeader` ack hint heals it thereafter).
    pub fn run_once(
        &mut self,
        server: &Server,
        meta: &MigGroup,
        tenant: u64,
        idle: &[u64],
        routes: &HashMap<u64, u64>,
    ) -> ShardRound {
        let mut round = ShardRound::default();
        let table = match meta.read_meta(&self.opts.migrate) {
            Ok(t) => t,
            Err(_) => {
                round.skipped = Some("meta unreadable");
                return round;
            }
        };
        let Some(t) = table.tenant(tenant) else {
            round.skipped = Some("unknown tenant");
            return round;
        };
        // (start, end, group) in key order; the last range runs to the end.
        let raw = t.shards.ranges();
        let mut ranges: Vec<(Vec<u8>, Vec<u8>, u64)> = Vec::new();
        for (i, (start, group)) in raw.iter().enumerate() {
            let end = raw.get(i + 1).map(|(s, _)| s.clone()).unwrap_or_default();
            ranges.push((start.clone(), end, *group));
        }
        // Safety: every source group must be led here, or the picture is partial.
        let mut handles: HashMap<u64, GroupHandle> = HashMap::new();
        for (_, _, g) in &ranges {
            if handles.contains_key(g) {
                continue;
            }
            match server.group(*g) {
                Some(h) if h.is_leader() => {
                    handles.insert(*g, h);
                }
                _ => {
                    round.skipped = Some("source group not led here");
                    return round;
                }
            }
        }
        // Bound the transient counters BEFORE sampling (§50.11 + §50.16). A Gc
        // resets op_counts, so it must land OUTSIDE the sampling window: a reset
        // between the first and last read would make `last - first` clamp to zero
        // and blind the scheduler to a hot range. Propose to every source group,
        // then wait for all to apply, so the whole window is post-reset and
        // reset-free. Best-effort: a failed Gc only skips the memory bound.
        if self.opts.gc {
            let mut gc_waits = Vec::new();
            for h in handles.values() {
                if let Ok(p) = h.propose(KvOp::Gc.encode()) {
                    gc_waits.push(p);
                }
            }
            for p in gc_waits {
                let _ = p.wait_timeout(self.opts.migrate.step_timeout);
            }
        }
        // Sample per-key data-op counts over the window (§50.11): read once,
        // sleep, read again. The delta summed over a range's keys is its precise
        // load — a hot range among cold ones on the same group is not diluted.
        let mut first: HashMap<(u64, String), u64> = HashMap::new();
        for (start, end, g) in &ranges {
            let (s, e) = (
                String::from_utf8(start.clone()).unwrap_or_default(),
                String::from_utf8(end.clone()).unwrap_or_default(),
            );
            let h = &handles[g];
            let counts = match h
                .read_as(move |sm: &KvStateMachine| sm.range_op_counts(&s, &e))
                .and_then(|r| r.wait_timeout(self.opts.migrate.step_timeout))
            {
                Ok((c, _)) => c,
                Err(_) => {
                    round.skipped = Some("range unreadable");
                    return round;
                }
            };
            for (k, c) in counts {
                first.insert((*g, k), c);
            }
        }
        std::thread::sleep(self.opts.sample);
        // Live key counts + the pairs a split needs for its median key, and the
        // precise per-range load from the op-count delta.
        let mut pairs: HashMap<Vec<u8>, Vec<(String, String)>> = HashMap::new();
        let mut views: Vec<RangeView> = Vec::new();
        for (start, end, g) in &ranges {
            let (s, e) = (
                String::from_utf8(start.clone()).unwrap_or_default(),
                String::from_utf8(end.clone()).unwrap_or_default(),
            );
            let h = &handles[g];
            let p = match h
                .read_as(move |sm: &KvStateMachine| sm.range_pairs(&s, &e))
                .and_then(|r| r.wait_timeout(self.opts.migrate.step_timeout))
            {
                Ok((p, _)) => p,
                Err(_) => {
                    round.skipped = Some("range unreadable");
                    return round;
                }
            };
            let (s, e) = (
                String::from_utf8(start.clone()).unwrap_or_default(),
                String::from_utf8(end.clone()).unwrap_or_default(),
            );
            let counts = match h
                .read_as(move |sm: &KvStateMachine| sm.range_op_counts(&s, &e))
                .and_then(|r| r.wait_timeout(self.opts.migrate.step_timeout))
            {
                Ok((c, _)) => c,
                Err(_) => {
                    round.skipped = Some("range unreadable");
                    return round;
                }
            };
            let load: u64 = counts
                .iter()
                .map(|(k, c)| c.saturating_sub(first.get(&(*g, k.clone())).copied().unwrap_or(0)))
                .sum();
            views.push(RangeView {
                start: start.clone(),
                end: end.clone(),
                group: *g,
                keys: p.len() as u64,
                load,
            });
            pairs.insert(start.clone(), p);
        }

        round.planned = plan_shards(&views, idle, &self.opts.plan);
        // A fresh meta read so an in-flight migration started since the sample
        // sits out this round rather than being raced.
        let fresh = meta.read_meta(&self.opts.migrate).unwrap_or(table);
        let now = Instant::now();
        // Prepare the eligible moves (cooldown and in-flight migrations sit out).
        struct Prepared {
            mv: ShardMove,
            start: Vec<u8>,
            end: Vec<u8>,
            source: GroupHandle,
            target: MigGroup,
            at: Option<Vec<u8>>,
        }
        let mut prepared: Vec<Prepared> = Vec::new();
        for mv in round.planned.clone() {
            let start = match &mv {
                ShardMove::Split { start, .. } | ShardMove::Merge { start, .. } => start.clone(),
            };
            if self
                .moved
                .get(&(tenant, start.clone()))
                .is_some_and(|t| now.duration_since(*t) < self.opts.cooldown)
            {
                round.deferred += 1;
                continue;
            }
            if fresh.migration(tenant, &start).is_some() {
                round.deferred += 1;
                continue;
            }
            let Some((_, end, src_group)) = ranges.iter().find(|(s, _, _)| *s == start) else {
                round.refused += 1;
                continue;
            };
            let Some(source) = handles.get(src_group) else {
                round.refused += 1;
                continue;
            };
            let to = match &mv {
                ShardMove::Split { to, .. } | ShardMove::Merge { to, .. } => *to,
            };
            let target = self.target(server, to, routes);
            let at = match &mv {
                ShardMove::Split { .. } => {
                    match pairs.get(&start).and_then(|p| {
                        split_key(p, &String::from_utf8(start.clone()).unwrap_or_default())
                    }) {
                        Some(k) => Some(k.into_bytes()),
                        None => {
                            round.refused += 1;
                            continue;
                        }
                    }
                }
                ShardMove::Merge { .. } => None,
            };
            prepared.push(Prepared {
                mv,
                start,
                end: end.clone(),
                source: source.clone(),
                target,
                at,
            });
        }
        // Batch by pairwise disjoint key intervals — the fine-grained range lock
        // (§50.13). All migration state is keyed by range start or by key, and
        // the state machine applies single-threaded, so two migrations of
        // disjoint intervals compose even on the same source/target group: their
        // migration entries, forwards, fences and meta records never touch a
        // shared key. Each batch runs in parallel; batches run serially.
        let concurrent = self.opts.concurrent.max(1);
        let mut batches: Vec<Vec<Prepared>> = Vec::new();
        for p in prepared {
            let idx = batches.iter().position(|b| {
                b.len() < concurrent
                    && b.iter()
                        .all(|o| ranges_disjoint(&o.start, &o.end, &p.start, &p.end))
            });
            match idx {
                Some(i) => batches[i].push(p),
                None => batches.push(vec![p]),
            }
        }
        let opts = self.opts.migrate.clone();
        for batch in batches {
            let results: Vec<(ShardMove, Vec<u8>, Result<MigrationReport>)> =
                std::thread::scope(|s| {
                    let spawned: Vec<_> = batch
                        .into_iter()
                        .map(|p| {
                            let meta = meta.clone();
                            let opts = opts.clone();
                            s.spawn(move || {
                                let r = match &p.mv {
                                    ShardMove::Split { .. } => split_range(
                                        &meta,
                                        &p.source,
                                        &p.target,
                                        tenant,
                                        &p.start,
                                        &p.end,
                                        p.at.as_deref().expect("split key prepared"),
                                        &opts,
                                    ),
                                    ShardMove::Merge { .. } => merge_range(
                                        &meta, &p.source, &p.target, tenant, &p.start, &p.end,
                                        &opts,
                                    ),
                                };
                                (p.mv, p.start, r)
                            })
                        })
                        .collect();
                    spawned
                        .into_iter()
                        .map(|h| h.join().expect("migration thread"))
                        .collect()
                });
            for (mv, start, r) in results {
                match r {
                    Ok(_) => {
                        self.moved.insert((tenant, start), Instant::now());
                        round.executed.push(mv);
                    }
                    Err(_) => round.refused += 1,
                }
            }
        }
        round
    }

    /// A target group handle: local if led here, else remote over the migration
    /// channel (seeding its route from `routes`).
    fn target(&self, server: &Server, to: u64, routes: &HashMap<u64, u64>) -> MigGroup {
        if let Some(h) = server.group(to) {
            if h.is_leader() {
                return MigGroup::Local(h);
            }
        }
        if let Some(&node) = routes.get(&to) {
            server.set_migration_route(to, node);
        }
        MigGroup::Remote(server.remote_group(to))
    }
}

/// Whether two half-open key intervals `[s1, e1)` and `[s2, e2)` are disjoint
/// (an empty end means "to the end of the key space"). This is the fine-grained
/// range lock (§50.13): disjoint intervals never share a key, so their
/// migrations compose even on a shared group. Adjacent intervals (`[a,b)` and
/// `[b,c)`) are disjoint.
fn ranges_disjoint(s1: &[u8], e1: &[u8], s2: &[u8], e2: &[u8]) -> bool {
    // `a < b` with an empty `b` standing for +infinity.
    let lt = |a: &[u8], b: &[u8]| b.is_empty() || a < b;
    // Overlap iff s1 < e2 && s2 < e1.
    !(lt(s1, e2) && lt(s2, e1))
}

#[cfg(test)]
mod tests {
    use super::ranges_disjoint;

    #[test]
    fn interval_disjointness() {
        // Adjacent half-open intervals are disjoint.
        assert!(ranges_disjoint(b"a", b"b", b"b", b"c"));
        assert!(ranges_disjoint(b"b", b"c", b"a", b"b"));
        // Overlapping intervals are not.
        assert!(!ranges_disjoint(b"a", b"c", b"b", b"d"));
        assert!(!ranges_disjoint(b"a", b"z", b"a", b"z"));
        // Containment is overlap.
        assert!(!ranges_disjoint(b"a", b"z", b"b", b"c"));
        // An empty end runs to infinity: two unbounded ranges always overlap.
        assert!(!ranges_disjoint(b"a", b"", b"b", b""));
        // A bounded range below an unbounded one is disjoint.
        assert!(ranges_disjoint(b"a", b"b", b"b", b""));
        assert!(!ranges_disjoint(b"a", b"c", b"b", b""));
        // The root interval overlaps everything.
        assert!(!ranges_disjoint(b"", b"", b"m", b"n"));
    }
}
