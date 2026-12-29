//! Leader placement across the groups a process hosts.
//!
//! [`plan`] is the decision and nothing else: given each group's leader, its
//! load and who may lead it, it returns the leadership transfers that even out
//! the load. A controller spanning several processes uses the same function on
//! views it collected itself. [`rebalance`] is the in-process executor: it
//! samples the groups a set of [`GroupHandle`]s drive, plans, and runs the
//! transfers a few at a time so a rack never switches every leader at once.
#![forbid(unsafe_code)]

use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use crate::server::GroupHandle;

/// One group as the balancer sees it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GroupView {
    pub group: u64,
    /// Node currently leading it.
    pub leader: u64,
    /// Weight of the group: proposals per sampling window, or any other unit
    /// the caller chooses, as long as it is comparable across groups.
    pub load: u64,
    /// Nodes allowed to lead it. A transfer to anyone else is refused by raft.
    pub voters: Vec<u64>,
}

/// Move leadership of `group` from one node to another.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Move {
    pub group: u64,
    pub from: u64,
    pub to: u64,
}

/// Even out `nodes` by moving groups off the most loaded node onto the least
/// loaded one that may lead them, at most `max_moves` times.
///
/// A move is only made when it strictly reduces the spread: a group heavier
/// than the gap between the two nodes would just overshoot. Ties are broken by
/// id, so the same views always produce the same plan.
pub fn plan(groups: &[GroupView], nodes: &[u64], max_moves: usize) -> Vec<Move> {
    let mut load: BTreeMap<u64, u64> = nodes.iter().map(|n| (*n, 0)).collect();
    let mut leader: BTreeMap<u64, u64> = BTreeMap::new();
    for g in groups {
        if let Some(l) = load.get_mut(&g.leader) {
            *l += g.load;
        }
        leader.insert(g.group, g.leader);
    }
    let mut moves = Vec::new();
    while moves.len() < max_moves {
        // Heaviest node; the lightest first among equals.
        let Some(from) = load
            .iter()
            .max_by(|a, b| a.1.cmp(b.1).then(b.0.cmp(a.0)))
            .map(|(n, _)| *n)
        else {
            break;
        };
        let mut targets: Vec<u64> = load.keys().copied().collect();
        targets.sort_by_key(|n| (load[n], *n));
        let mut chosen = None;
        for to in targets {
            if to == from {
                continue;
            }
            let gap = load[&from] - load[&to];
            if gap == 0 {
                break;
            }
            // The heaviest group that still fits inside the gap.
            let mut best: Option<&GroupView> = None;
            for g in groups {
                if leader[&g.group] != from || !g.voters.contains(&to) {
                    continue;
                }
                if g.load == 0 || g.load >= gap {
                    continue;
                }
                if best.map_or(true, |b| {
                    g.load > b.load || (g.load == b.load && g.group < b.group)
                }) {
                    best = Some(g);
                }
            }
            if let Some(g) = best {
                chosen = Some((
                    Move {
                        group: g.group,
                        from,
                        to,
                    },
                    g.load,
                ));
                break;
            }
        }
        let Some((mv, weight)) = chosen else {
            break;
        };
        *load.get_mut(&from).expect("node") -= weight;
        *load.get_mut(&mv.to).expect("node") += weight;
        leader.insert(mv.group, mv.to);
        moves.push(mv);
    }
    moves
}

/// Knobs of the in-process executor.
#[derive(Debug, Clone)]
pub struct BalanceOptions {
    /// Window over which proposal counts are sampled to weigh the groups.
    pub sample: Duration,
    /// Transfers issued at once. Leadership transfer briefly pauses proposals
    /// for the group, so a rack switches a few at a time, not all.
    pub concurrent: usize,
    /// Upper bound on transfers in one call.
    pub max_moves: usize,
    /// How long to wait for a batch to take effect before issuing the next.
    pub settle: Duration,
}

impl Default for BalanceOptions {
    fn default() -> Self {
        BalanceOptions {
            sample: Duration::from_millis(200),
            concurrent: 2,
            max_moves: 16,
            settle: Duration::from_secs(1),
        }
    }
}

/// What one node carries: how many groups it leads and their total weight.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NodeLoad {
    pub node: u64,
    pub groups: usize,
    pub load: u64,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Report {
    /// Transfers that took effect.
    pub moves: Vec<Move>,
    /// Transfers raft refused (leadership moved, target not a voter, a change
    /// in flight). The next call plans again from the new state.
    pub refused: usize,
    pub before: Vec<NodeLoad>,
    pub after: Vec<NodeLoad>,
}

/// Balance the groups these nodes host. `nodes[i]` is every group handle of one
/// process; the node id is taken from the handles themselves.
pub fn rebalance(nodes: &[Vec<GroupHandle>], opts: &BalanceOptions) -> Report {
    let mut by_node: BTreeMap<u64, BTreeMap<u64, GroupHandle>> = BTreeMap::new();
    for handles in nodes {
        for h in handles {
            by_node
                .entry(h.id())
                .or_default()
                .insert(h.group(), h.clone());
        }
    }
    let ids: Vec<u64> = by_node.keys().copied().collect();
    let sample = |by: &BTreeMap<u64, BTreeMap<u64, GroupHandle>>| -> BTreeMap<(u64, u64), u64> {
        by.iter()
            .flat_map(|(n, gs)| {
                gs.iter()
                    .map(move |(g, h)| ((*n, *g), h.metrics().proposals))
            })
            .collect()
    };
    let first = sample(&by_node);
    std::thread::sleep(opts.sample);
    let second = sample(&by_node);

    let mut groups = Vec::new();
    for (node, gs) in &by_node {
        for (g, h) in gs {
            if !h.is_leader() {
                continue;
            }
            let Some(m) = h.membership() else {
                continue;
            };
            groups.push(GroupView {
                group: *g,
                leader: *node,
                load: second[&(*node, *g)].saturating_sub(first[&(*node, *g)]),
                voters: m.all_voters(),
            });
        }
    }
    let before = tally(&by_node, &groups);
    let planned = plan(&groups, &ids, opts.max_moves);
    let weight: BTreeMap<u64, u64> = groups.iter().map(|g| (g.group, g.load)).collect();

    let mut report = Report {
        moves: Vec::new(),
        refused: 0,
        before,
        after: Vec::new(),
    };
    for batch in planned.chunks(opts.concurrent.max(1)) {
        let mut issued = Vec::new();
        for mv in batch {
            let Some(h) = by_node.get(&mv.from).and_then(|gs| gs.get(&mv.group)) else {
                report.refused += 1;
                continue;
            };
            match h.transfer_leader(mv.to) {
                Ok(()) => issued.push(*mv),
                Err(_) => report.refused += 1,
            }
        }
        let t = Instant::now();
        loop {
            let pending = issued.iter().any(|mv| {
                by_node
                    .get(&mv.to)
                    .and_then(|gs| gs.get(&mv.group))
                    .is_some_and(|h| h.leader_id() != Some(mv.to))
            });
            if !pending || t.elapsed() >= opts.settle {
                break;
            }
            std::thread::sleep(Duration::from_millis(2));
        }
        for mv in issued {
            let landed = by_node
                .get(&mv.to)
                .and_then(|gs| gs.get(&mv.group))
                .is_some_and(|h| h.leader_id() == Some(mv.to));
            if landed {
                report.moves.push(mv);
            } else {
                report.refused += 1;
            }
        }
    }
    // Re-read placement: a transfer may have been overtaken by an election.
    let mut now = Vec::new();
    for (node, gs) in &by_node {
        for (g, h) in gs {
            if h.is_leader() {
                now.push(GroupView {
                    group: *g,
                    leader: *node,
                    load: weight.get(g).copied().unwrap_or(0),
                    voters: Vec::new(),
                });
            }
        }
    }
    report.after = tally(&by_node, &now);
    report
}

fn tally(
    by_node: &BTreeMap<u64, BTreeMap<u64, GroupHandle>>,
    groups: &[GroupView],
) -> Vec<NodeLoad> {
    by_node
        .keys()
        .map(|n| {
            let led: Vec<&GroupView> = groups.iter().filter(|g| g.leader == *n).collect();
            NodeLoad {
                node: *n,
                groups: led.len(),
                load: led.iter().map(|g| g.load).sum(),
            }
        })
        .collect()
}

/// One range of a tenant's shard map as the split/merge planner sees it (§50).
/// `load` is the range's share of the group's proposal delta — the caller
/// attributes it (evenly, or by key sampling); the planner only compares.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RangeView {
    pub start: Vec<u8>,
    /// Empty = to the end of the key space.
    pub end: Vec<u8>,
    pub group: u64,
    /// Keys in the range.
    pub keys: u64,
    /// Proposals per sampling window attributable to the range.
    pub load: u64,
}

/// Knobs of the split/merge planner (§50.2). Hysteresis is the caller's job:
/// keep `split_load > merge_load` and `split_keys > merge_keys` by a deadband,
/// or a range oscillates between splitting and merging. A per-range cooldown
/// (like [`crate::controller::ControllerOptions::cooldown`]) bounds churn.
#[derive(Debug, Clone)]
pub struct ShardPlanOptions {
    /// A range larger than this *and* hotter than `split_load` splits.
    pub split_keys: u64,
    pub split_load: u64,
    /// A range smaller than this *and* colder than `merge_load` merges into
    /// its predecessor.
    pub merge_keys: u64,
    pub merge_load: u64,
    /// Never merge below this range count (the root range never merges).
    pub min_ranges: usize,
    /// Upper bound on moves in one plan.
    pub max_moves: usize,
}

impl Default for ShardPlanOptions {
    fn default() -> Self {
        ShardPlanOptions {
            split_keys: 100_000,
            split_load: 1_000,
            merge_keys: 1_000,
            merge_load: 10,
            min_ranges: 2,
            max_moves: 4,
        }
    }
}

/// A shard-map change the planner decided (§50). Data movement is a separate
/// step: a split first assigns the suffix to the *source* (a boundary with
/// unchanged routing), then migrates it to `to`; a merge migrates the range to
/// the predecessor's group, then removes the boundary.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ShardMove {
    /// Split the range starting at `start`; the suffix moves to `to`. The
    /// split key itself is the executor's choice (the median key).
    Split { start: Vec<u8>, to: u64 },
    /// Merge the range starting at `start` into its predecessor on `to`.
    Merge { start: Vec<u8>, to: u64 },
}

/// Decide split/merge moves over one tenant's ranges (§50.2). Pure and
/// deterministic: splits first (hottest large range first, ties by start),
/// then merges (key order), bounded by `max_moves`. `idle` lists the groups a
/// split may target, least loaded first; a group already chosen this round is
/// not chosen again. The root range never merges; a range that just split is
/// not merged in the same plan.
pub fn plan_shards(ranges: &[RangeView], idle: &[u64], opts: &ShardPlanOptions) -> Vec<ShardMove> {
    let mut moves = Vec::new();
    let mut count = ranges.len();
    let mut split_starts: Vec<Vec<u8>> = Vec::new();
    let mut used: Vec<u64> = Vec::new();
    // Splits: hottest large range first.
    let mut hot: Vec<&RangeView> = ranges
        .iter()
        .filter(|r| r.keys > opts.split_keys && r.load > opts.split_load)
        .collect();
    hot.sort_by(|a, b| b.load.cmp(&a.load).then(a.start.cmp(&b.start)));
    for r in hot {
        if moves.len() >= opts.max_moves {
            return moves;
        }
        let Some(to) = idle
            .iter()
            .find(|g| **g != r.group && !used.contains(g))
            .copied()
        else {
            continue;
        };
        used.push(to);
        split_starts.push(r.start.clone());
        count += 1;
        moves.push(ShardMove::Split {
            start: r.start.clone(),
            to,
        });
    }
    // Merges: cold small ranges into their predecessor, key order.
    for (i, r) in ranges.iter().enumerate() {
        if moves.len() >= opts.max_moves {
            break;
        }
        if i == 0 || count <= opts.min_ranges {
            continue; // the root range never merges
        }
        if split_starts.contains(&r.start) {
            continue;
        }
        if r.keys >= opts.merge_keys || r.load >= opts.merge_load {
            continue;
        }
        let pred = &ranges[i - 1];
        count -= 1;
        moves.push(ShardMove::Merge {
            start: r.start.clone(),
            to: pred.group,
        });
    }
    moves
}

#[cfg(test)]
mod tests {
    use super::*;

    fn view(group: u64, leader: u64, load: u64) -> GroupView {
        GroupView {
            group,
            leader,
            load,
            voters: vec![1, 2, 3],
        }
    }

    fn spread(groups: &[GroupView], nodes: &[u64], moves: &[Move]) -> u64 {
        let mut load: BTreeMap<u64, u64> = nodes.iter().map(|n| (*n, 0)).collect();
        for g in groups {
            let to = moves
                .iter()
                .find(|m| m.group == g.group)
                .map_or(g.leader, |m| m.to);
            *load.get_mut(&to).unwrap() += g.load;
        }
        load.values().max().unwrap() - load.values().min().unwrap()
    }

    #[test]
    fn an_even_cluster_is_left_alone() {
        let groups = vec![view(1, 1, 10), view(2, 2, 10), view(3, 3, 10)];
        assert!(plan(&groups, &[1, 2, 3], 8).is_empty());
    }

    #[test]
    fn a_pile_of_groups_is_spread_over_the_idle_nodes() {
        let groups: Vec<GroupView> = (1..=6).map(|g| view(g, 1, 10)).collect();
        let moves = plan(&groups, &[1, 2, 3], 8);
        assert_eq!(moves.len(), 4, "six groups over three nodes: {moves:?}");
        assert_eq!(spread(&groups, &[1, 2, 3], &moves), 0);
        assert!(moves.iter().all(|m| m.from == 1));
        // Deterministic: the same views plan the same moves.
        assert_eq!(moves, plan(&groups, &[1, 2, 3], 8));
    }

    #[test]
    fn a_move_never_overshoots_the_gap() {
        // One heavy group and nothing else: moving it just swaps the problem.
        let groups = vec![view(1, 1, 100)];
        assert!(plan(&groups, &[1, 2, 3], 8).is_empty());
        // Two groups that cannot be split evenly: the spread ends at their
        // difference, not worse.
        let groups = vec![view(1, 1, 6), view(2, 1, 4)];
        let moves = plan(&groups, &[1, 2], 8);
        assert_eq!(
            moves,
            vec![Move {
                group: 1,
                from: 1,
                to: 2
            }]
        );
        assert_eq!(spread(&groups, &[1, 2], &moves), 2);
    }

    #[test]
    fn only_voters_of_the_group_are_targets() {
        let mut heavy = view(1, 1, 10);
        heavy.voters = vec![1, 3];
        let groups = vec![heavy, view(2, 1, 10), view(3, 1, 10)];
        let moves = plan(&groups, &[1, 2, 3], 8);
        assert_eq!(spread(&groups, &[1, 2, 3], &moves), 0);
        let m1 = moves.iter().find(|m| m.group == 1).expect("group 1 moved");
        assert_eq!(m1.to, 3, "node 2 is not a voter of group 1");
        assert!(moves.iter().all(|m| m.to != 1));
    }

    #[test]
    fn max_moves_bounds_the_plan() {
        let groups: Vec<GroupView> = (1..=12).map(|g| view(g, 1, 1)).collect();
        assert_eq!(plan(&groups, &[1, 2, 3], 3).len(), 3);
    }

    #[test]
    fn idle_groups_do_not_move() {
        let groups: Vec<GroupView> = (1..=6).map(|g| view(g, 1, 0)).collect();
        assert!(plan(&groups, &[1, 2, 3], 8).is_empty());
    }

    fn range(start: &[u8], end: &[u8], group: u64, keys: u64, load: u64) -> RangeView {
        RangeView {
            start: start.to_vec(),
            end: end.to_vec(),
            group,
            keys,
            load,
        }
    }

    #[test]
    fn a_hot_large_range_splits_to_the_idle_group() {
        let ranges = vec![
            range(b"", b"m", 1, 10, 0),
            range(b"m", b"", 1, 200_000, 5_000),
        ];
        let opts = ShardPlanOptions::default();
        let moves = plan_shards(&ranges, &[2, 3], &opts);
        assert_eq!(
            moves,
            vec![ShardMove::Split {
                start: b"m".to_vec(),
                to: 2
            }]
        );
        // Deterministic; the source group is never its own split target.
        assert_eq!(moves, plan_shards(&ranges, &[2, 3], &opts));
        assert!(plan_shards(&ranges, &[1], &opts).is_empty());
    }

    #[test]
    fn a_cold_small_range_merges_into_its_predecessor() {
        let ranges = vec![
            range(b"", b"m", 1, 10, 0),
            range(b"m", b"z", 2, 5, 0),
            range(b"z", b"", 3, 10, 0),
        ];
        let opts = ShardPlanOptions {
            min_ranges: 2,
            ..Default::default()
        };
        let moves = plan_shards(&ranges, &[], &opts);
        assert_eq!(
            moves,
            vec![ShardMove::Merge {
                start: b"m".to_vec(),
                to: 1
            }]
        );
        // min_ranges floors the merge: two ranges stay two.
        let two = vec![range(b"", b"m", 1, 10, 0), range(b"m", b"", 2, 5, 0)];
        assert!(plan_shards(&two, &[], &opts).is_empty());
        // The root never merges even when cold and small.
        let root_cold = vec![
            range(b"", b"m", 1, 1, 0),
            range(b"m", b"", 2, 200_000, 5_000),
        ];
        let moves = plan_shards(&root_cold, &[], &opts);
        assert!(moves.iter().all(|m| matches!(m, ShardMove::Split { .. })));
    }

    #[test]
    fn the_deadband_between_thresholds_plans_nothing() {
        // Between merge and split thresholds on both dimensions: no churn.
        let ranges = vec![range(b"", b"m", 1, 10, 0), range(b"m", b"", 1, 50_000, 500)];
        assert!(plan_shards(&ranges, &[2], &ShardPlanOptions::default()).is_empty());
    }

    #[test]
    fn max_moves_bounds_the_shard_plan() {
        let ranges: Vec<RangeView> = (0..8)
            .map(|i| {
                let start = vec![b'a' + i as u8];
                range(&start, b"", 1, 200_000, 5_000)
            })
            .collect();
        let opts = ShardPlanOptions {
            max_moves: 2,
            ..Default::default()
        };
        assert_eq!(plan_shards(&ranges, &[2, 3, 4], &opts).len(), 2);
    }
}
