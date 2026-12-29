//! Automatic split/merge scheduler (§50.10): hot large ranges split to idle
//! groups, cold small ranges merge into their predecessor, the deadband and
//! cooldown prevent churn, an in-flight migration sits out a round, and a
//! split target may be remote.
#![cfg(feature = "migration")]
#![forbid(unsafe_code)]

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use xraft_core::{Config, NullTransport, Transport};
use xraft_kv::{KvOp, KvStateMachine};
use xraft_runtime::balance::ShardPlanOptions;
use xraft_runtime::migrate::{MigGroup, MigrateOptions};
use xraft_runtime::scheduler::{ShardScheduler, ShardSchedulerOptions};
use xraft_runtime::{
    GroupHandle, MetaOp, MetaTable, Quota, Server, ServerConfig, ShardOp, TransportFactory,
};
use xraft_transport::{BoundTransport, TcpTransportConfig};

fn factory() -> TransportFactory {
    Box::new(|_| Ok(Arc::new(NullTransport) as Arc<dyn Transport>))
}

fn wait_leader(h: &GroupHandle) {
    let t = Instant::now();
    while !h.is_leader() {
        assert!(t.elapsed() < Duration::from_secs(10), "no leader");
        std::thread::sleep(Duration::from_millis(5));
    }
}

fn propose(h: &GroupHandle, payload: Vec<u8>) {
    h.propose(payload)
        .unwrap()
        .wait_timeout(Duration::from_secs(10))
        .unwrap();
}

fn route(meta: &GroupHandle, tenant: u64, key: &[u8]) -> u64 {
    let k = key.to_vec();
    meta.read_as(move |sm: &MetaTable| sm.route(tenant, &k))
        .unwrap()
        .wait_timeout(Duration::from_secs(10))
        .unwrap()
        .0
}

fn kv_len(h: &GroupHandle, start: &str, end: &str) -> usize {
    let (s, e) = (start.to_string(), end.to_string());
    h.read_as(move |sm: &KvStateMachine| sm.range_pairs(&s, &e).len())
        .unwrap()
        .wait_timeout(Duration::from_secs(10))
        .unwrap()
        .0
}

struct Cluster {
    server: Server,
    meta: GroupHandle,
    g1: GroupHandle,
    g2: GroupHandle,
}

/// One process leading meta(0), group 1 and group 2; tenant 10 with two ranges
/// both on group 1: the root `["", "m")` and the suffix `["m", "")`.
fn open_two() -> Cluster {
    let server = Server::start(
        ServerConfig {
            workers: 2,
            fsync_threads: 1,
            ..Default::default()
        },
        factory(),
    )
    .unwrap();
    let meta = server
        .open_group(
            0,
            Config::new(1, vec![1]),
            MetaTable::new(),
            Box::new(xraft_core::MemLogStore::new()),
            None,
        )
        .unwrap();
    let g1 = server
        .open_group(
            1,
            Config::new(1, vec![1]),
            KvStateMachine::new(),
            Box::new(xraft_core::MemLogStore::new()),
            None,
        )
        .unwrap();
    let g2 = server
        .open_group(
            2,
            Config::new(1, vec![1]),
            KvStateMachine::new(),
            Box::new(xraft_core::MemLogStore::new()),
            None,
        )
        .unwrap();
    for h in [&meta, &g1, &g2] {
        wait_leader(h);
    }
    propose(
        &meta,
        MetaOp::CreateTenant {
            id: 10,
            quota: Quota::unlimited(),
        }
        .encode(),
    );
    propose(
        &meta,
        MetaOp::Shard {
            tenant: 10,
            op: ShardOp::Assign {
                start: Vec::new(),
                group: 1,
            },
        }
        .encode(),
    );
    propose(
        &meta,
        MetaOp::Shard {
            tenant: 10,
            op: ShardOp::Assign {
                start: b"m".to_vec(),
                group: 1,
            },
        }
        .encode(),
    );
    Cluster {
        server,
        meta,
        g1,
        g2,
    }
}

/// A writer `Add`ing to a suffix key through group 1 until stopped: makes the
/// suffix range hot during the scheduler's sampling window.
fn spawn_writer(g1: GroupHandle, stop: Arc<AtomicBool>) -> std::thread::JoinHandle<()> {
    std::thread::spawn(move || {
        let deadline = Instant::now() + Duration::from_secs(30);
        while !stop.load(Ordering::SeqCst) && Instant::now() < deadline {
            if let Ok(p) = g1.propose(KvOp::add("m000", 1)) {
                let _ = p.wait_timeout(Duration::from_secs(10));
            }
        }
    })
}

fn opts(split_keys: u64) -> ShardSchedulerOptions {
    ShardSchedulerOptions {
        plan: ShardPlanOptions {
            split_keys,
            split_load: 50,
            merge_keys: 1_000,
            merge_load: 10,
            min_ranges: 2,
            max_moves: 4,
        },
        sample: Duration::from_millis(200),
        cooldown: Duration::from_secs(30),
        migrate: MigrateOptions::default(),
        concurrent: 1,
        gc: false,
    }
}

/// A writer `Add`ing to `key` through `g` until stopped.
fn spawn_add(
    g: GroupHandle,
    key: &'static str,
    stop: Arc<AtomicBool>,
) -> std::thread::JoinHandle<()> {
    std::thread::spawn(move || {
        let deadline = Instant::now() + Duration::from_secs(30);
        while !stop.load(Ordering::SeqCst) && Instant::now() < deadline {
            if let Ok(p) = g.propose(KvOp::add(key, 1)) {
                let _ = p.wait_timeout(Duration::from_secs(10));
            }
        }
    })
}

fn move_start(m: &xraft_runtime::balance::ShardMove) -> Vec<u8> {
    match m {
        xraft_runtime::balance::ShardMove::Split { start, .. }
        | xraft_runtime::balance::ShardMove::Merge { start, .. } => start.clone(),
    }
}

/// §50.10: a hot, large suffix range auto-splits to the idle group 2; routing
/// and data stay whole.
#[test]
fn hot_large_range_auto_splits() {
    let c = open_two();
    for i in 0..200 {
        propose(&c.g1, KvOp::put(format!("m{i:03}"), format!("v{i}")));
    }
    propose(&c.g1, KvOp::put("a", "1"));
    let stop = Arc::new(AtomicBool::new(false));
    let writer = spawn_writer(c.g1.clone(), stop.clone());
    std::thread::sleep(Duration::from_millis(100));
    let mut sched = ShardScheduler::new(opts(100));
    let mg = MigGroup::local(c.meta.clone());
    let round = sched.run_once(&c.server, &mg, 10, &[2], &HashMap::new());
    stop.store(true, Ordering::SeqCst);
    writer.join().unwrap();
    assert_eq!(round.skipped, None, "{round:?}");
    assert!(
        round
            .executed
            .iter()
            .any(|m| matches!(m, xraft_runtime::balance::ShardMove::Split { to: 2, .. })),
        "split to group 2 executed: {round:?}"
    );
    assert_eq!(route(&c.meta, 10, b"a"), 1, "root stays on 1");
    // The split moves the suffix at the median: the upper half goes to 2, the
    // lower half stays on 1.
    assert_eq!(route(&c.meta, 10, b"m199"), 2, "upper half routed to 2");
    assert_eq!(route(&c.meta, 10, b"m000"), 1, "lower half stays on 1");
    assert!(kv_len(&c.g2, "m", "") >= 90, "upper half data on 2");
    assert!(kv_len(&c.g1, "m", "") >= 90, "lower half data on 1");
    assert_eq!(
        kv_len(&c.g1, "m", "") + kv_len(&c.g2, "m", ""),
        200,
        "every key preserved across the split"
    );
    assert!(c.g1.error().is_none() && c.g2.error().is_none());
    c.server.shutdown().unwrap();
}

/// §50.10: a cold, small middle range auto-merges into its predecessor; the
/// boundary disappears and the data lands on the predecessor.
#[test]
fn cold_small_range_auto_merges() {
    let c = open_two();
    // Three ranges: root["",m) g1, middle[m,z) g2, tail[z,"") g1.
    propose(
        &c.meta,
        MetaOp::Shard {
            tenant: 10,
            op: ShardOp::Assign {
                start: b"m".to_vec(),
                group: 2,
            },
        }
        .encode(),
    );
    propose(
        &c.meta,
        MetaOp::Shard {
            tenant: 10,
            op: ShardOp::Assign {
                start: b"z".to_vec(),
                group: 1,
            },
        }
        .encode(),
    );
    for k in ["a", "b"] {
        propose(&c.g1, KvOp::put(k, "1"));
    }
    for k in ["m", "n"] {
        propose(&c.g2, KvOp::put(k, "2"));
    }
    for k in ["z", "zz"] {
        propose(&c.g1, KvOp::put(k, "3"));
    }
    let mut sched = ShardScheduler::new(opts(100_000));
    let mg = MigGroup::local(c.meta.clone());
    let round = sched.run_once(&c.server, &mg, 10, &[], &HashMap::new());
    assert_eq!(round.skipped, None, "{round:?}");
    assert!(
        round
            .executed
            .iter()
            .any(|m| matches!(m, xraft_runtime::balance::ShardMove::Merge { to: 1, .. })),
        "merge into 1 executed: {round:?}"
    );
    assert_eq!(route(&c.meta, 10, b"m"), 1, "boundary removed");
    assert_eq!(kv_len(&c.g2, "", ""), 0, "middle cleared from 2");
    assert_eq!(kv_len(&c.g1, "m", "z"), 2, "middle data on 1");
    c.server.shutdown().unwrap();
}

/// §50.10: between the merge and split thresholds the planner decides nothing —
/// the deadband against sampling noise.
#[test]
fn deadband_plans_nothing() {
    let c = open_two();
    // One range with keys/load between the thresholds: no split, root no merge.
    for i in 0..50_000u64 {
        // A modest key count above merge_keys but below split_keys is enough;
        // use 2000 keys and no load so neither threshold trips.
        if i >= 2000 {
            break;
        }
        propose(&c.g1, KvOp::put(format!("m{i:05}"), "v"));
    }
    let mut sched = ShardScheduler::new(opts(100_000));
    let mg = MigGroup::local(c.meta.clone());
    let round = sched.run_once(&c.server, &mg, 10, &[2], &HashMap::new());
    assert_eq!(round.skipped, None);
    assert!(round.planned.is_empty(), "deadband: {round:?}");
    assert!(round.executed.is_empty());
    c.server.shutdown().unwrap();
}

/// §50.10: a range moved this round sits out the next within the cooldown.
#[test]
fn cooldown_defers_a_second_move() {
    let c = open_two();
    for i in 0..200 {
        propose(&c.g1, KvOp::put(format!("m{i:03}"), format!("v{i}")));
    }
    let stop = Arc::new(AtomicBool::new(false));
    let writer = spawn_writer(c.g1.clone(), stop.clone());
    std::thread::sleep(Duration::from_millis(100));
    let mut sched = ShardScheduler::new(opts(50));
    let mg = MigGroup::local(c.meta.clone());
    let r1 = sched.run_once(&c.server, &mg, 10, &[2], &HashMap::new());
    assert!(!r1.executed.is_empty(), "first move: {r1:?}");
    let moved_start = move_start(&r1.executed[0]);
    let r2 = sched.run_once(&c.server, &mg, 10, &[2], &HashMap::new());
    stop.store(true, Ordering::SeqCst);
    writer.join().unwrap();
    assert!(
        r2.executed.iter().all(|m| move_start(m) != moved_start),
        "cooldown holds the range: {r2:?}"
    );
    c.server.shutdown().unwrap();
}

/// §50.10: a range with a migration in flight sits out the round.
#[test]
fn in_flight_migration_defers() {
    let c = open_two();
    for i in 0..200 {
        propose(&c.g1, KvOp::put(format!("m{i:03}"), format!("v{i}")));
    }
    // Register a migration of the suffix without driving it to Done.
    propose(
        &c.meta,
        MetaOp::Migration {
            tenant: 10,
            op: xraft_runtime::MigrationOp::Begin {
                start: b"m".to_vec(),
                end: Vec::new(),
                source: 1,
                target: 2,
            },
        }
        .encode(),
    );
    let stop = Arc::new(AtomicBool::new(false));
    let writer = spawn_writer(c.g1.clone(), stop.clone());
    std::thread::sleep(Duration::from_millis(100));
    let mut sched = ShardScheduler::new(opts(100));
    let mg = MigGroup::local(c.meta.clone());
    let round = sched.run_once(&c.server, &mg, 10, &[2], &HashMap::new());
    stop.store(true, Ordering::SeqCst);
    writer.join().unwrap();
    assert!(round.executed.is_empty(), "in-flight sits out: {round:?}");
    assert!(round.deferred >= 1, "deferred: {round:?}");
    c.server.shutdown().unwrap();
}

/// §50.10: the scheduler splits a hot range to a **remote** idle group. Meta and
/// the source live on node 1; the idle target on node 2, reached over the
/// migration channel via `routes`.
#[test]
fn hot_range_auto_splits_to_remote_target() {
    let net_cfg = TcpTransportConfig {
        connect_backoff: Duration::from_millis(20),
        capability_ttl: Duration::from_millis(200),
        ..Default::default()
    };
    let b1 = BoundTransport::bind(1, "127.0.0.1:0".parse().unwrap(), net_cfg.clone()).unwrap();
    let a1 = b1.local_addr();
    let b2 = BoundTransport::bind(2, "127.0.0.1:0".parse().unwrap(), net_cfg).unwrap();
    let a2 = b2.local_addr();
    let f1: TransportFactory =
        Box::new(move |sink| Ok(b1.start(vec![(2, a2)], sink)? as Arc<dyn Transport>));
    let f2: TransportFactory =
        Box::new(move |sink| Ok(b2.start(vec![(1, a1)], sink)? as Arc<dyn Transport>));
    let s1 = Server::start(
        ServerConfig {
            workers: 2,
            fsync_threads: 1,
            ..Default::default()
        },
        f1,
    )
    .unwrap();
    let s2 = Server::start(
        ServerConfig {
            workers: 2,
            fsync_threads: 1,
            ..Default::default()
        },
        f2,
    )
    .unwrap();
    let meta = s1
        .open_group(
            0,
            Config::new(1, vec![1]),
            MetaTable::new(),
            Box::new(xraft_core::MemLogStore::new()),
            None,
        )
        .unwrap();
    let g1 = s1
        .open_group(
            1,
            Config::new(1, vec![1]),
            KvStateMachine::new(),
            Box::new(xraft_core::MemLogStore::new()),
            None,
        )
        .unwrap();
    let g2 = s2
        .open_group(
            2,
            Config::new(2, vec![2]),
            KvStateMachine::new(),
            Box::new(xraft_core::MemLogStore::new()),
            None,
        )
        .unwrap();
    for h in [&meta, &g1, &g2] {
        wait_leader(h);
    }
    propose(
        &meta,
        MetaOp::CreateTenant {
            id: 10,
            quota: Quota::unlimited(),
        }
        .encode(),
    );
    propose(
        &meta,
        MetaOp::Shard {
            tenant: 10,
            op: ShardOp::Assign {
                start: Vec::new(),
                group: 1,
            },
        }
        .encode(),
    );
    propose(
        &meta,
        MetaOp::Shard {
            tenant: 10,
            op: ShardOp::Assign {
                start: b"m".to_vec(),
                group: 1,
            },
        }
        .encode(),
    );
    for i in 0..200 {
        propose(&g1, KvOp::put(format!("m{i:03}"), format!("v{i}")));
    }
    let stop = Arc::new(AtomicBool::new(false));
    let writer = spawn_writer(g1.clone(), stop.clone());
    std::thread::sleep(Duration::from_millis(100));
    let mut sched = ShardScheduler::new(opts(100));
    let mg = MigGroup::local(meta.clone());
    let mut routes = HashMap::new();
    routes.insert(2u64, 2u64);
    let round = sched.run_once(&s1, &mg, 10, &[2], &routes);
    stop.store(true, Ordering::SeqCst);
    writer.join().unwrap();
    assert_eq!(round.skipped, None, "{round:?}");
    assert!(
        round
            .executed
            .iter()
            .any(|m| matches!(m, xraft_runtime::balance::ShardMove::Split { to: 2, .. })),
        "split to remote 2: {round:?}"
    );
    assert_eq!(route(&meta, 10, b"m199"), 2, "upper half on remote 2");
    assert!(kv_len(&g2, "m", "") >= 90, "upper half data on remote 2");
    assert!(s1.metrics().migration_forwards > 0, "cross-node forwards");
    assert!(g1.error().is_none() && g2.error().is_none());
    s1.shutdown().unwrap();
    s2.shutdown().unwrap();
}

/// §50.11: load is attributed per key, not spread evenly across a group's
/// ranges. A cold but large root range and a hot large suffix share group 1;
/// only the suffix splits. Even attribution would dilute the suffix's load and
/// (tie-breaking by start) split the cold root instead — this proves precision.
#[test]
fn precise_load_splits_only_the_hot_range() {
    let c = open_two();
    // Cold large root ["", "m"): many keys, no writes during the window.
    for i in 0..200 {
        propose(&c.g1, KvOp::put(format!("a{i:03}"), "cold"));
    }
    // Hot large suffix ["m", ""): many keys and a continuous writer.
    for i in 0..200 {
        propose(&c.g1, KvOp::put(format!("m{i:03}"), format!("v{i}")));
    }
    let stop = Arc::new(AtomicBool::new(false));
    let writer = spawn_writer(c.g1.clone(), stop.clone());
    std::thread::sleep(Duration::from_millis(100));
    let mut sched = ShardScheduler::new(opts(100));
    let mg = MigGroup::local(c.meta.clone());
    let round = sched.run_once(&c.server, &mg, 10, &[2], &HashMap::new());
    stop.store(true, Ordering::SeqCst);
    writer.join().unwrap();
    assert_eq!(round.skipped, None, "{round:?}");
    // The suffix split; the cold root did not.
    assert!(
        round.executed.iter().any(|m| matches!(m,
            xraft_runtime::balance::ShardMove::Split { start, to: 2, .. } if start.as_slice() == b"m")),
        "hot suffix split: {round:?}"
    );
    assert!(
        !round.executed.iter().any(|m| matches!(m,
            xraft_runtime::balance::ShardMove::Split { start, .. } if start.is_empty())),
        "cold root must not split: {round:?}"
    );
    assert_eq!(route(&c.meta, 10, b"a000"), 1, "cold root stays on 1");
    assert_eq!(route(&c.meta, 10, b"m199"), 2, "hot suffix upper half on 2");
    c.server.shutdown().unwrap();
}

/// §50.11 + §50.16: with gc enabled, the round-start Gc resets the load counters
/// BEFORE the sampling window, so the per-key delta still attributes the hot
/// suffix's load precisely. A reset landing INSIDE the window would clamp
/// `last - first` to zero and blind the scheduler to the hot range. The hot
/// suffix splits, the cold root does not, and a second gc round re-baselines
/// cleanly (no cross-round reset races the window).
#[test]
fn precise_load_with_gc_still_splits_hot_range() {
    let c = open_two();
    for i in 0..200 {
        propose(&c.g1, KvOp::put(format!("a{i:03}"), "cold"));
    }
    for i in 0..200 {
        propose(&c.g1, KvOp::put(format!("m{i:03}"), format!("v{i}")));
    }
    let stop = Arc::new(AtomicBool::new(false));
    let writer = spawn_writer(c.g1.clone(), stop.clone());
    std::thread::sleep(Duration::from_millis(100));
    let mut sched = ShardScheduler::new(ShardSchedulerOptions {
        gc: true,
        ..opts(100)
    });
    let mg = MigGroup::local(c.meta.clone());
    let round = sched.run_once(&c.server, &mg, 10, &[2], &HashMap::new());
    assert_eq!(round.skipped, None, "{round:?}");
    assert!(
        round.executed.iter().any(|m| matches!(m,
            xraft_runtime::balance::ShardMove::Split { start, to: 2, .. } if start.as_slice() == b"m")),
        "hot suffix split despite gc: {round:?}"
    );
    assert!(
        !round.executed.iter().any(|m| matches!(m,
            xraft_runtime::balance::ShardMove::Split { start, .. } if start.is_empty())),
        "cold root must not split: {round:?}"
    );
    // A second gc-enabled round resets at its own start and samples a clean
    // window; the prior round's Gc cannot land inside this one.
    let round2 = sched.run_once(&c.server, &mg, 10, &[2], &HashMap::new());
    stop.store(true, Ordering::SeqCst);
    writer.join().unwrap();
    assert_eq!(round2.skipped, None, "second gc round: {round2:?}");
    assert!(c.g1.error().is_none() && c.g2.error().is_none());
    c.server.shutdown().unwrap();
}

/// §50.12: two hot ranges on different source groups split to different idle
/// groups in one parallel batch (disjoint sources {1,2} and targets {3,4}).
/// Both complete online with data intact — multi-range parallel execution.
#[test]
fn two_ranges_split_in_parallel() {
    let server = Server::start(
        ServerConfig {
            workers: 2,
            fsync_threads: 1,
            ..Default::default()
        },
        factory(),
    )
    .unwrap();
    let meta = server
        .open_group(
            0,
            Config::new(1, vec![1]),
            MetaTable::new(),
            Box::new(xraft_core::MemLogStore::new()),
            None,
        )
        .unwrap();
    let mut groups = Vec::new();
    for g in 1..=4u64 {
        let h = server
            .open_group(
                g,
                Config::new(1, vec![1]),
                KvStateMachine::new(),
                Box::new(xraft_core::MemLogStore::new()),
                None,
            )
            .unwrap();
        wait_leader(&h);
        groups.push(h);
    }
    wait_leader(&meta);
    let (g1, g2, g3, g4) = (&groups[0], &groups[1], &groups[2], &groups[3]);
    propose(
        &meta,
        MetaOp::CreateTenant {
            id: 10,
            quota: Quota::unlimited(),
        }
        .encode(),
    );
    propose(
        &meta,
        MetaOp::Shard {
            tenant: 10,
            op: ShardOp::Assign {
                start: Vec::new(),
                group: 1,
            },
        }
        .encode(),
    );
    propose(
        &meta,
        MetaOp::Shard {
            tenant: 10,
            op: ShardOp::Assign {
                start: b"m".to_vec(),
                group: 2,
            },
        }
        .encode(),
    );
    // Root ["", m) on g1, suffix ["m", "") on g2 — both large.
    for i in 0..200 {
        propose(g1, KvOp::put(format!("a{i:03}"), format!("v{i}")));
        propose(g2, KvOp::put(format!("m{i:03}"), format!("v{i}")));
    }
    let stop = Arc::new(AtomicBool::new(false));
    let w1 = spawn_add(g1.clone(), "a000", stop.clone()); // hot root key
    let w2 = spawn_add(g2.clone(), "m000", stop.clone()); // hot suffix key
    std::thread::sleep(Duration::from_millis(100));
    let mut sched = ShardScheduler::new(ShardSchedulerOptions {
        concurrent: 2,
        ..opts(100)
    });
    let mg = MigGroup::local(meta.clone());
    let round = sched.run_once(&server, &mg, 10, &[3, 4], &HashMap::new());
    stop.store(true, Ordering::SeqCst);
    w1.join().unwrap();
    w2.join().unwrap();
    assert_eq!(round.skipped, None, "{round:?}");
    assert_eq!(round.executed.len(), 2, "both ranges moved: {round:?}");
    // The two idle groups {3,4} take the two upper halves (which range gets
    // which target depends on the sampled load order); lower halves stay.
    let ra = route(&meta, 10, b"a199");
    let rm = route(&meta, 10, b"m199");
    assert!(ra == 3 || ra == 4, "root upper half on an idle group: {ra}");
    assert!(
        rm == 3 || rm == 4,
        "suffix upper half on an idle group: {rm}"
    );
    assert_ne!(ra, rm, "distinct targets");
    assert_eq!(route(&meta, 10, b"a000"), 1, "root lower half stays on 1");
    assert_eq!(route(&meta, 10, b"m000"), 2, "suffix lower half stays on 2");
    assert!(
        kv_len(g3, "", "") + kv_len(g4, "", "") >= 180,
        "both upper halves landed on the idle groups"
    );
    assert!(groups.iter().all(|h| h.error().is_none()));
    server.shutdown().unwrap();
}

/// §50.13: the fine-grained range lock lets two disjoint ranges on the SAME
/// source group split in parallel. Group 1 owns ["",m) and ["m",""); the two
/// hot ranges split to idle groups 2 and 3 in one batch (same source, disjoint
/// intervals) — the old group-disjoint lock would have serialized them.
#[test]
fn same_group_disjoint_ranges_split_in_parallel() {
    let server = Server::start(
        ServerConfig {
            workers: 2,
            fsync_threads: 1,
            ..Default::default()
        },
        factory(),
    )
    .unwrap();
    let meta = server
        .open_group(
            0,
            Config::new(1, vec![1]),
            MetaTable::new(),
            Box::new(xraft_core::MemLogStore::new()),
            None,
        )
        .unwrap();
    let mut groups = Vec::new();
    for g in 1..=3u64 {
        let h = server
            .open_group(
                g,
                Config::new(1, vec![1]),
                KvStateMachine::new(),
                Box::new(xraft_core::MemLogStore::new()),
                None,
            )
            .unwrap();
        wait_leader(&h);
        groups.push(h);
    }
    wait_leader(&meta);
    let (g1, g2, g3) = (&groups[0], &groups[1], &groups[2]);
    propose(
        &meta,
        MetaOp::CreateTenant {
            id: 10,
            quota: Quota::unlimited(),
        }
        .encode(),
    );
    for (start, group) in [(Vec::new(), 1u64), (b"m".to_vec(), 1)] {
        propose(
            &meta,
            MetaOp::Shard {
                tenant: 10,
                op: ShardOp::Assign { start, group },
            }
            .encode(),
        );
    }
    // Two hot large ranges on g1.
    for i in 0..200 {
        propose(g1, KvOp::put(format!("a{i:03}"), format!("v{i}")));
        propose(g1, KvOp::put(format!("m{i:03}"), format!("v{i}")));
    }
    let stop = Arc::new(AtomicBool::new(false));
    let w1 = spawn_add(g1.clone(), "a000", stop.clone());
    let w2 = spawn_add(g1.clone(), "m000", stop.clone());
    std::thread::sleep(Duration::from_millis(100));
    let mut sched = ShardScheduler::new(ShardSchedulerOptions {
        concurrent: 2,
        ..opts(100)
    });
    let mg = MigGroup::local(meta.clone());
    let round = sched.run_once(&server, &mg, 10, &[2, 3], &HashMap::new());
    stop.store(true, Ordering::SeqCst);
    w1.join().unwrap();
    w2.join().unwrap();
    assert_eq!(round.skipped, None, "{round:?}");
    assert_eq!(
        round.executed.len(),
        2,
        "both same-group ranges moved: {round:?}"
    );
    // Both lower halves stay on the shared source group 1.
    assert_eq!(route(&meta, 10, b"a000"), 1, "root lower half stays on 1");
    assert_eq!(route(&meta, 10, b"m000"), 1, "mid lower half stays on 1");
    // The two upper halves land on the distinct idle groups {2,3}.
    let ra = route(&meta, 10, b"a199");
    let rm = route(&meta, 10, b"m199");
    assert!(ra == 2 || ra == 3, "root upper on idle: {ra}");
    assert!(rm == 2 || rm == 3, "mid upper on idle: {rm}");
    assert_ne!(ra, rm, "distinct targets");
    assert!(
        kv_len(g2, "", "") + kv_len(g3, "", "") >= 180,
        "both upper halves on the idle groups"
    );
    assert!(groups.iter().all(|h| h.error().is_none()));
    server.shutdown().unwrap();
}

/// §50.16: a gc-enabled round resets the source groups' transient load counters
/// (bounding memory), without disturbing the data.
#[test]
fn gc_round_resets_load_counters() {
    let c = open_two();
    for i in 0..10 {
        propose(&c.g1, KvOp::put(format!("m{i:03}"), "v"));
    }
    let counts = |h: &GroupHandle| {
        h.read_as(|sm: &KvStateMachine| sm.range_op_counts("", "").len())
            .unwrap()
            .wait_timeout(Duration::from_secs(10))
            .unwrap()
            .0
    };
    assert_eq!(counts(&c.g1), 10, "counters populated by writes");
    let mut sched = ShardScheduler::new(ShardSchedulerOptions {
        gc: true,
        ..opts(100_000) // no split: keys below threshold
    });
    let mg = MigGroup::local(c.meta.clone());
    let round = sched.run_once(&c.server, &mg, 10, &[2], &HashMap::new());
    assert!(round.executed.is_empty(), "no move planned");
    // The end-of-round Gc applies asynchronously; wait for the reset.
    let t = Instant::now();
    while counts(&c.g1) != 0 {
        assert!(t.elapsed() < Duration::from_secs(10), "gc did not reset");
        std::thread::sleep(Duration::from_millis(20));
    }
    assert_eq!(kv_len(&c.g1, "", ""), 10, "data intact after gc");
    c.server.shutdown().unwrap();
}
