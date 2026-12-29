//! Online range migration (§50) over the co-located executor: concurrent
//! reads/writes during the move, `Add` exactly-once, stale-client redirect,
//! executor-crash resume on real WALs, and split/merge roundtrips.
#![cfg(feature = "migration")]
#![forbid(unsafe_code)]

use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use xraft_core::{Config, NullTransport, Transport};
use xraft_kv::{KvOp, KvStateMachine};
use xraft_runtime::migrate::{
    merge_range, migrate_range, split_key, split_range, MigGroup, MigrateOptions,
};
use xraft_runtime::{GroupHandle, MetaOp, MetaTable, Quota, Server, ServerConfig, ShardOp};
use xraft_wal::{Wal, WalOptions};

fn factory() -> xraft_runtime::TransportFactory {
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

fn kv_get(h: &GroupHandle, key: &str) -> Option<String> {
    let k = key.to_string();
    h.read_as(move |sm: &KvStateMachine| sm.get(&k))
        .unwrap()
        .wait_timeout(Duration::from_secs(10))
        .unwrap()
        .0
}

fn kv_pairs(h: &GroupHandle, start: &str, end: &str) -> Vec<(String, String)> {
    let (s, e) = (start.to_string(), end.to_string());
    h.read_as(move |sm: &KvStateMachine| sm.range_pairs(&s, &e))
        .unwrap()
        .wait_timeout(Duration::from_secs(10))
        .unwrap()
        .0
}

fn redirect(h: &GroupHandle, key: &str) -> Option<u64> {
    let k = key.to_string();
    h.read_as(move |sm: &KvStateMachine| sm.read_redirect(&k))
        .unwrap()
        .wait_timeout(Duration::from_secs(10))
        .unwrap()
        .0
}

/// Poll until the key holds `want`: in-flight forwards drain asynchronously.
fn wait_value(h: &GroupHandle, key: &str, want: &str) {
    let t = Instant::now();
    loop {
        let got = kv_get(h, key);
        if got.as_deref() == Some(want) {
            return;
        }
        assert!(
            t.elapsed() < Duration::from_secs(10),
            "{key} did not converge to {want}, got {got:?}"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
}

struct Cluster {
    server: Server,
    meta: GroupHandle,
    src: GroupHandle,
    dst: GroupHandle,
}

fn open_mem(tag: &str) -> Cluster {
    let _ = tag;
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
    let src = server
        .open_group(
            1,
            Config::new(1, vec![1]),
            KvStateMachine::new(),
            Box::new(xraft_core::MemLogStore::new()),
            None,
        )
        .unwrap();
    let dst = server
        .open_group(
            2,
            Config::new(1, vec![1]),
            KvStateMachine::new(),
            Box::new(xraft_core::MemLogStore::new()),
            None,
        )
        .unwrap();
    for h in [&meta, &src, &dst] {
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
    Cluster {
        server,
        meta,
        src,
        dst,
    }
}

fn route(meta: &GroupHandle, key: &[u8]) -> u64 {
    let k = key.to_vec();
    meta.read_as(move |sm: &MetaTable| sm.route(10, &k))
        .unwrap()
        .wait_timeout(Duration::from_secs(10))
        .unwrap()
        .0
}

/// A writer that keeps `Add`ing to one key through the source group until
/// stopped, retrying shed load, counting only acknowledged proposals.
fn spawn_writer(
    src: GroupHandle,
    key: &str,
    stop: Arc<AtomicBool>,
) -> std::thread::JoinHandle<u64> {
    let key = key.to_string();
    std::thread::spawn(move || {
        let mut acked = 0u64;
        let deadline = Instant::now() + Duration::from_secs(30);
        while !stop.load(Ordering::SeqCst) && Instant::now() < deadline {
            match src.propose(KvOp::add(key.clone(), 1)) {
                Ok(p) => match p.wait_timeout(Duration::from_secs(10)) {
                    Ok(_) => acked += 1,
                    Err(_) => break,
                },
                Err(_) => std::thread::sleep(Duration::from_millis(2)),
            }
        }
        acked
    })
}

/// §50: a whole-range migration under concurrent writes. Every acknowledged
/// `Add` lands on the target exactly once — through forwards, fence repairs,
/// and the stale-client path after cutover.
#[test]
fn concurrent_migration_add_is_exactly_once() {
    let c = open_mem("concurrent");
    for i in 0..50 {
        propose(&c.src, KvOp::put(format!("k{i:03}"), format!("v{i}")));
    }
    propose(&c.src, KvOp::put("n", "0"));
    let stop = Arc::new(AtomicBool::new(false));
    let writer = spawn_writer(c.src.clone(), "n", stop.clone());
    // A second writer on a rotating key: Put traffic through the move.
    let stop2 = Arc::new(AtomicBool::new(false));
    let src2 = c.src.clone();
    let stop2c = stop2.clone();
    let putter = std::thread::spawn(move || {
        let mut i = 0u64;
        let deadline = Instant::now() + Duration::from_secs(30);
        while !stop2c.load(Ordering::SeqCst) && Instant::now() < deadline {
            let op = KvOp::put(format!("k{:03}", i % 50), format!("w{i}"));
            if let Ok(p) = src2.propose(op) {
                let _ = p.wait_timeout(Duration::from_secs(10));
            }
            i += 1;
        }
    });
    let report = migrate_range(
        &MigGroup::local(c.meta.clone()),
        &c.src,
        &MigGroup::local(c.dst.clone()),
        10,
        b"",
        b"",
        &MigrateOptions::default(),
    )
    .unwrap();
    // Let in-flight forwards drain, then stop the writers.
    std::thread::sleep(Duration::from_millis(300));
    stop.store(true, Ordering::SeqCst);
    stop2.store(true, Ordering::SeqCst);
    let acked = writer.join().unwrap();
    putter.join().unwrap();
    assert_eq!(route(&c.meta, b"n"), 2, "cutover moved the route");
    let _ = report;
    wait_value(&c.dst, "n", &acked.to_string());
    assert_eq!(redirect(&c.src, "n"), Some(2), "stale reads redirect");
    assert!(kv_pairs(&c.src, "", "").is_empty(), "source data deleted");
    assert_eq!(kv_pairs(&c.dst, "", "").len(), 51);
    assert!(c.src.error().is_none() && c.dst.error().is_none());
    c.server.shutdown().unwrap();
}

/// §50: after Done, a stale client still writing/reading the source is
/// forwarded/redirected to the target.
#[test]
fn stale_clients_are_forwarded_and_redirected() {
    let c = open_mem("stale");
    propose(&c.src, KvOp::put("m", "1"));
    migrate_range(
        &MigGroup::local(c.meta.clone()),
        &c.src,
        &MigGroup::local(c.dst.clone()),
        10,
        b"",
        b"",
        &MigrateOptions::default(),
    )
    .unwrap();
    // Stale write through the source: forwarded, not applied locally.
    propose(&c.src, KvOp::add("m", 5));
    wait_value(&c.dst, "m", "6");
    assert_eq!(redirect(&c.src, "m"), Some(2));
    assert_eq!(kv_get(&c.src, "m"), None, "source stays frozen");
    c.server.shutdown().unwrap();
}

struct TempDir(PathBuf);

impl TempDir {
    fn new(tag: &str) -> Self {
        let base = std::env::var("XRAFT_TEST_DIR")
            .map(PathBuf::from)
            .unwrap_or_else(|_| std::env::temp_dir());
        let p = base.join(format!(
            "xraft-mig-{tag}-{}-{:?}",
            std::process::id(),
            std::thread::current().id()
        ));
        let _ = std::fs::remove_dir_all(&p);
        std::fs::create_dir_all(&p).unwrap();
        TempDir(p)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn wal_for(dir: &PathBuf) -> Box<dyn xraft_core::LogStore> {
    std::fs::create_dir_all(dir).unwrap();
    Box::new(
        Wal::open_with(
            dir,
            WalOptions::default()
                .with_segment_size(4 * 1024 * 1024)
                .with_preallocate(false),
        )
        .unwrap(),
    )
}

fn open_wal(dir: &TempDir) -> Cluster {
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
            wal_for(&dir.0.join("g0")),
            None,
        )
        .unwrap();
    let src = server
        .open_group(
            1,
            Config::new(1, vec![1]),
            KvStateMachine::new(),
            wal_for(&dir.0.join("g1")),
            None,
        )
        .unwrap();
    let dst = server
        .open_group(
            2,
            Config::new(1, vec![1]),
            KvStateMachine::new(),
            wal_for(&dir.0.join("g2")),
            None,
        )
        .unwrap();
    for h in [&meta, &src, &dst] {
        wait_leader(h);
    }
    Cluster {
        server,
        meta,
        src,
        dst,
    }
}

/// §50 crash recovery: the executor dies mid-Forwarding (process crash, real
/// WALs). The reopened cluster resumes from the persisted phase; fence repair
/// closes any forward the crash dropped, and `Add` stays exactly once.
#[test]
fn executor_crash_resumes_exactly_once() {
    let dir = TempDir::new("crash");
    let acked;
    {
        let c = open_wal(&dir);
        propose(
            &c.meta,
            MetaOp::CreateTenant {
                id: 10,
                quota: Quota::unlimited(),
            }
            .encode(),
        );
        propose(
            &c.meta,
            MetaOp::Shard {
                tenant: 10,
                op: ShardOp::Assign {
                    start: Vec::new(),
                    group: 1,
                },
            }
            .encode(),
        );
        propose(&c.src, KvOp::put("n", "0"));
        // Enter Forwarding manually, then keep writing: forwards flow.
        propose(
            &c.meta,
            MetaOp::Migration {
                tenant: 10,
                op: xraft_runtime::MigrationOp::Begin {
                    start: Vec::new(),
                    end: Vec::new(),
                    source: 1,
                    target: 2,
                },
            }
            .encode(),
        );
        propose(
            &c.src,
            KvOp::HandoverRange {
                start: String::new(),
                end: String::new(),
                target: 2,
                local: true,
                reads: false,
            }
            .encode(),
        );
        propose(
            &c.meta,
            MetaOp::Migration {
                tenant: 10,
                op: xraft_runtime::MigrationOp::Advance {
                    start: Vec::new(),
                    phase: xraft_runtime::MigrationPhase::Forwarding,
                },
            }
            .encode(),
        );
        for _ in 0..20 {
            propose(&c.src, KvOp::add("n", 1));
        }
        acked = 20;
        // Crash before the executor backfills or advances: forwards may be
        // in flight, the meta phase is Forwarding.
        c.server.crash();
    }
    let c = open_wal(&dir);
    // The source recovered its handover state; the target its dedup table.
    assert_eq!(redirect(&c.src, "n"), None, "still Forwarding (local)");
    let report = migrate_range(
        &MigGroup::local(c.meta.clone()),
        &c.src,
        &MigGroup::local(c.dst.clone()),
        10,
        b"",
        b"",
        &MigrateOptions::default(),
    )
    .unwrap();
    // Nothing to repair is a valid resume (the crash dropped no forward).
    let _ = report;
    assert_eq!(route(&c.meta, b"n"), 2);
    wait_value(&c.dst, "n", &acked.to_string());
    c.server.shutdown().unwrap();
}

/// §50: split a hot range at its median, migrate the suffix, then merge it
/// back — routing and data stay whole through both.
#[test]
fn split_and_merge_roundtrip() {
    let c = open_mem("split");
    let keys: Vec<String> = (0..26)
        .map(|i| format!("{}{}", (b'a' + i) as char, ""))
        .collect();
    for k in &keys {
        propose(&c.src, KvOp::put(k.clone(), k.clone()));
    }
    propose(&c.src, KvOp::put("n", "0"));
    let pairs = kv_pairs(&c.src, "", "");
    let at = split_key(&pairs, "").expect("split key");
    split_range(
        &MigGroup::local(c.meta.clone()),
        &c.src,
        &MigGroup::local(c.dst.clone()),
        10,
        b"",
        b"",
        at.as_bytes(),
        &MigrateOptions::default(),
    )
    .unwrap();
    assert_eq!(route(&c.meta, b"a"), 1);
    assert_eq!(route(&c.meta, at.as_bytes()), 2);
    assert_eq!(
        kv_pairs(&c.dst, "", "").len(),
        pairs.len() - pairs.len() / 2
    );
    // The counter lives in the suffix: Add through the new owner.
    propose(&c.dst, KvOp::add("n", 3));
    assert_eq!(kv_get(&c.dst, "n").as_deref(), Some("3"));
    // Merge the suffix back into its predecessor (group 1).
    merge_range(
        &MigGroup::local(c.meta.clone()),
        &c.dst,
        &MigGroup::local(c.src.clone()),
        10,
        at.as_bytes(),
        b"",
        &MigrateOptions::default(),
    )
    .unwrap();
    assert_eq!(route(&c.meta, b"z"), 1, "merge removed the boundary");
    let all = kv_pairs(&c.src, "", "");
    assert_eq!(all.len(), 26, "every key back on the predecessor");
    assert_eq!(kv_get(&c.src, "n").as_deref(), Some("3"));
    assert!(kv_pairs(&c.dst, "", "").is_empty());
    c.server.shutdown().unwrap();
}

/// §50 mini-soak: migrate the whole range back and forth under a continuous
/// `Add` writer that follows the route (a real client); the counter must equal
/// the acknowledged proposals exactly.
#[test]
fn migration_soak_back_and_forth() {
    let c = open_mem("soak");
    propose(&c.src, KvOp::put("n", "0"));
    let stop = Arc::new(AtomicBool::new(false));
    let stopc = stop.clone();
    let (meta, src, dst) = (c.meta.clone(), c.src.clone(), c.dst.clone());
    let writer = std::thread::spawn(move || {
        let mut acked = 0u64;
        let deadline = Instant::now() + Duration::from_secs(60);
        while !stopc.load(Ordering::SeqCst) && Instant::now() < deadline {
            // Follow the route; a stale proposal to the previous owner is
            // forwarded, which is the path under test.
            let g = route(&meta, b"n");
            let h = if g == 2 { &dst } else { &src };
            match h.propose(KvOp::add("n", 1)) {
                Ok(p) => match p.wait_timeout(Duration::from_secs(10)) {
                    Ok(_) => acked += 1,
                    Err(_) => break,
                },
                Err(_) => std::thread::sleep(Duration::from_millis(2)),
            }
        }
        acked
    });
    let opts = MigrateOptions::default();
    for round in 0..4 {
        let (from, to) = if round % 2 == 0 {
            (&c.src, &c.dst)
        } else {
            (&c.dst, &c.src)
        };
        migrate_range(
            &MigGroup::local(c.meta.clone()),
            from,
            &MigGroup::local(to.clone()),
            10,
            b"",
            b"",
            &opts,
        )
        .unwrap();
        std::thread::sleep(Duration::from_millis(100));
    }
    std::thread::sleep(Duration::from_millis(300));
    stop.store(true, Ordering::SeqCst);
    let acked = writer.join().unwrap();
    let owner = if route(&c.meta, b"n") == 1 {
        &c.src
    } else {
        &c.dst
    };
    wait_value(owner, "n", &acked.to_string());
    c.server.shutdown().unwrap();
}

fn setup_tenant(c: &Cluster) {
    propose(
        &c.meta,
        MetaOp::CreateTenant {
            id: 10,
            quota: Quota::unlimited(),
        }
        .encode(),
    );
    propose(
        &c.meta,
        MetaOp::Shard {
            tenant: 10,
            op: ShardOp::Assign {
                start: Vec::new(),
                group: 1,
            },
        }
        .encode(),
    );
}

/// Drive the meta/kv state manually to `phase` (Copying is the Begin itself),
/// without the executor's fence repairs — what a crashed executor leaves.
fn drive_to(c: &Cluster, phase: xraft_runtime::MigrationPhase) {
    use xraft_runtime::{MigrationOp, MigrationPhase};
    let adv = |phase: MigrationPhase| {
        MetaOp::Migration {
            tenant: 10,
            op: MigrationOp::Advance {
                start: Vec::new(),
                phase,
            },
        }
        .encode()
    };
    let handover = |local: bool, reads: bool| {
        KvOp::HandoverRange {
            start: String::new(),
            end: String::new(),
            target: 2,
            local,
            reads,
        }
        .encode()
    };
    propose(
        &c.meta,
        MetaOp::Migration {
            tenant: 10,
            op: MigrationOp::Begin {
                start: Vec::new(),
                end: Vec::new(),
                source: 1,
                target: 2,
            },
        }
        .encode(),
    );
    // The target redirects misrouted writes back to the source (as the
    // executor's Copying does): without it a write would apply locally on the
    // target and a later fence would overwrite it.
    propose(
        &c.dst,
        KvOp::RedirectRange {
            start: String::new(),
            end: String::new(),
            target: 1,
        }
        .encode(),
    );
    propose(&c.src, handover(true, false));
    propose(&c.meta, adv(MigrationPhase::Forwarding));
    if phase == MigrationPhase::Forwarding {
        return;
    }
    propose(&c.src, handover(true, true));
    propose(&c.meta, adv(MigrationPhase::Handover));
    if phase == MigrationPhase::Handover {
        return;
    }
    propose(&c.meta, adv(MigrationPhase::Cutover));
}

/// §50 crash recovery in Handover: reads already redirect, the source still
/// applies. The crash drops in-flight forwards; the resumed executor's fence
/// (reading the complete source) closes the gap, `Add` stays exactly once.
#[test]
fn executor_crash_in_handover_resumes_exactly_once() {
    let dir = TempDir::new("crash-ho");
    let acked;
    {
        let c = open_wal(&dir);
        setup_tenant(&c);
        propose(&c.src, KvOp::put("n", "0"));
        drive_to(&c, xraft_runtime::MigrationPhase::Handover);
        assert_eq!(redirect(&c.src, "n"), Some(2), "reads redirect");
        for _ in 0..20 {
            propose(&c.src, KvOp::add("n", 1));
        }
        acked = 20;
        c.server.crash();
    }
    let c = open_wal(&dir);
    assert_eq!(redirect(&c.src, "n"), Some(2), "handover state recovered");
    migrate_range(
        &MigGroup::local(c.meta.clone()),
        &c.src,
        &MigGroup::local(c.dst.clone()),
        10,
        b"",
        b"",
        &MigrateOptions::default(),
    )
    .unwrap();
    assert_eq!(route(&c.meta, b"n"), 2);
    wait_value(&c.dst, "n", &acked.to_string());
    assert!(kv_pairs(&c.src, "", "").is_empty(), "source cleaned up");
    c.server.shutdown().unwrap();
}

/// §50 crash recovery in Cutover: the route already moved, the source is not
/// yet frozen/deleted. Resume re-proposes the freeze (whose record fences the
/// range at its index), the cleanup and Done — idempotent, no lost write.
#[test]
fn executor_crash_in_cutover_resumes_exactly_once() {
    let dir = TempDir::new("crash-cut");
    let acked;
    {
        let c = open_wal(&dir);
        setup_tenant(&c);
        propose(&c.src, KvOp::put("n", "0"));
        drive_to(&c, xraft_runtime::MigrationPhase::Cutover);
        assert_eq!(route(&c.meta, b"n"), 2, "cutover moved the route");
        // Writes through the new owner bounce back to the source (redirect)
        // and are re-forwarded — the path under test at the crash point.
        for _ in 0..20 {
            propose(&c.dst, KvOp::add("n", 1));
        }
        acked = 20;
        c.server.crash();
    }
    let c = open_wal(&dir);
    migrate_range(
        &MigGroup::local(c.meta.clone()),
        &c.src,
        &MigGroup::local(c.dst.clone()),
        10,
        b"",
        b"",
        &MigrateOptions::default(),
    )
    .unwrap();
    wait_value(&c.dst, "n", &acked.to_string());
    assert!(kv_pairs(&c.src, "", "").is_empty(), "source cleaned up");
    assert_eq!(redirect(&c.src, "n"), Some(2), "stale reads redirect");
    c.server.shutdown().unwrap();
}

/// §50 seeded soak: 20 seeds of back-and-forth migration under a route-
/// following `Add` writer and a rotating-`Put` writer. The counter must equal
/// the acknowledged proposals exactly; every key must survive every move.
#[test]
fn migration_soak_seeded() {
    for seed in 0..20u64 {
        let c = open_mem("soak-seed");
        let nkeys = 5 + (seed % 4) as usize;
        for i in 0..nkeys {
            propose(&c.src, KvOp::put(format!("k{i:03}"), format!("v{i}")));
        }
        propose(&c.src, KvOp::put("n", "0"));
        let stop = Arc::new(AtomicBool::new(false));
        let stopc = stop.clone();
        let (meta, src, dst) = (c.meta.clone(), c.src.clone(), c.dst.clone());
        let writer = std::thread::spawn(move || {
            let mut acked = 0u64;
            let deadline = Instant::now() + Duration::from_secs(30);
            while !stopc.load(Ordering::SeqCst) && Instant::now() < deadline {
                let g = route(&meta, b"n");
                let h = if g == 2 { &dst } else { &src };
                match h.propose(KvOp::add("n", 1)) {
                    Ok(p) => match p.wait_timeout(Duration::from_secs(10)) {
                        Ok(_) => acked += 1,
                        Err(_) => break,
                    },
                    Err(_) => std::thread::sleep(Duration::from_millis(1)),
                }
            }
            acked
        });
        let stop2 = Arc::new(AtomicBool::new(false));
        let stop2c = stop2.clone();
        let (meta2, src2, dst2) = (c.meta.clone(), c.src.clone(), c.dst.clone());
        let putter = std::thread::spawn(move || {
            let mut i = 0u64;
            let deadline = Instant::now() + Duration::from_secs(30);
            while !stop2c.load(Ordering::SeqCst) && Instant::now() < deadline {
                let key = format!("k{:03}", i % nkeys as u64);
                let g = route(&meta2, key.as_bytes());
                let h = if g == 2 { &dst2 } else { &src2 };
                let op = KvOp::put(key, format!("w{i}"));
                if let Ok(p) = h.propose(op) {
                    let _ = p.wait_timeout(Duration::from_secs(10));
                }
                i += 1;
            }
        });
        let opts = MigrateOptions::default();
        let rounds = 2 + (seed % 3);
        for round in 0..rounds {
            let (from, to) = if round % 2 == 0 {
                (&c.src, &c.dst)
            } else {
                (&c.dst, &c.src)
            };
            migrate_range(
                &MigGroup::local(c.meta.clone()),
                from,
                &MigGroup::local(to.clone()),
                10,
                b"",
                b"",
                &opts,
            )
            .unwrap_or_else(|e| panic!("seed {seed} round {round}: {e}"));
            std::thread::sleep(Duration::from_millis(20 + seed % 5 * 10));
        }
        std::thread::sleep(Duration::from_millis(150));
        stop.store(true, Ordering::SeqCst);
        stop2.store(true, Ordering::SeqCst);
        let acked = writer.join().unwrap();
        putter.join().unwrap();
        let owner = if route(&c.meta, b"n") == 1 {
            &c.src
        } else {
            &c.dst
        };
        wait_value(owner, "n", &acked.to_string());
        let pairs = kv_pairs(owner, "", "");
        assert_eq!(pairs.len(), nkeys + 1, "seed {seed}: every key survived");
        assert!(
            c.src.error().is_none() && c.dst.error().is_none(),
            "seed {seed}: no group halted"
        );
        c.server.shutdown().unwrap();
    }
}
