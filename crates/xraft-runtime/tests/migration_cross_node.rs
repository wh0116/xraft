//! Cross-node range-migration channel (§50.8): the wire forward/ack data plane
//! over real TCP. The source group's leader forwards to the target group's
//! leader on another node, which proposes locally and acks — `Add` exactly once
//! under concurrent writes, a `NotLeader` hint re-routes, and a frozen source
//! keeps forwarding stale clients across the wire.
#![cfg(feature = "migration")]
#![forbid(unsafe_code)]

use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use xraft_core::{Config, Transport};
use xraft_kv::{KvOp, KvStateMachine};
use xraft_runtime::migrate::{migrate_range, MigGroup, MigrateOptions};
use xraft_runtime::{
    GroupHandle, MetaOp, MetaTable, Quota, Server, ServerConfig, ShardOp, TransportFactory,
};
use xraft_transport::{BoundTransport, TcpTransportConfig};

fn net_cfg() -> TcpTransportConfig {
    TcpTransportConfig {
        connect_backoff: Duration::from_millis(20),
        capability_ttl: Duration::from_millis(200),
        ..Default::default()
    }
}

fn server_cfg() -> ServerConfig {
    ServerConfig {
        workers: 2,
        fsync_threads: 1,
        ..Default::default()
    }
}

/// Bind `n` transports on loopback (port 0), returning each bound transport and
/// its address. Lower id dials higher, so every pair connects.
fn bind(n: u64) -> Vec<(BoundTransport, SocketAddr)> {
    (0..n)
        .map(|i| {
            let b = BoundTransport::bind(i + 1, "127.0.0.1:0".parse().unwrap(), net_cfg()).unwrap();
            let a = b.local_addr();
            (b, a)
        })
        .collect()
}

/// A factory for node `id` that knows every other node's address.
fn factory(bound: BoundTransport, id: u64, addrs: &[SocketAddr]) -> TransportFactory {
    let peers: Vec<(u64, SocketAddr)> = addrs
        .iter()
        .enumerate()
        .map(|(i, &a)| (i as u64 + 1, a))
        .filter(|&(pid, _)| pid != id)
        .collect();
    Box::new(move |sink| Ok(bound.start(peers, sink)? as Arc<dyn Transport>))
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

fn wait_value(h: &GroupHandle, key: &str, want: &str) {
    let t = Instant::now();
    loop {
        if kv_get(h, key).as_deref() == Some(want) {
            return;
        }
        assert!(
            t.elapsed() < Duration::from_secs(15),
            "{key} did not converge to {want}, got {:?}",
            kv_get(h, key)
        );
        std::thread::sleep(Duration::from_millis(20));
    }
}

fn handover(target: u64, local: bool, reads: bool) -> Vec<u8> {
    KvOp::HandoverRange {
        start: String::new(),
        end: String::new(),
        target,
        local,
        reads,
    }
    .encode()
}

/// §50.8: a whole-range forward across the wire under concurrent writes. Every
/// acknowledged `Add` lands on the remote target exactly once; `Put` traffic
/// survives; the forwarder counts the cross-node forwards.
#[test]
fn cross_node_forward_add_is_exactly_once() {
    let bound = bind(2);
    let addrs: Vec<SocketAddr> = bound.iter().map(|(_, a)| *a).collect();
    let mut it = bound.into_iter();
    let (b1, _) = it.next().unwrap();
    let (b2, _) = it.next().unwrap();
    let s1 = Server::start(server_cfg(), factory(b1, 1, &addrs)).unwrap();
    let s2 = Server::start(server_cfg(), factory(b2, 2, &addrs)).unwrap();
    let src = s1
        .open_group(
            1,
            Config::new(1, vec![1]),
            KvStateMachine::new(),
            Box::new(xraft_core::MemLogStore::new()),
            None,
        )
        .unwrap();
    let dst = s2
        .open_group(
            2,
            Config::new(2, vec![2]),
            KvStateMachine::new(),
            Box::new(xraft_core::MemLogStore::new()),
            None,
        )
        .unwrap();
    wait_leader(&src);
    wait_leader(&dst);
    // The target's leader is node 2: the forwarder must go over the wire.
    s1.set_migration_route(2, 2);
    for i in 0..30 {
        propose(&src, KvOp::put(format!("k{i:03}"), format!("v{i}")));
    }
    propose(&src, KvOp::put("n", "0"));
    propose(&src, handover(2, true, false));

    let stop = Arc::new(AtomicBool::new(false));
    let stopc = stop.clone();
    let srcc = src.clone();
    let writer = std::thread::spawn(move || {
        let mut acked = 0u64;
        let deadline = Instant::now() + Duration::from_secs(30);
        while !stopc.load(Ordering::SeqCst) && Instant::now() < deadline {
            match srcc.propose(KvOp::add("n", 1)) {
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
    let srcc2 = src.clone();
    let putter = std::thread::spawn(move || {
        let mut i = 0u64;
        let deadline = Instant::now() + Duration::from_secs(30);
        while !stop2c.load(Ordering::SeqCst) && Instant::now() < deadline {
            let op = KvOp::put(format!("k{:03}", i % 30), format!("w{i}"));
            if let Ok(p) = srcc2.propose(op) {
                let _ = p.wait_timeout(Duration::from_secs(10));
            }
            i += 1;
        }
    });
    // Let cross-node forwards flow, then stop the writers and drain.
    std::thread::sleep(Duration::from_millis(500));
    stop.store(true, Ordering::SeqCst);
    stop2.store(true, Ordering::SeqCst);
    let acked = writer.join().unwrap();
    putter.join().unwrap();
    std::thread::sleep(Duration::from_millis(300));
    wait_value(&dst, "n", &acked.to_string());
    let pairs = dst
        .read_as(|sm: &KvStateMachine| sm.range_pairs("", ""))
        .unwrap()
        .wait_timeout(Duration::from_secs(10))
        .unwrap()
        .0;
    assert_eq!(pairs.len(), 31, "every key crossed the wire");
    assert!(
        s1.metrics().migration_forwards > 0,
        "cross-node forwards counted"
    );
    assert!(src.error().is_none() && dst.error().is_none());
    s1.shutdown().unwrap();
    s2.shutdown().unwrap();
}

/// §50.8: a stale route points at a follower of the target group; its
/// `NotLeader` hint re-routes the forward to the real leader, which applies it.
#[test]
fn cross_node_leader_hint_reroutes() {
    let bound = bind(3);
    let addrs: Vec<SocketAddr> = bound.iter().map(|(_, a)| *a).collect();
    let mut it = bound.into_iter();
    let (b1, _) = it.next().unwrap();
    let (b2, _) = it.next().unwrap();
    let (b3, _) = it.next().unwrap();
    let s1 = Server::start(server_cfg(), factory(b1, 1, &addrs)).unwrap();
    let s2 = Server::start(server_cfg(), factory(b2, 2, &addrs)).unwrap();
    let s3 = Server::start(server_cfg(), factory(b3, 3, &addrs)).unwrap();
    let src = s1
        .open_group(
            1,
            Config::new(1, vec![1]),
            KvStateMachine::new(),
            Box::new(xraft_core::MemLogStore::new()),
            None,
        )
        .unwrap();
    // Target group 2 is replicated on nodes 2 and 3; node 3 wins the election
    // (higher id dials, but leadership is by timer — wait for it to settle).
    let dst2 = s2
        .open_group(
            2,
            Config::new(2, vec![2, 3]),
            KvStateMachine::new(),
            Box::new(xraft_core::MemLogStore::new()),
            None,
        )
        .unwrap();
    let dst3 = s3
        .open_group(
            2,
            Config::new(3, vec![2, 3]),
            KvStateMachine::new(),
            Box::new(xraft_core::MemLogStore::new()),
            None,
        )
        .unwrap();
    wait_leader(&src);
    // Wait until exactly one of the target replicas leads.
    let t = Instant::now();
    let leader_node = loop {
        let l2 = dst2.is_leader();
        let l3 = dst3.is_leader();
        if l2 ^ l3 {
            break if l2 { 2 } else { 3 };
        }
        assert!(t.elapsed() < Duration::from_secs(10), "target leader");
        std::thread::sleep(Duration::from_millis(10));
    };
    let follower_node = if leader_node == 2 { 3 } else { 2 };
    // Point the route at the FOLLOWER: its NotLeader hint must re-route.
    s1.set_migration_route(2, follower_node);
    propose(&src, KvOp::put("n", "0"));
    propose(&src, handover(2, true, false));
    for _ in 0..20 {
        propose(&src, KvOp::add("n", 1));
    }
    let dst_leader = if leader_node == 2 { &dst2 } else { &dst3 };
    wait_value(dst_leader, "n", "20");
    // The route healed to the real leader.
    assert!(src.error().is_none());
    s1.shutdown().unwrap();
    s2.shutdown().unwrap();
    s3.shutdown().unwrap();
}

/// §50.8: after the source freezes (post-Cutover), a stale client still writing
/// to it is forwarded across the wire to the target, which applies it once.
#[test]
fn cross_node_stale_client_after_freeze() {
    let bound = bind(2);
    let addrs: Vec<SocketAddr> = bound.iter().map(|(_, a)| *a).collect();
    let mut it = bound.into_iter();
    let (b1, _) = it.next().unwrap();
    let (b2, _) = it.next().unwrap();
    let s1 = Server::start(server_cfg(), factory(b1, 1, &addrs)).unwrap();
    let s2 = Server::start(server_cfg(), factory(b2, 2, &addrs)).unwrap();
    let src = s1
        .open_group(
            1,
            Config::new(1, vec![1]),
            KvStateMachine::new(),
            Box::new(xraft_core::MemLogStore::new()),
            None,
        )
        .unwrap();
    let dst = s2
        .open_group(
            2,
            Config::new(2, vec![2]),
            KvStateMachine::new(),
            Box::new(xraft_core::MemLogStore::new()),
            None,
        )
        .unwrap();
    wait_leader(&src);
    wait_leader(&dst);
    s1.set_migration_route(2, 2);
    propose(&src, handover(2, true, false));
    // Written under Forwarding, so it crosses the wire.
    propose(&src, KvOp::put("m", "1"));
    wait_value(&dst, "m", "1");
    propose(&src, handover(2, false, true));
    propose(
        &src,
        KvOp::DeleteRange {
            start: String::new(),
            end: String::new(),
        }
        .encode(),
    );
    // Stale writes through the frozen source cross the wire and apply once.
    for _ in 0..10 {
        propose(&src, KvOp::add("m", 1));
    }
    wait_value(&dst, "m", "11");
    assert_eq!(kv_get(&src, "m"), None, "source stays frozen");
    assert!(src.error().is_none() && dst.error().is_none());
    s1.shutdown().unwrap();
    s2.shutdown().unwrap();
}

fn setup_tenant(meta: &GroupHandle) {
    propose(
        meta,
        MetaOp::CreateTenant {
            id: 10,
            quota: Quota::unlimited(),
        }
        .encode(),
    );
    propose(
        meta,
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

/// A writer `Add`ing to `n` through the source until stopped; returns the ack
/// count. The source applies locally and forwards cross-node to the target.
fn spawn_add_writer(src: GroupHandle, stop: Arc<AtomicBool>) -> std::thread::JoinHandle<u64> {
    std::thread::spawn(move || {
        let mut acked = 0u64;
        let deadline = Instant::now() + Duration::from_secs(30);
        while !stop.load(Ordering::SeqCst) && Instant::now() < deadline {
            match src.propose(KvOp::add("n", 1)) {
                Ok(p) => match p.wait_timeout(Duration::from_secs(10)) {
                    Ok(_) => acked += 1,
                    Err(_) => break,
                },
                Err(_) => std::thread::sleep(Duration::from_millis(1)),
            }
        }
        acked
    })
}

fn kv_len(h: &GroupHandle) -> usize {
    h.read_as(|sm: &KvStateMachine| sm.len())
        .unwrap()
        .wait_timeout(Duration::from_secs(10))
        .unwrap()
        .0
}

/// §50.9: the full executor drives a migration whose **target** is remote.
/// Meta and source live on node 1; the target on node 2. Every target propose
/// (ClearMigration/RedirectRange), fence read and catch-up check crosses the
/// wire; `Add` stays exactly once and the source is cleaned up.
#[test]
fn cross_node_executor_remote_target() {
    let bound = bind(2);
    let addrs: Vec<SocketAddr> = bound.iter().map(|(_, a)| *a).collect();
    let mut it = bound.into_iter();
    let (b1, _) = it.next().unwrap();
    let (b2, _) = it.next().unwrap();
    let s1 = Server::start(server_cfg(), factory(b1, 1, &addrs)).unwrap();
    let s2 = Server::start(server_cfg(), factory(b2, 2, &addrs)).unwrap();
    let meta = s1
        .open_group(
            0,
            Config::new(1, vec![1]),
            MetaTable::new(),
            Box::new(xraft_core::MemLogStore::new()),
            None,
        )
        .unwrap();
    let src = s1
        .open_group(
            1,
            Config::new(1, vec![1]),
            KvStateMachine::new(),
            Box::new(xraft_core::MemLogStore::new()),
            None,
        )
        .unwrap();
    let dst = s2
        .open_group(
            2,
            Config::new(2, vec![2]),
            KvStateMachine::new(),
            Box::new(xraft_core::MemLogStore::new()),
            None,
        )
        .unwrap();
    for h in [&meta, &src, &dst] {
        wait_leader(h);
    }
    setup_tenant(&meta);
    s1.set_migration_route(2, 2);
    for i in 0..20 {
        propose(&src, KvOp::put(format!("k{i:03}"), format!("v{i}")));
    }
    propose(&src, KvOp::put("n", "0"));

    let stop = Arc::new(AtomicBool::new(false));
    let writer = spawn_add_writer(src.clone(), stop.clone());
    let mg_meta = MigGroup::local(meta.clone());
    let mg_dst = MigGroup::Remote(s1.remote_group(2));
    let report = migrate_range(
        &mg_meta,
        &src,
        &mg_dst,
        10,
        b"",
        b"",
        &MigrateOptions::default(),
    )
    .unwrap();
    std::thread::sleep(Duration::from_millis(300));
    stop.store(true, Ordering::SeqCst);
    let acked = writer.join().unwrap();
    wait_value(&dst, "n", &acked.to_string());
    assert_eq!(kv_len(&src), 0, "source cleaned up");
    assert_eq!(kv_len(&dst), 21, "every key on the remote target");
    assert!(report.fence_index > 0, "fences ran");
    assert!(s1.metrics().migration_forwards > 0);
    assert!(src.error().is_none() && dst.error().is_none());
    s1.shutdown().unwrap();
    s2.shutdown().unwrap();
}

/// §50.9: the executor with **both meta and target remote**. Source on node 1;
/// meta and target on node 2. Meta reads (whole table) and proposes (phase
/// advances, the cutover Assign) cross the wire as read/forward RPCs.
#[test]
fn cross_node_executor_remote_meta_and_target() {
    let bound = bind(2);
    let addrs: Vec<SocketAddr> = bound.iter().map(|(_, a)| *a).collect();
    let mut it = bound.into_iter();
    let (b1, _) = it.next().unwrap();
    let (b2, _) = it.next().unwrap();
    let s1 = Server::start(server_cfg(), factory(b1, 1, &addrs)).unwrap();
    let s2 = Server::start(server_cfg(), factory(b2, 2, &addrs)).unwrap();
    let src = s1
        .open_group(
            1,
            Config::new(1, vec![1]),
            KvStateMachine::new(),
            Box::new(xraft_core::MemLogStore::new()),
            None,
        )
        .unwrap();
    let meta = s2
        .open_group(
            0,
            Config::new(2, vec![2]),
            MetaTable::new(),
            Box::new(xraft_core::MemLogStore::new()),
            None,
        )
        .unwrap();
    let dst = s2
        .open_group(
            2,
            Config::new(2, vec![2]),
            KvStateMachine::new(),
            Box::new(xraft_core::MemLogStore::new()),
            None,
        )
        .unwrap();
    for h in [&src, &meta, &dst] {
        wait_leader(h);
    }
    setup_tenant(&meta);
    // Both remote groups are led by node 2.
    s1.set_migration_route(0, 2);
    s1.set_migration_route(2, 2);
    for i in 0..20 {
        propose(&src, KvOp::put(format!("k{i:03}"), format!("v{i}")));
    }
    propose(&src, KvOp::put("n", "0"));

    let stop = Arc::new(AtomicBool::new(false));
    let writer = spawn_add_writer(src.clone(), stop.clone());
    let mg_meta = MigGroup::Remote(s1.remote_group(0));
    let mg_dst = MigGroup::Remote(s1.remote_group(2));
    migrate_range(
        &mg_meta,
        &src,
        &mg_dst,
        10,
        b"",
        b"",
        &MigrateOptions::default(),
    )
    .unwrap();
    std::thread::sleep(Duration::from_millis(300));
    stop.store(true, Ordering::SeqCst);
    let acked = writer.join().unwrap();
    wait_value(&dst, "n", &acked.to_string());
    assert_eq!(kv_len(&src), 0, "source cleaned up");
    assert_eq!(kv_len(&dst), 21, "every key on the remote target");
    // The remote meta recorded the cutover: the route now points at group 2.
    let route = meta
        .read_as(|sm: &MetaTable| sm.route(10, b"n"))
        .unwrap()
        .wait_timeout(Duration::from_secs(10))
        .unwrap()
        .0;
    assert_eq!(route, 2, "remote meta cutover committed");
    assert!(src.error().is_none() && dst.error().is_none() && meta.error().is_none());
    s1.shutdown().unwrap();
    s2.shutdown().unwrap();
}
