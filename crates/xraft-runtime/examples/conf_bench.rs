//! Membership-change benchmark: a real 3-node TCP cluster with file WALs on
//! disk under constant client load, while a fourth server joins as a learner
//! and is promoted to a voter mid-run.
//!
//! ```text
//! cargo run --release -p xraft-runtime --example conf_bench -- [clients] [batch] [seconds]
//! ```
//!
//! Reports committed proposals/s and end-to-end p50/p99 for three phases —
//! before the change, while the learner is catching up, and during the joint
//! promotion — so the cost of a membership change under load is visible
//! instead of assumed. What to expect from the design: configuration entries
//! take effect on append, replication to the new server rides the same
//! per-peer pipelines, and a joint configuration only widens the quorum count,
//! so the steady-state latency should barely move; the only visible effect is
//! the learner's catch-up bandwidth and the promotion's extra fsync round.
#![forbid(unsafe_code)]

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use xraft_core::{ConfChange, Config, Transport};
use xraft_kv::KvStateMachine;
use xraft_runtime::{Node, NodeConfig, NodeHandle};
use xraft_transport::{BoundTransport, TcpTransportConfig};
use xraft_wal::{Wal, WalOptions};

struct TempDir(PathBuf);

impl TempDir {
    fn new(tag: &str) -> Self {
        let base = std::env::var("XRAFT_TEST_DIR")
            .map(PathBuf::from)
            .unwrap_or_else(|_| std::env::temp_dir());
        let p = base.join(format!("xraft-confbench-{tag}-{}", std::process::id()));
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

fn arg(n: usize, default: u64) -> u64 {
    std::env::args()
        .nth(n)
        .and_then(|s| s.parse().ok())
        .unwrap_or(default)
}

fn pick_leader(handles: &[NodeHandle<KvStateMachine>]) -> NodeHandle<KvStateMachine> {
    loop {
        let leaders: Vec<_> = handles.iter().filter(|h| h.is_leader()).collect();
        if leaders.len() == 1 {
            return leaders[0].clone();
        }
        std::thread::sleep(Duration::from_millis(20));
    }
}

fn wal(dir: &std::path::Path, id: u64) -> Box<dyn xraft_core::LogStore> {
    Box::new(
        Wal::open_with(
            dir.join(format!("node-{id}")),
            WalOptions::default().with_segment_size(32 * 1024 * 1024),
        )
        .unwrap(),
    )
}

fn node_cfg(id: u64, voters: Vec<u64>, learners: Vec<u64>) -> NodeConfig {
    NodeConfig {
        raft: Config::new(id, voters)
            .with_learners(learners)
            .with_election_tick(20)
            .with_heartbeat_tick(5),
        tick: Duration::from_millis(25),
        snapshot_entries: 0,
        ..Default::default()
    }
}

type Slot = Arc<std::sync::Mutex<Option<Arc<xraft_transport::TcpTransport>>>>;

/// Start one node whose transport knows `peers`; returns the node and a slot
/// that receives the running transport once the factory has built it.
fn start(
    b: BoundTransport,
    addrs: &[SocketAddr],
    cfg: NodeConfig,
    peers: Vec<u64>,
    dir: &std::path::Path,
) -> (Node<KvStateMachine>, Slot) {
    let id = cfg.raft.id;
    let slot: Slot = Arc::new(std::sync::Mutex::new(None));
    let slot2 = slot.clone();
    let peer_addrs: Vec<(u64, SocketAddr)> = peers
        .iter()
        .map(|p| (*p, addrs[(*p - 1) as usize]))
        .collect();
    let factory: xraft_runtime::TransportFactory = Box::new(move |sink| {
        let t = b.start(peer_addrs.clone(), sink)?;
        *slot2.lock().unwrap() = Some(t.clone());
        Ok(t as Arc<dyn Transport>)
    });
    let store = wal(dir, id);
    (
        Node::start(cfg, KvStateMachine::new(), store, factory).unwrap(),
        slot,
    )
}

/// p-quantile over `samples` (microseconds), nearest-rank.
fn pct(samples: &mut [u64], p: f64) -> u64 {
    if samples.is_empty() {
        return 0;
    }
    samples.sort_unstable();
    let k = ((samples.len() as f64 * p).ceil() as usize).saturating_sub(1);
    samples[k.min(samples.len() - 1)]
}

fn main() {
    let clients = arg(1, 8).max(1) as usize;
    let batch = arg(2, 100).max(1) as usize;
    let seconds = arg(3, 12).max(3);
    let dir = TempDir::new("run");

    // Bind four listeners up front so the fourth address is known before any
    // node starts; node 4 is only started once the cluster has a leader.
    let net = TcpTransportConfig::default();
    let mut bound = Vec::new();
    let mut addrs = Vec::new();
    for i in 0..4 {
        let b = BoundTransport::bind(i + 1, "127.0.0.1:0".parse().unwrap(), net.clone()).unwrap();
        addrs.push(b.local_addr());
        bound.push(b);
    }
    let mut nodes = Vec::new();
    let mut transports: Vec<Slot> = Vec::new();
    for i in 0..3 {
        let id = i + 1;
        let peers: Vec<u64> = vec![1, 2, 3].into_iter().filter(|p| *p != id).collect();
        let (node, slot) = start(
            bound.remove(0),
            &addrs,
            node_cfg(id, vec![1, 2, 3], vec![]),
            peers,
            &dir.0,
        );
        nodes.push(node);
        transports.push(slot);
    }
    let handles: Arc<Vec<_>> = Arc::new(nodes.iter().map(|nd| nd.handle()).collect());
    let _ = pick_leader(&handles)
        .propose(xraft_kv::KvOp::put("warm", "up"))
        .unwrap()
        .wait();

    let stop = Arc::new(AtomicBool::new(false));
    let committed = Arc::new(AtomicU64::new(0));
    let failed = Arc::new(AtomicU64::new(0));
    let phase = Arc::new(AtomicU64::new(0));
    let t0 = Instant::now();

    println!(
        "3 nodes + 1 joining, {clients} client threads, batch {batch}, {seconds} s, membership change under load",
    );
    let mut workers = Vec::new();
    for w in 0..clients {
        let handles = handles.clone();
        let stop = stop.clone();
        let committed = committed.clone();
        let failed = failed.clone();
        let phase = phase.clone();
        workers.push(std::thread::spawn(move || {
            // (phase at completion, latency µs)
            let mut samples: Vec<(u64, u64)> = Vec::new();
            let mut rng = xraft_core::Rng::new(w as u64 + 1);
            let mut h = pick_leader(&handles);
            while !stop.load(Ordering::Relaxed) {
                let data: Vec<Vec<u8>> = (0..batch)
                    .map(|i| {
                        let key = format!("k{}", rng.next_u64() % 10_000);
                        xraft_kv::KvOp::put(key, format!("{w}-{i}"))
                    })
                    .collect();
                let start = Instant::now();
                let ok = match h.propose_batch(data) {
                    Ok(p) => p.wait_timeout(Duration::from_secs(10)).is_ok(),
                    Err(_) => false,
                };
                if ok {
                    samples.push((
                        phase.load(Ordering::Relaxed),
                        start.elapsed().as_micros() as u64,
                    ));
                    committed.fetch_add(batch as u64, Ordering::Relaxed);
                } else {
                    failed.fetch_add(1, Ordering::Relaxed);
                    std::thread::sleep(Duration::from_millis(5));
                    h = pick_leader(&handles);
                }
            }
            samples
        }));
    }

    // Phase 0: steady state. Phase 1: learner joining and catching up.
    // Phase 2: joint promotion. Phase 3: back to steady state with 4 voters.
    let phase_len = Duration::from_secs(seconds / 3);
    std::thread::sleep(phase_len);
    let t_join = t0.elapsed();
    phase.store(1, Ordering::Relaxed);
    let leader = pick_leader(&handles);
    for t in transports.iter() {
        t.lock()
            .unwrap()
            .as_ref()
            .unwrap()
            .add_peer(4, addrs[3])
            .unwrap();
    }
    let (learner, _) = start(
        bound.remove(0),
        &addrs,
        node_cfg(4, vec![1, 2, 3], vec![4]),
        vec![1, 2, 3],
        &dir.0,
    );
    let t_change = Instant::now();
    let r = leader
        .conf_change(ConfChange::add_learner(4))
        .unwrap()
        .wait_timeout(Duration::from_secs(20));
    println!(
        "add_learner(4): {:?} in {:?}   (leader applied {})",
        r.as_ref().map(|_| ()),
        t_change.elapsed(),
        leader.metrics().apply_ops
    );

    std::thread::sleep(phase_len);
    let t_promote = t0.elapsed();
    phase.store(2, Ordering::Relaxed);
    let t_change = Instant::now();
    let r = leader
        .conf_change(ConfChange::add_voter(4))
        .unwrap()
        .wait_timeout(Duration::from_secs(20));
    println!(
        "add_voter(4) via joint consensus: {:?} in {:?}",
        r.as_ref().map(|_| ()),
        t_change.elapsed()
    );
    let m = leader.metrics();
    println!(
        "leader conf counters: proposed {} committed {}   learner membership voters {:?}",
        m.conf_changes,
        m.conf_changes_committed,
        learner
            .handle()
            .membership()
            .map(|m| m.voters)
            .unwrap_or_default()
    );

    // Give the joint promotion a second under load, then measure the new
    // steady state with four voters.
    std::thread::sleep(Duration::from_secs(1));
    phase.store(3, Ordering::Relaxed);
    std::thread::sleep(phase_len.saturating_sub(Duration::from_secs(1)));
    let elapsed = t0.elapsed().as_secs_f64();
    stop.store(true, Ordering::Relaxed);
    let all: Vec<(u64, u64)> = workers
        .into_iter()
        .flat_map(|w| w.join().unwrap())
        .collect();
    let total = committed.load(Ordering::Relaxed);
    let fails = failed.load(Ordering::Relaxed);
    println!(
        "throughput: {:>10.0} proposals/s   committed {}   failed batches {}   join at {:.1}s   promote at {:.1}s",
        total as f64 / elapsed,
        total,
        fails,
        t_join.as_secs_f64(),
        t_promote.as_secs_f64()
    );
    for (name, p) in [
        ("steady (3 voters)", 0u64),
        ("learner catching up", 1),
        ("joint promotion", 2),
        ("steady (4 voters)", 3),
    ] {
        let mut lats: Vec<u64> = all
            .iter()
            .filter(|(ph, _)| *ph == p)
            .map(|(_, l)| *l)
            .collect();
        let n = lats.len();
        let p50 = pct(&mut lats, 0.5);
        let p99 = pct(&mut lats, 0.99);
        println!("  {name:<22} n={n:>7}   p50 {p50:>6} µs   p99 {p99:>6} µs");
    }
    let m = pick_leader(&handles).metrics();
    println!(
        "leader internals: fsyncs {}   apply batches {} / ops {}   outbound {} (dropped {})   inbound rejected {}",
        m.fsyncs, m.apply_batches, m.apply_ops, m.outbound, m.outbound_dropped, m.inbound_rejected
    );
    println!(
        "outbound by kind: {}",
        m.outbound_by_kind
            .iter()
            .map(|(k, v)| format!("{k}={v}"))
            .collect::<Vec<_>>()
            .join("  ")
    );
    let lm = learner.handle().metrics();
    println!(
        "learner internals:   fsyncs {}   apply batches {} / ops {}   inbound {}",
        lm.fsyncs, lm.apply_batches, lm.apply_ops, lm.inbound
    );
    for h in handles.iter() {
        if let Some(e) = h.error() {
            println!("node {} fatal error: {e}", h.id());
        }
    }
    if let Some(e) = learner.handle().error() {
        println!("node 4 fatal error: {e}");
    }
    let _ = learner.shutdown();
    for nd in nodes {
        let _ = nd.shutdown();
    }
}
