//! Read-path benchmark: lease reads on the leader versus Follower ReadIndex
//! spread across replicas, and lease-local stale reads on followers, on a
//! real 3-node TCP cluster with file WALs.
//!
//! ```text
//! cargo run --release -p xraft-runtime --example read_bench -- [readers] [seconds] [writers]
//! ```
//!
//! `writers` background writers keep the log moving so reads are not served
//! from a static log. Reports reads/s and end-to-end p50/p99 for:
//! - `leader`: every reader on the leader, served from its lease (no network),
//! - `spread`: readers round-robin over all three nodes; followers ask the
//!   leader for a read index (one message per batch) and serve from their own copy,
//! - `spread stale`: followers serve from their own state under a lease — no
//!   message at all, but behind the leader by the commit-push latency.
#![forbid(unsafe_code)]

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use xraft_core::{Config, Transport};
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
        let p = base.join(format!("xraft-readbench-{tag}-{}", std::process::id()));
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

fn pct(samples: &mut [u64], p: f64) -> u64 {
    if samples.is_empty() {
        return 0;
    }
    samples.sort_unstable();
    let k = ((samples.len() as f64 * p).ceil() as usize).saturating_sub(1);
    samples[k.min(samples.len() - 1)]
}

fn read_key(
    h: &NodeHandle<KvStateMachine>,
    key: String,
    stale: bool,
) -> Result<u64, xraft_core::Error> {
    let start = Instant::now();
    let r = if stale {
        h.read_stale(move |sm: &KvStateMachine| sm.get(&key))?
    } else {
        h.read(move |sm: &KvStateMachine| sm.get(&key))?
    };
    let (v, _) = r.wait()?;
    let _ = v;
    Ok(start.elapsed().as_micros() as u64)
}

/// Run `readers` threads for `seconds`, each reading in a closed loop from
/// the nodes selected by `pick`. Returns per-read latencies.
fn run_readers(
    handles: &[NodeHandle<KvStateMachine>],
    readers: usize,
    seconds: u64,
    spread: bool,
    stale: bool,
) -> (u64, Vec<u64>) {
    let leader = pick_leader(handles);
    let stop = Arc::new(AtomicBool::new(false));
    let ok = Arc::new(AtomicU64::new(0));
    let failed = Arc::new(AtomicU64::new(0));
    let mut workers = Vec::new();
    for w in 0..readers {
        let stop = stop.clone();
        let ok = ok.clone();
        let failed = failed.clone();
        let mut h = leader.clone();
        if spread {
            h = handles[w % handles.len()].clone();
        }
        workers.push(std::thread::spawn(move || {
            let mut lats = Vec::new();
            let mut rng = xraft_core::Rng::new(w as u64 + 1);
            while !stop.load(Ordering::Relaxed) {
                match read_key(&h, format!("k{}", rng.next_u64() % 1000), stale) {
                    Ok(l) => {
                        lats.push(l);
                        ok.fetch_add(1, Ordering::Relaxed);
                    }
                    Err(_) => {
                        failed.fetch_add(1, Ordering::Relaxed);
                        std::thread::sleep(Duration::from_millis(2));
                    }
                }
            }
            lats
        }));
    }
    std::thread::sleep(Duration::from_secs(seconds));
    stop.store(true, Ordering::Relaxed);
    let lats: Vec<u64> = workers
        .into_iter()
        .flat_map(|w| w.join().unwrap())
        .collect();
    (ok.load(Ordering::Relaxed), lats)
}

fn main() {
    let readers = arg(1, 4).max(1) as usize;
    let seconds = arg(2, 6).max(1);
    let writers = arg(3, 2) as usize;
    let dir = TempDir::new("run");

    let net = TcpTransportConfig::default();
    let mut bound = Vec::new();
    let mut addrs = Vec::new();
    for i in 0..3 {
        let b = BoundTransport::bind(i + 1, "127.0.0.1:0".parse().unwrap(), net.clone()).unwrap();
        addrs.push(b.local_addr());
        bound.push(b);
    }
    let mut nodes = Vec::new();
    for i in 0..3 {
        let id = i + 1;
        let peers: Vec<(u64, SocketAddr)> = addrs
            .iter()
            .enumerate()
            .map(|(j, a)| (j as u64 + 1, *a))
            .filter(|(j, _)| *j != id)
            .collect();
        let factory: xraft_runtime::TransportFactory = {
            let b = bound.remove(0);
            Box::new(move |sink| Ok(b.start(peers, sink)? as Arc<dyn Transport>))
        };
        let cfg = NodeConfig {
            raft: Config::new(id, vec![1, 2, 3])
                .with_election_tick(20)
                .with_heartbeat_tick(5)
                .with_follower_lease_read(true),
            tick: Duration::from_millis(25),
            snapshot_entries: 0,
            ..Default::default()
        };
        let store = Box::new(
            Wal::open_with(
                dir.0.join(format!("node-{id}")),
                WalOptions::default().with_segment_size(32 * 1024 * 1024),
            )
            .unwrap(),
        );
        nodes.push(Node::start(cfg, KvStateMachine::new(), store, factory).unwrap());
    }
    let handles: Arc<Vec<_>> = Arc::new(nodes.iter().map(|nd| nd.handle()).collect());
    let leader = pick_leader(&handles);
    // Warm the log so reads have something to see.
    for i in 0..1000u64 {
        let _ = leader.propose(xraft_kv::KvOp::put(format!("k{i}"), "v"));
    }
    let _ = pick_leader(&handles)
        .propose(xraft_kv::KvOp::put("warm", "up"))
        .unwrap()
        .wait();

    // Background writers.
    let stop = Arc::new(AtomicBool::new(false));
    let written = Arc::new(AtomicU64::new(0));
    let mut ws = Vec::new();
    for w in 0..writers {
        let handles = handles.clone();
        let stop = stop.clone();
        let written = written.clone();
        ws.push(std::thread::spawn(move || {
            let mut rng = xraft_core::Rng::new(1000 + w as u64);
            let mut h = pick_leader(&handles);
            while !stop.load(Ordering::Relaxed) {
                let data: Vec<Vec<u8>> = (0..50)
                    .map(|_| xraft_kv::KvOp::put(format!("k{}", rng.next_u64() % 1000), "w"))
                    .collect();
                let committed = match h.propose_batch(data) {
                    Ok(p) => p.wait_timeout(Duration::from_secs(10)).is_ok(),
                    Err(_) => false,
                };
                if committed {
                    written.fetch_add(50, Ordering::Relaxed);
                } else {
                    std::thread::sleep(Duration::from_millis(5));
                    h = pick_leader(&handles);
                }
            }
        }));
    }

    println!(
        "3 nodes, {readers} reader threads, {seconds} s each phase, {writers} background writers, 50-cmd batches"
    );
    for (name, spread, stale) in [
        ("leader (lease)", false, false),
        ("spread (follower ReadIndex)", true, false),
        ("spread stale (follower lease)", true, true),
    ] {
        let (ok, mut lats) = run_readers(&handles, readers, seconds, spread, stale);
        let p50 = pct(&mut lats, 0.5);
        let p99 = pct(&mut lats, 0.99);
        println!(
            "  {name:<30} {:>9.0} reads/s   p50 {p50:>6} µs   p99 {p99:>6} µs",
            ok as f64 / seconds as f64
        );
    }
    stop.store(true, Ordering::Relaxed);
    for w in ws {
        let _ = w.join();
    }
    let leader = pick_leader(&handles);
    let total_reads: u64 = handles.iter().map(|h| h.metrics().reads).sum();
    let batches: u64 = handles.iter().map(|h| h.metrics().read_batches).sum();
    let stale_local: u64 = handles.iter().map(|h| h.metrics().stale_local).sum();
    println!(
        "background writes committed: {}   leader entropy divergences: {}   reads {total_reads}, anchoring batches {batches}, stale served locally {stale_local}",
        written.load(Ordering::Relaxed),
        leader.metrics().entropy_divergences
    );
    for nd in nodes {
        let _ = nd.shutdown();
    }
}
