//! End-to-end benchmark: a real 3-node TCP cluster with file WALs on disk.
//!
//! ```text
//! cargo run --release -p xraft-runtime --example bench -- [clients] [batch] [seconds]
//! ```
//!
//! Reports committed proposals/s, end-to-end latency p50/p99 (client's view),
//! and the leader's internal counters (fsyncs, apply ops, dropped sends) so the
//! group-commit and batching effects are visible alongside throughput.
#![forbid(unsafe_code)]

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use xraft_core::{Config, Transport};
use xraft_kv::KvStateMachine;
use xraft_runtime::{Node, NodeConfig, NodeHandle};

/// The one node that currently believes it is leader; waits otherwise.
fn pick_leader(handles: &[NodeHandle<KvStateMachine>]) -> NodeHandle<KvStateMachine> {
    loop {
        let leaders: Vec<_> = handles.iter().filter(|h| h.is_leader()).collect();
        if leaders.len() == 1 {
            return leaders[0].clone();
        }
        std::thread::sleep(Duration::from_millis(20));
    }
}
use xraft_transport::{BoundTransport, TcpTransportConfig};
use xraft_wal::{Wal, WalOptions};

struct TempDir(PathBuf);

impl TempDir {
    fn new(tag: &str) -> Self {
        let base = std::env::var("XRAFT_TEST_DIR")
            .map(PathBuf::from)
            .unwrap_or_else(|_| std::env::temp_dir());
        let p = base.join(format!("xraft-bench-{tag}-{}", std::process::id()));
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

fn main() {
    let clients = arg(1, 4).max(1) as usize;
    let batch = arg(2, 32).max(1) as usize;
    let seconds = arg(3, 10).max(1);
    // 25 ms ticks with a 500 ms–1 s election timeout: robust to a dev machine
    // whose scheduler may starve a thread for a hundred milliseconds.
    let tick = Duration::from_millis(25);
    let dir = TempDir::new("e2e");
    let n = 3u64;

    let net = TcpTransportConfig::default();
    let mut bound = Vec::new();
    let mut addrs: Vec<SocketAddr> = Vec::new();
    for i in 0..n {
        let b = BoundTransport::bind(i + 1, "127.0.0.1:0".parse().unwrap(), net.clone()).unwrap();
        addrs.push(b.local_addr());
        bound.push(b);
    }
    let mut nodes = Vec::new();
    for i in 0..n {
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
            raft: Config::new(id, (1..=n).collect())
                .with_election_tick(20)
                .with_heartbeat_tick(5)
                .with_entropy_audit(std::env::var("XRAFT_NO_AUDIT").is_err()),
            tick,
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
    // Warm up: commit one entry so the election no-op is behind us.
    let _ = pick_leader(&handles)
        .propose(xraft_kv::KvOp::put("warm", "up"))
        .unwrap()
        .wait();

    let stop = Arc::new(AtomicBool::new(false));
    let committed = Arc::new(AtomicU64::new(0));
    let failed = Arc::new(AtomicU64::new(0));

    println!(
        "3 nodes, {clients} client threads, batch {batch}, {} s, 128 B values, file WAL with group commit",
        seconds
    );
    let t0 = Instant::now();
    let mut workers = Vec::new();
    for w in 0..clients {
        let handles = handles.clone();
        let stop = stop.clone();
        let committed = committed.clone();
        let failed = failed.clone();
        workers.push(std::thread::spawn(move || {
            let lat = xraft_runtime::metrics::Histogram::default();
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
                    lat.record(start.elapsed());
                    committed.fetch_add(batch as u64, Ordering::Relaxed);
                } else {
                    // Back off and re-route: leadership may have moved.
                    failed.fetch_add(1, Ordering::Relaxed);
                    std::thread::sleep(Duration::from_millis(5));
                    h = pick_leader(&handles);
                }
            }
            lat
        }));
    }
    std::thread::sleep(Duration::from_secs(seconds));
    stop.store(true, Ordering::Relaxed);
    let elapsed = t0.elapsed().as_secs_f64();
    let lats: Vec<_> = workers.into_iter().map(|w| w.join().unwrap()).collect();

    let total = committed.load(Ordering::Relaxed);
    let fails = failed.load(Ordering::Relaxed);
    println!(
        "throughput: {:>10.0} proposals/s   committed {}   failed batches {}",
        total as f64 / elapsed,
        total,
        fails
    );
    let p = |q: f64| -> u64 {
        // Merge per-thread histograms by weighting their percentiles with counts.
        let mut samples: Vec<(u64, u64)> = lats
            .iter()
            .map(|h| {
                let s = h.snapshot();
                (s.count, percentile_of(h, q))
            })
            .collect();
        samples.sort_unstable();
        let half: u64 = samples.iter().map(|s| s.0).sum::<u64>() / 2;
        let mut acc = 0;
        for (c, v) in &samples {
            acc += c;
            if acc >= half {
                return *v;
            }
        }
        samples.last().map(|s| s.1).unwrap_or(0)
    };
    println!(
        "latency (client view): p50 {:>6} µs   p99 {:>6} µs",
        p(0.5),
        p(0.99)
    );
    let m = pick_leader(&handles).metrics();
    println!(
        "leader internals: fsyncs {} ({} ops)   apply batches {} / ops {}   outbound {} (dropped {})   ticks {}",
        m.fsyncs,
        m.fsync_ops,
        m.apply_batches,
        m.apply_ops,
        m.outbound,
        m.outbound_dropped,
        m.ticks
    );
    println!(
        "outbound by kind: {}",
        m.outbound_by_kind
            .iter()
            .map(|(k, v)| format!("{k}={v}"))
            .collect::<Vec<_>>()
            .join("  ")
    );
    println!(
        "entries carried by outbound AppendEntries: {}   inbound {} (rejected {})",
        m.outbound_entries, m.inbound, m.inbound_rejected
    );
    println!(
        "ordering: {} log batches for {} submissions ({:.2} submissions/batch)   reads {} (failed {})   entropy divergences {}",
        m.order_batches,
        m.order_parts,
        m.order_parts as f64 / m.order_batches.max(1) as f64,
        m.reads,
        m.read_failed,
        m.entropy_divergences
    );
    for h in handles.iter() {
        if let Some(e) = h.error() {
            println!("node {} fatal error: {e}", h.id());
        }
    }
    println!(
        "group-commit factor: {:.1} proposals per fsync",
        total as f64 / m.fsyncs.max(1) as f64
    );
    for nd in nodes {
        let _ = nd.shutdown();
    }
}

fn percentile_of(h: &xraft_runtime::metrics::Histogram, q: f64) -> u64 {
    // The histogram exposes fixed percentiles; interpolate between p50 and p99
    // is unnecessary here — the bench only asks for those two.
    let s = h.snapshot();
    if (q - 0.5).abs() < 1e-6 {
        s.p50_us
    } else {
        s.p99_us
    }
}
