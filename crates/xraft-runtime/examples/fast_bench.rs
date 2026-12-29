//! Fast Mode benchmark: a real 3-node TCP cluster with file WALs on disk.
//!
//! ```text
//! cargo run --release -p xraft-runtime --example fast_bench -- [clients] [batch] [seconds]
//! ```
//!
//! Three phases on the same cluster, each with `clients` closed-loop threads
//! submitting `batch` commands per iteration:
//! - `raft @leader`: `propose_batch` on the leader; completes when applied.
//! - `fast @leader`: one `propose_fast` per command on the leader; completes
//!   at the fast quorum (own accept + one follower's), before the apply.
//! - `fast @followers`: the same, proposed on the followers round-robin — the
//!   client talks to the nearest replica, the leader only orders.
//!
//! Reports proposals/s and per-command latency p50/p99, then the leader's
//! counters so the cost of ordering (fsyncs, entries) is visible next to the
//! latency it no longer gates.
#![forbid(unsafe_code)]

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use xraft_core::{Config, Transport};
use xraft_kv::KvStateMachine;
use xraft_runtime::{MetricsSnapshot, Node, NodeConfig, NodeHandle};
use xraft_transport::{BoundTransport, TcpTransportConfig};
use xraft_wal::{Wal, WalOptions};

struct TempDir(PathBuf);

impl TempDir {
    fn new(tag: &str) -> Self {
        let base = std::env::var("XRAFT_TEST_DIR")
            .map(PathBuf::from)
            .unwrap_or_else(|_| std::env::temp_dir());
        let p = base.join(format!("xraft-fastbench-{tag}-{}", std::process::id()));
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

#[derive(Clone, Copy)]
enum Mode {
    Raft,
    Fast,
}

/// Every command's latency is recorded as the batch's elapsed time (all
/// commands of a batch are in flight together), sampled every 8th so the
/// vectors stay small.
const SAMPLE_EVERY: u64 = 8;

fn run_phase(
    handles: &[NodeHandle<KvStateMachine>],
    clients: usize,
    batch: usize,
    seconds: u64,
    mode: Mode,
    on_followers: bool,
    client_base: u64,
) -> (u64, u64, Vec<u64>) {
    let leader = pick_leader(handles);
    let followers: Vec<NodeHandle<KvStateMachine>> =
        handles.iter().filter(|h| !h.is_leader()).cloned().collect();
    let stop = Arc::new(AtomicBool::new(false));
    let ok = Arc::new(AtomicU64::new(0));
    let failed = Arc::new(AtomicU64::new(0));
    let mut workers = Vec::new();
    for w in 0..clients {
        let stop = stop.clone();
        let ok = ok.clone();
        let failed = failed.clone();
        let all = handles.to_vec();
        let followers = followers.clone();
        let mut h = if on_followers && !followers.is_empty() {
            followers[w % followers.len()].clone()
        } else {
            leader.clone()
        };
        workers.push(std::thread::spawn(move || {
            let mut lats: Vec<u64> = Vec::new();
            let mut rng = xraft_core::Rng::new(w as u64 + 1);
            let mut seq = 0u64;
            let mut seen = 0u64;
            while !stop.load(Ordering::Relaxed) {
                let keys: Vec<String> = (0..batch)
                    .map(|_| format!("k{}", rng.next_u64() % 10_000))
                    .collect();
                let start = Instant::now();
                let mut good = false;
                match mode {
                    Mode::Raft => {
                        let data: Vec<Vec<u8>> = keys
                            .iter()
                            .map(|k| xraft_kv::KvOp::put(k, format!("{w}")))
                            .collect();
                        if let Ok(p) = h.propose_batch(data) {
                            good = p.wait_timeout(Duration::from_secs(10)).is_ok();
                        }
                    }
                    Mode::Fast => {
                        // Open loop within the batch: every command is in
                        // flight before the first one is waited for, so the
                        // leader orders them together.
                        let mut pending = Vec::with_capacity(batch);
                        for k in &keys {
                            seq += 1;
                            match h.propose_fast(
                                client_base + w as u64 + 1,
                                seq,
                                xraft_kv::KvOp::put(k, format!("{w}")),
                            ) {
                                Ok(p) => pending.push(p),
                                Err(_) => break,
                            }
                        }
                        good = pending.len() == batch
                            && pending
                                .into_iter()
                                .all(|p| p.wait_timeout(Duration::from_secs(10)).is_ok());
                    }
                }
                if good {
                    let us = start.elapsed().as_micros() as u64;
                    for _ in 0..batch {
                        seen += 1;
                        if seen % SAMPLE_EVERY == 0 {
                            lats.push(us);
                        }
                    }
                    ok.fetch_add(batch as u64, Ordering::Relaxed);
                } else {
                    failed.fetch_add(batch as u64, Ordering::Relaxed);
                    std::thread::sleep(Duration::from_millis(5));
                    h = if on_followers && !followers.is_empty() {
                        followers[w % followers.len()].clone()
                    } else {
                        pick_leader(&all)
                    };
                }
            }
            lats
        }));
    }
    std::thread::sleep(Duration::from_secs(seconds));
    stop.store(true, Ordering::Relaxed);
    let mut samples: Vec<u64> = workers
        .into_iter()
        .flat_map(|w| w.join().unwrap())
        .collect();
    samples.sort_unstable();
    (
        ok.load(Ordering::Relaxed),
        failed.load(Ordering::Relaxed),
        samples,
    )
}

fn pct(sorted: &[u64], q: f64) -> u64 {
    if sorted.is_empty() {
        return 0;
    }
    let k = ((sorted.len() as f64 * q).ceil() as usize).saturating_sub(1);
    sorted[k.min(sorted.len() - 1)]
}

fn diff_kind(before: &MetricsSnapshot, after: &MetricsSnapshot, kind: &str) -> u64 {
    let get = |m: &MetricsSnapshot| {
        m.outbound_by_kind
            .iter()
            .find(|(k, _)| *k == kind)
            .map(|(_, v)| *v)
            .unwrap_or(0)
    };
    get(after).saturating_sub(get(before))
}

fn main() {
    let clients = arg(1, 8).max(1) as usize;
    let batch = arg(2, 100).max(1) as usize;
    let seconds = arg(3, 6).max(1);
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
                .with_fast_mode(true)
                // XRAFT_FAST_STRONG=1: answer fast proposals only once their
                // ordering entry committed (Step 7's strong ordering).
                .with_fast_order_before_ack(std::env::var("XRAFT_FAST_STRONG").is_ok())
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
    let _ = pick_leader(&handles)
        .propose(xraft_kv::KvOp::put("warm", "up"))
        .unwrap()
        .wait();

    println!(
        "3 nodes, {clients} client threads, batch {batch}, {seconds} s per phase, file WAL with group commit"
    );
    // Each phase gets its own client id range: a (client, seq) pair is a
    // session, and reusing one across phases would be deduplicated.
    for (phase, (name, mode, on_followers)) in [
        ("raft @leader (completes on apply)", Mode::Raft, false),
        ("fast @leader (completes at quorum)", Mode::Fast, false),
        ("fast @followers (nearest replica)", Mode::Fast, true),
    ]
    .into_iter()
    .enumerate()
    {
        let leader = pick_leader(&handles);
        let before = leader.metrics();
        let (ok, failed, samples) = run_phase(
            &handles,
            clients,
            batch,
            seconds,
            mode,
            on_followers,
            1000 * phase as u64,
        );
        let after = pick_leader(&handles).metrics();
        println!(
            "  {name:<40} {:>9.0} proposals/s   p50 {:>6} µs   p99 {:>6} µs   failed {failed}",
            ok as f64 / seconds as f64,
            pct(&samples, 0.5),
            pct(&samples, 0.99),
        );
        if let Mode::Fast = mode {
            println!(
                "    leader: fast committed {}   duplicates skipped {}   fsyncs {}   apply ops {}   outbound FastAccept {} / FastAcceptResp {}",
                after.fast_committed - before.fast_committed,
                after.fast_duplicates,
                after.fsyncs - before.fsyncs,
                after.apply_ops - before.apply_ops,
                diff_kind(&before, &after, "FastAccept"),
                diff_kind(&before, &after, "FastAcceptResp"),
            );
        } else {
            println!(
                "    leader: fsyncs {}   apply ops {}   order batches {}",
                after.fsyncs - before.fsyncs,
                after.apply_ops - before.apply_ops,
                after.order_batches - before.order_batches
            );
        }
    }
    let leader = pick_leader(&handles);
    let m = leader.metrics();
    println!(
        "leader totals: fast proposals {} committed {} dropped {}   duplicates {}   entropy divergences {}",
        m.fast_proposals,
        m.fast_committed,
        m.fast_dropped,
        m.fast_duplicates,
        m.entropy_divergences
    );
    for h in handles.iter() {
        if let Some(e) = h.error() {
            println!("node {} fatal error: {e}", h.id());
        }
    }
    for nd in nodes {
        let _ = nd.shutdown();
    }
}
