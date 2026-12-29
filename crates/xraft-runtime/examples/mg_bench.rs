//! Multi-group benchmark: a 3-node TCP cluster in one process, each node a
//! `Server` hosting G Raft groups on W shared raft workers and F fsync
//! threads, with one connection per peer carrying every group.
//!
//! ```text
//! cargo run --release -p xraft-runtime --example mg_bench -- [groups] [clients] [batch] [seconds] [workers] [fsync_threads] [idle_seconds] [shared] [domains]
//! ```
//!
//! `shared=1` hosts the groups in shared durability domains (one log, one fsync
//! per drain for its members) instead of one WAL per group; `domains` says how
//! many such logs a node keeps, defaulting to the fsync thread count — one log
//! for the whole node serialises what separate files flush in parallel.
//! `fsync_threads=0` sizes the pool to the host. Reports total committed
//! proposals/s across all groups, client-side p50/p99, the physical fsync round
//! trips and the proposals they carried, where the leaders landed, and — after
//! the load stops — the raft workers' CPU share and message rate of G idle
//! groups: the cost of merely hosting them.
#![forbid(unsafe_code)]

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use xraft_core::{Config, Transport};
use xraft_kv::{KvOp, KvStateMachine};
use xraft_runtime::metrics::Histogram;
use xraft_runtime::{GroupHandle, GroupOptions, Server, ServerConfig, ServerMetricsSnapshot};
use xraft_transport::{BoundTransport, TcpTransportConfig};
use xraft_wal::{SharedDomain, SharedOptions, Wal, WalOptions};

struct TempDir(PathBuf);

impl TempDir {
    fn new(tag: &str) -> Self {
        let base = std::env::var("XRAFT_TEST_DIR")
            .map(PathBuf::from)
            .unwrap_or_else(|_| std::env::temp_dir());
        let p = base.join(format!("xraft-mgbench-{tag}-{}", std::process::id()));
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

type Handles = Arc<Vec<Vec<GroupHandle>>>;

/// The one node that currently leads group `g`; waits for an election.
fn pick_leader(handles: &Handles, g: u64) -> GroupHandle {
    loop {
        let leaders: Vec<_> = handles
            .iter()
            .filter(|node| node[g as usize].is_leader())
            .collect();
        if leaders.len() == 1 {
            return leaders[0][g as usize].clone();
        }
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// Sum of a per-group metric over every group on every node.
fn sum_metrics(handles: &Handles, f: impl Fn(&xraft_runtime::MetricsSnapshot) -> u64) -> u64 {
    handles
        .iter()
        .map(|node| node.iter().map(|h| f(&h.metrics())).sum::<u64>())
        .sum()
}

fn sum_server(servers: &[Server], f: impl Fn(&ServerMetricsSnapshot) -> u64) -> u64 {
    servers.iter().map(|s| f(&s.metrics())).sum()
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let groups = arg(1, 8).max(1);
    let clients = arg(2, 8).max(1) as usize;
    let batch = arg(3, 32).max(1) as usize;
    let seconds = arg(4, 10).max(1);
    let idle_seconds = arg(7, 3).max(1);
    let mut cfg = ServerConfig::default();
    if arg(5, 0) > 0 {
        cfg.workers = arg(5, 0) as usize;
    }
    if arg(6, 0) > 0 {
        cfg.fsync_threads = arg(6, 0) as usize;
    }
    let workers = cfg.workers;
    let fsync_threads = cfg.effective_fsync_threads();
    // Argument 8: host every group of a node in one shared durability domain
    // (one log, one fsync per drain) instead of one WAL per group. Everything
    // else — workers, clients, batch, window — stays identical, so the two runs
    // are an A/B of the durability layout alone.
    let shared = arg(8, 0) > 0;
    // Measured rule (§32.4): one domain serialises every group on one file's
    // fsyncs; K ≈ fsync_threads keeps both the merging and the parallel flushes.
    let domain_count = if arg(9, 0) > 0 {
        arg(9, 0) as usize
    } else {
        fsync_threads
    };
    let audit = std::env::var("XRAFT_NO_AUDIT").is_err();

    let dir = TempDir::new("e2e");
    let n = 3u64;
    let tick = Duration::from_millis(10);
    let net = TcpTransportConfig::default();
    let mut bound = Vec::new();
    let mut addrs: Vec<SocketAddr> = Vec::new();
    for i in 0..n {
        let b = BoundTransport::bind(i + 1, "127.0.0.1:0".parse().unwrap(), net.clone()).unwrap();
        addrs.push(b.local_addr());
        bound.push(b);
    }
    let t0 = Instant::now();
    let mut servers = Vec::new();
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
        servers.push(Server::start(cfg.clone(), factory).unwrap());
    }
    // Open every group on every node before moving to the next group, as a
    // controller would: a group whose replicas come up seconds apart elects
    // among the early ones, and the late node would end up leading nothing.
    let wal_opts = WalOptions::default()
        .with_segment_size(4 * 1024 * 1024)
        .with_preallocate(std::env::var("XRAFT_MG_PREALLOC").is_ok());
    // `domains` domains per node, opened once: group g is a view of domain
    // g % domains. One domain merges every group into one fsync but also
    // serialises them on one file; several keep both the merging and the
    // parallel flushes of separate files.
    let domains: Vec<Option<Vec<SharedDomain>>> = (0..n)
        .map(|i| {
            if shared {
                Some(
                    (0..domain_count)
                        .map(|k| {
                            SharedDomain::open_with(
                                dir.0.join(format!("node-{}", i + 1)).join(format!("d{k}")),
                                SharedOptions {
                                    segment_size: 4 * 1024 * 1024,
                                    preallocate: std::env::var("XRAFT_MG_PREALLOC").is_ok(),
                                },
                            )
                            .unwrap()
                        })
                        .collect(),
                )
            } else {
                None
            }
        })
        .collect();
    for g in 0..groups {
        for (i, server) in servers.iter().enumerate() {
            let id = i as u64 + 1;
            let raft = Config::new(id, (1..=n).collect())
                .with_election_tick(20)
                .with_heartbeat_tick(5)
                .with_entropy_audit(audit);
            // One log per group (decision J): a preallocated segment claims
            // its full size on disk up front, which at G × nodes × segment
            // bytes is the hosting cost of many groups — so segments are
            // small and grow on demand unless XRAFT_MG_PREALLOC=1 asks for
            // the single-group layout. The shared domain pays that cost once
            // per node instead of once per group.
            let store: Box<dyn xraft_core::LogStore> = match &domains[i] {
                Some(ds) => Box::new(ds[(g as usize) % ds.len()].group(g)),
                None => Box::new(
                    Wal::open_with(
                        dir.0.join(format!("node-{id}")).join(format!("group-{g}")),
                        wal_opts.clone(),
                    )
                    .unwrap(),
                ),
            };
            server.open_group(
                g,
                raft,
                KvStateMachine::new(),
                store,
                Some(GroupOptions {
                    tick,
                    snapshot_entries: 0,
                    ..GroupOptions::from(&cfg)
                }),
            )?;
        }
    }
    let open_took = t0.elapsed();
    let handles: Handles = Arc::new(
        servers
            .iter()
            .map(|s| (0..groups).map(|g| s.group(g).expect("open")).collect())
            .collect(),
    );
    let leaders: Vec<GroupHandle> = (0..groups).map(|g| pick_leader(&handles, g)).collect();
    let leader_nodes: Vec<u64> = leaders.iter().map(|h| h.id()).collect();
    println!(
        "3 nodes × {groups} groups, {workers} workers + {fsync_threads} fsync threads per node, {clients} client threads, batch {batch}, {seconds} s, 128 B values, {} (opened in {open_took:?})",
        if shared {
            format!("{domain_count} shared logs per node")
        } else {
            "one log per group".to_string()
        }
    );
    println!(
        "leaders per node: {}",
        (1..=n)
            .map(|id| format!(
                "node {id}: {}",
                leader_nodes.iter().filter(|x| **x == id).count()
            ))
            .collect::<Vec<_>>()
            .join(", ")
    );

    let stop = Arc::new(AtomicBool::new(false));
    let committed = Arc::new(AtomicU64::new(0));
    let failed = Arc::new(AtomicU64::new(0));
    let fsyncs_before = sum_metrics(&handles, |m| m.fsyncs);
    let sync_before = (
        sum_server(&servers, |m| m.sync_jobs),
        sum_server(&servers, |m| m.sync_wait_ns),
        sum_server(&servers, |m| m.sync_run_ns),
        sum_server(&servers, |m| m.sync_coalesced),
    );

    let load_t0 = Instant::now();
    let mut workers_handles = Vec::new();
    for w in 0..clients {
        let handles = handles.clone();
        let stop = stop.clone();
        let committed = committed.clone();
        let failed = failed.clone();
        let mut leaders = leaders.clone();
        workers_handles.push(std::thread::spawn(move || {
            let lat = Histogram::default();
            let mut rng = xraft_core::Rng::new(w as u64 + 1);
            while !stop.load(Ordering::Relaxed) {
                let g = (rng.next_u64() % groups) as usize;
                let data: Vec<Vec<u8>> = (0..batch)
                    .map(|i| {
                        let key = format!("k{}", rng.next_u64() % 10_000);
                        KvOp::put(key, format!("{w}-{i}"))
                    })
                    .collect();
                let start = Instant::now();
                let ok = match leaders[g].propose_batch(data) {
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
                    leaders[g] = pick_leader(&handles, g as u64);
                }
            }
            lat
        }));
    }
    std::thread::sleep(Duration::from_secs(seconds));
    stop.store(true, Ordering::Relaxed);
    let elapsed = load_t0.elapsed().as_secs_f64();
    let lats: Vec<_> = workers_handles
        .into_iter()
        .map(|w| w.join().unwrap())
        .collect();

    let total = committed.load(Ordering::Relaxed);
    let fails = failed.load(Ordering::Relaxed);
    let fsyncs = sum_metrics(&handles, |m| m.fsyncs) - fsyncs_before;
    println!(
        "throughput: {:>10.0} proposals/s   committed {total}   failed batches {fails}   ({:.1} proposals/s per group)",
        total as f64 / elapsed,
        total as f64 / elapsed / groups as f64
    );
    let p = |q: f64| -> u64 {
        let mut samples: Vec<(u64, u64)> = lats
            .iter()
            .map(|h| {
                let s = h.snapshot();
                (
                    s.count,
                    if (q - 0.5).abs() < 1e-6 {
                        s.p50_us
                    } else {
                        s.p99_us
                    },
                )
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
        "latency (client view, batches): p50 {:>6} µs   p99 {:>6} µs",
        p(0.5),
        p(0.99)
    );
    let ticks = sum_metrics(&handles, |m| m.ticks);
    let outbound = sum_metrics(&handles, |m| m.outbound);
    let dropped = sum_metrics(&handles, |m| m.outbound_dropped);
    let sync_jobs = sum_server(&servers, |m| m.sync_jobs) - sync_before.0;
    let sync_wait = sum_server(&servers, |m| m.sync_wait_ns) - sync_before.1;
    let sync_run = sum_server(&servers, |m| m.sync_run_ns) - sync_before.2;
    let sync_coalesced = sum_server(&servers, |m| m.sync_coalesced) - sync_before.3;
    let sync_run_count = sync_jobs - sync_coalesced;
    // Physical round trips, not durability reports: with a shared domain one
    // fsync reports to every group it covered, so the per-group counter counts
    // groups told, not flushes issued.
    println!(
        "fsync round trips on all nodes: {sync_run_count}   → {:.1} committed proposals per fsync ({:.0} proposals/s per fsync/s)   durability reports to groups: {fsyncs}",
        total as f64 / sync_run_count.max(1) as f64,
        (total as f64 / elapsed) / (sync_run_count.max(1) as f64 / elapsed)
    );
    println!(
        "raft: ticks {ticks}   outbound messages {outbound} (dropped {dropped}, {:.2}%)",
        dropped as f64 * 100.0 / outbound.max(1) as f64
    );
    println!(
        "sync pool on all nodes: {sync_jobs} batches handed over, {sync_coalesced} coalesced into a newer batch of the same log   queue wait avg {:.0} µs   fsync avg {:.0} µs   ({} fsync/s per node, {} ms of fsync per second per node)",
        sync_wait as f64 / 1e3 / sync_jobs.max(1) as f64,
        sync_run as f64 / 1e3 / sync_run_count.max(1) as f64,
        sync_run_count as f64 / elapsed / n as f64,
        sync_run as f64 / 1e6 / elapsed / n as f64
    );

    // Idle cost: no client load, every group heartbeating.
    let busy0 = sum_server(&servers, |m| m.worker_busy_ns);
    let turns0 = sum_server(&servers, |m| m.worker_turns);
    let outbound0 = sum_metrics(&handles, |m| m.outbound);
    let fsyncs0 = sum_metrics(&handles, |m| m.fsyncs);
    let idle_t0 = Instant::now();
    std::thread::sleep(Duration::from_secs(idle_seconds));
    let idle_elapsed = idle_t0.elapsed().as_secs_f64();
    let busy = (sum_server(&servers, |m| m.worker_busy_ns) - busy0) as f64;
    let turns = sum_server(&servers, |m| m.worker_turns) - turns0;
    let idle_outbound = sum_metrics(&handles, |m| m.outbound) - outbound0;
    let idle_fsyncs = sum_metrics(&handles, |m| m.fsyncs) - fsyncs0;
    let all_workers = (workers * n as usize) as f64;
    println!(
        "idle ({idle_elapsed:.1} s, {groups} groups × {n} nodes): raft workers {:.2}% of one CPU (busy {:.1} ms/s over {} workers, {} turns/s)   messages {:.0}/s   fsyncs {idle_fsyncs}",
        busy / (idle_elapsed * 1e9) / all_workers * 100.0,
        busy / 1e6 / idle_elapsed,
        all_workers as u64,
        turns as f64 / idle_elapsed,
        idle_outbound as f64 / idle_elapsed
    );
    println!(
        "idle per group per node: {:.1} µs CPU/s   {:.1} messages/s",
        busy / 1e3 / idle_elapsed / (groups * n) as f64,
        idle_outbound as f64 / idle_elapsed / (groups * n) as f64
    );
    // What a Prometheus scrape costs on this host: collect + render, the whole
    // body an endpoint would write. Runs here, off the raft workers.
    for (label, opts) in [
        ("per-group", xraft_runtime::export::ExportOptions::default()),
        (
            "per-group+kind",
            xraft_runtime::export::ExportOptions {
                per_kind: true,
                ..Default::default()
            },
        ),
        (
            "process-only",
            xraft_runtime::export::ExportOptions {
                per_group: false,
                per_kind: false,
            },
        ),
    ] {
        let t = Instant::now();
        let samples = xraft_runtime::export::collect(&servers[0], &opts);
        let text = xraft_runtime::export::render(1, &servers[0].metrics(), &samples, &opts);
        let us = t.elapsed().as_micros();
        println!(
            "scrape {label}: {us} µs, {} bytes, {} series",
            text.len(),
            text.lines().filter(|l| !l.starts_with('#')).count()
        );
    }
    for (i, s) in servers.iter().enumerate() {
        let m = s.metrics();
        if m.groups_halted > 0 || m.unknown_group_dropped > 0 || !m.running {
            println!(
                "node {}: halted {} unknown-group drops {} running {}",
                i + 1,
                m.groups_halted,
                m.unknown_group_dropped,
                m.running
            );
        }
    }
    for node in handles.iter() {
        for h in node.iter() {
            if let Some(e) = h.error() {
                println!("node {} group {} fatal error: {e}", h.id(), h.group());
            }
        }
    }
    let t = Instant::now();
    let mut drained = 0;
    for s in servers {
        s.shutdown()?;
        drained += 1;
    }
    println!(
        "shutdown of {drained} servers × {groups} groups took {:?}",
        t.elapsed()
    );
    Ok(())
}
