//! What sessions cost, and what a retry storm costs.
//!
//! ```text
//! cargo run --release -p xraft-runtime --example session_bench -- [clients] [batch] [rounds] [seconds] [value bytes] [mem]
//! ```
//!
//! Part 1 alternates plain and session batches on the *same* cluster, round by
//! round, so the two throughputs are measured under the same machine load —
//! the only honest comparison on a developer box. Part 2 fires retries at a
//! command that already committed, before and after a leader crash, and reports
//! the leader's log batches: a retry must not append.
#![forbid(unsafe_code)]

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use xraft_core::{Command, CommandId, Config, Transport};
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
        let p = base.join(format!("xraft-sbench-{tag}-{}", std::process::id()));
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

type Kv = NodeHandle<KvStateMachine>;

fn start(dir: &Path, tag: &str, n: u64, mem: bool) -> (Vec<Option<Node<KvStateMachine>>>, Vec<Kv>) {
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
            tick: Duration::from_millis(25),
            // An in-memory log keeps every entry twice (current + durable), so
            // at these rates it needs compaction to stay in RAM.
            snapshot_entries: if mem { 50_000 } else { 0 },
            ..Default::default()
        };
        let store: Box<dyn xraft_core::LogStore> = if mem {
            Box::new(xraft_core::MemLogStore::new())
        } else {
            Box::new(
                Wal::open_with(
                    dir.join(format!("{tag}-{id}")),
                    WalOptions::default().with_segment_size(32 * 1024 * 1024),
                )
                .unwrap(),
            )
        };
        nodes.push(Some(
            Node::start(cfg, KvStateMachine::new(), store, factory).unwrap(),
        ));
    }
    let handles = nodes
        .iter()
        .map(|nd| nd.as_ref().unwrap().handle())
        .collect();
    (nodes, handles)
}

fn pick_leader(handles: &[Kv]) -> Kv {
    let t = Instant::now();
    loop {
        let leaders: Vec<_> = handles
            .iter()
            .filter(|h| h.running() && h.is_leader())
            .collect();
        if leaders.len() == 1 {
            return leaders[0].clone();
        }
        if t.elapsed() > Duration::from_secs(30) {
            for h in handles {
                let m = h.metrics();
                println!(
                    "node {}: running {} leader {:?} error {:?} proposals {} committed {} dropped {} overloaded {}",
                    h.id(),
                    h.running(),
                    h.leader_id(),
                    h.error(),
                    m.proposals,
                    m.proposal_committed,
                    m.proposal_dropped,
                    m.proposal_overloaded
                );
            }
            panic!("no single leader in 30 s");
        }
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// One measured phase: `clients` threads submitting batches of `batch` commands
/// for `dur`, with or without session ids. Returns proposals/s.
fn phase(
    handles: &Arc<Vec<Kv>>,
    clients: usize,
    batch: usize,
    dur: Duration,
    session: bool,
    client_base: u64,
    value_bytes: usize,
) -> f64 {
    let stop = Arc::new(AtomicBool::new(false));
    let committed = Arc::new(AtomicU64::new(0));
    let t0 = Instant::now();
    let mut workers = Vec::new();
    for w in 0..clients {
        let handles = handles.clone();
        let stop = stop.clone();
        let committed = committed.clone();
        workers.push(std::thread::spawn(move || {
            let mut rng = xraft_core::Rng::new(w as u64 + 1);
            let pad = "x".repeat(value_bytes);
            let mut h = pick_leader(&handles);
            let client = client_base + w as u64;
            let mut seq = 1u64;
            while !stop.load(Ordering::Relaxed) {
                let mut cmds: Vec<Command> = Vec::with_capacity(batch);
                for i in 0..batch {
                    let key = format!("k{}", rng.next_u64() % 10_000);
                    let mut value = format!("{client}-{i}");
                    value.truncate(value_bytes);
                    value.push_str(&pad[..value_bytes - value.len()]);
                    let data = xraft_kv::KvOp::put(key, value);
                    cmds.push(if session {
                        Command::session(CommandId { client, seq }, data)
                    } else {
                        Command::plain(data)
                    });
                    seq += 1;
                }
                let ok = match h.propose_commands(cmds) {
                    Ok(p) => p.wait_timeout(Duration::from_secs(10)).is_ok(),
                    Err(_) => false,
                };
                if ok {
                    committed.fetch_add(batch as u64, Ordering::Relaxed);
                } else {
                    std::thread::sleep(Duration::from_millis(5));
                    h = pick_leader(&handles);
                }
            }
        }));
    }
    std::thread::sleep(dur);
    stop.store(true, Ordering::Relaxed);
    let elapsed = t0.elapsed().as_secs_f64();
    for w in workers {
        w.join().unwrap();
    }
    committed.load(Ordering::Relaxed) as f64 / elapsed
}

fn median(mut v: Vec<f64>) -> f64 {
    v.sort_by(|a, b| a.partial_cmp(b).unwrap());
    v[v.len() / 2]
}

fn main() {
    let clients = arg(1, 4).max(1) as usize;
    let batch = arg(2, 32).max(1) as usize;
    let rounds = arg(3, 3).max(1) as usize;
    let seconds = arg(4, 3).max(1);
    let value_bytes = arg(5, 128).max(1) as usize;
    // `mem` keeps the log in memory: no fsync, so the disk's bimodal latency
    // cannot drown the few percent a session id costs.
    let mem = std::env::args().nth(6).map(|s| s == "mem").unwrap_or(false);
    let dir = TempDir::new("main");

    println!(
        "3 nodes, {clients} client threads, batch {batch}, {rounds} rounds of {seconds} s per mode, {value_bytes} B values, {} log",
        if mem { "in-memory" } else { "file WAL" }
    );
    let (nodes, handles) = start(&dir.0, "ab", 3, mem);
    let handles = Arc::new(handles);
    let leader = pick_leader(&handles);
    leader
        .propose(xraft_kv::KvOp::put("warm", "up"))
        .unwrap()
        .wait()
        .unwrap();

    let mut plain = Vec::new();
    let mut sess = Vec::new();
    for r in 0..rounds {
        // Alternate which mode goes first: a machine that slows down over the
        // run would otherwise charge the whole drift to the second mode.
        let base = (r * 2 * clients) as u64 + 1;
        let run = |session: bool, at: u64| {
            phase(
                &handles,
                clients,
                batch,
                Duration::from_secs(seconds),
                session,
                at,
                value_bytes,
            )
        };
        let (a, b) = if r % 2 == 0 {
            (run(false, base), run(true, base + clients as u64))
        } else {
            let s = run(true, base + clients as u64);
            (run(false, base), s)
        };
        println!(
            "round {}: plain {:>9.0} /s   session {:>9.0} /s   cost {:+.1}%",
            r + 1,
            a,
            b,
            (a - b) / a * 100.0
        );
        plain.push(a);
        sess.push(b);
    }
    let (p, s) = (median(plain.clone()), median(sess.clone()));
    let m = pick_leader(&handles).metrics();
    println!(
        "median: plain {p:.0} /s   session {s:.0} /s   session cost {:+.1}%",
        (p - s) / p * 100.0
    );
    println!(
        "leader: {} log batches / {} submissions   {} fsyncs   session duplicates {}   shortcuts {}",
        m.order_batches, m.order_parts, m.fsyncs, m.session_duplicates, m.session_shortcuts
    );
    for nd in nodes.into_iter().flatten() {
        let _ = nd.shutdown();
    }

    // Part 2: a retry storm. The command is a counter increment, so a second
    // execution would show up in the value, not just in the counters.
    println!("\nretry storm: 1 command, then 2000 retries of the same (client, seq)");
    let (mut nodes, handles) = start(&dir.0, "storm", 3, mem);
    let leader = pick_leader(&handles);
    let id = CommandId { client: 99, seq: 1 };
    let add = xraft_kv::KvOp::add("hits", 1);
    let first = Instant::now();
    leader
        .propose_session(id, add.clone())
        .unwrap()
        .wait()
        .unwrap();
    let first_us = first.elapsed().as_micros();
    let before = leader.metrics();

    let storm = |h: &Kv, n: usize| -> (u128, u64) {
        let t = Instant::now();
        let mut dups = 0u64;
        for _ in 0..n {
            let ok = h.propose_session(id, add.clone()).unwrap().wait().unwrap();
            dups += ok.duplicate as u64;
        }
        (t.elapsed().as_micros(), dups)
    };
    let (us, dups) = storm(&leader, 2000);
    let after = leader.metrics();
    println!(
        "applied mirror: first submission {first_us} µs, 2000 retries in {us} µs ({:.1} µs each), {dups} duplicates",
        us as f64 / 2000.0
    );
    println!(
        "  log batches +{}   fsyncs +{}   shortcuts +{}",
        after.order_batches - before.order_batches,
        after.fsyncs - before.fsyncs,
        after.session_shortcuts - before.session_shortcuts
    );

    // Crash the leader: the successor's mirror never saw this proposal, so the
    // retry goes to the log once and the applier recognises it.
    let dead = leader.id();
    nodes[(dead - 1) as usize].take().unwrap().crash();
    let next = pick_leader(&handles);
    let before = next.metrics();
    let ok = next
        .propose_session(id, add.clone())
        .unwrap()
        .wait_timeout(Duration::from_secs(10))
        .unwrap();
    let after = next.metrics();
    println!(
        "after leader crash: retry duplicate={}   log batches +{}   applier duplicates +{}",
        ok.duplicate,
        after.order_batches - before.order_batches,
        after.session_duplicates - before.session_duplicates
    );
    let (us, dups) = storm(&next, 2000);
    let after2 = next.metrics();
    println!(
        "successor mirror: 2000 retries in {us} µs ({:.1} µs each), {dups} duplicates, log batches +{}",
        us as f64 / 2000.0,
        after2.order_batches - after.order_batches
    );
    for h in handles.iter().filter(|h| h.running()) {
        let v = h.read_local(|sm| sm.get("hits")).unwrap().wait();
        println!("node {}: hits = {:?}", h.id(), v);
    }
    for nd in nodes.into_iter().flatten() {
        let _ = nd.shutdown();
    }
}
