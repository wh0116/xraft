//! A cross-process load generator: it drives real nodes over real sockets and
//! shares no memory, no channels and no cores-with-the-server by construction.
//!
//! ```text
//! xraft-bench --admin=127.0.0.1:9101,127.0.0.1:9102,127.0.0.1:9103 \
//!             --frontends=1@127.0.0.1:9201,2@127.0.0.1:9202,3@127.0.0.1:9203 \
//!             --groups=8 --clients=64 --batch=32 --pipeline=8 --seconds=10
//! ```
//!
//! Client `i` drives group `i % groups` on that group's leader, keeping
//! `--pipeline` requests in flight on one connection. In-flight per group is
//! therefore `(clients / groups) × pipeline` — the knob the in-process
//! benchmarks never had.
//!
//! `--mode=open --rate=N` paces arrivals at N requests/s in total instead of
//! letting completions clock the next send, so latency is measured at a chosen
//! load rather than at whatever load the system happens to settle at.
#![forbid(unsafe_code)]

use std::collections::{HashMap, VecDeque};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use xraft_cli::{scrape, Args, ServerSample};
use xraft_core::{Backoff, CommandId, Error};
use xraft_kv::KvOp;
use xraft_runtime::controller::{self, NodeView};
use xraft_runtime::frontend::{Conn, Mux, Outgoing, Response};
use xraft_runtime::metrics::Histogram;

const IO: Duration = Duration::from_secs(5);

/// Where each group's leader is, refreshed from `/groups` and from the hints
/// that refusals carry.
#[derive(Clone)]
struct Directory {
    admin: Vec<SocketAddr>,
    frontends: HashMap<u64, SocketAddr>,
    leaders: Arc<Mutex<HashMap<u64, u64>>>,
    #[cfg(feature = "tls")]
    tls: Option<Arc<xraft_runtime::tls::TlsConfig>>,
}

impl Directory {
    fn refresh(&self, groups: u64) -> Result<(), String> {
        let mut found = HashMap::new();
        for a in &self.admin {
            #[cfg(feature = "tls")]
            let r = if let Some(tc) = &self.tls {
                controller::request_tls(*a, "GET", "/groups", IO, tc)
            } else {
                controller::request(*a, "GET", "/groups", IO)
            };
            #[cfg(not(feature = "tls"))]
            let r = controller::request(*a, "GET", "/groups", IO);
            let (code, body) = r.map_err(|e| e.to_string())?;
            if code != 200 {
                return Err(format!("/groups returned {code}"));
            }
            let v: NodeView =
                controller::parse_groups(&body).ok_or_else(|| "malformed /groups".to_string())?;
            for g in v.led {
                found.insert(g.group, v.id);
            }
        }
        let mut l = self.leaders.lock().unwrap();
        for (g, n) in found {
            l.insert(g, n);
        }
        if (0..groups).all(|g| l.contains_key(&g)) {
            Ok(())
        } else {
            Err("not every group has a leader yet".into())
        }
    }

    fn endpoint(&self, group: u64) -> Option<SocketAddr> {
        let l = self.leaders.lock().unwrap();
        let n = *l.get(&group)?;
        self.frontends.get(&n).copied()
    }

    /// The node leading `group`, for pooling connections per node.
    fn node_of(&self, group: u64) -> Option<u64> {
        let l = self.leaders.lock().unwrap();
        l.get(&group).copied()
    }

    fn note_hint(&self, group: u64, hint: Option<u64>) {
        if let Some(n) = hint {
            if self.frontends.contains_key(&n) {
                self.leaders.lock().unwrap().insert(group, n);
            }
        }
    }
}

#[derive(Default)]
struct Tally {
    committed: AtomicU64,
    reads: AtomicU64,
    /// Refusals that made the client move to another node.
    redirects: AtomicU64,
    overloaded: AtomicU64,
    dropped: AtomicU64,
    /// Anything else, including transport failures.
    other: AtomicU64,
}

/// Connection pool for the multiplexed mode: `K` connections per node, every
/// group led by that node riding on one of them (`group % K`). A dead pool is
/// rebuilt wholesale — a half-alive connection set would strand waiters.
#[derive(Default)]
struct MuxPool {
    per_node: usize,
    nodes: Mutex<HashMap<u64, Vec<Arc<Mux>>>>,
    #[cfg(feature = "tls")]
    tls: Option<Arc<xraft_runtime::tls::TlsConfig>>,
}

impl MuxPool {
    fn new(per_node: usize) -> Self {
        MuxPool {
            per_node: per_node.max(1),
            nodes: Mutex::new(HashMap::new()),
            #[cfg(feature = "tls")]
            tls: None,
        }
    }

    /// The connection carrying `group`, dialing the node's pool first time or
    /// after a failure. `alive` reports how many connections exist.
    fn for_group(&self, dir: &Directory, group: u64, io: Duration) -> Option<(Arc<Mux>, usize)> {
        let node = dir.node_of(group)?;
        let addr = *dir.frontends.get(&node)?;
        let mut nodes = self.nodes.lock().unwrap();
        let dead = nodes
            .get(&node)
            .map(|c| c.iter().any(|m| m.is_dead()))
            .unwrap_or(true);
        if dead {
            let mut conns = Vec::with_capacity(self.per_node);
            for _ in 0..self.per_node {
                #[cfg(feature = "tls")]
                let m = if let Some(tc) = &self.tls {
                    Mux::connect_tls(addr, io, tc)
                } else {
                    Mux::connect(addr, io)
                };
                #[cfg(not(feature = "tls"))]
                let m = Mux::connect(addr, io);
                match m {
                    Ok(m) => conns.push(Arc::new(m)),
                    Err(_) => return None,
                }
            }
            nodes.insert(node, conns);
        }
        let conns = nodes.get(&node)?;
        Some((conns[(group as usize) % conns.len()].clone(), conns.len()))
    }

    fn live_connections(&self) -> usize {
        self.nodes
            .lock()
            .unwrap()
            .values()
            .map(|c| c.len())
            .sum::<usize>()
    }
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let a = Args::parse()?;
    #[cfg(feature = "tls")]
    let tls = xraft_cli::build_tls(&a)?.map(Arc::new);
    let groups = a.num("groups", 1).max(1);
    let clients = a.num("clients", 1).max(1) as usize;
    let batch = a.num("batch", 1).max(1) as usize;
    let seconds = a.num("seconds", 10).max(1);
    let warmup = a.num("warmup", 2);
    let pipeline = a.num("pipeline", 1).max(1) as usize;
    let value_bytes = a.num("value-bytes", 128) as usize;
    let read_every = a.num("read-every", 0);
    // 1 = exactly-once session proposes (§46); 0 = plain at-least-once.
    let session = a.num("session", 0) > 0;
    let open = a.text("mode", "closed") == "open";
    let rate = a.num("rate", 0);
    // 0 = legacy (one connection per client thread); K > 0 = multiplexed: K
    // connections per node carry every group that node leads.
    let mux_per_node = a.num("mux", 0) as usize;
    let admin = a.addrs("admin");
    if admin.is_empty() {
        return Err("--admin=<addr,...> is required for leader discovery".into());
    }
    let mut frontends = HashMap::new();
    for f in a.list("frontends") {
        let (nid, addr) = f
            .split_once('@')
            .ok_or_else(|| format!("--frontends entry {f}: expected id@host:port"))?;
        frontends.insert(nid.parse::<u64>()?, addr.parse::<SocketAddr>()?);
    }
    if frontends.is_empty() {
        return Err("--frontends=<id@addr,...> is required".into());
    }
    let dir = Directory {
        admin: admin.clone(),
        frontends,
        leaders: Arc::new(Mutex::new(HashMap::new())),
        #[cfg(feature = "tls")]
        tls: tls.clone(),
    };
    let t = Instant::now();
    while let Err(e) = dir.refresh(groups) {
        if t.elapsed() > Duration::from_secs(60) {
            return Err(format!("leader discovery failed: {e}").into());
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    let placement: Vec<u64> = (0..groups)
        .map(|g| dir.leaders.lock().unwrap()[&g])
        .collect();
    println!(
        "{groups} groups, {clients} client threads, batch {batch}, pipeline {pipeline}, {seconds} s, {value_bytes} B values, {} mode, {}",
        if open { "open" } else { "closed" },
        if mux_per_node > 0 {
            format!("mux {mux_per_node}/node")
        } else {
            "one conn per thread".to_string()
        }
    );
    println!(
        "leaders: {}",
        placement
            .iter()
            .enumerate()
            .map(|(g, n)| format!("g{g}->n{n}"))
            .collect::<Vec<_>>()
            .join(" ")
    );

    let stop = Arc::new(AtomicBool::new(false));
    let measuring = Arc::new(AtomicBool::new(false));
    let tallies: Vec<Arc<Tally>> = (0..clients).map(|_| Arc::new(Tally::default())).collect();
    // One histogram for every thread: its buckets are atomics, so the reported
    // percentiles are the real aggregate, not a per-thread summary.
    let lat = Arc::new(Histogram::default());
    let pool = Arc::new({
        #[cfg_attr(not(feature = "tls"), allow(unused_mut))]
        let mut p = MuxPool::new(mux_per_node);
        #[cfg(feature = "tls")]
        {
            p.tls = tls.clone();
        }
        p
    });
    let mut workers = Vec::new();
    for (c, tally) in tallies.iter().enumerate() {
        let group = (c as u64) % groups;
        let dir = dir.clone();
        let stop = stop.clone();
        let measuring = measuring.clone();
        let tally = tally.clone();
        let lat = lat.clone();
        let pool = pool.clone();
        let per_thread_rate = if rate > 0 {
            rate as f64 / clients as f64
        } else {
            0.0
        };
        workers.push(std::thread::spawn(move || {
            if mux_per_node > 0 {
                drive_mux(
                    c,
                    group,
                    groups,
                    dir,
                    pool,
                    stop,
                    measuring,
                    tally,
                    lat,
                    batch,
                    pipeline,
                    value_bytes,
                    read_every,
                    session,
                    open,
                    per_thread_rate,
                )
            } else {
                drive(
                    c,
                    group,
                    groups,
                    dir,
                    stop,
                    measuring,
                    tally,
                    lat,
                    batch,
                    pipeline,
                    value_bytes,
                    read_every,
                    session,
                    open,
                    per_thread_rate,
                )
            }
        }));
    }

    std::thread::sleep(Duration::from_secs(warmup));
    #[cfg(feature = "tls")]
    let before = scrape_all(&admin, tls.as_deref());
    #[cfg(not(feature = "tls"))]
    let before = scrape_all(&admin);
    measuring.store(true, Ordering::SeqCst);
    let t0 = Instant::now();
    std::thread::sleep(Duration::from_secs(seconds));
    // Stop counting and read the counters *before* joining: a worker exits only
    // after its current receive returns, which under a backed-up queue can take
    // seconds. Scraping after the join would divide a longer counter window by
    // the shorter load window and inflate every per-second server figure.
    stop.store(true, Ordering::SeqCst);
    measuring.store(false, Ordering::SeqCst);
    let elapsed = t0.elapsed().as_secs_f64();
    #[cfg(feature = "tls")]
    let after = scrape_all(&admin, tls.as_deref());
    #[cfg(not(feature = "tls"))]
    let after = scrape_all(&admin);
    for w in workers {
        let _ = w.join();
    }
    let d = after.sub(&before);

    let total = Tally::default();
    for t in &tallies {
        total
            .committed
            .fetch_add(t.committed.load(Ordering::Relaxed), Ordering::Relaxed);
        total
            .reads
            .fetch_add(t.reads.load(Ordering::Relaxed), Ordering::Relaxed);
        total
            .redirects
            .fetch_add(t.redirects.load(Ordering::Relaxed), Ordering::Relaxed);
        total
            .overloaded
            .fetch_add(t.overloaded.load(Ordering::Relaxed), Ordering::Relaxed);
        total
            .dropped
            .fetch_add(t.dropped.load(Ordering::Relaxed), Ordering::Relaxed);
        total
            .other
            .fetch_add(t.other.load(Ordering::Relaxed), Ordering::Relaxed);
    }
    let committed = total.committed.load(Ordering::Relaxed);
    let reads = total.reads.load(Ordering::Relaxed);
    let proposals = committed * batch as u64;
    println!(
        "throughput: {:>10.0} proposals/s   committed batches {committed}   reads {reads}   ({:.1} proposals/s per group)",
        proposals as f64 / elapsed,
        proposals as f64 / elapsed / groups as f64
    );
    // One shared histogram: these are the true aggregate percentiles.
    let s = lat.snapshot();
    println!(
        "latency (client view, requests): p50 {} µs   p99 {} µs   avg {} µs   max {} µs   samples {}",
        s.p50_us, s.p99_us, s.avg_us, s.max_us, s.count
    );
    println!(
        "refusals: redirects {}   overloaded {}   dropped {}   other {}",
        total.redirects.load(Ordering::Relaxed),
        total.overloaded.load(Ordering::Relaxed),
        total.dropped.load(Ordering::Relaxed),
        total.other.load(Ordering::Relaxed),
    );
    // The thread account (§36): the whole point of the mux mode is how few
    // connections — and therefore how few frontend threads — carry the load.
    if mux_per_node > 0 {
        let conns = pool.live_connections();
        println!(
            "threads: {clients} client + {} mux (reader+writer × {conns} conns) client-side   ≈{} frontend server-side",
            2 * conns,
            2 * conns,
        );
    }
    let nodes = admin.len().max(1) as f64;
    println!(
        "server side (scraped): {:.0} fsync round trips   {:.1} proposals per fsync   queue wait avg {:.0} µs   {:.0} ms of fsync per second per node   raft workers {:.2}% of one CPU per node",
        d.runs(),
        proposals as f64 / d.runs().max(1.0),
        d.sync_wait_s * 1e6 / d.sync_jobs.max(1.0),
        d.sync_run_s * 1e3 / elapsed / nodes,
        d.worker_busy_s * 100.0 / elapsed / nodes,
    );
    println!(
        "sync pool: {:.0} batches handed over, {:.0} coalesced ({:.1} batches per physical fsync)",
        d.sync_jobs,
        d.sync_coalesced,
        d.sync_jobs / d.runs().max(1.0),
    );
    println!(
        "worker work: {:.0} turns ({:.1} µs/turn)   durability reports {:.0}   inbound {:.0}   outbound {:.0}   apply_ops {:.0}   ticks {:.0}",
        d.worker_turns,
        d.worker_busy_s * 1e6 / d.worker_turns.max(1.0),
        d.reports,
        d.inbound,
        d.outbound,
        d.apply_ops,
        d.ticks,
    );
    println!(
        "store work (ms/s per node): append {:.1} (lock {:.1} enc {:.1})   entries {:.1} (lock {:.1} io {:.1})   prepare {:.1} (lock {:.1} flush {:.1} hand {:.1})   term {:.1}   meta {:.1}   mark_durable {:.1}",
        d.append_s * 1e3 / elapsed / nodes,
        d.append_lock_s * 1e3 / elapsed / nodes,
        d.append_encode_s * 1e3 / elapsed / nodes,
        d.entries_s * 1e3 / elapsed / nodes,
        d.entries_lock_s * 1e3 / elapsed / nodes,
        d.entries_io_s * 1e3 / elapsed / nodes,
        d.prepare_s * 1e3 / elapsed / nodes,
        d.prepare_lock_s * 1e3 / elapsed / nodes,
        d.prepare_flush_s * 1e3 / elapsed / nodes,
        d.prepare_hand_s * 1e3 / elapsed / nodes,
        d.term_s * 1e3 / elapsed / nodes,
        d.meta_s * 1e3 / elapsed / nodes,
        d.mark_durable_s * 1e3 / elapsed / nodes,
    );
    Ok(())
}

#[cfg(not(feature = "tls"))]
fn scrape_all(admin: &[SocketAddr]) -> ServerSample {
    let mut s = ServerSample::default();
    for a in admin {
        if let Ok(text) = scrape(*a, IO) {
            s.add(&ServerSample::from_text(&text));
        }
    }
    s
}

#[cfg(feature = "tls")]
fn scrape_all(admin: &[SocketAddr], tls: Option<&xraft_runtime::tls::TlsConfig>) -> ServerSample {
    let mut s = ServerSample::default();
    for a in admin {
        let text = match tls {
            Some(tc) => xraft_cli::scrape_tls(*a, IO, tc),
            None => scrape(*a, IO),
        };
        if let Ok(text) = text {
            s.add(&ServerSample::from_text(&text));
        }
    }
    s
}

#[allow(clippy::too_many_arguments)]
fn drive(
    client: usize,
    group: u64,
    groups: u64,
    dir: Directory,
    stop: Arc<AtomicBool>,
    measuring: Arc<AtomicBool>,
    tally: Arc<Tally>,
    lat: Arc<Histogram>,
    batch: usize,
    pipeline: usize,
    value_bytes: usize,
    read_every: u64,
    session: bool,
    open: bool,
    rate: f64,
) {
    let value = "v".repeat(value_bytes.max(1));
    let mut conn: Option<Conn> = None;
    // Exponential + equal-jitter redirect pause (§37), seeded per client so the
    // 256 drivers do not retry in lockstep. Reset on each success.
    let mut redirect_backoff = Backoff::new(
        Duration::from_millis(2),
        Duration::from_millis(500),
        client as u64,
    );
    // req_id -> when it went out. Responses may arrive in any order.
    let mut sent: HashMap<u64, Instant> = HashMap::new();
    let mut seq = 0u64;
    let mut next_due = Instant::now();
    let interval = if rate > 0.0 {
        Duration::from_secs_f64(1.0 / rate)
    } else {
        Duration::ZERO
    };
    while !stop.load(Ordering::Relaxed) {
        if conn.is_none() {
            let Some(addr) = dir.endpoint(group) else {
                let _ = dir.refresh(groups);
                std::thread::sleep(Duration::from_millis(20));
                continue;
            };
            #[cfg(feature = "tls")]
            let c = if let Some(tc) = &dir.tls {
                Conn::connect_tls(addr, IO, tc)
            } else {
                Conn::connect(addr, IO)
            };
            #[cfg(not(feature = "tls"))]
            let c = Conn::connect(addr, IO);
            match c {
                Ok(c) => {
                    // In open mode a read must not park the pacer.
                    let _ =
                        c.set_read_timeout(Some(if open { Duration::from_millis(1) } else { IO }));
                    sent.clear();
                    conn = Some(c);
                }
                Err(_) => {
                    tally.other.fetch_add(1, Ordering::Relaxed);
                    std::thread::sleep(Duration::from_millis(20));
                    continue;
                }
            }
        }
        let c = conn.as_mut().unwrap();
        // Fill the window (closed) or send what is due (open).
        loop {
            if open {
                if Instant::now() < next_due || sent.len() >= pipeline * 8 {
                    break;
                }
                next_due += interval;
            } else if sent.len() >= pipeline {
                break;
            }
            seq += 1;
            let id = if read_every > 0 && seq % read_every == 0 {
                c.read(group, format!("c{client}-0").as_bytes(), false)
            } else if session {
                let cmds: Vec<(CommandId, Vec<u8>)> = (0..batch)
                    .map(|i| {
                        (
                            CommandId {
                                client: (client + 1) as u64,
                                seq: (seq - 1) * batch as u64 + i as u64 + 1,
                            },
                            KvOp::put(format!("c{client}-{seq}-{i}"), &value),
                        )
                    })
                    .collect();
                c.propose_session(group, &cmds)
            } else {
                let cmds: Vec<Vec<u8>> = (0..batch)
                    .map(|i| KvOp::put(format!("c{client}-{seq}-{i}"), &value))
                    .collect();
                c.propose(group, &cmds)
            };
            sent.insert(id, Instant::now());
        }
        let _ = c.flush();
        match c.recv() {
            Ok(r) => {
                let id = r.id();
                let at = sent.remove(&id);
                let count = measuring.load(Ordering::Relaxed);
                match r {
                    Response::Committed(..) => {
                        redirect_backoff.reset();
                        if count {
                            tally.committed.fetch_add(1, Ordering::Relaxed);
                            if let Some(at) = at {
                                lat.record(at.elapsed());
                            }
                        }
                    }
                    Response::Value(..) => {
                        if count {
                            tally.reads.fetch_add(1, Ordering::Relaxed);
                            if let Some(at) = at {
                                lat.record(at.elapsed());
                            }
                        }
                    }
                    Response::Failed(_, Error::NotLeader { leader_hint }) => {
                        tally.redirects.fetch_add(1, Ordering::Relaxed);
                        dir.note_hint(group, leader_hint);
                        conn = None;
                        std::thread::sleep(redirect_backoff.next_wait());
                    }
                    Response::Failed(_, Error::Overloaded) => {
                        tally.overloaded.fetch_add(1, Ordering::Relaxed);
                        std::thread::sleep(Duration::from_millis(1));
                    }
                    Response::Failed(_, Error::ProposalDropped) => {
                        tally.dropped.fetch_add(1, Ordering::Relaxed);
                    }
                    Response::Failed(..) => {
                        tally.other.fetch_add(1, Ordering::Relaxed);
                    }
                    Response::Pong(_) => {}
                }
            }
            Err(e)
                if open
                    && (e.kind() == std::io::ErrorKind::WouldBlock
                        || e.kind() == std::io::ErrorKind::TimedOut) => {}
            Err(_) => {
                tally.other.fetch_add(1, Ordering::Relaxed);
                conn = None;
                std::thread::sleep(Duration::from_millis(20));
            }
        }
    }
}

/// The multiplexed driver: this thread's group rides on a pooled connection
/// shared with every other group led by the same node. Window semantics match
/// [`drive`]; only the connection lifecycle differs (pool, not per-thread).
#[allow(clippy::too_many_arguments)]
fn drive_mux(
    client: usize,
    group: u64,
    groups: u64,
    dir: Directory,
    pool: Arc<MuxPool>,
    stop: Arc<AtomicBool>,
    measuring: Arc<AtomicBool>,
    tally: Arc<Tally>,
    lat: Arc<Histogram>,
    batch: usize,
    pipeline: usize,
    value_bytes: usize,
    read_every: u64,
    session: bool,
    open: bool,
    rate: f64,
) {
    let value = "v".repeat(value_bytes.max(1));
    let mut m: Option<Arc<Mux>> = None;
    // Exponential + equal-jitter redirect pause (§37), seeded per client. This is
    // the storm site Step 18 fixed with a flat 2ms; the shared Backoff makes the
    // discipline identical to the in-process client and grows under persistence.
    let mut redirect_backoff = Backoff::new(
        Duration::from_millis(2),
        Duration::from_millis(500),
        client as u64,
    );
    // In send order; responses may land out of order and are buffered in each
    // outgoing's channel until this thread pops it.
    let mut sent: VecDeque<(Instant, Outgoing)> = VecDeque::new();
    let mut seq = 0u64;
    let mut next_due = Instant::now();
    let interval = if rate > 0.0 {
        Duration::from_secs_f64(1.0 / rate)
    } else {
        Duration::ZERO
    };
    let wait = if open { Duration::from_millis(1) } else { IO };
    while !stop.load(Ordering::Relaxed) {
        if m.as_ref().map_or(true, |m| m.is_dead()) {
            sent.clear();
            m = pool.for_group(&dir, group, IO).map(|(m, _)| m);
            if m.is_none() {
                let _ = dir.refresh(groups);
                std::thread::sleep(Duration::from_millis(20));
                continue;
            }
        }
        let c = m.as_ref().unwrap();
        // Fill the window (closed) or send what is due (open).
        loop {
            if open {
                if Instant::now() < next_due || sent.len() >= pipeline * 8 {
                    break;
                }
                next_due += interval;
            } else if sent.len() >= pipeline {
                break;
            }
            seq += 1;
            let out = if read_every > 0 && seq % read_every == 0 {
                c.read(group, format!("c{client}-0").as_bytes(), false)
            } else if session {
                let cmds: Vec<(CommandId, Vec<u8>)> = (0..batch)
                    .map(|i| {
                        (
                            CommandId {
                                client: (client + 1) as u64,
                                seq: (seq - 1) * batch as u64 + i as u64 + 1,
                            },
                            KvOp::put(format!("c{client}-{seq}-{i}"), &value),
                        )
                    })
                    .collect();
                c.propose_session(group, &cmds)
            } else {
                let cmds: Vec<Vec<u8>> = (0..batch)
                    .map(|i| KvOp::put(format!("c{client}-{seq}-{i}"), &value))
                    .collect();
                c.propose(group, &cmds)
            };
            match out {
                Ok(o) => sent.push_back((Instant::now(), o)),
                Err(_) => {
                    tally.other.fetch_add(1, Ordering::Relaxed);
                    m = None;
                    break;
                }
            }
        }
        // Block on the oldest outstanding request; answers to the rest are
        // buffered and consumed as they reach the front.
        let Some((at, out)) = sent.pop_front() else {
            continue;
        };
        match out.recv_timeout(wait) {
            Ok(r) => {
                let count = measuring.load(Ordering::Relaxed);
                match r {
                    Response::Committed(..) => {
                        redirect_backoff.reset();
                        if count {
                            tally.committed.fetch_add(1, Ordering::Relaxed);
                            lat.record(at.elapsed());
                        }
                    }
                    Response::Value(..) => {
                        if count {
                            tally.reads.fetch_add(1, Ordering::Relaxed);
                            lat.record(at.elapsed());
                        }
                    }
                    Response::Failed(_, Error::NotLeader { leader_hint }) => {
                        tally.redirects.fetch_add(1, Ordering::Relaxed);
                        dir.note_hint(group, leader_hint);
                        m = None;
                        // A hint may be stale (the follower's leader view lags the
                        // election); an immediate retry tight-loops follower → hint
                        // → follower and, under IO saturation, amplifies into a
                        // redirect storm (§36.4). Exponential + jitter lets the
                        // cluster converge and de-synchronizes the 256 drivers.
                        std::thread::sleep(redirect_backoff.next_wait());
                    }
                    Response::Failed(_, Error::Overloaded) => {
                        tally.overloaded.fetch_add(1, Ordering::Relaxed);
                        // Not the connection's fault: keep it, re-queue later.
                        std::thread::sleep(Duration::from_millis(1));
                    }
                    Response::Failed(_, Error::ProposalDropped) => {
                        tally.dropped.fetch_add(1, Ordering::Relaxed);
                    }
                    Response::Failed(..) => {
                        tally.other.fetch_add(1, Ordering::Relaxed);
                    }
                    Response::Pong(_) => {}
                }
            }
            Err(e) if e.kind() == std::io::ErrorKind::TimedOut && open => {}
            Err(_) => {
                tally.other.fetch_add(1, Ordering::Relaxed);
                m = None;
                std::thread::sleep(Duration::from_millis(20));
            }
        }
    }
}
