//! Chaos soak over a real cluster: five processes-worth of threads, real TCP,
//! real file WALs, four concurrent clients, and a seeded fault injector that
//! partitions and crashes nodes while they write.
//!
//! Everything the injector does is drawn from a seeded RNG, so a failure can be
//! replayed: `XRAFT_CHAOS_SEEDS=n` runs seeds `0..n`, and the failing seed is
//! printed with the assertion.
#![forbid(unsafe_code)]

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use xraft_core::{CommandId, Config, Error, Result, Rng, Transport};
use xraft_kv::{KvOp, KvStateMachine};
use xraft_runtime::client::{Client, ClientOptions, Replica};
use xraft_runtime::{Node, NodeConfig, NodeHandle, Proposal, Read};
use xraft_testkit::{check_linearizable, OpRecord};
use xraft_transport::{BoundTransport, TcpTransport, TcpTransportConfig};
use xraft_wal::{Wal, WalOptions};

const N: u64 = 5;
const CLIENTS: u64 = 4;
const RUN: Duration = Duration::from_secs(6);

struct TempDir(PathBuf);

impl TempDir {
    fn new(tag: &str) -> Self {
        let base = std::env::var("XRAFT_TEST_DIR")
            .map(PathBuf::from)
            .unwrap_or_else(|_| std::env::temp_dir());
        let p = base.join(format!(
            "xraft-chaos-{tag}-{}-{:?}",
            std::process::id(),
            std::thread::current().id()
        ));
        let _ = std::fs::remove_dir_all(&p);
        std::fs::create_dir_all(&p).unwrap();
        TempDir(p)
    }
    fn node_dir(&self, id: u64) -> PathBuf {
        self.0.join(format!("node-{id}"))
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn wal_for(dir: &Path) -> Box<dyn xraft_core::LogStore> {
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

/// Peer transport config for the soak. Under the `tls` feature replication runs
/// inside an mTLS tunnel (the transport's static test certificate), so the soak
/// exercises TLS reconnect under partitions and crashes, not just plaintext.
fn net_cfg() -> TcpTransportConfig {
    TcpTransportConfig {
        connect_backoff: Duration::from_millis(20),
        #[cfg(feature = "tls")]
        tls: Some(xraft_runtime::tls::TlsConfig {
            cert_pem: include_str!("../../xraft-transport/tests/fixtures/cert.pem")
                .as_bytes()
                .to_vec(),
            key_pem: include_str!("../../xraft-transport/tests/fixtures/key.pem")
                .as_bytes()
                .to_vec(),
            ca_pem: include_str!("../../xraft-transport/tests/fixtures/ca.pem")
                .as_bytes()
                .to_vec(),
            client_auth: true,
            server_name: "localhost".into(),
        }),
        ..Default::default()
    }
}

/// The running nodes, shared with the clients: a crash takes a handle away and
/// a restart puts a new one in its place.
type Handles = Arc<Mutex<Vec<Option<NodeHandle<KvStateMachine>>>>>;

struct Rack {
    nodes: Vec<Option<Node<KvStateMachine>>>,
    transports: Vec<Option<Arc<TcpTransport>>>,
    handles: Handles,
    addrs: Vec<SocketAddr>,
    dir: TempDir,
}

impl Rack {
    fn start(tag: &str) -> Self {
        let dir = TempDir::new(tag);
        let net = net_cfg();
        let mut bound = Vec::new();
        let mut addrs = Vec::new();
        for i in 0..N {
            let b =
                BoundTransport::bind(i + 1, "127.0.0.1:0".parse().unwrap(), net.clone()).unwrap();
            addrs.push(b.local_addr());
            bound.push(b);
        }
        let mut r = Rack {
            nodes: (0..N).map(|_| None).collect(),
            transports: (0..N).map(|_| None).collect(),
            handles: Arc::new(Mutex::new((0..N).map(|_| None).collect())),
            addrs,
            dir,
        };
        for i in 0..N {
            let b = bound.remove(0);
            r.start_node(i, b);
        }
        r
    }

    fn start_node(&mut self, i: u64, bound: BoundTransport) {
        let id = i + 1;
        let voters: Vec<u64> = (1..=N).collect();
        let peers: Vec<u64> = voters.iter().copied().filter(|v| *v != id).collect();
        let peer_addrs: Vec<(u64, SocketAddr)> = peers
            .iter()
            .map(|p| (*p, self.addrs[(*p - 1) as usize]))
            .collect();
        let slot: Arc<Mutex<Option<Arc<TcpTransport>>>> = Arc::new(Mutex::new(None));
        let factory: xraft_runtime::TransportFactory = {
            let slot = slot.clone();
            Box::new(move |sink| {
                let t = bound.start(peer_addrs, sink)?;
                *slot.lock().unwrap() = Some(t.clone());
                Ok(t as Arc<dyn Transport>)
            })
        };
        let cfg = NodeConfig {
            raft: Config::new(id, voters)
                .with_election_tick(20)
                .with_heartbeat_tick(5),
            tick: Duration::from_millis(5),
            snapshot_entries: 0,
            proposal_timeout: Duration::from_secs(2),
            ..Default::default()
        };
        let node = Node::start(
            cfg,
            KvStateMachine::new(),
            wal_for(&self.dir.node_dir(id)),
            factory,
        )
        .unwrap();
        self.handles.lock().unwrap()[i as usize] = Some(node.handle());
        self.transports[i as usize] = slot.lock().unwrap().clone();
        self.nodes[i as usize] = Some(node);
    }

    fn stop(&mut self, i: u64) {
        if let Some(node) = self.nodes[i as usize].take() {
            node.crash();
        }
        self.transports[i as usize] = None;
        self.handles.lock().unwrap()[i as usize] = None;
    }

    fn restart(&mut self, i: u64) {
        let b = BoundTransport::bind(i + 1, self.addrs[i as usize], net_cfg())
            .expect("rebind after crash");
        self.start_node(i, b);
    }

    /// Cut node `i` off from every peer, in both directions.
    fn partition(&self, i: u64) {
        let id = i + 1;
        if let Some(t) = &self.transports[i as usize] {
            for p in 1..=N {
                if p != id {
                    t.block_peer(p);
                }
            }
        }
        for (j, t) in self.transports.iter().enumerate() {
            if j as u64 != i {
                if let Some(t) = t {
                    t.block_peer(id);
                }
            }
        }
    }

    fn heal(&self) {
        for t in self.transports.iter().flatten() {
            for p in 1..=N {
                t.unblock_peer(p);
            }
        }
    }

    fn leader(&self) -> Option<u64> {
        let hs = self.handles.lock().unwrap();
        (0..N).find(|i| hs[*i as usize].as_ref().is_some_and(|h| h.is_leader()))
    }

    fn wait_leader(&self, what: &str) -> u64 {
        let t = Instant::now();
        loop {
            if let Some(i) = self.leader() {
                return i + 1;
            }
            assert!(t.elapsed() < Duration::from_secs(20), "no leader: {what}");
            std::thread::sleep(Duration::from_millis(5));
        }
    }
}

/// A replica slot the client can hold across crashes: the handle inside is
/// replaced on every restart, so it is resolved per call. This is what a real
/// client's connection pool does — the session, not the connection, is what
/// survives a failover.
#[derive(Clone)]
struct Slot {
    handles: Handles,
    at: usize,
}

impl Slot {
    fn handle(&self) -> Option<NodeHandle<KvStateMachine>> {
        self.handles.lock().unwrap()[self.at].clone()
    }
}

impl Replica for Slot {
    fn id(&self) -> u64 {
        self.at as u64 + 1
    }

    fn leader_id(&self) -> Option<u64> {
        self.handle().and_then(|h| h.leader_id())
    }

    fn running(&self) -> bool {
        self.handle().is_some()
    }

    fn propose_session(&self, id: CommandId, data: Vec<u8>) -> Result<Proposal> {
        self.handle()
            .ok_or(Error::NotStarted)?
            .propose_session(id, data)
    }

    fn read_dyn<T: Send + 'static>(
        &self,
        f: impl FnOnce(&dyn xraft_core::StateMachine) -> T + Send + 'static,
    ) -> Result<Read<T>> {
        self.handle()
            .ok_or(Error::NotStarted)?
            .read(move |sm: &KvStateMachine| f(sm))
    }
}

/// One client: write a unique key, then read back a key it wrote before. The
/// write is an increment, so a second execution of the same command would leave
/// "2" behind — the exactly-once probe. A [`Client`] retries with the same
/// session id until its deadline, so a proposal whose fate stays unknown is rare
/// enough to count; such a key is dropped from the history, because the checker
/// cannot know whether the write happened.
fn client(
    w: u64,
    handles: Handles,
    stop: Arc<AtomicBool>,
    clock: Instant,
) -> (Vec<OpRecord>, Vec<(String, String)>, u64, u64, u64) {
    let now = || clock.elapsed().as_micros() as u64;
    let mut hist = Vec::new();
    let mut acked = Vec::new();
    let mut tainted = 0u64;
    let mut duplicates = 0u64;
    let mut i = 0u64;
    let mut rng = Rng::new(0x9E37_79B9 ^ w);
    let slots: Vec<Slot> = (0..N)
        .map(|at| Slot {
            handles: handles.clone(),
            at: at as usize,
        })
        .collect();
    let mut client = Client::with_options(
        w + 1,
        slots,
        ClientOptions {
            deadline: Duration::from_secs(5),
            attempt: Duration::from_millis(300),
            backoff: Duration::from_millis(2),
            backoff_cap: Duration::from_millis(500),
        },
    )
    .unwrap();
    while !stop.load(Ordering::Relaxed) {
        let key = format!("c{w}-{i}");
        i += 1;
        let start = now();
        let outcome = client.propose(KvOp::add(&key, 1));
        match outcome {
            Ok(p) => {
                duplicates += p.duplicate as u64;
                hist.push(OpRecord::Write {
                    key: key.clone(),
                    value: "1".into(),
                    index: p.last_index,
                    start,
                    end: now(),
                });
                acked.push((key.clone(), "1".into()));
            }
            Err(_) => {
                // The write may or may not have happened: its key never enters
                // the history, and nothing ever reads it back.
                tainted += 1;
                continue;
            }
        }
        // Read back something this client knows it wrote.
        let pick = rng.gen_range(0, acked.len());
        let (rk, _) = acked[pick].clone();
        let reader = {
            let hs = handles.lock().unwrap();
            let live: Vec<NodeHandle<KvStateMachine>> = hs.iter().flatten().cloned().collect();
            if live.is_empty() {
                None
            } else {
                Some(live[rng.gen_range(0, live.len())].clone())
            }
        };
        let Some(reader) = reader else { continue };
        let k = rk.clone();
        let start = now();
        if let Ok(read) = reader.read(move |sm: &KvStateMachine| sm.get(&k)) {
            if let Ok((got, ri)) = read.wait_timeout(Duration::from_secs(2)) {
                hist.push(OpRecord::Read {
                    key: rk,
                    value: got,
                    read_index: ri,
                    start,
                    end: now(),
                });
            }
        }
    }
    (hist, acked, tainted, i, duplicates)
}

/// Runtime state of every node, for diagnosing a replica that never catches up.
fn rack_diag(rack: &Rack) -> String {
    let hs = rack.handles.lock().unwrap();
    let mut s = String::new();
    for (i, slot) in hs.iter().enumerate() {
        match slot {
            None => s.push_str(&format!("  node {}: not running\n", i + 1)),
            Some(h) => s.push_str(&format!(
                "  node {}: leader={:?} running={} error={:?} lag={:?} backlog={}\n",
                i + 1,
                h.leader_id(),
                h.running(),
                h.error(),
                h.replication_lag(),
                h.apply_backlog_bytes()
            )),
        }
    }
    s
}

fn seeds() -> u64 {
    std::env::var("XRAFT_CHAOS_SEEDS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(2)
}

/// First seed to run, so a single failing seed can be replayed in isolation
/// (`XRAFT_CHAOS_SEED_START=17 XRAFT_CHAOS_SEEDS=18`). Defaults to 0.
fn seed_start() -> u64 {
    std::env::var("XRAFT_CHAOS_SEED_START")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(0)
}

#[test]
fn chaos_keeps_committed_writes_and_linearizability() {
    for seed in seed_start()..seeds() {
        run(seed);
    }
}

fn run(seed: u64) {
    let mut rack = Rack::start(&format!("seed{seed}"));
    let leader = rack.wait_leader("bootstrap");
    let clock = Instant::now();
    let stop = Arc::new(AtomicBool::new(false));
    let mut clients = Vec::new();
    for w in 0..CLIENTS {
        let handles = rack.handles.clone();
        let stop = stop.clone();
        clients.push(std::thread::spawn(move || client(w, handles, stop, clock)));
    }
    // Fault injector: partition or crash one node at a time, always healing
    // before the next fault so a majority is reachable most of the time.
    let mut rng = Rng::new(seed.wrapping_mul(0x2545_F491_4F6C_DD1D) | 1);
    let mut faults = 0u64;
    let mut partitions = 0u64;
    let mut crashes = 0u64;
    while clock.elapsed() < RUN {
        std::thread::sleep(Duration::from_millis(150 + rng.gen_range(0, 250) as u64));
        let victim = rng.gen_range(0, N as usize) as u64;
        if rng.gen_range(0, 2) == 0 {
            rack.partition(victim);
            partitions += 1;
            std::thread::sleep(Duration::from_millis(300 + rng.gen_range(0, 600) as u64));
            rack.heal();
        } else {
            rack.stop(victim);
            crashes += 1;
            std::thread::sleep(Duration::from_millis(100 + rng.gen_range(0, 200) as u64));
            rack.restart(victim);
        }
        faults += 1;
    }
    rack.heal();
    // Let the cluster settle before asking the clients to stop.
    let settled = rack.wait_leader("after chaos");
    std::thread::sleep(Duration::from_millis(300));
    stop.store(true, Ordering::Relaxed);
    let mut history = Vec::new();
    let mut acked = Vec::new();
    let mut tainted = 0u64;
    let mut duplicates = 0u64;
    let mut issued_per_client = Vec::new();
    for c in clients {
        let (h, a, t, issued, dups) = c.join().unwrap();
        history.extend(h);
        acked.extend(a);
        tainted += t;
        duplicates += dups;
        issued_per_client.push(issued);
    }
    let issued: u64 = issued_per_client.iter().sum();
    eprintln!(
        "chaos seed {seed}: {faults} faults ({partitions} partitions, {crashes} crashes), \
         {issued} commands, {} acknowledged writes, {tainted} unsettled, {duplicates} answered as duplicates, \
         leader {settled} (started {leader})",
        acked.len()
    );
    assert!(!acked.is_empty(), "seed {seed}: clients made no progress");
    // A halted node fails every later read with an opaque error, so check for
    // a halt first and name the cause.
    for i in 0..N {
        let h = rack.handles.lock().unwrap()[i as usize]
            .clone()
            .expect("node running");
        assert!(
            h.error().is_none(),
            "seed {seed}: node {} halted: {:?}",
            i + 1,
            h.error()
        );
    }
    // Every acknowledged write is on every node.
    for (key, val) in &acked {
        for i in 0..N {
            let h = rack.handles.lock().unwrap()[i as usize]
                .clone()
                .expect("node running");
            let t = Instant::now();
            loop {
                let k = key.clone();
                let got = h
                    .read_local(move |sm: &KvStateMachine| sm.get(&k))
                    .unwrap()
                    .wait_timeout(Duration::from_secs(5))
                    .unwrap();
                if got.as_deref() == Some(val.as_str()) {
                    break;
                }
                assert!(
                    t.elapsed() < Duration::from_secs(20),
                    "seed {seed}: node {} never saw {key}={val} (got {got:?})\n{}",
                    i + 1,
                    rack_diag(&rack)
                );
                std::thread::sleep(Duration::from_millis(10));
            }
        }
    }
    // Exactly once, over *every* attempt — including the ones whose fate the
    // client never learned: each key was incremented by one command, so a
    // second execution of that command would have left "2" behind.
    for i in 0..N {
        let h = rack.handles.lock().unwrap()[i as usize]
            .clone()
            .expect("node running");
        for (w, issued) in issued_per_client.iter().enumerate() {
            let keys: Vec<String> = (0..*issued).map(|k| format!("c{w}-{k}")).collect();
            let got = h
                .read_local(move |sm: &KvStateMachine| {
                    keys.iter().map(|k| sm.get(k)).collect::<Vec<_>>()
                })
                .unwrap()
                .wait_timeout(Duration::from_secs(10))
                .unwrap();
            for (k, v) in got.iter().enumerate() {
                assert!(
                    v.is_none() || v.as_deref() == Some("1"),
                    "seed {seed}: node {} executed c{w}-{k} more than once: {v:?}",
                    i + 1
                );
            }
        }
    }
    // Reads and writes that completed must have a linearization order. Keys
    // whose write never settled were never recorded at all.
    if let Err(e) = check_linearizable(&history) {
        panic!("seed {seed}: {e}");
    }
}
