//! Cluster-level integration tests over the threaded runtime: real TCP peer
//! transport, real file WALs, and the reference KV state machine. Each test
//! drives a small cluster through one distributed-systems scenario — election,
//! replication, leader transfer, crash/restart, membership change, snapshots,
//! fast mode, session exactly-once, and client routing — and asserts the
//! guarantee from the client's side.
#![forbid(unsafe_code)]

use std::any::Any;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use xraft_core::message::Message;
use xraft_core::wire::{WIRE_VERSION_MAX, WIRE_VERSION_MIN};
use xraft_core::{
    CommandId, ConfChange, Config, Entry, Error, LogStore, MemLogStore, NullTransport, Result, Rng,
    StateMachine, Transport,
};
use xraft_kv::{KvOp, KvStateMachine};
use xraft_runtime::client::{Client, ClientOptions};
use xraft_runtime::{
    Node, NodeConfig, NodeHandle, Proposal, ProposalOk, Read, Sink, TransportFactory,
};
use xraft_testkit::{check_linearizable, OpRecord};
use xraft_transport::{BoundTransport, TcpTransport, TcpTransportConfig};
use xraft_wal::{Wal, WalOptions};

fn ms(n: u64) -> Duration {
    Duration::from_millis(n)
}

fn secs(n: u64) -> Duration {
    Duration::from_secs(n)
}

/// Poll `f` until it holds, with a deadline. Deterministic waits beat sleeps.
fn wait_until(what: &str, mut f: impl FnMut() -> bool) {
    let t = Instant::now();
    while !f() {
        assert!(t.elapsed() < Duration::from_secs(20), "{what}");
        std::thread::sleep(ms(5));
    }
}

struct TempDir(PathBuf);

impl TempDir {
    fn new(tag: &str) -> Self {
        let base = std::env::var("XRAFT_TEST_DIR")
            .map(PathBuf::from)
            .unwrap_or_else(|_| std::env::temp_dir());
        let p = base.join(format!(
            "xraft-cluster-{tag}-{}-{:?}",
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

fn wal_for(dir: &Path) -> Box<dyn LogStore> {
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

fn raft_cfg(id: u64, voters: Vec<u64>) -> Config {
    Config::new(id, voters)
        .with_election_tick(20)
        .with_heartbeat_tick(5)
}

fn node_cfg(id: u64, voters: Vec<u64>) -> NodeConfig {
    NodeConfig {
        raft: raft_cfg(id, voters),
        tick: ms(5),
        proposal_timeout: secs(5),
        ..Default::default()
    }
}

fn net_cfg() -> TcpTransportConfig {
    TcpTransportConfig {
        connect_backoff: ms(20),
        ..Default::default()
    }
}

/// A small cluster of `Node`s over real TCP, one WAL directory per node. Nodes
/// are indexed `0..n`; node `i` has raft id `i + 1`. A crash takes a node out and
/// a restart rebinds its port and replays its WAL, exactly like a process
/// restart. The inbound sink is wrapped to timestamp arriving snapshot chunks so
/// the streaming tests can measure the transfer.
struct Cluster {
    nodes: Vec<Option<Node<KvStateMachine>>>,
    transports: Vec<Option<Arc<TcpTransport>>>,
    addrs: Vec<SocketAddr>,
    dir: TempDir,
    cfgs: Vec<NodeConfig>,
    nets: Vec<TcpTransportConfig>,
    wal: bool,
    chunk_times: Vec<Arc<Mutex<Vec<Instant>>>>,
}

impl Cluster {
    /// A default `n`-voter TCP cluster with file WALs.
    fn start(tag: &str, n: u64) -> Self {
        let cfgs = (1..=n).map(|id| node_cfg(id, (1..=n).collect())).collect();
        let nets = (0..n).map(|_| net_cfg()).collect();
        Self::start_with(tag, cfgs, nets, true)
    }

    fn start_with(
        tag: &str,
        cfgs: Vec<NodeConfig>,
        nets: Vec<TcpTransportConfig>,
        wal: bool,
    ) -> Self {
        let n = cfgs.len();
        let dir = TempDir::new(tag);
        let mut bound = Vec::new();
        let mut addrs = Vec::new();
        for (i, cfg) in cfgs.iter().enumerate() {
            let b =
                BoundTransport::bind(cfg.raft.id, "127.0.0.1:0".parse().unwrap(), nets[i].clone())
                    .unwrap();
            addrs.push(b.local_addr());
            bound.push(b);
        }
        let mut c = Cluster {
            nodes: (0..n).map(|_| None).collect(),
            transports: (0..n).map(|_| None).collect(),
            addrs,
            dir,
            cfgs,
            nets,
            wal,
            chunk_times: (0..n).map(|_| Arc::new(Mutex::new(Vec::new()))).collect(),
        };
        for i in 0..n {
            let b = bound.remove(0);
            c.start_node(i, b);
        }
        c
    }

    fn start_node(&mut self, i: usize, bound: BoundTransport) {
        let n = self.nodes.len();
        let id = self.cfgs[i].raft.id;
        let peers: Vec<(u64, SocketAddr)> = (0..n)
            .filter(|j| *j != i)
            .map(|j| (self.cfgs[j].raft.id, self.addrs[j]))
            .collect();
        let slot: Arc<Mutex<Option<Arc<TcpTransport>>>> = Arc::new(Mutex::new(None));
        let obs = self.chunk_times[i].clone();
        let factory: TransportFactory = {
            let slot = slot.clone();
            Box::new(move |sink| {
                let wrapped: Sink = Box::new(move |g, m| {
                    if matches!(m, Message::SnapshotChunk { .. }) {
                        obs.lock().unwrap().push(Instant::now());
                    }
                    sink(g, m)
                });
                let t = bound.start(peers, wrapped)?;
                *slot.lock().unwrap() = Some(t.clone());
                Ok(t as Arc<dyn Transport>)
            })
        };
        let store: Box<dyn LogStore> = if self.wal {
            wal_for(&self.dir.node_dir(id))
        } else {
            Box::new(MemLogStore::new())
        };
        let node =
            Node::start(self.cfgs[i].clone(), KvStateMachine::new(), store, factory).unwrap();
        self.transports[i] = slot.lock().unwrap().clone();
        self.nodes[i] = Some(node);
    }

    fn n(&self) -> u64 {
        self.nodes.len() as u64
    }

    fn handle(&self, i: u64) -> NodeHandle<KvStateMachine> {
        self.nodes[i as usize]
            .as_ref()
            .expect("node running")
            .handle()
    }

    fn transport(&self, i: u64) -> Arc<TcpTransport> {
        self.transports[i as usize].clone().expect("transport")
    }

    fn node_dir(&self, id: u64) -> PathBuf {
        self.dir.node_dir(id)
    }

    fn chunk_times(&self, i: u64) -> Arc<Mutex<Vec<Instant>>> {
        self.chunk_times[i as usize].clone()
    }

    fn set_net(&mut self, i: u64, net: TcpTransportConfig) {
        self.nets[i as usize] = net;
    }

    fn stop(&mut self, i: u64) {
        if let Some(node) = self.nodes[i as usize].take() {
            node.crash();
        }
        self.transports[i as usize] = None;
    }

    fn restart(&mut self, i: u64) {
        assert!(self.nodes[i as usize].is_none());
        let b = BoundTransport::bind(
            self.cfgs[i as usize].raft.id,
            self.addrs[i as usize],
            self.nets[i as usize].clone(),
        )
        .expect("rebind on the same port after shutdown");
        self.start_node(i as usize, b);
    }

    /// Cut node `i` off from every peer, in both directions.
    fn partition(&self, i: u64) {
        let id = self.cfgs[i as usize].raft.id;
        if let Some(t) = &self.transports[i as usize] {
            for j in 0..self.n() {
                let p = self.cfgs[j as usize].raft.id;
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
            for j in 0..self.n() {
                t.unblock_peer(self.cfgs[j as usize].raft.id);
            }
        }
    }

    fn leader(&self) -> Option<u64> {
        (0..self.n())
            .find(|i| {
                self.nodes[*i as usize]
                    .as_ref()
                    .is_some_and(|n| n.handle().is_leader())
            })
            .map(|i| self.cfgs[i as usize].raft.id)
    }

    fn wait_leader(&self, what: &str) -> u64 {
        let t = Instant::now();
        loop {
            if let Some(id) = self.leader() {
                return id;
            }
            assert!(t.elapsed() < secs(20), "no leader: {what}");
            std::thread::sleep(ms(5));
        }
    }

    fn wait_leader_from(&self, candidates: &[u64], what: &str) -> u64 {
        let t = Instant::now();
        loop {
            for id in candidates {
                if self.handle(id - 1).is_leader() {
                    return *id;
                }
            }
            assert!(t.elapsed() < secs(20), "no leader: {what}");
            std::thread::sleep(ms(5));
        }
    }

    fn put(&self, id: u64, key: impl Into<String>, val: impl Into<String>) -> Result<ProposalOk> {
        self.handle(id - 1)
            .propose(KvOp::put(key, val))?
            .wait_timeout(secs(10))
    }

    fn local(&self, id: u64, key: impl Into<String>) -> Option<String> {
        let k = key.into();
        self.handle(id - 1)
            .read_local(move |sm: &KvStateMachine| sm.get(&k))
            .unwrap()
            .wait_timeout(secs(10))
            .unwrap()
    }

    fn wait_value(&self, id: u64, key: impl Into<String>, val: impl Into<String>) {
        let k = key.into();
        let v = val.into();
        let kk = k.clone();
        let vv = v.clone();
        wait_until(&format!("node {id} never got {k}={v}"), || {
            self.local(id, kk.clone()).as_deref() == Some(vv.as_str())
        });
    }

    fn wait_value_all(&self, key: &str, val: &str) {
        for id in 1..=self.n() {
            self.wait_value(id, key, val);
        }
    }

    fn conf_change(&self, id: u64, cc: ConfChange) -> xraft_runtime::ConfChangeOk {
        self.handle(id - 1)
            .conf_change(cc)
            .expect("propose conf change")
            .wait_timeout(secs(10))
            .unwrap_or_else(|e| panic!("conf change did not complete ({e})"))
    }

    fn wait_until(&self, what: &str, f: impl FnMut() -> bool) {
        wait_until(what, f);
    }
}

/// Wait until the committed snapshot file (`.snap`, committed by rename) exists
/// in a node's WAL directory. The logical snapshot is taken on the apply thread;
/// its durability is a separate IO step, so the file is the proof it ran.
fn wait_snap_file(node_dir: &Path) -> PathBuf {
    let snap_dir = node_dir.join("SNAP");
    let t = Instant::now();
    loop {
        let mut staging = 0;
        if let Ok(rd) = std::fs::read_dir(&snap_dir) {
            for e in rd.flatten() {
                let p = e.path();
                match p.extension().and_then(|s| s.to_str()) {
                    Some("snap") => return p,
                    Some("staging") => staging += 1,
                    _ => {}
                }
            }
        }
        assert!(
            t.elapsed() < secs(10),
            "{}: snapshot commit IO did not run (staging {staging}); files: {:?}",
            node_dir.display(),
            std::fs::read_dir(&snap_dir)
                .map(|rd| rd.flatten().map(|e| e.path()).collect::<Vec<_>>())
                .unwrap_or_default(),
        );
        std::thread::sleep(ms(10));
    }
}

/// A KV machine that applies slowly, so an apply backlog forms deterministically
/// under a fast producer. The workload is still the reference KV machine.
struct SlowKv {
    kv: KvStateMachine,
    delay: Duration,
}

impl StateMachine for SlowKv {
    fn apply(&mut self, index: u64, entry: &Entry) -> Result<()> {
        std::thread::sleep(self.delay);
        self.kv.apply(index, entry)
    }
    fn snapshot(&self) -> Vec<u8> {
        self.kv.snapshot()
    }
    fn restore(&mut self, snapshot: &[u8]) {
        self.kv.restore(snapshot);
    }
    fn as_any(&self) -> &dyn Any {
        self
    }
}

fn null_factory() -> TransportFactory {
    Box::new(|_| Ok(Arc::new(NullTransport) as Arc<dyn Transport>))
}

fn kv_get(sm: &dyn StateMachine, key: &str) -> Option<String> {
    sm.as_any()
        .downcast_ref::<KvStateMachine>()
        .unwrap()
        .get(key)
}

// ---------------------------------------------------------------------------
// Election, replication, reads
// ---------------------------------------------------------------------------

#[test]
fn single_node_with_null_transport_commits() {
    let dir = TempDir::new("single");
    let node = Node::start(
        node_cfg(1, vec![1]),
        KvStateMachine::new(),
        Box::new(MemLogStore::new()),
        null_factory(),
    )
    .unwrap();
    let h = node.handle();
    wait_until("no leader", || h.is_leader());
    let ok = h
        .propose(KvOp::put("k", "v"))
        .unwrap()
        .wait_timeout(secs(10))
        .unwrap();
    assert!(ok.last_index > 0);
    let (got, index) = h
        .read(|sm: &KvStateMachine| sm.get("k"))
        .unwrap()
        .wait_timeout(secs(10))
        .unwrap();
    assert_eq!(got.as_deref(), Some("v"));
    assert!(index > 0);
    node.shutdown().unwrap();
    assert!(!h.running());
    assert!(matches!(
        h.propose(b"x".to_vec()),
        Err(xraft_core::Error::NotStarted)
    ));
    drop(dir);
}

#[test]
fn three_nodes_elect_replicate_and_serve_reads() {
    let mut c = Cluster::start("basic", 3);
    let leader = c.wait_leader("initial election");
    assert!(c.handle(leader - 1).metrics().fsyncs > 0);

    // Replication: every node applies every write.
    for i in 0..30 {
        c.put(leader, format!("k{i}"), format!("v{i}")).unwrap();
    }
    c.wait_value_all("k29", "v29");

    // Linearizable reads on every replica.
    for id in 1..=3 {
        let (got, index) = c
            .handle(id - 1)
            .read(|sm: &KvStateMachine| sm.get("k29"))
            .unwrap()
            .wait_timeout(secs(10))
            .unwrap();
        assert_eq!(got.as_deref(), Some("v29"));
        assert!(index > 0);
    }

    // Concurrent proposals all commit.
    let h = c.handle(leader - 1);
    let mut pending: Vec<Proposal> = Vec::new();
    for i in 0..100 {
        pending.push(
            h.propose(KvOp::put(format!("c{i}"), format!("v{i}")))
                .unwrap(),
        );
    }
    for p in pending {
        p.wait_timeout(secs(10)).unwrap();
    }
    assert!(
        c.handle(leader - 1).metrics().outbound_dropped < 100,
        "drops should be rare on localhost"
    );

    // Quorum survives one crash; the restarted follower catches up.
    let victim = if leader == 1 { 2 } else { 1 };
    c.stop(victim - 1);
    for i in 30..50 {
        c.put(leader, format!("k{i}"), format!("v{i}")).unwrap();
    }
    c.restart(victim - 1);
    c.wait_value(victim, "k49", "v49"); // catch-up after restart
    c.wait_value_all("k49", "v49"); // everyone has it
}

#[test]
fn followers_serve_linearizable_reads_over_tcp() {
    let c = Cluster::start("follower-read", 3);
    let leader = c.wait_leader("leader");
    for i in 0..10 {
        c.put(leader, format!("k{i}"), format!("v{i}")).unwrap();
    }
    // Followers serve linearizable reads through Follower ReadIndex.
    for id in (1..=3).filter(|v| *v != leader) {
        for i in 0..10 {
            let k = format!("k{i}");
            let (got, index) = c
                .handle(id - 1)
                .read(move |sm: &KvStateMachine| sm.get(&k))
                .unwrap()
                .wait_timeout(secs(10))
                .unwrap();
            assert_eq!(got.as_deref(), Some(format!("v{i}").as_str()));
            assert!(index > 0);
        }
    }
    let lm = c.handle(leader - 1).metrics();
    assert!(
        lm.outbound_by_kind
            .iter()
            .any(|(k, v)| *k == "ReadIndexResp" && *v > 0),
        "leader answered follower reads"
    );
    for id in (1..=3).filter(|v| *v != leader) {
        let fm = c.handle(id - 1).metrics();
        assert!(
            fm.outbound_by_kind
                .iter()
                .any(|(k, v)| *k == "ReadIndex" && *v > 0),
            "follower {id} forwarded reads"
        );
    }
}

#[test]
fn follower_reads_batch_into_one_round_trip() {
    let c = Cluster::start("read-batch", 3);
    let leader = c.wait_leader("leader");
    c.put(leader, "k", "v").unwrap();
    let follower = if leader == 1 { 2 } else { 1 };
    c.wait_value(follower, "k", "v");

    // Fire many reads at once: the follower anchors each turn's reads with one
    // ReadIndex, so the leader answers a batch per round trip, not per read.
    let fh = c.handle(follower - 1);
    let mut reads: Vec<Read<Option<String>>> = Vec::new();
    for _ in 0..1600 {
        reads.push(fh.read(|sm: &KvStateMachine| sm.get("k")).unwrap());
    }
    for r in reads {
        let (got, _) = r.wait_timeout(secs(20)).unwrap();
        assert_eq!(got.as_deref(), Some("v")); // every read completed
    }
    let fm = c.handle(follower - 1).metrics();
    let lm = c.handle(leader - 1).metrics();
    assert_eq!(fm.read_failed, 0);
    let round_trips = lm
        .outbound_by_kind
        .iter()
        .find(|(k, _)| *k == "ReadIndexResp")
        .map(|(_, v)| *v)
        .unwrap_or(0);
    let batches = fm.read_batches;
    assert!(
        round_trips < 1600,
        "reads were batched: {round_trips} round trips for 1600 reads ({batches} batches)"
    );
    eprintln!("read batching: {round_trips} round trips, {batches} batches, for 1600 reads");
}

#[test]
fn stale_reads_are_local_under_lease_and_refused_when_cut_off() {
    let cfgs = (1..=3)
        .map(|id| NodeConfig {
            raft: raft_cfg(id, (1..=3).collect()).with_follower_lease_read(true),
            ..node_cfg(id, (1..=3).collect())
        })
        .collect();
    let nets = (0..3).map(|_| net_cfg()).collect();
    let c = Cluster::start_with("stale-read", cfgs, nets, true);
    let leader = c.wait_leader("election with lease reads on");
    c.put(leader, "k", "v1").unwrap();
    let follower = if leader == 1 { 2 } else { 1 };
    c.wait_value(follower, "k", "v1");

    // Inside the lease a stale read is served from the follower's own state.
    let t = Instant::now();
    let (got, _) = c
        .handle(follower - 1)
        .read_stale(|sm: &KvStateMachine| sm.get("k"))
        .unwrap()
        .wait_timeout(secs(5))
        .unwrap();
    assert_eq!(got.as_deref(), Some("v1")); // inside the lease
    eprintln!(
        "(a lease-local read needs no round trip: {:?})",
        t.elapsed()
    );
    assert!(c.handle(follower - 1).metrics().stale_local >= 1);

    // Cut the follower off and wait past the lease: it must refuse, and the
    // refusal is "lost the leader", not a client-side timeout.
    c.partition(follower - 1);
    std::thread::sleep(ms(400));
    let r = c
        .handle(follower - 1)
        .read_stale(|sm: &KvStateMachine| sm.get("k"))
        .unwrap()
        .wait_timeout(secs(5));
    assert!(
        matches!(r, Err(Error::NotLeader { .. })),
        "past the lease a cut-off follower must refuse: {r:?}"
    );
    assert!(
        !matches!(r, Err(Error::ProposalDropped)),
        "the refusal comes from losing the leader, not from a client timeout"
    );
}

// ---------------------------------------------------------------------------
// Leadership transfer and crash
// ---------------------------------------------------------------------------

#[test]
fn leader_transfer_hands_over_leadership_over_tcp() {
    let c = Cluster::start("transfer", 3);
    let leader = c.wait_leader("before");
    let target = if leader == 1 { 2 } else { 1 };
    let bystander = 6 - leader - target;
    c.put(leader, "before", "1").unwrap();

    // A transfer to a cut-off target never completes: the old leader refuses
    // proposals with the target as hint, then resumes after the window.
    c.partition(target - 1);
    c.handle(leader - 1).transfer_leader(target).unwrap();
    assert!(matches!(
        c.put(leader, "during", "x"),
        Err(xraft_core::Error::NotLeader { leader_hint: Some(t) }) if t == target
    ));
    assert!(matches!(
        c.put(bystander, "during", "x"),
        Err(xraft_core::Error::NotLeader { .. })
    ));
    c.wait_until(
        "the leader did not resume after the transfer window",
        || c.put(leader, "after-window", "1").is_ok(),
    );
    assert!(c.handle(leader - 1).is_leader());
    c.wait_value(bystander, "after-window", "1"); // bystander kept replicating
    c.heal();
    c.wait_value(target, "after-window", "1"); // target caught up

    // A real handover to a caught-up target.
    let t = Instant::now();
    c.handle(leader - 1).transfer_leader(target).unwrap();
    c.wait_until("the target never took over", || {
        c.handle(target - 1).is_leader()
    });
    eprintln!("handover took {:?}", t.elapsed());
    c.wait_until("old leader follows", || {
        c.handle(leader - 1).leader_id() == Some(target)
    });
    c.wait_until("bystander follows", || {
        c.handle(bystander - 1).leader_id() == Some(target)
    });
    c.wait_until("handover commit", || c.put(target, "after", "3").is_ok());
    c.wait_value_all("after", "3"); // converged after the handover

    // And back again.
    c.handle(target - 1).transfer_leader(leader).unwrap();
    c.wait_until("no transfer back", || c.handle(leader - 1).is_leader());
    c.wait_until("transfer back commit", || {
        c.put(leader, "back", "1").is_ok()
    });
    c.wait_value_all("back", "1"); // converged after the transfer back
}

#[test]
fn leader_transfer_in_a_two_node_cluster_needs_the_leaders_consent() {
    let c = Cluster::start("transfer2", 2);
    let leader = c.wait_leader("leader");
    let target = 3 - leader;
    c.put(leader, "k", "v").unwrap();

    // The target cannot win an election on its own: a quorum of two needs the
    // leader's vote, so cutting it off never makes it leader.
    c.partition(target - 1);
    std::thread::sleep(ms(400));
    assert!(!c.handle(target - 1).is_leader());
    c.heal();
    c.wait_value(target, "k", "v");

    // With the leader's consent the handover completes.
    let leader = c.wait_leader("stable");
    let target = 3 - leader;
    c.wait_value(target, "k", "v");
    c.handle(leader - 1).transfer_leader(target).unwrap();
    c.wait_until("the target never took over", || {
        if c.handle(target - 1).is_leader() {
            return true;
        }
        // Re-issue consent if a transfer window expired before the handover.
        if let Some(l) = c.leader() {
            if l != target {
                let _ = c.handle(l - 1).transfer_leader(target);
            }
        }
        false
    });
    c.wait_until("old leader follows the new one", || {
        c.handle(leader - 1).leader_id() == Some(target)
    });
    // A transfer to a non-member is refused.
    assert!(matches!(
        c.handle(target - 1).transfer_leader(7),
        Err(xraft_core::Error::InvalidConfig(_))
    ));
}

#[test]
fn leader_crash_elects_new_leader_and_keeps_acknowledged_writes() {
    let mut c = Cluster::start("leader-crash", 3);
    let leader = c.wait_leader("leader");
    for i in 0..30 {
        c.put(leader, format!("k{i}"), format!("v{i}")).unwrap();
    }
    c.stop(leader - 1);
    let new_leader = c.wait_leader("re-election");
    assert_ne!(new_leader, leader);
    // Acknowledged writes survive on the new leader.
    for i in 0..30 {
        c.wait_value(new_leader, format!("k{i}"), format!("v{i}"));
    }
    // The old leader recovers its acknowledged data and catches up.
    c.restart(leader - 1);
    c.wait_value(leader, "k29", "v29"); // old leader catches up
}

#[test]
fn follower_crash_and_restart_catches_up_from_wal() {
    let mut c = Cluster::start("restart", 3);
    let leader = c.wait_leader("leader");
    for i in 0..30 {
        c.put(leader, format!("k{i}"), format!("v{i}")).unwrap();
    }
    let victim = if leader == 1 { 2 } else { 1 };
    c.wait_value(victim, "k29", "v29");
    c.stop(victim - 1);
    // The quorum keeps committing while the follower is down.
    for i in 30..60 {
        c.put(leader, format!("k{i}"), format!("v{i}")).unwrap();
    }
    c.restart(victim - 1);
    // It replays its WAL and replicates the rest.
    c.wait_value(victim, "k0", "v0"); // WAL replay
    c.wait_value(victim, "k59", "v59"); // catch-up after restart
    c.wait_value_all("k59", "v59");
}

#[test]
fn partitioned_leader_cannot_commit_and_steps_down_on_heal() {
    let c = Cluster::start("partition", 3);
    let leader = c.wait_leader("leader");
    let others: Vec<u64> = (1..=3).filter(|v| *v != leader).collect();
    c.partition(leader - 1);

    // A minority leader must not acknowledge.
    let r = c
        .handle(leader - 1)
        .propose(KvOp::put("isolated", "x"))
        .unwrap()
        .wait_timeout(ms(400));
    assert!(r.is_err(), "a minority leader must not acknowledge");

    // The majority side elects a new leader and commits.
    let new_leader = c.wait_leader_from(&others, "majority side elects");
    assert!(others.contains(&new_leader));
    c.put(new_leader, "majority", "y").unwrap();

    // Heal: the old leader rejoins and steps down; its uncommitted write is gone.
    c.heal();
    c.wait_until("old leader did not rejoin", || {
        c.handle(leader - 1).leader_id() == Some(new_leader)
    });
    c.wait_until("uncommitted isolated write is gone", || {
        c.local(leader, "isolated").is_none()
    });
    c.wait_value_all("majority", "y"); // converged
}

#[test]
fn the_handle_reports_leadership_and_replication_lag() {
    let c = Cluster::start("observe", 3);
    let leader = c.wait_leader("leader");
    c.put(leader, "k", "v").unwrap();
    let victim = if leader == 1 { 2 } else { 1 };
    let bystander = 6 - leader - victim;

    // A cut-off follower is listed with growing lag.
    c.partition(victim - 1);
    c.put(leader, "k2", "v2").unwrap();
    c.wait_until("victim listed", || {
        c.handle(leader - 1)
            .replication_lag()
            .iter()
            .any(|(m, l)| *m == victim && *l > 0)
    });
    c.heal();
    c.wait_until("caught up", || {
        c.handle(leader - 1)
            .replication_lag()
            .iter()
            .all(|(_, l)| *l == 0)
    });

    // The old leader steps down on transfer; a follower reports no lag.
    c.handle(leader - 1).transfer_leader(bystander).unwrap();
    c.wait_until("the old leader steps down", || {
        c.handle(bystander - 1).is_leader()
    });
    assert!(c.handle(leader - 1).replication_lag().is_empty());
}

// ---------------------------------------------------------------------------
// Membership
// ---------------------------------------------------------------------------

fn learner_cfg(id: u64, voters: Vec<u64>) -> NodeConfig {
    NodeConfig {
        raft: Config::new(id, voters)
            .with_learners(vec![id])
            .with_election_tick(20)
            .with_heartbeat_tick(5),
        tick: ms(5),
        proposal_timeout: secs(5),
        ..Default::default()
    }
}

#[test]
fn membership_change_over_tcp_add_promote_and_remove() {
    let mut cfgs: Vec<NodeConfig> = (1..=3).map(|id| node_cfg(id, vec![1, 2, 3])).collect();
    cfgs.push(learner_cfg(4, vec![1, 2, 3]));
    let nets = (0..4).map(|_| net_cfg()).collect();
    let mut c = Cluster::start_with("member", cfgs, nets, true);
    let leader = c.wait_leader("leader");

    // Add a learner; it catches up without counting towards quorum.
    c.conf_change(leader, ConfChange::add_learner(4));
    c.wait_until("learner catches up", || {
        c.handle(3).membership().is_some_and(|m| m.is_learner(4))
    });
    assert!(c.handle(3).membership().unwrap().is_learner(4));
    c.put(leader, "k", "v").unwrap();
    c.wait_value(4, "k", "v");

    // Promote it to voter; it receives writes and counts towards quorum.
    c.conf_change(leader, ConfChange::add_voter(4));
    c.wait_until("promoted", || {
        c.handle(3).membership().is_some_and(|m| m.is_voter(4))
    });
    c.put(leader, "k2", "v2").unwrap();
    c.wait_value(4, "k2", "v2"); // voter receives writes

    // Remove it again. The leader's configuration is the authority: a removed
    // server may stop receiving entries before it learns of its own removal.
    c.conf_change(leader, ConfChange::remove(4));
    assert!(!c.handle(leader - 1).membership().unwrap().is_voter(4));
    // A removed server receives nothing further: the leader no longer tracks it.
    c.wait_until("a removed server receives nothing further", || {
        !c.handle(leader - 1)
            .replication_lag()
            .iter()
            .any(|(m, _)| *m == 4)
    });

    // Two voters still commit after one of the remaining three crashes.
    let l2 = c.wait_leader("after-removal");
    let crash = (1..=3).find(|v| *v != l2).unwrap();
    c.stop(crash - 1);
    c.put(l2, "after-removal", "y").unwrap(); // two voters still commit
}

#[test]
fn learner_does_not_count_towards_quorum_over_tcp() {
    let mut cfgs: Vec<NodeConfig> = (1..=3).map(|id| node_cfg(id, vec![1, 2, 3])).collect();
    cfgs.push(learner_cfg(4, vec![1, 2, 3]));
    let nets = (0..4).map(|_| net_cfg()).collect();
    let mut c = Cluster::start_with("learner-quorum", cfgs, nets, true);
    let leader = c.wait_leader("leader");
    c.conf_change(leader, ConfChange::add_learner(4));
    c.put(leader, "k", "v").unwrap();
    c.wait_value(4, "k", "v"); // learner has the log

    // Crash two voters: the leader plus the learner is not a quorum.
    let others: Vec<u64> = (1..=3).filter(|v| *v != leader).collect();
    c.stop(others[0] - 1);
    c.stop(others[1] - 1);
    let r = c
        .handle(leader - 1)
        .propose(KvOp::put("nope", "x"))
        .unwrap()
        .wait_timeout(ms(500));
    assert!(r.is_err(), "a learner must not make a quorum");
}

#[test]
fn witness_counts_for_quorum_and_takes_no_snapshot() {
    let mut cfgs: Vec<NodeConfig> = (1..=2).map(|id| node_cfg(id, vec![1, 2])).collect();
    cfgs.push(learner_cfg(3, vec![1, 2]));
    let nets = (0..3).map(|_| net_cfg()).collect();
    let mut c = Cluster::start_with("witness", cfgs, nets, true);
    let leader = c.wait_leader("leader");
    for i in 0..20 {
        c.put(leader, format!("k{i}"), format!("v{i}")).unwrap();
    }
    // Add a witness: a voting member with no state machine image.
    c.conf_change(leader, ConfChange::add_witness(3));
    c.wait_until("add witness", || {
        c.handle(2).membership().is_some_and(|m| m.is_witness(3))
    });
    c.wait_until("witness catches up", || {
        c.handle(leader - 1)
            .replication_lag()
            .iter()
            .any(|(m, l)| *m == 3 && *l == 0)
    });

    // Crash the other voter: leader + witness still form a quorum.
    let other = if leader == 1 { 2 } else { 1 };
    c.stop(other - 1);
    c.put(leader, "after-crash", "yes").unwrap(); // leader + witness commit
    assert!(c.handle(leader - 1).error().is_none());

    // A witness takes no snapshot, even on an explicit request.
    c.handle(2).snapshot().unwrap();
    std::thread::sleep(ms(150));
    assert_eq!(
        c.handle(2).metrics().snapshots,
        0,
        "a witness takes no snapshot"
    );
}

// ---------------------------------------------------------------------------
// Snapshots
// ---------------------------------------------------------------------------

#[test]
fn snapshots_compact_the_log_and_restore_after_crash() {
    let mut c = Cluster::start("snapshot", 3);
    let leader = c.wait_leader("leader");
    for i in 0..200 {
        c.put(leader, format!("k{i}"), format!("v{i}")).unwrap();
    }
    c.handle(leader - 1).snapshot().unwrap();
    wait_until("no snapshot taken", || {
        c.handle(leader - 1).metrics().snapshots >= 1
    });
    let snap = wait_snap_file(&c.node_dir(leader));
    assert!(std::fs::metadata(&snap).unwrap().len() > 0);
    // A tail beyond the snapshot.
    for i in 200..250 {
        c.put(leader, format!("k{i}"), format!("v{i}")).unwrap();
    }
    // Crash and restart: the snapshot is restored and the tail replayed.
    c.stop(leader - 1);
    c.restart(leader - 1);
    c.wait_leader("re-election after restart");
    c.wait_value(leader, "k0", "v0"); // snapshot restored on restart
    c.wait_value(leader, "k199", "v199");
    c.wait_value(leader, "k249", "v249"); // tail replayed on restart
}

#[test]
fn a_snapshot_is_triggered_by_bytes_when_entries_are_far_off() {
    let dir = TempDir::new("snapbytes");
    let cfg = NodeConfig {
        raft: raft_cfg(1, vec![1]),
        tick: ms(5),
        snapshot_entries: 1_000_000,
        snapshot_bytes: 128 << 10,
        proposal_timeout: secs(10),
        ..Default::default()
    };
    let node = Node::start(
        cfg,
        KvStateMachine::new(),
        wal_for(&dir.node_dir(1)),
        null_factory(),
    )
    .unwrap();
    let h = node.handle();
    wait_until("no leader", || h.is_leader());
    let val = "x".repeat(8 << 10);
    for i in 0..16 {
        h.propose(KvOp::put(format!("k{i}"), val.clone()))
            .unwrap()
            .wait_timeout(secs(10))
            .unwrap();
    }
    // The byte dimension fired though the entry threshold is far off.
    wait_until("the byte dimension fired", || h.metrics().snapshots >= 1);
    let snap = wait_snap_file(&dir.node_dir(1));
    let len = std::fs::metadata(&snap).unwrap().len();
    eprintln!(
        "byte-triggered snapshot: {len} B image after 16 × 8 KiB writes (entry threshold 1e6)"
    );
    assert!(len >= 16 * 8192);
    assert!(
        len < (1 << 20),
        "the image is bounded by bytes, not by the entry threshold: {len}"
    );
    node.shutdown().unwrap();
}

#[test]
fn a_replica_with_a_corrupt_snapshot_halts_instead_of_serving_it() {
    let mut c = Cluster::start("snapcorrupt", 3);
    let leader = c.wait_leader("leader");
    for i in 0..50 {
        c.put(leader, format!("k{i}"), format!("v{i}")).unwrap();
    }
    // Commit a snapshot on every replica.
    for id in 1..=3 {
        c.handle(id - 1).snapshot().unwrap();
    }
    let victim = if leader == 1 { 2 } else { 1 };
    let snap = wait_snap_file(&c.node_dir(victim)); // a committed snapshot file
    assert!(
        c.handle(victim - 1).metrics().snapshots >= 1,
        "victim never committed a snapshot"
    );

    // Corrupt the snapshot bytes, then restart the victim. Flip a byte in the
    // value data (the tail), not a length prefix, so the image parses but its
    // checksum no longer matches.
    c.stop(victim - 1);
    let mut bytes = std::fs::read(&snap).unwrap();
    let last = bytes.len() - 1;
    bytes[last] ^= 0xFF;
    std::fs::write(&snap, &bytes).unwrap();
    c.restart(victim - 1);

    // It halts instead of restoring a damaged image; the cause is named.
    c.wait_until("the replica is stopped", || !c.handle(victim - 1).running());
    let err = c.handle(victim - 1).error();
    assert!(
        matches!(err, Some(Error::ChecksumMismatch)),
        "the failure names the cause: {err:?}"
    );
    assert!(
        !c.handle(victim - 1).running(),
        "the replica restored a damaged snapshot without noticing"
    );
    // The majority keeps committing.
    c.put(leader, "after", "y").unwrap();
}

#[test]
fn large_snapshot_streams_through_files_to_a_lagged_follower() {
    let cfgs = (1..=3)
        .map(|id| NodeConfig {
            snapshot_entries: 0,
            snapshot_bytes: 0,
            ..node_cfg(id, (1..=3).collect())
        })
        .collect();
    let nets = (0..3).map(|_| net_cfg()).collect();
    let mut c = Cluster::start_with("snapstream", cfgs, nets, true);
    let leader = c.wait_leader("leader");
    let laggard = (leader % 3) + 1; // a follower, never the leader
    c.partition(laggard - 1);

    // Write 16 MiB while the laggard is cut off.
    let val = "x".repeat(4 << 10);
    let t = Instant::now();
    let h = c.handle(leader - 1);
    let mut pending: Vec<Proposal> = Vec::new();
    for i in 0..4000 {
        pending.push(h.propose(KvOp::put(format!("k{i}"), val.clone())).unwrap());
    }
    for p in pending {
        p.wait_timeout(secs(30)).unwrap();
    }
    eprintln!("wrote 4000 × 4 KiB in {:?}", t.elapsed());

    // The leader snapshots to disk and compacts past the laggard.
    let t = Instant::now();
    c.handle(leader - 1).snapshot().unwrap();
    let snap = wait_snap_file(&c.node_dir(leader));
    let len = std::fs::metadata(&snap).unwrap().len();
    eprintln!(
        "leader snapshot (16 MiB) streamed to disk in {:?}",
        t.elapsed()
    );
    eprintln!("snapshot file holds the image: {len} bytes");
    assert!(len > 15 << 20);

    // Heal: the snapshot streams to the laggard, which restores from it.
    c.chunk_times(laggard - 1).lock().unwrap().clear();
    let t = Instant::now();
    c.heal();
    c.wait_value(laggard, "k3999", val.clone()); // laggard restored from the streamed snapshot
    let elapsed = t.elapsed();
    let times = c.chunk_times(laggard - 1).lock().unwrap().clone();
    let chunks = times.len();
    assert!(chunks >= 16, "laggard received {chunks} chunks");
    let gaps: Vec<u64> = times
        .windows(2)
        .map(|w| w[1].duration_since(w[0]).as_micros() as u64)
        .collect();
    let first = gaps.first().copied();
    let later = &gaps[1..];
    let avg = if later.is_empty() {
        0
    } else {
        later.iter().sum::<u64>() / later.len() as u64
    };
    let max = later.iter().copied().max().unwrap_or(0);
    eprintln!("laggard received {chunks} chunks and restored in {elapsed:?}; first gap {first:?}, later gaps avg {avg} us max {max} us");
    assert!(c.handle(laggard - 1).error().is_none());

    // Replication resumes after the install.
    c.put(leader, "after-install", "yes").unwrap();
    c.wait_value(laggard, "after-install", "yes");

    // The leader itself restores from its snapshot file and replays the tail.
    c.put(leader, "tail", "z").unwrap();
    c.stop(leader - 1);
    c.restart(leader - 1);
    c.wait_leader("re-election");
    c.wait_value(leader, "k0", val.clone()); // leader restored from its snapshot file
    c.wait_value(leader, "tail", "z"); // leader replayed the tail
}

/// Stream a 16 MiB snapshot to a lagged follower with the given window; return
/// (restore time, chunk count, minimum inter-chunk gap in µs).
fn run_snapshot_window(tag: &str, window: usize) -> (Duration, usize, u64) {
    let cfgs = (1..=3)
        .map(|id| NodeConfig {
            raft: raft_cfg(id, (1..=3).collect()).with_snapshot_window(window),
            snapshot_entries: 0,
            snapshot_bytes: 0,
            ..node_cfg(id, (1..=3).collect())
        })
        .collect();
    let nets = (0..3).map(|_| net_cfg()).collect();
    let c = Cluster::start_with(tag, cfgs, nets, true);
    let leader = c.wait_leader("leader");
    let laggard = (leader % 3) + 1; // a follower, never the leader
    c.partition(laggard - 1);
    let val = "x".repeat(4 << 10);
    let h = c.handle(leader - 1);
    let mut pending: Vec<Proposal> = Vec::new();
    for i in 0..4000 {
        pending.push(h.propose(KvOp::put(format!("k{i}"), val.clone())).unwrap());
    }
    for p in pending {
        p.wait_timeout(secs(30)).unwrap();
    }
    c.handle(leader - 1).snapshot().unwrap();
    wait_snap_file(&c.node_dir(leader));
    c.chunk_times(laggard - 1).lock().unwrap().clear();
    let t = Instant::now();
    c.heal();
    c.wait_value(laggard, "k3999", val);
    let elapsed = t.elapsed();
    let times = c.chunk_times(laggard - 1).lock().unwrap().clone();
    let chunks = times.len();
    let min_gap = times
        .windows(2)
        .map(|w| w[1].duration_since(w[0]).as_micros() as u64)
        .min()
        .unwrap_or(0);
    assert!(c.handle(laggard - 1).error().is_none());
    (elapsed, chunks, min_gap)
}

#[test]
fn a_window_of_chunks_pipelines_the_snapshot_over_tcp() {
    let (t1, c1, g1) = run_snapshot_window("snapwin1", 1);
    let (t4, c4, g4) = run_snapshot_window("snapwin4", 4);
    eprintln!("16 MiB over TCP: window 1 {t1:?} ({c1} chunks, min gap {g1} us), window 4 {t4:?} ({c4} chunks, min gap {g4} us)");
    eprintln!("stop-and-wait: {c1} chunks for a 16-chunk image");
    eprintln!("window 4: {c4} chunks for a 16-chunk image");
    assert!(c1 >= 16, "the transfer was sampled");
    assert!(c4 >= 16, "the transfer was sampled");
    // Stop-and-wait spaces chunks by a round trip; a window pipelines them.
    assert!(
        g4 < g1,
        "window 4 pipelines: min gap {g4} us vs stop-and-wait {g1} us"
    );
}

// ---------------------------------------------------------------------------
// Fast mode
// ---------------------------------------------------------------------------

fn fast_cfg(id: u64, voters: Vec<u64>, strong: bool) -> NodeConfig {
    NodeConfig {
        raft: raft_cfg(id, voters)
            .with_fast_mode(true)
            .with_fast_order_before_ack(strong),
        tick: ms(5),
        proposal_timeout: secs(5),
        ..Default::default()
    }
}

#[test]
fn fast_writes_over_tcp_complete_on_followers_and_reads_see_them() {
    let cfgs = (1..=3)
        .map(|id| fast_cfg(id, (1..=3).collect(), false))
        .collect();
    let nets = (0..3).map(|_| net_cfg()).collect();
    let c = Cluster::start_with("fast-read", cfgs, nets, true);
    let leader = c.wait_leader("leader");
    let follower = if leader == 1 { 2 } else { 1 };
    let fh = c.handle(follower - 1);
    for i in 0..5 {
        let t = Instant::now();
        fh.propose_fast(1, i + 1, KvOp::put(format!("k{i}"), format!("v{i}")))
            .unwrap()
            .wait_timeout(secs(10))
            .unwrap();
        eprintln!(
            "fast write {i} committed in {} ms on a follower",
            t.elapsed().as_millis()
        );
    }
    // Every replica applies the fast writes; reads see them.
    for id in 1..=3 {
        for i in 0..5 {
            c.wait_value(id, format!("k{i}"), format!("v{i}"));
        }
    }
    // A retry of the same id is ignored: no re-execution, original value kept.
    for i in 0..5 {
        fh.propose_fast(1, i + 1, KvOp::put(format!("k{i}"), "WRONG"))
            .unwrap()
            .wait_timeout(secs(10))
            .unwrap();
    }
    for id in 1..=3 {
        for i in 0..5 {
            assert_eq!(
                c.local(id, format!("k{i}")).as_deref(),
                Some(format!("v{i}").as_str()),
                "node {id}: no re-execution, original value"
            );
        }
    }
    let lm = c.handle(leader - 1).metrics();
    assert!(lm
        .outbound_by_kind
        .iter()
        .any(|(k, v)| *k == "FastAcceptResp" && *v >= 5));
}

#[test]
fn fast_writes_over_tcp_survive_a_leader_crash_after_the_ack() {
    let cfgs = (1..=3)
        .map(|id| fast_cfg(id, (1..=3).collect(), false))
        .collect();
    let nets = (0..3).map(|_| net_cfg()).collect();
    let mut c = Cluster::start_with("fast-crash", cfgs, nets, true);
    let leader = c.wait_leader("a stable leader");
    // Fast commit before the crash: a majority including the leader accepted it.
    c.handle(leader - 1)
        .propose_fast(1, 1, KvOp::put("k", "v"))
        .unwrap()
        .wait_timeout(secs(10))
        .unwrap();
    c.stop(leader - 1);
    c.wait_leader("new leader after the crash");
    // The acknowledged fast write survives on every remaining replica.
    for id in (1..=3).filter(|v| *v != leader) {
        c.wait_value(id, "k", "v"); // acknowledged fast write survives
    }
}

#[test]
fn fast_writes_with_strong_ordering_ack_after_the_entry_committed() {
    let cfgs = (1..=3)
        .map(|id| fast_cfg(id, (1..=3).collect(), true))
        .collect();
    let nets = (0..3).map(|_| net_cfg()).collect();
    let c = Cluster::start_with("fast-strong", cfgs, nets, true);
    let leader = c.wait_leader("leader");
    let follower = if leader == 1 { 2 } else { 1 };
    let fh = c.handle(follower - 1);
    let mut durations = Vec::new();
    for i in 0..5 {
        let t = Instant::now();
        fh.propose_fast(1, i + 1, KvOp::put(format!("k{i}"), format!("v{i}")))
            .unwrap()
            .wait_timeout(secs(10))
            .unwrap();
        durations.push(t.elapsed());
    }
    eprintln!("strong-ordering fast writes on a follower: {durations:?}");
    for id in 1..=3 {
        for i in 0..5 {
            c.wait_value(id, format!("k{i}"), format!("v{i}"));
        }
    }
    assert!(c.handle(follower - 1).metrics().fast_committed >= 5); // strong fast commit
}

// ---------------------------------------------------------------------------
// Sessions and client routing
// ---------------------------------------------------------------------------

#[test]
fn a_session_command_runs_once_across_retries_and_a_leader_change() {
    let c = Cluster::start("session", 3);
    let leader = c.wait_leader("leader");
    let id1 = CommandId { client: 9, seq: 1 };
    let ok = c
        .handle(leader - 1)
        .propose_session(id1, KvOp::add("k", 1))
        .unwrap()
        .wait_timeout(secs(10))
        .unwrap();
    assert!(!ok.duplicate); // first submission commits
                            // A linearizable read goes through the worker, so it returns only after the
                            // worker has recorded the id in its applied mirror — the retry then short-
                            // circuits there instead of reaching the log.
    let (got, _) = c
        .handle(leader - 1)
        .read(|sm: &KvStateMachine| sm.get("k"))
        .unwrap()
        .wait_timeout(secs(10))
        .unwrap();
    assert_eq!(got.as_deref(), Some("1"));

    // Retry on the leader is recognised, never reaches the log.
    let ok = c
        .handle(leader - 1)
        .propose_session(id1, KvOp::add("k", 1))
        .unwrap()
        .wait_timeout(secs(10))
        .unwrap();
    assert!(ok.duplicate); // the retry is recognised

    // Hand over; the successor recognises the retry too.
    let target = if leader == 1 { 2 } else { 1 };
    c.handle(leader - 1).transfer_leader(target).unwrap();
    c.wait_until("handover", || c.handle(target - 1).is_leader());
    c.wait_value(target, "k", "1"); // the successor applied it too
    let ok = c
        .handle(target - 1)
        .propose_session(id1, KvOp::add("k", 1))
        .unwrap()
        .wait_timeout(secs(10))
        .unwrap();
    assert!(ok.duplicate); // retry on the successor is answered
                           // The successor learned the id by replication, so its applier is the
                           // authority that recognises the repeat (the leader's mirror short-circuits
                           // its own retry). Either way the command runs exactly once.
    assert!(
        c.handle(target - 1).metrics().session_duplicates >= 1,
        "the applier saw the repeat"
    );

    // The next sequence runs.
    let id2 = CommandId { client: 9, seq: 2 };
    let ok = c
        .handle(target - 1)
        .propose_session(id2, KvOp::add("k", 1))
        .unwrap()
        .wait_timeout(secs(10))
        .unwrap();
    assert!(!ok.duplicate); // the next command runs
    c.wait_value_all("k", "2"); // exactly one execution everywhere
}

#[test]
fn a_client_retries_the_same_sequence_without_growing_the_log() {
    let c = Cluster::start("retry", 1);
    let h = c.handle(0);
    wait_until("no leader", || h.is_leader());
    let id = CommandId { client: 7, seq: 1 };
    // The first submission commits one entry.
    let first = h
        .propose_session(id, KvOp::add("k", 1))
        .unwrap()
        .wait_timeout(secs(10))
        .unwrap();
    assert!(!first.duplicate);
    let index = first.last_index;
    c.wait_value(1, "k", "1");

    // Retry the same sequence several times: each is answered from the applied
    // mirror, so the log never grows and the command never runs again.
    let mut attempts = 1;
    for _ in 0..5 {
        let ok = h
            .propose_session(id, KvOp::add("k", 1))
            .unwrap()
            .wait_timeout(secs(10))
            .unwrap();
        assert!(ok.duplicate);
        assert_eq!(ok.last_index, index); // one log entry
        attempts += 1;
    }
    eprintln!("{attempts} attempts, one log entry");
    assert_eq!(
        h.metrics().session_duplicates,
        0,
        "no retry ever reached the log"
    );
    assert!(
        h.metrics().session_shortcuts >= 1,
        "the retries joined in flight"
    );
    assert_eq!(c.local(1, "k").as_deref(), Some("1")); // exactly one execution

    // The next sequence runs at the very next index.
    let ok = h
        .propose_session(CommandId { client: 7, seq: 2 }, KvOp::add("k", 1))
        .unwrap()
        .wait_timeout(secs(10))
        .unwrap();
    assert!(!ok.duplicate); // the entry executed; it was not a repeat
    assert_eq!(ok.first_index, index + 1); // the next command commits
    assert_eq!(c.local(1, "k").as_deref(), Some("2")); // the next sequence runs
}

#[test]
fn a_retry_in_flight_joins_the_submission_already_carrying_it() {
    let c = Cluster::start("sessionjoin", 3);
    let leader = c.wait_leader("leader");
    let id = CommandId { client: 5, seq: 1 };
    // Isolate the leader so the submission cannot commit: it stays in flight.
    c.partition(leader - 1);
    let a = c
        .handle(leader - 1)
        .propose_session(id, KvOp::add("k", 1))
        .unwrap();
    // Wait until it is appended (in flight, uncommitted) so the retry joins it
    // rather than racing it into a second log entry.
    c.wait_until("never appended", || {
        c.handle(leader - 1).metrics().order_batches >= 1
    });
    let b = c
        .handle(leader - 1)
        .propose_session(id, KvOp::add("k", 1))
        .unwrap();
    assert!(a.try_recv().is_none(), "no quorum: still in flight");
    assert!(b.try_recv().is_none());
    c.heal();
    let a = a.wait_timeout(secs(10)).unwrap();
    let b = b.wait_timeout(secs(10)).unwrap();
    assert!(!a.duplicate && !b.duplicate);
    assert_eq!(a.last_index, b.last_index); // one entry, one fate
    assert_eq!(c.handle(leader - 1).metrics().session_duplicates, 0); // never appended
    assert!(c.handle(leader - 1).metrics().session_shortcuts >= 1); // the retry joined instead of appending
    c.wait_value(leader, "k", "1"); // executed once
}

#[test]
fn a_client_follows_the_leader_across_a_transfer_and_a_crash() {
    let mut c = Cluster::start("route", 3);
    let leader = c.wait_leader("initial");
    let handles: Vec<NodeHandle<KvStateMachine>> = (0..3).map(|i| c.handle(i)).collect();
    let mut client = Client::new(1, handles).unwrap();

    let ok = client.propose(KvOp::put("k", "first command")).unwrap();
    assert!(!ok.duplicate);
    assert_eq!(client.leader(), leader); // the cache learned who leads

    // Transfer: the hint re-routes the client to the new leader.
    let target = if leader == 1 { 2 } else { 1 };
    c.handle(leader - 1).transfer_leader(target).unwrap();
    c.wait_until("handover", || c.handle(target - 1).is_leader());
    let ok = client
        .propose(KvOp::put("k", "command after the handover"))
        .unwrap();
    assert!(!ok.duplicate);
    assert_eq!(client.leader(), target); // the hint re-routed the client

    // Crash the leader: the client skips the dead replica and re-routes.
    c.stop(target - 1);
    let ok = client
        .propose(KvOp::put("k", "command after the crash"))
        .unwrap();
    assert!(!ok.duplicate); // the dead replica was skipped

    // A linearizable read through the same routing.
    let (got, index) = client.read(|sm| kv_get(sm, "k")).unwrap();
    assert_eq!(got.as_deref(), Some("command after the crash"));
    assert!(index > 0);
}

#[test]
fn concurrent_clients_keep_history_linearizable() {
    let c = Cluster::start("concurrent", 3);
    c.wait_leader("leader");
    let handles: Vec<NodeHandle<KvStateMachine>> = (0..3).map(|i| c.handle(i)).collect();
    let clock = Instant::now();
    let mut threads = Vec::new();
    for w in 0..3u64 {
        let handles = handles.clone();
        let start = clock;
        threads.push(std::thread::spawn(move || {
            let now = || start.elapsed().as_micros() as u64;
            let mut hist: Vec<OpRecord> = Vec::new();
            let mut client = Client::with_options(
                w + 1,
                handles,
                ClientOptions {
                    deadline: secs(10),
                    attempt: ms(500),
                    backoff: ms(2),
                    backoff_cap: ms(200),
                },
            )
            .unwrap();
            let mut rng = Rng::new(0x9E37_79B9 ^ w);
            for i in 0..60u64 {
                let key = format!("c{w}-{i}");
                let value = format!("v{w}-{i}");
                let s = now();
                let ok = client
                    .propose(KvOp::put(key.clone(), value.clone()))
                    .unwrap();
                hist.push(OpRecord::Write {
                    key: key.clone(),
                    value: value.clone(),
                    index: ok.last_index,
                    start: s,
                    end: now(),
                });
                // Read back a key this client knows it wrote.
                let pick = rng.gen_range(0, (i + 1) as usize);
                let rk = format!("c{w}-{pick}");
                let k = rk.clone();
                let s = now();
                let (got, ri) = client.read(move |sm| kv_get(sm, &k)).unwrap();
                hist.push(OpRecord::Read {
                    key: rk,
                    value: got,
                    read_index: ri,
                    start: s,
                    end: now(),
                });
            }
            hist
        }));
    }
    let mut history = Vec::new();
    for t in threads {
        history.extend(t.join().unwrap()); // join in id order
    }
    // Each client's slice is exactly its own commands.
    for w in 0..3u64 {
        for i in 0..60u64 {
            c.wait_value_all(&format!("c{w}-{i}"), &format!("v{w}-{i}"));
        }
    }
    if let Err(e) = check_linearizable(&history) {
        panic!("each client's slice is exactly its own commands: {e}");
    }
}

#[test]
fn concurrent_proposals_are_ordered_into_shared_batches() {
    let c = Cluster::start("ordering", 3);
    let leader = c.wait_leader("leader");
    let handles: Vec<NodeHandle<KvStateMachine>> = (0..3).map(|i| c.handle(i)).collect();
    let mut threads = Vec::new();
    for w in 0..4u64 {
        let h = handles[leader as usize - 1].clone();
        threads.push(std::thread::spawn(move || {
            let mut pending: Vec<Proposal> = Vec::new();
            for i in 0..60u64 {
                let batch = (0..3)
                    .map(|j| KvOp::put(format!("w{w}-{i}-{j}"), format!("v{j}")))
                    .collect();
                pending.push(h.propose_batch(batch).unwrap());
            }
            let mut oks: Vec<ProposalOk> = Vec::new();
            for p in pending {
                oks.push(p.wait_timeout(secs(20)).unwrap()); // batch never committed?
            }
            oks
        }));
    }
    let mut all: Vec<ProposalOk> = Vec::new();
    for t in threads {
        all.extend(t.join().unwrap());
    }
    all.sort_by_key(|o| o.first_index);
    assert!(
        all.windows(2).all(|w| w[0].last_index < w[1].first_index),
        "proposals are ordered into disjoint batches"
    );
    let m = c.handle(leader - 1).metrics();
    assert!(
        m.order_batches < m.order_parts,
        "proposals were merged: {} batches for {} submissions",
        m.order_batches,
        m.order_parts
    );
    eprintln!(
        "proposals were merged: {} batches for {} submissions",
        m.order_batches, m.order_parts
    );
}

#[test]
fn a_large_value_backlog_is_refused_by_bytes_not_entries() {
    let cfg = NodeConfig {
        raft: raft_cfg(1, vec![1]),
        tick: ms(5),
        max_apply_lag: 1_000_000,
        max_apply_bytes: 64 << 10,
        snapshot_entries: 0,
        snapshot_bytes: 0,
        proposal_timeout: secs(10),
        ..Default::default()
    };
    let node = Node::start(
        cfg,
        SlowKv {
            kv: KvStateMachine::new(),
            delay: ms(100),
        },
        Box::new(MemLogStore::new()),
        null_factory(),
    )
    .unwrap();
    let h = node.handle();
    wait_until("no leader", || h.is_leader());
    // Pace large values across worker turns so a backlog forms against the slow
    // applier, then admission refuses by bytes (the entry bound is far off).
    let val = "x".repeat(32 << 10);
    let mut handles: Vec<Proposal> = Vec::new();
    for i in 0..40 {
        handles.push(h.propose(KvOp::put(format!("k{i}"), val.clone())).unwrap());
        std::thread::sleep(ms(10));
        if h.metrics().proposal_overloaded >= 1 {
            break;
        }
    }
    assert!(h.metrics().proposal_overloaded >= 1, "admission");
    assert!(
        h.apply_backlog_bytes() > 0,
        "backlog never formed: {}",
        h.apply_backlog_bytes()
    );
    let mut overloaded = false;
    for p in handles {
        match p.wait_timeout(secs(15)) {
            Ok(_) => {}
            Err(Error::Overloaded) => overloaded = true,
            Err(e) => panic!("unexpected proposal error: {e}"),
        }
    }
    assert!(overloaded);
    // Once the backlog drains, admission resumes.
    wait_until("backlog never drained", || h.apply_backlog_bytes() == 0);
    h.propose(KvOp::put("after", "y"))
        .unwrap()
        .wait_timeout(secs(10))
        .unwrap();
    node.shutdown().unwrap();
}

// ---------------------------------------------------------------------------
// Rolling upgrade
// ---------------------------------------------------------------------------

/// Wait until every live link on every node negotiated `ver`. A capability
/// probe during reconnect can transiently pin a link to the floor version, and
/// a healthy connection is never re-negotiated, so periodically force a
/// reconnect until every link settles on `ver`.
fn wait_all_links(c: &Cluster, ver: u8, what: &str) {
    let t = Instant::now();
    let mut nudged = Instant::now();
    loop {
        let versions: Vec<Vec<(u64, Option<u8>, u8)>> = (0..c.n())
            .map(|i| {
                c.transport(i)
                    .peer_versions()
                    .iter()
                    .map(|p| (p.id, p.negotiated, p.peer_max))
                    .collect()
            })
            .collect();
        if versions
            .iter()
            .all(|v| v.iter().all(|(_, neg, _)| *neg == Some(ver)))
        {
            return;
        }
        assert!(
            t.elapsed() < secs(20),
            "links did not converge to v{ver}: {what}; versions: {versions:?}"
        );
        if nudged.elapsed() >= ms(400) {
            nudge_links(c);
            nudged = Instant::now();
        }
        std::thread::sleep(ms(20));
    }
}

/// Force every peer link to reconnect so each side re-probes the peer's wire
/// capability and renegotiates. A restart can leave a healthy connection on a
/// stale version until it is re-established; this makes convergence deterministic.
fn nudge_links(c: &Cluster) {
    for i in 0..c.n() {
        let t = c.transport(i);
        for j in 0..c.n() {
            if j != i {
                t.block_peer(j + 1);
            }
        }
    }
    std::thread::sleep(ms(100));
    for i in 0..c.n() {
        let t = c.transport(i);
        for j in 0..c.n() {
            if j != i {
                t.unblock_peer(j + 1);
            }
        }
    }
}

/// Wait until every node's link to `target` negotiated `ver`, nudging links
/// periodically so a transiently pinned connection is re-established.
fn wait_links_to(c: &Cluster, target: u64, ver: u8, what: &str) {
    let t = Instant::now();
    let mut nudged = Instant::now();
    loop {
        let ok = (0..c.n()).all(|i| {
            let id = i + 1;
            if id == target {
                return true;
            }
            c.transport(i)
                .peer_versions()
                .iter()
                .find(|p| p.id == target)
                .is_some_and(|p| p.negotiated == Some(ver))
        });
        if ok {
            return;
        }
        assert!(t.elapsed() < secs(20), "{what}: v{ver}");
        if nudged.elapsed() >= ms(400) {
            nudge_links(c);
            nudged = Instant::now();
        }
        std::thread::sleep(ms(20));
    }
}

/// Wait until node `from`'s link to `to` negotiated `ver`, nudging periodically.
fn wait_link(c: &Cluster, from: u64, to: u64, ver: u8, what: &str) {
    let t = Instant::now();
    let mut nudged = Instant::now();
    loop {
        let ok = c
            .transport(from - 1)
            .peer_versions()
            .iter()
            .find(|p| p.id == to)
            .is_some_and(|p| p.negotiated == Some(ver));
        if ok {
            return;
        }
        assert!(t.elapsed() < secs(20), "{what}: v{ver}");
        if nudged.elapsed() >= ms(400) {
            nudge_links(c);
            nudged = Instant::now();
        }
        std::thread::sleep(ms(20));
    }
}

#[test]
fn a_cluster_rolls_forward_one_node_at_a_time() {
    const _: () = assert!(
        WIRE_VERSION_MAX > WIRE_VERSION_MIN,
        "this test needs a version to upgrade to"
    );
    let old_net = TcpTransportConfig {
        connect_backoff: ms(20),
        capability_ttl: ms(300),
        wire_min_version: WIRE_VERSION_MIN,
        wire_max_version: WIRE_VERSION_MIN,
        ..Default::default()
    };
    let cfgs = (1..=3).map(|id| node_cfg(id, vec![1, 2, 3])).collect();
    let nets = (0..3).map(|_| old_net.clone()).collect();
    let mut c = Cluster::start_with("roll", cfgs, nets, true);
    let leader = c.wait_leader("initial");
    c.put(leader, "all old", "1").unwrap();
    wait_all_links(&c, WIRE_VERSION_MIN, "all old");

    // Roll forward one node at a time; the cluster keeps committing.
    let new_net = TcpTransportConfig {
        wire_max_version: WIRE_VERSION_MAX,
        ..old_net.clone()
    };
    for id in 1..=3 {
        c.stop(id - 1);
        c.set_net(id - 1, new_net.clone());
        c.restart(id - 1);
        let leader = c.wait_leader(&format!("after upgrading node {id}"));
        c.put(leader, "commit during rollout", "1").unwrap();
        for i in 0..3 {
            assert!(
                c.handle(i).error().is_none(),
                "node {} halted: {:?}",
                i + 1,
                c.handle(i).error()
            );
        }
    }
    wait_all_links(&c, WIRE_VERSION_MAX, "after the rollout");

    // Roll node 2 back: its links fall back, but 1 <-> 3 stays on the new version.
    c.stop(1);
    c.set_net(1, old_net.clone());
    c.restart(1);
    let leader = c.wait_leader("after rolling node 2 back");
    c.put(leader, "commit", "1").unwrap();
    wait_links_to(
        &c,
        2,
        WIRE_VERSION_MIN,
        "links to the rolled-back node did not fall back",
    );
    // The 1 <-> 3 link must stay on the new version after the rollback.
    wait_link(
        &c,
        1,
        3,
        WIRE_VERSION_MAX,
        "1 <-> 3 must stay on the new version after the rollback",
    );
    for i in 0..3 {
        assert!(
            c.handle(i).error().is_none(),
            "node {} halted: {:?}",
            i + 1,
            c.handle(i).error()
        );
    }
}
