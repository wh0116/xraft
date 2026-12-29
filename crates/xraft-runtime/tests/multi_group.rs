//! Many Raft groups in one process over real TCP: the shared-worker runtime
//! under the transport's group multiplexing. Every group is a full raft group
//! with its own log, membership and leader; together they share threads,
//! connections and fsync rounds.
#![forbid(unsafe_code)]

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use xraft_core::{Config, Error, Transport};
use xraft_kv::{KvOp, KvStateMachine};
use xraft_runtime::{GroupHandle, Proposal, ProposalOk, Server, ServerConfig};
use xraft_testkit::{check_linearizable, OpRecord};
use xraft_transport::{BoundTransport, TcpTransport, TcpTransportConfig};
use xraft_wal::{SharedDomain, SharedOptions, Wal, WalOptions};

struct TempDir(PathBuf);

impl TempDir {
    fn new(tag: &str) -> Self {
        let base = std::env::var("XRAFT_TEST_DIR")
            .map(PathBuf::from)
            .unwrap_or_else(|_| std::env::temp_dir());
        let p = base.join(format!(
            "xraft-multi-{tag}-{}-{:?}",
            std::process::id(),
            std::thread::current().id()
        ));
        let _ = std::fs::remove_dir_all(&p);
        std::fs::create_dir_all(&p).unwrap();
        TempDir(p)
    }
    /// Decision J: one WAL directory per group per node.
    fn group_dir(&self, node: u64, group: u64) -> PathBuf {
        self.0
            .join(format!("node-{node}"))
            .join(format!("group-{group}"))
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn wal_for(dir: &Path) -> Box<dyn xraft_core::LogStore> {
    std::fs::create_dir_all(dir).unwrap();
    // One small, non-preallocated log per group: a preallocated segment
    // claims its whole size on disk, which hundreds of groups cannot afford.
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

/// Peer transport config. Under the `tls` feature replication runs inside an
/// mTLS tunnel (the transport's static test certificate), same as the soak.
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

struct Rack {
    n: u64,
    workers: usize,
    snapshot_entries: u64,
    tune: Option<Box<dyn Fn(Config) -> Config>>,
    servers: Vec<Option<Server>>,
    transports: Vec<Option<Arc<TcpTransport>>>,
    addrs: Vec<SocketAddr>,
    dir: TempDir,
    /// One durability domain per node instead of one WAL per group: every
    /// group of the node is a view of one log, so one fsync covers them all.
    shared: bool,
    domains: Vec<Mutex<Option<SharedDomain>>>,
}

impl Rack {
    fn start(n: u64, workers: usize, snapshot_entries: u64, tag: &str) -> Self {
        Self::start_tuned(n, workers, snapshot_entries, tag, None)
    }

    /// Like `start`, with a raft config tweak applied to every group.
    fn start_tuned(
        n: u64,
        workers: usize,
        snapshot_entries: u64,
        tag: &str,
        tune: Option<Box<dyn Fn(Config) -> Config>>,
    ) -> Self {
        let dir = TempDir::new(tag);
        let net_cfg = net_cfg();
        let mut bound = Vec::new();
        let mut addrs = Vec::new();
        for i in 0..n {
            let b = BoundTransport::bind(i + 1, "127.0.0.1:0".parse().unwrap(), net_cfg.clone())
                .unwrap();
            addrs.push(b.local_addr());
            bound.push(b);
        }
        let mut r = Rack {
            n,
            workers,
            snapshot_entries,
            tune,
            servers: (0..n).map(|_| None).collect(),
            transports: (0..n).map(|_| None).collect(),
            addrs,
            dir,
            shared: false,
            domains: (0..n).map(|_| Mutex::new(None)).collect(),
        };
        for i in 0..n {
            let b = bound.remove(0);
            r.start_server(i, b);
        }
        r
    }

    /// Host every group of a node in one shared log instead of its own WAL.
    fn with_shared_domain(mut self) -> Self {
        self.shared = true;
        self
    }

    fn server_cfg(&self) -> ServerConfig {
        ServerConfig {
            workers: self.workers,
            fsync_threads: 2,
            tick: Duration::from_millis(25),
            tick_spread: 4,
            snapshot_entries: self.snapshot_entries,
            proposal_timeout: Duration::from_secs(5),
            ..Default::default()
        }
    }

    fn start_server(&mut self, i: u64, bound: BoundTransport) {
        assert!(self.servers[i as usize].is_none());
        let id = i + 1;
        let peers: Vec<u64> = (1..=self.n).filter(|v| *v != id).collect();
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
        let server = Server::start(self.server_cfg(), factory).unwrap();
        self.transports[i as usize] = slot.lock().unwrap().clone();
        self.servers[i as usize] = Some(server);
    }

    fn restart(&mut self, i: u64) {
        let idx = (i - 1) as usize;
        assert!(self.servers[idx].is_none(), "node {i} still running");
        let b = BoundTransport::bind(i, self.addrs[idx], net_cfg())
            .expect("rebind on the same port after shutdown");
        self.start_server(i - 1, b);
    }

    fn stop(&mut self, i: u64, crash: bool) {
        let idx = (i - 1) as usize;
        if let Some(s) = self.servers[idx].take() {
            if crash {
                s.crash();
            } else {
                s.shutdown().unwrap();
            }
        }
        self.transports[idx] = None;
        // Close the node's log too, so a restart really replays it from disk.
        *self.domains[idx].lock().unwrap() = None;
    }

    /// Open group `g` on every live node with the cluster's nodes as voters.
    /// One WAL directory per (node, group).
    fn open_group(&self, g: u64) {
        for i in 0..self.n {
            if let Some(s) = self.servers[i as usize].as_ref() {
                self.open_group_on(i + 1, g, s);
            }
        }
    }

    fn open_group_on(&self, id: u64, g: u64, s: &Server) {
        let raft = Config::new(id, (1..=self.n).collect())
            .with_election_tick(20)
            .with_heartbeat_tick(5);
        let raft = match self.tune.as_ref() {
            Some(tune) => tune(raft),
            None => raft,
        };
        let store: Box<dyn xraft_core::LogStore> = if self.shared {
            let mut slot = self.domains[(id - 1) as usize].lock().unwrap();
            let dom = slot.get_or_insert_with(|| {
                SharedDomain::open_with(
                    self.dir.0.join(format!("node-{id}")),
                    SharedOptions {
                        segment_size: 4 * 1024 * 1024,
                        preallocate: false,
                    },
                )
                .unwrap()
            });
            Box::new(dom.group(g))
        } else {
            wal_for(&self.dir.group_dir(id, g))
        };
        s.open_group(g, raft, KvStateMachine::new(), store, None)
            .unwrap();
    }

    fn server(&self, node: u64) -> &Server {
        self.servers[(node - 1) as usize]
            .as_ref()
            .expect("server running")
    }

    fn handle(&self, node: u64, g: u64) -> GroupHandle {
        self.server(node).group(g).expect("group open")
    }

    /// Wait until exactly one live node is leader of group `g` and its no-op
    /// has committed (so the first proposal does not race the election).
    fn wait_leader(&self, g: u64, what: &str) -> u64 {
        let t = Instant::now();
        loop {
            let leaders: Vec<u64> = (1..=self.n)
                .filter(|i| self.servers[(*i - 1) as usize].is_some())
                .filter(|i| self.handle(*i, g).is_leader())
                .collect();
            if leaders.len() == 1 {
                let l = leaders[0];
                if self.handle(l, g).metrics().apply_batches > 0 {
                    return l;
                }
            }
            assert!(
                t.elapsed() < Duration::from_secs(30),
                "no leader for group {g}: {what}"
            );
            std::thread::sleep(Duration::from_millis(20));
        }
    }

    fn put(&self, node: u64, g: u64, key: &str, value: &str) -> xraft_core::Result<ProposalOk> {
        self.handle(node, g)
            .propose(KvOp::put(key, value))?
            .wait_timeout(Duration::from_secs(20))
    }

    fn get_local(&self, node: u64, g: u64, key: &str) -> Option<String> {
        let key = key.to_owned();
        self.handle(node, g)
            .read_local_as(move |sm: &KvStateMachine| sm.get(&key))
            .ok()?
            .wait_timeout(Duration::from_secs(5))
            .flatten()
    }

    fn wait_local_has(&self, node: u64, g: u64, key: &str, value: &str, what: &str) {
        let t = Instant::now();
        loop {
            if self.get_local(node, g, key).as_deref() == Some(value) {
                return;
            }
            assert!(
                t.elapsed() < Duration::from_secs(30),
                "node {node} group {g} never got {key}={value}: {what}"
            );
            std::thread::sleep(Duration::from_millis(20));
        }
    }
}

/// Every group elects, replicates and serves linearizable reads on its own,
/// over the connections the groups share, with two workers and two fsync
/// threads carrying all of them.
#[test]
fn many_groups_replicate_independently_and_stay_linearizable() {
    const G: u64 = 8;
    let r = Rack::start(3, 2, 0, "independent");
    for g in 0..G {
        r.open_group(g);
    }
    let mut leaders = Vec::new();
    for g in 0..G {
        leaders.push(r.wait_leader(g, "election"));
    }
    let t = Instant::now();
    for g in 0..G {
        let leader = leaders[g as usize];
        let mut history = Vec::new();
        for i in 0..10u64 {
            let (k, v) = (format!("k{i}"), format!("v{i}"));
            let start = t.elapsed().as_micros() as u64;
            let p = r.put(leader, g, &k, &v).expect("commit");
            history.push(OpRecord::Write {
                key: k.clone(),
                value: v.clone(),
                index: p.last_index,
                start,
                end: t.elapsed().as_micros() as u64,
            });
        }
        for i in [0u64, 4, 9] {
            let k = format!("k{i}");
            let v = format!("v{i}");
            let start = t.elapsed().as_micros() as u64;
            let (got, read_index) = r
                .handle(leader, g)
                .read_as({
                    let k = k.clone();
                    move |sm: &KvStateMachine| sm.get(&k)
                })
                .unwrap()
                .wait()
                .unwrap();
            history.push(OpRecord::Read {
                key: k,
                value: got.clone(),
                read_index,
                start,
                end: t.elapsed().as_micros() as u64,
            });
            assert_eq!(got.as_deref(), Some(v.as_str()));
        }
        check_linearizable(&history).unwrap_or_else(|e| panic!("group {g}: {e}"));
        // Every replica of the group converges, and each group counted its
        // own proposals: nothing leaked between groups.
        for n in 1..=3 {
            r.wait_local_has(n, g, "k9", "v9", "replication");
            let m = r.handle(n, g).metrics();
            if n == leader {
                assert_eq!(m.proposal_committed, 10, "group {g} node {n}");
            }
            assert!(m.fsyncs > 0, "group {g} node {n} fsynced its own log");
            assert!(r.handle(n, g).error().is_none());
        }
        assert_eq!(r.get_local(leader, g, "k0").as_deref(), Some("v0"));
    }
    // Leaders of independent groups need not all sit on one node; with eight
    // groups and three nodes the chance that one node wins every election is
    // (1/3)^7 — but the test only records it, it does not depend on it.
    let distinct = {
        let mut l = leaders.clone();
        l.sort_unstable();
        l.dedup();
        l.len()
    };
    eprintln!("groups {G} elected leaders on {distinct} distinct nodes: {leaders:?}");
    for n in 1..=3 {
        let m = r.server(n).metrics();
        assert_eq!(m.groups_open, G);
        assert_eq!(m.groups_halted, 0);
        assert_eq!(m.unknown_group_dropped, 0);
    }
}

/// A state machine that fails on an undecodable command halts exactly the
/// group that executed it, on every replica; the other groups on the same
/// workers keep committing.
#[test]
fn group_fault_is_isolated_to_that_group() {
    let r = Rack::start(3, 2, 0, "isolated");
    for g in 0..4 {
        r.open_group(g);
    }
    let leaders: Vec<u64> = (0..4).map(|g| r.wait_leader(g, "election")).collect();
    for g in 0..4 {
        r.put(leaders[g as usize], g, "before", "yes").unwrap();
    }
    // KvStateMachine rejects an undecodable entry: the applier fails, the
    // worker unloads the group, and the proposer learns the state machine error.
    let bad = r
        .handle(leaders[2], 2)
        .propose(vec![9])
        .expect("queued on the leader");
    let err = bad.wait_timeout(Duration::from_secs(10)).unwrap_err();
    assert!(matches!(err, Error::StateMachine(_)), "{err}");
    // The leader halted the moment it applied the entry; a replica halts once
    // it applies it too. A replica that never received the entry (the quorum
    // did not need it) stays a healthy follower of a group with no live
    // quorum — the single-group `Node` behaves the same — and that is exactly
    // the isolation we want: nothing else on the node is affected.
    let mut halted = 0;
    for n in 1..=3 {
        let t = Instant::now();
        while r.handle(n, 2).running() && t.elapsed() < Duration::from_secs(3) {
            std::thread::sleep(Duration::from_millis(10));
        }
        let h = r.handle(n, 2);
        if h.running() {
            assert!(h.error().is_none());
        } else {
            halted += 1;
            assert!(matches!(h.error(), Some(Error::StateMachine(_))));
            assert!(matches!(
                h.propose(KvOp::put("x", "y")),
                Err(Error::StateMachine(_))
            ));
        }
    }
    assert!(halted >= 1, "the leader at least must halt");
    let halted_per_node: Vec<u64> = (1..=3)
        .map(|n| u64::from(!r.handle(n, 2).running()))
        .collect();
    // The other three groups are unaffected on every node — including the
    // ones whose group 2 just halted under them.
    for g in [0u64, 1, 3] {
        let leader = leaders[g as usize];
        for n in 1..=3 {
            assert!(r.handle(n, g).running(), "group {g} node {n}");
            assert!(r.handle(n, g).error().is_none(), "group {g} node {n}");
        }
        r.put(leader, g, "after", "yes")
            .unwrap_or_else(|e| panic!("group {g}: {e}"));
        for n in 1..=3 {
            r.wait_local_has(n, g, "after", "yes", "survivors still replicate");
        }
    }
    for n in 1..=3 {
        assert_eq!(
            r.server(n).metrics().groups_halted,
            halted_per_node[(n - 1) as usize],
            "node {n}"
        );
    }
}

/// Groups can be opened while the server is running and under load; a group
/// opened later joins a cluster whose connections are already carrying the
/// traffic of the earlier groups.
#[test]
fn groups_open_while_the_server_is_running() {
    let r = Rack::start(3, 2, 0, "open-later");
    for g in 0..2 {
        r.open_group(g);
    }
    let l0 = r.wait_leader(0, "first groups");
    r.put(l0, 0, "a", "1").unwrap();
    // Open three more groups while group 0 keeps taking writes.
    let writer = {
        let h = r.handle(l0, 0);
        std::thread::spawn(move || {
            for i in 0..200u64 {
                h.propose(KvOp::put(format!("w{i}"), "x"))
                    .and_then(|p| p.wait_timeout(Duration::from_secs(20)))
                    .expect("background write");
            }
        })
    };
    for g in 2..5 {
        r.open_group(g);
    }
    for g in 2..5 {
        let leader = r.wait_leader(g, "late group");
        r.put(leader, g, "late", "yes").unwrap();
        for n in 1..=3 {
            r.wait_local_has(n, g, "late", "yes", "late group replicates");
        }
    }
    writer.join().unwrap();
    assert_eq!(r.get_local(l0, 0, "w199").as_deref(), Some("x"));
    // Opening a group twice is refused and leaves the first one intact.
    let dup = r.server(1).open_group(
        0,
        Config::new(1, vec![1, 2, 3]),
        KvStateMachine::new(),
        wal_for(&r.dir.group_dir(1, 0)),
        None,
    );
    assert!(matches!(dup, Err(Error::InvalidConfig(_))), "{dup:?}");
    assert_eq!(r.get_local(1, 0, "a").as_deref(), Some("1"));
    assert_eq!(r.server(1).groups(), vec![0, 1, 2, 3, 4]);
}

/// A crash loses only what was not fsynced; on restart every group is
/// re-opened on its own WAL directory and catches up with the others.
#[test]
fn restart_recovers_every_group_from_its_own_wal_and_catches_up() {
    let mut r = Rack::start(3, 2, 100, "restart");
    for g in 0..4 {
        r.open_group(g);
    }
    let leaders: Vec<u64> = (0..4).map(|g| r.wait_leader(g, "election")).collect();
    for g in 0..4 {
        for i in 0..30 {
            r.put(leaders[g as usize], g, &format!("k{i}"), &format!("v{i}"))
                .unwrap();
        }
        r.wait_local_has(2, g, "k29", "v29", "node 2 has everything before the crash");
    }
    r.stop(2, true);
    for g in 0..4 {
        // Groups node 2 led elect a new leader among the survivors.
        let leader = r.wait_leader(g, "after the crash");
        r.put(leader, g, "while-down", "yes").unwrap();
    }
    r.restart(2);
    for g in 0..4 {
        r.open_group_on(2, g, r.server(2));
        let h = r.handle(2, g);
        // Committed before the crash: recovered from the WAL (or a snapshot)
        // by the replay on the apply thread.
        r.wait_local_has(2, g, "k29", "v29", "recovered from the WAL");
        r.wait_local_has(2, g, "while-down", "yes", "catch-up");
        assert!(h.error().is_none());
    }
    assert_eq!(r.server(2).metrics().groups_open, 4);
}

/// Fast Mode on several groups at once: a fast proposal on any member of a
/// group completes once its quorum accepted, and a later linearizable read
/// on another node sees it.
#[test]
fn fast_mode_works_per_group() {
    let r = Rack::start_tuned(3, 2, 0, "fast", Some(Box::new(|c| c.with_fast_mode(true))));
    for g in 0..3 {
        r.open_group(g);
    }
    for g in 0..3 {
        r.wait_leader(g, "election");
    }
    // Followers accept fast proposals too: node g+1 proposes to group g.
    for g in 0..3 {
        let proposer = g + 1;
        for i in 0..20u64 {
            r.handle(proposer, g)
                .propose_fast(7, g * 100 + i, KvOp::put(format!("f{i}"), "fast"))
                .unwrap()
                .wait_timeout(Duration::from_secs(10))
                .unwrap_or_else(|e| panic!("group {g}: {e}"));
        }
        let reader = if proposer == 3 { 1 } else { proposer + 1 };
        let t = Instant::now();
        loop {
            let (got, _) = r
                .handle(reader, g)
                .read_as({
                    let k = "f19".to_string();
                    move |sm: &KvStateMachine| sm.get(&k)
                })
                .unwrap()
                .wait()
                .unwrap();
            if got.as_deref() == Some("fast") {
                break;
            }
            assert!(
                t.elapsed() < Duration::from_secs(10),
                "group {g} fast write not visible"
            );
            std::thread::sleep(Duration::from_millis(20));
        }
        let m = r.handle(proposer, g).metrics();
        assert_eq!(m.fast_committed, 20);
    }
}

/// Closing one group stops it alone: its handle goes dead, its log is flushed,
/// and it can be re-opened on the same directory with its data intact.
#[test]
fn close_group_stops_only_that_group_and_reopen_keeps_data() {
    let r = Rack::start(1, 1, 0, "close");
    for g in 0..3 {
        r.open_group(g);
        r.wait_leader(g, "election");
        r.put(1, g, "k", "v").unwrap();
    }
    let closed = r.handle(1, 1);
    r.server(1).close_group(1).unwrap();
    assert!(!closed.running());
    assert!(matches!(
        closed.propose(KvOp::put("x", "y")),
        Err(Error::NotStarted)
    ));
    assert_eq!(r.server(1).groups(), vec![0, 2]);
    for g in [0u64, 2] {
        r.put(1, g, "still", "yes").unwrap();
        assert!(r.handle(1, g).running());
    }
    assert_eq!(r.server(1).metrics().groups_closed, 1);
    // Re-open on the same directory: the WAL replays into a fresh machine on
    // the apply thread, so a local read may briefly precede the replay (a
    // linearizable read waits for it); poll like any restarted replica.
    r.open_group_on(1, 1, r.server(1));
    r.wait_local_has(1, 1, "k", "v", "re-opened group replays its log");
    r.put(1, 1, "again", "yes").unwrap();
    assert_eq!(r.get_local(1, 1, "again").as_deref(), Some("yes"));
    // Closing an unknown group is an error; closing twice is not a crash.
    assert_eq!(r.server(1).close_group(1), Ok(()));
    assert_eq!(r.server(1).close_group(1), Err(Error::NotStarted));
}

/// A thousand-group host must still stop promptly: every group's log is
/// flushed on shutdown, in parallel across workers, without a hang.
#[test]
fn shutdown_with_many_groups_does_not_hang() {
    const G: u64 = 256;
    let mut r = Rack::start(1, 4, 0, "many");
    let t = Instant::now();
    for g in 0..G {
        r.open_group(g);
    }
    eprintln!("opened {G} groups in {:?}", t.elapsed());
    for g in 0..G {
        r.wait_leader(g, "election");
    }
    // One write per group: every leader is this node.
    let mut waiters: Vec<Proposal> = Vec::new();
    for g in 0..G {
        waiters.push(r.handle(1, g).propose(KvOp::put("k", "v")).unwrap());
    }
    for (g, p) in waiters.into_iter().enumerate() {
        p.wait_timeout(Duration::from_secs(30))
            .unwrap_or_else(|e| panic!("group {g}: {e}"));
    }
    // Let a few hundred heartbeats of every group flow through the (idle)
    // timer path first.
    std::thread::sleep(Duration::from_millis(300));
    let t = Instant::now();
    r.stop(1, false);
    let took = t.elapsed();
    eprintln!("shutdown of {G} groups took {took:?}");
    assert!(
        took < Duration::from_secs(30),
        "shutdown must not hang: {took:?}"
    );
    // Everything was flushed: re-opening recovers every write.
    r.restart(1);
    for g in 0..G {
        r.open_group_on(1, g, r.server(1));
    }
    for g in [0u64, G / 2, G - 1] {
        r.wait_local_has(1, g, "k", "v", "flushed before shutdown");
    }
}

/// Many groups on a three-node cluster over real connections: the groups'
/// heartbeats multiplex on one connection per peer, leaders land on several
/// nodes, and a node that crashes and comes back recovers every group.
#[test]
fn three_nodes_sixty_four_groups_over_shared_connections() {
    const G: u64 = 64;
    let mut r = Rack::start(3, 2, 0, "sixty-four");
    for g in 0..G {
        r.open_group(g);
    }
    let mut leaders = Vec::new();
    for g in 0..G {
        leaders.push(r.wait_leader(g, "election"));
    }
    let distinct = {
        let mut l = leaders.clone();
        l.sort_unstable();
        l.dedup();
        l.len()
    };
    eprintln!("{G} groups elected leaders on {distinct} distinct nodes");
    // Seeds are mixed per group, so elections resolve independently: with 64
    // groups the chance that one node leads none is about 3·(2/3)^64.
    assert_eq!(
        distinct, 3,
        "leaders should spread over the cluster: {leaders:?}"
    );
    for g in 0..G {
        r.put(leaders[g as usize], g, "k", "v").unwrap();
    }
    for n in 1..=3 {
        for g in (0..G).step_by(8) {
            r.wait_local_has(n, g, "k", "v", "replication");
        }
        assert_eq!(r.server(n).metrics().groups_open, G);
        assert_eq!(r.server(n).metrics().groups_halted, 0);
    }
    let victim = (1..=3).find(|n| *n != leaders[0]).unwrap();
    r.stop(victim, true);
    r.restart(victim);
    for g in 0..G {
        r.open_group_on(victim, g, r.server(victim));
    }
    for g in (0..G).step_by(8) {
        r.wait_local_has(victim, g, "k", "v", "recovered");
    }
    // Writes still commit after the restart, on groups the returned node leads.
    for g in 0..G {
        let leader = r.wait_leader(g, "post-restart");
        r.put(leader, g, "after", "yes").unwrap();
    }
    for n in 1..=3 {
        for g in (0..G).step_by(16) {
            r.wait_local_has(n, g, "after", "yes", "post-restart replication");
        }
    }
}

/// A controller reads the configuration through the handle. It must be there
/// from the first turn: a cluster that never changes membership still has one.
#[test]
fn a_group_publishes_its_membership_without_a_conf_change() {
    let r = Rack::start(3, 2, 0, "membership");
    r.open_group(1);
    let leader = r.wait_leader(1, "election");
    let m = r
        .handle(leader, 1)
        .membership()
        .expect("the leader publishes its configuration");
    assert_eq!(m.all_voters(), vec![1, 2, 3]);
    let t = Instant::now();
    while (1..=3).any(|n| r.handle(n, 1).membership().is_none()) {
        assert!(
            t.elapsed() < Duration::from_secs(10),
            "every replica publishes its configuration"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
}

/// The balancer moves leadership by *load*, not by group count: three groups
/// under continuous writes and three idle ones end up with one busy group per
/// node, every group keeps exactly one leader, and writes keep committing
/// throughout.
#[test]
fn the_balancer_spreads_the_busy_groups_over_the_rack() {
    use std::sync::atomic::{AtomicBool, Ordering};
    use xraft_runtime::balance::{rebalance, BalanceOptions};

    let r = Rack::start(3, 2, 0, "balance");
    for g in 1..=6u64 {
        r.open_group(g);
    }
    for g in 1..=6u64 {
        r.wait_leader(g, "election");
    }
    let handles = |r: &Rack| -> Vec<Vec<GroupHandle>> {
        (1..=3)
            .map(|n| (1..=6u64).map(|g| r.handle(n, g)).collect())
            .collect()
    };
    let busy = [1u64, 2, 3];
    let leader_of = |g: u64| -> Option<u64> { (1..=3).find(|n| r.handle(*n, g).is_leader()) };
    // Pile the busy groups onto one node, so there is something to balance.
    // A loaded host can elect someone else mid-transfer: keep asking.
    for g in busy {
        let t = Instant::now();
        while !r.handle(1, g).is_leader() {
            if let Some(l) = leader_of(g) {
                if l != 1 {
                    let _ = r.handle(l, g).transfer_leader(1);
                }
            }
            assert!(
                t.elapsed() < Duration::from_secs(30),
                "group {g} never moved to node 1"
            );
            std::thread::sleep(Duration::from_millis(20));
        }
    }
    let stop = Arc::new(AtomicBool::new(false));
    let mut writers = Vec::new();
    for g in busy {
        let hs = handles(&r);
        let stop = stop.clone();
        writers.push(std::thread::spawn(move || {
            let mut seq = 0u64;
            while !stop.load(Ordering::Relaxed) {
                // Follow the leader: a transfer moves it under our feet.
                let leader = (0..3).find(|i| hs[*i][(g - 1) as usize].is_leader());
                let Some(i) = leader else {
                    std::thread::sleep(Duration::from_millis(2));
                    continue;
                };
                let key = format!("k{seq}");
                seq += 1;
                if hs[i][(g - 1) as usize]
                    .propose(KvOp::put(&key, "v"))
                    .and_then(|p| p.wait_timeout(Duration::from_secs(2)))
                    .is_err()
                {
                    std::thread::sleep(Duration::from_millis(2));
                }
            }
            seq
        }));
    }
    std::thread::sleep(Duration::from_millis(200));
    let opts = BalanceOptions {
        sample: Duration::from_millis(400),
        concurrent: 2,
        max_moves: 8,
        settle: Duration::from_secs(3),
    };
    let even = || {
        let mut ls: Vec<u64> = busy.iter().filter_map(|g| leader_of(*g)).collect();
        ls.sort_unstable();
        ls.dedup();
        ls.len() == busy.len()
    };
    // One call plans from one sampling window, and on a loaded host a single
    // writer can dominate that window: the plan is then partial. Running the
    // controller loop — plan again from the placement the last call produced —
    // is how the balancer is meant to be driven.
    let mut report = rebalance(&handles(&r), &opts);
    let mut moves = report.moves.len();
    let mut refused = report.refused;
    let balancing = Instant::now();
    while !even() && balancing.elapsed() < Duration::from_secs(20) {
        let again = rebalance(&handles(&r), &opts);
        moves += again.moves.len();
        refused += again.refused;
        report.after = again.after;
    }
    std::thread::sleep(Duration::from_millis(100));
    stop.store(true, Ordering::Relaxed);
    let written: u64 = writers.into_iter().map(|w| w.join().unwrap()).sum();
    eprintln!(
        "balancer: {moves} moves, {refused} refused, {written} writes; before {:?} after {:?}",
        report.before, report.after
    );
    assert!(written > 0, "the writers made progress");
    assert!(moves >= 2, "three busy groups on one node need two moves");
    let busy_leaders: Vec<u64> = busy
        .iter()
        .map(|g| leader_of(*g).unwrap_or_else(|| panic!("group {g} has no leader")))
        .collect();
    let mut distinct = busy_leaders.clone();
    distinct.sort_unstable();
    distinct.dedup();
    assert_eq!(
        distinct.len(),
        3,
        "one busy group per node: {busy_leaders:?}"
    );
    // Every group still has exactly one leader and takes writes.
    for g in 1..=6u64 {
        let leaders: Vec<u64> = (1..=3).filter(|n| r.handle(*n, g).is_leader()).collect();
        assert_eq!(leaders.len(), 1, "group {g}: {leaders:?}");
        r.put(leaders[0], g, "after", "yes").unwrap();
    }
    for n in 1..=3 {
        assert_eq!(r.server(n).metrics().groups_halted, 0);
    }
}

/// Every group of a node writes one log: under concurrent load their batches
/// coalesce into fewer fsyncs than there are groups to report to, the groups
/// stay independent, and a node that crashes replays all of them from that one
/// log — snapshots included.
#[test]
fn one_log_per_node_carries_every_group_through_a_restart() {
    const G: u64 = 8;
    let mut r = Rack::start(3, 2, 40, "shared-domain").with_shared_domain();
    for g in 0..G {
        r.open_group(g);
    }
    let leaders: Vec<u64> = (0..G).map(|g| r.wait_leader(g, "election")).collect();
    let reports_and_runs = |r: &Rack| -> (u64, u64) {
        let reports: u64 = (1..=3)
            .map(|n| (0..G).map(|g| r.handle(n, g).metrics().fsyncs).sum::<u64>())
            .sum();
        let runs: u64 = (1..=3)
            .map(|n| {
                let m = r.server(n).metrics();
                m.sync_jobs - m.sync_coalesced
            })
            .sum();
        (reports, runs)
    };
    // Concurrent load on every group at once is what puts several groups'
    // batches in one drain. Retry a few rounds: merging is a scheduling event,
    // but under sustained concurrent load it must happen.
    let mut merged = false;
    for round in 0..5 {
        let writers: Vec<_> = (0..G)
            .map(|g| {
                let hs: Vec<GroupHandle> = (1..=3).map(|n| r.handle(n, g)).collect();
                std::thread::spawn(move || {
                    for i in 0..30u64 {
                        let k = format!("g{g}-r{round}-k{i}");
                        let deadline = Instant::now() + Duration::from_secs(30);
                        loop {
                            // Follow the leader: under load it moves, and a
                            // proposal refused or dropped is retried.
                            let done = hs.iter().find(|h| h.is_leader()).and_then(|h| {
                                h.propose(KvOp::put(&k, &k))
                                    .and_then(|p| p.wait_timeout(Duration::from_secs(5)))
                                    .ok()
                            });
                            if done.is_some() {
                                break;
                            }
                            assert!(Instant::now() < deadline, "group {g}: {k} never committed");
                            std::thread::sleep(Duration::from_millis(5));
                        }
                    }
                })
            })
            .collect();
        for w in writers {
            w.join().unwrap();
        }
        let (reports, runs) = reports_and_runs(&r);
        // One fsync reports to every group it covered, so more reports than
        // runs is exactly the signature of cross-group merging.
        if reports > runs {
            eprintln!("shared domain: {reports} durability reports over {runs} fsyncs");
            merged = true;
            break;
        }
    }
    assert!(merged, "a shared domain must merge groups into one fsync");
    // Independent logs inside one file: a group holds its own keys and none of
    // its neighbour's.
    for g in 0..G {
        let mine = format!("g{g}-r0-k29");
        let theirs = format!("g{}-r0-k29", (g + 1) % G);
        for n in 1..=3 {
            r.wait_local_has(n, g, &mine, &mine, "replication");
            assert_eq!(r.get_local(n, g, &theirs), None, "group {g} on node {n}");
            assert!(r.handle(n, g).error().is_none());
        }
    }
    for n in 1..=3 {
        assert_eq!(r.server(n).metrics().groups_open, G);
        assert_eq!(r.server(n).metrics().groups_halted, 0);
    }
    // Crash a node: its one log holds every group's tail, and the snapshots the
    // load triggered are per group.
    let victim = (1..=3).find(|n| *n != leaders[0]).unwrap();
    r.stop(victim, true);
    for g in 0..G {
        let leader = r.wait_leader(g, "after the crash");
        r.put(leader, g, "while-down", "yes").unwrap();
    }
    r.restart(victim);
    for g in 0..G {
        r.open_group_on(victim, g, r.server(victim));
        let mine = format!("g{g}-r0-k29");
        r.wait_local_has(victim, g, &mine, &mine, "replayed from the shared log");
        let t = Instant::now();
        while r.get_local(victim, g, "while-down").as_deref() != Some("yes") {
            let h = r.handle(victim, g);
            if let Some(e) = h.error() {
                panic!("group {g} halted after the restart: {e}");
            }
            assert!(
                t.elapsed() < Duration::from_secs(30),
                "group {g} never caught up: running={} leader={:?} victim={:?} leader_view={:?}",
                h.running(),
                h.leader_id(),
                (
                    h.metrics().apply_ops,
                    h.metrics().elections_started,
                    h.metrics().leadership_lost,
                    h.metrics().inbound_rejected,
                    h.metrics().snapshots,
                ),
                (1..=3)
                    .map(|n| {
                        let l = r.handle(n, g);
                        (
                            n,
                            l.is_leader(),
                            l.replication_lag(),
                            l.metrics().outbound_entries,
                        )
                    })
                    .collect::<Vec<_>>(),
            );
            std::thread::sleep(Duration::from_millis(20));
        }
    }
    assert_eq!(r.server(victim).metrics().groups_open, G);
}
