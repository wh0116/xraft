//! The client-facing request path over real TCP: propose, batch, linearizable
//! read, leader redirect, pipelining and the bounds. Everything here goes
//! through a socket — no in-process handle is used to drive the assertions.
#![forbid(unsafe_code)]

use std::collections::HashMap;
use std::io::Write;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use xraft_core::{CommandId, Config, Error, MemLogStore, StateMachine, Transport};
use xraft_kv::{KvOp, KvStateMachine};
use xraft_runtime::frontend::{Conn, Frontend, FrontendConfig, Mux, ReadFn, Response};
use xraft_runtime::{Server, ServerConfig};
use xraft_transport::{BoundTransport, TcpTransportConfig};

struct TempDir(PathBuf);

impl TempDir {
    fn new(tag: &str) -> Self {
        let base = std::env::var("XRAFT_TEST_DIR")
            .map(PathBuf::from)
            .unwrap_or_else(|_| std::env::temp_dir());
        let p = base.join(format!("xraft-frontend-{tag}-{}", std::process::id()));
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

/// The host's read resolver: the runtime stays state-machine agnostic, so the
/// node decides what a key means.
fn kv_read() -> ReadFn {
    Arc::new(|sm: &dyn StateMachine, key: &[u8]| {
        let kv = sm
            .as_any()
            .downcast_ref::<KvStateMachine>()
            .ok_or_else(|| Error::InvalidConfig("not a kv group".into()))?;
        let k =
            std::str::from_utf8(key).map_err(|_| Error::InvalidConfig("key is not utf8".into()))?;
        Ok(kv.get(k).map(|v| v.into_bytes()))
    })
}

struct Rack {
    servers: Vec<Arc<Server>>,
    frontends: Vec<Frontend>,
    _dir: TempDir,
}

impl Rack {
    fn start(n: u64, groups: u64, tag: &str, tune: impl Fn(&mut FrontendConfig)) -> Self {
        let dir = TempDir::new(tag);
        let net = TcpTransportConfig {
            connect_backoff: Duration::from_millis(20),
            ..Default::default()
        };
        let mut bound = Vec::new();
        let mut addrs = Vec::new();
        for i in 0..n {
            let b =
                BoundTransport::bind(i + 1, "127.0.0.1:0".parse().unwrap(), net.clone()).unwrap();
            addrs.push(b.local_addr());
            bound.push(b);
        }
        let mut servers = Vec::new();
        for i in 0..n {
            let id = i + 1;
            let peers: Vec<(u64, SocketAddr)> = addrs
                .iter()
                .enumerate()
                .map(|(j, a)| (j as u64 + 1, *a))
                .filter(|(j, _)| *j != id)
                .collect();
            let b = bound.remove(0);
            let factory: xraft_runtime::TransportFactory =
                Box::new(move |sink| Ok(b.start(peers, sink)? as Arc<dyn Transport>));
            let cfg = ServerConfig {
                workers: 2,
                fsync_threads: 2,
                tick: Duration::from_millis(25),
                proposal_timeout: Duration::from_secs(5),
                ..Default::default()
            };
            let server = Arc::new(Server::start(cfg, factory).unwrap());
            for g in 0..groups {
                server
                    .open_group(
                        g,
                        Config::new(id, (1..=n).collect())
                            .with_election_tick(20)
                            .with_heartbeat_tick(5),
                        KvStateMachine::new(),
                        Box::new(MemLogStore::new()),
                        None,
                    )
                    .unwrap();
            }
            servers.push(server);
        }
        let frontends = servers
            .iter()
            .map(|s| {
                let mut cfg = FrontendConfig {
                    read: kv_read(),
                    io_timeout: Duration::from_secs(5),
                    ..Default::default()
                };
                tune(&mut cfg);
                Frontend::start(cfg, s.clone()).unwrap()
            })
            .collect();
        Rack {
            servers,
            frontends,
            _dir: dir,
        }
    }

    fn addr(&self, node: u64) -> SocketAddr {
        self.frontends[(node - 1) as usize].local_addr()
    }

    fn dial(&self, node: u64) -> Conn {
        Conn::connect(self.addr(node), Duration::from_secs(5)).unwrap()
    }

    fn dial_mux(&self, node: u64) -> Mux {
        Mux::connect(self.addr(node), Duration::from_secs(5)).unwrap()
    }

    /// The one node leading `g`, once its no-op has applied.
    fn leader(&self, g: u64) -> u64 {
        let t = Instant::now();
        loop {
            let ls: Vec<u64> = (1..=self.servers.len() as u64)
                .filter(|n| {
                    let h = self.servers[(*n - 1) as usize].group(g).expect("open");
                    h.is_leader() && h.metrics().apply_batches > 0
                })
                .collect();
            if ls.len() == 1 {
                return ls[0];
            }
            assert!(t.elapsed() < Duration::from_secs(30), "no leader for {g}");
            std::thread::sleep(Duration::from_millis(20));
        }
    }

    fn put(&self, node: u64, g: u64, k: &str, v: &str) -> Response {
        let mut c = self.dial(node);
        c.propose(g, &[KvOp::put(k, v)]);
        c.recv().unwrap()
    }

    fn get(&self, node: u64, g: u64, k: &str) -> Response {
        let mut c = self.dial(node);
        c.read(g, k.as_bytes(), false);
        c.recv().unwrap()
    }
}

fn value(r: Response) -> Option<String> {
    match r {
        Response::Value(_, _, v) => v.map(|b| String::from_utf8(b).unwrap()),
        other => panic!("expected a value, got {other:?}"),
    }
}

/// A write proposed over a socket commits, and a linearizable read on a
/// *different* node's socket sees it.
#[test]
fn writes_and_reads_cross_the_process_boundary() {
    let r = Rack::start(3, 1, "roundtrip", |_| {});
    let leader = r.leader(0);
    let ok = match r.put(leader, 0, "k", "v") {
        Response::Committed(_, ok) => ok,
        other => panic!("expected a commit, got {other:?}"),
    };
    assert!(ok.last_index >= ok.first_index);
    for n in 1..=3 {
        assert_eq!(value(r.get(n, 0, "k")).as_deref(), Some("v"), "node {n}");
    }
    assert_eq!(value(r.get(leader, 0, "absent")), None);
}

/// A batch is one append and one answer: the indices span exactly the batch.
#[test]
fn a_batch_is_one_round_trip() {
    let r = Rack::start(3, 1, "batch", |_| {});
    let leader = r.leader(0);
    let batch: Vec<Vec<u8>> = (0..100).map(|i| KvOp::put(format!("k{i}"), "v")).collect();
    let mut c = r.dial(leader);
    c.propose(0, &batch);
    match c.recv().unwrap() {
        Response::Committed(_, ok) => assert_eq!(ok.last_index - ok.first_index, 99),
        other => panic!("expected a commit, got {other:?}"),
    }
    assert_eq!(value(r.get(leader, 0, "k99")).as_deref(), Some("v"));
}

/// A follower answers with the leader hint, so the client redirects without a
/// discovery round trip.
#[test]
fn a_follower_redirects_with_a_leader_hint() {
    let r = Rack::start(3, 1, "redirect", |_| {});
    let leader = r.leader(0);
    let follower = (1..=3).find(|n| *n != leader).unwrap();
    match r.put(follower, 0, "k", "v") {
        Response::Failed(_, Error::NotLeader { leader_hint }) => {
            assert_eq!(leader_hint, Some(leader));
        }
        other => panic!("expected a redirect, got {other:?}"),
    }
    // Following the hint works.
    assert!(matches!(
        r.put(leader, 0, "k", "v"),
        Response::Committed(..)
    ));
}

/// The point of the whole module: one connection keeps many requests in flight,
/// so a group's offered load is not capped at one batch.
#[test]
fn one_connection_carries_a_deep_pipeline() {
    const N: usize = 256;
    let r = Rack::start(3, 1, "pipeline", |_| {});
    let leader = r.leader(0);
    let mut c = r.dial(leader);
    let mut ids = Vec::new();
    for i in 0..N {
        ids.push(c.propose(0, &[KvOp::put(format!("k{i}"), "v")]));
    }
    c.flush().unwrap();
    let mut seen = Vec::new();
    for _ in 0..N {
        match c.recv().unwrap() {
            Response::Committed(id, _) => seen.push(id),
            other => panic!("expected a commit, got {other:?}"),
        }
    }
    seen.sort_unstable();
    ids.sort_unstable();
    assert_eq!(
        seen, ids,
        "every in-flight request was answered exactly once"
    );
    assert_eq!(value(r.get(leader, 0, "k255")).as_deref(), Some("v"));
}

/// Reads and writes interleave on one connection, and a stale read is served
/// without a read index. The write is awaited first: a read issued *alongside*
/// it observes an earlier read index and legitimately misses it.
#[test]
fn reads_and_writes_share_one_connection() {
    let r = Rack::start(3, 1, "mixed", |_| {});
    let leader = r.leader(0);
    let mut c = r.dial(leader);
    c.propose(0, &[KvOp::put("k", "v")]);
    assert!(matches!(c.recv().unwrap(), Response::Committed(..)));
    c.read(0, b"k", false);
    c.read(0, b"k", true);
    c.ping();
    let mut values = 0;
    let mut pongs = 0;
    for _ in 0..3 {
        match c.recv().unwrap() {
            Response::Value(_, _, v) => {
                assert_eq!(v.as_deref(), Some(&b"v"[..]));
                values += 1;
            }
            Response::Pong(_) => pongs += 1,
            other => panic!("unexpected {other:?}"),
        }
    }
    assert_eq!((values, pongs), (2, 1));
}

/// Past the in-flight cap the endpoint sheds load immediately instead of
/// blocking its reader on consensus.
#[test]
fn the_inflight_cap_sheds_load() {
    let r = Rack::start(3, 1, "cap", |c| c.max_inflight = 4);
    let leader = r.leader(0);
    let mut c = r.dial(leader);
    for i in 0..64 {
        c.propose(0, &[KvOp::put(format!("k{i}"), "v")]);
    }
    c.flush().unwrap();
    let mut overloaded = 0;
    for _ in 0..64 {
        if matches!(c.recv().unwrap(), Response::Failed(_, Error::Overloaded)) {
            overloaded += 1;
        }
    }
    assert!(overloaded > 0, "the cap must shed, not queue");
}

/// A group this node does not host is refused, not silently accepted.
#[test]
fn an_unhosted_group_is_refused() {
    let r = Rack::start(3, 1, "unhosted", |_| {});
    let leader = r.leader(0);
    assert!(matches!(
        r.put(leader, 7, "k", "v"),
        Response::Failed(_, Error::NotStarted)
    ));
}

/// Without a resolver the endpoint refuses reads rather than pretend to serve
/// them — the runtime assumes no state-machine type.
#[test]
fn the_default_resolver_refuses_reads() {
    let dir = TempDir::new("noresolver");
    let b = BoundTransport::bind(
        1,
        "127.0.0.1:0".parse().unwrap(),
        TcpTransportConfig::default(),
    )
    .unwrap();
    let factory: xraft_runtime::TransportFactory =
        Box::new(move |sink| Ok(b.start(vec![], sink)? as Arc<dyn Transport>));
    let server = Arc::new(
        Server::start(
            ServerConfig {
                workers: 1,
                fsync_threads: 1,
                tick: Duration::from_millis(25),
                ..Default::default()
            },
            factory,
        )
        .unwrap(),
    );
    server
        .open_group(
            0,
            Config::new(1, vec![1]).with_election_tick(20),
            KvStateMachine::new(),
            Box::new(MemLogStore::new()),
            None,
        )
        .unwrap();
    let f = Frontend::start(FrontendConfig::default(), server.clone()).unwrap();
    // A read needs a leader; a freshly opened single node must elect itself.
    let t = Instant::now();
    while !server.group(0).unwrap().is_leader() {
        assert!(t.elapsed() < Duration::from_secs(30), "no leader");
        std::thread::sleep(Duration::from_millis(20));
    }
    let mut c = Conn::connect(f.local_addr(), Duration::from_secs(5)).unwrap();
    c.read(0, b"k", false);
    assert!(matches!(
        c.recv().unwrap(),
        Response::Failed(_, Error::InvalidConfig(_))
    ));
    drop(f);
    drop(server);
    drop(dir);
}

/// A malformed frame desynchronises the stream, so the connection is dropped
/// rather than parsed further.
#[test]
fn a_malformed_frame_drops_the_connection() {
    let r = Rack::start(3, 1, "garbage", |_| {});
    let leader = r.leader(0);
    let mut raw = std::net::TcpStream::connect(r.addr(leader)).unwrap();
    raw.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    // A well-formed length and version, a corrupt CRC.
    let mut f = vec![0u8; 8];
    f[0..4].copy_from_slice(&3u32.to_le_bytes());
    f[4..8].copy_from_slice(&0u32.to_le_bytes());
    f.push(1);
    f.push(1);
    f.push(0);
    raw.write_all(&f).unwrap();
    let mut byte = [0u8; 1];
    let t = Instant::now();
    loop {
        match std::io::Read::read(&mut raw, &mut byte) {
            Ok(0) => break,
            Ok(_) => {}
            Err(e)
                if e.kind() == std::io::ErrorKind::WouldBlock
                    || e.kind() == std::io::ErrorKind::TimedOut => {}
            Err(_) => break,
        }
        assert!(
            t.elapsed() < Duration::from_secs(10),
            "connection stayed up"
        );
    }
}

/// An oversized frame is refused before it is buffered.
#[test]
fn an_oversized_frame_is_refused() {
    let r = Rack::start(3, 1, "oversize", |c| c.max_request_bytes = 1024);
    let leader = r.leader(0);
    let mut c = r.dial(leader);
    let big = vec![b'x'; 4096];
    c.propose(0, &[big]);
    assert!(c.recv().is_err(), "the connection must be dropped");
}

/// The endpoint holds a `Weak`, so dropping the server ends it rather than
/// keeping the process alive.
#[test]
fn the_endpoint_does_not_outlive_its_server() {
    let r = Rack::start(3, 1, "weak", |_| {});
    let addr = r.addr(1);
    let servers = r.servers.clone();
    drop(r);
    drop(servers);
    let t = Instant::now();
    while t.elapsed() < Duration::from_secs(10) {
        if std::net::TcpStream::connect_timeout(&addr, Duration::from_millis(200)).is_err() {
            return;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    panic!("the endpoint kept accepting after its server was gone");
}

// ---------------------------------------------------------------------------
// Mux: one connection, many groups (§36)
// ---------------------------------------------------------------------------

/// One multiplexed connection serves several groups interleaved: groups led by
/// the same node share one connection, each answer matches its own request,
/// and a read through the same connection observes a write made through it.
#[test]
fn mux_one_connection_serves_many_groups() {
    let r = Rack::start(3, 4, "mux-multi", |_| {});
    let leaders: Vec<u64> = (0..4).map(|g| r.leader(g)).collect();
    // The pool pattern: one mux per node, every group it leads rides on it.
    let mut pool: HashMap<u64, Mux> = HashMap::new();
    let mut outs = Vec::new();
    for (g, n) in leaders.iter().enumerate() {
        let m = pool.entry(*n).or_insert_with(|| r.dial_mux(*n));
        for i in 0..8 {
            outs.push(
                m.propose(g as u64, &[KvOp::put(format!("g{g}-k{i}"), "v")])
                    .unwrap(),
            );
        }
    }
    let mut committed = 0;
    for o in outs {
        match o.recv_timeout(Duration::from_secs(5)).unwrap() {
            Response::Committed(..) => committed += 1,
            other => panic!("expected a commit, got {other:?}"),
        }
    }
    assert_eq!(
        committed, 32,
        "all interleaved groups answered exactly once"
    );
    // A read through the group's own connection sees a write made through it.
    for (g, n) in leaders.iter().enumerate() {
        let m = pool.get_mut(n).unwrap();
        let v = match m
            .read(g as u64, format!("g{g}-k0").as_bytes(), false)
            .unwrap()
            .recv_timeout(Duration::from_secs(5))
            .unwrap()
        {
            Response::Value(_, _, v) => v.map(|b| String::from_utf8(b).unwrap()),
            other => panic!("expected a value, got {other:?}"),
        };
        assert_eq!(v.as_deref(), Some("v"), "group {g}");
    }
}

/// A deep window across two groups: whether the groups share one connection
/// (same leader node) or ride two, every request is answered exactly once,
/// in any order.
#[test]
fn mux_carries_a_cross_group_window() {
    const N: usize = 64;
    let r = Rack::start(3, 2, "mux-window", |_| {});
    let l0 = r.leader(0);
    let l1 = r.leader(1);
    let m0 = r.dial_mux(l0);
    let m1 = (l0 != l1).then(|| r.dial_mux(l1));
    let mut outs: Vec<(usize, _)> = Vec::new();
    for i in 0..N {
        let g = i % 2;
        let out = match (g, m1.as_ref()) {
            (0, _) | (_, None) => m0
                .propose(g as u64, &[KvOp::put(format!("k{i}"), "v")])
                .map(|o| (0, o)),
            (_, Some(m)) => m
                .propose(1, &[KvOp::put(format!("k{i}"), "v")])
                .map(|o| (1, o)),
        };
        outs.push(out.unwrap());
    }
    let mut seen = Vec::new();
    for (conn, o) in outs {
        match o.recv_timeout(Duration::from_secs(5)).unwrap() {
            // Id spaces are per connection, so uniqueness is (conn, id).
            Response::Committed(id, _) => seen.push((conn, id)),
            other => panic!("expected a commit, got {other:?}"),
        }
    }
    seen.sort_unstable();
    seen.dedup();
    assert_eq!(seen.len(), N, "every request answered exactly once");
}

/// A dead connection fails every waiter promptly — a caller blocked on a
/// request that will never be answered must not wait out its full timeout.
#[test]
fn mux_death_fails_every_waiter() {
    let r = Rack::start(3, 1, "mux-death", |_| {});
    let leader = r.leader(0);
    let m = r.dial_mux(leader);
    // Enough requests to keep the connection busy past the shutdown.
    let mut outs = Vec::new();
    for i in 0..4 {
        outs.push(m.propose(0, &[KvOp::put(format!("k{i}"), "v")]).unwrap());
    }
    r.frontends[(leader - 1) as usize].shutdown();
    let t = Instant::now();
    for o in outs {
        // Ok is legal if the answer made it out first; the invariant is that
        // no waiter hangs past the connection's death.
        let _ = o.recv_timeout(Duration::from_secs(3)).unwrap_or_else(|e| {
            assert_eq!(e.kind(), std::io::ErrorKind::UnexpectedEof, "eof on death");
            Response::Pong(0)
        });
    }
    assert!(
        t.elapsed() < Duration::from_secs(3),
        "waiters resolved without hanging"
    );
}

// ---------------------------------------------------------------------------
// Forwarding (§39): a follower relays to the leader's frontend
// ---------------------------------------------------------------------------

/// A rack whose frontends know each other's addresses and forward. Frontend
/// ports are fixed (not 0) so the peer map can be built before they start.
struct FwdRack {
    servers: Vec<Arc<Server>>,
    frontends: Vec<Frontend>,
    _dir: TempDir,
}

impl FwdRack {
    fn start(
        groups: u64,
        base_port: u16,
        forward: bool,
        tune: impl Fn(&mut FrontendConfig),
    ) -> Self {
        let dir = TempDir::new("fwd");
        let net = TcpTransportConfig {
            connect_backoff: Duration::from_millis(20),
            ..Default::default()
        };
        let mut bound = Vec::new();
        let mut addrs = Vec::new();
        for i in 0..3 {
            let b =
                BoundTransport::bind(i + 1, "127.0.0.1:0".parse().unwrap(), net.clone()).unwrap();
            addrs.push(b.local_addr());
            bound.push(b);
        }
        let fe: Vec<SocketAddr> = (0..3)
            .map(|i| {
                format!("127.0.0.1:{}", base_port + i as u16)
                    .parse()
                    .unwrap()
            })
            .collect();
        let peer_map: HashMap<u64, SocketAddr> =
            (1..=3).map(|id| (id, fe[(id - 1) as usize])).collect();
        let mut servers = Vec::new();
        for i in 0..3 {
            let id = i + 1;
            let peers: Vec<(u64, SocketAddr)> = addrs
                .iter()
                .enumerate()
                .map(|(j, a)| (j as u64 + 1, *a))
                .filter(|(j, _)| *j != id)
                .collect();
            let b = bound.remove(0);
            let factory: xraft_runtime::TransportFactory =
                Box::new(move |sink| Ok(b.start(peers, sink)? as Arc<dyn Transport>));
            let cfg = ServerConfig {
                workers: 2,
                fsync_threads: 2,
                tick: Duration::from_millis(25),
                proposal_timeout: Duration::from_secs(5),
                ..Default::default()
            };
            let server = Arc::new(Server::start(cfg, factory).unwrap());
            for g in 0..groups {
                server
                    .open_group(
                        g,
                        Config::new(id, (1..=3).collect())
                            .with_election_tick(20)
                            .with_heartbeat_tick(5),
                        KvStateMachine::new(),
                        Box::new(MemLogStore::new()),
                        None,
                    )
                    .unwrap();
            }
            servers.push(server);
        }
        let frontends = servers
            .iter()
            .enumerate()
            .map(|(i, s)| {
                let mut cfg = FrontendConfig {
                    listen: fe[i],
                    read: kv_read(),
                    io_timeout: Duration::from_secs(5),
                    forward,
                    peer_frontends: peer_map.clone(),
                    ..Default::default()
                };
                tune(&mut cfg);
                Frontend::start(cfg, s.clone()).unwrap()
            })
            .collect();
        FwdRack {
            servers,
            frontends,
            _dir: dir,
        }
    }

    fn leader(&self, g: u64) -> u64 {
        let t = Instant::now();
        loop {
            let ls: Vec<u64> = (1..=3)
                .filter(|n| {
                    let h = self.servers[(*n - 1) as usize].group(g).expect("open");
                    h.is_leader() && h.metrics().apply_batches > 0
                })
                .collect();
            if ls.len() == 1 {
                return ls[0];
            }
            assert!(t.elapsed() < Duration::from_secs(30), "no leader for {g}");
            std::thread::sleep(Duration::from_millis(20));
        }
    }

    fn dial(&self, node: u64) -> Conn {
        Conn::connect(
            self.frontends[(node - 1) as usize].local_addr(),
            Duration::from_secs(5),
        )
        .unwrap()
    }
}

/// A client connected to a FOLLOWER commits transparently: the follower
/// forwards to the leader and relays the answer, so the client sees `Committed`
/// rather than `NotLeader` — no redirect round trip.
#[test]
fn forwarding_serves_a_follower_transparently() {
    let r = FwdRack::start(2, 19411, true, |_| {});
    let leader = r.leader(0);
    let follower = (1..=3).find(|n| *n != leader).unwrap();
    let mut c = r.dial(follower);
    c.propose(0, &[KvOp::put("k", "v")]);
    assert!(
        matches!(c.recv().unwrap(), Response::Committed(..)),
        "a follower must forward, not redirect"
    );
    // A read through the same follower observes the forwarded write.
    c.read(0, b"k", false);
    match c.recv().unwrap() {
        Response::Value(_, _, v) => assert_eq!(v.as_deref(), Some(&b"v"[..])),
        other => panic!("expected a value, got {other:?}"),
    }
    // The leader itself still serves directly (zero forwarding overhead).
    let mut l = r.dial(leader);
    l.propose(0, &[KvOp::put("k2", "v2")]);
    assert!(matches!(l.recv().unwrap(), Response::Committed(..)));
}

/// With forwarding disabled the follower answers `NotLeader` as before — the
/// feature is opt-in and the legacy redirect path is unchanged.
#[test]
fn forwarding_disabled_keeps_the_redirect_path() {
    let r = FwdRack::start(1, 19421, false, |_| {});
    let leader = r.leader(0);
    let follower = (1..=3).find(|n| *n != leader).unwrap();
    let mut c = r.dial(follower);
    c.propose(0, &[KvOp::put("k", "v")]);
    assert!(matches!(
        c.recv().unwrap(),
        Response::Failed(_, Error::NotLeader { .. })
    ));
}

// ---------------------------------------------------------------------------
// Exactly-once sessions over the frontend (§46)
// ---------------------------------------------------------------------------

/// A retry of the same `(client, seq)` with a *different* payload is answered
/// `duplicate` and never executes: the original value stands.
#[test]
fn session_retry_executes_once() {
    let r = Rack::start(3, 1, "session-once", |_| {});
    let leader = r.leader(0);
    let id = CommandId { client: 7, seq: 1 };
    let mut c = r.dial(leader);
    c.propose_session(0, &[(id, KvOp::put("k", "v1"))]);
    assert!(matches!(c.recv().unwrap(), Response::Committed(_, ok) if !ok.duplicate));
    c.propose_session(0, &[(id, KvOp::put("k", "v2"))]);
    assert!(
        matches!(c.recv().unwrap(), Response::Committed(_, ok) if ok.duplicate),
        "a retry of the same id must be a duplicate"
    );
    assert_eq!(value(r.get(leader, 0, "k")).as_deref(), Some("v1"));
}

/// A session batch is one round trip; retrying it re-executes nothing (each
/// command is deduplicated at apply), so the original values stand.
#[test]
fn session_batch_executes_once() {
    let r = Rack::start(3, 1, "session-batch", |_| {});
    let leader = r.leader(0);
    let cmds: Vec<(CommandId, Vec<u8>)> = (0..16)
        .map(|i| {
            (
                CommandId {
                    client: 9,
                    seq: i + 1,
                },
                KvOp::put(format!("k{i}"), "a"),
            )
        })
        .collect();
    let mut c = r.dial(leader);
    c.propose_session(0, &cmds);
    match c.recv().unwrap() {
        Response::Committed(_, ok) => {
            assert!(!ok.duplicate);
            assert_eq!(ok.last_index - ok.first_index, 15, "one batch, one round");
        }
        other => panic!("expected a commit, got {other:?}"),
    }
    let retry: Vec<(CommandId, Vec<u8>)> = cmds
        .iter()
        .map(|(id, _)| (*id, KvOp::put("x", "b")))
        .collect();
    c.propose_session(0, &retry);
    assert!(matches!(c.recv().unwrap(), Response::Committed(..)));
    assert_eq!(value(r.get(leader, 0, "k0")).as_deref(), Some("a"));
    assert_eq!(value(r.get(leader, 0, "k15")).as_deref(), Some("a"));
}

/// The session belongs to the group, not the connection: a brand-new connection
/// retrying the same id is still a duplicate.
#[test]
fn session_is_per_group_not_per_connection() {
    let r = Rack::start(3, 1, "session-conn", |_| {});
    let leader = r.leader(0);
    let id = CommandId { client: 11, seq: 1 };
    let mut c1 = r.dial(leader);
    c1.propose_session(0, &[(id, KvOp::put("k", "v"))]);
    assert!(matches!(c1.recv().unwrap(), Response::Committed(_, ok) if !ok.duplicate));
    let mut c2 = r.dial(leader);
    c2.propose_session(0, &[(id, KvOp::put("k", "other"))]);
    assert!(matches!(c2.recv().unwrap(), Response::Committed(_, ok) if ok.duplicate));
    assert_eq!(value(r.get(leader, 0, "k")).as_deref(), Some("v"));
}

/// A follower forwards a session propose to the leader, which deduplicates a
/// retry forwarded the same way — the session id survives the hop.
#[test]
fn session_forwarding_deduplicates_at_the_leader() {
    let r = FwdRack::start(1, 19441, true, |_| {});
    let leader = r.leader(0);
    let follower = (1..=3).find(|n| *n != leader).unwrap();
    let id = CommandId { client: 13, seq: 1 };
    let mut c = r.dial(follower);
    c.propose_session(0, &[(id, KvOp::put("k", "v"))]);
    assert!(
        matches!(c.recv().unwrap(), Response::Committed(_, ok) if !ok.duplicate),
        "a follower must forward a session propose, not redirect"
    );
    c.propose_session(0, &[(id, KvOp::put("k", "v2"))]);
    assert!(matches!(c.recv().unwrap(), Response::Committed(_, ok) if ok.duplicate));
    let mut l = r.dial(leader);
    l.read(0, b"k", false);
    match l.recv().unwrap() {
        Response::Value(_, _, v) => assert_eq!(v.as_deref(), Some(&b"v"[..])),
        other => panic!("expected a value, got {other:?}"),
    }
}

/// The multiplexed client carries sessions too: a retry on the same mux is a
/// duplicate.
#[test]
fn mux_session_retry_is_a_duplicate() {
    let r = Rack::start(3, 1, "session-mux", |_| {});
    let leader = r.leader(0);
    let m = r.dial_mux(leader);
    let id = CommandId { client: 17, seq: 1 };
    let o = m.propose_session(0, &[(id, KvOp::put("k", "v"))]).unwrap();
    assert!(matches!(
        o.recv_timeout(Duration::from_secs(5)).unwrap(),
        Response::Committed(_, ok) if !ok.duplicate
    ));
    let o2 = m.propose_session(0, &[(id, KvOp::put("k", "x"))]).unwrap();
    assert!(matches!(
        o2.recv_timeout(Duration::from_secs(5)).unwrap(),
        Response::Committed(_, ok) if ok.duplicate
    ));
}

// ---------------------------------------------------------------------------
// TLS (`tls` feature): the same request path inside an mTLS tunnel
// ---------------------------------------------------------------------------

#[cfg(feature = "tls")]
mod tls_frontend {
    use super::*;
    use xraft_runtime::tls::TlsConfig;

    const CA: &str = include_str!("../../xraft-transport/tests/fixtures/ca.pem");
    const CERT: &str = include_str!("../../xraft-transport/tests/fixtures/cert.pem");
    const KEY: &str = include_str!("../../xraft-transport/tests/fixtures/key.pem");

    fn cfg() -> TlsConfig {
        TlsConfig {
            cert_pem: CERT.as_bytes().to_vec(),
            key_pem: KEY.as_bytes().to_vec(),
            ca_pem: CA.as_bytes().to_vec(),
            client_auth: true,
            server_name: "localhost".into(),
        }
    }

    fn dial_tls(r: &Rack, node: u64) -> Conn {
        Conn::connect_tls(r.addr(node), Duration::from_secs(5), &cfg()).unwrap()
    }

    /// A deep pipeline and a cross-node linearizable read inside an mTLS
    /// tunnel: every request answered exactly once, every reader sees the write.
    #[test]
    fn conn_tls_roundtrip_and_pipeline() {
        let r = Rack::start(3, 1, "tls-conn", |c| c.tls = Some(cfg()));
        let leader = r.leader(0);
        let mut c = dial_tls(&r, leader);
        let mut ids = Vec::new();
        for i in 0..64 {
            ids.push(c.propose(0, &[KvOp::put(format!("k{i}"), "v")]));
        }
        c.flush().unwrap();
        let mut seen = Vec::new();
        for _ in 0..64 {
            match c.recv().unwrap() {
                Response::Committed(id, _) => seen.push(id),
                other => panic!("expected a commit, got {other:?}"),
            }
        }
        seen.sort_unstable();
        ids.sort_unstable();
        assert_eq!(seen, ids, "every pipelined request answered once over TLS");
        for n in 1..=3 {
            let mut c = dial_tls(&r, n);
            c.read(0, b"k63", false);
            match c.recv().unwrap() {
                Response::Value(_, _, v) => assert_eq!(v.as_deref(), Some(&b"v"[..])),
                other => panic!("expected a value, got {other:?}"),
            }
        }
    }

    /// One multiplexed TLS connection serves several groups interleaved, each
    /// answer matched to its own request.
    #[test]
    fn mux_tls_multi_group() {
        let r = Rack::start(3, 2, "tls-mux", |c| c.tls = Some(cfg()));
        let l0 = r.leader(0);
        let l1 = r.leader(1);
        let m0 = Mux::connect_tls(r.addr(l0), Duration::from_secs(5), &cfg()).unwrap();
        let m1 = (l0 != l1)
            .then(|| Mux::connect_tls(r.addr(l1), Duration::from_secs(5), &cfg()).unwrap());
        let mut outs = Vec::new();
        for i in 0..64 {
            let g = i % 2;
            let o = match (g, m1.as_ref()) {
                (0, _) | (_, None) => m0.propose(g as u64, &[KvOp::put(format!("k{i}"), "v")]),
                (_, Some(m)) => m.propose(1, &[KvOp::put(format!("k{i}"), "v")]),
            };
            outs.push(o.unwrap());
        }
        let mut committed = 0;
        for o in outs {
            match o.recv_timeout(Duration::from_secs(5)).unwrap() {
                Response::Committed(..) => committed += 1,
                other => panic!("expected a commit, got {other:?}"),
            }
        }
        assert_eq!(committed, 64, "every interleaved group answered over TLS");
    }

    /// A follower forwards to the leader over a pooled TLS mux, so a client on
    /// the follower's tunnel commits transparently — no redirect round trip.
    #[test]
    fn forwarding_over_tls() {
        let r = FwdRack::start(2, 19431, true, |c| c.tls = Some(cfg()));
        let leader = r.leader(0);
        let follower = (1..=3).find(|n| *n != leader).unwrap();
        let mut c = Conn::connect_tls(
            r.frontends[(follower - 1) as usize].local_addr(),
            Duration::from_secs(5),
            &cfg(),
        )
        .unwrap();
        c.propose(0, &[KvOp::put("k", "v")]);
        assert!(
            matches!(c.recv().unwrap(), Response::Committed(..)),
            "a follower must forward over TLS, not redirect"
        );
        c.read(0, b"k", false);
        match c.recv().unwrap() {
            Response::Value(_, _, v) => assert_eq!(v.as_deref(), Some(&b"v"[..])),
            other => panic!("expected a value, got {other:?}"),
        }
    }
}
