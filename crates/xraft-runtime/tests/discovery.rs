//! Service discovery (§47): the frontend resolves peer frontend addresses from
//! the meta member directory instead of static `--peer-frontends` config.
#![forbid(unsafe_code)]

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use xraft_core::{Config, Error, MemLogStore, StateMachine, Transport};
use xraft_kv::{KvOp, KvStateMachine};
use xraft_runtime::admin::{Admin, AdminConfig};
use xraft_runtime::controller;
use xraft_runtime::frontend::{Conn, Frontend, FrontendConfig, ReadFn, Response};
use xraft_runtime::meta::{frontend_discovery, MemberEntry, MetaOp, MetaRouter, MetaTable};
use xraft_runtime::{Server, ServerConfig};
use xraft_transport::{BoundTransport, TcpTransportConfig};

/// The reserved metadata group hosting the member directory.
const META: u64 = 100;

struct TempDir(PathBuf);

impl TempDir {
    fn new(tag: &str) -> Self {
        let base = std::env::var("XRAFT_TEST_DIR")
            .map(PathBuf::from)
            .unwrap_or_else(|_| std::env::temp_dir());
        let p = base.join(format!("xraft-discovery-{tag}-{}", std::process::id()));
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
    routers: Vec<Arc<MetaRouter>>,
    _dir: TempDir,
}

impl Rack {
    fn start(tag: &str) -> Self {
        let dir = TempDir::new(tag);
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
                tick: Duration::from_millis(10),
                proposal_timeout: Duration::from_secs(5),
                ..Default::default()
            };
            let server = Arc::new(Server::start(cfg, factory).unwrap());
            let raft = || {
                Config::new(id, (1..=3).collect())
                    .with_election_tick(20)
                    .with_heartbeat_tick(5)
            };
            server
                .open_group(
                    0,
                    raft(),
                    KvStateMachine::new(),
                    Box::new(MemLogStore::new()),
                    None,
                )
                .unwrap();
            server
                .open_group(
                    META,
                    raft(),
                    MetaTable::new(),
                    Box::new(MemLogStore::new()),
                    None,
                )
                .unwrap();
            servers.push(server);
        }
        let routers: Vec<Arc<MetaRouter>> = servers
            .iter()
            .map(|s| Arc::new(MetaRouter::new(s.group(META).unwrap()).unwrap()))
            .collect();
        // Frontend ports are ephemeral; discovery learns the real addresses from
        // the directory, so no static port map is needed.
        let frontends: Vec<Frontend> = servers
            .iter()
            .enumerate()
            .map(|(i, s)| {
                let cfg = FrontendConfig {
                    read: kv_read(),
                    io_timeout: Duration::from_secs(5),
                    forward: true,
                    discover: Some(Arc::new(frontend_discovery(
                        routers[i].clone(),
                        Duration::from_millis(200),
                    ))),
                    ..Default::default()
                };
                Frontend::start(cfg, s.clone()).unwrap()
            })
            .collect();
        Rack {
            servers,
            frontends,
            routers,
            _dir: dir,
        }
    }

    fn addr(&self, node: u64) -> SocketAddr {
        self.frontends[(node - 1) as usize].local_addr()
    }

    fn wait_meta_leader(&self) -> u64 {
        let t = Instant::now();
        loop {
            if let Some(n) = (1..=3).find(|n| {
                self.servers[(*n - 1) as usize]
                    .group(META)
                    .unwrap()
                    .is_leader()
            }) {
                return n;
            }
            assert!(t.elapsed() < Duration::from_secs(20), "no meta leader");
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    fn wait_kv_leader(&self, g: u64) -> u64 {
        let t = Instant::now();
        loop {
            let ls: Vec<u64> = (1..=3)
                .filter(|n| {
                    let h = self.servers[(*n - 1) as usize].group(g).unwrap();
                    h.is_leader() && h.metrics().apply_batches > 0
                })
                .collect();
            if ls.len() == 1 {
                return ls[0];
            }
            assert!(t.elapsed() < Duration::from_secs(20), "no kv leader");
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    /// Register every node's real frontend address into the member directory.
    fn register_all(&self) {
        let leader = self.wait_meta_leader();
        let router = &self.routers[(leader - 1) as usize];
        for n in 1..=3u64 {
            let op = MetaOp::PutMember {
                id: n,
                entry: MemberEntry {
                    peer: "127.0.0.1:0".into(),
                    admin: "127.0.0.1:0".into(),
                    frontend: self.addr(n).to_string(),
                },
            };
            router
                .propose(op)
                .unwrap()
                .wait_timeout(Duration::from_secs(5))
                .unwrap();
        }
        // Let every node's router cache see the registrations.
        for r in &self.routers {
            r.refresh().unwrap();
        }
    }
}

fn value(r: Response) -> Option<String> {
    match r {
        Response::Value(_, _, v) => v.map(|b| String::from_utf8(b).unwrap()),
        other => panic!("expected a value, got {other:?}"),
    }
}

/// A client on a FOLLOWER commits transparently: the follower resolves the
/// leader's frontend from the member directory (no static peer config) and
/// forwards.
#[test]
fn forwarding_resolves_peers_from_the_directory() {
    let r = Rack::start("disc-fwd");
    r.register_all();
    let leader = r.wait_kv_leader(0);
    let follower = (1..=3).find(|n| *n != leader).unwrap();
    let mut c = Conn::connect(r.addr(follower), Duration::from_secs(5)).unwrap();
    c.propose(0, &[KvOp::put("k", "v")]);
    assert!(
        matches!(c.recv().unwrap(), Response::Committed(..)),
        "a follower must forward via discovered peer frontend"
    );
    c.read(0, b"k", false);
    assert_eq!(value(c.recv().unwrap()).as_deref(), Some("v"));
}

/// With no directory entries and no static map, discovery returns nothing and
/// the follower answers `NotLeader` (the legacy redirect) rather than hanging.
#[test]
fn unregistered_peers_fall_back_to_redirect() {
    let r = Rack::start("disc-empty");
    let leader = r.wait_kv_leader(0);
    let follower = (1..=3).find(|n| *n != leader).unwrap();
    let mut c = Conn::connect(r.addr(follower), Duration::from_secs(5)).unwrap();
    c.propose(0, &[KvOp::put("k", "v")]);
    assert!(matches!(
        c.recv().unwrap(),
        Response::Failed(_, Error::NotLeader { .. })
    ));
}

/// The discovery closure reflects the current directory: a corrected frontend
/// address is resolved after a refresh (member re-registration / move).
#[test]
fn discovery_reflects_directory_updates() {
    let r = Rack::start("disc-update");
    let leader = r.wait_meta_leader();
    let router = &r.routers[(leader - 1) as usize];
    let target = (1..=3).find(|n| *n != leader).unwrap();
    // Register a wrong address first.
    router
        .propose(MetaOp::PutMember {
            id: target,
            entry: MemberEntry {
                peer: "127.0.0.1:0".into(),
                admin: "127.0.0.1:0".into(),
                frontend: "127.0.0.1:1".into(),
            },
        })
        .unwrap()
        .wait_timeout(Duration::from_secs(5))
        .unwrap();
    let discover = frontend_discovery(router.clone(), Duration::ZERO);
    assert_eq!(discover(target), Some("127.0.0.1:1".parse().unwrap()));
    // Correct it: discovery resolves the new address after refresh.
    router
        .propose(MetaOp::PutMember {
            id: target,
            entry: MemberEntry {
                peer: "127.0.0.1:0".into(),
                admin: "127.0.0.1:0".into(),
                frontend: r.addr(target).to_string(),
            },
        })
        .unwrap()
        .wait_timeout(Duration::from_secs(5))
        .unwrap();
    assert_eq!(discover(target), Some(r.addr(target)));
}

/// `POST /member` registers a node's addresses into the local meta group; an
/// admin without a meta group refuses with 404.
#[test]
fn member_registration_via_admin_post() {
    let dir = TempDir::new("admin-member");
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
                tick: Duration::from_millis(10),
                ..Default::default()
            },
            factory,
        )
        .unwrap(),
    );
    server
        .open_group(
            META,
            Config::new(1, vec![1]).with_election_tick(20),
            MetaTable::new(),
            Box::new(MemLogStore::new()),
            None,
        )
        .unwrap();
    let admin = Admin::start(
        AdminConfig {
            node: 1,
            meta_group: Some(META),
            ..Default::default()
        },
        server.clone(),
    )
    .unwrap();
    let t = Instant::now();
    while !server.group(META).unwrap().is_leader() {
        assert!(t.elapsed() < Duration::from_secs(20), "no meta leader");
        std::thread::sleep(Duration::from_millis(10));
    }
    let path = "/member?id=7&peer=127.0.0.1:9001&admin=127.0.0.1:9101&frontend=127.0.0.1:9201";
    let (code, body) =
        controller::request(admin.local_addr(), "POST", path, Duration::from_secs(5)).unwrap();
    assert_eq!(code, 200, "{body}");
    let router = MetaRouter::new(server.group(META).unwrap()).unwrap();
    router.refresh().unwrap();
    assert_eq!(router.member(7).unwrap().frontend, "127.0.0.1:9201");
    // Without a meta group the endpoint refuses.
    let admin2 = Admin::start(
        AdminConfig {
            node: 1,
            ..Default::default()
        },
        server.clone(),
    )
    .unwrap();
    let (code2, _) =
        controller::request(admin2.local_addr(), "POST", path, Duration::from_secs(5)).unwrap();
    assert_eq!(code2, 404);
    admin.shutdown();
    admin2.shutdown();
    drop(server);
    drop(dir);
}
