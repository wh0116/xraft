//! The management endpoint and the cross-process controller, over real TCP:
//! three server processes, each with its own admin port, and a controller that
//! only ever talks to those ports.
#![forbid(unsafe_code)]

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use xraft_core::{Config, Transport};
use xraft_kv::{KvOp, KvStateMachine};
use xraft_runtime::admin::{Admin, AdminConfig};
use xraft_runtime::controller::{Controller, ControllerOptions};
use xraft_runtime::{GroupHandle, Server, ServerConfig};
use xraft_transport::{BoundTransport, TcpTransportConfig};
use xraft_wal::{Wal, WalOptions};

const N: u64 = 3;

struct TempDir(PathBuf);

impl TempDir {
    fn new(tag: &str) -> Self {
        let base = std::env::var("XRAFT_TEST_DIR")
            .map(PathBuf::from)
            .unwrap_or_else(|_| std::env::temp_dir());
        let p = base.join(format!(
            "xraft-admin-{tag}-{}-{:?}",
            std::process::id(),
            std::thread::current().id()
        ));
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

fn wal_for(dir: &Path) -> Box<dyn xraft_core::LogStore> {
    std::fs::create_dir_all(dir).unwrap();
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

struct Rack {
    servers: Vec<Arc<Server>>,
    admins: Vec<Option<Admin>>,
    admin_addrs: Vec<SocketAddr>,
    /// Held for its `Drop`: the WAL directories live as long as the rack.
    _dir: TempDir,
}

impl Rack {
    fn start(tag: &str, groups: u64, max_connections: usize) -> Self {
        let dir = TempDir::new(tag);
        let net = TcpTransportConfig {
            connect_backoff: Duration::from_millis(20),
            ..Default::default()
        };
        let mut bound = Vec::new();
        let mut addrs = Vec::new();
        for i in 0..N {
            let b =
                BoundTransport::bind(i + 1, "127.0.0.1:0".parse().unwrap(), net.clone()).unwrap();
            addrs.push(b.local_addr());
            bound.push(b);
        }
        let mut servers = Vec::new();
        for i in 0..N {
            let id = i + 1;
            let peers: Vec<(u64, SocketAddr)> = (1..=N)
                .filter(|p| *p != id)
                .map(|p| (p, addrs[(p - 1) as usize]))
                .collect();
            let b = bound.remove(0);
            let factory: xraft_runtime::TransportFactory =
                Box::new(move |sink| Ok(b.start(peers, sink)? as Arc<dyn Transport>));
            let cfg = ServerConfig {
                workers: 2,
                fsync_threads: 2,
                tick: Duration::from_millis(10),
                snapshot_entries: 0,
                proposal_timeout: Duration::from_secs(5),
                ..Default::default()
            };
            servers.push(Arc::new(Server::start(cfg, factory).unwrap()));
        }
        for (i, s) in servers.iter().enumerate() {
            for g in 1..=groups {
                let raft = Config::new(i as u64 + 1, (1..=N).collect())
                    .with_election_tick(20)
                    .with_heartbeat_tick(5);
                s.open_group(
                    g,
                    raft,
                    KvStateMachine::new(),
                    wal_for(&dir.0.join(format!("n{}-g{g}", i + 1))),
                    None,
                )
                .unwrap();
            }
        }
        let mut admins = Vec::new();
        let mut admin_addrs = Vec::new();
        for (i, s) in servers.iter().enumerate() {
            let a = Admin::start(
                AdminConfig {
                    node: i as u64 + 1,
                    max_connections,
                    ..Default::default()
                },
                s.clone(),
            )
            .unwrap();
            admin_addrs.push(a.local_addr());
            admins.push(Some(a));
        }
        Rack {
            servers,
            admins,
            admin_addrs,
            _dir: dir,
        }
    }

    fn handle(&self, node: u64, group: u64) -> GroupHandle {
        self.servers[(node - 1) as usize]
            .group(group)
            .expect("group open")
    }

    fn leader_of(&self, group: u64) -> Option<u64> {
        (1..=N).find(|n| self.handle(*n, group).is_leader())
    }

    fn wait_leader(&self, group: u64, what: &str) -> u64 {
        let t = Instant::now();
        loop {
            if let Some(l) = self.leader_of(group) {
                return l;
            }
            assert!(t.elapsed() < Duration::from_secs(20), "no leader: {what}");
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    /// Pile the busy groups onto node 1 so there is something to balance.
    fn pile_on_one(&self, groups: &[u64]) {
        for g in groups {
            let t = Instant::now();
            while !self.handle(1, *g).is_leader() {
                if let Some(l) = self.leader_of(*g) {
                    if l != 1 {
                        let _ = self.handle(l, *g).transfer_leader(1);
                    }
                }
                assert!(
                    t.elapsed() < Duration::from_secs(30),
                    "group {g} never moved to node 1"
                );
                std::thread::sleep(Duration::from_millis(20));
            }
        }
    }
}

/// A scraper's view of the endpoint: one request, one response, no keep-alive.
fn http(addr: SocketAddr, method: &str, path: &str) -> (u16, String) {
    let mut s = TcpStream::connect_timeout(&addr, Duration::from_secs(5)).unwrap();
    s.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
    s.set_write_timeout(Some(Duration::from_secs(5))).unwrap();
    let req = format!("{method} {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n");
    s.write_all(req.as_bytes()).unwrap();
    let mut buf = Vec::new();
    s.read_to_end(&mut buf).unwrap();
    let text = String::from_utf8(buf).unwrap();
    let code = text.split_whitespace().nth(1).unwrap().parse().unwrap();
    let body = text.split_once("\r\n\r\n").map(|(_, b)| b).unwrap_or("");
    (code, body.to_string())
}

#[test]
fn halted_groups_are_diagnosable() {
    let r = Rack::start("halted", 1, 8);
    let leader = r.wait_leader(1, "election");
    let addr = r.admin_addrs[(leader - 1) as usize];
    // Healthy: nothing halted.
    let (code, body) = http(addr, "GET", "/halted");
    assert_eq!(code, 200);
    assert!(body.contains("halted 0"), "{body}");
    // An undecodable command fails apply and halts just this group (§46 P0b).
    let _ = r.handle(leader, 1).propose(vec![0xFF]);
    let t = Instant::now();
    while r.handle(leader, 1).running() {
        assert!(t.elapsed() < Duration::from_secs(10), "group never halted");
        std::thread::sleep(Duration::from_millis(10));
    }
    let (code, body) = http(addr, "GET", "/halted");
    assert_eq!(code, 200);
    assert!(body.contains("group 1 halted:"), "{body}");
    assert!(body.contains("halted 1"), "{body}");
}

#[test]
fn the_endpoint_serves_metrics_views_and_health() {
    let r = Rack::start("serve", 2, 8);
    let g1 = r.wait_leader(1, "election");
    r.handle(g1, 1)
        .propose(KvOp::put("a", "1"))
        .unwrap()
        .wait_timeout(Duration::from_secs(10))
        .unwrap();
    let addr = r.admin_addrs[(g1 - 1) as usize];

    let (code, body) = http(addr, "GET", "/health");
    assert_eq!(code, 200);
    assert_eq!(body, "ok\n");

    let (code, body) = http(addr, "GET", "/metrics");
    assert_eq!(code, 200);
    assert!(body.contains("# TYPE xraft_server_running gauge"));
    assert!(body.contains(&format!("xraft_server_groups_hosted{{node=\"{g1}\"}} 2")));
    assert!(body.contains(&format!(
        "xraft_group_proposals_total{{node=\"{g1}\",group=\"1\"}}"
    )));
    assert!(body.contains("# TYPE xraft_group_proposals_total counter"));

    let (code, body) = http(addr, "GET", "/groups");
    assert_eq!(code, 200);
    assert!(body.starts_with(&format!("node {g1}\nhosted 2\n")));
    assert!(body.contains("group 1 "), "the led group is listed: {body}");
    assert!(body.contains("1,2,3"), "voters: {body}");

    assert_eq!(http(addr, "GET", "/nope").0, 404);
    assert_eq!(http(addr, "DELETE", "/metrics").0, 405);
    assert_eq!(http(addr, "POST", "/transfer?group=9&to=2").0, 404);
    assert_eq!(http(addr, "POST", "/transfer?group=1").0, 400);
}

/// A transfer asked for over HTTP moves leadership, and raft's refusal comes
/// back as 409 rather than a silent success.
#[test]
fn a_transfer_over_http_hands_leadership_over() {
    let r = Rack::start("transfer", 1, 8);
    let from = r.wait_leader(1, "election");
    let to = (1..=N).find(|n| *n != from).unwrap();
    let (code, _) = http(
        r.admin_addrs[(from - 1) as usize],
        "POST",
        &format!("/transfer?group=1&to={to}"),
    );
    assert_eq!(code, 200);
    let t = Instant::now();
    while r.leader_of(1) != Some(to) {
        assert!(
            t.elapsed() < Duration::from_secs(20),
            "handover never landed"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
    // A non-voter is refused by raft, and the endpoint says so.
    let (code, body) = http(
        r.admin_addrs[(to - 1) as usize],
        "POST",
        "/transfer?group=1&to=99",
    );
    assert_eq!(code, 409, "{body}");
}

/// The controller only ever sees the admin ports: it piles leaders back apart
/// across three processes, and every group keeps exactly one leader.
#[test]
fn the_controller_spreads_leaders_across_processes() {
    let r = Rack::start("balance", 6, 8);
    for g in 1..=6u64 {
        r.wait_leader(g, "election");
    }
    let busy = [1u64, 2, 3];
    r.pile_on_one(&busy);
    let stop = Arc::new(AtomicBool::new(false));
    let mut writers = Vec::new();
    for g in busy {
        let hs: Vec<GroupHandle> = (1..=N).map(|n| r.handle(n, g)).collect();
        let stop = stop.clone();
        writers.push(std::thread::spawn(move || {
            let mut seq = 0u64;
            while !stop.load(Ordering::Relaxed) {
                let Some(i) = (0..N as usize).find(|i| hs[*i].is_leader()) else {
                    std::thread::sleep(Duration::from_millis(2));
                    continue;
                };
                let key = format!("k{seq}");
                seq += 1;
                if hs[i]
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
    let mut c = Controller::new(
        r.admin_addrs.clone(),
        ControllerOptions {
            concurrent: 2,
            max_moves: 8,
            settle: Duration::from_secs(3),
            cooldown: Duration::ZERO,
            // These tests are about planning, not about timeouts: the default
            // 2 s scrape budget is short enough that a loaded machine turns a
            // successful round into "partial view". The timeout path has its
            // own test with a deliberately tiny budget.
            request_timeout: Duration::from_secs(20),
            ..Default::default()
        },
    );
    let first = c.run_once();
    assert_eq!(first.skipped, Some("baseline"), "the first round samples");
    assert_eq!(first.nodes.len(), N as usize);
    assert_eq!(first.views.len(), 6, "every group is seen once");

    let even = || {
        let mut ls: Vec<u64> = busy.iter().filter_map(|g| r.leader_of(*g)).collect();
        ls.sort_unstable();
        ls.dedup();
        ls.len() == busy.len()
    };
    let t = Instant::now();
    let mut moves = 0;
    let mut rounds = 0;
    while !even() && t.elapsed() < Duration::from_secs(40) {
        std::thread::sleep(Duration::from_millis(400));
        let round = c.run_once();
        rounds += 1;
        moves += round.moves.len();
        assert!(round.skipped.is_none() || round.skipped == Some("deadband"));
    }
    stop.store(true, Ordering::Relaxed);
    let written: u64 = writers.into_iter().map(|w| w.join().unwrap()).sum();
    eprintln!("controller: {rounds} rounds, {moves} moves, {written} writes");
    assert!(written > 0, "the writers made progress");
    assert!(even(), "one busy group per node");
    assert!(moves >= 2, "three piled groups need two moves");
    for g in 1..=6u64 {
        let leaders: Vec<u64> = (1..=N).filter(|n| r.handle(*n, g).is_leader()).collect();
        assert_eq!(leaders.len(), 1, "group {g}: {leaders:?}");
    }
    for s in &r.servers {
        assert_eq!(s.metrics().groups_halted, 0);
    }
}

/// The rule that matters most: a hole in the picture aborts the round.
#[test]
fn a_partial_view_stops_the_controller() {
    let mut r = Rack::start("partial", 2, 8);
    for g in 1..=2u64 {
        r.wait_leader(g, "election");
    }
    let mut c = Controller::new(r.admin_addrs.clone(), ControllerOptions::default());
    assert_eq!(c.run_once().skipped, Some("baseline"));
    // Take one endpoint away: its node would look idle to the planner.
    r.admins[0].take().unwrap().shutdown();
    let round = c.run_once();
    assert_eq!(round.skipped, Some("partial view"));
    assert!(round.moves.is_empty());
    assert!(round.views.is_empty(), "nothing is planned on a hole");
}

/// The deadband keeps the controller still when the imbalance is small.
#[test]
fn the_deadband_holds_still() {
    let r = Rack::start("deadband", 3, 8);
    for g in 1..=3u64 {
        r.wait_leader(g, "election");
    }
    let mut c = Controller::new(
        r.admin_addrs.clone(),
        ControllerOptions {
            min_imbalance: 1_000_000,
            request_timeout: Duration::from_secs(20),
            ..Default::default()
        },
    );
    assert_eq!(c.run_once().skipped, Some("baseline"));
    let l = r.leader_of(1).unwrap();
    for i in 0..20 {
        r.handle(l, 1)
            .propose(KvOp::put(format!("k{i}"), "v"))
            .unwrap()
            .wait_timeout(Duration::from_secs(10))
            .unwrap();
    }
    let round = c.run_once();
    assert_eq!(round.skipped, Some("deadband"));
    assert!(round.moves.is_empty());
}

/// A scripted cluster: three endpoints whose views and answers the test sets
/// exactly. Controller *policy* must not depend on raft timing, so it is tested
/// here; the live-cluster test above covers the wiring.
struct Scripted {
    state: Arc<Mutex<Script>>,
    addrs: Vec<SocketAddr>,
    stop: Arc<AtomicBool>,
    threads: Vec<std::thread::JoinHandle<()>>,
}

#[derive(Default)]
struct Script {
    /// group → (leader, cumulative proposals)
    groups: std::collections::BTreeMap<u64, (u64, u64)>,
    asked: Vec<(u64, u64)>,
    refuse: std::collections::HashSet<u64>,
}

impl Scripted {
    fn start() -> Self {
        let state = Arc::new(Mutex::new(Script::default()));
        let stop = Arc::new(AtomicBool::new(false));
        let mut addrs = Vec::new();
        let mut threads = Vec::new();
        for node in 1..=N {
            let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            listener.set_nonblocking(true).unwrap();
            addrs.push(listener.local_addr().unwrap());
            let state = state.clone();
            let stop = stop.clone();
            threads.push(std::thread::spawn(move || {
                while !stop.load(Ordering::Relaxed) {
                    let (mut s, _) = match listener.accept() {
                        Ok(x) => x,
                        Err(_) => {
                            std::thread::sleep(Duration::from_millis(2));
                            continue;
                        }
                    };
                    let _ = s.set_read_timeout(Some(Duration::from_secs(2)));
                    let mut buf = [0u8; 2048];
                    let n = s.read(&mut buf).unwrap_or(0);
                    let req = String::from_utf8_lossy(&buf[..n]).to_string();
                    let line = req.lines().next().unwrap_or("");
                    let body = answer(node, line, &state);
                    let _ = s.write_all(body.as_bytes());
                }
            }));
        }
        Scripted {
            state,
            addrs,
            stop,
            threads,
        }
    }

    fn set(&self, group: u64, leader: u64, load: u64) {
        self.state
            .lock()
            .unwrap()
            .groups
            .insert(group, (leader, load));
    }

    fn asked(&self) -> Vec<(u64, u64)> {
        self.state.lock().unwrap().asked.clone()
    }
}

impl Drop for Scripted {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        for t in self.threads.drain(..) {
            let _ = t.join();
        }
    }
}

fn answer(node: u64, line: &str, state: &Arc<Mutex<Script>>) -> String {
    let mut it = line.split_whitespace();
    let method = it.next().unwrap_or("");
    let target = it.next().unwrap_or("");
    let mut st = state.lock().unwrap();
    let (code, body) = if method == "GET" && target == "/groups" {
        let mut b = format!("node {node}\nhosted {}\n", st.groups.len());
        for (g, (leader, load)) in &st.groups {
            if *leader == node {
                b.push_str(&format!("group {g} {load} 1,2,3\n"));
            }
        }
        (200, b)
    } else if method == "POST" && target.starts_with("/transfer") {
        let q = target.split_once('?').map(|(_, q)| q).unwrap_or("");
        let get = |k: &str| -> Option<u64> {
            q.split('&').find_map(|kv| {
                let (a, b) = kv.split_once('=')?;
                (a == k).then(|| b.parse().ok())?
            })
        };
        match (get("group"), get("to")) {
            (Some(g), Some(to)) => {
                st.asked.push((g, to));
                if st.refuse.contains(&g) {
                    (409, "not the leader\n".to_string())
                } else if let Some(entry) = st.groups.get_mut(&g) {
                    entry.0 = to;
                    (200, "accepted\n".to_string())
                } else {
                    (404, "no such group\n".to_string())
                }
            }
            _ => (400, "bad query\n".to_string()),
        }
    } else {
        (404, "no\n".to_string())
    };
    format!(
        "HTTP/1.1 {code} X\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    )
}

/// A group moved once is not moved again inside the cooldown, even when the
/// planner asks for it.
#[test]
fn the_cooldown_defers_a_second_move() {
    let s = Scripted::start();
    for g in 1..=3u64 {
        s.set(g, 1, 0);
    }
    s.set(4, 2, 0);
    let mut c = Controller::new(
        s.addrs.clone(),
        ControllerOptions {
            cooldown: Duration::from_secs(600),
            settle: Duration::from_millis(200),
            request_timeout: Duration::from_secs(20),
            ..Default::default()
        },
    );
    assert_eq!(c.run_once().skipped, Some("baseline"));
    // Node 1 carries almost everything: the heaviest group that fits the gap
    // moves to the idlest node.
    s.set(1, 1, 100);
    s.set(2, 1, 1);
    s.set(3, 1, 1);
    s.set(4, 2, 1);
    let first = c.run_once();
    assert_eq!(first.moves.len(), 1, "{first:?}");
    let moved = first.moves[0];
    assert_eq!(moved.group, 1);
    assert_eq!(moved.to, 3, "the idlest node");

    // Put a second group beside it and re-baseline (a moved group sits out one
    // round: its new leader has no comparable counter).
    s.set(4, 3, 1);
    let quiet = c.run_once();
    assert!(quiet.moves.is_empty(), "{quiet:?}");
    // Now the same node is heaviest again and the planner wants the very group
    // it just moved. The cooldown must hold it.
    s.set(1, 3, 200);
    s.set(4, 3, 51);
    s.set(2, 1, 2);
    s.set(3, 1, 2);
    let second = c.run_once();
    assert!(second.moves.is_empty(), "{second:?}");
    assert_eq!(
        second.deferred, 1,
        "the recent move is deferred: {second:?}"
    );
}

/// `max_moves` bounds a round, and every move is actually asked for over HTTP.
#[test]
fn a_round_is_bounded_and_every_move_is_issued() {
    let s = Scripted::start();
    for g in 1..=6u64 {
        s.set(g, 1, 0);
    }
    let mut c = Controller::new(
        s.addrs.clone(),
        ControllerOptions {
            max_moves: 2,
            concurrent: 1,
            cooldown: Duration::ZERO,
            settle: Duration::from_millis(200),
            request_timeout: Duration::from_secs(20),
            ..Default::default()
        },
    );
    assert_eq!(c.run_once().skipped, Some("baseline"));
    for g in 1..=6u64 {
        s.set(g, 1, 10);
    }
    let round = c.run_once();
    assert_eq!(round.moves.len(), 2, "max_moves caps the round: {round:?}");
    assert_eq!(s.asked().len(), 2, "one request per move");
    for mv in &round.moves {
        assert!(s.asked().contains(&(mv.group, mv.to)));
    }
}

/// Raft's refusal is reported, not hidden: the controller counts it and moves
/// on rather than pretending the placement changed.
#[test]
fn a_refused_transfer_is_counted() {
    let s = Scripted::start();
    for g in 1..=3u64 {
        s.set(g, 1, 0);
    }
    s.state.lock().unwrap().refuse.insert(1);
    let mut c = Controller::new(
        s.addrs.clone(),
        ControllerOptions {
            cooldown: Duration::ZERO,
            settle: Duration::from_millis(200),
            request_timeout: Duration::from_secs(20),
            ..Default::default()
        },
    );
    assert_eq!(c.run_once().skipped, Some("baseline"));
    s.set(1, 1, 100);
    s.set(2, 1, 1);
    s.set(3, 1, 1);
    let round = c.run_once();
    assert!(round.refused >= 1, "{round:?}");
    assert!(
        !round.moves.iter().any(|m| m.group == 1),
        "a refused transfer is not a move"
    );
}

/// The endpoint is bounded: an oversized head is refused, and a full handler
/// pool sheds with 503 instead of spawning without limit.
#[test]
fn the_endpoint_is_bounded() {
    let r = Rack::start("bounded", 1, 1);
    r.wait_leader(1, "election");
    let addr = r.admin_addrs[0];

    let mut s = TcpStream::connect_timeout(&addr, Duration::from_secs(5)).unwrap();
    s.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
    // One byte past the default cap, so the endpoint has consumed everything
    // we sent by the time it refuses: a close with unread bytes would arrive as
    // a reset instead of the response.
    let prefix = "GET /metrics HTTP/1.1\r\nX-Pad: ";
    let pad = (8 << 10) + 1 - prefix.len() - 4;
    let head = format!("{prefix}{}\r\n\r\n", "x".repeat(pad));
    s.write_all(head.as_bytes()).unwrap();
    s.shutdown(std::net::Shutdown::Write).unwrap();
    let mut buf = Vec::new();
    s.read_to_end(&mut buf).unwrap();
    assert!(
        String::from_utf8_lossy(&buf).starts_with("HTTP/1.1 413"),
        "oversized head refused"
    );

    // Occupy the only handler slot with a request that never ends its head.
    let mut hold = TcpStream::connect_timeout(&addr, Duration::from_secs(5)).unwrap();
    hold.write_all(b"GET /metrics HTTP/1.1\r\n").unwrap();
    std::thread::sleep(Duration::from_millis(200));
    let (code, _) = http(addr, "GET", "/health");
    assert_eq!(code, 503, "the pool is full");
    drop(hold);
}

/// The admin endpoint over mutual TLS (`tls` feature): a scraper authenticates
/// the server and presents its own certificate, then reads health and metrics
/// inside the tunnel. Reuses the transport's static test certificate.
#[cfg(feature = "tls")]
mod tls_admin {
    use super::*;
    use xraft_runtime::tls::{client_handshake, TlsConfig};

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

    fn tls_http(addr: SocketAddr, method: &str, path: &str) -> (u16, String) {
        let sock = TcpStream::connect_timeout(&addr, Duration::from_secs(5)).unwrap();
        sock.set_nodelay(true).unwrap();
        sock.set_read_timeout(Some(Duration::from_secs(10)))
            .unwrap();
        sock.set_write_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        let mut tls = client_handshake(sock, &cfg()).unwrap();
        let req =
            format!("{method} {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
        tls.write_all(req.as_bytes()).unwrap();
        tls.flush().unwrap();
        let mut buf = Vec::new();
        tls.read_to_end(&mut buf).unwrap();
        let text = String::from_utf8(buf).unwrap();
        let code = text.split_whitespace().nth(1).unwrap().parse().unwrap();
        let body = text.split_once("\r\n\r\n").map(|(_, b)| b).unwrap_or("");
        (code, body.to_string())
    }

    #[test]
    fn admin_serves_health_and_metrics_over_mtls() {
        let dir = TempDir::new("tls");
        let net = TcpTransportConfig {
            connect_backoff: Duration::from_millis(20),
            ..Default::default()
        };
        let b = BoundTransport::bind(1, "127.0.0.1:0".parse().unwrap(), net).unwrap();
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
                1,
                Config::new(1, vec![1])
                    .with_election_tick(20)
                    .with_heartbeat_tick(5),
                KvStateMachine::new(),
                wal_for(&dir.0.join("n1-g1")),
                None,
            )
            .unwrap();
        let admin = Admin::start(
            AdminConfig {
                node: 1,
                tls: Some(cfg()),
                ..Default::default()
            },
            server.clone(),
        )
        .unwrap();
        let addr = admin.local_addr();
        let t = Instant::now();
        while !server.group(1).unwrap().is_leader() {
            assert!(t.elapsed() < Duration::from_secs(20), "no leader");
            std::thread::sleep(Duration::from_millis(10));
        }
        let (code, body) = tls_http(addr, "GET", "/health");
        assert_eq!(code, 200);
        assert_eq!(body, "ok\n");
        let (code, body) = tls_http(addr, "GET", "/metrics");
        assert_eq!(code, 200);
        assert!(!body.is_empty(), "metrics exposition over TLS");
        admin.shutdown();
        drop(server);
    }
}
