//! Cross-process leader balancing.
//!
//! [`crate::balance::plan`] is the decision; [`crate::balance::rebalance`] runs
//! it inside one process. This module runs it across a cluster: collect each
//! process's view over its [`crate::admin`] endpoint, plan on the whole picture,
//! and hand leadership back to the process that owns the group.
//!
//! ```text
//!   ┌────────────┐  GET /groups   ┌──────────┐  GET /groups   ┌──────────┐
//!   │ controller │ ─────────────▶ │ node 1   │ ─────────────▶ │ node 2   │ …
//!   └─────┬──────┘                └──────────┘                └──────────┘
//!         │ plan(views) → moves
//!         └ POST /transfer?group=G&to=N ─▶ the node that leads G
//! ```
//!
//! # Safety rules
//!
//! * **Never plan on a partial view.** One unreachable endpoint makes its node
//!   look idle, and the planner would move every leader onto it. A failed fetch
//!   aborts the whole round.
//! * **Deadband and cooldown.** Load is a sampled rate; without a deadband the
//!   planner chases noise, and without a cooldown a group can be moved again
//!   before the last move settled. Both are churn, and churn is an outage.
//! * **Bounded, settled batches.** A transfer briefly pauses proposals for its
//!   group, so a few at a time, waiting for each batch to land.
//! * **A transfer is advice.** Raft refuses it when the target has not caught
//!   up or a membership change is in flight; the next round plans again.
//! * **A moved group sits out one round.** Load is a delta of the leader's own
//!   proposal counter, and a new leader counts from its own history: there is
//!   no comparable sample across a handover, so the group contributes zero
//!   until the next round re-establishes its baseline.
#![forbid(unsafe_code)]

use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::time::{Duration, Instant};

use crate::balance::{plan, GroupView, Move, NodeLoad};

#[derive(Debug, Clone)]
pub struct ControllerOptions {
    /// Timeout of one HTTP request to an endpoint.
    pub request_timeout: Duration,
    /// Transfers issued at once.
    pub concurrent: usize,
    /// Upper bound on transfers in one round.
    pub max_moves: usize,
    /// How long to wait for a batch to land before issuing the next.
    pub settle: Duration,
    /// Do nothing while the busiest and idlest node differ by less than this
    /// much load. The deadband against sampling noise.
    pub min_imbalance: u64,
    /// Do not move a group again within this window.
    pub cooldown: Duration,
    /// Talk to the admin endpoints inside a TLS tunnel (`tls` feature). `None`
    /// keeps the plaintext management path.
    #[cfg(feature = "tls")]
    pub tls: Option<crate::tls::TlsConfig>,
}

impl Default for ControllerOptions {
    fn default() -> Self {
        ControllerOptions {
            request_timeout: Duration::from_secs(2),
            concurrent: 2,
            max_moves: 8,
            settle: Duration::from_secs(2),
            min_imbalance: 0,
            cooldown: Duration::from_secs(30),
            #[cfg(feature = "tls")]
            tls: None,
        }
    }
}

/// What one round did. `skipped` is the reason it decided nothing.
#[derive(Debug, Clone, Default)]
pub struct Round {
    pub nodes: Vec<u64>,
    pub views: Vec<GroupView>,
    pub moves: Vec<Move>,
    /// Transfers raft refused.
    pub refused: usize,
    /// Moves the cooldown held back.
    pub deferred: usize,
    pub skipped: Option<&'static str>,
    pub before: Vec<NodeLoad>,
    pub after: Vec<NodeLoad>,
}

/// A balancer over a fixed set of admin endpoints. Stateless apart from the
/// previous load sample and the cooldown table, so it can be restarted at any
/// time; running two of them at once needs an external lock.
pub struct Controller {
    endpoints: Vec<SocketAddr>,
    opts: ControllerOptions,
    /// `(node, group) → cumulative proposals` at the previous round.
    last: HashMap<(u64, u64), u64>,
    /// Group → when this controller last moved it.
    moved: HashMap<u64, Instant>,
}

impl Controller {
    pub fn new(endpoints: Vec<SocketAddr>, opts: ControllerOptions) -> Self {
        Controller {
            endpoints,
            opts,
            last: HashMap::new(),
            moved: HashMap::new(),
        }
    }

    /// One management fetch, plaintext or TLS per `opts.tls`.
    fn fetch(&self, addr: SocketAddr, method: &str, path: &str) -> std::io::Result<(u16, String)> {
        #[cfg(feature = "tls")]
        if let Some(tc) = &self.opts.tls {
            return request_tls(addr, method, path, self.opts.request_timeout, tc);
        }
        request(addr, method, path, self.opts.request_timeout)
    }

    /// Collect, plan, issue. Never panics on a bad endpoint: a fetch failure
    /// aborts the round rather than planning on a hole.
    pub fn run_once(&mut self) -> Round {
        let mut round = Round::default();
        let mut fetched = Vec::new();
        for addr in &self.endpoints {
            match self.fetch(*addr, "GET", "/groups") {
                Ok((200, body)) => match parse_groups(&body) {
                    Some(view) => fetched.push((*addr, view)),
                    None => {
                        round.skipped = Some("malformed view");
                        return round;
                    }
                },
                _ => {
                    round.skipped = Some("partial view");
                    return round;
                }
            }
        }
        let baseline = self.last.is_empty();
        let mut nodes = Vec::new();
        let mut views = Vec::new();
        for (_, node) in &fetched {
            nodes.push(node.id);
            for g in &node.led {
                let key = (node.id, g.group);
                let delta = self
                    .last
                    .get(&key)
                    .map(|prev| g.load.saturating_sub(*prev))
                    .unwrap_or(0);
                self.last.insert(key, g.load);
                views.push(GroupView {
                    group: g.group,
                    leader: node.id,
                    load: delta,
                    voters: g.voters.clone(),
                });
            }
        }
        // A node that vanished from the map must not keep its old sample.
        self.last.retain(|k, _| nodes.contains(&k.0));
        round.nodes = nodes.clone();
        round.views = views.clone();
        round.before = tally(&nodes, &views);
        if baseline {
            round.skipped = Some("baseline");
            return round;
        }
        let spread = round
            .before
            .iter()
            .map(|n| n.load)
            .max()
            .unwrap_or(0)
            .saturating_sub(round.before.iter().map(|n| n.load).min().unwrap_or(0));
        if spread < self.opts.min_imbalance {
            round.skipped = Some("deadband");
            return round;
        }
        let planned = plan(&views, &nodes, self.opts.max_moves);
        let now = Instant::now();
        let mut allowed = Vec::new();
        for mv in planned {
            if self
                .moved
                .get(&mv.group)
                .is_some_and(|at| now.duration_since(*at) < self.opts.cooldown)
            {
                round.deferred += 1;
                continue;
            }
            allowed.push(mv);
        }
        for batch in allowed.chunks(self.opts.concurrent.max(1)) {
            let mut issued = Vec::new();
            for mv in batch {
                let Some((addr, _)) = fetched.iter().find(|(_, n)| n.id == mv.from) else {
                    round.refused += 1;
                    continue;
                };
                let path = format!("/transfer?group={}&to={}", mv.group, mv.to);
                match self.fetch(*addr, "POST", &path) {
                    Ok((200, _)) => issued.push(*mv),
                    _ => round.refused += 1,
                }
            }
            let deadline = Instant::now() + self.opts.settle;
            for mv in &issued {
                let target = fetched.iter().find(|(_, n)| n.id == mv.to).map(|(a, _)| *a);
                let landed = loop {
                    let Some(addr) = target else { break false };
                    if let Ok((200, body)) = self.fetch(addr, "GET", "/groups") {
                        if let Some(view) = parse_groups(&body) {
                            if view.led.iter().any(|g| g.group == mv.group) {
                                break true;
                            }
                        }
                    }
                    if Instant::now() >= deadline {
                        break false;
                    }
                    std::thread::sleep(Duration::from_millis(20));
                };
                if landed {
                    self.moved.insert(mv.group, Instant::now());
                    round.moves.push(*mv);
                } else {
                    round.refused += 1;
                }
            }
        }
        // Re-read placement: an election may have overtaken a transfer.
        let mut now_views = Vec::new();
        for (addr, node) in &fetched {
            if let Ok((200, body)) = self.fetch(*addr, "GET", "/groups") {
                if let Some(view) = parse_groups(&body) {
                    for g in view.led {
                        now_views.push(GroupView {
                            group: g.group,
                            leader: node.id,
                            load: 0,
                            voters: Vec::new(),
                        });
                    }
                }
            }
        }
        round.after = tally(&nodes, &now_views);
        round
    }

    /// The resident form: run a round every `interval` until `stop` is set,
    /// invoking `on_round` after each. The interval is the gap between round
    /// *starts* — a round that runs long does not stack into the next. Stop is
    /// checked between rounds and during the wait (in short chunks), so a
    /// shutdown is prompt even with a long interval. Returns the rounds run.
    ///
    /// A sidecar or daemon calls this; a one-shot cron calls [`Controller::run_once`].
    /// The controller is stateful only in its load baseline and cooldown table,
    /// so a restarted loop re-establishes its baseline on the first round.
    pub fn run_loop(
        &mut self,
        interval: Duration,
        stop: &std::sync::atomic::AtomicBool,
        mut on_round: impl FnMut(&Round),
    ) -> usize {
        use std::sync::atomic::Ordering;
        let mut rounds = 0;
        while !stop.load(Ordering::SeqCst) {
            let start = Instant::now();
            let round = self.run_once();
            rounds += 1;
            on_round(&round);
            if stop.load(Ordering::SeqCst) {
                break;
            }
            let deadline = start + interval;
            while Instant::now() < deadline && !stop.load(Ordering::SeqCst) {
                let left = deadline.saturating_duration_since(Instant::now());
                std::thread::sleep(left.min(Duration::from_millis(100)));
            }
        }
        rounds
    }
}

fn tally(nodes: &[u64], views: &[GroupView]) -> Vec<NodeLoad> {
    nodes
        .iter()
        .map(|n| {
            let led: Vec<&GroupView> = views.iter().filter(|g| g.leader == *n).collect();
            NodeLoad {
                node: *n,
                groups: led.len(),
                load: led.iter().map(|g| g.load).sum(),
            }
        })
        .collect()
}

/// One node's answer to `GET /groups`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NodeView {
    pub id: u64,
    pub hosted: usize,
    pub led: Vec<LedGroup>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LedGroup {
    pub group: u64,
    pub load: u64,
    pub voters: Vec<u64>,
}

/// Parse the line protocol; `None` on anything malformed, so a bad endpoint
/// aborts the round instead of contributing a half-truth.
pub fn parse_groups(body: &str) -> Option<NodeView> {
    let mut id = None;
    let mut hosted = 0usize;
    let mut led = Vec::new();
    for line in body.lines() {
        let mut it = line.split_whitespace();
        match it.next()? {
            "node" => {
                if id.is_some() {
                    return None;
                }
                id = Some(it.next()?.parse().ok()?);
            }
            "hosted" => hosted = it.next()?.parse().ok()?,
            "group" => {
                let group = it.next()?.parse().ok()?;
                let load = it.next()?.parse().ok()?;
                let voters = it
                    .next()?
                    .split(',')
                    .map(|v| v.parse::<u64>().ok())
                    .collect::<Option<Vec<u64>>>()?;
                if voters.is_empty() {
                    return None;
                }
                led.push(LedGroup {
                    group,
                    load,
                    voters,
                });
            }
            _ => return None,
        }
    }
    Some(NodeView {
        id: id?,
        hosted,
        led,
    })
}

/// One HTTP request against a node's management endpoint, no keep-alive. The
/// response is capped: an endpoint is a peer, not a trusted oracle.
///
/// Public because any cross-process tool needs exactly this — a benchmark
/// scraping `/metrics` or discovering leaders through `/groups` should not
/// re-implement the management client.
pub fn request(
    addr: SocketAddr,
    method: &str,
    path: &str,
    timeout: Duration,
) -> std::io::Result<(u16, String)> {
    let mut s = TcpStream::connect_timeout(&addr, timeout)?;
    s.set_read_timeout(Some(timeout))?;
    s.set_write_timeout(Some(timeout))?;
    http_round_trip(&mut s, addr, method, path)
}

/// [`request`] inside a TLS tunnel (`tls` feature): the same management client
/// over a verified, mutually-authenticated connection.
#[cfg(feature = "tls")]
pub fn request_tls(
    addr: SocketAddr,
    method: &str,
    path: &str,
    timeout: Duration,
    tls: &crate::tls::TlsConfig,
) -> std::io::Result<(u16, String)> {
    let s = TcpStream::connect_timeout(&addr, timeout)?;
    s.set_nodelay(true)?;
    s.set_read_timeout(Some(timeout))?;
    s.set_write_timeout(Some(timeout))?;
    let mut tls = crate::tls::client_handshake(s, tls)?;
    let r = http_round_trip(&mut tls, addr, method, path);
    let _ = tls.close_notify();
    r
}

/// The HTTP/1.1 round trip shared by the plaintext and TLS management clients.
/// The response is capped: an endpoint is a peer, not a trusted oracle.
fn http_round_trip<S: Read + Write>(
    s: &mut S,
    addr: SocketAddr,
    method: &str,
    path: &str,
) -> std::io::Result<(u16, String)> {
    const MAX_BODY: usize = 4 << 20;
    let req = format!("{method} {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n");
    s.write_all(req.as_bytes())?;
    let mut buf = Vec::with_capacity(8192);
    let mut chunk = [0u8; 8192];
    loop {
        let n = s.read(&mut chunk)?;
        if n == 0 {
            break;
        }
        buf.extend_from_slice(&chunk[..n]);
        if buf.len() > MAX_BODY {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "response too large",
            ));
        }
    }
    let text = String::from_utf8(buf)
        .map_err(|_| std::io::Error::new(std::io::ErrorKind::InvalidData, "response not utf8"))?;
    let code = text
        .split_whitespace()
        .nth(1)
        .and_then(|c| c.parse::<u16>().ok())
        .ok_or_else(|| std::io::Error::new(std::io::ErrorKind::InvalidData, "no status line"))?;
    let body = text.split_once("\r\n\r\n").map(|(_, b)| b).unwrap_or("");
    Ok((code, body.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_line_protocol_round_trips() {
        let body = "node 2\nhosted 5\ngroup 1 100 1,2,3\ngroup 4 7 1,2,3\n";
        let v = parse_groups(body).expect("parse");
        assert_eq!(v.id, 2);
        assert_eq!(v.hosted, 5);
        assert_eq!(v.led.len(), 2);
        assert_eq!(v.led[0].group, 1);
        assert_eq!(v.led[0].load, 100);
        assert_eq!(v.led[0].voters, vec![1, 2, 3]);
        assert_eq!(v.led[1].group, 4);
    }

    #[test]
    fn a_node_leading_nothing_is_still_a_node() {
        let v = parse_groups("node 3\nhosted 2\n").expect("parse");
        assert_eq!(v.id, 3);
        assert!(v.led.is_empty());
    }

    #[test]
    fn malformed_views_are_refused() {
        assert!(parse_groups("hosted 1\n").is_none(), "no node line");
        assert!(parse_groups("node 1\nnode 2\n").is_none(), "two node lines");
        assert!(
            parse_groups("node 1\ngroup 1 5\n").is_none(),
            "missing voters"
        );
        assert!(
            parse_groups("node 1\ngroup 1 x 1,2\n").is_none(),
            "bad load"
        );
        assert!(
            parse_groups("node 1\ngroup 1 5 1,\n").is_none(),
            "bad voter"
        );
        assert!(parse_groups("node 1\nbogus 2\n").is_none(), "unknown line");
    }

    /// The most important rule: a hole in the picture is not a picture.
    #[test]
    fn an_unreachable_endpoint_aborts_the_round() {
        // Port 1 on loopback refuses connections.
        let dead: SocketAddr = "127.0.0.1:1".parse().unwrap();
        let mut c = Controller::new(
            vec![dead],
            ControllerOptions {
                request_timeout: Duration::from_millis(200),
                ..Default::default()
            },
        );
        let r = c.run_once();
        assert_eq!(r.skipped, Some("partial view"));
        assert!(r.moves.is_empty());
        assert!(r.views.is_empty());
    }

    #[test]
    fn run_loop_runs_rounds_until_stopped() {
        use std::sync::atomic::{AtomicBool, Ordering};
        let dead: SocketAddr = "127.0.0.1:1".parse().unwrap();
        let mut c = Controller::new(
            vec![dead],
            ControllerOptions {
                request_timeout: Duration::from_millis(50),
                ..Default::default()
            },
        );
        let stop = AtomicBool::new(false);
        let mut seen = 0;
        let n = c.run_loop(Duration::from_millis(5), &stop, |r| {
            seen += 1;
            assert_eq!(r.skipped, Some("partial view"));
            if seen >= 3 {
                stop.store(true, Ordering::SeqCst);
            }
        });
        assert_eq!(n, 3, "the loop ran exactly the rounds observed");
        assert_eq!(seen, 3);
    }

    #[test]
    fn run_loop_respects_a_pre_set_stop() {
        use std::sync::atomic::AtomicBool;
        let mut c = Controller::new(vec![], ControllerOptions::default());
        let stop = AtomicBool::new(true);
        let n = c.run_loop(Duration::from_secs(3600), &stop, |_| {
            panic!("a pre-set stop must run no round")
        });
        assert_eq!(n, 0);
    }
}
