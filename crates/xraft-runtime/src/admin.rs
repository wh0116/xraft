//! A process's management endpoint: metrics for a scraper, views and leadership
//! transfers for a balancer controller.
//!
//! ```text
//! GET  /metrics                     Prometheus text exposition
//! GET  /groups                      the groups this node leads, line protocol
//! POST /transfer?group=G&to=N       hand leadership of G to N
//! GET  /health                      liveness
//! ```
//!
//! Hand-rolled HTTP/1.1 because the library has no dependencies. It is
//! deliberately small and **bounded**: a connection cap, an IO timeout and a
//! request-size cap. An unbounded scrape endpoint is a denial-of-service
//! surface, and this one shares a host with consensus.
//!
//! Nothing here runs on a raft worker: handlers read atomics and short locks.
//! There is **no authentication** — bind it to a management interface.
#![forbid(unsafe_code)]

use std::io::{self, Read, Write};
#[cfg(feature = "tls")]
use std::net::TcpStream;
use std::net::{SocketAddr, TcpListener};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::thread::JoinHandle;
use std::time::Duration;

use crate::export::{self, ExportOptions};
use crate::meta::{MemberEntry, MetaOp};
use crate::Server;

#[derive(Debug, Clone)]
pub struct AdminConfig {
    /// This process's node id, used as the `node` label and in `/groups`.
    pub node: u64,
    pub listen: SocketAddr,
    /// Handler threads allowed at once; further connections get 503.
    pub max_connections: usize,
    /// Read and write timeout of one connection.
    pub io_timeout: Duration,
    /// Cap on the request line plus headers. Bodies are not read.
    pub max_request_bytes: usize,
    pub export: ExportOptions,
    /// The metadata group hosting the member directory (§47). `Some` enables
    /// `POST /member` (register a node's addresses); `None` disables it.
    pub meta_group: Option<u64>,
    /// Background migration job registry (§50.18, `migration` feature): shared
    /// by the admin connections so `POST /migrate` jobs can be polled.
    #[cfg(feature = "migration")]
    pub jobs: std::sync::Arc<crate::cluster::MigrationJobs>,
    /// Opt-in TLS (`tls` feature). `Some` wraps each accepted connection in
    /// rustls before HTTP; `None` (default) is plaintext HTTP.
    #[cfg(feature = "tls")]
    pub tls: Option<crate::tls::TlsConfig>,
}

impl Default for AdminConfig {
    fn default() -> Self {
        AdminConfig {
            node: 1,
            listen: "127.0.0.1:0".parse().expect("addr"),
            max_connections: 8,
            io_timeout: Duration::from_secs(2),
            max_request_bytes: 8 << 10,
            export: ExportOptions::default(),
            meta_group: None,
            #[cfg(feature = "migration")]
            jobs: std::sync::Arc::new(crate::cluster::MigrationJobs::new()),
            #[cfg(feature = "tls")]
            tls: None,
        }
    }
}

/// A running endpoint. Dropping it stops accepting; in-flight handlers finish
/// within `io_timeout`.
pub struct Admin {
    addr: SocketAddr,
    stop: Arc<AtomicBool>,
    accept: Mutex<Option<JoinHandle<()>>>,
}

impl Admin {
    /// Serve `server` until it is dropped: the endpoint holds a `Weak`, so it
    /// never keeps the process alive.
    pub fn start(cfg: AdminConfig, server: Arc<Server>) -> io::Result<Self> {
        let listener = TcpListener::bind(cfg.listen)?;
        let addr = listener.local_addr()?;
        listener.set_nonblocking(true)?;
        let stop = Arc::new(AtomicBool::new(false));
        let live = Arc::new(AtomicUsize::new(0));
        let weak = Arc::downgrade(&server);
        let accept = {
            let stop = stop.clone();
            std::thread::Builder::new()
                .name("xraft-admin".into())
                .spawn(move || accept_loop(listener, cfg, weak, stop, live))?
        };
        Ok(Admin {
            addr,
            stop,
            accept: Mutex::new(Some(accept)),
        })
    }

    pub fn local_addr(&self) -> SocketAddr {
        self.addr
    }

    pub fn shutdown(&self) {
        self.stop.store(true, Ordering::SeqCst);
        if let Some(h) = self.accept.lock().unwrap().take() {
            let _ = h.join();
        }
    }
}

impl Drop for Admin {
    fn drop(&mut self) {
        self.shutdown();
    }
}

fn accept_loop(
    listener: TcpListener,
    cfg: AdminConfig,
    server: Weak<Server>,
    stop: Arc<AtomicBool>,
    live: Arc<AtomicUsize>,
) {
    let cfg = Arc::new(cfg);
    while !stop.load(Ordering::SeqCst) {
        // The server going away ends the endpoint: nothing left to serve.
        if server.strong_count() == 0 {
            return;
        }
        let (stream, _) = match listener.accept() {
            Ok(x) => x,
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                std::thread::sleep(Duration::from_millis(10));
                continue;
            }
            Err(_) => return,
        };
        // An accepted socket inherits the listener's non-blocking mode on
        // Windows: without this, a head that arrives in more than one segment
        // fails with WouldBlock instead of waiting for the rest.
        if stream.set_nonblocking(false).is_err() {
            continue;
        }
        #[cfg(feature = "tls")]
        if let Some(tls_cfg) = &cfg.tls {
            // TLS-first: handshake on the connection thread so a slow or
            // malicious peer cannot stall `accept`. Over cap, close rather than
            // answer 503 in plaintext inside a tunnel we never establish.
            if live.load(Ordering::Relaxed) >= cfg.max_connections {
                drop(stream);
                continue;
            }
            live.fetch_add(1, Ordering::Relaxed);
            let cfg = cfg.clone();
            let server = server.clone();
            let on_exit = live.clone();
            let tls_cfg = tls_cfg.clone();
            let spawned = std::thread::Builder::new()
                .name("xraft-admin-conn".into())
                .spawn(move || {
                    let _ = handle_tls(stream, &tls_cfg, &cfg, &server);
                    on_exit.fetch_sub(1, Ordering::Relaxed);
                });
            if spawned.is_err() {
                live.fetch_sub(1, Ordering::Relaxed);
            }
            continue;
        }
        let _ = stream.set_read_timeout(Some(cfg.io_timeout));
        let _ = stream.set_write_timeout(Some(cfg.io_timeout));
        if live.load(Ordering::Relaxed) >= cfg.max_connections {
            let mut s = stream;
            // Consume the request before answering: closing with unread bytes
            // turns the response into a TCP reset. Bounded and short, so a
            // silent client cannot hold this loop.
            let _ = s.set_read_timeout(Some(Duration::from_millis(200)));
            let _ = read_head(&mut s, cfg.max_request_bytes);
            let _ = s.set_write_timeout(Some(cfg.io_timeout));
            let _ = s.write_all(response(503, "text/plain", "too many connections\n").as_bytes());
            continue;
        }
        live.fetch_add(1, Ordering::Relaxed);
        let cfg = cfg.clone();
        let server = server.clone();
        let live = live.clone();
        let on_exit = live.clone();
        let spawned = std::thread::Builder::new()
            .name("xraft-admin-conn".into())
            .spawn(move || {
                let _ = handle(stream, &cfg, &server);
                on_exit.fetch_sub(1, Ordering::Relaxed);
            });
        if spawned.is_err() {
            live.fetch_sub(1, Ordering::Relaxed);
        }
    }
}

fn response(code: u16, ctype: &str, body: &str) -> String {
    let reason = match code {
        200 => "OK",
        400 => "Bad Request",
        404 => "Not Found",
        405 => "Method Not Allowed",
        409 => "Conflict",
        413 => "Payload Too Large",
        503 => "Service Unavailable",
        _ => "Error",
    };
    format!(
        "HTTP/1.1 {code} {reason}\r\nContent-Type: {ctype}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    )
}

/// Read the request head (no body is expected), bounded in size and time.
fn read_head<S: Read>(stream: &mut S, cap: usize) -> io::Result<String> {
    let mut buf = Vec::with_capacity(1024);
    let mut chunk = [0u8; 1024];
    loop {
        // The cap applies to a complete head too, not only to one that never
        // terminates: a scraper may legitimately send a long header line.
        if buf.len() > cap {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "request head too large",
            ));
        }
        if let Some(at) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            buf.truncate(at);
            return String::from_utf8(buf)
                .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "request not utf8"));
        }
        let n = stream.read(&mut chunk)?;
        if n == 0 {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "closed before head",
            ));
        }
        buf.extend_from_slice(&chunk[..n]);
    }
}

fn handle<S: Read + Write>(
    mut stream: S,
    cfg: &AdminConfig,
    server: &Weak<Server>,
) -> io::Result<()> {
    let head = match read_head(&mut stream, cfg.max_request_bytes) {
        Ok(h) => h,
        Err(e) if e.kind() == io::ErrorKind::InvalidData => {
            return stream.write_all(response(413, "text/plain", "request too large\n").as_bytes());
        }
        Err(_) => return Ok(()),
    };
    let mut line = head.lines().next().unwrap_or("").split_whitespace();
    let method = line.next().unwrap_or("");
    let target = line.next().unwrap_or("");
    let (path, query) = match target.split_once('?') {
        Some((p, q)) => (p, q),
        None => (target, ""),
    };
    let Some(server) = server.upgrade() else {
        return stream.write_all(response(503, "text/plain", "server gone\n").as_bytes());
    };

    let out = match (method, path) {
        ("GET", "/health") => {
            if server.running() {
                response(200, "text/plain", "ok\n")
            } else {
                response(503, "text/plain", "stopped\n")
            }
        }
        ("GET", "/metrics") => {
            let groups = export::collect(&server, &cfg.export);
            let text = export::render(cfg.node, &server.metrics(), &groups, &cfg.export);
            response(200, "text/plain; version=0.0.4; charset=utf-8", &text)
        }
        ("GET", "/groups") => response(200, "text/plain", &groups_text(cfg.node, &server)),
        ("GET", "/halted") => response(200, "text/plain", &halted_text(cfg.node, &server)),
        ("POST", "/transfer") => {
            let group = param(query, "group").and_then(|v| v.parse::<u64>().ok());
            let to = param(query, "to").and_then(|v| v.parse::<u64>().ok());
            match (group, to) {
                (Some(g), Some(to)) => match server.group(g) {
                    Some(h) => match h.transfer_leader(to) {
                        Ok(()) => response(200, "text/plain", "accepted\n"),
                        // Raft refused: the controller re-plans next round.
                        Err(e) => response(409, "text/plain", &format!("{e}\n")),
                    },
                    None => response(404, "text/plain", "no such group\n"),
                },
                _ => response(400, "text/plain", "need group and to\n"),
            }
        }
        ("POST", "/member") => {
            let Some(g) = cfg.meta_group else {
                return stream.write_all(response(404, "text/plain", "no meta group\n").as_bytes());
            };
            let id = param(query, "id").and_then(|v| v.parse::<u64>().ok());
            match (
                id,
                param(query, "peer"),
                param(query, "admin"),
                param(query, "frontend"),
            ) {
                (Some(id), Some(peer), Some(admin), Some(frontend)) => {
                    let Some(h) = server.group(g) else {
                        return stream
                            .write_all(response(404, "text/plain", "no meta group\n").as_bytes());
                    };
                    let op = MetaOp::PutMember {
                        id,
                        entry: MemberEntry {
                            peer: peer.to_string(),
                            admin: admin.to_string(),
                            frontend: frontend.to_string(),
                        },
                    };
                    match h
                        .propose(op.encode())
                        .and_then(|p| p.wait_timeout(cfg.io_timeout))
                    {
                        Ok(_) => response(200, "text/plain", "registered\n"),
                        Err(e) => response(409, "text/plain", &format!("{e}\n")),
                    }
                }
                _ => response(400, "text/plain", "need id, peer, admin, frontend\n"),
            }
        }
        #[cfg(feature = "migration")]
        ("GET", "/ranges") => {
            let tenant = param(query, "tenant").and_then(|v| v.parse::<u64>().ok());
            match (tenant, cfg.meta_group) {
                (Some(t), Some(g)) => match crate::cluster::export_ranges(&server, g, t) {
                    Ok(ranges) => {
                        response(200, "text/plain", &crate::cluster::ranges_text(&ranges))
                    }
                    Err(e) => response(409, "text/plain", &format!("{e}\n")),
                },
                _ => response(400, "text/plain", "need tenant and a meta group\n"),
            }
        }
        #[cfg(feature = "migration")]
        ("POST", "/migrate") => {
            let tenant = param(query, "tenant").and_then(|v| v.parse::<u64>().ok());
            let op = param(query, "op");
            let start = param(query, "start").and_then(crate::cluster::unhex);
            let end = param(query, "end").and_then(crate::cluster::unhex);
            let target = param(query, "target").and_then(|v| v.parse::<u64>().ok());
            match (tenant, op, start, end, target, cfg.meta_group) {
                (Some(t), Some(op), Some(s), Some(e), Some(target), Some(g)) => {
                    let mut routes = std::collections::HashMap::new();
                    if let Some(n) = param(query, "target_node").and_then(|v| v.parse::<u64>().ok())
                    {
                        routes.insert(target, n);
                    }
                    if let Some(n) = param(query, "meta_node").and_then(|v| v.parse::<u64>().ok()) {
                        routes.insert(g, n);
                    }
                    match crate::cluster::trigger(
                        &server,
                        &cfg.jobs,
                        crate::cluster::MigrateRequest {
                            meta_group: g,
                            tenant: t,
                            op: op.to_string(),
                            start: s,
                            end: e,
                            target,
                            routes,
                        },
                    ) {
                        Ok(id) => response(202, "text/plain", &format!("{id}\n")),
                        Err(e) => response(409, "text/plain", &format!("{e}\n")),
                    }
                }
                _ => response(400, "text/plain", "need tenant, op, start, end, target\n"),
            }
        }
        #[cfg(feature = "migration")]
        ("GET", "/migrate") => {
            let id = param(query, "id").and_then(|v| v.parse::<u64>().ok());
            match id.and_then(|id| cfg.jobs.state(id)) {
                Some(crate::cluster::JobState::Running) => response(200, "text/plain", "running\n"),
                Some(crate::cluster::JobState::Done) => response(200, "text/plain", "done\n"),
                Some(crate::cluster::JobState::Failed(e)) => {
                    response(200, "text/plain", &format!("failed: {e}\n"))
                }
                None => response(404, "text/plain", "no such job\n"),
            }
        }
        ("GET", _) | ("POST", _) => response(404, "text/plain", "no such endpoint\n"),
        _ => response(405, "text/plain", "method not allowed\n"),
    };
    stream.write_all(out.as_bytes())
}

/// TLS admin connection: establish the tunnel, then serve HTTP over it with the
/// same generic handler the plaintext path uses.
#[cfg(feature = "tls")]
fn handle_tls(
    stream: TcpStream,
    tls_cfg: &crate::tls::TlsConfig,
    cfg: &AdminConfig,
    server: &Weak<Server>,
) -> io::Result<()> {
    stream.set_read_timeout(Some(cfg.io_timeout))?;
    stream.set_write_timeout(Some(cfg.io_timeout))?;
    let mut tls = crate::tls::server_handshake(stream, tls_cfg)?;
    let r = handle(&mut tls, cfg, server);
    let _ = tls.close_notify();
    r
}

fn param<'a>(query: &'a str, key: &str) -> Option<&'a str> {
    query.split('&').find_map(|kv| {
        let (k, v) = kv.split_once('=')?;
        (k == key).then_some(v)
    })
}

/// The groups this node **leads**, with their cumulative proposal count and
/// voter set. Only the leader's own view is authoritative for placement, and
/// only the leader counts client proposals, so followers report nothing here.
///
/// ```text
/// node <id>
/// hosted <groups open on this node>
/// group <group> <load> <voters,comma,separated>
/// ```
fn groups_text(node: u64, server: &Server) -> String {
    let ids = server.groups();
    let mut out = format!("node {node}\nhosted {}\n", ids.len());
    for g in ids {
        let Some(h) = server.group(g) else { continue };
        if !h.is_leader() {
            continue;
        }
        let Some(m) = h.membership() else { continue };
        let voters: Vec<String> = m.all_voters().iter().map(|v| v.to_string()).collect();
        out.push_str(&format!(
            "group {g} {} {}\n",
            h.metrics().proposals,
            voters.join(",")
        ));
    }
    out
}

/// Halted groups and why (§46 P0b): a read-only diagnostic so an operator can
/// tell a committed-prefix divergence (a safety violation to recover by hand)
/// from a storage or state-machine fault. It repairs nothing — recovery is an
/// explicit operator action (rejoin as a learner, catch up by snapshot, promote).
fn halted_text(node: u64, server: &Server) -> String {
    let mut out = format!("node {node}\n");
    let mut n = 0;
    for g in server.groups() {
        let Some(h) = server.group(g) else { continue };
        if h.running() {
            continue;
        }
        n += 1;
        let why = h
            .error()
            .map(|e| e.to_string())
            .unwrap_or_else(|| "unknown".to_string());
        out.push_str(&format!("group {g} halted: {why}\n"));
    }
    out.push_str(&format!("halted {n}\n"));
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn query_parameters_are_parsed_by_name() {
        assert_eq!(param("group=3&to=2", "to"), Some("2"));
        assert_eq!(param("to=2&group=3", "group"), Some("3"));
        assert_eq!(param("group=3", "to"), None);
        assert_eq!(param("", "group"), None);
        assert_eq!(param("group=3&group=4", "group"), Some("3"));
    }

    #[test]
    fn responses_carry_a_length_and_close() {
        let r = response(200, "text/plain", "ok\n");
        assert!(r.starts_with("HTTP/1.1 200 OK\r\n"));
        assert!(r.contains("Content-Length: 3\r\n"));
        assert!(r.contains("Connection: close\r\n"));
        assert!(r.ends_with("\r\n\r\nok\n"));
    }
}
