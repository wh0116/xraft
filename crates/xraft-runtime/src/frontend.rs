//! The client-facing request path: propose and read over TCP, from another
//! process.
//!
//! ```text
//! client ──frames──▶ reader thread ──dispatch──▶ Server::group(g).propose/read
//!                        │                              │
//!                   immediate replies            in-flight handles
//!                        │                              │
//!                        └────▶ poller/writer thread ◀───┘ ──frames──▶ client
//! ```
//!
//! # Why not the admin endpoint
//!
//! [`crate::admin`] is HTTP/1.1 and management-only. A data plane needs many
//! requests **in flight on one connection**: a closed-loop client that waits for
//! each answer caps a group's offered load at one batch, which is what keeps
//! `proposals/fsync` low no matter how fast the disk is. So every request carries
//! a `req_id`, responses may come back in any order, and one connection can keep
//! a whole group busy.
//!
//! # Framing
//!
//! The same discipline as the peer wire — `[u32 len][u32 crc32c][u8 version]`
//! then the payload, CRC covering the version byte — but a **separate tag
//! space**: a client request is not a Raft message and never enters
//! [`xraft_core::wire`]. The peer transport refuses non-members by design; a
//! client is a non-member.
//!
//! # Bounds
//!
//! Nothing here runs on a raft worker. A connection costs two threads (reader,
//! poller/writer) and is bounded like the admin endpoint: a connection cap, an
//! IO timeout, a request-size cap and an **in-flight cap**. Past the in-flight
//! cap the answer is an immediate [`Error::Overloaded`], never a blocked reader:
//! the data plane waits on consensus, and must not turn that into a wait on the
//! network.
//!
//! # State machines
//!
//! Writes are opaque bytes, so this module needs no state-machine type. A read
//! is resolved by a [`ReadFn`] the host supplies, which keeps the runtime
//! state-machine agnostic — the same rule the store layer follows.
#![forbid(unsafe_code)]

pub mod conn;
pub mod mux;
#[cfg(feature = "tls")]
mod tls_io;

use std::collections::HashMap;
use std::io::{self, BufWriter, Read as IoRead, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::mpsc::{channel, Receiver, Sender};
use std::sync::{Arc, Mutex, Weak};
use std::thread::JoinHandle;
use std::time::Duration;

use xraft_core::crc32c::crc32c;
use xraft_core::{Command, CommandId, Error, Result, StateMachine};

use crate::{Proposal, Read, Server};

pub use conn::{Conn, Response};
pub use mux::{Mux, Outgoing};

/// Version of the client framing. Bumped only when the layout changes.
pub const CLIENT_VERSION: u8 = 1;
/// `[u32 len][u32 crc32c]`.
pub const HEADER: usize = 8;

pub const TAG_PING: u8 = 1;
pub const TAG_PONG: u8 = 2;
pub const TAG_PROPOSE: u8 = 3;
pub const TAG_COMMITTED: u8 = 4;
pub const TAG_READ: u8 = 5;
pub const TAG_VALUE: u8 = 6;
pub const TAG_FAILED: u8 = 7;
/// Forwarded variants (§39): a node relaying a client request to the leader's
/// frontend. The receiver must not forward again — one hop bounds the loop.
pub const TAG_PROPOSE_FWD: u8 = 8;
pub const TAG_READ_FWD: u8 = 9;
/// Session-carrying propose (§46): each command carries a `(client, seq)` so a
/// retry executes once. Separate tags keep the plain path byte-identical and let
/// an old server refuse exactly-once explicitly instead of silently dropping it.
pub const TAG_PROPOSE_SESSION: u8 = 10;
pub const TAG_PROPOSE_SESSION_FWD: u8 = 11;

/// Resolve a read key against a group's machine. Runs on the apply thread.
pub type ReadFn = Arc<dyn Fn(&dyn StateMachine, &[u8]) -> Result<Option<Vec<u8>>> + Send + Sync>;

/// Dynamically resolve a node's frontend address for forwarding (§47). Returns
/// `None` when the node is unknown. Implementations should cache internally so a
/// call on the forwarding path is cheap (e.g. a local read of the meta member
/// directory, refreshed only when stale).
pub type DiscoverFn = Arc<dyn Fn(u64) -> Option<SocketAddr> + Send + Sync>;

#[derive(Clone)]
pub struct FrontendConfig {
    pub listen: SocketAddr,
    /// Connections served at once; further ones are dropped.
    pub max_connections: usize,
    /// Read and write timeout of one connection.
    pub io_timeout: Duration,
    /// Cap on one request frame, version byte and tag included.
    pub max_request_bytes: usize,
    /// Requests in flight per connection. Past it the answer is `Overloaded`.
    pub max_inflight: usize,
    pub read: ReadFn,
    /// Forward a request that lands on a follower to the leader's frontend
    /// instead of answering `NotLeader` (§39). Opt-in; needs `peer_frontends`.
    pub forward: bool,
    /// node id → that node's frontend address, for forwarding. Empty disables
    /// forwarding even when `forward` is set, unless `discover` is provided.
    pub peer_frontends: HashMap<u64, SocketAddr>,
    /// Dynamic peer frontend discovery (§47), consulted when a node is absent
    /// from `peer_frontends`. Enables forwarding without static peer config.
    pub discover: Option<DiscoverFn>,
    /// Serve the endpoint inside a TLS tunnel (`tls` feature). `None` keeps the
    /// plaintext path. Forwarding to peers uses the same config when set.
    #[cfg(feature = "tls")]
    pub tls: Option<crate::tls::TlsConfig>,
}

impl Default for FrontendConfig {
    fn default() -> Self {
        FrontendConfig {
            listen: "127.0.0.1:0".parse().expect("addr"),
            max_connections: 64,
            io_timeout: Duration::from_secs(5),
            max_request_bytes: 1 << 20,
            max_inflight: 4096,
            // No machine type is assumed: a host that only writes can leave
            // this refusing every read rather than pretend to serve them.
            read: Arc::new(|_, _| {
                Err(Error::InvalidConfig(
                    "this endpoint serves writes only: no read resolver was configured".into(),
                ))
            }),
            forward: false,
            peer_frontends: HashMap::new(),
            discover: None,
            #[cfg(feature = "tls")]
            tls: None,
        }
    }
}

/// Node-to-node frontend connections used for forwarding (§39). One pooled
/// [`Mux`] per peer, dialed lazily and rebuilt when it dies. The peer count is
/// small (a cluster), so this is a handful of connections, not a per-client cost.
struct ForwardPool {
    peers: HashMap<u64, SocketAddr>,
    conns: Mutex<HashMap<u64, Arc<Mux>>>,
    io_timeout: Duration,
    discover: Option<DiscoverFn>,
    #[cfg(feature = "tls")]
    tls: Option<crate::tls::TlsConfig>,
}

impl ForwardPool {
    fn new(
        peers: HashMap<u64, SocketAddr>,
        io_timeout: Duration,
        discover: Option<DiscoverFn>,
    ) -> Self {
        ForwardPool {
            peers,
            conns: Mutex::new(HashMap::new()),
            io_timeout,
            discover,
            #[cfg(feature = "tls")]
            tls: None,
        }
    }

    /// Resolve a peer's frontend address: the static map first, then dynamic
    /// discovery (§47). Resolved outside the connection lock so a discovery
    /// refresh never blocks other forwards.
    fn addr(&self, node: u64) -> Option<SocketAddr> {
        if let Some(a) = self.peers.get(&node) {
            return Some(*a);
        }
        (self.discover.as_ref()?)(node)
    }

    /// The connection to `node`, dialing first time or after a failure. `None`
    /// if the node is unknown or cannot be reached right now.
    fn get(&self, node: u64) -> Option<Arc<Mux>> {
        let addr = self.addr(node)?;
        let mut conns = self.conns.lock().unwrap();
        if let Some(m) = conns.get(&node) {
            if !m.is_dead() {
                return Some(m.clone());
            }
        }
        #[cfg(feature = "tls")]
        let m = if let Some(tc) = &self.tls {
            Mux::connect_tls(addr, self.io_timeout, tc).ok()?
        } else {
            Mux::connect(addr, self.io_timeout).ok()?
        };
        #[cfg(not(feature = "tls"))]
        let m = Mux::connect(addr, self.io_timeout).ok()?;
        let m = Arc::new(m);
        conns.insert(node, m.clone());
        Some(m)
    }
}

/// A running request endpoint. Dropping it stops accepting.
pub struct Frontend {
    addr: SocketAddr,
    stop: Arc<AtomicBool>,
    accept: Mutex<Option<JoinHandle<()>>>,
}

impl Frontend {
    /// Serve `server` until dropped: the endpoint holds a `Weak`, so it never
    /// keeps the process alive.
    pub fn start(cfg: FrontendConfig, server: Arc<Server>) -> io::Result<Self> {
        let listener = TcpListener::bind(cfg.listen)?;
        let addr = listener.local_addr()?;
        listener.set_nonblocking(true)?;
        let stop = Arc::new(AtomicBool::new(false));
        let live = Arc::new(AtomicUsize::new(0));
        let weak = Arc::downgrade(&server);
        // One forwarding pool shared by every connection (§39), only when
        // forwarding is enabled and peers are known.
        let pool = (cfg.forward && (!cfg.peer_frontends.is_empty() || cfg.discover.is_some()))
            .then(|| {
                #[cfg_attr(not(feature = "tls"), allow(unused_mut))]
                let mut p = ForwardPool::new(
                    cfg.peer_frontends.clone(),
                    cfg.io_timeout,
                    cfg.discover.clone(),
                );
                #[cfg(feature = "tls")]
                {
                    p.tls = cfg.tls.clone();
                }
                Arc::new(p)
            });
        let accept = {
            let stop = stop.clone();
            std::thread::Builder::new()
                .name("xraft-frontend".into())
                .spawn(move || accept_loop(listener, cfg, weak, stop, live, pool))?
        };
        Ok(Frontend {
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

impl Drop for Frontend {
    fn drop(&mut self) {
        self.shutdown();
    }
}

fn accept_loop(
    listener: TcpListener,
    cfg: FrontendConfig,
    server: Weak<Server>,
    stop: Arc<AtomicBool>,
    live: Arc<AtomicUsize>,
    pool: Option<Arc<ForwardPool>>,
) {
    let cfg = Arc::new(cfg);
    while !stop.load(Ordering::SeqCst) {
        if server.strong_count() == 0 {
            return;
        }
        let (stream, _) = match listener.accept() {
            Ok(x) => x,
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                std::thread::sleep(Duration::from_millis(2));
                continue;
            }
            Err(_) => return,
        };
        if live.load(Ordering::SeqCst) >= cfg.max_connections {
            // Refuse rather than queue: a client that cannot get in should
            // find another node, not wait behind this one's backlog.
            drop(stream);
            std::thread::sleep(Duration::from_millis(2));
            continue;
        }
        // An accepted socket inherits the listener's non-blocking mode on
        // Windows. Without this the reader spins on WouldBlock instead of
        // waiting for bytes, and a write can fail the same way.
        if stream.set_nonblocking(false).is_err() {
            continue;
        }
        let Some(server) = server.upgrade() else {
            return;
        };
        live.fetch_add(1, Ordering::SeqCst);
        let cfg = cfg.clone();
        let stop = stop.clone();
        let conn_live = live.clone();
        let pool = pool.clone();
        #[cfg(feature = "tls")]
        let tls_cfg = cfg.tls.clone();
        let spawned = std::thread::Builder::new()
            .name("xraft-frontend-conn".into())
            .spawn(move || {
                // TLS-first: the handshake runs on the connection thread so a
                // slow or malicious peer cannot stall `accept`.
                #[cfg(feature = "tls")]
                let r = if let Some(tc) = &tls_cfg {
                    serve_tls_connection(cfg, server, stream, stop, pool, tc)
                } else {
                    serve_connection(cfg, server, stream, stop, pool)
                };
                #[cfg(not(feature = "tls"))]
                let r = serve_connection(cfg, server, stream, stop, pool);
                let _ = r;
                conn_live.fetch_sub(1, Ordering::SeqCst);
            });
        if spawned.is_err() {
            live.fetch_sub(1, Ordering::SeqCst);
        }
    }
}

// ---------------------------------------------------------------------------
// Framing
// ---------------------------------------------------------------------------

/// Append one frame: `[u32 len][u32 crc][u8 version][u8 tag][body]`. `len` and
/// the CRC cover the version byte and the tag, so a frame cannot be re-versioned
/// or re-tagged in flight.
pub(crate) fn put_frame(out: &mut Vec<u8>, tag: u8, body: &[u8]) {
    let at = out.len();
    let len = (2 + body.len()) as u32;
    out.extend_from_slice(&len.to_le_bytes());
    out.extend_from_slice(&[0u8; 4]);
    out.push(CLIENT_VERSION);
    out.push(tag);
    out.extend_from_slice(body);
    let crc = crc32c(&out[at + HEADER..]);
    out[at + 4..at + 8].copy_from_slice(&crc.to_le_bytes());
}

pub(crate) fn put_u32(out: &mut Vec<u8>, v: u32) {
    out.extend_from_slice(&v.to_le_bytes());
}

pub(crate) fn put_u64(out: &mut Vec<u8>, v: u64) {
    out.extend_from_slice(&v.to_le_bytes());
}

pub(crate) fn put_bytes(out: &mut Vec<u8>, v: &[u8]) {
    put_u32(out, v.len() as u32);
    out.extend_from_slice(v);
}

/// Cursor over a frame body. Every read is bounds-checked: a malformed request
/// must fail the request, never panic a handler.
pub(crate) struct Body<'a> {
    b: &'a [u8],
    at: usize,
}

impl<'a> Body<'a> {
    pub(crate) fn new(b: &'a [u8]) -> Self {
        Body { b, at: 0 }
    }

    fn take(&mut self, n: usize) -> Result<&'a [u8]> {
        if self.at + n > self.b.len() {
            return Err(Error::Protocol("truncated client frame".into()));
        }
        let s = &self.b[self.at..self.at + n];
        self.at += n;
        Ok(s)
    }

    pub(crate) fn u8(&mut self) -> Result<u8> {
        Ok(self.take(1)?[0])
    }

    pub(crate) fn u32(&mut self) -> Result<u32> {
        Ok(u32::from_le_bytes(self.take(4)?.try_into().unwrap()))
    }

    pub(crate) fn u64(&mut self) -> Result<u64> {
        Ok(u64::from_le_bytes(self.take(8)?.try_into().unwrap()))
    }

    pub(crate) fn bytes(&mut self) -> Result<Vec<u8>> {
        let n = self.u32()? as usize;
        Ok(self.take(n)?.to_vec())
    }

    pub(crate) fn done(&self) -> Result<()> {
        if self.at == self.b.len() {
            Ok(())
        } else {
            Err(Error::Protocol("trailing bytes in client frame".into()))
        }
    }
}

/// Streaming frame decoder over arbitrary chunk boundaries.
pub(crate) struct Decoder {
    buf: Vec<u8>,
    start: usize,
    cap: usize,
}

impl Decoder {
    fn new(cap: usize) -> Self {
        Decoder {
            buf: Vec::new(),
            start: 0,
            cap,
        }
    }

    fn push(&mut self, data: &[u8]) {
        if self.start > 0 && self.start == self.buf.len() {
            self.buf.clear();
            self.start = 0;
        }
        self.buf.extend_from_slice(data);
    }

    /// The next complete frame's tag and body, or `None` when more bytes are
    /// needed. A bad length, version or CRC is a protocol error: the caller
    /// drops the connection.
    fn next_frame(&mut self) -> Result<Option<(u8, Vec<u8>)>> {
        let avail = self.buf.len() - self.start;
        if avail < HEADER + 2 {
            return Ok(None);
        }
        let h = &self.buf[self.start..self.start + HEADER];
        let len = u32::from_le_bytes(h[..4].try_into().unwrap()) as usize;
        let crc = u32::from_le_bytes(h[4..8].try_into().unwrap());
        if len < 2 || len > self.cap {
            return Err(Error::Protocol(format!("client frame length {len}")));
        }
        if avail < HEADER + len {
            // Compaction so a long-lived connection does not grow without bound.
            if self.start > 0 {
                self.buf.drain(..self.start);
                self.start = 0;
            }
            return Ok(None);
        }
        let payload = &self.buf[self.start + HEADER..self.start + HEADER + len];
        if payload[0] != CLIENT_VERSION {
            return Err(Error::Protocol(format!("client version {}", payload[0])));
        }
        if crc32c(payload) != crc {
            return Err(Error::Protocol("client frame crc".into()));
        }
        let tag = payload[1];
        let body = payload[2..].to_vec();
        self.start += HEADER + len;
        Ok(Some((tag, body)))
    }
}

// ---------------------------------------------------------------------------
// Requests and responses
// ---------------------------------------------------------------------------

pub(crate) enum Request {
    Ping(u64),
    Propose {
        id: u64,
        group: u64,
        batch: Vec<Vec<u8>>,
    },
    /// Exactly-once propose (§46): every command carries a session id.
    ProposeSession {
        id: u64,
        group: u64,
        cmds: Vec<(CommandId, Vec<u8>)>,
    },
    Read {
        id: u64,
        group: u64,
        key: Vec<u8>,
        stale: bool,
    },
}

impl Request {
    fn decode(tag: u8, body: &[u8]) -> Result<Request> {
        let mut b = Body::new(body);
        let r = match tag {
            TAG_PING => Request::Ping(b.u64()?),
            TAG_PROPOSE | TAG_PROPOSE_FWD => {
                let id = b.u64()?;
                let group = b.u64()?;
                let n = b.u32()? as usize;
                if n == 0 {
                    return Err(Error::InvalidConfig("empty proposal batch".into()));
                }
                let mut batch = Vec::with_capacity(n);
                for _ in 0..n {
                    batch.push(b.bytes()?);
                }
                Request::Propose { id, group, batch }
            }
            TAG_PROPOSE_SESSION | TAG_PROPOSE_SESSION_FWD => {
                let id = b.u64()?;
                let group = b.u64()?;
                let n = b.u32()? as usize;
                if n == 0 {
                    return Err(Error::InvalidConfig("empty proposal batch".into()));
                }
                let mut cmds = Vec::with_capacity(n);
                for _ in 0..n {
                    let cid = CommandId {
                        client: b.u64()?,
                        seq: b.u64()?,
                    };
                    cmds.push((cid, b.bytes()?));
                }
                Request::ProposeSession { id, group, cmds }
            }
            TAG_READ | TAG_READ_FWD => Request::Read {
                id: b.u64()?,
                group: b.u64()?,
                key: b.bytes()?,
                stale: b.u8()? != 0,
            },
            _ => return Err(Error::Protocol(format!("client tag {tag}"))),
        };
        b.done()?;
        Ok(r)
    }

    fn id(&self) -> u64 {
        match self {
            Request::Ping(id)
            | Request::Propose { id, .. }
            | Request::ProposeSession { id, .. }
            | Request::Read { id, .. } => *id,
        }
    }
}

/// A stable wire code per error variant, so a client rebuilds the same
/// [`Error`] it would have seen in process — including the leader hint that
/// lets it redirect without a discovery round trip.
fn error_code(e: &Error) -> (u8, u64) {
    match e {
        Error::NotLeader { leader_hint } => (1, leader_hint.unwrap_or(0)),
        Error::NotStarted => (2, 0),
        Error::ProposalDropped => (3, 0),
        Error::Overloaded => (4, 0),
        Error::Storage(_) => (5, 0),
        Error::OutOfRange { index } => (6, *index),
        Error::InvalidConfig(_) => (7, 0),
        Error::StateMachine(_) => (8, 0),
        Error::Protocol(_) => (9, 0),
        Error::ConfChangePending => (10, 0),
        Error::ChecksumMismatch => (11, 0),
        Error::Invariant(_) => (12, 0),
    }
}

pub(crate) fn error_from(code: u8, hint: u64, msg: String) -> Error {
    let hint = (hint != 0).then_some(hint);
    match code {
        1 => Error::NotLeader { leader_hint: hint },
        2 => Error::NotStarted,
        3 => Error::ProposalDropped,
        4 => Error::Overloaded,
        5 => Error::Storage(msg),
        6 => Error::OutOfRange {
            index: hint.unwrap_or(0),
        },
        7 => Error::InvalidConfig(msg),
        8 => Error::StateMachine(msg),
        9 => Error::Protocol(msg),
        10 => Error::ConfChangePending,
        11 => Error::ChecksumMismatch,
        12 => Error::Invariant(msg),
        _ => Error::Protocol(format!("unknown client error code {code}")),
    }
}

fn failed(out: &mut Vec<u8>, id: u64, e: &Error) {
    let (code, hint) = error_code(e);
    let msg = e.to_string();
    let mut body = Vec::with_capacity(21 + msg.len());
    put_u64(&mut body, id);
    body.push(code);
    put_u64(&mut body, hint);
    put_bytes(&mut body, msg.as_bytes());
    put_frame(out, TAG_FAILED, &body);
}

// ---------------------------------------------------------------------------
// One connection
// ---------------------------------------------------------------------------

enum Kind {
    Proposal(Proposal),
    Read(Read<Result<Option<Vec<u8>>>>),
    /// A request forwarded to the leader's frontend (§39); the leader's answer
    /// is re-framed with this client's original req_id when it arrives.
    Forwarded(Outgoing),
}

/// A leader's response to a forwarded request, as a completion to re-frame.
fn response_to_done(r: Response) -> Done {
    match r {
        Response::Committed(_, ok) => Done::Proposal(Ok(ok)),
        Response::Value(_, index, value) => Done::Read(Ok((Ok(value), index))),
        Response::Failed(_, e) => Done::Proposal(Err(e)),
        Response::Pong(_) => Done::Proposal(Err(Error::Protocol("unexpected pong".into()))),
    }
}

/// A completion as it arrives, before it is framed.
enum Done {
    Proposal(Result<crate::ProposalOk>),
    Read(Result<(Result<Option<Vec<u8>>>, u64)>),
}

struct Pending {
    id: u64,
    kind: Kind,
    /// Framed answer, kept when a blocking wait produced it so the next poll
    /// does not have to receive twice.
    ready: Option<Vec<u8>>,
}

impl Pending {
    fn new(id: u64, kind: Kind) -> Self {
        Pending {
            id,
            kind,
            ready: None,
        }
    }

    fn encode(&self, d: Done) -> Vec<u8> {
        let mut out = Vec::with_capacity(64);
        match d {
            Done::Proposal(Ok(ok)) => {
                let mut body = Vec::with_capacity(33);
                put_u64(&mut body, self.id);
                put_u64(&mut body, ok.first_index);
                put_u64(&mut body, ok.last_index);
                put_u64(&mut body, ok.term);
                body.push(u8::from(ok.duplicate));
                put_frame(&mut out, TAG_COMMITTED, &body);
            }
            Done::Proposal(Err(e)) => failed(&mut out, self.id, &e),
            Done::Read(Ok((Ok(value), index))) => {
                let mut body = Vec::with_capacity(18);
                put_u64(&mut body, self.id);
                put_u64(&mut body, index);
                match value {
                    Some(v) => {
                        body.push(1);
                        put_bytes(&mut body, &v);
                    }
                    None => body.push(0),
                }
                put_frame(&mut out, TAG_VALUE, &body);
            }
            Done::Read(Ok((Err(e), _))) => failed(&mut out, self.id, &e),
            Done::Read(Err(e)) => failed(&mut out, self.id, &e),
        }
        out
    }

    /// The response frame if this request has completed, without blocking.
    fn poll(&mut self, out: &mut Vec<u8>) -> bool {
        if self.ready.is_none() {
            let got = match &self.kind {
                Kind::Proposal(p) => p.try_recv().map(Done::Proposal),
                Kind::Read(r) => r.try_recv().map(Done::Read),
                Kind::Forwarded(o) => o.try_recv().map(|r| match r {
                    Ok(resp) => response_to_done(resp),
                    Err(e) => Done::Proposal(Err(Error::Storage(format!("forward failed: {e}")))),
                }),
            };
            if let Some(d) = got {
                self.ready = Some(self.encode(d));
            }
        }
        match self.ready.take() {
            Some(b) => {
                out.extend_from_slice(&b);
                true
            }
            None => false,
        }
    }

    /// Block up to `d` on this request. The wait is on the completion itself,
    /// so an answer is picked up the moment it is signalled — a sleep-based
    /// poll would add the platform's timer granularity (≈15 ms on Windows) to
    /// every request instead.
    fn wait(&mut self, d: Duration) {
        if self.ready.is_some() {
            return;
        }
        let got = match &self.kind {
            Kind::Proposal(p) => p.recv_timeout(d).map(Done::Proposal),
            Kind::Read(r) => r.recv_timeout(d).map(Done::Read),
            Kind::Forwarded(o) => o.recv_timeout(d).ok().map(response_to_done),
        };
        if let Some(d) = got {
            self.ready = Some(self.encode(d));
        }
    }
}

/// What the reader hands the writer: new work, or a reply it produced itself.
enum Event {
    Pending(Pending),
    Reply(Vec<u8>),
}

/// What the reader shares with the writer. Only the reader owns the sender, so
/// its exit disconnects the channel and wakes the writer at once.
struct Shared {
    events: Sender<Event>,
    inflight: Arc<AtomicUsize>,
    reader_done: Arc<AtomicBool>,
    /// Node-to-node forwarding pool (§39); `None` when forwarding is disabled.
    forward: Option<Arc<ForwardPool>>,
}

fn serve_connection(
    cfg: Arc<FrontendConfig>,
    server: Arc<Server>,
    stream: TcpStream,
    stop: Arc<AtomicBool>,
    pool: Option<Arc<ForwardPool>>,
) -> io::Result<()> {
    stream.set_nodelay(true)?;
    stream.set_read_timeout(Some(cfg.io_timeout))?;
    stream.set_write_timeout(Some(cfg.io_timeout))?;
    let rd = stream.try_clone()?;
    let wr = BufWriter::with_capacity(64 << 10, stream);
    let (tx, rx) = channel::<Event>();
    let inflight = Arc::new(AtomicUsize::new(0));
    let reader_done = Arc::new(AtomicBool::new(false));
    let shared = Shared {
        events: tx,
        inflight: inflight.clone(),
        reader_done: reader_done.clone(),
        forward: pool,
    };
    let reader = {
        let cfg = cfg.clone();
        let stop = stop.clone();
        std::thread::Builder::new()
            .name("xraft-frontend-read".into())
            .spawn(move || read_loop(cfg, server, rd, shared, stop))?
    };
    let r = poll_loop(&cfg, wr, rx, inflight, reader_done, &stop);
    let _ = reader.join();
    r
}

/// The poller/writer half of a connection, generic over the writer so the
/// plaintext (`BufWriter<TcpStream>`) and TLS (shared-lock) paths run the same
/// completion loop. It never reads the socket: the reader thread owns inbound.
fn poll_loop<W: Write>(
    cfg: &FrontendConfig,
    mut wr: W,
    rx: Receiver<Event>,
    inflight: Arc<AtomicUsize>,
    reader_done: Arc<AtomicBool>,
    stop: &AtomicBool,
) -> io::Result<()> {
    let mut live: Vec<Pending> = Vec::new();
    let mut out = Vec::with_capacity(64 << 10);
    loop {
        let mut did = false;
        while let Ok(ev) = rx.try_recv() {
            match ev {
                Event::Reply(bytes) => wr.write_all(&bytes)?,
                Event::Pending(p) => live.push(p),
            }
            did = true;
        }
        let mut i = 0;
        while i < live.len() {
            out.clear();
            if live[i].poll(&mut out) {
                live.swap_remove(i);
                inflight.fetch_sub(1, Ordering::SeqCst);
                wr.write_all(&out)?;
                did = true;
            } else {
                i += 1;
            }
        }
        if did {
            wr.flush()?;
            continue;
        }
        if stop.load(Ordering::SeqCst) {
            break;
        }
        if reader_done.load(Ordering::SeqCst) && live.is_empty() {
            break;
        }
        // Nothing ready: wait for a signal rather than poll on a timer. With
        // work in flight the oldest request is the next likely completion, so
        // wait on it; the bound keeps a stuck head from holding the rest.
        match live.first_mut() {
            Some(p) => p.wait(Duration::from_millis(20)),
            None => match rx.recv_timeout(cfg.io_timeout) {
                Ok(Event::Reply(bytes)) => {
                    wr.write_all(&bytes)?;
                    // Nothing else may follow on this connection: a lone reply
                    // must reach the client now, not sit in the buffer waiting
                    // for more traffic to flush it.
                    wr.flush()?;
                }
                Ok(Event::Pending(p)) => live.push(p),
                Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {}
                Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => break,
            },
        }
    }
    wr.flush()
}

/// TLS connection: the tunnel cannot be split, so reader and poller share one
/// non-blocking `Arc<Mutex<TlsStream>>` (see `tls_io`). The completion loop is
/// the same `poll_loop` the plaintext path uses.
#[cfg(feature = "tls")]
fn serve_tls_connection(
    cfg: Arc<FrontendConfig>,
    server: Arc<Server>,
    stream: TcpStream,
    stop: Arc<AtomicBool>,
    pool: Option<Arc<ForwardPool>>,
    tls_cfg: &crate::tls::TlsConfig,
) -> io::Result<()> {
    stream.set_nodelay(true)?;
    stream.set_read_timeout(Some(cfg.io_timeout))?;
    stream.set_write_timeout(Some(cfg.io_timeout))?;
    let mut tls = crate::tls::server_handshake(stream, tls_cfg)?;
    // Non-blocking so neither thread holds the lock across a wait.
    tls.socket_mut().set_read_timeout(None)?;
    tls.socket_mut().set_write_timeout(None)?;
    tls.socket_mut().set_nonblocking(true)?;
    let tls = Arc::new(Mutex::new(tls));
    let rd = tls_io::TlsReader::new(tls.clone());
    let wr = tls_io::TlsWriter::new(tls.clone());
    let (tx, rx) = channel::<Event>();
    let inflight = Arc::new(AtomicUsize::new(0));
    let reader_done = Arc::new(AtomicBool::new(false));
    let shared = Shared {
        events: tx,
        inflight: inflight.clone(),
        reader_done: reader_done.clone(),
        forward: pool,
    };
    let reader = {
        let cfg = cfg.clone();
        let stop = stop.clone();
        std::thread::Builder::new()
            .name("xraft-frontend-read".into())
            .spawn(move || read_loop(cfg, server, rd, shared, stop))?
    };
    let r = poll_loop(&cfg, wr, rx, inflight, reader_done, &stop);
    let _ = reader.join();
    // Orderly TLS shutdown before the socket closes (best-effort).
    let _ = tls.lock().unwrap().close_notify();
    r
}

fn read_loop<R: IoRead>(
    cfg: Arc<FrontendConfig>,
    server: Arc<Server>,
    mut rd: R,
    shared: Shared,
    stop: Arc<AtomicBool>,
) {
    let mut dec = Decoder::new(cfg.max_request_bytes);
    let mut buf = vec![0u8; 64 << 10];
    let mut out = Vec::with_capacity(4 << 10);
    while !stop.load(Ordering::SeqCst) {
        let n = match rd.read(&mut buf) {
            Ok(0) => break,
            Ok(n) => n,
            Err(e)
                if e.kind() == io::ErrorKind::WouldBlock
                    || e.kind() == io::ErrorKind::TimedOut
                    || e.kind() == io::ErrorKind::Interrupted =>
            {
                continue;
            }
            Err(_) => break,
        };
        dec.push(&buf[..n]);
        loop {
            match dec.next_frame() {
                Ok(Some((tag, body))) => {
                    out.clear();
                    dispatch(&cfg, &server, tag, &body, &shared, &mut out);
                    if !out.is_empty()
                        && shared
                            .events
                            .send(Event::Reply(std::mem::take(&mut out)))
                            .is_err()
                    {
                        shared.reader_done.store(true, Ordering::SeqCst);
                        return;
                    }
                }
                Ok(None) => break,
                // A malformed frame desynchronises the stream: nothing after it
                // can be trusted, so the connection goes.
                Err(_) => {
                    shared.reader_done.store(true, Ordering::SeqCst);
                    return;
                }
            }
        }
    }
    shared.reader_done.store(true, Ordering::SeqCst);
}

fn dispatch(
    cfg: &FrontendConfig,
    server: &Server,
    tag: u8,
    body: &[u8],
    shared: &Shared,
    out: &mut Vec<u8>,
) {
    let req = match Request::decode(tag, body) {
        Ok(r) => r,
        Err(e) => {
            // The id may be unreadable; 0 tells the client the stream is bad.
            let id = Body::new(body).u64().unwrap_or(0);
            failed(out, id, &e);
            return;
        }
    };
    let id = req.id();
    let (group, stale) = match &req {
        Request::Ping(_) => {
            let mut b = Vec::with_capacity(8);
            put_u64(&mut b, id);
            put_frame(out, TAG_PONG, &b);
            return;
        }
        Request::Propose { group, .. } | Request::ProposeSession { group, .. } => (*group, false),
        Request::Read { group, stale, .. } => (*group, *stale),
    };
    if shared.inflight.load(Ordering::SeqCst) >= cfg.max_inflight {
        failed(out, id, &Error::Overloaded);
        return;
    }
    let Some(h) = server.group(group) else {
        // Not hosted here. Hint 0 sends the client back to discovery.
        failed(out, id, &Error::NotStarted);
        return;
    };
    // Forward only at the edge (§39): a request received via forwarding (FWD
    // tag) is never forwarded again, so a leader change cannot create a loop —
    // at most one hop. Correctly-routed traffic (we lead) takes the local path
    // with zero forwarding overhead.
    let is_fwd = matches!(
        tag,
        TAG_PROPOSE_FWD | TAG_PROPOSE_SESSION_FWD | TAG_READ_FWD
    );
    let leader = h.leader_id();
    let fwd = if cfg.forward && !is_fwd && leader != Some(h.id()) {
        leader.and_then(|n| shared.forward.as_ref().and_then(|p| p.get(n)))
    } else {
        None
    };
    match req {
        Request::Propose { batch, .. } => {
            if let Some(m) = fwd {
                match m.propose_fwd(group, &batch) {
                    Ok(o) => {
                        shared.inflight.fetch_add(1, Ordering::SeqCst);
                        let _ = shared
                            .events
                            .send(Event::Pending(Pending::new(id, Kind::Forwarded(o))));
                    }
                    // Could not reach the leader: tell the client to redirect.
                    Err(_) => failed(
                        out,
                        id,
                        &Error::NotLeader {
                            leader_hint: leader,
                        },
                    ),
                }
            } else {
                match h.propose_batch(batch) {
                    Ok(p) => {
                        shared.inflight.fetch_add(1, Ordering::SeqCst);
                        let _ = shared
                            .events
                            .send(Event::Pending(Pending::new(id, Kind::Proposal(p))));
                    }
                    Err(e) => failed(out, id, &e),
                }
            }
        }
        Request::ProposeSession { cmds, .. } => {
            if let Some(m) = fwd {
                match m.propose_session_fwd(group, &cmds) {
                    Ok(o) => {
                        shared.inflight.fetch_add(1, Ordering::SeqCst);
                        let _ = shared
                            .events
                            .send(Event::Pending(Pending::new(id, Kind::Forwarded(o))));
                    }
                    Err(_) => failed(
                        out,
                        id,
                        &Error::NotLeader {
                            leader_hint: leader,
                        },
                    ),
                }
            } else {
                let commands = cmds
                    .into_iter()
                    .map(|(cid, data)| Command::session(cid, data))
                    .collect();
                match h.propose_commands(commands) {
                    Ok(p) => {
                        shared.inflight.fetch_add(1, Ordering::SeqCst);
                        let _ = shared
                            .events
                            .send(Event::Pending(Pending::new(id, Kind::Proposal(p))));
                    }
                    Err(e) => failed(out, id, &e),
                }
            }
        }
        Request::Read { key, .. } => {
            if let Some(m) = fwd {
                match m.read_fwd(group, &key, stale) {
                    Ok(o) => {
                        shared.inflight.fetch_add(1, Ordering::SeqCst);
                        let _ = shared
                            .events
                            .send(Event::Pending(Pending::new(id, Kind::Forwarded(o))));
                    }
                    Err(_) => failed(
                        out,
                        id,
                        &Error::NotLeader {
                            leader_hint: leader,
                        },
                    ),
                }
            } else {
                let read = cfg.read.clone();
                let r = if stale {
                    h.read_stale(move |sm| read(sm, &key))
                } else {
                    h.read(move |sm| read(sm, &key))
                };
                match r {
                    Ok(r) => {
                        shared.inflight.fetch_add(1, Ordering::SeqCst);
                        let _ = shared
                            .events
                            .send(Event::Pending(Pending::new(id, Kind::Read(r))));
                    }
                    Err(e) => failed(out, id, &e),
                }
            }
        }
        Request::Ping(_) => unreachable!("handled above"),
    }
}
