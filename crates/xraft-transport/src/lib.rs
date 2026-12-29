//! TCP transport on std threads.
//!
//! # Topology
//!
//! Every node listens on one port and keeps at most one connection per peer.
//! Exactly one side of each pair dials — the node with the **lower id** — so
//! simultaneous connects can never produce duplicate connections. Each
//! connection has a reader thread (decode frames → `sink`) and a writer thread
//! (drain the peer's bounded outbox → encode → one `write_all` per batch).
//! The dialing side reconnects with exponential back-off; the accepting side
//! just waits for the next dial.
//!
//! # Groups
//!
//! A process may host many Raft groups. All of them share the one connection
//! it has with each peer: outbound messages are `(group, message)` pairs
//! encoded as [`Wire::Group`], and inbound ones reach the sink with their
//! group id. Thread and socket counts depend on the peer count only, never on
//! the group count, and heartbeats of every group fall into the same write.
//! [`Transport::send`] is `send_group(0, ..)`.
//!
//! # Back-pressure
//!
//! `send` never blocks: the per-peer outbox is a bounded channel, and a full
//! outbox drops the message. A slow peer therefore stalls its own writer in
//! `write`, which fills its outbox, which drops — never the raft thread.
//! Inbound, readers block on a bounded channel to the raft thread, so TCP
//! windowing propagates the raft thread's load back to the peer.
//!
//! # Failures
//!
//! Any framing error (CRC, length, version) closes the connection. A peer that
//! is not in the configured membership, or one that dials when it should be
//! accepting, is rejected at handshake.
#![forbid(unsafe_code)]

pub mod tls;

use std::collections::{HashMap, HashSet, VecDeque};
use std::io::{self, BufReader, ErrorKind, Read, Write};
use std::net::{Shutdown, SocketAddr, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::mpsc::{sync_channel, Receiver, RecvTimeoutError, SyncSender, TrySendError};
use std::sync::{Arc, Mutex, RwLock};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use xraft_core::message::Message;
use xraft_core::wire::{
    encode_frame_at, FrameDecoder, Wire, WIRE_VERSION_MIN, WIRE_VERSION_NEGOTIATE,
};
use xraft_core::{Backoff, SendStatus, Transport};

/// Where decoded inbound messages go: `(group, message)`. Blocking is allowed:
/// it is how a slow raft worker applies back-pressure to the peer.
pub type Sink = Box<dyn Fn(u64, Message) -> bool + Send + Sync>;

#[derive(Debug, Clone)]
pub struct TcpTransportConfig {
    pub dial_timeout: Duration,
    pub handshake_timeout: Duration,
    /// Initial reconnect delay; doubles up to `max_backoff`.
    pub connect_backoff: Duration,
    pub max_backoff: Duration,
    /// Messages a peer's outbox may hold before `send` starts dropping.
    pub outbox_capacity: usize,
    /// Bulk messages (snapshot chunks) a peer's outbox may hold. Kept far below
    /// `outbox_capacity` so a snapshot flood cannot evict heartbeats, and so the
    /// queued bytes are bounded by this × the snapshot chunk size. A dropped
    /// chunk is retransmitted by the snapshot window's RTO.
    pub bulk_outbox_capacity: usize,
    /// Writer coalesces at most this many messages / bytes per `write_all`.
    pub write_batch_max_msgs: usize,
    pub write_batch_max_bytes: usize,
    /// Bulk bytes per `write_all`. The control plane's worst wait is one
    /// in-progress write, so this bounds it: without a cap a 4 MiB batch is
    /// 320 ms on a 100 Mbps link — longer than an election timeout. A single
    /// chunk larger than the budget still goes whole (messages are not split).
    pub write_batch_max_bulk_bytes: usize,
    /// Sustained bulk (snapshot slice) byte rate per peer connection, bytes/s.
    /// `0` (the default) is unlimited — the window and the per-write quota are
    /// then the only bounds, as before. A positive value adds a token bucket
    /// on the writer: the long-run slice rate is exactly this value, while
    /// control messages are never held back by it. One connection carries all
    /// groups' slices to a peer, so this caps their combined WAN bandwidth.
    pub bulk_rate_bytes_per_sec: u64,
    pub read_buf: usize,
    /// Wire versions this node speaks. Pinning both ends to
    /// [`xraft_core::wire::WIRE_VERSION_MIN`] makes it behave exactly like a
    /// deployed node of that version — the operator's safety belt for a
    /// two-phase rollout, and how a mixed-version cluster is tested.
    pub wire_min_version: u8,
    pub wire_max_version: u8,
    /// Build identity announced in the v6 handshake, so an operator can see
    /// which nodes have been upgraded.
    pub build: String,
    /// How long a peer's discovered capability is trusted. A peer may be
    /// upgraded or rolled back while we run, so the answer expires.
    pub capability_ttl: Duration,
    /// Opt-in TLS (`tls` feature). `Some` wraps every peer connection in rustls
    /// before the xraft handshake; `None` (the default) is plaintext. A TLS
    /// cluster is homogeneous by operator configuration, so dial skips the
    /// plaintext capability probe and uses the configured version range.
    #[cfg(feature = "tls")]
    pub tls: Option<tls::TlsConfig>,
}

impl Default for TcpTransportConfig {
    fn default() -> Self {
        TcpTransportConfig {
            dial_timeout: Duration::from_secs(3),
            handshake_timeout: Duration::from_secs(3),
            connect_backoff: Duration::from_millis(50),
            max_backoff: Duration::from_secs(2),
            outbox_capacity: xraft_core::DEFAULT_CAPACITY,
            bulk_outbox_capacity: 64,
            write_batch_max_msgs: 512,
            write_batch_max_bytes: 4 << 20,
            write_batch_max_bulk_bytes: 256 << 10,
            bulk_rate_bytes_per_sec: 0,
            read_buf: 256 << 10,
            wire_min_version: xraft_core::wire::WIRE_VERSION_MIN,
            wire_max_version: xraft_core::wire::WIRE_VERSION_MAX,
            build: env!("CARGO_PKG_VERSION").to_string(),
            capability_ttl: Duration::from_secs(30),
            #[cfg(feature = "tls")]
            tls: None,
        }
    }
}

/// Everything about the live connection of one peer, behind one lock so that
/// "tear down connection N" and "install connection N+1" cannot interleave.
#[derive(Default)]
struct Conn {
    generation: u64,
    /// Wire version negotiated for this connection. Lives and dies with the
    /// generation: a reconnect renegotiates.
    version: u8,
    outbox: Option<SyncSender<(u64, Message)>>,
    /// Bulk messages queued on this connection, counted so a flood of snapshot
    /// chunks can never use up the outbox the control plane needs. Shared with
    /// the writer, which decrements as it takes them out.
    bulk: Arc<AtomicUsize>,
    stream: Option<TcpStream>,
}

struct Peer {
    addr: SocketAddr,
    conn: Mutex<Conn>,
}

/// What a peer told us it can speak, and when. Expires so an upgrade or a
/// rollback while we run is picked up.
#[derive(Debug, Clone)]
struct Capability {
    min: u8,
    max: u8,
    build: String,
    at: Instant,
}

/// A peer's discovered wire capability, for the operator's view of a rollout.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PeerVersion {
    pub id: u64,
    /// Version the live connection negotiated, if there is one.
    pub negotiated: Option<u8>,
    /// Newest version the peer says it speaks.
    pub peer_max: u8,
    pub build: String,
}

struct Inner {
    self_id: u64,
    cfg: TcpTransportConfig,
    /// Capability per peer, learned out of band. A failed probe is recorded as
    /// "oldest version only": that is the conservative answer, and it works
    /// with both old and new peers.
    caps: Mutex<HashMap<u64, Capability>>,
    /// Grows at runtime through [`TcpTransport::add_peer`] when the cluster
    /// adds a member. Reads (every `send`) take the read lock, clone the
    /// `Arc`, and release it before any IO; inserts are rare.
    peers: RwLock<HashMap<u64, Arc<Peer>>>,
    sink: Sink,
    blocked: Mutex<HashSet<u64>>,
    shutdown: AtomicBool,
    /// Taken (dropped) on stop so `accept` fails immediately.
    listener: Mutex<Option<TcpListener>>,
    threads: Mutex<Vec<JoinHandle<()>>>,
}

impl Inner {
    fn is_shutdown(&self) -> bool {
        self.shutdown.load(Ordering::SeqCst)
    }

    fn is_blocked(&self, id: u64) -> bool {
        self.blocked.lock().unwrap().contains(&id)
    }

    fn peer(&self, id: u64) -> Option<Arc<Peer>> {
        self.peers.read().unwrap().get(&id).cloned()
    }

    /// Tear down the peer's current connection. Wakes its reader (socket
    /// shutdown) and its writer (outbox dropped).
    fn disconnect(&self, id: u64) {
        if let Some(p) = self.peer(id) {
            p.disconnect();
        }
    }

    /// Disconnect only if `generation` is still the live connection: an old
    /// connection's exit must never tear down its replacement.
    fn disconnect_if_older(&self, id: u64, generation: u64) {
        if let Some(p) = self.peer(id) {
            p.disconnect_if_older(generation);
        }
    }

    fn install(
        &self,
        id: u64,
        outbox: SyncSender<(u64, Message)>,
        stream: &TcpStream,
        version: u8,
    ) -> io::Result<(u64, Arc<AtomicUsize>)> {
        let peer = self
            .peer(id)
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "unconfigured peer"))?;
        peer.install(outbox, stream, version, || self.is_shutdown())
    }

    fn stop(&self) {
        let already = self.shutdown.swap(true, Ordering::SeqCst);
        trace_log(format!(
            "[net] node {} stop(): already={already} threads={}",
            self.self_id,
            self.threads.lock().unwrap().len()
        ));
        if already {
            return;
        }
        *self.listener.lock().unwrap() = None;
        let ids: Vec<u64> = self.peers.read().unwrap().keys().copied().collect();
        for id in ids {
            self.disconnect(id);
        }
        let threads = std::mem::take(&mut *self.threads.lock().unwrap());
        trace_log(format!(
            "[net] node {}: joining {} net threads",
            self.self_id,
            threads.len()
        ));
        for (i, h) in threads.into_iter().enumerate() {
            let _ = h.join();
            trace_log(format!(
                "[net] node {}: net thread {i} joined",
                self.self_id
            ));
        }
    }
    fn spawn(&self, name: &'static str, f: impl FnOnce() + Send + 'static) -> io::Result<()> {
        let h = thread::Builder::new().name(name.into()).spawn(f)?;
        self.threads.lock().unwrap().push(h);
        Ok(())
    }
}

impl Peer {
    fn disconnect(&self) {
        let mut conn = self.conn.lock().unwrap();
        conn.outbox = None;
        if let Some(s) = conn.stream.take() {
            let _ = s.shutdown(Shutdown::Both);
        }
    }

    /// Disconnect only if `generation` is still the live connection.
    fn disconnect_if_older(&self, generation: u64) {
        let mut conn = self.conn.lock().unwrap();
        if conn.generation == generation {
            conn.outbox = None;
            if let Some(s) = conn.stream.take() {
                let _ = s.shutdown(Shutdown::Both);
            }
        }
    }

    /// Register a live connection. The shutdown flag is read *under* the
    /// connection lock: a connection that completes its handshake while
    /// `stop` is running would otherwise never be torn down — `stop` has
    /// already disconnected every peer, and the new reader would block on
    /// `read` until the peer closes, which it does only after this node has
    /// finished shutting down. Either the install sees the flag and refuses,
    /// or it completes first and `stop`'s disconnect, which follows the flag,
    /// tears the new connection down.
    fn install(
        &self,
        outbox: SyncSender<(u64, Message)>,
        stream: &TcpStream,
        version: u8,
        is_shutdown: impl Fn() -> bool,
    ) -> io::Result<(u64, Arc<AtomicUsize>)> {
        let control = stream.try_clone()?;
        let mut conn = self.conn.lock().unwrap();
        if is_shutdown() {
            return Err(io::Error::new(
                io::ErrorKind::NotConnected,
                "transport shut down",
            ));
        }
        // Replace whatever was there: drop the old outbox (its writer exits),
        // then shut the old socket down (its reader exits) outside the lock.
        conn.outbox = None;
        let old_stream = conn.stream.replace(control);
        conn.outbox = Some(outbox);
        // The old connection's queued bulk died with its outbox.
        conn.bulk = Arc::new(AtomicUsize::new(0));
        let bulk = conn.bulk.clone();
        conn.version = version;
        conn.generation += 1;
        let generation = conn.generation;
        drop(conn);
        if let Some(s) = old_stream {
            let _ = s.shutdown(Shutdown::Both);
        }
        Ok((generation, bulk))
    }

    fn is_connected(&self) -> bool {
        self.conn.lock().unwrap().outbox.is_some()
    }

    fn generation(&self) -> u64 {
        self.conn.lock().unwrap().generation
    }

    /// Enqueue without blocking. `None` means "no connection / full".
    fn try_send(&self, group: u64, msg: Message, bulk_max: usize) -> Option<Message> {
        let conn = self.conn.lock().unwrap();
        let Some(tx) = conn.outbox.as_ref() else {
            return Some(msg);
        };
        let bulk = is_bulk(&msg);
        if bulk && conn.bulk.load(Ordering::Relaxed) >= bulk_max {
            return Some(msg);
        }
        match tx.try_send((group, msg)) {
            Ok(()) => {
                if bulk {
                    conn.bulk.fetch_add(1, Ordering::Relaxed);
                }
                None
            }
            Err(TrySendError::Full((_, m))) | Err(TrySendError::Disconnected((_, m))) => Some(m),
        }
    }
}

/// The data plane: a snapshot slice is the only message that carries bulk bytes.
/// Everything else is control — heartbeats, votes, read indexes, acks — and is
/// written ahead of it.
fn is_bulk(msg: &Message) -> bool {
    matches!(msg, Message::SnapshotChunk { .. })
}

fn bulk_bytes(msg: &Message) -> usize {
    match msg {
        Message::SnapshotChunk { data, .. } => data.len(),
        _ => 0,
    }
}

/// A bound but not yet running transport. Bind all nodes first so peers can be
/// configured with each other's actual addresses (useful with port 0).
pub struct BoundTransport {
    listener: TcpListener,
    self_id: u64,
    cfg: TcpTransportConfig,
}

impl BoundTransport {
    pub fn bind(self_id: u64, listen: SocketAddr, cfg: TcpTransportConfig) -> io::Result<Self> {
        let listener = TcpListener::bind(listen)?;
        Ok(BoundTransport {
            listener,
            self_id,
            cfg,
        })
    }

    /// The bound address, so other nodes can be pointed here before start.
    pub fn local_addr(&self) -> SocketAddr {
        self.listener.local_addr().expect("bound listener")
    }

    /// Spawn the listener, dialers and per-connection threads. The sink is
    /// called from reader threads; returning `false` tells the reader its
    /// consumer is gone and the connection should close.
    pub fn start(self, peers: Vec<(u64, SocketAddr)>, sink: Sink) -> io::Result<Arc<TcpTransport>> {
        let mut map = HashMap::new();
        for (id, addr) in peers {
            map.insert(
                id,
                Arc::new(Peer {
                    addr,
                    conn: Mutex::new(Conn::default()),
                }),
            );
        }
        let inner = Arc::new(Inner {
            self_id: self.self_id,
            cfg: self.cfg,
            caps: Mutex::new(HashMap::new()),
            peers: RwLock::new(map),
            sink,
            blocked: Mutex::new(HashSet::new()),
            shutdown: AtomicBool::new(false),
            listener: Mutex::new(Some(self.listener)),
            threads: Mutex::new(Vec::new()),
        });
        inner.spawn("xraft-net-accept", {
            let inner = inner.clone();
            move || accept_loop(inner)
        })?;
        // The lower id dials, so we dial every peer with a higher id and
        // accept from every peer with a lower one.
        let ids: Vec<u64> = inner
            .peers
            .read()
            .unwrap()
            .keys()
            .copied()
            .filter(|id| *id > inner.self_id)
            .collect();
        for id in ids {
            inner.spawn("xraft-net-dial", {
                let inner = inner.clone();
                move || dial_loop(inner, id)
            })?;
        }
        Ok(Arc::new(TcpTransport { inner }))
    }
}

pub struct TcpTransport {
    inner: Arc<Inner>,
}

impl TcpTransport {
    /// Tear down a live connection to `id` and refuse new ones until
    /// [`TcpTransport::unblock_peer`]. Test hook for partitions.
    pub fn block_peer(&self, id: u64) {
        self.inner.blocked.lock().unwrap().insert(id);
        self.inner.disconnect(id);
    }

    pub fn unblock_peer(&self, id: u64) {
        self.inner.blocked.lock().unwrap().remove(&id);
    }

    pub fn is_connected(&self, id: u64) -> bool {
        self.inner.peer(id).is_some_and(|p| p.is_connected())
    }

    /// What each peer can speak, and what the live connection settled on. This
    /// is how an operator tells whether a rolling upgrade has finished: every
    /// peer reporting the new maximum means the cluster has converged.
    ///
    /// Only peers whose capability has been discovered appear. A node that
    /// accepts but never dials (the higher id of a pair) learns the version from
    /// the handshake instead, which shows up as `negotiated`.
    pub fn peer_versions(&self) -> Vec<PeerVersion> {
        let caps = self.inner.caps.lock().unwrap();
        let peers = self.inner.peers.read().unwrap();
        let mut out: Vec<PeerVersion> = peers
            .iter()
            .map(|(id, p)| {
                let conn = p.conn.lock().unwrap();
                let cap = caps.get(id);
                PeerVersion {
                    id: *id,
                    negotiated: conn.outbox.is_some().then_some(conn.version),
                    peer_max: cap.map(|c| c.max).unwrap_or(WIRE_VERSION_MIN),
                    build: cap.map(|c| c.build.clone()).unwrap_or_default(),
                }
            })
            .collect();
        out.sort_by_key(|v| v.id);
        out
    }

    /// Add a peer after start — what a membership change needs before the
    /// leader may replicate to the new server. Idempotent: a peer that is
    /// already configured only has its address refreshed (the connection, if
    /// any, is left alone). The lower id dials, so a dial loop is spawned only
    /// when `id > self_id`; otherwise our accept loop will pick up its dial.
    pub fn add_peer(&self, id: u64, addr: SocketAddr) -> io::Result<()> {
        if id == self.inner.self_id {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "cannot add self as a peer",
            ));
        }
        if self.inner.is_shutdown() {
            return Err(io::Error::new(
                io::ErrorKind::NotConnected,
                "transport shut down",
            ));
        }
        let fresh = Arc::new(Peer {
            addr,
            conn: Mutex::new(Conn::default()),
        });
        let dial = {
            let mut peers = self.inner.peers.write().unwrap();
            if peers.contains_key(&id) {
                // Already configured: keep its address and connection.
                return Ok(());
            }
            let dial = id > self.inner.self_id;
            peers.insert(id, fresh);
            dial
        };
        if dial {
            self.inner.spawn("xraft-net-dial", {
                let inner = self.inner.clone();
                move || dial_loop(inner, id)
            })?;
        }
        Ok(())
    }
}

impl Drop for TcpTransport {
    fn drop(&mut self) {
        self.inner.stop();
    }
}

impl Transport for TcpTransport {
    fn send(&self, msg: Message) -> SendStatus {
        self.send_group(0, msg)
    }

    /// Every group shares the peer's one connection and one outbox, so the
    /// writer's batch may hold messages of several groups in one `write_all`.
    fn send_group(&self, group: u64, msg: Message) -> SendStatus {
        if self.inner.is_shutdown() || self.inner.is_blocked(msg.to()) {
            return SendStatus::Dropped;
        }
        let Some(peer) = self.inner.peer(msg.to()) else {
            return SendStatus::Dropped;
        };
        match peer.try_send(group, msg, self.inner.cfg.bulk_outbox_capacity) {
            None => SendStatus::Queued,
            Some(_) => SendStatus::Dropped,
        }
    }

    fn shutdown(&self) {
        self.inner.stop();
    }

    fn peer_version(&self, node_id: u64) -> Option<u8> {
        let peer = self.inner.peer(node_id)?;
        let conn = peer.conn.lock().unwrap();
        conn.outbox.as_ref().map(|_| conn.version)
    }
}

// ---------------------------------------------------------------------------
// Threads
// ---------------------------------------------------------------------------

fn accept_loop(inner: Arc<Inner>) {
    let listener = inner
        .listener
        .lock()
        .unwrap()
        .as_ref()
        .and_then(|l| l.try_clone().ok());
    let Some(listener) = listener else {
        return;
    };
    if listener.set_nonblocking(true).is_err() {
        return;
    }
    loop {
        if inner.is_shutdown() {
            return;
        }
        match listener.accept() {
            Ok((stream, _)) => {
                let inner = inner.clone();
                // Handshake + service run on their own thread so a slow or
                // malicious peer cannot stall `accept`.
                let _ = thread::Builder::new()
                    .name("xraft-net-conn".into())
                    .spawn(move || {
                        let _ = handle_accepted(inner, stream);
                    });
            }
            Err(e) if e.kind() == ErrorKind::WouldBlock => {
                thread::sleep(Duration::from_millis(20));
            }
            Err(_) => {
                thread::sleep(Duration::from_millis(20));
            }
        }
    }
}

fn handle_accepted(inner: Arc<Inner>, mut stream: TcpStream) -> io::Result<()> {
    // On Windows the accepted socket inherits the listener's non-blocking mode;
    // our reader and writer threads rely on blocking IO.
    stream.set_nonblocking(false)?;
    stream.set_nodelay(true)?;
    stream.set_read_timeout(Some(inner.cfg.handshake_timeout))?;
    stream.set_write_timeout(Some(inner.cfg.handshake_timeout))?;
    #[cfg(feature = "tls")]
    if let Some(tls_cfg) = &inner.cfg.tls {
        // TLS-first: the tunnel is established before any xraft bytes, so the
        // hello/negotiate and every data frame travel encrypted.
        let mut tls = tls::server_handshake(stream, tls_cfg)?;
        let (peer_id, version, probe) = handshake_exchange(&mut tls, &inner)?;
        if probe {
            let _ = tls.into_socket().shutdown(Shutdown::Both);
            return Ok(());
        }
        tls.socket().set_read_timeout(None)?;
        tls.socket().set_write_timeout(None)?;
        serve_tls_connection(inner, peer_id, tls, version);
        return Ok(());
    }
    let (peer_id, version, probe) = handshake_exchange(&mut stream, &inner)?;
    if probe {
        let _ = stream.shutdown(Shutdown::Both);
        return Ok(());
    }
    stream.set_read_timeout(None)?;
    stream.set_write_timeout(None)?;
    let _ = serve_connection(inner, peer_id, stream, version).join();
    Ok(())
}

/// The wire handshake over an established stream (plaintext or TLS): read the
/// peer's hello/probe, answer a capability probe, enforce membership, and reply
/// with our negotiated range. Returns `(peer_id, version, is_probe)`. The caller
/// closes a probe connection or serves a data connection.
fn handshake_exchange<S: Read + Write>(
    stream: &mut S,
    inner: &Inner,
) -> io::Result<(u64, u8, bool)> {
    let (w, version) = read_handshake(stream, &inner.cfg)?;
    let (peer_id, probe) = match w {
        Wire::Hello(id) => (id, false),
        Wire::Negotiate { id, .. } => (id, false),
        Wire::Probe { id, .. } => (id, true),
        _ => return Err(io::Error::new(io::ErrorKind::InvalidData, "expected hello")),
    };
    if probe {
        // Capability question on a throwaway connection: answer with our range
        // and close. Nothing is installed, so the data connection is untouched.
        //
        // Answered *before* the membership check below: a node that is still
        // starting has its port bound but no peers registered, and refusing the
        // probe there makes the prober read the reset as "this peer is legacy".
        // It would then dial at the old version, the connection would succeed
        // once we are up, and a healthy connection is never re-negotiated — the
        // link stays on the old version for the rest of the rollout.
        let mut buf = Vec::new();
        encode_frame_at(
            inner.cfg.wire_max_version,
            &Wire::Negotiate {
                id: inner.self_id,
                min: inner.cfg.wire_min_version,
                max: inner.cfg.wire_max_version,
                build: inner.cfg.build.clone(),
            },
            &mut buf,
        )
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))?;
        stream.write_all(&buf)?;
        return Ok((peer_id, version, true));
    }
    // Only the lower id dials, so an accepted hello must come from a lower id
    // that is part of our membership.
    if peer_id >= inner.self_id
        || inner.peer(peer_id).is_none()
        || inner.is_blocked(peer_id)
        || inner.is_shutdown()
    {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "peer rejected",
        ));
    }
    let mut buf = Vec::new();
    let reply = if version >= WIRE_VERSION_NEGOTIATE {
        Wire::Negotiate {
            id: inner.self_id,
            min: inner.cfg.wire_min_version,
            max: inner.cfg.wire_max_version,
            build: inner.cfg.build.clone(),
        }
    } else {
        Wire::Hello(inner.self_id)
    };
    encode_frame_at(version, &reply, &mut buf)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))?;
    stream.write_all(&buf)?;
    Ok((peer_id, version, false))
}

/// The reconnect backoff for one dial loop: the shared equal-jitter discipline
/// (§37), seeded per `(node, peer)` so distinct loops de-synchronize instead of
/// retrying a restarted leader in lockstep (a thundering herd at scale). Seeded,
/// not system entropy, so a schedule stays reproducible.
fn dial_backoff(cfg: &TcpTransportConfig, self_id: u64, peer_id: u64) -> Backoff {
    let seed =
        self_id.wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ peer_id.wrapping_mul(0x2545_F491_4F6C_DD1D);
    Backoff::new(cfg.connect_backoff, cfg.max_backoff, seed)
}

fn dial_loop(inner: Arc<Inner>, peer_id: u64) {
    let mut backoff = dial_backoff(&inner.cfg, inner.self_id, peer_id);
    loop {
        if inner.is_shutdown() {
            return;
        }
        if inner.is_blocked(peer_id) {
            thread::sleep(Duration::from_millis(20));
            continue;
        }
        let Some(peer) = inner.peer(peer_id) else {
            // Removed from the configuration while this dial loop was running.
            return;
        };
        match establish(&inner, peer_id, peer.addr) {
            Ok(()) => {
                backoff.reset();
                // The connection ended, so the peer may have been upgraded or
                // rolled back while it was up. Forget what it told us: the next
                // dial must ask again rather than reuse an answer that a
                // restart has invalidated.
                inner.caps.lock().unwrap().remove(&peer_id);
                // Avoid a tight loop against a peer that accepts then drops.
                thread::sleep(Duration::from_millis(20));
            }
            Err(_) => {
                // Equal jitter: half deterministic, half random, doubling to the
                // cap. De-synchronizes concurrent retriers; never a tight loop.
                thread::sleep(backoff.next_wait());
            }
        }
    }
}

/// Dial a peer and serve its connection until it ends. TLS (when configured)
/// runs a single non-blocking IO thread; plaintext keeps the two-thread model.
fn establish(inner: &Arc<Inner>, peer_id: u64, addr: SocketAddr) -> io::Result<()> {
    #[cfg(feature = "tls")]
    if let Some(tls_cfg) = &inner.cfg.tls {
        let (stream, version) = dial_tls(inner, peer_id, addr, tls_cfg)?;
        serve_tls_connection(inner.clone(), peer_id, stream, version);
        return Ok(());
    }
    let (stream, version) = dial(inner, peer_id, addr)?;
    let _ = serve_connection(inner.clone(), peer_id, stream, version).join();
    Ok(())
}

/// Ask a peer which wire versions it speaks, on a connection of its own.
///
/// A deployed v5 node refuses any other envelope version, refuses trailing
/// bytes in `Hello` and refuses unknown tags, so capability cannot be announced
/// in band without being refused. Probing separately keeps the data connection
/// untouched. A refused v6 probe is confirmed at the floor version (§48): a
/// positive v5 Hello answer means legacy; no answer means unreachable, so the
/// dial is retried rather than pinned to the floor.
/// What a capability probe learned. The distinction that matters is between
/// "the peer is legacy" and "we learned nothing": dialing at the floor version
/// on no evidence pins the link to the old version for the life of the
/// connection, and a healthy connection is never re-negotiated.
enum Probed {
    Known(Capability),
    /// Reachable, but it did not answer negotiation: it speaks only the floor.
    Legacy,
    /// Could not reach it. The peer may be mid-restart at a *newer* version.
    Unreachable,
}

fn probe_capability(inner: &Inner, peer_id: u64, addr: SocketAddr) -> Probed {
    let mut s = match TcpStream::connect_timeout(&addr, inner.cfg.dial_timeout) {
        Ok(s) => s,
        Err(_) => return Probed::Unreachable,
    };
    if s.set_nonblocking(false).is_err()
        || s.set_nodelay(true).is_err()
        || s.set_read_timeout(Some(inner.cfg.handshake_timeout))
            .is_err()
        || s.set_write_timeout(Some(inner.cfg.handshake_timeout))
            .is_err()
    {
        return Probed::Unreachable;
    }
    let mut buf = Vec::new();
    if encode_frame_at(
        WIRE_VERSION_NEGOTIATE,
        &Wire::Probe {
            id: inner.self_id,
            min: inner.cfg.wire_min_version,
            max: inner.cfg.wire_max_version,
        },
        &mut buf,
    )
    .is_err()
    {
        return Probed::Unreachable;
    }
    if s.write_all(&buf).is_err() {
        return Probed::Unreachable;
    }
    let negotiated = match read_handshake(&mut s, &inner.cfg) {
        Ok((
            Wire::Negotiate {
                id,
                min,
                max,
                build,
            },
            _,
        )) if id == peer_id => Some(Capability {
            min,
            max,
            build,
            at: Instant::now(),
        }),
        _ => None,
    };
    let _ = s.shutdown(Shutdown::Both);
    if let Some(c) = negotiated {
        return Probed::Known(c);
    }
    // The v6 probe was refused (or answered unexpectedly). Confirm legacy
    // positively at the floor version (§48) rather than inferring it from an
    // orderly close: a live legacy peer answers a v5 Hello even if it refused
    // the v6 probe early with a reset. A peer mid-restart at a newer version
    // fails to connect here (or answers negotiation), so it is not mistaken for
    // legacy and pinned to the floor.
    if floor_hello_confirms(inner, peer_id, addr) {
        Probed::Legacy
    } else {
        Probed::Unreachable
    }
}

/// Positively confirm a peer speaks the floor version (§48): dial again and
/// exchange a v5 `Hello`. A live legacy peer answers even if it refused the v6
/// probe early (reset rather than orderly close). This runs only during
/// reconnect, so the throwaway connection it installs on the acceptor disrupts
/// no live data link; a v6 peer that transiently failed the v6 probe also
/// answers Hello here, pinning only that dial to the floor (Legacy is not
/// cached, so the next reconnect re-probes v6 and self-heals).
fn floor_hello_confirms(inner: &Inner, peer_id: u64, addr: SocketAddr) -> bool {
    let mut s = match TcpStream::connect_timeout(&addr, inner.cfg.dial_timeout) {
        Ok(s) => s,
        Err(_) => return false,
    };
    if s.set_nonblocking(false).is_err()
        || s.set_nodelay(true).is_err()
        || s.set_read_timeout(Some(inner.cfg.handshake_timeout))
            .is_err()
        || s.set_write_timeout(Some(inner.cfg.handshake_timeout))
            .is_err()
    {
        return false;
    }
    let mut buf = Vec::new();
    if encode_frame_at(WIRE_VERSION_MIN, &Wire::Hello(inner.self_id), &mut buf).is_err() {
        return false;
    }
    if s.write_all(&buf).is_err() {
        return false;
    }
    let ok =
        matches!(read_handshake(&mut s, &inner.cfg), Ok((Wire::Hello(id), _)) if id == peer_id);
    let _ = s.shutdown(Shutdown::Both);
    ok
}

/// The peer's capability, from cache when fresh. `None` means nothing was
/// learned and the dial must be retried rather than downgraded. A node that
/// cannot speak the negotiation version never probes: it has nothing to gain
/// from the answer.
fn capability(inner: &Inner, peer_id: u64, addr: SocketAddr) -> Option<Capability> {
    let floor = Capability {
        min: WIRE_VERSION_MIN,
        max: WIRE_VERSION_MIN,
        build: String::new(),
        at: Instant::now(),
    };
    if inner.cfg.wire_max_version < WIRE_VERSION_NEGOTIATE {
        return Some(floor);
    }
    if let Some(c) = inner.caps.lock().unwrap().get(&peer_id) {
        if c.at.elapsed() < inner.cfg.capability_ttl {
            return Some(c.clone());
        }
    }
    match probe_capability(inner, peer_id, addr) {
        Probed::Known(c) => {
            inner.caps.lock().unwrap().insert(peer_id, c.clone());
            Some(c)
        }
        // Neither answer is cached: a legacy peer may be upgraded and an
        // unreachable one may come back at any moment. Ask again next dial.
        Probed::Legacy => Some(floor),
        Probed::Unreachable => None,
    }
}

fn dial(inner: &Inner, peer_id: u64, addr: SocketAddr) -> io::Result<(TcpStream, u8)> {
    let cap = capability(inner, peer_id, addr).ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::NotConnected,
            format!("peer {peer_id} unreachable, capability unknown"),
        )
    })?;
    let version = inner.cfg.wire_max_version.min(cap.max);
    if version < inner.cfg.wire_min_version || version < cap.min {
        // No overlap. Forget the answer so a later attempt re-probes: the peer
        // may have been rolled back or upgraded since.
        inner.caps.lock().unwrap().remove(&peer_id);
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "no common wire version with peer {peer_id}: ours {}..={}, theirs {}..={}",
                inner.cfg.wire_min_version, inner.cfg.wire_max_version, cap.min, cap.max
            ),
        ));
    }
    let mut stream = TcpStream::connect_timeout(&addr, inner.cfg.dial_timeout)?;
    stream.set_nonblocking(false)?;
    stream.set_nodelay(true)?;
    stream.set_write_timeout(Some(inner.cfg.handshake_timeout))?;
    stream.set_read_timeout(Some(inner.cfg.handshake_timeout))?;
    let handshake = if version >= WIRE_VERSION_NEGOTIATE {
        Wire::Negotiate {
            id: inner.self_id,
            min: inner.cfg.wire_min_version,
            max: inner.cfg.wire_max_version,
            build: inner.cfg.build.clone(),
        }
    } else {
        Wire::Hello(inner.self_id)
    };
    let mut buf = Vec::new();
    encode_frame_at(version, &handshake, &mut buf)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))?;
    stream.write_all(&buf)?;
    let (reply, reply_version) = match read_handshake(&mut stream, &inner.cfg) {
        Ok(r) => r,
        Err(e) => {
            // The peer may have been rolled back since the probe. Drop the
            // cached answer so the next attempt asks again.
            inner.caps.lock().unwrap().remove(&peer_id);
            return Err(e);
        }
    };
    let id = match reply {
        Wire::Hello(id) => id,
        Wire::Negotiate { id, .. } => id,
        _ => return Err(io::Error::new(io::ErrorKind::InvalidData, "hello mismatch")),
    };
    if id != peer_id || reply_version != version {
        inner.caps.lock().unwrap().remove(&peer_id);
        return Err(io::Error::new(io::ErrorKind::InvalidData, "hello mismatch"));
    }
    stream.set_read_timeout(None)?;
    stream.set_write_timeout(None)?;
    Ok((stream, version))
}

/// Dial a peer over TLS. A TLS cluster is homogeneous by configuration, so there
/// is no plaintext capability probe (it would fail the TLS handshake anyway):
/// dial at our configured maximum and let the peer's reply confirm. The reply's
/// announced range is recorded so the operator's `peer_versions` view works.
#[cfg(feature = "tls")]
fn dial_tls(
    inner: &Inner,
    peer_id: u64,
    addr: SocketAddr,
    tls_cfg: &tls::TlsConfig,
) -> io::Result<(tls::TlsStream, u8)> {
    let version = inner.cfg.wire_max_version;
    let stream = TcpStream::connect_timeout(&addr, inner.cfg.dial_timeout)?;
    stream.set_nonblocking(false)?;
    stream.set_nodelay(true)?;
    stream.set_write_timeout(Some(inner.cfg.handshake_timeout))?;
    stream.set_read_timeout(Some(inner.cfg.handshake_timeout))?;
    let mut tls = tls::client_handshake(stream, tls_cfg)?;
    let handshake = if version >= WIRE_VERSION_NEGOTIATE {
        Wire::Negotiate {
            id: inner.self_id,
            min: inner.cfg.wire_min_version,
            max: inner.cfg.wire_max_version,
            build: inner.cfg.build.clone(),
        }
    } else {
        Wire::Hello(inner.self_id)
    };
    let mut buf = Vec::new();
    encode_frame_at(version, &handshake, &mut buf)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))?;
    tls.write_all(&buf)?;
    tls.flush()?;
    let (reply, reply_version) = read_handshake(&mut tls, &inner.cfg)?;
    if reply_version != version {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "hello mismatch"));
    }
    match reply {
        Wire::Negotiate {
            id,
            min,
            max,
            build,
        } if id == peer_id => {
            inner.caps.lock().unwrap().insert(
                peer_id,
                Capability {
                    min,
                    max,
                    build,
                    at: Instant::now(),
                },
            );
        }
        Wire::Hello(id) if id == peer_id => {}
        _ => return Err(io::Error::new(io::ErrorKind::InvalidData, "hello mismatch")),
    }
    tls.socket().set_read_timeout(None)?;
    tls.socket().set_write_timeout(None)?;
    Ok((tls, version))
}

/// Read exactly one frame: the handshake — directly from the socket, byte
/// counts derived from the frame header, so that **no** bytes beyond this frame
/// are ever consumed. A `BufReader` here would read ahead and swallow the data
/// frames the peer sends right after its hello.
///
/// Returns the frame and its envelope version: the version of the peer's
/// handshake *is* the version it chose for the connection.
fn read_handshake<S: Read>(stream: &mut S, cfg: &TcpTransportConfig) -> io::Result<(Wire, u8)> {
    let mut dec = FrameDecoder::new(cfg.wire_min_version, cfg.wire_max_version);
    let mut hdr = [0u8; xraft_core::wire::FRAME_HEADER];
    stream.read_exact(&mut hdr)?;
    let len = u32::from_le_bytes(hdr[0..4].try_into().unwrap()) as usize;
    if len == 0 || len > 1024 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "bad hello length",
        ));
    }
    let mut frame = hdr.to_vec();
    frame.resize(xraft_core::wire::FRAME_HEADER + len, 0);
    stream.read_exact(&mut frame[xraft_core::wire::FRAME_HEADER..])?;
    dec.push(&frame);
    match dec.next_frame() {
        Ok(Some(w)) => Ok((w, dec.last_version())),
        Ok(None) => Err(io::Error::new(io::ErrorKind::InvalidData, "partial hello")),
        Err(e) => Err(io::Error::new(io::ErrorKind::InvalidData, e.to_string())),
    }
}

/// How long a reader may block in one `recv` before it comes up for air.
/// `shutdown()` does not interrupt a pending read on Windows (only closing
/// the last handle does, and the reader owns one), so a torn-down connection
/// is noticed by polling the shutdown flag rather than by the read failing.
const READ_TIMEOUT: Duration = Duration::from_millis(250);
/// How long a writer may stall in one `write_all`. A peer that stops reading
/// must not pin this thread forever; the connection is dropped and Raft's
/// retransmission covers whatever was lost.
const WRITE_TIMEOUT: Duration = Duration::from_secs(5);

/// Append a diagnostics line to `XRAFT_TEST_DIR/xraft-shutdown.log` when
/// `XRAFT_SHUTDOWN_TRACE` is set; a no-op otherwise. Written to a file rather
/// than stderr because the test harness captures stderr and a hung process
/// never flushes it.
fn trace_log(msg: impl AsRef<str>) {
    use std::io::Write;
    if std::env::var("XRAFT_SHUTDOWN_TRACE").is_err() {
        return;
    }
    let dir = std::env::var("XRAFT_TEST_DIR")
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|_| std::env::temp_dir());
    if let Ok(mut f) = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(dir.join("xraft-shutdown.log"))
    {
        let _ = writeln!(f, "{}", msg.as_ref());
    }
}

/// Register a live connection, start its writer and reader, and return a
/// supervisor handle that finishes when both threads are done.
fn serve_connection(
    inner: Arc<Inner>,
    peer_id: u64,
    stream: TcpStream,
    version: u8,
) -> JoinHandle<()> {
    let (tx, rx) = sync_channel(inner.cfg.outbox_capacity);
    // Both timeouts are socket options shared by every duplicate of the
    // socket, so setting them here covers the reader and the writer alike.
    let _ = stream.set_read_timeout(Some(READ_TIMEOUT));
    let _ = stream.set_write_timeout(Some(WRITE_TIMEOUT));
    let (generation, bulk) = match inner.install(peer_id, tx, &stream, version) {
        Ok(g) => g,
        Err(_) => {
            let _ = stream.shutdown(Shutdown::Both);
            return thread::spawn(|| {});
        }
    };

    let writer = {
        let cfg = inner.cfg.clone();
        let inner = inner.clone();
        let stream = stream.try_clone().expect("clone for writer");
        thread::Builder::new()
            .name("xraft-net-write".into())
            .spawn(move || {
                writer_loop(stream, rx, bulk, &cfg, version);
                // A stalled or failed write leaves the connection useless:
                // tear it down so the reader exits instead of waiting for a
                // peer that may never speak again.
                inner.disconnect_if_older(peer_id, generation);
            })
            .expect("spawn writer")
    };
    let reader = {
        let inner = inner.clone();
        thread::Builder::new()
            .name("xraft-net-read".into())
            .spawn(move || reader_loop(inner, peer_id, generation, stream, version))
            .expect("spawn reader")
    };

    thread::Builder::new()
        .name("xraft-net-join".into())
        .spawn(move || {
            let _ = reader.join();
            // The reader saw EOF or an error: make the writer exit too, but
            // only if no newer connection has taken the slot meanwhile.
            inner.disconnect_if_older(peer_id, generation);
            let _ = writer.join();
        })
        .expect("spawn joiner")
}

/// Write the peer's traffic, control plane first.
///
/// One connection carries every group's heartbeats *and* the snapshot slices a
/// lagging follower needs. A FIFO writer lets a 4 MiB batch of slices delay a
/// heartbeat by 320 ms on a 100 Mbps link — past an election timeout, which
/// deposes the leader and restarts the transfer. So: drain what has arrived,
/// write the control messages, then spend at most `write_batch_max_bulk_bytes`
/// on slices and hold the rest for the next round, where control is checked
/// again first. The bulk quota is released only when a slice is written, so it
/// bounds the channel *and* what this loop holds back.
fn writer_loop(
    mut stream: TcpStream,
    rx: Receiver<(u64, Message)>,
    bulk: Arc<AtomicUsize>,
    cfg: &TcpTransportConfig,
    version: u8,
) {
    let mut buf = Vec::with_capacity(64 << 10);
    let mut control: VecDeque<(u64, Message)> = VecDeque::new();
    let mut slices: VecDeque<(u64, Message)> = VecDeque::new();
    let mut bucket = (cfg.bulk_rate_bytes_per_sec > 0)
        .then(|| TokenBucket::new(cfg.bulk_rate_bytes_per_sec, cfg.write_batch_max_bulk_bytes));
    loop {
        if control.is_empty() && slices.is_empty() {
            // Nothing held back: block for the next message. Polling here would
            // add a timer tick of latency to every idle wake-up.
            match rx.recv() {
                Ok(m) => split(m, &mut control, &mut slices),
                Err(_) => return, // outbox dropped: connection torn down
            }
        }
        while let Ok(m) = rx.try_recv() {
            split(m, &mut control, &mut slices);
        }

        match encode_batch(
            &mut control,
            &mut slices,
            &bulk,
            cfg,
            version,
            &mut buf,
            bucket.as_mut(),
        ) {
            Ok(true) => {}
            Ok(false) => {
                // The bucket is holding slices back. Wait for tokens, but wake
                // immediately for control traffic: the rate limit must never
                // add latency to the control plane.
                if let (Some(b), Some((_, m))) = (bucket.as_mut(), slices.front()) {
                    let wait = b.wait(bulk_bytes(m), true).max(Duration::from_micros(1));
                    match rx.recv_timeout(wait) {
                        Ok(m) => split(m, &mut control, &mut slices),
                        Err(RecvTimeoutError::Timeout) => {}
                        Err(RecvTimeoutError::Disconnected) => return,
                    }
                }
                continue;
            }
            Err(()) => return, // cannot be expressed at this version: drop the connection
        }
        if stream.write_all(&buf).is_err() {
            return;
        }
    }
}

/// Sustained byte-rate limiter for the bulk traffic of one connection.
/// Control messages never consult it. `tokens` may go negative by at most one
/// slice: a slice larger than the burst passes whole once the bucket holds
/// `min(n, burst)`, and the debt is repaid by refill, so the long-run rate is
/// exactly `rate` while the instantaneous overshoot stays bounded by
/// `burst + one slice`.
struct TokenBucket {
    rate: u64,
    burst: i64,
    tokens: i64,
    last: Instant,
}

impl TokenBucket {
    fn new(rate: u64, burst: usize) -> Self {
        let burst = burst.max(1) as i64;
        TokenBucket {
            rate,
            burst,
            tokens: burst,
            last: Instant::now(),
        }
    }

    fn refill(&mut self) {
        let now = Instant::now();
        let ns = now.duration_since(self.last).as_nanos() as u64;
        self.last = now;
        let add = ((ns as u128 * self.rate as u128) / 1_000_000_000).min(i64::MAX as u128) as i64;
        self.tokens = self.tokens.saturating_add(add).min(self.burst);
    }

    /// The first slice of a batch passes whole once the bucket holds
    /// `min(n, burst)` (messages are not split); later ones need their full
    /// size, so a batch never digs the debt deeper than one slice.
    fn may_take(&self, n: usize, first: bool) -> bool {
        let need = if first {
            (n as i64).min(self.burst)
        } else {
            n as i64
        };
        self.tokens >= need
    }

    fn take(&mut self, n: usize) {
        self.tokens -= n as i64;
    }

    /// Time until `may_take(n, first)` becomes true; zero when it already is.
    fn wait(&self, n: usize, first: bool) -> Duration {
        let need = if first {
            (n as i64).min(self.burst)
        } else {
            n as i64
        };
        let deficit = need - self.tokens;
        if deficit <= 0 {
            return Duration::ZERO;
        }
        let ns = (deficit as u128 * 1_000_000_000 / self.rate as u128) as u64;
        Duration::from_nanos(ns)
    }
}

/// Encode one batch into `buf`: control messages first, then snapshot slices up
/// to the bulk byte quota (a slice larger than the quota still goes whole as the
/// first one — messages are not split). `Ok(false)` means nothing to send;
/// `Err(())` means a message cannot be expressed at this version (drop the
/// connection). Each slice written releases one unit of the bulk quota.
fn encode_batch(
    control: &mut VecDeque<(u64, Message)>,
    slices: &mut VecDeque<(u64, Message)>,
    bulk: &AtomicUsize,
    cfg: &TcpTransportConfig,
    version: u8,
    buf: &mut Vec<u8>,
    mut bucket: Option<&mut TokenBucket>,
) -> Result<bool, ()> {
    buf.clear();
    let max_msgs = cfg.write_batch_max_msgs.max(1);
    let max_bytes = cfg.write_batch_max_bytes.max(1);
    let mut count = 0usize;
    while count < max_msgs && buf.len() < max_bytes {
        let Some(m) = control.pop_front() else { break };
        if encode_frame_at(version, &Wire::from(m), buf).is_err() {
            return Err(());
        }
        count += 1;
    }
    if let Some(b) = bucket.as_deref_mut() {
        b.refill();
    }
    let mut spent = 0usize;
    while count < max_msgs && buf.len() < max_bytes {
        let Some(m) = slices.front() else { break };
        let n = bulk_bytes(&m.1);
        if spent > 0 && spent + n > cfg.write_batch_max_bulk_bytes {
            break;
        }
        if let Some(b) = bucket.as_deref_mut() {
            if !b.may_take(n, spent == 0) {
                break;
            }
        }
        let m = slices.pop_front().expect("front");
        if encode_frame_at(version, &Wire::from(m), buf).is_err() {
            return Err(());
        }
        if let Some(b) = bucket.as_deref_mut() {
            b.take(n);
        }
        bulk.fetch_sub(1, Ordering::Relaxed);
        spent += n;
        count += 1;
    }
    Ok(!buf.is_empty())
}

fn split(
    m: (u64, Message),
    control: &mut VecDeque<(u64, Message)>,
    slices: &mut VecDeque<(u64, Message)>,
) {
    if is_bulk(&m.1) {
        slices.push_back(m);
    } else {
        control.push_back(m);
    }
}

fn reader_loop(inner: Arc<Inner>, peer_id: u64, generation: u64, stream: TcpStream, version: u8) {
    let mut reader = BufReader::with_capacity(inner.cfg.read_buf, stream);
    // Pinned to the negotiated version: a peer that changes version mid-connection
    // is a protocol error, not something to adapt to silently.
    let mut dec = FrameDecoder::pinned(version);
    let mut chunk = vec![0u8; 64 << 10];
    loop {
        // Checked between reads, because a read timeout is the only way this
        // thread reliably comes up for air on every platform.
        if inner.is_shutdown() {
            return;
        }
        // If a newer connection replaced this one, stop reading from the old one.
        if let Some(peer) = inner.peer(peer_id) {
            if peer.generation() != generation {
                return;
            }
        }
        let n = match reader.read(&mut chunk) {
            Ok(0) => return, // EOF: peer closed
            Ok(n) => n,
            // `READ_TIMEOUT` elapsed with nothing to read.
            Err(e) if e.kind() == ErrorKind::WouldBlock || e.kind() == ErrorKind::TimedOut => {
                continue
            }
            Err(_) => return,
        };
        dec.push(&chunk[..n]);
        loop {
            match dec.next_frame() {
                Ok(Some(Wire::Group { group, msg })) => {
                    if !(inner.sink)(group, msg) {
                        return; // consumer gone
                    }
                }
                // A peer that runs a single group without the envelope.
                Ok(Some(Wire::Raft(m))) => {
                    if !(inner.sink)(0, m) {
                        return; // consumer gone
                    }
                }
                // A handshake frame after the handshake is a protocol error.
                Ok(Some(Wire::Hello(_) | Wire::Negotiate { .. } | Wire::Probe { .. })) => return,
                Ok(None) => break,
                Err(_) => return, // corruption: drop the connection
            }
        }
    }
}

/// Serve a TLS connection on a single IO thread. A rustls `StreamOwned` cannot
/// be split into independent reader/writer halves (no `try_clone`), so read and
/// write share one non-blocking loop. The plaintext two-thread path is untouched.
/// The raw socket clone stored by `install` is what `disconnect` shuts down to
/// wake this loop. Runs inline on the connection thread; returns when it ends.
#[cfg(feature = "tls")]
fn serve_tls_connection(inner: Arc<Inner>, peer_id: u64, mut tls: tls::TlsStream, version: u8) {
    let (tx, rx) = sync_channel(inner.cfg.outbox_capacity);
    let sock = match tls.socket().try_clone() {
        Ok(s) => s,
        Err(_) => {
            let _ = tls.into_socket().shutdown(Shutdown::Both);
            return;
        }
    };
    let (generation, bulk) = match inner.install(peer_id, tx, &sock, version) {
        Ok(g) => g,
        Err(_) => {
            let _ = tls.into_socket().shutdown(Shutdown::Both);
            return;
        }
    };
    let _ = tls.socket_mut().set_read_timeout(None);
    let _ = tls.socket_mut().set_write_timeout(None);
    let _ = tls.socket_mut().set_nonblocking(true);
    tls_io_loop(&inner, peer_id, generation, tls, rx, bulk, version);
    inner.disconnect_if_older(peer_id, generation);
}

/// One non-blocking loop for both directions of a TLS connection. Inbound is
/// drained up to a byte budget per turn (so a snapshot flood cannot starve the
/// acks we must send), then the outbox is drained control-first under the same
/// batch quotas as the plaintext writer. When both directions are idle the loop
/// pauses briefly instead of spinning.
#[cfg(feature = "tls")]
fn tls_io_loop(
    inner: &Inner,
    peer_id: u64,
    generation: u64,
    mut tls: tls::TlsStream,
    rx: Receiver<(u64, Message)>,
    bulk: Arc<AtomicUsize>,
    version: u8,
) {
    let cfg = &inner.cfg;
    let mut dec = FrameDecoder::pinned(version);
    let mut chunk = vec![0u8; 64 << 10];
    let mut buf = Vec::with_capacity(64 << 10);
    let mut control: VecDeque<(u64, Message)> = VecDeque::new();
    let mut slices: VecDeque<(u64, Message)> = VecDeque::new();
    let mut write_stall: Option<Instant> = None;
    let mut bucket = (cfg.bulk_rate_bytes_per_sec > 0)
        .then(|| TokenBucket::new(cfg.bulk_rate_bytes_per_sec, cfg.write_batch_max_bulk_bytes));
    loop {
        if inner.is_shutdown() {
            return;
        }
        if let Some(peer) = inner.peer(peer_id) {
            if peer.generation() != generation {
                return;
            }
        }

        // --- inbound: drain available plaintext, bounded per turn ---
        let mut read_activity = false;
        let mut budget = 1usize << 20;
        loop {
            match tls.read(&mut chunk) {
                Ok(0) => return, // close_notify / EOF
                Ok(n) => {
                    read_activity = true;
                    budget = budget.saturating_sub(n);
                    dec.push(&chunk[..n]);
                    loop {
                        match dec.next_frame() {
                            Ok(Some(Wire::Group { group, msg })) => {
                                if !(inner.sink)(group, msg) {
                                    return; // consumer gone
                                }
                            }
                            Ok(Some(Wire::Raft(m))) => {
                                if !(inner.sink)(0, m) {
                                    return;
                                }
                            }
                            Ok(Some(
                                Wire::Hello(_) | Wire::Negotiate { .. } | Wire::Probe { .. },
                            )) => return,
                            Ok(None) => break,
                            Err(_) => return, // corruption: drop the connection
                        }
                    }
                    if budget == 0 {
                        break; // service outbound before reading more
                    }
                }
                Err(e) if e.kind() == ErrorKind::WouldBlock || e.kind() == ErrorKind::TimedOut => {
                    break
                }
                Err(_) => return,
            }
        }

        // --- outbound: control first, then slices within the bulk quota ---
        while let Ok(m) = rx.try_recv() {
            split(m, &mut control, &mut slices);
        }
        let mut write_activity = false;
        if !control.is_empty() || !slices.is_empty() {
            match encode_batch(
                &mut control,
                &mut slices,
                &bulk,
                cfg,
                version,
                &mut buf,
                bucket.as_mut(),
            ) {
                Ok(true) => {
                    if tls_write_all(&mut tls, &buf, &mut write_stall).is_err() {
                        return;
                    }
                    // Push any records rustls still holds so the peer sees them
                    // now rather than on the next turn. Best-effort: a full
                    // socket flushes on the next read/write.
                    let _ = tls.flush();
                    write_activity = true;
                }
                Ok(false) => write_stall = None,
                Err(()) => return,
            }
        } else {
            write_stall = None;
        }

        if !read_activity && !write_activity {
            // Idle both ways: a short pause avoids a busy spin while keeping
            // sub-millisecond wake-up for the next frame or heartbeat.
            thread::sleep(Duration::from_micros(500));
        }
    }
}

/// `write_all` for a non-blocking TLS stream. rustls buffers plaintext and masks
/// socket flush errors (they surface on the next call), so a `WouldBlock` means
/// "retry": the buffered records drain as the socket frees up. A peer that stops
/// reading must not pin this thread forever — past `WRITE_TIMEOUT` of no progress
/// the connection is dropped and Raft's retransmission covers what was lost.
#[cfg(feature = "tls")]
fn tls_write_all(
    tls: &mut tls::TlsStream,
    buf: &[u8],
    stall: &mut Option<Instant>,
) -> io::Result<()> {
    let mut off = 0;
    while off < buf.len() {
        match tls.write(&buf[off..]) {
            Ok(0) => return Err(io::Error::new(io::ErrorKind::WriteZero, "tls write zero")),
            Ok(n) => {
                off += n;
                *stall = None;
            }
            Err(e) if e.kind() == ErrorKind::WouldBlock || e.kind() == ErrorKind::TimedOut => {
                let start = *stall.get_or_insert_with(Instant::now);
                if start.elapsed() > WRITE_TIMEOUT {
                    return Err(io::Error::new(io::ErrorKind::TimedOut, "tls write stalled"));
                }
                thread::sleep(Duration::from_micros(200));
            }
            Err(e) => return Err(e),
        }
    }
    *stall = None;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::mpsc;
    use std::time::Instant;
    use xraft_core::wire::encode_frame;

    fn wait_until(mut f: impl FnMut() -> bool, what: &str) {
        let t = Instant::now();
        while !f() {
            assert!(t.elapsed() < Duration::from_secs(10), "timeout: {what}");
            thread::sleep(Duration::from_millis(5));
        }
    }

    fn hello_msg(to: u64) -> Message {
        Message::RequestVoteResp {
            term: 1,
            from: 1,
            to,
            rejected: false,
            pending_fast: Vec::new(),
        }
    }

    /// Reconnect backoff is the shared equal-jitter discipline: the first wait
    /// sits in `[base/2, base)`, growth is capped, and reset returns to the base
    /// band. Deterministic (seeded), so no timing flakiness.
    #[test]
    fn dial_backoff_equal_jitter_band_and_cap() {
        let cfg = TcpTransportConfig {
            connect_backoff: Duration::from_millis(8),
            max_backoff: Duration::from_millis(200),
            ..Default::default()
        };
        let mut b = dial_backoff(&cfg, 1, 2);
        let w = b.next_wait();
        assert!(
            w >= Duration::from_millis(4) && w < Duration::from_millis(8),
            "first wait in the equal-jitter band: {w:?}"
        );
        for _ in 0..40 {
            assert!(b.next_wait() <= Duration::from_millis(200), "cap respected");
        }
        b.reset();
        assert!(
            b.next_wait() < Duration::from_millis(8),
            "reset to base band"
        );
    }

    /// Distinct dial loops must not retry in lockstep: different peers of one
    /// node, and different nodes dialing the same peer, get different schedules.
    /// This is what prevents a synchronized reconnect herd on a restarted leader.
    #[test]
    fn dial_backoff_desynchronizes_peers_and_nodes() {
        let cfg = TcpTransportConfig {
            connect_backoff: Duration::from_millis(2),
            max_backoff: Duration::from_millis(500),
            ..Default::default()
        };
        let mut p2 = dial_backoff(&cfg, 1, 2);
        let mut p3 = dial_backoff(&cfg, 1, 3);
        assert!(
            (0..20).any(|_| p2.next_wait() != p3.next_wait()),
            "different peers must de-synchronize"
        );
        let mut n1 = dial_backoff(&cfg, 1, 2);
        let mut n5 = dial_backoff(&cfg, 5, 2);
        assert!(
            (0..20).any(|_| n1.next_wait() != n5.next_wait()),
            "different nodes must de-synchronize"
        );
        // Same (node, peer) is reproducible.
        let mut a = dial_backoff(&cfg, 1, 2);
        let mut b = dial_backoff(&cfg, 1, 2);
        for _ in 0..20 {
            assert_eq!(a.next_wait(), b.next_wait(), "same seed, same schedule");
        }
    }

    #[test]
    fn two_nodes_connect_and_deliver_in_order() {
        let cfg = TcpTransportConfig::default();
        let a = BoundTransport::bind(1, "127.0.0.1:0".parse().unwrap(), cfg.clone()).unwrap();
        let b = BoundTransport::bind(2, "127.0.0.1:0".parse().unwrap(), cfg).unwrap();
        let (a_addr, b_addr) = (a.local_addr(), b.local_addr());
        let (tx_a, rx_a) = mpsc::channel::<Message>();
        let (tx_b, rx_b) = mpsc::channel::<Message>();
        let a = a
            .start(
                vec![(2, b_addr)],
                Box::new(move |_, m| tx_a.send(m).is_ok()),
            )
            .unwrap();
        let b = b
            .start(
                vec![(1, a_addr)],
                Box::new(move |_, m| tx_b.send(m).is_ok()),
            )
            .unwrap();

        wait_until(|| a.is_connected(2) && b.is_connected(1), "connect");
        // 1 dials 2; 2 never dials 1, so 1's outbox to 2 is the dialer's.
        assert_eq!(a.send(hello_msg(2)), SendStatus::Queued);
        let got = rx_b.recv_timeout(Duration::from_secs(5)).unwrap();
        assert_eq!(got, hello_msg(2));
        assert_eq!(b.send(hello_msg(1)), SendStatus::Queued);
        let got = rx_a.recv_timeout(Duration::from_secs(5)).unwrap();
        assert_eq!(got, hello_msg(1));
    }

    /// Every group shares the peer's one connection. Traffic of several groups
    /// interleaved through `send_group` arrives with its group id, and the
    /// order within each group is the order it was sent in. `send` is group 0.
    #[test]
    fn groups_multiplex_one_connection() {
        let cfg = TcpTransportConfig::default();
        let a = BoundTransport::bind(1, "127.0.0.1:0".parse().unwrap(), cfg.clone()).unwrap();
        let b = BoundTransport::bind(2, "127.0.0.1:0".parse().unwrap(), cfg).unwrap();
        let (a_addr, b_addr) = (a.local_addr(), b.local_addr());
        let (tx_b, rx_b) = mpsc::channel::<(u64, Message)>();
        let a = a.start(vec![(2, b_addr)], Box::new(|_, _| true)).unwrap();
        let b = b
            .start(
                vec![(1, a_addr)],
                Box::new(move |g, m| tx_b.send((g, m)).is_ok()),
            )
            .unwrap();
        wait_until(|| a.is_connected(2) && b.is_connected(1), "connect");
        let groups = [0u64, 1, 7, 1 << 20, u64::MAX];
        let n = 2_000u64;
        let mut dropped = 0usize;
        for i in 0..n {
            for (k, g) in groups.iter().enumerate() {
                // Sequence number in the low bits, group slot in the high bits.
                let m = Message::AppendEntriesResp {
                    term: 1,
                    from: 1,
                    to: 2,
                    rejected: false,
                    match_index: i | ((k as u64) << 40),
                    conflict_index: 0,
                    pending_fast: Vec::new(),
                };
                let status = if *g == 0 {
                    a.send(m)
                } else {
                    a.send_group(*g, m)
                };
                if status == SendStatus::Dropped {
                    dropped += 1;
                }
            }
        }
        let mut last = [0u64; 5];
        let mut count = 0usize;
        let deadline = Instant::now() + Duration::from_secs(10);
        while count < (n as usize) * groups.len() - dropped {
            assert!(Instant::now() < deadline, "received {count}");
            let (g, m) = rx_b.recv_timeout(Duration::from_secs(5)).unwrap();
            let Message::AppendEntriesResp { match_index, .. } = m else {
                panic!("unexpected: {m:?}")
            };
            let k = groups.iter().position(|x| *x == g).unwrap();
            let seq = match_index & ((1u64 << 40) - 1);
            assert_eq!(match_index >> 40, k as u64);
            assert!(seq >= last[k], "order violated in group {g}");
            last[k] = seq;
            count += 1;
        }
    }

    /// The reader accepts both envelope shapes on one connection: a bare
    /// `Raft` frame is group 0, a `Group` frame keeps its id.
    #[test]
    fn bare_and_grouped_frames_reach_the_sink_with_their_group() {
        use std::io::Write;
        let cfg = TcpTransportConfig {
            connect_backoff: Duration::from_millis(10),
            ..Default::default()
        };
        let b = BoundTransport::bind(2, "127.0.0.1:0".parse().unwrap(), cfg).unwrap();
        let b_addr = b.local_addr();
        let dummy: SocketAddr = "127.0.0.1:9".parse().unwrap();
        let (tx, rx) = mpsc::channel::<(u64, Message)>();
        let _b = b
            .start(
                vec![(1, dummy)],
                Box::new(move |g, m| tx.send((g, m)).is_ok()),
            )
            .unwrap();
        // Handshake as node 1 (the lower id, so the accepting side takes us).
        let mut s = TcpStream::connect(b_addr).unwrap();
        let mut buf = Vec::new();
        encode_frame(&Wire::Hello(1), &mut buf);
        s.write_all(&buf).unwrap();
        let (reply, v) = read_handshake(&mut s, &TcpTransportConfig::default()).unwrap();
        assert_eq!(v, xraft_core::wire::WIRE_VERSION_MAX);
        assert!(matches!(reply, Wire::Negotiate { id: 2, .. }), "{reply:?}");
        let m1 = hello_msg(2);
        let m2 = Message::ReadIndex {
            term: 1,
            from: 1,
            to: 2,
            request_id: 9,
        };
        let mut buf = Vec::new();
        encode_frame(&Wire::Raft(m1.clone()), &mut buf);
        encode_frame(
            &Wire::Group {
                group: 5,
                msg: m2.clone(),
            },
            &mut buf,
        );
        s.write_all(&buf).unwrap();
        assert_eq!(rx.recv_timeout(Duration::from_secs(5)).unwrap(), (0, m1));
        assert_eq!(rx.recv_timeout(Duration::from_secs(5)).unwrap(), (5, m2));
    }

    #[test]
    fn batching_preserves_order_under_load() {
        let cfg = TcpTransportConfig::default();
        let a = BoundTransport::bind(1, "127.0.0.1:0".parse().unwrap(), cfg.clone()).unwrap();
        let b = BoundTransport::bind(2, "127.0.0.1:0".parse().unwrap(), cfg).unwrap();
        let (a_addr, b_addr) = (a.local_addr(), b.local_addr());
        let (tx_b, rx_b) = mpsc::channel::<Message>();
        let a = a.start(vec![(2, b_addr)], Box::new(|_, _| true)).unwrap();
        let b = b
            .start(
                vec![(1, a_addr)],
                Box::new(move |_, m| tx_b.send(m).is_ok()),
            )
            .unwrap();
        wait_until(|| a.is_connected(2), "connect");
        let n = 20_000;
        let mut dropped = 0;
        for i in 0..n {
            // Piggyback the sequence number on `match_index`.
            let m = Message::AppendEntriesResp {
                term: 1,
                from: 1,
                to: 2,
                rejected: false,
                match_index: i,
                conflict_index: 0,
                pending_fast: Vec::new(),
            };
            if a.send(m) == SendStatus::Dropped {
                dropped += 1;
            }
        }
        let mut last = 0u64;
        let mut count = 0u64;
        while count < n - dropped {
            match rx_b.recv_timeout(Duration::from_secs(10)) {
                Ok(Message::AppendEntriesResp { match_index, .. }) => {
                    assert!(match_index >= last, "order violated");
                    last = match_index;
                    count += 1;
                }
                Err(_) => panic!(
                    "received {count} of {} (dropped {dropped}); a connected {}, b connected {}; last {last}",
                    n - dropped,
                    a.is_connected(2),
                    b.is_connected(1)
                ),
                other => panic!("unexpected: {other:?}"),
            }
        }
        assert_eq!(count + dropped, n);
    }

    #[test]
    fn backpressure_drops_instead_of_blocking() {
        let cfg = TcpTransportConfig {
            outbox_capacity: 8,
            ..Default::default()
        };
        let a = BoundTransport::bind(1, "127.0.0.1:0".parse().unwrap(), cfg.clone()).unwrap();
        let b = BoundTransport::bind(2, "127.0.0.1:0".parse().unwrap(), cfg).unwrap();
        let (a_addr, b_addr) = (a.local_addr(), b.local_addr());
        let a = a.start(vec![(2, b_addr)], Box::new(|_, _| true)).unwrap();
        let b = b
            .start(
                vec![(1, a_addr)],
                Box::new(|_, _m| {
                    // A consumer that stops draining: the reader blocks inside the
                    // sink, the socket window closes, the writer blocks, the outbox
                    // fills. It gives up after a while so shutdown stays fast.
                    thread::sleep(Duration::from_secs(2));
                    false
                }),
            )
            .unwrap();
        wait_until(|| a.is_connected(2), "connect");
        // Many heartbeats with big payloads to fill socket buffers quickly.
        let entries: Vec<_> = (0..64)
            .map(|i| xraft_core::Entry::normal(i, 1, vec![0u8; 64 * 1024]))
            .collect();
        let t = Instant::now();
        let mut statuses = Vec::new();
        let mut worst = Duration::ZERO;
        for _ in 0..2000 {
            let one = Instant::now();
            statuses.push(a.send(Message::AppendEntries {
                term: 1,
                from: 1,
                to: 2,
                prev_log_index: 0,
                prev_log_term: 0,
                entries: entries.clone(),
                commit: 0,
            }));
            worst = worst.max(one.elapsed());
        }
        // What "never blocks" means: no single call waits on the peer. The
        // total is dominated by copying the payloads and moves with machine
        // load, so it is only a sanity bound against a hang.
        assert!(
            worst < Duration::from_millis(500),
            "send must never block: worst call {worst:?}"
        );
        assert!(
            t.elapsed() < Duration::from_secs(30),
            "sending did not finish: {:?}",
            t.elapsed()
        );
        assert!(
            statuses.contains(&SendStatus::Dropped),
            "a full outbox must drop"
        );
        drop((a, b));
    }

    #[test]
    fn peer_added_after_start_connects_and_delivers() {
        let cfg = TcpTransportConfig::default();
        let a = BoundTransport::bind(1, "127.0.0.1:0".parse().unwrap(), cfg.clone()).unwrap();
        let a_addr = a.local_addr();
        // Node 1 starts knowing nobody, then learns about node 2 at runtime.
        let a = a.start(vec![], Box::new(|_, _| true)).unwrap();
        let b = BoundTransport::bind(2, "127.0.0.1:0".parse().unwrap(), cfg).unwrap();
        let b_addr = b.local_addr();
        let (tx_b, rx_b) = mpsc::channel::<Message>();
        let b = b
            .start(
                vec![(1, a_addr)],
                Box::new(move |_, m| tx_b.send(m).is_ok()),
            )
            .unwrap();
        // Node 2 is up before 1 knows about it: nothing can connect yet.
        thread::sleep(Duration::from_millis(50));
        assert!(!a.is_connected(2));

        a.add_peer(2, b_addr).unwrap();
        wait_until(
            || a.is_connected(2) && b.is_connected(1),
            "connect after add_peer",
        );
        assert_eq!(a.send(hello_msg(2)), SendStatus::Queued);
        assert_eq!(
            rx_b.recv_timeout(Duration::from_secs(5)).unwrap(),
            hello_msg(2)
        );
        // Idempotent, and self is refused.
        a.add_peer(2, b_addr).unwrap();
        assert!(a.add_peer(1, b_addr).is_err());
    }

    #[test]
    fn block_peer_disconnects_and_reconnects_after_unblock() {
        let cfg = TcpTransportConfig {
            connect_backoff: Duration::from_millis(10),
            ..Default::default()
        };
        let a = BoundTransport::bind(1, "127.0.0.1:0".parse().unwrap(), cfg.clone()).unwrap();
        let b = BoundTransport::bind(2, "127.0.0.1:0".parse().unwrap(), cfg).unwrap();
        let (a_addr, b_addr) = (a.local_addr(), b.local_addr());
        let a = a.start(vec![(2, b_addr)], Box::new(|_, _| true)).unwrap();
        let _b = b.start(vec![(1, a_addr)], Box::new(|_, _| true)).unwrap();
        wait_until(|| a.is_connected(2), "connect");
        a.block_peer(2);
        assert!(!a.is_connected(2));
        assert_eq!(a.send(hello_msg(2)), SendStatus::Dropped);
        thread::sleep(Duration::from_millis(100));
        assert!(!a.is_connected(2), "blocked peer must not reconnect");
        a.unblock_peer(2);
        wait_until(|| a.is_connected(2), "reconnect after unblock");
    }

    fn chunk(offset: u64, total: u64, bytes: usize) -> Message {
        Message::SnapshotChunk {
            term: 1,
            from: 1,
            to: 2,
            meta: xraft_core::SnapshotMeta {
                index: 10,
                term: 1,
                membership: xraft_core::Membership::new(vec![1, 2], vec![]),
                crc32c: 0,
            },
            offset,
            total,
            data: Arc::from(vec![offset as u8; bytes].into_boxed_slice()),
        }
    }

    /// A snapshot flood must not delay the control plane. The receiver's sink
    /// is slow for slices — a stand-in for a slow link: it stops reading, TCP
    /// backs up and the writer blocks in `write_all`. A FIFO writer would make
    /// the heartbeat wait behind every queued slice; the priority writer lets it
    /// overtake them, and the slices still arrive in offset order.
    #[test]
    fn control_messages_overtake_a_snapshot_flood() {
        const SLICES: u64 = 48;
        const SIZE: usize = 256 << 10;
        let cfg = TcpTransportConfig::default();
        let a = BoundTransport::bind(1, "127.0.0.1:0".parse().unwrap(), cfg.clone()).unwrap();
        let b = BoundTransport::bind(2, "127.0.0.1:0".parse().unwrap(), cfg).unwrap();
        let (a_addr, b_addr) = (a.local_addr(), b.local_addr());
        let (tx_b, rx_b) = mpsc::channel::<Message>();
        let a = a.start(vec![(2, b_addr)], Box::new(|_, _| true)).unwrap();
        let _b = b
            .start(
                vec![(1, a_addr)],
                Box::new(move |_, m| {
                    if is_bulk(&m) {
                        thread::sleep(Duration::from_millis(20));
                    }
                    tx_b.send(m).is_ok()
                }),
            )
            .unwrap();
        wait_until(|| a.is_connected(2), "connect");

        let total = SLICES * SIZE as u64;
        for i in 0..SLICES {
            assert_eq!(
                a.send(chunk(i * SIZE as u64, total, SIZE)),
                SendStatus::Queued,
                "slice {i} fits the bulk quota"
            );
        }
        let t = Instant::now();
        assert_eq!(a.send(hello_msg(2)), SendStatus::Queued);
        let mut before = 0u64;
        let mut offsets = Vec::new();
        loop {
            let m = rx_b.recv_timeout(Duration::from_secs(30)).unwrap();
            match m {
                Message::SnapshotChunk { offset, .. } => {
                    offsets.push(offset);
                    before += 1;
                }
                _ => break,
            }
        }
        let latency = t.elapsed();
        assert!(
            before < SLICES,
            "the heartbeat overtook queued slices ({before} of {SLICES} went first)"
        );
        assert!(
            latency < Duration::from_millis(500),
            "control latency under a bulk flood: {latency:?}"
        );
        // The rest of the slices still arrive, in order.
        while offsets.len() < SLICES as usize {
            match rx_b.recv_timeout(Duration::from_secs(30)).unwrap() {
                Message::SnapshotChunk { offset, .. } => offsets.push(offset),
                m => panic!("unexpected message: {m:?}"),
            }
        }
        let expect: Vec<u64> = (0..SLICES).map(|i| i * SIZE as u64).collect();
        assert_eq!(offsets, expect, "slices keep their order");
        eprintln!(
            "control overtook {} of {SLICES} slices, latency {latency:?}",
            SLICES - before
        );
    }

    /// The bulk quota is separate from the outbox: a flood of slices is dropped
    /// (the window protocol retransmits) while control still gets queued.
    #[test]
    fn a_bulk_flood_cannot_evict_the_control_plane() {
        let cfg = TcpTransportConfig {
            bulk_outbox_capacity: 2,
            ..Default::default()
        };
        let a = BoundTransport::bind(1, "127.0.0.1:0".parse().unwrap(), cfg.clone()).unwrap();
        let b = BoundTransport::bind(2, "127.0.0.1:0".parse().unwrap(), cfg).unwrap();
        let (a_addr, b_addr) = (a.local_addr(), b.local_addr());
        let a = a.start(vec![(2, b_addr)], Box::new(|_, _| true)).unwrap();
        let (tx_b, rx_b) = mpsc::channel::<Message>();
        // A slow consumer of slices: the writer stalls, so the quota — not the
        // outbox — is what sheds the flood.
        let _b = b
            .start(
                vec![(1, a_addr)],
                Box::new(move |_, m| {
                    if is_bulk(&m) {
                        thread::sleep(Duration::from_millis(50));
                    }
                    tx_b.send(m).is_ok()
                }),
            )
            .unwrap();
        wait_until(|| a.is_connected(2), "connect");
        // Prove the path end to end before flooding it.
        assert_eq!(a.send(hello_msg(2)), SendStatus::Queued);
        rx_b.recv_timeout(Duration::from_secs(5)).unwrap();
        let mut dropped = 0;
        for i in 0..200u64 {
            if a.send(chunk(i, 200, 64 << 10)) == SendStatus::Dropped {
                dropped += 1;
            }
        }
        assert!(
            (1..200).contains(&dropped),
            "the bulk quota shed slices, not a dead connection: {dropped}/200"
        );
        assert!(a.is_connected(2), "the connection survived the flood");
        assert_eq!(
            a.send(hello_msg(2)),
            SendStatus::Queued,
            "control still has room"
        );
    }

    #[test]
    fn corrupt_frame_closes_the_connection() {
        use std::io::Write;
        let cfg = TcpTransportConfig {
            connect_backoff: Duration::from_millis(10),
            ..Default::default()
        };
        let b = BoundTransport::bind(2, "127.0.0.1:0".parse().unwrap(), cfg).unwrap();
        let b_addr = b.local_addr();
        let dummy: SocketAddr = "127.0.0.1:9".parse().unwrap();
        let _b = b.start(vec![(1, dummy)], Box::new(|_, _| true)).unwrap();
        // Pretend to be node 1: handshake correctly, then send garbage.
        let mut s = TcpStream::connect(b_addr).unwrap();
        let mut buf = Vec::new();
        encode_frame(&Wire::Hello(1), &mut buf);
        s.write_all(&buf).unwrap();
        let (reply, v) = read_handshake(&mut s, &TcpTransportConfig::default()).unwrap();
        assert_eq!(v, xraft_core::wire::WIRE_VERSION_MAX);
        assert!(matches!(reply, Wire::Negotiate { id: 2, .. }), "{reply:?}");
        let mut bad = Vec::new();
        encode_frame(&Wire::Hello(1), &mut bad);
        let n = bad.len();
        bad[n - 1] ^= 0xff;
        s.write_all(&bad).unwrap();
        // The server must close: our next read hits EOF.
        let mut byte = [0u8; 1];
        let t = Instant::now();
        loop {
            match s.read(&mut byte) {
                Ok(0) => break,
                Ok(_) => {}
                Err(e) if e.kind() == ErrorKind::WouldBlock || e.kind() == ErrorKind::TimedOut => {
                    thread::sleep(Duration::from_millis(5));
                }
                Err(_) => break,
            }
            assert!(
                t.elapsed() < Duration::from_secs(5),
                "connection not closed"
            );
        }
    }

    // ------------------------------------------------------------------
    // Mixed versions and rolling upgrade
    // ------------------------------------------------------------------

    fn versioned(min: u8, max: u8) -> TcpTransportConfig {
        TcpTransportConfig {
            wire_min_version: min,
            wire_max_version: max,
            capability_ttl: Duration::from_millis(100),
            ..Default::default()
        }
    }

    /// Start a dialer (id 1) and an acceptor (id 2) with the given version
    /// ranges, and return them with the acceptor's inbound channel.
    fn pair(
        dialer: TcpTransportConfig,
        acceptor: TcpTransportConfig,
    ) -> (
        Arc<TcpTransport>,
        Arc<TcpTransport>,
        mpsc::Receiver<Message>,
    ) {
        let a = BoundTransport::bind(1, "127.0.0.1:0".parse().unwrap(), dialer).unwrap();
        let b = BoundTransport::bind(2, "127.0.0.1:0".parse().unwrap(), acceptor).unwrap();
        let (a_addr, b_addr) = (a.local_addr(), b.local_addr());
        let (tx_b, rx_b) = mpsc::channel::<Message>();
        let a = a.start(vec![(2, b_addr)], Box::new(|_, _| true)).unwrap();
        let b = b
            .start(
                vec![(1, a_addr)],
                Box::new(move |_, m| tx_b.send(m).is_ok()),
            )
            .unwrap();
        (a, b, rx_b)
    }

    /// The whole point: a node that speaks 5..6 talks to a node pinned to 5, and
    /// the connection settles on 5 without either side erroring.
    #[test]
    fn a_v6_node_talks_to_a_v5_only_peer_at_v5() {
        let (a, b, rx_b) = pair(
            versioned(5, 6),
            versioned(WIRE_VERSION_MIN, WIRE_VERSION_MIN),
        );
        wait_until(|| a.is_connected(2) && b.is_connected(1), "connect at v5");
        let v = a.peer_versions();
        assert_eq!(v.len(), 1);
        assert_eq!(v[0].id, 2);
        assert_eq!(v[0].peer_max, WIRE_VERSION_MIN, "probe was refused");
        assert_eq!(v[0].negotiated, Some(WIRE_VERSION_MIN));
        assert_eq!(a.send(hello_msg(2)), SendStatus::Queued);
        assert_eq!(
            rx_b.recv_timeout(Duration::from_secs(5)).unwrap(),
            hello_msg(2)
        );
        assert_eq!(b.send(hello_msg(1)), SendStatus::Queued);
    }

    /// A probe that gets a reset and *no floor answer* learned nothing. Reading
    /// it as "the peer is legacy" is the rolling-upgrade stall: the dial then
    /// goes out at the old version, the peer — now restarted at a newer one —
    /// accepts it, and a healthy connection is never re-negotiated. Legacy must
    /// be confirmed positively (§48): here the raw listener answers no floor
    /// Hello, so the result is Unreachable, not Legacy.
    #[test]
    fn a_reset_probe_is_not_a_legacy_answer() {
        let l = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = l.local_addr().unwrap();
        let h = thread::spawn(move || {
            let (s, _) = l.accept().unwrap();
            // Close with the probe still unread: the prober sees a reset.
            drop(s);
        });
        let a = BoundTransport::bind(1, "127.0.0.1:0".parse().unwrap(), versioned(5, 6))
            .unwrap()
            .start(vec![], Box::new(|_, _| true))
            .unwrap();
        assert!(
            matches!(probe_capability(&a.inner, 2, addr), Probed::Unreachable),
            "a reset is not an answer"
        );
        assert!(
            capability(&a.inner, 2, addr).is_none(),
            "nothing learned, so the dial must be retried, not downgraded"
        );
        assert!(
            a.inner.caps.lock().unwrap().get(&2).is_none(),
            "and nothing was cached"
        );
        h.join().unwrap();
        a.shutdown();
    }

    /// §48: a legacy peer that refuses the v6 probe *early* (reset, not an
    /// orderly close) but answers the floor v5 Hello is still positively legacy.
    /// The old `UnexpectedEof ⇒ legacy` heuristic would have read the reset as
    /// "unreachable" and stalled the rollout; the floor confirmation fixes it.
    #[test]
    fn a_legacy_peer_that_resets_v6_but_answers_floor_is_legacy() {
        let l = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = l.local_addr().unwrap();
        let h = thread::spawn(move || {
            // v6 probe: close with it unread -> reset (an early refusal).
            let (s, _) = l.accept().unwrap();
            drop(s);
            // floor v5 Hello: read it and answer positively.
            let (mut s, _) = l.accept().unwrap();
            let mut hdr = [0u8; xraft_core::wire::FRAME_HEADER];
            s.read_exact(&mut hdr).unwrap();
            let len = u32::from_le_bytes(hdr[0..4].try_into().unwrap()) as usize;
            let mut body = vec![0u8; len];
            s.read_exact(&mut body).unwrap();
            let mut out = Vec::new();
            encode_frame_at(WIRE_VERSION_MIN, &Wire::Hello(2), &mut out).unwrap();
            s.write_all(&out).unwrap();
            let _ = s.shutdown(Shutdown::Both);
        });
        let a = BoundTransport::bind(1, "127.0.0.1:0".parse().unwrap(), versioned(5, 6))
            .unwrap()
            .start(vec![], Box::new(|_, _| true))
            .unwrap();
        assert!(
            matches!(probe_capability(&a.inner, 2, addr), Probed::Legacy),
            "a live legacy peer answering the floor Hello is legacy, even after an early v6 reset"
        );
        h.join().unwrap();
        a.shutdown();
    }

    #[test]
    fn two_v6_nodes_negotiate_six() {
        let (a, _b, rx_b) = pair(versioned(5, 6), versioned(5, 6));
        wait_until(|| a.is_connected(2), "connect at v6");
        let v = a.peer_versions();
        assert_eq!(v[0].peer_max, 6);
        assert_eq!(v[0].negotiated, Some(6));
        assert!(!v[0].build.is_empty(), "the peer announced its build");
        assert_eq!(a.send(hello_msg(2)), SendStatus::Queued);
        assert_eq!(
            rx_b.recv_timeout(Duration::from_secs(5)).unwrap(),
            hello_msg(2)
        );
    }

    /// Pinning is enforced, not advisory: a v5-only dialer cannot talk to a
    /// v6-only acceptor, and the failure is a clean refusal rather than a
    /// stream of decode errors.
    #[test]
    fn disjoint_version_ranges_never_connect() {
        let (a, b, _rx) = pair(versioned(5, 5), versioned(6, 6));
        let t = Instant::now();
        while t.elapsed() < Duration::from_millis(600) {
            assert!(!a.is_connected(2), "connected across disjoint ranges");
            assert!(!b.is_connected(1), "connected across disjoint ranges");
            thread::sleep(Duration::from_millis(20));
        }
    }

    /// Roll the acceptor forward while the dialer keeps running: the capability
    /// expires, is re-probed, and the next connection uses the new version.
    #[test]
    fn an_upgraded_peer_is_picked_up_without_restarting_the_dialer() {
        let a = BoundTransport::bind(1, "127.0.0.1:0".parse().unwrap(), versioned(5, 6)).unwrap();
        let a_addr = a.local_addr();
        let b = BoundTransport::bind(
            2,
            "127.0.0.1:0".parse().unwrap(),
            versioned(WIRE_VERSION_MIN, WIRE_VERSION_MIN),
        )
        .unwrap();
        let b_addr = b.local_addr();
        let a = a.start(vec![(2, b_addr)], Box::new(|_, _| true)).unwrap();
        let b = b.start(vec![(1, a_addr)], Box::new(|_, _| true)).unwrap();
        wait_until(|| a.is_connected(2), "connect at v5");
        assert_eq!(a.peer_versions()[0].negotiated, Some(WIRE_VERSION_MIN));

        // Upgrade node 2 in place: same address, new binary.
        b.shutdown();
        let b2 = BoundTransport::bind(2, b_addr, versioned(5, 6)).unwrap();
        let b2 = b2.start(vec![(1, a_addr)], Box::new(|_, _| true)).unwrap();
        wait_until(
            || {
                a.peer_versions()
                    .first()
                    .is_some_and(|v| v.negotiated == Some(6))
            },
            "renegotiate to v6 after the peer upgrade",
        );
        // The dialer installs its side first; the acceptor's install lands a
        // moment later. Wait for both rather than asserting on the dialer's view.
        wait_until(|| b2.is_connected(1), "acceptor sees the v6 connection");
        a.shutdown();
        b2.shutdown();
    }

    /// Connection setup cost, old-style v5 handshake versus negotiated v6.
    /// Both modes pay the same thread spawns and socket setup, so the difference
    /// isolates the capability probe's extra connect and round trip. Printed, not
    /// asserted: a loaded machine's noise floor is wider than the effect.
    #[test]
    fn handshake_setup_cost_ab() {
        fn setup_ms(dialer: TcpTransportConfig, acceptor: TcpTransportConfig) -> f64 {
            let b = BoundTransport::bind(2, "127.0.0.1:0".parse().unwrap(), acceptor).unwrap();
            let b_addr = b.local_addr();
            let b = b.start(vec![(1, b_addr)], Box::new(|_, _| true)).unwrap();
            let t = Instant::now();
            let a = BoundTransport::bind(1, "127.0.0.1:0".parse().unwrap(), dialer).unwrap();
            let a = a.start(vec![(2, b_addr)], Box::new(|_, _| true)).unwrap();
            wait_until(|| a.is_connected(2) && b.is_connected(1), "connect");
            let ms = t.elapsed().as_secs_f64() * 1000.0;
            a.shutdown();
            b.shutdown();
            ms
        }
        let n = 20;
        let mut old = Vec::new();
        let mut new = Vec::new();
        for i in 0..n {
            // Alternate so a machine that drifts over the run does not charge
            // the whole drift to one mode.
            if i % 2 == 0 {
                old.push(setup_ms(versioned(5, 5), versioned(5, 5)));
                new.push(setup_ms(versioned(5, 6), versioned(5, 6)));
            } else {
                new.push(setup_ms(versioned(5, 6), versioned(5, 6)));
                old.push(setup_ms(versioned(5, 5), versioned(5, 5)));
            }
        }
        old.sort_by(|a, b| a.partial_cmp(b).unwrap());
        new.sort_by(|a, b| a.partial_cmp(b).unwrap());
        eprintln!(
            "setup median: v5-only {:.3} ms, negotiated v6 {:.3} ms (n={n} each)",
            old[n / 2],
            new[n / 2]
        );
    }

    // ------------------------------------------------------------------
    // Bulk rate limit (token bucket)
    // ------------------------------------------------------------------

    /// The bucket's arithmetic: long-run rate exact, debt bounded by one
    /// slice, refill capped at the burst, and the first/later slice rules.
    #[test]
    fn token_bucket_arithmetic_is_exact_and_bounded() {
        let rate = 1u64 << 20; // 1 MiB/s
        let burst = 256usize << 10;
        let mut b = TokenBucket::new(rate, burst);
        assert!(b.may_take(burst, true), "starts full");
        b.take(burst);
        assert!(!b.may_take(1, false), "empty bucket holds everything");
        assert_eq!(b.wait(1, false), Duration::from_nanos(1_000_000_000 / rate));

        // A slice larger than the burst passes whole once the bucket is full;
        // the debt is exactly the overshoot, repaid by refill.
        b.tokens = b.burst;
        let big = 4 * burst;
        assert!(b.may_take(big, true));
        assert!(!b.may_take(big, false), "later slices never dig a debt");
        b.take(big);
        assert_eq!(b.tokens, b.burst - big as i64);
        // Deficit to a full burst is `big` bytes: exactly big/rate seconds.
        assert_eq!(b.wait(burst, true), Duration::from_secs(1));
        assert_eq!(
            b.wait(burst, true),
            b.wait(big, true),
            "first slice needs min(n, burst)"
        );

        // Refill caps at the burst even after a long idle.
        b.last = Instant::now() - Duration::from_secs(3600);
        b.refill();
        assert_eq!(b.tokens, b.burst);
        assert_eq!(b.wait(burst, true), Duration::ZERO);

        // A partial bucket admits a small first slice, not a big one.
        b.tokens = b.burst / 2;
        assert!(b.may_take(burst / 2, true));
        assert!(!b.may_take(burst, true));
    }

    /// End to end: the configured rate actually paces the slices, the order
    /// survives, and a control message queued behind them is written within
    /// milliseconds — the bucket wait wakes for control traffic.
    #[test]
    fn the_rate_limit_paces_slices_and_spares_the_control_plane() {
        const SLICES: u64 = 16;
        const SIZE: usize = 256 << 10;
        const RATE: u64 = 4 << 20; // 4 MiB/s: 4 MiB of slices takes ~1 s
        let cfg = TcpTransportConfig {
            bulk_rate_bytes_per_sec: RATE,
            ..Default::default()
        };
        let a = BoundTransport::bind(1, "127.0.0.1:0".parse().unwrap(), cfg).unwrap();
        let b = BoundTransport::bind(
            2,
            "127.0.0.1:0".parse().unwrap(),
            TcpTransportConfig::default(),
        )
        .unwrap();
        let (a_addr, b_addr) = (a.local_addr(), b.local_addr());
        let (tx_b, rx_b) = mpsc::channel::<Message>();
        let a = a.start(vec![(2, b_addr)], Box::new(|_, _| true)).unwrap();
        let _b = b
            .start(
                vec![(1, a_addr)],
                Box::new(move |_, m| tx_b.send(m).is_ok()),
            )
            .unwrap();
        wait_until(|| a.is_connected(2), "connect");

        let total = SLICES * SIZE as u64;
        let t = Instant::now();
        for i in 0..SLICES {
            assert_eq!(
                a.send(chunk(i * SIZE as u64, total, SIZE)),
                SendStatus::Queued
            );
        }
        let ctl = Instant::now();
        assert_eq!(a.send(hello_msg(2)), SendStatus::Queued);

        let mut offsets = Vec::new();
        let mut before = 0u64;
        let mut latency = None;
        while offsets.len() < SLICES as usize {
            match rx_b.recv_timeout(Duration::from_secs(10)).unwrap() {
                Message::SnapshotChunk { offset, .. } => {
                    if latency.is_none() {
                        before += 1;
                    }
                    offsets.push(offset);
                }
                m => {
                    assert_eq!(m, hello_msg(2));
                    assert!(latency.is_none(), "one control message");
                    latency = Some(ctl.elapsed());
                }
            }
        }
        let elapsed = t.elapsed();
        let latency = latency.expect("the control message arrived");
        assert!(
            before < SLICES,
            "control overtook throttled slices ({before} of {SLICES} went first)"
        );
        assert!(
            latency < Duration::from_millis(300),
            "control latency under throttling: {latency:?}"
        );
        assert!(
            elapsed >= Duration::from_millis(700),
            "the bucket must actually pace the slices: {elapsed:?}"
        );
        assert!(
            elapsed < Duration::from_secs(6),
            "paced, not stuck: {elapsed:?}"
        );
        let expect: Vec<u64> = (0..SLICES).map(|i| i * SIZE as u64).collect();
        assert_eq!(offsets, expect, "throttled slices keep their order");
        eprintln!(
            "throttled {} MiB in {elapsed:?} ({:.2} MiB/s, configured {} MiB/s), control latency {latency:?}",
            total >> 20,
            total as f64 / elapsed.as_secs_f64() / (1 << 20) as f64,
            RATE >> 20
        );
    }
}
