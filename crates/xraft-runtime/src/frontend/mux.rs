//! The multiplexed client end of [`crate::frontend`]: one connection carries
//! **many groups**, so a large deployment needs a handful of connections
//! instead of one per (thread, group) pair.
//!
//! The wire already routes per request — every `PROPOSE`/`READ` frame carries
//! its `group` and answers carry their `req_id` — so multiplexing needs no
//! protocol change, only a client-side demux: a reader thread hands each
//! response to the waiter registered for its id, and a writer thread batches
//! whatever is queued into few large TCP writes.
//!
//! ```text
//! thread A (g7) ─┐
//! thread B (g9) ─┼─ register waiter ─▶ frames channel ─▶ writer thread ──▶ TCP
//! thread C (g2) ─┘                                                    │
//! thread A ◀─ req_id match ◀─ waiters map ◀─ reader thread ◀──────────┘
//! ```
//!
//! # Why two threads per connection anyway
//!
//! The server frontend also costs two threads per connection; converging the
//! *connection count* is what shrinks the total (§36). A pool of two
//! connections per node replaces hundreds of per-group connections: server
//! frontend threads drop from `2 × connections` to `2 × pool`, and the client
//! pays one reader plus one writer per pool connection.
//!
//! # Fairness
//!
//! Groups map to pool connections by `group % K`, so the server's per-connection
//! in-flight cap acts as an approximate per-group cap: one hot group cannot eat
//! the whole window of a shared connection. Residual TCP-level head-of-line
//! blocking is bounded by the frame size (tens of bytes per request).
#![forbid(unsafe_code)]

use std::collections::HashMap;
use std::io::{self, BufWriter, Read as IoRead, Write};
use std::net::{SocketAddr, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::{channel, RecvTimeoutError, Sender};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use super::conn::{decode, Response};
use xraft_core::CommandId;

use super::{
    put_bytes, put_frame, put_u32, put_u64, Decoder, TAG_PING, TAG_PROPOSE, TAG_PROPOSE_FWD,
    TAG_PROPOSE_SESSION, TAG_PROPOSE_SESSION_FWD, TAG_READ, TAG_READ_FWD,
};

/// One multiplexed connection to a frontend. Cloneable; every clone shares the
/// same reader/writer threads and waiter table.
pub struct Mux {
    shared: Arc<Shared>,
}

struct Shared {
    /// Framed requests for the writer thread. Dropping the last clone closes
    /// this channel and the writer, which closes the socket and the reader.
    frames: Sender<Vec<u8>>,
    /// `req_id -> completion sender`, registered before the frame is queued so
    /// the reader cannot observe a response before its waiter exists.
    waiters: Mutex<HashMap<u64, Sender<io::Result<Response>>>>,
    next_id: AtomicU64,
    dead: AtomicBool,
}

impl Mux {
    pub fn connect(addr: SocketAddr, timeout: Duration) -> io::Result<Self> {
        let stream = TcpStream::connect_timeout(&addr, timeout)?;
        stream.set_nodelay(true)?;
        stream.set_read_timeout(Some(timeout))?;
        stream.set_write_timeout(Some(timeout))?;
        let rd = stream.try_clone()?;
        let wr = BufWriter::with_capacity(64 << 10, stream);
        Self::build(rd, wr)
    }

    /// Dial inside a TLS tunnel (`tls` feature). The tunnel cannot be split, so
    /// the reader and writer threads share one non-blocking `Arc<Mutex<..>>`
    /// (see `super::tls_io`); the demux logic is unchanged.
    #[cfg(feature = "tls")]
    pub fn connect_tls(
        addr: SocketAddr,
        timeout: Duration,
        tls: &crate::tls::TlsConfig,
    ) -> io::Result<Self> {
        let stream = TcpStream::connect_timeout(&addr, timeout)?;
        stream.set_nodelay(true)?;
        stream.set_read_timeout(Some(timeout))?;
        stream.set_write_timeout(Some(timeout))?;
        let mut tls = crate::tls::client_handshake(stream, tls)?;
        tls.socket_mut().set_read_timeout(None)?;
        tls.socket_mut().set_write_timeout(None)?;
        tls.socket_mut().set_nonblocking(true)?;
        let tls = Arc::new(Mutex::new(tls));
        let rd = super::tls_io::TlsReader::new(tls.clone());
        let wr = super::tls_io::TlsWriter::new(tls);
        Self::build(rd, wr)
    }

    fn build<R, W>(rd: R, wr: W) -> io::Result<Self>
    where
        R: IoRead + Send + 'static,
        W: Write + Send + 'static,
    {
        let (tx, rx) = channel::<Vec<u8>>();
        let shared = Arc::new(Shared {
            frames: tx,
            waiters: Mutex::new(HashMap::new()),
            next_id: AtomicU64::new(1),
            dead: AtomicBool::new(false),
        });
        {
            std::thread::Builder::new()
                .name("xraft-mux-write".into())
                .spawn(move || write_loop(rx, wr))
                .map_err(io::Error::other)?;
        }
        {
            let shared = shared.clone();
            std::thread::Builder::new()
                .name("xraft-mux-read".into())
                .spawn(move || read_loop(rd, shared))
                .map_err(io::Error::other)?;
        }
        Ok(Mux { shared })
    }

    /// Requests staged and not yet answered. An approximate backpressure cue:
    /// the server enforces the hard per-connection cap and answers `Overloaded`.
    pub fn inflight(&self) -> usize {
        self.shared.waiters.lock().unwrap().len()
    }

    /// `true` once the connection failed; a pool should dial a fresh one.
    pub fn is_dead(&self) -> bool {
        self.shared.dead.load(Ordering::SeqCst)
    }

    fn send_with(&self, tag: u8, fill: impl FnOnce(u64, &mut Vec<u8>)) -> io::Result<Outgoing> {
        // One allocation, one id: the frame body and the waiter key are the
        // same number, so a response can never be matched against the wrong
        // request.
        let id = self.shared.next_id.fetch_add(1, Ordering::SeqCst);
        let mut b = Vec::with_capacity(64);
        fill(id, &mut b);
        let mut frame = Vec::with_capacity(b.len() + 16);
        put_frame(&mut frame, tag, &b);
        let (tx, rx) = channel();
        // Registered before the frame is queued: the reader cannot observe a
        // response for this id before its waiter exists.
        self.shared.waiters.lock().unwrap().insert(id, tx);
        self.shared
            .frames
            .send(frame)
            .map_err(|_| io::Error::new(io::ErrorKind::BrokenPipe, "mux writer closed"))?;
        Ok(Outgoing { id, rx })
    }

    /// Propose one command, or several as one log batch. Staged immediately;
    /// the writer thread batches whatever is queued.
    pub fn propose(&self, group: u64, batch: &[Vec<u8>]) -> io::Result<Outgoing> {
        let cap = 20 + batch.iter().map(|v| v.len() + 4).sum::<usize>();
        self.send_with(TAG_PROPOSE, move |id, b| {
            b.reserve(cap);
            put_u64(b, id);
            put_u64(b, group);
            put_u32(b, batch.len() as u32);
            for v in batch {
                put_bytes(b, v);
            }
        })
    }

    /// Linearizable read, or bounded-stale when `stale` is set.
    pub fn read(&self, group: u64, key: &[u8], stale: bool) -> io::Result<Outgoing> {
        self.send_with(TAG_READ, move |id, b| {
            b.reserve(21 + key.len());
            put_u64(b, id);
            put_u64(b, group);
            put_bytes(b, key);
            b.push(u8::from(stale));
        })
    }

    /// Round-trip probe; useful to health-check a pooled connection.
    pub fn ping(&self) -> io::Result<Outgoing> {
        self.send_with(TAG_PING, |id, b| {
            b.reserve(8);
            put_u64(b, id);
        })
    }

    /// A proposal forwarded from another node's frontend (§39). The FWD tag
    /// tells the receiver "do not forward again", bounding forwarding to one
    /// hop so a leader change cannot create a forwarding loop.
    pub fn propose_fwd(&self, group: u64, batch: &[Vec<u8>]) -> io::Result<Outgoing> {
        let cap = 20 + batch.iter().map(|v| v.len() + 4).sum::<usize>();
        self.send_with(TAG_PROPOSE_FWD, move |id, b| {
            b.reserve(cap);
            put_u64(b, id);
            put_u64(b, group);
            put_u32(b, batch.len() as u32);
            for v in batch {
                put_bytes(b, v);
            }
        })
    }

    /// Exactly-once propose (§46): each command carries a `(client, seq)`; a
    /// retry of the same id is answered `duplicate` without executing twice.
    /// Batching is preserved — one append, one replication round.
    pub fn propose_session(
        &self,
        group: u64,
        cmds: &[(CommandId, Vec<u8>)],
    ) -> io::Result<Outgoing> {
        let cap = 20 + cmds.iter().map(|(_, v)| v.len() + 20).sum::<usize>();
        self.send_with(TAG_PROPOSE_SESSION, move |id, b| {
            b.reserve(cap);
            put_u64(b, id);
            put_u64(b, group);
            put_u32(b, cmds.len() as u32);
            for (cid, v) in cmds {
                put_u64(b, cid.client);
                put_u64(b, cid.seq);
                put_bytes(b, v);
            }
        })
    }

    /// A session propose forwarded from another node's frontend (§46); the
    /// session ids travel with it so the leader deduplicates. One hop, as
    /// [`Mux::propose_fwd`].
    pub fn propose_session_fwd(
        &self,
        group: u64,
        cmds: &[(CommandId, Vec<u8>)],
    ) -> io::Result<Outgoing> {
        let cap = 20 + cmds.iter().map(|(_, v)| v.len() + 20).sum::<usize>();
        self.send_with(TAG_PROPOSE_SESSION_FWD, move |id, b| {
            b.reserve(cap);
            put_u64(b, id);
            put_u64(b, group);
            put_u32(b, cmds.len() as u32);
            for (cid, v) in cmds {
                put_u64(b, cid.client);
                put_u64(b, cid.seq);
                put_bytes(b, v);
            }
        })
    }

    /// A read forwarded from another node's frontend; see [`Mux::propose_fwd`].
    pub fn read_fwd(&self, group: u64, key: &[u8], stale: bool) -> io::Result<Outgoing> {
        self.send_with(TAG_READ_FWD, move |id, b| {
            b.reserve(21 + key.len());
            put_u64(b, id);
            put_u64(b, group);
            put_bytes(b, key);
            b.push(u8::from(stale));
        })
    }
}

/// One staged request. The response arrives on the receiver regardless of
/// order relative to other in-flight requests on the connection.
pub struct Outgoing {
    id: u64,
    rx: std::sync::mpsc::Receiver<io::Result<Response>>,
}

impl Outgoing {
    pub fn id(&self) -> u64 {
        self.id
    }

    /// Wait for the answer. Giving up does not cancel the request — it may
    /// still commit; the id is simply never reused. The waiter table entry is
    /// reclaimed when the answer arrives or the connection dies.
    pub fn recv_timeout(&self, d: Duration) -> io::Result<Response> {
        match self.rx.recv_timeout(d) {
            Ok(r) => r,
            Err(RecvTimeoutError::Timeout) => Err(io::Error::new(
                io::ErrorKind::TimedOut,
                format!("request {} not answered in time", self.id),
            )),
            Err(RecvTimeoutError::Disconnected) => Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "mux connection closed",
            )),
        }
    }

    /// The answer if it has arrived, without blocking. `None` while still in
    /// flight; a dead connection yields `Some(Err)` so a poller can surface it.
    pub fn try_recv(&self) -> Option<io::Result<Response>> {
        match self.rx.try_recv() {
            Ok(r) => Some(r),
            Err(std::sync::mpsc::TryRecvError::Empty) => None,
            Err(std::sync::mpsc::TryRecvError::Disconnected) => Some(Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "mux connection closed",
            ))),
        }
    }
}

/// Batch writer: drain the queue into one buffer, flush once per burst. A
/// caller that stages a whole window sees it leave as one (or few) TCP writes,
/// which is the point of multiplexing.
fn write_loop<W: Write>(rx: std::sync::mpsc::Receiver<Vec<u8>>, mut wr: W) {
    loop {
        match rx.recv_timeout(Duration::from_millis(50)) {
            Ok(first) => {
                if wr.write_all(&first).is_err() {
                    break;
                }
                while let Ok(f) = rx.try_recv() {
                    if wr.write_all(&f).is_err() {
                        break;
                    }
                }
                if wr.flush().is_err() {
                    break;
                }
            }
            Err(RecvTimeoutError::Timeout) => continue,
            Err(RecvTimeoutError::Disconnected) => break,
        }
    }
    let _ = wr.flush();
    // Dropping the stream closes the socket; the reader observes it and fails
    // every waiter still registered.
}

/// Demux reader: hand each response frame to the waiter registered for its id.
fn read_loop<R: IoRead>(mut rd: R, shared: Arc<Shared>) {
    let mut dec = Decoder::new(64 << 20);
    let mut buf = vec![0u8; 64 << 10];
    loop {
        if shared.dead.load(Ordering::SeqCst) {
            break;
        }
        let n = match rd.read(&mut buf) {
            Ok(0) => break,
            Ok(n) => n,
            // An idle pool connection must not be killed by its read timeout;
            // only real failures end the loop.
            Err(ref e)
                if e.kind() == io::ErrorKind::WouldBlock
                    || e.kind() == io::ErrorKind::TimedOut
                    || e.kind() == io::ErrorKind::Interrupted =>
            {
                continue
            }
            Err(_) => break,
        };
        dec.push(&buf[..n]);
        loop {
            match dec.next_frame() {
                Ok(Some(frame)) => {
                    let Ok(r) = decode(frame) else {
                        shared.dead.store(true, Ordering::SeqCst);
                        fail_all(&shared, "mux protocol error");
                        return;
                    };
                    deliver(&shared, r);
                }
                Ok(None) => break,
                Err(_) => {
                    shared.dead.store(true, Ordering::SeqCst);
                    fail_all(&shared, "mux protocol error");
                    return;
                }
            }
        }
    }
    shared.dead.store(true, Ordering::SeqCst);
    fail_all(&shared, "mux connection closed");
}

fn deliver(shared: &Shared, r: Response) {
    let tx = shared.waiters.lock().unwrap().remove(&r.id());
    if let Some(tx) = tx {
        let _ = tx.send(Ok(r));
    }
}

/// A dead connection fails every waiter at once: a caller blocked on a request
/// that will never be answered must not wait out its full timeout.
fn fail_all(shared: &Shared, msg: &str) {
    let mut w = shared.waiters.lock().unwrap();
    for (_, tx) in w.drain() {
        let _ = tx.send(Err(io::Error::new(io::ErrorKind::UnexpectedEof, msg)));
    }
}
