//! Shared-lock IO halves for a TLS frontend connection (`tls` feature).
//!
//! rustls' `StreamOwned` cannot be split into independent read/write halves the
//! way `TcpStream::try_clone` can, so the frontend's reader and poller/writer
//! threads share one `Arc<Mutex<TlsStream>>` over a **non-blocking** socket.
//! Each side holds the lock only for a non-blocking step; the idle pause happens
//! *outside* the lock so the peer thread is never stalled. The plaintext path
//! keeps its two-thread `try_clone` model untouched.
//!
//! The write half buffers like a `BufWriter` so a burst of small responses
//! leaves as few TLS records, and retries `WouldBlock` until the socket drains
//! (rustls masks socket flush errors, surfacing them on the next call). The
//! retry budget mirrors the peer transport's `WRITE_TIMEOUT`.
#![cfg(feature = "tls")]

use std::io::{self, Read, Write};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use crate::tls::TlsStream;

/// No-progress write budget before the connection is dropped. A client that
/// stops reading must not pin the writer thread forever.
const WRITE_TIMEOUT: Duration = Duration::from_secs(5);
/// Idle pause floor: an active connection wakes sub-millisecond. The reader
/// backs off from here toward `IDLE_MAX` while no bytes arrive, so a fleet of
/// mostly-idle connections does not busy-poll the CPU away from raft/fsync
/// threads (the plaintext reader blocks in the kernel and costs nothing idle).
const IDLE_MIN: Duration = Duration::from_micros(200);
/// Idle pause ceiling: a connection silent this long polls at ~500 Hz, not
/// 5 kHz. The next arriving byte resets the backoff to `IDLE_MIN`.
const IDLE_MAX: Duration = Duration::from_millis(2);
/// Buffered plaintext above which the write half flushes eagerly, bounding
/// memory the way a `BufWriter` capacity does.
const BUF_CAP: usize = 64 << 10;

pub(crate) type SharedTls = Arc<Mutex<TlsStream>>;

/// Read half: locks, reads once, and on `WouldBlock` pauses briefly *outside*
/// the lock before surfacing it, so the generic read loop's retry does not spin.
/// The pause grows while the connection is idle and resets the moment bytes
/// arrive, keeping an active connection low-latency and an idle one cheap.
pub(crate) struct TlsReader {
    tls: SharedTls,
    idle: Duration,
}

impl TlsReader {
    pub(crate) fn new(tls: SharedTls) -> Self {
        TlsReader {
            tls,
            idle: IDLE_MIN,
        }
    }
}

impl Read for TlsReader {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let r = self.tls.lock().unwrap().read(buf);
        match &r {
            Ok(n) if *n > 0 => self.idle = IDLE_MIN,
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                std::thread::sleep(self.idle);
                self.idle = (self.idle * 2).min(IDLE_MAX);
            }
            _ => {}
        }
        r
    }
}

/// Write half: `write` only appends to a buffer; `flush` drives the tunnel,
/// retrying `WouldBlock` until the socket drains or `WRITE_TIMEOUT` elapses.
pub(crate) struct TlsWriter {
    tls: SharedTls,
    buf: Vec<u8>,
}

impl TlsWriter {
    pub(crate) fn new(tls: SharedTls) -> Self {
        TlsWriter {
            tls,
            buf: Vec::with_capacity(BUF_CAP),
        }
    }

    fn drain(&mut self) -> io::Result<()> {
        let mut off = 0;
        let mut stall: Option<Instant> = None;
        while off < self.buf.len() {
            let mut tls = self.tls.lock().unwrap();
            match tls.write(&self.buf[off..]) {
                Ok(0) => {
                    return Err(io::Error::new(io::ErrorKind::WriteZero, "tls write zero"));
                }
                Ok(n) => {
                    off += n;
                    stall = None;
                }
                Err(e)
                    if e.kind() == io::ErrorKind::WouldBlock
                        || e.kind() == io::ErrorKind::TimedOut =>
                {
                    // Release the lock before pausing so the reader can run.
                    drop(tls);
                    let start = *stall.get_or_insert_with(Instant::now);
                    if start.elapsed() > WRITE_TIMEOUT {
                        return Err(io::Error::new(io::ErrorKind::TimedOut, "tls write stalled"));
                    }
                    std::thread::sleep(IDLE_MIN);
                }
                Err(e) => return Err(e),
            }
        }
        self.buf.clear();
        // Push any records rustls still holds so the peer sees them now rather
        // than on the next call. Best-effort: a full socket flushes later.
        let _ = self.tls.lock().unwrap().flush();
        Ok(())
    }
}

impl Write for TlsWriter {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.buf.extend_from_slice(buf);
        if self.buf.len() >= BUF_CAP {
            self.drain()?;
        }
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        self.drain()
    }
}
