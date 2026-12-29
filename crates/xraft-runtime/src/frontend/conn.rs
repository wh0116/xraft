//! The client end of [`crate::frontend`]: one connection, many requests in
//! flight.
//!
//! Sends append to a buffer; [`Conn::recv`] flushes before it blocks, so a
//! round-trip caller needs no explicit flush while a pipelining caller can
//! `send` a whole window and then flush once. Responses carry the `req_id` and
//! may arrive in any order — the caller matches them.
#![forbid(unsafe_code)]

use std::io::{self, BufWriter, Read as IoRead, Write};
use std::net::{SocketAddr, TcpStream};
use std::time::Duration;

use xraft_core::{CommandId, Error};

use super::{
    put_bytes, put_frame, put_u32, put_u64, Body, Decoder, TAG_COMMITTED, TAG_FAILED, TAG_PING,
    TAG_PONG, TAG_PROPOSE, TAG_PROPOSE_SESSION, TAG_READ, TAG_VALUE,
};
use crate::ProposalOk;

/// What a node answered. `Failed` carries the same [`Error`] an in-process
/// caller would have seen, leader hint included.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Response {
    Pong(u64),
    Committed(u64, ProposalOk),
    /// `req_id`, the read index observed, and the value if the key exists.
    Value(u64, u64, Option<Vec<u8>>),
    Failed(u64, Error),
}

impl Response {
    pub fn id(&self) -> u64 {
        match self {
            Response::Pong(id)
            | Response::Committed(id, _)
            | Response::Value(id, ..)
            | Response::Failed(id, _) => *id,
        }
    }
}

enum ConnIo {
    Plain {
        rd: TcpStream,
        wr: BufWriter<TcpStream>,
    },
    #[cfg(feature = "tls")]
    Tls(Box<crate::tls::TlsStream>),
}

pub struct Conn {
    io: ConnIo,
    dec: Decoder,
    next: u64,
    out: Vec<u8>,
}

impl Conn {
    pub fn connect(addr: SocketAddr, timeout: Duration) -> io::Result<Self> {
        let stream = TcpStream::connect_timeout(&addr, timeout)?;
        stream.set_nodelay(true)?;
        stream.set_read_timeout(Some(timeout))?;
        stream.set_write_timeout(Some(timeout))?;
        let rd = stream.try_clone()?;
        Ok(Conn {
            io: ConnIo::Plain {
                rd,
                wr: BufWriter::with_capacity(64 << 10, stream),
            },
            dec: Decoder::new(64 << 20),
            next: 1,
            out: Vec::with_capacity(4 << 10),
        })
    }

    /// Dial inside a TLS tunnel (`tls` feature). The socket stays blocking with
    /// the connect timeout: `Conn` is a sequential request/response client, so
    /// it needs no shared-lock split — `recv` flushes then reads on one stream.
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
        let tls = crate::tls::client_handshake(stream, tls)?;
        Ok(Conn {
            io: ConnIo::Tls(Box::new(tls)),
            dec: Decoder::new(64 << 20),
            next: 1,
            out: Vec::with_capacity(4 << 10),
        })
    }

    /// How long [`Conn::recv`] waits. `None` blocks indefinitely.
    pub fn set_read_timeout(&self, d: Option<Duration>) -> io::Result<()> {
        match &self.io {
            ConnIo::Plain { rd, .. } => rd.set_read_timeout(d),
            #[cfg(feature = "tls")]
            ConnIo::Tls(tls) => tls.socket().set_read_timeout(d),
        }
    }

    fn id(&mut self) -> u64 {
        let id = self.next;
        self.next += 1;
        id
    }

    /// Round-trip probe: measures the path without involving consensus.
    pub fn ping(&mut self) -> u64 {
        let id = self.id();
        let mut b = Vec::with_capacity(8);
        put_u64(&mut b, id);
        put_frame(&mut self.out, TAG_PING, &b);
        id
    }

    /// Propose one command, or several as one log batch: one append, one
    /// replication round, one answer.
    pub fn propose(&mut self, group: u64, batch: &[Vec<u8>]) -> u64 {
        let id = self.id();
        let mut b = Vec::with_capacity(20 + batch.iter().map(|v| v.len() + 4).sum::<usize>());
        put_u64(&mut b, id);
        put_u64(&mut b, group);
        put_u32(&mut b, batch.len() as u32);
        for v in batch {
            put_bytes(&mut b, v);
        }
        put_frame(&mut self.out, TAG_PROPOSE, &b);
        id
    }

    /// Exactly-once propose (§46): each command carries a `(client, seq)`; a
    /// retry of the same id commits once and is answered with `duplicate` set.
    /// Use a fresh `client` after a restart and a monotonic `seq` within it.
    pub fn propose_session(&mut self, group: u64, cmds: &[(CommandId, Vec<u8>)]) -> u64 {
        let id = self.id();
        let mut b = Vec::with_capacity(20 + cmds.iter().map(|(_, v)| v.len() + 20).sum::<usize>());
        put_u64(&mut b, id);
        put_u64(&mut b, group);
        put_u32(&mut b, cmds.len() as u32);
        for (cid, v) in cmds {
            put_u64(&mut b, cid.client);
            put_u64(&mut b, cid.seq);
            put_bytes(&mut b, v);
        }
        put_frame(&mut self.out, TAG_PROPOSE_SESSION, &b);
        id
    }

    /// Linearizable read, or bounded-stale when `stale` is set.
    pub fn read(&mut self, group: u64, key: &[u8], stale: bool) -> u64 {
        let id = self.id();
        let mut b = Vec::with_capacity(21 + key.len());
        put_u64(&mut b, id);
        put_u64(&mut b, group);
        put_bytes(&mut b, key);
        b.push(u8::from(stale));
        put_frame(&mut self.out, TAG_READ, &b);
        id
    }

    /// Push everything queued. `ping`/`propose`/`read` return with the request
    /// staged; a pipelining caller sends a window and then flushes once.
    pub fn flush(&mut self) -> io::Result<()> {
        match &mut self.io {
            ConnIo::Plain { wr, .. } => {
                if !self.out.is_empty() {
                    wr.write_all(&self.out)?;
                    self.out.clear();
                }
                wr.flush()
            }
            #[cfg(feature = "tls")]
            ConnIo::Tls(tls) => {
                if !self.out.is_empty() {
                    tls_write_all(tls, &self.out)?;
                    self.out.clear();
                }
                tls.flush()
            }
        }
    }

    /// Wait for one response. Flushes first, so a request/response caller never
    /// deadlocks against its own buffer.
    pub fn recv(&mut self) -> io::Result<Response> {
        self.flush()?;
        let mut buf = vec![0u8; 64 << 10];
        loop {
            if let Some(r) = self.dec.next_frame().map_err(bad)? {
                return decode(r).map_err(bad);
            }
            let n = match &mut self.io {
                ConnIo::Plain { rd, .. } => rd.read(&mut buf)?,
                #[cfg(feature = "tls")]
                ConnIo::Tls(tls) => tls.read(&mut buf)?,
            };
            if n == 0 {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "frontend closed the connection",
                ));
            }
            self.dec.push(&buf[..n]);
        }
    }
}

impl Drop for Conn {
    fn drop(&mut self) {
        #[cfg(feature = "tls")]
        if let ConnIo::Tls(tls) = &mut self.io {
            // Non-blocking so the alert cannot stall on a peer that never
            // answers; best-effort orderly shutdown.
            let _ = tls.socket().set_nonblocking(true);
            let _ = tls.close_notify();
        }
    }
}

/// `write_all` for the blocking TLS client. rustls buffers plaintext and masks
/// socket flush errors (they surface on the next call), so a `WouldBlock` is a
/// transient "retry"; a real failure propagates and ends the connection.
#[cfg(feature = "tls")]
fn tls_write_all(tls: &mut crate::tls::TlsStream, buf: &[u8]) -> io::Result<()> {
    let mut off = 0;
    while off < buf.len() {
        match tls.write(&buf[off..]) {
            Ok(0) => return Err(io::Error::new(io::ErrorKind::WriteZero, "tls write zero")),
            Ok(n) => off += n,
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => continue,
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

fn bad(e: Error) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, e.to_string())
}

pub(crate) fn decode((tag, body): (u8, Vec<u8>)) -> xraft_core::Result<Response> {
    let mut b = Body::new(&body);
    let r = match tag {
        TAG_PONG => Response::Pong(b.u64()?),
        TAG_COMMITTED => Response::Committed(
            b.u64()?,
            ProposalOk {
                first_index: b.u64()?,
                last_index: b.u64()?,
                term: b.u64()?,
                duplicate: b.u8()? != 0,
            },
        ),
        TAG_VALUE => {
            let id = b.u64()?;
            let index = b.u64()?;
            let value = (b.u8()? != 0).then(|| b.bytes()).transpose()?;
            Response::Value(id, index, value)
        }
        TAG_FAILED => {
            let id = b.u64()?;
            let code = b.u8()?;
            let hint = b.u64()?;
            let msg = String::from_utf8_lossy(&b.bytes()?).into_owned();
            Response::Failed(id, super::error_from(code, hint, msg))
        }
        _ => return Err(Error::Protocol(format!("client response tag {tag}"))),
    };
    b.done()?;
    Ok(r)
}
