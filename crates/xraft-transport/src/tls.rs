//! Opt-in TLS for the peer transport (`tls` feature). The default build is
//! zero-dependency and plaintext; enabling `tls` wraps each connection in
//! rustls (ring provider, AES-NI accelerated) **before** the xraft wire
//! handshake, so the hello/negotiate and every data frame travel inside the
//! tunnel. TLS-first avoids a STARTTLS-style downgrade window.
//!
//! A TLS connection runs a single IO thread (see `serve_tls_connection`): a
//! rustls `StreamOwned` cannot be split into two independent halves the way a
//! `TcpStream::try_clone` can, so read and write share one non-blocking loop.
//! The plaintext path keeps its two-thread model untouched.
#![cfg(feature = "tls")]

use std::io::{self, Read, Write};
use std::net::TcpStream;
use std::sync::Arc;

use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName};
use rustls::{ClientConfig, ClientConnection, ServerConfig, ServerConnection, StreamOwned};

/// Own identity (cert chain + key) and the CA used to verify the peer, all PEM.
/// `client_auth` makes the server demand a client certificate (mutual TLS);
/// peers in a cluster typically authenticate each other.
#[derive(Clone)]
pub struct TlsConfig {
    pub cert_pem: Vec<u8>,
    pub key_pem: Vec<u8>,
    pub ca_pem: Vec<u8>,
    /// Server requires a verified client certificate (mTLS).
    pub client_auth: bool,
    /// Name the client expects on the server certificate.
    pub server_name: String,
}

// Redacted: never print key or certificate bytes into logs.
impl std::fmt::Debug for TlsConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TlsConfig")
            .field("server_name", &self.server_name)
            .field("client_auth", &self.client_auth)
            .field("cert_pem_len", &self.cert_pem.len())
            .field("ca_pem_len", &self.ca_pem.len())
            .field("key_pem", &"<redacted>")
            .finish()
    }
}

fn load_certs(pem: &[u8]) -> io::Result<Vec<CertificateDer<'static>>> {
    let mut rd = io::BufReader::new(pem);
    let certs = rustls_pemfile::certs(&mut rd)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
    if certs.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "no certificate in PEM",
        ));
    }
    Ok(certs)
}

fn load_key(pem: &[u8]) -> io::Result<PrivateKeyDer<'static>> {
    let mut rd = io::BufReader::new(pem);
    rustls_pemfile::private_key(&mut rd)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "no private key in PEM"))
}

fn root_store(ca_pem: &[u8]) -> io::Result<rustls::RootCertStore> {
    let mut roots = rustls::RootCertStore::empty();
    for cert in load_certs(ca_pem)? {
        roots
            .add(cert)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
    }
    Ok(roots)
}

fn tls_err(e: rustls::Error) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, e)
}

fn verifier_err(e: rustls::server::VerifierBuilderError) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, e)
}

impl TlsConfig {
    /// Build a client config that verifies the server against `ca_pem` and
    /// presents our own identity (for mutual TLS).
    pub fn client_config(&self) -> io::Result<Arc<ClientConfig>> {
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let roots = root_store(&self.ca_pem)?;
        let certs = load_certs(&self.cert_pem)?;
        let key = load_key(&self.key_pem)?;
        let cfg = ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .map_err(tls_err)?
            .with_root_certificates(roots)
            .with_client_auth_cert(certs, key)
            .map_err(tls_err)?;
        Ok(Arc::new(cfg))
    }

    /// Build a server config presenting our identity; with `client_auth` it
    /// verifies the client against `ca_pem` (mutual TLS).
    pub fn server_config(&self) -> io::Result<Arc<ServerConfig>> {
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let certs = load_certs(&self.cert_pem)?;
        let key = load_key(&self.key_pem)?;
        let builder = ServerConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .map_err(tls_err)?;
        let cfg = if self.client_auth {
            let roots = root_store(&self.ca_pem)?;
            let verifier = rustls::server::WebPkiClientVerifier::builder(Arc::new(roots))
                .build()
                .map_err(verifier_err)?;
            builder
                .with_client_cert_verifier(verifier)
                .with_single_cert(certs, key)
                .map_err(tls_err)?
        } else {
            builder
                .with_no_client_auth()
                .with_single_cert(certs, key)
                .map_err(tls_err)?
        };
        Ok(Arc::new(cfg))
    }
}

/// A TLS-wrapped socket. rustls' `StreamOwned` is parameterised by the concrete
/// connection type (the `Connection` enum does not satisfy its `Deref` bound),
/// so client and server are distinct variants unified behind `Read`/`Write`.
pub enum TlsStream {
    Client(StreamOwned<ClientConnection, TcpStream>),
    Server(StreamOwned<ServerConnection, TcpStream>),
}

impl TlsStream {
    /// The underlying socket (for non-blocking setup and shutdown).
    pub fn socket(&self) -> &TcpStream {
        match self {
            TlsStream::Client(s) => &s.sock,
            TlsStream::Server(s) => &s.sock,
        }
    }

    pub fn socket_mut(&mut self) -> &mut TcpStream {
        match self {
            TlsStream::Client(s) => &mut s.sock,
            TlsStream::Server(s) => &mut s.sock,
        }
    }

    /// Consume the tunnel, returning the raw socket (for shutdown).
    pub fn into_socket(self) -> TcpStream {
        match self {
            TlsStream::Client(s) => s.sock,
            TlsStream::Server(s) => s.sock,
        }
    }

    /// Send a TLS `close_notify` and flush it, so the peer observes an orderly
    /// end-of-stream rather than a truncated record layer. Used by short-lived
    /// request/response endpoints (admin HTTP) before the socket is closed.
    pub fn close_notify(&mut self) -> io::Result<()> {
        match self {
            TlsStream::Client(s) => {
                s.conn.send_close_notify();
                s.conn.complete_io(&mut s.sock)?;
            }
            TlsStream::Server(s) => {
                s.conn.send_close_notify();
                s.conn.complete_io(&mut s.sock)?;
            }
        }
        Ok(())
    }
}

impl Read for TlsStream {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        match self {
            TlsStream::Client(s) => s.read(buf),
            TlsStream::Server(s) => s.read(buf),
        }
    }
}

impl Write for TlsStream {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        match self {
            TlsStream::Client(s) => s.write(buf),
            TlsStream::Server(s) => s.write(buf),
        }
    }
    fn flush(&mut self) -> io::Result<()> {
        match self {
            TlsStream::Client(s) => s.flush(),
            TlsStream::Server(s) => s.flush(),
        }
    }
}

/// Drive the client handshake to completion on a blocking socket.
pub fn client_handshake(stream: TcpStream, cfg: &TlsConfig) -> io::Result<TlsStream> {
    let name = ServerName::try_from(cfg.server_name.clone())
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?;
    let conn = ClientConnection::new(cfg.client_config()?, name).map_err(tls_err)?;
    let mut tls = StreamOwned::new(conn, stream);
    while tls.conn.is_handshaking() {
        tls.conn.complete_io(&mut tls.sock)?;
    }
    Ok(TlsStream::Client(tls))
}

/// Drive the server handshake to completion on a blocking socket.
pub fn server_handshake(stream: TcpStream, cfg: &TlsConfig) -> io::Result<TlsStream> {
    let conn = ServerConnection::new(cfg.server_config()?).map_err(tls_err)?;
    let mut tls = StreamOwned::new(conn, stream);
    while tls.conn.is_handshaking() {
        tls.conn.complete_io(&mut tls.sock)?;
    }
    Ok(TlsStream::Server(tls))
}
