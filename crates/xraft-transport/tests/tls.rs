//! TLS layer tests (`tls` feature): mutual-TLS handshake and encrypted transfer
//! over a real TCP socket, using a static self-signed test certificate.
#![cfg(feature = "tls")]

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::thread;
use std::time::Duration;

use xraft_transport::tls::{client_handshake, server_handshake, TlsConfig};
use xraft_transport::{BoundTransport, TcpTransport, TcpTransportConfig};

use std::sync::mpsc;
use std::sync::Arc;
use std::time::Instant;
use xraft_core::message::Message;
use xraft_core::storage::SnapshotMeta;
use xraft_core::{Membership, SendStatus, Transport};

const CA: &str = include_str!("fixtures/ca.pem");
const CERT: &str = include_str!("fixtures/cert.pem");
const KEY: &str = include_str!("fixtures/key.pem");

fn cfg() -> TlsConfig {
    TlsConfig {
        cert_pem: CERT.as_bytes().to_vec(),
        key_pem: KEY.as_bytes().to_vec(),
        ca_pem: CA.as_bytes().to_vec(),
        client_auth: true,
        server_name: "localhost".into(),
    }
}

fn timed(sock: TcpStream) -> TcpStream {
    sock.set_nodelay(true).unwrap();
    sock.set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    sock.set_write_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    sock
}

#[test]
fn mutual_tls_handshake_and_transfer() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let server = thread::spawn(move || {
        let (sock, _) = listener.accept().unwrap();
        let mut tls = server_handshake(timed(sock), &cfg()).unwrap();
        let mut buf = [0u8; 5];
        tls.read_exact(&mut buf).unwrap();
        assert_eq!(&buf, b"hello");
        tls.write_all(b"world").unwrap();
        tls.flush().unwrap();
    });
    let mut tls = client_handshake(timed(TcpStream::connect(addr).unwrap()), &cfg()).unwrap();
    tls.write_all(b"hello").unwrap();
    tls.flush().unwrap();
    let mut buf = [0u8; 5];
    tls.read_exact(&mut buf).unwrap();
    assert_eq!(&buf, b"world");
    server.join().unwrap();
}

#[test]
fn tls_carries_a_large_payload() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let n = 1 << 20; // 1 MiB, spans many TLS records
    let server = thread::spawn(move || {
        let (sock, _) = listener.accept().unwrap();
        let mut tls = server_handshake(timed(sock), &cfg()).unwrap();
        let mut buf = vec![0u8; n];
        tls.read_exact(&mut buf).unwrap();
        for (i, b) in buf.iter().enumerate() {
            assert_eq!(*b, (i % 251) as u8);
        }
        tls.write_all(b"ok").unwrap();
        tls.flush().unwrap();
    });
    let mut tls = client_handshake(timed(TcpStream::connect(addr).unwrap()), &cfg()).unwrap();
    let payload: Vec<u8> = (0..n).map(|i| (i % 251) as u8).collect();
    tls.write_all(&payload).unwrap();
    tls.flush().unwrap();
    let mut buf = [0u8; 2];
    tls.read_exact(&mut buf).unwrap();
    assert_eq!(&buf, b"ok");
    server.join().unwrap();
}

#[test]
fn an_empty_trust_store_fails_the_handshake() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let server = thread::spawn(move || {
        let (sock, _) = listener.accept().unwrap();
        let _ = server_handshake(timed(sock), &cfg());
    });
    // A client with no trusted roots cannot verify the server: building its
    // config (and thus the handshake) must fail rather than connect insecurely.
    let mut bad = cfg();
    bad.ca_pem = Vec::new();
    let result = client_handshake(timed(TcpStream::connect(addr).unwrap()), &bad);
    assert!(result.is_err(), "client must reject an untrusted server");
    let _ = server.join();
}

// ---------------------------------------------------------------------------
// Peer-transport integration: a 3-node mutual-TLS mesh replicating real Raft
// messages through dial_tls / serve_tls_connection / the single IO thread.
// ---------------------------------------------------------------------------

fn tls_transport_cfg() -> TcpTransportConfig {
    TcpTransportConfig {
        connect_backoff: Duration::from_millis(10),
        tls: Some(cfg()),
        ..Default::default()
    }
}

/// Bind and start three mTLS nodes in a full mesh, waiting until every directed
/// link is live. Returns the transports and each node's inbound sink.
fn mesh() -> (Vec<Arc<TcpTransport>>, Vec<mpsc::Receiver<Message>>) {
    let ids = [1u64, 2, 3];
    let bounds: Vec<_> = ids
        .iter()
        .map(|id| {
            BoundTransport::bind(*id, "127.0.0.1:0".parse().unwrap(), tls_transport_cfg()).unwrap()
        })
        .collect();
    let addrs: Vec<_> = bounds.iter().map(|b| b.local_addr()).collect();
    let mut nodes = Vec::new();
    let mut sinks = Vec::new();
    for (i, b) in bounds.into_iter().enumerate() {
        let peers: Vec<_> = ids
            .iter()
            .enumerate()
            .filter(|(j, _)| *j != i)
            .map(|(j, id)| (*id, addrs[j]))
            .collect();
        let (tx, rx) = mpsc::channel::<Message>();
        nodes.push(
            b.start(peers, Box::new(move |_, m| tx.send(m).is_ok()))
                .unwrap(),
        );
        sinks.push(rx);
    }
    let t = Instant::now();
    loop {
        let mut all = true;
        for (i, n) in nodes.iter().enumerate() {
            for (j, id) in ids.iter().enumerate() {
                if i != j && !n.is_connected(*id) {
                    all = false;
                }
            }
        }
        if all {
            break;
        }
        assert!(
            t.elapsed() < Duration::from_secs(20),
            "mTLS mesh connect timeout"
        );
        thread::sleep(Duration::from_millis(10));
    }
    (nodes, sinks)
}

/// Control-plane replication over TLS: node 1 streams ordered acks to node 2 on
/// the link node 1 dialed; order and completeness must survive encryption.
#[test]
fn three_node_mtls_replicates_control_in_order() {
    let (nodes, sinks) = mesh();
    let n = 5_000u64;
    let mut dropped = 0u64;
    for seq in 0..n {
        let m = Message::AppendEntriesResp {
            term: 1,
            from: 1,
            to: 2,
            rejected: false,
            match_index: seq,
            conflict_index: 0,
            pending_fast: Vec::new(),
        };
        if nodes[0].send(m) == SendStatus::Dropped {
            dropped += 1;
        }
    }
    let mut last = 0u64;
    let mut count = 0u64;
    while count < n - dropped {
        let m = sinks[1].recv_timeout(Duration::from_secs(15)).unwrap();
        let Message::AppendEntriesResp {
            match_index, from, ..
        } = m
        else {
            panic!("unexpected: {m:?}")
        };
        assert_eq!(from, 1);
        assert!(match_index >= last, "order violated over TLS");
        last = match_index;
        count += 1;
    }
    assert_eq!(count + dropped, n);
}

/// Bulk replication over TLS: node 3 streams snapshot slices to node 1 on the
/// link node 1 dialed (so node 3 writes from its accepting side). Exercises the
/// bulk quota, control-first batching and reassembly across TLS records.
#[test]
fn three_node_mtls_replicates_snapshot_bulk_in_order() {
    let (nodes, sinks) = mesh();
    let chunk = 256 << 10;
    let k = 8u64;
    let total = chunk as u64 * k;
    let meta = SnapshotMeta {
        index: 10,
        term: 1,
        membership: Membership::new(vec![1, 2, 3], vec![]),
        crc32c: 0,
    };
    for i in 0..k {
        let data: Arc<[u8]> = (0..chunk)
            .map(|b| ((b as u64 + i) % 251) as u8)
            .collect::<Vec<u8>>()
            .into();
        let m = Message::SnapshotChunk {
            term: 1,
            from: 3,
            to: 1,
            meta: meta.clone(),
            offset: i * chunk as u64,
            total,
            data,
        };
        assert_eq!(
            nodes[2].send(m),
            SendStatus::Queued,
            "bulk outbox should hold {k} slices"
        );
    }
    let mut next_offset = 0u64;
    for _ in 0..k {
        let m = sinks[0].recv_timeout(Duration::from_secs(20)).unwrap();
        let Message::SnapshotChunk {
            offset,
            data,
            total: t,
            ..
        } = m
        else {
            panic!("unexpected: {m:?}")
        };
        assert_eq!(t, total);
        assert_eq!(offset, next_offset, "bulk order violated over TLS");
        assert_eq!(data.len(), chunk);
        let i = offset / chunk as u64;
        for (b, byte) in data.iter().enumerate() {
            assert_eq!(
                *byte,
                ((b as u64 + i) % 251) as u8,
                "bulk corruption over TLS"
            );
        }
        next_offset += chunk as u64;
    }
}

/// §49: the bulk token bucket applies to the TLS writer too — slices are paced
/// to the configured rate, order survives encryption, and control traffic
/// queued behind them is not delayed by the throttle.
#[test]
fn tls_bulk_rate_limit_paces_slices_and_spares_control() {
    const K: u64 = 16;
    const CHUNK: usize = 256 << 10;
    const RATE: u64 = 4 << 20; // 4 MiB/s: 4 MiB of slices takes ~1 s
    let mut cfg1 = tls_transport_cfg();
    cfg1.bulk_rate_bytes_per_sec = RATE;
    let a = BoundTransport::bind(1, "127.0.0.1:0".parse().unwrap(), cfg1).unwrap();
    let b = BoundTransport::bind(2, "127.0.0.1:0".parse().unwrap(), tls_transport_cfg()).unwrap();
    let (a_addr, b_addr) = (a.local_addr(), b.local_addr());
    let (tx, rx) = mpsc::channel::<Message>();
    let a = a.start(vec![(2, b_addr)], Box::new(|_, _| true)).unwrap();
    let _b = b
        .start(vec![(1, a_addr)], Box::new(move |_, m| tx.send(m).is_ok()))
        .unwrap();
    let t0 = Instant::now();
    while !a.is_connected(2) {
        assert!(t0.elapsed() < Duration::from_secs(20), "mTLS connect");
        thread::sleep(Duration::from_millis(10));
    }

    let total = K * CHUNK as u64;
    let meta = SnapshotMeta {
        index: 10,
        term: 1,
        membership: Membership::new(vec![1, 2], vec![]),
        crc32c: 0,
    };
    let t = Instant::now();
    for i in 0..K {
        let data: Arc<[u8]> = vec![i as u8; CHUNK].into();
        let m = Message::SnapshotChunk {
            term: 1,
            from: 1,
            to: 2,
            meta: meta.clone(),
            offset: i * CHUNK as u64,
            total,
            data,
        };
        assert_eq!(a.send(m), SendStatus::Queued);
    }
    let ctl = Instant::now();
    let ping = Message::AppendEntriesResp {
        term: 1,
        from: 1,
        to: 2,
        rejected: false,
        match_index: 0,
        conflict_index: 0,
        pending_fast: Vec::new(),
    };
    assert_eq!(a.send(ping.clone()), SendStatus::Queued);

    let mut offsets = Vec::new();
    let mut latency = None;
    while offsets.len() < K as usize {
        match rx.recv_timeout(Duration::from_secs(15)).unwrap() {
            Message::SnapshotChunk { offset, .. } => offsets.push(offset),
            m => {
                assert_eq!(m, ping);
                assert!(latency.is_none(), "one control message");
                latency = Some(ctl.elapsed());
            }
        }
    }
    let elapsed = t.elapsed();
    let latency = latency.expect("the control message arrived");
    assert!(
        latency < Duration::from_millis(500),
        "control latency under TLS throttling: {latency:?}"
    );
    assert!(
        elapsed >= Duration::from_millis(700),
        "the bucket must actually pace the slices: {elapsed:?}"
    );
    assert!(
        elapsed < Duration::from_secs(8),
        "paced, not stuck: {elapsed:?}"
    );
    let expect: Vec<u64> = (0..K).map(|i| i * CHUNK as u64).collect();
    assert_eq!(
        offsets, expect,
        "throttled slices keep their order over TLS"
    );
    eprintln!(
        "tls throttled {} MiB in {elapsed:?} ({:.2} MiB/s, configured {} MiB/s), control latency {latency:?}",
        total >> 20,
        total as f64 / elapsed.as_secs_f64() / (1 << 20) as f64,
        RATE >> 20
    );
}
