//! A node daemon: G Raft groups on shared workers, a peer transport, a
//! management endpoint and a client request endpoint — in its own process, so
//! a benchmark's clients never share its cores.
//!
//! ```text
//! xraft-node --id=1 --listen=127.0.0.1:9001 --peers=2@127.0.0.1:9002,3@127.0.0.1:9003 \
//!            --admin=127.0.0.1:9101 --frontend=127.0.0.1:9201 --data=./n1 --groups=8
//! ```
//!
//! Prints one `ready ...` line with the bound addresses (port 0 is allowed) and
//! then serves until `--seconds` elapses, or forever when it is 0.
#![forbid(unsafe_code)]

use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread::JoinHandle;
use std::time::Duration;

use xraft_cli::{kv_read, Args};
use xraft_core::{Config, Error, Transport};
use xraft_kv::KvStateMachine;
use xraft_runtime::admin::{Admin, AdminConfig};
use xraft_runtime::controller;
use xraft_runtime::frontend::{DiscoverFn, Frontend, FrontendConfig};
use xraft_runtime::meta::{frontend_discovery, MemberEntry, MetaOp, MetaRouter, MetaTable};
use xraft_runtime::{GroupOptions, Server, ServerConfig};
use xraft_transport::{BoundTransport, TcpTransportConfig};
use xraft_wal::{SharedDomain, SharedOptions, Wal, WalOptions};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let a = Args::parse()?;
    let id = a.num("id", 1);
    let groups = a.num("groups", 1).max(1);
    let seconds = a.num("seconds", 0);
    let data = a.text("data", "");
    if data.is_empty() {
        return Err("--data=<dir> is required".into());
    }
    // `--peers=2@host:port,3@host:port`; this node's own id must not appear.
    let mut peers: Vec<(u64, SocketAddr)> = Vec::new();
    for p in a.list("peers") {
        let (pid, addr) = p
            .split_once('@')
            .ok_or_else(|| format!("--peers entry {p}: expected id@host:port"))?;
        let pid: u64 = pid.parse()?;
        if pid == id {
            return Err(format!("--peers lists this node ({id})").into());
        }
        peers.push((pid, addr.parse()?));
    }
    let mut voters: Vec<u64> = peers.iter().map(|(p, _)| *p).collect();
    voters.push(id);
    voters.sort_unstable();

    let mut cfg = ServerConfig {
        tick: Duration::from_millis(a.num("tick-ms", 10).max(1)),
        ..Default::default()
    };
    if a.num("workers", 0) > 0 {
        cfg.workers = a.num("workers", 0) as usize;
    }
    // 0 means "size the pool to the host"; see ServerConfig::fsync_threads.
    cfg.fsync_threads = a.num("fsync", 4) as usize;
    let fsync_threads = cfg.effective_fsync_threads();
    let workers = cfg.workers;

    #[cfg(feature = "tls")]
    let tls = xraft_cli::build_tls(&a)?;

    let net = TcpTransportConfig {
        connect_backoff: Duration::from_millis(20),
        #[cfg(feature = "tls")]
        tls: tls.clone(),
        ..Default::default()
    };
    let bound = BoundTransport::bind(id, a.addr("listen", "127.0.0.1:0"), net)?;
    let peer_addr = bound.local_addr();
    let factory: xraft_runtime::TransportFactory =
        Box::new(move |sink| Ok(bound.start(peers, sink)? as Arc<dyn Transport>));
    let server = Arc::new(Server::start(cfg.clone(), factory)?);

    let segment_size = a.num("segment-mb", 4).max(1) * 1024 * 1024;
    let prealloc = a.num("prealloc", 0) > 0;
    // `--domains=0` keeps one WAL per group; K>0 hosts the groups in K shared
    // durability domains. The measured rule is K ≈ fsync_threads (§32.4).
    let domain_count = a.num("domains", 0) as usize;
    let domains: Vec<SharedDomain> = (0..domain_count)
        .map(|k| {
            SharedDomain::open_with(
                std::path::Path::new(&data).join(format!("d{k}")),
                SharedOptions {
                    segment_size,
                    preallocate: prealloc,
                },
            )
        })
        .collect::<Result<_, _>>()?;
    let wal_opts = WalOptions::default()
        .with_segment_size(segment_size)
        .with_preallocate(prealloc);
    let opts = GroupOptions {
        snapshot_entries: a.num("snapshot-entries", 0),
        snapshot_bytes: a.num("snapshot-mb", 16) * 1024 * 1024,
        ..GroupOptions::from(&cfg)
    };
    for g in 0..groups {
        let store: Box<dyn xraft_core::LogStore> = if domains.is_empty() {
            Box::new(Wal::open_with(
                std::path::Path::new(&data).join(format!("group-{g}")),
                wal_opts.clone(),
            )?)
        } else {
            Box::new(domains[(g as usize) % domains.len()].group(g))
        };
        server.open_group(
            g,
            Config::new(id, voters.clone())
                .with_election_tick(a.num("election-tick", 20) as usize)
                .with_heartbeat_tick(a.num("heartbeat-tick", 5) as usize),
            KvStateMachine::new(),
            store,
            Some(opts.clone()),
        )?;
    }

    // §47: an optional metadata group hosts the member directory used for
    // service discovery (dynamic peer frontend resolution + self-registration).
    let meta_group: Option<u64> = a.text("meta-group", "").parse().ok();
    let meta_router = if let Some(g) = meta_group {
        let store = Box::new(Wal::open_with(
            std::path::Path::new(&data).join(format!("meta-{g}")),
            wal_opts.clone(),
        )?);
        let h = server.open_group(
            g,
            Config::new(id, voters.clone())
                .with_election_tick(a.num("election-tick", 20) as usize)
                .with_heartbeat_tick(a.num("heartbeat-tick", 5) as usize),
            MetaTable::new(),
            store,
            Some(opts.clone()),
        )?;
        Some(Arc::new(MetaRouter::new(h)?))
    } else {
        None
    };

    let admin = Admin::start(
        AdminConfig {
            node: id,
            listen: a.addr("admin", "127.0.0.1:0"),
            meta_group,
            #[cfg(feature = "tls")]
            tls: tls.clone(),
            ..Default::default()
        },
        server.clone(),
    )?;
    let frontend = Frontend::start(
        FrontendConfig {
            listen: a.addr("frontend", "127.0.0.1:0"),
            max_connections: a.num("max-conns", 64) as usize,
            max_inflight: a.num("max-inflight", 4096) as usize,
            max_request_bytes: a.num("max-request-kb", 1024) as usize * 1024,
            io_timeout: Duration::from_secs(a.num("io-timeout-s", 5).max(1)),
            read: kv_read(),
            // §39: forward requests that land on a follower to the leader's
            // frontend. `--peer-frontends=2@host:port,...` maps node ids to
            // their frontend addresses; `--forward=1` enables it.
            forward: a.num("forward", 0) > 0,
            // §47: resolve peer frontends from the member directory when a meta
            // group is configured; static --peer-frontends still takes priority.
            discover: meta_router.as_ref().map(|r| {
                Arc::new(frontend_discovery(r.clone(), Duration::from_secs(1))) as DiscoverFn
            }),
            peer_frontends: {
                let mut m = std::collections::HashMap::new();
                for p in a.list("peer-frontends") {
                    let (pid, addr) = p.split_once('@').ok_or_else(|| {
                        format!("--peer-frontends entry {p}: expected id@host:port")
                    })?;
                    m.insert(pid.parse::<u64>()?, addr.parse::<SocketAddr>()?);
                }
                m
            },
            #[cfg(feature = "tls")]
            tls: tls.clone(),
        },
        server.clone(),
    )?;

    // §47: self-register this node's addresses into the member directory so
    // peers discover its frontend without static config. The meta leader
    // registers locally; a follower routes registration to the leader's admin
    // (learned from the directory) and retries until it lands.
    let stop = Arc::new(AtomicBool::new(false));
    let registrar: Option<JoinHandle<()>> = meta_router.as_ref().map(|r| {
        let r = r.clone();
        let stop = stop.clone();
        let server = server.clone();
        let (peer, admin_a, fe) = (peer_addr, admin.local_addr(), frontend.local_addr());
        std::thread::Builder::new()
            .name("xraft-registrar".into())
            .spawn(move || register_member(r, server, id, peer, admin_a, fe, stop))
            .expect("spawn registrar")
    });

    println!(
        "ready id={id} peer={peer_addr} admin={} frontend={} groups={groups} workers={workers} fsync={fsync_threads} domains={domain_count}",
        admin.local_addr(),
        frontend.local_addr(),
    );
    // A harness reads the line above through a pipe: without this it waits.
    let _ = std::io::Write::flush(&mut std::io::stdout());

    let deadline = (seconds > 0).then(|| std::time::Instant::now() + Duration::from_secs(seconds));
    loop {
        if let Some(d) = deadline {
            if std::time::Instant::now() >= d {
                break;
            }
        }
        if !server.running() {
            break;
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    stop.store(true, Ordering::SeqCst);
    if let Some(h) = registrar {
        let _ = h.join();
    }
    frontend.shutdown();
    admin.shutdown();
    // Dropping the last handle stops every worker and flushes every log.
    drop(server);
    Ok(())
}

/// Self-register a node's addresses into the meta member directory (§47). Tries
/// a local propose first (succeeds when this node leads meta); on `NotLeader`,
/// refreshes the directory, finds the leader's admin address, and registers via
/// `POST /member` there. Retries with backoff until registered or stopped.
fn register_member(
    router: Arc<MetaRouter>,
    server: Arc<Server>,
    id: u64,
    peer: SocketAddr,
    admin: SocketAddr,
    frontend: SocketAddr,
    stop: Arc<AtomicBool>,
) {
    let op = MetaOp::PutMember {
        id,
        entry: MemberEntry {
            peer: peer.to_string(),
            admin: admin.to_string(),
            frontend: frontend.to_string(),
        },
    };
    let path = format!("/member?id={id}&peer={peer}&admin={admin}&frontend={frontend}");
    let meta = router.metadata_group().clone();
    let mut wait = Duration::from_millis(50);
    while !stop.load(Ordering::SeqCst) && server.running() {
        match meta.propose(op.encode()) {
            Ok(p) => {
                if p.wait_timeout(Duration::from_secs(2)).is_ok() {
                    return;
                }
            }
            Err(Error::NotLeader { leader_hint }) => {
                if let Some(hint) = leader_hint {
                    let _ = router.refresh();
                    if let Some(leader_admin) = router.member(hint).map(|e| e.admin) {
                        if let Ok(addr) = leader_admin.parse::<SocketAddr>() {
                            if let Ok((200, _)) =
                                controller::request(addr, "POST", &path, Duration::from_secs(2))
                            {
                                return;
                            }
                        }
                    }
                }
            }
            Err(_) => {}
        }
        std::thread::sleep(wait);
        wait = (wait * 2).min(Duration::from_secs(2));
    }
}
