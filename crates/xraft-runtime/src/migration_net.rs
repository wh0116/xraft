//! Cross-node range-migration channel (§50.8): the wire forward/ack data plane.
//!
//! The co-located forwarder (§50.7) proposes a `Forwarded` payload to a target
//! group through an in-process inbox. When the target's leader lives on another
//! node, the payload travels the Raft connection as a [`Message::MigrationForward`]
//! to that node, which proposes it locally and answers [`Message::MigrationForwardAck`].
//! This module holds the shared state both directions need — the local group
//! registry, a group→leader route table, the transport, and the ack correlation
//! table — plus the receive loop that fulfils inbound forwards and acks.
//!
//! Exactly-once is unchanged: the target deduplicates by the source's apply
//! index, so a forward retried after a lost ack applies once. The forwarder
//! gates every remote send on the peer's negotiated wire version: a migration
//! frame must never reach a peer below [`WIRE_VERSION_MIGRATION`], which would
//! refuse the tag and drop the shared Raft connection.
#![forbid(unsafe_code)]

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use xraft_core::{Command, Error, Message, Result, SendStatus, Transport};

use crate::runtime::Flags;
use crate::server::GroupHandle;
use crate::ProposalOk;

/// Budget of one remote forward attempt (send + await ack). The forwarder's
/// overall deadline bounds retries; the target's high-water mark makes them safe.
const REMOTE_ATTEMPT: Duration = Duration::from_secs(2);

/// An inbound migration message, intercepted by the runtime sink before the
/// Raft worker (these are not consensus traffic).
pub(crate) enum InboundMigration {
    /// A forward to propose to a locally-hosted target group, then ack.
    Forward {
        from_node: u64,
        source_group: u64,
        target_group: u64,
        request_id: u64,
        payloads: Vec<Vec<u8>>,
    },
    /// An ack fulfilling a forward this node sent.
    Ack {
        request_id: u64,
        result: Result<ProposalOk>,
    },
    /// A read to run against a locally-hosted group's state machine, then ack
    /// with the serialized result (§50.9, `migration` feature).
    #[cfg(feature = "migration")]
    Read {
        from_node: u64,
        target_group: u64,
        request_id: u64,
        kind: u8,
        start: String,
        end: String,
        arg: u64,
    },
    /// An ack fulfilling a read this node sent (§50.9).
    #[cfg(feature = "migration")]
    ReadAck {
        request_id: u64,
        result: Result<Vec<u8>>,
    },
}

/// Read shapes the executor requests of a remote group (§50.9).
#[cfg(feature = "migration")]
pub(crate) const READ_META: u8 = 0;
#[cfg(feature = "migration")]
pub(crate) const READ_RANGE: u8 = 1;
#[cfg(feature = "migration")]
pub(crate) const READ_HIGH: u8 = 2;

/// Where a target group's leader is, relative to this process.
pub(crate) enum Route {
    /// Hosted here and leading: propose through the local inbox.
    Local,
    /// Leading on node `u64`: send a wire forward there.
    Remote(u64),
    /// No route known yet (retryable).
    Unknown,
}

/// Shared cross-node migration state (§50.8). Non-generic: the registry holds
/// type-erased [`GroupHandle`]s, so the generic forwarder can use it unchanged.
pub(crate) struct MigrationNet {
    /// Locally-hosted groups, shared with `Server.groups` (the same `Arc`).
    pub registry: Arc<Mutex<HashMap<u64, GroupHandle>>>,
    /// group → leader node, filled by the scheduler or an ack's leader hint.
    directory: Mutex<HashMap<u64, u64>>,
    transport: OnceLock<Arc<dyn Transport>>,
    self_id: AtomicU64,
    waiters: Mutex<HashMap<u64, std::sync::mpsc::Sender<Result<ProposalOk>>>>,
    #[cfg(feature = "migration")]
    read_waiters: Mutex<HashMap<u64, std::sync::mpsc::Sender<Result<Vec<u8>>>>>,
    next_id: AtomicU64,
    inbound_tx: std::sync::mpsc::SyncSender<InboundMigration>,
    inbound_rx: Mutex<Option<std::sync::mpsc::Receiver<InboundMigration>>>,
}

impl MigrationNet {
    pub fn new(capacity: usize) -> Self {
        let (tx, rx) = std::sync::mpsc::sync_channel(capacity.max(1));
        MigrationNet {
            registry: Arc::new(Mutex::new(HashMap::new())),
            directory: Mutex::new(HashMap::new()),
            transport: OnceLock::new(),
            self_id: AtomicU64::new(0),
            waiters: Mutex::new(HashMap::new()),
            #[cfg(feature = "migration")]
            read_waiters: Mutex::new(HashMap::new()),
            next_id: AtomicU64::new(1),
            inbound_tx: tx,
            inbound_rx: Mutex::new(Some(rx)),
        }
    }

    pub fn set_transport(&self, t: Arc<dyn Transport>) {
        let _ = self.transport.set(t);
    }

    fn transport(&self) -> Option<Arc<dyn Transport>> {
        self.transport.get().cloned()
    }

    pub fn set_self_id(&self, id: u64) {
        self.self_id.store(id, Ordering::Relaxed);
    }

    fn self_id(&self) -> u64 {
        self.self_id.load(Ordering::Relaxed)
    }

    /// Record (or refresh) the node leading `group` — the scheduler's placement
    /// or a `NotLeader` hint from an ack.
    pub fn set_route(&self, group: u64, node: u64) {
        self.directory.lock().unwrap().insert(group, node);
    }

    /// Resolve where to send a forward for `target`: local inbox, a remote
    /// leader, or unknown. A locally-hosted follower still routes to its leader.
    pub fn resolve(&self, target: u64) -> Route {
        if let Some(h) = self.registry.lock().unwrap().get(&target) {
            if h.is_leader() {
                return Route::Local;
            }
            if let Some(l) = h.leader_id() {
                if l != self.self_id() {
                    return Route::Remote(l);
                }
            }
        }
        match self.directory.lock().unwrap().get(&target) {
            Some(&n) if n != self.self_id() => Route::Remote(n),
            Some(_) => Route::Local,
            None => Route::Unknown,
        }
    }

    /// Forward a batch of payloads to `target`'s leader on `node`, awaiting one
    /// ack for the whole batch (§50.15). The target applies them as one log
    /// batch; one round trip per batch, not per op. Retryable errors (no route,
    /// legacy peer, dropped send, timeout, overload) let the forwarder retry;
    /// the target deduplicates. A `NotLeader` hint lets the caller re-route.
    pub fn send_forward(
        &self,
        source: u64,
        target: u64,
        node: u64,
        payloads: Vec<Vec<u8>>,
    ) -> Result<ProposalOk> {
        let t = self.transport().ok_or(Error::NotStarted)?;
        if t.peer_version(node).unwrap_or(0) < xraft_core::wire::WIRE_VERSION_MIGRATION {
            // Legacy peer (or not yet negotiated): never put a migration frame
            // on a connection that would refuse it and drop.
            return Err(Error::Overloaded);
        }
        let request_id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = std::sync::mpsc::channel();
        self.waiters.lock().unwrap().insert(request_id, tx);
        let msg = Message::MigrationForward {
            term: 0,
            from: self.self_id(),
            to: node,
            source_group: source,
            target_group: target,
            request_id,
            payloads,
        };
        if t.send_group(target, msg) == SendStatus::Dropped {
            self.waiters.lock().unwrap().remove(&request_id);
            return Err(Error::Overloaded);
        }
        match rx.recv_timeout(REMOTE_ATTEMPT) {
            Ok(r) => r,
            Err(_) => {
                self.waiters.lock().unwrap().remove(&request_id);
                Err(Error::ProposalDropped)
            }
        }
    }

    fn fulfill(&self, request_id: u64, result: Result<ProposalOk>) {
        if let Some(tx) = self.waiters.lock().unwrap().remove(&request_id) {
            let _ = tx.send(result);
        }
    }

    /// Read a remote group's state machine (§50.9): send a [`Message::MigrationRead`]
    /// to `target`'s leader on `node` and await the serialized result. Same
    /// version gate and retryable-error semantics as [`Self::send_forward`]; a
    /// `NotLeader` hint lets the caller re-route.
    #[cfg(feature = "migration")]
    pub fn send_read(
        &self,
        target: u64,
        node: u64,
        kind: u8,
        start: String,
        end: String,
        arg: u64,
    ) -> Result<Vec<u8>> {
        let t = self.transport().ok_or(Error::NotStarted)?;
        if t.peer_version(node).unwrap_or(0) < xraft_core::wire::WIRE_VERSION_MIGRATION {
            return Err(Error::Overloaded);
        }
        let request_id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = std::sync::mpsc::channel();
        self.read_waiters.lock().unwrap().insert(request_id, tx);
        let msg = Message::MigrationRead {
            term: 0,
            from: self.self_id(),
            to: node,
            target_group: target,
            request_id,
            kind,
            start,
            end,
            arg,
        };
        if t.send_group(target, msg) == SendStatus::Dropped {
            self.read_waiters.lock().unwrap().remove(&request_id);
            return Err(Error::Overloaded);
        }
        match rx.recv_timeout(REMOTE_ATTEMPT) {
            Ok(r) => r,
            Err(_) => {
                self.read_waiters.lock().unwrap().remove(&request_id);
                Err(Error::ProposalDropped)
            }
        }
    }

    #[cfg(feature = "migration")]
    fn fulfill_read(&self, request_id: u64, result: Result<Vec<u8>>) {
        if let Some(tx) = self.read_waiters.lock().unwrap().remove(&request_id) {
            let _ = tx.send(result);
        }
    }

    /// Route an inbound migration message from the sink. A full channel drops
    /// it (returns false): the forwarder retries, the target deduplicates.
    pub fn inbound(&self, m: InboundMigration) -> bool {
        self.inbound_tx.send(m).is_ok()
    }

    fn take_rx(&self) -> Option<std::sync::mpsc::Receiver<InboundMigration>> {
        self.inbound_rx.lock().unwrap().take()
    }
}

/// Decode an ack's compact result into the forwarder's `Result<ProposalOk>`.
pub(crate) fn ack_result(code: u8, last_index: u64, leader_hint: u64) -> Result<ProposalOk> {
    match code {
        0 => Ok(ProposalOk {
            first_index: last_index,
            last_index,
            term: 0,
            duplicate: false,
        }),
        1 => Err(Error::NotLeader {
            leader_hint: (leader_hint != 0).then_some(leader_hint),
        }),
        2 => Err(Error::Overloaded),
        _ => Err(Error::ProposalDropped),
    }
}

/// The receive loop (§50.8): propose inbound forwards to their local target
/// group and ack the source; fulfil inbound acks against the waiter table.
pub(crate) fn migration_recv_loop(net: Arc<MigrationNet>, flags: Arc<Flags>, deadline: Duration) {
    let Some(rx) = net.take_rx() else {
        return;
    };
    while flags.is_running() {
        let m = match rx.recv_timeout(Duration::from_millis(100)) {
            Ok(m) => m,
            Err(std::sync::mpsc::RecvTimeoutError::Timeout) => continue,
            Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => return,
        };
        match m {
            InboundMigration::Forward {
                from_node,
                source_group,
                target_group,
                request_id,
                payloads,
            } => {
                let result = match net.registry.lock().unwrap().get(&target_group) {
                    Some(h) => h
                        .propose_commands(payloads.into_iter().map(Command::plain).collect())
                        .and_then(|p| p.wait_timeout(deadline)),
                    None => Err(Error::NotLeader { leader_hint: None }),
                };
                let (code, last_index, leader_hint) = match result {
                    Ok(ok) => (0u8, ok.last_index, 0u64),
                    Err(Error::NotLeader { leader_hint }) => (1, 0, leader_hint.unwrap_or(0)),
                    Err(Error::Overloaded) => (2, 0, 0),
                    Err(_) => (3, 0, 0),
                };
                if let Some(t) = net.transport() {
                    t.send_group(
                        source_group,
                        Message::MigrationForwardAck {
                            term: 0,
                            from: net.self_id(),
                            to: from_node,
                            request_id,
                            code,
                            last_index,
                            leader_hint,
                        },
                    );
                }
            }
            InboundMigration::Ack { request_id, result } => net.fulfill(request_id, result),
            #[cfg(feature = "migration")]
            InboundMigration::Read {
                from_node,
                target_group,
                request_id,
                kind,
                start,
                end,
                arg,
            } => {
                let result = match net.registry.lock().unwrap().get(&target_group) {
                    Some(h) => run_read(h, kind, &start, &end, arg, deadline),
                    None => Err(Error::NotLeader { leader_hint: None }),
                };
                let (code, payload, leader_hint) = match result {
                    Ok(bytes) => (0u8, bytes, 0u64),
                    Err(Error::NotLeader { leader_hint }) => {
                        (1, Vec::new(), leader_hint.unwrap_or(0))
                    }
                    Err(Error::Overloaded) => (2, Vec::new(), 0),
                    Err(_) => (3, Vec::new(), 0),
                };
                if let Some(t) = net.transport() {
                    t.send_group(
                        target_group,
                        Message::MigrationReadAck {
                            term: 0,
                            from: net.self_id(),
                            to: from_node,
                            request_id,
                            code,
                            payload,
                            leader_hint,
                        },
                    );
                }
            }
            #[cfg(feature = "migration")]
            InboundMigration::ReadAck { request_id, result } => {
                net.fulfill_read(request_id, result)
            }
        }
    }
}

/// Run one fixed read shape against a local group's state machine, linearizably,
/// and serialize the result (§50.9). The downcast mirrors `GroupHandle::read_as`.
#[cfg(feature = "migration")]
fn run_read(
    h: &GroupHandle,
    kind: u8,
    start: &str,
    end: &str,
    arg: u64,
    deadline: Duration,
) -> Result<Vec<u8>> {
    use crate::meta::MetaTable;
    use xraft_core::StateMachine;
    use xraft_kv::KvStateMachine;
    match kind {
        READ_META => {
            let (bytes, _) = h
                .read_as(|sm: &MetaTable| sm.snapshot())?
                .wait_timeout(deadline)?;
            Ok(bytes)
        }
        READ_RANGE => {
            let (s, e) = (start.to_string(), end.to_string());
            let (bytes, _) = h
                .read_as(move |sm: &KvStateMachine| encode_pairs(&sm.range_pairs(&s, &e)))?
                .wait_timeout(deadline)?;
            Ok(bytes)
        }
        READ_HIGH => {
            let (bytes, _) = h
                .read_as(move |sm: &KvStateMachine| sm.forwarded_high(arg).to_le_bytes().to_vec())?
                .wait_timeout(deadline)?;
            Ok(bytes)
        }
        _ => Err(Error::InvalidConfig(format!(
            "unknown migration read kind {kind}"
        ))),
    }
}

/// Length-prefixed encoding of a range's pairs (§50.9): `[u32 n][u32 klen][k]
/// [u32 vlen][v]` per pair. Little-endian, matching the wire discipline.
#[cfg(feature = "migration")]
pub(crate) fn encode_pairs(pairs: &[(String, String)]) -> Vec<u8> {
    let mut out = Vec::new();
    out.extend_from_slice(&(pairs.len() as u32).to_le_bytes());
    for (k, v) in pairs {
        out.extend_from_slice(&(k.len() as u32).to_le_bytes());
        out.extend_from_slice(k.as_bytes());
        out.extend_from_slice(&(v.len() as u32).to_le_bytes());
        out.extend_from_slice(v.as_bytes());
    }
    out
}

/// Decode [`encode_pairs`]; a malformed image is an error, not a panic.
#[cfg(feature = "migration")]
pub(crate) fn decode_pairs(buf: &[u8]) -> Result<Vec<(String, String)>> {
    let mut p = 0usize;
    let take = |p: &mut usize, n: usize| -> Result<&[u8]> {
        if *p + n > buf.len() {
            return Err(Error::Protocol("truncated migration range".into()));
        }
        let s = &buf[*p..*p + n];
        *p += n;
        Ok(s)
    };
    let n = u32::from_le_bytes(take(&mut p, 4)?.try_into().unwrap()) as usize;
    let mut out = Vec::with_capacity(n.min(1024));
    for _ in 0..n {
        let kl = u32::from_le_bytes(take(&mut p, 4)?.try_into().unwrap()) as usize;
        let k = String::from_utf8(take(&mut p, kl)?.to_vec())
            .map_err(|_| Error::Protocol("migration range key not utf-8".into()))?;
        let vl = u32::from_le_bytes(take(&mut p, 4)?.try_into().unwrap()) as usize;
        let v = String::from_utf8(take(&mut p, vl)?.to_vec())
            .map_err(|_| Error::Protocol("migration range value not utf-8".into()))?;
        out.push((k, v));
    }
    Ok(out)
}

/// Decode a read ack's compact result (§50.9).
#[cfg(feature = "migration")]
pub(crate) fn read_ack_result(code: u8, payload: Vec<u8>, leader_hint: u64) -> Result<Vec<u8>> {
    match code {
        0 => Ok(payload),
        1 => Err(Error::NotLeader {
            leader_hint: (leader_hint != 0).then_some(leader_hint),
        }),
        2 => Err(Error::Overloaded),
        _ => Err(Error::ProposalDropped),
    }
}
