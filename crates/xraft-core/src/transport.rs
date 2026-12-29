//! Transport abstraction. The node never talks to a network directly; the host
//! feeds inbound messages into `step` and routes `take_messages` output through
//! a [`Transport`].
//!
//! Implementations must be non-blocking: `send` either queues the message or
//! reports [`SendStatus::Dropped`]. Raft tolerates loss (every message is
//! retried by the protocol), so dropping under back-pressure is safe — it only
//! costs liveness until the next round.

/// Outcome of [`Transport::send`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SendStatus {
    /// Accepted by the peer's outbox. Not an acknowledgement of delivery.
    Queued,
    /// Peer unknown, disconnected, or outbox full. The caller does not retry;
    /// Raft's heartbeats and election timeouts cover it.
    Dropped,
}

pub trait Transport: Send + Sync {
    fn send(&self, msg: crate::message::Message) -> SendStatus;

    /// Send a message on behalf of Raft group `group` (a process may host
    /// many). The default treats the transport as single-group and forwards to
    /// [`Transport::send`]; a transport that multiplexes groups over one
    /// connection per peer overrides this so the receiver can route by group.
    /// [`Transport::send`] is the group-0 case of this method.
    fn send_group(&self, group: u64, msg: crate::message::Message) -> SendStatus {
        let _ = group;
        self.send(msg)
    }

    /// Stop every thread and close every socket. Idempotent; also runs on
    /// drop, but an explicit call lets a node shut its transport down even
    /// when other handles to it still exist (tests hold one for fault
    /// injection, for example).
    fn shutdown(&self) {}

    /// The wire version negotiated with peer `node_id`, if a connection is
    /// established. `None` means unknown (no connection, or a transport that
    /// does not negotiate). The cross-node migration forwarder (§50.8) gates on
    /// this: a migration frame must never reach a peer that negotiated below
    /// [`crate::wire::WIRE_VERSION_MIGRATION`], which would refuse the tag and
    /// drop the shared Raft connection.
    fn peer_version(&self, node_id: u64) -> Option<u8> {
        let _ = node_id;
        None
    }
}

impl<T: Transport + ?Sized> Transport for std::sync::Arc<T> {
    fn send(&self, msg: crate::message::Message) -> SendStatus {
        (**self).send(msg)
    }

    fn send_group(&self, group: u64, msg: crate::message::Message) -> SendStatus {
        (**self).send_group(group, msg)
    }

    /// Forwarded, not defaulted: a node holds its transport behind an
    /// `Arc<dyn Transport>`, and `Node::shutdown` must stop the transport
    /// even while other handles (tests, for fault injection) still exist.
    fn shutdown(&self) {
        (**self).shutdown()
    }

    fn peer_version(&self, node_id: u64) -> Option<u8> {
        (**self).peer_version(node_id)
    }
}

/// A transport that swallows everything: single-node tests and benchmarks.
#[derive(Debug, Default, Clone, Copy)]
pub struct NullTransport;

impl Transport for NullTransport {
    fn send(&self, _: crate::message::Message) -> SendStatus {
        SendStatus::Dropped
    }
}
