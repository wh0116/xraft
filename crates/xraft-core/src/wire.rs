//! Wire format for node-to-node traffic.
//!
//! Same envelope as the WAL frame plus a version byte, so disk and network
//! share one framing discipline and one CRC implementation:
//!
//! ```text
//! frame   := [u32 payload_len][u32 crc32c(version || payload)][u8 version][payload]
//! payload := [u8 tag][...]
//!   tag 0 Hello               : [u64 node_id]
//!   tag 1 RequestVote         : [u64 term][u64 from][u64 to][u64 last_log_index][u64 last_log_term]
//!   tag 2 RequestVoteResp     : [u64 term][u64 from][u64 to][u8 rejected][fast_records]
//!          fast_records       : [u32 n][record*]
//!          record             : [u64 client][u64 seq][u64 term][u32 data_len][data]
//!   tag 3 AppendEntries       : [u64 term][u64 from][u64 to][u64 prev_log_index][u64 prev_log_term]
//!                               [u64 commit][u32 n_entries][entry*]
//!          entry              : [u64 index][u64 term][u8 kind][u32 data_len][data]
//!                               kind 0 Normal, 1 Noop, 2 Config (encoded Membership),
//!                               3 Fast ordering record `[client][seq][command]`
//!   tag 4 AppendEntriesResp   : [u64 term][u64 from][u64 to][u8 rejected][u64 match_index][u64 conflict_index]
//!                               [fast_records]
//!   tag 5 SnapshotChunk      : [u64 term][u64 from][u64 to][u64 index][u64 snap_term]
//!                               [u32 meta_len][membership][u64 offset][u64 total][u32 data_len][data]
//!   tag 6 InstallSnapshotResp : [u64 term][u64 from][u64 to][u64 last_index]
//!   tag 7 PreVote             : [u64 term][u64 from][u64 to][u64 last_log_index][u64 last_log_term]
//!   tag 8 PreVoteResp         : [u64 term][u64 from][u64 to][u8 rejected]
//!   tag 9 ReadIndex           : [u64 term][u64 from][u64 to][u64 request_id]
//!   tag 10 ReadIndexResp      : [u64 term][u64 from][u64 to][u64 request_id][u64 index]
//!   tag 11 HashProbe          : [u64 term][u64 from][u64 to][u64 first_chunk][u32 n][u64 hash*]
//!   tag 12 HashProbeResp      : [u64 term][u64 from][u64 to][u64 first_chunk][u32 n][u64 hash*]
//!   tag 13 Halt               : [u64 term][u64 from][u64 to][u64 chunk]
//!   tag 14 SnapshotChunkAck   : [u64 term][u64 from][u64 to][u64 offset]
//!   tag 15 FastAccept         : [u64 term][u64 from][u64 to][u32 n][record*]
//!   tag 16 FastAcceptResp     : [u64 term][u64 from][u64 to][u32 n][u64 client u64 seq]*[u8 accepted]
//!   tag 17 Group              : [u64 group][message]  — a Raft message of the
//!                               tagged shape above, on behalf of Raft group `group`
//!   tag 19 Negotiate (v6)     : [u64 id][u8 min][u8 max][u32 build_len][build]
//!   tag 20 Probe     (v6)     : [u64 id][u8 min][u8 max]
//! ```
//!
//! All integers are little-endian. `Hello` is exchanged once per connection
//! before any Raft message so both ends know which peer they are talking to.
//! The format is versioned by the envelope: a decoder rejects a version outside
//! its accepted range instead of guessing. Version 2 added Fast Mode fields to
//! existing messages; version 3 batched `FastAccept` / `FastAcceptResp`;
//! version 4 added the `Group` envelope so one connection per peer carries every
//! Raft group; version 5 added the snapshot CRC-32C.
//!
//! # Version negotiation (v6)
//!
//! A deployed v5 peer refuses any other envelope version, refuses trailing
//! bytes in `Hello`, and refuses unknown tags. So a new node **cannot** announce
//! its capabilities in band on the data connection without being refused. The
//! handshake therefore discovers capability out of band:
//!
//! 1. the dialer opens a throwaway connection and sends `Probe` at v6. A v6
//!    acceptor answers with its `Negotiate` and closes; an older acceptor
//!    refuses the version byte and closes. Either way the data connection is
//!    untouched, and a failure is read as "v5 only" — the conservative answer.
//! 2. the dialer picks `v = min(own_max, peer_max)` and sends the data
//!    handshake at `v`: `Negotiate` if `v >= 6`, the frozen v5 `Hello` otherwise.
//! 3. the acceptor learns `v` from that frame's envelope version, replies in
//!    kind, and both ends encode and decode at `v` for the connection's life.
//!
//! A bare `Raft` payload (tag 1–18) is still accepted and means group 0, which
//! keeps a single-group node's traffic unchanged on the wire.
#![forbid(unsafe_code)]

use std::sync::Arc;

use crate::crc32c::crc32c;
use crate::error::{Error, Result};
use crate::fast::FastRecord;
use crate::message::{Entry, EntryType, Message};
use crate::storage::SnapshotMeta;

/// Oldest version this build still speaks. A node pinned to it behaves exactly
/// like a deployed node of that version: it emits only that version and refuses
/// every other, which is what makes a mixed-version cluster testable.
pub const WIRE_VERSION_MIN: u8 = 5;
/// Newest version this build speaks. Version 7 added the cross-node
/// range-migration forward/ack (`MigrationForward` / `MigrationForwardAck`);
/// version 6 added the negotiation handshake (`Negotiate` / `Probe`); version 5
/// added the snapshot CRC-32C; version 4 the `Group` envelope; version 3 batched
/// `FastAccept`/`FastAcceptResp`.
///
/// The v5 `Hello` byte layout is frozen: it is the one frame every peer this
/// build may meet can parse, so it is what a connection falls back to.
pub const WIRE_VERSION_MAX: u8 = 7;
/// Version that introduced the negotiation handshake.
pub const WIRE_VERSION_NEGOTIATE: u8 = 6;
/// Version that introduced the cross-node migration forward/ack (§50.8).
pub const WIRE_VERSION_MIGRATION: u8 = 7;
/// Largest accepted payload. Matches the WAL record cap; anything above is
/// treated as corruption and the connection is dropped.
pub const MAX_PAYLOAD: usize = 64 * 1024 * 1024;
pub const FRAME_HEADER: usize = 8;

pub const TAG_HELLO: u8 = 0;
pub const TAG_REQUEST_VOTE: u8 = 1;
pub const TAG_REQUEST_VOTE_RESP: u8 = 2;
pub const TAG_APPEND_ENTRIES: u8 = 3;
pub const TAG_APPEND_ENTRIES_RESP: u8 = 4;
pub const TAG_SNAPSHOT_CHUNK: u8 = 5;
pub const TAG_INSTALL_SNAPSHOT_RESP: u8 = 6;
pub const TAG_PRE_VOTE: u8 = 7;
pub const TAG_PRE_VOTE_RESP: u8 = 8;
pub const TAG_READ_INDEX: u8 = 9;
pub const TAG_READ_INDEX_RESP: u8 = 10;
pub const TAG_HASH_PROBE: u8 = 11;
pub const TAG_HASH_PROBE_RESP: u8 = 12;
pub const TAG_HALT: u8 = 13;
pub const TAG_SNAPSHOT_CHUNK_ACK: u8 = 14;
pub const TAG_FAST_ACCEPT: u8 = 15;
pub const TAG_FAST_ACCEPT_RESP: u8 = 16;
pub const TAG_GROUP: u8 = 17;
pub const TAG_TRANSFER_LEADER: u8 = 18;
pub const TAG_NEGOTIATE: u8 = 19;
pub const TAG_PROBE: u8 = 20;
pub const TAG_MIGRATION_FORWARD: u8 = 21;
pub const TAG_MIGRATION_FORWARD_ACK: u8 = 22;
pub const TAG_MIGRATION_READ: u8 = 23;
pub const TAG_MIGRATION_READ_ACK: u8 = 24;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Wire {
    Hello(u64),
    /// Version-6 data-connection handshake: who I am, the version range I
    /// speak, and which build I am. Both ends send one; the envelope version of
    /// this frame *is* the negotiated version, so the acceptor learns it without
    /// a second round trip.
    Negotiate {
        id: u64,
        min: u8,
        max: u8,
        build: String,
    },
    /// Capability probe on a throwaway connection. The acceptor answers with
    /// its own `Negotiate` and closes; nothing is installed. A peer that cannot
    /// parse this frame closes instead, which is how an old peer is recognised
    /// without ever disturbing the data connection.
    Probe {
        id: u64,
        min: u8,
        max: u8,
    },
    /// A Raft message of the (single) group a node runs — the group-0 case of
    /// [`Wire::Group`], kept so single-group nodes need no envelope.
    Raft(Message),
    /// A Raft message on behalf of group `group`. Every group a pair of nodes
    /// replicate shares their one connection; the envelope is 9 bytes.
    Group {
        group: u64,
        msg: Message,
    },
}

impl From<(u64, Message)> for Wire {
    fn from((group, msg): (u64, Message)) -> Self {
        Wire::Group { group, msg }
    }
}

#[inline]
fn put_u32(out: &mut Vec<u8>, v: u32) {
    out.extend_from_slice(&v.to_le_bytes());
}

#[inline]
fn put_u64(out: &mut Vec<u8>, v: u64) {
    out.extend_from_slice(&v.to_le_bytes());
}

#[inline]
fn put_str(out: &mut Vec<u8>, s: &str) {
    put_u32(out, s.len() as u32);
    out.extend_from_slice(s.as_bytes());
}

struct Reader<'a> {
    p: &'a [u8],
}

impl<'a> Reader<'a> {
    fn take(&mut self, n: usize) -> Result<&'a [u8]> {
        if self.p.len() < n {
            return Err(Error::Protocol("truncated payload".into()));
        }
        let (a, b) = self.p.split_at(n);
        self.p = b;
        Ok(a)
    }
    fn u8(&mut self) -> Result<u8> {
        Ok(self.take(1)?[0])
    }
    fn u32(&mut self) -> Result<u32> {
        Ok(u32::from_le_bytes(self.take(4)?.try_into().unwrap()))
    }
    fn u64(&mut self) -> Result<u64> {
        Ok(u64::from_le_bytes(self.take(8)?.try_into().unwrap()))
    }
    fn string(&mut self) -> Result<String> {
        let n = self.u32()? as usize;
        let bytes = self.take(n)?;
        String::from_utf8(bytes.to_vec())
            .map_err(|_| Error::Protocol("migration string is not utf-8".into()))
    }
    fn done(&self) -> Result<()> {
        if self.p.is_empty() {
            Ok(())
        } else {
            Err(Error::Protocol("trailing bytes in payload".into()))
        }
    }
    /// One length-prefixed fast record from the front.
    fn fast_record(&mut self) -> Result<FastRecord> {
        let (rec, rest) = FastRecord::decode(self.p)?;
        self.p = rest;
        Ok(rec)
    }
}

fn encode_entry(out: &mut Vec<u8>, e: &Entry) {
    put_u64(out, e.index);
    put_u64(out, e.term);
    out.push(match e.entry_type {
        EntryType::Normal => 0,
        EntryType::Noop => 1,
        EntryType::Config => 2,
        EntryType::Fast => 3,
        EntryType::Session => 4,
    });
    put_u32(out, e.data.len() as u32);
    out.extend_from_slice(&e.data);
}

fn decode_entry(r: &mut Reader) -> Result<Entry> {
    let index = r.u64()?;
    let term = r.u64()?;
    let kind = r.u8()?;
    let len = r.u32()? as usize;
    let data = r.take(len)?.to_vec();
    Ok(Entry {
        index,
        term,
        entry_type: match kind {
            0 => EntryType::Normal,
            1 => EntryType::Noop,
            2 => EntryType::Config,
            3 => EntryType::Fast,
            4 => EntryType::Session,
            _ => return Err(Error::Protocol(format!("unknown entry kind {kind}"))),
        },
        data,
    })
}

fn encode_fast_records(out: &mut Vec<u8>, records: &[FastRecord]) {
    FastRecord::encode_list(records, out);
}

fn decode_fast_records(r: &mut Reader) -> Result<Vec<FastRecord>> {
    let n = r.u32()? as usize;
    // A list's length is whatever the sender legitimately holds: a proposer
    // partitioned for a while accumulates an unresolved backlog with no
    // protocol bound, and an election report must carry it *complete* or a
    // fast-committed command could lose its only durable copy. So the honest
    // bound is the frame itself — each record costs at least 28 wire bytes —
    // not an invented count cap that a legitimate peer could exceed and then
    // never be able to talk to us again.
    if n > MAX_PAYLOAD / 28 {
        return Err(Error::Protocol(
            "fast record count exceeds frame cap".into(),
        ));
    }
    let mut out = Vec::with_capacity(n.min(1024));
    for _ in 0..n {
        out.push(r.fast_record()?);
    }
    Ok(out)
}

/// Encode the payload (everything after the version byte) at the newest
/// version, which supports every variant.
pub fn encode_payload(wire: &Wire, out: &mut Vec<u8>) {
    encode_payload_at(WIRE_VERSION_MAX, wire, out).expect("newest version encodes every variant");
}

/// Encode the payload at `version`. The negotiation frames exist only from
/// [`WIRE_VERSION_NEGOTIATE`]; asking for one at an older version is an error,
/// not a silent downgrade — the caller would otherwise believe the peer had
/// learned its capabilities.
pub fn encode_payload_at(version: u8, wire: &Wire, out: &mut Vec<u8>) -> Result<()> {
    match wire {
        Wire::Hello(id) => {
            out.push(TAG_HELLO);
            put_u64(out, *id);
        }
        Wire::Negotiate {
            id,
            min,
            max,
            build,
        } => {
            if version < WIRE_VERSION_NEGOTIATE {
                return Err(Error::Protocol(format!(
                    "Negotiate needs wire version {WIRE_VERSION_NEGOTIATE}, asked for {version}"
                )));
            }
            out.push(TAG_NEGOTIATE);
            put_u64(out, *id);
            out.push(*min);
            out.push(*max);
            put_u32(out, build.len() as u32);
            out.extend_from_slice(build.as_bytes());
        }
        Wire::Probe { id, min, max } => {
            if version < WIRE_VERSION_NEGOTIATE {
                return Err(Error::Protocol(format!(
                    "Probe needs wire version {WIRE_VERSION_NEGOTIATE}, asked for {version}"
                )));
            }
            out.push(TAG_PROBE);
            put_u64(out, *id);
            out.push(*min);
            out.push(*max);
        }
        Wire::Raft(msg) => encode_raft(version, msg, out)?,
        Wire::Group { group, msg } => {
            out.push(TAG_GROUP);
            put_u64(out, *group);
            encode_raft(version, msg, out)?;
        }
    }
    Ok(())
}

/// A Raft message as a payload of its own — `[tag][fields]` — shared by the
/// bare [`Wire::Raft`] envelope and by [`Wire::Group`], which prefixes it with
/// the group the message belongs to. The migration forward/ack exist only from
/// [`WIRE_VERSION_MIGRATION`]; encoding one below it is an error, not a silent
/// downgrade onto a connection whose peer would refuse the tag and drop it.
fn encode_raft(version: u8, msg: &Message, out: &mut Vec<u8>) -> Result<()> {
    match msg {
        Message::RequestVote {
            term,
            from,
            to,
            last_log_index,
            last_log_term,
        } => {
            out.push(TAG_REQUEST_VOTE);
            put_u64(out, *term);
            put_u64(out, *from);
            put_u64(out, *to);
            put_u64(out, *last_log_index);
            put_u64(out, *last_log_term);
        }
        Message::RequestVoteResp {
            term,
            from,
            to,
            rejected,
            pending_fast,
        } => {
            out.push(TAG_REQUEST_VOTE_RESP);
            put_u64(out, *term);
            put_u64(out, *from);
            put_u64(out, *to);
            out.push(*rejected as u8);
            encode_fast_records(out, pending_fast);
        }
        Message::PreVoteResp {
            term,
            from,
            to,
            rejected,
        } => {
            out.push(TAG_PRE_VOTE_RESP);
            put_u64(out, *term);
            put_u64(out, *from);
            put_u64(out, *to);
            out.push(*rejected as u8);
        }
        Message::PreVote {
            term,
            from,
            to,
            last_log_index,
            last_log_term,
        } => {
            out.push(TAG_PRE_VOTE);
            put_u64(out, *term);
            put_u64(out, *from);
            put_u64(out, *to);
            put_u64(out, *last_log_index);
            put_u64(out, *last_log_term);
        }
        Message::AppendEntries {
            term,
            from,
            to,
            prev_log_index,
            prev_log_term,
            entries,
            commit,
        } => {
            out.push(TAG_APPEND_ENTRIES);
            put_u64(out, *term);
            put_u64(out, *from);
            put_u64(out, *to);
            put_u64(out, *prev_log_index);
            put_u64(out, *prev_log_term);
            put_u64(out, *commit);
            put_u32(out, entries.len() as u32);
            for e in entries {
                encode_entry(out, e);
            }
        }
        Message::AppendEntriesResp {
            term,
            from,
            to,
            rejected,
            match_index,
            conflict_index,
            pending_fast,
        } => {
            out.push(TAG_APPEND_ENTRIES_RESP);
            put_u64(out, *term);
            put_u64(out, *from);
            put_u64(out, *to);
            out.push(*rejected as u8);
            put_u64(out, *match_index);
            put_u64(out, *conflict_index);
            encode_fast_records(out, pending_fast);
        }
        Message::SnapshotChunk {
            term,
            from,
            to,
            meta,
            offset,
            total,
            data,
        } => {
            out.push(TAG_SNAPSHOT_CHUNK);
            put_u64(out, *term);
            put_u64(out, *from);
            put_u64(out, *to);
            put_u64(out, meta.index);
            put_u64(out, meta.term);
            let mut membership = Vec::with_capacity(meta.membership.encoded_len());
            meta.membership.encode(&mut membership);
            put_u32(out, membership.len() as u32);
            out.extend_from_slice(&membership);
            put_u32(out, meta.crc32c);
            put_u64(out, *offset);
            put_u64(out, *total);
            put_u32(out, data.len() as u32);
            out.extend_from_slice(data);
        }
        Message::SnapshotChunkAck {
            term,
            from,
            to,
            offset,
        } => {
            out.push(TAG_SNAPSHOT_CHUNK_ACK);
            put_u64(out, *term);
            put_u64(out, *from);
            put_u64(out, *to);
            put_u64(out, *offset);
        }
        Message::InstallSnapshotResp {
            term,
            from,
            to,
            last_index,
        } => {
            out.push(TAG_INSTALL_SNAPSHOT_RESP);
            put_u64(out, *term);
            put_u64(out, *from);
            put_u64(out, *to);
            put_u64(out, *last_index);
        }
        Message::ReadIndex {
            term,
            from,
            to,
            request_id,
        } => {
            out.push(TAG_READ_INDEX);
            put_u64(out, *term);
            put_u64(out, *from);
            put_u64(out, *to);
            put_u64(out, *request_id);
        }
        Message::ReadIndexResp {
            term,
            from,
            to,
            request_id,
            index,
        } => {
            out.push(TAG_READ_INDEX_RESP);
            put_u64(out, *term);
            put_u64(out, *from);
            put_u64(out, *to);
            put_u64(out, *request_id);
            put_u64(out, *index);
        }
        Message::HashProbe {
            term,
            from,
            to,
            first_chunk,
            hashes,
        }
        | Message::HashProbeResp {
            term,
            from,
            to,
            first_chunk,
            hashes,
        } => {
            out.push(match msg {
                Message::HashProbe { .. } => TAG_HASH_PROBE,
                _ => TAG_HASH_PROBE_RESP,
            });
            put_u64(out, *term);
            put_u64(out, *from);
            put_u64(out, *to);
            put_u64(out, *first_chunk);
            put_u32(out, hashes.len() as u32);
            for h in hashes {
                put_u64(out, *h);
            }
        }
        Message::Halt {
            term,
            from,
            to,
            chunk,
        } => {
            out.push(TAG_HALT);
            put_u64(out, *term);
            put_u64(out, *from);
            put_u64(out, *to);
            put_u64(out, *chunk);
        }
        Message::FastAccept {
            term,
            from,
            to,
            recs,
        } => {
            out.push(TAG_FAST_ACCEPT);
            put_u64(out, *term);
            put_u64(out, *from);
            put_u64(out, *to);
            encode_fast_records(out, recs);
        }
        Message::FastAcceptResp {
            term,
            from,
            to,
            ids,
            accepted,
        } => {
            out.push(TAG_FAST_ACCEPT_RESP);
            put_u64(out, *term);
            put_u64(out, *from);
            put_u64(out, *to);
            put_u32(out, ids.len() as u32);
            for id in ids {
                put_u64(out, id.client);
                put_u64(out, id.seq);
            }
            out.push(*accepted as u8);
        }
        Message::TransferLeader {
            term,
            from,
            to,
            target,
        } => {
            out.push(TAG_TRANSFER_LEADER);
            put_u64(out, *term);
            put_u64(out, *from);
            put_u64(out, *to);
            put_u64(out, *target);
        }
        Message::MigrationForward {
            term,
            from,
            to,
            source_group,
            target_group,
            request_id,
            payloads,
        } => {
            if version < WIRE_VERSION_MIGRATION {
                return Err(Error::Protocol(format!(
                    "MigrationForward needs wire version {WIRE_VERSION_MIGRATION}, asked for {version}"
                )));
            }
            out.push(TAG_MIGRATION_FORWARD);
            put_u64(out, *term);
            put_u64(out, *from);
            put_u64(out, *to);
            put_u64(out, *source_group);
            put_u64(out, *target_group);
            put_u64(out, *request_id);
            put_u32(out, payloads.len() as u32);
            for p in payloads {
                put_u32(out, p.len() as u32);
                out.extend_from_slice(p);
            }
        }
        Message::MigrationForwardAck {
            term,
            from,
            to,
            request_id,
            code,
            last_index,
            leader_hint,
        } => {
            if version < WIRE_VERSION_MIGRATION {
                return Err(Error::Protocol(format!(
                    "MigrationForwardAck needs wire version {WIRE_VERSION_MIGRATION}, asked for {version}"
                )));
            }
            out.push(TAG_MIGRATION_FORWARD_ACK);
            put_u64(out, *term);
            put_u64(out, *from);
            put_u64(out, *to);
            put_u64(out, *request_id);
            out.push(*code);
            put_u64(out, *last_index);
            put_u64(out, *leader_hint);
        }
        Message::MigrationRead {
            term,
            from,
            to,
            target_group,
            request_id,
            kind,
            start,
            end,
            arg,
        } => {
            if version < WIRE_VERSION_MIGRATION {
                return Err(Error::Protocol(format!(
                    "MigrationRead needs wire version {WIRE_VERSION_MIGRATION}, asked for {version}"
                )));
            }
            out.push(TAG_MIGRATION_READ);
            put_u64(out, *term);
            put_u64(out, *from);
            put_u64(out, *to);
            put_u64(out, *target_group);
            put_u64(out, *request_id);
            out.push(*kind);
            put_str(out, start);
            put_str(out, end);
            put_u64(out, *arg);
        }
        Message::MigrationReadAck {
            term,
            from,
            to,
            request_id,
            code,
            payload,
            leader_hint,
        } => {
            if version < WIRE_VERSION_MIGRATION {
                return Err(Error::Protocol(format!(
                    "MigrationReadAck needs wire version {WIRE_VERSION_MIGRATION}, asked for {version}"
                )));
            }
            out.push(TAG_MIGRATION_READ_ACK);
            put_u64(out, *term);
            put_u64(out, *from);
            put_u64(out, *to);
            put_u64(out, *request_id);
            out.push(*code);
            put_u32(out, payload.len() as u32);
            out.extend_from_slice(payload);
            put_u64(out, *leader_hint);
        }
    }
    Ok(())
}

/// Decode a payload at the newest version.
pub fn decode_payload(payload: &[u8]) -> Result<Wire> {
    decode_payload_at(WIRE_VERSION_MAX, payload)
}

/// Decode a payload that arrived under envelope `version`. The negotiation
/// tags are refused below [`WIRE_VERSION_NEGOTIATE`] even though a well-behaved
/// encoder would never put them there: a corrupt or hostile peer must not be
/// able to make an old-version connection look like a negotiated one.
pub fn decode_payload_at(version: u8, payload: &[u8]) -> Result<Wire> {
    let mut r = Reader { p: payload };
    let tag = r.u8()?;
    if tag == TAG_HELLO {
        let id = r.u64()?;
        r.done()?;
        return Ok(Wire::Hello(id));
    }
    if tag == TAG_NEGOTIATE || tag == TAG_PROBE {
        if version < WIRE_VERSION_NEGOTIATE {
            return Err(Error::Protocol(format!(
                "handshake tag {tag} needs wire version {WIRE_VERSION_NEGOTIATE}, got {version}"
            )));
        }
        let id = r.u64()?;
        let min = r.u8()?;
        let max = r.u8()?;
        if min > max {
            return Err(Error::Protocol(format!(
                "handshake version range {min}..{max} is empty"
            )));
        }
        if tag == TAG_PROBE {
            r.done()?;
            return Ok(Wire::Probe { id, min, max });
        }
        let len = r.u32()? as usize;
        let build = String::from_utf8(r.take(len)?.to_vec())
            .map_err(|_| Error::Protocol("build id is not utf-8".into()))?;
        r.done()?;
        return Ok(Wire::Negotiate {
            id,
            min,
            max,
            build,
        });
    }
    if tag == TAG_GROUP {
        let group = r.u64()?;
        let msg = decode_raft(version, &mut r)?;
        r.done()?;
        return Ok(Wire::Group { group, msg });
    }
    let msg = decode_raft_tag(version, tag, &mut r)?;
    r.done()?;
    Ok(Wire::Raft(msg))
}

/// One Raft message — `[tag][fields]` — from the front of `r`.
fn decode_raft(version: u8, r: &mut Reader) -> Result<Message> {
    let tag = r.u8()?;
    decode_raft_tag(version, tag, r)
}

/// One Raft message whose tag has already been read.
fn decode_raft_tag(version: u8, tag: u8, r: &mut Reader) -> Result<Message> {
    let msg = match tag {
        TAG_REQUEST_VOTE => {
            let term = r.u64()?;
            let from = r.u64()?;
            let to = r.u64()?;
            let last_log_index = r.u64()?;
            let last_log_term = r.u64()?;
            Message::RequestVote {
                term,
                from,
                to,
                last_log_index,
                last_log_term,
            }
        }
        TAG_REQUEST_VOTE_RESP => {
            let term = r.u64()?;
            let from = r.u64()?;
            let to = r.u64()?;
            let rejected = r.u8()? != 0;
            let pending_fast = decode_fast_records(r)?;
            Message::RequestVoteResp {
                term,
                from,
                to,
                rejected,
                pending_fast,
            }
        }
        TAG_PRE_VOTE_RESP => {
            let term = r.u64()?;
            let from = r.u64()?;
            let to = r.u64()?;
            let rejected = r.u8()? != 0;
            Message::PreVoteResp {
                term,
                from,
                to,
                rejected,
            }
        }
        TAG_PRE_VOTE => {
            let term = r.u64()?;
            let from = r.u64()?;
            let to = r.u64()?;
            let last_log_index = r.u64()?;
            let last_log_term = r.u64()?;
            Message::PreVote {
                term,
                from,
                to,
                last_log_index,
                last_log_term,
            }
        }
        TAG_APPEND_ENTRIES => {
            let term = r.u64()?;
            let from = r.u64()?;
            let to = r.u64()?;
            let prev_log_index = r.u64()?;
            let prev_log_term = r.u64()?;
            let commit = r.u64()?;
            let n = r.u32()? as usize;
            // Each entry costs at least 21 wire bytes; the frame bounds the
            // rest. (`decode_entry` still fails fast on truncation.)
            if n > MAX_PAYLOAD / 21 {
                return Err(Error::Protocol("entry count exceeds frame cap".into()));
            }
            let mut entries = Vec::with_capacity(n.min(crate::DEFAULT_CAPACITY));
            for _ in 0..n {
                entries.push(decode_entry(r)?);
            }
            Message::AppendEntries {
                term,
                from,
                to,
                prev_log_index,
                prev_log_term,
                entries,
                commit,
            }
        }
        TAG_APPEND_ENTRIES_RESP => {
            let term = r.u64()?;
            let from = r.u64()?;
            let to = r.u64()?;
            let rejected = r.u8()? != 0;
            let match_index = r.u64()?;
            let conflict_index = r.u64()?;
            let pending_fast = decode_fast_records(r)?;
            Message::AppendEntriesResp {
                term,
                from,
                to,
                rejected,
                match_index,
                conflict_index,
                pending_fast,
            }
        }
        TAG_SNAPSHOT_CHUNK => {
            let term = r.u64()?;
            let from = r.u64()?;
            let to = r.u64()?;
            let index = r.u64()?;
            let snap_term = r.u64()?;
            let meta_len = r.u32()? as usize;
            let membership = crate::Membership::decode(r.take(meta_len)?)?;
            let crc32c = r.u32()?;
            let offset = r.u64()?;
            let total = r.u64()?;
            let len = r.u32()? as usize;
            let data: Arc<[u8]> = Arc::from(r.take(len)?);
            if offset
                .checked_add(len as u64)
                .map_or(true, |end| end > total)
            {
                return Err(Error::Protocol("snapshot chunk exceeds its total".into()));
            }
            Message::SnapshotChunk {
                term,
                from,
                to,
                meta: SnapshotMeta {
                    index,
                    term: snap_term,
                    membership,
                    crc32c,
                },
                offset,
                total,
                data,
            }
        }
        TAG_SNAPSHOT_CHUNK_ACK => {
            let term = r.u64()?;
            let from = r.u64()?;
            let to = r.u64()?;
            let offset = r.u64()?;
            Message::SnapshotChunkAck {
                term,
                from,
                to,
                offset,
            }
        }
        TAG_INSTALL_SNAPSHOT_RESP => {
            let term = r.u64()?;
            let from = r.u64()?;
            let to = r.u64()?;
            let last_index = r.u64()?;
            Message::InstallSnapshotResp {
                term,
                from,
                to,
                last_index,
            }
        }
        TAG_READ_INDEX => {
            let term = r.u64()?;
            let from = r.u64()?;
            let to = r.u64()?;
            let request_id = r.u64()?;
            Message::ReadIndex {
                term,
                from,
                to,
                request_id,
            }
        }
        TAG_READ_INDEX_RESP => {
            let term = r.u64()?;
            let from = r.u64()?;
            let to = r.u64()?;
            let request_id = r.u64()?;
            let index = r.u64()?;
            Message::ReadIndexResp {
                term,
                from,
                to,
                request_id,
                index,
            }
        }
        TAG_HASH_PROBE | TAG_HASH_PROBE_RESP => {
            let term = r.u64()?;
            let from = r.u64()?;
            let to = r.u64()?;
            let first_chunk = r.u64()?;
            let n = r.u32()? as usize;
            // A probe is one window; anything larger is corruption.
            if n > 65_536 {
                return Err(Error::Protocol("hash count exceeds limit".into()));
            }
            let mut hashes = Vec::with_capacity(n);
            for _ in 0..n {
                hashes.push(r.u64()?);
            }
            if tag == TAG_HASH_PROBE {
                Message::HashProbe {
                    term,
                    from,
                    to,
                    first_chunk,
                    hashes,
                }
            } else {
                Message::HashProbeResp {
                    term,
                    from,
                    to,
                    first_chunk,
                    hashes,
                }
            }
        }
        TAG_HALT => {
            let term = r.u64()?;
            let from = r.u64()?;
            let to = r.u64()?;
            let chunk = r.u64()?;
            Message::Halt {
                term,
                from,
                to,
                chunk,
            }
        }
        TAG_FAST_ACCEPT => {
            let term = r.u64()?;
            let from = r.u64()?;
            let to = r.u64()?;
            let recs = decode_fast_records(r)?;
            Message::FastAccept {
                term,
                from,
                to,
                recs,
            }
        }
        TAG_FAST_ACCEPT_RESP => {
            let term = r.u64()?;
            let from = r.u64()?;
            let to = r.u64()?;
            let n = r.u32()? as usize;
            // Same reasoning as fast records: one response vouches for every
            // command of one ordering flush, which a giant report can make
            // arbitrarily large; 16 wire bytes per id is the floor.
            if n > MAX_PAYLOAD / 16 {
                return Err(Error::Protocol(
                    "fast accept count exceeds frame cap".into(),
                ));
            }
            let mut ids = Vec::with_capacity(n.min(1024));
            for _ in 0..n {
                let client = r.u64()?;
                let seq = r.u64()?;
                ids.push(crate::CommandId { client, seq });
            }
            let accepted = r.u8()? != 0;
            Message::FastAcceptResp {
                term,
                from,
                to,
                ids,
                accepted,
            }
        }
        TAG_TRANSFER_LEADER => {
            let term = r.u64()?;
            let from = r.u64()?;
            let to = r.u64()?;
            let target = r.u64()?;
            Message::TransferLeader {
                term,
                from,
                to,
                target,
            }
        }
        TAG_MIGRATION_FORWARD
        | TAG_MIGRATION_FORWARD_ACK
        | TAG_MIGRATION_READ
        | TAG_MIGRATION_READ_ACK
            if version < WIRE_VERSION_MIGRATION =>
        {
            return Err(Error::Protocol(format!(
                "migration tag {tag} needs wire version {WIRE_VERSION_MIGRATION}, got {version}"
            )));
        }
        TAG_MIGRATION_FORWARD => {
            let term = r.u64()?;
            let from = r.u64()?;
            let to = r.u64()?;
            let source_group = r.u64()?;
            let target_group = r.u64()?;
            let request_id = r.u64()?;
            let n = r.u32()? as usize;
            if n > MAX_PAYLOAD {
                return Err(Error::Protocol(
                    "migration forward batch count exceeds frame cap".into(),
                ));
            }
            let mut payloads = Vec::with_capacity(n.min(256));
            for _ in 0..n {
                let len = r.u32()? as usize;
                payloads.push(r.take(len)?.to_vec());
            }
            Message::MigrationForward {
                term,
                from,
                to,
                source_group,
                target_group,
                request_id,
                payloads,
            }
        }
        TAG_MIGRATION_FORWARD_ACK => {
            let term = r.u64()?;
            let from = r.u64()?;
            let to = r.u64()?;
            let request_id = r.u64()?;
            let code = r.u8()?;
            let last_index = r.u64()?;
            let leader_hint = r.u64()?;
            Message::MigrationForwardAck {
                term,
                from,
                to,
                request_id,
                code,
                last_index,
                leader_hint,
            }
        }
        TAG_MIGRATION_READ => {
            let term = r.u64()?;
            let from = r.u64()?;
            let to = r.u64()?;
            let target_group = r.u64()?;
            let request_id = r.u64()?;
            let kind = r.u8()?;
            let start = r.string()?;
            let end = r.string()?;
            let arg = r.u64()?;
            Message::MigrationRead {
                term,
                from,
                to,
                target_group,
                request_id,
                kind,
                start,
                end,
                arg,
            }
        }
        TAG_MIGRATION_READ_ACK => {
            let term = r.u64()?;
            let from = r.u64()?;
            let to = r.u64()?;
            let request_id = r.u64()?;
            let code = r.u8()?;
            let len = r.u32()? as usize;
            let payload = r.take(len)?.to_vec();
            let leader_hint = r.u64()?;
            Message::MigrationReadAck {
                term,
                from,
                to,
                request_id,
                code,
                payload,
                leader_hint,
            }
        }
        other => return Err(Error::Protocol(format!("unknown message tag {other}"))),
    };
    Ok(msg)
}

/// Append a complete frame for `wire` at the newest version.
pub fn encode_frame(wire: &Wire, out: &mut Vec<u8>) {
    encode_frame_at(WIRE_VERSION_MAX, wire, out).expect("newest version encodes every variant");
}

/// Append a complete frame for `wire` at `version`. The CRC covers the version
/// byte too, so a frame cannot be re-versioned in flight.
pub fn encode_frame_at(version: u8, wire: &Wire, out: &mut Vec<u8>) -> Result<()> {
    let at = out.len();
    out.extend_from_slice(&[0u8; FRAME_HEADER + 1]);
    if let Err(e) = encode_payload_at(version, wire, out) {
        out.truncate(at);
        return Err(e);
    }
    let len = (out.len() - at - FRAME_HEADER) as u32; // includes the version byte
    out[at + FRAME_HEADER] = version;
    let crc = crc32c(&out[at + FRAME_HEADER..at + FRAME_HEADER + len as usize]);
    out[at..at + 4].copy_from_slice(&len.to_le_bytes());
    out[at + 4..at + 8].copy_from_slice(&crc.to_le_bytes());
    Ok(())
}

/// Streaming frame decoder over arbitrary chunk boundaries.
///
/// Feeds bytes with [`FrameDecoder::push`]; every complete frame is returned
/// by [`FrameDecoder::next_frame`]. A CRC mismatch, an oversized length, or a
/// version outside the accepted range is reported as [`Error::Protocol`] and
/// the connection should be dropped.
///
/// The accepted range is what makes a mixed-version cluster work: a data
/// connection pins it to the single negotiated version, while a listening
/// socket accepts the whole range so it can still parse a peer's handshake and
/// learn which version that peer chose.
#[derive(Debug)]
pub struct FrameDecoder {
    buf: Vec<u8>,
    start: usize,
    min: u8,
    max: u8,
    last: u8,
}

impl Default for FrameDecoder {
    fn default() -> Self {
        Self::new(WIRE_VERSION_MIN, WIRE_VERSION_MAX)
    }
}

impl FrameDecoder {
    /// Accept every version in `min..=max`.
    pub fn new(min: u8, max: u8) -> Self {
        FrameDecoder {
            buf: Vec::new(),
            start: 0,
            min,
            max,
            last: 0,
        }
    }

    /// Accept exactly one version — a connection that has already negotiated it,
    /// or a node pinned to it.
    pub fn pinned(version: u8) -> Self {
        Self::new(version, version)
    }

    /// Envelope version of the most recent frame returned. The transport reads
    /// it after the handshake to learn the version the peer chose.
    pub fn last_version(&self) -> u8 {
        self.last
    }

    pub fn push(&mut self, data: &[u8]) {
        self.buf.extend_from_slice(data);
    }

    pub fn next_frame(&mut self) -> Result<Option<Wire>> {
        let avail = self.buf.len() - self.start;
        if avail < FRAME_HEADER + 1 {
            self.compact();
            return Ok(None);
        }
        let hdr = &self.buf[self.start..self.start + FRAME_HEADER];
        let len = u32::from_le_bytes(hdr[0..4].try_into().unwrap()) as usize;
        let crc = u32::from_le_bytes(hdr[4..8].try_into().unwrap());
        if len == 0 || len > MAX_PAYLOAD {
            return Err(Error::Protocol(format!("frame length {len} out of range")));
        }
        if avail < FRAME_HEADER + len {
            self.compact();
            return Ok(None);
        }
        let body = &self.buf[self.start + FRAME_HEADER..self.start + FRAME_HEADER + len];
        // CRC first: a damaged frame must not be reported as a version problem.
        if crc32c(body) != crc {
            return Err(Error::Protocol("frame crc mismatch".into()));
        }
        let version = body[0];
        if version < self.min || version > self.max {
            return Err(Error::Protocol(format!(
                "unsupported wire version {version} (accept {}..={})",
                self.min, self.max
            )));
        }
        let wire = decode_payload_at(version, &body[1..])?;
        self.last = version;
        self.start += FRAME_HEADER + len;
        self.compact();
        Ok(Some(wire))
    }

    /// Drop consumed bytes once they dominate the buffer.
    fn compact(&mut self) {
        if self.start > 0 && (self.start == self.buf.len() || self.start >= 64 * 1024) {
            self.buf.drain(..self.start);
            self.start = 0;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Membership;

    fn roundtrip(wire: Wire) {
        let mut buf = Vec::new();
        encode_frame(&wire, &mut buf);
        // Byte-at-a-time to exercise chunk boundaries.
        let mut dec = FrameDecoder::default();
        let mut got = Vec::new();
        for b in &buf {
            dec.push(std::slice::from_ref(b));
            while let Some(w) = dec.next_frame().unwrap() {
                got.push(w);
            }
        }
        assert_eq!(got, vec![wire]);
    }

    #[test]
    fn all_message_types_roundtrip() {
        roundtrip(Wire::Hello(42));
        roundtrip(Wire::Raft(Message::RequestVote {
            term: 3,
            from: 1,
            to: 2,
            last_log_index: 9,
            last_log_term: 2,
        }));
        roundtrip(Wire::Raft(Message::RequestVoteResp {
            term: 3,
            from: 2,
            to: 1,
            rejected: false,
            pending_fast: Vec::new(),
        }));
        let fast_rec = FastRecord {
            id: crate::CommandId { client: 42, seq: 7 },
            term: 3,
            data: b"fast-command".to_vec(),
        };
        roundtrip(Wire::Raft(Message::RequestVoteResp {
            term: 3,
            from: 2,
            to: 1,
            rejected: true,
            pending_fast: vec![fast_rec.clone(), fast_rec.clone()],
        }));
        roundtrip(Wire::Raft(Message::FastAccept {
            term: 3,
            from: 2,
            to: 1,
            recs: vec![fast_rec.clone(), fast_rec.clone()],
        }));
        roundtrip(Wire::Raft(Message::FastAccept {
            term: 3,
            from: 2,
            to: 1,
            recs: Vec::new(),
        }));
        roundtrip(Wire::Raft(Message::FastAcceptResp {
            term: 3,
            from: 2,
            to: 1,
            ids: vec![fast_rec.id, fast_rec.id],
            accepted: true,
        }));
        roundtrip(Wire::Raft(Message::FastAcceptResp {
            term: 3,
            from: 2,
            to: 1,
            ids: vec![fast_rec.id],
            accepted: false,
        }));
        roundtrip(Wire::Raft(Message::PreVote {
            term: 11,
            from: 1,
            to: 2,
            last_log_index: 9,
            last_log_term: 2,
        }));
        roundtrip(Wire::Raft(Message::PreVoteResp {
            term: 11,
            from: 2,
            to: 1,
            rejected: false,
        }));
        roundtrip(Wire::Raft(Message::PreVoteResp {
            term: 4,
            from: 2,
            to: 1,
            rejected: true,
        }));
        roundtrip(Wire::Raft(Message::AppendEntries {
            term: 4,
            from: 1,
            to: 3,
            prev_log_index: 10,
            prev_log_term: 3,
            entries: vec![
                Entry::normal(11, 4, b"hello".to_vec()),
                Entry::noop(12, 4),
                Entry::config(
                    13,
                    4,
                    &Membership::new(vec![1, 2, 3], vec![4])
                        .enter_joint(Membership::new(vec![1, 2, 3, 4, 5], vec![6])),
                ),
                Entry::normal(14, 4, vec![0u8; 70_000]),
                Entry::fast(15, 4, &fast_rec),
                Entry::session(
                    16,
                    4,
                    crate::CommandId { client: 8, seq: 3 },
                    b"once".to_vec(),
                ),
            ],
            commit: 9,
        }));
        roundtrip(Wire::Raft(Message::AppendEntriesResp {
            term: 4,
            from: 3,
            to: 1,
            rejected: true,
            match_index: 0,
            conflict_index: 7,
            pending_fast: vec![fast_rec.clone()],
        }));
        roundtrip(Wire::Raft(Message::AppendEntriesResp {
            term: 4,
            from: 3,
            to: 1,
            rejected: false,
            match_index: 15,
            conflict_index: 0,
            pending_fast: Vec::new(),
        }));
        let snap_meta = SnapshotMeta {
            index: 100,
            term: 4,
            membership: Membership::new(vec![1, 2, 3], vec![4])
                .enter_joint(Membership::new(vec![1, 2, 3, 4, 5], vec![])),
            crc32c: 0x1234_5678,
        };
        roundtrip(Wire::Raft(Message::SnapshotChunk {
            term: 5,
            from: 1,
            to: 2,
            meta: snap_meta.clone(),
            offset: 1 << 20,
            total: 3 << 20,
            data: Arc::from(b"snapshot-bytes".to_vec()),
        }));
        roundtrip(Wire::Raft(Message::SnapshotChunk {
            term: 5,
            from: 1,
            to: 2,
            meta: snap_meta,
            offset: 0,
            total: 14,
            data: Arc::from(b"snapshot-bytes".to_vec()),
        }));
        roundtrip(Wire::Raft(Message::SnapshotChunkAck {
            term: 5,
            from: 2,
            to: 1,
            offset: 2 << 20,
        }));
        roundtrip(Wire::Raft(Message::InstallSnapshotResp {
            term: 5,
            from: 2,
            to: 1,
            last_index: 100,
        }));
        roundtrip(Wire::Raft(Message::ReadIndex {
            term: 7,
            from: 3,
            to: 1,
            request_id: 42,
        }));
        roundtrip(Wire::Raft(Message::ReadIndexResp {
            term: 7,
            from: 1,
            to: 3,
            request_id: 42,
            index: 1234,
        }));
        roundtrip(Wire::Raft(Message::ReadIndexResp {
            term: 9,
            from: 1,
            to: 3,
            request_id: 42,
            index: 0,
        }));
        roundtrip(Wire::Raft(Message::HashProbe {
            term: 7,
            from: 1,
            to: 2,
            first_chunk: 5,
            hashes: vec![1, 2, 3, u64::MAX],
        }));
        roundtrip(Wire::Raft(Message::HashProbeResp {
            term: 7,
            from: 2,
            to: 1,
            first_chunk: 5,
            hashes: vec![],
        }));
        roundtrip(Wire::Raft(Message::Halt {
            term: 7,
            from: 1,
            to: 2,
            chunk: 3,
        }));
        // Phase 1 goes to a bystander, phase 2 to the target: same shape.
        for to in [2u64, 3] {
            roundtrip(Wire::Group {
                group: 9,
                msg: Message::TransferLeader {
                    term: 7,
                    from: 1,
                    to,
                    target: 3,
                },
            });
        }
    }

    #[test]
    fn multiple_frames_in_one_push() {
        let mut buf = Vec::new();
        encode_frame(&Wire::Hello(1), &mut buf);
        encode_frame(
            &Wire::Raft(Message::RequestVoteResp {
                term: 1,
                from: 2,
                to: 1,
                rejected: true,
                pending_fast: Vec::new(),
            }),
            &mut buf,
        );
        let mut dec = FrameDecoder::default();
        dec.push(&buf);
        assert_eq!(dec.next_frame().unwrap(), Some(Wire::Hello(1)));
        assert!(matches!(dec.next_frame().unwrap(), Some(Wire::Raft(_))));
        assert_eq!(dec.next_frame().unwrap(), None);
    }

    /// The `Group` envelope prefixes a group id to a complete Raft payload.
    /// Every message shape must survive it, and grouped frames must decode in
    /// a stream next to bare (group-0) ones.
    #[test]
    fn group_envelope_roundtrips_and_mixes_with_bare_frames() {
        let msgs = [
            Message::RequestVote {
                term: 1,
                from: 1,
                to: 2,
                last_log_index: 0,
                last_log_term: 0,
            },
            Message::AppendEntries {
                term: 4,
                from: 1,
                to: 3,
                prev_log_index: 10,
                prev_log_term: 3,
                entries: vec![Entry::normal(11, 4, b"hello".to_vec())],
                commit: 9,
            },
            Message::ReadIndex {
                term: 7,
                from: 3,
                to: 1,
                request_id: 5,
            },
            Message::SnapshotChunk {
                term: 5,
                from: 1,
                to: 2,
                meta: SnapshotMeta {
                    index: 100,
                    term: 4,
                    membership: Membership::new(vec![1, 2, 3], vec![]),
                    crc32c: 0,
                },
                offset: 0,
                total: 14,
                data: Arc::from(b"snapshot-bytes".to_vec()),
            },
        ];
        for (i, m) in msgs.iter().enumerate() {
            roundtrip(Wire::Group {
                group: i as u64 + 1,
                msg: m.clone(),
            });
        }
        let mut stream = Vec::new();
        encode_frame(&Wire::Raft(msgs[0].clone()), &mut stream);
        encode_frame(
            &Wire::Group {
                group: 9,
                msg: msgs[1].clone(),
            },
            &mut stream,
        );
        encode_frame(
            &Wire::Group {
                group: u64::MAX,
                msg: msgs[2].clone(),
            },
            &mut stream,
        );
        let mut dec = FrameDecoder::default();
        dec.push(&stream);
        assert_eq!(dec.next_frame().unwrap(), Some(Wire::Raft(msgs[0].clone())));
        assert_eq!(
            dec.next_frame().unwrap(),
            Some(Wire::Group {
                group: 9,
                msg: msgs[1].clone()
            })
        );
        assert_eq!(
            dec.next_frame().unwrap(),
            Some(Wire::Group {
                group: u64::MAX,
                msg: msgs[2].clone()
            })
        );
        assert_eq!(dec.next_frame().unwrap(), None);
    }

    #[test]
    fn group_envelope_layout_and_errors() {
        let halt = Message::Halt {
            term: 1,
            from: 1,
            to: 2,
            chunk: 3,
        };
        let mut bare = Vec::new();
        encode_payload(&Wire::Raft(halt.clone()), &mut bare);
        let group = 0x0102_0304_0506_0708u64;
        let mut grouped = Vec::new();
        encode_payload(
            &Wire::Group {
                group,
                msg: halt.clone(),
            },
            &mut grouped,
        );
        // [tag 17][u64 group][the exact bare payload]
        assert_eq!(&grouped[..1], &[TAG_GROUP]);
        assert_eq!(&grouped[1..9], &group.to_le_bytes());
        assert_eq!(&grouped[9..], &bare[..]);
        // Truncated group id, missing inner message, trailing bytes, and a
        // nested envelope (its tag is not a message tag) are all rejected.
        assert!(decode_payload(&[TAG_GROUP, 1, 2]).is_err());
        assert!(decode_payload(&[TAG_GROUP, 1, 0, 0, 0, 0, 0, 0, 0]).is_err());
        let mut extra = grouped.clone();
        extra.push(0);
        assert!(decode_payload(&extra).is_err());
        let mut nested = Vec::new();
        nested.push(TAG_GROUP);
        put_u64(&mut nested, 1);
        nested.extend_from_slice(&grouped);
        assert!(decode_payload(&nested).is_err());
        let mut hello_inside = Vec::new();
        hello_inside.push(TAG_GROUP);
        put_u64(&mut hello_inside, 1);
        hello_inside.push(TAG_HELLO);
        put_u64(&mut hello_inside, 1);
        assert!(decode_payload(&hello_inside).is_err());
    }

    #[test]
    fn corruption_and_version_are_rejected() {
        let mut buf = Vec::new();
        encode_frame(&Wire::Hello(1), &mut buf);
        let mut bad = buf.clone();
        *bad.last_mut().unwrap() ^= 0xff;
        let mut dec = FrameDecoder::default();
        dec.push(&bad);
        assert!(matches!(dec.next_frame(), Err(Error::Protocol(_))));

        let mut old = buf.clone();
        old[FRAME_HEADER] = 0;
        let mut dec = FrameDecoder::default();
        dec.push(&old);
        assert!(matches!(dec.next_frame(), Err(Error::Protocol(_))));
        // Below the accepted range, with a *valid* CRC so the refusal can only
        // come from the version check.
        let mut old = Vec::new();
        encode_frame_at(WIRE_VERSION_MIN - 1, &Wire::Hello(1), &mut old).unwrap();
        let mut dec = FrameDecoder::default();
        dec.push(&old);
        assert!(matches!(dec.next_frame(), Err(Error::Protocol(_))));

        let mut huge = vec![0xffu8; FRAME_HEADER + 1];
        huge[4..8].copy_from_slice(&0u32.to_le_bytes());
        let mut dec = FrameDecoder::default();
        dec.push(&huge);
        assert!(matches!(dec.next_frame(), Err(Error::Protocol(_))));
    }

    #[test]
    fn truncated_payload_is_an_error() {
        assert!(decode_payload(&[TAG_REQUEST_VOTE, 1, 2, 3]).is_err());
        assert!(decode_payload(&[TAG_HELLO, 1]).is_err());
        assert!(decode_payload(&[200]).is_err());
        // Trailing bytes are rejected too.
        let mut buf = Vec::new();
        encode_payload(&Wire::Hello(1), &mut buf);
        buf.push(0);
        assert!(decode_payload(&buf).is_err());
    }

    /// A chunk that claims to reach past its own total is corruption, not a
    /// snapshot to allocate for.
    #[test]
    fn snapshot_chunk_past_its_total_is_rejected() {
        let mut buf = Vec::new();
        encode_payload(
            &Wire::Raft(Message::SnapshotChunk {
                term: 1,
                from: 1,
                to: 2,
                meta: SnapshotMeta {
                    index: 9,
                    term: 1,
                    membership: Membership::new(vec![1, 2], vec![]),
                    crc32c: 0,
                },
                offset: 10,
                total: 12,
                data: Arc::from(b"abc".to_vec()),
            }),
            &mut buf,
        );
        assert!(matches!(decode_payload(&buf), Err(Error::Protocol(_))));
    }

    #[test]
    fn decoder_survives_arbitrary_chunking() {
        let mut stream = Vec::new();
        let n = 20_000u64;
        for i in 0..n {
            encode_frame(
                &Wire::Raft(Message::AppendEntriesResp {
                    term: 1,
                    from: 1,
                    to: 2,
                    rejected: false,
                    match_index: i,
                    conflict_index: 0,
                    pending_fast: Vec::new(),
                }),
                &mut stream,
            );
        }
        let mut rng = crate::Rng::new(99);
        let mut dec = FrameDecoder::default();
        let mut pos = 0usize;
        let mut got = Vec::new();
        while pos < stream.len() {
            let step = rng.gen_range(1, 100_000).min(stream.len() - pos);
            dec.push(&stream[pos..pos + step]);
            pos += step;
            while let Some(w) = dec.next_frame().unwrap() {
                if let Wire::Raft(Message::AppendEntriesResp { match_index, .. }) = w {
                    got.push(match_index);
                }
            }
        }
        assert_eq!(got, (0..n).collect::<Vec<_>>());
        // Large frames straddling chunk boundaries.
        let mut stream = Vec::new();
        encode_frame(
            &Wire::Raft(Message::AppendEntries {
                term: 1,
                from: 1,
                to: 2,
                prev_log_index: 0,
                prev_log_term: 0,
                entries: vec![Entry::normal(1, 1, vec![7u8; 3_000_000])],
                commit: 0,
            }),
            &mut stream,
        );
        let mut dec = FrameDecoder::default();
        let mut out = 0;
        for chunk in stream.chunks(7_777) {
            dec.push(chunk);
            while dec.next_frame().unwrap().is_some() {
                out += 1;
            }
        }
        assert_eq!(out, 1);
    }

    // ------------------------------------------------------------------
    // Version negotiation
    // ------------------------------------------------------------------

    /// The v5 `Hello` is the one frame every peer this build may meet can parse.
    /// Its bytes are frozen: a deployed v5 node must accept it unchanged.
    #[test]
    fn the_v5_hello_layout_is_frozen() {
        let mut buf = Vec::new();
        encode_frame_at(5, &Wire::Hello(0x0102_0304_0506_0708), &mut buf).unwrap();
        let len = u32::from_le_bytes(buf[0..4].try_into().unwrap()) as usize;
        assert_eq!(len, 10, "version byte + tag + u64 id");
        assert_eq!(buf[FRAME_HEADER], 5);
        assert_eq!(&buf[FRAME_HEADER + 1..], &[0, 8, 7, 6, 5, 4, 3, 2, 1]);
        let mut dec = FrameDecoder::pinned(5);
        dec.push(&buf);
        assert_eq!(
            dec.next_frame().unwrap(),
            Some(Wire::Hello(0x0102_0304_0506_0708))
        );
        assert_eq!(dec.last_version(), 5);
    }

    #[test]
    fn negotiation_frames_roundtrip_at_v6() {
        let n = Wire::Negotiate {
            id: 7,
            min: 5,
            max: 6,
            build: "xraft-0.1.0".into(),
        };
        let p = Wire::Probe {
            id: 7,
            min: 5,
            max: 6,
        };
        for w in [n, p] {
            let mut buf = Vec::new();
            encode_frame_at(6, &w, &mut buf).unwrap();
            let mut dec = FrameDecoder::default();
            for b in &buf {
                dec.push(std::slice::from_ref(b));
            }
            assert_eq!(dec.next_frame().unwrap(), Some(w));
            assert_eq!(dec.last_version(), 6);
        }
    }

    /// Asking for a negotiation frame at v5 is an error, not a silent
    /// downgrade: the caller must not believe the peer learned its capabilities.
    #[test]
    fn negotiation_frames_are_refused_below_v6() {
        let n = Wire::Negotiate {
            id: 1,
            min: 5,
            max: 6,
            build: String::new(),
        };
        let mut buf = Vec::new();
        assert!(encode_frame_at(5, &n, &mut buf).is_err());
        assert!(buf.is_empty(), "a refused frame leaves no partial bytes");

        // And a hostile peer cannot smuggle the tag into a v5 envelope.
        let mut payload = vec![TAG_NEGOTIATE];
        payload.extend_from_slice(&1u64.to_le_bytes());
        payload.extend_from_slice(&[5, 6]);
        payload.extend_from_slice(&0u32.to_le_bytes());
        assert!(decode_payload_at(5, &payload).is_err());
        assert!(decode_payload_at(6, &payload).is_ok());
    }

    /// §50.8: the migration forward/ack roundtrip at v7, are refused below v7
    /// on both encode and decode, and leave no partial bytes when refused.
    #[test]
    fn migration_forward_version_gating() {
        let fwd = Wire::Group {
            group: 2,
            msg: Message::MigrationForward {
                term: 0,
                from: 1,
                to: 2,
                source_group: 1,
                target_group: 2,
                request_id: 7,
                payloads: vec![vec![9, 8, 7], vec![1, 2]],
            },
        };
        let ack = Wire::Group {
            group: 1,
            msg: Message::MigrationForwardAck {
                term: 0,
                from: 2,
                to: 1,
                request_id: 7,
                code: 1,
                last_index: 0,
                leader_hint: 3,
            },
        };
        roundtrip(fwd.clone());
        roundtrip(ack.clone());

        // Refused below v7 on encode, with no partial frame left behind.
        let mut buf = Vec::new();
        assert!(encode_frame_at(6, &fwd, &mut buf).is_err());
        assert!(buf.is_empty());
        assert!(encode_frame_at(6, &ack, &mut buf).is_err());
        assert!(buf.is_empty());

        // A v7 payload smuggled into a v6 envelope is refused on decode.
        let mut v7 = Vec::new();
        encode_frame_at(7, &fwd, &mut v7).unwrap();
        let body = &v7[FRAME_HEADER + 1..]; // skip header + version byte
        assert!(decode_payload_at(6, body).is_err());
        assert!(decode_payload_at(7, body).is_ok());
    }

    #[test]
    fn an_empty_handshake_version_range_is_refused() {
        let mut payload = vec![TAG_PROBE];
        payload.extend_from_slice(&1u64.to_le_bytes());
        payload.extend_from_slice(&[6, 5]);
        assert!(decode_payload_at(6, &payload).is_err());
    }

    /// The point of the whole exercise: Raft traffic crosses versions unchanged,
    /// and a connection pinned to one version refuses the other.
    #[test]
    fn raft_frames_cross_versions_and_pinning_holds() {
        let msg = Wire::Group {
            group: 3,
            msg: Message::AppendEntriesResp {
                term: 2,
                from: 2,
                to: 1,
                rejected: false,
                match_index: 9,
                conflict_index: 0,
                pending_fast: vec![FastRecord {
                    id: crate::CommandId { client: 4, seq: 5 },
                    term: 2,
                    data: b"cmd".to_vec(),
                }],
            },
        };
        for v in [5u8, 6] {
            let mut buf = Vec::new();
            encode_frame_at(v, &msg, &mut buf).unwrap();
            // A listener accepting the whole range reads either.
            let mut dec = FrameDecoder::default();
            dec.push(&buf);
            assert_eq!(dec.next_frame().unwrap(), Some(msg.clone()));
            assert_eq!(dec.last_version(), v);
            // A connection pinned to that version reads it.
            let mut dec = FrameDecoder::pinned(v);
            dec.push(&buf);
            assert_eq!(dec.next_frame().unwrap(), Some(msg.clone()));
            // A connection pinned to the other version refuses it.
            let other = if v == 5 { 6 } else { 5 };
            let mut dec = FrameDecoder::pinned(other);
            dec.push(&buf);
            assert!(matches!(dec.next_frame(), Err(Error::Protocol(_))));
        }
    }
}
