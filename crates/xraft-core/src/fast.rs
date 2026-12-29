//! Fast Mode data types (scheme B: fast commit + Raft ordering).
//!
//! A command may be proposed on any replica. Every replica that accepts it
//! records a [`FastRecord`] in its durable fast log; once a majority —
//! including the current leader — has accepted, the proposer tells the client
//! the command is committed. The leader then writes the command into the Raft
//! log as an *ordering record* (an [`Entry`] of kind [`EntryType::Fast`]); the
//! Raft log alone decides apply order on every replica.
//!
//! Two things can make the same command appear in the Raft log twice: a new
//! leader re-ordering a record that a lagging replica still reports as
//! unresolved, or a proposer retrying a command whose first attempt it never
//! saw complete. Neither may execute the command twice, so the apply layer
//! keeps a [`Sessions`] table — the highest sequence applied per client — and
//! drops duplicates. That table travels inside the state machine snapshot so
//! a replica restored from a snapshot still recognises a duplicate that was
//! ordered before the snapshot.
//!
//! # Why every fast quorum must include the leader's accept
//!
//! The leader learns a command the moment it accepts it, which is strictly
//! before any client can be told the command committed. So before the leader
//! anchors a read or appends a proposal it flushes every accepted-but-unordered
//! record into the Raft log and anchors at or past the last index it wrote: a
//! read can never miss a write acknowledged earlier. After a leader change the
//! election quorum intersects every fast quorum, so the voters' reports carry
//! every committed-but-unordered record to the new leader, which orders them
//! before serving anything.
use std::collections::HashMap;

use crate::error::{Error, Result};
use crate::message::{Entry, EntryType};
use crate::storage::{SnapshotReader, SnapshotSink};

/// Serves bytes that were speculatively read from `inner` (the envelope
/// probe) before handing the rest of the stream over: a snapshot without the
/// sessions magic is a bare machine snapshot, and the machine must see all of
/// it.
struct ReplayReader {
    prefix: Vec<u8>,
    at: usize,
    inner: Box<dyn SnapshotReader + Send>,
}

impl SnapshotReader for ReplayReader {
    fn read(&mut self, buf: &mut [u8]) -> Result<usize> {
        if self.at < self.prefix.len() {
            let n = buf.len().min(self.prefix.len() - self.at);
            buf[..n].copy_from_slice(&self.prefix[self.at..self.at + n]);
            self.at += n;
            return Ok(n);
        }
        self.inner.read(buf)
    }
}

/// Identity of a client command: unique for the lifetime of a client session.
/// Retries of the same command reuse the id; a restarted client picks a new
/// `client`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct CommandId {
    pub client: u64,
    pub seq: u64,
}

/// A command accepted into a fast log: who proposed it, under which term it
/// was accepted, and the opaque payload.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FastRecord {
    pub id: CommandId,
    /// Term of the acceptor when it accepted the command.
    pub term: u64,
    pub data: Vec<u8>,
}

impl FastRecord {
    /// `[client][seq][term][len][data]`, little-endian.
    pub fn encode(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(&self.id.client.to_le_bytes());
        out.extend_from_slice(&self.id.seq.to_le_bytes());
        out.extend_from_slice(&self.term.to_le_bytes());
        out.extend_from_slice(&(self.data.len() as u32).to_le_bytes());
        out.extend_from_slice(&self.data);
    }

    pub fn encoded_len(&self) -> usize {
        28 + self.data.len()
    }

    /// Decode one record from the front of `buf`; returns the record and the
    /// rest of the buffer.
    pub fn decode(buf: &[u8]) -> Result<(FastRecord, &[u8])> {
        if buf.len() < 28 {
            return Err(Error::Protocol("truncated fast record".into()));
        }
        let client = u64::from_le_bytes(buf[0..8].try_into().unwrap());
        let seq = u64::from_le_bytes(buf[8..16].try_into().unwrap());
        let term = u64::from_le_bytes(buf[16..24].try_into().unwrap());
        let len = u32::from_le_bytes(buf[24..28].try_into().unwrap()) as usize;
        if buf.len() < 28 + len {
            return Err(Error::Protocol("truncated fast record".into()));
        }
        let data = buf[28..28 + len].to_vec();
        Ok((
            FastRecord {
                id: CommandId { client, seq },
                term,
                data,
            },
            &buf[28 + len..],
        ))
    }

    pub fn encode_list(records: &[FastRecord], out: &mut Vec<u8>) {
        out.extend_from_slice(&(records.len() as u32).to_le_bytes());
        for r in records {
            r.encode(out);
        }
    }

    pub fn decode_list(buf: &[u8]) -> Result<Vec<FastRecord>> {
        if buf.len() < 4 {
            return Err(Error::Protocol("truncated fast record list".into()));
        }
        let n = u32::from_le_bytes(buf[0..4].try_into().unwrap()) as usize;
        let mut rest = &buf[4..];
        let mut out = Vec::with_capacity(n.min(crate::DEFAULT_CAPACITY));
        for _ in 0..n {
            let (rec, r) = FastRecord::decode(rest)?;
            rest = r;
            out.push(rec);
        }
        if !rest.is_empty() {
            return Err(Error::Protocol("trailing bytes after fast records".into()));
        }
        Ok(out)
    }
}

/// Ordering record: the Raft entry that fixes a fast-committed command's place
/// in the history. Payload layout: `[client][seq][command]`.
impl Entry {
    pub fn fast(index: u64, term: u64, rec: &FastRecord) -> Entry {
        let mut data = Vec::with_capacity(16 + rec.data.len());
        data.extend_from_slice(&rec.id.client.to_le_bytes());
        data.extend_from_slice(&rec.id.seq.to_le_bytes());
        data.extend_from_slice(&rec.data);
        Entry {
            index,
            term,
            entry_type: EntryType::Fast,
            data,
        }
    }

    /// `(id, command payload)` of a fast ordering record.
    pub fn fast_parts(&self) -> Option<(CommandId, &[u8])> {
        if self.entry_type != EntryType::Fast {
            return None;
        }
        self.id_parts()
    }

    /// `(id, command payload)` of a session command proposed through the log.
    pub fn session_parts(&self) -> Option<(CommandId, &[u8])> {
        if self.entry_type != EntryType::Session {
            return None;
        }
        self.id_parts()
    }

    fn id_parts(&self) -> Option<(CommandId, &[u8])> {
        if self.data.len() < 16 {
            return None;
        }
        let client = u64::from_le_bytes(self.data[0..8].try_into().unwrap());
        let seq = u64::from_le_bytes(self.data[8..16].try_into().unwrap());
        Some((CommandId { client, seq }, &self.data[16..]))
    }
}

/// Applied sequences of one client: the highest seen, and the applied ones
/// as merged inclusive intervals. Intervals keep a well-behaved client —
/// consecutive sequences — at a single entry however many commands it has
/// issued; only gaps (sequences that never committed) cost memory.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
struct ClientSeqs {
    max: u64,
    ranges: Vec<(u64, u64)>,
}

/// How far behind a client's highest sequence the apply layer remembers
/// applied sequences. A re-delivered command older than this would have to
/// come from a fast record that lingered unresolved on some replica through
/// a million later commands of the same client — far past any leader's own
/// ordering memory ([`crate::FAST_DEDUP_WINDOW`] entries).
pub const SESSION_WINDOW: u64 = 1 << 20;

/// Apply-layer deduplication: which (client, seq) commands have been applied.
///
/// Fast Mode orders commands by arrival at the leader, not by sequence
/// number: two commands of one client proposed on different replicas, or a
/// record that lingered on a partitioned replica and was ordered long after
/// the client's later ones, reach the log out of order. "seq ≤ last" is
/// therefore *not* a duplicate test — it would silently drop a command that
/// was never applied, possibly one its client was already told had committed.
/// Membership is exact within [`SESSION_WINDOW`] of each client's highest
/// sequence.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct Sessions {
    clients: HashMap<u64, ClientSeqs>,
}

const SNAPSHOT_MAGIC: &[u8; 4] = b"XRS2";

impl ClientSeqs {
    fn contains(&self, seq: u64) -> bool {
        self.ranges
            .binary_search_by(|(lo, hi)| {
                if seq < *lo {
                    std::cmp::Ordering::Greater
                } else if seq > *hi {
                    std::cmp::Ordering::Less
                } else {
                    std::cmp::Ordering::Equal
                }
            })
            .is_ok()
    }

    fn insert(&mut self, seq: u64) {
        // A client submitting in order — the common case by far — just extends
        // the last range: no search, no splice, no scan of the range list.
        if seq == self.max + 1 {
            if let Some(last) = self.ranges.last_mut() {
                if last.1 + 1 == seq {
                    last.1 = seq;
                    self.max = seq;
                    if self.ranges.len() == 1 {
                        let floor = self.max.saturating_sub(SESSION_WINDOW);
                        self.ranges[0].0 = self.ranges[0].0.max(floor);
                    } else {
                        self.prune();
                    }
                    return;
                }
            }
        }
        // Position of the first range starting at or after `seq`.
        let at = self.ranges.partition_point(|(lo, _)| *lo <= seq);
        let mut lo = seq;
        let mut hi = seq;
        let mut from = at;
        let mut to = at;
        // Merge with the range before (and the one after it, when adjacent).
        if at > 0 && self.ranges[at - 1].1 + 1 >= seq {
            from = at - 1;
            lo = self.ranges[at - 1].0;
        }
        while to < self.ranges.len() && self.ranges[to].0 <= hi + 1 {
            hi = self.ranges[to].1;
            to += 1;
        }
        self.ranges.splice(from..to, [(lo, hi)]);
        self.max = self.max.max(seq);
        self.prune();
    }

    /// Forget sequences further than [`SESSION_WINDOW`] behind `max`.
    fn prune(&mut self) {
        let floor = self.max.saturating_sub(SESSION_WINDOW);
        self.ranges.retain(|(_, hi)| *hi >= floor);
        if let Some(first) = self.ranges.first_mut() {
            first.0 = first.0.max(floor);
        }
    }
}

impl Sessions {
    /// Whether `id` is already recorded as applied.
    pub fn contains(&self, id: CommandId) -> bool {
        self.clients
            .get(&id.client)
            .is_some_and(|c| c.contains(id.seq))
    }

    /// Record `id` as applied; `false` if it was already applied.
    pub fn apply(&mut self, id: CommandId) -> bool {
        let c = self.clients.entry(id.client).or_default();
        if c.contains(id.seq) {
            return false;
        }
        c.insert(id.seq);
        true
    }

    pub fn len(&self) -> usize {
        self.clients.len()
    }

    pub fn is_empty(&self) -> bool {
        self.clients.is_empty()
    }

    /// Wrap a state machine snapshot with the session table:
    /// `[magic][u32 n][n × (client, max, u32 m, m × (lo, hi))][state machine
    /// bytes]`.
    pub fn wrap_snapshot(&self, sm: &[u8]) -> Vec<u8> {
        let mut out = self.wrap_snapshot_prefix();
        out.extend_from_slice(sm);
        out
    }

    /// Everything [`Sessions::wrap_snapshot`] puts in front of the state
    /// machine bytes: magic, client count, sorted `(client, max, ranges)`.
    /// Small — the dedup table, not the state.
    pub fn wrap_snapshot_prefix(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(8 + self.clients.len() * 32);
        out.extend_from_slice(SNAPSHOT_MAGIC);
        out.extend_from_slice(&(self.clients.len() as u32).to_le_bytes());
        let mut entries: Vec<(&u64, &ClientSeqs)> = self.clients.iter().collect();
        entries.sort_unstable_by_key(|(c, _)| **c);
        for (c, s) in entries {
            out.extend_from_slice(&c.to_le_bytes());
            out.extend_from_slice(&s.max.to_le_bytes());
            out.extend_from_slice(&(s.ranges.len() as u32).to_le_bytes());
            for (lo, hi) in &s.ranges {
                out.extend_from_slice(&lo.to_le_bytes());
                out.extend_from_slice(&hi.to_le_bytes());
            }
        }
        out
    }

    /// Streaming counterpart of [`Sessions::wrap_snapshot`]: the envelope goes
    /// to `w` first, then `write_sm` appends the machine's bytes through the
    /// same sink — the state never has to exist as one buffer.
    pub fn write_snapshot_to(
        &self,
        w: &mut dyn SnapshotSink,
        write_sm: impl FnOnce(&mut dyn SnapshotSink) -> Result<()>,
    ) -> Result<()> {
        w.write_all(&self.wrap_snapshot_prefix())?;
        write_sm(w)
    }

    /// Streaming counterpart of [`Sessions::unwrap_snapshot`]: consumes the
    /// envelope from the front of `r` and returns the table together with a
    /// reader positioned at the state machine bytes. A snapshot without the
    /// magic prefix yields an empty table and a reader that replays the bytes
    /// already consumed; a truncated table is an error (the bytes are gone
    /// from the stream, so the whole-buffer fallback of `unwrap_snapshot`
    /// cannot be offered here).
    pub fn read_snapshot_prefix(
        mut r: Box<dyn SnapshotReader + Send>,
    ) -> Result<(Sessions, Box<dyn SnapshotReader + Send>)> {
        let mut head = [0u8; 8];
        let mut got = 0usize;
        while got < head.len() {
            let n = r.read(&mut head[got..])?;
            if n == 0 {
                break;
            }
            got += n;
        }
        if got < 4 || head[..4] != *SNAPSHOT_MAGIC {
            let prefix = head[..got].to_vec();
            return Ok((
                Sessions::default(),
                Box::new(ReplayReader {
                    prefix,
                    at: 0,
                    inner: r,
                }),
            ));
        }
        // From here on a short read means a truncated table. The bytes are
        // gone from the stream, so the whole-buffer fallback of
        // `unwrap_snapshot` cannot be offered; the machine could not parse a
        // wrapped snapshot anyway, so fail loudly instead.
        let truncated = || Error::Protocol("truncated sessions envelope".into());
        if got < 8 {
            return Err(truncated());
        }
        let clients = u32::from_le_bytes(head[4..8].try_into().unwrap()) as usize;
        let mut sessions = Sessions::default();
        for _ in 0..clients {
            let mut hdr = [0u8; 20];
            r.read_exact(&mut hdr).map_err(|_| truncated())?;
            let client = u64::from_le_bytes(hdr[0..8].try_into().unwrap());
            let max = u64::from_le_bytes(hdr[8..16].try_into().unwrap());
            let m = u32::from_le_bytes(hdr[16..20].try_into().unwrap()) as usize;
            // Pre-size modestly: a corrupt count must not allocate wildly.
            let mut ranges = Vec::with_capacity(m.min(1 << 16));
            for _ in 0..m {
                let mut pair = [0u8; 16];
                r.read_exact(&mut pair).map_err(|_| truncated())?;
                ranges.push((
                    u64::from_le_bytes(pair[0..8].try_into().unwrap()),
                    u64::from_le_bytes(pair[8..16].try_into().unwrap()),
                ));
            }
            sessions.clients.insert(client, ClientSeqs { max, ranges });
        }
        Ok((sessions, r))
    }

    /// Split a wrapped snapshot back into the table and the state machine
    /// bytes. A snapshot without a magic prefix (taken before Fast Mode, or
    /// by an applier that never opted in) yields an empty table; a truncated
    /// table yields an empty one too rather than a half-built dedup set.
    pub fn unwrap_snapshot(data: &[u8]) -> (Sessions, &[u8]) {
        let mut sessions = Sessions::default();
        if data.len() < 8 || &data[0..4] != SNAPSHOT_MAGIC {
            return (sessions, data);
        }
        let mut at = 4usize;
        let u32_at = |at: &mut usize| -> Option<u32> {
            let v = data.get(*at..*at + 4)?;
            *at += 4;
            Some(u32::from_le_bytes(v.try_into().unwrap()))
        };
        let u64_at = |at: &mut usize| -> Option<u64> {
            let v = data.get(*at..*at + 8)?;
            *at += 8;
            Some(u64::from_le_bytes(v.try_into().unwrap()))
        };
        let Some(n) = u32_at(&mut at) else {
            return (sessions, data);
        };
        for _ in 0..n {
            let (Some(client), Some(max), Some(m)) =
                (u64_at(&mut at), u64_at(&mut at), u32_at(&mut at))
            else {
                return (Sessions::default(), data);
            };
            let mut ranges = Vec::with_capacity(m as usize);
            for _ in 0..m {
                let (Some(lo), Some(hi)) = (u64_at(&mut at), u64_at(&mut at)) else {
                    return (Sessions::default(), data);
                };
                ranges.push((lo, hi));
            }
            sessions.clients.insert(client, ClientSeqs { max, ranges });
        }
        (sessions, &data[at..])
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rec(client: u64, seq: u64) -> FastRecord {
        FastRecord {
            id: CommandId { client, seq },
            term: 3,
            data: format!("cmd-{client}-{seq}").into_bytes(),
        }
    }

    #[test]
    fn record_list_roundtrip() {
        let records = vec![rec(1, 1), rec(1, 2), rec(2, 1)];
        let mut buf = Vec::new();
        FastRecord::encode_list(&records, &mut buf);
        assert_eq!(
            buf.len(),
            4 + records.iter().map(|r| r.encoded_len()).sum::<usize>()
        );
        assert_eq!(FastRecord::decode_list(&buf).unwrap(), records);
        assert!(FastRecord::decode_list(&[0, 0, 0]).is_err());
        let mut trailing = buf.clone();
        trailing.push(0);
        assert!(FastRecord::decode_list(&trailing).is_err());
    }

    #[test]
    fn ordering_entry_roundtrip() {
        let r = rec(7, 42);
        let e = Entry::fast(100, 5, &r);
        assert_eq!(e.entry_type, EntryType::Fast);
        let (id, payload) = e.fast_parts().unwrap();
        assert_eq!(id, r.id);
        assert_eq!(payload, &r.data[..]);
        assert!(Entry::normal(1, 1, b"x".to_vec()).fast_parts().is_none());
    }

    #[test]
    fn sessions_dedup_and_snapshot_roundtrip() {
        let mut s = Sessions::default();
        assert!(s.apply(CommandId { client: 1, seq: 5 }));
        assert!(!s.apply(CommandId { client: 1, seq: 5 }));
        assert!(
            !s.apply(CommandId { client: 1, seq: 5 }),
            "re-delivered ordering entry"
        );
        // Ordered out of sequence (proposed on another replica, or reported
        // late by one that was partitioned): never applied, so not a
        // duplicate. "seq <= last" would have dropped it for good.
        assert!(
            s.apply(CommandId { client: 1, seq: 4 }),
            "a lower sequence that never applied is new"
        );
        assert!(!s.apply(CommandId { client: 1, seq: 4 }), "but only once");
        assert!(s.apply(CommandId { client: 1, seq: 6 }));
        assert!(!s.apply(CommandId { client: 1, seq: 6 }));
        assert!(s.apply(CommandId { client: 2, seq: 1 }));
        let wrapped = s.wrap_snapshot(b"sm-bytes");
        let (back, sm) = Sessions::unwrap_snapshot(&wrapped);
        assert_eq!(back, s);
        assert_eq!(sm, b"sm-bytes");
        // A plain snapshot from before Fast Mode is understood as "no sessions".
        let (none, sm) = Sessions::unwrap_snapshot(b"plain");
        assert!(none.is_empty());
        assert_eq!(sm, b"plain");
        // A table truncated mid-entry is not half-restored.
        let cut = wrapped.len() - b"sm-bytes".len() - 3;
        let (none, _) = Sessions::unwrap_snapshot(&wrapped[..cut]);
        assert!(none.is_empty());
    }

    /// The streaming envelope is byte-identical to the whole-buffer one, and
    /// the streaming reader recovers the same table and machine bytes —
    /// including for a bare (pre-Fast-Mode) snapshot, whose probed bytes are
    /// replayed to the machine.
    #[test]
    fn streaming_envelope_matches_whole_buffer_envelope() {
        let mut s = Sessions::default();
        for seq in [1u64, 2, 3, 10, 11] {
            assert!(s.apply(CommandId { client: 9, seq }));
        }
        assert!(s.apply(CommandId { client: 3, seq: 1 }));
        let whole = s.wrap_snapshot(b"state-machine-bytes");
        let mut sink = crate::storage::VecSink::default();
        s.write_snapshot_to(&mut sink, |w| {
            w.write_all(b"state-")?;
            w.write_all(b"machine-bytes")
        })
        .unwrap();
        assert_eq!(
            crate::storage::VecSink::finish(Box::new(sink)).unwrap(),
            whole
        );
        assert_eq!(
            s.wrap_snapshot_prefix().len() + b"state-machine-bytes".len(),
            whole.len()
        );

        let reader = || {
            Box::new(crate::storage::SliceReader::new(std::sync::Arc::from(
                whole.clone(),
            ))) as Box<dyn SnapshotReader + Send>
        };
        let (back, mut rest) = Sessions::read_snapshot_prefix(reader()).unwrap();
        assert_eq!(back, s);
        let mut sm = Vec::new();
        let mut buf = [0u8; 3];
        loop {
            let n = rest.read(&mut buf).unwrap();
            if n == 0 {
                break;
            }
            sm.extend_from_slice(&buf[..n]);
        }
        assert_eq!(sm, b"state-machine-bytes");

        // Bare snapshot: the probed bytes come back before the rest.
        let bare = Box::new(crate::storage::SliceReader::new(std::sync::Arc::from(
            b"plain".to_vec(),
        ))) as Box<dyn SnapshotReader + Send>;
        let (none, mut rest) = Sessions::read_snapshot_prefix(bare).unwrap();
        assert!(none.is_empty());
        let mut sm = Vec::new();
        let mut buf = [0u8; 2];
        loop {
            let n = rest.read(&mut buf).unwrap();
            if n == 0 {
                break;
            }
            sm.extend_from_slice(&buf[..n]);
        }
        assert_eq!(sm, b"plain");
        // Shorter than the probe, still bare.
        let tiny = Box::new(crate::storage::SliceReader::new(std::sync::Arc::from(
            b"ab".to_vec(),
        ))) as Box<dyn SnapshotReader + Send>;
        let (none, mut rest) = Sessions::read_snapshot_prefix(tiny).unwrap();
        assert!(none.is_empty());
        let mut sm = Vec::new();
        let mut buf = [0u8; 8];
        while let Ok(n) = rest.read(&mut buf) {
            if n == 0 {
                break;
            }
            sm.extend_from_slice(&buf[..n]);
        }
        assert_eq!(sm, b"ab");
        // Truncated table after a valid magic is refused, never half-built.
        let cut = &whole[..whole.len() - b"state-machine-bytes".len() - 3];
        let bad = Box::new(crate::storage::SliceReader::new(std::sync::Arc::from(
            cut.to_vec(),
        ))) as Box<dyn SnapshotReader + Send>;
        assert!(Sessions::read_snapshot_prefix(bad).is_err());
    }

    #[test]
    fn session_intervals_merge_and_forget_only_beyond_the_window() {
        let mut s = Sessions::default();
        // A contiguous run stays one interval.
        for seq in 1..=1000 {
            assert!(s.apply(CommandId { client: 7, seq }));
        }
        let c = &s.clients[&7];
        assert_eq!(c.ranges, vec![(1, 1000)]);
        // A late lower sequence splits nothing: it merges on both sides.
        for seq in 1002..=1004 {
            assert!(s.apply(CommandId { client: 7, seq }));
        }
        assert_eq!(s.clients[&7].ranges, vec![(1, 1000), (1002, 1004)]);
        assert!(s.apply(CommandId {
            client: 7,
            seq: 1001
        }));
        assert_eq!(s.clients[&7].ranges, vec![(1, 1004)]);
        assert!(!s.apply(CommandId {
            client: 7,
            seq: 1001
        }));
        // Far beyond the window the past is forgotten: an ancient sequence is
        // new again, and the intervals behind the window are dropped.
        let far = SESSION_WINDOW + 10_000;
        assert!(s.apply(CommandId {
            client: 7,
            seq: far
        }));
        assert!(s.clients[&7]
            .ranges
            .iter()
            .all(|(_, hi)| *hi >= far - SESSION_WINDOW));
        assert!(
            s.apply(CommandId { client: 7, seq: 1 }),
            "forgotten, so new"
        );
    }
}
