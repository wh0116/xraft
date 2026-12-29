//! On-disk record framing.
//!
//! ```text
//! record  := [u32 payload_len][u32 crc32c(payload)][payload]
//! payload := [u8 tag] ...
//!   tag 1 (Entry)      : [u64 index][u64 term][u8 kind][u32 data_len][data]
//!                        kind 0 Normal, 1 Noop, 2 Config (encoded Membership),
//!                        3 Fast ordering record
//!   tag 2 (HardState)  : [u64 term][u8 has_vote][u64 vote][u64 commit]
//!   tag 3 (FastAppend) : [u64 client][u64 seq][u64 term][u32 data_len][data]
//!                        a Fast Mode command accepted into the fast log
//!   tag 4 (FastResolved): [u32 n][n × [u64 client][u64 seq]]
//!                        those records' ordering entries committed; the
//!                        records may be dropped at the next compaction
//! ```
//!
//! All integers are little-endian. A `payload_len` of zero marks the start of
//! the zero-filled tail of a preallocated segment, so recovery stops there
//! without needing a separate "valid length" header (which would itself need
//! its own fsync).
#![forbid(unsafe_code)]

use xraft_core::{CommandId, Entry, EntryType, FastRecord, HardState, Result};

use crate::crc32c::crc32c;

pub const TAG_ENTRY: u8 = 1;
pub const TAG_HARD_STATE: u8 = 2;
pub const TAG_FAST_APPEND: u8 = 3;
pub const TAG_FAST_RESOLVED: u8 = 4;
pub const HEADER: usize = 8;
/// Any header claiming more than this is treated as corruption, not a record.
pub const MAX_RECORD: u32 = 64 * 1024 * 1024;

#[inline]
pub fn put_u32(buf: &mut Vec<u8>, v: u32) {
    buf.extend_from_slice(&v.to_le_bytes());
}

#[inline]
pub fn put_u64(buf: &mut Vec<u8>, v: u64) {
    buf.extend_from_slice(&v.to_le_bytes());
}

pub fn encode_entry(buf: &mut Vec<u8>, e: &Entry) {
    buf.push(TAG_ENTRY);
    encode_entry_body(buf, e);
}

/// An entry without its tag, for a record that packs several of them under one
/// tag of its own. Mirrors [`decode_entry`].
pub fn encode_entry_body(buf: &mut Vec<u8>, e: &Entry) {
    put_u64(buf, e.index);
    put_u64(buf, e.term);
    buf.push(match e.entry_type {
        EntryType::Normal => 0,
        EntryType::Noop => 1,
        EntryType::Config => 2,
        EntryType::Fast => 3,
        EntryType::Session => 4,
    });
    put_u32(buf, e.data.len() as u32);
    buf.extend_from_slice(&e.data);
}

pub fn encode_hard_state(buf: &mut Vec<u8>, hs: &HardState) {
    buf.push(TAG_HARD_STATE);
    encode_hard_state_body(buf, hs);
}

/// A hard state without its tag. Mirrors [`decode_hard_state`].
pub fn encode_hard_state_body(buf: &mut Vec<u8>, hs: &HardState) {
    put_u64(buf, hs.term);
    buf.push(hs.vote.is_some() as u8);
    put_u64(buf, hs.vote.unwrap_or(0));
    put_u64(buf, hs.commit);
}

pub fn encode_fast_append(buf: &mut Vec<u8>, rec: &FastRecord) {
    buf.push(TAG_FAST_APPEND);
    rec.encode(buf);
}

pub fn encode_fast_resolved(buf: &mut Vec<u8>, ids: &[CommandId]) {
    buf.push(TAG_FAST_RESOLVED);
    encode_fast_resolved_body(buf, ids);
}

/// A resolution list without its tag. Mirrors [`decode_fast_resolved`].
pub fn encode_fast_resolved_body(buf: &mut Vec<u8>, ids: &[CommandId]) {
    put_u32(buf, ids.len() as u32);
    for id in ids {
        put_u64(buf, id.client);
        put_u64(buf, id.seq);
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum Record {
    Entry(Entry),
    HardState(HardState),
    FastAppend(FastRecord),
    FastResolved(Vec<CommandId>),
}

fn take<'a>(p: &mut &'a [u8], n: usize) -> Result<&'a [u8]> {
    if p.len() < n {
        return Err(xraft_core::Error::Storage(
            "truncated record payload".into(),
        ));
    }
    let (a, b) = p.split_at(n);
    *p = b;
    Ok(a)
}

fn rd_u32(p: &mut &[u8]) -> Result<u32> {
    Ok(u32::from_le_bytes(take(p, 4)?.try_into().unwrap()))
}

fn rd_u64(p: &mut &[u8]) -> Result<u64> {
    Ok(u64::from_le_bytes(take(p, 8)?.try_into().unwrap()))
}

/// One entry from the front of `p`, advancing it. No trailing-byte check: the
/// shared log packs several entries into one record, so the caller decides where
/// the item ends.
pub fn decode_entry(p: &mut &[u8]) -> Result<Entry> {
    let index = rd_u64(p)?;
    let term = rd_u64(p)?;
    let kind = take(p, 1)?[0];
    let len = rd_u32(p)? as usize;
    let data = take(p, len)?;
    let entry_type = match kind {
        0 => EntryType::Normal,
        1 => EntryType::Noop,
        2 => EntryType::Config,
        3 => EntryType::Fast,
        4 => EntryType::Session,
        // Decoding an unknown kind as Normal would feed configuration
        // bytes to the state machine after a downgrade; refuse instead.
        other => {
            return Err(xraft_core::Error::Storage(format!(
                "unknown entry kind {other}"
            )))
        }
    };
    Ok(Entry {
        index,
        term,
        entry_type,
        data: data.to_vec(),
    })
}

/// One hard state from the front of `p`, advancing it.
pub fn decode_hard_state(p: &mut &[u8]) -> Result<HardState> {
    let term = rd_u64(p)?;
    let has_vote = take(p, 1)?[0] != 0;
    let vote = rd_u64(p)?;
    let commit = rd_u64(p)?;
    Ok(HardState {
        term,
        vote: has_vote.then_some(vote),
        commit,
    })
}

/// One fast record from the front of `p`, advancing it.
pub fn decode_fast_append(p: &mut &[u8]) -> Result<FastRecord> {
    let (rec, rest) = FastRecord::decode(p)
        .map_err(|e| xraft_core::Error::Storage(format!("bad fast record: {e}")))?;
    *p = rest;
    Ok(rec)
}

/// One resolution list from the front of `p`, advancing it.
pub fn decode_fast_resolved(p: &mut &[u8]) -> Result<Vec<CommandId>> {
    let n = rd_u32(p)? as usize;
    if n > MAX_RECORD as usize / 16 {
        return Err(xraft_core::Error::Storage(
            "fast resolution count exceeds record cap".into(),
        ));
    }
    let mut ids = Vec::with_capacity(n);
    for _ in 0..n {
        let client = rd_u64(p)?;
        let seq = rd_u64(p)?;
        ids.push(CommandId { client, seq });
    }
    Ok(ids)
}

pub fn decode(payload: &[u8]) -> Result<Record> {
    let mut p = payload;
    let tag = take(&mut p, 1)?[0];
    let rec = match tag {
        TAG_ENTRY => Record::Entry(decode_entry(&mut p)?),
        TAG_HARD_STATE => Record::HardState(decode_hard_state(&mut p)?),
        TAG_FAST_APPEND => Record::FastAppend(decode_fast_append(&mut p)?),
        TAG_FAST_RESOLVED => Record::FastResolved(decode_fast_resolved(&mut p)?),
        other => {
            return Err(xraft_core::Error::Storage(format!(
                "unknown record tag {other}"
            )))
        }
    };
    if !p.is_empty() {
        return Err(xraft_core::Error::Storage(
            "trailing bytes in record payload".into(),
        ));
    }
    Ok(rec)
}

/// Reserve space for a frame header and return the offset it was written at.
#[inline]
pub fn begin_frame(buf: &mut Vec<u8>) -> usize {
    let at = buf.len();
    buf.extend_from_slice(&[0u8; HEADER]);
    at
}

/// Fill in the length and CRC of the frame opened at `at`.
#[inline]
pub fn end_frame(buf: &mut [u8], at: usize) {
    let len = (buf.len() - at - HEADER) as u32;
    let crc = crc32c(&buf[at + HEADER..]);
    buf[at..at + 4].copy_from_slice(&len.to_le_bytes());
    buf[at + 4..at + 8].copy_from_slice(&crc.to_le_bytes());
}

/// Parse a frame header; returns `(payload_len, crc)`.
#[inline]
pub fn parse_header(hdr: &[u8; HEADER]) -> (u32, u32) {
    (
        u32::from_le_bytes(hdr[0..4].try_into().unwrap()),
        u32::from_le_bytes(hdr[4..8].try_into().unwrap()),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn entry_roundtrip() {
        let e = Entry::normal(7, 3, b"payload".to_vec());
        let mut buf = Vec::new();
        let at = begin_frame(&mut buf);
        encode_entry(&mut buf, &e);
        end_frame(&mut buf, at);
        let (len, crc) = parse_header(buf[..8].try_into().unwrap());
        assert_eq!(len as usize, buf.len() - 8);
        assert_eq!(crc, crc32c(&buf[8..]));
        assert_eq!(decode(&buf[8..]).unwrap(), Record::Entry(e));
    }

    #[test]
    fn hard_state_roundtrip() {
        let hs = HardState {
            term: 9,
            vote: Some(4),
            commit: 12,
        };
        let mut buf = Vec::new();
        encode_hard_state(&mut buf, &hs);
        assert_eq!(decode(&buf).unwrap(), Record::HardState(hs));
        let none = HardState::default();
        let mut buf = Vec::new();
        encode_hard_state(&mut buf, &none);
        assert_eq!(decode(&buf).unwrap(), Record::HardState(none));
    }

    #[test]
    fn config_entry_roundtrip() {
        let e = Entry::config(
            7,
            3,
            &xraft_core::Membership::new(vec![1, 2, 3], vec![4])
                .enter_joint(xraft_core::Membership::new(vec![1, 2, 3, 4, 5], vec![])),
        );
        let mut buf = Vec::new();
        encode_entry(&mut buf, &e);
        assert_eq!(decode(&buf).unwrap(), Record::Entry(e));
    }

    #[test]
    fn fast_records_roundtrip() {
        let rec = FastRecord {
            id: CommandId { client: 3, seq: 9 },
            term: 2,
            data: b"cmd".to_vec(),
        };
        let mut buf = Vec::new();
        encode_fast_append(&mut buf, &rec);
        assert_eq!(decode(&buf).unwrap(), Record::FastAppend(rec));
        let ids = vec![
            CommandId { client: 3, seq: 9 },
            CommandId { client: 4, seq: 1 },
        ];
        let mut buf = Vec::new();
        encode_fast_resolved(&mut buf, &ids);
        assert_eq!(decode(&buf).unwrap(), Record::FastResolved(ids));
        assert!(
            decode(&[TAG_FAST_APPEND, 1, 2]).is_err(),
            "truncated record"
        );
        // A fast ordering entry is a log entry like any other.
        let e = Entry::fast(
            11,
            2,
            &FastRecord {
                id: CommandId { client: 1, seq: 1 },
                term: 2,
                data: b"x".to_vec(),
            },
        );
        let mut buf = Vec::new();
        encode_entry(&mut buf, &e);
        assert_eq!(decode(&buf).unwrap(), Record::Entry(e));
    }

    #[test]
    fn rejects_garbage() {
        assert!(decode(&[]).is_err());
        assert!(decode(&[9]).is_err());
        assert!(decode(&[1, 0, 0]).is_err());
        // An entry record with an unknown kind is corruption, not a Normal entry.
        let mut buf = Vec::new();
        encode_entry(&mut buf, &Entry::normal(1, 1, b"x".to_vec()));
        let kind_at = 1 + 16;
        buf[kind_at] = 9;
        assert!(decode(&buf).is_err());
    }
}
