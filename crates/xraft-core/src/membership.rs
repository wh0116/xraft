//! Cluster membership: who votes, who only receives the log, and how many
//! acknowledgements make a quorum.
//!
//! A membership is either *single* (one voter set) or *joint* (two voter sets,
//! `C_old` and `C_new`, that must **both** agree on every decision). Joint
//! membership is the `C_old,new` configuration of joint-consensus membership
//! change: it takes effect as soon as its entry is appended to a log — whether
//! or not it is committed — and is left by committing the plain `C_new` entry
//! that follows it. Because every quorum of `C_old,new` contains a quorum of
//! `C_old` *and* one of `C_new`, a leader elected under it can never truncate a
//! committed entry of either side.
//!
//! Learners receive replication but never vote and never count towards a
//! quorum; they are how a new server catches up before being promoted.
//!
//! Every id set is sorted so that `PartialEq` is a structural comparison and
//! lookups are binary searches. The encoded form is used verbatim in config
//! log entries, snapshot metadata and `InstallSnapshot` messages:
//!
//! ```text
//! [u8 flags]                        bit 0: joint (C_old sets present)
//! [u32 n_voters][u64 id]*           C_new voters when joint, else the voters
//! [u32 n_learners][u64 id]*
//! [u32 n_old_voters][u64 id]*       only when joint
//! [u32 n_old_learners][u64 id]*
//! ```
#![forbid(unsafe_code)]

use std::collections::{HashMap, HashSet};

use crate::error::{Error, Result};

/// Upper bound on a decoded id count; a larger count is corruption, not a cluster.
const MAX_MEMBERS: u32 = 65_536;
const FLAG_JOINT: u8 = 1;
/// Witness lists are present (§40). A witness is a voter-class member: it counts
/// towards every quorum and receives the log, but runs no state machine and
/// takes no snapshot. The flag is absent when no configuration has a witness, so
/// a witness-free membership encodes exactly as before.
const FLAG_WITNESS: u8 = 2;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MemberRole {
    /// Votes in elections and counts towards quorums.
    Voter,
    /// Receives the log, never votes, never counts towards a quorum.
    Learner,
    /// Votes and counts towards quorums like a voter, but applies no state
    /// machine and takes no snapshot (§40). A cheap arbiter: it keeps quorum
    /// fault tolerance without a full data replica.
    Witness,
}

/// A requested change, applied to the current single configuration at once.
/// A change that alters the voter set goes through a joint configuration;
/// a learner-only change is a single configuration entry.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ConfChange {
    pub add: Vec<(u64, MemberRole)>,
    pub remove: Vec<u64>,
}

impl ConfChange {
    pub fn add_voter(id: u64) -> Self {
        ConfChange {
            add: vec![(id, MemberRole::Voter)],
            remove: Vec::new(),
        }
    }

    /// Adding a current learner as a voter promotes it.
    pub fn add_learner(id: u64) -> Self {
        ConfChange {
            add: vec![(id, MemberRole::Learner)],
            remove: Vec::new(),
        }
    }

    /// Add a witness: a voting member with no state machine and no snapshot.
    pub fn add_witness(id: u64) -> Self {
        ConfChange {
            add: vec![(id, MemberRole::Witness)],
            remove: Vec::new(),
        }
    }

    pub fn remove(id: u64) -> Self {
        ConfChange {
            add: Vec::new(),
            remove: vec![id],
        }
    }
}

impl std::fmt::Display for ConfChange {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut first = true;
        for (id, role) in &self.add {
            if !first {
                write!(f, ", ")?;
            }
            first = false;
            let tag = match role {
                MemberRole::Voter => "voter",
                MemberRole::Learner => "learner",
                MemberRole::Witness => "witness",
            };
            write!(f, "+{id}({tag})")?;
        }
        for id in &self.remove {
            if !first {
                write!(f, ", ")?;
            }
            first = false;
            write!(f, "-{id}")?;
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Membership {
    /// `C_new` voters while joint, the only voter set otherwise. Sorted.
    /// Includes witnesses: a witness votes and counts towards every quorum.
    pub voters: Vec<u64>,
    /// Learners of the current (`C_new`) configuration. Sorted, disjoint from voters.
    pub learners: Vec<u64>,
    /// Witnesses of the current configuration: a sorted subset of `voters` that
    /// apply no state machine and take no snapshot (§40). Empty when none.
    pub witnesses: Vec<u64>,
    /// `Some` while joint: the `C_old` voter set. Sorted.
    pub old_voters: Option<Vec<u64>>,
    /// `Some` while joint: the `C_old` learners. Sorted.
    pub old_learners: Option<Vec<u64>>,
    /// `Some` while joint: the `C_old` witnesses (subset of `old_voters`).
    pub old_witnesses: Option<Vec<u64>>,
}

impl Membership {
    /// A single configuration. Both sets are sorted in place.
    pub fn new(mut voters: Vec<u64>, mut learners: Vec<u64>) -> Self {
        voters.sort_unstable();
        learners.sort_unstable();
        Membership {
            voters,
            learners,
            witnesses: Vec::new(),
            old_voters: None,
            old_learners: None,
            old_witnesses: None,
        }
    }

    /// A single configuration with a witness subset (each must be a voter).
    pub fn with_witnesses(mut self, mut witnesses: Vec<u64>) -> Self {
        witnesses.sort_unstable();
        witnesses.retain(|id| contains(&self.voters, *id));
        self.witnesses = witnesses;
        self
    }

    pub fn is_joint(&self) -> bool {
        self.old_voters.is_some()
    }

    /// The configuration a joint membership is moving to; identity otherwise.
    pub fn to_single(&self) -> Self {
        Membership {
            voters: self.voters.clone(),
            learners: self.learners.clone(),
            witnesses: self.witnesses.clone(),
            old_voters: None,
            old_learners: None,
            old_witnesses: None,
        }
    }

    /// `C_old,new` for moving from this single configuration to `new`.
    pub fn enter_joint(&self, new: Membership) -> Self {
        debug_assert!(!self.is_joint() && !new.is_joint());
        Membership {
            voters: new.voters,
            learners: new.learners,
            witnesses: new.witnesses,
            old_voters: Some(self.voters.clone()),
            old_learners: Some(self.learners.clone()),
            old_witnesses: Some(self.witnesses.clone()),
        }
    }

    /// The configuration that results from applying `cc` to this single
    /// configuration. Adding a current learner as a voter promotes it; adding an
    /// existing member again, removing a non-member, or leaving no voter is an
    /// error. `Ok` with a result equal to `self` means the change is a no-op.
    pub fn apply(&self, cc: &ConfChange) -> Result<Self> {
        if self.is_joint() {
            return Err(Error::InvalidConfig(
                "membership change while a joint configuration is active".into(),
            ));
        }
        let mut voters = self.voters.clone();
        let mut learners = self.learners.clone();
        let mut witnesses = self.witnesses.clone();
        for &(id, role) in &cc.add {
            let is_voter = contains(&voters, id);
            let is_learner = contains(&learners, id);
            let is_witness = contains(&witnesses, id);
            let already = || Error::InvalidConfig(format!("node {id} is already a member"));
            match role {
                MemberRole::Voter => {
                    if is_witness {
                        // Promote a witness to a full voter: drop the marker, it
                        // is already in the voter set.
                        witnesses.retain(|x| *x != id);
                    } else if is_learner {
                        learners.retain(|x| *x != id);
                        voters.push(id);
                    } else if is_voter {
                        return Err(already());
                    } else {
                        voters.push(id);
                    }
                }
                MemberRole::Witness => {
                    if is_learner {
                        learners.retain(|x| *x != id);
                        voters.push(id);
                        witnesses.push(id);
                    } else if is_voter || is_witness {
                        return Err(already());
                    } else {
                        voters.push(id);
                        witnesses.push(id);
                    }
                }
                MemberRole::Learner => {
                    if is_voter || is_learner {
                        return Err(already());
                    }
                    learners.push(id);
                }
            }
        }
        for &id in &cc.remove {
            let removed = remove_sorted(&mut voters, id) || remove_sorted(&mut learners, id);
            remove_sorted(&mut witnesses, id);
            if removed {
                continue;
            }
            return Err(Error::InvalidConfig(format!("node {id} is not a member")));
        }
        if voters.is_empty() {
            return Err(Error::InvalidConfig(
                "membership change would leave no voter".into(),
            ));
        }
        Ok(Membership::new(voters, learners).with_witnesses(witnesses))
    }

    pub fn is_voter(&self, id: u64) -> bool {
        contains(&self.voters, id) || self.old_voters.as_deref().is_some_and(|v| contains(v, id))
    }

    /// A witness votes like a voter but applies no state machine and takes no
    /// snapshot (§40). It is always also a voter.
    pub fn is_witness(&self, id: u64) -> bool {
        contains(&self.witnesses, id)
            || self
                .old_witnesses
                .as_deref()
                .is_some_and(|w| contains(w, id))
    }

    /// A learner receives the log but is not in any voter set.
    pub fn is_learner(&self, id: u64) -> bool {
        !self.is_voter(id)
            && (contains(&self.learners, id)
                || self
                    .old_learners
                    .as_deref()
                    .is_some_and(|l| contains(l, id)))
    }

    pub fn is_member(&self, id: u64) -> bool {
        self.is_voter(id) || self.is_learner(id)
    }

    /// Every node the leader replicates to, sorted and deduplicated.
    pub fn members(&self) -> Vec<u64> {
        let mut all = self.all_voters();
        all.extend(self.learners.iter().copied());
        if let Some(l) = &self.old_learners {
            all.extend(l.iter().copied());
        }
        all.sort_unstable();
        all.dedup();
        all
    }

    /// Nodes that are solicited in an election: the voters of every configuration.
    pub fn all_voters(&self) -> Vec<u64> {
        let mut v = self.voters.clone();
        if let Some(o) = &self.old_voters {
            v.extend(o.iter().copied());
        }
        v.sort_unstable();
        v.dedup();
        v
    }

    fn for_each_config(&self, mut f: impl FnMut(&[u64])) {
        f(&self.voters);
        if let Some(o) = &self.old_voters {
            f(o);
        }
    }

    /// Whether `member_ok` holds for a majority of every configuration.
    pub fn quorum_of(&self, member_ok: impl Fn(&u64) -> bool) -> bool {
        let mut all = true;
        self.for_each_config(|cfg| {
            if cfg.iter().filter(|id| member_ok(id)).count() < cfg.len() / 2 + 1 {
                all = false;
            }
        });
        all
    }

    pub fn has_quorum(&self, acks: &HashSet<u64>) -> bool {
        self.quorum_of(|id| acks.contains(id))
    }

    /// Highest index such that a majority of every configuration has a match
    /// of at least that index (nodes without a match count as 0). An entry at
    /// or below this index is stored on every quorum the configuration defines.
    pub fn quorum_index(&self, matches: &HashMap<u64, u64>, scratch: &mut Vec<u64>) -> u64 {
        let mut quorum = u64::MAX;
        self.for_each_config(|cfg| {
            scratch.clear();
            scratch.extend(cfg.iter().map(|id| matches.get(id).copied().unwrap_or(0)));
            // Descending: the element at `len / 2` is the smallest a majority holds.
            scratch.sort_unstable_by(|a, b| b.cmp(a));
            quorum = quorum.min(scratch[cfg.len() / 2]);
        });
        quorum
    }

    /// Whether any configuration carries a witness; gates the witness lists in
    /// the encoding so a witness-free membership is byte-identical to the old form.
    fn has_witness(&self) -> bool {
        !self.witnesses.is_empty() || self.old_witnesses.as_deref().is_some_and(|w| !w.is_empty())
    }

    pub fn encode(&self, out: &mut Vec<u8>) {
        let mut flags = if self.is_joint() { FLAG_JOINT } else { 0 };
        if self.has_witness() {
            flags |= FLAG_WITNESS;
        }
        out.push(flags);
        put_ids(out, &self.voters);
        put_ids(out, &self.learners);
        if flags & FLAG_WITNESS != 0 {
            put_ids(out, &self.witnesses);
        }
        if let (Some(ov), Some(ol)) = (&self.old_voters, &self.old_learners) {
            put_ids(out, ov);
            put_ids(out, ol);
            if flags & FLAG_WITNESS != 0 {
                put_ids(out, self.old_witnesses.as_deref().unwrap_or(&[]));
            }
        }
    }

    pub fn encoded_len(&self) -> usize {
        let ids = |v: &[u64]| 4 + 8 * v.len();
        let mut n = 1 + ids(&self.voters) + ids(&self.learners);
        if self.has_witness() {
            n += ids(&self.witnesses);
        }
        if let (Some(ov), Some(ol)) = (&self.old_voters, &self.old_learners) {
            n += ids(ov) + ids(ol);
            if self.has_witness() {
                n += ids(self.old_witnesses.as_deref().unwrap_or(&[]));
            }
        }
        n
    }

    /// Decode, rejecting trailing bytes, duplicate or unsorted ids and counts
    /// beyond any plausible cluster.
    pub fn decode(buf: &[u8]) -> Result<Self> {
        let (m, rest) = Self::decode_prefix(buf)?;
        if !rest.is_empty() {
            return Err(Error::Protocol("trailing bytes in membership".into()));
        }
        Ok(m)
    }

    /// Decode from the front of `buf`, returning what follows — for encodings
    /// that put a membership in front of other fields. Same validation as
    /// [`Membership::decode`] apart from the trailing bytes.
    pub fn decode_prefix(buf: &[u8]) -> Result<(Self, &[u8])> {
        let mut p = buf;
        let flags = take(&mut p, 1)?[0];
        if flags & !(FLAG_JOINT | FLAG_WITNESS) != 0 {
            return Err(Error::Protocol(format!("unknown membership flags {flags}")));
        }
        let voters = take_ids(&mut p)?;
        let learners = take_ids(&mut p)?;
        let witnesses = if flags & FLAG_WITNESS != 0 {
            take_ids(&mut p)?
        } else {
            Vec::new()
        };
        let (old_voters, old_learners, old_witnesses) = if flags & FLAG_JOINT != 0 {
            let ov = take_ids(&mut p)?;
            let ol = take_ids(&mut p)?;
            let ow = if flags & FLAG_WITNESS != 0 {
                take_ids(&mut p)?
            } else {
                Vec::new()
            };
            (Some(ov), Some(ol), Some(ow))
        } else {
            (None, None, None)
        };
        // A witness must be a voter in its own configuration.
        if !witnesses.iter().all(|id| contains(&voters, *id)) {
            return Err(Error::Protocol("witness is not a voter".into()));
        }
        if let (Some(ow), Some(ov)) = (&old_witnesses, &old_voters) {
            if !ow.iter().all(|id| contains(ov, *id)) {
                return Err(Error::Protocol("old witness is not a voter".into()));
            }
        }
        Ok((
            Membership {
                voters,
                learners,
                witnesses,
                old_voters,
                old_learners,
                old_witnesses,
            },
            p,
        ))
    }
}

pub(crate) fn contains(sorted: &[u64], id: u64) -> bool {
    sorted.binary_search(&id).is_ok()
}

/// Remove `id` from a sorted vector; returns whether it was present.
fn remove_sorted(sorted: &mut Vec<u64>, id: u64) -> bool {
    match sorted.binary_search(&id) {
        Ok(i) => {
            sorted.remove(i);
            true
        }
        Err(_) => false,
    }
}

fn put_u32(out: &mut Vec<u8>, v: u32) {
    out.extend_from_slice(&v.to_le_bytes());
}

fn put_u64(out: &mut Vec<u8>, v: u64) {
    out.extend_from_slice(&v.to_le_bytes());
}

fn put_ids(out: &mut Vec<u8>, ids: &[u64]) {
    put_u32(out, ids.len() as u32);
    for id in ids {
        put_u64(out, *id);
    }
}

fn take<'a>(p: &mut &'a [u8], n: usize) -> Result<&'a [u8]> {
    if p.len() < n {
        return Err(Error::Protocol("truncated membership".into()));
    }
    let (a, b) = p.split_at(n);
    *p = b;
    Ok(a)
}

fn take_ids(p: &mut &[u8]) -> Result<Vec<u64>> {
    let n = u32::from_le_bytes(take(p, 4)?.try_into().unwrap());
    if n > MAX_MEMBERS {
        return Err(Error::Protocol("member count exceeds limit".into()));
    }
    let n = n as usize;
    let mut ids = Vec::with_capacity(n);
    for _ in 0..n {
        let id = u64::from_le_bytes(take(p, 8)?.try_into().unwrap());
        if ids.last().is_some_and(|prev| *prev >= id) {
            return Err(Error::Protocol(
                "membership ids must be strictly increasing".into(),
            ));
        }
        ids.push(id);
    }
    Ok(ids)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn m(voters: &[u64], learners: &[u64]) -> Membership {
        Membership::new(voters.to_vec(), learners.to_vec())
    }

    fn matches(pairs: &[(u64, u64)]) -> HashMap<u64, u64> {
        pairs.iter().copied().collect()
    }

    #[test]
    fn single_quorum_is_the_majority_match() {
        let c = m(&[1, 2, 3], &[]);
        let mut s = Vec::new();
        assert_eq!(
            c.quorum_index(&matches(&[(1, 10), (2, 7), (3, 4)]), &mut s),
            7
        );
        // A silent node counts as 0.
        assert_eq!(c.quorum_index(&matches(&[(1, 10), (3, 4)]), &mut s), 4);
        // Learners never count.
        let c = m(&[1, 2, 3], &[4]);
        assert_eq!(c.quorum_index(&matches(&[(1, 10), (4, 100)]), &mut s), 0);
    }

    #[test]
    fn joint_quorum_needs_both_majorities() {
        let old = m(&[1, 2, 3], &[4]);
        let new = m(&[1, 2, 3, 5], &[4]);
        let joint = old.enter_joint(new.clone());
        assert!(joint.is_joint());
        assert_eq!(joint.to_single(), new);
        let mut s = Vec::new();
        // New majority (3 of 4) holds 10, old majority (2 of 3) only 6 → 6.
        assert_eq!(
            joint.quorum_index(&matches(&[(1, 10), (2, 6), (5, 10)]), &mut s),
            6
        );
        // Old majority holds nothing beyond 0 → 0 even though the new side agrees.
        assert_eq!(
            joint.quorum_index(&matches(&[(1, 10), (5, 10), (4, 10)]), &mut s),
            0
        );
        assert!(joint.has_quorum(&[1u64, 2, 5].into_iter().collect()));
        assert!(!joint.has_quorum(&[1u64, 5].into_iter().collect()));
        assert!(joint.is_voter(3) && joint.is_voter(5));
        assert!(joint.is_learner(4) && !joint.is_voter(4));
        assert_eq!(joint.members(), vec![1, 2, 3, 4, 5]);
        assert_eq!(joint.all_voters(), vec![1, 2, 3, 5]);
    }

    #[test]
    fn apply_validates_changes() {
        let c = m(&[1, 2, 3], &[4]);
        let promoted = c.apply(&ConfChange::add_voter(4)).unwrap();
        assert_eq!(promoted, m(&[1, 2, 3, 4], &[]));
        let both = c
            .apply(&ConfChange {
                add: vec![(5, MemberRole::Learner)],
                remove: vec![3],
            })
            .unwrap();
        assert_eq!(both, m(&[1, 2], &[4, 5]));
        assert!(
            c.apply(&ConfChange::add_learner(4)).is_err(),
            "already a member"
        );
        assert!(c.apply(&ConfChange::add_voter(2)).is_err());
        assert!(
            c.apply(&ConfChange::add_learner(2)).is_err(),
            "demotion unsupported"
        );
        assert!(c.apply(&ConfChange::remove(9)).is_err());
        assert!(
            c.apply(&ConfChange::remove(4)).is_ok(),
            "removing a learner"
        );
        assert!(
            c.apply(&ConfChange {
                add: vec![],
                remove: vec![1, 2, 3]
            })
            .is_err(),
            "no voter left"
        );
        assert!(
            c.apply(&ConfChange::default()).unwrap() == c,
            "no-op is detectable"
        );
        assert!(c
            .enter_joint(c.clone())
            .apply(&ConfChange::remove(1))
            .is_err());
    }

    #[test]
    fn encode_decode_roundtrip_and_rejects_garbage() {
        for c in [
            m(&[1], &[]),
            m(&[1, 2, 3], &[4, 5]),
            m(&[1, 2, 3], &[4]).enter_joint(m(&[1, 2, 3, 4, 5], &[6])),
        ] {
            let mut buf = Vec::with_capacity(c.encoded_len());
            c.encode(&mut buf);
            assert_eq!(buf.len(), c.encoded_len());
            assert_eq!(Membership::decode(&buf).unwrap(), c);
            let mut extra = buf.clone();
            extra.push(0);
            assert!(Membership::decode(&extra).is_err());
        }
        // Unsorted ids, duplicate ids and unknown flags are rejected.
        let mut bad = vec![0u8];
        bad.extend_from_slice(&2u32.to_le_bytes());
        bad.extend_from_slice(&2u64.to_le_bytes());
        bad.extend_from_slice(&1u64.to_le_bytes());
        assert!(Membership::decode(&bad).is_err());
        let mut dup = vec![0u8];
        dup.extend_from_slice(&2u32.to_le_bytes());
        dup.extend_from_slice(&[0u8; 16]);
        assert!(Membership::decode(&dup).is_err());
        assert!(Membership::decode(&[2, 0, 0, 0, 0]).is_err());
        assert!(Membership::decode(&[]).is_err());
    }

    #[test]
    fn witness_votes_and_counts_like_a_voter() {
        // 2 voters + 1 witness: a 3-member quorum where one is a cheap arbiter.
        let c = m(&[1, 2], &[]).apply(&ConfChange::add_witness(3)).unwrap();
        assert_eq!(c.voters, vec![1, 2, 3]);
        assert_eq!(c.witnesses, vec![3]);
        assert!(c.is_voter(3) && c.is_witness(3));
        assert!(!c.is_witness(1) && !c.is_learner(3));
        // Replication reaches the witness; it is in the voter set for quorums.
        assert_eq!(c.members(), vec![1, 2, 3]);
        assert_eq!(c.all_voters(), vec![1, 2, 3]);
        // Majority of 3 = 2: leader(1) + witness(3) commits, no second data replica.
        assert!(c.has_quorum(&[1u64, 3].into_iter().collect()));
        assert!(!c.has_quorum(&[1u64].into_iter().collect()));
        let mut s = Vec::new();
        assert_eq!(c.quorum_index(&matches(&[(1, 10), (3, 10)]), &mut s), 10);
        // Witness alone with leader is enough; a silent witness drops quorum to 0.
        assert_eq!(c.quorum_index(&matches(&[(1, 10)]), &mut s), 0);
    }

    #[test]
    fn witness_promotion_and_removal() {
        let c = m(&[1, 2], &[]).apply(&ConfChange::add_witness(3)).unwrap();
        // Promote witness to full voter: stays a voter, loses the marker.
        let promoted = c.apply(&ConfChange::add_voter(3)).unwrap();
        assert_eq!(promoted.voters, vec![1, 2, 3]);
        assert!(promoted.witnesses.is_empty());
        // Promote a learner to witness.
        let l = m(&[1, 2], &[3]).apply(&ConfChange::add_witness(3)).unwrap();
        assert!(l.is_voter(3) && l.is_witness(3) && !l.is_learner(3));
        // Removing a witness drops it from both sets.
        let removed = c.apply(&ConfChange::remove(3)).unwrap();
        assert_eq!(removed.voters, vec![1, 2]);
        assert!(removed.witnesses.is_empty());
        // Re-adding an existing witness, or demoting a voter, is rejected.
        assert!(c.apply(&ConfChange::add_witness(3)).is_err());
        assert!(c.apply(&ConfChange::add_witness(1)).is_err());
    }

    #[test]
    fn witness_encoding_roundtrip_and_joint() {
        let single = m(&[1, 2], &[4]).apply(&ConfChange::add_witness(3)).unwrap();
        let joint = single.enter_joint(m(&[1, 2, 3], &[4]).with_witnesses(vec![3]));
        for c in [single.clone(), joint.clone()] {
            let mut buf = Vec::with_capacity(c.encoded_len());
            c.encode(&mut buf);
            assert_eq!(buf.len(), c.encoded_len());
            assert_eq!(Membership::decode(&buf).unwrap(), c);
        }
        assert!(joint.is_witness(3));
        assert_eq!(joint.to_single().witnesses, vec![3]);
        // A witness-free membership encodes byte-identically to the legacy form.
        let plain = m(&[1, 2, 3], &[4]);
        let mut buf = Vec::new();
        plain.encode(&mut buf);
        assert_eq!(buf[0] & FLAG_WITNESS, 0);
        // A decoded witness that is not a voter is rejected.
        let mut bad = vec![FLAG_WITNESS];
        put_ids(&mut bad, &[1, 2]);
        put_ids(&mut bad, &[]);
        put_ids(&mut bad, &[3]); // 3 not in voters
        assert!(Membership::decode(&bad).is_err());
    }
}
