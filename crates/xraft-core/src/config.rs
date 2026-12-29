use crate::error::{Error, Result};

#[derive(Debug, Clone)]
pub struct Config {
    /// Id of this node. Must be in `peers` or `learners`.
    pub id: u64,
    /// Bootstrap voting membership, including this node unless it joins as a
    /// learner. Replaced by the latest configuration in the log once one exists.
    /// Order is irrelevant.
    pub peers: Vec<u64>,
    /// Bootstrap learners. Only used to start a server that joins an existing
    /// cluster as a learner; it must list this node.
    pub learners: Vec<u64>,
    /// Base election timeout in ticks; the actual timeout is randomized into
    /// `[election_tick, 2 * election_tick)`.
    pub election_tick: usize,
    /// Heartbeat interval in ticks. Must be smaller than `election_tick`.
    pub heartbeat_tick: usize,
    /// Upper bound on entries carried by a single `AppendEntries`.
    pub max_entries_per_msg: usize,
    /// Bytes of snapshot per `SnapshotChunk`. `snapshot_window` chunks are in
    /// flight per follower, so throughput is `chunk * window / RTT`; 1 MiB
    /// keeps the raft thread's slice-and-encode work well under a millisecond.
    /// Must stay below the transport's frame cap.
    pub snapshot_chunk_bytes: usize,
    /// Unacknowledged snapshot chunks allowed per follower. 1 is stop-and-wait
    /// (one chunk per round trip, plus the thread hand-offs each one costs);
    /// the default keeps enough bytes on the wire that a wide-area link is
    /// limited by bandwidth rather than by its latency. The window is also the
    /// bound on what a heartbeat retransmits, so it doubles as the transfer's
    /// rate limit.
    pub snapshot_window: usize,
    /// Seed mixed with the node id to derive the election-timeout RNG.
    pub seed: u64,
    /// Run a pre-election (no term change, no persistence) before campaigning,
    /// so a server that cannot win never disrupts a live leader. Default on.
    pub pre_vote: bool,
    /// A leader that has not heard from a quorum within an election timeout
    /// steps down, so a partitioned leader stops serving reads and proposals.
    /// Default on.
    pub check_quorum: bool,
    /// Leaders serve linearizable reads without a quorum round trip while
    /// they hold a lease (a quorum acknowledged them less than one election
    /// timeout ago). Off: every read waits for a fresh quorum. Default on.
    ///
    /// The lease argument needs a follower that heard from a leader within an
    /// election timeout to refuse every kind of vote; only pre-vote checks
    /// that, so lease reads require `pre_vote`.
    pub lease_read: bool,
    /// Followers that heard from the current-term leader within one election
    /// timeout may serve *bounded-stale* reads locally
    /// ([`RaftNode::read_index_stale`]): never from a deposed leader, but
    /// behind the leader by the commit-notification latency. Linearizable
    /// reads (`read_index`) are unaffected and always go through the leader.
    /// Default off: a stronger clock assumption than `lease_read`.
    pub follower_lease_read: bool,
    /// Leaders periodically audit one follower's committed log prefix against
    /// their own (anti-entropy) and repair a divergence by snapshot. Default on.
    pub entropy_audit: bool,
    /// Fast Mode (scheme B): clients may propose on any replica; a command is
    /// committed once a majority — including the leader — has durably accepted
    /// it, and the leader orders it into the Raft log afterwards. Cluster-wide
    /// setting: every member must agree on it. Default off.
    pub fast_mode: bool,
    /// Fast Mode, strong ordering (Step 7): a fast proposal is answered only
    /// once its *ordering entry* has committed here — replicated to a majority
    /// and durable there — instead of as soon as the fast quorum formed. The
    /// client still never waits for apply, but pays one more round trip and
    /// one more fsync, and in return every replica agrees on the position of
    /// its write relative to every other write before it is acknowledged.
    /// Per-node policy (it only decides when *this* node answers its own
    /// clients); requires `fast_mode`. Default off.
    pub fast_order_before_ack: bool,
}

impl Config {
    pub fn new(id: u64, peers: Vec<u64>) -> Self {
        Config {
            id,
            peers,
            learners: Vec::new(),
            election_tick: 10,
            heartbeat_tick: 2,
            max_entries_per_msg: 256,
            snapshot_chunk_bytes: 1024 * 1024,
            snapshot_window: 4,
            seed: 0,
            pre_vote: true,
            check_quorum: true,
            lease_read: true,
            follower_lease_read: false,
            entropy_audit: true,
            fast_mode: false,
            fast_order_before_ack: false,
        }
    }

    pub fn with_election_tick(mut self, t: usize) -> Self {
        self.election_tick = t;
        self
    }

    pub fn with_heartbeat_tick(mut self, t: usize) -> Self {
        self.heartbeat_tick = t;
        self
    }

    pub fn with_seed(mut self, seed: u64) -> Self {
        self.seed = seed;
        self
    }

    /// Start as a learner of an existing cluster: `peers` are its voters.
    pub fn with_learners(mut self, learners: Vec<u64>) -> Self {
        self.learners = learners;
        self
    }

    pub fn with_pre_vote(mut self, on: bool) -> Self {
        self.pre_vote = on;
        self
    }

    pub fn with_check_quorum(mut self, on: bool) -> Self {
        self.check_quorum = on;
        self
    }

    pub fn with_lease_read(mut self, on: bool) -> Self {
        self.lease_read = on;
        self
    }

    pub fn with_snapshot_chunk_bytes(mut self, bytes: usize) -> Self {
        self.snapshot_chunk_bytes = bytes;
        self
    }

    pub fn with_snapshot_window(mut self, chunks: usize) -> Self {
        self.snapshot_window = chunks;
        self
    }

    pub fn with_follower_lease_read(mut self, on: bool) -> Self {
        self.follower_lease_read = on;
        self
    }

    pub fn with_entropy_audit(mut self, on: bool) -> Self {
        self.entropy_audit = on;
        self
    }

    pub fn with_fast_mode(mut self, on: bool) -> Self {
        self.fast_mode = on;
        self
    }

    pub fn with_fast_order_before_ack(mut self, on: bool) -> Self {
        self.fast_order_before_ack = on;
        self
    }

    pub fn validate(&self) -> Result<()> {
        if self.peers.is_empty() {
            return Err(Error::InvalidConfig("peers must not be empty".into()));
        }
        if !self.peers.contains(&self.id) && !self.learners.contains(&self.id) {
            return Err(Error::InvalidConfig(
                "peers or learners must contain this node's id".into(),
            ));
        }
        let mut sorted = self.peers.clone();
        sorted.sort_unstable();
        sorted.dedup();
        if sorted.len() != self.peers.len() {
            return Err(Error::InvalidConfig("duplicate peer id".into()));
        }
        let mut sorted = self.learners.clone();
        sorted.sort_unstable();
        sorted.dedup();
        if sorted.len() != self.learners.len() {
            return Err(Error::InvalidConfig("duplicate learner id".into()));
        }
        if self.learners.iter().any(|l| self.peers.contains(l)) {
            return Err(Error::InvalidConfig(
                "a node cannot be a voter and a learner".into(),
            ));
        }
        if self.election_tick <= self.heartbeat_tick || self.election_tick == 0 {
            return Err(Error::InvalidConfig(
                "election_tick must be greater than heartbeat_tick".into(),
            ));
        }
        if self.max_entries_per_msg == 0 {
            return Err(Error::InvalidConfig(
                "max_entries_per_msg must be > 0".into(),
            ));
        }
        if self.snapshot_chunk_bytes == 0 {
            return Err(Error::InvalidConfig(
                "snapshot_chunk_bytes must be > 0".into(),
            ));
        }
        if self.snapshot_window == 0 {
            return Err(Error::InvalidConfig("snapshot_window must be > 0".into()));
        }
        // Both leases rest on "a follower that heard from a leader within an
        // election timeout will not vote for anyone else". Only the pre-vote
        // grant checks that timer; a real `RequestVote` is granted on term and
        // log alone, so without pre-vote a follower that missed a few
        // heartbeats can elect a new leader inside the old one's lease.
        if self.lease_read && !self.pre_vote {
            return Err(Error::InvalidConfig(
                "lease_read requires pre_vote: a stale-timer candidate could otherwise be elected inside the lease".into(),
            ));
        }
        if self.follower_lease_read && !self.lease_read {
            return Err(Error::InvalidConfig(
                "follower_lease_read requires lease_read".into(),
            ));
        }
        if self.fast_order_before_ack && !self.fast_mode {
            return Err(Error::InvalidConfig(
                "fast_order_before_ack requires fast_mode".into(),
            ));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_bad_configs() {
        assert!(Config::new(1, vec![]).validate().is_err());
        assert!(Config::new(1, vec![2, 3]).validate().is_err());
        assert!(Config::new(1, vec![1, 1]).validate().is_err());
        assert!(Config::new(1, vec![1])
            .with_heartbeat_tick(10)
            .validate()
            .is_err());
        assert!(Config::new(1, vec![1, 2, 3])
            .with_learners(vec![3])
            .validate()
            .is_err());
        assert!(Config::new(1, vec![2, 3])
            .with_learners(vec![1, 1])
            .validate()
            .is_err());
        // A lease is only as good as the pre-vote timer check behind it.
        assert!(Config::new(1, vec![1, 2, 3])
            .with_pre_vote(false)
            .validate()
            .is_err());
        assert!(Config::new(1, vec![1, 2, 3])
            .with_pre_vote(false)
            .with_lease_read(false)
            .validate()
            .is_ok());
        assert!(Config::new(1, vec![1, 2, 3])
            .with_lease_read(false)
            .with_follower_lease_read(true)
            .validate()
            .is_err());
        assert!(Config::new(1, vec![1, 2, 3])
            .with_snapshot_window(0)
            .validate()
            .is_err());
    }

    #[test]
    fn accepts_learner_bootstrap() {
        assert!(Config::new(4, vec![1, 2, 3])
            .with_learners(vec![4])
            .validate()
            .is_ok());
    }
}
