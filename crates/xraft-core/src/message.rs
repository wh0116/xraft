use std::fmt;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EntryType {
    /// A client command. `data` is opaque to XRaft and interpreted by the [`crate::StateMachine`].
    Normal,
    /// Leader no-op appended on election. Applied by advancing the applied index only.
    Noop,
    /// Membership change. `data` is an encoded [`crate::Membership`]; it takes
    /// effect on a node as soon as the entry is in its log and is never handed
    /// to the state machine.
    Config,
    /// Fast Mode ordering record: a fast-committed command's place in the
    /// history. `data` is `[client][seq][command]` (see [`crate::FastRecord`]);
    /// the applier deduplicates by `(client, seq)` and applies the command.
    Fast,
    /// A client command carrying a session id, proposed through the consensus
    /// log. `data` is `[client][seq][command]`, like a fast ordering record, but
    /// the entry is an ordinary proposal: the applier applies the payload once
    /// per `(client, seq)` and answers a retry as a duplicate.
    Session,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Entry {
    pub index: u64,
    pub term: u64,
    pub entry_type: EntryType,
    pub data: Vec<u8>,
}

impl Entry {
    pub fn normal(index: u64, term: u64, data: Vec<u8>) -> Self {
        Entry {
            index,
            term,
            entry_type: EntryType::Normal,
            data,
        }
    }

    pub fn noop(index: u64, term: u64) -> Self {
        Entry {
            index,
            term,
            entry_type: EntryType::Noop,
            data: Vec::new(),
        }
    }

    pub fn config(index: u64, term: u64, membership: &crate::Membership) -> Self {
        let mut data = Vec::with_capacity(membership.encoded_len());
        membership.encode(&mut data);
        Entry {
            index,
            term,
            entry_type: EntryType::Config,
            data,
        }
    }

    /// A command identified by a client session: retries of `id` execute once.
    pub fn session(index: u64, term: u64, id: crate::CommandId, command: Vec<u8>) -> Self {
        let mut data = Vec::with_capacity(16 + command.len());
        data.extend_from_slice(&id.client.to_le_bytes());
        data.extend_from_slice(&id.seq.to_le_bytes());
        data.extend_from_slice(&command);
        Entry {
            index,
            term,
            entry_type: EntryType::Session,
            data,
        }
    }
}

/// One command on its way to the log: an optional session id and the payload
/// the state machine will see. A batch may mix identified and plain commands —
/// batching is what makes the log cheap, and sessions must not break it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Command {
    pub id: Option<crate::CommandId>,
    pub data: Vec<u8>,
}

impl Command {
    pub fn plain(data: Vec<u8>) -> Self {
        Command { id: None, data }
    }

    pub fn session(id: crate::CommandId, data: Vec<u8>) -> Self {
        Command { id: Some(id), data }
    }
}

/// Raft RPCs. Every variant carries `term`, `from` and `to` so the transport
/// layer only needs `to` for routing and the node only needs the rest.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Message {
    RequestVote {
        term: u64,
        from: u64,
        to: u64,
        last_log_index: u64,
        last_log_term: u64,
    },
    RequestVoteResp {
        term: u64,
        from: u64,
        to: u64,
        rejected: bool,
        /// Fast Mode: fast records the voter still holds unresolved. Sent with
        /// the vote — the Paxos "accepted value" of the prepare phase — so a
        /// candidate that wins has every fast-committed command a majority
        /// could have accepted, before it serves anything.
        pending_fast: Vec<crate::FastRecord>,
    },
    /// Pre-election probe: "would you vote for me in `term`?". Carries the
    /// candidate's *next* term and changes nothing durable on either side, so a
    /// partitioned server that cannot win never inflates its term.
    PreVote {
        term: u64,
        from: u64,
        to: u64,
        last_log_index: u64,
        last_log_term: u64,
    },
    /// `term` echoes the probed term when granted and is the responder's own
    /// term when rejected, so a candidate behind the times learns the new term.
    PreVoteResp {
        term: u64,
        from: u64,
        to: u64,
        rejected: bool,
    },
    AppendEntries {
        term: u64,
        from: u64,
        to: u64,
        prev_log_index: u64,
        prev_log_term: u64,
        entries: Vec<Entry>,
        commit: u64,
    },
    AppendEntriesResp {
        term: u64,
        from: u64,
        to: u64,
        rejected: bool,
        /// Highest index whose prefix the responder has confirmed to match the leader.
        match_index: u64,
        /// On rejection: hint for fast log backtracking.
        /// - `0`: no hint, decrement `next_index`.
        /// - `> 0`: the leader may set `next_index = conflict_index`.
        conflict_index: u64,
        /// Fast Mode: records this follower holds unresolved. Carried on every
        /// response while any remain, so the leader learns of commands whose
        /// `FastAccept` never reached it and orders them (liveness for the
        /// follower's reads); duplicates are harmless.
        pending_fast: Vec<crate::FastRecord>,
    },
    /// Leader → lagging follower whose `next_index` fell below the leader's
    /// `first_index`: one slice of the snapshot, `[offset, offset + data)`.
    /// The leader sends the next slice only after the follower acknowledges
    /// the previous one with `SnapshotChunkAck`, so at most one chunk is in
    /// flight per follower and neither side buffers more than the snapshot
    /// itself. `meta` travels with every chunk so a restarted leader with a
    /// newer snapshot is detected mid-transfer and the follower starts over.
    SnapshotChunk {
        term: u64,
        from: u64,
        to: u64,
        meta: crate::storage::SnapshotMeta,
        /// Byte offset of `data` within the snapshot.
        offset: u64,
        /// Total snapshot size in bytes; the chunk ending at `total` is the last.
        total: u64,
        data: std::sync::Arc<[u8]>,
    },
    /// Follower → leader: "I hold every byte before `offset` of your
    /// snapshot; send me the slice starting there." Not durability-gated: the
    /// bytes are in memory until the transfer completes, and a crash simply
    /// restarts it from the leader's next heartbeat.
    SnapshotChunkAck {
        term: u64,
        from: u64,
        to: u64,
        offset: u64,
    },
    /// Follower → leader once the whole snapshot is installed durably.
    InstallSnapshotResp {
        term: u64,
        from: u64,
        to: u64,
        /// `commit_index` of the responder after installing (≥ `meta.index`).
        last_index: u64,
    },
    /// Follower → leader: "give me a read index" (Follower ReadIndex). The
    /// leader answers with its anchor — under its lease at once, otherwise
    /// after a fresh quorum acknowledged this term.
    ReadIndex {
        term: u64,
        from: u64,
        to: u64,
        /// Caller-supplied correlation id, echoed in the response.
        request_id: u64,
    },
    ReadIndexResp {
        term: u64,
        from: u64,
        to: u64,
        request_id: u64,
        /// The leader's read index, or `0` when it is not (or no longer) the
        /// leader — the read fails instead of waiting for a leadership that
        /// may not come back.
        index: u64,
    },
    /// Anti-entropy, leader → follower: CRC of every `HASH_CHUNK`-entry chunk
    /// of the leader's log from `first_chunk` on. The follower answers with its
    /// own hashes for the same range so the leader can locate a divergence in
    /// one round trip instead of one per term of backtracking.
    HashProbe {
        term: u64,
        from: u64,
        to: u64,
        first_chunk: u64,
        hashes: Vec<u64>,
    },
    HashProbeResp {
        term: u64,
        from: u64,
        to: u64,
        first_chunk: u64,
        /// The responder's hashes, aligned with `first_chunk`; shorter when its
        /// log ends inside the range.
        hashes: Vec<u64>,
    },
    /// Leader → follower: your log disagrees with mine below what you
    /// acknowledged (chunk `chunk`), i.e. on committed history. Replication
    /// cannot repair a same-term divergence — `AppendEntries` only compares
    /// terms — so the follower stops and an operator restores it. Fail-stop
    /// beats silently serving or, worse, later leading with a corrupt log.
    Halt {
        term: u64,
        from: u64,
        to: u64,
        chunk: u64,
    },
    /// Fast Mode, proposer → every member: "accept these commands into your
    /// fast log". The proposer's term lets a replica that has moved on step
    /// down the proposer; acceptance itself is durable and unconditional.
    /// Every record proposed in one drain cycle travels together: under load
    /// the per-message cost, not the record, dominates.
    FastAccept {
        term: u64,
        from: u64,
        to: u64,
        recs: Vec<crate::FastRecord>,
    },
    /// Fast Mode, acceptor → proposer, once the records are durable: "I hold
    /// them all" (or, with `accepted = false`, none). The proposer counts
    /// these; a majority that includes its leader's accept commits a command.
    FastAcceptResp {
        term: u64,
        from: u64,
        to: u64,
        ids: Vec<crate::CommandId>,
        accepted: bool,
    },
    /// Leader transfer, leader → followers. Phase 1 goes to every voter but
    /// `target`: "I am handing leadership to `target`; for one election
    /// timeout grant its pre-vote although you hear from me". Phase 2, once
    /// `target` has acknowledged the whole log, goes to everyone including
    /// `target`, which campaigns at once. Followers learn the window from the
    /// leader itself, so a target acting alone can never force an election.
    TransferLeader {
        term: u64,
        from: u64,
        to: u64,
        target: u64,
    },
    /// Cross-node range-migration forward (§50.8): the source group's leader
    /// sends a `Forwarded` payload to the node leading the target group, which
    /// proposes them locally and acknowledges. Not a Raft RPC — `term` is 0 and
    /// the node never `step`s it; the runtime intercepts it. `payloads` is a
    /// batch of opaque forwards (the state machine's encoded ops), applied as
    /// one log batch on the target — one round trip per batch, not per op
    /// (§50.15). Carries a correlation id echoed in the ack. Wire version 7+.
    MigrationForward {
        term: u64,
        from: u64,
        to: u64,
        source_group: u64,
        target_group: u64,
        request_id: u64,
        payloads: Vec<Vec<u8>>,
    },
    /// Ack for [`Message::MigrationForward`]: `code` 0 = applied (`last_index`
    /// valid), 1 = not leader (`leader_hint` routes the retry), 2 = overloaded,
    /// 3 = other failure. The source's forwarder deduplicates retries by the
    /// target's high-water mark, so an ack lost in flight is safe to retry.
    MigrationForwardAck {
        term: u64,
        from: u64,
        to: u64,
        request_id: u64,
        code: u8,
        last_index: u64,
        leader_hint: u64,
    },
    /// Cross-node migration read (§50.9): the executor reads a remote group's
    /// state machine linearizably. `kind` selects the fixed read shape — 0 the
    /// whole meta table (snapshot bytes), 1 a KV range `[start, end)`, 2 a KV
    /// per-source forwarded high-water (`arg`). The leader runs it on its apply
    /// thread and returns the serialized result in [`Message::MigrationReadAck`].
    /// Not a Raft RPC; the runtime intercepts it. Wire version 7+.
    MigrationRead {
        term: u64,
        from: u64,
        to: u64,
        target_group: u64,
        request_id: u64,
        kind: u8,
        start: String,
        end: String,
        arg: u64,
    },
    /// Ack for [`Message::MigrationRead`]: `code` 0 = ok (`payload` is the
    /// serialized result), 1 = not leader (`leader_hint`), 2 = overloaded,
    /// 3 = other failure.
    MigrationReadAck {
        term: u64,
        from: u64,
        to: u64,
        request_id: u64,
        code: u8,
        payload: Vec<u8>,
        leader_hint: u64,
    },
}

impl Message {
    pub fn term(&self) -> u64 {
        match self {
            Message::RequestVote { term, .. }
            | Message::RequestVoteResp { term, .. }
            | Message::PreVote { term, .. }
            | Message::PreVoteResp { term, .. }
            | Message::AppendEntries { term, .. }
            | Message::AppendEntriesResp { term, .. }
            | Message::SnapshotChunk { term, .. }
            | Message::SnapshotChunkAck { term, .. }
            | Message::InstallSnapshotResp { term, .. }
            | Message::ReadIndex { term, .. }
            | Message::ReadIndexResp { term, .. }
            | Message::HashProbe { term, .. }
            | Message::HashProbeResp { term, .. }
            | Message::Halt { term, .. }
            | Message::FastAccept { term, .. }
            | Message::FastAcceptResp { term, .. }
            | Message::TransferLeader { term, .. }
            | Message::MigrationForward { term, .. }
            | Message::MigrationForwardAck { term, .. }
            | Message::MigrationRead { term, .. }
            | Message::MigrationReadAck { term, .. } => *term,
        }
    }

    pub fn from(&self) -> u64 {
        match self {
            Message::RequestVote { from, .. }
            | Message::RequestVoteResp { from, .. }
            | Message::PreVote { from, .. }
            | Message::PreVoteResp { from, .. }
            | Message::AppendEntries { from, .. }
            | Message::AppendEntriesResp { from, .. }
            | Message::SnapshotChunk { from, .. }
            | Message::SnapshotChunkAck { from, .. }
            | Message::InstallSnapshotResp { from, .. }
            | Message::ReadIndex { from, .. }
            | Message::ReadIndexResp { from, .. }
            | Message::HashProbe { from, .. }
            | Message::HashProbeResp { from, .. }
            | Message::Halt { from, .. }
            | Message::FastAccept { from, .. }
            | Message::FastAcceptResp { from, .. }
            | Message::TransferLeader { from, .. }
            | Message::MigrationForward { from, .. }
            | Message::MigrationForwardAck { from, .. }
            | Message::MigrationRead { from, .. }
            | Message::MigrationReadAck { from, .. } => *from,
        }
    }

    pub fn to(&self) -> u64 {
        match self {
            Message::RequestVote { to, .. }
            | Message::RequestVoteResp { to, .. }
            | Message::PreVote { to, .. }
            | Message::PreVoteResp { to, .. }
            | Message::AppendEntries { to, .. }
            | Message::AppendEntriesResp { to, .. }
            | Message::SnapshotChunk { to, .. }
            | Message::SnapshotChunkAck { to, .. }
            | Message::InstallSnapshotResp { to, .. }
            | Message::ReadIndex { to, .. }
            | Message::ReadIndexResp { to, .. }
            | Message::HashProbe { to, .. }
            | Message::HashProbeResp { to, .. }
            | Message::Halt { to, .. }
            | Message::FastAccept { to, .. }
            | Message::FastAcceptResp { to, .. }
            | Message::TransferLeader { to, .. }
            | Message::MigrationForward { to, .. }
            | Message::MigrationForwardAck { to, .. }
            | Message::MigrationRead { to, .. }
            | Message::MigrationReadAck { to, .. } => *to,
        }
    }

    /// Whether this message must not leave the node before the write it depends
    /// on is durable. Votes and follower responses commit durable state; a
    /// leader's replication traffic only carries buffered data, so it can be
    /// pipelined ahead of the leader's own fsync. Read-index and anti-entropy
    /// traffic depends on nothing written locally and is never gated. A fast
    /// accept is gated on the fast-log append it acknowledges.
    pub fn requires_durability(&self) -> bool {
        matches!(
            self,
            Message::RequestVote { .. }
                | Message::RequestVoteResp { .. }
                | Message::AppendEntriesResp { .. }
                | Message::InstallSnapshotResp { .. }
                | Message::FastAcceptResp { .. }
        )
    }

    pub fn kind(&self) -> &'static str {
        match self {
            Message::RequestVote { .. } => "RequestVote",
            Message::RequestVoteResp { .. } => "RequestVoteResp",
            Message::PreVote { .. } => "PreVote",
            Message::PreVoteResp { .. } => "PreVoteResp",
            Message::AppendEntries { .. } => "AppendEntries",
            Message::AppendEntriesResp { .. } => "AppendEntriesResp",
            Message::SnapshotChunk { .. } => "SnapshotChunk",
            Message::SnapshotChunkAck { .. } => "SnapshotChunkAck",
            Message::InstallSnapshotResp { .. } => "InstallSnapshotResp",
            Message::ReadIndex { .. } => "ReadIndex",
            Message::ReadIndexResp { .. } => "ReadIndexResp",
            Message::HashProbe { .. } => "HashProbe",
            Message::HashProbeResp { .. } => "HashProbeResp",
            Message::Halt { .. } => "Halt",
            Message::FastAccept { .. } => "FastAccept",
            Message::FastAcceptResp { .. } => "FastAcceptResp",
            Message::TransferLeader { .. } => "TransferLeader",
            Message::MigrationForward { .. } => "MigrationForward",
            Message::MigrationForwardAck { .. } => "MigrationForwardAck",
            Message::MigrationRead { .. } => "MigrationRead",
            Message::MigrationReadAck { .. } => "MigrationReadAck",
        }
    }
}

impl fmt::Display for Message {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.kind())?;
        match self {
            Message::AppendEntries {
                prev_log_index,
                entries,
                commit,
                ..
            } => write!(
                f,
                "(prev={prev_log_index}, n={}, commit={commit})",
                entries.len()
            ),
            Message::AppendEntriesResp {
                rejected,
                match_index,
                pending_fast,
                ..
            } => {
                write!(f, "(rejected={rejected}, match={match_index})")?;
                if !pending_fast.is_empty() {
                    write!(f, " +{} pending fast", pending_fast.len())?;
                }
                Ok(())
            }
            Message::RequestVoteResp { rejected, .. } | Message::PreVoteResp { rejected, .. } => {
                write!(f, "(rejected={rejected})")
            }
            Message::SnapshotChunk {
                meta,
                offset,
                total,
                data,
                ..
            } => write!(
                f,
                "(index={}, {offset}..{} of {total})",
                meta.index,
                offset + data.len() as u64
            ),
            Message::SnapshotChunkAck { offset, .. } => write!(f, "(through {offset})"),
            Message::InstallSnapshotResp { last_index, .. } => {
                write!(f, "(last_index={last_index})")
            }
            Message::ReadIndex { request_id, .. } | Message::ReadIndexResp { request_id, .. } => {
                write!(f, "(request={request_id})")
            }
            Message::HashProbe {
                first_chunk,
                hashes,
                ..
            }
            | Message::HashProbeResp {
                first_chunk,
                hashes,
                ..
            } => write!(f, "(from chunk {first_chunk}, {} hashes)", hashes.len()),
            Message::Halt { chunk, .. } => write!(f, "(divergent chunk {chunk})"),
            Message::FastAccept { recs, .. } => {
                write!(
                    f,
                    "({} records, {} bytes)",
                    recs.len(),
                    recs.iter().map(|r| r.data.len()).sum::<usize>()
                )
            }
            Message::FastAcceptResp { ids, accepted, .. } => {
                write!(f, "({} ids, accepted={accepted})", ids.len())
            }
            Message::TransferLeader { target, .. } => write!(f, "(to {target})"),
            Message::MigrationForward {
                source_group,
                target_group,
                request_id,
                payloads,
                ..
            } => write!(
                f,
                "(group {source_group}->{target_group}, request={request_id}, {} ops, {} bytes)",
                payloads.len(),
                payloads.iter().map(|p| p.len()).sum::<usize>()
            ),
            Message::MigrationForwardAck {
                request_id,
                code,
                last_index,
                ..
            } => write!(
                f,
                "(request={request_id}, code={code}, last_index={last_index})"
            ),
            Message::MigrationRead {
                target_group,
                request_id,
                kind,
                ..
            } => write!(
                f,
                "(group {target_group}, request={request_id}, kind={kind})"
            ),
            Message::MigrationReadAck {
                request_id,
                code,
                payload,
                ..
            } => write!(
                f,
                "(request={request_id}, code={code}, {} bytes)",
                payload.len()
            ),
            _ => Ok(()),
        }
    }
}

/// A linearizable read whose read index has been applied on this node.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReadState {
    /// Commit index observed when the read was accepted (after quorum confirmation).
    pub index: u64,
    /// Caller-supplied correlation id.
    pub request_id: u64,
}
