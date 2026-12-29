use std::fmt;

pub type Result<T> = std::result::Result<T, Error>;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Error {
    /// The node is not the leader; `leader_hint` is the last known leader (may be stale).
    NotLeader {
        leader_hint: Option<u64>,
    },
    /// The node is not running (crashed / not started).
    NotStarted,
    /// The proposal did not reach quorum within the allotted time.
    ProposalDropped,
    /// The log store returned an error. Treated as unrecoverable: the node halts.
    Storage(String),
    OutOfRange {
        index: u64,
    },
    InvalidConfig(String),
    StateMachine(String),
    /// Malformed bytes on the wire or a protocol version mismatch. The
    /// transport drops the offending connection.
    Protocol(String),
    /// The node is healthy but shedding load: the apply backlog exceeds the
    /// configured bound. Clients retry, ideally after a short back-off.
    Overloaded,
    /// The leader still has an uncommitted membership change (or is inside a
    /// joint configuration); only one change may be in flight at a time.
    ConfChangePending,
    /// A snapshot's bytes do not match the checksum recorded with it: the file
    /// or the transfer is corrupt. A follower refuses to install it; a node
    /// that finds its own snapshot corrupt halts instead of applying it.
    ChecksumMismatch,
    /// An internal invariant broke (see the invariant table in the design
    /// document). The replica stops rather than keep serving a state that may
    /// be wrong; the message names the invariant and the offending values.
    Invariant(String),
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::NotLeader { leader_hint } => {
                write!(f, "not the leader (leader hint: {leader_hint:?})")
            }
            Error::NotStarted => write!(f, "node is not running"),
            Error::ProposalDropped => write!(f, "proposal did not commit in time"),
            Error::Storage(s) => write!(f, "log store error: {s}"),
            Error::OutOfRange { index } => write!(f, "log index {index} out of range"),
            Error::InvalidConfig(s) => write!(f, "invalid config: {s}"),
            Error::StateMachine(s) => write!(f, "state machine error: {s}"),
            Error::Protocol(s) => write!(f, "wire protocol error: {s}"),
            Error::Overloaded => write!(f, "apply backlog exceeds limit"),
            Error::ConfChangePending => {
                write!(f, "a membership change is already in progress")
            }
            Error::ChecksumMismatch => {
                write!(f, "snapshot checksum mismatch: the snapshot is corrupt")
            }
            Error::Invariant(s) => write!(f, "invariant violated: {s}"),
        }
    }
}

impl std::error::Error for Error {}

impl From<std::io::Error> for Error {
    fn from(e: std::io::Error) -> Self {
        Error::Storage(e.to_string())
    }
}
