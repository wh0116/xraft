//! Node metrics: lock-free counters plus log-scale latency histograms.
//!
//! Deliberately tiny: counters are `AtomicU64`, latencies land in power-of-two
//! microsecond buckets, and `snapshot()` folds them into a plain struct. No
//! dependencies, no locks on the hot path, good enough to see where time goes.
#![forbid(unsafe_code)]

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

/// Power-of-two microsecond buckets: bucket `i` covers `[2^i, 2^(i+1))`.
/// 40 buckets reach ~1e12 µs, far beyond any operation.
const BUCKETS: usize = 40;

/// Message kinds counted in `Metrics::outbound_by_kind`, in `Message::kind()`
/// order (every variant has exactly one kind).
pub const KINDS: [&str; 17] = [
    "RequestVote",
    "RequestVoteResp",
    "PreVote",
    "PreVoteResp",
    "AppendEntries",
    "AppendEntriesResp",
    "SnapshotChunk",
    "SnapshotChunkAck",
    "InstallSnapshotResp",
    "ReadIndex",
    "ReadIndexResp",
    "HashProbe",
    "HashProbeResp",
    "Halt",
    "FastAccept",
    "FastAcceptResp",
    "TransferLeader",
];

pub fn kind_index(kind: &str) -> usize {
    KINDS
        .iter()
        .position(|k| *k == kind)
        .unwrap_or(KINDS.len() - 1)
}

#[derive(Debug)]
pub struct Histogram {
    count: AtomicU64,
    sum_us: AtomicU64,
    max_us: AtomicU64,
    buckets: [AtomicU64; BUCKETS],
}

impl Default for Histogram {
    fn default() -> Self {
        Histogram {
            count: AtomicU64::new(0),
            sum_us: AtomicU64::new(0),
            max_us: AtomicU64::new(0),
            buckets: std::array::from_fn(|_| AtomicU64::new(0)),
        }
    }
}

impl Histogram {
    pub fn record(&self, d: Duration) {
        let us = d.as_micros() as u64;
        self.count.fetch_add(1, Ordering::Relaxed);
        self.sum_us.fetch_add(us, Ordering::Relaxed);
        self.max_us.fetch_max(us, Ordering::Relaxed);
        let b = if us == 0 {
            0
        } else {
            (64 - us.leading_zeros()) as usize
        }
        .min(BUCKETS - 1);
        self.buckets[b].fetch_add(1, Ordering::Relaxed);
    }

    pub fn snapshot(&self) -> HistogramSnapshot {
        let count = self.count.load(Ordering::Relaxed);
        let buckets: Vec<u64> = self
            .buckets
            .iter()
            .map(|b| b.load(Ordering::Relaxed))
            .collect();
        let sum = self.sum_us.load(Ordering::Relaxed);
        let max = self.max_us.load(Ordering::Relaxed);
        let pct = |p: f64| -> u64 {
            if count == 0 {
                return 0;
            }
            let target = (count as f64 * p).ceil() as u64;
            let mut seen = 0u64;
            for (i, c) in buckets.iter().enumerate() {
                seen += c;
                if seen >= target {
                    // Upper edge of the bucket is the honest estimate.
                    return if i == 0 { 1 } else { 1u64 << i };
                }
            }
            max
        };
        HistogramSnapshot {
            count,
            avg_us: sum.checked_div(count).unwrap_or(0),
            p50_us: pct(0.50),
            p99_us: pct(0.99),
            max_us: max,
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct HistogramSnapshot {
    pub count: u64,
    pub avg_us: u64,
    pub p50_us: u64,
    pub p99_us: u64,
    pub max_us: u64,
}

#[derive(Debug, Default)]
pub struct Metrics {
    pub proposals: AtomicU64,
    pub proposal_committed: AtomicU64,
    pub proposal_dropped: AtomicU64,
    pub proposal_overloaded: AtomicU64,
    pub reads: AtomicU64,
    /// Linearizable reads that failed because leadership changed under them.
    pub read_failed: AtomicU64,
    /// Bounded-stale reads requested (`NodeHandle::read_stale`).
    pub reads_stale: AtomicU64,
    /// Stale reads served from the follower's own state under its lease.
    pub stale_local: AtomicU64,
    /// Anchoring steps that placed linearizable reads; every read drained in
    /// one cycle shares a step, so `reads - reads_stale` over this is the
    /// batching ratio.
    pub read_batches: AtomicU64,
    pub ticks: AtomicU64,
    pub fsyncs: AtomicU64,
    pub fsync_ops: AtomicU64,
    pub apply_batches: AtomicU64,
    pub apply_ops: AtomicU64,
    pub inbound: AtomicU64,
    /// Inbound `AppendEntriesResp` with `rejected = true`.
    pub inbound_rejected: AtomicU64,
    /// Log entries carried by outbound `AppendEntries`.
    pub outbound_entries: AtomicU64,
    pub outbound: AtomicU64,
    pub outbound_dropped: AtomicU64,
    /// Outbound messages per `Message::kind()`, in the order of `KINDS`.
    pub outbound_by_kind: [AtomicU64; KINDS.len()],
    pub snapshots: AtomicU64,
    /// Membership changes proposed on this node while it was leader.
    pub conf_changes: AtomicU64,
    /// Membership changes that ran to completion (configuration committed).
    pub conf_changes_committed: AtomicU64,
    /// Log batches the leader appended for client proposals; compare with
    /// `order_parts` to see how many submissions each batch carried.
    pub order_batches: AtomicU64,
    /// Client proposal submissions (each may itself carry several commands)
    /// that were ordered into `order_batches`.
    pub order_parts: AtomicU64,
    /// Committed-prefix divergences found by anti-entropy (mirror of the
    /// raft node's counter). Zero is the only healthy value.
    pub entropy_divergences: AtomicU64,
    /// Election rounds this node started (pre-vote, or campaign without one).
    pub elections_started: AtomicU64,
    /// Times this node became leader.
    pub leadership_gained: AtomicU64,
    /// Times this node stopped being leader (deposed, transferred, removed).
    pub leadership_lost: AtomicU64,
    /// Fast Mode: commands submitted through `propose_fast`.
    pub fast_proposals: AtomicU64,
    /// Fast Mode: commands that reached their fast quorum.
    pub fast_committed: AtomicU64,
    /// Fast Mode: proposals the host gave up on before their quorum formed.
    pub fast_dropped: AtomicU64,
    /// Fast Mode: ordering entries the applier skipped as already executed.
    pub fast_duplicates: AtomicU64,
    /// Session commands the applier skipped as already executed: a client
    /// retry that reached the log twice. The command ran once.
    pub session_duplicates: AtomicU64,
    /// Session retries answered without touching the log: joined to the
    /// in-flight submission, or answered from the applied mirror.
    pub session_shortcuts: AtomicU64,
    pub propose_latency: Histogram,
    pub read_latency: Histogram,
}

impl Metrics {
    #[inline]
    pub fn count_outbound(&self, kind: &str) {
        self.outbound_by_kind[kind_index(kind)].fetch_add(1, Ordering::Relaxed);
    }
}

/// A plain copy of every counter at one instant.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct MetricsSnapshot {
    pub proposals: u64,
    pub proposal_committed: u64,
    pub proposal_dropped: u64,
    pub proposal_overloaded: u64,
    pub reads: u64,
    pub read_failed: u64,
    pub reads_stale: u64,
    pub stale_local: u64,
    pub read_batches: u64,
    pub ticks: u64,
    pub fsyncs: u64,
    pub fsync_ops: u64,
    pub apply_batches: u64,
    pub apply_ops: u64,
    pub inbound: u64,
    pub inbound_rejected: u64,
    pub outbound_entries: u64,
    pub outbound: u64,
    pub outbound_dropped: u64,
    pub outbound_by_kind: Vec<(&'static str, u64)>,
    pub snapshots: u64,
    pub conf_changes: u64,
    pub conf_changes_committed: u64,
    pub order_batches: u64,
    pub order_parts: u64,
    pub entropy_divergences: u64,
    pub elections_started: u64,
    pub leadership_gained: u64,
    pub leadership_lost: u64,
    pub fast_proposals: u64,
    pub fast_committed: u64,
    pub fast_dropped: u64,
    pub fast_duplicates: u64,
    pub session_duplicates: u64,
    pub session_shortcuts: u64,
    pub propose_latency: HistogramSnapshot,
    pub read_latency: HistogramSnapshot,
}

impl Metrics {
    pub fn snapshot(&self) -> MetricsSnapshot {
        macro_rules! c {
            ($f:ident) => {
                self.$f.load(Ordering::Relaxed)
            };
        }
        MetricsSnapshot {
            proposals: c!(proposals),
            proposal_committed: c!(proposal_committed),
            proposal_dropped: c!(proposal_dropped),
            proposal_overloaded: c!(proposal_overloaded),
            reads: c!(reads),
            read_failed: c!(read_failed),
            reads_stale: c!(reads_stale),
            stale_local: c!(stale_local),
            read_batches: c!(read_batches),
            ticks: c!(ticks),
            fsyncs: c!(fsyncs),
            fsync_ops: c!(fsync_ops),
            apply_batches: c!(apply_batches),
            apply_ops: c!(apply_ops),
            inbound: c!(inbound),
            inbound_rejected: c!(inbound_rejected),
            outbound_entries: c!(outbound_entries),
            outbound: c!(outbound),
            outbound_dropped: c!(outbound_dropped),
            outbound_by_kind: KINDS
                .iter()
                .enumerate()
                .map(|(i, k)| (*k, self.outbound_by_kind[i].load(Ordering::Relaxed)))
                .collect(),
            snapshots: c!(snapshots),
            conf_changes: c!(conf_changes),
            conf_changes_committed: c!(conf_changes_committed),
            order_batches: c!(order_batches),
            order_parts: c!(order_parts),
            entropy_divergences: c!(entropy_divergences),
            elections_started: c!(elections_started),
            leadership_gained: c!(leadership_gained),
            leadership_lost: c!(leadership_lost),
            fast_proposals: c!(fast_proposals),
            fast_committed: c!(fast_committed),
            fast_dropped: c!(fast_dropped),
            fast_duplicates: c!(fast_duplicates),
            session_duplicates: c!(session_duplicates),
            session_shortcuts: c!(session_shortcuts),
            propose_latency: self.propose_latency.snapshot(),
            read_latency: self.read_latency.snapshot(),
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub struct Stopwatch(Instant);

impl Stopwatch {
    pub fn start() -> Self {
        Stopwatch(Instant::now())
    }
    pub fn elapsed(&self) -> Duration {
        self.0.elapsed()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn histogram_percentiles_are_monotone() {
        let h = Histogram::default();
        for i in 0..1000u64 {
            h.record(Duration::from_micros(i));
        }
        let s = h.snapshot();
        assert_eq!(s.count, 1000);
        assert!(s.p50_us >= 500 && s.p50_us <= 512, "{s:?}");
        assert!(s.p99_us >= 990 && s.p99_us <= 1024, "{s:?}");
        assert!(s.max_us >= 990);
        assert!(s.avg_us <= s.p99_us);
    }
}
