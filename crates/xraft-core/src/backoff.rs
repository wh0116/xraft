//! Exponential backoff with equal jitter — the shared retry discipline (§37).
//!
//! Step 18's redirect storm proved that a missing retry discipline is an
//! availability failure, and that the failure came from *inconsistency*: the
//! in-process client backed off while the cross-process driver did not. This
//! type is the single implementation every retry point reuses, so the discipline
//! cannot drift between layers again.
//!
//! ```text
//! wait(attempt) = min(cap, base × 2^attempt) × jitter,  jitter ∈ [0.5, 1.0]
//! ```
//!
//! Equal jitter keeps a deterministic lower half (so p50 does not collapse toward
//! zero) while de-synchronizing concurrent retriers (so a failure does not become
//! a thundering herd). The jitter is drawn from a seeded [`Rng`], not system
//! entropy, so a retry schedule is reproducible under the deterministic simulator.
//!
//! Only failures that wait on *external convergence* use this (a stale leader
//! view, an unresolved dependency, a merge in flight). Protocol state transitions
//! — a conflict report, a fallback to consensus — must NOT back off: delaying them
//! would tax the fast path's latency for no benefit (§37.1).
#![forbid(unsafe_code)]

use std::time::Duration;

use crate::rng::Rng;

/// The exponent is clamped so `base × 2^attempt` cannot overflow; the cap clamps
/// the result long before this bound matters in practice.
const MAX_EXP: u32 = 20;

#[derive(Debug, Clone)]
pub struct Backoff {
    base: Duration,
    cap: Duration,
    attempt: u32,
    rng: Rng,
}

impl Backoff {
    /// `seed` makes the jitter reproducible; pass a per-session id (e.g. the
    /// client id) so distinct sessions de-synchronize while each stays replayable.
    pub fn new(base: Duration, cap: Duration, seed: u64) -> Self {
        Backoff {
            base,
            cap: cap.max(base),
            attempt: 0,
            rng: Rng::new(seed),
        }
    }

    /// The next wait, advancing the attempt counter. Bounded by `cap`; the caller
    /// further clamps it to the remaining deadline (`wait.min(left)`).
    pub fn next_wait(&mut self) -> Duration {
        let factor = 1u32 << self.attempt.min(MAX_EXP);
        let exp = self.base.saturating_mul(factor).min(self.cap);
        // Equal jitter: half deterministic, half random in [0.5, 1.0).
        let jitter = 0.5 + 0.5 * self.rng.next_f64();
        self.attempt = self.attempt.saturating_add(1);
        exp.mul_f64(jitter)
    }

    /// Start a fresh command's retry budget at the base delay.
    pub fn reset(&mut self) {
        self.attempt = 0;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn grows_then_caps() {
        let mut b = Backoff::new(Duration::from_millis(2), Duration::from_millis(500), 1);
        // Upper envelope (jitter < 1) doubles until the cap binds.
        let mut prev = Duration::ZERO;
        for _ in 0..12 {
            let w = b.next_wait();
            assert!(w <= Duration::from_millis(500), "cap respected: {w:?}");
            assert!(w >= prev / 2, "never shrinks below half the prior: {w:?}");
            prev = w;
        }
    }

    #[test]
    fn jitter_stays_in_equal_band() {
        let base = Duration::from_millis(8);
        let mut b = Backoff::new(base, Duration::from_secs(10), 42);
        for _ in 0..200 {
            b.reset();
            let w = b.next_wait();
            // attempt 0: exp == base, jitter in [0.5, 1.0).
            assert!(w >= base / 2 && w < base, "equal jitter band: {w:?}");
        }
    }

    #[test]
    fn same_seed_same_schedule() {
        let mut a = Backoff::new(Duration::from_millis(2), Duration::from_millis(500), 7);
        let mut b = Backoff::new(Duration::from_millis(2), Duration::from_millis(500), 7);
        for _ in 0..50 {
            assert_eq!(a.next_wait(), b.next_wait());
        }
    }

    #[test]
    fn distinct_seeds_desynchronize() {
        let mut a = Backoff::new(Duration::from_millis(2), Duration::from_millis(500), 1);
        let mut b = Backoff::new(Duration::from_millis(2), Duration::from_millis(500), 2);
        let differs = (0..20).any(|_| a.next_wait() != b.next_wait());
        assert!(differs, "different sessions must not retry in lockstep");
    }

    #[test]
    fn large_attempt_does_not_overflow() {
        let mut b = Backoff::new(Duration::from_millis(2), Duration::from_millis(500), 3);
        for _ in 0..1000 {
            let w = b.next_wait();
            assert!(w <= Duration::from_millis(500));
        }
    }

    #[test]
    fn reset_returns_to_base_band() {
        let mut b = Backoff::new(Duration::from_millis(2), Duration::from_millis(500), 9);
        for _ in 0..10 {
            b.next_wait();
        }
        b.reset();
        let w = b.next_wait();
        assert!(w < Duration::from_millis(2), "back to base band: {w:?}");
    }
}
