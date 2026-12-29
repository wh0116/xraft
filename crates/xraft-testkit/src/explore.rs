//! Systematic schedule exploration.
//!
//! The seeded simulator picks one interleaving per run. Safety violations need
//! a *specific* interleaving, which is exactly what random choice is worst at
//! finding. This module enumerates interleavings instead: at every tick it
//! chooses which message flows to hold back and whether the host fsyncs, and it
//! explores the resulting tree with a state fingerprint so equivalent states
//! are visited once.
//!
//! Three things keep the tree finite:
//!
//! * **Message equivalence classes.** Messages with the same `(from, to, kind)`
//!   are interchangeable for the protocol, so a choice holds back a whole class
//!   rather than picking among identical messages.
//! * **A depth bound.** The scenario is a fixed script of client operations and
//!   faults; only the interleaving between them is explored.
//! * **A state budget.** Exploration stops after `max_states` distinct states.
//!
//! A violation is reported as the *minimal schedule* that produces it: the
//! decision sequence is replayed to confirm, then decisions are reverted to the
//! default one at a time for as long as the violation survives. That is a
//! reproducible artifact, not a seed number.

use std::collections::HashSet;

use crate::{check_linearizable, Sim, SimConfig, TickSched};

/// One step of the scenario. The act happens, then one scheduled tick runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Act {
    /// Nothing but the tick.
    Tick,
    Propose {
        node: u64,
        key: &'static str,
        value: &'static str,
    },
    /// Propose on whoever is leader now; a no-op when there is none.
    ProposeOnLeader {
        key: &'static str,
        value: &'static str,
    },
    /// Fast Mode proposal on any member, under `(client, seq)`.
    ProposeFast {
        node: u64,
        client: u64,
        seq: u64,
        key: &'static str,
        value: &'static str,
    },
    Read {
        node: u64,
        key: &'static str,
    },
    Crash(u64),
    Restart(u64),
    Cut(u64, u64),
    Heal,
    /// Fault injection: rewrite a stored entry's command under the *same* term,
    /// which is the corruption `AppendEntries` cannot see. A replica that
    /// replays it diverges from the committed history. A no-op when the replica
    /// does not hold that index yet.
    Corrupt {
        node: u64,
        index: u64,
        key: &'static str,
        value: &'static str,
    },
}

/// What to explore, and how far.
#[derive(Debug, Clone)]
pub struct Scenario {
    pub sim: SimConfig,
    pub acts: Vec<Act>,
    /// Extra ticks after the script so in-flight work can settle.
    pub tail: usize,
    /// Stop after this many distinct states.
    pub max_states: usize,
}

/// Which in-flight messages a tick delivers, and in what order. `Hold(k)`
/// delivers everything except equivalence class `k` — delaying one flow is the
/// smallest change that reorders the protocol. `Reverse` delivers everything in
/// the opposite queue order, which reorders without delaying.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Deliver {
    All,
    Nothing,
    Reverse,
    Hold(usize),
}

/// One scheduling decision.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Choice {
    pub deliver: Deliver,
    pub sync: bool,
}

impl Default for Choice {
    fn default() -> Self {
        Choice {
            deliver: Deliver::All,
            sync: true,
        }
    }
}

/// A confirmed violation and the smallest schedule that reproduces it.
#[derive(Debug, Clone)]
pub struct Violation {
    pub message: String,
    pub schedule: Vec<Choice>,
}

#[derive(Debug, Clone)]
pub struct Report {
    /// Distinct states visited.
    pub states: usize,
    /// Longest schedule explored.
    pub depth: usize,
    pub violation: Option<Violation>,
}

/// Distinct `(from, to, kind)` classes of the in-flight queue, in first-seen
/// order, with the queue index of each class's first message.
fn classes(sim: &Sim) -> Vec<(u64, u64, &'static str)> {
    let mut out: Vec<(u64, u64, &'static str)> = Vec::new();
    for m in sim.in_flight() {
        let c = (m.from(), m.to(), m.kind());
        if !out.contains(&c) {
            out.push(c);
        }
    }
    out
}

fn sched_for(sim: &Sim, choice: Choice) -> TickSched {
    let cs = classes(sim);
    let deliver = match choice.deliver {
        Deliver::All => (0..sim.in_flight().len()).collect(),
        Deliver::Nothing => Vec::new(),
        Deliver::Reverse => (0..sim.in_flight().len()).rev().collect(),
        Deliver::Hold(k) => {
            let held = cs.get(k).copied();
            sim.in_flight()
                .iter()
                .enumerate()
                .filter(|(_, m)| held != Some((m.from(), m.to(), m.kind())))
                .map(|(i, _)| i)
                .collect()
        }
    };
    TickSched {
        order: Vec::new(),
        deliver,
        sync: choice.sync,
    }
}

fn act_at(sc: &Scenario, depth: usize) -> Act {
    sc.acts.get(depth).copied().unwrap_or(Act::Tick)
}

fn apply_act(sim: &mut Sim, act: Act) {
    match act {
        Act::Tick => {}
        Act::Propose { node, key, value } => {
            let _ = sim.propose_now(node, key, value);
        }
        Act::ProposeOnLeader { key, value } => {
            if let Some(l) = sim.leader() {
                let _ = sim.propose_now(l, key, value);
            }
        }
        Act::ProposeFast {
            node,
            client,
            seq,
            key,
            value,
        } => {
            if let Ok(id) = sim.propose_fast_now(node, client, seq, key, value) {
                sim.track_fast(node, id, key, value);
            }
        }
        Act::Read { node, key } => {
            let _ = sim.read_now(node, key);
        }
        Act::Crash(id) => sim.crash(id),
        Act::Restart(id) => {
            let _ = sim.restart(id);
        }
        Act::Cut(from, to) => sim.cut_link(from, to),
        Act::Heal => sim.heal_links(),
        Act::Corrupt {
            node,
            index,
            key,
            value,
        } => {
            if let Ok(e) = sim.durable_entry(node, index) {
                let bad = xraft_core::Entry::normal(index, e.term, xraft_kv::KvOp::put(key, value));
                let _ = sim.corrupt_entry(node, index, bad);
            }
        }
    }
}

/// Replay a schedule from a fresh simulator. Every choice is explicit and the
/// nodes' own RNGs are seeded, so a replay is bit-for-bit the same run.
pub fn replay(sc: &Scenario, schedule: &[Choice]) -> Sim {
    let mut sim = Sim::new(sc.sim.clone());
    for (depth, choice) in schedule.iter().enumerate() {
        apply_act(&mut sim, act_at(sc, depth));
        let sched = sched_for(&sim, *choice);
        sim.tick_scheduled(&sched);
        sim.harvest();
    }
    sim
}

/// The violation a schedule produces, if any. Public so a reported counterexample
/// can be confirmed independently of the search that found it.
pub fn check_schedule(sc: &Scenario, schedule: &[Choice]) -> Option<String> {
    let sim = replay(sc, schedule);
    if let Err(e) = sim.check_invariants() {
        return Some(e);
    }
    check_linearizable(sim.history()).err()
}

/// Revert decisions to the default for as long as the violation survives.
fn minimize(sc: &Scenario, schedule: &[Choice]) -> Vec<Choice> {
    let mut cur = schedule.to_vec();
    loop {
        let mut changed = false;
        for i in 0..cur.len() {
            if cur[i] == Choice::default() {
                continue;
            }
            let mut trial = cur.clone();
            trial[i] = Choice::default();
            if check_schedule(sc, &trial).is_some() {
                cur = trial;
                changed = true;
            }
        }
        if !changed {
            return cur;
        }
    }
}

/// Explore the scenario's interleavings depth-first, visiting each distinct
/// state once. Depth-first reaches deep schedules quickly, which is where
/// ordering violations live; the fingerprint keeps the branching factor from
/// turning into a combinatorial explosion.
pub fn explore(sc: &Scenario) -> Report {
    let depth = sc.acts.len() + sc.tail;
    // Keyed by depth as well as content: the script is indexed by depth, so two
    // states reached at different depths are not interchangeable even when the
    // cluster looks identical.
    let mut seen: HashSet<(usize, u64, u64)> = HashSet::new();
    let mut stack: Vec<Vec<Choice>> = vec![Vec::new()];
    let mut states = 0usize;
    let mut deepest = 0usize;

    while let Some(schedule) = stack.pop() {
        if states >= sc.max_states {
            break;
        }
        let sim = replay(sc, &schedule);
        deepest = deepest.max(schedule.len());
        let fp = sim.fingerprint();
        if !seen.insert((schedule.len(), fp.0, fp.1)) {
            continue;
        }
        states += 1;

        if let Err(e) = sim.check_invariants() {
            let minimal = minimize(sc, &schedule);
            return Report {
                states,
                depth: deepest,
                violation: Some(Violation {
                    message: e,
                    schedule: minimal,
                }),
            };
        }
        if let Err(e) = check_linearizable(sim.history()) {
            let minimal = minimize(sc, &schedule);
            return Report {
                states,
                depth: deepest,
                violation: Some(Violation {
                    message: e,
                    schedule: minimal,
                }),
            };
        }

        if schedule.len() >= depth {
            continue;
        }
        let n_classes = classes(&sim).len();
        let mut options = vec![Deliver::All, Deliver::Nothing, Deliver::Reverse];
        options.extend((0..n_classes).map(Deliver::Hold));
        // Pushed in reverse so the default schedule is explored first.
        for deliver in options.into_iter().rev() {
            for sync in [false, true] {
                let mut next = schedule.clone();
                next.push(Choice { deliver, sync });
                stack.push(next);
            }
        }
    }

    Report {
        states,
        depth: deepest,
        violation: None,
    }
}
