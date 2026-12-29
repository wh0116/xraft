use xraft_core::{ConfChange, Error, LogStore, Role, StateMachine};
use xraft_testkit::{check_linearizable, OpRecord, Sim, SimConfig};

fn cfg(n: u64, seed: u64) -> SimConfig {
    SimConfig {
        ids: (1..=n).collect(),
        election_tick: 10,
        heartbeat_tick: 2,
        seed,
        pre_vote: true,
        check_quorum: true,
        lease_read: true,
        follower_lease_read: true,
        entropy_audit: true,
        snapshot_chunk_bytes: 1024 * 1024,
        snapshot_window: 4,
        fast_mode: false,
    }
}

/// Wait until a leader exists *and* its no-op entry has committed on every
/// live node, so later `propose` calls have a stable leader with a commit point.
fn elect_stable_leader(sim: &mut Sim) -> u64 {
    let leader = sim.wait_for_leader(300).expect("a leader must be elected");
    sim.run_until(|s| s.applied(leader) >= 1, 300);
    assert!(sim.applied(leader) >= 1, "leader no-op must commit");
    leader
}

#[test]
fn elects_exactly_one_leader() {
    let mut sim = Sim::new(cfg(3, 1));
    let leader = elect_stable_leader(&mut sim);
    sim.run_ticks(30);
    assert_eq!(sim.leaders(), vec![leader]);
    sim.check_invariants().unwrap();
}

#[test]
fn replicates_and_applies_on_all_nodes() {
    let mut sim = Sim::new(cfg(3, 2));
    let leader = elect_stable_leader(&mut sim);
    for i in 0..10 {
        let idx = sim
            .propose(leader, &format!("k{i}"), &format!("v{i}"))
            .unwrap();
        assert_eq!(idx, i + 2, "no-op occupies index 1");
    }
    // `propose` returns once the leader applied; followers converge a few ticks later.
    assert!(sim.run_until(|s| s.all_applied_at_least(11), 300));
    // Election plus ten proposals must not turn into a message storm: a
    // replication bug that re-sends on every acknowledgment inflates this by
    // orders of magnitude while the cluster still converges.
    assert!(
        sim.messages_delivered() < 250,
        "message storm: {} delivered for 10 proposals",
        sim.messages_delivered()
    );
    for id in 1..=3 {
        let kv = sim.kv(id);
        assert_eq!(kv.get("k5").as_deref(), Some("v5"));
        assert_eq!(kv.len(), 10);
    }
    sim.check_invariants().unwrap();
    check_linearizable(sim.history()).unwrap();
}

#[test]
fn follower_restart_catches_up() {
    let mut sim = Sim::new(cfg(3, 3));
    let leader = elect_stable_leader(&mut sim);
    let follower = if leader == 1 { 2 } else { 1 };

    sim.crash(follower);
    for i in 0..5 {
        sim.propose(leader, &format!("k{i}"), "x").unwrap();
    }
    assert_eq!(sim.applied(follower), 0, "crashed node does not apply");

    sim.restart(follower).unwrap();
    assert!(sim.run_until(|s| s.applied(follower) >= 6, 300));
    assert_eq!(
        sim.kv(follower).len(),
        5,
        "re-applied committed entries after restart"
    );
    sim.check_invariants().unwrap();
}

#[test]
fn leader_crash_elects_new_leader_and_preserves_committed_data() {
    let mut sim = Sim::new(cfg(3, 4));
    let leader = elect_stable_leader(&mut sim);
    sim.propose(leader, "a", "1").unwrap();

    sim.crash(leader);
    let new_leader = sim.wait_for_leader(400).expect("new leader");
    assert_ne!(new_leader, leader);
    sim.run_until(|s| s.applied(new_leader) >= 3, 300);
    sim.propose(new_leader, "b", "2").unwrap();

    assert_eq!(sim.kv(new_leader).get("a").as_deref(), Some("1"));
    assert_eq!(sim.kv(new_leader).get("b").as_deref(), Some("2"));
    sim.check_invariants().unwrap();
}

#[test]
fn minority_leader_cannot_commit_and_is_overwritten_on_heal() {
    let mut sim = Sim::new(cfg(3, 5));
    let leader = elect_stable_leader(&mut sim);
    let others: Vec<u64> = (1..=3).filter(|i| *i != leader).collect();

    sim.partition(vec![vec![leader], others.clone()]);
    sim.run_ticks(40);

    let before = sim.applied(leader);
    assert!(
        sim.propose(leader, "isolated", "x").is_err(),
        "a minority leader must not acknowledge"
    );
    assert_eq!(sim.applied(leader), before, "minority must not commit");

    let new_leader = sim
        .wait_for_leader(400)
        .expect("majority side elects a leader");
    assert!(others.contains(&new_leader));
    sim.run_until(|s| s.applied(new_leader) >= 2, 300);
    sim.propose(new_leader, "majority", "y").unwrap();

    sim.heal();
    sim.run_ticks(200);
    assert_eq!(sim.kv(leader).get("majority").as_deref(), Some("y"));
    assert_eq!(
        sim.kv(leader).get("isolated"),
        None,
        "uncommitted minority entry discarded"
    );
    assert_eq!(sim.leaders().len(), 1);
    sim.check_invariants().unwrap();
}

#[test]
fn single_node_commits_immediately() {
    let mut sim = Sim::new(cfg(1, 6));
    let leader = elect_stable_leader(&mut sim);
    sim.propose(leader, "k", "v").unwrap();
    assert_eq!(sim.kv(1).get("k").as_deref(), Some("v"));
    assert_eq!(sim.read(leader, "k").unwrap().as_deref(), Some("v"));
    sim.check_invariants().unwrap();
}

#[test]
fn linearizable_reads_see_own_writes_on_every_node() {
    let mut sim = Sim::new(cfg(3, 7));
    let leader = elect_stable_leader(&mut sim);
    for i in 0..5 {
        sim.propose(leader, "k", &format!("v{i}")).unwrap();
        assert_eq!(
            sim.read(leader, "k").unwrap().as_deref(),
            Some(format!("v{i}").as_str())
        );
    }
    check_linearizable(sim.history()).unwrap();
}

#[test]
fn chaos_keeps_safety_and_linearizability() {
    // Raise the sweep with XRAFT_CHAOS_SEEDS=<n> for a longer soak.
    let seeds: u64 = std::env::var("XRAFT_CHAOS_SEEDS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(8);
    for seed in 0..seeds {
        let mut sim = Sim::new(cfg(3, 100 + seed));
        elect_stable_leader(&mut sim);
        let mut rng = xraft_core::Rng::new(seed * 7919 + 1);
        let mut writes = 0usize;

        for step in 0..60u64 {
            match rng.next_u64() % 12 {
                0..=5 => {
                    // A client retries on the current leader when the one it
                    // picked is deposed mid-write (e.g. right after a heal).
                    for _ in 0..3 {
                        let Some(l) = sim.leader() else {
                            sim.wait_for_leader(400);
                            continue;
                        };
                        if sim
                            .propose(l, &format!("k{}", step % 3), &format!("v{step}"))
                            .is_ok()
                        {
                            writes += 1;
                            break;
                        }
                        sim.run_ticks(20);
                    }
                }
                6..=8 => {
                    if let Some(l) = sim.leader() {
                        let _ = sim.read(l, &format!("k{}", step % 3));
                    }
                }
                9 => {
                    // Bring every dead node back first so at most one node is
                    // down at a time and a quorum can always reform.
                    for id in 1..=3 {
                        let _ = sim.restart(id);
                    }
                    if let Some(l) = sim.leader() {
                        sim.crash(l);
                    }
                    sim.wait_for_leader(400);
                }
                10 => {
                    sim.partition(vec![vec![1, 2], vec![3]]);
                    sim.run_ticks(20);
                    sim.heal();
                    sim.wait_for_leader(400);
                }
                _ => {
                    for id in 1..=3 {
                        let _ = sim.restart(id);
                    }
                }
            }
            sim.run_ticks(2);
            sim.check_invariants()
                .unwrap_or_else(|e| panic!("seed {seed} step {step}: {e}"));
        }
        check_linearizable(sim.history()).unwrap_or_else(|e| panic!("seed {seed}: {e}"));
        assert!(
            writes >= 10,
            "seed {seed}: chaos scenario too quiet ({writes} writes)"
        );

        // Every op in the history must be a completed op (sim only records completed ones).
        assert!(sim.history().iter().all(|op| op.end() >= op.start()));
    }
}

#[test]
fn detects_non_linearizable_history() {
    // Read at read_index 1 cannot observe a write committed at index 2.
    let history = vec![
        OpRecord::Write {
            key: "k".into(),
            value: "x".into(),
            index: 2,
            start: 0,
            end: 5,
        },
        OpRecord::Read {
            key: "k".into(),
            value: Some("x".into()),
            read_index: 1,
            start: 1,
            end: 2,
        },
    ];
    assert!(check_linearizable(&history).is_err());

    // Writer finished before the reader started, yet reader's index precedes the write.
    let history = vec![
        OpRecord::Write {
            key: "k".into(),
            value: "x".into(),
            index: 3,
            start: 0,
            end: 1,
        },
        OpRecord::Read {
            key: "k".into(),
            value: None,
            read_index: 2,
            start: 5,
            end: 6,
        },
    ];
    assert!(check_linearizable(&history).is_err());
}

#[test]
fn leader_role_visible_through_accessors() {
    let mut sim = Sim::new(cfg(3, 9));
    let leader = elect_stable_leader(&mut sim);
    assert_eq!(sim.role(leader), Some(Role::Leader));
    let follower = (1..=3).find(|i| *i != leader).unwrap();
    assert_eq!(sim.role(follower), Some(Role::Follower));
    assert!(sim.commit_index(leader) >= 1);
}

#[test]
fn five_nodes_tolerate_two_crashes_but_not_three() {
    let mut sim = Sim::new(cfg(5, 11));
    let leader = elect_stable_leader(&mut sim);
    let followers: Vec<u64> = (1..=5).filter(|i| *i != leader).collect();

    // Two followers down: quorum of 3 (leader + 2) still commits.
    sim.crash(followers[0]);
    sim.crash(followers[1]);
    sim.propose(leader, "a", "1").unwrap();
    assert_eq!(sim.kv(leader).get("a").as_deref(), Some("1"));

    // A third follower down leaves the leader with a minority of 2: no commit
    // (and CheckQuorum takes away its leadership shortly after).
    sim.crash(followers[2]);
    sim.run_ticks(30);
    assert!(
        sim.propose(leader, "b", "2").is_err(),
        "a minority leader must not acknowledge"
    );
    assert_eq!(sim.kv(leader).get("b"), None);
    sim.check_invariants().unwrap();
}

#[test]
fn message_loss_slows_but_does_not_block_progress() {
    let mut sim = Sim::new(cfg(3, 12));
    let leader = elect_stable_leader(&mut sim);
    sim.set_drop_rate(0.3);
    for i in 0..8 {
        sim.propose(leader, &format!("k{i}"), &format!("v{i}"))
            .unwrap();
    }
    assert!(sim.run_until(|s| s.all_applied_at_least(9), 1000));
    assert!(sim.history().iter().all(|op| op.end() >= op.start()));
    sim.check_invariants().unwrap();
    check_linearizable(sim.history()).unwrap();
}

/// The core guarantee of the durability model: a write acknowledged to a client
/// is on a majority of *durable* logs, so crashing any single node — including
/// the leader, at any instant, with a wide fsync window — never loses it.
#[test]
fn crash_before_fsync_never_loses_an_acknowledged_write() {
    for seed in 0..6u64 {
        let mut sim = Sim::new(cfg(3, 200 + seed));
        sim.set_fsync_interval(6);
        let mut leader = elect_stable_leader(&mut sim);
        let mut acknowledged = Vec::new();
        for i in 0..12 {
            sim.propose(leader, &format!("k{i}"), &format!("v{i}"))
                .expect("quorum commits even with a wide fsync window");
            acknowledged.push((format!("k{i}"), format!("v{i}")));
            // Kill the leader right after the ack: its own fsync may not have happened.
            if i % 3 == 2 {
                sim.crash(leader);
                sim.restart(leader).unwrap();
                leader = sim.wait_for_leader(400).expect("quorum reforms");
                sim.run_ticks(20);
            }
        }
        sim.set_fsync_interval(1);
        sim.run_until(|s| s.all_applied_at_least(13), 800);
        for id in 1..=3 {
            for (k, v) in &acknowledged {
                assert_eq!(
                    sim.kv(id).get(k).as_deref(),
                    Some(v.as_str()),
                    "seed {seed}: node {id} lost acknowledged write {k}"
                );
            }
        }
        sim.check_invariants().unwrap();
        check_linearizable(sim.history()).unwrap();
    }
}

#[test]
fn without_fsync_nothing_commits_and_crash_discards_buffered_writes() {
    let mut sim = Sim::new(cfg(3, 31));
    let leader = elect_stable_leader(&mut sim);
    assert!(sim.run_until(|s| s.all_applied_at_least(1), 100));
    let durable_before = sim.durable_view(leader).last_index().unwrap();

    // The host stops fsyncing: follower responses stay gated, so the leader can
    // never count a quorum and no write may be acknowledged.
    sim.set_fsync_interval(u64::MAX / 2);
    let applied_before: Vec<u64> = (1..=3).map(|id| sim.applied(id)).collect();
    assert!(matches!(
        sim.propose(leader, "buffered", "x"),
        Err(Error::ProposalDropped)
    ));
    assert!(
        sim.pending_writes(leader) > 0,
        "the write is buffered, not durable"
    );
    assert_eq!(
        sim.durable_view(leader).last_index().unwrap(),
        durable_before,
        "nothing reached stable storage"
    );
    for id in 1..=3 {
        assert_eq!(
            sim.applied(id),
            applied_before[id as usize - 1],
            "no apply without durability"
        );
    }

    sim.crash(leader);
    sim.set_fsync_interval(1);
    sim.restart(leader).unwrap();
    let new_leader = sim
        .wait_for_leader(400)
        .expect("fsync resumes, quorum reforms");
    sim.run_ticks(40);
    // The timed-out write has an *undetermined* fate (at-least-once): followers
    // still held it buffered, and once fsync resumed it could be committed by
    // the next leader. Whatever happened, every replica must agree on it.
    let fates: Vec<Option<String>> = (1..=3).map(|id| sim.kv(id).get("buffered")).collect();
    assert!(
        fates.windows(2).all(|w| w[0] == w[1]),
        "replicas disagree: {fates:?}"
    );
    assert!(sim.all_applied_at_least(durable_before));
    sim.check_invariants().unwrap();
    let _ = new_leader;
}

#[test]
fn snapshot_installs_on_lagged_follower_and_compacts_log() {
    let mut sim = Sim::new(cfg(3, 22));
    let leader = elect_stable_leader(&mut sim);
    let follower = if leader == 1 { 2 } else { 1 };
    sim.crash(follower);

    for i in 0..60 {
        sim.propose(leader, &format!("k{i}"), &format!("v{i}"))
            .unwrap();
    }
    let meta = sim.snapshot(leader).unwrap();
    assert!(meta.index >= 60);
    assert_eq!(
        sim.first_index(leader),
        meta.index + 1,
        "leader log compacted"
    );
    // Drain the pipeline: AppendEntries generated before the snapshot are still
    // valid, but they would let the follower catch up without exercising the
    // snapshot path. The follower is down, so they are dropped.
    sim.run_ticks(6);

    sim.restart(follower).unwrap();
    assert!(
        sim.run_until(|s| s.first_index(follower) == meta.index + 1, 400),
        "follower must receive the leader's snapshot"
    );
    let target = sim.applied(leader);
    assert!(sim.run_until(|s| s.applied(follower) >= target, 300));
    let kv = sim.kv(follower);
    assert_eq!(kv.len(), 60);
    assert_eq!(kv.get("k0").as_deref(), Some("v0"));
    assert_eq!(kv.get("k59").as_deref(), Some("v59"));
    sim.check_invariants().unwrap();
}

#[test]
fn snapshot_survives_restart_and_reads_stay_linearizable() {
    let mut sim = Sim::new(cfg(3, 23));
    let leader = elect_stable_leader(&mut sim);
    for i in 0..20 {
        sim.propose(leader, &format!("k{i}"), &format!("v{i}"))
            .unwrap();
    }
    let meta = sim.snapshot(leader).unwrap();
    sim.run_ticks(5);
    assert_eq!(sim.read(leader, "k7").unwrap().as_deref(), Some("v7"));

    sim.crash(leader);
    sim.restart(leader).unwrap();
    assert_eq!(
        sim.first_index(leader),
        meta.index + 1,
        "snapshot is durable"
    );
    let leader = sim.wait_for_leader(400).unwrap();
    sim.run_ticks(20);
    assert_eq!(
        sim.read(leader, "k7").unwrap().as_deref(),
        Some("v7"),
        "state restored from snapshot"
    );
    for i in 20..25 {
        sim.propose(leader, &format!("k{i}"), &format!("v{i}"))
            .unwrap();
    }
    sim.run_until(|s| s.all_applied_at_least(27), 400);
    for id in 1..=3 {
        assert_eq!(sim.kv(id).get("k24").as_deref(), Some("v24"));
    }
    sim.check_invariants().unwrap();
    check_linearizable(sim.history()).unwrap();
}

/// A lagging follower rebuilt from a 64-byte-chunked snapshot under 20% message
/// loss: the stop-and-wait transfer rides the heartbeat retransmission path and
/// still converges, byte-exact.
#[test]
fn snapshot_streams_in_chunks_and_survives_message_loss() {
    let mut c = cfg(3, 24);
    c.snapshot_chunk_bytes = 64;
    c.snapshot_window = 1;
    let mut sim = Sim::new(c);
    let leader = elect_stable_leader(&mut sim);
    let follower = if leader == 1 { 2 } else { 1 };
    sim.crash(follower);
    for i in 0..60 {
        sim.propose(leader, &format!("k{i}"), &format!("v{i}"))
            .unwrap();
    }
    let meta = sim.snapshot(leader).unwrap();
    sim.run_ticks(6);
    sim.restart(follower).unwrap();
    // Chunks already sent to the dead process were dropped; the count below
    // is measured from here so loss is the only extra cost.
    let (before, _) = sim.snapshot_chunks(leader).unwrap();
    sim.set_drop_rate(0.2);
    assert!(
        sim.run_until(|s| s.first_index(follower) == meta.index + 1, 3000),
        "chunked transfer must converge under loss"
    );
    sim.set_drop_rate(0.0);
    let target = sim.applied(leader);
    assert!(sim.run_until(|s| s.applied(follower) >= target, 600));
    let (sent, _) = sim.snapshot_chunks(leader).unwrap();
    let sent = sent - before;
    let snapshot_bytes = sim.kv(leader).snapshot().len() as u64;
    let ideal = snapshot_bytes.div_ceil(64);
    assert!(sent >= ideal, "{sent} chunks sent for {ideal} ideal");
    assert!(
        sent <= ideal * 4,
        "loss costs retransmissions, not a storm: {sent} for {ideal}"
    );
    let follower_rx = sim.snapshot_chunks(follower).unwrap().1;
    assert!(
        follower_rx >= ideal && follower_rx <= sent,
        "{follower_rx} received of {sent} sent"
    );
    let kv = sim.kv(follower);
    assert_eq!(kv.len(), 60);
    assert_eq!(kv.get("k59").as_deref(), Some("v59"));
    sim.check_invariants().unwrap();
}

/// Crashing the follower in the middle of a chunked transfer loses the pieces
/// it had buffered; after the restart the leader resumes from what the new
/// process acknowledges (nothing) and the snapshot still lands intact.
#[test]
fn snapshot_transfer_survives_a_follower_crash_mid_transfer() {
    let mut c = cfg(3, 25);
    c.snapshot_chunk_bytes = 64;
    c.snapshot_window = 1;
    let mut sim = Sim::new(c);
    let leader = elect_stable_leader(&mut sim);
    let follower = if leader == 1 { 2 } else { 1 };
    sim.crash(follower);
    for i in 0..60 {
        sim.propose(leader, &format!("k{i}"), &format!("v{i}"))
            .unwrap();
    }
    let meta = sim.snapshot(leader).unwrap();
    sim.run_ticks(6);
    sim.restart(follower).unwrap();
    // Part-way through: the follower has acknowledged some chunks but not all.
    assert!(sim.run_until(
        |s| s.snapshot_chunks(follower).map(|(_, rx)| rx) == Some(10),
        400
    ));
    assert!(
        sim.first_index(follower) == 1,
        "nothing installed until the last chunk"
    );
    sim.crash(follower);
    sim.restart(follower).unwrap();
    assert_eq!(sim.snapshot_chunks(follower).unwrap(), (0, 0));
    assert!(sim.run_until(|s| s.first_index(follower) == meta.index + 1, 1500));
    let target = sim.applied(leader);
    assert!(sim.run_until(|s| s.applied(follower) >= target, 600));
    assert_eq!(sim.kv(follower).len(), 60);
    let kv = sim.kv(follower);
    assert_eq!(kv.get("k0").as_deref(), Some("v0"));
    assert_eq!(kv.get("k59").as_deref(), Some("v59"));
    sim.check_invariants().unwrap();
}

/// The window is what makes a snapshot cheap on a slow link: four chunks in
/// flight land the same image in a fraction of the round trips, and under loss
/// the transfer still converges without a retransmission storm.
#[test]
fn a_window_of_chunks_lands_the_snapshot_in_fewer_round_trips() {
    /// (ticks to install, chunks sent, chunks the image needs)
    fn transfer(window: usize, seed: u64, drop: f64) -> (u64, u64, u64) {
        let mut c = cfg(3, seed);
        c.snapshot_chunk_bytes = 64;
        c.snapshot_window = window;
        let mut sim = Sim::new(c);
        let leader = elect_stable_leader(&mut sim);
        let follower = if leader == 1 { 2 } else { 1 };
        sim.crash(follower);
        for i in 0..60 {
            sim.propose(leader, &format!("k{i}"), &format!("v{i}"))
                .unwrap();
        }
        let meta = sim.snapshot(leader).unwrap();
        sim.run_ticks(6);
        sim.restart(follower).unwrap();
        let (before, _) = sim.snapshot_chunks(leader).unwrap();
        let start = sim.tick();
        sim.set_drop_rate(drop);
        assert!(
            sim.run_until(|s| s.first_index(follower) == meta.index + 1, 3000),
            "window {window} must converge (drop {drop})"
        );
        sim.set_drop_rate(0.0);
        let elapsed = sim.tick() - start;
        let sent = sim.snapshot_chunks(leader).unwrap().0 - before;
        let ideal = (sim.kv(leader).snapshot().len() as u64).div_ceil(64);
        assert_eq!(sim.kv(follower).len(), 60);
        sim.check_invariants().unwrap();
        (elapsed, sent, ideal)
    }

    let (slow, sent1, ideal) = transfer(1, 26, 0.0);
    let (fast, sent4, _) = transfer(4, 26, 0.0);
    assert_eq!(sent1, ideal, "stop-and-wait sends each chunk once");
    assert_eq!(sent4, ideal, "a healthy link costs no retransmissions");
    assert!(
        fast * 2 <= slow,
        "four in flight should need far fewer round trips: {fast} vs {slow} ticks"
    );
    let (_, lossy, ideal) = transfer(4, 27, 0.2);
    assert!(
        lossy <= ideal * 6,
        "loss costs retransmissions, not a storm: {lossy} for {ideal}"
    );
}

/// A session command executes once even when the client submits it twice —
/// including after a leader change, where the retry lands on a replica that
/// never saw the first submission from the client.
#[test]
fn a_session_command_executes_once_across_a_leader_change() {
    use xraft_core::CommandId;
    let mut sim = Sim::new(cfg(3, 71));
    let leader = elect_stable_leader(&mut sim);
    let id = CommandId { client: 7, seq: 1 };
    let add = xraft_kv::KvOp::add("hits", 1);
    sim.propose_session(leader, id, add.clone()).unwrap();
    assert_eq!(sim.kv(leader).get("hits").as_deref(), Some("1"));
    // Same id again on the same leader: the log carries it, the machine does
    // not run it twice.
    sim.propose_session(leader, id, add.clone()).unwrap();
    assert_eq!(sim.kv(leader).get("hits").as_deref(), Some("1"));
    // Kill the leader: the successor learns the id purely from replication,
    // never from the client, and still refuses to run the command twice.
    sim.crash(leader);
    assert!(sim.run_until(|s| s.leader().is_some_and(|l| l != leader), 800));
    let other = sim.leader().unwrap();
    sim.propose_session(other, id, add).unwrap();
    sim.restart(leader).unwrap();
    sim.run_ticks(40);
    for n in 1..=3 {
        assert_eq!(
            sim.kv(n).get("hits").as_deref(),
            Some("1"),
            "node {n} executed the command more than once"
        );
    }
    // A different seq is a different command.
    sim.propose_session(
        other,
        CommandId { client: 7, seq: 2 },
        xraft_kv::KvOp::add("hits", 1),
    )
    .unwrap();
    sim.run_ticks(20);
    assert_eq!(sim.kv(other).get("hits").as_deref(), Some("2"));
    sim.check_invariants().unwrap();
}

// ---------------------------------------------------------------------------
// Membership changes
// ---------------------------------------------------------------------------

/// Wait until every live node has left the joint configuration and applied it.
fn settle_conf(sim: &mut Sim, ids: &[u64]) {
    let done = sim.run_until(|s| ids.iter().all(|id| !s.in_joint_conf(*id)), 400);
    assert!(done, "joint configuration never completed");
    sim.run_ticks(10);
}

#[test]
fn add_learner_then_promote_to_voter() {
    let mut sim = Sim::new(cfg(3, 41));
    let leader = elect_stable_leader(&mut sim);
    for i in 0..5 {
        sim.propose(leader, &format!("k{i}"), &format!("v{i}"))
            .unwrap();
    }

    // A learner receives the log but is not part of the configuration.
    sim.add_learner(leader, 4).unwrap();
    assert!(
        sim.run_until(|s| s.applied(4) >= 6, 400),
        "learner catches up"
    );
    assert_eq!(sim.kv(4).get("k4").as_deref(), Some("v4"));
    assert!(sim.membership(leader).unwrap().is_learner(4));
    assert!(!sim.membership(leader).unwrap().is_voter(4));
    assert_eq!(sim.role(4), Some(Role::Follower));

    // Promote: a voter change goes through a joint configuration and needs
    // both majorities; once it lands the new voter takes part in elections.
    sim.conf_change(leader, ConfChange::add_voter(4)).unwrap();
    settle_conf(&mut sim, &[1, 2, 3, 4]);
    for id in 1..=4 {
        let m = sim.membership(id).unwrap();
        assert_eq!(m.voters, vec![1, 2, 3, 4], "node {id}");
        assert!(m.learners.is_empty());
    }
    sim.propose(leader, "after", "promote").unwrap();
    assert!(sim.run_until(|s| s.kv(4).get("after").is_some(), 400));
    sim.check_invariants().unwrap();
}

#[test]
fn learner_never_votes_and_never_counts_towards_quorum() {
    let mut sim = Sim::new(cfg(3, 42));
    let leader = elect_stable_leader(&mut sim);
    sim.add_learner(leader, 4).unwrap();

    // Crash two voters: the leader + learner is 2 of 3 voters — not a quorum,
    // even though the learner holds the whole log.
    let voters: Vec<u64> = (1..=3).filter(|i| *i != leader).collect();
    sim.crash(voters[0]);
    sim.crash(voters[1]);
    assert!(
        sim.propose(leader, "no", "quorum").is_err(),
        "a learner must not make a quorum"
    );
    assert_eq!(sim.kv(leader).get("no"), None);
    sim.check_invariants().unwrap();
}

#[test]
fn removing_the_leader_hands_leadership_to_a_survivor() {
    let mut sim = Sim::new(cfg(3, 43));
    let leader = elect_stable_leader(&mut sim);
    sim.propose(leader, "a", "1").unwrap();

    sim.conf_change(leader, ConfChange::remove(leader)).unwrap();
    settle_conf(&mut sim, &[1, 2, 3]);
    assert!(
        sim.run_until(|s| s.leader().is_some_and(|l| l != leader), 400),
        "a surviving voter must take over"
    );
    assert_eq!(sim.role(leader), Some(Role::Follower));
    let new_leader = sim.leader().unwrap();
    assert_eq!(
        sim.membership(new_leader).unwrap().voters.len(),
        2,
        "the removed node is gone from the configuration"
    );
    sim.propose(new_leader, "b", "2").unwrap();
    assert_eq!(sim.kv(new_leader).get("a").as_deref(), Some("1"));
    assert_eq!(sim.kv(new_leader).get("b").as_deref(), Some("2"));
    sim.check_invariants().unwrap();
}

#[test]
fn joint_configuration_needs_both_majorities_to_commit() {
    let mut sim = Sim::new(cfg(3, 44));
    let leader = elect_stable_leader(&mut sim);
    let others: Vec<u64> = (1..=3).filter(|i| *i != leader).collect();
    // Remove one voter: C_old = {1,2,3} needs 2, C_new = {leader, other} needs
    // 2 — and one of those two is about to be unreachable.
    let (removed, kept) = (others[0], others[1]);

    // Isolate `kept` *before* proposing so the joint entry is appended while
    // C_new can never form a majority.
    let majority_side: Vec<u64> = [leader, removed].to_vec();
    sim.partition(vec![majority_side, vec![kept]]);
    let idx = sim
        .propose_conf_change_now(leader, ConfChange::remove(removed))
        .unwrap();
    assert!(
        sim.in_joint_conf(leader),
        "joint entry takes effect on append"
    );

    // C_old is satisfied (leader + removed), C_new is not (kept is isolated),
    // so the joint entry must not commit anywhere — not even on the leader.
    sim.run_ticks(80);
    assert!(
        sim.applied(leader) < idx,
        "a joint entry must not commit without both majorities"
    );

    sim.heal();
    assert!(sim.run_until(|s| s.applied(leader) >= idx, 400));
    settle_conf(&mut sim, &[leader, kept, removed]);
    let mut expected = vec![leader, kept];
    expected.sort_unstable();
    assert_eq!(
        sim.membership(leader).unwrap().voters,
        expected,
        "the removed voter is gone"
    );
    sim.check_invariants().unwrap();
}

#[test]
fn membership_change_survives_a_leader_restart() {
    let mut sim = Sim::new(cfg(3, 45));
    let leader = elect_stable_leader(&mut sim);
    sim.conf_change(leader, ConfChange::remove(3)).unwrap();
    settle_conf(&mut sim, &[1, 2, 3]);
    assert_eq!(sim.membership(leader).unwrap().voters, vec![1, 2]);

    sim.crash(leader);
    sim.restart(leader).unwrap();
    // The restarted leader recovers the configuration from its log.
    assert_eq!(
        sim.membership(leader).unwrap().voters,
        vec![1, 2],
        "membership is recovered from the log"
    );
    let leader = sim.wait_for_leader(400).unwrap();
    assert_ne!(leader, 3, "a removed node cannot win");
    sim.propose(leader, "after", "restart").unwrap();
    // A removed node is no longer replicated to; the two survivors converge.
    let survivor = (1..=3).find(|i| *i != leader && *i != 3).unwrap();
    assert!(sim.run_until(|s| s.kv(survivor).get("after").is_some(), 400));
    sim.run_ticks(40);
    assert_eq!(
        sim.kv(3).get("after"),
        None,
        "a removed node receives no further entries"
    );
    sim.check_invariants().unwrap();
}

#[test]
fn one_membership_change_at_a_time() {
    let mut sim = Sim::new(cfg(3, 46));
    let leader = elect_stable_leader(&mut sim);
    sim.add_learner(leader, 4).unwrap();
    assert!(sim.run_until(|s| s.applied(leader) >= 2, 400));
    // The learner change is applied, so a second change is accepted — but the
    // joint transition it starts locks out a third until it completes.
    assert!(sim
        .propose_conf_change_now(leader, ConfChange::add_voter(4))
        .is_ok());
    assert!(matches!(
        sim.propose_conf_change_now(leader, ConfChange::remove(1)),
        Err(Error::ConfChangePending)
    ));
    settle_conf(&mut sim, &[1, 2, 3, 4]);
    sim.check_invariants().unwrap();
}

#[test]
fn pre_vote_keeps_an_isolated_node_from_disrupting_the_cluster() {
    let mut sim = Sim::new(cfg(3, 47));
    let leader = elect_stable_leader(&mut sim);
    sim.propose(leader, "a", "1").unwrap();
    let follower = (1..=3).find(|i| *i != leader).unwrap();

    // Isolate one follower for a long time: it keeps holding pre-votes that
    // nobody answers, so its term must not grow.
    sim.partition(vec![
        vec![leader, 3, 2]
            .into_iter()
            .filter(|i| *i != follower)
            .collect(),
        vec![follower],
    ]);
    let before = sim.term(follower).unwrap();
    sim.run_ticks(150);
    assert_eq!(
        sim.term(follower).unwrap(),
        before,
        "a partitioned node must not inflate its term"
    );

    // Rejoin: the old leader is still in charge, no election needed.
    sim.heal();
    sim.run_until(|s| s.applied(follower) >= 2, 400);
    assert_eq!(sim.leader(), Some(leader), "the leader was never disturbed");
    assert_eq!(sim.term(leader).unwrap(), before);
    sim.check_invariants().unwrap();
}

#[test]
fn check_quorum_deposes_a_partitioned_leader() {
    let mut sim = Sim::new(cfg(3, 48));
    let leader = elect_stable_leader(&mut sim);
    let others: Vec<u64> = (1..=3).filter(|i| *i != leader).collect();

    sim.partition(vec![vec![leader], others.clone()]);
    // Without CheckQuorum the isolated leader keeps serving stale reads forever.
    assert!(sim.run_until(|s| s.role(leader) != Some(Role::Leader), 300));
    assert!(matches!(
        sim.read(leader, "k"),
        Err(Error::NotLeader { .. })
    ));
    sim.heal();
    assert!(sim.run_until(|s| s.leader().is_some(), 400));
    sim.check_invariants().unwrap();
}

/// Membership changes interleaved with crashes and partitions. The scenario
/// that matters most is a leader that goes down *mid-transition*: the joint
/// entry may be committed on some replicas and not others, the next leader
/// either inherits the joint state (and must finish it) or never saw it (and
/// the followers must truncate it). Safety is checked after every step.
#[test]
fn membership_chaos_keeps_safety_and_linearizability() {
    let seeds: u64 = std::env::var("XRAFT_MEMBER_SEEDS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(8);
    let mut total_joint_crashes = 0usize;
    for seed in 0..seeds {
        let mut sim = Sim::new(cfg(3, 300 + seed));
        let mut leader = elect_stable_leader(&mut sim);
        let mut rng = xraft_core::Rng::new(seed * 104_729 + 7);
        let mut writes = 0usize;
        let mut conf_ok = 0usize;
        let mut joint_crashes = 0usize;
        // Node 4 joins once as a learner and stays a process for the whole run;
        // its *membership* is then driven from what the leader actually has,
        // so a change that never completed (leader crashed mid-transition) is
        // retried instead of being assumed done.
        sim.add_node(4).unwrap();

        for step in 0..50u64 {
            match rng.next_u64() % 10 {
                0..=3 => {
                    for _ in 0..3 {
                        let Some(l) = sim.leader() else {
                            sim.wait_for_leader(400);
                            continue;
                        };
                        if sim
                            .propose(l, &format!("k{}", step % 4), &format!("v{step}"))
                            .is_ok()
                        {
                            writes += 1;
                            break;
                        }
                        sim.run_ticks(10);
                    }
                }
                4..=5 => {
                    // Advance node 4 along out → learner → voter → out, decided
                    // from the leader's current configuration. A leader change
                    // mid-way just leaves the state as it was; the next pass
                    // re-derives it.
                    let Some(l) = sim.leader() else {
                        continue;
                    };
                    let Some(m) = sim.membership(l) else {
                        continue;
                    };
                    let cc = if !m.is_member(4) {
                        ConfChange::add_learner(4)
                    } else if m.is_learner(4) {
                        ConfChange::add_voter(4)
                    } else {
                        ConfChange::remove(4)
                    };
                    if sim.propose_conf_change_now(l, cc).is_ok() {
                        conf_ok += 1;
                        // Half the time, pull the rug right after the entry is
                        // appended: for promote/remove the leader is inside a
                        // joint configuration with nothing committed yet.
                        let joint_change = m.is_member(4);
                        if joint_change && rng.next_u64() % 2 == 0 {
                            if sim.in_joint_conf(l) {
                                joint_crashes += 1;
                            }
                            sim.crash(l);
                            let _ = sim.restart(l);
                        }
                    }
                }
                6 => {
                    // Bring everyone back first so at most one node is down
                    // (a four-voter cluster tolerates one), then crash the
                    // leader whatever state the transition is in.
                    for id in 1..=4 {
                        let _ = sim.restart(id);
                    }
                    if let Some(l) = sim.leader() {
                        sim.crash(l);
                    }
                    leader = sim.wait_for_leader(400).unwrap_or(leader);
                    sim.run_ticks(10);
                }
                7 => {
                    sim.partition(vec![vec![1, 2], vec![3]]);
                    sim.run_ticks(15);
                    sim.heal();
                    let _ = sim.wait_for_leader(400);
                }
                8 => {
                    if let Some(l) = sim.leader() {
                        let _ = sim.read(l, &format!("k{}", step % 4));
                    }
                }
                _ => {
                    for id in 1..=4 {
                        let _ = sim.restart(id);
                    }
                    let _ = sim.wait_for_leader(400);
                }
            }
            sim.run_ticks(2);
            sim.check_invariants()
                .unwrap_or_else(|e| panic!("seed {seed} step {step}: {e}"));
        }

        // Settle: everyone back, partitions healed, any joint transition on a
        // live voter finished.
        sim.heal();
        for id in 1..=4 {
            let _ = sim.restart(id);
        }
        let voters: Vec<u64> = (1..=3).collect();
        assert!(
            sim.run_until(
                |s| s.leader().is_some() && voters.iter().all(|id| !s.in_joint_conf(*id)),
                600
            ),
            "seed {seed}: joint configuration never completed"
        );
        sim.run_ticks(20);
        // Entries abandoned mid-chaos may have committed since; fold them in
        // so the model the checker sees is complete.
        let _ = sim.settle_unsettled(800);
        sim.run_ticks(20);
        assert!(writes >= 5, "seed {seed}: too quiet ({writes} writes)");
        assert!(
            conf_ok >= 2,
            "seed {seed}: scenario did not exercise membership changes ({conf_ok})"
        );
        check_linearizable(sim.history()).unwrap_or_else(|e| panic!("seed {seed}: {e}"));
        total_joint_crashes += joint_crashes;
    }
    assert!(
        total_joint_crashes > 0,
        "no seed crashed a leader mid-transition"
    );
}

// ---------------------------------------------------------------------------
// Lease reads, Follower ReadIndex, anti-entropy
// ---------------------------------------------------------------------------

/// The linearizability hole a latched read quorum would leave open: a leader
/// that has lost contact must not keep answering from its own (stale) state
/// once its lease has run out, even if CheckQuorum has not deposed it yet.
#[test]
fn partitioned_leader_stops_serving_reads_when_its_lease_expires() {
    let mut sim = Sim::new(cfg(3, 60));
    let leader = elect_stable_leader(&mut sim);
    sim.propose(leader, "k", "v1").unwrap();
    let others: Vec<u64> = (1..=3).filter(|i| *i != leader).collect();
    sim.partition(vec![vec![leader], others.clone()]);

    // Inside the lease the read is still correct: no other leader can have
    // been elected yet (followers need a full election timeout to time out).
    sim.run_ticks(5);
    assert_eq!(sim.read(leader, "k").unwrap().as_deref(), Some("v1"));

    // Past the lease (one timeout less a tick) but before CheckQuorum's
    // window (two timeouts): still a leader, yet it must not answer from its
    // own state. It asks the cluster, nobody answers, the read fails.
    sim.run_ticks(7);
    assert_eq!(
        sim.role(leader),
        Some(Role::Leader),
        "this is the lease window"
    );
    assert!(matches!(
        sim.read(leader, "k"),
        Err(Error::NotLeader { .. })
    ));

    // Meanwhile the majority side has moved on; after healing everyone agrees.
    sim.run_ticks(40);
    let new_leader = sim.wait_for_leader(400).expect("majority side elects");
    assert!(others.contains(&new_leader));
    sim.propose(new_leader, "k", "v2").unwrap();
    sim.heal();
    sim.run_until(|s| s.kv(leader).get("k").as_deref() == Some("v2"), 400);
    sim.check_invariants().unwrap();
}

/// With the lease disabled a leader never answers from its own state: a read
/// inside what would have been the lease already needs a quorum.
#[test]
fn without_lease_a_partitioned_leader_cannot_answer_reads() {
    let mut sim = Sim::new(SimConfig {
        lease_read: false,
        follower_lease_read: false,
        ..cfg(3, 61)
    });
    let leader = elect_stable_leader(&mut sim);
    sim.propose(leader, "k", "v1").unwrap();
    let others: Vec<u64> = (1..=3).filter(|i| *i != leader).collect();
    sim.partition(vec![vec![leader], others]);
    sim.run_ticks(5);
    assert_eq!(sim.role(leader), Some(Role::Leader));
    assert!(matches!(
        sim.read(leader, "k"),
        Err(Error::NotLeader { .. })
    ));
}

#[test]
fn followers_serve_linearizable_reads_via_the_leader() {
    let mut sim = Sim::new(cfg(3, 62));
    let leader = elect_stable_leader(&mut sim);
    let followers: Vec<u64> = (1..=3).filter(|i| *i != leader).collect();
    for i in 0..5 {
        sim.propose(leader, "k", &format!("v{i}")).unwrap();
        // Every follower sees the latest committed value: read-your-writes.
        for f in &followers {
            assert_eq!(
                sim.read(*f, "k").unwrap().as_deref(),
                Some(format!("v{i}").as_str()),
                "follower {f} read after write {i}"
            );
        }
    }
    // A read on a follower while the leader is down fails rather than hangs.
    let reader = followers[0];
    sim.crash(leader);
    assert!(sim.read(reader, "k").is_err());
    sim.check_invariants().unwrap();
    check_linearizable(sim.history()).unwrap();
}

/// Stale reads under the follower lease: local and correct while the lease
/// holds, refused (not stale from a deposed leader) once the follower is cut
/// off, and never disagreeing with the model at the index they were served at.
#[test]
fn stale_reads_serve_under_lease_and_never_from_a_partitioned_follower() {
    let mut sim = Sim::new(cfg(3, 63));
    let leader = elect_stable_leader(&mut sim);
    let followers: Vec<u64> = (1..=3).filter(|i| *i != leader).collect();
    sim.propose(leader, "k", "v1").unwrap();
    // Let the commit notification reach everyone so the stale reads below
    // are not merely stale; they must be right.
    sim.run_until(|s| s.all_applied_at_least(2), 100);
    for f in &followers {
        assert_eq!(sim.read_stale(*f, "k").unwrap().as_deref(), Some("v1"));
    }
    assert!(
        sim.history()
            .iter()
            .any(|op| matches!(op, OpRecord::StaleRead { .. })),
        "stale reads were recorded"
    );

    // Cut one follower off from the leader entirely. Inside the lease it still
    // answers (correctly: nothing else can have been committed yet); past the
    // lease it must refuse rather than keep serving a view nobody vouches for.
    let isolated = followers[0];
    let others: Vec<u64> = (1..=3).filter(|i| *i != isolated).collect();
    sim.partition(vec![vec![isolated], others.clone()]);
    sim.run_ticks(3);
    assert_eq!(
        sim.read_stale(isolated, "k").unwrap().as_deref(),
        Some("v1")
    );
    sim.run_ticks(8);
    assert!(
        matches!(sim.read_stale(isolated, "k"), Err(Error::NotLeader { .. })),
        "past the lease a cut-off follower must not answer"
    );
    // The majority side moved on; after healing the follower is current again.
    let new_leader = sim.wait_for_leader(400).expect("majority side elects");
    assert!(others.contains(&new_leader));
    sim.propose(new_leader, "k", "v2").unwrap();
    sim.heal();
    assert!(sim.run_until(|s| s.kv(isolated).get("k").as_deref() == Some("v2"), 400));
    assert_eq!(
        sim.read_stale(isolated, "k").unwrap().as_deref(),
        Some("v2")
    );
    sim.check_invariants().unwrap();
    check_linearizable(sim.history()).unwrap();
}

/// Why linearizable follower reads still go through the leader: a follower
/// that hears nothing from the leader for a few ticks keeps a valid lease but
/// an out-of-date commit index. Its stale read returns the old value while a
/// linearizable read on the same node returns the new one. Both are recorded,
/// so a checker treating stale reads as linearizable would flag this — which
/// is exactly why they are a separate API.
#[test]
fn follower_lease_reads_lag_behind_acknowledged_writes() {
    let mut sim = Sim::new(cfg(3, 66));
    let leader = elect_stable_leader(&mut sim);
    let follower = (1..=3).find(|i| *i != leader).unwrap();
    sim.propose(leader, "k", "v1").unwrap();
    sim.run_until(|s| s.all_applied_at_least(2), 100);

    // Leader → follower is cut: heartbeats and commit pushes are lost, so the
    // follower keeps a valid lease but never learns of the next commit.
    sim.cut_link(leader, follower);
    sim.run_ticks(1);
    sim.propose(leader, "k", "v2").unwrap();
    assert_eq!(sim.commit_index(follower), 2, "the commit push was lost");
    // A client that got the ack and moved on: a tick later, strictly after
    // the write completed in the simulator's time.
    sim.run_ticks(1);
    assert_eq!(
        sim.read_stale(follower, "k").unwrap().as_deref(),
        Some("v1"),
        "inside the lease, behind the leader"
    );
    // Taken as a linearizable read this history is invalid: v2 was
    // acknowledged before the read started, yet the read did not see it.
    let mut as_linearizable = sim.history().to_vec();
    for op in &mut as_linearizable {
        if let OpRecord::StaleRead {
            key,
            value,
            read_index,
            start,
            end,
        } = op
        {
            *op = OpRecord::Read {
                key: key.clone(),
                value: value.clone(),
                read_index: *read_index,
                start: *start,
                end: *end,
            };
        }
    }
    assert!(
        check_linearizable(&as_linearizable).is_err(),
        "a lease-local read is not linearizable"
    );
    // As a stale read it is a true past state at its index.
    check_linearizable(sim.history()).unwrap();
    sim.heal_links();
    assert!(sim.run_until(|s| s.applied(follower) >= 3, 100));
    assert_eq!(sim.read(follower, "k").unwrap().as_deref(), Some("v2"));
}

/// Stale reads under chaos: whatever happens, a stale read's value equals the
/// model state at the index it was served at, and linearizable reads on the
/// same nodes keep their full guarantee.
#[test]
fn stale_reads_under_chaos_match_the_model_at_their_index() {
    let seeds: u64 = std::env::var("XRAFT_STALE_SEEDS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(6);
    for seed in 0..seeds {
        let mut sim = Sim::new(cfg(3, 80 + seed));
        elect_stable_leader(&mut sim);
        let mut rng = xraft_core::Rng::new(seed * 7919 + 11);
        let mut stale = 0usize;
        for step in 0..40u64 {
            match rng.next_u64() % 8 {
                0..=2 => {
                    if let Some(l) = sim.leader() {
                        let _ = sim.propose(l, &format!("k{}", step % 3), &format!("v{step}"));
                    }
                }
                3..=5 => {
                    let node = 1 + rng.next_u64() % 3;
                    if sim.read_stale(node, &format!("k{}", step % 3)).is_ok() {
                        stale += 1;
                    }
                }
                6 => {
                    let node = 1 + rng.next_u64() % 3;
                    let _ = sim.read(node, &format!("k{}", step % 3));
                }
                _ => {
                    if let Some(l) = sim.leader() {
                        sim.crash(l);
                    }
                    for id in 1..=3 {
                        let _ = sim.restart(id);
                    }
                    let _ = sim.wait_for_leader(400);
                }
            }
            sim.run_ticks(2);
            sim.check_invariants().unwrap();
        }
        let _ = sim.settle_unsettled(400);
        check_linearizable(sim.history()).unwrap_or_else(|e| panic!("seed {seed}: {e}"));
        assert!(stale >= 5, "seed {seed}: too few stale reads ({stale})");
    }
}

/// Follower ReadIndex under chaos: reads land on whichever node the client
/// picks, leaders come and go, and the history must still linearize.
#[test]
fn reads_on_arbitrary_nodes_stay_linearizable_under_chaos() {
    let seeds: u64 = std::env::var("XRAFT_READ_SEEDS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(6);
    for seed in 0..seeds {
        let mut sim = Sim::new(cfg(3, 70 + seed));
        elect_stable_leader(&mut sim);
        let mut rng = xraft_core::Rng::new(seed * 7919 + 3);
        for step in 0..40u64 {
            match rng.next_u64() % 8 {
                0..=3 => {
                    let node = 1 + rng.next_u64() % 3;
                    if let Some(l) = sim.leader_id_of(node) {
                        let _ = sim.propose(l, &format!("k{}", step % 3), &format!("v{step}"));
                    }
                }
                4..=6 => {
                    let node = 1 + rng.next_u64() % 3;
                    let _ = sim.read(node, &format!("k{}", step % 3));
                }
                _ => {
                    for id in 1..=3 {
                        let _ = sim.restart(id);
                    }
                    if let Some(l) = sim.leader() {
                        sim.crash(l);
                    }
                    let _ = sim.wait_for_leader(400);
                }
            }
            sim.run_ticks(2);
            sim.check_invariants().unwrap();
        }
        let _ = sim.settle_unsettled(400);
        check_linearizable(sim.history()).unwrap_or_else(|e| panic!("seed {seed}: {e}"));
    }
}

/// A replica whose *committed* log silently diverges (same index, same term,
/// different bytes — invisible to `AppendEntries`) is caught by the audit,
/// stopped before it can lead with that history, and the rest of the cluster
/// carries on.
#[test]
fn anti_entropy_audit_stops_a_replica_with_a_corrupt_committed_prefix() {
    let mut sim = Sim::new(cfg(3, 64));
    let leader = elect_stable_leader(&mut sim);
    // Two whole chunks below every follower's acknowledgement.
    sim.write_batch(leader, "b", 2100).unwrap();
    assert!(sim.run_until(|s| s.all_applied_at_least(2101), 600));
    let follower = (1..=3).find(|i| *i != leader).unwrap();

    let mut bad = sim.durable_entry(follower, 1500).expect("entry present");
    bad.data = b"corrupt".to_vec();
    sim.corrupt_entry(follower, 1500, bad).unwrap();
    // Nothing in the protocol notices: the term is unchanged.
    sim.run_ticks(5);
    assert!(sim.halted_nodes().is_empty());

    // The leader's audit probes a window per election timeout and finds it.
    assert!(
        sim.run_until(|s| s.halted_nodes().contains(&follower), 400),
        "audit must detect the committed divergence"
    );
    assert_eq!(sim.entropy_divergences(leader), Some(1));
    // The remaining two voters keep committing.
    sim.forget(follower);
    let last = sim.write_batch(leader, "after", 10).unwrap();
    assert!(sim.run_until(|s| s.applied(leader) >= last, 400));
    sim.check_invariants().unwrap();
}

/// Agreement on the committed prefix is the normal case: the audit runs for a
/// while over a busy log and finds nothing.
#[test]
fn anti_entropy_audit_is_quiet_on_a_healthy_cluster() {
    let mut sim = Sim::new(cfg(3, 65));
    let leader = elect_stable_leader(&mut sim);
    sim.write_batch(leader, "b", 2100).unwrap();
    sim.run_ticks(120);
    for id in 1..=3 {
        assert_eq!(sim.entropy_divergences(id), Some(0), "node {id}");
    }
    assert!(sim.halted_nodes().is_empty());
    sim.check_invariants().unwrap();
}

// ---------------------------------------------------------------------------
// Fast Mode
// ---------------------------------------------------------------------------

fn fast_cfg(n: u64, seed: u64) -> SimConfig {
    SimConfig {
        fast_mode: true,
        ..cfg(n, seed)
    }
}

/// A command proposed on a follower is committed by the accepts alone and
/// ordered afterwards — yet a read issued right after, on any node, already
/// sees it, and every replica executes it exactly once.
#[test]
fn fast_writes_on_any_node_are_seen_by_reads_before_they_apply() {
    let mut sim = Sim::new(fast_cfg(3, 90));
    let leader = elect_stable_leader(&mut sim);
    let followers: Vec<u64> = (1..=3).filter(|i| *i != leader).collect();
    for i in 0..5 {
        let proposer = followers[i % 2];
        let (k, v) = (format!("k{i}"), format!("v{i}"));
        let start = sim.tick();
        let id = sim
            .propose_fast_now(proposer, 1, i as u64 + 1, &k, &v)
            .unwrap();
        assert!(sim.run_until(|s| s.fast_is_committed(proposer, id), 100));
        // Fast-committed: the leader has ordered it, the proposer has not
        // applied it — and a read on the proposer right now must still see it.
        let idx = sim.fast_index(leader, id).expect("ordered before the ack");
        assert!(
            sim.applied(proposer) < idx,
            "fast commit returns before the apply (applied {}, index {idx})",
            sim.applied(proposer)
        );
        assert_eq!(sim.read(proposer, &k).unwrap().as_deref(), Some(v.as_str()));
        assert_eq!(sim.read(leader, &k).unwrap().as_deref(), Some(v.as_str()));
        assert_eq!(
            sim.read(followers[(i + 1) % 2], &k).unwrap().as_deref(),
            Some(v.as_str())
        );
        sim.settle_fast(proposer, id, &k, &v, start).unwrap();
    }
    assert!(sim.run_until(|s| s.all_applied_at_least(6), 200));
    for id in 1..=3 {
        assert_eq!(sim.kv(id).len(), 5, "node {id}");
        assert_eq!(
            sim.fast_unresolved(id),
            0,
            "node {id}: every record resolved"
        );
    }
    sim.check_invariants().unwrap();
    check_linearizable(sim.history()).unwrap();
}

/// The core Fast Mode guarantee: once a client is told a command committed, no
/// single crash — the leader's included, right after the ack — loses it. The
/// ordering entry may never have left the dead leader; the voters' reports
/// carry the record to the next leader, which orders it before serving.
#[test]
fn fast_writes_survive_a_leader_crash_right_after_the_ack() {
    let mut sim = Sim::new(fast_cfg(3, 91));
    let mut leader = elect_stable_leader(&mut sim);
    let mut acked = Vec::new();
    for i in 0..6 {
        let follower = (1..=3).find(|n| *n != leader).unwrap();
        let (k, v) = (format!("k{i}"), format!("v{i}"));
        sim.propose_fast(follower, 2, i as u64 + 1, &k, &v).unwrap();
        acked.push((k, v));
        // Pull the rug: the leader dies before the ordering entry has had any
        // time to replicate beyond whatever the simulator already delivered.
        sim.crash(leader);
        let _ = sim.wait_for_leader(400);
        for id in 1..=3 {
            let _ = sim.restart(id);
        }
        leader = sim.wait_for_leader(400).expect("quorum reforms");
        sim.run_ticks(5);
        sim.check_invariants().unwrap();
    }
    assert!(sim.run_until(|s| s.all_applied_at_least(7), 600));
    for id in 1..=3 {
        for (k, v) in &acked {
            assert_eq!(
                sim.kv(id).get(k).as_deref(),
                Some(v.as_str()),
                "node {id} lost acknowledged fast write {k}"
            );
        }
    }
    for id in 1..=3 {
        assert_eq!(
            sim.fast_unresolved(id),
            0,
            "node {id}: nothing left unresolved"
        );
    }
    let _ = sim.settle_unsettled(400);
    check_linearizable(sim.history()).unwrap();
}

// ----------------------------------------------------------------------
// Systematic schedule exploration
// ----------------------------------------------------------------------

fn explore_cfg(seed: u64) -> SimConfig {
    let mut c = cfg(3, seed);
    c.election_tick = 5;
    c.heartbeat_tick = 1;
    c.entropy_audit = false;
    c
}

/// A scheduled tick that delivers nothing keeps the queue: delaying a flow is
/// not dropping it. This is what makes the explorer's choices reversible.
#[test]
fn holding_a_tick_back_delays_messages_without_losing_them() {
    use xraft_testkit::TickSched;
    let mut sim = Sim::new(explore_cfg(11));
    sim.run_until(|s| s.leader().is_some(), 200);
    sim.run_ticks(2);
    let queued = sim.in_flight().len();
    assert!(queued > 0, "a live cluster has traffic in flight");
    let before = sim.messages_delivered();
    sim.tick_scheduled(&TickSched::default());
    assert_eq!(sim.messages_delivered(), before, "nothing was delivered");
    assert!(
        sim.in_flight().len() >= queued,
        "a held tick dropped messages: {queued} -> {}",
        sim.in_flight().len()
    );
    let all = TickSched {
        order: Vec::new(),
        deliver: (0..sim.in_flight().len()).collect(),
        sync: true,
    };
    sim.tick_scheduled(&all);
    assert!(sim.messages_delivered() > before);
}

/// The explorer walks a real scenario's interleavings and finds no violation.
/// The state count is the evidence that it explored rather than replayed one
/// run: a single schedule would visit a handful of states.
#[test]
fn schedule_exploration_covers_distinct_interleavings() {
    use xraft_testkit::explore::{explore, replay, Act, Choice, Scenario};
    let mut acts = vec![Act::Tick; 20];
    acts.push(Act::ProposeOnLeader {
        key: "k",
        value: "v1",
    });
    acts.extend([Act::Tick; 4]);
    acts.push(Act::Read { node: 2, key: "k" });
    acts.extend([Act::Tick; 3]);
    acts.push(Act::Crash(3));
    acts.push(Act::Tick);
    acts.push(Act::Restart(3));
    acts.extend([Act::Tick; 3]);
    let sc = Scenario {
        sim: explore_cfg(7),
        acts,
        tail: 3,
        max_states: 800,
    };
    // The scenario must actually do something, or the exploration is of an
    // idle cluster: the default schedule has to commit the write and read it.
    let default = replay(&sc, &vec![Choice::default(); sc.acts.len() + sc.tail]);
    assert!(
        default.history().len() >= 2,
        "the scenario never completed a write and a read: {:?}",
        default.history()
    );
    let report = explore(&sc);
    eprintln!(
        "explored {} distinct states, deepest schedule {}",
        report.states, report.depth
    );
    assert!(
        report.violation.is_none(),
        "unexpected violation: {:?}",
        report.violation
    );
    assert!(
        report.states >= 300,
        "exploration barely branched: {} states",
        report.states
    );
    assert!(report.depth >= 12, "never reached a deep schedule");
}

/// The same exploration over the Fast Mode path: proposals on a follower, the
/// leader's ordering flush, a crash and restart in the middle. This is the
/// surface Step 9-11 changed, so it is the one worth enumerating.
#[test]
fn schedule_exploration_covers_the_fast_path() {
    use xraft_testkit::explore::{explore, replay, Act, Choice, Scenario};
    let mut sim = explore_cfg(23);
    sim.fast_mode = true;
    let mut acts = vec![Act::Tick; 20];
    acts.push(Act::ProposeFast {
        node: 2,
        client: 7,
        seq: 1,
        key: "k",
        value: "f1",
    });
    acts.extend([Act::Tick; 4]);
    acts.push(Act::ProposeFast {
        node: 3,
        client: 7,
        seq: 2,
        key: "k",
        value: "f2",
    });
    acts.extend([Act::Tick; 4]);
    acts.push(Act::Read { node: 1, key: "k" });
    acts.push(Act::Crash(2));
    acts.extend([Act::Tick; 2]);
    acts.push(Act::Restart(2));
    acts.extend([Act::Tick; 3]);
    let sc = Scenario {
        sim,
        acts,
        tail: 4,
        max_states: 800,
    };
    let default = replay(&sc, &vec![Choice::default(); sc.acts.len() + sc.tail]);
    assert!(
        default.history().len() >= 3,
        "the fast scenario never completed two writes and a read: {:?}",
        default.history()
    );
    let report = explore(&sc);
    eprintln!(
        "fast path: {} distinct states, deepest schedule {}",
        report.states, report.depth
    );
    assert!(
        report.violation.is_none(),
        "unexpected violation: {:?}",
        report.violation
    );
    assert!(report.states >= 300, "barely branched: {}", report.states);
}

/// A planted divergence must be found, and the reported schedule must be a
/// fixed point of minimization: reverting any remaining decision to the default
/// makes the violation disappear. The plant is a same-term content rewrite,
/// which `AppendEntries` cannot see — only a replay exposes it, so the read on
/// the restarted replica is what turns it into a client-visible violation.
#[test]
fn a_planted_divergence_is_found_with_a_minimal_schedule() {
    use xraft_testkit::explore::{check_schedule, explore, Act, Choice, Scenario};
    let mut acts = vec![Act::Tick; 20];
    acts.push(Act::ProposeOnLeader {
        key: "k",
        value: "v1",
    });
    acts.extend([Act::Tick; 5]);
    acts.push(Act::Crash(3));
    acts.push(Act::Corrupt {
        node: 3,
        index: 2,
        key: "k",
        value: "wrong",
    });
    acts.push(Act::Restart(3));
    acts.extend([Act::Tick; 4]);
    acts.push(Act::Read { node: 3, key: "k" });
    acts.extend([Act::Tick; 3]);
    let sc = Scenario {
        sim: explore_cfg(7),
        acts,
        tail: 1,
        max_states: 800,
    };
    let report = explore(&sc);
    let v = report
        .violation
        .expect("the planted log divergence was not found");
    eprintln!("violation: {} after {} states", v.message, report.states);
    assert!(
        check_schedule(&sc, &v.schedule).is_some(),
        "the reported schedule does not reproduce the violation"
    );
    for i in 0..v.schedule.len() {
        if v.schedule[i] == Choice::default() {
            continue;
        }
        let mut trial = v.schedule.clone();
        trial[i] = Choice::default();
        assert!(
            check_schedule(&sc, &trial).is_none(),
            "decision {i} is redundant: the schedule was not minimized"
        );
    }
}

/// Fast proposals, reads on arbitrary nodes, crashes and partitions: the
/// history still linearizes, replicas agree, and nothing stays unresolved.
#[test]
fn fast_mode_chaos_keeps_linearizability() {
    let seeds: u64 = std::env::var("XRAFT_FAST_SEEDS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(6);
    let (mut fast, mut attempts) = (0usize, 0usize);
    for seed in 0..seeds {
        let mut sim = Sim::new(fast_cfg(3, 120 + seed));
        elect_stable_leader(&mut sim);
        let mut rng = xraft_core::Rng::new(seed * 7919 + 17);
        let mut seq = 0u64;
        let mut fast_steps = 0usize;
        for step in 0..50u64 {
            match rng.next_u64() % 10 {
                0..=3 => {
                    let node = 1 + rng.next_u64() % 3;
                    seq += 1;
                    fast_steps += 1;
                    match sim.propose_fast(
                        node,
                        3,
                        seq,
                        &format!("k{}", step % 3),
                        &format!("v{step}"),
                    ) {
                        Ok(_) => fast += 1,
                        Err(e) => {
                            eprintln!("seed {seed} step {step}: fast write on node {node}: {e}")
                        }
                    }
                }
                4..=6 => {
                    let node = 1 + rng.next_u64() % 3;
                    let _ = sim.read(node, &format!("k{}", step % 3));
                }
                7 => {
                    if let Some(l) = sim.leader() {
                        sim.crash(l);
                    }
                    let _ = sim.wait_for_leader(400);
                }
                8 => {
                    sim.partition(vec![vec![1, 2], vec![3]]);
                    sim.run_ticks(10);
                    sim.heal();
                    let _ = sim.wait_for_leader(400);
                }
                _ => {
                    for id in 1..=3 {
                        let _ = sim.restart(id);
                    }
                    let _ = sim.wait_for_leader(400);
                }
            }
            sim.run_ticks(2);
            sim.check_invariants()
                .unwrap_or_else(|e| panic!("seed {seed} step {step}: {e}"));
        }
        sim.heal();
        for id in 1..=3 {
            let _ = sim.restart(id);
        }
        assert!(
            sim.run_until(|s| s.leader().is_some(), 400),
            "seed {seed}: leader"
        );
        sim.run_ticks(20);
        let _ = sim.settle_unsettled(400);
        check_linearizable(sim.history()).unwrap_or_else(|e| panic!("seed {seed}: {e}"));
        attempts += fast_steps;
        let dupes: Vec<u64> = (1..=3).map(|id| sim.fast_duplicates(id)).collect();
        eprintln!("seed {seed}: {fast}/{fast_steps} fast writes committed, duplicates skipped per node {dupes:?}");
    }
    // A sanity floor, not a per-seed one: a seed whose random walk crashes
    // two nodes early loses every proposal to "no quorum", which is the
    // correct outcome, so the sweep only requires that the fast path was
    // exercised on the whole.
    assert!(
        fast >= 5 && fast * 3 >= attempts,
        "fast path barely exercised: {fast} of {attempts} attempts committed"
    );
}
