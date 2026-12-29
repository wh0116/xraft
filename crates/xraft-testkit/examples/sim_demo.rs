//! End-to-end tour of the deterministic simulator: election, replication, a
//! follower crash + restart, a membership change (learner → voter → removed),
//! and invariant checks.
//!
//! Run with: cargo run -p xraft-testkit --example sim_demo

use xraft_core::ConfChange;
use xraft_testkit::{check_linearizable, Sim, SimConfig};

fn main() {
    let mut sim = Sim::new(SimConfig {
        ids: vec![1, 2, 3],
        election_tick: 10,
        heartbeat_tick: 2,
        seed: 42,
        pre_vote: true,
        check_quorum: true,
        lease_read: true,
        follower_lease_read: true,
        entropy_audit: true,
        snapshot_chunk_bytes: 1024 * 1024,
        snapshot_window: 4,
        fast_mode: false,
    });

    let leader = sim.wait_for_leader(300).expect("leader");
    sim.run_until(|s| s.applied(leader) >= 1, 300);
    println!("tick {:>3}: elected leader {leader}", sim.tick());

    for i in 0..5 {
        let idx = sim
            .propose(leader, &format!("key{i}"), &format!("value{i}"))
            .unwrap();
        println!(
            "tick {:>3}: put key{i} committed at index {idx} (applied={})",
            sim.tick(),
            sim.applied(leader)
        );
    }

    let follower = if leader == 1 { 2 } else { 1 };
    sim.crash(follower);
    println!("tick {:>3}: crashed follower {follower}", sim.tick());
    for i in 5..8 {
        sim.propose(leader, &format!("key{i}"), &format!("value{i}"))
            .unwrap();
    }
    println!(
        "tick {:>3}: wrote 3 more keys with {follower} down",
        sim.tick()
    );

    sim.restart(follower).unwrap();
    sim.run_until(|s| s.applied(follower) >= 9, 300);
    println!(
        "tick {:>3}: restarted {follower}, caught up to applied={}",
        sim.tick(),
        sim.applied(follower)
    );

    // Membership: a fourth server joins as a learner (receives the log, never
    // votes), catches up, is promoted to a voter through a joint
    // configuration, and is then removed again.
    sim.add_learner(leader, 4).unwrap();
    sim.run_until(|s| s.applied(4) >= 9, 300);
    println!(
        "tick {:>3}: node 4 joined as learner, applied={} voters={:?}",
        sim.tick(),
        sim.applied(4),
        sim.membership(4).unwrap().voters
    );
    sim.conf_change(leader, ConfChange::add_voter(4)).unwrap();
    sim.run_until(|s| !s.in_joint_conf(leader), 300);
    println!(
        "tick {:>3}: promoted node 4 to voter, joint transition complete, voters={:?}",
        sim.tick(),
        sim.membership(leader).unwrap().voters
    );
    sim.propose(leader, "with-4", "yes").unwrap();
    sim.run_until(|s| s.applied(4) >= 11, 300);

    sim.conf_change(leader, ConfChange::remove(4)).unwrap();
    sim.run_until(|s| !s.in_joint_conf(leader), 300);
    println!(
        "tick {:>3}: removed node 4, voters={:?}",
        sim.tick(),
        sim.membership(leader).unwrap().voters
    );

    for id in 1..=4 {
        println!(
            "node {id}: role={:?} term={} applied={} kv={:?}",
            sim.role(id),
            sim.term(id).unwrap_or(0),
            sim.applied(id),
            sim.kv(id)
        );
    }

    sim.check_invariants().expect("raft invariants");
    check_linearizable(sim.history()).expect("linearizable history");
    println!(
        "OK: invariants hold, {} client operations are linearizable",
        sim.history().len()
    );
}
