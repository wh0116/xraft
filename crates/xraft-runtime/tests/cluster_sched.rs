//! Cluster-level scheduling foundation (§50.18): per-range view export and the
//! asynchronous migration trigger a central controller drives over the admin
//! endpoint. Here the primitives are exercised directly (the admin endpoints
//! are thin wrappers): export ranges, trigger a split in the background, poll
//! the job to Done, and verify the data moved.
#![cfg(feature = "migration")]
#![forbid(unsafe_code)]

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use xraft_core::{Config, NullTransport, Transport};
use xraft_kv::{KvOp, KvStateMachine};
use xraft_runtime::cluster::{self, JobState};
use xraft_runtime::{
    GroupHandle, MetaOp, MetaTable, Quota, Server, ServerConfig, ShardOp, TransportFactory,
};

fn factory() -> TransportFactory {
    Box::new(|_| Ok(Arc::new(NullTransport) as Arc<dyn Transport>))
}

fn wait_leader(h: &GroupHandle) {
    let t = Instant::now();
    while !h.is_leader() {
        assert!(t.elapsed() < Duration::from_secs(10), "no leader");
        std::thread::sleep(Duration::from_millis(5));
    }
}

fn propose(h: &GroupHandle, payload: Vec<u8>) {
    h.propose(payload)
        .unwrap()
        .wait_timeout(Duration::from_secs(10))
        .unwrap();
}

fn route(meta: &GroupHandle, key: &[u8]) -> u64 {
    let k = key.to_vec();
    meta.read_as(move |sm: &MetaTable| sm.route(10, &k))
        .unwrap()
        .wait_timeout(Duration::from_secs(10))
        .unwrap()
        .0
}

/// §50.18: export the tenant's ranges, trigger a background split via the
/// cluster primitive, poll the job to Done, and verify the suffix moved.
#[test]
fn cluster_export_and_async_split() {
    let server = Arc::new(
        Server::start(
            ServerConfig {
                workers: 2,
                fsync_threads: 1,
                ..Default::default()
            },
            factory(),
        )
        .unwrap(),
    );
    let meta = server
        .open_group(
            0,
            Config::new(1, vec![1]),
            MetaTable::new(),
            Box::new(xraft_core::MemLogStore::new()),
            None,
        )
        .unwrap();
    let g1 = server
        .open_group(
            1,
            Config::new(1, vec![1]),
            KvStateMachine::new(),
            Box::new(xraft_core::MemLogStore::new()),
            None,
        )
        .unwrap();
    let g2 = server
        .open_group(
            2,
            Config::new(1, vec![1]),
            KvStateMachine::new(),
            Box::new(xraft_core::MemLogStore::new()),
            None,
        )
        .unwrap();
    for h in [&meta, &g1, &g2] {
        wait_leader(h);
    }
    propose(
        &meta,
        MetaOp::CreateTenant {
            id: 10,
            quota: Quota::unlimited(),
        }
        .encode(),
    );
    propose(
        &meta,
        MetaOp::Shard {
            tenant: 10,
            op: ShardOp::Assign {
                start: Vec::new(),
                group: 1,
            },
        }
        .encode(),
    );
    propose(
        &meta,
        MetaOp::Shard {
            tenant: 10,
            op: ShardOp::Assign {
                start: b"m".to_vec(),
                group: 1,
            },
        }
        .encode(),
    );
    for i in 0..200 {
        propose(&g1, KvOp::put(format!("m{i:03}"), format!("v{i}")));
    }
    propose(&g1, KvOp::put("a", "1"));

    // Export: two ranges, the suffix carrying the 200 keys.
    let ranges = cluster::export_ranges(&server, 0, 10).unwrap();
    assert_eq!(ranges.len(), 2, "{ranges:?}");
    let suffix = ranges.iter().find(|r| r.start == b"m").unwrap();
    assert_eq!(suffix.keys, 200);
    assert!(suffix.ops >= 200, "op counts exported");
    // The line protocol roundtrips the boundaries.
    let text = cluster::ranges_text(&ranges);
    assert!(
        text.contains("range - 6d"),
        "root start empty, end 'm': {text}"
    );

    // Trigger a background split of the suffix to group 2.
    let jobs = Arc::new(cluster::MigrationJobs::new());
    let id = cluster::trigger(
        &server,
        &jobs,
        cluster::MigrateRequest {
            meta_group: 0,
            tenant: 10,
            op: "split".to_string(),
            start: b"m".to_vec(),
            end: Vec::new(),
            target: 2,
            routes: HashMap::new(),
        },
    )
    .unwrap();
    assert_eq!(jobs.state(id), Some(JobState::Running));
    let t = Instant::now();
    loop {
        match jobs.state(id) {
            Some(JobState::Done) => break,
            Some(JobState::Failed(e)) => panic!("migration failed: {e}"),
            _ => {
                assert!(t.elapsed() < Duration::from_secs(30), "job did not finish");
                std::thread::sleep(Duration::from_millis(20));
            }
        }
    }
    // The upper half of the suffix moved to group 2; the lower half stays.
    assert_eq!(route(&meta, b"m199"), 2, "upper half on 2");
    assert_eq!(route(&meta, b"m000"), 1, "lower half stays on 1");
    assert_eq!(route(&meta, b"a"), 1, "root untouched");
    assert!(g1.error().is_none() && g2.error().is_none());
    Arc::try_unwrap(server).ok().unwrap().shutdown().unwrap();
}
