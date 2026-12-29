//! Cluster-level shard scheduling foundation (§50.18): per-range view export
//! and an asynchronous migration trigger, so a central controller can collect
//! every node's ranges, plan split/merge cluster-wide, and trigger the executor
//! on the node that leads the source group.
//!
//! The in-process [`crate::scheduler::ShardScheduler`] manages a tenant whose
//! source groups this process leads. This module exposes the same primitives
//! over the admin endpoint: `GET /ranges` exports the local ranges' keys/load,
//! `POST /migrate` starts an executor in the background (a migration is a long
//! task, so the call returns a job id immediately) and `GET /migrate?id` polls
//! it. The executor still requires the source leader locally; meta/target may
//! be remote ([`MigGroup::Remote`]).
#![forbid(unsafe_code)]

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use xraft_core::{Error, Result};
use xraft_kv::KvStateMachine;

use crate::migrate::{merge_range, split_key, split_range, MigGroup, MigrateOptions};
use crate::server::Server;

/// One range of a tenant as a cluster controller sees it (§50.18). `ops` is the
/// cumulative data-op count of the range's keys; the controller attributes load
/// by the delta across its own sampling rounds.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RangeInfo {
    pub start: Vec<u8>,
    pub end: Vec<u8>,
    pub group: u64,
    pub keys: u64,
    pub ops: u64,
}

/// Export the tenant's ranges whose source group is hosted (and led) here.
/// Ranges led by other nodes are exported by those nodes; the controller merges
/// the per-node views into the whole shard map.
pub fn export_ranges(server: &Server, meta_group: u64, tenant: u64) -> Result<Vec<RangeInfo>> {
    let meta = server.group(meta_group).ok_or(Error::NotStarted)?;
    let opts = MigrateOptions::default();
    let (table, _) = meta
        .read_as(|sm: &crate::meta::MetaTable| sm.clone())?
        .wait_timeout(opts.step_timeout)?;
    let Some(t) = table.tenant(tenant) else {
        return Ok(Vec::new());
    };
    let raw = t.shards.ranges();
    let mut out = Vec::new();
    for (i, (start, group)) in raw.iter().enumerate() {
        let end = raw.get(i + 1).map(|(s, _)| s.clone()).unwrap_or_default();
        let Some(h) = server.group(*group) else {
            continue; // led elsewhere; that node exports it
        };
        if !h.is_leader() {
            continue;
        }
        let (s, e) = (
            String::from_utf8(start.clone()).unwrap_or_default(),
            String::from_utf8(end.clone()).unwrap_or_default(),
        );
        let (keys, _) = h
            .read_as(move |sm: &KvStateMachine| sm.range_pairs(&s, &e).len() as u64)?
            .wait_timeout(opts.step_timeout)?;
        let (s, e) = (
            String::from_utf8(start.clone()).unwrap_or_default(),
            String::from_utf8(end.clone()).unwrap_or_default(),
        );
        let (ops, _) = h
            .read_as(move |sm: &KvStateMachine| {
                sm.range_op_counts(&s, &e)
                    .iter()
                    .map(|(_, c)| c)
                    .sum::<u64>()
            })?
            .wait_timeout(opts.step_timeout)?;
        out.push(RangeInfo {
            start: start.clone(),
            end,
            group: *group,
            keys,
            ops,
        });
    }
    Ok(out)
}

/// Outcome of a background migration job.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum JobState {
    Running,
    Done,
    Failed(String),
}

/// Registry of background migration jobs (§50.18), shared by the admin
/// endpoint's connections. A job runs the executor on its own thread; the
/// controller polls [`MigrationJobs::state`] until it leaves `Running`.
#[derive(Debug, Default)]
pub struct MigrationJobs {
    next: AtomicU64,
    jobs: Mutex<HashMap<u64, JobState>>,
}

impl MigrationJobs {
    pub fn new() -> Self {
        Self::default()
    }

    fn create(&self) -> u64 {
        let id = self.next.fetch_add(1, Ordering::Relaxed);
        self.jobs.lock().unwrap().insert(id, JobState::Running);
        id
    }

    fn finish(&self, id: u64, result: Result<crate::migrate::MigrationReport>) {
        let state = match result {
            Ok(_) => JobState::Done,
            Err(e) => JobState::Failed(format!("{e}")),
        };
        self.jobs.lock().unwrap().insert(id, state);
    }

    /// The current state of a job, or `None` if unknown.
    pub fn state(&self, id: u64) -> Option<JobState> {
        self.jobs.lock().unwrap().get(&id).cloned()
    }
}

/// A cluster migration request (§50.18): the parsed `POST /migrate` payload.
/// `op` is `"split"` or `"merge"`; `routes` maps a group id to the node leading
/// it when that group (meta or target) is remote.
#[derive(Debug, Clone)]
pub struct MigrateRequest {
    pub meta_group: u64,
    pub tenant: u64,
    pub op: String,
    pub start: Vec<u8>,
    pub end: Vec<u8>,
    pub target: u64,
    pub routes: HashMap<u64, u64>,
}

/// Start a split (`op = "split"`) or merge (`op = "merge"`) of `[start, end)`
/// to `target` in the background, returning a job id. The source group (the
/// range's owner) must be led here; meta/target may be remote (routed via
/// `routes`). The split key is the range's median, computed at trigger time.
pub fn trigger(
    server: &Arc<Server>,
    jobs: &Arc<MigrationJobs>,
    req: MigrateRequest,
) -> Result<u64> {
    let MigrateRequest {
        meta_group,
        tenant,
        op,
        start,
        end,
        target,
        routes,
    } = req;
    if op != "split" && op != "merge" {
        return Err(Error::InvalidConfig("op must be split or merge".into()));
    }
    let opts = MigrateOptions::default();
    let meta = mig_group(server, meta_group, &routes);
    let table = meta.read_meta(&opts)?;
    let src_group = table.route(tenant, &start);
    let source = server
        .group(src_group)
        .filter(|h| h.is_leader())
        .ok_or(Error::NotLeader {
            leader_hint: server.group(src_group).and_then(|h| h.leader_id()),
        })?;
    let target_mg = mig_group(server, target, &routes);
    // The split key is the median of the source range, read now.
    let at = if op == "split" {
        let (s, e) = (
            String::from_utf8(start.clone()).unwrap_or_default(),
            String::from_utf8(end.clone()).unwrap_or_default(),
        );
        let (pairs, _) = source
            .read_as(move |sm: &KvStateMachine| sm.range_pairs(&s, &e))?
            .wait_timeout(opts.step_timeout)?;
        let s = String::from_utf8(start.clone()).unwrap_or_default();
        split_key(&pairs, &s)
            .map(|k| k.into_bytes())
            .ok_or_else(|| Error::InvalidConfig("range too small to split".into()))?
    } else {
        Vec::new()
    };
    let id = jobs.create();
    let jobs2 = jobs.clone();
    std::thread::spawn(move || {
        let result = if op == "split" {
            split_range(&meta, &source, &target_mg, tenant, &start, &end, &at, &opts)
        } else {
            merge_range(&meta, &source, &target_mg, tenant, &start, &end, &opts)
        };
        jobs2.finish(id, result);
    });
    Ok(id)
}

/// A group handle for the executor: local if led here, else remote (seeding its
/// route from `routes`).
fn mig_group(server: &Arc<Server>, group: u64, routes: &HashMap<u64, u64>) -> MigGroup {
    if let Some(h) = server.group(group) {
        if h.is_leader() {
            return MigGroup::Local(h);
        }
    }
    if let Some(&node) = routes.get(&group) {
        server.set_migration_route(group, node);
    }
    MigGroup::Remote(server.remote_group(group))
}

/// Render range views as a line protocol the controller parses:
/// `range <start-hex> <end-hex> <group> <keys> <ops>` per line.
pub fn ranges_text(ranges: &[RangeInfo]) -> String {
    let mut out = String::new();
    for r in ranges {
        out.push_str(&format!(
            "range {} {} {} {} {}\n",
            hex(&r.start),
            hex(&r.end),
            r.group,
            r.keys,
            r.ops
        ));
    }
    out
}

fn hex(b: &[u8]) -> String {
    if b.is_empty() {
        return "-".to_string();
    }
    b.iter().map(|x| format!("{x:02x}")).collect()
}

/// Parse a hex range boundary (`-` = empty) from the line protocol.
pub fn unhex(s: &str) -> Option<Vec<u8>> {
    if s == "-" {
        return Some(Vec::new());
    }
    if s.len() % 2 != 0 {
        return None;
    }
    (0..s.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&s[i..i + 2], 16).ok())
        .collect()
}
