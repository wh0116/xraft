//! Online range migration (§50.2): the executor that drives the meta phases
//! and moves the data, exactly once, with no downtime.
//!
//! ```text
//!   Copying ──▶ Forwarding ──▶ Handover ──▶ Cutover ──▶ Done
//!   register    source applies  reads redirect  freeze +   source data
//!               + forwards      to target       route →    deleted
//!                                               target
//! ```
//!
//! # Why fence repairs, not a snapshot copy
//!
//! A plain "copy the range, then switch" races with concurrent writes: a
//! backfilled old value can overwrite a newer forwarded one, and `Add` is not
//! idempotent. Instead a repair is an [`KvOp::EmitRange`] record proposed to
//! the **source**: at the record's apply index P the source's hook reads its
//! **current** range and forwards one wholesale [`KvOp::ReplaceRange`] tagged
//! P. Reading at apply time (not propose time) is what makes the fence
//! consistent with its index: every op ≤ P is in it, every op > P forwards
//! after it through the same log order. The target replaces the range,
//! keeping any key a newer forward already touched, and records the fence so
//! late forwards ≤ P (leader-change duplicates, retries) are skipped — a
//! deleted key cannot resurrect. This is what makes backfill, leader-change
//! gaps and crash recovery all the same safe operation.
//!
//! The source keeps applying locally through Handover (only reads redirect):
//! a frozen source would miss post-freeze writes, and a fence reading it
//! would delete them on the target. The freeze happens at Cutover, and the
//! freeze record itself emits a final fence at its index — everything ≤ it is
//! fenced, everything after it forwards.
//!
//! # Scope
//!
//! The executor runs on the **source** group's leader (the forwarder is local
//! to it). The meta and target groups may be local or remote: a [`MigGroup`]
//! wraps either a local [`GroupHandle`] or a [`RemoteGroup`] reached over the
//! cross-node migration channel (§50.8/§50.9 — wire propose/read with version
//! gating and `NotLeader` re-routing). Only the source must be led here. Every
//! step is idempotent, so a crashed executor resumes from the phase persisted
//! in the meta group.
#![forbid(unsafe_code)]

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use xraft_core::{Command, Error, Result, StateMachine};
use xraft_kv::{KvOp, KvStateMachine};

use crate::meta::{MetaOp, MetaTable, MigrationOp, MigrationPhase};
use crate::migration_net::{decode_pairs, MigrationNet, Route, READ_HIGH, READ_META, READ_RANGE};
use crate::server::GroupHandle;
use crate::shard::ShardOp;
use crate::ProposalOk;

/// Knobs of the migration executor.
#[derive(Debug, Clone)]
pub struct MigrateOptions {
    /// Budget of one propose/read step.
    pub step_timeout: Duration,
    /// Keys per repair batch (one log append per batch).
    pub batch_keys: usize,
}

impl Default for MigrateOptions {
    fn default() -> Self {
        MigrateOptions {
            step_timeout: Duration::from_secs(10),
            batch_keys: 256,
        }
    }
}

/// What one migration did. The counts are diagnostic (a pre-fence read of
/// both sides); the repair itself is the wholesale fence, whose content the
/// source reads at each record's apply index.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct MigrationReport {
    /// Keys that differed while the source still served reads (Forwarding).
    pub backfilled: usize,
    /// Keys that differed after reads moved to the target (Handover).
    pub repaired: usize,
    /// Stale target keys at the pre-fence read.
    pub deleted: usize,
    /// The last fence record's apply index on the source.
    pub fence_index: u64,
}

/// A group the executor drives, local or remote (§50.9). The source is always
/// a local [`GroupHandle`]; meta and target may be either. A remote group is
/// reached over the migration channel: propose and the fixed read shapes
/// (whole meta table, KV range, forwarded high-water) travel the wire to its
/// leader, with `NotLeader` hints re-routing the retry.
#[derive(Clone)]
pub enum MigGroup {
    /// Hosted and driven in this process.
    Local(GroupHandle),
    /// Reached over the cross-node migration channel.
    Remote(RemoteGroup),
}

/// A remote group handle (§50.9): the group id plus the shared migration
/// channel. If the group happens to be hosted locally it is served in-process
/// (a follower still serves linearizable reads via Follower ReadIndex);
/// otherwise every operation goes over the wire to its leader.
#[derive(Clone)]
pub struct RemoteGroup {
    net: Arc<MigrationNet>,
    group: u64,
}

impl RemoteGroup {
    pub(crate) fn new(net: Arc<MigrationNet>, group: u64) -> Self {
        RemoteGroup { net, group }
    }

    fn local(&self) -> Option<GroupHandle> {
        self.net.registry.lock().unwrap().get(&self.group).cloned()
    }

    /// Retry a remote operation until `opts.step_timeout`, re-routing on a
    /// `NotLeader` hint. The route table is filled by the scheduler and healed
    /// by ack hints; an unknown route is retryable, not fatal.
    fn retry<T>(&self, opts: &MigrateOptions, mut f: impl FnMut(u64) -> Result<T>) -> Result<T> {
        let deadline = Instant::now() + opts.step_timeout;
        let mut last;
        loop {
            match self.net.resolve(self.group) {
                Route::Remote(node) => match f(node) {
                    Ok(v) => return Ok(v),
                    Err(Error::NotLeader {
                        leader_hint: Some(h),
                    }) => {
                        self.net.set_route(self.group, h);
                        last = Error::NotLeader {
                            leader_hint: Some(h),
                        };
                    }
                    Err(e) => last = e,
                },
                Route::Unknown => last = Error::NotStarted,
                // A locally-led group is served in-process by the caller.
                Route::Local => last = Error::NotStarted,
            }
            if Instant::now() >= deadline {
                return Err(last);
            }
            std::thread::sleep(Duration::from_millis(20));
        }
    }

    fn propose(&self, payload: Vec<u8>, opts: &MigrateOptions) -> Result<ProposalOk> {
        if let Some(h) = self.local() {
            if h.is_leader() {
                return h.propose(payload)?.wait_timeout(opts.step_timeout);
            }
        }
        self.retry(opts, |node| {
            self.net
                .send_forward(0, self.group, node, vec![payload.clone()])
        })
    }

    /// Propose a batch of control ops as ONE log batch (§50.20): one wire
    /// forward + one ack when remote, one `propose_commands` when local. The ops
    /// apply in order, atomically, so consecutive setup ops to the same target
    /// pay one round trip instead of one per op (the control-plane counterpart
    /// of the data-plane batching in §50.15).
    fn propose_batch(&self, payloads: Vec<Vec<u8>>, opts: &MigrateOptions) -> Result<ProposalOk> {
        if let Some(h) = self.local() {
            if h.is_leader() {
                return h
                    .propose_commands(payloads.into_iter().map(Command::plain).collect())?
                    .wait_timeout(opts.step_timeout);
            }
        }
        self.retry(opts, |node| {
            self.net.send_forward(0, self.group, node, payloads.clone())
        })
    }

    fn read_meta(&self, opts: &MigrateOptions) -> Result<MetaTable> {
        if let Some(h) = self.local() {
            let (t, _) = h
                .read_as(|sm: &MetaTable| sm.clone())?
                .wait_timeout(opts.step_timeout)?;
            return Ok(t);
        }
        let bytes = self.retry(opts, |node| {
            self.net
                .send_read(self.group, node, READ_META, String::new(), String::new(), 0)
        })?;
        let mut t = MetaTable::new();
        t.restore(&bytes);
        Ok(t)
    }

    fn read_range(
        &self,
        start: &str,
        end: &str,
        opts: &MigrateOptions,
    ) -> Result<Vec<(String, String)>> {
        if let Some(h) = self.local() {
            let (s, e) = (start.to_string(), end.to_string());
            let (p, _) = h
                .read_as(move |sm: &KvStateMachine| sm.range_pairs(&s, &e))?
                .wait_timeout(opts.step_timeout)?;
            return Ok(p);
        }
        let bytes = self.retry(opts, |node| {
            self.net.send_read(
                self.group,
                node,
                READ_RANGE,
                start.to_string(),
                end.to_string(),
                0,
            )
        })?;
        decode_pairs(&bytes)
    }

    fn read_forwarded_high(&self, source: u64, opts: &MigrateOptions) -> Result<u64> {
        if let Some(h) = self.local() {
            let (v, _) = h
                .read_as(move |sm: &KvStateMachine| sm.forwarded_high(source))?
                .wait_timeout(opts.step_timeout)?;
            return Ok(v);
        }
        let bytes = self.retry(opts, |node| {
            self.net.send_read(
                self.group,
                node,
                READ_HIGH,
                String::new(),
                String::new(),
                source,
            )
        })?;
        let arr: [u8; 8] = bytes
            .get(..8)
            .and_then(|b| b.try_into().ok())
            .ok_or_else(|| Error::Protocol("truncated forwarded high-water ack".into()))?;
        Ok(u64::from_le_bytes(arr))
    }
}

impl MigGroup {
    /// Wrap a local group handle.
    pub fn local(h: GroupHandle) -> Self {
        MigGroup::Local(h)
    }

    /// The Raft group id.
    pub fn group(&self) -> u64 {
        match self {
            MigGroup::Local(h) => h.group(),
            MigGroup::Remote(r) => r.group,
        }
    }

    /// Whether this process leads the group (a remote group is not led here).
    pub fn is_leader(&self) -> bool {
        match self {
            MigGroup::Local(h) => h.is_leader(),
            MigGroup::Remote(_) => false,
        }
    }

    fn propose(&self, payload: Vec<u8>, opts: &MigrateOptions) -> Result<ProposalOk> {
        match self {
            MigGroup::Local(h) => h.propose(payload)?.wait_timeout(opts.step_timeout),
            MigGroup::Remote(r) => r.propose(payload, opts),
        }
    }

    /// Propose a batch of control ops as one log batch, local or remote (§50.20).
    fn propose_batch(&self, payloads: Vec<Vec<u8>>, opts: &MigrateOptions) -> Result<ProposalOk> {
        match self {
            MigGroup::Local(h) => h
                .propose_commands(payloads.into_iter().map(Command::plain).collect())?
                .wait_timeout(opts.step_timeout),
            MigGroup::Remote(r) => r.propose_batch(payloads, opts),
        }
    }

    /// Read the whole meta table, linearizably (local or remote).
    pub fn read_meta(&self, opts: &MigrateOptions) -> Result<MetaTable> {
        match self {
            MigGroup::Local(h) => {
                let (t, _) = h
                    .read_as(|sm: &MetaTable| sm.clone())?
                    .wait_timeout(opts.step_timeout)?;
                Ok(t)
            }
            MigGroup::Remote(r) => r.read_meta(opts),
        }
    }

    fn read_range(
        &self,
        start: &str,
        end: &str,
        opts: &MigrateOptions,
    ) -> Result<Vec<(String, String)>> {
        match self {
            MigGroup::Local(h) => {
                let (s, e) = (start.to_string(), end.to_string());
                let (p, _) = h
                    .read_as(move |sm: &KvStateMachine| sm.range_pairs(&s, &e))?
                    .wait_timeout(opts.step_timeout)?;
                Ok(p)
            }
            MigGroup::Remote(r) => r.read_range(start, end, opts),
        }
    }

    fn read_forwarded_high(&self, source: u64, opts: &MigrateOptions) -> Result<u64> {
        match self {
            MigGroup::Local(h) => {
                let (v, _) = h
                    .read_as(move |sm: &KvStateMachine| sm.forwarded_high(source))?
                    .wait_timeout(opts.step_timeout)?;
                Ok(v)
            }
            MigGroup::Remote(r) => r.read_forwarded_high(source, opts),
        }
    }
}

fn read_meta(meta: &MigGroup, opts: &MigrateOptions) -> Result<MetaTable> {
    meta.read_meta(opts)
}

fn advance(
    meta: &MigGroup,
    tenant: u64,
    start: &[u8],
    phase: MigrationPhase,
    opts: &MigrateOptions,
) -> Result<()> {
    let op = MetaOp::Migration {
        tenant,
        op: MigrationOp::Advance {
            start: start.to_vec(),
            phase,
        },
    };
    read_meta(meta, opts)?.validate(&op)?;
    meta.propose(op.encode(), opts)?;
    if phase == MigrationPhase::Cutover {
        // A concurrent quota race may have aborted the migration at apply
        // (§50.17): the record is gone and routing never moved. Refuse here,
        // BEFORE the Cutover phase freezes/deletes the source — no data loss.
        if read_meta(meta, opts)?.migration(tenant, start).is_none() {
            return Err(Error::InvalidConfig(
                "migration aborted at cutover: quota exceeded".into(),
            ));
        }
    }
    Ok(())
}

/// One fence repair: propose [`KvOp::EmitRange`] records to the **source**,
/// tiling `[start, end)` in chunks of ≤ `batch_keys` keys so one ReplaceRange
/// forward stays bounded. The source's hook reads the range at each record's
/// apply index and forwards the wholesale replacement — repairs travel the
/// source's log order against ordinary forwards, and a fence proposed
/// straight to the target could overtake them and strand history (§50.2).
/// The pre-reads below only pick chunk boundaries and diagnostic counts; the
/// fence content is read at apply time, so concurrent writes cannot stale it.
/// Returns (differing keys, stale target keys, last record index).
fn fence_repair(
    source: &GroupHandle,
    target: &MigGroup,
    start: &str,
    end: &str,
    opts: &MigrateOptions,
) -> Result<(usize, usize, u64)> {
    let s = start.to_string();
    let e = end.to_string();
    let (pairs, _) = source
        .read_as(move |sm: &KvStateMachine| sm.range_pairs(&s, &e))?
        .wait_timeout(opts.step_timeout)?;
    let tpairs = target.read_range(start, end, opts)?;
    let tmap: BTreeMap<&str, &str> = tpairs
        .iter()
        .map(|(k, v)| (k.as_str(), v.as_str()))
        .collect();
    let skeys: BTreeSet<&str> = pairs.iter().map(|(k, _)| k.as_str()).collect();
    let puts = pairs
        .iter()
        .filter(|(k, v)| tmap.get(k.as_str()) != Some(&v.as_str()))
        .count();
    let deletes = tpairs
        .iter()
        .filter(|(k, _)| !skeys.contains(k.as_str()))
        .count();
    let step = opts.batch_keys.max(1);
    let mut lo = start.to_string();
    let mut i = step;
    while i < pairs.len() {
        let hi = pairs[i].0.clone();
        emit_range(source, target, &lo, &hi, opts)?;
        lo = hi;
        i += step;
    }
    let fence = emit_range(source, target, &lo, end, opts)?;
    Ok((puts, deletes, fence))
}

fn emit_range(
    source: &GroupHandle,
    target: &MigGroup,
    start: &str,
    end: &str,
    opts: &MigrateOptions,
) -> Result<u64> {
    let ok = source
        .propose(
            KvOp::EmitRange {
                start: start.to_string(),
                end: end.to_string(),
                target: target.group(),
            }
            .encode(),
        )?
        .wait_timeout(opts.step_timeout)?;
    Ok(ok.last_index)
}

/// Poll until the target has applied forwards from `source` up to `at_least`
/// (its high-water mark). The fence at that index is the last forward ≤ it in
/// log order, so this is the catch-up barrier before the target serves locally.
fn wait_forwarded(
    target: &MigGroup,
    source: u64,
    at_least: u64,
    opts: &MigrateOptions,
) -> Result<()> {
    let deadline = Instant::now() + opts.step_timeout;
    loop {
        let h = target.read_forwarded_high(source, opts)?;
        if h >= at_least {
            return Ok(());
        }
        if Instant::now() >= deadline {
            return Err(Error::ProposalDropped);
        }
        std::thread::sleep(Duration::from_millis(10));
    }
}

/// Migrate `[start, end)` (empty end = to the end) from `source` to `target`
/// within `tenant`, driving the meta phases to Done. Idempotent: a crashed
/// executor resumes from the persisted phase; an already-migrated range (no
/// record, route at the target) returns an empty report.
///
/// This process must lead the **source**; meta and target may be remote
/// ([`MigGroup::Remote`]). The source keeps its handover state after Done
/// (stale clients are still forwarded/redirected); the target keeps its dedup
/// table.
pub fn migrate_range(
    meta: &MigGroup,
    source: &GroupHandle,
    target: &MigGroup,
    tenant: u64,
    start: &[u8],
    end: &[u8],
    opts: &MigrateOptions,
) -> Result<MigrationReport> {
    if !source.is_leader() {
        return Err(Error::NotLeader {
            leader_hint: source.leader_id(),
        });
    }
    let s = String::from_utf8(start.to_vec())
        .map_err(|_| Error::InvalidConfig("migration start is not utf8".into()))?;
    let e = String::from_utf8(end.to_vec())
        .map_err(|_| Error::InvalidConfig("migration end is not utf8".into()))?;
    let sg = source.group();
    let tg = target.group();
    let mut report = MigrationReport::default();
    let table = read_meta(meta, opts)?;
    let mut phase = match table.migration(tenant, start) {
        Some(m) => m.phase,
        None => {
            if table.route(tenant, start) == tg {
                return Ok(report); // already migrated (resume after Done)
            }
            let op = MetaOp::Migration {
                tenant,
                op: MigrationOp::Begin {
                    start: start.to_vec(),
                    end: end.to_vec(),
                    source: sg,
                    target: tg,
                },
            };
            table.validate(&op)?;
            meta.propose(op.encode(), opts)?;
            MigrationPhase::Copying
        }
    };
    loop {
        match phase {
            MigrationPhase::Copying => {
                // The target may carry a stale handover of this range from a
                // previous (reverse) migration: clear it so the target applies
                // locally again. Its dedup table stays (a different source
                // forwards now).
                // Clear any stale handover of this range (from a previous
                // reverse migration) so the target applies locally again, and
                // set the redirect that sends misrouted writes/reads back to the
                // source (the pre-Cutover authority) — a client with a cached
                // route must not apply locally on the target, where a fence
                // repair would overwrite it. Cleared at Cutover. Both go as ONE
                // batch (§50.20): one round trip when the target is remote, and
                // no window where the handover is cleared but the redirect is not.
                target.propose_batch(
                    vec![
                        KvOp::ClearMigration { start: s.clone() }.encode(),
                        KvOp::RedirectRange {
                            start: s.clone(),
                            end: e.clone(),
                            target: sg,
                        }
                        .encode(),
                    ],
                    opts,
                )?;
                // Forwarding on the source first, then the meta phase: a crash
                // in between resumes here and re-proposes both (idempotent).
                source
                    .propose(
                        KvOp::HandoverRange {
                            start: s.clone(),
                            end: e.clone(),
                            target: tg,
                            local: true,
                            reads: false,
                        }
                        .encode(),
                    )?
                    .wait_timeout(opts.step_timeout)?;
                advance(meta, tenant, start, MigrationPhase::Forwarding, opts)?;
                phase = MigrationPhase::Forwarding;
            }
            MigrationPhase::Forwarding => {
                // Resume may land here before the target redirect was set.
                target.propose(
                    KvOp::RedirectRange {
                        start: s.clone(),
                        end: e.clone(),
                        target: sg,
                    }
                    .encode(),
                    opts,
                )?;
                let (puts, deletes, p) = fence_repair(source, target, &s, &e, opts)?;
                report.backfilled += puts;
                report.deleted += deletes;
                report.fence_index = p;
                // Reads move to the target *before* the route changes (no
                // stale read). The source keeps applying locally so the next
                // fence still reads every op ≤ its index (§50.2).
                source
                    .propose(
                        KvOp::HandoverRange {
                            start: s.clone(),
                            end: e.clone(),
                            target: tg,
                            local: true,
                            reads: true,
                        }
                        .encode(),
                    )?
                    .wait_timeout(opts.step_timeout)?;
                advance(meta, tenant, start, MigrationPhase::Handover, opts)?;
                phase = MigrationPhase::Handover;
            }
            MigrationPhase::Handover => {
                // Repair once more so nothing ≤ P is missing (a leader change
                // or crash can drop forwards, §50).
                let (puts, deletes, p) = fence_repair(source, target, &s, &e, opts)?;
                report.repaired += puts;
                report.deleted += deletes;
                report.fence_index = p;
                advance(meta, tenant, start, MigrationPhase::Cutover, opts)?;
                phase = MigrationPhase::Cutover;
            }
            MigrationPhase::Cutover => {
                // Freeze the source (forward-only). The freeze record itself
                // emits a final fence at its index F: everything ≤ F is fenced,
                // everything after it forwards — no gap at the freeze.
                let frozen = source
                    .propose(
                        KvOp::HandoverRange {
                            start: s.clone(),
                            end: e.clone(),
                            target: tg,
                            local: false,
                            reads: true,
                        }
                        .encode(),
                    )?
                    .wait_timeout(opts.step_timeout)?;
                // Wait for the fence to land on the target before clearing its
                // redirect. Forwards of one source arrive in log order, so the
                // fence at F applying means every forward ≤ F applied too. Only
                // then may the target serve locally: a fence arriving *after*
                // ClearMigration would overwrite a write the new authority
                // already applied (§50.2). Stale forwards > F still apply after.
                wait_forwarded(target, sg, frozen.last_index, opts)?;
                source
                    .propose(
                        KvOp::DeleteRange {
                            start: s.clone(),
                            end: e.clone(),
                        }
                        .encode(),
                    )?
                    .wait_timeout(opts.step_timeout)?;
                // The target is the authority now: serve locally again. Its
                // dedup table stays (the source keeps forwarding stale clients).
                target.propose(KvOp::ClearMigration { start: s.clone() }.encode(), opts)?;
                advance(meta, tenant, start, MigrationPhase::Done, opts)?;
                phase = MigrationPhase::Done;
            }
            MigrationPhase::Done => break,
        }
    }
    Ok(report)
}

/// Split `[start, end)` at `at` and move the suffix to `target` (§50.2).
/// First assigns the suffix to the *source* (a new boundary, routing
/// unchanged — assigning straight to the target would route writes at an
/// empty group), then migrates it. Resumable: a suffix already at the target
/// skips the boundary step.
#[allow(clippy::too_many_arguments)] // the range bounds travel with the handles
pub fn split_range(
    meta: &MigGroup,
    source: &GroupHandle,
    target: &MigGroup,
    tenant: u64,
    start: &[u8],
    end: &[u8],
    at: &[u8],
    opts: &MigrateOptions,
) -> Result<MigrationReport> {
    if at <= start || (!end.is_empty() && at >= end) {
        return Err(Error::InvalidConfig("split key outside the range".into()));
    }
    let table = read_meta(meta, opts)?;
    let owner = table.route(tenant, at);
    if owner == source.group() {
        let op = MetaOp::Shard {
            tenant,
            op: ShardOp::Assign {
                start: at.to_vec(),
                group: source.group(),
            },
        };
        table.validate(&op)?;
        meta.propose(op.encode(), opts)?;
    } else if owner != target.group() {
        return Err(Error::InvalidConfig(
            "split key owned by neither source nor target".into(),
        ));
    }
    migrate_range(meta, source, target, tenant, at, end, opts)
}

/// Merge `[start, end)` into its predecessor on `target` (§50.2): migrate the
/// data first, then remove the boundary. `start` must not be the root.
/// Resumable: a range already at the target skips straight to the merge.
pub fn merge_range(
    meta: &MigGroup,
    source: &GroupHandle,
    target: &MigGroup,
    tenant: u64,
    start: &[u8],
    end: &[u8],
    opts: &MigrateOptions,
) -> Result<MigrationReport> {
    if start.is_empty() {
        return Err(Error::InvalidConfig("cannot merge the root range".into()));
    }
    let report = migrate_range(meta, source, target, tenant, start, end, opts)?;
    let table = read_meta(meta, opts)?;
    if table.route(tenant, start) == target.group() {
        let op = MetaOp::Shard {
            tenant,
            op: ShardOp::Merge {
                start: start.to_vec(),
            },
        };
        table.validate(&op)?;
        meta.propose(op.encode(), opts)?;
    }
    Ok(report)
}

/// The split key for a range: the median key, strictly after `start` so the
/// suffix is non-empty. `None` when the range has too few keys to split.
pub fn split_key(pairs: &[(String, String)], start: &str) -> Option<String> {
    let mid = pairs.get(pairs.len() / 2)?;
    if mid.0.as_str() > start {
        Some(mid.0.clone())
    } else {
        pairs.get(pairs.len() / 2 + 1).map(|(k, _)| k.clone())
    }
}
