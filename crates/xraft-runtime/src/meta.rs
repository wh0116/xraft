//! The metadata group's full state machine (§42): a multi-tenant shard map with
//! per-tenant quotas, plus a cluster member directory — all replicated as one
//! ordinary Raft group, exactly like [`crate::shard::ShardTable`] but richer.
//!
//! ```text
//!  MetaTable
//!  ├─ tenants:  id → { quota, ShardTable }     (isolated key spaces)
//!  └─ members:  node id → { peer, admin, frontend } addresses
//! ```
//!
//! # Tenants and isolation
//!
//! Each tenant owns its own [`ShardTable`]; a shard operation names its tenant
//! and can only touch that tenant's ranges. Cross-tenant operations do not exist
//! in the command set, so isolation is structural, not a check.
//!
//! # Quotas
//!
//! A tenant's [`Quota`] bounds its range count and distinct group count. The
//! check runs in [`MetaTable::validate`] before a command reaches the log (a
//! doomed command, once committed, would halt the group) and again on apply.
//!
//! # Member directory
//!
//! `members` maps a node id to its addresses so a client or controller can
//! discover the cluster from the metadata group itself, with a linearizable
//! read, instead of a static configuration.
#![forbid(unsafe_code)]

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant};

use xraft_core::{Entry, EntryType, Error, Result, StateMachine};

use crate::server::GroupHandle;
use crate::shard::{ShardOp, ShardTable};

/// Per-tenant limits. `u32::MAX` means unlimited on that dimension.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Quota {
    pub max_ranges: u32,
    pub max_groups: u32,
}

impl Quota {
    pub fn unlimited() -> Self {
        Quota {
            max_ranges: u32::MAX,
            max_groups: u32::MAX,
        }
    }

    fn encode(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(&self.max_ranges.to_le_bytes());
        out.extend_from_slice(&self.max_groups.to_le_bytes());
    }

    fn decode(buf: &[u8], p: &mut usize) -> Option<Quota> {
        let max_ranges = u32::from_le_bytes(buf.get(*p..*p + 4)?.try_into().ok()?);
        *p += 4;
        let max_groups = u32::from_le_bytes(buf.get(*p..*p + 4)?.try_into().ok()?);
        *p += 4;
        Some(Quota {
            max_ranges,
            max_groups,
        })
    }
}

/// A node's addresses in the member directory.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct MemberEntry {
    pub peer: String,
    pub admin: String,
    pub frontend: String,
}

impl MemberEntry {
    fn encode(&self, out: &mut Vec<u8>) {
        put_bytes(out, self.peer.as_bytes());
        put_bytes(out, self.admin.as_bytes());
        put_bytes(out, self.frontend.as_bytes());
    }

    fn decode(buf: &[u8], p: &mut usize) -> Option<MemberEntry> {
        let peer = String::from_utf8(read_bytes(buf, p)?).ok()?;
        let admin = String::from_utf8(read_bytes(buf, p)?).ok()?;
        let frontend = String::from_utf8(read_bytes(buf, p)?).ok()?;
        Some(MemberEntry {
            peer,
            admin,
            frontend,
        })
    }
}

/// One tenant: its quota and its isolated shard map.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Tenant {
    pub quota: Quota,
    pub shards: ShardTable,
}

/// Phase of a range migration (§50.2). The executor drives them in order;
/// `Done` removes the record. Re-committing the current phase is a no-op
/// (crash recovery), skipping or going backwards is refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MigrationPhase {
    /// Route still points at the source; the executor backfills the target.
    Copying,
    /// The source applies locally **and** forwards range writes to the target.
    Forwarding,
    /// Reads redirect to the target; the source keeps applying and forwarding
    /// (a fence must read every op ≤ its index). Precedes the route change.
    Handover,
    /// The route points at the target (`Assign` committed with this phase).
    Cutover,
    /// Terminal: the record is removed. The source keeps its handover state
    /// for stale clients; the target keeps its dedup table.
    Done,
}

impl MigrationPhase {
    fn next(self) -> Option<MigrationPhase> {
        match self {
            MigrationPhase::Copying => Some(MigrationPhase::Forwarding),
            MigrationPhase::Forwarding => Some(MigrationPhase::Handover),
            MigrationPhase::Handover => Some(MigrationPhase::Cutover),
            MigrationPhase::Cutover => Some(MigrationPhase::Done),
            MigrationPhase::Done => None,
        }
    }

    fn as_u8(self) -> u8 {
        match self {
            MigrationPhase::Copying => 0,
            MigrationPhase::Forwarding => 1,
            MigrationPhase::Handover => 2,
            MigrationPhase::Cutover => 3,
            MigrationPhase::Done => 4,
        }
    }

    fn from_u8(v: u8) -> Option<MigrationPhase> {
        match v {
            0 => Some(MigrationPhase::Copying),
            1 => Some(MigrationPhase::Forwarding),
            2 => Some(MigrationPhase::Handover),
            3 => Some(MigrationPhase::Cutover),
            4 => Some(MigrationPhase::Done),
            _ => None,
        }
    }
}

/// One in-flight range migration (§50.2): `[start, end)` moving from `source`
/// to `target`. Keyed by `(tenant, start)` in [`MetaTable`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Migration {
    pub end: Vec<u8>,
    pub source: u64,
    pub target: u64,
    pub phase: MigrationPhase,
}

/// A migration command, scoped to one tenant.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MigrationOp {
    /// Register `[start, end)` (empty end = to the end) moving source→target.
    /// `start` must be an existing boundary owned by `source`, and `end` the
    /// next boundary: a migration moves exactly one whole range.
    Begin {
        start: Vec<u8>,
        end: Vec<u8>,
        source: u64,
        target: u64,
    },
    /// Advance to `phase` (or re-commit the current one, idempotently).
    /// `Cutover` also commits `Assign(start → target)`; `Done` removes the
    /// record.
    Advance {
        start: Vec<u8>,
        phase: MigrationPhase,
    },
}

impl MigrationOp {
    fn encode(&self, buf: &mut Vec<u8>) {
        match self {
            MigrationOp::Begin {
                start,
                end,
                source,
                target,
            } => {
                buf.push(1);
                put_bytes(buf, start);
                put_bytes(buf, end);
                buf.extend_from_slice(&source.to_le_bytes());
                buf.extend_from_slice(&target.to_le_bytes());
            }
            MigrationOp::Advance { start, phase } => {
                buf.push(2);
                put_bytes(buf, start);
                buf.push(phase.as_u8());
            }
        }
    }

    fn decode(buf: &[u8]) -> Option<MigrationOp> {
        let tag = *buf.first()?;
        let mut p = 1usize;
        match tag {
            1 => {
                let start = read_bytes(buf, &mut p)?;
                let end = read_bytes(buf, &mut p)?;
                let source = u64::from_le_bytes(buf.get(p..p + 8)?.try_into().ok()?);
                p += 8;
                let target = u64::from_le_bytes(buf.get(p..p + 8)?.try_into().ok()?);
                p += 8;
                (p == buf.len()).then_some(MigrationOp::Begin {
                    start,
                    end,
                    source,
                    target,
                })
            }
            2 => {
                let start = read_bytes(buf, &mut p)?;
                let phase = MigrationPhase::from_u8(*buf.get(p)?)?;
                p += 1;
                (p == buf.len()).then_some(MigrationOp::Advance { start, phase })
            }
            _ => None,
        }
    }
}

/// A change to the metadata group, proposed as a command.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MetaOp {
    CreateTenant {
        id: u64,
        quota: Quota,
    },
    RemoveTenant {
        id: u64,
    },
    SetQuota {
        id: u64,
        quota: Quota,
    },
    /// A shard change scoped to one tenant; quota-checked.
    Shard {
        tenant: u64,
        op: ShardOp,
    },
    PutMember {
        id: u64,
        entry: MemberEntry,
    },
    RemoveMember {
        id: u64,
    },
    /// A range-migration command scoped to one tenant (§50).
    Migration {
        tenant: u64,
        op: MigrationOp,
    },
}

impl MetaOp {
    pub fn encode(&self) -> Vec<u8> {
        let mut buf = Vec::new();
        match self {
            MetaOp::CreateTenant { id, quota } => {
                buf.push(1);
                buf.extend_from_slice(&id.to_le_bytes());
                quota.encode(&mut buf);
            }
            MetaOp::RemoveTenant { id } => {
                buf.push(2);
                buf.extend_from_slice(&id.to_le_bytes());
            }
            MetaOp::SetQuota { id, quota } => {
                buf.push(3);
                buf.extend_from_slice(&id.to_le_bytes());
                quota.encode(&mut buf);
            }
            MetaOp::Shard { tenant, op } => {
                buf.push(4);
                buf.extend_from_slice(&tenant.to_le_bytes());
                put_bytes(&mut buf, &op.encode());
            }
            MetaOp::PutMember { id, entry } => {
                buf.push(5);
                buf.extend_from_slice(&id.to_le_bytes());
                entry.encode(&mut buf);
            }
            MetaOp::RemoveMember { id } => {
                buf.push(6);
                buf.extend_from_slice(&id.to_le_bytes());
            }
            MetaOp::Migration { tenant, op } => {
                buf.push(7);
                buf.extend_from_slice(&tenant.to_le_bytes());
                let mut inner = Vec::new();
                op.encode(&mut inner);
                put_bytes(&mut buf, &inner);
            }
        }
        buf
    }

    pub fn decode(buf: &[u8]) -> Option<MetaOp> {
        let tag = *buf.first()?;
        let mut p = 1usize;
        let id = |p: &mut usize| -> Option<u64> {
            let v = u64::from_le_bytes(buf.get(*p..*p + 8)?.try_into().ok()?);
            *p += 8;
            Some(v)
        };
        let op = match tag {
            1 => MetaOp::CreateTenant {
                id: id(&mut p)?,
                quota: Quota::decode(buf, &mut p)?,
            },
            2 => MetaOp::RemoveTenant { id: id(&mut p)? },
            3 => MetaOp::SetQuota {
                id: id(&mut p)?,
                quota: Quota::decode(buf, &mut p)?,
            },
            4 => {
                let tenant = id(&mut p)?;
                let op = ShardOp::decode(&read_bytes(buf, &mut p)?)?;
                MetaOp::Shard { tenant, op }
            }
            5 => MetaOp::PutMember {
                id: id(&mut p)?,
                entry: MemberEntry::decode(buf, &mut p)?,
            },
            6 => MetaOp::RemoveMember { id: id(&mut p)? },
            7 => {
                let tenant = id(&mut p)?;
                let op = MigrationOp::decode(&read_bytes(buf, &mut p)?)?;
                MetaOp::Migration { tenant, op }
            }
            _ => return None,
        };
        (p == buf.len()).then_some(op)
    }
}

/// The metadata group's state machine: tenants (quota + isolated shard map) and
/// a member directory, with a monotonic version.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct MetaTable {
    tenants: BTreeMap<u64, Tenant>,
    members: BTreeMap<u64, MemberEntry>,
    /// In-flight range migrations keyed by `(tenant, start)` (§50).
    migrations: BTreeMap<(u64, Vec<u8>), Migration>,
    version: u64,
}

impl MetaTable {
    pub fn new() -> Self {
        MetaTable::default()
    }

    pub fn version(&self) -> u64 {
        self.version
    }

    pub fn tenant(&self, id: u64) -> Option<&Tenant> {
        self.tenants.get(&id)
    }

    pub fn tenant_ids(&self) -> Vec<u64> {
        self.tenants.keys().copied().collect()
    }

    /// The group owning `key` within `tenant`; 0 when the tenant is unknown.
    pub fn route(&self, tenant: u64, key: &[u8]) -> u64 {
        self.tenants
            .get(&tenant)
            .map(|t| t.shards.group_of(key))
            .unwrap_or(0)
    }

    pub fn member(&self, id: u64) -> Option<&MemberEntry> {
        self.members.get(&id)
    }

    pub fn members(&self) -> Vec<(u64, MemberEntry)> {
        self.members
            .iter()
            .map(|(id, e)| (*id, e.clone()))
            .collect()
    }

    /// The in-flight migration of `(tenant, start)`, if any (§50).
    pub fn migration(&self, tenant: u64, start: &[u8]) -> Option<&Migration> {
        self.migrations.get(&(tenant, start.to_vec()))
    }

    /// Every in-flight migration as `(tenant, start, record)`, in key order.
    pub fn migrations(&self) -> Vec<(u64, Vec<u8>, Migration)> {
        self.migrations
            .iter()
            .map(|((t, s), m)| (*t, s.clone(), m.clone()))
            .collect()
    }

    /// Whether `op` can be applied — checked before proposing so a doomed
    /// command never reaches the log. Enforces tenant existence and quotas.
    pub fn validate(&self, op: &MetaOp) -> Result<()> {
        match op {
            MetaOp::CreateTenant { id, .. } => {
                if self.tenants.contains_key(id) {
                    return Err(Error::InvalidConfig(format!("tenant {id} already exists")));
                }
                Ok(())
            }
            MetaOp::RemoveTenant { id } | MetaOp::SetQuota { id, .. } => self.require_tenant(*id),
            MetaOp::Shard { tenant, op } => {
                let t = self.tenants.get(tenant).ok_or_else(|| {
                    Error::InvalidConfig(format!("tenant {tenant} does not exist"))
                })?;
                t.shards.validate(op)?;
                if let ShardOp::Assign { start, group } = op {
                    // Simulate to bound the resulting range and group counts.
                    let mut sim = t.shards.clone();
                    sim.apply_shard_op(ShardOp::Assign {
                        start: start.clone(),
                        group: *group,
                    })?;
                    if sim.ranges().len() as u64 > t.quota.max_ranges as u64 {
                        return Err(Error::InvalidConfig(format!(
                            "tenant {tenant} would exceed max_ranges {}",
                            t.quota.max_ranges
                        )));
                    }
                    if sim.groups().len() as u64 > t.quota.max_groups as u64 {
                        return Err(Error::InvalidConfig(format!(
                            "tenant {tenant} would exceed max_groups {}",
                            t.quota.max_groups
                        )));
                    }
                }
                Ok(())
            }
            MetaOp::PutMember { .. } => Ok(()),
            MetaOp::RemoveMember { id } => {
                if self.members.contains_key(id) {
                    Ok(())
                } else {
                    Err(Error::InvalidConfig(format!("member {id} does not exist")))
                }
            }
            MetaOp::Migration { tenant, op } => {
                let t = self.tenants.get(tenant).ok_or_else(|| {
                    Error::InvalidConfig(format!("tenant {tenant} does not exist"))
                })?;
                match op {
                    MigrationOp::Begin {
                        start,
                        end,
                        source,
                        target,
                    } => {
                        if source == target {
                            return Err(Error::InvalidConfig(
                                "migration source equals target".into(),
                            ));
                        }
                        if self.migrations.contains_key(&(*tenant, start.clone())) {
                            return Err(Error::InvalidConfig(
                                "a migration of this range is already in flight".into(),
                            ));
                        }
                        // Exactly one whole range: start is a boundary owned
                        // by source, end is the next boundary (empty = last).
                        let ranges = t.shards.ranges();
                        let Some(i) = ranges.iter().position(|(s, _)| s == start) else {
                            return Err(Error::InvalidConfig(
                                "migration start is not a boundary".into(),
                            ));
                        };
                        if ranges[i].1 != *source {
                            return Err(Error::InvalidConfig(
                                "migration source does not own the range".into(),
                            ));
                        }
                        let next = ranges
                            .get(i + 1)
                            .map(|(s, _)| s.clone())
                            .unwrap_or_default();
                        if *end != next {
                            return Err(Error::InvalidConfig(
                                "migration end must be the next boundary".into(),
                            ));
                        }
                        Ok(())
                    }
                    MigrationOp::Advance { start, phase } => {
                        let m =
                            self.migrations
                                .get(&(*tenant, start.clone()))
                                .ok_or_else(|| {
                                    Error::InvalidConfig(
                                        "no migration in flight for the range".into(),
                                    )
                                })?;
                        if *phase == m.phase {
                            return Ok(()); // idempotent re-commit (crash recovery)
                        }
                        if m.phase.next() != Some(*phase) {
                            return Err(Error::InvalidConfig(
                                "migration phase out of order".into(),
                            ));
                        }
                        if *phase == MigrationPhase::Cutover {
                            let mut sim = t.shards.clone();
                            sim.apply_shard_op(ShardOp::Assign {
                                start: start.clone(),
                                group: m.target,
                            })?;
                            if sim.ranges().len() as u64 > t.quota.max_ranges as u64
                                || sim.groups().len() as u64 > t.quota.max_groups as u64
                            {
                                return Err(Error::InvalidConfig(format!(
                                    "tenant {tenant} quota exceeded by cutover"
                                )));
                            }
                        }
                        Ok(())
                    }
                }
            }
        }
    }

    fn require_tenant(&self, id: u64) -> Result<()> {
        if self.tenants.contains_key(&id) {
            Ok(())
        } else {
            Err(Error::InvalidConfig(format!("tenant {id} does not exist")))
        }
    }

    fn apply_op(&mut self, op: MetaOp) -> Result<()> {
        match op {
            MetaOp::CreateTenant { id, quota } => {
                self.tenants.insert(
                    id,
                    Tenant {
                        quota,
                        shards: ShardTable::new(0),
                    },
                );
            }
            MetaOp::RemoveTenant { id } => {
                self.tenants.remove(&id);
                self.migrations.retain(|(t, _), _| *t != id);
            }
            MetaOp::SetQuota { id, quota } => {
                self.tenants.get_mut(&id).unwrap().quota = quota;
            }
            MetaOp::Shard { tenant, op } => {
                let t = self.tenants.get_mut(&tenant).unwrap();
                if let ShardOp::Assign { start, group } = &op {
                    let mut sim = t.shards.clone();
                    sim.apply_shard_op(ShardOp::Assign {
                        start: start.clone(),
                        group: *group,
                    })?;
                    if sim.ranges().len() as u64 > t.quota.max_ranges as u64
                        || sim.groups().len() as u64 > t.quota.max_groups as u64
                    {
                        // Graceful no-op (§50.17): a concurrent split may have
                        // consumed the quota between the proposer's validate and
                        // this apply. Skipping the boundary (rather than halting
                        // the meta group) makes the executor's subsequent
                        // migration Begin fail validate — a clean refusal, no
                        // data movement, no fail-stop.
                        return Ok(());
                    }
                }
                t.shards.apply_shard_op(op)?;
            }
            MetaOp::PutMember { id, entry } => {
                self.members.insert(id, entry);
            }
            MetaOp::RemoveMember { id } => {
                self.members.remove(&id);
            }
            MetaOp::Migration { tenant, op } => match op {
                MigrationOp::Begin {
                    start,
                    end,
                    source,
                    target,
                } => {
                    self.migrations.insert(
                        (tenant, start),
                        Migration {
                            end,
                            source,
                            target,
                            phase: MigrationPhase::Copying,
                        },
                    );
                }
                MigrationOp::Advance { start, phase } => {
                    let key = (tenant, start.clone());
                    let current = self.migrations.get(&key).expect("validated").phase;
                    if phase == current {
                        // Idempotent re-commit: nothing to change.
                    } else if current.next() == Some(phase) {
                        if phase == MigrationPhase::Done {
                            self.migrations.remove(&key);
                        } else {
                            if phase == MigrationPhase::Cutover {
                                let t = self.tenants.get_mut(&tenant).expect("validated");
                                let target = self.migrations.get(&key).expect("present").target;
                                let mut sim = t.shards.clone();
                                sim.apply_shard_op(ShardOp::Assign {
                                    start: start.clone(),
                                    group: target,
                                })?;
                                if sim.ranges().len() as u64 > t.quota.max_ranges as u64
                                    || sim.groups().len() as u64 > t.quota.max_groups as u64
                                {
                                    // Graceful abort (§50.17): a concurrent op
                                    // consumed the quota since validate. Drop the
                                    // migration record and leave routing/shards
                                    // unchanged (no halt). The executor detects
                                    // the gone record after the Cutover propose
                                    // and refuses BEFORE freezing/deleting the
                                    // source — no data loss.
                                    self.migrations.remove(&key);
                                    return Ok(());
                                }
                                t.shards.apply_shard_op(ShardOp::Assign {
                                    start,
                                    group: target,
                                })?;
                            }
                            self.migrations.get_mut(&key).expect("present").phase = phase;
                        }
                    } else {
                        return Err(Error::StateMachine("migration phase out of order".into()));
                    }
                }
            },
        }
        self.version += 1;
        Ok(())
    }
}

impl StateMachine for MetaTable {
    fn apply(&mut self, index: u64, entry: &Entry) -> Result<()> {
        if entry.entry_type != EntryType::Normal {
            return Ok(());
        }
        let op = MetaOp::decode(&entry.data)
            .ok_or_else(|| Error::StateMachine(format!("undecodable meta op at index {index}")))?;
        self.apply_op(op)
    }

    fn snapshot(&self) -> Vec<u8> {
        let mut buf = Vec::new();
        buf.extend_from_slice(&self.version.to_le_bytes());
        buf.extend_from_slice(&(self.tenants.len() as u32).to_le_bytes());
        for (id, t) in &self.tenants {
            buf.extend_from_slice(&id.to_le_bytes());
            t.quota.encode(&mut buf);
            put_bytes(&mut buf, &t.shards.snapshot());
        }
        buf.extend_from_slice(&(self.members.len() as u32).to_le_bytes());
        for (id, e) in &self.members {
            buf.extend_from_slice(&id.to_le_bytes());
            e.encode(&mut buf);
        }
        buf.extend_from_slice(&(self.migrations.len() as u32).to_le_bytes());
        for ((tenant, start), m) in &self.migrations {
            buf.extend_from_slice(&tenant.to_le_bytes());
            put_bytes(&mut buf, start);
            put_bytes(&mut buf, &m.end);
            buf.extend_from_slice(&m.source.to_le_bytes());
            buf.extend_from_slice(&m.target.to_le_bytes());
            buf.push(m.phase.as_u8());
        }
        buf
    }

    fn restore(&mut self, snapshot: &[u8]) {
        let mut p = 0usize;
        let mut table = MetaTable::new();
        let Some(version) = snapshot.get(p..p + 8) else {
            *self = table;
            return;
        };
        table.version = u64::from_le_bytes(version.try_into().unwrap_or([0; 8]));
        p += 8;
        let Some(nt) = snapshot.get(p..p + 4) else {
            *self = table;
            return;
        };
        let nt = u32::from_le_bytes(nt.try_into().unwrap_or([0; 4])) as usize;
        p += 4;
        for _ in 0..nt {
            let Some(id) = snapshot.get(p..p + 8) else {
                break;
            };
            let id = u64::from_le_bytes(id.try_into().unwrap_or([0; 8]));
            p += 8;
            let Some(quota) = Quota::decode(snapshot, &mut p) else {
                break;
            };
            let Some(shard_snap) = read_bytes(snapshot, &mut p) else {
                break;
            };
            let mut shards = ShardTable::new(0);
            shards.restore(&shard_snap);
            table.tenants.insert(id, Tenant { quota, shards });
        }
        let Some(nm) = snapshot.get(p..p + 4) else {
            *self = table;
            return;
        };
        let nm = u32::from_le_bytes(nm.try_into().unwrap_or([0; 4])) as usize;
        p += 4;
        for _ in 0..nm {
            let Some(id) = snapshot.get(p..p + 8) else {
                break;
            };
            let id = u64::from_le_bytes(id.try_into().unwrap_or([0; 8]));
            p += 8;
            let Some(entry) = MemberEntry::decode(snapshot, &mut p) else {
                break;
            };
            table.members.insert(id, entry);
        }
        // Migration section (§50); lenient: an older image stops here.
        if let Some(n) = snapshot.get(p..p + 4) {
            let n = u32::from_le_bytes(n.try_into().unwrap_or([0; 4])) as usize;
            p += 4;
            for _ in 0..n {
                let Some(tenant) = snapshot.get(p..p + 8) else {
                    break;
                };
                let tenant = u64::from_le_bytes(tenant.try_into().unwrap_or([0; 8]));
                p += 8;
                let Some(start) = read_bytes(snapshot, &mut p) else {
                    break;
                };
                let Some(end) = read_bytes(snapshot, &mut p) else {
                    break;
                };
                let Some(source) = snapshot.get(p..p + 8) else {
                    break;
                };
                let source = u64::from_le_bytes(source.try_into().unwrap_or([0; 8]));
                p += 8;
                let Some(target) = snapshot.get(p..p + 8) else {
                    break;
                };
                let target = u64::from_le_bytes(target.try_into().unwrap_or([0; 8]));
                p += 8;
                let Some(phase) = snapshot.get(p).and_then(|b| MigrationPhase::from_u8(*b)) else {
                    break;
                };
                p += 1;
                table.migrations.insert(
                    (tenant, start),
                    Migration {
                        end,
                        source,
                        target,
                        phase,
                    },
                );
            }
        }
        *self = table;
    }

    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}

/// A client's local copy of the metadata group: routes `(tenant, key)` without
/// IO and reads the member directory, refreshed by a linearizable read.
pub struct MetaRouter {
    meta: GroupHandle,
    table: RwLock<Arc<MetaTable>>,
    refreshed: Mutex<Instant>,
}

impl MetaRouter {
    pub fn new(meta: GroupHandle) -> Result<Self> {
        let router = MetaRouter {
            meta,
            table: RwLock::new(Arc::new(MetaTable::new())),
            refreshed: Mutex::new(Instant::now()),
        };
        // Best-effort initial population: the cluster may still be electing a
        // leader. On failure leave an empty table and backdate the refresh stamp
        // so the first `refresh_if_older_than` retries immediately (§47).
        if router.refresh().is_err() {
            *router.refreshed.lock().unwrap() = Instant::now() - Duration::from_secs(3600);
        }
        Ok(router)
    }

    pub fn refresh(&self) -> Result<u64> {
        let (table, _) = self.meta.read_as(|sm: &MetaTable| sm.clone())?.wait()?;
        let version = table.version;
        *self.table.write().unwrap() = Arc::new(table);
        *self.refreshed.lock().unwrap() = Instant::now();
        Ok(version)
    }

    pub fn refresh_if_older_than(&self, max_age: Duration) -> Result<u64> {
        if self.refreshed.lock().unwrap().elapsed() >= max_age {
            self.refresh()
        } else {
            Ok(self.version())
        }
    }

    pub fn version(&self) -> u64 {
        self.table.read().unwrap().version
    }

    /// The group owning `key` in `tenant`, from the local copy. No IO.
    pub fn route(&self, tenant: u64, key: &[u8]) -> u64 {
        self.table.read().unwrap().route(tenant, key)
    }

    pub fn member(&self, id: u64) -> Option<MemberEntry> {
        self.table.read().unwrap().member(id).cloned()
    }

    pub fn members(&self) -> Vec<(u64, MemberEntry)> {
        self.table.read().unwrap().members()
    }

    pub fn table(&self) -> Arc<MetaTable> {
        self.table.read().unwrap().clone()
    }

    pub fn metadata_group(&self) -> &GroupHandle {
        &self.meta
    }

    /// Propose a change, validated against the local copy first.
    pub fn propose(&self, op: MetaOp) -> Result<crate::Proposal> {
        self.table().validate(&op)?;
        self.meta.propose(op.encode())
    }
}

/// A frontend discovery closure backed by the member directory (§47): resolves
/// a node's frontend address from the cached meta table, refreshing with a
/// linearizable read only when the cache is older than `max_age`. Cheap on the
/// forwarding hot path (a local read); the periodic refresh is the only IO.
/// Plug it into [`crate::frontend::FrontendConfig::discover`].
pub fn frontend_discovery(
    router: Arc<MetaRouter>,
    max_age: Duration,
) -> impl Fn(u64) -> Option<SocketAddr> + Send + Sync {
    move |id| {
        let _ = router.refresh_if_older_than(max_age);
        let entry = router.member(id)?;
        entry.frontend.parse().ok()
    }
}

fn put_bytes(out: &mut Vec<u8>, b: &[u8]) {
    out.extend_from_slice(&(b.len() as u32).to_le_bytes());
    out.extend_from_slice(b);
}

fn read_bytes(buf: &[u8], p: &mut usize) -> Option<Vec<u8>> {
    let n = u32::from_le_bytes(buf.get(*p..*p + 4)?.try_into().ok()?) as usize;
    *p += 4;
    let b = buf.get(*p..*p + n)?.to_vec();
    *p += n;
    Some(b)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Server, ServerConfig};
    use xraft_core::{Config, MemLogStore, NullTransport, Transport};

    fn entry(index: u64, op: &MetaOp) -> Entry {
        Entry::normal(index, 1, op.encode())
    }

    fn apply(t: &mut MetaTable, index: u64, op: MetaOp) {
        t.apply(index, &entry(index, &op)).unwrap();
    }

    /// §50.17: a quota exceeded at apply time (a concurrent op consumed the
    /// quota since validate) is a graceful no-op / abort, never a group halt.
    #[test]
    fn quota_race_at_apply_is_graceful_not_fatal() {
        let mut t = MetaTable::new();
        apply(
            &mut t,
            1,
            MetaOp::CreateTenant {
                id: 10,
                quota: Quota {
                    max_ranges: 2,
                    max_groups: 1,
                },
            },
        );
        apply(
            &mut t,
            2,
            MetaOp::Shard {
                tenant: 10,
                op: ShardOp::Assign {
                    start: Vec::new(),
                    group: 1,
                },
            },
        );
        apply(
            &mut t,
            3,
            MetaOp::Shard {
                tenant: 10,
                op: ShardOp::Assign {
                    start: b"m".to_vec(),
                    group: 1,
                },
            },
        );
        // A direct Assign beyond max_ranges (bypassing validate, as a race would):
        // apply no-ops instead of halting; the boundary is not added.
        apply(
            &mut t,
            4,
            MetaOp::Shard {
                tenant: 10,
                op: ShardOp::Assign {
                    start: b"z".to_vec(),
                    group: 1,
                },
            },
        );
        assert_eq!(t.tenant(10).unwrap().shards.ranges().len(), 2, "no-op");
        assert_eq!(t.route(10, b"z"), 1, "boundary not added");
        // A cutover to a new group beyond max_groups aborts the migration: the
        // record is gone, routing unchanged, apply Ok (no halt).
        apply(
            &mut t,
            5,
            MetaOp::Migration {
                tenant: 10,
                op: MigrationOp::Begin {
                    start: b"m".to_vec(),
                    end: Vec::new(),
                    source: 1,
                    target: 2,
                },
            },
        );
        for (i, phase) in [
            MigrationPhase::Forwarding,
            MigrationPhase::Handover,
            MigrationPhase::Cutover,
        ]
        .into_iter()
        .enumerate()
        {
            apply(
                &mut t,
                6 + i as u64,
                MetaOp::Migration {
                    tenant: 10,
                    op: MigrationOp::Advance {
                        start: b"m".to_vec(),
                        phase,
                    },
                },
            );
        }
        assert!(t.migration(10, b"m").is_none(), "cutover aborted");
        assert_eq!(t.route(10, b"m"), 1, "routing unchanged");
    }

    #[test]
    fn tenants_are_isolated_and_quota_bounded() {
        let mut t = MetaTable::new();
        apply(
            &mut t,
            1,
            MetaOp::CreateTenant {
                id: 10,
                quota: Quota {
                    max_ranges: 2,
                    max_groups: 2,
                },
            },
        );
        apply(
            &mut t,
            2,
            MetaOp::CreateTenant {
                id: 20,
                quota: Quota::unlimited(),
            },
        );
        // Tenant 10: root range on group 1, then split at "m" to group 2.
        apply(
            &mut t,
            3,
            MetaOp::Shard {
                tenant: 10,
                op: ShardOp::Assign {
                    start: Vec::new(),
                    group: 1,
                },
            },
        );
        apply(
            &mut t,
            4,
            MetaOp::Shard {
                tenant: 10,
                op: ShardOp::Assign {
                    start: b"m".to_vec(),
                    group: 2,
                },
            },
        );
        assert_eq!(t.route(10, b"a"), 1);
        assert_eq!(t.route(10, b"z"), 2);
        // Tenant 20 is untouched by tenant 10's ranges: isolation is structural.
        assert_eq!(t.route(20, b"z"), 0);
        apply(
            &mut t,
            5,
            MetaOp::Shard {
                tenant: 20,
                op: ShardOp::Assign {
                    start: Vec::new(),
                    group: 9,
                },
            },
        );
        assert_eq!(t.route(20, b"z"), 9);
        assert_eq!(t.route(10, b"z"), 2);

        // A third range would exceed max_ranges=2: rejected before the log.
        let over = MetaOp::Shard {
            tenant: 10,
            op: ShardOp::Assign {
                start: b"z".to_vec(),
                group: 3,
            },
        };
        assert!(t.validate(&over).is_err());
        // Group quota: a tenant bounded to one group rejects a second distinct
        // group even when the range count is within its limit.
        apply(
            &mut t,
            7,
            MetaOp::CreateTenant {
                id: 30,
                quota: Quota {
                    max_ranges: 10,
                    max_groups: 1,
                },
            },
        );
        apply(
            &mut t,
            8,
            MetaOp::Shard {
                tenant: 30,
                op: ShardOp::Assign {
                    start: Vec::new(),
                    group: 1,
                },
            },
        );
        let over_groups = MetaOp::Shard {
            tenant: 30,
            op: ShardOp::Assign {
                start: b"m".to_vec(),
                group: 2,
            },
        };
        assert!(t.validate(&over_groups).is_err());
        // Unknown tenant and duplicate create are rejected.
        assert!(t
            .validate(&MetaOp::Shard {
                tenant: 99,
                op: ShardOp::Assign {
                    start: Vec::new(),
                    group: 1
                }
            })
            .is_err());
        assert!(t
            .validate(&MetaOp::CreateTenant {
                id: 10,
                quota: Quota::unlimited()
            })
            .is_err());
        // Raising the quota lets the previously-doomed change through.
        apply(
            &mut t,
            6,
            MetaOp::SetQuota {
                id: 10,
                quota: Quota::unlimited(),
            },
        );
        assert!(t.validate(&over).is_ok());
    }

    #[test]
    fn member_directory_and_snapshot_roundtrip() {
        let mut t = MetaTable::new();
        apply(
            &mut t,
            1,
            MetaOp::CreateTenant {
                id: 10,
                quota: Quota::unlimited(),
            },
        );
        apply(
            &mut t,
            2,
            MetaOp::Shard {
                tenant: 10,
                op: ShardOp::Assign {
                    start: b"m".to_vec(),
                    group: 2,
                },
            },
        );
        apply(
            &mut t,
            3,
            MetaOp::PutMember {
                id: 1,
                entry: MemberEntry {
                    peer: "127.0.0.1:9001".into(),
                    admin: "127.0.0.1:9101".into(),
                    frontend: "127.0.0.1:9201".into(),
                },
            },
        );
        assert_eq!(t.member(1).unwrap().frontend, "127.0.0.1:9201");
        assert_eq!(t.members().len(), 1);
        assert!(t.validate(&MetaOp::RemoveMember { id: 9 }).is_err());
        apply(&mut t, 4, MetaOp::RemoveMember { id: 1 });
        assert!(t.member(1).is_none());

        let mut restored = MetaTable::new();
        restored.restore(&t.snapshot());
        assert_eq!(restored, t);
        // Op encoding roundtrips for every variant.
        for op in [
            MetaOp::CreateTenant {
                id: 7,
                quota: Quota {
                    max_ranges: 3,
                    max_groups: 4,
                },
            },
            MetaOp::RemoveTenant { id: 7 },
            MetaOp::SetQuota {
                id: 7,
                quota: Quota::unlimited(),
            },
            MetaOp::Shard {
                tenant: 7,
                op: ShardOp::Merge {
                    start: b"x".to_vec(),
                },
            },
            MetaOp::PutMember {
                id: 7,
                entry: MemberEntry::default(),
            },
            MetaOp::RemoveMember { id: 7 },
        ] {
            assert_eq!(MetaOp::decode(&op.encode()), Some(op));
        }
        assert_eq!(MetaOp::decode(&[]), None);
        assert_eq!(MetaOp::decode(&[1, 0]), None);
    }

    #[test]
    fn migration_phases_drive_routing_and_validate() {
        let mut t = MetaTable::new();
        apply(
            &mut t,
            1,
            MetaOp::CreateTenant {
                id: 10,
                quota: Quota::unlimited(),
            },
        );
        apply(
            &mut t,
            2,
            MetaOp::Shard {
                tenant: 10,
                op: ShardOp::Assign {
                    start: Vec::new(),
                    group: 1,
                },
            },
        );
        apply(
            &mut t,
            3,
            MetaOp::Shard {
                tenant: 10,
                op: ShardOp::Assign {
                    start: b"m".to_vec(),
                    group: 2,
                },
            },
        );
        let begin = MetaOp::Migration {
            tenant: 10,
            op: MigrationOp::Begin {
                start: b"m".to_vec(),
                end: Vec::new(),
                source: 2,
                target: 3,
            },
        };
        assert!(t.validate(&begin).is_ok());
        apply(&mut t, 4, begin.clone());
        assert_eq!(
            t.migration(10, b"m").unwrap().phase,
            MigrationPhase::Copying
        );
        assert_eq!(t.route(10, b"z"), 2, "route unchanged until cutover");
        // Duplicate, wrong owner, non-boundary, wrong end: all refused.
        assert!(t.validate(&begin).is_err());
        let wrong_source = MetaOp::Migration {
            tenant: 10,
            op: MigrationOp::Begin {
                start: b"m".to_vec(),
                end: Vec::new(),
                source: 1,
                target: 3,
            },
        };
        assert!(t.validate(&wrong_source).is_err());
        let non_boundary = MetaOp::Migration {
            tenant: 10,
            op: MigrationOp::Begin {
                start: b"x".to_vec(),
                end: Vec::new(),
                source: 2,
                target: 3,
            },
        };
        assert!(t.validate(&non_boundary).is_err());
        let wrong_end = MetaOp::Migration {
            tenant: 10,
            op: MigrationOp::Begin {
                start: b"m".to_vec(),
                end: b"z".to_vec(),
                source: 2,
                target: 3,
            },
        };
        assert!(t.validate(&wrong_end).is_err());
        let adv = |phase| MetaOp::Migration {
            tenant: 10,
            op: MigrationOp::Advance {
                start: b"m".to_vec(),
                phase,
            },
        };
        // Skipping refused; re-committing the current phase is a no-op.
        assert!(t.validate(&adv(MigrationPhase::Handover)).is_err());
        assert!(t.validate(&adv(MigrationPhase::Copying)).is_ok());
        apply(&mut t, 5, adv(MigrationPhase::Copying));
        apply(&mut t, 6, adv(MigrationPhase::Forwarding));
        apply(&mut t, 7, adv(MigrationPhase::Handover));
        assert_eq!(t.route(10, b"z"), 2, "handover precedes the route change");
        apply(&mut t, 8, adv(MigrationPhase::Cutover));
        assert_eq!(t.route(10, b"z"), 3, "cutover moved the route");
        assert_eq!(t.route(10, b"a"), 1);
        apply(&mut t, 9, adv(MigrationPhase::Done));
        assert!(t.migration(10, b"m").is_none());
        assert!(t.validate(&adv(MigrationPhase::Cutover)).is_err());
        // Op encoding roundtrips.
        assert_eq!(MetaOp::decode(&begin.encode()), Some(begin));
        let a = adv(MigrationPhase::Handover);
        assert_eq!(MetaOp::decode(&a.encode()), Some(a));
        // Snapshot roundtrip with a migration in flight.
        let mut mid = MetaTable::new();
        apply(
            &mut mid,
            1,
            MetaOp::CreateTenant {
                id: 10,
                quota: Quota::unlimited(),
            },
        );
        apply(
            &mut mid,
            2,
            MetaOp::Shard {
                tenant: 10,
                op: ShardOp::Assign {
                    start: Vec::new(),
                    group: 1,
                },
            },
        );
        apply(
            &mut mid,
            3,
            MetaOp::Migration {
                tenant: 10,
                op: MigrationOp::Begin {
                    start: Vec::new(),
                    end: Vec::new(),
                    source: 1,
                    target: 2,
                },
            },
        );
        apply(
            &mut mid,
            4,
            MetaOp::Migration {
                tenant: 10,
                op: MigrationOp::Advance {
                    start: Vec::new(),
                    phase: MigrationPhase::Forwarding,
                },
            },
        );
        let mut restored = MetaTable::new();
        restored.restore(&mid.snapshot());
        assert_eq!(restored, mid);
    }

    #[test]
    fn cutover_respects_the_group_quota() {
        let mut t = MetaTable::new();
        apply(
            &mut t,
            1,
            MetaOp::CreateTenant {
                id: 10,
                quota: Quota {
                    max_ranges: 10,
                    max_groups: 1,
                },
            },
        );
        apply(
            &mut t,
            2,
            MetaOp::Shard {
                tenant: 10,
                op: ShardOp::Assign {
                    start: Vec::new(),
                    group: 1,
                },
            },
        );
        // A second range on the same group: splitting keeps the group count.
        apply(
            &mut t,
            3,
            MetaOp::Shard {
                tenant: 10,
                op: ShardOp::Assign {
                    start: b"m".to_vec(),
                    group: 1,
                },
            },
        );
        apply(
            &mut t,
            4,
            MetaOp::Migration {
                tenant: 10,
                op: MigrationOp::Begin {
                    start: b"m".to_vec(),
                    end: Vec::new(),
                    source: 1,
                    target: 2,
                },
            },
        );
        for (i, phase) in [MigrationPhase::Forwarding, MigrationPhase::Handover]
            .into_iter()
            .enumerate()
        {
            apply(
                &mut t,
                5 + i as u64,
                MetaOp::Migration {
                    tenant: 10,
                    op: MigrationOp::Advance {
                        start: b"m".to_vec(),
                        phase,
                    },
                },
            );
        }
        let cutover = MetaOp::Migration {
            tenant: 10,
            op: MigrationOp::Advance {
                start: b"m".to_vec(),
                phase: MigrationPhase::Cutover,
            },
        };
        assert!(
            t.validate(&cutover).is_err(),
            "a second group exceeds quota"
        );
        apply(
            &mut t,
            7,
            MetaOp::SetQuota {
                id: 10,
                quota: Quota::unlimited(),
            },
        );
        assert!(t.validate(&cutover).is_ok());
    }

    #[test]
    fn router_routes_per_tenant_over_a_real_metadata_group() {
        let factory: crate::TransportFactory =
            Box::new(|_| Ok(Arc::new(NullTransport) as Arc<dyn Transport>));
        let server = Server::start(
            ServerConfig {
                workers: 1,
                fsync_threads: 1,
                ..Default::default()
            },
            factory,
        )
        .unwrap();
        let meta = server
            .open_group(
                0,
                Config::new(1, vec![1]),
                MetaTable::new(),
                Box::new(MemLogStore::new()),
                None,
            )
            .unwrap();
        let t = Instant::now();
        while !meta.is_leader() {
            assert!(t.elapsed() < Duration::from_secs(10), "no leader");
            std::thread::sleep(Duration::from_millis(10));
        }
        let router = MetaRouter::new(meta.clone()).unwrap();
        let wait = |p: crate::Proposal| p.wait_timeout(Duration::from_secs(10)).unwrap();
        wait(
            router
                .propose(MetaOp::CreateTenant {
                    id: 10,
                    quota: Quota {
                        max_ranges: 1,
                        max_groups: 1,
                    },
                })
                .unwrap(),
        );
        // The local copy only moves on refresh; validate uses it, so see the
        // new tenant before proposing a shard into it.
        router.refresh().unwrap();
        wait(
            router
                .propose(MetaOp::Shard {
                    tenant: 10,
                    op: ShardOp::Assign {
                        start: Vec::new(),
                        group: 5,
                    },
                })
                .unwrap(),
        );
        wait(
            router
                .propose(MetaOp::PutMember {
                    id: 1,
                    entry: MemberEntry {
                        peer: "p:1".into(),
                        admin: "a:1".into(),
                        frontend: "f:1".into(),
                    },
                })
                .unwrap(),
        );
        router.refresh().unwrap();
        assert_eq!(router.route(10, b"any"), 5);
        assert_eq!(router.route(99, b"any"), 0);
        assert_eq!(router.member(1).unwrap().peer, "p:1");
        // Quota enforced through the router before anything reaches the log.
        assert!(router
            .propose(MetaOp::Shard {
                tenant: 10,
                op: ShardOp::Assign {
                    start: b"m".to_vec(),
                    group: 6
                }
            })
            .is_err());
        assert!(meta.error().is_none());
    }
}
