//! Prometheus text exposition (format 0.0.4) of a process's metrics, terminated
//! with `# EOF` so the same body is also a valid OpenMetrics exposition. A
//! Prometheus 0.0.4 scraper reads `# EOF` as a comment and ignores it; an
//! OpenMetrics scraper requires it as the end-of-stream marker.
//!
//! Rendering reads atomics and short locks and runs on the admin thread: no
//! raft worker is involved, so a scrape cannot slow the consensus path.
//!
//! # Cardinality
//!
//! Every per-group series carries `node` and `group` labels, so a host with
//! 1024 groups produces ~40 × 1024 series per scrape. [`ExportOptions`] is the
//! budget knob: `per_kind` multiplies that by the 17 message kinds, and
//! `per_group = false` drops to process-level series only.
//!
//! # Types
//!
//! Monotonic counters are exported with a `_total` suffix and `counter` type;
//! everything else is a `gauge`. Getting this wrong is not cosmetic: `rate()`
//! over a gauge produces nonsense. Latency percentiles are gauges — the
//! histogram keeps power-of-two buckets and fixed quantiles, not Prometheus
//! buckets, so it is deliberately not exported as a `histogram`.
#![forbid(unsafe_code)]

use std::fmt::Write;

use crate::metrics::{HistogramSnapshot, MetricsSnapshot};
use crate::server::ServerMetricsSnapshot;
use xraft_core::{STORE_OPS, STORE_PARTS};

/// What to expose. Defaults keep a many-group host's series count sane.
#[derive(Debug, Clone)]
pub struct ExportOptions {
    /// Per-group series (labelled `group`). Without them only process-level
    /// metrics and cluster shape are exported.
    pub per_group: bool,
    /// Per-group, per-message-kind outbound counters: 17 more series per group.
    /// A debugging tool, off by default.
    pub per_kind: bool,
}

impl Default for ExportOptions {
    fn default() -> Self {
        ExportOptions {
            per_group: true,
            per_kind: false,
        }
    }
}

/// One group's contribution to a scrape, collected off the hot path.
#[derive(Debug, Clone)]
pub struct GroupSample {
    pub group: u64,
    pub metrics: MetricsSnapshot,
    /// Leader this replica knows of, `None` while unknown.
    pub leader: Option<u64>,
    pub is_leader: bool,
    pub running: bool,
    pub apply_backlog_bytes: u64,
    /// Exactly-once dedup marks the state machine retains (§50.16).
    pub dedup_entries: u64,
    /// `(member, unacknowledged entries)`; empty on a follower.
    pub replication_lag: Vec<(u64, u64)>,
}

type Get = fn(&GroupSample) -> u64;

/// `(name, help, extractor)` for the monotonic per-group counters.
const GROUP_COUNTERS: &[(&str, &str, Get)] = &[
    ("proposals", "Client proposal submissions", |s| {
        s.metrics.proposals
    }),
    (
        "proposal_committed",
        "Proposals applied under their term",
        |s| s.metrics.proposal_committed,
    ),
    ("proposal_dropped", "Proposals given up on", |s| {
        s.metrics.proposal_dropped
    }),
    (
        "proposal_overloaded",
        "Proposals refused by admission control",
        |s| s.metrics.proposal_overloaded,
    ),
    ("reads", "Read requests", |s| s.metrics.reads),
    ("read_failed", "Reads that lost their anchor", |s| {
        s.metrics.read_failed
    }),
    ("reads_stale", "Bounded-stale reads requested", |s| {
        s.metrics.reads_stale
    }),
    (
        "stale_local",
        "Stale reads served under the follower lease",
        |s| s.metrics.stale_local,
    ),
    ("read_batches", "Read anchoring steps", |s| {
        s.metrics.read_batches
    }),
    ("ticks", "Raft ticks", |s| s.metrics.ticks),
    ("fsyncs", "Durability batches run", |s| s.metrics.fsyncs),
    ("fsync_ops", "Store writes covered by those batches", |s| {
        s.metrics.fsync_ops
    }),
    ("apply_batches", "Batches handed to the applier", |s| {
        s.metrics.apply_batches
    }),
    ("apply_ops", "Operations applied", |s| s.metrics.apply_ops),
    ("inbound", "Inbound raft messages", |s| s.metrics.inbound),
    (
        "inbound_rejected",
        "AppendEntries rejections received",
        |s| s.metrics.inbound_rejected,
    ),
    ("outbound", "Outbound raft messages", |s| s.metrics.outbound),
    (
        "outbound_dropped",
        "Outbound messages the transport dropped",
        |s| s.metrics.outbound_dropped,
    ),
    (
        "outbound_entries",
        "Log entries carried by AppendEntries",
        |s| s.metrics.outbound_entries,
    ),
    ("snapshots", "Snapshots taken", |s| s.metrics.snapshots),
    ("conf_changes", "Membership changes proposed", |s| {
        s.metrics.conf_changes
    }),
    (
        "conf_changes_committed",
        "Membership changes completed",
        |s| s.metrics.conf_changes_committed,
    ),
    ("order_batches", "Log batches appended for proposals", |s| {
        s.metrics.order_batches
    }),
    (
        "order_parts",
        "Submissions ordered into those batches",
        |s| s.metrics.order_parts,
    ),
    (
        "entropy_divergences",
        "Committed-prefix divergences found",
        |s| s.metrics.entropy_divergences,
    ),
    ("elections_started", "Election rounds started", |s| {
        s.metrics.elections_started
    }),
    (
        "leadership_gained",
        "Times this replica became leader",
        |s| s.metrics.leadership_gained,
    ),
    (
        "leadership_lost",
        "Times this replica stopped leading",
        |s| s.metrics.leadership_lost,
    ),
    ("fast_proposals", "Fast Mode submissions", |s| {
        s.metrics.fast_proposals
    }),
    ("fast_committed", "Fast Mode quorums reached", |s| {
        s.metrics.fast_committed
    }),
    ("fast_dropped", "Fast Mode proposals given up on", |s| {
        s.metrics.fast_dropped
    }),
    (
        "fast_duplicates",
        "Fast commands skipped as already executed",
        |s| s.metrics.fast_duplicates,
    ),
    (
        "session_duplicates",
        "Session commands skipped as already executed",
        |s| s.metrics.session_duplicates,
    ),
    (
        "session_shortcuts",
        "Session retries answered without the log",
        |s| s.metrics.session_shortcuts,
    ),
];

/// `(name, help, extractor)` for per-group gauges.
const GROUP_GAUGES: &[(&str, &str, Get)] = &[
    ("is_leader", "1 while this replica leads the group", |s| {
        s.is_leader as u64
    }),
    (
        "leader_id",
        "Leader this replica knows of, 0 when unknown",
        |s| s.leader.unwrap_or(0),
    ),
    ("running", "1 while the group is loaded and healthy", |s| {
        s.running as u64
    }),
    (
        "apply_backlog_bytes",
        "Payload bytes handed to the applier, not yet applied",
        |s| s.apply_backlog_bytes,
    ),
    (
        "dedup_entries",
        "Exactly-once dedup marks the state machine retains",
        |s| s.dedup_entries,
    ),
];

/// Collect what a scrape needs from a running server, off the hot path. With
/// `per_group` off only the shape fields are read, so a many-group host pays
/// one atomic per group instead of a full snapshot.
pub fn collect(server: &crate::Server, opts: &ExportOptions) -> Vec<GroupSample> {
    let mut out = Vec::new();
    for g in server.groups() {
        let Some(h) = server.group(g) else { continue };
        out.push(GroupSample {
            group: g,
            metrics: if opts.per_group {
                h.metrics()
            } else {
                MetricsSnapshot::default()
            },
            leader: if opts.per_group { h.leader_id() } else { None },
            is_leader: h.is_leader(),
            running: h.running(),
            apply_backlog_bytes: if opts.per_group {
                h.apply_backlog_bytes()
            } else {
                0
            },
            dedup_entries: if opts.per_group { h.dedup_entries() } else { 0 },
            replication_lag: if opts.per_group {
                h.replication_lag()
            } else {
                Vec::new()
            },
        });
    }
    out
}

fn escape(v: &str, out: &mut String) {
    for c in v.chars() {
        match c {
            '\\' => out.push_str("\\\\"),
            '"' => out.push_str("\\\""),
            '\n' => out.push_str("\\n"),
            _ => out.push(c),
        }
    }
}

/// One metric family: a single `# TYPE`, then every sample of it. Samples of a
/// family must stay together, so rendering is family-major, not group-major.
fn family(out: &mut String, name: &str, kind: &str, help: &str, samples: &[(String, String)]) {
    if samples.is_empty() {
        return;
    }
    let _ = writeln!(out, "# HELP {name} {help}");
    let _ = writeln!(out, "# TYPE {name} {kind}");
    for (labels, value) in samples {
        if labels.is_empty() {
            let _ = writeln!(out, "{name} {value}");
        } else {
            let _ = writeln!(out, "{name}{{{labels}}} {value}");
        }
    }
}

fn node_labels(node: u64, group: u64) -> String {
    format!("node=\"{node}\",group=\"{group}\"")
}

/// Render a scrape. `groups` may be empty (or omitted through
/// [`ExportOptions::per_group`]); process-level metrics are always present.
pub fn render(
    node: u64,
    server: &ServerMetricsSnapshot,
    groups: &[GroupSample],
    opts: &ExportOptions,
) -> String {
    let mut out = String::with_capacity(4096 + groups.len() * 2048);
    let nl = format!("node=\"{node}\"");

    // Process-level counters. Nanosecond accumulators become seconds: the
    // unit belongs in the name, not in a comment.
    let server_counters: &[(&str, &str, u64)] = &[
        (
            "groups_open",
            "Groups opened since start",
            server.groups_open,
        ),
        (
            "groups_closed",
            "Groups closed since start",
            server.groups_closed,
        ),
        (
            "groups_halted",
            "Groups unloaded after a fatal error",
            server.groups_halted,
        ),
        (
            "unknown_group_dropped",
            "Inbound messages for groups not hosted here",
            server.unknown_group_dropped,
        ),
        ("worker_turns", "Raft worker turns", server.worker_turns),
        (
            "sync_jobs",
            "Durability batches handed to the sync pool",
            server.sync_jobs,
        ),
        (
            "sync_coalesced",
            "Batches superseded by a newer one of the same log",
            server.sync_coalesced,
        ),
        (
            "migration_forwards",
            "Range-migration commands proposed to target groups",
            server.migration_forwards,
        ),
        (
            "migration_forward_retries",
            "Range-migration batch attempts retried after a failed verdict",
            server.migration_forward_retries,
        ),
    ];
    for (name, help, value) in server_counters {
        family(
            &mut out,
            &format!("xraft_server_{name}_total"),
            "counter",
            help,
            &[(nl.clone(), value.to_string())],
        );
    }
    let server_seconds: &[(&str, &str, u64)] = &[
        (
            "worker_busy",
            "Raft worker busy time",
            server.worker_busy_ns,
        ),
        (
            "sync_wait",
            "Time batches waited in a sync queue",
            server.sync_wait_ns,
        ),
        (
            "sync_run",
            "Time spent running durability batches",
            server.sync_run_ns,
        ),
    ];
    for (name, help, ns) in server_seconds {
        family(
            &mut out,
            &format!("xraft_server_{name}_seconds_total"),
            "counter",
            help,
            &[(nl.clone(), format!("{:.6}", *ns as f64 / 1e9))],
        );
    }
    // Store instrumentation: one family per operation, summed over the open
    // groups (a shared domain counts once). Fixed names from `STORE_OPS` /
    // `STORE_PARTS` so a scraper can rely on them.
    for (i, op) in STORE_OPS.iter().enumerate() {
        let (calls, ns) = server.store.ops[i];
        family(
            &mut out,
            &format!("xraft_store_{op}_calls_total"),
            "counter",
            "LogStore calls",
            &[(nl.clone(), calls.to_string())],
        );
        family(
            &mut out,
            &format!("xraft_store_{op}_seconds_total"),
            "counter",
            "LogStore wall time",
            &[(nl.clone(), format!("{:.6}", ns as f64 / 1e9))],
        );
    }
    for (i, part) in STORE_PARTS.iter().enumerate() {
        family(
            &mut out,
            &format!("xraft_store_{part}_seconds_total"),
            "counter",
            "LogStore hot-path breakdown",
            &[(
                nl.clone(),
                format!("{:.6}", server.store.parts[i] as f64 / 1e9),
            )],
        );
    }
    let hosted = groups.len();
    let leaders = groups.iter().filter(|g| g.is_leader).count();
    let server_gauges: &[(&str, &str, u64)] = &[
        (
            "running",
            "1 while the process is serving",
            server.running as u64,
        ),
        ("groups_hosted", "Groups currently open", hosted as u64),
        (
            "leaders_hosted",
            "Groups this process currently leads",
            leaders as u64,
        ),
    ];
    for (name, help, value) in server_gauges {
        family(
            &mut out,
            &format!("xraft_server_{name}"),
            "gauge",
            help,
            &[(nl.clone(), value.to_string())],
        );
    }
    if !opts.per_group {
        out.push_str("# EOF\n");
        return out;
    }

    for (name, help, get) in GROUP_COUNTERS {
        let samples: Vec<(String, String)> = groups
            .iter()
            .map(|g| (node_labels(node, g.group), get(g).to_string()))
            .collect();
        family(
            &mut out,
            &format!("xraft_group_{name}_total"),
            "counter",
            help,
            &samples,
        );
    }
    for (name, help, get) in GROUP_GAUGES {
        let samples: Vec<(String, String)> = groups
            .iter()
            .map(|g| (node_labels(node, g.group), get(g).to_string()))
            .collect();
        family(
            &mut out,
            &format!("xraft_group_{name}"),
            "gauge",
            help,
            &samples,
        );
    }
    // Latency: fixed quantiles of a power-of-two bucket histogram, so gauges.
    for (stem, help, read) in [
        (
            "propose_latency",
            "Proposal latency, bucket upper edge",
            (|m: &MetricsSnapshot| m.propose_latency) as fn(&MetricsSnapshot) -> HistogramSnapshot,
        ),
        (
            "read_latency",
            "Read latency, bucket upper edge",
            (|m: &MetricsSnapshot| m.read_latency) as fn(&MetricsSnapshot) -> HistogramSnapshot,
        ),
    ] {
        for q in ["p50", "p99", "max"] {
            let samples: Vec<(String, String)> = groups
                .iter()
                .map(|g| {
                    let h = read(&g.metrics);
                    let us = match q {
                        "p50" => h.p50_us,
                        "p99" => h.p99_us,
                        _ => h.max_us,
                    };
                    (
                        node_labels(node, g.group),
                        format!("{:.6}", us as f64 / 1e6),
                    )
                })
                .collect();
            family(
                &mut out,
                &format!("xraft_group_{stem}_{q}_seconds"),
                "gauge",
                help,
                &samples,
            );
        }
    }
    if opts.per_kind {
        // One family, one `# TYPE`: the kind is a label, not a metric name.
        let mut samples = Vec::new();
        for g in groups {
            for (kind, v) in &g.metrics.outbound_by_kind {
                let mut labels = node_labels(node, g.group);
                labels.push_str(",kind=\"");
                escape(kind, &mut labels);
                labels.push('"');
                samples.push((labels, v.to_string()));
            }
        }
        family(
            &mut out,
            "xraft_group_outbound_by_kind_total",
            "counter",
            "Outbound messages by raft message kind",
            &samples,
        );
    }
    // Replication lag: one series per (group, member) the leader is waiting on.
    let mut lag = Vec::new();
    for g in groups {
        for (member, entries) in &g.replication_lag {
            lag.push((
                format!("{},member=\"{member}\"", node_labels(node, g.group)),
                entries.to_string(),
            ));
        }
    }
    family(
        &mut out,
        "xraft_group_replication_lag_entries",
        "gauge",
        "Entries a member has not acknowledged",
        &lag,
    );
    // OpenMetrics end-of-stream marker; a Prometheus 0.0.4 scraper ignores it.
    out.push_str("# EOF\n");
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::metrics::HistogramSnapshot;

    fn sample(group: u64, leader: bool) -> GroupSample {
        let mut m = MetricsSnapshot {
            proposals: 10 * group,
            fsyncs: group,
            outbound_by_kind: vec![("AppendEntries", 3 * group), ("ReadIndex", group)],
            ..Default::default()
        };
        m.propose_latency = HistogramSnapshot {
            count: 5,
            avg_us: 1000,
            p50_us: 2048,
            p99_us: 8192,
            max_us: 9000,
        };
        GroupSample {
            group,
            metrics: m,
            leader: Some(2),
            is_leader: leader,
            running: true,
            apply_backlog_bytes: 4096 * group,
            dedup_entries: 5 * group,
            replication_lag: if leader { vec![(3, 7)] } else { Vec::new() },
        }
    }

    fn server() -> ServerMetricsSnapshot {
        ServerMetricsSnapshot {
            groups_open: 2,
            worker_turns: 100,
            worker_busy_ns: 1_500_000_000,
            running: true,
            ..Default::default()
        }
    }

    /// Walk the exposition the way a scraper does: every sample belongs to the
    /// family declared last, families are contiguous, and a name is typed once.
    fn check_format(text: &str) -> Vec<String> {
        let mut types: Vec<(String, String)> = Vec::new();
        let mut current: Option<String> = None;
        let mut seen_families: Vec<String> = Vec::new();
        let last = text.lines().last().unwrap();
        let mut eof_count = 0;
        for line in text.lines() {
            assert!(!line.is_empty(), "no blank lines in the exposition");
            if line == "# EOF" {
                eof_count += 1;
                assert_eq!(line, last, "# EOF must be the final line");
                continue;
            }
            if let Some(rest) = line.strip_prefix("# TYPE ") {
                let mut it = rest.splitn(2, ' ');
                let name = it.next().unwrap().to_string();
                let kind = it.next().unwrap().to_string();
                assert!(
                    kind == "counter" || kind == "gauge",
                    "unexpected type {kind}"
                );
                assert!(!types.iter().any(|(n, _)| *n == name), "{name} typed twice");
                assert!(
                    !seen_families.contains(&name),
                    "{name} samples are not contiguous"
                );
                if kind == "counter" {
                    assert!(name.ends_with("_total"), "counter {name} needs _total");
                }
                types.push((name.clone(), kind));
                current = Some(name);
            } else if line.starts_with("# HELP ") {
                // HELP precedes TYPE for the same family.
                let name = line.split(' ').nth(2).unwrap();
                assert!(current.as_deref() != Some(name), "HELP after samples");
            } else {
                let name = line.split(['{', ' ']).next().unwrap().to_string();
                assert_eq!(
                    current.as_deref(),
                    Some(name.as_str()),
                    "sample {name} outside its family"
                );
                if !seen_families.contains(&name) {
                    seen_families.push(name);
                }
                let value = line.rsplit(' ').next().unwrap();
                assert!(
                    value.parse::<f64>().is_ok(),
                    "value {value} is not a number"
                );
            }
        }
        assert!(text.ends_with("# EOF\n"), "exposition must end with # EOF");
        assert_eq!(eof_count, 1, "exactly one # EOF terminator");
        seen_families
    }

    #[test]
    fn the_exposition_ends_with_the_openmetrics_eof_marker() {
        // Both rendering paths (per-group on and off) terminate with # EOF, so
        // the body is a valid OpenMetrics stream as well as Prometheus 0.0.4.
        for opts in [
            ExportOptions::default(),
            ExportOptions {
                per_group: false,
                per_kind: false,
            },
        ] {
            let text = render(7, &server(), &[sample(1, true)], &opts);
            assert!(text.ends_with("# EOF\n"));
            assert_eq!(text.matches("# EOF").count(), 1);
            check_format(&text);
        }
    }

    #[test]
    fn the_exposition_is_well_formed() {
        let groups = vec![sample(1, true), sample(2, false)];
        let text = render(7, &server(), &groups, &ExportOptions::default());
        let families = check_format(&text);
        assert!(families.contains(&"xraft_group_proposals_total".to_string()));
        assert!(families.contains(&"xraft_group_is_leader".to_string()));
        assert!(families.contains(&"xraft_server_worker_busy_seconds_total".to_string()));
        assert!(text.contains("xraft_group_proposals_total{node=\"7\",group=\"1\"} 10"));
        assert!(text.contains("xraft_group_is_leader{node=\"7\",group=\"1\"} 1"));
        assert!(text.contains("xraft_group_is_leader{node=\"7\",group=\"2\"} 0"));
        assert!(text.contains("xraft_group_dedup_entries{node=\"7\",group=\"1\"} 5"));
        assert!(text.contains("xraft_server_groups_hosted{node=\"7\"} 2"));
        assert!(text.contains("xraft_server_leaders_hosted{node=\"7\"} 1"));
        // Nanoseconds become seconds, microseconds become seconds.
        assert!(text.contains("xraft_server_worker_busy_seconds_total{node=\"7\"} 1.500000"));
        assert!(text
            .contains("xraft_group_propose_latency_p99_seconds{node=\"7\",group=\"1\"} 0.008192"));
        assert!(text.contains(
            "xraft_group_replication_lag_entries{node=\"7\",group=\"1\",member=\"3\"} 7"
        ));
    }

    #[test]
    fn per_group_off_keeps_only_process_series() {
        let groups = vec![sample(1, true), sample(2, false)];
        let opts = ExportOptions {
            per_group: false,
            per_kind: false,
        };
        let text = render(7, &server(), &groups, &opts);
        check_format(&text);
        assert!(!text.contains("xraft_group_"), "no per-group series");
        // The shape gauges still describe the host.
        assert!(text.contains("xraft_server_groups_hosted{node=\"7\"} 2"));
        assert!(text.contains("xraft_server_leaders_hosted{node=\"7\"} 1"));
    }

    #[test]
    fn per_kind_is_one_family_with_a_kind_label() {
        let groups = vec![sample(1, true), sample(2, false)];
        let opts = ExportOptions {
            per_group: true,
            per_kind: true,
        };
        let text = render(7, &server(), &groups, &opts);
        check_format(&text);
        assert_eq!(
            text.matches("# TYPE xraft_group_outbound_by_kind_total counter")
                .count(),
            1
        );
        assert!(text.contains("kind=\"AppendEntries\""));
        assert!(text.contains("kind=\"ReadIndex\""));
    }

    #[test]
    fn label_values_are_escaped() {
        let mut s = String::new();
        escape("a\"b\\c\nd", &mut s);
        assert_eq!(s, "a\\\"b\\\\c\\nd");
    }

    #[test]
    fn an_empty_host_still_reports_its_shape() {
        let text = render(1, &server(), &[], &ExportOptions::default());
        check_format(&text);
        assert!(text.contains("xraft_server_groups_hosted{node=\"1\"} 0"));
        assert!(!text.contains("xraft_group_"));
    }
}
