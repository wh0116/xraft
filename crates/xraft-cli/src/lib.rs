//! Shared plumbing of the two binaries: `--key=value` arguments, the KV read
//! resolver a node hands its frontend, and scraping a node's metrics.
//!
//! The runtime is state-machine agnostic, so the *node* is where a key becomes
//! a value: [`kv_read`] is the resolver it passes to the frontend.
#![forbid(unsafe_code)]

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use xraft_core::{Error, StateMachine};
use xraft_kv::KvStateMachine;
use xraft_runtime::controller;
use xraft_runtime::frontend::ReadFn;

#[derive(Debug, Clone, Default)]
pub struct Args(HashMap<String, String>);

impl Args {
    /// `--key=value`, or `--flag` for a boolean. Anything else is refused: a
    /// silently ignored argument is a benchmark that measures the wrong thing.
    pub fn parse() -> Result<Self, String> {
        let mut m = HashMap::new();
        for a in std::env::args().skip(1) {
            let Some(a) = a.strip_prefix("--") else {
                return Err(format!("expected --key=value, got {a}"));
            };
            let (k, v) = a.split_once('=').unwrap_or((a, "1"));
            m.insert(k.to_string(), v.to_string());
        }
        Ok(Args(m))
    }

    pub fn num(&self, k: &str, d: u64) -> u64 {
        self.0.get(k).and_then(|v| v.parse().ok()).unwrap_or(d)
    }

    pub fn text(&self, k: &str, d: &str) -> String {
        self.0.get(k).cloned().unwrap_or_else(|| d.to_string())
    }

    pub fn addr(&self, k: &str, d: &str) -> SocketAddr {
        self.text(k, d).parse().unwrap_or_else(|e| {
            panic!("--{k} is not a socket address: {e}");
        })
    }

    /// Comma-separated list, empty entries dropped.
    pub fn list(&self, k: &str) -> Vec<String> {
        self.text(k, "")
            .split(',')
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .collect()
    }

    pub fn addrs(&self, k: &str) -> Vec<SocketAddr> {
        self.list(k)
            .iter()
            .map(|s| {
                s.parse()
                    .unwrap_or_else(|e| panic!("--{k} entry {s} is not a socket address: {e}"))
            })
            .collect()
    }
}

/// Build the shared TLS identity from `--tls-cert/--tls-key/--tls-ca` (PEM file
/// paths). No `--tls-cert` means plaintext. `--tls-client-auth` demands a client
/// certificate (mTLS); `--tls-server-name` is the name a client verifies on the
/// server certificate. The same identity secures the peer transport, the
/// frontend, the admin endpoint and the tools that dial them.
#[cfg(feature = "tls")]
pub fn build_tls(
    a: &Args,
) -> Result<Option<xraft_runtime::tls::TlsConfig>, Box<dyn std::error::Error>> {
    let cert = a.text("tls-cert", "");
    if cert.is_empty() {
        return Ok(None);
    }
    let key = a.text("tls-key", "");
    let ca = a.text("tls-ca", "");
    if key.is_empty() || ca.is_empty() {
        return Err("--tls-cert requires --tls-key and --tls-ca".into());
    }
    Ok(Some(xraft_runtime::tls::TlsConfig {
        cert_pem: std::fs::read(&cert)?,
        key_pem: std::fs::read(&key)?,
        ca_pem: std::fs::read(&ca)?,
        client_auth: a.num("tls-client-auth", 0) > 0,
        server_name: a.text("tls-server-name", "localhost"),
    }))
}

/// Resolve a read key against a KV group. The frontend runs this on the apply
/// thread once the read index has applied.
pub fn kv_read() -> ReadFn {
    Arc::new(|sm: &dyn StateMachine, key: &[u8]| {
        let kv = sm
            .as_any()
            .downcast_ref::<KvStateMachine>()
            .ok_or_else(|| Error::InvalidConfig("not a kv group".into()))?;
        let k =
            std::str::from_utf8(key).map_err(|_| Error::InvalidConfig("key is not utf8".into()))?;
        Ok(kv.get(k).map(|v| v.into_bytes()))
    })
}

/// One node's Prometheus exposition.
pub fn scrape(addr: SocketAddr, timeout: Duration) -> std::io::Result<String> {
    let (code, body) = controller::request(addr, "GET", "/metrics", timeout)?;
    if code != 200 {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!("metrics returned {code}"),
        ));
    }
    Ok(body)
}

/// [`scrape`] inside a TLS tunnel (`tls` feature).
#[cfg(feature = "tls")]
pub fn scrape_tls(
    addr: SocketAddr,
    timeout: Duration,
    tls: &xraft_runtime::tls::TlsConfig,
) -> std::io::Result<String> {
    let (code, body) = controller::request_tls(addr, "GET", "/metrics", timeout, tls)?;
    if code != 200 {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!("metrics returned {code}"),
        ));
    }
    Ok(body)
}

/// Sum every sample of one family, across all label sets. A missing family is
/// zero, so a node that never did the thing simply contributes nothing.
pub fn sum_metric(text: &str, name: &str) -> f64 {
    let mut total = 0.0;
    for line in text.lines() {
        if line.starts_with('#') {
            continue;
        }
        let Some(rest) = line.strip_prefix(name) else {
            continue;
        };
        if !rest.starts_with('{') && !rest.starts_with(' ') {
            continue;
        }
        if let Some(v) = rest
            .split_whitespace()
            .last()
            .and_then(|v| v.parse::<f64>().ok())
        {
            total += v;
        }
    }
    total
}

/// The counters a benchmark compares before and after its window.
#[derive(Debug, Clone, Copy, Default)]
pub struct ServerSample {
    pub sync_jobs: f64,
    pub sync_coalesced: f64,
    pub sync_run_s: f64,
    pub sync_wait_s: f64,
    pub worker_busy_s: f64,
    pub worker_turns: f64,
    /// Durability reports delivered to groups: one fsync of a shared domain
    /// reports to every member it covered, so this exceeds the fsync count.
    pub reports: f64,
    pub inbound: f64,
    pub outbound: f64,
    pub apply_ops: f64,
    pub ticks: f64,
    /// Store instrumentation (seconds, summed over nodes): method totals and
    /// the lock / encode / flush breakdowns of the hot paths.
    pub append_s: f64,
    pub append_lock_s: f64,
    pub append_encode_s: f64,
    pub entries_s: f64,
    pub entries_lock_s: f64,
    pub entries_io_s: f64,
    pub prepare_s: f64,
    pub prepare_lock_s: f64,
    pub prepare_flush_s: f64,
    pub prepare_hand_s: f64,
    pub term_s: f64,
    pub meta_s: f64,
    pub mark_durable_s: f64,
    pub hard_state_s: f64,
    pub fast_s: f64,
    pub snapshot_s: f64,
}

impl ServerSample {
    pub fn from_text(text: &str) -> Self {
        ServerSample {
            sync_jobs: sum_metric(text, "xraft_server_sync_jobs_total"),
            sync_coalesced: sum_metric(text, "xraft_server_sync_coalesced_total"),
            sync_run_s: sum_metric(text, "xraft_server_sync_run_seconds_total"),
            sync_wait_s: sum_metric(text, "xraft_server_sync_wait_seconds_total"),
            worker_busy_s: sum_metric(text, "xraft_server_worker_busy_seconds_total"),
            worker_turns: sum_metric(text, "xraft_server_worker_turns_total"),
            reports: sum_metric(text, "xraft_group_fsyncs_total"),
            inbound: sum_metric(text, "xraft_group_inbound_total"),
            outbound: sum_metric(text, "xraft_group_outbound_total"),
            apply_ops: sum_metric(text, "xraft_group_apply_ops_total"),
            ticks: sum_metric(text, "xraft_group_ticks_total"),
            append_s: sum_metric(text, "xraft_store_append_seconds_total"),
            append_lock_s: sum_metric(text, "xraft_store_append_lock_seconds_total"),
            append_encode_s: sum_metric(text, "xraft_store_append_encode_seconds_total"),
            entries_s: sum_metric(text, "xraft_store_entries_seconds_total"),
            entries_lock_s: sum_metric(text, "xraft_store_entries_lock_seconds_total"),
            entries_io_s: sum_metric(text, "xraft_store_entries_io_seconds_total"),
            prepare_s: sum_metric(text, "xraft_store_prepare_seconds_total"),
            prepare_lock_s: sum_metric(text, "xraft_store_prepare_lock_seconds_total"),
            prepare_flush_s: sum_metric(text, "xraft_store_prepare_flush_seconds_total"),
            prepare_hand_s: sum_metric(text, "xraft_store_prepare_hand_seconds_total"),
            term_s: sum_metric(text, "xraft_store_term_seconds_total"),
            meta_s: sum_metric(text, "xraft_store_meta_seconds_total"),
            mark_durable_s: sum_metric(text, "xraft_store_mark_durable_seconds_total"),
            hard_state_s: sum_metric(text, "xraft_store_hard_state_seconds_total"),
            fast_s: sum_metric(text, "xraft_store_fast_seconds_total"),
            snapshot_s: sum_metric(text, "xraft_store_snapshot_seconds_total"),
        }
    }

    pub fn add(&mut self, o: &ServerSample) {
        self.sync_jobs += o.sync_jobs;
        self.sync_coalesced += o.sync_coalesced;
        self.sync_run_s += o.sync_run_s;
        self.sync_wait_s += o.sync_wait_s;
        self.worker_busy_s += o.worker_busy_s;
        self.worker_turns += o.worker_turns;
        self.reports += o.reports;
        self.inbound += o.inbound;
        self.outbound += o.outbound;
        self.apply_ops += o.apply_ops;
        self.ticks += o.ticks;
        self.append_s += o.append_s;
        self.append_lock_s += o.append_lock_s;
        self.append_encode_s += o.append_encode_s;
        self.entries_s += o.entries_s;
        self.entries_lock_s += o.entries_lock_s;
        self.entries_io_s += o.entries_io_s;
        self.prepare_s += o.prepare_s;
        self.prepare_lock_s += o.prepare_lock_s;
        self.prepare_flush_s += o.prepare_flush_s;
        self.prepare_hand_s += o.prepare_hand_s;
        self.term_s += o.term_s;
        self.meta_s += o.meta_s;
        self.mark_durable_s += o.mark_durable_s;
        self.hard_state_s += o.hard_state_s;
        self.fast_s += o.fast_s;
        self.snapshot_s += o.snapshot_s;
    }

    pub fn sub(&self, o: &ServerSample) -> ServerSample {
        ServerSample {
            sync_jobs: self.sync_jobs - o.sync_jobs,
            sync_coalesced: self.sync_coalesced - o.sync_coalesced,
            sync_run_s: self.sync_run_s - o.sync_run_s,
            sync_wait_s: self.sync_wait_s - o.sync_wait_s,
            worker_busy_s: self.worker_busy_s - o.worker_busy_s,
            worker_turns: self.worker_turns - o.worker_turns,
            reports: self.reports - o.reports,
            inbound: self.inbound - o.inbound,
            outbound: self.outbound - o.outbound,
            apply_ops: self.apply_ops - o.apply_ops,
            ticks: self.ticks - o.ticks,
            append_s: self.append_s - o.append_s,
            append_lock_s: self.append_lock_s - o.append_lock_s,
            append_encode_s: self.append_encode_s - o.append_encode_s,
            entries_s: self.entries_s - o.entries_s,
            entries_lock_s: self.entries_lock_s - o.entries_lock_s,
            entries_io_s: self.entries_io_s - o.entries_io_s,
            prepare_s: self.prepare_s - o.prepare_s,
            prepare_lock_s: self.prepare_lock_s - o.prepare_lock_s,
            prepare_flush_s: self.prepare_flush_s - o.prepare_flush_s,
            prepare_hand_s: self.prepare_hand_s - o.prepare_hand_s,
            term_s: self.term_s - o.term_s,
            meta_s: self.meta_s - o.meta_s,
            mark_durable_s: self.mark_durable_s - o.mark_durable_s,
            hard_state_s: self.hard_state_s - o.hard_state_s,
            fast_s: self.fast_s - o.fast_s,
            snapshot_s: self.snapshot_s - o.snapshot_s,
        }
    }

    /// Physical fsync round trips: every batch that did not run was superseded.
    pub fn runs(&self) -> f64 {
        self.sync_jobs - self.sync_coalesced
    }
}
