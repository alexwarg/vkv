//! Status structs and their Prometheus text rendering.

use crate::health::Health;
use serde::Serialize;
use std::fmt::Write;

#[derive(Debug, Clone, Serialize)]
pub struct NodeInfo {
    pub node_id: String,
    pub cluster_id: String,
    pub origin: String,
    /// `standalone | mm | raft | raft+mm`
    pub mode: String,
    pub version: String,
    pub uptime_secs: u64,
    /// Fingerprint of the transport public key, if a transport is attached.
    pub public_key: Option<String>,
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct KeyspaceStatus {
    pub keys: usize,
    pub deleted_markers: usize,
    pub memory_bytes: usize,
    pub max_memory_bytes: usize,
    pub hits: u64,
    pub misses: u64,
    pub expired: u64,
    pub evicted: u64,
    pub deleted_gc_acked: u64,
    pub deleted_gc_limit: u64,
    pub deleted_gc_timeout: u64,
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct TransportStatus {
    pub sessions_opened: u64,
    pub rekeys: u64,
    /// `(reason, count)`: `unknown_key`, `bad_psk`, `identity_mismatch`, `replay`, ...
    pub handshake_failures: Vec<(String, u64)>,
}

#[derive(Debug, Clone, Serialize)]
pub struct RespStatus {
    pub addr: String,
}

/// This node's view (`GET /status`). Raft, MM and persistence sections are added with their
/// milestones.
#[derive(Debug, Clone, Serialize)]
pub struct NodeStatus {
    pub node: NodeInfo,
    pub health: Health,
    pub keyspace: KeyspaceStatus,
    pub transport: Option<TransportStatus>,
    pub resp: Option<RespStatus>,
}

/// The aggregated view (`GET /status/cluster`). Until Raft and MM exist, one node.
#[derive(Debug, Clone, Serialize)]
pub struct ClusterStatus {
    pub cluster_id: String,
    pub nodes: Vec<NodeStatus>,
}

fn esc(v: &str) -> String {
    v.replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n")
}

/// Renders the status in the Prometheus text format, metric prefix `vkv_`.
pub fn prometheus(s: &NodeStatus) -> String {
    let mut out = String::new();
    let labels = format!(
        "node=\"{}\",cluster=\"{}\"",
        esc(&s.node.node_id),
        esc(&s.node.cluster_id)
    );
    let mut metric = |name: &str, kind: &str, help: &str, samples: &[(String, f64)]| {
        let _ = writeln!(out, "# HELP vkv_{name} {help}\n# TYPE vkv_{name} {kind}");
        for (extra, v) in samples {
            let l = if extra.is_empty() {
                labels.clone()
            } else {
                format!("{labels},{extra}")
            };
            let _ = writeln!(out, "vkv_{name}{{{l}}} {v}");
        }
    };
    let one = |v: f64| [(String::new(), v)];
    let k = &s.keyspace;
    metric("up", "gauge", "1 while the node runs.", &one(1.0));
    metric(
        "uptime_seconds",
        "gauge",
        "Seconds since the node started.",
        &one(s.node.uptime_secs as f64),
    );
    metric(
        "keys",
        "gauge",
        "Live keys.",
        &[("scope=\"all\"".into(), k.keys as f64)],
    );
    metric(
        "deleted_markers",
        "gauge",
        "Deletion markers kept for LWW.",
        &one(k.deleted_markers as f64),
    );
    metric(
        "memory_bytes",
        "gauge",
        "Approximate memory used by entries.",
        &one(k.memory_bytes as f64),
    );
    metric(
        "max_memory_bytes",
        "gauge",
        "Memory limit, 0 = unlimited.",
        &one(k.max_memory_bytes as f64),
    );
    metric(
        "keyspace_hits_total",
        "counter",
        "Reads that found a key.",
        &one(k.hits as f64),
    );
    metric(
        "keyspace_misses_total",
        "counter",
        "Reads that found no key.",
        &one(k.misses as f64),
    );
    metric(
        "expired_total",
        "counter",
        "Keys removed by expiry.",
        &one(k.expired as f64),
    );
    metric(
        "evicted_total",
        "counter",
        "Keys removed by eviction.",
        &one(k.evicted as f64),
    );
    metric(
        "deleted_gc_total",
        "counter",
        "Deletion markers removed, by reason.",
        &[
            ("reason=\"acked\"".into(), k.deleted_gc_acked as f64),
            ("reason=\"limit\"".into(), k.deleted_gc_limit as f64),
            ("reason=\"timeout\"".into(), k.deleted_gc_timeout as f64),
        ],
    );
    let health: Vec<(String, f64)> =
        std::iter::once(("check=\"overall\"".to_string(), s.health.status.as_gauge()))
            .chain(
                s.health
                    .checks
                    .iter()
                    .map(|c| (format!("check=\"{}\"", esc(&c.name)), c.status.as_gauge())),
            )
            .collect();
    metric(
        "health_status",
        "gauge",
        "0 healthy, 1 degraded, 2 unhealthy.",
        &health,
    );
    if let Some(t) = &s.transport {
        metric(
            "sessions_opened_total",
            "counter",
            "Authenticated transport sessions.",
            &one(t.sessions_opened as f64),
        );
        metric(
            "rekeys_total",
            "counter",
            "Transport rekeys.",
            &one(t.rekeys as f64),
        );
        let fails: Vec<(String, f64)> = t
            .handshake_failures
            .iter()
            .map(|(r, n)| (format!("reason=\"{}\"", esc(r)), *n as f64))
            .collect();
        metric(
            "handshake_failures_total",
            "counter",
            "Rejected handshakes, by reason.",
            &fails,
        );
    }
    out
}
