//! Status structs and their Prometheus text rendering.

use crate::health::Health;
use serde::{Deserialize, Serialize};
use std::fmt::Write;

/// Who the node is, and how it runs.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NodeInfo {
    /// [`NodeBuilder::node_id`](crate::NodeBuilder::node_id).
    pub node_id: String,
    /// [`NodeBuilder::cluster_id`](crate::NodeBuilder::cluster_id).
    pub cluster_id: String,
    /// The origin id this node's writes carry (with Raft, the cluster's).
    pub origin: String,
    /// `standalone | mm | raft | raft+mm`
    pub mode: String,
    /// vkv's crate version.
    pub version: String,
    /// Seconds since the node started.
    pub uptime_secs: u64,
    /// The transport's identity, if a transport is attached: the fingerprint of the Noise
    /// public key, the pin of the TLS key.
    pub public_key: Option<String>,
}

/// The replicated keyspace.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct KeyspaceStatus {
    /// Live keys.
    pub keys: usize,
    /// Deletion markers kept for last-writer-wins.
    pub deleted_markers: usize,
    /// Approximate memory used by entries.
    pub memory_bytes: usize,
    /// The memory limit, `0` for none.
    pub max_memory_bytes: usize,
    /// Reads that found a key.
    pub hits: u64,
    /// Reads that found no key.
    pub misses: u64,
    /// Keys removed by expiry.
    pub expired: u64,
    /// Keys removed by eviction.
    pub evicted: u64,
    /// Markers removed once every peer acked them.
    pub deleted_gc_acked: u64,
    /// Markers removed because there were too many
    /// ([`GcConfig::max_deleted`](crate::GcConfig::max_deleted)).
    pub deleted_gc_limit: u64,
    /// Markers removed after waiting too long for acks
    /// ([`GcConfig::deleted_timeout`](crate::GcConfig::deleted_timeout)).
    pub deleted_gc_timeout: u64,
}

/// The transport between nodes.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct TransportStatus {
    /// `noise`, `tls`, or what a transport of the application calls itself.
    #[serde(default)]
    pub kind: String,
    /// Authenticated sessions opened.
    pub sessions_opened: u64,
    /// Session rekeys.
    pub rekeys: u64,
    /// Sessions of `sessions_opened` on kernel TLS (feature `ktls`).
    #[serde(default)]
    pub ktls_sessions: u64,
    /// `(reason, count)`: `unknown_key`, `bad_psk`, `identity_mismatch`, `replay`, ...
    pub handshake_failures: Vec<(String, u64)>,
}

/// One multi-master peer.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MmPeerStatus {
    /// The peer cluster's name.
    pub name: String,
    /// My log to the peer: `down | hello | snapshot | streaming`
    pub out: String,
    /// The peer's log to me: `down | hello | merging | streaming`
    pub inl: String,
    /// The peer has every frame of my log before this index; `None` before its first ack.
    pub acked: Option<u64>,
    /// My frames the peer has not acked.
    pub lag_frames: u64,
    /// Age of the oldest frame the peer has not acked.
    pub lag_ms: u64,
    /// Deletion markers it had not acked were removed (degraded).
    pub stale: bool,
    /// Frames sent.
    pub frames_tx: u64,
    /// Frames received.
    pub frames_rx: u64,
    /// Received frames already applied (through another path).
    pub dropped_dedupe: u64,
    /// Received frames whose clock was too far ahead.
    pub dropped_drift: u64,
    /// Received frames of my own origin, echoed back.
    pub dropped_own: u64,
    /// Snapshot merges from the peer.
    pub merges: u64,
    /// Keys taken over in those merges.
    pub merged_keys: u64,
    /// Snapshots sent to the peer.
    pub snapshots_sent: u64,
    /// The peer cluster's own summary.
    pub summary: Option<ClusterSummary>,
}

/// Multi-master replication on this node.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MmStatus {
    /// The origin id of this node's frames.
    pub origin: String,
    /// The sequence number of the last frame this node created.
    pub seq: u64,
    /// The first frame index in the log (older ones were trimmed).
    pub log_start: u64,
    /// The index the next frame gets.
    pub log_end: u64,
    /// Approximate size of the log.
    pub log_bytes: usize,
    /// The causally stable point every peer has acked (an HLC); `None` without peers.
    pub watermark: Option<String>,
    /// Snapshot entries not taken because their deletion marker was removed here.
    pub snapshot_skipped: u64,
    /// Where it listens for the peer clusters.
    pub listen: String,
    /// Every peer cluster.
    pub peers: Vec<MmPeerStatus>,
}

/// One Raft member, as this node knows it.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RaftMemberStatus {
    /// Its Raft id.
    pub id: u64,
    /// Its name.
    pub name: String,
    /// Its Raft address.
    pub addr: String,
    /// Whether it votes (a learner does not).
    pub voter: bool,
    /// Last log index replicated to the member (known on the leader).
    pub matched: Option<u64>,
    /// Entries behind the leader (on the leader).
    pub lag: Option<u64>,
}

/// Raft on this node.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RaftStatus {
    /// This member's Raft id.
    pub id: u64,
    /// `leader | follower | candidate | learner`
    pub role: String,
    /// The current term.
    pub term: u64,
    /// The leader's id, `None` while there is none.
    pub leader: Option<u64>,
    /// The last log index.
    pub last_log: Option<u64>,
    /// The last applied log index.
    pub applied: Option<u64>,
    /// The log index of the latest snapshot.
    pub snapshot: Option<u64>,
    /// The log index up to which the log was purged.
    pub purged: Option<u64>,
    /// Every member.
    pub members: Vec<RaftMemberStatus>,
}

/// The RESP server.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RespStatus {
    /// Where it listens.
    pub addr: String,
}

/// Snapshots on disk.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PersistStatus {
    /// The snapshot directory.
    pub dir: String,
    /// The last successful save (Unix ms), if any since the start.
    pub last_save_unix_ms: Option<u64>,
    /// Mutations since the last save started.
    pub changes_since_save: u64,
    /// The error of the last save, if it failed.
    pub last_error: Option<String>,
}

/// This node's view (`GET /status`). Raft, MM and persistence sections are added with their
/// milestones.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NodeStatus {
    /// Who the node is.
    pub node: NodeInfo,
    /// Its health checks.
    pub health: Health,
    /// The replicated keyspace.
    pub keyspace: KeyspaceStatus,
    /// The transport, if one is attached.
    pub transport: Option<TransportStatus>,
    /// Multi-master, if configured (with Raft: on the leader).
    pub mm: Option<MmStatus>,
    /// Raft, if configured.
    pub raft: Option<RaftStatus>,
    /// The RESP server, if it runs.
    pub resp: Option<RespStatus>,
    /// Persistence, if configured.
    pub persist: Option<PersistStatus>,
}

/// The aggregated view (`GET /status/cluster`): every member of this cluster and
/// every peer cluster. Read-only, served from any node, no quorum needed.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClusterStatus {
    /// This cluster's name.
    pub cluster_id: String,
    /// The node that answered.
    pub answered_by: String,
    /// The Raft members (or this node alone without Raft).
    pub nodes: Vec<MemberView>,
    /// The multi-master peer clusters, as this cluster's MM node sees them.
    pub peers: Vec<PeerClusterView>,
}

/// One member as the answering node sees it.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MemberView {
    /// Its Raft id, `None` without Raft.
    pub raft_id: Option<u64>,
    /// Its name.
    pub name: String,
    /// Whether it answered.
    pub reachable: bool,
    /// Why the member did not answer.
    pub error: Option<String>,
    /// Its status; the last known one if it is unreachable now.
    pub status: Option<NodeStatus>,
}

/// A peer cluster: our link to it, and its own summary (sent over the link).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PeerClusterView {
    /// The peer cluster's name.
    pub name: String,
    /// Our log to it: `down | hello | snapshot | streaming`.
    pub out: String,
    /// Its log to us: `down | hello | merging | streaming`.
    pub inl: String,
    /// Our frames it has not acked.
    pub lag_frames: u64,
    /// Age of the oldest frame it has not acked.
    pub lag_ms: u64,
    /// Its own summary, as it sent it; `None` before it did.
    pub summary: Option<ClusterSummary>,
}

/// What a cluster tells its peer clusters about itself.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClusterSummary {
    /// The cluster's name.
    pub cluster_id: String,
    /// The node running multi-master (the Raft leader in `raft+mm`).
    pub mm_node: String,
    /// Members that answered.
    pub members_up: usize,
    /// All members.
    pub members_total: usize,
    /// The worst health of its members.
    pub health: crate::health::Status,
    /// Its links to its own peers: `(peer, out, in)`.
    pub links: Vec<(String, String, String)>,
}

fn esc(v: &str) -> String {
    v.replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n")
}

/// Renders the status in the Prometheus text format, metric prefix `vkv_`.
#[expect(
    clippy::cast_precision_loss,
    reason = "Prometheus values are f64: counts beyond 2^53 only lose precision"
)]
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
    if let Some(p) = &s.persist {
        metric(
            "persist_last_save_unix_ms",
            "gauge",
            "The last successful snapshot save (Unix ms), 0 if none since the start.",
            &one(p.last_save_unix_ms.unwrap_or(0) as f64),
        );
        metric(
            "persist_changes_since_save",
            "gauge",
            "Mutations since the last save started.",
            &one(p.changes_since_save as f64),
        );
        metric(
            "persist_failing",
            "gauge",
            "1 if the last save failed.",
            &one(f64::from(u8::from(p.last_error.is_some()))),
        );
    }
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
    if let Some(r) = &s.raft {
        metric(
            "raft_term",
            "gauge",
            "Current Raft term.",
            &one(r.term as f64),
        );
        metric(
            "raft_is_leader",
            "gauge",
            "1 on the Raft leader.",
            &one(f64::from(u8::from(r.leader == Some(r.id)))),
        );
        metric(
            "raft_last_log_index",
            "gauge",
            "Last Raft log index.",
            &one(r.last_log.unwrap_or(0) as f64),
        );
        metric(
            "raft_applied_index",
            "gauge",
            "Last applied Raft log index.",
            &one(r.applied.unwrap_or(0) as f64),
        );
        let lag: Vec<(String, f64)> = r
            .members
            .iter()
            .filter_map(|m| {
                m.lag
                    .map(|l| (format!("member=\"{}\"", esc(&m.name)), l as f64))
            })
            .collect();
        metric(
            "raft_member_lag_entries",
            "gauge",
            "Entries a member is behind (on the leader).",
            &lag,
        );
    }
    if let Some(m) = &s.mm {
        let per = |f: &dyn Fn(&MmPeerStatus) -> f64| -> Vec<(String, f64)> {
            m.peers
                .iter()
                .map(|p| (format!("peer=\"{}\"", esc(&p.name)), f(p)))
                .collect()
        };
        metric(
            "mm_log_frames",
            "gauge",
            "Frames in the multi-master log.",
            &one((m.log_end - m.log_start) as f64),
        );
        metric(
            "mm_log_bytes",
            "gauge",
            "Approximate size of the multi-master log.",
            &one(m.log_bytes as f64),
        );
        let links: Vec<(String, f64)> = m
            .peers
            .iter()
            .flat_map(|p| {
                [("out", &p.out), ("in", &p.inl)].map(|(link, state)| {
                    (
                        format!("peer=\"{}\",link=\"{link}\"", esc(&p.name)),
                        f64::from(u8::from(state == "streaming")),
                    )
                })
            })
            .collect();
        metric(
            "mm_peer_streaming",
            "gauge",
            "1 while the link streams.",
            &links,
        );
        metric(
            "mm_peer_lag_frames",
            "gauge",
            "My frames the peer has not acked.",
            &per(&|p| p.lag_frames as f64),
        );
        metric(
            "mm_peer_lag_seconds",
            "gauge",
            "Age of the oldest frame the peer has not acked.",
            &per(&|p| p.lag_ms as f64 / 1000.0),
        );
        metric(
            "mm_peer_stale",
            "gauge",
            "1 if markers the peer had not acked were removed.",
            &per(&|p| f64::from(u8::from(p.stale))),
        );
        let frames: Vec<(String, f64)> = m
            .peers
            .iter()
            .flat_map(|p| {
                [("tx", p.frames_tx), ("rx", p.frames_rx)]
                    .map(|(dir, n)| (format!("peer=\"{}\",dir=\"{dir}\"", esc(&p.name)), n as f64))
            })
            .collect();
        metric(
            "mm_frames_total",
            "counter",
            "Frames sent and received.",
            &frames,
        );
        let dropped: Vec<(String, f64)> = m
            .peers
            .iter()
            .flat_map(|p| {
                [
                    ("dedupe", p.dropped_dedupe),
                    ("drift", p.dropped_drift),
                    ("own", p.dropped_own),
                ]
                .map(|(r, n)| {
                    (
                        format!("peer=\"{}\",reason=\"{r}\"", esc(&p.name)),
                        n as f64,
                    )
                })
            })
            .collect();
        metric(
            "mm_frames_dropped_total",
            "counter",
            "Received frames not applied, by reason.",
            &dropped,
        );
        metric(
            "mm_merges_total",
            "counter",
            "Snapshot merges from the peer.",
            &per(&|p| p.merges as f64),
        );
        metric(
            "mm_snapshots_sent_total",
            "counter",
            "Snapshots sent to the peer.",
            &per(&|p| p.snapshots_sent as f64),
        );
        metric(
            "mm_snapshot_skipped_total",
            "counter",
            "Snapshot entries not taken back because their marker was removed here.",
            &one(m.snapshot_skipped as f64),
        );
    }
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
        metric(
            "ktls_sessions_total",
            "counter",
            "Transport sessions on kernel TLS.",
            &one(t.ktls_sessions as f64),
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
