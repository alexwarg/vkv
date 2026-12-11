//! Health checks.

use serde::{Deserialize, Serialize};
use std::time::Duration;

/// The state of a check, or of the node: the worst of its checks.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Status {
    /// Works as intended.
    Healthy,
    /// Works, with a problem to look at (e.g. memory near the limit, a peer link down).
    Degraded,
    /// Does not work as intended (e.g. no Raft leader).
    Unhealthy,
}

impl Status {
    /// `healthy`, `degraded` or `unhealthy`, as in the JSON.
    pub fn as_str(&self) -> &'static str {
        match self {
            Status::Healthy => "healthy",
            Status::Degraded => "degraded",
            Status::Unhealthy => "unhealthy",
        }
    }

    /// For the `vkv_health_status{check}` gauge: 0 healthy, 1 degraded, 2 unhealthy.
    pub fn as_gauge(&self) -> f64 {
        f64::from(*self as u8)
    }
}

/// One health check.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Check {
    /// What it checks, e.g. `memory`, `raft.leader`, `mm.peer.<name>`.
    pub name: String,
    /// Its result.
    pub status: Status,
    /// Why the check is not healthy; empty when it is.
    pub detail: String,
}

impl Check {
    /// A healthy check.
    pub fn ok(name: &str) -> Self {
        Check {
            name: name.into(),
            status: Status::Healthy,
            detail: String::new(),
        }
    }

    /// A degraded check, and why.
    pub fn degraded(name: &str, detail: impl Into<String>) -> Self {
        Check {
            name: name.into(),
            status: Status::Degraded,
            detail: detail.into(),
        }
    }

    /// An unhealthy check, and why.
    pub fn unhealthy(name: &str, detail: impl Into<String>) -> Self {
        Check {
            name: name.into(),
            status: Status::Unhealthy,
            detail: detail.into(),
        }
    }
}

/// The node's health: the worst check decides.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Health {
    /// The worst status of the checks, `Healthy` without checks.
    pub status: Status,
    /// Every check.
    pub checks: Vec<Check>,
}

impl Health {
    /// The health of these checks: the worst decides.
    pub fn from_checks(checks: Vec<Check>) -> Self {
        let status = checks
            .iter()
            .map(|c| c.status)
            .max()
            .unwrap_or(Status::Healthy);
        Health { status, checks }
    }

    /// The check named `name`.
    pub fn check(&self, name: &str) -> Option<&Check> {
        self.checks.iter().find(|c| c.name == name)
    }
}

/// Thresholds of the health checks.
#[derive(Debug, Clone)]
pub struct HealthConfig {
    /// `memory` is degraded above this share of `max_memory`.
    pub memory_degraded_ratio: f64,
    /// Events (evictions, marker GC by limit or timeout, handshake failures) count for this
    /// long after they happened.
    pub window: Duration,
    /// How often health is evaluated for [`crate::Node::watch_health`].
    pub interval: Duration,
    /// A multi-master peer link may be down this long (e.g. at startup) before `mm.peer.<name>`
    /// is degraded.
    pub mm_down_grace: Duration,
    /// `mm.peer.<name>` is degraded when the peer's oldest unacked frame is older than this.
    pub mm_lag_max: Duration,
    /// `raft.quorum` is unhealthy after this long without a leader.
    pub raft_quorum_grace: Duration,
    /// `raft.quorum` is degraded when a member is this many entries behind, and `raft.apply`
    /// when this member's applied index is this far behind its log.
    pub raft_lag_max: u64,
    /// `persist` is degraded when changes are pending and the last save is older than this.
    pub save_max_age: Duration,
    /// How long [`crate::Node::cluster_status`] waits for each member.
    pub status_timeout: Duration,
}

impl Default for HealthConfig {
    fn default() -> Self {
        Self {
            memory_degraded_ratio: 0.9,
            window: Duration::from_secs(300),
            interval: Duration::from_secs(1),
            mm_down_grace: Duration::from_secs(10),
            mm_lag_max: Duration::from_secs(30),
            raft_quorum_grace: Duration::from_secs(3),
            raft_lag_max: 1000,
            save_max_age: Duration::from_secs(3 * 3600),
            status_timeout: Duration::from_millis(500),
        }
    }
}
