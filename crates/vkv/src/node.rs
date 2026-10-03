//! The node: a keyspace plus its background tasks, health and status.

use crate::health::{Check, Health, HealthConfig, Status};
use crate::status::{
    ClusterStatus, KeyspaceStatus, NodeInfo, NodeStatus, RespStatus, TransportStatus,
};
use parking_lot::Mutex;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tracing::{info, warn};
use vkv_core::{Clock, Config, Eviction, GcParams, Keyspace, OriginId, SystemClock};
use vkv_net::Endpoint;

/// Deletion marker GC settings.
#[derive(Debug, Clone)]
pub struct GcConfig {
    pub max_deleted: usize,
    pub deleted_timeout: Duration,
    pub interval: Duration,
}

impl Default for GcConfig {
    fn default() -> Self {
        Self {
            max_deleted: 1_000_000,
            deleted_timeout: Duration::from_secs(24 * 3600),
            interval: Duration::from_secs(1),
        }
    }
}

/// Builds and starts a [`Node`].
pub struct NodeBuilder {
    node_id: String,
    cluster_id: String,
    keyspace: Config,
    clock: Arc<dyn Clock>,
    gc: GcConfig,
    health: HealthConfig,
    expire_interval: Duration,
    transport: Option<Arc<Endpoint>>,
    #[cfg(feature = "resp")]
    resp: Option<(SocketAddr, vkv_resp::RespConfig)>,
    #[cfg(feature = "http")]
    http: Option<crate::http::HttpConfig>,
}

impl Default for NodeBuilder {
    fn default() -> Self {
        Self {
            node_id: "vkv".into(),
            cluster_id: "default".into(),
            keyspace: Config {
                // standalone until replication exists: markers are not needed
                keep_deleted: false,
                ..Config::default()
            },
            clock: Arc::new(SystemClock),
            gc: GcConfig::default(),
            health: HealthConfig::default(),
            expire_interval: Duration::from_millis(100),
            transport: None,
            #[cfg(feature = "resp")]
            resp: None,
            #[cfg(feature = "http")]
            http: None,
        }
    }
}

/// A stable 64-bit origin id from the node id and the process start (a run id).
fn run_origin(node_id: &str) -> OriginId {
    use std::hash::{BuildHasher, RandomState};
    OriginId(RandomState::new().hash_one((node_id, std::process::id(), Instant::now())))
}

impl NodeBuilder {
    pub fn node_id(mut self, id: impl Into<String>) -> Self {
        self.node_id = id.into();
        self
    }
    pub fn cluster_id(mut self, id: impl Into<String>) -> Self {
        self.cluster_id = id.into();
        self
    }
    pub fn max_memory(mut self, bytes: usize) -> Self {
        self.keyspace.max_memory = bytes;
        self
    }
    pub fn eviction(mut self, eviction: Eviction) -> Self {
        self.keyspace.eviction = eviction;
        self
    }
    pub fn shards(mut self, shards: usize) -> Self {
        self.keyspace.shards = shards;
        self
    }
    /// Keep deletion markers (needed once peers replicate).
    pub fn keep_deleted(mut self, keep: bool) -> Self {
        self.keyspace.keep_deleted = keep;
        self
    }
    pub fn gc(mut self, gc: GcConfig) -> Self {
        self.gc = gc;
        self
    }
    pub fn health(mut self, health: HealthConfig) -> Self {
        self.health = health;
        self
    }
    pub fn clock(mut self, clock: Arc<dyn Clock>) -> Self {
        self.clock = clock;
        self
    }
    pub fn expire_interval(mut self, interval: Duration) -> Self {
        self.expire_interval = interval;
        self
    }
    /// Attaches a transport endpoint, for its status and health check.
    pub fn transport(mut self, endpoint: Arc<Endpoint>) -> Self {
        self.transport = Some(endpoint);
        self
    }
    /// Serves RESP2 on `addr` (feature `resp`).
    #[cfg(feature = "resp")]
    pub fn resp(mut self, addr: SocketAddr, config: vkv_resp::RespConfig) -> Self {
        self.resp = Some((addr, config));
        self
    }
    /// Serves the health and status endpoints (feature `http`).
    #[cfg(feature = "http")]
    pub fn http(mut self, config: crate::http::HttpConfig) -> Self {
        self.http = Some(config);
        self
    }

    /// Starts the background tasks and listeners. Needs a Tokio runtime.
    pub async fn start(self) -> std::io::Result<Arc<Node>> {
        let mut keyspace = self.keyspace;
        keyspace.origin = run_origin(&self.node_id);
        let ks = Arc::new(Keyspace::new(keyspace, self.clock));
        let (health_tx, _) = watch::channel(Health::from_checks(vec![]));
        let node = Arc::new(Node {
            node_id: self.node_id,
            cluster_id: self.cluster_id,
            ks,
            started: Instant::now(),
            gc: self.gc,
            health_config: self.health,
            health_tx,
            transport: self.transport,
            events: Events::default(),
            tasks: Mutex::new(Vec::new()),
            ready: AtomicBool::new(false),
            resp_addr: Mutex::new(None),
            http_addr: Mutex::new(None),
        });

        #[allow(unused_mut)] // pushed to with the optional features
        let mut tasks = vec![
            tokio::spawn(expire_task(node.clone(), self.expire_interval)),
            tokio::spawn(gc_task(node.clone())),
            tokio::spawn(health_task(node.clone())),
        ];
        #[cfg(feature = "metrics")]
        tasks.push(tokio::spawn(crate::metrics::task(node.clone())));
        #[cfg(feature = "resp")]
        if let Some((addr, config)) = self.resp {
            let server = vkv_resp::RespServer::new(node.ks.clone(), config);
            let (local, task) = server.bind(addr).await?;
            info!(%local, "vkv RESP listening");
            *node.resp_addr.lock() = Some(local);
            tasks.push(task);
        }
        #[cfg(feature = "http")]
        if let Some(config) = self.http {
            let (local, task) = crate::http::serve(node.clone(), config).await?;
            info!(%local, "vkv HTTP listening");
            *node.http_addr.lock() = Some(local);
            tasks.push(task);
        }
        *node.tasks.lock() = tasks;
        node.ready.store(true, Ordering::Release);
        node.refresh_health();
        Ok(node)
    }
}

/// Timestamps of recent events that degrade health for a while.
#[derive(Debug, Default)]
struct Events {
    evicted: AtomicU64,
    evicted_at: Mutex<Option<Instant>>,
    gc_unacked_at: Mutex<Option<Instant>>,
    gc_acked: AtomicU64,
    gc_limit: AtomicU64,
    gc_timeout: AtomicU64,
    handshake_failures: AtomicU64,
    handshake_failed_at: Mutex<Option<Instant>>,
}

/// An in-process vkv node.
pub struct Node {
    node_id: String,
    cluster_id: String,
    ks: Arc<Keyspace>,
    started: Instant,
    gc: GcConfig,
    health_config: HealthConfig,
    health_tx: watch::Sender<Health>,
    transport: Option<Arc<Endpoint>>,
    events: Events,
    tasks: Mutex<Vec<JoinHandle<()>>>,
    ready: AtomicBool,
    resp_addr: Mutex<Option<SocketAddr>>,
    http_addr: Mutex<Option<SocketAddr>>,
}

impl Node {
    pub fn builder() -> NodeBuilder {
        NodeBuilder::default()
    }

    pub fn keyspace(&self) -> &Arc<Keyspace> {
        &self.ks
    }

    pub fn node_id(&self) -> &str {
        &self.node_id
    }

    pub fn resp_addr(&self) -> Option<SocketAddr> {
        *self.resp_addr.lock()
    }

    pub fn http_addr(&self) -> Option<SocketAddr> {
        *self.http_addr.lock()
    }

    /// Background tasks are running and no fatal error happened.
    pub fn is_live(&self) -> bool {
        let tasks = self.tasks.lock();
        !tasks.is_empty() && tasks.iter().all(|t| !t.is_finished())
    }

    /// Started (initial load, Raft join and merges are added with their milestones) and not
    /// unhealthy.
    pub fn is_ready(&self) -> bool {
        self.ready.load(Ordering::Acquire) && self.health().status != Status::Unhealthy
    }

    fn recent(&self, at: &Mutex<Option<Instant>>) -> bool {
        at.lock()
            .is_some_and(|t| t.elapsed() < self.health_config.window)
    }

    /// Evaluates every check now.
    pub fn health(&self) -> Health {
        let mut checks = Vec::new();

        checks.push(if self.is_live() || !self.ready.load(Ordering::Acquire) {
            Check::ok("runtime")
        } else {
            Check::unhealthy("runtime", "a background task stopped")
        });

        let config = self.ks.config();
        let used = self.ks.used_memory();
        let ratio = self.health_config.memory_degraded_ratio;
        checks.push(
            if config.max_memory > 0 && used as f64 > config.max_memory as f64 * ratio {
                Check::degraded(
                    "memory",
                    format!(
                        "{used} of {} bytes used ({:.0} %)",
                        config.max_memory,
                        used as f64 * 100.0 / config.max_memory as f64
                    ),
                )
            } else if self.recent(&self.events.evicted_at) {
                Check::degraded("memory", "evicting keys")
            } else {
                Check::ok("memory")
            },
        );

        let deleted = self.ks.stats().deleted;
        checks.push(
            if self.gc.max_deleted > 0 && deleted >= self.gc.max_deleted {
                Check::degraded("deleted", format!("max_deleted reached ({deleted})"))
            } else if self.recent(&self.events.gc_unacked_at) {
                Check::degraded(
                    "deleted",
                    "deletion markers removed by limit or timeout before they were acked",
                )
            } else {
                Check::ok("deleted")
            },
        );

        if self.transport.is_some() {
            checks.push(if self.recent(&self.events.handshake_failed_at) {
                Check::degraded("transport", "rejected handshakes recently")
            } else {
                Check::ok("transport")
            });
        }
        Health::from_checks(checks)
    }

    /// Health updates: a new value on every change of a check's status.
    pub fn watch_health(&self) -> watch::Receiver<Health> {
        self.health_tx.subscribe()
    }

    fn refresh_health(&self) {
        // record events that happened since the last evaluation
        let st = self.ks.stats();
        if st.evicted > self.events.evicted.swap(st.evicted, Ordering::Relaxed) {
            *self.events.evicted_at.lock() = Some(Instant::now());
        }
        if let Some(t) = &self.transport {
            let fails: u64 = t.stats().handshake_failures().iter().map(|(_, n)| n).sum();
            if fails
                > self
                    .events
                    .handshake_failures
                    .swap(fails, Ordering::Relaxed)
            {
                *self.events.handshake_failed_at.lock() = Some(Instant::now());
            }
        }

        let health = self.health();
        self.health_tx.send_if_modified(|old| {
            let changed = old.status != health.status
                || old
                    .checks
                    .iter()
                    .map(|c| (&c.name, c.status))
                    .ne(health.checks.iter().map(|c| (&c.name, c.status)));
            if changed {
                for c in &health.checks {
                    let before = old.check(&c.name).map(|o| o.status);
                    if before != Some(c.status) {
                        match c.status {
                            Status::Healthy => info!(check = c.name, "vkv health check recovered"),
                            _ => warn!(
                                check = c.name,
                                status = c.status.as_str(),
                                detail = c.detail,
                                "vkv health check"
                            ),
                        }
                    }
                }
                *old = health.clone();
            }
            changed
        });
    }

    /// This node's status (`GET /status`).
    pub fn status(&self) -> NodeStatus {
        let st = self.ks.stats();
        NodeStatus {
            node: NodeInfo {
                node_id: self.node_id.clone(),
                cluster_id: self.cluster_id.clone(),
                origin: self.ks.config().origin.to_string(),
                mode: "standalone".into(),
                version: env!("CARGO_PKG_VERSION").into(),
                uptime_secs: self.started.elapsed().as_secs(),
                public_key: self
                    .transport
                    .as_ref()
                    .map(|t| t.public_key().fingerprint()),
            },
            health: self.health(),
            keyspace: KeyspaceStatus {
                keys: st.keys,
                deleted_markers: st.deleted,
                memory_bytes: st.memory,
                max_memory_bytes: self.ks.config().max_memory,
                hits: st.hits,
                misses: st.misses,
                expired: st.expired,
                evicted: st.evicted,
                deleted_gc_acked: self.events.gc_acked.load(Ordering::Relaxed),
                deleted_gc_limit: self.events.gc_limit.load(Ordering::Relaxed),
                deleted_gc_timeout: self.events.gc_timeout.load(Ordering::Relaxed),
            },
            transport: self.transport.as_ref().map(|t| TransportStatus {
                sessions_opened: t.stats().sessions_opened.load(Ordering::Relaxed),
                rekeys: t.stats().rekeys.load(Ordering::Relaxed),
                handshake_failures: t
                    .stats()
                    .handshake_failures()
                    .into_iter()
                    .map(|(r, n)| (r.as_str().to_string(), n))
                    .collect(),
            }),
            resp: self.resp_addr().map(|a| RespStatus {
                addr: a.to_string(),
            }),
        }
    }

    /// The aggregated view. Until Raft and MM exist, it holds this node only.
    pub async fn cluster_status(&self) -> ClusterStatus {
        ClusterStatus {
            cluster_id: self.cluster_id.clone(),
            nodes: vec![self.status()],
        }
    }

    /// Prometheus text format of [`Node::status`].
    pub fn prometheus(&self) -> String {
        crate::status::prometheus(&self.status())
    }

    /// Stops the background tasks and listeners.
    pub fn shutdown(&self) {
        for t in self.tasks.lock().drain(..) {
            t.abort();
        }
        self.ready.store(false, Ordering::Release);
    }
}

impl Drop for Node {
    fn drop(&mut self) {
        for t in self.tasks.get_mut().drain(..) {
            t.abort();
        }
    }
}

async fn expire_task(node: Arc<Node>, interval: Duration) {
    let mut tick = tokio::time::interval(interval);
    loop {
        tick.tick().await;
        // like Valkey's active expiry: keep going while there is a lot to do
        while node.ks.expire_cycle(1000) == 1000 {
            tokio::task::yield_now().await;
        }
    }
}

async fn gc_task(node: Arc<Node>) {
    let mut tick = tokio::time::interval(node.gc.interval);
    loop {
        tick.tick().await;
        let st = node.ks.gc_deleted(GcParams {
            // no peers yet: nothing is acked by anyone else
            watermark: None,
            max_deleted: node.gc.max_deleted,
            timeout_us: node.gc.deleted_timeout.as_micros() as u64,
        });
        let ev = &node.events;
        ev.gc_acked.fetch_add(st.acked as u64, Ordering::Relaxed);
        ev.gc_limit.fetch_add(st.limit as u64, Ordering::Relaxed);
        ev.gc_timeout
            .fetch_add(st.timeout as u64, Ordering::Relaxed);
        if st.unacked_floor.is_some() && node.ks.config().keep_deleted {
            *ev.gc_unacked_at.lock() = Some(Instant::now());
        }
    }
}

async fn health_task(node: Arc<Node>) {
    let mut tick = tokio::time::interval(node.health_config.interval);
    loop {
        tick.tick().await;
        node.refresh_health();
    }
}
