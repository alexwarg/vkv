//! The node: a keyspace plus its background tasks, health and status.

use crate::health::{Check, Health, HealthConfig, Status};
use crate::status::{
    ClusterStatus, KeyspaceStatus, NodeInfo, NodeStatus, RespStatus, TransportStatus,
};
use bytes::Bytes;
use parking_lot::Mutex;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tracing::{info, warn};
use vkv_core::{Clock, Config, Eviction, GcParams, Keyspace, OriginId, SystemClock};
use vkv_core::{Out, Writer};
use vkv_mm::{Driver, MmConfig, PeerAddr};
use vkv_net::Endpoint;

/// Multi-master replication to other clusters.
pub struct MmSetup {
    pub config: MmConfig,
    /// The transport; its peer allowlist must contain every MM peer.
    pub endpoint: Arc<Endpoint>,
    pub listen: SocketAddr,
    pub peers: Vec<PeerAddr>,
}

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
    mm: Option<MmSetup>,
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
            mm: None,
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
    /// Replicates to other clusters (multi-master). Turns on deletion markers; marker GC then
    /// follows the peers' acks. The transport is attached for status and health.
    pub fn mm(mut self, setup: MmSetup) -> Self {
        self.keyspace.keep_deleted = true;
        self.transport = Some(setup.endpoint.clone());
        self.mm = Some(setup);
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
            mm: Mutex::new(None),
        });

        let mut tasks = vec![
            tokio::spawn(expire_task(node.clone(), self.expire_interval)),
            tokio::spawn(health_task(node.clone())),
        ];
        if let Some(setup) = self.mm {
            let mut config = setup.config;
            if config.node == MmConfig::default().node {
                config.node = setup.endpoint.name().to_string();
            }
            config.peers = setup.peers.iter().map(|p| p.name.clone()).collect();
            config.max_deleted = node.gc.max_deleted;
            config.deleted_timeout = node.gc.deleted_timeout;
            let engine = vkv_mm::Engine::new(config, node.ks.clone());
            let driver = Driver::start(engine, setup.endpoint, setup.listen, setup.peers).await?;
            *node.mm.lock() = Some(driver);
        } else {
            // marker GC without peers; with multi-master, the engine does it
            tasks.push(tokio::spawn(gc_task(node.clone())));
        }
        #[cfg(feature = "metrics")]
        tasks.push(tokio::spawn(crate::metrics::task(node.clone())));
        #[cfg(feature = "resp")]
        if let Some((addr, config)) = self.resp {
            let sink: Option<vkv_resp::EffectSink> = node.mm.lock().clone().map(|d| {
                let d = Arc::downgrade(&d);
                Arc::new(move |effects| {
                    if let Some(d) = d.upgrade() {
                        d.submit(effects);
                    }
                }) as vkv_resp::EffectSink
            });
            let server = vkv_resp::RespServer::with_sink(node.ks.clone(), config, sink);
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
    mm: Mutex<Option<Arc<Driver>>>,
}

impl Node {
    pub fn builder() -> NodeBuilder {
        NodeBuilder::default()
    }

    /// The multi-master driver, if configured.
    pub fn mm(&self) -> Option<Arc<Driver>> {
        self.mm.lock().clone()
    }

    fn replicate(&self, effects: Vec<vkv_core::Effect>) {
        if let Some(d) = self.mm.lock().as_ref() {
            d.submit(effects);
        }
    }

    /// Runs a write and replicates its effects. Write through the node (or its RESP listener),
    /// not through [`Node::keyspace`] directly, or the write stays local.
    pub fn write<T>(
        &self,
        f: impl FnOnce(&Writer<'_>) -> vkv_core::Result<Out<T>>,
    ) -> vkv_core::Result<T> {
        let out = f(&self.ks.local())?;
        self.replicate(out.effects);
        Ok(out.reply)
    }

    pub fn get(&self, key: &[u8]) -> Option<Bytes> {
        self.ks.get(key)
    }

    pub fn set(
        &self,
        key: impl Into<Bytes>,
        value: impl Into<Bytes>,
        opts: vkv_core::SetOpts,
    ) -> vkv_core::Result<vkv_core::SetReply> {
        self.write(|w| w.set(key, value, opts))
    }

    pub fn del<K: AsRef<[u8]>>(&self, keys: &[K]) -> i64 {
        self.write(|w| Ok(w.del(keys))).expect("infallible")
    }

    pub fn get_del(&self, key: impl Into<Bytes>) -> Option<Bytes> {
        self.write(|w| Ok(w.get_del(key))).expect("infallible")
    }

    pub fn del_if_eq(&self, key: impl Into<Bytes>, value: &[u8]) -> i64 {
        self.write(|w| Ok(w.del_if_eq(key, value)))
            .expect("infallible")
    }

    pub fn incr_by(&self, key: impl Into<Bytes>, delta: i64) -> vkv_core::Result<i64> {
        self.write(|w| w.incr_by(key, delta))
    }

    pub fn del_prefix(&self, prefix: &[u8]) -> i64 {
        self.write(|w| Ok(w.del_prefix(prefix)))
            .expect("infallible")
    }

    pub fn scan_prefix(&self, prefix: &[u8]) -> Vec<(Bytes, Bytes)> {
        self.ks.scan_prefix(prefix)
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

        if let Some(mm) = self.mm() {
            let grace = self.started.elapsed() > self.health_config.mm_down_grace;
            for p in mm.status().peers {
                let name = format!("mm.peer.{}", p.name);
                checks.push(if p.stale_floor.is_some() {
                    Check::degraded(
                        &name,
                        "deletion markers it had not acked were removed: deletes may come back",
                    )
                } else if grace && (p.out != "streaming" || p.inl != "streaming") {
                    Check::degraded(&name, format!("link out={} in={}", p.out, p.inl))
                } else if p.lag_us > self.health_config.mm_lag_max.as_micros() as u64 {
                    Check::degraded(
                        &name,
                        format!(
                            "{} frames not acked, {} ms behind",
                            p.lag_frames,
                            p.lag_us / 1000
                        ),
                    )
                } else {
                    Check::ok(&name)
                });
            }
        }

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
        let mm = self.mm().map(|d| (d.status(), d.listen_addr()));
        let gc = match &mm {
            Some((m, _)) => (m.gc_acked, m.gc_limit, m.gc_timeout),
            None => (
                self.events.gc_acked.load(Ordering::Relaxed),
                self.events.gc_limit.load(Ordering::Relaxed),
                self.events.gc_timeout.load(Ordering::Relaxed),
            ),
        };
        NodeStatus {
            node: NodeInfo {
                node_id: self.node_id.clone(),
                cluster_id: self.cluster_id.clone(),
                origin: self.ks.config().origin.to_string(),
                mode: if mm.is_some() { "mm" } else { "standalone" }.into(),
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
                deleted_gc_acked: gc.0,
                deleted_gc_limit: gc.1,
                deleted_gc_timeout: gc.2,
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
            mm: mm.map(|(m, listen)| crate::status::MmStatus {
                origin: m.origin.to_string(),
                seq: m.seq,
                log_start: m.log_start,
                log_end: m.log_end,
                log_bytes: m.log_bytes,
                watermark: m.watermark.map(|w| w.to_string()),
                snapshot_skipped: m.snapshot_skipped,
                listen: listen.to_string(),
                peers: m
                    .peers
                    .into_iter()
                    .map(|p| crate::status::MmPeerStatus {
                        name: p.name,
                        out: p.out.into(),
                        inl: p.inl.into(),
                        acked: p.acked,
                        lag_frames: p.lag_frames,
                        lag_ms: p.lag_us / 1000,
                        stale: p.stale_floor.is_some(),
                        frames_tx: p.stats.frames_tx,
                        frames_rx: p.stats.frames_rx,
                        dropped_dedupe: p.stats.dropped_dedupe,
                        dropped_drift: p.stats.dropped_drift,
                        dropped_own: p.stats.dropped_own,
                        merges: p.stats.merges,
                        merged_keys: p.stats.merged_keys,
                        snapshots_sent: p.stats.snapshots_sent,
                    })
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
        if let Some(d) = self.mm.lock().take() {
            d.shutdown();
        }
        self.ready.store(false, Ordering::Release);
    }
}

impl Drop for Node {
    fn drop(&mut self) {
        for t in self.tasks.get_mut().drain(..) {
            t.abort();
        }
        if let Some(d) = self.mm.get_mut().take() {
            d.shutdown();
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
