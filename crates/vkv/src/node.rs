//! The node: a keyspace plus its background tasks, health and status.

use crate::api::Event;
use crate::health::{Check, Health, HealthConfig, Status};
use crate::status::{
    ClusterStatus, ClusterSummary, KeyspaceStatus, MemberView, NodeInfo, NodeStatus,
    PeerClusterView, RespStatus, TransportStatus,
};
#[cfg(feature = "raft")]
use crate::status::{RaftMemberStatus, RaftStatus};
use parking_lot::Mutex;
#[cfg(feature = "raft")]
use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::Weak;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};
use tokio::sync::broadcast;
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tracing::{info, warn};
use vkv_core::ReadConsistency;
use vkv_core::{
    Clock, Config, DropOffTask, Eviction, GcParams, Keyspace, OriginId, STEP, Scope, SystemClock,
};
use vkv_mm::{Driver, MmConfig, PeerAddr};
use vkv_net::Transport;
#[cfg(feature = "raft")]
use vkv_raft::{Handler, Member, NodeId, RaftConfig, RaftNode};

/// Raft inside the cluster. Made with [`RaftSetup::new`].
#[cfg(feature = "raft")]
#[non_exhaustive]
pub struct RaftSetup {
    /// This member's Raft id.
    pub id: NodeId,
    /// `cluster` is taken from the node's `cluster_id`.
    pub config: RaftConfig,
    /// All voters, including this one.
    pub members: BTreeMap<NodeId, Member>,
    /// Bootstrap the cluster from this member (on one member, the first time).
    pub initialize: bool,
    /// How the members reach each other.
    pub transport: RaftTransport,
}

/// How Raft members reach each other: [`RaftTransport::net`] or [`RaftTransport::custom`].
#[cfg(feature = "raft")]
#[non_exhaustive]
pub enum RaftTransport {
    /// Over `vkv-net`: listen for the other members on `listen`. `Member::name` is the peer name
    /// the transport knows, `Member::addr` its Raft address.
    #[non_exhaustive]
    Net {
        /// This node's transport: a Noise or TLS endpoint that accepts the members, or one of
        /// the application.
        transport: Arc<dyn Transport>,
        /// Where this member listens for the others, in the form of the transport.
        listen: String,
    },
    /// Any other transport (e.g. the in-memory `vkv_raft::Router`); register
    /// [`Node::raft`] as its handler.
    Custom(Arc<dyn vkv_raft::Transport>),
}

#[cfg(feature = "raft")]
impl RaftSetup {
    /// Member `id` of the voters `members` (this one included), reached over `transport`. The
    /// config is the default and the cluster is not bootstrapped from here; see
    /// [`RaftSetup::config`] and [`RaftSetup::initialize`].
    pub fn new(id: NodeId, members: BTreeMap<NodeId, Member>, transport: RaftTransport) -> Self {
        Self {
            id,
            config: RaftConfig::default(),
            members,
            initialize: false,
            transport,
        }
    }

    /// Raft settings; `cluster` is taken from the node's `cluster_id`.
    #[must_use]
    pub fn config(mut self, config: RaftConfig) -> Self {
        self.config = config;
        self
    }

    /// Bootstrap the cluster from this member (on one member, the first time).
    #[must_use]
    pub fn initialize(mut self, initialize: bool) -> Self {
        self.initialize = initialize;
        self
    }
}

#[cfg(feature = "raft")]
impl RaftTransport {
    /// Over `transport` (e.g. an `Arc<Endpoint>`), listening for the other members on `listen`,
    /// in the form of the transport (`host:port` for TCP).
    pub fn net(transport: Arc<dyn Transport>, listen: impl std::fmt::Display) -> Self {
        Self::Net {
            transport,
            listen: listen.to_string(),
        }
    }

    /// Any other transport (e.g. the in-memory `vkv_raft::Router`); register [`Node::raft`] as
    /// its handler.
    pub fn custom(transport: Arc<dyn vkv_raft::Transport>) -> Self {
        Self::Custom(transport)
    }
}

/// Multi-master replication to other clusters. With Raft, the leader runs it, and
/// `peers` list each peer cluster's members (only their leader listens). Made with
/// [`MmSetup::new`].
#[derive(Clone)]
#[non_exhaustive]
pub struct MmSetup {
    /// Replication settings: forwarding, log and window sizes, heartbeat. Its `peers` come
    /// from `peers` below, `max_deleted` and `deleted_timeout` from [`NodeBuilder::gc`].
    pub config: MmConfig,
    /// The transport; it must accept every MM peer (a Noise endpoint's allowlist, a TLS
    /// endpoint's trust).
    pub transport: Arc<dyn Transport>,
    /// Where this node listens for the peer clusters, in the form of the transport.
    pub listen: String,
    /// The peer clusters: their names and addresses.
    pub peers: Vec<PeerAddr>,
}

impl MmSetup {
    /// Over `transport` (e.g. an `Arc<Endpoint>`), listening on `listen` in the form of the
    /// transport (`host:port` for TCP), to the peer clusters `peers`; default settings, see
    /// [`MmSetup::config`].
    pub fn new(
        transport: Arc<dyn Transport>,
        listen: impl std::fmt::Display,
        peers: Vec<PeerAddr>,
    ) -> Self {
        Self {
            config: MmConfig::default(),
            transport,
            listen: listen.to_string(),
            peers,
        }
    }

    /// Replication settings. Its `peers` come from [`MmSetup::peers`], `max_deleted` and
    /// `deleted_timeout` from [`NodeBuilder::gc`].
    #[must_use]
    pub fn config(mut self, config: MmConfig) -> Self {
        self.config = config;
        self
    }
}

/// Deletion marker GC settings.
#[derive(Debug, Clone)]
pub struct GcConfig {
    /// Deletion markers kept at most; beyond it the oldest are removed (`limit` in
    /// `vkv_deleted_gc_total`), even if a peer has not acked them.
    pub max_deleted: usize,
    /// How long a marker waits for every peer's ack before it is removed anyway (`timeout`).
    pub deleted_timeout: Duration,
    /// How often marker GC runs.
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

/// Snapshots on disk. In Raft mode, the cluster data is persisted by Raft itself
/// (WAL and snapshots in `dir/raft`), and the node's files hold its node-local data only.
#[derive(Debug, Clone)]
pub struct PersistConfig {
    /// Where the snapshot files are.
    pub dir: std::path::PathBuf,
    /// Save when any rule matches, like Valkey's `save <seconds> <changes>`.
    pub save: Vec<SaveRule>,
    /// Snapshot files kept, so a corrupt newest one falls back to the one before.
    pub keep: usize,
    /// Save in [`Node::shutdown`].
    pub save_on_shutdown: bool,
}

/// `save <after> <changes>`: save once `after` passed since the last save and at least
/// `changes` mutations happened.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SaveRule {
    /// Time since the last save.
    pub after: Duration,
    /// Mutations since the last save.
    pub changes: u64,
}

impl SaveRule {
    /// `save <after> <changes>`.
    pub fn new(after: Duration, changes: u64) -> Self {
        Self { after, changes }
    }
}

impl PersistConfig {
    /// Valkey's default save rules (3600 1, 300 100, 60 10000), two files, save on shutdown.
    pub fn new(dir: impl Into<std::path::PathBuf>) -> Self {
        Self {
            dir: dir.into(),
            save: vec![
                SaveRule::new(Duration::from_secs(3600), 1),
                SaveRule::new(Duration::from_secs(300), 100),
                SaveRule::new(Duration::from_secs(60), 10_000),
            ],
            keep: 2,
            save_on_shutdown: true,
        }
    }
}

/// The node's snapshot state.
struct Persist {
    config: PersistConfig,
    dir: vkv_persist::SnapshotDir,
    /// When the last save started and the change count then.
    last: Mutex<(Instant, u64)>,
    last_ok_unix_ms: AtomicU64,
    last_error: Mutex<Option<String>>,
    saving: tokio::sync::Mutex<()>,
}

/// Builds and starts a [`Node`].
pub struct NodeBuilder {
    node_id: String,
    /// `None`: `default`, and multi-master without Raft goes by the transport's name.
    cluster_id: Option<String>,
    keyspace: Config,
    clock: Arc<dyn Clock>,
    gc: GcConfig,
    health: HealthConfig,
    expire_interval: Duration,
    transport: Option<Arc<dyn Transport>>,
    mm: Option<MmSetup>,
    #[cfg(feature = "raft")]
    raft: Option<RaftSetup>,
    read_consistency: ReadConsistency,
    persist: Option<PersistConfig>,
    #[cfg(feature = "resp")]
    resp: Option<(SocketAddr, vkv_resp::RespConfig)>,
    #[cfg(feature = "http")]
    http: Option<crate::http::HttpConfig>,
}

impl Default for NodeBuilder {
    fn default() -> Self {
        Self {
            node_id: "vkv".into(),
            cluster_id: None,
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
            #[cfg(feature = "raft")]
            raft: None,
            read_consistency: ReadConsistency::Linearizable,
            persist: None,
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
    /// This node's name, for status, logs and metrics (default `vkv`).
    #[must_use]
    pub fn node_id(mut self, id: impl Into<String>) -> Self {
        self.node_id = id.into();
        self
    }
    /// The cluster's name (default `default`); with Raft it also names the cluster's origin,
    /// the same on every member. It is the name multi-master peers know this cluster by (their
    /// [`PeerAddr`](vkv_mm::PeerAddr)); without one, a node outside Raft goes by its
    /// transport's name there.
    #[must_use]
    pub fn cluster_id(mut self, id: impl Into<String>) -> Self {
        self.cluster_id = Some(id.into());
        self
    }
    /// The memory limit in bytes, `0` for none (the default). What happens at the limit is the
    /// [`NodeBuilder::eviction`] policy.
    #[must_use]
    pub fn max_memory(mut self, bytes: usize) -> Self {
        self.keyspace.max_memory = bytes;
        self
    }
    /// The eviction policy at `max_memory`, as Valkey's `maxmemory-policy`.
    #[must_use]
    pub fn eviction(mut self, eviction: Eviction) -> Self {
        self.keyspace.eviction = eviction;
        self
    }
    /// Shards of the keyspace, each with its own lock (default 64).
    #[must_use]
    pub fn shards(mut self, shards: usize) -> Self {
        self.keyspace.shards = shards;
        self
    }
    /// Keep deletion markers (needed once peers replicate).
    #[must_use]
    pub fn keep_deleted(mut self, keep: bool) -> Self {
        self.keyspace.keep_deleted = keep;
        self
    }
    /// Deletion marker GC settings.
    #[must_use]
    pub fn gc(mut self, gc: GcConfig) -> Self {
        self.gc = gc;
        self
    }
    /// Thresholds of the health checks.
    #[must_use]
    pub fn health(mut self, health: HealthConfig) -> Self {
        self.health = health;
        self
    }
    /// The clock for expiry and timestamps (default the system clock; tests use a manual one).
    #[must_use]
    pub fn clock(mut self, clock: Arc<dyn Clock>) -> Self {
        self.clock = clock;
        self
    }
    /// How often the active expiry runs (default 100 ms).
    #[must_use]
    pub fn expire_interval(mut self, interval: Duration) -> Self {
        self.expire_interval = interval;
        self
    }
    /// Attaches a transport (e.g. an `Arc<Endpoint>`), for its status and health check.
    #[must_use]
    pub fn transport(mut self, transport: Arc<dyn Transport>) -> Self {
        self.transport = Some(transport);
        self
    }
    /// Replicates to other clusters (multi-master). Turns on deletion markers; marker GC then
    /// follows the peers' acks. The transport is attached for status and health.
    #[must_use]
    pub fn mm(mut self, setup: MmSetup) -> Self {
        self.keyspace.keep_deleted = true;
        self.transport = Some(setup.transport.clone());
        self.mm = Some(setup);
        self
    }

    /// Raft inside the cluster: `Cluster` and `Global` writes become strict.
    #[cfg(feature = "raft")]
    #[must_use]
    pub fn raft(mut self, setup: RaftSetup) -> Self {
        if let RaftTransport::Net { transport, .. } = &setup.transport {
            self.transport = Some(transport.clone());
        }
        self.raft = Some(setup);
        self
    }

    /// Snapshots on disk: loaded at start, saved by rules, [`Node::save`] and on shutdown.
    #[must_use]
    pub fn persist(mut self, config: PersistConfig) -> Self {
        self.persist = Some(config);
        self
    }

    /// The default consistency of [`Node::get`] and the other reads with Raft
    /// (`Linearizable` unless changed).
    #[must_use]
    pub fn read_consistency(mut self, c: ReadConsistency) -> Self {
        self.read_consistency = c;
        self
    }

    /// Serves RESP2 on `addr` (feature `resp`). Experimental, for development: keep `addr` on
    /// `127.0.0.1` or a trusted network and set a password (see the `vkv-resp` crate docs).
    #[cfg(feature = "resp")]
    #[must_use]
    pub fn resp(mut self, addr: SocketAddr, config: vkv_resp::RespConfig) -> Self {
        self.resp = Some((addr, config));
        self
    }
    /// Serves the health and status endpoints (feature `http`). For development and internal
    /// monitoring, on `127.0.0.1` or a trusted network only (see [`HttpConfig`]).
    ///
    /// [`HttpConfig`]: crate::HttpConfig
    #[cfg(feature = "http")]
    #[must_use]
    pub fn http(mut self, config: crate::http::HttpConfig) -> Self {
        self.http = Some(config);
        self
    }

    /// Starts the background tasks and listeners. Needs a Tokio runtime.
    ///
    /// # Errors
    ///
    /// When a listener cannot bind (RESP, HTTP, Raft, multi-master), the snapshot directory
    /// cannot be read, or Raft cannot start (e.g. its WAL is unreadable).
    pub async fn start(self) -> std::io::Result<Arc<Node>> {
        let mut keyspace = self.keyspace;
        keyspace.origin = run_origin(&self.node_id);
        if keyspace.drop_off_task.is_none() {
            keyspace.drop_off_task = Some(drop_on_blocking_pool());
        }
        // node-local data: never replicated, kept out of Raft snapshots
        let node_ks = Arc::new(Keyspace::new(
            Config {
                keep_deleted: false,
                ..keyspace.clone()
            },
            self.clock.clone(),
        ));
        let ks = Arc::new(Keyspace::new(keyspace, self.clock));
        // load the newest snapshot; with Raft, Raft loads the cluster data itself
        let mut resume = Vec::new();
        let persist = match self.persist {
            Some(config) => {
                let dir = vkv_persist::SnapshotDir::new(&config.dir, "node", config.keep)?;
                // reading, decoding and loading the whole keyspace: not on a runtime worker
                #[cfg(feature = "raft")]
                let with_main = self.raft.is_none();
                #[cfg(not(feature = "raft"))]
                let with_main = true;
                let (main_ks, local_ks) = (ks.clone(), node_ks.clone());
                let (dir, loaded) = tokio::task::spawn_blocking(move || {
                    let loaded = dir.load_latest()?.map(|(path, rdb)| {
                        let main = if with_main {
                            rdb.load_into(vkv_persist::DB_MAIN, &main_ks)
                        } else {
                            0
                        };
                        let local = rdb.load_into(vkv_persist::DB_NODE, &local_ks);
                        (path, main, local, rdb.mm_resume())
                    });
                    Ok::<_, std::io::Error>((dir, loaded))
                })
                .await
                .map_err(std::io::Error::other)??;
                if let Some((path, main, local, r)) = loaded {
                    resume = r;
                    info!(path = %path.display(), main, local, "loaded snapshot");
                }
                let changes = ks.changes() + node_ks.changes();
                Some(Persist {
                    config,
                    dir,
                    last: Mutex::new((Instant::now(), changes)),
                    last_ok_unix_ms: AtomicU64::new(0),
                    last_error: Mutex::new(None),
                    saving: tokio::sync::Mutex::new(()),
                })
            }
            None => None,
        };
        let (health_tx, _) = watch::channel(Health::from_checks(vec![]));
        let node = Arc::new(Node {
            node_id: self.node_id,
            cluster_id: self.cluster_id.clone().unwrap_or_else(|| "default".into()),
            ks,
            node_ks,
            namespaces: parking_lot::RwLock::new(Vec::new()),
            #[cfg(feature = "raft")]
            raft: Mutex::new(None),
            has_raft: AtomicBool::new(false),
            read_consistency: self.read_consistency,
            events_tx: broadcast::channel(4096).0,
            event_seq: AtomicU64::new(0),
            #[cfg(feature = "raft")]
            no_leader_since: Mutex::new(None),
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
            mm_setup: Mutex::new(None),
            persist,
            #[cfg(feature = "raft")]
            member_status: Mutex::new(BTreeMap::new()),
        });

        let mut tasks = vec![
            tokio::spawn(expire_task(node.clone(), self.expire_interval)),
            tokio::spawn(health_task(node.clone())),
        ];
        #[cfg(feature = "raft")]
        let (with_raft, mm) = match self.raft {
            Some(setup) => {
                #[expect(clippy::large_futures, reason = "startup, once per node")]
                start_raft(&node, setup, self.mm, &mut tasks).await?;
                (true, None)
            }
            None => (false, self.mm),
        };
        #[cfg(not(feature = "raft"))]
        let (with_raft, mm) = (false, self.mm);
        if let Some(setup) = mm {
            let mut config = setup.config;
            // the name the peers know this cluster by, as with Raft
            if config.node == MmConfig::default().node {
                config.node = match self.cluster_id {
                    Some(cluster) => cluster,
                    None => setup.transport.name().to_string(),
                };
            }
            config.peers = setup.peers.iter().map(|p| p.name.clone()).collect();
            config.max_deleted = node.gc.max_deleted;
            config.deleted_timeout = node.gc.deleted_timeout;
            let mut engine = vkv_mm::Engine::new(config, node.ks.clone());
            // resume the peers' logs where the snapshot got to; what came later is sent again
            for (peer, run, next) in &resume {
                engine.restore_resume(peer, *run, *next);
            }
            let driver = Driver::start(engine, setup.transport, setup.listen, setup.peers).await?;
            let weak = Arc::downgrade(&node);
            driver.set_event_sink(Arc::new(move |payload| {
                if let Some(n) = weak.upgrade() {
                    n.publish_local(Scope::Global, payload);
                }
            }));
            *node.mm.lock() = Some(driver);
        } else if !with_raft {
            // marker GC without peers; with multi-master, the engine does it
            tasks.push(tokio::spawn(gc_task(node.clone())));
        }
        if node.persist.is_some() {
            tasks.push(tokio::spawn(save_task(Arc::downgrade(&node))));
        }
        #[cfg(feature = "raft")]
        if let Some(raft) = node.raft() {
            let weak = Arc::downgrade(&node);
            raft.set_status_source(Some(Arc::new(move || {
                weak.upgrade()
                    .and_then(|n| serde_json::to_vec(&n.status()).ok())
                    .unwrap_or_default()
            })));
        }
        if node.mm_setup.lock().is_some() || node.mm().is_some() {
            tasks.push(tokio::spawn(summary_task(Arc::downgrade(&node))));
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
            let _ = sink;
            let backend = Arc::new(crate::api::NodeBackend(Arc::downgrade(&node)));
            let server = vkv_resp::RespServer::with_backend(
                node.ks.clone(),
                Some(node.node_ks.clone()),
                config,
                backend,
            );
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
    drift_drops: AtomicU64,
    drift_dropped_at: Mutex<Option<Instant>>,
}

/// An in-process vkv node.
///
/// A key and its string value are stored in one allocation: the key is copied, a value below
/// [`vkv_core::block::EXTERNAL_MIN`] (4 KiB) too, a larger one is kept as the [`bytes::Bytes`]
/// given. Such a `Bytes` that is a slice of a larger buffer (a network read buffer, a decoded
/// message) keeps that whole buffer alive while the value lives: copy such slices before
/// writing them.
#[expect(
    clippy::struct_field_names,
    reason = "node_id and node_ks: this node's own, next to the cluster's"
)]
pub struct Node {
    node_id: String,
    cluster_id: String,
    pub(crate) ks: Arc<Keyspace>,
    pub(crate) node_ks: Arc<Keyspace>,
    pub(crate) namespaces: parking_lot::RwLock<Vec<(bytes::Bytes, Scope)>>,
    #[cfg(feature = "raft")]
    raft: Mutex<Option<Arc<RaftNode>>>,
    /// Whether `raft` is set, readable without the lock (the read path checks it).
    pub(crate) has_raft: AtomicBool,
    pub(crate) read_consistency: ReadConsistency,
    pub(crate) events_tx: broadcast::Sender<Event>,
    pub(crate) event_seq: AtomicU64,
    #[cfg(feature = "raft")]
    no_leader_since: Mutex<Option<Instant>>,
    started: Instant,
    gc: GcConfig,
    health_config: HealthConfig,
    health_tx: watch::Sender<Health>,
    transport: Option<Arc<dyn Transport>>,
    events: Events,
    tasks: Mutex<Vec<JoinHandle<()>>>,
    ready: AtomicBool,
    resp_addr: Mutex<Option<SocketAddr>>,
    http_addr: Mutex<Option<SocketAddr>>,
    mm: Mutex<Option<Arc<Driver>>>,
    mm_setup: Mutex<Option<MmSetup>>,
    persist: Option<Persist>,
    /// The last status each Raft member answered, shown while it is unreachable.
    #[cfg(feature = "raft")]
    member_status: Mutex<BTreeMap<NodeId, NodeStatus>>,
}

impl Node {
    /// Encodes a point-in-time snapshot of the data this node persists itself.
    fn snapshot_writer(&self) -> vkv_persist::Writer {
        // the multi-master positions first: the snapshot then holds at least what they cover
        let raft = self.has_raft.load(Ordering::Acquire);
        let resume = match self.mm() {
            Some(d) if !raft => d.with_engine(|e| e.resume_positions()),
            _ => vec![],
        };
        let main = (!raft).then(|| self.ks.snapshot());
        let local = self.node_ks.snapshot();
        let mut aux = vkv_persist::keyspace_aux(&self.ks);
        aux.insert(
            vkv_persist::aux::NODE_ID.into(),
            bytes::Bytes::from(self.node_id.clone()),
        );
        aux.insert(
            vkv_persist::aux::CLUSTER_ID.into(),
            bytes::Bytes::from(self.cluster_id.clone()),
        );
        if !resume.is_empty() {
            aux.insert(
                vkv_persist::aux::MM_RESUME.into(),
                vkv_persist::encode_resume(&resume),
            );
        }
        let mut w = vkv_persist::Writer::new(&aux);
        if let Some(main) = main {
            w.db(vkv_persist::DB_MAIN, &main);
        }
        w.db(vkv_persist::DB_NODE, &local);
        w
    }

    fn record_save(p: &Persist, result: &std::io::Result<std::path::PathBuf>) {
        match result {
            Ok(path) => {
                let now = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX));
                p.last_ok_unix_ms.store(now, Ordering::Relaxed);
                *p.last_error.lock() = None;
                info!(path = %path.display(), "saved snapshot");
            }
            Err(e) => {
                warn!(error = %e, "saving the snapshot failed");
                *p.last_error.lock() = Some(e.to_string());
            }
        }
    }

    /// Writes a snapshot now (Valkey `SAVE`, without blocking the runtime): the keyspace is
    /// cloned in O(shards) and encoded and written on a blocking thread. Returns its path.
    ///
    /// # Errors
    ///
    /// Without persistence configured, or when writing the snapshot fails (the error is also
    /// kept for [`Node::last_save`] and the health check).
    pub async fn save(&self) -> std::io::Result<std::path::PathBuf> {
        let Some(p) = &self.persist else {
            return Err(std::io::Error::other("persistence is not configured"));
        };
        let _one_at_a_time = p.saving.lock().await;
        *p.last.lock() = (Instant::now(), self.ks.changes() + self.node_ks.changes());
        let writer = self.snapshot_writer();
        let dir = p.dir.clone();
        let result = tokio::task::spawn_blocking(move || dir.save(&writer.finish()))
            .await
            .map_err(std::io::Error::other)
            .and_then(|r| r);
        Self::record_save(p, &result);
        result
    }

    /// Starts a save in the background (Valkey `BGSAVE`).
    pub fn bgsave(self: &Arc<Self>) {
        let node = self.clone();
        tokio::spawn(async move { node.save().await.ok() });
    }

    /// The last successful save (Unix ms) and the last error, if persistence is configured.
    pub fn last_save(&self) -> Option<(Option<u64>, Option<String>)> {
        self.persist.as_ref().map(|p| {
            let ok = p.last_ok_unix_ms.load(Ordering::Relaxed);
            ((ok > 0).then_some(ok), p.last_error.lock().clone())
        })
    }

    /// Saves on the calling thread, for shutdown.
    fn save_blocking(&self) {
        if let Some(p) = &self.persist {
            let result = p.dir.save(&self.snapshot_writer().finish());
            Self::record_save(p, &result);
        }
    }
    /// A builder with the defaults: standalone, no listeners, no persistence.
    pub fn builder() -> NodeBuilder {
        NodeBuilder::default()
    }

    /// The multi-master driver, if configured.
    pub fn mm(&self) -> Option<Arc<Driver>> {
        self.mm.lock().clone()
    }

    /// The Raft member, if configured (e.g. to register it with a custom transport).
    #[cfg(feature = "raft")]
    pub fn raft(&self) -> Option<Arc<RaftNode>> {
        self.raft.lock().clone()
    }

    /// The replicated keyspace (reads, diagnostics). Writes through it bypass Raft and
    /// multi-master: write through the node.
    pub fn keyspace(&self) -> &Arc<Keyspace> {
        &self.ks
    }

    /// The node-local keyspace (`Scope::Node`).
    pub fn node_keyspace(&self) -> &Arc<Keyspace> {
        &self.node_ks
    }

    /// This node's name ([`NodeBuilder::node_id`]).
    pub fn node_id(&self) -> &str {
        &self.node_id
    }

    /// Where RESP listens, if it does (the bound address, e.g. for port 0).
    pub fn resp_addr(&self) -> Option<SocketAddr> {
        *self.resp_addr.lock()
    }

    /// Where HTTP listens, if it does (the bound address, e.g. for port 0).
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
        #[cfg(feature = "raft")]
        let joined = self.raft().is_none_or(|r| r.effective_leader().is_some());
        #[cfg(not(feature = "raft"))]
        let joined = true;
        joined && self.ready.load(Ordering::Acquire) && self.health().status != Status::Unhealthy
    }

    fn recent(&self, at: &Mutex<Option<Instant>>) -> bool {
        at.lock()
            .is_some_and(|t| t.elapsed() < self.health_config.window)
    }

    /// Evaluates every check now.
    #[expect(
        clippy::cast_precision_loss,
        reason = "a memory ratio: f64 precision is plenty"
    )]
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

        if let Some(p) = &self.persist {
            let (since, base) = *p.last.lock();
            let pending = self.ks.changes() + self.node_ks.changes() > base;
            checks.push(match p.last_error.lock().as_deref() {
                Some(e) => Check::degraded("persist", format!("the last save failed: {e}")),
                None if pending && since.elapsed() > self.health_config.save_max_age => {
                    Check::degraded(
                        "persist",
                        format!(
                            "unsaved changes, last save {} s ago",
                            since.elapsed().as_secs()
                        ),
                    )
                }
                None => Check::ok("persist"),
            });
        }

        #[cfg(feature = "raft")]
        if let Some(raft) = self.raft() {
            let m = raft.metrics();
            let last = m.last_log_index.unwrap_or(0);
            let applied = m.last_applied.map_or(0, |l| l.index);
            checks.push(
                if last.saturating_sub(applied) > self.health_config.raft_lag_max {
                    Check::degraded(
                        "raft.apply",
                        format!(
                            "applied index {applied} is {} behind the log",
                            last - applied
                        ),
                    )
                } else {
                    Check::ok("raft.apply")
                },
            );
        }

        if self.mm().is_some() {
            checks.push(if self.recent(&self.events.drift_dropped_at) {
                Check::degraded(
                    "mm.clock",
                    "frames dropped because their clock was too far ahead",
                )
            } else {
                Check::ok("mm.clock")
            });
        }

        #[cfg(feature = "raft")]
        if let Some(raft) = self.raft() {
            let m = raft.metrics();
            let since = *self.no_leader_since.lock();
            checks.push(match raft.effective_leader() {
                None if since
                    .is_some_and(|t| t.elapsed() > self.health_config.raft_quorum_grace) =>
                {
                    Check::unhealthy(
                        "raft.quorum",
                        "no leader: writes and linearizable reads fail",
                    )
                }
                None => Check::degraded("raft.quorum", "electing a leader"),
                Some(_) => {
                    let last = m.last_log_index.unwrap_or(0);
                    let lagging: Vec<String> = m
                        .replication
                        .as_ref()
                        .map(|r| {
                            r.iter()
                                .filter(|(id, _)| **id != raft.id())
                                .filter_map(|(id, matched)| {
                                    let lag = last.saturating_sub(matched.map_or(0, |l| l.index));
                                    (matched.is_none() || lag > self.health_config.raft_lag_max)
                                        .then(|| format!("{id} ({lag} behind)"))
                                })
                                .collect()
                        })
                        .unwrap_or_default();
                    if lagging.is_empty() {
                        Check::ok("raft.quorum")
                    } else {
                        Check::degraded(
                            "raft.quorum",
                            format!("members behind or unreachable: {}", lagging.join(", ")),
                        )
                    }
                }
            });
        }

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
                } else if p.lag_us
                    > u64::try_from(self.health_config.mm_lag_max.as_micros()).unwrap_or(u64::MAX)
                {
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
        #[cfg(feature = "raft")]
        if let Some(raft) = self.raft() {
            let mut since = self.no_leader_since.lock();
            match (raft.effective_leader(), *since) {
                (None, None) => *since = Some(Instant::now()),
                (Some(_), Some(_)) => *since = None,
                _ => {}
            }
        }
        // record events that happened since the last evaluation
        let st = self.ks.stats();
        if st.evicted > self.events.evicted.swap(st.evicted, Ordering::Relaxed) {
            *self.events.evicted_at.lock() = Some(Instant::now());
        }
        if let Some(d) = self.mm() {
            let drops: u64 = d.status().peers.iter().map(|p| p.stats.dropped_drift).sum();
            if drops > self.events.drift_drops.swap(drops, Ordering::Relaxed) {
                *self.events.drift_dropped_at.lock() = Some(Instant::now());
            }
        }
        if let Some(t) = &self.transport {
            let fails: u64 = t.status().handshake_failures.iter().map(|(_, n)| n).sum();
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
                        if c.status == Status::Healthy {
                            info!(check = c.name, "vkv health check recovered");
                        } else {
                            warn!(
                                check = c.name,
                                status = c.status.as_str(),
                                detail = c.detail,
                                "vkv health check"
                            );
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
        let mm = self.mm().map(|d| (d.status(), d.listen_addr().to_string()));
        let transport = self.transport.as_ref().map(|t| t.status());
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
                mode: match (self.has_raft.load(Ordering::Acquire), mm.is_some()) {
                    (true, true) => "raft+mm",
                    (true, false) => "raft",
                    (false, true) => "mm",
                    (false, false) => "standalone",
                }
                .into(),
                version: env!("CARGO_PKG_VERSION").into(),
                uptime_secs: self.started.elapsed().as_secs(),
                public_key: transport.as_ref().and_then(|t| t.identity.clone()),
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
            transport: transport.map(|t| TransportStatus {
                kind: t.kind,
                sessions_opened: t.sessions_opened,
                rekeys: t.rekeys,
                ktls_sessions: t.ktls_sessions,
                handshake_failures: t.handshake_failures,
            }),
            mm: mm.map(|(m, listen)| crate::status::MmStatus {
                origin: m.origin.to_string(),
                seq: m.seq,
                log_start: m.log_start,
                log_end: m.log_end,
                log_bytes: m.log_bytes,
                watermark: m.watermark.map(|w| w.to_string()),
                snapshot_skipped: m.snapshot_skipped,
                listen,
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
                        summary: p
                            .remote_summary
                            .as_ref()
                            .and_then(|b| serde_json::from_slice(b).ok()),
                    })
                    .collect(),
            }),
            raft: self.raft_status(),
            resp: self.resp_addr().map(|a| RespStatus {
                addr: a.to_string(),
            }),
            persist: self.persist.as_ref().map(|p| crate::status::PersistStatus {
                dir: p.config.dir.display().to_string(),
                last_save_unix_ms: match p.last_ok_unix_ms.load(Ordering::Relaxed) {
                    0 => None,
                    t => Some(t),
                },
                changes_since_save: (self.ks.changes() + self.node_ks.changes())
                    .saturating_sub(p.last.lock().1),
                last_error: p.last_error.lock().clone(),
            }),
        }
    }

    #[cfg(feature = "raft")]
    fn raft_status(&self) -> Option<RaftStatus> {
        self.raft().map(|r| {
            let m = r.metrics();
            let last = m.last_log_index;
            let replication = m.replication.clone().unwrap_or_default();
            let membership = m.membership_config.membership().clone();
            let voters: std::collections::BTreeSet<NodeId> = membership.voter_ids().collect();
            RaftStatus {
                id: r.id(),
                role: format!("{:?}", m.state).to_lowercase(),
                term: m.current_term,
                leader: m.current_leader,
                last_log: last,
                applied: m.last_applied.map(|l| l.index),
                snapshot: m.snapshot.map(|l| l.index),
                purged: m.purged.map(|l| l.index),
                members: membership
                    .nodes()
                    .map(|(id, member)| {
                        let matched = replication.get(id).and_then(|m| m.map(|l| l.index));
                        RaftMemberStatus {
                            id: *id,
                            name: member.name.clone(),
                            addr: member.addr.clone(),
                            voter: voters.contains(id),
                            matched,
                            lag: if m.current_leader == Some(r.id()) {
                                matched.map(|i| last.unwrap_or(0).saturating_sub(i))
                            } else {
                                None
                            },
                        }
                    })
                    .collect(),
            }
        })
    }

    #[cfg(not(feature = "raft"))]
    fn raft_status(&self) -> Option<crate::status::RaftStatus> {
        None
    }

    /// The aggregated view: every Raft member's status (asked in parallel, with
    /// a timeout; unreachable members show their last known status) and every peer cluster's
    /// summary. Read-only, needs no quorum.
    pub async fn cluster_status(&self) -> ClusterStatus {
        #[cfg(feature = "raft")]
        let raft = self.raft();
        #[cfg(not(feature = "raft"))]
        let raft: Option<std::convert::Infallible> = None;
        let nodes = match raft {
            None => vec![MemberView {
                raft_id: None,
                name: self.node_id.clone(),
                reachable: true,
                error: None,
                status: Some(self.status()),
            }],
            #[cfg(not(feature = "raft"))]
            Some(never) => match never {},
            #[cfg(feature = "raft")]
            Some(raft) => {
                let members: Vec<(NodeId, Member)> = raft
                    .metrics()
                    .membership_config
                    .membership()
                    .nodes()
                    .map(|(id, m)| (*id, m.clone()))
                    .collect();
                let timeout = self.health_config.status_timeout;
                let asks = members.iter().map(|(id, _)| {
                    let raft = raft.clone();
                    let id = *id;
                    async move { (id, raft.member_status(id, timeout).await) }
                });
                let answers = futures_join_all(asks).await;
                let mut known = self.member_status.lock();
                members
                    .into_iter()
                    .zip(answers)
                    .map(|((id, m), (_, answer))| {
                        let parsed = answer.map_err(|e| e.to_string()).and_then(|b| {
                            serde_json::from_slice::<NodeStatus>(&b).map_err(|e| e.to_string())
                        });
                        match parsed {
                            Ok(st) => {
                                known.insert(id, st.clone());
                                MemberView {
                                    raft_id: Some(id),
                                    name: m.name,
                                    reachable: true,
                                    error: None,
                                    status: Some(st),
                                }
                            }
                            Err(e) => MemberView {
                                raft_id: Some(id),
                                name: m.name,
                                reachable: false,
                                error: Some(e),
                                status: known.get(&id).cloned(),
                            },
                        }
                    })
                    .collect()
            }
        };
        let peers = self.peer_views(&nodes);
        ClusterStatus {
            cluster_id: self.cluster_id.clone(),
            answered_by: self.node_id.clone(),
            nodes,
            peers,
        }
    }

    /// The peer clusters, from the MM node: this node, or (in `raft+mm`) the leader's status.
    fn peer_views(&self, nodes: &[MemberView]) -> Vec<PeerClusterView> {
        let mine = self.mm().map(|d| d.status());
        if let Some(st) = mine {
            return st
                .peers
                .iter()
                .map(|p| PeerClusterView {
                    name: p.name.clone(),
                    out: p.out.to_string(),
                    inl: p.inl.to_string(),
                    lag_frames: p.lag_frames,
                    lag_ms: p.lag_us / 1000,
                    summary: p
                        .remote_summary
                        .as_ref()
                        .and_then(|b| serde_json::from_slice(b).ok()),
                })
                .collect();
        }
        // another member runs multi-master: take its view
        nodes
            .iter()
            .filter_map(|m| m.status.as_ref())
            .filter_map(|s| s.mm.as_ref())
            .flat_map(|mm| {
                mm.peers.iter().map(|p| PeerClusterView {
                    name: p.name.clone(),
                    out: p.out.clone(),
                    inl: p.inl.clone(),
                    lag_frames: p.lag_frames,
                    lag_ms: p.lag_ms,
                    summary: p.summary.clone(),
                })
            })
            .collect()
    }

    /// What this cluster tells its peer clusters (sent over the MM links).
    fn summary(&self) -> ClusterSummary {
        #[cfg(feature = "raft")]
        let raft = self.raft();
        #[cfg(not(feature = "raft"))]
        let raft: Option<std::convert::Infallible> = None;
        let (members_up, members_total) = match raft {
            #[cfg(not(feature = "raft"))]
            Some(never) => match never {},
            #[cfg(feature = "raft")]
            Some(raft) => {
                let total = raft
                    .metrics()
                    .membership_config
                    .membership()
                    .nodes()
                    .count();
                let st = self.status();
                let up = st.raft.map_or(1, |r| {
                    r.members
                        .iter()
                        .filter(|m| {
                            m.id == r.id
                                || m.lag.is_some_and(|l| l <= self.health_config.raft_lag_max)
                        })
                        .count()
                });
                (up, total)
            }
            None => (1, 1),
        };
        let links = self
            .mm()
            .map(|d| {
                d.status()
                    .peers
                    .iter()
                    .map(|p| (p.name.clone(), p.out.to_string(), p.inl.to_string()))
                    .collect()
            })
            .unwrap_or_default();
        ClusterSummary {
            cluster_id: self.cluster_id.clone(),
            mm_node: self.node_id.clone(),
            members_up,
            members_total,
            health: self.health().status,
            links,
        }
    }

    /// Prometheus text format of [`Node::status`].
    pub fn prometheus(&self) -> String {
        crate::status::prometheus(&self.status())
    }

    /// Stops the background tasks and listeners; saves a snapshot first if configured.
    pub fn shutdown(&self) {
        for t in self.tasks.lock().drain(..) {
            t.abort();
        }
        if self
            .persist
            .as_ref()
            .is_some_and(|p| p.config.save_on_shutdown)
        {
            self.save_blocking();
        }
        let mm = self.mm.lock().take();
        if let Some(d) = mm {
            d.shutdown();
        }
        self.has_raft.store(false, Ordering::Release);
        #[cfg(feature = "raft")]
        let raft = self.raft.lock().take();
        #[cfg(feature = "raft")]
        if let Some(r) = raft {
            tokio::spawn(async move { r.shutdown().await });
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
        for ks in [&node.ks, &node.node_ks] {
            while ks.expire_cycle(1000) == 1000 {
                tokio::task::yield_now().await;
            }
        }
    }
}

/// Runs futures concurrently and collects their results in order.
#[cfg(feature = "raft")]
async fn futures_join_all<F>(fs: impl IntoIterator<Item = F>) -> Vec<F::Output>
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    let handles: Vec<_> = fs.into_iter().map(tokio::spawn).collect();
    let mut out = Vec::with_capacity(handles.len());
    for h in handles {
        out.push(h.await.expect("status task"));
    }
    out
}

/// Keeps the summary sent to peer clusters current (only changes are sent).
async fn summary_task(node: Weak<Node>) {
    let mut tick = tokio::time::interval(Duration::from_secs(1));
    loop {
        tick.tick().await;
        let Some(n) = node.upgrade() else { return };
        if let Some(d) = n.mm() {
            let summary = n.summary();
            if let Ok(json) = serde_json::to_vec(&summary) {
                d.with_engine(|e| e.set_summary(json.into()));
            }
        }
    }
}

/// Saves when a save rule matches.
async fn save_task(node: Weak<Node>) {
    let mut tick = tokio::time::interval(Duration::from_millis(500));
    loop {
        tick.tick().await;
        let Some(n) = node.upgrade() else { return };
        let Some(p) = &n.persist else { return };
        let (since, base) = *p.last.lock();
        let changes = (n.ks.changes() + n.node_ks.changes()).saturating_sub(base);
        let due = p
            .config
            .save
            .iter()
            .any(|r| changes >= r.changes.max(1) && since.elapsed() >= r.after);
        if due {
            n.save().await.ok();
        }
    }
}

/// Frees what a FLUSHDB replaced on the blocking pool, not on the flushing task; in place outside
/// a runtime.
fn drop_on_blocking_pool() -> DropOffTask {
    DropOffTask(Arc::new(|job| {
        match tokio::runtime::Handle::try_current() {
            Ok(rt) => drop(rt.spawn_blocking(job)),
            Err(_) => job(),
        }
    }))
}

async fn gc_task(node: Arc<Node>) {
    let mut tick = tokio::time::interval(node.gc.interval);
    loop {
        tick.tick().await;
        let params = GcParams {
            // no peers yet: nothing is acked by anyone else
            watermark: None,
            max_deleted: node.gc.max_deleted,
            timeout_us: u64::try_from(node.gc.deleted_timeout.as_micros()).unwrap_or(u64::MAX),
        };
        // in steps, so many markers do not hold up the worker's other tasks
        let mut run = node.ks.gc_start(params, node.ks.clock().now_us());
        while !run.step(&node.ks, STEP) {
            tokio::task::yield_now().await;
        }
        let st = run.stats();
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

/// Passes Raft events to the node's subscribers, filling gaps from the event ring.
/// raft+mm: runs the multi-master driver while this member leads (by quorum lease), with a
/// fresh run id per leadership.
#[cfg(feature = "raft")]
async fn mm_leader_task(node: Weak<Node>) {
    let mut tick = tokio::time::interval(Duration::from_millis(50));
    loop {
        tick.tick().await;
        let Some(n) = node.upgrade() else { return };
        let Some(raft) = n.raft() else { return };
        let leading = raft.is_leader();
        let running = n.mm.lock().is_some();
        if leading && !running {
            let Some(setup) = n.mm_setup.lock().clone() else {
                return;
            };
            let term = raft.metrics().current_term;
            let run = {
                use std::hash::{BuildHasher, BuildHasherDefault, DefaultHasher};
                let nanos = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map_or(0, |d| d.as_nanos());
                OriginId(BuildHasherDefault::<DefaultHasher>::default().hash_one((
                    &n.cluster_id,
                    term,
                    raft.id(),
                    nanos,
                )))
            };
            let mut config = setup.config.clone();
            config.node = n.cluster_id.clone();
            config.peers = setup.peers.iter().map(|p| p.name.clone()).collect();
            config.max_deleted = n.gc.max_deleted;
            config.deleted_timeout = n.gc.deleted_timeout;
            config.run = Some(run);
            config.deferred = true;
            let mut engine = vkv_mm::Engine::new(config, n.ks.clone());
            // resume the peers' logs where the previous leader got to (stored in Raft)
            for (peer, (run, next)) in raft.mm_resume() {
                engine.restore_resume(&peer, OriginId(run), next);
            }
            let applier = Arc::new(RaftApplier(Arc::downgrade(&raft)));
            match Driver::start_with(
                engine,
                setup.transport.clone(),
                &setup.listen,
                setup.peers.clone(),
                Some(applier),
            )
            .await
            {
                Ok(d) => {
                    info!(term, run = %run, "leading: multi-master started");
                    *n.mm.lock() = Some(d);
                }
                Err(e) => warn!(error = %e, "could not start multi-master on the leader"),
            }
        } else if !leading && running {
            let mm = n.mm.lock().take();
            if let Some(d) = mm {
                d.shutdown();
            }
            info!("no longer leading: multi-master stopped");
        }
    }
}

/// Starts this node's Raft member; with multi-master, the leader runs it.
#[cfg(feature = "raft")]
async fn start_raft(
    node: &Arc<Node>,
    setup: RaftSetup,
    mm: Option<MmSetup>,
    tasks: &mut Vec<JoinHandle<()>>,
) -> std::io::Result<()> {
    let mut config = RaftConfig {
        cluster: node.cluster_id.clone(),
        ..setup.config
    };
    if config.dir.is_none()
        && let Some(p) = &node.persist
    {
        config.dir = Some(p.config.dir.join("raft"));
        config.keep_snapshots = p.config.keep;
    }
    let transport: Arc<dyn vkv_raft::Transport> = match &setup.transport {
        RaftTransport::Net { transport, .. } => {
            vkv_raft::net::NetTransport::new(transport.clone(), config.timeout)
        }
        RaftTransport::Custom(t) => t.clone(),
    };
    #[expect(clippy::large_futures, reason = "startup, once per node")]
    let raft = RaftNode::start(setup.id, node.ks.clone(), transport, config)
        .await
        .map_err(|e| std::io::Error::other(e.to_string()))?;
    // only the members may talk Raft, not other peers of a shared endpoint (e.g. the
    // multi-master peers)
    raft.allow_peers(setup.members.values().map(|m| m.name.clone()));
    if let RaftTransport::Net { transport, listen } = &setup.transport {
        let listener = transport
            .listen(listen)
            .await
            .map_err(|e| std::io::Error::other(e.to_string()))?;
        info!(listen = %listener.local_addr(), "vkv Raft listening");
        tasks.push(vkv_raft::net::serve(
            listener,
            Arc::downgrade(&raft) as Weak<dyn Handler>,
        ));
    }
    if setup.initialize {
        raft.initialize(setup.members)
            .await
            .map_err(|e| std::io::Error::other(e.to_string()))?;
    }
    tasks.push(tokio::spawn(raft_events_task(
        Arc::downgrade(node),
        raft.subscribe(),
    )));
    // raft+mm: the leader runs multi-master; marker GC goes through Raft
    if let Some(setup) = mm {
        let weak = Arc::downgrade(node);
        raft.set_effects_hook(Some(Arc::new(
            move |effects, events, from: Option<&str>| {
                if let Some(n) = weak.upgrade()
                    && let Some(d) = n.mm()
                {
                    d.submit_from(effects, events, from);
                }
            },
        )));
        *node.mm_setup.lock() = Some(setup);
        node.has_raft.store(true, Ordering::Release);
        *node.raft.lock() = Some(raft);
        tasks.push(tokio::spawn(mm_leader_task(Arc::downgrade(node))));
    } else {
        node.has_raft.store(true, Ordering::Release);
        *node.raft.lock() = Some(raft);
        tasks.push(tokio::spawn(gc_task(node.clone())));
    }
    Ok(())
}

/// Applies other clusters' data through Raft, for the leader's deferred engine.
#[cfg(feature = "raft")]
struct RaftApplier(Weak<RaftNode>);

#[cfg(feature = "raft")]
impl vkv_mm::RemoteApplier for RaftApplier {
    fn apply(
        &self,
        from: String,
        effects: Vec<vkv_core::Effect>,
        events: Vec<bytes::Bytes>,
        resume: Option<(OriginId, u64)>,
    ) -> vkv_mm::BoxFuture<'_, Result<(), String>> {
        Box::pin(async move {
            let raft = self.0.upgrade().ok_or("raft stopped")?;
            raft.apply_remote(from, effects, events, resume.map(|(r, n)| (r.0, n)))
                .await
                .map_err(|e| e.to_string())
        })
    }

    fn gc(
        &self,
        boundary: Option<vkv_core::Hlc>,
        max_deleted: usize,
        timeout_us: u64,
        now_us: u64,
    ) -> vkv_mm::BoxFuture<'_, Result<vkv_core::GcStats, String>> {
        Box::pin(async move {
            let raft = self.0.upgrade().ok_or("raft stopped")?;
            raft.mm_gc(boundary, max_deleted, timeout_us, now_us)
                .await
                .map_err(|e| e.to_string())
        })
    }
}

#[cfg(feature = "raft")]
async fn raft_events_task(node: Weak<Node>, mut rx: broadcast::Receiver<vkv_raft::Event>) {
    let mut last = (0u64, 0u32);
    loop {
        let events = match rx.recv().await {
            Ok(e) => vec![e],
            Err(broadcast::error::RecvError::Lagged(_)) => {
                let Some(n) = node.upgrade() else { return };
                let Some(r) = n.raft() else { return };
                r.events_after(last.0.saturating_sub(1))
            }
            Err(broadcast::error::RecvError::Closed) => return,
        };
        let Some(n) = node.upgrade() else { return };
        for e in events {
            if (e.index, e.sub) <= last && last != (0, 0) {
                continue;
            }
            last = (e.index, e.sub);
            n.events_tx
                .send(Event {
                    index: e.index,
                    scope: if e.global {
                        Scope::Global
                    } else {
                        Scope::Cluster
                    },
                    payload: e.payload,
                })
                .ok();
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
