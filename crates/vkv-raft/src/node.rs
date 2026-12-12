//! A Raft member: writes (forwarded to the leader), linearizable reads, events, membership.

use crate::network::{BoxFuture, Handler, NetworkFactory, Rpc, RpcReply, Transport};
use crate::store::{Event, LogStore, SmShared, StateMachine};
use crate::types::{Cmd, Member, NodeId, Op, OpResult, Resp, Snapshot, TypeConfig};
use bytes::Bytes;
use openraft::Instant as _;
use openraft::async_runtime::WatchReceiver;
use openraft::errors::{ClientWriteError, InitializeError, RaftError};
use openraft::raft::ReadPolicy;
use openraft::{RaftMetrics, SnapshotPolicy};

/// The openraft instance of a member.
pub(crate) type Raft = openraft::Raft<TypeConfig, StateMachine>;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::broadcast;
use tokio::time::Instant;
use tracing::debug;
use vkv_core::{Keyspace, OriginId, Stamp};

#[derive(Debug, Clone)]
pub struct RaftConfig {
    /// The cluster's name. Its hash is the origin of every write.
    pub cluster: String,
    pub heartbeat: Duration,
    pub election_min: Duration,
    pub election_max: Duration,
    /// Consider a snapshot after this many log entries.
    pub snapshot_logs: u64,
    /// With `dir`: a snapshot file is only written once the log written since the last one
    /// reaches this fraction of that snapshot's size, so large keyspaces are not written out
    /// every `snapshot_logs` entries. The log is kept (in memory and in the WAL) until then.
    /// 0: every `snapshot_logs` entries.
    pub snapshot_log_ratio: f64,
    /// Log entries kept after a snapshot, for lagging followers.
    pub keep_logs: u64,
    /// A write or read fails with [`Error::NoQuorum`] / [`Error::Timeout`] after this long
    /// (strict inside the cluster). It covers the whole call: finding the leader (through an
    /// election), forwarding and, for a lagging member, catching up. Default 5 s.
    pub timeout: Duration,
    /// With a directory, the vote and log go to a WAL there and snapshots are VKVRDB files
    /// there, so a restart loses nothing committed. Without, all is in memory.
    pub dir: Option<std::path::PathBuf>,
    /// Snapshot files kept in `dir`.
    pub keep_snapshots: usize,
    /// When appended entries reach the disk (with `dir`). The default syncs every append.
    pub wal_sync: crate::wal::WalSync,
    /// Size at which a WAL segment is closed and a new one started (with `dir`). A purge
    /// deletes whole segments, so the WAL holds the kept log plus up to one segment.
    pub wal_segment_bytes: u64,
    /// Write WAL segments into files filled with zeros beforehand (with `dir`), so an fsync
    /// syncs only data and not the file system's metadata as well: on ext4 about 2.5 ms
    /// instead of 8. It costs writing the WAL twice (the zeros ahead, off the path of any
    /// write) and a full segment of disk space from the start. `None` (the default): with
    /// `WalSync::Always`, where every write waits for an fsync, and not with
    /// `WalSync::Interval`, where nothing does and the extra writes only cost throughput.
    pub wal_preallocate: Option<bool>,
    /// Where committed writes to different shards are applied in parallel. Off, they are
    /// applied one by one, which limits write throughput to what one core can apply.
    pub apply_parallelism: crate::ApplyParallelism,
}

impl Default for RaftConfig {
    fn default() -> Self {
        Self {
            cluster: "default".into(),
            heartbeat: Duration::from_millis(100),
            election_min: Duration::from_millis(300),
            election_max: Duration::from_millis(600),
            snapshot_logs: 10_000,
            snapshot_log_ratio: 1.0,
            keep_logs: 1_000,
            timeout: Duration::from_secs(5),
            dir: None,
            keep_snapshots: 2,
            wal_sync: crate::wal::WalSync::Always,
            wal_segment_bytes: crate::wal::DEFAULT_SEGMENT_BYTES,
            wal_preallocate: None,
            apply_parallelism: crate::ApplyParallelism::default(),
        }
    }
}

pub use vkv_core::ReadConsistency;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Error {
    /// No leader, or the leader could not reach a quorum, within the timeout.
    NoQuorum,
    /// The request was sent but no answer came in time: it may or may not have been applied.
    Timeout,
    Fatal(String),
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Error::NoQuorum => f.write_str("no Raft quorum"),
            Error::Timeout => f.write_str("Raft request timed out (outcome unknown)"),
            Error::Fatal(e) => write!(f, "Raft error: {e}"),
        }
    }
}

impl std::error::Error for Error {}

/// FNV-1a: a stable 64-bit origin id for a cluster name.
pub fn cluster_origin(cluster: &str) -> OriginId {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for b in cluster.bytes() {
        h ^= u64::from(b);
        h = h.wrapping_mul(0x0100_0000_01b3);
    }
    OriginId(h)
}

/// One member of a Raft cluster over a vkv keyspace.
pub struct RaftNode {
    id: NodeId,
    raft: Raft,
    shared: Arc<SmShared>,
    transport: Arc<dyn Transport>,
    origin: OriginId,
    config: RaftConfig,
    status_source: parking_lot::Mutex<Option<StatusSource>>,
    /// Transport peers allowed besides the current members, see [`RaftNode::allow_peers`].
    allowed: parking_lot::RwLock<BTreeSet<String>>,
}

/// Produces this member's status for [`Rpc::Status`] (e.g. JSON from `vkv`).
pub type StatusSource = Arc<dyn Fn() -> Vec<u8> + Send + Sync>;

impl RaftNode {
    /// Starts the member. `ks` should keep deletion markers only if the cluster also replicates
    /// to other clusters.
    pub async fn start(
        id: NodeId,
        ks: Arc<Keyspace>,
        transport: Arc<dyn Transport>,
        config: RaftConfig,
    ) -> Result<Arc<Self>, Error> {
        let raft_config = openraft::Config {
            cluster_name: config.cluster.clone(),
            heartbeat_interval: u64::try_from(config.heartbeat.as_millis()).unwrap_or(u64::MAX),
            election_timeout_min: u64::try_from(config.election_min.as_millis())
                .unwrap_or(u64::MAX),
            election_timeout_max: u64::try_from(config.election_max.as_millis())
                .unwrap_or(u64::MAX),
            snapshot_policy: SnapshotPolicy::LogsSinceLast(config.snapshot_logs),
            max_in_snapshot_log_to_keep: config.keep_logs,
            purge_batch_size: 1,
            ..Default::default()
        }
        .validate()
        .map_err(|e| Error::Fatal(e.to_string()))?;
        let (log_store, dir) = match &config.dir {
            Some(d) => (
                {
                    // reads the whole WAL: off the runtime
                    let (d, sync, bytes, pre) = (
                        d.clone(),
                        config.wal_sync,
                        config.wal_segment_bytes,
                        config.wal_preallocate,
                    );
                    tokio::task::spawn_blocking(move || LogStore::open(&d, sync, bytes, pre))
                        .await
                        .map_err(|e| Error::Fatal(format!("WAL: {e}")))?
                        .map_err(|e| Error::Fatal(format!("WAL: {e}")))?
                },
                Some(
                    vkv_persist::SnapshotDir::new(d, "raft", config.keep_snapshots)
                        .map_err(|e| Error::Fatal(e.to_string()))?,
                ),
            ),
            None => (LogStore::default(), None),
        };
        let shared = SmShared::with_dir(ks, dir);
        if let Some(bytes) = log_store.appended_bytes() {
            shared.set_snapshot_policy(bytes, config.snapshot_log_ratio);
        }
        shared
            .set_apply_parallelism(config.apply_parallelism)
            .map_err(|e| Error::Fatal(format!("apply threads: {e}")))?;
        // decoding and loading the whole keyspace: not on a runtime worker
        let loaded = {
            let shared = shared.clone();
            tokio::task::spawn_blocking(move || shared.load())
                .await
                .map_err(|e| Error::Fatal(format!("snapshot: {e}")))?
                .map_err(|e| Error::Fatal(format!("snapshot: {e}")))?
        };
        // The log was purged up to a snapshot that is gone (e.g. the newest file was corrupt
        // and an older one was loaded): the entries in between are lost here. Start empty and
        // receive a snapshot from the leader; the vote stays.
        if let Some(purged) = log_store.last_purged()
            && loaded.is_none_or(|l| l.index < purged.index)
        {
            tracing::warn!(
                ?purged,
                ?loaded,
                "snapshot older than the purged log: rejoining empty"
            );
            shared.reset();
            log_store
                .reset_log()
                .map_err(|e| Error::Fatal(format!("WAL: {e}")))?;
        }
        let raft = Raft::new(
            id,
            Arc::new(raft_config),
            NetworkFactory {
                transport: transport.clone(),
            },
            log_store,
            StateMachine {
                shared: shared.clone(),
            },
        )
        .await
        .map_err(|e| Error::Fatal(e.to_string()))?;
        Ok(Arc::new(Self {
            id,
            raft,
            shared,
            transport,
            origin: cluster_origin(&config.cluster),
            config,
            status_source: parking_lot::Mutex::new(None),
            allowed: parking_lot::RwLock::new(BTreeSet::new()),
        }))
    }

    /// Bootstraps a new cluster with these voters. Call on one member, once; calling it again
    /// or on an initialized member does nothing.
    pub async fn initialize(&self, members: BTreeMap<NodeId, Member>) -> Result<(), Error> {
        self.allow_peers(members.values().map(|m| m.name.clone()));
        match self.raft.initialize(members).await {
            // already initialized: nothing to do
            Ok(()) | Err(RaftError::APIError(InitializeError::NotAllowed(_))) => Ok(()),
            Err(e) => Err(Error::Fatal(e.to_string())),
        }
    }

    /// Allows requests from these transport peers (by name) besides the current members, e.g.
    /// the configured members before this one has received the membership. Requests from other
    /// peers are rejected, see [`Handler::accepts`]. As long as neither this list nor the
    /// membership names anyone, every peer is accepted.
    pub fn allow_peers(&self, names: impl IntoIterator<Item = String>) {
        self.allowed.write().extend(names);
    }

    pub fn id(&self) -> NodeId {
        self.id
    }

    /// Sets what this member answers to status requests from other members.
    pub fn set_status_source(&self, source: Option<StatusSource>) {
        *self.status_source.lock() = source;
    }

    /// Asks member `id` for its status, within `timeout`.
    pub async fn member_status(&self, id: NodeId, timeout: Duration) -> Result<Vec<u8>, Error> {
        if id == self.id {
            let source = self.status_source.lock().clone();
            return source
                .map(|s| s())
                .ok_or_else(|| Error::Fatal("no status source".into()));
        }
        let member = self
            .member(id)
            .ok_or_else(|| Error::Fatal(format!("unknown member {id}")))?;
        match tokio::time::timeout(timeout, self.transport.call(id, &member, Rpc::Status)).await {
            Ok(Ok(RpcReply::Status(Ok(b)))) => Ok(b),
            Ok(Ok(RpcReply::Status(Err(e)))) => Err(Error::Fatal(e)),
            Ok(Ok(_)) => Err(Error::Fatal("unexpected reply".into())),
            Ok(Err(e)) => Err(Error::Fatal(e.to_string())),
            Err(_) => Err(Error::Timeout),
        }
    }

    pub fn keyspace(&self) -> &Arc<Keyspace> {
        &self.shared.ks
    }

    pub fn raft(&self) -> &Raft {
        &self.raft
    }

    /// The origin every write of this cluster carries (for multi-master).
    pub fn origin(&self) -> OriginId {
        self.origin
    }

    pub fn metrics(&self) -> RaftMetrics<TypeConfig> {
        self.raft.metrics().borrow_watched().clone()
    }

    pub fn leader(&self) -> Option<NodeId> {
        self.raft.metrics().borrow_watched().current_leader
    }

    /// This member is the leader.
    ///
    /// Also requires that a quorum acked this leader within `election_min`: an isolated leader
    /// stops being leader before the others can have elected a new one, so two members never
    /// both act as leader. A single voter always leads.
    pub fn is_leader(&self) -> bool {
        if self.leader() != Some(self.id) {
            return false;
        }
        let m = self.metrics();
        if m.membership_config.membership().voter_ids().count() <= 1 {
            return true;
        }
        m.last_quorum_acked
            .is_some_and(|at| at.elapsed() < self.config.election_min)
    }

    /// The leader as far as this member can tell: `None` while there is none, and also on a
    /// leader that lost its quorum lease.
    pub fn effective_leader(&self) -> Option<NodeId> {
        match self.leader() {
            Some(l) if l == self.id && !self.is_leader() => None,
            l => l,
        }
    }

    fn member(&self, id: NodeId) -> Option<Member> {
        self.raft
            .metrics()
            .borrow_watched()
            .membership_config
            .membership()
            .get_node(&id)
            .cloned()
    }

    /// Proposes `cmd` on this member, which must be the leader.
    async fn propose_local(&self, cmd: Cmd, deadline: Instant) -> Result<Option<Resp>, Error> {
        // boxed: openraft's future is ~1.7 KB and would otherwise be inlined into every
        // caller's future up to `Node::set`; one allocation next to those of the proposal
        let write = Box::pin(self.raft.client_write(cmd));
        match tokio::time::timeout_at(deadline, write).await {
            Ok(Ok(r)) => Ok(Some(r.data)),
            // lost leadership: retry with the new leader
            Ok(Err(RaftError::APIError(ClientWriteError::ForwardToLeader(_)))) => Ok(None),
            Ok(Err(e)) => Err(Error::Fatal(e.to_string())),
            Err(_) => Err(Error::Timeout),
        }
    }

    /// Proposes a new write or event on this member, the leader. A write's stamp counts as in
    /// flight until the entry is applied ([`RaftNode::stamp`]).
    async fn propose_new(&self, what: Submit, deadline: Instant) -> Result<Option<Resp>, Error> {
        let term = self.raft.metrics().borrow_watched().current_term;
        let (cmd, in_flight) = match what {
            Submit::Ops(ops) => {
                let (stamp, now_ms) = self.stamp(term);
                (Cmd::Ops { stamp, now_ms, ops }, Some(stamp.hlc))
            }
            Submit::Event(payload, global) => (Cmd::Event { payload, global }, None),
        };
        let r = self.propose_local(cmd, deadline).await;
        // Applied: released by the apply. Rejected (another leader) or failed: never applied,
        // released here. Timed out: it may still be applied, so it stays until then, or until
        // an entry of a later term is applied.
        if let Some(h) = in_flight
            && matches!(r, Ok(None) | Err(Error::Fatal(_)))
        {
            self.shared.ks.landed(term, &mut [h]);
        }
        r
    }

    /// A stamp for a proposal in `term`. It counts as in flight until the entry is applied
    /// (multi-master does not advertise a floor above it meanwhile), or the proposal is
    /// rejected.
    fn stamp(&self, term: u64) -> (Stamp, u64) {
        let ks = &self.shared.ks;
        (
            Stamp::new(ks.tick_in_flight(term), self.origin, 0),
            ks.clock().now_ms(),
        )
    }

    /// Runs operations through Raft: strict, fails without quorum.
    pub async fn write(&self, ops: Vec<Op>) -> Result<Vec<OpResult>, Error> {
        match self.submit(Submit::Ops(ops)).await? {
            Resp::Ops(r) => Ok(r),
            other => Err(Error::Fatal(format!("unexpected response {other:?}"))),
        }
    }

    /// Publishes an event to every member's subscribers, in log order. Returns its
    /// index.
    pub async fn publish(&self, payload: Bytes) -> Result<u64, Error> {
        self.publish_scoped(payload, false).await
    }

    /// Like [`RaftNode::publish`]; a `global` event also goes to the other clusters (through
    /// the state machine hook, multi-master).
    pub async fn publish_scoped(&self, payload: Bytes, global: bool) -> Result<u64, Error> {
        match self.submit(Submit::Event(payload, global)).await? {
            Resp::Event(i) => Ok(i),
            other => Err(Error::Fatal(format!("unexpected response {other:?}"))),
        }
    }

    async fn submit(&self, what: Submit) -> Result<Resp, Error> {
        let deadline = Instant::now() + self.config.timeout;
        loop {
            match self.leader() {
                Some(l) if l == self.id => {
                    if let Some(r) = self.propose_new(what.clone(), deadline).await? {
                        return Ok(r);
                    }
                }
                // right after an election a follower may know the leader's id from its vote
                // before the membership entry arrives: retry until the deadline
                Some(l) if self.member(l).is_none() => {}
                Some(l) => {
                    let member = self.member(l).expect("checked");
                    let rpc = match &what {
                        Submit::Ops(ops) => Rpc::Write(ops.clone()),
                        Submit::Event(p, global) => Rpc::Publish(p.to_vec(), *global),
                    };
                    match tokio::time::timeout_at(deadline, self.transport.call(l, &member, rpc))
                        .await
                    {
                        Ok(Ok(RpcReply::Write(Ok(r)))) => return Ok(r),
                        // the leader changed under us: try again
                        Ok(Ok(RpcReply::Write(Err(e)))) if e == NOT_LEADER => {}
                        Ok(Ok(RpcReply::Write(Err(e)))) if e == NO_QUORUM => {
                            return Err(Error::NoQuorum);
                        }
                        Ok(Ok(RpcReply::Write(Err(e)))) if e == TIMEOUT => {
                            return Err(Error::Timeout);
                        }
                        Ok(Ok(other)) => {
                            return Err(Error::Fatal(format!("unexpected reply {other:?}")));
                        }
                        // unreachable leader: no quorum from here, unless a new one comes up
                        Ok(Err(e)) => debug!(leader = l, error = %e, "forwarding failed"),
                        Err(_) => return Err(Error::Timeout),
                    }
                }
                None => {}
            }
            if Instant::now() >= deadline {
                return Err(Error::NoQuorum);
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    /// Waits until this member has applied every write that completed before the call
    /// (read index).
    pub async fn read_barrier(&self) -> Result<(), Error> {
        let deadline = Instant::now() + self.config.timeout;
        loop {
            match self.leader() {
                Some(l) if l == self.id => {
                    // a new leader rejects reads until it has confirmed a quorum (openraft
                    // 0.10: lease expired / not enough quorum): retry until the deadline
                    // boxed: ~2.4 KB, see `propose_local`
                    match tokio::time::timeout_at(
                        deadline,
                        Box::pin(self.raft.ensure_linearizable(ReadPolicy::ReadIndex)),
                    )
                    .await
                    {
                        Ok(Ok(_)) => return Ok(()),
                        Ok(Err(_)) => {}
                        Err(_) => return Err(Error::NoQuorum),
                    }
                }
                Some(l) if self.member(l).is_none() => {}
                Some(l) => {
                    let member = self.member(l).expect("checked");
                    match tokio::time::timeout_at(
                        deadline,
                        self.transport.call(l, &member, Rpc::ReadIndex),
                    )
                    .await
                    {
                        Ok(Ok(RpcReply::ReadIndex(Ok(index)))) => {
                            let left = deadline.saturating_duration_since(Instant::now());
                            // boxed: ~1 KB, see `propose_local`
                            let wait = self.raft.wait(Some(left));
                            return Box::pin(
                                wait.applied_index_at_least(Some(index), "read index"),
                            )
                            .await
                            .map(|_| ())
                            .map_err(|_| Error::NoQuorum);
                        }
                        Ok(Ok(_) | Err(_)) => {}
                        Err(_) => return Err(Error::NoQuorum),
                    }
                }
                None => {}
            }
            if Instant::now() >= deadline {
                return Err(Error::NoQuorum);
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    pub async fn get(
        &self,
        key: &[u8],
        consistency: ReadConsistency,
    ) -> Result<Option<vkv_core::Val>, Error> {
        if consistency == ReadConsistency::Linearizable {
            self.read_barrier().await?;
        }
        Ok(self.shared.ks.get(key))
    }

    /// Events from now on. With [`RaftNode::events_after`], a subscriber can catch up first.
    pub fn subscribe(&self) -> broadcast::Receiver<Event> {
        self.shared.events.subscribe()
    }

    /// Events after `index` still in the ring.
    pub fn events_after(&self, index: u64) -> Vec<Event> {
        self.shared.events_after(index)
    }

    /// Where this cluster is in each peer cluster's multi-master log (from the Raft state).
    pub fn mm_resume(&self) -> BTreeMap<String, (u64, u64)> {
        self.shared.mm_resume()
    }

    /// Installs the hook for what applied entries change (multi-master on the leader).
    pub fn set_effects_hook(&self, hook: Option<crate::store::EffectsHook>) {
        self.shared.set_hook(hook);
    }

    /// Proposes `cmd` on this member only if it is the leader (no forwarding): for the
    /// multi-master engine, which runs on the leader.
    async fn propose_on_leader(&self, cmd: Cmd) -> Result<Resp, Error> {
        if !self.is_leader() {
            return Err(Error::NoQuorum);
        }
        let deadline = Instant::now() + self.config.timeout;
        self.propose_local(cmd, deadline)
            .await?
            .ok_or(Error::NoQuorum)
    }

    /// Applies another cluster's effects and events through Raft; returns once
    /// committed, so the frame can be acked.
    pub async fn apply_remote(
        &self,
        from: String,
        effects: Vec<vkv_core::Effect>,
        events: Vec<Bytes>,
        resume: Option<(u64, u64)>,
    ) -> Result<(), Error> {
        self.propose_on_leader(Cmd::Remote {
            from,
            effects,
            events,
            resume,
        })
        .await
        .map(|_| ())
    }

    /// Multi-master marker GC on every member.
    pub async fn mm_gc(
        &self,
        boundary: Option<vkv_core::Hlc>,
        max_deleted: usize,
        timeout_us: u64,
        now_us: u64,
    ) -> Result<vkv_core::GcStats, Error> {
        match self
            .propose_on_leader(Cmd::Gc {
                boundary,
                max_deleted: max_deleted as u64,
                timeout_us,
                now_us,
            })
            .await?
        {
            Resp::Gc(st) => Ok(st),
            other => Err(Error::Fatal(format!("unexpected response {other:?}"))),
        }
    }

    pub async fn add_learner(&self, id: NodeId, member: Member) -> Result<(), Error> {
        self.allow_peers([member.name.clone()]);
        self.raft
            .add_learner(id, member, true)
            .await
            .map(|_| ())
            .map_err(|e| Error::Fatal(e.to_string()))
    }

    /// Sets the voters (they must be members, e.g. added as learners first).
    pub async fn change_membership(&self, voters: BTreeSet<NodeId>) -> Result<(), Error> {
        self.raft
            .change_membership(voters, false)
            .await
            .map(|_| ())
            .map_err(|e| Error::Fatal(e.to_string()))
    }

    pub async fn shutdown(&self) {
        self.raft.shutdown().await.ok();
    }
}

#[derive(Clone)]
enum Submit {
    Ops(Vec<Op>),
    Event(Bytes, bool),
}

const NOT_LEADER: &str = "not leader";
const NO_QUORUM: &str = "no quorum";
const TIMEOUT: &str = "timeout";

impl Handler for RaftNode {
    fn accepts(&self, peer: &str) -> bool {
        let allowed = self.allowed.read();
        if allowed.contains(peer) {
            return true;
        }
        let metrics = self.metrics();
        let mut names = metrics
            .membership_config
            .membership()
            .nodes()
            .map(|(_, m)| m.name.as_str())
            .peekable();
        if allowed.is_empty() && names.peek().is_none() {
            return true;
        }
        names.any(|n| n == peer)
    }

    fn handle(self: Arc<Self>, rpc: Rpc) -> BoxFuture<'static, RpcReply> {
        Box::pin(async move {
            match rpc {
                Rpc::Append(req) => {
                    RpcReply::Append(self.raft.append_entries(req).await.map(Into::into))
                }
                Rpc::Snapshot { vote, meta, data } => {
                    let snapshot = Snapshot {
                        meta,
                        snapshot: std::io::Cursor::new(data),
                    };
                    RpcReply::Snapshot(
                        self.raft
                            .install_full_snapshot(vote, snapshot)
                            .await
                            .map_err(|e| e.to_string()),
                    )
                }
                Rpc::Vote(req) => RpcReply::Vote(self.raft.vote(req).await),
                Rpc::Write(ops) => RpcReply::Write(self.forwarded(Submit::Ops(ops)).await),
                Rpc::Publish(p, global) => {
                    RpcReply::Write(self.forwarded(Submit::Event(p.into(), global)).await)
                }
                Rpc::Status => {
                    let source = self.status_source.lock().clone();
                    RpcReply::Status(source.map(|s| s()).ok_or_else(|| "no status source".into()))
                }
                Rpc::ReadIndex => RpcReply::ReadIndex(
                    match self.raft.ensure_linearizable(ReadPolicy::ReadIndex).await {
                        Ok(read) => Ok(read.index()),
                        Err(e) => Err(e.to_string()),
                    },
                ),
            }
        })
    }
}

impl RaftNode {
    /// A write forwarded by a follower: only the leader takes it.
    async fn forwarded(&self, what: Submit) -> Result<Resp, String> {
        if !self.is_leader() {
            return Err(NOT_LEADER.into());
        }
        let deadline = Instant::now() + self.config.timeout;
        match self.propose_new(what, deadline).await {
            Ok(Some(r)) => Ok(r),
            Ok(None) => Err(NOT_LEADER.into()),
            Err(Error::Timeout) => Err(TIMEOUT.into()),
            Err(Error::NoQuorum) => Err(NO_QUORUM.into()),
            Err(Error::Fatal(e)) => Err(e),
        }
    }
}
