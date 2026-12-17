//! The Raft log store (in memory, or with a WAL on disk) and the state machine over a vkv
//! keyspace, with VKVRDB snapshots.

use crate::apply::{ApplyParallelism, ApplyPool};
use crate::types::{
    Cmd, Entry, EntryPayload, LogId, Op, OpResult, Resp, Snapshot, SnapshotMeta, StoredMembership,
    TypeConfig, Vote,
};
use bytes::Bytes;
use futures_util::StreamExt;
use openraft::OptionalSend;
use openraft::storage::{
    EntryResponder, IOFlushed, LogState, RaftLogReader, RaftLogStorage, RaftSnapshotBuilder,
    RaftStateMachine,
};
use parking_lot::Mutex;
use std::collections::{BTreeMap, VecDeque};
use std::fmt::Debug;
use std::io;
use std::io::Cursor;
use std::ops::RangeBounds;
use std::sync::{Arc, OnceLock};
use tokio::sync::broadcast;
use vkv_core::codec::{self, Dec};
use vkv_core::{DelPrefixRun, Keyspace, OriginId, STEP, Stamp};
use vkv_persist::{DB_MAIN, RdbEvent, SnapshotDir};

/// Events kept for subscribers that lag or rejoin (part of the snapshot).
pub const EVENTS_MAXLEN: usize = 10_000;

// --- log store ------------------------------------------------------------------------------

#[derive(Debug, Default)]
struct LogInner {
    last_purged: Option<LogId>,
    log: BTreeMap<u64, Entry>,
    committed: Option<LogId>,
    vote: Option<Vote>,
}

/// The Raft log and vote. In memory only, restarting means rejoining and receiving a snapshot
/// from the leader; with a WAL ([`LogStore::open`]), nothing that was acknowledged is lost.
#[derive(Debug, Clone, Default)]
pub struct LogStore {
    inner: Arc<Mutex<LogInner>>,
    wal: Option<Arc<Mutex<crate::wal::Wal>>>,
}

impl LogStore {
    /// With a WAL: counts the bytes of log entries written to it, for the snapshot policy.
    pub fn appended_bytes(&self) -> Option<Arc<std::sync::atomic::AtomicU64>> {
        self.wal.as_ref().map(|w| w.lock().appended())
    }

    pub fn last_purged(&self) -> Option<LogId> {
        self.inner.lock().last_purged
    }

    /// Drops the whole log but keeps the vote (a member must never vote twice in a term): the
    /// member then catches up from the leader's snapshot.
    pub fn reset_log(&self) -> io::Result<()> {
        let mut inner = self.inner.lock();
        inner.log.clear();
        inner.last_purged = None;
        inner.committed = None;
        if let Some(w) = &self.wal {
            // not waited for: a reset lost in a crash is detected again and redone
            w.lock().reset(&inner.vote)?;
        }
        Ok(())
    }

    /// A log store backed by the WAL segments in `dir`, with the state they held.
    /// Blocking (it reads the whole WAL): run it off the runtime.
    /// `preallocate`: see [`crate::RaftConfig::wal_preallocate`].
    pub fn open(
        dir: &std::path::Path,
        sync: crate::wal::WalSync,
        segment_bytes: u64,
        preallocate: Option<bool>,
    ) -> io::Result<Self> {
        let (wal, rec) = crate::wal::Wal::open_with(dir, sync, segment_bytes, preallocate)?;
        Ok(Self {
            inner: Arc::new(Mutex::new(LogInner {
                last_purged: rec.last_purged,
                log: rec.log,
                committed: rec.committed,
                vote: rec.vote,
            })),
            wal: Some(Arc::new(Mutex::new(wal))),
        })
    }

    /// Waits until what was written to the WAL so far is on disk.
    async fn wal_synced(&self) -> io::Result<()> {
        let Some(w) = &self.wal else { return Ok(()) };
        let synced = w.lock().synced();
        synced
            .await
            .unwrap_or_else(|_| Err(io::Error::other("WAL sync thread stopped")))
    }

    fn insert(&self, entries: Vec<Entry>) {
        let mut inner = self.inner.lock();
        for e in entries {
            inner.log.insert(e.log_id.index, e);
        }
    }
}

impl RaftLogReader<TypeConfig> for LogStore {
    async fn try_get_log_entries<RB: RangeBounds<u64> + Clone + Debug + OptionalSend>(
        &mut self,
        range: RB,
    ) -> Result<Vec<Entry>, io::Error> {
        // decoded entries: their values share memory with the keyspace's (`Bytes`), which an
        // encoded log could not
        Ok(self
            .inner
            .lock()
            .log
            .range(range)
            .map(|(_, e)| e.clone())
            .collect())
    }

    async fn read_vote(&mut self) -> Result<Option<Vote>, io::Error> {
        Ok(self.inner.lock().vote)
    }
}

impl RaftLogStorage<TypeConfig> for LogStore {
    type LogReader = Self;

    async fn get_log_state(&mut self) -> Result<LogState<TypeConfig>, io::Error> {
        let inner = self.inner.lock();
        let last = inner
            .log
            .iter()
            .next_back()
            .map(|(_, e)| e.log_id)
            .or(inner.last_purged);
        Ok(LogState {
            last_purged_log_id: inner.last_purged,
            last_log_id: last,
        })
    }

    async fn get_log_reader(&mut self) -> Self::LogReader {
        self.clone()
    }

    async fn save_vote(&mut self, vote: &Vote) -> Result<(), io::Error> {
        if let Some(w) = &self.wal {
            w.lock().save_vote(vote)?;
            self.wal_synced().await?;
        }
        self.inner.lock().vote = Some(*vote);
        Ok(())
    }

    async fn save_committed(&mut self, committed: Option<LogId>) -> Result<(), io::Error> {
        if let Some(w) = &self.wal {
            w.lock().save_committed(&committed)?;
        }
        self.inner.lock().committed = committed;
        Ok(())
    }

    async fn read_committed(&mut self) -> Result<Option<LogId>, io::Error> {
        Ok(self.inner.lock().committed)
    }

    async fn append<I>(
        &mut self,
        entries: I,
        callback: IOFlushed<TypeConfig>,
    ) -> Result<(), io::Error>
    where
        I: IntoIterator<Item = Entry> + OptionalSend,
        I::IntoIter: OptionalSend,
    {
        // Written here, synced by the WAL's thread: the callback tells openraft when the
        // entries are durable, and the core goes on meanwhile. Readable at once.
        let entries: Vec<_> = entries.into_iter().collect();
        let Some(wal) = &self.wal else {
            self.insert(entries);
            callback.io_completed(Ok(()));
            return Ok(());
        };
        let mut w = wal.lock();
        if let Err(e) = w.append(&entries) {
            callback.io_completed(Err(io::Error::other(e.to_string())));
            return Err(e);
        }
        self.insert(entries);
        w.flushed(callback);
        Ok(())
    }

    async fn truncate_after(&mut self, last: Option<LogId>) -> Result<(), io::Error> {
        let from = last.map_or(0, |l| l.index + 1);
        if let Some(w) = &self.wal {
            w.lock().truncate(from)?;
            self.wal_synced().await?;
        }
        let mut inner = self.inner.lock();
        let _ = inner.log.split_off(&from);
        Ok(())
    }

    async fn purge(&mut self, log_id: LogId) -> Result<(), io::Error> {
        {
            let mut inner = self.inner.lock();
            inner.last_purged = Some(log_id);
            inner.log = inner.log.split_off(&(log_id.index + 1));
        }
        if let Some(w) = &self.wal {
            // not waited for: a purge lost in a crash leaves entries a snapshot covers
            w.lock().purge(&log_id)?;
        }
        Ok(())
    }
}

// --- state machine --------------------------------------------------------------------------

/// An event delivered through Raft: every member delivers it when applying, in log order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Event {
    /// The log index: unique, ascending, the same on every member.
    pub index: u64,
    /// Position within the entry (one `Remote` entry can carry several events).
    pub sub: u32,
    pub payload: Bytes,
    /// A `Scope::Global` event (published here for every cluster, or from another cluster).
    pub global: bool,
}

/// Receives what an applied entry changed, for multi-master on the leader: the effects, the
/// global events, and the cluster they came from (`None`: written in this cluster).
pub type EffectsHook = Arc<dyn Fn(Vec<vkv_core::Effect>, Vec<Bytes>, Option<&str>) + Send + Sync>;

#[derive(Debug, Default)]
struct SmState {
    last_applied: Option<LogId>,
    membership: StoredMembership,
    events: VecDeque<Event>,
    /// Metadata of the last snapshot built or installed. Its data is not kept: a member that
    /// needs a snapshot gets a fresh one of the applied state (`get_current_snapshot`). Keeping
    /// a point-in-time keyspace copy would cost nearly a second keyspace once later writes
    /// have copied most of the shared tree nodes.
    snapshot: Option<SnapshotMeta>,
    snapshot_seq: u64,
    /// HLC of the last applied stamp: stamps increase strictly in log order.
    last_hlc: vkv_core::Hlc,
    /// Multi-master: where this cluster is in each peer cluster's log (run id, next index).
    mm_resume: BTreeMap<String, (u64, u64)>,
}

/// A write of a parallel run: its position in the run, stamp, time and operations.
pub(crate) type Job = (usize, Stamp, u64, Vec<Op>);

/// What [`execute`] returns for one entry.
pub(crate) type Executed = (Vec<OpResult>, Vec<vkv_core::Effect>);

/// Shared between the state machine (owned by openraft) and the node API.
pub struct SmShared {
    pub ks: Arc<Keyspace>,
    state: Mutex<SmState>,
    pub events: broadcast::Sender<Event>,
    hook: Mutex<Option<EffectsHook>>,
    /// Where snapshots are written and loaded from (`persist`).
    dir: Option<SnapshotDir>,
    /// Applies runs of single-shard writes in parallel (`RaftConfig::apply_parallelism`).
    pool: OnceLock<ApplyPool>,
    /// When a snapshot file is worth writing (with `dir`).
    snapshot_policy: OnceLock<SnapshotPolicy>,
}

/// Snapshots to `dir` only once the log written since the last one is a given fraction of
/// that snapshot's size: writing the snapshot then costs at most a constant factor of the
/// writes, whatever the size of the keyspace, and the log kept until the next snapshot stays
/// within that fraction too.
#[derive(Debug)]
struct SnapshotPolicy {
    /// Bytes of entries written to the WAL.
    wal_bytes: Arc<std::sync::atomic::AtomicU64>,
    ratio: f64,
    /// `wal_bytes` when the last snapshot was taken, and the size of its file.
    last: Mutex<(u64, u64)>,
}

impl Debug for SmShared {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SmShared").finish_non_exhaustive()
    }
}

impl SmShared {
    pub fn new(ks: Arc<Keyspace>) -> Arc<Self> {
        Self::with_dir(ks, None)
    }

    /// With `dir`, every snapshot is also written there, and the newest one is loaded now.
    pub fn with_dir(ks: Arc<Keyspace>, dir: Option<SnapshotDir>) -> Arc<Self> {
        Arc::new(Self {
            ks,
            state: Mutex::new(SmState::default()),
            events: broadcast::channel(1024).0,
            hook: Mutex::new(None),
            dir,
            pool: OnceLock::new(),
            snapshot_policy: OnceLock::new(),
        })
    }

    /// Writes snapshot files only once the log bytes written since the last one (counted in
    /// `wal_bytes`) reach `ratio` times its size. Without it, or with a ratio of 0, every
    /// snapshot openraft asks for is written.
    pub fn set_snapshot_policy(&self, wal_bytes: Arc<std::sync::atomic::AtomicU64>, ratio: f64) {
        if ratio > 0.0 {
            self.snapshot_policy
                .set(SnapshotPolicy {
                    wal_bytes,
                    ratio,
                    last: Mutex::new((0, 0)),
                })
                .ok();
        }
    }

    /// Whether openraft's periodic snapshot request should be taken now; if so, it counts as
    /// the last one from here on.
    #[expect(
        clippy::cast_precision_loss,
        reason = "a ratio of log bytes: f64 precision is plenty"
    )]
    fn take_snapshot_now(&self) -> bool {
        let Some(p) = self.snapshot_policy.get() else {
            return true;
        };
        let written = p.wal_bytes.load(std::sync::atomic::Ordering::Relaxed);
        let mut last = p.last.lock();
        let (mark, size) = *last;
        if (written.saturating_sub(mark) as f64) < p.ratio * size as f64 {
            return false;
        }
        last.0 = written;
        true
    }

    /// The size of the snapshot file just written or loaded.
    fn snapshot_written(&self, bytes: usize) {
        if let Some(p) = self.snapshot_policy.get() {
            p.last.lock().1 = bytes as u64;
        }
    }

    /// Applies runs of writes to different shards as `p` says. Called again, it changes
    /// nothing; never called, entries are applied one by one.
    pub fn set_apply_parallelism(&self, p: ApplyParallelism) -> io::Result<()> {
        if self.pool.get().is_none()
            && let Some(pool) = ApplyPool::new(p, &self.ks)?
        {
            self.pool.set(pool).ok();
        }
        Ok(())
    }

    /// Keeps stamps increasing in log order (the same on every member). Concurrent proposals
    /// may land in the log in another order than the leader stamped them, and a later write
    /// must never carry an older stamp, which multi-master would order wrongly.
    fn order_stamp(&self, mut stamp: Stamp) -> Stamp {
        let mut st = self.state.lock();
        if stamp.hlc <= st.last_hlc {
            stamp.hlc = vkv_core::Hlc::new(st.last_hlc.wall, st.last_hlc.logical + 1);
        }
        st.last_hlc = stamp.hlc;
        stamp
    }

    /// The shard every key of a write entry lives in, if they share one: such entries commute
    /// with entries of other shards. `None` for every other entry.
    fn single_shard(&self, entry: &Entry) -> Option<usize> {
        let EntryPayload::Normal(Cmd::Ops { ops, .. }) = &entry.payload else {
            return None;
        };
        let mut shard = None;
        for op in ops {
            if matches!(op, Op::DelPrefix { .. }) {
                return None;
            }
            for key in op.keys() {
                let s = self.ks.shard_of(key);
                if shard.is_some_and(|x| x != s) {
                    return None;
                }
                shard = Some(s);
            }
        }
        shard
    }

    /// Near `max_memory`, whether a write fails (`noeviction`) or what it evicts depends on
    /// the order of all writes: apply in log order then.
    fn memory_allows_parallel(&self) -> bool {
        let max = self.ks.config().max_memory;
        max == 0 || self.ks.used_memory() < max / 10 * 9
    }

    /// Applies committed entries in log order, and hands each reply to `reply` with the
    /// entry's responder. Runs of writes that each stay in one shard are applied in parallel.
    async fn apply_batch<R>(&self, batch: Vec<(Entry, R)>, mut reply: impl FnMut(R, Resp)) {
        // the leader's stamps in flight for these entries, released once all are applied
        // (their effects are with the hook, multi-master, then): one lock per registry part
        // for the whole batch
        let term = batch.iter().map(|(e, _)| e.log_id.leader_id.term).max();
        let mut stamps: Vec<_> = batch
            .iter()
            .filter_map(|(e, _)| match &e.payload {
                EntryPayload::Normal(Cmd::Ops { stamp, .. }) => Some(stamp.hlc),
                _ => None,
            })
            .collect();
        self.apply_entries(batch, &mut reply).await;
        if let Some(term) = term {
            self.ks.landed(term, &mut stamps);
        }
    }

    async fn apply_entries<R>(&self, batch: Vec<(Entry, R)>, mut reply: impl FnMut(R, Resp)) {
        let parallel = self.pool.get().filter(|_| self.memory_allows_parallel());
        let mut it = batch.into_iter().peekable();
        while it.peek().is_some() {
            let mut run = Vec::new();
            if parallel.is_some() {
                while let Some(shard) = it.peek().and_then(|(e, _)| self.single_shard(e)) {
                    let (entry, responder) = it.next().expect("peeked");
                    run.push((entry, responder, shard));
                }
            }
            // a run within one worker's shards gains nothing, and one by one each client
            // gets its reply as soon as its write is applied
            let spread = parallel.is_some_and(|p| {
                let w = p.workers();
                run.first()
                    .is_some_and(|(_, _, s0)| run.iter().any(|(_, _, s)| s % w != s0 % w))
            });
            if spread && run.len() >= MIN_PARALLEL_RUN {
                self.apply_parallel(parallel.expect("checked"), run, &mut reply)
                    .await;
                continue;
            }
            // a short run, or the entry after it, one by one
            let next = if run.is_empty() { it.next() } else { None };
            let one_by_one = run.into_iter().map(|(e, r, _)| (e, r)).chain(next);
            for (entry, responder) in one_by_one {
                let log_id = entry.log_id;
                let resp = if is_long(&entry) {
                    apply_long_entry(self, entry).await
                } else {
                    apply_entry(self, entry)
                };
                self.state.lock().last_applied = Some(log_id);
                reply(responder, resp);
            }
        }
    }

    /// Applies single-shard write entries (consecutive in the log): stamps in log order, the
    /// writes in parallel with each shard's in log order, then effects and replies in log
    /// order. The result equals applying them one by one, since writes to different shards
    /// commute.
    async fn apply_parallel<R>(
        &self,
        pool: &ApplyPool,
        run: Vec<(Entry, R, usize)>,
        reply: &mut impl FnMut(R, Resp),
    ) {
        let workers = pool.workers();
        let mut groups: Vec<Vec<Job>> = vec![Vec::new(); workers];
        let mut responders = Vec::with_capacity(run.len());
        let mut last = None;
        for (i, (entry, responder, shard)) in run.into_iter().enumerate() {
            let EntryPayload::Normal(Cmd::Ops { stamp, now_ms, ops }) = entry.payload else {
                unreachable!("single_shard admits only writes");
            };
            groups[shard % workers].push((i, self.order_stamp(stamp), now_ms, ops));
            responders.push(responder);
            last = Some(entry.log_id);
        }
        let mut out: Vec<Option<Executed>> = (0..responders.len()).map(|_| None).collect();
        for (i, executed) in pool.run(&self.ks, groups).await {
            out[i] = Some(executed);
        }
        let mut replies = Vec::with_capacity(out.len());
        for executed in out {
            let (results, effects) = executed.expect("every entry ran");
            self.notify(effects, vec![], None);
            replies.push(results);
        }
        self.state.lock().last_applied = last;
        for (results, responder) in replies.into_iter().zip(responders) {
            reply(responder, Resp::Ops(results));
        }
    }

    /// Loads the newest snapshot from the directory, if any: the state machine is then at its
    /// `last_applied`, and openraft re-applies the committed log after it. Returns its log id.
    pub fn load(&self) -> io::Result<Option<LogId>> {
        let Some(dir) = &self.dir else {
            return Ok(None);
        };
        let Some((path, _)) = dir.load_latest()? else {
            return Ok(None);
        };
        let data = std::fs::read(&path)?;
        self.snapshot_written(data.len());
        let snap = decode_snapshot(&data).map_err(|e| io::Error::other(e.to_string()))?;
        let meta = snap
            .meta
            .clone()
            .ok_or_else(|| io::Error::other("snapshot without Raft metadata"))?;
        drop(data);
        self.restore(snap, meta.clone(), 0);
        tracing::info!(path = %path.display(), last = ?meta.last_log_id, "loaded Raft snapshot");
        Ok(meta.last_log_id)
    }

    /// Forgets everything (keyspace and state), e.g. when the local files have a gap.
    pub fn reset(&self) {
        self.ks.flush_local();
        *self.state.lock() = SmState::default();
    }

    /// Replaces the state with a snapshot. Events after `before` go to subscribers.
    fn restore(&self, snap: DecodedSnapshot, meta: SnapshotMeta, before: u64) {
        let ks = &self.ks;
        ks.flush_local();
        snap.rdb.load_into(DB_MAIN, ks);
        let mut st = self.state.lock();
        st.last_applied = meta.last_log_id;
        st.last_hlc = snap.last_hlc;
        st.mm_resume = snap.mm_resume;
        st.membership = meta.last_membership.clone();
        for e in snap.events.iter().filter(|e| e.index > before) {
            self.events.send(e.clone()).ok();
        }
        st.events = snap.events.into();
        st.snapshot = Some(meta);
    }

    /// A copy of the applied state. Called on the state machine worker, between applies.
    fn parts(&self, st: &SmState) -> SnapParts {
        SnapParts {
            keyspace: self.ks.snapshot(),
            events: st.events.iter().cloned().collect(),
            last_hlc: st.last_hlc,
            mm_resume: st.mm_resume.clone(),
            aux: vkv_persist::keyspace_aux(&self.ks),
        }
    }

    fn persist(&self, data: &[u8]) -> Result<(), io::Error> {
        if let Some(dir) = &self.dir {
            dir.save(data)?;
        }
        Ok(())
    }

    /// Installs the hook that receives every applied entry's changes (on every member).
    pub fn set_hook(&self, hook: Option<EffectsHook>) {
        *self.hook.lock() = hook;
    }

    fn notify(&self, effects: Vec<vkv_core::Effect>, events: Vec<Bytes>, from: Option<&str>) {
        if effects.is_empty() && events.is_empty() {
            return;
        }
        let hook = self.hook.lock().clone();
        if let Some(h) = hook {
            h(effects, events, from);
        }
    }

    fn push_event(&self, ev: Event) {
        {
            let mut st = self.state.lock();
            st.events.push_back(ev.clone());
            while st.events.len() > EVENTS_MAXLEN {
                st.events.pop_front();
            }
        }
        // no subscribers is fine
        self.events.send(ev).ok();
    }

    /// Where this cluster is in each peer cluster's multi-master log.
    pub fn mm_resume(&self) -> BTreeMap<String, (u64, u64)> {
        self.state.lock().mm_resume.clone()
    }

    pub fn last_applied(&self) -> Option<LogId> {
        self.state.lock().last_applied
    }

    /// Events after `index` still in the ring, for a subscriber catching up.
    pub fn events_after(&self, index: u64) -> Vec<Event> {
        self.state
            .lock()
            .events
            .iter()
            .filter(|e| e.index > index)
            .cloned()
            .collect()
    }
}

/// Runs `ops` with the leader's stamp and time: the same result on every member.
pub fn execute(
    ks: &Keyspace,
    stamp: Stamp,
    now_ms: u64,
    ops: Vec<Op>,
) -> (Vec<OpResult>, Vec<vkv_core::Effect>) {
    let w = ks.at(stamp, now_ms);
    let mut effects = Vec::new();
    let results = ops
        .into_iter()
        .map(|op| {
            let (r, e) = w.execute(op);
            effects.extend(e);
            r
        })
        .collect();
    (results, effects)
}

/// Single-shard runs shorter than this are applied in order on the state machine worker: the
/// hand-off to the pool would cost more than it saves.
const MIN_PARALLEL_RUN: usize = 8;

/// Entries that may touch any number of keys or markers: a `DelPrefix`, the marker GC.
fn is_long(entry: &Entry) -> bool {
    match &entry.payload {
        EntryPayload::Normal(Cmd::Ops { ops, .. }) => {
            ops.iter().any(|op| matches!(op, Op::DelPrefix { .. }))
        }
        EntryPayload::Normal(Cmd::Gc { .. }) => true,
        _ => false,
    }
}

/// Applies an [`is_long`] entry in steps of [`STEP`] keys or markers with a yield between them,
/// so the state machine task does not keep its worker for the whole pass. Nothing else is
/// applied between the steps (and they are the same everywhere), so every member gets the same
/// result. A `DelPrefix`'s effects go to the hook per step: bounded batches.
async fn apply_long_entry(shared: &SmShared, entry: Entry) -> Resp {
    match entry.payload {
        EntryPayload::Normal(Cmd::Ops { stamp, now_ms, ops }) => {
            let w = shared.ks.at(shared.order_stamp(stamp), now_ms);
            let mut results = Vec::with_capacity(ops.len());
            let mut effects = Vec::new();
            for op in ops {
                let Op::DelPrefix { prefix } = op else {
                    let (r, e) = w.execute(op);
                    effects.extend(e);
                    results.push(r);
                    continue;
                };
                let mut run = DelPrefixRun::new(prefix);
                let mut n = 0;
                loop {
                    n += w.del_prefix_step(&mut run, STEP, &mut effects);
                    if run.is_done() {
                        break;
                    }
                    shared.notify(std::mem::take(&mut effects), vec![], None);
                    tokio::task::yield_now().await;
                }
                results.push(OpResult::Int(n));
            }
            shared.notify(effects, vec![], None);
            Resp::Ops(results)
        }
        EntryPayload::Normal(Cmd::Gc {
            boundary,
            max_deleted,
            timeout_us,
            now_us,
        }) => {
            let ks = &shared.ks;
            let max_deleted = usize::try_from(max_deleted).unwrap_or(usize::MAX);
            let mut run = ks.mm_gc_start(boundary, max_deleted, timeout_us, now_us);
            while !run.step(ks, STEP) {
                tokio::task::yield_now().await;
            }
            Resp::Gc(run.stats())
        }
        _ => apply_entry(shared, entry),
    }
}

/// Applies one entry on the state machine worker.
fn apply_entry(shared: &SmShared, entry: Entry) -> Resp {
    match entry.payload {
        EntryPayload::Blank => Resp::Empty,
        EntryPayload::Normal(Cmd::Ops { stamp, now_ms, ops }) => {
            let stamp = shared.order_stamp(stamp);
            let (results, effects) = execute(&shared.ks, stamp, now_ms, ops);
            shared.notify(effects, vec![], None);
            Resp::Ops(results)
        }
        EntryPayload::Normal(Cmd::Remote {
            from,
            effects,
            events,
            resume,
        }) => {
            if let Some(r) = resume {
                shared.state.lock().mm_resume.insert(from.clone(), r);
            }
            // Another cluster's data: LWW / CRDT apply, the same on every member. The
            // clocks follow, so later local stamps are newer.
            let ks = &shared.ks;
            if let Some(max) = effects.iter().map(|e| e.stamp().hlc).max() {
                ks.restore_hlc(max);
                let mut st = shared.state.lock();
                st.last_hlc = st.last_hlc.max(max);
            }
            let changed: Vec<_> = effects.into_iter().filter(|e| ks.apply(e)).collect();
            for (i, payload) in events.iter().enumerate() {
                shared.push_event(Event {
                    index: entry.log_id.index,
                    sub: u32::try_from(i).expect("fewer than 2^32 events in one entry"),
                    payload: payload.clone(),
                    global: true,
                });
            }
            shared.notify(changed, events, Some(&from));
            Resp::Empty
        }
        EntryPayload::Normal(Cmd::Gc {
            boundary,
            max_deleted,
            timeout_us,
            now_us,
        }) => Resp::Gc(shared.ks.mm_gc(
            boundary,
            usize::try_from(max_deleted).unwrap_or(usize::MAX),
            timeout_us,
            now_us,
        )),
        EntryPayload::Normal(Cmd::Event { payload, global }) => {
            shared.push_event(Event {
                index: entry.log_id.index,
                sub: 0,
                payload: payload.clone(),
                global,
            });
            if global {
                shared.notify(vec![], vec![payload], None);
            }
            Resp::Event(entry.log_id.index)
        }
        EntryPayload::Membership(m) => {
            shared.state.lock().membership = StoredMembership::new(Some(entry.log_id), m);
            Resp::Empty
        }
    }
}

#[derive(Debug, Clone)]
pub struct StateMachine {
    pub shared: Arc<SmShared>,
}

/// The state a snapshot covers, at one point in log order.
#[derive(Debug)]
struct SnapParts {
    keyspace: vkv_core::Snapshot,
    events: Vec<Event>,
    last_hlc: vkv_core::Hlc,
    mm_resume: BTreeMap<String, (u64, u64)>,
    /// The keyspace's clocks at the same point as `keyspace`.
    aux: BTreeMap<String, Bytes>,
}

/// A snapshot taken when openraft asked for a builder: consistent with `last_applied`.
pub struct Builder {
    shared: Arc<SmShared>,
    /// Only taken when the snapshot is written to a file.
    parts: Option<SnapParts>,
    last_applied: Option<LogId>,
    membership: StoredMembership,
}

/// Aux fields of Raft snapshots, next to the keyspace's own (`vkv_persist::aux`).
const AUX_LAST_HLC: &str = "raft-last-hlc";
const AUX_META: &str = "raft-meta";

/// A Raft snapshot is a VKVRDB file: the same bytes are its wire format and its on-disk format.
fn encode_snapshot(b: &SnapParts, meta: &SnapshotMeta) -> Vec<u8> {
    let mut aux = b.aux.clone();
    aux.insert(AUX_LAST_HLC.into(), vkv_persist::hlc_bytes(b.last_hlc));
    aux.insert(
        AUX_META.into(),
        postcard::to_stdvec(meta).expect("serializable").into(),
    );
    let resume: Vec<_> = b
        .mm_resume
        .iter()
        .map(|(p, (run, next))| (p.clone(), OriginId(*run), *next))
        .collect();
    aux.insert(
        vkv_persist::aux::MM_RESUME.into(),
        vkv_persist::encode_resume(&resume),
    );
    let events: Vec<RdbEvent> = b
        .events
        .iter()
        .map(|e| RdbEvent {
            index: e.index,
            sub: e.sub,
            payload: e.payload.clone(),
            global: e.global,
        })
        .collect();
    let mut w = vkv_persist::Writer::new(&aux);
    w.db(DB_MAIN, &b.keyspace).events(&events);
    w.finish()
}

struct DecodedSnapshot {
    rdb: vkv_persist::Rdb,
    meta: Option<SnapshotMeta>,
    last_hlc: vkv_core::Hlc,
    mm_resume: BTreeMap<String, (u64, u64)>,
    events: Vec<Event>,
}

fn decode_snapshot(data: &[u8]) -> Result<DecodedSnapshot, vkv_persist::Error> {
    let rdb = vkv_persist::decode(data)?;
    let meta = match rdb.aux.get(AUX_META) {
        Some(m) => Some(
            postcard::from_bytes(m).map_err(|e| vkv_persist::Error(format!("raft meta: {e}")))?,
        ),
        None => None,
    };
    let last_hlc = match rdb.aux.get(AUX_LAST_HLC) {
        Some(h) => codec::get_hlc(&mut Dec::new(h.clone()))?,
        None => vkv_core::Hlc::ZERO,
    };
    let mm_resume = rdb
        .mm_resume()
        .into_iter()
        .map(|(p, run, next)| (p, (run.0, next)))
        .collect();
    let events = rdb
        .events
        .iter()
        .map(|e| Event {
            index: e.index,
            sub: e.sub,
            payload: e.payload.clone(),
            global: e.global,
        })
        .collect();
    Ok(DecodedSnapshot {
        rdb,
        meta,
        last_hlc,
        mm_resume,
        events,
    })
}

impl RaftSnapshotBuilder<TypeConfig> for Builder {
    type SnapshotData = Cursor<Vec<u8>>;

    async fn build_snapshot(&mut self) -> Result<Snapshot, io::Error> {
        self.shared.state.lock().snapshot_seq += 1;
        let meta = SnapshotMeta {
            last_log_id: self.last_applied,
            last_membership: self.membership.clone(),
        };
        // encoded only for the file; openraft uses just the metadata of a built snapshot and
        // reads the data through `get_current_snapshot` when a member needs it
        if let Some(parts) = self.parts.take() {
            // encoding and writing the whole keyspace takes long: not on a runtime worker
            let shared = self.shared.clone();
            let m = meta.clone();
            tokio::task::spawn_blocking(move || {
                let data = encode_snapshot(&parts, &m);
                drop(parts);
                shared.persist(&data)?;
                shared.snapshot_written(data.len());
                Ok::<_, io::Error>(())
            })
            .await
            .map_err(io::Error::other)??;
        }
        self.shared.state.lock().snapshot = Some(meta.clone());
        Ok(Snapshot {
            meta,
            snapshot: Cursor::new(Vec::new()),
        })
    }
}

impl RaftStateMachine<TypeConfig> for StateMachine {
    type SnapshotData = Cursor<Vec<u8>>;
    type SnapshotBuilder = Builder;

    async fn applied_state(&mut self) -> Result<(Option<LogId>, StoredMembership), io::Error> {
        let st = self.shared.state.lock();
        Ok((st.last_applied, st.membership.clone()))
    }

    async fn apply<Strm>(&mut self, mut entries: Strm) -> Result<(), io::Error>
    where
        Strm: futures_util::Stream<Item = Result<EntryResponder<TypeConfig>, io::Error>>
            + Unpin
            + OptionalSend,
    {
        let shared = &self.shared;
        let mut batch = Vec::new();
        while let Some(item) = entries.next().await {
            batch.push(item?);
        }
        shared
            .apply_batch(batch, |responder, resp| {
                if let Some(r) = responder {
                    r.send(resp);
                }
            })
            .await;
        Ok(())
    }
    async fn try_create_snapshot_builder(&mut self, force: bool) -> Option<Self::SnapshotBuilder> {
        // forced: openraft needs it (e.g. for a follower); otherwise the snapshot policy decides
        if !force && !self.shared.take_snapshot_now() {
            return None;
        }
        Some(self.get_snapshot_builder().await)
    }

    async fn get_snapshot_builder(&mut self) -> Self::SnapshotBuilder {
        let st = self.shared.state.lock();
        Builder {
            shared: self.shared.clone(),
            parts: self.shared.dir.is_some().then(|| self.shared.parts(&st)),
            last_applied: st.last_applied,
            membership: st.membership.clone(),
        }
    }

    async fn install_snapshot(
        &mut self,
        meta: &SnapshotMeta,
        snapshot: Cursor<Vec<u8>>,
    ) -> Result<(), io::Error> {
        let data = snapshot.into_inner();
        // decoding, writing and syncing the file and loading the whole keyspace take long: not
        // on a runtime worker. No apply runs meanwhile, as before.
        let shared = self.shared.clone();
        let meta = meta.clone();
        tokio::task::spawn_blocking(move || {
            let snap = decode_snapshot(&data)
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
            shared.persist(&data)?;
            drop(data);
            let before = shared.state.lock().last_applied.map_or(0, |l| l.index);
            shared.restore(snap, meta, before);
            Ok::<_, io::Error>(())
        })
        .await
        .map_err(io::Error::other)?
    }

    async fn get_current_snapshot(&mut self) -> Result<Option<Snapshot>, io::Error> {
        // A fresh snapshot of the applied state, at a later log id than the last one built:
        // it covers every purged entry as well. Taken on the state machine task, so no apply
        // runs meanwhile and the copy matches `last_applied`; encoded on the blocking pool.
        let (meta, parts) = {
            let st = self.shared.state.lock();
            if st.snapshot.is_none() {
                return Ok(None);
            }
            let meta = SnapshotMeta {
                last_log_id: st.last_applied,
                last_membership: st.membership.clone(),
            };
            (meta, self.shared.parts(&st))
        };
        let m = meta.clone();
        let data = tokio::task::spawn_blocking(move || encode_snapshot(&parts, &m))
            .await
            .map_err(io::Error::other)?;
        Ok(Some(Snapshot {
            snapshot: Cursor::new(data),
            meta,
        }))
    }
}

#[cfg(test)]
#[expect(
    clippy::cast_possible_truncation,
    clippy::cast_possible_wrap,
    reason = "small test values"
)]
mod tests {
    use super::*;
    use crate::types::CommittedLeaderId;
    use vkv_core::{Config, Effect, Hlc, ManualClock, SetOpts};

    /// A small xorshift generator: the test needs reproducible, not good, randomness.
    struct Rng(u64);

    impl Rng {
        fn next(&mut self) -> u64 {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            self.0
        }

        fn below(&mut self, n: u64) -> u64 {
            self.next() % n
        }
    }

    fn key(rng: &mut Rng) -> Bytes {
        // few keys, so runs often write the same key several times
        Bytes::from(format!("k{}", rng.below(40)))
    }

    fn op(rng: &mut Rng) -> Op {
        match rng.below(10) {
            0..=3 => Op::Set {
                key: key(rng).into(),
                value: Bytes::from(format!("v{}", rng.below(5))).into(),
                opts: match rng.below(4) {
                    0 => SetOpts::new().nx(),
                    1 => SetOpts::new().xx().get(),
                    2 => SetOpts::new().ex(100),
                    _ => SetOpts::new(),
                },
            },
            4 | 5 => Op::IncrBy {
                key: key(rng).into(),
                delta: rng.below(7) as i64 - 3,
                scope: vkv_core::Scope::Global,
            },
            6 => Op::GetDel {
                key: key(rng).into(),
            },
            7 => Op::DelIfEq {
                key: key(rng).into(),
                value: Bytes::from(format!("v{}", rng.below(5))).into(),
            },
            // several keys: usually in several shards, so applied one by one
            8 => Op::Del {
                keys: (0..=rng.below(3)).map(|_| key(rng).into()).collect(),
            },
            _ => Op::DelPrefix {
                prefix: Bytes::from(format!("k{}", rng.below(4))).into(),
            },
        }
    }

    /// Entries as a leader under load proposes them: mostly single-key writes, some with an
    /// older stamp than their predecessor, now and then an entry that is not a write.
    fn entries(seed: u64, n: u64) -> Vec<Entry> {
        let mut rng = Rng(seed);
        (1..=n)
            .map(|index| {
                let payload = match rng.below(40) {
                    0 => EntryPayload::Blank,
                    1 => EntryPayload::Normal(Cmd::Event {
                        payload: Bytes::from_static(b"e"),
                        global: false,
                    }),
                    r => {
                        let ops = if r < 37 {
                            vec![op(&mut rng)]
                        } else {
                            (0..2).map(|_| op(&mut rng)).collect()
                        };
                        // stamps roughly increasing, sometimes out of log order
                        let wall = 1_000_000 + index * 10 - rng.below(30);
                        EntryPayload::Normal(Cmd::Ops {
                            stamp: Stamp::new(Hlc::new(wall, 0), OriginId(7), 0),
                            now_ms: 1_000 + index / 50,
                            ops,
                        })
                    }
                };
                Entry {
                    log_id: LogId::new(
                        CommittedLeaderId {
                            term: 1,
                            node_id: 0,
                        },
                        index,
                    ),
                    payload,
                }
            })
            .collect()
    }

    /// Applies `entries` in batches; returns the replies, the effects in hook order and the
    /// resulting keyspace.
    async fn run(
        parallelism: ApplyParallelism,
        entries: Vec<Entry>,
    ) -> (Vec<Resp>, Vec<Vec<Effect>>, SmShared) {
        let ks = Arc::new(Keyspace::new(
            Config {
                shards: 16,
                ..Config::default()
            },
            Arc::new(ManualClock::new(1_000_000)),
        ));
        let shared = Arc::into_inner(SmShared::new(ks)).expect("unshared");
        shared.set_apply_parallelism(parallelism).unwrap();
        let effects = Arc::new(Mutex::new(Vec::new()));
        let seen = effects.clone();
        shared.set_hook(Some(Arc::new(move |e, _, _| seen.lock().push(e))));
        let mut replies = Vec::new();
        let mut entries = entries.into_iter().peekable();
        let mut sizes = Rng(99);
        while entries.peek().is_some() {
            let batch: Vec<_> = entries
                .by_ref()
                .take(1 + sizes.below(80) as usize)
                .map(|e| (e, ()))
                .collect();
            shared
                .apply_batch(batch, |(), resp| replies.push(resp))
                .await;
        }
        shared.set_hook(None);
        let mut effects = std::mem::take(&mut *effects.lock());
        // a DelPrefix deletes in the keyspace's hash order, which is random per keyspace
        for e in &mut effects {
            e.sort_by(|a, b| a.key.cmp(&b.key));
        }
        (replies, effects, shared)
    }

    fn contents(shared: &SmShared) -> Vec<vkv_core::Entry> {
        let snap = shared.ks.snapshot();
        let mut cursor = vkv_core::SnapshotCursor::default();
        let mut all = Vec::new();
        loop {
            let chunk = snap.next_chunk(&mut cursor, 1000);
            if chunk.is_empty() {
                break;
            }
            all.extend(chunk);
        }
        all.sort_by(|a, b| a.key().cmp(b.key()));
        all
    }

    #[test]
    fn snapshots_wait_until_the_log_outgrows_the_last_one() {
        let ks = Arc::new(Keyspace::new(
            Config::default(),
            Arc::new(ManualClock::new(0)),
        ));
        let shared = SmShared::new(ks);
        // no policy: every request is taken
        assert!(shared.take_snapshot_now());

        let written = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let shared = SmShared::new(shared.ks.clone());
        shared.set_snapshot_policy(written.clone(), 0.5);
        let write = |n: u64| written.fetch_add(n, std::sync::atomic::Ordering::Relaxed);
        // nothing written yet, no snapshot yet: the first one is taken
        assert!(shared.take_snapshot_now());
        shared.snapshot_written(1000);
        write(499);
        assert!(
            !shared.take_snapshot_now(),
            "less than half of the last snapshot"
        );
        write(1);
        assert!(shared.take_snapshot_now());
        shared.snapshot_written(4000);
        write(1999);
        assert!(
            !shared.take_snapshot_now(),
            "counted from the last snapshot"
        );
        write(1);
        assert!(shared.take_snapshot_now());

        // a ratio of 0 turns the policy off
        let shared = SmShared::new(shared.ks.clone());
        shared.set_snapshot_policy(written, 0.0);
        shared.snapshot_written(1 << 30);
        assert!(shared.take_snapshot_now());
    }

    async fn parallel_apply_equals_applying_one_by_one(parallelism: ApplyParallelism) {
        for seed in [1, 2, 3, 0x5eed] {
            let (replies_seq, effects_seq, seq) =
                run(ApplyParallelism::Off, entries(seed, 3_000)).await;
            let (replies_par, effects_par, par) = run(parallelism, entries(seed, 3_000)).await;
            assert!(par.pool.get().is_some() && seq.pool.get().is_none());
            assert_eq!(replies_par, replies_seq, "seed {seed}");
            assert_eq!(effects_par, effects_seq, "seed {seed}");
            assert_eq!(contents(&par), contents(&seq), "seed {seed}");
            let (a, b) = (par.state.lock(), seq.state.lock());
            assert_eq!(a.last_applied, b.last_applied);
            assert_eq!(a.last_hlc, b.last_hlc);
            assert_eq!(a.events, b.events);
        }
    }

    #[tokio::test]
    async fn parallel_apply_on_threads_equals_applying_one_by_one() {
        parallel_apply_equals_applying_one_by_one(ApplyParallelism::Threads(4)).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn parallel_apply_on_the_runtime_equals_applying_one_by_one() {
        parallel_apply_equals_applying_one_by_one(ApplyParallelism::Runtime(4)).await;
    }

    fn entry(index: u64, payload: Cmd) -> Entry {
        Entry {
            log_id: LogId::new(
                CommittedLeaderId {
                    term: 1,
                    node_id: 0,
                },
                index,
            ),
            payload: EntryPayload::Normal(payload),
        }
    }

    fn ops(index: u64, ops: Vec<Op>) -> Entry {
        entry(
            index,
            Cmd::Ops {
                stamp: Stamp::new(Hlc::new(1_000_000 + index, 0), OriginId(7), 0),
                now_ms: 1_000,
                ops,
            },
        )
    }

    #[tokio::test]
    async fn long_entries_are_applied_in_steps_that_let_other_tasks_run() {
        let n = 3 * STEP + 5;
        let sets = (0..n)
            .map(|i| Op::Set {
                key: Bytes::from(format!("p:{i}")).into(),
                value: Bytes::from_static(b"v").into(),
                opts: SetOpts::new(),
            })
            .collect();
        let set = |k: &'static str| Op::Set {
            key: Bytes::from_static(k.as_bytes()).into(),
            value: Bytes::from_static(b"v").into(),
            opts: SetOpts::new(),
        };
        let del = Op::DelPrefix {
            prefix: Bytes::from_static(b"p:").into(),
        };
        let gc = Cmd::Gc {
            boundary: None,
            max_deleted: 10,
            timeout_us: 0,
            now_us: 2_000_000,
        };
        let entries = vec![
            ops(1, sets),
            ops(2, vec![set("a"), del, set("p:after")]),
            entry(3, gc),
        ];

        // on this single-threaded runtime, the ticker only runs when the apply yields
        let ticks = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let ticker = tokio::spawn({
            let ticks = ticks.clone();
            async move {
                loop {
                    ticks.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    tokio::task::yield_now().await;
                }
            }
        });
        tokio::task::yield_now().await;
        let before = ticks.load(std::sync::atomic::Ordering::Relaxed);
        let (replies, effects, shared) = run(ApplyParallelism::Off, entries).await;
        let during = ticks.load(std::sync::atomic::Ordering::Relaxed) - before;
        ticker.abort();
        // a yield between the 4 steps of the DelPrefix and the 3 of the GC
        assert!(during >= 5, "other tasks ran between the steps: {during}");

        assert_eq!(
            replies[1],
            Resp::Ops(vec![
                OpResult::Set(vkv_core::SetReply {
                    applied: true,
                    old: None
                }),
                OpResult::Int(n as i64),
                OpResult::Set(vkv_core::SetReply {
                    applied: true,
                    old: None
                }),
            ])
        );
        // the sets, then the DelPrefix entry in batches of at most a step's keys
        let batches = &effects[1..];
        assert!(batches.len() >= 4, "{} batches", batches.len());
        assert!(batches.iter().all(|b| b.len() <= STEP + 2));
        assert_eq!(batches.iter().map(Vec::len).sum::<usize>(), n + 2);
        let Resp::Gc(st) = &replies[2] else {
            panic!("{:?}", replies[2]);
        };
        assert_eq!(st.limit, n - 10);
        let ks = &shared.ks;
        assert_eq!(ks.stats().deleted, 10);
        assert_eq!(ks.scan_prefix(b"p:").len(), 1, "only the key set after it");
        assert!(ks.get(b"a").is_some());
    }

    #[tokio::test]
    async fn applying_an_entry_releases_its_stamp_in_flight() {
        for parallelism in [ApplyParallelism::Off, ApplyParallelism::Threads(4)] {
            let ks = Arc::new(Keyspace::new(
                Config {
                    shards: 16,
                    ..Config::default()
                },
                Arc::new(ManualClock::new(1_000_000)),
            ));
            let shared = SmShared::new(ks.clone());
            shared.set_apply_parallelism(parallelism).unwrap();
            // proposals of term 1, as the leader stamps them; one more that is never applied
            let write = |index: u64, term: u64, i: u64| {
                let mut e = entry(
                    index,
                    Cmd::Ops {
                        stamp: Stamp::new(ks.tick_in_flight(term), OriginId(7), 0),
                        now_ms: 1_000,
                        ops: vec![Op::Set {
                            key: Bytes::from(format!("k{i}")).into(),
                            value: Bytes::from_static(b"v").into(),
                            opts: SetOpts::new(),
                        }],
                    },
                );
                e.log_id.leader_id.term = term;
                e
            };
            // enough single-shard writes for a parallel run
            let batch: Vec<_> = (1..=40).map(|i| (write(i, 1, i), ())).collect();
            let lost = ks.tick_in_flight(1);
            assert!(ks.in_flight_floor().is_some_and(|f| f < lost));
            shared.apply_batch(batch, |(), _| {}).await;
            assert_eq!(ks.in_flight_floor(), Some(lost), "{parallelism:?}");
            // the first entry of term 2 (the new leader's blank one): the lost proposal of
            // term 1 can no longer be applied
            let mut blank = ops(41, vec![]);
            blank.payload = EntryPayload::Blank;
            blank.log_id.leader_id.term = 2;
            shared.apply_batch(vec![(blank, ())], |(), _| {}).await;
            assert_eq!(ks.in_flight_floor(), None, "{parallelism:?}");
        }
    }

    #[tokio::test]
    async fn runtime_parallelism_needs_a_multi_thread_runtime() {
        let (_, _, shared) = run(ApplyParallelism::Runtime(4), entries(1, 10)).await;
        assert!(shared.pool.get().is_none(), "nothing to run in parallel on");
    }
}
