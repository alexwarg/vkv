//! The Raft log store (in memory, or with a WAL on disk) and the state machine over a vkv
//! keyspace, with VKVRDB snapshots.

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
use std::sync::Arc;
use tokio::sync::broadcast;
use vkv_core::codec::{self, Dec};
use vkv_core::{Keyspace, OriginId, Stamp};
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
    pub fn last_purged(&self) -> Option<LogId> {
        self.inner.lock().last_purged
    }

    /// Drops the whole log but keeps the vote (a member must never vote twice in a term): the
    /// member then catches up from the leader's snapshot.
    pub fn reset_log(&self) -> std::io::Result<()> {
        let mut inner = self.inner.lock();
        inner.log.clear();
        inner.last_purged = None;
        inner.committed = None;
        if let Some(w) = &self.wal {
            w.lock()
                .checkpoint(&inner.vote, &None, None, std::iter::empty())?;
        }
        Ok(())
    }

    /// A log store backed by `dir/raft.wal`, with the state it held.
    pub fn open(dir: &std::path::Path, sync: crate::wal::WalSync) -> std::io::Result<Self> {
        let (wal, rec) = crate::wal::Wal::open(dir, sync)?;
        let wal = Arc::new(Mutex::new(wal));
        if let crate::wal::WalSync::Interval(every) = sync {
            // fsync in the background; ends when the store is dropped
            let weak = Arc::downgrade(&wal);
            std::thread::Builder::new()
                .name("vkv-wal-sync".into())
                .spawn(move || {
                    loop {
                        std::thread::sleep(every);
                        let Some(wal) = weak.upgrade() else { return };
                        let file = wal.lock().take_dirty();
                        drop(wal);
                        match file {
                            Ok(Some(f)) => {
                                if let Err(e) = f.sync_data() {
                                    tracing::error!(error = %e, "WAL sync failed");
                                }
                            }
                            Ok(None) => {}
                            Err(e) => tracing::error!(error = %e, "WAL sync failed"),
                        }
                    }
                })?;
        }
        Ok(Self {
            inner: Arc::new(Mutex::new(LogInner {
                last_purged: rec.last_purged,
                log: rec.log,
                committed: rec.committed,
                vote: rec.vote,
            })),
            wal: Some(wal),
        })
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
        let entries: Vec<_> = entries.into_iter().collect();
        if let Some(w) = &self.wal
            && let Err(e) = w.lock().append(&entries)
        {
            callback.io_completed(Err(io::Error::other(e.to_string())));
            return Err(e);
        }
        {
            let mut inner = self.inner.lock();
            for e in entries {
                inner.log.insert(e.log_id.index, e);
            }
        }
        callback.io_completed(Ok(()));
        Ok(())
    }

    async fn truncate_after(&mut self, last: Option<LogId>) -> Result<(), io::Error> {
        let from = last.map_or(0, |l| l.index + 1);
        if let Some(w) = &self.wal {
            w.lock().truncate(from)?;
        }
        let mut inner = self.inner.lock();
        let _ = inner.log.split_off(&from);
        Ok(())
    }

    async fn purge(&mut self, log_id: LogId) -> Result<(), io::Error> {
        let mut inner = self.inner.lock();
        inner.last_purged = Some(log_id);
        inner.log = inner.log.split_off(&(log_id.index + 1));
        if let Some(w) = &self.wal {
            w.lock().checkpoint(
                &inner.vote,
                &inner.committed,
                Some(&log_id),
                inner.log.values(),
            )?;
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

/// Shared between the state machine (owned by openraft) and the node API.
pub struct SmShared {
    pub ks: Arc<Keyspace>,
    state: Mutex<SmState>,
    pub events: broadcast::Sender<Event>,
    hook: Mutex<Option<EffectsHook>>,
    /// Where snapshots are written and loaded from (`persist`).
    dir: Option<SnapshotDir>,
}

impl std::fmt::Debug for SmShared {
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
        })
    }

    /// Loads the newest snapshot from the directory, if any: the state machine is then at its
    /// `last_applied`, and openraft re-applies the committed log after it. Returns its log id.
    pub fn load(&self) -> std::io::Result<Option<LogId>> {
        let Some(dir) = &self.dir else {
            return Ok(None);
        };
        let Some((path, _)) = dir.load_latest()? else {
            return Ok(None);
        };
        let data = std::fs::read(&path)?;
        let snap = decode_snapshot(&data).map_err(|e| std::io::Error::other(e.to_string()))?;
        let meta = snap
            .meta
            .clone()
            .ok_or_else(|| std::io::Error::other("snapshot without Raft metadata"))?;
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

/// A Raft snapshot is a VKVRDB file: the same bytes go over the wire and to disk.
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
            let data = encode_snapshot(&parts, &meta);
            drop(parts);
            self.shared.persist(&data)?;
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
        while let Some(item) = entries.next().await {
            let (entry, responder) = item?;
            let resp = match entry.payload {
                EntryPayload::Blank => Resp::Empty,
                EntryPayload::Normal(Cmd::Ops {
                    mut stamp,
                    now_ms,
                    ops,
                }) => {
                    // Concurrent proposals may land in the log in another order than the leader
                    // stamped them. Keep stamps increasing in log order (the same on every member),
                    // so a later write never carries an older stamp, which multi-master would
                    // order wrongly.
                    {
                        let mut st = self.shared.state.lock();
                        if stamp.hlc <= st.last_hlc {
                            stamp.hlc =
                                vkv_core::Hlc::new(st.last_hlc.wall, st.last_hlc.logical + 1);
                        }
                        st.last_hlc = stamp.hlc;
                    }
                    let (results, effects) = execute(&self.shared.ks, stamp, now_ms, ops);
                    self.shared.notify(effects, vec![], None);
                    Resp::Ops(results)
                }
                EntryPayload::Normal(Cmd::Remote {
                    from,
                    effects,
                    events,
                    resume,
                }) => {
                    if let Some(r) = resume {
                        self.shared.state.lock().mm_resume.insert(from.clone(), r);
                    }
                    // Another cluster's data: LWW / CRDT apply, the same on every member. The
                    // clocks follow, so later local stamps are newer.
                    let ks = &self.shared.ks;
                    if let Some(max) = effects.iter().map(|e| e.stamp().hlc).max() {
                        ks.restore_hlc(max);
                        let mut st = self.shared.state.lock();
                        st.last_hlc = st.last_hlc.max(max);
                    }
                    let changed: Vec<_> = effects.into_iter().filter(|e| ks.apply(e)).collect();
                    for (i, payload) in events.iter().enumerate() {
                        self.shared.push_event(Event {
                            index: entry.log_id.index,
                            sub: i as u32,
                            payload: payload.clone(),
                            global: true,
                        });
                    }
                    self.shared.notify(changed, events, Some(&from));
                    Resp::Empty
                }
                EntryPayload::Normal(Cmd::Gc {
                    boundary,
                    max_deleted,
                    timeout_us,
                    now_us,
                }) => Resp::Gc(self.shared.ks.mm_gc(
                    boundary,
                    max_deleted as usize,
                    timeout_us,
                    now_us,
                )),
                EntryPayload::Normal(Cmd::Event { payload, global }) => {
                    self.shared.push_event(Event {
                        index: entry.log_id.index,
                        sub: 0,
                        payload: payload.clone(),
                        global,
                    });
                    if global {
                        self.shared.notify(vec![], vec![payload], None);
                    }
                    Resp::Event(entry.log_id.index)
                }
                EntryPayload::Membership(m) => {
                    self.shared.state.lock().membership =
                        StoredMembership::new(Some(entry.log_id), m);
                    Resp::Empty
                }
            };
            self.shared.state.lock().last_applied = Some(entry.log_id);
            if let Some(r) = responder {
                r.send(resp);
            }
        }
        Ok(())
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
        let snap =
            decode_snapshot(&data).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
        self.shared.persist(&data)?;
        drop(data);
        let before = self.shared.state.lock().last_applied.map_or(0, |l| l.index);
        self.shared.restore(snap, meta.clone(), before);
        Ok(())
    }

    async fn get_current_snapshot(&mut self) -> Result<Option<Snapshot>, io::Error> {
        // A fresh snapshot of the applied state, at a later log id than the last one built:
        // it covers every purged entry as well. Runs on the state machine worker, so no apply
        // runs meanwhile and the copy matches `last_applied`.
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
        let data = encode_snapshot(&parts, &meta);
        drop(parts);
        Ok(Some(Snapshot {
            snapshot: Cursor::new(data),
            meta,
        }))
    }
}
