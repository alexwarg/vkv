//! In-memory Raft log store and the state machine over a vkv keyspace.

use crate::types::{Cmd, Member, NodeId, Op, OpResult, Resp, TypeConfig};
use bytes::Bytes;
use openraft::storage::{LogFlushed, LogState, RaftLogStorage, RaftStateMachine, Snapshot};
use openraft::{
    Entry, EntryPayload, LogId, OptionalSend, RaftLogReader, RaftSnapshotBuilder, SnapshotMeta,
    StorageError, StorageIOError, StoredMembership, Vote,
};
use parking_lot::Mutex;
use std::collections::{BTreeMap, VecDeque};
use std::fmt::Debug;
use std::io::Cursor;
use std::ops::RangeBounds;
use std::sync::Arc;
use tokio::sync::broadcast;
use vkv_core::codec::{self, Dec, Enc};
use vkv_core::{Keyspace, Stamp};

/// Events kept for subscribers that lag or rejoin (part of the snapshot).
pub const EVENTS_MAXLEN: usize = 10_000;

// --- log store ------------------------------------------------------------------------------

#[derive(Debug, Default)]
struct LogInner {
    last_purged: Option<LogId<NodeId>>,
    log: BTreeMap<u64, Entry<TypeConfig>>,
    committed: Option<LogId<NodeId>>,
    vote: Option<Vote<NodeId>>,
}

/// The Raft log and vote, in memory. Restarting means rejoining and receiving a snapshot from
/// the leader. There is no WAL yet.
#[derive(Debug, Clone, Default)]
pub struct LogStore {
    inner: Arc<Mutex<LogInner>>,
}

impl RaftLogReader<TypeConfig> for LogStore {
    async fn try_get_log_entries<RB: RangeBounds<u64> + Clone + Debug + OptionalSend>(
        &mut self,
        range: RB,
    ) -> Result<Vec<Entry<TypeConfig>>, StorageError<NodeId>> {
        Ok(self
            .inner
            .lock()
            .log
            .range(range)
            .map(|(_, e)| e.clone())
            .collect())
    }
}

impl RaftLogStorage<TypeConfig> for LogStore {
    type LogReader = Self;

    async fn get_log_state(&mut self) -> Result<LogState<TypeConfig>, StorageError<NodeId>> {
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

    async fn save_vote(&mut self, vote: &Vote<NodeId>) -> Result<(), StorageError<NodeId>> {
        self.inner.lock().vote = Some(*vote);
        Ok(())
    }

    async fn read_vote(&mut self) -> Result<Option<Vote<NodeId>>, StorageError<NodeId>> {
        Ok(self.inner.lock().vote)
    }

    async fn save_committed(
        &mut self,
        committed: Option<LogId<NodeId>>,
    ) -> Result<(), StorageError<NodeId>> {
        self.inner.lock().committed = committed;
        Ok(())
    }

    async fn read_committed(&mut self) -> Result<Option<LogId<NodeId>>, StorageError<NodeId>> {
        Ok(self.inner.lock().committed)
    }

    async fn append<I>(
        &mut self,
        entries: I,
        callback: LogFlushed<TypeConfig>,
    ) -> Result<(), StorageError<NodeId>>
    where
        I: IntoIterator<Item = Entry<TypeConfig>> + OptionalSend,
        I::IntoIter: OptionalSend,
    {
        {
            let mut inner = self.inner.lock();
            for e in entries {
                inner.log.insert(e.log_id.index, e);
            }
        }
        callback.log_io_completed(Ok(()));
        Ok(())
    }

    async fn truncate(&mut self, log_id: LogId<NodeId>) -> Result<(), StorageError<NodeId>> {
        let mut inner = self.inner.lock();
        let _ = inner.log.split_off(&log_id.index);
        Ok(())
    }

    async fn purge(&mut self, log_id: LogId<NodeId>) -> Result<(), StorageError<NodeId>> {
        let mut inner = self.inner.lock();
        inner.last_purged = Some(log_id);
        inner.log = inner.log.split_off(&(log_id.index + 1));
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
    last_applied: Option<LogId<NodeId>>,
    membership: StoredMembership<NodeId, Member>,
    events: VecDeque<Event>,
    snapshot: Option<(SnapshotMeta<NodeId, Member>, Vec<u8>)>,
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
}

impl std::fmt::Debug for SmShared {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SmShared").finish_non_exhaustive()
    }
}

impl SmShared {
    pub fn new(ks: Arc<Keyspace>) -> Arc<Self> {
        Arc::new(Self {
            ks,
            state: Mutex::new(SmState::default()),
            events: broadcast::channel(1024).0,
            hook: Mutex::new(None),
        })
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

    pub fn last_applied(&self) -> Option<LogId<NodeId>> {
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

/// A snapshot taken when openraft asked for a builder: consistent with `last_applied`.
pub struct Builder {
    shared: Arc<SmShared>,
    keyspace: vkv_core::Snapshot,
    events: Vec<Event>,
    last_applied: Option<LogId<NodeId>>,
    membership: StoredMembership<NodeId, Member>,
    last_hlc: vkv_core::Hlc,
    mm_resume: BTreeMap<String, (u64, u64)>,
}

const SNAPSHOT_VERSION: u8 = 3;

fn encode_snapshot(
    keyspace: &vkv_core::Snapshot,
    events: &[Event],
    last_hlc: vkv_core::Hlc,
    mm_resume: &BTreeMap<String, (u64, u64)>,
) -> Vec<u8> {
    let mut out = vec![SNAPSHOT_VERSION];
    codec::put_hlc(&mut out, last_hlc);
    out.varint(mm_resume.len() as u64);
    for (peer, (run, next)) in mm_resume {
        out.bytes(peer.as_bytes());
        out.varint(*run);
        out.varint(*next);
    }
    out.varint(events.len() as u64);
    for e in events {
        out.varint(e.index);
        out.varint(e.sub as u64);
        out.bytes(&e.payload);
        out.u8(e.global as u8);
    }
    out.varint(keyspace.len() as u64);
    let mut cursor = vkv_core::SnapshotCursor::default();
    while !cursor.is_done() {
        for (k, e) in keyspace.next_chunk(&mut cursor, 4096) {
            out.bytes(&k);
            codec::put_entry(&mut out, &e);
        }
    }
    out
}

type Decoded = (
    vkv_core::Hlc,
    BTreeMap<String, (u64, u64)>,
    Vec<Event>,
    Vec<(Bytes, vkv_core::Entry)>,
);

fn decode_snapshot(data: Vec<u8>) -> Result<Decoded, codec::DecodeError> {
    let mut d = Dec::new(Bytes::from(data));
    if d.u8()? != SNAPSHOT_VERSION {
        return Err(codec::DecodeError("snapshot version"));
    }
    let last_hlc = codec::get_hlc(&mut d)?;
    let n = d.varint()? as usize;
    let mut mm_resume = BTreeMap::new();
    for _ in 0..n {
        let peer = d.string()?;
        mm_resume.insert(peer, (d.varint()?, d.varint()?));
    }
    let n = d.varint()? as usize;
    let mut events = Vec::with_capacity(n.min(EVENTS_MAXLEN));
    for _ in 0..n {
        events.push(Event {
            index: d.varint()?,
            sub: d.varint()? as u32,
            payload: d.bytes()?,
            global: d.u8()? != 0,
        });
    }
    let n = d.varint()? as usize;
    let mut entries = Vec::with_capacity(n.min(1 << 20));
    for _ in 0..n {
        let k = d.bytes()?;
        entries.push((k, codec::get_entry(&mut d)?));
    }
    Ok((last_hlc, mm_resume, events, entries))
}

impl RaftSnapshotBuilder<TypeConfig> for Builder {
    async fn build_snapshot(&mut self) -> Result<Snapshot<TypeConfig>, StorageError<NodeId>> {
        let data = encode_snapshot(&self.keyspace, &self.events, self.last_hlc, &self.mm_resume);
        let mut st = self.shared.state.lock();
        st.snapshot_seq += 1;
        let meta = SnapshotMeta {
            last_log_id: self.last_applied,
            last_membership: self.membership.clone(),
            snapshot_id: format!(
                "{}-{}",
                self.last_applied.map_or(0, |l| l.index),
                st.snapshot_seq
            ),
        };
        st.snapshot = Some((meta.clone(), data.clone()));
        Ok(Snapshot {
            meta,
            snapshot: Box::new(Cursor::new(data)),
        })
    }
}

impl RaftStateMachine<TypeConfig> for StateMachine {
    type SnapshotBuilder = Builder;

    async fn applied_state(
        &mut self,
    ) -> Result<(Option<LogId<NodeId>>, StoredMembership<NodeId, Member>), StorageError<NodeId>>
    {
        let st = self.shared.state.lock();
        Ok((st.last_applied, st.membership.clone()))
    }

    async fn apply<I>(&mut self, entries: I) -> Result<Vec<Resp>, StorageError<NodeId>>
    where
        I: IntoIterator<Item = Entry<TypeConfig>> + OptionalSend,
        I::IntoIter: OptionalSend,
    {
        let mut out = Vec::new();
        for entry in entries {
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
            out.push(resp);
        }
        Ok(out)
    }

    async fn get_snapshot_builder(&mut self) -> Self::SnapshotBuilder {
        let st = self.shared.state.lock();
        Builder {
            shared: self.shared.clone(),
            keyspace: self.shared.ks.snapshot(),
            events: st.events.iter().cloned().collect(),
            last_applied: st.last_applied,
            membership: st.membership.clone(),
            last_hlc: st.last_hlc,
            mm_resume: st.mm_resume.clone(),
        }
    }

    async fn begin_receiving_snapshot(
        &mut self,
    ) -> Result<Box<Cursor<Vec<u8>>>, StorageError<NodeId>> {
        Ok(Box::new(Cursor::new(Vec::new())))
    }

    async fn install_snapshot(
        &mut self,
        meta: &SnapshotMeta<NodeId, Member>,
        snapshot: Box<Cursor<Vec<u8>>>,
    ) -> Result<(), StorageError<NodeId>> {
        let data = snapshot.into_inner();
        let (last_hlc, mm_resume, events, entries) = decode_snapshot(data.clone())
            .map_err(|e| StorageIOError::read_snapshot(Some(meta.signature()), &e))?;
        let ks = &self.shared.ks;
        let before = self.shared.state.lock().last_applied.map_or(0, |l| l.index);
        ks.flush_local();
        for (k, e) in entries {
            ks.restore_entry(k, e);
        }
        let mut st = self.shared.state.lock();
        st.last_applied = meta.last_log_id;
        st.last_hlc = last_hlc;
        st.mm_resume = mm_resume;
        st.membership = meta.last_membership.clone();
        // events the snapshot covers that this member's subscribers have not seen
        for e in events.iter().filter(|e| e.index > before) {
            self.shared.events.send(e.clone()).ok();
        }
        st.events = events.into();
        st.snapshot = Some((meta.clone(), data));
        Ok(())
    }

    async fn get_current_snapshot(
        &mut self,
    ) -> Result<Option<Snapshot<TypeConfig>>, StorageError<NodeId>> {
        Ok(self
            .shared
            .state
            .lock()
            .snapshot
            .as_ref()
            .map(|(meta, data)| Snapshot {
                meta: meta.clone(),
                snapshot: Box::new(Cursor::new(data.clone())),
            }))
    }
}
