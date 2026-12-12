//! The multi-master engine: a synchronous state machine (sans-IO). Messages come in through
//! [`Engine::on_msg`], go out through [`Engine::drain`]; [`Engine::poll`] does the periodic work.
//! The tokio driver in [`crate::driver`] runs it over `vkv-net`; the simulator in the tests runs
//! it over in-memory queues with injected faults.

use crate::msg::{Frame, FrameOp, FrameOps, Msg, effect_age};
use bytes::Bytes;
use std::collections::{BTreeMap, HashSet, VecDeque};
use std::sync::Arc;
use std::time::Duration;
use tracing::{debug, info, warn};
use vkv_core::{Effect, Hlc, Keyspace, OriginId, Scope, Snapshot, SnapshotCursor};

pub type PeerId = String;

/// Which of the two links of a peer pair.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Dir {
    /// I send my log to the peer.
    Out,
    /// The peer sends its log to me.
    In,
}

#[derive(Debug, Clone)]
pub struct MmConfig {
    /// This node's name, as the peers know it.
    pub node: String,
    /// The configured peers (both links are expected for each).
    pub peers: Vec<PeerId>,
    /// Forward frames received from one peer to the others (partial meshes, chains). Not needed
    /// in a full mesh, where every origin sends to everyone itself.
    pub forward: bool,
    /// Pass on what a snapshot merge changed, as my own frames, to the other peers. Without it,
    /// a write that reached only some peers before its origin restarted (without persistence)
    /// never reaches the rest in a mesh.
    pub republish_merges: bool,
    pub max_hops: u8,
    pub log_max_frames: usize,
    pub log_max_bytes: usize,
    /// Frames sent but not acked, per link.
    pub window: usize,
    pub batch: usize,
    pub snapshot_chunk: usize,
    /// Snapshot chunks sent but not acked, per link.
    pub snapshot_window: usize,
    pub heartbeat: Duration,
    pub dedupe_window: usize,
    pub gc_interval: Duration,
    pub max_deleted: usize,
    pub deleted_timeout: Duration,
    /// The run id (origin of my frames). Default: the keyspace's origin. A Raft leader uses a
    /// fresh one per leadership, so peers never resume a log another leader wrote.
    pub run: Option<OriginId>,
    /// Remote writes, snapshot merges and marker GC are not applied directly but handed out
    /// with [`Engine::drain_applies`]; acks follow [`Engine::applied`] (Raft: after commit).
    pub deferred: bool,
    /// Acked markers are removed in steps of this size: only markers older than the last
    /// boundary the watermark passed. Counters created on absent keys get that boundary as
    /// their epoch, so nodes agree on it.
    pub gc_bucket: Duration,
}

impl Default for MmConfig {
    fn default() -> Self {
        Self {
            node: "vkv".into(),
            peers: vec![],
            forward: false,
            republish_merges: true,
            max_hops: 8,
            log_max_frames: 1_000_000,
            log_max_bytes: 256 * 1024 * 1024,
            window: 4096,
            batch: 256,
            snapshot_chunk: 1000,
            snapshot_window: 8,
            heartbeat: Duration::from_millis(500),
            dedupe_window: 200_000,
            gc_interval: Duration::from_secs(1),
            max_deleted: 1_000_000,
            deleted_timeout: Duration::from_secs(24 * 3600),
            gc_bucket: Duration::from_secs(3600),
            run: None,
            deferred: false,
        }
    }
}

/// One frame of my log: kept small, the log holds up to `log_max_frames` of them.
struct LogEntry {
    frame: Arc<Frame>,
    floor: Hlc,
    /// The peer this frame came from, never sent back there: an index into `Engine::vias`
    /// plus one, 0 for my own writes.
    via: u32,
}

enum OutState {
    /// `Hello` sent, waiting for `Resume` or `NeedSnapshot`.
    Hello,
    Snapshot {
        snap: Snapshot,
        cursor: SnapshotCursor,
        unacked: usize,
        index: u64,
        ended: bool,
    },
    Streaming {
        /// Next log index to look at.
        next: u64,
        /// Indexes sent and not acked yet: the send window. Frames that came from the peer are
        /// skipped and never count, so a log full of them can't stall the link.
        inflight: VecDeque<u64>,
    },
}

struct OutLink {
    state: OutState,
    last_heartbeat_us: u64,
    /// The version of my summary this link has sent.
    summary_sent: u64,
}

enum InState {
    Hello,
    Merging {
        run: OriginId,
        applied: u64,
        /// Where to resume afterwards: before the snapshot index if I had not received
        /// everything before it. The snapshot may lack removed deletion markers, so those frames
        /// are replayed (harmless) instead of skipped.
        resume_from: u64,
    },
    Streaming {
        run: OriginId,
    },
}

#[derive(Default)]
struct Peer {
    out: Option<OutLink>,
    inl: Option<InState>,
    /// What I applied from this peer's log: its run id and the next index. Survives reconnects.
    resume: Option<(OriginId, u64)>,
    /// The next index of my log the peer has (from its acks). Survives reconnects.
    acked: Option<u64>,
    /// The oldest version the peer may still send me (from its heartbeats).
    send_floor: Option<Hlc>,
    /// Set when deletion markers this peer had not acked were removed (by `max_deleted` or the
    /// timeout): the newest such marker. A delete the peer missed this way may come back from
    /// it, as with the Valkey fork's capped key clocks. Cleared once the peer caught up.
    stale_floor: Option<Hlc>,
    /// Bumped on every in link: deferred acks of an older link are not sent.
    in_epoch: u64,
    /// The next `Hello` on my out link asks for a full snapshot merge.
    resync_out: bool,
    /// Answer the next `Hello` on my in link with `NeedSnapshot`.
    resync_in: bool,
    /// The sender's log start from its last `Hello`.
    hello_log_start: u64,
    /// The peer cluster's last summary.
    remote_summary: Option<Bytes>,
    stats: PeerStats,
}

/// Work for the driver in deferred mode (apply through Raft, ack after commit).
#[derive(Debug, Clone)]
pub enum Apply {
    /// Apply `effects` and deliver `events`, all from cluster `peer`. `resume` is the peer's
    /// log position once this is applied: store it with the data, so a new leader resumes the
    /// peer's log instead of asking for a snapshot.
    Remote {
        peer: PeerId,
        effects: Vec<Effect>,
        events: Vec<Bytes>,
        resume: Option<(OriginId, u64)>,
    },
    /// Run `Keyspace::mm_gc` with these arguments (on every member).
    Gc {
        boundary: Option<Hlc>,
        max_deleted: usize,
        timeout_us: u64,
        now_us: u64,
    },
}

/// What to do once an [`Apply`] is done.
#[derive(Debug)]
enum Then {
    Ack {
        peer: PeerId,
        epoch: u64,
        run: OriginId,
        next: u64,
        seen: Vec<(OriginId, u64)>,
    },
    ChunkAck {
        peer: PeerId,
        epoch: u64,
    },
    MergeEnd {
        peer: PeerId,
        epoch: u64,
    },
    Gc,
}

/// Per-peer counters.
#[derive(Debug, Clone, Default)]
pub struct PeerStats {
    pub frames_tx: u64,
    pub frames_rx: u64,
    pub acks_rx: u64,
    pub dropped_dedupe: u64,
    pub dropped_drift: u64,
    pub dropped_own: u64,
    pub merges: u64,
    pub merged_keys: u64,
    pub snapshots_sent: u64,
    pub link_ups_out: u64,
    pub link_ups_in: u64,
}

#[derive(Debug, Clone)]
pub struct PeerStatus {
    pub name: PeerId,
    /// `down | hello | snapshot | streaming`
    pub out: &'static str,
    /// `down | hello | merging | streaming`
    pub inl: &'static str,
    pub acked: Option<u64>,
    /// My log frames the peer has not acked.
    pub lag_frames: u64,
    /// Age of the oldest frame the peer has not acked (µs), from its HLC.
    pub lag_us: u64,
    pub stale_floor: Option<Hlc>,
    pub send_floor: Option<Hlc>,
    /// The peer cluster's own summary, as it sent it (opaque here; JSON from `vkv`).
    pub remote_summary: Option<Bytes>,
    pub stats: PeerStats,
}

#[derive(Debug, Clone)]
pub struct MmStatus {
    pub origin: OriginId,
    pub seq: u64,
    pub log_start: u64,
    pub log_end: u64,
    pub log_bytes: usize,
    pub watermark: Option<Hlc>,
    pub peers: Vec<PeerStatus>,
    pub gc_acked: u64,
    pub gc_limit: u64,
    pub gc_timeout: u64,
    /// Snapshot entries skipped because their deletion marker was already removed here.
    pub snapshot_skipped: u64,
}

/// The multi-master state of one node.
pub struct Engine {
    config: MmConfig,
    ks: Arc<Keyspace>,
    origin: OriginId,
    seq: u64,
    log: VecDeque<LogEntry>,
    /// The peers frames in my log came from (`LogEntry::via`). Only grows: one per peer ever.
    vias: Vec<PeerId>,
    /// Index of `log[0]`. Indexes start at 1.
    log_start: u64,
    log_bytes: usize,
    peers: BTreeMap<PeerId, Peer>,
    seen: HashSet<(OriginId, u64)>,
    seen_order: VecDeque<(OriginId, u64)>,
    outbox: Vec<(PeerId, Dir, Msg)>,
    closes: Vec<(PeerId, Dir)>,
    last_gc_us: u64,
    gc_totals: (u64, u64, u64),
    /// A marker GC in progress (not deferred), advanced by [`Engine::gc_step`].
    gc_run: Option<vkv_core::GcRun>,
    applies: Vec<(u64, Apply)>,
    pending: VecDeque<(u64, Then)>,
    next_apply: u64,
    events_out: Vec<Bytes>,

    /// My summary for peers, with a version.
    summary: (u64, Option<Bytes>),
    snapshot_skipped: u64,
}

/// The newest version an entry carries (for counters: the last update of any part).
/// A frame's offset in the log, `usize::MAX` if it cannot be one: never a wrapped small one.
fn offset(v: u64) -> usize {
    usize::try_from(v).unwrap_or(usize::MAX)
}

/// A via index, 1-based (0: none).
fn via_index(i: usize) -> u32 {
    u32::try_from(i + 1).expect("fewer than 2^32 peers")
}

fn effect_age_of(entry: &vkv_core::Entry) -> Hlc {
    entry
        .to_effects()
        .iter()
        .map(effect_age)
        .max()
        .unwrap_or(entry.stamp.hlc)
}

/// The HLC right before `h`.
fn prev(h: Hlc) -> Hlc {
    match (h.wall, h.logical) {
        (0, 0) => Hlc::ZERO,
        (w, 0) => Hlc::new(w - 1, u32::MAX),
        (w, l) => Hlc::new(w, l - 1),
    }
}

impl Engine {
    /// `ks` must keep deletion markers. The engine's origin is the keyspace's origin.
    ///
    /// # Panics
    ///
    /// If `ks` does not keep deletion markers (`Config::keep_deleted`).
    pub fn new(config: MmConfig, ks: Arc<Keyspace>) -> Self {
        assert!(
            ks.config().keep_deleted,
            "multi-master needs deletion markers (keep_deleted)"
        );
        let peers = config
            .peers
            .iter()
            .map(|p| (p.clone(), Peer::default()))
            .collect();
        Self {
            origin: config.run.unwrap_or(ks.config().origin),
            config,
            ks,
            seq: 0,
            log: VecDeque::new(),
            vias: Vec::new(),
            log_start: 1,
            log_bytes: 0,
            peers,
            seen: HashSet::new(),
            seen_order: VecDeque::new(),
            outbox: Vec::new(),
            closes: Vec::new(),
            last_gc_us: 0,
            gc_totals: (0, 0, 0),
            gc_run: None,
            applies: Vec::new(),
            pending: VecDeque::new(),
            next_apply: 0,
            events_out: Vec::new(),

            snapshot_skipped: 0,
            summary: (0, None),
        }
    }

    pub fn keyspace(&self) -> &Arc<Keyspace> {
        &self.ks
    }

    pub fn config(&self) -> &MmConfig {
        &self.config
    }

    fn log_end(&self) -> u64 {
        self.log_start + self.log.len() as u64
    }

    fn now_us(&self) -> u64 {
        self.ks.clock().now_us()
    }

    /// Messages to send, as `(peer, link, message)`.
    pub fn drain(&mut self) -> Vec<(PeerId, Dir, Msg)> {
        std::mem::take(&mut self.outbox)
    }

    /// Links the driver must close (and reconnect, for out links).
    pub fn drain_closes(&mut self) -> Vec<(PeerId, Dir)> {
        std::mem::take(&mut self.closes)
    }

    fn send(&mut self, peer: &str, dir: Dir, msg: Msg) {
        self.outbox.push((peer.to_string(), dir, msg));
    }

    /// Changes the marker limit at runtime (e.g. raised after a degraded period).
    pub fn set_max_deleted(&mut self, max: usize) {
        self.config.max_deleted = max;
    }

    pub fn add_peer(&mut self, peer: PeerId) {
        if !self.config.peers.contains(&peer) {
            self.config.peers.push(peer.clone());
        }
        self.peers.entry(peer).or_default();
    }

    pub fn remove_peer(&mut self, peer: &str) {
        self.config.peers.retain(|p| p != peer);
        self.peers.remove(peer);
    }

    fn mark_seen(&mut self, key: (OriginId, u64)) -> bool {
        if !self.seen.insert(key) {
            return false;
        }
        self.seen_order.push_back(key);
        while self.seen_order.len() > self.config.dedupe_window {
            if let Some(old) = self.seen_order.pop_front() {
                self.seen.remove(&old);
            }
        }
        true
    }

    fn append(&mut self, frame: Arc<Frame>, via: Option<&str>) {
        let via = match via {
            None => 0,
            Some(peer) => {
                if let Some(i) = self.vias.iter().position(|v| v == peer) {
                    via_index(i)
                } else {
                    self.vias.push(peer.to_string());
                    via_index(self.vias.len() - 1)
                }
            }
        };
        self.log_bytes += frame.encoded_len_hint();
        let floor = frame.lww_floor();
        self.log.push_back(LogEntry { frame, floor, via });
        while self.log.len() > self.config.log_max_frames
            || self.log_bytes > self.config.log_max_bytes
        {
            if let Some(e) = self.log.pop_front() {
                self.log_bytes -= e.frame.encoded_len_hint();
                self.log_start += 1;
            }
        }
    }

    /// `LogEntry::via` of frames from `peer`; one no entry has if none came from it.
    fn via_of(&self, peer: &str) -> u32 {
        self.vias
            .iter()
            .position(|v| v == peer)
            .map_or(u32::MAX, via_index)
    }

    /// Replicates the effects of a local write. Only `Scope::Global` crosses clusters.
    pub fn submit(&mut self, effects: impl IntoIterator<Item = Effect>) {
        self.submit_from(effects, vec![], None);
    }

    /// Replicates effects and events; with `via`, they came from that peer and are not sent
    /// back there (merged or forwarded data).
    pub fn submit_from(
        &mut self,
        effects: impl IntoIterator<Item = Effect>,
        events: Vec<Bytes>,
        via: Option<&str>,
    ) {
        let ops: FrameOps = effects
            .into_iter()
            .filter(|e| e.scope == Scope::Global)
            .map(FrameOp::from)
            .collect();
        if ops.is_empty() && events.is_empty() {
            return;
        }
        self.seq += 1;
        let frame = Arc::new(Frame {
            origin: self.origin,
            seq: self.seq,
            hlc: self.ks.hlc(),
            hops: 0,
            ops,
            events,
        });
        // not marked seen: my own frames are dropped by their origin when they come back
        self.append(frame, via);
    }

    /// Publishes an event to the other clusters (`Scope::Global` events).
    pub fn submit_event(&mut self, payload: Bytes) {
        self.submit_from([], vec![payload], None);
    }

    /// Events received from other clusters (non-deferred mode), for local subscribers.
    pub fn drain_events(&mut self) -> Vec<Bytes> {
        std::mem::take(&mut self.events_out)
    }

    /// Deferred mode: work to apply (in order), each followed by [`Engine::applied`].
    pub fn drain_applies(&mut self) -> Vec<(u64, Apply)> {
        std::mem::take(&mut self.applies)
    }

    /// Sets the summary sent to every peer (on each new link and whenever it changes).
    pub fn set_summary(&mut self, summary: Bytes) {
        if self.summary.1.as_ref() != Some(&summary) {
            self.summary = (self.summary.0 + 1, Some(summary));
        }
    }

    /// Sets where I am in `peer`'s log, e.g. from the Raft state when becoming leader, so the
    /// peer resumes instead of sending a snapshot.
    pub fn restore_resume(&mut self, peer: &str, run: OriginId, next: u64) {
        if let Some(p) = self.peers.get_mut(peer) {
            p.resume = Some((run, next));
        }
    }

    /// Where I am in each peer's log: everything before it is applied to the keyspace. Read
    /// before taking a snapshot, so the snapshot holds at least that much.
    pub fn resume_positions(&self) -> Vec<(PeerId, OriginId, u64)> {
        self.peers
            .iter()
            .filter_map(|(name, p)| p.resume.map(|(run, next)| (name.clone(), run, next)))
            .collect()
    }

    pub fn applies_empty(&self) -> bool {
        self.applies.is_empty()
    }

    fn defer(&mut self, apply: Apply, then: Then) {
        self.next_apply += 1;
        self.applies.push((self.next_apply, apply));
        self.pending.push_back((self.next_apply, then));
    }

    /// Deferred mode: `id` was applied (`Ok`, with the GC stats for a `Gc`) or failed (`Err`:
    /// the peer's in link is closed, so it resends from its last ack).
    pub fn applied(&mut self, id: u64, result: Result<Option<vkv_core::GcStats>, ()>) {
        let Some(pos) = self.pending.iter().position(|(i, _)| *i == id) else {
            return;
        };
        let (_, then) = self.pending.remove(pos).expect("found");
        let current = |e: &Engine, peer: &str, epoch: u64| {
            e.peers
                .get(peer)
                .is_some_and(|p| p.in_epoch == epoch && p.inl.is_some())
        };
        match (then, result) {
            (Then::Gc, Ok(Some(st))) => self.on_gc(st),
            (
                Then::Ack {
                    peer,
                    epoch,
                    run,
                    next,
                    seen,
                },
                Ok(_),
            ) if current(self, &peer, epoch) => {
                for k in seen {
                    self.mark_seen(k);
                }
                if let Some(p) = self.peers.get_mut(&peer) {
                    p.resume = Some((run, next));
                }
                self.send(&peer, Dir::In, Msg::Ack { next });
            }
            (Then::ChunkAck { peer, epoch }, Ok(_)) if current(self, &peer, epoch) => {
                self.send(&peer, Dir::In, Msg::ChunkAck);
            }
            (Then::MergeEnd { peer, epoch }, Ok(_)) if current(self, &peer, epoch) => {
                self.finish_merge(&peer);
            }
            (
                Then::Ack { peer, epoch, .. }
                | Then::ChunkAck { peer, epoch }
                | Then::MergeEnd { peer, epoch },
                Err(()),
            ) if current(self, &peer, epoch) => {
                warn!(
                    peer,
                    "applying remote data failed: closing the link, the peer resends"
                );
                self.link_down(&peer, Dir::In);
                self.closes.push((peer, Dir::In));
            }
            // a GC without stats or that failed: nothing to do; an older link: applied, but
            // not acked
            _ => {}
        }
    }

    /// Appends effects that came from `via` (not as frames) to my log, with their stamps.
    fn republish(&mut self, ops: Vec<Effect>, via: &str) {
        let ops: Vec<Effect> = ops
            .into_iter()
            .filter(|e| e.scope == Scope::Global)
            .collect();
        for chunk in ops.chunks(self.config.batch.max(1)) {
            self.seq += 1;
            let frame = Arc::new(Frame {
                origin: self.origin,
                seq: self.seq,
                hlc: self.ks.hlc(),
                hops: 0,
                ops: chunk.iter().cloned().map(FrameOp::from).collect(),
                events: vec![],
            });
            self.append(frame, Some(via));
        }
    }

    pub fn link_up(&mut self, peer: &str, dir: Dir) {
        let Some(p) = self.peers.get_mut(peer) else {
            warn!(
                peer,
                "link from a peer that is not configured for multi-master"
            );
            return;
        };
        match dir {
            Dir::Out => {
                p.stats.link_ups_out += 1;
                p.out = Some(OutLink {
                    state: OutState::Hello,
                    last_heartbeat_us: 0,
                    summary_sent: 0,
                });
                let full = std::mem::take(&mut p.resync_out);
                let hello = Msg::Hello {
                    node: self.config.node.clone(),
                    run: self.origin,
                    log_start: self.log_start,
                    log_end: self.log_end(),
                    full,
                };
                self.send(peer, Dir::Out, hello);
            }
            Dir::In => {
                p.stats.link_ups_in += 1;
                p.in_epoch += 1;
                p.inl = Some(InState::Hello);
            }
        }
    }

    pub fn link_down(&mut self, peer: &str, dir: Dir) {
        if let Some(p) = self.peers.get_mut(peer) {
            match dir {
                Dir::Out => p.out = None,
                Dir::In => p.inl = None,
            }
        }
    }

    pub fn is_link_up(&self, peer: &str, dir: Dir) -> bool {
        self.peers.get(peer).is_some_and(|p| match dir {
            Dir::Out => p.out.is_some(),
            Dir::In => p.inl.is_some(),
        })
    }

    /// Handles a message from `peer` on link `dir`. A protocol error closes the link: the
    /// driver drops it and reconnects.
    pub fn on_msg(&mut self, peer: &str, dir: Dir, msg: Msg) -> Result<(), &'static str> {
        if !self.peers.contains_key(peer) {
            return Err("unknown peer");
        }
        match dir {
            Dir::In => self.on_in(peer, msg),
            Dir::Out => self.on_out(peer, msg),
        }
    }

    fn on_out(&mut self, peer: &str, msg: Msg) -> Result<(), &'static str> {
        let log_start = self.log_start;
        let log_end = self.log_end();
        let p = self.peers.get_mut(peer).expect("checked");
        let Some(out) = p.out.as_mut() else {
            return Err("out link is down");
        };
        match (msg, &mut out.state) {
            (Msg::Resume { from }, _) if from >= log_start && from <= log_end => {
                out.state = OutState::Streaming {
                    next: from,
                    inflight: VecDeque::new(),
                };
                // the peer has everything before `from`
                p.acked = Some(from);
                Ok(())
            }
            (Msg::Resume { .. }, _) | (Msg::NeedSnapshot, OutState::Hello) => {
                // the peer needs (or would need) frames I no longer have: send a snapshot.
                // The index is read before the shards are cloned, so no write falls in between.
                let index = log_end;
                let snap = self.ks.snapshot();
                let entries = snap.len() as u64;
                p.stats.snapshots_sent += 1;
                out.state = OutState::Snapshot {
                    snap,
                    cursor: SnapshotCursor::default(),
                    unacked: 0,
                    index,
                    ended: false,
                };
                debug!(peer, entries, index, "sending snapshot");
                self.send(peer, Dir::Out, Msg::SnapshotBegin { index, entries });
                Ok(())
            }
            (Msg::ChunkAck, OutState::Snapshot { unacked, .. }) => {
                *unacked = unacked.saturating_sub(1);
                Ok(())
            }
            (Msg::Ack { next }, OutState::Streaming { inflight, .. }) => {
                while inflight.front().is_some_and(|i| *i < next) {
                    inflight.pop_front();
                }
                p.acked = Some(p.acked.map_or(next, |a| a.max(next)));
                p.stats.acks_rx += 1;
                Ok(())
            }
            _ => Err("unexpected message on out link"),
        }
    }

    fn on_in(&mut self, peer: &str, msg: Msg) -> Result<(), &'static str> {
        let p = self.peers.get_mut(peer).expect("checked");
        let Some(state) = p.inl.as_mut() else {
            return Err("in link is down");
        };
        match (msg, state) {
            (
                Msg::Hello {
                    node,
                    run,
                    log_start,
                    log_end,
                    full,
                },
                InState::Hello,
            ) => {
                if node != peer {
                    return Err("peer name mismatch");
                }
                p.inl = Some(InState::Streaming { run });
                p.hello_log_start = log_start;
                let full = full || std::mem::take(&mut p.resync_in);
                match p.resume {
                    _ if full => self.send(peer, Dir::In, Msg::NeedSnapshot),
                    Some((r, next)) if r == run && next >= log_start && next <= log_end => {
                        self.send(peer, Dir::In, Msg::Resume { from: next });
                    }
                    // new run (restart), or too far behind: full snapshot
                    _ => self.send(peer, Dir::In, Msg::NeedSnapshot),
                }
                Ok(())
            }
            (Msg::SnapshotBegin { index, entries }, InState::Streaming { run }) => {
                let run = *run;
                debug!(peer, entries, "merging snapshot");
                let resume_from = match p.resume {
                    Some((r, next)) if r == run && next >= p.hello_log_start => next.min(index),
                    _ => index,
                };
                p.inl = Some(InState::Merging {
                    run,
                    applied: 0,
                    resume_from,
                });
                Ok(())
            }
            (Msg::SnapshotChunk(entries), InState::Merging { applied, .. }) => {
                let mut changed = Vec::new();
                let boundary = self.ks.gc_boundary();
                let deferred = self.config.deferred;
                let mut effects = Vec::new();
                for entry in entries {
                    if entry.scope != Scope::Global {
                        continue;
                    }
                    // a clock far ahead is not taken over; the entry is still merged
                    self.ks.observe(entry.stamp.hlc).ok();
                    // A marker older than my GC boundary was removed here: an entry older than it
                    // for a key I don't have was deleted, not missed (snapshot skip).
                    if effect_age_of(&entry) < boundary && self.ks.entry(entry.key()).is_none() {
                        self.snapshot_skipped += 1;
                        continue;
                    }
                    if deferred {
                        effects.extend(entry.to_effects());
                        continue;
                    }
                    for effect in entry.to_effects() {
                        if self.ks.apply(&effect) {
                            *applied += 1;
                            changed.push(effect);
                        }
                    }
                }
                if deferred {
                    *applied += effects.len() as u64;
                }
                // Merged entries are not in the sender's frames, so peers that only reach the
                // sender through me (forwarding), or whose copy of a write died with a restarted
                // origin (mesh), would miss them: pass them on as my own frames.
                if (self.config.forward || self.config.republish_merges) && !changed.is_empty() {
                    self.republish(changed, peer);
                }
                if deferred {
                    // applied through Raft; what changed comes back via `submit_from` (republish)
                    let epoch = self.peers[peer].in_epoch;
                    self.defer(
                        Apply::Remote {
                            peer: peer.to_string(),
                            effects,
                            events: vec![],
                            resume: None,
                        },
                        Then::ChunkAck {
                            peer: peer.to_string(),
                            epoch,
                        },
                    );
                } else {
                    self.send(peer, Dir::In, Msg::ChunkAck);
                }
                Ok(())
            }
            (Msg::SnapshotEnd, InState::Merging { .. }) => {
                if self.config.deferred {
                    // after the chunks before it are committed
                    let epoch = p.in_epoch;
                    let resume = match &p.inl {
                        Some(InState::Merging {
                            run, resume_from, ..
                        }) => Some((*run, *resume_from)),
                        _ => None,
                    };
                    self.defer(
                        Apply::Remote {
                            peer: peer.to_string(),
                            effects: vec![],
                            events: vec![],
                            resume,
                        },
                        Then::MergeEnd {
                            peer: peer.to_string(),
                            epoch,
                        },
                    );
                } else {
                    self.finish_merge(peer);
                }
                Ok(())
            }
            (Msg::Frames(frames), InState::Streaming { run }) if self.config.deferred => {
                let run = *run;
                let mut next = p.resume.filter(|(r, _)| *r == run).map_or(0, |(_, n)| n);
                let epoch = p.in_epoch;
                // frames still being applied count as received
                for (_, then) in &self.pending {
                    if let Then::Ack {
                        peer: tp,
                        run: tr,
                        next: tn,
                        epoch: te,
                        ..
                    } = then
                        && tp == peer
                        && *tr == run
                        && *te == epoch
                    {
                        next = next.max(*tn);
                    }
                }
                let mut effects = Vec::new();
                let mut events = Vec::new();
                let mut seen = Vec::new();
                let p = self.peers.get_mut(peer).expect("checked");
                let mut stats = std::mem::take(&mut p.stats);
                for (index, frame) in frames {
                    if index < next {
                        continue;
                    }
                    next = index + 1;
                    stats.frames_rx += 1;
                    if frame.origin == self.origin {
                        stats.dropped_own += 1;
                        continue;
                    }
                    if self.seen.contains(&(frame.origin, frame.seq)) {
                        stats.dropped_dedupe += 1;
                        continue;
                    }
                    seen.push((frame.origin, frame.seq));
                    if self.ks.observe(frame.hlc).is_err() {
                        warn!(peer, origin = %frame.origin, hlc = %frame.hlc, "dropping frame: HLC too far ahead");
                        stats.dropped_drift += 1;
                        continue;
                    }
                    effects.extend(
                        frame
                            .ops
                            .iter()
                            .filter(|op| op.scope() == Scope::Global)
                            .map(FrameOp::to_effect),
                    );
                    events.extend(frame.events.iter().cloned());
                }
                self.peers.get_mut(peer).expect("checked").stats = stats;
                self.defer(
                    Apply::Remote {
                        peer: peer.to_string(),
                        effects,
                        events,
                        resume: Some((run, next)),
                    },
                    Then::Ack {
                        peer: peer.to_string(),
                        epoch,
                        run,
                        next,
                        seen,
                    },
                );
                Ok(())
            }
            (Msg::Frames(frames), InState::Streaming { run }) => {
                let run = *run;
                let mut next = p.resume.filter(|(r, _)| *r == run).map_or(0, |(_, n)| n);
                let mut forward = Vec::new();
                let mut stats = std::mem::take(&mut p.stats);
                for (index, frame) in frames {
                    if index < next {
                        continue;
                    }
                    next = index + 1;
                    stats.frames_rx += 1;
                    if frame.origin == self.origin {
                        stats.dropped_own += 1;
                        continue;
                    }
                    if !self.mark_seen((frame.origin, frame.seq)) {
                        stats.dropped_dedupe += 1;
                        continue;
                    }
                    if self.ks.observe(frame.hlc).is_err() {
                        warn!(peer, origin = %frame.origin, hlc = %frame.hlc, "dropping frame: HLC too far ahead");
                        stats.dropped_drift += 1;
                        continue;
                    }
                    for op in frame.ops.iter().filter(|op| op.scope() == Scope::Global) {
                        self.ks.apply(&op.to_effect());
                    }
                    self.events_out.extend(frame.events.iter().cloned());
                    if self.config.forward && frame.hops < self.config.max_hops {
                        let mut f = (*frame).clone();
                        f.hops += 1;
                        forward.push(Arc::new(f));
                    }
                }
                let p = self.peers.get_mut(peer).expect("checked");
                p.stats = stats;
                p.resume = Some((run, next));
                for f in forward {
                    self.append(f, Some(peer));
                }
                self.send(peer, Dir::In, Msg::Ack { next });
                Ok(())
            }
            (Msg::Heartbeat { send_floor }, _) => {
                p.send_floor = Some(send_floor);
                Ok(())
            }
            (Msg::Summary(s), _) => {
                p.remote_summary = Some(s);
                Ok(())
            }
            _ => Err("unexpected message on in link"),
        }
    }

    /// Ends a snapshot merge from `peer`: resume its log.
    fn finish_merge(&mut self, peer: &str) {
        let Some(p) = self.peers.get_mut(peer) else {
            return;
        };
        let Some(InState::Merging {
            run,
            applied,
            resume_from,
        }) = p.inl.take()
        else {
            return;
        };
        p.stats.merges += 1;
        p.stats.merged_keys += applied;
        p.resume = Some((run, resume_from));
        p.inl = Some(InState::Streaming { run });
        info!(peer, changed = applied, "multi-master snapshot merge done");
        self.send(peer, Dir::In, Msg::Resume { from: resume_from });
    }

    /// The oldest version I may still send to `peer`: my unacked frames, future local writes
    /// (no older than now, or than a stamp handed out but not applied yet, e.g. a Raft proposal),
    /// and, when forwarding, whatever the other peers may still send me.
    fn send_floor(&self, peer: &str) -> Hlc {
        // Until I have merged (or resumed) every other peer's state since I started, a merge
        // may still bring entries of any age that I pass on as my own frames (republished
        // merges): promise nothing. A promise broken that way lets the peer remove a deletion
        // marker that such an older entry then gets past.
        if self
            .peers
            .iter()
            .any(|(name, other)| name != peer && other.resume.is_none())
        {
            return Hlc::ZERO;
        }
        // `now` before the stamps in flight: a write stamped after that read is not older
        let now = Hlc::new(self.now_us(), 0);
        let mut floor = self.ks.in_flight_floor().map_or(now, |f| f.min(now));
        let p = &self.peers[peer];
        let from = p.acked.unwrap_or(self.log_start).max(self.log_start);
        let via = self.via_of(peer);
        for e in self.log.iter().skip(offset(from - self.log_start)) {
            if e.via != via {
                floor = floor.min(e.floor);
            }
        }
        if self.config.forward {
            for (name, other) in &self.peers {
                if name != peer {
                    floor = floor.min(other.send_floor.unwrap_or(Hlc::ZERO));
                }
            }
        }
        floor
    }

    /// Causally stable watermark: every peer has acked my frames up to it and will
    /// not send me anything older. `None` without peers.
    pub fn watermark(&self) -> Option<Hlc> {
        if self.peers.is_empty() {
            return None;
        }
        let mut w = Hlc::new(self.now_us(), 0);
        for (name, p) in &self.peers {
            if p.acked.is_none() || p.send_floor.is_none() {
                return Some(Hlc::ZERO);
            }
            w = w
                .min(self.send_floor(name))
                .min(p.send_floor.unwrap_or(Hlc::ZERO));
        }
        Some(prev(w))
    }

    /// Periodic work: frames, snapshot chunks, heartbeats, marker GC.
    pub fn poll(&mut self) {
        let now = self.now_us();
        let names: Vec<PeerId> = self.peers.keys().cloned().collect();
        for name in &names {
            self.poll_out(name, now);
        }
        self.gc_step();
        if now.saturating_sub(self.last_gc_us)
            >= u64::try_from(self.config.gc_interval.as_micros()).unwrap_or(u64::MAX)
        {
            self.last_gc_us = now;
            self.gc();
        }
    }

    fn poll_out(&mut self, name: &str, now: u64) {
        let log_start = self.log_start;
        let log_end = self.log_end();
        let heartbeat_due = self.peers[name].out.as_ref().is_some_and(|o| {
            matches!(o.state, OutState::Streaming { .. })
                && now.saturating_sub(o.last_heartbeat_us)
                    >= u64::try_from(self.config.heartbeat.as_micros()).unwrap_or(u64::MAX)
        });
        let send_floor = heartbeat_due.then(|| self.send_floor(name));
        let config = self.config.clone();
        let (summary_ver, summary) = (self.summary.0, self.summary.1.clone());
        let via = self.via_of(name);
        let p = self.peers.get_mut(name).expect("exists");
        let Some(out) = p.out.as_mut() else { return };
        let mut msgs = Vec::new();
        if summary_ver != out.summary_sent
            && let Some(s) = summary
        {
            out.summary_sent = summary_ver;
            msgs.push(Msg::Summary(s));
        }
        match &mut out.state {
            OutState::Hello => {}
            OutState::Snapshot {
                snap,
                cursor,
                unacked,
                index,
                ended,
            } => {
                while !*ended && *unacked < config.snapshot_window {
                    // only Global data crosses clusters
                    let chunk: Vec<_> = snap
                        .next_chunk(cursor, config.snapshot_chunk)
                        .into_iter()
                        .filter(|e| e.scope == Scope::Global)
                        .collect();
                    if !chunk.is_empty() {
                        *unacked += 1;
                        msgs.push(Msg::SnapshotChunk(chunk));
                    }
                    if cursor.is_done() {
                        *ended = true;
                        msgs.push(Msg::SnapshotEnd);
                        debug!(peer = name, index = *index, "snapshot sent");
                    }
                }
            }
            OutState::Streaming { next, inflight } => {
                if *next < log_start {
                    // the log was trimmed past this peer while streaming: reconnect, which
                    // ends in a snapshot
                    p.out = None;
                    self.outbox
                        .retain(|(n, d, _)| !(n == name && *d == Dir::Out));
                    self.closes.push((name.to_string(), Dir::Out));
                    return;
                }
                while *next < log_end && inflight.len() < config.window {
                    let mut batch = Vec::new();
                    while *next < log_end
                        && batch.len() < config.batch
                        && inflight.len() < config.window
                    {
                        let e = &self.log[offset(*next - log_start)];
                        if e.via != via {
                            batch.push((*next, e.frame.clone()));
                            inflight.push_back(*next);
                        }
                        *next += 1;
                    }
                    if !batch.is_empty() {
                        p.stats.frames_tx += batch.len() as u64;
                        msgs.push(Msg::Frames(batch));
                    }
                }
                if let Some(send_floor) = send_floor {
                    out.last_heartbeat_us = now;
                    msgs.push(Msg::Heartbeat { send_floor });
                }
            }
        }
        for m in msgs {
            self.send(name, Dir::Out, m);
        }
    }

    /// Removes deletion markers: acked by every peer (watermark), or by `max_deleted` / timeout.
    /// Peers that had not acked removed markers get a watermark-merge floor.
    pub fn gc(&mut self) {
        // markers older than the last bucket boundary the watermark passed
        let bucket = (u64::try_from(self.config.gc_bucket.as_micros()).unwrap_or(u64::MAX)).max(1);
        let boundary = self
            .watermark()
            .map(|w| Hlc::new(w.wall / bucket * bucket, 0));
        let (max_deleted, timeout_us, now_us) = (
            self.config.max_deleted,
            u64::try_from(self.config.deleted_timeout.as_micros()).unwrap_or(u64::MAX),
            self.now_us(),
        );
        if self.config.deferred {
            if !self.pending.iter().any(|(_, t)| matches!(t, Then::Gc)) {
                self.defer(
                    Apply::Gc {
                        boundary,
                        max_deleted,
                        timeout_us,
                        now_us,
                    },
                    Then::Gc,
                );
            }
        } else if self.gc_run.is_none() {
            let run = self
                .ks
                .mm_gc_start(boundary, max_deleted, timeout_us, now_us);
            self.gc_run = Some(run);
            self.gc_step();
        }
    }

    /// Whether a marker GC is in progress ([`Engine::gc_step`]).
    pub fn gc_running(&self) -> bool {
        self.gc_run.is_some()
    }

    /// Advances a running marker GC by one step of [`vkv_core::STEP`] markers. The driver calls
    /// it with the engine unlocked and a yield in between, so a large GC holds neither the lock
    /// nor the worker for its whole length. Remote data merged between steps is fine: a step
    /// re-checks each marker, and the counter horizon is raised per step. `true` while steps
    /// are left.
    pub fn gc_step(&mut self) -> bool {
        let Some(run) = &mut self.gc_run else {
            return false;
        };
        if !run.step(&self.ks, vkv_core::STEP) {
            return true;
        }
        let st = run.stats();
        self.gc_run = None;
        self.on_gc(st);
        false
    }

    fn on_gc(&mut self, st: vkv_core::GcStats) {
        self.gc_totals.0 += st.acked as u64;
        self.gc_totals.1 += st.limit as u64;
        self.gc_totals.2 += st.timeout as u64;
        if let Some(floor) = st.unacked_floor {
            // Markers went before every peer had them: deletes may come back. Resync with every
            // peer (two-way full merges, once it has caught up), so all nodes end up with the same
            // state even then. A peer that is behind is also reported stale.
            let names: Vec<PeerId> = self.peers.keys().cloned().collect();
            for name in names {
                let behind = self.peer_watermark(&name) < floor;
                let p = self.peers.get_mut(&name).expect("exists");
                if behind {
                    warn!(peer = name, %floor, "deletion markers removed before the peer acked them: peer is stale");
                }
                if p.stale_floor.is_none_or(|f| f < floor) {
                    p.stale_floor = Some(floor);
                }
            }
        }
        // a peer that caught up past its floor is not stale any more
        let names: Vec<PeerId> = self.peers.keys().cloned().collect();
        for name in names {
            let w = self.peer_watermark(&name);
            let p = self.peers.get_mut(&name).expect("exists");
            if p.stale_floor.is_some_and(|f| w >= f)
                && matches!(p.inl, Some(InState::Streaming { .. }))
            {
                // It has every delete I made, and it won't send me anything older than the
                // removed markers. Merge its full state once, so writes I accepted only because
                // the marker was gone are settled by LWW against its copy of the delete.
                info!(
                    peer = name,
                    "stale peer caught up: resyncing from its snapshot"
                );
                // Both ways: it merges my full state too, for keys whose markers we both lost.
                p.stale_floor = None;
                p.resync_in = true;
                p.inl = None;
                p.out = None;
                p.resync_out = true;
                self.outbox.retain(|(n, _, _)| n != &name);
                self.closes.push((name.clone(), Dir::In));
                self.closes.push((name.clone(), Dir::Out));
            }
        }
    }

    fn peer_watermark(&self, name: &str) -> Hlc {
        let p = &self.peers[name];
        match (p.acked, p.send_floor) {
            (Some(_), Some(sf)) => self.send_floor(name).min(sf),
            _ => Hlc::ZERO,
        }
    }

    /// My frames from `peer`'s ack position that it needs (not those it sent me): their count
    /// and the oldest one's HLC wall time.
    fn unacked(&self, peer: &str, upto: u64) -> (u64, Option<u64>) {
        let p = &self.peers[peer];
        let from = p.acked.unwrap_or(self.log_start).max(self.log_start);
        let upto = upto.min(self.log_end()).max(from);
        let mut n = 0;
        let mut oldest = None;
        let via = self.via_of(peer);
        for e in self
            .log
            .range(offset(from - self.log_start)..offset(upto - self.log_start))
        {
            if e.via != via {
                n += 1;
                oldest = oldest.or(Some(e.frame.hlc.wall));
            }
        }
        (n, oldest)
    }

    /// `true` if `peer` acked every frame before `index` that it needs (`wait_remote`).
    pub fn acked_through(&self, peer: &str, index: u64) -> bool {
        self.peers.get(peer).is_some_and(|p| p.acked.is_some()) && self.unacked(peer, index).0 == 0
    }

    pub fn status(&self) -> MmStatus {
        let now = self.now_us();
        let log_end = self.log_end();
        MmStatus {
            origin: self.origin,
            seq: self.seq,
            log_start: self.log_start,
            log_end,
            log_bytes: self.log_bytes,
            watermark: self.watermark(),
            gc_acked: self.gc_totals.0,
            gc_limit: self.gc_totals.1,
            gc_timeout: self.gc_totals.2,
            snapshot_skipped: self.snapshot_skipped,
            peers: self
                .peers
                .iter()
                .map(|(name, p)| {
                    let acked = p.acked;
                    let (lag_frames, oldest) = self.unacked(name, log_end);
                    PeerStatus {
                        name: name.clone(),
                        out: match &p.out {
                            None => "down",
                            Some(OutLink {
                                state: OutState::Hello,
                                ..
                            }) => "hello",
                            Some(OutLink {
                                state: OutState::Snapshot { .. },
                                ..
                            }) => "snapshot",
                            Some(OutLink {
                                state: OutState::Streaming { .. },
                                ..
                            }) => "streaming",
                        },
                        inl: match &p.inl {
                            None => "down",
                            Some(InState::Hello) => "hello",
                            Some(InState::Merging { .. }) => "merging",
                            Some(InState::Streaming { .. }) => "streaming",
                        },
                        acked,
                        lag_frames,
                        lag_us: oldest.map_or(0, |w| now.saturating_sub(w)),
                        stale_floor: p.stale_floor,
                        send_floor: p.send_floor,
                        remote_summary: p.remote_summary.clone(),
                        stats: p.stats.clone(),
                    }
                })
                .collect(),
        }
    }
}
