//! The Raft log and vote on disk (feature `persist`): append-only segment files of records,
//! fsynced before openraft is told an append or a vote is durable.
//!
//! Record: `u32 len (LE)`, `u64 crc64 (LE)` of the payload, payload = tag + postcard data.
//! Tags: entry, vote, committed, truncate (drop index ≥ n), purge (drop index ≤ log id), reset
//! (drop the log, the committed and the purged id).
//!
//! Segments are `raft-<seq>.wal`, replayed in order as one stream of records. Appends go to the
//! newest one, which is closed once it reaches the segment size; the next starts with the
//! vote, committed and purge state at that point, so dropping older segments never loses it.
//! A purge appends its record and deletes the older segments whose entries are all purged:
//! nothing is rewritten, so a purge costs one fsync whatever the size of the log. A torn record
//! at the end of the newest segment (crash during an append) is cut off when opening: it was
//! never acknowledged.
//!
//! Writers never fsync: a thread of the WAL's own does ([`Wal::synced`], [`Wal::flushed`]),
//! so the Raft core never waits for the disk in either [`WalSync`] mode.

use crate::types::{Entry, LogId, TypeConfig, Vote};
use openraft::storage::IOFlushed;
use parking_lot::{Condvar, Mutex, MutexGuard};
use std::sync::mpsc;
use std::time::Duration;
use tokio::sync::oneshot;

use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use tracing::warn;
use vkv_persist::crc64;

const TAG_ENTRY: u8 = 1;
const TAG_VOTE: u8 = 2;
const TAG_COMMITTED: u8 = 3;
const TAG_TRUNCATE: u8 = 4;
const TAG_PURGE: u8 = 5;
const TAG_RESET: u8 = 6;

/// The default size at which a segment is closed and a new one started.
pub const DEFAULT_SEGMENT_BYTES: u64 = 64 << 20;

/// What the files held when opened.
#[derive(Debug, Default)]
pub struct Recovered {
    pub log: BTreeMap<u64, Entry>,
    pub vote: Option<Vote>,
    pub committed: Option<LogId>,
    pub last_purged: Option<LogId>,
}

/// When appended log entries reach the disk.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum WalSync {
    /// fsync before an append is acknowledged: nothing acknowledged is lost (the default).
    #[default]
    Always,
    /// Appends are only written; a background thread fsyncs every interval. Much faster, but a
    /// crash (power loss, not a process exit) loses up to one interval of acknowledged entries.
    /// In a cluster, a majority crashing at once can then lose committed entries. Votes,
    /// truncations and purges are always synced.
    Interval(std::time::Duration),
}

fn io_err(e: impl std::fmt::Display) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, e.to_string())
}

fn record(tag: u8, payload: &[u8], out: &mut Vec<u8>) {
    let mut body = Vec::with_capacity(payload.len() + 1);
    body.push(tag);
    body.extend_from_slice(payload);
    out.extend_from_slice(&(body.len() as u32).to_le_bytes());
    out.extend_from_slice(&crc64(0, &body).to_le_bytes());
    out.extend_from_slice(&body);
}

fn enc<T: serde::Serialize>(v: &T) -> Vec<u8> {
    postcard::to_stdvec(v).expect("serializable")
}

/// Entries as WAL records, and the highest index among them.
pub fn encode_entries<'a>(entries: impl IntoIterator<Item = &'a Entry>) -> (Vec<u8>, Option<u64>) {
    let mut buf = Vec::new();
    let mut last = None;
    for e in entries {
        record(TAG_ENTRY, &enc(e), &mut buf);
        last = last.max(Some(e.log_id.index));
    }
    (buf, last)
}

fn segment_path(dir: &Path, seq: u64) -> PathBuf {
    dir.join(format!("raft-{seq:020}.wal"))
}

/// Where a segment is written until every older one is synced ([`Syncer`]).
fn new_segment_path(dir: &Path, seq: u64) -> PathBuf {
    dir.join(format!("raft-{seq:020}.wal.new"))
}

/// The segments in `dir`, by sequence number.
fn list_segments(dir: &Path) -> io::Result<BTreeMap<u64, PathBuf>> {
    let mut out = BTreeMap::new();
    for e in fs::read_dir(dir)? {
        let name = e?.file_name();
        let name = name.to_string_lossy();
        if let Some(seq) = name
            .strip_prefix("raft-")
            .and_then(|s| s.strip_suffix(".wal"))
            .and_then(|s| s.parse().ok())
        {
            out.insert(seq, dir.join(&*name));
        }
    }
    Ok(out)
}

/// Replays the records of one segment into `rec`. Returns the length of its intact prefix and
/// the highest entry index in it.
fn replay(data: &[u8], rec: &mut Recovered) -> io::Result<(usize, Option<u64>)> {
    let mut pos = 0usize;
    let mut last_index = None;
    while pos + 12 <= data.len() {
        let len = u32::from_le_bytes(data[pos..pos + 4].try_into().expect("4")) as usize;
        let crc = u64::from_le_bytes(data[pos + 4..pos + 12].try_into().expect("8"));
        let end = pos + 12 + len;
        if len == 0 || end > data.len() || crc64(0, &data[pos + 12..end]) != crc {
            break;
        }
        let body = &data[pos + 12..end];
        let p = &body[1..];
        match body[0] {
            TAG_ENTRY => {
                let e: Entry = postcard::from_bytes(p).map_err(io_err)?;
                last_index = last_index.max(Some(e.log_id.index));
                rec.log.insert(e.log_id.index, e);
            }
            TAG_VOTE => rec.vote = Some(postcard::from_bytes(p).map_err(io_err)?),
            TAG_COMMITTED => rec.committed = postcard::from_bytes(p).map_err(io_err)?,
            TAG_TRUNCATE => {
                let idx: u64 = postcard::from_bytes(p).map_err(io_err)?;
                rec.log.split_off(&idx);
            }
            TAG_PURGE => {
                let id: LogId = postcard::from_bytes(p).map_err(io_err)?;
                rec.log = rec.log.split_off(&(id.index + 1));
                rec.last_purged = Some(id);
            }
            TAG_RESET => {
                rec.log.clear();
                rec.committed = None;
                rec.last_purged = None;
            }
            t => return Err(io_err(format!("unknown WAL record {t}"))),
        }
        pos = end;
    }
    Ok((pos, last_index))
}

/// A closed segment.
#[derive(Debug)]
struct Segment {
    path: PathBuf,
    /// The highest entry index written to it, if any.
    last_index: Option<u64>,
}

/// Told when what was written before it is on disk.
pub enum Waiter {
    /// An append, for openraft.
    Flushed(IOFlushed<TypeConfig>),
    Async(oneshot::Sender<io::Result<()>>),
    Blocking(mpsc::Sender<io::Result<()>>),
}

impl Waiter {
    fn done(self, r: io::Result<()>) {
        match self {
            Self::Flushed(f) => f.io_completed(r),
            Self::Async(tx) => drop(tx.send(r)),
            Self::Blocking(tx) => drop(tx.send(r)),
        }
    }
}

/// What the sync thread does next, in this order: sync the files, rename the new segments,
/// delete the purged ones, sync the directory, tell the waiters.
#[derive(Default)]
struct SyncWork {
    /// Files written since their last sync, by segment.
    dirty: BTreeMap<u64, Arc<File>>,
    renames: Vec<(PathBuf, PathBuf)>,
    deletes: Vec<PathBuf>,
    waiters: Vec<Waiter>,
}

#[derive(Default)]
struct SyncState {
    work: SyncWork,
    /// Do it now (waiters or deletes), not at the next interval.
    now: bool,
    closing: bool,
}

#[derive(Default)]
struct SyncShared {
    state: Mutex<SyncState>,
    wake: Condvar,
}

/// The thread that does the WAL's fsyncs, and the file operations that must wait for them,
/// so no writer ever waits for the disk: the Raft core and the tokio worker under it write and
/// go on, and learn through a [`Waiter`] when what they wrote is durable. With
/// [`WalSync::Always`] it syncs as soon as anyone waits, taking everything written meanwhile
/// in one fsync; with [`WalSync::Interval`] also every interval.
///
/// A new segment is created as `raft-N.wal.new` and gets its name only once every older
/// segment is synced, so a segment that is named is never followed by one with a torn tail
/// but the newest: anything after a torn tail was never acknowledged, and is not replayed.
struct Syncer {
    shared: Arc<SyncShared>,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl std::fmt::Debug for Syncer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Syncer").finish_non_exhaustive()
    }
}

impl Syncer {
    fn start(dir: &Path, every: Option<Duration>) -> io::Result<Self> {
        let shared = Arc::new(SyncShared::default());
        let s = shared.clone();
        let dir = dir.to_path_buf();
        let thread = std::thread::Builder::new()
            .name("vkv-wal-sync".into())
            .spawn(move || sync_thread(&s, &dir, every))?;
        Ok(Self {
            shared,
            thread: Some(thread),
        })
    }

    fn with(&self, now: bool, f: impl FnOnce(&mut SyncWork)) {
        let mut st = self.shared.state.lock();
        f(&mut st.work);
        if now && !st.now {
            st.now = true;
            self.shared.wake.notify_one();
        }
    }
}

impl Drop for Syncer {
    /// Syncs what is left, and waits for it.
    fn drop(&mut self) {
        self.shared.state.lock().closing = true;
        self.shared.wake.notify_one();
        if let Some(t) = self.thread.take() {
            t.join().ok();
        }
    }
}

fn copy(r: &io::Result<()>) -> io::Result<()> {
    match r {
        Ok(()) => Ok(()),
        Err(e) => Err(io::Error::new(e.kind(), e.to_string())),
    }
}

fn sync_thread(shared: &SyncShared, dir: &Path, every: Option<Duration>) {
    let mut st = shared.state.lock();
    loop {
        if !st.now && !st.closing {
            match every {
                Some(d) => drop(shared.wake.wait_for(&mut st, d)),
                None => shared.wake.wait(&mut st),
            }
        }
        st.now = false;
        let closing = st.closing;
        let work = std::mem::take(&mut st.work);
        MutexGuard::unlocked(&mut st, || run_sync(dir, work));
        if closing {
            return;
        }
    }
}

fn run_sync(dir: &Path, work: SyncWork) {
    let SyncWork {
        dirty,
        renames,
        deletes,
        waiters,
    } = work;
    let mut r = Ok(());
    for f in dirty.values() {
        r = r.and_then(|()| f.sync_data());
    }
    let mut dir_changed = false;
    for (from, to) in &renames {
        if r.is_ok() {
            r = fs::rename(from, to);
            dir_changed = true;
        }
    }
    if r.is_ok() {
        for p in &deletes {
            match fs::remove_file(p) {
                Ok(()) => dir_changed = true,
                Err(e) if e.kind() == io::ErrorKind::NotFound => {}
                // a segment left behind is replayed again, and purged again: harmless
                Err(e) => warn!(path = %p.display(), error = %e, "deleting a WAL segment failed"),
            }
        }
    }
    if r.is_ok() && dir_changed {
        r = vkv_persist::dir::sync_dir(dir);
    }
    if let Err(e) = &r {
        tracing::error!(error = %e, "WAL sync failed");
    }
    for w in waiters {
        w.done(copy(&r));
    }
}

#[derive(Debug)]
pub struct Wal {
    sync: WalSync,
    segment_bytes: u64,
    dir: PathBuf,
    /// Closed segments by sequence number, oldest first.
    closed: BTreeMap<u64, Segment>,
    /// The segment appends go to.
    seq: u64,
    file: Arc<File>,
    len: u64,
    /// The state a new segment starts with.
    vote: Option<Vote>,
    committed: Option<LogId>,
    purged: Option<LogId>,
    /// The highest entry index written to the open segment.
    last_index: Option<u64>,
    /// Bytes of entries appended since opening (snapshot policy).
    appended: Arc<AtomicU64>,
    syncer: Syncer,
}

impl Wal {
    /// Opens (or creates) the segments in `dir` and replays them. Blocking: run it off the
    /// runtime.
    pub fn open(dir: &Path, sync: WalSync) -> io::Result<(Self, Recovered)> {
        Self::open_with_segment_bytes(dir, sync, DEFAULT_SEGMENT_BYTES)
    }

    /// [`Wal::open`] with segments closed at `segment_bytes`.
    pub fn open_with_segment_bytes(
        dir: &Path,
        sync: WalSync,
        segment_bytes: u64,
    ) -> io::Result<(Self, Recovered)> {
        fs::create_dir_all(dir)?;
        // the single file of earlier versions is the first segment
        let legacy = dir.join("raft.wal");
        if legacy.exists() {
            fs::rename(&legacy, segment_path(dir, 0))?;
            vkv_persist::dir::sync_dir(dir)?;
        }
        // a segment not yet named holds nothing that was acknowledged
        for e in fs::read_dir(dir)? {
            let path = e?.path();
            if path.to_string_lossy().ends_with(".wal.new") {
                fs::remove_file(&path)?;
            }
        }
        let mut rec = Recovered::default();
        let mut closed = BTreeMap::new();
        let segments = list_segments(dir)?;
        let newest = segments.keys().next_back().copied();
        let mut open = None;
        for (seq, path) in segments {
            let mut data = Vec::new();
            File::open(&path)?.read_to_end(&mut data)?;
            let (intact, last_index) = replay(&data, &mut rec)?;
            if Some(seq) != newest {
                // closed segments were synced before the next one was named
                if intact < data.len() {
                    return Err(io_err(format!("corrupt WAL segment {}", path.display())));
                }
                closed.insert(seq, Segment { path, last_index });
                continue;
            }
            let file = OpenOptions::new().append(true).read(true).open(&path)?;
            if intact < data.len() {
                warn!(path = %path.display(), at = intact, len = data.len(), "cutting a torn WAL tail");
                file.set_len(intact as u64)?;
                file.sync_all()?;
            }
            open = Some((seq, file, intact as u64, last_index));
        }
        let (seq, file, len, last_index) = match open {
            Some(o) => o,
            None => {
                // nothing to wait for yet: created in place
                let header = segment_header(&None, &None, &None, false);
                let mut file = OpenOptions::new()
                    .create_new(true)
                    .append(true)
                    .read(true)
                    .open(segment_path(dir, 0))?;
                file.write_all(&header)?;
                file.sync_all()?;
                vkv_persist::dir::sync_dir(dir)?;
                (0, file, header.len() as u64, None)
            }
        };
        let every = match sync {
            WalSync::Always => None,
            WalSync::Interval(d) => Some(d),
        };
        let mut wal = Self {
            sync,
            segment_bytes,
            dir: dir.to_path_buf(),
            closed,
            seq,
            file: Arc::new(file),
            len,
            vote: rec.vote,
            committed: rec.committed,
            purged: rec.last_purged,
            last_index,
            appended: Arc::default(),
            syncer: Syncer::start(dir, every)?,
        };
        wal.delete_purged();
        wal.sync_blocking()?;
        Ok((wal, rec))
    }

    /// Writes to the open segment; the sync thread syncs it later.
    fn write(&mut self, buf: &[u8]) -> io::Result<()> {
        (&*self.file).write_all(buf)?;
        self.len += buf.len() as u64;
        let (seq, file) = (self.seq, &self.file);
        self.syncer.with(false, |w| {
            w.dirty.entry(seq).or_insert_with(|| file.clone());
        });
        Ok(())
    }

    /// Starts segment `seq` with the current state (after a reset record with `reset`) as
    /// `.wal.new`; the sync thread names it once everything before it is synced.
    fn start_segment(&mut self, seq: u64, reset: bool) -> io::Result<()> {
        let header = segment_header(&self.vote, &self.committed, &self.purged, reset);
        let path = new_segment_path(&self.dir, seq);
        let file = OpenOptions::new()
            .create_new(true)
            .append(true)
            .read(true)
            .open(&path)?;
        self.seq = seq;
        self.file = Arc::new(file);
        self.len = 0;
        self.last_index = None;
        self.write(&header)?;
        let to = segment_path(&self.dir, seq);
        self.syncer.with(false, |w| w.renames.push((path, to)));
        Ok(())
    }

    /// Closes the open segment once it is full and starts the next.
    fn roll_if_full(&mut self) -> io::Result<()> {
        if self.len < self.segment_bytes {
            return Ok(());
        }
        let path = segment_path(&self.dir, self.seq);
        self.closed.insert(
            self.seq,
            Segment {
                path,
                last_index: self.last_index,
            },
        );
        self.start_segment(self.seq + 1, false)
    }

    /// Writes entries; durable once [`Wal::synced`] says so.
    pub fn append<'a>(&mut self, entries: impl IntoIterator<Item = &'a Entry>) -> io::Result<()> {
        let (buf, last_index) = encode_entries(entries);
        self.write(&buf)?;
        self.last_index = self.last_index.max(last_index);
        self.appended.fetch_add(buf.len() as u64, Ordering::Relaxed);
        self.roll_if_full()
    }

    /// Tells openraft the entries written so far are flushed: once they are synced with
    /// [`WalSync::Always`], at once with [`WalSync::Interval`].
    pub fn flushed(&mut self, flushed: IOFlushed<TypeConfig>) {
        match self.sync {
            WalSync::Always => self.when_synced(Waiter::Flushed(flushed)),
            WalSync::Interval(_) => flushed.io_completed(Ok(())),
        }
    }

    /// Tells `w` once everything written so far is on disk.
    pub fn when_synced(&mut self, w: Waiter) {
        self.syncer.with(true, |work| work.waiters.push(w));
    }

    /// Completes once everything written so far is on disk.
    pub fn synced(&mut self) -> oneshot::Receiver<io::Result<()>> {
        let (tx, rx) = oneshot::channel();
        self.when_synced(Waiter::Async(tx));
        rx
    }

    /// Waits until everything written so far is on disk. Blocking: not on the runtime.
    pub fn sync_blocking(&mut self) -> io::Result<()> {
        let (tx, rx) = mpsc::channel();
        self.when_synced(Waiter::Blocking(tx));
        rx.recv()
            .unwrap_or_else(|_| Err(io::Error::other("WAL sync thread stopped")))
    }

    /// Wait for [`Wal::synced`] before acting on it.
    pub fn save_vote(&mut self, vote: &Vote) -> io::Result<()> {
        let mut buf = Vec::new();
        record(TAG_VOTE, &enc(vote), &mut buf);
        self.write(&buf)?;
        self.vote = Some(*vote);
        Ok(())
    }

    /// Need not be waited for: losing it only means re-applying committed entries a bit later.
    pub fn save_committed(&mut self, c: &Option<LogId>) -> io::Result<()> {
        let mut buf = Vec::new();
        record(TAG_COMMITTED, &enc(c), &mut buf);
        self.write(&buf)?;
        self.committed = *c;
        Ok(())
    }

    /// Wait for [`Wal::synced`] before acting on it.
    pub fn truncate(&mut self, index: u64) -> io::Result<()> {
        let mut buf = Vec::new();
        record(TAG_TRUNCATE, &enc(&index), &mut buf);
        self.write(&buf)
    }

    /// Drops the log up to and including `id`: a purge record, and once it is synced the sync
    /// thread deletes the closed segments that hold nothing newer. Need not be waited for: a
    /// purge lost in a crash leaves entries a snapshot already covers.
    pub fn purge(&mut self, id: &LogId) -> io::Result<()> {
        let mut buf = Vec::new();
        record(TAG_PURGE, &enc(id), &mut buf);
        self.write(&buf)?;
        self.purged = Some(*id);
        self.delete_purged();
        Ok(())
    }

    /// Hands the closed segments whose entries are all purged to the sync thread, which
    /// deletes them after syncing the purge record (replay must not see a log that starts
    /// after a gap). A segment's entries may have been truncated and written again in a later
    /// one; its highest index still bounds them, so this never deletes an entry that is not
    /// purged.
    fn delete_purged(&mut self) {
        let upto = self.purged.map(|p| p.index);
        let mut paths = Vec::new();
        while let Some(entry) = self.closed.first_entry() {
            let seg = entry.get();
            if seg.last_index.is_some() && seg.last_index > upto {
                break;
            }
            paths.push(entry.remove().path);
        }
        if !paths.is_empty() {
            self.syncer.with(true, |w| w.deletes.extend(paths));
        }
    }

    /// Drops the whole log but keeps the vote: a new segment that resets the state, and once
    /// it is synced the older segments are deleted (a crash in between replays them, then the
    /// reset). Need not be waited for: a reset lost in a crash is detected and done again.
    pub fn reset(&mut self, vote: &Option<Vote>) -> io::Result<()> {
        let old: Vec<PathBuf> = self
            .closed
            .values()
            .map(|s| s.path.clone())
            .chain([segment_path(&self.dir, self.seq)])
            .collect();
        self.closed.clear();
        self.vote = *vote;
        self.committed = None;
        self.purged = None;
        self.start_segment(self.seq + 1, true)?;
        self.syncer.with(true, |w| w.deletes.extend(old));
        Ok(())
    }

    /// Counts the bytes of entries appended from now on.
    pub fn appended(&self) -> Arc<AtomicU64> {
        self.appended.clone()
    }

    /// The segment files, oldest first (for tests and diagnostics); the newest may still be
    /// unnamed until the next sync.
    pub fn segments(&self) -> Vec<PathBuf> {
        self.closed
            .values()
            .map(|s| s.path.clone())
            .chain([segment_path(&self.dir, self.seq)])
            .collect()
    }
}

/// The records a segment starts with.
fn segment_header(
    vote: &Option<Vote>,
    committed: &Option<LogId>,
    purged: &Option<LogId>,
    reset: bool,
) -> Vec<u8> {
    let mut buf = Vec::new();
    if reset {
        record(TAG_RESET, &[], &mut buf);
    }
    if let Some(v) = vote {
        record(TAG_VOTE, &enc(v), &mut buf);
    }
    record(TAG_COMMITTED, &enc(committed), &mut buf);
    if let Some(p) = purged {
        record(TAG_PURGE, &enc(p), &mut buf);
    }
    buf
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::{CommittedLeaderId, EntryPayload};

    fn tmp(name: &str) -> PathBuf {
        let d = std::env::temp_dir().join(format!("vkv-wal-{name}-{}", std::process::id()));
        fs::remove_dir_all(&d).ok();
        d
    }

    fn id(term: u64, index: u64) -> LogId {
        LogId::new(CommittedLeaderId { term, node_id: 1 }, index)
    }

    fn entry(term: u64, index: u64) -> Entry {
        Entry {
            log_id: id(term, index),
            payload: EntryPayload::Blank,
        }
    }

    fn indexes(rec: &Recovered) -> Vec<(u64, u64)> {
        rec.log
            .values()
            .map(|e| (e.log_id.leader_id.term, e.log_id.index))
            .collect()
    }

    const SMALL: u64 = 256;

    fn open(dir: &Path) -> (Wal, Recovered) {
        Wal::open_with_segment_bytes(dir, WalSync::Always, SMALL).unwrap()
    }

    #[test]
    fn purges_delete_whole_segments_and_keep_the_state() {
        let dir = tmp("purge");
        let (mut wal, _) = open(&dir);
        let vote = Vote::new_committed(3, 1);
        wal.save_vote(&vote).unwrap();
        for i in 1..=60 {
            wal.append([&entry(3, i)]).unwrap();
        }
        wal.save_committed(&Some(id(3, 55))).unwrap();
        let before = wal.segments().len();
        assert!(before >= 4, "{before} segments");

        wal.purge(&id(3, 40)).unwrap();
        // the sync thread deletes them once the purge record is synced
        wal.sync_blocking().unwrap();
        let after = wal.segments();
        assert!(after.len() < before, "nothing deleted");
        assert!(!after.contains(&segment_path(&dir, 0)));
        assert_eq!(
            after,
            list_segments(&dir)
                .unwrap()
                .into_values()
                .collect::<Vec<_>>()
        );
        drop(wal);

        let (_, rec) = open(&dir);
        assert_eq!(
            rec.vote,
            Some(vote),
            "the vote is in a later segment's header"
        );
        assert_eq!(rec.committed, Some(id(3, 55)));
        assert_eq!(rec.last_purged, Some(id(3, 40)));
        assert_eq!(indexes(&rec), (41..=60).map(|i| (3, i)).collect::<Vec<_>>());
        fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn truncated_entries_rewritten_in_later_segments() {
        let dir = tmp("truncate");
        let (mut wal, _) = open(&dir);
        for i in 1..=30 {
            wal.append([&entry(1, i)]).unwrap();
        }
        // a new leader overwrites 10.. with its own entries
        wal.truncate(10).unwrap();
        for i in 10..=40 {
            wal.append([&entry(2, i)]).unwrap();
        }
        // segments holding term-1 entries up to 30 must survive a purge below that
        wal.purge(&id(2, 20)).unwrap();
        drop(wal);
        let (mut wal, rec) = open(&dir);
        assert_eq!(indexes(&rec), (21..=40).map(|i| (2, i)).collect::<Vec<_>>());
        assert_eq!(rec.last_purged, Some(id(2, 20)));
        wal.purge(&id(2, 39)).unwrap();
        drop(wal);
        let (_, rec) = open(&dir);
        assert_eq!(indexes(&rec), vec![(2, 40)]);
        fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn reset_drops_the_log_even_if_old_segments_survive_a_crash() {
        let dir = tmp("reset");
        let (mut wal, _) = open(&dir);
        let vote = Vote::new_committed(5, 2);
        wal.save_vote(&vote).unwrap();
        for i in 1..=30 {
            wal.append([&entry(5, i)]).unwrap();
        }
        wal.purge(&id(5, 3)).unwrap();
        wal.sync_blocking().unwrap();
        // keep copies to bring back, as if the process died before deleting them
        let copies: Vec<(PathBuf, Vec<u8>)> = wal
            .segments()
            .into_iter()
            .map(|p| {
                let data = fs::read(&p).unwrap();
                (p, data)
            })
            .collect();
        wal.reset(&Some(vote)).unwrap();
        assert_eq!(wal.segments().len(), 1);
        drop(wal);
        for (p, data) in copies {
            fs::write(p, data).unwrap();
        }
        let (mut wal, rec) = open(&dir);
        assert!(rec.log.is_empty());
        assert_eq!(rec.vote, Some(vote));
        assert_eq!(rec.committed, None);
        assert_eq!(rec.last_purged, None);
        // and it keeps working after the reset
        wal.append([&entry(6, 1)]).unwrap();
        drop(wal);
        let (_, rec) = open(&dir);
        assert_eq!(indexes(&rec), vec![(6, 1)]);
        fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn torn_tail_of_the_newest_segment_is_cut_and_other_damage_is_an_error() {
        let dir = tmp("torn");
        let (mut wal, _) = open(&dir);
        for i in 1..=30 {
            wal.append([&entry(1, i)]).unwrap();
        }
        let segments = wal.segments();
        drop(wal);
        let newest = segments.last().unwrap();
        let mut data = fs::read(newest).unwrap();
        data.extend_from_slice(&[200, 0, 0, 0, 1, 2, 3]);
        fs::write(newest, &data).unwrap();
        let (_, rec) = open(&dir);
        assert_eq!(indexes(&rec), (1..=30).map(|i| (1, i)).collect::<Vec<_>>());
        assert!(fs::metadata(newest).unwrap().len() < data.len() as u64);

        let closed = &segments[1];
        let mut data = fs::read(closed).unwrap();
        let last = data.len() - 1;
        data[last] ^= 0xff;
        fs::write(closed, data).unwrap();
        let err = Wal::open_with_segment_bytes(&dir, WalSync::Always, SMALL).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
        fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn a_segment_is_named_only_after_the_older_ones_are_synced() {
        let dir = tmp("unnamed");
        let (mut wal, _) = open(&dir);
        let mut i = 0;
        while wal.segments().len() < 2 {
            i += 1;
            wal.append([&entry(1, i)]).unwrap();
        }
        wal.sync_blocking().unwrap();
        // roll again without a sync: the new segment is not named yet
        let named = wal.segments().len();
        while wal.segments().len() == named {
            i += 1;
            wal.append([&entry(1, i)]).unwrap();
        }
        i += 1;
        wal.append([&entry(1, i)]).unwrap();
        assert!(new_segment_path(&dir, wal.seq).exists());
        assert!(!segment_path(&dir, wal.seq).exists());
        // the process dies: nobody waited, so with WalSync::Always nothing was synced or named
        let unnamed = new_segment_path(&dir, wal.seq);
        std::mem::forget(wal);
        let (_, rec) = open(&dir);
        assert!(
            !unnamed.exists(),
            "an unnamed segment is removed when opening"
        );
        let got = indexes(&rec);
        assert!(
            !got.contains(&(1, i)),
            "an entry of the unnamed segment was replayed"
        );
        assert_eq!(
            got,
            (1..=got.len() as u64).map(|i| (1, i)).collect::<Vec<_>>()
        );
        fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn the_single_file_of_earlier_versions_is_read_as_the_first_segment() {
        let dir = tmp("legacy");
        fs::create_dir_all(&dir).unwrap();
        let vote = Vote::new_committed(2, 1);
        let mut buf = Vec::new();
        record(TAG_VOTE, &enc(&vote), &mut buf);
        for i in 1..=5 {
            record(TAG_ENTRY, &enc(&entry(2, i)), &mut buf);
        }
        record(TAG_PURGE, &enc(&id(2, 2)), &mut buf);
        fs::write(dir.join("raft.wal"), buf).unwrap();

        let (mut wal, rec) = open(&dir);
        assert!(!dir.join("raft.wal").exists());
        assert_eq!(rec.vote, Some(vote));
        assert_eq!(indexes(&rec), vec![(2, 3), (2, 4), (2, 5)]);
        wal.append([&entry(2, 6)]).unwrap();
        drop(wal);
        let (_, rec) = open(&dir);
        assert_eq!(indexes(&rec), vec![(2, 3), (2, 4), (2, 5), (2, 6)]);
        fs::remove_dir_all(&dir).ok();
    }
}
