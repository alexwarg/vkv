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
//!
//! Segments are written into files filled with zeros beforehand (`Preparer`, a job on the
//! runtime's blocking pool): an fdatasync of a file that grows, or of fallocated space, must
//! also commit the file system's metadata (on ext4 about three times the cost of syncing the
//! data alone). A segment so ends in zeros; replay stops at the first zero length, and a tail
//! of only zeros is not torn.

use crate::types::{Entry, LogId, TypeConfig, Vote};
use openraft::storage::IOFlushed;
use parking_lot::{Condvar, Mutex, MutexGuard};
use std::sync::mpsc;
use std::time::Duration;
use tokio::runtime::Handle;
use tokio::sync::oneshot;

use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read};
use std::os::unix::fs::FileExt;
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
    Interval(Duration),
}

fn io_err(e: impl std::fmt::Display) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, e.to_string())
}

/// Appends a record: length, CRC, tag and payload. A body over 4 GiB is refused: its length
/// would not fit the header.
fn record(tag: u8, payload: &[u8], out: &mut Vec<u8>) -> io::Result<()> {
    let len = u32::try_from(payload.len() + 1)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "a WAL record over 4 GiB"))?;
    let mut body = Vec::with_capacity(payload.len() + 1);
    body.push(tag);
    body.extend_from_slice(payload);
    out.extend_from_slice(&len.to_le_bytes());
    out.extend_from_slice(&crc64(0, &body).to_le_bytes());
    out.extend_from_slice(&body);
    Ok(())
}

fn enc<T: serde::Serialize>(v: &T) -> Vec<u8> {
    postcard::to_stdvec(v).expect("serializable")
}

/// Entries as WAL records, and the highest index among them.
pub fn encode_entries<'a>(
    entries: impl IntoIterator<Item = &'a Entry>,
) -> io::Result<(Vec<u8>, Option<u64>)> {
    let mut buf = Vec::new();
    let mut last = None;
    for e in entries {
        let mut payload = Vec::with_capacity(crate::types::entry_size_hint(e));
        payload = postcard::to_extend(e, payload).expect("serializable");
        record(TAG_ENTRY, &payload, &mut buf)?;
        last = last.max(Some(e.log_id.index));
    }
    Ok((buf, last))
}

fn segment_path(dir: &Path, seq: u64) -> PathBuf {
    dir.join(format!("raft-{seq:020}.wal"))
}

/// Where a segment is written until every older one is synced ([`Syncer`]).
fn new_segment_path(dir: &Path, seq: u64) -> PathBuf {
    dir.join(format!("raft-{seq:020}.wal.new"))
}

/// A segment file prepared ahead ([`Preparer`]), before it is used. `id` tells apart the
/// files of WALs opened one after the other in one process, whose jobs may overlap.
fn prep_segment_path(dir: &Path, seq: u64, id: u64) -> PathBuf {
    dir.join(format!("raft-{seq:020}.wal.prep-{id}"))
}

/// Tells apart the WALs opened in this process ([`prep_segment_path`]).
fn instance_id() -> u64 {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    NEXT.fetch_add(1, Ordering::Relaxed)
}

/// Not torn: nothing but zeros (prepared space) follows the last record.
fn zero_tail(data: &[u8], intact: usize) -> bool {
    data[intact..].iter().all(|b| *b == 0)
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
    /// A round is wanted now (waiters or deletes), not at the next interval.
    now: bool,
    /// A blocking job is running rounds.
    running: bool,
}

struct SyncShared {
    state: Mutex<SyncState>,
    /// Signalled when a job stops running.
    idle: Condvar,
    dir: PathBuf,
    rt: Handle,
}

/// Does the WAL's fsyncs, and the file operations that must wait for them, as jobs on the
/// runtime's blocking pool, so no writer ever waits for the disk: the Raft core and the tokio
/// worker under it write and go on, and learn through a [`Waiter`] when what they wrote is
/// durable. With [`WalSync::Always`] a round runs as soon as anyone waits, taking everything
/// written meanwhile in one fsync; with [`WalSync::Interval`] also every interval. One job
/// runs at a time and keeps running rounds while more are asked for, so rounds stay in order
/// and a busy WAL is not handed from thread to thread.
///
/// A new segment is created as `raft-N.wal.new` and gets its name only once every older
/// segment is synced, so a segment that is named is never followed by one with a torn tail
/// but the newest: anything after a torn tail was never acknowledged, and is not replayed.
struct Syncer {
    shared: Arc<SyncShared>,
}

impl std::fmt::Debug for Syncer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Syncer").finish_non_exhaustive()
    }
}

impl Syncer {
    fn start(dir: &Path, rt: Handle, every: Option<Duration>) -> Self {
        let shared = Arc::new(SyncShared {
            state: Mutex::default(),
            idle: Condvar::new(),
            dir: dir.to_path_buf(),
            rt,
        });
        if let Some(every) = every {
            // the interval round: a task, ending with the WAL
            let weak = Arc::downgrade(&shared);
            shared.rt.spawn(async move {
                let mut tick = tokio::time::interval(every);
                tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
                loop {
                    tick.tick().await;
                    let Some(shared) = weak.upgrade() else { return };
                    let mut st = shared.state.lock();
                    if !st.work.dirty.is_empty() {
                        st.now = true;
                        kick(&shared, &mut st);
                    }
                }
            });
        }
        Self { shared }
    }

    fn with(&self, now: bool, f: impl FnOnce(&mut SyncWork)) {
        let mut st = self.shared.state.lock();
        f(&mut st.work);
        if now {
            st.now = true;
            kick(&self.shared, &mut st);
        }
    }
}

/// Starts a job, unless one is running (it then takes the round wanted).
fn kick(shared: &Arc<SyncShared>, st: &mut SyncState) {
    if st.running {
        return;
    }
    st.running = true;
    let s = shared.clone();
    shared.rt.spawn_blocking(move || sync_job(&s));
}

fn sync_job(shared: &SyncShared) {
    let mut st = shared.state.lock();
    while std::mem::take(&mut st.now) {
        let work = std::mem::take(&mut st.work);
        MutexGuard::unlocked(&mut st, || run_sync(&shared.dir, work));
    }
    st.running = false;
    shared.idle.notify_all();
}

impl Drop for Syncer {
    /// Syncs what is left, and waits for it: after a running job, in place. The wait is
    /// bounded, as a runtime shutting down may never run a job it was given.
    fn drop(&mut self) {
        let mut st = self.shared.state.lock();
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while st.running {
            if self.shared.idle.wait_until(&mut st, deadline).timed_out() {
                warn!("WAL sync job did not finish");
                break;
            }
        }
        let work = std::mem::take(&mut st.work);
        drop(st);
        run_sync(&self.shared.dir, work);
    }
}

fn copy(r: &io::Result<()>) -> io::Result<()> {
    match r {
        Ok(()) => Ok(()),
        Err(e) => Err(io::Error::new(e.kind(), e.to_string())),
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

#[derive(Default)]
struct PrepState {
    /// The segment to prepare next.
    want: Option<u64>,
    /// The segment a job is preparing.
    preparing: Option<u64>,
    /// A prepared segment: its path and file.
    ready: Option<(u64, PathBuf, File)>,
    closed: bool,
}

struct PrepShared {
    state: Mutex<PrepState>,
    dir: PathBuf,
    id: u64,
    bytes: u64,
    rt: Handle,
}

/// Prepares the next segment while the current one fills, as a job on the runtime's blocking
/// pool: a file of `segment_bytes` zeros, synced, so syncing what is written into it later
/// syncs only data. It writes as much as the WAL does, but ahead and off the path of any write
/// or sync anyone waits for. That pays with [`WalSync::Always`], where every append waits for
/// an fsync (on ext4 about 2.5 ms instead of 8); with [`WalSync::Interval`] nothing waits for
/// one, and the extra writes cost throughput, so there it is off by default.
struct Preparer {
    shared: Arc<PrepShared>,
}

impl std::fmt::Debug for Preparer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Preparer").finish_non_exhaustive()
    }
}

impl Preparer {
    fn new(dir: &Path, bytes: u64, rt: Handle) -> Self {
        Self {
            shared: Arc::new(PrepShared {
                state: Mutex::default(),
                dir: dir.to_path_buf(),
                id: instance_id(),
                bytes,
                rt,
            }),
        }
    }

    /// Prepare segment `seq` next (dropping one prepared for another).
    fn want(&self, seq: u64) {
        let mut st = self.shared.state.lock();
        st.want = Some(seq);
        if st.ready.as_ref().is_some_and(|(s, ..)| *s != seq)
            && let Some((_, old, _)) = st.ready.take()
        {
            fs::remove_file(old).ok();
        }
        prep_next(&self.shared, &mut st);
    }

    /// The prepared file for segment `seq`, if it is ready.
    fn take(&self, seq: u64) -> Option<(PathBuf, File)> {
        let mut st = self.shared.state.lock();
        match st.ready.take() {
            Some((s, path, file)) if s == seq => Some((path, file)),
            other => {
                st.ready = other;
                None
            }
        }
    }
}

impl Drop for Preparer {
    /// An unused prepared file is removed now (a job still running removes its own), or when
    /// opening next time.
    fn drop(&mut self) {
        let mut st = self.shared.state.lock();
        st.closed = true;
        if let Some((_, path, _)) = st.ready.take() {
            fs::remove_file(path).ok();
        }
    }
}

/// Starts a job for the wanted segment, unless it is prepared, being prepared, or another
/// job runs (that one starts it when done).
fn prep_next(shared: &Arc<PrepShared>, st: &mut PrepState) {
    let Some(seq) = st.want else { return };
    if st.closed || st.preparing.is_some() || st.ready.as_ref().is_some_and(|(s, ..)| *s == seq) {
        return;
    }
    st.preparing = Some(seq);
    let s = shared.clone();
    shared.rt.spawn_blocking(move || {
        let path = prep_segment_path(&s.dir, seq, s.id);
        let made = prepare(&path, s.bytes);
        let mut st = s.state.lock();
        st.preparing = None;
        match made {
            Ok(file) if st.want == Some(seq) && !st.closed => st.ready = Some((seq, path, file)),
            Ok(_) => drop(fs::remove_file(&path)),
            Err(e) => {
                warn!(path = %path.display(), error = %e, "preparing a WAL segment failed");
                fs::remove_file(&path).ok();
                // that segment is written into a growing file; the next is tried again
                if st.want == Some(seq) {
                    st.want = None;
                }
            }
        }
        prep_next(&s, &mut st);
    });
}

/// A file of `bytes` zeros, synced (its directory entry need not be: it is renamed when used,
/// and the directory synced then).
fn prepare(path: &Path, bytes: u64) -> io::Result<File> {
    let file = OpenOptions::new()
        .create(true)
        .truncate(true)
        .write(true)
        .read(true)
        .open(path)?;
    let zeros = vec![0u8; 1 << 20];
    let mut at = 0;
    while at < bytes {
        let n = usize::try_from(bytes - at).map_or(zeros.len(), |left| left.min(zeros.len()));
        file.write_all_at(&zeros[..n], at)?;
        at += n as u64;
    }
    file.sync_all()?;
    Ok(file)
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
    /// With preallocation.
    preparer: Option<Preparer>,
    /// The next segment was asked of the preparer.
    next_asked: bool,
    syncer: Syncer,
}

impl Wal {
    /// Opens (or creates) the segments in `dir` and replays them. Blocking: run it off the
    /// runtime's workers, but within a runtime (e.g. in `spawn_blocking`): the WAL syncs on
    /// its blocking pool.
    pub fn open(dir: &Path, sync: WalSync) -> io::Result<(Self, Recovered)> {
        Self::open_with_segment_bytes(dir, sync, DEFAULT_SEGMENT_BYTES)
    }

    /// [`Wal::open`] with segments closed at `segment_bytes`.
    pub fn open_with_segment_bytes(
        dir: &Path,
        sync: WalSync,
        segment_bytes: u64,
    ) -> io::Result<(Self, Recovered)> {
        Self::open_with(dir, sync, segment_bytes, None)
    }

    /// [`Wal::open_with_segment_bytes`], writing segments into files filled with zeros
    /// beforehand with `preallocate` (`None`: with [`WalSync::Always`] only, where it pays;
    /// see the [module docs](self)).
    pub fn open_with(
        dir: &Path,
        sync: WalSync,
        segment_bytes: u64,
        preallocate: Option<bool>,
    ) -> io::Result<(Self, Recovered)> {
        let preallocate = preallocate.unwrap_or(sync == WalSync::Always);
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
            let name = path.to_string_lossy();
            if name.ends_with(".wal.new") || name.contains(".wal.prep") {
                match fs::remove_file(&path) {
                    // a job of a WAL dropped before this one may remove its own meanwhile
                    Err(e) if e.kind() != io::ErrorKind::NotFound => return Err(e),
                    _ => {}
                }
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
                if !zero_tail(&data, intact) {
                    return Err(io_err(format!("corrupt WAL segment {}", path.display())));
                }
                closed.insert(seq, Segment { path, last_index });
                continue;
            }
            let file = OpenOptions::new().write(true).read(true).open(&path)?;
            if !zero_tail(&data, intact) {
                warn!(path = %path.display(), at = intact, len = data.len(), "cutting a torn WAL tail");
                file.set_len(intact as u64)?;
                file.sync_all()?;
            }
            open = Some((seq, file, intact as u64, last_index));
        }
        let (seq, file, len, last_index) = if let Some(o) = open {
            o
        } else {
            // nothing to wait for yet: created (and prepared) and named in place
            let header = segment_header(None, None, None, false);
            let prep = prep_segment_path(dir, 0, instance_id());
            let file = if preallocate {
                prepare(&prep, segment_bytes)?
            } else {
                OpenOptions::new()
                    .create_new(true)
                    .write(true)
                    .read(true)
                    .open(&prep)?
            };
            file.write_all_at(&header, 0)?;
            file.sync_data()?;
            fs::rename(&prep, segment_path(dir, 0))?;
            vkv_persist::dir::sync_dir(dir)?;
            (0, file, header.len() as u64, None)
        };
        let every = match sync {
            WalSync::Always => None,
            WalSync::Interval(d) => Some(d),
        };
        let rt = Handle::try_current()
            .map_err(|_| io::Error::other("the WAL runs its syncs on a tokio runtime"))?;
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
            syncer: Syncer::start(dir, rt.clone(), every),
            preparer: preallocate.then(|| Preparer::new(dir, segment_bytes, rt)),
            next_asked: false,
        };
        wal.ask_next_when_half_full();
        wal.delete_purged();
        wal.sync_blocking()?;
        Ok((wal, rec))
    }

    /// Writes to the open segment; a sync job syncs it later.
    fn write(&mut self, buf: &[u8]) -> io::Result<()> {
        self.file.write_all_at(buf, self.len)?;
        self.len += buf.len() as u64;
        let (seq, file) = (self.seq, &self.file);
        self.syncer.with(false, |w| {
            w.dirty.entry(seq).or_insert_with(|| file.clone());
        });
        self.ask_next_when_half_full();
        Ok(())
    }

    /// Asks the preparer for the next segment once the open one is half full: early enough to
    /// be ready when it is needed, late enough that a WAL that never fills a segment (or has
    /// just started, when the first syncs would compete with the zero-fill for the disk)
    /// prepares nothing.
    fn ask_next_when_half_full(&mut self) {
        if self.next_asked || self.len * 2 < self.segment_bytes {
            return;
        }
        if let Some(p) = &self.preparer {
            p.want(self.seq + 1);
        }
        self.next_asked = true;
    }

    /// Starts segment `seq` with the current state (after a reset record with `reset`) as
    /// `.wal.new`; the sync thread names it once everything before it is synced.
    fn start_segment(&mut self, seq: u64, reset: bool) -> io::Result<()> {
        let header = segment_header(
            self.vote.as_ref(),
            self.committed.as_ref(),
            self.purged.as_ref(),
            reset,
        );
        let (path, file) = if let Some(prepared) = self.preparer.as_ref().and_then(|p| p.take(seq))
        {
            prepared
        } else {
            // no preallocation, or not ready yet: a file that grows
            let path = new_segment_path(&self.dir, seq);
            let file = OpenOptions::new()
                .create_new(true)
                .write(true)
                .read(true)
                .open(&path)?;
            (path, file)
        };
        self.seq = seq;
        self.file = Arc::new(file);
        self.len = 0;
        self.next_asked = false;
        self.last_index = None;
        self.write(&header)?;
        let to = segment_path(&self.dir, seq);
        self.syncer.with(false, |w| w.renames.push((path, to)));
        Ok(())
    }

    /// Closes the open segment if `incoming` more bytes would not fit, and starts the next:
    /// a segment so stays within its prepared space, unless one write is larger than a
    /// whole segment.
    fn roll_if_full(&mut self, incoming: u64) -> io::Result<()> {
        if self.len + incoming <= self.segment_bytes || self.last_index.is_none() {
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
        let (buf, last_index) = encode_entries(entries)?;
        self.roll_if_full(buf.len() as u64)?;
        self.write(&buf)?;
        self.last_index = self.last_index.max(last_index);
        self.appended.fetch_add(buf.len() as u64, Ordering::Relaxed);
        Ok(())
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
        record(TAG_VOTE, &enc(vote), &mut buf)?;
        self.write(&buf)?;
        self.vote = Some(*vote);
        Ok(())
    }

    /// Need not be waited for: losing it only means re-applying committed entries a bit later.
    pub fn save_committed(&mut self, c: &Option<LogId>) -> io::Result<()> {
        let mut buf = Vec::new();
        record(TAG_COMMITTED, &enc(c), &mut buf)?;
        self.write(&buf)?;
        self.committed = *c;
        Ok(())
    }

    /// Wait for [`Wal::synced`] before acting on it.
    pub fn truncate(&mut self, index: u64) -> io::Result<()> {
        let mut buf = Vec::new();
        record(TAG_TRUNCATE, &enc(&index), &mut buf)?;
        self.write(&buf)
    }

    /// Drops the log up to and including `id`: a purge record, and once it is synced the sync
    /// thread deletes the closed segments that hold nothing newer. Need not be waited for: a
    /// purge lost in a crash leaves entries a snapshot already covers.
    pub fn purge(&mut self, id: &LogId) -> io::Result<()> {
        let mut buf = Vec::new();
        record(TAG_PURGE, &enc(id), &mut buf)?;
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
    vote: Option<&Vote>,
    committed: Option<&LogId>,
    purged: Option<&LogId>,
    reset: bool,
) -> Vec<u8> {
    let mut buf = Vec::new();
    if reset {
        record(TAG_RESET, &[], &mut buf).expect("small");
    }
    if let Some(v) = vote {
        record(TAG_VOTE, &enc(v), &mut buf).expect("small");
    }
    record(TAG_COMMITTED, &enc(&committed), &mut buf).expect("small");
    if let Some(p) = purged {
        record(TAG_PURGE, &enc(p), &mut buf).expect("small");
    }
    buf
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::{CommittedLeaderId, EntryPayload};

    /// The WAL syncs on a runtime's blocking pool.
    fn rt() -> &'static tokio::runtime::Runtime {
        static RT: std::sync::OnceLock<tokio::runtime::Runtime> = std::sync::OnceLock::new();
        RT.get_or_init(|| tokio::runtime::Runtime::new().unwrap())
    }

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
        let _rt = rt().enter();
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
        let _rt = rt().enter();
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
        let _rt = rt().enter();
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
        let _rt = rt().enter();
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
        let _rt = rt().enter();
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
        // written into the prepared file, or into a new one if that was not ready
        let unnamed = [
            prep_segment_path(&dir, wal.seq, wal.preparer.as_ref().unwrap().shared.id),
            new_segment_path(&dir, wal.seq),
        ]
        .into_iter()
        .find(|p| p.exists())
        .expect("the new segment, unnamed");
        assert!(!segment_path(&dir, wal.seq).exists());
        // the process dies: nobody waited, so with WalSync::Always nothing was synced or named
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
    fn segments_written_into_prepared_files_end_in_zeros_and_replay() {
        let _rt = rt().enter();
        let dir = tmp("prepared");
        let (mut wal, _) = open(&dir);
        let mut i = 0;
        while wal.segments().len() < 6 {
            i += 1;
            wal.append([&entry(1, i)]).unwrap();
            if i % 7 == 0 {
                // gives the preparer time, so most segments use a prepared file
                wal.sync_blocking().unwrap();
                std::thread::sleep(Duration::from_millis(5));
            }
        }
        wal.sync_blocking().unwrap();
        let segments = wal.segments();
        drop(wal);
        let padded = segments
            .iter()
            .filter(|p| {
                let data = fs::read(p).unwrap();
                // the prepared size, and not filled to the last byte
                data.len() as u64 == SMALL && data.ends_with(&[0])
            })
            .count();
        assert!(padded >= 2, "{padded} segments were prepared");
        let (_, rec) = open(&dir);
        assert_eq!(indexes(&rec), (1..=i).map(|i| (1, i)).collect::<Vec<_>>());
        // the open one keeps its prepared space
        let newest = segments.last().unwrap();
        assert!(fs::metadata(newest).unwrap().len() >= SMALL || padded < segments.len());
        fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn preallocation_by_default_only_with_always_and_as_set() {
        let _rt = rt().enter();
        for (sync, set, want) in [
            (WalSync::Always, None, true),
            (WalSync::Interval(Duration::from_millis(5)), None, false),
            (WalSync::Always, Some(false), false),
            (
                WalSync::Interval(Duration::from_millis(5)),
                Some(true),
                true,
            ),
        ] {
            let dir = tmp(&format!("prealloc-{want}-{}", set.is_some()));
            let (mut wal, _) = Wal::open_with(&dir, sync, SMALL, set).unwrap();
            for i in 1..=40 {
                wal.append([&entry(1, i)]).unwrap();
            }
            wal.sync_blocking().unwrap();
            assert_eq!(wal.preparer.is_some(), want, "{sync:?} {set:?}");
            // segment 0 is created in place: prepared or not
            let first = fs::metadata(segment_path(&dir, 0)).unwrap().len();
            assert_eq!(first == SMALL, want, "{sync:?} {set:?}: {first} bytes");
            drop(wal);
            let (_, rec) = Wal::open_with(&dir, sync, SMALL, set).unwrap();
            assert_eq!(indexes(&rec), (1..=40).map(|i| (1, i)).collect::<Vec<_>>());
            fs::remove_dir_all(&dir).ok();
        }
    }

    #[test]
    fn the_next_segment_is_prepared_once_the_open_one_is_half_full() {
        let _rt = rt().enter();
        let dir = tmp("half");
        let (mut wal, _) = open(&dir);
        let prepared = |dir: &Path| {
            fs::read_dir(dir)
                .unwrap()
                .filter(|e| {
                    let name = e.as_ref().unwrap().file_name();
                    name.to_string_lossy().contains(".wal.prep")
                })
                .count()
        };
        wal.append([&entry(1, 1)]).unwrap();
        wal.sync_blocking().unwrap();
        assert!(wal.len * 2 < SMALL, "{} bytes", wal.len);
        std::thread::sleep(Duration::from_millis(50));
        assert_eq!(prepared(&dir), 0, "prepared before half full");
        let mut i = 1;
        while wal.len * 2 < SMALL {
            i += 1;
            wal.append([&entry(1, i)]).unwrap();
        }
        let start = std::time::Instant::now();
        while prepared(&dir) == 0 {
            assert!(start.elapsed() < Duration::from_secs(5), "never prepared");
            std::thread::sleep(Duration::from_millis(5));
        }
        drop(wal);
        fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn the_single_file_of_earlier_versions_is_read_as_the_first_segment() {
        let _rt = rt().enter();
        let dir = tmp("legacy");
        fs::create_dir_all(&dir).unwrap();
        let vote = Vote::new_committed(2, 1);
        let mut buf = Vec::new();
        record(TAG_VOTE, &enc(&vote), &mut buf).unwrap();
        for i in 1..=5 {
            record(TAG_ENTRY, &enc(&entry(2, i)), &mut buf).unwrap();
        }
        record(TAG_PURGE, &enc(&id(2, 2)), &mut buf).unwrap();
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
