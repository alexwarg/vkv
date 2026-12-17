//! The sharded keyspace: storage, commands, expiry, deletion markers, LWW/CRDT apply, SCAN.

use crate::block::{Key, Kv, Source, Val};
use crate::clock::Clock;
use crate::counter::Part;
use crate::counter::PnCounter;
use crate::entry::{Effect, EffectOp, Effects, Entry, Lru, Scope, Value, ValueRef, max_expiry};
use crate::error::{Error, Result};
use crate::glob::{glob_match, literal_prefix};
use crate::hamt::{HamtMap, RandomState as KeyHasher};
use crate::hlc::{AtomicHlc, DEFAULT_MAX_DRIFT_US, Hlc, HlcClock};
use crate::stamp::{OriginId, Stamp};
use bytes::Bytes;
use parking_lot::{Mutex, RwLock};
use smallvec::smallvec;
use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet, BinaryHeap, HashMap};
use std::hash::BuildHasher;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

/// Parts of the stamps-in-flight registry ([`Keyspace::tick_in_flight`]).
const IN_FLIGHT_PARTS: usize = 16;

/// This thread's part of the stamps-in-flight registry.
fn thread_part() -> usize {
    static NEXT: AtomicUsize = AtomicUsize::new(0);
    thread_local! {
        static PART: usize = NEXT.fetch_add(1, Ordering::Relaxed) % IN_FLIGHT_PARTS;
    }
    PART.with(|p| *p)
}

#[derive(Debug, Clone)]
pub struct Config {
    /// Origin of local writes (the node's run id, or the cluster id in Raft mode).
    pub origin: OriginId,
    /// Number of shards, rounded up to a power of two.
    pub shards: usize,
    /// Keep deletion markers (needed with multi-master). Without, deletes remove the entry.
    /// Markers, also those an eviction leaves, count toward `max_memory` until marker GC
    /// ([`Keyspace::gc_deleted`]) removes them: a keyspace that does not replicate should turn
    /// this off.
    pub keep_deleted: bool,
    /// HLC drift tolerance in µs, `0` = disabled.
    pub max_drift_us: u64,
    /// Memory limit in bytes (approximate accounting), `0` = unlimited.
    pub max_memory: usize,
    pub eviction: Eviction,
    /// Where `flush_local` drops the shards it replaces (freeing every entry), so the caller's
    /// task does not: e.g. `tokio::task::spawn_blocking`. `None`: in place.
    pub drop_off_task: Option<DropOffTask>,
    /// Longest string `APPEND` and `SETRANGE` may make.
    /// The default matches the RESP server's bulk limit (64 MiB): what `SET` can write.
    pub max_string_len: usize,
    /// Seed of the key hash, which decides each key's shard and the order of scans, snapshots
    /// and `KEYS`. `None` (the default): random per keyspace, so keys cannot be chosen to
    /// collide. A fixed seed makes that order reproducible, e.g. in tests.
    pub hash_seed: Option<u64>,
}

/// Runs a closure somewhere other than the calling task ([`Config::drop_off_task`]).
#[derive(Clone)]
pub struct DropOffTask(pub Arc<dyn Fn(DropJob) + Send + Sync>);

/// The work [`DropOffTask`] runs.
pub type DropJob = Box<dyn FnOnce() + Send>;

impl std::fmt::Debug for DropOffTask {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("DropOffTask")
    }
}

/// What happens when `max_memory` is reached, named after Valkey's `maxmemory-policy`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum Eviction {
    /// Writes fail with Valkey's OOM error.
    NoEviction,
    /// Evict the approximately least recently used keys. The default, since vkv is a cache.
    #[default]
    AllKeysLru,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            origin: OriginId(1),
            shards: 64,
            keep_deleted: true,
            max_drift_us: DEFAULT_MAX_DRIFT_US,
            max_memory: 0,
            eviction: Eviction::default(),
            drop_off_task: None,
            max_string_len: 64 * 1024 * 1024,
            hash_seed: None,
        }
    }
}

/// The reply of a mutation plus the effects to replicate.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Out<T> {
    pub reply: T,
    pub effects: Effects,
}

/// Condition of a `SET`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub enum Cond {
    #[default]
    Always,
    Nx,
    Xx,
    IfEq(Val),
    IfNe(Val),
}

/// Expiry option of a `SET`. Values are validated like Valkey does.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum Expiry {
    /// Remove any TTL.
    #[default]
    None,
    Ex(i64),
    Px(i64),
    ExAt(i64),
    PxAt(i64),
    KeepTtl,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SetOpts {
    pub cond: Cond,
    pub get: bool,
    pub expiry: Expiry,
    pub scope: Scope,
}

impl SetOpts {
    pub fn new() -> Self {
        Self::default()
    }
    #[must_use]
    pub fn nx(mut self) -> Self {
        self.cond = Cond::Nx;
        self
    }
    #[must_use]
    pub fn xx(mut self) -> Self {
        self.cond = Cond::Xx;
        self
    }
    #[must_use]
    pub fn if_eq<'v>(mut self, v: impl Into<Source<'v>>) -> Self {
        self.cond = Cond::IfEq(Val::new(v));
        self
    }
    #[must_use]
    pub fn if_ne<'v>(mut self, v: impl Into<Source<'v>>) -> Self {
        self.cond = Cond::IfNe(Val::new(v));
        self
    }
    #[must_use]
    pub fn get(mut self) -> Self {
        self.get = true;
        self
    }
    #[must_use]
    pub fn ex(mut self, secs: i64) -> Self {
        self.expiry = Expiry::Ex(secs);
        self
    }
    #[must_use]
    pub fn px(mut self, ms: i64) -> Self {
        self.expiry = Expiry::Px(ms);
        self
    }
    #[must_use]
    pub fn exat(mut self, unix_secs: i64) -> Self {
        self.expiry = Expiry::ExAt(unix_secs);
        self
    }
    #[must_use]
    pub fn pxat(mut self, unix_ms: i64) -> Self {
        self.expiry = Expiry::PxAt(unix_ms);
        self
    }
    #[must_use]
    pub fn keep_ttl(mut self) -> Self {
        self.expiry = Expiry::KeepTtl;
        self
    }
    #[must_use]
    pub fn scope(mut self, scope: Scope) -> Self {
        self.scope = scope;
        self
    }
}

/// A float argument of `INCREX`, compared by its bits, so that [`Op`](crate::Op) stays `Eq`.
#[derive(Debug, Clone, Copy)]
pub struct F64(pub f64);

impl PartialEq for F64 {
    fn eq(&self, other: &Self) -> bool {
        self.0.to_bits() == other.0.to_bits()
    }
}

impl Eq for F64 {}

/// The increment and bounds of `INCREX`: integer (`BYINT`, the default, on a CRDT counter) or
/// float (`BYFLOAT`, a new version like `INCRBYFLOAT`). A bound not given is the type's limit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IncrExBy {
    Int {
        by: i64,
        lbound: Option<i64>,
        ubound: Option<i64>,
    },
    Float {
        by: F64,
        lbound: Option<F64>,
        ubound: Option<F64>,
    },
}

/// The options of `INCREX`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[expect(clippy::struct_excessive_bools, reason = "the flags of INCREX")]
pub struct IncrEx {
    /// `NX`: only if the key is missing.
    pub nx: bool,
    /// `XX`: only if the key exists.
    pub xx: bool,
    /// `EX` / `PX` / `EXAT` / `PXAT`; [`Expiry::None`] is `PERSIST`, [`Expiry::KeepTtl`] (the
    /// default) leaves the TTL as it is.
    pub expiry: Expiry,
    /// `ENX`: set the expiry only if the key has none.
    pub enx: bool,
    pub by: IncrExBy,
    /// `SATURATE`: a result out of bounds is clamped to the bound instead of not applied.
    pub saturate: bool,
}

impl Default for IncrEx {
    fn default() -> Self {
        IncrEx {
            nx: false,
            xx: false,
            expiry: Expiry::KeepTtl,
            enx: false,
            by: IncrExBy::Int {
                by: 1,
                lbound: None,
                ubound: None,
            },
            saturate: false,
        }
    }
}

impl IncrEx {
    /// The checks that need no key, in the order the command makes them.
    fn validate(&self) -> Result<()> {
        if self.nx && self.xx {
            return Err(Error::Syntax);
        }
        match self.by {
            IncrExBy::Int { lbound, ubound, .. } => {
                if lbound.unwrap_or(i64::MIN) > ubound.unwrap_or(i64::MAX) {
                    return Err(Error::Invalid("LBOUND can't be greater than UBOUND"));
                }
            }
            IncrExBy::Float { by, lbound, ubound } => {
                if by.0.is_nan() {
                    return Err(Error::Invalid("Increment is not a valid float"));
                }
                if by.0.is_infinite() {
                    return Err(Error::Invalid("BYFLOAT increment cannot be Infinity"));
                }
                if lbound.is_some_and(|b| b.0.is_nan()) {
                    return Err(Error::Invalid("LBOUND is not a valid float"));
                }
                if ubound.is_some_and(|b| b.0.is_nan()) {
                    return Err(Error::Invalid("UBOUND is not a valid float"));
                }
                if lbound.map_or(-f64::MAX, |b| b.0) > ubound.map_or(f64::MAX, |b| b.0) {
                    return Err(Error::Invalid("LBOUND can't be greater than UBOUND"));
                }
            }
        }
        match self.expiry {
            Expiry::None if self.enx => Err(Error::Syntax),
            Expiry::None | Expiry::KeepTtl if self.enx => {
                Err(Error::Invalid("ENX flag requires an expiration"))
            }
            _ => Ok(()),
        }
    }
}

/// The reply of `INCREX`: the value after the increment (the current one if it was not
/// applied) and the increment applied (`0` if none).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum IncrExReply {
    Int {
        value: i64,
        applied: i64,
    },
    /// Formatted as stored.
    Float {
        value: Bytes,
        applied: Bytes,
    },
}

/// The time argument of `EXPIRE` (seconds), `PEXPIRE` (ms), `EXPIREAT` (Unix seconds) and
/// `PEXPIREAT` (Unix ms), as given: validated and resolved when the command executes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExpireTime {
    Ex(i64),
    Px(i64),
    ExAt(i64),
    PxAt(i64),
}

impl ExpireTime {
    /// The command name, for errors.
    fn command(self) -> &'static str {
        match self {
            ExpireTime::Ex(_) => "expire",
            ExpireTime::Px(_) => "pexpire",
            ExpireTime::ExAt(_) => "expireat",
            ExpireTime::PxAt(_) => "pexpireat",
        }
    }

    /// Absolute Unix ms; an overflow is an invalid expire time, a negative time becomes `0`.
    fn resolve(self, now_ms: u64) -> Result<i64> {
        let invalid = Error::InvalidExpire(self.command());
        let (v, seconds, base) = match self {
            ExpireTime::Ex(v) => (v, true, ms_i64(now_ms)),
            ExpireTime::Px(v) => (v, false, ms_i64(now_ms)),
            ExpireTime::ExAt(v) => (v, true, 0),
            ExpireTime::PxAt(v) => (v, false, 0),
        };
        let ms = if seconds {
            v.checked_mul(1000).ok_or(invalid.clone())?
        } else {
            v
        };
        if ms > i64::MAX - base {
            return Err(invalid);
        }
        Ok((ms + base).max(0))
    }
}

/// `NX` / `XX` / `GT` / `LT` of the `EXPIRE` family: each one given must hold. No TTL counts
/// as infinite for `GT` / `LT`. Invalid combinations (`NX` with another, `GT` with `LT`) are
/// refused by the command parser, not here.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "the conditions of EXPIRE: NX, XX, GT, LT"
)]
pub struct ExpireCond {
    /// Only if the key has no TTL.
    pub nx: bool,
    /// Only if the key has a TTL.
    pub xx: bool,
    /// Only if the new expiry is later than the current one (fails without a TTL).
    pub gt: bool,
    /// Only if the new expiry is earlier than the current one (holds without a TTL).
    pub lt: bool,
}

impl ExpireCond {
    fn holds(self, current: Option<i64>, when: i64) -> bool {
        !(self.nx && current.is_some()
            || self.xx && current.is_none()
            || self.gt && current.is_none_or(|c| when <= c)
            || self.lt && current.is_some_and(|c| when >= c))
    }
}

/// The option of `GETEX`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum GetEx {
    /// No option: a plain `GET`.
    #[default]
    Keep,
    Persist,
    Ex(i64),
    Px(i64),
    ExAt(i64),
    PxAt(i64),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SetReply {
    /// `true` if the condition held (the key was written, or deleted by an expiry in the past).
    pub applied: bool,
    /// The previous value, if `GET` was given.
    pub old: Option<Val>,
}

/// Parameters of a deletion marker GC run.
#[derive(Debug, Clone, Copy, Default)]
pub struct GcParams {
    /// Markers at or below this HLC were acked by every peer.
    pub watermark: Option<Hlc>,
    /// Max markers in the whole keyspace, `0` = unlimited.
    pub max_deleted: usize,
    /// Markers older than this (µs, by their HLC wall time) are removed, `0` = never.
    pub timeout_us: u64,
}

/// A point-in-time copy of the keyspace, read in chunks.
#[derive(Debug, Clone)]
pub struct Snapshot {
    shards: Vec<HamtMap<Entry>>,
}

/// Position in a [`Snapshot`]: a shard and the hash of the last entry read from it.
#[derive(Debug, Clone, Default)]
pub struct SnapshotCursor {
    shard: usize,
    after: Option<u64>,
    done: bool,
}

impl SnapshotCursor {
    pub fn is_done(&self) -> bool {
        self.done
    }
}

impl Snapshot {
    /// Number of entries, markers included.
    pub fn len(&self) -> usize {
        self.shards.iter().map(HamtMap::len).sum()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// The next entries after `cursor`, about `max` of them (more only to finish a group of
    /// keys with the same hash); empty once done.
    pub fn next_chunk(&self, cursor: &mut SnapshotCursor, max: usize) -> Vec<Entry> {
        let mut out = Vec::new();
        while out.len() < max && cursor.shard < self.shards.len() {
            let mut finished = true;
            for (hash, e) in self.shards[cursor.shard].iter_from(cursor.after) {
                if out.len() >= max && cursor.after != Some(hash) {
                    finished = false;
                    break;
                }
                out.push(e.clone());
                cursor.after = Some(hash);
            }
            if finished {
                cursor.shard += 1;
                cursor.after = None;
            }
        }
        if cursor.shard >= self.shards.len() {
            cursor.done = true;
        }
        out
    }
}

/// Where a `DelPrefix` done in steps continues ([`Writer::del_prefix_step`]).
#[derive(Debug, Clone)]
pub struct DelPrefixRun {
    prefix: Bytes,
    shard: usize,
    /// The hash of the last key looked at in `shard`.
    after: Option<u64>,
    done: bool,
}

impl DelPrefixRun {
    pub fn new(prefix: impl Into<Bytes>) -> Self {
        Self {
            prefix: prefix.into(),
            shard: 0,
            after: None,
            done: false,
        }
    }

    pub fn is_done(&self) -> bool {
        self.done
    }
}

/// Items one step of a long pass handles ([`Writer::del_prefix_step`], [`GcRun::step`]): a
/// few hundred µs of work, short enough not to hold up other tasks on the same worker.
pub const STEP: usize = 1024;

/// A marker GC done in steps ([`Keyspace::gc_start`], [`Keyspace::mm_gc_start`]).
#[derive(Debug)]
pub struct GcRun {
    params: GcParams,
    now_us: u64,
    /// Multi-master: raise the counter horizon above every marker removed unacked.
    mm: bool,
    phase: GcPhase,
    stats: GcStats,
}

#[derive(Debug)]
enum GcPhase {
    /// Acked and timed-out markers, shard by shard, oldest first.
    Due {
        shard: usize,
    },
    /// `max_deleted`: the `left` oldest markers of the whole keyspace, merged from the shards'
    /// oldest through a heap of one head per shard (`None` until the phase starts).
    Limit {
        left: usize,
        heads: Option<BinaryHeap<Reverse<(Stamp, usize)>>>,
    },
    Done,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct GcStats {
    pub acked: usize,
    pub limit: usize,
    pub timeout: usize,
    /// The newest marker removed before it was acked: peers behind it are stale.
    pub unacked_floor: Option<Hlc>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Stats {
    pub keys: usize,
    pub deleted: usize,
    /// Approximate bytes used by entries and keys.
    pub memory: usize,
    pub hits: u64,
    pub misses: u64,
    pub expired: u64,
    pub evicted: u64,
}

/// Largest granularity of shard memory reports to the global total ([`mem_report_step`]).
const MEM_REPORT_STEP: usize = 16 * 1024;
/// Smallest granularity: below it, every write of a typical entry would touch the shared total.
const MEM_REPORT_STEP_MIN: usize = 256;

/// How much a shard's memory may change before it updates the keyspace's global total. Bounds
/// the error of [`Keyspace::used_memory`] to `shards × step` without a shared atomic per write.
/// With a memory limit, the step is sized so that bound stays about 3 % of the limit (16 KiB
/// for limits of 32 MiB and more with 64 shards): eviction acts on the total, and a coarse
/// total evicts in bursts far below the limit, or lets writes overshoot it.
/// A time in ms (or a count) as an `i64`, `i64::MAX` if larger: an expiry decoded from the wire
/// format may be.
fn ms_i64(v: u64) -> i64 {
    i64::try_from(v).unwrap_or(i64::MAX)
}

/// A count or length as an `i64` reply.
fn count_i64(n: usize) -> i64 {
    i64::try_from(n).unwrap_or(i64::MAX)
}

/// `ms` in seconds, rounded to nearest.
fn ms_to_secs(ms: i64) -> i64 {
    ms / 1000 + i64::from(ms % 1000 >= 500)
}

fn mem_report_step(max_memory: usize, shards: usize) -> usize {
    if max_memory == 0 {
        return MEM_REPORT_STEP;
    }
    (max_memory / (shards * 32)).clamp(MEM_REPORT_STEP_MIN, MEM_REPORT_STEP)
}
/// Entries examined per eviction.
const EVICTION_SAMPLES: usize = 16;

/// A candidate in the eviction pool, identified by its key's hash and length, not by the key:
/// holding the key's block would keep an overwritten value alive (and copying the key would
/// allocate while evicting). A different key with the same hash, length and access second may
/// be evicted instead, which is as good a victim.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct PoolEntry {
    /// Last access second when sampled (0: expired).
    lru: u32,
    hash: u64,
    len: usize,
}

#[derive(Debug)]
struct Shard {
    map: HamtMap<Entry>,
    /// Live entries with an expiry, by expiry: handles on their blocks.
    expires: BTreeSet<(u64, KeyOf)>,
    /// Deletion markers by stamp, for GC.
    deleted: BTreeSet<(Stamp, KeyOf)>,
    live: usize,
    /// The shard's own HLC, guarded by the shard lock. LWW only compares stamps of one key, and
    /// a key always lives in one shard, so per-shard clocks avoid a global contention point.
    clock: HlcClock,
    /// `clock` for readers that do not take the shard lock ([`Keyspace::hlc`]).
    published: Arc<PublishedClock>,
    mem: usize,
    /// Part of `mem` already added to the keyspace's global total.
    mem_reported: usize,
    /// How far `mem` may move from `mem_reported` before it is reported ([`mem_report_step`]).
    mem_step: usize,
    /// Where the next eviction sample starts: after this hash.
    evict_after: Option<u64>,
    /// The oldest candidates seen across samples, oldest first (Valkey's eviction pool). Keeps
    /// eviction good when a sample window only covers recently used keys.
    evict_pool: Vec<PoolEntry>,
    hits: AtomicU64,
    misses: AtomicU64,
    /// The keyspace's global memory total.
    global_mem: Arc<AtomicUsize>,
    /// Mutations of the whole keyspace, for save rules.
    changes: Arc<AtomicU64>,
}

/// An entry's block in an index of the shard, ordered by the key: one handle (8 bytes) instead
/// of a copy of the key.
#[derive(Clone, Debug)]
struct KeyOf(Kv);

impl KeyOf {
    fn of(e: &Entry) -> Self {
        KeyOf(e.kv().clone())
    }

    fn key(&self) -> &[u8] {
        self.0.key()
    }
}

impl PartialEq for KeyOf {
    fn eq(&self, other: &Self) -> bool {
        self.key() == other.key()
    }
}

impl Eq for KeyOf {}

impl PartialOrd for KeyOf {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for KeyOf {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.key().cmp(other.key())
    }
}

/// Whether `e` holds `value`, as `GET` would return it.
fn holds(e: &Entry, value: &[u8]) -> bool {
    match e.value() {
        ValueRef::Bytes(b) => b == value,
        ValueRef::Counter(c) => c.value().to_string().as_bytes() == value,
        ValueRef::Deleted => false,
    }
}

/// A shard clock's last value, on a cache line of its own: the shard's writer stores it, and
/// a Raft leader reads all of them for every proposal.
#[derive(Debug)]
#[repr(align(64))]
struct PublishedClock(AtomicHlc);

impl Shard {
    fn new(
        max_drift_us: u64,
        global_mem: Arc<AtomicUsize>,
        mem_step: usize,
        changes: Arc<AtomicU64>,
        hasher: KeyHasher,
    ) -> Self {
        Self {
            published: Arc::new(PublishedClock(AtomicHlc::new(max_drift_us))),
            map: HamtMap::with_hasher(hasher),
            expires: BTreeSet::new(),
            deleted: BTreeSet::new(),
            live: 0,
            clock: HlcClock::new(max_drift_us),
            mem: 0,
            mem_reported: 0,
            mem_step,
            evict_after: None,
            evict_pool: Vec::new(),
            hits: AtomicU64::new(0),
            misses: AtomicU64::new(0),
            global_mem,
            changes,
        }
    }

    /// Moves the shard's memory change into `global` once it exceeds the report step.
    fn report_mem(&mut self) {
        let global = &self.global_mem;
        if self.mem.abs_diff(self.mem_reported) >= self.mem_step {
            if self.mem > self.mem_reported {
                global.fetch_add(self.mem - self.mem_reported, Ordering::Relaxed);
            } else {
                global.fetch_sub(self.mem_reported - self.mem, Ordering::Relaxed);
            }
            self.mem_reported = self.mem;
        }
    }

    /// A strictly increasing local timestamp, never below `floor`.
    fn tick(&mut self, floor: Hlc, pt: u64) -> Hlc {
        self.clock.restore(floor);
        let hlc = self.clock.next_local(pt);
        self.published.0.restore(hlc);
        hlc
    }

    /// Markers are indexed by stamp for GC; only live entries by expiry (a placeholder marker
    /// holds an expiry, but nothing to expire).
    fn index_remove(&mut self, e: &Entry) {
        self.mem -= e.mem_size();
        if e.is_deleted() {
            self.deleted.remove(&(e.stamp, KeyOf::of(e)));
        } else {
            if let Some(at) = e.expire_at() {
                self.expires.remove(&(at, KeyOf::of(e)));
            }
            self.live -= 1;
        }
    }

    fn put(&mut self, e: Entry) {
        self.changes.fetch_add(1, Ordering::Relaxed);
        let (expire_at, deleted, version) = (e.expire_at(), e.is_deleted(), e.stamp);
        self.mem += e.mem_size();
        let index = (deleted || expire_at.is_some()).then(|| KeyOf::of(&e));
        // unindex the old entry first: it may share index keys with the new one
        if let Some(old) = self.map.insert(e) {
            self.index_remove(&old);
        }
        match (deleted, expire_at, index) {
            (true, _, Some(k)) => {
                self.deleted.insert((version, k));
            }
            (false, Some(at), Some(k)) => {
                self.expires.insert((at, k));
                self.live += 1;
            }
            _ => self.live += 1,
        }
        self.report_mem();
    }

    /// Changes the entry of `key` in place with `f`, if there is one. `f` must not change what
    /// the indexes hold (key, expiry, deletion, version); memory is accounted for.
    fn update<R>(&mut self, key: &[u8], f: impl FnOnce(&mut Entry) -> R) -> Option<R> {
        let e = self.map.get_mut(key)?;
        let before = (e.mem_size(), e.expire_at(), e.is_deleted(), e.stamp);
        let r = f(e);
        debug_assert_eq!(
            (before.1, before.2, before.3),
            (e.expire_at(), e.is_deleted(), e.stamp),
            "indexed fields changed in place"
        );
        let after = e.mem_size();
        self.mem = self.mem + after - before.0;
        self.changes.fetch_add(1, Ordering::Relaxed);
        self.report_mem();
        Some(r)
    }

    fn remove(&mut self, key: &[u8]) -> Option<Entry> {
        self.changes.fetch_add(1, Ordering::Relaxed);
        let old = self.map.remove(key)?;
        self.index_remove(&old);
        self.report_mem();
        Some(old)
    }

    #[inline]
    fn live(&self, key: &[u8], now_ms: u64) -> Option<&Entry> {
        self.map.get(key).filter(|e| e.is_live(now_ms))
    }
}

/// High bit of a [`Keyspace::scan_then`] cursor in the second keyspace. Cursors of
/// [`Keyspace::scan`] never have it.
pub const SCAN_THEN_CURSOR: u64 = 1 << 63;

/// Bits of a [`Keyspace::scan`] cursor (all but [`SCAN_THEN_CURSOR`]).
const CURSOR_BITS: u32 = 63;

/// The keyspace of one node.
#[derive(Debug)]
pub struct Keyspace {
    shards: Box<[RwLock<Shard>]>,
    /// Hashes keys for the shard (low bits) and the shard's map (high bits): random per
    /// keyspace, so keys cannot be chosen to collide.
    hasher: KeyHasher,
    /// Each shard's clock, readable without its lock.
    clocks: Box<[Arc<PublishedClock>]>,
    mask: usize,
    config: Config,
    clock: Arc<dyn Clock>,
    /// Lower bound for all shard clocks: raised by observed remote and restored timestamps.
    floor: AtomicHlc,
    /// Epoch of counters created on absent keys. Raised by marker GC above every
    /// removed marker, so such counters replace markers other nodes still hold.
    counter_horizon: AtomicHlc,
    /// The highest bucket boundary ack-based marker GC used (multi-master snapshot skip).
    gc_boundary: Mutex<Hlc>,
    /// Stamps handed out for writes not applied yet ([`Keyspace::tick_in_flight`]), with the
    /// epoch (Raft term) they were handed out in. In parts, one per thread (modulo), so
    /// concurrent proposals rarely share a lock; released in batches ([`Keyspace::landed`]).
    in_flight: Box<[Mutex<BTreeMap<Hlc, u64>>]>,
    /// Approximate total of all shards' `mem`.
    mem: Arc<AtomicUsize>,
    changes: Arc<AtomicU64>,
    evict_shard: AtomicUsize,
    expired: AtomicU64,
    evicted: AtomicU64,
}

/// How a [`Writer`] stamps its mutations.
#[derive(Debug, Clone, Copy)]
enum Ctx {
    /// Fresh stamp from the local HLC for every mutation.
    Local,
    /// A stamp and time decided elsewhere, e.g. by the Raft leader. Makes apply deterministic.
    Fixed { stamp: Stamp, now_ms: u64 },
}

/// Executes mutations. Obtain via [`Keyspace::local`] or [`Keyspace::at`].
///
/// A key and a string value are stored in one allocation ([`Kv`]): the key is copied, a value
/// below [`EXTERNAL_MIN`](crate::block::EXTERNAL_MIN) too, a larger one is kept as the [`Bytes`] given. Such a `Bytes` that
/// is a slice of a larger buffer keeps that whole buffer alive for as long as the value lives;
/// copy such slices first (`Bytes::copy_from_slice`), as the RESP server does with its read
/// buffers.
pub struct Writer<'a> {
    ks: &'a Keyspace,
    ctx: Ctx,
}

impl GcRun {
    /// Removes up to `budget` markers (and looks at about as many). `true` once the run is
    /// done. Markers written between steps are taken into account where they fall.
    pub fn step(&mut self, ks: &Keyspace, budget: usize) -> bool {
        let budget = budget.max(1);
        let mut used = 0;
        while used < budget {
            match &mut self.phase {
                GcPhase::Due { shard } => {
                    let Some(lock) = ks.shards.get(*shard) else {
                        let total: usize = ks.shards.iter().map(|s| s.read().deleted.len()).sum();
                        let max = self.params.max_deleted;
                        self.phase = if max == 0 || total <= max {
                            GcPhase::Done
                        } else {
                            GcPhase::Limit {
                                left: total - max,
                                heads: None,
                            }
                        };
                        continue;
                    };
                    let mut s = lock.write();
                    let mut finished = true;
                    while let Some((stamp, key)) = s.deleted.first().cloned() {
                        if used >= budget {
                            finished = false;
                            break;
                        }
                        if self.params.watermark.is_some_and(|w| stamp.hlc <= w) {
                            self.stats.acked += 1;
                        } else if self.params.timeout_us > 0
                            && stamp.hlc.wall.saturating_add(self.params.timeout_us) < self.now_us
                        {
                            self.stats.timeout += 1;
                            let floor = &mut self.stats.unacked_floor;
                            *floor = (*floor).max(Some(stamp.hlc));
                        } else {
                            break;
                        }
                        s.remove(key.key());
                        used += 1;
                    }
                    if finished {
                        *shard += 1;
                    }
                }
                GcPhase::Limit { left, heads } => {
                    let heads = heads.get_or_insert_with(|| {
                        ks.shards
                            .iter()
                            .enumerate()
                            .filter_map(|(i, s)| {
                                s.read().deleted.first().map(|(st, _)| Reverse((*st, i)))
                            })
                            .collect()
                    });
                    if *left == 0 {
                        self.phase = GcPhase::Done;
                        continue;
                    }
                    let Some(Reverse((stamp, i))) = heads.pop() else {
                        self.phase = GcPhase::Done;
                        continue;
                    };
                    let mut s = ks.shards[i].write();
                    // the shard's oldest may have changed between steps
                    if let Some((st, key)) = s.deleted.first().cloned()
                        && st == stamp
                    {
                        s.remove(key.key());
                        *left -= 1;
                        self.stats.limit += 1;
                        let floor = &mut self.stats.unacked_floor;
                        *floor = (*floor).max(Some(stamp.hlc));
                    }
                    if let Some((st, _)) = s.deleted.first() {
                        heads.push(Reverse((*st, i)));
                    }
                    used += 1;
                }
                GcPhase::Done => break,
            }
        }
        if self.mm
            && let Some(floor) = self.stats.unacked_floor
        {
            // counters created from now on (also between steps) must replace markers others
            // may still hold
            ks.raise_counter_horizon(floor.next());
        }
        matches!(self.phase, GcPhase::Done)
    }

    pub fn is_done(&self) -> bool {
        matches!(self.phase, GcPhase::Done)
    }

    /// What the run removed so far.
    pub fn stats(&self) -> GcStats {
        self.stats
    }
}

impl Keyspace {
    pub fn new(config: Config, clock: Arc<dyn Clock>) -> Self {
        let n = config.shards.max(1).next_power_of_two();
        let mem = Arc::new(AtomicUsize::new(0));
        let changes = Arc::new(AtomicU64::new(0));
        let hasher = match config.hash_seed {
            Some(seed) => KeyHasher::with_seed(seed, foldhash::SharedSeed::global_fixed()),
            None => KeyHasher::default(),
        };
        let mem_step = mem_report_step(config.max_memory, n);
        let shards = (0..n)
            .map(|_| {
                RwLock::new(Shard::new(
                    config.max_drift_us,
                    mem.clone(),
                    mem_step,
                    changes.clone(),
                    hasher.clone(),
                ))
            })
            .collect::<Box<[RwLock<Shard>]>>();
        let clocks = shards.iter().map(|s| s.read().published.clone()).collect();
        Self {
            shards,
            hasher,
            clocks,
            mask: n - 1,
            floor: AtomicHlc::new(config.max_drift_us),
            counter_horizon: AtomicHlc::new(0),
            gc_boundary: Mutex::new(Hlc::ZERO),
            in_flight: (0..IN_FLIGHT_PARTS)
                .map(|_| Mutex::new(BTreeMap::new()))
                .collect(),
            config,
            clock,
            mem,
            changes,
            evict_shard: AtomicUsize::new(0),
            expired: AtomicU64::new(0),
            evicted: AtomicU64::new(0),
        }
    }

    pub fn config(&self) -> &Config {
        &self.config
    }

    pub fn clock(&self) -> &Arc<dyn Clock> {
        &self.clock
    }

    fn shard(&self, key: &[u8]) -> &RwLock<Shard> {
        &self.shards[self.shard_of(key)]
    }

    /// The shard `key` lives in. Operations on keys of different shards touch disjoint state
    /// (apart from `max_memory` enforcement), so they can run in parallel in any order.
    #[expect(
        clippy::cast_possible_truncation,
        reason = "the low bits of the hash pick the shard"
    )]
    pub fn shard_of(&self, key: &[u8]) -> usize {
        self.hasher.hash_one(key) as usize & self.mask
    }

    fn now_ms(&self) -> u64 {
        self.clock.now_ms()
    }

    /// The current HLC, without ticking it.
    pub fn hlc(&self) -> Hlc {
        // no shard locks: this runs for every Raft proposal, concurrently with the writers
        self.clocks
            .iter()
            .map(|c| c.0.last())
            .fold(self.floor.last(), Hlc::max)
    }

    /// Merges a remote HLC into the local clock (receive rule of the fork).
    pub fn observe(&self, remote: Hlc) -> Result<Hlc> {
        self.floor.observe(remote, self.clock.now_us())
    }

    /// The epoch of counters created on absent keys.
    pub fn counter_horizon(&self) -> Hlc {
        self.counter_horizon.last()
    }

    /// Raises the counter horizon (never lowers it). Call before removing markers older than
    /// `h`, so no counter is created below a marker another node may still hold.
    pub fn raise_counter_horizon(&self, h: Hlc) {
        self.counter_horizon.restore(h);
    }

    /// Raises the local HLC, e.g. after loading a snapshot.
    pub fn restore_hlc(&self, hlc: Hlc) {
        self.floor.restore(hlc);
    }

    /// A local stamp for a write in shard `s`. The HLC is strictly monotonic per shard, so
    /// `seq` is not needed for uniqueness and stays `0` ([`Stamp`]); replication numbers its own
    /// frames.
    fn next_stamp(&self, s: &mut Shard) -> Stamp {
        let hlc = s.tick(self.floor.last(), self.clock.now_us());
        Stamp::new(hlc, self.config.origin, 0)
    }

    /// A new timestamp above every stamp this keyspace has seen: for a Raft leader stamping an
    /// entry.
    pub fn tick(&self) -> Hlc {
        self.floor.restore(self.hlc());
        self.floor.next_local(self.clock.now_us())
    }

    /// [`Keyspace::tick`] for a write whose effects reach replication only later (a Raft
    /// proposal, replicated when applied): the stamp counts as in flight until
    /// [`Keyspace::landed`], so [`Keyspace::in_flight_floor`] stays at or below it. `epoch` is
    /// the Raft term of the proposal ([`Keyspace::landed`]).
    pub fn tick_in_flight(&self, epoch: u64) -> Hlc {
        // Stamped and registered under one part's lock: a reader of the floor, which reads its
        // time first and then every part, either finds the stamp, or locks the part before
        // the stamp exists, and then the stamp is not older than the reader's time.
        let mut part = self.in_flight[thread_part()].lock();
        let hlc = self.tick();
        part.insert(hlc, epoch);
        hlc
    }

    /// Writes were applied, or will never be (e.g. rejected proposals): releases their
    /// `stamps` (sorted here), and every stamp of an epoch older than `epoch`, the newest epoch
    /// among the applied entries. In Raft, once an entry of a term is applied, a pending entry
    /// of an older term was dropped by the new leader, or it would have been applied before.
    /// One lock per part for a whole batch of entries.
    pub fn landed(&self, epoch: u64, stamps: &mut [Hlc]) {
        stamps.sort_unstable();
        for part in &self.in_flight {
            let mut part = part.lock();
            if !part.is_empty() {
                part.retain(|h, e| *e >= epoch && stamps.binary_search(h).is_err());
            }
        }
    }

    /// The oldest stamp in flight ([`Keyspace::tick_in_flight`]): a write with it may still be
    /// replicated.
    pub fn in_flight_floor(&self) -> Option<Hlc> {
        self.in_flight
            .iter()
            .filter_map(|part| part.lock().keys().next().copied())
            .min()
    }

    /// Stores an entry as it is (snapshot install). Local: no effects, no LWW check.
    pub fn restore_entry(&self, entry: Entry) {
        self.floor.restore(entry.stamp.hlc);
        self.shard(entry.key()).write().put(entry);
    }

    /// A writer that stamps every mutation with the local HLC.
    pub fn local(&self) -> Writer<'_> {
        Writer {
            ks: self,
            ctx: Ctx::Local,
        }
    }

    /// A writer that uses a given stamp and time for all its mutations, e.g. from a Raft entry.
    pub fn at(&self, stamp: Stamp, now_ms: u64) -> Writer<'_> {
        self.floor.restore(stamp.hlc);
        Writer {
            ks: self,
            ctx: Ctx::Fixed { stamp, now_ms },
        }
    }

    // --- reads ---------------------------------------------------------------------------

    /// The value as an integer, without formatting a counter as a string: a counter's value,
    /// or a string value that is an integer (as `INCRBY` accepts it). `Ok(None)` if the key is
    /// missing, [`Error::NotInteger`] for another value, [`Error::Overflow`] for a counter past
    /// the `i64` range.
    pub fn get_int(&self, key: impl AsRef<[u8]>) -> Result<Option<i64>> {
        let key = key.as_ref();
        let now = self.now_ms();
        let shard = self.shard(key).read();
        let Some(e) = shard.live(key, now) else {
            shard.misses.fetch_add(1, Ordering::Relaxed);
            return Ok(None);
        };
        e.lru.touch(now);
        shard.hits.fetch_add(1, Ordering::Relaxed);
        match e.value() {
            // past the `i64` range only after concurrent merges
            ValueRef::Counter(c) => i64::try_from(c.value())
                .map(Some)
                .map_err(|_| Error::Overflow),
            ValueRef::Bytes(b) => parse_i64(b).map(Some).ok_or(Error::NotInteger),
            ValueRef::Deleted => Ok(None),
        }
    }

    /// The value: a handle on the stored block (no copy, no allocation), or a counter's value
    /// as text.
    pub fn get(&self, key: impl AsRef<[u8]>) -> Option<Val> {
        let key = key.as_ref();
        let now = self.now_ms();
        let shard = self.shard(key).read();
        if let Some(e) = shard.live(key, now) {
            e.lru.touch(now);
            shard.hits.fetch_add(1, Ordering::Relaxed);
            e.val()
        } else {
            shard.misses.fetch_add(1, Ordering::Relaxed);
            None
        }
    }

    /// Like `EXISTS`: counts every live key, repeated keys count repeatedly.
    pub fn exists<K: AsRef<[u8]>>(&self, keys: &[K]) -> i64 {
        let now = self.now_ms();
        let n = keys
            .iter()
            .filter(|k| {
                let k = k.as_ref();
                self.shard(k).read().live(k, now).is_some()
            })
            .count();
        count_i64(n)
    }

    /// `TOUCH key...`: counts the live keys and marks them used (LRU), like a read.
    pub fn touch<K: AsRef<[u8]>>(&self, keys: &[K]) -> i64 {
        let now = self.now_ms();
        let n = keys
            .iter()
            .filter(|k| {
                let k = k.as_ref();
                let shard = self.shard(k).read();
                if let Some(e) = shard.live(k, now) {
                    e.lru.touch(now);
                    shard.hits.fetch_add(1, Ordering::Relaxed);
                    true
                } else {
                    shard.misses.fetch_add(1, Ordering::Relaxed);
                    false
                }
            })
            .count();
        count_i64(n)
    }

    /// `EXPIRETIME`: like [`Keyspace::pexpiretime`], in seconds rounded to nearest.
    pub fn expiretime(&self, key: impl AsRef<[u8]>) -> i64 {
        let key = key.as_ref();
        match self.pexpiretime(key) {
            ms if ms < 0 => ms,
            ms => ms_to_secs(ms),
        }
    }

    /// `PEXPIRETIME`: `-2` missing, `-1` no expiry, else the absolute expiry in ms.
    pub fn pexpiretime(&self, key: impl AsRef<[u8]>) -> i64 {
        let key = key.as_ref();
        let now = self.now_ms();
        match self.shard(key).read().live(key, now) {
            None => -2,
            Some(e) => e.expire_at().map_or(-1, ms_i64),
        }
    }

    /// `PTTL`: `-2` missing, `-1` no expiry, else the remaining ms.
    pub fn pttl(&self, key: impl AsRef<[u8]>) -> i64 {
        let key = key.as_ref();
        let now = self.now_ms();
        match self.shard(key).read().live(key, now) {
            None => -2,
            Some(e) => e
                .expire_at()
                .map_or(-1, |at| ms_i64(at.saturating_sub(now))),
        }
    }

    /// `TTL`: like [`Keyspace::pttl`], rounded to seconds the way Valkey does.
    pub fn ttl(&self, key: impl AsRef<[u8]>) -> i64 {
        let key = key.as_ref();
        match self.pttl(key) {
            ms if ms < 0 => ms,
            ms => ms_to_secs(ms),
        }
    }

    /// The raw entry including deletion markers and expired entries, for replication and tests.
    pub fn entry(&self, key: impl AsRef<[u8]>) -> Option<Entry> {
        let key = key.as_ref();
        self.shard(key).read().map.get(key).cloned()
    }

    /// `DBSIZE`: live keys, including expired ones not swept yet (as in Valkey).
    pub fn dbsize(&self) -> usize {
        self.shards.iter().map(|s| s.read().live).sum()
    }

    pub fn stats(&self) -> Stats {
        let base = Stats {
            expired: self.expired.load(Ordering::Relaxed),
            evicted: self.evicted.load(Ordering::Relaxed),
            ..Stats::default()
        };
        self.shards.iter().fold(base, |mut acc, s| {
            let s = s.read();
            acc.keys += s.live;
            acc.memory += s.mem;
            acc.hits += s.hits.load(Ordering::Relaxed);
            acc.misses += s.misses.load(Ordering::Relaxed);
            acc.deleted += s.deleted.len();
            acc
        })
    }

    /// All live `(key, value)` pairs whose key starts with `prefix`, from a point-in-time copy
    /// of each shard. Visits every key: the shards are hash tries, not ordered by key.
    pub fn scan_prefix(&self, prefix: impl AsRef<[u8]>) -> Vec<(Key, Val)> {
        let prefix = prefix.as_ref();
        let now = self.now_ms();
        let mut out = Vec::new();
        for shard in &self.shards {
            let map = shard.read().map.clone(); // O(1)
            for (_, e) in &map {
                if e.key().starts_with(prefix)
                    && e.is_live(now)
                    && let Some(v) = e.val()
                {
                    out.push((e.kv().to_key(), v));
                }
            }
        }
        out
    }

    /// `KEYS pattern`: every live key matching the glob `pattern`, from a point-in-time copy
    /// of each shard, in no particular order. A pattern without special characters is one
    /// lookup; any other visits every key.
    pub fn keys(&self, pattern: impl AsRef<[u8]>) -> Vec<Key> {
        let pattern = pattern.as_ref();
        let now = self.now_ms();
        if literal_prefix(pattern).len() == pattern.len() {
            let shard = self.shard(pattern).read();
            return shard
                .live(pattern, now)
                .map(|e| e.kv().to_key())
                .into_iter()
                .collect();
        }
        let all = pattern == b"*";
        let mut out = Vec::new();
        for shard in &self.shards {
            let map = shard.read().map.clone(); // O(1)
            for (_, e) in &map {
                if e.is_live(now) && (all || glob_match(pattern, e.key(), false)) {
                    out.push(e.kv().to_key());
                }
            }
        }
        out
    }

    /// Whether any live key starts with `prefix` (stops at the first). Visits every key in
    /// the worst case.
    pub fn has_prefix(&self, prefix: impl AsRef<[u8]>) -> bool {
        let prefix = prefix.as_ref();
        let now = self.now_ms();
        self.shards.iter().any(|shard| {
            shard
                .read()
                .map
                .iter()
                .any(|(_, e)| e.key().starts_with(prefix) && e.is_live(now))
        })
    }

    /// Every entry (including markers), sorted by key. For snapshots and convergence checks.
    pub fn entries(&self) -> Vec<Entry> {
        let mut all: Vec<Entry> = self
            .shards
            .iter()
            .flat_map(|s| {
                let map = s.read().map.clone();
                map.iter().map(|(_, e)| e.clone()).collect::<Vec<_>>()
            })
            .collect();
        all.sort_by(|a, b| a.key().cmp(b.key()));
        all
    }

    /// `SCAN cursor [MATCH pattern] [COUNT count]`. Returns the next cursor (`0` when done) and
    /// the matching keys. Every key that exists for the whole scan is returned exactly once.
    ///
    /// Cursors are stateless, like Valkey's: the shard in the top bits, then the leading bits
    /// of the hash of the next key to look at (keys are visited in hash order). Any cursor is
    /// accepted. A cursor means something only to the keyspace that returned it: hashes are
    /// seeded per keyspace, so other nodes and restarts order keys differently.
    pub fn scan(
        &self,
        cursor: u64,
        pattern: Option<&[u8]>,
        count: usize,
    ) -> Result<(u64, Vec<Key>)> {
        let count = count.max(1);
        let now = self.now_ms();
        // a pattern without special characters names one key: a lookup, done in one page
        if let Some(p) = pattern.filter(|p| literal_prefix(p).len() == p.len()) {
            let shard = self.shard(p).read();
            let key = shard.live(p, now).map(|e| e.kv().to_key());
            return Ok((0, key.into_iter().collect()));
        }
        // The keys of a shard share the low hash bits (`shard_of`), so a cursor keeps the
        // shard and the `pos_bits` leading hash bits: all but one bit of each hash.
        let pos_bits = CURSOR_BITS - self.shards.len().trailing_zeros();
        let shift = 64 - pos_bits;
        let cursor = cursor & !SCAN_THEN_CURSOR;
        let mut shard = (cursor >> pos_bits) as usize;
        let mut start = cursor & ((1 << pos_bits) - 1);
        let mut keys = Vec::new();
        let mut examined = 0;

        while shard < self.shards.len() {
            let map = self.shards[shard].read().map.clone(); // O(1)
            let mut last = None;
            for (hash, e) in map.iter_from((start << shift).checked_sub(1)) {
                // stop only between keys of different positions: none is returned twice
                let pos = hash >> shift;
                if examined >= count && last != Some(pos) {
                    return Ok((((shard as u64) << pos_bits) | pos, keys));
                }
                examined += 1;
                last = Some(pos);
                if e.is_live(now) && pattern.is_none_or(|p| glob_match(p, e.key(), false)) {
                    keys.push(e.kv().to_key());
                }
            }
            shard += 1;
            start = 0;
        }
        Ok((0, keys))
    }

    /// [`Keyspace::scan`] over this keyspace, then `then` (a node's cluster keys, then its
    /// node-local ones). A cursor in `then` has [`SCAN_THEN_CURSOR`] set; the page that
    /// finishes this keyspace also has the first keys of `then`. Every key that exists in one
    /// of them for the whole scan is returned exactly once.
    pub fn scan_then(
        &self,
        then: &Keyspace,
        cursor: u64,
        pattern: Option<&[u8]>,
        count: usize,
    ) -> Result<(u64, Vec<Key>)> {
        let tag = |c: u64| if c == 0 { 0 } else { c | SCAN_THEN_CURSOR };
        if cursor & SCAN_THEN_CURSOR != 0 {
            let (next, keys) = then.scan(cursor & !SCAN_THEN_CURSOR, pattern, count)?;
            return Ok((tag(next), keys));
        }
        let (next, mut keys) = self.scan(cursor, pattern, count)?;
        if next != 0 {
            return Ok((next, keys));
        }
        let (next, more) = then.scan(0, pattern, count)?;
        keys.extend(more);
        Ok((tag(next), keys))
    }

    // --- maintenance ---------------------------------------------------------------------

    /// Active expiry: turns up to `max` expired entries into deletion markers (or removes them).
    /// Expiry is local and never replicated. Returns how many expired.
    pub fn expire_cycle(&self, max: usize) -> usize {
        let now = self.now_ms();
        let mut done = 0;
        for shard in &self.shards {
            if done >= max {
                break;
            }
            let mut s = shard.write();
            while done < max {
                let Some((at, key)) = s.expires.first().cloned() else {
                    break;
                };
                if now <= at {
                    break;
                }
                let Some(e) = s.remove(key.key()) else {
                    s.expires.remove(&(at, key));
                    continue;
                };
                if self.config.keep_deleted {
                    s.put(marker(e.key(), e.stamp, e.scope));
                }
                done += 1;
                self.expired.fetch_add(1, Ordering::Relaxed);
            }
        }
        done
    }

    /// Removes deletion markers acked by every peer, the oldest beyond `max_deleted`, and those
    /// past the timeout.
    pub fn gc_deleted(&self, params: GcParams) -> GcStats {
        self.gc_deleted_at(params, self.clock.now_us())
    }

    /// Multi-master marker GC: removes markers older than the bucket `boundary` the
    /// watermark passed (raising the counter horizon there first), and by `max_deleted` /
    /// timeout (raising the horizon above the newest such marker). Deterministic for a given
    /// `now_us`, so a Raft cluster can run it as a log entry. In one go: see
    /// [`Keyspace::mm_gc_start`] for steps.
    pub fn mm_gc(
        &self,
        boundary: Option<Hlc>,
        max_deleted: usize,
        timeout_us: u64,
        now_us: u64,
    ) -> GcStats {
        let mut run = self.mm_gc_start(boundary, max_deleted, timeout_us, now_us);
        while !run.step(self, usize::MAX) {}
        run.stats()
    }

    /// [`Keyspace::mm_gc`] in steps ([`GcRun::step`]). Deterministic as well: the same steps on
    /// the same keyspace remove the same markers.
    pub fn mm_gc_start(
        &self,
        boundary: Option<Hlc>,
        max_deleted: usize,
        timeout_us: u64,
        now_us: u64,
    ) -> GcRun {
        if let Some(b) = boundary {
            // Only if markers below the boundary are about to go: then counters created from
            // now on must replace them where others still hold them. Not moving the horizon
            // otherwise keeps it equal across clusters, so concurrently created counters merge.
            let removes = self
                .shards
                .iter()
                .any(|s| s.read().deleted.first().is_some_and(|(st, _)| st.hlc < b));
            if removes {
                self.raise_counter_horizon(b);
            }
            let mut g = self.gc_boundary.lock();
            *g = (*g).max(b);
        }
        let mut run = self.gc_start(
            GcParams {
                watermark: boundary.map(Hlc::prev),
                max_deleted,
                timeout_us,
            },
            now_us,
        );
        run.mm = true;
        run
    }

    /// The highest bucket boundary [`Keyspace::mm_gc`] used: markers below it were removed, so
    /// an entry older than it, for a key absent here, was deleted here.
    pub fn gc_boundary(&self) -> Hlc {
        *self.gc_boundary.lock()
    }

    /// Raises the GC boundary (never lowers it), e.g. after loading a snapshot.
    pub fn restore_gc_boundary(&self, h: Hlc) {
        let mut b = self.gc_boundary.lock();
        *b = (*b).max(h);
    }

    /// Mutations since the keyspace was created (puts and removes), for save rules.
    #[inline]
    pub fn changes(&self) -> u64 {
        self.changes.load(Ordering::Relaxed)
    }

    /// [`Keyspace::gc_deleted`] at a given time, in one go: see [`Keyspace::gc_start`] for
    /// steps.
    pub fn gc_deleted_at(&self, params: GcParams, now_us: u64) -> GcStats {
        let mut run = self.gc_start(params, now_us);
        while !run.step(self, usize::MAX) {}
        run.stats()
    }

    /// [`Keyspace::gc_deleted_at`] in steps ([`GcRun::step`]).
    pub fn gc_start(&self, params: GcParams, now_us: u64) -> GcRun {
        GcRun {
            params,
            now_us,
            mm: false,
            phase: GcPhase::Due { shard: 0 },
            stats: GcStats::default(),
        }
    }

    /// Approximate bytes used by entries and keys: the error is below shards × 16 KiB, and about
    /// 3 % of `max_memory` if one is set (the report step follows the limit).
    #[inline]
    pub fn used_memory(&self) -> usize {
        self.mem.load(Ordering::Relaxed)
    }

    /// Enforces `max_memory` before a write: evicts with `AllKeysLru`, fails with `NoEviction`.
    /// Evictions are local and produce no effects.
    pub fn make_room(&self) -> Result<()> {
        let max = self.config.max_memory;
        if max == 0 || self.used_memory() <= max {
            return Ok(());
        }
        if self.config.eviction == Eviction::NoEviction {
            return Err(Error::Oom);
        }
        let mut idle_shards = 0;
        while self.used_memory() > max && idle_shards < self.shards.len() {
            let idx = self.evict_shard.fetch_add(1, Ordering::Relaxed) & self.mask;
            if self.evict_one(idx) {
                idle_shards = 0;
            } else {
                idle_shards += 1;
            }
        }
        Ok(())
    }

    /// Evicts the least recently used of a window of entries in shard `idx`, starting where the
    /// last sample ended. Expired entries go first. Returns `false` if the shard has no live entry.
    fn evict_one(&self, idx: usize) -> bool {
        let now = self.now_ms();
        let mut guard = self.shards[idx].write();
        let s = &mut *guard;
        let lru_of = |e: &Entry| if e.is_expired(now) { 0 } else { e.lru.get() };

        // sample a window into the pool, from where the last one ended (wrapping around); the
        // map is borrowed, not cloned: evicting while a clone is alive would copy its nodes
        let mut last = None;
        let mut sampled = 0;
        let (map, pool) = (&s.map, &mut s.evict_pool);
        let window = map.iter_from(s.evict_after).chain(map.iter());
        // examine up to 4× the samples, so runs of deletion markers don't stop the search
        for (hash, e) in window.take(EVICTION_SAMPLES * 4) {
            last = Some(hash);
            if e.is_deleted() {
                continue;
            }
            let len = e.key().len();
            if !pool.iter().any(|p| p.hash == hash && p.len == len) {
                pool.push(PoolEntry {
                    lru: lru_of(e),
                    hash,
                    len,
                });
            }
            sampled += 1;
            if sampled >= EVICTION_SAMPLES {
                break;
            }
        }
        s.evict_after = last;
        s.evict_pool.sort_by_key(|p| p.lru);
        s.evict_pool.truncate(EVICTION_SAMPLES);

        // evict the oldest pool entry that is still what the pool thinks it is
        while !s.evict_pool.is_empty() {
            let p = s.evict_pool.remove(0);
            // still there and not used since it was sampled (a handle, to remove it by key)
            let Some(kv) = s
                .map
                .find_hashed(p.hash, |e| {
                    e.key().len() == p.len && !e.is_deleted() && lru_of(e) == p.lru
                })
                .map(|e| e.kv().clone())
            else {
                continue;
            };
            let key = kv.key();
            if let Some(e) = s.remove(key)
                && self.config.keep_deleted
            {
                // keep the clock, like expiry: an evicted key must not come back from a stale
                // frame
                s.put(marker(key, e.stamp, e.scope));
            }
            self.evicted.fetch_add(1, Ordering::Relaxed);
            return true;
        }
        false
    }

    /// Drops everything without producing effects (`FLUSHDB` is not replicated).
    pub fn flush_local(&self) {
        let mut old = Vec::with_capacity(self.shards.len());
        for shard in &self.shards {
            let mut s = shard.write();
            // keep the clock: stamps must stay monotonic across a flush
            let clock = s.clock.clone();
            let published = s.published.clone();
            let reported = s.mem_reported;
            self.mem.fetch_sub(reported, Ordering::Relaxed);
            let mut fresh = Shard::new(
                self.config.max_drift_us,
                self.mem.clone(),
                s.mem_step,
                self.changes.clone(),
                self.hasher.clone(),
            );
            fresh.clock = clock;
            fresh.published = published;
            // the old shard's accounting is already taken out of the total
            let mut gone = std::mem::replace(&mut *s, fresh);
            gone.mem_reported = 0;
            gone.mem = 0;
            old.push(gone);
            self.changes.fetch_add(1, Ordering::Relaxed);
        }
        // freeing every entry takes as long as the keyspace is large: not under the locks, and
        // not on the caller's task if there is a place for it
        match &self.config.drop_off_task {
            Some(DropOffTask(run)) => run(Box::new(move || drop(old))),
            None => drop(old),
        }
    }

    // --- replication ---------------------------------------------------------------------

    /// A point-in-time copy of every shard (O(shards)), for snapshot transfer and merges.
    pub fn snapshot(&self) -> Snapshot {
        Snapshot {
            shards: self.shards.iter().map(|s| s.read().map.clone()).collect(),
        }
    }

    /// Applies a replicated effect with the LWW and CRDT rules: the newest version wins, and
    /// within a version the later expiry ([`Entry`]). Expiry is ignored for ordering: an expired
    /// entry still orders by its stamp. Returns `true` if the keyspace changed.
    pub fn apply(&self, effect: &Effect) -> bool {
        // replicated writes are never refused: with `NoEviction` the limit is exceeded instead
        self.make_room().ok();
        let now = self.now_ms();
        let mut s = self.shard(&effect.key).write();
        let cur = s.map.get(&effect.key);
        if let Some(cur) = cur
            && !cur.is_deleted()
            && cur.scope != effect.scope
        {
            return false;
        }
        let key = &effect.key;
        match &effect.op {
            EffectOp::Set {
                value,
                expire_at,
                stamp,
            } => {
                let entry = match cur {
                    Some(c) if c.stamp > *stamp => return false,
                    // this version again (a resend, or a snapshot merge): the later expiry wins;
                    // a placeholder gets its value, a marker of local expiry or eviction stays
                    Some(c) if c.stamp == *stamp => {
                        let mut e = c.clone();
                        let filled = c.is_placeholder();
                        if filled {
                            e = Entry::with_kv(
                                Kv::join(key, value),
                                c.expire_at(),
                                c.stamp,
                                effect.scope,
                                Lru::new(now),
                            );
                        } else if c.is_deleted() {
                            return false;
                        }
                        if !e.raise_expiry(*expire_at) && !filled {
                            return false;
                        }
                        e
                    }
                    _ => Entry::with_kv(
                        Kv::join(key, value),
                        *expire_at,
                        *stamp,
                        effect.scope,
                        Lru::new(now),
                    ),
                };
                s.put(entry);
                true
            }
            EffectOp::Del { stamp } => {
                if cur.is_some_and(|c| c.stamp >= *stamp) {
                    return false;
                }
                if self.config.keep_deleted {
                    s.put(Entry::marker(key, *stamp, effect.scope));
                } else {
                    s.remove(key);
                }
                true
            }
            EffectOp::Expire { version, expire_at } => match cur {
                // aimed at a version that has been replaced
                Some(c) if c.stamp > *version => false,
                Some(c) if c.stamp == *version => {
                    if c.is_deleted() && !c.is_placeholder() {
                        return false;
                    }
                    let mut e = c.clone();
                    if !e.raise_expiry(Some(*expire_at)) {
                        return false;
                    }
                    s.put(e);
                    true
                }
                // The version has not arrived yet (it comes from another origin): its expiry
                // waits in a placeholder, which also hides the older version it replaces.
                _ if self.config.keep_deleted => {
                    let mut m = Entry::marker(key, *version, effect.scope);
                    m.set_expire_at(Some(*expire_at));
                    s.put(m);
                    true
                }
                _ => false,
            },
            EffectOp::Counter {
                epoch,
                base,
                origin,
                part,
                expire_at,
            } => {
                let mut entry = match cur {
                    Some(c) if c.stamp > *epoch => return false,
                    Some(c) if c.stamp == *epoch => match c.value() {
                        ValueRef::Counter(_) => c.clone(),
                        // the plain value the counter was created from (its expiry carries
                        // over), or the placeholder or marker of this version
                        ValueRef::Bytes(_) | ValueRef::Deleted => {
                            counter_entry(key, *epoch, *base, c.expire_at(), effect.scope, now)
                        }
                    },
                    _ => counter_entry(key, *epoch, *base, None, effect.scope, now),
                };
                let raised = entry.raise_expiry(*expire_at);
                let counter = entry.counter_mut().expect("a counter");
                let changed = counter.merge_part(*origin, *part);
                // a new counter, or one replacing another epoch or another kind of value
                let created = cur.is_none_or(|c| {
                    c.stamp != *epoch || !matches!(c.value(), ValueRef::Counter(_))
                });
                let any = changed || created || raised;
                if any {
                    s.put(entry);
                }
                any
            }
        }
    }
}

/// A deletion marker at `stamp`, also of local expiry and eviction (it keeps the clock, so a
/// stale frame cannot bring the key back).
fn marker(key: &[u8], stamp: Stamp, scope: Scope) -> Entry {
    Entry::new(key, Value::Deleted, None, stamp, scope, Lru::default())
}

fn counter_entry(
    key: &[u8],
    epoch: Stamp,
    base: i64,
    expire_at: Option<u64>,
    scope: Scope,
    now_ms: u64,
) -> Entry {
    Entry::new(
        key,
        Value::Counter(PnCounter::new(base)),
        expire_at,
        epoch,
        scope,
        Lru::new(now_ms),
    )
}

/// Valkey's `string2ll`: optional `-`, no `+`, no leading zeros, no `-0`, no whitespace.
pub fn parse_i64(b: &[u8]) -> Option<i64> {
    let digits = b.strip_prefix(b"-").unwrap_or(b);
    if digits.is_empty() || digits.len() > 19 || !digits.iter().all(u8::is_ascii_digit) {
        return None;
    }
    if digits[0] == b'0' && (digits.len() > 1 || b.len() > 1) {
        return None;
    }
    std::str::from_utf8(b).ok()?.parse().ok()
}

impl Writer<'_> {
    fn now_ms(&self) -> u64 {
        match self.ctx {
            Ctx::Local => self.ks.now_ms(),
            Ctx::Fixed { now_ms, .. } => now_ms,
        }
    }

    fn stamp(&self, s: &mut Shard) -> Stamp {
        match self.ctx {
            Ctx::Local => self.ks.next_stamp(s),
            Ctx::Fixed { stamp, .. } => stamp,
        }
    }

    fn origin(&self) -> OriginId {
        match self.ctx {
            Ctx::Local => self.ks.config.origin,
            Ctx::Fixed { stamp, .. } => stamp.origin,
        }
    }

    /// Deletes a live entry under the shard lock and returns the effect.
    fn delete(&self, s: &mut Shard, key: &[u8], scope: Scope) -> Effect {
        let stamp = self.stamp(s);
        let key = if self.ks.config.keep_deleted {
            let m = marker(key, stamp, scope);
            let key = m.kv().to_key();
            s.put(m);
            key
        } else {
            match s.remove(key) {
                // the removed block as the effect's key: no allocation, but it holds the value
                // for as long as the effect lives (multi-master log, Raft hooks), so only a
                // small one
                Some(old) if old.kv().value().len() < crate::block::EXTERNAL_MIN => {
                    old.kv().to_key()
                }
                _ => Key::new(key),
            }
        };
        Effect {
            key,
            scope,
            op: EffectOp::Del { stamp },
        }
    }

    /// `SET key value [NX|XX|IFEQ v|IFNE v] [GET] [EX|PX|EXAT|PXAT|KEEPTTL]`. Key and value go
    /// into one block ([`Kv::new`]): the key copied, the value copied or, if owned and large,
    /// kept.
    pub fn set<'v>(
        &self,
        key: impl AsRef<[u8]>,
        value: impl Into<Source<'v>>,
        opts: SetOpts,
    ) -> Result<Out<SetReply>> {
        self.set_kv(Kv::new(key.as_ref(), value), opts)
    }

    /// [`Writer::set`] of a block made already: stored as it is.
    #[expect(
        clippy::needless_pass_by_value,
        reason = "SetOpts by value like every write, from the builder chain"
    )]
    pub fn set_kv(&self, kv: Kv, opts: SetOpts) -> Result<Out<SetReply>> {
        let now = self.now_ms();
        let expire_at = resolve_expiry(opts.expiry, now, "set")?;
        self.ks.make_room()?;

        let mut s = self.ks.shard(kv.key()).write();
        // one lookup: the stored entry (also a marker or an expired one) and the live view of it
        let held = s.map.get(kv.key()).cloned();
        let cur = held.as_ref().filter(|e| e.is_live(now));
        let old = if opts.get {
            cur.as_ref().and_then(|e| e.val())
        } else {
            None
        };
        let proceed = match &opts.cond {
            Cond::Always => true,
            Cond::Nx => cur.is_none(),
            Cond::Xx => cur.is_some(),
            Cond::IfEq(v) => cur.is_some_and(|c| holds(c, v)),
            Cond::IfNe(v) => cur.is_none_or(|c| !holds(c, v)),
        };
        if !proceed {
            return Ok(Out {
                reply: SetReply {
                    applied: false,
                    old,
                },
                effects: Effects::new(),
            });
        }
        if let Some(c) = &cur
            && c.scope != opts.scope
        {
            return Err(Error::ScopeMismatch);
        }
        let effects = self.write_value(
            &mut s,
            kv,
            opts.expiry,
            expire_at,
            opts.scope,
            held.as_ref(),
            now,
        );
        // unlocked before the clone of the old entry is dropped: if it holds the last reference,
        // the old value is freed outside the shard lock
        drop(s);
        Ok(Out {
            reply: SetReply { applied: true, old },
            effects,
        })
    }

    /// Writes `value` under the shard lock, conditions and scope checked: the `SET` part of
    /// `SET` and `MSET`. `held` is the key's stored entry, if any. An expiry in the past deletes
    /// the key right away, for `MSETEX` too: keys expire only actively, so a stored one would
    /// stay visible until swept. Every write is a new version, with its own expiry: `KEEPTTL`
    /// copies the current one.
    #[expect(
        clippy::too_many_arguments,
        reason = "the shard lock's state, passed down"
    )]
    fn write_value(
        &self,
        s: &mut Shard,
        kv: Kv,
        expiry: Expiry,
        expire_at: Option<u64>,
        scope: Scope,
        held: Option<&Entry>,
        now: u64,
    ) -> Effects {
        let cur = held.filter(|e| e.is_live(now));
        if let Some(at) = expire_at
            && at <= now
        {
            return match cur {
                Some(c) => smallvec![self.delete(s, kv.key(), c.scope)],
                None => Effects::new(),
            };
        }
        let stamp = self.stamp(s);
        let expire_at = match (expiry, cur) {
            (Expiry::KeepTtl, Some(c)) => c.expire_at(),
            _ => expire_at,
        };
        let e = Entry::with_kv(kv, expire_at, stamp, scope, Lru::new(now));
        let effect = Effect {
            key: e.kv().to_key(),
            scope,
            op: EffectOp::Set {
                value: e.kv().val(),
                expire_at,
                stamp,
            },
        };
        s.put(e);
        smallvec![effect]
    }

    /// `MSET` / `MSETNX` / `MSETEX`: sets every pair, or none if `opts.cond` (`NX` / `XX`,
    /// checked for every key first) fails. Returns whether it set them. A key given twice gets
    /// its last value. `GET`, `IFEQ` and `IFNE` are a syntax error.
    ///
    /// Atomic when applied through Raft (a multi-shard entry is applied alone). On a local
    /// writer the check and the writes are separate steps per shard against concurrent writers.
    #[expect(
        clippy::needless_pass_by_value,
        reason = "SetOpts by value like every write, from the builder chain"
    )]
    pub fn mset(&self, pairs: Vec<Kv>, opts: SetOpts) -> Result<Out<bool>> {
        if opts.get || matches!(opts.cond, Cond::IfEq(_) | Cond::IfNe(_)) {
            return Err(Error::Syntax);
        }
        let now = self.now_ms();
        let expire_at = resolve_expiry(opts.expiry, now, "msetex")?;
        // one write per key: with a fixed stamp (Raft), two writes of a key would carry the
        // same stamp and merge differently elsewhere
        let mut index: HashMap<Key, usize> = HashMap::with_capacity(pairs.len());
        let mut unique: Vec<Kv> = Vec::with_capacity(pairs.len());
        for kv in pairs {
            if let Some(&i) = index.get(kv.key()) {
                unique[i] = kv;
            } else {
                index.insert(kv.to_key(), unique.len());
                unique.push(kv);
            }
        }
        for kv in &unique {
            let k = kv.key();
            let s = self.ks.shard(k).read();
            let cur = s.live(k, now);
            let fails = match opts.cond {
                Cond::Nx => cur.is_some(),
                Cond::Xx => cur.is_none(),
                _ => false,
            };
            if fails {
                return Ok(Out {
                    reply: false,
                    effects: Effects::new(),
                });
            }
            if cur.is_some_and(|c| c.scope != opts.scope) {
                return Err(Error::ScopeMismatch);
            }
        }
        self.ks.make_room()?;
        let mut effects = Effects::with_capacity(unique.len());
        for kv in unique {
            let mut s = self.ks.shard(kv.key()).write();
            let held = s.map.get(kv.key()).cloned();
            effects.extend(self.write_value(
                &mut s,
                kv,
                opts.expiry,
                expire_at,
                opts.scope,
                held.as_ref(),
                now,
            ));
            drop(s); // before the old entry's clone, see `set_kv`
        }
        Ok(Out {
            reply: true,
            effects,
        })
    }

    /// Changes the TTL of the live key `cur` under the shard lock. A later expiry raises it
    /// within the key's version (`Expire`, merges with concurrent writes); an earlier one or
    /// none (`PERSIST`) writes a new version with the same value, which races concurrent writes
    /// of the key like a `SET` (a counter restarts at its value, with a new epoch; a value past
    /// the `i64` range after concurrent merges restarts at `i64::MAX` or `i64::MIN`).
    fn write_expiry(
        &self,
        s: &mut Shard,
        key: &[u8],
        cur: &Entry,
        expire_at: Option<u64>,
    ) -> Effects {
        let effect = |op| Effect {
            key: cur.kv().to_key(),
            scope: cur.scope,
            op,
        };
        if max_expiry(cur.expire_at(), expire_at) == expire_at {
            let Some(at) = expire_at.filter(|_| expire_at != cur.expire_at()) else {
                return Effects::new(); // unchanged
            };
            let mut e = cur.clone();
            e.set_expire_at(expire_at);
            s.put(e);
            return smallvec![effect(EffectOp::Expire {
                version: cur.stamp,
                expire_at: at,
            })];
        }
        let stamp = self.stamp(s);
        let (entry, op) = match cur.value() {
            ValueRef::Bytes(_) => (
                {
                    let mut e = cur.clone();
                    e.stamp = stamp;
                    e.set_expire_at(expire_at);
                    e
                },
                EffectOp::Set {
                    value: cur.kv().val(),
                    expire_at,
                    stamp,
                },
            ),
            ValueRef::Counter(c) => {
                let v = c.value();
                let base = i64::try_from(v).unwrap_or(if v < 0 { i64::MIN } else { i64::MAX });
                let mut e = counter_entry(key, stamp, base, expire_at, cur.scope, 0);
                e.lru = cur.lru.clone();
                let op = EffectOp::Counter {
                    epoch: stamp,
                    base,
                    origin: OriginId(0),
                    part: Part::default(),
                    expire_at,
                };
                (e, op)
            }
            ValueRef::Deleted => unreachable!("live entries are never deleted"),
        };
        s.put(entry);
        smallvec![effect(op)]
    }

    /// `EXPIRE` / `PEXPIRE` / `EXPIREAT` / `PEXPIREAT key time [NX|XX|GT|LT]`: `1` if the TTL
    /// was set (or the key deleted, for a time not in the future), `0` if the key is missing or
    /// the condition failed. See [`Entry`] for how it merges.
    pub fn expire(
        &self,
        key: impl AsRef<[u8]>,
        time: ExpireTime,
        cond: ExpireCond,
    ) -> Result<Out<i64>> {
        let key = key.as_ref();
        let now = self.now_ms();
        let when = time.resolve(now)?;
        let none = Out {
            reply: 0,
            effects: Effects::new(),
        };
        let mut s = self.ks.shard(key).write();
        let Some(cur) = s.live(key, now).cloned() else {
            return Ok(none);
        };
        if !cond.holds(cur.expire_at().map(ms_i64), when) {
            return Ok(none);
        }
        let effects = if when <= ms_i64(now) {
            smallvec![self.delete(&mut s, key, cur.scope)]
        } else {
            // positive: later than now
            self.write_expiry(&mut s, key, &cur, Some(when.cast_unsigned()))
        };
        drop(s); // before the old entry's clone, see `set_kv`
        Ok(Out { reply: 1, effects })
    }

    /// `PERSIST key`: `1` if the key had a TTL and lost it.
    pub fn persist(&self, key: impl AsRef<[u8]>) -> Out<i64> {
        let key = key.as_ref();
        let now = self.now_ms();
        let mut s = self.ks.shard(key).write();
        match s.live(key, now).cloned() {
            Some(cur) if cur.expire_at().is_some() => Out {
                reply: 1,
                effects: self.write_expiry(&mut s, key, &cur, None),
            },
            _ => Out {
                reply: 0,
                effects: Effects::new(),
            },
        }
    }

    /// `GETEX key [EX|PX|EXAT|PXAT time|PERSIST]`: the value, and the TTL changed as asked. An
    /// `EXAT` / `PXAT` time not in the future deletes the key (the value is still returned).
    pub fn get_ex(&self, key: impl AsRef<[u8]>, opt: GetEx) -> Result<Out<Option<Val>>> {
        let key = key.as_ref();
        let now = self.now_ms();
        let invalid = Error::InvalidExpire("getex");
        // validated before the key is looked up: an invalid time fails for a missing key too
        let when = match opt {
            GetEx::Keep | GetEx::Persist => None,
            GetEx::Ex(v) | GetEx::Px(v) | GetEx::ExAt(v) | GetEx::PxAt(v) => {
                let seconds = matches!(opt, GetEx::Ex(_) | GetEx::ExAt(_));
                if v <= 0 || (seconds && v > i64::MAX / 1000) {
                    return Err(invalid);
                }
                let ms = if seconds { v * 1000 } else { v };
                Some(match opt {
                    GetEx::Ex(_) | GetEx::Px(_) => {
                        if ms > i64::MAX - ms_i64(now) {
                            return Err(invalid);
                        }
                        ms + ms_i64(now)
                    }
                    _ => ms,
                })
            }
        };
        let mut s = self.ks.shard(key).write();
        // a read: touch the stored entry (a clone's LRU is its own)
        let Some(cur) = s.live(key, now).map(|e| {
            e.lru.touch(now);
            e.clone()
        }) else {
            return Ok(Out {
                reply: None,
                effects: Effects::new(),
            });
        };
        let effects = match (opt, when) {
            (GetEx::ExAt(_) | GetEx::PxAt(_), Some(w)) if w <= ms_i64(now) => {
                smallvec![self.delete(&mut s, key, cur.scope)]
            }
            // positive: checked above
            (_, Some(w)) => self.write_expiry(&mut s, key, &cur, Some(w.cast_unsigned())),
            (GetEx::Persist, None) if cur.expire_at().is_some() => {
                self.write_expiry(&mut s, key, &cur, None)
            }
            _ => Effects::new(),
        };
        Ok(Out {
            reply: cur.val(),
            effects,
        })
    }

    /// Writes a new value of `key` computed from the current one, as a new version with the TTL
    /// kept: `APPEND`, `SETRANGE` and `INCRBYFLOAT`. `f` gets the current value (`None` for a
    /// missing key; a counter as its decimal value) and returns the new value, or `None` to
    /// write nothing, and the reply.
    ///
    /// Concurrent writes of the key on other masters race this one like a `SET`: the newest
    /// version wins whole (an `APPEND` can lose against a concurrent `APPEND`), and an expiry
    /// raised concurrently for the version this one replaces is dropped.
    fn rewrite<'v, T>(
        &self,
        key: &[u8],
        scope: Scope,
        f: impl FnOnce(Option<&[u8]>) -> Result<(Option<Source<'v>>, T)>,
    ) -> Result<Out<T>> {
        let now = self.now_ms();
        self.ks.make_room()?;
        let mut s = self.ks.shard(key).write();
        let held = s.map.get(key).cloned();
        let cur = held.as_ref().filter(|e| e.is_live(now));
        if cur.is_some_and(|c| c.scope != scope) {
            return Err(Error::ScopeMismatch);
        }
        let old = cur.and_then(Entry::val);
        let (new, reply) = f(old.as_deref())?;
        let effects = match new {
            Some(value) => self.write_value(
                &mut s,
                Kv::new(key, value),
                Expiry::KeepTtl,
                None,
                scope,
                held.as_ref(),
                now,
            ),
            None => Effects::new(),
        };
        drop(s); // before the old entry's clone, see `set_kv`
        Ok(Out { reply, effects })
    }

    /// `APPEND key value`: the new length. A missing key is created with `value`. Writes a new
    /// version with the TTL kept: of concurrent writes on other masters the newest wins whole.
    pub fn append<'v>(
        &self,
        key: impl AsRef<[u8]>,
        value: impl Into<Source<'v>>,
        scope: Scope,
    ) -> Result<Out<i64>> {
        let value = value.into();
        let max = self.ks.config.max_string_len;
        self.rewrite(key.as_ref(), scope, |cur| {
            let add = value.as_slice().len();
            let new = match cur {
                None => value,
                Some(c) if c.len() + add > max => return Err(Error::StringTooLong),
                Some(c) => {
                    let mut v = Vec::with_capacity(c.len() + add);
                    v.extend_from_slice(c);
                    v.extend_from_slice(value.as_slice());
                    Source::Vec(v)
                }
            };
            let len = count_i64(new.as_slice().len());
            Ok((Some(new), len))
        })
    }

    /// `SETRANGE key offset value`: overwrites the value from `offset`, padded with zero bytes,
    /// and returns the new length. An empty `value` writes nothing (and creates no key). Writes
    /// a new version with the TTL kept, like `APPEND`.
    pub fn set_range(
        &self,
        key: impl AsRef<[u8]>,
        offset: i64,
        value: impl AsRef<[u8]>,
        scope: Scope,
    ) -> Result<Out<i64>> {
        let value = value.as_ref();
        if offset < 0 {
            return Err(Error::OffsetOutOfRange);
        }
        let max = self.ks.config.max_string_len as u64;
        self.rewrite(key.as_ref(), scope, |cur| {
            if value.is_empty() {
                return Ok((None, cur.map_or(0, |c| count_i64(c.len()))));
            }
            let end = offset.cast_unsigned() + value.len() as u64;
            if end > max {
                return Err(Error::StringTooLong);
            }
            // both at most `max_string_len`, a usize
            let (Ok(offset), Ok(end)) = (usize::try_from(offset), usize::try_from(end)) else {
                return Err(Error::StringTooLong);
            };
            let mut v = cur.unwrap_or_default().to_vec();
            if v.len() < end {
                v.resize(end, 0);
            }
            v[offset..end].copy_from_slice(value);
            let len = count_i64(v.len());
            Ok((Some(Source::Vec(v)), len))
        })
    }

    /// `INCRBYFLOAT key increment`: the new value, computed in `f64`; a missing key counts as 0.
    /// A counter becomes a plain value. Writes a new version with the TTL kept, like `APPEND`:
    /// concurrent increments on other masters are not added up, unlike `INCRBY`.
    pub fn incr_by_float(
        &self,
        key: impl AsRef<[u8]>,
        incr: &[u8],
        scope: Scope,
    ) -> Result<Out<Bytes>> {
        self.rewrite(key.as_ref(), scope, |cur| {
            let v = crate::float::incr_by_float(cur, incr)?;
            Ok((Some(Source::Bytes(v.clone())), v))
        })
    }

    /// `GETDEL`.
    pub fn get_del(&self, key: impl AsRef<[u8]>) -> Out<Option<Val>> {
        let key = key.as_ref();
        let now = self.now_ms();
        let mut s = self.ks.shard(key).write();
        match s.live(key, now).cloned() {
            None => Out {
                reply: None,
                effects: Effects::new(),
            },
            Some(e) => {
                let effect = self.delete(&mut s, key, e.scope);
                Out {
                    reply: e.val(),
                    effects: smallvec![effect],
                }
            }
        }
    }

    /// `DEL key...`: the number of keys removed.
    pub fn del<K: AsRef<[u8]>>(&self, keys: impl IntoIterator<Item = K>) -> Out<i64> {
        let now = self.now_ms();
        let mut effects = Effects::new();
        for key in keys {
            let key = key.as_ref();
            let mut s = self.ks.shard(key).write();
            if let Some(scope) = s.live(key, now).map(|e| e.scope) {
                effects.push(self.delete(&mut s, key, scope));
            }
        }
        Out {
            reply: count_i64(effects.len()),
            effects,
        }
    }

    /// `DELIFEQ key value`: `1` if the key held `value` and was deleted.
    pub fn del_if_eq(&self, key: impl AsRef<[u8]>, value: &[u8]) -> Out<i64> {
        self.del_if(key, value, true)
    }

    /// `DELEX key IFNE value`: `1` if the key exists, held another value, and was deleted.
    pub fn del_if_ne(&self, key: impl AsRef<[u8]>, value: &[u8]) -> Out<i64> {
        self.del_if(key, value, false)
    }

    fn del_if(&self, key: impl AsRef<[u8]>, value: &[u8], equal: bool) -> Out<i64> {
        let key = key.as_ref();
        let now = self.now_ms();
        let mut s = self.ks.shard(key).write();
        let Some(e) = s.live(key, now).cloned() else {
            return Out {
                reply: 0,
                effects: Effects::new(),
            };
        };
        if holds(&e, value) != equal {
            return Out {
                reply: 0,
                effects: Effects::new(),
            };
        }
        let effect = self.delete(&mut s, key, e.scope);
        drop(s); // before the old entry's clone, see `set_kv`
        Out {
            reply: 1,
            effects: smallvec![effect],
        }
    }

    /// Deletes all live keys starting with `prefix`, in one go: see
    /// [`Writer::del_prefix_step`] for steps.
    pub fn del_prefix(&self, prefix: &[u8]) -> Out<i64> {
        let mut run = DelPrefixRun::new(Bytes::copy_from_slice(prefix));
        let mut effects = Vec::new();
        let mut reply = 0;
        while !run.is_done() {
            reply += self.del_prefix_step(&mut run, STEP, &mut effects);
        }
        Out {
            reply,
            effects: Effects::from_vec(effects),
        }
    }

    /// One step of a `DelPrefix`: looks at about `budget` keys from where `run` stopped (every
    /// key, under the prefix or not: the shards are hash tries), deletes the live ones under
    /// the prefix and pushes their effects to `effects`. Returns how many it deleted. Keys
    /// written under the prefix between steps are deleted if the run has not passed their
    /// position yet.
    pub fn del_prefix_step(
        &self,
        run: &mut DelPrefixRun,
        budget: usize,
        effects: &mut Vec<Effect>,
    ) -> i64 {
        let now = self.now_ms();
        let budget = budget.max(1);
        let mut examined = 0;
        let mut deleted = 0;
        // the live keys of this step, collected before deleting: deleting while iterating a
        // clone of the map would copy its nodes
        let mut live: Vec<(Bytes, Scope)> = Vec::new();
        while examined < budget && run.shard < self.ks.shards.len() {
            let mut s = self.ks.shards[run.shard].write();
            let mut more = false;
            for (hash, e) in s.map.iter_from(run.after) {
                // stop between keys of different hashes only (see `HamtMap::iter_from`)
                if examined >= budget && run.after != Some(hash) {
                    more = true;
                    break;
                }
                examined += 1;
                run.after = Some(hash);
                if e.key().starts_with(&run.prefix) && e.is_live(now) {
                    live.push((Bytes::copy_from_slice(e.key()), e.scope));
                }
            }
            for (key, scope) in live.drain(..) {
                effects.push(self.delete(&mut s, &key, scope));
                deleted += 1;
            }
            if !more {
                run.shard += 1;
                run.after = None;
            }
        }
        run.done = run.shard >= self.ks.shards.len();
        deleted
    }

    /// `INCRBY` on a CRDT counter. A plain integer value becomes the counter's base;
    /// the TTL is kept, as in Valkey.
    pub fn incr_by(&self, key: impl AsRef<[u8]>, delta: i64) -> Result<Out<i64>> {
        self.incr_by_scoped(key, delta, Scope::Global)
    }

    /// [`Writer::incr_by`] with the scope used when the counter is created.
    pub fn incr_by_scoped(
        &self,
        key: impl AsRef<[u8]>,
        delta: i64,
        scope: Scope,
    ) -> Result<Out<i64>> {
        let key = key.as_ref();
        let now = self.now_ms();
        self.ks.make_room()?;
        let mut s = self.ks.shard(key).write();
        // A new counter's epoch: the counter horizon, or the version derived from the marker or
        // expired entry it replaces if newer ([`Stamp::derived`]): a version of its own, so its
        // expiry starts empty. Counters created concurrently on several nodes get the same epoch
        // and merge instead of one replacing the other.
        let horizon = Stamp::new(self.ks.counter_horizon(), OriginId(0), 0);
        let inherited = match s.map.get(key) {
            Some(e) if e.stamp >= horizon => e.stamp.derived(),
            _ => horizon,
        };
        let origin = self.origin();
        let mut entry = match s.live(key, now) {
            Some(e) if e.scope != scope => return Err(Error::ScopeMismatch),
            Some(e) => match e.value() {
                // an existing counter changes in place: no copy of it
                ValueRef::Counter(_) => {
                    let at = self.stamp(&mut s).hlc;
                    let r = s.update(key, |e| {
                        let counter = e.counter_mut().expect("a counter");
                        // on an error the counter is unchanged
                        let (value, part) = counter.incr(origin, delta, at)?;
                        let base = counter.base;
                        let effect = Effect {
                            key: e.kv().to_key(),
                            scope: e.scope,
                            op: EffectOp::Counter {
                                epoch: e.stamp,
                                base,
                                origin,
                                part,
                                expire_at: e.expire_at(),
                            },
                        };
                        Ok(Out {
                            reply: value,
                            effects: smallvec![effect],
                        })
                    });
                    return r.expect("a live entry");
                }
                // the same version, the TTL kept
                ValueRef::Bytes(b) => {
                    let base = parse_i64(b).ok_or(Error::NotInteger)?;
                    counter_entry(key, e.stamp, base, e.expire_at(), e.scope, now)
                }
                ValueRef::Deleted => unreachable!("live entries are never deleted"),
            },
            None => counter_entry(key, inherited, 0, None, scope, now),
        };
        let at = self.stamp(&mut s).hlc;
        let counter = entry.counter_mut().expect("a counter");
        let (value, part) = counter.incr(origin, delta, at)?;
        let base = counter.base;
        let effect = Effect {
            key: entry.kv().to_key(),
            scope: entry.scope,
            op: EffectOp::Counter {
                epoch: entry.stamp,
                base,
                origin,
                part,
                expire_at: entry.expire_at(),
            },
        };
        s.put(entry);
        Ok(Out {
            reply: value,
            effects: smallvec![effect],
        })
    }

    /// `INCREX key [NX|XX] [EX|PX|EXAT|PXAT time|PERSIST] [ENX] [BYINT n|BYFLOAT x] [LBOUND l]
    /// [UBOUND u] [SATURATE]`: increments the value (a missing key counts as 0) and changes its
    /// expiry. A result out of bounds (or of the type's range) is not applied, or with
    /// `SATURATE` clamped to the bound. An expiry not in the future deletes the key (the reply
    /// still says what the value would have been).
    ///
    /// With multi-master, `NX` / `XX`, `ENX` and the bounds are checked against the local state
    /// only: concurrent increments on other masters can together pass a bound. `BYINT`
    /// increments the CRDT counter, so concurrent increments add up; a later expiry is raised
    /// within the counter's epoch, a shorter one or `PERSIST` restarts the counter at its value
    /// in a new epoch (concurrent increments of the old epoch are lost, as with `EXPIRE`).
    /// `BYFLOAT` writes a new version, like `INCRBYFLOAT`.
    pub fn incr_ex(
        &self,
        key: impl AsRef<[u8]>,
        args: IncrEx,
        scope: Scope,
    ) -> Result<Out<IncrExReply>> {
        let key = key.as_ref();
        let now = self.now_ms();
        args.validate()?;
        let expire_at = match args.expiry {
            Expiry::KeepTtl | Expiry::None => None,
            e => resolve_expiry(e, now, "increx")?,
        };
        self.ks.make_room()?;
        let mut s = self.ks.shard(key).write();
        let held = s.map.get(key).cloned();
        let cur = held.clone().filter(|e| e.is_live(now));
        if cur.as_ref().is_some_and(|c| c.scope != scope) {
            return Err(Error::ScopeMismatch);
        }
        // the expiry to write: `Some(None)` removes it; `ENX` sets one only on a key without
        let target = match (expire_at, args.expiry) {
            _ if args.enx && cur.as_ref().is_some_and(|c| c.expire_at().is_some()) => None,
            (Some(at), _) => Some(Some(at)),
            (None, Expiry::None) => Some(None),
            _ => None,
        };
        let out = match args.by {
            IncrExBy::Int { by, lbound, ubound } => {
                let bounds = (by, lbound, ubound);
                self.incr_ex_int(
                    &mut s,
                    key,
                    &args,
                    held.as_ref(),
                    cur,
                    bounds,
                    target,
                    scope,
                    now,
                )
            }
            IncrExBy::Float { by, lbound, ubound } => {
                let bounds = (lbound.map(|b| b.0), ubound.map(|b| b.0));
                self.incr_ex_float(
                    &mut s,
                    key,
                    &args,
                    held.as_ref(),
                    cur.as_ref(),
                    by.0,
                    bounds,
                    target,
                    scope,
                    now,
                )
            }
        };
        drop(s); // before the old entry's clone, see `set_kv`
        out
    }

    /// [`Writer::incr_ex`] with `BYINT`, under the shard lock.
    #[expect(
        clippy::too_many_arguments,
        reason = "the shard lock's state, passed down"
    )]
    #[expect(
        clippy::option_option,
        reason = "target: None keeps the expiry, Some(None) removes it (see incr_ex)"
    )]
    fn incr_ex_int(
        &self,
        s: &mut Shard,
        key: &[u8],
        args: &IncrEx,
        held: Option<&Entry>,
        cur: Option<Entry>,
        (by, lbound, ubound): (i64, Option<i64>, Option<i64>),
        target: Option<Option<u64>>,
        scope: Scope,
        now: u64,
    ) -> Result<Out<IncrExReply>> {
        let old = match cur.as_ref().map(|e| e.value()) {
            None => 0,
            Some(ValueRef::Counter(c)) => i64::try_from(c.value()).map_err(|_| Error::Overflow)?,
            Some(ValueRef::Bytes(b)) => parse_i64(b).ok_or(Error::NotInteger)?,
            Some(ValueRef::Deleted) => unreachable!("live entries are never deleted"),
        };
        let skip = |value| {
            Ok(Out {
                reply: IncrExReply::Int { value, applied: 0 },
                effects: Effects::new(),
            })
        };
        if args.nx && cur.is_some() {
            return skip(old);
        }
        if args.xx && cur.is_none() {
            return skip(0);
        }
        let computed = old.checked_add(by);
        // `Some(true)` above the upper bound, `Some(false)` below the lower one
        let out_of_bounds = match computed {
            None => Some(by > 0),
            Some(v) if ubound.is_some_and(|u| v > u) => Some(true),
            Some(v) if lbound.is_some_and(|l| v < l) => Some(false),
            Some(_) => None,
        };
        let value = match out_of_bounds {
            None => computed.expect("in range"),
            Some(_) if !args.saturate => return skip(old),
            Some(true) => ubound.unwrap_or(i64::MAX),
            Some(false) => lbound.unwrap_or(i64::MIN),
        };
        let applied = value
            .checked_sub(old)
            .ok_or(Error::Invalid("applied increment would overflow"))?;
        let reply = IncrExReply::Int { value, applied };
        if let Some(Some(at)) = target
            && at <= now
        {
            let effects = match &cur {
                Some(c) => smallvec![self.delete(s, key, c.scope)],
                None => Effects::new(),
            };
            return Ok(Out { reply, effects });
        }
        // the counter as `INCRBY` finds or creates it (see `incr_by_scoped`)
        let horizon = Stamp::new(self.ks.counter_horizon(), OriginId(0), 0);
        let inherited = match held {
            Some(e) if e.stamp >= horizon => e.stamp.derived(),
            _ => horizon,
        };
        let mut entry = match cur {
            Some(e) => match e.value() {
                ValueRef::Counter(_) => e,
                ValueRef::Bytes(_) => counter_entry(key, e.stamp, old, e.expire_at(), e.scope, now),
                ValueRef::Deleted => unreachable!("live entries are never deleted"),
            },
            None => counter_entry(key, inherited, 0, None, scope, now),
        };
        let op = match target {
            // a shorter expiry or none: a new epoch, starting at the new value
            Some(new) if max_expiry(entry.expire_at(), new) != new => {
                let stamp = self.stamp(s);
                let mut e = counter_entry(key, stamp, value, new, entry.scope, now);
                e.lru = entry.lru.clone();
                entry = e;
                EffectOp::Counter {
                    epoch: stamp,
                    base: value,
                    origin: OriginId(0),
                    part: Part::default(),
                    expire_at: new,
                }
            }
            raise => {
                if let Some(new) = raise {
                    entry.set_expire_at(new);
                }
                let origin = self.origin();
                let at = self.stamp(s).hlc;
                let counter = entry.counter_mut().expect("a counter");
                let (_, part) = counter.incr(origin, applied, at)?;
                let base = counter.base;
                EffectOp::Counter {
                    epoch: entry.stamp,
                    base,
                    origin,
                    part,
                    expire_at: entry.expire_at(),
                }
            }
        };
        let effect = Effect {
            key: entry.kv().to_key(),
            scope: entry.scope,
            op,
        };
        s.put(entry);
        Ok(Out {
            reply,
            effects: smallvec![effect],
        })
    }

    /// [`Writer::incr_ex`] with `BYFLOAT`, under the shard lock.
    #[expect(
        clippy::too_many_arguments,
        reason = "the shard lock's state, passed down"
    )]
    #[expect(
        clippy::option_option,
        reason = "target: None keeps the expiry, Some(None) removes it (see incr_ex)"
    )]
    fn incr_ex_float(
        &self,
        s: &mut Shard,
        key: &[u8],
        args: &IncrEx,
        held: Option<&Entry>,
        cur: Option<&Entry>,
        by: f64,
        (lbound, ubound): (Option<f64>, Option<f64>),
        target: Option<Option<u64>>,
        scope: Scope,
        now: u64,
    ) -> Result<Out<IncrExReply>> {
        let old = match cur {
            None => 0.0,
            Some(e) => {
                let v = e.val().ok_or(Error::NotFloat)?;
                let v = crate::float::parse(&v).ok_or(Error::NotFloat)?;
                if v.is_infinite() {
                    return Err(Error::Invalid("value cannot be Infinity"));
                }
                v
            }
        };
        let fmt = |v: f64| Bytes::from(crate::float::format(v));
        let skip = |value| {
            Ok(Out {
                reply: IncrExReply::Float {
                    value: fmt(value),
                    applied: fmt(0.0),
                },
                effects: Effects::new(),
            })
        };
        if args.nx && cur.is_some() {
            return skip(old);
        }
        if args.xx && cur.is_none() {
            return skip(0.0);
        }
        let computed = old + by;
        let out_of_bounds = if computed.is_infinite() {
            Some(computed > 0.0)
        } else if ubound.is_some_and(|u| computed > u) {
            Some(true)
        } else if lbound.is_some_and(|l| computed < l) {
            Some(false)
        } else {
            None
        };
        let (value, applied) = match out_of_bounds {
            None => (computed, computed - old),
            Some(_) if !args.saturate => return skip(old),
            Some(upper) => {
                let v = if upper {
                    ubound.unwrap_or(f64::MAX)
                } else {
                    lbound.unwrap_or(-f64::MAX)
                };
                let applied = v - old;
                if v.is_infinite() || applied.is_infinite() {
                    return Err(Error::Invalid("applied increment would be Infinity"));
                }
                (v, applied)
            }
        };
        let reply = IncrExReply::Float {
            value: fmt(value),
            applied: fmt(applied),
        };
        let (expiry, expire_at) = match target {
            Some(Some(at)) => (Expiry::PxAt(ms_i64(at)), Some(at)),
            Some(None) => (Expiry::None, None),
            None => (Expiry::KeepTtl, None),
        };
        // an expiry not in the future deletes the key (`write_value`)
        let effects = self.write_value(
            s,
            Kv::new(key, fmt(value)),
            expiry,
            expire_at,
            scope,
            held,
            now,
        );
        Ok(Out { reply, effects })
    }
}

fn resolve_expiry(expiry: Expiry, now_ms: u64, command: &'static str) -> Result<Option<u64>> {
    let invalid = Error::InvalidExpire(command);
    let now = ms_i64(now_ms);
    let at = match expiry {
        Expiry::None | Expiry::KeepTtl => return Ok(None),
        Expiry::Ex(v) | Expiry::ExAt(v) if v <= 0 || v > i64::MAX / 1000 => return Err(invalid),
        Expiry::Px(v) | Expiry::PxAt(v) if v <= 0 => return Err(invalid),
        Expiry::Ex(s) => now.checked_add(s * 1000).ok_or(invalid)?,
        Expiry::Px(ms) => now.checked_add(ms).ok_or(invalid)?,
        Expiry::ExAt(s) => s * 1000,
        Expiry::PxAt(ms) => ms,
    };
    // positive: every case above is
    Ok(Some(at.cast_unsigned()))
}

#[cfg(test)]
mod tests;
