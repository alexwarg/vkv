//! Values, entries and replication effects.

use crate::block::{Key, Kv, Source, Val};
use crate::counter::{Part, PnCounter};
use crate::hamt::Keyed;
use crate::stamp::{OriginId, Stamp};
use bytes::Bytes;
use std::num::NonZeroU64;
use std::sync::atomic::{AtomicU32, Ordering};

/// How far a key replicates. Stored with the entry.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Scope {
    /// Raft inside the cluster and multi-master to other clusters.
    #[default]
    Global,
    /// Raft inside the cluster only.
    Cluster,
    /// This node only.
    Node,
}

/// The value of an entry, owned: to build an [`Entry`] ([`Entry::new`]) or take one apart
/// ([`Entry::to_value`]). An entry holds it in another form ([`Entry::value`]).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Value {
    Bytes(Bytes),
    /// A CRDT counter. Its epoch is the entry's stamp.
    Counter(PnCounter),
    /// Deletion marker: the key is gone, its stamp stays for LWW.
    Deleted,
}

impl Value {
    /// The value as Valkey would return it from `GET`; `None` for a deletion marker.
    pub fn to_bytes(&self) -> Option<Bytes> {
        match self {
            Value::Bytes(b) => Some(b.clone()),
            Value::Counter(c) => Some(Bytes::from(c.value().to_string())),
            Value::Deleted => None,
        }
    }
}

/// The value of an entry, borrowed from it ([`Entry::value`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ValueRef<'a> {
    Bytes(&'a [u8]),
    Counter(&'a PnCounter),
    Deleted,
}

/// Last access time in seconds, for approximate LRU eviction. Updated by reads under the shard's
/// read lock, so it is atomic. Not part of an entry's identity: it compares equal always.
#[derive(Debug, Default)]
pub struct Lru(AtomicU32);

impl Lru {
    pub fn new(now_ms: u64) -> Self {
        Lru(AtomicU32::new((now_ms / 1000) as u32))
    }

    pub fn get(&self) -> u32 {
        self.0.load(Ordering::Relaxed)
    }

    /// Records an access. Only writes if the second changed, to keep cache lines clean.
    pub fn touch(&self, now_ms: u64) {
        let now = (now_ms / 1000) as u32;
        if self.get() != now {
            self.0.store(now, Ordering::Relaxed);
        }
    }
}

impl Clone for Lru {
    fn clone(&self) -> Self {
        Lru(AtomicU32::new(self.get()))
    }
}

impl PartialEq for Lru {
    fn eq(&self, _: &Self) -> bool {
        true
    }
}

impl Eq for Lru {}

/// One key. The HLC stamp lives inline with the value.
///
/// # Merge semantics
///
/// `stamp` names a *version* of the key: every write of a value (`SET`, `DEL`, a new counter)
/// starts a new version, and the newest version wins (LWW). The expiry belongs to its version:
/// a new version brings its own (`SET` resets the TTL, `KEEPTTL` copies it). Within one version
/// the expiry only grows: the later absolute expiry wins, no TTL counting as the earliest.
/// `EXPIRE` to a later time therefore changes only the expiry of the version it was applied to,
/// and never undoes a concurrent `SET` elsewhere; an expiry aimed at a version that has been
/// replaced is dropped. Shortening a TTL or `PERSIST` cannot be expressed within a version:
/// they write a new version with the same value (and race concurrent writes like a `SET`).
///
/// The merge is a join: the newest version, and within it the latest expiry and the value, so
/// replicas converge whatever the delivery order. An expiry that arrives before the version it
/// belongs to (from another origin) waits in a *placeholder*: a marker with that version's stamp
/// and the expiry, filled when the version arrives.
///
/// # Layout
///
/// The key and a string value share one allocation ([`Kv`]); a counter is boxed (rare, and
/// larger than everything else of the entry); a deletion marker is a flag. 56 bytes inline.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Entry {
    /// The key, and the value if it is a string (else empty).
    kv: Kv,
    counter: Option<Box<PnCounter>>,
    /// Absolute expiry, Unix ms ([`Entry::expire_at`]): 8 bytes instead of 16 for
    /// `Option<u64>`. Time 0 is stored as 1, which is just as much in the past.
    expiry: Option<NonZeroU64>,
    /// LWW version of the last write; for counters, the epoch.
    pub stamp: Stamp,
    pub lru: Lru,
    pub scope: Scope,
    deleted: bool,
}

impl Keyed for Entry {
    fn key(&self) -> &[u8] {
        self.kv.key()
    }
}

/// The stored form of an absolute expiry.
fn compact(at: Option<u64>) -> Option<NonZeroU64> {
    at.map(|at| NonZeroU64::new(at.max(1)).expect("not zero"))
}

impl Entry {
    /// An entry of `key` (copied) with `value`.
    pub fn new(
        key: &[u8],
        value: Value,
        expire_at: Option<u64>,
        stamp: Stamp,
        scope: Scope,
        lru: Lru,
    ) -> Self {
        let (counter, deleted, value) = match value {
            Value::Bytes(b) => (None, false, b),
            Value::Counter(c) => (Some(Box::new(c)), false, Bytes::new()),
            Value::Deleted => (None, true, Bytes::new()),
        };
        Self {
            counter,
            deleted,
            ..Self::bytes(key, value, expire_at, stamp, scope, lru)
        }
    }

    /// A string entry: `key` copied, the value copied or kept ([`Kv::new`]).
    pub fn bytes<'a>(
        key: &[u8],
        value: impl Into<Source<'a>>,
        expire_at: Option<u64>,
        stamp: Stamp,
        scope: Scope,
        lru: Lru,
    ) -> Self {
        Self {
            kv: Kv::new(key, value),
            counter: None,
            expiry: compact(expire_at),
            stamp,
            lru,
            scope,
            deleted: false,
        }
    }

    /// A string entry of the block `kv` (its key and value), shared, not copied.
    pub fn with_kv(kv: Kv, expire_at: Option<u64>, stamp: Stamp, scope: Scope, lru: Lru) -> Self {
        Self {
            kv,
            counter: None,
            expiry: compact(expire_at),
            stamp,
            lru,
            scope,
            deleted: false,
        }
    }

    /// A deletion marker of `key`: on its block if that holds no value, else on a copy.
    pub fn marker(key: &Key, stamp: Stamp, scope: Scope) -> Self {
        let kv = key.kv();
        // a marker must not keep a value alive
        let kv = if kv.value().is_empty() {
            kv
        } else {
            Kv::new(key, &[])
        };
        Self {
            deleted: true,
            ..Self::with_kv(kv, None, stamp, scope, Lru::default())
        }
    }

    pub fn key(&self) -> &[u8] {
        self.kv.key()
    }

    /// The key and the string value, in one block.
    pub fn kv(&self) -> &Kv {
        &self.kv
    }

    pub fn value(&self) -> ValueRef<'_> {
        match (&self.counter, self.deleted) {
            (_, true) => ValueRef::Deleted,
            (Some(c), _) => ValueRef::Counter(c),
            (None, _) => ValueRef::Bytes(self.kv.value()),
        }
    }

    /// The value, owned. A string is shared, not copied.
    pub fn to_value(&self) -> Value {
        match self.value() {
            ValueRef::Bytes(_) => Value::Bytes(Bytes::from(self.kv.val())),
            ValueRef::Counter(c) => Value::Counter(c.clone()),
            ValueRef::Deleted => Value::Deleted,
        }
    }

    /// The value as Valkey would return it from `GET`; `None` for a deletion marker. A string
    /// is a handle on the entry's block, not a copy.
    pub fn val(&self) -> Option<Val> {
        match self.value() {
            ValueRef::Bytes(_) => Some(self.kv.val()),
            ValueRef::Counter(c) => Some(Val::new(c.value().to_string())),
            ValueRef::Deleted => None,
        }
    }

    /// [`Entry::val`] as `Bytes`: shared, not copied (one small allocation).
    pub fn to_bytes(&self) -> Option<Bytes> {
        self.val().map(Bytes::from)
    }

    /// The counter, to change it.
    pub fn counter_mut(&mut self) -> Option<&mut PnCounter> {
        self.counter.as_deref_mut().filter(|_| !self.deleted)
    }

    /// Replaces the value (the key and everything else stay).
    pub fn set_value(&mut self, value: Value) {
        let key = self.kv.clone();
        *self = Entry::new(
            key.key(),
            value,
            self.expire_at(),
            self.stamp,
            self.scope,
            self.lru.clone(),
        );
    }

    /// Absolute expiry, Unix ms.
    pub fn expire_at(&self) -> Option<u64> {
        self.expiry.map(NonZeroU64::get)
    }

    pub fn set_expire_at(&mut self, expire_at: Option<u64>) {
        self.expiry = compact(expire_at);
    }

    /// Approximate memory used by the entry with its key, for `max_memory`.
    pub fn mem_size(&self) -> usize {
        // map slot and node share, block header, indexes
        const OVERHEAD: usize = 96;
        let counter = match &self.counter {
            Some(c) => 48 + c.parts().len() * 56,
            None => 0,
        };
        OVERHEAD + self.kv.key().len() + self.kv.value().len() + counter
    }

    pub fn is_deleted(&self) -> bool {
        self.deleted
    }

    /// A marker that holds the expiry of a version not arrived yet ([`Entry`]). Markers of
    /// deletes, expiry and eviction have no expiry.
    pub fn is_placeholder(&self) -> bool {
        self.is_deleted() && self.expiry.is_some()
    }

    /// Raises the expiry within the version: the later absolute time wins, none is the earliest.
    /// Returns `true` if it changed.
    pub fn raise_expiry(&mut self, expire_at: Option<u64>) -> bool {
        let later = max_expiry(self.expire_at(), expire_at);
        let changed = later != self.expire_at();
        self.set_expire_at(later);
        changed
    }

    /// The effects that recreate this entry on another node (snapshot merge): a counter becomes
    /// one effect per origin part (or one empty part, to create it with its base).
    pub fn to_effects(&self) -> Vec<Effect> {
        let key = self.kv.to_key();
        let effect = |op| Effect {
            key: key.clone(),
            scope: self.scope,
            op,
        };
        match self.value() {
            ValueRef::Bytes(_) => vec![effect(EffectOp::Set {
                value: self.kv.val(),
                expire_at: self.expire_at(),
                stamp: self.stamp,
            })],
            ValueRef::Deleted => match self.expire_at() {
                Some(at) => vec![effect(EffectOp::Expire {
                    version: self.stamp,
                    expire_at: at,
                })],
                None => vec![effect(EffectOp::Del { stamp: self.stamp })],
            },
            ValueRef::Counter(c) => {
                let parts: Vec<_> = if c.parts().is_empty() {
                    vec![(crate::stamp::OriginId(0), Part::default())]
                } else {
                    c.parts().to_vec()
                };
                parts
                    .into_iter()
                    .map(|(origin, part)| {
                        effect(EffectOp::Counter {
                            epoch: self.stamp,
                            base: c.base,
                            origin,
                            part,
                            expire_at: self.expire_at(),
                        })
                    })
                    .collect()
            }
        }
    }

    /// Valkey's rule: a key is expired once `now > expire_at`.
    pub fn is_expired(&self, now_ms: u64) -> bool {
        self.expire_at().is_some_and(|at| now_ms > at)
    }

    /// `true` if the entry holds data that is visible at `now_ms`.
    pub fn is_live(&self, now_ms: u64) -> bool {
        !self.is_deleted() && !self.is_expired(now_ms)
    }
}

/// What a mutation actually changed. Replication moves effects, not commands, so conditional
/// and read-modify-write commands replicate as their outcome.
///
/// Key and value are handles on the block of the entry written ([`Kv`]): an effect copies
/// nothing, and [`Keyspace::apply`](crate::Keyspace::apply) stores that block if key and
/// value share one.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Effect {
    pub key: Key,
    pub scope: Scope,
    pub op: EffectOp,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum EffectOp {
    /// The key now holds `value` with an absolute expiry.
    Set {
        value: Val,
        expire_at: Option<u64>,
        stamp: Stamp,
    },
    /// The key was deleted.
    Del { stamp: Stamp },
    /// The expiry of `version` is now at least `expire_at` (`EXPIRE` to a later time, `GETEX`).
    /// Idempotent and order-independent: the later time wins within the version.
    Expire { version: Stamp, expire_at: u64 },
    /// One origin's absolute part of the counter with epoch `epoch`. Idempotent and
    /// order-independent.
    Counter {
        epoch: Stamp,
        base: i64,
        origin: OriginId,
        part: Part,
        expire_at: Option<u64>,
    },
}

impl Effect {
    /// The stamp that orders this effect against other writes of the key.
    pub fn stamp(&self) -> Stamp {
        match &self.op {
            EffectOp::Set { stamp, .. } | EffectOp::Del { stamp } => *stamp,
            EffectOp::Expire { version, .. } => *version,
            EffectOp::Counter { epoch, .. } => *epoch,
        }
    }
}

/// The effects of one mutation: one inline (most write one key), more on the heap.
pub type Effects = smallvec::SmallVec<[Effect; 1]>;

/// `effects` as a `Vec` without spare room. `SmallVec::into_vec` collects inline effects into a
/// `Vec` with room for four (512 B for one effect of 128 B), and the multi-master log keeps
/// that allocation per frame.
pub fn effects_vec(effects: Effects) -> Vec<Effect> {
    if effects.spilled() {
        return effects.into_vec();
    }
    let mut v = Vec::with_capacity(effects.len());
    v.extend(effects);
    v
}

/// How a read sees the cluster's writes (with Raft; without, every read is local).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ReadConsistency {
    /// Sees every write that completed anywhere in the cluster before the read started.
    /// Needs a quorum.
    #[default]
    Linearizable,
    /// This member's applied state; may be stale, works without quorum.
    Local,
}

/// The later of two absolute expiries; no expiry is the earliest.
pub fn max_expiry(a: Option<u64>, b: Option<u64>) -> Option<u64> {
    a.max(b)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Every key holds an `Entry` inline in its shard's map: its size is memory per key.
    #[test]
    fn entries_stay_compact() {
        assert_eq!(std::mem::size_of::<Stamp>(), 24);
        assert_eq!(std::mem::size_of::<Entry>(), 56);
    }

    #[test]
    fn expiry_round_trips() {
        let mut e = Entry::new(
            b"k",
            Value::Deleted,
            Some(5),
            Stamp::default(),
            Scope::Global,
            Lru::default(),
        );
        assert_eq!(e.expire_at(), Some(5));
        e.set_expire_at(None);
        assert_eq!(e.expire_at(), None);
        e.set_expire_at(Some(0));
        assert_eq!(e.expire_at(), Some(1), "time 0 is stored as 1");
        assert!(e.is_expired(1_000));
    }
}
