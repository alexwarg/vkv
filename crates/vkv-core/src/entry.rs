//! Values, entries and replication effects.

use crate::counter::{Part, PnCounter};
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
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Entry {
    pub value: Value,
    /// Absolute expiry, Unix ms ([`Entry::expire_at`]): 8 bytes instead of 16 for
    /// `Option<u64>`. Time 0 is stored as 1, which is just as much in the past.
    expiry: Option<NonZeroU64>,
    /// LWW version of the last write; for counters, the epoch.
    pub stamp: Stamp,
    pub scope: Scope,
    pub lru: Lru,
}

/// The stored form of an absolute expiry.
fn compact(at: Option<u64>) -> Option<NonZeroU64> {
    at.map(|at| NonZeroU64::new(at.max(1)).expect("not zero"))
}

impl Entry {
    pub fn new(value: Value, expire_at: Option<u64>, stamp: Stamp, scope: Scope, lru: Lru) -> Self {
        Self {
            value,
            expiry: compact(expire_at),
            stamp,
            scope,
            lru,
        }
    }

    /// Absolute expiry, Unix ms.
    pub fn expire_at(&self) -> Option<u64> {
        self.expiry.map(NonZeroU64::get)
    }

    pub fn set_expire_at(&mut self, expire_at: Option<u64>) {
        self.expiry = compact(expire_at);
    }

    /// Approximate memory used by the entry and its key, for `max_memory`.
    pub fn mem_size(&self, key: &[u8]) -> usize {
        const OVERHEAD: usize = 96; // map node share, Bytes headers, stamp, indexes
        let value = match &self.value {
            Value::Bytes(b) => b.len(),
            Value::Counter(c) => 16 + c.parts().len() * 56,
            Value::Deleted => 0,
        };
        OVERHEAD + key.len() + value
    }

    pub fn is_deleted(&self) -> bool {
        matches!(self.value, Value::Deleted)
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
    pub fn to_effects(&self, key: &Bytes) -> Vec<Effect> {
        let effect = |op| Effect {
            key: key.clone(),
            scope: self.scope,
            op,
        };
        match &self.value {
            Value::Bytes(b) => vec![effect(EffectOp::Set {
                value: b.clone(),
                expire_at: self.expire_at(),
                stamp: self.stamp,
            })],
            Value::Deleted => match self.expire_at() {
                Some(at) => vec![effect(EffectOp::Expire {
                    version: self.stamp,
                    expire_at: at,
                })],
                None => vec![effect(EffectOp::Del { stamp: self.stamp })],
            },
            Value::Counter(c) => {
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
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Effect {
    pub key: Bytes,
    pub scope: Scope,
    pub op: EffectOp,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum EffectOp {
    /// The key now holds `value` with an absolute expiry.
    Set {
        value: Bytes,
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
        // the size of `Bytes` (32) and the tag: `Bytes` has a single niche, which `Deleted`
        // takes, so boxing the counter (32 inline) would not make it smaller
        assert_eq!(std::mem::size_of::<Value>(), 40);
        assert_eq!(std::mem::size_of::<Stamp>(), 24);
        assert_eq!(std::mem::size_of::<Entry>(), 80);
    }

    #[test]
    fn expiry_round_trips() {
        let mut e = Entry::new(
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
