//! Write stamps: the LWW version of a key.

use crate::hlc::Hlc;
use std::fmt;

/// Globally unique id of a write origin: a node's run id (`mm` mode) or a cluster id (Raft).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct OriginId(pub u64);

impl fmt::Display for OriginId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:016x}", self.0)
    }
}

/// The version of a write. Ordered by `hlc`, then `origin`, then `seq`, so two different
/// writes never compare equal: the deterministic tie-break of the fork (`"<origin>:<replay-id>"`).
///
/// # `seq` is 0 for every write
///
/// `(hlc, origin)` already makes a write's stamp unique (the HLC is strictly monotonic per
/// shard, and Raft stamps one entry per log index), so every stamp a write is given has
/// `seq == 0`. Stamps with `seq > 0` are *derived* ([`Stamp::derived`]): versions that no write
/// was stamped with, which every node computes alike from a stamp it holds. The keyspace uses
/// one for a counter created on an expired or deleted key, so the counter is a version of its
/// own, newer than the dead entry, yet the same on every node that creates it concurrently.
///
/// Do not give a write a stamp with `seq > 0`, and do not use `seq` for anything else: a derived
/// stamp could then equal a real write's, and two different values would merge as one version.
/// (The counter horizon's stamp, `OriginId(0)` with `seq` 0, is not a write either; origin ids
/// are 64-bit hashes, so a node with origin 0 is not expected.)
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Stamp {
    pub hlc: Hlc,
    pub origin: OriginId,
    /// 0 for every write; above 0 only in derived stamps (see [`Stamp`]).
    pub seq: u32,
}

impl Stamp {
    pub const fn new(hlc: Hlc, origin: OriginId, seq: u32) -> Self {
        Self { hlc, origin, seq }
    }

    /// The version right after `self` that no write has: the same `hlc` and `origin` with `seq`
    /// one higher. Newer than `self`, older than every later write, and the same wherever it is
    /// computed.
    #[must_use]
    pub const fn derived(self) -> Self {
        Self {
            seq: self.seq + 1,
            ..self
        }
    }
}

impl fmt::Display for Stamp {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}@{}:{}", self.hlc, self.origin, self.seq)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn derived_sits_between_a_write_and_the_next() {
        let w = Stamp::new(Hlc::new(10, 0), OriginId(5), 0);
        let d = w.derived();
        assert!(w < d && d < d.derived());
        assert!(d < Stamp::new(Hlc::new(10, 1), OriginId(1), 0));
        assert!(d < Stamp::new(Hlc::new(10, 0), OriginId(6), 0));
    }
}
