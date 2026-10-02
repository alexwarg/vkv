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
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Stamp {
    pub hlc: Hlc,
    pub origin: OriginId,
    pub seq: u64,
}

impl Stamp {
    pub const fn new(hlc: Hlc, origin: OriginId, seq: u64) -> Self {
        Self { hlc, origin, seq }
    }
}

impl fmt::Display for Stamp {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}@{}:{}", self.hlc, self.origin, self.seq)
    }
}
