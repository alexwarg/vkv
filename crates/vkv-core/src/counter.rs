//! PN-counter with observed reset.
//!
//! A counter is `base + Σp − Σn` over the parts of all origins. Every origin only ever grows its
//! own `p` (increments) and `n` (decrements), so parts merge by taking the maximum, and merging
//! is commutative, associative and idempotent. Resets (`SET`, `DEL`) are handled one level up:
//! they replace the entry with a newer stamp, which acts as the counter's epoch.

use crate::error::{Error, Result};
use crate::hlc::Hlc;
use crate::stamp::OriginId;

/// One origin's contribution since the epoch. `u128`, because increments and decrements that
/// cancel out keep growing both sides: with `u64`, `INCRBY i64::MIN` and `INCRBY i64::MAX` in
/// turn overflow after a few steps while the value still fits `i64`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Part {
    pub p: u128,
    pub n: u128,
    /// When the part was last changed (HLC). Merges keep the max. A counter effect whose part
    /// changed after a key's deletion replaces the deletion marker, so nodes that already
    /// removed the marker and nodes that still have it decide the same way.
    pub at: Hlc,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PnCounter {
    /// Value the counter started from, e.g. a plain integer string it was created from.
    pub base: i64,
    /// Sorted by origin.
    parts: Vec<(OriginId, Part)>,
}

impl PnCounter {
    pub fn new(base: i64) -> Self {
        Self {
            base,
            parts: Vec::new(),
        }
    }

    /// The exact value. May exceed `i64` after concurrent merges; local increments that would
    /// leave the `i64` range are rejected.
    pub fn value(&self) -> i128 {
        let (p, n) = self.parts.iter().fold((0u128, 0u128), |(p, n), (_, part)| {
            (p.saturating_add(part.p), n.saturating_add(part.n))
        });
        let diff = if p >= n {
            i128::try_from(p - n).unwrap_or(i128::MAX)
        } else {
            i128::try_from(n - p).map_or(i128::MIN, |d| -d)
        };
        diff.saturating_add(i128::from(self.base))
    }

    pub fn parts(&self) -> &[(OriginId, Part)] {
        &self.parts
    }

    pub fn part(&self, origin: OriginId) -> Part {
        match self.parts.binary_search_by_key(&origin, |(o, _)| *o) {
            Ok(i) => self.parts[i].1,
            Err(_) => Part::default(),
        }
    }

    /// Adds `delta` on behalf of `origin`, with Valkey's `INCRBY` overflow rule. Returns the new
    /// value and the origin's new part.
    /// `at` is the time of the increment.
    pub fn incr(&mut self, origin: OriginId, delta: i64, at: Hlc) -> Result<(i64, Part)> {
        let current = i64::try_from(self.value()).map_err(|_| Error::Overflow)?;
        let new = current.checked_add(delta).ok_or(Error::Overflow)?;
        if delta == 0 {
            // all-zero parts are never stored, so every replica holds the same parts
            return Ok((new, self.part(origin)));
        }
        let idx = match self.parts.binary_search_by_key(&origin, |(o, _)| *o) {
            Ok(i) => i,
            Err(i) => {
                self.parts.insert(i, (origin, Part::default()));
                i
            }
        };
        let part = &mut self.parts[idx].1;
        let mut updated = *part;
        if delta >= 0 {
            updated.p = updated
                .p
                .checked_add(u128::from(delta.unsigned_abs()))
                .ok_or(Error::Overflow)?;
        } else {
            updated.n = updated
                .n
                .checked_add(u128::from(delta.unsigned_abs()))
                .ok_or(Error::Overflow)?;
        }
        updated.at = updated.at.max(at);
        *part = updated;
        Ok((new, updated))
    }

    /// Merges one origin's part. Returns `true` if anything changed.
    pub fn merge_part(&mut self, origin: OriginId, part: Part) -> bool {
        match self.parts.binary_search_by_key(&origin, |(o, _)| *o) {
            Ok(i) => {
                let cur = &mut self.parts[i].1;
                let merged = Part {
                    p: cur.p.max(part.p),
                    n: cur.n.max(part.n),
                    at: cur.at.max(part.at),
                };
                let changed = merged != *cur;
                *cur = merged;
                changed
            }
            Err(_) if part == Part::default() => false,
            Err(i) => {
                self.parts.insert(i, (origin, part));
                true
            }
        }
    }

    /// Merges a whole counter of the same epoch (snapshot merge).
    pub fn merge(&mut self, other: &PnCounter) -> bool {
        let mut changed = false;
        for (origin, part) in &other.parts {
            changed |= self.merge_part(*origin, *part);
        }
        changed
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const A: OriginId = OriginId(1);
    const B: OriginId = OriginId(2);

    #[test]
    fn incr_and_value() {
        let mut c = PnCounter::new(10);
        assert_eq!(c.incr(A, 5, Hlc::ZERO).unwrap().0, 15);
        assert_eq!(c.incr(B, -20, Hlc::ZERO).unwrap().0, -5);
        assert_eq!((c.part(A).p, c.part(A).n), (5, 0));
        assert_eq!((c.part(B).p, c.part(B).n), (0, 20));
        assert_eq!(c.value(), -5);
    }

    #[test]
    fn overflow_matches_valkey() {
        let mut c = PnCounter::new(i64::MAX - 1);
        assert_eq!(c.incr(A, 1, Hlc::ZERO).unwrap().0, i64::MAX);
        assert_eq!(c.incr(A, 1, Hlc::ZERO), Err(Error::Overflow));
        let mut c = PnCounter::new(i64::MIN);
        assert_eq!(c.incr(A, -1, Hlc::ZERO), Err(Error::Overflow));
        assert_eq!(c.incr(A, i64::MAX, Hlc::ZERO).unwrap().0, -1);
    }

    #[test]
    fn cancelling_extremes_do_not_overflow_parts() {
        let mut c = PnCounter::new(0);
        for _ in 0..1000 {
            assert_eq!(c.incr(A, i64::MIN, Hlc::ZERO).unwrap().0, i64::MIN);
            assert_eq!(c.incr(A, i64::MAX, Hlc::ZERO).unwrap().0, -1);
            assert_eq!(c.incr(A, 1, Hlc::ZERO).unwrap().0, 0);
        }
        assert_eq!(c.value(), 0);
    }

    #[test]
    fn concurrent_increments_merge_without_loss() {
        let mut a = PnCounter::new(0);
        let mut b = PnCounter::new(0);
        let (_, pa) = a.incr(A, 3, Hlc::ZERO).unwrap();
        let (_, pb) = b.incr(B, 4, Hlc::ZERO).unwrap();
        assert!(a.merge_part(B, pb));
        assert!(b.merge_part(A, pa));
        assert!(!a.merge_part(B, pb), "idempotent");
        assert_eq!(a, b);
        assert_eq!(a.value(), 7);
    }
}
