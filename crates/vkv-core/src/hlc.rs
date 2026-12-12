//! Hybrid logical clock (Kulkarni et al., 2014), with the same tick, receive and drift rules as
//! the Valkey multi-master fork (`hlcNextLocalClock` / `rreplayCommand` in `replication.c`) at
//! <https://github.com/pes-innovation-lab/valkey>.

use crate::error::Error;
use std::fmt;
use std::str::FromStr;

/// A hybrid logical timestamp. Ordered by `wall`, then `logical`.
///
/// 12 bytes, aligned to 4 (`packed(4)`), so a [`Stamp`](crate::Stamp) is 24 bytes and every
/// stored entry 8 bytes smaller. The fields cannot be borrowed (copy them out first).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[repr(C, packed(4))]
pub struct Hlc {
    /// Wall-clock component, microseconds since the Unix epoch.
    pub wall: u64,
    /// Ticks within one microsecond of `wall`.
    pub logical: u32,
}

impl Hlc {
    pub const ZERO: Hlc = Hlc {
        wall: 0,
        logical: 0,
    };

    pub const fn new(wall: u64, logical: u32) -> Self {
        Self { wall, logical }
    }

    pub fn is_zero(&self) -> bool {
        *self == Self::ZERO
    }

    /// The HLC right before this one.
    #[must_use]
    pub fn prev(self) -> Hlc {
        match (self.wall, self.logical) {
            (0, 0) => Hlc::ZERO,
            (w, 0) => Hlc::new(w - 1, u32::MAX),
            (w, l) => Hlc::new(w, l - 1),
        }
    }

    /// The HLC right after this one.
    #[must_use]
    pub fn next(self) -> Hlc {
        Hlc::new(self.wall, self.logical.saturating_add(1))
    }
}

/// The clock one tick after `(wall, logical)`: a full logical counter carries into the wall
/// time, so the clock never goes back.
fn tick(wall: u64, logical: u32) -> Hlc {
    match logical.checked_add(1) {
        Some(l) => Hlc::new(wall, l),
        None => Hlc::new(wall + 1, 0),
    }
}

/// `<wall>-<logical>`, the fork's wire format.
impl fmt::Display for Hlc {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let (wall, logical) = (self.wall, self.logical);
        write!(f, "{wall}-{logical}")
    }
}

impl FromStr for Hlc {
    type Err = Error;

    fn from_str(s: &str) -> Result<Self, Error> {
        let (wall, logical) = s.split_once('-').ok_or(Error::InvalidHlc)?;
        let digits = |p: &str| !p.is_empty() && p.bytes().all(|b| b.is_ascii_digit());
        if !digits(wall) || !digits(logical) {
            return Err(Error::InvalidHlc);
        }
        let wall: u64 = wall.parse().map_err(|_| Error::InvalidHlc)?;
        let logical: u32 = logical.parse().map_err(|_| Error::InvalidHlc)?;
        if wall == 0 {
            return Err(Error::InvalidHlc);
        }
        Ok(Hlc { wall, logical })
    }
}

/// The node's clock state. Not thread-safe by itself; the keyspace wraps it in a mutex.
#[derive(Debug, Clone)]
pub struct HlcClock {
    last: Hlc,
    /// Max tolerated distance between HLC wall time and physical time, `0` = disabled.
    max_drift_us: u64,
}

/// Default drift tolerance of the fork: 500 ms.
pub const DEFAULT_MAX_DRIFT_US: u64 = 500_000;

impl HlcClock {
    pub fn new(max_drift_us: u64) -> Self {
        Self {
            last: Hlc::ZERO,
            max_drift_us,
        }
    }

    pub fn last(&self) -> Hlc {
        self.last
    }

    /// Timestamp for a local event at physical time `pt` (µs).
    ///
    /// Self-stabilization: if the clock ran more than the drift tolerance ahead of physical time,
    /// it is reset to physical time instead of letting the divergence compound.
    pub fn next_local(&mut self, pt: u64) -> Hlc {
        let drifted =
            self.max_drift_us > 0 && self.last.wall > pt.saturating_add(self.max_drift_us);
        if drifted || pt > self.last.wall {
            self.last = Hlc::new(pt, 0);
        } else {
            self.last = tick(self.last.wall, self.last.logical);
        }
        self.last
    }

    /// Merges a remote timestamp received at physical time `pt` (µs).
    ///
    /// Fails with [`Error::ClockDrift`] if `remote` is further ahead of `pt` than the drift
    /// tolerance; the fork drops such operations and leaves the clock alone.
    pub fn observe(&mut self, remote: Hlc, pt: u64) -> Result<Hlc, Error> {
        if self.max_drift_us > 0 && remote.wall > pt.saturating_add(self.max_drift_us) {
            return Err(Error::ClockDrift {
                ahead_us: remote.wall - pt,
            });
        }
        let max_wall = self.last.wall.max(pt).max(remote.wall);
        self.last = if max_wall == self.last.wall && max_wall == remote.wall {
            tick(max_wall, self.last.logical.max(remote.logical))
        } else if max_wall == self.last.wall {
            tick(max_wall, self.last.logical)
        } else if max_wall == remote.wall {
            tick(max_wall, remote.logical)
        } else {
            Hlc::new(max_wall, 0)
        };
        Ok(self.last)
    }

    /// Raises the clock to at least `hlc` without drift checks, e.g. after loading a snapshot.
    pub fn restore(&mut self, hlc: Hlc) {
        if hlc > self.last {
            self.last = hlc;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn local_ticks_are_strictly_increasing() {
        let mut c = HlcClock::new(DEFAULT_MAX_DRIFT_US);
        let a = c.next_local(1_000);
        let b = c.next_local(1_000);
        let d = c.next_local(999); // physical clock went backwards
        let e = c.next_local(2_000);
        assert!(a < b && b < d && d < e);
        assert_eq!(a, Hlc::new(1_000, 0));
        assert_eq!(b, Hlc::new(1_000, 1));
        assert_eq!(d, Hlc::new(1_000, 2));
        assert_eq!(e, Hlc::new(2_000, 0));
    }

    #[test]
    fn a_full_logical_counter_carries_into_the_wall_time() {
        let mut c = HlcClock::new(0);
        let full = Hlc::new(1_000, u32::MAX);
        let a = c.observe(full, 1_000).unwrap();
        assert_eq!(a, Hlc::new(1_001, 0));
        let b = c.next_local(1_000);
        assert!(full < a && a < b);
    }

    #[test]
    fn logical_increments_when_wall_clocks_are_equal() {
        let mut c = HlcClock::new(DEFAULT_MAX_DRIFT_US);
        c.next_local(5_000);
        let r = c.observe(Hlc::new(5_000, 7), 5_000).unwrap();
        assert_eq!(r, Hlc::new(5_000, 8));
        assert!(c.next_local(5_000) > r);
    }

    #[test]
    fn observe_takes_remote_wall_time_if_ahead() {
        let mut c = HlcClock::new(DEFAULT_MAX_DRIFT_US);
        c.next_local(1_000);
        let r = c.observe(Hlc::new(1_200, 3), 1_100).unwrap();
        assert_eq!(r, Hlc::new(1_200, 4));
        // a remote timestamp from the past only bumps the logical counter
        let r = c.observe(Hlc::new(10, 0), 1_100).unwrap();
        assert_eq!(r, Hlc::new(1_200, 5));
        // physical time ahead of both resets the logical counter
        assert_eq!(
            c.observe(Hlc::new(10, 0), 9_000).unwrap(),
            Hlc::new(9_000, 0)
        );
    }

    #[test]
    fn remote_drift_is_rejected_and_ignored() {
        let mut c = HlcClock::new(500_000);
        c.next_local(1_000_000);
        let err = c.observe(Hlc::new(2_000_000, 0), 1_000_000).unwrap_err();
        assert!(matches!(
            err,
            Error::ClockDrift {
                ahead_us: 1_000_000
            }
        ));
        assert_eq!(c.last(), Hlc::new(1_000_000, 0));
        // within tolerance is fine
        assert!(c.observe(Hlc::new(1_400_000, 0), 1_000_000).is_ok());
    }

    #[test]
    fn local_clock_self_stabilizes() {
        let mut c = HlcClock::new(500_000);
        c.restore(Hlc::new(10_000_000, 4));
        assert_eq!(c.next_local(1_000_000), Hlc::new(1_000_000, 0));
        let mut off = HlcClock::new(0);
        off.restore(Hlc::new(10_000_000, 4));
        assert_eq!(off.next_local(1_000_000), Hlc::new(10_000_000, 5));
    }

    #[test]
    fn wire_format_roundtrip() {
        let h = Hlc::new(1_700_000_000_000_000, 42);
        assert_eq!(h.to_string(), "1700000000000000-42");
        assert_eq!("1700000000000000-42".parse::<Hlc>().unwrap(), h);
        for bad in [
            "", "1", "1-", "-1", "0-1", "a-1", "1-b", "1--1", "+1-1", "1-2-3",
        ] {
            assert!(bad.parse::<Hlc>().is_err(), "{bad}");
        }
    }
}

/// Lock-free [`HlcClock`]: the state is packed into one `AtomicU64` and updated by CAS, so
/// concurrent local writes on different shards don't serialize on a mutex.
///
/// Packing: 52 bits wall time (µs, good until the year 2112) and 12 bits logical. A logical
/// counter that overflows carries into the wall time, which keeps the clock strictly monotonic.
#[derive(Debug)]
pub struct AtomicHlc {
    packed: std::sync::atomic::AtomicU64,
    max_drift_us: u64,
}

const LOGICAL_BITS: u32 = 12;
const LOGICAL_MASK: u64 = (1 << LOGICAL_BITS) - 1;

fn pack(h: Hlc) -> u64 {
    let logical = u64::from(h.logical);
    let wall = h.wall + (logical >> LOGICAL_BITS);
    (wall << LOGICAL_BITS) | (logical & LOGICAL_MASK)
}

fn unpack(p: u64) -> Hlc {
    Hlc::new(p >> LOGICAL_BITS, (p & LOGICAL_MASK) as u32)
}

impl AtomicHlc {
    pub fn new(max_drift_us: u64) -> Self {
        Self {
            packed: std::sync::atomic::AtomicU64::new(0),
            max_drift_us,
        }
    }

    pub fn last(&self) -> Hlc {
        unpack(self.packed.load(std::sync::atomic::Ordering::Acquire))
    }

    fn update(&self, f: impl Fn(&mut HlcClock) -> Result<Hlc, Error>) -> Result<Hlc, Error> {
        use std::sync::atomic::Ordering;
        let mut cur = self.packed.load(Ordering::Acquire);
        loop {
            let mut clock = HlcClock {
                last: unpack(cur),
                max_drift_us: self.max_drift_us,
            };
            let next = pack(f(&mut clock)?);
            match self
                .packed
                .compare_exchange_weak(cur, next, Ordering::AcqRel, Ordering::Acquire)
            {
                Ok(_) => return Ok(unpack(next)),
                Err(actual) => cur = actual,
            }
        }
    }

    /// See [`HlcClock::next_local`].
    pub fn next_local(&self, pt: u64) -> Hlc {
        self.update(|c| Ok(c.next_local(pt))).expect("infallible")
    }

    /// See [`HlcClock::observe`].
    pub fn observe(&self, remote: Hlc, pt: u64) -> Result<Hlc, Error> {
        self.update(|c| c.observe(remote, pt))
    }

    /// See [`HlcClock::restore`].
    pub fn restore(&self, hlc: Hlc) {
        self.update(|c| {
            c.restore(hlc);
            Ok(c.last())
        })
        .expect("infallible");
    }
}

#[cfg(test)]
mod atomic_tests {
    use super::*;

    #[test]
    fn logical_overflow_carries_into_wall() {
        let c = AtomicHlc::new(0);
        let max = u32::try_from(LOGICAL_MASK).unwrap();
        c.restore(Hlc::new(1_000, max - 1));
        let a = c.next_local(10);
        let b = c.next_local(10);
        assert_eq!(a, Hlc::new(1_000, max));
        assert_eq!(b, Hlc::new(1_001, 0));
        assert!(b > a);
    }

    #[test]
    fn concurrent_ticks_are_unique() {
        let c = std::sync::Arc::new(AtomicHlc::new(DEFAULT_MAX_DRIFT_US));
        let all: Vec<Hlc> = std::thread::scope(|s| {
            let hs: Vec<_> = (0..8)
                .map(|_| {
                    let c = c.clone();
                    s.spawn(move || (0..10_000).map(|_| c.next_local(5_000)).collect::<Vec<_>>())
                })
                .collect();
            hs.into_iter().flat_map(|h| h.join().unwrap()).collect()
        });
        let mut sorted = all.clone();
        sorted.sort();
        sorted.dedup();
        assert_eq!(sorted.len(), all.len());
    }
}
