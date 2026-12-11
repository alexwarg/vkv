//! A persistent hash array mapped trie from byte-string keys to values: the shard map of the
//! keyspace.
//!
//! - **Lookup:** one hash and one key comparison. The root has 256 children, indexed directly
//!   by the hash's top 8 bits; below it the nodes are 32-way. A few thousand keys are 2 levels
//!   deep, a few hundred thousand 3.
//! - **Snapshots:** [`Clone`] is O(1). A write copies only the nodes on its path that a clone
//!   still shares (`Arc::make_mut`), so nothing is copied while no clone is alive.
//! - **Order:** the trie consumes the hash from the most significant bits, so iteration is in
//!   ascending hash order. [`HamtMap::iter_from`] resumes strictly after a hash, which gives
//!   resumable scans the SCAN guarantee: a key present for the whole scan is visited exactly
//!   once, whatever is written in between. Keys with the same 64-bit hash form one group; a
//!   caller that pages must not stop inside a group (see [`HamtMap::iter_from`]).
//! - **Nodes** hold their slots in an exactly sized array: a leaf stores the hash and the value
//!   inline. The value holds its own key ([`Keyed`]), so the map stores no keys of its own.

use bytes::Bytes;
use std::hash::BuildHasher;

/// The default hasher: foldhash, fast, with a random seed per map by default (keys cannot be
/// chosen to collide without knowing it) or a given one (`with_seed`) for a reproducible order.
pub type RandomState = foldhash::fast::SeedableRandomState;
use std::sync::Arc;

/// Hash bits the root consumes: 256 children, 2 KiB of pointers per map.
const ROOT_BITS: u32 = 8;
const ROOT: usize = 1 << ROOT_BITS;
/// Hash bits each level below the root consumes.
const BITS: u32 = 5;
/// The deepest level below the root (the last one gets the remaining bit).
const LEVELS: u32 = (64 - ROOT_BITS).div_ceil(BITS);

/// The root child of `hash`: its top bits.
fn root_index(hash: u64) -> usize {
    (hash >> (64 - ROOT_BITS)) as usize
}

/// The slot index of `hash` at `depth` (1 is the level below the root): the next 5 bits from
/// the most significant end. Bit strings beyond the hash are zero, so the index order is the
/// hash order at every level.
fn frag(hash: u64, depth: u32) -> u32 {
    // the bits consumed down to `depth`, at most 8 + 5 × 12 = 68; in u32, so the compiler
    // keeps the shift as a running counter over the levels of a lookup
    let used = ROOT_BITS + BITS * depth;
    let v = if used <= 64 {
        hash >> (64 - used)
    } else {
        hash << (used - 64)
    };
    (v & ((1 << BITS) - 1)) as u32
}

/// A value that holds its key: the map stores it as the value's key.
pub trait Keyed {
    fn key(&self) -> &[u8];
}

/// A key and a value, for maps whose values do not hold their keys.
impl<T> Keyed for (Bytes, T) {
    fn key(&self) -> &[u8] {
        &self.0
    }
}

/// A map from byte strings to values that hold them ([`Keyed`]), hashed with `S`. See the
/// module documentation.
pub struct HamtMap<V, S = RandomState> {
    /// [`ROOT`] nodes; the empty ones share one allocation until written.
    root: Arc<Vec<Arc<Node<V>>>>,
    len: usize,
    hasher: S,
}

impl<V, S: Clone> Clone for HamtMap<V, S> {
    fn clone(&self) -> Self {
        Self {
            root: self.root.clone(),
            len: self.len,
            hasher: self.hasher.clone(),
        }
    }
}

impl<V: std::fmt::Debug, S> std::fmt::Debug for HamtMap<V, S> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_list().entries(self.iter().map(|(_, v)| v)).finish()
    }
}

struct Node<V> {
    bitmap: u32,
    slots: Box<[Slot<V>]>,
}

impl<V: Clone> Clone for Node<V> {
    fn clone(&self) -> Self {
        Self {
            bitmap: self.bitmap,
            slots: self.slots.clone(),
        }
    }
}

enum Slot<V> {
    Leaf {
        hash: u64,
        value: V,
    },
    /// Keys with the same full hash, in insertion order.
    Collision {
        hash: u64,
        entries: Box<[V]>,
    },
    Child(Arc<Node<V>>),
}

impl<V: Clone> Clone for Slot<V> {
    fn clone(&self) -> Self {
        match self {
            Slot::Leaf { hash, value } => Slot::Leaf {
                hash: *hash,
                value: value.clone(),
            },
            Slot::Collision { hash, entries } => Slot::Collision {
                hash: *hash,
                entries: entries.clone(),
            },
            Slot::Child(n) => Slot::Child(n.clone()),
        }
    }
}

impl<V> Slot<V> {
    fn hash(&self) -> Option<u64> {
        match self {
            Slot::Leaf { hash, .. } | Slot::Collision { hash, .. } => Some(*hash),
            Slot::Child(_) => None,
        }
    }

    /// A placeholder to move a slot out with `mem::replace`; does not allocate.
    fn empty() -> Self {
        Slot::Collision {
            hash: 0,
            entries: Box::new([]),
        }
    }
}

impl<V> Node<V> {
    fn empty() -> Self {
        Node {
            bitmap: 0,
            slots: Box::new([]),
        }
    }

    fn index(&self, bit: u32) -> usize {
        (self.bitmap & (bit - 1)).count_ones() as usize
    }

    fn insert_slot(&mut self, at: usize, bit: u32, slot: Slot<V>) {
        let old = std::mem::take(&mut self.slots).into_vec();
        let mut v = Vec::with_capacity(old.len() + 1);
        let mut it = old.into_iter();
        v.extend(it.by_ref().take(at));
        v.push(slot);
        v.extend(it);
        self.slots = v.into_boxed_slice();
        self.bitmap |= bit;
    }

    fn remove_slot(&mut self, at: usize, bit: u32) -> Slot<V> {
        let mut v = std::mem::take(&mut self.slots).into_vec();
        let slot = v.remove(at);
        self.slots = v.into_boxed_slice();
        self.bitmap &= !bit;
        slot
    }

    /// A node holding two slots of different hashes, at `depth`: nested while their indices
    /// agree.
    fn pair(depth: u32, a: Slot<V>, ha: u64, b: Slot<V>, hb: u64) -> Node<V> {
        debug_assert!(ha != hb && depth <= LEVELS);
        let (fa, fb) = (frag(ha, depth), frag(hb, depth));
        if fa == fb {
            Node {
                bitmap: 1 << fa,
                slots: Box::new([Slot::Child(Arc::new(Node::pair(depth + 1, a, ha, b, hb)))]),
            }
        } else {
            let slots = if fa < fb { [a, b] } else { [b, a] };
            Node {
                bitmap: (1 << fa) | (1 << fb),
                slots: Box::new(slots),
            }
        }
    }
}

impl<V: Clone + Keyed> Node<V> {
    fn insert(&mut self, depth: u32, hash: u64, value: V) -> Option<V> {
        let bit = 1 << frag(hash, depth);
        let at = self.index(bit);
        if self.bitmap & bit == 0 {
            self.insert_slot(at, bit, Slot::Leaf { hash, value });
            return None;
        }
        match &mut self.slots[at] {
            Slot::Child(child) => Arc::make_mut(child).insert(depth + 1, hash, value),
            Slot::Leaf { hash: h, value: v } if *h == hash => {
                if v.key() == value.key() {
                    return Some(std::mem::replace(v, value));
                }
                let old = std::mem::replace(&mut self.slots[at], Slot::empty());
                let Slot::Leaf { value: v, .. } = old else {
                    unreachable!()
                };
                self.slots[at] = Slot::Collision {
                    hash,
                    entries: Box::new([v, value]),
                };
                None
            }
            Slot::Collision { hash: h, entries } if *h == hash => {
                if let Some(v) = entries.iter_mut().find(|v| v.key() == value.key()) {
                    return Some(std::mem::replace(v, value));
                }
                let mut grown = std::mem::take(entries).into_vec();
                grown.push(value);
                *entries = grown.into_boxed_slice();
                None
            }
            // a leaf or group of another hash: both move one level down
            other => {
                let other_hash = other.hash().expect("not a child");
                let old = std::mem::replace(other, Slot::empty());
                let node = Node::pair(depth + 1, old, other_hash, Slot::Leaf { hash, value }, hash);
                self.slots[at] = Slot::Child(Arc::new(node));
                None
            }
        }
    }

    /// The value of `key`, which must be in this node: copies the nodes on its path that are
    /// shared with a snapshot.
    fn get_mut(&mut self, depth: u32, hash: u64, key: &[u8]) -> Option<&mut V> {
        let at = self.index(1 << frag(hash, depth));
        match &mut self.slots[at] {
            Slot::Leaf { value, .. } => Some(value),
            Slot::Collision { entries, .. } => entries.iter_mut().find(|v| v.key() == key),
            Slot::Child(child) => Arc::make_mut(child).get_mut(depth + 1, hash, key),
        }
    }

    fn remove(&mut self, depth: u32, hash: u64, key: &[u8]) -> Option<V> {
        let bit = 1 << frag(hash, depth);
        if self.bitmap & bit == 0 {
            return None;
        }
        let at = self.index(bit);
        match &mut self.slots[at] {
            Slot::Leaf { hash: h, value } if *h == hash && value.key() == key => {
                match self.remove_slot(at, bit) {
                    Slot::Leaf { value, .. } => Some(value),
                    _ => unreachable!(),
                }
            }
            Slot::Collision { hash: h, entries } if *h == hash => {
                let i = entries.iter().position(|v| v.key() == key)?;
                let mut v = std::mem::take(entries).into_vec();
                let value = v.remove(i);
                self.slots[at] = if v.len() == 1 {
                    let value = v.pop().expect("one left");
                    Slot::Leaf { hash, value }
                } else {
                    Slot::Collision {
                        hash,
                        entries: v.into_boxed_slice(),
                    }
                };
                Some(value)
            }
            Slot::Child(child) => {
                let child = Arc::make_mut(child);
                let value = child.remove(depth + 1, hash, key)?;
                // a child left with one leaf or group moves up (a child always holds two keys)
                if child.slots.len() == 1 && !matches!(child.slots[0], Slot::Child(_)) {
                    let last = std::mem::replace(&mut child.slots[0], Slot::empty());
                    self.slots[at] = last;
                }
                Some(value)
            }
            _ => None,
        }
    }
}

impl<V> HamtMap<V, RandomState> {
    /// An empty map with a randomly seeded hasher.
    pub fn new() -> Self {
        Self::with_hasher(RandomState::default())
    }
}

impl<V> Default for HamtMap<V, RandomState> {
    fn default() -> Self {
        Self::new()
    }
}

impl<V, S> HamtMap<V, S> {
    pub fn len(&self) -> usize {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// Every value as `(hash, value)`, in ascending hash order.
    pub fn iter(&self) -> Iter<'_, V> {
        Iter {
            root: &self.root,
            next_root: 0,
            stack: Vec::new(),
            group: None,
        }
    }

    /// The entries whose hash is greater than `after` (all of them for `None`), in ascending
    /// hash order. To resume a scan where it stopped, pass the hash of the last entry it
    /// handled; stop only between entries of different hashes, or the rest of a group of equal
    /// hashes is skipped.
    pub fn iter_from(&self, after: Option<u64>) -> Iter<'_, V> {
        let Some(after) = after else {
            return self.iter();
        };
        let mut stack = Vec::new();
        let ri = root_index(after);
        let mut node = &*self.root[ri];
        let mut depth = 1;
        loop {
            let f = frag(after, depth);
            let bit = 1u32 << f;
            let at = node.index(bit);
            if node.bitmap & bit == 0 {
                // the slots from `at` on have greater indices: all of their hashes are greater
                stack.push((node, at));
                break;
            }
            // resume after the slot on the path of `after`
            stack.push((node, at + 1));
            match &node.slots[at] {
                Slot::Child(child) => {
                    node = child;
                    depth += 1;
                }
                slot => {
                    if slot.hash().expect("not a child") > after {
                        stack.last_mut().expect("pushed").1 = at;
                    }
                    break;
                }
            }
        }
        Iter {
            root: &self.root,
            next_root: ri + 1,
            stack,
            group: None,
        }
    }
}

impl<'a, V, S> IntoIterator for &'a HamtMap<V, S> {
    type Item = (u64, &'a V);
    type IntoIter = Iter<'a, V>;

    fn into_iter(self) -> Iter<'a, V> {
        self.iter()
    }
}

impl<V, S: BuildHasher> HamtMap<V, S> {
    pub fn with_hasher(hasher: S) -> Self {
        Self {
            // one empty node, shared until written
            root: Arc::new(std::iter::repeat_n(Arc::new(Node::empty()), ROOT).collect()),
            len: 0,
            hasher,
        }
    }

    pub fn hasher(&self) -> &S {
        &self.hasher
    }

    /// The hash the map orders `key` by.
    pub fn hash(&self, key: &[u8]) -> u64 {
        self.hasher.hash_one(key)
    }
}

impl<V: Keyed, S: BuildHasher> HamtMap<V, S> {
    pub fn get(&self, key: &[u8]) -> Option<&V> {
        self.get_hashed(self.hash(key), key)
    }

    fn get_hashed(&self, hash: u64, key: &[u8]) -> Option<&V> {
        self.find_hashed(hash, |v| v.key() == key)
    }

    /// The first value with hash `hash` that `pred` accepts (several values share a hash only
    /// in a collision group).
    pub fn find_hashed(&self, hash: u64, pred: impl Fn(&V) -> bool) -> Option<&V> {
        let mut node = &*self.root[root_index(hash)];
        let mut depth = 1;
        loop {
            let bit = 1 << frag(hash, depth);
            if node.bitmap & bit == 0 {
                return None;
            }
            match &node.slots[node.index(bit)] {
                Slot::Leaf { hash: h, value } => {
                    return (*h == hash && pred(value)).then_some(value);
                }
                Slot::Collision { hash: h, entries } => {
                    return entries.iter().find(|v| *h == hash && pred(v));
                }
                Slot::Child(child) => {
                    node = child;
                    depth += 1;
                }
            }
        }
    }

    pub fn contains_key(&self, key: &[u8]) -> bool {
        self.get(key).is_some()
    }
}

impl<V: Clone + Keyed, S: BuildHasher> HamtMap<V, S> {
    /// Inserts or replaces the value of the same key; returns the old value.
    pub fn insert(&mut self, value: V) -> Option<V> {
        let hash = self.hash(value.key());
        let child = &mut Arc::make_mut(&mut self.root)[root_index(hash)];
        let old = Arc::make_mut(child).insert(1, hash, value);
        if old.is_none() {
            self.len += 1;
        }
        old
    }

    /// The value of `key` to change in place. Copies the nodes on its path that a snapshot
    /// shares (as [`HamtMap::insert`] does); a missing key copies nothing. The value's key must
    /// not change.
    pub fn get_mut(&mut self, key: &[u8]) -> Option<&mut V> {
        let hash = self.hash(key);
        self.get_hashed(hash, key)?;
        let child = &mut Arc::make_mut(&mut self.root)[root_index(hash)];
        Arc::make_mut(child).get_mut(1, hash, key)
    }

    pub fn remove(&mut self, key: &[u8]) -> Option<V> {
        let hash = self.hash(key);
        let child = &mut Arc::make_mut(&mut self.root)[root_index(hash)];
        let old = Arc::make_mut(child).remove(1, hash, key);
        if old.is_some() {
            self.len -= 1;
        }
        old
    }
}

/// A collision group being iterated: its hash, entries and next index.
type Group<'a, V> = (u64, &'a [V], usize);

/// Iterator over `(hash, value)` in ascending hash order; see [`HamtMap::iter_from`].
pub struct Iter<'a, V> {
    root: &'a [Arc<Node<V>>],
    /// The root child to visit when `stack` is empty.
    next_root: usize,
    /// Nodes on the path, each with the index of its next slot.
    stack: Vec<(&'a Node<V>, usize)>,
    /// A collision group being visited: its hash, entries and next index.
    group: Option<Group<'a, V>>,
}

impl<'a, V> Iterator for Iter<'a, V> {
    type Item = (u64, &'a V);

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            if let Some((hash, entries, i)) = &mut self.group {
                if let Some(v) = entries.get(*i) {
                    *i += 1;
                    return Some((*hash, v));
                }
                self.group = None;
            }
            let Some((node, next)) = self.stack.last_mut() else {
                let child = self.root.get(self.next_root)?;
                self.next_root += 1;
                self.stack.push((child, 0));
                continue;
            };
            let node: &'a Node<V> = node;
            let Some(slot) = node.slots.get(*next) else {
                self.stack.pop();
                continue;
            };
            *next += 1;
            match slot {
                Slot::Leaf { hash, value } => return Some((*hash, value)),
                Slot::Collision { hash, entries } => self.group = Some((*hash, entries, 0)),
                Slot::Child(child) => self.stack.push((child, 0)),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;
    use std::collections::HashMap;
    use std::hash::Hasher;

    /// Hashes to the key's first byte times a constant: few distinct hashes, many collisions.
    #[derive(Clone, Default)]
    struct Coarse;
    struct CoarseHasher(u64);
    impl Hasher for CoarseHasher {
        fn finish(&self) -> u64 {
            self.0
        }
        fn write(&mut self, bytes: &[u8]) {
            if let Some(b) = bytes.first() {
                self.0 = (u64::from(*b) % 4).wrapping_mul(0x9e37_79b9_7f4a_7c15);
            }
        }
        // the slice length prefix: ignored
        fn write_usize(&mut self, _: usize) {}
    }
    impl BuildHasher for Coarse {
        type Hasher = CoarseHasher;
        fn build_hasher(&self) -> CoarseHasher {
            CoarseHasher(0)
        }
    }

    /// Takes the key's first 8 bytes as the hash: tests choose the trie shape.
    #[derive(Clone, Default)]
    struct Raw;
    struct RawHasher(u64);
    impl Hasher for RawHasher {
        fn finish(&self) -> u64 {
            self.0
        }
        fn write(&mut self, bytes: &[u8]) {
            let mut b = [0; 8];
            let n = bytes.len().min(8);
            b[..n].copy_from_slice(&bytes[..n]);
            self.0 = u64::from_be_bytes(b);
        }
        fn write_usize(&mut self, _: usize) {}
    }
    impl BuildHasher for Raw {
        type Hasher = RawHasher;
        fn build_hasher(&self) -> RawHasher {
            RawHasher(0)
        }
    }

    /// Maps over `(key, value)` pairs, used like a key-value map.
    trait Kv<T> {
        fn put(&mut self, k: Bytes, v: T) -> Option<T>;
        fn at(&self, k: &[u8]) -> Option<&T>;
        fn take(&mut self, k: &[u8]) -> Option<T>;
    }
    impl<T: Clone, S: BuildHasher> Kv<T> for HamtMap<(Bytes, T), S> {
        fn put(&mut self, k: Bytes, v: T) -> Option<T> {
            self.insert((k, v)).map(|(_, v)| v)
        }
        fn at(&self, k: &[u8]) -> Option<&T> {
            self.get(k).map(|(_, v)| v)
        }
        fn take(&mut self, k: &[u8]) -> Option<T> {
            self.remove(k).map(|(_, v)| v)
        }
    }

    fn key(i: u64) -> Bytes {
        Bytes::from(i.to_be_bytes().to_vec())
    }

    /// A key costs one slot in a node (plus its share of the nodes above): the keyspace's
    /// entry and its hash, the tag in a niche of the entry.
    #[test]
    fn keyspace_slots_stay_compact() {
        assert_eq!(size_of::<Slot<crate::entry::Entry>>(), 64);
    }

    #[test]
    fn insert_get_remove() {
        let mut m = HamtMap::new();
        for i in 0..10_000u64 {
            assert_eq!(m.put(Bytes::from(format!("k{i}")), i), None);
        }
        assert_eq!(m.len(), 10_000);
        assert_eq!(m.put(Bytes::from("k7"), 70), Some(7));
        assert_eq!(m.at(b"k7"), Some(&70));
        assert_eq!(m.at(b"nope"), None);
        for i in 0..10_000u64 {
            assert!(m.take(format!("k{i}").as_bytes()).is_some());
        }
        assert!(m.is_empty());
        assert!(
            m.root.iter().all(|n| n.slots.is_empty()),
            "nodes collapse when emptied"
        );
    }

    #[test]
    fn deep_paths_and_collapse() {
        // hashes that agree on the first 60 bits: a chain of nodes, removed again
        let mut m = HamtMap::with_hasher(Raw);
        let (a, b) = (key(0x1234_5678_9abc_def0), key(0x1234_5678_9abc_def1));
        m.put(a.clone(), 1);
        m.put(b.clone(), 2);
        assert_eq!((m.at(&a), m.at(&b)), (Some(&1), Some(&2)));
        assert_eq!(
            m.iter().map(|(_, (_, v))| *v).collect::<Vec<_>>(),
            [1, 2],
            "hash order"
        );
        m.take(&a);
        assert!(
            matches!(m.root[0x12].slots[..], [Slot::Leaf { .. }]),
            "the chain collapsed into one leaf below the root"
        );
        // the last 4 bits only: the 13th level
        let (c, d) = (key(0xff), key(0xfe));
        m.put(c.clone(), 3);
        m.put(d.clone(), 4);
        assert_eq!((m.at(&c), m.at(&d)), (Some(&3), Some(&4)));
        assert_eq!(
            m.iter().map(|(h, _)| h).collect::<Vec<_>>(),
            [0xfe, 0xff, 0x1234_5678_9abc_def1]
        );
    }

    #[test]
    fn collisions() {
        let mut m = HamtMap::with_hasher(Coarse);
        for i in 0..40u8 {
            m.put(Bytes::from(vec![i, i]), i);
        }
        assert_eq!(m.len(), 40);
        for i in 0..40u8 {
            assert_eq!(m.at(&[i, i]), Some(&i));
        }
        assert_eq!(m.put(Bytes::from(vec![5, 5]), 50), Some(5));
        // groups are visited whole, in hash order
        let hashes: Vec<u64> = m.iter().map(|(h, _)| h).collect();
        assert!(hashes.windows(2).all(|w| w[0] <= w[1]));
        for i in 0..40u8 {
            assert!(m.take(&[i, i]).is_some(), "{i}");
        }
        assert!(m.is_empty());
    }

    #[test]
    fn get_mut_copies_only_what_it_changes() {
        let mut m: HamtMap<(Bytes, u64)> = HamtMap::new();
        for i in 0..1000u64 {
            m.put(key(i), i);
        }
        let snap = m.clone();
        // a missing key: the snapshot still shares everything
        assert!(m.get_mut(b"missing").is_none());
        assert!(Arc::ptr_eq(&m.root, &snap.root));
        // a change: the snapshot keeps the old value, other root children stay shared
        m.get_mut(&key(7)).unwrap().1 = 70;
        assert_eq!((m.at(&key(7)), snap.at(&key(7))), (Some(&70), Some(&7)));
        let shared = (m.root.iter().zip(snap.root.iter()))
            .filter(|(a, b)| Arc::ptr_eq(a, b))
            .count();
        assert_eq!(shared, ROOT - 1);
        // without a snapshot, nothing is copied
        drop(snap);
        let before = Arc::as_ptr(&m.root);
        m.get_mut(&key(8)).unwrap().1 = 80;
        assert_eq!(Arc::as_ptr(&m.root), before);
    }

    #[test]
    fn find_hashed_picks_within_a_collision_group() {
        // all keys starting with the same byte share a hash
        let mut m = HamtMap::with_hasher(Coarse);
        for k in ["a1", "a22", "a333", "b1"] {
            m.put(Bytes::from(k), k.len());
        }
        let h = m.hash(b"a");
        let by_len = |n: usize| {
            m.find_hashed(h, |(k, _)| k.len() == n)
                .map(|(k, _)| k.clone())
        };
        assert_eq!(by_len(3), Some(Bytes::from("a22")));
        assert_eq!(by_len(4), Some(Bytes::from("a333")));
        assert_eq!(by_len(5), None);
        assert_eq!(m.find_hashed(m.hash(b"c"), |_| true), None);
    }

    #[test]
    fn clones_are_snapshots() {
        let mut m = HamtMap::new();
        for i in 0..1000u64 {
            m.put(key(i), i);
        }
        let snap = m.clone();
        for i in 0..1000u64 {
            if i % 2 == 0 {
                m.take(&key(i));
            } else {
                m.put(key(i), i + 1);
            }
        }
        assert_eq!(snap.len(), 1000);
        assert!((0..1000).all(|i| snap.at(&key(i)) == Some(&i)));
        assert_eq!(m.len(), 500);
    }

    proptest! {
        /// The same as a `HashMap` under any sequence of inserts and removes, with iteration in
        /// hash order and `iter_from` resuming at any point.
        #[test]
        fn behaves_like_a_hash_map(
            // 0 insert, 1 remove, 2 change in place
            ops in proptest::collection::vec((0u8..3, 0u16..300, any::<u8>()), 1..400),
            coarse in any::<bool>(),
        ) {
            fn check<S: BuildHasher + Clone>(
                mut m: HamtMap<(Bytes, u8), S>,
                ops: &[(u8, u16, u8)],
            ) -> Result<(), TestCaseError> {
                let mut model: HashMap<Bytes, u8> = HashMap::new();
                let mut snapshots = Vec::new();
                for (i, &(op, k, v)) in ops.iter().enumerate() {
                    let k = Bytes::from(format!("{k}"));
                    match op {
                        0 => prop_assert_eq!(m.put(k.clone(), v), model.insert(k, v)),
                        1 => prop_assert_eq!(m.take(&k), model.remove(&k)),
                        _ => {
                            let got = m.get_mut(&k).map(|(_, x)| {
                                *x = x.wrapping_add(v);
                                *x
                            });
                            let want = model.get_mut(&k).map(|x| {
                                *x = x.wrapping_add(v);
                                *x
                            });
                            prop_assert_eq!(got, want);
                        }
                    }
                    prop_assert_eq!(m.len(), model.len());
                    if i % 50 == 0 {
                        snapshots.push((m.clone(), model.clone()));
                    }
                }
                for (snap, model) in &snapshots {
                    prop_assert_eq!(snap.len(), model.len());
                    for (k, v) in model {
                        prop_assert_eq!(snap.at(k), Some(v));
                    }
                }
                let all: Vec<(u64, Bytes, u8)> =
                    m.iter().map(|(h, (k, v))| (h, k.clone(), *v)).collect();
                prop_assert_eq!(all.len(), model.len());
                prop_assert!(all.windows(2).all(|w| w[0].0 <= w[1].0));
                for (h, k, v) in &all {
                    prop_assert_eq!(*h, m.hash(k));
                    prop_assert_eq!(model.get(k), Some(v));
                }
                // resuming after any entry's hash gives exactly the entries of greater hash
                for (h, _, _) in all.iter().step_by(7) {
                    let rest: Vec<u64> = m.iter_from(Some(*h)).map(|(h, _)| h).collect();
                    let want: Vec<u64> =
                        all.iter().map(|e| e.0).filter(|x| x > h).collect();
                    prop_assert_eq!(rest, want);
                }
                // and after hashes not in the map
                for probe in [0, 1, u64::MAX / 3, u64::MAX - 1, u64::MAX] {
                    let rest: Vec<u64> = m.iter_from(Some(probe)).map(|(h, _)| h).collect();
                    let want: Vec<u64> =
                        all.iter().map(|e| e.0).filter(|x| *x > probe).collect();
                    prop_assert_eq!(rest, want);
                }
                Ok(())
            }
            if coarse {
                check(HamtMap::with_hasher(Coarse), &ops)?;
            } else {
                check(HamtMap::new(), &ops)?;
            }
        }
    }
}
