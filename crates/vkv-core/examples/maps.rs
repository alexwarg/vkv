//! Candidate shard maps: `imbl::OrdMap` (today), `imbl::OrdMap` with inline keys,
//! `imbl::HashMap` (a persistent HAMT), `hashbrown::HashMap` (a mutable hash table) and
//! `std::collections::BTreeMap` and `vkv_core::hamt::HamtMap` (the shard map). Per map: insert, get (hit and miss), overwrite after a
//! snapshot (path copying), remove, iterate, and heap bytes per key.
//!
//! `cargo run --release -p vkv-core --example maps`

#![expect(
    clippy::cast_possible_truncation,
    clippy::cast_possible_wrap,
    clippy::cast_precision_loss,
    reason = "small example values"
)]

use bytes::Bytes;
use std::alloc::{GlobalAlloc, Layout, System};
use std::borrow::Borrow;
use std::cmp::Ordering;
use std::collections::BTreeMap;
use std::hash::{Hash, Hasher};
use std::hint::black_box;
use std::sync::atomic::{AtomicIsize, Ordering::Relaxed};
use std::time::Instant;

/// Counts live heap bytes, for bytes per key.
struct Counting;

static LIVE: AtomicIsize = AtomicIsize::new(0);

// SAFETY: every call goes to the system allocator with the caller's arguments; counting
// touches no allocation.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, l: Layout) -> *mut u8 {
        LIVE.fetch_add(l.size() as isize, Relaxed);
        // SAFETY: the caller's contract for `alloc`, passed on
        unsafe { System.alloc(l) }
    }
    unsafe fn dealloc(&self, p: *mut u8, l: Layout) {
        LIVE.fetch_sub(l.size() as isize, Relaxed);
        // SAFETY: the caller's contract for `dealloc`, passed on
        unsafe { System.dealloc(p, l) }
    }
    unsafe fn realloc(&self, p: *mut u8, l: Layout, new: usize) -> *mut u8 {
        LIVE.fetch_add(new as isize - l.size() as isize, Relaxed);
        // SAFETY: the caller's contract for `realloc`, passed on
        unsafe { System.realloc(p, l, new) }
    }
}

#[global_allocator]
static GLOBAL: Counting = Counting;

/// The size of `vkv_core::Entry`.
type Val = [u8; 96];
const VAL: Val = [7; 96];

/// A key of up to 23 bytes stored inline, longer ones as `Bytes`. Ordered as bytes, compared
/// 8 bytes at a time.
#[derive(Clone)]
enum Key {
    Inline { len: u8, data: [u8; 23] },
    Heap(Bytes),
}

impl Key {
    fn new(k: &[u8]) -> Self {
        if k.len() <= 23 {
            let mut data = [0; 23];
            data[..k.len()].copy_from_slice(k);
            Key::Inline {
                len: k.len() as u8,
                data,
            }
        } else {
            Key::Heap(Bytes::copy_from_slice(k))
        }
    }

    fn as_slice(&self) -> &[u8] {
        match self {
            Key::Inline { len, data } => &data[..*len as usize],
            Key::Heap(b) => b,
        }
    }
}

/// Byte order, by big-endian words while both have 8 bytes left.
fn cmp_words(a: &[u8], b: &[u8]) -> Ordering {
    let n = a.len().min(b.len()) / 8;
    for i in 0..n {
        let x = u64::from_be_bytes(a[i * 8..i * 8 + 8].try_into().unwrap());
        let y = u64::from_be_bytes(b[i * 8..i * 8 + 8].try_into().unwrap());
        if x != y {
            return x.cmp(&y);
        }
    }
    a[n * 8..].cmp(&b[n * 8..])
}

impl PartialEq for Key {
    fn eq(&self, o: &Self) -> bool {
        self.as_slice() == o.as_slice()
    }
}
impl Eq for Key {}
impl PartialOrd for Key {
    fn partial_cmp(&self, o: &Self) -> Option<Ordering> {
        Some(self.cmp(o))
    }
}
impl Ord for Key {
    fn cmp(&self, o: &Self) -> Ordering {
        cmp_words(self.as_slice(), o.as_slice())
    }
}
impl Hash for Key {
    fn hash<H: Hasher>(&self, h: &mut H) {
        self.as_slice().hash(h);
    }
}
impl Borrow<[u8]> for Key {
    fn borrow(&self) -> &[u8] {
        self.as_slice()
    }
}

/// The operations a shard does, over owned `K` keys built from bytes.
trait Map: Clone {
    type K;
    fn key(k: &[u8]) -> Self::K;
    fn new() -> Self;
    fn insert(&mut self, k: Self::K, v: Val);
    fn get(&self, k: &[u8]) -> Option<&Val>;
    fn remove(&mut self, k: &[u8]);
    fn count(&self) -> usize;
}

macro_rules! ordered {
    ($t:ty, $k:ty, $mk:expr) => {
        impl Map for $t {
            type K = $k;
            fn key(k: &[u8]) -> $k {
                $mk(k)
            }
            fn new() -> Self {
                <$t>::new()
            }
            fn insert(&mut self, k: $k, v: Val) {
                <$t>::insert(self, k, v);
            }
            fn get(&self, k: &[u8]) -> Option<&Val> {
                <$t>::get(self, k)
            }
            fn remove(&mut self, k: &[u8]) {
                <$t>::remove(self, k);
            }
            fn count(&self) -> usize {
                self.iter().count()
            }
        }
    };
}

ordered!(imbl::OrdMap<Bytes, Val>, Bytes, Bytes::copy_from_slice);
ordered!(imbl::OrdMap<Key, Val>, Key, Key::new);
ordered!(imbl::HashMap<Bytes, Val>, Bytes, Bytes::copy_from_slice);
ordered!(hashbrown::HashMap<Bytes, Val>, Bytes, Bytes::copy_from_slice);
ordered!(BTreeMap<Bytes, Val>, Bytes, Bytes::copy_from_slice);

impl Map for vkv_core::hamt::HamtMap<(Bytes, Val)> {
    type K = Bytes;
    fn key(k: &[u8]) -> Bytes {
        Bytes::copy_from_slice(k)
    }
    fn new() -> Self {
        vkv_core::hamt::HamtMap::new()
    }
    fn insert(&mut self, k: Bytes, v: Val) {
        vkv_core::hamt::HamtMap::insert(self, (k, v));
    }
    fn get(&self, k: &[u8]) -> Option<&Val> {
        vkv_core::hamt::HamtMap::get(self, k).map(|(_, v)| v)
    }
    fn remove(&mut self, k: &[u8]) {
        vkv_core::hamt::HamtMap::remove(self, k);
    }
    fn count(&self) -> usize {
        self.iter().count()
    }
}

/// `imbl::OrdMap` with inline keys, looked up with a [`Key`] (word compares) instead of `&[u8]`.
#[derive(Clone)]
struct OrdInlineKeyLookup(imbl::OrdMap<Key, Val>);

impl Map for OrdInlineKeyLookup {
    type K = Key;
    fn key(k: &[u8]) -> Key {
        Key::new(k)
    }
    fn new() -> Self {
        Self(imbl::OrdMap::new())
    }
    fn insert(&mut self, k: Key, v: Val) {
        self.0.insert(k, v);
    }
    fn get(&self, k: &[u8]) -> Option<&Val> {
        self.0.get(&Key::new(k))
    }
    fn remove(&mut self, k: &[u8]) {
        self.0.remove(&Key::new(k));
    }
    fn count(&self) -> usize {
        self.0.iter().count()
    }
}

/// Makes the `i`th key of a set.
type KeyGen = Box<dyn Fn(usize) -> Vec<u8>>;

fn ns(n: usize, f: impl FnOnce()) -> f64 {
    let t = Instant::now();
    f();
    t.elapsed().as_nanos() as f64 / n as f64
}

/// A permutation of `0..n` (xorshift Fisher-Yates), so accesses miss the cache like a server's.
fn shuffled(n: usize, mut seed: u64) -> Vec<usize> {
    let mut v: Vec<usize> = (0..n).collect();
    for i in (1..n).rev() {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        v.swap(i, (seed % (i as u64 + 1)) as usize);
    }
    v
}

fn run<M: Map>(name: &str, keys: &[Vec<u8>], misses: &[Vec<u8>]) {
    let n = keys.len();
    let order = shuffled(n, 0x9e37_79b9_7f4a_7c15);
    let before = LIVE.load(Relaxed);
    let mut m = M::new();
    let insert = ns(n, || {
        for k in keys {
            m.insert(M::key(k), VAL);
        }
    });
    let bytes = (LIVE.load(Relaxed) - before) as f64 / n as f64;
    let get = ns(n, || {
        for &i in &order {
            black_box(m.get(&keys[i]));
        }
    });
    let miss = ns(n, || {
        for k in misses {
            black_box(m.get(k));
        }
    });
    let overwrite = ns(n, || {
        for &i in &order {
            m.insert(M::key(&keys[i]), VAL);
        }
    });
    let snap = m.clone();
    let cow = ns(n, || {
        for &i in &order {
            m.insert(M::key(&keys[i]), VAL);
        }
    });
    drop(snap);
    let iter = ns(n, || {
        black_box(m.count());
    });
    let remove = ns(n, || {
        for &i in &order {
            m.remove(&keys[i]);
        }
    });
    println!(
        "  {name:<26} {insert:>7.0} {get:>7.0} {miss:>7.0} {overwrite:>7.0} {cow:>9.0} {iter:>6.1} {remove:>7.0} {bytes:>8.0}"
    );
}

/// A whole keyspace: `shards` maps, keys allocated one by one between other allocations (as a
/// server's are), accessed in random order across all shards. Reports get and overwrite.
fn run_keyspace<M: Map>(name: &str, keys: &[Vec<u8>], shards: usize) {
    let n = keys.len();
    let order = shuffled(n, 7);
    let state = std::collections::hash_map::RandomState::new();
    let shard_of: Vec<usize> = keys
        .iter()
        .map(|k| {
            use std::hash::BuildHasher;
            (state.hash_one(k) as usize) % shards
        })
        .collect();
    let mut maps: Vec<M> = (0..shards).map(|_| M::new()).collect();
    let mut filler = Vec::with_capacity(n);
    let before = LIVE.load(Relaxed);
    for (i, k) in keys.iter().enumerate() {
        maps[shard_of[i]].insert(M::key(k), VAL);
        // a value-sized allocation between keys, as in a server
        filler.push(Bytes::from(vec![0u8; 64]));
    }
    let bytes = (LIVE.load(Relaxed) - before) as f64 / n as f64 - 64.0 - 32.0;
    let get = ns(n, || {
        for &i in &order {
            black_box(maps[shard_of[i]].get(&keys[i]));
        }
    });
    let overwrite = ns(n, || {
        for &i in &order {
            maps[shard_of[i]].insert(M::key(&keys[i]), VAL);
        }
    });
    black_box(&filler);
    println!("  {name:<26} {get:>7.0} {overwrite:>7.0} {bytes:>8.0}");
}

fn main() {
    for total in [100_000usize, 1_000_000] {
        let keys: Vec<Vec<u8>> = shuffled(total, 3)
            .into_iter()
            .map(|i| format!("key:{i:012}").into_bytes())
            .collect();
        println!("keyspace of {total} keys (key:%012d) in 64 shards: ns/op, heap bytes per key");
        println!("  {:<26} {:>7} {:>7} {:>8}", "", "get", "overwr", "B/key");
        run_keyspace::<imbl::OrdMap<Bytes, Val>>("OrdMap<Bytes> (today)", &keys, 64);
        run_keyspace::<OrdInlineKeyLookup>("OrdMap<Key>, Key lookup", &keys, 64);
        run_keyspace::<imbl::HashMap<Bytes, Val>>("imbl::HashMap (HAMT)", &keys, 64);
        run_keyspace::<hashbrown::HashMap<Bytes, Val>>("hashbrown::HashMap", &keys, 64);
        run_keyspace::<vkv_core::hamt::HamtMap<(Bytes, Val)>>("vkv_core::hamt::HamtMap", &keys, 64);
    }
    if std::env::args().any(|a| a == "--keyspace-only") {
        return;
    }

    // a shard of a 1M-key keyspace with 64 shards ≈ 16k keys; 1.5k: 100k keys;
    // 1M: one big shard
    for n in [1_562usize, 16_384, 1_000_000] {
        let sets: [(&str, KeyGen); 2] = [
            // valkey-benchmark: `key:__rand_int__` with 12 digits
            (
                "key:%012d",
                Box::new(|i| format!("key:{i:012}").into_bytes()),
            ),
            // no shared prefix, 16-40 bytes
            (
                "random 16-40 B",
                Box::new(|i| {
                    let mut x = (i as u64 + 1).wrapping_mul(0x9e37_79b9_7f4a_7c15);
                    let len = 16 + (x % 25) as usize;
                    (0..len)
                        .map(|_| {
                            x ^= x << 13;
                            x ^= x >> 7;
                            x ^= x << 17;
                            b'a' + (x % 26) as u8
                        })
                        .collect()
                }),
            ),
        ];
        for (label, make) in &sets {
            let keys: Vec<Vec<u8>> = shuffled(n, 42).into_iter().map(make).collect();
            let misses: Vec<Vec<u8>> = (n..2 * n).map(make).collect();
            println!("{n} keys, {label}: ns/op, and heap bytes per key (96 B values)");
            println!(
                "  {:<26} {:>7} {:>7} {:>7} {:>7} {:>9} {:>6} {:>7} {:>8}",
                "", "insert", "get", "miss", "overwr", "cow-write", "iter", "remove", "B/key"
            );
            run::<imbl::OrdMap<Bytes, Val>>("OrdMap<Bytes> (today)", &keys, &misses);
            run::<imbl::OrdMap<Key, Val>>("OrdMap<Key>, &[u8] lookup", &keys, &misses);
            run::<OrdInlineKeyLookup>("OrdMap<Key>, Key lookup", &keys, &misses);
            run::<imbl::HashMap<Bytes, Val>>("imbl::HashMap (HAMT)", &keys, &misses);
            run::<hashbrown::HashMap<Bytes, Val>>("hashbrown::HashMap", &keys, &misses);
            run::<BTreeMap<Bytes, Val>>("BTreeMap", &keys, &misses);
            run::<vkv_core::hamt::HamtMap<(Bytes, Val)>>("vkv_core::hamt::HamtMap", &keys, &misses);
        }
    }
}
