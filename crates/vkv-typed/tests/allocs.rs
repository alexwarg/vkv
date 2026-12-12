//! Allocations of typed access on the in-process path, counted per thread by a global allocator.

#![expect(clippy::cast_possible_truncation, reason = "small test values")]

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::sync::Arc;

use rkyv::{Archive, Serialize};
use vkv_core::{Config, Keyspace, SetOpts, SystemClock};
use vkv_typed::{Decimal, Rkyv, TypedExt, Utf8, Zerocopy};
use zerocopy::little_endian::U64;
use zerocopy::{FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned};

thread_local! {
    static ALLOCS: Cell<usize> = const { Cell::new(0) };
}

struct Counting;

// SAFETY: every call goes to the system allocator with the caller's arguments; counting
// touches no allocation.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, l: Layout) -> *mut u8 {
        let _ = ALLOCS.try_with(|a| a.set(a.get() + 1));
        // SAFETY: the caller's contract for `alloc`, passed on
        unsafe { System.alloc(l) }
    }
    unsafe fn dealloc(&self, p: *mut u8, l: Layout) {
        // SAFETY: the caller's contract for `dealloc`, passed on
        unsafe { System.dealloc(p, l) }
    }
    unsafe fn realloc(&self, p: *mut u8, l: Layout, new: usize) -> *mut u8 {
        let _ = ALLOCS.try_with(|a| a.set(a.get() + 1));
        // SAFETY: the caller's contract for `realloc`, passed on
        unsafe { System.realloc(p, l, new) }
    }
}

#[global_allocator]
static GLOBAL: Counting = Counting;

/// The fewest allocations `f` made in `runs` runs (a run may grow a map node once).
fn min_allocs(runs: usize, mut f: impl FnMut(usize)) -> usize {
    let mut min = usize::MAX;
    for i in 0..runs {
        let before = ALLOCS.with(Cell::get);
        f(i);
        min = min.min(ALLOCS.with(Cell::get) - before);
    }
    min
}

#[derive(Archive, Serialize)]
struct User {
    id: u64,
    name: String,
    tags: Vec<String>,
}

#[derive(FromBytes, IntoBytes, KnownLayout, Immutable, Unaligned)]
#[repr(C)]
struct Stats {
    hits: U64,
    misses: U64,
}

#[test]
fn typed_reads_allocate_nothing() {
    let ks = Keyspace::new(Config::default(), Arc::new(SystemClock));
    let users = ks.typed::<Rkyv<User>>();
    let stats = ks.typed::<Zerocopy<Stats>>();
    let key = |p: &str, i: usize| format!("{p}:{i:06}");
    let ukeys: Vec<String> = (0..100).map(|i| key("u", i)).collect();
    let skeys: Vec<String> = (0..100).map(|i| key("s", i)).collect();
    for (i, k) in ukeys.iter().enumerate() {
        let u = User {
            id: i as u64,
            name: format!("user {i}"),
            tags: vec!["a".into(), "b".into()],
        };
        users.with(ks.local()).set(k, &u, SetOpts::new()).unwrap();
    }
    for k in &skeys {
        let s = Stats {
            hits: 1.into(),
            misses: 2.into(),
        };
        stats.with(ks.local()).set(k, &s, SetOpts::new()).unwrap();
    }

    let raw = min_allocs(100, |i| {
        let v = ks.get(&ukeys[i]).unwrap();
        std::hint::black_box(v.len());
    });
    let rkyv_get = min_allocs(100, |i| {
        let t = users.get(&ukeys[i]).unwrap().unwrap();
        let v = t.view();
        std::hint::black_box((v.id, v.name.len(), v.tags.len()));
    });
    let zc_get = min_allocs(100, |i| {
        let t = stats.get(&skeys[i]).unwrap().unwrap();
        std::hint::black_box(t.view().hits.get());
    });
    eprintln!("get: raw {raw}, rkyv get+check+view {rkyv_get}, zerocopy get+check+view {zc_get}");
    assert_eq!(raw, 0);
    assert_eq!(rkyv_get, 0, "rkyv: the check and the view allocate nothing");
    assert_eq!(
        zc_get, 0,
        "zerocopy: the check and the view allocate nothing"
    );
}

#[test]
fn typed_writes_allocate_the_block_and_the_encoding() {
    let ks = Keyspace::new(Config::default(), Arc::new(SystemClock));
    let users = ks.typed::<Rkyv<User>>();
    let stats = ks.typed::<Zerocopy<Stats>>();
    let keys: Vec<String> = (0..100).map(|i| format!("k:{i:06}")).collect();
    let u = User {
        id: 1,
        name: "ada".into(),
        tags: vec!["a".into()],
    };
    let s = Stats {
        hits: 1.into(),
        misses: 2.into(),
    };
    // every run below overwrites a key: inserting would also grow the map
    for k in &keys {
        ks.local().set(k, &b"x"[..], SetOpts::new()).unwrap();
    }
    let raw = min_allocs(100, |i| {
        ks.local().set(&keys[i], &b"x"[..], SetOpts::new()).unwrap();
    });
    let zc_set = min_allocs(100, |i| {
        stats
            .with(ks.local())
            .set(&keys[i], &s, SetOpts::new())
            .unwrap();
    });
    let rkyv_set = min_allocs(100, |i| {
        users
            .with(ks.local())
            .set(&keys[i], &u, SetOpts::new())
            .unwrap();
    });
    eprintln!("set: raw {raw}, zerocopy {zc_set}, rkyv {rkyv_set}");
    assert_eq!(raw, 1, "an overwrite allocates the block");
    assert_eq!(
        zc_set, raw,
        "zerocopy: the value's bytes go straight into the block"
    );
    assert!(
        rkyv_set > raw,
        "rkyv: plus the encoding buffer (and its growth)"
    );
}

/// A table builds its keys on the stack: a typed get with a decimal or text key allocates as
/// little as a raw get with a ready key, unlike `format!`.
#[test]
fn table_gets_allocate_nothing_for_the_key() {
    let ks = Keyspace::new(Config::default(), Arc::new(SystemClock));
    let by_id = ks.table::<Decimal<u64>, Zerocopy<Stats>>(b"sv:");
    let by_name = ks.table::<Utf8, Zerocopy<Stats>>(b"nv:");
    let names: Vec<String> = (0..100).map(|i| format!("session-{i:032}")).collect();
    let s = Stats {
        hits: 1.into(),
        misses: 2.into(),
    };
    for i in 0..100u64 {
        by_id.with(ks.local()).set(&i, &s, SetOpts::new()).unwrap();
        by_name
            .with(ks.local())
            .set(&names[i as usize], &s, SetOpts::new())
            .unwrap();
    }
    let formatted = min_allocs(100, |i| {
        let v = ks.get(format!("sv:{i}")).unwrap();
        std::hint::black_box(v.len());
    });
    let id_get = min_allocs(100, |i| {
        let t = by_id.get(&(i as u64)).unwrap().unwrap();
        std::hint::black_box(t.view().hits.get());
    });
    let name_get = min_allocs(100, |i| {
        let t = by_name.get(&names[i]).unwrap().unwrap();
        std::hint::black_box(t.view().hits.get());
    });
    eprintln!("get: format! key {formatted}, table decimal {id_get}, table utf8 {name_get}");
    assert_eq!(formatted, 1, "format! allocates the key");
    assert_eq!(id_get, 0);
    assert_eq!(name_get, 0);
}
