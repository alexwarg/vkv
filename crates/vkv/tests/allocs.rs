//! Allocations per operation on the in-process paths, counted by a global allocator (per thread:
//! the runtime is single-threaded, so the operation runs on the test's thread).

#![expect(
    clippy::large_futures,
    reason = "awaits node startup: a large future, once"
)]

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use vkv::{Node, SetOpts};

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

fn count() -> usize {
    ALLOCS.with(Cell::get)
}

/// The fewest allocations `f` made in `runs` runs (a run may grow a map node or a pool once).
async fn min_allocs<F: AsyncFnMut(usize)>(runs: usize, mut f: F) -> usize {
    let mut min = usize::MAX;
    for i in 0..runs {
        let before = count();
        f(i).await;
        min = min.min(count() - before);
    }
    min
}

#[tokio::test(flavor = "current_thread")]
async fn in_process_operations_allocate_little() {
    let node = Node::builder()
        .node_id("n1")
        .cluster_id("eu")
        .start()
        .await
        .unwrap();
    let value = [b'x'; 64];
    let key = |i: usize| format!("key:{i:012}");
    let keys: Vec<String> = (0..1000).map(key).collect();
    for k in &keys {
        node.set(k, &value[..], SetOpts::new()).await.unwrap();
    }

    // overwrite: the block of key and value, nothing else
    let set = min_allocs(200, async |i| {
        node.set(&keys[i], &value[..], SetOpts::new())
            .await
            .unwrap();
    })
    .await;
    // a hit: a handle on the stored block
    let get = min_allocs(200, async |i| {
        assert!(node.get(keys[i].as_bytes()).await.unwrap().is_some());
    })
    .await;
    let miss = min_allocs(200, async |_| {
        assert!(node.get(b"missing").await.unwrap().is_none());
    })
    .await;
    // the keyspace directly
    let ks = node.keyspace();
    let ks_set = min_allocs(200, async |i| {
        ks.local()
            .set(&keys[i], &value[..], SetOpts::new())
            .unwrap();
    })
    .await;
    let ks_get = min_allocs(200, async |i| {
        assert!(ks.get(keys[i].as_bytes()).is_some());
    })
    .await;
    // writes that stay local take the key borrowed: an `Op` is built only for Raft
    let expire = min_allocs(200, async |i| {
        let time = vkv::ExpireTime::Ex(3600);
        let cond = vkv::ExpireCond::default();
        assert!(node.expire(&keys[i], time, cond).await.unwrap());
    })
    .await;
    let persist = min_allocs(200, async |i| {
        assert!(node.persist(&keys[i]).await.unwrap());
    })
    .await;
    // a counter's first increment allocates it; later ones change it in place
    node.incr("counter").await.unwrap();
    let incr = min_allocs(200, async |_| {
        node.incr("counter").await.unwrap();
    })
    .await;
    // a counter read: its value, not formatted as a string
    let get_int = min_allocs(200, async |_| {
        assert!(node.get_int("counter").await.unwrap().is_some());
    })
    .await;
    // a delete without deletion markers (standalone): the effect holds the removed block
    let get_del = min_allocs(200, async |i| {
        assert!(node.get_del(&keys[i]).await.unwrap().is_some());
    })
    .await;
    let ks_get_del = min_allocs(200, async |i| {
        assert!(ks.local().get_del(&keys[200 + i]).reply.is_some());
    })
    .await;
    eprintln!(
        "allocations: node set {set} get {get} miss {miss} get_del {get_del} expire {expire} \
         persist {persist} incr {incr} get_int {get_int}, \
         keyspace set {ks_set} get {ks_get} get_del {ks_get_del}"
    );
    assert_eq!((get, miss, ks_get), (0, 0, 0), "reads");
    assert_eq!((set, ks_set), (1, 1), "writes: the block only");
    assert_eq!((get_del, ks_get_del), (0, 0), "a delete");
    assert_eq!(
        (expire, persist, incr),
        (0, 0, 0),
        "expiry and counter changes"
    );
}
