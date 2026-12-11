//! Allocations per operation on `Kv` and `Val`, counted by a global allocator (per thread, so
//! the test harness's own threads do not count).

use bytes::Bytes;
use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use vkv_core::block::{EXTERNAL_MIN, Kv, Val};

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
}

#[global_allocator]
static GLOBAL: Counting = Counting;

/// Allocations made by `f` on this thread.
fn allocs<T>(f: impl FnOnce() -> T) -> (usize, T) {
    let before = ALLOCS.with(Cell::get);
    let out = f();
    (ALLOCS.with(Cell::get) - before, out)
}

#[test]
fn one_allocation_per_block_and_none_per_handle() {
    let (n, kv) = allocs(|| Kv::new(b"key:000000012345", &[b'x'; 64][..]));
    assert_eq!(n, 1, "a small value: key and value in one allocation");
    assert_eq!(allocs(|| kv.clone()).0, 0);
    let (n, v) = allocs(|| kv.val());
    assert_eq!(n, 0, "the value is a handle on the same block");
    assert_eq!(allocs(|| v.clone()).0, 0);
    assert_eq!(allocs(|| drop(kv)).0, 0);
    assert_eq!(&v[..], &[b'x'; 64][..]);

    // a large owned value: the block, no copy
    let big = vec![1u8; EXTERNAL_MIN * 4];
    let (n, kv) = allocs(|| Kv::new(b"big", big));
    assert_eq!(n, 1);
    assert!(kv.is_external());
    let big = Bytes::from(vec![1u8; EXTERNAL_MIN * 4]);
    assert_eq!(allocs(|| Kv::new(b"big", big)).0, 1);
    // another key for the same large value: shares it
    let (n, other) = allocs(|| Kv::new(b"other", kv.val()));
    assert_eq!(n, 1);
    assert_eq!(other.value().as_ptr(), kv.value().as_ptr());

    // to Bytes: one small allocation, no copy
    let v: Val = kv.val();
    let (n, b) = allocs(|| Bytes::from(v));
    assert_eq!(n, 1);
    assert_eq!(b.as_ptr(), kv.value().as_ptr());
}
