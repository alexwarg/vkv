//! Key and value in one reference-counted allocation, behind an 8-byte handle.
//!
//! A block is laid out like Valkey's embedded keys: a 16-byte header (reference count, key and
//! value lengths, kind), the key, and the value. [`Kv`] sees the key and the value, [`Val`] only
//! the value; both point at the same block, and cloning either is one atomic increment.
//!
//! - **Inline** blocks hold a copy of the value right after the key: one allocation per key.
//! - **External** blocks hold the caller's buffer instead of a copy (a `Vec<u8>`, `Bytes` or
//!   another block's [`Val`]): owned values of at least [`EXTERNAL_MIN`] bytes are taken as
//!   they are, so large values are never copied. The key is still copied into the block.
//!
//! Smaller values, and borrowed ones, are copied: one allocation and a short copy cost less than
//! a separate allocation for a reference count.

use bytes::Bytes;
use std::alloc::{Layout, alloc, dealloc, handle_alloc_error};
use std::borrow::Borrow;
use std::fmt;
use std::hash::{Hash, Hasher};
use std::mem::{align_of, size_of};
use std::ops::Deref;
use std::ptr::{self, NonNull};
use std::sync::atomic::{AtomicU32, Ordering, fence};

/// Owned values from this size on are kept in the caller's buffer instead of copied.
pub const EXTERNAL_MIN: usize = 4096;

/// Reference counts above this abort the process, as `Arc` does: a count that wrapped around
/// would free a block still in use.
const MAX_REFS: u32 = i32::MAX as u32;

const INLINE: u32 = 0;
const EXTERNAL: u32 = 1;

#[repr(C)]
struct Header {
    refs: AtomicU32,
    key_len: u32,
    value_len: u32,
    kind: u32,
}

const HEADER: usize = size_of::<Header>();
/// Every block is aligned for [`Owned`], which follows the header in external blocks.
const ALIGN: usize = align_of::<Owned>();
const _: () = assert!(HEADER.is_multiple_of(ALIGN) && ALIGN >= align_of::<Header>());

/// The buffer an external block holds.
enum Owned {
    Vec(Vec<u8>),
    Bytes(Bytes),
    Val(Val),
}

impl Owned {
    fn as_slice(&self) -> &[u8] {
        match self {
            Owned::Vec(v) => v,
            Owned::Bytes(b) => b,
            Owned::Val(v) => v,
        }
    }
}

/// Where a block's value comes from; see the module documentation for when it is copied.
pub enum Source<'a> {
    Borrowed(&'a [u8]),
    Vec(Vec<u8>),
    Bytes(Bytes),
    Val(Val),
}

impl Source<'_> {
    /// The bytes, wherever they are.
    pub fn as_slice(&self) -> &[u8] {
        match self {
            Source::Borrowed(s) => s,
            Source::Vec(v) => v,
            Source::Bytes(b) => b,
            Source::Val(v) => v,
        }
    }

    /// The buffer to keep instead of a copy if the value is owned and large; else the source
    /// itself, to copy from.
    fn into_owned(self) -> Result<Owned, Self> {
        if self.as_slice().len() < EXTERNAL_MIN {
            return Err(self);
        }
        match self {
            Source::Borrowed(_) => Err(self),
            Source::Vec(v) => Ok(Owned::Vec(v)),
            Source::Bytes(b) => Ok(Owned::Bytes(b)),
            // share what an external block holds: chains are never longer than one step
            Source::Val(v) => Ok(match v.block.owned() {
                Some(Owned::Val(inner)) => Owned::Val(inner.clone()),
                _ => Owned::Val(v),
            }),
        }
    }
}

impl<'a> From<&'a [u8]> for Source<'a> {
    fn from(s: &'a [u8]) -> Self {
        Source::Borrowed(s)
    }
}

impl<'a, const N: usize> From<&'a [u8; N]> for Source<'a> {
    fn from(s: &'a [u8; N]) -> Self {
        Source::Borrowed(s)
    }
}

impl<'a> From<&'a str> for Source<'a> {
    fn from(s: &'a str) -> Self {
        Source::Borrowed(s.as_bytes())
    }
}

impl<'a> From<&'a Vec<u8>> for Source<'a> {
    fn from(v: &'a Vec<u8>) -> Self {
        Source::Borrowed(v)
    }
}

impl From<Vec<u8>> for Source<'_> {
    fn from(v: Vec<u8>) -> Self {
        Source::Vec(v)
    }
}

impl From<String> for Source<'_> {
    fn from(s: String) -> Self {
        Source::Vec(s.into_bytes())
    }
}

impl From<Bytes> for Source<'_> {
    fn from(b: Bytes) -> Self {
        Source::Bytes(b)
    }
}

impl From<Val> for Source<'_> {
    fn from(v: Val) -> Self {
        Source::Val(v)
    }
}

/// A counted reference to one block.
struct Block(NonNull<Header>);

// SAFETY: a block is immutable once built and its count is atomic; what an external block owns
// (`Vec<u8>`, `Bytes`, `Val`) is Send.
unsafe impl Send for Block {}
// SAFETY: as for Send: shared, a block is only read (and its atomic count changed); what an
// external block owns is Sync.
unsafe impl Sync for Block {}

fn len32(len: usize, what: &str) -> u32 {
    u32::try_from(len).unwrap_or_else(|_| panic!("{what} of {len} bytes: at most 4 GiB - 1"))
}

impl Block {
    fn layout(kind: u32, key_len: usize, value_len: usize) -> Layout {
        let size = match kind {
            INLINE => HEADER + key_len + value_len,
            _ => HEADER + size_of::<Owned>() + key_len,
        };
        Layout::from_size_align(size, ALIGN).expect("block size")
    }

    #[expect(
        clippy::cast_ptr_alignment,
        reason = "blocks are ALIGN-aligned, and HEADER a multiple of it (asserted above)"
    )]
    fn new(key: &[u8], value: Source<'_>) -> Block {
        let key_len = len32(key.len(), "a key");
        let value_len = len32(value.as_slice().len(), "a value");
        let (kind, value) = match value.into_owned() {
            Ok(owned) => (EXTERNAL, Ok(owned)),
            Err(source) => (INLINE, Err(source)),
        };
        let layout = Block::layout(kind, key.len(), value_len as usize);
        // Every byte the handles read is written below, before the block is returned.
        // SAFETY: the layout has a non-zero size (at least the header)
        let p = unsafe { alloc(layout) };
        let Some(block) = NonNull::new(p) else {
            handle_alloc_error(layout)
        };
        // SAFETY: the allocation is ALIGN-aligned, at least the alignment of `Header`, and
        // has room for a header
        unsafe {
            p.cast::<Header>().write(Header {
                refs: AtomicU32::new(1),
                key_len,
                value_len,
                kind,
            });
        }
        match value {
            Ok(owned) => {
                // SAFETY: an external layout is HEADER + size_of::<Owned>() + the key's length
                let owned_at = unsafe { p.add(HEADER) };
                // SAFETY: HEADER is a multiple of ALIGN, the alignment of `Owned`
                unsafe { owned_at.cast::<Owned>().write(owned) };
                // SAFETY: as above, the key follows the `Owned`
                let key_at = unsafe { p.add(HEADER + size_of::<Owned>()) };
                // SAFETY: the new allocation does not overlap `key` and has room for it here
                unsafe { ptr::copy_nonoverlapping(key.as_ptr(), key_at, key.len()) };
            }
            Err(source) => {
                let v = source.as_slice();
                // SAFETY: an inline layout is HEADER + the key's and the value's length
                let key_at = unsafe { p.add(HEADER) };
                // SAFETY: as above, the value follows the key
                let value_at = unsafe { p.add(HEADER + key.len()) };
                // SAFETY: the new allocation does not overlap `key` and has room for it here
                unsafe { ptr::copy_nonoverlapping(key.as_ptr(), key_at, key.len()) };
                // SAFETY: the same for the value
                unsafe { ptr::copy_nonoverlapping(v.as_ptr(), value_at, v.len()) };
            }
        }
        Block(block.cast())
    }

    fn header(&self) -> &Header {
        // SAFETY: the block is alive while this reference to it is
        unsafe { self.0.as_ref() }
    }

    fn base(&self) -> *const u8 {
        self.0.as_ptr().cast::<u8>().cast_const()
    }

    /// What an external block holds.
    fn owned(&self) -> Option<&Owned> {
        (self.header().kind == EXTERNAL).then(|| {
            // SAFETY: HEADER is within the block
            let at = unsafe { self.base().add(HEADER) };
            // SAFETY: an external block has an initialized `Owned` at offset HEADER
            unsafe { &*at.cast() }
        })
    }

    fn key(&self) -> &[u8] {
        let h = self.header();
        let at = match h.kind {
            INLINE => HEADER,
            _ => HEADER + size_of::<Owned>(),
        };
        // SAFETY: `at` is within the block
        let at = unsafe { self.base().add(at) };
        // SAFETY: the key's bytes were written at `at` when the block was built
        unsafe { std::slice::from_raw_parts(at, h.key_len as usize) }
    }

    #[inline]
    fn value(&self) -> &[u8] {
        let h = self.header();
        if h.kind == INLINE {
            // SAFETY: an inline value starts right after the key, within the block
            let at = unsafe { self.base().add(HEADER + h.key_len as usize) };
            // SAFETY: the value's bytes were written at `at` when the block was built
            unsafe { std::slice::from_raw_parts(at, h.value_len as usize) }
        } else {
            self.owned().expect("external").as_slice()
        }
    }

    fn is_external(&self) -> bool {
        self.header().kind == EXTERNAL
    }
}

impl Clone for Block {
    #[inline]
    fn clone(&self) -> Self {
        // Relaxed, as in `Arc`: a new reference is made from an existing one, which keeps the
        // block alive and was published to this thread by whatever handed it over
        if self.header().refs.fetch_add(1, Ordering::Relaxed) > MAX_REFS {
            std::process::abort();
        }
        Block(self.0)
    }
}

impl Drop for Block {
    /// Inlined: mostly only the reference count goes down. Freeing is out of line.
    #[inline]
    fn drop(&mut self) {
        if self.header().refs.fetch_sub(1, Ordering::Release) == 1 {
            self.drop_slow();
        }
    }
}

impl Block {
    /// Frees the block after its last reference was dropped.
    #[cold]
    #[inline(never)]
    #[expect(
        clippy::cast_ptr_alignment,
        reason = "blocks are ALIGN-aligned, and HEADER a multiple of it (asserted above)"
    )]
    fn drop_slow(&mut self) {
        // the last reference: see every other thread's use of the block before freeing it
        fence(Ordering::Acquire);
        let (kind, key_len, value_len) = {
            let h = self.header();
            (h.kind, h.key_len as usize, h.value_len as usize)
        };
        if kind == EXTERNAL {
            // SAFETY: HEADER is within the block
            let at = unsafe { self.base().add(HEADER) };
            // SAFETY: no other reference exists; an external block has an initialized `Owned`
            // at HEADER, aligned (see `Block::new`), dropped once here
            unsafe { ptr::drop_in_place(at.cast::<Owned>().cast_mut()) };
        }
        // SAFETY: no other reference exists; the layout is the one the block was built with
        unsafe {
            dealloc(
                self.0.as_ptr().cast(),
                Block::layout(kind, key_len, value_len),
            );
        }
    }
}

/// A key and its value in one block; see the module documentation. 8 bytes, and `Option<Kv>`
/// too.
#[derive(Clone)]
pub struct Kv {
    block: Block,
}

impl Kv {
    /// A block with a copy of `key` and the value: copied, or the caller's buffer if owned
    /// and at least [`EXTERNAL_MIN`] bytes.
    pub fn new<'a>(key: &[u8], value: impl Into<Source<'a>>) -> Kv {
        Kv {
            block: Block::new(key, value.into()),
        }
    }

    /// A key and a value as one block: theirs if they are on the same one (as handles of one
    /// `Kv` are), else a new one ([`Kv::new`]).
    pub fn join(key: &Key, value: &Val) -> Kv {
        if key.block.0 == value.block.0 {
            Kv {
                block: key.block.clone(),
            }
        } else {
            Kv::new(key, value.clone())
        }
    }

    pub fn key(&self) -> &[u8] {
        self.block.key()
    }

    #[inline]
    pub fn value(&self) -> &[u8] {
        self.block.value()
    }

    /// The key as a handle of its own, on the same block.
    #[inline]
    pub fn to_key(&self) -> Key {
        Key {
            block: self.block.clone(),
        }
    }

    /// The value as a handle of its own, on the same block.
    #[inline]
    pub fn val(&self) -> Val {
        Val {
            block: self.block.clone(),
        }
    }

    /// Whether the value is the caller's buffer rather than a copy.
    pub fn is_external(&self) -> bool {
        self.block.is_external()
    }
}

impl PartialEq for Kv {
    fn eq(&self, other: &Self) -> bool {
        self.key() == other.key() && self.value() == other.value()
    }
}

impl Eq for Kv {}

impl fmt::Debug for Kv {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Kv")
            .field("key", &self.key().escape_ascii().to_string())
            .field("value", &self.value().escape_ascii().to_string())
            .finish()
    }
}

/// A value: a handle on the block that holds it (with its key, if it has one). Dereferences to
/// the value's bytes; 8 bytes, and `Option<Val>` too.
#[derive(Clone)]
pub struct Val {
    block: Block,
}

impl Val {
    /// A value without a key, e.g. a computed result.
    pub fn new<'a>(value: impl Into<Source<'a>>) -> Val {
        Val {
            block: Block::new(&[], value.into()),
        }
    }

    /// Whether the value is the caller's buffer rather than a copy.
    pub fn is_external(&self) -> bool {
        self.block.is_external()
    }
}

/// A key: a handle on the block that holds it (with its value, if it has one). Dereferences
/// to the key's bytes; 8 bytes, and `Option<Key>` too.
#[derive(Clone)]
pub struct Key {
    block: Block,
}

impl Key {
    /// A block with a copy of `key` and no value.
    pub fn new(key: impl AsRef<[u8]>) -> Key {
        Key {
            block: Block::new(key.as_ref(), Source::Borrowed(&[])),
        }
    }

    /// The block the key is on, with the value it holds (empty for [`Key::new`]).
    #[inline]
    pub fn kv(&self) -> Kv {
        Kv {
            block: self.block.clone(),
        }
    }
}

/// The traits of a handle that dereferences to bytes ([`Val`], [`Key`]): compared, ordered and
/// hashed as those bytes, made from byte strings.
macro_rules! byte_handle {
    ($t:ident, $part:ident, $make:expr) => {
        impl $t {
            pub fn as_slice(&self) -> &[u8] {
                self.block.$part()
            }
        }

        impl Deref for $t {
            type Target = [u8];

            #[inline]
            fn deref(&self) -> &[u8] {
                self.block.$part()
            }
        }

        impl AsRef<[u8]> for $t {
            fn as_ref(&self) -> &[u8] {
                self
            }
        }

        impl Borrow<[u8]> for $t {
            fn borrow(&self) -> &[u8] {
                self
            }
        }

        impl PartialEq for $t {
            fn eq(&self, other: &Self) -> bool {
                **self == **other
            }
        }

        impl Eq for $t {}

        impl PartialEq<[u8]> for $t {
            fn eq(&self, other: &[u8]) -> bool {
                **self == *other
            }
        }

        impl PartialEq<&[u8]> for $t {
            fn eq(&self, other: &&[u8]) -> bool {
                **self == **other
            }
        }

        impl<const N: usize> PartialEq<[u8; N]> for $t {
            fn eq(&self, other: &[u8; N]) -> bool {
                **self == other[..]
            }
        }

        impl<const N: usize> PartialEq<&[u8; N]> for $t {
            fn eq(&self, other: &&[u8; N]) -> bool {
                **self == other[..]
            }
        }

        impl PartialEq<str> for $t {
            fn eq(&self, other: &str) -> bool {
                **self == *other.as_bytes()
            }
        }

        impl PartialEq<&str> for $t {
            fn eq(&self, other: &&str) -> bool {
                **self == *other.as_bytes()
            }
        }

        impl PartialEq<Bytes> for $t {
            fn eq(&self, other: &Bytes) -> bool {
                **self == **other
            }
        }

        impl PartialEq<String> for $t {
            fn eq(&self, other: &String) -> bool {
                **self == *other.as_bytes()
            }
        }

        impl PartialEq<Vec<u8>> for $t {
            fn eq(&self, other: &Vec<u8>) -> bool {
                **self == **other
            }
        }

        impl PartialEq<$t> for Bytes {
            fn eq(&self, other: &$t) -> bool {
                **self == **other
            }
        }

        impl PartialEq<$t> for [u8] {
            fn eq(&self, other: &$t) -> bool {
                *self == **other
            }
        }

        impl PartialEq<$t> for &[u8] {
            fn eq(&self, other: &$t) -> bool {
                **self == **other
            }
        }

        impl PartialEq<$t> for &str {
            fn eq(&self, other: &$t) -> bool {
                *self.as_bytes() == **other
            }
        }

        impl PartialOrd for $t {
            fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
                Some(self.cmp(other))
            }
        }

        impl Ord for $t {
            fn cmp(&self, other: &Self) -> std::cmp::Ordering {
                (**self).cmp(&**other)
            }
        }

        impl Hash for $t {
            fn hash<H: Hasher>(&self, state: &mut H) {
                (**self).hash(state)
            }
        }

        impl fmt::Debug for $t {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                write!(f, "b\"{}\"", self.escape_ascii())
            }
        }

        impl From<&[u8]> for $t {
            fn from(v: &[u8]) -> $t {
                $make(v)
            }
        }

        impl<const N: usize> From<&[u8; N]> for $t {
            fn from(v: &[u8; N]) -> $t {
                $make(&v[..])
            }
        }

        impl From<&str> for $t {
            fn from(v: &str) -> $t {
                $make(v.as_bytes())
            }
        }

        impl From<&Vec<u8>> for $t {
            fn from(v: &Vec<u8>) -> $t {
                $make(&v[..])
            }
        }

        impl From<&Bytes> for $t {
            fn from(v: &Bytes) -> $t {
                $make(&v[..])
            }
        }

        /// A `Bytes` over the same block: no copy, one small allocation (`Bytes::from_owner`).
        impl From<$t> for Bytes {
            fn from(v: $t) -> Bytes {
                Bytes::from_owner(v)
            }
        }
    };
}

byte_handle!(Val, value, Val::new);
byte_handle!(Key, key, Key::new);

/// Owned buffers: a large value is kept, not copied ([`Kv::new`]).
macro_rules! val_from_owned {
    ($($t:ty),*) => {$(
        impl From<$t> for Val {
            fn from(v: $t) -> Val {
                Val::new(v)
            }
        }
    )*};
}
val_from_owned!(Vec<u8>, String, Bytes);

/// Owned buffers: copied (a key is always copied into its block).
macro_rules! key_from_owned {
    ($($t:ty),*) => {$(
        impl From<$t> for Key {
            fn from(v: $t) -> Key {
                Key::new(v)
            }
        }
    )*};
}
key_from_owned!(Vec<u8>, String, Bytes);

impl From<Kv> for Key {
    fn from(kv: Kv) -> Key {
        Key { block: kv.block }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;
    use std::sync::Arc;

    #[test]
    fn handles_are_one_pointer() {
        assert_eq!(size_of::<Kv>(), 8);
        assert_eq!(size_of::<Option<Kv>>(), 8);
        assert_eq!(size_of::<Val>(), 8);
        assert_eq!(size_of::<Option<Val>>(), 8);
        assert_eq!(HEADER, 16);
    }

    #[test]
    fn small_values_are_copied_and_large_owned_ones_kept() {
        let small = Kv::new(b"k", b"value".to_vec());
        assert!(!small.is_external());
        assert_eq!((small.key(), small.value()), (&b"k"[..], &b"value"[..]));

        let big = vec![7u8; EXTERNAL_MIN];
        let at = big.as_ptr();
        let kv = Kv::new(b"key", big);
        assert!(kv.is_external());
        assert_eq!(kv.value().as_ptr(), at, "the caller's buffer, not a copy");
        assert_eq!(kv.key(), b"key");

        // borrowed: always copied
        let big = vec![7u8; EXTERNAL_MIN];
        let kv = Kv::new(b"key", &big);
        assert!(!kv.is_external());
        assert_eq!(kv.value(), &big[..]);

        // Bytes: kept without a copy
        let b = Bytes::from(vec![1u8; EXTERNAL_MIN * 2]);
        let at = b.as_ptr();
        assert_eq!(Kv::new(b"k", b).value().as_ptr(), at);
    }

    #[test]
    fn shared_values_do_not_chain() {
        let big = vec![3u8; EXTERNAL_MIN];
        let at = big.as_ptr();
        let a = Kv::new(b"a", big);
        let b = Kv::new(b"b", a.val());
        let c = Kv::new(b"c", b.val());
        assert_eq!((b.value().as_ptr(), c.value().as_ptr()), (at, at));
        // c holds a's value directly, not b's block
        match c.block.owned() {
            Some(Owned::Val(v)) => assert!(!matches!(v.block.owned(), Some(Owned::Val(_)))),
            _ => panic!("external"),
        }
        drop((a, b));
        assert_eq!(c.value(), &vec![3u8; EXTERNAL_MIN][..]);

        // a small shared value is copied
        let small = Kv::new(b"s", b"tiny");
        let copy = Kv::new(b"t", small.val());
        assert!(!copy.is_external());
        assert_ne!(copy.value().as_ptr(), small.value().as_ptr());
    }

    #[test]
    fn val_outlives_its_kv() {
        let kv = Kv::new(b"key", b"value");
        let v = kv.val();
        drop(kv);
        assert_eq!(v, b"value"[..]);
        let bytes = Bytes::from(v.clone());
        drop(v);
        assert_eq!(bytes, &b"value"[..]);
    }

    #[test]
    fn empty_keys_and_values() {
        let kv = Kv::new(b"", b"");
        assert_eq!((kv.key(), kv.value()), (&b""[..], &b""[..]));
        assert!(Val::new(b"").is_empty());
    }

    #[test]
    fn clones_across_threads() {
        let kv = Kv::new(b"key", vec![9u8; EXTERNAL_MIN]);
        let shared = Arc::new(kv.clone());
        let threads: Vec<_> = (0..4)
            .map(|_| {
                let kv = kv.clone();
                let shared = shared.clone();
                std::thread::spawn(move || {
                    for _ in 0..1000 {
                        let v = shared.val();
                        assert_eq!(v.len(), EXTERNAL_MIN);
                        drop(kv.clone());
                    }
                })
            })
            .collect();
        for t in threads {
            t.join().unwrap();
        }
        assert_eq!(kv.block.header().refs.load(Ordering::Relaxed), 2);
    }

    fn source(kind: u8, v: &[u8]) -> Source<'_> {
        match kind % 4 {
            0 => Source::Borrowed(v),
            1 => Source::Vec(v.to_vec()),
            2 => Source::Bytes(Bytes::copy_from_slice(v)),
            _ => Source::Val(Val::new(v.to_vec())),
        }
    }

    proptest! {
        /// Any key and value, from any source, read back as given; clones and drops in any
        /// order leave the others intact.
        #[test]
        fn reads_back_what_was_stored(
            key in proptest::collection::vec(any::<u8>(), 0..64),
            len in prop_oneof![0usize..64, EXTERNAL_MIN - 2..EXTERNAL_MIN + 2, 5000usize..9000],
            byte in any::<u8>(),
            kind in any::<u8>(),
            drops in proptest::collection::vec(any::<bool>(), 0..8),
        ) {
            let value = vec![byte; len];
            let kv = Kv::new(&key, source(kind, &value));
            prop_assert_eq!(kv.key(), &key[..]);
            prop_assert_eq!(kv.value(), &value[..]);
            prop_assert_eq!(kv.is_external(), len >= EXTERNAL_MIN && kind % 4 != 0);
            let mut handles = vec![kv.val()];
            for d in drops {
                if d {
                    handles.pop();
                } else {
                    handles.push(kv.val());
                }
            }
            drop(kv);
            for h in &handles {
                prop_assert_eq!(&h[..], &value[..]);
            }
        }
    }
}
