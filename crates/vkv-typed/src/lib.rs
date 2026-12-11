//! Typed values on vkv, read in place.
//!
//! The codec is a type parameter, chosen by the caller at compile time; nothing about it is
//! stored in the block. A [`Typed`] value is a [`Val`] (an 8-byte handle on the stored block)
//! whose bytes were checked once by the codec when it was read: [`Typed::view`] then reads the
//! value in place, with no copy, no allocation and no second check. That is sound because the
//! bytes behind a `Val` never change and never move.
//!
//! ```ignore
//! type UserCodec = vkv_typed::Rkyv<User>;           // the application's choice, at compile time
//! let users = ks.typed::<UserCodec>();              // one handle per access path
//! users.with(ks.local()).set("user:1", &user, SetOpts::new())?; // writes name their writer
//! let u = users.get("user:1")?.unwrap();
//! println!("{}", u.view().name);                    // &ArchivedUser, read in place
//! let stats = ks.typed::<vkv_typed::Zerocopy<Stats>>(); // another codec, another access
//! ```
//!
//! Tables bind a key prefix, a key codec and a value codec together ([`Table`], [`NodeTable`]):
//! `ks.table::<Decimal<u64>, Rkyv<User>>(b"user:")`.
//!
//! A [`TableDef`] puts a table's prefix, codecs and scope in one place; counter tables
//! ([`Counters`], [`NodeCounters`]) keep CRDT counters apart from values.
//!
//! Codecs:
//! - [`Rkyv`] (feature `rkyv`): rkyv archives in its unaligned format, checked with bytecheck.
//! - [`Zerocopy`] (feature `zerocopy`): fixed layouts of `Unaligned` types, checked by size.
//! - [`Opaque`]: the bytes as they are, for values another serializer wrote.
//!
//! Since the block does not say which codec wrote it, keep every key range on one codec: a key
//! read with the wrong codec fails the check ([`Error::Decode`]), it is never read unchecked.
//!
//! Operations that change the store and return the old value (`GETDEL`, `SET … GET`, `GETEX`)
//! cannot undo the change when the check fails: they return a [`Mismatch`] that holds the bytes.
//!
//! # Examples
//!
//! Runnable and self-checking, in `crates/vkv-typed/examples`
//! (`cargo run -p vkv-typed --example <name>`):
//!
//! - `typed`: two codecs, a large value read in place, the wrong codec refused, a node
//! - `tables`: node tables, [`TableDef`] and [`register`], [`Opaque`], counter tables, plain
//!   tables without a definition (scope from the node's namespaces)
//! - `writes`: `SET … GET`, `GETSET`, `GETEX`, `GETDEL`, a [`Mismatch`] that keeps the bytes,
//!   owned writes without a copy
//! - `custom_codecs`: your own value codec, a codec wrapping another (a schema version byte),
//!   a composite key codec, [`Value`] and `typed_for`
//! - `replicated_tables`: tables on keyspaces that replicate each other, effects by scope,
//!   counter tables merging

// the public API is documented, `Result`s with their errors (the workspace leaves both off for
// the internal crates)
#![warn(missing_docs, clippy::missing_errors_doc)]

use std::fmt;
use std::marker::PhantomData;

use vkv_core::block::Source;
use vkv_core::{GetEx, Keyspace, Out, SetOpts, SetReply, Val, Writer};

#[cfg(feature = "node")]
mod node;
mod opaque_codec;
#[cfg(feature = "rkyv")]
mod rkyv_codec;
#[cfg(test)]
mod stored;
mod table;
#[cfg(feature = "zerocopy")]
mod zerocopy_codec;

#[cfg(feature = "node")]
pub use node::TypedNode;
pub use opaque_codec::Opaque;
#[cfg(feature = "rkyv")]
pub use rkyv_codec::Rkyv;
pub use table::{
    BeU64, Counter, CounterRow, CounterWriter, Counters, Decimal, DecimalInt, KEY_STACK, KeyBuf,
    KeyCodec, Raw, Row, Table, TableDef, TableWriter, Utf8,
};
#[cfg(feature = "node")]
pub use table::{NodeCounters, NodeTable, register};
#[cfg(feature = "zerocopy")]
pub use zerocopy_codec::Zerocopy;

/// How a value type is read from the bytes of a block. Implemented by zero-sized marker types
/// ([`Rkyv`], [`Zerocopy`]); a codec is never instantiated.
pub trait Codec {
    /// What readers see: a reference into the bytes (`&ArchivedT`, `&T`) or a reader value that
    /// borrows them (for formats like FlatBuffers or Cap'n Proto).
    type View<'a>
    where
        Self: 'a;

    /// Checks `bytes` and returns the view; [`Error::Decode`] if they are not a valid value.
    ///
    /// # Errors
    ///
    /// [`Error::Decode`] if the bytes are not a valid value.
    fn view(bytes: &[u8]) -> Result<Self::View<'_>, Error>;

    /// The view without the check.
    ///
    /// # Safety
    ///
    /// [`Codec::view`] must have accepted these exact bytes.
    unsafe fn view_unchecked(bytes: &[u8]) -> Self::View<'_>;
}

/// How a codec writes a value from an input `I`: a Rust value for rkyv and zerocopy, a builder
/// for formats that have one.
pub trait Encode<I: ?Sized>: Codec {
    /// The bytes to store. An owned buffer of at least `vkv_core::block::EXTERNAL_MIN` bytes is
    /// kept by the block as it is (no copy); smaller or borrowed bytes are copied into it.
    ///
    /// # Errors
    ///
    /// [`Error::Decode`] if the input cannot be encoded.
    fn encode(input: &I) -> Result<Source<'_>, Error>;
}

/// A value a write takes for codec `C`: any `&T` that `C` encodes ([`Encode`]), and for some
/// codecs owned values, whose buffer is handed over instead of copied ([`Opaque`] takes
/// `Vec<u8>`, `Bytes` and `Val`).
pub trait Input<'i, C: Codec> {
    /// The bytes to store for this input.
    ///
    /// # Errors
    ///
    /// [`Error::Decode`] if the input cannot be encoded.
    fn into_source(self) -> Result<Source<'i>, Error>;
}

impl<'i, C: Encode<T>, T: ?Sized> Input<'i, C> for &'i T {
    fn into_source(self) -> Result<Source<'i>, Error> {
        C::encode(self)
    }
}

/// Binds a value type to its codec, for [`TypedExt::typed_for`].
pub trait Value {
    /// The codec its values are stored with.
    type Codec: Codec;
}

/// A stored value whose bytes the codec `C` has checked: read it with [`Typed::view`].
pub struct Typed<C> {
    val: Val,
    _codec: PhantomData<fn() -> C>,
}

impl<C: Codec> Typed<C> {
    /// Checks the bytes of `val` with `C`.
    ///
    /// # Errors
    ///
    /// [`Error::Decode`] if `C` does not accept the bytes.
    pub fn new(val: Val) -> Result<Self, Error> {
        C::view(&val)?;
        Ok(Typed {
            val,
            _codec: PhantomData,
        })
    }

    /// The value, read in place: no copy, no allocation, no second check.
    #[inline]
    pub fn view(&self) -> C::View<'_> {
        // SAFETY: `new` checked these bytes with `C::view`, and the bytes behind a `Val` never
        // change: blocks are immutable, a write makes a new one.
        unsafe { C::view_unchecked(&self.val) }
    }

    /// The untyped handle.
    pub fn val(&self) -> &Val {
        &self.val
    }

    /// The untyped handle.
    pub fn into_val(self) -> Val {
        self.val
    }
}

impl<C> Clone for Typed<C> {
    fn clone(&self) -> Self {
        Typed {
            val: self.val.clone(),
            _codec: PhantomData,
        }
    }
}

impl<C> fmt::Debug for Typed<C> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Typed")
            .field("codec", &std::any::type_name::<C>())
            .field("len", &self.val.len())
            .finish()
    }
}

/// The answer of an operation that has already changed the store (`GETDEL`, `SET … GET`,
/// `GETEX`): the old value checked by `C`, or a [`Mismatch`] that still holds its bytes.
pub type Checked<C> = Result<Typed<C>, Mismatch>;

/// A value the store gave back, after a write had already happened, that the codec did not
/// accept: the bytes are kept, because the key no longer holds them.
#[derive(Clone)]
pub struct Mismatch {
    /// The bytes as they were stored.
    pub val: Val,
    /// Why the codec refused them.
    pub error: String,
}

impl fmt::Debug for Mismatch {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Mismatch")
            .field("len", &self.val.len())
            .field("error", &self.error)
            .finish()
    }
}

impl fmt::Display for Mismatch {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "decode ({} bytes): {}", self.val.len(), self.error)
    }
}

impl std::error::Error for Mismatch {}

impl<C: Codec> Typed<C> {
    /// Checks the bytes of `val` with `C`, keeping them on failure.
    ///
    /// # Errors
    ///
    /// A [`Mismatch`] that keeps the bytes if `C` does not accept them.
    pub fn check(val: Val) -> Checked<C> {
        // the view borrows `val`: keep only the error, then move `val`
        let error = C::view(&val).err().map(|e| match e {
            Error::Decode(s) => s,
            e => e.to_string(),
        });
        match error {
            None => Ok(Typed {
                val,
                _codec: PhantomData,
            }),
            Some(error) => Err(Mismatch { val, error }),
        }
    }
}

/// The reply of a typed `SET`.
#[derive(Debug)]
pub struct TypedSetReply<C> {
    /// `true` if the condition held (the key was written, or deleted by an expiry in the past).
    pub applied: bool,
    /// The previous value, if `GET` was given.
    pub old: Option<Checked<C>>,
}

impl<C: Codec> From<SetReply> for TypedSetReply<C> {
    fn from(r: SetReply) -> Self {
        TypedSetReply {
            applied: r.applied,
            old: r.old.map(Typed::check),
        }
    }
}

/// Typed reads with codec `C` from a [`Keyspace`]. They are local and synchronous.
///
/// Writes take an explicit [`Writer`] ([`TypedKeyspace::with`]), so that where they go is visible:
/// the keyspace of a `vkv::Node` is written through the node, since a write to the keyspace
/// bypasses Raft and multi-master.
pub struct TypedKeyspace<'k, C> {
    ks: &'k Keyspace,
    _codec: PhantomData<fn() -> C>,
}

impl<'k, C: Codec> TypedKeyspace<'k, C> {
    /// Typed access to `ks` (what `ks.typed::<C>()` gives).
    pub fn new(ks: &'k Keyspace) -> Self {
        TypedKeyspace {
            ks,
            _codec: PhantomData,
        }
    }

    /// The value of `key`, checked by `C`; `None` if the key is missing. A counter or a value
    /// another codec wrote fails the check.
    ///
    /// # Errors
    ///
    /// [`Error::Decode`] if `C` does not accept the stored bytes (e.g. a counter, or a value
    /// another codec wrote).
    pub fn get(&self, key: impl AsRef<[u8]>) -> Result<Option<Typed<C>>, Error> {
        self.ks.get(key).map(Typed::new).transpose()
    }

    /// Typed writes through `writer`: `ks.local()` for the local clock, `ks.at(stamp, now)`
    /// to apply a replicated write.
    pub fn with<'w>(&self, writer: Writer<'w>) -> TypedWriter<'w, C> {
        TypedWriter::new(writer)
    }
}

/// Typed writes with codec `C` through a [`Writer`]. Like the writer's own methods, each returns
/// the effects for the caller to replicate.
pub struct TypedWriter<'w, C> {
    w: Writer<'w>,
    _codec: PhantomData<fn() -> C>,
}

impl<'w, C: Codec> TypedWriter<'w, C> {
    /// Typed writes through `w`.
    pub fn new(w: Writer<'w>) -> Self {
        TypedWriter {
            w,
            _codec: PhantomData,
        }
    }

    /// The untyped writer, e.g. for `del`.
    pub fn writer(&self) -> &Writer<'w> {
        &self.w
    }

    /// `SET`: writes `input` encoded by `C`. With `GET`, the old value is checked by `C`.
    ///
    /// # Errors
    ///
    /// [`Error::Decode`] if `input` cannot be encoded; [`Error::Store`] if the keyspace refuses the
    /// write (e.g. invalid options, `max_memory` reached with `NoEviction`, or the key exists in
    /// another scope). With `GET`, an old value `C` does not accept is a [`crate::Mismatch`], not
    /// an error.
    pub fn set<'i>(
        &self,
        key: impl AsRef<[u8]>,
        input: impl Input<'i, C>,
        opts: SetOpts,
    ) -> Result<Out<TypedSetReply<C>>, Error> {
        let out = self.w.set(key, input.into_source()?, opts)?;
        Ok(out_map(out, TypedSetReply::from))
    }

    /// `GETSET`: writes `input` without a TTL and returns the old value.
    ///
    /// # Errors
    ///
    /// [`Error::Decode`] if `input` cannot be encoded; [`Error::Store`] if the keyspace refuses the
    /// write (e.g. invalid options, `max_memory` reached with `NoEviction`, or the key exists in
    /// another scope).
    ///
    /// An old value `C` does not accept is a [`crate::Mismatch`], not an error.
    pub fn get_set<'i>(
        &self,
        key: impl AsRef<[u8]>,
        input: impl Input<'i, C>,
    ) -> Result<Out<Option<Checked<C>>>, Error> {
        Ok(out_map(self.set(key, input, SetOpts::new().get())?, |r| {
            r.old
        }))
    }

    /// `GETDEL`: deletes `key` and returns its value. The key is gone even if the check fails.
    pub fn get_del(&self, key: impl AsRef<[u8]>) -> Out<Option<Checked<C>>> {
        out_map(self.w.get_del(key), |v| v.map(Typed::check))
    }

    /// `GETEX`: returns the value of `key` and changes its expiry as `opt` says.
    ///
    /// # Errors
    ///
    /// [`Error::Store`] for an invalid expiry.
    pub fn get_ex(
        &self,
        key: impl AsRef<[u8]>,
        opt: GetEx,
    ) -> Result<Out<Option<Checked<C>>>, Error> {
        Ok(out_map(self.w.get_ex(key, opt)?, |v| v.map(Typed::check)))
    }
}

pub(crate) fn out_map<T, U>(out: Out<T>, f: impl FnOnce(T) -> U) -> Out<U> {
    Out {
        reply: f(out.reply),
        effects: out.effects,
    }
}

/// Typed handles on a store: `store.typed::<C>()` for an explicit codec, or
/// `store.typed_for::<T>()` for the codec a [`Value`] type names.
pub trait TypedExt {
    /// Typed access with a codec: [`TypedKeyspace`] on a keyspace, `TypedNode` on a node.
    type Handle<'a, C: Codec>
    where
        Self: 'a;

    /// A table: [`Table`] on a keyspace, `NodeTable` on a node.
    type Table<'a, K: KeyCodec, C: Codec>
    where
        Self: 'a;

    /// A counter table: [`Counters`] on a keyspace, `NodeCounters` on a node.
    type Counters<'a, K: KeyCodec>
    where
        Self: 'a;

    /// Typed access with codec `C`.
    fn typed<C: Codec>(&self) -> Self::Handle<'_, C>;

    /// A table: the keys under `prefix`, with keys of `K` and values of `C`.
    fn table<'a, K: KeyCodec, C: Codec>(&'a self, prefix: &'a [u8]) -> Self::Table<'a, K, C>;

    /// The table of a [`TableDef`], in its scope.
    fn table_of<T: TableDef>(&self) -> Self::Table<'_, T::Key, T::Value>
    where
        T::Value: Codec;

    /// A counter table: the counters under `prefix`, with keys of `K`.
    fn counters<'a, K: KeyCodec>(&'a self, prefix: &'a [u8]) -> Self::Counters<'a, K>;

    /// The counter table of a [`TableDef`], in its scope.
    fn counters_of<T: TableDef<Value = Counter>>(&self) -> Self::Counters<'_, T::Key>;

    /// Typed access with the codec a [`Value`] type names.
    fn typed_for<T: Value>(&self) -> Self::Handle<'_, T::Codec> {
        self.typed::<T::Codec>()
    }
}

impl TypedExt for Keyspace {
    type Handle<'a, C: Codec> = TypedKeyspace<'a, C>;
    type Table<'a, K: KeyCodec, C: Codec> = Table<'a, K, C>;
    type Counters<'a, K: KeyCodec> = Counters<'a, K>;

    fn typed<C: Codec>(&self) -> TypedKeyspace<'_, C> {
        TypedKeyspace::new(self)
    }

    fn table<'a, K: KeyCodec, C: Codec>(&'a self, prefix: &'a [u8]) -> Table<'a, K, C> {
        Table::new(self, prefix)
    }

    fn table_of<T: TableDef>(&self) -> Table<'_, T::Key, T::Value>
    where
        T::Value: Codec,
    {
        Table::of::<T>(self)
    }

    fn counters<'a, K: KeyCodec>(&'a self, prefix: &'a [u8]) -> Counters<'a, K> {
        Counters::new(self, prefix)
    }

    fn counters_of<T: TableDef<Value = Counter>>(&self) -> Counters<'_, T::Key> {
        Counters::of::<T>(self)
    }
}

/// Errors of typed access.
#[derive(Debug)]
pub enum Error {
    /// The bytes are not a valid value for the codec (or the input could not be encoded).
    Decode(String),
    /// From the keyspace.
    Store(vkv_core::Error),
    /// From the node.
    #[cfg(feature = "node")]
    Node(vkv::Error),
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::Decode(e) => write!(f, "decode: {e}"),
            Error::Store(e) => write!(f, "{e}"),
            #[cfg(feature = "node")]
            Error::Node(e) => write!(f, "{e}"),
        }
    }
}

impl std::error::Error for Error {}

impl From<vkv_core::Error> for Error {
    fn from(e: vkv_core::Error) -> Self {
        Error::Store(e)
    }
}

#[cfg(feature = "node")]
impl From<vkv::Error> for Error {
    fn from(e: vkv::Error) -> Self {
        Error::Node(e)
    }
}

/// `Typed<C>` is the bytes plus a type: comparing two of them compares the bytes.
impl<C> PartialEq for Typed<C> {
    fn eq(&self, other: &Self) -> bool {
        *self.val == *other.val
    }
}
