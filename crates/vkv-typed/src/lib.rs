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
//! users.set("user:1", &user, SetOpts::new())?;
//! let u = users.get("user:1")?.unwrap();
//! println!("{}", u.view().name);                    // &ArchivedUser, read in place
//! let stats = ks.typed::<vkv_typed::Zerocopy<Stats>>(); // another codec, another access
//! ```
//!
//! Codecs:
//! - [`Rkyv`] (feature `rkyv`): rkyv archives in its unaligned format, checked with bytecheck.
//! - [`Zerocopy`] (feature `zerocopy`): fixed layouts of `Unaligned` types, checked by size.
//!
//! Since the block does not say which codec wrote it, keep every key range on one codec: a key
//! read with the wrong codec fails the check ([`Error::Decode`]), it is never read unchecked.

use std::fmt;
use std::marker::PhantomData;
use std::ops::Deref;

use vkv_core::block::Source;
use vkv_core::{Keyspace, Out, SetOpts, SetReply, Val};

#[cfg(feature = "node")]
mod node;
#[cfg(feature = "rkyv")]
mod rkyv_codec;
#[cfg(feature = "zerocopy")]
mod zerocopy_codec;

#[cfg(feature = "node")]
pub use node::TypedNode;
#[cfg(feature = "rkyv")]
pub use rkyv_codec::Rkyv;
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
    fn encode(input: &I) -> Result<Source<'_>, Error>;
}

/// Binds a value type to its codec, for [`TypedExt::typed_for`].
pub trait Value {
    type Codec: Codec;
}

/// A stored value whose bytes the codec `C` has checked: read it with [`Typed::view`].
pub struct Typed<C> {
    val: Val,
    _codec: PhantomData<fn() -> C>,
}

impl<C: Codec> Typed<C> {
    /// Checks the bytes of `val` with `C`.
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

/// Typed access with codec `C` to a [`Keyspace`].
pub struct TypedKeyspace<'k, C> {
    ks: &'k Keyspace,
    _codec: PhantomData<fn() -> C>,
}

impl<'k, C: Codec> TypedKeyspace<'k, C> {
    pub fn new(ks: &'k Keyspace) -> Self {
        TypedKeyspace {
            ks,
            _codec: PhantomData,
        }
    }

    /// The value of `key`, checked by `C`; `None` if the key is missing. A counter or a value
    /// another codec wrote fails the check.
    pub fn get(&self, key: impl AsRef<[u8]>) -> Result<Option<Typed<C>>, Error> {
        self.ks.get(key).map(Typed::new).transpose()
    }

    /// Writes `input` encoded by `C`, stamped with the local clock. The effects are returned for
    /// the caller to replicate, as [`vkv_core::Writer::set`] returns them.
    pub fn set<I: ?Sized>(
        &self,
        key: impl AsRef<[u8]>,
        input: &I,
        opts: SetOpts,
    ) -> Result<Out<SetReply>, Error>
    where
        C: Encode<I>,
    {
        Ok(self.ks.local().set(key, C::encode(input)?, opts)?)
    }
}

/// Typed handles on a store: `store.typed::<C>()` for an explicit codec, or
/// `store.typed_for::<T>()` for the codec a [`Value`] type names.
pub trait TypedExt {
    type Handle<'a, C: Codec>
    where
        Self: 'a;

    fn typed<C: Codec>(&self) -> Self::Handle<'_, C>;

    fn typed_for<T: Value>(&self) -> Self::Handle<'_, T::Codec> {
        self.typed::<T::Codec>()
    }
}

impl TypedExt for Keyspace {
    type Handle<'a, C: Codec> = TypedKeyspace<'a, C>;

    fn typed<C: Codec>(&self) -> TypedKeyspace<'_, C> {
        TypedKeyspace::new(self)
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
        self.val.deref() == other.val.deref()
    }
}
