//! Fixed layouts with zerocopy. The types must be `Unaligned` (fields of `u8`, byte arrays or
//! zerocopy's byte-order types such as `little_endian::U64`): a value in a block starts right
//! after its key, at any offset.

use std::any::type_name;
use std::marker::PhantomData;

use vkv_core::block::Source;
use zerocopy::{FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned};

use crate::{Codec, Encode, Error};

/// Values of `T` as their bytes: [`crate::Typed::view`] gives `&T` in O(1). The check is the
/// length (and, for a slice type, that it is a whole number of elements); `FromBytes` types
/// accept every bit pattern.
pub struct Zerocopy<T: ?Sized>(PhantomData<fn() -> Box<T>>);

impl<T> Codec for Zerocopy<T>
where
    T: FromBytes + KnownLayout + Immutable + Unaligned + ?Sized,
{
    type View<'a>
        = &'a T
    where
        Self: 'a;

    fn view(bytes: &[u8]) -> Result<&T, Error> {
        T::ref_from_bytes(bytes).map_err(|_| {
            Error::Decode(format!(
                "{} bytes are not a {}",
                bytes.len(),
                type_name::<T>()
            ))
        })
    }

    unsafe fn view_unchecked(bytes: &[u8]) -> &T {
        // the check is a length comparison: cheaper to repeat than to skip unsafely
        T::ref_from_bytes(bytes).unwrap_or_else(|_| unreachable!("checked by view"))
    }
}

impl<T> Encode<T> for Zerocopy<T>
where
    T: FromBytes + IntoBytes + KnownLayout + Immutable + Unaligned + ?Sized,
{
    /// The value's own bytes, borrowed: copied once, into the block.
    fn encode(value: &T) -> Result<Source<'_>, Error> {
        Ok(Source::Borrowed(value.as_bytes()))
    }
}
