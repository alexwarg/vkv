//! rkyv archives, in rkyv's unaligned format: a value in a block starts right after its key,
//! at any offset, so the archived types must not need alignment.

use std::marker::PhantomData;

use rkyv::api::high::{HighSerializer, HighValidator};
use rkyv::bytecheck::CheckBytes;
use rkyv::rancor;
use rkyv::ser::allocator::ArenaHandle;
use rkyv::{Archive, Portable, Serialize};
use vkv_core::block::Source;

use crate::{Codec, Encode, Error};

/// Values of `T` as rkyv archives: [`crate::Typed::view`] gives `&T::Archived` (e.g.
/// `&ArchivedUser`), read in place. Checked with bytecheck when read.
///
/// No schema evolution: changing `T`'s fields changes the format, so old values fail the check.
pub struct Rkyv<T>(PhantomData<fn() -> T>);

impl<T> Codec for Rkyv<T>
where
    T: Archive,
    T::Archived: Portable + for<'a> CheckBytes<HighValidator<'a, rancor::Error>>,
{
    type View<'a>
        = &'a T::Archived
    where
        Self: 'a;

    fn view(bytes: &[u8]) -> Result<&T::Archived, Error> {
        rkyv::access::<T::Archived, rancor::Error>(bytes).map_err(|e| Error::Decode(e.to_string()))
    }

    unsafe fn view_unchecked(bytes: &[u8]) -> &T::Archived {
        // SAFETY: the caller guarantees `view` accepted these bytes
        unsafe { rkyv::access_unchecked::<T::Archived>(bytes) }
    }
}

impl<T> Encode<T> for Rkyv<T>
where
    T: Archive + for<'a> Serialize<HighSerializer<Vec<u8>, ArenaHandle<'a>, rancor::Error>>,
    T::Archived: Portable + for<'a> CheckBytes<HighValidator<'a, rancor::Error>>,
{
    /// One serialization pass into a `Vec`, which the block keeps without a copy from
    /// `EXTERNAL_MIN` bytes on.
    fn encode(value: &T) -> Result<Source<'_>, Error> {
        rkyv::api::high::to_bytes_in::<_, rancor::Error>(value, Vec::new())
            .map(Source::Vec)
            .map_err(|e| Error::Decode(e.to_string()))
    }
}
