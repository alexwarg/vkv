//! [`Opaque`]: values the store does not interpret, e.g. bytes another serializer wrote.

use bytes::Bytes;
use vkv_core::Val;
use vkv_core::block::Source;

use crate::{Codec, Encode, Error};

/// Bytes as they are: every value passes the check, and the view is the stored bytes.
///
/// For tables whose values are encoded elsewhere (bincode, JSON, ...): the table still gives
/// typed keys, the prefix and the scope. Written from `[u8]` (copied), from [`Bytes`] or a
/// [`Val`] (kept without a copy if large enough to be external, see [`Encode`]).
pub struct Opaque;

impl Codec for Opaque {
    type View<'a> = &'a [u8];

    #[inline]
    fn view(bytes: &[u8]) -> Result<&[u8], Error> {
        Ok(bytes)
    }

    #[inline]
    unsafe fn view_unchecked(bytes: &[u8]) -> &[u8] {
        bytes
    }
}

impl Encode<[u8]> for Opaque {
    fn encode(input: &[u8]) -> Result<Source<'_>, Error> {
        Ok(Source::Borrowed(input))
    }
}

impl Encode<Vec<u8>> for Opaque {
    fn encode(input: &Vec<u8>) -> Result<Source<'_>, Error> {
        Ok(Source::Borrowed(input))
    }
}

impl Encode<str> for Opaque {
    fn encode(input: &str) -> Result<Source<'_>, Error> {
        Ok(Source::Borrowed(input.as_bytes()))
    }
}

/// A reference count, not a copy.
impl Encode<Bytes> for Opaque {
    fn encode(input: &Bytes) -> Result<Source<'_>, Error> {
        Ok(Source::Bytes(input.clone()))
    }
}

/// A reference count, not a copy.
impl Encode<Val> for Opaque {
    fn encode(input: &Val) -> Result<Source<'_>, Error> {
        Ok(Source::Val(input.clone()))
    }
}
