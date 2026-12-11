//! [`Opaque`]: values the store does not interpret, e.g. bytes another serializer wrote.

use bytes::Bytes;
use vkv_core::Val;
use vkv_core::block::Source;

use crate::{Codec, Encode, Error, Input};

/// Bytes as they are: every value passes the check, and the view is the stored bytes.
///
/// For tables whose values are encoded elsewhere (bincode, JSON, ...): the table still gives
/// typed keys, the prefix and the scope.
///
/// Written from `&[u8]`, `&str` or `&Vec<u8>` (copied into the block), or handed over: a
/// `Vec<u8>`, [`Bytes`] or [`Val`] by value is kept as the block's buffer without a copy once it
/// is large enough to be external (`vkv_core::block::EXTERNAL_MIN`); `&Bytes` and `&Val` cost a
/// reference count.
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

/// Handed over: the block keeps the buffer if it is external, no copy.
impl<'i> Input<'i, Opaque> for Vec<u8> {
    fn into_source(self) -> Result<Source<'i>, Error> {
        Ok(Source::Vec(self))
    }
}

/// Handed over, without a reference count.
impl<'i> Input<'i, Opaque> for Bytes {
    fn into_source(self) -> Result<Source<'i>, Error> {
        Ok(Source::Bytes(self))
    }
}

/// Handed over, without a reference count.
impl<'i> Input<'i, Opaque> for Val {
    fn into_source(self) -> Result<Source<'i>, Error> {
        Ok(Source::Val(self))
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use vkv_core::Val;
    use vkv_core::block::EXTERNAL_MIN;

    use super::Opaque;
    use crate::stored::stored;
    use crate::{Input, Typed};

    #[test]
    fn the_view_is_the_stored_bytes() {
        let b: Vec<u8> = (0..=255).collect();
        for (at, val) in stored(&b) {
            let t = Typed::<Opaque>::new(val.clone()).unwrap();
            assert_eq!(t.view(), &b[..], "{at}");
            assert_eq!(t.view().as_ptr(), val.as_ptr(), "{at}: in place");
        }
    }

    #[test]
    fn a_handed_over_buffer_is_read_without_a_copy() {
        let v = vec![5u8; EXTERNAL_MIN];
        let p = v.as_ptr();
        let t = Typed::<Opaque>::new(Val::new(Input::<Opaque>::into_source(v).unwrap())).unwrap();
        assert_eq!(t.view().as_ptr(), p);

        let b = Bytes::from(vec![6u8; EXTERNAL_MIN + 1]).slice(1..);
        let p = b.as_ptr();
        let t = Typed::<Opaque>::new(Val::new(Input::<Opaque>::into_source(b).unwrap())).unwrap();
        assert_eq!(t.view().as_ptr(), p);
        let c = t.clone();
        drop(t);
        assert_eq!(c.view(), &[6u8; EXTERNAL_MIN][..]);
    }
}
