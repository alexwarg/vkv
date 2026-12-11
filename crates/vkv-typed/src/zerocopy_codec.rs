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

#[cfg(test)]
mod tests {
    //! The views are references into a block at any offset: these tests read them wherever a
    //! block puts a value, so Miri (`./check.sh --miri`) checks every such read.

    use vkv_core::Val;
    use zerocopy::little_endian::{U32, U64};
    use zerocopy::{FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned};

    use super::Zerocopy;
    use crate::stored::stored;
    use crate::{Encode, Typed};

    #[derive(FromBytes, IntoBytes, KnownLayout, Immutable, Unaligned, Debug, PartialEq)]
    #[repr(C)]
    struct Stats {
        hits: U64,
        misses: U32,
        kind: u8,
    }

    fn stats(i: u64) -> Stats {
        Stats {
            hits: U64::new(0x0102_0304_0506_0708 ^ i),
            misses: U32::new(9),
            kind: 7,
        }
    }

    #[test]
    fn reads_in_place_wherever_the_block_puts_it() {
        let s = stats(0);
        let b = Zerocopy::<Stats>::encode(&s).unwrap().as_slice().to_vec();
        for (at, val) in stored(&b) {
            let t = Typed::<Zerocopy<Stats>>::new(val).unwrap();
            assert_eq!(*t.view(), s, "{at}");
        }
    }

    #[test]
    fn slices_of_any_length_in_place() {
        for n in [0u64, 1, 2, 400] {
            let all: Vec<Stats> = (0..n).map(stats).collect();
            let b = all.as_slice().as_bytes().to_vec();
            for (at, val) in stored(&b) {
                let t = Typed::<Zerocopy<[Stats]>>::new(val).unwrap();
                assert_eq!(t.view(), all.as_slice(), "{n} at {at}");
            }
        }
    }

    #[test]
    fn wrong_lengths_are_refused() {
        let b = stats(0).as_bytes().to_vec();
        for len in (0..b.len()).chain([b.len() + 1, 2 * b.len() - 1]) {
            let mut v = b.clone();
            v.resize(len, 0);
            assert!(
                Typed::<Zerocopy<Stats>>::new(Val::new(v)).is_err(),
                "{len} bytes"
            );
        }
        // a slice type takes whole elements only
        assert!(Typed::<Zerocopy<[Stats]>>::new(Val::new(&b[..b.len() - 1])).is_err());
    }
}
