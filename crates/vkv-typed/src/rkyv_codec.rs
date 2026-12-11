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

#[cfg(test)]
mod tests {
    //! `view_unchecked` reads an archive in place with `access_unchecked`: these tests read
    //! values wherever a block puts them, so Miri (`./check.sh --miri`) checks every such read.

    use rkyv::{Archive, Serialize};
    use vkv_core::Val;
    use vkv_core::block::EXTERNAL_MIN;

    use super::Rkyv;
    use crate::stored::stored;
    use crate::{Encode, Typed};

    #[derive(Archive, Serialize, Debug, Clone, PartialEq)]
    struct User {
        id: u64,
        name: String,
        tags: Vec<String>,
        score: Option<f64>,
        flags: [u8; 3],
    }

    fn user(name_len: usize) -> User {
        User {
            id: 0x0102_0304_0506_0708,
            name: "n".repeat(name_len),
            tags: vec!["a".into(), "longer than inline".into()],
            score: Some(-1.5),
            flags: [1, 2, 3],
        }
    }

    fn bytes(u: &User) -> Vec<u8> {
        Rkyv::<User>::encode(u).unwrap().as_slice().to_vec()
    }

    fn assert_view(t: &Typed<Rkyv<User>>, u: &User, at: &str) {
        let v = t.view();
        assert_eq!(v.id, u.id, "{at}");
        assert_eq!(v.name.as_str(), u.name, "{at}");
        let tags: Vec<&str> = v
            .tags
            .iter()
            .map(rkyv::string::ArchivedString::as_str)
            .collect();
        assert_eq!(tags, u.tags, "{at}");
        assert_eq!(v.score.as_ref().map(|s| s.to_native()), u.score, "{at}");
        assert_eq!(v.flags, u.flags, "{at}");
    }

    #[test]
    fn reads_in_place_wherever_the_block_puts_it() {
        for u in [user(0), user(7), user(EXTERNAL_MIN)] {
            let b = bytes(&u);
            for (at, val) in stored(&b) {
                let t = Typed::<Rkyv<User>>::new(val).unwrap();
                assert_view(&t, &u, &at);
            }
        }
    }

    #[test]
    fn the_view_stays_valid_as_long_as_a_handle_does() {
        let u = user(EXTERNAL_MIN);
        // the external buffer, then the handle it was checked from, dropped
        let (_, val) = stored(&bytes(&u)).pop().unwrap();
        let t = Typed::<Rkyv<User>>::new(val.clone()).unwrap();
        drop(val);
        assert_view(&t, &u, "the other handle dropped");
        // a clone is a handle on the same block: the same bytes, in place
        let c = t.clone();
        assert!(std::ptr::eq(t.view(), c.view()));
        drop(t);
        assert_view(&c, &u, "the clone, the original dropped");
    }

    #[test]
    fn bytes_the_check_refuses_are_never_viewed() {
        let b = bytes(&user(3));
        // every truncation, and every single bit flipped
        for len in 0..b.len() {
            assert!(
                Typed::<Rkyv<User>>::new(Val::new(&b[..len])).is_err(),
                "{len} bytes"
            );
        }
        for i in 0..b.len() * 8 {
            let mut f = b.clone();
            f[i / 8] ^= 1 << (i % 8);
            // a flip may still be a valid archive (a different id, a name byte): then it is read
            match Typed::<Rkyv<User>>::check(Val::new(f.clone())) {
                Ok(t) => {
                    let _ = t.view().name.as_str().len();
                }
                Err(m) => assert_eq!(&*m.val, &f[..], "the bytes are kept"),
            }
        }
    }
}
