//! Your own codecs: `cargo run -p vkv-typed --example custom_codecs`
//!
//! A codec is a zero-sized type that says how to check and view stored bytes (`Codec`) and how
//! to encode inputs (`Encode`). A key codec says how a table writes its keys (`KeyCodec`). All
//! are chosen at compile time; nothing about them is stored.
//!
//! - `Text`: UTF-8 values viewed as `&str`, in place
//! - `Versioned<C, V>`: a one-byte schema version in front of any codec's bytes, so a reader
//!   of version 2 refuses version 1 values instead of misreading them
//! - `TenantUser`: a composite key `(tenant, user)` written as readable `t7/u42`
//! - `Value`: binding a type to its codec, for `typed_for::<T>()`

use std::marker::PhantomData;
use std::sync::Arc;

use rkyv::{Archive, Serialize};
use vkv_core::block::Source;
use vkv_core::{Config, Keyspace, SetOpts, SystemClock};
use vkv_typed::{Codec, Decimal, Encode, Error, KeyBuf, KeyCodec, Rkyv, TypedExt, Value};

// --- a value codec: UTF-8 text, viewed in place ------------------------------------------------

struct Text;

impl Codec for Text {
    type View<'a> = &'a str;

    fn view(bytes: &[u8]) -> Result<&str, Error> {
        std::str::from_utf8(bytes).map_err(|e| Error::Decode(e.to_string()))
    }

    unsafe fn view_unchecked(bytes: &[u8]) -> &str {
        // SAFETY: the caller guarantees `view` accepted these bytes, so they are UTF-8
        unsafe { std::str::from_utf8_unchecked(bytes) }
    }
}

impl Encode<str> for Text {
    fn encode(input: &str) -> Result<Source<'_>, Error> {
        Ok(Source::Borrowed(input.as_bytes()))
    }
}

// --- a wrapping codec: a schema version byte in front --------------------------------------------

struct Versioned<C, const V: u8>(PhantomData<C>);

impl<C: Codec, const V: u8> Codec for Versioned<C, V> {
    type View<'a>
        = C::View<'a>
    where
        Self: 'a;

    fn view(bytes: &[u8]) -> Result<C::View<'_>, Error> {
        match bytes.split_first() {
            Some((&v, rest)) if v == V => C::view(rest),
            Some((&v, _)) => Err(Error::Decode(format!("schema version {v}, expected {V}"))),
            None => Err(Error::Decode("empty".into())),
        }
    }

    unsafe fn view_unchecked(bytes: &[u8]) -> C::View<'_> {
        // SAFETY: `view` accepted `bytes`, so `C::view` accepted `bytes[1..]`
        unsafe { C::view_unchecked(&bytes[1..]) }
    }
}

impl<C: Encode<I>, I: ?Sized, const V: u8> Encode<I> for Versioned<C, V> {
    fn encode(input: &I) -> Result<Source<'_>, Error> {
        let inner = C::encode(input)?;
        let mut out = Vec::with_capacity(1 + inner.as_slice().len());
        out.push(V);
        out.extend_from_slice(inner.as_slice());
        Ok(Source::Vec(out)) // owned: kept without a copy if large
    }
}

// --- a key codec: `(tenant, user)` as `t7/u42` ---------------------------------------------------

struct TenantUser;

impl KeyCodec for TenantUser {
    type Key = (u32, u64);
    type Owned = (u32, u64);

    fn encode(&(tenant, user): &(u32, u64), out: &mut KeyBuf) {
        // reuse the canonical decimal codec: one key, one spelling
        out.push(b"t");
        Decimal::<u32>::encode(&tenant, out);
        out.push(b"/u");
        Decimal::<u64>::encode(&user, out);
    }

    fn decode(bytes: &[u8]) -> Result<(u32, u64), Error> {
        let bad = || Error::Decode(format!("not t<tenant>/u<user>: {bytes:?}"));
        let rest = bytes.strip_prefix(b"t").ok_or_else(bad)?;
        let at = rest.iter().position(|&b| b == b'/').ok_or_else(bad)?;
        let user = rest[at..].strip_prefix(b"/u").ok_or_else(bad)?;
        Ok((
            Decimal::<u32>::decode(&rest[..at])?,
            Decimal::<u64>::decode(user)?,
        ))
    }
}

// --- a type bound to its codec ---------------------------------------------------------------

#[derive(Archive, Serialize)]
struct Profile {
    name: String,
    email: String,
}

/// Profiles are stored as version 2 of their schema.
type ProfileV2 = Versioned<Rkyv<Profile>, 2>;

impl Value for Profile {
    type Codec = ProfileV2;
}

fn main() -> Result<(), Error> {
    let ks = Keyspace::new(Config::default(), Arc::new(SystemClock));

    // --- Text --------------------------------------------------------------------------------------
    let notes = ks.typed::<Text>();
    notes
        .with(ks.local())
        .set("note:1", "grüße", SetOpts::new())?;
    let n = notes.get("note:1")?.expect("stored");
    let s: &str = n.view(); // checked once on `get`, then read in place
    println!("Text: {s}");
    ks.local()
        .set("note:2", &[0xff, 0xfe][..], SetOpts::new())
        .expect("set");
    assert!(notes.get("note:2").is_err(), "not UTF-8: refused");

    // --- Versioned ----------------------------------------------------------------------------------
    let profiles = ks.typed_for::<Profile>(); // the codec comes from `impl Value`
    let ada = Profile {
        name: "Ada".into(),
        email: "ada@example.org".into(),
    };
    profiles
        .with(ks.local())
        .set("profile:1", &ada, SetOpts::new())?;
    let p = profiles.get("profile:1")?.expect("stored");
    println!("Versioned: {} <{}>", p.view().name, p.view().email);
    assert_eq!(p.val()[0], 2, "the version byte leads");

    // a value written with version 1 of the schema is refused by the version 2 reader
    let v1 = ks.typed::<Versioned<Rkyv<Profile>, 1>>();
    v1.with(ks.local())
        .set("profile:old", &ada, SetOpts::new())?;
    match profiles.get("profile:old") {
        Err(e) => println!("Versioned: v1 value read as v2: {e}"),
        Ok(_) => panic!("must be refused"),
    }

    // --- TenantUser in a table ----------------------------------------------------------------------
    let members = ks.table::<TenantUser, Text>(b"member:");
    let w = members.with(ks.local());
    w.set(&(7, 42), "owner", SetOpts::new())?;
    w.set(&(7, 43), "viewer", SetOpts::new())?;
    w.set(&(8, 1), "owner", SetOpts::new())?;
    assert_eq!(
        members.key(&(7, 42)).as_ref(),
        b"member:t7/u42",
        "readable over RESP"
    );
    let mut rows: Vec<((u32, u64), String)> = members
        .scan()
        .into_iter()
        .map(|r| r.map(|(k, v)| (k, v.view().to_string())))
        .collect::<Result<_, _>>()?;
    rows.sort();
    println!("TenantUser rows: {rows:?}");
    assert_eq!(rows.len(), 3);
    // another spelling of the same key is not the same key, and does not decode
    assert!(TenantUser::decode(b"t07/u42").is_err());

    println!("custom_codecs: all assertions passed");
    Ok(())
}
