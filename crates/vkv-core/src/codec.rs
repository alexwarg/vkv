//! Compact binary encoding of the core types, for replication frames, snapshot streams and (later)
//! the VKVRDB format. Integers are LEB128 varints; byte strings are length-prefixed.

use crate::block::{Key, Kv, Source, Val};
use crate::counter::{Part, PnCounter};
use crate::entry::{Effect, EffectOp, Entry, Lru, Scope, Value, ValueRef};
use crate::hlc::Hlc;
use crate::stamp::{OriginId, Stamp};
use bytes::{BufMut, Bytes};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DecodeError(pub &'static str);

impl std::fmt::Display for DecodeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "decode error: {}", self.0)
    }
}

impl std::error::Error for DecodeError {}

pub type DResult<T> = Result<T, DecodeError>;

/// Writes the encoding: into any [`BufMut`] (a `Vec<u8>`, a `BytesMut`, a transport's message
/// buffer), or into [`Len`] to learn its size first.
pub trait Enc {
    fn varint(&mut self, v: u64);
    fn varint128(&mut self, v: u128);
    fn bytes(&mut self, b: &[u8]);
    fn u8(&mut self, v: u8);
}

impl<B: BufMut + ?Sized> Enc for B {
    fn varint(&mut self, mut v: u64) {
        while v >= 0x80 {
            self.put_u8(v.to_le_bytes()[0] | 0x80);
            v >>= 7;
        }
        self.put_u8(v.to_le_bytes()[0]);
    }
    fn varint128(&mut self, mut v: u128) {
        while v >= 0x80 {
            self.put_u8(v.to_le_bytes()[0] | 0x80);
            v >>= 7;
        }
        self.put_u8(v.to_le_bytes()[0]);
    }
    fn bytes(&mut self, b: &[u8]) {
        self.varint(b.len() as u64);
        self.put_slice(b);
    }
    fn u8(&mut self, v: u8) {
        self.put_u8(v);
    }
}

/// Counts the bytes an encoding takes, without writing them: to size the buffer before.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Len(pub usize);

/// The bytes of a varint of `v`.
fn varint_len(v: u128) -> usize {
    let bits = 128 - v.leading_zeros() as usize;
    bits.div_ceil(7).max(1)
}

impl Enc for Len {
    fn varint(&mut self, v: u64) {
        self.0 += varint_len(u128::from(v));
    }
    fn varint128(&mut self, v: u128) {
        self.0 += varint_len(v);
    }
    fn bytes(&mut self, b: &[u8]) {
        self.0 += varint_len(b.len() as u128) + b.len();
    }
    fn u8(&mut self, _: u8) {
        self.0 += 1;
    }
}

/// Coarse upper bounds of encodings, to size a buffer without a counting pass ([`Len`]): a
/// fixed allowance per item for its tags, varints at their longest, stamps and options, plus
/// its byte strings with their length prefixes. A bound walks the items but not their fields.
/// Too large costs capacity; too small, which a bound is not meant to be, one reallocation,
/// never other bytes. Inlined into the other crates: they call it per item, in loops.
pub mod bound {
    use crate::entry::{Effect, EffectOp, Entry, ValueRef};

    /// An item's fields besides byte strings and counter parts.
    pub const ITEM: usize = 128;
    /// A byte string's length prefix.
    pub const STRING: usize = 10;
    /// A counter part with its origin.
    pub const PART: usize = 80;

    /// A byte string with its length prefix.
    #[inline]
    pub fn bytes(b: &[u8]) -> usize {
        STRING + b.len()
    }

    #[inline]
    pub fn entry(e: &Entry) -> usize {
        ITEM + bytes(e.key())
            + match e.value() {
                ValueRef::Bytes(b) => bytes(b),
                ValueRef::Counter(c) => PART * c.parts().len(),
                ValueRef::Deleted => 0,
            }
    }

    #[inline]
    pub fn effect(e: &Effect) -> usize {
        ITEM + bytes(&e.key)
            + match &e.op {
                EffectOp::Set { value, .. } => bytes(value),
                EffectOp::Counter { .. } => PART,
                EffectOp::Del { .. } | EffectOp::Expire { .. } => 0,
            }
    }
}

/// Reads from a [`Bytes`] buffer. A byte string that is at least half of the buffer is a
/// zero-copy slice of it; a shorter one is copied, so a key or value decoded from a batch, a
/// multi-op entry or a snapshot does not keep the whole buffer alive once stored.
pub struct Dec {
    buf: Bytes,
    pos: usize,
}

impl Dec {
    pub fn new(buf: Bytes) -> Self {
        Dec { buf, pos: 0 }
    }

    pub fn is_empty(&self) -> bool {
        self.pos >= self.buf.len()
    }

    #[inline]
    pub fn u8(&mut self) -> DResult<u8> {
        let b = *self.buf.get(self.pos).ok_or(DecodeError("eof"))?;
        self.pos += 1;
        Ok(b)
    }

    /// A varint used as a length or a count: one that does not fit a `usize` is an error.
    #[inline]
    pub fn count(&mut self) -> DResult<usize> {
        usize::try_from(self.varint()?).map_err(|_| DecodeError("length too large"))
    }

    #[inline]
    pub fn varint(&mut self) -> DResult<u64> {
        let mut v = 0u64;
        for shift in (0..64).step_by(7) {
            let b = self.u8()?;
            v |= u64::from(b & 0x7f)
                .checked_shl(shift)
                .ok_or(DecodeError("varint"))?;
            if b < 0x80 {
                return Ok(v);
            }
        }
        Err(DecodeError("varint too long"))
    }

    pub fn varint128(&mut self) -> DResult<u128> {
        let mut v = 0u128;
        for shift in (0..128).step_by(7) {
            let b = self.u8()?;
            v |= u128::from(b & 0x7f)
                .checked_shl(shift)
                .ok_or(DecodeError("varint"))?;
            if b < 0x80 {
                return Ok(v);
            }
        }
        Err(DecodeError("varint too long"))
    }

    pub fn bytes(&mut self) -> DResult<Bytes> {
        let len = self.count()?;
        let end = self
            .pos
            .checked_add(len)
            .filter(|e| *e <= self.buf.len())
            .ok_or(DecodeError("eof"))?;
        let b = if len * 2 >= self.buf.len() {
            self.buf.slice(self.pos..end)
        } else {
            Bytes::copy_from_slice(&self.buf[self.pos..end])
        };
        self.pos = end;
        Ok(b)
    }

    /// The position of the next byte string, skipped: read it with [`Dec::source`].
    pub fn span(&mut self) -> DResult<std::ops::Range<usize>> {
        let len = self.count()?;
        let end = self
            .pos
            .checked_add(len)
            .filter(|e| *e <= self.buf.len())
            .ok_or(DecodeError("eof"))?;
        let span = self.pos..end;
        self.pos = end;
        Ok(span)
    }

    /// The bytes of a [`Dec::span`].
    #[inline]
    pub fn at(&self, span: std::ops::Range<usize>) -> &[u8] {
        &self.buf[span]
    }

    /// A byte string from [`Dec::span`] to store in a block ([`crate::block::Kv::new`]): borrowed (the block
    /// copies it), or a slice of the buffer if it is at least half of it, as [`Dec::bytes`]
    /// (kept by the block if it is large, [`crate::block::EXTERNAL_MIN`]).
    pub fn source(&self, span: std::ops::Range<usize>) -> Source<'_> {
        if span.len() * 2 >= self.buf.len() {
            Source::Bytes(self.buf.slice(span))
        } else {
            Source::Borrowed(&self.buf[span])
        }
    }

    /// A key and then a value byte string, as one block ([`Dec::source`] for the value).
    pub fn kv(&mut self) -> DResult<Kv> {
        let key = self.span()?;
        let value = self.span()?;
        Ok(Kv::new(self.at(key), self.source(value)))
    }

    /// A byte string as its own [`Key`] block (copied).
    pub fn key(&mut self) -> DResult<Key> {
        let span = self.span()?;
        Ok(Key::new(self.at(span)))
    }

    /// A byte string as its own [`Val`] block ([`Dec::source`]).
    pub fn val(&mut self) -> DResult<Val> {
        let span = self.span()?;
        Ok(Val::new(self.source(span)))
    }

    pub fn string(&mut self) -> DResult<String> {
        String::from_utf8(self.bytes()?.to_vec()).map_err(|_| DecodeError("utf8"))
    }

    pub fn opt_varint(&mut self) -> DResult<Option<u64>> {
        Ok(match self.u8()? {
            0 => None,
            1 => Some(self.varint()?),
            _ => return Err(DecodeError("option tag")),
        })
    }
}

pub fn put_opt_varint(out: &mut (impl Enc + ?Sized), v: Option<u64>) {
    match v {
        None => out.u8(0),
        Some(v) => {
            out.u8(1);
            out.varint(v);
        }
    }
}

pub fn put_hlc(out: &mut (impl Enc + ?Sized), h: Hlc) {
    out.varint(h.wall);
    out.varint(h.logical.into());
}

pub fn get_hlc(d: &mut Dec) -> DResult<Hlc> {
    let wall = d.varint()?;
    Ok(Hlc::new(wall, small(d.varint()?, "hlc logical")?))
}

/// A varint that must fit 32 bits.
fn small(v: u64, what: &'static str) -> DResult<u32> {
    u32::try_from(v).map_err(|_| DecodeError(what))
}

pub fn put_stamp(out: &mut (impl Enc + ?Sized), s: Stamp) {
    put_hlc(out, s.hlc);
    out.varint(s.origin.0);
    out.varint(s.seq.into());
}

pub fn get_stamp(d: &mut Dec) -> DResult<Stamp> {
    let (hlc, origin) = (get_hlc(d)?, OriginId(d.varint()?));
    Ok(Stamp::new(hlc, origin, small(d.varint()?, "stamp seq")?))
}

fn put_scope(out: &mut (impl Enc + ?Sized), s: Scope) {
    out.u8(match s {
        Scope::Global => 0,
        Scope::Cluster => 1,
        Scope::Node => 2,
    });
}

fn get_scope(d: &mut Dec) -> DResult<Scope> {
    Ok(match d.u8()? {
        0 => Scope::Global,
        1 => Scope::Cluster,
        2 => Scope::Node,
        _ => return Err(DecodeError("scope")),
    })
}

pub fn put_part(out: &mut (impl Enc + ?Sized), p: Part) {
    out.varint128(p.p);
    out.varint128(p.n);
    put_hlc(out, p.at);
}

pub fn get_part(d: &mut Dec) -> DResult<Part> {
    Ok(Part {
        p: d.varint128()?,
        n: d.varint128()?,
        at: get_hlc(d)?,
    })
}

/// A signed value as a varint: zigzag, so small negative values stay short.
pub fn zz(v: i64) -> u64 {
    ((v << 1) ^ (v >> 63)).cast_unsigned()
}

/// The inverse of [`zz`].
pub fn unzz(v: u64) -> i64 {
    (v >> 1).cast_signed() ^ -(v & 1).cast_signed()
}

/// The key, then the value, expiry, stamp and scope.
pub fn put_entry(out: &mut (impl Enc + ?Sized), e: &Entry) {
    out.bytes(e.key());
    match e.value() {
        ValueRef::Bytes(b) => {
            out.u8(0);
            out.bytes(b);
        }
        ValueRef::Counter(c) => {
            out.u8(1);
            out.varint(zz(c.base));
            out.varint(c.parts().len() as u64);
            for (o, p) in c.parts() {
                out.varint(o.0);
                put_part(out, *p);
            }
        }
        ValueRef::Deleted => out.u8(2),
    }
    put_opt_varint(out, e.expire_at());
    put_stamp(out, e.stamp);
    put_scope(out, e.scope);
}

/// An entry as [`put_entry`] wrote it: key and string value go straight into its block.
pub fn get_entry(d: &mut Dec) -> DResult<Entry> {
    let key = d.span()?;
    // a string as its position in the buffer, anything else decoded
    let value: Result<std::ops::Range<usize>, Value> = match d.u8()? {
        0 => Ok(d.span()?),
        1 => {
            let mut c = PnCounter::new(unzz(d.varint()?));
            let n = d.varint()?;
            for _ in 0..n {
                let o = OriginId(d.varint()?);
                c.merge_part(o, get_part(d)?);
            }
            Err(Value::Counter(c))
        }
        2 => Err(Value::Deleted),
        _ => return Err(DecodeError("value tag")),
    };
    let expire_at = d.opt_varint()?;
    let stamp = get_stamp(d)?;
    let scope = get_scope(d)?;
    let key = d.at(key);
    Ok(match value {
        Ok(v) => Entry::bytes(key, d.source(v), expire_at, stamp, scope, Lru::default()),
        Err(value) => Entry::new(key, value, expire_at, stamp, scope, Lru::default()),
    })
}

pub fn put_effect(out: &mut (impl Enc + ?Sized), e: &Effect) {
    out.bytes(&e.key);
    put_scope(out, e.scope);
    match &e.op {
        EffectOp::Set {
            value,
            expire_at,
            stamp,
        } => {
            out.u8(0);
            out.bytes(value);
            put_opt_varint(out, *expire_at);
            put_stamp(out, *stamp);
        }
        EffectOp::Del { stamp } => {
            out.u8(1);
            put_stamp(out, *stamp);
        }
        EffectOp::Expire { version, expire_at } => {
            out.u8(3);
            put_stamp(out, *version);
            out.varint(*expire_at);
        }
        EffectOp::Counter {
            epoch,
            base,
            origin,
            part,
            expire_at,
        } => {
            out.u8(2);
            put_stamp(out, *epoch);
            out.varint(zz(*base));
            out.varint(origin.0);
            put_part(out, *part);
            put_opt_varint(out, *expire_at);
        }
    }
}

/// An effect as [`put_effect`] wrote it. A `Set` gets its key and value in one block, which
/// [`Keyspace::apply`](crate::Keyspace::apply) stores as it is.
pub fn get_effect(d: &mut Dec) -> DResult<Effect> {
    let key_at = d.span()?;
    let scope = get_scope(d)?;
    let (key, op) = match d.u8()? {
        0 => {
            let value = d.span()?;
            let kv = Kv::new(d.at(key_at), d.source(value));
            let op = EffectOp::Set {
                value: kv.val(),
                expire_at: d.opt_varint()?,
                stamp: get_stamp(d)?,
            };
            (kv.to_key(), op)
        }
        tag => {
            let op = match tag {
                1 => EffectOp::Del {
                    stamp: get_stamp(d)?,
                },
                2 => EffectOp::Counter {
                    epoch: get_stamp(d)?,
                    base: unzz(d.varint()?),
                    origin: OriginId(d.varint()?),
                    part: get_part(d)?,
                    expire_at: d.opt_varint()?,
                },
                3 => EffectOp::Expire {
                    version: get_stamp(d)?,
                    expire_at: d.varint()?,
                },
                _ => return Err(DecodeError("effect tag")),
            };
            (Key::new(d.at(key_at)), op)
        }
    };
    Ok(Effect { key, scope, op })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `Len` counts what a `Vec` gets, at the varint boundaries too.
    #[test]
    fn len_counts_the_encoding() {
        let mut values: Vec<u128> = vec![0, 1];
        for bits in [7, 14, 21, 28, 35, 42, 49, 56, 63, 64, 70, 127] {
            let v = 1u128 << bits;
            values.extend([v - 1, v]);
        }
        values.push(u128::MAX);
        for v in values {
            let (mut out, mut len) = (Vec::new(), Len(0));
            out.varint128(v);
            len.varint128(v);
            assert_eq!(len.0, out.len(), "{v}");
            if let Ok(v) = u64::try_from(v) {
                let (mut out, mut len) = (Vec::new(), Len(0));
                out.varint(v);
                len.varint(v);
                assert_eq!(len.0, out.len(), "{v}");
            }
        }
        for size in [0, 1, 127, 128, 20_000] {
            let (mut out, mut len) = (Vec::new(), Len(0));
            out.bytes(&vec![7; size]);
            out.u8(1);
            len.bytes(&vec![7; size]);
            len.u8(1);
            assert_eq!(len.0, out.len(), "{size}");
        }
    }

    #[test]
    fn counters_beyond_32_bits_are_rejected() {
        let mut out = Vec::new();
        out.varint(7);
        out.varint(u64::from(u32::MAX) + 1);
        assert_eq!(
            get_hlc(&mut Dec::new(out.into())).unwrap_err(),
            DecodeError("hlc logical")
        );
        let s = Stamp::new(Hlc::new(7, u32::MAX), OriginId(3), u32::MAX);
        let mut out = Vec::new();
        put_stamp(&mut out, s);
        assert_eq!(get_stamp(&mut Dec::new(out.into())).unwrap(), s);
    }

    #[test]
    fn varints() {
        for v in [0u64, 1, 127, 128, 300, u64::from(u32::MAX), u64::MAX] {
            let mut out = Vec::new();
            out.varint(v);
            assert_eq!(Dec::new(out.into()).varint().unwrap(), v);
        }
        for v in [0i64, -1, 1, i64::MIN, i64::MAX] {
            assert_eq!(unzz(zz(v)), v);
        }
        let mut out = Vec::new();
        out.varint128(u128::MAX);
        assert_eq!(Dec::new(out.into()).varint128().unwrap(), u128::MAX);
        assert!(Dec::new(Bytes::from_static(&[0xff; 11])).varint().is_err());
        assert!(Dec::new(Bytes::from_static(&[0x05, 1])).bytes().is_err());
    }

    /// Only a byte string that is most of the buffer shares it.
    #[test]
    fn short_byte_strings_are_copied() {
        let mut out = Vec::new();
        out.bytes(b"key");
        out.bytes(&[7u8; 100]);
        let buf = Bytes::from(out.clone());
        let inside = |b: &Bytes| buf.as_ptr_range().contains(&b.as_ptr());
        let mut d = Dec::new(buf.clone());
        let (key, value) = (d.bytes().unwrap(), d.bytes().unwrap());
        assert_eq!((&key[..], value.len()), (&b"key"[..], 100));
        assert!(!inside(&key), "a short string is copied");
        assert!(inside(&value), "most of the buffer: a slice");
        let mut many = Vec::new();
        for _ in 0..10 {
            many.bytes(&[1u8; 50]);
        }
        let buf = Bytes::from(many);
        let mut d = Dec::new(buf.clone());
        let first = d.bytes().unwrap();
        assert!(
            !buf.as_ptr_range().contains(&first.as_ptr()),
            "one of a batch: copied"
        );
    }

    #[test]
    fn effects_and_entries_roundtrip() {
        let st = Stamp::new(Hlc::new(1_800_000_000_000_000, 3), OriginId(u64::MAX), 7);
        let mut c = PnCounter::new(-5);
        c.incr(OriginId(1), 10, Hlc::new(3, 0)).unwrap();
        c.incr(OriginId(2), i64::MIN, Hlc::new(3, 0)).unwrap();
        let effects = [
            Effect {
                key: "k".into(),
                scope: Scope::Global,
                op: EffectOp::Set {
                    value: "v".into(),
                    expire_at: Some(99),
                    stamp: st,
                },
            },
            Effect {
                key: "".into(),
                scope: Scope::Node,
                op: EffectOp::Del { stamp: st },
            },
            Effect {
                key: "e".into(),
                scope: Scope::Global,
                op: EffectOp::Expire {
                    version: st,
                    expire_at: u64::MAX,
                },
            },
            Effect {
                key: "c".into(),
                scope: Scope::Cluster,
                op: EffectOp::Counter {
                    epoch: Stamp::default(),
                    base: i64::MIN,
                    origin: OriginId(3),
                    part: Part {
                        p: u128::MAX,
                        n: 1,
                        at: Hlc::new(5, 6),
                    },
                    expire_at: None,
                },
            },
        ];
        let entries = [
            Entry::new(
                b"a",
                Value::Bytes("x".into()),
                None,
                st,
                Scope::Global,
                Lru::default(),
            ),
            Entry::new(
                b"b",
                Value::Counter(c),
                Some(1),
                st,
                Scope::Node,
                Lru::default(),
            ),
            Entry::new(
                b"",
                Value::Deleted,
                None,
                st,
                Scope::Cluster,
                Lru::default(),
            ),
        ];
        let mut out = Vec::new();
        for e in &effects {
            put_effect(&mut out, e);
        }
        for e in &entries {
            put_entry(&mut out, e);
        }
        let mut d = Dec::new(out.into());
        for e in &effects {
            assert_eq!(&get_effect(&mut d).unwrap(), e);
        }
        for e in &entries {
            assert_eq!(&get_entry(&mut d).unwrap(), e);
        }
        assert!(d.is_empty());
    }
}
