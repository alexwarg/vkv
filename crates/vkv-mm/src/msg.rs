//! Replication frames and link messages, with their binary encoding.
//!
//! Each peer pair has two links. On my *out* link I send my log to the peer: `Hello`, then either
//! the frames after the peer's resume point or a snapshot first. The peer answers on the same link
//! with `Resume` / `NeedSnapshot` / `Ack` / `ChunkAck`. On my *in* link the roles are swapped.

use bytes::Bytes;
use std::sync::Arc;
use vkv_core::codec::{self, DResult, Dec, DecodeError, Enc};
use vkv_core::{Effect, EffectOp, Entry, Hlc, Key, OriginId, Scope, Stamp, Val};

/// One replicated write: the effects of one local mutation, from one origin.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Frame {
    pub origin: OriginId,
    /// Per-origin sequence number, for dedupe.
    pub seq: u64,
    /// The origin's HLC when the frame was made; merged into the receiver's clock.
    pub hlc: Hlc,
    /// Number of times the frame was forwarded.
    pub hops: u8,
    /// Most frames carry one effect: inline, so a logged frame is one allocation.
    pub ops: FrameOps,
    /// `Scope::Global` events.
    pub events: Vec<Bytes>,
}

/// The effects of a frame.
pub type FrameOps = smallvec::SmallVec<[FrameOp; 1]>;

/// An effect as a frame holds it: sets, deletes and expiry changes inline, a counter effect
/// boxed. A counter effect is the largest kind (about twice a set) and the rarer one; inline it
/// would make every frame in the log about 64 bytes larger. [`Effect`] itself stays unboxed, so
/// a counter increment does not allocate where nothing is replicated.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FrameOp {
    Set {
        key: Key,
        scope: Scope,
        value: Val,
        expire_at: Option<u64>,
        stamp: Stamp,
    },
    Del {
        key: Key,
        scope: Scope,
        stamp: Stamp,
    },
    Expire {
        key: Key,
        scope: Scope,
        version: Stamp,
        expire_at: u64,
    },
    Counter(Box<Effect>),
}

impl From<Effect> for FrameOp {
    fn from(e: Effect) -> Self {
        let (key, scope) = (e.key, e.scope);
        match e.op {
            EffectOp::Set {
                value,
                expire_at,
                stamp,
            } => FrameOp::Set {
                key,
                scope,
                value,
                expire_at,
                stamp,
            },
            EffectOp::Del { stamp } => FrameOp::Del { key, scope, stamp },
            EffectOp::Expire { version, expire_at } => FrameOp::Expire {
                key,
                scope,
                version,
                expire_at,
            },
            op @ EffectOp::Counter { .. } => FrameOp::Counter(Box::new(Effect { key, scope, op })),
        }
    }
}

impl FrameOp {
    /// As an [`Effect`]: the key and value handles cloned (reference counts, no copies).
    pub fn to_effect(&self) -> Effect {
        match self {
            FrameOp::Set {
                key,
                scope,
                value,
                expire_at,
                stamp,
            } => Effect {
                key: key.clone(),
                scope: *scope,
                op: EffectOp::Set {
                    value: value.clone(),
                    expire_at: *expire_at,
                    stamp: *stamp,
                },
            },
            FrameOp::Del { key, scope, stamp } => Effect {
                key: key.clone(),
                scope: *scope,
                op: EffectOp::Del { stamp: *stamp },
            },
            FrameOp::Expire {
                key,
                scope,
                version,
                expire_at,
            } => Effect {
                key: key.clone(),
                scope: *scope,
                op: EffectOp::Expire {
                    version: *version,
                    expire_at: *expire_at,
                },
            },
            FrameOp::Counter(e) => (**e).clone(),
        }
    }

    pub fn scope(&self) -> Scope {
        match self {
            FrameOp::Set { scope, .. }
            | FrameOp::Del { scope, .. }
            | FrameOp::Expire { scope, .. } => *scope,
            FrameOp::Counter(e) => e.scope,
        }
    }

    fn key(&self) -> &Key {
        match self {
            FrameOp::Set { key, .. } | FrameOp::Del { key, .. } | FrameOp::Expire { key, .. } => {
                key
            }
            FrameOp::Counter(e) => &e.key,
        }
    }

    /// See [`effect_age`].
    pub fn age(&self) -> Hlc {
        match self {
            FrameOp::Set { stamp, .. } | FrameOp::Del { stamp, .. } => stamp.hlc,
            FrameOp::Expire { version, .. } => version.hlc,
            FrameOp::Counter(e) => effect_age(e),
        }
    }
}

/// The version of an effect compared against GC watermarks and merge floors: the stamp of a set
/// or delete, the last update of a counter part (its epoch may be old).
pub fn effect_age(e: &Effect) -> Hlc {
    match &e.op {
        EffectOp::Set { stamp, .. } | EffectOp::Del { stamp } => stamp.hlc,
        // it writes (raises) the expiry of that version, or a placeholder at its stamp
        EffectOp::Expire { version, .. } => version.hlc,
        EffectOp::Counter { part, .. } => part.at,
    }
}

impl Frame {
    /// The oldest version this frame can write, for causally stable marker GC.
    pub fn lww_floor(&self) -> Hlc {
        self.ops.iter().map(FrameOp::age).min().unwrap_or(self.hlc)
    }

    /// A coarse upper bound of the encoding ([`codec::bound`]).
    pub fn size_bound(&self) -> usize {
        use codec::bound::{ITEM, STRING, bytes};
        ITEM + STRING
            + self
                .ops
                .iter()
                .map(|op| match op {
                    FrameOp::Set { key, value, .. } => ITEM + bytes(key) + bytes(value),
                    FrameOp::Del { key, .. } | FrameOp::Expire { key, .. } => ITEM + bytes(key),
                    FrameOp::Counter(e) => codec::bound::effect(e),
                })
                .sum::<usize>()
            + STRING
            + self.events.iter().map(|e| bytes(e)).sum::<usize>()
    }

    pub fn encoded_len_hint(&self) -> usize {
        32 + self.ops.iter().map(|e| e.key().len() + 48).sum::<usize>()
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum Msg {
    // sender -> receiver
    Hello {
        node: String,
        run: OriginId,
        log_start: u64,
        log_end: u64,
        /// Ask the receiver for a full snapshot merge instead of resuming (resync).
        full: bool,
    },
    SnapshotBegin {
        /// The log index the snapshot covers; streaming resumes there.
        index: u64,
        entries: u64,
    },
    SnapshotChunk(Vec<Entry>),
    SnapshotEnd,
    /// `(log index, frame)`, ascending. Indexes may skip frames the receiver forwarded to us.
    Frames(Vec<(u64, Arc<Frame>)>),
    /// The oldest version the sender may still send on this link (for marker GC).
    Heartbeat {
        send_floor: Hlc,
    },
    // receiver -> sender
    Resume {
        from: u64,
    },
    NeedSnapshot,
    /// Everything before `next` is applied.
    Ack {
        next: u64,
    },
    ChunkAck,
    /// The sender cluster's summary for monitoring (sender -> receiver, any time).
    Summary(Bytes),
}

const PROTO: u64 = 2;

fn put_frame(out: &mut (impl Enc + ?Sized), f: &Frame) {
    out.varint(f.origin.0);
    out.varint(f.seq);
    codec::put_hlc(out, f.hlc);
    out.u8(f.hops);
    out.varint(f.ops.len() as u64);
    for op in &f.ops {
        codec::put_effect(out, &op.to_effect());
    }
    out.varint(f.events.len() as u64);
    for e in &f.events {
        out.bytes(e);
    }
}

fn get_frame(d: &mut Dec) -> DResult<Frame> {
    let origin = OriginId(d.varint()?);
    let seq = d.varint()?;
    let hlc = codec::get_hlc(d)?;
    let hops = d.u8()?;
    let n = d.count()?;
    if n > 1_000_000 {
        return Err(DecodeError("too many ops"));
    }
    let ops = (0..n)
        .map(|_| codec::get_effect(d).map(FrameOp::from))
        .collect::<DResult<_>>()?;
    let n = d.count()?;
    if n > 1_000_000 {
        return Err(DecodeError("too many events"));
    }
    let events = (0..n).map(|_| d.bytes()).collect::<DResult<_>>()?;
    Ok(Frame {
        origin,
        seq,
        hlc,
        hops,
        ops,
        events,
    })
}

impl Msg {
    /// The encoding, in a buffer sized by [`Self::size_bound`].
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(self.size_bound());
        self.encode_into(&mut out);
        out
    }

    /// A coarse upper bound of the encoding ([`codec::bound`]), without encoding it.
    pub fn size_bound(&self) -> usize {
        use codec::bound::{ITEM, STRING, bytes, entry};
        ITEM + match self {
            Msg::Hello { node, .. } => bytes(node.as_bytes()),
            Msg::SnapshotChunk(entries) => STRING + entries.iter().map(entry).sum::<usize>(),
            Msg::Frames(frames) => {
                STRING
                    + frames
                        .iter()
                        .map(|(_, f)| ITEM + f.size_bound())
                        .sum::<usize>()
            }
            Msg::Summary(s) => bytes(s),
            Msg::SnapshotBegin { .. }
            | Msg::SnapshotEnd
            | Msg::Heartbeat { .. }
            | Msg::Resume { .. }
            | Msg::NeedSnapshot
            | Msg::Ack { .. }
            | Msg::ChunkAck => 0,
        }
    }

    /// The exact size of the encoding: a counting pass over it ([`codec::Len`]).
    pub fn encoded_len(&self) -> usize {
        let mut len = codec::Len(0);
        self.encode_into(&mut len);
        len.0
    }

    /// Writes the encoding to `out`.
    pub fn encode_into(&self, out: &mut (impl Enc + ?Sized)) {
        match self {
            Msg::Hello {
                node,
                run,
                log_start,
                log_end,
                full,
            } => {
                out.u8(0);
                out.varint(PROTO);
                out.bytes(node.as_bytes());
                out.varint(run.0);
                out.varint(*log_start);
                out.varint(*log_end);
                out.u8(u8::from(*full));
            }
            Msg::SnapshotBegin { index, entries } => {
                out.u8(1);
                out.varint(*index);
                out.varint(*entries);
            }
            Msg::SnapshotChunk(entries) => {
                out.u8(2);
                out.varint(entries.len() as u64);
                for e in entries {
                    codec::put_entry(out, e);
                }
            }
            Msg::SnapshotEnd => out.u8(3),
            Msg::Frames(frames) => {
                out.u8(4);
                out.varint(frames.len() as u64);
                for (i, f) in frames {
                    out.varint(*i);
                    put_frame(out, f);
                }
            }
            Msg::Heartbeat { send_floor } => {
                out.u8(5);
                codec::put_hlc(out, *send_floor);
            }
            Msg::Resume { from } => {
                out.u8(6);
                out.varint(*from);
            }
            Msg::NeedSnapshot => out.u8(7),
            Msg::Ack { next } => {
                out.u8(8);
                out.varint(*next);
            }
            Msg::ChunkAck => out.u8(9),
            Msg::Summary(s) => {
                out.u8(10);
                out.bytes(s);
            }
        }
    }

    pub fn decode(buf: Bytes) -> DResult<Msg> {
        let mut d = Dec::new(buf);
        let msg = match d.u8()? {
            0 => {
                if d.varint()? != PROTO {
                    return Err(DecodeError("unsupported protocol version"));
                }
                Msg::Hello {
                    node: d.string()?,
                    run: OriginId(d.varint()?),
                    log_start: d.varint()?,
                    log_end: d.varint()?,
                    full: d.u8()? != 0,
                }
            }
            1 => Msg::SnapshotBegin {
                index: d.varint()?,
                entries: d.varint()?,
            },
            2 => {
                let n = d.count()?;
                if n > 1_000_000 {
                    return Err(DecodeError("chunk too large"));
                }
                let mut v = Vec::with_capacity(n.min(4096));
                for _ in 0..n {
                    v.push(codec::get_entry(&mut d)?);
                }
                Msg::SnapshotChunk(v)
            }
            3 => Msg::SnapshotEnd,
            4 => {
                let n = d.count()?;
                if n > 1_000_000 {
                    return Err(DecodeError("too many frames"));
                }
                let mut v = Vec::with_capacity(n.min(4096));
                for _ in 0..n {
                    let i = d.varint()?;
                    v.push((i, Arc::new(get_frame(&mut d)?)));
                }
                Msg::Frames(v)
            }
            5 => Msg::Heartbeat {
                send_floor: codec::get_hlc(&mut d)?,
            },
            6 => Msg::Resume { from: d.varint()? },
            7 => Msg::NeedSnapshot,
            8 => Msg::Ack { next: d.varint()? },
            9 => Msg::ChunkAck,
            10 => Msg::Summary(d.bytes()?),
            _ => return Err(DecodeError("message tag")),
        };
        if !d.is_empty() {
            return Err(DecodeError("trailing bytes"));
        }
        Ok(msg)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use vkv_core::{Lru, Part, Value};

    #[test]
    fn roundtrip() {
        let st = Stamp::new(Hlc::new(10, 2), OriginId(5), 0);
        let frame = Arc::new(Frame {
            origin: OriginId(5),
            seq: 9,
            hlc: Hlc::new(11, 0),
            hops: 2,
            ops: [
                Effect {
                    key: "k".into(),
                    scope: Scope::Global,
                    op: EffectOp::Del { stamp: st },
                },
                Effect {
                    key: "c".into(),
                    scope: Scope::Global,
                    op: EffectOp::Counter {
                        epoch: st,
                        base: -3,
                        origin: OriginId(7),
                        part: Part {
                            p: 5,
                            n: 1,
                            at: Hlc::new(12, 0),
                        },
                        expire_at: Some(99),
                    },
                },
            ]
            .into_iter()
            .map(FrameOp::from)
            .collect(),
            events: vec!["ev".into()],
        });
        let entry = Entry::new(
            b"k",
            Value::Bytes("v".into()),
            None,
            st,
            Scope::Global,
            Lru::default(),
        );
        for m in [
            Msg::Hello {
                node: "eu-0".into(),
                run: OriginId(1),
                log_start: 3,
                log_end: 9,
                full: true,
            },
            Msg::SnapshotBegin {
                index: 4,
                entries: 100,
            },
            Msg::SnapshotChunk(vec![entry]),
            Msg::SnapshotEnd,
            Msg::Frames(vec![(7, frame.clone()), (9, frame)]),
            Msg::Heartbeat {
                send_floor: Hlc::new(5, 0),
            },
            Msg::Resume { from: 3 },
            Msg::NeedSnapshot,
            Msg::Ack { next: 10 },
            Msg::ChunkAck,
            Msg::Summary("{}".into()),
        ] {
            let enc = Bytes::from(m.encode());
            assert_eq!(Msg::decode(enc.clone()).unwrap(), m);
            assert_eq!(m.encoded_len(), enc.len());
            assert!(m.size_bound() >= enc.len(), "{m:?}");
            // into a transport's buffer, as the driver sends it
            let mut buf = vkv_net::MsgBuf::with_capacity(m.size_bound());
            m.encode_into(&mut buf);
            assert_eq!(buf.body(), &enc[..]);
            let mut extra = enc.to_vec();
            extra.push(0);
            assert!(Msg::decode(extra.into()).is_err());
        }
        assert!(Msg::decode(Bytes::from_static(&[42])).is_err());
    }
}
