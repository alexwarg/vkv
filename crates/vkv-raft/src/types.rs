//! Raft type config, commands and responses, with their binary encoding.
//!
//! A [`Cmd`] carries *operations*, not effects: the leader stamps it with one HLC and the time,
//! and every member runs the operations against its keyspace with that stamp and time
//! ([`vkv_core::Keyspace::at`]). Conditional operations (`NX`, `IFEQ`, `GETDEL`, `DELIFEQ`,
//! `INCRBY`) are therefore decided in log order on every member: linearizable in the cluster.

use bytes::Bytes;
use serde::de::Error as _;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use std::fmt;
use std::io::Cursor;
use vkv_core::codec::{self, DResult, Dec, DecodeError, Enc};
use vkv_core::{Cond, Expiry, Scope, SetOpts, SetReply, Stamp};

pub type NodeId = u64;

/// A cluster member: its transport name and address.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Member {
    pub name: String,
    pub addr: String,
}

impl fmt::Display for Member {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}@{}", self.name, self.addr)
    }
}

openraft::declare_raft_types!(
    pub TypeConfig:
        D = Cmd,
        R = Resp,
        NodeId = NodeId,
        Node = Member,
        Entry = openraft::Entry<TypeConfig>,
        SnapshotData = Cursor<Vec<u8>>,
        AsyncRuntime = openraft::TokioRuntime,
);

/// One keyspace operation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Op {
    Set {
        key: Bytes,
        value: Bytes,
        opts: SetOpts,
    },
    Del {
        keys: Vec<Bytes>,
    },
    GetDel {
        key: Bytes,
    },
    DelIfEq {
        key: Bytes,
        value: Bytes,
    },
    IncrBy {
        key: Bytes,
        delta: i64,
        scope: Scope,
    },
    DelPrefix {
        prefix: Bytes,
    },
}

/// A Raft log entry's payload.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Cmd {
    /// Operations, stamped by the leader.
    Ops {
        stamp: Stamp,
        now_ms: u64,
        ops: Vec<Op>,
    },
    /// An event for every member's subscribers.
    Event { payload: Bytes },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OpResult {
    Set(SetReply),
    Int(i64),
    Value(Option<Bytes>),
    Err(String),
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub enum Resp {
    #[default]
    Empty,
    Ops(Vec<OpResult>),
    /// The event's log index, its id for subscribers.
    Event(u64),
}

fn zz(v: i64) -> u64 {
    ((v << 1) ^ (v >> 63)) as u64
}

fn unzz(v: u64) -> i64 {
    ((v >> 1) as i64) ^ -((v & 1) as i64)
}

fn put_scope(out: &mut Vec<u8>, s: Scope) {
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

fn put_opts(out: &mut Vec<u8>, o: &SetOpts) {
    match &o.cond {
        Cond::Always => out.u8(0),
        Cond::Nx => out.u8(1),
        Cond::Xx => out.u8(2),
        Cond::IfEq(v) => {
            out.u8(3);
            out.bytes(v);
        }
        Cond::IfNe(v) => {
            out.u8(4);
            out.bytes(v);
        }
    }
    out.u8(o.get as u8);
    let (tag, v) = match o.expiry {
        Expiry::None => (0, 0),
        Expiry::Ex(v) => (1, v),
        Expiry::Px(v) => (2, v),
        Expiry::ExAt(v) => (3, v),
        Expiry::PxAt(v) => (4, v),
        Expiry::KeepTtl => (5, 0),
    };
    out.u8(tag);
    out.varint(zz(v));
    put_scope(out, o.scope);
}

fn get_opts(d: &mut Dec) -> DResult<SetOpts> {
    let cond = match d.u8()? {
        0 => Cond::Always,
        1 => Cond::Nx,
        2 => Cond::Xx,
        3 => Cond::IfEq(d.bytes()?),
        4 => Cond::IfNe(d.bytes()?),
        _ => return Err(DecodeError("cond")),
    };
    let get = d.u8()? != 0;
    let tag = d.u8()?;
    let v = unzz(d.varint()?);
    let expiry = match tag {
        0 => Expiry::None,
        1 => Expiry::Ex(v),
        2 => Expiry::Px(v),
        3 => Expiry::ExAt(v),
        4 => Expiry::PxAt(v),
        5 => Expiry::KeepTtl,
        _ => return Err(DecodeError("expiry")),
    };
    Ok(SetOpts {
        cond,
        get,
        expiry,
        scope: get_scope(d)?,
    })
}

fn put_opt_bytes(out: &mut Vec<u8>, b: &Option<Bytes>) {
    match b {
        None => out.u8(0),
        Some(b) => {
            out.u8(1);
            out.bytes(b);
        }
    }
}

fn get_opt_bytes(d: &mut Dec) -> DResult<Option<Bytes>> {
    Ok(match d.u8()? {
        0 => None,
        1 => Some(d.bytes()?),
        _ => return Err(DecodeError("option")),
    })
}

pub fn put_op(out: &mut Vec<u8>, op: &Op) {
    match op {
        Op::Set { key, value, opts } => {
            out.u8(0);
            out.bytes(key);
            out.bytes(value);
            put_opts(out, opts);
        }
        Op::Del { keys } => {
            out.u8(1);
            out.varint(keys.len() as u64);
            for k in keys {
                out.bytes(k);
            }
        }
        Op::GetDel { key } => {
            out.u8(2);
            out.bytes(key);
        }
        Op::DelIfEq { key, value } => {
            out.u8(3);
            out.bytes(key);
            out.bytes(value);
        }
        Op::IncrBy { key, delta, scope } => {
            out.u8(4);
            out.bytes(key);
            out.varint(zz(*delta));
            put_scope(out, *scope);
        }
        Op::DelPrefix { prefix } => {
            out.u8(5);
            out.bytes(prefix);
        }
    }
}

pub fn get_op(d: &mut Dec) -> DResult<Op> {
    Ok(match d.u8()? {
        0 => Op::Set {
            key: d.bytes()?,
            value: d.bytes()?,
            opts: get_opts(d)?,
        },
        1 => {
            let n = d.varint()? as usize;
            if n > 1_000_000 {
                return Err(DecodeError("too many keys"));
            }
            Op::Del {
                keys: (0..n).map(|_| d.bytes()).collect::<DResult<_>>()?,
            }
        }
        2 => Op::GetDel { key: d.bytes()? },
        3 => Op::DelIfEq {
            key: d.bytes()?,
            value: d.bytes()?,
        },
        4 => Op::IncrBy {
            key: d.bytes()?,
            delta: unzz(d.varint()?),
            scope: get_scope(d)?,
        },
        5 => Op::DelPrefix { prefix: d.bytes()? },
        _ => return Err(DecodeError("op tag")),
    })
}

pub fn put_ops(out: &mut Vec<u8>, ops: &[Op]) {
    out.varint(ops.len() as u64);
    for op in ops {
        put_op(out, op);
    }
}

pub fn get_ops(d: &mut Dec) -> DResult<Vec<Op>> {
    let n = d.varint()? as usize;
    if n > 1_000_000 {
        return Err(DecodeError("too many ops"));
    }
    (0..n).map(|_| get_op(d)).collect()
}

impl Cmd {
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        match self {
            Cmd::Ops { stamp, now_ms, ops } => {
                out.u8(0);
                codec::put_stamp(&mut out, *stamp);
                out.varint(*now_ms);
                put_ops(&mut out, ops);
            }
            Cmd::Event { payload } => {
                out.u8(1);
                out.bytes(payload);
            }
        }
        out
    }

    pub fn decode(buf: Bytes) -> DResult<Self> {
        let mut d = Dec::new(buf);
        let cmd = match d.u8()? {
            0 => Cmd::Ops {
                stamp: codec::get_stamp(&mut d)?,
                now_ms: d.varint()?,
                ops: get_ops(&mut d)?,
            },
            1 => Cmd::Event {
                payload: d.bytes()?,
            },
            _ => return Err(DecodeError("cmd tag")),
        };
        if !d.is_empty() {
            return Err(DecodeError("trailing bytes"));
        }
        Ok(cmd)
    }
}

pub fn put_results(out: &mut Vec<u8>, results: &[OpResult]) {
    out.varint(results.len() as u64);
    for r in results {
        match r {
            OpResult::Set(SetReply { applied, old }) => {
                out.u8(0);
                out.u8(*applied as u8);
                put_opt_bytes(out, old);
            }
            OpResult::Int(i) => {
                out.u8(1);
                out.varint(zz(*i));
            }
            OpResult::Value(v) => {
                out.u8(2);
                put_opt_bytes(out, v);
            }
            OpResult::Err(e) => {
                out.u8(3);
                out.bytes(e.as_bytes());
            }
        }
    }
}

pub fn get_results(d: &mut Dec) -> DResult<Vec<OpResult>> {
    let n = d.varint()? as usize;
    if n > 1_000_000 {
        return Err(DecodeError("too many results"));
    }
    (0..n)
        .map(|_| {
            Ok(match d.u8()? {
                0 => OpResult::Set(SetReply {
                    applied: d.u8()? != 0,
                    old: get_opt_bytes(d)?,
                }),
                1 => OpResult::Int(unzz(d.varint()?)),
                2 => OpResult::Value(get_opt_bytes(d)?),
                3 => OpResult::Err(d.string()?),
                _ => return Err(DecodeError("result tag")),
            })
        })
        .collect()
}

impl Resp {
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        match self {
            Resp::Empty => out.u8(0),
            Resp::Ops(r) => {
                out.u8(1);
                put_results(&mut out, r);
            }
            Resp::Event(i) => {
                out.u8(2);
                out.varint(*i);
            }
        }
        out
    }

    pub fn decode(buf: Bytes) -> DResult<Self> {
        let mut d = Dec::new(buf);
        let r = match d.u8()? {
            0 => Resp::Empty,
            1 => Resp::Ops(get_results(&mut d)?),
            2 => Resp::Event(d.varint()?),
            _ => return Err(DecodeError("resp tag")),
        };
        if !d.is_empty() {
            return Err(DecodeError("trailing bytes"));
        }
        Ok(r)
    }
}

macro_rules! serde_via_codec {
    ($t:ty) => {
        impl Serialize for $t {
            fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
                s.serialize_bytes(&self.encode())
            }
        }

        impl<'de> Deserialize<'de> for $t {
            fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
                let raw: serde_bytes_buf::Buf = Deserialize::deserialize(d)?;
                <$t>::decode(Bytes::from(raw.0)).map_err(|e| D::Error::custom(e.to_string()))
            }
        }
    };
}

/// A minimal owned byte buffer for serde (avoids a `serde_bytes` dependency).
mod serde_bytes_buf {
    use serde::de::{self, Visitor};
    use std::fmt;

    pub struct Buf(pub Vec<u8>);

    impl<'de> serde::Deserialize<'de> for Buf {
        fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
            struct V;
            impl<'de> Visitor<'de> for V {
                type Value = Buf;
                fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
                    f.write_str("bytes")
                }
                fn visit_bytes<E: de::Error>(self, v: &[u8]) -> Result<Buf, E> {
                    Ok(Buf(v.to_vec()))
                }
                fn visit_byte_buf<E: de::Error>(self, v: Vec<u8>) -> Result<Buf, E> {
                    Ok(Buf(v))
                }
                fn visit_seq<A: de::SeqAccess<'de>>(self, mut seq: A) -> Result<Buf, A::Error> {
                    let mut v = Vec::new();
                    while let Some(b) = seq.next_element::<u8>()? {
                        v.push(b);
                    }
                    Ok(Buf(v))
                }
            }
            d.deserialize_byte_buf(V)
        }
    }
}

serde_via_codec!(Cmd);
serde_via_codec!(Resp);

#[cfg(test)]
mod tests {
    use super::*;
    use vkv_core::{Hlc, OriginId};

    #[test]
    fn roundtrip() {
        let stamp = Stamp::new(Hlc::new(1_800_000_000_000_000, 4), OriginId(77), 0);
        let cmd = Cmd::Ops {
            stamp,
            now_ms: 1_800_000_000_000,
            ops: vec![
                Op::Set {
                    key: "k".into(),
                    value: "v".into(),
                    opts: SetOpts::new().nx().px(100).get().scope(Scope::Cluster),
                },
                Op::Set {
                    key: "l".into(),
                    value: "me".into(),
                    opts: SetOpts::new().if_eq("me").ex(-1),
                },
                Op::Del {
                    keys: vec!["a".into(), "b".into()],
                },
                Op::GetDel { key: "t".into() },
                Op::DelIfEq {
                    key: "l".into(),
                    value: "me".into(),
                },
                Op::IncrBy {
                    key: "c".into(),
                    delta: i64::MIN,
                    scope: Scope::Node,
                },
                Op::DelPrefix {
                    prefix: "ap".into(),
                },
            ],
        };
        assert_eq!(Cmd::decode(cmd.encode().into()).unwrap(), cmd);
        let ev = Cmd::Event {
            payload: "{}".into(),
        };
        assert_eq!(Cmd::decode(ev.encode().into()).unwrap(), ev);
        let resp = Resp::Ops(vec![
            OpResult::Set(SetReply {
                applied: true,
                old: Some("x".into()),
            }),
            OpResult::Int(-5),
            OpResult::Value(None),
            OpResult::Err("ERR syntax error".into()),
        ]);
        assert_eq!(Resp::decode(resp.encode().into()).unwrap(), resp);
        // through serde (postcard), as openraft entries travel
        let bytes = postcard::to_stdvec(&cmd).unwrap();
        assert_eq!(postcard::from_bytes::<Cmd>(&bytes).unwrap(), cmd);
        let bytes = postcard::to_stdvec(&resp).unwrap();
        assert_eq!(postcard::from_bytes::<Resp>(&bytes).unwrap(), resp);
    }
}
