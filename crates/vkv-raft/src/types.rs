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
use vkv_core::codec::{self, DResult, Dec, DecodeError, Enc};
use vkv_core::{
    Cond, ExpireCond, ExpireTime, Expiry, F64, GetEx, IncrEx, IncrExBy, IncrExReply, Scope,
    SetOpts, SetReply, Stamp,
};
pub use vkv_core::{Op, OpResult};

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
);

use openraft::type_config::alias as a;
pub type LogId = a::LogIdOf<TypeConfig>;
pub type Vote = a::VoteOf<TypeConfig>;
pub type Entry = a::EntryOf<TypeConfig>;
pub type EntryPayload = a::EntryPayloadOf<TypeConfig>;
pub type CommittedLeaderId = a::CommittedLeaderIdOf<TypeConfig>;
pub type StoredMembership = a::StoredMembershipOf<TypeConfig>;
pub type SnapshotMeta = a::SnapshotMetaOf<TypeConfig>;
pub type Snapshot = a::SnapshotOf<TypeConfig, std::io::Cursor<Vec<u8>>>;

impl fmt::Display for Cmd {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Cmd::Ops { ops, .. } => write!(f, "ops({})", ops.len()),
            Cmd::Event { global, .. } => write!(f, "event(global={global})"),
            Cmd::Remote { from, effects, .. } => write!(f, "remote({from}, {})", effects.len()),
            Cmd::Gc { .. } => f.write_str("gc"),
        }
    }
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
    /// An event for every member's subscribers; `global` ones also go to the
    /// other clusters.
    Event { payload: Bytes, global: bool },
    /// Effects and events from another cluster (multi-master), applied with LWW and CRDT
    /// rules on every member.
    Remote {
        from: String,
        effects: Vec<vkv_core::Effect>,
        events: Vec<Bytes>,
        /// The peer's log position after this (run id, next index), kept in the state so a new
        /// leader resumes the peer's log.
        resume: Option<(u64, u64)>,
    },
    /// Multi-master marker GC, the same on every member (`Keyspace::mm_gc`).
    Gc {
        boundary: Option<vkv_core::Hlc>,
        max_deleted: u64,
        timeout_us: u64,
        now_us: u64,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub enum Resp {
    #[default]
    Empty,
    Ops(Vec<OpResult>),
    /// The event's log index, its id for subscribers.
    Event(u64),
    Gc(vkv_core::GcStats),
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

fn put_opts(out: &mut (impl Enc + ?Sized), o: &SetOpts) {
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
    out.u8(u8::from(o.get));
    put_expiry(out, o.expiry);
    put_scope(out, o.scope);
}

fn get_opts(d: &mut Dec) -> DResult<SetOpts> {
    let cond = match d.u8()? {
        0 => Cond::Always,
        1 => Cond::Nx,
        2 => Cond::Xx,
        3 => Cond::IfEq(d.val()?),
        4 => Cond::IfNe(d.val()?),
        _ => return Err(DecodeError("cond")),
    };
    let get = d.u8()? != 0;
    let expiry = get_expiry(d)?;
    Ok(SetOpts {
        cond,
        get,
        expiry,
        scope: get_scope(d)?,
    })
}

fn put_opt_val(out: &mut (impl Enc + ?Sized), b: Option<&vkv_core::Val>) {
    match b {
        None => out.u8(0),
        Some(b) => {
            out.u8(1);
            out.bytes(b);
        }
    }
}

fn get_opt_val(d: &mut Dec) -> DResult<Option<vkv_core::Val>> {
    Ok(match d.u8()? {
        0 => None,
        1 => {
            let span = d.span()?;
            Some(vkv_core::Val::new(d.source(span)))
        }
        _ => return Err(DecodeError("option")),
    })
}

fn put_expiry(out: &mut (impl Enc + ?Sized), e: Expiry) {
    let (tag, v) = match e {
        Expiry::None => (0, 0),
        Expiry::Ex(v) => (1, v),
        Expiry::Px(v) => (2, v),
        Expiry::ExAt(v) => (3, v),
        Expiry::PxAt(v) => (4, v),
        Expiry::KeepTtl => (5, 0),
    };
    out.u8(tag);
    out.varint(codec::zz(v));
}

fn get_expiry(d: &mut Dec) -> DResult<Expiry> {
    let tag = d.u8()?;
    let v = codec::unzz(d.varint()?);
    Ok(match tag {
        0 => Expiry::None,
        1 => Expiry::Ex(v),
        2 => Expiry::Px(v),
        3 => Expiry::ExAt(v),
        4 => Expiry::PxAt(v),
        5 => Expiry::KeepTtl,
        _ => return Err(DecodeError("expiry")),
    })
}

/// An optional bound: a flag, then the value (zigzag varint, or the bits of an `f64`).
fn put_opt_u64(out: &mut (impl Enc + ?Sized), v: Option<u64>) {
    match v {
        None => out.u8(0),
        Some(v) => {
            out.u8(1);
            out.varint(v);
        }
    }
}

fn get_opt_u64(d: &mut Dec) -> DResult<Option<u64>> {
    Ok(match d.u8()? {
        0 => None,
        1 => Some(d.varint()?),
        _ => return Err(DecodeError("option")),
    })
}

fn put_increx(out: &mut (impl Enc + ?Sized), a: &IncrEx) {
    let flags =
        u8::from(a.nx) | u8::from(a.xx) << 1 | u8::from(a.enx) << 2 | u8::from(a.saturate) << 3;
    out.u8(flags);
    put_expiry(out, a.expiry);
    match a.by {
        IncrExBy::Int { by, lbound, ubound } => {
            out.u8(0);
            out.varint(codec::zz(by));
            put_opt_u64(out, lbound.map(codec::zz));
            put_opt_u64(out, ubound.map(codec::zz));
        }
        IncrExBy::Float { by, lbound, ubound } => {
            out.u8(1);
            out.varint(by.0.to_bits());
            put_opt_u64(out, lbound.map(|b| b.0.to_bits()));
            put_opt_u64(out, ubound.map(|b| b.0.to_bits()));
        }
    }
}

fn get_increx(d: &mut Dec) -> DResult<IncrEx> {
    let flags = d.u8()?;
    let expiry = get_expiry(d)?;
    let by = match d.u8()? {
        0 => IncrExBy::Int {
            by: codec::unzz(d.varint()?),
            lbound: get_opt_u64(d)?.map(codec::unzz),
            ubound: get_opt_u64(d)?.map(codec::unzz),
        },
        1 => {
            let f = |b: u64| F64(f64::from_bits(b));
            IncrExBy::Float {
                by: f(d.varint()?),
                lbound: get_opt_u64(d)?.map(f),
                ubound: get_opt_u64(d)?.map(f),
            }
        }
        _ => return Err(DecodeError("increx increment")),
    };
    Ok(IncrEx {
        nx: flags & 1 != 0,
        xx: flags & 2 != 0,
        enx: flags & 4 != 0,
        saturate: flags & 8 != 0,
        expiry,
        by,
    })
}

fn put_tagged_i64(out: &mut (impl Enc + ?Sized), tag: u8, v: i64) {
    out.u8(tag);
    out.varint(codec::zz(v));
}

fn put_expire_time(out: &mut (impl Enc + ?Sized), t: ExpireTime) {
    match t {
        ExpireTime::Ex(v) => put_tagged_i64(out, 0, v),
        ExpireTime::Px(v) => put_tagged_i64(out, 1, v),
        ExpireTime::ExAt(v) => put_tagged_i64(out, 2, v),
        ExpireTime::PxAt(v) => put_tagged_i64(out, 3, v),
    }
}

fn get_expire_time(d: &mut Dec) -> DResult<ExpireTime> {
    let tag = d.u8()?;
    let v = codec::unzz(d.varint()?);
    Ok(match tag {
        0 => ExpireTime::Ex(v),
        1 => ExpireTime::Px(v),
        2 => ExpireTime::ExAt(v),
        3 => ExpireTime::PxAt(v),
        _ => return Err(DecodeError("expire time")),
    })
}

fn put_expire_cond(out: &mut (impl Enc + ?Sized), c: ExpireCond) {
    out.u8(u8::from(c.nx) | u8::from(c.xx) << 1 | u8::from(c.gt) << 2 | u8::from(c.lt) << 3);
}

fn get_expire_cond(d: &mut Dec) -> DResult<ExpireCond> {
    let b = d.u8()?;
    if b > 0xf {
        return Err(DecodeError("expire cond"));
    }
    Ok(ExpireCond {
        nx: b & 1 != 0,
        xx: b & 2 != 0,
        gt: b & 4 != 0,
        lt: b & 8 != 0,
    })
}

fn put_getex(out: &mut (impl Enc + ?Sized), o: GetEx) {
    match o {
        GetEx::Keep => put_tagged_i64(out, 0, 0),
        GetEx::Persist => put_tagged_i64(out, 1, 0),
        GetEx::Ex(v) => put_tagged_i64(out, 2, v),
        GetEx::Px(v) => put_tagged_i64(out, 3, v),
        GetEx::ExAt(v) => put_tagged_i64(out, 4, v),
        GetEx::PxAt(v) => put_tagged_i64(out, 5, v),
    }
}

fn get_getex(d: &mut Dec) -> DResult<GetEx> {
    let tag = d.u8()?;
    let v = codec::unzz(d.varint()?);
    Ok(match tag {
        0 => GetEx::Keep,
        1 => GetEx::Persist,
        2 => GetEx::Ex(v),
        3 => GetEx::Px(v),
        4 => GetEx::ExAt(v),
        5 => GetEx::PxAt(v),
        _ => return Err(DecodeError("getex")),
    })
}

pub fn put_op(out: &mut (impl Enc + ?Sized), op: &Op) {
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
            out.varint(codec::zz(*delta));
            put_scope(out, *scope);
        }
        Op::DelPrefix { prefix } => {
            out.u8(5);
            out.bytes(prefix);
        }
        Op::DelIfNe { key, value } => {
            out.u8(6);
            out.bytes(key);
            out.bytes(value);
        }
        Op::Expire { key, time, cond } => {
            out.u8(7);
            out.bytes(key);
            put_expire_time(out, *time);
            put_expire_cond(out, *cond);
        }
        Op::Persist { key } => {
            out.u8(8);
            out.bytes(key);
        }
        Op::GetEx { key, opt } => {
            out.u8(9);
            out.bytes(key);
            put_getex(out, *opt);
        }
        Op::MSet { pairs, opts } => {
            out.u8(10);
            out.varint(pairs.len() as u64);
            for (k, v) in pairs {
                out.bytes(k);
                out.bytes(v);
            }
            put_opts(out, opts);
        }
        Op::Append { key, value, scope } => {
            out.u8(11);
            out.bytes(key);
            out.bytes(value);
            put_scope(out, *scope);
        }
        Op::SetRange {
            key,
            offset,
            value,
            scope,
        } => {
            out.u8(12);
            out.bytes(key);
            out.varint(codec::zz(*offset));
            out.bytes(value);
            put_scope(out, *scope);
        }
        Op::IncrByFloat { key, incr, scope } => {
            out.u8(13);
            out.bytes(key);
            out.bytes(incr);
            put_scope(out, *scope);
        }
        Op::IncrEx { key, args, scope } => {
            out.u8(14);
            out.bytes(key);
            put_increx(out, args);
            put_scope(out, *scope);
        }
    }
}

pub fn get_op(d: &mut Dec) -> DResult<Op> {
    Ok(match d.u8()? {
        0 => {
            let kv = d.kv()?;
            Op::Set {
                key: kv.to_key(),
                value: kv.val(),
                opts: get_opts(d)?,
            }
        }
        1 => {
            let n = d.count()?;
            if n > 1_000_000 {
                return Err(DecodeError("too many keys"));
            }
            Op::Del {
                keys: (0..n).map(|_| d.key()).collect::<DResult<_>>()?,
            }
        }
        2 => Op::GetDel { key: d.key()? },
        3 => {
            let kv = d.kv()?;
            Op::DelIfEq {
                key: kv.to_key(),
                value: kv.val(),
            }
        }
        4 => Op::IncrBy {
            key: d.key()?,
            delta: codec::unzz(d.varint()?),
            scope: get_scope(d)?,
        },
        5 => Op::DelPrefix { prefix: d.key()? },
        6 => {
            let kv = d.kv()?;
            Op::DelIfNe {
                key: kv.to_key(),
                value: kv.val(),
            }
        }
        7 => Op::Expire {
            key: d.key()?,
            time: get_expire_time(d)?,
            cond: get_expire_cond(d)?,
        },
        8 => Op::Persist { key: d.key()? },
        9 => Op::GetEx {
            key: d.key()?,
            opt: get_getex(d)?,
        },
        10 => {
            let n = d.count()?;
            if n > 1_000_000 {
                return Err(DecodeError("too many keys"));
            }
            let pairs = (0..n)
                .map(|_| d.kv().map(|kv| (kv.to_key(), kv.val())))
                .collect::<DResult<_>>()?;
            Op::MSet {
                pairs,
                opts: get_opts(d)?,
            }
        }
        11 => {
            let kv = d.kv()?;
            Op::Append {
                key: kv.to_key(),
                value: kv.val(),
                scope: get_scope(d)?,
            }
        }
        12 => Op::SetRange {
            key: d.key()?,
            offset: codec::unzz(d.varint()?),
            value: d.val()?,
            scope: get_scope(d)?,
        },
        13 => Op::IncrByFloat {
            key: d.key()?,
            incr: d.val()?,
            scope: get_scope(d)?,
        },
        14 => Op::IncrEx {
            key: d.key()?,
            args: get_increx(d)?,
            scope: get_scope(d)?,
        },
        _ => return Err(DecodeError("op tag")),
    })
}

/// A coarse upper bound of an operation's encoding ([`codec::bound`]): its byte strings and an
/// allowance for the rest.
pub fn op_bound(op: &Op) -> usize {
    use codec::bound::{ITEM, bytes};
    let cond = |opts: &SetOpts| match &opts.cond {
        Cond::IfEq(v) | Cond::IfNe(v) => bytes(v),
        _ => 0,
    };
    ITEM + match op {
        Op::Set { key, value, opts } => bytes(key) + bytes(value) + cond(opts),
        Op::MSet { pairs, opts } => {
            pairs
                .iter()
                .map(|(k, v)| bytes(k) + bytes(v))
                .sum::<usize>()
                + cond(opts)
        }
        Op::Del { keys } => keys.iter().map(|k| bytes(k)).sum(),
        Op::DelIfEq { key, value }
        | Op::DelIfNe { key, value }
        | Op::Append { key, value, .. }
        | Op::SetRange { key, value, .. }
        | Op::IncrByFloat {
            key, incr: value, ..
        } => bytes(key) + bytes(value),
        Op::GetDel { key }
        | Op::IncrBy { key, .. }
        | Op::DelPrefix { prefix: key }
        | Op::Expire { key, .. }
        | Op::Persist { key }
        | Op::GetEx { key, .. }
        | Op::IncrEx { key, .. } => bytes(key),
    }
}

/// A coarse upper bound of the encoding of `ops`.
pub fn ops_bound(ops: &[Op]) -> usize {
    codec::bound::STRING + ops.iter().map(op_bound).sum::<usize>()
}

pub fn put_ops(out: &mut (impl Enc + ?Sized), ops: &[Op]) {
    out.varint(ops.len() as u64);
    for op in ops {
        put_op(out, op);
    }
}

pub fn get_ops(d: &mut Dec) -> DResult<Vec<Op>> {
    let n = d.count()?;
    if n > 1_000_000 {
        return Err(DecodeError("too many ops"));
    }
    (0..n).map(|_| get_op(d)).collect()
}

impl Cmd {
    /// A coarse upper bound of the encoding ([`codec::bound`]), without encoding it.
    pub fn size_bound(&self) -> usize {
        use codec::bound::{ITEM, STRING, bytes, effect};
        match self {
            Cmd::Ops { ops, .. } => ITEM + ops_bound(ops),
            Cmd::Event { payload, .. } => ITEM + bytes(payload),
            Cmd::Remote {
                from,
                effects,
                events,
                ..
            } => {
                ITEM + bytes(from.as_bytes())
                    + STRING
                    + effects.iter().map(effect).sum::<usize>()
                    + STRING
                    + events.iter().map(|e| bytes(e)).sum::<usize>()
            }
            Cmd::Gc { .. } => ITEM,
        }
    }

    /// The encoding, in a buffer sized by [`Self::size_bound`].
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(self.size_bound());
        self.encode_into(&mut out);
        out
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
            Cmd::Ops { stamp, now_ms, ops } => {
                out.u8(0);
                codec::put_stamp(out, *stamp);
                out.varint(*now_ms);
                put_ops(out, ops);
            }
            Cmd::Event { payload, global } => {
                out.u8(1);
                out.bytes(payload);
                out.u8(u8::from(*global));
            }
            Cmd::Remote {
                from,
                effects,
                events,
                resume,
            } => {
                out.u8(2);
                out.bytes(from.as_bytes());
                match resume {
                    None => out.u8(0),
                    Some((run, next)) => {
                        out.u8(1);
                        out.varint(*run);
                        out.varint(*next);
                    }
                }
                out.varint(effects.len() as u64);
                for e in effects {
                    codec::put_effect(out, e);
                }
                out.varint(events.len() as u64);
                for e in events {
                    out.bytes(e);
                }
            }
            Cmd::Gc {
                boundary,
                max_deleted,
                timeout_us,
                now_us,
            } => {
                out.u8(3);
                match boundary {
                    None => out.u8(0),
                    Some(b) => {
                        out.u8(1);
                        codec::put_hlc(out, *b);
                    }
                }
                out.varint(*max_deleted);
                out.varint(*timeout_us);
                out.varint(*now_us);
            }
        }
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
                global: d.u8()? != 0,
            },
            2 => {
                let from = d.string()?;
                let resume = match d.u8()? {
                    0 => None,
                    1 => Some((d.varint()?, d.varint()?)),
                    _ => return Err(DecodeError("option")),
                };
                let n = d.count()?;
                if n > 10_000_000 {
                    return Err(DecodeError("too many effects"));
                }
                let effects = (0..n)
                    .map(|_| codec::get_effect(&mut d))
                    .collect::<DResult<_>>()?;
                let n = d.count()?;
                if n > 10_000_000 {
                    return Err(DecodeError("too many events"));
                }
                let events = (0..n).map(|_| d.bytes()).collect::<DResult<_>>()?;
                Cmd::Remote {
                    from,
                    effects,
                    events,
                    resume,
                }
            }
            3 => {
                let boundary = match d.u8()? {
                    0 => None,
                    1 => Some(codec::get_hlc(&mut d)?),
                    _ => return Err(DecodeError("option")),
                };
                Cmd::Gc {
                    boundary,
                    max_deleted: d.varint()?,
                    timeout_us: d.varint()?,
                    now_us: d.varint()?,
                }
            }
            _ => return Err(DecodeError("cmd tag")),
        };
        if !d.is_empty() {
            return Err(DecodeError("trailing bytes"));
        }
        Ok(cmd)
    }
}

pub fn put_results(out: &mut (impl Enc + ?Sized), results: &[OpResult]) {
    out.varint(results.len() as u64);
    for r in results {
        match r {
            OpResult::Set(SetReply { applied, old }) => {
                out.u8(0);
                out.u8(u8::from(*applied));
                put_opt_val(out, old.as_ref());
            }
            OpResult::Int(i) => {
                out.u8(1);
                out.varint(codec::zz(*i));
            }
            OpResult::Value(v) => {
                out.u8(2);
                put_opt_val(out, v.as_ref());
            }
            OpResult::Err(e) => {
                out.u8(3);
                out.bytes(e.as_bytes());
            }
            OpResult::IncrEx(IncrExReply::Int { value, applied }) => {
                out.u8(4);
                out.varint(codec::zz(*value));
                out.varint(codec::zz(*applied));
            }
            OpResult::IncrEx(IncrExReply::Float { value, applied }) => {
                out.u8(5);
                out.bytes(value);
                out.bytes(applied);
            }
        }
    }
}

pub fn get_results(d: &mut Dec) -> DResult<Vec<OpResult>> {
    let n = d.count()?;
    if n > 1_000_000 {
        return Err(DecodeError("too many results"));
    }
    (0..n)
        .map(|_| {
            Ok(match d.u8()? {
                0 => OpResult::Set(SetReply {
                    applied: d.u8()? != 0,
                    old: get_opt_val(d)?,
                }),
                1 => OpResult::Int(codec::unzz(d.varint()?)),
                2 => OpResult::Value(get_opt_val(d)?),
                3 => OpResult::Err(d.string()?),
                4 => OpResult::IncrEx(IncrExReply::Int {
                    value: codec::unzz(d.varint()?),
                    applied: codec::unzz(d.varint()?),
                }),
                5 => OpResult::IncrEx(IncrExReply::Float {
                    value: d.bytes()?,
                    applied: d.bytes()?,
                }),
                _ => return Err(DecodeError("result tag")),
            })
        })
        .collect()
}

impl Resp {
    /// A coarse upper bound of the encoding ([`codec::bound`]), without encoding it.
    pub fn size_bound(&self) -> usize {
        use codec::bound::{ITEM, STRING, bytes};
        match self {
            Resp::Ops(results) => {
                STRING
                    + results
                        .iter()
                        .map(|r| {
                            ITEM + match r {
                                OpResult::Set(SetReply { old: Some(v), .. })
                                | OpResult::Value(Some(v)) => bytes(v),
                                OpResult::Err(e) => bytes(e.as_bytes()),
                                OpResult::IncrEx(IncrExReply::Float { value, applied }) => {
                                    bytes(value) + bytes(applied)
                                }
                                _ => 0,
                            }
                        })
                        .sum::<usize>()
            }
            Resp::Empty | Resp::Event(_) | Resp::Gc(_) => ITEM,
        }
    }

    /// The encoding, in a buffer sized by [`Self::size_bound`].
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(self.size_bound());
        self.encode_into(&mut out);
        out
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
            Resp::Empty => out.u8(0),
            Resp::Ops(r) => {
                out.u8(1);
                put_results(out, r);
            }
            Resp::Event(i) => {
                out.u8(2);
                out.varint(*i);
            }
            Resp::Gc(st) => {
                out.u8(3);
                out.varint(st.acked as u64);
                out.varint(st.limit as u64);
                out.varint(st.timeout as u64);
                match st.unacked_floor {
                    None => out.u8(0),
                    Some(h) => {
                        out.u8(1);
                        codec::put_hlc(out, h);
                    }
                }
            }
        }
    }

    pub fn decode(buf: Bytes) -> DResult<Self> {
        let mut d = Dec::new(buf);
        let r = match d.u8()? {
            0 => Resp::Empty,
            1 => Resp::Ops(get_results(&mut d)?),
            2 => Resp::Event(d.varint()?),
            3 => {
                let (acked, limit, timeout) = (d.count()?, d.count()?, d.count()?);
                let unacked_floor = match d.u8()? {
                    0 => None,
                    1 => Some(codec::get_hlc(&mut d)?),
                    _ => return Err(DecodeError("option")),
                };
                Resp::Gc(vkv_core::GcStats {
                    acked,
                    limit,
                    timeout,
                    unacked_floor,
                })
            }
            _ => return Err(DecodeError("resp tag")),
        };
        if !d.is_empty() {
            return Err(DecodeError("trailing bytes"));
        }
        Ok(r)
    }
}

/// The largest scratch buffer a thread keeps.
const SCRATCH_MAX: usize = 1 << 20;

/// Encodes with `encode` into a buffer kept per thread and hands the bytes to `then`: serde
/// takes a byte string only whole, so the encoding is made before it is copied into the
/// output. The buffer grows only past the largest encoding so far: no allocation and no
/// counting pass for the others.
pub(crate) fn with_scratch<R>(
    encode: impl FnOnce(&mut Vec<u8>),
    then: impl FnOnce(&[u8]) -> R,
) -> R {
    thread_local! {
        static SCRATCH: std::cell::Cell<Vec<u8>> = const { std::cell::Cell::new(Vec::new()) };
    }
    // taken out, so a nested use finds an empty one instead of a borrowed one
    let mut buf = SCRATCH.take();
    buf.clear();
    encode(&mut buf);
    let r = then(&buf);
    if buf.capacity() <= SCRATCH_MAX {
        SCRATCH.set(buf);
    }
    r
}

/// A coarse upper bound of an entry in postcard: its command's bound plus room for the log id
/// and the tags. Sizes the buffers it is serialized into, so they do not grow.
pub fn entry_size_hint(e: &Entry) -> usize {
    48 + match &e.payload {
        EntryPayload::Normal(cmd) => cmd.size_bound() + 8,
        EntryPayload::Membership(_) => 256,
        EntryPayload::Blank => 0,
    }
}

macro_rules! serde_via_codec {
    ($t:ty) => {
        impl Serialize for $t {
            fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
                with_scratch(
                    |buf| self.encode_into(buf),
                    |bytes| s.serialize_bytes(bytes),
                )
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

    pub(super) struct Buf(pub Vec<u8>);

    impl<'de> serde::Deserialize<'de> for Buf {
        fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
            struct V;
            impl<'de> Visitor<'de> for V {
                type Value = Buf;
                fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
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
                Op::DelIfNe {
                    key: "l".into(),
                    value: "other".into(),
                },
                Op::Expire {
                    key: "e".into(),
                    time: ExpireTime::Px(-5),
                    cond: ExpireCond {
                        xx: true,
                        lt: true,
                        ..ExpireCond::default()
                    },
                },
                Op::Persist { key: "p".into() },
                Op::GetEx {
                    key: "g".into(),
                    opt: GetEx::ExAt(9),
                },
                Op::MSet {
                    pairs: vec![("a".into(), "1".into()), ("b".into(), "2".into())],
                    opts: SetOpts::new().nx().ex(3).scope(Scope::Cluster),
                },
                Op::Append {
                    key: "a".into(),
                    value: "tail".into(),
                    scope: Scope::Cluster,
                },
                Op::SetRange {
                    key: "r".into(),
                    offset: -3,
                    value: "mid".into(),
                    scope: Scope::Node,
                },
                Op::IncrByFloat {
                    key: "f".into(),
                    incr: "-1.5e3".into(),
                    scope: Scope::Global,
                },
                Op::IncrEx {
                    key: "i".into(),
                    args: IncrEx::default(),
                    scope: Scope::Global,
                },
                Op::IncrEx {
                    key: "i".into(),
                    args: IncrEx {
                        nx: true,
                        expiry: Expiry::Px(1500),
                        enx: true,
                        by: IncrExBy::Int {
                            by: -7,
                            lbound: Some(i64::MIN),
                            ubound: None,
                        },
                        saturate: true,
                        ..IncrEx::default()
                    },
                    scope: Scope::Node,
                },
                Op::IncrEx {
                    key: "i".into(),
                    args: IncrEx {
                        xx: true,
                        expiry: Expiry::None,
                        by: IncrExBy::Float {
                            by: F64(-0.1),
                            lbound: None,
                            ubound: Some(F64(f64::MAX)),
                        },
                        ..IncrEx::default()
                    },
                    scope: Scope::Global,
                },
            ],
        };
        assert_eq!(Cmd::decode(cmd.encode().into()).unwrap(), cmd);
        assert_eq!(cmd.encoded_len(), cmd.encode().len());
        assert!(cmd.size_bound() >= cmd.encode().len(), "{cmd:?}");
        let ev = Cmd::Event {
            payload: "{}".into(),
            global: true,
        };
        assert_eq!(Cmd::decode(ev.encode().into()).unwrap(), ev);
        assert_eq!(ev.encoded_len(), ev.encode().len());
        assert!(ev.size_bound() >= ev.encode().len(), "{ev:?}");
        let remote = Cmd::Remote {
            from: "us".into(),
            effects: vec![vkv_core::Effect {
                key: "k".into(),
                scope: Scope::Global,
                op: vkv_core::EffectOp::Del { stamp },
            }],
            events: vec!["e".into()],
            resume: Some((7, 9)),
        };
        assert_eq!(Cmd::decode(remote.encode().into()).unwrap(), remote);
        assert_eq!(remote.encoded_len(), remote.encode().len());
        assert!(remote.size_bound() >= remote.encode().len(), "{remote:?}");
        let gc = Cmd::Gc {
            boundary: Some(Hlc::new(5, 0)),
            max_deleted: 9,
            timeout_us: 7,
            now_us: 3,
        };
        assert_eq!(Cmd::decode(gc.encode().into()).unwrap(), gc);
        assert_eq!(gc.encoded_len(), gc.encode().len());
        assert!(gc.size_bound() >= gc.encode().len(), "{gc:?}");
        let r = Resp::Gc(vkv_core::GcStats {
            acked: 1,
            limit: 2,
            timeout: 3,
            unacked_floor: Some(Hlc::new(4, 4)),
        });
        assert_eq!(Resp::decode(r.encode().into()).unwrap(), r);
        assert_eq!(r.encoded_len(), r.encode().len());
        assert!(r.size_bound() >= r.encode().len(), "{r:?}");
        assert_eq!(Cmd::decode(ev.encode().into()).unwrap(), ev);
        assert_eq!(ev.encoded_len(), ev.encode().len());
        assert!(ev.size_bound() >= ev.encode().len(), "{ev:?}");
        let resp = Resp::Ops(vec![
            OpResult::Set(SetReply {
                applied: true,
                old: Some("x".into()),
            }),
            OpResult::Int(-5),
            OpResult::Value(None),
            OpResult::Err("ERR syntax error".into()),
            OpResult::IncrEx(IncrExReply::Int {
                value: i64::MIN,
                applied: -3,
            }),
            OpResult::IncrEx(IncrExReply::Float {
                value: "10.5".into(),
                applied: "0".into(),
            }),
        ]);
        assert_eq!(Resp::decode(resp.encode().into()).unwrap(), resp);
        assert_eq!(resp.encoded_len(), resp.encode().len());
        assert!(resp.size_bound() >= resp.encode().len(), "{resp:?}");
        // through serde (postcard), as openraft entries travel
        // serialized from the thread's scratch buffer: a byte string of the encoding, as
        // before (postcard writes a `Vec<u8>` the same way)
        let bytes = postcard::to_stdvec(&cmd).unwrap();
        assert_eq!(bytes, postcard::to_stdvec(&cmd.encode()).unwrap());
        assert_eq!(postcard::from_bytes::<Cmd>(&bytes).unwrap(), cmd);
        let bytes = postcard::to_stdvec(&resp).unwrap();
        assert_eq!(bytes, postcard::to_stdvec(&resp.encode()).unwrap());
        assert_eq!(postcard::from_bytes::<Resp>(&bytes).unwrap(), resp);
        // the scratch buffer kept by the first serialization takes a smaller one
        let small = Cmd::Event {
            payload: Bytes::from_static(b"e"),
            global: false,
        };
        let bytes = postcard::to_stdvec(&small).unwrap();
        assert_eq!(bytes, postcard::to_stdvec(&small.encode()).unwrap());
    }
}
