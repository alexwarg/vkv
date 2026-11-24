//! Keyspace operations as data: what Raft entries, the node facade and the RESP backend execute.

use crate::block::{Key, Kv, Source, Val};
use crate::entry::{Effects, Scope};
use crate::keyspace::{
    Cond, ExpireCond, ExpireTime, GetEx, IncrEx, IncrExReply, SetOpts, SetReply, Writer,
};
use bytes::Bytes;

/// One write operation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Op {
    /// Key and value are handles on one block, as [`Op::set`] makes them: stored as it is.
    Set {
        key: Key,
        value: Val,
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
    /// `DELEX key IFNE value`
    DelIfNe {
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
    /// `EXPIRE` / `PEXPIRE` / `EXPIREAT` / `PEXPIREAT`: replies `Int`.
    Expire {
        key: Bytes,
        time: ExpireTime,
        cond: ExpireCond,
    },
    /// `PERSIST`: replies `Int`.
    Persist {
        key: Bytes,
    },
    /// `GETEX` with an option: replies `Value`.
    GetEx {
        key: Bytes,
        opt: GetEx,
    },
    /// `MSET` / `MSETNX` / `MSETEX` (`opts`: `NX` / `XX`, expiry, scope): replies `Int`, `1`
    /// if the pairs were set.
    MSet {
        pairs: Vec<(Key, Val)>,
        opts: SetOpts,
    },
    /// `APPEND`: replies `Int`, the new length.
    Append {
        key: Bytes,
        value: Bytes,
        scope: Scope,
    },
    /// `SETRANGE`: replies `Int`, the new length.
    SetRange {
        key: Bytes,
        offset: i64,
        value: Bytes,
        scope: Scope,
    },
    /// `INCRBYFLOAT`: replies `Value`, the new value. The increment as given, parsed on apply.
    IncrByFloat {
        key: Bytes,
        incr: Bytes,
        scope: Scope,
    },
    /// `INCREX`: replies `IncrEx`.
    IncrEx {
        key: Bytes,
        args: IncrEx,
        scope: Scope,
    },
}

/// The keys of an [`Op`] ([`Op::keys`]), without allocating.
#[derive(Debug, Clone)]
pub enum Keys<'a> {
    One(Option<&'a [u8]>),
    Many(std::slice::Iter<'a, Bytes>),
    Pairs(std::slice::Iter<'a, (Key, Val)>),
}

impl<'a> Iterator for Keys<'a> {
    type Item = &'a [u8];

    fn next(&mut self) -> Option<&'a [u8]> {
        match self {
            Keys::One(k) => k.take(),
            Keys::Many(it) => it.next().map(|k| &k[..]),
            Keys::Pairs(it) => it.next().map(|(k, _)| &k[..]),
        }
    }
}

/// The result of an [`Op`]. Errors are Valkey error replies as text.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OpResult {
    Set(SetReply),
    Int(i64),
    Value(Option<Val>),
    Err(String),
    IncrEx(IncrExReply),
}

/// A key and a value as handles on one block ([`Kv::new`]).
fn pair<'v>(key: impl AsRef<[u8]>, value: impl Into<Source<'v>>) -> (Key, Val) {
    let kv = Kv::new(key.as_ref(), value);
    (kv.to_key(), kv.val())
}

impl Op {
    /// `SET`: key and value in one block ([`Kv::new`]).
    pub fn set<'v>(key: impl AsRef<[u8]>, value: impl Into<Source<'v>>, opts: SetOpts) -> Op {
        let (key, value) = pair(key, value);
        Op::Set { key, value, opts }
    }

    /// `MSET`: each pair in one block.
    pub fn mset<'v, K: AsRef<[u8]>, V: Into<Source<'v>>>(
        pairs: impl IntoIterator<Item = (K, V)>,
        opts: SetOpts,
    ) -> Op {
        let pairs = pairs.into_iter().map(|(k, v)| pair(k, v)).collect();
        Op::MSet { pairs, opts }
    }

    /// The keys (or prefix) the operation is about, for scope routing; `Del` and `MSet` may
    /// have several.
    pub fn keys(&self) -> Keys<'_> {
        match self {
            Op::GetDel { key }
            | Op::DelIfEq { key, .. }
            | Op::DelIfNe { key, .. }
            | Op::IncrBy { key, .. }
            | Op::Expire { key, .. }
            | Op::Persist { key }
            | Op::GetEx { key, .. }
            | Op::Append { key, .. }
            | Op::SetRange { key, .. }
            | Op::IncrByFloat { key, .. }
            | Op::IncrEx { key, .. }
            | Op::DelPrefix { prefix: key } => Keys::One(Some(key)),
            Op::Set { key, .. } => Keys::One(Some(key)),
            Op::Del { keys } => Keys::Many(keys.iter()),
            Op::MSet { pairs, .. } => Keys::Pairs(pairs.iter()),
        }
    }

    /// Applies `f` to every key and value the operation carries as `Bytes` (prefixes and
    /// `IFEQ` / `IFNE` values included). For a caller whose buffers are slices of something
    /// larger, such as a network read buffer, to give what gets stored an allocation of its
    /// own. The blocks of `Set` and `MSet` hold their own copies already (unless made from a
    /// large `Bytes`, which they keep: make them from an exactly sized one).
    pub fn map_data(self, mut f: impl FnMut(Bytes) -> Bytes) -> Op {
        fn cond(c: Cond, f: &mut impl FnMut(Bytes) -> Bytes) -> Cond {
            match c {
                Cond::IfEq(v) => Cond::IfEq(f(v)),
                Cond::IfNe(v) => Cond::IfNe(f(v)),
                other => other,
            }
        }
        match self {
            Op::Set {
                key,
                value,
                mut opts,
            } => {
                opts.cond = cond(opts.cond, &mut f);
                Op::Set { key, value, opts }
            }
            Op::Del { keys } => Op::Del {
                keys: keys.into_iter().map(f).collect(),
            },
            Op::GetDel { key } => Op::GetDel { key: f(key) },
            Op::DelIfEq { key, value } => Op::DelIfEq {
                key: f(key),
                value: f(value),
            },
            Op::DelIfNe { key, value } => Op::DelIfNe {
                key: f(key),
                value: f(value),
            },
            Op::IncrBy { key, delta, scope } => Op::IncrBy {
                key: f(key),
                delta,
                scope,
            },
            Op::DelPrefix { prefix } => Op::DelPrefix { prefix: f(prefix) },
            Op::Expire { key, time, cond } => Op::Expire {
                key: f(key),
                time,
                cond,
            },
            Op::Persist { key } => Op::Persist { key: f(key) },
            Op::GetEx { key, opt } => Op::GetEx { key: f(key), opt },
            Op::MSet { pairs, mut opts } => {
                opts.cond = cond(opts.cond, &mut f);
                Op::MSet { pairs, opts }
            }
            Op::Append { key, value, scope } => Op::Append {
                key: f(key),
                value: f(value),
                scope,
            },
            Op::SetRange {
                key,
                offset,
                value,
                scope,
            } => Op::SetRange {
                key: f(key),
                offset,
                value: f(value),
                scope,
            },
            Op::IncrByFloat { key, incr, scope } => Op::IncrByFloat {
                key: f(key),
                incr: f(incr),
                scope,
            },
            Op::IncrEx { key, args, scope } => Op::IncrEx {
                key: f(key),
                args,
                scope,
            },
        }
    }

    /// Sets the scope a new entry gets (sets and counters).
    pub fn with_scope(mut self, scope: Scope) -> Self {
        match &mut self {
            Op::Set { opts, .. } | Op::MSet { opts, .. } => opts.scope = scope,
            Op::IncrBy { scope: s, .. }
            | Op::Append { scope: s, .. }
            | Op::SetRange { scope: s, .. }
            | Op::IncrByFloat { scope: s, .. }
            | Op::IncrEx { scope: s, .. } => *s = scope,
            _ => {}
        }
        self
    }
}

impl Writer<'_> {
    /// Executes one operation: its result and the effects to replicate.
    pub fn execute(&self, op: Op) -> (OpResult, Effects) {
        match op {
            Op::Set { key, value, opts } => match self.set_kv(Kv::join(&key, &value), opts) {
                Ok(o) => (OpResult::Set(o.reply), o.effects),
                Err(e) => (OpResult::Err(e.to_string()), Effects::new()),
            },
            Op::Del { keys } => {
                let o = self.del(&keys);
                (OpResult::Int(o.reply), o.effects)
            }
            Op::GetDel { key } => {
                let o = self.get_del(key);
                (OpResult::Value(o.reply), o.effects)
            }
            Op::DelIfEq { key, value } => {
                let o = self.del_if_eq(key, &value);
                (OpResult::Int(o.reply), o.effects)
            }
            Op::DelIfNe { key, value } => {
                let o = self.del_if_ne(key, &value);
                (OpResult::Int(o.reply), o.effects)
            }
            Op::IncrBy { key, delta, scope } => match self.incr_by_scoped(key, delta, scope) {
                Ok(o) => (OpResult::Int(o.reply), o.effects),
                Err(e) => (OpResult::Err(e.to_string()), Effects::new()),
            },
            Op::DelPrefix { prefix } => {
                let o = self.del_prefix(&prefix);
                (OpResult::Int(o.reply), o.effects)
            }
            Op::Expire { key, time, cond } => match self.expire(key, time, cond) {
                Ok(o) => (OpResult::Int(o.reply), o.effects),
                Err(e) => (OpResult::Err(e.to_string()), Effects::new()),
            },
            Op::Persist { key } => {
                let o = self.persist(key);
                (OpResult::Int(o.reply), o.effects)
            }
            Op::GetEx { key, opt } => match self.get_ex(key, opt) {
                Ok(o) => (OpResult::Value(o.reply), o.effects),
                Err(e) => (OpResult::Err(e.to_string()), Effects::new()),
            },
            Op::MSet { pairs, opts } => {
                match self.mset(pairs.iter().map(|(k, v)| Kv::join(k, v)).collect(), opts) {
                    Ok(o) => (OpResult::Int(o.reply as i64), o.effects),
                    Err(e) => (OpResult::Err(e.to_string()), Effects::new()),
                }
            }
            Op::Append { key, value, scope } => match self.append(key, value, scope) {
                Ok(o) => (OpResult::Int(o.reply), o.effects),
                Err(e) => (OpResult::Err(e.to_string()), Effects::new()),
            },
            Op::SetRange {
                key,
                offset,
                value,
                scope,
            } => match self.set_range(key, offset, value, scope) {
                Ok(o) => (OpResult::Int(o.reply), o.effects),
                Err(e) => (OpResult::Err(e.to_string()), Effects::new()),
            },
            Op::IncrByFloat { key, incr, scope } => match self.incr_by_float(key, &incr, scope) {
                Ok(o) => (OpResult::Value(Some(Val::from(o.reply))), o.effects),
                Err(e) => (OpResult::Err(e.to_string()), Effects::new()),
            },
            Op::IncrEx { key, args, scope } => match self.incr_ex(key, args, scope) {
                Ok(o) => (OpResult::IncrEx(o.reply), o.effects),
                Err(e) => (OpResult::Err(e.to_string()), Effects::new()),
            },
        }
    }
}
