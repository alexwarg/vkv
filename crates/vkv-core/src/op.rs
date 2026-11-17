//! Keyspace operations as data: what Raft entries, the node facade and the RESP backend execute.

use crate::entry::{Effect, Scope};
use crate::keyspace::{
    Cond, ExpireCond, ExpireTime, GetEx, IncrEx, IncrExReply, SetOpts, SetReply, Writer,
};
use bytes::Bytes;

/// One write operation.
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
        pairs: Vec<(Bytes, Bytes)>,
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

/// The result of an [`Op`]. Errors are Valkey error replies as text.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OpResult {
    Set(SetReply),
    Int(i64),
    Value(Option<Bytes>),
    Err(String),
    IncrEx(IncrExReply),
}

impl Op {
    /// The key (or prefix) the operation is about, for scope routing; `Del` may have several.
    pub fn keys(&self) -> Vec<&Bytes> {
        match self {
            Op::Set { key, .. }
            | Op::GetDel { key }
            | Op::DelIfEq { key, .. }
            | Op::DelIfNe { key, .. }
            | Op::IncrBy { key, .. }
            | Op::Expire { key, .. }
            | Op::Persist { key }
            | Op::GetEx { key, .. }
            | Op::Append { key, .. }
            | Op::SetRange { key, .. }
            | Op::IncrByFloat { key, .. }
            | Op::IncrEx { key, .. } => vec![key],
            Op::Del { keys } => keys.iter().collect(),
            Op::MSet { pairs, .. } => pairs.iter().map(|(k, _)| k).collect(),
            Op::DelPrefix { prefix } => vec![prefix],
        }
    }

    /// Applies `f` to every key and value the operation carries (prefixes and `IFEQ` / `IFNE`
    /// values included). For a caller whose buffers are slices of something larger, such as a
    /// network read buffer, to give what gets stored an allocation of its own.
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
                Op::Set {
                    key: f(key),
                    value: f(value),
                    opts,
                }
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
                Op::MSet {
                    pairs: pairs.into_iter().map(|(k, v)| (f(k), f(v))).collect(),
                    opts,
                }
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
    pub fn execute(&self, op: Op) -> (OpResult, Vec<Effect>) {
        match op {
            Op::Set { key, value, opts } => match self.set(key, value, opts) {
                Ok(o) => (OpResult::Set(o.reply), o.effects),
                Err(e) => (OpResult::Err(e.to_string()), vec![]),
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
                Err(e) => (OpResult::Err(e.to_string()), vec![]),
            },
            Op::DelPrefix { prefix } => {
                let o = self.del_prefix(&prefix);
                (OpResult::Int(o.reply), o.effects)
            }
            Op::Expire { key, time, cond } => match self.expire(key, time, cond) {
                Ok(o) => (OpResult::Int(o.reply), o.effects),
                Err(e) => (OpResult::Err(e.to_string()), vec![]),
            },
            Op::Persist { key } => {
                let o = self.persist(key);
                (OpResult::Int(o.reply), o.effects)
            }
            Op::GetEx { key, opt } => match self.get_ex(key, opt) {
                Ok(o) => (OpResult::Value(o.reply), o.effects),
                Err(e) => (OpResult::Err(e.to_string()), vec![]),
            },
            Op::MSet { pairs, opts } => match self.mset(pairs, opts) {
                Ok(o) => (OpResult::Int(o.reply as i64), o.effects),
                Err(e) => (OpResult::Err(e.to_string()), vec![]),
            },
            Op::Append { key, value, scope } => match self.append(key, value, scope) {
                Ok(o) => (OpResult::Int(o.reply), o.effects),
                Err(e) => (OpResult::Err(e.to_string()), vec![]),
            },
            Op::SetRange {
                key,
                offset,
                value,
                scope,
            } => match self.set_range(key, offset, value, scope) {
                Ok(o) => (OpResult::Int(o.reply), o.effects),
                Err(e) => (OpResult::Err(e.to_string()), vec![]),
            },
            Op::IncrByFloat { key, incr, scope } => match self.incr_by_float(key, &incr, scope) {
                Ok(o) => (OpResult::Value(Some(o.reply)), o.effects),
                Err(e) => (OpResult::Err(e.to_string()), vec![]),
            },
            Op::IncrEx { key, args, scope } => match self.incr_ex(key, args, scope) {
                Ok(o) => (OpResult::IncrEx(o.reply), o.effects),
                Err(e) => (OpResult::Err(e.to_string()), vec![]),
            },
        }
    }
}
