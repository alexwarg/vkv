//! Command dispatcher over argv, with Valkey 9 argument parsing, replies and errors.
//!
//! Used by the RESP listener and by the differential tests against Valkey.

use bytes::Bytes;
use vkv_core::Error;
use vkv_core::IncrExReply;
use vkv_core::block::Source;
use vkv_core::keyspace::parse_i64;
use vkv_core::{
    Cond, ExpireCond, ExpireTime, Expiry, F64, GetEx, IncrEx, IncrExBy, Keyspace, SetOpts,
};
use vkv_core::{Key, Kv, Val};
use vkv_core::{Op, OpResult};

/// The bytes of a bulk reply: a buffer, or a handle on a stored block (written from there,
/// not copied). Compared as bytes.
#[derive(Debug, Clone)]
pub enum Bulk {
    Bytes(Bytes),
    Val(Val),
    Key(Key),
}

impl std::ops::Deref for Bulk {
    type Target = [u8];

    fn deref(&self) -> &[u8] {
        match self {
            Bulk::Bytes(b) => b,
            Bulk::Val(v) => v,
            Bulk::Key(k) => k,
        }
    }
}

impl PartialEq for Bulk {
    fn eq(&self, other: &Self) -> bool {
        **self == **other
    }
}

impl Eq for Bulk {}

impl From<Bytes> for Bulk {
    fn from(b: Bytes) -> Self {
        Bulk::Bytes(b)
    }
}

impl From<Val> for Bulk {
    fn from(v: Val) -> Self {
        Bulk::Val(v)
    }
}

impl From<Key> for Bulk {
    fn from(k: Key) -> Self {
        Bulk::Key(k)
    }
}

/// A reply, mirroring the RESP2 types.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Reply {
    Ok,
    Simple(String),
    Nil,
    Bulk(Bulk),
    Int(i64),
    Array(Vec<Reply>),
    Error(String),
}

impl From<Error> for Reply {
    fn from(e: Error) -> Self {
        Reply::Error(e.to_string())
    }
}

impl Reply {
    pub fn bulk(b: impl Into<Bulk>) -> Self {
        Reply::Bulk(b.into())
    }
}

impl<T: Into<Bulk>> From<Option<T>> for Reply {
    fn from(v: Option<T>) -> Self {
        v.map_or(Reply::Nil, Reply::bulk)
    }
}

/// The result of one command.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Executed {
    pub reply: Reply,
    pub effects: vkv_core::Effects,
}

impl From<Reply> for Executed {
    fn from(reply: Reply) -> Self {
        Executed {
            reply,
            effects: vkv_core::Effects::new(),
        }
    }
}

/// `(name, arity)` with Valkey's convention: negative = at least `-arity` arguments.
const COMMANDS: &[(&str, i32)] = &[
    ("get", 2),
    ("set", -3),
    ("getdel", 2),
    ("setex", 4),
    ("psetex", 4),
    ("setnx", 3),
    ("getset", 3),
    ("mget", -2),
    ("del", -2),
    ("unlink", -2),
    ("exists", -2),
    ("delifeq", 3),
    ("delex", 4),
    ("incr", 2),
    ("decr", 2),
    ("incrby", 3),
    ("decrby", 3),
    ("ttl", 2),
    ("pttl", 2),
    ("pexpiretime", 2),
    ("expiretime", 2),
    ("expire", -3),
    ("pexpire", -3),
    ("expireat", -3),
    ("pexpireat", -3),
    ("persist", 2),
    ("getex", -2),
    ("touch", -2),
    ("mset", -3),
    ("msetnx", -3),
    ("msetex", -4),
    ("strlen", 2),
    ("getrange", 4),
    ("substr", 4),
    ("lcs", -3),
    ("append", 3),
    ("setrange", 4),
    ("incrbyfloat", 3),
    ("increx", -2),
    ("scan", -2),
    ("keys", 2),
    ("dbsize", 1),
    ("flushdb", -1),
    ("ping", -1),
];

/// A count or length as an integer reply.
pub(crate) fn int(n: usize) -> Reply {
    Reply::Int(i64::try_from(n).unwrap_or(i64::MAX))
}

/// Whether `argc` arguments fit `arity` (Valkey's: `-n` means at least `n`).
fn arity_ok(arity: i32, argc: usize) -> bool {
    let argc = i64::try_from(argc).unwrap_or(i64::MAX);
    let arity = i64::from(arity);
    if arity >= 0 {
        argc == arity
    } else {
        argc >= -arity
    }
}

fn is(arg: &[u8], name: &str) -> bool {
    arg.eq_ignore_ascii_case(name.as_bytes())
}

/// Executes one command against the keyspace, stamping writes with the local HLC.
/// Where reads look: the main keyspace, and optionally a node-local one (`vkv::Node`'s keys of
/// `Scope::Node`). A key is read from the keyspace that holds it; a key in neither is missing.
#[derive(Debug, Clone, Copy)]
pub struct Keyspaces<'a> {
    pub main: &'a Keyspace,
    pub local: Option<&'a Keyspace>,
}

impl<'a> Keyspaces<'a> {
    pub fn new(main: &'a Keyspace) -> Self {
        Self { main, local: None }
    }

    /// The keyspace that holds `key`: the node-local one if it has the key, else the main one.
    pub fn of(&self, key: &[u8]) -> &'a Keyspace {
        match self.local {
            Some(l) if l.exists(&[key]) > 0 => l,
            _ => self.main,
        }
    }

    fn all(&self) -> impl Iterator<Item = &'a Keyspace> {
        std::iter::once(self.main).chain(self.local)
    }

    /// How many of `keys` exist (a key given twice counts twice).
    pub fn exists(&self, keys: &[Bytes]) -> i64 {
        keys.iter().map(|k| self.of(k).exists(&[k])).sum()
    }

    fn touch(&self, keys: &[Bytes]) -> i64 {
        keys.iter().map(|k| self.of(k).touch(&[k])).sum()
    }

    fn get(&self, key: &[u8]) -> Option<Val> {
        self.of(key).get(key)
    }

    /// `SCAN` over the main keyspace, then the node-local one: see [`Keyspace::scan_then`].
    fn scan(
        &self,
        cursor: u64,
        pattern: Option<&[u8]>,
        count: usize,
    ) -> Result<(u64, Vec<Key>), Error> {
        match self.local {
            Some(local) => self.main.scan_then(local, cursor, pattern, count),
            None => self.main.scan(cursor, pattern, count),
        }
    }
}

/// Executes a command on `ks`: [`exec_in`] without a node-local keyspace.
pub fn exec(ks: &Keyspace, argv: &[Bytes]) -> Executed {
    exec_in(Keyspaces::new(ks), argv)
}

/// Executes a command: writes on `ks.main`, reads where each key is.
pub fn exec_in(kss: Keyspaces<'_>, argv: &[Bytes]) -> Executed {
    let ks = kss.main;
    let Some(name) = argv.first() else {
        return Reply::Error("ERR empty command".into()).into();
    };
    let lname = String::from_utf8_lossy(name).to_ascii_lowercase();
    let Some((_, arity)) = COMMANDS.iter().find(|(n, _)| *n == lname) else {
        return Reply::from(unknown_command(argv)).into();
    };
    if !arity_ok(*arity, argv.len()) || (lname == "ping" && argv.len() > 2) {
        return Reply::from(Error::WrongArity(lname)).into();
    }
    match write_op(&lname, argv) {
        Some(Ok((op, kind))) => {
            let (result, effects) = ks.local().execute(op);
            Executed {
                reply: reply_for(kind, result),
                effects,
            }
        }
        Some(Err(e)) => Reply::from(e).into(),
        None => match run(kss, &lname, argv) {
            Ok(executed) => executed,
            Err(e) => Reply::from(e).into(),
        },
    }
}

/// How the reply of a write command is formed from its [`OpResult`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReplyKind {
    /// `SET`: `OK` / nil, or the old value with `GET`.
    Set {
        get: bool,
    },
    /// `SETEX` / `PSETEX`: `OK`; errors name the command.
    SetEx(&'static str),
    /// `SETNX`: 1 / 0.
    SetNx,
    /// `GETSET`: the old value.
    GetSet,
    Int,
    Bulk,
    /// `MSET`: `OK`.
    Ok,
    /// `INCREX`: `[value, applied]`.
    Pair,
}

/// A parsed command: a write (an [`Op`] and how to reply), or anything else.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Parsed {
    Write(Op, ReplyKind),
    Other,
}

/// Parses `argv` (name, arity, arguments). Arity and syntax errors come back as `Err`.
pub fn parse(argv: &[Bytes]) -> Result<Parsed, Error> {
    let Some(name) = argv.first() else {
        return Err(Error::Syntax);
    };
    let lname = String::from_utf8_lossy(name).to_ascii_lowercase();
    let Some((_, arity)) = COMMANDS.iter().find(|(n, _)| *n == lname) else {
        return Ok(Parsed::Other);
    };
    if !arity_ok(*arity, argv.len()) {
        return Err(Error::WrongArity(lname));
    }
    match write_op(&lname, argv) {
        Some(Ok((op, kind))) => Ok(Parsed::Write(op, kind)),
        Some(Err(e)) => Err(e),
        None => Ok(Parsed::Other),
    }
}

/// The reply of a write command.
pub fn reply_for(kind: ReplyKind, result: OpResult) -> Reply {
    match (kind, result) {
        (ReplyKind::SetEx(cmd), OpResult::Err(e)) => {
            Reply::Error(e.replace("'set' command", &format!("'{cmd}' command")))
        }
        (_, OpResult::Err(e)) => Reply::Error(e),
        (ReplyKind::Ok, _) | (ReplyKind::SetEx(_), OpResult::Set(_)) => Reply::Ok,
        (ReplyKind::Set { get: true } | ReplyKind::GetSet, OpResult::Set(r)) => Reply::from(r.old),
        (ReplyKind::Set { get: false }, OpResult::Set(r)) => {
            if r.applied {
                Reply::Ok
            } else {
                Reply::Nil
            }
        }
        (ReplyKind::SetNx, OpResult::Set(r)) => Reply::Int(i64::from(r.applied)),
        (_, OpResult::Int(i)) => Reply::Int(i),
        (_, OpResult::Value(v)) => Reply::from(v),
        (_, OpResult::IncrEx(IncrExReply::Int { value, applied })) => {
            Reply::Array(vec![Reply::Int(value), Reply::Int(applied)])
        }
        (_, OpResult::IncrEx(IncrExReply::Float { value, applied })) => {
            Reply::Array(vec![Reply::bulk(value), Reply::bulk(applied)])
        }
        (kind, r) => Reply::Error(format!("ERR internal: unexpected {r:?} for {kind:?}")),
    }
}

/// A value argument of a command of `total` argument bytes, as a block stores it. A command
/// with an argument of at least [`crate::protocol::BIG_ARG`] bytes is read into a buffer of its
/// own size (see [`crate::protocol::big_command_len`]): the value is kept, not copied, if it is
/// at least that big and at least half the command, so it pins at most about twice its size
/// (the rule of `vkv_core::codec::Dec`). Anything else is copied out of the buffer.
fn stored(v: &Bytes, total: usize) -> Source<'_> {
    if v.len() >= crate::protocol::BIG_ARG && v.len() * 2 >= total {
        Source::Bytes(v.clone())
    } else {
        Source::Borrowed(v)
    }
}

/// The argument bytes of a command, for [`stored`].
fn total_len(argv: &[Bytes]) -> usize {
    argv.iter().map(Bytes::len).sum()
}

/// The [`Op`] of a write command, `None` for other commands. `name` is lower case, arity checked.
///
/// The arguments are slices of the connection's read buffer: what the op carries below
/// [`crate::protocol::BIG_ARG`] is copied into blocks of its own ([`Key`], [`Val`]), so a stored key or value
/// does not keep the buffer alive. A large value is kept if it is most of its command
/// ([`stored`]).
fn write_op(name: &str, argv: &[Bytes]) -> Option<Result<(Op, ReplyKind), Error>> {
    let total = total_len(argv);
    let key = || Key::new(&argv[1]);
    // the key and the value at `v` in one block
    let pair = |v: usize| {
        let kv = Kv::new(&argv[1][..], stored(&argv[v], total));
        (kv.to_key(), kv.val())
    };
    let op = |op: Op, kind: ReplyKind| Some(Ok((op, kind)));
    match name {
        "set" => Some(parse_set(&argv[3..], false).map(|(opts, get)| {
            (
                Op::set(&argv[1], stored(&argv[2], total), opts),
                ReplyKind::Set { get },
            )
        })),
        "setex" | "psetex" => Some(int_arg(&argv[2]).map(|v| {
            let (expiry, cmd) = if name == "setex" {
                (Expiry::Ex(v), "setex")
            } else {
                (Expiry::Px(v), "psetex")
            };
            let opts = SetOpts {
                expiry,
                ..SetOpts::new()
            };
            (
                Op::set(&argv[1], stored(&argv[3], total), opts),
                ReplyKind::SetEx(cmd),
            )
        })),
        "setnx" => op(
            Op::set(&argv[1], stored(&argv[2], total), SetOpts::new().nx()),
            ReplyKind::SetNx,
        ),
        "getset" => op(
            Op::set(&argv[1], stored(&argv[2], total), SetOpts::new().get()),
            ReplyKind::GetSet,
        ),
        "getdel" => op(Op::GetDel { key: key() }, ReplyKind::Bulk),
        "del" | "unlink" => op(
            Op::Del {
                keys: argv[1..].iter().map(Key::new).collect(),
            },
            ReplyKind::Int,
        ),
        // DELEX key IFEQ|IFNE value (Valkey 9.2)
        "delex" => match &argv[2] {
            c if is(c, "ifeq") => {
                let (key, value) = pair(3);
                op(Op::DelIfEq { key, value }, ReplyKind::Int)
            }
            c if is(c, "ifne") => {
                let (key, value) = pair(3);
                op(Op::DelIfNe { key, value }, ReplyKind::Int)
            }
            _ => Some(Err(Error::Syntax)),
        },
        "delifeq" => {
            let (key, value) = pair(2);
            op(Op::DelIfEq { key, value }, ReplyKind::Int)
        }
        "incr" | "decr" | "incrby" | "decrby" => {
            let delta = match name {
                "incr" => Ok(1),
                "decr" => Ok(-1),
                "incrby" => int_arg(&argv[2]),
                _ => match int_arg(&argv[2]) {
                    Ok(i64::MIN) => Err(Error::DecrementOverflow),
                    Ok(v) => Ok(-v),
                    Err(e) => Err(e),
                },
            };
            Some(delta.map(|delta| {
                (
                    Op::IncrBy {
                        key: key(),
                        delta,
                        scope: vkv_core::Scope::Global,
                    },
                    ReplyKind::Int,
                )
            }))
        }
        "expire" | "pexpire" | "expireat" | "pexpireat" => {
            Some(parse_expire(name, argv).map(|(time, cond)| {
                (
                    Op::Expire {
                        key: key(),
                        time,
                        cond,
                    },
                    ReplyKind::Int,
                )
            }))
        }
        "persist" => op(Op::Persist { key: key() }, ReplyKind::Int),
        "append" => {
            let (key, value) = pair(2);
            let scope = vkv_core::Scope::Global;
            op(Op::Append { key, value, scope }, ReplyKind::Int)
        }
        "setrange" => Some(int_arg(&argv[2]).map(|offset| {
            let (key, value) = pair(3);
            (
                Op::SetRange {
                    key,
                    offset,
                    value,
                    scope: vkv_core::Scope::Global,
                },
                ReplyKind::Int,
            )
        })),
        "incrbyfloat" => {
            let (key, incr) = pair(2);
            let scope = vkv_core::Scope::Global;
            op(Op::IncrByFloat { key, incr, scope }, ReplyKind::Bulk)
        }
        "getex" => Some(
            parse_getex(&argv[2..]).map(|opt| (Op::GetEx { key: key(), opt }, ReplyKind::Bulk)),
        ),
        "increx" => Some(parse_increx(&argv[2..]).map(|args| {
            let op = Op::IncrEx {
                key: key(),
                args,
                scope: vkv_core::Scope::Global,
            };
            (op, ReplyKind::Pair)
        })),
        "mset" | "msetnx" => {
            if argv.len().is_multiple_of(2) {
                return Some(Err(Error::WrongArity(name.to_string())));
            }
            let opts = if name == "msetnx" {
                SetOpts::new().nx()
            } else {
                SetOpts::new()
            };
            let kind = if name == "msetnx" {
                ReplyKind::Int
            } else {
                ReplyKind::Ok
            };
            op(
                Op::MSet {
                    pairs: pairs(&argv[1..], total),
                    opts,
                },
                kind,
            )
        }
        "msetex" => {
            Some(parse_msetex(argv).map(|(pairs, opts)| (Op::MSet { pairs, opts }, ReplyKind::Int)))
        }
        _ => None,
    }
}

/// Key-value arguments of a command of `total` argument bytes, as handles on one block each
/// ([`stored`]).
fn pairs(args: &[Bytes], total: usize) -> Vec<(Key, Val)> {
    args.as_chunks::<2>()
        .0
        .iter()
        .map(|[k, v]| {
            let kv = Kv::new(k, stored(v, total));
            (kv.to_key(), kv.val())
        })
        .collect()
}

/// `EXPIRE key time [NX|XX|GT|LT]...`: flags are checked before the time.
fn parse_expire(name: &str, argv: &[Bytes]) -> Result<(ExpireTime, ExpireCond), Error> {
    let mut cond = ExpireCond::default();
    for opt in &argv[3..] {
        if is(opt, "nx") {
            cond.nx = true;
        } else if is(opt, "xx") {
            cond.xx = true;
        } else if is(opt, "gt") {
            cond.gt = true;
        } else if is(opt, "lt") {
            cond.lt = true;
        } else {
            return Err(Error::UnsupportedOption(
                String::from_utf8_lossy(opt).into_owned(),
            ));
        }
    }
    if cond.nx && (cond.xx || cond.gt || cond.lt) {
        return Err(Error::IncompatibleOptions("NX and XX, GT or LT"));
    }
    if cond.gt && cond.lt {
        return Err(Error::IncompatibleOptions("GT and LT"));
    }
    let v = int_arg(&argv[2])?;
    let time = match name {
        "expire" => ExpireTime::Ex(v),
        "pexpire" => ExpireTime::Px(v),
        "expireat" => ExpireTime::ExAt(v),
        _ => ExpireTime::PxAt(v),
    };
    Ok((time, cond))
}

/// The options of `GETEX`: one of `EX` / `PX` / `EXAT` / `PXAT` (repeating the same one is
/// allowed, the last wins) or `PERSIST`; an option that conflicts with an earlier one is a
/// syntax error.
fn parse_getex(args: &[Bytes]) -> Result<GetEx, Error> {
    let mut persist = false;
    let mut which: Option<&str> = None;
    let mut value: Option<&Bytes> = None;
    let mut i = 0;
    while i < args.len() {
        let opt = &args[i];
        let next = args.get(i + 1);
        let other_than = |w: &str| which.is_some_and(|x| x != w);
        if is(opt, "persist") && which.is_none() {
            persist = true;
        } else if let Some(w) = ["ex", "px", "exat", "pxat"]
            .into_iter()
            .find(|w| is(opt, w))
            .filter(|w| next.is_some() && !persist && !other_than(w))
        {
            which = Some(w);
            value = next;
            i += 1;
        } else {
            return Err(Error::Syntax);
        }
        i += 1;
    }
    if persist {
        return Ok(GetEx::Persist);
    }
    let Some(v) = value else {
        return Ok(GetEx::Keep);
    };
    let v = int_arg(v)?;
    Ok(match which {
        Some("ex") => GetEx::Ex(v),
        Some("px") => GetEx::Px(v),
        Some("exat") => GetEx::ExAt(v),
        _ => GetEx::PxAt(v),
    })
}

/// The options of `INCREX`: each at most once; `NX` / `XX`, the expiry options and
/// `PERSIST`, and `BYINT` / `BYFLOAT` exclude each other; `ENX` excludes `PERSIST`. The values
/// are then checked in order: the increment, the bounds, `ENX`, the expiry time.
fn parse_increx(args: &[Bytes]) -> Result<IncrEx, Error> {
    let (mut nx, mut xx, mut persist, mut enx, mut saturate) = (false, false, false, false, false);
    let mut expire: Option<(&str, &Bytes)> = None;
    let mut by: Option<(bool, &Bytes)> = None;
    let (mut lbound, mut ubound): (Option<&Bytes>, Option<&Bytes>) = (None, None);
    let mut i = 0;
    while i < args.len() {
        let opt = &args[i];
        let next = args.get(i + 1);
        if is(opt, "nx") && !nx && !xx {
            nx = true;
        } else if is(opt, "xx") && !nx && !xx {
            xx = true;
        } else if is(opt, "persist") && expire.is_none() && !enx && !persist {
            persist = true;
        } else if let Some(w) = ["ex", "px", "exat", "pxat"]
            .into_iter()
            .find(|w| is(opt, w))
            .filter(|_| next.is_some() && expire.is_none() && !persist)
        {
            expire = Some((w, next.expect("checked")));
            i += 1;
        } else if let Some(float) = [("byint", false), ("byfloat", true)]
            .into_iter()
            .find(|(w, _)| is(opt, w))
            .map(|(_, f)| f)
            .filter(|_| next.is_some() && by.is_none())
        {
            by = Some((float, next.expect("checked")));
            i += 1;
        } else if is(opt, "lbound") && lbound.is_none() && next.is_some() {
            lbound = next;
            i += 1;
        } else if is(opt, "ubound") && ubound.is_none() && next.is_some() {
            ubound = next;
            i += 1;
        } else if is(opt, "saturate") && !saturate {
            saturate = true;
        } else if is(opt, "enx") && !persist && !enx {
            enx = true;
        } else {
            return Err(Error::Syntax);
        }
        i += 1;
    }
    let by = match by {
        Some((true, v)) => {
            let by = vkv_core::float::parse(v)
                .ok_or(Error::Invalid("Increment is not a valid float"))?;
            if by.is_infinite() {
                return Err(Error::Invalid("BYFLOAT increment cannot be Infinity"));
            }
            let bound = |b: Option<&Bytes>, msg| {
                b.map(|b| {
                    vkv_core::float::parse(b)
                        .map(F64)
                        .ok_or(Error::Invalid(msg))
                })
                .transpose()
            };
            IncrExBy::Float {
                by: F64(by),
                lbound: bound(lbound, "LBOUND is not a valid float")?,
                ubound: bound(ubound, "UBOUND is not a valid float")?,
            }
        }
        by => {
            let by = by.map_or(Ok(1), |(_, v)| {
                parse_i64(v).ok_or(Error::Invalid(
                    "Increment is not an integer or out of range",
                ))
            })?;
            let bound = |b: Option<&Bytes>, msg| {
                b.map(|b| parse_i64(b).ok_or(Error::Invalid(msg)))
                    .transpose()
            };
            IncrExBy::Int {
                by,
                lbound: bound(lbound, "LBOUND is not an integer or out of range")?,
                ubound: bound(ubound, "UBOUND is not an integer or out of range")?,
            }
        }
    };
    let ordered = match by {
        IncrExBy::Int { lbound, ubound, .. } => {
            lbound.unwrap_or(i64::MIN) <= ubound.unwrap_or(i64::MAX)
        }
        IncrExBy::Float { lbound, ubound, .. } => {
            lbound.map_or(-f64::MAX, |b| b.0) <= ubound.map_or(f64::MAX, |b| b.0)
        }
    };
    if !ordered {
        return Err(Error::Invalid("LBOUND can't be greater than UBOUND"));
    }
    if enx && expire.is_none() {
        return Err(Error::Invalid("ENX flag requires an expiration"));
    }
    let expiry = match expire {
        None if persist => Expiry::None,
        None => Expiry::KeepTtl,
        Some((w, v)) => {
            let v = int_arg(v)?;
            match w {
                "ex" => Expiry::Ex(v),
                "px" => Expiry::Px(v),
                "exat" => Expiry::ExAt(v),
                _ => Expiry::PxAt(v),
            }
        }
    };
    Ok(IncrEx {
        nx,
        xx,
        expiry,
        enx,
        by,
        saturate,
    })
}

/// `MSETEX numkeys key value [key value ...] [NX|XX] [EX|PX|EXAT|PXAT time|KEEPTTL]`.
fn parse_msetex(argv: &[Bytes]) -> Result<(Vec<(Key, Val)>, SetOpts), Error> {
    let numkeys = parse_i64(&argv[1])
        .filter(|n| (1..=i64::from(i32::MAX)).contains(n))
        .and_then(|n| usize::try_from(n).ok())
        .ok_or(Error::InvalidNumkeys)?;
    let start = 2 + numkeys * 2;
    if start > argv.len() {
        return Err(Error::Syntax);
    }
    let (opts, _) = parse_set(&argv[start..], true)?;
    Ok((pairs(&argv[2..start], total_len(argv)), opts))
}

/// Valkey's unknown-command error: the name and up to 128 bytes of the first arguments.
pub fn unknown_command(argv: &[Bytes]) -> Error {
    let lossy = |b: &[u8]| String::from_utf8_lossy(&b[..b.len().min(128)]).into_owned();
    let mut budget = 128usize;
    let mut args = Vec::new();
    for arg in &argv[1..] {
        if budget == 0 {
            break;
        }
        let a = lossy(&arg[..arg.len().min(budget)]);
        budget = budget.saturating_sub(arg.len());
        args.push(a);
    }
    Error::UnknownCommand(lossy(&argv[0]), args)
}

fn int_arg(arg: &[u8]) -> Result<i64, Error> {
    parse_i64(arg).ok_or(Error::NotInteger)
}

fn run(ks: Keyspaces<'_>, name: &str, argv: &[Bytes]) -> Result<Executed, Error> {
    let out = match name {
        "get" => Reply::from(ks.get(&argv[1])).into(),
        "mget" => Reply::Array(argv[1..].iter().map(|k| ks.get(k).into()).collect()).into(),
        "exists" => Reply::Int(ks.exists(&argv[1..])).into(),
        "ttl" => Reply::Int(ks.of(&argv[1]).ttl(&argv[1])).into(),
        "pttl" => Reply::Int(ks.of(&argv[1]).pttl(&argv[1])).into(),
        "pexpiretime" => Reply::Int(ks.of(&argv[1]).pexpiretime(&argv[1])).into(),
        "expiretime" => Reply::Int(ks.of(&argv[1]).expiretime(&argv[1])).into(),
        "touch" => Reply::Int(ks.touch(&argv[1..])).into(),
        "strlen" => int(ks.get(&argv[1]).map_or(0, |v| v.len())).into(),
        "getrange" | "substr" => get_range(ks, argv)?.into(),
        "lcs" => lcs(ks, argv)?.into(),
        "scan" => scan(ks, &argv[1..])?.into(),
        "keys" => Reply::Array(
            ks.all()
                .flat_map(|k| k.keys(&argv[1]))
                .map(Reply::bulk)
                .collect(),
        )
        .into(),
        "dbsize" => int(ks.all().map(Keyspace::dbsize).sum()).into(),
        "flushdb" => {
            match argv.get(1) {
                None => {}
                Some(a) if argv.len() == 2 && (is(a, "async") || is(a, "sync")) => {}
                Some(_) => return Err(Error::Syntax),
            }
            ks.all().for_each(Keyspace::flush_local);
            Reply::Ok.into()
        }
        "ping" => match argv.get(1) {
            Some(msg) => Reply::bulk(msg.clone()).into(),
            None => Reply::Simple("PONG".into()).into(),
        },
        _ => unreachable!("listed in COMMANDS"),
    };
    Ok(out)
}

/// `GETRANGE key start end` (and `SUBSTR`): see [`vkv_core::strings::get_range`]; a missing
/// key is the empty string.
fn get_range(ks: Keyspaces<'_>, argv: &[Bytes]) -> Result<Reply, Error> {
    let start = int_arg(&argv[2])?;
    let end = int_arg(&argv[3])?;
    let v = ks.get(&argv[1]);
    let range = vkv_core::strings::get_range(v.as_deref().unwrap_or_default(), start, end);
    Ok(Reply::bulk(Bytes::copy_from_slice(range)))
}

/// `LCS key1 key2 [LEN] [IDX] [MINMATCHLEN len] [WITHMATCHLEN]`: see
/// [`vkv_core::strings::lcs`]; missing keys are empty strings, the table is bounded by
/// [`vkv_core::Config::max_string_len`].
fn lcs(ks: Keyspaces<'_>, argv: &[Bytes]) -> Result<Reply, Error> {
    let (a, b) = (ks.get(&argv[1]), ks.get(&argv[2]));
    let (a, b) = (
        a.as_deref().unwrap_or_default(),
        b.as_deref().unwrap_or_default(),
    );
    let (mut getlen, mut getidx, mut withmatchlen) = (false, false, false);
    let mut minmatchlen = 0i64;
    let mut j = 3;
    while j < argv.len() {
        let opt = &argv[j];
        if is(opt, "idx") {
            getidx = true;
        } else if is(opt, "len") {
            getlen = true;
        } else if is(opt, "withmatchlen") {
            withmatchlen = true;
        } else if is(opt, "minmatchlen") && j + 1 < argv.len() {
            minmatchlen = int_arg(&argv[j + 1])?.max(0);
            j += 1;
        } else {
            return Err(Error::Syntax);
        }
        j += 1;
    }
    if getlen && getidx {
        return Err(Error::Invalid(
            "If you want both the length and indexes, please just use IDX.",
        ));
    }
    let l = vkv_core::strings::lcs(a, b, ks.main.config().max_string_len)?;
    if getlen {
        return Ok(int(l.len()));
    }
    if !getidx {
        return Ok(Reply::bulk(l.text));
    }
    let pair = |(s, e): (usize, usize)| Reply::Array(vec![int(s), int(e)]);
    let matches = l
        .matches
        .iter()
        .filter(|m| i64::try_from(m.len).unwrap_or(i64::MAX) >= minmatchlen)
        .map(|m| {
            let mut r = vec![pair(m.a), pair(m.b)];
            if withmatchlen {
                r.push(int(m.len));
            }
            Reply::Array(r)
        })
        .collect();
    // a map in RESP3, a flat array in RESP2
    Ok(Reply::Array(vec![
        Reply::bulk(Bytes::from_static(b"matches")),
        Reply::Array(matches),
        Reply::bulk(Bytes::from_static(b"len")),
        int(l.len()),
    ]))
}

/// Parses the options of `SET` (or, with `mset`, of `MSETEX`, which has no `GET`, `IFEQ` and
/// `IFNE`): an option that conflicts with an earlier one is a syntax error.
/// Returns the options and whether `GET` was given.
fn parse_set(args: &[Bytes], mset: bool) -> Result<(SetOpts, bool), Error> {
    #[derive(Default)]
    #[expect(
        clippy::struct_excessive_bools,
        reason = "the flags SET was given, to check them"
    )]
    struct F {
        nx: bool,
        xx: bool,
        ifeq: bool,
        ifne: bool,
        keepttl: bool,
        ex: bool,
        px: bool,
        exat: bool,
        pxat: bool,
    }
    let mut f = F::default();
    let mut opts = SetOpts::new();
    let mut expire: Option<&Bytes> = None;
    let mut i = 0;
    while i < args.len() {
        let opt = &args[i];
        let next = args.get(i + 1);
        let conditional = f.nx || f.xx || f.ifeq || f.ifne;
        if is(opt, "nx") && !(f.xx || f.ifeq || f.ifne) {
            f.nx = true;
        } else if is(opt, "xx") && !(f.nx || f.ifeq || f.ifne) {
            f.xx = true;
        } else if let Some(v) = next.filter(|_| is(opt, "ifeq") && !conditional && !mset) {
            f.ifeq = true;
            // compared, not stored: a copy
            opts.cond = Cond::IfEq(Val::new(&v[..]));
            i += 1;
        } else if let Some(v) = next.filter(|_| is(opt, "ifne") && !conditional && !mset) {
            f.ifne = true;
            opts.cond = Cond::IfNe(Val::new(&v[..]));
            i += 1;
        } else if is(opt, "get") && !mset {
            opts.get = true;
        } else if is(opt, "keepttl") && !(f.ex || f.exat || f.px || f.pxat) {
            f.keepttl = true;
        } else if is(opt, "ex") && next.is_some() && !(f.keepttl || f.exat || f.px || f.pxat) {
            f.ex = true;
            expire = next;
            i += 1;
        } else if is(opt, "px") && next.is_some() && !(f.keepttl || f.ex || f.exat || f.pxat) {
            f.px = true;
            expire = next;
            i += 1;
        } else if is(opt, "exat") && next.is_some() && !(f.keepttl || f.ex || f.px || f.pxat) {
            f.exat = true;
            expire = next;
            i += 1;
        } else if is(opt, "pxat") && next.is_some() && !(f.keepttl || f.ex || f.exat || f.px) {
            f.pxat = true;
            expire = next;
            i += 1;
        } else {
            return Err(Error::Syntax);
        }
        i += 1;
    }
    if f.nx {
        opts.cond = Cond::Nx;
    } else if f.xx {
        opts.cond = Cond::Xx;
    }
    opts.expiry = match expire {
        None if f.keepttl => Expiry::KeepTtl,
        None => Expiry::None,
        Some(v) => {
            let v = int_arg(v)?;
            if f.ex {
                Expiry::Ex(v)
            } else if f.px {
                Expiry::Px(v)
            } else if f.exat {
                Expiry::ExAt(v)
            } else {
                Expiry::PxAt(v)
            }
        }
    };
    let get = opts.get;
    Ok((opts, get))
}

fn scan(ks: Keyspaces<'_>, args: &[Bytes]) -> Result<Reply, Error> {
    let cursor = std::str::from_utf8(&args[0])
        .ok()
        .and_then(|s| s.parse::<u64>().ok())
        .ok_or(Error::InvalidCursor)?;
    let mut pattern: Option<&[u8]> = None;
    let mut count = 10usize;
    let mut type_ok = true;
    let mut i = 1;
    while i < args.len() {
        let next = args.get(i + 1);
        match next {
            Some(v) if is(&args[i], "match") => pattern = Some(v),
            Some(v) if is(&args[i], "count") => {
                let c = int_arg(v)?;
                count = usize::try_from(c)
                    .ok()
                    .filter(|c| *c >= 1)
                    .ok_or(Error::Syntax)?;
            }
            // every vkv value is a string
            Some(v) if is(&args[i], "type") => type_ok = is(v, "string"),
            _ => return Err(Error::Syntax),
        }
        i += 2;
    }
    // `*` matches everything: skip the glob
    if pattern == Some(b"*") {
        pattern = None;
    }
    let (next, keys) = ks.scan(cursor, pattern, count)?;
    let keys = if type_ok { keys } else { vec![] };
    Ok(Reply::Array(vec![
        Reply::bulk(Bytes::from(next.to_string())),
        Reply::Array(keys.into_iter().map(Reply::bulk).collect()),
    ]))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use vkv_core::{Config, SystemClock};

    /// What a write stores is copied out of the read buffer below `BIG_ARG`, kept above.
    #[test]
    fn write_ops_own_what_they_store() {
        let big = "x".repeat(crate::protocol::BIG_ARG);
        let frame = Bytes::from(format!("SETkeyvalue{big}"));
        let argv = [
            frame.slice(0..3),
            frame.slice(3..6),
            frame.slice(6..11),
            frame.slice(11..),
        ];
        let inside = |b: &[u8]| frame.as_ptr_range().contains(&b.as_ptr());
        let Ok(Parsed::Write(Op::Set { key, value, .. }, _)) = parse(&argv[..3]) else {
            panic!()
        };
        assert_eq!((&key[..], &value[..]), (&b"key"[..], &b"value"[..]));
        assert!(!inside(&key) && !inside(&value), "copied");
        let argv = [argv[0].clone(), argv[1].clone(), argv[3].clone()];
        let Ok(Parsed::Write(Op::Set { key, value, .. }, _)) = parse(&argv) else {
            panic!()
        };
        assert!(!inside(&key), "a small key is copied");
        assert!(inside(&value), "a big value is kept");
        // two big values: neither is half the command, both are copied
        let argv = [
            Bytes::from("MSET"),
            frame.slice(3..6),
            frame.slice(11..),
            frame.slice(6..11),
            frame.slice(11..),
        ];
        let Ok(Parsed::Write(Op::MSet { pairs, .. }, _)) = parse(&argv) else {
            panic!()
        };
        assert!(pairs.iter().all(|(_, v)| !inside(v)), "copied");
        // a read is not a write: nothing to copy
        assert!(matches!(
            parse(&[Bytes::from("GET"), frame.slice(3..6)]),
            Ok(Parsed::Other)
        ));
    }

    fn run(ks: &Keyspace, args: &[&str]) -> Reply {
        let argv: Vec<Bytes> = args
            .iter()
            .map(|a| Bytes::copy_from_slice(a.as_bytes()))
            .collect();
        exec(ks, &argv).reply
    }

    fn bulk(s: &str) -> Reply {
        Reply::bulk(Bytes::copy_from_slice(s.as_bytes()))
    }

    fn range(a: (i64, i64), b: (i64, i64), len: Option<i64>) -> Reply {
        let pair = |(s, e)| Reply::Array(vec![Reply::Int(s), Reply::Int(e)]);
        let mut m = vec![pair(a), pair(b)];
        m.extend(len.map(Reply::Int));
        Reply::Array(m)
    }

    fn ks() -> Keyspace {
        Keyspace::new(Config::default(), Arc::new(SystemClock))
    }

    /// The examples of the `GETRANGE` documentation.
    #[test]
    fn getrange() {
        let ks = ks();
        run(&ks, &["SET", "mykey", "This is a string"]);
        assert_eq!(run(&ks, &["GETRANGE", "mykey", "0", "3"]), bulk("This"));
        assert_eq!(run(&ks, &["GETRANGE", "mykey", "-3", "-1"]), bulk("ing"));
        assert_eq!(
            run(&ks, &["GETRANGE", "mykey", "0", "-1"]),
            bulk("This is a string")
        );
        assert_eq!(run(&ks, &["SUBSTR", "mykey", "10", "100"]), bulk("string"));
        assert_eq!(run(&ks, &["GETRANGE", "mykey", "-1", "-5"]), bulk(""));
        assert_eq!(run(&ks, &["GETRANGE", "missing", "0", "-1"]), bulk(""));
        assert_eq!(
            run(&ks, &["GETRANGE", "mykey", "x", "1"]),
            Reply::from(Error::NotInteger)
        );
        // a counter reads as its decimal value
        run(&ks, &["INCRBY", "n", "12345"]);
        assert_eq!(run(&ks, &["GETRANGE", "n", "1", "2"]), bulk("23"));
    }

    /// The examples of the `LCS` documentation.
    #[test]
    fn lcs() {
        let ks = ks();
        run(&ks, &["MSET", "key1", "ohmytext", "key2", "mynewtext"]);
        assert_eq!(run(&ks, &["LCS", "key1", "key2"]), bulk("mytext"));
        assert_eq!(run(&ks, &["LCS", "key1", "key2", "LEN"]), Reply::Int(6));
        let reply = |matches| {
            Reply::Array(vec![
                bulk("matches"),
                Reply::Array(matches),
                bulk("len"),
                Reply::Int(6),
            ])
        };
        assert_eq!(
            run(&ks, &["LCS", "key1", "key2", "IDX"]),
            reply(vec![
                range((4, 7), (5, 8), None),
                range((2, 3), (0, 1), None)
            ])
        );
        assert_eq!(
            run(
                &ks,
                &[
                    "LCS",
                    "key1",
                    "key2",
                    "IDX",
                    "MINMATCHLEN",
                    "4",
                    "WITHMATCHLEN"
                ]
            ),
            reply(vec![range((4, 7), (5, 8), Some(4))])
        );
        assert_eq!(run(&ks, &["LCS", "key1", "missing"]), bulk(""));
        assert_eq!(
            run(&ks, &["LCS", "key1", "key2", "LEN", "IDX"]),
            Reply::Error(
                "ERR If you want both the length and indexes, please just use IDX.".into()
            )
        );
        assert_eq!(
            run(&ks, &["LCS", "key1", "key2", "FOO"]),
            Reply::from(Error::Syntax)
        );
        assert_eq!(
            run(&ks, &["LCS", "key1"]),
            Reply::from(Error::WrongArity("lcs".into()))
        );
    }

    /// The table may not exceed `max_string_len`.
    #[test]
    fn lcs_memory_limit() {
        let ks = Keyspace::new(
            Config {
                max_string_len: 4 * 101 * 101,
                ..Config::default()
            },
            Arc::new(SystemClock),
        );
        run(&ks, &["SET", "a", &"x".repeat(100)]);
        run(&ks, &["SET", "b", &"x".repeat(101)]);
        assert_eq!(run(&ks, &["LCS", "a", "a", "LEN"]), Reply::Int(100));
        assert_eq!(
            run(&ks, &["LCS", "a", "b", "LEN"]),
            Reply::Error(
                "ERR Insufficient memory, transient memory for LCS exceeds proto-max-bulk-len"
                    .into()
            )
        );
    }
}
