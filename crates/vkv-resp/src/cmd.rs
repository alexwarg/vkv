//! Command dispatcher over argv, with Valkey 9 argument parsing, replies and errors.
//!
//! Used by the RESP listener and by the differential tests against Valkey.

use bytes::Bytes;
use vkv_core::Effect;
use vkv_core::Error;
use vkv_core::IncrExReply;
use vkv_core::keyspace::parse_i64;
use vkv_core::{
    Cond, ExpireCond, ExpireTime, Expiry, F64, GetEx, IncrEx, IncrExBy, Keyspace, SetOpts,
};
use vkv_core::{Op, OpResult};

/// A reply, mirroring the RESP2 types.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Reply {
    Ok,
    Simple(String),
    Nil,
    Bulk(Bytes),
    Int(i64),
    Array(Vec<Reply>),
    Error(String),
}

impl From<Error> for Reply {
    fn from(e: Error) -> Self {
        Reply::Error(e.to_string())
    }
}

impl From<Option<Bytes>> for Reply {
    fn from(v: Option<Bytes>) -> Self {
        v.map_or(Reply::Nil, Reply::Bulk)
    }
}

/// The result of one command.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Executed {
    pub reply: Reply,
    pub effects: Vec<Effect>,
}

impl From<Reply> for Executed {
    fn from(reply: Reply) -> Self {
        Executed {
            reply,
            effects: vec![],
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
    ("dbsize", 1),
    ("flushdb", -1),
    ("ping", -1),
];

fn is(arg: &[u8], name: &str) -> bool {
    arg.eq_ignore_ascii_case(name.as_bytes())
}

/// Executes one command against the keyspace, stamping writes with the local HLC.
pub fn exec(ks: &Keyspace, argv: &[Bytes]) -> Executed {
    let Some(name) = argv.first() else {
        return Reply::Error("ERR empty command".into()).into();
    };
    let lname = String::from_utf8_lossy(name).to_ascii_lowercase();
    let Some((_, arity)) = COMMANDS.iter().find(|(n, _)| *n == lname) else {
        return Reply::from(unknown_command(argv)).into();
    };
    let argc = argv.len() as i32;
    if (*arity > 0 && argc != *arity)
        || (*arity < 0 && argc < -arity)
        || (lname == "ping" && argc > 2)
    {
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
        None => match run(ks, &lname, argv) {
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
    let argc = argv.len() as i32;
    if (*arity > 0 && argc != *arity) || (*arity < 0 && argc < -arity) {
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
        (ReplyKind::Ok, _) => Reply::Ok,
        (ReplyKind::Set { get: true }, OpResult::Set(r))
        | (ReplyKind::GetSet, OpResult::Set(r)) => Reply::from(r.old),
        (ReplyKind::Set { get: false }, OpResult::Set(r)) => {
            if r.applied {
                Reply::Ok
            } else {
                Reply::Nil
            }
        }
        (ReplyKind::SetEx(_), OpResult::Set(_)) => Reply::Ok,
        (ReplyKind::SetNx, OpResult::Set(r)) => Reply::Int(r.applied as i64),
        (_, OpResult::Int(i)) => Reply::Int(i),
        (_, OpResult::Value(v)) => Reply::from(v),
        (_, OpResult::IncrEx(IncrExReply::Int { value, applied })) => {
            Reply::Array(vec![Reply::Int(value), Reply::Int(applied)])
        }
        (_, OpResult::IncrEx(IncrExReply::Float { value, applied })) => {
            Reply::Array(vec![Reply::Bulk(value), Reply::Bulk(applied)])
        }
        (kind, r) => Reply::Error(format!("ERR internal: unexpected {r:?} for {kind:?}")),
    }
}

/// The [`Op`] of a write command, `None` for other commands. `name` is lower case, arity checked.
fn write_op(name: &str, argv: &[Bytes]) -> Option<Result<(Op, ReplyKind), Error>> {
    let key = || argv[1].clone();
    let op = |op: Op, kind: ReplyKind| Some(Ok((op, kind)));
    match name {
        "set" => Some(parse_set(&argv[3..], false).map(|(opts, get)| {
            (
                Op::Set {
                    key: key(),
                    value: argv[2].clone(),
                    opts,
                },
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
                Op::Set {
                    key: key(),
                    value: argv[3].clone(),
                    opts,
                },
                ReplyKind::SetEx(cmd),
            )
        })),
        "setnx" => op(
            Op::Set {
                key: key(),
                value: argv[2].clone(),
                opts: SetOpts::new().nx(),
            },
            ReplyKind::SetNx,
        ),
        "getset" => op(
            Op::Set {
                key: key(),
                value: argv[2].clone(),
                opts: SetOpts::new().get(),
            },
            ReplyKind::GetSet,
        ),
        "getdel" => op(Op::GetDel { key: key() }, ReplyKind::Bulk),
        "del" | "unlink" => op(
            Op::Del {
                keys: argv[1..].to_vec(),
            },
            ReplyKind::Int,
        ),
        // DELEX key IFEQ|IFNE value (Valkey 9.2)
        "delex" => match &argv[2] {
            c if is(c, "ifeq") => op(
                Op::DelIfEq {
                    key: key(),
                    value: argv[3].clone(),
                },
                ReplyKind::Int,
            ),
            c if is(c, "ifne") => op(
                Op::DelIfNe {
                    key: key(),
                    value: argv[3].clone(),
                },
                ReplyKind::Int,
            ),
            _ => Some(Err(Error::Syntax)),
        },
        "delifeq" => op(
            Op::DelIfEq {
                key: key(),
                value: argv[2].clone(),
            },
            ReplyKind::Int,
        ),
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
        "append" => op(
            Op::Append {
                key: key(),
                value: argv[2].clone(),
                scope: vkv_core::Scope::Global,
            },
            ReplyKind::Int,
        ),
        "setrange" => Some(int_arg(&argv[2]).map(|offset| {
            (
                Op::SetRange {
                    key: key(),
                    offset,
                    value: argv[3].clone(),
                    scope: vkv_core::Scope::Global,
                },
                ReplyKind::Int,
            )
        })),
        "incrbyfloat" => op(
            Op::IncrByFloat {
                key: key(),
                incr: argv[2].clone(),
                scope: vkv_core::Scope::Global,
            },
            ReplyKind::Bulk,
        ),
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
            if argv.len() % 2 == 0 {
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
                    pairs: pairs(&argv[1..]),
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

fn pairs(args: &[Bytes]) -> Vec<(Bytes, Bytes)> {
    args.as_chunks::<2>()
        .0
        .iter()
        .map(|[k, v]| (k.clone(), v.clone()))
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
fn parse_msetex(argv: &[Bytes]) -> Result<(Vec<(Bytes, Bytes)>, SetOpts), Error> {
    let numkeys = parse_i64(&argv[1])
        .filter(|n| (1..=i32::MAX as i64).contains(n))
        .ok_or(Error::InvalidNumkeys)? as usize;
    let start = 2 + numkeys * 2;
    if start > argv.len() {
        return Err(Error::Syntax);
    }
    let (opts, _) = parse_set(&argv[start..], true)?;
    Ok((pairs(&argv[2..start]), opts))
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

fn run(ks: &Keyspace, name: &str, argv: &[Bytes]) -> Result<Executed, Error> {
    let out = match name {
        "get" => Reply::from(ks.get(&argv[1])).into(),
        "mget" => Reply::Array(argv[1..].iter().map(|k| ks.get(k).into()).collect()).into(),
        "exists" => Reply::Int(ks.exists(&argv[1..])).into(),
        "ttl" => Reply::Int(ks.ttl(&argv[1])).into(),
        "pttl" => Reply::Int(ks.pttl(&argv[1])).into(),
        "pexpiretime" => Reply::Int(ks.pexpiretime(&argv[1])).into(),
        "expiretime" => Reply::Int(ks.expiretime(&argv[1])).into(),
        "touch" => Reply::Int(ks.touch(&argv[1..])).into(),
        "strlen" => Reply::Int(ks.get(&argv[1]).map_or(0, |v| v.len() as i64)).into(),
        "getrange" | "substr" => get_range(ks, argv)?.into(),
        "lcs" => lcs(ks, argv)?.into(),
        "scan" => scan(ks, &argv[1..])?.into(),
        "dbsize" => Reply::Int(ks.dbsize() as i64).into(),
        "flushdb" => {
            match argv.get(1) {
                None => {}
                Some(a) if argv.len() == 2 && (is(a, "async") || is(a, "sync")) => {}
                Some(_) => return Err(Error::Syntax),
            }
            ks.flush_local();
            Reply::Ok.into()
        }
        "ping" => match argv.get(1) {
            Some(msg) => Reply::Bulk(msg.clone()).into(),
            None => Reply::Simple("PONG".into()).into(),
        },
        _ => unreachable!("listed in COMMANDS"),
    };
    Ok(out)
}

/// `GETRANGE key start end` (and `SUBSTR`): inclusive offsets, negative ones from the end,
/// clamped to the value; a missing key is the empty string.
fn get_range(ks: &Keyspace, argv: &[Bytes]) -> Result<Reply, Error> {
    let mut start = int_arg(&argv[2])?;
    let mut end = int_arg(&argv[3])?;
    let v = ks.get(&argv[1]).unwrap_or_default();
    let len = v.len() as i64;
    if start < 0 && end < 0 && start > end {
        return Ok(Reply::Bulk(Bytes::new()));
    }
    if start < 0 {
        start += len;
    }
    if end < 0 {
        end += len;
    }
    let start = start.max(0);
    let end = end.max(0).min(len - 1);
    if start > end || len == 0 {
        return Ok(Reply::Bulk(Bytes::new()));
    }
    Ok(Reply::Bulk(v.slice(start as usize..=end as usize)))
}

/// `LCS key1 key2 [LEN] [IDX] [MINMATCHLEN len] [WITHMATCHLEN]`: the longest common
/// subsequence by the dynamic-programming table, the matches from the end. Missing keys are
/// empty strings. The table (4 bytes per cell) may not exceed
/// [`vkv_core::Config::max_string_len`].
fn lcs(ks: &Keyspace, argv: &[Bytes]) -> Result<Reply, Error> {
    let a = ks.get(&argv[1]).unwrap_or_default();
    let b = ks.get(&argv[2]).unwrap_or_default();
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
    let err = |m: &str| Ok(Reply::Error(format!("ERR {m}")));
    if getlen && getidx {
        return err("If you want both the length and indexes, please just use IDX.");
    }
    if a.len() >= u32::MAX as usize - 1 || b.len() >= u32::MAX as usize - 1 {
        return err("String too long for LCS");
    }
    let (alen, blen) = (a.len(), b.len());
    let cells = (alen as u64 + 1) * (blen as u64 + 1);
    if cells * 4 > ks.config().max_string_len as u64 {
        return err("Insufficient memory, transient memory for LCS exceeds proto-max-bulk-len");
    }
    let w = blen + 1;
    let mut t = vec![0u32; cells as usize];
    for i in 1..=alen {
        for j in 1..=blen {
            t[i * w + j] = if a[i - 1] == b[j - 1] {
                t[(i - 1) * w + j - 1] + 1
            } else {
                t[(i - 1) * w + j].max(t[i * w + j - 1])
            };
        }
    }
    let total = t[alen * w + blen];
    if getlen {
        return Ok(Reply::Int(total as i64));
    }
    // walk back from the end, collecting the string and the ranges
    let mut result = vec![0u8; total as usize];
    let mut idx = total as usize;
    let mut matches = Vec::new();
    // (start, end) in a and b of the current range; `None` while there is none
    let mut range: Option<(usize, usize, usize, usize)> = None;
    let (mut i, mut j) = (alen, blen);
    while i > 0 && j > 0 {
        let mut emit = false;
        if a[i - 1] == b[j - 1] {
            result[idx - 1] = a[i - 1];
            match &mut range {
                None => range = Some((i - 1, i - 1, j - 1, j - 1)),
                Some((a_start, _, b_start, _)) if *a_start == i && *b_start == j => {
                    *a_start -= 1;
                    *b_start -= 1;
                }
                Some(_) => emit = true,
            }
            if range.is_some_and(|(a_start, _, b_start, _)| a_start == 0 || b_start == 0) {
                emit = true;
            }
            idx -= 1;
            i -= 1;
            j -= 1;
        } else {
            if t[(i - 1) * w + j] > t[i * w + j - 1] {
                i -= 1;
            } else {
                j -= 1;
            }
            emit = range.is_some();
        }
        if emit && let Some((a_start, a_end, b_start, b_end)) = range.take() {
            let len = (a_end - a_start + 1) as i64;
            if getidx && (minmatchlen == 0 || len >= minmatchlen) {
                let pair = |s: usize, e: usize| {
                    Reply::Array(vec![Reply::Int(s as i64), Reply::Int(e as i64)])
                };
                let mut m = vec![pair(a_start, a_end), pair(b_start, b_end)];
                if withmatchlen {
                    m.push(Reply::Int(len));
                }
                matches.push(Reply::Array(m));
            }
        }
    }
    if getidx {
        // a map in RESP3, a flat array in RESP2
        return Ok(Reply::Array(vec![
            Reply::Bulk(Bytes::from_static(b"matches")),
            Reply::Array(matches),
            Reply::Bulk(Bytes::from_static(b"len")),
            Reply::Int(total as i64),
        ]));
    }
    Ok(Reply::Bulk(Bytes::from(result)))
}

/// Parses the options of `SET` (or, with `mset`, of `MSETEX`, which has no `GET`, `IFEQ` and
/// `IFNE`): an option that conflicts with an earlier one is a syntax error.
/// Returns the options and whether `GET` was given.
fn parse_set(args: &[Bytes], mset: bool) -> Result<(SetOpts, bool), Error> {
    #[derive(Default)]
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
            opts.cond = Cond::IfEq(v.clone());
            i += 1;
        } else if let Some(v) = next.filter(|_| is(opt, "ifne") && !conditional && !mset) {
            f.ifne = true;
            opts.cond = Cond::IfNe(v.clone());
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

fn scan(ks: &Keyspace, args: &[Bytes]) -> Result<Reply, Error> {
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
                if c < 1 {
                    return Err(Error::Syntax);
                }
                count = c as usize;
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
        Reply::Bulk(Bytes::from(next.to_string())),
        Reply::Array(keys.into_iter().map(Reply::Bulk).collect()),
    ]))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use vkv_core::{Config, SystemClock};

    fn run(ks: &Keyspace, args: &[&str]) -> Reply {
        let argv: Vec<Bytes> = args
            .iter()
            .map(|a| Bytes::copy_from_slice(a.as_bytes()))
            .collect();
        exec(ks, &argv).reply
    }

    fn bulk(s: &str) -> Reply {
        Reply::Bulk(Bytes::copy_from_slice(s.as_bytes()))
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
