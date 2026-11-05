//! Command dispatcher over argv, with Valkey 9 argument parsing, replies and errors.
//!
//! Used by the RESP listener and by the differential tests against Valkey.

use bytes::Bytes;
use vkv_core::Effect;
use vkv_core::Error;
use vkv_core::keyspace::parse_i64;
use vkv_core::{Cond, Expiry, Keyspace, SetOpts};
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
        (kind, r) => Reply::Error(format!("ERR internal: unexpected {r:?} for {kind:?}")),
    }
}

/// The [`Op`] of a write command, `None` for other commands. `name` is lower case, arity checked.
fn write_op(name: &str, argv: &[Bytes]) -> Option<Result<(Op, ReplyKind), Error>> {
    let key = || argv[1].clone();
    let op = |op: Op, kind: ReplyKind| Some(Ok((op, kind)));
    match name {
        "set" => Some(parse_set(&argv[3..]).map(|(opts, get)| {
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
        _ => None,
    }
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

/// Parses the options of `SET` with the exact precedence rules of Valkey's
/// `parseExtendedCommandArgumentsOrReply`. Returns the options and whether `GET` was given.
fn parse_set(args: &[Bytes]) -> Result<(SetOpts, bool), Error> {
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
        } else if let Some(v) = next.filter(|_| is(opt, "ifeq") && !conditional) {
            f.ifeq = true;
            opts.cond = Cond::IfEq(v.clone());
            i += 1;
        } else if let Some(v) = next.filter(|_| is(opt, "ifne") && !conditional) {
            f.ifne = true;
            opts.cond = Cond::IfNe(v.clone());
            i += 1;
        } else if is(opt, "get") {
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
