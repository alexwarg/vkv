//! Differential test: random command sequences against vkv-core and a real Valkey 9 must give
//! identical replies and leave identical keyspaces.
//!
//! Needs a Valkey server it may flush:
//! `VKV_VALKEY_URL=redis://127.0.0.1:6399 cargo test -p vkv-resp --test valkey_diff`
//! Skipped (with a note) when `VKV_VALKEY_URL` is not set.

#![expect(clippy::cast_possible_wrap, reason = "small test values")]

use bytes::Bytes;
use proptest::prelude::*;
use proptest::test_runner::{Config as PtConfig, TestCaseError, TestRunner};
use std::sync::Arc;
use vkv_core::{Config, Keyspace, SystemClock};
use vkv_resp::cmd::{Reply, exec};

#[derive(Debug, Clone, PartialEq, Eq)]
enum Norm {
    Ok,
    Simple(String),
    Nil,
    Bulk(Vec<u8>),
    Int(i64),
    Array(Vec<Norm>),
    Err(String),
}

/// Timing-dependent replies (relative TTLs) are compared by sign only.
fn timing(cmd: &str, n: Norm) -> Norm {
    match (cmd, n) {
        ("ttl" | "pttl" | "pexpiretime" | "expiretime", Norm::Int(v)) if v > 0 => Norm::Int(1),
        (_, n) => n,
    }
}

fn from_vkv(r: Reply) -> Norm {
    match r {
        Reply::Ok => Norm::Ok,
        Reply::Simple(s) => Norm::Simple(s),
        Reply::Nil => Norm::Nil,
        Reply::Bulk(b) => Norm::Bulk(b.to_vec()),
        Reply::Int(i) => Norm::Int(i),
        Reply::Array(a) => Norm::Array(a.into_iter().map(from_vkv).collect()),
        Reply::Error(e) => Norm::Err(e),
    }
}

fn from_valkey(r: redis::RedisResult<redis::Value>) -> Norm {
    use redis::Value as V;
    fn conv(v: V) -> Norm {
        match v {
            V::Okay => Norm::Ok,
            V::SimpleString(s) => Norm::Simple(s),
            V::Nil => Norm::Nil,
            V::BulkString(b) => Norm::Bulk(b),
            V::Int(i) => Norm::Int(i),
            V::Array(a) => Norm::Array(a.into_iter().map(conv).collect()),
            V::ServerError(e) => Norm::Err(format!("{} {}", e.code(), e.details().unwrap_or(""))),
            other => panic!("unexpected reply {other:?}"),
        }
    }
    match r {
        Ok(v) => conv(v),
        Err(e) => Norm::Err(format!(
            "{} {}",
            e.code().unwrap_or("ERR"),
            e.detail().unwrap_or("")
        )),
    }
}

const FUTURE_S: &str = "4102444800";
const FUTURE_MS: &str = "4102444800000";

fn key() -> impl Strategy<Value = String> + Clone {
    prop_oneof![Just("a"), Just("b"), Just("c"), Just("num")].prop_map(String::from)
}

fn value() -> impl Strategy<Value = String> {
    prop_oneof![
        Just("x".to_string()),
        Just("hello".to_string()),
        Just("0".to_string()),
        Just("41".to_string()),
        Just("-7".to_string()),
        Just("01".to_string()),
        Just("1.5".to_string()),
        Just(i64::MAX.to_string()),
        Just(i64::MIN.to_string()),
        Just(String::new()),
    ]
}

/// Floats as `INCRBYFLOAT` takes them: small and large values, with and without exponents,
/// and strings both sides reject. No hexadecimal notation and no exponents beyond `f64`'s range:
/// Valkey's `long double` takes them, vkv's `f64` does not.
fn float() -> impl Strategy<Value = String> {
    prop_oneof![
        3 => "-?[0-9]{1,3}(\\.[0-9]{0,3})?",
        2 => "[-+]?[0-9]{0,20}\\.?[0-9]{1,20}([eE][-+]?[0-9]{1,2})?",
        1 => "-?[0-9]{1,3}(\\.[0-9]{1,3})?[eE][-+]?(1[0-9]{2}|2[0-9]{2})",
        1 => prop_oneof![
            Just("inf"), Just("-Infinity"), Just("nan"), Just(" 1"), Just("1 "), Just("1e"),
            Just("."), Just("1.2.3"), Just(""), Just("1e-4960"), Just("0e-9999"),
        ]
        .prop_map(String::from),
        1 => value(),
    ]
}

/// `INCRBYFLOAT` results: vkv computes in `f64`, Valkey in `long double` printed with 17
/// decimals, so the two values only agree to within `f64` rounding of the operands (the
/// increment and the old value, Valkey's result minus the increment).
fn close_floats(mine: &Norm, theirs: &Norm, incr: &str) -> bool {
    let num = |n: &Norm| match n {
        Norm::Bulk(b) => std::str::from_utf8(b).ok()?.parse::<f64>().ok(),
        _ => None,
    };
    match (num(mine), num(theirs)) {
        (Some(a), Some(b)) => {
            let incr = incr.parse::<f64>().unwrap_or(0.0).abs();
            let scale = a.abs().max(b.abs()).max(incr).max((b - incr).abs());
            (a - b).abs() <= 4.0 * f64::EPSILON * scale + 1e-17
        }
        _ => false,
    }
}

/// The float replies of `INCRBYFLOAT` (the value) and `INCREX ... BYFLOAT` (the value and the
/// increment applied) within `f64` rounding.
fn close_float_replies(argv: &[String], mine: &Norm, theirs: &Norm) -> bool {
    if argv[0] == "INCRBYFLOAT" {
        return close_floats(mine, theirs, &argv[2]);
    }
    let incr = argv
        .iter()
        .position(|a| a.eq_ignore_ascii_case("byfloat"))
        .and_then(|i| argv.get(i + 1))
        .map_or("0", String::as_str);
    let num = |n: &Norm| match n {
        Norm::Bulk(b) => std::str::from_utf8(b).ok()?.parse::<f64>().ok(),
        _ => None,
    };
    match (mine, theirs) {
        (Norm::Array(a), Norm::Array(b)) if a.len() == 2 && b.len() == 2 => {
            // the increment applied is off by the rounding of the values it was computed from
            let applied = match (num(&a[0]), num(&b[0]), num(&a[1]), num(&b[1])) {
                (Some(va), Some(vb), Some(x), Some(y)) => {
                    let scale = va.abs().max(vb.abs()).max(x.abs()).max(y.abs());
                    (x - y).abs() <= 4.0 * f64::EPSILON * scale + 1e-17
                }
                _ => false,
            };
            close_floats(&a[0], &b[0], incr) && applied
        }
        _ => false,
    }
}

/// vkv rejected `INCRBYFLOAT` (or `INCREX ... BYFLOAT`) on a number that only `long double`
/// parsing takes: a decimal too large for `f64`, or hexadecimal notation (`APPEND` can make
/// either, such as `0x0`).
fn not_an_f64(ks: &Keyspace, key: &str, mine: &Norm) -> bool {
    if *mine != Norm::Err("ERR value is not a valid float".into()) {
        return false;
    }
    let v = ks.get(key.as_bytes());
    let Ok(v) = std::str::from_utf8(v.as_deref().unwrap_or_default()) else {
        return false;
    };
    let digits = v.trim_start_matches(['-', '+']);
    let hex = digits.len() > 2 && digits[..2].eq_ignore_ascii_case("0x");
    let huge = v.parse::<f64>().is_ok_and(f64::is_infinite)
        && v.bytes()
            .all(|c| c.is_ascii_digit() || b".-+eE".contains(&c));
    hex || huge
}

/// `GETRANGE` offsets: around the ends of short values, far outside, and not a number.
fn offset() -> impl Strategy<Value = String> {
    prop_oneof![
        (-12i64..12).prop_map(|n| n.to_string()),
        Just("-100".to_string()),
        Just("100".to_string()),
        Just(i64::MIN.to_string()),
        Just(i64::MAX.to_string()),
        Just("x".to_string()),
    ]
}

fn lcs_option() -> impl Strategy<Value = Vec<String>> {
    let s = |v: &[&str]| v.iter().map(ToString::to_string).collect::<Vec<_>>();
    prop_oneof![
        Just(s(&["LEN"])),
        Just(s(&["idx"])),
        Just(s(&["IDX"])),
        Just(s(&["WITHMATCHLEN"])),
        Just(s(&["MINMATCHLEN", "2"])),
        Just(s(&["minmatchlen", "0"])),
        Just(s(&["MINMATCHLEN", "-1"])),
        Just(s(&["MINMATCHLEN", "x"])),
        Just(s(&["MINMATCHLEN"])),
        Just(s(&["FOO"])),
    ]
}

/// `INCREX` options, valid and not, in any order.
fn increx_option() -> impl Strategy<Value = Vec<String>> {
    let s = |v: &[&str]| v.iter().map(ToString::to_string).collect::<Vec<_>>();
    let int = prop_oneof![
        Just("1".to_string()),
        Just("-3".to_string()),
        Just("5".to_string()),
        Just("0".to_string()),
        Just(i64::MAX.to_string()),
        Just(i64::MIN.to_string()),
        Just("x".to_string()),
        Just("1.5".to_string()),
    ];
    let bound = prop_oneof![
        Just("0".to_string()),
        Just("10".to_string()),
        Just("-10".to_string()),
        Just("2.5".to_string()),
        Just("x".to_string()),
        Just(i64::MAX.to_string()),
        Just(i64::MIN.to_string()),
    ];
    prop_oneof![
        Just(s(&["NX"])),
        Just(s(&["xx"])),
        Just(s(&["EX", "100"])),
        Just(s(&["px", "100000"])),
        Just(s(&["EXAT", FUTURE_S])),
        Just(s(&["PXAT", FUTURE_MS])),
        Just(s(&["PXAT", "1"])),
        Just(s(&["EX", "0"])),
        Just(s(&["EX", "abc"])),
        Just(s(&["EX"])),
        Just(s(&["PERSIST"])),
        Just(s(&["enx"])),
        Just(s(&["SATURATE"])),
        Just(s(&["FOO"])),
        int.prop_map(|v| vec!["BYINT".into(), v]),
        float().prop_map(|v| vec!["byfloat".into(), v]),
        bound.clone().prop_map(|v| vec!["LBOUND".into(), v]),
        bound.prop_map(|v| vec!["UBOUND".into(), v]),
    ]
}

fn set_option() -> impl Strategy<Value = Vec<String>> {
    let s = |v: &[&str]| v.iter().map(ToString::to_string).collect::<Vec<_>>();
    prop_oneof![
        Just(s(&["NX"])),
        Just(s(&["xx"])),
        Just(s(&["GET"])),
        Just(s(&["KEEPTTL"])),
        Just(s(&["EX", "100"])),
        Just(s(&["px", "100000"])),
        Just(s(&["EXAT", FUTURE_S])),
        Just(s(&["PXAT", FUTURE_MS])),
        Just(s(&["PXAT", "1"])),
        Just(s(&["EX", "0"])),
        Just(s(&["EX", "-3"])),
        Just(s(&["EX", "abc"])),
        Just(s(&["EX"])),
        Just(s(&["EX", "9223372036854775807"])),
        Just(s(&["PX", "9223372036854775807"])),
        value().prop_map(|v| vec!["IFEQ".into(), v]),
        value().prop_map(|v| vec!["IFNE".into(), v]),
        Just(s(&["FOO"])),
    ]
}

/// The time argument of the `EXPIRE` family: relative and absolute, past, invalid, overflowing.
fn expire_time() -> impl Strategy<Value = String> {
    prop_oneof![
        Just("100".to_string()),
        Just("100000".to_string()),
        Just("0".to_string()),
        Just("-1".to_string()),
        Just("abc".to_string()),
        Just(FUTURE_S.to_string()),
        Just(FUTURE_MS.to_string()),
        Just(i64::MAX.to_string()),
        Just(i64::MIN.to_string()),
    ]
}

fn expire_flag() -> impl Strategy<Value = String> {
    prop_oneof![Just("NX"), Just("xx"), Just("GT"), Just("lt"), Just("FOO")].prop_map(String::from)
}

fn getex_option() -> impl Strategy<Value = Vec<String>> {
    let s = |v: &[&str]| v.iter().map(ToString::to_string).collect::<Vec<_>>();
    prop_oneof![
        Just(s(&["PERSIST"])),
        Just(s(&["EX", "100"])),
        Just(s(&["px", "100000"])),
        Just(s(&["EXAT", FUTURE_S])),
        Just(s(&["PXAT", FUTURE_MS])),
        Just(s(&["PXAT", "1"])),
        Just(s(&["EX", "0"])),
        Just(s(&["EX", "abc"])),
        Just(s(&["EX"])),
        Just(s(&["KEEPTTL"])),
    ]
}

fn command() -> impl Strategy<Value = Vec<String>> {
    let k = key();
    prop_oneof![
        3 => (
            prop_oneof![Just("EXPIRE"), Just("pexpire"), Just("EXPIREAT"), Just("PEXPIREAT")],
            k.clone(),
            expire_time(),
            prop::collection::vec(expire_flag(), 0..3),
        )
            // GT / LT with a relative time against a TTL of the same length set a moment
            // earlier (seconds and milliseconds pair up: 100 s and 100000 ms): the result depends on whether a millisecond passed in between, which
            // differs between the two servers
            .prop_filter("relative GT/LT", |(c, _, t, f)| {
                !(matches!(*c, "EXPIRE" | "pexpire")
                    && ["100", "100000", FUTURE_S, FUTURE_MS].contains(&t.as_str())
                    && f.iter().any(|f| f == "GT" || f == "lt"))
            })
            .prop_map(|(c, k, t, f)| {
                let mut v = vec![c.to_string(), k, t];
                v.extend(f);
                v
            }),
        1 => k.clone().prop_map(|k| vec!["PERSIST".into(), k]),
        1 => k.clone().prop_map(|k| vec!["EXPIRETIME".into(), k]),
        1 => k.clone().prop_map(|k| vec!["STRLEN".into(), k]),
        2 => (k.clone(), value()).prop_map(|(k, v)| vec!["APPEND".into(), k, v]),
        3 => (k.clone(), prop::collection::vec(increx_option(), 0..5))
            .prop_map(|(k, o)| {
                let mut c = vec!["INCREX".to_string(), k];
                c.extend(o.into_iter().flatten());
                c
            })
            // a float bound of ±2^63 - 1 is ±2^63 in `f64`: a sum just past it is not out of
            // bounds there, as it is in `long double`
            .prop_filter("BYFLOAT with an i64 limit as bound", |c| {
                let limits = [i64::MAX.to_string(), i64::MIN.to_string()];
                !(c.iter().any(|a| a.eq_ignore_ascii_case("byfloat"))
                    && c.iter().any(|a| limits.contains(a)))
            }),
        2 => (
            prop_oneof![Just("GETRANGE"), Just("substr")],
            k.clone(),
            offset(),
            offset(),
        )
            .prop_map(|(c, k, s, e)| vec![c.into(), k, s, e]),
        2 => (k.clone(), k.clone(), prop::collection::vec(lcs_option(), 0..4)).prop_map(
            |(a, b, o)| {
                let mut c = vec!["LCS".to_string(), a, b];
                c.extend(o.into_iter().flatten());
                c
            }
        ),
        2 => (
            k.clone(),
            prop_oneof![Just("0"), Just("1"), Just("3"), Just("12"), Just("-1"), Just("x")],
            value(),
        )
            .prop_map(|(k, o, v)| vec!["SETRANGE".into(), k, o.into(), v]),
        2 => (k.clone(), float()).prop_map(|(k, f)| vec!["INCRBYFLOAT".into(), k, f]),
        2 => (k.clone(), prop::collection::vec(getex_option(), 0..3)).prop_map(|(k, o)| {
            let mut c = vec!["GETEX".to_string(), k];
            c.extend(o.into_iter().flatten());
            c
        }),
        1 => prop::collection::vec(k.clone(), 1..4).prop_map(|ks| {
            let mut c = vec!["TOUCH".to_string()];
            c.extend(ks);
            c
        }),
        2 => (
            prop_oneof![Just("MSET"), Just("MSETNX")],
            prop::collection::vec((k.clone(), value()), 1..4),
            any::<bool>(),
        )
            .prop_map(|(c, kv, odd)| {
                let mut v = vec![c.to_string()];
                v.extend(kv.into_iter().flat_map(|(k, x)| [k, x]));
                if odd {
                    v.pop();
                }
                v
            }),
        2 => (
            prop::collection::vec((k.clone(), value()), 1..4),
            prop_oneof![Just(0i64), Just(1), Just(2), Just(5), Just(-1)],
            // Not a time in the past: Valkey stores such keys to expire lazily (DBSIZE counts
            // them until a read), vkv deletes them right away, as for SET.
            prop::collection::vec(set_option(), 0..3)
                .prop_filter("past PXAT", |o| !o.iter().any(|x| x == &["PXAT", "1"])),
        )
            .prop_map(|(kv, delta, o)| {
                let n = kv.len() as i64 + if delta == 5 { 5 } else { delta.min(0) };
                let mut v = vec!["MSETEX".to_string(), n.to_string()];
                v.extend(kv.into_iter().flat_map(|(k, x)| [k, x]));
                v.extend(o.into_iter().flatten());
                v
            }),
        4 => (k.clone(), value(), prop::collection::vec(set_option(), 0..3)).prop_map(|(k, v, o)| {
            let mut c = vec!["SET".to_string(), k, v];
            c.extend(o.into_iter().flatten());
            c
        }),
        2 => k.clone().prop_map(|k| vec!["GET".into(), k]),
        1 => k.clone().prop_map(|k| vec!["GETDEL".into(), k]),
        1 => prop::collection::vec(key(), 1..4).prop_map(|ks| {
            let mut c = vec!["DEL".to_string()];
            c.extend(ks);
            c
        }),
        1 => prop::collection::vec(key(), 1..4).prop_map(|ks| {
            let mut c = vec!["EXISTS".to_string()];
            c.extend(ks);
            c
        }),
        1 => (k.clone(), value()).prop_map(|(k, v)| vec!["DELIFEQ".into(), k, v]),
        2 => (k.clone(), prop_oneof![Just("IFEQ"), Just("ifne"), Just("IFXX")], value())
            .prop_map(|(k, c, v)| vec!["DELEX".into(), k, c.into(), v]),
        1 => k.clone().prop_map(|k| vec!["DELEX".into(), k, "IFEQ".into()]),
        2 => k.clone().prop_map(|k| vec!["INCR".into(), k]),
        1 => k.clone().prop_map(|k| vec!["DECR".into(), k]),
        2 => (k.clone(), value()).prop_map(|(k, v)| vec!["INCRBY".into(), k, v]),
        1 => (k.clone(), value()).prop_map(|(k, v)| vec!["DECRBY".into(), k, v]),
        1 => k.clone().prop_map(|k| vec!["TTL".into(), k]),
        1 => k.clone().prop_map(|k| vec!["PTTL".into(), k]),
        1 => k.clone().prop_map(|k| vec!["PEXPIRETIME".into(), k]),
        1 => Just(vec!["DBSIZE".into()]),
        1 => (k.clone(), prop_oneof![Just("100"), Just("0"), Just("-1"), Just("x")], value())
            .prop_map(|(k, t, v)| vec!["SETEX".into(), k, t.into(), v]),
        1 => (k.clone(), prop_oneof![Just("100000"), Just("0")], value())
            .prop_map(|(k, t, v)| vec!["PSETEX".into(), k, t.into(), v]),
        1 => (k.clone(), value()).prop_map(|(k, v)| vec!["SETNX".into(), k, v]),
        1 => (k.clone(), value()).prop_map(|(k, v)| vec!["GETSET".into(), k, v]),
        1 => prop::collection::vec(key(), 1..4).prop_map(|ks| {
            let mut c = vec!["MGET".to_string()];
            c.extend(ks);
            c
        }),
        1 => Just(vec!["GET".into()]),
        1 => Just(vec!["PING".into()]),
    ]
}

fn scan_all(
    ks: &Keyspace,
    con: &mut redis::Connection,
    pattern: &str,
) -> (Vec<Vec<u8>>, Vec<Vec<u8>>) {
    let mut mine = Vec::new();
    let mut cursor = "0".to_string();
    loop {
        let argv: Vec<Bytes> = ["SCAN", &cursor, "MATCH", pattern, "COUNT", "2"]
            .iter()
            .map(|s| Bytes::copy_from_slice(s.as_bytes()))
            .collect();
        let Reply::Array(parts) = exec(ks, &argv).reply else {
            panic!()
        };
        let (Reply::Bulk(next), Reply::Array(keys)) = (&parts[0], &parts[1]) else {
            panic!()
        };
        mine.extend(keys.iter().map(|k| match k {
            Reply::Bulk(b) => b.to_vec(),
            _ => panic!(),
        }));
        cursor = String::from_utf8(next.to_vec()).unwrap();
        if cursor == "0" {
            break;
        }
    }
    let mut theirs: Vec<Vec<u8>> = redis::cmd("SCAN")
        .cursor_arg(0)
        .arg("MATCH")
        .arg(pattern)
        .clone()
        .iter::<Vec<u8>>(con)
        .unwrap()
        .map(|r| r.unwrap())
        .collect();
    mine.sort();
    theirs.sort();
    theirs.dedup();
    (mine, theirs)
}

/// `KEYS pattern` on vkv and Valkey, sorted.
fn keys_both(
    ks: &Keyspace,
    con: &mut redis::Connection,
    pattern: &str,
) -> (Vec<Vec<u8>>, Vec<Vec<u8>>) {
    let argv = [
        Bytes::from_static(b"KEYS"),
        Bytes::copy_from_slice(pattern.as_bytes()),
    ];
    let Reply::Array(keys) = exec(ks, &argv).reply else {
        panic!()
    };
    let mut mine: Vec<Vec<u8>> = keys
        .iter()
        .map(|k| match k {
            Reply::Bulk(b) => b.to_vec(),
            _ => panic!(),
        })
        .collect();
    let mut theirs: Vec<Vec<u8>> = redis::cmd("KEYS").arg(pattern).query(con).unwrap();
    mine.sort();
    theirs.sort();
    (mine, theirs)
}

/// A connection to database `db` of the Valkey server of `VKV_VALKEY_URL` (each test has its
/// own: tests run in parallel and flush it) and a runner for `VKV_DIFF_CASES` cases, or `None`
/// (with a note) to skip.
fn valkey(db: i64) -> Option<(std::cell::RefCell<redis::Connection>, TestRunner)> {
    let Ok(url) = std::env::var("VKV_VALKEY_URL") else {
        eprintln!("VKV_VALKEY_URL not set: skipping the Valkey differential test");
        return None;
    };
    let client = redis::Client::open(url).unwrap();
    let mut con = client.get_connection().unwrap();
    let _: () = redis::cmd("SELECT").arg(db).query(&mut con).unwrap();
    let con = std::cell::RefCell::new(con);
    let runner = TestRunner::new(PtConfig {
        cases: std::env::var("VKV_DIFF_CASES")
            .ok()
            .and_then(|c| c.parse().ok())
            .unwrap_or(300),
        ..PtConfig::default()
    });
    Some((con, runner))
}

/// One command on both sides, the replies normalized.
fn both(ks: &Keyspace, con: &mut redis::Connection, argv: &[String]) -> (Norm, Norm) {
    let name = argv[0].to_ascii_lowercase();
    let vkv_argv: Vec<Bytes> = argv
        .iter()
        .map(|a| Bytes::copy_from_slice(a.as_bytes()))
        .collect();
    let mine = timing(&name, from_vkv(exec(ks, &vkv_argv).reply));
    let mut c = redis::cmd(&argv[0]);
    for a in &argv[1..] {
        c.arg(a);
    }
    let theirs = timing(&name, from_valkey(c.query::<redis::Value>(con)));
    (mine, theirs)
}

#[test]
fn replies_match_valkey() {
    let Some((con, mut runner)) = valkey(0) else {
        return;
    };
    let result = runner.run(&prop::collection::vec(command(), 1..40), |script| {
        let mut con = con.borrow_mut();
        let con = &mut *con;
        let _: () = redis::cmd("FLUSHDB").query(con).unwrap();
        let ks = Keyspace::new(Config::default(), Arc::new(SystemClock));
        for argv in &script {
            let (mine, theirs) = both(&ks, con, argv);
            let float_cmd = argv[0] == "INCRBYFLOAT" || argv[0] == "INCREX";
            // a value only `long double` parsing takes (vkv rejects it), or a float result
            // within `f64` rounding: continue from Valkey's stored value, so later replies stay
            // comparable
            if float_cmd
                && mine != theirs
                && (not_an_f64(&ks, &argv[1], &mine) || close_float_replies(argv, &mine, &theirs))
            {
                let stored: Option<Vec<u8>> = redis::cmd("GET").arg(&argv[1]).query(con).unwrap();
                let sync: Vec<&[u8]> = match &stored {
                    Some(v) => vec![b"SET", argv[1].as_bytes(), v, b"KEEPTTL"],
                    None => vec![b"DEL", argv[1].as_bytes()],
                };
                exec(
                    &ks,
                    &sync
                        .iter()
                        .map(|a| Bytes::copy_from_slice(a))
                        .collect::<Vec<_>>(),
                );
                continue;
            }
            if mine != theirs {
                return Err(TestCaseError::fail(format!(
                    "{argv:?}\n  vkv:    {mine:?}\n  valkey: {theirs:?}"
                )));
            }
        }
        for pattern in ["*", "a", "[ab]", "n*", "?"] {
            let (mine, theirs) = scan_all(&ks, con, pattern);
            prop_assert_eq!(mine, theirs, "SCAN MATCH {}", pattern);
        }
        for pattern in ["*", "a", "[ab]", "[^a]*", "n*", "?", "\\a*", "*[b-c]"] {
            let (mine, theirs) = keys_both(&ks, con, pattern);
            prop_assert_eq!(mine, theirs, "KEYS {}", pattern);
        }
        Ok(())
    });
    if let Err(e) = result {
        panic!("{e}");
    }
}
