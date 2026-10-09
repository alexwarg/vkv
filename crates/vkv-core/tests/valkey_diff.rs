//! Differential test: random command sequences against vkv-core and a real Valkey 9 must give
//! identical replies and leave identical keyspaces.
//!
//! Needs a Valkey server it may flush:
//! `VKV_VALKEY_URL=redis://127.0.0.1:6399 cargo test -p vkv-core --test valkey_diff`
//! Skipped (with a note) when `VKV_VALKEY_URL` is not set.

use bytes::Bytes;
use proptest::prelude::*;
use proptest::test_runner::{Config as PtConfig, TestCaseError, TestRunner};
use std::sync::Arc;
use vkv_core::cmd::{Reply, exec};
use vkv_core::{Config, Keyspace, SystemClock};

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
        ("ttl" | "pttl" | "pexpiretime", Norm::Int(v)) if v > 0 => Norm::Int(1),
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
        Just("".to_string()),
    ]
}

fn set_option() -> impl Strategy<Value = Vec<String>> {
    let s = |v: &[&str]| v.iter().map(|s| s.to_string()).collect::<Vec<_>>();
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

fn command() -> impl Strategy<Value = Vec<String>> {
    let k = key();
    prop_oneof![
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

#[test]
fn replies_match_valkey() {
    let Ok(url) = std::env::var("VKV_VALKEY_URL") else {
        eprintln!("VKV_VALKEY_URL not set: skipping the Valkey differential test");
        return;
    };
    let client = redis::Client::open(url).unwrap();
    let con = std::cell::RefCell::new(client.get_connection().unwrap());

    let mut runner = TestRunner::new(PtConfig {
        cases: std::env::var("VKV_DIFF_CASES")
            .ok()
            .and_then(|c| c.parse().ok())
            .unwrap_or(300),
        ..PtConfig::default()
    });
    let result = runner.run(&prop::collection::vec(command(), 1..40), |script| {
        let mut con = con.borrow_mut();
        let con = &mut *con;
        let _: () = redis::cmd("FLUSHDB").query(con).unwrap();
        let ks = Keyspace::new(Config::default(), Arc::new(SystemClock));
        for argv in &script {
            let name = argv[0].to_ascii_lowercase();
            let vkv_argv: Vec<Bytes> = argv
                .iter()
                .map(|a| Bytes::copy_from_slice(a.as_bytes()))
                .collect();
            let mine = timing(&name, from_vkv(exec(&ks, &vkv_argv).reply));
            let mut c = redis::cmd(&argv[0]);
            for a in &argv[1..] {
                c.arg(a);
            }
            let theirs = timing(&name, from_valkey(c.query::<redis::Value>(con)));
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
        Ok(())
    });
    if let Err(e) = result {
        panic!("{e}");
    }
}
