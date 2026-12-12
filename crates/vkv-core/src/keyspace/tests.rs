#![expect(clippy::cast_possible_wrap, reason = "small test values")]

use super::*;
use crate::clock::ManualClock;

const T0_MS: u64 = 1_800_000_000_000;

fn ks_with(origin: u64, keep_deleted: bool) -> (Keyspace, Arc<ManualClock>) {
    let clock = Arc::new(ManualClock::new(T0_MS * 1000));
    let ks = Keyspace::new(
        Config {
            origin: OriginId(origin),
            shards: 4,
            keep_deleted,
            ..Config::default()
        },
        clock.clone(),
    );
    (ks, clock)
}

fn ks() -> (Keyspace, Arc<ManualClock>) {
    ks_with(1, true)
}

/// A value, as reads return it.
fn v(s: impl AsRef<[u8]>) -> Val {
    Val::from(s.as_ref())
}

fn b(s: &str) -> Bytes {
    Bytes::copy_from_slice(s.as_bytes())
}

#[test]
fn set_get_del() {
    let (ks, _) = ks();
    let w = ks.local();
    assert!(w.set("k", "v", SetOpts::new()).unwrap().reply.applied);
    assert_eq!(ks.get(b"k"), Some(v("v")));
    assert_eq!(ks.exists(&["k", "k", "nope"]), 2);
    assert_eq!(ks.dbsize(), 1);
    assert_eq!(w.del(["k", "nope"]).reply, 1);
    assert_eq!(ks.get(b"k"), None);
    assert_eq!(ks.dbsize(), 0);
    assert_eq!(ks.stats().deleted, 1, "deletion marker kept");
    assert!(ks.entry(b"k").unwrap().is_deleted());
}

#[test]
fn set_conditions() {
    let (ks, _) = ks();
    let w = ks.local();
    assert!(!w.set("k", "1", SetOpts::new().xx()).unwrap().reply.applied);
    assert!(w.set("k", "1", SetOpts::new().nx()).unwrap().reply.applied);
    assert!(!w.set("k", "2", SetOpts::new().nx()).unwrap().reply.applied);
    assert!(w.set("k", "2", SetOpts::new().xx()).unwrap().reply.applied);
    assert!(
        !w.set("k", "3", SetOpts::new().if_eq("1"))
            .unwrap()
            .reply
            .applied
    );
    assert!(
        w.set("k", "3", SetOpts::new().if_eq("2"))
            .unwrap()
            .reply
            .applied
    );
    assert!(
        !w.set("k", "4", SetOpts::new().if_ne("3"))
            .unwrap()
            .reply
            .applied
    );
    assert!(
        w.set("k", "4", SetOpts::new().if_ne("x"))
            .unwrap()
            .reply
            .applied
    );
    assert!(
        !w.set("missing", "x", SetOpts::new().if_eq("x"))
            .unwrap()
            .reply
            .applied
    );
    assert!(
        w.set("missing2", "x", SetOpts::new().if_ne("x"))
            .unwrap()
            .reply
            .applied
    );
    // GET returns the old value whether or not the condition held
    let out = w.set("k", "5", SetOpts::new().nx().get()).unwrap();
    assert_eq!(
        out.reply,
        SetReply {
            applied: false,
            old: Some(v("4"))
        }
    );
    assert!(out.effects.is_empty());
    assert_eq!(ks.get(b"k"), Some(v("4")));
}

#[test]
fn set_expiry_options() {
    let (ks, clock) = ks();
    let w = ks.local();
    w.set("ex", "v", SetOpts::new().ex(10)).unwrap();
    w.set("px", "v", SetOpts::new().px(1500)).unwrap();
    w.set(
        "exat",
        "v",
        SetOpts::new().exat((T0_MS / 1000 + 100) as i64),
    )
    .unwrap();
    w.set("pxat", "v", SetOpts::new().pxat((T0_MS + 2000) as i64))
        .unwrap();
    assert_eq!(ks.ttl(b"ex"), 10);
    assert_eq!(ks.pttl(b"px"), 1500);
    assert_eq!(ks.ttl(b"px"), 2, "rounded like Valkey");
    assert_eq!(ks.ttl(b"exat"), 100);
    assert_eq!(ks.pexpiretime(b"pxat"), (T0_MS + 2000) as i64);
    assert_eq!(ks.ttl(b"nope"), -2);
    w.set("plain", "v", SetOpts::new()).unwrap();
    assert_eq!(ks.ttl(b"plain"), -1);

    // KEEPTTL keeps, a plain SET clears
    w.set("ex", "v2", SetOpts::new().keep_ttl()).unwrap();
    assert_eq!(ks.ttl(b"ex"), 10);
    w.set("ex", "v3", SetOpts::new()).unwrap();
    assert_eq!(ks.ttl(b"ex"), -1);

    // expiry: `now > at`
    clock.advance_ms(1500);
    assert_eq!(
        ks.get(b"px"),
        Some(v("v")),
        "not expired at exactly expire_at"
    );
    clock.advance_ms(1);
    assert_eq!(ks.get(b"px"), None);
    assert_eq!(ks.ttl(b"px"), -2);
    assert!(
        w.set("px", "new", SetOpts::new().nx())
            .unwrap()
            .reply
            .applied,
        "expired = missing"
    );
}

#[test]
fn set_invalid_expire() {
    let (ks, _) = ks();
    let w = ks.local();
    for opts in [
        SetOpts::new().ex(0),
        SetOpts::new().ex(-1),
        SetOpts::new().px(0),
        SetOpts::new().ex(i64::MAX / 1000 + 1),
        SetOpts::new().px(i64::MAX),
        SetOpts::new().exat(0),
        SetOpts::new().pxat(-5),
    ] {
        assert_eq!(
            w.set("k", "v", opts.clone()).unwrap_err(),
            Error::InvalidExpire("set"),
            "{opts:?}"
        );
    }
}

#[test]
fn set_with_past_expiry_deletes() {
    let (ks, _) = ks();
    let w = ks.local();
    w.set("k", "v", SetOpts::new()).unwrap();
    let out = w.set("k", "x", SetOpts::new().pxat(1)).unwrap();
    assert!(out.reply.applied);
    assert!(matches!(out.effects[0].op, EffectOp::Del { .. }));
    assert_eq!(ks.get(b"k"), None);
    // on a missing key: nothing to do, no effect
    let out = w.set("m", "x", SetOpts::new().pxat(1)).unwrap();
    assert!(out.reply.applied && out.effects.is_empty());
}

#[test]
fn getdel_and_delifeq() {
    let (ks, _) = ks();
    let w = ks.local();
    w.set("k", "v", SetOpts::new()).unwrap();
    assert_eq!(w.get_del("k").reply, Some(v("v")));
    assert_eq!(w.get_del("k").reply, None);
    w.set("l", "me", SetOpts::new()).unwrap();
    assert_eq!(w.del_if_eq("l", b"other").reply, 0);
    assert_eq!(w.del_if_eq("l", b"me").reply, 1);
    assert_eq!(w.del_if_eq("l", b"me").reply, 0);
}

#[test]
fn incr_semantics() {
    let (ks, _) = ks();
    let w = ks.local();
    assert_eq!(w.incr_by("c", 5).unwrap().reply, 5);
    assert_eq!(w.incr_by("c", -7).unwrap().reply, -2);
    assert_eq!(ks.get(b"c"), Some(v("-2")));

    // a plain integer string becomes the counter's base; TTL is kept
    w.set("p", "40", SetOpts::new().ex(100)).unwrap();
    assert_eq!(w.incr_by("p", 2).unwrap().reply, 42);
    assert_eq!(ks.ttl(b"p"), 100);

    // SET replaces a counter with a plain value
    w.set("c", "10", SetOpts::new()).unwrap();
    assert_eq!(w.incr_by("c", 1).unwrap().reply, 11);

    for bad in [
        "x",
        "1.5",
        " 1",
        "+1",
        "01",
        "-0",
        "",
        "99999999999999999999",
    ] {
        w.set("bad", bad, SetOpts::new()).unwrap();
        assert_eq!(
            w.incr_by("bad", 1).unwrap_err(),
            Error::NotInteger,
            "{bad:?}"
        );
    }
    w.set("max", i64::MAX.to_string(), SetOpts::new()).unwrap();
    assert_eq!(w.incr_by("max", 1).unwrap_err(), Error::Overflow);
    assert_eq!(ks.get(b"max"), Some(v(i64::MAX.to_string())), "unchanged");
}

#[test]
fn scope_mismatch() {
    let (ks, _) = ks();
    let w = ks.local();
    w.set("n", "v", SetOpts::new().scope(Scope::Node)).unwrap();
    assert_eq!(
        w.set("n", "v", SetOpts::new()).unwrap_err(),
        Error::ScopeMismatch
    );
    assert_eq!(w.incr_by("n", 1).unwrap_err(), Error::ScopeMismatch);
    w.del(["n"]);
    assert!(
        w.set("n", "v", SetOpts::new()).is_ok(),
        "a marker does not pin the scope"
    );
}

#[test]
fn local_stamps_increase_and_are_inline() {
    let (ks, _) = ks();
    let w = ks.local();
    let s1 = w.set("a", "1", SetOpts::new()).unwrap().effects[0].stamp();
    let s2 = w.set("a", "2", SetOpts::new()).unwrap().effects[0].stamp();
    assert!(s2 > s1);
    assert_eq!(ks.entry(b"a").unwrap().stamp, s2);
    let s3 = w.del(["a"]).effects[0].stamp();
    assert!(s3 > s2);
    assert_eq!(
        ks.entry(b"a").unwrap().stamp,
        s3,
        "the marker keeps the clock"
    );
}

#[test]
fn fixed_writer_is_deterministic() {
    let (a, _) = ks_with(1, true);
    let (b_, _) = ks_with(2, true);
    let stamp = Stamp::new(Hlc::new(T0_MS * 1000 + 5, 0), OriginId(9), 1);
    for ks in [&a, &b_] {
        let w = ks.at(stamp, T0_MS);
        w.set("k", "v", SetOpts::new().px(1000)).unwrap();
        w.incr_by("c", 3).unwrap();
    }
    assert_eq!(a.entries(), b_.entries());
    assert!(a.hlc() >= stamp.hlc, "the local clock follows fixed stamps");
}

#[test]
fn apply_lww() {
    let (ks, _) = ks();
    let s = |w, o, q| Stamp::new(Hlc::new(w, 0), OriginId(o), q);
    let set = |v: &str, st| Effect {
        key: b("k").into(),
        scope: Scope::Global,
        op: EffectOp::Set {
            value: b(v).into(),
            expire_at: None,
            stamp: st,
        },
    };
    assert!(ks.apply(&set("a", s(10, 1, 1))));
    assert!(!ks.apply(&set("old", s(9, 1, 2))));
    assert!(!ks.apply(&set("a", s(10, 1, 1))), "idempotent");
    // equal HLC: tie-break by origin, then seq
    assert!(ks.apply(&set("b", s(10, 2, 1))));
    assert!(!ks.apply(&set("c", s(10, 1, 99))));
    assert_eq!(ks.get(b"k"), Some(v("b")));
    // a delete marker blocks older writes
    let del = Effect {
        key: b("k").into(),
        scope: Scope::Global,
        op: EffectOp::Del { stamp: s(20, 1, 1) },
    };
    assert!(ks.apply(&del));
    assert!(!ks.apply(&set("late", s(15, 3, 1))), "no resurrection");
    assert_eq!(ks.get(b"k"), None);
    assert!(ks.apply(&set("new", s(21, 1, 1))));
    assert_eq!(ks.get(b"k"), Some(v("new")));
    // other scope is rejected
    let node = Effect {
        key: b("k").into(),
        scope: Scope::Node,
        op: EffectOp::Del { stamp: s(30, 1, 1) },
    };
    assert!(!ks.apply(&node));
}

#[test]
fn apply_ignores_expiry() {
    let (ks, clock) = ks();
    let st = Stamp::new(Hlc::new(T0_MS * 1000, 0), OriginId(5), 1);
    ks.apply(&Effect {
        key: b("k").into(),
        scope: Scope::Global,
        op: EffectOp::Set {
            value: b("v").into(),
            expire_at: Some(T0_MS + 10),
            stamp: st,
        },
    });
    clock.advance_ms(100);
    assert_eq!(ks.expire_cycle(10), 1);
    let older = Stamp::new(Hlc::new(T0_MS * 1000 - 1, 0), OriginId(5), 0);
    let applied = ks.apply(&Effect {
        key: b("k").into(),
        scope: Scope::Global,
        op: EffectOp::Set {
            value: b("stale").into(),
            expire_at: None,
            stamp: older,
        },
    });
    assert!(
        !applied,
        "the expired key's marker still orders by its clock"
    );
}

#[test]
fn active_expiry_and_markers() {
    let (ks, clock) = ks();
    let w = ks.local();
    for i in 0..10 {
        w.set(format!("k{i}"), "v", SetOpts::new().px(100 + i))
            .unwrap();
    }
    w.set("keep", "v", SetOpts::new()).unwrap();
    clock.advance_ms(105);
    assert_eq!(ks.expire_cycle(100), 5);
    assert_eq!(ks.dbsize(), 6);
    clock.advance_ms(100);
    assert_eq!(ks.expire_cycle(2), 2, "bounded batch");
    assert_eq!(ks.expire_cycle(100), 3);
    let st = ks.stats();
    assert_eq!((st.keys, st.deleted, st.expired), (1, 10, 10));

    let (plain, clock) = ks_with(1, false);
    plain.local().set("k", "v", SetOpts::new().px(1)).unwrap();
    plain.local().set("d", "v", SetOpts::new()).unwrap();
    plain.local().del(["d"]);
    clock.advance_ms(5);
    assert_eq!(plain.expire_cycle(10), 1);
    let st = plain.stats();
    assert_eq!(
        (st.keys, st.deleted),
        (0, 0),
        "no markers without keep_deleted"
    );
}

#[test]
fn gc_deleted_rules() {
    let (ks, clock) = ks();
    let w = ks.local();
    for i in 0..20 {
        w.set(format!("k{i}"), "v", SetOpts::new()).unwrap();
        w.del(&[format!("k{i}")]);
        clock.advance_ms(1000);
    }
    assert_eq!(ks.stats().deleted, 20);
    let mid = ks.entry(b"k4").unwrap().stamp.hlc;

    // acked: everything up to the watermark
    let st = ks.gc_deleted(GcParams {
        watermark: Some(mid),
        ..Default::default()
    });
    assert_eq!(
        (st.acked, st.limit, st.timeout, st.unacked_floor),
        (5, 0, 0, None)
    );

    // timeout: older than 10 s (now = T0 + 20 s)
    let st = ks.gc_deleted(GcParams {
        timeout_us: 10_000_000,
        ..Default::default()
    });
    assert_eq!(st.timeout, 5);
    assert_eq!(st.unacked_floor, Some(ks_hlc_of_marker_before(&ks, 10)));

    // limit: exactly 4 left in the whole keyspace, the newest ones
    let st = ks.gc_deleted(GcParams {
        max_deleted: 4,
        ..Default::default()
    });
    assert_eq!(st.limit, 6);
    assert_eq!(ks.stats().deleted, 4);
    for i in 16..20 {
        assert!(
            ks.entry(format!("k{i}").as_bytes()).is_some(),
            "k{i} is among the newest"
        );
    }
}

/// The HLC of the marker `k{i-1}`, which the timeout GC removed last.
fn ks_hlc_of_marker_before(_ks: &Keyspace, i: u64) -> Hlc {
    // markers were created at T0 + n s, with the deleting write one tick after the set
    Hlc::new((T0_MS + (i - 1) * 1000) * 1000, 1)
}

#[test]
fn scan_returns_every_key_once() {
    let (ks, _) = ks();
    let w = ks.local();
    for i in 0..500 {
        w.set(format!("user:{i}"), "v", SetOpts::new()).unwrap();
    }
    for i in 0..50 {
        w.set(format!("other:{i}"), "v", SetOpts::new()).unwrap();
    }
    w.del(["user:7"]);

    let collect = |pattern: Option<&[u8]>, count| {
        let mut cursor = 0;
        let mut all = Vec::new();
        loop {
            let (next, keys) = ks.scan(cursor, pattern, count).unwrap();
            all.extend(keys);
            if next == 0 {
                break;
            }
            cursor = next;
        }
        all.sort();
        all
    };
    let all = collect(None, 7);
    assert_eq!(all.len(), 549);
    assert_eq!(all.windows(2).filter(|w| w[0] == w[1]).count(), 0);
    assert_eq!(collect(Some(b"user:*"), 10).len(), 499);
    assert_eq!(collect(Some(b"user:1?"), 3).len(), 10);
    assert_eq!(collect(Some(b"user:42"), 1), vec![b("user:42")]);
    assert_eq!(collect(Some(b"*:4[0-9]"), 1000).len(), 20);
    // stateless cursors: any value is a position, and a page can be read again
    assert!(ks.scan(12345, None, 10).is_ok());
    let (next, page) = ks.scan(0, None, 10).unwrap();
    assert_eq!(ks.scan(0, None, 10).unwrap(), (next, page));
    assert_eq!(
        ks.scan(next, None, 10).unwrap(),
        ks.scan(next, None, 10).unwrap()
    );
}

#[test]
fn scan_cursors_at_every_shard_count() {
    for shards in [1, 2, 64, 1024] {
        let (ks, _) = ks_shards(shards);
        let w = ks.local();
        for i in 0..300 {
            w.set(format!("k{i}"), "v", SetOpts::new()).unwrap();
        }
        for count in [1, 7, 1000] {
            let (mut cursor, mut all) = (0, Vec::new());
            loop {
                let (next, keys) = ks.scan(cursor, None, count).unwrap();
                assert_eq!(next & SCAN_THEN_CURSOR, 0);
                all.extend(keys);
                if next == 0 {
                    break;
                }
                cursor = next;
            }
            all.sort();
            let mut want: Vec<Bytes> = (0..300).map(|i| b(&format!("k{i}"))).collect();
            want.sort();
            assert_eq!(all, want, "shards {shards} count {count}: each key once");
        }
    }
}

#[test]
fn keys_match_the_pattern() {
    let (ks, _) = ks();
    let w = ks.local();
    for i in 0..30 {
        w.set(format!("user:{i}"), "v", SetOpts::new()).unwrap();
    }
    w.set("user:*", "literal star", SetOpts::new()).unwrap();
    w.set("users", "v", SetOpts::new()).unwrap();
    w.incr_by("hits", 1).unwrap();
    w.del(["user:7"]);
    let sorted = |p: &[u8]| {
        let mut k = ks.keys(p);
        k.sort();
        k
    };
    assert_eq!(sorted(b"*").len(), 32);
    assert_eq!(sorted(b"user:*").len(), 30);
    assert_eq!(sorted(b"user:1?").len(), 10);
    assert_eq!(sorted(b"user:7"), Vec::<Bytes>::new());
    assert_eq!(sorted(b"user:8"), vec![b("user:8")]);
    assert_eq!(sorted(b"user"), Vec::<Bytes>::new());
    assert!(
        sorted(b"user\\*").is_empty(),
        "an escaped star matches only itself"
    );
    assert_eq!(sorted(b"user:\\*"), vec![b("user:*")]);
    assert_eq!(sorted(b"h?ts"), vec![b("hits")]);
    assert_eq!(sorted(b"*[s]"), vec![b("hits"), b("users")]);
}

#[test]
fn scan_survives_concurrent_writes() {
    let (ks, _) = ks();
    let w = ks.local();
    for i in 0..100 {
        w.set(format!("stable:{i:03}"), "v", SetOpts::new())
            .unwrap();
    }
    let mut cursor = 0;
    let mut seen = Vec::new();
    let mut round = 0;
    loop {
        let (next, keys) = ks.scan(cursor, None, 5).unwrap();
        seen.extend(keys);
        // churn: add and delete other keys between calls
        w.set(format!("churn:{round}"), "v", SetOpts::new())
            .unwrap();
        w.del(&[format!("churn:{}", round / 2)]);
        round += 1;
        if next == 0 {
            break;
        }
        cursor = next;
    }
    let stable: Vec<_> = seen.iter().filter(|k| k.starts_with(b"stable:")).collect();
    assert_eq!(
        stable.len(),
        100,
        "every key present for the whole scan, exactly once"
    );
}

#[test]
fn prefix_ops() {
    let (ks, _) = ks();
    let w = ks.local();
    for k in ["apv:1", "apv:2", "apc:1", "acv:1"] {
        w.set(k, k, SetOpts::new()).unwrap();
    }
    let mut got = ks.scan_prefix(b"apv:");
    got.sort();
    assert_eq!(
        got,
        vec![
            (Key::new("apv:1"), v("apv:1")),
            (Key::new("apv:2"), v("apv:2"))
        ]
    );
    assert_eq!(w.del_prefix(b"ap").reply, 3);
    assert_eq!(ks.dbsize(), 1);
}

fn ks_mem(max_memory: usize, eviction: Eviction) -> (Keyspace, Arc<ManualClock>) {
    let clock = Arc::new(ManualClock::new(T0_MS * 1000));
    let ks = Keyspace::new(
        Config {
            shards: 4,
            max_memory,
            eviction,
            ..Config::default()
        },
        clock.clone(),
    );
    (ks, clock)
}

#[test]
fn memory_accounting() {
    let (ks, _) = ks();
    let w = ks.local();
    for i in 0..1000 {
        w.set(format!("key:{i:04}"), "x".repeat(100), SetOpts::new())
            .unwrap();
    }
    let st = ks.stats();
    let per_entry = st.memory / 1000;
    assert!(
        (200..300).contains(&per_entry),
        "{per_entry} bytes per entry"
    );
    assert!(ks.used_memory().abs_diff(st.memory) <= 4 * MEM_REPORT_STEP);
    w.del_prefix(b"key:");
    let st = ks.stats();
    assert!(st.memory < 1000 * 120, "markers are small: {}", st.memory);
    ks.gc_deleted(GcParams {
        max_deleted: 1,
        ..Default::default()
    });
    assert!(ks.stats().memory < 4 * 200);
}

#[test]
fn allkeys_lru_evicts_cold_keys() {
    let (ks, clock) = ks_mem(512 * 1024, Eviction::AllKeysLru);
    let w = ks.local();
    // hot keys, read every "second"
    for i in 0..100 {
        w.set(format!("hot:{i}"), "x".repeat(1000), SetOpts::new())
            .unwrap();
    }
    // LRU has 1 s resolution, as in Valkey: reads and writes happen in different seconds
    let mut hot_misses = 0;
    for round in 0..20 {
        clock.advance_ms(1000);
        for i in 0..100 {
            let k = format!("hot:{i}");
            if ks.get(k.as_bytes()).is_none() {
                // used like a cache: a miss re-fills the key
                hot_misses += 1;
                w.set(k, "x".repeat(1000), SetOpts::new()).unwrap();
            }
        }
        clock.advance_ms(1000);
        for i in 0..100 {
            w.set(
                format!("cold:{round}:{i}"),
                "x".repeat(1000),
                SetOpts::new(),
            )
            .unwrap();
        }
    }
    let st = ks.stats();
    assert!(st.evicted > 1000, "{st:?}");
    assert!(ks.used_memory() <= 512 * 1024 + 4 * MEM_REPORT_STEP + 2000);
    assert!(
        hot_misses <= 40,
        "≤ 2 % of 2000 hot reads miss: {hot_misses}"
    );
    let hot = (0..100)
        .filter(|i| ks.get(format!("hot:{i}").as_bytes()).is_some())
        .count();
    assert!(hot >= 90, "most hot keys survive: {hot}");
}

#[test]
fn mem_report_step_follows_the_limit() {
    assert_eq!(mem_report_step(0, 64), MEM_REPORT_STEP, "no limit: coarse");
    assert_eq!(
        mem_report_step(256 << 20, 64),
        MEM_REPORT_STEP,
        "large limits: coarse"
    );
    assert_eq!(
        mem_report_step(1 << 20, 64),
        512,
        "~3 % of the limit over all shards"
    );
    assert_eq!(mem_report_step(1 << 10, 64), MEM_REPORT_STEP_MIN);
}

/// Many shards and a small limit: each shard holds only a few KiB. With a fixed 16 KiB report
/// step, a shard never reported its evictions, the total stayed high and eviction emptied
/// the keyspace (or evicted in bursts far below the limit).
#[test]
fn eviction_keeps_memory_near_the_limit() {
    const MAX: usize = 1 << 20;
    let ks = Keyspace::new(
        Config {
            shards: 64,
            max_memory: MAX,
            eviction: Eviction::AllKeysLru,
            keep_deleted: false,
            ..Config::default()
        },
        Arc::new(ManualClock::new(T0_MS * 1000)),
    );
    let w = ks.local();
    let value = vec![b'x'; 1024];
    let mut lowest = usize::MAX;
    for i in 0..5_000 {
        w.set(format!("page:{i:05}"), value.as_slice(), SetOpts::new())
            .unwrap();
        if i >= 2_000 {
            lowest = lowest.min(ks.stats().memory);
        }
    }
    let st = ks.stats();
    let per_entry = st.memory / st.keys;
    assert!(
        lowest >= MAX * 9 / 10,
        "never far below the limit: {lowest}"
    );
    assert!(
        st.memory <= MAX + MAX / 20,
        "not far above it: {}",
        st.memory
    );
    assert!(st.keys >= MAX * 9 / 10 / per_entry, "{} keys kept", st.keys);

    // NoEviction refuses near the limit, not a whole report step per shard past it
    let strict = Keyspace::new(
        Config {
            shards: 64,
            max_memory: MAX,
            eviction: Eviction::NoEviction,
            keep_deleted: false,
            ..Config::default()
        },
        Arc::new(ManualClock::new(T0_MS * 1000)),
    );
    let fit = (0..5_000)
        .take_while(|i| {
            strict
                .local()
                .set(format!("page:{i:05}"), value.as_slice(), SetOpts::new())
                .is_ok()
        })
        .count();
    let ideal = MAX / per_entry;
    assert!(
        fit.abs_diff(ideal) <= ideal / 20,
        "{fit} written, {ideal} fit"
    );
}

#[test]
fn noeviction_refuses_writes() {
    let (ks, _) = ks_mem(64 * 1024, Eviction::NoEviction);
    let w = ks.local();
    let mut refused = None;
    for i in 0..10_000 {
        if let Err(e) = w.set(format!("k{i}"), "x".repeat(1000), SetOpts::new()) {
            refused = Some((i, e));
            break;
        }
    }
    let (i, e) = refused.expect("refused at some point");
    assert_eq!(e, Error::Oom);
    assert!(i > 30);
    assert_eq!(
        e.to_string(),
        "OOM command not allowed when used memory > 'maxmemory'."
    );
    assert_eq!(w.incr_by("c", 1).unwrap_err(), Error::Oom);
    // deletes still work and free memory
    w.del_prefix(b"k");
    ks.gc_deleted(GcParams {
        max_deleted: 1,
        ..Default::default()
    });
    assert!(w.set("again", "v", SetOpts::new()).is_ok());
}

#[test]
fn hit_miss_stats() {
    let (ks, _) = ks();
    ks.local().set("a", "1", SetOpts::new()).unwrap();
    ks.get(b"a");
    ks.get(b"a");
    ks.get(b"b");
    let st = ks.stats();
    assert_eq!((st.hits, st.misses), (2, 1));
}

#[test]
fn snapshot_chunks_and_merge_roundtrip() {
    let (src, _) = ks_with(1, true);
    let w = src.local();
    for i in 0..300 {
        w.set(format!("k{i}"), format!("v{i}"), SetOpts::new().px(100_000))
            .unwrap();
    }
    for i in 0..50 {
        w.incr_by(format!("c{i}"), i - 25).unwrap();
    }
    w.del(["k1", "k2"]);
    let snap = src.snapshot();
    assert_eq!(snap.len(), 350);
    let (dst, _) = ks_with(2, true);
    let mut cursor = SnapshotCursor::default();
    let mut n = 0;
    while !cursor.is_done() {
        let chunk = snap.next_chunk(&mut cursor, 7);
        assert!(chunk.len() <= 7);
        n += chunk.len();
        for e in chunk {
            for eff in e.to_effects() {
                assert!(dst.apply(&eff));
            }
        }
    }
    assert_eq!(n, 350);
    assert_eq!(dst.entries(), src.entries());
    // merging again changes nothing
    let mut cursor = SnapshotCursor::default();
    while !cursor.is_done() {
        for e in snap.next_chunk(&mut cursor, 1000) {
            for eff in e.to_effects() {
                assert!(!dst.apply(&eff));
            }
        }
    }
}

#[test]
fn empty_counter_with_newer_epoch_replaces_older_counter() {
    let (ks, _) = ks();
    ks.local().incr_by("c", 1).unwrap(); // epoch: the zero horizon
    let newer = Stamp::new(Hlc::new(T0_MS * 1000 + 50, 0), OriginId(7), 0);
    let applied = ks.apply(&Effect {
        key: b("c").into(),
        scope: Scope::Global,
        op: EffectOp::Counter {
            epoch: newer,
            base: 0,
            origin: OriginId(0),
            part: Part::default(),
            expire_at: None,
        },
    });
    assert!(applied);
    assert_eq!(ks.get(b"c"), Some(v("0")));
    assert_eq!(ks.entry(b"c").unwrap().stamp, newer);
}

fn ks_shards(shards: usize) -> (Keyspace, Arc<ManualClock>) {
    let clock = Arc::new(ManualClock::new(T0_MS * 1000));
    let ks = Keyspace::new(
        Config {
            shards,
            // the same order in every keyspace: tests compare runs on two of them
            hash_seed: Some(7),
            ..Config::default()
        },
        clock.clone(),
    );
    (ks, clock)
}

/// Keys under several prefixes over 16 shards, some deleted, some expired.
fn prefix_fixture() -> (Keyspace, Arc<ManualClock>) {
    let (ks, clock) = ks_shards(16);
    let w = ks.local();
    for i in 0..400 {
        let p = ["a:", "ab:", "b:"][i % 3];
        let opts = if i % 7 == 0 {
            SetOpts::new().px(10)
        } else {
            SetOpts::new()
        };
        w.set(format!("{p}{i}"), "v", opts).unwrap();
        if i % 5 == 0 {
            w.del(&[format!("{p}{i}")]);
        }
    }
    clock.advance_ms(100);
    (ks, clock)
}

#[test]
fn del_prefix_in_steps_deletes_what_one_go_does() {
    let (whole, _) = prefix_fixture();
    let one = whole.local().del_prefix(b"a");
    assert!(one.reply > 100);
    for budget in 1..=7 {
        let (ks, _) = prefix_fixture();
        let w = ks.local();
        let mut run = DelPrefixRun::new(b("a"));
        let mut effects = Vec::new();
        let mut reply = 0;
        while !run.is_done() {
            let before = effects.len();
            reply += w.del_prefix_step(&mut run, budget, &mut effects);
            assert!(effects.len() - before <= budget, "budget {budget}");
        }
        assert_eq!(reply, one.reply, "budget {budget}");
        assert_eq!(effects[..], one.effects[..], "budget {budget}");
        assert_eq!(ks.entries(), whole.entries(), "budget {budget}");
    }
    assert!(!whole.has_prefix(b"a"));
    assert!(whole.has_prefix(b"b:"));
}

#[test]
fn del_prefix_in_steps_takes_keys_written_ahead_of_it() {
    let (ks, _) = ks_shards(1);
    let w = ks.local();
    // the run goes in hash order: pick keys by their hashes
    let hash = |k: &str| ks.shards[0].read().map.hash(k.as_bytes());
    let mut keys: Vec<String> = (0..20).map(|i| format!("p:{i}")).collect();
    keys.sort_by_key(|k| hash(k));
    let [behind, first, ahead, last] = [2, 5, 10, 15].map(|i| keys[i].clone());
    for k in [&first, &last] {
        w.set(k.clone(), "v", SetOpts::new()).unwrap();
    }
    let mut run = DelPrefixRun::new(b("p:"));
    let mut effects = Vec::new();
    assert_eq!(w.del_prefix_step(&mut run, 1, &mut effects), 1);
    w.set(behind.clone(), "v", SetOpts::new()).unwrap(); // behind the run: stays
    w.set(ahead, "v", SetOpts::new()).unwrap(); // ahead: deleted
    while !run.is_done() {
        w.del_prefix_step(&mut run, 1, &mut effects);
    }
    let left: Vec<_> = ks.scan_prefix(b"p:").into_iter().map(|(k, _)| k).collect();
    assert_eq!(left, vec![b(&behind)]);
}

#[test]
fn has_prefix_skips_markers_and_expired_keys() {
    let (ks, clock) = ks();
    let w = ks.local();
    assert!(!ks.has_prefix(b"x"));
    w.set("x:1", "v", SetOpts::new()).unwrap();
    w.del(["x:1"]);
    w.set("x:2", "v", SetOpts::new().px(10)).unwrap();
    w.set("y", "v", SetOpts::new()).unwrap();
    assert!(ks.has_prefix(b"x"));
    clock.advance_ms(20);
    assert!(!ks.has_prefix(b"x"));
    assert!(ks.has_prefix(b""));
}

/// Markers over 16 shards, deleted at different times; some keys rewritten after.
fn marker_fixture() -> (Keyspace, Arc<ManualClock>, Vec<Hlc>) {
    let (ks, clock) = ks_shards(16);
    let w = ks.local();
    let mut stamps = Vec::new();
    for i in 0..300u64 {
        // a bit out of key order, so the oldest markers are spread over the shards
        let k = format!("k{}", (i * 37) % 300);
        w.set(k.clone(), "v", SetOpts::new()).unwrap();
        w.del(std::slice::from_ref(&k));
        stamps.push(ks.entry(k.as_bytes()).unwrap().stamp.hlc);
        clock.advance_ms(10);
    }
    (ks, clock, stamps)
}

#[test]
fn gc_in_steps_matches_one_go() {
    let (_, _, stamps) = marker_fixture();
    let cases = [
        GcParams {
            watermark: Some(stamps[40]),
            ..Default::default()
        },
        GcParams {
            timeout_us: 2_000_000,
            ..Default::default()
        },
        GcParams {
            max_deleted: 50,
            ..Default::default()
        },
        GcParams {
            watermark: Some(stamps[20]),
            max_deleted: 120,
            timeout_us: 2_500_000,
        },
    ];
    for params in cases {
        let (whole, clock, _) = marker_fixture();
        let now = clock.now_us();
        let want = whole.gc_deleted_at(params, now);
        for budget in [1, 2, 3, 7, 64] {
            let (ks, _, _) = marker_fixture();
            let mut run = ks.gc_start(params, now);
            while !run.step(&ks, budget) {
                if let GcPhase::Limit { heads: Some(h), .. } = &run.phase {
                    assert!(h.len() <= 16, "one head per shard at most");
                }
            }
            assert_eq!(run.stats(), want, "{params:?} budget {budget}");
            assert_eq!(ks.entries(), whole.entries(), "{params:?} budget {budget}");
        }
    }
}

#[test]
fn gc_limit_removes_the_oldest_markers_of_the_whole_keyspace() {
    let (ks, _, stamps) = marker_fixture();
    let st = ks.gc_deleted(GcParams {
        max_deleted: 50,
        ..Default::default()
    });
    assert_eq!((st.limit, ks.stats().deleted), (250, 50));
    let mut kept: Vec<Hlc> = ks.entries().iter().map(|e| e.stamp.hlc).collect();
    kept.sort();
    assert_eq!(kept, stamps[250..].to_vec());
    assert_eq!(st.unacked_floor, Some(stamps[249]));
}

#[test]
fn mm_gc_in_steps_raises_the_horizon_as_one_go() {
    let (whole, clock, stamps) = marker_fixture();
    let now = clock.now_us();
    let want = whole.mm_gc(Some(stamps[30]), 100, 0, now);
    let (ks, _, _) = marker_fixture();
    let mut run = ks.mm_gc_start(Some(stamps[30]), 100, 0, now);
    let mut horizon = ks.counter_horizon();
    while !run.step(&ks, 5) {
        // raised as markers go, never lowered
        assert!(ks.counter_horizon() >= horizon);
        horizon = ks.counter_horizon();
    }
    assert_eq!(run.stats(), want);
    assert_eq!(ks.counter_horizon(), whole.counter_horizon());
    assert_eq!(ks.gc_boundary(), whole.gc_boundary());
    assert_eq!(ks.entries(), whole.entries());
}

#[test]
fn flush_hands_the_old_shards_to_drop_off_task() {
    let jobs: Arc<Mutex<Vec<DropJob>>> = Arc::default();
    let sink = jobs.clone();
    let clock = Arc::new(ManualClock::new(T0_MS * 1000));
    let ks = Keyspace::new(
        Config {
            shards: 4,
            drop_off_task: Some(DropOffTask(Arc::new(move |job| sink.lock().push(job)))),
            ..Config::default()
        },
        clock,
    );
    let w = ks.local();
    for i in 0..1000 {
        w.set(format!("k{i}"), "v", SetOpts::new()).unwrap();
    }
    // stamps compete per key, so per shard: the shard of `k` must keep its clock
    let stamp = w.set("k", "v", SetOpts::new()).unwrap().effects[0]
        .stamp()
        .hlc;
    ks.flush_local();
    assert_eq!(
        (ks.dbsize(), ks.stats().memory, ks.used_memory()),
        (0, 0, 0)
    );
    assert_eq!(jobs.lock().len(), 1);
    for job in jobs.lock().drain(..) {
        job();
    }
    assert_eq!(
        ks.used_memory(),
        0,
        "dropping the old shards changes no total"
    );
    w.set("k", "v", SetOpts::new()).unwrap();
    assert!(ks.entry(b"k").unwrap().stamp.hlc > stamp, "clocks kept");
}

#[test]
fn in_flight_stamps_hold_the_floor_until_they_land() {
    let (ks, clock) = ks();
    assert_eq!(ks.in_flight_floor(), None);
    let a = ks.tick_in_flight(1);
    clock.advance_ms(5);
    let b = ks.tick_in_flight(1);
    // from another thread: another part
    let c = std::thread::scope(|s| s.spawn(|| ks.tick_in_flight(1)).join().unwrap());
    assert!(a < b && b < c);
    assert_eq!(ks.in_flight_floor(), Some(a));
    ks.landed(1, &mut [a]);
    assert_eq!(ks.in_flight_floor(), Some(b));
    // landing an unknown stamp of the same epoch changes nothing
    ks.landed(1, &mut [Hlc::new(1, 0)]);
    assert_eq!(ks.in_flight_floor(), Some(b));
    // a batch, in any order
    ks.landed(1, &mut [c, b]);
    assert_eq!(ks.in_flight_floor(), None);
}

#[test]
fn a_later_epoch_releases_the_stamps_of_older_ones() {
    let (ks, _) = ks();
    let old = ks.tick_in_flight(3);
    let new = std::thread::scope(|s| s.spawn(|| ks.tick_in_flight(4)).join().unwrap());
    // an apply of term 3 keeps both
    ks.landed(3, &mut []);
    assert_eq!(ks.in_flight_floor(), Some(old));
    // the first apply of term 4: the term-3 proposal was dropped
    ks.landed(4, &mut []);
    assert_eq!(ks.in_flight_floor(), Some(new));
    ks.landed(5, &mut []);
    assert_eq!(ks.in_flight_floor(), None);
}

// --- expiry within a version ---------------------------------------------------------------------

/// Two clusters' keyspaces (origins 1 and 2), each with its own clock at `T0_MS`.
/// `b` is a keyspace in these tests.
fn bs(s: &str) -> Bytes {
    b(s)
}

fn pair() -> ((Keyspace, Arc<ManualClock>), (Keyspace, Arc<ManualClock>)) {
    (ks_with(1, true), ks_with(2, true))
}

fn tick(clocks: &[&Arc<ManualClock>]) {
    for c in clocks {
        c.advance_ms(1);
    }
}

fn apply_all(ks: &Keyspace, effects: &[Effect]) {
    for e in effects {
        ks.apply(e);
    }
}

/// Both keyspaces hold the same entry for `key`.
fn assert_converged(a: &Keyspace, b: &Keyspace, key: &[u8]) {
    assert_eq!(a.entry(key), b.entry(key), "entries differ");
}

#[test]
fn expire_commands_locally() {
    let (ks, clock) = ks();
    let w = ks.local();
    let t = |time| ExpireTime::Px(time);
    let none = ExpireCond::default();
    assert_eq!(w.expire("k", t(100), none).unwrap().reply, 0, "missing key");
    w.set("k", "v", SetOpts::new()).unwrap();
    let nx = ExpireCond { nx: true, ..none };
    let xx = ExpireCond { xx: true, ..none };
    let gt = ExpireCond { gt: true, ..none };
    let lt = ExpireCond { lt: true, ..none };
    assert_eq!(
        w.expire("k", t(100), xx).unwrap().reply,
        0,
        "XX without TTL"
    );
    assert_eq!(
        w.expire("k", t(100), gt).unwrap().reply,
        0,
        "GT: no TTL is infinite"
    );
    assert_eq!(w.expire("k", t(100), nx).unwrap().reply, 1);
    assert_eq!(ks.pexpiretime(b"k"), (T0_MS + 100) as i64);
    assert_eq!(w.expire("k", t(50), gt).unwrap().reply, 0);
    // a later expiry raises it within the version
    let version = ks.entry(b"k").unwrap().stamp;
    let out = w.expire("k", t(200), gt).unwrap();
    assert_eq!(out.reply, 1);
    assert_eq!(
        out.effects[0].op,
        EffectOp::Expire {
            version,
            expire_at: T0_MS + 200
        }
    );
    assert_eq!(ks.entry(b"k").unwrap().stamp, version);
    assert_eq!(
        w.expire("k", t(200), none).unwrap().effects.len(),
        0,
        "the same expiry changes nothing"
    );
    assert_eq!(w.expire("k", t(300), lt).unwrap().reply, 0);
    // an earlier one is a new version with the same value
    let out = w.expire("k", t(150), lt).unwrap();
    assert_eq!(out.reply, 1);
    assert!(matches!(
        &out.effects[0].op,
        EffectOp::Set { value, expire_at: Some(at), stamp } if value == &bs("v")
            && *at == T0_MS + 150 && *stamp > version
    ));
    assert_eq!(ks.pttl(b"k"), 150);
    assert_eq!(ks.ttl(b"k"), 0);
    assert_eq!(ks.expiretime(b"k"), ((T0_MS + 150 + 500) / 1000) as i64);

    assert_eq!(w.persist("k").reply, 1);
    assert_eq!(ks.pttl(b"k"), -1);
    assert_eq!(w.persist("k").reply, 0, "no TTL left");

    // absolute times, seconds, overflow
    assert_eq!(
        w.expire("k", ExpireTime::ExAt((T0_MS / 1000 + 10) as i64), none)
            .unwrap()
            .reply,
        1
    );
    assert_eq!(ks.pexpiretime(b"k"), (T0_MS + 10_000) as i64);
    assert_eq!(
        w.expire("k", ExpireTime::Ex(i64::MAX), none)
            .unwrap_err()
            .to_string(),
        "ERR invalid expire time in 'expire' command"
    );
    assert_eq!(
        w.expire("k", ExpireTime::Px(i64::MAX), none)
            .unwrap_err()
            .to_string(),
        "ERR invalid expire time in 'pexpire' command"
    );

    // a time not in the future deletes, with a marker
    let out = w.expire("k", ExpireTime::Px(-1), none).unwrap();
    assert_eq!(out.reply, 1);
    assert!(matches!(out.effects[0].op, EffectOp::Del { .. }));
    assert_eq!(ks.get(b"k"), None);
    assert!(ks.entry(b"k").unwrap().is_deleted());

    // EXPIREAT 0 on a live key deletes as well
    w.set("z", "v", SetOpts::new()).unwrap();
    assert_eq!(w.expire("z", ExpireTime::PxAt(0), none).unwrap().reply, 1);
    assert_eq!(ks.exists(&["z"]), 0);
    clock.advance_ms(1);
}

#[test]
fn getex_and_touch() {
    let (ks, _) = ks();
    let w = ks.local();
    assert_eq!(w.get_ex("k", GetEx::Ex(10)).unwrap().reply, None);
    w.set("k", "v", SetOpts::new()).unwrap();
    let out = w.get_ex("k", GetEx::Keep).unwrap();
    assert_eq!((out.reply, out.effects.len()), (Some(v("v")), 0));
    let out = w.get_ex("k", GetEx::Ex(10)).unwrap();
    assert_eq!(out.reply, Some(v("v")));
    assert_eq!(ks.pttl(b"k"), 10_000);
    assert!(matches!(out.effects[0].op, EffectOp::Expire { .. }));
    let out = w.get_ex("k", GetEx::Persist).unwrap();
    assert!(matches!(
        out.effects[0].op,
        EffectOp::Set {
            expire_at: None,
            ..
        }
    ));
    assert_eq!(ks.pttl(b"k"), -1);
    assert_eq!(
        w.get_ex("k", GetEx::Persist).unwrap().effects.len(),
        0,
        "PERSIST without a TTL changes nothing"
    );
    for bad in [GetEx::Ex(0), GetEx::Px(-1), GetEx::Ex(i64::MAX)] {
        assert_eq!(
            w.get_ex("k", bad).unwrap_err().to_string(),
            "ERR invalid expire time in 'getex' command"
        );
    }
    // an absolute time in the past deletes, the value is still returned
    let out = w.get_ex("k", GetEx::PxAt(1)).unwrap();
    assert_eq!(out.reply, Some(v("v")));
    assert_eq!(ks.get(b"k"), None);

    w.set("a", "1", SetOpts::new()).unwrap();
    assert_eq!(ks.touch(&["a", "a", "nope"]), 2);
}

#[test]
fn mset_semantics() {
    let (ks, _) = ks();
    let w = ks.local();
    let pairs = |kv: &[(&str, &str)]| -> Vec<Kv> {
        kv.iter().map(|(k, v)| Kv::new(k.as_bytes(), *v)).collect()
    };
    let out = w
        .mset(pairs(&[("a", "1"), ("b", "2"), ("a", "3")]), SetOpts::new())
        .unwrap();
    assert!(out.reply);
    assert_eq!(out.effects.len(), 2, "one write per key");
    assert_eq!(ks.get(b"a"), Some(v("3")), "the last value of a key wins");
    // NX: nothing if any key exists
    let out = w
        .mset(pairs(&[("c", "1"), ("a", "x")]), SetOpts::new().nx())
        .unwrap();
    assert!(!out.reply && out.effects.is_empty());
    assert_eq!(ks.get(b"c"), None);
    // XX with an expiry
    assert!(
        w.mset(
            pairs(&[("a", "4"), ("b", "5")]),
            SetOpts::new().xx().px(500)
        )
        .unwrap()
        .reply
    );
    assert_eq!(ks.pttl(b"b"), 500);
    // KEEPTTL copies each key's expiry into the new version
    let before = ks.entry(b"a").unwrap();
    w.mset(pairs(&[("a", "6")]), SetOpts::new().keep_ttl())
        .unwrap();
    let after = ks.entry(b"a").unwrap();
    assert_eq!(after.expire_at(), before.expire_at());
    assert!(after.stamp > before.stamp);
    assert_eq!(
        w.mset(pairs(&[("a", "1")]), SetOpts::new().get())
            .unwrap_err(),
        Error::Syntax
    );
    assert_eq!(
        w.mset(pairs(&[("a", "1")]), SetOpts::new().ex(0))
            .unwrap_err()
            .to_string(),
        "ERR invalid expire time in 'msetex' command"
    );
    assert_eq!(
        w.mset(pairs(&[("a", "1")]), SetOpts::new().scope(Scope::Node))
            .unwrap_err(),
        Error::ScopeMismatch
    );
}

/// The worked case: `SET k v EX 10` on A concurrent with `EXPIREAT k T` (later) on B. The
/// `EXPIREAT` belongs to the version the `SET` replaced, so the result is the `SET` with its own
/// expiry, whichever stamp is newer and in either delivery order.
#[test]
fn set_with_ex_and_concurrent_expireat_converge() {
    for expire_last in [true, false] {
        let ((a, ca), (b, cb)) = pair();
        let init = a.local().set("k", "v0", SetOpts::new()).unwrap().effects;
        apply_all(&b, &init);
        tick(&[&ca, &cb]);
        let t = T0_MS + 60_000;
        let expireat = |b: &Keyspace| {
            b.local()
                .expire("k", ExpireTime::PxAt(t as i64), ExpireCond::default())
                .unwrap()
                .effects
        };
        let (set, exp) = if expire_last {
            let set = a.local().set("k", "v", SetOpts::new().ex(10)).unwrap();
            tick(&[&ca, &cb]);
            (set.effects, expireat(&b))
        } else {
            let exp = expireat(&b);
            tick(&[&ca, &cb]);
            (
                a.local()
                    .set("k", "v", SetOpts::new().ex(10))
                    .unwrap()
                    .effects,
                exp,
            )
        };
        assert!(matches!(exp[0].op, EffectOp::Expire { .. }));
        apply_all(&a, &exp);
        apply_all(&b, &set);
        assert_converged(&a, &b, b"k");
        assert_eq!(a.get(b"k"), Some(v("v")), "the SET's value survives");
        let EffectOp::Set { expire_at, .. } = set[0].op else {
            panic!()
        };
        assert_eq!(a.entry(b"k").unwrap().expire_at(), expire_at);
        assert!(expire_at.unwrap() < t);
    }
}

/// Concurrent later expiries of one version: the latest wins on every node, in any order.
#[test]
fn later_expiries_of_one_version_converge_to_the_latest() {
    let ((a, ca), (b, cb)) = pair();
    apply_all(
        &b,
        &a.local()
            .set("k", "v", SetOpts::new().px(100))
            .unwrap()
            .effects,
    );
    tick(&[&ca, &cb]);
    let ea = a
        .local()
        .expire("k", ExpireTime::Px(5_000), ExpireCond::default())
        .unwrap()
        .effects;
    let eb = b.local().get_ex("k", GetEx::Px(3_000)).unwrap().effects;
    apply_all(&a, &eb);
    apply_all(&b, &ea);
    apply_all(&b, &eb); // resent
    assert_converged(&a, &b, b"k");
    assert_eq!(a.pexpiretime(b"k"), (T0_MS + 1 + 5_000) as i64);
    // a snapshot merge of an older state of the version changes nothing
    let mut stale = a.entry(b"k").unwrap();
    stale.set_expire_at(Some(T0_MS + 100));
    for e in stale.to_effects() {
        assert!(!a.apply(&e));
    }
}

/// Shortening a TTL or `PERSIST` is a new version with the same value: it races a concurrent
/// `SET` like another `SET`.
#[test]
fn shortening_a_ttl_races_a_concurrent_set() {
    for persist_last in [true, false] {
        let ((a, ca), (b, cb)) = pair();
        apply_all(
            &b,
            &a.local()
                .set("k", "v0", SetOpts::new().ex(100))
                .unwrap()
                .effects,
        );
        tick(&[&ca, &cb]);
        let (set, persist) = if persist_last {
            let s = a
                .local()
                .set("k", "v", SetOpts::new().ex(10))
                .unwrap()
                .effects;
            tick(&[&ca, &cb]);
            (s, b.local().persist("k").effects)
        } else {
            let p = b.local().persist("k").effects;
            tick(&[&ca, &cb]);
            (
                a.local()
                    .set("k", "v", SetOpts::new().ex(10))
                    .unwrap()
                    .effects,
                p,
            )
        };
        apply_all(&a, &persist);
        apply_all(&b, &set);
        assert_converged(&a, &b, b"k");
        let want = if persist_last {
            (Some(v("v0")), -1)
        } else {
            (Some(v("v")), (T0_MS + 2 + 10_000) as i64)
        };
        assert_eq!((a.get(b"k"), a.pexpiretime(b"k")), want);
    }
}

/// An expiry in the past is a delete and competes with a concurrent `SET` by LWW.
#[test]
fn past_expire_is_a_delete_against_a_concurrent_set() {
    for expire_last in [true, false] {
        let ((a, ca), (b, cb)) = pair();
        apply_all(
            &b,
            &a.local().set("k", "v0", SetOpts::new()).unwrap().effects,
        );
        tick(&[&ca, &cb]);
        let past = ExpireTime::PxAt(1);
        let (set, del) = if expire_last {
            let s = a.local().set("k", "v", SetOpts::new()).unwrap().effects;
            tick(&[&ca, &cb]);
            (
                s,
                b.local()
                    .expire("k", past, ExpireCond::default())
                    .unwrap()
                    .effects,
            )
        } else {
            let d = b
                .local()
                .expire("k", past, ExpireCond::default())
                .unwrap()
                .effects;
            tick(&[&ca, &cb]);
            (a.local().set("k", "v", SetOpts::new()).unwrap().effects, d)
        };
        assert!(matches!(del[0].op, EffectOp::Del { .. }));
        apply_all(&a, &del);
        apply_all(&b, &set);
        assert_converged(&a, &b, b"k");
        let want = if expire_last { None } else { Some(v("v")) };
        assert_eq!((a.get(b"k"), b.get(b"k")), (want.clone(), want));
    }
}

/// An expiry aimed at a value that was deleted and written again elsewhere is dropped, even if
/// its stamp is newer: the new value keeps its own (no) TTL.
#[test]
fn expiry_of_a_replaced_version_is_dropped() {
    let ((a, ca), (b, cb)) = pair();
    apply_all(
        &b,
        &a.local().set("k", "old", SetOpts::new()).unwrap().effects,
    );
    tick(&[&ca, &cb]);
    let mut from_a = a.local().del(["k"]).effects;
    tick(&[&ca, &cb]);
    from_a.extend(a.local().set("k", "new", SetOpts::new()).unwrap().effects);
    tick(&[&ca, &cb]);
    let from_b = b
        .local()
        .expire("k", ExpireTime::Px(60_000), ExpireCond::default())
        .unwrap()
        .effects;
    assert!(!a.apply(&from_b[0]));
    apply_all(&b, &from_a);
    assert_converged(&a, &b, b"k");
    assert_eq!(a.get(b"k"), Some(v("new")));
    assert_eq!(a.pexpiretime(b"k"), -1);
}

/// `SET … KEEPTTL` is a new version with a copy of the TTL: a concurrent `EXPIRE` of the old
/// version is dropped.
#[test]
fn keepttl_set_and_concurrent_expire_converge() {
    let ((a, ca), (b, cb)) = pair();
    apply_all(
        &b,
        &a.local()
            .set("k", "v0", SetOpts::new().ex(100))
            .unwrap()
            .effects,
    );
    tick(&[&ca, &cb]);
    let from_b = b
        .local()
        .expire("k", ExpireTime::Px(600_000), ExpireCond::default())
        .unwrap()
        .effects;
    tick(&[&ca, &cb]);
    let from_a = a
        .local()
        .set("k", "v", SetOpts::new().keep_ttl())
        .unwrap()
        .effects;
    apply_all(&a, &from_b);
    apply_all(&b, &from_a);
    assert_converged(&a, &b, b"k");
    assert_eq!(a.get(b"k"), Some(v("v")));
    assert_eq!(a.pexpiretime(b"k"), (T0_MS + 100_000) as i64);
}

/// An `EXPIRE` from one origin can arrive before the `SET` from another it was applied to: it
/// waits in a placeholder (which hides the older value), and every side converges.
#[test]
fn expire_before_its_value_arrives_converges() {
    let ((a, ca), (b, cb)) = pair();
    let (c, cc) = ks_with(3, true);
    let old = c.local().set("k", "old", SetOpts::new()).unwrap().effects;
    apply_all(&a, &old);
    apply_all(&b, &old);
    tick(&[&ca, &cb, &cc]);
    let set = c
        .local()
        .set("k", "v", SetOpts::new().ex(100))
        .unwrap()
        .effects;
    apply_all(&a, &set);
    tick(&[&ca, &cb, &cc]);
    let t = T0_MS + 600_000;
    let exp = a
        .local()
        .expire("k", ExpireTime::PxAt(t as i64), ExpireCond::default())
        .unwrap()
        .effects;
    // b gets a's EXPIRE before c's SET
    assert!(b.apply(&exp[0]));
    assert_eq!(b.get(b"k"), None, "the placeholder hides the older value");
    assert_eq!(b.dbsize(), 0);
    assert!(b.entry(b"k").unwrap().is_placeholder());
    apply_all(&b, &set);
    apply_all(&c, &exp);
    assert_converged(&a, &b, b"k");
    assert_converged(&a, &c, b"k");
    assert_eq!(b.get(b"k"), Some(v("v")));
    assert_eq!(b.pexpiretime(b"k"), t as i64);
    // a snapshot of the placeholder carries it, and the older value does not replace it
    let (d, _) = ks_with(4, true);
    let (e, _) = ks_with(5, true);
    d.apply(&exp[0]);
    apply_all(&e, &old);
    for eff in d.entry(b"k").unwrap().to_effects() {
        e.apply(&eff);
    }
    apply_all(&d, &old);
    assert_converged(&d, &e, b"k");
    // a delete newer than the version replaces the placeholder
    let (f, _) = ks_with(6, true);
    f.apply(&exp[0]);
    let del = c.local().del(["k"]).effects;
    apply_all(&f, &del);
    apply_all(&f, &set);
    assert_converged(&c, &f, b"k");
    assert!(f.entry(b"k").unwrap().is_deleted());
}

/// A delete and a concurrent `EXPIRE` of the old value: the key stays deleted, and the markers
/// agree; a value written between them does not get the `EXPIRE`.
#[test]
fn delete_and_concurrent_newer_expire_converge() {
    let ((a, ca), (b, cb)) = pair();
    apply_all(
        &b,
        &a.local().set("k", "v", SetOpts::new()).unwrap().effects,
    );
    tick(&[&ca, &cb]);
    let del = a.local().del(["k"]).effects;
    tick(&[&ca, &cb]);
    let exp = b
        .local()
        .expire("k", ExpireTime::Px(60_000), ExpireCond::default())
        .unwrap()
        .effects;
    apply_all(&a, &exp);
    apply_all(&b, &del);
    assert_converged(&a, &b, b"k");
    assert_eq!((a.get(b"k"), b.get(b"k")), (None, None));
    let (c, _) = ks_with(3, true);
    let d = del[0].stamp().hlc;
    let between = Stamp::new(Hlc::new(d.wall, d.logical + 1), OriginId(3), 0);
    let set = Effect {
        key: bs("k").into(),
        scope: Scope::Global,
        op: EffectOp::Set {
            value: bs("w").into(),
            expire_at: None,
            stamp: between,
        },
    };
    for ks in [&a, &b, &c] {
        ks.apply(&set);
    }
    apply_all(&c, &del);
    apply_all(&c, &exp);
    assert_converged(&a, &b, b"k");
    assert_converged(&a, &c, b"k");
    assert_eq!(a.get(b"k"), Some(v("w")));
    assert_eq!(
        a.pexpiretime(b"k"),
        -1,
        "the EXPIRE was for the deleted value"
    );
}

/// `INCRBY` and a later expiry of the same counter merge; shortening the TTL restarts the
/// counter at its value with a new epoch, which drops concurrent increments of the old one.
#[test]
fn counter_and_concurrent_expire_converge() {
    let ((a, ca), (b, cb)) = pair();
    apply_all(&b, &a.local().incr_by("c", 1).unwrap().effects);
    tick(&[&ca, &cb]);
    let exp = b
        .local()
        .expire("c", ExpireTime::Px(60_000), ExpireCond::default())
        .unwrap()
        .effects;
    assert!(matches!(exp[0].op, EffectOp::Expire { .. }));
    let inc = a.local().incr_by("c", 5).unwrap().effects;
    apply_all(&a, &exp);
    apply_all(&b, &inc);
    assert_converged(&a, &b, b"c");
    assert_eq!(a.get(b"c"), Some(v("6")));
    assert_eq!(a.pexpiretime(b"c"), (T0_MS + 1 + 60_000) as i64);

    tick(&[&ca, &cb]);
    let inc = a.local().incr_by("c", 10).unwrap().effects;
    tick(&[&ca, &cb]);
    let persist = b.local().persist("c").effects;
    assert!(matches!(persist[0].op, EffectOp::Counter { base: 6, .. }));
    apply_all(&a, &persist);
    apply_all(&b, &inc);
    assert_converged(&a, &b, b"c");
    assert_eq!(
        a.get(b"c"),
        Some(v("6")),
        "the older epoch's increment is lost"
    );
    assert_eq!(a.pttl(b"c"), -1);
    assert_eq!(
        a.local().incr_by("c", 1).unwrap().reply,
        7,
        "the counter goes on"
    );
}

/// A counter created where the key expired or was deleted is a version of its own: it does
/// not inherit the dead entry's expiry where that entry is still live, and counters created
/// concurrently on two nodes still share the epoch.
#[test]
fn counter_on_a_dead_key_is_a_new_version() {
    let ((a, ca), (b, cb)) = pair();
    let set = a
        .local()
        .set("k", "5", SetOpts::new().px(10))
        .unwrap()
        .effects;
    apply_all(&b, &set);
    ca.advance_ms(20);
    a.expire_cycle(10);
    let inc = a.local().incr_by("k", 1).unwrap().effects;
    let EffectOp::Counter {
        epoch, expire_at, ..
    } = inc[0].op
    else {
        panic!()
    };
    assert_eq!((epoch.seq, expire_at), (1, None));
    assert_eq!(epoch.hlc, set[0].stamp().hlc);
    apply_all(&b, &inc); // b still holds the expiring "5"
    assert_converged(&a, &b, b"k");
    cb.advance_ms(20);
    assert_eq!(b.get(b"k"), Some(v("1")));
    // both delete it, then both create a counter
    let del = a.local().del(["k"]).effects;
    apply_all(&b, &del);
    let ia = a.local().incr_by("k", 1).unwrap().effects;
    let ib = b.local().incr_by("k", 2).unwrap().effects;
    apply_all(&a, &ib);
    apply_all(&b, &ia);
    assert_converged(&a, &b, b"k");
    assert_eq!(a.get(b"k"), Some(v("3")));
}

/// A locally expired key's marker keeps the stamp, not the expiry: a resent write of that
/// version or a later expiry of it does not bring the key back.
#[test]
fn expiry_marker_keeps_the_version() {
    let (ks, clock) = ks();
    let set = ks
        .local()
        .set("k", "v", SetOpts::new().px(10))
        .unwrap()
        .effects;
    let before = ks.entry(b"k").unwrap();
    clock.advance_ms(20);
    assert_eq!(ks.expire_cycle(10), 1);
    let m = ks.entry(b"k").unwrap();
    assert!(m.is_deleted() && !m.is_placeholder());
    assert_eq!((m.stamp, m.expire_at()), (before.stamp, None));
    assert_eq!(ks.expire_cycle(10), 0, "markers are not indexed for expiry");
    assert!(!ks.apply(&set[0]));
    let raise = Effect {
        key: bs("k").into(),
        scope: Scope::Global,
        op: EffectOp::Expire {
            version: before.stamp,
            expire_at: T0_MS + 1_000_000,
        },
    };
    assert!(!ks.apply(&raise));
    assert_eq!(ks.get(b"k"), None);
}

#[test]
fn append_and_setrange_semantics() {
    let (ks, _) = ks();
    let w = ks.local();
    assert_eq!(w.append("k", "", Scope::Global).unwrap().reply, 0);
    assert_eq!(ks.get(b"k"), Some(v(""))); // created, though empty
    assert_eq!(w.append("k", "ab", Scope::Global).unwrap().reply, 2);
    assert_eq!(w.append("k", "c", Scope::Global).unwrap().reply, 3);
    assert_eq!(ks.get(b"k"), Some(v("abc")));

    assert_eq!(w.set_range("k", 1, "XY", Scope::Global).unwrap().reply, 3);
    assert_eq!(ks.get(b"k"), Some(v("aXY")));
    assert_eq!(w.set_range("k", 5, "z", Scope::Global).unwrap().reply, 6);
    assert_eq!(ks.get(b"k"), Some(v(b"aXY\0\0z")));
    // an empty value writes nothing, and creates no key
    let o = w.set_range("k", 100, "", Scope::Global).unwrap();
    assert_eq!((o.reply, o.effects.len()), (6, 0));
    let o = w.set_range("new", 100, "", Scope::Global).unwrap();
    assert_eq!((o.reply, o.effects.len()), (0, 0));
    assert_eq!(ks.exists(&[b"new"]), 0);
    assert_eq!(w.set_range("new", 2, "x", Scope::Global).unwrap().reply, 3);
    assert_eq!(ks.get(b"new"), Some(v(b"\0\0x")));
    assert_eq!(
        w.set_range("k", -1, "x", Scope::Global).unwrap_err(),
        Error::OffsetOutOfRange
    );
    // a counter is rewritten as its decimal value
    w.incr_by("n", 41).unwrap();
    assert_eq!(w.append("n", "0", Scope::Global).unwrap().reply, 3);
    assert_eq!(ks.get(b"n"), Some(v("410")));
    assert!(matches!(
        ks.entry(b"n").unwrap().value(),
        ValueRef::Bytes(_)
    ));
}

#[test]
fn string_length_limit() {
    let clock = Arc::new(ManualClock::new(T0_MS * 1000));
    let ks = Keyspace::new(
        Config {
            max_string_len: 4,
            ..Config::default()
        },
        clock,
    );
    let w = ks.local();
    // APPEND does not check the length of a new key
    assert_eq!(w.append("k", "abcde", Scope::Global).unwrap().reply, 5);
    assert_eq!(
        w.append("k", "f", Scope::Global).unwrap_err(),
        Error::StringTooLong
    );
    assert_eq!(w.set_range("s", 3, "x", Scope::Global).unwrap().reply, 4);
    assert_eq!(
        w.set_range("s", 4, "x", Scope::Global).unwrap_err(),
        Error::StringTooLong
    );
    assert_eq!(
        w.set_range("s", i64::MAX, "x", Scope::Global).unwrap_err(),
        Error::StringTooLong
    );
}

#[test]
fn incr_by_float_semantics() {
    let (ks, _) = ks();
    let w = ks.local();
    assert_eq!(
        w.incr_by_float("f", b"10.5", Scope::Global).unwrap().reply,
        b("10.5")
    );
    assert_eq!(
        w.incr_by_float("f", b"0.1", Scope::Global).unwrap().reply,
        b("10.6")
    );
    assert_eq!(ks.get(b"f"), Some(v("10.6")));
    assert_eq!(
        w.incr_by_float("f", b"x", Scope::Global).unwrap_err(),
        Error::NotFloat
    );
    w.set("s", "abc", SetOpts::new()).unwrap();
    assert_eq!(
        w.incr_by_float("s", b"1", Scope::Global).unwrap_err(),
        Error::NotFloat
    );
    assert_eq!(
        w.incr_by_float("f", b"inf", Scope::Global).unwrap_err(),
        Error::NanOrInfinity
    );
    assert_eq!(ks.get(b"f"), Some(v("10.6")));
    // a counter becomes a plain value
    w.incr_by("n", 2).unwrap();
    assert_eq!(
        w.incr_by_float("n", b"0.5", Scope::Global).unwrap().reply,
        b("2.5")
    );
    assert!(matches!(
        ks.entry(b"n").unwrap().value(),
        ValueRef::Bytes(_)
    ));
    assert_eq!(w.incr_by("n", 1).unwrap_err(), Error::NotInteger);
}

/// `APPEND`, `SETRANGE` and `INCRBYFLOAT` write a new version with the value's TTL, so a
/// concurrent raise of the replaced version's expiry is dropped (as with `SET … KEEPTTL`).
#[test]
fn string_rewrites_keep_the_ttl_as_a_new_version() {
    let (ks, clock) = ks();
    let w = ks.local();
    w.set("k", "1", SetOpts::new().ex(100)).unwrap();
    let before = ks.entry(b"k").unwrap().stamp;
    clock.advance_ms(1);
    let effects = w.append("k", "2", Scope::Global).unwrap().effects;
    let after = ks.entry(b"k").unwrap();
    assert!(after.stamp > before);
    assert_eq!(ks.pexpiretime(b"k"), (T0_MS + 100_000) as i64);
    assert!(matches!(
        &effects[..],
        [Effect { op: EffectOp::Set { value, expire_at: Some(_), .. }, .. }] if value == "12"
    ));
    w.set_range("k", 0, "3", Scope::Global).unwrap();
    w.incr_by_float("k", b"0.5", Scope::Global).unwrap();
    assert_eq!(ks.get(b"k"), Some(v("32.5")));
    assert_eq!(ks.pexpiretime(b"k"), (T0_MS + 100_000) as i64);
}

/// Concurrent appends on two masters: the newer version wins whole, the other append is lost,
/// as with concurrent `SET`s.
#[test]
fn concurrent_appends_converge_to_one() {
    let ((a, ca), (b, cb)) = pair();
    apply_all(
        &b,
        &a.local().set("k", "x", SetOpts::new()).unwrap().effects,
    );
    tick(&[&ca, &cb]);
    let from_a = a.local().append("k", "a", Scope::Global).unwrap().effects;
    tick(&[&ca, &cb]);
    let from_b = b.local().append("k", "b", Scope::Global).unwrap().effects;
    apply_all(&a, &from_b);
    apply_all(&b, &from_a);
    assert_converged(&a, &b, b"k");
    assert_eq!(a.get(b"k"), Some(v("xb")));
}

#[test]
fn string_rewrites_check_the_scope() {
    let (ks, _) = ks();
    let w = ks.local();
    w.set("k", "v", SetOpts::new().scope(Scope::Cluster))
        .unwrap();
    assert_eq!(
        w.append("k", "x", Scope::Global).unwrap_err(),
        Error::ScopeMismatch
    );
    assert_eq!(w.append("k", "x", Scope::Cluster).unwrap().reply, 2);
    assert_eq!(ks.entry(b"k").unwrap().scope, Scope::Cluster);
}

fn increx(w: &Writer<'_>, key: &'static str, args: IncrEx) -> Result<(i64, i64)> {
    match w.incr_ex(key, args, Scope::Global)?.reply {
        IncrExReply::Int { value, applied } => Ok((value, applied)),
        r @ IncrExReply::Float { .. } => panic!("unexpected {r:?}"),
    }
}

fn by_int(by: i64, lbound: Option<i64>, ubound: Option<i64>) -> IncrEx {
    IncrEx {
        by: IncrExBy::Int { by, lbound, ubound },
        ..IncrEx::default()
    }
}

#[test]
fn increx_bounds_and_conditions() {
    let (ks, _) = ks();
    let w = ks.local();
    assert_eq!(increx(&w, "k", IncrEx::default()).unwrap(), (1, 1));
    assert_eq!(increx(&w, "k", by_int(5, None, None)).unwrap(), (6, 5));
    assert!(matches!(
        ks.entry(b"k").unwrap().value(),
        ValueRef::Counter(_)
    ));
    // out of bounds: not applied, or clamped with SATURATE
    assert_eq!(increx(&w, "k", by_int(5, None, Some(10))).unwrap(), (6, 0));
    let sat = IncrEx {
        saturate: true,
        ..by_int(5, None, Some(10))
    };
    assert_eq!(increx(&w, "k", sat).unwrap(), (10, 4));
    let sat_low = IncrEx {
        saturate: true,
        ..by_int(-20, Some(-3), None)
    };
    assert_eq!(increx(&w, "k", sat_low).unwrap(), (-3, -13));
    // the type's range is a bound too
    w.set("big", i64::MAX.to_string(), SetOpts::new()).unwrap();
    assert_eq!(increx(&w, "big", IncrEx::default()).unwrap(), (i64::MAX, 0));
    let sat = IncrEx {
        saturate: true,
        ..IncrEx::default()
    };
    assert_eq!(increx(&w, "big", sat).unwrap(), (i64::MAX, 0));
    let to_zero = IncrEx {
        saturate: true,
        ..by_int(i64::MIN, Some(0), None)
    };
    assert_eq!(increx(&w, "big", to_zero).unwrap(), (0, -i64::MAX));
    // NX / XX
    let nx = IncrEx {
        nx: true,
        ..IncrEx::default()
    };
    assert_eq!(increx(&w, "k", nx).unwrap(), (-3, 0));
    let xx = IncrEx {
        xx: true,
        ..IncrEx::default()
    };
    assert_eq!(increx(&w, "missing", xx).unwrap(), (0, 0));
    assert_eq!(ks.get(b"missing"), None);
    // errors
    w.set("s", "abc", SetOpts::new()).unwrap();
    assert_eq!(
        increx(&w, "s", IncrEx::default()).unwrap_err(),
        Error::NotInteger
    );
    assert_eq!(
        increx(&w, "k", by_int(1, Some(2), Some(1))).unwrap_err(),
        Error::Invalid("LBOUND can't be greater than UBOUND")
    );
    let enx = IncrEx {
        enx: true,
        ..IncrEx::default()
    };
    assert_eq!(
        increx(&w, "k", enx).unwrap_err(),
        Error::Invalid("ENX flag requires an expiration")
    );
}

#[test]
fn increx_expiry_follows_the_version_rules() {
    let (ks, _) = ks();
    let w = ks.local();
    let ex = |s| IncrEx {
        expiry: Expiry::Ex(s),
        ..IncrEx::default()
    };
    // a new counter with a TTL: one counter effect, the expiry on it
    let effects = w.incr_ex("k", ex(100), Scope::Global).unwrap().effects;
    assert!(matches!(
        &effects[..],
        [Effect { op: EffectOp::Counter { expire_at: Some(at), .. }, .. }]
            if *at == T0_MS + 100_000
    ));
    let epoch = ks.entry(b"k").unwrap().stamp;
    // later: raised within the epoch
    assert_eq!(increx(&w, "k", ex(200)).unwrap(), (2, 1));
    assert_eq!(ks.entry(b"k").unwrap().stamp, epoch);
    assert_eq!(ks.pexpiretime(b"k"), (T0_MS + 200_000) as i64);
    // ENX: the key has a TTL, so it stays
    let enx = IncrEx {
        enx: true,
        ..ex(300)
    };
    assert_eq!(increx(&w, "k", enx).unwrap(), (3, 1));
    assert_eq!(ks.pexpiretime(b"k"), (T0_MS + 200_000) as i64);
    // shorter: a new epoch at the new value
    let effects = w.incr_ex("k", ex(50), Scope::Global).unwrap().effects;
    let after = ks.entry(b"k").unwrap();
    assert!(after.stamp > epoch);
    assert_eq!(ks.get(b"k"), Some(v("4")));
    assert_eq!(ks.pexpiretime(b"k"), (T0_MS + 50_000) as i64);
    assert!(matches!(
        &effects[..],
        [Effect {
            op: EffectOp::Counter { base: 4, .. },
            ..
        }]
    ));
    // PERSIST: a new epoch without a TTL
    let persist = IncrEx {
        expiry: Expiry::None,
        ..IncrEx::default()
    };
    assert_eq!(increx(&w, "k", persist).unwrap(), (5, 1));
    assert_eq!(ks.pexpiretime(b"k"), -1);
    assert!(ks.entry(b"k").unwrap().stamp > after.stamp);
    // a time not in the future deletes the key, the reply as if applied
    let past = IncrEx {
        expiry: Expiry::PxAt(1),
        ..IncrEx::default()
    };
    assert_eq!(increx(&w, "k", past).unwrap(), (6, 1));
    assert_eq!(ks.get(b"k"), None);
    assert_eq!(
        increx(&w, "k", ex(0)).unwrap_err(),
        Error::InvalidExpire("increx")
    );
}

#[test]
fn increx_by_float() {
    let (ks, _) = ks();
    let w = ks.local();
    let float = |by, lbound: Option<f64>, ubound: Option<f64>, saturate| IncrEx {
        by: IncrExBy::Float {
            by: F64(by),
            lbound: lbound.map(F64),
            ubound: ubound.map(F64),
        },
        saturate,
        ..IncrEx::default()
    };
    let run = |args| match w.incr_ex("f", args, Scope::Global).unwrap().reply {
        IncrExReply::Float { value, applied } => (value, applied),
        r @ IncrExReply::Int { .. } => panic!("unexpected {r:?}"),
    };
    w.incr_by("f", 10).unwrap();
    assert_eq!(run(float(0.5, None, None, false)), (b("10.5"), b("0.5")));
    assert!(matches!(
        ks.entry(b"f").unwrap().value(),
        ValueRef::Bytes(_)
    ));
    assert_eq!(
        run(float(1.0, None, Some(11.0), false)),
        (b("10.5"), b("0"))
    );
    assert_eq!(run(float(1.0, None, Some(11.0), true)), (b("11"), b("0.5")));
    // beyond f64: out of bounds, clamped to the largest value
    w.set("f", f64::MAX.to_string(), SetOpts::new()).unwrap();
    assert_eq!(run(float(f64::MAX, None, None, false)).1, b("0"));
    assert_eq!(run(float(f64::MAX, None, None, true)).1, b("0"));
    w.set("f", "inf", SetOpts::new()).unwrap();
    assert_eq!(
        w.incr_ex("f", float(1.0, None, None, false), Scope::Global)
            .unwrap_err(),
        Error::Invalid("value cannot be Infinity")
    );
    assert_eq!(
        w.incr_ex("f", float(f64::INFINITY, None, None, false), Scope::Global)
            .unwrap_err(),
        Error::Invalid("BYFLOAT increment cannot be Infinity")
    );
}

/// `BYINT` increments on two masters add up, as `INCRBY` does; a later expiry from one of them
/// is raised within the counter's epoch on both.
#[test]
fn concurrent_increx_converge() {
    let ((a, ca), (b, cb)) = pair();
    apply_all(&b, &a.local().incr_by("k", 1).unwrap().effects);
    tick(&[&ca, &cb]);
    let ex = IncrEx {
        expiry: Expiry::Ex(100),
        ..by_int(2, None, None)
    };
    let from_a = a.local().incr_ex("k", ex, Scope::Global).unwrap().effects;
    let from_b = b
        .local()
        .incr_ex("k", by_int(3, None, None), Scope::Global)
        .unwrap()
        .effects;
    apply_all(&a, &from_b);
    apply_all(&b, &from_a);
    assert_converged(&a, &b, b"k");
    assert_eq!(a.get(b"k"), Some(v("6")));
    assert!(b.pexpiretime(b"k") > 0);
}

#[test]
fn get_int_reads_counters_and_integer_strings() {
    let (ks, _) = ks();
    let w = ks.local();
    w.incr_by("c", 41).unwrap();
    w.incr_by("c", 1).unwrap();
    w.set("s", "-7", SetOpts::new()).unwrap();
    w.set("x", "seven", SetOpts::new()).unwrap();
    assert_eq!(ks.get_int("c"), Ok(Some(42)));
    assert_eq!(ks.get_int("s"), Ok(Some(-7)));
    assert_eq!(ks.get_int("missing"), Ok(None));
    assert_eq!(ks.get_int("x"), Err(Error::NotInteger));
}

/// Merged counters may pass the `i64` range; a new version (here `PERSIST`) starts at the
/// nearest `i64` value instead of panicking.
#[test]
fn persist_clamps_a_counter_past_i64() {
    let (ks, _) = ks();
    let w = ks.local();
    let inc = w.incr_by("c", i64::MAX).unwrap().effects;
    let EffectOp::Counter { epoch, part, .. } = inc[0].op.clone() else {
        panic!("a counter effect")
    };
    // another origin's increment of the same epoch, merged
    assert!(ks.apply(&Effect {
        key: b("c").into(),
        scope: Scope::Global,
        op: EffectOp::Counter {
            epoch,
            base: 0,
            origin: OriginId(9),
            part,
            expire_at: None,
        },
    }));
    assert_eq!(ks.get_int("c"), Err(Error::Overflow));
    let set = w.expire("c", ExpireTime::Ex(60), ExpireCond::default());
    assert_eq!(set.unwrap().reply, 1);
    let persist = w.persist("c").effects;
    assert!(matches!(
        persist[0].op,
        EffectOp::Counter { base: i64::MAX, .. }
    ));
    assert_eq!(ks.get_int("c"), Ok(Some(i64::MAX)));
}

/// The eviction pool identifies candidates by hash: an overwritten value is freed, not kept
/// alive by the pool.
#[test]
fn eviction_pool_does_not_hold_values() {
    let (ks, clock) = ks_shards(1);
    let w = ks.local();
    for k in ["a", "b", "c"] {
        w.set(k, "x", SetOpts::new()).unwrap();
    }
    clock.advance_ms(2000);
    // large enough to be kept, not copied: the block holds this allocation
    let data = Bytes::from(vec![7u8; 8192]);
    w.set("big", data.clone(), SetOpts::new()).unwrap();
    // samples all four, evicts one of the older small keys
    assert!(ks.evict_one(0));
    assert_eq!(ks.get(b"big"), Some(Val::from(&data)));
    w.set("big", "small now", SetOpts::new()).unwrap();
    assert!(data.is_unique(), "the old value is freed");
    // the pool still works: the older keys go first, then the rewritten one
    assert!(ks.evict_one(0) && ks.evict_one(0));
    assert_eq!(ks.get(b"big"), Some(v("small now")));
    assert!(ks.evict_one(0));
    assert_eq!(ks.get(b"big"), None);
}

/// Without deletion markers, a delete's effect key reuses the removed block only for a small
/// value: a large one is freed with the entry, not kept by the effect.
#[test]
fn del_effects_do_not_hold_large_values() {
    let (ks, _) = ks_with(1, false);
    let w = ks.local();
    let data = Bytes::from(vec![7u8; 8192]);
    w.set("big", data.clone(), SetOpts::new()).unwrap();
    let out = w.del(["big"]);
    assert_eq!((out.reply, &out.effects[0].key[..]), (1, &b"big"[..]));
    assert!(data.is_unique(), "the value is freed");
}

/// A plain GETEX is a read: it counts as a use for eviction, like GET.
#[test]
fn getex_touches_the_entry() {
    let (ks, clock) = ks();
    ks.local().set("k", "v", SetOpts::new()).unwrap();
    let before = ks.entry(b"k").unwrap().lru.get();
    clock.advance_ms(5000);
    let out = ks.local().get_ex("k", GetEx::Keep).unwrap();
    assert_eq!(out.reply, Some(v("v")));
    assert_eq!(ks.entry(b"k").unwrap().lru.get(), before + 5);
}
