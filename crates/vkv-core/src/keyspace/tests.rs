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

fn b(s: &str) -> Bytes {
    Bytes::copy_from_slice(s.as_bytes())
}

#[test]
fn set_get_del() {
    let (ks, _) = ks();
    let w = ks.local();
    assert!(w.set("k", "v", SetOpts::new()).unwrap().reply.applied);
    assert_eq!(ks.get(b"k"), Some(b("v")));
    assert_eq!(ks.exists(&["k", "k", "nope"]), 2);
    assert_eq!(ks.dbsize(), 1);
    assert_eq!(w.del(&["k", "nope"]).reply, 1);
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
            old: Some(b("4"))
        }
    );
    assert!(out.effects.is_empty());
    assert_eq!(ks.get(b"k"), Some(b("4")));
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
        Some(b("v")),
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
    assert_eq!(w.get_del("k").reply, Some(b("v")));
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
    assert_eq!(ks.get(b"c"), Some(b("-2")));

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
    assert_eq!(
        ks.get(b"max"),
        Some(Bytes::from(i64::MAX.to_string())),
        "unchanged"
    );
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
    w.del(&["n"]);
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
    let s3 = w.del(&["a"]).effects[0].stamp();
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
        key: b("k"),
        scope: Scope::Global,
        op: EffectOp::Set {
            value: b(v),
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
    assert_eq!(ks.get(b"k"), Some(b("b")));
    // a delete marker blocks older writes
    let del = Effect {
        key: b("k"),
        scope: Scope::Global,
        op: EffectOp::Del { stamp: s(20, 1, 1) },
    };
    assert!(ks.apply(&del));
    assert!(!ks.apply(&set("late", s(15, 3, 1))), "no resurrection");
    assert_eq!(ks.get(b"k"), None);
    assert!(ks.apply(&set("new", s(21, 1, 1))));
    assert_eq!(ks.get(b"k"), Some(b("new")));
    // other scope is rejected
    let node = Effect {
        key: b("k"),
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
        key: b("k"),
        scope: Scope::Global,
        op: EffectOp::Set {
            value: b("v"),
            expire_at: Some(T0_MS + 10),
            stamp: st,
        },
    });
    clock.advance_ms(100);
    assert_eq!(ks.expire_cycle(10), 1);
    let older = Stamp::new(Hlc::new(T0_MS * 1000 - 1, 0), OriginId(5), 0);
    let applied = ks.apply(&Effect {
        key: b("k"),
        scope: Scope::Global,
        op: EffectOp::Set {
            value: b("stale"),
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
    plain.local().del(&["d"]);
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
    w.del(&["user:7"]);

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
    assert_eq!(ks.scan(12345, None, 10).unwrap_err(), Error::InvalidCursor);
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
        vec![(b("apv:1"), b("apv:1")), (b("apv:2"), b("apv:2"))]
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
    w.del(&["k1", "k2"]);
    let snap = src.snapshot();
    assert_eq!(snap.len(), 350);
    let (dst, _) = ks_with(2, true);
    let mut cursor = SnapshotCursor::default();
    let mut n = 0;
    while !cursor.is_done() {
        let chunk = snap.next_chunk(&mut cursor, 7);
        assert!(chunk.len() <= 7);
        n += chunk.len();
        for (k, e) in chunk {
            for eff in e.to_effects(&k) {
                assert!(dst.apply(&eff));
            }
        }
    }
    assert_eq!(n, 350);
    assert_eq!(dst.entries(), src.entries());
    // merging again changes nothing
    let mut cursor = SnapshotCursor::default();
    while !cursor.is_done() {
        for (k, e) in snap.next_chunk(&mut cursor, 1000) {
            for eff in e.to_effects(&k) {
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
        key: b("c"),
        scope: Scope::Global,
        op: EffectOp::Counter {
            epoch: newer,
            base: 0,
            origin: OriginId(0),
            part: Default::default(),
            expire_at: None,
        },
    });
    assert!(applied);
    assert_eq!(ks.get(b"c"), Some(b("0")));
    assert_eq!(ks.entry(b"c").unwrap().stamp, newer);
}

fn ks_shards(shards: usize) -> (Keyspace, Arc<ManualClock>) {
    let clock = Arc::new(ManualClock::new(T0_MS * 1000));
    let ks = Keyspace::new(
        Config {
            shards,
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
        assert_eq!(effects, one.effects, "budget {budget}");
        assert_eq!(ks.entries(), whole.entries(), "budget {budget}");
    }
    assert!(!whole.has_prefix(b"a"));
    assert!(whole.has_prefix(b"b:"));
}

#[test]
fn del_prefix_in_steps_takes_keys_written_ahead_of_it() {
    let (ks, _) = ks_shards(1);
    let w = ks.local();
    for k in ["p:1", "p:3"] {
        w.set(k, "v", SetOpts::new()).unwrap();
    }
    let mut run = DelPrefixRun::new(b("p:"));
    let mut effects = Vec::new();
    assert_eq!(w.del_prefix_step(&mut run, 1, &mut effects), 1);
    w.set("p:0", "v", SetOpts::new()).unwrap(); // behind the run: stays
    w.set("p:2", "v", SetOpts::new()).unwrap(); // ahead: deleted
    while !run.is_done() {
        w.del_prefix_step(&mut run, 1, &mut effects);
    }
    let left: Vec<_> = ks.scan_prefix(b"p:").into_iter().map(|(k, _)| k).collect();
    assert_eq!(left, vec![b("p:0")]);
}

#[test]
fn has_prefix_skips_markers_and_expired_keys() {
    let (ks, clock) = ks();
    let w = ks.local();
    assert!(!ks.has_prefix(b"x"));
    w.set("x:1", "v", SetOpts::new()).unwrap();
    w.del(&["x:1"]);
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
    let mut kept: Vec<Hlc> = ks.entries().iter().map(|(_, e)| e.stamp.hlc).collect();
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
    let stamp = ks.hlc();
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
