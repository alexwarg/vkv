//! VKVRDB round trips, corruption detection and the snapshot directory's fallback.

use bytes::Bytes;
use proptest::prelude::*;
use std::sync::Arc;
use vkv_core::{Config, Keyspace, ManualClock, Scope, SetOpts};
use vkv_persist::{DB_MAIN, DB_NODE, RdbEvent, SnapshotDir, Writer, decode, keyspace_aux};

fn sorted(e: &[(Bytes, vkv_core::Entry)]) -> Vec<(Bytes, vkv_core::Entry)> {
    let mut v = e.to_vec();
    v.sort_by(|a, b| a.0.cmp(&b.0));
    v
}

fn keyspace() -> Keyspace {
    Keyspace::new(
        Config {
            keep_deleted: true,
            ..Config::default()
        },
        Arc::new(ManualClock::new(1_700_000_000_000)),
    )
}

fn tmp(name: &str) -> std::path::PathBuf {
    let d = std::env::temp_dir().join(format!("vkv-persist-{name}-{}", std::process::id()));
    std::fs::remove_dir_all(&d).ok();
    d
}

fn sample() -> (Keyspace, Vec<u8>) {
    let ks = keyspace();
    let w = ks.local();
    w.set("a", "1", SetOpts::new()).unwrap();
    w.set("ttl", "x", SetOpts::new().px(60_000)).unwrap();
    w.incr_by("ctr", 5).unwrap();
    w.incr_by("ctr", -2).unwrap();
    w.set("gone", "y", SetOpts::new()).unwrap();
    w.del(&["gone"]);
    w.set("g", "global", SetOpts::new().scope(Scope::Global))
        .unwrap();
    let mut wr = Writer::new(&keyspace_aux(&ks));
    wr.db(DB_MAIN, &ks.snapshot())
        .db_entries(DB_NODE, &[])
        .events(&[RdbEvent {
            index: 7,
            sub: 1,
            payload: "ev".into(),
            global: true,
        }]);
    (ks, wr.finish())
}

#[test]
fn round_trip_keeps_entries_clocks_and_markers() {
    let (ks, data) = sample();
    let rdb = decode(&data).unwrap();
    assert_eq!(sorted(rdb.entries(DB_MAIN)), ks.entries());
    assert!(
        rdb.entries(DB_MAIN)
            .iter()
            .any(|(k, e)| &k[..] == b"gone" && e.is_deleted())
    );
    assert_eq!(rdb.events.len(), 1);
    let back = keyspace();
    rdb.load_into(DB_MAIN, &back);
    assert_eq!(back.entries(), ks.entries());
    assert!(back.hlc() >= ks.hlc());
    assert_eq!(back.counter_horizon(), ks.counter_horizon());
    assert_eq!(back.get(b"ctr").as_deref(), Some(&b"3"[..]));
}

#[test]
fn every_flipped_byte_is_detected() {
    let (_, data) = sample();
    for i in 0..data.len() {
        let mut bad = data.clone();
        bad[i] ^= 0x41;
        assert!(decode(&bad).is_err(), "flip at {i} not detected");
    }
    for n in 0..data.len() {
        assert!(
            decode(&data[..n]).is_err(),
            "truncation to {n} not detected"
        );
    }
}

#[test]
fn directory_keeps_n_and_falls_back_to_the_previous_file() {
    let d = tmp("dir");
    let dir = SnapshotDir::new(&d, "dump", 2).unwrap();
    assert!(dir.load_latest().unwrap().is_none());
    let (_, data) = sample();
    dir.save(&data).unwrap();
    let ks = keyspace();
    ks.local()
        .set("only-in-second", "v", vkv_core::SetOpts::new())
        .unwrap();
    let second = {
        let mut w = Writer::new(&keyspace_aux(&ks));
        w.db(DB_MAIN, &ks.snapshot());
        w.finish()
    };
    let p2 = dir.save(&second).unwrap();
    let p3 = dir.save(&second).unwrap();
    assert_eq!(dir.files().unwrap().len(), 2, "keeps the newest two");
    assert!(!p2.exists() || dir.files().unwrap().iter().any(|f| f.1 == p2));
    // the newest file is corrupt (torn write): the previous one is loaded
    let mut bad = std::fs::read(&p3).unwrap();
    let mid = bad.len() / 2;
    bad.truncate(mid);
    std::fs::write(&p3, bad).unwrap();
    let (path, rdb) = dir.load_latest().unwrap().unwrap();
    assert_ne!(path, p3);
    assert!(
        rdb.entries(DB_MAIN)
            .iter()
            .any(|(k, _)| &k[..] == b"only-in-second")
    );
    std::fs::remove_dir_all(&d).ok();
}

proptest! {
    #[test]
    fn random_keyspaces_round_trip(ops in proptest::collection::vec((0u8..4, 0u8..12, any::<i32>()), 0..200)) {
        let ks = keyspace();
        let w = ks.local();
        for (op, k, v) in ops {
            let key = Bytes::from(format!("k{k}"));
            match op {
                0 => { w.set(key, v.to_string(), SetOpts::new()).unwrap(); }
                1 => { w.del(&[key]); }
                2 => { let _ = w.incr_by(Bytes::from(format!("c{k}")), v as i64); }
                _ => { w.set(key, vec![0u8; (v as u32 % 300) as usize], SetOpts::new().px(1000 + (v as u32 % 5000) as i64)).unwrap(); }
            }
        }
        let mut wr = Writer::new(&keyspace_aux(&ks));
        wr.db(DB_MAIN, &ks.snapshot());
        let rdb = decode(&wr.finish()).unwrap();
        let want = ks.entries();
        prop_assert_eq!(sorted(rdb.entries(DB_MAIN)), want);
    }
}
