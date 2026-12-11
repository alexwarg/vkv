#![expect(
    clippy::large_futures,
    reason = "awaits node startup: a large future, once"
)]

use std::sync::Arc;

use rkyv::{Archive, Serialize};
use vkv::Node;
use vkv_core::{Config, Keyspace, ReadConsistency, SetOpts, SystemClock};
use vkv_typed::{BeU64, Decimal, Error, KeyBuf, KeyCodec, Raw, Rkyv, TypedExt, Utf8, Zerocopy};
use zerocopy::little_endian::U64;
use zerocopy::{FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned};

#[derive(Archive, Serialize, Debug, Clone, PartialEq)]
struct User {
    id: u64,
    name: String,
}

#[derive(FromBytes, IntoBytes, KnownLayout, Immutable, Unaligned, Debug, PartialEq)]
#[repr(C)]
struct Hits {
    n: U64,
}

fn ks() -> Keyspace {
    Keyspace::new(Config::default(), Arc::new(SystemClock))
}

fn enc<K: KeyCodec>(key: &K::Key) -> Vec<u8> {
    let mut b = KeyBuf::new();
    K::encode(key, &mut b);
    b.as_ref().to_vec()
}

#[test]
fn decimal_keys_are_canonical() {
    for n in [0u64, 1, 9, 10, 42, 1_000_000, u64::MAX] {
        let b = enc::<Decimal<u64>>(&n);
        assert_eq!(b, n.to_string().as_bytes());
        assert_eq!(Decimal::<u64>::decode(&b).unwrap(), n);
    }
    for n in [0i64, -1, 7, i64::MIN, i64::MAX] {
        let b = enc::<Decimal<i64>>(&n);
        assert_eq!(b, n.to_string().as_bytes());
        assert_eq!(Decimal::<i64>::decode(&b).unwrap(), n);
    }
    // another spelling of a key would be another key: refused
    for bad in [
        &b""[..],
        b"01",
        b"+1",
        b"1a",
        b" 1",
        b"-",
        b"18446744073709551616",
    ] {
        assert!(Decimal::<u64>::decode(bad).is_err(), "{bad:?}");
    }
    assert!(Decimal::<u64>::decode(b"-1").is_err(), "unsigned");
    assert!(Decimal::<i64>::decode(b"-0").is_err());
    assert!(Decimal::<i64>::decode(b"-01").is_err());
    assert_eq!(Decimal::<u32>::decode(b"4294967295").unwrap(), u32::MAX);
    assert!(Decimal::<u32>::decode(b"4294967296").is_err(), "overflow");
}

#[test]
fn binary_and_text_keys() {
    assert_eq!(enc::<BeU64>(&0x0102), [0, 0, 0, 0, 0, 0, 1, 2]);
    assert_eq!(BeU64::decode(&[0, 0, 0, 0, 0, 0, 1, 2]).unwrap(), 0x0102);
    assert!(BeU64::decode(&[1, 2]).is_err());
    assert_eq!(enc::<Utf8>("ä:b"), "ä:b".as_bytes());
    assert!(Utf8::decode(&[0xff]).is_err());
    assert_eq!(Raw::decode(&[0xff]).unwrap(), [0xff]);
}

#[test]
fn table_round_trip_readable_keys_and_scan() {
    let ks = ks();
    let users = ks.table::<Decimal<u64>, Rkyv<User>>(b"user:");
    let w = users.with(ks.local());
    for id in [1u64, 42, 7] {
        let u = User {
            id,
            name: format!("u{id}"),
        };
        w.set(&id, &u, SetOpts::new()).unwrap();
    }
    assert_eq!(users.key(&42).as_ref(), b"user:42");
    assert!(
        ks.get("user:42").is_some(),
        "readable over RESP as `user:42`"
    );
    assert_eq!(users.get(&42).unwrap().unwrap().view().name.as_str(), "u42");
    assert!(users.get(&43).unwrap().is_none());

    let mut ids: Vec<u64> = users
        .scan()
        .into_iter()
        .map(|r| {
            let (id, u) = r.unwrap();
            assert_eq!(u.view().id, id);
            id
        })
        .collect();
    ids.sort_unstable();
    assert_eq!(ids, [1, 7, 42]);

    let t = w.get_del(&7).reply.unwrap().unwrap();
    assert_eq!(t.view().id, 7);
    assert_eq!(w.del(&1).reply, 1);
    assert_eq!(w.del(&1).reply, 0);
    assert_eq!(users.scan().len(), 1);
}

/// Two tables with fixed-length prefixes: neither sees the other's rows, `clear` is per table.
#[test]
fn tables_are_separate() {
    let ks = ks();
    let users = ks.table::<Utf8, Rkyv<User>>(b"usv:");
    let hits = ks.table::<Utf8, Zerocopy<Hits>>(b"hiv:");
    let u = User {
        id: 1,
        name: "a".into(),
    };
    users.with(ks.local()).set("a", &u, SetOpts::new()).unwrap();
    hits.with(ks.local())
        .set("a", &Hits { n: 3.into() }, SetOpts::new())
        .unwrap();
    assert_eq!(users.get("a").unwrap().unwrap().view().name.as_str(), "a");
    assert_eq!(hits.get("a").unwrap().unwrap().view().n.get(), 3);
    assert_eq!(users.scan().len(), 1);

    assert_eq!(hits.with(ks.local()).clear().reply, 1);
    assert!(hits.get("a").unwrap().is_none());
    assert!(users.get("a").unwrap().is_some());
}

/// A row written under the prefix behind the table's back is an `Err` in the scan, not a
/// silent skip and not a failed scan.
#[test]
fn scan_reports_foreign_rows() {
    let ks = ks();
    let users = ks.table::<Decimal<u64>, Rkyv<User>>(b"user:");
    let u = User {
        id: 1,
        name: "a".into(),
    };
    users.with(ks.local()).set(&1, &u, SetOpts::new()).unwrap();
    ks.local()
        .set("user:01", &b"x"[..], SetOpts::new())
        .unwrap();
    ks.local()
        .set("user:2", &b"not an archive"[..], SetOpts::new())
        .unwrap();
    let rows = users.scan();
    assert_eq!(rows.len(), 3);
    assert_eq!(rows.iter().filter(|r| r.is_ok()).count(), 1);
    assert_eq!(
        rows.iter()
            .filter(|r| matches!(r, Err(Error::Decode(_))))
            .count(),
        2
    );
}

#[test]
fn long_keys_spill_to_the_heap() {
    let ks = ks();
    let t = ks.table::<Utf8, Zerocopy<Hits>>(b"hiv:");
    assert!(!t.key(&"k".repeat(100)).spilled());
    let long = "k".repeat(200);
    assert!(t.key(&long).spilled());
    t.with(ks.local())
        .set(&long, &Hits { n: 1.into() }, SetOpts::new())
        .unwrap();
    assert_eq!(t.get(&long).unwrap().unwrap().view().n.get(), 1);
}

#[tokio::test]
async fn node_table() {
    let node = Node::builder()
        .node_id("n1")
        .cluster_id("table")
        .start()
        .await
        .unwrap();
    let users = node.table::<Decimal<u64>, Rkyv<User>>(b"user:");
    for id in 1..=3u64 {
        let u = User {
            id,
            name: format!("u{id}"),
        };
        users.set(&id, &u, SetOpts::new()).await.unwrap();
    }
    assert_eq!(users.get(&2).await.unwrap().unwrap().view().id, 2);
    assert_eq!(users.get_local(&3).unwrap().unwrap().view().id, 3);
    let rows = users.scan(ReadConsistency::Local).await.unwrap();
    assert_eq!(rows.len(), 3);
    assert_eq!(
        users.get_del(&1).await.unwrap().unwrap().unwrap().view().id,
        1
    );
    assert_eq!(users.del(&2).await.unwrap(), 1);
    assert_eq!(users.clear().await.unwrap(), 1);
    assert!(users.scan(ReadConsistency::Local).await.unwrap().is_empty());
}
