#![expect(
    clippy::large_futures,
    reason = "awaits node startup: a large future, once"
)]

use std::sync::Arc;

use rkyv::{Archive, Serialize};
use vkv::Node;
use vkv_core::{Config, GetEx, Keyspace, ReadConsistency, SetOpts, SystemClock};
use vkv_typed::{Error, Mismatch, Rkyv, TypedExt, Value, Zerocopy};
use zerocopy::little_endian::{U32, U64};
use zerocopy::{FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned};

#[derive(Archive, Serialize, Debug, Clone, PartialEq)]
struct User {
    id: u64,
    name: String,
    tags: Vec<String>,
    score: Option<f64>,
}

#[derive(FromBytes, IntoBytes, KnownLayout, Immutable, Unaligned, Debug, PartialEq)]
#[repr(C)]
struct Stats {
    hits: U64,
    misses: U64,
    flags: u8,
}

impl Value for Stats {
    type Codec = Zerocopy<Stats>;
}

fn ks() -> Keyspace {
    Keyspace::new(Config::default(), Arc::new(SystemClock))
}

fn user(id: u64, name: &str) -> User {
    User {
        id,
        name: name.into(),
        tags: vec!["a".into(), "bc".into()],
        score: Some(1.5),
    }
}

fn assert_view(v: &ArchivedUser, u: &User) {
    assert_eq!(v.id, u.id);
    assert_eq!(v.name.as_str(), u.name);
    let tags: Vec<&str> = v
        .tags
        .iter()
        .map(rkyv::string::ArchivedString::as_str)
        .collect();
    assert_eq!(tags, u.tags.iter().map(String::as_str).collect::<Vec<_>>());
    assert_eq!(v.score.as_ref().map(|s| s.to_native()), u.score);
}

/// Inline values start right after the key: every key length gives another offset, so the
/// archives must read at any alignment.
#[test]
fn rkyv_reads_inline_values_at_every_offset() {
    let ks = ks();
    let users = ks.typed::<Rkyv<User>>();
    for len in 1..=24 {
        let key = "k".repeat(len);
        let u = user(len as u64, &format!("user {len}"));
        users
            .with(ks.local())
            .set(&key, &u, SetOpts::new())
            .unwrap();
        let t = users.get(&key).unwrap().expect("stored");
        assert!(!t.val().is_external(), "small values are inline");
        assert_view(t.view(), &u);
    }
}

/// A large value: the block keeps the encoded buffer, and the view points into it.
#[test]
fn rkyv_reads_large_values_in_place() {
    let ks = ks();
    let users = ks.typed::<Rkyv<User>>();
    let u = user(7, &"x".repeat(64 * 1024));
    users
        .with(ks.local())
        .set("big", &u, SetOpts::new())
        .unwrap();
    let t = users.get("big").unwrap().expect("stored");
    assert!(t.val().is_external(), "the encoded Vec is kept, not copied");
    let bytes = t.val().as_slice().as_ptr_range();
    let name = t.view().name.as_str();
    assert!(
        bytes.contains(&name.as_ptr()),
        "the view reads the stored bytes, no copy"
    );
    assert_view(t.view(), &u);

    // a second read hands out the same block
    let again = users.get("big").unwrap().expect("stored");
    assert_eq!(again.val().as_slice().as_ptr(), t.val().as_slice().as_ptr());
}

#[test]
fn zerocopy_round_trip_and_length_check() {
    let ks = ks();
    let stats = ks.typed_for::<Stats>();
    let s = Stats {
        hits: 10.into(),
        misses: 2.into(),
        flags: 1,
    };
    for len in 1..=9 {
        let key = "s".repeat(len);
        stats
            .with(ks.local())
            .set(&key, &s, SetOpts::new())
            .unwrap();
        assert_eq!(stats.get(&key).unwrap().expect("stored").view(), &s);
    }
    // 16 bytes are not a 17-byte Stats
    ks.local()
        .set("short", vec![0u8; 16], SetOpts::new())
        .unwrap();
    assert!(matches!(stats.get("short"), Err(Error::Decode(_))));
}

/// A slice type: any whole number of elements.
#[test]
fn zerocopy_slices() {
    let ks = ks();
    let nums = ks.typed::<Zerocopy<[U32]>>();
    let v: Vec<U32> = (0..100u32).map(U32::new).collect();
    nums.with(ks.local())
        .set("nums", v.as_slice(), SetOpts::new())
        .unwrap();
    let t = nums.get("nums").unwrap().expect("stored");
    assert_eq!(t.view().len(), 100);
    assert_eq!(t.view()[42].get(), 42);
    ks.local().set("odd", vec![0u8; 7], SetOpts::new()).unwrap();
    assert!(matches!(nums.get("odd"), Err(Error::Decode(_))));
}

/// The block does not name its codec: a value read with the wrong one fails the check.
#[test]
fn wrong_codec_or_counter_fails_the_check() {
    let ks = ks();
    ks.typed_for::<Stats>()
        .with(ks.local())
        .set(
            "stats",
            &Stats {
                hits: 1.into(),
                misses: 0.into(),
                flags: 0,
            },
            SetOpts::new(),
        )
        .unwrap();
    assert!(matches!(
        ks.typed::<Rkyv<User>>().get("stats"),
        Err(Error::Decode(_))
    ));

    ks.local().incr_by("hits", 5).unwrap();
    assert!(matches!(
        ks.typed_for::<Stats>().get("hits"),
        Err(Error::Decode(_))
    ));
    assert!(matches!(
        ks.typed::<Rkyv<User>>().get("hits"),
        Err(Error::Decode(_))
    ));

    assert!(ks.typed::<Rkyv<User>>().get("missing").unwrap().is_none());
}

#[test]
fn set_options_apply() {
    let ks = ks();
    let users = ks.typed::<Rkyv<User>>();
    let first = user(1, "first");
    assert!(
        users
            .with(ks.local())
            .set("u", &first, SetOpts::new().nx())
            .unwrap()
            .reply
            .applied
    );
    assert!(
        !users
            .with(ks.local())
            .set("u", &user(2, "second"), SetOpts::new().nx())
            .unwrap()
            .reply
            .applied
    );
    assert_view(users.get("u").unwrap().unwrap().view(), &first);
}

#[tokio::test]
async fn node_round_trip() {
    let node = Node::builder()
        .node_id("n1")
        .cluster_id("typed")
        .start()
        .await
        .unwrap();
    let users = node.typed::<Rkyv<User>>();
    let u = user(3, "grace");
    assert!(
        users
            .set("user:3", &u, SetOpts::new())
            .await
            .unwrap()
            .applied
    );
    let t = users.get("user:3").await.unwrap().expect("stored");
    assert_view(t.view(), &u);

    let stats = node.typed_for::<Stats>();
    let s = Stats {
        hits: 4.into(),
        misses: 5.into(),
        flags: 6,
    };
    stats.set("stats:n", &s, SetOpts::new()).await.unwrap();
    assert_eq!(stats.get("stats:n").await.unwrap().unwrap().view(), &s);
}

/// `GETDEL` through a writer: the value, checked; effects to replicate; the key is gone.
#[test]
fn keyspace_get_del() {
    let ks = ks();
    let users = ks.typed::<Rkyv<User>>();
    let w = users.with(ks.local());
    let u = user(9, "taken once");
    w.set("tok", &u, SetOpts::new()).unwrap();

    let out = w.get_del("tok");
    assert_eq!(out.effects.len(), 1, "the delete is an effect to replicate");
    let t = out.reply.expect("was stored").expect("checked");
    assert_view(t.view(), &u);
    assert!(users.get("tok").unwrap().is_none());

    let out = w.get_del("tok");
    assert!(out.reply.is_none());
    assert!(out.effects.is_empty());
}

/// A failed check after the delete keeps the bytes: the key is gone, the value is not lost.
#[test]
fn get_del_mismatch_keeps_the_bytes() {
    let ks = ks();
    ks.local()
        .set("raw", &b"not an archive"[..], SetOpts::new())
        .unwrap();
    let out = ks.typed::<Rkyv<User>>().with(ks.local()).get_del("raw");
    let Mismatch { val, error } = out.reply.expect("was stored").unwrap_err();
    assert_eq!(&val[..], b"not an archive");
    assert_ne!(error, "");
    assert!(ks.get("raw").is_none(), "deleted all the same");
}

/// `SET … GET` and `GETSET`: the old value is checked by the handle's codec.
#[test]
fn keyspace_set_get_returns_typed_old() {
    let ks = ks();
    let users = ks.typed::<Rkyv<User>>();
    let w = users.with(ks.local());
    let a = user(1, "a");
    let b = user(2, "b");
    let r = w.set("u", &a, SetOpts::new().get()).unwrap().reply;
    assert!(r.applied);
    assert!(r.old.is_none());
    let r = w.set("u", &b, SetOpts::new().get()).unwrap().reply;
    assert_view(r.old.expect("old").expect("checked").view(), &a);
    let old = w.get_set("u", &a).unwrap().reply;
    assert_view(old.expect("old").expect("checked").view(), &b);

    // the old value was a counter: the write happened, the old bytes come back unchecked
    ks.local().incr_by("n", 5).unwrap();
    let old = w.get_set("n", &a).unwrap().reply.expect("old").unwrap_err();
    assert_eq!(&old.val[..], b"5");
    assert_view(users.get("n").unwrap().unwrap().view(), &a);
}

/// `GETEX`: the value, checked, and the expiry changed.
#[test]
fn keyspace_get_ex() {
    let ks = ks();
    let stats = ks.typed_for::<Stats>();
    let w = stats.with(ks.local());
    let s = Stats {
        hits: 3.into(),
        misses: 4.into(),
        flags: 5,
    };
    w.set("s", &s, SetOpts::new()).unwrap();
    assert_eq!(ks.pttl("s"), -1);
    let out = w.get_ex("s", GetEx::Ex(100)).unwrap();
    assert_eq!(out.reply.expect("stored").expect("checked").view(), &s);
    assert!(ks.pttl("s") > 0);
    assert!(w.get_ex("missing", GetEx::Persist).unwrap().reply.is_none());
}

#[tokio::test]
async fn node_get_del_set_get_get_ex_get_local() {
    let node = Node::builder()
        .node_id("n1")
        .cluster_id("typed-ops")
        .start()
        .await
        .unwrap();
    let users = node.typed::<Rkyv<User>>();
    let a = user(1, "a");
    let b = user(2, "b");

    users.set("u", &a, SetOpts::new()).await.unwrap();
    assert_view(users.get_local("u").unwrap().unwrap().view(), &a);
    assert_view(
        users
            .get_with("u", ReadConsistency::Local)
            .await
            .unwrap()
            .unwrap()
            .view(),
        &a,
    );

    let r = users.set("u", &b, SetOpts::new().get()).await.unwrap();
    assert!(r.applied);
    assert_view(r.old.expect("old").expect("checked").view(), &a);
    let old = users.get_set("u", &a).await.unwrap();
    assert_view(old.expect("old").expect("checked").view(), &b);

    let t = users.get_ex("u", GetEx::Ex(100)).await.unwrap();
    assert_view(t.expect("stored").expect("checked").view(), &a);

    let t = users.get_del("u").await.unwrap();
    assert_view(t.expect("stored").expect("checked").view(), &a);
    assert!(users.get_local("u").unwrap().is_none());
    assert!(users.get_del("u").await.unwrap().is_none());

    node.set("raw", &b"xyz"[..], SetOpts::new()).await.unwrap();
    let m = users
        .get_del("raw")
        .await
        .unwrap()
        .expect("stored")
        .unwrap_err();
    assert_eq!(&m.val[..], b"xyz");
    assert!(node.get_local("raw").is_none());
}
