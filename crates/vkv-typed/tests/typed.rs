use std::sync::Arc;

use rkyv::{Archive, Serialize};
use vkv::Node;
use vkv_core::{Config, Keyspace, SetOpts, SystemClock};
use vkv_typed::{Error, Rkyv, TypedExt, Value, Zerocopy};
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
    let tags: Vec<&str> = v.tags.iter().map(|t| t.as_str()).collect();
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
        users.set(&key, &u, SetOpts::new()).unwrap();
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
    users.set("big", &u, SetOpts::new()).unwrap();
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
        stats.set(&key, &s, SetOpts::new()).unwrap();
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
    nums.set("nums", v.as_slice(), SetOpts::new()).unwrap();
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
            .set("u", &first, SetOpts::new().nx())
            .unwrap()
            .reply
            .applied
    );
    assert!(
        !users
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
