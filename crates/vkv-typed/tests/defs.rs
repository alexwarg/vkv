//! Table definitions, scopes, counter tables and the opaque codec.

#![expect(
    clippy::large_futures,
    reason = "awaits node startup: a large future, once"
)]

use std::sync::Arc;

use bytes::Bytes;
use rkyv::{Archive, Serialize};
use vkv::Node;
use vkv_core::{Config, Keyspace, ReadConsistency, Scope, SetOpts, SystemClock, Val};
use vkv_typed::{Counter, Decimal, Error, Opaque, Rkyv, TableDef, TypedExt, Utf8, register};

#[derive(Archive, Serialize, Debug)]
struct Session {
    id: String,
}

struct Sessions;
impl TableDef for Sessions {
    type Key = Utf8;
    type Value = Rkyv<Session>;
    const PREFIX: &'static [u8] = b"sev:";
}

/// Rendered pages: per node, never replicated; values another serializer wrote.
struct Html;
impl TableDef for Html {
    type Key = Utf8;
    type Value = Opaque;
    const PREFIX: &'static [u8] = b"htv:";
    const SCOPE: Scope = Scope::Node;
}

/// Rate limits: counters in this region only.
struct RateLimits;
impl TableDef for RateLimits {
    type Key = Utf8;
    type Value = Counter;
    const PREFIX: &'static [u8] = b"irc:";
    const SCOPE: Scope = Scope::Cluster;
}

struct Failures;
impl TableDef for Failures {
    type Key = Decimal<u64>;
    type Value = Counter;
    const PREFIX: &'static [u8] = b"fac:";
}

fn ks() -> Keyspace {
    Keyspace::new(Config::default(), Arc::new(SystemClock))
}

#[test]
fn opaque_values_any_bytes_no_copy_when_large() {
    let ks = ks();
    let html = ks.table_of::<Html>();
    let w = html.with(ks.local());
    w.set("a", &b"<p>a</p>"[..], SetOpts::new()).unwrap();
    w.set("b", "<p>b</p>", SetOpts::new()).unwrap();
    w.set("c", vec![0xffu8, 0], SetOpts::new()).unwrap();
    assert_eq!(html.get("a").unwrap().unwrap().view(), b"<p>a</p>");
    assert_eq!(html.get("b").unwrap().unwrap().view(), b"<p>b</p>");
    assert_eq!(html.get("c").unwrap().unwrap().view(), [0xff, 0]);

    // a large `Bytes` or `Val` is kept by the block, not copied
    let big = Bytes::from(vec![7u8; 64 * 1024]);
    w.set("big", &big, SetOpts::new()).unwrap();
    let t = html.get("big").unwrap().unwrap();
    assert_eq!(t.view().as_ptr(), big.as_ptr());
    let v: Val = t.into_val();
    w.set("copy", &v, SetOpts::new()).unwrap();
    assert_eq!(
        html.get("copy").unwrap().unwrap().view().as_ptr(),
        big.as_ptr()
    );

    // nothing fails the check, a counter neither
    ks.local().incr_by("htv:n", 3).unwrap();
    assert_eq!(html.get("n").unwrap().unwrap().view(), b"3");
}

/// An owned `Vec` is handed over: a large one becomes the block's buffer. A borrowed one is
/// copied.
#[test]
fn opaque_owned_vec_is_not_copied() {
    let ks = ks();
    let html = ks.table_of::<Html>();
    let w = html.with(ks.local());
    let page = vec![b'x'; 64 * 1024];
    let ptr = page.as_ptr();
    w.set("borrowed", &page, SetOpts::new()).unwrap();
    assert_ne!(html.get("borrowed").unwrap().unwrap().view().as_ptr(), ptr);
    w.set("owned", page, SetOpts::new()).unwrap();
    assert_eq!(html.get("owned").unwrap().unwrap().view().as_ptr(), ptr);
    // small values are inline either way
    w.set("small", b"abc".to_vec(), SetOpts::new()).unwrap();
    assert_eq!(html.get("small").unwrap().unwrap().view(), b"abc");
}

/// On a keyspace, a table writes in its scope: the effects say where to replicate.
#[test]
fn keyspace_tables_write_in_their_scope() {
    let ks = ks();
    let out = ks
        .table_of::<Html>()
        .with(ks.local())
        .set("p", &b"x"[..], SetOpts::new())
        .unwrap();
    assert_eq!(out.effects[0].scope, Scope::Node);
    // a write that names its scope keeps it (a new key: an existing one keeps its scope)
    let out = ks
        .table_of::<Html>()
        .with(ks.local())
        .set("q", &b"x"[..], SetOpts::new().scope(Scope::Cluster))
        .unwrap();
    assert_eq!(out.effects[0].scope, Scope::Cluster);

    let out = ks
        .counters_of::<RateLimits>()
        .with(ks.local())
        .incr_by("1.2.3.4", 1)
        .unwrap();
    assert_eq!(out.reply, 1);
    assert_eq!(out.effects[0].scope, Scope::Cluster);

    let s = Session { id: "s".into() };
    let out = ks
        .table_of::<Sessions>()
        .with(ks.local())
        .set("s", &s, SetOpts::new())
        .unwrap();
    assert_eq!(out.effects[0].scope, Scope::Global);
}

#[test]
fn keyspace_counters() {
    let ks = ks();
    let fails = ks.counters_of::<Failures>();
    let w = fails.with(ks.local());
    assert_eq!(fails.get(&7).unwrap(), None);
    assert_eq!(w.incr_by(&7, 2).unwrap().reply, 2);
    assert_eq!(w.incr_by(&7, -1).unwrap().reply, 1);
    assert_eq!(w.incr_by(&8, 5).unwrap().reply, 5);
    assert_eq!(fails.get(&7).unwrap(), Some(1));
    assert_eq!(fails.key(&7).as_ref(), b"fac:7");

    let mut rows: Vec<(u64, i64)> = fails.scan().into_iter().map(Result::unwrap).collect();
    rows.sort_unstable();
    assert_eq!(rows, [(7, 1), (8, 5)]);

    // a value under the prefix is not a counter: an error in its row, and for `get`
    ks.local().set("fac:9", &b"x"[..], SetOpts::new()).unwrap();
    assert!(matches!(fails.get(&9), Err(Error::Store(_))));
    assert_eq!(fails.scan().iter().filter(|r| r.is_err()).count(), 1);

    assert_eq!(w.del(&8).reply, 1);
    assert_eq!(w.clear().reply, 2);
    assert!(fails.scan().is_empty());
}

#[tokio::test]
async fn node_tables_in_their_scope() {
    let node = Node::builder()
        .node_id("n1")
        .cluster_id("defs")
        .start()
        .await
        .unwrap();
    register::<Sessions>(&node);
    register::<Html>(&node);
    register::<RateLimits>(&node);

    let html = node.table_of::<Html>();
    html.set("p", &b"<p/>"[..], SetOpts::new()).await.unwrap();
    assert_eq!(node.scope_of(html.key("p")), Scope::Node);
    assert!(
        node.node_keyspace().get(html.key("p")).is_some(),
        "node scope: in the node-local keyspace"
    );
    assert_eq!(html.get("p").await.unwrap().unwrap().view(), b"<p/>");
    assert_eq!(html.scan(ReadConsistency::Local).await.unwrap().len(), 1);

    let limits = node.counters_of::<RateLimits>();
    assert_eq!(limits.incr_by("ip", 2).await.unwrap(), 2);
    assert_eq!(limits.incr_by("ip", 3).await.unwrap(), 5);
    assert_eq!(limits.get("ip").await.unwrap(), Some(5));
    assert_eq!(
        limits.get_with("ip", ReadConsistency::Local).await.unwrap(),
        Some(5)
    );
    assert_eq!(node.scope_of(limits.key("ip")), Scope::Cluster);
    let rows = limits.scan(ReadConsistency::Local).await.unwrap();
    assert_eq!(
        rows.into_iter().map(Result::unwrap).collect::<Vec<_>>(),
        [("ip".to_string(), 5)]
    );
    assert_eq!(limits.clear().await.unwrap(), 1);
    assert_eq!(limits.get("ip").await.unwrap(), None);

    // counters and values of one cache are separate tables
    let sessions = node.table_of::<Sessions>();
    sessions
        .set("s", &Session { id: "s".into() }, SetOpts::new())
        .await
        .unwrap();
    assert_eq!(node.scope_of(sessions.key("s")), Scope::Global);
}

/// A table whose scope the node does not know would write in the wrong scope: caught in debug
/// builds.
#[cfg(debug_assertions)]
#[tokio::test]
#[should_panic(expected = "register::")]
async fn node_table_of_needs_register() {
    let node = Node::builder()
        .node_id("n1")
        .cluster_id("defs-unregistered")
        .start()
        .await
        .unwrap();
    let _ = node.table_of::<Html>();
}
