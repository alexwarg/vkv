//! The string API of a standalone node, command by command: `cargo run -p vkv --example basics`
//!
//! Every method is the Valkey command of the same name (`SET`, `GETDEL`, `EXPIRE`, ...) on an
//! in-process keyspace: no network, no serialization. Values go in as anything that converts
//! into a `Source` (`&str`, `&[u8]`, `Vec<u8>`, `Bytes`, `Val`) and come out as `Val`: an 8-byte
//! handle on the stored bytes, cloned by reference count, never copied.

use vkv::{ExpireCond, ExpireTime, GetEx, Node, SetOpts};

#[tokio::main]
async fn main() -> vkv::Result<()> {
    // without Raft or multi-master, a node is a cluster of its own
    let node = Node::builder()
        .node_id("basics")
        .start()
        .await
        .expect("start");

    // --- SET and GET ---------------------------------------------------------------------
    node.set("greeting", "hello", SetOpts::new()).await?;
    let v = node.get("greeting").await?.expect("stored");
    assert_eq!(&v[..], b"hello"); // a `Val` derefs to `[u8]`
    println!("GET greeting = {:?}", String::from_utf8_lossy(&v));

    // SET with options: NX / XX, a TTL, GET (the old value), IFEQ (compare and set)
    assert!(
        !node
            .set("greeting", "ignored", SetOpts::new().nx())
            .await?
            .applied,
        "NX: the key exists"
    );
    let r = node
        .set("greeting", "hi", SetOpts::new().xx().get().ex(60))
        .await?;
    assert!(r.applied);
    assert_eq!(r.old.as_deref(), Some(&b"hello"[..]));
    let r = node
        .set("greeting", "hey", SetOpts::new().if_eq("nope"))
        .await?;
    assert!(!r.applied, "IFEQ: the value is `hi`, not `nope`");

    // the shortcuts: SETNX, SETEX, GETSET
    assert!(node.set_nx("once", "first").await?);
    assert!(!node.set_nx("once", "second").await?);
    node.set_ex("short", "lived", 30).await?;
    let old = node.get_set("once", "replaced").await?;
    assert_eq!(old.as_deref(), Some(&b"first"[..]));

    // --- expiry ----------------------------------------------------------------------------
    println!("TTL greeting = {}s", node.ttl("greeting").await?); // -1: none, -2: missing
    // EXPIRE with a condition: only extend (GT), never shorten
    assert!(
        node.expire(
            "greeting",
            ExpireTime::Ex(120),
            ExpireCond {
                gt: true,
                ..ExpireCond::default()
            },
        )
        .await?
    );
    // GETEX: read and change the expiry in one step; KEEPTTL keeps it on a SET
    node.get_ex("greeting", GetEx::Persist).await?;
    assert_eq!(node.ttl("greeting").await?, -1);
    node.set("greeting", "hello again", SetOpts::new().keep_ttl())
        .await?;
    assert_eq!(node.pttl("missing").await?, -2);

    // --- removing --------------------------------------------------------------------------
    // GETDEL: read and delete atomically (with Raft: once in the whole cluster)
    let taken = node.get_del("once").await?;
    assert_eq!(taken.as_deref(), Some(&b"replaced"[..]));
    assert!(node.get_del("once").await?.is_none());
    // DEL several keys, DELIFEQ: delete only if the value is still the one we know
    node.set("a", "1", SetOpts::new()).await?;
    node.set("b", "2", SetOpts::new()).await?;
    assert_eq!(node.del(&["a", "b", "missing"]).await?, 2);
    node.set("owner", "me", SetOpts::new()).await?;
    assert_eq!(node.del_if_eq("owner", "you").await?, 0);
    assert_eq!(node.del_if_eq("owner", "me").await?, 1);

    // --- string editing --------------------------------------------------------------------
    node.set("log", "a", SetOpts::new()).await?;
    assert_eq!(node.append("log", ",b").await?, 3); // the new length
    assert_eq!(node.strlen("log").await?, 3);
    assert_eq!(&node.get_range("log", 0, 0).await?[..], b"a");
    node.set_range("log", 1, ";").await?;
    assert_eq!(node.get("log").await?.as_deref(), Some(&b"a;b"[..]));

    // --- listing ---------------------------------------------------------------------------
    for i in 0..5 {
        node.set(format!("user:{i}"), format!("u{i}"), SetOpts::new())
            .await?;
    }
    // pairs with a prefix, at one point in time
    let users = node.scan_prefix("user:").await?;
    assert_eq!(users.len(), 5);
    // KEYS with a glob pattern, SCAN page by page
    assert_eq!(node.keys("user:[0-2]").await?.len(), 3);
    let (mut cursor, mut seen) = (0, 0);
    loop {
        let (next, keys) = node.scan(cursor, Some(b"user:*"), 2).await?;
        seen += keys.len();
        if next == 0 {
            break;
        }
        cursor = next;
    }
    assert_eq!(seen, 5);
    println!("DBSIZE = {}", node.dbsize().await?);
    // delete a whole prefix in one replicated operation
    assert_eq!(node.del_prefix("user:").await?, 5);

    println!("basics: all assertions passed");
    node.shutdown();
    Ok(())
}
