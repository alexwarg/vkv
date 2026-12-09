//! Counters: `cargo run -p vkv --example counters`
//!
//! `INCR` and friends work on CRDT counters: increments made concurrently in different clusters
//! (multi-master) add up instead of overwriting each other. `INCREX` adds bounds and an expiry
//! in the same step, the building block for rate limits and quotas.

use vkv::{Expiry, IncrEx, IncrExBy, IncrExReply, Node, SetOpts};

#[tokio::main]
async fn main() -> vkv::Result<()> {
    let node = Node::builder()
        .node_id("counters")
        .start()
        .await
        .expect("start");

    // --- INCR, DECR, INCRBY ------------------------------------------------------------------
    assert_eq!(node.incr("visits").await?, 1);
    assert_eq!(node.incr_by("visits", 41).await?, 42);
    assert_eq!(node.decr("visits").await?, 41);
    assert_eq!(node.decr_by("visits", 1).await?, 40);
    // read it as a number, without formatting and parsing a string
    assert_eq!(node.get_int("visits").await?, Some(40));
    assert_eq!(node.get_int("missing").await?, None);
    // a GET formats it like Valkey does
    assert_eq!(node.get("visits").await?.as_deref(), Some(&b"40"[..]));

    // a string that is an integer becomes the counter's base
    node.set("stock", "10", SetOpts::new()).await?;
    assert_eq!(node.decr_by("stock", 3).await?, 7);

    // floats are values, not counters: the last write wins
    node.set("balance", "10.5", SetOpts::new()).await?;
    let b = node.incr_by_float("balance", "0.25").await?;
    assert_eq!(&b[..], b"10.75");

    // --- INCREX: bounds and expiry in one step -----------------------------------------------
    // at most 3 per window; the window starts with the first hit (ENX: an expiry only if the
    // key has none) and lasts 60 s
    let hit = |by| IncrEx {
        by: IncrExBy::Int {
            by,
            lbound: None,
            ubound: Some(3),
        },
        expiry: Expiry::Ex(60),
        enx: true,
        ..IncrEx::default()
    };
    for i in 1..=4 {
        let IncrExReply::Int { value, applied } = node.incr_ex("hits:10.0.0.1", hit(1)).await?
        else {
            unreachable!("BYINT replies with integers")
        };
        // out of bounds: not applied (`applied` is 0) and the value stays
        println!("hit {i}: value {value}, applied {applied}");
        assert_eq!(applied, i64::from(i <= 3));
    }
    assert!(node.ttl("hits:10.0.0.1").await? > 0, "the window expires");

    // SATURATE: clamp to the bound instead of refusing (a quota that never goes below 0)
    node.set("quota", "2", SetOpts::new()).await?;
    let take = IncrEx {
        by: IncrExBy::Int {
            by: -5,
            lbound: Some(0),
            ubound: None,
        },
        saturate: true,
        ..IncrEx::default()
    };
    let IncrExReply::Int { value, applied } = node.incr_ex("quota", take).await? else {
        unreachable!()
    };
    assert_eq!((value, applied), (0, -2), "took only what was left");

    println!("counters: all assertions passed");
    node.shutdown();
    Ok(())
}
