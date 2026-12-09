//! The keyspace on its own: `cargo run -p vkv-core --example keyspace`
//!
//! `vkv-core` is the storage engine without a node: no async runtime, no background tasks,
//! no network. A `Keyspace` is `Send + Sync`; share it in an `Arc` and call it from any thread.
//!
//! - reads are methods on the keyspace and return `Val` handles: no copy, no allocation
//! - writes go through a `Writer` (`ks.local()`): each returns the reply and the `Effect`s it
//!   made, for whoever replicates them (ignored here, see the `replication` example)
//! - a `Clock` is injected: `ManualClock` makes expiry deterministic in tests
//! - expiry is lazy (an expired key reads as missing) and active (`expire_cycle`), which the
//!   application calls since there are no background tasks

use std::sync::Arc;

use vkv_core::op::Op;
use vkv_core::{
    Config, Error, ExpireCond, ExpireTime, Keyspace, Kv, ManualClock, OpResult, SetOpts,
};

fn main() -> Result<(), Error> {
    // a manual clock, at some point in time (µs since the epoch)
    let clock = Arc::new(ManualClock::new(1_800_000_000_000_000));
    let ks = Keyspace::new(
        Config {
            shards: 16,
            ..Config::default()
        },
        clock.clone(),
    );
    let w = ks.local(); // a writer stamped with the keyspace's own clock

    // --- writes return a reply and the effects -------------------------------------------------
    let out = w.set("user:1", "alice", SetOpts::new())?;
    assert!(out.reply.applied);
    println!(
        "SET made {} effect(s): {:?}",
        out.effects.len(),
        out.effects[0].op
    );
    let out = w.set("user:1", "bob", SetOpts::new().nx())?;
    assert!(
        !out.reply.applied && out.effects.is_empty(),
        "nothing changed, nothing to replicate"
    );

    // --- reads hand out the stored bytes -------------------------------------------------------
    let v = ks.get("user:1").expect("stored");
    assert_eq!(&v[..], b"alice");
    // a large owned value is kept as given: the read points into the caller's buffer
    let page = vec![b'x'; 64 * 1024];
    let ptr = page.as_ptr();
    w.set("page:index", page, SetOpts::new())?;
    assert_eq!(
        ks.get("page:index").expect("stored").as_ptr(),
        ptr,
        "never copied"
    );
    assert_eq!(ks.exists(&["user:1", "page:index", "missing"]), 2);

    // --- counters ------------------------------------------------------------------------------
    w.incr_by("hits", 3)?;
    w.incr_by("hits", 4)?;
    assert_eq!(ks.get_int("hits")?, Some(7));

    // --- several keys at once: MSET from ready blocks (key and value in one allocation) ---------
    let pairs = (0..5)
        .map(|i| Kv::new(format!("item:{i}").as_bytes(), format!("v{i}").as_str()))
        .collect();
    assert!(w.mset(pairs, SetOpts::new())?.reply);

    // --- commands as values: `Op` (what Raft logs), executed on a writer ------------------------
    let (reply, effects) = w.execute(Op::set("op:key", "via op", SetOpts::new().ex(30)));
    assert!(matches!(reply, OpResult::Set(r) if r.applied));
    assert_eq!(effects.len(), 1);

    // --- expiry with a manual clock ------------------------------------------------------------
    w.set("session:1", "s", SetOpts::new().ex(10))?;
    w.expire("user:1", ExpireTime::Ex(100), ExpireCond::default())?;
    assert_eq!(ks.ttl("session:1"), 10);
    clock.advance_ms(11_000);
    assert!(
        ks.get("session:1").is_none(),
        "lazily expired: reads as missing"
    );
    assert_eq!(ks.ttl("user:1"), 89);
    let before = ks.dbsize(); // still counts the expired key, like Valkey
    let swept = ks.expire_cycle(1000); // active expiry: call it periodically
    println!(
        "expire_cycle removed {swept}; dbsize {before} -> {}",
        ks.dbsize()
    );
    assert!(swept >= 1);

    // --- listing -------------------------------------------------------------------------------
    assert_eq!(ks.scan_prefix("item:").len(), 5);
    assert_eq!(ks.keys("item:[13]").len(), 2);
    assert!(ks.has_prefix("page:"));
    let (mut cursor, mut n) = (0, 0);
    loop {
        let (next, keys) = ks.scan(cursor, Some(b"item:*"), 2)?;
        n += keys.len();
        if next == 0 {
            break;
        }
        cursor = next;
    }
    assert_eq!(n, 5);

    // --- counters for monitoring --------------------------------------------------------------
    let st = ks.stats();
    println!(
        "keys {}, memory ~{} bytes, hits {}, misses {}, expired {}",
        st.keys, st.memory, st.hits, st.misses, st.expired
    );

    println!("keyspace: all assertions passed");
    Ok(())
}
