//! Replicating keyspaces by hand: `cargo run -p vkv-core --example replication`
//!
//! Every write returns the `Effect`s it made; `Keyspace::apply` merges an effect from another
//! keyspace. That is all a replication layer needs: vkv's multi-master and Raft are built on
//! it, and an application can ship effects over its own transport the same way.
//!
//! The merge rules make delivery order and duplicates irrelevant:
//!
//! - values: the newest version wins, by its stamp (hybrid logical clock, then origin)
//! - counters: CRDTs, concurrent increments add up
//! - deletes: deletion markers (`keep_deleted`) that order like values, so a late, older write
//!   cannot bring a key back; collected once every replica has seen them
//!
//! Effects travel as bytes here, through the compact binary codec (`vkv_core::codec`).

use std::sync::Arc;

use bytes::Bytes;
use vkv_core::codec::{Dec, get_effect, put_effect};
use vkv_core::{Config, Effect, Error, GcParams, Keyspace, ManualClock, OriginId, SetOpts};

/// A replica: a keyspace with its own origin id and its own clock.
fn replica(origin: u64, clock: &Arc<ManualClock>) -> Keyspace {
    Keyspace::new(
        Config {
            origin: OriginId(origin), // unique per replica: part of every stamp
            keep_deleted: true,       // deletes become markers that replicate
            ..Config::default()
        },
        clock.clone(),
    )
}

/// Encodes effects into one frame, as a transport would send them.
fn frame(effects: &[Effect]) -> Bytes {
    let mut out = Vec::new();
    for e in effects {
        put_effect(&mut out, e);
    }
    Bytes::from(out)
}

/// Decodes a frame and merges it. Returns how many effects changed the keyspace.
fn deliver(to: &Keyspace, frame: &Bytes) -> usize {
    let mut d = Dec::new(frame.clone());
    let mut changed = 0;
    while !d.is_empty() {
        let e = get_effect(&mut d).expect("a valid frame");
        // keep the local clock ahead of what it has seen (hybrid logical clock)
        to.observe(e.stamp().hlc)
            .expect("clock drift within bounds");
        changed += usize::from(to.apply(&e));
    }
    changed
}

fn main() -> Result<(), Error> {
    let clock = Arc::new(ManualClock::new(1_800_000_000_000_000));
    let eu = replica(1, &clock);
    let us = replica(2, &clock);

    // --- a write, shipped and merged -----------------------------------------------------------
    let out = eu.local().set("user:1", "alice", SetOpts::new().ex(3600))?;
    let f = frame(&out.effects);
    println!(
        "SET user:1 -> {} effect(s), {} bytes in the wire format",
        out.effects.len(),
        f.len()
    );
    assert_eq!(deliver(&us, &f), 1);
    assert_eq!(us.get("user:1").as_deref(), Some(&b"alice"[..]));
    assert!(us.ttl("user:1") > 0, "the expiry travels with the value");
    // a duplicate changes nothing
    assert_eq!(deliver(&us, &f), 0);

    // --- concurrent writes of one key: the same winner everywhere -------------------------------
    let a = eu.local().set("theme", "dark", SetOpts::new())?.effects;
    clock.advance_us(10);
    let b = us.local().set("theme", "light", SetOpts::new())?.effects;
    // delivered crosswise, so each side sees the other's write after its own
    deliver(&us, &frame(&a));
    deliver(&eu, &frame(&b));
    assert_eq!(eu.get("theme"), us.get("theme"));
    println!(
        "theme: {} on both (the later write)",
        String::from_utf8_lossy(&eu.get("theme").unwrap())
    );

    // --- counters add up -------------------------------------------------------------------------
    let a = eu.local().incr_by("logins", 5)?.effects;
    let b = us.local().incr_by("logins", 7)?.effects;
    deliver(&us, &frame(&a));
    deliver(&eu, &frame(&b));
    assert_eq!(eu.get_int("logins")?, Some(12));
    assert_eq!(us.get_int("logins")?, Some(12));
    println!("logins: 5 + 7 = 12 on both");

    // --- out of order: a delete overtakes the write it deletes ----------------------------------
    clock.advance_us(10);
    let set = eu.local().set("cart:9", "3 items", SetOpts::new())?.effects;
    clock.advance_us(10);
    let del = eu.local().del(["cart:9"]).effects;
    deliver(&us, &frame(&del)); // the marker first
    deliver(&us, &frame(&set)); // then the older write: it loses to the marker
    assert!(
        us.get("cart:9").is_none(),
        "an older write cannot bring it back"
    );
    assert!(us.entry("cart:9").expect("marker").is_deleted());

    // --- conditional writes are decided locally, their effects are plain -----------------------
    let won = us.local().set("lock:job", "us", SetOpts::new().nx())?;
    deliver(&eu, &frame(&won.effects));
    assert!(
        !eu.local()
            .set("lock:job", "eu", SetOpts::new().nx())?
            .reply
            .applied
    );
    // (between replicas without a shared log, two NX writes can both succeed concurrently;
    // with Raft inside a cluster, the log decides them once)

    // --- marker GC: once every replica acked a marker, it can go ---------------------------------
    let acked_by_all = eu.hlc(); // in a real system: the minimum of the peers' acks
    let gc = eu.gc_deleted(GcParams {
        watermark: Some(acked_by_all),
        max_deleted: 0,
        timeout_us: 0,
    });
    println!("marker GC on eu: {gc:?}");
    assert!(eu.entry("cart:9").is_none(), "the marker is gone");

    // the replicas agree on every live key
    let live = |ks: &Keyspace| {
        let mut v: Vec<_> = ks
            .scan_prefix("")
            .into_iter()
            .map(|(k, v)| (k.to_vec(), v.to_vec()))
            .collect();
        v.sort();
        v
    };
    assert_eq!(live(&eu), live(&us));

    println!("replication: all assertions passed");
    Ok(())
}
