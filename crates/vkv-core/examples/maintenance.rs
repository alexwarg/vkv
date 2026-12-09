//! Snapshots, long operations in steps, memory limits and log replay:
//! `cargo run -p vkv-core --example maintenance`
//!
//! - a snapshot is a point-in-time copy in O(shards): stream it in chunks (to a file, to a new
//!   replica) while writes go on, and install it elsewhere with `restore_entry`
//! - prefix deletes and marker GC visit every key: run them in steps with a budget, so one
//!   call never holds up the caller for long
//! - `max_memory` with `AllKeysLru` evicts, with `NoEviction` writes fail with OOM
//! - `Writer::at(stamp, now)` applies a command with a given stamp and time: replaying the same
//!   log on two keyspaces gives the same state, which is how Raft members stay identical

use std::sync::Arc;

use bytes::Bytes;
use vkv_core::codec::{Dec, get_entry, put_entry};
use vkv_core::keyspace::{DelPrefixRun, STEP};
use vkv_core::op::Op;
use vkv_core::{
    Config, Error, Eviction, GcParams, Hlc, Keyspace, ManualClock, OriginId, SetOpts,
    SnapshotCursor, Stamp,
};

const NOW_US: u64 = 1_800_000_000_000_000;

fn keyspace(config: Config) -> Keyspace {
    Keyspace::new(config, Arc::new(ManualClock::new(NOW_US)))
}

fn main() -> Result<(), Error> {
    // --- snapshot: copy, stream in chunks, install ---------------------------------------------
    let ks = keyspace(Config::default());
    let w = ks.local();
    for i in 0..10_000 {
        w.set(
            format!("user:{i}"),
            format!("u{i}").as_str(),
            SetOpts::new(),
        )?;
    }
    w.incr_by("logins", 42)?;
    let snap = ks.snapshot(); // O(shards): the shards are persistent hash tries
    // writes after the snapshot do not show up in it
    w.set("user:new", "later", SetOpts::new())?;

    let mut stream = Vec::new(); // e.g. a file or a socket
    let mut cursor = SnapshotCursor::default();
    let mut chunks = 0;
    while !cursor.is_done() {
        for e in snap.next_chunk(&mut cursor, 1000) {
            put_entry(&mut stream, &e);
        }
        chunks += 1;
    }
    println!(
        "snapshot: {} entries in {chunks} chunks, {} bytes",
        snap.len(),
        stream.len()
    );

    let copy = keyspace(Config::default());
    let mut d = Dec::new(Bytes::from(stream));
    while !d.is_empty() {
        copy.restore_entry(get_entry(&mut d).expect("a valid stream"));
    }
    assert_eq!(copy.dbsize(), 10_001);
    assert_eq!(
        copy.get_int("logins")?,
        Some(42),
        "counters keep their parts"
    );
    assert!(copy.get("user:new").is_none(), "taken before that write");

    // --- a prefix delete in steps -------------------------------------------------------------
    let mut run = DelPrefixRun::new("user:");
    let mut effects = Vec::new(); // to replicate, as for any write
    let (mut deleted, mut steps) = (0, 0);
    while !run.is_done() {
        deleted += w.del_prefix_step(&mut run, STEP, &mut effects);
        steps += 1; // between steps, other work runs
    }
    println!("del_prefix in {steps} steps of ~{STEP} keys: {deleted} deleted");
    assert_eq!(deleted, 10_001);
    assert_eq!(ks.dbsize(), 1);

    // --- marker GC in steps ----------------------------------------------------------------------
    let replicated = keyspace(Config {
        keep_deleted: true,
        ..Config::default()
    });
    let rw = replicated.local();
    for i in 0..5_000 {
        rw.set(format!("k{i}"), "v", SetOpts::new())?;
        rw.del([format!("k{i}")]);
    }
    let mut gc = replicated.gc_start(
        GcParams {
            watermark: Some(replicated.hlc()), // every marker acked
            max_deleted: 0,
            timeout_us: 0,
        },
        NOW_US,
    );
    let mut steps = 0;
    while !gc.step(&replicated, STEP) {
        steps += 1;
    }
    println!("marker GC in {} steps: {:?}", steps + 1, gc.stats());
    assert_eq!(gc.stats().acked, 5_000);

    // --- memory limits ---------------------------------------------------------------------------
    // no replication here, so no deletion markers: with `keep_deleted`, an evicted key leaves
    // a marker that counts toward the limit until marker GC removes it
    let bounded = keyspace(Config {
        max_memory: 1 << 20,
        eviction: Eviction::AllKeysLru,
        keep_deleted: false,
        ..Config::default()
    });
    let big = vec![b'x'; 1024];
    for i in 0..5_000 {
        bounded
            .local()
            .set(format!("page:{i}"), big.as_slice(), SetOpts::new())?;
    }
    let st = bounded.stats();
    println!(
        "LRU: {} of 5000 pages kept, {} evicted, {} of {} bytes used",
        st.keys,
        st.evicted,
        st.memory,
        1 << 20
    );
    assert!(st.evicted > 0);
    // the limit holds within about 3 %: shards report their usage to the total in steps
    assert!(st.memory.abs_diff(1 << 20) <= (1 << 20) / 20);

    let strict = keyspace(Config {
        max_memory: 1 << 20,
        eviction: Eviction::NoEviction,
        keep_deleted: false,
        ..Config::default()
    });
    let mut oom_at = None;
    for i in 0..5_000 {
        if let Err(e) = strict
            .local()
            .set(format!("page:{i}"), big.as_slice(), SetOpts::new())
        {
            assert!(matches!(e, Error::Oom));
            oom_at = Some(i);
            break;
        }
    }
    println!("NoEviction: OOM after {} pages", oom_at.expect("full"));

    // --- deterministic replay of a command log -------------------------------------------------
    // what a Raft log holds: commands with the stamp and time the leader gave them
    let log: Vec<(Stamp, u64, Op)> = (0..100u64)
        .map(|i| {
            let hlc = Hlc {
                wall: NOW_US + i,
                logical: 0,
            };
            let op = match i % 3 {
                0 => Op::set(
                    format!("k{}", i % 10),
                    format!("v{i}").as_str(),
                    SetOpts::new(),
                ),
                1 => Op::IncrBy {
                    key: vkv_core::Key::new("n"),
                    delta: 1,
                    scope: vkv_core::Scope::Global,
                },
                _ => Op::Del {
                    keys: vec![vkv_core::Key::new(format!("k{}", i % 7))],
                },
            };
            (Stamp::new(hlc, OriginId(1), 0), NOW_US / 1000 + i, op)
        })
        .collect();
    let members: Vec<Keyspace> = (0..2).map(|_| keyspace(Config::default())).collect();
    for m in &members {
        for (stamp, now_ms, op) in &log {
            m.at(*stamp, *now_ms).execute(op.clone());
        }
    }
    assert_eq!(
        members[0].entries(),
        members[1].entries(),
        "identical, entry by entry"
    );
    println!(
        "replayed {} commands on 2 keyspaces: {} identical entries",
        log.len(),
        members[0].entries().len()
    );

    // --- start over without replicating it ------------------------------------------------------
    ks.flush_local();
    assert_eq!(ks.dbsize(), 0);

    println!("maintenance: all assertions passed");
    Ok(())
}
