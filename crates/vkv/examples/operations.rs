//! Running a node: `cargo run -p vkv --example operations`
//!
//! - a memory limit with LRU eviction: the cache stays bounded instead of failing writes
//! - health for readiness probes, and a watch channel to react to changes
//! - status: keys, memory, hits and misses, evictions, replication, persistence
//! - persistence: snapshots on save rules, on demand and on shutdown, restored at start
//! - metrics in the Prometheus text format
//!
//! The `http` feature serves health, status and metrics over HTTP, `resp` a RESP listener for
//! `valkey-cli`: see the `servers` example.

use std::time::Duration;

use vkv::{Eviction, Node, PersistConfig, SaveRule, SetOpts, Status};

#[tokio::main]
async fn main() -> vkv::Result<()> {
    let dir = std::env::temp_dir().join(format!("vkv-operations-{}", std::process::id()));

    // --- a bounded cache with persistence --------------------------------------------------
    let node = Node::builder()
        .node_id("ops")
        .max_memory(2 << 20) // 2 MiB
        .eviction(Eviction::AllKeysLru) // the default; `NoEviction` makes writes fail instead
        .persist(PersistConfig {
            // like Valkey's `save 60 1000`: save after 60 s if at least 1000 writes happened
            save: vec![SaveRule::new(Duration::from_secs(60), 1000)],
            ..PersistConfig::new(&dir)
        })
        .start()
        .await
        .expect("start");
    assert!(node.is_live() && node.is_ready());

    // 10 MiB of values into 2 MiB: the least recently used keys go
    let value = vec![b'x'; 1024];
    for i in 0..10_000 {
        node.set(format!("page:{i}"), value.as_slice(), SetOpts::new())
            .await?;
    }
    let ks = node.status().keyspace;
    println!(
        "keys {}, memory {} of {} bytes, evicted {}",
        ks.keys, ks.memory_bytes, ks.max_memory_bytes, ks.evicted
    );
    // the limit holds within about 3 %: shards report their usage to the total in steps sized
    // to the limit; the status shows the exact bytes
    assert!(ks.memory_bytes <= ks.max_memory_bytes + ks.max_memory_bytes / 20);
    assert!(ks.evicted > 0);
    assert!(node.get("page:9999").await?.is_some(), "the newest stay");

    // --- health ---------------------------------------------------------------------------------
    // `Healthy`, `Degraded` (works, look at it: e.g. evicting) or `Unhealthy` (e.g. no Raft
    // quorum); each check says why
    let health = node.health();
    println!("health: {:?}", health.status);
    for c in &health.checks {
        let detail = if c.detail.is_empty() { "" } else { &c.detail };
        println!("  {} {:?} {detail}", c.name, c.status);
    }
    assert_ne!(health.status, Status::Unhealthy);
    // react to changes instead of polling: a watch channel holding the last evaluation, made
    // every `HealthConfig::interval` (`health()` evaluates now, so the two may differ briefly)
    let mut watch = node.watch_health();
    println!("watched health: {:?}", watch.borrow().status);
    let _ = tokio::time::timeout(Duration::from_secs(2), watch.changed()).await;
    println!(
        "watched health after the next evaluation: {:?}",
        watch.borrow().status
    );

    // --- status -----------------------------------------------------------------------------------
    for i in 0..10 {
        let _ = node.get(format!("page:{}", 9990 + i)).await?;
    }
    let _ = node.get("page:missing").await?;
    let status = node.status();
    println!(
        "hits {}, misses {}, expired {}",
        status.keyspace.hits, status.keyspace.misses, status.keyspace.expired
    );

    // --- persistence --------------------------------------------------------------------------
    node.del_prefix("page:").await?;
    node.set("config:theme", "dark", SetOpts::new()).await?;
    node.set("session:1", "alice", SetOpts::new().ex(3600))
        .await?;
    let path = node.save().await.expect("save");
    println!("saved {}", path.display());
    let (last_ok, last_err) = node.last_save().expect("persistence on");
    assert!(last_ok.is_some() && last_err.is_none());
    // `save_on_shutdown` (on by default) saves once more here
    node.shutdown();
    drop(node);

    // a new node on the same directory starts with the data, TTLs included
    let node = Node::builder()
        .node_id("ops")
        .persist(PersistConfig::new(&dir))
        .start()
        .await
        .expect("restart");
    assert_eq!(
        node.get("config:theme").await?.as_deref(),
        Some(&b"dark"[..])
    );
    assert!(node.ttl("session:1").await? > 0);
    println!("restored {} keys after a restart", node.dbsize().await?);

    // --- metrics ------------------------------------------------------------------------------
    let metrics = node.prometheus();
    let series = ["vkv_keys{", "vkv_memory_bytes{", "vkv_keyspace_hits_total{"];
    for line in metrics
        .lines()
        .filter(|l| series.iter().any(|s| l.starts_with(s)))
    {
        println!("metric: {line}");
    }

    println!("operations: all assertions passed");
    node.shutdown();
    let _ = std::fs::remove_dir_all(&dir);
    Ok(())
}
