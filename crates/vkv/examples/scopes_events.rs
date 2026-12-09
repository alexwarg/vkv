//! Scopes, namespaces and events: `cargo run -p vkv --example scopes_events`
//!
//! Every key has a scope that says how far it is replicated:
//!
//! - `Node`: this node only, never replicated (rendered pages, per-node caches)
//! - `Cluster`: this cluster (the Raft members of a region), not to other clusters
//! - `Global` (the default): everywhere, also to the other clusters (multi-master)
//!
//! Scopes are declared once per key prefix with `namespace`, so the code that writes does not
//! have to know. Events (`publish` / `subscribe`) reach every node of the scope, in the same
//! order on every member with Raft. The replication itself is shown in the `raft_cluster` and
//! `multi_region` examples; this one shows the API on a single node.

use std::time::Duration;

use vkv::{Node, ReadConsistency, Scope, SetOpts};

#[tokio::main]
async fn main() -> vkv::Result<()> {
    let node = Node::builder()
        .node_id("scopes")
        .cluster_id("eu")
        .start()
        .await
        .expect("start");

    // --- namespaces: one declaration per prefix, the longest prefix wins ----------------------
    node.namespace("html:", Scope::Node);
    node.namespace("pow:", Scope::Cluster);
    node.namespace("pow:global:", Scope::Global);
    assert_eq!(node.scope_of("html:/index"), Scope::Node);
    assert_eq!(node.scope_of("pow:abc"), Scope::Cluster);
    assert_eq!(node.scope_of("pow:global:x"), Scope::Global);
    assert_eq!(node.scope_of("session:1"), Scope::Global, "the default");

    // node-scoped keys live in the node-local keyspace, the others in the replicated one;
    // reads look in both, so callers do not care
    node.set("html:/index", "<h1>hi</h1>", SetOpts::new())
        .await?;
    node.set("session:1", "alice", SetOpts::new()).await?;
    assert!(node.node_keyspace().get("html:/index").is_some());
    assert!(node.keyspace().get("session:1").is_some());
    assert_eq!(
        node.get("html:/index").await?.as_deref(),
        Some(&b"<h1>hi</h1>"[..])
    );

    // a scope given on the write wins over the namespace (a new key: an existing key keeps
    // the scope it was created with)
    node.set("session:local-only", "x", SetOpts::new().scope(Scope::Node))
        .await?;
    assert!(node.node_keyspace().get("session:local-only").is_some());

    // --- reads and consistency -----------------------------------------------------------------
    // `get` uses the node's default consistency (linearizable with Raft, set with
    // `NodeBuilder::read_consistency`); `get_local` reads this node's copy synchronously, the
    // cheapest read; `reads(..)` picks the consistency per call
    assert!(node.get_local("session:1").is_some());
    let stale_ok = node.reads(ReadConsistency::Local);
    assert_eq!(
        stale_ok.get("session:1").await?.as_deref(),
        Some(&b"alice"[..])
    );
    println!(
        "prefix scan, local: {} keys",
        stale_ok.scan_prefix("").await?.len()
    );

    // --- events --------------------------------------------------------------------------------
    // subscribe before publishing: a subscriber sees the events published after it subscribed
    let mut events = node.subscribe();
    let listener = tokio::spawn(async move {
        let mut got = Vec::new();
        while got.len() < 3 {
            let ev = events.recv().await.expect("event");
            got.push((
                ev.index,
                ev.scope,
                String::from_utf8_lossy(&ev.payload).into_owned(),
            ));
        }
        got
    });
    node.publish(Scope::Cluster, "cache:invalidate:user:7")
        .await?;
    node.publish(Scope::Global, "config:reload").await?;
    node.publish(Scope::Node, "local:tick").await?;
    let got = tokio::time::timeout(Duration::from_secs(5), listener)
        .await
        .expect("events arrive")
        .unwrap();
    for (index, scope, payload) in &got {
        println!("event #{index} {scope:?}: {payload}");
    }
    assert!(got.windows(2).all(|w| w[0].0 < w[1].0), "indexes ascend");

    println!("scopes_events: all assertions passed");
    node.shutdown();
    Ok(())
}
