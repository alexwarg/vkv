//! Two regions with multi-master replication, over real (loopback) sockets:
//! `cargo run -p vkv --example multi_region`
//!
//! Inside a region, writes are strict (Raft, see `raft_cluster`). Between regions they are
//! eventual: each region writes locally, without waiting for the other, and the regions
//! converge. Here each region is a single node; with Raft, the region's leader runs the
//! replication.
//!
//! - `Global` keys replicate to every region; `Cluster` and `Node` keys stay home
//! - concurrent writes of one key: the later write wins, in every region
//! - counters are CRDTs: concurrent increments add up instead of overwriting each other
//! - deletes replicate too (as deletion markers, collected once every peer acked them)
//! - `wait_remote` waits until other regions acked everything written so far
//!
//! The link is a Noise-encrypted TCP connection: each node has a key pair, and an allowlist of
//! the peers' public keys (see `vkv::net`).

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use vkv::mm::{MmConfig, PeerAddr};
use vkv::net::{Endpoint, NetConfig, PeerConfig, PrivateKey};
use vkv::{MmSetup, Node, Scope, SetOpts};

fn free_addr() -> SocketAddr {
    let l = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
    l.local_addr().expect("addr")
}

/// Starts region `i` of `names`, replicating to all the others.
async fn start_region(
    names: &[&str],
    keys: &[PrivateKey],
    addrs: &[SocketAddr],
    i: usize,
) -> Arc<Node> {
    let others: Vec<usize> = (0..names.len()).filter(|&j| j != i).collect();
    // who may connect: every other region, by name and public key
    let allow = others
        .iter()
        .map(|&j| PeerConfig::new(names[j], keys[j].public_key()))
        .collect();
    let endpoint = Endpoint::new(names[i], keys[i].clone(), None, allow, NetConfig::default());
    Node::builder()
        .node_id(names[i])
        .cluster_id(names[i])
        .mm(MmSetup {
            config: MmConfig {
                heartbeat: Duration::from_millis(50),
                ..MmConfig::default()
            },
            transport: endpoint,
            listen: addrs[i].to_string(),
            peers: others
                .iter()
                .map(|&j| PeerAddr::single(names[j], addrs[j]))
                .collect(),
        })
        .start()
        .await
        .expect("start")
}

/// Polls `f` until it holds: replication between regions is eventual.
async fn eventually(what: &str, mut f: impl AsyncFnMut() -> bool) {
    for _ in 0..200 {
        if f().await {
            return;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("timed out waiting for {what}");
}

#[tokio::main(flavor = "multi_thread", worker_threads = 4)]
async fn main() -> vkv::Result<()> {
    let names = ["eu", "us"];
    let keys: Vec<PrivateKey> = names.iter().map(|_| PrivateKey::generate()).collect();
    let addrs: Vec<SocketAddr> = names.iter().map(|_| free_addr()).collect();
    let eu = start_region(&names, &keys, &addrs, 0).await;
    let us = start_region(&names, &keys, &addrs, 1).await;
    for n in [&eu, &us] {
        n.namespace("pow:", Scope::Cluster); // challenges: checked where they were issued
    }

    // --- global keys replicate, cluster keys stay home ----------------------------------------
    eu.set("session:1", "alice", SetOpts::new().ex(300)).await?;
    eu.set("pow:abc", "challenge", SetOpts::new().ex(60))
        .await?;
    eventually("the session in us", async || {
        us.get("session:1").await.unwrap().is_some()
    })
    .await;
    // `wait_remote(1, ..)`: one other region acked every write made so far, so the cluster
    // key would be there by now if it replicated at all
    eu.wait_remote(1, Duration::from_secs(5)).await?;
    assert!(us.get("pow:abc").await?.is_none(), "Cluster scope: eu only");
    println!("session:1 replicated to us, pow:abc stayed in eu");

    // --- concurrent counters add up -----------------------------------------------------------
    let (a, b) = tokio::join!(eu.incr_by("logins", 5), us.incr_by("logins", 7));
    a?;
    b?;
    eventually("counters merged", async || {
        eu.get_int("logins").await.unwrap() == Some(12)
            && us.get_int("logins").await.unwrap() == Some(12)
    })
    .await;
    println!("logins: 5 in eu + 7 in us = 12 in both");

    // --- concurrent writes of one key: both regions end with the same winner -------------------
    let (a, b) = tokio::join!(
        eu.set("theme", "dark", SetOpts::new()),
        us.set("theme", "light", SetOpts::new())
    );
    a?;
    b?;
    eventually("one winner", async || {
        let x = eu.get("theme").await.unwrap();
        x.is_some() && x == us.get("theme").await.unwrap()
    })
    .await;
    let winner = eu.get("theme").await?.expect("set");
    println!(
        "theme: {} in both regions",
        String::from_utf8_lossy(&winner)
    );

    // --- deletes replicate ----------------------------------------------------------------------
    us.del(&["session:1"]).await?;
    eventually("the delete in eu", async || {
        eu.get("session:1").await.unwrap().is_none()
    })
    .await;
    println!("session:1 deleted in us, gone in eu");

    // the link, as each side sees it (also in `status()` and the health checks)
    let status = eu.status();
    for p in status.mm.iter().flat_map(|mm| &mm.peers) {
        println!(
            "eu -> {}: out {}, in {}, acked {:?}, lag {} ms",
            p.name, p.out, p.inl, p.acked, p.lag_ms
        );
    }

    println!("multi_region: all assertions passed");
    eu.shutdown();
    us.shutdown();
    Ok(())
}
