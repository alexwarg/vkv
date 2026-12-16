//! A Raft cluster of three members in one process: `cargo run -p vkv --example raft_cluster`
//!
//! The members talk through an in-memory router here; in production each runs in its own
//! process and talks over `RaftTransport::Net` (Noise or TLS over TCP, see `vkv::net` and the
//! `tls` example). The API is the same either way:
//!
//! - writes go to any member and are committed by the leader's log
//! - reads are linearizable by default: they see every write that completed before them,
//!   on any member; `ReadConsistency::Local` reads this member's copy without a quorum
//! - conditional writes (`GETDEL`, `SET NX`, `IFEQ`) are decided once, cluster-wide
//! - events reach every member in the same order
//! - when the leader stops, another member takes over

use std::collections::BTreeMap;
use std::sync::{Arc, Weak};
use std::time::Duration;

use vkv::raft::{Handler, RaftConfig, Router};
use vkv::{Member, Node, RaftSetup, RaftTransport, ReadConsistency, Scope, SetOpts};

async fn start_cluster(router: &Arc<Router>, n: u64) -> Vec<Arc<Node>> {
    let members: BTreeMap<u64, Member> = (1..=n)
        .map(|id| {
            let m = Member {
                name: format!("eu-{id}"),
                addr: format!("mem://{id}"),
            };
            (id, m)
        })
        .collect();
    let mut nodes = Vec::new();
    for id in 1..=n {
        let node = Node::builder()
            .node_id(format!("eu-{id}"))
            .cluster_id("eu")
            .raft(
                RaftSetup::new(
                    id,
                    members.clone(),
                    RaftTransport::custom(router.transport(id)),
                )
                .config(RaftConfig {
                    timeout: Duration::from_millis(800),
                    ..RaftConfig::default()
                })
                // one member bootstraps the cluster, once
                .initialize(id == 1),
            )
            .start()
            .await
            .expect("start");
        // the in-memory router delivers to the member's Raft handler
        router.register(
            id,
            Arc::downgrade(&node.raft().expect("raft")) as Weak<dyn Handler>,
        );
        nodes.push(node);
    }
    nodes
}

/// The index of the one leader, once all members agree on it.
async fn leader(nodes: &[Arc<Node>]) -> usize {
    for _ in 0..300 {
        let leaders: Vec<usize> = (0..nodes.len()).filter(|&i| nodes[i].is_leader()).collect();
        if leaders.len() == 1 && nodes.iter().all(|n| n.leader_info().leader.is_some()) {
            return leaders[0];
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("no leader");
}

#[tokio::main(flavor = "multi_thread", worker_threads = 4)]
async fn main() -> vkv::Result<()> {
    let router = Router::new();
    let nodes = start_cluster(&router, 3).await;
    let l = leader(&nodes).await;
    let (f1, f2) = ((l + 1) % 3, (l + 2) % 3); // the followers
    println!("leader: {}", nodes[l].node_id());

    // --- write anywhere, read anywhere ---------------------------------------------------------
    nodes[f1]
        .set("session:1", "alice", SetOpts::new().ex(300))
        .await?;
    // linearizable (the default): the other follower sees the write right away
    assert_eq!(
        nodes[f2].get("session:1").await?.as_deref(),
        Some(&b"alice"[..])
    );
    // a local read may lag behind by the replication delay; a read barrier waits until this
    // member has applied everything committed before it
    nodes[f2].read_barrier().await?;
    let local = nodes[f2].reads(ReadConsistency::Local);
    assert!(local.get("session:1").await?.is_some());
    assert!(nodes[f2].get_local("session:1").is_some());

    // counters from every member add up
    for n in &nodes {
        n.incr_by("logins", 1).await?;
    }
    assert_eq!(nodes[l].get_int("logins").await?, Some(3));

    // --- decided once, cluster-wide ----------------------------------------------------------
    nodes[l]
        .set("authcode:xyz", "for app", SetOpts::new().ex(60))
        .await?;
    // three members race to redeem the same code
    let races: Vec<_> = nodes
        .iter()
        .map(|n| {
            let n = n.clone();
            tokio::spawn(async move { n.get_del("authcode:xyz").await.unwrap().is_some() })
        })
        .collect();
    let mut redeemed = 0;
    for r in races {
        redeemed += usize::from(r.await.unwrap());
    }
    assert_eq!(redeemed, 1, "exactly one member got the code");

    // --- events in the same order on every member ---------------------------------------------
    let mut subs: Vec<_> = nodes.iter().map(|n| n.subscribe()).collect();
    nodes[f1].publish(Scope::Cluster, "first").await?;
    nodes[f2].publish(Scope::Cluster, "second").await?;
    for (i, sub) in subs.iter_mut().enumerate() {
        let a = sub.recv().await.expect("event");
        let b = sub.recv().await.expect("event");
        assert_eq!(
            (&a.payload[..], &b.payload[..]),
            (&b"first"[..], &b"second"[..])
        );
        println!(
            "{}: events #{} #{} in order",
            nodes[i].node_id(),
            a.index,
            b.index
        );
    }

    // --- the cluster's view, from any member --------------------------------------------------
    // (also served as JSON by the `http` feature's `GET /status/cluster`)
    let status = nodes[f2].cluster_status().await;
    println!(
        "cluster {} as seen by {}:",
        status.cluster_id, status.answered_by
    );
    for m in &status.nodes {
        let health = m.status.as_ref().map(|s| s.health.status);
        println!(
            "  raft id {:?} {}: reachable {}, health {health:?}",
            m.raft_id, m.name, m.reachable
        );
    }

    // --- the leader stops: another takes over, writes go on -----------------------------------
    nodes[l].shutdown();
    let rest: Vec<Arc<Node>> = vec![nodes[f1].clone(), nodes[f2].clone()];
    let new = leader(&rest).await;
    println!("new leader: {}", rest[new].node_id());
    rest[(new + 1) % 2]
        .set("after-failover", "ok", SetOpts::new())
        .await?;
    assert_eq!(
        rest[new].get("after-failover").await?.as_deref(),
        Some(&b"ok"[..])
    );

    println!("raft_cluster: all assertions passed");
    for n in &rest {
        n.shutdown();
    }
    Ok(())
}
