//! Scopes over multi-master and `wait_remote`.
#![cfg(feature = "noise")]
#![expect(
    clippy::large_futures,
    reason = "awaits node startup: a large future, once"
)]

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;
use vkv::mm::{MmConfig, PeerAddr};
use vkv::net::{Endpoint, NetConfig, PeerConfig, PrivateKey};
use vkv::{Error, MmSetup, Node, Scope, SetOpts};

struct Pair {
    keys: Vec<PrivateKey>,
    addrs: Vec<SocketAddr>,
}

fn free_addr() -> SocketAddr {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
}

impl Pair {
    fn new() -> Self {
        Pair {
            keys: (0..2).map(|_| PrivateKey::generate()).collect(),
            addrs: (0..2).map(|_| free_addr()).collect(),
        }
    }

    fn peer(&self, j: usize) -> PeerAddr {
        PeerAddr::single(format!("r{j}"), self.addrs[j])
    }

    async fn start(&self, i: usize) -> Arc<Node> {
        let j = 1 - i;
        let endpoint = Endpoint::new(
            format!("r{i}"),
            self.keys[i].clone(),
            None,
            vec![PeerConfig::new(format!("r{j}"), self.keys[j].public_key())],
            NetConfig::default(),
        );
        let node = Node::builder()
            .node_id(format!("r{i}"))
            .mm(
                MmSetup::new(endpoint, self.addrs[i].to_string(), vec![self.peer(j)]).config(
                    MmConfig {
                        heartbeat: Duration::from_millis(50),
                        ..MmConfig::default()
                    },
                ),
            )
            .start()
            .await
            .unwrap();
        node.namespace("ac:", Scope::Cluster);
        node.namespace("ht:", Scope::Node);
        node
    }
}

async fn eventually(what: &str, mut f: impl FnMut() -> bool) {
    for _ in 0..300 {
        if f() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("timed out waiting for {what}");
}

fn streaming(n: &Node) -> bool {
    n.status().mm.is_some_and(|m| {
        m.peers
            .iter()
            .all(|p| p.out == "streaming" && p.inl == "streaming")
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cluster_and_node_data_never_cross_clusters() {
    let p = Pair::new();
    let a = p.start(0).await;
    let b = p.start(1).await;
    eventually("links", || streaming(&a) && streaming(&b)).await;
    a.set("ac:token", "region-a-only", SetOpts::new())
        .await
        .unwrap();
    a.set("ht:page", "node-only", SetOpts::new()).await.unwrap();
    a.incr_by("ac:counter", 3).await.unwrap();
    a.set("g", "global", SetOpts::new()).await.unwrap();
    eventually("global", || b.keyspace().get(b"g").is_some()).await;
    a.wait_remote(1, Duration::from_secs(2)).await.unwrap();
    for k in [&b"ac:token"[..], b"ht:page", b"ac:counter"] {
        assert_eq!(
            b.get(k).await.unwrap(),
            None,
            "{}",
            String::from_utf8_lossy(k)
        );
    }
    // a restart of b makes it merge a's full snapshot: still only Global data
    b.shutdown();
    drop(b);
    let b = p.start(1).await;
    eventually("restart merge", || b.keyspace().get(b"g").is_some()).await;
    assert_eq!(b.get(b"ac:token").await.unwrap(), None);
    assert_eq!(b.get(b"ht:page").await.unwrap(), None);
    // and a restart of a doesn't take b's cluster data either
    b.set("ac:b", "region-b", SetOpts::new()).await.unwrap();
    a.shutdown();
    drop(a);
    let a = p.start(0).await;
    eventually("merge back", || a.keyspace().get(b"g").is_some()).await;
    assert_eq!(a.get(b"ac:b").await.unwrap(), None);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn counters_lose_no_increments_across_a_cut() {
    // increments made on both sides of a cut all survive it
    let p = Pair::new();
    let a = p.start(0).await;
    let b = p.start(1).await;
    eventually("links", || streaming(&a) && streaming(&b)).await;
    a.incr_by("ratelimit:1.2.3.4", 1).await.unwrap();
    eventually("first", || b.keyspace().get(b"ratelimit:1.2.3.4").is_some()).await;
    // cut the clusters apart
    a.mm().unwrap().remove_peer("r1");
    b.mm().unwrap().remove_peer("r0");
    for _ in 0..20 {
        a.incr_by("ratelimit:1.2.3.4", 1).await.unwrap();
        b.incr_by("ratelimit:1.2.3.4", 2).await.unwrap();
    }
    assert!(matches!(
        a.wait_remote(1, Duration::from_millis(200)).await,
        Err(Error::Timeout)
    ));
    // reconnect
    a.mm().unwrap().add_peer(p.peer(1));
    b.mm().unwrap().add_peer(p.peer(0));
    eventually("converged", || {
        [&a, &b]
            .iter()
            .all(|n| n.keyspace().get(b"ratelimit:1.2.3.4").as_deref() == Some(&b"61"[..]))
    })
    .await;
    assert!(
        a.wait_remote(1, Duration::from_secs(2)).await.is_ok(),
        "a: {:#?}\nb: {:#?}",
        a.status().mm,
        b.status().mm
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn global_events_cross_clusters_and_cluster_events_dont() {
    let p = Pair::new();
    let a = p.start(0).await;
    let b = p.start(1).await;
    eventually("links", || streaming(&a) && streaming(&b)).await;
    let mut sub_b = b.subscribe();
    let mut sub_a = a.subscribe();
    a.publish(Scope::Cluster, "a-only").await.unwrap();
    a.publish(Scope::Global, "hello-b").await.unwrap();
    // a's own subscribers see both
    let mut seen_a = Vec::new();
    for _ in 0..2 {
        seen_a.push(
            tokio::time::timeout(Duration::from_secs(2), sub_a.recv())
                .await
                .unwrap()
                .unwrap()
                .payload,
        );
    }
    assert_eq!(
        seen_a,
        vec![bytes::Bytes::from("a-only"), bytes::Bytes::from("hello-b")]
    );
    let e = tokio::time::timeout(Duration::from_secs(5), sub_b.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!((&e.payload[..], e.scope), (&b"hello-b"[..], Scope::Global));
    assert!(
        tokio::time::timeout(Duration::from_millis(300), sub_b.recv())
            .await
            .is_err(),
        "no Cluster event crossed"
    );
}
