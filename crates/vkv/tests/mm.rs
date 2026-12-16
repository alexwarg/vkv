//! Multi-master over the real transport: three nodes on loopback.
#![cfg(feature = "noise")]
#![expect(
    clippy::cast_possible_truncation,
    clippy::cast_possible_wrap,
    clippy::cast_sign_loss,
    reason = "small test values"
)]
#![expect(
    clippy::large_futures,
    reason = "awaits node startup: a large future, once"
)]

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;
use vkv::mm::{MmConfig, PeerAddr};
use vkv::net::{Endpoint, NetConfig, PeerConfig, PrivateKey};
use vkv::{ExpireCond, ExpireTime, GetEx, MmSetup, Node, SetOpts, Status};

struct Cluster {
    keys: Vec<PrivateKey>,
    addrs: Vec<SocketAddr>,
}

fn free_addr() -> SocketAddr {
    let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    l.local_addr().unwrap()
}

impl Cluster {
    fn new(n: usize) -> Self {
        Cluster {
            keys: (0..n).map(|_| PrivateKey::generate()).collect(),
            addrs: (0..n).map(|_| free_addr()).collect(),
        }
    }

    async fn start(&self, i: usize) -> Arc<Node> {
        let name = |j: usize| format!("region-{j}");
        let others: Vec<usize> = (0..self.keys.len()).filter(|j| *j != i).collect();
        let endpoint = Endpoint::new(
            name(i),
            self.keys[i].clone(),
            None,
            others
                .iter()
                .map(|&j| PeerConfig::new(name(j), self.keys[j].public_key()))
                .collect(),
            NetConfig::default(),
        );
        Node::builder()
            .node_id(name(i))
            .cluster_id(name(i))
            .mm(MmSetup::new(
                endpoint,
                self.addrs[i],
                others
                    .iter()
                    .map(|&j| PeerAddr::single(name(j), self.addrs[j]))
                    .collect(),
            )
            .config(MmConfig {
                gc_bucket: Duration::from_millis(200),
                gc_interval: Duration::from_millis(50),
                heartbeat: Duration::from_millis(50),
                ..MmConfig::default()
            }))
            .start()
            .await
            .unwrap()
    }
}

async fn eventually(what: &str, mut f: impl FnMut() -> bool) {
    for _ in 0..200 {
        if f() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("timed out waiting for {what}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn three_regions_replicate_over_noise() {
    let c = Cluster::new(3);
    let mut nodes = vec![c.start(0).await, c.start(1).await, c.start(2).await];

    nodes[0]
        .set("session:1", "alice", SetOpts::new().ex(300))
        .await
        .unwrap();
    nodes[1].incr_by("ratelimit:ip", 5).await.unwrap();
    nodes[2].incr_by("ratelimit:ip", 7).await.unwrap();
    eventually("replication", || {
        nodes.iter().all(|n| {
            n.keyspace().get(b"session:1").as_deref() == Some(&b"alice"[..])
                && n.keyspace().get(b"ratelimit:ip").as_deref() == Some(&b"12"[..])
        })
    })
    .await;
    // the TTL travels as an absolute expiry
    assert!(nodes[2].keyspace().ttl(b"session:1") > 290);

    // one-time token: GETDEL on one region deletes everywhere
    nodes[0]
        .set("authcode:x", "code", SetOpts::new())
        .await
        .unwrap();
    eventually("authcode", || {
        nodes[2].keyspace().get(b"authcode:x").is_some()
    })
    .await;
    assert_eq!(
        nodes[2].get_del("authcode:x").await.unwrap().as_deref(),
        Some(&b"code"[..])
    );
    eventually("delete", || {
        nodes
            .iter()
            .all(|n| n.keyspace().get(b"authcode:x").is_none())
    })
    .await;
    // markers are removed once every region acked them
    eventually("marker GC", || {
        nodes
            .iter()
            .all(|n| n.keyspace().entry(b"authcode:x").is_none())
    })
    .await;

    eventually("healthy", || {
        nodes.iter().all(|n| n.health().status == Status::Healthy)
    })
    .await;
    let s = nodes[0].status();
    assert_eq!(s.node.mode, "mm");
    let mm = s.mm.unwrap();
    assert_eq!(mm.peers.len(), 2);
    assert!(
        mm.peers
            .iter()
            .all(|p| p.out == "streaming" && p.inl == "streaming")
    );
    assert!(nodes[0].prometheus().contains("vkv_mm_peer_streaming{node=\"region-0\",cluster=\"region-0\",peer=\"region-1\",link=\"out\"} 1"));

    // region 1 restarts without persistence: it gets everything back by snapshot merges
    nodes[1].shutdown();
    drop(nodes.remove(1));
    nodes[0]
        .set("while-down", "x", SetOpts::new())
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;
    let restarted = c.start(1).await;
    eventually("restart merge", || {
        restarted.keyspace().get(b"session:1").is_some()
            && restarted.keyspace().get(b"while-down").is_some()
            && restarted.keyspace().get(b"ratelimit:ip").as_deref() == Some(&b"12"[..])
    })
    .await;
    restarted
        .set("from-restarted", "y", SetOpts::new())
        .await
        .unwrap();
    eventually("writes after restart", || {
        nodes
            .iter()
            .all(|n| n.keyspace().get(b"from-restarted").is_some())
    })
    .await;
    nodes.insert(1, restarted);
    eventually("healthy after restart", || {
        nodes.iter().all(|n| n.health().status == Status::Healthy)
    })
    .await;
}

fn streaming(n: &Node) -> bool {
    n.status().mm.is_some_and(|m| {
        m.peers
            .iter()
            .all(|p| p.out == "streaming" && p.inl == "streaming")
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn writes_through_the_keyspace_directly_stay_local() {
    let c = Cluster::new(2);
    let a = c.start(0).await;
    let b = c.start(1).await;
    eventually("links", || streaming(&a) && streaming(&b)).await;
    a.keyspace()
        .local()
        .set("bypass", "local-only", SetOpts::new())
        .unwrap();
    a.set("through-node", "replicated", SetOpts::new())
        .await
        .unwrap();
    eventually("node write", || b.keyspace().get(b"through-node").is_some()).await;
    assert!(b.keyspace().get(b"bypass").is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_large_del_prefix_replicates_in_steps() {
    let c = Cluster::new(2);
    let a = c.start(0).await;
    let b = c.start(1).await;
    eventually("links", || streaming(&a) && streaming(&b)).await;
    // several steps of vkv_core::STEP keys
    let n = 3 * vkv::core::STEP + 17;
    for i in 0..n {
        a.set(format!("p:{i}"), "v", SetOpts::new()).await.unwrap();
    }
    a.set("q", "v", SetOpts::new()).await.unwrap();
    eventually("sets", || b.keyspace().get(b"q").is_some()).await;
    assert_eq!(b.keyspace().scan_prefix(b"p:").len(), n);
    assert_eq!(a.del_prefix("p:").await.unwrap(), n as i64);
    assert_eq!(
        a.keyspace().scan_prefix(b"p:"),
        [] as [(vkv::Key, vkv::Val); 0]
    );
    eventually("deletes", || b.keyspace().scan_prefix(b"p:").is_empty()).await;
    assert!(b.keyspace().get(b"q").is_some());
}

/// The worked case over the real transport: `SET k v EX 10` on A and `EXPIREAT k T` (later) on
/// B, issued concurrently. Both regions converge to the new value: with the `SET`'s expiry if
/// the `EXPIREAT` ran on the old value (and was dropped with it), or with `T` if it ran on `v`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_set_ex_and_expireat_converge() {
    let c = Cluster::new(2);
    let a = c.start(0).await;
    let b = c.start(1).await;
    eventually("links", || streaming(&a) && streaming(&b)).await;
    a.set("k", "v0", SetOpts::new()).await.unwrap();
    eventually("initial value", || b.keyspace().get(b"k").is_some()).await;

    let t = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
        + 600_000;
    let (set, exp) = tokio::join!(
        a.set("k", "v", SetOpts::new().ex(10)),
        b.expire("k", ExpireTime::PxAt(t as i64), ExpireCond::default()),
    );
    set.unwrap();
    assert!(exp.unwrap(), "b had the key");
    let same = || {
        let (ea, eb) = (a.keyspace().entry(b"k"), b.keyspace().entry(b"k"));
        ea.zip(eb)
            .is_some_and(|(x, y)| x == y && x.to_bytes().as_deref() == Some(b"v"))
    };
    eventually("convergence", same).await;
    let pt = a.keyspace().pexpiretime(b"k") as u64;
    assert!(
        pt == t || a.keyspace().pttl(b"k") <= 10_000,
        "EXPIREAT on v, or the SET's own expiry"
    );

    // PERSIST, GETEX and MSETEX replicate as their outcome
    assert!(a.persist("k").await.unwrap());
    eventually("persist", || b.keyspace().pttl(b"k") == -1).await;
    assert_eq!(
        b.get_ex("k", GetEx::Px(30_000)).await.unwrap().as_deref(),
        Some(&b"v"[..])
    );
    eventually("getex", || a.keyspace().pttl(b"k") > 0).await;
    assert!(
        a.mset([("m1", "1"), ("m2", "2")], SetOpts::new().nx().px(60_000))
            .await
            .unwrap()
    );
    eventually("msetex", || {
        b.keyspace().get(b"m2").is_some() && b.keyspace().pttl(b"m1") > 0
    })
    .await;
    // string rewrites replicate as new versions with the TTL kept
    assert_eq!(a.append("m1", "0").await.unwrap(), 2);
    assert_eq!(a.set_range("m1", 0, "2").await.unwrap(), 2);
    assert_eq!(&a.incr_by_float("m1", "0.5").await.unwrap()[..], b"20.5");
    eventually("string rewrites", || {
        b.keyspace().get(b"m1").as_deref() == Some(&b"20.5"[..]) && b.keyspace().pttl(b"m1") > 0
    })
    .await;
}

#[cfg(feature = "resp")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn resp_writes_replicate() {
    let c = Cluster::new(2);
    let key = c.keys[0].clone();
    let others = vec![PeerConfig::new("region-1", c.keys[1].public_key())];
    let endpoint = Endpoint::new("region-0", key, None, others, NetConfig::default());
    let a = Node::builder()
        .node_id("region-0")
        .mm(MmSetup::new(
            endpoint,
            c.addrs[0],
            vec![PeerAddr::single("region-1", c.addrs[1])],
        ))
        .resp(
            "127.0.0.1:0".parse().unwrap(),
            vkv::resp::RespConfig::default(),
        )
        .start()
        .await
        .unwrap();
    let b = c.start(1).await;
    eventually("links", || streaming(&a) && streaming(&b)).await;
    let url = format!("redis://{}", a.resp_addr().unwrap());
    let mut con = redis::Client::open(url)
        .unwrap()
        .get_multiplexed_async_connection()
        .await
        .unwrap();
    let _: () = redis::cmd("SET")
        .arg("via-resp")
        .arg("1")
        .arg("EX")
        .arg(60)
        .query_async(&mut con)
        .await
        .unwrap();
    let _: i64 = redis::cmd("INCRBY")
        .arg("counter")
        .arg(3)
        .query_async(&mut con)
        .await
        .unwrap();
    eventually("resp writes", || {
        b.keyspace().get(b"via-resp").is_some()
            && b.keyspace().get(b"counter").as_deref() == Some(&b"3"[..])
    })
    .await;
    let _: i64 = redis::cmd("DEL")
        .arg("via-resp")
        .query_async(&mut con)
        .await
        .unwrap();
    eventually("resp delete", || b.keyspace().get(b"via-resp").is_none()).await;
}

/// A node outside Raft goes by its cluster's name, not its own: the peers know the cluster.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn named_by_the_cluster() {
    let keys: Vec<PrivateKey> = (0..2).map(|_| PrivateKey::generate()).collect();
    let addrs: Vec<SocketAddr> = (0..2).map(|_| free_addr()).collect();
    let (nodes, clusters) = (["eu-1", "us-1"], ["eu", "us"]);
    let mut started = Vec::new();
    for i in 0..2 {
        let j = 1 - i;
        let allow = vec![PeerConfig::new(nodes[j], keys[j].public_key())];
        let endpoint = Endpoint::new(nodes[i], keys[i].clone(), None, allow, NetConfig::default());
        let peer = PeerAddr::new(clusters[j], [(nodes[j], addrs[j])]);
        let node = Node::builder()
            .node_id(nodes[i])
            .cluster_id(clusters[i])
            .mm(
                MmSetup::new(endpoint, addrs[i], vec![peer]).config(MmConfig {
                    heartbeat: Duration::from_millis(50),
                    ..MmConfig::default()
                }),
            )
            .start()
            .await
            .unwrap();
        started.push(node);
    }
    let (a, b) = (&started[0], &started[1]);
    eventually("links", || streaming(a) && streaming(b)).await;
    a.set("from-eu", "1", SetOpts::new()).await.unwrap();
    b.set("from-us", "1", SetOpts::new()).await.unwrap();
    eventually("both ways", || {
        a.keyspace().get(b"from-us").is_some() && b.keyspace().get(b"from-eu").is_some()
    })
    .await;
}
