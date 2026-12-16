//! `vkv::Node` in Raft mode (in-memory router) and the scope rules.

#![expect(
    clippy::large_futures,
    reason = "awaits node startup: a large future, once"
)]

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Weak};
use std::time::Duration;
use vkv::raft::{Handler, RaftConfig, Router};
use vkv::{
    Error, HealthConfig, Member, Node, RaftSetup, RaftTransport, ReadConsistency, Scope, SetOpts,
    Status,
};

fn member(id: u64) -> Member {
    Member {
        name: format!("n{id}"),
        addr: format!("mem://{id}"),
    }
}

async fn cluster(n: u64) -> (Arc<Router>, Vec<Arc<Node>>) {
    let router = Router::new();
    let members: BTreeMap<u64, Member> = (1..=n).map(|i| (i, member(i))).collect();
    let mut nodes = Vec::new();
    for id in 1..=n {
        let node = Node::builder()
            .node_id(format!("n{id}"))
            .cluster_id("eu")
            .health(HealthConfig {
                interval: Duration::from_millis(20),
                raft_quorum_grace: Duration::from_millis(500),
                ..HealthConfig::default()
            })
            .raft(
                RaftSetup::new(
                    id,
                    members.clone(),
                    RaftTransport::custom(router.transport(id)),
                )
                .config(RaftConfig {
                    timeout: Duration::from_millis(800),
                    snapshot_logs: 100,
                    keep_logs: 10,
                    ..RaftConfig::default()
                })
                .initialize(id == 1),
            )
            .start()
            .await
            .unwrap();
        router.register(
            id,
            Arc::downgrade(&node.raft().unwrap()) as Weak<dyn Handler>,
        );
        nodes.push(node);
    }
    wait_leader(&nodes).await;
    (router, nodes)
}

async fn wait_leader(nodes: &[Arc<Node>]) -> usize {
    for _ in 0..300 {
        let leaders: Vec<usize> = (0..nodes.len()).filter(|i| nodes[*i].is_leader()).collect();
        if leaders.len() == 1 && nodes.iter().all(|n| n.leader_info().leader.is_some()) {
            return leaders[0];
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("no leader");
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

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn raft_mode_through_the_facade() {
    let (_router, nodes) = cluster(3).await;
    let leader = wait_leader(&nodes).await;
    let follower = &nodes[(leader + 1) % 3];
    follower
        .set("session:1", "alice", SetOpts::new().ex(60))
        .await
        .unwrap();
    for n in &nodes {
        assert_eq!(
            n.get(b"session:1").await.unwrap().as_deref(),
            Some(&b"alice"[..]),
            "linearizable on {}",
            n.node_id()
        );
    }
    // the other reads are linearizable too: they see the write on every member at once
    for n in &nodes {
        let (_, keys) = n.scan(0, Some(b"session:*"), 100).await.unwrap();
        assert_eq!(keys, ["session:1"]);
        assert_eq!(
            n.scan_prefix(b"session:").await.unwrap(),
            [("session:1".into(), "alice".into())]
        );
        assert_eq!(n.keys(b"sess*").await.unwrap(), ["session:1"]);
        assert!((59..=60).contains(&n.ttl(b"session:1").await.unwrap()));
        assert_eq!(n.strlen(b"session:1").await.unwrap(), 5);
        assert_eq!(n.exists(&["session:1", "nope"]).await.unwrap(), 1);
    }

    // one-time tokens: GETDEL once in the cluster
    nodes[0]
        .set("authcode:x", "code", SetOpts::new())
        .await
        .unwrap();
    let mut got = 0;
    let tasks: Vec<_> = nodes
        .iter()
        .map(|n| {
            let n = n.clone();
            tokio::spawn(async move { n.get_del("authcode:x").await.unwrap() })
        })
        .collect();
    for t in tasks {
        got += usize::from(t.await.unwrap().is_some());
    }
    assert_eq!(got, 1);

    // counters and errors
    assert_eq!(nodes[1].incr_by("hits", 5).await.unwrap(), 5);
    assert_eq!(nodes[2].incr_by("hits", 5).await.unwrap(), 10);
    nodes[0].set("text", "abc", SetOpts::new()).await.unwrap();
    assert_eq!(
        nodes[1].incr_by("text", 1).await.unwrap_err(),
        Error::Value("ERR value is not an integer or out of range".into())
    );

    // events through Raft, the same order everywhere
    let mut subs: Vec<_> = nodes.iter().map(|n| n.subscribe()).collect();
    for (i, n) in nodes.iter().enumerate() {
        n.publish(Scope::Cluster, format!("ev{i}")).await.unwrap();
    }
    let mut orders = Vec::new();
    for s in &mut subs {
        let mut got = Vec::new();
        while got.len() < 3 {
            let e = tokio::time::timeout(Duration::from_secs(5), s.recv())
                .await
                .unwrap()
                .unwrap();
            got.push((e.index, e.payload));
        }
        orders.push(got);
    }
    assert!(orders.windows(2).all(|w| w[0] == w[1]));

    // leader, status, health
    let infos: BTreeSet<_> = nodes.iter().map(|n| n.leader_info().leader).collect();
    assert_eq!(infos.len(), 1, "everyone agrees on the leader");
    let s = nodes[leader].status();
    assert_eq!(s.node.mode, "raft");
    let r = s.raft.unwrap();
    assert_eq!(r.role, "leader");
    assert_eq!(r.members.len(), 3);
    eventually("healthy", || {
        nodes.iter().all(|n| n.health().status == Status::Healthy)
    })
    .await;
    assert!(
        nodes[leader]
            .prometheus()
            .contains("vkv_raft_is_leader{node=\"n")
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn minority_writes_are_never_applied() {
    // a leader cut off from the majority applies none of its writes
    let (router, nodes) = cluster(3).await;
    let leader = wait_leader(&nodes).await;
    router.isolate(leader as u64 + 1);
    let old = &nodes[leader];
    for i in 0..5 {
        let err = old
            .set(format!("minority:{i}"), "x", SetOpts::new())
            .await
            .unwrap_err();
        assert!(matches!(err, Error::NoQuorum | Error::Timeout), "{err:?}");
    }
    assert!(
        old.get(b"anything").await.is_err(),
        "linearizable reads fail too"
    );
    assert!(
        old.get_with(b"anything", ReadConsistency::Local)
            .await
            .is_ok()
    );
    // the isolated member turns unhealthy once it has no leader for the grace period
    eventually("unhealthy", || {
        old.health()
            .check("raft.quorum")
            .is_some_and(|c| c.status == Status::Unhealthy)
    })
    .await;
    assert!(!old.is_ready());

    let majority: Vec<_> = nodes
        .iter()
        .enumerate()
        .filter(|(i, _)| *i != leader)
        .map(|(_, n)| n.clone())
        .collect();
    wait_leader(&majority).await;
    majority[0]
        .set("majority", "ok", SetOpts::new())
        .await
        .unwrap();

    router.heal();
    wait_leader(&nodes).await;
    for n in &nodes {
        assert_eq!(
            n.get(b"majority").await.unwrap().as_deref(),
            Some(&b"ok"[..])
        );
        for i in 0..5 {
            assert_eq!(
                n.get(format!("minority:{i}").as_bytes()).await.unwrap(),
                None,
                "on {}",
                n.node_id()
            );
        }
    }
    eventually("healthy again", || {
        old.health()
            .check("raft.quorum")
            .is_some_and(|c| c.status == Status::Healthy)
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn node_scoped_data_stays_local_and_works_without_quorum() {
    let (router, nodes) = cluster(3).await;
    for n in &nodes {
        n.namespace("html:", Scope::Node);
    }
    nodes[0]
        .set("html:index", "<p>n1</p>", SetOpts::new())
        .await
        .unwrap();
    nodes[1]
        .set("html:index", "<p>n2</p>", SetOpts::new())
        .await
        .unwrap();
    nodes[0].set("shared", "x", SetOpts::new()).await.unwrap();
    assert_eq!(
        nodes[2].get(b"html:index").await.unwrap(),
        None,
        "never replicated"
    );
    assert_eq!(
        nodes[0].get(b"html:index").await.unwrap().as_deref(),
        Some(&b"<p>n1</p>"[..])
    );
    assert_eq!(
        nodes[1].get(b"html:index").await.unwrap().as_deref(),
        Some(&b"<p>n2</p>"[..])
    );
    // explicit scope works without a namespace
    nodes[2]
        .set("local-only", "y", SetOpts::new().scope(Scope::Node))
        .await
        .unwrap();
    assert_eq!(nodes[0].get(b"local-only").await.unwrap(), None);
    // a key lives in one keyspace only
    assert!(matches!(
        nodes[0]
            .set("shared", "z", SetOpts::new().scope(Scope::Node))
            .await,
        Err(Error::Value(_))
    ));
    assert!(matches!(
        nodes[0]
            .set("html:index", "z", SetOpts::new().scope(Scope::Cluster))
            .await,
        Err(Error::Value(_))
    ));

    // node-local writes work without quorum
    let lone = 2;
    router.isolate(lone as u64 + 1);
    nodes[lone]
        .set("html:offline", "ok", SetOpts::new())
        .await
        .unwrap();
    assert_eq!(
        nodes[lone].get(b"html:offline").await.unwrap().as_deref(),
        Some(&b"ok"[..])
    );
    assert!(
        nodes[lone]
            .set("replicated", "no", SetOpts::new())
            .await
            .is_err()
    );
    // reads of node-local keys need no quorum; a linearizable read of a cluster key does,
    // a local one does not
    assert_eq!(nodes[lone].strlen(b"html:offline").await.unwrap(), 2);
    // a node-local key by explicit scope is deleted without quorum too
    let opts = SetOpts::new().scope(Scope::Node);
    nodes[lone].set("local-2", "z", opts.clone()).await.unwrap();
    assert_eq!(nodes[lone].del(&["local-2", "html:none"]).await.unwrap(), 1);
    // so is every other write of it: it goes where the key is
    let n = &nodes[lone];
    n.set("local-3", "1", opts.clone()).await.unwrap();
    assert_eq!(n.append("local-3", "2").await.unwrap(), 2);
    assert_eq!(n.incr_by("local-3", 1).await.unwrap(), 13);
    assert_eq!(n.set_range("local-3", 0, "2").await.unwrap(), 2);
    assert_eq!(
        &n.incr_by_float("local-3", "0.5").await.unwrap()[..],
        b"23.5"
    );
    n.set("local-3", "v", SetOpts::new()).await.unwrap();
    assert!(n.mset([("local-3", "w")], SetOpts::new()).await.unwrap());
    assert_eq!(n.del_if_ne("local-3", "w").await.unwrap(), 0);
    assert_eq!(n.del_if_eq("local-3", "w").await.unwrap(), 1);
    n.set("local-3", "x", opts).await.unwrap();
    assert_eq!(&n.get_del("local-3").await.unwrap().unwrap()[..], b"x");
    // gone: a missing key is a cluster key, read locally without quorum
    let gone = n.reads(ReadConsistency::Local).get(b"local-3").await;
    assert_eq!(gone.unwrap(), None);
    assert!(nodes[lone].mget(&["html:offline", "shared"]).await.is_err());
    let stale = nodes[lone]
        .reads(ReadConsistency::Local)
        .mget(&["html:offline", "shared"])
        .await
        .unwrap();
    assert_eq!(stale[1].as_deref(), Some(&b"x"[..]));
    // SCAN: the first page needs the barrier when linearizable; a local scan sees both
    // keyspaces of the cut-off member
    assert!(nodes[lone].scan(0, None, 100).await.is_err());
    let (next, mut keys) = nodes[lone]
        .reads(ReadConsistency::Local)
        .scan(0, None, 100)
        .await
        .unwrap();
    assert_eq!(next, 0);
    keys.sort();
    for k in ["html:offline", "local-only", "shared"] {
        assert!(keys.iter().any(|x| x == k), "{k} in {keys:?}");
    }
    // scan_prefix: a node-local namespace needs no quorum, any other prefix does when
    // linearizable
    let html = nodes[lone].scan_prefix(b"html:").await.unwrap();
    assert_eq!(html, [("html:offline".into(), "ok".into())]);
    assert!(nodes[lone].scan_prefix(b"sh").await.is_err());
    let stale = nodes[lone]
        .reads(ReadConsistency::Local)
        .scan_prefix(b"sh")
        .await
        .unwrap();
    assert_eq!(stale, [("shared".into(), "x".into())]);
    assert_eq!(nodes[lone].keys(b"html:*").await.unwrap(), ["html:offline"]);
    assert!(nodes[lone].keys(b"*").await.is_err());
    let all = nodes[lone]
        .reads(ReadConsistency::Local)
        .keys(b"*")
        .await
        .unwrap();
    assert!(all.iter().any(|k| k == "shared") && all.iter().any(|k| k == "local-only"));

    // the cut-off member falls behind the log and installs a snapshot: its node-local data survives
    let majority: Vec<_> = nodes.iter().take(2).cloned().collect();
    wait_leader(&majority).await;
    for i in 0..300 {
        majority[i % 2]
            .set(format!("k{i}"), "v", SetOpts::new())
            .await
            .unwrap();
    }
    router.heal();
    // a read fails until the member has rejoined (an election may come first) and caught up
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    loop {
        match nodes[lone].get(b"k299").await {
            Ok(v) if v.as_deref() == Some(&b"v"[..]) => break,
            r if std::time::Instant::now() >= deadline => panic!("not caught up: {r:?}"),
            _ => tokio::time::sleep(Duration::from_millis(50)).await,
        }
    }
    assert!(
        nodes[lone].raft().unwrap().metrics().snapshot.is_some(),
        "it installed a snapshot"
    );
    assert_eq!(
        nodes[lone].get(b"html:offline").await.unwrap().as_deref(),
        Some(&b"ok"[..])
    );
    assert_eq!(
        nodes[lone].get(b"local-only").await.unwrap().as_deref(),
        Some(&b"y"[..])
    );
    // deletes are routed by scope too
    assert_eq!(nodes[lone].del(&["html:offline", "k299"]).await.unwrap(), 2);
    assert_eq!(nodes[0].get(b"k299").await.unwrap(), None);
    assert_eq!(
        nodes[lone].del_prefix("html:").await.unwrap(),
        0,
        "its only html: key is gone"
    );
    assert_eq!(nodes[0].del_prefix("html:").await.unwrap(), 1);
    assert_eq!(
        nodes[1].get(b"html:index").await.unwrap().as_deref(),
        Some(&b"<p>n2</p>"[..]),
        "only n1's copy went"
    );
}

#[cfg(feature = "resp")]
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn resp_writes_go_through_raft() {
    let router = Router::new();
    let members: BTreeMap<u64, Member> = (1..=3).map(|i| (i, member(i))).collect();
    let mut nodes = Vec::new();
    for id in 1..=3u64 {
        let mut b = Node::builder()
            .node_id(format!("n{id}"))
            .cluster_id("eu")
            .raft(
                RaftSetup::new(
                    id,
                    members.clone(),
                    RaftTransport::custom(router.transport(id)),
                )
                .config(
                    // answer before the redis client's own timeout
                    RaftConfig {
                        timeout: Duration::from_millis(300),
                        ..RaftConfig::default()
                    },
                )
                .initialize(id == 1),
            );
        if id == 3 {
            b = b.resp(
                "127.0.0.1:0".parse().unwrap(),
                vkv::resp::RespConfig::default(),
            );
        }
        let node = b.start().await.unwrap();
        router.register(
            id,
            Arc::downgrade(&node.raft().unwrap()) as Weak<dyn Handler>,
        );
        nodes.push(node);
    }
    wait_leader(&nodes).await;
    let url = format!("redis://{}", nodes[2].resp_addr().unwrap());
    let mut con = redis::Client::open(url)
        .unwrap()
        .get_multiplexed_async_connection()
        .await
        .unwrap();
    let _: () = redis::cmd("SET")
        .arg("via-resp")
        .arg("1")
        .query_async(&mut con)
        .await
        .unwrap();
    let ok: Option<String> = redis::cmd("SET")
        .arg("lease")
        .arg("me")
        .arg("NX")
        .arg("PX")
        .arg(5000)
        .query_async(&mut con)
        .await
        .unwrap();
    assert_eq!(ok.as_deref(), Some("OK"));
    let again: Option<String> = redis::cmd("SET")
        .arg("lease")
        .arg("me")
        .arg("NX")
        .query_async(&mut con)
        .await
        .unwrap();
    assert_eq!(again, None);
    for n in &nodes {
        assert_eq!(
            n.get(b"via-resp").await.unwrap().as_deref(),
            Some(&b"1"[..])
        );
    }
    // without quorum, RESP writes fail with CLUSTERDOWN
    router.isolate(3);
    let err = redis::cmd("SET")
        .arg("x")
        .arg("y")
        .query_async::<()>(&mut con)
        .await
        .unwrap_err();
    let text = err.to_string().to_lowercase();
    assert!(
        text.contains("clusterdown") || text.contains("tryagain"),
        "{err}"
    );
}
