//! Raft clusters over the in-memory router: writes, reads, one-time tokens redeemed once,
//! events in the same order on every member.

#![expect(
    clippy::large_futures,
    reason = "awaits node startup: a large future, once"
)]

use bytes::Bytes;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Weak};
use std::time::Duration;
use vkv_core::{Config, Keyspace, SetOpts, SystemClock};
use vkv_raft::{
    Error, Handler, Member, Op, OpResult, RaftConfig, RaftNode, ReadConsistency, Router,
};

fn member(id: u64) -> Member {
    Member {
        name: format!("n{id}"),
        addr: format!("mem://{id}"),
    }
}

fn ks() -> Arc<Keyspace> {
    Arc::new(Keyspace::new(
        Config {
            keep_deleted: false,
            ..Config::default()
        },
        Arc::new(SystemClock),
    ))
}

async fn node(router: &Arc<Router>, id: u64, config: &RaftConfig) -> Arc<RaftNode> {
    let n = RaftNode::start(id, ks(), router.transport(id), config.clone())
        .await
        .unwrap();
    let weak: Weak<dyn Handler> = Arc::downgrade(&n) as Weak<dyn Handler>;
    router.register(id, weak);
    n
}

async fn cluster(n: u64, config: RaftConfig) -> (Arc<Router>, Vec<Arc<RaftNode>>) {
    let router = Router::new();
    let mut nodes = Vec::new();
    for id in 1..=n {
        nodes.push(node(&router, id, &config).await);
    }
    let members: BTreeMap<u64, Member> = (1..=n).map(|id| (id, member(id))).collect();
    nodes[0].initialize(members).await.unwrap();
    wait_leader(&nodes).await;
    (router, nodes)
}

async fn wait_leader(nodes: &[Arc<RaftNode>]) -> u64 {
    for _ in 0..300 {
        let leaders: BTreeSet<_> = nodes.iter().filter_map(|n| n.leader()).collect();
        if leaders.len() == 1 {
            let l = *leaders.first().unwrap();
            if nodes.iter().any(|n| n.id() == l && n.is_leader()) {
                return l;
            }
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("no leader");
}

fn set(k: &str, v: &str) -> Op {
    Op::Set {
        key: Bytes::from(k.to_string()).into(),
        value: Bytes::from(v.to_string()).into(),
        opts: SetOpts::new(),
    }
}

fn by_id(nodes: &[Arc<RaftNode>], id: u64) -> &Arc<RaftNode> {
    nodes.iter().find(|n| n.id() == id).unwrap()
}

fn config() -> RaftConfig {
    RaftConfig {
        cluster: "eu".into(),
        ..RaftConfig::default()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn writes_anywhere_and_linearizable_reads_everywhere() {
    let (_router, nodes) = cluster(3, config()).await;
    let leader = wait_leader(&nodes).await;
    for n in &nodes {
        let key = format!("written-on-{}", n.id());
        let r = n.write(vec![set(&key, "v")]).await.unwrap();
        assert!(matches!(r[0], OpResult::Set(_)));
        // a linearizable read on every member sees it right away, followers included
        for m in &nodes {
            let v = m
                .get(key.as_bytes(), ReadConsistency::Linearizable)
                .await
                .unwrap();
            assert_eq!(
                v.as_deref(),
                Some(&b"v"[..]),
                "member {} after write on {} (leader {leader})",
                m.id(),
                n.id()
            );
        }
    }
    // every member applied the same stamps
    let entries: Vec<_> = nodes.iter().map(|n| n.keyspace().entries()).collect();
    assert!(entries.windows(2).all(|w| w[0] == w[1]));
    // writes carry the cluster's origin
    let e = &entries[0][0];
    assert_eq!(e.stamp.origin, vkv_raft::cluster_origin("eu"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn getdel_returns_a_token_at_most_once() {
    // one-time tokens (auth codes) are redeemed once in the cluster
    let (_router, nodes) = cluster(3, config()).await;
    let tokens = 50;
    let ops: Vec<Op> = (0..tokens)
        .map(|i| set(&format!("authcode:{i}"), "x"))
        .collect();
    nodes[0].write(ops).await.unwrap();
    let mut tasks = Vec::new();
    for n in &nodes {
        for i in 0..tokens {
            let n = n.clone();
            tasks.push(tokio::spawn(async move {
                let r = n
                    .write(vec![Op::GetDel {
                        key: Bytes::from(format!("authcode:{i}")).into(),
                    }])
                    .await
                    .unwrap();
                match &r[0] {
                    OpResult::Value(v) => (i, v.is_some()),
                    other => panic!("{other:?}"),
                }
            }));
        }
    }
    let mut redeemed = vec![0; tokens];
    for t in tasks {
        let (i, got) = t.await.unwrap();
        redeemed[i] += usize::from(got);
    }
    assert!(
        redeemed.iter().all(|n| *n == 1),
        "each token exactly once: {redeemed:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn conditional_writes_have_one_winner_and_counters_are_exact() {
    let (_router, nodes) = cluster(3, config()).await;
    let mut tasks = Vec::new();
    for n in &nodes {
        for _ in 0..30 {
            let n = n.clone();
            tasks.push(tokio::spawn(async move {
                let r = n
                    .write(vec![
                        Op::IncrBy {
                            key: "hits".into(),
                            delta: 1,
                            scope: vkv_core::Scope::Global,
                        },
                        Op::Set {
                            key: "leader-lease".into(),
                            value: format!("n{}", n.id()).into(),
                            opts: SetOpts::new().nx().px(60_000),
                        },
                    ])
                    .await
                    .unwrap();
                matches!(&r[1], OpResult::Set(s) if s.applied)
            }));
        }
    }
    let mut winners = 0;
    for t in tasks {
        winners += usize::from(t.await.unwrap());
    }
    assert_eq!(winners, 1, "SET NX: one winner in the cluster");
    for n in &nodes {
        assert_eq!(
            n.get(b"hits", ReadConsistency::Linearizable)
                .await
                .unwrap()
                .as_deref(),
            Some(&b"90"[..])
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn events_arrive_in_the_same_order_everywhere() {
    // every member sees the cluster's events in the same order
    let (_router, nodes) = cluster(3, config()).await;
    let mut subs: Vec<_> = nodes.iter().map(|n| n.subscribe()).collect();
    let mut tasks = Vec::new();
    for n in &nodes {
        for i in 0..40 {
            let n = n.clone();
            tasks.push(tokio::spawn(async move {
                n.publish(Bytes::from(format!("{}:{i}", n.id())))
                    .await
                    .unwrap()
            }));
        }
    }
    for t in tasks {
        t.await.unwrap();
    }
    let mut seen = Vec::new();
    for sub in &mut subs {
        let mut got = Vec::new();
        while got.len() < 120 {
            let e = tokio::time::timeout(Duration::from_secs(5), sub.recv())
                .await
                .unwrap()
                .unwrap();
            got.push((e.index, e.payload));
        }
        seen.push(got);
    }
    assert!(
        seen.windows(2).all(|w| w[0] == w[1]),
        "same events, same order on every member"
    );
    let indexes: Vec<u64> = seen[0].iter().map(|(i, _)| *i).collect();
    assert!(indexes.windows(2).all(|w| w[0] < w[1]));
    let distinct: BTreeSet<_> = seen[0].iter().map(|(_, p)| p.clone()).collect();
    assert_eq!(distinct.len(), 120, "each event once");
    // the ring lets a late subscriber catch up
    assert_eq!(nodes[1].events_after(0).len(), 120);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn isolated_leader_fails_writes_and_the_majority_continues() {
    let (router, nodes) = cluster(
        3,
        RaftConfig {
            timeout: Duration::from_millis(700),
            ..config()
        },
    )
    .await;
    let old = wait_leader(&nodes).await;
    router.isolate(old);
    let err = by_id(&nodes, old)
        .write(vec![set("minority", "lost")])
        .await
        .unwrap_err();
    assert!(matches!(err, Error::NoQuorum | Error::Timeout), "{err:?}");
    // a linearizable read fails too; a local one works
    assert!(
        by_id(&nodes, old)
            .get(b"x", ReadConsistency::Linearizable)
            .await
            .is_err()
    );
    assert!(
        by_id(&nodes, old)
            .get(b"x", ReadConsistency::Local)
            .await
            .is_ok()
    );

    let majority: Vec<_> = nodes.iter().filter(|n| n.id() != old).cloned().collect();
    let new = wait_leader(&majority).await;
    assert_ne!(new, old);
    majority[0]
        .write(vec![set("majority", "ok")])
        .await
        .unwrap();

    router.heal();
    let all = wait_leader(&nodes).await;
    assert_ne!(all, 0);
    for n in &nodes {
        assert_eq!(
            n.get(b"majority", ReadConsistency::Linearizable)
                .await
                .unwrap()
                .as_deref(),
            Some(&b"ok"[..])
        );
        assert_eq!(
            n.get(b"minority", ReadConsistency::Linearizable)
                .await
                .unwrap(),
            None,
            "uncommitted write never applied"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn lagging_member_catches_up_by_snapshot() {
    let (router, nodes) = cluster(
        3,
        RaftConfig {
            snapshot_logs: 50,
            keep_logs: 10,
            ..config()
        },
    )
    .await;
    let leader = wait_leader(&nodes).await;
    let lagging = nodes.iter().find(|n| n.id() != leader).unwrap().clone();
    router.isolate(lagging.id());
    let writer = by_id(&nodes, leader).clone();
    for i in 0..400 {
        writer
            .write(vec![set(&format!("k{i}"), &i.to_string())])
            .await
            .unwrap();
    }
    writer.publish("after-isolation".into()).await.unwrap();
    // the log is purged past the lagging member once a snapshot was built (asynchronously)
    let mut purged = None;
    for _ in 0..200 {
        purged = writer.metrics().purged;
        if purged.is_some_and(|p| p.index > 50) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(purged.is_some_and(|p| p.index > 50), "{purged:?}");
    let mut sub = lagging.subscribe();
    router.heal();
    let v = lagging
        .get(b"k399", ReadConsistency::Linearizable)
        .await
        .unwrap();
    assert_eq!(v.as_deref(), Some(&b"399"[..]));
    assert!(lagging.metrics().snapshot.is_some(), "installed a snapshot");
    assert_eq!(lagging.keyspace().entries(), writer.keyspace().entries());
    // events the snapshot covered reach the lagging member's subscribers
    let e = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let e = sub.recv().await.unwrap();
            if &e.payload[..] == b"after-isolation" {
                return e;
            }
        }
    })
    .await
    .unwrap();
    assert!(e.index > 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn membership_changes() {
    let (router, mut nodes) = cluster(3, config()).await;
    nodes[0].write(vec![set("before", "4")]).await.unwrap();
    let n4 = node(&router, 4, &config()).await;
    let leader = by_id(&nodes, wait_leader(&nodes).await).clone();
    leader.add_learner(4, member(4)).await.unwrap();
    // add_learner returns once the learner's log caught up; applying may take a moment longer
    let mut caught_up = false;
    for _ in 0..100 {
        if n4
            .get(b"before", ReadConsistency::Local)
            .await
            .unwrap()
            .as_deref()
            == Some(&b"4"[..])
        {
            caught_up = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(caught_up, "learner caught up");
    leader.change_membership([2, 3, 4].into()).await.unwrap();
    nodes.push(n4.clone());
    // node 4 learns the new membership when the entry reaches it
    let mut voters = BTreeSet::new();
    for _ in 0..100 {
        voters = n4
            .metrics()
            .membership_config
            .membership()
            .voter_ids()
            .collect();
        if voters == BTreeSet::from([2, 3, 4]) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(voters, [2, 3, 4].into());
    // node 1 is out; the rest work on
    router.isolate(1);
    let rest: Vec<_> = nodes.iter().filter(|n| n.id() != 1).cloned().collect();
    wait_leader(&rest).await;
    rest[2].write(vec![set("after", "x")]).await.unwrap();
    assert_eq!(
        rest[0]
            .get(b"after", ReadConsistency::Linearizable)
            .await
            .unwrap()
            .as_deref(),
        Some(&b"x"[..])
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn never_two_leaders_after_isolating_the_leader() {
    let (router, nodes) = cluster(3, config()).await;
    let old = wait_leader(&nodes).await;
    let isolated_at = std::time::Instant::now();
    router.isolate(old);
    let mut old_stopped = None;
    let deadline = std::time::Instant::now() + Duration::from_secs(3);
    while std::time::Instant::now() < deadline {
        let leaders = nodes.iter().filter(|n| n.is_leader()).count();
        assert!(leaders <= 1, "two members act as leader");
        if old_stopped.is_none() && !by_id(&nodes, old).is_leader() {
            old_stopped = Some(isolated_at.elapsed());
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let stopped = old_stopped.expect("the isolated leader gave up");
    assert!(
        stopped < config().election_min + Duration::from_millis(100),
        "{stopped:?}"
    );
    assert!(
        nodes.iter().any(|n| n.id() != old && n.is_leader()),
        "the majority elected a new leader"
    );
}
