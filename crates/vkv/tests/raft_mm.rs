//! raft+mm: two Raft clusters of three, multi-master between their leaders over Noise
//! (convergence, and no lost writes, across leader changes).

#![expect(
    clippy::large_futures,
    reason = "awaits node startup: a large future, once"
)]

use bytes::Bytes;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;
use std::net::SocketAddr;
use std::sync::{Arc, Weak};
use std::time::Duration;
use vkv::mm::{MmConfig, PeerAddr};
use vkv::net::{Endpoint, NetConfig, PeerConfig, PrivateKey};
use vkv::raft::{Handler, RaftConfig, Router};
use vkv::{Member, MmSetup, Node, RaftSetup, RaftTransport, Scope, SetOpts};

fn free_addr() -> SocketAddr {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
}

struct Cluster {
    name: &'static str,
    router: Arc<Router>,
    nodes: Vec<Arc<Node>>,
}

struct World {
    keys: BTreeMap<String, PrivateKey>,
    mm_addrs: BTreeMap<String, SocketAddr>,
}

fn member_name(cluster: &str, id: u64) -> String {
    format!("{cluster}-{id}")
}

impl World {
    fn new() -> Self {
        let mut keys = BTreeMap::new();
        let mut mm_addrs = BTreeMap::new();
        for c in ["eu", "us"] {
            for id in 1..=3 {
                keys.insert(member_name(c, id), PrivateKey::generate());
                mm_addrs.insert(member_name(c, id), free_addr());
            }
        }
        World { keys, mm_addrs }
    }

    async fn cluster(&self, name: &'static str, other: &'static str) -> Cluster {
        let router = Router::new();
        let members: BTreeMap<u64, Member> = (1..=3)
            .map(|i| {
                (
                    i,
                    Member {
                        name: member_name(name, i),
                        addr: format!("mem://{i}"),
                    },
                )
            })
            .collect();
        let mut nodes = Vec::new();
        for id in 1..=3u64 {
            let me = member_name(name, id);
            // the transport knows the other cluster's members (multi-master)
            let allow = (1..=3)
                .map(|j| {
                    PeerConfig::new(
                        member_name(other, j),
                        self.keys[&member_name(other, j)].public_key(),
                    )
                })
                .collect();
            let endpoint = Endpoint::new(
                me.clone(),
                self.keys[&me].clone(),
                None,
                allow,
                NetConfig::default(),
            );
            let peer = PeerAddr {
                name: other.to_string(),
                members: (1..=3)
                    .map(|j| {
                        (
                            member_name(other, j),
                            self.mm_addrs[&member_name(other, j)].to_string(),
                        )
                    })
                    .collect(),
            };
            let node = Node::builder()
                .node_id(me.clone())
                .cluster_id(name)
                .raft(RaftSetup {
                    id,
                    config: RaftConfig {
                        timeout: Duration::from_millis(800),
                        ..RaftConfig::default()
                    },
                    members: members.clone(),
                    initialize: id == 1,
                    transport: RaftTransport::Custom(router.transport(id)),
                })
                .mm(MmSetup {
                    config: MmConfig {
                        heartbeat: Duration::from_millis(50),
                        gc_interval: Duration::from_millis(100),
                        // the production default: counters created concurrently in both
                        // clusters merge only while both have the same counter horizon (the
                        // same bucket)
                        ..MmConfig::default()
                    },
                    transport: endpoint,
                    listen: self.mm_addrs[&me].to_string(),
                    peers: vec![peer],
                })
                .start()
                .await
                .unwrap();
            router.register(
                id,
                Arc::downgrade(&node.raft().unwrap()) as Weak<dyn Handler>,
            );
            nodes.push(node);
        }
        Cluster {
            name,
            router,
            nodes,
        }
    }
}

impl Cluster {
    fn leader(&self) -> Option<usize> {
        let l: Vec<usize> = (0..3).filter(|i| self.nodes[*i].is_leader()).collect();
        (l.len() == 1).then(|| l[0])
    }

    /// The leader runs multi-master and both of its links stream.
    fn mm_ready(&self) -> bool {
        self.leader().is_some_and(|l| {
            self.nodes[l].status().mm.is_some_and(|m| {
                !m.peers.is_empty()
                    && m.peers
                        .iter()
                        .all(|p| p.out == "streaming" && p.inl == "streaming")
            })
        })
    }

    fn live(&self, i: usize) -> BTreeMap<Bytes, Bytes> {
        self.nodes[i]
            .keyspace()
            .scan_prefix(b"")
            .into_iter()
            .map(|(k, v)| (Bytes::from(k), Bytes::from(v)))
            .collect()
    }
}

async fn eventually(what: &str, mut f: impl FnMut() -> bool) {
    for _ in 0..600 {
        if f() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("timed out waiting for {what}");
}

fn dump(cs: &[&Cluster]) -> String {
    let mut out = String::new();
    for c in cs {
        for (i, n) in c.nodes.iter().enumerate() {
            let keys: Vec<_> = c
                .live(i)
                .into_iter()
                .map(|(k, v)| {
                    format!(
                        "{}={}",
                        String::from_utf8_lossy(&k),
                        String::from_utf8_lossy(&v)
                    )
                })
                .collect();
            let _ = write!(
                out,
                "{} n{i} leader={} mm={:?}\n  {:?}\n",
                c.name,
                n.is_leader(),
                n.status().mm.map(|m| m
                    .peers
                    .iter()
                    .map(|p| (
                        p.out.clone(),
                        p.inl.clone(),
                        p.acked,
                        p.lag_frames,
                        p.frames_tx,
                        p.frames_rx,
                        p.merges
                    ))
                    .collect::<Vec<_>>()),
                keys
            );
        }
    }
    out
}

/// Retries a write until a leader takes it (leader changes in progress).
async fn write(c: &Cluster, i: usize, key: &str, value: &str) {
    for _ in 0..100 {
        if c.nodes[i]
            .set(key.to_string(), value.to_string(), SetOpts::new())
            .await
            .is_ok()
        {
            return;
        }
        tokio::time::sleep(Duration::from_millis(30)).await;
    }
    panic!("{}: write {key} never succeeded", c.name);
}

async fn incr(c: &Cluster, i: usize, key: &str, by: i64) {
    for _ in 0..100 {
        if c.nodes[i].incr_by(key.to_string(), by).await.is_ok() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(30)).await;
    }
    panic!("{}: incr {key} never succeeded", c.name);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn two_clusters_of_three_across_leader_changes() {
    let world = World::new();
    let eu = world.cluster("eu", "us").await;
    let us = world.cluster("us", "eu").await;
    eventually("multi-master between the leaders", || {
        eu.mm_ready() && us.mm_ready()
    })
    .await;
    for c in [&eu, &us] {
        assert_eq!(c.nodes[0].status().node.mode, "raft+mm");
        let followers_running = (0..3)
            .filter(|i| Some(*i) != c.leader())
            .filter(|i| c.nodes[*i].mm().is_some())
            .count();
        assert_eq!(followers_running, 0, "only the leader runs multi-master");
    }

    // writes on followers of both clusters reach every member of the other cluster
    let eu_follower = (eu.leader().unwrap() + 1) % 3;
    let us_follower = (us.leader().unwrap() + 2) % 3;
    write(&eu, eu_follower, "session:eu", "from-eu").await;
    write(&us, us_follower, "session:us", "from-us").await;
    incr(&eu, 0, "ratelimit:ip", 5).await;
    incr(&us, 1, "ratelimit:ip", 7).await;
    let ok = tokio::time::timeout(Duration::from_secs(8), async {
        loop {
            let done = [&eu, &us].iter().all(|c| {
                (0..3).all(|i| {
                    let ks = c.nodes[i].keyspace();
                    ks.get(b"session:eu").is_some()
                        && ks.get(b"session:us").is_some()
                        && ks.get(b"ratelimit:ip").as_deref() == Some(&b"12"[..])
                })
            });
            if done {
                return;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await;
    assert!(ok.is_ok(), "replication:\n{}", dump(&[&eu, &us]));

    // Global events cross, Cluster events don't
    let mut sub = us.nodes[2].subscribe();
    eu.nodes[0]
        .publish(Scope::Cluster, "eu-only")
        .await
        .unwrap();
    eu.nodes[1]
        .publish(Scope::Global, "to-everyone")
        .await
        .unwrap();
    let got = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let e = sub.recv().await.unwrap();
            if e.scope == Scope::Global {
                return e;
            }
            assert_ne!(&e.payload[..], b"eu-only");
        }
    })
    .await
    .unwrap();
    assert_eq!(&got.payload[..], b"to-everyone");

    // eu loses its leader while us keeps writing: nothing us sent may get lost
    let snapshots_us_to_eu =
        |us: &Cluster| us.nodes[us.leader().unwrap()].status().mm.unwrap().peers[0].snapshots_sent;
    let us_leader_before = us.leader().unwrap();
    let sent_before = snapshots_us_to_eu(&us);
    let old = eu.leader().unwrap();
    eu.router.isolate(old as u64 + 1);
    let writer = tokio::spawn({
        let us_nodes = us.nodes.clone();
        async move {
            for i in 0..60 {
                let n = &us_nodes[i % 3];
                for _ in 0..100 {
                    if n.set(format!("burst:{i}"), "x", SetOpts::new())
                        .await
                        .is_ok()
                    {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
        }
    });
    eventually("eu elects a new leader", || {
        eu.leader().is_some_and(|l| l != old)
    })
    .await;
    writer.await.unwrap();
    eu.router.heal();
    eventually("eu multi-master moved to the new leader", || eu.mm_ready()).await;
    // eu's new leader resumed us's log from the position kept in Raft: no snapshot from us
    if us.leader() == Some(us_leader_before) {
        assert_eq!(
            snapshots_us_to_eu(&us),
            sent_before,
            "us had to send eu a snapshot again"
        );
    }

    // and us loses its leader too, while eu writes
    let old_us = us.leader().unwrap();
    us.router.isolate(old_us as u64 + 1);
    for i in 0..30 {
        write(&eu, i % 3, &format!("eu-burst:{i}"), "y").await;
    }
    incr(&eu, 2, "ratelimit:ip", 100).await;
    eventually("us elects a new leader", || {
        us.leader().is_some_and(|l| l != old_us)
    })
    .await;
    us.router.heal();
    eventually("us multi-master moved", || us.mm_ready() && eu.mm_ready()).await;

    // deletes and one-time tokens across clusters
    write(&eu, 0, "authcode:x", "code").await;
    eventually("token replicated", || {
        us.nodes[0].keyspace().get(b"authcode:x").is_some()
    })
    .await;
    assert_eq!(
        us.nodes[0].get_del("authcode:x").await.unwrap().as_deref(),
        Some(&b"code"[..])
    );

    // every member of both clusters holds the same data
    let mut last = BTreeSet::new();
    eventually("convergence", || {
        let states: Vec<_> = [&eu, &us]
            .iter()
            .flat_map(|c| (0..3).map(|i| c.live(i)))
            .collect();
        last = states.iter().map(BTreeMap::len).collect();
        states.windows(2).all(|w| w[0] == w[1])
    })
    .await;
    let state = eu.live(0);
    for i in 0..60 {
        assert!(
            state.contains_key(format!("burst:{i}").as_bytes()),
            "burst:{i} lost across eu's leader change"
        );
    }
    for i in 0..30 {
        assert!(
            state.contains_key(format!("eu-burst:{i}").as_bytes()),
            "eu-burst:{i} lost across us's leader change"
        );
    }
    assert_eq!(
        state.get(&b"ratelimit:ip"[..]).map(|v| &v[..]),
        Some(&b"112"[..])
    );
    assert!(!state.contains_key(&b"authcode:x"[..]));
    let _ = last;

    // the aggregated status, asked on a follower: all members, and the peer cluster's summary
    let follower = (eu.leader().unwrap() + 1) % 3;
    let mut got = None;
    for _ in 0..80 {
        let cs = eu.nodes[follower].cluster_status().await;
        let ok = cs.nodes.len() == 3
            && cs.nodes.iter().all(|m| m.reachable && m.status.is_some())
            && cs.peers.len() == 1
            && cs.peers[0]
                .summary
                .as_ref()
                .is_some_and(|s| s.cluster_id == "us" && s.members_total == 3);
        if ok {
            got = Some(cs);
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let cs = got.unwrap_or_else(|| panic!("cluster status incomplete:\n{}", dump(&[&eu, &us])));
    assert_eq!(cs.cluster_id, "eu");
    assert_eq!(cs.peers[0].name, "us");
    assert!(
        serde_json::to_string(&cs)
            .unwrap()
            .contains("\"members_up\"")
    );
    // an isolated member is unreachable but keeps its last known status
    let other = (follower + 1) % 3;
    eu.router.isolate(other as u64 + 1);
    let cs = eu.nodes[follower].cluster_status().await;
    let m = cs
        .nodes
        .iter()
        .find(|m| m.raft_id == Some(other as u64 + 1))
        .unwrap();
    assert!(
        !m.reachable && m.error.is_some() && m.status.is_some(),
        "{m:?}"
    );
    eu.router.heal();
}
