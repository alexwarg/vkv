//! Snapshots on disk through the node: standalone restarts, crashes falling back
//! to the last save, save rules, Raft mode with node-local data, and multi-master resuming the
//! peer's log after a restart.

#![expect(
    clippy::large_futures,
    reason = "awaits node startup: a large future, once"
)]

use std::path::{Path, PathBuf};
use std::sync::Arc;
#[cfg(feature = "raft")]
use std::sync::Weak;
use std::time::Duration;
#[cfg(feature = "raft")]
use vkv::raft::{Handler, RaftConfig, Router};
#[cfg(feature = "raft")]
use vkv::{Member, RaftSetup, RaftTransport};
use vkv::{Node, PersistConfig, SaveRule, Scope, SetOpts};

fn tmp(name: &str) -> PathBuf {
    let d = std::env::temp_dir().join(format!("vkv-node-{name}-{}", std::process::id()));
    std::fs::remove_dir_all(&d).ok();
    d
}

fn persist(dir: &Path) -> PersistConfig {
    PersistConfig {
        save: vec![],
        ..PersistConfig::new(dir)
    }
}

async fn eventually(what: &str, mut f: impl FnMut() -> bool) {
    for _ in 0..400 {
        if f() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("timed out waiting for {what}");
}

async fn standalone(dir: &Path) -> Arc<Node> {
    let n = Node::builder().persist(persist(dir)).start().await.unwrap();
    n.namespace("html:", Scope::Node);
    n
}

#[tokio::test]
async fn standalone_restart_keeps_data_ttls_counters_and_node_data() {
    let dir = tmp("standalone");
    let n = standalone(&dir).await;
    n.set("session:1", "a", SetOpts::new()).await.unwrap();
    n.set("ttl", "b", SetOpts::new().ex(3600)).await.unwrap();
    n.incr_by("ratelimit", 7).await.unwrap();
    n.set("html:index", "<p>", SetOpts::new()).await.unwrap();
    n.set("gone", "x", SetOpts::new()).await.unwrap();
    n.del(&["gone"]).await.unwrap();
    let hlc_before = n.keyspace().hlc();
    n.shutdown(); // saves
    drop(n);

    let n = standalone(&dir).await;
    assert_eq!(
        n.get(b"session:1").await.unwrap().as_deref(),
        Some(&b"a"[..])
    );
    assert_eq!(
        n.get(b"html:index").await.unwrap().as_deref(),
        Some(&b"<p>"[..])
    );
    assert_eq!(n.get(b"gone").await.unwrap(), None);
    assert_eq!(n.incr_by("ratelimit", 1).await.unwrap(), 8);
    let ttl = n.keyspace().pttl(b"ttl");
    assert!(ttl > 3_500_000, "TTL kept as an absolute expiry: {ttl}");
    assert!(
        n.keyspace().hlc() >= hlc_before,
        "the clock never goes back"
    );
    n.shutdown();
    std::fs::remove_dir_all(&dir).ok();
}

#[tokio::test]
async fn crash_falls_back_to_the_last_save() {
    let dir = tmp("crash");
    let n = standalone(&dir).await;
    n.set("saved", "1", SetOpts::new()).await.unwrap();
    n.save().await.unwrap();
    n.set("unsaved", "2", SetOpts::new()).await.unwrap();
    drop(n); // a crash: no shutdown, no save

    let n = standalone(&dir).await;
    assert!(n.get(b"saved").await.unwrap().is_some());
    assert_eq!(
        n.get(b"unsaved").await.unwrap(),
        None,
        "like Valkey without AOF"
    );
    // a corrupt newest file falls back to the one before
    n.set("second", "3", SetOpts::new()).await.unwrap();
    let newest = n.save().await.unwrap();
    n.shutdown();
    drop(n);
    let mut data = std::fs::read(&newest).unwrap();
    let last = data.len() - 1;
    data[last] ^= 1;
    std::fs::write(&newest, data).unwrap();
    let n = standalone(&dir).await;
    assert!(n.get(b"saved").await.unwrap().is_some());
    assert!(
        n.get(b"second").await.unwrap().is_some(),
        "the shutdown save before it is the fallback"
    );
    drop(n);
    std::fs::remove_dir_all(&dir).ok();
}

#[tokio::test]
async fn save_rules_trigger_saves() {
    let dir = tmp("rules");
    let n = Node::builder()
        .persist(PersistConfig {
            save: vec![SaveRule::new(Duration::from_millis(100), 3)],
            ..PersistConfig::new(&dir)
        })
        .start()
        .await
        .unwrap();
    n.set("a", "1", SetOpts::new()).await.unwrap();
    tokio::time::sleep(Duration::from_millis(1200)).await;
    assert_eq!(
        n.last_save().unwrap().0,
        None,
        "one change is below the rule"
    );
    for k in ["b", "c", "d"] {
        n.set(k, "1", SetOpts::new()).await.unwrap();
    }
    eventually("a rule-triggered save", || {
        n.last_save().unwrap().0.is_some()
    })
    .await;
    drop(n);
    std::fs::remove_dir_all(&dir).ok();
}

#[cfg(feature = "raft")]
async fn raft_node(router: &Arc<Router>, dir: &Path, initialize: bool) -> Arc<Node> {
    let member = Member {
        name: "n1".into(),
        addr: "mem://1".into(),
    };
    let n = Node::builder()
        .node_id("n1")
        .cluster_id("c")
        .persist(persist(dir))
        .raft(
            RaftSetup::new(
                1,
                [(1, member)].into(),
                RaftTransport::custom(router.transport(1)),
            )
            .config(RaftConfig {
                snapshot_logs: 20,
                keep_logs: 5,
                ..RaftConfig::default()
            })
            .initialize(initialize),
        )
        .start()
        .await
        .unwrap();
    router.register(1, Arc::downgrade(&n.raft().unwrap()) as Weak<dyn Handler>);
    n.namespace("html:", Scope::Node);
    n
}

#[cfg(feature = "raft")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn raft_node_restart_restores_cluster_and_node_data() {
    let dir = tmp("raft");
    let router = Router::new();
    let n = raft_node(&router, &dir, true).await;
    eventually("leader", || n.is_leader()).await;
    for i in 0..50 {
        n.set(format!("k{i}"), "v", SetOpts::new()).await.unwrap();
    }
    n.set("html:x", "local", SetOpts::new()).await.unwrap();
    n.shutdown();
    router.unregister(1);
    tokio::time::sleep(Duration::from_millis(200)).await;
    drop(n);
    assert!(
        std::fs::read_dir(dir.join("raft")).unwrap().any(|e| e
            .unwrap()
            .file_name()
            .to_string_lossy()
            .ends_with(".wal")),
        "a WAL segment was written"
    );

    let n = raft_node(&router, &dir, false).await;
    eventually("leader after restart", || n.is_leader()).await;
    n.read_barrier().await.unwrap();
    for i in 0..50 {
        assert!(
            n.get(format!("k{i}").as_bytes()).await.unwrap().is_some(),
            "k{i}"
        );
    }
    assert_eq!(
        n.get(b"html:x").await.unwrap().as_deref(),
        Some(&b"local"[..])
    );
    n.shutdown();
    std::fs::remove_dir_all(&dir).ok();
}

/// Multi-master resuming after a restart, over the Noise transport.
#[cfg(feature = "noise")]
mod mm {
    use super::*;
    use std::net::SocketAddr;
    use vkv::MmSetup;
    use vkv::mm::{MmConfig, PeerAddr};
    use vkv::net::{Endpoint, NetConfig, PeerConfig, PrivateKey};

    fn free_addr() -> SocketAddr {
        std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
    }

    struct Pair {
        keys: Vec<PrivateKey>,
        addrs: Vec<SocketAddr>,
    }

    impl Pair {
        async fn start(&self, i: usize, dir: &Path) -> Arc<Node> {
            let j = 1 - i;
            let endpoint = Endpoint::new(
                format!("r{i}"),
                self.keys[i].clone(),
                None,
                vec![PeerConfig::new(format!("r{j}"), self.keys[j].public_key())],
                NetConfig::default(),
            );
            Node::builder()
                .node_id(format!("r{i}"))
                .keep_deleted(true)
                .persist(persist(&dir.join(format!("r{i}"))))
                .mm(MmSetup::new(
                    endpoint,
                    self.addrs[i],
                    vec![PeerAddr::single(format!("r{j}"), self.addrs[j])],
                )
                .config(MmConfig {
                    heartbeat: Duration::from_millis(50),
                    ..MmConfig::default()
                }))
                .start()
                .await
                .unwrap()
        }
    }

    fn snapshots_sent(n: &Node) -> u64 {
        n.status().mm.unwrap().peers[0].snapshots_sent
    }

    /// Sorted: each keyspace has its own hash order.
    fn data(n: &Node) -> Vec<(vkv::Key, vkv::Val)> {
        let mut d = n.keyspace().scan_prefix(b"");
        d.sort();
        d
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn mm_restart_resumes_the_peers_log() {
        let dir = tmp("mm");
        let pair = Pair {
            keys: (0..2).map(|_| PrivateKey::generate()).collect(),
            addrs: (0..2).map(|_| free_addr()).collect(),
        };
        let a = pair.start(0, &dir).await;
        let b = pair.start(1, &dir).await;
        for i in 0..20 {
            a.set(format!("a{i}"), "x", SetOpts::new()).await.unwrap();
        }
        eventually("b has a's writes", || data(&b).len() == 20).await;
        b.shutdown(); // saves, including where b is in a's log
        drop(b);
        let sent_before = snapshots_sent(&a);
        // a keeps writing while b is down
        for i in 20..40 {
            a.set(format!("a{i}"), "x", SetOpts::new()).await.unwrap();
        }
        a.incr_by("ctr", 3).await.unwrap();

        let b = pair.start(1, &dir).await;
        assert!(data(&b).len() >= 20, "b starts from its snapshot");
        b.set("b-after", "y", SetOpts::new()).await.unwrap();
        eventually("convergence", || {
            data(&a) == data(&b) && data(&a).len() == 42
        })
        .await;
        assert_eq!(
            snapshots_sent(&a),
            sent_before,
            "a had to send b a snapshot instead of resuming its log"
        );
        a.shutdown();
        b.shutdown();
        std::fs::remove_dir_all(&dir).ok();
    }
}
