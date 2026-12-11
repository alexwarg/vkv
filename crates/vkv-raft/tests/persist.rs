//! Raft with a WAL and VKVRDB snapshots on disk: restarts lose nothing that
//! was committed, a torn WAL tail is cut off, and a member whose newest snapshot is corrupt
//! rejoins from the leader.

#![expect(
    clippy::large_futures,
    reason = "awaits node startup: a large future, once"
)]

use bytes::Bytes;
use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::sync::{Arc, Weak};
use std::time::Duration;
use vkv_core::{Config, Keyspace, SetOpts, SystemClock};
use vkv_raft::{Handler, Member, Op, RaftConfig, RaftNode, ReadConsistency, Router};

fn member(id: u64) -> Member {
    Member {
        name: format!("n{id}"),
        addr: format!("mem://{id}"),
    }
}

/// The WAL segment files in `dir`, oldest first.
fn wal_segments(dir: &std::path::Path) -> Vec<PathBuf> {
    let mut v: Vec<PathBuf> = std::fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap().path())
        .filter(|p| {
            let name = p.file_name().unwrap().to_string_lossy();
            name.starts_with("raft-") && name.ends_with(".wal")
        })
        .collect();
    v.sort();
    v
}

fn tmp(name: &str) -> PathBuf {
    let d = std::env::temp_dir().join(format!("vkv-raft-{name}-{}", std::process::id()));
    std::fs::remove_dir_all(&d).ok();
    d
}

fn config(dir: &std::path::Path, id: u64) -> RaftConfig {
    RaftConfig {
        cluster: "p".into(),
        timeout: Duration::from_secs(2),
        snapshot_logs: 40,
        keep_logs: 10,
        dir: Some(dir.join(format!("n{id}"))),
        // small segments: they roll over and purges delete them
        wal_segment_bytes: 4 * 1024,
        ..RaftConfig::default()
    }
}

async fn start(router: &Arc<Router>, dir: &std::path::Path, id: u64) -> Arc<RaftNode> {
    let ks = Arc::new(Keyspace::new(
        Config {
            keep_deleted: false,
            ..Config::default()
        },
        Arc::new(SystemClock),
    ));
    let n = RaftNode::start(id, ks, router.transport(id), config(dir, id))
        .await
        .unwrap();
    router.register(id, Arc::downgrade(&n) as Weak<dyn Handler>);
    n
}

async fn wait_leader(nodes: &[Arc<RaftNode>]) -> usize {
    for _ in 0..500 {
        let leaders: BTreeSet<_> = nodes.iter().filter_map(|n| n.leader()).collect();
        if leaders.len() == 1
            && let Some(i) = nodes
                .iter()
                .position(|n| Some(n.id()) == leaders.first().copied() && n.is_leader())
        {
            return i;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("no leader");
}

fn set(k: String, v: &str) -> Op {
    Op::Set {
        key: Bytes::from(k).into(),
        value: Bytes::from(v.to_string()).into(),
        opts: SetOpts::new(),
    }
}

async fn write(nodes: &[Arc<RaftNode>], i: usize, ops: Vec<Op>) {
    for attempt in 0..200 {
        if nodes[(i + attempt) % nodes.len()]
            .write(ops.clone())
            .await
            .is_ok()
        {
            return;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("write never succeeded");
}

async fn shutdown(router: &Arc<Router>, nodes: Vec<Arc<RaftNode>>) {
    for n in nodes {
        router.unregister(n.id());
        n.shutdown().await;
    }
}

fn state(n: &RaftNode) -> BTreeMap<Bytes, Bytes> {
    n.keyspace()
        .scan_prefix(b"")
        .into_iter()
        .map(|(k, v)| (Bytes::from(k), Bytes::from(v)))
        .collect()
}

async fn wait_state(n: &RaftNode, want: &BTreeMap<Bytes, Bytes>) {
    for _ in 0..500 {
        if &state(n) == want {
            return;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let got = state(n);
    panic!(
        "member {} has {} keys, want {}",
        n.id(),
        got.len(),
        want.len()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn whole_cluster_restart_loses_nothing_committed() {
    let dir = tmp("restart");
    let router = Router::new();
    let mut nodes = Vec::new();
    for id in 1..=3 {
        nodes.push(start(&router, &dir, id).await);
    }
    nodes[0]
        .initialize((1..=3).map(|i| (i, member(i))).collect())
        .await
        .unwrap();
    wait_leader(&nodes).await;
    for i in 0..200 {
        write(&nodes, i, vec![set(format!("k{i}"), "v")]).await;
    }
    for i in 0..50 {
        write(
            &nodes,
            i,
            vec![Op::IncrBy {
                key: "ctr".into(),
                delta: 2,
                scope: vkv_core::Scope::Cluster,
            }],
        )
        .await;
    }
    write(
        &nodes,
        0,
        vec![Op::Del {
            keys: vec!["k7".into()],
        }],
    )
    .await;
    let leader = wait_leader(&nodes).await;
    nodes[leader].publish("ev-before".into()).await.unwrap();
    nodes[leader].read_barrier().await.unwrap();
    let want = state(&nodes[leader]);
    assert_eq!(want.len(), 200, "199 keys and the counter");
    for n in &nodes {
        wait_state(n, &want).await;
    }
    shutdown(&router, nodes).await;

    // snapshots were written and the log was purged
    let n1 = dir.join("n1");
    let snaps = std::fs::read_dir(&n1)
        .unwrap()
        .filter(|e| {
            e.as_ref()
                .unwrap()
                .file_name()
                .to_string_lossy()
                .ends_with(".vkvrdb")
        })
        .count();
    assert!((1..=2).contains(&snaps), "{snaps} snapshot files");
    let segments = wal_segments(&n1);
    let wal: u64 = segments
        .iter()
        .map(|p| std::fs::metadata(p).unwrap().len())
        .sum();
    assert!(wal < 64 * 1024, "the WAL was not compacted: {wal} bytes");
    let first = segments[0]
        .file_name()
        .unwrap()
        .to_string_lossy()
        .into_owned();
    assert_ne!(
        first, "raft-00000000000000000000.wal",
        "purges deleted the first segments"
    );

    // all members restart from their files: no initialize, no data from anywhere else
    let mut nodes = Vec::new();
    for id in 1..=3 {
        nodes.push(start(&router, &dir, id).await);
    }
    let leader = wait_leader(&nodes).await;
    nodes[leader].read_barrier().await.unwrap();
    for n in &nodes {
        wait_state(n, &want).await;
    }
    assert_eq!(
        nodes[leader]
            .get(b"ctr", ReadConsistency::Linearizable)
            .await
            .unwrap()
            .as_deref(),
        Some(&b"100"[..])
    );
    assert!(
        nodes[leader]
            .events_after(0)
            .iter()
            .any(|e| &e.payload[..] == b"ev-before"),
        "the event ring survives"
    );
    // and the cluster keeps working
    write(&nodes, 1, vec![set("after".into(), "x")]).await;
    shutdown(&router, nodes).await;
    std::fs::remove_dir_all(&dir).ok();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn torn_wal_tail_is_cut_off() {
    let dir = tmp("torn");
    let router = Router::new();
    let n = start(&router, &dir, 1).await;
    n.initialize([(1, member(1))].into()).await.unwrap();
    let nodes = vec![n];
    wait_leader(&nodes).await;
    for i in 0..30 {
        write(&nodes, 0, vec![set(format!("k{i}"), "v")]).await;
    }
    let want = state(&nodes[0]);
    shutdown(&router, nodes).await;
    // a crash in the middle of an append: half a record at the end
    let wal = wal_segments(&dir.join("n1")).pop().unwrap();
    let mut data = std::fs::read(&wal).unwrap();
    data.extend_from_slice(&[200, 0, 0, 0, 1, 2, 3, 4, 5, 6, 7, 8, 1, 9, 9]);
    std::fs::write(&wal, data).unwrap();

    let nodes = vec![start(&router, &dir, 1).await];
    wait_leader(&nodes).await;
    nodes[0].read_barrier().await.unwrap();
    wait_state(&nodes[0], &want).await;
    write(&nodes, 0, vec![set("after".into(), "x")]).await;
    shutdown(&router, nodes).await;
    std::fs::remove_dir_all(&dir).ok();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn corrupt_snapshot_member_rejoins_from_the_leader() {
    let dir = tmp("corrupt");
    let router = Router::new();
    let mut nodes = Vec::new();
    for id in 1..=3 {
        nodes.push(start(&router, &dir, id).await);
    }
    nodes[0]
        .initialize((1..=3).map(|i| (i, member(i))).collect())
        .await
        .unwrap();
    wait_leader(&nodes).await;
    for i in 0..150 {
        write(&nodes, i, vec![set(format!("k{i}"), "v")]).await;
    }
    let leader = wait_leader(&nodes).await;
    nodes[leader].read_barrier().await.unwrap();
    let want = state(&nodes[leader]);
    for n in &nodes {
        wait_state(n, &want).await;
    }
    // stop a follower and corrupt its newest snapshot
    let f = (leader + 1) % 3;
    let fid = nodes[f].id();
    let follower = nodes.remove(f);
    shutdown(&router, vec![follower]).await;
    let fdir = dir.join(format!("n{fid}"));
    let newest = vkv_persist::SnapshotDir::new(&fdir, "raft", 2)
        .unwrap()
        .files()
        .unwrap()[0]
        .1
        .clone();
    let mut data = std::fs::read(&newest).unwrap();
    let mid = data.len() / 2;
    data[mid] ^= 0xff;
    std::fs::write(&newest, data).unwrap();
    // the cluster moves on meanwhile
    for i in 150..200 {
        write(&nodes, i, vec![set(format!("k{i}"), "v")]).await;
    }
    let leader = wait_leader(&nodes).await;
    nodes[leader].read_barrier().await.unwrap();
    let want = state(&nodes[leader]);

    let back = start(&router, &dir, fid).await;
    wait_state(&back, &want).await;
    nodes.push(back);
    shutdown(&router, nodes).await;
    std::fs::remove_dir_all(&dir).ok();
}

/// With `WalSync::Interval`, appends are acknowledged before the fsync. A restart after a
/// process exit (not a power loss) still has everything, and the cluster works on.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn interval_sync_keeps_data_across_restarts() {
    let dir = tmp("interval");
    let start = |router: Arc<Router>| {
        let dir = dir.clone();
        async move {
            let ks = Arc::new(Keyspace::new(Config::default(), Arc::new(SystemClock)));
            let config = RaftConfig {
                wal_sync: vkv_raft::WalSync::Interval(Duration::from_millis(50)),
                ..config(&dir, 1)
            };
            let n = RaftNode::start(1, ks, router.transport(1), config)
                .await
                .unwrap();
            router.register(1, Arc::downgrade(&n) as Weak<dyn Handler>);
            n
        }
    };
    let router = Router::new();
    let n = start(router.clone()).await;
    n.initialize([(1, member(1))].into()).await.unwrap();
    let nodes = vec![n];
    wait_leader(&nodes).await;
    for i in 0..100 {
        write(&nodes, 0, vec![set(format!("k{i}"), "v")]).await;
    }
    let want = state(&nodes[0]);
    tokio::time::sleep(Duration::from_millis(150)).await; // a background sync ran
    shutdown(&router, nodes).await;

    let nodes = vec![start(router.clone()).await];
    wait_leader(&nodes).await;
    nodes[0].read_barrier().await.unwrap();
    wait_state(&nodes[0], &want).await;
    write(&nodes, 0, vec![set("after".into(), "x")]).await;
    shutdown(&router, nodes).await;
    std::fs::remove_dir_all(&dir).ok();
}
