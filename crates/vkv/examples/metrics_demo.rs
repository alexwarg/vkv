//! Two Raft clusters of three members, with multi-master between them, the HTTP endpoints on
//! fixed ports and a steady load, for the Grafana dashboard in `examples/grafana`:
//!
//! ```sh
//! cargo run -p vkv --features http --example metrics_demo
//! ```
//!
//! Runs until stopped (Ctrl-C). Each member serves `/metrics` (and `/health`, `/status`):
//!
//! - cluster `eu`: `127.0.0.1:7481`, `:7482`, `:7483`
//! - cluster `us`: `127.0.0.1:7484`, `:7485`, `:7486`
//!
//! Raft and multi-master talk over Noise-encrypted TCP on loopback, one endpoint per member
//! (shared by Raft and multi-master), so the transport metrics count too. Snapshots and the Raft
//! WAL go to a temporary directory, removed at start.
//!
//! The load, in both clusters at once, through any member (a follower forwards to its leader):
//! writes with a TTL (expiry), reads of present and missing keys (hit ratio), deletes (deletion
//! markers) and increments of shared counters (concurrent in both clusters: merged as CRDTs).

#![expect(
    clippy::cast_possible_truncation,
    clippy::cast_possible_wrap,
    reason = "small example values"
)]

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use vkv::mm::{MmConfig, PeerAddr};
use vkv::net::{Endpoint, NetConfig, PeerConfig, PrivateKey};
use vkv::raft::{RaftConfig, WalSync};
use vkv::{
    HttpConfig, Member, MmSetup, Node, PersistConfig, RaftSetup, RaftTransport, SaveRule, SetOpts,
};

const CLUSTERS: [&str; 2] = ["eu", "us"];
const MEMBERS: u64 = 3;
const HTTP_BASE: u16 = 7481;

fn free_addr() -> SocketAddr {
    let l = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
    l.local_addr().expect("addr")
}

fn name(cluster: &str, id: u64) -> String {
    format!("{cluster}-{id}")
}

/// Keys and addresses of every member of both clusters.
struct World {
    keys: BTreeMap<String, PrivateKey>,
    raft: BTreeMap<String, SocketAddr>,
    mm: BTreeMap<String, SocketAddr>,
    dir: std::path::PathBuf,
}

impl World {
    async fn start_member(&self, c: usize, id: u64) -> Arc<Node> {
        let (cluster, other) = (CLUSTERS[c], CLUSTERS[1 - c]);
        let me = name(cluster, id);
        // one endpoint for Raft (own cluster) and multi-master (the other cluster's members)
        let allow = CLUSTERS
            .iter()
            .flat_map(|cl| (1..=MEMBERS).map(move |j| name(cl, j)))
            .filter(|n| *n != me)
            .map(|n| PeerConfig::new(n.clone(), self.keys[&n].public_key()))
            .collect();
        let endpoint = Endpoint::new(
            me.clone(),
            self.keys[&me].clone(),
            None,
            allow,
            NetConfig::default(),
        );
        let members = (1..=MEMBERS)
            .map(|j| {
                let n = name(cluster, j);
                let addr = self.raft[&n].to_string();
                (j, Member { name: n, addr })
            })
            .collect();
        let peer = PeerAddr {
            name: other.to_string(),
            members: (1..=MEMBERS)
                .map(|j| (name(other, j), self.mm[&name(other, j)].to_string()))
                .collect(),
        };
        let http = HTTP_BASE + (c as u16) * MEMBERS as u16 + (id as u16 - 1);
        Node::builder()
            .node_id(me.clone())
            .cluster_id(cluster)
            .persist(PersistConfig {
                save: vec![SaveRule::new(Duration::from_secs(30), 1)],
                ..PersistConfig::new(self.dir.join(&me))
            })
            .raft(RaftSetup {
                id,
                config: RaftConfig {
                    wal_sync: WalSync::Interval(Duration::from_millis(200)),
                    ..RaftConfig::default()
                },
                members,
                initialize: id == 1,
                transport: RaftTransport::Net {
                    transport: endpoint.clone(),
                    listen: self.raft[&me].to_string(),
                },
            })
            .mm(MmSetup {
                config: MmConfig::default(),
                transport: endpoint,
                listen: self.mm[&me].to_string(),
                peers: vec![peer],
            })
            .http(HttpConfig {
                bind: SocketAddr::from(([127, 0, 0, 1], http)),
                bearer_token: None,
            })
            .start()
            .await
            .unwrap_or_else(|e| panic!("{me}: {e} (is port {http} free?)"))
    }
}

/// xorshift: enough for picking keys, without a dependency.
struct Rng(u64);

impl Rng {
    fn below(&mut self, n: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % n
    }
}

/// A light mix of operations on the members of one cluster: a random pause of 20-120 ms
/// before each, about 15 per second (a debug build spends most of a Raft write in openraft's
/// checks).
async fn load(nodes: Vec<Arc<Node>>, seed: u64, failed: Arc<AtomicU64>) {
    let mut rng = Rng(seed);
    loop {
        tokio::time::sleep(Duration::from_millis(20 + rng.below(100))).await;
        let node = &nodes[rng.below(nodes.len() as u64) as usize];
        let key = format!("session:{}", rng.below(1_000));
        let r = match rng.below(10) {
            // writes with a TTL of 20-120 s
            0..=2 => {
                let ttl = 20 + rng.below(100) as i64;
                node.set(
                    &key,
                    vec![b'x'; 64 + rng.below(512) as usize],
                    SetOpts::new().ex(ttl),
                )
                .await
                .map(drop)
            }
            // reads: about half the keys exist
            3..=6 => node.get(&key).await.map(drop),
            7 => node.del(&[&key]).await.map(drop),
            // counters shared by both clusters
            _ => node
                .incr_by(format!("counter:{}", rng.below(20)), 1)
                .await
                .map(drop),
        };
        // a leader change fails a few calls (NoQuorum / Timeout) until the new leader is up
        if r.is_err() {
            failed.fetch_add(1, Ordering::Relaxed);
        }
    }
}

#[tokio::main(flavor = "multi_thread", worker_threads = 4)]
async fn main() {
    let dir = std::env::temp_dir().join("vkv-metrics-demo");
    let _ = std::fs::remove_dir_all(&dir);
    let mut world = World {
        keys: BTreeMap::new(),
        raft: BTreeMap::new(),
        mm: BTreeMap::new(),
        dir,
    };
    for c in CLUSTERS {
        for id in 1..=MEMBERS {
            let n = name(c, id);
            world.keys.insert(n.clone(), PrivateKey::generate());
            world.raft.insert(n.clone(), free_addr());
            world.mm.insert(n, free_addr());
        }
    }
    let mut clusters = Vec::new();
    for c in 0..CLUSTERS.len() {
        let mut nodes = Vec::new();
        for id in 1..=MEMBERS {
            nodes.push(world.start_member(c, id).await);
        }
        clusters.push(nodes);
    }
    for (c, nodes) in clusters.iter().enumerate() {
        for n in nodes {
            println!(
                "{} ({}): http://{}/metrics",
                n.node_id(),
                CLUSTERS[c],
                n.http_addr().expect("http")
            );
        }
    }
    println!("data in {}", world.dir.display());

    let failed = Arc::new(AtomicU64::new(0));
    for (c, nodes) in clusters.iter().enumerate() {
        tokio::spawn(load(
            nodes.clone(),
            0x9e37_79b9_7f4a_7c15 + c as u64,
            failed.clone(),
        ));
    }
    println!("load running; Ctrl-C to stop");
    let mut tick = tokio::time::interval(Duration::from_secs(10));
    loop {
        tick.tick().await;
        let leaders: Vec<String> = clusters
            .iter()
            .flat_map(|ns| {
                ns.iter()
                    .filter(|n| n.is_leader())
                    .map(|n| n.node_id().to_string())
            })
            .collect();
        let keys: Vec<usize> = clusters
            .iter()
            .map(|ns| ns[0].keyspace().dbsize())
            .collect();
        println!(
            "leaders {leaders:?}, keys {keys:?}, failed calls {}",
            failed.load(Ordering::Relaxed)
        );
    }
}
