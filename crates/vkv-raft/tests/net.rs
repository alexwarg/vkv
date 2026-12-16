//! A Raft cluster over the real transport: Noise over TCP on loopback, or over memory.

#![expect(clippy::cast_possible_truncation, reason = "small test values")]
#![expect(
    clippy::large_futures,
    reason = "awaits node startup: a large future, once"
)]

use bytes::Bytes;
use std::collections::BTreeMap;
use std::sync::{Arc, Weak};
use std::time::Duration;
use vkv_core::{Config, Keyspace, SetOpts, SystemClock};
use vkv_net::{Endpoint, MemNetwork, NetConfig, Network, PeerConfig, PrivateKey};
use vkv_raft::net::{NetTransport, serve};
use vkv_raft::{Handler, Member, Op, RaftConfig, RaftNode, ReadConsistency, Rpc, Transport};

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn three_members_over_noise() {
    three_members(None, "127.0.0.1:0").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn three_members_over_memory() {
    three_members(Some(MemNetwork::new()), "eu:0").await;
}

/// Three members over TCP, or over `network`; each listens on `listen`.
async fn three_members(network: Option<Arc<dyn Network>>, listen: &str) {
    let n = 3u64;
    let keys: Vec<PrivateKey> = (0..n).map(|_| PrivateKey::generate()).collect();
    let name = |i: u64| format!("eu-{i}");
    let mut nodes = Vec::new();
    let mut members = BTreeMap::new();
    let mut tasks = Vec::new();
    let mut endpoints = Vec::new();
    for i in 0..n {
        let peers = (0..n)
            .filter(|j| *j != i)
            .map(|j| PeerConfig::new(name(j), keys[j as usize].public_key()))
            .collect();
        let (key, config) = (keys[i as usize].clone(), NetConfig::default());
        let ep = match &network {
            None => Endpoint::new(name(i), key, None, peers, config),
            Some(net) => Endpoint::with_network(name(i), key, None, peers, config, net.clone()),
        };
        let listener = ep.listen(listen).await.unwrap();
        members.insert(
            i + 1,
            Member {
                name: name(i),
                addr: listener.local_addr().to_string(),
            },
        );
        endpoints.push((ep, listener));
    }
    for (i, (ep, listener)) in endpoints.into_iter().enumerate() {
        let ks = Arc::new(Keyspace::new(
            Config {
                keep_deleted: false,
                ..Config::default()
            },
            Arc::new(SystemClock),
        ));
        let transport = NetTransport::new(ep, Duration::from_secs(1));
        let node = RaftNode::start(
            i as u64 + 1,
            ks,
            transport,
            RaftConfig {
                cluster: "eu".into(),
                ..RaftConfig::default()
            },
        )
        .await
        .unwrap();
        tasks.push(serve(listener, Arc::downgrade(&node) as Weak<dyn Handler>));
        nodes.push(node);
    }
    nodes[0].initialize(members).await.unwrap();
    for _ in 0..200 {
        if nodes.iter().any(|n| n.is_leader()) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    // write on a follower, read linearizably on another
    let follower = nodes.iter().find(|n| !n.is_leader()).unwrap();
    follower
        .write(vec![Op::Set {
            key: "k".into(),
            value: "v".into(),
            opts: SetOpts::new(),
        }])
        .await
        .unwrap();
    for node in &nodes {
        assert_eq!(
            node.get(b"k", ReadConsistency::Linearizable)
                .await
                .unwrap()
                .as_deref(),
            Some(&b"v"[..])
        );
    }
    let mut sub = nodes[2].subscribe();
    nodes[1]
        .publish(Bytes::from_static(b"hello"))
        .await
        .unwrap();
    let e = tokio::time::timeout(Duration::from_secs(5), sub.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(&e.payload[..], b"hello");

    // the leader goes away: the others elect a new one and keep working
    let leader = nodes.iter().position(|n| n.is_leader()).unwrap();
    let old = nodes.remove(leader);
    old.shutdown().await;
    tasks.remove(leader).abort();
    drop(old);
    let mut ok = false;
    for _ in 0..100 {
        if nodes[0]
            .write(vec![Op::Set {
                key: "after".into(),
                value: "x".into(),
                opts: SetOpts::new(),
            }])
            .await
            .is_ok()
        {
            ok = true;
            break;
        }
    }
    assert!(ok, "majority keeps writing");
    assert_eq!(
        nodes[1]
            .get(b"after", ReadConsistency::Linearizable)
            .await
            .unwrap()
            .as_deref(),
        Some(&b"x"[..])
    );
}

/// A peer the endpoint lets in (e.g. a multi-master peer on a shared endpoint) but that is not a
/// Raft member gets its connection closed before it can send requests.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn non_members_are_rejected() {
    let member_key = PrivateKey::generate();
    let outsider_key = PrivateKey::generate();
    let ep = Endpoint::new(
        "eu-0",
        member_key.clone(),
        None,
        vec![PeerConfig::new("us-0", outsider_key.public_key())],
        NetConfig::default(),
    );
    let listener = ep.listen("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().to_string();
    let ks = Arc::new(Keyspace::new(Config::default(), Arc::new(SystemClock)));
    let node = RaftNode::start(
        1,
        ks,
        NetTransport::new(ep, Duration::from_secs(1)),
        RaftConfig {
            cluster: "eu".into(),
            ..RaftConfig::default()
        },
    )
    .await
    .unwrap();
    let _task = serve(listener, Arc::downgrade(&node) as Weak<dyn Handler>);
    let member = Member {
        name: "eu-0".into(),
        addr: addr.clone(),
    };
    node.initialize(BTreeMap::from([(1, member.clone())]))
        .await
        .unwrap();

    let outsider = Endpoint::new(
        "us-0",
        outsider_key,
        None,
        vec![PeerConfig::new("eu-0", member_key.public_key())],
        NetConfig::default(),
    );
    let transport = NetTransport::new(outsider, Duration::from_millis(500));
    let res = transport.call(1, &member, Rpc::Status).await;
    assert!(res.is_err(), "a non-member got an answer: {res:?}");

    // once allowed, the same peer gets answers
    node.allow_peers(["us-0".to_string()]);
    let res = transport.call(1, &member, Rpc::Status).await;
    assert!(res.is_ok(), "an allowed peer got no answer: {res:?}");
}

/// A member whose host does not answer (a connect that hangs until it times out) does not hold
/// up calls to the other members: their heartbeats and appends go on, and the cluster keeps its
/// leader.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_member_that_does_not_answer_does_not_hold_up_the_others() {
    let healthy_key = PrivateKey::generate();
    let caller_key = PrivateKey::generate();
    let silent_key = PrivateKey::generate();

    // the healthy member: a one-member cluster that answers
    let ep = Endpoint::new(
        "eu-0",
        healthy_key.clone(),
        None,
        vec![PeerConfig::new("eu-1", caller_key.public_key())],
        NetConfig::default(),
    );
    let listener = ep.listen("127.0.0.1:0").await.unwrap();
    let healthy = Member {
        name: "eu-0".into(),
        addr: listener.local_addr().to_string(),
    };
    let ks = Arc::new(Keyspace::new(Config::default(), Arc::new(SystemClock)));
    let node = RaftNode::start(
        1,
        ks,
        NetTransport::new(ep, Duration::from_secs(1)),
        RaftConfig {
            cluster: "eu".into(),
            ..RaftConfig::default()
        },
    )
    .await
    .unwrap();
    let _task = serve(listener, Arc::downgrade(&node) as Weak<dyn Handler>);
    node.initialize(BTreeMap::from([(1, healthy.clone())]))
        .await
        .unwrap();
    node.allow_peers(["eu-1".to_string()]);

    // the silent member: TCP connects, the handshake never gets an answer
    let silent_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let silent = Member {
        name: "eu-2".into(),
        addr: silent_listener.local_addr().unwrap().to_string(),
    };
    let _silent_task = tokio::spawn(async move {
        let mut held = Vec::new();
        while let Ok((stream, _)) = silent_listener.accept().await {
            held.push(stream);
        }
    });

    let caller = Endpoint::new(
        "eu-1",
        caller_key,
        None,
        vec![
            PeerConfig::new("eu-0", healthy_key.public_key()),
            PeerConfig::new("eu-2", silent_key.public_key()),
        ],
        NetConfig::default(),
    );
    // with the bug, the healthy call waits out most of this
    let timeout = Duration::from_secs(1);
    let transport = NetTransport::new(caller, timeout);
    // connected once, as a member is after the first heartbeat
    transport.call(1, &healthy, Rpc::Status).await.unwrap();

    let stuck = {
        let transport = transport.clone();
        tokio::spawn(async move { transport.call(3, &silent, Rpc::Status).await })
    };
    // the call to the silent member is connecting now
    tokio::time::sleep(Duration::from_millis(200)).await;
    let started = std::time::Instant::now();
    transport.call(1, &healthy, Rpc::Status).await.unwrap();
    let took = started.elapsed();
    assert!(
        took < Duration::from_millis(500),
        "a call to a healthy member waited {took:?} for a connect to a silent one"
    );
    assert!(stuck.await.unwrap().is_err(), "the silent member answered");
}
