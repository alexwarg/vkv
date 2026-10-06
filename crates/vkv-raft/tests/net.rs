//! A Raft cluster over the real transport (Noise over TCP on loopback).

use bytes::Bytes;
use std::collections::BTreeMap;
use std::sync::{Arc, Weak};
use std::time::Duration;
use vkv_core::{Config, Keyspace, SetOpts, SystemClock};
use vkv_net::{Endpoint, NetConfig, PeerConfig, PrivateKey};
use vkv_raft::net::{NetTransport, serve};
use vkv_raft::{Handler, Member, Op, RaftConfig, RaftNode, ReadConsistency};

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn three_members_over_noise() {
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
        let ep = Endpoint::new(
            name(i),
            keys[i as usize].clone(),
            None,
            peers,
            NetConfig::default(),
        );
        let listener = ep.listen("127.0.0.1:0".parse().unwrap()).await.unwrap();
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
