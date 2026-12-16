//! Endpoints over [`MemNetwork`]: the same handshake and sessions as over TCP, in memory.
#![cfg(feature = "noise")]

use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;
use vkv_net::{
    Endpoint, HandshakeFailure, MemNetwork, NetConfig, NetError, PeerConfig, PrivateKey, Session,
};

fn endpoint(
    net: &Arc<MemNetwork>,
    name: &str,
    key: &PrivateKey,
    config: NetConfig,
) -> Arc<Endpoint> {
    Endpoint::with_network(name, key.clone(), None, vec![], config, net.clone())
}

/// Endpoints `a` and `b` that know each other.
fn pair(net: &Arc<MemNetwork>, config: &NetConfig) -> (Arc<Endpoint>, Arc<Endpoint>) {
    let (ka, kb) = (PrivateKey::generate(), PrivateKey::generate());
    let a = endpoint(net, "a", &ka, config.clone());
    let b = endpoint(net, "b", &kb, config.clone());
    a.add_peer(PeerConfig::new("b", kb.public_key()));
    b.add_peer(PeerConfig::new("a", ka.public_key()));
    (a, b)
}

fn msg(i: usize, len: usize) -> Vec<u8> {
    (0..len)
        .map(|j| u8::try_from((i * 31 + j * 7) % 251).expect("below 251"))
        .collect()
}

async fn exchange(client: &mut Session, server: &mut Session) {
    for (i, len) in [0, 1, 100, 200_000, 7].into_iter().enumerate() {
        client.send(1, &msg(i, len)).await.unwrap();
        let (ch, body) = server.recv().await.unwrap();
        assert_eq!((ch, &body[..]), (1, &msg(i, len)[..]));
        server.send(2, &msg(i + 100, len)).await.unwrap();
        let (ch, body) = client.recv().await.unwrap();
        assert_eq!((ch, &body[..]), (2, &msg(i + 100, len)[..]));
    }
}

#[tokio::test]
async fn sessions_over_memory() {
    let net = MemNetwork::new();
    let config = NetConfig {
        rekey_after_messages: 3,
        ..Default::default()
    };
    let (a, b) = pair(&net, &config);
    let mut l = b.listen("b:0").await.unwrap();
    let mut client = a.connect(l.local_addr(), "b").await.unwrap();
    let mut server = l.accept().await.unwrap();
    assert_eq!(client.peer.name, "b");
    assert_eq!(client.peer.addr, l.local_addr());
    assert_eq!(server.peer.name, "a");
    assert!(server.peer.addr.starts_with("mem-client:"));

    exchange(&mut client, &mut server).await;
    assert!(a.stats().rekeys.load(Ordering::Relaxed) > 0);
    assert!(b.stats().rekeys.load(Ordering::Relaxed) > 0);
}

#[tokio::test]
async fn unknown_key_is_rejected_in_memory() {
    let net = MemNetwork::new();
    let (_, b) = pair(&net, &NetConfig::default());
    let mallory = endpoint(&net, "a", &PrivateKey::generate(), NetConfig::default());
    mallory.add_peer(PeerConfig::new("b", b.public_key()));
    let mut l = b.listen("b:0").await.unwrap();
    let err = mallory.connect(l.local_addr(), "b").await.err().unwrap();
    assert!(
        matches!(err, NetError::Handshake(HandshakeFailure::UnknownKey)),
        "{err}"
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(100), l.accept())
            .await
            .is_err()
    );
}

#[tokio::test]
async fn dropping_the_listener_unbinds_the_address() {
    let net = MemNetwork::new();
    let (a, b) = pair(&net, &NetConfig::default());
    let l = b.listen("b:0").await.unwrap();
    let addr = l.local_addr().to_string();
    drop(l);
    // the listener's task stops on its next poll
    tokio::time::sleep(Duration::from_millis(10)).await;
    let err = a.connect(&addr, "b").await.err().unwrap();
    assert!(
        matches!(&err, NetError::Io(e) if e.kind() == std::io::ErrorKind::ConnectionRefused),
        "{err}"
    );
}

/// Streams without an IP are not rate limited per IP; only the cap on concurrent handshakes
/// applies to them.
#[tokio::test]
async fn no_ip_no_per_ip_limit() {
    let net = MemNetwork::new();
    let config = NetConfig {
        handshake_burst: 1,
        handshakes_per_sec: 0,
        ..Default::default()
    };
    let (a, b) = pair(&net, &config);
    let mut l = b.listen("b:0").await.unwrap();
    for _ in 0..3 {
        a.connect(l.local_addr(), "b").await.unwrap();
        l.accept().await.unwrap();
    }
    assert_eq!(b.stats().handshake_failures(), vec![]);
}

/// Cancelled sends and receives leave the session intact: a send cancelled mid-write keeps the
/// rest of its frames and writes them ahead of the next message, a cancelled receive keeps what
/// it read.
#[tokio::test]
async fn cancelled_sends_and_receives_keep_the_session() {
    let net = MemNetwork::new();
    let config = NetConfig {
        max_message: 4 << 20,
        rekey_after_messages: 2,
        ..Default::default()
    };
    let (a, b) = pair(&net, &config);
    let mut l = b.listen("b:0").await.unwrap();
    let client = a.connect(l.local_addr(), "b").await.unwrap();
    let mut server = l.accept().await.unwrap();

    // larger than the pipe: without a reader, each send stops mid-write and is cancelled
    let big = msg(1, 1_000_000);
    for _ in 0..3 {
        let send = tokio::time::timeout(Duration::from_millis(20), client.send(1, &big));
        assert!(send.await.is_err(), "the send waits for the reader");
    }
    let small = msg(2, 10);
    let receive = async {
        let mut got = Vec::new();
        while got.len() < 4 {
            // cancelled again and again in the middle of a message
            if let Ok(m) = tokio::time::timeout(Duration::from_micros(200), server.recv()).await {
                got.push(m.unwrap());
            }
        }
        got
    };
    let (sent, got) = tokio::join!(client.send(2, &small), receive);
    sent.unwrap();
    let got: Vec<_> = got.iter().map(|(ch, m)| (*ch, &m[..])).collect();
    let want = [(1, &big[..]), (1, &big[..]), (1, &big[..]), (2, &small[..])];
    assert_eq!(got, want);
}
