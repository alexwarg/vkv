//! Security and behavior tests of the Noise transport.
#![cfg(feature = "noise")]

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use vkv_net::*;

struct Node {
    ep: Arc<Endpoint>,
    key: PrivateKey,
}

fn node(name: &str) -> Node {
    let key = PrivateKey::generate();
    Node {
        ep: Endpoint::new(name, key.clone(), None, vec![], NetConfig::default()),
        key,
    }
}

fn node_with(name: &str, psk: Option<Psk>, config: NetConfig) -> Node {
    let key = PrivateKey::generate();
    Node {
        ep: Endpoint::new(name, key.clone(), psk, vec![], config),
        key,
    }
}

fn introduce(a: &Node, b: &Node) {
    a.ep.add_peer(PeerConfig::new(b.ep.name(), b.ep.public_key()));
    b.ep.add_peer(PeerConfig::new(a.ep.name(), a.ep.public_key()));
}

fn any_addr() -> SocketAddr {
    "127.0.0.1:0".parse().unwrap()
}

/// Accepts with a timeout: `None` if no authenticated session arrives.
async fn accept(l: &mut Listener, ms: u64) -> Option<Session> {
    tokio::time::timeout(Duration::from_millis(ms), l.accept())
        .await
        .ok()
        .flatten()
}

fn failures(ep: &Endpoint, reason: HandshakeFailure) -> u64 {
    ep.stats()
        .handshake_failures()
        .into_iter()
        .find(|(r, _)| *r == reason)
        .map_or(0, |(_, n)| n)
}

#[tokio::test]
async fn authenticated_session_both_directions() {
    let (a, b) = (node("a"), node("b"));
    introduce(&a, &b);
    let mut l = b.ep.listen(any_addr()).await.unwrap();
    let mut client = a.ep.connect(l.local_addr(), "b").await.unwrap();
    let mut server = accept(&mut l, 2000).await.expect("session");
    assert_eq!(server.peer.name, "a");
    assert_eq!(server.peer.key, Some(a.ep.public_key()));
    assert_eq!(client.peer.key, Some(b.ep.public_key()));

    client.send(1, b"raft").await.unwrap();
    client.send(2, b"mm").await.unwrap();
    client.send(3, b"").await.unwrap();
    assert_eq!(server.recv().await.unwrap(), (1, "raft".into()));
    assert_eq!(server.recv().await.unwrap(), (2, "mm".into()));
    assert_eq!(server.recv().await.unwrap(), (3, "".into()));
    server.send(9, b"back").await.unwrap();
    assert_eq!(client.recv().await.unwrap(), (9, "back".into()));
    let _ = a.key;
}

#[tokio::test]
async fn large_messages_are_fragmented() {
    let (a, b) = (node("a"), node("b"));
    introduce(&a, &b);
    let mut l = b.ep.listen(any_addr()).await.unwrap();
    let client = a.ep.connect(l.local_addr(), "b").await.unwrap();
    let mut server = accept(&mut l, 2000).await.unwrap();
    let big: Vec<u8> = (0..3_000_000u32).map(|i| (i % 251) as u8).collect();
    let (_, sender, _) = client.split();
    let send = tokio::spawn({
        let big = big.clone();
        async move { sender.send(5, &big).await.unwrap() }
    });
    let (ch, got) = server.recv().await.unwrap();
    send.await.unwrap();
    assert_eq!(ch, 5);
    assert_eq!(&got[..], &big[..]);
}

/// Messages in buffers with head and tail room, sealed in place: sizes around the fragment
/// length (65517), mixed with copied messages, all arrive whole and in order.
#[tokio::test]
async fn messages_in_buffers_arrive_whole() {
    let (a, b) = (node("a"), node("b"));
    introduce(&a, &b);
    let mut l = b.ep.listen(any_addr()).await.unwrap();
    let client = a.ep.connect(l.local_addr(), "b").await.unwrap();
    let mut server = accept(&mut l, 2000).await.unwrap();
    let f = 65_517;
    let sizes = [0, 1, 2, f - 1, f, f + 1, f + 2, 2 * f, 3 * f + 5, 1_000_000];
    let msg = |size: usize| -> Vec<u8> {
        (0..size)
            .map(|i| u8::try_from(i * 7 % 251).unwrap())
            .collect()
    };
    let (_, sender, _) = client.split();
    let send = tokio::spawn(async move {
        for (i, size) in sizes.into_iter().enumerate() {
            if i % 2 == 0 {
                let mut buf = MsgBuf::with_capacity(size);
                buf.extend_from_slice(&msg(size));
                sender
                    .send_buf(u8::try_from(i).unwrap(), buf)
                    .await
                    .unwrap();
            } else {
                sender
                    .send(u8::try_from(i).unwrap(), &msg(size))
                    .await
                    .unwrap();
            }
        }
    });
    for (i, size) in sizes.into_iter().enumerate() {
        let (ch, got) = server.recv().await.unwrap();
        assert_eq!(usize::from(ch), i);
        assert_eq!(&got[..], &msg(size)[..], "size {size}");
    }
    send.await.unwrap();
}

#[tokio::test]
async fn unknown_initiator_is_dropped_without_reply() {
    let (a, b, stranger) = (node("a"), node("b"), node("stranger"));
    introduce(&a, &b);
    // the stranger knows b's key, but b does not know the stranger
    stranger
        .ep
        .add_peer(PeerConfig::new("b", b.ep.public_key()));
    let mut l = b.ep.listen(any_addr()).await.unwrap();
    let err = stranger
        .ep
        .connect(l.local_addr(), "b")
        .await
        .err()
        .unwrap();
    assert!(
        matches!(err, NetError::Handshake(HandshakeFailure::UnknownKey)),
        "{err}"
    );
    assert!(accept(&mut l, 200).await.is_none());
    assert_eq!(failures(&b.ep, HandshakeFailure::UnknownKey), 1);
}

#[tokio::test]
async fn wrong_responder_key_fails() {
    let (a, b) = (node("a"), node("b"));
    introduce(&a, &b);
    a.ep.add_peer(PeerConfig::new("b", PrivateKey::generate().public_key()));
    let l = b.ep.listen(any_addr()).await.unwrap();
    assert!(a.ep.connect(l.local_addr(), "b").await.is_err());
    // b could not even decrypt message 1
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(failures(&b.ep, HandshakeFailure::Decrypt), 1);
}

#[tokio::test]
async fn psk_must_match() {
    let psk = Psk::generate();
    let a = node_with("a", Some(psk.clone()), NetConfig::default());
    let b = node_with("b", Some(psk), NetConfig::default());
    introduce(&a, &b);
    let mut l = b.ep.listen(any_addr()).await.unwrap();
    a.ep.connect(l.local_addr(), "b").await.unwrap();
    assert!(accept(&mut l, 2000).await.is_some());

    // a per-peer PSK that differs from b's default
    a.ep.add_peer(PeerConfig::new("b", b.ep.public_key()).with_psk(Psk::generate()));
    let err = a.ep.connect(l.local_addr(), "b").await.err().unwrap();
    assert!(
        matches!(err, NetError::Handshake(HandshakeFailure::BadPsk)),
        "{err}"
    );
    assert!(accept(&mut l, 300).await.is_none());

    // one side without PSK at all
    let c = node("c");
    introduce(&c, &b);
    assert!(c.ep.connect(l.local_addr(), "b").await.is_err());
    assert!(accept(&mut l, 300).await.is_none());
}

#[tokio::test]
async fn claimed_name_must_match_the_key() {
    let (a, b, mallory) = (node("a"), node("b"), node("a"));
    introduce(&a, &b);
    // mallory claims to be "a" but uses her own key, which b knows as "m"
    b.ep.add_peer(PeerConfig::new("m", mallory.ep.public_key()));
    mallory.ep.add_peer(PeerConfig::new("b", b.ep.public_key()));
    let mut l = b.ep.listen(any_addr()).await.unwrap();
    assert!(mallory.ep.connect(l.local_addr(), "b").await.is_err());
    assert!(accept(&mut l, 200).await.is_none());
    assert_eq!(failures(&b.ep, HandshakeFailure::IdentityMismatch), 1);
}

/// A TCP proxy that records the first bytes the client sends.
async fn recording_proxy(
    target: SocketAddr,
) -> (SocketAddr, tokio::sync::oneshot::Receiver<Vec<u8>>) {
    let l = TcpListener::bind(any_addr()).await.unwrap();
    let addr = l.local_addr().unwrap();
    let (tx, rx) = tokio::sync::oneshot::channel();
    tokio::spawn(async move {
        let (mut c, _) = l.accept().await.unwrap();
        let mut s = TcpStream::connect(target).await.unwrap();
        let mut first = vec![0u8; 2048];
        let n = c.read(&mut first).await.unwrap();
        first.truncate(n);
        s.write_all(&first).await.unwrap();
        tx.send(first).ok();
        let (mut cr, mut cw) = c.into_split();
        let (mut sr, mut sw) = s.into_split();
        tokio::spawn(async move { tokio::io::copy(&mut cr, &mut sw).await.ok() });
        tokio::io::copy(&mut sr, &mut cw).await.ok();
    });
    (addr, rx)
}

#[tokio::test]
async fn replayed_handshake_is_rejected() {
    let (a, b) = (node("a"), node("b"));
    introduce(&a, &b);
    let mut l = b.ep.listen(any_addr()).await.unwrap();
    let (proxy, recorded) = recording_proxy(l.local_addr().parse().unwrap()).await;
    a.ep.connect(proxy, "b").await.unwrap();
    assert!(accept(&mut l, 2000).await.is_some());
    let msg1 = recorded.await.unwrap();

    let mut raw = TcpStream::connect(l.local_addr()).await.unwrap();
    raw.write_all(&msg1).await.unwrap();
    let mut buf = [0u8; 64];
    let n = tokio::time::timeout(Duration::from_secs(2), raw.read(&mut buf))
        .await
        .unwrap()
        .unwrap_or(0);
    assert_eq!(n, 0, "no reply to a replayed message 1");
    assert!(accept(&mut l, 200).await.is_none());
    assert_eq!(failures(&b.ep, HandshakeFailure::Replay), 1);
}

#[tokio::test]
async fn oversized_or_garbage_handshakes_are_dropped() {
    let b = node("b");
    let mut l = b.ep.listen(any_addr()).await.unwrap();
    let mut raw = TcpStream::connect(l.local_addr()).await.unwrap();
    raw.write_all(&[0xff, 0xff]).await.unwrap(); // announces 65535 bytes
    let mut buf = [0u8; 8];
    let n = tokio::time::timeout(Duration::from_secs(2), raw.read(&mut buf))
        .await
        .unwrap()
        .unwrap_or(0);
    assert_eq!(n, 0);
    let mut raw = TcpStream::connect(l.local_addr()).await.unwrap();
    raw.write_all(&[0, 100]).await.unwrap();
    raw.write_all(&[7u8; 100]).await.unwrap();
    let n = tokio::time::timeout(Duration::from_secs(2), raw.read(&mut buf))
        .await
        .unwrap()
        .unwrap_or(0);
    assert_eq!(n, 0);
    assert!(accept(&mut l, 100).await.is_none());
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(failures(&b.ep, HandshakeFailure::Malformed), 1);
    assert_eq!(failures(&b.ep, HandshakeFailure::Decrypt), 1);
}

#[tokio::test]
async fn tampered_transport_message_fails() {
    let (a, b) = (node("a"), node("b"));
    introduce(&a, &b);
    let mut l = b.ep.listen(any_addr()).await.unwrap();
    // a proxy that flips one bit in the 3rd frame from the client (after msg1 and confirm)
    let target: SocketAddr = l.local_addr().parse().unwrap();
    let pl = TcpListener::bind(any_addr()).await.unwrap();
    let proxy = pl.local_addr().unwrap();
    tokio::spawn(async move {
        let (c, _) = pl.accept().await.unwrap();
        let s = TcpStream::connect(target).await.unwrap();
        let (mut cr, mut cw) = c.into_split();
        let (mut sr, mut sw) = s.into_split();
        tokio::spawn(async move { tokio::io::copy(&mut sr, &mut cw).await.ok() });
        let mut frame = 0;
        loop {
            let mut len = [0u8; 2];
            if cr.read_exact(&mut len).await.is_err() {
                break;
            }
            let mut body = vec![0u8; u16::from_be_bytes(len) as usize];
            cr.read_exact(&mut body).await.unwrap();
            frame += 1;
            if frame == 3 {
                body[5] ^= 1;
            }
            sw.write_all(&len).await.unwrap();
            sw.write_all(&body).await.unwrap();
        }
    });
    let client = a.ep.connect(proxy, "b").await.unwrap();
    let mut server = accept(&mut l, 2000).await.unwrap();
    client.send(1, b"hello").await.unwrap();
    assert!(matches!(server.recv().await, Err(NetError::Decrypt)));
}

#[tokio::test]
async fn rekey_under_load_keeps_every_message() {
    let config = NetConfig {
        rekey_after: Duration::from_millis(20),
        ..NetConfig::default()
    };
    let a = node_with("a", None, config.clone());
    let b = node_with("b", None, config);
    introduce(&a, &b);
    let mut l = b.ep.listen(any_addr()).await.unwrap();
    let client = a.ep.connect(l.local_addr(), "b").await.unwrap();
    let mut server = accept(&mut l, 2000).await.unwrap();
    let (_, sender, _) = client.split();
    let sender = Arc::new(sender);
    let mut tasks = Vec::new();
    for t in 0..4u8 {
        let sender = sender.clone();
        tasks.push(tokio::spawn(async move {
            for i in 0..500u32 {
                sender.send(t, &i.to_be_bytes()).await.unwrap();
                if i % 50 == 0 {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            }
        }));
    }
    let mut next = [0u32; 4];
    for _ in 0..2000 {
        let (ch, msg) = server.recv().await.unwrap();
        let i = u32::from_be_bytes(msg[..].try_into().unwrap());
        assert_eq!(i, next[ch as usize], "in order per sender");
        next[ch as usize] += 1;
    }
    for t in tasks {
        t.await.unwrap();
    }
    let rekeys =
        a.ep.stats()
            .rekeys
            .load(std::sync::atomic::Ordering::Relaxed);
    assert!(rekeys >= 2, "rekeyed {rekeys} times");
}

#[tokio::test]
async fn key_rotation_without_dropping_sessions() {
    let (a, b) = (node("a"), node("b"));
    introduce(&a, &b);
    let mut l = b.ep.listen(any_addr()).await.unwrap();
    let old = a.ep.connect(l.local_addr(), "b").await.unwrap();
    let mut old_server = accept(&mut l, 2000).await.unwrap();

    // b learns a's new key next to the old one, then a switches
    let new_key = PrivateKey::generate();
    b.ep.add_peer(PeerConfig::new("a", a.ep.public_key()).with_key(new_key.public_key()));
    a.ep.rotate_key(new_key.clone());
    let fresh = a.ep.connect(l.local_addr(), "b").await.unwrap();
    let mut fresh_server = accept(&mut l, 2000).await.unwrap();
    assert_eq!(fresh_server.peer.key, Some(new_key.public_key()));

    // the old session keeps working
    old.send(1, b"old").await.unwrap();
    fresh.send(1, b"new").await.unwrap();
    assert_eq!(old_server.recv().await.unwrap().1, "old");
    assert_eq!(fresh_server.recv().await.unwrap().1, "new");

    // once b drops the old key, only the new one is accepted
    b.ep.add_peer(PeerConfig::new("a", new_key.public_key()));
    a.ep.rotate_key(PrivateKey::generate());
    assert!(a.ep.connect(l.local_addr(), "b").await.is_err());
}

#[tokio::test]
async fn handshake_flood_is_rate_limited() {
    // no refill: the burst is all there is, however long the connects take on a loaded
    // machine (with 1 per second, a slow loop got a sixth handshake)
    let config = NetConfig {
        handshake_burst: 5,
        handshakes_per_sec: 0,
        ..NetConfig::default()
    };
    let a = node("a");
    let b = node_with("b", None, config);
    introduce(&a, &b);
    let mut l = b.ep.listen(any_addr()).await.unwrap();
    let mut ok = 0;
    for _ in 0..20 {
        if a.ep.connect(l.local_addr(), "b").await.is_ok() {
            ok += 1;
        }
    }
    assert_eq!(ok, 5, "the burst, then nothing");
    assert!(failures(&b.ep, HandshakeFailure::RateLimited) >= 15);
    for _ in 0..5 {
        assert!(accept(&mut l, 500).await.is_some());
    }
}

#[tokio::test]
async fn expired_sessions_are_closed() {
    let config = NetConfig {
        reject_after: Duration::from_millis(100),
        ..NetConfig::default()
    };
    let a = node_with("a", None, config.clone());
    let b = node_with("b", None, config);
    introduce(&a, &b);
    let mut l = b.ep.listen(any_addr()).await.unwrap();
    let client = a.ep.connect(l.local_addr(), "b").await.unwrap();
    let _server = accept(&mut l, 2000).await.unwrap();
    client.send(1, b"ok").await.unwrap();
    tokio::time::sleep(Duration::from_millis(150)).await;
    assert!(matches!(
        client.send(1, b"late").await,
        Err(NetError::Expired)
    ));
}
