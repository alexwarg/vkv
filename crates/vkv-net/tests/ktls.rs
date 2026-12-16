//! Kernel TLS: sessions over TCP whose records the kernel encrypts, against kTLS and userspace
//! peers. With the kernel's `tls` module loaded the sessions must run in the kernel; without
//! it, they fall back to userspace and the same tests check that path.
#![cfg(all(feature = "ktls", feature = "tls-aws", target_os = "linux"))]

use std::sync::Arc;
use std::time::Duration;
use vkv_net::{
    HandshakeFailure, NetConfig, PrivateKeyDer, Session, TlsConfig, TlsEndpoint, TlsIdentity,
    TlsPeer, TlsTrust,
};

/// Whether this kernel runs kTLS here: the `tls` module is loaded.
fn kernel() -> bool {
    std::fs::read_to_string("/proc/modules")
        .is_ok_and(|m| m.lines().any(|l| l.split(' ').next() == Some("tls")))
}

fn self_signed(name: &str) -> TlsIdentity {
    let ck = rcgen::generate_simple_self_signed(vec![name.to_string()]).unwrap();
    let key = PrivateKeyDer::Pkcs8(ck.signing_key.serialize_der().into());
    TlsIdentity::new(vec![ck.cert.der().clone()], key).unwrap()
}

fn pinned(peers: &[(&str, &TlsIdentity)]) -> TlsTrust {
    TlsTrust::Pinned(
        peers
            .iter()
            .map(|(n, id)| TlsPeer::new(*n, vec![id.pin()]))
            .collect(),
    )
}

/// Endpoints `a` and `b` that pin each other; kTLS on each as given.
fn pair(ktls: (bool, bool), config: &NetConfig) -> (Arc<TlsEndpoint>, Arc<TlsEndpoint>) {
    let (ia, ib) = (self_signed("a"), self_signed("b"));
    let a = TlsConfig::new(ia.clone(), pinned(&[("b", &ib)])).ktls(ktls.0);
    let b = TlsConfig::new(ib, pinned(&[("a", &ia)])).ktls(ktls.1);
    (
        TlsEndpoint::new("a", &a, config.clone()).unwrap(),
        TlsEndpoint::new("b", &b, config.clone()).unwrap(),
    )
}

async fn connect(a: &TlsEndpoint, b: &TlsEndpoint) -> (Session, Session) {
    let mut l = b.listen("127.0.0.1:0").await.unwrap();
    let client = a.connect(l.local_addr(), "b").await.unwrap();
    let server = tokio::time::timeout(Duration::from_secs(5), l.accept())
        .await
        .unwrap()
        .unwrap();
    (client, server)
}

fn msg(i: usize, len: usize) -> Vec<u8> {
    (0..len)
        .map(|j| u8::try_from((i * 31 + j * 7) % 251).expect("below 251"))
        .collect()
}

/// Messages of many sizes both ways, sent and received concurrently, twice over.
async fn exchange(client: &mut Session, server: &mut Session) {
    let sizes = [
        0,
        1,
        5,
        16 * 1024 - 5,
        16 * 1024,
        16 * 1024 + 1,
        1 << 20,
        100,
    ];
    for (i, len) in sizes.into_iter().chain(sizes).enumerate() {
        let m = msg(i, len);
        let (sent, got) = tokio::join!(client.send(3, &m), server.recv());
        sent.unwrap();
        assert_eq!(got.unwrap(), (3, m.clone().into()));
        let (sent, got) = tokio::join!(server.send(4, &m), client.recv());
        sent.unwrap();
        assert_eq!(got.unwrap(), (4, m.into()));
    }
}

fn rekeying() -> NetConfig {
    NetConfig {
        rekey_after_messages: 3,
        ..NetConfig::default()
    }
}

#[tokio::test]
async fn sessions_in_the_kernel_with_key_updates() {
    let (a, b) = pair((true, true), &rekeying());
    let (mut client, mut server) = connect(&a, &b).await;
    assert_eq!(
        (client.peer.name.as_str(), server.peer.name.as_str()),
        ("b", "a")
    );
    exchange(&mut client, &mut server).await;
    let expected = u64::from(kernel());
    assert_eq!(a.status().ktls_sessions, expected, "{:?}", a.status());
    assert_eq!(b.status().ktls_sessions, expected, "{:?}", b.status());
    assert!(a.status().rekeys >= 4, "{:?}", a.status());
    assert!(b.status().rekeys >= 4, "{:?}", b.status());

    // close_notify ends the other side's receive
    client.sender.shutdown().await.unwrap();
    assert!(server.recv().await.is_err());
}

/// kTLS on one side, userspace on the other, both ways round: the same records, and the
/// `KeyUpdate`s of either side (userspace rustls asks for an update in return) are followed.
#[tokio::test]
async fn kernel_and_userspace_peers() {
    for ktls in [(true, false), (false, true)] {
        let (a, b) = pair(ktls, &rekeying());
        let (mut client, mut server) = connect(&a, &b).await;
        exchange(&mut client, &mut server).await;
        let k = u64::from(kernel());
        let sessions = (a.status().ktls_sessions, b.status().ktls_sessions);
        assert_eq!(sessions, (k * u64::from(ktls.0), k * u64::from(ktls.1)));

        server.sender.shutdown().await.unwrap();
        assert!(client.recv().await.is_err());
    }
}

/// A send cancelled mid-write keeps the rest and writes it ahead of the next message; receives
/// cancelled mid-message keep what they read.
#[tokio::test]
async fn cancelled_sends_and_receives_keep_the_session() {
    let config = NetConfig {
        max_message: 32 << 20,
        rekey_after_messages: 2,
        ..NetConfig::default()
    };
    let (a, b) = pair((true, true), &config);
    let (client, mut server) = connect(&a, &b).await;

    // more than the socket buffers take: without a reader, each send stops and is cancelled
    let big = msg(1, 16 << 20);
    for _ in 0..3 {
        let send = tokio::time::timeout(Duration::from_millis(50), client.send(1, &big));
        assert!(send.await.is_err(), "the send waits for the reader");
    }
    let small = msg(2, 10);
    let receive = async {
        let mut got = Vec::new();
        while got.len() < 4 {
            // cancelled again and again in the middle of a message
            if let Ok(m) = tokio::time::timeout(Duration::from_micros(300), server.recv()).await {
                got.push(m.unwrap());
            }
        }
        got
    };
    let (sent, got) = tokio::join!(client.send(2, &small), receive);
    sent.unwrap();
    let got: Vec<_> = got.iter().map(|(ch, m)| (*ch, &m[..])).collect();
    let want = [(1, &big[..]), (1, &big[..]), (1, &big[..]), (2, &small[..])];
    assert!(got == want, "messages differ");
    assert_eq!(a.status().ktls_sessions, u64::from(kernel()));
}

#[tokio::test]
async fn strangers_are_refused() {
    let (ia, ib, stranger) = (self_signed("a"), self_signed("b"), self_signed("a"));
    let b = TlsConfig::new(ib.clone(), pinned(&[("a", &ia)]));
    let b = TlsEndpoint::new("b", &b, NetConfig::default()).unwrap();
    let s = TlsConfig::new(stranger, pinned(&[("b", &ib)]));
    let s = TlsEndpoint::new("a", &s, NetConfig::default()).unwrap();
    let mut l = b.listen("127.0.0.1:0").await.unwrap();

    // TLS 1.3: the client finishes before the server checks its certificate
    if let Ok(mut session) = s.connect(l.local_addr(), "b").await {
        assert!(session.recv().await.is_err());
    }
    let accepted = tokio::time::timeout(Duration::from_millis(300), l.accept()).await;
    assert!(accepted.is_err(), "no session from a stranger");
    let failures = b.stats().handshake_failures();
    assert_eq!(failures, vec![(HandshakeFailure::Certificate, 1)]);
}
