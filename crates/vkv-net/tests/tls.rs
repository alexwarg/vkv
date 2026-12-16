//! The TLS transport: pinned keys and CA trust, over TCP and in memory.
#![cfg(feature = "tls-aws")]

use rcgen::{BasicConstraints, CertificateParams, CertifiedIssuer, IsCa, KeyPair};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::AsyncWriteExt;
use vkv_net::{
    CertificateDer, HandshakeFailure, MemNetwork, NetConfig, NetError, PrivateKeyDer, Session,
    SpkiPin, TlsConfig, TlsEndpoint, TlsIdentity, TlsPeer, TlsTrust, Transport,
};

/// A self-signed certificate for `name`.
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

fn tls(id: &TlsIdentity, trust: &TlsTrust) -> TlsConfig {
    TlsConfig::new(id.clone(), trust.clone())
}

fn endpoint(name: &str, id: &TlsIdentity, trust: &TlsTrust, config: NetConfig) -> Arc<TlsEndpoint> {
    TlsEndpoint::new(name, &tls(id, trust), config).unwrap()
}

async fn pair(a: &TlsEndpoint, b: &Arc<TlsEndpoint>) -> (Session, Session) {
    let mut l = b.listen("127.0.0.1:0").await.unwrap();
    let client = a.connect(l.local_addr(), b.name()).await.unwrap();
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

/// Messages of many sizes both ways, sent and received concurrently.
async fn exchange(client: &mut Session, server: &mut Session) {
    for (i, len) in [0, 1, 5, 16 * 1024, 16 * 1024 + 1, 1 << 20, 100]
        .into_iter()
        .enumerate()
    {
        let m = msg(i, len);
        let (sent, got) = tokio::join!(client.send(3, &m), server.recv());
        sent.unwrap();
        assert_eq!(got.unwrap(), (3, m.clone().into()));
        let (sent, got) = tokio::join!(server.send(4, &m), client.recv());
        sent.unwrap();
        assert_eq!(got.unwrap(), (4, m.into()));
    }
}

#[tokio::test]
async fn pinned_sessions_with_key_updates() {
    let (ia, ib) = (self_signed("a"), self_signed("b"));
    let config = NetConfig {
        rekey_after_messages: 3,
        ..NetConfig::default()
    };
    let a = endpoint("a", &ia, &pinned(&[("b", &ib)]), config.clone());
    let b = endpoint("b", &ib, &pinned(&[("a", &ia)]), config);
    let (mut client, mut server) = pair(&a, &b).await;
    assert_eq!(
        (client.peer.name.as_str(), server.peer.name.as_str()),
        ("b", "a")
    );
    exchange(&mut client, &mut server).await;
    assert!(a.status().rekeys >= 2, "{:?}", a.status());
    assert!(b.status().rekeys >= 2, "{:?}", b.status());

    let t: Arc<dyn Transport> = b.clone();
    assert_eq!(t.name(), "b");
    let st = t.status();
    assert_eq!(st.kind, "tls");
    assert_eq!(st.identity, Some(ib.pin().to_base64()));
    assert_eq!(st.sessions_opened, 1);

    // closing one side ends the other's receive
    client.sender.shutdown().await.unwrap();
    assert!(server.recv().await.is_err());
}

#[tokio::test]
async fn unpinned_keys_are_rejected_both_ways() {
    let (ia, ib, other) = (self_signed("a"), self_signed("b"), self_signed("b"));
    // a pins another key for b: the client rejects b's certificate
    let a = endpoint("a", &ia, &pinned(&[("b", &other)]), NetConfig::default());
    let b = endpoint("b", &ib, &pinned(&[("a", &ia)]), NetConfig::default());
    let mut l = b.listen("127.0.0.1:0").await.unwrap();
    let err = a.connect(l.local_addr(), "b").await.err().unwrap();
    assert!(
        matches!(err, NetError::Handshake(HandshakeFailure::Certificate)),
        "{err}"
    );

    // b does not know a's key: the server rejects a's certificate
    let a = endpoint("a", &ia, &pinned(&[("b", &ib)]), NetConfig::default());
    let b2 = endpoint("b", &ib, &pinned(&[("a", &other)]), NetConfig::default());
    let mut l2 = b2.listen("127.0.0.1:0").await.unwrap();
    // the client may finish its side before the server's alert arrives: the session fails then
    if let Ok(mut s) = a.connect(l2.local_addr(), "b").await {
        assert!(s.recv().await.is_err());
    }
    assert!(
        tokio::time::timeout(Duration::from_millis(200), l2.accept())
            .await
            .is_err()
    );
    assert_eq!(
        b2.stats().handshake_failures(),
        vec![(HandshakeFailure::Certificate, 1)]
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(100), l.accept())
            .await
            .is_err()
    );

    // a name without pins is not tried at all
    let err = a.connect(l2.local_addr(), "c").await.err().unwrap();
    assert!(matches!(err, NetError::UnknownPeer(_)), "{err}");
}

struct Ca {
    issuer: CertifiedIssuer<'static, KeyPair>,
}

impl Ca {
    fn new() -> Self {
        let mut params = CertificateParams::new(Vec::<String>::new()).unwrap();
        params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        let issuer = CertifiedIssuer::self_signed(params, KeyPair::generate().unwrap()).unwrap();
        Self { issuer }
    }

    fn root(&self) -> CertificateDer<'static> {
        self.issuer.der().clone()
    }

    fn issue(&self, name: &str) -> TlsIdentity {
        let key = KeyPair::generate().unwrap();
        let cert = CertificateParams::new(vec![name.to_string()])
            .unwrap()
            .signed_by(&key, &self.issuer)
            .unwrap();
        let key = PrivateKeyDer::Pkcs8(key.serialize_der().into());
        TlsIdentity::new(vec![cert.der().clone()], key).unwrap()
    }
}

#[tokio::test]
async fn ca_trust_names_peers_by_their_certificates() {
    let ca = Ca::new();
    let trust = TlsTrust::Ca {
        roots: vec![ca.root()],
        names: None,
    };
    let a = endpoint("a", &ca.issue("node-a"), &trust, NetConfig::default());
    let b = endpoint("node-b", &ca.issue("node-b"), &trust, NetConfig::default());
    let (mut client, mut server) = pair(&a, &b).await;
    assert_eq!(server.peer.name, "node-a", "the name of a's certificate");
    exchange(&mut client, &mut server).await;

    // b's certificate is not valid for another name
    let mut l = b.listen("127.0.0.1:0").await.unwrap();
    let err = a.connect(l.local_addr(), "node-c").await.err().unwrap();
    assert!(
        matches!(err, NetError::Handshake(HandshakeFailure::Certificate)),
        "{err}"
    );

    // a certificate of another CA
    let mallory = endpoint(
        "m",
        &Ca::new().issue("node-a"),
        &trust,
        NetConfig::default(),
    );
    if let Ok(mut s) = mallory.connect(l.local_addr(), "node-b").await {
        assert!(s.recv().await.is_err());
    }

    // only the listed names may connect
    let only_c = TlsTrust::Ca {
        roots: vec![ca.root()],
        names: Some(vec!["node-c".into()]),
    };
    let b2 = endpoint("node-b", &ca.issue("node-b"), &only_c, NetConfig::default());
    let mut l2 = b2.listen("127.0.0.1:0").await.unwrap();
    if let Ok(mut s) = a.connect(l2.local_addr(), "node-b").await {
        assert!(s.recv().await.is_err());
    }
    for l in [&mut l, &mut l2] {
        assert!(
            tokio::time::timeout(Duration::from_millis(200), l.accept())
                .await
                .is_err()
        );
    }
    assert_eq!(
        b2.stats().handshake_failures(),
        vec![(HandshakeFailure::Certificate, 1)]
    );
}

#[tokio::test]
async fn a_rotated_key_needs_its_pin() {
    let (ia, ib, ib2) = (self_signed("a"), self_signed("b"), self_signed("b"));
    let a = endpoint("a", &ia, &pinned(&[("b", &ib)]), NetConfig::default());
    let b = endpoint("b", &ib, &pinned(&[("a", &ia)]), NetConfig::default());
    let mut l = b.listen("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().to_string();
    let open = a.connect(&addr, "b").await.unwrap();
    let mut open_server = l.accept().await.unwrap();

    b.reconfigure(&tls(&ib2, &pinned(&[("a", &ia)]))).unwrap();
    assert_eq!(b.pin(), ib2.pin());
    assert!(
        a.connect(&addr, "b").await.is_err(),
        "only the old key is pinned"
    );
    // open sessions go on
    open.send(1, b"still").await.unwrap();
    assert_eq!(open_server.recv().await.unwrap().1, &b"still"[..]);

    // pinning both keys while b rotates
    let both = TlsTrust::Pinned(vec![TlsPeer::new("b", vec![ib.pin(), ib2.pin()])]);
    a.reconfigure(&tls(&ia, &both)).unwrap();
    a.connect(&addr, "b").await.unwrap();
}

#[tokio::test]
async fn over_memory() {
    let net = MemNetwork::new();
    let (ia, ib) = (self_signed("a"), self_signed("b"));
    let config = NetConfig::default();
    let (ta, tb) = (
        tls(&ia, &pinned(&[("b", &ib)])),
        tls(&ib, &pinned(&[("a", &ia)])),
    );
    let a = TlsEndpoint::with_network("a", &ta, config.clone(), net.clone()).unwrap();
    let b = TlsEndpoint::with_network("b", &tb, config, net).unwrap();
    let mut l = b.listen("b:0").await.unwrap();
    let mut client = a.connect(l.local_addr(), "b").await.unwrap();
    let mut server = l.accept().await.unwrap();
    assert!(server.peer.addr.starts_with("mem-client:"));
    exchange(&mut client, &mut server).await;
}

#[tokio::test]
async fn garbage_is_not_a_handshake() {
    let ib = self_signed("b");
    let b = endpoint("b", &ib, &pinned(&[]), NetConfig::default());
    let mut l = b.listen("127.0.0.1:0").await.unwrap();
    let mut raw = tokio::net::TcpStream::connect(l.local_addr())
        .await
        .unwrap();
    raw.write_all(&[0x16, 0x03, 0x01, 0x00, 0x05, 1, 2, 3, 4, 5])
        .await
        .unwrap();
    assert!(
        tokio::time::timeout(Duration::from_millis(300), l.accept())
            .await
            .is_err()
    );
    assert_eq!(
        b.stats().handshake_failures(),
        vec![(HandshakeFailure::Tls, 1)]
    );
}

#[test]
fn pins_and_pem() {
    let ck = rcgen::generate_simple_self_signed(vec!["a".to_string()]).unwrap();
    let id = TlsIdentity::from_pem(
        ck.cert.pem().as_bytes(),
        ck.signing_key.serialize_pem().as_bytes(),
    )
    .unwrap();
    let pin = SpkiPin::of_cert(ck.cert.der()).unwrap();
    assert_eq!(id.pin(), pin);
    assert_eq!(SpkiPin::from_base64(&pin.to_base64()).unwrap(), pin);
    assert!(SpkiPin::from_base64("AAAA").is_err());
    assert!(TlsIdentity::from_pem(b"", b"").is_err());
    // the same pin for two names is a mistake
    let twice = TlsTrust::Pinned(vec![
        TlsPeer::new("a", vec![pin]),
        TlsPeer::new("b", vec![pin]),
    ]);
    assert!(TlsEndpoint::new("x", &tls(&id, &twice), NetConfig::default()).is_err());
    // peer names are DNS names
    let bad = TlsTrust::Pinned(vec![TlsPeer::new("not a name", vec![pin])]);
    assert!(TlsEndpoint::new("x", &tls(&id, &bad), NetConfig::default()).is_err());
}

/// A provider of the application, given to the endpoint: used instead of the built-in one.
#[tokio::test]
async fn a_provider_of_the_application() {
    let mut provider = rustls::crypto::aws_lc_rs::default_provider();
    // only the classical key exchange: a choice the built-in default does not make
    provider
        .kx_groups
        .retain(|g| g.name() == rustls::NamedGroup::X25519);
    let provider = Arc::new(provider);
    let (ia, ib) = (self_signed("a"), self_signed("b"));
    let ta = tls(&ia, &pinned(&[("b", &ib)])).provider(provider.clone());
    let a = TlsEndpoint::new("a", &ta, NetConfig::default()).unwrap();
    let b = endpoint("b", &ib, &pinned(&[("a", &ia)]), NetConfig::default());
    let (mut client, mut server) = pair(&a, &b).await;
    exchange(&mut client, &mut server).await;

    // a provider without any key exchange in common: no session
    let mut none = rustls::crypto::aws_lc_rs::default_provider();
    none.kx_groups.clear();
    let tn = tls(&ia, &pinned(&[("b", &ib)])).provider(Arc::new(none));
    assert!(TlsEndpoint::new("a", &tn, NetConfig::default()).is_err());
}

/// Cancelled sends and receives leave the session intact: a send cancelled mid-write keeps the
/// rest of its records and writes them ahead of the next message, a cancelled receive keeps
/// what it read.
#[tokio::test]
async fn cancelled_sends_and_receives_keep_the_session() {
    let (ia, ib) = (self_signed("a"), self_signed("b"));
    let config = NetConfig {
        max_message: 4 << 20,
        rekey_after_messages: 2,
        ..NetConfig::default()
    };
    let net = MemNetwork::new();
    let a = TlsEndpoint::with_network(
        "a",
        &tls(&ia, &pinned(&[("b", &ib)])),
        config.clone(),
        net.clone(),
    )
    .unwrap();
    let b = TlsEndpoint::with_network("b", &tls(&ib, &pinned(&[("a", &ia)])), config, net).unwrap();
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
    assert!(a.status().rekeys >= 1, "{:?}", a.status());
}
