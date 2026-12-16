//! Nodes over mutual TLS 1.3 instead of Noise: `cargo run -p vkv --features tls-aws --example tls`
//!
//! A Raft cluster `eu` of three members and a second region `us`, linked by multi-master, all
//! over TLS with certificates of one CA (made here with rcgen; in production they come from
//! your PKI, e.g. `TlsIdentity::from_pem` and `TlsTrust::ca_from_pem`):
//!
//! - every node has a certificate whose first DNS name is its node name, and trusts the CA
//! - `names` limits who may connect: the eu members accept each other and `us`, and `us`
//!   accepts the eu members; one endpoint per node carries Raft and multi-master
//! - a certificate of another CA, or of this CA with another name, gets no session
//!
//! Without a PKI, trust peers by the pins of their keys instead (`TlsTrust::Pinned`;
//! `vkv-cli tls-pin cert.pem` prints a certificate's pin), as with Noise's public keys.
//!
//! The crypto provider here is aws-lc-rs, built in with the feature `tls-aws`. With the
//! feature `tls` only, the application brings rustls' provider: `TlsConfig::provider`, or
//! `CryptoProvider::install_default` once for the process.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use rcgen::{BasicConstraints, CertificateParams, CertifiedIssuer, IsCa, KeyPair};
use vkv::mm::{MmConfig, PeerAddr};
use vkv::net::{NetConfig, PrivateKeyDer, TlsConfig, TlsEndpoint, TlsIdentity, TlsTrust};
use vkv::{Member, MmSetup, Node, RaftSetup, RaftTransport, SetOpts};

const EU: [&str; 3] = ["eu-1", "eu-2", "eu-3"];
// a node outside Raft replicates under its transport name: the same as its cluster's
const US: &str = "us";

fn free_addr() -> SocketAddr {
    let l = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
    l.local_addr().expect("addr")
}

/// A CA, the root of trust of all nodes.
struct Ca(CertifiedIssuer<'static, KeyPair>);

impl Ca {
    fn new() -> Self {
        let mut params = CertificateParams::new(Vec::<String>::new()).expect("params");
        params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        let key = KeyPair::generate().expect("key");
        Self(CertifiedIssuer::self_signed(params, key).expect("CA"))
    }

    /// The CA as the trust of a node that accepts `names`.
    fn trust(&self, names: &[&str]) -> TlsTrust {
        TlsTrust::Ca {
            roots: vec![self.0.der().clone()],
            names: Some(names.iter().map(ToString::to_string).collect()),
        }
    }

    /// A certificate for `name`, signed by the CA.
    fn issue(&self, name: &str) -> TlsIdentity {
        let key = KeyPair::generate().expect("key");
        let cert = CertificateParams::new(vec![name.to_string()])
            .expect("params")
            .signed_by(&key, &self.0)
            .expect("certificate");
        let key = PrivateKeyDer::Pkcs8(key.serialize_der().into());
        TlsIdentity::new(vec![cert.der().clone()], key).expect("identity")
    }
}

/// The addresses of a node: Raft (eu only) and multi-master.
struct Addrs {
    raft: BTreeMap<&'static str, SocketAddr>,
    mm: BTreeMap<&'static str, SocketAddr>,
}

fn mm_config() -> MmConfig {
    MmConfig {
        heartbeat: Duration::from_millis(50),
        ..MmConfig::default()
    }
}

/// Member `i` of the Raft cluster eu, replicating to us.
async fn start_eu(ca: &Ca, addrs: &Addrs, i: usize) -> Arc<Node> {
    let me = EU[i];
    // the other eu members for Raft, us for multi-master
    let trust = ca.trust(&[EU[0], EU[1], EU[2], US]);
    let tls = TlsConfig::new(ca.issue(me), trust);
    let endpoint = TlsEndpoint::new(me, &tls, NetConfig::default()).expect("endpoint");
    let members = EU
        .iter()
        .enumerate()
        .map(|(j, name)| {
            let m = Member {
                name: name.to_string(),
                addr: addrs.raft[name].to_string(),
            };
            (j as u64 + 1, m)
        })
        .collect();
    let us = PeerAddr::single(US, addrs.mm[US]);
    Node::builder()
        .node_id(me)
        .cluster_id("eu")
        .raft(
            RaftSetup::new(
                i as u64 + 1,
                members,
                RaftTransport::net(endpoint.clone(), addrs.raft[me]),
            )
            .initialize(i == 0),
        )
        .mm(MmSetup::new(endpoint, addrs.mm[me], vec![us]).config(mm_config()))
        .start()
        .await
        .expect("start eu")
}

/// The region us: a single node, replicating to the eu members (their leader answers).
async fn start_us(ca: &Ca, addrs: &Addrs) -> Arc<Node> {
    let tls = TlsConfig::new(ca.issue(US), ca.trust(&EU));
    let endpoint = TlsEndpoint::new(US, &tls, NetConfig::default()).expect("endpoint");
    let eu = PeerAddr::new("eu", EU.iter().map(|n| (*n, addrs.mm[n])));
    Node::builder()
        .node_id(US)
        .cluster_id(US)
        .mm(MmSetup::new(endpoint, addrs.mm[US], vec![eu]).config(mm_config()))
        .start()
        .await
        .expect("start us")
}

/// Whether eu-1 at `addr` (its Raft address: the same endpoint, and it always listens)
/// refuses `name` with `tls`. In TLS 1.3 the client may finish its
/// handshake before the server checked the client's certificate: the session fails then.
async fn refused(tls: &TlsConfig, name: &str, addr: SocketAddr) -> bool {
    let endpoint = TlsEndpoint::new(name, tls, NetConfig::default()).expect("endpoint");
    match endpoint.connect(addr, EU[0]).await {
        Err(_) => true,
        Ok(mut session) => session.recv().await.is_err(),
    }
}

/// Polls `f` until it holds: replication between regions is eventual.
async fn eventually(what: &str, mut f: impl AsyncFnMut() -> bool) {
    for _ in 0..400 {
        if f().await {
            return;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("timed out waiting for {what}");
}

#[tokio::main(flavor = "multi_thread", worker_threads = 4)]
async fn main() -> vkv::Result<()> {
    let ca = Ca::new();
    let addrs = Addrs {
        raft: EU.iter().map(|n| (*n, free_addr())).collect(),
        mm: EU.iter().chain([&US]).map(|n| (*n, free_addr())).collect(),
    };
    let mut eu = Vec::new();
    for i in 0..EU.len() {
        eu.push(start_eu(&ca, &addrs, i).await);
    }
    let us = start_us(&ca, &addrs).await;

    // --- Raft over TLS: a write on one member, read linearizably on another ------------------
    eventually("a leader", async || eu.iter().any(|n| n.is_leader())).await;
    eu[1]
        .set("session:1", "alice", SetOpts::new().ex(300))
        .await?;
    assert_eq!(
        eu[2].get("session:1").await?.as_deref(),
        Some(&b"alice"[..])
    );
    println!("session:1 written on eu-2, read on eu-3");

    // --- multi-master over TLS: both directions -----------------------------------------------
    eventually("session:1 in us", async || {
        us.get("session:1").await.unwrap().is_some()
    })
    .await;
    us.set("theme", "dark", SetOpts::new()).await?;
    eventually("theme in eu", async || {
        eu[0].get("theme").await.unwrap().is_some()
    })
    .await;
    println!("session:1 replicated to us, theme to eu");

    // --- strangers get no session -------------------------------------------------------------
    // a certificate of another CA, under a name eu-1 accepts
    let other = Ca::new();
    let stranger = TlsConfig::new(other.issue(US), ca.trust(&EU));
    assert!(refused(&stranger, US, addrs.raft[EU[0]]).await);
    // a certificate of the CA, under a name eu-1 does not accept
    let outsider = TlsConfig::new(ca.issue("ap"), ca.trust(&EU));
    assert!(refused(&outsider, "ap", addrs.raft[EU[0]]).await);
    println!("a certificate of another CA and an unknown name: refused");

    // the transport in the node's status (also in `/status` and the health checks)
    let t = eu[0].status().transport.expect("transport");
    println!(
        "eu-1: {} sessions over {}, refused: {:?}",
        t.sessions_opened, t.kind, t.handshake_failures
    );
    assert_eq!(t.kind, "tls");
    // both strangers: their certificates did not pass
    assert_eq!(t.handshake_failures, vec![("certificate".to_string(), 2)]);

    println!("tls: all assertions passed");
    for n in eu.iter().chain([&us]) {
        n.shutdown();
    }
    Ok(())
}
