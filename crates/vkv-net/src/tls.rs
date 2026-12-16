//! Layer 2, the alternative to Noise: mutual TLS 1.3 with rustls (feature `tls`; `tls-aws` adds
//! aws-lc-rs as the built-in crypto provider).
//!
//! The crypto provider is the application's: the one in [`TlsConfig::provider`], else the
//! process default ([`CryptoProvider::install_default`]), else the one built in by the feature
//! (aws-lc-rs with `tls-aws`).
//!
//! Both sides present a certificate. Peers are trusted in one of two ways ([`TlsTrust`]):
//!
//! - **Pinned keys**: each peer name has the SHA-256 pins of its public keys ([`SpkiPin`], over
//!   the DER `SubjectPublicKeyInfo`, as in HPKP). The certificates may be self-signed; validity
//!   dates and issuers are not checked, only the key. The pins of a peer can list an old and a
//!   new key while it rotates.
//! - **CA**: certificates issued by the given roots, checked as usual by webpki. A peer's name
//!   is the first DNS name of its certificate (subject alternative name); a client checks that
//!   the server's certificate is valid for the name it connects to. An optional list limits
//!   the names that may connect.
//!
//! Peer names must therefore be valid DNS names (`eu-1`, `node3.example`). Unlike Noise, a TLS
//! server answers every `ClientHello` with its certificate before the client authenticates;
//! the handshake limits of the endpoint apply in the same way. Sessions are not resumed: every
//! connection checks the certificates in full, so changed pins and trust apply at once.
//!
//! Messages are framed as `channel (1 byte), length (4 bytes, big endian), body`, one TLS
//! record stream per session. The traffic keys are updated (TLS 1.3 `KeyUpdate`) by time and
//! message count as configured in [`NetConfig`], and sessions end at `reject_after`.

use crate::config::NetConfig;
use crate::endpoint::{Ctx, SecureEndpoint, Security};
use crate::error::{HandshakeFailure, NetError, Result};
use crate::session::{Peer, RecvHalf, SendHalf, Session};
use crate::stream::{Net, Network, ReadHalf, Stream, WriteHalf};
use base64::Engine;
use base64::engine::general_purpose::STANDARD as B64;
use bytes::{Buf, Bytes, BytesMut};
use parking_lot::Mutex;
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::crypto::{CryptoProvider, WebPkiSupportedAlgorithms};
use rustls::server::danger::{ClientCertVerified, ClientCertVerifier};
use rustls::server::{NoServerSessionStorage, WebPkiClientVerifier};
use rustls::{
    CertificateError, ClientConfig, CommonState, DigitallySignedStruct, DistinguishedName,
    RootCertStore, ServerConfig, SignatureScheme,
};
use rustls_pki_types::pem::PemObject;
use rustls_pki_types::{CertificateDer, PrivateKeyDer, ServerName, UnixTime};
use sha2::{Digest, Sha256};
use std::collections::{HashMap, HashSet};
use std::fmt;
use std::future::poll_fn;
use std::io::{self, Read, Write};
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll, ready};
use std::time::Instant;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio_rustls::{TlsAcceptor, TlsConnector};

/// The ALPN protocol both sides require: no other TLS service accepts the connection by
/// mistake.
const ALPN: &[u8] = b"vkv";

/// Messages up to this size go out as one write with their header (one TLS record); larger ones
/// as the header and the body.
const COALESCE: usize = 16 * 1024;

/// An invalid identity, trust or certificate.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TlsError(String);

impl fmt::Display for TlsError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for TlsError {}

fn tls_error(what: &str, e: impl fmt::Display) -> TlsError {
    TlsError(format!("{what}: {e}"))
}

// --- pins and identity ----------------------------------------------------------------------

/// The SHA-256 of a public key: of the DER `SubjectPublicKeyInfo` of a certificate. Written in
/// base64, like `openssl x509 -pubkey -noout | openssl pkey -pubin -outform der | openssl dgst
/// -sha256 -binary | base64`.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct SpkiPin([u8; 32]);

impl SpkiPin {
    /// The pin of the key in `cert` (DER).
    pub fn of_cert(cert: &CertificateDer<'_>) -> std::result::Result<Self, TlsError> {
        let ee = webpki::EndEntityCert::try_from(cert).map_err(|e| tls_error("certificate", e))?;
        let digest = Sha256::digest(ee.subject_public_key_info().as_ref());
        Ok(Self(digest.into()))
    }

    /// The pin of the key in the first certificate of `pem`.
    pub fn of_pem(pem: &[u8]) -> std::result::Result<Self, TlsError> {
        let cert = CertificateDer::pem_slice_iter(pem)
            .next()
            .ok_or_else(|| TlsError("no certificate in the PEM".into()))?
            .map_err(|e| tls_error("certificate", e))?;
        Self::of_cert(&cert)
    }

    pub fn from_base64(s: &str) -> std::result::Result<Self, TlsError> {
        let bytes = B64.decode(s.trim()).map_err(|e| tls_error("pin", e))?;
        Ok(Self(bytes.try_into().map_err(|_| {
            TlsError("pin: not 32 bytes (SHA-256)".into())
        })?))
    }

    pub fn to_base64(&self) -> String {
        B64.encode(self.0)
    }
}

impl fmt::Display for SpkiPin {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.to_base64())
    }
}

impl fmt::Debug for SpkiPin {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "SpkiPin({self})")
    }
}

/// A node's certificate chain (its own certificate first) and private key.
pub struct TlsIdentity {
    chain: Vec<CertificateDer<'static>>,
    key: PrivateKeyDer<'static>,
    pin: SpkiPin,
}

// the private key stays out of the output
impl fmt::Debug for TlsIdentity {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TlsIdentity")
            .field("pin", &self.pin)
            .finish_non_exhaustive()
    }
}

impl Clone for TlsIdentity {
    fn clone(&self) -> Self {
        Self {
            chain: self.chain.clone(),
            key: self.key.clone_key(),
            pin: self.pin,
        }
    }
}

impl TlsIdentity {
    /// From DER: the chain starts with the node's own certificate.
    pub fn new(
        chain: Vec<CertificateDer<'static>>,
        key: PrivateKeyDer<'static>,
    ) -> std::result::Result<Self, TlsError> {
        let first = chain
            .first()
            .ok_or_else(|| TlsError("identity: no certificate".into()))?;
        let pin = SpkiPin::of_cert(first)?;
        // the key is checked with the endpoint's crypto provider, when the endpoint is made
        Ok(Self { chain, key, pin })
    }

    /// From PEM: the certificates (own first) and the private key (PKCS#8, PKCS#1 or SEC1).
    pub fn from_pem(chain: &[u8], key: &[u8]) -> std::result::Result<Self, TlsError> {
        let chain = CertificateDer::pem_slice_iter(chain)
            .collect::<std::result::Result<Vec<_>, _>>()
            .map_err(|e| tls_error("certificates", e))?;
        let key = PrivateKeyDer::from_pem_slice(key).map_err(|e| tls_error("private key", e))?;
        Self::new(chain, key)
    }

    /// The pin of this node's key, for its peers' [`TlsTrust::Pinned`].
    pub fn pin(&self) -> SpkiPin {
        self.pin
    }
}

/// A peer by pinned keys: its name and the pins of its keys (more than one while it rotates).
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct TlsPeer {
    pub name: String,
    pub pins: Vec<SpkiPin>,
}

impl TlsPeer {
    pub fn new(name: impl Into<String>, pins: Vec<SpkiPin>) -> Self {
        Self {
            name: name.into(),
            pins,
        }
    }
}

/// Which peers a [`TlsEndpoint`](crate::TlsEndpoint) accepts and connects to.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub enum TlsTrust {
    /// Peers by the pins of their keys; the certificates may be self-signed.
    Pinned(Vec<TlsPeer>),
    /// Peers with certificates of these CAs, named by the first DNS name of their certificate;
    /// with `names`, only these names may connect.
    Ca {
        roots: Vec<CertificateDer<'static>>,
        names: Option<Vec<String>>,
    },
}

impl TlsTrust {
    /// [`TlsTrust::Ca`] from the root certificates in PEM.
    pub fn ca_from_pem(
        roots: &[u8],
        names: Option<Vec<String>>,
    ) -> std::result::Result<Self, TlsError> {
        let roots = CertificateDer::pem_slice_iter(roots)
            .collect::<std::result::Result<Vec<_>, _>>()
            .map_err(|e| tls_error("CA certificates", e))?;
        Ok(Self::Ca { roots, names })
    }
}

// --- verifiers for pinned keys --------------------------------------------------------------

/// What a [`TlsEndpoint`](crate::TlsEndpoint) is made of: its identity, whom it trusts, and
/// optionally the crypto provider.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct TlsConfig {
    pub identity: TlsIdentity,
    pub trust: TlsTrust,
    /// The crypto provider; without one, the process default (rustls'
    /// [`CryptoProvider::install_default`]), else the built-in one (aws-lc-rs with the feature
    /// `tls-aws`).
    pub provider: Option<Arc<CryptoProvider>>,
    /// Kernel TLS for sessions over TCP (feature `ktls`, Linux; on by default with the
    /// feature): after the handshake, the kernel encrypts and decrypts. Sessions stay in
    /// userspace where the kernel cannot (no `tls` module, no key updates, another network).
    #[cfg(feature = "ktls")]
    pub ktls: bool,
}

impl TlsConfig {
    pub fn new(identity: TlsIdentity, trust: TlsTrust) -> Self {
        Self {
            identity,
            trust,
            provider: None,
            #[cfg(feature = "ktls")]
            ktls: true,
        }
    }

    /// Turns kernel TLS on or off (feature `ktls`).
    #[cfg(feature = "ktls")]
    #[must_use]
    pub fn ktls(mut self, on: bool) -> Self {
        self.ktls = on;
        self
    }

    /// Uses `provider` instead of the process default or the built-in one.
    #[must_use]
    pub fn provider(mut self, provider: Arc<CryptoProvider>) -> Self {
        self.provider = Some(provider);
        self
    }
}

/// The provider of `config`, else the process default, else the built-in one.
fn provider(config: &TlsConfig) -> std::result::Result<Arc<CryptoProvider>, TlsError> {
    if let Some(p) = config.provider.as_ref().or(CryptoProvider::get_default()) {
        return Ok(p.clone());
    }
    #[cfg(feature = "tls-aws")]
    let built_in = Some(rustls::crypto::aws_lc_rs::default_provider());
    #[cfg(not(feature = "tls-aws"))]
    let built_in: Option<CryptoProvider> = None;
    built_in.map(Arc::new).ok_or_else(|| {
        TlsError(
            "no crypto provider: give one in TlsConfig::provider, install a process default, \
             or build with the feature tls-aws (aws-lc-rs)"
                .into(),
        )
    })
}

/// The trust as the handshakes use it.
#[derive(Debug)]
enum TrustState {
    Pinned {
        by_pin: HashMap<SpkiPin, String>,
        by_name: HashMap<String, Vec<SpkiPin>>,
    },
    Ca {
        names: Option<HashSet<String>>,
    },
}

#[derive(Debug)]
struct PinnedServer {
    trust: Arc<TrustState>,
    algs: WebPkiSupportedAlgorithms,
}

#[derive(Debug)]
struct PinnedClient {
    trust: Arc<TrustState>,
    algs: WebPkiSupportedAlgorithms,
}

fn pin_of(cert: &CertificateDer<'_>) -> std::result::Result<SpkiPin, rustls::Error> {
    SpkiPin::of_cert(cert)
        .map_err(|_| rustls::Error::InvalidCertificate(CertificateError::BadEncoding))
}

fn not_pinned() -> rustls::Error {
    rustls::Error::InvalidCertificate(CertificateError::ApplicationVerificationFailure)
}

impl ServerCertVerifier for PinnedServer {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> std::result::Result<ServerCertVerified, rustls::Error> {
        let TrustState::Pinned { by_name, .. } = &*self.trust else {
            return Err(not_pinned());
        };
        let ServerName::DnsName(name) = server_name else {
            return Err(rustls::Error::InvalidCertificate(
                CertificateError::NotValidForName,
            ));
        };
        let pin = pin_of(end_entity)?;
        match by_name.get(name.as_ref()) {
            Some(pins) if pins.contains(&pin) => Ok(ServerCertVerified::assertion()),
            _ => Err(not_pinned()),
        }
    }

    fn verify_tls12_signature(
        &self,
        _message: &[u8],
        _cert: &CertificateDer<'_>,
        _dss: &DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, rustls::Error> {
        // only TLS 1.3 is enabled
        Err(rustls::Error::General("TLS 1.2 is not supported".into()))
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls13_signature(message, cert, dss, &self.algs)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.algs.supported_schemes()
    }
}

impl ClientCertVerifier for PinnedClient {
    fn root_hint_subjects(&self) -> &[DistinguishedName] {
        &[]
    }

    fn verify_client_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _now: UnixTime,
    ) -> std::result::Result<ClientCertVerified, rustls::Error> {
        let TrustState::Pinned { by_pin, .. } = &*self.trust else {
            return Err(not_pinned());
        };
        if by_pin.contains_key(&pin_of(end_entity)?) {
            Ok(ClientCertVerified::assertion())
        } else {
            Err(not_pinned())
        }
    }

    fn verify_tls12_signature(
        &self,
        _message: &[u8],
        _cert: &CertificateDer<'_>,
        _dss: &DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, rustls::Error> {
        Err(rustls::Error::General("TLS 1.2 is not supported".into()))
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls13_signature(message, cert, dss, &self.algs)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.algs.supported_schemes()
    }
}

// --- the endpoint ---------------------------------------------------------------------------

/// The rustls configurations of the current identity and trust; replaced as a whole.
struct Configs {
    connector: TlsConnector,
    acceptor: TlsAcceptor,
    trust: Arc<TrustState>,
    pin: SpkiPin,
    /// The configs again, for the handshakes of kTLS sessions.
    #[cfg(all(feature = "ktls", target_os = "linux"))]
    kernel: Option<(Arc<ClientConfig>, Arc<ServerConfig>)>,
}

fn configs(tls: &TlsConfig) -> std::result::Result<Configs, TlsError> {
    let (identity, trust) = (&tls.identity, &tls.trust);
    let provider = provider(tls)?;
    let algs = provider.signature_verification_algorithms;
    let (state, server_verifier, client_verifier): (
        Arc<TrustState>,
        Arc<dyn ServerCertVerifier>,
        Arc<dyn ClientCertVerifier>,
    ) = match trust {
        TlsTrust::Pinned(peers) => {
            let mut by_pin = HashMap::new();
            let mut by_name: HashMap<String, Vec<SpkiPin>> = HashMap::new();
            for p in peers {
                ServerName::try_from(p.name.clone())
                    .map_err(|e| tls_error(&format!("peer name {:?}", p.name), e))?;
                for pin in &p.pins {
                    if let Some(other) = by_pin.insert(*pin, p.name.clone())
                        && other != p.name
                    {
                        return Err(TlsError(format!(
                            "pin {pin} belongs to both {other:?} and {:?}",
                            p.name
                        )));
                    }
                }
                by_name.entry(p.name.clone()).or_default().extend(&p.pins);
            }
            let state = Arc::new(TrustState::Pinned { by_pin, by_name });
            let server = Arc::new(PinnedServer {
                trust: state.clone(),
                algs,
            });
            let client = Arc::new(PinnedClient {
                trust: state.clone(),
                algs,
            });
            (state, server, client)
        }
        TlsTrust::Ca { roots, names } => {
            let mut store = RootCertStore::empty();
            for r in roots {
                store
                    .add(r.clone())
                    .map_err(|e| tls_error("CA certificate", e))?;
            }
            let store = Arc::new(store);
            let server = rustls::client::WebPkiServerVerifier::builder_with_provider(
                store.clone(),
                provider.clone(),
            )
            .build()
            .map_err(|e| tls_error("CA", e))?;
            let client = WebPkiClientVerifier::builder_with_provider(store, provider.clone())
                .build()
                .map_err(|e| tls_error("CA", e))?;
            let names = names.as_ref().map(|n| n.iter().cloned().collect());
            (Arc::new(TrustState::Ca { names }), server, client)
        }
    };

    let mut client = ClientConfig::builder_with_provider(provider.clone())
        .with_protocol_versions(&[&rustls::version::TLS13])
        .map_err(|e| tls_error("TLS", e))?
        .dangerous()
        .with_custom_certificate_verifier(server_verifier)
        .with_client_auth_cert(identity.chain.clone(), identity.key.clone_key())
        .map_err(|e| tls_error("identity", e))?;
    client.alpn_protocols = vec![ALPN.to_vec()];
    client.resumption = rustls::client::Resumption::disabled();

    let mut server = ServerConfig::builder_with_provider(provider)
        .with_protocol_versions(&[&rustls::version::TLS13])
        .map_err(|e| tls_error("TLS", e))?
        .with_client_cert_verifier(client_verifier)
        .with_single_cert(identity.chain.clone(), identity.key.clone_key())
        .map_err(|e| tls_error("identity", e))?;
    server.alpn_protocols = vec![ALPN.to_vec()];
    server.session_storage = Arc::new(NoServerSessionStorage {});
    server.send_tls13_tickets = 0;
    #[cfg(feature = "ktls")]
    {
        client.enable_secret_extraction = tls.ktls;
        server.enable_secret_extraction = tls.ktls;
    }
    let (client, server) = (Arc::new(client), Arc::new(server));
    #[cfg(all(feature = "ktls", target_os = "linux"))]
    let kernel = tls.ktls.then(|| (client.clone(), server.clone()));

    Ok(Configs {
        connector: TlsConnector::from(client),
        acceptor: TlsAcceptor::from(server),
        trust: state,
        pin: identity.pin,
        #[cfg(all(feature = "ktls", target_os = "linux"))]
        kernel,
    })
}

/// The TLS security layer of a [`TlsEndpoint`](crate::TlsEndpoint): this node's name, and the
/// rustls configurations of its identity and trust.
pub struct Tls {
    name: String,
    configs: Mutex<Arc<Configs>>,
}

impl fmt::Debug for Tls {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Tls")
            .field("name", &self.name)
            .field("pin", &self.pin())
            .finish_non_exhaustive()
    }
}

impl Tls {
    fn pin(&self) -> SpkiPin {
        self.configs.lock().pin
    }

    fn current(&self) -> Arc<Configs> {
        self.configs.lock().clone()
    }
}

impl Security for Tls {
    fn name(&self) -> &str {
        &self.name
    }

    fn kind(&self) -> &'static str {
        "tls"
    }

    fn identity(&self) -> Option<String> {
        Some(self.pin().to_base64())
    }

    async fn connect(&self, net: &Net, addr: &str, name: &str, ctx: &Ctx) -> Result<Session> {
        let server_name = ServerName::try_from(name.to_string())
            .map_err(|_| NetError::UnknownPeer(name.to_string()))?;
        let configs = self.current();
        if let TrustState::Pinned { by_name, .. } = &*configs.trust
            && !by_name.contains_key(name)
        {
            return Err(NetError::UnknownPeer(name.to_string()));
        }
        let handshake = async {
            let stream = net.connect(addr).await?;
            #[cfg(all(feature = "ktls", target_os = "linux"))]
            let stream = match crate::ktls::prepare(stream, configs.kernel.is_some()) {
                Ok(tcp) => {
                    let config = configs.kernel.as_ref().expect("checked").0.clone();
                    let check = |state: &CommonState| check_alpn(state);
                    let (tx, rx) =
                        crate::ktls::client(tcp, config, server_name, ctx, check).await?;
                    return Ok::<_, NetError>((
                        Box::new(tx) as Box<dyn SendHalf>,
                        Box::new(rx) as _,
                    ));
                }
                Err(stream) => stream,
            };
            let tls = configs
                .connector
                .connect(server_name, stream)
                .await
                .map_err(|e| NetError::Handshake(failure(&e)))?;
            let (stream, conn) = tls.into_inner();
            let conn = rustls::Connection::from(conn);
            check_alpn(&conn).map_err(NetError::Handshake)?;
            let (mut tx, rx) = halves(stream, conn, ctx);
            poll_fn(|cx| tx.poll_flush(cx)).await?;
            Ok::<_, NetError>((Box::new(tx) as Box<dyn SendHalf>, Box::new(rx) as _))
        };
        let (tx, rx) = tokio::time::timeout(ctx.config.handshake_timeout, handshake)
            .await
            .map_err(|_| NetError::Handshake(HandshakeFailure::Timeout))??;
        let peer = Peer::new(name, addr);
        Ok(Session::new(peer, tx, rx))
    }

    async fn accept(
        &self,
        stream: Stream,
        addr: String,
        ctx: &Ctx,
    ) -> std::result::Result<Session, HandshakeFailure> {
        let configs = self.current();
        #[cfg(all(feature = "ktls", target_os = "linux"))]
        let stream = match crate::ktls::prepare(stream, configs.kernel.is_some()) {
            Ok(tcp) => {
                let config = configs.kernel.as_ref().expect("checked").1.clone();
                let check = |state: &CommonState| {
                    check_alpn(state)?;
                    peer_name(&configs.trust, state)
                };
                let (name, tx, rx) = crate::ktls::server(tcp, config, ctx, check).await?;
                let peer = Peer::new(name, addr);
                return Ok(Session::new(peer, Box::new(tx), Box::new(rx)));
            }
            Err(stream) => stream,
        };
        let tls = configs
            .acceptor
            .accept(stream)
            .await
            .map_err(|e| failure(&e))?;
        let (stream, conn) = tls.into_inner();
        let conn = rustls::Connection::from(conn);
        check_alpn(&conn)?;
        let name = peer_name(&configs.trust, &conn)?;
        let (mut tx, rx) = halves(stream, conn, ctx);
        poll_fn(|cx| tx.poll_flush(cx))
            .await
            .map_err(|_| HandshakeFailure::Io)?;
        let peer = Peer::new(name, addr);
        Ok(Session::new(peer, Box::new(tx), Box::new(rx)))
    }
}

/// The name of the peer that authenticated in `state`, by the trust.
fn peer_name(
    trust: &TrustState,
    state: &CommonState,
) -> std::result::Result<String, HandshakeFailure> {
    let cert = state
        .peer_certificates()
        .and_then(|c| c.first())
        .ok_or(HandshakeFailure::Certificate)?;
    let name = match trust {
        TrustState::Pinned { by_pin, .. } => {
            let pin = SpkiPin::of_cert(cert).map_err(|_| HandshakeFailure::Certificate)?;
            by_pin
                .get(&pin)
                .cloned()
                .ok_or(HandshakeFailure::Certificate)?
        }
        TrustState::Ca { names } => {
            let ee =
                webpki::EndEntityCert::try_from(cert).map_err(|_| HandshakeFailure::Certificate)?;
            let name = ee
                .valid_dns_names()
                .next()
                .ok_or(HandshakeFailure::Certificate)?
                .to_string();
            if names.as_ref().is_some_and(|n| !n.contains(&name)) {
                return Err(HandshakeFailure::Certificate);
            }
            name
        }
    };
    Ok(name)
}

// --- the endpoint ---------------------------------------------------------------------------

impl SecureEndpoint<Tls> {
    /// `name` is this node's name: in its peers' [`TlsTrust::Pinned`], or the DNS name of its
    /// certificate with [`TlsTrust::Ca`].
    pub fn new(
        name: impl Into<String>,
        tls: &TlsConfig,
        config: NetConfig,
    ) -> std::result::Result<Arc<Self>, TlsError> {
        Self::tls(name.into(), tls, config, Net::Tcp)
    }

    /// Like [`TlsEndpoint::new`](crate::TlsEndpoint), over the streams of `network` instead of
    /// TCP.
    pub fn with_network(
        name: impl Into<String>,
        tls: &TlsConfig,
        config: NetConfig,
        network: Arc<dyn Network>,
    ) -> std::result::Result<Arc<Self>, TlsError> {
        Self::tls(name.into(), tls, config, Net::Custom(network))
    }

    fn tls(
        name: String,
        tls: &TlsConfig,
        config: NetConfig,
        net: Net,
    ) -> std::result::Result<Arc<Self>, TlsError> {
        let security = Tls {
            name,
            configs: Mutex::new(Arc::new(configs(tls)?)),
        };
        Ok(SecureEndpoint::build(security, config, net))
    }

    /// The pin of this node's current key.
    pub fn pin(&self) -> SpkiPin {
        self.security().pin()
    }

    /// Replaces the identity, the trust and the provider; new sessions use them, open ones go
    /// on.
    pub fn reconfigure(&self, tls: &TlsConfig) -> std::result::Result<(), TlsError> {
        let new = Arc::new(configs(tls)?);
        let old = std::mem::replace(&mut *self.security().configs.lock(), new);
        drop(old);
        Ok(())
    }
}

fn check_alpn(state: &CommonState) -> std::result::Result<(), HandshakeFailure> {
    if state.alpn_protocol() == Some(ALPN) {
        Ok(())
    } else {
        Err(HandshakeFailure::Tls)
    }
}

/// Why a handshake failed: tokio-rustls wraps the rustls error in an `io::Error`.
fn failure(e: &io::Error) -> HandshakeFailure {
    let tls = e
        .get_ref()
        .and_then(|inner| inner.downcast_ref::<rustls::Error>());
    match tls {
        Some(e) => tls_failure(e),
        None if e.kind() == io::ErrorKind::TimedOut => HandshakeFailure::Timeout,
        None => HandshakeFailure::Io,
    }
}

/// Why a handshake failed, by the error of rustls.
pub(crate) fn tls_failure(e: &rustls::Error) -> HandshakeFailure {
    match e {
        rustls::Error::InvalidCertificate(_)
        | rustls::Error::NoCertificatesPresented
        | rustls::Error::AlertReceived(
            rustls::AlertDescription::BadCertificate
            | rustls::AlertDescription::UnknownCA
            | rustls::AlertDescription::CertificateRequired
            | rustls::AlertDescription::CertificateUnknown,
        ) => HandshakeFailure::Certificate,
        _ => HandshakeFailure::Tls,
    }
}

// --- sessions -------------------------------------------------------------------------------

/// The rustls connection of a session, shared by its halves. Its lock is held only for steps
/// that do not wait: encrypting into rustls' buffer, decrypting, and passing bytes to or from
/// the socket as far as it takes or has them without blocking.
type Shared = Arc<Mutex<rustls::Connection>>;

/// The sending half of a TLS session: messages go into rustls whole, encrypted at once, and
/// stay in its buffer until the socket took them.
struct TlsTx {
    w: WriteHalf,
    conn: Shared,
    created: Instant,
    ctx: Ctx,
    rekeyed_at: Instant,
    since_rekey: u64,
    /// The header and a small message, for one record.
    plain: Vec<u8>,
    closing: bool,
}

/// The receiving half of a TLS session: the plaintext of whole and partial messages.
struct TlsRx {
    r: ReadHalf,
    conn: Shared,
    created: Instant,
    ctx: Ctx,
    buf: BytesMut,
}

fn halves(stream: Stream, mut conn: rustls::Connection, ctx: &Ctx) -> (TlsTx, TlsRx) {
    // a message goes in whole; `max_message` bounds what it buffers
    conn.set_buffer_limit(None);
    let conn = Arc::new(Mutex::new(conn));
    let (r, w) = stream.split();
    let created = Instant::now();
    let tx = TlsTx {
        w,
        conn: conn.clone(),
        created,
        ctx: ctx.clone(),
        rekeyed_at: created,
        since_rekey: 0,
        plain: Vec::new(),
        closing: false,
    };
    let rx = TlsRx {
        r,
        conn,
        created,
        ctx: ctx.clone(),
        buf: BytesMut::new(),
    };
    (tx, rx)
}

/// A half of the socket as the blocking I/O rustls takes: `WouldBlock` where it would wait.
struct SyncIo<'a, 'b, T> {
    io: &'a mut T,
    cx: &'a mut Context<'b>,
}

fn would_block<T>(p: Poll<io::Result<T>>) -> io::Result<T> {
    match p {
        Poll::Ready(r) => r,
        Poll::Pending => Err(io::ErrorKind::WouldBlock.into()),
    }
}

impl<T: AsyncWrite + Unpin> Write for SyncIo<'_, '_, T> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        would_block(Pin::new(&mut *self.io).poll_write(self.cx, buf))
    }

    fn write_vectored(&mut self, bufs: &[io::IoSlice<'_>]) -> io::Result<usize> {
        would_block(Pin::new(&mut *self.io).poll_write_vectored(self.cx, bufs))
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl<T: AsyncRead + Unpin> Read for SyncIo<'_, '_, T> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let mut buf = ReadBuf::new(buf);
        would_block(Pin::new(&mut *self.io).poll_read(self.cx, &mut buf))?;
        Ok(buf.filled().len())
    }
}

/// A rustls error after the handshake.
fn tls_failed(e: &rustls::Error) -> NetError {
    match e {
        rustls::Error::DecryptError => NetError::Decrypt,
        _ => NetError::Protocol("tls"),
    }
}

impl SendHalf for TlsTx {
    fn start_send(&mut self, channel: u8, msg: &[u8]) -> Result<()> {
        let config = &self.ctx.config;
        if self.created.elapsed() > config.reject_after {
            return Err(NetError::Expired);
        }
        if msg.len() > config.max_message {
            return Err(NetError::TooLarge);
        }
        let len = u32::try_from(msg.len()).map_err(|_| NetError::TooLarge)?;
        let mut header = [0u8; 5];
        header[0] = channel;
        header[1..].copy_from_slice(&len.to_be_bytes());
        let small = msg.len() <= COALESCE;
        if small {
            self.plain.clear();
            self.plain.extend_from_slice(&header);
            self.plain.extend_from_slice(msg);
        }
        let rekey = self.rekeyed_at.elapsed() >= config.rekey_after
            || self.since_rekey >= config.rekey_after_messages;

        let mut conn = self.conn.lock();
        if rekey {
            // sent ahead of the next record
            conn.refresh_traffic_keys().map_err(|e| tls_failed(&e))?;
        }
        let mut w = conn.writer();
        if small {
            w.write_all(&self.plain)?;
        } else {
            w.write_all(&header)?;
            w.write_all(msg)?;
        }
        drop(conn);

        if rekey {
            self.rekeyed_at = Instant::now();
            self.since_rekey = 0;
            self.ctx.stats.rekeyed();
        }
        self.since_rekey += 1;
        Ok(())
    }

    fn poll_flush(&mut self, cx: &mut Context<'_>) -> Poll<Result<()>> {
        let mut conn = self.conn.lock();
        while conn.wants_write() {
            let mut io = SyncIo {
                io: &mut self.w,
                cx,
            };
            match conn.write_tls(&mut io) {
                Ok(0) => return Poll::Ready(Err(io::Error::from(io::ErrorKind::WriteZero).into())),
                Ok(_) => {}
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => return Poll::Pending,
                Err(e) => return Poll::Ready(Err(e.into())),
            }
        }
        drop(conn);
        Pin::new(&mut self.w).poll_flush(cx).map_err(Into::into)
    }

    fn poll_close(&mut self, cx: &mut Context<'_>) -> Poll<Result<()>> {
        if !self.closing {
            self.closing = true;
            self.conn.lock().send_close_notify();
        }
        ready!(self.poll_flush(cx))?;
        Pin::new(&mut self.w).poll_shutdown(cx).map_err(Into::into)
    }
}

impl TlsRx {
    /// Appends plaintext to `buf`: what rustls has decrypted, else what the socket has.
    fn poll_plaintext(&mut self, cx: &mut Context<'_>) -> Poll<Result<()>> {
        let mut conn = self.conn.lock();
        loop {
            let state = conn.process_new_packets().map_err(|e| tls_failed(&e))?;
            let n = state.plaintext_bytes_to_read();
            if n > 0 {
                let start = self.buf.len();
                self.buf.resize(start + n, 0);
                conn.reader().read_exact(&mut self.buf[start..])?;
                return Poll::Ready(Ok(()));
            }
            if state.peer_has_closed() {
                return Poll::Ready(Err(NetError::Closed));
            }
            let mut io = SyncIo {
                io: &mut self.r,
                cx,
            };
            match conn.read_tls(&mut io) {
                Ok(0) => return Poll::Ready(Err(NetError::Closed)),
                Ok(_) => {}
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => return Poll::Pending,
                Err(e) => return Poll::Ready(Err(e.into())),
            }
        }
    }
}

impl RecvHalf for TlsRx {
    fn poll_recv(&mut self, cx: &mut Context<'_>) -> Poll<Result<(u8, Bytes)>> {
        loop {
            if self.created.elapsed() > self.ctx.config.reject_after {
                return Poll::Ready(Err(NetError::Expired));
            }
            if self.buf.len() >= 5 {
                let len = u32::from_be_bytes(self.buf[1..5].try_into().expect("4 bytes")) as usize;
                if len > self.ctx.config.max_message {
                    return Poll::Ready(Err(NetError::TooLarge));
                }
                if self.buf.len() >= 5 + len {
                    let mut msg = self.buf.split_to(5 + len);
                    let channel = msg[0];
                    msg.advance(5);
                    return Poll::Ready(Ok((channel, msg.freeze())));
                }
                self.buf.reserve(5 + len - self.buf.len());
            }
            ready!(self.poll_plaintext(cx))?;
        }
    }
}
