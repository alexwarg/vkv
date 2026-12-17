//! # vkv-net
//!
//! The node-to-node transport of vkv: authenticated, encrypted sessions between named nodes,
//! with messages on numbered channels. Two built-in security layers, each behind a feature:
//!
//! **Noise** (feature `noise`, default): `Noise_IKpsk2_25519_ChaChaPoly_BLAKE2s`,
//! [`NoiseEndpoint`] (also [`Endpoint`]).
//!
//! - Every node has a static X25519 key pair ([`PrivateKey`], [`PublicKey`]).
//! - Peers are an allowlist of public keys ([`PeerConfig`]). A connection from an unknown key
//!   is dropped after the first handshake message, without a reply and before anything else is
//!   buffered.
//! - The name a peer claims in the handshake must belong to the key it authenticated with.
//! - An optional pre-shared key ([`Psk`]), per peer or as a default, is mixed in at `psk2`.
//!   Without one, the all-zero PSK is used.
//! - Handshake replay protection by a strictly increasing timestamp per initiator key.
//! - Messages are fragmented into Noise messages.
//! - With the feature `noise-aws`, `ChaChaPoly` runs on aws-lc-rs instead of the
//!   `chacha20poly1305` crate: the same bytes on the wire, about 1.7 times less CPU for the
//!   cipher with large messages and 7 times less with small ones.
//!
//! **TLS** (feature `tls`): mutual TLS 1.3 with rustls, [`TlsEndpoint`]. The crypto provider is
//! the application's choice: one given to the endpoint ([`TlsConfig::provider`]), else the
//! process default the application installed ([`CryptoProvider::install_default`]), else
//! aws-lc-rs, built in with the feature `tls-aws`.
//!
//! - Certificates on both sides ([`TlsIdentity`]); peers trusted by pinned public keys or by
//!   CAs with the peer's name in its certificate ([`TlsTrust`]); no session resumption.
//! - For environments that require TLS, or that already have a PKI.
//! - Kernel TLS (feature `ktls`, Linux 6.14 or later with the `tls` module): after the
//!   handshake, sessions over TCP leave encryption and decryption to the kernel; where it
//!   cannot, they stay in userspace ([`TlsConfig::ktls`], [`TransportStatus::ktls_sessions`]).
//!
//! Both:
//!
//! - Per-IP handshake rate limiting, a cap on concurrent handshakes, a handshake timeout.
//! - Rekeying of the traffic keys by time and message count (Noise in band, TLS 1.3
//!   `KeyUpdate`), and a maximum session age after which a new handshake is needed.
//! - Messages up to `max_message` bytes on numbered channels ([`NetConfig`]).
//! - Over TCP, or over the byte streams of the application ([`Network`], e.g. Unix sockets or
//!   a proxy; [`MemNetwork`] connects endpoints in one process).
//! - Cancel-safe sessions: a `send` or `recv` that is cancelled, e.g. by a timeout, never cuts
//!   a frame; the session goes on.
//!
//! The code is in layers: the byte streams between nodes (`stream`), the security on top
//! (`noise` or `tls`: handshake, encryption, rekeying, the sessions' framing), and the sessions
//! (`session`): two poll-based halves, [`SendHalf`] and [`RecvHalf`]. A [`SecureEndpoint`] ties
//! a network and a security layer together and limits the handshakes (`endpoint`).
//!
//! Users of the transport take an `Arc<dyn Transport>`: an endpoint of this crate, or a
//! [`Transport`] of the application that brings its own authenticated sessions.

// without Noise and TLS only transports of the application remain: the shared parts of the
// built-in ones (handshake limits, networks) are unused
#![cfg_attr(
    not(any(feature = "noise", feature = "tls")),
    expect(dead_code, reason = "only transports of the application")
)]

mod config;
mod endpoint;
mod error;
#[cfg(feature = "noise")]
mod keys;
#[cfg(all(feature = "ktls", target_os = "linux"))]
mod ktls;
mod mem;
#[cfg(feature = "noise")]
mod noise;
#[cfg(feature = "noise")]
mod noise_cipher;
mod session;
mod stats;
mod stream;
#[cfg(feature = "tls")]
mod tls;
mod transport;

pub use config::NetConfig;
pub use endpoint::{Listener, SecureEndpoint};
pub use error::{HandshakeFailure, NetError};
#[cfg(feature = "noise")]
pub use keys::{KeyError, PrivateKey, Psk, PublicKey};
pub use mem::MemNetwork;
#[cfg(feature = "noise")]
pub use noise::{Noise, PeerConfig};
/// The crypto provider of [`TlsConfig::provider`] (rustls'), e.g. ring or a FIPS build.
#[cfg(feature = "tls")]
pub use rustls::crypto::CryptoProvider;
/// The certificate and key types of [`TlsIdentity`] and [`TlsTrust`] (TLS features).
#[cfg(feature = "tls")]
pub use rustls_pki_types::{CertificateDer, PrivateKeyDer};
pub use session::{MsgBuf, Peer, Receiver, RecvHalf, SendHalf, Sender, Session};
pub use stats::NetStats;
pub use stream::{Accepted, Acceptor, AsyncStream, BoxFuture, BoxStream, Network};
#[cfg(feature = "tls")]
pub use tls::{SpkiPin, Tls, TlsConfig, TlsError, TlsIdentity, TlsPeer, TlsTrust};
pub use transport::{Transport, TransportStatus};

/// The endpoint with the Noise security layer.
#[cfg(feature = "noise")]
pub type NoiseEndpoint = SecureEndpoint<Noise>;

/// The Noise endpoint, by its name from before the security layers were pluggable.
#[cfg(feature = "noise")]
pub type Endpoint = NoiseEndpoint;

/// The endpoint with the TLS security layer.
#[cfg(feature = "tls")]
pub type TlsEndpoint = SecureEndpoint<Tls>;
