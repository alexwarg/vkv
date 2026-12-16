//! # vkv-net
//!
//! The node-to-node transport of vkv: the Noise handshake
//! `Noise_IKpsk2_25519_ChaChaPoly_BLAKE2s`, over TCP or over the byte streams of the
//! application ([`Network`], [`Endpoint::with_network`]).
//!
//! - Every node has a static X25519 key pair ([`PrivateKey`], [`PublicKey`]).
//! - Peers are an allowlist of public keys ([`PeerConfig`]). A connection from an unknown key
//!   is dropped after the first handshake message, without a reply and before anything else is
//!   buffered.
//! - The name a peer claims in the handshake must belong to the key it authenticated with.
//! - An optional pre-shared key ([`Psk`]), per peer or as a default, is mixed in at `psk2`.
//!   Without one, the all-zero PSK is used.
//! - Handshake replay protection by a strictly increasing timestamp per initiator key.
//! - Per-IP handshake rate limiting, a cap on concurrent handshakes, a handshake timeout.
//! - In-band rekeying of the transport keys (by time and message count), and a maximum session
//!   age after which the session is closed and a new handshake (with fresh ephemeral keys) is
//!   needed.
//! - Messages up to `max_message` bytes on numbered channels, fragmented into Noise messages.
//!
//! The code is in layers: the byte streams between nodes (`stream`: TCP, or a [`Network`] of
//! the application such as [`MemNetwork`]), the security on top
//! (`noise`: handshake, encrypted frames, rekeying), and the sessions with their messages and
//! limits (`session`). The [`Endpoint`] ties them together and limits the handshakes.

mod config;
mod endpoint;
mod error;
mod keys;
mod mem;
mod noise;
mod session;
mod stats;
mod stream;

pub use config::NetConfig;
pub use endpoint::{Endpoint, Listener};
pub use error::{HandshakeFailure, NetError};
pub use keys::{KeyError, PrivateKey, Psk, PublicKey};
pub use mem::MemNetwork;
pub use noise::PeerConfig;
pub use session::{Peer, Receiver, Sender, Session};
pub use stats::NetStats;
pub use stream::{Accepted, Acceptor, AsyncStream, BoxFuture, BoxStream, Network};
