//! The transport as its users see it: sessions to and from named peers. vkv-raft, vkv-mm and
//! vkv take an `Arc<dyn Transport>`: an endpoint of this crate, or a transport of the
//! application.

use crate::endpoint::Listener;
use crate::error::Result;
use crate::session::Session;
use crate::stream::BoxFuture;

/// A node's transport: authenticated sessions to and from named peers.
///
/// The endpoints of this crate implement it ([`SecureEndpoint`](crate::SecureEndpoint)), and so
/// can an application, e.g. over QUIC or connections it authenticates itself: its sessions are
/// made with [`Session::new`] from its own [`SendHalf`](crate::SendHalf) and
/// [`RecvHalf`](crate::RecvHalf), its listeners with [`Listener::new`].
///
/// `connect` and `listen` box their futures: once per session or listener, not per message.
pub trait Transport: Send + Sync + 'static {
    /// This node's name, the one its peers know it by.
    fn name(&self) -> &str;

    /// Connects to the peer called `peer` at `addr`, in the form of the transport's network
    /// (`host:port` for TCP).
    fn connect<'a>(&'a self, addr: &'a str, peer: &'a str) -> BoxFuture<'a, Result<Session>>;

    /// Listens on `addr`; only authenticated sessions come out.
    fn listen<'a>(&'a self, addr: &'a str) -> BoxFuture<'a, Result<Listener>>;

    /// Counters and identity, for a node's status and health.
    fn status(&self) -> TransportStatus;
}

/// What a node's status and health report about its transport.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TransportStatus {
    /// `noise`, or what a transport of the application calls itself.
    pub kind: String,
    /// A fingerprint of this node's identity, e.g. of its public key.
    pub identity: Option<String>,
    /// Authenticated sessions opened.
    pub sessions_opened: u64,
    /// Rekeys of sessions.
    pub rekeys: u64,
    /// Sessions of `sessions_opened` that run on kernel TLS (feature `ktls`).
    pub ktls_sessions: u64,
    /// `(reason, count)` of rejected or failed handshakes.
    pub handshake_failures: Vec<(String, u64)>,
}
