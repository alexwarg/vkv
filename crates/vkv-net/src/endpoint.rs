//! The endpoint: a node's transport, made of a network (layer 1) and a security layer
//! (layer 2). It opens and accepts streams, runs the security layer's handshake under the
//! handshake limits, and hands out sessions (layer 3).

use crate::config::NetConfig;
use crate::error::{HandshakeFailure, Result};
use crate::session::Session;
use crate::stats::NetStats;
use crate::stream::{BoxFuture, Net, Stream};
use crate::transport::{Transport, TransportStatus};
use parking_lot::Mutex;
use std::collections::HashMap;
use std::fmt;
use std::net::IpAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{Semaphore, mpsc};
use tracing::{debug, warn};

/// What the halves of a session share with their endpoint.
#[derive(Clone)]
pub(crate) struct Ctx {
    pub(crate) config: Arc<NetConfig>,
    pub(crate) stats: Arc<NetStats>,
}

mod sealed {
    use super::{Ctx, HandshakeFailure, Net, Result, Session, Stream};
    use std::future::Future;

    /// A security layer: the handshake, then the halves of the session, which own their I/O
    /// from then on.
    pub(crate) trait Security: Send + Sync + 'static {
        /// This node's name, the one its peers know it by.
        fn name(&self) -> &str;

        /// `noise`, ...
        fn kind(&self) -> &'static str;

        /// A fingerprint of this node's identity, e.g. of its public key.
        fn identity(&self) -> Option<String>;

        /// Connects to the peer called `peer` at `addr` over `net`, within the handshake
        /// timeout of `ctx`.
        fn connect(
            &self,
            net: &Net,
            addr: &str,
            peer: &str,
            ctx: &Ctx,
        ) -> impl Future<Output = Result<Session>> + Send;

        /// The responder's handshake on a stream accepted from `addr`.
        fn accept(
            &self,
            stream: Stream,
            addr: String,
            ctx: &Ctx,
        ) -> impl Future<Output = Result<Session, HandshakeFailure>> + Send;
    }
}

pub(crate) use sealed::Security;

struct Bucket {
    tokens: f64,
    at: Instant,
}

/// A node's transport over a security layer `S`: [`NoiseEndpoint`](crate::NoiseEndpoint)
/// (feature `noise`) or [`TlsEndpoint`](crate::TlsEndpoint) (feature `tls`). Used directly, or
/// as an `Arc<dyn Transport>`.
pub struct SecureEndpoint<S> {
    security: Arc<S>,
    net: Net,
    ctx: Ctx,
    buckets: Arc<Mutex<HashMap<IpAddr, Bucket>>>,
    handshakes: Arc<Semaphore>,
}

// the keys and the runtime state stay out of the output
impl<S: Security> fmt::Debug for SecureEndpoint<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Endpoint")
            .field("kind", &self.security.kind())
            .field("name", &self.security.name())
            .field("identity", &self.security.identity())
            .finish_non_exhaustive()
    }
}

#[expect(
    private_bounds,
    reason = "the security layers are this crate's; applications bring a whole Transport"
)]
impl<S: Security> SecureEndpoint<S> {
    pub(crate) fn build(security: S, config: NetConfig, net: Net) -> Arc<Self> {
        Arc::new(Self {
            security: Arc::new(security),
            net,
            handshakes: Arc::new(Semaphore::new(config.max_concurrent_handshakes)),
            ctx: Ctx {
                config: Arc::new(config),
                stats: Arc::new(NetStats::default()),
            },
            buckets: Arc::new(Mutex::new(HashMap::new())),
        })
    }

    pub fn name(&self) -> &str {
        self.security.name()
    }

    pub fn stats(&self) -> &NetStats {
        &self.ctx.stats
    }

    /// Counters and identity, for a node's status and health.
    pub fn status(&self) -> TransportStatus {
        let security = &self.security;
        self.ctx.stats.status(security.kind(), security.identity())
    }

    /// The security layer, for the methods of its endpoint type.
    pub(crate) fn security(&self) -> &S {
        &self.security
    }

    /// Connects to the peer called `name` at `addr`, in the form of the network (`host:port`
    /// for TCP).
    pub async fn connect(&self, addr: impl fmt::Display, name: &str) -> Result<Session> {
        let session = self
            .security
            .connect(&self.net, &addr.to_string(), name, &self.ctx)
            .await?;
        self.ctx.stats.opened();
        Ok(session)
    }

    /// Listens on `addr`, in the form of the network: `host:port` for TCP, port 0 for any.
    /// Handshakes run concurrently, under the rate limit per IP and the cap on concurrent
    /// handshakes; only authenticated sessions come out.
    pub async fn listen(&self, addr: impl fmt::Display) -> Result<Listener> {
        let mut incoming = self.net.bind(&addr.to_string()).await?;
        let local_addr = incoming.local_addr()?;
        let (tx, rx) = mpsc::channel(64);
        let gate = Gate {
            security: self.security.clone(),
            ctx: self.ctx.clone(),
            buckets: self.buckets.clone(),
            handshakes: self.handshakes.clone(),
        };
        let task = tokio::spawn(async move {
            loop {
                let (stream, peer_addr, ip) = match incoming.accept().await {
                    Ok(Some(x)) => x,
                    Ok(None) => return, // closed for good: `Listener::accept` ends with `None`
                    Err(e) => {
                        warn!(error = %e, "accept failed");
                        tokio::time::sleep(Duration::from_millis(50)).await;
                        continue;
                    }
                };
                // streams without an IP, e.g. in memory, only count against the cap below
                if ip.is_some_and(|ip| !gate.allow_handshake(ip)) {
                    gate.ctx.stats.fail(HandshakeFailure::RateLimited);
                    continue; // dropped: closes the connection
                }
                let Ok(permit) = gate.handshakes.clone().try_acquire_owned() else {
                    gate.ctx.stats.fail(HandshakeFailure::RateLimited);
                    continue;
                };
                let (gate, tx) = (gate.clone(), tx.clone());
                tokio::spawn(async move {
                    let _permit = permit;
                    let handshake = gate.security.accept(stream, peer_addr.clone(), &gate.ctx);
                    let result = tokio::time::timeout(gate.ctx.config.handshake_timeout, handshake)
                        .await
                        .unwrap_or(Err(HandshakeFailure::Timeout));
                    match result {
                        Ok(session) => {
                            gate.ctx.stats.opened();
                            tx.send(session).await.ok();
                        }
                        Err(reason) => {
                            debug!(%peer_addr, reason = reason.as_str(), "handshake rejected");
                            gate.ctx.stats.fail(reason);
                        }
                    }
                });
            }
        });
        Ok(Listener {
            local_addr,
            rx,
            task: Some(task),
        })
    }
}

impl<S: Security> Transport for SecureEndpoint<S> {
    fn name(&self) -> &str {
        self.security.name()
    }

    fn connect<'a>(&'a self, addr: &'a str, peer: &'a str) -> BoxFuture<'a, Result<Session>> {
        Box::pin(SecureEndpoint::connect(self, addr, peer))
    }

    fn listen<'a>(&'a self, addr: &'a str) -> BoxFuture<'a, Result<Listener>> {
        Box::pin(SecureEndpoint::listen(self, addr))
    }

    fn status(&self) -> TransportStatus {
        SecureEndpoint::status(self)
    }
}

/// What the accept loop of a listener shares with its endpoint: the security layer and the
/// handshake limits.
struct Gate<S> {
    security: Arc<S>,
    ctx: Ctx,
    buckets: Arc<Mutex<HashMap<IpAddr, Bucket>>>,
    handshakes: Arc<Semaphore>,
}

impl<S> Clone for Gate<S> {
    fn clone(&self) -> Self {
        Self {
            security: self.security.clone(),
            ctx: self.ctx.clone(),
            buckets: self.buckets.clone(),
            handshakes: self.handshakes.clone(),
        }
    }
}

impl<S> Gate<S> {
    fn allow_handshake(&self, ip: IpAddr) -> bool {
        let mut buckets = self.buckets.lock();
        let now = Instant::now();
        if buckets.len() > 10_000 {
            buckets.retain(|_, b| now.duration_since(b.at) < Duration::from_secs(60));
        }
        let config = &self.ctx.config;
        let burst = f64::from(config.handshake_burst);
        let b = buckets.entry(ip).or_insert(Bucket {
            tokens: burst,
            at: now,
        });
        b.tokens = (b.tokens
            + now.duration_since(b.at).as_secs_f64() * f64::from(config.handshakes_per_sec))
        .min(burst);
        b.at = now;
        if b.tokens >= 1.0 {
            b.tokens -= 1.0;
            true
        } else {
            false
        }
    }
}

/// Accepted, authenticated sessions.
pub struct Listener {
    local_addr: String,
    rx: mpsc::Receiver<Session>,
    task: Option<tokio::task::JoinHandle<()>>,
}

impl Listener {
    /// A listener of a [`Transport`] of the application: its sessions come from `rx`, and it
    /// ends when all senders are dropped.
    pub fn new(local_addr: impl Into<String>, rx: mpsc::Receiver<Session>) -> Self {
        Self {
            local_addr: local_addr.into(),
            rx,
            task: None,
        }
    }

    /// The address it listens on, e.g. with the port the system chose.
    pub fn local_addr(&self) -> &str {
        &self.local_addr
    }

    /// The next authenticated session. `None` once the listener stopped.
    pub async fn accept(&mut self) -> Option<Session> {
        self.rx.recv().await
    }
}

impl Drop for Listener {
    fn drop(&mut self) {
        if let Some(task) = &self.task {
            task.abort();
        }
    }
}
