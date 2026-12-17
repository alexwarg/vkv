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
use std::net::{IpAddr, Ipv6Addr};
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

/// Source addresses with a handshake bucket of their own, at most. Sources beyond them share
/// one bucket, so a flood from many addresses cannot grow the map without bound.
const MAX_SOURCES: usize = 10_000;
/// How often a full map is pruned at most: a prune looks at every entry.
const PRUNE_EVERY: Duration = Duration::from_secs(1);

/// A token bucket of handshakes.
struct Bucket {
    tokens: f64,
    at: Instant,
}

impl Bucket {
    fn full(now: Instant, burst: f64) -> Self {
        Bucket {
            tokens: burst,
            at: now,
        }
    }

    /// The tokens at `now`, at most `burst`.
    fn tokens_at(&self, now: Instant, burst: f64, rate: f64) -> f64 {
        (self.tokens + now.saturating_duration_since(self.at).as_secs_f64() * rate).min(burst)
    }

    fn take(&mut self, now: Instant, burst: f64, rate: f64) -> bool {
        self.tokens = self.tokens_at(now, burst, rate);
        self.at = now;
        if self.tokens >= 1.0 {
            self.tokens -= 1.0;
            true
        } else {
            false
        }
    }
}

/// What handshakes are counted against: an IPv4 address, or the /64 of an IPv6 address, as a
/// single host usually has a whole /64 to send from.
fn source(ip: IpAddr) -> IpAddr {
    match ip {
        IpAddr::V4(_) => ip,
        IpAddr::V6(v6) => match v6.to_ipv4_mapped() {
            Some(v4) => IpAddr::V4(v4),
            None => IpAddr::V6(Ipv6Addr::from_bits(v6.to_bits() & !u128::from(u64::MAX))),
        },
    }
}

/// The handshake rate limit: a token bucket per source ([`source`]), for at most
/// [`MAX_SOURCES`] sources; new sources beyond them share the overflow bucket until a prune
/// makes room.
struct Buckets {
    by_source: HashMap<IpAddr, Bucket>,
    overflow: Bucket,
    pruned_at: Instant,
}

impl Buckets {
    fn new(now: Instant, burst: u32) -> Self {
        Buckets {
            by_source: HashMap::new(),
            overflow: Bucket::full(now, f64::from(burst)),
            pruned_at: now,
        }
    }

    /// Takes a handshake from the bucket of `ip`'s source at `now`; `false` if it is empty.
    fn allow(&mut self, ip: IpAddr, now: Instant, burst: u32, per_sec: u32) -> bool {
        let (burst, rate) = (f64::from(burst), f64::from(per_sec));
        let src = source(ip);
        let known = self.by_source.contains_key(&src);
        if !known
            && self.by_source.len() >= MAX_SOURCES
            && now.saturating_duration_since(self.pruned_at) >= PRUNE_EVERY
        {
            // a bucket that is full again is the same as no bucket
            self.by_source
                .retain(|_, b| b.tokens_at(now, burst, rate) < burst);
            self.pruned_at = now;
        }
        let bucket = if known || self.by_source.len() < MAX_SOURCES {
            self.by_source
                .entry(src)
                .or_insert_with(|| Bucket::full(now, burst))
        } else {
            &mut self.overflow
        };
        bucket.take(now, burst, rate)
    }
}

/// A node's transport over a security layer `S`: [`NoiseEndpoint`](crate::NoiseEndpoint)
/// (feature `noise`) or [`TlsEndpoint`](crate::TlsEndpoint) (feature `tls`). Used directly, or
/// as an `Arc<dyn Transport>`.
pub struct SecureEndpoint<S> {
    security: Arc<S>,
    net: Net,
    ctx: Ctx,
    buckets: Arc<Mutex<Buckets>>,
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
            buckets: Arc::new(Mutex::new(Buckets::new(
                Instant::now(),
                config.handshake_burst,
            ))),
            ctx: Ctx {
                config: Arc::new(config),
                stats: Arc::new(NetStats::default()),
            },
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
    buckets: Arc<Mutex<Buckets>>,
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
        let config = &self.ctx.config;
        self.buckets.lock().allow(
            ip,
            Instant::now(),
            config.handshake_burst,
            config.handshakes_per_sec,
        )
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

#[cfg(test)]
mod tests {
    use super::*;

    fn ip(s: &str) -> IpAddr {
        s.parse().unwrap()
    }

    #[test]
    fn ipv6_counts_per_64() {
        assert_eq!(source(ip("2001:db8:1:2:aaaa::1")), ip("2001:db8:1:2::"));
        assert_eq!(
            source(ip("2001:db8:1:2:ffff:ffff:ffff:ffff")),
            ip("2001:db8:1:2::")
        );
        assert_ne!(source(ip("2001:db8:1:3::1")), ip("2001:db8:1:2::"));
        assert_eq!(source(ip("::ffff:10.0.0.1")), ip("10.0.0.1"));
        assert_eq!(source(ip("10.0.0.1")), ip("10.0.0.1"));

        // addresses of one /64 share a bucket
        let now = Instant::now();
        let mut b = Buckets::new(now, 3);
        let allowed = (0..10u16)
            .filter(|i| b.allow(ip(&format!("2001:db8::{i:x}")), now, 3, 1))
            .count();
        assert_eq!(allowed, 3);
        assert_eq!(b.by_source.len(), 1);
    }

    #[test]
    fn the_map_stays_bounded() {
        let t0 = Instant::now();
        let mut b = Buckets::new(t0, 2);
        let v4 = |i: usize| IpAddr::from(u32::try_from(i).unwrap().to_be_bytes());
        for i in 0..MAX_SOURCES {
            assert!(b.allow(v4(i), t0, 2, 1));
        }
        assert_eq!(b.by_source.len(), MAX_SOURCES);
        // new sources share the overflow bucket: its burst, then nothing
        let extra = (0..100)
            .filter(|i| b.allow(v4(MAX_SOURCES + i), t0, 2, 1))
            .count();
        assert_eq!(extra, 2);
        assert_eq!(b.by_source.len(), MAX_SOURCES);
        // known sources keep their own bucket
        assert!(b.allow(v4(0), t0, 2, 1));
        assert!(!b.allow(v4(0), t0, 2, 1));

        // once their buckets are full again, a prune drops them: room for new sources
        let later = t0 + Duration::from_secs(5);
        assert!(b.allow(v4(MAX_SOURCES + 1000), later, 2, 1));
        assert_eq!(b.by_source.len(), 1);
        // no second prune within PRUNE_EVERY
        assert_eq!(b.pruned_at, later);
    }
}
