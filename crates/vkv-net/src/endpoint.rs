//! The endpoint: a node's transport. It opens and accepts streams (layer 1), runs the handshake
//! of the security layer (layer 2) under the handshake limits, and hands out sessions (layer 3).

use crate::config::NetConfig;
use crate::error::{HandshakeFailure, NetError, Result};
use crate::keys::{PrivateKey, Psk, PublicKey};
use crate::noise::{MAX_NAME, NoiseIdentity, PeerConfig};
use crate::session::{Peer, Session};
use crate::stats::NetStats;
use crate::stream::{self, Acceptor};
use parking_lot::Mutex;
use std::collections::HashMap;
use std::fmt;
use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};
use tokio::sync::{Semaphore, mpsc};
use tracing::{debug, warn};

struct Bucket {
    tokens: f64,
    at: Instant,
}

/// A node's transport: its identity, the allowed peers, and the shared state of handshakes.
pub struct Endpoint {
    noise: NoiseIdentity,
    config: Arc<NetConfig>,
    buckets: Mutex<HashMap<IpAddr, Bucket>>,
    handshakes: Arc<Semaphore>,
    stats: Arc<NetStats>,
}

// the secret key and the runtime state stay out of the output
impl fmt::Debug for Endpoint {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Endpoint")
            .field("name", &self.name())
            .field("key", &self.public_key())
            .finish()
    }
}

impl Endpoint {
    /// `name` is this node's name, as the peers have it in their [`PeerConfig`].
    ///
    /// # Panics
    ///
    /// If `name` is longer than 255 bytes.
    pub fn new(
        name: impl Into<String>,
        key: PrivateKey,
        default_psk: Option<Psk>,
        peers: Vec<PeerConfig>,
        config: NetConfig,
    ) -> Arc<Self> {
        let name = name.into();
        assert!(name.len() <= MAX_NAME, "node names are at most 255 bytes");
        Arc::new(Self {
            noise: NoiseIdentity::new(name, key, default_psk, peers),
            handshakes: Arc::new(Semaphore::new(config.max_concurrent_handshakes)),
            config: Arc::new(config),
            buckets: Mutex::new(HashMap::new()),
            stats: Arc::new(NetStats::default()),
        })
    }

    pub fn name(&self) -> &str {
        self.noise.name()
    }

    pub fn public_key(&self) -> PublicKey {
        self.noise.public_key()
    }

    pub fn stats(&self) -> &NetStats {
        &self.stats
    }

    /// Replaces the local key pair; new sessions use it. Peers must list the new public key.
    pub fn rotate_key(&self, key: PrivateKey) {
        self.noise.rotate_key(key);
    }

    pub fn set_peers(&self, peers: Vec<PeerConfig>) {
        self.noise.set_peers(peers);
    }

    pub fn add_peer(&self, peer: PeerConfig) {
        self.noise.add_peer(peer);
    }

    pub fn remove_peer(&self, name: &str) {
        self.noise.remove_peer(name);
    }

    pub fn peers(&self) -> Vec<PeerConfig> {
        self.noise.peers()
    }

    /// Connects to the peer called `name` at `addr`, trying each of its keys.
    pub async fn connect(&self, addr: SocketAddr, name: &str) -> Result<Session> {
        let peer = self
            .noise
            .peer(name)
            .ok_or_else(|| NetError::UnknownPeer(name.to_string()))?;
        let mut last_err = NetError::UnknownPeer(name.to_string());
        for key in &peer.keys {
            match tokio::time::timeout(
                self.config.handshake_timeout,
                self.initiate(addr, &peer, key),
            )
            .await
            {
                Ok(Ok(s)) => return Ok(s),
                Ok(Err(e)) => last_err = e,
                Err(_) => last_err = NetError::Handshake(HandshakeFailure::Timeout),
            }
        }
        Err(last_err)
    }

    async fn initiate(
        &self,
        addr: SocketAddr,
        peer: &PeerConfig,
        key: &PublicKey,
    ) -> Result<Session> {
        let stream = stream::connect(addr).await?;
        let (writer, reader) = self.noise.initiate(stream, peer, key).await?;
        self.stats.sessions_opened.fetch_add(1, Ordering::Relaxed);
        let peer = Peer {
            name: peer.name.clone(),
            key: *key,
            addr,
        };
        Ok(Session::new(
            peer,
            writer,
            reader,
            &self.config,
            &self.stats,
        ))
    }

    fn allow_handshake(&self, ip: IpAddr) -> bool {
        let mut buckets = self.buckets.lock();
        let now = Instant::now();
        if buckets.len() > 10_000 {
            buckets.retain(|_, b| now.duration_since(b.at) < Duration::from_secs(60));
        }
        let burst = f64::from(self.config.handshake_burst);
        let b = buckets.entry(ip).or_insert(Bucket {
            tokens: burst,
            at: now,
        });
        b.tokens = (b.tokens
            + now.duration_since(b.at).as_secs_f64() * f64::from(self.config.handshakes_per_sec))
        .min(burst);
        b.at = now;
        if b.tokens >= 1.0 {
            b.tokens -= 1.0;
            true
        } else {
            false
        }
    }

    /// Listens on `addr`. Handshakes run concurrently; only authenticated sessions come out.
    pub async fn listen(self: &Arc<Self>, addr: SocketAddr) -> Result<Listener> {
        let acceptor = Acceptor::bind(addr).await?;
        let local_addr = acceptor.local_addr()?;
        let (tx, rx) = mpsc::channel(64);
        let this = self.clone();
        let task = tokio::spawn(async move {
            loop {
                let (stream, peer_addr) = match acceptor.accept().await {
                    Ok(x) => x,
                    Err(e) => {
                        warn!(error = %e, "accept failed");
                        tokio::time::sleep(Duration::from_millis(50)).await;
                        continue;
                    }
                };
                if !this.allow_handshake(peer_addr.ip()) {
                    this.stats.fail(HandshakeFailure::RateLimited);
                    continue; // dropped: closes the connection
                }
                let Ok(permit) = this.handshakes.clone().try_acquire_owned() else {
                    this.stats.fail(HandshakeFailure::RateLimited);
                    continue;
                };
                let (this, tx) = (this.clone(), tx.clone());
                tokio::spawn(async move {
                    let _permit = permit;
                    let result = tokio::time::timeout(
                        this.config.handshake_timeout,
                        this.noise.respond(stream),
                    )
                    .await
                    .unwrap_or(Err(HandshakeFailure::Timeout));
                    match result {
                        Ok((name, key, writer, reader)) => {
                            this.stats.sessions_opened.fetch_add(1, Ordering::Relaxed);
                            let peer = Peer {
                                name,
                                key,
                                addr: peer_addr,
                            };
                            let session =
                                Session::new(peer, writer, reader, &this.config, &this.stats);
                            tx.send(session).await.ok();
                        }
                        Err(reason) => {
                            debug!(%peer_addr, reason = reason.as_str(), "handshake rejected");
                            this.stats.fail(reason);
                        }
                    }
                });
            }
        });
        Ok(Listener {
            local_addr,
            rx,
            task,
        })
    }
}

/// Accepted, authenticated sessions.
pub struct Listener {
    local_addr: SocketAddr,
    rx: mpsc::Receiver<Session>,
    task: tokio::task::JoinHandle<()>,
}

impl Listener {
    pub fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    /// The next authenticated session. `None` once the listener stopped.
    pub async fn accept(&mut self) -> Option<Session> {
        self.rx.recv().await
    }
}

impl Drop for Listener {
    fn drop(&mut self) {
        self.task.abort();
    }
}
