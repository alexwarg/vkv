//! Runs an [`Engine`] over `vkv-net`: one listener for the peers' out links (my in links), one
//! reconnecting task per peer for my out link, and a poll loop.

use crate::engine::{Dir, Engine, MmStatus, PeerId};
use crate::msg::Msg;
use parking_lot::Mutex;
use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;
use tokio::sync::{Notify, mpsc};
use tokio::task::JoinHandle;
use tracing::{debug, info, warn};
use vkv_core::Effect;
use vkv_net::{Endpoint, Listener, Session};

/// The `vkv-net` channel multi-master messages use.
pub const MM_CHANNEL: u8 = 2;

/// Where to reach a peer.
#[derive(Debug, Clone)]
pub struct PeerAddr {
    pub name: PeerId,
    pub addr: SocketAddr,
}

struct LinkHandle {
    generation: u64,
    tx: mpsc::UnboundedSender<Msg>,
    close: Arc<Notify>,
}

/// A running multi-master node.
pub struct Driver {
    engine: Mutex<Engine>,
    endpoint: Arc<Endpoint>,
    links: Mutex<HashMap<(PeerId, Dir), LinkHandle>>,
    generation: AtomicU64,
    wake: Notify,
    tasks: Mutex<Vec<JoinHandle<()>>>,
    peer_tasks: Mutex<HashMap<PeerId, JoinHandle<()>>>,
    listen_addr: SocketAddr,
    poll_interval: Duration,
}

impl Driver {
    /// Listens on `listen` and connects to every peer. The engine's peers must match `peers`.
    pub async fn start(
        engine: Engine,
        endpoint: Arc<Endpoint>,
        listen: SocketAddr,
        peers: Vec<PeerAddr>,
    ) -> std::io::Result<Arc<Self>> {
        let listener = endpoint
            .listen(listen)
            .await
            .map_err(|e| std::io::Error::other(e.to_string()))?;
        let driver = Arc::new(Driver {
            engine: Mutex::new(engine),
            endpoint,
            links: Mutex::new(HashMap::new()),
            generation: AtomicU64::new(0),
            wake: Notify::new(),
            tasks: Mutex::new(Vec::new()),
            peer_tasks: Mutex::new(HashMap::new()),
            listen_addr: listener.local_addr(),
            poll_interval: Duration::from_millis(10),
        });
        let accept = tokio::spawn(Self::accept_loop(Arc::downgrade(&driver), listener));
        let poll = tokio::spawn(Self::poll_loop(Arc::downgrade(&driver)));
        driver.tasks.lock().extend([accept, poll]);
        for p in peers {
            driver.spawn_peer(p);
        }
        info!(listen = %driver.listen_addr, "multi-master started");
        Ok(driver)
    }

    pub fn listen_addr(&self) -> SocketAddr {
        self.listen_addr
    }

    /// Replicates the effects of a local write.
    pub fn submit(&self, effects: Vec<Effect>) {
        if effects.is_empty() {
            return;
        }
        self.engine.lock().submit(effects);
        self.wake.notify_one();
    }

    /// Waits until `n` peers acked everything in my log now (`wait_remote`).
    pub async fn wait_acked(&self, n: usize, timeout: Duration) -> bool {
        let target = self.status().log_end;
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            let acked = {
                let e = self.engine.lock();
                e.config()
                    .peers
                    .iter()
                    .filter(|p| e.acked_through(p, target))
                    .count()
            };
            if acked >= n {
                return true;
            }
            if tokio::time::Instant::now() >= deadline {
                return false;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    pub fn status(&self) -> MmStatus {
        self.engine.lock().status()
    }

    /// Runs `f` on the engine (tests, admin).
    pub fn with_engine<T>(&self, f: impl FnOnce(&mut Engine) -> T) -> T {
        let r = f(&mut self.engine.lock());
        self.route();
        r
    }

    /// Adds a peer at runtime (the transport must know its key too).
    pub fn add_peer(self: &Arc<Self>, peer: PeerAddr) {
        self.engine.lock().add_peer(peer.name.clone());
        self.spawn_peer(peer);
    }

    pub fn remove_peer(&self, name: &str) {
        if let Some(t) = self.peer_tasks.lock().remove(name) {
            t.abort();
        }
        for dir in [Dir::Out, Dir::In] {
            if let Some(l) = self.links.lock().remove(&(name.to_string(), dir)) {
                l.close.notify_one();
            }
        }
        self.engine.lock().remove_peer(name);
    }

    pub fn shutdown(&self) {
        for t in self.tasks.lock().drain(..) {
            t.abort();
        }
        for (_, t) in self.peer_tasks.lock().drain() {
            t.abort();
        }
        for (_, l) in self.links.lock().drain() {
            l.close.notify_one();
        }
    }

    fn spawn_peer(self: &Arc<Self>, peer: PeerAddr) {
        let task = tokio::spawn(Self::connect_loop(Arc::downgrade(self), peer.clone()));
        if let Some(old) = self.peer_tasks.lock().insert(peer.name, task) {
            old.abort();
        }
    }

    /// Sends what the engine wants sent, closes what it wants closed.
    fn route(&self) {
        let (out, closes) = {
            let mut e = self.engine.lock();
            (e.drain(), e.drain_closes())
        };
        let links = self.links.lock();
        for (peer, dir, msg) in out {
            if let Some(l) = links.get(&(peer, dir)) {
                l.tx.send(msg).ok();
            }
        }
        for key in closes {
            if let Some(l) = links.get(&key) {
                l.close.notify_one();
            }
        }
    }

    async fn poll_loop(this: std::sync::Weak<Self>) {
        loop {
            let Some(d) = this.upgrade() else { return };
            let interval = d.poll_interval;
            d.engine.lock().poll();
            d.route();
            // holds the driver only until the next tick
            tokio::select! {
                _ = d.wake.notified() => {}
                _ = tokio::time::sleep(interval) => {}
            }
        }
    }

    async fn accept_loop(this: std::sync::Weak<Self>, mut listener: Listener) {
        while let Some(session) = listener.accept().await {
            let Some(d) = this.upgrade() else { return };
            let peer = session.peer.name.clone();
            tokio::spawn(async move { d.run_link(peer, Dir::In, session).await });
        }
    }

    async fn connect_loop(this: std::sync::Weak<Self>, peer: PeerAddr) {
        let mut backoff = Duration::from_millis(100);
        loop {
            let Some(d) = this.upgrade() else { return };
            match d.endpoint.connect(peer.addr, &peer.name).await {
                Ok(session) => {
                    backoff = Duration::from_millis(100);
                    d.clone()
                        .run_link(peer.name.clone(), Dir::Out, session)
                        .await;
                }
                Err(e) => {
                    debug!(peer = peer.name, error = %e, "multi-master connect failed");
                }
            }
            drop(d);
            tokio::time::sleep(backoff).await;
            backoff = (backoff * 2).min(Duration::from_secs(5));
        }
    }

    async fn run_link(self: Arc<Self>, peer: PeerId, dir: Dir, session: Session) {
        let generation = self.generation.fetch_add(1, Ordering::Relaxed);
        let (tx, mut rx) = mpsc::unbounded_channel::<Msg>();
        let close = Arc::new(Notify::new());
        if let Some(old) = self.links.lock().insert(
            (peer.clone(), dir),
            LinkHandle {
                generation,
                tx,
                close: close.clone(),
            },
        ) {
            // a newer connection replaces an old one
            old.close.notify_one();
            self.engine.lock().link_down(&peer, dir);
        }
        self.engine.lock().link_up(&peer, dir);
        self.route();
        debug!(peer, ?dir, "multi-master link up");

        let (_, sender, mut receiver) = session.split();
        let writer = async {
            while let Some(msg) = rx.recv().await {
                if let Err(e) = sender.send(MM_CHANNEL, &msg.encode()).await {
                    debug!(peer, error = %e, "multi-master send failed");
                    return;
                }
            }
        };
        let reader = async {
            loop {
                let (ch, bytes) = match receiver.recv().await {
                    Ok(m) => m,
                    Err(e) => {
                        debug!(peer, error = %e, "multi-master link closed");
                        return;
                    }
                };
                if ch != MM_CHANNEL {
                    continue;
                }
                let msg = match Msg::decode(bytes) {
                    Ok(m) => m,
                    Err(e) => {
                        warn!(peer, error = %e, "undecodable multi-master message");
                        return;
                    }
                };
                let res = self.engine.lock().on_msg(&peer, dir, msg);
                self.route();
                if let Err(e) = res {
                    warn!(
                        peer,
                        ?dir,
                        error = e,
                        "multi-master protocol error, closing link"
                    );
                    return;
                }
            }
        };
        tokio::select! {
            _ = writer => {}
            _ = reader => {}
            _ = close.notified() => {}
        }
        sender.shutdown().await.ok();

        let mut links = self.links.lock();
        if links
            .get(&(peer.clone(), dir))
            .is_some_and(|l| l.generation == generation)
        {
            links.remove(&(peer.clone(), dir));
            drop(links);
            self.engine.lock().link_down(&peer, dir);
        }
        debug!(peer, ?dir, "multi-master link down");
    }
}

impl Drop for Driver {
    fn drop(&mut self) {
        for t in self.tasks.get_mut().drain(..) {
            t.abort();
        }
        for (_, t) in self.peer_tasks.get_mut().drain() {
            t.abort();
        }
    }
}
