//! Runs an [`Engine`] over `vkv-net`: one listener for the peers' out links (my in links), one
//! reconnecting task per peer for my out link, and a poll loop.

use crate::engine::{Dir, Engine, MmStatus, PeerId};
use crate::msg::Msg;
use bytes::Bytes;
use parking_lot::Mutex;
use std::collections::HashMap;
use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;
use tokio::sync::{Notify, mpsc};
use tokio::task::JoinHandle;
use tracing::{debug, info, warn};
use vkv_core::{Effect, GcStats, Hlc};
use vkv_net::{Listener, MsgBuf, Session, Transport};

/// The `vkv-net` channel multi-master messages use.
pub const MM_CHANNEL: u8 = 2;

/// Where to reach a peer cluster: its name (the engine's peer id) and its members, as
/// `(transport name, address)`, the address in the form of the transport (`host:port` for TCP).
/// Only a peer's leader listens; the members are tried in turn.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct PeerAddr {
    pub name: PeerId,
    pub members: Vec<(String, String)>,
}

impl PeerAddr {
    /// The peer cluster `name` with its `members`: `(transport name, address)`.
    pub fn new<N: Into<String>, A: fmt::Display>(
        name: impl Into<String>,
        members: impl IntoIterator<Item = (N, A)>,
    ) -> Self {
        PeerAddr {
            name: name.into(),
            members: members
                .into_iter()
                .map(|(n, a)| (n.into(), a.to_string()))
                .collect(),
        }
    }

    /// A peer that is a single node, whose transport name is the cluster name.
    pub fn single(name: impl Into<String>, addr: impl fmt::Display) -> Self {
        let name = name.into();
        PeerAddr {
            members: vec![(name.clone(), addr.to_string())],
            name,
        }
    }
}

pub type BoxFuture<'a, T> = std::pin::Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Applies remote data through the cluster (Raft), for a deferred engine.
pub trait RemoteApplier: Send + Sync + 'static {
    /// Applies effects and delivers events from cluster `from`; done once committed.
    /// `resume` is the peer's log position to store with the data (see `Apply::Remote`).
    fn apply(
        &self,
        from: String,
        effects: Vec<Effect>,
        events: Vec<Bytes>,
        resume: Option<(vkv_core::OriginId, u64)>,
    ) -> BoxFuture<'_, Result<(), String>>;
    /// Runs `Keyspace::mm_gc` on every member.
    fn gc(
        &self,
        boundary: Option<Hlc>,
        max_deleted: usize,
        timeout_us: u64,
        now_us: u64,
    ) -> BoxFuture<'_, Result<GcStats, String>>;
}

/// Receives events from other clusters (non-deferred mode).
pub type EventSink = Arc<dyn Fn(Bytes) + Send + Sync>;

struct LinkHandle {
    generation: u64,
    tx: mpsc::UnboundedSender<Msg>,
    close: Arc<Notify>,
}

/// A running multi-master node.
pub struct Driver {
    engine: Mutex<Engine>,
    transport: Arc<dyn Transport>,
    links: Mutex<HashMap<(PeerId, Dir), LinkHandle>>,
    generation: AtomicU64,
    wake: Notify,
    tasks: Mutex<Vec<JoinHandle<()>>>,
    peer_tasks: Mutex<HashMap<PeerId, JoinHandle<()>>>,
    listen_addr: String,
    poll_interval: Duration,
    /// transport name of a peer member -> peer cluster
    member_of: Mutex<HashMap<String, PeerId>>,
    applier: Option<Arc<dyn RemoteApplier>>,
    events: Mutex<Option<EventSink>>,
    apply_wake: Notify,
}

impl Driver {
    /// Listens on `listen` and connects to every peer. The engine's peers must match `peers`.
    pub async fn start(
        engine: Engine,
        transport: Arc<dyn Transport>,
        listen: impl fmt::Display,
        peers: Vec<PeerAddr>,
    ) -> std::io::Result<Arc<Self>> {
        Self::start_with(engine, transport, listen, peers, None).await
    }

    /// Like [`Driver::start`]; a deferred engine applies remote data through `applier`.
    pub async fn start_with(
        engine: Engine,
        transport: Arc<dyn Transport>,
        listen: impl fmt::Display,
        peers: Vec<PeerAddr>,
        applier: Option<Arc<dyn RemoteApplier>>,
    ) -> std::io::Result<Arc<Self>> {
        let listener = transport
            .listen(&listen.to_string())
            .await
            .map_err(|e| std::io::Error::other(e.to_string()))?;
        let driver = Arc::new(Driver {
            engine: Mutex::new(engine),
            transport,
            links: Mutex::new(HashMap::new()),
            generation: AtomicU64::new(0),
            wake: Notify::new(),
            tasks: Mutex::new(Vec::new()),
            peer_tasks: Mutex::new(HashMap::new()),
            listen_addr: listener.local_addr().to_string(),
            poll_interval: Duration::from_millis(10),
            member_of: Mutex::new(HashMap::new()),
            applier,
            events: Mutex::new(None),
            apply_wake: Notify::new(),
        });
        let accept = tokio::spawn(Self::accept_loop(Arc::downgrade(&driver), listener));
        let poll = tokio::spawn(Self::poll_loop(Arc::downgrade(&driver)));
        driver.tasks.lock().extend([accept, poll]);
        if driver.applier.is_some() {
            let t = tokio::spawn(Self::apply_loop(Arc::downgrade(&driver)));
            driver.tasks.lock().push(t);
        }
        for p in peers {
            driver.spawn_peer(p);
        }
        info!(listen = %driver.listen_addr, "multi-master started");
        Ok(driver)
    }

    pub fn listen_addr(&self) -> &str {
        &self.listen_addr
    }

    /// Replicates the effects of a local write.
    pub fn submit(&self, effects: impl IntoIterator<Item = Effect>) {
        let mut effects = effects.into_iter().peekable();
        if effects.peek().is_none() {
            return;
        }
        self.engine.lock().submit(effects);
        self.wake.notify_one();
    }

    /// Replicates effects and events that came from `via` (or are local, `None`).
    pub fn submit_from(&self, effects: Vec<Effect>, events: Vec<Bytes>, via: Option<&str>) {
        if effects.is_empty() && events.is_empty() {
            return;
        }
        self.engine.lock().submit_from(effects, events, via);
        self.wake.notify_one();
    }

    /// Publishes an event to the other clusters.
    pub fn submit_event(&self, payload: Bytes) {
        self.engine.lock().submit_event(payload);
        self.wake.notify_one();
    }

    /// Where events from other clusters go (non-deferred mode).
    pub fn set_event_sink(&self, sink: EventSink) {
        *self.events.lock() = Some(sink);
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
        let task = self.peer_tasks.lock().remove(name);
        if let Some(t) = task {
            t.abort();
        }
        for dir in [Dir::Out, Dir::In] {
            let link = self.links.lock().remove(&(name.to_string(), dir));
            if let Some(l) = link {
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
        {
            let mut m = self.member_of.lock();
            for (member, _) in &peer.members {
                m.insert(member.clone(), peer.name.clone());
            }
        }
        let task = tokio::spawn(Self::connect_loop(Arc::downgrade(self), peer.clone()));
        let old = self.peer_tasks.lock().insert(peer.name, task);
        if let Some(old) = old {
            old.abort();
        }
    }

    /// Sends what the engine wants sent, closes what it wants closed.
    fn route(&self) {
        let (out, closes, events, applies) = {
            let mut e = self.engine.lock();
            (
                e.drain(),
                e.drain_closes(),
                e.drain_events(),
                self.applier.is_some() && !e.applies_empty(),
            )
        };
        if applies {
            self.apply_wake.notify_one();
        }
        if !events.is_empty()
            && let Some(sink) = self.events.lock().clone()
        {
            for ev in events {
                sink(ev);
            }
        }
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
            // the rest of a marker GC, a step at a time
            if d.engine.lock().gc_running() {
                loop {
                    tokio::task::yield_now().await;
                    if !d.engine.lock().gc_step() {
                        break;
                    }
                }
                d.route();
            }
            // holds the driver only until the next tick
            tokio::select! {
                () = d.wake.notified() => {}
                () = tokio::time::sleep(interval) => {}
            }
        }
    }

    /// Runs deferred applies in order (Raft), then reports them to the engine.
    async fn apply_loop(this: std::sync::Weak<Self>) {
        loop {
            let Some(d) = this.upgrade() else { return };
            let applies = d.engine.lock().drain_applies();
            if applies.is_empty() {
                let wake = d.apply_wake.notified();
                tokio::pin!(wake);
                wake.as_mut().enable();
                if !d.engine.lock().applies_empty() {
                    continue;
                }
                // holds the driver at most until the next tick
                tokio::select! {
                    () = wake => {}
                    () = tokio::time::sleep(Duration::from_millis(50)) => {}
                }
                continue;
            }
            let applier = d.applier.clone().expect("deferred engine");
            for (id, apply) in applies {
                let result = match apply {
                    crate::engine::Apply::Remote {
                        peer,
                        effects,
                        events,
                        resume,
                    } => applier
                        .apply(peer, effects, events, resume)
                        .await
                        .map(|()| None),
                    crate::engine::Apply::Gc {
                        boundary,
                        max_deleted,
                        timeout_us,
                        now_us,
                    } => applier
                        .gc(boundary, max_deleted, timeout_us, now_us)
                        .await
                        .map(Some),
                };
                if let Err(e) = &result {
                    debug!(error = %e, "applying remote data failed");
                }
                d.engine.lock().applied(id, result.map_err(|_| ()));
                d.route();
            }
        }
    }

    async fn accept_loop(this: std::sync::Weak<Self>, mut listener: Listener) {
        while let Some(session) = listener.accept().await {
            let Some(d) = this.upgrade() else { return };
            let member = session.peer.name.clone();
            let peer = d.member_of.lock().get(&member).cloned().unwrap_or(member);
            tokio::spawn(async move { d.run_link(peer, Dir::In, session).await });
        }
    }

    async fn connect_loop(this: std::sync::Weak<Self>, peer: PeerAddr) {
        const MIN: Duration = Duration::from_millis(100);
        const MEMBER_PAUSE: Duration = Duration::from_millis(20);
        let mut backoff = MIN;
        let mut next_member = 0usize;
        loop {
            let Some(d) = this.upgrade() else { return };
            if peer.members.is_empty() {
                return;
            }
            // Only the peer cluster's leader listens: try its members in turn with a short
            // pause, and back off only after a whole round failed, so a leader change there
            // costs one quick round, not an exponential series.
            let (member, addr) = peer.members[next_member % peer.members.len()].clone();
            next_member += 1;
            let round_done = next_member.is_multiple_of(peer.members.len());
            let pause = match d.transport.connect(&addr, &member).await {
                Ok(session) => {
                    backoff = MIN;
                    d.clone()
                        .run_link(peer.name.clone(), Dir::Out, session)
                        .await;
                    MEMBER_PAUSE
                }
                Err(e) => {
                    debug!(peer = peer.name, member, error = %e, "multi-master connect failed");
                    if round_done {
                        let b = backoff;
                        backoff = (backoff * 2).min(Duration::from_secs(5));
                        b
                    } else {
                        MEMBER_PAUSE
                    }
                }
            };
            drop(d);
            tokio::time::sleep(pause).await;
        }
    }

    async fn run_link(self: Arc<Self>, peer: PeerId, dir: Dir, session: Session) {
        let generation = self.generation.fetch_add(1, Ordering::Relaxed);
        let (tx, mut rx) = mpsc::unbounded_channel::<Msg>();
        let close = Arc::new(Notify::new());
        let old = self.links.lock().insert(
            (peer.clone(), dir),
            LinkHandle {
                generation,
                tx,
                close: close.clone(),
            },
        );
        // the links lock released first: not held while the engine's is taken
        if let Some(old) = old {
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
                // encoded straight into the buffer the transport encrypts in place
                let mut buf = MsgBuf::with_capacity(msg.size_bound());
                msg.encode_into(&mut buf);
                if let Err(e) = sender.send_buf(MM_CHANNEL, buf).await {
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
            () = writer => {}
            () = reader => {}
            () = close.notified() => {}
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
