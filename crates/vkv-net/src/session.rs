//! Handshake, sessions and the endpoint.

use crate::keys::{PrivateKey, Psk, PublicKey};
use bytes::{Bytes, BytesMut};
use parking_lot::{Mutex, RwLock};
use snow::{HandshakeState, StatelessTransportState};
use std::collections::HashMap;
use std::fmt;
use std::io;
use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Semaphore, mpsc};
use tracing::{debug, warn};

pub(crate) const PATTERN: &str = "Noise_IKpsk2_25519_ChaChaPoly_BLAKE2s";
const PROLOGUE: &[u8] = b"vkv-net/1";
const PSK_LOCATION: u8 = 2;
/// Largest Noise message.
const MAX_NOISE: usize = 65535;
const TAG: usize = 16;
/// Plaintext header of a transport message: kind, channel.
const HEADER: usize = 2;
const MAX_FRAGMENT: usize = MAX_NOISE - TAG - HEADER;
/// Upper bound of handshake message 1: e (32) + encrypted s (48) + encrypted payload (max name
/// 255 + 1 + timestamp 8 + tag 16).
const MAX_MSG1: usize = 32 + 48 + 256 + 8 + TAG;
const MAX_NAME: usize = 255;

const KIND_DATA: u8 = 0;
const KIND_MORE: u8 = 1;
const KIND_REKEY: u8 = 2;
const KIND_CONFIRM: u8 = 3;

#[derive(Debug, Clone)]
pub struct NetConfig {
    pub handshake_timeout: Duration,
    /// Rekey the transport keys after this time.
    pub rekey_after: Duration,
    /// ... or after this many messages.
    pub rekey_after_messages: u64,
    /// Close a session at this age; the next connect does a new handshake with fresh ephemeral
    /// keys.
    pub reject_after: Duration,
    /// Largest message (after reassembly).
    pub max_message: usize,
    /// Handshakes per source IP: burst and refill per second.
    pub handshake_burst: u32,
    pub handshakes_per_sec: u32,
    pub max_concurrent_handshakes: usize,
}

impl Default for NetConfig {
    fn default() -> Self {
        Self {
            handshake_timeout: Duration::from_secs(5),
            rekey_after: Duration::from_secs(120),
            rekey_after_messages: 1 << 60,
            reject_after: Duration::from_secs(24 * 3600),
            max_message: 64 * 1024 * 1024,
            handshake_burst: 20,
            handshakes_per_sec: 10,
            max_concurrent_handshakes: 128,
        }
    }
}

/// An allowed peer: its name, one or two public keys (two during a rotation), and an optional
/// PSK that overrides the endpoint's default.
#[derive(Debug, Clone)]
pub struct PeerConfig {
    pub name: String,
    pub keys: Vec<PublicKey>,
    pub psk: Option<Psk>,
}

impl PeerConfig {
    pub fn new(name: impl Into<String>, key: PublicKey) -> Self {
        Self {
            name: name.into(),
            keys: vec![key],
            psk: None,
        }
    }

    #[must_use]
    pub fn with_psk(mut self, psk: Psk) -> Self {
        self.psk = Some(psk);
        self
    }

    #[must_use]
    pub fn with_key(mut self, key: PublicKey) -> Self {
        self.keys.push(key);
        self
    }
}

/// Why a handshake failed, for metrics (`handshake_failures_total{reason}`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum HandshakeFailure {
    UnknownKey,
    /// The PSK did not match (or the peer closed before confirming).
    BadPsk,
    IdentityMismatch,
    Replay,
    Decrypt,
    Malformed,
    Timeout,
    RateLimited,
    Io,
}

impl HandshakeFailure {
    pub fn as_str(&self) -> &'static str {
        match self {
            HandshakeFailure::UnknownKey => "unknown_key",
            HandshakeFailure::BadPsk => "bad_psk",
            HandshakeFailure::IdentityMismatch => "identity_mismatch",
            HandshakeFailure::Replay => "replay",
            HandshakeFailure::Decrypt => "decrypt",
            HandshakeFailure::Malformed => "malformed",
            HandshakeFailure::Timeout => "timeout",
            HandshakeFailure::RateLimited => "rate_limited",
            HandshakeFailure::Io => "io",
        }
    }
}

#[derive(Debug)]
pub enum NetError {
    Io(io::Error),
    UnknownPeer(String),
    Handshake(HandshakeFailure),
    /// The session reached `reject_after`.
    Expired,
    Decrypt,
    Protocol(&'static str),
    TooLarge,
    Closed,
}

impl fmt::Display for NetError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            NetError::Io(e) => write!(f, "io: {e}"),
            NetError::UnknownPeer(p) => write!(f, "no peer named {p:?}"),
            NetError::Handshake(r) => write!(f, "handshake failed: {}", r.as_str()),
            NetError::Expired => f.write_str("session expired"),
            NetError::Decrypt => f.write_str("message failed to decrypt"),
            NetError::Protocol(m) => write!(f, "protocol error: {m}"),
            NetError::TooLarge => f.write_str("message too large"),
            NetError::Closed => f.write_str("session closed"),
        }
    }
}

impl std::error::Error for NetError {}

impl From<io::Error> for NetError {
    fn from(e: io::Error) -> Self {
        if e.kind() == io::ErrorKind::UnexpectedEof {
            NetError::Closed
        } else {
            NetError::Io(e)
        }
    }
}

pub(crate) type Result<T, E = NetError> = std::result::Result<T, E>;

/// The authenticated remote end of a session.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Peer {
    pub name: String,
    pub key: PublicKey,
    pub addr: SocketAddr,
}

/// Counters for monitoring.
#[derive(Debug, Default)]
pub struct NetStats {
    pub sessions_opened: AtomicU64,
    pub rekeys: AtomicU64,
    failures: Mutex<HashMap<HandshakeFailure, u64>>,
}

impl NetStats {
    fn fail(&self, reason: HandshakeFailure) {
        *self.failures.lock().entry(reason).or_default() += 1;
    }

    pub fn handshake_failures(&self) -> Vec<(HandshakeFailure, u64)> {
        let mut v: Vec<_> = self.failures.lock().iter().map(|(k, v)| (*k, *v)).collect();
        v.sort();
        v
    }
}

// --- framing --------------------------------------------------------------------------------

async fn write_frame<W: AsyncWrite + Unpin>(w: &mut W, frame: &[u8]) -> io::Result<()> {
    // a Noise message is at most MAX_NOISE (65535) bytes
    let len = u16::try_from(frame.len())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "frame over 65535 bytes"))?;
    let mut out = Vec::with_capacity(2 + frame.len());
    out.extend_from_slice(&len.to_be_bytes());
    out.extend_from_slice(frame);
    w.write_all(&out).await
}

async fn read_frame<R: AsyncRead + Unpin>(r: &mut R, max: usize, buf: &mut Vec<u8>) -> Result<()> {
    let mut len = [0u8; 2];
    r.read_exact(&mut len).await?;
    let len = u16::from_be_bytes(len) as usize;
    if len > max {
        return Err(NetError::Protocol("frame too large"));
    }
    buf.resize(len, 0);
    r.read_exact(buf).await?;
    Ok(())
}

// --- sessions -------------------------------------------------------------------------------

struct Crypto {
    state: RwLock<StatelessTransportState>,
}

struct SendState {
    w: OwnedWriteHalf,
    nonce: u64,
    rekeyed_at: Instant,
    rekeyed_nonce: u64,
    plain: Vec<u8>,
    cipher: Vec<u8>,
}

/// The sending half of a session. Cheap to share: messages are sent whole, one at a time.
pub struct Sender {
    crypto: Arc<Crypto>,
    state: tokio::sync::Mutex<SendState>,
    created: Instant,
    config: Arc<NetConfig>,
    stats: Arc<NetStats>,
}

/// The receiving half of a session.
pub struct Receiver {
    crypto: Arc<Crypto>,
    r: OwnedReadHalf,
    nonce: u64,
    frame: Vec<u8>,
    plain: Vec<u8>,
    created: Instant,
    config: Arc<NetConfig>,
}

/// An authenticated, encrypted connection to one peer.
pub struct Session {
    pub peer: Peer,
    pub sender: Sender,
    pub receiver: Receiver,
}

impl Session {
    pub fn split(self) -> (Peer, Sender, Receiver) {
        (self.peer, self.sender, self.receiver)
    }

    pub async fn send(&self, channel: u8, msg: &[u8]) -> Result<()> {
        self.sender.send(channel, msg).await
    }

    pub async fn recv(&mut self) -> Result<(u8, Bytes)> {
        self.receiver.recv().await
    }
}

impl Sender {
    fn encrypt_frame(
        &self,
        st: &mut SendState,
        kind: u8,
        channel: u8,
        chunk: &[u8],
    ) -> Result<usize> {
        st.plain.clear();
        st.plain.push(kind);
        st.plain.push(channel);
        st.plain.extend_from_slice(chunk);
        st.cipher.resize(st.plain.len() + TAG, 0);
        let n = self
            .crypto
            .state
            .read()
            .write_message(st.nonce, &st.plain, &mut st.cipher)
            .map_err(|_| NetError::Protocol("encrypt failed"))?;
        st.nonce += 1;
        Ok(n)
    }

    /// Sends one message on `channel`.
    pub async fn send(&self, channel: u8, msg: &[u8]) -> Result<()> {
        if self.created.elapsed() > self.config.reject_after {
            return Err(NetError::Expired);
        }
        if msg.len() > self.config.max_message {
            return Err(NetError::TooLarge);
        }
        let mut st = self.state.lock().await;
        let st = &mut *st;
        if st.rekeyed_at.elapsed() > self.config.rekey_after
            || st.nonce - st.rekeyed_nonce >= self.config.rekey_after_messages
        {
            // tell the peer, then switch: it switches after decrypting this frame
            let n = self.encrypt_frame(st, KIND_REKEY, 0, &[])?;
            write_frame(&mut st.w, &st.cipher[..n]).await?;
            self.crypto.state.write().rekey_outgoing();
            st.rekeyed_at = Instant::now();
            st.rekeyed_nonce = st.nonce;
            self.stats.rekeys.fetch_add(1, Ordering::Relaxed);
        }
        let mut chunks = msg.chunks(MAX_FRAGMENT).peekable();
        if chunks.peek().is_none() {
            let n = self.encrypt_frame(st, KIND_DATA, channel, &[])?;
            return Ok(write_frame(&mut st.w, &st.cipher[..n]).await?);
        }
        while let Some(chunk) = chunks.next() {
            let kind = if chunks.peek().is_some() {
                KIND_MORE
            } else {
                KIND_DATA
            };
            let n = self.encrypt_frame(st, kind, channel, chunk)?;
            write_frame(&mut st.w, &st.cipher[..n]).await?;
        }
        Ok(())
    }

    /// Closes the sending direction.
    pub async fn shutdown(&self) -> Result<()> {
        Ok(self.state.lock().await.w.shutdown().await?)
    }
}

impl Receiver {
    /// Receives the next message: `(channel, payload)`.
    pub async fn recv(&mut self) -> Result<(u8, Bytes)> {
        let mut assembled = BytesMut::new();
        let mut channel = None;
        loop {
            if self.created.elapsed() > self.config.reject_after {
                return Err(NetError::Expired);
            }
            read_frame(&mut self.r, MAX_NOISE, &mut self.frame).await?;
            if self.frame.len() < TAG + HEADER {
                return Err(NetError::Protocol("short frame"));
            }
            self.plain.resize(self.frame.len(), 0);
            let n = self
                .crypto
                .state
                .read()
                .read_message(self.nonce, &self.frame, &mut self.plain)
                .map_err(|_| NetError::Decrypt)?;
            self.nonce += 1;
            let (kind, ch, body) = (self.plain[0], self.plain[1], &self.plain[HEADER..n]);
            match kind {
                KIND_REKEY => {
                    self.crypto.state.write().rekey_incoming();
                    continue;
                }
                KIND_CONFIRM => continue,
                KIND_DATA | KIND_MORE => {}
                _ => return Err(NetError::Protocol("unknown message kind")),
            }
            if *channel.get_or_insert(ch) != ch {
                return Err(NetError::Protocol("interleaved fragments"));
            }
            if assembled.len() + body.len() > self.config.max_message {
                return Err(NetError::TooLarge);
            }
            assembled.extend_from_slice(body);
            if kind == KIND_DATA {
                return Ok((ch, assembled.freeze()));
            }
        }
    }
}

// --- endpoint -------------------------------------------------------------------------------

struct Bucket {
    tokens: f64,
    at: Instant,
}

/// A node's transport: its identity, the allowed peers, and the shared state of handshakes.
pub struct Endpoint {
    name: String,
    key: RwLock<PrivateKey>,
    default_psk: Option<Psk>,
    peers: RwLock<Vec<PeerConfig>>,
    config: Arc<NetConfig>,
    /// Newest handshake timestamp seen per initiator key.
    replay: Mutex<HashMap<PublicKey, u64>>,
    last_ts: Mutex<u64>,
    buckets: Mutex<HashMap<IpAddr, Bucket>>,
    handshakes: Arc<Semaphore>,
    stats: Arc<NetStats>,
}

#[expect(
    clippy::missing_fields_in_debug,
    reason = "the secret key and the runtime state stay out of the output"
)]
impl fmt::Debug for Endpoint {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Endpoint")
            .field("name", &self.name)
            .field("key", &self.public_key())
            .finish()
    }
}

fn params() -> snow::params::NoiseParams {
    PATTERN.parse().expect("valid Noise pattern")
}

/// Handshake payload of message 1: the initiator's claimed name and timestamp.
fn encode_hello(name: &str, ts: u64) -> Vec<u8> {
    let mut v = Vec::with_capacity(1 + name.len() + 8);
    v.push(u8::try_from(name.len()).expect("names are at most 255 bytes (Endpoint::new)"));
    v.extend_from_slice(name.as_bytes());
    v.extend_from_slice(&ts.to_be_bytes());
    v
}

fn decode_hello(p: &[u8]) -> Option<(String, u64)> {
    let len = *p.first()? as usize;
    let name = std::str::from_utf8(p.get(1..1 + len)?).ok()?.to_string();
    let ts = u64::from_be_bytes(p.get(1 + len..1 + len + 8)?.try_into().ok()?);
    (p.len() == 1 + len + 8).then_some((name, ts))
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
            name,
            key: RwLock::new(key),
            default_psk,
            peers: RwLock::new(peers),
            handshakes: Arc::new(Semaphore::new(config.max_concurrent_handshakes)),
            config: Arc::new(config),
            replay: Mutex::new(HashMap::new()),
            last_ts: Mutex::new(0),
            buckets: Mutex::new(HashMap::new()),
            stats: Arc::new(NetStats::default()),
        })
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    pub fn public_key(&self) -> PublicKey {
        self.key.read().public_key()
    }

    pub fn stats(&self) -> &NetStats {
        &self.stats
    }

    /// Replaces the local key pair; new sessions use it. Peers must list the new public key.
    pub fn rotate_key(&self, key: PrivateKey) {
        *self.key.write() = key;
    }

    pub fn set_peers(&self, peers: Vec<PeerConfig>) {
        *self.peers.write() = peers;
    }

    pub fn add_peer(&self, peer: PeerConfig) {
        let mut peers = self.peers.write();
        peers.retain(|p| p.name != peer.name);
        peers.push(peer);
    }

    pub fn remove_peer(&self, name: &str) {
        self.peers.write().retain(|p| p.name != name);
    }

    pub fn peers(&self) -> Vec<PeerConfig> {
        self.peers.read().clone()
    }

    fn psk_for(&self, peer: &PeerConfig) -> Psk {
        peer.psk
            .clone()
            .or_else(|| self.default_psk.clone())
            .unwrap_or(Psk::NONE)
    }

    /// A strictly increasing timestamp for handshake message 1 (ns since the epoch).
    fn next_ts(&self) -> u64 {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| u64::try_from(d.as_nanos()).unwrap_or(u64::MAX));
        let mut last = self.last_ts.lock();
        *last = now.max(*last + 1);
        *last
    }

    /// Connects to the peer called `name` at `addr`, trying each of its keys.
    pub async fn connect(&self, addr: SocketAddr, name: &str) -> Result<Session> {
        let peer = self
            .peers
            .read()
            .iter()
            .find(|p| p.name == name)
            .cloned()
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
        let mut stream = TcpStream::connect(addr).await?;
        stream.set_nodelay(true).ok();
        let psk = self.psk_for(peer);
        let local = self.key.read().clone();
        let mut hs = snow::Builder::new(params())
            .local_private_key(local.as_bytes())
            .and_then(|b| b.remote_public_key(key.as_bytes()))
            .and_then(|b| b.psk(PSK_LOCATION, psk.as_bytes()))
            .and_then(|b| b.prologue(PROLOGUE))
            .and_then(snow::Builder::build_initiator)
            .map_err(|_| NetError::Protocol("handshake setup"))?;

        let mut buf = vec![0u8; MAX_MSG1 + 64];
        let n = hs
            .write_message(&encode_hello(&self.name, self.next_ts()), &mut buf)
            .map_err(|_| NetError::Protocol("handshake write"))?;
        write_frame(&mut stream, &buf[..n]).await?;

        let mut msg2 = Vec::new();
        read_frame(&mut stream, 1024, &mut msg2)
            .await
            .map_err(|e| match e {
                // the responder drops unknown or rejected initiators without a reply
                NetError::Closed | NetError::Io(_) => {
                    NetError::Handshake(HandshakeFailure::UnknownKey)
                }
                e => e,
            })?;
        let mut payload = vec![0u8; msg2.len()];
        hs.read_message(&msg2, &mut payload)
            .map_err(|_| NetError::Handshake(HandshakeFailure::BadPsk))?;
        let transport = hs
            .into_stateless_transport_mode()
            .map_err(|_| NetError::Protocol("handshake"))?;
        let session = self.session(stream, transport, peer.name.clone(), *key, addr);
        // confirm: proves to the responder that we hold the same PSK
        {
            let mut guard = session.sender.state.lock().await;
            let st = &mut *guard;
            let n = session.sender.encrypt_frame(st, KIND_CONFIRM, 0, &[])?;
            write_frame(&mut st.w, &st.cipher[..n]).await?;
        }
        self.stats.sessions_opened.fetch_add(1, Ordering::Relaxed);
        Ok(session)
    }

    fn session(
        &self,
        stream: TcpStream,
        transport: StatelessTransportState,
        name: String,
        key: PublicKey,
        addr: SocketAddr,
    ) -> Session {
        let (r, w) = stream.into_split();
        let crypto = Arc::new(Crypto {
            state: RwLock::new(transport),
        });
        let now = Instant::now();
        Session {
            peer: Peer { name, key, addr },
            sender: Sender {
                crypto: crypto.clone(),
                state: tokio::sync::Mutex::new(SendState {
                    w,
                    nonce: 0,
                    rekeyed_at: now,
                    rekeyed_nonce: 0,
                    plain: Vec::new(),
                    cipher: Vec::new(),
                }),
                created: now,
                config: self.config.clone(),
                stats: self.stats.clone(),
            },
            receiver: Receiver {
                crypto,
                r,
                nonce: 0,
                frame: Vec::new(),
                plain: Vec::new(),
                created: now,
                config: self.config.clone(),
            },
        }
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

    /// The responder side of one handshake.
    async fn respond(
        &self,
        mut stream: TcpStream,
        addr: SocketAddr,
    ) -> Result<Session, HandshakeFailure> {
        let io = |_| HandshakeFailure::Io;
        let mut msg1 = Vec::new();
        match read_frame(&mut stream, MAX_MSG1, &mut msg1).await {
            Ok(()) => {}
            Err(NetError::Protocol(_)) => return Err(HandshakeFailure::Malformed),
            Err(_) => return Err(HandshakeFailure::Io),
        }
        let local = self.key.read().clone();
        let mut hs: HandshakeState = snow::Builder::new(params())
            .local_private_key(local.as_bytes())
            .and_then(|b| b.prologue(PROLOGUE))
            .and_then(snow::Builder::build_responder)
            .map_err(|_| HandshakeFailure::Malformed)?;
        let mut payload = vec![0u8; msg1.len()];
        let n = hs
            .read_message(&msg1, &mut payload)
            .map_err(|_| HandshakeFailure::Decrypt)?;
        let key: [u8; 32] = hs
            .get_remote_static()
            .and_then(|k| k.try_into().ok())
            .ok_or(HandshakeFailure::Malformed)?;
        let key = PublicKey::from_bytes(key);
        let peer = self
            .peers
            .read()
            .iter()
            .find(|p| p.keys.contains(&key))
            .cloned()
            .ok_or(HandshakeFailure::UnknownKey)?;
        let (name, ts) = decode_hello(&payload[..n]).ok_or(HandshakeFailure::Malformed)?;
        if name != peer.name {
            return Err(HandshakeFailure::IdentityMismatch);
        }
        {
            let mut replay = self.replay.lock();
            let last = replay.entry(key).or_insert(0);
            if ts <= *last {
                return Err(HandshakeFailure::Replay);
            }
            *last = ts;
        }
        hs.set_psk(PSK_LOCATION as usize, self.psk_for(&peer).as_bytes())
            .map_err(|_| HandshakeFailure::Malformed)?;
        let mut msg2 = vec![0u8; 256];
        let n = hs
            .write_message(&[], &mut msg2)
            .map_err(|_| HandshakeFailure::Malformed)?;
        write_frame(&mut stream, &msg2[..n]).await.map_err(io)?;
        let transport = hs
            .into_stateless_transport_mode()
            .map_err(|_| HandshakeFailure::Malformed)?;
        let mut session = self.session(stream, transport, peer.name.clone(), key, addr);

        // wait for the initiator's confirmation, which only decrypts with the same PSK
        let r = &mut session.receiver;
        read_frame(&mut r.r, MAX_NOISE, &mut r.frame)
            .await
            .map_err(|_| HandshakeFailure::BadPsk)?;
        r.plain.resize(r.frame.len(), 0);
        let n = r
            .crypto
            .state
            .read()
            .read_message(0, &r.frame, &mut r.plain)
            .map_err(|_| HandshakeFailure::BadPsk)?;
        if n < HEADER || r.plain[0] != KIND_CONFIRM {
            return Err(HandshakeFailure::Malformed);
        }
        r.nonce = 1;
        Ok(session)
    }

    /// Listens on `addr`. Handshakes run concurrently; only authenticated sessions come out.
    pub async fn listen(self: &Arc<Self>, addr: SocketAddr) -> Result<Listener> {
        let listener = TcpListener::bind(addr).await?;
        let local_addr = listener.local_addr()?;
        let (tx, rx) = mpsc::channel(64);
        let this = self.clone();
        let task = tokio::spawn(async move {
            loop {
                let (stream, peer_addr) = match listener.accept().await {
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
                stream.set_nodelay(true).ok();
                let (this, tx) = (this.clone(), tx.clone());
                tokio::spawn(async move {
                    let _permit = permit;
                    let result = tokio::time::timeout(
                        this.config.handshake_timeout,
                        this.respond(stream, peer_addr),
                    )
                    .await
                    .unwrap_or(Err(HandshakeFailure::Timeout));
                    match result {
                        Ok(session) => {
                            this.stats.sessions_opened.fetch_add(1, Ordering::Relaxed);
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hello_roundtrip() {
        let p = encode_hello("eu-0", 42);
        assert_eq!(decode_hello(&p), Some(("eu-0".into(), 42)));
        assert_eq!(decode_hello(&p[..p.len() - 1]), None);
        let mut long = p;
        long.push(0);
        assert_eq!(decode_hello(&long), None);
    }

    #[test]
    fn msg1_fits_the_cap() {
        let a = PrivateKey::generate();
        let b = PrivateKey::generate();
        let mut hs = snow::Builder::new(params())
            .local_private_key(a.as_bytes())
            .unwrap()
            .remote_public_key(b.public_key().as_bytes())
            .unwrap()
            .psk(PSK_LOCATION, Psk::NONE.as_bytes())
            .unwrap()
            .prologue(PROLOGUE)
            .unwrap()
            .build_initiator()
            .unwrap();
        let mut buf = vec![0u8; 1024];
        let n = hs
            .write_message(&encode_hello(&"x".repeat(255), u64::MAX), &mut buf)
            .unwrap();
        assert!(n <= MAX_MSG1, "{n} > {MAX_MSG1}");
    }
}
