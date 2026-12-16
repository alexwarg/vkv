//! Layer 2, Noise: the handshake `Noise_IKpsk2_25519_ChaChaPoly_BLAKE2s` over a stream, and the
//! encrypted frames of a session afterwards, as its [`SendHalf`] and [`RecvHalf`].
//!
//! A frame on the wire is a 2-byte big-endian length and a Noise message. Its plaintext is the
//! kind, the channel and the body. The kinds `KIND_REKEY` and `KIND_CONFIRM` stay in this layer,
//! the others are passed up to the session.

use crate::config::NetConfig;
use crate::endpoint::{Ctx, SecureEndpoint, Security};
use crate::error::{HandshakeFailure, NetError, Result};
use crate::keys::{PrivateKey, Psk, PublicKey};
use crate::session::{Peer, RecvHalf, SendHalf, Session};
use crate::stream::{Net, Network, ReadHalf, Stream, WriteHalf};
use bytes::{Buf, Bytes, BytesMut};
use parking_lot::{Mutex, RwLock};
use snow::{HandshakeState, StatelessTransportState};
use std::collections::HashMap;
use std::future::poll_fn;
use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll, ready};
use std::time::{Instant, SystemTime, UNIX_EPOCH};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

pub(crate) const PATTERN: &str = "Noise_IKpsk2_25519_ChaChaPoly_BLAKE2s";
const PROLOGUE: &[u8] = b"vkv-net/1";
const PSK_LOCATION: u8 = 2;
/// Largest Noise message.
const MAX_NOISE: usize = 65535;
const TAG: usize = 16;
/// Plaintext header of a transport message: kind, channel.
const HEADER: usize = 2;
/// Largest body of one frame.
const MAX_FRAGMENT: usize = MAX_NOISE - TAG - HEADER;
/// Upper bound of handshake message 1: e (32) + encrypted s (48) + encrypted payload (max name
/// 255 + 1 + timestamp 8 + tag 16).
const MAX_MSG1: usize = 32 + 48 + 256 + 8 + TAG;
pub(crate) const MAX_NAME: usize = 255;

/// The last (or only) frame of a message.
const KIND_DATA: u8 = 0;
/// A frame with more of the same message to follow.
const KIND_MORE: u8 = 1;
const KIND_REKEY: u8 = 2;
const KIND_CONFIRM: u8 = 3;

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

// --- framing of the handshake messages ------------------------------------------------------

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

// --- transport ------------------------------------------------------------------------------

/// The transport keys, shared by both directions of a session for rekeying.
struct Crypto {
    state: RwLock<StatelessTransportState>,
}

/// The sending half of a session: encrypts messages into frames, rekeys, writes the frames.
struct NoiseTx {
    w: WriteHalf,
    crypto: Arc<Crypto>,
    nonce: u64,
    rekeyed_at: Instant,
    rekeyed_nonce: u64,
    created: Instant,
    ctx: Ctx,
    /// The plaintext of the frame being encrypted.
    plain: Vec<u8>,
    /// Encrypted frames not written yet.
    out: BytesMut,
    failed: bool,
}

impl NoiseTx {
    /// Encrypts one frame of at most [`MAX_FRAGMENT`] bytes into `out`.
    fn seal(&mut self, kind: u8, channel: u8, chunk: &[u8]) -> Result<()> {
        self.plain.clear();
        self.plain.push(kind);
        self.plain.push(channel);
        self.plain.extend_from_slice(chunk);
        let start = self.out.len();
        self.out.resize(start + 2 + self.plain.len() + TAG, 0);
        let n = self
            .crypto
            .state
            .read()
            .write_message(self.nonce, &self.plain, &mut self.out[start + 2..])
            .map_err(|_| NetError::Protocol("encrypt failed"))?;
        self.nonce += 1;
        let len = u16::try_from(n).map_err(|_| NetError::Protocol("frame over 65535 bytes"))?;
        self.out[start..start + 2].copy_from_slice(&len.to_be_bytes());
        self.out.truncate(start + 2 + n);
        Ok(())
    }

    /// Rekeys the sending direction if the config says it is due: the rekey frame is the last
    /// one under the old key, the peer switches after decrypting it.
    fn rekey_if_due(&mut self) -> Result<()> {
        let config = &self.ctx.config;
        if self.rekeyed_at.elapsed() <= config.rekey_after
            && self.nonce - self.rekeyed_nonce < config.rekey_after_messages
        {
            return Ok(());
        }
        self.seal(KIND_REKEY, 0, &[])?;
        self.crypto.state.write().rekey_outgoing();
        self.rekeyed_at = Instant::now();
        self.rekeyed_nonce = self.nonce;
        self.ctx.stats.rekeyed();
        Ok(())
    }

    fn messages(&mut self, channel: u8, msg: &[u8]) -> Result<()> {
        self.rekey_if_due()?;
        let mut chunks = msg.chunks(MAX_FRAGMENT).peekable();
        if chunks.peek().is_none() {
            return self.seal(KIND_DATA, channel, &[]);
        }
        while let Some(chunk) = chunks.next() {
            let kind = if chunks.peek().is_some() {
                KIND_MORE
            } else {
                KIND_DATA
            };
            self.seal(kind, channel, chunk)?;
        }
        Ok(())
    }

    /// One frame, written right away (the handshake's confirmation).
    async fn send_frame(&mut self, kind: u8, channel: u8, body: &[u8]) -> Result<()> {
        self.seal(kind, channel, body)?;
        poll_fn(|cx| self.poll_flush(cx)).await
    }
}

impl SendHalf for NoiseTx {
    fn start_send(&mut self, channel: u8, msg: &[u8]) -> Result<()> {
        if self.failed {
            return Err(NetError::Closed);
        }
        if self.created.elapsed() > self.ctx.config.reject_after {
            return Err(NetError::Expired);
        }
        if msg.len() > self.ctx.config.max_message {
            return Err(NetError::TooLarge);
        }
        let r = self.messages(channel, msg);
        self.failed |= r.is_err();
        r
    }

    fn poll_flush(&mut self, cx: &mut Context<'_>) -> Poll<Result<()>> {
        while !self.out.is_empty() {
            match ready!(Pin::new(&mut self.w).poll_write(cx, &self.out)) {
                Ok(0) => {
                    self.failed = true;
                    return Poll::Ready(Err(io::Error::from(io::ErrorKind::WriteZero).into()));
                }
                Ok(n) => self.out.advance(n),
                Err(e) => {
                    self.failed = true;
                    return Poll::Ready(Err(e.into()));
                }
            }
        }
        Pin::new(&mut self.w).poll_flush(cx).map_err(Into::into)
    }

    fn poll_close(&mut self, cx: &mut Context<'_>) -> Poll<Result<()>> {
        ready!(self.poll_flush(cx))?;
        Pin::new(&mut self.w).poll_shutdown(cx).map_err(Into::into)
    }
}

/// The receiving half of a session: reads and decrypts frames, follows the peer's rekeying,
/// joins fragments into messages.
struct NoiseRx {
    r: ReadHalf,
    crypto: Arc<Crypto>,
    nonce: u64,
    created: Instant,
    ctx: Ctx,
    /// Bytes read and not decrypted yet.
    buf: BytesMut,
    /// The plaintext of the last frame.
    plain: Vec<u8>,
    /// The fragments of the message being received, and its channel.
    assembled: BytesMut,
    channel: Option<u8>,
}

impl NoiseRx {
    /// The next frame, decrypted into `plain`: its kind and the plaintext length.
    fn poll_frame(&mut self, cx: &mut Context<'_>) -> Poll<Result<(u8, usize)>> {
        loop {
            if self.buf.len() >= 2 {
                let len = usize::from(u16::from_be_bytes([self.buf[0], self.buf[1]]));
                if self.buf.len() >= 2 + len {
                    let frame = self.buf.split_to(2 + len);
                    if len < TAG + HEADER {
                        return Poll::Ready(Err(NetError::Protocol("short frame")));
                    }
                    self.plain.resize(len, 0);
                    let n = self
                        .crypto
                        .state
                        .read()
                        .read_message(self.nonce, &frame[2..], &mut self.plain)
                        .map_err(|_| NetError::Decrypt)?;
                    self.nonce += 1;
                    return Poll::Ready(Ok((self.plain[0], n)));
                }
                self.buf.reserve(2 + len - self.buf.len());
            } else {
                self.buf.reserve(READ_AHEAD);
            }
            if ready!(tokio_util::io::poll_read_buf(
                Pin::new(&mut self.r),
                cx,
                &mut self.buf
            ))? == 0
            {
                return Poll::Ready(Err(NetError::Closed));
            }
        }
    }
}

/// How much is read ahead at least, when no frame is pending.
const READ_AHEAD: usize = 16 * 1024;

impl RecvHalf for NoiseRx {
    fn poll_recv(&mut self, cx: &mut Context<'_>) -> Poll<Result<(u8, Bytes)>> {
        loop {
            if self.created.elapsed() > self.ctx.config.reject_after {
                return Poll::Ready(Err(NetError::Expired));
            }
            let (kind, n) = ready!(self.poll_frame(cx))?;
            match kind {
                KIND_REKEY => self.crypto.state.write().rekey_incoming(),
                KIND_CONFIRM => {}
                KIND_DATA | KIND_MORE => {
                    let ch = self.plain[1];
                    if *self.channel.get_or_insert(ch) != ch {
                        return Poll::Ready(Err(NetError::Protocol("interleaved fragments")));
                    }
                    if self.assembled.len() + n - HEADER > self.ctx.config.max_message {
                        return Poll::Ready(Err(NetError::TooLarge));
                    }
                    self.assembled.extend_from_slice(&self.plain[HEADER..n]);
                    if kind == KIND_DATA {
                        self.channel = None;
                        return Poll::Ready(Ok((ch, self.assembled.split().freeze())));
                    }
                }
                _ => return Poll::Ready(Err(NetError::Protocol("unknown message kind"))),
            }
        }
    }
}

fn transport(stream: Stream, state: StatelessTransportState, ctx: &Ctx) -> (NoiseTx, NoiseRx) {
    let (r, w) = stream.split();
    let crypto = Arc::new(Crypto {
        state: RwLock::new(state),
    });
    let now = Instant::now();
    let tx = NoiseTx {
        w,
        crypto: crypto.clone(),
        nonce: 0,
        rekeyed_at: now,
        rekeyed_nonce: 0,
        created: now,
        ctx: ctx.clone(),
        plain: Vec::new(),
        out: BytesMut::new(),
        failed: false,
    };
    let rx = NoiseRx {
        r,
        crypto,
        nonce: 0,
        created: now,
        ctx: ctx.clone(),
        buf: BytesMut::new(),
        plain: Vec::new(),
        assembled: BytesMut::new(),
        channel: None,
    };
    (tx, rx)
}

// --- handshake ------------------------------------------------------------------------------

/// The Noise security layer of a [`NoiseEndpoint`](crate::NoiseEndpoint): this node's key pair,
/// the allowed peers, and the replay protection of handshakes.
pub struct Noise {
    name: String,
    key: RwLock<PrivateKey>,
    default_psk: Option<Psk>,
    peers: RwLock<Vec<PeerConfig>>,
    /// Newest handshake timestamp seen per initiator key.
    replay: Mutex<HashMap<PublicKey, u64>>,
    last_ts: Mutex<u64>,
}

impl Noise {
    pub(crate) fn new(
        name: String,
        key: PrivateKey,
        default_psk: Option<Psk>,
        peers: Vec<PeerConfig>,
    ) -> Self {
        Self {
            name,
            key: RwLock::new(key),
            default_psk,
            peers: RwLock::new(peers),
            replay: Mutex::new(HashMap::new()),
            last_ts: Mutex::new(0),
        }
    }

    pub(crate) fn public_key(&self) -> PublicKey {
        self.key.read().public_key()
    }

    pub(crate) fn rotate_key(&self, key: PrivateKey) {
        *self.key.write() = key;
    }

    pub(crate) fn set_peers(&self, peers: Vec<PeerConfig>) {
        *self.peers.write() = peers;
    }

    pub(crate) fn add_peer(&self, peer: PeerConfig) {
        let mut peers = self.peers.write();
        peers.retain(|p| p.name != peer.name);
        peers.push(peer);
    }

    pub(crate) fn remove_peer(&self, name: &str) {
        self.peers.write().retain(|p| p.name != name);
    }

    pub(crate) fn peers(&self) -> Vec<PeerConfig> {
        self.peers.read().clone()
    }

    pub(crate) fn peer(&self, name: &str) -> Option<PeerConfig> {
        self.peers.read().iter().find(|p| p.name == name).cloned()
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

    /// The initiator side of one handshake with `peer`, expecting its key `key`.
    async fn initiate(
        &self,
        mut stream: Stream,
        peer: &PeerConfig,
        key: &PublicKey,
        ctx: &Ctx,
    ) -> Result<(NoiseTx, NoiseRx)> {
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
        let state = hs
            .into_stateless_transport_mode()
            .map_err(|_| NetError::Protocol("handshake"))?;
        let (mut tx, rx) = transport(stream, state, ctx);
        // confirm: proves to the responder that we hold the same PSK
        tx.send_frame(KIND_CONFIRM, 0, &[]).await?;
        Ok((tx, rx))
    }

    /// The responder side of one handshake: the peer's name and key, and the session's halves.
    async fn respond(
        &self,
        mut stream: Stream,
        ctx: &Ctx,
    ) -> Result<(String, PublicKey, NoiseTx, NoiseRx), HandshakeFailure> {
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
        let state = hs
            .into_stateless_transport_mode()
            .map_err(|_| HandshakeFailure::Malformed)?;
        let (tx, mut rx) = transport(stream, state, ctx);

        // wait for the initiator's confirmation, which only decrypts with the same PSK
        let (kind, n) = poll_fn(|cx| rx.poll_frame(cx))
            .await
            .map_err(|_| HandshakeFailure::BadPsk)?;
        if n < HEADER || kind != KIND_CONFIRM {
            return Err(HandshakeFailure::Malformed);
        }
        Ok((peer.name, key, tx, rx))
    }
}

impl Security for Noise {
    fn name(&self) -> &str {
        &self.name
    }

    fn kind(&self) -> &'static str {
        "noise"
    }

    fn identity(&self) -> Option<String> {
        Some(self.public_key().fingerprint())
    }

    /// Tries each of the peer's keys, each with a fresh stream and the handshake timeout.
    async fn connect(&self, net: &Net, addr: &str, name: &str, ctx: &Ctx) -> Result<Session> {
        let peer = self
            .peer(name)
            .ok_or_else(|| NetError::UnknownPeer(name.to_string()))?;
        let mut last_err = NetError::UnknownPeer(name.to_string());
        for key in &peer.keys {
            let attempt = async {
                let stream = net.connect(addr).await?;
                self.initiate(stream, &peer, key, ctx).await
            };
            match tokio::time::timeout(ctx.config.handshake_timeout, attempt).await {
                Ok(Ok((tx, rx))) => {
                    let peer = Peer {
                        name: peer.name.clone(),
                        key: Some(*key),
                        addr: addr.to_string(),
                    };
                    return Ok(Session::new(peer, Box::new(tx), Box::new(rx)));
                }
                Ok(Err(e)) => last_err = e,
                Err(_) => last_err = NetError::Handshake(HandshakeFailure::Timeout),
            }
        }
        Err(last_err)
    }

    async fn accept(
        &self,
        stream: Stream,
        addr: String,
        ctx: &Ctx,
    ) -> Result<Session, HandshakeFailure> {
        let (name, key, tx, rx) = self.respond(stream, ctx).await?;
        let peer = Peer {
            name,
            key: Some(key),
            addr,
        };
        Ok(Session::new(peer, Box::new(tx), Box::new(rx)))
    }
}

// --- the endpoint ---------------------------------------------------------------------------

impl SecureEndpoint<Noise> {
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
        Self::noise(name.into(), key, default_psk, peers, config, Net::Tcp)
    }

    /// Like [`NoiseEndpoint::new`](crate::NoiseEndpoint), over the streams of `network`
    /// instead of TCP.
    ///
    /// # Panics
    ///
    /// If `name` is longer than 255 bytes.
    pub fn with_network(
        name: impl Into<String>,
        key: PrivateKey,
        default_psk: Option<Psk>,
        peers: Vec<PeerConfig>,
        config: NetConfig,
        network: Arc<dyn Network>,
    ) -> Arc<Self> {
        let net = Net::Custom(network);
        Self::noise(name.into(), key, default_psk, peers, config, net)
    }

    fn noise(
        name: String,
        key: PrivateKey,
        default_psk: Option<Psk>,
        peers: Vec<PeerConfig>,
        config: NetConfig,
        net: Net,
    ) -> Arc<Self> {
        assert!(name.len() <= MAX_NAME, "node names are at most 255 bytes");
        SecureEndpoint::build(Noise::new(name, key, default_psk, peers), config, net)
    }

    pub fn public_key(&self) -> PublicKey {
        self.security().public_key()
    }

    /// Replaces the local key pair; new sessions use it. Peers must list the new public key.
    pub fn rotate_key(&self, key: PrivateKey) {
        self.security().rotate_key(key);
    }

    pub fn set_peers(&self, peers: Vec<PeerConfig>) {
        self.security().set_peers(peers);
    }

    pub fn add_peer(&self, peer: PeerConfig) {
        self.security().add_peer(peer);
    }

    pub fn remove_peer(&self, name: &str) {
        self.security().remove_peer(name);
    }

    pub fn peers(&self) -> Vec<PeerConfig> {
        self.security().peers()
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
