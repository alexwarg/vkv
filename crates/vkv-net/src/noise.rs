//! Layer 2, Noise: the handshake `Noise_IKpsk2_25519_ChaChaPoly_BLAKE2s` over a stream, and the
//! encrypted frames of a session afterwards, as its [`SendHalf`] and [`RecvHalf`].
//!
//! In the wire format, a frame is a 2-byte big-endian length and a Noise message. Its plaintext
//! is the kind, the channel and the body. The kinds `KIND_REKEY` and `KIND_CONFIRM` stay in this
//! layer, the others are passed up to the session.

use crate::config::NetConfig;
use crate::endpoint::{Ctx, SecureEndpoint, Security};
use crate::error::{HandshakeFailure, NetError, Result};
use crate::keys::{PrivateKey, Psk, PublicKey};
use crate::noise_cipher::{Key, TAG};
use crate::session::{MsgBuf, Peer, RecvHalf, SendHalf, Session};
use crate::stream::{Net, Network, ReadHalf, Stream, WriteHalf};
use bytes::{Buf, Bytes, BytesMut};
use parking_lot::{Mutex, RwLock};
use snow::HandshakeState;
use std::collections::{HashMap, VecDeque};
use std::future::poll_fn;
use std::io::{self, IoSlice};
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll, ready};
use std::time::{Instant, SystemTime, UNIX_EPOCH};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use zeroize::Zeroize;

pub(crate) const PATTERN: &str = "Noise_IKpsk2_25519_ChaChaPoly_BLAKE2s";
const PROLOGUE: &[u8] = b"vkv-net/1";
const PSK_LOCATION: u8 = 2;
/// Largest Noise message.
const MAX_NOISE: usize = 65535;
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

/// A handshake builder. snow's cipher is only used for the handshake; the frames afterwards
/// are [`Key`]'s.
fn builder<'a>() -> snow::Builder<'a> {
    snow::Builder::new(params())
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

/// The bytes of a boundary between two frames of one message that are not in the message's
/// buffer: the tag of the frame before it, then the length and the first two ciphertext bytes
/// of the frame after it.
const SIDE: usize = TAG + 2 + HEADER;
/// The head room the first frame takes: its length, kind and channel.
const _: () = assert!(MsgBuf::HEAD >= 2 + HEADER && MsgBuf::TAIL >= TAG);
/// Slices per write.
const MAX_IOV: usize = 64;
/// Buffers kept for the next messages, and the largest one kept.
const SPARE: usize = 2;
const SPARE_MAX: usize = 256 * 1024;

/// A message sealed in place into its frames. In the wire format: `buf` from the first frame's
/// length (in the head room) to the end of the first fragment; then per further frame the side
/// piece before it and the rest of the frame in `buf`. The last tag is in `buf`'s tail room.
struct Sealed {
    buf: Vec<u8>,
    /// The end of the message in `buf`.
    end: usize,
    /// One per boundary between frames.
    sides: Vec<[u8; SIDE]>,
}

impl Sealed {
    fn frames(&self) -> usize {
        self.sides.len() + 1
    }

    fn wire_len(&self) -> usize {
        self.frames() * (2 + HEADER + TAG) + self.end - MsgBuf::HEAD
    }

    /// The pieces of the frames, in the order of the wire format.
    fn pieces(&self) -> impl Iterator<Item = &[u8]> {
        let n = self.frames();
        (0..n).flat_map(move |i| {
            let at = MsgBuf::HEAD + i * MAX_FRAGMENT;
            let from = if i == 0 { at - HEADER - 2 } else { at };
            let to = if i + 1 == n {
                self.end + TAG
            } else {
                at + MAX_FRAGMENT
            };
            std::iter::once(&self.buf[from..to]).chain(self.sides.get(i).map(|s| &s[..]))
        })
    }
}

/// Seals the message in `buf` (the head room, then the message) in place into frames, with
/// the nonces from `nonce` on: back to front, so a frame's kind and channel can go over the
/// last two plaintext bytes of the fragment before it, which are put back after encrypting.
/// The first two ciphertext bytes there go into the side piece with the tag before them and
/// the frame's length. `kind` is the last frame's, the others are [`KIND_MORE`].
fn seal_message(
    key: &Key,
    nonce: u64,
    kind: u8,
    channel: u8,
    mut buf: Vec<u8>,
    mut sides: Vec<[u8; SIDE]>,
) -> Sealed {
    let end = buf.len();
    let n = (end - MsgBuf::HEAD).div_ceil(MAX_FRAGMENT).max(1);
    buf.resize(end + TAG, 0);
    sides.clear();
    sides.resize(n - 1, [0; SIDE]);
    for i in (0..n).rev() {
        let n_i = nonce + u64::try_from(i).expect("a fragment index fits a nonce");
        let at = MsgBuf::HEAD + i * MAX_FRAGMENT;
        let to = (at + MAX_FRAGMENT).min(end);
        let len = u16::try_from(HEADER + (to - at) + TAG)
            .expect("a fragment fits a Noise message")
            .to_be_bytes();
        let saved = [buf[at - 2], buf[at - 1]];
        buf[at - 2] = if i + 1 == n { kind } else { KIND_MORE };
        buf[at - 1] = channel;
        let tag = key.seal_in_place(n_i, &mut buf[at - HEADER..to]);
        if i + 1 == n {
            buf[to..to + TAG].copy_from_slice(&tag);
        } else {
            sides[i][..TAG].copy_from_slice(&tag);
        }
        if i == 0 {
            buf[at - HEADER - 2..at - HEADER].copy_from_slice(&len);
        } else {
            let side = &mut sides[i - 1];
            side[TAG..TAG + 2].copy_from_slice(&len);
            side[TAG + 2..].copy_from_slice(&buf[at - HEADER..at]);
            buf[at - HEADER..at].copy_from_slice(&saved);
        }
    }
    Sealed { buf, end, sides }
}

/// The sending half of a session: encrypts messages into frames in their buffers, rekeys,
/// writes the frames.
struct NoiseTx {
    w: WriteHalf,
    key: Key,
    nonce: u64,
    rekeyed_at: Instant,
    rekeyed_nonce: u64,
    created: Instant,
    ctx: Ctx,
    /// Sealed messages, the first written up to `sent` bytes.
    queue: VecDeque<Sealed>,
    sent: usize,
    /// Buffers and side pieces of written messages, for the next ones.
    spare_bufs: Vec<Vec<u8>>,
    spare_sides: Vec<Vec<[u8; SIDE]>>,
    failed: bool,
}

impl NoiseTx {
    /// A message buffer for a message of `len` bytes, kept from an earlier one if possible.
    fn buffer(&mut self, len: usize) -> MsgBuf {
        match self.spare_bufs.pop() {
            Some(buf) => {
                let mut m = MsgBuf::reuse(buf);
                m.reserve(len);
                m
            }
            None => MsgBuf::with_capacity(len),
        }
    }

    /// Seals the message in `msg` into frames and queues them.
    fn seal(&mut self, kind: u8, channel: u8, msg: MsgBuf) -> Result<()> {
        let frames = msg.len().div_ceil(MAX_FRAGMENT).max(1);
        // Noise never uses the nonce 2^64-1 (the last one is `next - 1`); rekeying does not
        // reset the counter
        let next = u64::try_from(frames)
            .ok()
            .and_then(|f| self.nonce.checked_add(f))
            .ok_or(NetError::Protocol("nonces used up"))?;
        let sides = self.spare_sides.pop().unwrap_or_default();
        let sealed = seal_message(&self.key, self.nonce, kind, channel, msg.into_vec(), sides);
        self.nonce = next;
        self.queue.push_back(sealed);
        Ok(())
    }

    /// Keeps the buffers of a written message for the next ones.
    fn recycle(&mut self, sealed: Sealed) {
        if self.spare_bufs.len() < SPARE && sealed.buf.capacity() <= SPARE_MAX {
            self.spare_bufs.push(sealed.buf);
        }
        if self.spare_sides.len() < SPARE && sealed.sides.capacity() > 0 {
            self.spare_sides.push(sealed.sides);
        }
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
        let empty = self.buffer(0);
        self.seal(KIND_REKEY, 0, empty)?;
        self.key.rekey();
        self.rekeyed_at = Instant::now();
        self.rekeyed_nonce = self.nonce;
        self.ctx.stats.rekeyed();
        Ok(())
    }

    /// Checks the limits, then seals the message, after a rekey frame if one is due.
    fn message(&mut self, channel: u8, msg: MsgBuf) -> Result<()> {
        if self.failed {
            return Err(NetError::Closed);
        }
        if self.created.elapsed() > self.ctx.config.reject_after {
            return Err(NetError::Expired);
        }
        if msg.len() > self.ctx.config.max_message {
            return Err(NetError::TooLarge);
        }
        let r = self
            .rekey_if_due()
            .and_then(|()| self.seal(KIND_DATA, channel, msg));
        self.failed |= r.is_err();
        r
    }

    /// One frame, written right away (the handshake's confirmation).
    async fn send_frame(&mut self, kind: u8, channel: u8, body: &[u8]) -> Result<()> {
        let mut msg = self.buffer(body.len());
        msg.extend_from_slice(body);
        self.seal(kind, channel, msg)?;
        poll_fn(|cx| self.poll_flush(cx)).await
    }
}

impl SendHalf for NoiseTx {
    fn start_send(&mut self, channel: u8, msg: &[u8]) -> Result<()> {
        if msg.len() > self.ctx.config.max_message {
            return Err(NetError::TooLarge);
        }
        let mut buf = self.buffer(msg.len());
        buf.extend_from_slice(msg);
        self.message(channel, buf)
    }

    fn start_send_buf(&mut self, channel: u8, msg: MsgBuf) -> Result<()> {
        self.message(channel, msg)
    }

    fn poll_flush(&mut self, cx: &mut Context<'_>) -> Poll<Result<()>> {
        while !self.queue.is_empty() {
            let mut iov = [IoSlice::new(&[]); MAX_IOV];
            let mut k = 0;
            let mut skip = self.sent;
            'fill: for sealed in &self.queue {
                for piece in sealed.pieces() {
                    if skip >= piece.len() {
                        skip -= piece.len();
                        continue;
                    }
                    iov[k] = IoSlice::new(&piece[skip..]);
                    skip = 0;
                    k += 1;
                    if k == MAX_IOV {
                        break 'fill;
                    }
                }
            }
            match ready!(Pin::new(&mut self.w).poll_write_vectored(cx, &iov[..k])) {
                Ok(0) => {
                    self.failed = true;
                    return Poll::Ready(Err(io::Error::from(io::ErrorKind::WriteZero).into()));
                }
                Ok(n) => self.sent += n,
                Err(e) => {
                    self.failed = true;
                    return Poll::Ready(Err(e.into()));
                }
            }
            while let Some(len) = self.queue.front().map(Sealed::wire_len) {
                if self.sent < len {
                    break;
                }
                self.sent -= len;
                let sealed = self.queue.pop_front().expect("the front was there");
                self.recycle(sealed);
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
    key: Key,
    nonce: u64,
    created: Instant,
    ctx: Ctx,
    /// Bytes read and not decrypted yet.
    buf: BytesMut,
    /// The message being received, decrypted straight into it: the first frame's kind and
    /// channel, then the bodies of its fragments.
    message: BytesMut,
    channel: Option<u8>,
}

impl NoiseRx {
    /// The next frame, decrypted onto `message`: its kind and channel, and the body's length.
    /// The body of a data frame stays on `message`, any other is taken off again.
    fn poll_frame(&mut self, cx: &mut Context<'_>) -> Poll<Result<(u8, u8, usize)>> {
        loop {
            if self.buf.len() >= 2 {
                let len = usize::from(u16::from_be_bytes([self.buf[0], self.buf[1]]));
                if self.buf.len() >= 2 + len {
                    if len < TAG + HEADER {
                        return Poll::Ready(Err(NetError::Protocol("short frame")));
                    }
                    if self.nonce == u64::MAX {
                        return Poll::Ready(Err(NetError::Protocol("nonces used up")));
                    }
                    let frame = &self.buf[2..2 + len];
                    let r = open_frame(&self.key, self.nonce, frame, &mut self.message);
                    self.buf.advance(2 + len);
                    self.nonce += 1;
                    return Poll::Ready(r);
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

/// Decrypts a frame (ciphertext and tag) onto `message`, straight from the read buffer: the
/// cipher's pass is the only one over the bytes. The frame's kind and channel land on the last
/// [`HEADER`] bytes `message` holds, which are put back afterwards, so the bodies of fragments
/// follow each other; the first frame's kind and channel stay in front until the message is
/// handed out. A frame that is not data is taken off again.
fn open_frame(
    key: &Key,
    nonce: u64,
    frame: &[u8],
    message: &mut BytesMut,
) -> Result<(u8, u8, usize)> {
    let plain = frame.len() - TAG;
    let held = message.len();
    let at = held.saturating_sub(HEADER);
    // nothing to keep in front of a new message
    let mut saved = [0u8; HEADER];
    saved[..held - at].copy_from_slice(&message[at..held]);
    message.reserve(plain);
    message.resize(at + plain, 0);
    key.open(nonce, frame, &mut message[at..])
        .map_err(|_| NetError::Decrypt)?;
    let (kind, channel) = (message[at], message[at + 1]);
    message[at..held].copy_from_slice(&saved[..held - at]);
    if !matches!(kind, KIND_DATA | KIND_MORE) {
        message.truncate(held);
    }
    Ok((kind, channel, plain - HEADER))
}

/// How much is read ahead at least, when no frame is pending.
const READ_AHEAD: usize = 16 * 1024;

impl RecvHalf for NoiseRx {
    fn poll_recv(&mut self, cx: &mut Context<'_>) -> Poll<Result<(u8, Bytes)>> {
        loop {
            if self.created.elapsed() > self.ctx.config.reject_after {
                return Poll::Ready(Err(NetError::Expired));
            }
            let (kind, ch, _) = ready!(self.poll_frame(cx))?;
            match kind {
                KIND_REKEY => self.key.rekey(),
                KIND_CONFIRM => {}
                KIND_DATA | KIND_MORE => {
                    if *self.channel.get_or_insert(ch) != ch {
                        return Poll::Ready(Err(NetError::Protocol("interleaved fragments")));
                    }
                    if self.message.len() - HEADER > self.ctx.config.max_message {
                        return Poll::Ready(Err(NetError::TooLarge));
                    }
                    if kind == KIND_DATA {
                        self.channel = None;
                        let mut message = self.message.split();
                        message.advance(HEADER);
                        return Poll::Ready(Ok((ch, message.freeze())));
                    }
                }
                _ => return Poll::Ready(Err(NetError::Protocol("unknown message kind"))),
            }
        }
    }
}

/// The halves of a session on the keys of a finished handshake.
fn transport(stream: Stream, hs: &mut HandshakeState, ctx: &Ctx) -> Option<(NoiseTx, NoiseRx)> {
    if !hs.is_handshake_finished() {
        return None;
    }
    // the initiator sends with the first key of the split, the responder with the second
    let (mut first, mut second) = hs.dangerously_get_raw_split();
    let (send, recv) = if hs.is_initiator() {
        (Key::new(&first), Key::new(&second))
    } else {
        (Key::new(&second), Key::new(&first))
    };
    first.zeroize();
    second.zeroize();
    let (r, w) = stream.split();
    let now = Instant::now();
    let tx = NoiseTx {
        w,
        key: send,
        nonce: 0,
        rekeyed_at: now,
        rekeyed_nonce: 0,
        created: now,
        ctx: ctx.clone(),
        queue: VecDeque::new(),
        sent: 0,
        spare_bufs: Vec::new(),
        spare_sides: Vec::new(),
        failed: false,
    };
    let rx = NoiseRx {
        r,
        key: recv,
        nonce: 0,
        created: now,
        ctx: ctx.clone(),
        buf: BytesMut::new(),
        message: BytesMut::new(),
        channel: None,
    };
    Some((tx, rx))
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
        let mut hs = builder()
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
        let (mut tx, rx) =
            transport(stream, &mut hs, ctx).ok_or(NetError::Protocol("handshake"))?;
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
        let mut hs: HandshakeState = builder()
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
        let (tx, mut rx) = transport(stream, &mut hs, ctx).ok_or(HandshakeFailure::Malformed)?;

        // wait for the initiator's confirmation, which only decrypts with the same PSK
        let (kind, _, _) = poll_fn(|cx| rx.poll_frame(cx))
            .await
            .map_err(|_| HandshakeFailure::BadPsk)?;
        if kind != KIND_CONFIRM {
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

    /// The frames of a message as the copying path made them: per fragment the length, then
    /// kind, channel and fragment encrypted with the tag.
    fn copied_frames(key: &Key, nonce: u64, kind: u8, channel: u8, msg: &[u8]) -> Vec<u8> {
        let mut out = Vec::new();
        let mut chunks: Vec<&[u8]> = msg.chunks(MAX_FRAGMENT).collect();
        if chunks.is_empty() {
            chunks.push(&[]);
        }
        let last = chunks.len() - 1;
        for (i, chunk) in chunks.into_iter().enumerate() {
            let len = u16::try_from(HEADER + chunk.len() + TAG).unwrap();
            out.extend_from_slice(&len.to_be_bytes());
            let k = if i == last { kind } else { KIND_MORE };
            key.seal(nonce + i as u64, &[k, channel], chunk, &mut out);
        }
        out
    }

    /// Sealed in place, back to front with the side pieces: the same wire format, byte for
    /// byte, as the copying path, for sizes around the fragment length; the side pieces are reused.
    #[test]
    fn sealed_in_place_as_copied() {
        let key = Key::new(&[7; 32]);
        let f = MAX_FRAGMENT;
        let mut sides = Vec::new();
        for size in [
            0,
            1,
            2,
            3,
            f - 2,
            f - 1,
            f,
            f + 1,
            f + 2,
            2 * f,
            2 * f + 1,
            3 * f + 17,
        ] {
            let msg: Vec<u8> = (0..size).map(|i| u8::try_from(i % 251).unwrap()).collect();
            let nonce = u64::try_from(size).unwrap() * 3;
            let mut buf = MsgBuf::with_capacity(size);
            buf.extend_from_slice(&msg);
            let sealed = seal_message(&key, nonce, KIND_DATA, 9, buf.into_vec(), sides);
            let wire: Vec<u8> = sealed.pieces().flatten().copied().collect();
            assert_eq!(wire.len(), sealed.wire_len(), "size {size}");
            assert_eq!(
                wire,
                copied_frames(&key, nonce, KIND_DATA, 9, &msg),
                "size {size}"
            );
            assert_eq!(sealed.frames(), size.div_ceil(f).max(1), "size {size}");
            sides = sealed.sides;
        }
    }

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
        let mut hs = builder()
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
