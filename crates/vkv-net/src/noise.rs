//! Layer 2, Noise: the handshake `Noise_IKpsk2_25519_ChaChaPoly_BLAKE2s` over a stream, and the
//! encrypted frames of a session afterwards.
//!
//! A frame on the wire is a 2-byte big-endian length and a Noise message. Its plaintext is the
//! kind, the channel and the body. The kinds `KIND_REKEY` and `KIND_CONFIRM` stay in this layer,
//! the others are passed up to the session.

use crate::config::NetConfig;
use crate::error::{HandshakeFailure, NetError, Result};
use crate::keys::{PrivateKey, Psk, PublicKey};
use crate::session::{KIND_DATA, KIND_MORE};
use crate::stream::{self, ReadHalf, Stream, WriteHalf};
use parking_lot::{Mutex, RwLock};
use snow::{HandshakeState, StatelessTransportState};
use std::collections::HashMap;
use std::io;
use std::sync::Arc;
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
pub(crate) const MAX_FRAGMENT: usize = MAX_NOISE - TAG - HEADER;
/// Upper bound of handshake message 1: e (32) + encrypted s (48) + encrypted payload (max name
/// 255 + 1 + timestamp 8 + tag 16).
const MAX_MSG1: usize = 32 + 48 + 256 + 8 + TAG;
pub(crate) const MAX_NAME: usize = 255;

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

// --- transport ------------------------------------------------------------------------------

/// The transport keys, shared by both directions of a session for rekeying.
struct Crypto {
    state: RwLock<StatelessTransportState>,
}

/// The sending direction of a session: encrypts frames and rekeys.
pub(crate) struct NoiseWriter {
    w: WriteHalf,
    crypto: Arc<Crypto>,
    nonce: u64,
    rekeyed_at: Instant,
    rekeyed_nonce: u64,
    plain: Vec<u8>,
    cipher: Vec<u8>,
}

impl NoiseWriter {
    fn encrypt(&mut self, kind: u8, channel: u8, chunk: &[u8]) -> Result<usize> {
        self.plain.clear();
        self.plain.push(kind);
        self.plain.push(channel);
        self.plain.extend_from_slice(chunk);
        self.cipher.resize(self.plain.len() + TAG, 0);
        let n = self
            .crypto
            .state
            .read()
            .write_message(self.nonce, &self.plain, &mut self.cipher)
            .map_err(|_| NetError::Protocol("encrypt failed"))?;
        self.nonce += 1;
        Ok(n)
    }

    /// Sends one frame of at most [`MAX_FRAGMENT`] bytes.
    pub(crate) async fn write(&mut self, kind: u8, channel: u8, chunk: &[u8]) -> Result<()> {
        let n = self.encrypt(kind, channel, chunk)?;
        Ok(write_frame(&mut self.w, &self.cipher[..n]).await?)
    }

    /// Rekeys the sending direction if `config` says it is due. `true` if it did.
    pub(crate) async fn rekey_if_due(&mut self, config: &NetConfig) -> Result<bool> {
        if self.rekeyed_at.elapsed() <= config.rekey_after
            && self.nonce - self.rekeyed_nonce < config.rekey_after_messages
        {
            return Ok(false);
        }
        // tell the peer, then switch: it switches after decrypting this frame
        self.write(KIND_REKEY, 0, &[]).await?;
        self.crypto.state.write().rekey_outgoing();
        self.rekeyed_at = Instant::now();
        self.rekeyed_nonce = self.nonce;
        Ok(true)
    }

    pub(crate) async fn shutdown(&mut self) -> io::Result<()> {
        self.w.shutdown().await
    }
}

/// The receiving direction of a session: decrypts frames and follows the peer's rekeying.
pub(crate) struct NoiseReader {
    r: ReadHalf,
    crypto: Arc<Crypto>,
    nonce: u64,
    frame: Vec<u8>,
    plain: Vec<u8>,
}

impl NoiseReader {
    /// The next frame: `(kind, channel, body)`, or `None` for a frame this layer consumed.
    pub(crate) async fn read(&mut self) -> Result<Option<(u8, u8, &[u8])>> {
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
        match self.plain[0] {
            KIND_REKEY => {
                self.crypto.state.write().rekey_incoming();
                Ok(None)
            }
            KIND_CONFIRM => Ok(None),
            kind @ (KIND_DATA | KIND_MORE) => {
                Ok(Some((kind, self.plain[1], &self.plain[HEADER..n])))
            }
            _ => Err(NetError::Protocol("unknown message kind")),
        }
    }
}

fn transport(stream: Stream, state: StatelessTransportState) -> (NoiseWriter, NoiseReader) {
    let (r, w) = stream::split(stream);
    let crypto = Arc::new(Crypto {
        state: RwLock::new(state),
    });
    let writer = NoiseWriter {
        w,
        crypto: crypto.clone(),
        nonce: 0,
        rekeyed_at: Instant::now(),
        rekeyed_nonce: 0,
        plain: Vec::new(),
        cipher: Vec::new(),
    };
    let reader = NoiseReader {
        r,
        crypto,
        nonce: 0,
        frame: Vec::new(),
        plain: Vec::new(),
    };
    (writer, reader)
}

// --- handshake ------------------------------------------------------------------------------

/// This node's Noise identity, the allowed peers, and the replay protection of handshakes.
pub(crate) struct NoiseIdentity {
    name: String,
    key: RwLock<PrivateKey>,
    default_psk: Option<Psk>,
    peers: RwLock<Vec<PeerConfig>>,
    /// Newest handshake timestamp seen per initiator key.
    replay: Mutex<HashMap<PublicKey, u64>>,
    last_ts: Mutex<u64>,
}

impl NoiseIdentity {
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

    pub(crate) fn name(&self) -> &str {
        &self.name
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
    pub(crate) async fn initiate(
        &self,
        mut stream: Stream,
        peer: &PeerConfig,
        key: &PublicKey,
    ) -> Result<(NoiseWriter, NoiseReader)> {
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
        let (mut writer, reader) = transport(stream, state);
        // confirm: proves to the responder that we hold the same PSK
        writer.write(KIND_CONFIRM, 0, &[]).await?;
        Ok((writer, reader))
    }

    /// The responder side of one handshake: the peer's name and key, and the session's halves.
    pub(crate) async fn respond(
        &self,
        mut stream: Stream,
    ) -> Result<(String, PublicKey, NoiseWriter, NoiseReader), HandshakeFailure> {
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
        let (writer, mut reader) = transport(stream, state);

        // wait for the initiator's confirmation, which only decrypts with the same PSK
        let r = &mut reader;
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
        Ok((peer.name, key, writer, reader))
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
