//! Layer 3: sessions. Messages on numbered channels, split into frames of the security layer,
//! with the limits on message size and session age.

use crate::config::NetConfig;
use crate::error::{NetError, Result};
use crate::keys::PublicKey;
use crate::noise::{MAX_FRAGMENT, NoiseReader, NoiseWriter};
use crate::stats::NetStats;
use bytes::{Bytes, BytesMut};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Instant;

/// The last (or only) frame of a message.
pub(crate) const KIND_DATA: u8 = 0;
/// A frame with more of the same message to follow.
pub(crate) const KIND_MORE: u8 = 1;

/// The authenticated remote end of a session.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Peer {
    pub name: String,
    pub key: PublicKey,
    /// Where it was reached, or where it came from, in the form of the network.
    pub addr: String,
}

/// The sending half of a session. Cheap to share: messages are sent whole, one at a time.
pub struct Sender {
    state: tokio::sync::Mutex<NoiseWriter>,
    created: Instant,
    config: Arc<NetConfig>,
    stats: Arc<NetStats>,
}

/// The receiving half of a session.
pub struct Receiver {
    reader: NoiseReader,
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
    pub(crate) fn new(
        peer: Peer,
        writer: NoiseWriter,
        reader: NoiseReader,
        config: &Arc<NetConfig>,
        stats: &Arc<NetStats>,
    ) -> Self {
        let created = Instant::now();
        Session {
            peer,
            sender: Sender {
                state: tokio::sync::Mutex::new(writer),
                created,
                config: config.clone(),
                stats: stats.clone(),
            },
            receiver: Receiver {
                reader,
                created,
                config: config.clone(),
            },
        }
    }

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
    /// Sends one message on `channel`.
    pub async fn send(&self, channel: u8, msg: &[u8]) -> Result<()> {
        if self.created.elapsed() > self.config.reject_after {
            return Err(NetError::Expired);
        }
        if msg.len() > self.config.max_message {
            return Err(NetError::TooLarge);
        }
        let mut st = self.state.lock().await;
        if st.rekey_if_due(&self.config).await? {
            self.stats.rekeys.fetch_add(1, Ordering::Relaxed);
        }
        let mut chunks = msg.chunks(MAX_FRAGMENT).peekable();
        if chunks.peek().is_none() {
            return st.write(KIND_DATA, channel, &[]).await;
        }
        while let Some(chunk) = chunks.next() {
            let kind = if chunks.peek().is_some() {
                KIND_MORE
            } else {
                KIND_DATA
            };
            st.write(kind, channel, chunk).await?;
        }
        Ok(())
    }

    /// Closes the sending direction.
    pub async fn shutdown(&self) -> Result<()> {
        Ok(self.state.lock().await.shutdown().await?)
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
            let Some((kind, ch, body)) = self.reader.read().await? else {
                continue;
            };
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
