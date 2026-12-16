//! Layer 3: sessions. Messages on numbered channels between two authenticated nodes.
//!
//! A session is two halves behind [`SendHalf`] and [`RecvHalf`]: the security layers of this
//! crate implement them, and so can a [`Transport`](crate::Transport) of the application. The
//! halves are poll-based, so a message costs no allocation for the dispatch, and a `send` or
//! `recv` that is cancelled leaves the session intact: what a half has taken stays in its
//! buffers until the next call.

use crate::error::Result;
#[cfg(feature = "noise")]
use crate::keys::PublicKey;
use bytes::Bytes;
use std::future::poll_fn;
use std::task::{Context, Poll};

/// The authenticated remote end of a session.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct Peer {
    pub name: String,
    /// The Noise key it authenticated with; `None` with TLS or a transport of the application.
    #[cfg(feature = "noise")]
    pub key: Option<PublicKey>,
    /// Where it was reached, or where it came from, in the form of the network.
    pub addr: String,
}

impl Peer {
    /// A peer of a transport of the application: authenticated by it as `name`, at `addr`.
    pub fn new(name: impl Into<String>, addr: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            #[cfg(feature = "noise")]
            key: None,
            addr: addr.into(),
        }
    }
}

/// The sending half of a session.
///
/// [`Sender`] calls it under a lock, one message at a time: [`SendHalf::start_send`], then
/// [`SendHalf::poll_flush`] until it is ready. If the caller gives up while flushing, the
/// half keeps what is not written yet and writes it ahead of the next message, so a frame is
/// never cut. After an error, the half fails every further call.
pub trait SendHalf: Send + 'static {
    /// Takes one message on `channel` into the half's buffer: framed, and encrypted if the
    /// layer encrypts. Synchronous; checks the limits (size, session age) and rekeys if due.
    fn start_send(&mut self, channel: u8, msg: &[u8]) -> Result<()>;

    /// Writes what is buffered.
    fn poll_flush(&mut self, cx: &mut Context<'_>) -> Poll<Result<()>>;

    /// Writes what is buffered, then closes the sending direction.
    fn poll_close(&mut self, cx: &mut Context<'_>) -> Poll<Result<()>>;
}

/// The receiving half of a session. Partly read messages stay in the half, so a `recv` that
/// is cancelled loses nothing.
pub trait RecvHalf: Send + 'static {
    /// The next whole message: `(channel, payload)`.
    fn poll_recv(&mut self, cx: &mut Context<'_>) -> Poll<Result<(u8, Bytes)>>;
}

/// The sending half of a session. Shared by reference: messages are sent whole, one at a
/// time.
pub struct Sender(tokio::sync::Mutex<Box<dyn SendHalf>>);

/// The receiving half of a session.
pub struct Receiver(Box<dyn RecvHalf>);

/// An authenticated connection to one peer.
pub struct Session {
    pub peer: Peer,
    pub sender: Sender,
    pub receiver: Receiver,
}

impl Session {
    /// A session with `peer`, authenticated by the transport that made it.
    pub fn new(peer: Peer, sender: Box<dyn SendHalf>, receiver: Box<dyn RecvHalf>) -> Self {
        Session {
            peer,
            sender: Sender(tokio::sync::Mutex::new(sender)),
            receiver: Receiver(receiver),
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
    /// Sends one message on `channel`. Cancelling it never cuts a frame: the message is then
    /// either not sent or sent whole, at the latest ahead of the next one.
    pub async fn send(&self, channel: u8, msg: &[u8]) -> Result<()> {
        let mut half = self.0.lock().await;
        half.start_send(channel, msg)?;
        poll_fn(|cx| half.poll_flush(cx)).await
    }

    /// Writes what is still buffered, then closes the sending direction.
    pub async fn shutdown(&self) -> Result<()> {
        let mut half = self.0.lock().await;
        poll_fn(|cx| half.poll_close(cx)).await
    }
}

impl Receiver {
    /// Receives the next message: `(channel, payload)`.
    pub async fn recv(&mut self) -> Result<(u8, Bytes)> {
        poll_fn(|cx| self.0.poll_recv(cx)).await
    }
}
