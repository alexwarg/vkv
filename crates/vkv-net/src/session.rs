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

    /// Like [`SendHalf::start_send`], but the half takes the buffer: a layer that frames or
    /// encrypts in place uses its head and tail room instead of copying the message. The
    /// default copies, as [`SendHalf::start_send`] does.
    fn start_send_buf(&mut self, channel: u8, msg: MsgBuf) -> Result<()> {
        self.start_send(channel, msg.body())
    }

    /// Writes what is buffered.
    fn poll_flush(&mut self, cx: &mut Context<'_>) -> Poll<Result<()>>;

    /// Writes what is buffered, then closes the sending direction.
    fn poll_close(&mut self, cx: &mut Context<'_>) -> Poll<Result<()>>;
}

/// A message to send, in a buffer with room in front of it ([`MsgBuf::HEAD`]) and behind it
/// ([`MsgBuf::TAIL`]) for what the transport adds: frame headers in front, an authentication
/// tag behind. Given to [`Sender::send_buf`], the transport frames and encrypts it there,
/// without copying it.
///
/// The message is written into it like into a `Vec<u8>` (`extend_from_slice`, [`Extend`],
/// [`std::io::Write`], [`bytes::BufMut`], e.g. `postcard::to_extend`). The capacity given to
/// [`MsgBuf::with_capacity`] keeps the tail room free; a message that grows beyond it may
/// cost the transport a reallocation.
#[derive(Clone)]
pub struct MsgBuf {
    /// `HEAD` reserved bytes, then the message.
    buf: Vec<u8>,
}

impl MsgBuf {
    /// The room in front of the message.
    pub const HEAD: usize = 8;
    /// The room behind the message.
    pub const TAIL: usize = 16;

    /// An empty message.
    pub fn new() -> Self {
        Self::with_capacity(0)
    }

    /// An empty message with room for `len` bytes, plus the head and tail room.
    pub fn with_capacity(len: usize) -> Self {
        let mut buf = Vec::with_capacity(Self::HEAD + len + Self::TAIL);
        buf.resize(Self::HEAD, 0);
        MsgBuf { buf }
    }

    /// A message in a buffer that the transport kept, emptied.
    pub(crate) fn reuse(mut buf: Vec<u8>) -> Self {
        buf.clear();
        buf.resize(Self::HEAD, 0);
        MsgBuf { buf }
    }

    #[inline]
    pub fn body(&self) -> &[u8] {
        &self.buf[Self::HEAD..]
    }

    #[inline]
    pub fn body_mut(&mut self) -> &mut [u8] {
        &mut self.buf[Self::HEAD..]
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.buf.len() - Self::HEAD
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn clear(&mut self) {
        self.buf.truncate(Self::HEAD);
    }

    /// Room for `additional` more bytes of the message, and the tail room.
    pub fn reserve(&mut self, additional: usize) {
        self.buf.reserve(additional + Self::TAIL);
    }

    #[inline]
    pub fn extend_from_slice(&mut self, bytes: &[u8]) {
        self.buf.extend_from_slice(bytes);
    }

    /// The whole buffer: the head room, then the message.
    pub(crate) fn into_vec(self) -> Vec<u8> {
        self.buf
    }
}

impl Default for MsgBuf {
    fn default() -> Self {
        Self::new()
    }
}

impl std::fmt::Debug for MsgBuf {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MsgBuf").field("len", &self.len()).finish()
    }
}

impl Extend<u8> for MsgBuf {
    fn extend<I: IntoIterator<Item = u8>>(&mut self, iter: I) {
        self.buf.extend(iter);
    }
}

impl<'a> Extend<&'a u8> for MsgBuf {
    fn extend<I: IntoIterator<Item = &'a u8>>(&mut self, iter: I) {
        self.buf.extend(iter);
    }
}

// SAFETY: every method passes on to the `Vec<u8>` behind the head room, whose `BufMut` keeps
// the contract; the head room before it is never handed out.
unsafe impl bytes::BufMut for MsgBuf {
    #[inline]
    fn remaining_mut(&self) -> usize {
        self.buf.remaining_mut()
    }

    #[inline]
    unsafe fn advance_mut(&mut self, cnt: usize) {
        // SAFETY: the caller initialized `cnt` bytes of `chunk_mut`, which is the Vec's
        unsafe { self.buf.advance_mut(cnt) }
    }

    #[inline]
    fn chunk_mut(&mut self) -> &mut bytes::buf::UninitSlice {
        self.buf.chunk_mut()
    }

    #[inline]
    fn put_slice(&mut self, src: &[u8]) {
        self.buf.extend_from_slice(src);
    }

    #[inline]
    fn put_u8(&mut self, n: u8) {
        self.buf.push(n);
    }
}

impl std::io::Write for MsgBuf {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.buf.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn write_all(&mut self, bytes: &[u8]) -> std::io::Result<()> {
        self.buf.extend_from_slice(bytes);
        Ok(())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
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

    pub async fn send_buf(&self, channel: u8, msg: MsgBuf) -> Result<()> {
        self.sender.send_buf(channel, msg).await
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

    /// Sends one message on `channel` from a buffer the transport may frame and encrypt in
    /// place. Cancelling it is as safe as cancelling [`Sender::send`].
    pub async fn send_buf(&self, channel: u8, msg: MsgBuf) -> Result<()> {
        let mut half = self.0.lock().await;
        half.start_send_buf(channel, msg)?;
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
