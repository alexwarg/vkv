//! Layer 1: the byte streams between nodes. TCP by default, or a [`Network`] of the
//! application, e.g. Unix sockets, a proxy, or [`MemNetwork`] in tests. The security layer runs
//! its handshake over a [`Stream`], then a session uses its two halves independently.

use std::future::Future;
use std::io;
use std::net::IpAddr;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::{TcpListener, TcpStream};

pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// A byte stream between two nodes.
pub trait AsyncStream: AsyncRead + AsyncWrite + Send + Unpin + 'static {}

impl<T: AsyncRead + AsyncWrite + Send + Unpin + 'static> AsyncStream for T {}

pub type BoxStream = Box<dyn AsyncStream>;

/// How the byte streams between nodes are opened and accepted, if not over TCP. Addresses are
/// in the form the network understands, e.g. `host:port` or a socket path.
pub trait Network: Send + Sync + 'static {
    /// Opens a stream to `addr`.
    fn connect<'a>(&'a self, addr: &'a str) -> BoxFuture<'a, io::Result<BoxStream>>;

    /// Starts accepting streams at `addr`.
    fn bind<'a>(&'a self, addr: &'a str) -> BoxFuture<'a, io::Result<Box<dyn Acceptor>>>;
}

/// A stream accepted by an [`Acceptor`].
pub struct Accepted {
    pub stream: BoxStream,
    /// Where it comes from, for the session's [`Peer`](crate::Peer) and logs.
    pub addr: String,
    /// The remote IP, if there is one: handshakes are rate limited per IP.
    pub ip: Option<IpAddr>,
}

/// Accepts the streams of a [`Network`] at one address.
pub trait Acceptor: Send + 'static {
    /// The address it accepts at, e.g. with the port the system chose.
    fn local_addr(&self) -> String;

    /// The next stream. `None` once the acceptor is closed for good.
    fn accept(&mut self) -> BoxFuture<'_, io::Result<Option<Accepted>>>;
}

/// The network of an endpoint: TCP without indirection, or the application's.
#[derive(Clone)]
pub(crate) enum Net {
    Tcp,
    Custom(Arc<dyn Network>),
}

impl Net {
    /// Opens a stream to `addr`.
    pub(crate) async fn connect(&self, addr: &str) -> io::Result<Stream> {
        match self {
            Net::Tcp => {
                let stream = TcpStream::connect(addr).await?;
                stream.set_nodelay(true).ok();
                Ok(Stream::Tcp(stream))
            }
            Net::Custom(net) => Ok(Stream::Custom(net.connect(addr).await?)),
        }
    }

    pub(crate) async fn bind(&self, addr: &str) -> io::Result<Incoming> {
        match self {
            Net::Tcp => Ok(Incoming::Tcp(TcpListener::bind(addr).await?)),
            Net::Custom(net) => Ok(Incoming::Custom(net.bind(addr).await?)),
        }
    }
}

/// The streams coming in at one address.
pub(crate) enum Incoming {
    Tcp(TcpListener),
    Custom(Box<dyn Acceptor>),
}

impl Incoming {
    pub(crate) fn local_addr(&self) -> io::Result<String> {
        match self {
            Incoming::Tcp(l) => Ok(l.local_addr()?.to_string()),
            Incoming::Custom(a) => Ok(a.local_addr()),
        }
    }

    /// The next stream, where it comes from, and its IP if known. `None` once closed.
    pub(crate) async fn accept(&mut self) -> io::Result<Option<(Stream, String, Option<IpAddr>)>> {
        match self {
            Incoming::Tcp(l) => {
                let (stream, addr) = l.accept().await?;
                stream.set_nodelay(true).ok();
                Ok(Some((
                    Stream::Tcp(stream),
                    addr.to_string(),
                    Some(addr.ip()),
                )))
            }
            Incoming::Custom(a) => Ok(a
                .accept()
                .await?
                .map(|x| (Stream::Custom(x.stream), x.addr, x.ip))),
        }
    }
}

/// A stream of the network: TCP, or one of the application.
pub(crate) enum Stream {
    Tcp(TcpStream),
    Custom(BoxStream),
}

/// The halves of a stream, for the two halves of a session.
pub(crate) enum ReadHalf {
    Tcp(tokio::net::tcp::OwnedReadHalf),
    Custom(tokio::io::ReadHalf<BoxStream>),
}

pub(crate) enum WriteHalf {
    Tcp(tokio::net::tcp::OwnedWriteHalf),
    Custom(tokio::io::WriteHalf<BoxStream>),
}

impl Stream {
    /// The halves of a session: the receiving and the sending side.
    pub(crate) fn split(self) -> (ReadHalf, WriteHalf) {
        match self {
            Stream::Tcp(s) => {
                let (r, w) = s.into_split();
                (ReadHalf::Tcp(r), WriteHalf::Tcp(w))
            }
            Stream::Custom(s) => {
                let (r, w) = tokio::io::split(s);
                (ReadHalf::Custom(r), WriteHalf::Custom(w))
            }
        }
    }
}

/// `AsyncRead` for an enum of readers: each call goes to the variant's.
macro_rules! read_by_variant {
    ($ty:ident) => {
        impl AsyncRead for $ty {
            fn poll_read(
                self: Pin<&mut Self>,
                cx: &mut Context<'_>,
                buf: &mut ReadBuf<'_>,
            ) -> Poll<io::Result<()>> {
                match self.get_mut() {
                    $ty::Tcp(s) => Pin::new(s).poll_read(cx, buf),
                    $ty::Custom(s) => Pin::new(s).poll_read(cx, buf),
                }
            }
        }
    };
}

/// `AsyncWrite` for an enum of writers: each call goes to the variant's.
macro_rules! write_by_variant {
    ($ty:ident) => {
        impl AsyncWrite for $ty {
            fn poll_write(
                self: Pin<&mut Self>,
                cx: &mut Context<'_>,
                buf: &[u8],
            ) -> Poll<io::Result<usize>> {
                match self.get_mut() {
                    $ty::Tcp(s) => Pin::new(s).poll_write(cx, buf),
                    $ty::Custom(s) => Pin::new(s).poll_write(cx, buf),
                }
            }

            fn poll_write_vectored(
                self: Pin<&mut Self>,
                cx: &mut Context<'_>,
                bufs: &[io::IoSlice<'_>],
            ) -> Poll<io::Result<usize>> {
                match self.get_mut() {
                    $ty::Tcp(s) => Pin::new(s).poll_write_vectored(cx, bufs),
                    $ty::Custom(s) => Pin::new(s).poll_write_vectored(cx, bufs),
                }
            }

            fn is_write_vectored(&self) -> bool {
                match self {
                    $ty::Tcp(s) => s.is_write_vectored(),
                    $ty::Custom(s) => s.is_write_vectored(),
                }
            }

            fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
                match self.get_mut() {
                    $ty::Tcp(s) => Pin::new(s).poll_flush(cx),
                    $ty::Custom(s) => Pin::new(s).poll_flush(cx),
                }
            }

            fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
                match self.get_mut() {
                    $ty::Tcp(s) => Pin::new(s).poll_shutdown(cx),
                    $ty::Custom(s) => Pin::new(s).poll_shutdown(cx),
                }
            }
        }
    };
}

read_by_variant!(Stream);
read_by_variant!(ReadHalf);
write_by_variant!(Stream);
write_by_variant!(WriteHalf);
