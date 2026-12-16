//! Layer 1: the byte streams between nodes, TCP for now. The security layer runs its handshake
//! over a [`Stream`], then a session uses its two halves independently.

use std::io;
use std::net::SocketAddr;
use tokio::net::{TcpListener, TcpStream};

pub(crate) type Stream = TcpStream;
pub(crate) type ReadHalf = tokio::net::tcp::OwnedReadHalf;
pub(crate) type WriteHalf = tokio::net::tcp::OwnedWriteHalf;

/// Opens a stream to `addr`.
pub(crate) async fn connect(addr: SocketAddr) -> io::Result<Stream> {
    let stream = TcpStream::connect(addr).await?;
    stream.set_nodelay(true).ok();
    Ok(stream)
}

pub(crate) fn split(stream: Stream) -> (ReadHalf, WriteHalf) {
    stream.into_split()
}

/// Accepts the streams from other nodes.
pub(crate) struct Acceptor {
    listener: TcpListener,
}

impl Acceptor {
    pub(crate) async fn bind(addr: SocketAddr) -> io::Result<Self> {
        Ok(Self {
            listener: TcpListener::bind(addr).await?,
        })
    }

    pub(crate) fn local_addr(&self) -> io::Result<SocketAddr> {
        self.listener.local_addr()
    }

    /// The next stream and the address it comes from.
    pub(crate) async fn accept(&self) -> io::Result<(Stream, SocketAddr)> {
        let (stream, addr) = self.listener.accept().await?;
        stream.set_nodelay(true).ok();
        Ok((stream, addr))
    }
}
