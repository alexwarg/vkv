//! A [`Transport`] of the application with poll-based halves: plain frames over
//! [`MemNetwork`], peers named in a first message. No security, only for the test.

use bytes::{Buf, BufMut, Bytes, BytesMut};
use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll, ready};
use tokio::io::{AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadHalf, WriteHalf};
use tokio::sync::mpsc;
use vkv_net::{
    BoxFuture, BoxStream, Listener, MemNetwork, NetError, Network, Peer, RecvHalf, SendHalf,
    Session, Transport, TransportStatus,
};

struct Plain {
    name: String,
    net: Arc<MemNetwork>,
}

/// Frames `[channel u8][len u32 BE][body]`, buffered until flushed.
struct PlainTx {
    w: WriteHalf<BoxStream>,
    out: BytesMut,
}

struct PlainRx {
    r: ReadHalf<BoxStream>,
    buf: BytesMut,
}

impl SendHalf for PlainTx {
    fn start_send(&mut self, channel: u8, msg: &[u8]) -> Result<(), NetError> {
        let len = u32::try_from(msg.len()).map_err(|_| NetError::TooLarge)?;
        self.out.put_u8(channel);
        self.out.put_u32(len);
        self.out.extend_from_slice(msg);
        Ok(())
    }

    fn poll_flush(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), NetError>> {
        while !self.out.is_empty() {
            let n = ready!(Pin::new(&mut self.w).poll_write(cx, &self.out))?;
            if n == 0 {
                return Poll::Ready(Err(io::Error::from(io::ErrorKind::WriteZero).into()));
            }
            self.out.advance(n);
        }
        Pin::new(&mut self.w).poll_flush(cx).map_err(Into::into)
    }

    fn poll_close(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), NetError>> {
        ready!(self.poll_flush(cx))?;
        Pin::new(&mut self.w).poll_shutdown(cx).map_err(Into::into)
    }
}

impl RecvHalf for PlainRx {
    fn poll_recv(&mut self, cx: &mut Context<'_>) -> Poll<Result<(u8, Bytes), NetError>> {
        loop {
            if self.buf.len() >= 5 {
                let len = u32::from_be_bytes(self.buf[1..5].try_into().unwrap()) as usize;
                if self.buf.len() >= 5 + len {
                    let mut frame = self.buf.split_to(5 + len);
                    let channel = frame[0];
                    frame.advance(5);
                    return Poll::Ready(Ok((channel, frame.freeze())));
                }
                self.buf.reserve(5 + len - self.buf.len());
            } else {
                self.buf.reserve(4096);
            }
            let n = ready!(tokio_util::io::poll_read_buf(
                Pin::new(&mut self.r),
                cx,
                &mut self.buf
            ))?;
            if n == 0 {
                return Poll::Ready(Err(NetError::Closed));
            }
        }
    }
}

async fn write_name(s: &mut BoxStream, name: &str) -> io::Result<()> {
    s.write_u8(u8::try_from(name.len()).map_err(io::Error::other)?)
        .await?;
    s.write_all(name.as_bytes()).await
}

async fn read_name(s: &mut BoxStream) -> io::Result<String> {
    let mut name = vec![0; usize::from(s.read_u8().await?)];
    s.read_exact(&mut name).await?;
    String::from_utf8(name).map_err(io::Error::other)
}

fn session(stream: BoxStream, name: String, addr: String) -> Session {
    let (r, w) = tokio::io::split(stream);
    let peer = Peer {
        name,
        key: None,
        addr,
    };
    let tx = PlainTx {
        w,
        out: BytesMut::new(),
    };
    let rx = PlainRx {
        r,
        buf: BytesMut::new(),
    };
    Session::new(peer, Box::new(tx), Box::new(rx))
}

impl Transport for Plain {
    fn name(&self) -> &str {
        &self.name
    }

    fn connect<'a>(
        &'a self,
        addr: &'a str,
        peer: &'a str,
    ) -> BoxFuture<'a, Result<Session, NetError>> {
        Box::pin(async move {
            let mut s = self.net.connect(addr).await?;
            write_name(&mut s, &self.name).await?;
            let name = read_name(&mut s).await?;
            if name != peer {
                return Err(NetError::UnknownPeer(name));
            }
            Ok(session(s, name, addr.to_string()))
        })
    }

    fn listen<'a>(&'a self, addr: &'a str) -> BoxFuture<'a, Result<Listener, NetError>> {
        Box::pin(async move {
            let mut acceptor = self.net.bind(addr).await?;
            let local = acceptor.local_addr();
            let (tx, rx) = mpsc::channel(8);
            let me = self.name.clone();
            tokio::spawn(async move {
                loop {
                    let accepted = tokio::select! {
                        a = acceptor.accept() => a,
                        () = tx.closed() => return,
                    };
                    let Ok(Some(mut a)) = accepted else { return };
                    let Ok(name) = read_name(&mut a.stream).await else {
                        continue;
                    };
                    if write_name(&mut a.stream, &me).await.is_ok() {
                        tx.send(session(a.stream, name, a.addr)).await.ok();
                    }
                }
            });
            Ok(Listener::new(local, rx))
        })
    }

    fn status(&self) -> TransportStatus {
        TransportStatus {
            kind: "plain".to_string(),
            ..TransportStatus::default()
        }
    }
}

fn plain(net: &Arc<MemNetwork>, name: &str) -> Arc<dyn Transport> {
    Arc::new(Plain {
        name: name.to_string(),
        net: net.clone(),
    })
}

#[tokio::test]
async fn sessions_of_a_custom_transport() {
    let net = MemNetwork::new();
    let (a, b) = (plain(&net, "a"), plain(&net, "b"));
    assert_eq!(a.name(), "a");
    assert_eq!(a.status().kind, "plain");

    let mut l = b.listen("b:0").await.unwrap();
    let mut client = a.connect(l.local_addr(), "b").await.unwrap();
    let mut server = l.accept().await.unwrap();
    assert_eq!((client.peer.name.as_str(), client.peer.key), ("b", None));
    assert_eq!(server.peer.name, "a");

    for (ch, len) in [(1u8, 0usize), (2, 5), (3, 300_000)] {
        let msg = vec![ch; len];
        // concurrently: a message larger than the pipe's buffer waits for the reader
        let (sent, got) = tokio::join!(client.send(ch, &msg), server.recv());
        sent.unwrap();
        assert_eq!(got.unwrap(), (ch, Bytes::from(msg.clone())));
        let (sent, got) = tokio::join!(server.send(ch, &msg), client.recv());
        sent.unwrap();
        assert_eq!(got.unwrap(), (ch, Bytes::from(msg)));
    }

    // the split halves are the same sessions
    let (_, sender, _) = client.split();
    sender.send(9, b"x").await.unwrap();
    assert_eq!(server.recv().await.unwrap(), (9, Bytes::from_static(b"x")));
    sender.shutdown().await.unwrap();
    assert!(server.recv().await.is_err());

    let err = a.connect(l.local_addr(), "c").await.err().unwrap();
    assert!(
        matches!(err, NetError::UnknownPeer(ref n) if n == "b"),
        "{err}"
    );
}
