//! An in-memory [`Network`]: streams are pipes within the process. For tests, and for nodes in
//! one process.

use crate::stream::{Accepted, Acceptor, BoxFuture, BoxStream, Network};
use parking_lot::Mutex;
use std::collections::HashMap;
use std::io;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use tokio::sync::mpsc;

/// Bytes a pipe buffers per direction before the writer waits.
const PIPE_BUFFER: usize = 256 * 1024;

/// Streams between endpoints in the same process. Addresses are any strings; one ending in
/// `:0` is replaced by a free one when bound, like port 0 with TCP.
#[derive(Default)]
pub struct MemNetwork {
    inner: Arc<Inner>,
}

#[derive(Default)]
struct Inner {
    listeners: Mutex<HashMap<String, mpsc::Sender<Accepted>>>,
    next: AtomicU64,
}

impl MemNetwork {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }
}

impl Network for MemNetwork {
    fn connect<'a>(&'a self, addr: &'a str) -> BoxFuture<'a, io::Result<BoxStream>> {
        Box::pin(async move {
            let refused = || io::Error::from(io::ErrorKind::ConnectionRefused);
            let tx = self
                .inner
                .listeners
                .lock()
                .get(addr)
                .cloned()
                .ok_or_else(refused)?;
            let (local, remote) = tokio::io::duplex(PIPE_BUFFER);
            let n = self.inner.next.fetch_add(1, Ordering::Relaxed);
            let accepted = Accepted {
                stream: Box::new(remote),
                addr: format!("mem-client:{n}"),
                ip: None,
            };
            tx.send(accepted).await.map_err(|_| refused())?;
            Ok(Box::new(local) as BoxStream)
        })
    }

    fn bind<'a>(&'a self, addr: &'a str) -> BoxFuture<'a, io::Result<Box<dyn Acceptor>>> {
        Box::pin(async move {
            let (tx, rx) = mpsc::channel(64);
            let mut listeners = self.inner.listeners.lock();
            let addr = match addr.strip_suffix(":0") {
                Some(host) => loop {
                    let n = self.inner.next.fetch_add(1, Ordering::Relaxed) + 1;
                    let addr = format!("{host}:{n}");
                    if !listeners.contains_key(&addr) {
                        break addr;
                    }
                },
                None if listeners.contains_key(addr) => {
                    return Err(io::ErrorKind::AddrInUse.into());
                }
                None => addr.to_string(),
            };
            listeners.insert(addr.clone(), tx);
            drop(listeners);
            Ok(Box::new(MemAcceptor {
                addr,
                rx,
                inner: self.inner.clone(),
            }) as Box<dyn Acceptor>)
        })
    }
}

struct MemAcceptor {
    addr: String,
    rx: mpsc::Receiver<Accepted>,
    inner: Arc<Inner>,
}

impl Acceptor for MemAcceptor {
    fn local_addr(&self) -> String {
        self.addr.clone()
    }

    fn accept(&mut self) -> BoxFuture<'_, io::Result<Option<Accepted>>> {
        // the network keeps a sender while the address is bound, so this never ends with `None`
        Box::pin(async move { Ok(self.rx.recv().await) })
    }
}

impl Drop for MemAcceptor {
    fn drop(&mut self) {
        let removed = self.inner.listeners.lock().remove(&self.addr);
        drop(removed);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    #[tokio::test]
    async fn pipe_and_addresses() {
        let net = MemNetwork::new();
        let mut a = net.bind("node:0").await.unwrap();
        let b = net.bind("node:0").await.unwrap();
        assert_ne!(a.local_addr(), b.local_addr());
        assert!(a.local_addr().starts_with("node:"));
        assert_eq!(
            net.bind(&a.local_addr()).await.err().unwrap().kind(),
            io::ErrorKind::AddrInUse
        );

        let mut client = net.connect(&a.local_addr()).await.unwrap();
        let mut server = a.accept().await.unwrap().unwrap();
        assert!(server.ip.is_none());
        client.write_all(b"ping").await.unwrap();
        let mut buf = [0u8; 4];
        server.stream.read_exact(&mut buf).await.unwrap();
        assert_eq!(&buf, b"ping");

        let addr = b.local_addr();
        drop(b);
        assert_eq!(
            net.connect(&addr).await.err().unwrap().kind(),
            io::ErrorKind::ConnectionRefused
        );
    }
}
