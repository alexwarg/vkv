//! Raft over `vkv-net`: requests and replies multiplexed by id on one authenticated
//! session per target, on their own channel.

use crate::network::{
    BoxFuture, Handler, Rpc, RpcReply, Transport, TransportError, decode_reply, decode_rpc,
    reply_size_hint, rpc_size_hint,
};
use crate::types::{Member, NodeId};
use bytes::Bytes;
use parking_lot::Mutex;
use serde::Serialize;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Weak};
use std::time::Duration;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tracing::{debug, warn};
use vkv_net::{Listener, MsgBuf, Sender};

/// The `vkv-net` channel Raft uses (multi-master uses 2).
pub const RAFT_CHANNEL: u8 = 1;
const REQUEST: u8 = 0;
const REPLY: u8 = 1;

/// A request or reply: kind and id, then the body serialized behind them, in a buffer the
/// transport frames and encrypts in place, sized for the body by `size_hint`.
fn message<T: Serialize>(kind: u8, id: u64, body: &T, size_hint: usize) -> MsgBuf {
    let mut m = MsgBuf::with_capacity(9 + size_hint);
    m.extend_from_slice(&[kind]);
    m.extend_from_slice(&id.to_be_bytes());
    postcard::to_extend(body, m).expect("serializable")
}

fn parse(b: &Bytes) -> Option<(u8, u64, Bytes)> {
    if b.len() < 9 {
        return None;
    }
    Some((
        b[0],
        u64::from_be_bytes(b[1..9].try_into().ok()?),
        b.slice(9..),
    ))
}

struct Conn {
    sender: Sender,
    pending: Mutex<HashMap<u64, oneshot::Sender<Bytes>>>,
    next: AtomicU64,
    alive: AtomicBool,
    reader: Mutex<Option<JoinHandle<()>>>,
}

impl Drop for Conn {
    fn drop(&mut self) {
        if let Some(r) = self.reader.get_mut().take() {
            r.abort();
        }
    }
}

/// The connection to one member. Its lock is held while connecting, so calls to that member
/// wait for one connect instead of each making their own.
type Slot = Arc<tokio::sync::Mutex<Option<Arc<Conn>>>>;

/// Client side: calls other members over `vkv-net`.
pub struct NetTransport {
    transport: Arc<dyn vkv_net::Transport>,
    /// A slot per member: a connect that hangs (a host that does not answer, until `timeout`)
    /// holds up calls to that member only, not the heartbeats to the others.
    conns: Mutex<HashMap<NodeId, Slot>>,
    timeout: Duration,
}

impl NetTransport {
    /// Calls over `transport`: an endpoint of vkv-net, or a transport of the application.
    pub fn new(transport: Arc<dyn vkv_net::Transport>, timeout: Duration) -> Arc<Self> {
        Arc::new(Self {
            transport,
            conns: Mutex::new(HashMap::new()),
            timeout,
        })
    }

    async fn conn(&self, target: NodeId, member: &Member) -> Result<Arc<Conn>, TransportError> {
        let slot = self.conns.lock().entry(target).or_default().clone();
        let mut slot = slot.lock().await;
        if let Some(c) = slot.as_ref()
            && c.alive.load(Ordering::Acquire)
        {
            return Ok(c.clone());
        }
        let connect = self.transport.connect(&member.addr, &member.name);
        let session = tokio::time::timeout(self.timeout, connect)
            .await
            .map_err(|_| TransportError(format!("connect to {} timed out", member.name)))?
            .map_err(|e| TransportError(format!("connect to {}: {e}", member.name)))?;
        let (_, sender, mut receiver) = session.split();
        let conn = Arc::new(Conn {
            sender,
            pending: Mutex::new(HashMap::new()),
            next: AtomicU64::new(1),
            alive: AtomicBool::new(true),
            reader: Mutex::new(None),
        });
        let weak = Arc::downgrade(&conn);
        let reader = tokio::spawn(async move {
            loop {
                let msg = receiver.recv().await;
                let Some(c) = weak.upgrade() else { return };
                match msg {
                    Ok((RAFT_CHANNEL, b)) => {
                        if let Some((REPLY, id, body)) = parse(&b)
                            && let Some(tx) = c.pending.lock().remove(&id)
                        {
                            tx.send(body).ok();
                        }
                    }
                    Ok(_) => {}
                    Err(e) => {
                        debug!(error = %e, "raft connection closed");
                        c.alive.store(false, Ordering::Release);
                        // fail all waiters
                        c.pending.lock().clear();
                        return;
                    }
                }
            }
        });
        *conn.reader.lock() = Some(reader);
        *slot = Some(conn.clone());
        Ok(conn)
    }
}

impl Transport for NetTransport {
    fn call(
        &self,
        target: NodeId,
        member: &Member,
        rpc: Rpc,
    ) -> BoxFuture<'_, Result<RpcReply, TransportError>> {
        let member = member.clone();
        Box::pin(async move {
            let conn = self.conn(target, &member).await?;
            let id = conn.next.fetch_add(1, Ordering::Relaxed);
            let (tx, rx) = oneshot::channel();
            conn.pending.lock().insert(id, tx);
            if let Err(e) = conn
                .sender
                .send_buf(
                    RAFT_CHANNEL,
                    message(REQUEST, id, &rpc, rpc_size_hint(&rpc)),
                )
                .await
            {
                conn.alive.store(false, Ordering::Release);
                conn.pending.lock().remove(&id);
                return Err(TransportError(format!("send to {}: {e}", member.name)));
            }
            match tokio::time::timeout(self.timeout, rx).await {
                Ok(Ok(body)) => decode_reply(&body),
                Ok(Err(_)) => Err(TransportError(format!(
                    "connection to {} closed",
                    member.name
                ))),
                Err(_) => {
                    conn.pending.lock().remove(&id);
                    Err(TransportError(format!(
                        "request to {} timed out",
                        member.name
                    )))
                }
            }
        })
    }
}

/// Server side: answers other members' requests with `handler`. Requests are handled
/// concurrently, so a slow snapshot install doesn't hold up heartbeats.
pub fn serve(mut listener: Listener, handler: Weak<dyn Handler>) -> JoinHandle<()> {
    tokio::spawn(async move {
        while let Some(session) = listener.accept().await {
            let handler = handler.clone();
            let Some(h) = handler.upgrade() else { return };
            if !h.accepts(&session.peer.name) {
                warn!(
                    peer = session.peer.name,
                    addr = %session.peer.addr,
                    "rejecting a Raft connection from a peer that is not a member"
                );
                continue; // dropping the session closes it
            }
            drop(h);
            tokio::spawn(async move {
                let (peer, sender, mut receiver) = session.split();
                let sender = Arc::new(sender);
                loop {
                    let (ch, b) = match receiver.recv().await {
                        Ok(m) => m,
                        Err(e) => {
                            debug!(peer = peer.name, error = %e, "raft peer disconnected");
                            return;
                        }
                    };
                    if ch != RAFT_CHANNEL {
                        continue;
                    }
                    let Some((REQUEST, id, body)) = parse(&b) else {
                        continue;
                    };
                    let Some(h) = handler.upgrade() else { return };
                    let sender = sender.clone();
                    tokio::spawn(async move {
                        let reply = match decode_rpc(&body) {
                            Ok(rpc) => h.handle(rpc).await,
                            Err(e) => {
                                debug!(error = %e, "undecodable raft request");
                                return;
                            }
                        };
                        sender
                            .send_buf(
                                RAFT_CHANNEL,
                                message(REPLY, id, &reply, reply_size_hint(&reply)),
                            )
                            .await
                            .ok();
                    });
                }
            });
        }
    })
}
