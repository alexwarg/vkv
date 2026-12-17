//! The transport behind Raft: openraft's RPCs plus forwarded writes and read-index requests,
//! over a small [`Transport`] trait. Implemented by an in-memory [`Router`] (tests, simulation)
//! and by `vkv-net` ([`crate::net`]).

use crate::types::LogId;
use crate::types::{
    Member, NodeId, Op, Resp, Snapshot, SnapshotMeta, TypeConfig, Vote, entry_size_hint,
};
use openraft::errors::{
    NetworkError, RPCError, RaftError, ReplicationClosed, StreamingError, Unreachable,
};
use openraft::network::{RPCOption, RaftNetworkFactory, RaftNetworkV2};
use openraft::raft::{
    AppendEntriesRequest, AppendError, AppendResult, SnapshotResponse, VoteRequest, VoteResponse,
};
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::io::Cursor;
use std::pin::Pin;
use std::sync::{Arc, Weak};

pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// A request to another member.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum Rpc {
    Append(AppendEntriesRequest<TypeConfig>),
    /// A whole snapshot (VKVRDB bytes) in one request.
    Snapshot {
        vote: Vote,
        meta: SnapshotMeta,
        data: Vec<u8>,
    },
    Vote(VoteRequest<TypeConfig>),
    /// A write forwarded to the leader, which stamps it.
    Write(#[serde(with = "ops_serde")] Vec<Op>),
    /// An event forwarded to the leader (`true`: global).
    Publish(Vec<u8>, bool),
    /// The leader's read index for a linearizable read on a follower.
    ReadIndex,
    /// The member's status for monitoring (opaque bytes from the status source).
    Status,
}

#[derive(Debug, Serialize, Deserialize)]
pub enum RpcReply {
    Append(Result<AppendReply, RaftError<TypeConfig>>),
    Snapshot(Result<SnapshotResponse<TypeConfig>, String>),
    Vote(Result<VoteResponse<TypeConfig>, RaftError<TypeConfig>>),
    Write(Result<Resp, String>),
    ReadIndex(Result<u64, String>),
    Status(Result<Vec<u8>, String>),
}

/// The wire format of openraft's `AppendResult` (which has no serde): the conflict hint, an
/// optional optimization, is not sent.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum AppendReply {
    Ok(Option<LogId>),
    Conflict(LogId),
    HigherVote(Vote),
}

impl From<AppendResult<TypeConfig>> for AppendReply {
    fn from(r: AppendResult<TypeConfig>) -> Self {
        match r {
            Ok(l) => AppendReply::Ok(l),
            Err(AppendError::Conflict { log_id, hint: _ }) => AppendReply::Conflict(log_id),
            Err(AppendError::HigherVote(v)) => AppendReply::HigherVote(v),
        }
    }
}

impl From<AppendReply> for AppendResult<TypeConfig> {
    fn from(r: AppendReply) -> Self {
        match r {
            AppendReply::Ok(l) => Ok(l),
            AppendReply::Conflict(log_id) => Err(AppendError::Conflict { log_id, hint: None }),
            AppendReply::HigherVote(v) => Err(AppendError::HigherVote(v)),
        }
    }
}

/// Codec for `Vec<Op>` inside serde messages.
mod ops_serde {
    use crate::types::{Op, get_ops, put_ops};
    use bytes::Bytes;
    use serde::{Deserializer, Serializer, de::Error};
    use vkv_core::codec::Dec;

    pub(super) fn serialize<S: Serializer>(ops: &[Op], s: S) -> Result<S::Ok, S::Error> {
        crate::types::with_scratch(|buf| put_ops(buf, ops), |bytes| s.serialize_bytes(bytes))
    }

    pub(super) fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Vec<Op>, D::Error> {
        let raw: Vec<u8> = serde_bytes_vec(d)?;
        get_ops(&mut Dec::new(Bytes::from(raw))).map_err(|e| D::Error::custom(e.to_string()))
    }

    fn serde_bytes_vec<'de, D: Deserializer<'de>>(d: D) -> Result<Vec<u8>, D::Error> {
        struct V;
        impl serde::de::Visitor<'_> for V {
            type Value = Vec<u8>;
            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("bytes")
            }
            fn visit_bytes<E: Error>(self, v: &[u8]) -> Result<Vec<u8>, E> {
                Ok(v.to_vec())
            }
            fn visit_byte_buf<E: Error>(self, v: Vec<u8>) -> Result<Vec<u8>, E> {
                Ok(v)
            }
        }
        d.deserialize_byte_buf(V)
    }
}

#[derive(Debug, Clone)]
pub struct TransportError(pub String);

impl std::fmt::Display for TransportError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for TransportError {}

/// Delivers requests to other members.
pub trait Transport: Send + Sync + 'static {
    fn call(
        &self,
        target: NodeId,
        member: &Member,
        rpc: Rpc,
    ) -> BoxFuture<'_, Result<RpcReply, TransportError>>;
}

/// Handles requests from other members (implemented by [`crate::RaftNode`]).
pub trait Handler: Send + Sync + 'static {
    fn handle(self: Arc<Self>, rpc: Rpc) -> BoxFuture<'static, RpcReply>;

    /// Whether the authenticated transport peer `peer` may send requests. The transport's
    /// allowlist may hold more peers than the Raft members, e.g. the multi-master peers of other
    /// clusters when both share one endpoint. Default: everyone the transport lets in.
    fn accepts(&self, peer: &str) -> bool {
        let _ = peer;
        true
    }
}

// --- openraft adapter -----------------------------------------------------------------------

#[derive(Clone)]
pub struct NetworkFactory {
    pub transport: Arc<dyn Transport>,
}

pub struct Network {
    target: NodeId,
    member: Member,
    transport: Arc<dyn Transport>,
}

impl RaftNetworkFactory<TypeConfig> for NetworkFactory {
    type Network = Network;

    async fn new_client(&mut self, target: NodeId, node: &Member) -> Network {
        Network {
            target,
            member: node.clone(),
            transport: self.transport.clone(),
        }
    }
}

fn unreachable(e: impl std::fmt::Display) -> Unreachable<TypeConfig> {
    Unreachable::from_string(e.to_string())
}

fn unexpected() -> NetworkError<TypeConfig> {
    NetworkError::new(&TransportError("unexpected reply".into()))
}

impl RaftNetworkV2<TypeConfig> for Network {
    type SnapshotData = Cursor<Vec<u8>>;

    async fn append_entries(
        &mut self,
        rpc: AppendEntriesRequest<TypeConfig>,
        _option: RPCOption,
    ) -> Result<AppendResult<TypeConfig>, RPCError<TypeConfig>> {
        match self
            .transport
            .call(self.target, &self.member, Rpc::Append(rpc))
            .await
        {
            Ok(RpcReply::Append(Ok(r))) => Ok(r.into()),
            // a remote error (e.g. the target is shutting down) counts as unreachable
            Ok(RpcReply::Append(Err(e))) => Err(RPCError::Unreachable(unreachable(e))),
            Ok(_) => Err(RPCError::Network(unexpected())),
            Err(e) => Err(RPCError::Unreachable(unreachable(e))),
        }
    }

    async fn vote(
        &mut self,
        rpc: VoteRequest<TypeConfig>,
        _option: RPCOption,
    ) -> Result<VoteResponse<TypeConfig>, RPCError<TypeConfig>> {
        match self
            .transport
            .call(self.target, &self.member, Rpc::Vote(rpc))
            .await
        {
            Ok(RpcReply::Vote(Ok(r))) => Ok(r),
            Ok(RpcReply::Vote(Err(e))) => Err(RPCError::Unreachable(unreachable(e))),
            Ok(_) => Err(RPCError::Network(unexpected())),
            Err(e) => Err(RPCError::Unreachable(unreachable(e))),
        }
    }

    async fn full_snapshot(
        &mut self,
        vote: Vote,
        snapshot: Snapshot,
        cancel: impl Future<Output = ReplicationClosed> + Send + 'static,
        _option: RPCOption,
    ) -> Result<SnapshotResponse<TypeConfig>, StreamingError<TypeConfig>> {
        let rpc = Rpc::Snapshot {
            vote,
            meta: snapshot.meta,
            data: snapshot.snapshot.into_inner(),
        };
        let call = self.transport.call(self.target, &self.member, rpc);
        tokio::select! {
            closed = cancel => Err(StreamingError::Closed(closed)),
            reply = call => match reply {
                Ok(RpcReply::Snapshot(Ok(r))) => Ok(r),
                Ok(RpcReply::Snapshot(Err(e))) => Err(StreamingError::Unreachable(unreachable(e))),
                Ok(_) => Err(StreamingError::Network(unexpected())),
                Err(e) => Err(StreamingError::Unreachable(unreachable(e))),
            },
        }
    }
}

// --- in-memory router -----------------------------------------------------------------------

/// Connects nodes in one process, with partitions for tests and the simulation.
#[derive(Default)]
pub struct Router {
    nodes: RwLock<HashMap<NodeId, Weak<dyn Handler>>>,
    /// `(from, to)` pairs that can't reach each other.
    cut: RwLock<HashSet<(NodeId, NodeId)>>,
}

impl Router {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    pub fn register(&self, id: NodeId, handler: Weak<dyn Handler>) {
        self.nodes.write().insert(id, handler);
    }

    pub fn unregister(&self, id: NodeId) {
        self.nodes.write().remove(&id);
    }

    /// Cuts `id` off from everyone (both directions).
    pub fn isolate(&self, id: NodeId) {
        let ids: Vec<NodeId> = self.nodes.read().keys().copied().collect();
        let mut cut = self.cut.write();
        for other in ids {
            if other != id {
                cut.insert((id, other));
                cut.insert((other, id));
            }
        }
    }

    pub fn cut(&self, a: NodeId, b: NodeId) {
        let mut cut = self.cut.write();
        cut.insert((a, b));
        cut.insert((b, a));
    }

    pub fn heal(&self) {
        self.cut.write().clear();
    }

    /// The transport for node `me`.
    pub fn transport(self: &Arc<Self>, me: NodeId) -> Arc<dyn Transport> {
        Arc::new(RouterTransport {
            me,
            router: self.clone(),
        })
    }
}

struct RouterTransport {
    me: NodeId,
    router: Arc<Router>,
}

impl Transport for RouterTransport {
    fn call(
        &self,
        target: NodeId,
        _member: &Member,
        rpc: Rpc,
    ) -> BoxFuture<'_, Result<RpcReply, TransportError>> {
        Box::pin(async move {
            if self.router.cut.read().contains(&(self.me, target)) {
                return Err(TransportError(format!("{} cannot reach {target}", self.me)));
            }
            let handler = self
                .router
                .nodes
                .read()
                .get(&target)
                .and_then(Weak::upgrade);
            let Some(handler) = handler else {
                return Err(TransportError(format!("node {target} is down")));
            };
            let reply = handler.handle(rpc).await;
            // a reply crossing a cut that appeared meanwhile is lost too
            if self.router.cut.read().contains(&(target, self.me)) {
                return Err(TransportError(format!("{target} cannot reach {}", self.me)));
            }
            Ok(reply)
        })
    }
}

/// A coarse upper bound of a request in postcard: sizes the buffer it is serialized into.
pub fn rpc_size_hint(rpc: &Rpc) -> usize {
    64 + match rpc {
        Rpc::Append(req) => req.entries.iter().map(entry_size_hint).sum(),
        Rpc::Snapshot { data, .. } => data.len() + 256,
        Rpc::Write(ops) => crate::types::ops_bound(ops) + 8,
        Rpc::Publish(payload, _) => payload.len() + 8,
        Rpc::Vote(_) | Rpc::ReadIndex | Rpc::Status => 64,
    }
}

/// A coarse upper bound of a reply in postcard.
pub fn reply_size_hint(reply: &RpcReply) -> usize {
    64 + match reply {
        RpcReply::Write(Ok(resp)) => resp.size_bound() + 8,
        RpcReply::Status(Ok(status)) => status.len() + 8,
        _ => 64,
    }
}

/// Encoding of RPCs for a byte transport.
pub fn encode_rpc(rpc: &Rpc) -> Vec<u8> {
    postcard::to_stdvec(rpc).expect("serializable")
}

pub fn decode_rpc(b: &[u8]) -> Result<Rpc, TransportError> {
    postcard::from_bytes(b).map_err(|e| TransportError(format!("bad rpc: {e}")))
}

pub fn encode_reply(r: &RpcReply) -> Vec<u8> {
    postcard::to_stdvec(r).expect("serializable")
}

pub fn decode_reply(b: &[u8]) -> Result<RpcReply, TransportError> {
    postcard::from_bytes(b).map_err(|e| TransportError(format!("bad reply: {e}")))
}
