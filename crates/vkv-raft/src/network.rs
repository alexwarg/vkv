//! The transport behind Raft: openraft's RPCs plus forwarded writes and read-index requests,
//! over a small [`Transport`] trait. Implemented by an in-memory [`Router`] (tests, simulation)
//! and by `vkv-net` ([`crate::net`]).

use crate::types::{Member, NodeId, Op, Resp, TypeConfig};
use openraft::error::{
    InstallSnapshotError, NetworkError, RPCError, RaftError, RemoteError, Unreachable,
};
use openraft::network::{RPCOption, RaftNetwork, RaftNetworkFactory};
use openraft::raft::{
    AppendEntriesRequest, AppendEntriesResponse, InstallSnapshotRequest, InstallSnapshotResponse,
    VoteRequest, VoteResponse,
};
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Weak};

pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// A request to another member.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum Rpc {
    Append(AppendEntriesRequest<TypeConfig>),
    Snapshot(InstallSnapshotRequest<TypeConfig>),
    Vote(VoteRequest<NodeId>),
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
    Append(Result<AppendEntriesResponse<NodeId>, RaftError<NodeId>>),
    Snapshot(Result<InstallSnapshotResponse<NodeId>, RaftError<NodeId, InstallSnapshotError>>),
    Vote(Result<VoteResponse<NodeId>, RaftError<NodeId>>),
    Write(Result<Resp, String>),
    ReadIndex(Result<u64, String>),
    Status(Result<Vec<u8>, String>),
}

/// Codec for `Vec<Op>` inside serde messages.
mod ops_serde {
    use crate::types::{Op, get_ops, put_ops};
    use bytes::Bytes;
    use serde::{Deserializer, Serializer, de::Error};
    use vkv_core::codec::Dec;

    pub fn serialize<S: Serializer>(ops: &[Op], s: S) -> Result<S::Ok, S::Error> {
        let mut out = Vec::new();
        put_ops(&mut out, ops);
        s.serialize_bytes(&out)
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Vec<Op>, D::Error> {
        let raw: Vec<u8> = serde_bytes_vec(d)?;
        get_ops(&mut Dec::new(Bytes::from(raw))).map_err(|e| D::Error::custom(e.to_string()))
    }

    fn serde_bytes_vec<'de, D: Deserializer<'de>>(d: D) -> Result<Vec<u8>, D::Error> {
        struct V;
        impl<'de> serde::de::Visitor<'de> for V {
            type Value = Vec<u8>;
            fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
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

fn unreachable<E: std::error::Error>(e: &TransportError) -> RPCError<NodeId, Member, E> {
    RPCError::Unreachable(Unreachable::new(e))
}

impl RaftNetwork<TypeConfig> for Network {
    async fn append_entries(
        &mut self,
        rpc: AppendEntriesRequest<TypeConfig>,
        _option: RPCOption,
    ) -> Result<AppendEntriesResponse<NodeId>, RPCError<NodeId, Member, RaftError<NodeId>>> {
        match self
            .transport
            .call(self.target, &self.member, Rpc::Append(rpc))
            .await
        {
            Ok(RpcReply::Append(Ok(r))) => Ok(r),
            Ok(RpcReply::Append(Err(e))) => {
                Err(RPCError::RemoteError(RemoteError::new(self.target, e)))
            }
            Ok(_) => Err(RPCError::Network(NetworkError::new(&TransportError(
                "unexpected reply".into(),
            )))),
            Err(e) => Err(unreachable(&e)),
        }
    }

    async fn install_snapshot(
        &mut self,
        rpc: InstallSnapshotRequest<TypeConfig>,
        _option: RPCOption,
    ) -> Result<
        InstallSnapshotResponse<NodeId>,
        RPCError<NodeId, Member, RaftError<NodeId, InstallSnapshotError>>,
    > {
        match self
            .transport
            .call(self.target, &self.member, Rpc::Snapshot(rpc))
            .await
        {
            Ok(RpcReply::Snapshot(Ok(r))) => Ok(r),
            Ok(RpcReply::Snapshot(Err(e))) => {
                Err(RPCError::RemoteError(RemoteError::new(self.target, e)))
            }
            Ok(_) => Err(RPCError::Network(NetworkError::new(&TransportError(
                "unexpected reply".into(),
            )))),
            Err(e) => Err(unreachable(&e)),
        }
    }

    async fn vote(
        &mut self,
        rpc: VoteRequest<NodeId>,
        _option: RPCOption,
    ) -> Result<VoteResponse<NodeId>, RPCError<NodeId, Member, RaftError<NodeId>>> {
        match self
            .transport
            .call(self.target, &self.member, Rpc::Vote(rpc))
            .await
        {
            Ok(RpcReply::Vote(Ok(r))) => Ok(r),
            Ok(RpcReply::Vote(Err(e))) => {
                Err(RPCError::RemoteError(RemoteError::new(self.target, e)))
            }
            Ok(_) => Err(RPCError::Network(NetworkError::new(&TransportError(
                "unexpected reply".into(),
            )))),
            Err(e) => Err(unreachable(&e)),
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
