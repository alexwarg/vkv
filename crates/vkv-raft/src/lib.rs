//! # vkv-raft
//!
//! Raft inside a vkv cluster, built on openraft 0.10:
//! the keyspace is the state machine, writes are linearizable operations stamped by the leader,
//! reads are linearizable by default (read index), events go through the log, and the leader is
//! the Raft leader.

mod apply;
pub mod net;
pub mod network;
mod node;
pub mod store;
pub mod types;
pub mod wal;

pub use apply::ApplyParallelism;
pub use network::{Handler, Router, Rpc, RpcReply, Transport, TransportError};
pub use node::{Error, RaftConfig, RaftNode, ReadConsistency, StatusSource, cluster_origin};
pub use store::{EVENTS_MAXLEN, Event};
pub use types::{Cmd, Member, NodeId, Op, OpResult, Resp, TypeConfig};
pub use wal::WalSync;
