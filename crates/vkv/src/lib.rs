//! # vkv
//!
//! An embeddable, Valkey-compatible in-process cache.
//!
//! ```no_run
//! # async fn demo() -> Result<(), Box<dyn std::error::Error>> {
//! use vkv::{Node, Scope, SetOpts};
//! let node = Node::builder().node_id("node-0").max_memory(256 << 20).start().await?;
//! node.namespace("html:", Scope::Node); // never replicated
//! node.set("session:1", "alice", SetOpts::new().ex(60)).await?;
//! assert_eq!(node.get(b"session:1").await?.as_deref(), Some(&b"alice"[..]));
//! let code = node.get_del("authcode:x").await?; // atomic in the cluster with Raft
//! node.publish(Scope::Cluster, "event").await?;
//! println!("{:?} {:?}", code, node.health().status);
//! # Ok(()) }
//! ```
//!
//! Features: `raft` (default: Raft inside a cluster), `noise` (default: the Noise transport
//! between nodes), `noise-aws` (`noise` with its cipher from aws-lc-rs), `tls` (the mutual
//! TLS 1.3 transport; the application brings rustls' crypto provider), `tls-aws` (`tls` with
//! aws-lc-rs built in), `ktls` (`tls` sessions over TCP on kernel TLS, Linux), `resp` (RESP2
//! listener; experimental, for development), `http` (health, status and Prometheus endpoints;
//! for development and internal monitoring on a trusted network), `metrics` (emit through the
//! `metrics` facade).
//!
//! The production interfaces are the in-process API and the replication between nodes (Raft,
//! multi-master) over Noise or TLS; the RESP listener and the HTTP endpoints are not meant to
//! be exposed beyond `127.0.0.1` or a trusted network. The README's "Security" section has the
//! assumptions.
//!
//! Examples (`cargo run -p vkv --example <name>`), each self-checking:
//!
//! - `basics`: the string commands: `SET` with its options, expiry, `GETDEL`, listing
//! - `counters`: CRDT counters, `INCREX` with bounds and windows
//! - `patterns`: cache-aside, single-use tokens, optimistic updates, locks, rate limits
//! - `scopes_events`: namespaces and scopes, read consistency, publish and subscribe
//! - `raft_cluster`: three Raft members: linearizable reads, once-only `GETDEL`, failover
//! - `multi_region`: two regions over Noise: replication, CRDT merges, `wait_remote`
//! - `tls` (feature `tls-aws`): a Raft cluster and a second region over mutual TLS with a CA
//! - `operations`: memory limit and eviction, health, status, persistence, metrics
//! - `servers` (features `resp,http`): RESP for Valkey clients, HTTP probes and status
//!
//! Typed values read in place and typed tables are in the `vkv-typed` crate.

// the public API is documented, `Result`s with their errors (the workspace leaves both off for
// the internal crates)
#![warn(missing_docs, clippy::missing_errors_doc)]
// without Raft, the API keeps its async signatures (and `self`) with nothing to await
#![cfg_attr(
    not(feature = "raft"),
    allow(
        clippy::unused_async,
        clippy::unused_self,
        reason = "the same API with and without Raft"
    )
)]

mod api;
mod health;
#[cfg(feature = "http")]
mod http;
#[cfg(feature = "metrics")]
mod metrics;
mod node;
mod status;

pub use api::{Error, Event, LeaderInfo, Reads, Result};
pub use health::{Check, Health, HealthConfig, Status};
#[cfg(feature = "http")]
pub use http::HttpConfig;
pub use node::{GcConfig, MmSetup, Node, NodeBuilder, PersistConfig, SaveRule};
#[cfg(feature = "raft")]
pub use node::{RaftSetup, RaftTransport};
pub use status::{
    ClusterStatus, ClusterSummary, KeyspaceStatus, MemberView, MmPeerStatus, MmStatus, NodeInfo,
    NodeStatus, PeerClusterView, PersistStatus, RaftMemberStatus, RaftStatus, RespStatus,
    TransportStatus, prometheus,
};
pub use vkv_core::strings::{Lcs, LcsMatch};
pub use vkv_core::{
    self as core, Eviction, ExpireCond, ExpireTime, Expiry, F64, GetEx, IncrEx, IncrExBy,
    IncrExReply, Keyspace, ReadConsistency, Scope, SetOpts, SetReply,
};
pub use vkv_core::{Key, Kv, Val};
pub use vkv_mm as mm;
pub use vkv_net as net;
pub use vkv_persist as persist;
#[cfg(feature = "raft")]
pub use vkv_raft as raft;
#[cfg(feature = "raft")]
pub use vkv_raft::Member;
#[cfg(feature = "resp")]
pub use vkv_resp as resp;
