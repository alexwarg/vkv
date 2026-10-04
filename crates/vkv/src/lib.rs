//! # vkv
//!
//! An embeddable, Valkey-compatible in-process cache.
//!
//! ```no_run
//! # async fn demo() -> std::io::Result<()> {
//! use vkv::{Node, SetOpts};
//! let node = Node::builder().node_id("node-0").max_memory(256 << 20).start().await?;
//! let ks = node.keyspace();
//! ks.local().set("k", "v", SetOpts::new().ex(60)).unwrap();
//! assert_eq!(ks.get(b"k").as_deref(), Some(&b"v"[..]));
//! println!("{:?}", node.health().status);
//! # Ok(()) }
//! ```
//!
//! Features: `resp` (RESP2 listener), `http` (health, status and Prometheus endpoints),
//! `metrics` (emit through the `metrics` facade).

mod health;
#[cfg(feature = "http")]
mod http;
#[cfg(feature = "metrics")]
mod metrics;
mod node;
mod status;

pub use health::{Check, Health, HealthConfig, Status};
#[cfg(feature = "http")]
pub use http::HttpConfig;
pub use node::{GcConfig, MmSetup, Node, NodeBuilder};
pub use status::{
    ClusterStatus, KeyspaceStatus, MmPeerStatus, MmStatus, NodeInfo, NodeStatus, RespStatus,
    TransportStatus, prometheus,
};
pub use vkv_core::{self as core, Eviction, Keyspace, Scope, SetOpts};
pub use vkv_mm as mm;
pub use vkv_net as net;
#[cfg(feature = "resp")]
pub use vkv_resp as resp;
