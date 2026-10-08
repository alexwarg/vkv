//! # vkv-mm
//!
//! Multi-master replication between vkv clusters, modeled on the
//! [Valkey multi-master fork](https://github.com/pes-innovation-lab/valkey)'s
//! `RREPLAY`: frames of effects with HLC timestamps, LWW and CRDT apply, dedupe, optional
//! forwarding, resume from a per-link log, snapshot merges, and causally stable deletion
//! marker GC with watermark merges for stale peers.
//!
//! [`Engine`] is sans-IO; [`driver`] runs it over `vkv-net`.

pub mod driver;
mod engine;
pub mod msg;

pub use driver::{BoxFuture, Driver, EventSink, MM_CHANNEL, PeerAddr, RemoteApplier};
pub use engine::{Apply, Dir, Engine, MmConfig, MmStatus, PeerId, PeerStats, PeerStatus};
pub use msg::{Frame, Msg};
