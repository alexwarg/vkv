//! # vkv-core
//!
//! The storage engine of vkv: an in-process subset of Valkey for
//! use as a cache library.
//!
//! - [`Keyspace`]: sharded ordered keyspace with O(1) shard snapshots (`imbl`)
//! - Valkey-compatible string commands (`GET`, `SET` with all options, `GETDEL`, `DEL`,
//!   `DELIFEQ`, `INCRBY`, TTL reads, `SCAN`), with exact Valkey errors
//! - CRDT counters ([`PnCounter`]) and LWW by [`Stamp`] (HLC + origin + seq) stored inline with
//!   every key, deletion markers kept as entries
//! - [`Effect`]s: what a mutation changed, for replication, and [`Keyspace::apply`] to merge them
//! - lazy and active expiry, deletion marker GC
//! - [`cmd::exec`]: an argv dispatcher with Valkey's argument parsing

pub mod clock;
pub mod cmd;
pub mod codec;
pub mod counter;
pub mod entry;
pub mod error;
pub mod glob;
pub mod hlc;
pub mod keyspace;
pub mod op;
pub mod stamp;

pub use clock::{Clock, ManualClock, SystemClock};
pub use counter::{Part, PnCounter};
pub use entry::{Effect, EffectOp, Entry, Lru, ReadConsistency, Scope, Value};
pub use error::{Error, Result};
pub use hlc::{Hlc, HlcClock};
pub use keyspace::{
    Cond, Config, DelPrefixRun, DropJob, DropOffTask, Eviction, Expiry, GcParams, GcRun, GcStats,
    Keyspace, Out, STEP, SetOpts, SetReply, Snapshot, SnapshotCursor, Stats, Writer,
};
pub use op::{Op, OpResult};
pub use stamp::{OriginId, Stamp};
