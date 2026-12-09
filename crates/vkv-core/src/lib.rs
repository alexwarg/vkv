//! # vkv-core
//!
//! The storage engine of vkv: an in-process subset of Valkey for
//! use as a cache library.
//!
//! - [`Keyspace`]: sharded keyspace of persistent hash tries ([`hamt`]) with O(1) shard
//!   snapshots
//! - string commands (`GET`, `SET` with all options, `MSET`, `GETDEL`, `GETEX`, `DEL`,
//!   `DELIFEQ`, `INCRBY`, the `EXPIRE` family, `PERSIST`, TTL reads, `SCAN`), with their
//!   standard replies and errors
//! - the expiry belongs to the version of the value ([`Entry`]): a later `EXPIRE` merges with
//!   concurrent writes from other clusters without undoing them
//! - CRDT counters ([`PnCounter`]) and LWW by [`Stamp`] (HLC + origin + seq) stored inline with
//!   every key, deletion markers kept as entries
//! - [`Effect`]s: what a mutation changed, for replication, and [`Keyspace::apply`] to merge them
//! - lazy and active expiry, deletion marker GC
//!
//! Examples (`cargo run -p vkv-core --example <name>`), each self-checking:
//!
//! - `keyspace`: the keyspace on its own: writers and effects, zero-copy reads, counters,
//!   `MSET`, commands as `Op`s, expiry with a manual clock, listing, stats
//! - `replication`: replicas merging each other's effects over the binary codec: LWW,
//!   CRDT counters, deletion markers, out-of-order and duplicate delivery, marker GC
//! - `maintenance`: snapshots streamed and installed, prefix deletes and marker GC in steps,
//!   memory limits, deterministic replay of a command log
//!
//! The node (Raft, multi-master, persistence, RESP, HTTP) is the `vkv` crate.

pub mod block;
pub mod clock;
pub mod codec;
pub mod counter;
pub mod entry;
pub mod error;
pub mod float;
pub mod glob;
pub mod hamt;
pub mod hlc;
pub mod keyspace;
pub mod op;
pub mod stamp;
pub mod strings;

pub use block::{Key, Kv, Val};
pub use clock::{Clock, ManualClock, SystemClock};
pub use counter::{Part, PnCounter};
pub use entry::{Effect, EffectOp, Effects, Entry, Lru, ReadConsistency, Scope, Value, ValueRef};
pub use error::{Error, Result};
pub use hlc::{Hlc, HlcClock};
pub use keyspace::{
    Cond, Config, DelPrefixRun, DropJob, DropOffTask, Eviction, ExpireCond, ExpireTime, Expiry,
    F64, GcParams, GcRun, GcStats, GetEx, IncrEx, IncrExBy, IncrExReply, Keyspace, Out,
    SCAN_THEN_CURSOR, STEP, SetOpts, SetReply, Snapshot, SnapshotCursor, Stats, Writer,
};
pub use op::{Op, OpResult};
pub use stamp::{OriginId, Stamp};
