//! # vkv-resp
//!
//! A RESP2 listener for a vkv [`Keyspace`](vkv_core::Keyspace), for debugging with `valkey-cli`,
//! for running existing RESP clients against vkv, and for differential tests.
//!
//! Besides the keyspace commands of [`cmd`], it implements the connection commands
//! clients need (`AUTH`, `HELLO 2`, `CLIENT`, `SELECT 0`, `INFO`, `COMMAND`, `QUIT`, ...) and
//! process-local streams (`XADD`, `XREAD [BLOCK]`, `XRANGE`, `XREVRANGE`, `XLEN`).
//!
//! # Intended use
//!
//! Experimental, and meant for development: debugging, existing clients, tests. vkv's
//! production interfaces are the in-process API and the replication between nodes over
//! `vkv-net`. The listener is still built to hold up against clients that misbehave: clients
//! that have not authenticated are limited to small commands, as in Valkey, and the limits of
//! [`Limits`] bound what any client can make it buffer.
//!
//! Keep it on `127.0.0.1` or a trusted network, and set a password ([`RespConfig::password`])
//! whenever more than the local host can reach it. It has no TLS and no ACLs: an
//! authenticated client may run any command, `FLUSHALL` and `CLIENT KILL` included.
//! Connections have no idle timeout, so unauthenticated ones count against
//! [`RespConfig::max_clients`] until they disconnect. Streams are process-local and outside
//! `maxmemory`.

pub mod cmd;
pub mod protocol;
mod server;
pub mod streams;

pub use protocol::Limits;
pub use server::{Backend, BoxFuture, EffectSink, RespConfig, RespServer};
