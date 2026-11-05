//! # vkv-resp
//!
//! A RESP2 listener for a vkv [`Keyspace`](vkv_core::Keyspace), for debugging with `valkey-cli`,
//! for running existing RESP clients against vkv, and for differential tests.
//!
//! Besides the keyspace commands of [`cmd`], it implements the connection commands
//! clients need (`AUTH`, `HELLO 2`, `CLIENT`, `SELECT 0`, `INFO`, `COMMAND`, `QUIT`, ...) and
//! process-local streams (`XADD`, `XREAD [BLOCK]`, `XRANGE`, `XREVRANGE`, `XLEN`).
//!
//! Bind it to `127.0.0.1` or set a password: it is not meant to be exposed.

pub mod cmd;
pub mod protocol;
mod server;
pub mod streams;

pub use protocol::Limits;
pub use server::{Backend, BoxFuture, EffectSink, RespConfig, RespServer};
