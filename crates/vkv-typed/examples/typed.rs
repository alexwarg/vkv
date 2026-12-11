//! Typed access with two codecs: `cargo run -p vkv-typed --example typed`
//!
//! - `UserCodec` is the application's global choice for users (a type alias, compile time).
//! - Stats use another codec on another handle, bound to the type with `Value`.
//! - A large value is read in place: the block keeps the encoded buffer, nothing is copied.
//! - Keyspace writes name their writer (`with(ks.local())`); node writes are replicated.

use std::sync::Arc;

use rkyv::{Archive, Serialize};
use vkv::{Node, SetOpts};
use vkv_core::{Config, Keyspace, SystemClock};
use vkv_typed::{Rkyv, TypedExt, Value, Zerocopy};
use zerocopy::little_endian::U64;
use zerocopy::{FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned};

#[derive(Archive, Serialize, Debug)]
struct User {
    id: u64,
    name: String,
    tags: Vec<String>,
}

#[derive(FromBytes, IntoBytes, KnownLayout, Immutable, Unaligned, Debug)]
#[repr(C)]
struct Stats {
    hits: U64,
    misses: U64,
}

// the application's choice of codec for users: one place, checked at compile time
type UserCodec = Rkyv<User>;

// a type bound to its codec: `store.typed_for::<Stats>()`
impl Value for Stats {
    type Codec = Zerocopy<Stats>;
}

fn keyspace() -> Result<(), vkv_typed::Error> {
    let ks = Keyspace::new(Config::default(), Arc::new(SystemClock));

    let users = ks.typed::<UserCodec>();
    let ada = User {
        id: 1,
        name: "ada".into(),
        tags: vec!["admin".into()],
    };
    users.with(ks.local()).set("user:1", &ada, SetOpts::new())?;
    let u = users.get("user:1")?.expect("stored");
    let v = u.view(); // &ArchivedUser, in the block
    println!(
        "keyspace: user {} {} tags={:?}",
        v.id,
        v.name,
        v.tags
            .iter()
            .map(rkyv::string::ArchivedString::as_str)
            .collect::<Vec<_>>()
    );

    let stats = ks.typed_for::<Stats>();
    stats.with(ks.local()).set(
        "stats:a",
        &Stats {
            hits: 10.into(),
            misses: 2.into(),
        },
        SetOpts::new(),
    )?;
    let s = stats.get("stats:a")?.expect("stored");
    println!(
        "keyspace: stats hits={} misses={}",
        s.view().hits,
        s.view().misses
    );

    // a large value: the encoded Vec is kept by the block, and read in place
    let big = User {
        id: 2,
        name: "x".repeat(64 * 1024),
        tags: vec![],
    };
    users.with(ks.local()).set("user:2", &big, SetOpts::new())?;
    let b = users.get("user:2")?.expect("stored");
    println!(
        "keyspace: large user name {} bytes, buffer kept (external): {}",
        b.view().name.len(),
        b.val().is_external()
    );

    // the wrong codec for a key fails the check instead of reading garbage
    let wrong = ks.typed::<UserCodec>().get("stats:a");
    println!("keyspace: stats read as a user: {}", wrong.unwrap_err());
    Ok(())
}

async fn node() -> Result<(), vkv_typed::Error> {
    let node = Node::builder()
        .node_id("n1")
        .cluster_id("example")
        .start()
        .await
        .expect("node");
    let users = node.typed::<UserCodec>();
    let grace = User {
        id: 3,
        name: "grace".into(),
        tags: vec![],
    };
    users.set("user:3", &grace, SetOpts::new()).await?;
    let u = users.get("user:3").await?.expect("stored");
    println!("node: user {} {}", u.view().id, u.view().name);
    // the cheapest read: this node's copy, synchronous
    let u = users.get_local("user:3")?.expect("stored");
    println!("node: local read {}", u.view().name);

    // take once: the key is deleted (cluster-wide atomic with Raft) and the value comes back
    match users.get_del("user:3").await? {
        Some(Ok(u)) => println!("node: taken {}", u.view().name),
        // the key is gone all the same, its bytes are kept in the mismatch
        Some(Err(m)) => println!("node: taken, not a user: {m}"),
        None => println!("node: already taken"),
    }
    Ok(())
}

#[tokio::main]
async fn main() -> Result<(), vkv_typed::Error> {
    keyspace()?;
    node().await
}
