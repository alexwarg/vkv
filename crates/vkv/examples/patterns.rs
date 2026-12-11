//! Application patterns on the node API: `cargo run -p vkv --example patterns`
//!
//! - cache-aside: read the cache, load from the source on a miss, store with a TTL
//! - single-use tokens: `GETDEL` hands a value out exactly once
//! - optimistic updates: `SET … IFEQ` retries until no one else wrote in between
//! - a lock with an owner token: `SET NX PX` to take it, `DELIFEQ` to release only your own
//! - a rate limiter: `INCREX` with a bound and a window
//!
//! With Raft, every one of these holds across the whole cluster: the conditional writes are
//! decided by the log, not by the node that received them.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use vkv::{Expiry, IncrEx, IncrExBy, IncrExReply, Node, SetOpts, Val};

/// A slow source of truth, e.g. a database. Counts its loads.
struct Database {
    loads: AtomicUsize,
}

impl Database {
    async fn load_user(&self, id: u64) -> String {
        // stands in for the query's round trip
        tokio::task::yield_now().await;
        self.loads.fetch_add(1, Ordering::Relaxed);
        format!("{{\"id\":{id},\"name\":\"user {id}\"}}")
    }
}

/// Cache-aside: the cache first, the database on a miss, then cached for 5 minutes.
async fn user(node: &Node, db: &Database, id: u64) -> vkv::Result<Val> {
    let key = format!("user:{id}");
    if let Some(v) = node.get(&key).await? {
        return Ok(v);
    }
    let json = db.load_user(id).await;
    node.set(&key, json.as_str(), SetOpts::new().ex(300))
        .await?;
    Ok(node.get(&key).await?.expect("just stored"))
}

/// Adds `n` to a number stored as text, with optimistic concurrency: write only if the value
/// is still the one read, else read again and retry.
async fn add(node: &Node, key: &str, n: i64) -> vkv::Result<i64> {
    loop {
        let old = node.get(key).await?;
        let cur: i64 = old
            .as_deref()
            .map_or(0, |b| std::str::from_utf8(b).unwrap().parse().unwrap());
        let new = (cur + n).to_string();
        let opts = match &old {
            Some(v) => SetOpts::new().if_eq(v.clone()),
            None => SetOpts::new().nx(),
        };
        if node.set(key, new.as_str(), opts).await?.applied {
            return Ok(cur + n);
        }
        // someone else won the race: read the new value and try again
    }
}

/// Takes the lock for `ttl_ms` (so a crashed holder cannot keep it forever) if it is free.
async fn lock(node: &Node, name: &str, owner: &str, ttl_ms: i64) -> vkv::Result<bool> {
    Ok(node
        .set(name, owner, SetOpts::new().nx().px(ttl_ms))
        .await?
        .applied)
}

/// Releases the lock only if `owner` still holds it (it may have expired and been taken).
async fn unlock(node: &Node, name: &str, owner: &str) -> vkv::Result<bool> {
    Ok(node.del_if_eq(name, owner).await? == 1)
}

/// At most `limit` calls per `window_secs` per client; `true` if this call is allowed.
async fn allow(node: &Node, client: &str, limit: i64, window_secs: i64) -> vkv::Result<bool> {
    let args = IncrEx {
        by: IncrExBy::Int {
            by: 1,
            lbound: None,
            ubound: Some(limit),
        },
        expiry: Expiry::Ex(window_secs),
        enx: true, // the window starts with the first call
        ..IncrEx::default()
    };
    match node.incr_ex(format!("rate:{client}"), args).await? {
        IncrExReply::Int { applied, .. } => Ok(applied == 1),
        IncrExReply::Float { .. } => unreachable!("BYINT"),
    }
}

#[tokio::main]
async fn main() -> vkv::Result<()> {
    let node = Node::builder()
        .node_id("patterns")
        .start()
        .await
        .expect("start");

    // --- cache-aside -------------------------------------------------------------------------
    let db = Database {
        loads: AtomicUsize::new(0),
    };
    for _ in 0..3 {
        let u = user(&node, &db, 7).await?;
        println!("user 7: {}", String::from_utf8_lossy(&u));
    }
    assert_eq!(
        db.loads.load(Ordering::Relaxed),
        1,
        "loaded once, then cached"
    );
    // invalidate after the source changed: the next read loads again
    node.del(&["user:7"]).await?;
    user(&node, &db, 7).await?;
    assert_eq!(db.loads.load(Ordering::Relaxed), 2);

    // --- single-use token --------------------------------------------------------------------
    node.set("authcode:abc", "client=app;user=7", SetOpts::new().ex(60))
        .await?;
    let first = node.get_del("authcode:abc").await?;
    let second = node.get_del("authcode:abc").await?;
    assert!(first.is_some() && second.is_none(), "redeemed exactly once");

    // --- optimistic updates under contention -------------------------------------------------
    let node = Arc::new(node);
    let tasks: Vec<_> = (0..8)
        .map(|_| {
            let node = node.clone();
            tokio::spawn(async move {
                for _ in 0..25 {
                    add(&node, "balance", 1).await.unwrap();
                }
            })
        })
        .collect();
    for t in tasks {
        t.await.unwrap();
    }
    assert_eq!(
        node.get("balance").await?.as_deref(),
        Some(&b"200"[..]),
        "no update lost"
    );
    println!("balance after 8 x 25 concurrent increments: 200");

    // --- a lock with an owner token ----------------------------------------------------------
    assert!(lock(&node, "lock:report", "worker-1", 5_000).await?);
    assert!(
        !lock(&node, "lock:report", "worker-2", 5_000).await?,
        "held"
    );
    assert!(
        !unlock(&node, "lock:report", "worker-2").await?,
        "not the owner"
    );
    assert!(unlock(&node, "lock:report", "worker-1").await?);
    assert!(
        lock(&node, "lock:report", "worker-2", 5_000).await?,
        "free again"
    );

    // --- rate limiter ------------------------------------------------------------------------
    let allowed = {
        let mut n = 0;
        for _ in 0..10 {
            n += usize::from(allow(&node, "10.0.0.1", 5, 60).await?);
        }
        n
    };
    assert_eq!(allowed, 5);
    assert!(
        allow(&node, "10.0.0.2", 5, 60).await?,
        "another client, its own window"
    );
    println!("rate limiter: 5 of 10 calls allowed");

    println!("patterns: all assertions passed");
    node.shutdown();
    Ok(())
}
