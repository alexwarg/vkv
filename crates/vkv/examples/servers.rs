//! A RESP listener and the HTTP endpoints next to the in-process API:
//! `cargo run -p vkv --features resp,http --example servers`
//!
//! The application keeps using the node in-process; the listeners serve the same keyspace to
//! the outside:
//!
//! - RESP2 (feature `resp`): `valkey-cli`, `redis-cli` and every Redis/Valkey client library,
//!   with `requirepass`-style authentication
//! - HTTP (feature `http`): `/health/live`, `/health/ready`, `/health`, `/status`,
//!   `/status/cluster` (JSON) and `/metrics` (Prometheus), optionally behind a bearer token

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};

use vkv::resp::RespConfig;
use vkv::{HttpConfig, Node, SetOpts};

/// A plain HTTP/1.1 GET, to keep the example free of an HTTP client dependency.
fn http_get(addr: SocketAddr, path: &str, token: &str) -> (String, String) {
    let mut s = TcpStream::connect(addr).expect("connect");
    write!(
        s,
        "GET {path} HTTP/1.1\r\nHost: vkv\r\nAuthorization: Bearer {token}\r\nConnection: close\r\n\r\n"
    )
    .expect("request");
    let mut out = String::new();
    s.read_to_string(&mut out).expect("response");
    let (head, body) = out.split_once("\r\n\r\n").unwrap_or((&out, ""));
    let status = head.lines().next().unwrap_or_default().to_string();
    (status, body.to_string())
}

#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let node = Node::builder()
        .node_id("servers")
        // port 0: any free port; `resp_addr()` / `http_addr()` tell which
        .resp(
            "127.0.0.1:0".parse()?,
            RespConfig {
                password: Some("s3cret".into()),
                ..RespConfig::default()
            },
        )
        .http(HttpConfig {
            bind: "127.0.0.1:0".parse()?,
            bearer_token: Some("t0ken".into()),
        })
        .start()
        .await?;
    let resp = node.resp_addr().expect("resp listener");
    let http = node.http_addr().expect("http listener");
    println!(
        "RESP on {resp} (try: valkey-cli -p {} -a s3cret)",
        resp.port()
    );
    println!("HTTP on {http}");

    // --- RESP: the same keys, seen by a Redis client -------------------------------------------
    node.set("greeting", "hello from the app", SetOpts::new())
        .await?;
    let client = redis::Client::open(format!("redis://:s3cret@{resp}"))?;
    let mut con = client.get_multiplexed_async_connection().await?;
    let v: String = redis::cmd("GET")
        .arg("greeting")
        .query_async(&mut con)
        .await?;
    assert_eq!(v, "hello from the app");
    let _: () = redis::cmd("SET")
        .arg("from-cli")
        .arg("hi")
        .arg("EX")
        .arg(60)
        .query_async(&mut con)
        .await?;
    // ... and the application sees what the client wrote
    assert_eq!(node.get("from-cli").await?.as_deref(), Some(&b"hi"[..]));
    let n: i64 = redis::cmd("INCRBY")
        .arg("hits")
        .arg(5)
        .query_async(&mut con)
        .await?;
    assert_eq!(n, 5);
    println!("RESP: GET, SET EX and INCRBY round-trip with the in-process API");

    // without the password, the server refuses
    let anon = redis::Client::open(format!("redis://{resp}"))?;
    let mut anon = anon.get_multiplexed_async_connection().await?;
    let denied: redis::RedisResult<String> = redis::cmd("GET")
        .arg("greeting")
        .query_async(&mut anon)
        .await;
    assert!(denied.is_err());

    // --- HTTP: probes, status and metrics -------------------------------------------------------
    let (status, _) =
        tokio::task::spawn_blocking(move || http_get(http, "/health/ready", "t0ken")).await?;
    println!("GET /health/ready -> {status}");
    assert!(status.contains("200"));
    let (status, body) =
        tokio::task::spawn_blocking(move || http_get(http, "/status", "t0ken")).await?;
    let json: serde_json::Value = serde_json::from_str(body.trim())?;
    println!("GET /status -> {status}, keys {}", json["keyspace"]["keys"]);
    let (_, metrics) =
        tokio::task::spawn_blocking(move || http_get(http, "/metrics", "t0ken")).await?;
    assert!(metrics.contains("vkv_keys"));
    let (status, _) =
        tokio::task::spawn_blocking(move || http_get(http, "/status", "wrong")).await?;
    println!("GET /status with a wrong token -> {status}");
    assert!(status.contains("401"));

    println!("servers: all assertions passed");
    node.shutdown();
    Ok(())
}
