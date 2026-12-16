//! Node health, status and endpoints. Run with `--all-features` for the HTTP and RESP tests.

#![expect(
    clippy::large_futures,
    reason = "awaits node startup: a large future, once"
)]

use std::time::Duration;
use vkv::{Eviction, GcConfig, HealthConfig, Node, SetOpts, Status};

fn fast_health() -> HealthConfig {
    HealthConfig {
        interval: Duration::from_millis(20),
        ..HealthConfig::default()
    }
}

#[tokio::test]
async fn healthy_after_start() {
    let node = Node::builder()
        .node_id("n1")
        .cluster_id("eu")
        .start()
        .await
        .unwrap();
    assert!(node.is_live());
    assert!(node.is_ready());
    let h = node.health();
    assert_eq!(h.status, Status::Healthy, "{h:?}");
    node.keyspace()
        .local()
        .set("k", "v", SetOpts::new())
        .unwrap();
    node.keyspace().get(b"k");
    let s = node.status();
    assert_eq!(
        (
            s.node.node_id.as_str(),
            s.node.cluster_id.as_str(),
            s.node.mode.as_str()
        ),
        ("n1", "eu", "standalone")
    );
    assert_eq!((s.keyspace.keys, s.keyspace.hits), (1, 1));
    let text = node.prometheus();
    for needle in [
        "vkv_up{node=\"n1\",cluster=\"eu\"} 1",
        "vkv_keys{node=\"n1\",cluster=\"eu\",scope=\"all\"} 1",
        "vkv_keyspace_hits_total{node=\"n1\",cluster=\"eu\"} 1",
        "vkv_health_status{node=\"n1\",cluster=\"eu\",check=\"overall\"} 0",
        "# TYPE vkv_evicted_total counter",
    ] {
        assert!(text.contains(needle), "missing {needle} in\n{text}");
    }
    node.shutdown();
    assert!(!node.is_live());
    assert!(!node.is_ready());
}

#[tokio::test]
async fn memory_pressure_degrades_and_recovers() {
    let node = Node::builder()
        .max_memory(64 * 1024)
        .eviction(Eviction::NoEviction)
        .shards(1)
        .health(fast_health())
        .start()
        .await
        .unwrap();
    let mut watch = node.watch_health();
    let ks = node.keyspace();
    let mut i = 0;
    while ks
        .local()
        .set(format!("k{i}"), "x".repeat(500), SetOpts::new())
        .is_ok()
    {
        i += 1;
    }
    tokio::time::timeout(
        Duration::from_secs(2),
        watch.wait_for(|h| h.status == Status::Degraded),
    )
    .await
    .expect("degraded in time")
    .unwrap();
    let check = node.health().check("memory").cloned().unwrap();
    assert_eq!(check.status, Status::Degraded);
    assert!(check.detail.contains("bytes used"), "{}", check.detail);

    ks.local().del_prefix(b"k");
    tokio::time::timeout(
        Duration::from_secs(2),
        watch.wait_for(|h| h.status == Status::Healthy),
    )
    .await
    .expect("recovered in time")
    .unwrap();
}

#[tokio::test]
async fn evictions_degrade_memory() {
    let node = Node::builder()
        .max_memory(32 * 1024)
        .shards(1)
        .health(fast_health())
        .start()
        .await
        .unwrap();
    for i in 0..500 {
        node.keyspace()
            .local()
            .set(format!("k{i}"), "x".repeat(200), SetOpts::new())
            .unwrap();
    }
    let mut watch = node.watch_health();
    tokio::time::timeout(
        Duration::from_secs(2),
        watch.wait_for(|h| h.status == Status::Degraded),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(node.status().keyspace.evicted > 0);
}

#[tokio::test]
async fn deleted_marker_limit_degrades() {
    let node = Node::builder()
        .keep_deleted(true)
        .gc(GcConfig {
            max_deleted: 10,
            interval: Duration::from_millis(20),
            ..GcConfig::default()
        })
        .health(fast_health())
        .start()
        .await
        .unwrap();
    let ks = node.keyspace();
    for i in 0..100 {
        ks.local()
            .set(format!("k{i}"), "v", SetOpts::new())
            .unwrap();
        ks.local().del(&[format!("k{i}")]);
    }
    let mut watch = node.watch_health();
    let h = tokio::time::timeout(
        Duration::from_secs(2),
        watch.wait_for(|h| h.status == Status::Degraded),
    )
    .await
    .unwrap()
    .unwrap()
    .clone();
    assert_eq!(
        h.check("deleted").unwrap().status,
        Status::Degraded,
        "{h:?}"
    );
    tokio::time::sleep(Duration::from_millis(100)).await;
    let s = node.status();
    assert!(
        s.keyspace.deleted_markers <= 10,
        "{}",
        s.keyspace.deleted_markers
    );
    assert!(s.keyspace.deleted_gc_limit >= 90);
}

#[cfg(feature = "noise")]
#[tokio::test]
async fn transport_failures_show_up() {
    use vkv::net::{Endpoint, NetConfig, PeerConfig, PrivateKey};
    let ep = Endpoint::new(
        "b",
        PrivateKey::generate(),
        None,
        vec![],
        NetConfig::default(),
    );
    let node = Node::builder()
        .transport(ep.clone())
        .health(fast_health())
        .start()
        .await
        .unwrap();
    let mut listener = ep.listen("127.0.0.1:0").await.unwrap();
    // an unknown peer tries to connect
    let stranger = Endpoint::new(
        "x",
        PrivateKey::generate(),
        None,
        vec![PeerConfig::new("b", ep.public_key())],
        NetConfig::default(),
    );
    assert!(stranger.connect(listener.local_addr(), "b").await.is_err());
    let mut watch = node.watch_health();
    tokio::time::timeout(
        Duration::from_secs(2),
        watch.wait_for(|h| {
            h.check("transport")
                .is_some_and(|c| c.status == Status::Degraded)
        }),
    )
    .await
    .unwrap()
    .unwrap();
    let t = node.status().transport.unwrap();
    assert_eq!(t.handshake_failures, vec![("unknown_key".to_string(), 1)]);
    assert!(node.prometheus().contains(
        "vkv_handshake_failures_total{node=\"vkv\",cluster=\"default\",reason=\"unknown_key\"} 1"
    ));
    drop(listener.accept());
}

#[cfg(feature = "http")]
mod http {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    async fn get(addr: std::net::SocketAddr, path: &str, token: Option<&str>) -> (u16, String) {
        let mut s = tokio::net::TcpStream::connect(addr).await.unwrap();
        let auth = token
            .map(|t| format!("Authorization: Bearer {t}\r\n"))
            .unwrap_or_default();
        s.write_all(
            format!("GET {path} HTTP/1.1\r\nHost: x\r\n{auth}Connection: close\r\n\r\n").as_bytes(),
        )
        .await
        .unwrap();
        let mut out = String::new();
        s.read_to_string(&mut out).await.unwrap();
        let status = out[9..12].parse().unwrap();
        let body = out
            .split_once("\r\n\r\n")
            .map(|(_, b)| b.to_string())
            .unwrap_or_default();
        (status, body)
    }

    #[tokio::test]
    async fn endpoints() {
        let node = Node::builder()
            .node_id("h1")
            .http(vkv::HttpConfig {
                bind: "127.0.0.1:0".parse().unwrap(),
                bearer_token: Some("t0ken".into()),
            })
            .start()
            .await
            .unwrap();
        let addr = node.http_addr().unwrap();
        assert_eq!(get(addr, "/health", None).await.0, 401);
        assert_eq!(get(addr, "/health", Some("wrong")).await.0, 401);
        let t = Some("t0ken");
        assert_eq!(get(addr, "/health/live", t).await, (200, "live\n".into()));
        let (code, body) = get(addr, "/health/ready", t).await;
        assert_eq!(code, 200);
        let h: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!(h["status"], "healthy");
        let (_, body) = get(addr, "/status", t).await;
        let s: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!(s["node"]["node_id"], "h1");
        let (_, body) = get(addr, "/status/cluster", t).await;
        let c: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!(c["nodes"].as_array().unwrap().len(), 1);
        let (code, body) = get(addr, "/metrics", t).await;
        assert_eq!(code, 200);
        assert!(body.contains("vkv_up{node=\"h1\""));
        assert_eq!(get(addr, "/nope", t).await.0, 404);
        node.shutdown();
    }
}

#[cfg(feature = "resp")]
#[tokio::test]
async fn resp_listener_serves_the_node_keyspace() {
    let node = Node::builder()
        .resp(
            "127.0.0.1:0".parse().unwrap(),
            vkv::resp::RespConfig::default(),
        )
        .start()
        .await
        .unwrap();
    node.keyspace()
        .local()
        .set("from-rust", "1", SetOpts::new())
        .unwrap();
    let url = format!("redis://{}", node.resp_addr().unwrap());
    let mut c = redis::Client::open(url)
        .unwrap()
        .get_multiplexed_async_connection()
        .await
        .unwrap();
    let v: Option<String> = redis::cmd("GET")
        .arg("from-rust")
        .query_async(&mut c)
        .await
        .unwrap();
    assert_eq!(v.as_deref(), Some("1"));
    let _: () = redis::cmd("SET")
        .arg("from-resp")
        .arg("2")
        .query_async(&mut c)
        .await
        .unwrap();
    assert_eq!(
        node.keyspace().get(b"from-resp").as_deref(),
        Some(&b"2"[..])
    );
    assert!(node.status().resp.is_some());
}

/// RESP reads find node-local keys (written over RESP or through the node) as well as
/// cluster keys.
#[cfg(feature = "resp")]
#[tokio::test]
async fn resp_reads_route_node_local_keys() {
    use redis::AsyncCommands;
    use vkv::Scope;
    let node = Node::builder()
        .resp(
            "127.0.0.1:0".parse().unwrap(),
            vkv::resp::RespConfig::default(),
        )
        .start()
        .await
        .unwrap();
    node.namespace("html:", Scope::Node);
    let url = format!("redis://{}", node.resp_addr().unwrap());
    let mut c = redis::Client::open(url)
        .unwrap()
        .get_multiplexed_async_connection()
        .await
        .unwrap();
    // over RESP into the node-local keyspace, and through the node
    let _: () = c.set_ex("html:index", "<p>hi</p>", 100).await.unwrap();
    node.set("html:about", "about", SetOpts::new())
        .await
        .unwrap();
    for i in 0..20 {
        let _: () = c.set(format!("k{i}"), i).await.unwrap();
    }
    assert!(
        node.keyspace().get(b"html:index").is_none(),
        "not a cluster key"
    );

    let v: Option<String> = c.get("html:index").await.unwrap();
    assert_eq!(v.as_deref(), Some("<p>hi</p>"));
    let vs: Vec<Option<String>> = c.mget(&["html:about", "k1", "nope"]).await.unwrap();
    assert_eq!(vs, [Some("about".into()), Some("1".into()), None]);
    let n: i64 = c
        .exists(&["html:index", "html:about", "k1", "nope"])
        .await
        .unwrap();
    assert_eq!(n, 3);
    let ttl: i64 = c.ttl("html:index").await.unwrap();
    assert!((99..=100).contains(&ttl));
    let len: i64 = c.strlen("html:about").await.unwrap();
    assert_eq!(len, 5);
    let r: String = c.getrange("html:index", 3, 4).await.unwrap();
    assert_eq!(r, "hi");
    let t: String = redis::cmd("TYPE")
        .arg("html:about")
        .query_async(&mut c)
        .await
        .unwrap();
    assert_eq!(t, "string");
    let size: i64 = redis::cmd("DBSIZE").query_async(&mut c).await.unwrap();
    assert_eq!(size, 22);
    let info: String = redis::cmd("INFO")
        .arg("keyspace")
        .query_async(&mut c)
        .await
        .unwrap();
    assert!(info.contains("db0:keys=22,"), "{info}");

    // SCAN with small pages crosses from the cluster keys to the node-local ones
    let mut cursor = 0u64;
    let mut seen = Vec::new();
    loop {
        let (next, keys): (u64, Vec<String>) = redis::cmd("SCAN")
            .arg(cursor)
            .arg("COUNT")
            .arg(3)
            .query_async(&mut c)
            .await
            .unwrap();
        seen.extend(keys);
        if next == 0 {
            break;
        }
        cursor = next;
    }
    seen.sort();
    let mut want: Vec<String> = (0..20).map(|i| format!("k{i}")).collect();
    want.extend(["html:about".into(), "html:index".into()]);
    want.sort();
    assert_eq!(seen, want);
    let (_, html): (u64, Vec<String>) = redis::cmd("SCAN")
        .arg(0)
        .arg("MATCH")
        .arg("html:*")
        .arg("COUNT")
        .arg(1000)
        .query_async(&mut c)
        .await
        .unwrap();
    assert_eq!(html.len(), 2);

    // writes over RESP that read first route too
    let _: () = c.append("html:about", "!").await.unwrap();
    let v: Option<String> = c.get("html:about").await.unwrap();
    assert_eq!(v.as_deref(), Some("about!"));
    let n: i64 = c.del(&["html:index", "k0"]).await.unwrap();
    assert_eq!(n, 2);
    let gone: Option<String> = c.get("html:index").await.unwrap();
    assert_eq!(gone, None);
    let mut keys: Vec<String> = c.keys("*").await.unwrap();
    keys.sort();
    assert_eq!(keys.len(), 20);
    assert_eq!(keys[0], "html:about");
    node.shutdown();
}

/// The read methods of the facade, on cluster and node-local keys of a standalone node.
#[tokio::test]
async fn reads_through_the_facade() {
    use vkv::{LcsMatch, ReadConsistency, Scope};
    let node = Node::builder().start().await.unwrap();
    node.set("a", "ohmytext", SetOpts::new().ex(100))
        .await
        .unwrap();
    node.set("b", "mynewtext", SetOpts::new()).await.unwrap();
    node.set("local", "here", SetOpts::new().scope(Scope::Node))
        .await
        .unwrap();
    node.incr_by("n", 42).await.unwrap();

    let values = node.mget(&["a", "missing", "local", "n"]).await.unwrap();
    let values: Vec<_> = values.iter().map(|v| v.as_deref()).collect();
    assert_eq!(
        values,
        [Some(&b"ohmytext"[..]), None, Some(b"here"), Some(b"42")]
    );
    assert_eq!(
        node.exists(&["a", "a", "local", "missing"]).await.unwrap(),
        3
    );
    assert_eq!(node.touch(&["a", "missing"]).await.unwrap(), 1);
    assert!((99..=100).contains(&node.ttl(b"a").await.unwrap()));
    assert!(node.pttl(b"a").await.unwrap() > 99_000);
    assert_eq!(node.ttl(b"b").await.unwrap(), -1);
    assert_eq!(node.ttl(b"missing").await.unwrap(), -2);
    let at = node.pexpire_time(b"a").await.unwrap();
    assert_eq!(node.expire_time(b"a").await.unwrap(), (at + 500) / 1000);
    assert_eq!(node.pexpire_time(b"local").await.unwrap(), -1);
    assert_eq!(node.strlen(b"n").await.unwrap(), 2);
    assert_eq!(node.strlen(b"local").await.unwrap(), 4);
    assert_eq!(node.get_range(b"a", 2, -5).await.unwrap(), "my");
    assert_eq!(node.get_range(b"missing", 0, -1).await.unwrap(), "");
    let lcs = node.lcs(b"a", b"b").await.unwrap();
    assert_eq!(lcs.text, "mytext");
    assert_eq!(
        lcs.matches[0],
        LcsMatch {
            a: (4, 7),
            b: (5, 8),
            len: 4
        }
    );
    assert_eq!(node.dbsize().await.unwrap(), 4);
    let local = node.reads(ReadConsistency::Local);
    assert_eq!(local.strlen(b"a").await.unwrap(), 8);
    assert_eq!(
        local.get(b"local").await.unwrap().as_deref(),
        Some(&b"here"[..])
    );
    node.shutdown();
}

/// The write shorthands of the facade.
#[tokio::test]
async fn write_shorthands_through_the_facade() {
    use vkv::Error;
    let node = Node::builder().start().await.unwrap();
    assert!(node.set_nx("k", "a").await.unwrap());
    assert!(!node.set_nx("k", "b").await.unwrap());
    assert_eq!(node.get(b"k").await.unwrap().as_deref(), Some(&b"a"[..]));

    node.set_ex("s", "v", 100).await.unwrap();
    assert!((99..=100).contains(&node.ttl(b"s").await.unwrap()));
    node.pset_ex("p", "v", 100_000).await.unwrap();
    assert!(node.pttl(b"p").await.unwrap() > 99_000);
    assert!(matches!(
        node.set_ex("s", "v", 0).await,
        Err(Error::Value(_))
    ));

    // GETSET drops the TTL
    assert_eq!(
        node.get_set("s", "w").await.unwrap().as_deref(),
        Some(&b"v"[..])
    );
    assert_eq!(node.ttl(b"s").await.unwrap(), -1);
    assert_eq!(node.get_set("new", "x").await.unwrap(), None);

    assert_eq!(node.incr("n").await.unwrap(), 1);
    assert_eq!(node.decr("n").await.unwrap(), 0);
    assert_eq!(node.decr_by("n", 5).await.unwrap(), -5);
    assert_eq!(
        node.decr_by("n", i64::MIN).await.unwrap_err(),
        Error::Value("ERR decrement would overflow".into())
    );

    assert_eq!(node.del_if_ne("k", "a").await.unwrap(), 0);
    assert_eq!(node.del_if_ne("k", "z").await.unwrap(), 1);
    assert_eq!(node.unlink(&["s", "p", "missing"]).await.unwrap(), 2);
    node.shutdown();
}

/// `Node::scan` pages through cluster and node-local keys, each exactly once.
#[tokio::test]
async fn scan_through_the_facade() {
    use vkv::Scope;
    let node = Node::builder().start().await.unwrap();
    node.namespace("html:", Scope::Node);
    let mut want = Vec::new();
    for i in 0..25 {
        let k = format!("k{i:02}");
        node.set(k.clone(), "v", SetOpts::new()).await.unwrap();
        want.push(k);
    }
    for i in 0..7 {
        let k = format!("html:{i}");
        node.set(k.clone(), "v", SetOpts::new()).await.unwrap();
        want.push(k);
    }
    node.incr("counter").await.unwrap();
    want.push("counter".into());
    want.sort();

    let scan_all = |pattern: Option<&'static [u8]>, count| {
        let node = &node;
        async move {
            let (mut cursor, mut seen, mut pages) = (0, Vec::new(), 0);
            loop {
                let (next, keys) = node.scan(cursor, pattern, count).await.unwrap();
                seen.extend(
                    keys.into_iter()
                        .map(|k| String::from_utf8(k.to_vec()).unwrap()),
                );
                pages += 1;
                if next == 0 {
                    break;
                }
                cursor = next;
            }
            seen.sort();
            (seen, pages)
        }
    };
    let (seen, pages) = scan_all(None, 4).await;
    assert_eq!(seen, want);
    assert!(pages > 5, "{pages} pages");
    let (html, _) = scan_all(Some(b"html:*"), 2).await;
    assert_eq!(
        html,
        want.iter()
            .filter(|k| k.starts_with("html:"))
            .cloned()
            .collect::<Vec<_>>()
    );
    let (one, _) = scan_all(Some(b"k1?"), 3).await;
    assert_eq!(one.len(), 10);
    // stateless cursors: any value is a position
    assert!(node.scan(12345, None, 10).await.is_ok());

    // scan_prefix: both keyspaces, with values
    let mut html = node.scan_prefix(b"html:").await.unwrap();
    html.sort();
    assert_eq!(html.len(), 7);
    assert_eq!(
        (&html[0].0[..], &html[0].1[..]),
        (&b"html:0"[..], &b"v"[..])
    );
    assert_eq!(node.scan_prefix(b"k").await.unwrap().len(), 25);
    assert_eq!(
        node.scan_prefix(b"counter").await.unwrap(),
        [("counter".into(), "1".into())]
    );

    // keys: both keyspaces
    let mut keys = node.keys(b"*").await.unwrap();
    keys.sort();
    assert_eq!(keys, want);
    assert_eq!(node.keys(b"html:[0-2]").await.unwrap().len(), 3);
    assert_eq!(node.keys(b"k2?").await.unwrap().len(), 5);
    node.shutdown();
}
