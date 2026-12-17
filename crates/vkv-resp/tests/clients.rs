//! vkv-resp against the redis-rs client.

#![expect(
    clippy::cast_possible_truncation,
    clippy::cast_possible_wrap,
    reason = "small test values"
)]

use redis::AsyncCommands;
use redis::streams::{StreamMaxlen, StreamReadOptions, StreamReadReply};
use std::sync::Arc;
use std::time::Duration;
use vkv_core::{Config, Keyspace, SystemClock};
use vkv_resp::{RespConfig, RespServer};

async fn start(password: Option<&str>) -> String {
    let ks = Arc::new(Keyspace::new(Config::default(), Arc::new(SystemClock)));
    let server = RespServer::new(
        ks,
        RespConfig {
            password: password.map(String::from),
            ..RespConfig::default()
        },
    );
    let (addr, _task) = server.bind("127.0.0.1:0".parse().unwrap()).await.unwrap();
    match password {
        Some(p) => format!("redis://:{p}@{addr}"),
        None => format!("redis://{addr}"),
    }
}

async fn conn(url: &str) -> redis::aio::MultiplexedConnection {
    redis::Client::open(url)
        .unwrap()
        .get_multiplexed_async_connection()
        .await
        .unwrap()
}

#[tokio::test]
async fn strings_and_counters() {
    let url = start(None).await;
    let mut c = conn(&url).await;
    let _: () = c.set_ex("k", "v", 100).await.unwrap();
    let v: Option<String> = c.get("k").await.unwrap();
    assert_eq!(v.as_deref(), Some("v"));
    let ttl: i64 = c.ttl("k").await.unwrap();
    assert_eq!(ttl, 100);
    let n: i64 = c.incr("c", 41).await.unwrap();
    assert_eq!(n, 41);
    let v: Option<String> = c.get_del("k").await.unwrap();
    assert_eq!(v.as_deref(), Some("v"));
    let set: Option<String> = redis::cmd("SET")
        .arg("l")
        .arg("me")
        .arg("NX")
        .arg("PX")
        .arg(1000)
        .query_async(&mut c)
        .await
        .unwrap();
    assert_eq!(set.as_deref(), Some("OK"));
    let set: Option<String> = redis::cmd("SET")
        .arg("l")
        .arg("x")
        .arg("IFEQ")
        .arg("other")
        .query_async(&mut c)
        .await
        .unwrap();
    assert_eq!(set, None);
    let del: i64 = redis::cmd("DELIFEQ")
        .arg("l")
        .arg("me")
        .query_async(&mut c)
        .await
        .unwrap();
    assert_eq!(del, 1);
    // pipelines
    let (a, b): (i64, i64) = redis::pipe()
        .incr("p", 1)
        .incr("p", 1)
        .query_async(&mut c)
        .await
        .unwrap();
    assert_eq!((a, b), (1, 2));
    let err = redis::cmd("NOPE")
        .query_async::<()>(&mut c)
        .await
        .unwrap_err();
    assert!(err.to_string().contains("unknown command 'NOPE'"), "{err}");
}

#[tokio::test]
async fn auth_is_required_and_checked() {
    let url = start(Some("s3cret")).await;
    let mut c = conn(&url).await; // redis-rs sends AUTH from the URL
    let _: () = c.set("k", "v").await.unwrap();

    let addr = url.rsplit('@').next().unwrap();
    let mut anon = conn(&format!("redis://{addr}")).await;
    let err = anon.get::<_, Option<String>>("k").await.unwrap_err();
    assert!(err.to_string().contains("NOAUTH"), "{err}");
    let err = redis::cmd("AUTH")
        .arg("wrong")
        .query_async::<()>(&mut anon)
        .await
        .unwrap_err();
    assert!(err.to_string().contains("WRONGPASS"), "{err}");
    let _: () = redis::cmd("AUTH")
        .arg("default")
        .arg("s3cret")
        .query_async(&mut anon)
        .await
        .unwrap();
    let v: Option<String> = anon.get("k").await.unwrap();
    assert_eq!(v.as_deref(), Some("v"));
}

#[tokio::test]
async fn blocking_xread_wakes_up_on_xadd() {
    let url = start(None).await;
    let mut writer = conn(&url).await;
    let mut reader = conn(&url).await;
    let read = tokio::spawn(async move {
        let opts = StreamReadOptions::default().block(5000).count(10);
        let r: Option<StreamReadReply> =
            reader.xread_options(&["ev"], &["$"], &opts).await.unwrap();
        r
    });
    tokio::time::sleep(Duration::from_millis(100)).await;
    let _: String = writer
        .xadd_maxlen("ev", StreamMaxlen::Approx(100), "*", &[("d", "hello")])
        .await
        .unwrap();
    let reply = tokio::time::timeout(Duration::from_secs(2), read)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let entry = &reply.keys[0].ids[0];
    assert_eq!(entry.get::<String>("d").as_deref(), Some("hello"));

    // a timeout returns nil
    let opts = StreamReadOptions::default().block(50);
    let r: Option<StreamReadReply> = writer.xread_options(&["ev"], &["$"], &opts).await.unwrap();
    assert!(r.is_none() || r.unwrap().keys.is_empty());
}

#[tokio::test]
async fn client_kill_unblocks_and_closes() {
    let url = start(None).await;
    let mut admin = conn(&url).await;
    let mut blocked = conn(&url).await;
    let read = tokio::spawn(async move {
        let opts = StreamReadOptions::default().block(0);
        blocked
            .xread_options::<_, _, Option<StreamReadReply>>(&["ev"], &["$"], &opts)
            .await
    });
    tokio::time::sleep(Duration::from_millis(100)).await;
    let list: String = redis::cmd("CLIENT")
        .arg("LIST")
        .query_async(&mut admin)
        .await
        .unwrap();
    let line = list
        .lines()
        .find(|l| l.contains("cmd=xread"))
        .expect("blocked client listed");
    let id = line
        .split(' ')
        .find_map(|kv| kv.strip_prefix("id="))
        .unwrap();
    let killed: i64 = redis::cmd("CLIENT")
        .arg("KILL")
        .arg("ID")
        .arg(id)
        .query_async(&mut admin)
        .await
        .unwrap();
    assert_eq!(killed, 1);
    let r = tokio::time::timeout(Duration::from_secs(2), read)
        .await
        .unwrap()
        .unwrap();
    assert!(r.is_err(), "the killed connection fails");
}

#[tokio::test]
async fn scan_and_del_cover_streams_and_keys() {
    let url = start(None).await;
    let mut c = conn(&url).await;
    for i in 0..50 {
        let _: () = c.set(format!("app:apv:{i}"), i).await.unwrap();
    }
    let _: String = c.xadd("app:_events", "*", &[("d", "x")]).await.unwrap();
    let mut keys: Vec<String> = Vec::new();
    {
        let mut it = c
            .scan_match::<_, String>("app:[a-z0-9][a-z0-9][vc]:*")
            .await
            .unwrap();
        while let Some(k) = it.next_item().await {
            keys.push(k.unwrap());
        }
    }
    assert_eq!(keys.len(), 50);
    let n: i64 = c
        .del(&["app:_events", "app:apv:1", "missing"])
        .await
        .unwrap();
    assert_eq!(n, 2);
    let size: i64 = redis::cmd("DBSIZE").query_async(&mut c).await.unwrap();
    assert_eq!(size, 49);
}

#[tokio::test]
async fn keys_covers_streams_and_keys() {
    let url = start(None).await;
    let mut c = conn(&url).await;
    for i in 0..12 {
        let _: () = c.set(format!("app:k{i}"), i).await.unwrap();
    }
    let _: () = c.set("other", 1).await.unwrap();
    let _: String = c.xadd("app:_events", "*", &[("d", "x")]).await.unwrap();
    let mut keys: Vec<String> = c.keys("app:*").await.unwrap();
    keys.sort();
    assert_eq!(keys.len(), 13);
    assert_eq!(keys[0], "app:_events");
    let k1: Vec<String> = c.keys("app:k1?").await.unwrap();
    assert_eq!(k1.len(), 2);
    let all: Vec<String> = c.keys("*").await.unwrap();
    assert_eq!(all.len(), 14);
    let none: Vec<String> = c.keys("nope*").await.unwrap();
    assert_eq!(none, [] as [String; 0]);
    let err: redis::RedisResult<Vec<String>> = redis::cmd("KEYS").query_async(&mut c).await;
    assert!(err.is_err(), "wrong arity");
}

#[tokio::test]
async fn unauthenticated_clients_cannot_send_large_commands() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let url = start(Some("s3cret")).await;
    let addr = url.rsplit('@').next().unwrap();
    let mut s = tokio::net::TcpStream::connect(addr).await.unwrap();
    // a 1 MB bulk header: refused before any of the data is buffered, and the connection closes
    s.write_all(b"*1\r\n$1000000\r\n").await.unwrap();
    let mut reply = Vec::new();
    tokio::time::timeout(Duration::from_secs(5), s.read_to_end(&mut reply))
        .await
        .expect("connection closed")
        .unwrap();
    assert_eq!(reply, b"-ERR Protocol error: invalid bulk length\r\n");
}

/// Names, library info and commands a client sends cannot add fields or lines to
/// `CLIENT LIST`, and an unauthenticated `HELLO SETNAME` names nobody.
#[tokio::test]
async fn client_list_cannot_be_forged() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    fn cmd(args: &[&[u8]]) -> Vec<u8> {
        let mut out = format!("*{}\r\n", args.len()).into_bytes();
        for a in args {
            out.extend_from_slice(format!("${}\r\n", a.len()).as_bytes());
            out.extend_from_slice(a);
            out.extend_from_slice(b"\r\n");
        }
        out
    }
    async fn reply(s: &mut tokio::net::TcpStream) -> String {
        let mut buf = vec![0; 4096];
        let n = tokio::time::timeout(Duration::from_secs(5), s.read(&mut buf))
            .await
            .unwrap()
            .unwrap();
        String::from_utf8_lossy(&buf[..n]).into_owned()
    }
    let url = start(Some("s3cret")).await;
    let addr = url.rsplit('@').next().unwrap();
    let forged: &[u8] = b"x\nid=99 addr=10.0.0.1:1 name=admin";

    let mut anon = tokio::net::TcpStream::connect(addr).await.unwrap();
    anon.write_all(&cmd(&[b"HELLO", b"2", b"SETNAME", b"anon"]))
        .await
        .unwrap();
    assert!(reply(&mut anon).await.starts_with("-NOAUTH"));
    anon.write_all(&cmd(&[b"HELLO", b"2", b"SETNAME", forged]))
        .await
        .unwrap();
    assert!(reply(&mut anon).await.starts_with("-ERR Client names"));
    anon.write_all(&cmd(&[b"CLIENT", forged])).await.unwrap();
    assert!(reply(&mut anon).await.starts_with("-NOAUTH"));

    let mut c = conn(&url).await;
    for (args, err) in [
        (&[&b"CLIENT"[..], b"SETNAME", forged][..], "Client names"),
        (&[b"CLIENT", b"SETINFO", b"lib-name", forged], "lib-name"),
        (&[b"CLIENT", b"SETINFO", b"lib-ver", forged], "lib-ver"),
        (&[b"HELLO", b"2", b"SETNAME", forged], "Client names"),
    ] {
        let mut q = redis::cmd(std::str::from_utf8(args[0]).unwrap());
        for a in &args[1..] {
            q.arg(*a);
        }
        let r: redis::RedisResult<redis::Value> = q.query_async(&mut c).await;
        assert!(r.unwrap_err().to_string().contains(err), "{err}");
    }
    let _: () = redis::cmd("CLIENT")
        .arg("SETINFO")
        .arg("lib-ver")
        .arg("1.2.3")
        .query_async(&mut c)
        .await
        .unwrap();

    let list: String = redis::cmd("CLIENT")
        .arg("LIST")
        .query_async(&mut c)
        .await
        .unwrap();
    let lines: Vec<&str> = list.lines().collect();
    assert_eq!(lines.len(), 2, "{list}");
    assert!(lines.iter().all(|l| l.contains(" name= ")), "{list}");
    assert!(
        list.contains("cmd=client|x?id=99?addr=10.0.0.1:1?name=admin "),
        "{list}"
    );
    assert!(list.contains("lib-ver=1.2.3 "), "{list}");
}

/// Large values (read into buffers of their own) between small commands in one pipeline.
#[tokio::test]
async fn large_values_in_a_pipeline() {
    let url = start(None).await;
    let mut c = conn(&url).await;
    let big: Vec<Vec<u8>> = [16 * 1024, 100_000, 1 << 20, 3 * 1024 * 1024 + 7]
        .iter()
        .enumerate()
        .map(|(i, &n)| (0..n).map(|j| (i * 31 + j % 251) as u8).collect())
        .collect();
    let mut p = redis::pipe();
    for (i, v) in big.iter().enumerate() {
        p.set(format!("small:{i}"), i).ignore();
        p.set(format!("big:{i}"), v).ignore();
        p.cmd("SET")
            .arg(format!("big-ex:{i}"))
            .arg(v)
            .arg("EX")
            .arg(100)
            .ignore();
    }
    let _: () = p.query_async(&mut c).await.unwrap();
    for (i, v) in big.iter().enumerate() {
        let got: Vec<u8> = c.get(format!("big:{i}")).await.unwrap();
        assert!(got == *v, "big:{i}");
        let got: Vec<u8> = c.get(format!("big-ex:{i}")).await.unwrap();
        assert!(got == *v, "big-ex:{i}");
        let ttl: i64 = c.ttl(format!("big-ex:{i}")).await.unwrap();
        assert!(ttl > 0);
        let small: i64 = c.get(format!("small:{i}")).await.unwrap();
        assert_eq!(small, i as i64);
    }
}
