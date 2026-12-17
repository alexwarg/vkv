//! `vkv-cli`: command line tools for vkv.

use std::process::ExitCode;
use std::sync::Arc;
use std::time::Duration;
use vkv_core::{Config, Eviction, Keyspace, SystemClock};
use vkv_resp::{RespConfig, RespServer};

const USAGE: &str = "\
usage: vkv-cli <command> [options]

commands:
  genkey                 Print a new private key (base64).
  pubkey                 Read a private key on stdin, print its public key.
  genpsk                 Print a new pre-shared key.
  tls-pin FILE           Print the pin (SHA-256 of the public key, base64) of the first
                         certificate in a PEM file, for the TLS transport's pinned peers.
  serve-resp [--bind ADDR] [--password PASS] [--maxmemory BYTES] [--maxmemory-policy noeviction|allkeys-lru]
      Run a standalone vkv keyspace behind a RESP2 listener (default 127.0.0.1:6379).
      Experimental, for development: keep it on a trusted network, with a password.
      The password can also be given in VKV_PASSWORD, which keeps it out of the
      process list.
  rdb check FILE         Verify a VKVRDB snapshot (magic, version, CRC, structure).
  rdb info FILE          Print its aux fields and entry counts per db and scope.
  rdb dump FILE          Print every entry: db, scope, key, type, value, expiry, clock.
";

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let result = match args.first().map(String::as_str) {
        Some("serve-resp") => serve_resp(&args[1..]),
        Some("genkey") => {
            println!("{}", vkv_net::PrivateKey::generate().to_base64());
            Ok(())
        }
        Some("genpsk") => {
            println!("{}", vkv_net::Psk::generate().to_base64());
            Ok(())
        }
        Some("pubkey") => pubkey(),
        #[cfg(feature = "tls")]
        Some("tls-pin") => tls_pin(&args[1..]),
        Some("rdb") => rdb(&args[1..]),
        Some("-h" | "--help" | "help") => {
            print!("{USAGE}");
            Ok(())
        }
        _ => Err(USAGE.to_string()),
    };
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("{}", e.trim_end());
            ExitCode::FAILURE
        }
    }
}

fn rdb(args: &[String]) -> Result<(), String> {
    let (cmd, file) = match args {
        [cmd, file] => (cmd.as_str(), file),
        _ => return Err(USAGE.to_string()),
    };
    let data = std::fs::read(file).map_err(|e| format!("{file}: {e}"))?;
    let rdb = vkv_persist::decode(&data).map_err(|e| format!("{file}: {e}"))?;
    let db_name = |db: u8| match db {
        vkv_persist::DB_MAIN => "main",
        vkv_persist::DB_NODE => "node",
        _ => "?",
    };
    match cmd {
        "check" => {
            let n: usize = rdb.dbs.values().map(Vec::len).sum();
            println!(
                "OK: version {}, {n} entries, {} bytes",
                rdb.version,
                data.len()
            );
        }
        "info" => {
            println!("version: {}", rdb.version);
            for (k, v) in &rdb.aux {
                let shown = match k.as_str() {
                    vkv_persist::aux::HLC
                    | vkv_persist::aux::COUNTER_HORIZON
                    | vkv_persist::aux::GC_BOUNDARY
                    | "raft-last-hlc" => rdb.aux_hlc(k).map_or_else(
                        || "?".into(),
                        |h| format!("{}.{}", { h.wall }, { h.logical }),
                    ),
                    vkv_persist::aux::MM_RESUME => format!("{:?}", rdb.mm_resume()),
                    _ if v.iter().all(|b| b.is_ascii_graphic() || *b == b' ') => {
                        String::from_utf8_lossy(v).into_owned()
                    }
                    _ => format!("<{} bytes>", v.len()),
                };
                println!("aux {k}: {shown}");
            }
            for (db, entries) in &rdb.dbs {
                let mut by_scope = std::collections::BTreeMap::new();
                let mut deleted = 0;
                let mut counters = 0;
                for e in entries {
                    *by_scope.entry(format!("{:?}", e.scope)).or_insert(0) += 1;
                    match e.value() {
                        vkv_core::ValueRef::Deleted => deleted += 1,
                        vkv_core::ValueRef::Counter(_) => counters += 1,
                        vkv_core::ValueRef::Bytes(_) => {}
                    }
                }
                println!(
                    "db {db} ({}): {} entries, {counters} counters, {deleted} deletion markers, by scope {by_scope:?}",
                    db_name(*db),
                    entries.len()
                );
            }
            println!("events: {}", rdb.events.len());
        }
        "dump" => {
            for (db, entries) in &rdb.dbs {
                for e in entries {
                    let k = e.key();
                    let (ty, value) = match e.value() {
                        vkv_core::ValueRef::Bytes(b) => {
                            ("string", format!("{:?}", String::from_utf8_lossy(b)))
                        }
                        vkv_core::ValueRef::Counter(c) => ("counter", c.value().to_string()),
                        vkv_core::ValueRef::Deleted => ("deleted", String::new()),
                    };
                    let expiry = e
                        .expire_at()
                        .map(|t| format!(" expire_at={t}"))
                        .unwrap_or_default();
                    println!(
                        "{} {:?} {:?} {ty} {value}{expiry} clock={}.{}@{:x}",
                        db_name(*db),
                        e.scope,
                        String::from_utf8_lossy(k),
                        { e.stamp.hlc.wall },
                        { e.stamp.hlc.logical },
                        e.stamp.origin.0
                    );
                }
            }
            for ev in &rdb.events {
                println!(
                    "event {}.{} global={} {:?}",
                    ev.index,
                    ev.sub,
                    ev.global,
                    String::from_utf8_lossy(&ev.payload)
                );
            }
        }
        _ => return Err(USAGE.to_string()),
    }
    Ok(())
}

#[cfg(feature = "tls")]
fn tls_pin(args: &[String]) -> Result<(), String> {
    let [file] = args else {
        return Err(USAGE.to_string());
    };
    let pem = std::fs::read(file).map_err(|e| format!("{file}: {e}"))?;
    let pin = vkv_net::SpkiPin::of_pem(&pem).map_err(|e| format!("{file}: {e}"))?;
    println!("{pin}");
    Ok(())
}

fn pubkey() -> Result<(), String> {
    let mut line = String::new();
    std::io::stdin()
        .read_line(&mut line)
        .map_err(|e| e.to_string())?;
    let key =
        vkv_net::PrivateKey::from_base64(&line).map_err(|e| format!("invalid private key: {e}"))?;
    println!("{}", key.public_key().to_base64());
    Ok(())
}

/// `--name value` options; unknown ones are an error.
fn options<'a>(args: &'a [String], known: &[&str]) -> Result<Vec<(&'a str, &'a str)>, String> {
    let mut out = Vec::new();
    let mut it = args.iter();
    while let Some(a) = it.next() {
        let name = a
            .strip_prefix("--")
            .filter(|n| known.contains(n))
            .ok_or(format!("unknown option {a}\n\n{USAGE}"))?;
        let value = it.next().ok_or(format!("--{name} needs a value"))?;
        out.push((name, value.as_str()));
    }
    Ok(out)
}

fn serve_resp(args: &[String]) -> Result<(), String> {
    let mut bind = "127.0.0.1:6379".to_string();
    let mut password = std::env::var("VKV_PASSWORD").ok();
    let mut config = Config::default();
    for (name, value) in options(args, &["bind", "password", "maxmemory", "maxmemory-policy"])? {
        match name {
            "bind" => bind = value.to_string(),
            "password" => password = Some(value.to_string()),
            "maxmemory" => {
                config.max_memory = value
                    .parse()
                    .map_err(|_| "--maxmemory must be a byte count")?;
            }
            _ => {
                config.eviction = match value {
                    "noeviction" => Eviction::NoEviction,
                    "allkeys-lru" => Eviction::AllKeysLru,
                    _ => return Err("--maxmemory-policy must be noeviction or allkeys-lru".into()),
                }
            }
        }
    }
    // a standalone node: no peers, so deletion markers are not needed
    config.keep_deleted = false;
    let addr = bind.parse().map_err(|e| format!("--bind {bind}: {e}"))?;

    let rt = tokio::runtime::Runtime::new().map_err(|e| e.to_string())?;
    rt.block_on(async move {
        let ks = Arc::new(Keyspace::new(config, Arc::new(SystemClock)));
        // active expiry, like Valkey's `hz 10`
        let sweeper = ks.clone();
        tokio::spawn(async move {
            let mut tick = tokio::time::interval(Duration::from_millis(100));
            loop {
                tick.tick().await;
                while sweeper.expire_cycle(1000) == 1000 {}
            }
        });
        let server = RespServer::new(
            ks,
            RespConfig {
                password,
                ..RespConfig::default()
            },
        );
        let (local, task) = server
            .bind(addr)
            .await
            .map_err(|e| format!("bind {addr}: {e}"))?;
        eprintln!("vkv RESP listening on {local}");
        task.await.map_err(|e| e.to_string())
    })
}
