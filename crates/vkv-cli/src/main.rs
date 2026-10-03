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
  serve-resp [--bind ADDR] [--password PASS] [--maxmemory BYTES] [--maxmemory-policy noeviction|allkeys-lru]
      Run a standalone vkv keyspace behind a RESP2 listener (default 127.0.0.1:6379).
      The password can also be given in VKV_PASSWORD.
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
                    .map_err(|_| "--maxmemory must be a byte count")?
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
