//! Quick throughput check: `cargo run --release -p vkv-core --example bench`

#![expect(clippy::cast_precision_loss, reason = "small example values")]

use std::sync::Arc;
use std::time::Instant;
use vkv_core::{Config, Keyspace, SetOpts, SystemClock};

fn run(ks: &Keyspace, keys: &[String], threads: usize, f: impl Fn(&Keyspace, &str) + Sync) -> f64 {
    let t = Instant::now();
    std::thread::scope(|s| {
        for chunk in keys.chunks(keys.len() / threads) {
            let f = &f;
            s.spawn(move || chunk.iter().for_each(|k| f(ks, k)));
        }
    });
    keys.len() as f64 / t.elapsed().as_secs_f64() / 1e6
}

fn main() {
    let keys: Vec<String> = (0..1_000_000).map(|i| format!("app:sev:{i:08}")).collect();
    let value = "x".repeat(64);
    // warm up the allocator: the first pass in a fresh process mostly measures page faults
    {
        let ks = Keyspace::new(Config::default(), Arc::new(SystemClock));
        run(&ks, &keys, 8, |ks, k| {
            ks.local()
                .set(k, value.clone(), SetOpts::new().ex(300))
                .unwrap();
            ks.local().incr_by(format!("{k}c"), 1).unwrap();
        });
    }
    for threads in [1, 8] {
        let ks = Keyspace::new(Config::default(), Arc::new(SystemClock));
        let set = run(&ks, &keys, threads, |ks, k| {
            ks.local()
                .set(k, value.clone(), SetOpts::new().ex(300))
                .unwrap();
        });
        let get = run(&ks, &keys, threads, |ks, k| {
            assert!(ks.get(k.as_bytes()).is_some());
        });
        let incr = run(&ks, &keys, threads, |ks, k| {
            ks.local().incr_by(format!("{k}c"), 1).unwrap();
        });
        println!("{threads} thread(s): SET {set:.2} M/s, GET {get:.2} M/s, INCRBY {incr:.2} M/s");
    }
}
