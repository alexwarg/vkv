//! `imbl::OrdMap` vs `std::collections::BTreeMap` for the shard map:
//! `cargo run --release -p vkv-core --example maps`

use bytes::Bytes;
use std::collections::BTreeMap;
use std::hint::black_box;
use std::time::Instant;

fn time<T>(label: &str, n: usize, f: impl FnOnce() -> T) -> T {
    let t = Instant::now();
    let r = f();
    let el = t.elapsed();
    println!(
        "  {label:<28} {:>8.1} ns/op  ({:.1} ms)",
        el.as_nanos() as f64 / n as f64,
        el.as_secs_f64() * 1e3
    );
    r
}

fn main() {
    // one shard of a 1M key keyspace with 64 shards ≈ 16k keys; also test a big shard
    for n in [16_384usize, 1_000_000] {
        let keys: Vec<Bytes> = (0..n)
            .map(|i| Bytes::from(format!("app:sev:{:08}", (i * 7919) % n)))
            .collect();
        let val = [0u8; 64];
        println!("{n} keys");

        println!(" imbl::OrdMap");
        let mut im = imbl::OrdMap::new();
        time("insert", n, || {
            for k in &keys {
                im.insert(k.clone(), val);
            }
        });
        time("get", n, || {
            for k in &keys {
                black_box(im.get(k));
            }
        });
        time("range 100 from prefix", 1000, || {
            for k in keys.iter().take(1000) {
                black_box(im.range(k.clone()..).take(100).count());
            }
        });
        let snap = time("clone (snapshot)", 1, || im.clone());
        time("insert after snapshot", n, || {
            for k in keys.iter() {
                im.insert(k.clone(), val);
            }
        });
        black_box(snap);
        time("iterate all", n, || black_box(im.iter().count()));

        println!(" BTreeMap");
        let mut bt = BTreeMap::new();
        time("insert", n, || {
            for k in &keys {
                bt.insert(k.clone(), val);
            }
        });
        time("get", n, || {
            for k in &keys {
                black_box(bt.get(k));
            }
        });
        time("range 100 from prefix", 1000, || {
            for k in keys.iter().take(1000) {
                black_box(bt.range(k.clone()..).take(100).count());
            }
        });
        let snap = time("clone (snapshot)", 1, || bt.clone());
        time("insert after snapshot", n, || {
            for k in keys.iter() {
                bt.insert(k.clone(), val);
            }
        });
        black_box(snap);
        time("iterate all", n, || black_box(bt.len()));
    }
}
