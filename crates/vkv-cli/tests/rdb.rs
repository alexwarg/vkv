//! `vkv-cli rdb check|info|dump` on a real snapshot file.

use std::process::Command;
use std::sync::Arc;
use vkv_core::{Config, Keyspace, SetOpts, SystemClock};
use vkv_persist::{DB_MAIN, Writer, keyspace_aux};

fn run(args: &[&str]) -> (bool, String) {
    let out = Command::new(env!("CARGO_BIN_EXE_vkv-cli"))
        .args(args)
        .output()
        .unwrap();
    (
        out.status.success(),
        String::from_utf8_lossy(&out.stdout).into_owned() + &String::from_utf8_lossy(&out.stderr),
    )
}

#[test]
fn check_info_dump() {
    let ks = Keyspace::new(
        Config {
            keep_deleted: true,
            ..Config::default()
        },
        Arc::new(SystemClock),
    );
    let w = ks.local();
    w.set("session:1", "hello", SetOpts::new()).unwrap();
    w.incr_by("ctr", 4).unwrap();
    w.set("gone", "x", SetOpts::new()).unwrap();
    w.del(&["gone"]);
    let mut wr = Writer::new(&keyspace_aux(&ks));
    wr.db(DB_MAIN, &ks.snapshot());
    let path = std::env::temp_dir().join(format!("vkv-cli-{}.vkvrdb", std::process::id()));
    std::fs::write(&path, wr.finish()).unwrap();
    let p = path.to_str().unwrap();

    let (ok, out) = run(&["rdb", "check", p]);
    assert!(ok && out.contains("OK: version 1, 3 entries"), "{out}");
    let (ok, out) = run(&["rdb", "info", p]);
    assert!(
        ok && out.contains("1 counters, 1 deletion markers"),
        "{out}"
    );
    let (ok, out) = run(&["rdb", "dump", p]);
    assert!(
        ok && out.contains("\"session:1\" string \"hello\""),
        "{out}"
    );
    assert!(out.contains("\"ctr\" counter 4"), "{out}");

    let mut bad = std::fs::read(&path).unwrap();
    bad[10] ^= 1;
    std::fs::write(&path, bad).unwrap();
    let (ok, out) = run(&["rdb", "check", p]);
    assert!(!ok && out.contains("CRC mismatch"), "{out}");
    std::fs::remove_file(&path).ok();
}
