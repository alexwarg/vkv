//! Recorded histories of writes, linearizable reads and compare-and-set on
//! one register, from concurrent clients on random members under partitions, are linearizable.
//! Checked with the Wing & Gong algorithm (with memoization, as in Knossos/Porcupine).

#![expect(
    clippy::large_futures,
    reason = "awaits node startup: a large future, once"
)]

use bytes::Bytes;
use std::collections::{BTreeMap, HashSet};
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};
use vkv_core::{Config, Keyspace, SetOpts, SystemClock};
use vkv_raft::{Handler, Member, Op, OpResult, RaftConfig, RaftNode, ReadConsistency, Router};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Call {
    Write(u8),
    Read,
    Cas(u8, u8),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Ret {
    Ok,
    Read(Option<u8>),
    Cas(bool),
    /// Failed without a known outcome: a write may or may not have happened.
    Unknown,
}

#[derive(Debug, Clone)]
struct Record {
    call: Call,
    ret: Ret,
    invoke: Instant,
    /// `None`: no response (unknown outcome), may linearize any time after `invoke`, or never.
    complete: Option<Instant>,
}

/// The register model: the next state, or `None` if `ret` is impossible in `state`.
#[expect(
    clippy::option_option,
    reason = "a possible next state of a register that may be empty"
)]
fn step(state: Option<u8>, call: Call, ret: Ret) -> Option<Option<u8>> {
    match (call, ret) {
        (Call::Write(v), Ret::Ok | Ret::Unknown) => Some(Some(v)),
        (Call::Read, Ret::Read(r)) => (r == state).then_some(state),
        (Call::Cas(old, new), Ret::Cas(true)) => (state == Some(old)).then_some(Some(new)),
        (Call::Cas(old, _), Ret::Cas(false)) => (state != Some(old)).then_some(state),
        (Call::Cas(old, new), Ret::Unknown) => {
            Some(if state == Some(old) { Some(new) } else { state })
        }
        _ => None,
    }
}

/// Wing & Gong: is there an order of the operations, consistent with real time, that the model
/// accepts? Operations without a response may also be left out.
fn linearizable(history: &[Record]) -> bool {
    fn search(
        h: &[Record],
        linearized: u64,
        state: Option<u8>,
        done_mask: u64,
        seen: &mut HashSet<(u64, Option<u8>)>,
    ) -> bool {
        if linearized & done_mask == done_mask {
            return true;
        }
        if !seen.insert((linearized, state)) {
            return false;
        }
        // an op can go next if no other open op completed before it was invoked
        let earliest_completion = h
            .iter()
            .enumerate()
            .filter(|(i, r)| linearized & (1 << i) == 0 && r.complete.is_some())
            .map(|(_, r)| r.complete.unwrap())
            .min();
        for (i, r) in h.iter().enumerate() {
            if linearized & (1 << i) != 0 {
                continue;
            }
            if earliest_completion.is_some_and(|c| r.invoke > c) {
                continue;
            }
            if let Some(next) = step(state, r.call, r.ret)
                && search(h, linearized | (1 << i), next, done_mask, seen)
            {
                return true;
            }
        }
        false
    }

    let n = history.len();
    assert!(n <= 63);
    let done_mask: u64 = history
        .iter()
        .enumerate()
        .filter(|(_, r)| r.complete.is_some())
        .map(|(i, _)| 1u64 << i)
        .sum();
    let mut seen: HashSet<(u64, Option<u8>)> = HashSet::new();

    search(history, 0, None, done_mask, &mut seen)
}

#[test]
fn checker_detects_violations() {
    let t = Instant::now();
    let ms = |m: u64| t + Duration::from_millis(m);
    let rec = |call, ret, a, b: Option<u64>| Record {
        call,
        ret,
        invoke: ms(a),
        complete: b.map(ms),
    };
    // write 1 completes, then a read returns nothing: not linearizable
    let bad = vec![
        rec(Call::Write(1), Ret::Ok, 0, Some(1)),
        rec(Call::Read, Ret::Read(None), 2, Some(3)),
    ];
    assert!(!linearizable(&bad));
    // overlapping: fine
    let ok = vec![
        rec(Call::Write(1), Ret::Ok, 0, Some(5)),
        rec(Call::Read, Ret::Read(None), 1, Some(2)),
    ];
    assert!(linearizable(&ok));
    // a failed write may have happened...
    let maybe = vec![
        rec(Call::Write(1), Ret::Unknown, 0, None),
        rec(Call::Read, Ret::Read(Some(1)), 5, Some(6)),
    ];
    assert!(linearizable(&maybe));
    // ...or not
    let maybe_not = vec![
        rec(Call::Write(1), Ret::Unknown, 0, None),
        rec(Call::Read, Ret::Read(None), 5, Some(6)),
    ];
    assert!(linearizable(&maybe_not));
    // two CAS from the same old value can't both win
    let double = vec![
        rec(Call::Write(1), Ret::Ok, 0, Some(1)),
        rec(Call::Cas(1, 2), Ret::Cas(true), 2, Some(5)),
        rec(Call::Cas(1, 3), Ret::Cas(true), 2, Some(5)),
    ];
    assert!(!linearizable(&double));
}

fn member(id: u64) -> Member {
    Member {
        name: format!("n{id}"),
        addr: format!("mem://{id}"),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn register_histories_under_partitions_are_linearizable() {
    let runs: u64 = std::env::var("LIN_RUNS")
        .ok()
        .and_then(|r| r.parse().ok())
        .unwrap_or(8);
    for run in 0..runs {
        let router = Router::new();
        let config = RaftConfig {
            cluster: "lin".into(),
            timeout: Duration::from_millis(400),
            ..RaftConfig::default()
        };
        let mut nodes = Vec::new();
        for id in 1..=3 {
            let ks = Arc::new(Keyspace::new(
                Config {
                    keep_deleted: false,
                    ..Config::default()
                },
                Arc::new(SystemClock),
            ));
            let n = RaftNode::start(id, ks, router.transport(id), config.clone())
                .await
                .unwrap();
            router.register(id, Arc::downgrade(&n) as Weak<dyn Handler>);
            nodes.push(n);
        }
        nodes[0]
            .initialize((1..=3).map(|i| (i, member(i))).collect::<BTreeMap<_, _>>())
            .await
            .unwrap();
        while nodes.iter().all(|n| n.leader().is_none()) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }

        // chaos: isolate random members for a while
        let chaos = {
            let router = router.clone();
            tokio::spawn(async move {
                for i in 0..6u64 {
                    tokio::time::sleep(Duration::from_millis(60 + (run * 7 + i * 13) % 90)).await;
                    router.isolate(1 + (run + i) % 3);
                    tokio::time::sleep(Duration::from_millis(80 + (run * 11 + i * 5) % 120)).await;
                    router.heal();
                }
            })
        };

        let history = Arc::new(parking_lot::Mutex::new(Vec::<Record>::new()));
        let mut clients = Vec::new();
        for c in 0..4u64 {
            let nodes = nodes.clone();
            let history = history.clone();
            clients.push(tokio::spawn(async move {
                for i in 0..7u64 {
                    let seed = run * 1000 + c * 100 + i;
                    let node = &nodes[(seed % 3) as usize];
                    let v = (seed % 5) as u8;
                    let call = match seed % 3 {
                        0 => Call::Write(v),
                        1 => Call::Read,
                        _ => Call::Cas(((seed / 3) % 5) as u8, v),
                    };
                    let invoke = Instant::now();
                    let ret = match call {
                        Call::Write(v) => match node
                            .write(vec![Op::Set {
                                key: "reg".into(),
                                value: Bytes::from(vec![v]).into(),
                                opts: SetOpts::new(),
                            }])
                            .await
                        {
                            Ok(_) => Ret::Ok,
                            Err(_) => Ret::Unknown,
                        },
                        Call::Read => match node.get(b"reg", ReadConsistency::Linearizable).await {
                            Ok(v) => Ret::Read(v.map(|b| b[0])),
                            // a failed read has no effect: leave it out
                            Err(_) => continue,
                        },
                        Call::Cas(old, new) => {
                            let op = Op::Set {
                                key: "reg".into(),
                                value: Bytes::from(vec![new]).into(),
                                opts: SetOpts::new().if_eq(Bytes::from(vec![old])),
                            };
                            match node.write(vec![op]).await {
                                Ok(r) => match &r[0] {
                                    OpResult::Set(s) => Ret::Cas(s.applied),
                                    other => panic!("{other:?}"),
                                },
                                Err(_) => Ret::Unknown,
                            }
                        }
                    };
                    let complete = (ret != Ret::Unknown).then(Instant::now);
                    history.lock().push(Record {
                        call,
                        ret,
                        invoke,
                        complete,
                    });
                }
            }));
        }
        for c in clients {
            c.await.unwrap();
        }
        chaos.await.unwrap();
        let h = history.lock().clone();
        let unknown = h.iter().filter(|r| r.ret == Ret::Unknown).count();
        assert!(
            linearizable(&h),
            "run {run}: history is not linearizable ({} ops, {unknown} unknown):\n{h:#?}",
            h.len()
        );
        for n in &nodes {
            n.shutdown().await;
        }
    }
}
