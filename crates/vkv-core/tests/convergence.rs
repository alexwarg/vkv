//! Property tests: CRDT laws and convergence of replicas under any delivery order.

#![expect(
    clippy::cast_possible_truncation,
    clippy::cast_possible_wrap,
    clippy::cast_precision_loss,
    reason = "small test values"
)]

use bytes::Bytes;
use proptest::prelude::*;
use std::sync::Arc;
use vkv_core::{
    Config, Effect, ExpireCond, ExpireTime, Expiry, F64, GetEx, IncrEx, IncrExBy, Keyspace,
    ManualClock, OriginId, Part, PnCounter, Scope, SetOpts,
};

const T0_US: u64 = 1_800_000_000_000_000;

fn counter_strategy() -> impl Strategy<Value = PnCounter> {
    (
        -100i64..100,
        prop::collection::vec((0u64..4, -50i64..50), 0..8),
    )
        .prop_map(|(base, incs)| {
            let mut c = PnCounter::new(base);
            for (o, d) in incs {
                c.incr(OriginId(o), d, vkv_core::Hlc::ZERO).unwrap();
            }
            c
        })
}

proptest! {
    #[test]
    fn pn_merge_is_commutative_associative_idempotent(
        a in counter_strategy(), b in counter_strategy(), c in counter_strategy()
    ) {
        // only counters of one epoch merge, so they share a base
        let (mut a, mut b, mut c) = (a, b, c);
        b.base = a.base;
        c.base = a.base;

        let mut ab = a.clone(); ab.merge(&b);
        let mut ba = b.clone(); ba.merge(&a);
        prop_assert_eq!(&ab, &ba);

        let mut ab_c = ab.clone(); ab_c.merge(&c);
        let mut bc = b.clone(); bc.merge(&c);
        let mut a_bc = a.clone(); a_bc.merge(&bc);
        prop_assert_eq!(&ab_c, &a_bc);

        let before = ab.clone();
        prop_assert!(!ab.merge(&before));
        prop_assert_eq!(ab, before);
        let _ = (&mut a, &mut c);
    }

    #[test]
    fn concurrent_increments_sum_up(incs in prop::collection::vec((0u64..5, -1000i64..1000), 1..50)) {
        let mut replicas: Vec<PnCounter> = (0..5).map(|_| PnCounter::new(0)).collect();
        let mut parts = Vec::new();
        for (o, d) in &incs {
            let (_, part) = replicas[*o as usize].incr(OriginId(*o), *d, vkv_core::Hlc::ZERO).unwrap();
            parts.push((OriginId(*o), part));
        }
        for r in &mut replicas {
            for (o, p) in parts.iter().rev() {
                r.merge_part(*o, *p);
            }
        }
        let total: i64 = incs.iter().map(|(_, d)| d).sum();
        for r in &replicas {
            prop_assert_eq!(r.value(), i128::from(total));
        }
        prop_assert_eq!(replicas[0].part(OriginId(99)), Part::default());
    }
}

#[derive(Debug, Clone)]
enum Op {
    Set(u8, u8),
    SetNx(u8, u8),
    SetXx(u8, u8),
    SetEx(u8, u8),
    Del(u8),
    GetDel(u8),
    DelIfEq(u8, u8),
    Incr(u8, i8),
    SetKeepTtl(u8, u8),
    /// `PEXPIREAT` at one of a few future times, with `GT` / `LT` / none.
    Expire(u8, u8, u8),
    ExpirePast(u8),
    Persist(u8),
    GetExAt(u8, u8),
    MSet(u8, u8, u8),
    /// A TTL of a few ms: the key expires on each node at its own clock (writes on an expired
    /// key, counters created on it).
    SetPx(u8, u8, u8),
    Append(u8, u8),
    SetRange(u8, u8, u8),
    IncrByFloat(u8, u8),
    /// `INCREX`: key, increment, expiry (keep, a future time, `PERSIST`, a few ms), option
    /// bits (`NX`, `XX`, `ENX`, `UBOUND 3`, `SATURATE`), `BYFLOAT`.
    IncrEx(u8, i8, u8, u8, bool),
}

fn op_strategy() -> impl Strategy<Value = Op> {
    let k = 0u8..4;
    let v = 0u8..4;
    prop_oneof![
        (k.clone(), v.clone()).prop_map(|(k, v)| Op::Set(k, v)),
        (k.clone(), v.clone()).prop_map(|(k, v)| Op::SetNx(k, v)),
        (k.clone(), v.clone()).prop_map(|(k, v)| Op::SetXx(k, v)),
        (k.clone(), v.clone()).prop_map(|(k, v)| Op::SetEx(k, v)),
        k.clone().prop_map(Op::Del),
        k.clone().prop_map(Op::GetDel),
        (k.clone(), v.clone()).prop_map(|(k, v)| Op::DelIfEq(k, v)),
        (k.clone(), any::<i8>()).prop_map(|(k, d)| Op::Incr(k, d)),
        (k.clone(), v.clone()).prop_map(|(k, v)| Op::SetKeepTtl(k, v)),
        (k.clone(), 0u8..4, 0u8..3).prop_map(|(k, t, c)| Op::Expire(k, t, c)),
        k.clone().prop_map(Op::ExpirePast),
        k.clone().prop_map(Op::Persist),
        (k.clone(), 0u8..4).prop_map(|(k, t)| Op::GetExAt(k, t)),
        (k.clone(), k.clone(), v.clone()).prop_map(|(a, b, v)| Op::MSet(a, b, v)),
        (k.clone(), v.clone(), 1u8..6).prop_map(|(k, v, ms)| Op::SetPx(k, v, ms)),
        (k.clone(), v.clone()).prop_map(|(k, v)| Op::Append(k, v)),
        (k.clone(), 0u8..3, v.clone()).prop_map(|(k, o, v)| Op::SetRange(k, o, v)),
        (k.clone(), v).prop_map(|(k, v)| Op::IncrByFloat(k, v)),
        (k, any::<i8>(), 0u8..7, any::<u8>(), any::<bool>())
            .prop_map(|(k, d, e, f, float)| Op::IncrEx(k, d, e, f, float)),
    ]
}

fn run(ks: &Keyspace, op: &Op) -> vkv_core::Effects {
    let w = ks.local();
    let key = |k: &u8| Bytes::from(format!("k{k}"));
    // values are small integers, so INCR on them works too
    let val = |v: &u8| Bytes::from(v.to_string());
    match op {
        Op::Set(k, v) => w.set(key(k), val(v), SetOpts::new()).unwrap().effects,
        Op::SetNx(k, v) => w.set(key(k), val(v), SetOpts::new().nx()).unwrap().effects,
        Op::SetXx(k, v) => w.set(key(k), val(v), SetOpts::new().xx()).unwrap().effects,
        // an absolute expiry far in the future: identical on every replica
        Op::SetEx(k, v) => {
            w.set(
                key(k),
                val(v),
                SetOpts::new().pxat((T0_US / 1000 + 3_600_000) as i64),
            )
            .unwrap()
            .effects
        }
        Op::Del(k) => w.del(&[key(k)]).effects,
        Op::GetDel(k) => w.get_del(key(k)).effects,
        Op::DelIfEq(k, v) => w.del_if_eq(key(k), &val(v)).effects,
        Op::Incr(k, d) => w
            .incr_by(key(k), i64::from(*d))
            .map(|o| o.effects)
            .unwrap_or_default(),
        Op::SetKeepTtl(k, v) => {
            w.set(key(k), val(v), SetOpts::new().keep_ttl())
                .unwrap()
                .effects
        }
        Op::Expire(k, t, c) => {
            let cond = ExpireCond {
                gt: *c == 1,
                lt: *c == 2,
                ..ExpireCond::default()
            };
            w.expire(key(k), ExpireTime::PxAt(future(*t)), cond)
                .unwrap()
                .effects
        }
        Op::ExpirePast(k) => {
            w.expire(key(k), ExpireTime::PxAt(1), ExpireCond::default())
                .unwrap()
                .effects
        }
        Op::Persist(k) => w.persist(key(k)).effects,
        Op::GetExAt(k, t) => w.get_ex(key(k), GetEx::PxAt(future(*t))).unwrap().effects,
        Op::SetPx(k, v, ms) => {
            w.set(key(k), val(v), SetOpts::new().px(i64::from(*ms)))
                .unwrap()
                .effects
        }
        Op::Append(k, v) => w
            .append(key(k), val(v), Scope::Global)
            .map(|o| o.effects)
            .unwrap_or_default(),
        Op::SetRange(k, o, v) => w
            .set_range(key(k), i64::from(*o), val(v), Scope::Global)
            .map(|o| o.effects)
            .unwrap_or_default(),
        // halves: the value stays a float that INCRBYFLOAT (not INCR) takes
        Op::IncrByFloat(k, v) => w
            .incr_by_float(key(k), format!("{v}.5").as_bytes(), Scope::Global)
            .map(|o| o.effects)
            .unwrap_or_default(),
        Op::IncrEx(k, d, e, f, float) => {
            let bit = |i: u8| *f & (1 << i) != 0;
            let ubound = bit(3).then_some(3);
            let by = if *float {
                IncrExBy::Float {
                    by: F64(f64::from(*d) + 0.5),
                    lbound: None,
                    ubound: ubound.map(|u| F64(u as f64)),
                }
            } else {
                IncrExBy::Int {
                    by: i64::from(*d),
                    lbound: None,
                    ubound,
                }
            };
            let expiry = match e {
                0 => Expiry::KeepTtl,
                1..=4 => Expiry::PxAt(future(*e - 1)),
                5 => Expiry::None,
                _ => Expiry::Px(3),
            };
            let args = IncrEx {
                nx: bit(0),
                xx: bit(1) && !bit(0),
                enx: bit(2) && matches!(expiry, Expiry::PxAt(_) | Expiry::Px(_)),
                saturate: bit(4),
                expiry,
                by,
            };
            w.incr_ex(key(k), args, Scope::Global)
                .map(|o| o.effects)
                .unwrap_or_default()
        }
        Op::MSet(a, b, v) => {
            let pairs = vec![
                vkv_core::Kv::new(&key(a), val(v)),
                vkv_core::Kv::new(&key(b), val(v)),
            ];
            w.mset(pairs, SetOpts::new()).unwrap().effects
        }
    }
}

/// Absolute expiry times far in the future: identical on every replica, never reached.
fn future(t: u8) -> i64 {
    (T0_US / 1000 + 3_600_000 + u64::from(t) * 1000) as i64
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(512))]

    /// Replicas doing concurrent writes converge once every effect reached every replica,
    /// whatever the order, with duplicates, and with interleaved local writes.
    #[test]
    fn replicas_converge(
        script in prop::collection::vec((0usize..3, op_strategy(), 0u64..3_000), 1..60),
        deliver_seed in prop::collection::vec(any::<prop::sample::Index>(), 200),
    ) {
        let clocks: Vec<_> = (0..3).map(|i| Arc::new(ManualClock::new(T0_US + i * 7))).collect();
        let nodes: Vec<Keyspace> = (0..3)
            .map(|i| Keyspace::new(
                Config { origin: OriginId(100 + i as u64), shards: 2, ..Config::default() },
                clocks[i].clone(),
            ))
            .collect();

        // every node has an inbox; effects are delivered at random points in time
        let mut inbox: Vec<Vec<Effect>> = vec![vec![], vec![], vec![]];
        let mut seeds = deliver_seed.iter().cycle();
        let deliver_one = |node: usize, inbox: &mut Vec<Vec<Effect>>, idx: &prop::sample::Index| {
            if inbox[node].is_empty() { return; }
            let i = idx.index(inbox[node].len());
            let e = inbox[node].remove(i);
            nodes[node].observe(e.stamp().hlc).ok();
            nodes[node].apply(&e);
            // duplicates are harmless
            if i.is_multiple_of(3) { nodes[node].apply(&e); }
        };

        for (node, op, advance_us) in &script {
            clocks[*node].advance_us(*advance_us);
            for e in run(&nodes[*node], op) {
                for (other, inbox) in inbox.iter_mut().enumerate() {
                    if other != *node { inbox.push(e.clone()); }
                }
            }
            for n in 0..3 { deliver_one(n, &mut inbox, seeds.next().unwrap()); }
        }
        for n in 0..3 {
            while !inbox[n].is_empty() { deliver_one(n, &mut inbox, seeds.next().unwrap()); }
        }

        let first = nodes[0].entries();
        for n in &nodes[1..] {
            prop_assert_eq!(&n.entries(), &first);
        }
    }
}
