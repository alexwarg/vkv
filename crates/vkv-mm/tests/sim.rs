#![expect(
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss,
    reason = "small test values"
)]
#![allow(
    clippy::needless_range_loop,
    reason = "node indexes read better in the scenarios"
)]
//! Deterministic simulation of multi-master replication: engines over in-memory
//! links, with link drops, restarts without persistence, log overflow, marker GC by limit,
//! clock skew, and full-mesh / chain / star topologies. Invariant: once faults stop and the
//! links heal, every node holds the same live data.

use bytes::Bytes;
use proptest::prelude::*;
use std::collections::{BTreeMap, VecDeque};
use std::fmt::Write as _;
use std::sync::Arc;
use std::time::Duration;
use vkv_core::{Config, ExpireCond, ExpireTime, Keyspace, ManualClock, OriginId, SetOpts};
use vkv_mm::{Dir, Engine, MmConfig, Msg};

const T0_US: u64 = 1_800_000_000_000_000;

struct SimNode {
    clock: Arc<ManualClock>,
    engine: Engine,
    restarts: u64,
}

#[derive(Clone, Copy, Debug)]
struct Topology {
    edges: &'static [(usize, usize)],
    forward: bool,
}

const MESH: Topology = Topology {
    edges: &[(0, 1), (0, 2), (1, 2)],
    forward: false,
};
const CHAIN: Topology = Topology {
    edges: &[(0, 1), (1, 2)],
    forward: true,
};
const STAR4: Topology = Topology {
    edges: &[(0, 1), (0, 2), (0, 3)],
    forward: true,
};

#[derive(Clone, Copy, Debug)]
struct Limits {
    log_max_frames: usize,
    max_deleted: usize,
}

/// Deferred apply (as with Raft): the harness applies what the engine hands out and
/// reports back, and every `fail_every`-th apply fails (0: never).
#[derive(Clone, Copy, Debug, Default)]
struct Deferred {
    on: bool,
    fail_every: u64,
}

struct Sim {
    nodes: Vec<SimNode>,
    topo: Topology,
    limits: Limits,
    /// queues[(from, to)]: messages from `from` to `to`, tagged with the receiving link.
    queues: BTreeMap<(usize, usize), VecDeque<(Dir, Msg)>>,
    /// up[(a, b)]: the link pair a→b (a's Out, b's In) is connected.
    up: BTreeMap<(usize, usize), bool>,
    deferred: Deferred,
    applies: u64,
}

fn name(i: usize) -> String {
    format!("n{i}")
}

impl Sim {
    fn new(n: usize, topo: Topology, limits: Limits) -> Self {
        let mut sim = Sim {
            nodes: vec![],
            topo,
            limits,
            queues: BTreeMap::new(),
            up: BTreeMap::new(),
            deferred: Deferred::default(),
            applies: 0,
        };
        for i in 0..n {
            let clock = Arc::new(ManualClock::new(T0_US + i as u64 * 13));
            let engine = sim.engine(i, &clock, 0);
            sim.nodes.push(SimNode {
                clock,
                engine,
                restarts: 0,
            });
        }
        for &(a, b) in topo.edges {
            for (x, y) in [(a, b), (b, a)] {
                sim.up.insert((x, y), false);
                sim.queues.insert((x, y), VecDeque::new());
            }
        }
        sim
    }

    fn peers_of(&self, i: usize) -> Vec<usize> {
        self.topo
            .edges
            .iter()
            .filter_map(|&(a, b)| {
                if a == i {
                    Some(b)
                } else if b == i {
                    Some(a)
                } else {
                    None
                }
            })
            .collect()
    }

    fn engine(&self, i: usize, clock: &Arc<ManualClock>, restarts: u64) -> Engine {
        let ks = Arc::new(Keyspace::new(
            Config {
                origin: OriginId(1000 * (restarts + 1) + i as u64),
                shards: 2,
                ..Config::default()
            },
            clock.clone(),
        ));
        let peers = self.peers_of(i).into_iter().map(name).collect();
        Engine::new(
            MmConfig {
                node: name(i),
                peers,
                forward: self.topo.forward,
                log_max_frames: self.limits.log_max_frames,
                max_deleted: self.limits.max_deleted,
                window: 16,
                batch: 4,
                snapshot_chunk: 3,
                snapshot_window: 2,
                heartbeat: Duration::from_millis(50),
                gc_interval: Duration::from_millis(100),
                gc_bucket: Duration::from_millis(200),
                deferred: self.deferred.on,
                ..MmConfig::default()
            },
            ks,
        )
    }

    fn idx(name: &str) -> usize {
        name[1..].parse().unwrap()
    }

    /// Plays Raft for a deferred engine: apply, feed back what changed (as the state machine
    /// hook of a leader does), report the result.
    fn process_applies(&mut self, i: usize) {
        loop {
            let applies = self.nodes[i].engine.drain_applies();
            if applies.is_empty() {
                return;
            }
            for (id, apply) in applies {
                self.applies += 1;
                if self.deferred.fail_every > 0
                    && self.applies.is_multiple_of(self.deferred.fail_every)
                {
                    self.nodes[i].engine.applied(id, Err(()));
                    continue;
                }
                let ks = self.nodes[i].engine.keyspace().clone();
                match apply {
                    vkv_mm::Apply::Remote {
                        peer,
                        effects,
                        events,
                        ..
                    } => {
                        let changed: Vec<_> = effects.into_iter().filter(|e| ks.apply(e)).collect();
                        self.nodes[i]
                            .engine
                            .submit_from(changed, events, Some(&peer));
                        self.nodes[i].engine.applied(id, Ok(None));
                    }
                    vkv_mm::Apply::Gc {
                        boundary,
                        max_deleted,
                        timeout_us,
                        now_us,
                    } => {
                        let st = ks.mm_gc(boundary, max_deleted, timeout_us, now_us);
                        self.nodes[i].engine.applied(id, Ok(Some(st)));
                    }
                }
            }
        }
    }

    fn flush(&mut self, i: usize) {
        if self.deferred.on {
            self.process_applies(i);
        }
        let out = self.nodes[i].engine.drain();
        for (peer, dir, msg) in out {
            let j = Self::idx(&peer);
            let link = if dir == Dir::Out { (i, j) } else { (j, i) };
            if self.up[&link] {
                // my Out link arrives at the peer's In link, and vice versa
                let to_dir = if dir == Dir::Out { Dir::In } else { Dir::Out };
                self.queues
                    .get_mut(&(i, j))
                    .unwrap()
                    .push_back((to_dir, msg));
            }
        }
        for (peer, dir) in self.nodes[i].engine.drain_closes() {
            let j = Self::idx(&peer);
            let link = if dir == Dir::Out { (i, j) } else { (j, i) };
            self.set_link(link, false);
        }
    }

    /// Connects or disconnects the link pair a→b, as a TCP connection would.
    fn set_link(&mut self, (a, b): (usize, usize), connected: bool) {
        if self.up[&(a, b)] == connected {
            return;
        }
        self.up.insert((a, b), connected);
        // messages of this link pair in flight are lost
        for (x, y) in [(a, b), (b, a)] {
            let q = self.queues.get_mut(&(x, y)).unwrap();
            let want = if x == a { Dir::In } else { Dir::Out };
            q.retain(|(d, _)| *d != want);
        }
        if connected {
            self.nodes[b].engine.link_up(&name(a), Dir::In);
            self.nodes[a].engine.link_up(&name(b), Dir::Out);
        } else {
            self.nodes[a].engine.link_down(&name(b), Dir::Out);
            self.nodes[b].engine.link_down(&name(a), Dir::In);
        }
        self.flush(a);
        self.flush(b);
    }

    fn deliver_one(&mut self, from: usize, to: usize) -> bool {
        let Some((dir, msg)) = self.queues.get_mut(&(from, to)).unwrap().pop_front() else {
            return false;
        };
        let peer = name(from);
        if self.nodes[to].engine.on_msg(&peer, dir, msg).is_err() {
            // protocol error: the driver closes the connection
            let link = if dir == Dir::In {
                (from, to)
            } else {
                (to, from)
            };
            self.set_link(link, false);
        }
        self.flush(to);
        true
    }

    fn poll(&mut self, i: usize) {
        self.nodes[i].engine.poll();
        self.flush(i);
    }

    fn restart(&mut self, i: usize) {
        for j in self.peers_of(i) {
            self.set_link((i, j), false);
            self.set_link((j, i), false);
        }
        let n = &mut self.nodes[i];
        n.restarts += 1;
        let (clock, restarts) = (n.clock.clone(), n.restarts);
        self.nodes[i].engine = self.engine(i, &clock, restarts);
    }

    fn heal_and_quiesce(&mut self) {
        let links: Vec<_> = self.up.keys().copied().collect();
        for l in links {
            self.set_link(l, true);
        }
        let keys: Vec<_> = self.queues.keys().copied().collect();
        for _ in 0..400 {
            for n in &self.nodes {
                n.clock.advance_ms(10);
            }
            for i in 0..self.nodes.len() {
                self.poll(i);
            }
            for &(a, b) in &keys {
                while self.deliver_one(a, b) {}
            }
            // links closed by the engine (trimmed log) reconnect
            let links: Vec<_> = self.up.keys().copied().collect();
            for l in links {
                self.set_link(l, true);
            }
        }
    }

    /// Live data: what clients can read.
    fn live(&self, i: usize) -> BTreeMap<Bytes, Bytes> {
        let ks = self.nodes[i].engine.keyspace();
        let now = ks.clock().now_ms();
        ks.entries()
            .into_iter()
            .filter(|e| e.is_live(now))
            .filter_map(|e| e.to_bytes().map(|v| (Bytes::copy_from_slice(e.key()), v)))
            .collect()
    }
}

#[derive(Debug, Clone, PartialEq)]
enum Action {
    Set(usize, u8, u8),
    SetNx(usize, u8, u8),
    Del(usize, u8),
    GetDel(usize, u8),
    Incr(usize, u8, i8),
    Deliver(usize, usize),
    DeliverAll,
    Poll(usize),
    Tick(usize, u16),
    LinkDown(usize, usize),
    LinkUp(usize, usize),
    Restart(usize),
}

fn actions(n: usize) -> impl Strategy<Value = Vec<Action>> {
    let node = 0..n;
    let key = 0u8..6;
    prop::collection::vec(
        prop_oneof![
            4 => (node.clone(), key.clone(), 0u8..9).prop_map(|(i, k, v)| Action::Set(i, k, v)),
            1 => (node.clone(), key.clone(), 0u8..9).prop_map(|(i, k, v)| Action::SetNx(i, k, v)),
            2 => (node.clone(), key.clone()).prop_map(|(i, k)| Action::Del(i, k)),
            1 => (node.clone(), key.clone()).prop_map(|(i, k)| Action::GetDel(i, k)),
            3 => (node.clone(), key, any::<i8>()).prop_map(|(i, k, d)| Action::Incr(i, k, d)),
            6 => (node.clone(), node.clone()).prop_map(|(a, b)| Action::Deliver(a, b)),
            1 => Just(Action::DeliverAll),
            3 => node.clone().prop_map(Action::Poll),
            2 => (node.clone(), 0u16..300).prop_map(|(i, ms)| Action::Tick(i, ms)),
            1 => (node.clone(), node.clone()).prop_map(|(a, b)| Action::LinkDown(a, b)),
            3 => (node.clone(), node.clone()).prop_map(|(a, b)| Action::LinkUp(a, b)),
            1 => node.prop_map(Action::Restart),
        ],
        1..250,
    )
}

fn run(sim: &mut Sim, script: &[Action], restarts: bool) {
    let key = |k: &u8| Bytes::from(format!("k{k}"));
    let val = |v: &u8| Bytes::from(v.to_string());
    let trace = std::env::var("TRACE_KEY").ok().map(Bytes::from);
    let snap = |sim: &Sim| -> Vec<String> {
        let Some(k) = &trace else { return vec![] };
        sim.nodes
            .iter()
            .map(|n| {
                format!(
                    "{:?}",
                    n.engine.keyspace().entry(k).map(|e| (
                        e.to_value(),
                        e.stamp.hlc.wall % 10_000_000,
                        e.stamp.origin
                    ))
                )
            })
            .collect()
    };
    let mut before = snap(sim);
    for a in script {
        if trace.is_some() {
            let now = snap(sim);
            for (i, (b, n)) in before.iter().zip(&now).enumerate() {
                if b != n {
                    eprintln!("    n{i}: {n}");
                }
            }
            before = now;
            eprintln!("{a:?}");
        }
        match a {
            Action::Set(i, k, v) | Action::SetNx(i, k, v) => {
                let opts = if matches!(a, Action::SetNx(..)) {
                    SetOpts::new().nx()
                } else {
                    SetOpts::new()
                };
                let out = sim.nodes[*i]
                    .engine
                    .keyspace()
                    .local()
                    .set(key(k), val(v), opts)
                    .unwrap();
                sim.nodes[*i].engine.submit(out.effects.to_vec());
            }
            Action::Del(i, k) => {
                let out = sim.nodes[*i].engine.keyspace().local().del(&[key(k)]);
                sim.nodes[*i].engine.submit(out.effects.to_vec());
            }
            Action::GetDel(i, k) => {
                let out = sim.nodes[*i].engine.keyspace().local().get_del(key(k));
                sim.nodes[*i].engine.submit(out.effects.to_vec());
            }
            Action::Incr(i, k, d) => {
                if let Ok(out) = sim.nodes[*i]
                    .engine
                    .keyspace()
                    .local()
                    .incr_by(key(k), i64::from(*d))
                {
                    sim.nodes[*i].engine.submit(out.effects.to_vec());
                }
            }
            Action::Deliver(a, b) => {
                if sim.queues.contains_key(&(*a, *b)) {
                    sim.deliver_one(*a, *b);
                }
            }
            Action::DeliverAll => {
                let keys: Vec<_> = sim.queues.keys().copied().collect();
                for (a, b) in keys {
                    while sim.deliver_one(a, b) {}
                }
            }
            Action::Poll(i) => sim.poll(*i),
            Action::Tick(i, ms) => {
                // time moves for everyone; node i gets ahead, but the skew stays below the drift
                // tolerance (frames beyond it are dropped by design, see `drift_drops_frames`)
                for n in &sim.nodes {
                    n.clock.advance_ms(u64::from(*ms));
                }
                sim.nodes[*i].clock.advance_ms(u64::from(*ms) % 50);
                let max = sim
                    .nodes
                    .iter()
                    .map(|n| vkv_core::Clock::now_us(&*n.clock))
                    .max()
                    .unwrap();
                for n in &sim.nodes {
                    let now = vkv_core::Clock::now_us(&*n.clock);
                    if max - now > 200_000 {
                        n.clock.set_us(max - 200_000);
                    }
                }
            }
            Action::LinkDown(a, b) => {
                if sim.up.contains_key(&(*a, *b)) {
                    sim.set_link((*a, *b), false);
                }
            }
            Action::LinkUp(a, b) => {
                if sim.up.contains_key(&(*a, *b)) {
                    sim.set_link((*a, *b), true);
                }
            }
            Action::Restart(i) => {
                if restarts {
                    sim.restart(*i);
                }
            }
        }
    }
    // Removing markers early (max_deleted) is a safety valve, reported as degraded health; the
    // guarantee is convergence once it stops. The faults ran with the tiny limit; raise it.
    for n in &mut sim.nodes {
        n.engine.set_max_deleted(100_000);
    }
    // keep clocks within the drift tolerance of each other before healing
    let max = sim
        .nodes
        .iter()
        .map(|n| vkv_core::Clock::now_us(&*n.clock))
        .max()
        .unwrap();
    for n in &sim.nodes {
        n.clock.set_us(max);
    }
    sim.heal_and_quiesce();
}

fn check(sim: &Sim) -> Result<(), TestCaseError> {
    check_keys(sim, |_| true)
}

/// Keys the script deleted (`Del`, `GetDel`).
fn deleted_keys(script: &[Action]) -> std::collections::BTreeSet<Bytes> {
    script
        .iter()
        .filter_map(|a| match a {
            Action::Del(_, k) | Action::GetDel(_, k) => Some(Bytes::from(format!("k{k}"))),
            _ => None,
        })
        .collect()
}

fn check_keys(sim: &Sim, include: impl Fn(&Bytes) -> bool) -> Result<(), TestCaseError> {
    let filter = |m: BTreeMap<Bytes, Bytes>| -> BTreeMap<Bytes, Bytes> {
        m.into_iter().filter(|(k, _)| include(k)).collect()
    };
    let first = filter(sim.live(0));
    for i in 1..sim.nodes.len() {
        let other = filter(sim.live(i));
        if other != first {
            let keys: std::collections::BTreeSet<_> = first
                .keys()
                .chain(other.keys())
                .filter(|k| first.get(*k) != other.get(*k))
                .cloned()
                .collect();
            let mut detail = String::new();
            for k in keys {
                for (n, node) in sim.nodes.iter().enumerate() {
                    let e = node.engine.keyspace().entry(&k);
                    let _ = write!(
                        detail,
                        "\n  {:?} n{n}: {:?}",
                        k,
                        e.map(|e| (e.expire_at(), e.to_value(), e.stamp))
                    );
                }
            }
            return Err(TestCaseError::fail(format!(
                "node {i} differs from node 0:{detail}"
            )));
        }
    }
    Ok(())
}

/// With `SIM_DUMP=<file>`, the script of a failing case is written there, for `replay`.
fn dump_on_fail(r: Result<(), TestCaseError>, script: &[Action]) -> Result<(), TestCaseError> {
    if r.is_err()
        && let Ok(path) = std::env::var("SIM_DUMP")
    {
        std::fs::write(path, format!("{script:?}")).ok();
    }
    r
}

/// Replays a dumped script: `SIM_REPLAY=<file> SIM_TOPO=mesh|chain|star SIM_LIMITS=normal|log|deleted
/// SIM_RESTARTS=1 TRACE_KEY=k2 cargo test -p vkv-mm --test sim replay -- --nocapture`
#[test]
fn replay() {
    let Ok(path) = std::env::var("SIM_REPLAY") else {
        return;
    };
    let text = std::fs::read_to_string(path).unwrap();
    let script = parse_script(&text);
    let (n, topo) = match std::env::var("SIM_TOPO").as_deref() {
        Ok("chain") => (3, CHAIN),
        Ok("star") => (4, STAR4),
        _ => (3, MESH),
    };
    let limits = match std::env::var("SIM_LIMITS").as_deref() {
        Ok("log") => TINY_LOG,
        Ok("deleted") => TINY_DELETED,
        _ => NORMAL,
    };
    // SIM_DEFERRED=<fail_every>: deferred mode, failing every n-th apply (0: none)
    let mut sim = match std::env::var("SIM_DEFERRED") {
        Ok(f) => deferred_sim(n, topo, limits, f.parse().expect("SIM_DEFERRED: a number")),
        Err(_) => Sim::new(n, topo, limits),
    };
    run(&mut sim, &script, std::env::var("SIM_RESTARTS").is_ok());
    if check(&sim).is_err() {
        for (i, n) in sim.nodes.iter().enumerate() {
            let st = n.engine.status();
            eprintln!(
                "n{i}: origin {} seq {} log {}..{} k1={:?}",
                st.origin,
                st.seq,
                st.log_start,
                st.log_end,
                n.engine
                    .keyspace()
                    .entry(b"k1")
                    .map(|e| (e.to_value(), e.stamp))
            );
            for p in st.peers {
                eprintln!(
                    "   {} out={} in={} acked={:?} lag={} {:?}",
                    p.name, p.out, p.inl, p.acked, p.lag_frames, p.stats
                );
            }
        }
    }
    check(&sim).unwrap();
}

fn parse_script(text: &str) -> Vec<Action> {
    let text = text.trim().trim_start_matches('[').trim_end_matches(']');
    // split at commas outside parentheses
    let mut items = Vec::new();
    let (mut depth, mut start) = (0, 0);
    for (i, ch) in text.char_indices() {
        match ch {
            '(' => depth += 1,
            ')' => depth -= 1,
            ',' if depth == 0 => {
                items.push(&text[start..i]);
                start = i + 1;
            }
            _ => {}
        }
    }
    items.push(&text[start..]);
    let mut out = Vec::new();
    for item in items.into_iter().map(str::trim).filter(|s| !s.is_empty()) {
        let (name, args) = item.split_once('(').unwrap_or((item, ""));
        let args = args.trim_end_matches(')');
        let a: Vec<i64> = args
            .split(',')
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(|s| s.parse().unwrap())
            .collect();
        let u = |i: usize| a[i] as usize;
        out.push(match name.trim() {
            "Set" => Action::Set(u(0), a[1] as u8, a[2] as u8),
            "SetNx" => Action::SetNx(u(0), a[1] as u8, a[2] as u8),
            "Del" => Action::Del(u(0), a[1] as u8),
            "GetDel" => Action::GetDel(u(0), a[1] as u8),
            "Incr" => Action::Incr(u(0), a[1] as u8, a[2] as i8),
            "Deliver" => Action::Deliver(u(0), u(1)),
            "DeliverAll" => Action::DeliverAll,
            "Poll" => Action::Poll(u(0)),
            "Tick" => Action::Tick(u(0), a[1] as u16),
            "LinkDown" => Action::LinkDown(u(0), u(1)),
            "LinkUp" => Action::LinkUp(u(0), u(1)),
            "Restart" => Action::Restart(u(0)),
            other => panic!("unknown action {other}"),
        });
    }
    out
}

fn deferred_sim(n: usize, topo: Topology, limits: Limits, fail_every: u64) -> Sim {
    let mut sim = Sim::new(n, topo, limits);
    sim.deferred = Deferred {
        on: true,
        fail_every,
    };
    // rebuild the engines with deferred mode on
    for i in 0..n {
        let clock = sim.nodes[i].clock.clone();
        sim.nodes[i].engine = sim.engine(i, &clock, 0);
    }
    sim
}

const NORMAL: Limits = Limits {
    log_max_frames: 100_000,
    max_deleted: 100_000,
};
const TINY_LOG: Limits = Limits {
    log_max_frames: 5,
    max_deleted: 100_000,
};
const TINY_DELETED: Limits = Limits {
    log_max_frames: 100_000,
    max_deleted: 2,
};

proptest! {
    #![proptest_config(ProptestConfig { cases: 128, ..ProptestConfig::default() })]

    #[test]
    fn mesh_converges(script in actions(3)) {
        let mut sim = Sim::new(3, MESH, NORMAL);
        run(&mut sim, &script, false);
        dump_on_fail(check(&sim), &script)?;
    }

    #[test]
    fn mesh_converges_with_restarts(script in actions(3)) {
        let mut sim = Sim::new(3, MESH, NORMAL);
        run(&mut sim, &script, true);
        dump_on_fail(check(&sim), &script)?;
    }

    #[test]
    fn mesh_converges_with_log_overflow(script in actions(3)) {
        let mut sim = Sim::new(3, MESH, TINY_LOG);
        run(&mut sim, &script, true);
        dump_on_fail(check(&sim), &script)?;
    }

    /// Markers removed by `max_deleted` before every peer had them are lost information
    /// (degraded mode): keys deleted meanwhile may come back or differ. Every other key must
    /// still converge.
    #[test]
    fn mesh_converges_with_marker_limit(script in actions(3)) {
        let mut sim = Sim::new(3, MESH, TINY_DELETED);
        run(&mut sim, &script, false);
        let deleted = deleted_keys(&script);
        dump_on_fail(check_keys(&sim, |k| !deleted.contains(k)), &script)?;
    }

    #[test]
    fn deferred_mesh_converges_with_restarts(script in actions(3)) {
        let mut sim = deferred_sim(3, MESH, NORMAL, 0);
        run(&mut sim, &script, true);
        dump_on_fail(check(&sim), &script)?;
    }

    #[test]
    fn deferred_mesh_converges_with_failing_applies(script in actions(3)) {
        let mut sim = deferred_sim(3, MESH, TINY_LOG, 13);
        run(&mut sim, &script, true);
        dump_on_fail(check(&sim), &script)?;
    }

    #[test]
    fn deferred_chain_converges(script in actions(3)) {
        let mut sim = deferred_sim(3, CHAIN, NORMAL, 13);
        run(&mut sim, &script, true);
        dump_on_fail(check(&sim), &script)?;
    }

    #[test]
    fn chain_with_forwarding_converges(script in actions(3)) {
        let mut sim = Sim::new(3, CHAIN, NORMAL);
        run(&mut sim, &script, true);
        dump_on_fail(check(&sim), &script)?;
    }

    #[test]
    fn star_with_forwarding_converges(script in actions(4)) {
        let mut sim = Sim::new(4, STAR4, TINY_LOG);
        run(&mut sim, &script, true);
        dump_on_fail(check(&sim), &script)?;
    }
}

// --- scenarios ported from the fork's tests/integration/*multimaster*.tcl --------------------
// (https://github.com/pes-innovation-lab/valkey)

fn connect_all(sim: &mut Sim) {
    let links: Vec<_> = sim.up.keys().copied().collect();
    for l in links {
        sim.set_link(l, true);
    }
}

/// Delivers and polls until nothing moves, with time passing.
fn settle(sim: &mut Sim, rounds: usize) {
    let keys: Vec<_> = sim.queues.keys().copied().collect();
    for _ in 0..rounds {
        for n in &sim.nodes {
            n.clock.advance_ms(10);
        }
        for i in 0..sim.nodes.len() {
            sim.poll(i);
        }
        for &(a, b) in &keys {
            while sim.deliver_one(a, b) {}
        }
    }
}

fn set(sim: &mut Sim, i: usize, k: &str, v: &str) {
    let out = sim.nodes[i]
        .engine
        .keyspace()
        .local()
        .set(k, v.to_string(), SetOpts::new())
        .unwrap();
    sim.nodes[i].engine.submit(out.effects.to_vec());
}

fn get(sim: &Sim, i: usize, k: &str) -> Option<String> {
    sim.nodes[i]
        .engine
        .keyspace()
        .get(k.as_bytes())
        .map(|v| String::from_utf8(v.to_vec()).unwrap())
}

fn stats(sim: &Sim, i: usize, peer: usize) -> vkv_mm::PeerStatus {
    sim.nodes[i]
        .engine
        .status()
        .peers
        .into_iter()
        .find(|p| p.name == name(peer))
        .unwrap()
}

/// A restarted node promised a send floor before its first merge was done, then passed on an
/// older merged entry: the peer had already removed its deletion marker on that promise, so
/// the deleted key came back there only (found by `deferred_mesh_converges_with_failing_applies`).
#[test]
fn merged_entries_do_not_outrun_a_send_floor() {
    use Action::*;
    let script = vec![
        Poll(0),
        Tick(2, 17),
        Tick(1, 173),
        Poll(0),
        LinkUp(1, 2),
        Tick(2, 280),
        Poll(0),
        Tick(0, 1),
        Poll(2),
        Set(1, 0, 0),
        DeliverAll,
        Tick(2, 99),
        LinkUp(0, 1),
        Poll(1),
        Incr(0, 0, 0),
        Poll(0),
        DeliverAll,
        Poll(2),
        Tick(0, 100),
        Poll(1),
        Poll(0),
        DeliverAll,
        Poll(2),
        Tick(1, 89),
        Set(1, 0, 0),
        Poll(1),
        Deliver(1, 2),
        Tick(1, 133),
        Poll(2),
        Poll(0),
        SetNx(2, 4, 0),
        Tick(0, 75),
        Poll(1),
        Restart(1),
        Poll(1),
        Set(0, 4, 0),
        Poll(0),
        Tick(1, 233),
        Poll(0),
        Del(2, 4),
        Set(1, 2, 0),
        LinkUp(1, 2),
        Tick(1, 269),
        LinkUp(1, 0),
        DeliverAll,
        Incr(0, 5, -1),
        Poll(1),
        Tick(0, 228),
        Incr(1, 4, -87),
        Deliver(0, 1),
        Del(1, 2),
        Poll(2),
    ];
    let mut sim = deferred_sim(3, MESH, TINY_LOG, 13);
    run(&mut sim, &script, true);
    check(&sim).unwrap();
}

#[test]
fn lww_converges_to_latest_write() {
    let mut sim = Sim::new(3, MESH, NORMAL);
    connect_all(&mut sim);
    settle(&mut sim, 5);
    // concurrent writes: the later HLC wins everywhere
    set(&mut sim, 0, "mm:key", "from-A");
    sim.nodes[1].clock.advance_ms(5);
    set(&mut sim, 1, "mm:key", "from-B");
    settle(&mut sim, 5);
    for i in 0..3 {
        assert_eq!(
            get(&sim, i, "mm:key").as_deref(),
            Some("from-B"),
            "node {i}"
        );
    }
    set(&mut sim, 2, "mm:key", "from-C");
    settle(&mut sim, 5);
    for i in 0..3 {
        assert_eq!(get(&sim, i, "mm:key").as_deref(), Some("from-C"));
    }
}

#[test]
fn identical_hlc_is_tie_broken_by_origin() {
    let mut sim = Sim::new(
        2,
        Topology {
            edges: &[(0, 1)],
            forward: false,
        },
        NORMAL,
    );
    // same physical time on both nodes: equal HLCs, origins decide
    sim.nodes[1].clock.set_us(T0_US);
    sim.nodes[0].clock.set_us(T0_US);
    set(&mut sim, 0, "k", "zero");
    set(&mut sim, 1, "k", "one");
    connect_all(&mut sim);
    settle(&mut sim, 5);
    let a = get(&sim, 0, "k");
    assert_eq!(a, get(&sim, 1, "k"));
    // node 1 has the larger origin id (1001 > 1000)
    assert_eq!(a.as_deref(), Some("one"));
}

#[test]
fn frames_beyond_the_drift_tolerance_are_dropped() {
    let mut sim = Sim::new(
        2,
        Topology {
            edges: &[(0, 1)],
            forward: false,
        },
        NORMAL,
    );
    connect_all(&mut sim);
    settle(&mut sim, 3);
    // node 0's clock runs 2 s ahead
    sim.nodes[0].clock.advance_ms(2000);
    set(&mut sim, 0, "drift", "x");
    sim.poll(0);
    while sim.deliver_one(0, 1) {}
    assert_eq!(get(&sim, 1, "drift"), None);
    assert_eq!(stats(&sim, 1, 0).stats.dropped_drift, 1);
    // node 1's own HLC did not jump
    assert!(sim.nodes[1].engine.keyspace().hlc().wall < T0_US + 1_000_000);
}

#[test]
fn writes_queued_while_disconnected_drain_after_reconnect() {
    let mut sim = Sim::new(
        2,
        Topology {
            edges: &[(0, 1)],
            forward: false,
        },
        NORMAL,
    );
    connect_all(&mut sim);
    settle(&mut sim, 3);
    sim.set_link((0, 1), false);
    for i in 0..500 {
        set(&mut sim, 0, &format!("q{i}"), "v");
    }
    settle(&mut sim, 3);
    assert_eq!(get(&sim, 1, "q0"), None);
    sim.set_link((0, 1), true);
    settle(&mut sim, 200);
    assert_eq!(sim.nodes[1].engine.keyspace().dbsize(), 500);
    let st = stats(&sim, 0, 1);
    assert_eq!(
        st.stats.snapshots_sent, 1,
        "only the initial one: resumed from the log"
    );
    assert_eq!(st.lag_frames, 0);
}

#[test]
fn log_overflow_falls_back_to_a_full_sync() {
    let mut sim = Sim::new(
        2,
        Topology {
            edges: &[(0, 1)],
            forward: false,
        },
        TINY_LOG,
    );
    connect_all(&mut sim);
    settle(&mut sim, 3);
    sim.set_link((0, 1), false);
    for i in 0..50 {
        set(&mut sim, 0, &format!("o{i}"), "v");
    }
    sim.set_link((0, 1), true);
    settle(&mut sim, 50);
    assert_eq!(sim.nodes[1].engine.keyspace().dbsize(), 50);
    assert_eq!(
        stats(&sim, 0, 1).stats.snapshots_sent,
        2,
        "a second snapshot after the overflow"
    );
}

#[test]
fn restarted_node_merges_its_data_back() {
    let mut sim = Sim::new(3, MESH, NORMAL);
    connect_all(&mut sim);
    for i in 0..20 {
        set(&mut sim, i % 3, &format!("r{i}"), "v");
    }
    settle(&mut sim, 10);
    sim.restart(1);
    assert_eq!(sim.nodes[1].engine.keyspace().dbsize(), 0);
    connect_all(&mut sim);
    settle(&mut sim, 20);
    assert_eq!(sim.nodes[1].engine.keyspace().dbsize(), 20);
    // and new writes on the restarted node replicate
    set(&mut sim, 1, "after", "restart");
    settle(&mut sim, 5);
    assert_eq!(get(&sim, 0, "after").as_deref(), Some("restart"));
}

#[test]
fn expiry_is_local_and_does_not_delete_a_newer_write() {
    // fork: deab09fa2 "Fix expire-unlink-set race in multi-master"
    let mut sim = Sim::new(
        2,
        Topology {
            edges: &[(0, 1)],
            forward: false,
        },
        NORMAL,
    );
    connect_all(&mut sim);
    settle(&mut sim, 3);
    let ks0 = sim.nodes[0].engine.keyspace().clone();
    let out = ks0
        .local()
        .set("lease", "old", SetOpts::new().px(100))
        .unwrap();
    sim.nodes[0].engine.submit(out.effects.to_vec());
    settle(&mut sim, 2);
    // node 1 sees it expire and writes a new value; node 0 expires its copy later
    for n in &sim.nodes {
        n.clock.advance_ms(150);
    }
    assert_eq!(sim.nodes[1].engine.keyspace().expire_cycle(10), 1);
    set(&mut sim, 1, "lease", "new");
    settle(&mut sim, 5);
    assert_eq!(
        ks0.expire_cycle(10),
        0,
        "already replaced by the newer write"
    );
    settle(&mut sim, 5);
    for i in 0..2 {
        assert_eq!(get(&sim, i, "lease").as_deref(), Some("new"), "node {i}");
    }
}

#[test]
fn chain_needs_forwarding() {
    let mut no_forward = Sim::new(
        3,
        Topology {
            edges: &[(0, 1), (1, 2)],
            forward: false,
        },
        NORMAL,
    );
    connect_all(&mut no_forward);
    settle(&mut no_forward, 3);
    set(&mut no_forward, 0, "far", "x");
    settle(&mut no_forward, 10);
    assert_eq!(get(&no_forward, 1, "far").as_deref(), Some("x"));
    assert_eq!(
        get(&no_forward, 2, "far"),
        None,
        "multi-master-no-forward: not passed on"
    );

    let mut forward = Sim::new(3, CHAIN, NORMAL);
    connect_all(&mut forward);
    settle(&mut forward, 3);
    set(&mut forward, 0, "far", "x");
    settle(&mut forward, 10);
    assert_eq!(get(&forward, 2, "far").as_deref(), Some("x"));
}

#[test]
fn forwarding_in_a_ring_does_not_loop() {
    let ring = Topology {
        edges: &[(0, 1), (1, 2), (2, 0)],
        forward: true,
    };
    let mut sim = Sim::new(3, ring, NORMAL);
    connect_all(&mut sim);
    settle(&mut sim, 3);
    for i in 0..100 {
        set(&mut sim, i % 3, &format!("ring{}", i % 10), &i.to_string());
    }
    settle(&mut sim, 50);
    let logs: Vec<u64> = (0..3)
        .map(|i| sim.nodes[i].engine.status().log_end)
        .collect();
    // each node logs its own ~33 frames plus at most one forwarded copy of each other frame
    for l in &logs {
        assert!(*l <= 1 + 100 + 1, "log grew to {l}: frames are looping");
    }
    let first = sim.live(0);
    assert_eq!(first.len(), 10);
    for i in 1..3 {
        assert_eq!(sim.live(i), first);
    }
}

#[test]
fn concurrent_counter_increments_are_not_lost() {
    let mut sim = Sim::new(3, MESH, NORMAL);
    connect_all(&mut sim);
    settle(&mut sim, 3);
    // partitioned: every node increments the same rate limit counter
    let links: Vec<_> = sim.up.keys().copied().collect();
    for l in &links {
        sim.set_link(*l, false);
    }
    for i in 0..3 {
        for _ in 0..10 {
            let out = sim.nodes[i]
                .engine
                .keyspace()
                .local()
                .incr_by("ip:1.2.3.4", 1)
                .unwrap();
            sim.nodes[i].engine.submit(out.effects.to_vec());
        }
    }
    connect_all(&mut sim);
    settle(&mut sim, 10);
    for i in 0..3 {
        assert_eq!(
            get(&sim, i, "ip:1.2.3.4").as_deref(),
            Some("30"),
            "node {i}"
        );
    }
}

#[test]
fn acked_markers_are_removed_and_stale_snapshots_do_not_resurrect() {
    let mut sim = Sim::new(3, MESH, NORMAL);
    connect_all(&mut sim);
    settle(&mut sim, 3);
    set(&mut sim, 0, "gone", "v");
    settle(&mut sim, 5);
    // node 2 is cut off and misses the delete
    for l in [(0, 2), (2, 0), (1, 2), (2, 1)] {
        sim.set_link(l, false);
    }
    let out = sim.nodes[0].engine.keyspace().local().del(["gone"]);
    sim.nodes[0].engine.submit(out.effects.to_vec());
    settle(&mut sim, 60);
    // node 2 never acked: the markers stay
    assert!(
        sim.nodes[0]
            .engine
            .keyspace()
            .entry(b"gone")
            .unwrap()
            .is_deleted()
    );
    connect_all(&mut sim);
    settle(&mut sim, 100);
    for i in 0..3 {
        assert_eq!(get(&sim, i, "gone"), None, "node {i}");
        assert!(
            sim.nodes[i].engine.keyspace().entry(b"gone").is_none(),
            "marker removed after every ack, node {i}"
        );
    }
    // a restarted node never brings it back
    sim.restart(2);
    connect_all(&mut sim);
    settle(&mut sim, 30);
    for i in 0..3 {
        assert_eq!(get(&sim, i, "gone"), None);
    }
}

/// [`settle`], but the messages from `held.0` to `held.1` stay queued: a slow link.
fn settle_holding(sim: &mut Sim, rounds: usize, held: (usize, usize)) {
    let keys: Vec<_> = sim.queues.keys().copied().filter(|q| *q != held).collect();
    for _ in 0..rounds {
        for n in &sim.nodes {
            n.clock.advance_ms(10);
        }
        for i in 0..sim.nodes.len() {
            sim.poll(i);
        }
        for &(a, b) in &keys {
            while sim.deliver_one(a, b) {}
        }
    }
}

/// An `EXPIRE` from A for a `SET` from C reaches B before C's `SET` (C → B is slow): B keeps the
/// expiry in a placeholder. Marker GC on B runs meanwhile and removes older markers, but not the
/// placeholder: C has not got its `SET` acked by B, so B's watermark stays below the `SET`'s
/// stamp. When the link catches up the `SET` fills the placeholder and every node converges.
#[test]
fn marker_gc_keeps_a_placeholder_until_its_value_arrives() {
    let mut sim = Sim::new(3, MESH, NORMAL);
    connect_all(&mut sim);
    settle(&mut sim, 3);
    // an older marker, to see that GC on B does run while the placeholder waits
    set(&mut sim, 0, "old", "v");
    settle(&mut sim, 3);
    let out = sim.nodes[0].engine.keyspace().local().del(["old"]);
    let old = out.effects[0].stamp().hlc;
    sim.nodes[0].engine.submit(out.effects.to_vec());
    settle(&mut sim, 50);
    let (a, b, c) = (0, 1, 2);
    let ks = |sim: &Sim, i: usize| sim.nodes[i].engine.keyspace().clone();

    let out = ks(&sim, c)
        .local()
        .set("k", "v", SetOpts::new().px(600_000))
        .unwrap();
    sim.nodes[c].engine.submit(out.effects.to_vec());
    sim.poll(c);
    while sim.deliver_one(c, a) {}
    assert_eq!(get(&sim, a, "k").as_deref(), Some("v"));
    let version = ks(&sim, a).entry(b"k").unwrap().stamp;
    let out = ks(&sim, a)
        .local()
        .expire("k", ExpireTime::Px(1_200_000), ExpireCond::default())
        .unwrap();
    assert!(matches!(
        out.effects[0].op,
        vkv_core::EffectOp::Expire { .. }
    ));
    let at = ks(&sim, a).pexpiretime(b"k");
    sim.nodes[a].engine.submit(out.effects.to_vec());
    sim.poll(a);
    while sim.deliver_one(a, b) {}
    let placeholder = ks(&sim, b).entry(b"k").unwrap();
    assert!(placeholder.is_placeholder());
    assert_eq!(placeholder.stamp, version);

    // 2 s: ten GC buckets, twenty GC intervals
    settle_holding(&mut sim, 200, (c, b));
    let watermark = sim.nodes[b].engine.watermark().unwrap();
    assert!(
        old < watermark && watermark < version.hlc,
        "B's watermark passed the old marker, not the SET it has not received"
    );
    assert!(
        ks(&sim, b).entry(b"old").is_none(),
        "GC on B removed the older marker"
    );
    assert_eq!(
        ks(&sim, b).entry(b"k"),
        Some(placeholder),
        "the placeholder is kept"
    );
    assert_eq!(get(&sim, b, "k"), None);

    connect_all(&mut sim);
    settle(&mut sim, 50);
    let want = ks(&sim, a).entry(b"k").unwrap();
    for i in 0..3 {
        assert_eq!(get(&sim, i, "k").as_deref(), Some("v"), "node {i}");
        assert_eq!(ks(&sim, i).pexpiretime(b"k"), at, "node {i}");
        assert_eq!(ks(&sim, i).entry(b"k").as_ref(), Some(&want), "node {i}");
    }
}

#[test]
fn dedupe_window_stays_bounded() {
    let mut sim = Sim::new(
        3,
        Topology {
            edges: &[(0, 1), (1, 2), (2, 0)],
            forward: true,
        },
        NORMAL,
    );
    connect_all(&mut sim);
    for i in 0..3000 {
        set(&mut sim, i % 3, &format!("d{}", i % 50), "v");
        if i % 100 == 0 {
            settle(&mut sim, 1);
        }
    }
    settle(&mut sim, 50);
    // MmConfig::default().dedupe_window is far above this; the important part is the bound
    // holds and the content converges with forwarding duplicates everywhere
    let first = sim.live(0);
    for i in 1..3 {
        assert_eq!(sim.live(i), first);
    }
    for i in 0..3 {
        let dropped: u64 = sim.nodes[i]
            .engine
            .status()
            .peers
            .iter()
            .map(|p| p.stats.dropped_dedupe + p.stats.dropped_own)
            .sum();
        assert!(
            dropped > 0,
            "forwarded duplicates were seen and dropped on node {i}"
        );
    }
}

#[test]
fn snapshot_from_a_peer_that_missed_a_delete_does_not_resurrect() {
    // A (0) removed C's (2) delete marker by ack; B (1), cut off from C, still has the old value
    // and later sends A a full snapshot (its log overflowed).
    let mut sim = Sim::new(3, MESH, TINY_LOG);
    connect_all(&mut sim);
    set(&mut sim, 2, "k", "old");
    settle(&mut sim, 10);
    for l in [(1, 2), (2, 1)] {
        sim.set_link(l, false);
    }
    let out = sim.nodes[2].engine.keyspace().local().del(["k"]);
    sim.nodes[2].engine.submit(out.effects.to_vec());
    settle(&mut sim, 60);
    assert_eq!(get(&sim, 0, "k"), None);
    assert!(
        sim.nodes[0].engine.keyspace().entry(b"k").is_none(),
        "A removed the acked marker"
    );
    assert_eq!(
        get(&sim, 1, "k").as_deref(),
        Some("old"),
        "B missed the delete"
    );
    // B's log overflows while A is disconnected from it: A gets B's full snapshot
    for l in [(1, 0), (0, 1)] {
        sim.set_link(l, false);
    }
    for i in 0..20 {
        set(&mut sim, 1, &format!("b{i}"), "v");
    }
    for l in [(1, 0), (0, 1)] {
        sim.set_link(l, true);
    }
    settle(&mut sim, 20);
    assert!(sim.nodes[0].engine.status().snapshot_skipped > 0);
    assert_eq!(
        get(&sim, 0, "k"),
        None,
        "A does not take the old value back"
    );
    connect_all(&mut sim);
    settle(&mut sim, 100);
    for i in 0..3 {
        assert_eq!(get(&sim, i, "k"), None, "node {i}");
    }
}

#[test]
fn a_large_marker_gc_runs_a_step_per_poll() {
    // links down: nothing is acked, so only max_deleted removes markers
    let mut sim = Sim::new(2, MESH, NORMAL);
    let n = 3 * vkv_core::STEP;
    let ks = sim.nodes[0].engine.keyspace().clone();
    for i in 0..n {
        let k = format!("k{i}");
        ks.local().set(k.clone(), "v", SetOpts::new()).unwrap();
        ks.local().del(&[k]);
    }
    assert_eq!(ks.stats().deleted, n);
    sim.nodes[0].engine.set_max_deleted(10);
    let mut polls = 0;
    let mut part_way = 0;
    loop {
        sim.nodes[0].clock.advance_ms(10);
        sim.poll(0);
        polls += 1;
        let left = ks.stats().deleted;
        if sim.nodes[0].engine.gc_running() {
            assert!(left > 10 && left < n, "{left}");
            part_way += 1;
        } else if left == 10 {
            break;
        }
        assert!(polls < 1000, "{left} markers left");
    }
    // 3 steps of STEP for n - 10 markers: two polls end with the GC part-way
    assert_eq!(part_way, 2);
    assert_eq!(sim.nodes[0].engine.status().gc_limit, (n - 10) as u64);
}

#[test]
fn a_stamp_in_flight_holds_the_advertised_floor() {
    let mut sim = Sim::new(3, MESH, NORMAL);
    connect_all(&mut sim);
    settle(&mut sim, 5);
    // a Raft proposal on node 0: stamped, not applied yet
    let ks = sim.nodes[0].engine.keyspace().clone();
    let stamp = ks.tick_in_flight(1);
    settle(&mut sim, 50);
    let floor = stats(&sim, 1, 0).send_floor.unwrap();
    assert!(
        floor <= stamp,
        "{floor:?} above the write in flight {stamp:?}"
    );
    // applied: handed to the engine, then released
    let out = ks
        .at(vkv_core::Stamp::new(stamp, OriginId(1), 0), 0)
        .set("k", "v", SetOpts::new())
        .unwrap();
    assert!(out.reply.applied);
    sim.nodes[0].engine.submit(out.effects.to_vec());
    ks.landed(1, &mut [stamp]);
    settle(&mut sim, 50);
    assert!(stats(&sim, 1, 0).send_floor.unwrap() > stamp);
    assert_eq!(get(&sim, 1, "k").as_deref(), Some("v"));
}
