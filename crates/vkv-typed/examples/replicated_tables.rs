//! Typed tables on keyspaces that replicate each other: `cargo run -p vkv-typed --example
//! replicated_tables`
//!
//! Without a node, the application moves the effects itself. A table writes with its scope, so
//! the effects say where they belong: here, `Global` keys go to the other region, `Node` keys
//! stay home. The other side reads the same table definition and gets typed values, checked
//! once, read in place.
//!
//! - `TableDef`: prefix, key codec, value kind and scope in one place
//! - counter tables merge as CRDTs: increments in both regions add up
//! - typed reads on the replica, a delete that replicates, and scans

use std::sync::Arc;

use rkyv::{Archive, Serialize};
use vkv_core::{Config, Effect, Keyspace, ManualClock, OriginId, Scope, SetOpts};
use vkv_typed::{BeU64, Counter, Error, Rkyv, TableDef, TypedExt, Utf8};

#[derive(Archive, Serialize)]
struct Client {
    name: String,
    redirect_uris: Vec<String>,
}

/// OAuth clients, the same everywhere.
struct Clients;
impl TableDef for Clients {
    type Key = Utf8;
    type Value = Rkyv<Client>;
    const PREFIX: &'static [u8] = b"client:";
    const SCOPE: Scope = Scope::Global;
}

/// Logins per user id, counted in every region.
struct Logins;
impl TableDef for Logins {
    type Key = BeU64;
    type Value = Counter;
    const PREFIX: &'static [u8] = b"logins:";
    const SCOPE: Scope = Scope::Global;
}

/// Rate limit buckets of this node only.
struct RateLimits;
impl TableDef for RateLimits {
    type Key = Utf8;
    type Value = Counter;
    const PREFIX: &'static [u8] = b"rl:";
    const SCOPE: Scope = Scope::Node;
}

fn region(origin: u64, clock: &Arc<ManualClock>) -> Keyspace {
    Keyspace::new(
        Config {
            origin: OriginId(origin),
            keep_deleted: true, // deletes must replicate as markers
            ..Config::default()
        },
        clock.clone(),
    )
}

/// Ships what belongs elsewhere: in a real system, a frame over the network.
fn ship(to: &Keyspace, effects: &[Effect]) -> usize {
    let mut sent = 0;
    for e in effects.iter().filter(|e| e.scope != Scope::Node) {
        to.observe(e.stamp().hlc)
            .expect("clock drift within bounds");
        to.apply(e);
        sent += 1;
    }
    sent
}

fn main() -> Result<(), Error> {
    let clock = Arc::new(ManualClock::new(1_800_000_000_000_000));
    let (eu, us) = (region(1, &clock), region(2, &clock));

    // --- a value table: written in one region, read in the other ------------------------------
    let client = Client {
        name: "dashboard".into(),
        redirect_uris: vec!["https://dash.example.org/cb".into()],
    };
    let out = eu
        .table_of::<Clients>()
        .with(eu.local())
        .set("dash", &client, SetOpts::new())?;
    assert_eq!(out.effects[0].scope, Scope::Global, "the table's scope");
    ship(&us, &out.effects);

    let c = us.table_of::<Clients>().get("dash")?.expect("replicated");
    println!(
        "us reads client {:?}: {:?}",
        c.view().name.as_str(),
        c.view().redirect_uris[0].as_str()
    );

    // --- counter tables: both regions count, the sum is the same everywhere ---------------------
    let (eu_logins, us_logins) = (eu.counters_of::<Logins>(), us.counters_of::<Logins>());
    let mut to_us = Vec::new();
    let mut to_eu = Vec::new();
    for _ in 0..3 {
        to_us.extend(eu_logins.with(eu.local()).incr_by(&42, 1)?.effects);
    }
    for _ in 0..4 {
        to_eu.extend(us_logins.with(us.local()).incr_by(&42, 1)?.effects);
    }
    // concurrently: neither had seen the other's increments
    assert_eq!(
        (eu_logins.get(&42)?, us_logins.get(&42)?),
        (Some(3), Some(4))
    );
    ship(&us, &to_us);
    ship(&eu, &to_eu);
    assert_eq!(
        (eu_logins.get(&42)?, us_logins.get(&42)?),
        (Some(7), Some(7))
    );
    println!(
        "logins of user 42: 3 in eu + 4 in us = {}",
        eu_logins.get(&42)?.unwrap()
    );

    // --- a node-scoped table: its effects stay home ---------------------------------------------
    let out = eu
        .counters_of::<RateLimits>()
        .with(eu.local())
        .incr_by("10.0.0.1", 1)?;
    assert_eq!(out.effects[0].scope, Scope::Node);
    assert_eq!(ship(&us, &out.effects), 0, "nothing shipped");
    assert_eq!(us.counters_of::<RateLimits>().get("10.0.0.1")?, None);
    println!("rate limit of 10.0.0.1: counted in eu only");

    // --- a delete replicates; scans list what is left ----------------------------------------
    let clients = eu.table_of::<Clients>();
    let w = clients.with(eu.local());
    let other = Client {
        name: "cli".into(),
        redirect_uris: vec!["http://localhost:8080".into()],
    };
    let mut effects = w.set("cli", &other, SetOpts::new())?.effects.to_vec();
    effects.extend(w.del("dash").effects);
    ship(&us, &effects);
    let names: Vec<String> = us
        .table_of::<Clients>()
        .scan()
        .into_iter()
        .map(|r| r.map(|(key, _)| key))
        .collect::<Result<_, _>>()?;
    assert_eq!(names, ["cli"]);
    println!("clients in us after the delete: {names:?}");

    // both regions hold the same global entries
    let global = |ks: &Keyspace| {
        let mut v: Vec<_> = ks
            .entries()
            .into_iter()
            .filter(|e| e.scope != Scope::Node)
            .map(|e| (e.key().to_vec(), e.is_deleted()))
            .collect();
        v.sort();
        v
    };
    assert_eq!(global(&eu), global(&us));

    println!("replicated_tables: all assertions passed");
    Ok(())
}
