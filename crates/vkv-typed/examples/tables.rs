//! Typed tables as an application cache: `cargo run -p vkv-typed --example tables`
//!
//! Each cache is a table with a fixed-length prefix (`{code}v:` for values, `{code}c:` for
//! counters), so no prefix is a prefix of another and a cache is cleared with one prefix delete.
//! A `TableDef` names the prefix, the key and value codecs and the scope in one place: a session
//! can only be read as a session, and rendered pages stay on their node.
//!
//! Tables also work without a `TableDef`: `node.table::<K, C>(prefix)` and
//! `node.counters::<K>(prefix)` name the codecs where they are used. Their scope comes from the
//! node's namespaces (`node.namespace`), `Global` if none matches. The keys are ordinary keys:
//! untyped reads, RESP clients and other tables see the same bytes.

use rkyv::{Archive, Serialize};
use vkv::{Node, ReadConsistency, Scope, SetOpts};
use vkv_typed::{Counter, Decimal, Opaque, Rkyv, TableDef, TypedExt, Utf8, register};

#[derive(Archive, Serialize, Debug)]
struct Session {
    id: String,
    user_id: Option<String>,
    roles: Vec<String>,
    exp: i64,
}

#[derive(Archive, Serialize, Debug)]
struct Profile {
    name: String,
    locale: String,
}

#[derive(Archive, Serialize, Debug)]
struct AuthCode {
    client_id: String,
    user_id: String,
    scopes: Vec<String>,
}

// the caches: prefix, codecs and scope in one place each
struct Sessions;
impl TableDef for Sessions {
    type Key = Utf8;
    type Value = Rkyv<Session>;
    const PREFIX: &'static [u8] = b"sev:";
}

struct AuthCodes;
impl TableDef for AuthCodes {
    type Key = Utf8;
    type Value = Rkyv<AuthCode>;
    const PREFIX: &'static [u8] = b"acv:";
}

/// Rendered pages: encoded elsewhere, never replicated.
struct Html;
impl TableDef for Html {
    type Key = Utf8;
    type Value = Opaque;
    const PREFIX: &'static [u8] = b"htv:";
    const SCOPE: Scope = Scope::Node;
}

/// Rate limits: counters, in this region only.
struct RateLimits;
impl TableDef for RateLimits {
    type Key = Utf8;
    type Value = Counter;
    const PREFIX: &'static [u8] = b"irc:";
    const SCOPE: Scope = Scope::Cluster;
}

#[tokio::main]
async fn main() -> Result<(), vkv_typed::Error> {
    let node = Node::builder()
        .node_id("n1")
        .cluster_id("tables")
        .start()
        .await
        .expect("node");
    // once at startup: the node learns each table's scope
    register::<Sessions>(&node);
    register::<AuthCodes>(&node);
    register::<Html>(&node);
    register::<RateLimits>(&node);

    let sessions = node.table_of::<Sessions>();
    let codes = node.table_of::<AuthCodes>();
    let html = node.table_of::<Html>();
    let limits = node.counters_of::<RateLimits>();

    // a session with a TTL; the key is built on the stack, no `format!`
    let s = Session {
        id: "s-1".into(),
        user_id: Some("u-1".into()),
        roles: vec!["admin".into()],
        exp: 1_900_000_000,
    };
    sessions.set(&s.id, &s, SetOpts::new().ex(3600)).await?;

    // the hot path: a local read, checked once, fields read in place
    if let Some(t) = sessions.get_local("s-1")? {
        let v = t.view();
        println!(
            "session {} user {:?} roles {:?}",
            v.id,
            v.user_id.as_ref().map(rkyv::string::ArchivedString::as_str),
            v.roles
                .iter()
                .map(rkyv::string::ArchivedString::as_str)
                .collect::<Vec<_>>()
        );
    }

    // single use: atomic in the region with Raft
    let code = AuthCode {
        client_id: "app".into(),
        user_id: "u-1".into(),
        scopes: vec!["openid".into()],
    };
    codes.set("c-1", &code, SetOpts::new().ex(60)).await?;
    for attempt in 1..=2 {
        match codes.get_del("c-1").await? {
            Some(Ok(c)) => println!("attempt {attempt}: redeemed for {}", c.view().client_id),
            Some(Err(m)) => println!("attempt {attempt}: redeemed, but not an auth code: {m}"),
            None => println!("attempt {attempt}: already redeemed"),
        }
    }

    // the snapshot of a cache: keys decoded, values checked
    for row in sessions.scan(ReadConsistency::Local).await? {
        let (id, s) = row?;
        println!("snapshot: {id} expires {}", s.view().exp);
    }

    // a page rendered elsewhere: bytes as they are, on this node only
    html.set("index", "<h1>hi</h1>", SetOpts::new()).await?;
    let page = html.get_local("index")?.expect("stored");
    println!("html: {}", String::from_utf8_lossy(page.view()));

    // counters next to the values, in their own table
    for _ in 0..3 {
        limits.incr_by("10.0.0.1", 1).await?;
    }
    println!("rate limit 10.0.0.1: {:?}", limits.get("10.0.0.1").await?);

    // clearing one cache leaves the others alone
    codes.set("c-2", &code, SetOpts::new().ex(60)).await?;
    println!("cleared {} session(s)", sessions.clear().await?);
    println!(
        "auth code c-2 still there: {}",
        codes.get_local("c-2")?.is_some()
    );

    plain_tables(&node).await
}

/// Tables without a `TableDef`: codecs named at the call, scope from the node's namespaces.
async fn plain_tables(node: &Node) -> Result<(), vkv_typed::Error> {
    // numeric ids as canonical decimals: `user:42`, readable over RESP
    let profiles = node.table::<Decimal<u64>, Rkyv<Profile>>(b"user:");
    let p = Profile {
        name: "Ada".into(),
        locale: "en-GB".into(),
    };
    profiles.set(&42, &p, SetOpts::new()).await?;
    assert_eq!(profiles.key(&42).as_ref(), b"user:42");
    assert_eq!(
        node.scope_of("user:42"),
        Scope::Global,
        "no namespace: global"
    );
    let u = profiles.get(&42).await?.expect("stored");
    println!(
        "plain table: user 42 is {} ({})",
        u.view().name,
        u.view().locale
    );

    // the same key, untyped: the node holds the encoded bytes, nothing typed about them
    let raw = node.get("user:42").await?.expect("stored");
    println!("untyped read of user:42: {} bytes", raw.len());

    // a scope for a plain table: a namespace, before the first write
    node.namespace("draft:", Scope::Node);
    let drafts = node.table::<Utf8, Opaque>(b"draft:");
    drafts
        .set("post-1", b"half a sentence".to_vec(), SetOpts::new())
        .await?;
    assert_eq!(node.scope_of(drafts.key("post-1")), Scope::Node);
    println!("plain table: drafts stay on this node");

    // plain counters, decimal keys
    let views = node.counters::<Decimal<u64>>(b"views:");
    for _ in 0..5 {
        views.incr_by(&42, 1).await?;
    }
    assert_eq!(views.get(&42).await?, Some(5));
    // counters are integers: untyped clients read them as decimal text
    assert_eq!(node.get("views:42").await?.as_deref(), Some(&b"5"[..]));
    println!("plain counters: user 42 viewed 5 times");

    // a row that is not a profile: the scan reports it, the other rows still decode
    node.set("user:7", "not a profile", SetOpts::new())
        .await
        .expect("set");
    let rows = profiles.scan(ReadConsistency::Local).await?;
    let ok = rows.iter().filter(|r| r.is_ok()).count();
    println!(
        "scan of user:*: {ok} profile(s), {} refused",
        rows.len() - ok
    );
    assert_eq!((ok, rows.len()), (1, 2));
    println!("tables: all assertions passed");
    Ok(())
}
