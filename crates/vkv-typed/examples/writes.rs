//! Typed writes and what they give back: `cargo run -p vkv-typed --example writes`
//!
//! Writes to a keyspace name their writer (`with(ks.local())`), so a write that bypasses a
//! node's replication is never the default. Each returns its reply and the effects to
//! replicate, like the untyped `Writer`.
//!
//! Operations that change the store and return the old value (`SET … GET`, `GETSET`,
//! `GETDEL`, `GETEX`) check that value after the change: if it is not a value of the codec,
//! they cannot undo the change, so they return a `Mismatch` that holds the bytes instead of
//! losing them.

use std::sync::Arc;

use bytes::Bytes;
use rkyv::{Archive, Serialize};
use vkv_core::{Config, GetEx, Keyspace, SetOpts, SystemClock};
use vkv_typed::{Mismatch, Opaque, Rkyv, TypedExt};

#[derive(Archive, Serialize, Debug)]
struct Session {
    user: String,
    roles: Vec<String>,
}

fn session(user: &str, roles: &[&str]) -> Session {
    Session {
        user: user.into(),
        roles: roles.iter().map(ToString::to_string).collect(),
    }
}

fn main() -> Result<(), vkv_typed::Error> {
    let ks = Keyspace::new(Config::default(), Arc::new(SystemClock));
    let sessions = ks.typed::<Rkyv<Session>>();
    let w = sessions.with(ks.local());

    // --- SET: the reply and the effects ------------------------------------------------------
    let out = w.set(
        "sess:1",
        &session("ada", &["admin"]),
        SetOpts::new().ex(3600),
    )?;
    assert!(out.reply.applied && out.reply.old.is_none());
    println!("SET: applied, {} effect(s) to replicate", out.effects.len());

    // --- SET … GET: the old value, read in place -------------------------------------------------
    let out = w.set(
        "sess:1",
        &session("ada", &["admin", "ops"]),
        SetOpts::new().get(),
    )?;
    let old = out.reply.old.expect("there was one").expect("a session");
    println!("SET GET: old roles {:?}", roles(old.view()));

    // GETSET: the same, without a TTL
    let old = w.get_set("sess:1", &session("ada", &["ops"]))?.reply;
    assert_eq!(
        roles(old.expect("old").expect("a session").view()),
        ["admin", "ops"]
    );

    // --- GETEX: read and change the expiry in one step -------------------------------------------
    let t = w.get_ex("sess:1", GetEx::Ex(60))?.reply;
    assert_eq!(
        t.expect("stored").expect("a session").view().user.as_str(),
        "ada"
    );
    assert!(ks.ttl("sess:1") <= 60);

    // --- GETDEL: take once ------------------------------------------------------------------------
    let out = w.get_del("sess:1");
    assert_eq!(out.effects.len(), 1, "the delete replicates");
    let taken = out.reply.expect("stored").expect("a session");
    println!("GETDEL: took the session of {}", taken.view().user);
    // the value stays readable after the delete: `taken` holds the block
    assert!(sessions.get("sess:1")?.is_none());
    assert_eq!(roles(taken.view()), ["ops"]);

    // --- a value that is not a session: the bytes come back -----------------------------------
    ks.local()
        .set("sess:2", "written by someone else", SetOpts::new())
        .expect("set");
    // a read just fails the check: nothing changed
    assert!(sessions.get("sess:2").is_err());
    // a take cannot undo the delete: the mismatch carries the bytes
    match w.get_del("sess:2").reply {
        Some(Err(Mismatch { val, error })) => {
            println!(
                "GETDEL of a foreign value: deleted, bytes kept ({:?})",
                String::from_utf8_lossy(&val)
            );
            assert!(!error.is_empty(), "and why the codec refused them");
        }
        other => panic!("expected a mismatch, got {other:?}"),
    }
    assert!(ks.get("sess:2").is_none(), "deleted all the same");

    // --- Opaque: bytes another serializer wrote, handed over without a copy ----------------------
    let pages = ks.typed::<Opaque>();
    let pw = pages.with(ks.local());
    let html = vec![b'<'; 64 * 1024]; // e.g. a rendered page
    let ptr = html.as_ptr();
    pw.set("page:/", html, SetOpts::new())?; // owned: the buffer becomes the block's
    assert_eq!(pages.get("page:/")?.expect("stored").view().as_ptr(), ptr);
    let shared = Bytes::from_static(b"<p>shared</p>");
    pw.set("page:/about", &shared, SetOpts::new())?; // borrowed `Bytes`: a reference count
    pw.set("page:/x", "<p>small</p>", SetOpts::new())?; // `&str`: copied into the block
    println!("Opaque: a 64 KiB page stored without a copy");

    println!("writes: all assertions passed");
    Ok(())
}

fn roles(s: &ArchivedSession) -> Vec<&str> {
    s.roles
        .iter()
        .map(rkyv::string::ArchivedString::as_str)
        .collect()
}
