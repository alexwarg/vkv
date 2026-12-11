//! VKVRDB: vkv's snapshot file, modeled on Valkey's RDB: opcodes, length-prefixed
//! fields, aux fields and a CRC64 trailer. Entries keep their clocks, scopes, counters and
//! deletion markers, which Valkey RDB has no place for.
//!
//! ```text
//! "VKVRDB" u16 version (LE)  u8 flags (0: no compression)
//! AUX      0xFA key value                 any number, unknown keys are skipped
//! SELECTDB 0xFE db                        0: the replicated keyspace, 1: node-local data
//! SCOPE    0xFD scope                     0 Global | 1 Cluster | 2 Node
//!   entry: [EXPIRE_MS 0xFC u64 LE] CLOCK 0xF0 stamp  TYPE key [value]
//!          TYPE: 0 string | 2 pn-counter (base, parts) | 3 deleted (no value)
//! EVENTS   0xF2 count (index sub payload global)*
//! EOF      0xFF crc64 (LE) over everything before it (Jones, as in Valkey)
//! ```
//!
//! Lengths and integers are LEB128 varints, as in the rest of vkv's codec.

mod crc64;
pub mod dir;

pub use crc64::crc64;
pub use dir::SnapshotDir;

use bytes::Bytes;
use std::collections::BTreeMap;
use vkv_core::codec::{self, Dec, Enc};
use vkv_core::{Entry, Hlc, Keyspace, Lru, OriginId, PnCounter, Scope, Value, ValueRef};

pub const MAGIC: &[u8; 6] = b"VKVRDB";
pub const VERSION: u16 = 1;

const OP_CLOCK: u8 = 0xF0;
const OP_EVENTS: u8 = 0xF2;
const OP_EXPIRE_MS: u8 = 0xFC;
const OP_SCOPE: u8 = 0xFD;
const OP_SELECTDB: u8 = 0xFE;
const OP_AUX: u8 = 0xFA;
const OP_EOF: u8 = 0xFF;

const TYPE_STRING: u8 = 0;
const TYPE_COUNTER: u8 = 2;
const TYPE_DELETED: u8 = 3;

/// The replicated keyspace.
pub const DB_MAIN: u8 = 0;
/// Node-local data.
pub const DB_NODE: u8 = 1;

/// Well-known aux keys.
pub mod aux {
    pub const CTIME: &str = "ctime";
    pub const VKV_VERSION: &str = "vkv-ver";
    pub const NODE_ID: &str = "node-id";
    pub const CLUSTER_ID: &str = "cluster-id";
    /// The keyspace HLC when the snapshot was taken.
    pub const HLC: &str = "hlc";
    pub const COUNTER_HORIZON: &str = "counter-horizon";
    pub const GC_BOUNDARY: &str = "gc-boundary";
    /// Multi-master: (peer, run, next) where this node is in each peer's log.
    pub const MM_RESUME: &str = "mm-resume";
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Error(pub String);

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "VKVRDB: {}", self.0)
    }
}

impl std::error::Error for Error {}

impl From<codec::DecodeError> for Error {
    fn from(e: codec::DecodeError) -> Self {
        Error(e.to_string())
    }
}

/// An event of the Raft event ring.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RdbEvent {
    pub index: u64,
    pub sub: u32,
    pub payload: Bytes,
    pub global: bool,
}

/// A decoded file.
#[derive(Debug, Clone, Default)]
pub struct Rdb {
    pub version: u16,
    pub aux: BTreeMap<String, Bytes>,
    /// Entries per db ([`DB_MAIN`], [`DB_NODE`]), in file order.
    pub dbs: BTreeMap<u8, Vec<Entry>>,
    pub events: Vec<RdbEvent>,
}

impl Rdb {
    pub fn aux_hlc(&self, key: &str) -> Option<Hlc> {
        let mut d = Dec::new(self.aux.get(key)?.clone());
        codec::get_hlc(&mut d).ok()
    }

    pub fn aux_str(&self, key: &str) -> Option<String> {
        self.aux
            .get(key)
            .map(|v| String::from_utf8_lossy(v).into_owned())
    }

    /// Multi-master resume positions from [`aux::MM_RESUME`].
    pub fn mm_resume(&self) -> Vec<(String, OriginId, u64)> {
        self.aux
            .get(aux::MM_RESUME)
            .and_then(|v| decode_resume(v.clone()).ok())
            .unwrap_or_default()
    }

    pub fn entries(&self, db: u8) -> &[Entry] {
        self.dbs.get(&db).map_or(&[], |v| v.as_slice())
    }

    /// Loads db `db` into `ks` (snapshot install: no effects, no LWW), and restores the clocks
    /// from the aux fields. Returns the number of entries.
    pub fn load_into(&self, db: u8, ks: &Keyspace) -> usize {
        let entries = self.entries(db);
        for e in entries {
            ks.restore_entry(e.clone());
        }
        if let Some(h) = self.aux_hlc(aux::HLC) {
            ks.restore_hlc(h);
        }
        if db == DB_MAIN {
            if let Some(h) = self.aux_hlc(aux::COUNTER_HORIZON) {
                ks.raise_counter_horizon(h);
            }
            if let Some(h) = self.aux_hlc(aux::GC_BOUNDARY) {
                ks.restore_gc_boundary(h);
            }
        }
        entries.len()
    }
}

pub fn hlc_bytes(h: Hlc) -> Bytes {
    let mut out = Vec::new();
    codec::put_hlc(&mut out, h);
    out.into()
}

pub fn encode_resume(positions: &[(String, OriginId, u64)]) -> Bytes {
    let mut out = Vec::new();
    out.varint(positions.len() as u64);
    for (peer, run, next) in positions {
        out.bytes(peer.as_bytes());
        out.varint(run.0);
        out.varint(*next);
    }
    out.into()
}

fn decode_resume(b: Bytes) -> Result<Vec<(String, OriginId, u64)>, Error> {
    let mut d = Dec::new(b);
    let n = d.varint()? as usize;
    let mut out = Vec::with_capacity(n.min(1024));
    for _ in 0..n {
        out.push((d.string()?, OriginId(d.varint()?), d.varint()?));
    }
    Ok(out)
}

/// The aux fields every file carries for a keyspace: creation time, version, clocks.
pub fn keyspace_aux(ks: &Keyspace) -> BTreeMap<String, Bytes> {
    let mut aux = BTreeMap::new();
    let now = ks.clock().now_ms();
    aux.insert(aux::CTIME.into(), Bytes::from(now.to_string()));
    aux.insert(
        aux::VKV_VERSION.into(),
        Bytes::from_static(env!("CARGO_PKG_VERSION").as_bytes()),
    );
    aux.insert(aux::HLC.into(), hlc_bytes(ks.hlc()));
    aux.insert(aux::COUNTER_HORIZON.into(), hlc_bytes(ks.counter_horizon()));
    aux.insert(aux::GC_BOUNDARY.into(), hlc_bytes(ks.gc_boundary()));
    aux
}

/// Writes a file. Each db's entries come from a point-in-time [`vkv_core::Snapshot`].
#[derive(Debug, Default)]
pub struct Writer {
    out: Vec<u8>,
    scope: Option<Scope>,
}

impl Writer {
    pub fn new(aux: &BTreeMap<String, Bytes>) -> Self {
        let mut out = Vec::with_capacity(1 << 16);
        out.extend_from_slice(MAGIC);
        out.extend_from_slice(&VERSION.to_le_bytes());
        out.push(0); // flags: no compression
        for (k, v) in aux {
            out.push(OP_AUX);
            out.bytes(k.as_bytes());
            out.bytes(v);
        }
        Writer { out, scope: None }
    }

    pub fn db(&mut self, db: u8, snapshot: &vkv_core::Snapshot) -> &mut Self {
        self.out.push(OP_SELECTDB);
        self.out.push(db);
        self.scope = None;
        let mut cursor = vkv_core::SnapshotCursor::default();
        while !cursor.is_done() {
            for e in snapshot.next_chunk(&mut cursor, 4096) {
                self.entry(&e);
            }
        }
        self
    }

    /// Writes a db from loose entries (tools, tests).
    pub fn db_entries<'a>(
        &mut self,
        db: u8,
        entries: impl IntoIterator<Item = &'a Entry>,
    ) -> &mut Self {
        self.out.push(OP_SELECTDB);
        self.out.push(db);
        self.scope = None;
        for e in entries {
            self.entry(e);
        }
        self
    }

    fn entry(&mut self, e: &Entry) {
        let key = e.key();
        if self.scope != Some(e.scope) {
            self.out.push(OP_SCOPE);
            self.out.push(scope_byte(e.scope));
            self.scope = Some(e.scope);
        }
        let out = &mut self.out;
        if let Some(at) = e.expire_at() {
            out.push(OP_EXPIRE_MS);
            out.extend_from_slice(&at.to_le_bytes());
        }
        out.push(OP_CLOCK);
        codec::put_stamp(out, e.stamp);
        match e.value() {
            ValueRef::Bytes(v) => {
                out.push(TYPE_STRING);
                out.bytes(key);
                out.bytes(v);
            }
            ValueRef::Counter(c) => {
                out.push(TYPE_COUNTER);
                out.bytes(key);
                out.varint(zz(c.base));
                out.varint(c.parts().len() as u64);
                for (o, p) in c.parts() {
                    out.varint(o.0);
                    codec::put_part(out, *p);
                }
            }
            ValueRef::Deleted => {
                out.push(TYPE_DELETED);
                out.bytes(key);
            }
        }
    }

    pub fn events(&mut self, events: &[RdbEvent]) -> &mut Self {
        self.out.push(OP_EVENTS);
        self.out.varint(events.len() as u64);
        for e in events {
            self.out.varint(e.index);
            self.out.varint(u64::from(e.sub));
            self.out.bytes(&e.payload);
            self.out.push(u8::from(e.global));
        }
        self
    }

    pub fn finish(mut self) -> Vec<u8> {
        self.out.push(OP_EOF);
        let crc = crc64(0, &self.out);
        self.out.extend_from_slice(&crc.to_le_bytes());
        self.out
    }
}

fn scope_byte(s: Scope) -> u8 {
    match s {
        Scope::Global => 0,
        Scope::Cluster => 1,
        Scope::Node => 2,
    }
}

fn zz(v: i64) -> u64 {
    ((v << 1) ^ (v >> 63)) as u64
}

fn unzz(v: u64) -> i64 {
    ((v >> 1) as i64) ^ -((v & 1) as i64)
}

/// Decodes and checks a file (magic, version, CRC).
pub fn decode(data: &[u8]) -> Result<Rdb, Error> {
    if data.len() < MAGIC.len() + 3 + 1 + 8 || &data[..6] != MAGIC {
        return Err(Error("not a VKVRDB file".into()));
    }
    let (body, crc) = data.split_at(data.len() - 8);
    let want = u64::from_le_bytes(crc.try_into().expect("8 bytes"));
    if crc64(0, body) != want {
        return Err(Error("CRC mismatch".into()));
    }
    let version = u16::from_le_bytes([data[6], data[7]]);
    if version != VERSION {
        return Err(Error(format!("unsupported version {version}")));
    }
    if data[8] != 0 {
        return Err(Error(format!("unsupported flags {}", data[8])));
    }
    let mut d = Dec::new(Bytes::copy_from_slice(&body[9..]));
    let mut rdb = Rdb {
        version,
        ..Rdb::default()
    };
    let mut db = DB_MAIN;
    let mut scope = Scope::Cluster;
    let mut expire = None;
    loop {
        match d.u8()? {
            OP_AUX => {
                let k = d.string()?;
                rdb.aux.insert(k, d.bytes()?);
            }
            OP_SELECTDB => {
                db = d.u8()?;
                rdb.dbs.entry(db).or_default();
            }
            OP_SCOPE => {
                scope = match d.u8()? {
                    0 => Scope::Global,
                    1 => Scope::Cluster,
                    2 => Scope::Node,
                    _ => return Err(Error("scope".into())),
                }
            }
            OP_EXPIRE_MS => {
                let mut b = [0u8; 8];
                for x in &mut b {
                    *x = d.u8()?;
                }
                expire = Some(u64::from_le_bytes(b));
            }
            OP_CLOCK => {
                let stamp = codec::get_stamp(&mut d)?;
                let ty = d.u8()?;
                let key = d.span()?;
                // a string as its position in the buffer, anything else decoded
                let value = match ty {
                    TYPE_STRING => Ok(d.span()?),
                    TYPE_COUNTER => {
                        let mut c = PnCounter::new(unzz(d.varint()?));
                        let n = d.varint()?;
                        for _ in 0..n {
                            let o = OriginId(d.varint()?);
                            c.merge_part(o, codec::get_part(&mut d)?);
                        }
                        Err(Value::Counter(c))
                    }
                    TYPE_DELETED => Err(Value::Deleted),
                    t => return Err(Error(format!("unknown type {t}"))),
                };
                let (key, lru) = (d.at(key), Lru::default());
                let entry = match value {
                    Ok(v) => Entry::bytes(key, d.source(v), expire.take(), stamp, scope, lru),
                    Err(v) => Entry::new(key, v, expire.take(), stamp, scope, lru),
                };
                rdb.dbs.entry(db).or_default().push(entry);
            }
            OP_EVENTS => {
                let n = d.varint()? as usize;
                let mut events = Vec::with_capacity(n.min(1 << 16));
                for _ in 0..n {
                    events.push(RdbEvent {
                        index: d.varint()?,
                        sub: d.varint()? as u32,
                        payload: d.bytes()?,
                        global: d.u8()? != 0,
                    });
                }
                rdb.events = events;
            }
            OP_EOF => {
                if !d.is_empty() {
                    return Err(Error("data after EOF".into()));
                }
                return Ok(rdb);
            }
            op => return Err(Error(format!("unknown opcode {op:#04x}"))),
        }
    }
}
