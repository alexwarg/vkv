//! Typed tables: a key prefix, a key codec and a value codec, bound together at compile time.
//!
//! ```ignore
//! let users = ks.table::<Decimal<u64>, Rkyv<User>>(b"user:");
//! users.with(ks.local()).set(&42, &ada, SetOpts::new())?;  // key "user:42"
//! let u = users.get(&42)?.unwrap();                         // key built on the stack
//! for row in users.scan() { let (id, user) = row?; }        // id: u64, user: Typed<Rkyv<User>>
//! ```
//!
//! A table owns every key under its prefix: all of them have keys of `K` and values of `C`, so a
//! key range cannot be read with the wrong codec by mistake. Prefixes of different tables must
//! not be prefixes of one another (`user:` and `user:admin:` would overlap); fixed-length
//! prefixes or a closing separator avoid that.
//!
//! Keys are encoded into a [`KeyBuf`] on the stack ([`KEY_STACK`] bytes, longer keys spill to
//! the heap), so a read or a delete allocates nothing for its key. The text key codecs
//! ([`Utf8`], [`Decimal`]) keep keys readable over RESP; [`BeU64`] and [`Raw`] are for keys
//! that only the application reads.

use std::fmt;
use std::marker::PhantomData;

use smallvec::SmallVec;
use vkv_core::{GetEx, Key, Keyspace, Out, Scope, SetOpts, Val, Writer};

use crate::{Checked, Codec, Error, Input, Typed, TypedSetReply, TypedWriter, out_map};

/// Keys up to this length are built on the stack.
pub const KEY_STACK: usize = 128;

/// A key being built: on the stack up to [`KEY_STACK`] bytes.
#[derive(Default)]
pub struct KeyBuf(SmallVec<[u8; KEY_STACK]>);

impl KeyBuf {
    /// An empty key.
    pub fn new() -> Self {
        Self::default()
    }

    /// Appends `bytes`.
    pub fn push(&mut self, bytes: &[u8]) {
        self.0.extend_from_slice(bytes);
    }

    /// `true` if the key had to go to the heap.
    pub fn spilled(&self) -> bool {
        self.0.spilled()
    }
}

impl AsRef<[u8]> for KeyBuf {
    fn as_ref(&self) -> &[u8] {
        &self.0
    }
}

impl fmt::Debug for KeyBuf {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "KeyBuf({:?})", String::from_utf8_lossy(&self.0))
    }
}

/// How a table's keys are written after its prefix. Like [`Codec`], implemented by zero-sized
/// marker types.
///
/// The encoding must be canonical: one key, one byte string, and [`KeyCodec::decode`] accepts
/// only what [`KeyCodec::encode`] writes. Otherwise a key could be stored twice under two
/// spellings.
pub trait KeyCodec {
    /// What lookups take: `str`, `u64`, ...
    type Key: ?Sized;
    /// What scans give back.
    type Owned;

    /// Appends `key`, encoded, to `out`.
    fn encode(key: &Self::Key, out: &mut KeyBuf);

    /// The key from the bytes after the prefix.
    ///
    /// # Errors
    ///
    /// [`Error::Decode`] if the bytes are not a key [`KeyCodec::encode`] writes.
    fn decode(bytes: &[u8]) -> Result<Self::Owned, Error>;
}

/// UTF-8 text keys: `&str` in, `String` out.
pub struct Utf8;

impl KeyCodec for Utf8 {
    type Key = str;
    type Owned = String;

    fn encode(key: &str, out: &mut KeyBuf) {
        out.push(key.as_bytes());
    }

    fn decode(bytes: &[u8]) -> Result<String, Error> {
        std::str::from_utf8(bytes)
            .map(str::to_owned)
            .map_err(|e| Error::Decode(format!("key: {e}")))
    }
}

/// Any bytes, as they are.
pub struct Raw;

impl KeyCodec for Raw {
    type Key = [u8];
    type Owned = Vec<u8>;

    fn encode(key: &[u8], out: &mut KeyBuf) {
        out.push(key);
    }

    fn decode(bytes: &[u8]) -> Result<Vec<u8>, Error> {
        Ok(bytes.to_vec())
    }
}

/// A `u64` as 8 big-endian bytes: fixed length, not readable.
pub struct BeU64;

impl KeyCodec for BeU64 {
    type Key = u64;
    type Owned = u64;

    fn encode(key: &u64, out: &mut KeyBuf) {
        out.push(&key.to_be_bytes());
    }

    fn decode(bytes: &[u8]) -> Result<u64, Error> {
        let b: [u8; 8] = bytes
            .try_into()
            .map_err(|_| Error::Decode(format!("key: {} bytes, not 8", bytes.len())))?;
        Ok(u64::from_be_bytes(b))
    }
}

/// An integer in decimal, readable over RESP: `user:42`. Canonical: no sign for positive
/// numbers, no leading zeros, no `-0`.
pub struct Decimal<T>(PhantomData<fn() -> T>);

/// The integers [`Decimal`] writes.
pub trait DecimalInt: Copy + std::str::FromStr {
    /// Whether the type has negative values.
    const SIGNED: bool;
    /// Writes the digits into the end of `buf` and returns where they start.
    fn digits(self, buf: &mut [u8; 20]) -> usize;
    /// Whether the value is below zero.
    fn is_negative(self) -> bool;
}

fn digits_u64(mut n: u64, buf: &mut [u8; 20]) -> usize {
    let mut at = buf.len();
    loop {
        at -= 1;
        buf[at] = b'0' + (n % 10) as u8;
        n /= 10;
        if n == 0 {
            return at;
        }
    }
}

macro_rules! decimal_unsigned {
    ($($t:ty),*) => {$(
        impl DecimalInt for $t {
            const SIGNED: bool = false;
            fn digits(self, buf: &mut [u8; 20]) -> usize {
                digits_u64(u64::from(self), buf)
            }
            fn is_negative(self) -> bool {
                false
            }
        }
    )*};
}

macro_rules! decimal_signed {
    ($($t:ty),*) => {$(
        impl DecimalInt for $t {
            const SIGNED: bool = true;
            fn digits(self, buf: &mut [u8; 20]) -> usize {
                digits_u64(u64::from(self.unsigned_abs()), buf)
            }
            fn is_negative(self) -> bool {
                self < 0
            }
        }
    )*};
}

decimal_unsigned!(u16, u32, u64);
decimal_signed!(i32, i64);

impl<T: DecimalInt> KeyCodec for Decimal<T> {
    type Key = T;
    type Owned = T;

    fn encode(key: &T, out: &mut KeyBuf) {
        let mut buf = [0u8; 20];
        let at = key.digits(&mut buf);
        if key.is_negative() {
            out.push(b"-");
        }
        out.push(&buf[at..]);
    }

    fn decode(bytes: &[u8]) -> Result<T, Error> {
        let bad = || Error::Decode(format!("key: not a canonical decimal: {bytes:?}"));
        let digits = match bytes {
            [b'-', rest @ ..] if T::SIGNED => rest,
            _ => bytes,
        };
        let canonical = match digits {
            [b'0'] => digits.len() == bytes.len(), // `0`, not `-0`
            [] | [b'0', ..] => false,
            _ => digits.iter().all(u8::is_ascii_digit),
        };
        if !canonical {
            return Err(bad());
        }
        // ASCII, checked above; `parse` reports overflow
        std::str::from_utf8(bytes)
            .ok()
            .and_then(|s| s.parse().ok())
            .ok_or_else(bad)
    }
}

/// A table's definition, in one place: its prefix, key codec, value kind and scope.
///
/// ```ignore
/// struct Sessions;
/// impl TableDef for Sessions {
///     type Key = Utf8;
///     type Value = Rkyv<Session>;      // or `Counter` for a counter table
///     const PREFIX: &'static [u8] = b"sev:";
///     const SCOPE: Scope = Scope::Global;
/// }
/// vkv_typed::register::<Sessions>(&node);   // once, at startup: the node learns the scope
/// let sessions = node.table_of::<Sessions>();
/// ```
pub trait TableDef {
    /// How the keys are written after the prefix.
    type Key: KeyCodec;
    /// A value [`Codec`], or [`Counter`].
    type Value;
    /// The prefix of every key of the table.
    const PREFIX: &'static [u8];
    /// Where the table's keys are replicated. A [`Table`] on a keyspace writes with it; a node
    /// learns it from [`register`](crate::register).
    const SCOPE: Scope = Scope::Global;
}

/// The value kind of a counter table: CRDT counters, see [`Counters`].
pub struct Counter;

/// The key of `key` in a table under `prefix`.
fn table_key<K: KeyCodec>(prefix: &[u8], key: &K::Key) -> KeyBuf {
    let mut out = KeyBuf::new();
    out.push(prefix);
    K::encode(key, &mut out);
    out
}

/// One row of a scan: the key decoded by `K`, the value checked by `C`.
pub type Row<K, C> = Result<(<K as KeyCodec>::Owned, Typed<C>), Error>;

fn rows<K: KeyCodec, C: Codec>(prefix: &[u8], entries: Vec<(Key, Val)>) -> Vec<Row<K, C>> {
    entries
        .into_iter()
        .map(|(k, v)| Ok((K::decode(&k[prefix.len()..])?, Typed::new(v)?)))
        .collect()
}

/// A typed table on a [`Keyspace`]: reads here, writes through [`Table::with`].
pub struct Table<'a, K, C> {
    ks: &'a Keyspace,
    prefix: &'a [u8],
    scope: Scope,
    _codecs: PhantomData<fn() -> (K, C)>,
}

impl<'a, K: KeyCodec, C: Codec> Table<'a, K, C> {
    /// The table under `prefix` in `ks`, writing in the `Global` scope unless
    /// [`Table::scope`] changes it.
    pub fn new(ks: &'a Keyspace, prefix: &'a [u8]) -> Self {
        Table {
            ks,
            prefix,
            scope: Scope::Global,
            _codecs: PhantomData,
        }
    }

    /// The table of a [`TableDef`].
    pub fn of<T: TableDef<Key = K, Value = C>>(ks: &'a Keyspace) -> Self {
        Self::new(ks, T::PREFIX).scope(T::SCOPE)
    }

    /// Writes with `scope` unless a write names its own.
    #[must_use]
    pub fn scope(mut self, scope: Scope) -> Self {
        self.scope = scope;
        self
    }

    /// The table's key prefix.
    pub fn prefix(&self) -> &'a [u8] {
        self.prefix
    }

    /// The stored key of `key`: the prefix, then `key` encoded by `K`.
    pub fn key(&self, key: &K::Key) -> KeyBuf {
        table_key::<K>(self.prefix, key)
    }

    /// The value of `key`, checked by `C`.
    ///
    /// # Errors
    ///
    /// [`Error::Decode`] if `C` does not accept the stored bytes (e.g. a counter, or a value
    /// another codec wrote).
    pub fn get(&self, key: &K::Key) -> Result<Option<Typed<C>>, Error> {
        self.ks.get(self.key(key)).map(Typed::new).transpose()
    }

    /// Every row of the table, at one point in time. A row whose key or value does not decode is
    /// an `Err` in its place: skip it or stop, as the caller sees fit.
    pub fn scan(&self) -> Vec<Row<K, C>> {
        rows::<K, C>(self.prefix, self.ks.scan_prefix(self.prefix))
    }

    /// Writes through `writer` (see [`crate::TypedKeyspace::with`]).
    pub fn with<'w>(&self, writer: Writer<'w>) -> TableWriter<'w, K, C>
    where
        'a: 'w,
    {
        TableWriter {
            w: TypedWriter::new(writer),
            prefix: self.prefix,
            scope: self.scope,
            _key: PhantomData,
        }
    }
}

/// Typed writes to a table through a [`Writer`], each with its effects to replicate.
pub struct TableWriter<'w, K, C> {
    w: TypedWriter<'w, C>,
    prefix: &'w [u8],
    scope: Scope,
    _key: PhantomData<fn() -> K>,
}

impl<K: KeyCodec, C: Codec> TableWriter<'_, K, C> {
    fn key(&self, key: &K::Key) -> KeyBuf {
        table_key::<K>(self.prefix, key)
    }

    /// `SET`, in the table's scope unless `opts` names one.
    ///
    /// # Errors
    ///
    /// [`Error::Decode`] if `input` cannot be encoded; [`Error::Store`] if the keyspace refuses the
    /// write (e.g. invalid options, `max_memory` reached with `NoEviction`, or the key exists in
    /// another scope). With `GET`, an old value `C` does not accept is a [`crate::Mismatch`], not
    /// an error.
    pub fn set<'i>(
        &self,
        key: &K::Key,
        input: impl Input<'i, C>,
        mut opts: SetOpts,
    ) -> Result<Out<TypedSetReply<C>>, Error> {
        if opts.scope == Scope::Global {
            opts.scope = self.scope;
        }
        self.w.set(self.key(key), input, opts)
    }

    /// `GETSET`: writes `input` without a TTL and returns the old value.
    ///
    /// # Errors
    ///
    /// [`Error::Decode`] if `input` cannot be encoded; [`Error::Store`] if the keyspace refuses the
    /// write (e.g. invalid options, `max_memory` reached with `NoEviction`, or the key exists in
    /// another scope).
    ///
    /// An old value `C` does not accept is a [`crate::Mismatch`], not an error.
    pub fn get_set<'i>(
        &self,
        key: &K::Key,
        input: impl Input<'i, C>,
    ) -> Result<Out<Option<Checked<C>>>, Error> {
        Ok(out_map(self.set(key, input, SetOpts::new().get())?, |r| {
            r.old
        }))
    }

    /// `GETDEL`: deletes `key` and returns its value. The key is gone even if the check fails.
    pub fn get_del(&self, key: &K::Key) -> Out<Option<Checked<C>>> {
        self.w.get_del(self.key(key))
    }

    /// `GETEX`: returns the value of `key` and changes its expiry as `opt` says.
    ///
    /// # Errors
    ///
    /// [`Error::Store`] for an invalid expiry.
    pub fn get_ex(&self, key: &K::Key, opt: GetEx) -> Result<Out<Option<Checked<C>>>, Error> {
        self.w.get_ex(self.key(key), opt)
    }

    /// `DEL`: the number of keys removed (0 or 1).
    pub fn del(&self, key: &K::Key) -> Out<i64> {
        self.w.writer().del([self.key(key)])
    }

    /// Deletes every row of the table.
    pub fn clear(&self) -> Out<i64> {
        self.w.writer().del_prefix(self.prefix)
    }
}

/// One row of a counter scan.
pub type CounterRow<K> = Result<(<K as KeyCodec>::Owned, i64), Error>;

fn counter_rows<K: KeyCodec>(prefix: &[u8], entries: Vec<(Key, Val)>) -> Vec<CounterRow<K>> {
    entries
        .into_iter()
        .map(|(k, v)| {
            let key = K::decode(&k[prefix.len()..])?;
            let n = std::str::from_utf8(&v)
                .ok()
                .and_then(|s| s.parse().ok())
                .ok_or_else(|| Error::Decode(format!("not a counter: {} bytes", v.len())))?;
            Ok((key, n))
        })
        .collect()
}

/// A counter table on a [`Keyspace`]: CRDT counters (`INCRBY`) under a prefix, kept apart from
/// value tables. Reads here, writes through [`Counters::with`].
pub struct Counters<'a, K> {
    ks: &'a Keyspace,
    prefix: &'a [u8],
    scope: Scope,
    _key: PhantomData<fn() -> K>,
}

impl<'a, K: KeyCodec> Counters<'a, K> {
    /// The counter table under `prefix` in `ks`, creating counters in the `Global` scope
    /// unless [`Counters::scope`] changes it.
    pub fn new(ks: &'a Keyspace, prefix: &'a [u8]) -> Self {
        Counters {
            ks,
            prefix,
            scope: Scope::Global,
            _key: PhantomData,
        }
    }

    /// The counter table of a [`TableDef`].
    pub fn of<T: TableDef<Key = K, Value = Counter>>(ks: &'a Keyspace) -> Self {
        Self::new(ks, T::PREFIX).scope(T::SCOPE)
    }

    /// Creates counters in `scope`.
    #[must_use]
    pub fn scope(mut self, scope: Scope) -> Self {
        self.scope = scope;
        self
    }

    /// The table's key prefix.
    pub fn prefix(&self) -> &'a [u8] {
        self.prefix
    }

    /// The stored key of `key`: the prefix, then `key` encoded by `K`.
    pub fn key(&self, key: &K::Key) -> KeyBuf {
        table_key::<K>(self.prefix, key)
    }

    /// The counter of `key`; `None` if missing.
    ///
    /// # Errors
    ///
    /// [`Error::Store`] if the value is not an integer.
    pub fn get(&self, key: &K::Key) -> Result<Option<i64>, Error> {
        Ok(self.ks.get_int(self.key(key))?)
    }

    /// Every counter, at one point in time.
    pub fn scan(&self) -> Vec<CounterRow<K>> {
        counter_rows::<K>(self.prefix, self.ks.scan_prefix(self.prefix))
    }

    /// Writes through `writer` (see [`crate::TypedKeyspace::with`]).
    pub fn with<'w>(&self, writer: Writer<'w>) -> CounterWriter<'w, K>
    where
        'a: 'w,
    {
        CounterWriter {
            w: writer,
            prefix: self.prefix,
            scope: self.scope,
            _key: PhantomData,
        }
    }
}

/// Writes to a counter table through a [`Writer`], each with its effects to replicate.
pub struct CounterWriter<'w, K> {
    w: Writer<'w>,
    prefix: &'w [u8],
    scope: Scope,
    _key: PhantomData<fn() -> K>,
}

impl<K: KeyCodec> CounterWriter<'_, K> {
    fn key(&self, key: &K::Key) -> KeyBuf {
        table_key::<K>(self.prefix, key)
    }

    /// `INCRBY`: the new value. A new counter is created in the table's scope.
    ///
    /// # Errors
    ///
    /// [`Error::Store`] if the value is not an integer, the result would overflow, or the key
    /// exists in another scope.
    pub fn incr_by(&self, key: &K::Key, delta: i64) -> Result<Out<i64>, Error> {
        Ok(self.w.incr_by_scoped(self.key(key), delta, self.scope)?)
    }

    /// `DEL`: the number of keys removed (0 or 1).
    pub fn del(&self, key: &K::Key) -> Out<i64> {
        self.w.del([self.key(key)])
    }

    /// Deletes every counter of the table.
    pub fn clear(&self) -> Out<i64> {
        self.w.del_prefix(self.prefix)
    }
}

#[cfg(feature = "node")]
pub(crate) use node_table::debug_check_registered;
#[cfg(feature = "node")]
pub use node_table::{NodeCounters, NodeTable, register};

#[cfg(feature = "node")]
mod node_table {
    use super::{
        Checked, Codec, CounterRow, Error, GetEx, Input, KeyBuf, KeyCodec, PhantomData, Row,
        SetOpts, TableDef, Typed, TypedSetReply, counter_rows, rows, table_key,
    };
    use crate::TypedNode;
    use vkv::{Node, ReadConsistency};

    /// Declares the scope of a table's keys on `node` (a namespace for its prefix): call it once
    /// per table at startup, before the table is used. Value and counter tables alike.
    pub fn register<T: TableDef>(node: &Node) {
        node.namespace(bytes::Bytes::from_static(T::PREFIX), T::SCOPE);
    }

    /// Checks in debug builds that the node knows the table's scope.
    pub(crate) fn debug_check_registered<T: TableDef>(node: &Node) {
        debug_assert_eq!(
            node.scope_of(T::PREFIX),
            T::SCOPE,
            "vkv_typed::register::<{}>() first",
            std::any::type_name::<T>()
        );
    }

    /// A typed table on a [`Node`]: writes are replicated, reads use the node's consistency.
    pub struct NodeTable<'a, K, C> {
        node: &'a Node,
        t: TypedNode<'a, C>,
        prefix: &'a [u8],
        _key: PhantomData<fn() -> K>,
    }

    impl<'a, K: KeyCodec, C: Codec> NodeTable<'a, K, C> {
        /// The table under `prefix` on `node`, in the scope the node has for the prefix
        /// ([`register`]).
        pub fn new(node: &'a Node, prefix: &'a [u8]) -> Self {
            NodeTable {
                node,
                t: TypedNode::new(node),
                prefix,
                _key: PhantomData,
            }
        }

        /// The table's key prefix.
        pub fn prefix(&self) -> &'a [u8] {
            self.prefix
        }

        /// The stored key of `key`: the prefix, then `key` encoded by `K`.
        pub fn key(&self, key: &K::Key) -> KeyBuf {
            table_key::<K>(self.prefix, key)
        }

        /// The value of `key` with the node's default read consistency, checked by `C`.
        ///
        /// # Errors
        ///
        /// [`Error::Node`] if the read fails (see [`vkv::Error`]); [`Error::Decode`] if `C` does
        /// not accept the stored bytes (e.g. a counter, or a value another codec wrote).
        pub async fn get(&self, key: &K::Key) -> Result<Option<Typed<C>>, Error> {
            self.t.get(self.key(key)).await
        }

        /// The value of `key` with `consistency`, checked by `C`.
        ///
        /// # Errors
        ///
        /// [`Error::Node`] if the read fails (see [`vkv::Error`]); [`Error::Decode`] if `C` does
        /// not accept the stored bytes (e.g. a counter, or a value another codec wrote).
        pub async fn get_with(
            &self,
            key: &K::Key,
            consistency: ReadConsistency,
        ) -> Result<Option<Typed<C>>, Error> {
            self.t.get_with(self.key(key), consistency).await
        }

        /// The value of `key` in this node's copy, checked by `C`: synchronous, the cheapest
        /// read.
        ///
        /// # Errors
        ///
        /// [`Error::Decode`] if `C` does not accept the stored bytes (e.g. a counter, or a value
        /// another codec wrote).
        pub fn get_local(&self, key: &K::Key) -> Result<Option<Typed<C>>, Error> {
            self.t.get_local(self.key(key))
        }

        /// `SET`: writes `input` encoded by `C` through the node (replicated like an untyped
        /// `SET`). With `GET`, the old value is checked by `C`.
        ///
        /// # Errors
        ///
        /// [`Error::Decode`] if `input` cannot be encoded; [`Error::Node`] if the write fails (see
        /// [`vkv::Error`]). With `GET`, an old value `C` does not accept is a [`crate::Mismatch`],
        /// not an error.
        pub async fn set<'i>(
            &self,
            key: &K::Key,
            input: impl Input<'i, C>,
            opts: SetOpts,
        ) -> Result<TypedSetReply<C>, Error> {
            self.t.set(self.key(key), input, opts).await
        }

        /// `GETSET`: writes `input` without a TTL and returns the old value.
        ///
        /// # Errors
        ///
        /// [`Error::Decode`] if `input` cannot be encoded; [`Error::Node`] if the write fails (see
        /// [`vkv::Error`]).
        ///
        /// An old value `C` does not accept is a [`crate::Mismatch`], not an error.
        pub async fn get_set<'i>(
            &self,
            key: &K::Key,
            input: impl Input<'i, C>,
        ) -> Result<Option<Checked<C>>, Error> {
            self.t.get_set(self.key(key), input).await
        }

        /// `GETDEL`: deletes `key` and returns its value. The key is gone even if the check fails.
        ///
        /// # Errors
        ///
        /// [`Error::Node`] if the write fails (see [`vkv::Error`]).
        pub async fn get_del(&self, key: &K::Key) -> Result<Option<Checked<C>>, Error> {
            self.t.get_del(self.key(key)).await
        }

        /// `GETEX`: returns the value of `key` and changes its expiry as `opt` says.
        ///
        /// # Errors
        ///
        /// [`Error::Node`] if the write fails (see [`vkv::Error`]), e.g. for an invalid expiry.
        pub async fn get_ex(&self, key: &K::Key, opt: GetEx) -> Result<Option<Checked<C>>, Error> {
            self.t.get_ex(self.key(key), opt).await
        }

        /// `DEL`: the number of keys removed (0 or 1).
        ///
        /// # Errors
        ///
        /// [`Error::Node`] if the write fails (see [`vkv::Error`]).
        pub async fn del(&self, key: &K::Key) -> Result<i64, Error> {
            Ok(self.node.del(&[self.key(key)]).await?)
        }

        /// Deletes every row of the table (replicated like `del_prefix`).
        ///
        /// # Errors
        ///
        /// [`Error::Node`] if the write fails (see [`vkv::Error`]).
        pub async fn clear(&self) -> Result<i64, Error> {
            Ok(self.node.del_prefix(self.prefix).await?)
        }

        /// Every row, read with `consistency` (see [`Table::scan`](super::Table::scan)).
        ///
        /// # Errors
        ///
        /// [`Error::Node`] if the read fails (see [`vkv::Error`]); a row that does not decode is an
        /// `Err` in its place.
        pub async fn scan(&self, consistency: ReadConsistency) -> Result<Vec<Row<K, C>>, Error> {
            let entries = self
                .node
                .reads(consistency)
                .scan_prefix(self.prefix)
                .await?;
            Ok(rows::<K, C>(self.prefix, entries))
        }
    }

    /// A counter table on a [`Node`]: replicated `INCRBY`, reads with the node's consistency.
    /// The scope comes from the node's namespaces ([`register`]).
    pub struct NodeCounters<'a, K> {
        node: &'a Node,
        prefix: &'a [u8],
        _key: PhantomData<fn() -> K>,
    }

    impl<'a, K: KeyCodec> NodeCounters<'a, K> {
        /// The counter table under `prefix` on `node`, in the scope the node has for the prefix
        /// ([`register`]).
        pub fn new(node: &'a Node, prefix: &'a [u8]) -> Self {
            NodeCounters {
                node,
                prefix,
                _key: PhantomData,
            }
        }

        /// The table's key prefix.
        pub fn prefix(&self) -> &'a [u8] {
            self.prefix
        }

        /// The stored key of `key`: the prefix, then `key` encoded by `K`.
        pub fn key(&self, key: &K::Key) -> KeyBuf {
            table_key::<K>(self.prefix, key)
        }

        /// The counter of `key` with the node's default read consistency.
        ///
        /// # Errors
        ///
        /// [`Error::Node`] if the read fails or the value is not an integer.
        pub async fn get(&self, key: &K::Key) -> Result<Option<i64>, Error> {
            Ok(self.node.get_int(self.key(key)).await?)
        }

        /// The counter of `key` with `consistency`.
        ///
        /// # Errors
        ///
        /// [`Error::Node`] if the read fails or the value is not an integer.
        pub async fn get_with(
            &self,
            key: &K::Key,
            consistency: ReadConsistency,
        ) -> Result<Option<i64>, Error> {
            Ok(self.node.reads(consistency).get_int(self.key(key)).await?)
        }

        /// `INCRBY`: the new value.
        ///
        /// # Errors
        ///
        /// [`Error::Node`] if the write fails (see [`vkv::Error`]), e.g. for a value that is not an
        /// integer or an overflow.
        pub async fn incr_by(&self, key: &K::Key, delta: i64) -> Result<i64, Error> {
            Ok(self.node.incr_by(self.key(key), delta).await?)
        }

        /// `DEL`: the number of keys removed (0 or 1).
        ///
        /// # Errors
        ///
        /// [`Error::Node`] if the write fails (see [`vkv::Error`]).
        pub async fn del(&self, key: &K::Key) -> Result<i64, Error> {
            Ok(self.node.del(&[self.key(key)]).await?)
        }

        /// Deletes every counter of the table.
        ///
        /// # Errors
        ///
        /// [`Error::Node`] if the write fails (see [`vkv::Error`]).
        pub async fn clear(&self) -> Result<i64, Error> {
            Ok(self.node.del_prefix(self.prefix).await?)
        }

        /// Every counter, read with `consistency`.
        ///
        /// # Errors
        ///
        /// [`Error::Node`] if the read fails (see [`vkv::Error`]); a row that does not decode is an
        /// `Err` in its place.
        pub async fn scan(
            &self,
            consistency: ReadConsistency,
        ) -> Result<Vec<CounterRow<K>>, Error> {
            let entries = self
                .node
                .reads(consistency)
                .scan_prefix(self.prefix)
                .await?;
            Ok(counter_rows::<K>(self.prefix, entries))
        }
    }
}
