//! The data API of a [`Node`]: scope routing, consistency, events.

use crate::node::Node;
use bytes::Bytes;
use std::time::Duration;
use vkv_core::ReadConsistency;
use vkv_core::block::Source;
use vkv_core::strings::Lcs;
use vkv_core::{
    DelPrefixRun, ExpireCond, ExpireTime, GetEx, IncrEx, IncrExReply, Keyspace, Op, OpResult, Out,
    STEP, Scope, SetOpts, SetReply, Writer,
};
use vkv_core::{Key, Val};
use vkv_mm::Driver;

/// Errors of the node API.
///
/// - Writes: with Raft, [`Error::NoQuorum`] or [`Error::Timeout`]; [`Error::Value`] with the
///   reply of a command that refuses, e.g. a value that is not an integer, `max_memory` reached
///   with the `NoEviction` policy, or a write that would create a key that exists in the other
///   scope (a key lives node-local or in the cluster, not in both).
/// - Reads: with [`ReadConsistency::Linearizable`] and Raft, a cluster key waits for a read
///   barrier, which fails with [`Error::NoQuorum`] or [`Error::Timeout`]; node-local keys and
///   [`ReadConsistency::Local`] reads do not. [`Error::Value`] for a value a read cannot
///   interpret (e.g. [`Node::get_int`] on a string that is not an integer).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Error {
    /// No Raft leader or quorum within the timeout: nothing was applied (strict inside the
    /// cluster).
    NoQuorum,
    /// Sent to the leader without an answer in time: the outcome is unknown.
    Timeout,
    /// Not possible in this mode (e.g. `wait_remote` without multi-master).
    Unsupported(&'static str),
    /// A Valkey error reply, e.g. `ERR value is not an integer or out of range`.
    Value(String),
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Error::NoQuorum => f.write_str("no quorum"),
            Error::Timeout => f.write_str("timed out, outcome unknown"),
            Error::Unsupported(what) => write!(f, "unsupported: {what}"),
            Error::Value(e) => f.write_str(e),
        }
    }
}

impl std::error::Error for Error {}

#[cfg(feature = "raft")]
impl From<vkv_raft::Error> for Error {
    fn from(e: vkv_raft::Error) -> Self {
        match e {
            vkv_raft::Error::NoQuorum => Error::NoQuorum,
            vkv_raft::Error::Timeout => Error::Timeout,
            vkv_raft::Error::Fatal(e) => Error::Value(format!("ERR {e}")),
        }
    }
}

/// The result of the node API.
pub type Result<T, E = Error> = std::result::Result<T, E>;

/// An event from [`Node::subscribe`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Event {
    /// Ascending; with Raft the log index, the same on every member.
    pub index: u64,
    /// The scope it was published with.
    pub scope: Scope,
    /// What was published.
    pub payload: Bytes,
}

/// This node and the current leader, for display.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LeaderInfo {
    /// This node's name: its Raft member name with Raft, else its node id.
    pub this_node: String,
    /// The leader's name, `None` while there is none.
    pub leader: Option<String>,
}

fn value(r: OpResult) -> Result<OpResult> {
    match r {
        OpResult::Err(e) => Err(Error::Value(e)),
        r => Ok(r),
    }
}

fn int(r: OpResult) -> Result<i64> {
    match value(r)? {
        OpResult::Int(i) => Ok(i),
        other => Err(Error::Value(format!("ERR unexpected result {other:?}"))),
    }
}

impl Node {
    /// Declares the scope of every key starting with `prefix` (longest prefix wins). A scope
    /// given explicitly on a write (other than the default `Global`) takes precedence.
    pub fn namespace(&self, prefix: impl Into<Bytes>, scope: Scope) {
        let prefix = prefix.into();
        let mut ns = self.namespaces.write();
        ns.retain(|(p, _)| *p != prefix);
        ns.push((prefix, scope));
        ns.sort_by_key(|(p, _)| std::cmp::Reverse(p.len()));
    }

    /// The declared scope of `key`, `Global` if none.
    pub fn scope_of(&self, key: impl AsRef<[u8]>) -> Scope {
        let key = key.as_ref();
        self.namespaces
            .read()
            .iter()
            .find(|(p, _)| key.starts_with(p))
            .map_or(Scope::Global, |(_, s)| *s)
    }

    fn op_scope(&self, op: &Op) -> Scope {
        let explicit = match op {
            Op::Set { opts, .. } => opts.scope,
            Op::IncrBy { scope, .. }
            | Op::Append { scope, .. }
            | Op::SetRange { scope, .. }
            | Op::IncrByFloat { scope, .. }
            | Op::IncrEx { scope, .. } => *scope,
            _ => Scope::Global,
        };
        self.scope_for(explicit, op.keys().next().unwrap_or_default())
    }

    /// Whether `key` exists in the node-local keyspace. A keyspace never written to is
    /// empty: then this is one atomic load, not a lookup.
    fn in_node_ks(&self, key: &[u8]) -> bool {
        self.node_ks.changes() > 0 && self.node_ks.exists(&[key]) > 0
    }

    /// The scope of a write of `key`: the explicit one, else node-local if the key exists
    /// node-local (a write of an existing key goes where it is), else the key's namespace.
    fn scope_for(&self, explicit: Scope, key: &[u8]) -> Scope {
        if explicit != Scope::Global {
            explicit
        } else if self.in_node_ks(key) {
            Scope::Node
        } else {
            self.scope_of(key)
        }
    }

    /// Where a write in `scope` goes. A key lives in one keyspace only: a write that creates
    /// keys fails if one exists in the other.
    fn target<'k>(
        &self,
        scope: Scope,
        creates: bool,
        mut keys: impl Iterator<Item = &'k [u8]>,
    ) -> Result<Target<'_>> {
        let other = if scope == Scope::Node {
            &self.ks
        } else {
            &self.node_ks
        };
        if creates && keys.any(|k| other.exists(&[k]) > 0) {
            return Err(Error::Value(vkv_core::Error::ScopeMismatch.to_string()));
        }
        if scope == Scope::Node {
            return Ok(Target::Local(&self.node_ks, None));
        }
        #[cfg(feature = "raft")]
        if self.has_raft.load(std::sync::atomic::Ordering::Acquire)
            && let Some(raft) = self.raft()
        {
            return Ok(Target::Raft(raft));
        }
        Ok(Target::Local(&self.ks, self.mm()))
    }

    /// A write of one key: on the local keyspace with the key borrowed (`local`), or through
    /// Raft as the [`Op`] `op` builds. Both get the write's scope and `arg`, which goes to the
    /// one that runs (e.g. an owned value).
    #[expect(
        clippy::too_many_arguments,
        reason = "one closure per path, see the doc"
    )]
    async fn write_one<A, T>(
        &self,
        key: &[u8],
        explicit: Scope,
        kind: Kind,
        arg: A,
        local: impl FnOnce(&Writer<'_>, Scope, A) -> vkv_core::Result<Out<T>>,
        op: impl FnOnce(Scope, A) -> Op,
        from: impl FnOnce(OpResult) -> Result<T>,
    ) -> Result<T> {
        let scope = self.scope_for(explicit, key);
        match self.target(scope, kind == Kind::Create, std::iter::once(key))? {
            #[cfg(feature = "raft")]
            Target::Raft(raft) => {
                let op = op(scope, arg);
                drop(local);
                let mut r = raft.write(vec![op]).await?;
                from(r.pop().unwrap_or(OpResult::Err("ERR empty result".into())))
            }
            Target::Local(ks, mm) => {
                drop((op, from));
                let out =
                    local(&ks.local(), scope, arg).map_err(|e| Error::Value(e.to_string()))?;
                submit(mm, out.effects);
                Ok(out.reply)
            }
        }
    }

    /// Executes one operation where its scope says: node-local, or through Raft / with
    /// multi-master replication. Use this (or the typed methods), not [`Node::keyspace`]
    /// directly, or writes stay local.
    ///
    /// Replies the operation itself refuses (e.g. `ERR value is not an integer`) come as
    /// `Ok(OpResult::Err(..))`.
    ///
    /// # Errors
    ///
    /// What keeps it from running: with Raft [`Error::NoQuorum`] or [`Error::Timeout`];
    /// [`Error::Value`] for a write that would create a key that exists in the other scope, or for
    /// `MSET` keys in different scopes.
    pub async fn execute(&self, op: Op) -> Result<OpResult> {
        match op {
            Op::Del { keys } => {
                let (node, main): (Vec<Key>, Vec<Key>) = keys
                    .into_iter()
                    .partition(|k| self.scope_of(k) == Scope::Node || self.in_node_ks(k));
                let mut n = 0;
                if !node.is_empty() {
                    n += int(self.run(Scope::Node, Op::Del { keys: node }).await?)?;
                }
                if !main.is_empty() {
                    n += int(self.run(Scope::Global, Op::Del { keys: main }).await?)?;
                }
                Ok(OpResult::Int(n))
            }
            Op::DelPrefix { prefix } => {
                // a prefix may cover node-local namespaces and replicated keys
                let covers_node = self.scope_of(&prefix) == Scope::Node
                    || self
                        .namespaces
                        .read()
                        .iter()
                        .any(|(p, s)| *s == Scope::Node && p.starts_with(&prefix))
                    || self.node_ks.has_prefix(&prefix);
                let mut n = 0;
                if covers_node {
                    n += int(self
                        .run(
                            Scope::Node,
                            Op::DelPrefix {
                                prefix: prefix.clone(),
                            },
                        )
                        .await?)?;
                }
                if self.scope_of(&prefix) != Scope::Node {
                    n += int(self.run(Scope::Global, Op::DelPrefix { prefix }).await?)?;
                }
                Ok(OpResult::Int(n))
            }
            Op::MSet { pairs, opts } => {
                if pairs.is_empty() {
                    return Ok(OpResult::Int(1));
                }
                // one write, so one keyspace and one replication path: all keys must share a
                // scope
                let scope_of = |k: &[u8]| self.scope_for(opts.scope, k);
                let scope = scope_of(&pairs[0].0);
                if pairs.iter().any(|(k, _)| scope_of(k) != scope) {
                    return Err(Error::Value(
                        "ERR the keys of MSET are in different scopes".into(),
                    ));
                }
                self.run(scope, Op::MSet { pairs, opts }.with_scope(scope))
                    .await
            }
            op => {
                let scope = self.op_scope(&op);
                self.run(scope, op.with_scope(scope)).await
            }
        }
    }

    async fn run(&self, scope: Scope, op: Op) -> Result<OpResult> {
        match self.target(scope, kind(&op) == Kind::Create, op.keys())? {
            #[cfg(feature = "raft")]
            Target::Raft(raft) => {
                let mut r = raft.write(vec![op]).await?;
                Ok(r.pop().unwrap_or(OpResult::Err("ERR empty result".into())))
            }
            Target::Local(ks, mm) => {
                if let Op::DelPrefix { prefix } = op {
                    return Ok(OpResult::Int(
                        del_prefix_local(ks, &prefix, mm.as_deref()).await,
                    ));
                }
                let (r, effects) = ks.local().execute(op);
                submit(mm, effects);
                Ok(r)
            }
        }
    }

    /// `SET`. Key and value go into one block: the key copied, the value copied or, if owned
    /// (`Vec`, `String`, `Bytes`) and at least [`vkv_core::block::EXTERNAL_MIN`], kept.
    ///
    /// # Errors
    ///
    /// Those of a write, see [`Error`]; [`Error::Value`] for options `SET` refuses, e.g. an expiry
    /// that is not positive.
    pub async fn set<'v>(
        &self,
        key: impl AsRef<[u8]>,
        value: impl Into<Source<'v>>,
        opts: SetOpts,
    ) -> Result<SetReply> {
        let op = Op::set(key, value, opts);
        match value_of(self.execute(op).await?)? {
            OpResult::Set(r) => Ok(r),
            other => Err(Error::Value(format!("ERR unexpected result {other:?}"))),
        }
    }

    /// `SETNX`: writes only if the key is missing; `true` if it did.
    ///
    /// # Errors
    ///
    /// Those of a write, see [`Error`].
    pub async fn set_nx<'v>(
        &self,
        key: impl AsRef<[u8]>,
        value: impl Into<Source<'v>>,
    ) -> Result<bool> {
        Ok(self.set(key, value, SetOpts::new().nx()).await?.applied)
    }

    /// `SETEX`: writes with a TTL in seconds (it must be positive).
    ///
    /// # Errors
    ///
    /// Those of a write, see [`Error`]; [`Error::Value`] if `secs` is not positive.
    pub async fn set_ex<'v>(
        &self,
        key: impl AsRef<[u8]>,
        value: impl Into<Source<'v>>,
        secs: i64,
    ) -> Result<()> {
        self.set(key, value, SetOpts::new().ex(secs)).await?;
        Ok(())
    }

    /// `PSETEX`: writes with a TTL in milliseconds (it must be positive).
    ///
    /// # Errors
    ///
    /// Those of a write, see [`Error`]; [`Error::Value`] if `ms` is not positive.
    pub async fn pset_ex<'v>(
        &self,
        key: impl AsRef<[u8]>,
        value: impl Into<Source<'v>>,
        ms: i64,
    ) -> Result<()> {
        self.set(key, value, SetOpts::new().px(ms)).await?;
        Ok(())
    }

    /// `GETSET`: writes the value without a TTL and returns the previous one.
    ///
    /// # Errors
    ///
    /// Those of a write, see [`Error`].
    pub async fn get_set<'v>(
        &self,
        key: impl AsRef<[u8]>,
        value: impl Into<Source<'v>>,
    ) -> Result<Option<Val>> {
        Ok(self.set(key, value, SetOpts::new().get()).await?.old)
    }

    /// Reads with the node's default consistency (linearizable with Raft).
    ///
    /// # Errors
    ///
    /// With the node's default consistency linearizable and Raft, those of the read barrier, see
    /// [`Error`].
    pub async fn get(&self, key: impl AsRef<[u8]>) -> Result<Option<Val>> {
        let key = key.as_ref();
        self.get_with(key, self.read_consistency).await
    }

    /// Reads this node's copy (`ReadConsistency::Local`) without awaiting: node-scoped keys
    /// first, then the replicated keyspace.
    pub fn get_local(&self, key: impl AsRef<[u8]>) -> Option<Val> {
        let key = key.as_ref();
        self.node_ks.get(key).or_else(|| self.ks.get(key))
    }

    /// Reads with `consistency`: a node-local key from this node (no quorum), a cluster key as
    /// `consistency` says.
    ///
    /// # Errors
    ///
    /// With [`ReadConsistency::Linearizable`] and Raft, those of the read barrier, see [`Error`].
    pub async fn get_with(
        &self,
        key: impl AsRef<[u8]>,
        consistency: ReadConsistency,
    ) -> Result<Option<Val>> {
        let key = key.as_ref();
        // Raft applies into this keyspace: a local read needs no Raft node (and no lock and
        // shared reference count, which contend when many tasks read at once)
        if consistency == ReadConsistency::Local
            || !self.has_raft.load(std::sync::atomic::Ordering::Acquire)
        {
            return Ok(self.get_local(key));
        }
        if let Some(v) = self.node_ks.get(key) {
            return Ok(Some(v));
        }
        #[cfg(feature = "raft")]
        if let Some(raft) = self.raft() {
            return Ok(raft.get(key, consistency).await?);
        }
        Ok(self.ks.get(key))
    }

    /// Waits until this node has applied every write that completed in the cluster before the
    /// call (a no-op without Raft).
    ///
    /// # Errors
    ///
    /// [`Error::NoQuorum`] or [`Error::Timeout`] if the leader cannot confirm its leadership in
    /// time.
    pub async fn read_barrier(&self) -> Result<()> {
        #[cfg(feature = "raft")]
        if let Some(raft) = self.raft() {
            raft.read_barrier().await?;
        }
        Ok(())
    }

    /// The reads with an explicit consistency; the methods of the same name on [`Node`] use
    /// the node's default.
    pub fn reads(&self, consistency: ReadConsistency) -> Reads<'_> {
        Reads {
            node: self,
            consistency,
        }
    }

    /// `MGET`: the values, `None` for missing keys.
    ///
    /// # Errors
    ///
    /// With the node's default consistency linearizable and Raft, those of the read barrier, see
    /// [`Error`].
    pub async fn mget<K: AsRef<[u8]>>(&self, keys: &[K]) -> Result<Vec<Option<Val>>> {
        self.reads(self.read_consistency).mget(keys).await
    }

    /// `EXISTS`: how many of the keys exist (a key given twice counts twice).
    ///
    /// # Errors
    ///
    /// With the node's default consistency linearizable and Raft, those of the read barrier, see
    /// [`Error`].
    pub async fn exists<K: AsRef<[u8]>>(&self, keys: &[K]) -> Result<i64> {
        self.reads(self.read_consistency).exists(keys).await
    }

    /// `TTL`: seconds left, `-1` without expiry, `-2` if missing.
    ///
    /// # Errors
    ///
    /// With the node's default consistency linearizable and Raft, those of the read barrier, see
    /// [`Error`].
    pub async fn ttl(&self, key: impl AsRef<[u8]>) -> Result<i64> {
        let key = key.as_ref();
        self.reads(self.read_consistency).ttl(key).await
    }

    /// `PTTL`: milliseconds left, `-1` without expiry, `-2` if missing.
    ///
    /// # Errors
    ///
    /// With the node's default consistency linearizable and Raft, those of the read barrier, see
    /// [`Error`].
    pub async fn pttl(&self, key: impl AsRef<[u8]>) -> Result<i64> {
        let key = key.as_ref();
        self.reads(self.read_consistency).pttl(key).await
    }

    /// `EXPIRETIME`: the expiry as Unix seconds, `-1` without expiry, `-2` if missing.
    ///
    /// # Errors
    ///
    /// With the node's default consistency linearizable and Raft, those of the read barrier, see
    /// [`Error`].
    pub async fn expire_time(&self, key: impl AsRef<[u8]>) -> Result<i64> {
        let key = key.as_ref();
        self.reads(self.read_consistency).expire_time(key).await
    }

    /// `PEXPIRETIME`: the expiry as Unix ms, `-1` without expiry, `-2` if missing.
    ///
    /// # Errors
    ///
    /// With the node's default consistency linearizable and Raft, those of the read barrier, see
    /// [`Error`].
    pub async fn pexpire_time(&self, key: impl AsRef<[u8]>) -> Result<i64> {
        let key = key.as_ref();
        self.reads(self.read_consistency).pexpire_time(key).await
    }

    /// The value as an integer: a counter's value (without formatting it as a string), or a
    /// string value that is an integer. `None` if missing; an error for another value.
    ///
    /// # Errors
    ///
    /// With the node's default consistency linearizable and Raft, those of the read barrier, see
    /// [`Error`]; [`Error::Value`] if the value is not an integer.
    pub async fn get_int(&self, key: impl AsRef<[u8]>) -> Result<Option<i64>> {
        self.reads(self.read_consistency).get_int(key).await
    }

    /// `STRLEN`: the length of the value, `0` if missing.
    ///
    /// # Errors
    ///
    /// With the node's default consistency linearizable and Raft, those of the read barrier, see
    /// [`Error`].
    pub async fn strlen(&self, key: impl AsRef<[u8]>) -> Result<i64> {
        let key = key.as_ref();
        self.reads(self.read_consistency).strlen(key).await
    }

    /// `GETRANGE`: see [`vkv_core::strings::get_range`]; empty if missing.
    ///
    /// # Errors
    ///
    /// With the node's default consistency linearizable and Raft, those of the read barrier, see
    /// [`Error`].
    pub async fn get_range(&self, key: impl AsRef<[u8]>, start: i64, end: i64) -> Result<Bytes> {
        let key = key.as_ref();
        self.reads(self.read_consistency)
            .get_range(key, start, end)
            .await
    }

    /// `LCS`: see [`vkv_core::strings::lcs`]; missing keys are empty.
    ///
    /// # Errors
    ///
    /// With the node's default consistency linearizable and Raft, those of the read barrier, see
    /// [`Error`]; [`Error::Value`] if the strings are too long for the comparison
    /// (`Config::max_string_len`).
    pub async fn lcs(&self, key1: impl AsRef<[u8]>, key2: impl AsRef<[u8]>) -> Result<Lcs> {
        let key1 = key1.as_ref();
        let key2 = key2.as_ref();
        self.reads(self.read_consistency).lcs(key1, key2).await
    }

    /// `TOUCH`: how many of the keys exist; marks them used for eviction on this node.
    ///
    /// # Errors
    ///
    /// With the node's default consistency linearizable and Raft, those of the read barrier, see
    /// [`Error`].
    pub async fn touch<K: AsRef<[u8]>>(&self, keys: &[K]) -> Result<i64> {
        self.reads(self.read_consistency).touch(keys).await
    }

    /// `SCAN`: a page of about `count` keys matching the glob `pattern`, and the cursor of the
    /// next page (`0` when done). Start with cursor `0`. Walks the cluster keys, then the
    /// node-local ones. With the default consistency linearizable (and Raft), the first page
    /// waits for a read barrier; see [`Reads::scan`].
    ///
    /// # Errors
    ///
    /// With the node's default consistency linearizable and Raft, those of the read barrier, see
    /// [`Error`]; [`Error::Value`] for a cursor this node did not return.
    pub async fn scan(
        &self,
        cursor: u64,
        pattern: Option<&[u8]>,
        count: usize,
    ) -> Result<(u64, Vec<Key>)> {
        self.reads(self.read_consistency)
            .scan(cursor, pattern, count)
            .await
    }

    /// `DBSIZE`: the keys of this node (cluster and node-local keys).
    ///
    /// # Errors
    ///
    /// With the node's default consistency linearizable and Raft, those of the read barrier, see
    /// [`Error`].
    pub async fn dbsize(&self) -> Result<usize> {
        self.reads(self.read_consistency).dbsize().await
    }

    /// `DEL`: node-local keys (by namespace, or existing in the node-local keyspace) are
    /// deleted here, the others in the cluster.
    ///
    /// # Errors
    ///
    /// With Raft, [`Error::NoQuorum`] or [`Error::Timeout`] for the cluster keys; the node-local
    /// keys are not deleted then.
    pub async fn del<K: AsRef<[u8]>>(&self, keys: &[K]) -> Result<i64> {
        let is_node = |k: &[u8]| self.scope_of(k) == Scope::Node || self.in_node_ks(k);
        let keys = || keys.iter().map(AsRef::as_ref);
        // The cluster keys first: `is_node` looks at the node-local keyspace, so it must not
        // have changed yet (a deleted node-local key would count as a cluster key).
        let mut n = 0;
        if !keys().all(is_node) {
            match self.target(Scope::Global, false, std::iter::empty())? {
                #[cfg(feature = "raft")]
                Target::Raft(raft) => {
                    let keys = keys().filter(|k| !is_node(k)).map(Key::new).collect();
                    let mut r = raft.write(vec![Op::Del { keys }]).await?;
                    n += int(r.pop().unwrap_or(OpResult::Err("ERR empty result".into())))?;
                }
                Target::Local(ks, mm) => {
                    let out = ks.local().del(keys().filter(|k| !is_node(k)));
                    submit(mm, out.effects);
                    n += out.reply;
                }
            }
        }
        if keys().any(is_node) {
            n += self
                .node_ks
                .local()
                .del(keys().filter(|k| is_node(k)))
                .reply;
        }
        Ok(n)
    }

    /// `GETDEL`: with Raft, atomic in the cluster (a one-time token is returned once).
    ///
    /// # Errors
    ///
    /// Those of a write, see [`Error`].
    pub async fn get_del(&self, key: impl AsRef<[u8]>) -> Result<Option<Val>> {
        let key = key.as_ref();
        self.write_one(
            key,
            Scope::Global,
            Kind::Other,
            (),
            |w, _, ()| Ok(w.get_del(key)),
            |_, ()| Op::GetDel { key: Key::new(key) },
            opt_value,
        )
        .await
    }

    /// `DELEX key IFEQ value`: deletes the key if it exists with this value; `1` if it did.
    ///
    /// # Errors
    ///
    /// Those of a write, see [`Error`].
    pub async fn del_if_eq(&self, key: impl AsRef<[u8]>, value: impl AsRef<[u8]>) -> Result<i64> {
        let (key, value) = (key.as_ref(), value.as_ref());
        self.write_one(
            key,
            Scope::Global,
            Kind::Other,
            (),
            |w, _, ()| Ok(w.del_if_eq(key, value)),
            |_, ()| {
                let (key, value) = pair(key, value);
                Op::DelIfEq { key, value }
            },
            int,
        )
        .await
    }

    /// `UNLINK`: the same as [`Node::del`] (memory is always freed lazily).
    ///
    /// # Errors
    ///
    /// Those of [`Node::del`].
    pub async fn unlink<K: AsRef<[u8]>>(&self, keys: &[K]) -> Result<i64> {
        self.del(keys).await
    }

    /// `DELEX key IFNE value`: deletes the key if it exists with a different value.
    ///
    /// # Errors
    ///
    /// Those of a write, see [`Error`].
    pub async fn del_if_ne(&self, key: impl AsRef<[u8]>, value: impl AsRef<[u8]>) -> Result<i64> {
        let (key, value) = (key.as_ref(), value.as_ref());
        self.write_one(
            key,
            Scope::Global,
            Kind::Other,
            (),
            |w, _, ()| Ok(w.del_if_ne(key, value)),
            |_, ()| {
                let (key, value) = pair(key, value);
                Op::DelIfNe { key, value }
            },
            int,
        )
        .await
    }

    /// `EXPIRE` and family: `true` if the TTL was set (or the key deleted, for a time not in
    /// the future), `false` if the key is missing or `cond` failed. Changes only the key's
    /// expiry: a concurrent `SET` elsewhere keeps its value.
    ///
    /// # Errors
    ///
    /// Those of a write, see [`Error`]; [`Error::Value`] for an invalid time, or conditions that
    /// exclude each other (`GT` and `LT`, `NX` and `XX`).
    pub async fn expire(
        &self,
        key: impl AsRef<[u8]>,
        time: ExpireTime,
        cond: ExpireCond,
    ) -> Result<bool> {
        let key = key.as_ref();
        let n = self
            .write_one(
                key,
                Scope::Global,
                Kind::Other,
                (),
                |w, _, ()| w.expire(key, time, cond),
                |_, ()| Op::Expire {
                    key: Key::new(key),
                    time,
                    cond,
                },
                int,
            )
            .await?;
        Ok(n == 1)
    }

    /// `PERSIST`: `true` if the key had a TTL and lost it.
    ///
    /// # Errors
    ///
    /// Those of a write, see [`Error`].
    pub async fn persist(&self, key: impl AsRef<[u8]>) -> Result<bool> {
        let key = key.as_ref();
        let n = self
            .write_one(
                key,
                Scope::Global,
                Kind::Other,
                (),
                |w, _, ()| Ok(w.persist(key)),
                |_, ()| Op::Persist { key: Key::new(key) },
                int,
            )
            .await?;
        Ok(n == 1)
    }

    /// `GETEX`: the value, with the TTL changed as `opt` says. Goes through the write path.
    ///
    /// # Errors
    ///
    /// Those of a write, see [`Error`]; [`Error::Value`] for an invalid expiry.
    pub async fn get_ex(&self, key: impl AsRef<[u8]>, opt: GetEx) -> Result<Option<Val>> {
        let key = key.as_ref();
        self.write_one(
            key,
            Scope::Global,
            Kind::Other,
            (),
            |w, _, ()| w.get_ex(key, opt),
            |_, ()| Op::GetEx {
                key: Key::new(key),
                opt,
            },
            opt_value,
        )
        .await
    }

    /// `MSET` / `MSETNX` / `MSETEX` in one write: `opts` gives `NX` / `XX`, the expiry and the
    /// scope (`GET`, `IFEQ`, `IFNE` are refused). `true` if the pairs were set. All keys must be
    /// in one scope.
    ///
    /// # Errors
    ///
    /// Those of a write, see [`Error`]; [`Error::Value`] for keys in different scopes, or options
    /// `MSET` refuses.
    pub async fn mset<'v, K: AsRef<[u8]>, V: Into<Source<'v>>>(
        &self,
        pairs: impl IntoIterator<Item = (K, V)>,
        opts: SetOpts,
    ) -> Result<bool> {
        Ok(int(self.execute(Op::mset(pairs, opts)).await?)? == 1)
    }

    /// `INCRBY` on a CRDT counter; the scope comes from the key's namespace.
    ///
    /// # Errors
    ///
    /// Those of a write, see [`Error`]; [`Error::Value`] if the value is not an integer (a counter
    /// or an integer string), or the result would overflow.
    pub async fn incr_by(&self, key: impl AsRef<[u8]>, delta: i64) -> Result<i64> {
        let key = key.as_ref();
        self.write_one(
            key,
            Scope::Global,
            Kind::Create,
            (),
            |w, scope, ()| w.incr_by_scoped(key, delta, scope),
            |scope, ()| Op::IncrBy {
                key: Key::new(key),
                delta,
                scope,
            },
            int,
        )
        .await
    }

    /// `INCR`: [`Node::incr_by`] 1.
    ///
    /// # Errors
    ///
    /// Those of a write, see [`Error`]; [`Error::Value`] if the value is not an integer (a counter
    /// or an integer string), or the result would overflow.
    pub async fn incr(&self, key: impl AsRef<[u8]>) -> Result<i64> {
        self.incr_by(key, 1).await
    }

    /// `DECR`: [`Node::incr_by`] -1.
    ///
    /// # Errors
    ///
    /// Those of a write, see [`Error`]; [`Error::Value`] if the value is not an integer (a counter
    /// or an integer string), or the result would overflow.
    pub async fn decr(&self, key: impl AsRef<[u8]>) -> Result<i64> {
        self.incr_by(key, -1).await
    }

    /// `DECRBY`: [`Node::incr_by`] `-delta`; `i64::MIN` cannot be negated.
    ///
    /// # Errors
    ///
    /// Those of a write, see [`Error`]; [`Error::Value`] if the value is not an integer (a counter
    /// or an integer string), or the result would overflow, or `delta` is `i64::MIN`.
    pub async fn decr_by(&self, key: impl AsRef<[u8]>, delta: i64) -> Result<i64> {
        let delta = delta
            .checked_neg()
            .ok_or_else(|| Error::Value(vkv_core::Error::DecrementOverflow.to_string()))?;
        self.incr_by(key, delta).await
    }

    /// `INCREX`: increments with bounds and changes the expiry; the value after it and the
    /// increment applied. See [`vkv_core::Writer::incr_ex`] for how it replicates: `BYINT` like
    /// [`Node::incr_by`], `BYFLOAT` like [`Node::incr_by_float`]; the bounds and conditions
    /// are checked against this cluster's state only.
    ///
    /// # Errors
    ///
    /// Those of a write, see [`Error`]; [`Error::Value`] if the value is not a number, for
    /// arguments `INCREX` refuses, or an overflow.
    pub async fn incr_ex(&self, key: impl AsRef<[u8]>, args: IncrEx) -> Result<IncrExReply> {
        let key = key.as_ref();
        self.write_one(
            key,
            Scope::Global,
            Kind::Create,
            args,
            |w, scope, args| w.incr_ex(key, args, scope),
            |scope, args| Op::IncrEx {
                key: Key::new(key),
                args,
                scope,
            },
            |r| match value(r)? {
                OpResult::IncrEx(r) => Ok(r),
                other => Err(Error::Value(format!("ERR unexpected result {other:?}"))),
            },
        )
        .await
    }

    /// `APPEND`: the new length. Replicates as a new version of the whole value: a concurrent
    /// write of the key on another master can win over it, as with `SET`.
    ///
    /// # Errors
    ///
    /// Those of a write, see [`Error`]; [`Error::Value`] if the value would grow beyond
    /// `Config::max_string_len`.
    pub async fn append<'v>(
        &self,
        key: impl AsRef<[u8]>,
        value: impl Into<Source<'v>>,
    ) -> Result<i64> {
        let key = key.as_ref();
        self.write_one(
            key,
            Scope::Global,
            Kind::Create,
            value.into(),
            |w, scope, value| w.append(key, value, scope),
            |scope, value| {
                let (key, value) = pair(key, value);
                Op::Append { key, value, scope }
            },
            int,
        )
        .await
    }

    /// `SETRANGE`: the new length. Replicates like [`Node::append`].
    ///
    /// # Errors
    ///
    /// Those of a write, see [`Error`]; [`Error::Value`] for a negative offset, or a value that
    /// would grow beyond `Config::max_string_len`.
    pub async fn set_range<'v>(
        &self,
        key: impl AsRef<[u8]>,
        offset: i64,
        value: impl Into<Source<'v>>,
    ) -> Result<i64> {
        let key = key.as_ref();
        self.write_one(
            key,
            Scope::Global,
            Kind::Create,
            value.into(),
            |w, scope, value| w.set_range(key, offset, value.as_slice(), scope),
            |scope, value| {
                let (key, value) = pair(key, value);
                Op::SetRange {
                    key,
                    offset,
                    value,
                    scope,
                }
            },
            int,
        )
        .await
    }

    /// `INCRBYFLOAT`: the new value, computed in `f64`. Replicates like [`Node::append`]:
    /// unlike [`Node::incr_by`], concurrent increments on other masters are not added up.
    ///
    /// # Errors
    ///
    /// Those of a write, see [`Error`]; [`Error::Value`] if the value or `incr` is not a float, or
    /// the result is not finite.
    pub async fn incr_by_float(
        &self,
        key: impl AsRef<[u8]>,
        incr: impl AsRef<[u8]>,
    ) -> Result<Val> {
        let (key, incr) = (key.as_ref(), incr.as_ref());
        self.write_one(
            key,
            Scope::Global,
            Kind::Create,
            (),
            |w, scope, ()| {
                w.incr_by_float(key, incr, scope).map(|o| Out {
                    reply: Val::from(o.reply),
                    effects: o.effects,
                })
            },
            |scope, ()| {
                let (key, incr) = pair(key, incr);
                Op::IncrByFloat { key, incr, scope }
            },
            |r| match value(r)? {
                OpResult::Value(Some(v)) => Ok(v),
                other => Err(Error::Value(format!("ERR unexpected result {other:?}"))),
            },
        )
        .await
    }

    /// Deletes every key starting with `prefix`, node-local and cluster keys; how many. Without
    /// Raft, a large prefix is deleted in steps with a yield between them (with multi-master,
    /// replicated step by step).
    ///
    /// # Errors
    ///
    /// With Raft, [`Error::NoQuorum`] or [`Error::Timeout`] for the cluster keys; node-local keys
    /// under the prefix are deleted first, and stay deleted.
    pub async fn del_prefix(&self, prefix: impl AsRef<[u8]>) -> Result<i64> {
        int(self
            .execute(Op::DelPrefix {
                prefix: Key::new(prefix),
            })
            .await?)
    }

    /// `KEYS`: every live key matching the glob `pattern`, cluster and node-local keys, with
    /// the node's default consistency; see [`Reads::keys`].
    ///
    /// # Errors
    ///
    /// With the node's default consistency linearizable and Raft, those of the read barrier, see
    /// [`Error`].
    pub async fn keys(&self, pattern: impl AsRef<[u8]>) -> Result<Vec<Key>> {
        let pattern = pattern.as_ref();
        self.reads(self.read_consistency).keys(pattern).await
    }

    /// Live `(key, value)` pairs with `prefix`, cluster and node-local keys, with the node's
    /// default consistency; see [`Reads::scan_prefix`].
    ///
    /// # Errors
    ///
    /// With the node's default consistency linearizable and Raft, those of the read barrier, see
    /// [`Error`].
    pub async fn scan_prefix(&self, prefix: impl AsRef<[u8]>) -> Result<Vec<(Key, Val)>> {
        let prefix = prefix.as_ref();
        self.reads(self.read_consistency).scan_prefix(prefix).await
    }

    /// Publishes an event: `Node` to this node's subscribers, `Cluster` to every member (through
    /// Raft, in log order), `Global` also to other clusters (with Raft: through the leader).
    ///
    /// # Errors
    ///
    /// With Raft, [`Error::NoQuorum`] or [`Error::Timeout`] for `Cluster` and `Global` events.
    pub async fn publish(&self, scope: Scope, payload: impl Into<Bytes>) -> Result<u64> {
        let payload = payload.into();
        // through Raft; global ones also leave through the leader's multi-master (hook)
        #[cfg(feature = "raft")]
        if let Some(raft) = self.raft() {
            match scope {
                Scope::Cluster => return Ok(raft.publish(payload).await?),
                Scope::Global => return Ok(raft.publish_scoped(payload, true).await?),
                Scope::Node => {}
            }
        }
        match (scope, self.mm()) {
            (Scope::Global, Some(mm)) => {
                mm.submit_event(payload.clone());
                Ok(self.publish_local(Scope::Global, payload))
            }
            _ => Ok(self.publish_local(scope, payload)),
        }
    }

    pub(crate) fn publish_local(&self, scope: Scope, payload: Bytes) -> u64 {
        let index = self
            .event_seq
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed)
            + 1;
        self.events_tx
            .send(Event {
                index,
                scope,
                payload,
            })
            .ok();
        index
    }

    /// Events from now on, of every scope.
    pub fn subscribe(&self) -> tokio::sync::broadcast::Receiver<Event> {
        self.events_tx.subscribe()
    }

    /// `true` if this node leads its cluster: the Raft leader, or always without Raft (each
    /// node is its own cluster then).
    pub fn is_leader(&self) -> bool {
        #[cfg(feature = "raft")]
        if let Some(r) = self.raft() {
            return r.is_leader();
        }
        true
    }

    /// This node and the leader by name (`None` while there is no leader); without Raft, this
    /// node leads.
    pub fn leader_info(&self) -> LeaderInfo {
        #[cfg(feature = "raft")]
        if let Some(r) = self.raft() {
            let name = |id| {
                r.metrics()
                    .membership_config
                    .membership()
                    .get_node(&id)
                    .map_or_else(|| id.to_string(), |m| m.name.clone())
            };
            return LeaderInfo {
                this_node: name(r.id()),
                leader: r.effective_leader().map(name),
            };
        }
        LeaderInfo {
            this_node: self.node_id().to_string(),
            leader: Some(self.node_id().to_string()),
        }
    }

    /// Waits until `n` other clusters acked every write made so far. It waits only:
    /// it does not make writes atomic across clusters.
    ///
    /// # Errors
    ///
    /// [`Error::Timeout`] if fewer than `n` clusters acked within `timeout`;
    /// [`Error::Unsupported`] without multi-master.
    pub async fn wait_remote(&self, n: usize, timeout: Duration) -> Result<()> {
        if n == 0 {
            return Ok(());
        }
        match self.mm() {
            Some(mm) if mm.wait_acked(n, timeout).await => Ok(()),
            Some(_) => Err(Error::Timeout),
            None => Err(Error::Unsupported("wait_remote needs multi-master")),
        }
    }
}

fn value_of(r: OpResult) -> Result<OpResult> {
    value(r)
}

/// RESP writes through the node (scopes, Raft, multi-master).
#[cfg(feature = "resp")]
pub(crate) struct NodeBackend(pub std::sync::Weak<Node>);

#[cfg(feature = "resp")]
impl vkv_resp::Backend for NodeBackend {
    fn write(&self, op: Op) -> vkv_resp::BoxFuture<'_, OpResult> {
        Box::pin(async move {
            let Some(node) = self.0.upgrade() else {
                return OpResult::Err("ERR shutting down".into());
            };
            match node.execute(op).await {
                Ok(r) => r,
                Err(Error::NoQuorum) => OpResult::Err("CLUSTERDOWN no Raft quorum".into()),
                Err(Error::Timeout) => OpResult::Err("TRYAGAIN timed out, outcome unknown".into()),
                Err(Error::Unsupported(w)) => OpResult::Err(format!("ERR unsupported: {w}")),
                Err(Error::Value(e)) => OpResult::Err(e),
            }
        })
    }
}

/// A `DelPrefix` on a local keyspace, in steps with a yield between them, so a large one does not
/// hold up the other tasks of the worker. With multi-master, each step's effects are replicated as
/// they come: bounded frames instead of one with every key.
async fn del_prefix_local(ks: &Keyspace, prefix: &[u8], mm: Option<&Driver>) -> i64 {
    let w = ks.local();
    let mut run = DelPrefixRun::new(Bytes::copy_from_slice(prefix));
    let mut effects = Vec::new();
    let mut n = 0;
    loop {
        n += w.del_prefix_step(&mut run, STEP, &mut effects);
        match mm {
            Some(mm) => mm.submit(std::mem::take(&mut effects)),
            None => effects.clear(),
        }
        if run.is_done() {
            return n;
        }
        tokio::task::yield_now().await;
    }
}

/// The reads of a [`Node`] with one consistency, from [`Node::reads`]. Each key is read from
/// the keyspace it lives in. A node-local key needs nothing else (no quorum); with
/// [`ReadConsistency::Linearizable`] and Raft, a call that reads a cluster key first waits for
/// a read barrier, once.
pub struct Reads<'a> {
    node: &'a Node,
    consistency: ReadConsistency,
}

impl Reads<'_> {
    /// The keyspace of each key; waits for the read barrier if any is a cluster key.
    async fn route<K: AsRef<[u8]>>(&self, keys: &[K]) -> Result<Vec<&Keyspace>> {
        let node_local: Vec<bool> = keys
            .iter()
            .map(|k| self.node.in_node_ks(k.as_ref()))
            .collect();
        if node_local.contains(&false) {
            self.ready().await?;
        }
        Ok(node_local
            .into_iter()
            .map(|n| {
                if n {
                    &*self.node.node_ks
                } else {
                    &*self.node.ks
                }
            })
            .collect())
    }

    /// The keyspace of `key`, after the read barrier if it is a cluster key.
    /// [`Reads::route`] for one key, without allocating.
    async fn route1(&self, key: &[u8]) -> Result<&Keyspace> {
        if self.node.in_node_ks(key) {
            return Ok(&self.node.node_ks);
        }
        self.ready().await?;
        Ok(&self.node.ks)
    }

    async fn ready(&self) -> Result<()> {
        if self.consistency == ReadConsistency::Local
            || !self
                .node
                .has_raft
                .load(std::sync::atomic::Ordering::Acquire)
        {
            return Ok(());
        }
        self.node.read_barrier().await
    }

    /// See [`Node::get`].
    ///
    /// # Errors
    ///
    /// With [`ReadConsistency::Linearizable`] and Raft, those of the read barrier, see [`Error`].
    pub async fn get(&self, key: impl AsRef<[u8]>) -> Result<Option<Val>> {
        let key = key.as_ref();
        self.node.get_with(key, self.consistency).await
    }

    /// See [`Node::mget`].
    ///
    /// # Errors
    ///
    /// With [`ReadConsistency::Linearizable`] and Raft, those of the read barrier, see [`Error`].
    pub async fn mget<K: AsRef<[u8]>>(&self, keys: &[K]) -> Result<Vec<Option<Val>>> {
        let routed = self.route(keys).await?;
        Ok(keys
            .iter()
            .zip(routed)
            .map(|(k, ks)| ks.get(k.as_ref()))
            .collect())
    }

    /// See [`Node::exists`].
    ///
    /// # Errors
    ///
    /// With [`ReadConsistency::Linearizable`] and Raft, those of the read barrier, see [`Error`].
    pub async fn exists<K: AsRef<[u8]>>(&self, keys: &[K]) -> Result<i64> {
        let routed = self.route(keys).await?;
        Ok(keys
            .iter()
            .zip(routed)
            .map(|(k, ks)| ks.exists(&[k.as_ref()]))
            .sum())
    }

    /// See [`Node::ttl`].
    ///
    /// # Errors
    ///
    /// With [`ReadConsistency::Linearizable`] and Raft, those of the read barrier, see [`Error`].
    pub async fn ttl(&self, key: impl AsRef<[u8]>) -> Result<i64> {
        let key = key.as_ref();
        Ok(self.route1(key).await?.ttl(key))
    }

    /// See [`Node::pttl`].
    ///
    /// # Errors
    ///
    /// With [`ReadConsistency::Linearizable`] and Raft, those of the read barrier, see [`Error`].
    pub async fn pttl(&self, key: impl AsRef<[u8]>) -> Result<i64> {
        let key = key.as_ref();
        Ok(self.route1(key).await?.pttl(key))
    }

    /// See [`Node::expire_time`].
    ///
    /// # Errors
    ///
    /// With [`ReadConsistency::Linearizable`] and Raft, those of the read barrier, see [`Error`].
    pub async fn expire_time(&self, key: impl AsRef<[u8]>) -> Result<i64> {
        let key = key.as_ref();
        Ok(self.route1(key).await?.expiretime(key))
    }

    /// See [`Node::pexpire_time`].
    ///
    /// # Errors
    ///
    /// With [`ReadConsistency::Linearizable`] and Raft, those of the read barrier, see [`Error`].
    pub async fn pexpire_time(&self, key: impl AsRef<[u8]>) -> Result<i64> {
        let key = key.as_ref();
        Ok(self.route1(key).await?.pexpiretime(key))
    }

    /// See [`Node::get_int`].
    ///
    /// # Errors
    ///
    /// With [`ReadConsistency::Linearizable`] and Raft, those of the read barrier, see [`Error`];
    /// [`Error::Value`] if the value is not an integer.
    pub async fn get_int(&self, key: impl AsRef<[u8]>) -> Result<Option<i64>> {
        let key = key.as_ref();
        let ks = self.route1(key).await?;
        ks.get_int(key).map_err(|e| Error::Value(e.to_string()))
    }

    /// See [`Node::strlen`].
    ///
    /// # Errors
    ///
    /// With [`ReadConsistency::Linearizable`] and Raft, those of the read barrier, see [`Error`].
    pub async fn strlen(&self, key: impl AsRef<[u8]>) -> Result<i64> {
        let key = key.as_ref();
        let ks = self.route1(key).await?;
        Ok(ks
            .get(key)
            .map_or(0, |v| i64::try_from(v.len()).unwrap_or(i64::MAX)))
    }

    /// See [`Node::get_range`].
    ///
    /// # Errors
    ///
    /// With [`ReadConsistency::Linearizable`] and Raft, those of the read barrier, see [`Error`].
    pub async fn get_range(&self, key: impl AsRef<[u8]>, start: i64, end: i64) -> Result<Bytes> {
        let key = key.as_ref();
        let v = self.route1(key).await?.get(key);
        let range = vkv_core::strings::get_range(v.as_deref().unwrap_or_default(), start, end);
        Ok(Bytes::copy_from_slice(range))
    }

    /// See [`Node::lcs`].
    ///
    /// # Errors
    ///
    /// With [`ReadConsistency::Linearizable`] and Raft, those of the read barrier, see [`Error`];
    /// [`Error::Value`] if the strings are too long for the comparison.
    pub async fn lcs(&self, key1: impl AsRef<[u8]>, key2: impl AsRef<[u8]>) -> Result<Lcs> {
        let key1 = key1.as_ref();
        let key2 = key2.as_ref();
        let routed = self.route(&[key1, key2]).await?;
        let (a, b) = (routed[0].get(key1), routed[1].get(key2));
        let (a, b) = (
            a.as_deref().unwrap_or_default(),
            b.as_deref().unwrap_or_default(),
        );
        let max = self.node.ks.config().max_string_len;
        vkv_core::strings::lcs(a, b, max).map_err(|e| Error::Value(e.to_string()))
    }

    /// See [`Node::touch`].
    ///
    /// # Errors
    ///
    /// With [`ReadConsistency::Linearizable`] and Raft, those of the read barrier, see [`Error`].
    pub async fn touch<K: AsRef<[u8]>>(&self, keys: &[K]) -> Result<i64> {
        let routed = self.route(keys).await?;
        Ok(keys
            .iter()
            .zip(routed)
            .map(|(k, ks)| ks.touch(&[k.as_ref()]))
            .sum())
    }

    /// A page of `SCAN` over the cluster keys, then the node-local ones
    /// ([`Keyspace::scan_then`]). With [`ReadConsistency::Linearizable`] and Raft, the first
    /// page (cursor `0`) waits for a read barrier: the scan returns every key that was written
    /// before it started and still exists when its page is read. Later pages read this node's
    /// state as it is then. A cursor is valid only on the node that returned it.
    ///
    /// # Errors
    ///
    /// With [`ReadConsistency::Linearizable`] and Raft, those of the read barrier, see [`Error`];
    /// [`Error::Value`] for a cursor this node did not return.
    pub async fn scan(
        &self,
        cursor: u64,
        pattern: Option<&[u8]>,
        count: usize,
    ) -> Result<(u64, Vec<Key>)> {
        if cursor == 0 {
            self.ready().await?;
        }
        self.node
            .ks
            .scan_then(&self.node.node_ks, cursor, pattern, count)
            .map_err(|e| Error::Value(e.to_string()))
    }

    /// `KEYS`: every live key matching the glob `pattern`, the cluster keys, then the
    /// node-local ones. Waits for a read barrier like [`Reads::scan_prefix`] does for the
    /// pattern's literal prefix (the part before the first `*`, `?`, `[` or `\\`).
    ///
    /// # Errors
    ///
    /// With [`ReadConsistency::Linearizable`] and Raft, those of the read barrier, see [`Error`].
    pub async fn keys(&self, pattern: impl AsRef<[u8]>) -> Result<Vec<Key>> {
        let pattern = pattern.as_ref();
        if self.node.scope_of(vkv_core::glob::literal_prefix(pattern)) != Scope::Node {
            self.ready().await?;
        }
        let mut all = self.node.ks.keys(pattern);
        all.extend(self.node.node_ks.keys(pattern));
        Ok(all)
    }

    /// Live `(key, value)` pairs with `prefix`: the cluster keys, then the node-local ones, each
    /// shard read from a point-in-time copy. With [`ReadConsistency::Linearizable`] and Raft it
    /// first waits for a read barrier, unless the prefix lies in a node-local namespace
    /// ([`Node::namespace`]): such a scan never needs a quorum, and reads any cluster key under
    /// it (written with an explicit scope) from this node's state.
    ///
    /// # Errors
    ///
    /// With [`ReadConsistency::Linearizable`] and Raft, those of the read barrier, see [`Error`].
    pub async fn scan_prefix(&self, prefix: impl AsRef<[u8]>) -> Result<Vec<(Key, Val)>> {
        let prefix = prefix.as_ref();
        if self.node.scope_of(prefix) != Scope::Node {
            self.ready().await?;
        }
        let mut all = self.node.ks.scan_prefix(prefix);
        all.extend(self.node.node_ks.scan_prefix(prefix));
        Ok(all)
    }

    /// Cluster and node-local keys together.
    ///
    /// # Errors
    ///
    /// With [`ReadConsistency::Linearizable`] and Raft, those of the read barrier, see [`Error`].
    pub async fn dbsize(&self) -> Result<usize> {
        self.ready().await?;
        Ok(self.node.ks.dbsize() + self.node.node_ks.dbsize())
    }
}

/// How a write relates to the scopes of its keys. Every write of an existing key goes where
/// the key is ([`Node::scope_for`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    /// May create keys: refused if one exists in the other keyspace.
    Create,
    /// Changes or deletes existing keys only.
    Other,
}

fn kind(op: &Op) -> Kind {
    match op {
        Op::Set { .. }
        | Op::IncrBy { .. }
        | Op::MSet { .. }
        | Op::Append { .. }
        | Op::SetRange { .. }
        | Op::IncrByFloat { .. }
        | Op::IncrEx { .. } => Kind::Create,
        Op::Expire { .. }
        | Op::Persist { .. }
        | Op::GetEx { .. }
        | Op::Del { .. }
        | Op::GetDel { .. }
        | Op::DelIfEq { .. }
        | Op::DelIfNe { .. }
        | Op::DelPrefix { .. } => Kind::Other,
    }
}

/// Where a write goes ([`Node::target`]).
enum Target<'a> {
    /// A keyspace of this node, with the multi-master driver its effects go to.
    Local(&'a Keyspace, Option<std::sync::Arc<Driver>>),
    #[cfg(feature = "raft")]
    Raft(std::sync::Arc<vkv_raft::RaftNode>),
}

/// Replicates a local write's effects with multi-master, if any.
fn submit(mm: Option<std::sync::Arc<Driver>>, effects: vkv_core::Effects) {
    if let Some(mm) = mm
        && !effects.is_empty()
    {
        mm.submit(effects);
    }
}

/// A key and a value for an [`Op`], in one block.
fn pair<'v>(key: &[u8], value: impl Into<Source<'v>>) -> (Key, Val) {
    let kv = vkv_core::Kv::new(key, value);
    (kv.to_key(), kv.val())
}

fn opt_value(r: OpResult) -> Result<Option<Val>> {
    match value(r)? {
        OpResult::Value(v) => Ok(v),
        other => Err(Error::Value(format!("ERR unexpected result {other:?}"))),
    }
}

/// The write futures can be spawned: compile-time check.
#[cfg(test)]
#[expect(dead_code, reason = "compile-time check, never called")]
fn write_futures_are_send(node: &Node) {
    fn send<T: Send>(_: T) {}
    send(node.set("k", "v", SetOpts::new()));
    send(node.append("k", vec![1u8]));
    send(node.set_range("k", 0, "v"));
    send(node.get_del("k"));
    send(node.del(&["k"]));
    send(node.incr_ex("k", IncrEx::default()));
    send(node.expire("k", ExpireTime::Ex(1), ExpireCond::default()));
}
