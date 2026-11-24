//! The data API of a [`Node`]: scope routing, consistency, events.

use crate::node::Node;
use bytes::Bytes;
use std::time::Duration;
use vkv_core::ReadConsistency;
use vkv_core::block::Source;
use vkv_core::strings::Lcs;
use vkv_core::{
    DelPrefixRun, ExpireCond, ExpireTime, GetEx, IncrEx, IncrExReply, Keyspace, Op, OpResult, STEP,
    Scope, SetOpts, SetReply,
};
use vkv_core::{Key, Val};
use vkv_mm::Driver;

/// Errors of the node API.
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

pub type Result<T, E = Error> = std::result::Result<T, E>;

/// An event from [`Node::subscribe`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Event {
    /// Ascending; with Raft the log index, the same on every member.
    pub index: u64,
    pub scope: Scope,
    pub payload: Bytes,
}

/// This node and the current leader, for display.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LeaderInfo {
    pub this_node: String,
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
            // changes of an existing key go where the key is
            Op::Expire { key, .. } | Op::Persist { key } | Op::GetEx { key, .. }
                if self.node_ks.exists(&[key]) > 0 =>
            {
                Scope::Node
            }
            _ => Scope::Global,
        };
        if explicit != Scope::Global {
            explicit
        } else {
            self.scope_of(op.keys().next().unwrap_or_default())
        }
    }

    /// Executes one operation where its scope says: node-local, or through Raft / with
    /// multi-master replication. Use this (or the typed methods), not [`Node::keyspace`]
    /// directly, or writes stay local.
    pub async fn execute(&self, op: Op) -> Result<OpResult> {
        match op {
            Op::Del { keys } => {
                let (node, main): (Vec<Bytes>, Vec<Bytes>) = keys.into_iter().partition(|k| {
                    self.scope_of(k) == Scope::Node || self.node_ks.exists(&[k]) > 0
                });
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
                let scope_of = |k: &[u8]| {
                    if opts.scope != Scope::Global {
                        opts.scope
                    } else {
                        self.scope_of(k)
                    }
                };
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
        // a key lives in one keyspace only
        let creates = matches!(
            op,
            Op::Set { .. }
                | Op::IncrBy { .. }
                | Op::MSet { .. }
                | Op::Append { .. }
                | Op::SetRange { .. }
                | Op::IncrByFloat { .. }
                | Op::IncrEx { .. }
        );
        let other = if scope == Scope::Node {
            &self.ks
        } else {
            &self.node_ks
        };
        if creates && op.keys().any(|k| other.exists(&[k]) > 0) {
            return Err(Error::Value(vkv_core::Error::ScopeMismatch.to_string()));
        }
        if scope == Scope::Node {
            if let Op::DelPrefix { prefix } = op {
                return Ok(OpResult::Int(
                    del_prefix_local(&self.node_ks, prefix, None).await,
                ));
            }
            return Ok(self.node_ks.local().execute(op).0);
        }
        #[cfg(feature = "raft")]
        if let Some(raft) = self.raft() {
            let mut r = raft.write(vec![op]).await?;
            return Ok(r.pop().unwrap_or(OpResult::Err("ERR empty result".into())));
        }
        if let Op::DelPrefix { prefix } = op {
            let mm = self.mm();
            return Ok(OpResult::Int(
                del_prefix_local(&self.ks, prefix, mm.as_deref()).await,
            ));
        }
        let (r, effects) = self.ks.local().execute(op);
        // multi-master takes only Global effects
        if let Some(mm) = self.mm() {
            mm.submit(effects.into_vec());
        }
        Ok(r)
    }

    /// `SET`. Key and value go into one block: the key copied, the value copied or, if owned
    /// (`Vec`, `String`, `Bytes`) and at least [`vkv_core::block::EXTERNAL_MIN`], kept.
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
    pub async fn set_nx<'v>(
        &self,
        key: impl AsRef<[u8]>,
        value: impl Into<Source<'v>>,
    ) -> Result<bool> {
        Ok(self.set(key, value, SetOpts::new().nx()).await?.applied)
    }

    /// `SETEX`: writes with a TTL in seconds (it must be positive).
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
    pub async fn get_set<'v>(
        &self,
        key: impl AsRef<[u8]>,
        value: impl Into<Source<'v>>,
    ) -> Result<Option<Val>> {
        Ok(self.set(key, value, SetOpts::new().get()).await?.old)
    }

    /// Reads with the node's default consistency (linearizable with Raft).
    pub async fn get(&self, key: impl AsRef<[u8]>) -> Result<Option<Val>> {
        let key = key.as_ref();
        self.get_with(key, self.read_consistency).await
    }

    pub async fn get_with(
        &self,
        key: impl AsRef<[u8]>,
        consistency: ReadConsistency,
    ) -> Result<Option<Val>> {
        let key = key.as_ref();
        if let Some(v) = self.node_ks.get(key) {
            return Ok(Some(v));
        }
        // Raft applies into this keyspace: a local read needs no Raft node (and no lock and
        // shared reference count, which contend when many tasks read at once)
        if consistency == ReadConsistency::Local
            || !self.has_raft.load(std::sync::atomic::Ordering::Acquire)
        {
            return Ok(self.ks.get(key));
        }
        #[cfg(feature = "raft")]
        if let Some(raft) = self.raft() {
            return Ok(raft.get(key, consistency).await?);
        }
        Ok(self.ks.get(key))
    }

    /// Waits until this node has applied every write that completed in the cluster before the
    /// call (a no-op without Raft).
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
    pub async fn mget<K: AsRef<[u8]>>(&self, keys: &[K]) -> Result<Vec<Option<Val>>> {
        self.reads(self.read_consistency).mget(keys).await
    }

    /// `EXISTS`: how many of the keys exist (a key given twice counts twice).
    pub async fn exists<K: AsRef<[u8]>>(&self, keys: &[K]) -> Result<i64> {
        self.reads(self.read_consistency).exists(keys).await
    }

    /// `TTL`: seconds left, `-1` without expiry, `-2` if missing.
    pub async fn ttl(&self, key: impl AsRef<[u8]>) -> Result<i64> {
        let key = key.as_ref();
        self.reads(self.read_consistency).ttl(key).await
    }

    /// `PTTL`: milliseconds left, `-1` without expiry, `-2` if missing.
    pub async fn pttl(&self, key: impl AsRef<[u8]>) -> Result<i64> {
        let key = key.as_ref();
        self.reads(self.read_consistency).pttl(key).await
    }

    /// `EXPIRETIME`: the expiry as Unix seconds, `-1` without expiry, `-2` if missing.
    pub async fn expire_time(&self, key: impl AsRef<[u8]>) -> Result<i64> {
        let key = key.as_ref();
        self.reads(self.read_consistency).expire_time(key).await
    }

    /// `PEXPIRETIME`: the expiry as Unix ms, `-1` without expiry, `-2` if missing.
    pub async fn pexpire_time(&self, key: impl AsRef<[u8]>) -> Result<i64> {
        let key = key.as_ref();
        self.reads(self.read_consistency).pexpire_time(key).await
    }

    /// `STRLEN`: the length of the value, `0` if missing.
    pub async fn strlen(&self, key: impl AsRef<[u8]>) -> Result<i64> {
        let key = key.as_ref();
        self.reads(self.read_consistency).strlen(key).await
    }

    /// `GETRANGE`: see [`vkv_core::strings::get_range`]; empty if missing.
    pub async fn get_range(&self, key: impl AsRef<[u8]>, start: i64, end: i64) -> Result<Bytes> {
        let key = key.as_ref();
        self.reads(self.read_consistency)
            .get_range(key, start, end)
            .await
    }

    /// `LCS`: see [`vkv_core::strings::lcs`]; missing keys are empty.
    pub async fn lcs(&self, key1: impl AsRef<[u8]>, key2: impl AsRef<[u8]>) -> Result<Lcs> {
        let key1 = key1.as_ref();
        let key2 = key2.as_ref();
        self.reads(self.read_consistency).lcs(key1, key2).await
    }

    /// `TOUCH`: how many of the keys exist; marks them used for eviction on this node.
    pub async fn touch<K: AsRef<[u8]>>(&self, keys: &[K]) -> Result<i64> {
        self.reads(self.read_consistency).touch(keys).await
    }

    /// `SCAN`: a page of about `count` keys matching the glob `pattern`, and the cursor of the
    /// next page (`0` when done). Start with cursor `0`. Walks the cluster keys, then the
    /// node-local ones. With the default consistency linearizable (and Raft), the first page
    /// waits for a read barrier; see [`Reads::scan`].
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
    pub async fn dbsize(&self) -> Result<usize> {
        self.reads(self.read_consistency).dbsize().await
    }

    pub async fn del<K: AsRef<[u8]>>(&self, keys: &[K]) -> Result<i64> {
        int(self
            .execute(Op::Del {
                keys: keys
                    .iter()
                    .map(|k| Bytes::copy_from_slice(k.as_ref()))
                    .collect(),
            })
            .await?)
    }

    /// `GETDEL`: with Raft, atomic in the cluster (a one-time token is returned once).
    pub async fn get_del(&self, key: impl AsRef<[u8]>) -> Result<Option<Val>> {
        match value(self.execute(Op::GetDel { key: owned(key) }).await?)? {
            OpResult::Value(v) => Ok(v),
            other => Err(Error::Value(format!("ERR unexpected result {other:?}"))),
        }
    }

    pub async fn del_if_eq(&self, key: impl AsRef<[u8]>, value: impl AsRef<[u8]>) -> Result<i64> {
        int(self
            .execute(Op::DelIfEq {
                key: owned(key),
                value: owned(value),
            })
            .await?)
    }

    /// `UNLINK`: the same as [`Node::del`] (memory is always freed lazily).
    pub async fn unlink<K: AsRef<[u8]>>(&self, keys: &[K]) -> Result<i64> {
        self.del(keys).await
    }

    /// `DELEX key IFNE value`: deletes the key if it exists with a different value.
    pub async fn del_if_ne(&self, key: impl AsRef<[u8]>, value: impl AsRef<[u8]>) -> Result<i64> {
        int(self
            .execute(Op::DelIfNe {
                key: owned(key),
                value: owned(value),
            })
            .await?)
    }

    /// `EXPIRE` and family: `true` if the TTL was set (or the key deleted, for a time not in
    /// the future), `false` if the key is missing or `cond` failed. Changes only the key's
    /// expiry: a concurrent `SET` elsewhere keeps its value.
    pub async fn expire(
        &self,
        key: impl AsRef<[u8]>,
        time: ExpireTime,
        cond: ExpireCond,
    ) -> Result<bool> {
        let op = Op::Expire {
            key: owned(key),
            time,
            cond,
        };
        Ok(int(self.execute(op).await?)? == 1)
    }

    /// `PERSIST`: `true` if the key had a TTL and lost it.
    pub async fn persist(&self, key: impl AsRef<[u8]>) -> Result<bool> {
        Ok(int(self.execute(Op::Persist { key: owned(key) }).await?)? == 1)
    }

    /// `GETEX`: the value, with the TTL changed as `opt` says. Goes through the write path.
    pub async fn get_ex(&self, key: impl AsRef<[u8]>, opt: GetEx) -> Result<Option<Val>> {
        match value(
            self.execute(Op::GetEx {
                key: owned(key),
                opt,
            })
            .await?,
        )? {
            OpResult::Value(v) => Ok(v),
            other => Err(Error::Value(format!("ERR unexpected result {other:?}"))),
        }
    }

    /// `MSET` / `MSETNX` / `MSETEX` in one write: `opts` gives `NX` / `XX`, the expiry and the
    /// scope (`GET`, `IFEQ`, `IFNE` are refused). `true` if the pairs were set. All keys must be
    /// in one scope.
    pub async fn mset<'v, K: AsRef<[u8]>, V: Into<Source<'v>>>(
        &self,
        pairs: impl IntoIterator<Item = (K, V)>,
        opts: SetOpts,
    ) -> Result<bool> {
        Ok(int(self.execute(Op::mset(pairs, opts)).await?)? == 1)
    }

    /// `INCRBY` on a CRDT counter; the scope comes from the key's namespace.
    pub async fn incr_by(&self, key: impl AsRef<[u8]>, delta: i64) -> Result<i64> {
        int(self
            .execute(Op::IncrBy {
                key: owned(key),
                delta,
                scope: Scope::Global,
            })
            .await?)
    }

    /// `INCR`: [`Node::incr_by`] 1.
    pub async fn incr(&self, key: impl AsRef<[u8]>) -> Result<i64> {
        self.incr_by(key, 1).await
    }

    /// `DECR`: [`Node::incr_by`] -1.
    pub async fn decr(&self, key: impl AsRef<[u8]>) -> Result<i64> {
        self.incr_by(key, -1).await
    }

    /// `DECRBY`: [`Node::incr_by`] `-delta`; `i64::MIN` cannot be negated.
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
    pub async fn incr_ex(&self, key: impl AsRef<[u8]>, args: IncrEx) -> Result<IncrExReply> {
        match value(
            self.execute(Op::IncrEx {
                key: owned(key),
                args,
                scope: Scope::Global,
            })
            .await?,
        )? {
            OpResult::IncrEx(r) => Ok(r),
            other => Err(Error::Value(format!("ERR unexpected result {other:?}"))),
        }
    }

    /// `APPEND`: the new length. Replicates as a new version of the whole value: a concurrent
    /// write of the key on another master can win over it, as with `SET`.
    pub async fn append<'v>(
        &self,
        key: impl AsRef<[u8]>,
        value: impl Into<Source<'v>>,
    ) -> Result<i64> {
        int(self
            .execute(Op::Append {
                key: owned(key),
                value: source_bytes(value.into()),
                scope: Scope::Global,
            })
            .await?)
    }

    /// `SETRANGE`: the new length. Replicates like [`Node::append`].
    pub async fn set_range<'v>(
        &self,
        key: impl AsRef<[u8]>,
        offset: i64,
        value: impl Into<Source<'v>>,
    ) -> Result<i64> {
        int(self
            .execute(Op::SetRange {
                key: owned(key),
                offset,
                value: source_bytes(value.into()),
                scope: Scope::Global,
            })
            .await?)
    }

    /// `INCRBYFLOAT`: the new value, computed in `f64`. Replicates like [`Node::append`]:
    /// unlike [`Node::incr_by`], concurrent increments on other masters are not added up.
    pub async fn incr_by_float(
        &self,
        key: impl AsRef<[u8]>,
        incr: impl AsRef<[u8]>,
    ) -> Result<Val> {
        match value(
            self.execute(Op::IncrByFloat {
                key: owned(key),
                incr: owned(incr),
                scope: Scope::Global,
            })
            .await?,
        )? {
            OpResult::Value(Some(v)) => Ok(v),
            other => Err(Error::Value(format!("ERR unexpected result {other:?}"))),
        }
    }

    pub async fn del_prefix(&self, prefix: impl AsRef<[u8]>) -> Result<i64> {
        int(self
            .execute(Op::DelPrefix {
                prefix: owned(prefix),
            })
            .await?)
    }

    /// `KEYS`: every live key matching the glob `pattern`, cluster and node-local keys, with
    /// the node's default consistency; see [`Reads::keys`].
    pub async fn keys(&self, pattern: impl AsRef<[u8]>) -> Result<Vec<Key>> {
        let pattern = pattern.as_ref();
        self.reads(self.read_consistency).keys(pattern).await
    }

    /// Live `(key, value)` pairs with `prefix`, cluster and node-local keys, with the node's
    /// default consistency; see [`Reads::scan_prefix`].
    pub async fn scan_prefix(&self, prefix: impl AsRef<[u8]>) -> Result<Vec<(Key, Val)>> {
        let prefix = prefix.as_ref();
        self.reads(self.read_consistency).scan_prefix(prefix).await
    }

    /// Publishes an event: `Node` to this node's subscribers, `Cluster` to every member (through
    /// Raft, in log order), `Global` also to other clusters (with Raft: through the leader).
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
async fn del_prefix_local(ks: &Keyspace, prefix: Bytes, mm: Option<&Driver>) -> i64 {
    let w = ks.local();
    let mut run = DelPrefixRun::new(prefix);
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
            .map(|k| self.node.node_ks.exists(&[k.as_ref()]) > 0)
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
    async fn route1(&self, key: &[u8]) -> Result<&Keyspace> {
        Ok(self.route(&[key]).await?[0])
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

    pub async fn get(&self, key: impl AsRef<[u8]>) -> Result<Option<Val>> {
        let key = key.as_ref();
        self.node.get_with(key, self.consistency).await
    }

    pub async fn mget<K: AsRef<[u8]>>(&self, keys: &[K]) -> Result<Vec<Option<Val>>> {
        let routed = self.route(keys).await?;
        Ok(keys
            .iter()
            .zip(routed)
            .map(|(k, ks)| ks.get(k.as_ref()))
            .collect())
    }

    pub async fn exists<K: AsRef<[u8]>>(&self, keys: &[K]) -> Result<i64> {
        let routed = self.route(keys).await?;
        Ok(keys
            .iter()
            .zip(routed)
            .map(|(k, ks)| ks.exists(&[k.as_ref()]))
            .sum())
    }

    pub async fn ttl(&self, key: impl AsRef<[u8]>) -> Result<i64> {
        let key = key.as_ref();
        Ok(self.route1(key).await?.ttl(key))
    }

    pub async fn pttl(&self, key: impl AsRef<[u8]>) -> Result<i64> {
        let key = key.as_ref();
        Ok(self.route1(key).await?.pttl(key))
    }

    pub async fn expire_time(&self, key: impl AsRef<[u8]>) -> Result<i64> {
        let key = key.as_ref();
        Ok(self.route1(key).await?.expiretime(key))
    }

    pub async fn pexpire_time(&self, key: impl AsRef<[u8]>) -> Result<i64> {
        let key = key.as_ref();
        Ok(self.route1(key).await?.pexpiretime(key))
    }

    pub async fn strlen(&self, key: impl AsRef<[u8]>) -> Result<i64> {
        let key = key.as_ref();
        let ks = self.route1(key).await?;
        Ok(ks.get(key).map_or(0, |v| v.len() as i64))
    }

    pub async fn get_range(&self, key: impl AsRef<[u8]>, start: i64, end: i64) -> Result<Bytes> {
        let key = key.as_ref();
        let v = self.route1(key).await?.get(key);
        let range = vkv_core::strings::get_range(v.as_deref().unwrap_or_default(), start, end);
        Ok(Bytes::copy_from_slice(range))
    }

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
    pub async fn dbsize(&self) -> Result<usize> {
        self.ready().await?;
        Ok(self.node.ks.dbsize() + self.node.node_ks.dbsize())
    }
}

/// A key (or a small argument) for an [`Op`] that still holds `Bytes`: copied.
fn owned(b: impl AsRef<[u8]>) -> Bytes {
    Bytes::copy_from_slice(b.as_ref())
}

/// A value for an [`Op`] that still holds `Bytes`: owned buffers are taken without a copy,
/// borrowed bytes are copied.
fn source_bytes(s: Source<'_>) -> Bytes {
    match s {
        Source::Borrowed(b) => Bytes::copy_from_slice(b),
        Source::Vec(v) => Bytes::from(v),
        Source::Bytes(b) => b,
        Source::Val(v) => Bytes::from(v),
    }
}
