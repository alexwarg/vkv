//! The data API of a [`Node`]: scope routing, consistency, events.

use crate::node::Node;
use bytes::Bytes;
use std::time::Duration;
use vkv_core::ReadConsistency;
use vkv_core::{
    DelPrefixRun, ExpireCond, ExpireTime, GetEx, IncrEx, IncrExReply, Keyspace, Op, OpResult, STEP,
    Scope, SetOpts, SetReply,
};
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
    pub fn scope_of(&self, key: &[u8]) -> Scope {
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
            self.scope_of(op.keys()[0])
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
        if creates && op.keys().iter().any(|k| other.exists(&[k]) > 0) {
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
            mm.submit(effects);
        }
        Ok(r)
    }

    pub async fn set(
        &self,
        key: impl Into<Bytes>,
        value: impl Into<Bytes>,
        opts: SetOpts,
    ) -> Result<SetReply> {
        match value_of(
            self.execute(Op::Set {
                key: key.into(),
                value: value.into(),
                opts,
            })
            .await?,
        )? {
            OpResult::Set(r) => Ok(r),
            other => Err(Error::Value(format!("ERR unexpected result {other:?}"))),
        }
    }

    /// Reads with the node's default consistency (linearizable with Raft).
    pub async fn get(&self, key: &[u8]) -> Result<Option<Bytes>> {
        self.get_with(key, self.read_consistency).await
    }

    pub async fn get_with(
        &self,
        key: &[u8],
        consistency: ReadConsistency,
    ) -> Result<Option<Bytes>> {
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
    pub async fn get_del(&self, key: impl Into<Bytes>) -> Result<Option<Bytes>> {
        match value(self.execute(Op::GetDel { key: key.into() }).await?)? {
            OpResult::Value(v) => Ok(v),
            other => Err(Error::Value(format!("ERR unexpected result {other:?}"))),
        }
    }

    pub async fn del_if_eq(&self, key: impl Into<Bytes>, value: impl Into<Bytes>) -> Result<i64> {
        int(self
            .execute(Op::DelIfEq {
                key: key.into(),
                value: value.into(),
            })
            .await?)
    }

    /// `EXPIRE` and family: `true` if the TTL was set (or the key deleted, for a time not in
    /// the future), `false` if the key is missing or `cond` failed. Changes only the key's
    /// expiry: a concurrent `SET` elsewhere keeps its value.
    pub async fn expire(
        &self,
        key: impl Into<Bytes>,
        time: ExpireTime,
        cond: ExpireCond,
    ) -> Result<bool> {
        let op = Op::Expire {
            key: key.into(),
            time,
            cond,
        };
        Ok(int(self.execute(op).await?)? == 1)
    }

    /// `PERSIST`: `true` if the key had a TTL and lost it.
    pub async fn persist(&self, key: impl Into<Bytes>) -> Result<bool> {
        Ok(int(self.execute(Op::Persist { key: key.into() }).await?)? == 1)
    }

    /// `GETEX`: the value, with the TTL changed as `opt` says. Goes through the write path.
    pub async fn get_ex(&self, key: impl Into<Bytes>, opt: GetEx) -> Result<Option<Bytes>> {
        match value(
            self.execute(Op::GetEx {
                key: key.into(),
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
    pub async fn mset<K: Into<Bytes>, V: Into<Bytes>>(
        &self,
        pairs: impl IntoIterator<Item = (K, V)>,
        opts: SetOpts,
    ) -> Result<bool> {
        let pairs = pairs
            .into_iter()
            .map(|(k, v)| (k.into(), v.into()))
            .collect();
        Ok(int(self.execute(Op::MSet { pairs, opts }).await?)? == 1)
    }

    /// `INCRBY` on a CRDT counter; the scope comes from the key's namespace.
    pub async fn incr_by(&self, key: impl Into<Bytes>, delta: i64) -> Result<i64> {
        int(self
            .execute(Op::IncrBy {
                key: key.into(),
                delta,
                scope: Scope::Global,
            })
            .await?)
    }

    /// `INCREX`: increments with bounds and changes the expiry; the value after it and the
    /// increment applied. See [`vkv_core::Writer::incr_ex`] for how it replicates: `BYINT` like
    /// [`Node::incr_by`], `BYFLOAT` like [`Node::incr_by_float`]; the bounds and conditions
    /// are checked against this cluster's state only.
    pub async fn incr_ex(&self, key: impl Into<Bytes>, args: IncrEx) -> Result<IncrExReply> {
        match value(
            self.execute(Op::IncrEx {
                key: key.into(),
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
    pub async fn append(&self, key: impl Into<Bytes>, value: impl Into<Bytes>) -> Result<i64> {
        int(self
            .execute(Op::Append {
                key: key.into(),
                value: value.into(),
                scope: Scope::Global,
            })
            .await?)
    }

    /// `SETRANGE`: the new length. Replicates like [`Node::append`].
    pub async fn set_range(
        &self,
        key: impl Into<Bytes>,
        offset: i64,
        value: impl Into<Bytes>,
    ) -> Result<i64> {
        int(self
            .execute(Op::SetRange {
                key: key.into(),
                offset,
                value: value.into(),
                scope: Scope::Global,
            })
            .await?)
    }

    /// `INCRBYFLOAT`: the new value, computed in `f64`. Replicates like [`Node::append`]:
    /// unlike [`Node::incr_by`], concurrent increments on other masters are not added up.
    pub async fn incr_by_float(
        &self,
        key: impl Into<Bytes>,
        incr: impl Into<Bytes>,
    ) -> Result<Bytes> {
        match value(
            self.execute(Op::IncrByFloat {
                key: key.into(),
                incr: incr.into(),
                scope: Scope::Global,
            })
            .await?,
        )? {
            OpResult::Value(Some(v)) => Ok(v),
            other => Err(Error::Value(format!("ERR unexpected result {other:?}"))),
        }
    }

    pub async fn del_prefix(&self, prefix: impl Into<Bytes>) -> Result<i64> {
        int(self
            .execute(Op::DelPrefix {
                prefix: prefix.into(),
            })
            .await?)
    }

    /// Live `(key, value)` pairs with `prefix`, from this node's state (both keyspaces).
    pub fn scan_prefix(&self, prefix: &[u8]) -> Vec<(Bytes, Bytes)> {
        let mut all = self.ks.scan_prefix(prefix);
        all.extend(self.node_ks.scan_prefix(prefix));
        all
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
