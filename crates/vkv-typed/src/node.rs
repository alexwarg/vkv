//! Typed handles on a [`vkv::Node`]: replicated writes (Raft or multi-master) and the node's
//! read consistency, as the untyped API.

use std::marker::PhantomData;

use vkv::{GetEx, Node, ReadConsistency, SetOpts};

use crate::table::debug_check_registered;
use crate::{
    Checked, Codec, Counter, Error, Input, KeyCodec, NodeCounters, NodeTable, TableDef, Typed,
    TypedExt, TypedSetReply,
};

/// Typed access with codec `C` to a [`Node`].
pub struct TypedNode<'n, C> {
    node: &'n Node,
    _codec: PhantomData<fn() -> C>,
}

impl<'n, C: Codec> TypedNode<'n, C> {
    /// Typed access to `node` (what `node.typed::<C>()` gives).
    pub fn new(node: &'n Node) -> Self {
        TypedNode {
            node,
            _codec: PhantomData,
        }
    }

    /// The value of `key` with the node's default read consistency, checked by `C`.
    ///
    /// # Errors
    ///
    /// [`Error::Node`] if the read fails (see [`vkv::Error`]); [`Error::Decode`] if `C` does not
    /// accept the stored bytes (e.g. a counter, or a value another codec wrote).
    pub async fn get(&self, key: impl AsRef<[u8]>) -> Result<Option<Typed<C>>, Error> {
        self.node.get(key).await?.map(Typed::new).transpose()
    }

    /// The value of `key` with the given read consistency, checked by `C`.
    ///
    /// # Errors
    ///
    /// [`Error::Node`] if the read fails (see [`vkv::Error`]); [`Error::Decode`] if `C` does not
    /// accept the stored bytes (e.g. a counter, or a value another codec wrote).
    pub async fn get_with(
        &self,
        key: impl AsRef<[u8]>,
        consistency: ReadConsistency,
    ) -> Result<Option<Typed<C>>, Error> {
        self.node
            .get_with(key, consistency)
            .await?
            .map(Typed::new)
            .transpose()
    }

    /// The value of `key` in this node's copy, checked by `C`: synchronous, the cheapest read.
    ///
    /// # Errors
    ///
    /// [`Error::Decode`] if `C` does not accept the stored bytes (e.g. a counter, or a value
    /// another codec wrote).
    pub fn get_local(&self, key: impl AsRef<[u8]>) -> Result<Option<Typed<C>>, Error> {
        self.node.get_local(key).map(Typed::new).transpose()
    }

    /// `SET`: writes `input` encoded by `C` through the node (replicated like an untyped `SET`).
    /// With `GET`, the old value is checked by `C`.
    ///
    /// # Errors
    ///
    /// [`Error::Decode`] if `input` cannot be encoded; [`Error::Node`] if the write fails (see
    /// [`vkv::Error`]). With `GET`, an old value `C` does not accept is a [`crate::Mismatch`], not
    /// an error.
    pub async fn set<'i>(
        &self,
        key: impl AsRef<[u8]>,
        input: impl Input<'i, C>,
        opts: SetOpts,
    ) -> Result<TypedSetReply<C>, Error> {
        Ok(self.node.set(key, input.into_source()?, opts).await?.into())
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
        key: impl AsRef<[u8]>,
        input: impl Input<'i, C>,
    ) -> Result<Option<Checked<C>>, Error> {
        Ok(self.set(key, input, SetOpts::new().get()).await?.old)
    }

    /// `GETDEL`: deletes `key` and returns its value. The key is gone even if the check fails.
    ///
    /// # Errors
    ///
    /// [`Error::Node`] if the write fails (see [`vkv::Error`]). A value `C` does not accept is a
    /// [`crate::Mismatch`]: the key is deleted either way.
    pub async fn get_del(&self, key: impl AsRef<[u8]>) -> Result<Option<Checked<C>>, Error> {
        Ok(self.node.get_del(key).await?.map(Typed::check))
    }

    /// `GETEX`: returns the value of `key` and changes its expiry as `opt` says.
    ///
    /// # Errors
    ///
    /// [`Error::Node`] if the write fails (see [`vkv::Error`]), e.g. for an invalid expiry.
    pub async fn get_ex(
        &self,
        key: impl AsRef<[u8]>,
        opt: GetEx,
    ) -> Result<Option<Checked<C>>, Error> {
        Ok(self.node.get_ex(key, opt).await?.map(Typed::check))
    }
}

impl TypedExt for Node {
    type Handle<'a, C: Codec> = TypedNode<'a, C>;
    type Table<'a, K: KeyCodec, C: Codec> = NodeTable<'a, K, C>;
    type Counters<'a, K: KeyCodec> = NodeCounters<'a, K>;

    fn typed<C: Codec>(&self) -> TypedNode<'_, C> {
        TypedNode::new(self)
    }

    fn table<'a, K: KeyCodec, C: Codec>(&'a self, prefix: &'a [u8]) -> NodeTable<'a, K, C> {
        NodeTable::new(self, prefix)
    }

    /// In debug builds, panics if [`crate::register`] was not called for `T` (and its scope is
    /// not `Global`).
    fn table_of<T: TableDef>(&self) -> NodeTable<'_, T::Key, T::Value>
    where
        T::Value: Codec,
    {
        debug_check_registered::<T>(self);
        NodeTable::new(self, T::PREFIX)
    }

    fn counters<'a, K: KeyCodec>(&'a self, prefix: &'a [u8]) -> NodeCounters<'a, K> {
        NodeCounters::new(self, prefix)
    }

    /// See [`TypedExt::table_of`].
    fn counters_of<T: TableDef<Value = Counter>>(&self) -> NodeCounters<'_, T::Key> {
        debug_check_registered::<T>(self);
        NodeCounters::new(self, T::PREFIX)
    }
}
