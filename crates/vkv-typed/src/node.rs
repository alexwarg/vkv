//! Typed handles on a [`vkv::Node`]: replicated writes (Raft or multi-master) and the node's
//! read consistency, as the untyped API.

use std::marker::PhantomData;

use vkv::{GetEx, Node, ReadConsistency, SetOpts};

use crate::{Checked, Codec, Encode, Error, Typed, TypedExt, TypedSetReply};

/// Typed access with codec `C` to a [`Node`].
pub struct TypedNode<'n, C> {
    node: &'n Node,
    _codec: PhantomData<fn() -> C>,
}

impl<'n, C: Codec> TypedNode<'n, C> {
    pub fn new(node: &'n Node) -> Self {
        TypedNode {
            node,
            _codec: PhantomData,
        }
    }

    /// The value of `key` with the node's default read consistency, checked by `C`.
    pub async fn get(&self, key: impl AsRef<[u8]>) -> Result<Option<Typed<C>>, Error> {
        self.node.get(key).await?.map(Typed::new).transpose()
    }

    /// The value of `key` with the given read consistency, checked by `C`.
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
    pub fn get_local(&self, key: impl AsRef<[u8]>) -> Result<Option<Typed<C>>, Error> {
        self.node.get_local(key).map(Typed::new).transpose()
    }

    /// `SET`: writes `input` encoded by `C` through the node (replicated like an untyped `SET`).
    /// With `GET`, the old value is checked by `C`.
    pub async fn set<I: ?Sized>(
        &self,
        key: impl AsRef<[u8]>,
        input: &I,
        opts: SetOpts,
    ) -> Result<TypedSetReply<C>, Error>
    where
        C: Encode<I>,
    {
        Ok(self.node.set(key, C::encode(input)?, opts).await?.into())
    }

    /// `GETSET`: writes `input` without a TTL and returns the old value.
    pub async fn get_set<I: ?Sized>(
        &self,
        key: impl AsRef<[u8]>,
        input: &I,
    ) -> Result<Option<Checked<C>>, Error>
    where
        C: Encode<I>,
    {
        Ok(self.set(key, input, SetOpts::new().get()).await?.old)
    }

    /// `GETDEL`: deletes `key` and returns its value. The key is gone even if the check fails.
    pub async fn get_del(&self, key: impl AsRef<[u8]>) -> Result<Option<Checked<C>>, Error> {
        Ok(self.node.get_del(key).await?.map(Typed::check))
    }

    /// `GETEX`: returns the value of `key` and changes its expiry as `opt` says.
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

    fn typed<C: Codec>(&self) -> TypedNode<'_, C> {
        TypedNode::new(self)
    }
}
