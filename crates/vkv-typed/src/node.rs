//! Typed handles on a [`vkv::Node`]: replicated writes (Raft or multi-master) and the node's
//! read consistency, as the untyped API.

use std::marker::PhantomData;

use vkv::{Node, SetOpts, SetReply};

use crate::{Codec, Encode, Error, Typed, TypedExt};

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

    /// Writes `input` encoded by `C` through the node (replicated like an untyped `SET`).
    pub async fn set<I: ?Sized>(
        &self,
        key: impl AsRef<[u8]>,
        input: &I,
        opts: SetOpts,
    ) -> Result<SetReply, Error>
    where
        C: Encode<I>,
    {
        Ok(self.node.set(key, C::encode(input)?, opts).await?)
    }
}

impl TypedExt for Node {
    type Handle<'a, C: Codec> = TypedNode<'a, C>;

    fn typed<C: Codec>(&self) -> TypedNode<'_, C> {
        TypedNode::new(self)
    }
}
