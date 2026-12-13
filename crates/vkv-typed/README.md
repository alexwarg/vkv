# vkv-typed

Typed values on [vkv](https://crates.io/crates/vkv), an embeddable, Valkey-compatible
in-process cache for Rust services.

The codec is a type parameter chosen at compile time. A value's bytes are checked once when
it is read, then read in place: no copy, no allocation, no second check.

```rust,ignore
type UserCodec = vkv_typed::Rkyv<User>;
let users = ks.typed::<UserCodec>();
users.with(ks.local()).set("user:1", &user, SetOpts::new())?;
let u = users.get("user:1")?.unwrap();
println!("{}", u.view().name); // &ArchivedUser, read in place
```

- codecs: `Rkyv` (feature `rkyv`), `Zerocopy` (feature `zerocopy`), `Opaque` raw bytes, or
  your own
- tables bind a key prefix, key codec, value codec and scope; counter tables hold CRDT
  counters
- works on a `vkv_core::Keyspace` and, with the `node` feature, on a `vkv::Node`

Keep every key range on one codec: a value read with the wrong codec fails the check, it is
never read unchecked.

## License

BSD 3-Clause, see [LICENSE](https://github.com/alexwarg/vkv/blob/main/LICENSE).
