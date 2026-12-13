# vkv-core

The storage engine of [vkv](https://crates.io/crates/vkv), an embeddable, Valkey-compatible
in-process cache for Rust services.

- sharded keyspace of persistent hash tries with O(1) shard snapshots
- Valkey string commands (`GET`, `SET` with all options, `MSET`, `GETEX`, `DEL`, `INCRBY`, the
  `EXPIRE` family, `SCAN`, ...) with Valkey's replies and errors
- TTLs with lazy and active expiry, `maxmemory` with `noeviction` or `allkeys-lru`
- last-writer-wins by hybrid logical clock stamps, CRDT counters, deletion markers
- effects: what a mutation changed, to replicate and merge elsewhere

This crate is the keyspace on its own, without replication, persistence or a network
listener. For a node with all of that, use [`vkv`](https://crates.io/crates/vkv).

Examples, each self-checking: `cargo run -p vkv-core --example keyspace` (also `replication`
and `maintenance`).

## License

BSD 3-Clause, see [LICENSE](https://github.com/alexwarg/vkv/blob/main/LICENSE).
