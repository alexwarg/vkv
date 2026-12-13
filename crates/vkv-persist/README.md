# vkv-persist

VKVRDB snapshot files of [vkv](https://crates.io/crates/vkv), an embeddable,
Valkey-compatible in-process cache for Rust services.

The format is modeled on Valkey's RDB (opcodes, length-prefixed fields, aux fields, a CRC64
trailer) and also keeps what Valkey RDB has no place for: clocks, scopes, CRDT counters and
deletion markers. Snapshots are written atomically to a snapshot directory.

`vkv-cli rdb check|info|dump FILE` ([`vkv-cli`](https://crates.io/crates/vkv-cli)) inspects a
snapshot. Applications use persistence through [`vkv`](https://crates.io/crates/vkv).

## License

BSD 3-Clause, see [LICENSE](https://github.com/alexwarg/vkv/blob/main/LICENSE).
