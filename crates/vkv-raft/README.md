# vkv-raft

Raft inside a cluster of [vkv](https://crates.io/crates/vkv), an embeddable,
Valkey-compatible in-process cache for Rust services. Built on
[openraft](https://crates.io/crates/openraft) 0.10.

- the keyspace is the state machine; writes are stamped by the leader
- linearizable reads by default (read index), or local reads
- events in log order
- optional segmented write-ahead log, synced per append or by interval

Applications use it through [`vkv`](https://crates.io/crates/vkv) with its `raft` feature
(on by default).

## License

BSD 3-Clause, see [LICENSE](https://github.com/alexwarg/vkv/blob/main/LICENSE).
