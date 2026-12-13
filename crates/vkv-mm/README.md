# vkv-mm

Multi-master replication between clusters of [vkv](https://crates.io/crates/vkv), an
embeddable, Valkey-compatible in-process cache for Rust services.

- frames of effects with hybrid logical clock timestamps, applied last-writer-wins, with CRDT
  counters
- deduplication, optional forwarding, resume from a per-link log
- snapshot merges for peers too far behind
- causally stable garbage collection of deletion markers

The engine is sans-IO; a driver runs it over [`vkv-net`](https://crates.io/crates/vkv-net).
Applications use it through [`vkv`](https://crates.io/crates/vkv), which wires it into a node.

## License

BSD 3-Clause, see [LICENSE](https://github.com/alexwarg/vkv/blob/main/LICENSE).
