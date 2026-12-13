# vkv-resp

A RESP2 listener for [vkv](https://crates.io/crates/vkv), an embeddable, Valkey-compatible
in-process cache for Rust services.

It serves an in-process keyspace to `valkey-cli` and other RESP clients: for debugging, for
running existing clients against vkv, and for differential tests against Valkey. Besides the
keyspace commands it implements the connection commands clients need (`AUTH`, `HELLO 2`,
`CLIENT`, `INFO`, `COMMAND`, ...) and process-local streams (`XADD`, `XREAD [BLOCK]`,
`XRANGE`, `XREVRANGE`, `XLEN`).

Bind it to `127.0.0.1` or set a password: it is not meant to be exposed.

Applications enable it through [`vkv`](https://crates.io/crates/vkv) with its `resp`
feature; `vkv-cli serve-resp` ([`vkv-cli`](https://crates.io/crates/vkv-cli)) runs a
standalone keyspace behind it.

## License

BSD 3-Clause, see [LICENSE](https://github.com/alexwarg/vkv/blob/main/LICENSE).
