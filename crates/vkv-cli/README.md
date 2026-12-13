# vkv-cli

Command line tools for [vkv](https://crates.io/crates/vkv), an embeddable,
Valkey-compatible in-process cache for Rust services.

```text
cargo install vkv-cli

vkv-cli genkey                 print a new private key (base64)
vkv-cli pubkey                 read a private key on stdin, print its public key
vkv-cli genpsk                 print a new pre-shared key
vkv-cli serve-resp [--bind ADDR] [--password PASS] [--maxmemory BYTES]
                   [--maxmemory-policy noeviction|allkeys-lru]
                               a standalone keyspace behind a RESP2 listener
                               (default 127.0.0.1:6379; password also from VKV_PASSWORD)
vkv-cli rdb check FILE         verify a VKVRDB snapshot
vkv-cli rdb info FILE          aux fields and entry counts per db and scope
vkv-cli rdb dump FILE          every entry: db, scope, key, type, value, expiry, clock
```

To embed the cache in a service, use the library [`vkv`](https://crates.io/crates/vkv).

## License

BSD 3-Clause, see [LICENSE](https://github.com/alexwarg/vkv/blob/main/LICENSE).
