# vkv-net

The node-to-node transport of [vkv](https://crates.io/crates/vkv), an embeddable,
Valkey-compatible in-process cache for Rust services.

`Noise_IKpsk2_25519_ChaChaPoly_BLAKE2s` over TCP:

- a static X25519 key pair per node and an allowlist of peer public keys; unknown keys are
  dropped after the first handshake message, without a reply
- optional pre-shared keys, per peer or as a default
- replay protection, per-IP handshake rate limits, a cap on concurrent handshakes
- in-band rekeying and a maximum session age
- messages on numbered channels, fragmented into Noise messages
- TCP by default, or any byte stream the application provides (`Network`), e.g. Unix
  sockets or a proxy; `MemNetwork` connects endpoints in one process, e.g. in tests

Keys are made with `vkv-cli genkey`, `vkv-cli pubkey` and `vkv-cli genpsk`
([`vkv-cli`](https://crates.io/crates/vkv-cli)). Applications use the transport through
[`vkv`](https://crates.io/crates/vkv).

## License

BSD 3-Clause, see [LICENSE](https://github.com/alexwarg/vkv/blob/main/LICENSE).
