# vkv-net

The node-to-node transport of [vkv](https://crates.io/crates/vkv), an embeddable,
Valkey-compatible in-process cache for Rust services.

Authenticated, encrypted sessions between named nodes, with messages on numbered channels.
Two security layers, each behind a feature:

- **Noise** (feature `noise`, default): `Noise_IKpsk2_25519_ChaChaPoly_BLAKE2s`. A static
  X25519 key pair per node and an allowlist of peer public keys; unknown keys are dropped
  after the first handshake message, without a reply. Optional pre-shared keys, replay
  protection. Keys are made with `vkv-cli genkey`, `vkv-cli pubkey` and `vkv-cli genpsk`.
  With `noise-aws`, ChaChaPoly runs on aws-lc-rs instead of RustCrypto: the same wire format, about
  1.7 times less CPU for large messages and 7 times less for small ones.
- **TLS** (feature `tls`): mutual TLS 1.3 with rustls. The crypto provider is the
  application's (given to the endpoint, or rustls' process default); `tls-aws` builds in
  aws-lc-rs as the fallback. Peers trusted by pinned public keys (`vkv-cli tls-pin cert.pem`
  prints a certificate's pin) or by CAs, with the peer's name in its certificate. For
  environments that require TLS or already have a PKI. With `ktls` (Linux), sessions over
  TCP leave the records to the kernel after the handshake, where it can.

Both have per-IP handshake rate limits, a cap on concurrent handshakes, rekeying by time and
message count, and a maximum session age. Their sessions are cancel-safe: a send or receive
that is cancelled, e.g. by a timeout, never cuts a frame. They run over TCP, or over any byte
stream the application provides (`Network`), e.g. Unix sockets or a proxy; `MemNetwork`
connects endpoints in one process, e.g. in tests. An application can also bring its whole
transport (`Transport`, with sessions of its own `SendHalf` and `RecvHalf`), e.g. QUIC.

Applications use the transport through [`vkv`](https://crates.io/crates/vkv), with its
features `noise` (default), `noise-aws`, `tls`, `tls-aws` and `ktls`;
[`vkv-cli`](https://crates.io/crates/vkv-cli) makes the keys.

## License

BSD 3-Clause, see [LICENSE](https://github.com/alexwarg/vkv/blob/main/LICENSE).
