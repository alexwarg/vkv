# Changelog

All crates of the workspace share one version. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/); before 1.0, a minor version may
break the API.

## 0.2.0 (2026-12-18)

The node-to-node transport is now in layers that the application can replace, with mutual
TLS as an alternative to Noise. Noise encrypts and decrypts messages in place, and with
`noise-aws` its cipher runs on aws-lc-rs. The RESP listener, the HTTP endpoints and the
handshake rate limit have security fixes.

### Added

- `vkv-net`, the layers: byte streams (TCP, or a `Network` of the application, e.g. Unix
  sockets or a proxy; `MemNetwork` connects endpoints in one process), security (Noise or
  TLS), and sessions with messages on numbered channels.
- `vkv-net`: `Transport`, the trait of a node's transport, taken as `Arc<dyn Transport>`: a
  `NoiseEndpoint` (also `Endpoint`), a `TlsEndpoint`, or a transport of the application that
  brings its own authenticated sessions (e.g. QUIC).
- `vkv-net`: `SecureEndpoint<S>`, a network and a security layer with the handshake limits;
  `NoiseEndpoint` and `TlsEndpoint` are its aliases.
- `vkv-net`: sessions of poll-based halves, `SendHalf` and `RecvHalf`; a transport of the
  application makes its sessions with `Session::new` from its own halves.
- `vkv-net`: mutual TLS 1.3 with rustls (feature `tls`): `TlsEndpoint`, `TlsConfig`,
  `TlsIdentity`, `TlsTrust` (pinned SPKI hashes, or CAs with the peers' names), `SpkiPin`.
  ALPN `vkv`, no session resumption, `KeyUpdate` by time and message count, `reconfigure`
  for new keys and trust. The handshake limits, rekeying and session age are shared with
  Noise.
- TLS crypto provider of the application's choice: `TlsConfig::provider`, else rustls'
  process default, else aws-lc-rs with the feature `tls-aws`. `tls` alone builds neither
  aws-lc nor ring.
- `vkv-net`: kernel TLS (feature `ktls`, Linux 6.14 or later with the `tls` module): TLS
  sessions over TCP hand their records to the kernel after the handshake, which runs on
  rustls' unbuffered connection; rustls keeps the keys for `KeyUpdate`s in both directions.
  Where the kernel cannot, sessions stay in userspace. `TlsConfig::ktls`,
  `TransportStatus::ktls_sessions`, the metric `vkv_ktls_sessions_total`.
- `vkv-net`: the feature `noise-aws`: Noise's ChaChaPoly from aws-lc-rs instead of
  RustCrypto's. The same wire format; about 1.7 times less CPU for 16 KB messages and 7
  times less for 64 B ones.
- `vkv-net`: `MsgBuf`, a message buffer with room in front and behind for the transport, and
  `Sender::send_buf`, `Session::send_buf`, `SendHalf::start_send_buf` (by default a copy).
  Noise encrypts such a message in place, without copying it; vkv-raft and vkv-mm send
  their messages this way.
- `vkv-core`: `codec::bound`, coarse upper bounds of encodings to size buffers, and
  `codec::Len`, the exact size by a counting pass; `Enc` writes into any `BufMut`, `MsgBuf`
  among them.
- `vkv`: the features `noise` (default), `noise-aws`, `tls`, `tls-aws` and `ktls`.
- `vkv-cli tls-pin FILE`: the pin of a certificate, for `TlsTrust::Pinned`.
- Constructors for the setup types: `RaftSetup::new` (with `.config`, `.initialize`),
  `RaftTransport::net` and `::custom`, `MmSetup::new` (with `.config`), `PeerAddr::new` and
  `::single`, `Peer::new`.
- The example `tls`: a Raft cluster and a second region over mutual TLS with a CA. The
  README has a section on choosing the transport.

### Changed (breaking)

- Noise is behind the feature `noise` of `vkv` and `vkv-net`, on by default. Builds with
  `default-features = false` name it: `features = ["noise"]`.
- `RaftSetup`, `RaftTransport` (and its `Net` variant), `MmSetup`, `PeerAddr` and `Peer` are
  `#[non_exhaustive]`: they are made with their constructors.
- `MmSetup::endpoint` and `RaftTransport::Net { endpoint }` are now `transport`, an
  `Arc<dyn vkv_net::Transport>`; an `Arc<Endpoint>` coerces into one.
  `NodeBuilder::transport`, vkv-raft's `NetTransport::new` and vkv-mm's `Driver::start` take
  one as well.
- Addresses are strings, in the form of the transport (`host:port` for TCP): `MmSetup::listen`,
  `RaftTransport::Net { listen }`, the members of `PeerAddr`, `Peer::addr`.
  `Listener::local_addr` and `Driver::listen_addr` return `&str`.
- `vkv-net`: `Peer::key` is an `Option` (a Noise key; none with TLS or a transport of the
  application).
- `vkv-net`: `NetError` and `HandshakeFailure` are `#[non_exhaustive]`;
  `HandshakeFailure` has the new kinds `Certificate` and `Tls`.
- `TransportStatus::kind` is `noise`, `tls` or the name of a transport of the application;
  `NodeInfo::public_key` is the transport's identity (Noise fingerprint, TLS pin).
- Multi-master without Raft: a node with a `cluster_id` goes by it towards its peers, as with
  Raft, and no longer by its transport name. Peers name it in their `PeerAddr` by the cluster.
  A node without `cluster_id` still goes by its transport name.

### Changed

- Buffers for encodings are sized by coarse upper bounds, without a counting pass: vkv-raft's
  commands and replies go through a buffer kept per thread, its requests, replies and WAL
  entries into buffers sized by bounds, and multi-master messages straight into the
  transport's buffer. Fewer allocations and no growing buffers; the wire format and the
  WAL's on-disk format are unchanged.
- `vkv-net`: Noise decrypts a message straight into its own buffer, one copy less per
  message. The frames' cipher runs in vkv-net on the keys of snow's handshake; the wire format
  is unchanged.
- Documentation: the intended use of each interface and its assumptions (README "Security",
  `SECURITY.md`, crate docs). The production interfaces are the in-process API and Raft and
  multi-master over Noise or TLS; the RESP listener is experimental and for development, the
  HTTP endpoints are for development and internal monitoring on a trusted network.

### Fixed

- `vkv-net`: a `send` or `recv` that was cancelled, e.g. by a timeout of vkv-raft, could cut a
  frame and break the session. The halves now keep what they took until it is written or
  read. Noise no longer allocates a buffer per frame.
- Multi-master without Raft between nodes whose names differ from their clusters' names: the
  peers closed every link with "peer name mismatch".

### Security

- `vkv-resp`: a client that had not authenticated could forge fields and lines of
  `CLIENT LIST` (another address, id or name), through `HELLO`'s `SETNAME`, which named the
  client before the authentication check, and through the subcommand shown as `cmd=`.
  Authenticated clients could do the same with `CLIENT SETINFO`. `HELLO`'s `SETNAME` now
  checks the name as `CLIENT SETNAME` does and applies it only once the client is
  authenticated, `CLIENT SETINFO` rejects spaces, newlines and special characters, and `cmd=`
  shows them as `?`.
- `vkv`: the HTTP endpoints' accept loop retried a failed accept right away, so running out
  of file descriptors made it spin at full CPU. It now waits 100 ms, as the RESP listener does.
- `vkv-net`: the handshake rate limit could be flooded from many source addresses, which an
  IPv6 host has in its /64: the map of buckets grew with the flood, and above 10,000 entries
  every accept scanned all of it under its lock. An IPv6 address now counts by its /64, at
  most 10,000 sources get a bucket of their own (new ones beyond share one), and a full map is
  pruned at most once a second.

## 0.1.1 (2026-12-13)

### Changed

- Each crate has a README of its own.
- The dependencies between the crates name their version, so the crates can be published.
- A security policy (`SECURITY.md`) and issue templates.

## 0.1.0 (2026-12-12)

The first release: an embeddable, Valkey-compatible in-process cache for Rust services, with
Raft inside a cluster, multi-master replication between clusters, the Noise transport,
VKVRDB snapshots, a RESP2 listener, health, status and Prometheus metrics, and typed values
and tables (`vkv-typed`).
