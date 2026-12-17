# vkv

[![CI](https://github.com/alexwarg/vkv/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/alexwarg/vkv/actions/workflows/ci.yml)

An embeddable, Valkey-compatible in-process cache for Rust services.

vkv keeps a Valkey-style keyspace inside your process and replicates it between instances:
with Raft inside a cluster (linearizable writes and reads), with multi-master replication
between clusters (last-writer-wins with hybrid logical clocks, CRDT counters), or both. For
development it can also serve the keyspace over RESP2, so `valkey-cli` and other RESP clients
work against it.

Status: experimental, version 0.1, not published on crates.io.

## Features

- **Keyspace** (`vkv-core`): sharded keyspace of persistent hash tries with O(1) snapshots;
  Valkey string commands with Valkey's argument parsing and error replies; TTLs with lazy and
  active expiry; `maxmemory` with `noeviction` or `allkeys-lru`; CRDT counters for `INCRBY`.
- **Scopes** per key prefix: `Global` (Raft in the cluster and multi-master to other clusters),
  `Cluster` (Raft only) or `Node` (never replicated).
- **Raft** (`vkv-raft`, on openraft): writes stamped by the leader, linearizable reads by
  default (read index) or local reads, events in log order, optional write-ahead log.
- **Multi-master** (`vkv-mm`) between clusters: replicated effects with HLC timestamps,
  deduplication, resume from a per-link log, snapshot merges, deletion marker GC.
- **Transport** (`vkv-net`): Noise `IKpsk2` (X25519, ChaCha20-Poly1305, BLAKE2s) with an
  allowlist of peer public keys and optional pre-shared keys, or mutual TLS 1.3 (rustls,
  aws-lc-rs) with pinned keys or a CA; rekeying, handshake rate limits; over TCP or any byte
  stream of the application, which can also bring its whole transport.
- **Persistence** (`vkv-persist`): VKVRDB snapshot files with CRC64, written atomically, with
  save rules; the Raft log in a segmented write-ahead log, synced per append or by interval,
  never on a runtime worker.
- **Operations** (`vkv`): health checks, node and cluster status, Prometheus metrics, optional
  HTTP endpoints (for development and internal monitoring, see [Security](#security)) and an
  example Grafana dashboard.
- **Typed values** (`vkv-typed`): values read in place with a codec chosen at compile time
  (rkyv, zerocopy, raw bytes, or your own), checked once per read, no copy or allocation;
  typed tables binding a key prefix, key codec, value codec and scope; CRDT counter tables.
- **RESP2 listener** (`vkv-resp`, experimental, for development, see [Security](#security)):
  password authentication, client commands, process-local streams (`XADD`, `XREAD [BLOCK]`,
  `XRANGE`, `XREVRANGE`, `XLEN`).

Supported keyspace commands: `GET`, `MGET`, `SET` (all options), `SETEX`, `PSETEX`, `SETNX`,
`GETSET`, `GETDEL`, `GETEX`, `GETRANGE`, `SUBSTR`, `LCS`, `MSET`, `MSETNX`, `MSETEX`, `STRLEN`,
`APPEND`, `SETRANGE`, `DEL`, `UNLINK`, `DELEX`, `DELIFEQ`, `EXISTS`, `TOUCH`, `INCR`, `DECR`,
`INCRBY`, `DECRBY`, `INCRBYFLOAT` (computed in `f64`, see below), `INCREX`, `EXPIRE`, `PEXPIRE`,
`EXPIREAT`, `PEXPIREAT` (with `NX`/`XX`/`GT`/`LT`), `PERSIST`, `TTL`, `PTTL`, `EXPIRETIME`,
`PEXPIRETIME`, `SCAN`, `KEYS`, `DBSIZE`, `FLUSHDB`, `PING`.

With multi-master, every write of a value (`SET`, `DEL`, a new counter) is a new version of
the key, and the newest version wins. The expiry belongs to its version: a `SET` brings its own,
`KEEPTTL` copies it. Within one version the later expiry wins, so `EXPIRE` to a later time (or
`GETEX`) never undoes a concurrent write from another cluster, and an `EXPIRE` aimed at a value
that has since been replaced is dropped with it. Shortening a TTL and `PERSIST` write a new
version with the same value, so they race concurrent writes of the key like a `SET`.
`APPEND`, `SETRANGE` and `INCRBYFLOAT` also write a new version (the whole value, the TTL kept):
of concurrent ones on two clusters the newest wins whole. Only `INCR` and family, and
`INCREX` (`BYINT`), merge concurrent changes, as a CRDT counter. `INCREX` checks its bounds and
`NX`/`XX`/`ENX` on the local state only, so concurrent increments on two clusters can together
pass a bound; `INCREX ... BYFLOAT` writes a new version, like `INCRBYFLOAT`.

`INCRBYFLOAT` computes in `f64` where Valkey uses the C `long double` (80-bit on x86-64), and
writes the shortest decimal that reads back as the same value. Integers up to 2^53 and binary
fractions (halves, quarters, …) give Valkey's bytes; other fractions can differ in the last
digits (`0.1 + 0.2` is `0.30000000000000004`, Valkey `0.3`). Hexadecimal input and values
beyond `f64`'s range (about 1.8e308) are not floats. Results are the same on every host, as
Raft needs.

## Crates

| Crate | Contents |
|---|---|
| `vkv` | The `Node` facade: builder, data API, scopes, health, status, metrics, HTTP |
| `vkv-core` | Storage engine: keyspace, commands, expiry, eviction, HLC, CRDT counters |
| `vkv-raft` | Raft inside a cluster, network and log store, write-ahead log |
| `vkv-mm` | Multi-master replication between clusters |
| `vkv-net` | Authenticated, encrypted node-to-node transport |
| `vkv-persist` | VKVRDB snapshot format and snapshot directory |
| `vkv-typed` | Typed values read in place (rkyv, zerocopy, raw bytes), typed tables and counter tables |
| `vkv-resp` | RESP2 listener |
| `vkv-cli` | Command line tools: standalone RESP server, key generation, snapshot inspection |

## Usage

Add `vkv` as a path or git dependency (features: `raft` and `noise` (default), `noise-aws`,
`tls` or `tls-aws`, `ktls`, `resp`, `http`, `metrics`):

```toml
[dependencies]
vkv = { path = "../vkv/crates/vkv", features = ["http"] }
```

A standalone node:

```rust
use vkv::{Node, ReadConsistency, Scope, SetOpts};

let node = Node::builder().node_id("node-0").max_memory(256 << 20).start().await?;
node.namespace("html:", Scope::Node); // never replicated
node.set("session:1", "alice", SetOpts::new().ex(60)).await?;
assert_eq!(node.get("session:1").await?.as_deref(), Some(&b"alice"[..]));
let ttl = node.ttl("session:1").await?; // also mget, exists, strlen, get_range, lcs, …
let stale = node.reads(ReadConsistency::Local).mget(&["session:1", "html:x"]).await?;
let code = node.get_del("authcode:x").await?; // atomic in the cluster with Raft
node.publish(Scope::Cluster, "event").await?;
```

Reads use the node's default consistency (linearizable with Raft), or the one given to
`reads`; a node-local key never needs a quorum.

A key and its value are stored in one allocation, like Valkey's embedded keys. Reads return
handles on it (`Val`, `Key`: 8 bytes, dereferencing to the bytes): a read neither copies nor
allocates. A write copies the key and a value below 4 KiB into the new allocation; a larger
owned value (`Vec<u8>`, `String`, `Bytes`) is kept as given.

Raft, multi-master, persistence, RESP and HTTP are enabled on the builder (`raft`, `mm`,
`transport`, `persist`, `resp`, `http`); see the examples below, the `vkv` crate docs and the
tests in `crates/vkv/tests` for complete setups.

### Typed values and tables

`vkv-typed` adds typed handles on a node or a keyspace (features: `rkyv`, `zerocopy`, `node`,
all default). A codec checks a value's bytes once when it is read; the value is then viewed in
place, without decoding into an owned struct:

```toml
[dependencies]
vkv-typed = { path = "../vkv/crates/vkv-typed" }
```

```rust
use vkv::{Scope, SetOpts};
use vkv_typed::{Rkyv, TableDef, TypedExt, Utf8, register};

#[derive(rkyv::Archive, rkyv::Serialize)]
struct Session { user: String, roles: Vec<String> }

struct Sessions;
impl TableDef for Sessions {
    type Key = Utf8;
    type Value = Rkyv<Session>;
    const PREFIX: &'static [u8] = b"sess:";
    const SCOPE: Scope = Scope::Global;
}

register::<Sessions>(&node); // once: the node learns the table's scope
let sessions = node.table_of::<Sessions>();
sessions.set("s1", &session, SetOpts::new().ex(3600)).await?; // key "sess:s1"
if let Some(s) = sessions.get("s1").await? {
    println!("{}", s.view().user); // &ArchivedSession, read in place
}
```

A key read with the wrong codec fails the check, it is never read unchecked. Counter tables
(`type Value = Counter`) hold CRDT counters; `Opaque` stores bytes another serializer wrote.

### Examples

Runnable and self-checking, in `crates/vkv/examples` (`cargo run -p vkv --example <name>`):

| Example | Shows |
|---|---|
| `basics` | the string commands: `SET` with NX/XX/GET/IFEQ/TTL, expiry, `GETDEL`, `DELIFEQ`, listing |
| `counters` | CRDT counters, `INCREX` with bounds, windows and saturation |
| `patterns` | cache-aside, single-use tokens, optimistic updates, locks, rate limits |
| `scopes_events` | namespaces and scopes, read consistency, publish and subscribe |
| `raft_cluster` | three Raft members: linearizable reads, once-only `GETDEL`, ordered events, failover |
| `multi_region` | two regions over Noise: replication, CRDT merges, last write wins, `wait_remote` |
| `tls` | a Raft cluster and a second region over mutual TLS with a CA, strangers refused (`--features tls-aws`) |
| `operations` | memory limit and eviction, health, status, persistence and restore, metrics |
| `servers` | RESP for Valkey clients and the HTTP endpoints (`--features resp,http`) |

The storage engine on its own, without a node (`cargo run -p vkv-core --example <name>`):
`keyspace` (writers, effects, zero-copy reads, expiry with a manual clock), `replication`
(merging effects between replicas over the binary codec) and `maintenance` (snapshots,
long operations in steps, memory limits, deterministic log replay).

Typed values read in place (rkyv, zerocopy) and typed tables
(`cargo run -p vkv-typed --example <name>`): `typed` (codecs, in-place reads),
`tables` (node tables with and without table definitions, counter tables), `writes` (typed `SET … GET`, `GETEX`,
`GETDEL`, owned writes), `custom_codecs` (your own value and key codecs) and
`replicated_tables` (tables on replicating keyspaces, effects by scope).

Without Raft, build with `default-features = false` and the transport you use (`noise`,
`tls` or `tls-aws`). That leaves out openraft and about 55 crates. A node is then standalone
or multi-master only, and `Scope::Cluster` writes stay on the node. The on-disk snapshots and
the multi-master protocol are the same in both builds, so such a cluster can be a
multi-master peer of clusters that run Raft.

```toml
vkv = { path = "../vkv/crates/vkv", default-features = false, features = ["noise", "http"] }
```

### Transport

Nodes talk over `vkv-net`; the application chooses the security layer per node, and passes
the endpoint to `RaftTransport::net` and `MmSetup::new`:

- **Noise** (feature `noise`, default): a key pair per node and an allowlist of the peers'
  public keys, no PKI needed (`multi_region`). With `noise-aws` its cipher runs on aws-lc-rs:
  the same wire format, much less CPU per message.

  ```rust
  let ep = Endpoint::new("eu-1", key, None, vec![PeerConfig::new("eu-2", eu2_public)], config);
  ```

- **TLS** (feature `tls-aws`, or `tls` with a crypto provider of your own): mutual TLS 1.3,
  peers trusted by pinned keys or by a CA with their names (`tls`).

  ```rust
  let id = TlsIdentity::from_pem(&cert_pem, &key_pem)?;
  let trust = TlsTrust::ca_from_pem(&ca_pem, Some(vec!["eu-2".into(), "eu-3".into()]))?;
  let ep = TlsEndpoint::new("eu-1", &TlsConfig::new(id, trust), config)?;
  ```

  The crypto provider is rustls': the one in `TlsConfig::provider`, else the process default
  (`CryptoProvider::install_default`), else aws-lc-rs with `tls-aws`.

  With the feature `ktls` (Linux 6.14 or later, the `tls` kernel module loaded), sessions
  over TCP hand their records to the kernel after the handshake: it encrypts and decrypts,
  rustls only keeps the keys for `KeyUpdate`s. Where the kernel cannot, sessions stay in
  userspace; `ktls_sessions` in the status counts the kernel's. `TlsConfig::ktls(false)`
  turns it off.

- **Your own**: any byte stream under Noise or TLS (`Network`, e.g. Unix sockets or a proxy),
  or the whole transport (`Transport`, e.g. QUIC), with sessions of your own `SendHalf` and
  `RecvHalf`. `MemNetwork` connects endpoints in one process, for tests.

### Raft write-ahead log

With `RaftConfig::dir` set, a member keeps its vote and log in a write-ahead log and its
snapshots as VKVRDB files in that directory, so a restart loses nothing committed. Without it,
everything is in memory and a restarted member catches up from the leader.

```rust
use std::time::Duration;
use vkv::raft::{RaftConfig, WalSync};

let config = RaftConfig {
    dir: Some("data/raft".into()),
    wal_sync: WalSync::Interval(Duration::from_millis(200)), // default: WalSync::Always
    ..RaftConfig::default()
};
```

| Option | Default | Effect |
|---|---|---|
| `wal_sync` | `WalSync::Always` | `Always`: a write is acknowledged only after its fsync; nothing acknowledged is lost. `Interval(d)`: synced every `d`, much faster, but a power loss (not a process crash) loses up to `d` of acknowledged writes; votes, truncations and purges are still synced. |
| `wal_segment_bytes` | 64 MiB | Size at which a segment is closed and the next one started. A purge after a snapshot deletes whole segments and rewrites nothing, so the WAL holds the kept log plus up to one segment. |
| `wal_preallocate` | `None` | Write segments into files filled with zeros beforehand, so an fsync syncs only data and not the file system metadata as well (on ext4 about 2.5 ms instead of 8, about 3.4× the write throughput with `Always`). It writes the WAL twice (the zeros ahead of time) and takes a full segment of disk space from the start. `None` means on with `Always` and off with `Interval`. |

The fsyncs run on the tokio blocking pool, not on the Raft core or a runtime worker: writers
go on and learn when their data is durable, and one fsync covers everything written
meanwhile. `snapshot_logs` and `snapshot_log_ratio` decide when a snapshot file is written and
the log before it purged.

### Long operations

Work that grows with the keyspace does not hold a runtime worker for its whole length:

- `DelPrefix` and deletion marker GC run in steps of `vkv_core::STEP` (1024) keys or markers
  with a yield between them, locally, on the Raft state machine and in the multi-master
  engine. The shards are hash tries, not ordered by key, so a `DelPrefix` looks at every key
  of the keyspace, and so do `scan_prefix`, `has_prefix`, `KEYS` and `SCAN MATCH` (except
  for a pattern without wildcards, which is one lookup). Node-local namespaces live in their
  own, usually small, keyspace. Multi-master replicates a `DelPrefix` in one batch per step. Readers on the same node
  can see one that is part-way done; with Raft, no other write is applied between its steps.
- Snapshot loading, encoding and installation run on the tokio blocking pool, and so does
  freeing the data a `FLUSHDB` replaced.

Embedding `vkv-core` without the `vkv` node, `Keyspace::flush_local` frees the old data in
place unless `Config::drop_off_task` says where; the node sets it to `spawn_blocking`:

```rust
use std::sync::Arc;
use vkv::core::{Config, DropOffTask};

let config = Config {
    drop_off_task: Some(DropOffTask(Arc::new(|job| drop(tokio::task::spawn_blocking(job))))),
    ..Config::default()
};
```

The long passes are available as steps for your own loops: `Writer::del_prefix_step` with a
`DelPrefixRun`, and `Keyspace::gc_start` / `mm_gc_start` returning a `GcRun`.

### Command line

```sh
cargo run -p vkv-cli -- genkey | tee node.key | cargo run -p vkv-cli -- pubkey
cargo run -p vkv-cli -- genpsk
cargo run -p vkv-cli -- tls-pin node.crt
VKV_PASSWORD=secret cargo run -p vkv-cli -- serve-resp --bind 127.0.0.1:6379 --maxmemory 268435456
cargo run -p vkv-cli -- rdb check data/node-0000000001.vkvrdb
```

`rdb info` and `rdb dump` print a snapshot's aux fields and entries.

### Monitoring

With the `http` feature a node serves `GET /health/live`, `/health/ready`, `/health`,
`/status`, `/status/cluster` and `/metrics` (default `127.0.0.1:7480`, optional bearer token).
`examples/grafana` has a dashboard for the metrics, and a Compose setup (Prometheus and Grafana
with the dashboard provisioned) to try it against the `metrics_demo` example: two Raft clusters
with multi-master between them under load
(`cargo run -p vkv --features http --example metrics_demo`).

## Security

`SECURITY.md` says how to report a vulnerability.

### Intended use

| Interface | Intended for | Exposure |
| --- | --- | --- |
| In-process API (`Node`, `Keyspace`, `vkv-typed`) | Production | None: in the process |
| Raft and multi-master over `vkv-net` (Noise or TLS) | Production | Networks between nodes, also untrusted ones |
| RESP2 listener (`vkv-resp`, `vkv-cli serve-resp`) | Development, debugging, tests; experimental | `127.0.0.1` or a trusted network |
| HTTP endpoints (feature `http`) | Development and internal monitoring | `127.0.0.1` or a trusted network, not in production |

The production use cases are the in-process API and the replication between nodes. Only
these are meant to be reachable from networks that are not trusted.

### Node-to-node transport

- Traffic is authenticated and encrypted; only configured peers can connect. With Noise, the
  allowlist is their public keys, and a PSK can be added. With TLS 1.3, peers are trusted by
  pinned keys, or by a CA. A peer cannot claim another peer's name.
- In TLS CA mode every certificate the CA issues is trusted, for the name in it, and there is
  no revocation. Use a CA of the cluster's own, or limit the names (`TlsTrust::Ca` with
  `names`).
- Raft accepts requests only from cluster members, and multi-master only from configured
  peers, and only `Scope::Global` data from them.
- Unauthenticated handshakes are limited by a token bucket per source (an IPv4 address or an
  IPv6 /64, for at most 10,000 sources), a cap on concurrent handshakes and a timeout.
- Peers are trusted, not verified: Raft and multi-master do not tolerate a malicious node.
  A node that is compromised, or a stolen key or certificate, can change or delete any
  replicated data. Protect the keys like the data.

### RESP listener

Experimental and meant for development: debugging with `valkey-cli`, running RESP clients
against vkv, differential tests against Valkey. It is still meant to be robust and secure,
and flaws in it are security bugs, but it is not meant to be exposed beyond a trusted
network:

- No TLS and no ACLs: one password for everything (`requirepass`), and any authenticated
  client may run any command, `FLUSHALL` and `CLIENT KILL` included.
- Set a password whenever it is reachable from more than the local host. Pass it in
  `VKV_PASSWORD` rather than `--password`, which shows up in the process list.
- Clients that have not authenticated are limited to small commands, as in Valkey, but
  connections have no idle timeout: unauthenticated clients count against `max_clients`
  until they disconnect.
- Streams are process-local and outside `maxmemory`.

### HTTP endpoints

For development and internal monitoring (health probes, status, Prometheus), not for
production exposure. Keep them on `127.0.0.1` (the default) or a trusted network, and set a
bearer token:

- No TLS, so the bearer token crosses the network in the clear.
- No limit on connections and no timeout for reading a request: a client that is slow on
  purpose can tie up file descriptors.
- `/status` and `/status/cluster` show the cluster's members and peers: their names, listen
  addresses and key fingerprints.

### Data files

Snapshots and the Raft log hold all data unencrypted, and are created with the process's
umask. Keep the data directory readable by the service only (e.g. `umask 077` or a directory
with mode `0700`).

## Development

Requires Rust 1.90 or newer (edition 2024).

Commits carry a `Change-Id` trailer, as with Gerrit. Copy the hook that adds it once per clone,
and see [CONTRIBUTING.md](CONTRIBUTING.md) for how commits and their messages are written:

```sh
cp .githooks/commit-msg .git/hooks/
```

```sh
cargo test --workspace --all-features
cargo clippy --workspace --all-targets --all-features
```

`crates/vkv-resp/tests/valkey_diff.rs` compares vkv's command dispatcher with a real Valkey 9
server on random command sequences; it runs when `VKV_VALKEY_URL` points at a server it may flush:

```sh
VKV_VALKEY_URL=redis://127.0.0.1:6399 cargo test -p vkv-resp --test valkey_diff
```

## License

BSD 3-Clause, see [LICENSE](LICENSE).

`crates/vkv-core/src/glob.rs` is a port of `stringmatchlen` from Valkey's `src/util.c` and
carries its original BSD 3-Clause notice. The multi-master design follows the
[Valkey multi-master fork](https://github.com/pes-innovation-lab/valkey).

Valkey is a trademark of LF Projects, LLC. vkv is an independent project and is not affiliated
with or endorsed by the Valkey project.
